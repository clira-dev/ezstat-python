"""0.4.0 batching: defaults (10 s / 1,000 points / 64 KiB), flush interval options (fast mode,
30 s clamp; the tests that measure the interval run with flush_jitter=0, the jitter itself is in
test_jitter041), flush triggers, splitting, compression threshold and fallback, retry
classification, ikeys across retries, timestamps, buffer bound, opt-out, and a mock engine that
stores part of a batch before a 503 (the engine's lane-commit case). Offline: 127.0.0.1 only."""

import json
import re
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

import ezstat

try:
    from compression import zstd as _z  # Python 3.14+

    def _unzstd(data):
        return _z.decompress(data)
    HAVE_ZSTD = True
except Exception:  # pragma: no cover
    try:
        import zstandard

        def _unzstd(data):
            return zstandard.ZstdDecompressor().decompress(data)
        HAVE_ZSTD = True
    except Exception:
        HAVE_ZSTD = False

KEY = "ezk_test_9f3c2a+key/with=odd&chars"
IKEY_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
# A batch of 1,000 points only ever forms when the byte cap is out of the way: typical points
# are ~80 bytes, so 64 KiB fills at ~780 points and is meant to trigger first. The point cap is
# still the hard limit, so the tests that exercise it lift the byte cap.
NO_BYTE_CAP = 8 * 1024 * 1024


class Stub:
    """Records requests; plays a script of actions ("ok", (status, headers), "reset",
    "partial503", "reset-after-store"); dedupes stored points on (stat, t, ikey)."""

    def __init__(self):
        self.requests = []
        self.script = []
        self.lock = threading.Lock()
        self.stored = {}  # (stat, t, ikey) -> copies seen
        self.max_points = None  # when set: a batch of more points gets 429 + Retry-After: 0
        stub = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n)
                zstd = self.headers.get("Content-Encoding") == "zstd"
                body = _unzstd(raw) if zstd else raw
                with stub.lock:
                    action = stub.script.pop(0) if stub.script else "ok"
                    if (action == "ok" and stub.max_points is not None
                            and self.path.endswith("/api/ez")
                            and len(json.loads(body)["data"]) > stub.max_points):
                        action = (429, {"Retry-After": "0"})
                    rec = {"path": self.path, "headers": dict(self.headers), "body": body,
                           "zstd": zstd, "wire": len(raw), "t": time.monotonic()}
                    stub.requests.append(rec)
                if action == "reset":
                    self.connection.close()
                    self.close_connection = True
                    return
                if self.path.endswith("/api/ez"):
                    data = json.loads(body)["data"]
                    keep = data
                    if action == "partial503":
                        keep = [p for i, p in enumerate(data) if i % 2 == 0]
                    if action in ("ok", "partial503", "reset-after-store"):
                        with stub.lock:
                            for p in keep:
                                k = (p["stat"], p.get("t"), p.get("ikey"))
                                stub.stored[k] = stub.stored.get(k, 0) + 1
                if action == "reset-after-store":
                    self.connection.close()
                    self.close_connection = True
                    return
                if action == "partial503":
                    status, headers = 503, {"Retry-After": "0"}
                elif isinstance(action, tuple):
                    status, headers = action[:2]
                else:
                    status, headers = 200, {}
                out = b'{"status":200,"msg":"ok"}' if status == 200 else b'{"status":"error","msg":"x"}'
                if isinstance(action, tuple) and len(action) > 2:
                    out = action[2]
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.server.daemon_threads = True
        self.url = "http://127.0.0.1:%d/api/ez" % self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()

    def items(self, i):
        return json.loads(self.requests[i]["body"])["data"]

    def wait(self, n, timeout=5.0):
        end = time.monotonic() + timeout
        while len(self.requests) < n and time.monotonic() < end:
            time.sleep(0.01)
        return len(self.requests)

    def dups(self):
        return sum(v - 1 for v in self.stored.values())


def plain(p):
    return {k: v for k, v in p.items() if k not in ("t", "ikey")}


class Batching04Test(unittest.TestCase):
    def setUp(self):
        self.stub = Stub()

    def tearDown(self):
        self.stub.stop()

    def client(self, **kw):
        kw.setdefault("backoff_base", 0.02)
        kw.setdefault("timeout", 2)
        c = ezstat.EzStat(KEY, **kw)
        c.base_url = self.stub.url
        return c

    def spy_waits(self, c):
        """Record every timeout the sender hands to its condition variable: the scheduled
        flush waits. Installed before the first point, so the sender's first wait is caught."""
        cond = c._batcher._cond
        waits = []
        real = cond.wait

        def spy(timeout=None):
            waits.append(timeout)
            return real(timeout)

        cond.wait = spy
        return waits

    def first_wait(self, waits, timeout=3.0):
        end = time.monotonic() + timeout
        while not waits and time.monotonic() < end:
            time.sleep(0.01)
        self.assertTrue(waits, "the sender never scheduled a flush")
        return waits[0]

    # -- defaults and options ----------------------------------------------------------------

    def test_default_on_and_constants(self):
        self.assertIsNotNone(ezstat.EzStat(KEY)._batcher)
        self.assertIsNone(ezstat.EzStat(KEY, batch=False)._batcher)
        self.assertIsNone(ezstat.EzStat(KEY, batching=False)._batcher)
        self.assertEqual(ezstat.FLUSH_INTERVAL, 10.0)
        self.assertEqual(ezstat.MAX_FLUSH_INTERVAL, 30.0)
        self.assertEqual(ezstat.FAST_FLUSH_INTERVAL, 1.0)
        self.assertEqual(ezstat.MAX_BATCH_POINTS, 1000)
        self.assertEqual(ezstat.MAX_BATCH_BYTES, 64 * 1024)
        self.assertEqual(ezstat.MAX_BUFFER_POINTS, 10000)
        self.assertEqual(ezstat.COMPRESS_MIN_POINTS, 10)
        self.assertEqual(ezstat.MAX_TRIES, 5)

    def test_default_interval_is_ten_seconds(self):
        # No 10 s of real time: the scheduled wait the sender hands to its condition variable
        # is inspected instead, and the deadline is exactly interval after the oldest point.
        # flush_jitter=0: the wait is the interval itself (test_jitter041 covers the jitter).
        c = self.client(flush_jitter=0)
        self.assertEqual(c.flush_interval, 10.0)
        self.assertFalse(c.fast)
        waits = self.spy_waits(c)
        c.count("tick")
        wait = self.first_wait(waits)
        self.assertGreater(wait, 9.0, "the scheduled wait is the 10 s default")
        self.assertLessEqual(wait, 10.0, "the scheduled wait never exceeds the interval")
        c.close()

    def test_deadline_is_exactly_the_interval_no_jitter(self):
        # The interval the sender schedules is a constant, not a random share of itself: a
        # point's deadline is exactly its record time plus the interval, every time.
        # flush_jitter=0 turns the jitter off; the wait scheduled is then the interval.
        c = self.client(flush_jitter=0)
        b = c._batcher
        b._ensure_thread = lambda: None  # keep the point in the buffer
        c.count("tick")
        recorded = b._buf[0][0]
        self.assertEqual({b._interval() for _ in range(50)}, {ezstat.FLUSH_INTERVAL})
        self.assertEqual(recorded + b._interval(), b._buf[0][0] + 10.0)
        self.assertEqual(b._flush_wait(), ezstat.FLUSH_INTERVAL)
        b._buf.clear()
        b._buf_bytes = 0
        c.close()

    def test_no_flush_jitter(self):
        # flush_jitter=0: every scheduled wait is the interval itself, not a random share of
        # it. Five clients, five waits, all the same (the jitter itself is in test_jitter041).
        waits = []
        for i in range(5):
            c = self.client(flush_jitter=0)
            seen = self.spy_waits(c)
            c.count("tick_%d" % i)
            waits.append(self.first_wait(seen))
            c.close()
        for wait in waits:
            self.assertGreater(wait, 9.0)
            self.assertLessEqual(wait, 10.0)
        self.assertLess(max(waits) - min(waits), 0.5, "the waits differ: jitter? %r" % (waits,))

    def test_flush_interval_option_is_honoured(self):
        # flush_jitter=0: the batch goes out after the interval itself, not a share of it.
        c = self.client(flush_interval=0.3, flush_jitter=0)
        self.assertEqual(c.flush_interval, 0.3)
        t0 = time.monotonic()
        c.count("tick")
        self.assertEqual(self.stub.wait(1, 3.0), 1)
        took = self.stub.requests[0]["t"] - t0
        self.assertGreaterEqual(took, 0.25)
        self.assertLess(took, 2.0)
        c.close()

    def test_interval_above_thirty_seconds_is_clamped(self):
        # flush_jitter=0: the wait is the clamped interval itself; the jittered wait is not
        # clamped (test_jitter041 covers that).
        c = self.client(flush_interval=120, flush_jitter=0)
        self.assertEqual(c.flush_interval, 30.0)
        waits = self.spy_waits(c)
        c.count("tick")
        wait = self.first_wait(waits)
        self.assertGreater(wait, 29.0)
        self.assertLessEqual(wait, 30.0)
        c.close()
        self.assertEqual(ezstat.EzStat(KEY, flush_interval=30).flush_interval, 30.0)
        self.assertEqual(ezstat.EzStat(KEY, flush_interval=30.5).flush_interval, 30.0)
        self.assertEqual(ezstat.EzStat(KEY, flush_interval=10 ** 400).flush_interval, 30.0)
        self.assertEqual(ezstat.EzStat(KEY, flush_interval=float("inf")).flush_interval, 30.0)

    def test_fast_mode_uses_one_second(self):
        # flush_jitter=0: the scheduled wait is the fast interval itself.
        c = self.client(fast=True, flush_jitter=0)
        self.assertTrue(c.fast)
        self.assertEqual(c.flush_interval, 1.0)
        waits = self.spy_waits(c)
        t0 = time.monotonic()
        c.count("tick")
        wait = self.first_wait(waits)
        self.assertGreater(wait, 0.9)
        self.assertLessEqual(wait, 1.0)
        self.assertEqual(self.stub.wait(1, 3.0), 1, "fast mode sends after 1 s")
        took = self.stub.requests[0]["t"] - t0
        self.assertGreaterEqual(took, 0.9)
        self.assertLess(took, 3.0)
        c.close()

    def test_explicit_interval_wins_over_fast(self):
        # flush_jitter=0: the scheduled wait is the explicit interval itself.
        c = self.client(fast=True, flush_interval=0.2, flush_jitter=0)
        self.assertEqual(c.flush_interval, 0.2)
        waits = self.spy_waits(c)
        c.count("tick")
        wait = self.first_wait(waits)
        self.assertGreater(wait, 0.1)
        self.assertLessEqual(wait, 0.2)
        c.close()

    def test_interval_that_is_no_interval_uses_the_default(self):
        for value in (0, -1, -0.5, "abc", float("nan"), True, object()):
            with self.subTest(value=value):
                self.assertEqual(ezstat.EzStat(KEY, flush_interval=value).flush_interval, 10.0)
                # An explicit option, even one that names no interval, wins over fast mode.
                self.assertEqual(
                    ezstat.EzStat(KEY, flush_interval=value, fast=True).flush_interval, 10.0)
        # Not given at all: fast mode applies, otherwise the default.
        self.assertEqual(ezstat.EzStat(KEY, flush_interval=None, fast=True).flush_interval, 1.0)
        self.assertEqual(ezstat.EzStat(KEY, flush_interval=None).flush_interval, 10.0)

    def test_opt_out_sends_at_once(self):
        c = self.client(batch=False)
        self.assertTrue(c.count("now", 3))
        self.assertEqual(len(self.stub.requests), 1)
        self.assertTrue(self.stub.requests[0]["path"].endswith("/ez"))
        self.assertIn(b"stat=now", self.stub.requests[0]["body"])

    # -- early flush -------------------------------------------------------------------------

    def test_flush_at_1000_points(self):
        with mock.patch.object(ezstat, "MAX_BATCH_BYTES", NO_BYTE_CAP):
            c = self.client()
            t0 = time.monotonic()
            for i in range(1000):
                self.assertTrue(c.count("size_%d" % i))
            self.assertEqual(self.stub.wait(1, 2.0), 1)
            self.assertLess(self.stub.requests[0]["t"] - t0, 0.5)
            body = json.loads(self.stub.requests[0]["body"])
            self.assertEqual(list(body), ["ezkey", "batch", "data"])
            self.assertRegex(body["batch"], r"^[0-9a-f]{32}:1$")
            self.assertEqual(self.stub.requests[0]["headers"].get("X-Ez-Batch-Id"), body["batch"])
            self.assertEqual(len(body["data"]), 1000)
            self.assertEqual(plain(body["data"][0]), {"stat": "size_0", "count": 1})
            self.assertEqual(plain(body["data"][999]), {"stat": "size_999", "count": 1})
            self.assertLess(abs(body["data"][0]["t"] - time.time()), 5)
            ikeys = [p["ikey"] for p in body["data"]]
            self.assertEqual(len(set(ikeys)), 1000)
            for k in ikeys:
                self.assertRegex(k, IKEY_RE)
            c.close()

    def test_early_flush_at_64_kib(self):
        # The byte cap is unchanged and usually triggers first: ~80-byte points fill 64 KiB at
        # ~780 points, long before the 1,000-point cap and far sooner than the 30 s interval.
        c = self.client(flush_interval=30)
        t0 = time.monotonic()
        for i in range(900):
            self.assertTrue(c.count("size_%d" % i))
        self.assertEqual(self.stub.wait(1, 2.0), 1)
        self.assertLess(self.stub.requests[0]["t"] - t0, 0.5, "sent at once, not after the interval")
        body = json.loads(self.stub.requests[0]["body"])
        self.assertLessEqual(len(self.stub.requests[0]["body"]), ezstat.MAX_BATCH_BYTES)
        self.assertLess(len(body["data"]), 1000)
        self.assertGreater(len(body["data"]), 500)
        c.close()

    def test_flush_after_ten_seconds(self):
        # The 0.4.0 test (2 s then) on the S1 default: flush_jitter=0, so the timed flush waits
        # exactly the 10 s interval (test_jitter041 covers the 8-12 s band of the default).
        c = self.client(flush_jitter=0)
        t0 = time.monotonic()
        c.count("tick")
        c.value("gauge", 3.5)
        self.assertEqual(self.stub.wait(1, 14.0), 1)
        took = self.stub.requests[0]["t"] - t0
        self.assertGreaterEqual(took, 9.9)
        self.assertLess(took, 13.0)
        self.assertEqual([plain(p) for p in self.stub.items(0)],
                         [{"stat": "tick", "count": 1}, {"stat": "gauge", "value": 3.5}])
        c.close()

    def test_no_request_carries_more_than_1000_points(self):
        c = self.client()
        for i in range(2500):
            self.assertTrue(c.count("n%d" % i))
        c.flush(20)
        sizes = [len(self.stub.items(i)) for i in range(len(self.stub.requests))]
        self.assertTrue(sizes)
        self.assertLessEqual(max(sizes), 1000)
        self.assertEqual(sum(sizes), 2500)
        for r in self.stub.requests:
            self.assertLessEqual(len(r["body"]), ezstat.MAX_BATCH_BYTES)
        tokens = {json.loads(r["body"])["batch"] for r in self.stub.requests}
        self.assertEqual(len(tokens), len(self.stub.requests))
        c.close()

    def test_2500_points_split_at_the_1000_point_cap(self):
        with mock.patch.object(ezstat, "MAX_BATCH_BYTES", NO_BYTE_CAP):
            c = self.client()
            for i in range(2500):
                self.assertTrue(c.count("n%d" % i))
            c.flush(20)
            self.assertEqual([len(self.stub.items(i)) for i in range(len(self.stub.requests))],
                             [1000, 1000, 500])
            c.close()

    def test_batch_never_exceeds_the_server_item_cap(self):
        # The hard cap holds even when the byte cap is out of the way and points are queued
        # while the sender is busy: a carried batch plus the buffer still go out 1,000 at most.
        with mock.patch.object(ezstat, "MAX_BATCH_BYTES", NO_BYTE_CAP):
            c = self.client()
            for i in range(2500):
                self.assertTrue(c.count("n%d" % i))
            c.close(20)
            sizes = [len(self.stub.items(i)) for i in range(len(self.stub.requests))]
            self.assertLessEqual(max(sizes), 1000)
            self.assertEqual(sum(sizes), 2500)
            self.assertEqual(c.stats(), {"sent": 2500, "failed": 0, "dropped": 0})

    def test_explicit_flush_and_close(self):
        c = self.client()
        c.count("a")
        c.flush()
        self.assertEqual(len(self.stub.requests), 1)
        c.count("b")
        c.close()
        self.assertEqual(len(self.stub.requests), 2)
        self.assertFalse(c.count("c"))
        self.assertEqual(c.stats(), {"sent": 2, "failed": 1, "dropped": 0})

    def test_flush_after_the_interval(self):
        # flush_jitter=0: the timed flush waits exactly the interval given.
        c = self.client(flush_interval=0.5, flush_jitter=0)
        t0 = time.monotonic()
        c.count("tick")
        c.value("gauge", 3.5)
        self.assertEqual(self.stub.wait(1, 4.0), 1)
        took = self.stub.requests[0]["t"] - t0
        self.assertGreaterEqual(took, 0.45)
        self.assertLess(took, 2.5)
        self.assertEqual([plain(p) for p in self.stub.items(0)],
                         [{"stat": "tick", "count": 1}, {"stat": "gauge", "value": 3.5}])
        c.close()

    # -- compression -------------------------------------------------------------------------

    @unittest.skipUnless(HAVE_ZSTD, "no zstd in this Python")
    def test_compression_threshold(self):
        c = self.client()
        for i in range(9):
            c.count("p%d" % i)
        c.flush()
        for i in range(10):
            c.count("q%d" % i)
        c.flush()
        a, b = self.stub.requests[:2]
        self.assertFalse(a["zstd"])
        self.assertNotIn("Content-Encoding", a["headers"])
        self.assertTrue(b["zstd"])
        self.assertEqual(b["headers"].get("Content-Encoding"), "zstd")
        self.assertLess(b["wire"], len(b["body"]))
        c.close()

    def test_compress_false(self):
        c = self.client(compress=False)
        for i in range(50):
            c.count("p%d" % i)
        c.flush()
        self.assertFalse(self.stub.requests[0]["zstd"])
        c.close()

    @unittest.skipUnless(HAVE_ZSTD, "no zstd in this Python")
    def test_encoding_fallback(self):
        for status in (415, 400):
            self.stub.requests.clear()
            self.stub.script.append((status, {}))
            c = self.client()
            for i in range(20):
                c.count("p%d" % i)
            c.flush()
            for i in range(20):
                c.count("r%d" % i)
            c.flush()
            a, b, d = self.stub.requests[:3]
            self.assertTrue(a["zstd"])
            self.assertFalse(b["zstd"])
            self.assertEqual(a["body"], b["body"])
            self.assertFalse(d["zstd"], "compression stays off")
            self.assertEqual(c.stats(), {"sent": 40, "failed": 0, "dropped": 0})
            c.close()

    # -- retries -----------------------------------------------------------------------------

    def test_retry_classification(self):
        c = self.client(compress=False)
        for status in (502, 504):
            self.stub.requests.clear()
            self.stub.script.append((status, {}))
            c.count("r")
            c.flush()
            self.assertEqual(len(self.stub.requests), 2, "HTTP %d should be retried" % status)
        for status in (429, 503):
            self.stub.requests.clear()
            before = c.stats()["failed"]
            self.stub.script.append((status, {}))
            c.count("r")
            c.flush()
            self.assertEqual(len(self.stub.requests), 2, "HTTP %d without Retry-After is retried" % status)
            self.assertEqual(c.stats()["failed"], before)
            self.stub.requests.clear()
            self.stub.script.append((status, {"Retry-After": "0"}))
            c.count("r")
            c.flush()
            self.assertEqual(len(self.stub.requests), 2, "HTTP %d with Retry-After is retried" % status)
        for status in (400, 401, 403, 404, 409, 413, 422, 500):
            self.stub.requests.clear()
            self.stub.script.append((status, {}))
            c.count("n")
            c.flush()
            time.sleep(0.05)
            self.assertEqual(len(self.stub.requests), 1, "HTTP %d must not be retried" % status)
        c.close()

    def test_do_not_retry_body_is_final(self):
        body = b'{"status":"error","msg":"Do Not Retry, status unknown"}'
        c = self.client(compress=False)
        for headers in ({}, {"Retry-After": "0"}):
            for status in (503, 429, 502):
                self.stub.requests.clear()
                before = c.stats()["failed"]
                self.stub.script.append((status, headers, body))
                c.count("r")
                c.flush()
                time.sleep(0.05)
                self.assertEqual(len(self.stub.requests), 1, (status, headers))
                self.assertEqual(c.stats()["failed"], before + 1)
        c.close()

    def test_timeout_still_retried(self):
        c = self.client(compress=False, timeout=1)
        self.stub.script.append("reset")
        c.count("r")
        c.flush()
        self.assertEqual(len(self.stub.requests), 2)
        c.close()

    def test_big_batch_429_lowers_cap_and_delivers_all(self):
        self.stub.max_points = 100
        c = self.client(compress=False, flush_interval=30)
        self.assertEqual(c.batch_points_cap, 1000)
        for i in range(500):
            c.value("v", i)
        c.flush(20)
        self.assertEqual(c.batch_points_cap, 100)
        self.assertEqual(c.stats(), {"sent": 500, "failed": 0, "dropped": 0})
        ok = [r for r in self.stub.requests if len(json.loads(r["body"])["data"]) <= 100]
        self.assertTrue(all(len(json.loads(r["body"])["data"]) <= 100 for r in ok))
        values = sorted(json.loads(r["body"])["data"][i]["value"] for r in ok
                        for i in range(len(json.loads(r["body"])["data"])))
        self.assertEqual(values, list(range(500)))
        self.assertEqual(len(self.stub.stored), 500)
        self.assertEqual(self.stub.dups(), 0)
        ts = [p["t"] for r in ok for p in json.loads(r["body"])["data"]]
        self.assertTrue(all(abs(t - int(time.time())) <= 5 for t in ts))
        c.close()

    def test_cap_stays_without_such_429_and_exactly_100_does_not_lower(self):
        c = self.client(compress=False)
        for i in range(300):
            c.value("v", i)
        c.flush()
        self.assertEqual(c.batch_points_cap, 1000)
        self.stub.requests.clear()
        self.stub.script.append((429, {"Retry-After": "0"}))
        for i in range(100):
            c.value("w", i)
        c.flush()
        self.assertEqual(len(self.stub.requests), 2, "a 100-point 429 is resent as is")
        self.assertEqual(self.stub.requests[0]["body"], self.stub.requests[1]["body"])
        self.assertEqual(c.batch_points_cap, 1000)
        c.close()

    # -- 429/503 without Retry-After: retried, then put back (never failed) --------------------

    def bare_exhausted(self, status):
        self.stub.script.extend([(status, {})] * 5)
        c = self.client(timeout=20)
        for i in range(3):
            c.value("v", i)
        c.flush()
        return c

    def test_bare_503_retried_then_stored_once(self):
        self.stub.script.append((503, {}))
        c = self.client(timeout=10)
        c.count("r")
        c.flush()
        self.assertEqual(len(self.stub.requests), 2)
        self.assertEqual(len(self.stub.stored), 1)
        self.assertEqual(self.stub.dups(), 0)
        self.assertEqual(c.stats(), {"sent": 1, "failed": 0, "dropped": 0})
        c.close()

    def check_bare_exhausted(self, status):
        c = self.bare_exhausted(status)
        b = c._batcher
        self.assertEqual(len(self.stub.requests), 5)
        self.assertEqual(c.stats(), {"sent": 0, "failed": 0, "dropped": 0})
        self.assertEqual(len(b._buf), 3, "the points are back in the buffer")
        self.assertEqual(c.batch_points_cap, 1000, "a bare answer does not lower the cap")
        sent = self.stub.items(0)
        self.assertEqual([(p["stat"], p["value"], p["t"]) for p in sent],
                         [("v", i, sent[0]["t"]) for i in range(3)])
        back = [json.loads(item.decode() + "}") for _, item in b._buf]
        self.assertEqual([(p["value"], p["t"]) for p in back], [(p["value"], p["t"]) for p in sent],
                         "same order, same t")
        self.assertGreater(b._not_before, time.monotonic() + 0.1, "the client waits before sending again")
        self.assertEqual(len(self.stub.stored), 0)
        c.flush(10)  # the stub recovered
        self.assertEqual(len(self.stub.stored), 3)
        self.assertEqual(self.stub.dups(), 0)
        self.assertEqual(c.stats(), {"sent": 3, "failed": 0, "dropped": 0})
        c.close()

    def test_bare_503_exhausted_requeued_then_stored_once(self):
        self.check_bare_exhausted(503)

    def test_bare_429_exhausted_requeued_then_stored_once(self):
        self.check_bare_exhausted(429)

    def test_bare_requeue_overflow_drops_only_oldest(self):
        drops = []
        self.stub.script.extend([(503, {})] * 5)
        c = self.client(timeout=20, compress=False, on_drop=lambda n, t: drops.append((n, t)))
        b = c._batcher
        real_ensure = b._ensure_thread
        b._ensure_thread = lambda: None
        for i in range(ezstat.MAX_BUFFER_POINTS):
            c.value("v", i)
        real_post = b._post
        calls = []

        def post(batch, timeout=None):
            calls.append(1)
            if len(calls) == 5:  # the buffer fills up while the last try is in flight
                for i in range(1000):
                    c.value("w", i)
            return real_post(batch, timeout)

        b._post = post
        c.flush()
        self.assertEqual(c.stats()["failed"], 0)
        self.assertEqual(c.dropped, 1000)
        self.assertEqual(sum(n for n, _ in drops), 1000)
        self.assertEqual(len(b._buf), ezstat.MAX_BUFFER_POINTS)
        # the oldest 1,000 (the requeued batch) went; the newest are all still there
        self.assertIn(b'"v"', b._buf[0][1])
        self.assertIn(b'"value":1000,', b._buf[0][1])
        self.assertIn(b'"w"', b._buf[-1][1])
        b._buf.clear()
        b._buf_bytes = 0
        b._ensure_thread = real_ensure
        c.close()

    def test_bare_503_no_retry_storm(self):
        self.stub.script.extend([(503, {})] * 100)
        c = self.client(timeout=2, backoff_base=0.1)
        c.count("r")
        c.flush(3)
        time.sleep(1.0)
        times = [r["t"] for r in self.stub.requests]
        self.assertLessEqual(len(times), 8, "waits grow, no tight loop")
        gaps = [b - a for a, b in zip(times, times[1:])]
        self.assertGreater(gaps[2], gaps[0], "the waits grow")
        b = c._batcher
        with b._lock:
            b._buf.clear()
            b._buf_bytes = 0
            b._carry = None
        c.close(1)

    def test_503_with_retry_after_still_honoured(self):
        self.stub.script.append((503, {"Retry-After": "1"}))
        c = self.client(timeout=5)
        c.count("r")
        c.flush()
        a, b = self.stub.requests[:2]
        self.assertGreaterEqual(b["t"] - a["t"], 1.0)
        self.assertEqual(len(c._batcher._buf), 0)
        c.close()

    def test_429_with_retry_after_on_big_batch_lowers_cap(self):
        self.stub.script.append((429, {"Retry-After": "0"}))
        c = self.client(compress=False)
        for i in range(300):
            c.value("v", i)
        c.flush()
        self.assertEqual(c.batch_points_cap, 100)
        self.assertEqual(len(self.stub.stored), 300)
        c.close()

    def test_flush_deadline_holds_with_long_bare_waits(self):
        self.stub.script.extend([(503, {})] * 100)
        c = self.client(timeout=2, backoff_base=5.0)
        c.count("r")
        start = time.monotonic()
        c.flush(1)
        self.assertLess(time.monotonic() - start, 3.0)
        b = c._batcher
        with b._lock:
            b._buf.clear()
            b._buf_bytes = 0
            b._carry = None
        c.close(1)

    def test_retry_after_honoured(self):
        self.stub.script.append((429, {"Retry-After": "1"}))
        c = self.client(timeout=4)
        c.count("r")
        c.flush()
        a, b = self.stub.requests[:2]
        self.assertGreaterEqual(b["t"] - a["t"], 1.0)
        c.close()

    def test_max_tries(self):
        self.stub.script.extend([(503, {"Retry-After": "0"})] * 5)
        c = self.client(timeout=20)
        c.count("r")
        c.flush()
        self.assertEqual(len(self.stub.requests), 5)
        self.assertEqual(c.stats(), {"sent": 0, "failed": 1, "dropped": 0})
        self.assertEqual(len({r["body"] for r in self.stub.requests}), 1)
        c.close()

    def test_backoff(self):
        self.assertEqual(ezstat.backoff_seconds(1, lambda: 0), 0.5)
        self.assertEqual(ezstat.backoff_seconds(1, lambda: 1), 1.0)
        self.assertEqual(ezstat.backoff_seconds(3, lambda: 1), 4.0)
        self.assertEqual(ezstat.backoff_seconds(30, lambda: 1), 30.0)

    def test_ikeys_same_across_retries(self):
        self.stub.script.extend([(503, {"Retry-After": "0"}), "reset", (429, {"Retry-After": "0"})])
        c = self.client()
        for i in range(30):
            c.value("v%d" % (i % 3), i)
        c.flush(5)
        self.assertEqual(len(self.stub.requests), 4)
        bodies = [r["body"] for r in self.stub.requests]
        self.assertEqual(len(set(bodies)), 1, "every try sends the same bytes")
        data = json.loads(bodies[0])
        sender, seq = data["batch"].split(":")
        ikeys = [p["ikey"] for p in data["data"]]
        self.assertEqual(ikeys[7], ezstat.batch_ikey(ikeys[0][:16], int(seq), 7))
        self.assertEqual(c.stats()["sent"], 30)
        c.close()

    def test_batch_ikey_limits(self):
        self.assertRegex(ezstat.batch_ikey("abcdefghijklmn_-", 9007199254740991, 999), IKEY_RE)

    # -- timestamps --------------------------------------------------------------------------

    def test_t_is_the_second_the_point_was_recorded(self):
        c = self.client(flush_interval=30)
        before = int(time.time())
        c.count("early")
        time.sleep(1.2)
        c.flush()
        after = int(time.time())
        t = self.stub.items(0)[0]["t"]
        self.assertGreaterEqual(t, before)
        self.assertLessEqual(t, before + 1, "t is taken when the point is recorded")
        self.assertLess(t, after, "t is not the time the batch was sent")
        c.close()

    def test_retry_resends_the_same_t(self):
        self.stub.script.extend([(503, {"Retry-After": "0"}), "ok"])
        c = self.client()
        c.count("a")
        c.value("b", 1.5)
        c.flush(5)
        self.assertEqual(len(self.stub.requests), 2)
        first = self.stub.items(0)
        second = self.stub.items(1)
        self.assertEqual([p["t"] for p in first], [p["t"] for p in second])
        self.assertEqual(self.stub.requests[0]["body"], self.stub.requests[1]["body"])
        self.assertEqual(len({p["t"] for p in first}), 1)
        c.close()

    # -- the bounded buffer ------------------------------------------------------------------

    def test_buffer_overflow_counted(self):
        drops = []
        c = self.client(on_drop=lambda n, total: drops.append((n, total)))
        b = c._batcher
        b._ensure_thread = lambda: None  # hold everything in the buffer
        for i in range(ezstat.MAX_BUFFER_POINTS + 25):
            c.count("s%d" % i)
        self.assertEqual(len(b._buf), ezstat.MAX_BUFFER_POINTS)
        self.assertEqual(c.dropped, 25)
        self.assertEqual(c.stats()["dropped"], 25)
        self.assertEqual(len(drops), 25)
        self.assertEqual(drops[-1], (1, 25))
        self.assertIn(b'"s25"', b._buf[0][1])
        b._buf.clear()
        b._buf_bytes = 0
        c.close()

    def test_full_buffer_sends_in_requests_of_at_most_1000_points(self):
        drops = []
        c = self.client(on_drop=lambda n, total: drops.append((n, total)))
        b = c._batcher
        real_ensure = b._ensure_thread
        b._ensure_thread = lambda: None  # hold everything in the buffer
        for i in range(ezstat.MAX_BUFFER_POINTS + 25):
            c.count("s%d" % i)
        b._ensure_thread = real_ensure
        self.assertEqual(len(b._buf), ezstat.MAX_BUFFER_POINTS)
        c.flush(60)
        sizes = [len(self.stub.items(i)) for i in range(len(self.stub.requests))]
        self.assertTrue(sizes)
        self.assertLessEqual(max(sizes), 1000, "a 1,000-point batch fits the 10,000-point buffer")
        self.assertEqual(sum(sizes), ezstat.MAX_BUFFER_POINTS)
        self.assertEqual(c.dropped, 25)
        self.assertEqual(len(drops), 25)
        self.assertEqual(c.stats()["sent"], ezstat.MAX_BUFFER_POINTS)
        self.assertEqual(c.stats()["dropped"], 25)
        c.close()

    # -- integration -------------------------------------------------------------------------

    def test_integration_partial_503_zero_dups(self):
        # 1,200 points go out as two requests (the 64 KiB cap splits them). Each is partly
        # stored before an error, then sent again whole: same bytes, same ikeys, same t.
        self.stub.script.extend(["partial503", "ok",
                                 "reset-after-store", "partial503", "ok",
                                 "ok", "ok", "ok"])
        c = self.client(backoff_base=0.01)
        offered = 1200
        for i in range(offered):
            c.count("stat_%d" % (i % 7))
        c.close(30)
        st = c.stats()
        self.assertEqual(st["sent"], offered, st)
        self.assertEqual(st["failed"], 0)
        self.assertEqual(len(self.stub.stored), offered, "stored = offered: all points delivered, no duplicates")
        self.assertGreater(self.stub.dups(), 0, "the retries really re-sent stored points")
        sizes = [len(self.stub.items(i)) for i in range(len(self.stub.requests))]
        self.assertLessEqual(max(sizes), 1000)
        # The tries re-send whole batches, so the points offered across requests are more than
        # the points stored once each.
        self.assertGreaterEqual(sum(sizes), offered)


if __name__ == "__main__":
    unittest.main()
