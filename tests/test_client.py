"""Run: python -m unittest discover -s tests  (spins up a local fake EzStat; no network)."""
import http.server, json, threading, unittest, urllib.parse
from ezstat_client import EzStat, EzStatError

SEEN = []
REPLY = {"code": 200, "body": {"status": 200, "msg": "ok"}}


class H(http.server.BaseHTTPRequestHandler):
    def _reply(self, code, obj):
        b = json.dumps(obj).encode(); self.send_response(code); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        ctype = self.headers.get("Content-Type", "")
        if "application/json" in ctype:
            payload = json.loads(raw.decode())
        else:
            payload = dict(urllib.parse.parse_qsl(raw.decode()))
        SEEN.append(("POST", self.path, payload, dict(self.headers)))
        self._reply(REPLY["code"], REPLY["body"])

    def do_GET(self):
        SEEN.append(("GET", self.path, None, dict(self.headers)))
        self._reply(REPLY["code"], REPLY["body"] if REPLY["body"] is not None else {"stats": []})

    def log_message(self, *a):
        pass


class T(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = http.server.HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
        cls.url = f"http://127.0.0.1:{cls.srv.server_port}"

    def setUp(self):
        SEEN.clear()
        REPLY["code"] = 200
        REPLY["body"] = {"status": 200, "msg": "ok"}

    def test_count_value_default_no_strict(self):
        ez = EzStat("KEY", base_url=self.url)
        self.assertEqual(ez.count("signups", 3, timestamp=1700000000), {"status": 200, "msg": "ok"})
        ez.value("latency ms", 142.5, ikey="k1")
        m, path, f, h = SEEN[-2]
        self.assertEqual((m, path, f["stat"], f["count"], f["t"]), ("POST", "/ez", "signups", "3", "1700000000"))
        self.assertNotIn("X-Ezstat-Strict", {k.title(): k for k in h} and h)
        self.assertFalse(any(k.lower() == "x-ezstat-strict" for k in h))
        self.assertTrue(h["User-Agent"].startswith("ezstat-client-python/"))
        self.assertEqual(SEEN[-1][2]["value"], "142.5")
        self.assertEqual(SEEN[-1][2]["ikey"], "k1")

    def test_strict_header(self):
        ez = EzStat("KEY", base_url=self.url, strict=True)
        ez.count("signups")
        h = SEEN[-1][3]
        self.assertEqual(h.get("X-Ezstat-Strict") or h.get("X-EzStat-Strict"), "1")

    def test_batch_json(self):
        ez = EzStat("KEY", base_url=self.url)
        ez.batch([
            {"stat": "a", "count": 1},
            {"stat": "b", "value": 1.6, "t": 1700000000, "ikey": "id-1"},
        ])
        m, path, payload, h = SEEN[-1]
        self.assertEqual((m, path), ("POST", "/ez"))
        self.assertIn("application/json", h.get("Content-Type", ""))
        self.assertEqual(payload, {
            "ezkey": "KEY",
            "data": [
                {"stat": "a", "count": 1},
                {"stat": "b", "value": 1.6, "t": 1700000000, "ikey": "id-1"},
            ],
        })

    def test_reads(self):
        REPLY["body"] = {"stats": []}
        ez = EzStat("KEY", base_url=self.url)
        ez.get_stat("latency ms", start="2026-12-01T00:00:00Z")
        m, path, _, h = SEEN[-1]
        self.assertEqual(path, "/api/v1/stats/latency%20ms?from=2026-12-01T00%3A00%3A00Z")
        self.assertEqual(h["Authorization"], "Bearer KEY")

    def test_http_200_status_error_raises_with_msg(self):
        REPLY["body"] = {"status": "error", "msg": "datapoint limit reached. Upgrade at /pricing"}
        with self.assertRaises(EzStatError) as c:
            EzStat("KEY", base_url=self.url).count("x")
        self.assertEqual(c.exception.status, 200)
        self.assertEqual(c.exception.msg, "datapoint limit reached. Upgrade at /pricing")

    def test_empty_batch_and_strict_429(self):
        REPLY["body"] = {"status": "error", "msg": "empty data array"}
        with self.assertRaises(EzStatError) as c:
            EzStat("KEY", base_url=self.url).batch([])
        self.assertEqual(c.exception.msg, "empty data array")

        REPLY["code"] = 429
        REPLY["body"] = {"status": "error", "msg": "datapoint limit reached"}
        with self.assertRaises(EzStatError) as c:
            EzStat("KEY", base_url=self.url, strict=True).count("x")
        self.assertEqual(c.exception.status, 429)
        self.assertEqual(c.exception.msg, "datapoint limit reached")

    def test_v1_error_field_and_bad_names(self):
        REPLY["code"] = 401
        REPLY["body"] = {"error": "bad key"}
        with self.assertRaises(EzStatError) as c:
            EzStat("KEY", base_url=self.url).list_stats()
        self.assertEqual(c.exception.status, 401)
        self.assertEqual(c.exception.msg, "bad key")
        with self.assertRaises(EzStatError):
            EzStat("KEY", base_url=self.url).count("a&b")
        self.assertFalse(hasattr(EzStat("KEY", base_url=self.url), "list_alerts"))


if __name__ == "__main__":
    unittest.main()
