"""EzStat Python SDK - Simple stat tracking for your apps."""

import atexit
import email.utils
import http.client
import json
import logging
import math
import os
import random
import re
import select
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
import urllib.parse
import weakref
from base64 import b64encode, urlsafe_b64encode
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, Optional, Tuple, Union

__version__ = "0.4.2"

# Batching (on by default). Failures are logged here; silent unless the application configures logging.
_log = logging.getLogger("ezstat")
_log.addHandler(logging.NullHandler())

MAX_BATCH_POINTS = 1000
# The server takes 1000 points or 1,000,000 bytes per request; a batch never carries more than
# 1,000 points and stays far below the byte cap.
MAX_BATCH_BYTES = 64 * 1024
# A batch goes out when its oldest waiting point has waited this long (the default; a client
# may ask for another interval, up to MAX_FLUSH_INTERVAL, or for fast mode).
FLUSH_INTERVAL = 10.0
# The longest interval a client may ask for; a longer one is clamped to this.
MAX_FLUSH_INTERVAL = 30.0
# fast=True: 1 s instead of the default, for alert-critical keys.
FAST_FLUSH_INTERVAL = 1.0
# A timed flush waits the interval in use times a factor drawn from [1 - j, 1 + j], j =
# flush_jitter (default 0.2: 8 s to 12 s on the default interval, 0.8 s to 1.2 s in fast mode),
# drawn again for every flush, so clients started together do not flush in lockstep. 0 turns it
# off (the wait is exactly the interval); larger values are capped at MAX_FLUSH_JITTER. The
# jittered wait is not clamped to MAX_FLUSH_INTERVAL: a 30 s interval may wait up to 36 s.
FLUSH_JITTER = 0.2
MAX_FLUSH_JITTER = 0.5
MAX_BUFFER_POINTS = 10000
# Tries per batch, the first included. Retries back off exponentially with jitter.
MAX_TRIES = 5
BACKOFF_BASE = 0.5
BACKOFF_MAX = 30.0
CONNECT_RETRY_WAIT = 1.0  # kept for compatibility; retries use the backoff now
MAX_RETRY_AFTER = 300.0
# A batch of this many points or more is sent zstd-compressed (level 3); smaller ones never are.
COMPRESS_MIN_POINTS = 10
ZSTD_LEVEL = 3
# A compressed body larger than this goes uncompressed (the server's compressed-body cap).
MAX_COMPRESSED_BYTES = 256 * 1024
# What one point's ikey adds to its JSON at most: ,"ikey":"<16 + up to 11 + 1 + up to 3>".
_IKEY_ITEM_BYTES = 41
# What the batch token adds to the body at most: ,"batch":"<32 hex>:<up to 16 digits>".
_TOKEN_BYTES = 60
KEEPALIVE_IDLE = 30.0
# Single points (batching off) reuse connections. An idle one is closed after this, before a
# server's own idle limit, so a connection the server has closed is rarely picked.
POINT_IDLE = 15.0
POINT_MAX_IDLE = 8
# The background sender goes back to sleep for good when nothing has been queued for this
# long: a client that is built per call must not leave a thread behind. The next point
# starts it again.
SENDER_IDLE_EXIT = 30.0
MAX_ABS_NUMBER = 1e15
MAX_STAT_NAME_LENGTH = 128
USER_AGENT = "ezstat-python/" + __version__


def _flush_interval_seconds(value: Any) -> Optional[float]:
    """The interval a `flush_interval` option names, or None when it names none: not a number,
    zero or less. A longer interval than MAX_FLUSH_INTERVAL is clamped to it."""
    if isinstance(value, bool):  # True/False is a flag, not an interval
        return None
    try:
        seconds = float(value)
    except OverflowError:  # a number too large for a float: far above the clamp
        return MAX_FLUSH_INTERVAL
    except (TypeError, ValueError):
        return None
    if math.isnan(seconds) or seconds <= 0:
        return None
    return min(seconds, MAX_FLUSH_INTERVAL)


def _resolve_flush_interval(value: Any, fast: Any = False) -> float:
    """The scheduled wait before a batch with an old point goes out. An explicit interval wins
    over fast mode; one that names no interval falls back to the default, fast mode included.
    Without an interval: 1 s in fast mode, 10 s otherwise."""
    if value is not None:
        seconds = _flush_interval_seconds(value)
        return FLUSH_INTERVAL if seconds is None else seconds
    return FAST_FLUSH_INTERVAL if fast else FLUSH_INTERVAL


class EzStat:
    """EzStat client for tracking stats.

    Usage:
        client = EzStat("your_api_key")
        client.count("page_views")  # Increment by 1
        client.value("load_time", 42.5)  # Record a value
    """
    def __init__(self, api_key: str, timeout: int = 5, batch: bool = True, keepalive: bool = True,
                 batching: Optional[bool] = None, compress: bool = True, max_tries: int = MAX_TRIES,
                 backoff_base: float = BACKOFF_BASE, on_drop: Optional[Any] = None,
                 flush_interval: Optional[float] = None, fast: bool = False,
                 flush_jitter: float = FLUSH_JITTER):
        """batch (or batching): keep points in memory and send them together (default on);
        False sends each point at once. compress: zstd for batches of 10 points or more.
        max_tries: tries per batch, the first included. on_drop(n, total): called when the
        buffer is full and its oldest point is dropped. flush_interval: seconds a point may
        wait before its batch goes out (default 10; above 30 it is clamped to 30; zero,
        negative or not a number means the default). fast: 1 s instead of 10 s; an explicit
        flush_interval wins over it. flush_jitter (default 0.2): each timed flush waits the
        interval in use times a factor drawn from [1 - flush_jitter, 1 + flush_jitter], again
        for every flush; 0 turns it off, at most 0.5. The jittered wait is not clamped to 30 s."""
        if batching is not None:
            batch = batching
        self.api_key = api_key
        self.timeout = timeout
        self.base_url = "https://api.ezstat.dev/api/ez"
        self.compress = bool(compress)
        self.fast = bool(fast)
        self.flush_interval = _resolve_flush_interval(flush_interval, self.fast)
        try:
            self.max_tries = max(1, min(int(max_tries), 20))
        except (TypeError, ValueError):
            self.max_tries = MAX_TRIES
        try:
            self.backoff_base = max(0.0, float(backoff_base))
        except (TypeError, ValueError):
            self.backoff_base = BACKOFF_BASE
        self.on_drop = on_drop if callable(on_drop) else None
        self.flush_jitter = flush_jitter_option(flush_jitter)
        self._batch_points_cap = MAX_BATCH_POINTS
        # keepalive=False sends every single point on a new connection, as 0.2.1 did.
        self.keepalive = keepalive
        self._pool = _PointPool()
        self._counts_lock = threading.Lock()
        self._counts = {"sent": 0, "failed": 0, "dropped": 0}
        # An https:// proxy cannot carry a batch, so such a client sends one point per request.
        self._batcher = _Batcher(self) if batch and _batch_transport_ok(self.base_url) else None
        _CLIENTS.add(self)
        _register_fork_hook()  # not at import: only a client needs it

    def __getstate__(self) -> Dict[str, Any]:
        """What pickle and deepcopy copy: no lock and no batcher (they cannot cross a process)."""
        state = dict(self.__dict__)
        state.pop("_counts_lock", None)
        state.pop("_batcher", None)
        state.pop("_pool", None)  # sockets do not cross a process or a pickle
        state.pop("on_drop", None)  # a callback may not pickle
        return state

    def __setstate__(self, state: Dict[str, Any]) -> None:
        self.__dict__.update(state)
        self._counts_lock = threading.Lock()
        self._batcher = None  # type: Optional[_Batcher]
        self._pool = _PointPool()
        self.__dict__.setdefault("keepalive", True)
        self.__dict__.setdefault("compress", True)
        self.__dict__.setdefault("max_tries", MAX_TRIES)
        self.__dict__.setdefault("backoff_base", BACKOFF_BASE)
        self.__dict__.setdefault("on_drop", None)
        self.__dict__.setdefault("fast", False)
        self.__dict__.setdefault("flush_interval", FLUSH_INTERVAL)
        self.__dict__.setdefault("flush_jitter", FLUSH_JITTER)
        self.__dict__.setdefault("_batch_points_cap", MAX_BATCH_POINTS)
        # A copy made by pickle.loads, copy or deepcopy must be reset after fork like any client.
        _CLIENTS.add(self)
        _register_fork_hook()

    @property
    def batch_points_cap(self) -> int:
        """Most points the client puts in one batch: 1,000 at first, 100 for the rest of its
        life once the server refused a bigger batch with 429 and a Retry-After. Read-only."""
        return getattr(self, "_batch_points_cap", MAX_BATCH_POINTS)

    def _after_fork_in_child(self) -> None:
        """A child must never inherit a lock its parent held, nor its parent's connections."""
        self._counts_lock = threading.Lock()
        self._pool = _PointPool()

    def _single_url(self) -> str:
        """The per-point endpoint. base_url is the batch endpoint (.../api/ez); a point goes
        to .../ez, as in the JavaScript SDK; a trailing slash is ignored for that match. Any
        other base_url is used as given."""

        trimmed = self.base_url.rstrip("/")
        if trimmed.endswith("/api/ez"):
            return trimmed[: -len("/api/ez")] + "/ez"
        return self.base_url

    def _send(self, stat: str, count: Optional[int] = None, value: Optional[Union[int, float]] = None) -> bool:
        """Send one stat to the EzStat API. Returns True on success, False on error.

        The request is a POST with the key and the point in the form-encoded body, never in the
        URL (the StatHat-compatible /ez form that the JavaScript SDK uses). An HTTP 200 whose
        JSON body has "status": "error" is a failure too: the server can refuse a point that way.
        """

        fields = {"ezkey": self.api_key, "stat": stat}

        if count is not None:
            fields["count"] = str(count)

        if value is not None:
            fields["value"] = str(value)

        data = urllib.parse.urlencode(fields).encode("ascii")
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "application/json",
            "User-Agent": USER_AGENT,
        }

        timeout = _request_timeout(self.timeout)
        if not self.keepalive:
            return self._send_once(data, headers, timeout)
        try:
            return self._pool.send(self._single_url(), data, headers, timeout)
        except _NoKeepAlive:  # a proxy this module cannot speak to: urllib's path
            return self._send_once(data, headers, timeout)
        except Exception:
            return False

    def _send_once(self, data: bytes, headers: Dict[str, str], timeout: Optional[float]) -> bool:
        """keepalive=False: one request on a new connection (urllib, as 0.2.1)."""
        try:
            req = urllib.request.Request(self._single_url(), data=data, headers=headers, method="POST")
            # Redirects are not followed: urllib would re-send a 301/302 as a GET to the new
            # host, and the answer from that host is not EzStat's verdict. A 3xx is a failure.
            # The opener is built per call, so the proxy variables of the moment are used.
            with _no_redirect_opener().open(req, timeout=timeout) as response:
                if not 200 <= response.status < 300:
                    return False
                return not _refused(response.read(65536))

        except urllib.error.HTTPError as exc:  # a 4xx/5xx answer: the point did not land
            exc.close()
            return False
        except Exception:
            return False

    def count(self, stat: str, increment: int = 1) -> bool:
        """Increment a stat by a count (default: 1).

        With batching on, returns True when the point is queued."""

        if self._batcher is not None:
            return self._batcher.add(stat, "count", increment)
        return self._tally(self._send(stat, count=increment))

    def value(self, stat: str, val: Union[int, float]) -> bool:
        """Record a value for a stat.

        With batching on, returns True when the point is queued."""

        if self._batcher is not None:
            return self._batcher.add(stat, "value", val)
        return self._tally(self._send(stat, value=val))

    def flush(self, timeout: Optional[float] = None) -> None:
        """With batching on: send every queued point now, for up to `timeout` seconds
        (default: the client's timeout). It never waits longer: points it could not send in
        that time stay queued, and a batch it tried and failed is counted failed."""

        if self._batcher is not None:
            self._batcher.flush(timeout)

    def close(self, timeout: Optional[float] = None) -> None:
        """With batching on: send what is still queued, for up to `timeout` seconds
        (default: the client's timeout), then stop. Later points are refused. It also closes the
        idle connections kept for single points; the client opens a new one if used again."""

        try:
            if self._batcher is not None:
                self._batcher.close(timeout)
        finally:
            self._pool.close()  # the idle connections of single points; the client still works

    def stats(self) -> Dict[str, int]:
        """Points sent, failed and dropped by this client so far."""

        with self._counts_lock:
            return dict(self._counts)

    @property
    def dropped(self) -> int:
        """Points dropped because the buffer was full (the oldest go first)."""

        with self._counts_lock:
            return self._counts["dropped"]

    def _tally(self, ok: bool) -> bool:
        self._add_count("sent" if ok else "failed", 1)
        return ok

    def _add_count(self, name: str, n: int) -> None:
        if n:
            with self._counts_lock:
                self._counts[name] += n


# --- batching -------------------------------------------------------------------------------

# The server stores a batch whole or not at all, so one point it refuses would refuse its whole
# batch. Each point is checked here first, with the rule the server applies to stat names.
_TRIM = (
    "\u0009\u000a\u000b\u000c\u000d\u0020\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005"
    "\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
)
_MARKUP_CHARS = re.compile("[<>\"'&]")
_NAME_CHARS = re.compile(r"[a-zA-Z0-9_\-. ]+")
_DIGITS = re.compile(r"[0-9]+")


def _strip_tags(s: str) -> str:
    start = s.find("<")
    if start == -1:
        return s
    out = []
    pos = 0
    while start != -1:
        end = s.find(">", start + 1)
        if end == -1:
            break
        out.append(s[pos:start])
        pos = end + 1
        start = s.find("<", pos)
    return "".join(out) + s[pos:]


def _stat_name_ok(stat: Any) -> bool:
    if not isinstance(stat, str) or stat.strip(_TRIM) == "":
        return False
    cleaned = _MARKUP_CHARS.sub("", _strip_tags(stat)).strip(_TRIM)
    return 0 < len(cleaned) <= MAX_STAT_NAME_LENGTH and _NAME_CHARS.fullmatch(cleaned) is not None


def _number_json(x: Any) -> Optional[str]:
    """The JSON text for a count or value, or None if the server would refuse it."""
    if isinstance(x, bool):
        return None
    if isinstance(x, int):
        return str(int(x)) if abs(x) <= MAX_ABS_NUMBER else None
    try:
        f = float(x)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(f) or abs(f) > MAX_ABS_NUMBER:
        return None
    return json.dumps(f)


def _retry_after_seconds(header: Optional[str]) -> Optional[float]:
    """Seconds to wait from a Retry-After header (delta-seconds or HTTP-date), or None."""
    if header is None:
        return None
    text = header.strip()
    if _DIGITS.fullmatch(text):
        # Leading zeros say nothing about the size: "0000005" is 5, not the cap.
        digits = text.lstrip("0")
        if len(digits) > 6:
            return MAX_RETRY_AFTER  # far past the cap: no need to convert it
        return min(float(int(digits or "0")), MAX_RETRY_AFTER)
    try:
        when = email.utils.parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    seconds = (when - datetime.now(timezone.utc)).total_seconds()
    return min(max(seconds, 0.0), MAX_RETRY_AFTER)


_ACCEPTED, _RETRY, _ENCODING, _FAILED = "accepted", "retry", "encoding", "failed"
_BARE = "bare"  # 429/503 without a usable Retry-After: retried, then requeued, never failed
_SPLIT = "split"  # 429 with Retry-After: the server refused the batch as a whole
SPLIT_POINTS = 100  # the cap a client falls back to after such a 429
NO_RETRY_TEXT = b"do not retry"
NO_RETRY_SCAN = 64 * 1024
# Kept for code that imported the 0.2 names.
_RETRY_AFTER = _CONNECT_FAIL = _RETRY


def backoff_seconds(tries: int, rand: Optional[Any] = None, base: float = BACKOFF_BASE) -> float:
    """The wait before retry number `tries` (1 = the first retry): exponential, capped at
    BACKOFF_MAX, with jitter (between half and all of the step)."""
    cap = min(BACKOFF_MAX, base * (2 ** max(int(tries), 1)))
    r = (rand if rand is not None else random.random)()
    return cap / 2 + r * (cap / 2)


def flush_jitter_option(value: Any) -> float:
    """The flush_jitter option as used: a finite number clamped to 0..MAX_FLUSH_JITTER;
    anything else (None, a bool, a string, NaN) is the default, FLUSH_JITTER."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return FLUSH_JITTER
    v = float(value)
    if not math.isfinite(v):
        return FLUSH_JITTER
    return min(MAX_FLUSH_JITTER, max(0.0, v))


def flush_wait(interval: Optional[float] = None, jitter: Any = FLUSH_JITTER,
               rand: Optional[Any] = None) -> float:
    """The wait of one timed flush: `interval` (default FLUSH_INTERVAL) times a factor drawn
    uniformly from [1 - jitter, 1 + jitter] with `rand` (a callable giving [0, 1), default
    random.random). A jitter of 0 gives the interval itself. Size-triggered flushes never
    wait for this."""
    if interval is None:
        interval = FLUSH_INTERVAL
    j = flush_jitter_option(jitter)
    if j == 0:
        return interval
    try:
        r = float((rand if rand is not None else random.random)())
    except (TypeError, ValueError):
        r = 0.5
    if not math.isfinite(r):
        r = 0.5
    r = min(1.0, max(0.0, r))
    return interval * (1 + j * (2 * r - 1))


def batch_ikey(prefix: str, seq: int, index: int) -> str:
    """The ikey of point `index` of a batch: the sender's 16-character prefix, the batch
    sequence in base 36, "-", the index. 1 to 32 characters of [A-Za-z0-9_-], as the server
    requires. The same batch always carries the same ikeys."""
    digits = "0123456789abcdefghijklmnopqrstuvwxyz"
    n = int(seq)
    out = ""
    while True:
        n, r = divmod(n, 36)
        out = digits[r] + out
        if n == 0:
            break
    return "%s%s-%d" % (prefix, out, index)


def _zstd_compressor() -> Optional[Any]:
    """A function bytes -> zstd frame at level 3, or None when this Python has no zstd
    (compression.zstd from 3.14, or the zstandard package)."""
    try:
        from compression import zstd as _z  # type: ignore

        return lambda data: _z.compress(data, level=ZSTD_LEVEL)
    except Exception:
        pass
    try:
        import zstandard as _zs  # type: ignore

        c = _zs.ZstdCompressor(level=ZSTD_LEVEL)
        return c.compress
    except Exception:
        return None


_ZSTD = None  # type: Optional[Any]
_ZSTD_LOADED = False


def _zstd() -> Optional[Any]:
    global _ZSTD, _ZSTD_LOADED
    if not _ZSTD_LOADED:
        _ZSTD = _zstd_compressor()
        _ZSTD_LOADED = True
    return _ZSTD


class _NoSsl(Exception):
    """An https batch on a Python built without the ssl module: a counted failure, never a
    traceback out of flush() or close()."""




_LIVE = weakref.WeakSet()  # type: weakref.WeakSet


def _isize(item: bytes) -> int:
    """A queued point's bytes in a batch: its JSON, its ikey and the closing brace."""
    return len(item) + _IKEY_ITEM_BYTES + 1


class _Batcher:
    def __init__(self, client: EzStat) -> None:
        self._client = client
        self._reset_process_state()
        self._closed = False
        _LIVE.add(self)
        _register_exit_hook()  # not at import: only a batch client needs it

    def _reset_process_state(self) -> None:
        # Everything that must not cross a fork: a child never sends what its parent queued.
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._send_lock = threading.Lock()
        self._buf = deque()  # type: Deque[Tuple[float, bytes]]
        self._buf_bytes = 0
        self._thread = None  # type: Optional[threading.Thread]
        self._closing = False
        self._deadline = 0.0
        self._not_before = 0.0
        self._conn = None  # type: Optional[http.client.HTTPConnection]
        self._conn_key = None  # type: Optional[Tuple[str, str, int]]
        self._conn_used = 0.0
        self._conn_proxy = False
        self._conn_proxy_headers = {}  # type: Dict[str, str]
        self._taken = None  # type: Optional[Dict[str, Any]]
        self._prefix_cache = (None, b"")  # type: Tuple[Optional[str], bytes]
        self._rng = random.Random()
        # The wait of the next timed flush, drawn when first needed after the last batch was
        # taken (so again for every flush). Its source is per process: a forked child draws
        # its own. Tests may replace _flush_random.
        self._wait = None  # type: Optional[float]
        self._flush_random = random.Random().random
        # One sender identity per client (and per process: a forked child gets its own). The
        # batch token is "<sender>:<seq>"; every point's ikey is derived from it, so a retried
        # batch is the same batch to the server.
        ident = os.urandom(16)
        self._sender = ident.hex()
        self._ikey_prefix = urlsafe_b64encode(ident[:12]).decode("ascii")  # 16 characters
        self._batch_seq = 0
        self._carry = None  # type: Optional[Dict[str, Any]]
        self._compress = getattr(self._client, "compress", True)
        self._idle_exit = SENDER_IDLE_EXIT
        self._logging = threading.local()

    def _after_fork_in_child(self) -> None:
        closed = self._closed
        self._reset_process_state()
        self._closed = closed
        self._client._counts_lock = threading.Lock()
        self._client._counts = {"sent": 0, "failed": 0, "dropped": 0}

    # -- queueing --------------------------------------------------------------------------

    def _prefix(self) -> bytes:
        key = self._client.api_key
        key = key if isinstance(key, str) else str(key)
        if self._prefix_cache[0] != key:
            self._prefix_cache = (key, b'{"ezkey":' + json.dumps(key).encode("ascii"))
        return self._prefix_cache[1]

    def _prefix_len(self) -> int:
        """The bytes the body holds besides its points, at most."""
        return len(self._prefix()) + _TOKEN_BYTES + 9

    def _pending(self) -> int:
        """Points not sent yet: the buffer and a batch waiting to go out again."""
        return len(self._buf) + (self._carry["n"] if self._carry is not None else 0)

    def add(self, stat: Any, field: str, number: Any) -> bool:
        num = _number_json(number)
        if not _stat_name_ok(stat):
            return self._refuse("stat name is not valid (letters, numbers, spaces, dot, underscore, "
                                "hyphen; at most 128 characters)")
        if num is None:
            return self._refuse("%s is not a finite number of magnitude 1e15 or less" % field)
        # The point carries the second it was recorded, so a retry stores the same (time, ikey)
        # and the server's ikey dedupe drops the copy. The ikey and "}" are added when taken.
        item = ('{"stat":' + json.dumps(stat) + ',"' + field + '":' + num
                + ',"t":' + str(int(time.time()))).encode("ascii")
        dropped_now = 0
        with self._cond:
            if os.getpid() != self._pid:
                self._after_fork_in_child()
                return self.add(stat, field, number)
            if self._closed:
                closed = True
            else:
                closed = False
                if self._prefix_len() + _isize(item) + 2 > MAX_BATCH_BYTES:
                    too_large = True
                else:
                    too_large = False
                    was_empty = not self._buf
                    if self._pending() >= MAX_BUFFER_POINTS and self._buf:
                        _, old = self._buf.popleft()
                        self._buf_bytes -= _isize(old)
                        self._client._add_count("dropped", 1)
                        dropped_now += 1
                    self._buf.append((time.monotonic(), item))
                    self._buf_bytes += _isize(item)
                    self._ensure_thread()
                    if was_empty or self._full_ready():
                        self._cond.notify_all()
        if dropped_now:
            self._on_drop(dropped_now)
        if closed:
            return self._refuse("client is closed")
        if too_large:
            return self._refuse("point is too large for one request")
        return True

    def _on_drop(self, n: int) -> None:
        cb = getattr(self._client, "on_drop", None)
        if cb is None:
            return
        try:
            cb(n, self._client.dropped)
        except Exception:
            pass  # a callback never breaks recording

    def _refuse(self, why: str) -> bool:
        self._client._add_count("failed", 1)
        self._warn("point not queued: " + why)
        return False

    def _ensure_thread(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            t = threading.Thread(target=self._run, name="ezstat-batch", daemon=True)
            try:
                t.start()
            except RuntimeError:
                self._thread = None
                return
            self._thread = t

    def _full_ready(self) -> bool:
        if self._carry is not None:
            return True
        n = len(self._buf)
        if n >= self._client.batch_points_cap:
            return True
        return self._prefix_len() + self._buf_bytes + max(n - 1, 0) + 2 > MAX_BATCH_BYTES

    def _flush_wait(self) -> float:
        """The wait of the next timed flush: the interval in use times the jitter factor, drawn
        once per flush, the same until a batch is taken. Caller holds self._lock."""
        if self._wait is None:
            self._wait = flush_wait(self._interval(),
                                    getattr(self._client, "flush_jitter", FLUSH_JITTER),
                                    self._flush_random)
        return self._wait

    def _take_batch(self) -> Optional[Dict[str, Any]]:
        """The next batch: a carried one first (it goes again byte for byte: same token, same
        ikeys), else a new one from the front of the buffer. Caller holds self._lock."""
        if self._carry is not None:
            batch, self._carry = self._carry, None
            self._taken = batch
            return batch
        if not self._buf:
            return None
        seq = self._batch_seq + 1
        token = "%s:%d" % (self._sender, seq)
        parts = [self._prefix(), b',"batch":"', token.encode("ascii"), b'","data":[']
        size = self._prefix_len() + 2
        n = 0
        cap = self._client.batch_points_cap
        items = []
        while self._buf and n < cap:
            item = self._buf[0][1]
            extra = _isize(item) + (1 if n else 0)
            if n and size + extra > MAX_BATCH_BYTES:
                break
            items.append(self._buf.popleft())
            self._buf_bytes -= _isize(item)
            if n:
                parts.append(b",")
            parts.append(item)
            parts.append(b',"ikey":"' + batch_ikey(self._ikey_prefix, seq, n).encode("ascii") + b'"}')
            size += extra
            n += 1
        parts.append(b"]}")
        self._batch_seq = seq
        self._wait = None  # the next timed flush draws its own wait
        batch = {"body": b"".join(parts), "n": n, "token": token, "tries": 0, "zbody": None,
                 "zdone": False, "items": items}
        self._taken = batch
        return batch

    def _restore(self) -> None:
        """Keep the batch taken last whole, to be sent first: same bytes, same token, same
        ikeys, and its tries so far. Caller holds self._lock."""
        if self._taken is not None:
            self._carry = self._taken
        self._taken = None

    # -- the flusher -----------------------------------------------------------------------

    def _interval(self) -> float:
        """The interval a batch with an old point waits, read from the client each time (so a
        client unpickled or copied from an older version is honoured). The jitter of the flush
        timer is applied on top of it by _flush_wait()."""
        client = self._client
        return _resolve_flush_interval(getattr(client, "flush_interval", None),
                                       getattr(client, "fast", False))

    def _run(self) -> None:
        while True:
            with self._cond:
                if os.getpid() != self._pid:
                    return
                idle_exit = False
                while True:
                    if self._closing:
                        break
                    if self._buf or self._carry is not None:
                        if self._full_ready():
                            break
                        wait = self._buf[0][0] + self._flush_wait() - time.monotonic()
                        if wait <= 0:
                            break
                        self._cond.wait(wait)
                    else:
                        # Nothing queued: wait for the next point, and when none comes for
                        # _idle_exit seconds, let this thread end. add() starts a new one.
                        self._cond.wait(self._idle_exit)
                        if not self._buf and self._carry is None and not self._closing:
                            idle_exit = True
                            break
                if idle_exit:
                    self._thread = None  # a new point must start a new sender
                    return
                closing = self._closing
            if closing:
                self._drain_and_stop()
                return
            with self._send_lock:
                with self._lock:
                    batch = self._take_batch()
                if batch is not None:
                    if not self._deliver(batch):
                        with self._lock:
                            self._restore()

    def flush(self, timeout: Optional[float] = None) -> None:
        """Send every queued point, for at most `timeout` seconds (default: the client's
        timeout). It never waits longer: a batch it could not start stays queued at the
        front, and a batch it started and could not store is counted failed."""
        budget = self._budget(timeout)
        deadline = time.monotonic() + budget
        if os.getpid() != self._pid:
            # A fork the at-fork hook did not see (a C-level fork). The locks and the buffer
            # this batcher holds are its parent's: reset first, before any lock is taken, so
            # nothing the parent queued is sent from here.
            self._after_fork_in_child()
        if not self._send_lock.acquire(timeout=max(budget, 0.0)):
            return  # the sender holds it; the points stay queued for it
        send_lock = self._send_lock  # the one this call acquired, whatever a reset replaces
        try:
            with self._lock:
                if os.getpid() != self._pid:
                    self._after_fork_in_child()
                    return
                left = self._pending()
            while left > 0:
                with self._lock:
                    batch = self._take_batch()
                if batch is None:
                    return
                delivered = self._deliver(batch, deadline)
                if not batch.get("split"):
                    left -= batch["n"]  # a split batch's points are queued again
                if not delivered:
                    with self._lock:
                        self._restore()  # the budget ran out: the batch goes again, unchanged
                    return
                if batch.get("requeued"):
                    return  # the server is not taking points now; they wait in the buffer
        finally:
            send_lock.release()

    def _budget(self, timeout: Optional[float]) -> float:
        """How long flush() and close() may spend: the timeout when it is a positive number,
        5 seconds when it is 0 or less or not a number."""
        value = self._client.timeout if timeout is None else timeout
        try:
            seconds = float(value)
        except (TypeError, ValueError):
            return 5.0
        if not math.isfinite(seconds) or seconds <= 0:
            return 5.0
        return seconds

    def _request_timeout(self) -> Optional[float]:
        """The timeout of one batch request, normalised once: None means no timeout."""
        try:
            seconds = float(self._client.timeout)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(seconds) or seconds <= 0:
            return None
        return seconds

    def close(self, timeout: Optional[float] = None) -> None:
        budget = self._budget(timeout)
        if os.getpid() != self._pid:
            # As in flush(): a fork the at-fork hook did not see. The reset replaces the
            # locks, so it comes before the condition variable is taken; the buffer it
            # clears is the parent's, and none of it goes out from here.
            self._after_fork_in_child()
        with self._cond:
            if os.getpid() != self._pid:
                self._after_fork_in_child()
                return
            if self._closed:
                return
            self._closed = True
            self._closing = True
            self._deadline = time.monotonic() + budget
            thread = self._thread
            self._cond.notify_all()
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            wait = self._request_timeout()
            thread.join(budget + (wait if wait is not None else 0.0) + 1.0)
            if thread.is_alive():
                # Still sending when the budget ended: what is queued behind it will not go
                # out, so it is counted instead of vanishing with the process.
                with self._lock:
                    left = self._pending()
                    self._buf.clear()
                    self._buf_bytes = 0
                    self._carry = None
                if left:
                    self._client._add_count("failed", left)
                    self._warn("%d points not sent: the client was closed before they could go"
                               % left)
            else:
                # The sender is gone (it went idle, or it ended at a fork): send what is
                # left from here, exactly as when no sender had been started.
                self._drain_and_stop()
        else:
            self._drain_and_stop()

    def _drain_and_stop(self) -> None:
        with self._send_lock:
            while True:
                with self._lock:
                    batch = self._take_batch()
                if batch is None:
                    break
                if time.monotonic() >= self._deadline:
                    with self._lock:
                        left = batch["n"] + self._pending()
                        self._buf.clear()
                        self._buf_bytes = 0
                        self._carry = None
                    self._client._add_count("failed", left)
                    self._warn("%d points not sent: the client was closed before they could go" % left)
                    break
                if not self._deliver(batch):
                    with self._lock:
                        self._restore()
            self._drop_conn()

    def _wait_until(self, when: float, deadline: Optional[float] = None) -> bool:
        """Wait until `when` (monotonic). False when a close deadline or a flush `deadline`
        would be passed before then."""
        with self._cond:
            while True:
                now = time.monotonic()
                limit = None  # type: Optional[float]
                if self._closing:
                    limit = self._deadline
                if deadline is not None and (limit is None or deadline < limit):
                    limit = deadline
                if limit is not None and (now >= limit or when > limit):
                    return now >= when and now < limit
                if now >= when:
                    return True
                self._cond.wait(when - now)

    def _attempt_timeout(self, deadline: Optional[float]) -> Optional[float]:
        """The socket limit of one attempt: the client's timeout, cut to what a flush
        budget still has left so that flush() cannot outlive it."""
        limit = self._request_timeout()
        if deadline is None:
            return limit
        left = deadline - time.monotonic()
        if left <= 0:
            left = 0.001
        return left if limit is None else min(limit, left)

    def _deliver(self, batch: Dict[str, Any], deadline: Optional[float] = None) -> bool:
        """Send one batch, retrying 502, 504, timeouts and network errors (and 429 and 503, with or without a Retry-After) with
        exponential backoff and jitter (a Retry-After is honoured), at most max_tries tries in
        all. Every try sends the same body (same token, same ikeys), so a batch that was partly
        stored before an error is not stored twice. False when a flush budget ran out before
        the next try, so the caller keeps the batch whole; True when it was accepted or counted
        failed. A 429/503 without Retry-After that outlasts every try is put back in the buffer
        (not failed) and the call returns True."""
        n = batch["n"]
        tries = batch.get("tries", 0)
        max_tries = getattr(self._client, "max_tries", MAX_TRIES)
        while True:
            if not self._wait_until(self._not_before, deadline):
                if deadline is not None and not self._closing:
                    batch["tries"] = tries
                    return False  # kept whole; its tries so far still count
                self._client._add_count("failed", n)
                self._warn("batch of %d points not sent: the client was closed while it waited" % n)
                return True
            tries += 1
            outcome, detail, wait = self._post(batch, self._attempt_timeout(deadline))
            if outcome == _ACCEPTED:
                self._client._add_count("sent", n)
                return True
            if outcome == _SPLIT:
                # Nothing was stored. The points go back to the front of the buffer and leave
                # again as batches of at most SPLIT_POINTS; this is neither failed nor dropped.
                self._not_before = time.monotonic() + wait + self._rng.random()
                batch["split"] = True
                self._requeue(batch)
                return True
            if outcome == _ENCODING:
                # The server does not take zstd bodies: this batch and every later one go
                # plain. The same JSON bytes go, so the token and ikeys are unchanged.
                self._compress = False
                tries -= 1
                continue
            if outcome in (_RETRY, _BARE):
                if wait is not None:
                    pause = wait + self._rng.random()
                else:
                    pause = backoff_seconds(tries, self._rng.random,
                                            getattr(self._client, "backoff_base", BACKOFF_BASE))
                self._not_before = time.monotonic() + pause
                if tries < max_tries:
                    continue
                if outcome == _BARE and batch.get("items"):
                    # Nothing was stored and the server never said when: the points go back to
                    # the front of the buffer (cap untouched) and wait for the pause set above.
                    batch["split"] = True
                    batch["requeued"] = True
                    self._requeue(batch, lower_cap=False)
                    self._warn("batch of %d points put back in the buffer: %s (%d tries)"
                               % (n, detail, tries))
                    return True
                detail = "%s (%d tries)" % (detail, tries)
            self._client._add_count("failed", n)
            self._warn("batch of %d points not sent: %s" % (n, detail))
            return True

    def _requeue(self, batch: Dict[str, Any], lower_cap: bool = True) -> None:
        """Put a refused batch's points back at the front, in order, with their record-time t.
        The buffer bound still applies: the oldest points are dropped and counted."""
        dropped_now = 0
        with self._lock:
            self._taken = None
            if lower_cap:
                self._client._batch_points_cap = min(self._client.batch_points_cap, SPLIT_POINTS)
            for entry in reversed(batch.get("items") or []):
                self._buf.appendleft(entry)
                self._buf_bytes += _isize(entry[1])
            while self._pending() > MAX_BUFFER_POINTS and self._buf:
                _, old = self._buf.popleft()
                self._buf_bytes -= _isize(old)
                self._client._add_count("dropped", 1)
                dropped_now += 1
            self._wait = None
            self._cond.notify_all()
        if dropped_now:
            self._on_drop(dropped_now)

    # -- one request on the kept-alive connection --------------------------------------------

    def _post(self, batch: Any, timeout: Optional[float] = None) -> Tuple[str, str, Optional[float]]:
        if isinstance(batch, (bytes, bytearray)):  # a raw body (tests): one point, plain
            batch = {"body": bytes(batch), "n": 1, "token": "", "tries": 0, "zbody": None, "zdone": True}
        body = batch["body"]
        compressed = False
        if self._compress and batch["n"] >= COMPRESS_MIN_POINTS:
            if not batch.get("zdone"):
                batch["zdone"] = True
                z = _zstd()
                if z is not None:
                    try:
                        out = z(body)
                        if len(out) <= MAX_COMPRESSED_BYTES:
                            batch["zbody"] = out
                    except Exception:
                        batch["zbody"] = None
            if batch.get("zbody"):
                body = batch["zbody"]
                compressed = True
        try:
            parts = urllib.parse.urlsplit(self._client.base_url)
            scheme = parts.scheme.lower()
            host = parts.hostname
            port = parts.port or (443 if scheme == "https" else 80)
        except ValueError:
            return _FAILED, "base_url is not a valid URL", 0.0
        if scheme not in ("http", "https") or not host:
            return _FAILED, "base_url is not an http(s) URL", 0.0
        target = (parts.path or "/") + ("?" + parts.query if parts.query else "")

        try:
            conn, absolute = self._connection(scheme, host, port, timeout)
        except _NoSsl:
            return _FAILED, "https needs the ssl module", 0.0
        except (OSError, http.client.HTTPException) as exc:  # nothing of the request was sent
            # ssl.SSLError is an OSError, so this covers the TLS handshake too. Anything
            # else is a bug in this module and must not be retried as a connect failure.
            self._drop_conn()
            return _RETRY, "could not connect (%s)" % type(exc).__name__, None
        if absolute:
            target = "%s://%s%s" % (scheme, parts.netloc.rpartition("@")[2], target)

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-EzStat-Strict": "1",
            "User-Agent": USER_AGENT,
        }
        if batch.get("token"):
            headers["X-Ez-Batch-Id"] = batch["token"]
        if compressed:
            headers["Content-Encoding"] = "zstd"
        if absolute:
            headers.update(self._conn_proxy_headers)  # the proxy needs its own credentials
        try:
            conn.request("POST", target, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            # The answer is read inside the same try: a surprise in it is a counted failure.
            self._conn_used = time.monotonic()
            if resp.will_close:
                self._drop_conn()
            status = resp.status
            if 200 <= status < 300:
                if _error_body(data):
                    return _FAILED, "HTTP %d with an error answer" % status, 0.0
                return _ACCEPTED, "", 0.0
            # A body that says "do not retry" is final, whatever the status.
            if NO_RETRY_TEXT in data[:NO_RETRY_SCAN].lower():
                return _FAILED, "HTTP %d (the server said not to retry)" % status, 0.0
            # 415: the server knows no zstd. 400 to a compressed body: a server with decoding
            # off read the zstd bytes as JSON. Either way the batch goes again uncompressed.
            if compressed and status in (400, 415):
                return _ENCODING, "HTTP %d" % status, None
            if status in (502, 504):
                return _RETRY, "HTTP %d" % status, _retry_after_seconds(resp.getheader("Retry-After"))
            if status in (429, 503):
                # With Retry-After: honoured. Without: backoff, and after the last try the
                # points go back into the buffer (see _deliver).
                seconds = _retry_after_seconds(resp.getheader("Retry-After"))
                if seconds is None:
                    return _BARE, "HTTP %d without Retry-After" % status, None
                if status == 429 and batch["n"] > SPLIT_POINTS and batch.get("items"):
                    return _SPLIT, "HTTP 429", seconds
                return _RETRY, "HTTP %d" % status, seconds
            return _FAILED, "HTTP %d" % status, 0.0
        except socket.timeout:
            # Sent, then no answer: tried again with the same token and ikeys, so the server
            # drops whatever part of the batch it already stored.
            self._drop_conn()
            return _RETRY, "timed out after sending", None
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            self._drop_conn()
            return _RETRY, "connection lost after sending", None
        except Exception as exc:
            self._drop_conn()
            return _FAILED, "request failed (%s); not retried" % type(exc).__name__, 0.0

    def _connection(self, scheme: str, host: str, port: int,
                    timeout: Optional[float] = None) -> Tuple[http.client.HTTPConnection, bool]:
        key = (scheme, host, port)
        conn = self._conn
        if conn is not None:
            idle = time.monotonic() - self._conn_used
            if self._conn_key != key or idle > KEEPALIVE_IDLE or conn.sock is None or _dropped(conn.sock):
                self._drop_conn()
                conn = None
            elif conn.sock is not None:
                try:
                    conn.sock.settimeout(timeout)  # this request's limit, not the last one's
                except OSError:
                    self._drop_conn()
                    conn = None
        absolute = False
        if conn is None:
            proxy = _proxy_for(scheme, host, port)
            if scheme == "https":
                try:
                    import ssl  # imported here: `import ezstat` must work without it
                except ImportError:
                    raise _NoSsl("the ssl module is not available") from None

                context = ssl.create_default_context()
                if proxy is not None:
                    conn = http.client.HTTPSConnection(proxy[0], proxy[1], timeout=timeout, context=context)
                    conn.set_tunnel(host, port, headers=proxy[2])
                else:
                    conn = http.client.HTTPSConnection(host, port, timeout=timeout, context=context)
            elif proxy is not None:
                conn = http.client.HTTPConnection(proxy[0], proxy[1], timeout=timeout)
            else:
                conn = http.client.HTTPConnection(host, port, timeout=timeout)
            self._conn = conn
            self._conn_key = key
            self._conn_proxy = proxy is not None and scheme == "http"
            self._conn_proxy_headers = dict(proxy[2]) if proxy is not None else {}
            conn.connect()
            self._conn_used = time.monotonic()
        absolute = bool(getattr(self, "_conn_proxy", False))
        return conn, absolute

    def _drop_conn(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def _warn(self, message: str) -> None:
        if getattr(self._logging, "active", False):
            return
        self._logging.active = True
        try:
            _log.warning("ezstat: %s", _redact(message, self._client.api_key))
        finally:
            self._logging.active = False


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Never follows a redirect: the 3xx answer is handed back (as an HTTPError) unchanged."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _no_redirect_opener() -> urllib.request.OpenerDirector:
    # Built per call, not at import: proxy variables set after `import ezstat` are honoured.
    return urllib.request.build_opener(_NoRedirect)


def _request_timeout(value: Any) -> Optional[float]:
    """The timeout of one request, normalised: None (no timeout) for 0, a negative number,
    None or a non-number, as on the batch path."""
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(seconds) or seconds <= 0:
        return None
    return seconds


class _NoKeepAlive(Exception):
    """The single-point path cannot serve this URL or proxy: use urllib's one-shot path."""


class _PointPool:
    """The idle connections of one client's single-point sends (at most POINT_MAX_IDLE).

    A send takes an idle connection or opens one, and puts it back after the answer was read to
    its end. A connection the server closed while idle, or one idle for POINT_IDLE seconds, is
    never used. A request that fails after it was written is NOT sent again on another
    connection: the server may already have stored the point (a retry could count it twice), so
    the call returns False and is counted failed."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._idle = []  # type: list
        self._pid = os.getpid()
        # Connections a forked child inherited from its parent: kept open (dropping the last
        # reference would close the descriptor), never used and never closed from the child.
        self._inherited = []  # type: list

    def _forget_if_forked(self) -> None:
        # Belt and braces for a fork the fork hook did not see (a copy, a C extension's fork,
        # some multiprocessing start methods): the pool belongs to the process that made it.
        # Called before the lock is taken: the inherited lock may have been held at fork time.
        # Only the one thread that survives a fork runs here, so there is no race.
        if os.getpid() != self._pid:
            self._pid = os.getpid()
            self._lock = threading.Lock()
            self._inherited.extend(self._idle)
            self._idle = []

    def close(self) -> None:
        self._forget_if_forked()
        with self._lock:
            idle, self._idle = self._idle, []
        for entry in idle:
            _close_quietly(entry[0])

    def _take(self, key: Tuple[str, str, int], timeout: Optional[float]):
        now = time.monotonic()
        while True:
            self._forget_if_forked()
            with self._lock:
                entry = self._idle.pop() if self._idle else None
            if entry is None:
                return None
            conn, entry_key, used, absolute, proxy_headers = entry
            if (entry_key != key or now - used > POINT_IDLE or conn.sock is None
                    or _dropped(conn.sock)):
                _close_quietly(conn)
                continue
            try:
                conn.sock.settimeout(timeout)  # this request's limit, not the last one's
            except OSError:
                _close_quietly(conn)
                continue
            return conn, absolute, proxy_headers

    def _give(self, conn, key, absolute, proxy_headers) -> None:
        self._forget_if_forked()
        with self._lock:
            if len(self._idle) < POINT_MAX_IDLE:
                self._idle.append((conn, key, time.monotonic(), absolute, proxy_headers))
                return
        _close_quietly(conn)

    def send(self, url: str, body: bytes, headers: Dict[str, str], timeout: Optional[float]) -> bool:
        try:
            parts = urllib.parse.urlsplit(url)
            scheme = parts.scheme.lower()
            host = parts.hostname
            port = parts.port or (443 if scheme == "https" else 80)
        except ValueError:
            return False
        if scheme not in ("http", "https") or not host:
            return False
        key = (scheme, host, port)
        target = (parts.path or "/") + ("?" + parts.query if parts.query else "")

        taken = self._take(key, timeout)
        if taken is None:
            proxy = _proxy_for(scheme, host, port)
            if proxy is None and _proxy_unsupported(scheme, host, port):
                raise _NoKeepAlive()
            try:
                conn = _new_connection(scheme, host, port, proxy, timeout)
            except _NoSsl:
                return False
            except (OSError, http.client.HTTPException):  # nothing of the request was sent
                return False
            absolute = proxy is not None and scheme == "http"
            proxy_headers = dict(proxy[2]) if proxy is not None else {}
        else:
            conn, absolute, proxy_headers = taken
        if absolute:
            target = "%s://%s%s" % (scheme, parts.netloc.rpartition("@")[2], target)
            headers = dict(headers)
            headers.update(proxy_headers)  # the proxy needs its own credentials
        try:
            conn.request("POST", target, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read(65536)
            reusable = not resp.will_close and resp.isclosed()
            status = resp.status
        except Exception:
            _close_quietly(conn)  # no answer or timed out after sending: never retried
            return False
        if reusable:
            self._give(conn, key, absolute, proxy_headers)
        else:
            _close_quietly(conn)
        # A 3xx is a failure too: http.client never follows a redirect.
        if not 200 <= status < 300:
            return False
        return not _refused(data)


def _close_quietly(conn: Any) -> None:
    try:
        conn.close()
    except Exception:
        pass


def _proxy_unsupported(scheme: str, host: str, port: int) -> bool:
    """True when the environment names a proxy for this URL that _proxy_for cannot use (an
    https:// proxy): urllib's path handles that, not the kept-alive one."""
    try:
        if not urllib.request.getproxies().get(scheme):
            return False
        default_port = {"http": 80, "https": 443}[scheme]
        return not urllib.request.proxy_bypass(host if port == default_port else "%s:%d" % (host, port))
    except Exception:
        return False


def _new_connection(scheme: str, host: str, port: int, proxy: Any,
                    timeout: Optional[float]) -> http.client.HTTPConnection:
    if scheme == "https":
        try:
            import ssl  # imported here: `import ezstat` must work without it
        except ImportError:
            raise _NoSsl("the ssl module is not available") from None
        context = ssl.create_default_context()
        if proxy is not None:
            conn = http.client.HTTPSConnection(proxy[0], proxy[1], timeout=timeout, context=context)
            conn.set_tunnel(host, port, headers=proxy[2])
        else:
            conn = http.client.HTTPSConnection(host, port, timeout=timeout, context=context)
    elif proxy is not None:
        conn = http.client.HTTPConnection(proxy[0], proxy[1], timeout=timeout)
    else:
        conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.connect()
    except BaseException:
        _close_quietly(conn)
        raise
    return conn


def _refused(data: bytes) -> bool:
    """True for a JSON answer that carries an error: {"status": "error", "msg": ...} (the
    /ez shape, also sent with HTTP 200) or {"error": <non-empty string or true>} (the /api/v1
    shape). The same rule in every SDK; other values of "error" (0, false, [], {}) are not one."""
    try:
        parsed = json.loads(data.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return False
    if not isinstance(parsed, dict):
        return False
    error = parsed.get("error")
    return parsed.get("status") == "error" or error is True or (isinstance(error, str) and error != "")


def _error_body(data: bytes) -> bool:
    try:
        parsed = json.loads(data.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return False
    return isinstance(parsed, dict) and parsed.get("status") == "error"


def _dropped(sock: socket.socket) -> bool:
    """An idle kept-alive socket that is readable has been closed by the server (or is broken).
    poll() is used where it exists: select() fails above 1024 descriptors."""
    try:
        poll = getattr(select, "poll", None)
        if poll is not None:
            poller = poll()
            mask = select.POLLIN | select.POLLHUP | select.POLLERR
            poller.register(sock, mask)
            return bool(poller.poll(0))
        readable, _, _ = select.select([sock], [], [], 0)
        return bool(readable)
    except (OSError, ValueError):
        return True


def _proxy_for(scheme: str, host: str, port: int) -> Optional[Tuple[str, int, Dict[str, str]]]:
    """The HTTP proxy urllib would use for this URL, as (host, port, CONNECT headers), or None."""
    try:
        proxies = urllib.request.getproxies()
        proxy = proxies.get(scheme)
        if not proxy:
            return None
        default_port = {"http": 80, "https": 443}[scheme]
        if urllib.request.proxy_bypass(host if port == default_port else "%s:%d" % (host, port)):
            return None
        parts = urllib.parse.urlsplit(proxy if "://" in proxy else "http://" + proxy)
        if parts.scheme.lower() != "http" or not parts.hostname:
            return None
        headers = {}
        if parts.username is not None:
            user = urllib.parse.unquote(parts.username)
            password = urllib.parse.unquote(parts.password or "")
            token = b64encode(("%s:%s" % (user, password)).encode("utf-8")).decode("ascii")
            headers["Proxy-Authorization"] = "Basic " + token
        return parts.hostname, parts.port or 80, headers
    except Exception:
        return None


def _redact(text: str, key: Any) -> str:
    if isinstance(key, str) and key:
        for form in {key, urllib.parse.quote(key, safe=""), urllib.parse.quote_plus(key),
                     json.dumps(key)[1:-1]}:
            if form:
                text = text.replace(form, "[redacted]")
    return text


def _after_fork_in_child() -> None:
    # A child must never inherit a lock its parent held: reset every client's, not only
    # the batchers.
    for client in list(_CLIENTS):
        try:
            client._after_fork_in_child()
        except Exception:
            pass
    for batcher in list(_LIVE):
        batcher._after_fork_in_child()


def _close_at_exit() -> None:
    for batcher in list(_LIVE):
        try:
            if batcher._pid == os.getpid():
                before = batcher._client.stats()["failed"]
                batcher.close()
                lost = batcher._client.stats()["failed"] - before
                if lost > 0 and not _logger_configured():
                    what = "1 point was" if lost == 1 else "%d points were" % lost
                    sys.stderr.write("ezstat: %s not sent before the program ended\n" % what)
        except Exception:
            pass


def _logger_configured() -> bool:
    """True when the application gave the ezstat logger a handler of its own."""
    logger = _log  # type: Optional[logging.Logger]
    while logger is not None:
        for handler in logger.handlers:
            if not isinstance(handler, logging.NullHandler):
                return True
        if not logger.propagate:
            break
        logger = logger.parent
    return False


def _register_fork_hook() -> None:
    """Register the fork hook once, when the first client is made."""
    global _FORK_HOOK_REGISTERED
    with _HOOKS_LOCK:
        if _FORK_HOOK_REGISTERED:
            return
        _FORK_HOOK_REGISTERED = True
    if hasattr(os, "register_at_fork"):
        os.register_at_fork(after_in_child=_after_fork_in_child)


def _register_exit_hook() -> None:
    """Register the exit hook once, when the first batch client is made."""
    global _EXIT_HOOK_REGISTERED
    with _HOOKS_LOCK:
        if _EXIT_HOOK_REGISTERED:
            return
        _EXIT_HOOK_REGISTERED = True
    atexit.register(_close_at_exit)


def _batch_transport_ok(base_url: str) -> bool:
    """False when the proxy for this URL is not a plain http:// one: a batch cannot use it,
    and such a client sends one point per request instead of silently ignoring the proxy."""
    try:
        scheme = urllib.parse.urlsplit(base_url).scheme.lower()
        proxy = urllib.request.getproxies().get(scheme)
        if not proxy:
            return True
        parts = urllib.parse.urlsplit(proxy if "://" in proxy else "http://" + proxy)
        return parts.scheme.lower() in ("", "http")
    except Exception:
        return True


_CLIENTS = weakref.WeakSet()  # type: weakref.WeakSet
_FORK_HOOK_REGISTERED = False
_EXIT_HOOK_REGISTERED = False
_HOOKS_LOCK = threading.Lock()
