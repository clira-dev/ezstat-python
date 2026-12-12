"""0.2.2: single points (batching off) reuse one connection by default. A local HTTP/1.1 mock
server counts TCP connections; nothing leaves the machine."""

import os
import socket
import threading
import time
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import ezstat

KEY = "SECRETKEY-abc123"


class _Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, behaviour=None):
        self.connections = 0
        self.seen = []  # (stat, count of requests so far)
        self.behaviour = behaviour or (lambda handler, n: False)
        self.sockets = []
        self.lock = threading.Lock()
        super().__init__(("127.0.0.1", 0), _Handler)

    def handle_error(self, request, client_address):
        pass  # a client that timed out and went away is expected in these tests

    def get_request(self):
        sock, addr = super().get_request()
        with self.lock:
            self.connections += 1
            self.sockets.append(sock)
            self.conn_ids = getattr(self, "conn_ids", {})
            self.conn_ids[sock.fileno()] = self.connections
        return sock, addr

    def drop_idle_connections(self):
        with self.lock:
            socks, self.sockets = self.sockets, []
        for sock in socks:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length).decode()
        stat = urllib.parse.parse_qs(body).get("stat", [""])[0]
        with self.server.lock:
            self.server.seen.append(stat)
            self.server.conn_of = getattr(self.server, "conn_of", [])
            self.server.conn_of.append((stat, getattr(self.server, "conn_ids", {}).get(self.connection.fileno())))
            n = len(self.server.seen)
        if self.server.behaviour(self, n):
            return
        payload = b'{"status":"ok"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


class KeepAliveTest(unittest.TestCase):
    def setUp(self):
        self._old = {k: os.environ.get(k) for k in ("NO_PROXY", "no_proxy", "http_proxy", "HTTP_PROXY")}
        os.environ["NO_PROXY"] = "127.0.0.1"
        for k in ("no_proxy", "http_proxy", "HTTP_PROXY"):
            os.environ.pop(k, None)

    def tearDown(self):
        for k, v in self._old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def _client(self, behaviour=None, **kwargs):
        server = _Server(behaviour)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close()))
        kwargs.setdefault("timeout", 3)
        client = ezstat.EzStat(KEY, **{"batch": False, **kwargs})
        client.base_url = "http://127.0.0.1:%d/api/ez" % server.server_address[1]
        self.addCleanup(client.close)
        return client, server

    def test_one_tcp_connection_for_many_sends(self):
        client, server = self._client()
        for i in range(25):
            self.assertTrue(client.count("signups"), "send %d" % i)
        self.assertEqual(server.connections, 1)
        self.assertEqual(len(server.seen), 25)
        self.assertEqual(client.stats(), {"sent": 25, "failed": 0, "dropped": 0})

    def test_keepalive_false_opens_a_connection_per_send(self):
        client, server = self._client(keepalive=False)
        for _ in range(4):
            self.assertTrue(client.count("signups"))
        self.assertEqual(server.connections, 4)

    def test_threads_share_a_small_pool(self):
        client, server = self._client()
        errors = []

        def work():
            for _ in range(6):
                if not client.count("signups"):
                    errors.append(1)

        threads = [threading.Thread(target=work) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(server.seen), 36)
        self.assertLessEqual(server.connections, 6)

    def test_reconnects_after_the_server_closes_the_idle_connection(self):
        client, server = self._client()
        self.assertTrue(client.count("a"))
        server.drop_idle_connections()
        time.sleep(0.1)
        self.assertTrue(client.count("b"))
        self.assertEqual(server.connections, 2)
        self.assertEqual(server.seen, ["a", "b"])

    def test_reconnects_when_the_server_answers_connection_close(self):
        def behaviour(handler, n):
            payload = b'{"status":"ok"}'
            handler.send_response(200)
            handler.send_header("Content-Length", str(len(payload)))
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(payload)
            handler.close_connection = True
            return True

        client, server = self._client(behaviour)
        for _ in range(3):
            self.assertTrue(client.count("x"))
        self.assertEqual(server.connections, 3)

    def test_no_duplicate_when_the_connection_dies_after_the_request_was_read(self):
        def behaviour(handler, n):
            if server_stat(handler) == "dies":
                handler.close_connection = True
                handler.connection.shutdown(socket.SHUT_RDWR)  # no answer at all
                return True
            return False

        def server_stat(handler):
            with handler.server.lock:
                return handler.server.seen[-1]

        client, server = self._client(behaviour)
        self.assertTrue(client.count("warm"))
        self.assertFalse(client.count("dies"))
        self.assertEqual(server.seen.count("dies"), 1, "the point reached the server once, no retry")
        self.assertTrue(client.count("after"))
        self.assertEqual(client.stats(), {"sent": 2, "failed": 1, "dropped": 0})

    def test_timeout_still_applies(self):
        def behaviour(handler, n):
            if n == 2:
                time.sleep(2)
            return False

        client, server = self._client(behaviour, timeout=0.3)
        self.assertTrue(client.count("fast"))
        started = time.monotonic()
        self.assertFalse(client.count("slow"))
        self.assertLess(time.monotonic() - started, 1.8)

    def test_timeout_zero_negative_none_mean_no_timeout(self):
        for timeout in (0, -1, None, "abc", float("nan")):
            for keepalive in (True, False):
                with self.subTest(timeout=timeout, keepalive=keepalive):
                    client, server = self._client(timeout=timeout, keepalive=keepalive)
                    self.assertTrue(client.count("s"))
                    self.assertEqual(len(server.seen), 1)

    def test_redirect_is_still_refused_and_the_connection_not_reused_wrongly(self):
        target, tserver = self._client()
        source_hits = []

        def behaviour(handler, n):
            source_hits.append(n)
            handler.send_response(307)
            handler.send_header("Location", "http://127.0.0.1:%d/ez" % tserver.server_address[1])
            handler.send_header("Content-Length", "0")
            handler.end_headers()
            return True

        client, server = self._client(behaviour)
        for _ in range(3):
            self.assertFalse(client.count("x"))
        self.assertEqual(tserver.seen, [], "nothing reached the redirect target")
        self.assertEqual(len(source_hits), 3)

    def test_close_closes_idle_connections_and_the_client_still_works(self):
        client, server = self._client()
        self.assertTrue(client.count("a"))
        client.close()
        self.assertTrue(client.count("b"))
        self.assertEqual(server.connections, 2)

    def test_pickle_and_copy_drop_the_pool(self):
        import copy
        import pickle
        client, server = self._client()
        self.assertTrue(client.count("a"))
        for clone in (copy.deepcopy(client), pickle.loads(pickle.dumps(client))):
            self.assertTrue(clone.count("b"))
        self.assertEqual(server.seen, ["a", "b", "b"])


class ShouldFixTest(unittest.TestCase):
    def test_single_url_ignores_a_trailing_slash_on_the_batch_base(self):
        client = ezstat.EzStat(KEY, batch=False)
        cases = {
            "https://api.ezstat.dev/api/ez": "https://api.ezstat.dev/ez",
            "https://api.ezstat.dev/api/ez/": "https://api.ezstat.dev/ez",
            "https://h/v2/api/ez": "https://h/v2/ez",
            "https://h/custom/path": "https://h/custom/path",
            "https://h/api/ez?x=1": "https://h/api/ez?x=1",
            "https://h/API/EZ": "https://h/API/EZ",
        }
        for base, want in cases.items():
            client.base_url = base
            self.assertEqual(client._single_url(), want, base)

    def test_one_error_answer_rule(self):
        refused = [b'{"status":"error"}', b'{"error":"x"}', b'{"error":"0"}', b'{"error":true}']
        fine = [b'{"status":"ok"}', b'{"error":0}', b'{"error":[]}', b"{}", b'{"error":false}',
                b'{"error":""}', b'{"error":null}', b'{"Status":"error"}', b'{"Error":"x"}',
                b"[]", b"null", b"ok", b"", b'{"status":"error"']
        for body in refused:
            self.assertTrue(ezstat._refused(body), body)
        for body in fine:
            self.assertFalse(ezstat._refused(body), body)

    def test_proxy_variables_set_after_import_are_used(self):
        # S6: the opener is built per call, not at import.
        old = os.environ.get("http_proxy")
        os.environ["http_proxy"] = "http://127.0.0.1:9"
        try:
            handler_names = [type(h).__name__ for h in ezstat._no_redirect_opener().handlers]
            self.assertIn("ProxyHandler", handler_names)
            proxies = [h for h in ezstat._no_redirect_opener().handlers if type(h).__name__ == "ProxyHandler"][0].proxies
            self.assertEqual(proxies.get("http"), "http://127.0.0.1:9")
        finally:
            if old is None:
                os.environ.pop("http_proxy", None)
            else:
                os.environ["http_proxy"] = old


if __name__ == "__main__":
    unittest.main()


class CopyThenForkTest(unittest.TestCase):
    """M1 (CoS review of 0.2.2): a client made by copy, deepcopy or pickle.loads must be
    fork-safe like one made with EzStat(...): after fork the child uses its own connection."""

    def setUp(self):
        self._old = os.environ.get("NO_PROXY")
        os.environ["NO_PROXY"] = "127.0.0.1"

    def tearDown(self):
        if self._old is None:
            os.environ.pop("NO_PROXY", None)
        else:
            os.environ["NO_PROXY"] = self._old

    def _run(self, make_copy):
        import copy  # noqa: F401  (used by the callers)
        server = _Server()
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close()))
        original = ezstat.EzStat(KEY, timeout=5, batch=False)
        original.base_url = "http://127.0.0.1:%d/api/ez" % server.server_address[1]
        self.addCleanup(original.close)
        clone = make_copy(original)
        self.assertTrue(clone.count("clone_warm"))  # an idle connection is now in the copy's pool
        read_fd, write_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(read_fd)
            ok = clone.count("child")
            os.write(write_fd, b"1" if ok else b"0")
            os._exit(0)
        os.close(write_fd)
        parent_ok = clone.count("parent")
        child_ok = os.read(read_fd, 1) == b"1"
        os.close(read_fd)
        os.waitpid(pid, 0)
        conns = dict(server.conn_of)
        self.assertTrue(parent_ok, "the parent's point")
        self.assertTrue(child_ok, "the child's point")
        self.assertEqual(sorted(server.seen), ["child", "clone_warm", "parent"])
        self.assertNotEqual(conns["parent"], conns["child"],
                            "parent and child shared one connection: %r" % (server.conn_of,))
        # The parent's copy still uses its own kept connection afterwards.
        self.assertTrue(clone.count("parent_again"))
        conns = dict(server.conn_of)
        self.assertEqual(conns["parent_again"], conns["parent"])

    def test_copy_then_fork(self):
        import copy
        self._run(copy.copy)

    def test_deepcopy_then_fork(self):
        import copy
        self._run(copy.deepcopy)

    def test_pickle_then_fork(self):
        import pickle
        self._run(lambda c: pickle.loads(pickle.dumps(c)))
