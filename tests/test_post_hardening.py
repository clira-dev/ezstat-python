"""Unit tests for the unbatched send: POST, key in the body and never in the URL, and an
HTTP 200 with an error body counts as a failure. A local mock server only; nothing leaves
the machine."""

import json
import os
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer

import ezstat

KEY = "SECRETKEY-abc123"


class _Mock(HTTPServer):
    def __init__(self, status, body):
        self.status = status
        self.body = body
        self.seen = []
        super().__init__(("127.0.0.1", 0), _Handler)


class _Handler(BaseHTTPRequestHandler):
    def _answer(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length).decode() if length else ""
        self.server.seen.append({
            "method": self.command,
            "path": self.path,
            "content_type": self.headers.get("Content-Type"),
            "body": body,
        })
        payload = self.server.body.encode()
        self.send_response(self.server.status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = _answer

    def log_message(self, *args):
        pass


class PostHardeningTest(unittest.TestCase):
    def setUp(self):
        self._old_no_proxy = os.environ.get("NO_PROXY")
        os.environ["NO_PROXY"] = "127.0.0.1"
        os.environ.pop("no_proxy", None)

    def tearDown(self):
        if self._old_no_proxy is None:
            os.environ.pop("NO_PROXY", None)
        else:
            os.environ["NO_PROXY"] = self._old_no_proxy

    def _client(self, status, body):
        server = _Mock(status, body)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close()))
        client = ezstat.EzStat(KEY, timeout=3, batch=False)
        client.base_url = "http://127.0.0.1:%d/api/ez" % server.server_address[1]
        return client, server

    def test_count_is_post_with_key_in_body_not_url(self):
        client, server = self._client(200, '{"status":"ok"}')
        self.assertTrue(client.count("signups", 3))
        self.assertEqual(len(server.seen), 1)
        seen = server.seen[0]
        self.assertEqual(seen["method"], "POST")
        self.assertEqual(seen["path"], "/ez")
        self.assertNotIn(KEY, seen["path"])
        self.assertNotIn("?", seen["path"])
        self.assertTrue(seen["content_type"].startswith("application/x-www-form-urlencoded"))
        form = urllib.parse.parse_qs(seen["body"])
        self.assertEqual(form["ezkey"], [KEY])
        self.assertEqual(form["stat"], ["signups"])
        self.assertEqual(form["count"], ["3"])
        self.assertEqual(client.stats(), {"sent": 1, "failed": 0, "dropped": 0})

    def test_value_is_post_with_value_in_body(self):
        client, server = self._client(200, '{"status":"ok"}')
        self.assertTrue(client.value("latency", 42.5))
        seen = server.seen[0]
        self.assertEqual(seen["method"], "POST")
        self.assertNotIn("?", seen["path"])
        self.assertEqual(urllib.parse.parse_qs(seen["body"])["value"], ["42.5"])

    def test_http_200_with_status_error_is_a_failure(self):
        client, server = self._client(200, '{"status":"error","msg":"datapoint limit reached"}')
        self.assertFalse(client.count("signups"))
        self.assertEqual(client.stats()["failed"], 1)
        self.assertEqual(client.stats()["sent"], 0)

    def test_http_200_with_error_field_is_a_failure(self):
        client, server = self._client(200, json.dumps({"error": "invalid api key"}))
        self.assertFalse(client.count("signups"))

    def test_http_4xx_is_a_failure(self):
        client, server = self._client(429, '{"status":"error","msg":"quota"}')
        self.assertFalse(client.count("signups"))

    def test_non_json_200_is_success(self):
        client, server = self._client(200, "ok")
        self.assertTrue(client.count("signups"))

    def test_version(self):
        self.assertEqual(ezstat.__version__, "0.4.2")


if __name__ == "__main__":
    unittest.main()


class _RedirectSource(HTTPServer):
    """Answers every request with a redirect (status in self.code) to self.location."""

    def __init__(self, code, location):
        self.code = code
        self.location = location
        self.seen = []
        super().__init__(("127.0.0.1", 0), _RedirectHandler)


class _RedirectHandler(BaseHTTPRequestHandler):
    def _answer(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length).decode() if length else ""
        self.server.seen.append({"method": self.command, "path": self.path, "body": body})
        self.send_response(self.server.code)
        self.send_header("Location", self.server.location)
        self.send_header("Content-Length", "0")
        self.end_headers()

    do_GET = do_POST = _answer

    def log_message(self, *args):
        pass


class RedirectTest(unittest.TestCase):
    """/ez answers 301, 302, 307 or 308 pointing at another local port. The key-bearing body
    must never reach the redirect target, and the call must return failure."""

    def setUp(self):
        self._old_no_proxy = os.environ.get("NO_PROXY")
        os.environ["NO_PROXY"] = "127.0.0.1"
        os.environ.pop("no_proxy", None)

    def tearDown(self):
        if self._old_no_proxy is None:
            os.environ.pop("NO_PROXY", None)
        else:
            os.environ["NO_PROXY"] = self._old_no_proxy

    def _serve(self, server):
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close()))
        return server

    def test_redirects_are_not_followed_and_are_failures(self):
        for code in (301, 302, 307, 308):
            with self.subTest(code=code):
                target = self._serve(_Mock(200, '{"status":"ok"}'))
                source = self._serve(_RedirectSource(
                    code, "http://127.0.0.1:%d/ez" % target.server_address[1]))
                client = ezstat.EzStat(KEY, timeout=3, batch=False)
                client.base_url = "http://127.0.0.1:%d/api/ez" % source.server_address[1]
                result = client.count("signups")
                self.assertEqual(len(source.seen), 1, "the point was sent to /ez once")
                self.assertEqual(source.seen[0]["method"], "POST")
                self.assertEqual(target.seen, [], "nothing was sent to the redirect target")
                self.assertFalse(result, "a redirect is a failure")
                self.assertEqual(client.stats()["failed"], 1)
                self.assertEqual(client.stats()["sent"], 0)
