import os
import tempfile
import threading
import unittest

from gleaner.checker.pipeline import ProviderStop, judge
from gleaner.lab.providers import HttpResult
from tests.checker.fixtures import checker_spec, write_config


class FakeSocksProxy:
    """A one-connection-at-a-time SOCKS5 proxy that maps every name to 127.0.0.1."""

    def __init__(self, refuse=False):
        import socket
        self.refuse = refuse  # answer CONNECT with "host unreachable", as when the exit is offline
        self.names = []
        self.server = socket.create_server(("127.0.0.1", 0))
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        import socket
        import struct
        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            with client:
                client.recv(3)
                client.sendall(b"\x05\x00")
                head = client.recv(5)
                name = client.recv(head[4]).decode()
                port = struct.unpack(">H", client.recv(2))[0]
                self.names.append(name)
                if self.refuse:
                    client.sendall(b"\x05\x04\x00\x01\x00\x00\x00\x00\x00\x00")
                    continue
                upstream = socket.create_connection(("127.0.0.1", port))
                client.sendall(b"\x05\x00\x00\x01\x7f\x00\x00\x01" + struct.pack(">H", port))
                self._pipe(client, upstream)

    @staticmethod
    def _pipe(a, b):
        import select
        with b:
            while True:
                ready, _, _ = select.select([a, b], [], [], 5)
                if not ready:
                    return
                for src in ready:
                    data = src.recv(65536)
                    if not data:
                        return
                    (b if src is a else a).sendall(data)

    def close(self):
        self.server.close()


class ProxyTest(unittest.TestCase):
    def test_model_request_goes_through_the_proxy(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from gleaner.checker.proxy import socks_transport
        seen = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                seen.append((self.headers["Host"], self.headers["Authorization"],
                             self.rfile.read(int(self.headers["Content-Length"]))))
                payload = b'{"ok": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        proxy = FakeSocksProxy()
        try:
            send = socks_transport(f"socks5h://127.0.0.1:{proxy.port}")
            port = server.server_address[1]
            result = send(f"http://model.invalid:{port}/v1/ask", {"Authorization": "Bearer k"}, b"{}", 5)
            self.assertEqual((result.status, result.body), (200, b'{"ok": true}'))
            self.assertEqual(proxy.names, ["model.invalid"])  # the proxy resolved the name
            self.assertEqual(seen, [(f"model.invalid:{port}", "Bearer k", b"{}")])
        finally:
            proxy.close()
            server.shutdown()
            server.server_close()

    def _keepalive_server(self, close_after_first=False):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        seen = []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                seen.append(self.client_address)
                payload = b'{"ok": true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                if close_after_first and len(seen) == 1:
                    self.close_connection = True  # drop the connection without announcing it

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server, seen

    def test_connection_is_kept_between_calls(self):
        from gleaner.checker.proxy import socks_transport
        server, seen = self._keepalive_server()
        proxy = FakeSocksProxy()
        self.addCleanup(proxy.close)
        send = socks_transport(f"socks5h://127.0.0.1:{proxy.port}")
        self.addCleanup(send.close)
        url = f"http://model.invalid:{server.server_address[1]}/v1/ask"
        results = [send(url, {}, b"{}", 5) for _ in range(3)]
        self.assertEqual([r.status for r in results], [200, 200, 200])
        self.assertEqual(len(proxy.names), 1)  # one tunnel for all three calls
        self.assertEqual(len(set(seen)), 1)

    def test_dropped_connection_is_reopened_once(self):
        from gleaner.checker.proxy import socks_transport
        server, seen = self._keepalive_server(close_after_first=True)
        proxy = FakeSocksProxy()
        self.addCleanup(proxy.close)
        send = socks_transport(f"socks5h://127.0.0.1:{proxy.port}")
        self.addCleanup(send.close)
        url = f"http://model.invalid:{server.server_address[1]}/v1/ask"
        self.assertEqual(send(url, {}, b"{}", 5).status, 200)
        self.assertEqual(send(url, {}, b"{}", 5).status, 200)  # the stale connection is replaced
        self.assertEqual(len(proxy.names), 2)

    def test_threads_are_spread_across_proxies(self):
        from gleaner.checker.proxy import socks_transport
        server, seen = self._keepalive_server()
        proxies = [FakeSocksProxy(), FakeSocksProxy()]
        for p in proxies:
            self.addCleanup(p.close)
        send = socks_transport([f"socks5h://127.0.0.1:{p.port}" for p in proxies])
        self.addCleanup(send.close)
        url = f"http://model.invalid:{server.server_address[1]}/v1/ask"
        statuses = []
        threads = [threading.Thread(target=lambda: statuses.append(send(url, {}, b"{}", 5).status)) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(statuses, [200, 200])
        self.assertEqual([len(p.names) for p in proxies], [1, 1])

    def test_unreachable_proxy_raises(self):
        import socket
        from gleaner.checker.proxy import ProxyUnavailable, socks_transport
        with socket.create_server(("127.0.0.1", 0)) as probe:
            port = probe.getsockname()[1]
        with self.assertRaises(ProxyUnavailable):  # nothing listens: connection refused
            socks_transport(f"socks5h://127.0.0.1:{port}")("https://model.invalid/v1", {}, b"{}", 2)
        proxy = FakeSocksProxy(refuse=True)
        try:
            with self.assertRaises(ProxyUnavailable):  # the proxy cannot reach the provider
                socks_transport(f"socks5h://127.0.0.1:{proxy.port}")("https://model.invalid/v1", {}, b"{}", 2)
        finally:
            proxy.close()

    def test_shadow_reports_provider_and_proxy_errors(self):
        import contextlib
        import io
        from unittest import mock
        from gleaner.checker import cli
        from gleaner.checker.pipeline import Snapshot
        from gleaner.checker.proxy import ProxyUnavailable
        snapshot = Snapshot(5, "ok", "ok", "ok", input_text="{}")
        with tempfile.TemporaryDirectory() as tmp:
            path = str(write_config(tmp))
            for error in (ProviderStop("config_error: http_451"), ProxyUnavailable("refused")):
                err = io.StringIO()
                with mock.patch.dict(os.environ, {"TYPESAFE_API_KEY": "k"}), \
                        mock.patch("gleaner.checker.pipeline.fetch_snapshot", return_value=snapshot), \
                        mock.patch("gleaner.checker.pipeline.judge", side_effect=error), \
                        contextlib.redirect_stderr(err):
                    code = cli.main(["--config", path, "shadow", "5"])
                self.assertEqual(code, 4)
                self.assertIn("error:", err.getvalue())
                self.assertNotIn("Traceback", err.getvalue())

    def test_region_block_stops_the_provider(self):
        def blocked(url, headers, body, timeout):
            return HttpResult(451, b'{"title": "not available in your region", "status": 451}', {})
        with self.assertRaises(ProviderStop):
            judge(checker_spec(), "k", "{}", transport=blocked, sleep=lambda s: None)
