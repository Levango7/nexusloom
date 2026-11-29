"""重定向凭证剥离判据（security 审查 Minor #2，2026-11-28）。

urllib 默认把请求头原样带到重定向目标——服务端一处 30x 就能把 Bearer 凭证
发到别的主机。判据两条：同源重定向保留 Authorization；跨源重定向剥离它。
"""
from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from loom_core import LoomClient


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):  # 静音
        pass

    def do_GET(self):
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "/after")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.server.seen.append(self.headers.get("Authorization"))
        body = b'{"ok": true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def _serve(location: str | None):
    """location=None ⇒ 记录 Authorization 的终点；否则 ⇒ 302 到 location 的跳板。"""
    if location is None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        server.seen: list[str | None] = []
    else:
        class _Hop(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.send_response(302)
                self.send_header("Location", location)
                self.send_header("Content-Length", "0")
                self.end_headers()
        server = ThreadingHTTPServer(("127.0.0.1", 0), _Hop)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


@pytest.fixture()
def servers():
    started = []

    def start(location):
        server = _serve(location)
        started.append(server)
        return server

    yield start
    for server in started:
        server.shutdown()


def test_same_origin_redirect_keeps_authorization(servers):
    """同一 server 内 302 → 自身路径：凭证必须保留（正常同源跳转不该被误伤）。"""
    target = servers(None)
    client = LoomClient(f"http://127.0.0.1:{target.server_port}", token="secret-token")
    client._get("/redirect")
    assert target.seen == ["Bearer secret-token"]


def test_cross_origin_redirect_strips_authorization(servers):
    target = servers(None)
    hop = servers(f"http://127.0.0.1:{target.server_port}/after")
    client = LoomClient(f"http://127.0.0.1:{hop.server_port}", token="secret-token")
    client._get("/go")
    assert target.seen == [None], "跨源重定向不得把 Bearer 发到新主机"
