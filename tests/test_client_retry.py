"""GET 幂等重试/退避判据（2026-11-28 封装批）。

语义裁决：只有 GET 自动重试（status/wait/artifacts/deliveries/locks/download
等只读面）；POST 永不重试——提交类重放会产生第二次运行，SDK 不在传输层替
调用方做这个决定（与 sdk.md 既有立场一致）。触发面：连接失败（URLError）
与 5xx；4xx 不重试。默认 retries=0 = 行为不变。
"""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from loom_core import LoomClient
from loom_core.client import LoomError


class _Flaky(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.fail_times = 0
        self.status = 500
        self.hits: list[str] = []


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _reply(self):
        self.server.hits.append(f"{self.command} {self.path}")
        if len(self.server.hits) <= self.server.fail_times:
            self.send_response(self.server.status)
            body = b'{"error": "boom"}'
        else:
            self.send_response(200)
            body = json.dumps({"status": "done", "task_id": "t-1"}).encode()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self._reply()

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        self._reply()


@pytest.fixture()
def flaky():
    server = _Flaky()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()


def _client(server, **kw):
    return LoomClient(f"http://127.0.0.1:{server.server_port}", **kw)


def test_get_retries_5xx_until_success(flaky):
    flaky.fail_times = 2
    client = _client(flaky, retries=2, backoff=0.01)
    assert client.status("t-1")["status"] == "done"
    assert len(flaky.hits) == 3


def test_post_never_retries(flaky):
    flaky.fail_times = 5
    client = _client(flaky, retries=3, backoff=0.01)
    with pytest.raises(LoomError) as ei:
        client.submit(query="q")
    assert ei.value.status == 500
    assert len(flaky.hits) == 1, "POST 重放会产生第二次运行，绝不自动重试"


def test_default_is_no_retry(flaky):
    flaky.fail_times = 1
    client = _client(flaky)
    with pytest.raises(LoomError):
        client.status("t-1")
    assert len(flaky.hits) == 1


def test_4xx_not_retried(flaky):
    flaky.fail_times = 1
    flaky.status = 404
    client = _client(flaky, retries=3, backoff=0.01)
    with pytest.raises(LoomError) as ei:
        client.status("t-1")
    assert ei.value.status == 404
    assert len(flaky.hits) == 1
