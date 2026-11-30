"""产物下载 + 异步面判据（封装批：sdk.md「还没做」两条收口）。

- download()：GET /api/deliveries/{run_id}/download 的字节通道。越界口径在服务端
  钉死（账本 output_path、越权=不存在=404），这里钉客户端发出去的帧形状与错误模型。
- AsyncLoomClient：to_thread 包同步面，方法表不同源实现，判据钉往返与错误透传。
用 stdlib 桩服务器，离线可跑。
"""
from __future__ import annotations

import asyncio
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from loom_core import LoomClient
from loom_core.client import AsyncLoomClient, LoomError, routes

BLOB = b"%PDF-1.4 fake artifact bytes"


class _Stub(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.status = 200
        self.body: bytes = BLOB
        self.requests: list[dict] = []


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):  # 静音，别污染测试输出
        pass

    def _reply(self):
        self.send_response(self.server.status)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(self.server.body)))
        self.end_headers()
        self.wfile.write(self.server.body)

    def do_GET(self):
        self.server.requests.append({"method": self.command, "path": self.path})
        self._reply()

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        self.server.requests.append({"method": self.command, "path": self.path})
        self._reply()


@pytest.fixture()
def stub():
    server = _Stub()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()


def test_download_returns_bytes_and_frame_shape(stub):
    client = LoomClient(f"http://127.0.0.1:{stub.server_port}", token="alice-2026")
    assert client.download("r-1") == BLOB
    assert stub.requests == [{"method": "GET", "path": "/api/deliveries/r-1/download"}]


def test_download_route_in_same_source_table():
    assert routes()["download"] == ("GET", "/api/deliveries/{run_id}/download")


def test_download_http_error_model(stub):
    stub.status = 404
    stub.body = b'{"error": "delivery not found"}'
    client = LoomClient(f"http://127.0.0.1:{stub.server_port}")
    with pytest.raises(LoomError) as ei:
        client.download("r-1")
    assert ei.value.status == 404
    assert ei.value.body["error"] == "delivery not found"


def test_async_download_roundtrip(stub):
    client = AsyncLoomClient(f"http://127.0.0.1:{stub.server_port}", token="alice-2026")
    assert asyncio.run(client.download("r-1")) == BLOB


def test_async_generate_roundtrip(stub):
    stub.body = b'{"task_id": "t-9", "status": "done"}'
    client = AsyncLoomClient(f"http://127.0.0.1:{stub.server_port}")
    snap = asyncio.run(client.generate(query="写摘要", pipeline="docgen", timeout=5))
    assert snap["task_id"] == "t-9"


def test_async_error_passthrough(stub):
    stub.status = 401
    stub.body = b'{"error": "unauthorized"}'
    client = AsyncLoomClient(f"http://127.0.0.1:{stub.server_port}")
    with pytest.raises(LoomError) as ei:
        asyncio.run(client.download("r-1"))
    assert ei.value.status == 401


def test_download_respects_max_bytes(stub):
    """超限抛 LoomError，不无限读入内存（嵌入方进程不该被打满）。"""
    stub.body = b"x" * 2048
    client = LoomClient(f"http://127.0.0.1:{stub.server_port}")
    with pytest.raises(LoomError):
        client.download("r-1", max_bytes=1024)


def test_download_quotes_run_id(stub):
    """非法字符先 quote：即便服务端白名单兜底，客户端也不该静默打错路径形状。"""
    client = LoomClient(f"http://127.0.0.1:{stub.server_port}")
    client.download("r 1/2")
    assert stub.requests[-1]["path"] == "/api/deliveries/r%201%2F2/download"
