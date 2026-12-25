"""能力面 Python SDK 判据（submit_capability / capability_result / cancel_capability）。

钉三件事：
1. 三个方法打到契约端点、HTTP 动词与请求体正确（记录传输层，不走网络）；
2. AsyncLoomClient 同形镜像（asyncio.to_thread 包同步面）；
3. SDK 路由 ↔ OpenAPI spec ↔ docs/sdk.md 的「三处同源」由
   tests/test_client_sdk.py 与 tests/test_doc_consistency.py 自动覆盖。
"""
from __future__ import annotations

import asyncio
from typing import Any

from loom_core.client import AsyncLoomClient, LoomClient


class RecordingClient(LoomClient):
    def __init__(self) -> None:
        super().__init__("http://127.0.0.1:1", token="tok")
        self.calls: list[tuple[Any, ...]] = []

    def _request(self, method: str, path: str, *, body: Any = None,
                 params: Any = None, binary: bool = False,
                 max_bytes: int | None = None) -> Any:
        self.calls.append((method, path, body))
        return {"ok": True, "path": path}


def test_submit_capability_posts_spec_and_wait():
    client = RecordingClient()
    spec = {"schema_version": 4, "type": "report", "topic": "季度交付综述"}
    out = client.submit_capability(spec, wait=True)
    assert out["ok"] is True
    assert client.calls == [("POST", "/api/capability/document",
                             {"spec": spec, "wait": True})]


def test_submit_capability_defaults_wait_false():
    client = RecordingClient()
    client.submit_capability({"schema_version": 4, "type": "report", "topic": "x"})
    assert client.calls[0][2]["wait"] is False


def test_capability_result_gets_job_path():
    client = RecordingClient()
    client.capability_result("abc123")
    assert client.calls == [("GET", "/api/capability/document/abc123", None)]


def test_cancel_capability_posts_cancel_path():
    client = RecordingClient()
    client.cancel_capability("abc123")
    assert client.calls == [("POST", "/api/capability/document/abc123/cancel", {})]


def test_async_mirrors_delegate_to_sync_surface():
    async_client = AsyncLoomClient("http://127.0.0.1:1", token="tok")
    recording = RecordingClient()
    async_client._sync = recording

    async def run() -> None:
        await async_client.submit_capability(
            {"schema_version": 4, "type": "report", "topic": "x"}, wait=False)
        await async_client.capability_result("abc123")
        await async_client.cancel_capability("abc123")

    asyncio.run(run())
    assert [(row[0], row[1]) for row in recording.calls] == [
        ("POST", "/api/capability/document"),
        ("GET", "/api/capability/document/abc123"),
        ("POST", "/api/capability/document/abc123/cancel"),
    ]
