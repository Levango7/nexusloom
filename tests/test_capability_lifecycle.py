"""能力面生命周期判据（2026-12-14 P3 第一刀）。

钉两件事：
1. `POST /api/capability/document/<job_id>/cancel`：按作用域取消；不可见 404；
   已终态幂等 `cancelled=false`；GET 同一路径 405 + `Allow: POST`（F2 纪律）。
2. 状态 GC：只删早于 cutoff 的目录直属 `*.json`；dry-run 不删；非法 days 拒绝。
"""
from __future__ import annotations

import hashlib
import os
import sys
from pathlib import Path

import pytest

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from loom_core.admin_api import AdminAPI, AdminHandler  # noqa: E402
from loom_core.capability_gc import prune_capability_state  # noqa: E402
from loom_core.client import LoomClient, LoomError  # noqa: E402
from loom_core.pipeline import PipelineTask, TaskStatus  # noqa: E402

TOK_ADMIN = "tok-admin-life"
TOK_ALICE = "tok-alice-life"
TOK_BOB = "tok-bob-life"


@pytest.fixture(autouse=True)
def reset_handler_state():
    yield
    AdminHandler.api_key = None
    AdminHandler.server_host = "127.0.0.1"
    AdminHandler.orch = None
    AdminHandler.tokens = None
    AdminHandler.principal = None
    AdminHandler.dashboard_dir = None


def _tokens(tmp_path: Path) -> Path:
    def entry(name: str, admin: bool, token: str) -> str:
        digest = hashlib.sha256(token.encode()).hexdigest()
        return (f"  - id: {name}\n    admin: {str(admin).lower()}\n"
                f"    token_sha256: {digest}\n")

    path = tmp_path / "tokens.yaml"
    path.write_text("tokens:\n"
                    + entry("admin", True, TOK_ADMIN)
                    + entry("alice", False, TOK_ALICE)
                    + entry("bob", False, TOK_BOB), encoding="utf-8")
    return path


def _task(owner: str, status: TaskStatus = TaskStatus.RUNNING) -> PipelineTask:
    return PipelineTask(id="a" * 16, pipeline_name="demo", input_file="", config={},
                        status=status, owner=owner)


class FakeOrch:
    def __init__(self, task: PipelineTask):
        self.task = task

    def get_task(self, task_id: str):
        return self.task if task_id == self.task.id else None

    def cancel(self, task_id: str) -> bool:
        if task_id != self.task.id:
            return False
        if self.task.status in (TaskStatus.PENDING, TaskStatus.RUNNING,
                                TaskStatus.PAUSED):
            self.task.status = TaskStatus.CANCELLED
            return True
        return False


def _start(orch, tokens_file: Path):
    api = AdminAPI(host="127.0.0.1", port=0, api_key="",
                   tokens_file=str(tokens_file))
    assert api.start(orch) is True
    return f"http://127.0.0.1:{api._server.server_address[1]}", api


# ─── cancel 端点 ────────────────────────────────────────────

def test_cancel_running_job_then_idempotent(tmp_path):
    orch = FakeOrch(_task(owner="alice"))
    base, api = _start(orch, _tokens(tmp_path))
    try:
        client = LoomClient(base, token=TOK_ADMIN)
        job = orch.task.id
        first = client._request("POST", f"/api/capability/document/{job}/cancel")
        assert first == {"job_id": job, "cancelled": True, "status": "cancelled"}
        second = client._request("POST", f"/api/capability/document/{job}/cancel")
        assert second["cancelled"] is False
        assert second["status"] == "cancelled"
    finally:
        api.stop()


def test_cancel_unknown_job_is_404_and_get_is_405(tmp_path):
    orch = FakeOrch(_task(owner="alice"))
    base, api = _start(orch, _tokens(tmp_path))
    try:
        client = LoomClient(base, token=TOK_ADMIN)
        with pytest.raises(LoomError) as ei:
            client._request("POST", "/api/capability/document/" + "b" * 16 + "/cancel")
        assert ei.value.status == 404
        with pytest.raises(LoomError) as ei2:
            client._request("GET", f"/api/capability/document/{orch.task.id}/cancel")
        assert ei2.value.status == 405
    finally:
        api.stop()


def test_cancel_is_owner_scoped(tmp_path):
    orch = FakeOrch(_task(owner="alice"))
    base, api = _start(orch, _tokens(tmp_path))
    try:
        job = orch.task.id
        bob = LoomClient(base, token=TOK_BOB)
        with pytest.raises(LoomError) as ei:
            bob._request("POST", f"/api/capability/document/{job}/cancel")
        assert ei.value.status == 404
        alice = LoomClient(base, token=TOK_ALICE)
        assert alice._request("POST",
                              f"/api/capability/document/{job}/cancel")["cancelled"]
    finally:
        api.stop()


# ─── 状态 GC ──────────────────────────────────────────────

NOW = 2_000_000.0
DAY = 86400.0


def _mk(base: Path, name: str, mtime: float) -> Path:
    path = base / name
    path.write_text("{}", encoding="utf-8")
    os.utime(path, (mtime, mtime))
    return path


def test_prune_only_old_json(tmp_path):
    base = tmp_path / "capability"
    base.mkdir()
    old_spec = _mk(base, "a" * 16 + ".json", NOW - 40 * DAY)
    old_sources = _mk(base, "b" * 16 + ".sources.json", NOW - 40 * DAY)
    fresh = _mk(base, "c" * 16 + ".refinements.json", NOW - 10 * DAY)
    note = _mk(base, "notes.txt", NOW - 40 * DAY)
    temp = _mk(base, "x.json.tmp", NOW - 40 * DAY)

    result = prune_capability_state(days=30, now=NOW, directory=base)

    assert result["scanned"] == 3  # 只扫 *.json；notes.txt / *.tmp 不算
    assert sorted(result["deleted"]) == sorted([old_spec.name, old_sources.name])
    assert not old_spec.exists() and not old_sources.exists()
    assert fresh.exists() and note.exists() and temp.exists()


def test_prune_dry_run_keeps_files(tmp_path):
    base = tmp_path / "capability"
    base.mkdir()
    old = _mk(base, "a" * 16 + ".json", NOW - 40 * DAY)
    result = prune_capability_state(days=30, now=NOW, directory=base,
                                    dry_run=True)
    assert result["deleted"] == [old.name]
    assert old.exists()


@pytest.mark.parametrize("bad", [0, -1, 3651, True, 1.5])
def test_prune_rejects_bad_days(bad):
    with pytest.raises(ValueError):
        prune_capability_state(days=bad)


def test_prune_missing_dir_is_noop(tmp_path):
    result = prune_capability_state(days=30, directory=tmp_path / "nope")
    assert result["scanned"] == 0 and result["deleted"] == []
