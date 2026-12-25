"""能力面结果端点判据（GET /api/capability/document/<job_id>）。

A 方案（2026-12-01 拍板）：提交时把 spec 落盘到 state_root()/capability/<job_id>.json，
结果端点读回并调 project_result 投影——调用方零额外输入。
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import pytest

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from loom_core.admin_api import AdminAPI, AdminHandler  # noqa: E402
from loom_core.capability import spec_hash  # noqa: E402
from loom_core.client import LoomClient, LoomError  # noqa: E402
from loom_core.pipeline import PipelineTask, TaskStatus  # noqa: E402

TOK_ADMIN = "tok-admin-res"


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
    f = tmp_path / "tokens.yaml"
    f.write_text("tokens:\n  - id: admin\n    admin: true\n"
                 f"    token_sha256: {hashlib.sha256(TOK_ADMIN.encode()).hexdigest()}\n",
                 encoding="utf-8")
    return f


def _orch(tmp_path: Path):
    from loom_core import PipelineOrchestrator

    orch = PipelineOrchestrator(agents_dir=str(PROJECT / "agents"),
                                checkpoint_dir=str(tmp_path / "ckpt"))
    orch.register_agents()

    def run_plan(plan, input_file="", task_id="", wait=False, owner=""):
        task = PipelineTask(id=task_id, pipeline_name="demo", input_file=input_file,
                            config={}, status=TaskStatus.DONE, owner=owner)
        orch._running_tasks[task_id] = task
        return task

    orch.run_plan = run_plan  # type: ignore[method-assign]
    return orch


def _start(orch, tokens_file: Path):
    api = AdminAPI(host="127.0.0.1", port=0, api_key="", tokens_file=str(tokens_file))
    assert api.start(orch) is True
    return f"http://127.0.0.1:{api._server.server_address[1]}", api


def spec(**over):
    base = {"schema_version": 1, "type": "report", "topic": "结果端点冒烟"}
    base.update(over)
    return base


@pytest.fixture()
def running(tmp_path, monkeypatch):
    import loom_core.capability_submit as cs

    monkeypatch.setattr(cs, "TYPE_PIPELINES", {"report": "demo"})
    monkeypatch.setenv("LOOM_STATE_DIR", str(tmp_path / "state"))
    orch = _orch(tmp_path)
    base, api = _start(orch, _tokens(tmp_path))
    try:
        yield base, orch
    finally:
        api.stop()


def test_capability_result_roundtrip(running):
    base, _ = running
    client = LoomClient(base, token=TOK_ADMIN)
    submitted = client._request("POST", "/api/capability/document",
                                body={"spec": spec(), "wait": False})
    job_id = submitted["job_id"]

    result = client._request("GET", f"/api/capability/document/{job_id}")
    assert result["job_id"] == job_id
    assert result["status"] == "done"
    assert result["verdict"] == "pass"
    assert result["spec_hash"] == spec_hash(spec())
    for key in ("artifacts", "sources_used", "checks", "uncertainties", "errors"):
        assert key in result, result


def test_capability_result_carries_source_report(running):
    """提交侧物化的源报告经 state 目录回读，进入 sources_used（2026-12-13 P1）。"""
    base, _ = running
    client = LoomClient(base, token=TOK_ADMIN)
    payload = spec(sources=[{"kind": "text", "ref": "内联材料：成本 3500 元"}])
    submitted = client._request("POST", "/api/capability/document",
                                body={"spec": payload, "wait": False})
    result = client._request("GET",
                             f"/api/capability/document/{submitted['job_id']}")
    content = "内联材料：成本 3500 元"
    assert [row["kind"] for row in result["sources_used"]] == ["text"]
    assert result["sources_used"][0]["bytes"] == len(content.encode())
    assert result["sources_used"][0]["sha256"] == hashlib.sha256(content.encode()).hexdigest()
    assert result["sources_used"][0]["ref"].startswith("<text:")


def test_capability_result_unknown_job_is_404(running):
    base, _ = running
    client = LoomClient(base, token=TOK_ADMIN)
    with pytest.raises(LoomError) as ei:
        client._request("GET", "/api/capability/document/t-unknown")
    assert ei.value.status == 404


def test_capability_result_non_terminal_is_409_then_200(running):
    """未终态不是服务器故障：409 带当前 status 让宿主继续等；转终态后同一 URL 返回结果。"""
    base, orch = running
    client = LoomClient(base, token=TOK_ADMIN)
    submitted = client._request("POST", "/api/capability/document",
                                body={"spec": spec(), "wait": False})
    job_id = submitted["job_id"]
    task = orch._running_tasks[job_id]
    task.status = TaskStatus.RUNNING
    with pytest.raises(LoomError) as ei:
        client._request("GET", f"/api/capability/document/{job_id}")
    assert ei.value.status == 409
    assert ei.value.body["error"] == "job not terminal"
    assert ei.value.body["status"] == "running"
    assert ei.value.body["job_id"] == job_id
    task.status = TaskStatus.DONE
    result = client._request("GET", f"/api/capability/document/{job_id}")
    assert result["status"] == "done"
