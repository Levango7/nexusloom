"""能力面 HTTP 端点判据（POST /api/capability/document）。

真 HTTP：AdminAPI 绑 127.0.0.1:0 + tokens.yaml admin token；run_plan 用 stub
（能力入口只测「规格 → 提交」链路，引擎执行由既有测试覆盖）。
请求走 LoomClient._request（复用既有请求点，不新写网络调用）。
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import pytest

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from loom_core.admin_api import AdminAPI, AdminHandler  # noqa: E402
from loom_core.client import LoomClient, LoomError  # noqa: E402

TOK_ADMIN = "tok-admin-cap"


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
    f.write_text(f"""
tokens:
  - id: admin
    admin: true
    token_sha256: {hashlib.sha256(TOK_ADMIN.encode()).hexdigest()}
""", encoding="utf-8")
    return f


class _StubTask:
    def __init__(self, task_id: str):
        self.id = task_id


def _orch(tmp_path: Path):
    from loom_core import PipelineOrchestrator

    orch = PipelineOrchestrator(agents_dir=str(PROJECT / "agents"),
                                checkpoint_dir=str(tmp_path / "ckpt"))
    orch.register_agents()
    calls: list[dict] = []

    def run_plan(plan, input_file="", task_id="", wait=False, owner=""):
        calls.append({"task_id": task_id, "wait": wait, "owner": owner,
                      "input_file": input_file})
        return _StubTask(task_id or "t-stub")

    orch.run_plan = run_plan  # type: ignore[method-assign]
    orch._capability_calls = calls  # type: ignore[attr-defined]
    return orch


def _start(orch, tokens_file: Path):
    api = AdminAPI(host="127.0.0.1", port=0, api_key="", tokens_file=str(tokens_file))
    assert api.start(orch) is True
    return f"http://127.0.0.1:{api._server.server_address[1]}", api


def _post(client: LoomClient, payload: dict):
    try:
        return 200, client._request("POST", "/api/capability/document", body=payload)
    except LoomError as e:
        return e.status, e.body


@pytest.fixture()
def running(tmp_path, monkeypatch):
    import loom_core.capability_submit as cs

    monkeypatch.setattr(cs, "TYPE_PIPELINES", {"report": "alert-runbook"})
    orch = _orch(tmp_path)
    base, api = _start(orch, _tokens(tmp_path))
    try:
        yield base, orch
    finally:
        api.stop()


def spec(**over):
    base = {"schema_version": 1, "type": "report", "topic": "季度交付综述"}
    base.update(over)
    return base


def test_capability_submit_ok(running):
    base, orch = running
    client = LoomClient(base, token=TOK_ADMIN)
    status, payload = _post(client, {"spec": spec()})
    assert status == 200, payload
    assert payload["job_id"]
    assert payload["spec_hash"].startswith("sha256:")
    assert len(orch._capability_calls) == 1
    assert orch._capability_calls[0]["owner"] == "admin"
    assert orch._capability_calls[0]["wait"] is False


def test_capability_invalid_spec_is_400_with_fields(running):
    base, _ = running
    client = LoomClient(base, token=TOK_ADMIN)
    status, payload = _post(client, {"spec": spec(type="nope")})
    assert status == 400, payload
    assert payload["code"] == "invalid_document_spec"
    assert payload["fields"][0]["field"] == "type"


def test_capability_declared_inputs_rejected(running, monkeypatch):
    base, _ = running
    import loom_core.capability_submit as cs

    monkeypatch.setattr(cs, "_declaration", lambda plan: {"type": "object"})
    client = LoomClient(base, token=TOK_ADMIN)
    status, payload = _post(client, {"spec": spec()})
    assert status == 400, payload
    assert payload["code"] == "capability_rejected"
