"""能力面离线端到端冒烟：规格 → 提交 → 真跑 demo → 产物 → 投影。

与 test_capability_endpoint 的分工：那条用 stub run_plan 测 HTTP 形状；
这条用真 Scheduler 解析 + 真 run_plan 跑 demo（全离线、无 LLM、无 Key），
证明「规格进 → 过门禁产物出」是链路通而不是 stub 假绿。
沙盒模式照抄 loom_core/demo.py：状态目录进沙盒 + chdir 后交付物也落沙盒。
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
from loom_core.capability_result import project_result  # noqa: E402
from loom_core.client import LoomClient, LoomError  # noqa: E402

TOK_ADMIN = "tok-admin-e2e"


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
    f.write_text(
        "tokens:\n  - id: admin\n    admin: true\n"
        f"    token_sha256: {hashlib.sha256(TOK_ADMIN.encode()).hexdigest()}\n",
        encoding="utf-8")
    return f


def spec(**over):
    base = {
        "schema_version": 1,
        "type": "report",
        "topic": "离线端到端冒烟",
        "constraints": {
            "must_cover": ["离线"],
            "must_avoid": ["zzz-never-present-zzz"],
            "formats": ["md"],
        },
    }
    base.update(over)
    return base


def test_offline_spec_to_delivery_end_to_end(tmp_path, monkeypatch):
    import loom_core.capability_submit as cs

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    monkeypatch.setenv("LOOM_STATE_DIR", str(sandbox / "state"))
    monkeypatch.setenv("LOOM_VERSIONS_DIR", str(sandbox / "versions"))
    # demo 的 output_dir 是相对路径：只在沙盒 cwd 里跑，交付物不落仓库
    monkeypatch.chdir(sandbox)
    monkeypatch.setattr(cs, "TYPE_PIPELINES", {"report": "demo"})

    from loom_core import PipelineOrchestrator

    orch = PipelineOrchestrator(agents_dir=str(PROJECT / "agents"),
                                checkpoint_dir=str(sandbox / "ckpt"))
    orch.register_agents()
    api = AdminAPI(host="127.0.0.1", port=0, api_key="",
                   tokens_file=str(_tokens(tmp_path)))
    assert api.start(orch) is True
    base = f"http://127.0.0.1:{api._server.server_address[1]}"
    try:
        client = LoomClient(base, token=TOK_ADMIN, timeout=180)
        try:
            submitted = client._request(
                "POST", "/api/capability/document",
                body={"spec": spec(), "wait": True})
        except LoomError as e:
            pytest.fail(f"capability submit failed: {e.status} {e.body}")
        job_id = submitted["job_id"]
        assert submitted["spec_hash"] == spec_hash(spec())

        task_payload = client.status(job_id)
        assert task_payload["status"] == "done", task_payload

        result = project_result(spec(), task_payload)
        assert result.status == "done"
        assert result.artifacts, "交付物清单不能为空"
        assert any(a.mime == "text/markdown" for a in result.artifacts)
        assert result.spec_hash == spec_hash(spec())

        names = {c.name for c in result.checks}
        assert {"must_cover", "must_avoid"} <= names, result.checks
        text_checks = [c for c in result.checks if c.name in {"must_cover", "must_avoid"}]
        assert all(c.result == "pass" for c in text_checks), text_checks
        assert result.verdict == "pass", result.checks
    finally:
        api.stop()
