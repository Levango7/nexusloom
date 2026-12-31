"""宿主接入冒烟：严格按 docs/embedding.md 的示例走完整离线链路。

与 test_capability_e2e_offline 的分工：那条直接调 project_result 验投影；
这条走宿主真正会用的公开面——真实 AdminAPI（HTTP）+ 真实 orchestrator +
`LoomClient.submit_capability / capability_result / download`——验证
playbook 里的调用序列与返回形状真的成立（全离线 demo 流水线，无 Key）。
"""
from __future__ import annotations

import hashlib
import sys
import time
from pathlib import Path

import pytest

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from loom_core.admin_api import AdminAPI, AdminHandler  # noqa: E402
from loom_core.capability import spec_hash  # noqa: E402
from loom_core.client import LoomClient, LoomError  # noqa: E402

TOK_ADMIN = "tok-admin-playbook"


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


def wait_result(client: LoomClient, job_id: str, *, timeout: float = 120,
                interval: float = 0.2) -> dict:
    """playbook 示例：409 = 还没好继续等，404/其他错误立刻上抛。"""
    deadline = time.time() + timeout
    while True:
        try:
            return client.capability_result(job_id)
        except LoomError as exc:
            if exc.status != 409:
                raise
            if time.time() >= deadline:
                raise TimeoutError(
                    f"job {job_id} 未在 {timeout}s 内到终态") from None
            time.sleep(interval)


def _start_runtime(tmp_path: Path, monkeypatch):
    import loom_core.capability_submit as cs

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    monkeypatch.setenv("LOOM_STATE_DIR", str(sandbox / "state"))
    monkeypatch.setenv("LOOM_VERSIONS_DIR", str(sandbox / "versions"))
    monkeypatch.chdir(sandbox)  # demo 的 output_dir 相对路径：交付物落沙盒
    monkeypatch.setattr(cs, "TYPE_PIPELINES", {"report": "demo"})

    from loom_core import PipelineOrchestrator

    orch = PipelineOrchestrator(agents_dir=str(PROJECT / "agents"),
                                checkpoint_dir=str(sandbox / "ckpt"))
    orch.register_agents()
    api = AdminAPI(host="127.0.0.1", port=0, api_key="",
                   tokens_file=str(_tokens(tmp_path)))
    assert api.start(orch) is True
    base = f"http://127.0.0.1:{api._server.server_address[1]}"
    return base, api


def test_host_playbook_offline_flow(tmp_path, monkeypatch):
    base, api = _start_runtime(tmp_path, monkeypatch)
    try:
        client = LoomClient(base, token=TOK_ADMIN, timeout=180)
        spec = {
            "schema_version": 4,
            "type": "report",
            "topic": "宿主接入冒烟：离线交付",
            "sources": [{
                "kind": "text",
                "ref": "离线体验材料：60 秒完成一次交付。",
                "id": "brief",
                "required": True,
            }],
            "constraints": {
                "must_cover": ["离线"],
                "must_avoid": ["zzz-never-present-zzz"],
                "formats": ["md"],
            },
            "metadata": {"ticket": "SMOKE-1"},
        }

        # 1) 提交（异步）→ {job_id, spec_hash, waited}
        submitted = client.submit_capability(spec, wait=False)
        assert submitted["waited"] is False
        assert submitted["spec_hash"] == spec_hash(spec)
        job_id = submitted["job_id"]

        # 2) 轮询结果：409 = 还没好，200 = DocumentResult
        result = wait_result(client, job_id)
        assert result["status"] == "done", result
        assert result["verdict"] == "pass", result["checks"]
        assert result["spec_hash"] == submitted["spec_hash"]
        assert result["capability"] == {"name": "document", "version": 4}
        for key in ("artifacts", "sources_used", "section_attributions",
                    "checks", "uncertainties", "refinements", "errors"):
            assert key in result, result
        assert result["sources_used"][0]["kind"] == "text"
        assert result["sources_used"][0]["ref"].startswith("<text:")
        check_names = {c["name"] for c in result["checks"]}
        assert {"must_cover", "must_avoid", "numeric_grounding"} <= check_names

        # 3) 产物：artifacts 清单 + download(job_id) 取本体并核对摘要
        md_artifact = next(a for a in result["artifacts"]
                          if a.get("mime") == "text/markdown")
        blob = client.download(job_id)
        assert isinstance(blob, bytes) and blob
        if md_artifact.get("sha256"):
            assert hashlib.sha256(blob).hexdigest() == md_artifact["sha256"]

        # 4) 修订血缘：带 feedback 与 revision_of 重交，结果原样回传
        revised = dict(spec)
        revised["feedback"] = ["补充一句风险提示"]
        revised["revision_of"] = submitted["spec_hash"]
        resubmitted = client.submit_capability(revised, wait=True)
        assert resubmitted["spec_hash"] != submitted["spec_hash"]
        revised_result = wait_result(client, resubmitted["job_id"])
        assert revised_result["status"] == "done", revised_result
        assert revised_result["revision_of"] == submitted["spec_hash"]
    finally:
        api.stop()


def test_delivery_ledger_visible_before_finalize(tmp_path, monkeypatch):
    """done 可见前交付账本行已落：否则宿主 done→download 会撞 404 竞态。"""
    import loom_core.capability_submit as cs
    from loom_core.deliveries import DeliveryLedger
    from loom_core.pipeline import PipelineOrchestrator
    from loom_core.scheduler import Scheduler

    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    monkeypatch.setenv("LOOM_STATE_DIR", str(sandbox / "state"))
    monkeypatch.setenv("LOOM_VERSIONS_DIR", str(sandbox / "versions"))
    monkeypatch.chdir(sandbox)
    monkeypatch.setattr(cs, "TYPE_PIPELINES", {"report": "demo"})
    orch = PipelineOrchestrator(agents_dir=str(PROJECT / "agents"),
                                checkpoint_dir=str(sandbox / "ckpt"))
    orch.register_agents()

    seen: dict = {}
    orig = orch._finalize_plan_task

    def spy(task, plan):
        seen["ledger"] = DeliveryLedger().get(task.id)
        return orig(task, plan)

    monkeypatch.setattr(orch, "_finalize_plan_task", spy)
    plan = Scheduler().parse("demo")
    inp = sandbox / "in.md"
    inp.write_text("# 冒烟\n\n离线体验材料：60 秒完成一次交付。\n", encoding="utf-8")
    task = orch.run_plan(plan, input_file=str(inp), task_id="precommit01", wait=True)
    assert task.status.value == "done", task.error
    assert seen["ledger"] is not None, (
        "finalize 入口时交付账本还没有 done 行（done→download 404 竞态回归）")
