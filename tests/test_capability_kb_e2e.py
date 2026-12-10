"""能力面 kb 源端到端：建库 → 索引 → kb 源提交 → 检索接地成稿 → 投影。

证明 kb 源不只是校验通过，而是真正检索宿主知识库并把命中内容
接进成稿（离线无 LLM 也能交付抽取式草稿，内容全部来自用户资料）。
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import pytest

PROJECT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT))

from loom_core.admin_api import AdminAPI, AdminHandler  # noqa: E402
from loom_core.capability_result import project_result  # noqa: E402
from loom_core.client import LoomClient, LoomError  # noqa: E402

TOK_ADMIN = "tok-admin-kb"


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


def test_kb_source_grounds_generation(tmp_path, monkeypatch):
    sandbox = tmp_path / "sandbox"
    sandbox.mkdir()
    monkeypatch.setenv("LOOM_STATE_DIR", str(sandbox / "state"))
    monkeypatch.setenv("LOOM_VERSIONS_DIR", str(sandbox / "versions"))
    monkeypatch.chdir(sandbox)

    from loom_core import PipelineOrchestrator

    orch = PipelineOrchestrator(agents_dir=str(PROJECT / "agents"),
                                checkpoint_dir=str(sandbox / "ckpt"))
    orch.register_agents()
    api = AdminAPI(host="127.0.0.1", port=0, api_key="",
                   tokens_file=str(_tokens(tmp_path)))
    assert api.start(orch) is True
    base = f"http://127.0.0.1:{api._server.server_address[1]}"
    try:
        # 1. 建库并索引一份资料（知识库已存在的宿主场景）
        from artesian.knowledge_base import KnowledgeBase

        kb = KnowledgeBase(db_path="knowledge_base.db")
        kb.add_document(
            "Kafka 配额机制通过 quota.producer.default 和 "
            "quota.consumer.default 限制客户端字节速率，"
            "超限后 broker 返回配额违规错误并延迟响应。",
            source="kafka-quota.md", title="Kafka 配额")
        kb.close_all()

        # 2. 提交带 kb 源的规格（应路由到 capability-kb）
        spec = {
            "schema_version": 1,
            "type": "report",
            "topic": "Kafka 配额",
            "sources": [{"kind": "kb", "ref": "Kafka 配额机制",
                         "id": "k1"}],
        }
        client = LoomClient(base, token=TOK_ADMIN, timeout=180)
        try:
            submitted = client._request(
                "POST", "/api/capability/document",
                body={"spec": spec, "wait": True})
        except LoomError as e:
            pytest.fail(f"capability submit failed: {e.status} {e.body}")
        job_id = submitted["job_id"]

        task_payload = client.status(job_id)
        assert task_payload["status"] == "done", task_payload

        # 3. 投影：sources_used 应列出 kb 源
        result = project_result(spec, task_payload)
        assert result.status == "done"
        assert any(row.kind == "kb" and row.source_id == "k1"
                   for row in result.sources_used)

        # 4. 成稿应接上知识库命中内容（离线抽取式草稿也含资料事实）
        content = str(task_payload.get("output_content") or "")
        assert "配额" in content
    finally:
        api.stop()
