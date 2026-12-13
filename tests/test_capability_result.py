"""DocumentResult 投影判据（能力契约第二批）。

只投影「确定可得」的字段：正文检查（确定性）、交付物清单、状态映射、指纹。
源归因（2026-12-08）：能力面把 text/file/url 源路由进流水线，
投影据 spec 列出这些源；kb 源尚未接入生成路径，不列入。
显式注入 sources_used 仍优先。
"""
from __future__ import annotations

import pytest

from loom_core.capability import SpecValidationError, spec_hash
from loom_core.capability_result import DocumentResult, project_result


def spec(**over):
    base = {"schema_version": 1, "type": "report", "topic": "季度交付综述"}
    base.update(over)
    return base


def task(**over):
    base = {
        "id": "t-1",
        "status": "done",
        "pipeline": "docgen",
        "output_content": "# 摘要\n\n正文内容在这里。",
        "output_path": "output/t-1.md",
        "error": None,
        "awaiting_approval": None,
        "artifacts": [{"kind": "deliverable", "path": "output/t-1.md", "bytes": 123}],
    }
    base.update(over)
    return base


def test_done_within_constraints_passes():
    res = project_result(spec(), task())
    assert isinstance(res, DocumentResult)
    assert res.job_id == "t-1"
    assert res.status == "done"
    assert res.verdict == "pass"
    assert res.spec_hash == spec_hash(spec())
    assert res.artifacts[0].path == "output/t-1.md"
    assert res.artifacts[0].bytes == 123
    assert res.artifacts[0].mime == "text/markdown"


def test_result_carries_revision_of():
    parent = spec_hash(spec(schema_version=4))
    res = project_result(spec(schema_version=4, revision_of=parent), task())
    assert res.revision_of == parent
    assert res.spec_hash != parent
    assert res.capability["version"] == 4


def test_must_cover_missing_is_warn():
    res = project_result(spec(constraints={"must_cover": ["审批链"]}), task())
    assert res.status == "done"
    assert res.verdict == "pass_with_warnings"
    assert any(c.name == "must_cover" and c.result == "fail" for c in res.checks)


def test_must_avoid_hit_is_fail():
    res = project_result(spec(constraints={"must_avoid": ["正文"]}), task())
    assert res.verdict == "fail"


def test_length_bounds():
    too_long = spec(constraints={"length": {"max": 5, "unit": "chars"}})
    assert project_result(too_long, task()).verdict == "fail"
    too_short = spec(constraints={"length": {"min": 500, "unit": "chars"}})
    assert project_result(too_short, task()).verdict == "pass_with_warnings"


def test_awaiting_approval_maps_to_approval_required():
    res = project_result(spec(), task(status="paused", awaiting_approval={"node": "sign"}))
    assert res.status == "approval_required"


def test_failed_carries_error_reason_code():
    res = project_result(spec(), task(status="failed", error="boom"))
    assert res.status == "failed"
    assert res.errors[0].reason_code == "engine_failure"
    assert res.errors[0].recoverable is True


def test_non_terminal_rejected():
    with pytest.raises(ValueError):
        project_result(spec(), task(status="running"))


def test_missing_content_warns_and_flags_uncertainty():
    res = project_result(spec(constraints={"must_cover": ["审批链"]}), task(output_content=""))
    assert res.verdict == "pass_with_warnings"
    assert any(u.kind == "low_confidence" for u in res.uncertainties)


def test_deadline_exceeded_is_fail():
    res = project_result(spec(constraints={"deadline_seconds": 60}), task(),
                         delivery={"duration_sec": 120, "output_sha256": "a" * 64})
    assert res.verdict == "fail"
    assert any(c.name == "deadline" and c.result == "fail" for c in res.checks)


def test_sources_used_routes_all_source_kinds(tmp_path):
    root = tmp_path
    (root / "a.md").write_text("资料", encoding="utf-8")
    res = project_result(spec(sources=[
        {"kind": "text", "ref": "材料"},
        {"kind": "file", "ref": "a.md", "id": "f1"},
        {"kind": "url", "ref": "https://example.com/x", "id": "u1"},
        {"kind": "kb", "ref": "知识库查询", "id": "k1"},
    ]), task(), allowed_source_roots=[root])
    kinds = {row.kind for row in res.sources_used}
    assert kinds == {"text", "file", "url", "kb"}
    ids = {row.source_id for row in res.sources_used}
    assert "f1" in ids and "u1" in ids and "k1" in ids


def test_sources_used_explicit_injection_wins():
    res = project_result(spec(sources=[{"kind": "text", "ref": "材料"}]), task(),
                          sources_used=[{"source_id": "s1", "kind": "text", "ref": "材料"}])
    assert res.sources_used[0].source_id == "s1"


def test_artifacts_fall_back_to_output_path():
    res = project_result(spec(), task(artifacts=[]))
    assert res.artifacts[0].path == "output/t-1.md"


def test_sections_unit_counts_markdown_headings():
    res = project_result(spec(constraints={"length": {"min": 3, "unit": "sections"}}),
                         task(output_content="# 一\n## 二\n正文"))
    assert res.verdict == "pass_with_warnings"


def test_section_attributions_projected_from_writer_result():
    res = project_result(spec(), task(result={
        "writer": {
            "status": "ok",
            "section_attributions": [
                {"section": "概念原理", "sources": ["s1"], "attributed": True},
                {"section": "总结", "sources": [], "attributed": False},
            ],
        }
    }))
    assert len(res.section_attributions) == 2
    assert res.section_attributions[0].section == "概念原理"
    assert res.section_attributions[0].sources == ("s1",)
    assert res.section_attributions[0].attributed is True
    assert res.section_attributions[1].attributed is False


def test_section_attributions_empty_when_absent():
    res = project_result(spec(), task())
    assert res.section_attributions == ()


def test_invalid_spec_rejected():
    with pytest.raises(SpecValidationError):
        project_result(spec(type="nope"), task())
