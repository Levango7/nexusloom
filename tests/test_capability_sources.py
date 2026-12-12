"""源物化与语义接地判据（2026-12-13 P1：可追溯 + 可验收最小闭环）。

钉五件事：
1. file/text 源在提交时物化并进入生成输入，报告带 sha256/bytes；
2. url/kb 记 delegated，不进入 sources_used（引擎不猜）；
3. required 的 file/text 不可用 ⇒ 整体拒绝（SpecValidationError）；
4. 语义接地：要点接地（must_cover 命中源文本）与数字接地（正文数字能在源中检出）；
5. 报告不落原文（只存摘要/数字集合），且 result 端点读回后 sources_used 非空。
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

import loom_core.capability_submit as cs
from loom_core.capability import SpecValidationError
from loom_core.capability_result import project_result
from loom_core.capability_sources import (
    PER_SOURCE_MAX_CHARS,
    load_source_report,
    materialize_sources,
    numbers_in,
    source_report_path,
)


@pytest.fixture(autouse=True)
def state_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("LOOM_STATE_DIR", str(tmp_path / "state"))
    return tmp_path / "state"


def spec(**over):
    base = {"schema_version": 1, "type": "report", "topic": "季度交付综述"}
    base.update(over)
    return base


class StubTask:
    def __init__(self, task_id="t-src"):
        self.id = task_id


class StubOrch:
    def __init__(self):
        self.config = {"default_pipeline": "docgen"}
        self.calls = []

    def run_plan(self, plan, input_file="", task_id="", wait=False, owner=""):
        self.calls.append({
            "text": Path(input_file).read_text(encoding="utf-8"),
            "task_id": task_id,
            "wait": wait,
            "owner": owner,
        })
        return StubTask(task_id=task_id or "t-src")


def fake_parse(name):
    return {"pipeline": name}


def no_decl(plan):
    return {}


def submit(orch, raw, **kw):
    return cs.submit_spec(orch, raw, parse_plan=fake_parse,
                          declaration_of=no_decl, **kw)


# ─── 物化与归因 ─────────────────────────────

def test_file_source_materialized_and_embedded(tmp_path, state_dir):
    root = tmp_path / "srcroot"
    root.mkdir()
    content = "本季度交付 12 项，覆盖率 98.5%。"
    (root / "data.md").write_text(content, encoding="utf-8")

    orch = StubOrch()
    job = submit(orch, spec(sources=[{"kind": "file", "ref": "data.md"}]),
                 allowed_source_roots=[root])

    text = orch.calls[0]["text"]
    assert "local_path" in text and "data.md" in text
    # 文件内容由 writer 按 local_path 读取，不在输入文档里重复一份。
    assert content not in text

    report = load_source_report(job)
    assert report is not None
    row = report["sources"][0]
    assert row["status"] == "used"
    assert row["bytes"] == len(content.encode("utf-8"))
    assert row["sha256"] == hashlib.sha256(content.encode("utf-8")).hexdigest()


def test_text_source_becomes_sources_used(state_dir):
    raw = spec(sources=[{"kind": "text", "ref": "内联材料：成本 3500 元"}])
    orch = StubOrch()
    job = submit(orch, raw)
    # 计 划：列表仍列 ref，全文随 LOOM_SPEC_JSON 进输入（writer 按规格接地）。
    text = orch.calls[0]["text"]
    assert "- text: 内联材料：成本 3500 元" in text
    assert "LOOM_SPEC_JSON" in text
    report = load_source_report(job)

    result = project_result(raw, {"id": job, "status": "done",
                                  "output_content": "成本 3500 元。"},
                            source_report=report)
    assert result.status == "done"
    assert [row.kind for row in result.sources_used] == ["text"]
    assert result.sources_used[0].bytes == len("内联材料：成本 3500 元".encode())
    numeric = next(c for c in result.checks if c.name == "numeric_grounding")
    assert numeric.kind == "semantic"
    assert numeric.result == "pass"


def test_url_and_kb_delegated_not_attributed(state_dir):
    """url/kb 不物化：报告记 delegated；sources_used 只保留声明行。

    段级归因（哪节来自哪条 kb）由 writer 的 section_attributions 承担。
    """
    sources = [{"kind": "url", "ref": "https://example.com/a"},
               {"kind": "kb", "ref": "交付制度"}]
    raw = spec(sources=sources)
    orch = StubOrch()
    job = submit(orch, raw)
    report = load_source_report(job)
    assert [row["status"] for row in report["sources"]] == ["delegated", "delegated"]
    assert "local_path" not in orch.calls[0]["text"]
    assert "交付制度" in orch.calls[0]["text"]  # kb 查询行走检索

    result = project_result(raw, {"id": job, "status": "done",
                                  "output_content": "随便一段正文"},
                            source_report=report)
    assert [row.kind for row in result.sources_used] == ["url", "kb"]
    assert not any(c.name == "numeric_grounding" for c in result.checks)


def test_required_file_missing_rejected(tmp_path, state_dir):
    root = tmp_path / "srcroot"
    root.mkdir()
    orch = StubOrch()
    with pytest.raises(SpecValidationError) as ei:
        submit(orch, spec(sources=[{"kind": "file", "ref": "nope.md",
                                    "required": True}]),
               allowed_source_roots=[root])
    assert ei.value.errors[0]["field"] == "sources[0]"
    assert not orch.calls  # 未进引擎


def test_optional_missing_file_skipped(tmp_path, state_dir):
    root = tmp_path / "srcroot"
    root.mkdir()
    raw = spec(sources=[{"kind": "file", "ref": "nope.md"}])
    orch = StubOrch()
    job = submit(orch, raw, allowed_source_roots=[root])
    assert "local_path" not in orch.calls[0]["text"]
    report = load_source_report(job)
    assert report["sources"][0]["status"] == "unavailable"
    result = project_result(raw, {"id": job, "status": "done",
                                  "output_content": "正文"},
                            source_report=report,
                            allowed_source_roots=[root])
    assert result.sources_used == ()


def test_source_roots_env(tmp_path, state_dir, monkeypatch):
    root = tmp_path / "root"
    root.mkdir()
    (root / "a.md").write_text("环境根目录里的材料", encoding="utf-8")
    monkeypatch.setenv("LOOM_CAPABILITY_SOURCE_ROOTS", str(root))
    raw = spec(sources=[{"kind": "file", "ref": "a.md"}])
    orch = StubOrch()
    job = submit(orch, raw)
    text = orch.calls[0]["text"]
    assert "local_path" in text and "a.md" in text
    assert load_source_report(job)["sources"][0]["status"] == "used"


def test_text_source_truncation_marker(state_dir):
    big = "x" * (PER_SOURCE_MAX_CHARS + 10)
    raw = spec(sources=[{"kind": "text", "ref": big}])
    orch = StubOrch()
    job = submit(orch, raw)
    report = load_source_report(job)
    assert report["sources"][0]["truncated"] is True


def test_report_does_not_persist_source_text(tmp_path, state_dir):
    root = tmp_path / "root"
    root.mkdir()
    secret = "机密材料：合同金额 123456 元"
    (root / "secret.md").write_text(secret, encoding="utf-8")
    raw = spec(sources=[{"kind": "file", "ref": "secret.md"}])
    orch = StubOrch()
    job = submit(orch, raw, allowed_source_roots=[root])
    raw_json = source_report_path(job).read_text(encoding="utf-8")
    assert "机密材料" not in raw_json
    data = json.loads(raw_json)
    assert data["schema_version"] == 1


# ─── 语义接地 ─────────────────────────────

def test_numbers_in_normalizes():
    assert numbers_in("1,234.50 元；2026-12-13；版本 3.50；7 项") == (
        "1234.5", "2026", "12", "13", "3.5")


def test_requirement_grounding_warn_and_pass(state_dir):
    src = "本文覆盖合规审计与成本控制。"
    raw = spec(constraints={"must_cover": ["合规审计", "不存在的要点"]},
               sources=[{"kind": "text", "ref": src}])
    orch = StubOrch()
    job = submit(orch, raw)
    report = load_source_report(job)

    task = {"id": job, "status": "done",
            "output_content": "合规审计与不存在的要点。"}
    result = project_result(raw, task, source_report=report)
    check = next(c for c in result.checks if c.name == "requirement_grounding")
    assert check.kind == "semantic"
    assert check.result == "warn"
    assert "不存在的要点" in (check.detail or "")

    raw_ok = spec(constraints={"must_cover": ["合规审计"]},
                  sources=[{"kind": "text", "ref": src}])
    job_ok = submit(StubOrch(), raw_ok)
    report_ok = load_source_report(job_ok)
    result_ok = project_result(raw_ok, {"id": job_ok, "status": "done",
                                        "output_content": "合规审计"},
                               source_report=report_ok)
    check_ok = next(c for c in result_ok.checks if c.name == "requirement_grounding")
    assert check_ok.result == "pass"


def test_numeric_grounding_warn_on_hallucinated_number(state_dir):
    raw = spec(sources=[{"kind": "text", "ref": "成本 3500 元"}])
    orch = StubOrch()
    job = submit(orch, raw)
    report = load_source_report(job)
    result = project_result(raw, {"id": job, "status": "done",
                                  "output_content": "成本 7800 元。"},
                            source_report=report)
    check = next(c for c in result.checks if c.name == "numeric_grounding")
    assert check.result == "warn"
    assert "7800" in (check.detail or "")
    assert result.verdict == "pass_with_warnings"


def test_missing_report_adds_uncertainty(state_dir):
    raw = spec(sources=[{"kind": "text", "ref": "材料"}])
    result = project_result(raw, {"id": "t-x", "status": "done",
                                  "output_content": "正文"})
    assert any(u.kind == "missing_source" for u in result.uncertainties)
    # 无报告时退回声明行（v1 路由口径），不冒充内容级归因。
    assert [row.kind for row in result.sources_used] == ["text"]


def test_materialize_direct_keeps_report_shape(state_dir):
    from loom_core.capability import parse_spec

    parsed = parse_spec(spec(sources=[{"kind": "text", "ref": "材料 2026 年"}]))
    report = materialize_sources(parsed)
    assert report.sources[0].status == "used"
    assert "2026" in report.sources[0].numbers
