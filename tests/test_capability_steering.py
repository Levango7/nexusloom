"""生成导向判据（能力面 B 批：把调用方意图接到生成层）。

覆盖：
- spec_to_query 在输入文档尾部写入 LOOM_SPEC_JSON 单行注释，
  携带完整规格（type→prompt_profile、受众、约束、源）。
- writer 解析该注释并据此选模板、注入生成指令、以调用方资料接地。
- fetcher 解析 url 源并入下载队列。
"""
from __future__ import annotations

import json

import pytest

from loom_core.capability import DOC_TYPES
from loom_core.capability_submit import (
    SPEC_JSON_MARKER,
    TYPE_PROMPT_PROFILES,
    parse_spec_json,
    spec_to_query,
)
from packs.docgen.agents.writer import WriterAgent


def _spec(**over):
    base = {
        "schema_version": 1,
        "type": "report",
        "topic": "季度交付综述",
        "audience": {"role": "自动化工程师", "level": "expert",
                     "language": "zh-CN", "tone": "formal"},
        "constraints": {
            "length": {"min": 100, "max": 5000, "unit": "chars"},
            "must_cover": ["成本", "风险"],
            "must_avoid": ["内部代号"],
        },
        "sources": [
            {"kind": "text", "ref": "一季度成本 120 万", "id": "s1"},
        ],
    }
    base.update(over)
    return base


def test_type_prompt_profiles_cover_all_types():
    assert set(TYPE_PROMPT_PROFILES) == set(DOC_TYPES)
    assert all(TYPE_PROMPT_PROFILES.values())


def test_spec_to_query_emits_loom_spec_json():
    doc = spec_to_query(_spec())
    marker_lines = [ln for ln in doc.split("\n")
                    if ln.startswith(SPEC_JSON_MARKER)]
    assert len(marker_lines) == 1
    payload = json.loads(marker_lines[0][len(SPEC_JSON_MARKER):])
    assert payload["type"] == "report"
    assert payload["prompt_profile"] == "generic-tech"
    assert payload["audience"]["level"] == "expert"
    assert payload["constraints"]["length"]["max"] == 5000
    assert payload["sources"][0]["content"] == "一季度成本 120 万"


def test_spec_json_does_not_pollute_queries():
    """LOOM_SPEC_JSON 行以 # 开头，引擎检索词提取应跳过它。"""
    doc = spec_to_query(_spec())
    # 直接复刻 dag_executor._extract_queries 的过滤逻辑做断言
    candidates = []
    for line in doc.split("\n"):
        q = line.strip()
        if not q or q.startswith("#"):
            continue
        if len(q) < 4:
            continue
        candidates.append(q)
    assert not any("LOOM_SPEC_JSON" in q for q in candidates)
    assert not any("prompt_profile" in q for q in candidates)


def test_parse_spec_json_roundtrip():
    doc = spec_to_query(_spec())
    parsed = parse_spec_json(doc)
    assert parsed["type"] == "report"
    assert parse_spec_json("") == {}
    assert parse_spec_json("# 其他注释\n正文") == {}
    assert parse_spec_json("# LOOM_SPEC_JSON: {bad json") == {}


def test_writer_build_spec_directives():
    directives = WriterAgent._build_spec_directives(_spec())
    assert "调用方规格" in directives
    assert "expert" in directives
    assert "formal" in directives
    assert "100..5000 chars" in directives
    assert "成本" in directives
    assert "内部代号" in directives
    assert WriterAgent._build_spec_directives({}) == ""


def test_writer_build_spec_articles():
    # 摄取形态（LOOM_SPEC_JSON 里的 sources）：text 带 content，
    # file 带 local_path；url/kb 不进 writer 素材。
    spec = {
        "sources": [
            {"kind": "text", "id": "s1", "content": "文本内容"},
            {"kind": "file", "id": "f1", "local_path": "/tmp/a.md"},
            {"kind": "url", "id": "u1", "ref": "https://example.com"},
            {"kind": "kb", "id": "k1", "ref": "查询"},
        ]
    }
    articles = WriterAgent._build_spec_articles(spec)
    assert [a["source"] for a in articles] == ["spec-text", "spec-file"]
    assert articles[0]["text"] == "文本内容"
    assert articles[1]["local_path"] == "/tmp/a.md"


def test_writer_read_input_spec(tmp_path):
    from loom_core.base_agent import AgentMeta

    w = WriterAgent(name="writer", meta=AgentMeta(name="writer", version="2.0"),
                    config={"quiet": True}, message_bus=None, registry=None)
    input_file = tmp_path / "task.md"
    input_file.write_text(spec_to_query(_spec()), encoding="utf-8")
    parsed = w._read_input_spec(str(input_file))
    assert parsed["type"] == "report"
    assert w._read_input_spec(str(tmp_path / "missing.md")) == {}


def test_writer_directives_include_feedback():
    directives = WriterAgent._build_spec_directives(
        _spec(feedback=["补充成本拆解", "删掉内部代号"]))
    assert "调用方反馈" in directives
    assert "上次裁决未通过" in directives
    assert "补充成本拆解" in directives
    assert "删掉内部代号" in directives


def test_spec_to_query_roundtrips_feedback_v2():
    doc = spec_to_query(_spec(schema_version=2,
                              feedback=["补成本拆解"]))
    marker = [ln for ln in doc.split("\n")
              if ln.startswith(SPEC_JSON_MARKER)]
    assert len(marker) == 1
    payload = json.loads(marker[0][len(SPEC_JSON_MARKER):])
    assert payload["schema_version"] == 2
    assert payload["feedback"] == ["补成本拆解"]


def test_feedback_rejected_under_v1():
    from loom_core.capability import SpecValidationError, parse_spec

    # v1 下 feedback 属未知字段，parse_spec 应拒绝
    with pytest.raises(SpecValidationError):
        parse_spec(_spec(schema_version=1, feedback=["补成本拆解"]))


def test_feedback_accepted_under_v2():
    from loom_core.capability import parse_spec

    spec = parse_spec(_spec(schema_version=2,
                            feedback=["补成本拆解", "加风险表"]))
    assert spec.feedback == ("补成本拆解", "加风险表")

