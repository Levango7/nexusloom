"""DocumentSpec v1 判据（能力面契约，2026-11-29 挂件定位批）。

判据只钉契约形状与校验语义，不碰现有 submit/generate/run_workflow 的运行时行为。
错误形状与 input_schema 同源：{field, reason}，field 是相对 spec 根的点点路径。
"""
from __future__ import annotations

import json

import pytest

from loom_core.capability import (
    CAPABILITY,
    CAPABILITY_VERSION,
    DocumentSpec,
    SpecValidationError,
    parse_spec,
    spec_hash,
)


def minimal(**over):
    spec = {"schema_version": 1, "type": "report", "topic": "季度交付综述"}
    spec.update(over)
    return spec


def err_fields(spec, **kw):
    with pytest.raises(SpecValidationError) as ei:
        parse_spec(spec, **kw)
    return [e["field"] for e in ei.value.errors]


# ─── 1. 合法形状 ──────────────────────────────────────────────


def test_minimal_spec_parses_with_documented_defaults():
    spec = parse_spec(minimal())
    assert isinstance(spec, DocumentSpec)
    assert spec.schema_version == 1
    assert spec.type == "report"
    assert spec.topic == "季度交付综述"
    assert spec.review == "auto"
    assert spec.constraints is not None and spec.constraints.formats == ("md",)
    assert spec.sources == ()
    assert spec.metadata == {}


def test_full_spec_roundtrips_all_blocks():
    raw = minimal(
        title="Q3 交付季报",
        audience={"role": "自动化工程师", "level": "expert", "language": "zh-CN", "tone": "formal"},
        constraints={
            "length": {"min": 800, "max": 2000, "unit": "words"},
            "must_cover": ["审批链", "产物追溯"],
            "must_avoid": ["内部实现细节"],
            "budget": {"currency": "CNY", "max": 2.0},
            "deadline_seconds": 600,
            "formats": ["md", "html"],
        },
        sources=[
            {"id": "s1", "kind": "text", "ref": "季度来源", "required": True},
            {"id": "s2", "kind": "url", "ref": "https://example.com/a.md"},
        ],
        review="human",
        output_name="q3-report.md",
        metadata={"tenant": "acme", "trace_id": "01J"},
    )
    spec = parse_spec(raw)
    assert spec.title == "Q3 交付季报"
    assert spec.audience is not None
    assert spec.audience.level == "expert"
    assert spec.audience.language == "zh-CN"
    assert spec.constraints is not None
    assert spec.constraints.length is not None
    assert spec.constraints.length.min == 800
    assert spec.constraints.must_cover == ("审批链", "产物追溯")
    assert spec.constraints.budget is not None
    assert spec.constraints.budget.currency == "CNY"
    assert spec.constraints.deadline_seconds == 600
    assert spec.review == "human"
    assert [s.id for s in spec.sources] == ["s1", "s2"]
    assert spec.sources[0].required is True
    assert spec.metadata["tenant"] == "acme"


# ─── 2. 顶层与基础字段 ─────────────────────────────────────────


@pytest.mark.parametrize("bad", [None, [], "x", 42])
def test_non_object_spec_rejected(bad):
    with pytest.raises(SpecValidationError):
        parse_spec(bad)


@pytest.mark.parametrize("bad", [None, 0, 5, "1", True])
def test_schema_version_must_be_one_to_four(bad):
    spec = minimal()
    if bad is None:
        spec.pop("schema_version")
    else:
        spec["schema_version"] = bad
    assert "schema_version" in err_fields(spec)


@pytest.mark.parametrize("good", [1, 2, 3, 4])
def test_schema_version_accepts_one_to_four(good):
    assert parse_spec(minimal(schema_version=good)).schema_version == good


def test_unknown_top_level_field_rejected():
    assert err_fields(minimal(tpoic="typo")) == ["tpoic"]


def test_type_must_be_closed_set_and_lowercase():
    assert "type" in err_fields(minimal(type="Report"))
    assert "type" in err_fields(minimal(type="weekly"))


@pytest.mark.parametrize("bad", ["", "   ", "x" * 501, 42])
def test_topic_must_be_1_to_500_nonblank(bad):
    assert "topic" in err_fields(minimal(topic=bad))


@pytest.mark.parametrize("bad", ["", "  ", "x" * 201, 1])
def test_title_when_given_must_be_1_to_200(bad):
    assert "title" in err_fields(minimal(title=bad))


# ─── 3. audience ─────────────────────────────────────────────


def test_audience_closed_sets_and_paths():
    assert "audience.level" in err_fields(minimal(audience={"level": "senior"}))
    assert "audience.tone" in err_fields(minimal(audience={"tone": "loud"}))
    assert "audience.language" in err_fields(minimal(audience={"language": "zh_CN"}))
    assert "audience.role" in err_fields(minimal(audience={"role": "x" * 101}))
    assert "audience.unknown" in err_fields(minimal(audience={"unknown": 1}))


# ─── 4. constraints ──────────────────────────────────────────


def test_length_bounds_and_unit():
    assert "constraints.length.min" in err_fields(minimal(constraints={"length": {"min": 0}}))
    assert "constraints.length" in err_fields(minimal(constraints={"length": {"min": 900, "max": 800}}))
    assert "constraints.length.unit" in err_fields(minimal(constraints={"length": {"min": 1, "unit": "pages"}}))
    assert "constraints.length.max" in err_fields(minimal(constraints={"length": {"max": True}}))


def test_must_cover_and_must_avoid_overlap_rejected():
    assert "constraints.must_avoid" in err_fields(minimal(constraints={"must_cover": ["审批链"], "must_avoid": ["审批链"]}))


def test_must_cover_list_bounds():
    assert "constraints.must_cover" in err_fields(minimal(constraints={"must_cover": []}))
    assert "constraints.must_cover[0]" in err_fields(minimal(constraints={"must_cover": ["", "x"]}))
    assert "constraints.must_cover[0]" in err_fields(minimal(constraints={"must_cover": ["x" * 201]}))
    assert "constraints.must_cover" in err_fields(minimal(constraints={"must_cover": [f"p{i}" for i in range(51)]}))


def test_budget_currency_and_positive_max():
    assert "constraints.budget.currency" in err_fields(minimal(constraints={"budget": {"currency": "cny", "max": 1}}))
    assert "constraints.budget.max" in err_fields(minimal(constraints={"budget": {"currency": "CNY", "max": 0}}))


def test_deadline_seconds_bounds():
    assert "constraints.deadline_seconds" in err_fields(minimal(constraints={"deadline_seconds": 0}))
    assert "constraints.deadline_seconds" in err_fields(minimal(constraints={"deadline_seconds": 86401}))


def test_formats_unsupported_are_fail_closed():
    assert "constraints.formats[0]" in err_fields(
        minimal(constraints={"formats": ["docx"]}), available_formats=["md", "html"])


def test_formats_duplicates_and_empty_rejected():
    empty = err_fields(minimal(constraints={"formats": []}))
    dup = err_fields(minimal(constraints={"formats": ["md", "md"]}))
    assert any(f == "constraints.formats" or f.startswith("constraints.formats[") for f in empty)
    assert any(f == "constraints.formats" or f.startswith("constraints.formats[") for f in dup)


# ─── 5. sources ──────────────────────────────────────────────


def test_unknown_source_kind_rejected():
    assert "sources[0].kind" in err_fields(minimal(sources=[{"kind": "ftp", "ref": "x"}]))


def test_url_source_must_be_http_or_https():
    assert "sources[0].ref" in err_fields(minimal(sources=[{"kind": "url", "ref": "file:///etc/passwd"}]))
    assert "sources[0].ref" in err_fields(minimal(sources=[{"kind": "url", "ref": "example.com"}]))
    ok = parse_spec(minimal(sources=[{"kind": "url", "ref": "https://example.com/a"}]))
    assert ok.sources[0].kind == "url"


def test_text_source_inline_and_bounds():
    ok = parse_spec(minimal(sources=[{"kind": "text", "ref": "内联材料"}]))
    assert ok.sources[0].ref == "内联材料"
    assert "sources[0].ref" in err_fields(minimal(sources=[{"kind": "text", "ref": "  "}]))
    assert "sources[0].ref" in err_fields(minimal(sources=[{"kind": "text", "ref": "x" * 100001}]))


def test_file_source_fail_closed_without_roots():
    assert "sources[0].ref" in err_fields(minimal(sources=[{"kind": "file", "ref": "a.md"}]))


def test_file_source_containment_with_roots(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "a.md").write_text("x", encoding="utf-8")
    ok = parse_spec(minimal(sources=[{"kind": "file", "ref": "a.md"}]), allowed_source_roots=[root])
    assert ok.sources[0].ref == "a.md"
    for bad in ["../a.md", str(tmp_path / "outside.md"), "a.md/../../x", "C:/Windows/win.ini"]:
        assert "sources[0].ref" in err_fields(
            minimal(sources=[{"kind": "file", "ref": bad}]), allowed_source_roots=[root])


def test_source_ids_unique_and_pattern():
    assert "sources[0].id" in err_fields(minimal(sources=[{"id": "a b", "kind": "text", "ref": "x"}]))
    assert "sources[1].id" in err_fields(minimal(
        sources=[{"id": "s1", "kind": "text", "ref": "x"}, {"id": "s1", "kind": "text", "ref": "y"}]))


def test_sources_capped_at_twenty():
    many = [{"kind": "text", "ref": f"x{i}"} for i in range(21)]
    assert "sources" in err_fields(minimal(sources=many))


# ─── 6. review / output_name / metadata ───────────────────────


def test_review_closed_set():
    assert parse_spec(minimal(review="human")).review == "human"
    assert "review" in err_fields(minimal(review="required"))


def test_review_floor_env_can_force_human(monkeypatch):
    """运维下限：配置后 spec 写 auto 也被抬升成人审（策略不改变指纹）。"""
    monkeypatch.setenv("LOOM_CAPABILITY_REVIEW_FLOOR", "human")
    assert parse_spec(minimal()).review == "human"


@pytest.mark.parametrize("bad", ["../x.md", "a/b.md", "a\\b.md", ".", "..", "", "x" * 101])
def test_output_name_must_be_a_safe_flat_name(bad):
    assert "output_name" in err_fields(minimal(output_name=bad))


def test_metadata_bounds_and_string_values():
    assert "metadata.a" in err_fields(minimal(metadata={"a": 1}))
    assert "metadata" in err_fields(minimal(metadata={"k" * 65: "v"}))
    assert "metadata.k" in err_fields(minimal(metadata={"k": "v" * 501}))
    assert "metadata" in err_fields(minimal(metadata={f"k{i}": "v" for i in range(21)}))


# ─── 7. spec_hash ─────────────────────────────────────────────


def test_spec_hash_is_stable_and_key_order_insensitive():
    a = minimal(title="T", metadata={"tenant": "acme"})
    b = {"topic": "季度交付综述", "type": "report",
         "metadata": {"tenant": "acme"}, "title": "T", "schema_version": 1}
    h = spec_hash(a)
    assert h == spec_hash(b)
    assert h.startswith("sha256:")
    assert len(h) == len("sha256:") + 64


def test_spec_hash_ignores_none_values():
    assert spec_hash(minimal(title=None)) == spec_hash(minimal())


def test_spec_hash_differs_on_content_and_explicit_defaults():
    assert spec_hash(minimal()) != spec_hash(minimal(topic="另一篇"))
    assert spec_hash(minimal()) != spec_hash(minimal(review="auto"))


def test_spec_hash_rejects_invalid_spec():
    with pytest.raises(SpecValidationError):
        spec_hash(minimal(type="nope"))


def test_capability_identity():
    assert CAPABILITY == "document"
    assert CAPABILITY_VERSION == 4


# ─── 8. 修订血缘（v4） ──────────────────────────────────────

_PARENT = "sha256:" + "a" * 64


def test_v4_accepts_revision_of_and_superset_fields():
    spec = parse_spec(minimal(schema_version=4, revision_of=_PARENT,
                              feedback=["补成本拆解"],
                              constraints={"max_refinements": 2}))
    assert spec.revision_of == _PARENT
    assert spec.feedback == ("补成本拆解",)
    assert spec.constraints.max_refinements == 2


def test_revision_of_is_v4_only():
    for version in (1, 2, 3):
        assert "revision_of" in err_fields(
            minimal(schema_version=version, revision_of=_PARENT))


@pytest.mark.parametrize("bad", ["sha256:short", "md5:" + "a" * 32,
                                 "sha256:" + "g" * 64, 123])
def test_revision_of_must_be_parent_spec_hash(bad):
    assert "revision_of" in err_fields(minimal(schema_version=4, revision_of=bad))


def test_v4_refinements_still_bounded():
    assert parse_spec(minimal(schema_version=4, feedback=["a"],
                              constraints={"max_refinements": 3}))
    assert "constraints.max_refinements" in err_fields(
        minimal(schema_version=4, constraints={"max_refinements": 4}))


def test_revision_chain_hashes_differ():
    parent = spec_hash(minimal(schema_version=4))
    child = spec_hash(minimal(schema_version=4, revision_of=parent))
    assert child != parent
    assert parse_spec(minimal(schema_version=4,
                              revision_of=parent)).revision_of == parent


def test_error_dict_shape_matches_input_schema():
    with pytest.raises(SpecValidationError) as ei:
        parse_spec(minimal(type="nope"))
    d = ei.value.to_dict()
    assert d["code"] == "invalid_document_spec"
    assert d["fields"][0]["field"] == "type"
    assert isinstance(d["fields"][0]["reason"], str)
    assert json.loads(json.dumps(d)) == d
