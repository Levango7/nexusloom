"""能力面装配（CapabilityConfig）判据（2026-12-14 P3 第二刀）。

钉四件事：
1. 源根优先级：显式参数 > orch.config > 环境变量；
2. 路由：orch.config 的 type_pipelines 覆盖全局 TYPE_PIPELINES；缺省 pipeline
   仍兼容旧顶层 config["default_pipeline"]；
3. 审阅下限：config 的 review_floor 优先，缺省回退环境变量；
4. 可用格式：config 注入后按 fail-closed 校验（未声明格式整体拒绝）。
"""
from __future__ import annotations

import pytest

import loom_core.capability_submit as cs
from loom_core.capability import SpecValidationError, parse_spec
from loom_core.capability_config import CapabilityConfig


def minimal(**over):
    spec = {"schema_version": 1, "type": "report", "topic": "季度交付综述"}
    spec.update(over)
    return spec


class StubTask:
    def __init__(self, task_id="t-cfg"):
        self.id = task_id


class StubOrch:
    def __init__(self, config=None):
        self.config = config if config is not None else {"default_pipeline": "docgen"}
        self.plans = []

    def run_plan(self, plan, input_file="", task_id="", wait=False, owner=""):
        self.plans.append(plan)
        return StubTask(task_id=task_id or "t-cfg")


def fake_parse(name):
    return {"pipeline": name}


def no_decl(plan):
    return {}


def submit(orch, raw, **kw):
    return cs.submit_spec(orch, raw, parse_plan=fake_parse,
                          declaration_of=no_decl, **kw)


@pytest.fixture(autouse=True)
def state_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("LOOM_STATE_DIR", str(tmp_path / "state"))
    return tmp_path / "state"


# ─── 源根优先级 ──────────────────────────────────────────

def test_config_roots_override_env(tmp_path, monkeypatch):
    monkeypatch.setenv("LOOM_CAPABILITY_SOURCE_ROOTS", str(tmp_path / "env"))
    orch = StubOrch({"capability": {"allowed_source_roots": [str(tmp_path / "cfg")]}})
    config = CapabilityConfig.from_orch(orch)
    assert config.allowed_source_roots == (tmp_path / "cfg",)


def test_env_roots_when_config_absent(tmp_path, monkeypatch):
    monkeypatch.setenv("LOOM_CAPABILITY_SOURCE_ROOTS", str(tmp_path / "env"))
    config = CapabilityConfig.from_orch(StubOrch({}))
    assert config.allowed_source_roots == (tmp_path / "env",)


def test_explicit_roots_override_config(tmp_path):
    orch = StubOrch({"capability": {"allowed_source_roots": [str(tmp_path / "cfg")]}})
    config = CapabilityConfig.from_orch(
        orch, explicit_roots=[str(tmp_path / "explicit")])
    assert config.allowed_source_roots == (tmp_path / "explicit",)


# ─── 路由 ────────────────────────────────────────────────

def test_config_type_pipelines_override_global(monkeypatch):
    monkeypatch.setattr(cs, "TYPE_PIPELINES", {"report": "global-demo"})
    orch = StubOrch({"capability": {"type_pipelines": {"report": "cfg-demo"}}})
    submit(orch, minimal())
    assert orch.plans[0] == {"pipeline": "cfg-demo"}


def test_global_type_pipelines_fallback(monkeypatch):
    monkeypatch.setattr(cs, "TYPE_PIPELINES", {"report": "global-demo"})
    orch = StubOrch({})
    submit(orch, minimal())
    assert orch.plans[0] == {"pipeline": "global-demo"}


def test_legacy_top_level_default_pipeline():
    orch = StubOrch({"default_pipeline": "legacy-demo"})
    config = CapabilityConfig.from_orch(orch, base_pipelines={})
    assert config.default_pipeline == "legacy-demo"
    submit(orch, minimal())
    assert orch.plans[0] == {"pipeline": "legacy-demo"}


# ─── 审阅下限 ────────────────────────────────────────────

def test_config_review_floor_human():
    orch = StubOrch({"capability": {"review_floor": "human"}})
    config = CapabilityConfig.from_orch(orch)
    assert config.review_floor == "human"
    assert parse_spec(minimal(), review_floor=config.review_floor).review == "human"


def test_review_floor_env_fallback(monkeypatch):
    monkeypatch.setenv("LOOM_CAPABILITY_REVIEW_FLOOR", "human")
    config = CapabilityConfig.from_orch(StubOrch({}))
    assert config.review_floor == "human"


# ─── 可用格式 ────────────────────────────────────────────

def test_config_available_formats_rejects_undeclared():
    orch = StubOrch({"capability": {"available_formats": ["md"]}})
    with pytest.raises(SpecValidationError) as ei:
        submit(orch, minimal(constraints={"formats": ["pdf"]}))
    assert any(e["field"].startswith("constraints.formats")
               for e in ei.value.errors)


def test_config_available_formats_allows_declared():
    orch = StubOrch({"capability": {"available_formats": ["md"]}})
    submit(orch, minimal(constraints={"formats": ["md"]}))
    assert orch.plans[0] == {"pipeline": "docgen"}
