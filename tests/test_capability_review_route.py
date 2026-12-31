"""review: human 路由判据（能力面）。

`review: human` 的契约是「生成后停在人审门」；引擎据此把基础流水线路由到
`<base>-review` 审批变体（默认 docgen → docgen-review）。此前该字段只进校验/
哈希、不参与路由，默认 docgen 提交 review: human 会直接 done（无审批门）。
"""
from __future__ import annotations

import contextlib
import time
from pathlib import Path

import pytest

import loom_core.capability_submit as cs

PROJECT = Path(__file__).resolve().parent.parent

GATE_YAML = """
name: gate_demo
agents:
  - name: tldr
    version: "0.1"
    dependencies: []
    config: {max_sentences: 2}
  - name: release_gate
    approval:
      message: "确认对外发布"
    dependencies: ["tldr"]
topology:
  levels: [["tldr"], ["release_gate"]]
  edges: [["tldr", "release_gate"]]
"""


def minimal(**over):
    spec = {"schema_version": 4, "type": "report", "topic": "季度交付综述"}
    spec.update(over)
    return spec


class StubTask:
    def __init__(self, task_id="t-review"):
        self.id = task_id


class StubOrch:
    def __init__(self, config=None):
        self.config = config if config is not None else {}
        self.plans = []

    def run_plan(self, plan, input_file="", task_id="", wait=False, owner=""):
        self.plans.append(plan)
        return StubTask(task_id=task_id or "t-review")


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


def test_human_review_routes_to_review_variant():
    orch = StubOrch()
    submit(orch, minimal(review="human"))
    assert orch.plans[0] == {"pipeline": "docgen-review"}


def test_auto_review_keeps_base_pipeline():
    orch = StubOrch()
    submit(orch, minimal(review="auto"))
    assert orch.plans[0] == {"pipeline": "docgen"}


def test_human_review_appends_suffix_to_configured_pipeline():
    orch = StubOrch({"capability": {"type_pipelines": {"report": "docgen-lean"}}})
    submit(orch, minimal(review="human"))
    assert orch.plans[0] == {"pipeline": "docgen-lean-review"}


def test_human_review_does_not_double_suffix():
    orch = StubOrch({"capability": {"type_pipelines": {"report": "docgen-review"}}})
    submit(orch, minimal(review="human"))
    assert orch.plans[0] == {"pipeline": "docgen-review"}


def test_review_floor_human_routes_to_review_variant():
    orch = StubOrch({"capability": {"review_floor": "human"}})
    submit(orch, minimal())
    assert orch.plans[0] == {"pipeline": "docgen-review"}


def test_kb_source_with_human_review_rejected():
    orch = StubOrch()
    with pytest.raises(ValueError, match="kb 源暂不支持"):
        submit(orch, minimal(review="human",
                             sources=[{"kind": "kb", "ref": "制度库"}]))


def test_missing_review_variant_is_clear_value_error():
    def parse_missing(name):
        if name == "docgen-review":
            raise FileNotFoundError("pipeline 未找到: docgen-review.yaml")
        return {"pipeline": name}

    orch = StubOrch()
    with pytest.raises(ValueError, match="审批变体流水线"):
        cs.submit_spec(orch, minimal(review="human"),
                       parse_plan=parse_missing, declaration_of=no_decl)


def test_auto_review_keeps_original_missing_pipeline_error():
    def parse_missing(name):
        raise FileNotFoundError("pipeline 未找到: docgen.yaml")

    orch = StubOrch()
    with pytest.raises(FileNotFoundError):
        cs.submit_spec(orch, minimal(), parse_plan=parse_missing,
                       declaration_of=no_decl)


def _gate_orch(tmp_path):
    from loom_core import PipelineOrchestrator

    orch = PipelineOrchestrator(agents_dir=str(PROJECT / "agents"),
                                checkpoint_dir=str(tmp_path / "ckpt"))
    orch.register_agents()
    return orch


def _gate_plan(tmp_path):
    from loom_core.scheduler import Scheduler

    f = tmp_path / "gate_demo.yaml"
    f.write_text(GATE_YAML, encoding="utf-8")
    sched = Scheduler(agents_dir=str(PROJECT / "agents"),
                      pipeline_dir=str(PROJECT / "pipelines"))
    return sched.parse_file(str(f), verify_lock=False)


def _wait_for(orch, job_id, pred, timeout=20.0):
    deadline = time.time() + timeout
    task = orch.get_task(job_id)
    while time.time() < deadline and not pred(task):
        time.sleep(0.1)
    return task


def test_human_review_reaches_gate_and_approve_releases(tmp_path):
    """review: human 经路由真跑到 approval 闸门；approve 后正常收尾 done。"""
    orch = _gate_orch(tmp_path)
    try:
        plan = _gate_plan(tmp_path)
        seen_names = []

        def parser(name):
            seen_names.append(name)
            return plan

        job_id = cs.submit_spec(orch, minimal(review="human"), wait=False,
                                parse_plan=parser, declaration_of=no_decl)
        assert seen_names == ["docgen-review"]
        task = _wait_for(orch, job_id,
                         lambda t: bool(t.awaiting_approval)
                         or t.status.value in ("done", "failed", "cancelled"))
        assert task.awaiting_approval, f"未到审批门（status={task.status.value}）"
        assert task.status.value == "paused"

        ok, err = orch.approve(job_id)
        assert ok and err == ""
        task = _wait_for(orch, job_id,
                         lambda t: t.status.value in ("done", "failed", "cancelled"))
        assert task.status.value == "done", task.error
    finally:
        with contextlib.suppress(Exception):
            orch.shutdown()


def test_human_review_reject_ends_cancelled(tmp_path):
    orch = _gate_orch(tmp_path)
    try:
        plan = _gate_plan(tmp_path)
        job_id = cs.submit_spec(orch, minimal(review="human"), wait=False,
                                parse_plan=lambda name: plan,
                                declaration_of=no_decl)
        task = _wait_for(orch, job_id, lambda t: bool(t.awaiting_approval))
        assert task.awaiting_approval
        ok, err = orch.reject(job_id, reason="内容不合规")
        assert ok and err == ""
        task = _wait_for(orch, job_id,
                         lambda t: t.status.value in ("done", "failed", "cancelled"))
        assert task.status.value == "cancelled"
    finally:
        with contextlib.suppress(Exception):
            orch.shutdown()
