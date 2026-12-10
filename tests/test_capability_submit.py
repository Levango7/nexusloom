"""能力面提交入口判据（submit_spec → job_id）。

v1 边界：只支持自由文本入口（pipeline 未声明 inputs）；声明了类型化输入的
pipeline 走适配层，本入口显式拒绝。路由表 TYPE_PIPELINES 可扩展，缺省用
orch.config 的 default_pipeline（再缺省 docgen）。
"""
from __future__ import annotations

from pathlib import Path

import pytest

import loom_core.capability_submit as cs
from loom_core.capability import SpecValidationError


def spec(**over):
    base = {"schema_version": 1, "type": "report", "topic": "季度交付综述"}
    base.update(over)
    return base


class StubTask:
    def __init__(self, task_id="t-1", pipeline="docgen"):
        self.id = task_id
        self.pipeline_name = pipeline


class StubOrch:
    def __init__(self):
        self.config = {"default_pipeline": "docgen"}
        self.calls = []

    def run_plan(self, plan, input_file="", task_id="", wait=False, owner=""):
        self.calls.append({
            "plan": plan,
            "task_id": task_id,
            "wait": wait,
            "owner": owner,
            "input_file": input_file,
            "text": Path(input_file).read_text(encoding="utf-8"),
        })
        return StubTask(task_id=task_id or "t-1")


def fake_parse(name):
    return {"pipeline": name}


def no_decl(plan):
    return {}


def test_spec_to_query_is_deterministic():
    q = cs.spec_to_query(spec())
    assert q.splitlines()[0] == "季度交付综述"
    assert "## 文档类型" in q and "report" in q

    q2 = cs.spec_to_query(spec(audience={"level": "expert"}))
    assert "## 受众" in q2
    assert "level=expert" in q2

    q3 = cs.spec_to_query(spec(constraints={"must_cover": ["审批链"]},
                              sources=[{"kind": "text", "ref": "材料", "required": True}]))
    assert "## 必含要点" in q3 and "- 审批链" in q3
    assert "## 数据源" in q3 and "- text: 材料" in q3


def test_submit_rejects_invalid_spec():
    with pytest.raises(SpecValidationError):
        cs.submit_spec(StubOrch(), spec(type="nope"))


def test_submit_uses_default_pipeline_and_query():
    orch = StubOrch()
    task_id = cs.submit_spec(orch, spec(), parse_plan=fake_parse, declaration_of=no_decl)
    assert task_id == orch.calls[0]["task_id"]
    assert orch.calls[0]["plan"] == {"pipeline": "docgen"}
    assert orch.calls[0]["text"].startswith("季度交付综述")
    assert orch.calls[0]["wait"] is False


def test_type_route_table(monkeypatch):
    monkeypatch.setattr(cs, "TYPE_PIPELINES", {"minutes": "minutes_pipeline"})
    orch = StubOrch()
    cs.submit_spec(orch, spec(type="minutes"), parse_plan=fake_parse, declaration_of=no_decl)
    assert orch.calls[0]["plan"] == {"pipeline": "minutes_pipeline"}


def test_declared_inputs_rejected():
    with pytest.raises(ValueError) as ei:
        cs.submit_spec(StubOrch(), spec(), parse_plan=fake_parse,
                       declaration_of=lambda plan: {"type": "object"})
    assert "类型化输入" in str(ei.value)


def test_owner_and_wait_passthrough():
    orch = StubOrch()
    cs.submit_spec(orch, spec(), owner="alice", wait=True,
                   parse_plan=fake_parse, declaration_of=no_decl)
    assert orch.calls[0]["owner"] == "alice"
    assert orch.calls[0]["wait"] is True


def test_temp_file_removed_after_wait():
    orch = StubOrch()
    cs.submit_spec(orch, spec(), wait=True, parse_plan=fake_parse, declaration_of=no_decl)
    assert not Path(orch.calls[0]["input_file"]).exists()


def test_temp_file_kept_without_wait():
    orch = StubOrch()
    cs.submit_spec(orch, spec(), wait=False, parse_plan=fake_parse, declaration_of=no_decl)
    target = Path(orch.calls[0]["input_file"])
    assert target.exists()
    target.unlink()


class _FakeStatus:
    value = "done"


class _FakeTask:
    def __init__(self, task_id, content):
        self.id = task_id
        self.status = _FakeStatus()
        self.output_content = content
        self.output_path = f"out/{task_id}.md"
        self.awaiting_approval = None


class _RefineOrch:
    """按队列返回任务，模拟自动精修的多轮运行。"""

    def __init__(self, queue):
        self.config = {"default_pipeline": "docgen"}
        self.queue = list(queue)
        self.calls = []

    def run_plan(self, plan, input_file="", task_id="", wait=False, owner=""):
        self.calls.append({
            "task_id": task_id, "wait": wait, "owner": owner,
            "input_file": input_file,
            "text": Path(input_file).read_text(encoding="utf-8"),
        })
        return self.queue.pop(0)


def test_auto_refinement_loop_improves_and_returns_best(tmp_path, monkeypatch):
    monkeypatch.setenv("LOOM_STATE_DIR", str(tmp_path / "state"))
    # 首轮缺 must_cover → fail；第二轮补上 → pass
    orch = _RefineOrch([
        _FakeTask("round-0", "只有正文"),
        _FakeTask("round-1", "包含成本拆解的正文"),
    ])
    job_id = cs.submit_spec(
        orch,
        spec(schema_version=3,
             constraints={"must_cover": ["成本"],
                          "max_refinements": 1}),
        wait=True, parse_plan=fake_parse, declaration_of=no_decl)
    assert job_id == "round-1"
    assert len(orch.calls) == 2
    # 第二轮输入带 feedback（首轮失败项）
    assert "LOOM_SPEC_JSON" in orch.calls[1]["text"]
    import json

    payload = json.loads(
        [ln for ln in orch.calls[1]["text"].split("\n")
         if ln.startswith(cs.SPEC_JSON_MARKER)][0][len(cs.SPEC_JSON_MARKER):])
    assert payload["feedback"], "第二轮应带精修反馈"
    # refinements 侧文件落盘
    from loom_core.state_paths import state_root

    ref_path = state_root() / "capability" / "round-1.refinements.json"
    rounds = json.loads(ref_path.read_text(encoding="utf-8"))
    assert [r["round"] for r in rounds] == [0, 1]
    assert rounds[0]["verdict"] == "pass_with_warnings"
    assert rounds[1]["verdict"] == "pass"


def test_no_auto_refinement_when_max_refinements_zero():
    orch = _RefineOrch([_FakeTask("round-0", "正文")])
    job_id = cs.submit_spec(
        orch, spec(schema_version=3,
                   constraints={"must_cover": ["成本"],
                                "max_refinements": 0}),
        wait=True, parse_plan=fake_parse, declaration_of=no_decl)
    assert job_id == "round-0"
    assert len(orch.calls) == 1


def test_auto_refinement_stops_at_pass():
    # 首轮即 pass，不再触发第二轮
    orch = _RefineOrch([_FakeTask("round-0", "包含成本拆解的正文")])
    job_id = cs.submit_spec(
        orch, spec(schema_version=3,
                   constraints={"must_cover": ["成本"],
                                "max_refinements": 2}),
        wait=True, parse_plan=fake_parse, declaration_of=no_decl)
    assert job_id == "round-0"
    assert len(orch.calls) == 1
