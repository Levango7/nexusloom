"""能力面提交入口（submit_spec → job_id）。

把 DocumentSpec 提交给引擎的一次运行，返回 job_id。v1 边界：
- 只支持自由文本入口（pipeline 未声明类型化 inputs）；声明了的 pipeline 显式拒绝，
  适配层不在本模块做。
- pipeline 路由：TYPE_PIPELINES 表优先，缺省用 orch.config 的 default_pipeline，
  再缺省 docgen。调用方不直接选 pipeline。
- wait=False 时临时输入文件留给引擎/系统 tmp 清理；wait=True 返回后即删。
"""
from __future__ import annotations

import contextlib
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from .capability import DocumentSpec, parse_spec
from .ids import new_task_id
from .input_schema import declaration as _declaration

#: 文档类型 → pipeline 路由表（空 = 全走默认；按需追加）
TYPE_PIPELINES: dict[str, str] = {}


def _route_pipeline(spec: DocumentSpec, orch: Any) -> str:
    routed = TYPE_PIPELINES.get(spec.type)
    if routed:
        return routed
    default = ""
    config = getattr(orch, "config", None)
    if config is not None:
        getter = getattr(config, "get", None)
        if callable(getter):
            raw_default = getter("default_pipeline", "")
            default = raw_default if isinstance(raw_default, str) else ""
    return str(default or "docgen")


def _scheduler_parse(name: str) -> Any:
    from .scheduler import Scheduler

    return Scheduler().parse(name)


def _render_spec(spec: DocumentSpec) -> str:
    """把规格渲染成自由文本输入文档（确定性、逐字节可测）。"""
    lines: list[str] = []
    if spec.title:
        lines += [spec.title, ""]
    lines += [spec.topic, "", "## 文档类型", spec.type]

    audience = spec.audience
    if audience:
        bits = [
            f"{key}={value}"
            for key, value in (
                ("role", audience.role),
                ("level", audience.level),
                ("language", audience.language),
                ("tone", audience.tone),
            )
            if value
        ]
        if bits:
            lines += ["", "## 受众", "; ".join(bits)]

    constraints = spec.constraints
    if constraints:
        length = constraints.length
        if length:
            upper = length.max if length.max is not None else "无上限"
            lines += ["", "## 长度", f"{length.min or 0}..{upper} {length.unit}"]
        if constraints.must_cover:
            lines += ["", "## 必含要点"]
            lines += [f"- {item}" for item in constraints.must_cover]
        if constraints.must_avoid:
            lines += ["", "## 禁含内容"]
            lines += [f"- {item}" for item in constraints.must_avoid]
        if constraints.formats:
            lines += ["", "## 输出格式", ", ".join(constraints.formats)]

    if spec.sources:
        lines += ["", "## 数据源"]
        for source in spec.sources:
            suffix = "（必需）" if source.required else ""
            lines.append(f"- {source.kind}: {source.ref}{suffix}")

    return "\n".join(lines) + "\n"


def spec_to_query(raw_spec: Any, *, available_formats: Sequence[str] | None = None) -> str:
    """校验并把规格渲染成自由文本输入（提交用同一渲染，便于单测）。"""
    return _render_spec(parse_spec(raw_spec, available_formats=available_formats))


def submit_spec(
    orch: Any,
    raw_spec: Any,
    *,
    owner: str = "",
    wait: bool = False,
    available_formats: Sequence[str] | None = None,
    parse_plan: Callable[[str], Any] | None = None,
    declaration_of: Callable[[Any], dict[str, Any]] | None = None,
) -> str:
    """提交一份文档规格，返回 job_id。

    `parse_plan` / `declaration_of` 是测试与装配层的注入点；生产默认走
    Scheduler().parse 与 input_schema.declaration。
    """
    spec = parse_spec(raw_spec, available_formats=available_formats)
    pipeline = _route_pipeline(spec, orch)
    parser = parse_plan or _scheduler_parse
    plan = parser(pipeline)
    declared = (declaration_of or _declaration)(plan)
    if declared:
        raise ValueError(
            f"pipeline {pipeline!r} 声明了类型化输入：能力面 v1 只支持自由文本入口（需适配层）")

    task_id = new_task_id()
    input_file = Path(tempfile.gettempdir()) / f"task_{task_id}.md"
    input_file.write_text(_render_spec(spec), encoding="utf-8")
    try:
        task = orch.run_plan(plan, input_file=str(input_file), task_id=task_id,
                             wait=wait, owner=owner)
    except Exception:
        with contextlib.suppress(OSError):
            input_file.unlink()
        raise
    if wait:
        with contextlib.suppress(OSError):
            input_file.unlink()
    return str(getattr(task, "id", task_id))
