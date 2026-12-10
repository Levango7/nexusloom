"""能力面提交入口（submit_spec → job_id）。

把 DocumentSpec 提交给引擎的一次运行，返回 job_id。v1 边界：
- 只支持自由文本入口（pipeline 未声明类型化 inputs）；声明了的 pipeline 显式拒绝，
  适配层不在本模块做。
- pipeline 路由：TYPE_PIPELINES 表优先，缺省用 orch.config 的 default_pipeline，
  再缺省 docgen。调用方不直接选 pipeline。
- wait=False 时临时输入文件留给引擎/系统 tmp 清理；wait=True 返回后即删。

生成导向（2026-12-08）：渲染时在输入文档尾部追加一行
``# LOOM_SPEC_JSON: <json>`` 机器可读注释，携带完整规格（含 text/file 源的内联
内容/落盘路径），供 writer/fetcher 按调用方意图成稿。该行以 ``#`` 开头，
引擎的检索词提取（dag_executor._extract_queries）会跳过注释行，不污染查询。
"""
from __future__ import annotations

import contextlib
import json
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from .capability import DocumentSpec, _file_ref_ok, parse_spec
from .ids import new_task_id
from .input_schema import declaration as _declaration

#: 文档类型 → pipeline 路由表（空 = 全走默认；按需追加）
TYPE_PIPELINES: dict[str, str] = {}

#: 文档类型 → writer prompt profile（type 不直接选 pipeline，而是选模板）
TYPE_PROMPT_PROFILES: dict[str, str] = {
    "report": "generic-tech",
    "guide": "generic-tech",
    "summary": "delivery-brief",
    "minutes": "minutes",
    "proposal": "proposal",
    "letter": "letter",
    "other": "generic-tech",
}

#: 单条 text/file 源内联进 LOOM_SPEC_JSON 的内容上限（字符）
_MAX_INLINE_SOURCE_CHARS = 200_000

#: 输入文档尾部机器可读规格注释行的前缀
SPEC_JSON_MARKER = "# LOOM_SPEC_JSON: "


def parse_spec_json(text: str) -> dict:
    """从输入文档解析 LOOM_SPEC_JSON 注释行（无则返回 {}）。

    与 capability_submit._render_spec 写入的前缀配对；解析失败时
    静默返回 {}（不阻断生成）。writer / fetcher 共用此入口。
    """
    if not text:
        return {}
    for line in text.split("\n"):
        line = line.strip()
        if line.startswith(SPEC_JSON_MARKER):
            raw = line[len(SPEC_JSON_MARKER):].strip()
            if not raw:
                continue
            try:
                parsed = json.loads(raw)
            except Exception:
                return {}
            return parsed if isinstance(parsed, dict) else {}
    return {}


def _route_pipeline(spec: DocumentSpec, orch: Any) -> str:
    # kb 源优先：对宿主已建好的知识库发起查询，走检索接地流水线
    if any(source.kind == "kb" for source in spec.sources):
        return "capability-kb"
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


def _prompt_profile_for(spec: DocumentSpec) -> str:
    return TYPE_PROMPT_PROFILES.get(spec.type, "generic-tech")


def _scheduler_parse(name: str) -> Any:
    from .scheduler import Scheduler

    return Scheduler().parse(name)


def _allowed_source_roots(orch: Any) -> list[Path]:
    """从 orch.config 的 capability.allowed_source_roots 读运维面配置的源根。"""
    config = getattr(orch, "config", None)
    getter = getattr(config, "get", None)
    if not callable(getter):
        return []
    capability = getter("capability", {}) or {}
    if not isinstance(capability, dict):
        return []
    raw = capability.get("allowed_source_roots", []) or []
    roots: list[Path] = []
    for item in raw if isinstance(raw, (list, tuple)) else ():
        if isinstance(item, str) and item.strip():
            roots.append(Path(item.strip()))
    return roots


def _ingest_source(source: Any, roots: Sequence[Path]) -> dict[str, Any]:
    """把一条 Source 转成 LOOM_SPEC_JSON 里的可摄取描述。

    text 源内联内容；file 源解析为 allowed_source_roots 内的绝对路径；
    url/kb 源只带 ref（由 fetcher / 知识库路径消费）。
    """
    out: dict[str, Any] = {
        "id": source.id,
        "kind": source.kind,
        "ref": source.ref,
        "required": source.required,
    }
    if source.note:
        out["note"] = source.note
    if source.kind == "text":
        out["content"] = source.ref[:_MAX_INLINE_SOURCE_CHARS]
    elif source.kind == "file" and _file_ref_ok(source.ref, roots):
        for root in roots:
            cand = (Path(root).resolve() / source.ref).resolve()
            if cand == Path(root).resolve() or Path(root).resolve() in cand.parents:
                out["local_path"] = str(cand)
                break
    return out


def _spec_json(spec: DocumentSpec, roots: Sequence[Path]) -> dict[str, Any]:
    """组装写入 LOOM_SPEC_JSON 的机器可读规格。"""
    audience = spec.audience
    constraints = spec.constraints
    payload: dict[str, Any] = {
        "schema_version": spec.schema_version,
        "type": spec.type,
        "prompt_profile": _prompt_profile_for(spec),
        "topic": spec.topic,
    }
    if spec.title:
        payload["title"] = spec.title
    if audience:
        payload["audience"] = {
            key: value
            for key, value in (
                ("role", audience.role),
                ("level", audience.level),
                ("language", audience.language),
                ("tone", audience.tone),
            )
            if value
        }
    if constraints:
        cons: dict[str, Any] = {}
        if constraints.length:
            cons["length"] = {
                "min": constraints.length.min,
                "max": constraints.length.max,
                "unit": constraints.length.unit,
            }
        if constraints.must_cover:
            cons["must_cover"] = list(constraints.must_cover)
        if constraints.must_avoid:
            cons["must_avoid"] = list(constraints.must_avoid)
        if cons:
            payload["constraints"] = cons
    if spec.sources:
        payload["sources"] = [
            _ingest_source(source, roots) for source in spec.sources
        ]
    if spec.feedback:
        payload["feedback"] = list(spec.feedback)
    return payload


def _render_spec(spec: DocumentSpec, *,
                 allowed_source_roots: Sequence[Path] | None = None) -> str:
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
            if source.kind == "kb":
                # kb 源的 ref 是对知识库的查询，渲染成独立查询行，
                # 让 knowledge_base 节点按 queries 直接检索（不带前缀）。
                lines.append(source.ref)
            else:
                lines.append(f"- {source.kind}: {source.ref}{suffix}")

    # 机器可读规格：单行 JSON 注释，引擎检索词提取会跳过 # 开头行
    spec_json = json.dumps(
        _spec_json(spec, allowed_source_roots or ()),
        ensure_ascii=False, separators=(",", ":"),
    )
    lines += ["", f"# LOOM_SPEC_JSON: {spec_json}"]

    return "\n".join(lines) + "\n"


def spec_to_query(raw_spec: Any, *, available_formats: Sequence[str] | None = None,
                  allowed_source_roots: Sequence[Path] | None = None) -> str:
    """校验并把规格渲染成自由文本输入（提交用同一渲染，便于单测）。"""
    return _render_spec(parse_spec(raw_spec, available_formats=available_formats),
                        allowed_source_roots=allowed_source_roots)


def submit_spec(
    orch: Any,
    raw_spec: Any,
    *,
    owner: str = "",
    wait: bool = False,
    available_formats: Sequence[str] | None = None,
    parse_plan: Callable[[str], Any] | None = None,
    declaration_of: Callable[[Any], dict[str, Any]] | None = None,
    allowed_source_roots: Sequence[Path] | None = None,
) -> str:
    """提交一份文档规格，返回 job_id。

    `parse_plan` / `declaration_of` 是测试与装配层的注入点；生产默认走
    Scheduler().parse 与 input_schema.declaration。
    """
    roots = (list(allowed_source_roots) if allowed_source_roots is not None
             else _allowed_source_roots(orch))
    spec = parse_spec(raw_spec, available_formats=available_formats,
                      allowed_source_roots=roots)
    pipeline = _route_pipeline(spec, orch)
    parser = parse_plan or _scheduler_parse
    plan = parser(pipeline)
    declared = (declaration_of or _declaration)(plan)
    if declared:
        raise ValueError(
            f"pipeline {pipeline!r} 声明了类型化输入：能力面 v1 只支持自由文本入口（需适配层）")

    task_id = new_task_id()
    input_file = Path(tempfile.gettempdir()) / f"task_{task_id}.md"
    input_file.write_text(_render_spec(spec, allowed_source_roots=roots),
                          encoding="utf-8")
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
