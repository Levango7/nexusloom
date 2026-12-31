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
import os
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from .capability import DocumentSpec, parse_spec
from .capability_config import CapabilityConfig
from .capability_sources import (
    TOTAL_MAX_CHARS,
    TRUNCATED_MARK,
    SourceReport,
    materialize_sources,
    report_to_dict,
    store_source_report,
)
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

    **以最后一个合法 marker 为准**：渲染器总是在文档末尾追加真实 marker，
    用户可控文本（topic/text 等）即使包含伪造 marker 也只能出现在它之前。
    解析失败的行跳过，不阻断生成。writer / fetcher 共用此入口。
    """
    if not text:
        return {}
    found: dict = {}
    for line in text.split("\n"):
        line = line.strip()
        if not line.startswith(SPEC_JSON_MARKER):
            continue
        raw = line[len(SPEC_JSON_MARKER):].strip()
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except Exception:
            continue
        if isinstance(parsed, dict):
            found = parsed
    return found


def _route_pipeline(spec: DocumentSpec, orch: Any,
                    config: CapabilityConfig | None = None) -> str:
    # kb 源优先：对宿主已建好的知识库发起查询，走检索接地流水线
    if any(source.kind == "kb" for source in spec.sources):
        if spec.review == "human":
            raise ValueError(
                "kb 源暂不支持 review: human（capability-kb 没有审批变体流水线）")
        return "capability-kb"
    if config is not None:
        routed = config.type_pipelines.get(spec.type)
        base = routed or config.default_pipeline
    else:
        routed = TYPE_PIPELINES.get(spec.type)
        if routed:
            base = routed
        else:
            default = ""
            cfg = getattr(orch, "config", None)
            if cfg is not None:
                getter = getattr(cfg, "get", None)
                if callable(getter):
                    raw_default = getter("default_pipeline", "")
                    default = raw_default if isinstance(raw_default, str) else ""
            base = str(default or "docgen")
    # review: human = 生成后停在审批门。引擎按约定路由到 `<base>-review`
    # 审批变体（默认 docgen → docgen-review）；宿主自定义流水线需提供同名
    # `-review` 变体（尾部带 approval 闸门节点）。base 已是 review 变体则原样用。
    if spec.review == "human" and not base.endswith("-review"):
        return f"{base}-review"
    return base


def _prompt_profile_for(spec: DocumentSpec) -> str:
    return TYPE_PROMPT_PROFILES.get(spec.type, "generic-tech")


def _scheduler_parse(name: str) -> Any:
    from .scheduler import Scheduler

    return Scheduler().parse(name)


def _allowed_source_roots(orch: Any) -> list[Path]:
    """兼容包装：源根由 CapabilityConfig 统一解析（config > env）。"""
    return list(CapabilityConfig.from_orch(orch).allowed_source_roots)


def effective_source_roots(orch: Any,
                           explicit: Sequence[str | Path] | None = None) -> list[Path]:
    """兼容包装：显式参数 > CapabilityConfig（config > env）。"""
    return list(CapabilityConfig.from_orch(
        orch, explicit_roots=explicit).allowed_source_roots)


def _row_for(report: SourceReport | None, source_id: str | None) -> Any:
    if report is None or not source_id:
        return None
    for row in report.sources:
        if row.source_id == source_id:
            return row
    return None


def _ingest_source(source: Any, report: SourceReport | None,
                   remaining: int) -> tuple[dict[str, Any], int]:
    """把一条 Source 转成 LOOM_SPEC_JSON 里的可摄取描述。

    file/text 的**物化内容**内联进 JSON（file 不再给 writer 可打开的路径，
    消除任意路径读取与 TOCTOU）；url/kb 只带 ref（由 fetcher / 知识库消费）。
    返回 (entry, 剩余内容预算)。
    """
    row = _row_for(report, source.id)
    out: dict[str, Any] = {
        "id": source.id,
        "kind": source.kind,
        "required": source.required,
    }
    if source.note:
        out["note"] = source.note
    if source.kind in ("text", "file"):
        if row is not None and row.status == "used":
            content = row.text
            truncated = row.truncated
            if len(content) > remaining:
                content = content[:remaining] + "\n" + TRUNCATED_MARK
                truncated = True
            remaining -= len(content)
            out["ref"] = (f"<text:{row.sha256[:12]}>" if source.kind == "text"
                          else source.ref)
            out["content"] = content
            out["chars"] = len(content)
            out["sha256"] = row.sha256
            if truncated:
                out["truncated"] = True
        else:
            if report is None:
                # 未物化路径（spec_to_query / 兼容旧调用）：保持旧式内联。
                out["ref"] = source.ref[:_MAX_INLINE_SOURCE_CHARS]
                if source.kind == "text":
                    out["content"] = source.ref[:_MAX_INLINE_SOURCE_CHARS]
            else:
                out["ref"] = source.ref
                out["unavailable"] = True
                if row is not None and row.reason:
                    out["reason"] = row.reason
    else:
        out["ref"] = source.ref
    return out, remaining


def _spec_json(spec: DocumentSpec, report: SourceReport | None) -> dict[str, Any]:
    """组装写入 LOOM_SPEC_JSON 的机器可读规格（含物化内容，总预算有界）。"""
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
        if constraints.max_refinements:
            cons["max_refinements"] = constraints.max_refinements
        if cons:
            payload["constraints"] = cons
    if spec.sources:
        remaining = TOTAL_MAX_CHARS
        entries: list[dict[str, Any]] = []
        for source in spec.sources:
            entry, remaining = _ingest_source(source, report, remaining)
            entries.append(entry)
        payload["sources"] = entries
    if spec.feedback:
        payload["feedback"] = list(spec.feedback)
    if spec.revision_of:
        payload["revision_of"] = spec.revision_of
    return payload


def _render_spec(spec: DocumentSpec, *,
                 allowed_source_roots: Sequence[Path] | None = None,
                 report: SourceReport | None = None) -> str:
    """把规格渲染成自由文本输入文档（确定性、逐字节可测）。

    `report` 非空时：file/text 内容只随 LOOM_SPEC_JSON 内联一次，列表只留锚点；
    file 不可用会在列表里如实标注。
    """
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
            elif source.kind == "text" and report is not None:
                # 全文只随 LOOM_SPEC_JSON 内联一次，列表留锚点避免重复。
                lines.append(f"- text: {source.id}（内联内容随规格）{suffix}")
            elif source.kind == "file" and report is not None:
                row = _row_for(report, source.id)
                state = "" if row is not None and row.status == "used" else "（不可用）"
                lines.append(f"- file: {source.ref}{state}{suffix}")
            else:
                lines.append(f"- {source.kind}: {source.ref}{suffix}")

    # 机器可读规格：单行 JSON 注释，引擎检索词提取会跳过 # 开头行
    spec_json = json.dumps(
        _spec_json(spec, report),
        ensure_ascii=False, separators=(",", ":"),
    )
    lines += ["", f"# LOOM_SPEC_JSON: {spec_json}"]

    return "\n".join(lines) + "\n"


def spec_to_query(raw_spec: Any, *, available_formats: Sequence[str] | None = None,
                  allowed_source_roots: Sequence[Path] | None = None) -> str:
    """校验并把规格渲染成自由文本输入（提交用同一渲染，便于单测）。"""
    return _render_spec(parse_spec(raw_spec, available_formats=available_formats),
                        allowed_source_roots=allowed_source_roots)


_VERDICT_RANK = {"pass": 2, "pass_with_warnings": 1, "fail": 0}


def _task_payload_from(task: Any) -> dict:
    """把 PipelineTask 投影成 project_result 可读的最小载荷。"""
    status = getattr(task, "status", None)
    status_value = getattr(status, "value", status)
    return {
        "id": getattr(task, "id", ""),
        "status": str(status_value or ""),
        "output_content": getattr(task, "output_content", "") or "",
        "output_path": getattr(task, "output_path", "") or "",
        "awaiting_approval": getattr(task, "awaiting_approval", None),
        "artifacts": [],
    }


def _project(orch: Any, raw_spec: Any, task: Any,
             roots: Sequence[Path], report: SourceReport) -> Any:
    """投影一次运行的结果（仅取 verdict/checks 决策用）。"""
    from .capability_result import project_result

    return project_result(raw_spec, _task_payload_from(task),
                          allowed_source_roots=list(roots),
                          source_report=report_to_dict(report))


def _feedback_from_checks(checks: Sequence[Any]) -> list[str]:
    """把失败/告警的检查项转成精修反馈指令。"""
    feedback: list[str] = []
    for check in checks:
        result = getattr(check, "result", "pass")
        if result not in ("fail", "warn"):
            continue
        name = getattr(check, "name", "约束")
        detail = getattr(check, "detail", "") or ""
        threshold = getattr(check, "threshold", "")
        actual = getattr(check, "actual", "")
        line = f"{name} 未达标（{result}）"
        if threshold:
            line += f"：要求 {threshold}"
        if actual:
            line += f"，实际 {actual}"
        if detail:
            line += f"（{detail}）"
        feedback.append(line)
    return feedback


def _refinements_path(job_id: str) -> Path:
    from .state_paths import state_root

    return state_root() / "capability" / f"{job_id}.refinements.json"


def _store_refinements(job_id: str, rounds: list[dict]) -> None:
    path = _refinements_path(job_id)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(rounds, ensure_ascii=False),
                        encoding="utf-8")
    except OSError:
        pass


def _store_capability_report(job_id: str, spec: DocumentSpec,
                             report: SourceReport) -> None:
    """落盘源报告（无源则跳过）；失败不阻断提交，结果端会记 missing_source。"""
    if not spec.sources:
        return
    with contextlib.suppress(OSError):
        store_source_report(job_id, report)


def submit_spec(
    orch: Any,
    raw_spec: Any,
    *,
    owner: str = "",
    wait: bool = False,
    available_formats: Sequence[str] | None = None,
    allowed_source_roots: Sequence[str | Path] | None = None,
    config: CapabilityConfig | None = None,
    parse_plan: Callable[[str], Any] | None = None,
    declaration_of: Callable[[Any], dict[str, Any]] | None = None,
) -> str:
    """提交一份文档规格，返回 job_id。

    `parse_plan` / `declaration_of` 是测试与装配层的注入点；生产默认走
    Scheduler().parse 与 input_schema.declaration。

    装配（2026-12-14）：`config` 缺省由 `CapabilityConfig.from_orch` 读取
    `orch.config["capability"]`（路由表 / 源根 / 可用格式 / 审阅下限），显式
    `allowed_source_roots` / `available_formats` 参数优先。

    v3 自动精修回路（2026-12-10）：`wait=True` 且
    `constraints.max_refinements > 0` 时，首轮 verdict 为
    fail/pass_with_warnings 则带上一轮失败项作为 feedback 自动再生，
    有界 N 轮（≤3），返回最好一轮的 job_id。每轮反馈不改写 canonical
    spec（spec_hash 对调用方恒定），只记进 refinements 侧文件。

    源物化（2026-12-13）：file/text 在提交时读入并校验（sha256/bytes/数字集合），
    报告落盘到 state_root()/capability/<job_id>.sources.json；url/kb 记 delegated
    不归因。required 的 file/text 物化失败 ⇒ 整体拒绝。
    """
    cfg = config or CapabilityConfig.from_orch(orch, base_pipelines=TYPE_PIPELINES)
    roots = ([Path(str(p)) for p in allowed_source_roots]
             if allowed_source_roots is not None
             else list(cfg.allowed_source_roots))
    formats = available_formats if available_formats is not None else cfg.available_formats
    spec = parse_spec(raw_spec, available_formats=formats,
                      allowed_source_roots=roots, review_floor=cfg.review_floor)
    report = materialize_sources(spec, roots)
    pipeline = _route_pipeline(spec, orch, cfg)
    parser = parse_plan or _scheduler_parse
    try:
        plan = parser(pipeline)
    except FileNotFoundError as exc:
        if spec.review == "human":
            raise ValueError(
                f"review: human 需要审批变体流水线 {pipeline!r}，但未找到；"
                f"请提供 <pipeline>-review 流水线或改用 review: auto") from exc
        raise
    declared = (declaration_of or _declaration)(plan)
    if declared:
        raise ValueError(
            f"pipeline {pipeline!r} 声明了类型化输入：能力面 v1 只支持自由文本入口（需适配层）")

    max_refinements = int(
        (spec.constraints.max_refinements
         if spec.constraints else 0) or 0)
    task = _run_once(orch, plan, spec, roots, owner, wait, report)
    if not (wait and max_refinements > 0):
        job_id = str(getattr(task, "id", ""))
        _store_capability_report(job_id, spec, report)
        return job_id

    # 自动精修回路
    best_task = task
    best_result = _project(orch, raw_spec, task, roots, report)
    best_verdict = best_result.verdict
    refinements: list[dict] = [{
        "round": 0,
        "verdict": best_verdict,
        "checks": [c.name for c in best_result.checks],
    }]
    cur_spec = spec
    no_improve = 0
    for round_index in range(1, max_refinements + 1):
        if best_verdict == "pass":
            break
        feedback = _feedback_from_checks(best_result.checks)
        if not feedback:
            break
        cur_spec = replace(cur_spec, feedback=tuple(feedback))
        task = _run_once(orch, plan, cur_spec, roots, owner, wait=True, report=report)
        result = _project(orch, raw_spec, task, roots, report)
        refinements.append({
            "round": round_index,
            "verdict": result.verdict,
            "feedback": feedback,
            "checks": [c.name for c in result.checks],
        })
        if _VERDICT_RANK.get(result.verdict, 0) >= _VERDICT_RANK.get(
                best_verdict, 0):
            best_task, best_result = task, result
            best_verdict = result.verdict
            no_improve = 0
        else:
            no_improve += 1
            if no_improve >= 2:
                break
    job_id = str(getattr(best_task, "id", ""))
    _store_refinements(job_id, refinements)
    _store_capability_report(job_id, spec, report)
    return job_id


def _run_once(orch: Any, plan: Any, spec: DocumentSpec,
              roots: Sequence[Path], owner: str, wait: bool,
              report: SourceReport) -> Any:
    """跑一次流水线（渲染 → run_plan），返回 PipelineTask。

    输入文档用 mkstemp（0600 + 不可预测名），内容含内联源文本。
    """
    task_id = new_task_id()
    fd, name = tempfile.mkstemp(prefix=f"task_{task_id}_", suffix=".md", text=True)
    os.close(fd)
    input_file = Path(name)
    input_file.write_text(
        _render_spec(spec, allowed_source_roots=roots, report=report),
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
    return task
