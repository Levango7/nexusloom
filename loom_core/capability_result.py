"""DocumentResult 投影——把一次运行的可确定事实投影成能力面结果。

只投影确定可得的字段：状态映射、交付物清单、正文约束检查（确定性）、指纹。
不投影（引擎未记录，不猜）：sources_used 默认空（可由调用方注入）、质量分。

状态映射：done→done；failed/cancelled→failed；paused+awaiting_approval→
approval_required；其余（running 等）拒绝投影——契约只对终态生效。
"""
from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .capability import CAPABILITY, CAPABILITY_VERSION, DocumentSpec, parse_spec, spec_hash
from .capability_sources import numbers_in, resolve_source_roots

_MIME = {
    ".md": "text/markdown",
    ".markdown": "text/markdown",
    ".html": "text/html",
    ".htm": "text/html",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".pdf": "application/pdf",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
}
_HEADING_RE = re.compile(r"^#{1,6}\s", re.MULTILINE)


@dataclass(frozen=True)
class ArtifactInfo:
    name: str
    mime: str
    bytes: int | None = None
    sha256: str | None = None
    path: str | None = None


@dataclass(frozen=True)
class SourceUsed:
    source_id: str
    kind: str
    ref: str
    bytes: int | None = None
    sha256: str | None = None


@dataclass(frozen=True)
class SectionAttribution:
    """段级源归因：某节由哪些源贡献。

    attributed=False 表示该节由 LLM 重构生成、无确定性段→源映射，
    如实标记而不猜。
    """
    section: str
    sources: tuple[str, ...] = ()
    attributed: bool = True


@dataclass(frozen=True)
class RefinementRound:
    """精修回路一轮（v3 自动回路）。

    round 0 是首轮（无 feedback）；其后每轮带上一轮失败项再生。
    """
    round: int
    verdict: str
    feedback: tuple[str, ...] = ()
    checks: tuple[str, ...] = ()


@dataclass(frozen=True)
class CheckResult:
    name: str
    kind: str
    result: str
    threshold: str | None = None
    actual: Any = None
    detail: str | None = None


@dataclass(frozen=True)
class Uncertainty:
    kind: str
    detail: str
    location: str | None = None


@dataclass(frozen=True)
class ResultError:
    reason_code: str
    message: str
    recoverable: bool = True


@dataclass(frozen=True)
class DocumentResult:
    job_id: str
    status: str
    verdict: str
    spec_hash: str
    capability: dict = field(default_factory=lambda: {
        "name": CAPABILITY, "version": CAPABILITY_VERSION})
    revision_of: str | None = None
    artifacts: tuple[ArtifactInfo, ...] = ()
    sources_used: tuple[SourceUsed, ...] = ()
    section_attributions: tuple[SectionAttribution, ...] = ()
    refinements: tuple[RefinementRound, ...] = ()
    checks: tuple[CheckResult, ...] = ()
    uncertainties: tuple[Uncertainty, ...] = ()
    errors: tuple[ResultError, ...] = ()


def _mime_of(path: str) -> str:
    lowered = path.lower()
    for suffix, mime in _MIME.items():
        if lowered.endswith(suffix):
            return mime
    return "application/octet-stream"


def _basename(path: str) -> str:
    return path.replace("\\", "/").rsplit("/", 1)[-1]


def _collect_artifacts(task: dict[str, Any], spec: DocumentSpec) -> tuple[ArtifactInfo, ...]:
    out: list[ArtifactInfo] = []
    for item in task.get("artifacts") or []:
        if isinstance(item, dict) and item.get("kind") == "deliverable":
            path = str(item.get("path") or "")
            if not path:
                continue
            size = item.get("bytes")
            sha = item.get("sha256")
            out.append(ArtifactInfo(
                name=_basename(path) or (spec.output_name or spec.topic),
                mime=_mime_of(path),
                bytes=size if isinstance(size, int) and not isinstance(size, bool) else None,
                sha256=sha if isinstance(sha, str) and sha else None,
                path=path,
            ))
    if out:
        return tuple(out)
    output_path = str(task.get("output_path") or "")
    if not output_path:
        return ()
    return (ArtifactInfo(name=_basename(output_path), mime=_mime_of(output_path),
                         path=output_path),)


def _count_units(text: str, unit: str) -> int:
    if unit == "chars":
        return len(text)
    if unit == "sections":
        return len(_HEADING_RE.findall(text))
    return len(text.split())


def _check_text_constraints(
    spec: DocumentSpec, text: str
) -> tuple[list[CheckResult], list[Uncertainty], bool]:
    checks: list[CheckResult] = []
    uncertainties: list[Uncertainty] = []
    hard_fail = False
    constraints = spec.constraints
    if constraints is None:
        return checks, uncertainties, hard_fail

    declared = bool(constraints.length or constraints.must_cover or constraints.must_avoid)
    if not text.strip():
        if declared:
            uncertainties.append(Uncertainty(
                kind="low_confidence",
                detail="没有正文可检查：约束未验证（不等于通过）"))
            if constraints.length:
                checks.append(CheckResult(name="length", kind="deterministic",
                                          result="warn", detail="无正文"))
            if constraints.must_cover:
                checks.append(CheckResult(name="must_cover", kind="deterministic",
                                          result="warn", detail="无正文"))
            if constraints.must_avoid:
                checks.append(CheckResult(name="must_avoid", kind="deterministic",
                                          result="warn", detail="无正文"))
        return checks, uncertainties, hard_fail

    length = constraints.length
    if length is not None:
        actual = _count_units(text, length.unit)
        threshold = f"{length.min or 0}..{length.max or '∞'} {length.unit}"
        result = "pass"
        detail = None
        if length.max is not None and actual > length.max:
            result = "fail"
            detail = f"超过上限 {length.max}"
            hard_fail = True
        elif length.min is not None and actual < length.min:
            result = "fail"
            detail = f"低于下限 {length.min}"
        checks.append(CheckResult(name="length", kind="deterministic", result=result,
                                  threshold=threshold, actual=actual, detail=detail))

    if constraints.must_cover:
        missing = [item for item in constraints.must_cover if item not in text]
        checks.append(CheckResult(
            name="must_cover", kind="deterministic",
            result="fail" if missing else "pass",
            detail=f"缺 {missing}" if missing else None))

    if constraints.must_avoid:
        hits = [item for item in constraints.must_avoid if item in text]
        if hits:
            hard_fail = True
        checks.append(CheckResult(
            name="must_avoid", kind="deterministic",
            result="fail" if hits else "pass",
            detail=f"命中 {hits}" if hits else None))

    return checks, uncertainties, hard_fail


def _check_deadline(
    spec: DocumentSpec, delivery: dict[str, Any] | None
) -> tuple[CheckResult | None, bool]:
    limit = spec.constraints.deadline_seconds if spec.constraints else None
    if limit is None or delivery is None:
        return None, False
    duration = delivery.get("duration_sec")
    if not isinstance(duration, (int, float)) or isinstance(duration, bool):
        return (CheckResult(name="deadline", kind="deterministic", result="warn",
                            threshold=f"<= {limit}s", detail="时长未记录"), False)
    ok = duration <= limit
    return (CheckResult(name="deadline", kind="deterministic",
                        result="pass" if ok else "fail",
                        threshold=f"<= {limit}s", actual=duration), not ok)


def _semantic_checks(
    spec: DocumentSpec, text: str, source_report: dict[str, Any] | None
) -> list[CheckResult]:
    """语义接地检查（v1 最小闭环）：要点接地 + 数字接地。

    只基于已物化源（file/text）的摘要判定；url/kb 由流水线消费，引擎不归因、
    不做接地检查——不猜。两者都是软检查（warn），不改变交付状态。
    """
    if not source_report:
        return []
    rows = [row for row in (source_report.get("sources") or [])
            if isinstance(row, dict) and row.get("status") == "used"]
    if not rows:
        return []
    checks: list[CheckResult] = []

    requirements = [item for item in (source_report.get("requirements") or [])
                    if isinstance(item, dict)]
    if requirements and spec.constraints and spec.constraints.must_cover:
        missing = [str(item.get("item") or "") for item in requirements
                   if not item.get("source_ids")]
        checks.append(CheckResult(
            name="requirement_grounding", kind="semantic",
            result="warn" if missing else "pass",
            threshold="每个必含要点至少命中一个已物化源",
            detail=f"源中未检出：{missing}" if missing else None))

    artifact_numbers = numbers_in(text, limit=5000)
    if artifact_numbers:
        grounded: set[str] = set()
        for row in rows:
            for number in row.get("numbers") or []:
                grounded.add(str(number))
        unmatched = [number for number in artifact_numbers if number not in grounded]
        checks.append(CheckResult(
            name="numeric_grounding", kind="semantic",
            result="warn" if unmatched else "pass",
            threshold="正文数字均可在已物化源中检出",
            actual=len(unmatched),
            detail=(f"未检出 {len(unmatched)} 个：{', '.join(unmatched[:5])}"
                    if unmatched else None)))
    return checks


def _map_status(task: dict[str, Any]) -> tuple[str, tuple[ResultError, ...]]:
    raw = str(task.get("status") or "")
    if raw == "done":
        return "done", ()
    if raw == "failed":
        message = str(task.get("error") or "运行未成功")
        return "failed", (ResultError(reason_code="engine_failure",
                                      message=message, recoverable=True),)
    if raw == "cancelled":
        return "failed", (ResultError(reason_code="cancelled",
                                      message="运行被取消", recoverable=False),)
    if raw == "paused" and task.get("awaiting_approval"):
        return "approval_required", ()
    raise ValueError(f"未终态不可投影：status={raw or '空'}")


def _collect_section_attributions(
        task: dict[str, Any]) -> tuple[SectionAttribution, ...]:
    """从节点结果收集段级源归因。

    writer 节点名在池化/别名下可能带后缀（如 writer__0），
    故扫描全部节点结果取含 section_attributions 的那份。
    """
    result = task.get("result") or {}
    if not isinstance(result, dict):
        return ()
    # 优先精确 writer，其次任一含 section_attributions 的节点
    candidates = [result.get("writer")]
    candidates.extend(v for k, v in result.items()
                      if k != "writer" and isinstance(v, dict))
    for node_result in candidates:
        if not isinstance(node_result, dict):
            continue
        rows = node_result.get("section_attributions")
        if not isinstance(rows, list):
            continue
        out: list[SectionAttribution] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            out.append(SectionAttribution(
                section=str(row.get("section") or ""),
                sources=tuple(str(s) for s in (row.get("sources") or [])),
                attributed=bool(row.get("attributed", True)),
            ))
        if out:
            return tuple(out)
    return ()


def _collect_refinements(
        refinements: Sequence[dict[str, Any]] | None) -> tuple[RefinementRound, ...]:
    """精修回路轮次（v3 自动回路）；无则空。"""
    if not refinements:
        return ()
    out: list[RefinementRound] = []
    for row in refinements:
        if not isinstance(row, dict):
            continue
        out.append(RefinementRound(
            round=int(row.get("round", 0)),
            verdict=str(row.get("verdict", "")),
            feedback=tuple(str(f) for f in (row.get("feedback") or [])),
            checks=tuple(str(c) for c in (row.get("checks") or [])),
        ))
    return tuple(out)


def result_to_dict(result: DocumentResult) -> dict[str, Any]:
    """能力面 JSON 形态（dataclasses → dict；字段名即契约拼写）。"""
    return asdict(result)


def project_result(
    raw_spec: Any,
    task: dict[str, Any],
    *,
    delivery: dict[str, Any] | None = None,
    sources_used: Sequence[dict[str, Any]] | None = None,
    allowed_source_roots: Sequence[Path] | None = None,
    refinements: Sequence[dict[str, Any]] | None = None,
    source_report: dict[str, Any] | None = None,
) -> DocumentResult:
    """把一次运行的可确定事实投影成能力面结果。

    `raw_spec` 是提交时的原始 spec（dict）：投影会重新校验并重算 spec_hash，
    与提交侧共用同一算法。`delivery` 提供 output_sha256/output_bytes/duration_sec
    这些运行账本字段；`sources_used` 由知晓源归因的编排层注入（引擎不记则不猜）。
    `allowed_source_roots` 用于 file 源 containment 复验（与提交侧同口径）；
    缺省按 `LOOM_CAPABILITY_SOURCE_ROOTS` 解析。

    `source_report` 是提交侧落盘的源报告（file/text 物化摘要）：给定后
    sources_used 由它派生（file/text 只列 used 行，url/kb 列声明行），
    并追加语义接地检查。
    """
    if not isinstance(task, dict):
        raise ValueError("task 载荷必须是对象")
    report_roots = [Path(str(root)) for root in (source_report or {}).get("roots") or []
                    if isinstance(root, str) and root.strip()]
    if report_roots:
        # 历史事实优先：用提交时实际使用的源根复验，配置漂移不炸旧作业。
        roots = report_roots
    elif allowed_source_roots is not None:
        roots = list(allowed_source_roots)
    else:
        roots = list(resolve_source_roots())
    spec = parse_spec(raw_spec, allowed_source_roots=roots)
    status, errors = _map_status(task)

    text = str(task.get("output_content") or "")
    checks, uncertainties, hard_fail = _check_text_constraints(spec, text)
    deadline_check, deadline_fail = _check_deadline(spec, delivery)
    if deadline_fail:
        hard_fail = True
    if deadline_check is not None:
        checks.append(deadline_check)
    checks.extend(_semantic_checks(spec, text, source_report))
    if source_report is None and any(s.kind in ("file", "text") for s in spec.sources):
        uncertainties.append(Uncertainty(
            kind="missing_source",
            detail="源归因报告缺失（旧作业或提交侧未落盘）"))
    if source_report is not None:
        for row in source_report.get("sources") or []:
            if not isinstance(row, dict) or row.get("status") != "unavailable":
                continue
            if row.get("kind") not in ("file", "text"):
                continue
            uncertainties.append(Uncertainty(
                kind="missing_source",
                location=str(row.get("source_id") or "") or None,
                detail=f"源不可用：{row.get('reason') or '未物化'}"))
        if any(s.kind in ("url", "kb") for s in spec.sources):
            uncertainties.append(Uncertainty(
                kind="low_confidence",
                detail="接地检查仅覆盖已物化源；url/kb 由流水线消费，未参与数字/要点核对"))
    if status == "approval_required":
        uncertainties.append(Uncertainty(
            kind="low_confidence",
            detail="等待人审：约束检查在放行后才有结论"))

    artifacts = _collect_artifacts(task, spec)
    if delivery:
        sha = str(delivery.get("output_sha256") or "")
        ledger_bytes = delivery.get("output_bytes")
        if artifacts and (sha or isinstance(ledger_bytes, int)):
            first = artifacts[0]
            artifacts = (ArtifactInfo(
                name=first.name, mime=first.mime,
                bytes=first.bytes if first.bytes is not None
                else (ledger_bytes if isinstance(ledger_bytes, int) else None),
                sha256=first.sha256 or (sha or None),
                path=first.path,
            ),) + artifacts[1:]

    rows: tuple[SourceUsed, ...] = ()
    if sources_used:
        # 显式注入优先（宿主更了解实际消费情况，契约 §3 声明的一环）。
        rows = tuple(
            SourceUsed(
                source_id=str(row.get("source_id") or row.get("id") or ""),
                kind=str(row.get("kind") or ""),
                ref=str(row.get("ref") or ""),
            )
            for row in sources_used
            if isinstance(row, dict)
        )
    elif source_report:
        materialized = tuple(
            SourceUsed(
                source_id=str(row.get("source_id") or ""),
                kind=str(row.get("kind") or ""),
                ref=str(row.get("ref") or ""),
                bytes=(row.get("bytes") if isinstance(row.get("bytes"), int)
                       and not isinstance(row.get("bytes"), bool) else None),
                sha256=str(row.get("sha256") or "") or None,
            )
            for row in (source_report.get("sources") or [])
            if isinstance(row, dict) and row.get("status") == "used"
        )
        # url/kb 由流水线消费：保留声明行（kb 的段级归因见 section_attributions）。
        report_rows = {str(row.get("source_id") or ""): row
                       for row in (source_report.get("sources") or [])
                       if isinstance(row, dict)}
        declared = tuple(
            SourceUsed(
                source_id=str(source.id or f"s{i + 1}"),
                kind=str(source.kind or ""),
                ref=str((report_rows.get(str(source.id or "")) or {}).get("ref")
                        or source.ref or ""),
            )
            for i, source in enumerate(spec.sources)
            if source.kind in ("url", "kb")
        )
        rows = materialized + declared
    else:
        # 无报告（旧作业）：按声明行投影（v1 路由口径），不冒充内容级归因。
        rows = tuple(
            SourceUsed(
                source_id=str(source.id or f"s{i + 1}"),
                kind=str(source.kind or ""),
                ref=str(source.ref or ""),
            )
            for i, source in enumerate(spec.sources)
            if source.kind in ("text", "file", "url", "kb")
        )

    if status == "done":
        verdict = "fail" if hard_fail else (
            "pass_with_warnings" if any(c.result in ("fail", "warn") for c in checks) else "pass")
    elif status == "approval_required":
        verdict = "pass_with_warnings"
    else:
        verdict = "fail"

    return DocumentResult(
        job_id=str(task.get("id") or ""),
        status=status,
        verdict=verdict,
        spec_hash=spec_hash(raw_spec, allowed_source_roots=roots),
        revision_of=spec.revision_of,
        artifacts=artifacts,
        sources_used=rows,
        section_attributions=_collect_section_attributions(task),
        refinements=_collect_refinements(refinements),
        checks=tuple(checks),
        uncertainties=tuple(uncertainties),
        errors=errors,
    )
