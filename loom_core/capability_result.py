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
) -> DocumentResult:
    """把一次运行的可确定事实投影成能力面结果。

    `raw_spec` 是提交时的原始 spec（dict）：投影会重新校验并重算 spec_hash，
    与提交侧共用同一算法。`delivery` 提供 output_sha256/output_bytes/duration_sec
    这些运行账本字段；`sources_used` 由知晓源归因的编排层注入（引擎不记则不猜）。
    `allowed_source_roots` 用于 file 源 containment 复验（与提交侧同口径）。
    """
    if not isinstance(task, dict):
        raise ValueError("task 载荷必须是对象")
    spec = parse_spec(raw_spec, allowed_source_roots=allowed_source_roots)
    status, errors = _map_status(task)

    text = str(task.get("output_content") or "")
    checks, uncertainties, hard_fail = _check_text_constraints(spec, text)
    deadline_check, deadline_fail = _check_deadline(spec, delivery)
    if deadline_fail:
        hard_fail = True
    if deadline_check is not None:
        checks.append(deadline_check)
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
        rows = tuple(
            SourceUsed(
                source_id=str(row.get("source_id") or row.get("id") or ""),
                kind=str(row.get("kind") or ""),
                ref=str(row.get("ref") or ""),
            )
            for row in sources_used
            if isinstance(row, dict)
        )
    else:
        # v1 源归因：能力面把 text/file/url/kb 源路由进流水线
        # （接地/直取/知识库检索），投影据 spec 列出这些源。
        # 逐源内容级归因留待后续版本。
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
        spec_hash=spec_hash(raw_spec,
                            allowed_source_roots=allowed_source_roots),
        artifacts=artifacts,
        sources_used=rows,
        section_attributions=_collect_section_attributions(task),
        refinements=_collect_refinements(refinements),
        checks=tuple(checks),
        uncertainties=tuple(uncertainties),
        errors=errors,
    )
