"""能力面源归因（2026-12-13）：把 file/text 源物化为生成输入，并产出源报告。

v1 诚实口径：
- file / text：引擎物化（读内容、算 sha256、嵌入生成输入），归因可证；
- url / kb：交给流水线消费，引擎不归因（不猜）；required 对这两类不承诺；
- 语义检查是「文本级接地」（要点/数字能在源里检出），不是真伪判定。

安全边界与 `capability.parse_spec` 共用 `resolve_file_ref`：解析/物化一套
containment 逻辑，避免两处各自演化。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .capability import DocumentSpec, SpecValidationError, resolve_file_ref

SOURCE_ROOTS_ENV = "LOOM_CAPABILITY_SOURCE_ROOTS"
SOURCE_REPORT_SCHEMA = 1
PER_SOURCE_MAX_CHARS = 50_000
TOTAL_MAX_CHARS = 300_000
MAX_NUMBERS_PER_SOURCE = 500
TRUNCATED_MARK = "…（内容超上限，已截断）"

_NUMBER_RE = re.compile(r"\d[\d,]*(?:\.\d+)?")


@dataclass
class MaterializedSource:
    source_id: str
    kind: str
    ref: str
    status: str  # used | delegated | unavailable
    required: bool = False
    text: str = ""
    sha256: str = ""
    size: int = 0
    reason: str = ""
    truncated: bool = False
    numbers: tuple[str, ...] = ()


@dataclass
class SourceReport:
    sources: tuple[MaterializedSource, ...] = ()
    requirements: tuple[dict[str, Any], ...] = ()
    truncated_ids: tuple[str, ...] = ()


def resolve_source_roots(explicit: Sequence[str | Path] | None = None) -> tuple[Path, ...]:
    """物化根目录：显式参数优先，其次 LOOM_CAPABILITY_SOURCE_ROOTS（pathsep 分隔）。"""
    if explicit is not None:
        return tuple(Path(p) for p in explicit)
    raw = os.environ.get(SOURCE_ROOTS_ENV, "")
    return tuple(Path(p) for p in raw.split(os.pathsep) if p.strip())


def numbers_in(text: str) -> tuple[str, ...]:
    """抽取可核验的数字 token（ASCII 数字，≥2 位；去千分位与小数尾零）。"""
    seen: list[str] = []
    for match in _NUMBER_RE.finditer(text):
        token = match.group(0).replace(",", "")
        if token.endswith("."):
            token = token[:-1]
        if "." in token:
            token = token.rstrip("0").rstrip(".")
        if not token:
            continue
        if sum(ch.isdigit() for ch in token) < 2:
            continue
        if token not in seen:
            seen.append(token)
        if len(seen) >= MAX_NUMBERS_PER_SOURCE:
            break
    return tuple(seen)


def _read_text_file(path: Path) -> tuple[str, bytes, bool]:
    """读 UTF-8 文本（有界）。返回 (text, materialized_bytes, truncated)。

    超过字节上限时只读前缀并用 errors=ignore 解码（不因截断点破码而失败）；
    二进制文件（严格解码失败）抛 UnicodeDecodeError，由调用方记为 unavailable。
    """
    limit = PER_SOURCE_MAX_CHARS * 4
    size = path.stat().st_size
    if size > limit:
        with path.open("rb") as handle:
            raw = handle.read(limit)
        return raw.decode("utf-8", errors="ignore"), raw, True
    raw = path.read_bytes()
    return raw.decode("utf-8"), raw, False


def _materialize_one(src: Any, roots: Sequence[Path]) -> MaterializedSource:
    row = MaterializedSource(source_id=str(src.id or ""), kind=src.kind,
                             ref=src.ref, status="delegated",
                             required=bool(src.required))
    if src.kind == "text":
        text = src.ref
        if len(text) > PER_SOURCE_MAX_CHARS:
            text = text[:PER_SOURCE_MAX_CHARS] + "\n" + TRUNCATED_MARK
            row.truncated = True
        row.status = "used"
        row.text = text
        encoded = text.encode("utf-8")
        row.size = len(encoded)
        row.sha256 = hashlib.sha256(encoded).hexdigest()
        return row
    if src.kind == "file":
        path = resolve_file_ref(src.ref, roots)
        if path is None:
            row.status = "unavailable"
            row.reason = "不在 allowed_source_roots 内（或未配置根目录）"
            return row
        try:
            text, raw, truncated_bytes = _read_text_file(path)
        except UnicodeDecodeError:
            row.status = "unavailable"
            row.reason = "不是 UTF-8 文本（二进制/其他编码不做文本物化）"
            return row
        except OSError as exc:
            row.status = "unavailable"
            row.reason = f"读取失败：{exc.__class__.__name__}"
            return row
        row.status = "used"
        row.text = text
        row.size = len(raw)
        row.sha256 = hashlib.sha256(raw).hexdigest()
        row.truncated = truncated_bytes
        if len(text) > PER_SOURCE_MAX_CHARS:
            row.text = text[:PER_SOURCE_MAX_CHARS] + "\n" + TRUNCATED_MARK
            row.truncated = True
        return row
    return row


def materialize_sources(spec: DocumentSpec,
                        roots: Sequence[Path] | None = None) -> SourceReport:
    """物化 file/text 源；url/kb 记 delegated。

    `required=True` 且 file/text 不可用 ⇒ SpecValidationError（整体拒绝，不降级）。
    """
    resolved_roots = tuple(roots or ())
    rows: list[MaterializedSource] = []
    errors: list[dict[str, str]] = []
    for index, src in enumerate(spec.sources):
        row = _materialize_one(src, resolved_roots)
        if not row.source_id:
            row.source_id = f"s{index + 1}"
        if src.required and src.kind in ("file", "text") and row.status != "used":
            errors.append({"field": f"sources[{index}]",
                           "reason": f"required 源不可用：{row.reason or '未物化'}"})
        if row.status == "used":
            row.numbers = numbers_in(row.text)
        rows.append(row)
    if errors:
        raise SpecValidationError(errors)

    used = [r for r in rows if r.status == "used"]
    requirements: list[dict[str, Any]] = []
    if used and spec.constraints and spec.constraints.must_cover:
        for item in spec.constraints.must_cover:
            ids = [r.source_id for r in used if item in r.text]
            requirements.append({"item": item, "source_ids": ids})
    return SourceReport(sources=tuple(rows), requirements=tuple(requirements),
                        truncated_ids=tuple(r.source_id for r in rows if r.truncated))


def report_to_dict(report: SourceReport) -> dict[str, Any]:
    """落盘形态：只存摘要（sha256/数字集合/可用性），不存原文。"""
    return {
        "schema_version": SOURCE_REPORT_SCHEMA,
        "sources": [
            {
                "source_id": row.source_id,
                "kind": row.kind,
                "ref": row.ref,
                "status": row.status,
                "required": row.required,
                "bytes": row.size,
                "sha256": row.sha256,
                "truncated": row.truncated,
                "reason": row.reason,
                "numbers": list(row.numbers),
            }
            for row in report.sources
        ],
        "requirements": [dict(item) for item in report.requirements],
        "truncated_ids": list(report.truncated_ids),
    }


def source_report_path(job_id: str) -> Path:
    from .state_paths import state_root

    return state_root() / "capability" / f"{job_id}.sources.json"


def store_source_report(job_id: str, report: SourceReport) -> None:
    path = source_report_path(job_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report_to_dict(report), ensure_ascii=False),
                    encoding="utf-8")


def load_source_report(job_id: str) -> dict[str, Any] | None:
    try:
        raw = source_report_path(job_id).read_text(encoding="utf-8")
    except OSError:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None
