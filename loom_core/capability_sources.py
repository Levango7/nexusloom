"""能力面源归因（2026-12-13）：把 file/text 源物化为生成输入的摘要与内容。

v1 诚实口径：
- file / text：提交时物化（读入内容、算 sha256/bytes、数字摘要）；物化内容
  随 LOOM_SPEC_JSON 交给 writer（file 不再交出可被 writer 任意打开的路径）。
- url / kb：交给流水线消费（fetcher / 知识库检索），引擎不物化、不归因。
- 报告只存摘要：text 源的 ref（=原文）在报告里替换为 `<text:sha256前缀>`，
  url 源去掉 userinfo/query；原文只在 spec 文件与输入文档里各存一份。
- 语义检查是「文本级接地」（要点/数字能在物化源里检出），不是真伪判定。

安全边界与 `capability.parse_spec` 共用 `resolve_file_ref`：解析/物化一套
containment 逻辑，避免两处各自演化。
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from .capability import DocumentSpec, SpecValidationError, resolve_file_ref

SOURCE_ROOTS_ENV = "LOOM_CAPABILITY_SOURCE_ROOTS"
SOURCE_REPORT_SCHEMA = 1
PER_SOURCE_MAX_CHARS = 50_000
TOTAL_MAX_CHARS = 300_000
MAX_NUMBERS_PER_SOURCE = 500
TRUNCATED_MARK = "…（内容超上限，已截断）"

_ASCII_NUMBER_RE = re.compile(r"[0-9][0-9,]*(?:\.[0-9]+)?")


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
    roots: tuple[str, ...] = ()


def resolve_source_roots(explicit: Sequence[str | Path] | None = None) -> tuple[Path, ...]:
    """物化根目录：显式参数优先，其次 LOOM_CAPABILITY_SOURCE_ROOTS（pathsep 分隔）。"""
    if isinstance(explicit, (str, Path)):
        explicit = [explicit]
    if explicit is not None:
        return tuple(Path(str(p).strip()) for p in explicit if str(p).strip())
    raw = os.environ.get(SOURCE_ROOTS_ENV, "")
    return tuple(Path(p.strip()) for p in raw.split(os.pathsep) if p.strip())


def numbers_in(text: str, *, limit: int = MAX_NUMBERS_PER_SOURCE) -> tuple[str, ...]:
    """抽取可核验的数字 token（ASCII 数字，≥2 位；去千分位与小数尾零）。"""
    seen: list[str] = []
    for match in _ASCII_NUMBER_RE.finditer(text):
        token = match.group(0).replace(",", "")
        if "." in token:
            token = token.rstrip("0").rstrip(".")
        if not token:
            continue
        if sum(ch.isdigit() for ch in token) < 2:
            continue
        if token not in seen:
            seen.append(token)
        if len(seen) >= limit:
            break
    return tuple(seen)


def _decode_prefix(raw: bytes, truncated: bool) -> str:
    """严格解码读取到的字节；截断点落在多字节字符中间时最多剪 3 字节重试。"""
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        if not truncated:
            raise
        for cut in (1, 2, 3):
            if len(raw) <= cut:
                break
            try:
                return raw[:-cut].decode("utf-8")
            except UnicodeDecodeError:
                continue
        raise


def _read_text_file(path: Path) -> tuple[str, bytes, bool]:
    """读 UTF-8 文本（有界）。返回 (text, materialized_bytes, truncated)。"""
    limit = PER_SOURCE_MAX_CHARS * 4
    size = path.stat().st_size
    truncated = size > limit
    if truncated:
        with path.open("rb") as handle:
            raw = handle.read(limit)
    else:
        raw = path.read_bytes()
    text = _decode_prefix(raw, truncated)
    return text, raw, truncated


def _materialize_one(src: Any, roots: Sequence[Path]) -> MaterializedSource:
    row = MaterializedSource(source_id=str(src.id or ""), kind=src.kind,
                             ref=src.ref, status="delegated",
                             required=bool(src.required))
    if src.kind == "text":
        text = src.ref
        row.status = "used"
        row.truncated = len(text) > PER_SOURCE_MAX_CHARS
        if row.truncated:
            text = text[:PER_SOURCE_MAX_CHARS] + "\n" + TRUNCATED_MARK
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
        # 二进制嗅探：NUL 出现在开头视为非文本，避免把二进制当素材。
        if "\x00" in text[:8192]:
            row.status = "unavailable"
            row.reason = "疑似二进制内容（含 NUL）"
            return row
        row.status = "used"
        row.truncated = truncated_bytes
        if len(text) > PER_SOURCE_MAX_CHARS:
            text = text[:PER_SOURCE_MAX_CHARS] + "\n" + TRUNCATED_MARK
            row.truncated = True
        row.text = text
        row.size = len(raw)
        row.sha256 = hashlib.sha256(raw).hexdigest()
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
                        roots=tuple(str(Path(r).resolve()) for r in resolved_roots))


def _display_ref(row: MaterializedSource) -> str:
    """报告/结果里的 ref 展示：text 不落原文，url 去掉凭证与 query。"""
    if row.kind == "text" and row.sha256:
        return f"<text:{row.sha256[:12]}>"
    if row.kind == "url":
        parts = urlsplit(row.ref)
        netloc = parts.hostname or ""
        if parts.port:
            netloc = f"{netloc}:{parts.port}"
        query = "<redacted>" if parts.query else ""
        return urlunsplit((parts.scheme, netloc, parts.path, query, ""))
    return row.ref


def report_to_dict(report: SourceReport) -> dict[str, Any]:
    """落盘形态：只存摘要（sha256/大小/数字集合/展示 ref），不存原文。"""
    return {
        "schema_version": SOURCE_REPORT_SCHEMA,
        "roots": list(report.roots),
        "sources": [
            {
                "source_id": row.source_id,
                "kind": row.kind,
                "ref": _display_ref(row),
                "status": row.status,
                "required": row.required,
                "bytes": row.size,
                "chars": len(row.text),
                "sha256": row.sha256,
                "truncated": row.truncated,
                "reason": row.reason,
                "numbers": list(row.numbers),
            }
            for row in report.sources
        ],
        "requirements": [dict(item) for item in report.requirements],
    }


def source_report_path(job_id: str) -> Path:
    from .state_paths import state_root

    return state_root() / "capability" / f"{job_id}.sources.json"


def store_source_report(job_id: str, report: SourceReport) -> None:
    """原子落盘（临时文件 + os.replace），避免半截 JSON 被当成有效报告。"""
    path = source_report_path(job_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(report_to_dict(report), ensure_ascii=False)
    fd, tmp_name = tempfile.mkstemp(prefix=f"{job_id}.", suffix=".tmp",
                                    dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(payload)
        os.replace(tmp_name, path)
    except OSError:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


def load_source_report(job_id: str) -> dict[str, Any] | None:
    try:
        raw = source_report_path(job_id).read_text(encoding="utf-8")
    except OSError:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    if data.get("schema_version") != SOURCE_REPORT_SCHEMA:
        return None
    if not isinstance(data.get("sources"), list):
        return None
    return data
