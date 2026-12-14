"""文档能力契约（DocumentSpec v1）—— nexusloom 作为挂件的能力面。

定位（2026-11-29 用户裁决）：nexusloom 不独立使用，是其他应用/Agent 的
文档生成能力节点。调用方只依赖本模块的字段与语义，不依赖 pipeline 名、
节点名、DAG 形状、审批台账、锁指纹等运行时内部模型（那些属运维面，
不承诺稳定）。

纪律：
1. 闭集优先——能枚举的字段用闭集，扩展走 schema_version 升级；
2. 可校验——每个失败带点点路径，错误形状与 input_schema 同源
   {field, reason}，四口（CLI/HTTP/MCP/SDK）读同一份；
3. 可映射——每个字段都必须落到现有引擎能力上，落不了的字段不进 v1。

语义：
- constraints 是验收标准，不是生成保证（检查结果写进 result）。
- spec_hash 是规格指纹：规范化 JSON 的 sha256，不填默认值；
  同一写法恒定，不同写法不同。

射程：只做「规格 → 规范对象 / 指纹 / 结构化错误」，不提交、不落盘、不发请求。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path, PureWindowsPath
from typing import Any
from urllib.parse import urlsplit

from .input_schema import InputValidationError

CAPABILITY = "document"
CAPABILITY_VERSION = 4

DOC_TYPES = frozenset(
    {"report", "minutes", "guide", "summary", "proposal", "letter", "other"})
LEVELS = frozenset({"beginner", "intermediate", "expert"})
TONES = frozenset({"formal", "neutral", "casual"})
REVIEWS = frozenset({"auto", "human"})
SOURCE_KINDS = frozenset({"file", "url", "text", "kb"})
LENGTH_UNITS = frozenset({"words", "chars", "sections"})
FORMAT_CHOICES = ("md", "html", "docx", "pdf", "xlsx", "pptx")

REVIEW_FLOOR_ENV = "LOOM_CAPABILITY_REVIEW_FLOOR"

_TOP_KEYS = frozenset({
    "schema_version", "type", "topic", "title", "audience",
    "constraints", "sources", "review", "output_name", "metadata",
    "feedback", "revision_of",
})
_AUDIENCE_KEYS = frozenset({"role", "level", "language", "tone"})
_CONSTRAINT_KEYS = frozenset({
    "length", "must_cover", "must_avoid", "budget", "deadline_seconds",
    "formats", "max_refinements",
})
_LENGTH_KEYS = frozenset({"min", "max", "unit"})
_BUDGET_KEYS = frozenset({"currency", "max"})
_SOURCE_KEYS = frozenset({"id", "kind", "ref", "note", "required"})

_SOURCE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_LANGUAGE_RE = re.compile(r"^[a-z]{2,3}(-[A-Z]{2})?$")
_OUTPUT_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
_META_KEY_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_CURRENCY_RE = re.compile(r"^[A-Z]{3}$")
_REVISION_RE = re.compile(r"^sha256:[0-9a-f]{64}$")

_MAX_SOURCES = 20
_MAX_FEEDBACK_ITEMS = 50
_MAX_FEEDBACK_CHARS = 200
_MAX_TEXT_REF = 100_000
_MAX_KB_REF = 200
_MAX_TOPIC = 500
_MAX_TITLE = 200
_MAX_ITEM_CHARS = 200
_MAX_ITEMS = 50
_MAX_META_ITEMS = 20
_MAX_META_VALUE = 500


# 可用格式探测不在此处：loom_core 不得 import loom_doc（分层门 test_layering 钉死）。
# 装配层（HTTP/MCP/CLI）通过 parse_spec(available_formats=...) 注入真实可用集。


class SpecValidationError(InputValidationError):
    """DocumentSpec 校验失败；field 是相对 spec 根的点点路径。"""

    def __init__(self, errors: list[dict[str, str]]):
        self.errors = list(errors)
        detail = "\n".join(f"  - {e['field']}: {e['reason']}" for e in self.errors)
        ValueError.__init__(self, f"文档规格未通过（{len(self.errors)} 项）:\n{detail}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "error": str(self).splitlines()[0],
            "code": "invalid_document_spec",
            "fields": [dict(e) for e in self.errors],
        }


@dataclass(frozen=True)
class Audience:
    role: str | None = None
    level: str | None = None
    language: str | None = None
    tone: str | None = None


@dataclass(frozen=True)
class LengthLimit:
    min: int | None = None
    max: int | None = None
    unit: str = "words"


@dataclass(frozen=True)
class Budget:
    currency: str
    max: float


@dataclass(frozen=True)
class Constraints:
    length: LengthLimit | None = None
    must_cover: tuple[str, ...] = ()
    must_avoid: tuple[str, ...] = ()
    budget: Budget | None = None
    deadline_seconds: int | None = None
    formats: tuple[str, ...] = ("md",)
    max_refinements: int = 0


@dataclass(frozen=True)
class Source:
    kind: str
    ref: str
    id: str | None = None
    note: str | None = None
    required: bool = False


@dataclass(frozen=True)
class DocumentSpec:
    type: str
    topic: str
    schema_version: int = 1
    title: str | None = None
    audience: Audience | None = None
    constraints: Constraints | None = None
    sources: tuple[Source, ...] = ()
    review: str = "auto"
    output_name: str | None = None
    metadata: dict[str, str] = field(default_factory=dict)
    feedback: tuple[str, ...] = ()
    revision_of: str | None = None


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _text(value: Any, path: str, errors: list[dict[str, str]], *,
          required: bool, max_len: int) -> str | None:
    if value is None:
        if required:
            errors.append({"field": path, "reason": "必填"})
        return None
    if not isinstance(value, str):
        errors.append({"field": path, "reason": f"必须是字符串，实际 {type(value).__name__}"})
        return None
    stripped = value.strip()
    if not stripped:
        errors.append({"field": path, "reason": "不得为空白"})
        return None
    if len(stripped) > max_len:
        errors.append({"field": path, "reason": f"超过 {max_len} 字符上限（{len(stripped)}）"})
        return None
    return stripped


def _reject_unknown(obj: dict[str, Any], allowed: frozenset[str],
                   prefix: str, errors: list[dict[str, str]]) -> None:
    for key in sorted(set(obj) - allowed):
        errors.append({"field": f"{prefix}{key}" if prefix else str(key),
                       "reason": "未知字段（严格模式）"})


def _str_list(value: Any, path: str, errors: list[dict[str, str]]) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        errors.append({"field": path, "reason": "非空字符串列表"})
        return ()
    if len(value) > _MAX_ITEMS:
        errors.append({"field": path, "reason": f"最多 {_MAX_ITEMS} 项（{len(value)}）"})
        return ()
    out: list[str] = []
    for index, item in enumerate(value):
        if not isinstance(item, str) or not item.strip():
            errors.append({"field": f"{path}[{index}]", "reason": "必须是非空字符串"})
            continue
        text = item.strip()
        if len(text) > _MAX_ITEM_CHARS:
            errors.append({"field": f"{path}[{index}]",
                           "reason": f"超过 {_MAX_ITEM_CHARS} 字符上限"})
            continue
        out.append(text)
    return tuple(out)


def _parse_audience(value: Any, errors: list[dict[str, str]]) -> Audience | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        errors.append({"field": "audience", "reason": "必须是对象"})
        return None
    _reject_unknown(value, _AUDIENCE_KEYS, "audience.", errors)
    role = _text(value.get("role"), "audience.role", errors, required=False, max_len=100)
    level = value.get("level")
    if level is not None and (not isinstance(level, str) or level not in LEVELS):
        errors.append({"field": "audience.level",
                       "reason": f"可选值 {sorted(LEVELS)}"})
        level = None
    language = value.get("language")
    if language is not None and (not isinstance(language, str) or not _LANGUAGE_RE.match(language)):
        errors.append({"field": "audience.language",
                       "reason": "形如 zh-CN 的语言标签"})
        language = None
    tone = value.get("tone")
    if tone is not None and (not isinstance(tone, str) or tone not in TONES):
        errors.append({"field": "audience.tone",
                       "reason": f"可选值 {sorted(TONES)}"})
        tone = None
    return Audience(role=role, level=level, language=language, tone=tone)


def _parse_length(value: Any, errors: list[dict[str, str]]) -> LengthLimit | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        errors.append({"field": "constraints.length", "reason": "必须是对象"})
        return None
    _reject_unknown(value, _LENGTH_KEYS, "constraints.length.", errors)
    lo = value.get("min")
    hi = value.get("max")
    bounds_ok = True
    if lo is not None and (not _is_int(lo) or lo < 1):
        errors.append({"field": "constraints.length.min", "reason": "正整数"})
        bounds_ok = False
    if hi is not None and (not _is_int(hi) or hi < 1):
        errors.append({"field": "constraints.length.max", "reason": "正整数"})
        bounds_ok = False
    if bounds_ok and lo is not None and hi is not None and lo > hi:
        errors.append({"field": "constraints.length", "reason": "min 不得大于 max"})
    unit = value.get("unit", "words")
    if not isinstance(unit, str) or unit not in LENGTH_UNITS:
        errors.append({"field": "constraints.length.unit",
                       "reason": f"可选值 {sorted(LENGTH_UNITS)}"})
        unit = "words"
    return LengthLimit(min=lo, max=hi, unit=unit)


def _parse_budget(value: Any, errors: list[dict[str, str]]) -> Budget | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        errors.append({"field": "constraints.budget", "reason": "必须是对象"})
        return None
    _reject_unknown(value, _BUDGET_KEYS, "constraints.budget.", errors)
    currency = value.get("currency")
    if not isinstance(currency, str) or not _CURRENCY_RE.match(currency):
        errors.append({"field": "constraints.budget.currency",
                       "reason": "三个大写字母，如 CNY"})
        currency = "CNY"
    cap = value.get("max")
    if isinstance(cap, bool) or not isinstance(cap, (int, float)) or cap <= 0:
        errors.append({"field": "constraints.budget.max", "reason": "数值且大于 0"})
        cap = 0.0
    return Budget(currency=currency, max=float(cap))


def _parse_formats(obj: dict[str, Any], errors: list[dict[str, str]],
                   available: Sequence[str] | None = None) -> tuple[str, ...]:
    if "formats" not in obj:
        return ("md",)
    raw = obj["formats"]
    if not isinstance(raw, list) or not raw:
        errors.append({"field": "constraints.formats", "reason": "非空列表"})
        return ("md",)
    # available=None ⇒ 只校验闭集（装配层未注入可用集）；否则按可用集 fail-closed。
    supported = set(FORMAT_CHOICES) if available is None else {"md"} | set(available)
    seen: set[str] = set()
    ok: list[str] = []
    for index, item in enumerate(raw):
        path = f"constraints.formats[{index}]"
        if not isinstance(item, str):
            errors.append({"field": path, "reason": "必须是字符串"})
            continue
        if item not in FORMAT_CHOICES:
            errors.append({"field": path, "reason": f"未知格式；可选 {list(FORMAT_CHOICES)}"})
            continue
        if item in seen:
            errors.append({"field": path, "reason": "重复"})
            continue
        if item not in supported:
            errors.append({"field": path, "reason": f"当前环境不可产出；可用 {sorted(supported)}"})
            continue
        seen.add(item)
        ok.append(item)
    return tuple(ok) or ("md",)


def _parse_constraints(value: Any, errors: list[dict[str, str]],
                       available: Sequence[str] | None = None) -> Constraints:
    if value is None:
        return Constraints()
    if not isinstance(value, dict):
        errors.append({"field": "constraints", "reason": "必须是对象"})
        return Constraints()
    _reject_unknown(value, _CONSTRAINT_KEYS, "constraints.", errors)
    length = _parse_length(value.get("length"), errors)
    must_cover = (_str_list(value["must_cover"], "constraints.must_cover", errors)
                  if "must_cover" in value else ())
    must_avoid = (_str_list(value["must_avoid"], "constraints.must_avoid", errors)
                  if "must_avoid" in value else ())
    if set(must_cover) & set(must_avoid):
        errors.append({"field": "constraints.must_avoid",
                       "reason": "与 must_cover 有交集"})
    budget = _parse_budget(value.get("budget"), errors)
    deadline = value.get("deadline_seconds")
    if deadline is not None and (not _is_int(deadline) or not 1 <= deadline <= 86400):
        errors.append({"field": "constraints.deadline_seconds",
                       "reason": "1 到 86400 的整数"})
        deadline = None
    max_refinements = value.get("max_refinements", 0)
    if max_refinements is not None and (
            not _is_int(max_refinements) or not 0 <= max_refinements <= 3):
        errors.append({"field": "constraints.max_refinements",
                       "reason": "0 到 3 的整数（0 = 不自动精修）"})
        max_refinements = 0
    return Constraints(length=length, must_cover=must_cover, must_avoid=must_avoid,
                       budget=budget, deadline_seconds=deadline,
                       formats=_parse_formats(value, errors, available),
                       max_refinements=int(max_refinements))


def resolve_file_ref(ref: str, roots: Sequence[Path] | None) -> Path | None:
    """把 file 源 ref 解析为 roots 内的绝对路径；越界/绝对路径/无 roots ⇒ None。

    校验（parse）与物化（materialize）共用这一处解析，避免两套 containment
    逻辑各自演化——安全边界只写一次。
    """
    if not roots:
        return None
    rel = Path(ref)
    if rel.is_absolute() or PureWindowsPath(ref).is_absolute():
        return None
    for root in roots:
        try:
            base = Path(root).resolve()
            cand = (base / rel).resolve()
        except OSError:
            continue
        if cand == base or base in cand.parents:
            return cand
    return None


def _file_ref_ok(ref: str, roots: Sequence[Path] | None) -> bool:
    return resolve_file_ref(ref, roots) is not None


def _parse_sources(value: Any, errors: list[dict[str, str]],
                   roots: Sequence[Path] | None) -> tuple[Source, ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        errors.append({"field": "sources", "reason": "必须是列表"})
        return ()
    if len(value) > _MAX_SOURCES:
        errors.append({"field": "sources", "reason": f"最多 {_MAX_SOURCES} 条（{len(value)}）"})
        return ()
    out: list[Source] = []
    seen_ids: set[str] = set()
    for index, item in enumerate(value):
        path = f"sources[{index}]"
        if not isinstance(item, dict):
            errors.append({"field": path, "reason": "必须是对象"})
            continue
        _reject_unknown(item, _SOURCE_KEYS, f"{path}.", errors)
        kind = item.get("kind")
        if not isinstance(kind, str) or kind not in SOURCE_KINDS:
            errors.append({"field": f"{path}.kind", "reason": f"可选值 {sorted(SOURCE_KINDS)}"})
            continue
        ref = item.get("ref")
        if not isinstance(ref, str) or not ref.strip():
            errors.append({"field": f"{path}.ref", "reason": "必须是非空字符串"})
            continue
        ref = ref.strip()
        if kind == "url":
            parts = urlsplit(ref)
            if parts.scheme not in ("http", "https") or not parts.netloc:
                errors.append({"field": f"{path}.ref", "reason": "必须是 http(s) 绝对地址"})
                continue
        elif kind == "text":
            if len(ref) > _MAX_TEXT_REF:
                errors.append({"field": f"{path}.ref",
                               "reason": f"超过 {_MAX_TEXT_REF} 字符上限"})
                continue
        elif kind == "kb":
            if len(ref) > _MAX_KB_REF:
                errors.append({"field": f"{path}.ref",
                               "reason": f"超过 {_MAX_KB_REF} 字符上限"})
                continue
        elif kind == "file" and not _file_ref_ok(ref, roots):
            errors.append({"field": f"{path}.ref",
                           "reason": "必须落在 allowed_source_roots 内（未配置则 file 源不可用）"})
            continue
        sid = item.get("id")
        if sid is None:
            sid = f"s{index + 1}"
        elif not isinstance(sid, str) or not _SOURCE_ID_RE.match(sid):
            errors.append({"field": f"{path}.id",
                           "reason": "字母数字下划线连字符，1 到 32 字符"})
            continue
        if sid in seen_ids:
            errors.append({"field": f"{path}.id", "reason": "同一 spec 内唯一"})
            continue
        seen_ids.add(sid)
        note = _text(item.get("note"), f"{path}.note", errors,
                     required=False, max_len=200)
        required = item.get("required", False)
        if not isinstance(required, bool):
            errors.append({"field": f"{path}.required", "reason": "必须是布尔值"})
            required = False
        out.append(Source(kind=kind, ref=ref, id=sid, note=note, required=required))
    return tuple(out)


def _parse_feedback(value: Any, errors: list[dict[str, str]]) -> tuple[str, ...]:
    """精修回路：调用方透传的改进指令（上次 verdict 失败项等）。"""
    if value is None:
        return ()
    if not isinstance(value, list):
        errors.append({"field": "feedback", "reason": "必须是字符串列表"})
        return ()
    if len(value) > _MAX_FEEDBACK_ITEMS:
        errors.append({"field": "feedback",
                       "reason": f"最多 {_MAX_FEEDBACK_ITEMS} 条（{len(value)}）"})
        return ()
    out: list[str] = []
    for index, item in enumerate(value):
        path = f"feedback[{index}]"
        if not isinstance(item, str):
            errors.append({"field": path, "reason": "必须是字符串"})
            continue
        text = item.strip()
        if not text:
            continue
        if len(text) > _MAX_FEEDBACK_CHARS:
            errors.append({"field": path,
                           "reason": f"超过 {_MAX_FEEDBACK_CHARS} 字符上限"})
            continue
        out.append(text)
    return tuple(out)


def _parse_revision_of(value: Any, errors: list[dict[str, str]]) -> str | None:
    """修订血缘：父 spec 的 spec_hash（`sha256:<64 hex>`）。"""
    if value is None:
        return None
    if not isinstance(value, str):
        errors.append({"field": "revision_of", "reason": "必须是字符串"})
        return None
    text = value.strip()
    if not _REVISION_RE.match(text):
        errors.append({"field": "revision_of",
                       "reason": "必须是父 spec 的 spec_hash（sha256:<64 hex>）"})
        return None
    return text


def _parse_output_name(value: Any, errors: list[dict[str, str]]) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        errors.append({"field": "output_name", "reason": "必须是字符串"})
        return None
    name = value.strip()
    if "/" in name or "\\" in name or ".." in name or not _OUTPUT_NAME_RE.match(name):
        errors.append({"field": "output_name",
                       "reason": "只允许字母数字与 . _ -，不得含路径分隔符或 .."})
        return None
    return name


def _parse_metadata(value: Any, errors: list[dict[str, str]]) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        errors.append({"field": "metadata", "reason": "必须是对象"})
        return {}
    if len(value) > _MAX_META_ITEMS:
        errors.append({"field": "metadata",
                       "reason": f"最多 {_MAX_META_ITEMS} 个键（{len(value)}）"})
        return {}
    clean: dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not _META_KEY_RE.match(key):
            errors.append({"field": "metadata",
                           "reason": "键只允许字母数字与 . _ -，1 到 64 字符"})
            continue
        if not isinstance(item, str):
            errors.append({"field": f"metadata.{key}", "reason": "值必须是字符串"})
            continue
        if len(item) > _MAX_META_VALUE:
            errors.append({"field": f"metadata.{key}",
                           "reason": f"超过 {_MAX_META_VALUE} 字符上限"})
            continue
        clean[key] = item
    return clean


def _strip_none(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _strip_none(item) for key, item in value.items() if item is not None}
    if isinstance(value, (list, tuple)):
        return [_strip_none(item) for item in value]
    return value


def spec_hash(payload: Any, *,
              allowed_source_roots: Sequence[Path] | None = None,
              available_formats: Sequence[str] | None = None) -> str:
    """规格指纹：规范化 JSON 的 sha256；不填默认值，同一写法恒定。"""
    parse_spec(payload, allowed_source_roots=allowed_source_roots,
               available_formats=available_formats)
    canonical = json.dumps(_strip_none(payload), sort_keys=True,
                           separators=(",", ":"), ensure_ascii=False)
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def parse_spec(payload: Any, *,
               allowed_source_roots: Sequence[Path] | None = None,
               available_formats: Sequence[str] | None = None,
               review_floor: str | None = None) -> DocumentSpec:
    """校验并规范化一份文档规格；失败抛 SpecValidationError（带点点字段路径）。

    `review_floor` 由装配层（CapabilityConfig）传入；缺省读环境下限。
    """
    errors: list[dict[str, str]] = []
    if not isinstance(payload, dict):
        raise SpecValidationError([{"field": "",
                                    "reason": f"规格必须是 JSON 对象，实际 {type(payload).__name__}"}])
    _reject_unknown(payload, _TOP_KEYS, "", errors)

    version = payload.get("schema_version")
    if not _is_int(version):
        errors.append({"field": "schema_version", "reason": "必填整数"})
    elif version not in (1, 2, 3, 4):
        errors.append({"field": "schema_version",
                       "reason": f"只认 1、2、3 或 4（实际 {version}）"})

    doc_type = payload.get("type")
    if not isinstance(doc_type, str):
        errors.append({"field": "type", "reason": "必填字符串"})
    elif doc_type not in DOC_TYPES:
        errors.append({"field": "type", "reason": f"未知文档类型；可选 {sorted(DOC_TYPES)}"})

    topic = _text(payload.get("topic"), "topic", errors, required=True, max_len=_MAX_TOPIC)
    title = _text(payload.get("title"), "title", errors, required=False, max_len=_MAX_TITLE)
    audience = _parse_audience(payload.get("audience"), errors)
    constraints = _parse_constraints(payload.get("constraints"), errors, available_formats)
    sources = _parse_sources(payload.get("sources"), errors, allowed_source_roots)

    review = payload.get("review", "auto")
    if not isinstance(review, str) or review not in REVIEWS:
        errors.append({"field": "review", "reason": f"可选值 {sorted(REVIEWS)}"})
        review = "auto"
    floor = review_floor if review_floor is not None else os.environ.get(REVIEW_FLOOR_ENV)
    if (floor or "").strip().lower() == "human":
        review = "human"

    output_name = _parse_output_name(payload.get("output_name"), errors)
    metadata = _parse_metadata(payload.get("metadata"), errors)
    feedback = _parse_feedback(payload.get("feedback"), errors)
    revision_of = _parse_revision_of(payload.get("revision_of"), errors)
    # 版本纪律：feedback 是 v2 字段（v4 为其超集），v1/v3 下显式拒绝
    if "feedback" in payload and version not in (2, 4):
        errors.append({"field": "feedback",
                       "reason": "仅 schema_version 2/4 支持（v1/v3 请省略）"})
    # max_refinements 是 v3 字段（v4 为其超集），v1/v2 下显式拒绝
    constraints_raw = payload.get("constraints") or {}
    if (isinstance(constraints_raw, dict)
            and "max_refinements" in constraints_raw
            and version not in (3, 4)):
        errors.append({"field": "constraints.max_refinements",
                       "reason": "仅 schema_version 3/4 支持（v1/v2 请省略）"})
    # revision_of 是 v4 字段
    if "revision_of" in payload and version != 4:
        errors.append({"field": "revision_of",
                       "reason": "仅 schema_version 4 支持（v1/v2/v3 请省略）"})

    if errors:
        raise SpecValidationError(errors)
    return DocumentSpec(
        type=str(doc_type), topic=str(topic),
        schema_version=int(version) if isinstance(version, int)
        and not isinstance(version, bool) else 1,
        title=title, audience=audience, constraints=constraints,
        sources=sources, review=str(review), output_name=output_name,
        metadata=metadata, feedback=feedback, revision_of=revision_of)

