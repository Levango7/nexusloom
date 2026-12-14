"""能力面宿主装配：把散落的接缝收敛成一份 `CapabilityConfig`。

宿主（装配层）只需填 `orch.config["capability"]` 这一处：

    capability:
      default_pipeline: docgen
      type_pipelines: {report: demo}
      allowed_source_roots: ["/srv/sources"]
      available_formats: [md, docx]
      review_floor: auto | human

读取优先级（与既有行为对齐）：
- 源根：显式参数 > orch.config > `LOOM_CAPABILITY_SOURCE_ROOTS`（pathsep）
- 审阅下限：orch.config > `LOOM_CAPABILITY_REVIEW_FLOOR` > auto
- 路由表：orch.config 覆盖全局 `TYPE_PIPELINES`（后者由能力面模块维护）
"""
from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from .capability import REVIEW_FLOOR_ENV, REVIEWS
from .capability_sources import resolve_source_roots


def _merge_pipelines(base: Mapping[str, str] | None,
                     extra: object) -> dict[str, str]:
    merged: dict[str, str] = dict(base or {})
    if isinstance(extra, Mapping):
        for key, value in extra.items():
            if (isinstance(key, str) and isinstance(value, str)
                    and key.strip() and value.strip()):
                merged[key.strip()] = value.strip()
    return merged


def _format_tuple(value: object) -> tuple[str, ...] | None:
    if not isinstance(value, (list, tuple)):
        return None
    items = tuple(str(item).strip() for item in value
                  if isinstance(item, str) and item.strip())
    return items or None


@dataclass(frozen=True)
class CapabilityConfig:
    """能力面装配的单一入口（宿主只填这一份）。"""

    default_pipeline: str = "docgen"
    type_pipelines: Mapping[str, str] = field(default_factory=dict)
    allowed_source_roots: tuple[Path, ...] = ()
    available_formats: tuple[str, ...] | None = None
    review_floor: str = "auto"

    @classmethod
    def from_orch(cls, orch: object, *,
                  explicit_roots: Sequence[str | Path] | None = None,
                  base_pipelines: Mapping[str, str] | None = None,
                  ) -> CapabilityConfig:
        config = getattr(orch, "config", None)
        getter = getattr(config, "get", None)
        data = getter("capability", {}) if callable(getter) else {}
        data = data if isinstance(data, dict) else {}

        if explicit_roots is not None:
            roots = tuple(Path(str(p).strip()) for p in explicit_roots
                          if str(p).strip())
        else:
            raw_roots = data.get("allowed_source_roots")
            roots = ()
            if isinstance(raw_roots, (list, tuple)):
                roots = tuple(Path(str(p).strip()) for p in raw_roots
                              if isinstance(p, str) and p.strip())
            if not roots:
                roots = tuple(resolve_source_roots())

        floor = data.get("review_floor")
        if not isinstance(floor, str) or floor.strip().lower() not in REVIEWS:
            floor = os.environ.get(REVIEW_FLOOR_ENV, "auto")
        floor = str(floor).strip().lower()
        if floor not in REVIEWS:
            floor = "auto"

        default_pipeline = data.get("default_pipeline")
        if not isinstance(default_pipeline, str) or not default_pipeline.strip():
            # 兼容旧装配：顶层 config["default_pipeline"] 仍是合法来源。
            legacy = getter("default_pipeline") if callable(getter) else None
            default_pipeline = legacy if isinstance(legacy, str) else ""
        if not default_pipeline.strip():
            default_pipeline = "docgen"

        return cls(
            default_pipeline=default_pipeline.strip(),
            type_pipelines=_merge_pipelines(base_pipelines,
                                            data.get("type_pipelines")),
            allowed_source_roots=roots,
            available_formats=_format_tuple(data.get("available_formats")),
            review_floor=floor,
        )
