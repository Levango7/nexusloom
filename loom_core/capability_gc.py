"""能力面状态文件 GC（spec / sources / refinements）。

`state_root()/capability/` 下的三件套按 job 落盘、v1 无自动过期：
- `<job>.json`               提交时的原始 spec（结果端点依赖）
- `<job>.sources.json`       源物化报告
- `<job>.refinements.json`   精修回路轮次

本模块提供运维侧有界清理：按 mtime 删早于 cutoff 的目录直属 `*.json`；
不递归、不碰 `.tmp`。默认 dry-run 由调用方显式选择（CLI 缺省只预览）。
"""
from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from .state_paths import state_root

MAX_DAYS = 3650


def prune_capability_state(*, days: int, now: float | None = None,
                           directory: Path | None = None,
                           dry_run: bool = False) -> dict[str, Any]:
    """删除 mtime 早于 `now - days*86400` 的能力面状态文件。

    返回 `{scanned, deleted, kept, dry_run, directory}`。
    `days` 必须是 1..3650（0 会删光，禁止）。
    """
    if (not isinstance(days, int) or isinstance(days, bool)
            or not 1 <= days <= MAX_DAYS):
        raise ValueError(f"days 必须是 1..{MAX_DAYS} 的整数")
    base = Path(directory) if directory is not None else state_root() / "capability"
    cutoff = (time.time() if now is None else now) - days * 86400
    deleted: list[str] = []
    scanned = 0
    if not base.is_dir():
        return {"scanned": 0, "deleted": [], "kept": 0, "dry_run": dry_run,
                "directory": str(base)}
    for path in sorted(base.glob("*.json")):
        if not path.is_file() or path.name.endswith(".tmp"):
            continue
        scanned += 1
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if mtime >= cutoff:
            continue
        if not dry_run:
            try:
                path.unlink()
            except OSError:
                continue
        deleted.append(path.name)
    return {"scanned": scanned, "deleted": deleted,
            "kept": scanned - len(deleted), "dry_run": dry_run,
            "directory": str(base)}
