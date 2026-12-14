"""能力面状态文件 GC 入口（默认 dry-run）。

用法：
    python scripts/capability_gc.py --days 30            # 预览
    python scripts/capability_gc.py --days 30 --apply    # 真删
    python scripts/capability_gc.py --days 30 --json     # 机器可读

只清理 state_root()/capability/ 下的 *.json（spec/sources/refinements）。
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from loom_core.capability_gc import prune_capability_state  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="能力面状态清理（默认 dry-run）")
    parser.add_argument("--days", type=int, required=True,
                        help="保留天数（1..3650）")
    parser.add_argument("--apply", action="store_true",
                        help="真删；缺省只预览")
    parser.add_argument("--json", action="store_true", help="机器可读输出")
    args = parser.parse_args(argv)
    try:
        result = prune_capability_state(days=args.days, dry_run=not args.apply)
    except ValueError as exc:
        print(f"[capability-gc] {exc}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(result, ensure_ascii=False))
    else:
        mode = "APPLY" if args.apply else "DRY-RUN"
        print(f"[capability-gc] {mode} dir={result['directory']} "
              f"scanned={result['scanned']} deleted={len(result['deleted'])}")
        for name in result["deleted"]:
            print(f"  - {name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
