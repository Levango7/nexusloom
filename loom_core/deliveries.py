"""交付账本 —— 每轮运行的持久化记录（结构化 JSON 落库）。

此前一轮流水线跑完，结构化结果只有两个去处：checkpoint 目录里的诊断报告
（`report_<id>.json`，不是交付物）和 task_queue 的 result_json（只在走队列
时才有）。CLI 直跑的产物没有任何可查询的持久记录。

本模块把"交付"变成账本：每次 run_plan 收尾（含失败）记一行，载荷是完整的
结构化 JSON（节点级状态/耗时/产物路径）。查询接口供 CLI / Admin API / 测试
判据读回。

存储：经 ``db_backend.resolve_backend`` 走 SQLite/Postgres 双方言，跟随
LOOM_STATE_DIR 隔离，测试互不污染。PG 由 ``LOOM_DATABASE_URL`` 或显式
``db_path`` 驱动。
"""
from __future__ import annotations

from typing import Any, cast

from artesian.fast_json import dumps as _fast_dumps
from artesian.fast_json import loads as _fast_loads

from . import state_paths
from .db_backend import resolve_backend
from .run_store import TERMINAL_STATUSES


def _remove_deliverable(output_path: str, identity: Any) -> None:
    """文件身份未变化时，删除账本指向的磁盘交付物（A6）。

    固定输出路径可能被后续运行覆盖；只按路径删会误删新产物。身份缺失
    或已变化时宁可保留文件。删除失败只记 warning，不拖垮维护循环。
    """
    import logging
    from pathlib import Path

    if not isinstance(identity, dict):
        logging.getLogger(__name__).warning(
            "[deliveries] 交付物缺少文件身份，跳过删除: %s", output_path)
        return
    path = Path(output_path)
    try:
        st = path.stat()
        current = {"device": st.st_dev, "inode": st.st_ino,
                   "size": st.st_size, "mtime_ns": st.st_mtime_ns}
        recorded = {key: int(identity[key])
                    for key in ("device", "inode", "size", "mtime_ns")}
    except (OSError, TypeError, ValueError, KeyError):
        return
    if current != recorded:
        logging.getLogger(__name__).warning(
            "[deliveries] 交付物已被替换或修改，跳过删除: %s", output_path)
        return
    try:
        path.unlink()
    except OSError as e:
        logging.getLogger(__name__).warning(
            "[deliveries] 删除过期交付物失败: %s (%s)", output_path, e)


class DeliveryLedger:
    """交付账本（SQLite/Postgres 双方言）。写入失败由调用方决定是否致命——钩子侧永远只警告。"""

    def __init__(self, db_path: str = ""):
        self._db_path = db_path or state_paths.store_path("deliveries.db")
        self._pool = resolve_backend(self._db_path, "deliveries.db")
        self._init_db()

    def _conn(self):
        """当前线程连接（pool 管理生命周期，不需手动关闭）。"""
        return self._pool.conn()

    def _init_db(self) -> None:
        # DDL 不可参数化；表名/列名/类型全为常量，不来自用户输入
        with self._pool.conn() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries "
                "(run_id TEXT PRIMARY KEY, pipeline TEXT NOT NULL, "
                "status TEXT NOT NULL, finished_at REAL NOT NULL DEFAULT 0, "
                "duration_sec REAL, output_path TEXT DEFAULT '', "
                "retention_until REAL, "
                "payload_json TEXT NOT NULL DEFAULT '{}')"  # nosec B608
            )
            self._pool.add_column_if_missing(
                conn, "deliveries", "retention_until", "REAL")

    def record(self, rec: dict[str, Any]) -> str:
        """记一行交付。以 rec["run_id"] 为主键，重复写入覆盖（幂等收尾）。

        用 ``INSERT OR IGNORE`` + ``UPDATE`` 而非 ``INSERT OR REPLACE``——
        后者不在 ``db_backend._translate`` 的方言翻译表里，PG 上会原样
        送达 psycopg 报错。先插入忽略冲突，再 UPDATE 覆写非键列，语义
        等价于 REPLACE 但双方言兼容。
        """
        run_id = str(rec.get("run_id") or "")
        if not run_id:
            raise ValueError("交付记录缺少 run_id")
        pipeline = str(rec.get("pipeline") or "")
        status = str(rec.get("status") or "")
        finished_at = float(rec.get("finished_at") or 0.0)
        duration = _as_float_or_none(rec.get("duration_sec"))
        output_path = str(rec.get("output_path") or "")
        retention_until = _as_float_or_none(rec.get("retention_until"))
        payload = _fast_dumps(rec)
        with self._pool.conn() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO deliveries "
                "(run_id, pipeline, status, finished_at, duration_sec, "
                " output_path, retention_until, payload_json) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (run_id, pipeline, status, finished_at, duration,
                 output_path, retention_until, payload))
            conn.execute(
                "UPDATE deliveries SET pipeline=?, status=?, finished_at=?, "
                "duration_sec=?, output_path=?, retention_until=?, "
                "payload_json=? WHERE run_id=?",
                (pipeline, status, finished_at, duration,
                 output_path, retention_until, payload, run_id))
        return run_id

    def get(self, run_id: str) -> dict[str, Any] | None:
        """按 run_id 读回完整结构化记录；没有则 None。"""
        row = self._pool.conn().execute(
            "SELECT payload_json FROM deliveries WHERE run_id = ?",
            (run_id,)).fetchone()
        if not row:
            return None
        return cast(dict[str, Any], _fast_loads(row[0]))

    def list(self, limit: int = 50) -> list[dict[str, Any]]:
        """最近的交付记录（按 finished_at 降序），返回完整载荷。"""
        limit = max(1, int(limit))
        rows = self._pool.conn().execute(
            "SELECT payload_json FROM deliveries "
            "ORDER BY finished_at DESC LIMIT ?", (limit,)).fetchall()
        return [cast(dict[str, Any], _fast_loads(r[0])) for r in rows]

    def previous_for_pipeline(
            self, pipeline: str, before_finished_at: float) -> dict[str, Any] | None:
        """同流水线在 ``before_finished_at`` 之前最近一次终态运行。

        A5 运行间差异的"上次"：按 pipeline 限定（不同流水线拓扑不同，
        跨流水线比较无意义），按 finished_at 降序取第一条终态记录。
        找不到 = None（首次运行 / 该流水线尚无终态运行）。
        """
        row = self._pool.conn().execute(
            "SELECT payload_json FROM deliveries "
            "WHERE pipeline = ? AND finished_at < ? AND status IN (?, ?, ?) "
            "ORDER BY finished_at DESC LIMIT 1",
            (pipeline, float(before_finished_at), *TERMINAL_STATUSES)).fetchone()
        if not row:
            return None
        return cast(dict[str, Any], _fast_loads(row[0]))

    def cleanup(self, retention_days: int = 0, max_runs: int = 0,
                now: float | None = None) -> int:
        """按保留期判据清理交付账本。返回删除行数。

        与 run_store.cleanup 同一双判据口径，且**同样只碰终态**
        （TERMINAL_STATUSES 自 run_store 引入，两处不得漂）：进行中的
        账本行一行都不删——活运行的观测面比过期记录更该留着。
        - retention_days > 0：删除 finished_at 早于 now - days*86400 的记录
        - max_runs > 0：只保留 finished_at 最新的 N 条终态记录，其余删除
        两个判据可同时生效（年龄判据在保留集内也适用）。

        A6 逐产物删除：``retention_until`` 已过期的行独立于年龄/数量
        判据被选中；磁盘文件还须通过写入时记录的身份核对，避免固定路径
        被后续运行覆盖后误删。**没有** ``retention_until`` 或文件身份的行
        （历史行 / 未配 deliverables_days）只删账本行、不碰磁盘——这是
        "清理过期记录"不意外外溢成"清理用户产物"的安全边界。
        """
        import time as _time
        now_ts = now if now is not None else _time.time()
        cutoff = now_ts - retention_days * 86400.0
        with self._pool.conn() as conn:
            # 候选先圈定终态行（与 run_store 同序），判删是三条判据的并集，
            # 再逐行 DELETE——走 db_backend 双方言（psycopg3 Connection 无
            # executemany），也避开 DELETE ... NOT IN (SELECT 自表) 的语义坑。
            rows = conn.execute(
                "SELECT run_id, finished_at, retention_until, output_path, "
                "payload_json FROM deliveries "
                "WHERE status IN (?, ?, ?) ORDER BY finished_at DESC",
                TERMINAL_STATUSES).fetchall()
            to_delete: list[tuple[str, float | None, str, str]] = []
            if max_runs > 0:
                to_delete += [(r[0], r[2], str(r[3] or ""), r[4])
                              for r in rows[max_runs:]]
            if retention_days > 0:
                to_delete += [(r[0], r[2], str(r[3] or ""), r[4])
                              for r in rows if float(r[1] or 0) < cutoff]
            for row in rows:
                expires = _as_float_or_none(row[2])
                if expires is not None and expires < now_ts:
                    to_delete.append((row[0], row[2], str(row[3] or ""), row[4]))
            deleted = 0
            expired_files: list[tuple[str, Any]] = []
            for rid, retention_until, output_path, payload_json in sorted(
                    set(to_delete), key=lambda t: t[0]):
                deleted += conn.execute(
                    "DELETE FROM deliveries WHERE run_id = ?", (rid,)).rowcount
                # 只删"写侧明确给了保留期且已过期"的产物。
                if retention_until is None:
                    continue
                try:
                    if float(retention_until) < now_ts and output_path:
                        try:
                            payload = _fast_loads(payload_json)
                        except (TypeError, ValueError):
                            payload = {}
                        identity = (payload.get("output_identity")
                                    if isinstance(payload, dict) else None)
                        expired_files.append((output_path, identity))
                except (TypeError, ValueError):
                    continue
        # 先提交账本删除，再碰磁盘：事务回滚时不会留下"行还在、文件没了"。
        for output_path, identity in expired_files:
            _remove_deliverable(output_path, identity)
        return deleted


def _as_float_or_none(value: Any) -> float | None:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None
