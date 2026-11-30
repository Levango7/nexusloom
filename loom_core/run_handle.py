"""`RunHandle` —— 一次运行的对外句柄（spec §6「API 原语」）。

为什么需要它：此前所有接口层（MCP `get_task`、Admin `GET /tasks/<id>`、MAOP 适配器）
都各写一份"从 task 对象拼载荷"的代码，而**产物**这一维根本没人拼得出——MAOP 只能
自己按节点名造伪 ID（`pipeline:<名>:step<n>:<agent>`），读的人拿不到"这次运行到底
产出了什么"。本模块把五件事收成一个原语：`status / wait / cancel / resume / artifacts`。

> spec 写的 `await` 是 Python 关键字，落地名为 `wait()`，语义不变。

句柄不是持久收据：它按 `task_id` 现取现拼。内存里没有就回落到持久队列读状态
（多机 worker / 重启后的场景），回落也只报状态、不假装拿得到产物与结果。
"""
from __future__ import annotations

import os
import time
from contextlib import nullcontext
from typing import Any

from .db_backend import is_postgres_dsn
from .envs import read as _env_read
from .pipeline import TaskStatus

#: 这些状态不会再自己变化，`wait()` 到此为止。PAUSED 算终态是因为它可能停在
#: 审批闸门前等人——把它当"还在跑"会让 wait() 挂到超时。
TERMINAL_STATUSES = frozenset({
    TaskStatus.DONE.value, TaskStatus.FAILED.value,
    TaskStatus.CANCELLED.value, TaskStatus.PAUSED.value,
})


class RunHandle:
    """按 task_id 取得的一次运行句柄（不持有 task 对象，每次读最新态）。"""

    def __init__(self, orch: Any, task_id: str):
        self._orch = orch
        self._task_id = str(task_id)

    # ─── 身份 ──────────────────────────────────────────

    @property
    def task_id(self) -> str:
        return self._task_id

    @property
    def task(self):
        """内存里的工作对象；不在内存（重启/别的机器）时为 None。"""
        getter = getattr(self._orch, "get_task", None)
        return getter(self._task_id) if callable(getter) else None

    # ─── RunStore 投影（Stage 2：内存只是缓存） ─────────

    def _store(self):
        """RunStore 读口；建不起来或读故障都给 None（没有开关，失败由健康检查报）。

        走 `orch.run_store()` 而不是自己 new：写侧那个实例已经建好，读侧另建一份
        会把"双写"变成"双读各连一个库文件"。
        """
        getter = getattr(self._orch, "run_store", None)
        if not callable(getter):
            return None
        try:
            return getter()
        except Exception:  # noqa: BLE001 —— 读口坏掉只降级，不把接口请求打 500
            return None

    def record(self) -> dict | None:
        """RunStore 里的运行投影；没有这条运行（或读不到）给 None。"""
        store = self._store()
        if store is None:
            return None
        try:
            rec = store.get_run(self._task_id)
        except Exception:  # noqa: BLE001
            return None
        return rec if isinstance(rec, dict) else None

    def nodes(self) -> list[dict]:
        """投影里的逐节点行；没有投影（或读不到）给空表。"""
        store = self._store()
        if store is None:
            return []
        try:
            rows = store.nodes(self._task_id)
        except Exception:  # noqa: BLE001
            return []
        return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []

    @property
    def principal(self) -> str:
        """这次运行的归属：内存 owner → 投影 principal → 空串。

        队列行的 `get()` 不出 principal（SELECT 里没有这列），所以不在这条链上；
        空串的语义与内存侧一致——"无身份世界/历史遗留"，具名 token 不可见。
        """
        task = self.task
        if task is not None:
            return str(getattr(task, "owner", "") or "")
        rec = self.record()
        return str((rec or {}).get("principal") or "")

    def exists(self) -> bool:
        """是否存在**可读的运行事实**：内存 / RunStore / 持久队列任一。

        刻意不把 `deliveries` 算进来：账本没有归属列，拿它判存在性再按 owner 过滤
        等于给越权探测留一条"有/无"的旁路；Stage 1 之前的老运行本来就不 backfill。
        """
        if self.task is not None:
            return True
        if self.record() is not None:
            return True
        queue = getattr(self._orch, "task_queue", None)
        if queue is None:
            return False
        try:
            row = queue.get(self._task_id)
        except Exception:  # noqa: BLE001
            return False
        # 只认队列真给出来的 dict：与 `status()` 同一条判法。替身/损坏的 store
        # 返回别的东西时不能当成"存在"，否则某个不存在的 id 会一路走到拼载荷。
        return isinstance(row, dict)

    # ─── status ────────────────────────────────────────

    def status(self) -> str:
        """状态字符串；内存缺失时依次读 RunStore、持久队列，都没有则 "unknown"。

        `task.status` 只读一次：并行腿随时可能推进它，读两遍就可能拿 A 的 `.value`
        判空、拿 B 的值返回。
        """
        task = self.task
        if task is not None:
            state = task.status
            return state.value if hasattr(state, "value") else str(state)
        rec = self.record()
        if rec is not None:
            return str(rec.get("status") or "unknown")
        queue = getattr(self._orch, "task_queue", None)
        row = queue.get(self._task_id) if queue is not None else None
        if isinstance(row, dict):
            return str(row.get("status") or "unknown")
        return "unknown"

    def is_terminal(self) -> bool:
        return self.status() in TERMINAL_STATUSES

    def projection(self) -> str:
        """这次运行的投影健康位：`complete` / `incomplete` / `legacy` / `unknown`。

        为什么要单独一个维度：`status()` 能回答"跑成什么样"是靠逐级回落的，回落本身
        会**掩盖**投影缺失。而且"投影里有一行"也不等于"投影是完整的"——终态盖章写失败
        时，`runs` 里那行会永远停在 `running`，队列却说 done。所以判据的顺序是：

        1. 队列行标了 `incomplete` → 就报 incomplete（**标记优先于"查得到行"**）；
        2. 否则 `runs` 里有这条运行 → complete（含仍在跑的）；
        3. 队列行标 `legacy` → 按设计没有投影（deprecated 兜底路径，不是故障）；
        4. 都说不清 → unknown（Stage 1 之前的老运行、只在场账本里、或 id 不存在）。

        队列之所以排在第一位：它是投影写不进去时**唯一还活着**的一行。
        """
        queue = getattr(self._orch, "task_queue", None)
        row = queue.get(self._task_id) if queue is not None else None
        marker = str(row.get("projection") or "") if isinstance(row, dict) else ""
        if marker == "incomplete":
            return "incomplete"
        if self.record() is not None:
            return "complete"
        if marker == "legacy":
            return "legacy"
        return "unknown"

    def wait(self, timeout: float | None = None, poll: float = 0.2) -> str:
        """阻塞到终态或超时，返回最后一次读到的状态。

        超时**不抛**：调用方要能区分"跑完了"与"我等多了"，所以判据是返回值 +
        `is_terminal()`，而不是异常。`timeout=None` 表示不设限。

        任务在内存里时 `poll` 只是字典读；不在内存时每轮是一次 SQLite 取行，
        默认 0.2s 就是把这条路径的开销钉住（多机 worker 下状态仍能从队列读到）。
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            current = self.status()
            if current in TERMINAL_STATUSES:
                return current
            if deadline is not None and time.monotonic() >= deadline:
                return current
            time.sleep(max(poll, 0.001))

    # ─── cancel / resume ───────────────────────────────

    def cancel(self) -> bool:
        """取消；引擎侧不接受（已完成/不存在）时如实返回 False。"""
        cancel = getattr(self._orch, "cancel", None)
        return bool(cancel(self._task_id)) if callable(cancel) else False

    def resume(self) -> bool:
        """从断点续跑。停在审批闸门上的任务由引擎拒绝，这里同样返回 False。"""
        resume = getattr(self._orch, "resume", None)
        return bool(resume(self._task_id)) if callable(resume) else False

    # ─── artifacts ─────────────────────────────────────

    def artifacts(self) -> list[dict]:
        """本次运行的产出清单：逐节点产物 + 落盘交付物。

        只报**引擎确实记下来的东西**：节点成功写回的结构化产物（`TaskNode.result`
        的键），以及声明 `WRITES_OUTPUT` 的节点挂到任务上的交付物路径。
        不猜节点名、不造伪 ID——那正是本原语要替掉的旧做法。

        内存里没有这一运行（被 `_trim_task_history` 淘汰的老任务）时，先读 RunStore
        的逐节点投影；投影也没有才回落到交付账本，见 `_artifacts_without_task`。
        """
        task = self.task
        if task is None:
            return self._artifacts_without_task()
        items: list[dict] = []
        for name, node in (getattr(task, "dag_nodes", None) or {}).items():
            result = getattr(node, "result", None)
            if not isinstance(result, dict) or not result:
                continue
            items.append({
                "kind": "artifact",
                "node": str(name),
                "keys": sorted(str(k) for k in result),
                "status": str(getattr(node, "status", "") or ""),
            })
        path = str(getattr(task, "output_path", "") or "")
        if path:
            items.append({"kind": "deliverable", "node": "", "path": path,
                          "bytes": _size_of(path)})
        return items

    def _artifacts_without_task(self) -> list[dict]:
        """淘汰后的产物清单：逐节点键读投影，交付物路径仍只有账本有。

        两处取的都是"引擎确实记过的东西"：投影的 `artifact_keys_json` 与账本的
        `output_path`。投影里没有这条运行（RunStore 关掉 / Stage 1 之前的老运行）
        时整体退回账本——与 Stage 1 之前的降级形态一致。
        """
        nodes = self.nodes()
        if not nodes:
            return self._artifacts_from(self._ledger_record())
        items: list[dict] = []
        for node in nodes:
            keys = node.get("artifact_keys") or []
            if not keys:
                continue
            items.append({
                "kind": "artifact",
                "node": str(node.get("node", "")),
                "keys": sorted(str(k) for k in keys),
                "status": str(node.get("status", "") or ""),
            })
        rec = self._ledger_record()
        path = str((rec or {}).get("output_path") or "")
        if path:
            items.append({"kind": "deliverable", "node": "", "path": path,
                          "bytes": _size_of(path)})
        return items

    def _ledger_record(self) -> dict | None:
        """交付账本里这一 run 的记录；库或行不存在给 None。

        刻意**不**因为读一次就建库：`DeliveryLedger()` 构造时会 mkdir + 建表，
        那会让"查一个从没跑过的 id"在磁盘上留下副作用。
        """
        from pathlib import Path

        from . import state_paths
        from .deliveries import DeliveryLedger

        dsn = (_env_read("DATABASE_URL") or "").strip()
        if not is_postgres_dsn(dsn):
            db = dsn or state_paths.store_path("deliveries.db")
            if not Path(db).exists():
                return None
        try:
            ledger = DeliveryLedger()
            try:
                return ledger.get(self._task_id)
            finally:
                ledger._pool.close()
        except Exception:  # noqa: BLE001 —— 读口坏掉只降级，不把接口请求打 500
            # 读不动账本 ≠ 没有产物；但也不该把整条接口请求打飞。给 None 让
            # 调用方退回"只有状态"的降级形态（status() 仍走持久队列）。
            return None

    @staticmethod
    def _artifacts_from(rec: dict | None) -> list[dict]:
        """账本记录 → 与内存态逐字段同形的清单（两边不一致就是两个来源在漂移）。"""
        if not isinstance(rec, dict):
            return []
        items: list[dict] = []
        for node in rec.get("nodes") or []:
            keys = node.get("artifact_keys") or []
            if not keys:
                continue
            items.append({
                "kind": "artifact",
                "node": str(node.get("node", "")),
                "keys": sorted(str(k) for k in keys),
                "status": str(node.get("status", "") or ""),
            })
        path = str(rec.get("output_path") or "")
        if path:
            items.append({"kind": "deliverable", "node": "", "path": path,
                          "bytes": _size_of(path)})
        return items

    # ─── 载荷 ──────────────────────────────────────────

    def to_dict(self) -> dict:
        """接口层共享的状态载荷（字段名沿用各接口已有键，只增不改）。"""
        task = self.task
        out: dict[str, Any] = {
            "task_id": self.task_id,
            "id": self.task_id,
            "status": self.status(),
            "terminal": self.is_terminal(),
            "projection": self.projection(),
        }
        if task is None:
            # 内存只是缓存：先由 RunStore 投影回答；投影里没有（Stage 1 之前的老运行）
            # 才回落到交付账本。两边都没有的（节点 result 正文本就从不落盘，见 Stage 1
            # 的边界）不编。
            run = self.record()
            if run is not None:
                out.update({
                    "pipeline": str(run.get("workflow") or ""),
                    "principal": str(run.get("principal") or ""),
                    "started_at": run.get("started_at") or None,
                    "finished_at": run.get("finished_at") or None,
                    "error": str(run.get("error") or "") or None,
                    "cost_usd": float(run.get("cost_usd") or 0.0),
                    "quality_score": float(run.get("quality_score") or 0.0),
                    "artifacts": self.artifacts(),
                    "nodes": self.nodes(),
                    "source": "runstore",
                })
                return out
            rec = self._ledger_record()
            out["pipeline"] = str((rec or {}).get("pipeline") or "")
            out["error"] = str((rec or {}).get("error") or "") or None
            out["artifacts"] = self._artifacts_from(rec)
            out["source"] = "deliveries" if rec is not None else "none"
            return out
        out["pipeline"] = getattr(task, "pipeline_name", "")
        out["progress"] = int(getattr(task, "progress", 0) or 0)
        out["error"] = getattr(task, "error", "") or None
        out["result"] = self._copy_result(task)
        out["artifacts"] = self.artifacts()
        out["awaiting_approval"] = (dict(task.awaiting_approval)
                                    if getattr(task, "awaiting_approval", None) else None)
        out["approvals"] = [dict(a) for a in (getattr(task, "approvals", None) or [])]
        out["source"] = "memory"
        return out

    @staticmethod
    def _copy_result(task) -> dict:
        # 必须持 result_lock：并行腿在 as_completed 里逐节点写 task.result，
        # 无锁拷贝会撞上 dict 并发变更（RuntimeError: dictionary changed size）
        lock = getattr(task, "result_lock", None)
        with (lock if lock is not None else nullcontext()):
            return dict(getattr(task, "result", {}) or {})


def _size_of(path: str) -> int:
    """交付物字节数；读不到（已删/无权限）报 -1 而不是省略这条产物。"""
    try:
        return os.path.getsize(path)
    except OSError:
        return -1
