"""LoomClient — nexusloom Admin API 的 Python 客户端 SDK（产品评审 A7）。

零第三方依赖（stdlib urllib），装完即用：

    from loom_core import LoomClient

    client = LoomClient("http://127.0.0.1:8910", token="...")   # 或 api_key=...
    resp = client.submit(query="写一篇 Git rebase 指南", pipeline="docgen")
    client.wait(resp["task_id"], timeout=300)                    # 轮询到终态
    client.approve(resp["task_id"], note="放行")

信任模型（刻意不做 URL 校验的原因）：`base_url` 与 Bearer 凭证同属调用方的
部署配置，调用者即请求发起者——SDK 不做协议/主机/IP 白名单，否则默认的
`127.0.0.1:8910` 本机形态与局域网部署都被误伤。若上层应用要把**用户输入**
拼进 base_url，那是上层自己的输入校验责任（拼接出的 URL 会把凭证带过去）。

与 OpenAPI spec 同源：本模块 `_ROUTES` 登记每个公开方法的 (method, path)，
测试 `tests/test_client_sdk.py` 把它们逐一对照 `generate_spec()["paths"]`——
spec 与实现只改一边会红，这是"同源"承诺的机器判据而不是文档宣称。
"""
from __future__ import annotations

import asyncio
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from typing import Any, cast
from urllib.parse import quote, urlencode

__all__ = [
    "LoomClient", "AsyncLoomClient", "LoomError", "LoomTimeoutError", "LoomTaskError", "LoomApprovalRequired",
]

#: `wait()` 认的终态三件套。`paused` 不在其中——它等人审批，不是运行结束；
#: 把它算成终态会让"等审批的任务"在 wait 里静默提前返回。
TERMINAL_STATUSES = frozenset({"done", "failed", "cancelled"})


class _NoCrossOriginAuthRedirect(urllib.request.HTTPRedirectHandler):
    """跨源重定向剥离 Authorization（同源保留）。

    urllib 默认把请求头原样带到重定向目标——服务端一处开放 30x 就能把 Bearer
    发到别的主机。只在 scheme/host/port 三者全同（同源）时继续带凭证，否则
    跟随重定向但去掉 Authorization；正常同源跳转（如尾斜杠补全）不受影响。
    """

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: N802
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is None:
            return None
        old = urllib.parse.urlsplit(req.full_url)
        nw = urllib.parse.urlsplit(newurl)
        if (old.scheme, old.hostname, old.port) != (nw.scheme, nw.hostname, nw.port):
            new.remove_header("Authorization")
        return new


class LoomError(RuntimeError):
    """HTTP 层错误。`status` 是服务端状态码；`body` 是响应 JSON（解不动时给 {"raw": ...}）。"""

    def __init__(self, status: int, body, message: str | None = None):
        self.status = status
        self.body = body
        super().__init__(message or f"HTTP {status}: {body}")


class LoomTimeoutError(LoomError):
    """`wait()` 轮询超时：任务还没进终态。status=0 表示"没拿到终态"，不是 HTTP 错误码。"""


class LoomTaskError(LoomError):
    """`generate()` 的任务终态失败；保留 task_id、task_status 与最后一次快照。"""

    def __init__(self, task_id: str, task_status: str, body: dict):
        self.task_id = task_id
        self.task_status = task_status
        super().__init__(0, body, f"任务 {task_id} 以 {task_status or '未知'} 状态结束")


class LoomApprovalRequired(LoomTaskError):
    """`generate()` 遇到人工审批门：调用方未显式提供审批回调。"""


#: 公开方法 → (method, path template)。测试对照 generate_spec()["paths"]；
#: 新增方法忘了登记 spec（或 spec 加了端点没在 SDK 露面）都会被门禁抓住。
_ROUTES: dict[str, tuple[str, str]] = {
    "health": ("GET", "/health"),
    "submit": ("POST", "/api/tasks"),
    "run_workflow": ("POST", "/api/workflows/{name}/runs"),
    "submit_capability": ("POST", "/api/capability/document"),
    "capability_result": ("GET", "/api/capability/document/{job_id}"),
    "cancel_capability": ("POST", "/api/capability/document/{job_id}/cancel"),
    "status": ("GET", "/tasks/{task_id}"),
    "wait": ("GET", "/tasks/{task_id}"),
    "artifacts": ("GET", "/tasks/{task_id}"),
    "cancel": ("POST", "/tasks/{task_id}/cancel"),
    "pause": ("POST", "/tasks/{task_id}/pause"),
    "resume": ("POST", "/tasks/{task_id}/resume"),
    "rerun": ("POST", "/tasks/{task_id}/rerun"),
    "approve": ("POST", "/tasks/{task_id}/approve"),
    "reject": ("POST", "/tasks/{task_id}/reject"),
    "approvals": ("GET", "/api/approvals"),
    "deliveries": ("GET", "/api/deliveries"),
    "delivery": ("GET", "/api/deliveries/{run_id}"),
    "download": ("GET", "/api/deliveries/{run_id}/download"),
    "locks": ("GET", "/api/locks"),
}


def routes() -> dict[str, tuple[str, str]]:
    """SDK 用到的路由表（method, path template）——供测试与文档工具对照 spec。"""
    return dict(_ROUTES)


class LoomClient:
    """nexusloom Admin API 客户端。

    凭证二选一（都给时 token 优先）：
    - `token`：tokens.yaml 里的具名凭证（Bearer）；
    - `api_key`：ADMIN_API_KEY 全局口令（Bearer）。
    两者都不给时走服务端"本机信任"——只有回环地址免鉴权，远程一律 401。
    """

    def __init__(self, base_url: str = "http://127.0.0.1:8910",
                 api_key: str = "", token: str | None = None,
                 timeout: float = 30.0, retries: int = 0,
                 backoff: float = 0.5):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._retries = max(0, int(retries))
        self._backoff = max(0.0, float(backoff))
        headers = {"Accept": "application/json"}
        bearer = token or api_key
        if bearer:
            headers["Authorization"] = f"Bearer {bearer}"
        self._headers = headers
        self._opener = urllib.request.build_opener(_NoCrossOriginAuthRedirect())

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None,
                 timeout: float = 30.0, retries: int = 0,
                 backoff: float = 0.5) -> LoomClient:
        """从统一运行时配置创建客户端；`env` 仅用于测试/嵌入方显式传入。"""
        source = os.environ if env is None else env
        base_url = source.get("LOOM_RUNTIME_URL") or "http://127.0.0.1:8910"
        token = source.get("LOOM_RUNTIME_API_KEY") or source.get("ADMIN_API_KEY") or None
        return cls(base_url=base_url, token=token, timeout=timeout,
                   retries=retries, backoff=backoff)

    # ── 传输层 ──────────────────────────────────────────────────────

    def _request(self, method: str, path: str, *, body=None, params=None,
                 binary: bool = False, max_bytes: int | None = None) -> Any:
        url = self.base_url + path
        if params:
            clean = {k: v for k, v in params.items() if v is not None}
            if clean:
                url = f"{url}?{urlencode(clean)}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = dict(self._headers)
        if data is not None:
            headers["Content-Type"] = "application/json"
        # 重试语义：只对 GET（幂等只读面）重试连接失败与 5xx；POST 永不重试——
        # 提交类重放会产生第二次运行，SDK 不在传输层替调用方做这个决定。
        attempt = 0
        while True:
            req = urllib.request.Request(url, data=data, method=method, headers=headers)
            try:
                with self._opener.open(req, timeout=self.timeout) as resp:
                    if binary:
                        limit = max_bytes
                        buf: list[bytes] = []
                        total = 0
                        while True:
                            chunk = resp.read(65536)
                            if not chunk:
                                break
                            total += len(chunk)
                            if limit is not None and total > limit:
                                raise LoomError(0, {"error": "response exceeds max_bytes", "max_bytes": limit})
                            buf.append(chunk)
                        return b"".join(buf)
                    raw = resp.read()
                    if not raw:
                        return {}
                    try:
                        parsed: dict = json.loads(raw.decode("utf-8"))
                        return parsed
                    except ValueError:
                        return {"raw": raw.decode("utf-8", errors="replace")}
            except urllib.error.HTTPError as e:
                raw = e.read()
                try:
                    payload = json.loads(raw.decode("utf-8"))
                except ValueError:
                    payload = {"raw": raw.decode("utf-8", errors="replace")}
                if not (method == "GET" and e.code >= 500 and attempt < self._retries):
                    raise LoomError(e.code, payload) from None
            except urllib.error.URLError:
                if not (method == "GET" and attempt < self._retries):
                    raise
            attempt += 1
            time.sleep(min(self._backoff * (2 ** (attempt - 1)), 8.0))

    def _get(self, path: str, params=None) -> dict:
        return cast(dict, self._request("GET", path, params=params))

    def _post(self, path: str, body=None) -> dict:
        return cast(dict, self._request("POST", path, body=body if body is not None else {}))

    # ── 健康 ────────────────────────────────────────────────────────

    def health(self) -> dict:
        """服务健康（免鉴权端点，监控探针同款）。"""
        return self._get("/health")

    # ── 提交 ────────────────────────────────────────────────────────

    def submit(self, query: str | None = None, inputs: dict | None = None,
               pipeline: str | None = None, title: str | None = None,
               wait: bool = False, output: str | None = None) -> dict:
        """提交任务。`query`（自由文本）与 `inputs`（类型化载荷）至少给一个。

        本地先判再发——缺载荷直接 ValueError，不浪费一次 HTTP 往返；
        服务端的 anyOf 语义与 OpenAPI 的 TaskSubmit schema 同一条口径。
        """
        if query is None and inputs is None:
            raise ValueError("query 或 inputs 至少给一个")
        body: dict = {}
        if query is not None:
            body["query"] = query
        if inputs is not None:
            body["inputs"] = inputs
        if pipeline is not None:
            body["pipeline"] = pipeline
        if title is not None:
            body["title"] = title
        if wait:
            body["wait"] = True
        if output is not None:
            body["output"] = output
        return self._post("/api/tasks", body)

    def generate(self, query: str | None = None, inputs: dict | None = None,
                 pipeline: str | None = None, title: str | None = None,
                 output: str | None = None, timeout: float = 300.0,
                 poll_interval: float = 1.0,
                 approval_handler: Callable[[dict], str] | None = None) -> dict:
        """一次提交并等待成品；done 返回快照，失败/审批等待抛结构化异常。

        `approval_handler` 接收暂停快照，返回 "approve" 或 "reject"。未提供时，
        人工审批门立即抛 `LoomApprovalRequired`，绝不替调用方静默批准。
        """
        submitted = self.submit(query=query, inputs=inputs, pipeline=pipeline,
                                title=title, wait=False, output=output)
        task_id = str(submitted.get("task_id") or "")
        if not task_id:
            raise LoomError(0, submitted, "提交响应缺少 task_id")
        deadline = time.monotonic() + timeout
        while True:
            data = self.status(task_id)
            status = str(data.get("status") or "")
            if status == "done":
                return data
            if status in TERMINAL_STATUSES:
                raise LoomTaskError(task_id, status, data)
            if status == "paused" and data.get("awaiting_approval"):
                if approval_handler is None:
                    raise LoomApprovalRequired(task_id, status, data)
                action = approval_handler(data)
                if action == "approve":
                    self.approve(task_id)
                elif action == "reject":
                    self.reject(task_id)
                else:
                    raise ValueError("approval_handler 必须返回 'approve' 或 'reject'")
            if time.monotonic() >= deadline:
                raise LoomTimeoutError(
                    0, {"task_id": task_id, "status": status},
                    f"等待 {task_id} 终态超时（{timeout:.0f}s，当前 {status or '未知'}）")
            time.sleep(min(poll_interval, max(0.0, deadline - time.monotonic())))

    def run_workflow(self, pipeline: str, inputs: dict,
                     wait: bool = False, output: str | None = None) -> dict:
        """通用提交口：按流水线 `pipeline.inputs` 声明校验载荷后开一次运行。

        与 `submit` 的差别只在载荷形状——没有 query 语义，声明了 inputs 的
        流水线共用同一份契约；非法载荷 400 且错误带字段名。
        """
        body: dict = {"inputs": inputs}
        if wait:
            body["wait"] = True
        if output is not None:
            body["output"] = output
        return self._post(f"/api/workflows/{pipeline}/runs", body)

    # ── 能力面（DocumentSpec → DocumentResult，契约见 docs/capability-spec.md）──

    def submit_capability(self, spec: dict, *, wait: bool = False) -> dict:
        """提交一份 DocumentSpec，返回 `{job_id, spec_hash, waited}`。

        校验失败抛 `LoomError`（status=400，body.fields 定位到字段）。
        """
        return self._post("/api/capability/document",
                          {"spec": spec, "wait": bool(wait)})

    def capability_result(self, job_id: str) -> dict:
        """取回 DocumentResult 投影（只对终态 / 审批等待态生效）。

        未终态时服务端回 409（`LoomError.status == 409`，body 带当前 status）——
        宿主应先轮询 `/tasks/<id>`（`status()`/`wait()`）再取结果。
        """
        return self._get(f"/api/capability/document/{job_id}")

    def cancel_capability(self, job_id: str) -> dict:
        """取消能力面作业（按作用域；已终态幂等返回 `cancelled=false`）。"""
        return self._post(f"/api/capability/document/{job_id}/cancel")

    # ── 状态 ────────────────────────────────────────────────────────

    def status(self, task_id: str) -> dict:
        """单任务详情（含结果、输出内容、DAG 视图、审批等待态、产物清单）。"""
        return self._get(f"/tasks/{task_id}")

    def wait(self, task_id: str, timeout: float = 300.0,
             poll_interval: float = 1.0) -> dict:
        """轮询到终态（done/failed/cancelled）并返回最后一次 status 快照。

        `paused` 不算终态——等审批的任务会等到超时并抛 LoomTimeoutError，
        这正是调用方该看到的行为（"还在等人审"和"已经结束"是两件事）。
        """
        deadline = time.monotonic() + timeout
        while True:
            data = self.status(task_id)
            status = str(data.get("status") or "")
            if status in TERMINAL_STATUSES:
                return data
            if time.monotonic() >= deadline:
                raise LoomTimeoutError(
                    0, {"task_id": task_id, "status": status},
                    f"等待 {task_id} 终态超时（{timeout:.0f}s，当前 {status or '未知'}）")
            time.sleep(min(poll_interval, max(0.0, deadline - time.monotonic())))

    def artifacts(self, task_id: str) -> list:
        """产物清单（RunHandle.artifacts 单源：kind=artifact 带 node+keys，
        kind=deliverable 带 path+bytes）。"""
        return self.status(task_id).get("artifacts") or []

    # ── 生命周期 ────────────────────────────────────────────────────

    def cancel(self, task_id: str) -> dict:
        return self._post(f"/tasks/{task_id}/cancel")

    def pause(self, task_id: str) -> dict:
        return self._post(f"/tasks/{task_id}/pause")

    def resume(self, task_id: str) -> dict:
        return self._post(f"/tasks/{task_id}/resume")

    def rerun(self, task_id: str) -> dict:
        return self._post(f"/tasks/{task_id}/rerun")

    # ── 审批 ────────────────────────────────────────────────────────

    def approve(self, task_id: str, note: str = "") -> dict:
        """审批放行。只受理"审批等待中"的任务——不在等待中时服务端 409，
        审计里不会出现无中生有的决策。"""
        return self._post(f"/tasks/{task_id}/approve", {"note": note})

    def reject(self, task_id: str, reason: str = "") -> dict:
        """审批驳回（驳回=终止；原因进任务 error 与审计）。"""
        return self._post(f"/tasks/{task_id}/reject", {"reason": reason})

    def approvals(self) -> list:
        """待批收件箱（跨运行、跨重启）。非 admin 只看自己的待办。"""
        return self._get("/api/approvals").get("approvals") or []

    # ── 交付账本 / 锁巡检（只读）─────────────────────────────────────

    def deliveries(self, limit: int = 50) -> list:
        """最近交付（finished_at 降序；上限 200）。"""
        return self._get("/api/deliveries", {"limit": limit}).get("deliveries") or []

    def delivery(self, run_id: str) -> dict:
        """单次交付的整条结构化载荷（含逐节点历史与健康位）。"""
        payload: dict = self._get(f"/api/deliveries/{run_id}")
        delivery: dict = payload["delivery"]
        return delivery

    def download(self, run_id: str, max_bytes: int | None = 64 * 1024 * 1024) -> bytes:
        """单次交付的产物文件本体（attachment 字节流）。

        越界口径在服务端钉死：文件路径只取账本 output_path，客户端没有任何
        能影响文件选择的输入；越权与不存在同返 404（与明细同裁决）。
        传输复用 `_request` 的既有请求点（binary=True 跳过 JSON 解析），
        不新增请求入口；`max_bytes` 默认 64 MiB，超限抛 LoomError 而不是
        无限读入内存（嵌入方进程不该被超大响应打满）。
        """
        safe_id = quote(run_id, safe="")
        return cast(bytes, self._request(
            "GET", f"/api/deliveries/{safe_id}/download",
            binary=True, max_bytes=max_bytes))

    def locks(self, pipeline: str | None = None) -> list:
        """锁漂移巡检：当前流水线 YAML vs 当前锁文件对不对得上。

        口径是"现在这两份文件"——不是"某次运行时用的锁对不对"。运行时的锁指纹看
        `delivery(run_id)` 的 `topology_hash` / `config_hashes`（v3.15.0 起随交付记录
        落库），两者别混。
        """
        return self._get("/api/locks", {"pipeline": pipeline} if pipeline else None
                         ).get("pipelines") or []


class AsyncLoomClient:
    """异步面：用 `asyncio.to_thread` 包同步客户端，方法表与 `LoomClient` 同源。

    不开第二条实现路径——传输、错误模型、语义边界全部复用同步面；异步调用方
    拿到的是可 await 的 API，不是被线程池语义重新解释过的另一套行为。
    """

    def __init__(self, base_url: str = "http://127.0.0.1:8910",
                 api_key: str = "", token: str | None = None,
                 timeout: float = 30.0, retries: int = 0,
                 backoff: float = 0.5):
        self._sync = LoomClient(base_url=base_url, api_key=api_key,
                                token=token, timeout=timeout,
                                retries=retries, backoff=backoff)

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None,
                 timeout: float = 30.0, retries: int = 0,
                 backoff: float = 0.5) -> AsyncLoomClient:
        client = cls(timeout=timeout, retries=retries, backoff=backoff)
        client._sync = LoomClient.from_env(env, timeout, retries=retries, backoff=backoff)
        return client

    async def health(self) -> dict:
        return await asyncio.to_thread(self._sync.health)

    async def submit(self, query: str | None = None, inputs: dict | None = None,
                     pipeline: str | None = None, title: str | None = None,
                     wait: bool = False, output: str | None = None) -> dict:
        return await asyncio.to_thread(
            self._sync.submit, query=query, inputs=inputs, pipeline=pipeline,
            title=title, wait=wait, output=output)

    async def generate(self, query: str | None = None, inputs: dict | None = None,
                       pipeline: str | None = None, title: str | None = None,
                       output: str | None = None, timeout: float = 300.0,
                       poll_interval: float = 1.0,
                       approval_handler: Callable[[dict], str] | None = None) -> dict:
        return await asyncio.to_thread(
            self._sync.generate, query=query, inputs=inputs, pipeline=pipeline,
            title=title, output=output, timeout=timeout,
            poll_interval=poll_interval, approval_handler=approval_handler)

    async def run_workflow(self, pipeline: str, inputs: dict,
                           wait: bool = False, output: str | None = None) -> dict:
        return await asyncio.to_thread(
            self._sync.run_workflow, pipeline, inputs, wait=wait, output=output)

    async def submit_capability(self, spec: dict, *, wait: bool = False) -> dict:
        return await asyncio.to_thread(
            self._sync.submit_capability, spec, wait=wait)

    async def capability_result(self, job_id: str) -> dict:
        return await asyncio.to_thread(self._sync.capability_result, job_id)

    async def cancel_capability(self, job_id: str) -> dict:
        return await asyncio.to_thread(self._sync.cancel_capability, job_id)

    async def status(self, task_id: str) -> dict:
        return await asyncio.to_thread(self._sync.status, task_id)

    async def wait(self, task_id: str, timeout: float = 300.0,
                   poll_interval: float = 1.0) -> dict:
        return await asyncio.to_thread(self._sync.wait, task_id,
                                       timeout=timeout, poll_interval=poll_interval)

    async def artifacts(self, task_id: str) -> list:
        return await asyncio.to_thread(self._sync.artifacts, task_id)

    async def download(self, run_id: str, max_bytes: int | None = 64 * 1024 * 1024) -> bytes:
        return await asyncio.to_thread(self._sync.download, run_id, max_bytes=max_bytes)

    async def cancel(self, task_id: str) -> dict:
        return await asyncio.to_thread(self._sync.cancel, task_id)

    async def pause(self, task_id: str) -> dict:
        return await asyncio.to_thread(self._sync.pause, task_id)

    async def resume(self, task_id: str) -> dict:
        return await asyncio.to_thread(self._sync.resume, task_id)

    async def rerun(self, task_id: str) -> dict:
        return await asyncio.to_thread(self._sync.rerun, task_id)

    async def approve(self, task_id: str, note: str = "") -> dict:
        return await asyncio.to_thread(self._sync.approve, task_id, note=note)

    async def reject(self, task_id: str, reason: str = "") -> dict:
        return await asyncio.to_thread(self._sync.reject, task_id, reason=reason)

    async def approvals(self) -> list:
        return await asyncio.to_thread(self._sync.approvals)

    async def deliveries(self, limit: int = 50) -> list:
        return await asyncio.to_thread(self._sync.deliveries, limit=limit)

    async def delivery(self, run_id: str) -> dict:
        return await asyncio.to_thread(self._sync.delivery, run_id)

    async def locks(self, pipeline: str | None = None) -> list:
        return await asyncio.to_thread(self._sync.locks, pipeline=pipeline)
