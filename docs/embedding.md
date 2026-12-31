# 嵌入指南：把 nexusloom 当作能力挂件接入宿主

nexusloom 的定位是**能力挂件**，不是独立产品：它只回答一件事——宿主给一份文档规格
（`DocumentSpec`），nexusloom 还一份过质量门禁的产物 + 可追溯的生成记录，或者一份可
程序化分诊的失败。

| 角色 | 负责什么 |
|---|---|
| **宿主** | 登录、权限、租户映射、业务上下文、审批界面与人的决定、产物去向 |
| **nexusloom** | 按规格执行生成流水线、确定性质量检查、停在人审门、恢复、产物与追溯 |

对外**唯一**稳定契约是能力面：`DocumentSpec v1–v4` → `DocumentResult`（见
[文档能力契约](capability-spec.md)）。pipeline / 节点 / DAG / 审批台账 / 锁指纹 / 账本
等运行时内部模型属运维面，不承诺稳定，宿主不需要理解。

本指南的每条路径都用真实代码验证过：`tests/test_capability_result_endpoint.py`、
`tests/test_capability_client.py`、`sdk/js/test/nexusloom-client.test.mjs` 与
`tests/test_capability_lifecycle.py`。

## 1. 先选接入面

| 接入面 | 入口 | 适用 | 说明 |
|---|---|---|---|
| **HTTP API** | `POST /api/capability/document`<br>`GET /api/capability/document/{job_id}`<br>`POST /api/capability/document/{job_id}/cancel` | 任意语言/服务 | 契约面本体；审批与下载复用 `/tasks/{id}/approve\|reject`、`/api/deliveries/{job_id}/download` |
| **Python SDK** | `loom_core.LoomClient` / `AsyncLoomClient` | Python 服务/脚本 | 零第三方依赖；`submit_capability`、`capability_result`、`cancel_capability`、`approve`、`reject`、`download` |
| **JS/TS SDK** | `sdk/js/nexusloom-client.mjs` + `.d.ts` | Node.js / 浏览器 | `submitCapability`、`capabilityResult`、`cancelCapability`；复制进依赖树使用，**尚未发布 npm 包** |
| **MCP** | stdio `python run.py --mcp`<br>HTTP `POST /mcp` | 已有 MCP 工具面的 Agent 宿主 | `LOOM_MCP_PROFILE=full\|ability\|ops`（9/2/7 工具）；**见下方注意** |

> **MCP 的已知边界**：`ability` profile 当前只暴露 `generate_document` 与 `get_task`
> 两个工具，走的是运行时自由文本面，**不是** `DocumentSpec`/`DocumentResult` 契约面。
> 需要能力面契约的宿主，请直接走 HTTP 或 Python/JS SDK；MCP 只适合已在用运行时
> 工具面的宿主。

## 2. 启动运行时与宿主装配

```bash
export ADMIN_API_KEY='<本机管理凭据>'
python run.py --dashboard
```

默认地址 `http://127.0.0.1:8910`（无输入文件 = 纯服务模式，常驻 Admin API）。
宿主侧统一配置：

```text
LOOM_RUNTIME_URL=http://127.0.0.1:8910
LOOM_RUNTIME_API_KEY=<本机管理凭据>
```

- **密钥纪律**：`ADMIN_API_KEY` 等只经环境变量或密钥服务注入，不写进源码、URL、
  `metadata` 或日志。
- **绑定与鉴权**：默认只绑回环地址；非回环绑定必须设置 `ADMIN_API_KEY`，否则拒绝启动。
  未配置凭证时只有回环地址免鉴权；远程一律 401。
- **多身份**：把 `tokens.yaml`（模板 `tokens.example.yaml`，路径可被 `LOOM_TOKENS_FILE`
  覆盖）启用后，每个 token 解析成一个 Principal，任务按 Principal 隔离；密钥用
  `token_env` 指向环境变量。非 admin 只能看/操作自己的任务，越权与不存在同返 404。
  嵌入多租户宿主时，**按租户发具名 token，不要共用 admin key**。

### 2.1 能力面装配（`CapabilityConfig`）

宿主只填一份配置：`orch.config["capability"]`。常驻服务的 `PipelineOrchestrator`
通过 `ConfigCenter` 加载**仓库根 `config.json`**（自动热重载）；`--config` 指定的文件
只影响该次 CLI 单任务配置与 `admin_api.host`/`admin_api.port`，**不会**替换
`orch.config`——能力面配置请写进根 `config.json`（或用环境变量覆盖，见下）。

```json
{
  "admin_api": {"host": "127.0.0.1", "port": 8910},
  "capability": {
    "default_pipeline": "docgen",
    "type_pipelines": {"report": "docgen", "summary": "docgen"},
    "allowed_source_roots": ["/srv/nexusloom-sources"],
    "available_formats": ["md", "html"],
    "review_floor": "auto"
  }
}
```

| 键 | 作用 | 缺省 / 回退 |
|---|---|---|
| `default_pipeline` | `type` 未命中路由时的 pipeline | `docgen`（兼容旧顶层 `default_pipeline`） |
| `type_pipelines` | `type → pipeline` 覆盖全局路由表 | 空（全局表） |
| `allowed_source_roots` | `file` 源允许的根目录（fail-closed：未配置 ⇒ `file` 不可用） | 空；环境变量 `LOOM_CAPABILITY_SOURCE_ROOTS`（`os.pathsep` 分隔） |
| `available_formats` | 允许的 `formats` 子集；不在集合内整体拒绝，不静默降级 | 空（只校验闭集） |
| `review_floor` | `auto`/`human`；设为 `human` 会把所有 spec 抬升为人审，并按 `review: human` 路由到 `<base>-review` 审批变体 | `auto`；环境变量 `LOOM_CAPABILITY_REVIEW_FLOOR` |

优先级：显式参数 > `orch.config["capability"]` > 环境变量（源根、审阅下限）。
`kb` 源固定路由到 `capability-kb` 流水线，不受 `type_pipelines` 影响。

## 3. 提交 DocumentSpec

下面是一份完整的 v4 规格（字段规则、闭集与上限见
[文档能力契约](capability-spec.md) §1）：

```python
spec = {
    "schema_version": 4,
    "type": "report",                       # report/minutes/guide/summary/proposal/letter/other
    "topic": "2026 Q4 交付综述",
    "title": "Q4 交付综述",
    "audience": {"role": "交付负责人", "level": "intermediate",
                 "language": "zh-CN", "tone": "neutral"},
    "constraints": {
        "length": {"min": 600, "max": 1500, "unit": "chars"},
        "must_cover": ["交付范围", "风险项"],
        "must_avoid": ["未公开数据"],
        "formats": ["md"],
        "max_refinements": 1,               # 仅 wait=True 时自动精修，≤3
    },
    "sources": [
        {"kind": "text", "ref": "内联材料：……", "id": "brief", "required": True},
        {"kind": "file", "ref": "2026/q4.md", "id": "notes", "required": True},
    ],
    "review": "auto",                       # human = 生成后停在人审门
    "metadata": {"ticket": "HOST-123"},
    "output_name": "q4-delivery-review",
}

submitted = client.submit_capability(spec, wait=False)
# => {"job_id": "…", "spec_hash": "sha256:…", "waited": false}
job_id = submitted["job_id"]
```

要点：

- **未知字段一律 400**（`code=invalid_document_spec`，`fields` 逐项给出字段路径与原因）。
  拼错 `tpoic` 不会静默变成「没主题」。
- `spec_hash` 是规范化 JSON 的 sha256，提交响应原样返回；后续修订血缘要用它。
- **`wait` 语义**：`false`（推荐）立即返回 `job_id`，后台线程执行；`true` 在请求内同步
  跑完（短任务可用）。**`review: "human"` 必须用 `wait: false`**——同步模式会卡在审批门
  等一个还没返回给宿主、因而无法批准的 `job_id`。
- `sources` 的 `file`/`text` 在**提交时**物化并校验：`required=true` 失败 ⇒ 整体 400；
  `url`/`kb` 交给流水线消费，`required` 对它们不承诺。
- `schema_version` 选 4 才有完整能力：`feedback`（v2/4）、`constraints.max_refinements`
  （v3/4）、`revision_of`（v4）。
- `review` 缺省 `auto`；无人值守宿主不要传 `human`（会停在人审门无人放行）。
  `review: human` 由引擎路由到基础流水线的 `<base>-review` 审批变体
  （默认 `docgen` → `docgen-review`；自定义基础流水线需提供同名 `-review` 变体，
  缺变体或 `kb` 源 + `human` 会在提交时 400）。
- 宿主无法从能力面入口自选 pipeline；路由由 `type`（和 `kb` 源）决定。

## 4. 轮询结果：409 是「还没好」，不是故障

`GET /api/capability/document/{job_id}` 的响应：

| 状态码 | 含义 | 宿主动作 |
|---|---|---|
| 200 | `DocumentResult`（终态或 `approval_required`） | 按 §5 解释结果 |
| **409** | 作业还没到可投影状态，body 带 `{"error":"job not terminal","job_id","status"}` | 继续等（按 `status` 可区分 running/pending/paused）；退避轮询 |
| 404 | `job_id` 不存在、不属于当前 Principal，或 spec 状态文件已清理（同答案，不泄露存在性） | 终止流程 |
| 400 | `job_id` 非法 | 修调用 |

Python 轮询（`LoomError.status == 409` 即继续）：

```python
import time
from loom_core import LoomClient, LoomError


def wait_result(client: LoomClient, job_id: str, *, timeout: float = 300,
                interval: float = 1.0) -> dict:
    deadline = time.time() + timeout
    while True:
        try:
            return client.capability_result(job_id)
        except LoomError as exc:
            if exc.status != 409:
                raise
            if time.time() >= deadline:
                raise TimeoutError(f"job {job_id} 未在 {timeout}s 内到终态")
            time.sleep(interval)
```

JavaScript 同形：

```js
async function waitResult(client, jobId, { timeoutMs = 300000, intervalMs = 1000 } = {}) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      return await client.capabilityResult(jobId);
    } catch (error) {
      if (error.status !== 409) throw error;
      if (Date.now() >= deadline) throw new Error(`job ${jobId} 未在超时内到终态`);
      await new Promise((resolve) => setTimeout(resolve, intervalMs));
    }
  }
}
```

> 能力面没有推送回调：宿主自己轮询（或复用运维面的 SSE/事件钩子，但那不是契约面）。

## 5. 读懂 DocumentResult

字段全集与投影规则见 [文档能力契约](capability-spec.md) §3。宿主必须消费的是：

| 字段 | 宿主怎么用 |
|---|---|
| `status` | `done` / `failed` / `approval_required`（永远是能力面三态，不是原始运行态） |
| `verdict` | `pass` / `pass_with_warnings` / `fail`；**按 `constraints` 的检查裁决** |
| `checks` | 逐项检查（`kind=deterministic` 或 `semantic`），带 `threshold`/`actual`/`detail` |
| `uncertainties` | `missing_source` / `ambiguous` / `low_confidence` / `conflict` —— 一等输出，别藏 |
| `sources_used` | 实际用到的源声明与摘要（`text` 的 `ref` 是 `<text:sha256前缀>`，不落原文） |
| `section_attributions` | 哪些节有确定性源映射；`attributed=false` 表示由 LLM 重构、无确定性映射 |
| `refinements` | 自动精修每轮的 `{round, verdict, feedback, checks}`；未开启为空 |
| `revision_of` | 提交时给出的父 `spec_hash`，原样回传 |
| `artifacts` | 交付物清单 `{name, mime, bytes, sha256, path?}` |
| `errors` | `failed` 时 `[{reason_code, message, recoverable}]`；`reason_code` 闭集：`engine_failure` / `cancelled` |
| `spec_hash` / `capability` | 规格指纹、`{"name":"document","version":4}` |

三条判读纪律：

1. **`status: done` ≠ 所有约束都满足**。约束不满足时仍是 `done`，答案在 `verdict` 与
   `checks`（`pass_with_warnings`/`fail`）。硬约束只有 `budget`/`deadline_seconds`
   超限才让 `status: failed`。
2. **`semantic` 检查只证明文本级接地，不证明真伪**（如 `requirement_grounding`、
   `numeric_grounding`）。不要把 `pass` 当成事实正确性背书。
3. **`uncertainties` 要呈现给宿主用户**，不要因为 `status: done` 就吞掉。

失败映射：任务 `failed` → `status=failed` + `reason_code=engine_failure`
（`recoverable=true`）；`cancelled`（含人审驳回）→ `status=failed` +
`reason_code=cancelled`（`recoverable=false`）。

## 6. 取回产物

- `DocumentResult.artifacts[]` 给清单与摘要；`path` 是服务端信息字段，**宿主不要直接读
  服务端文件系统**，也不要依赖它的路径形态。
- 取文件本体：`client.download(job_id)`（`GET /api/deliveries/{job_id}/download`，
  attachment 字节流）。服务端只按交付账本里的 `output_path` 出文件；越权与不存在同返
  404；默认 64 MiB 上限。`job_id` 与交付账本的 `run_id` 是同一个值。
- 建议校验：下载后按 `artifacts[].sha256`（存在时）核对摘要。
- `formats` 的可用性由引擎与 `available_formats` 决定：没装的 renderer 会如实失败，
  不静默降级。

```python
from pathlib import Path

result = wait_result(client, job_id)
if result["status"] == "done" and result["artifacts"]:
    blob = client.download(job_id)
    Path("deliverable.bin").write_bytes(blob)
```

## 7. 人工审批流程（`review: "human"`）

路由约定：`review: human` 时引擎把基础流水线路由到 **`<base>-review` 审批变体**
（默认 `docgen` → `docgen-review`，该变体尾部带 approval 闸门节点；`type_pipelines`
映射到自定义基础流水线时需提供同名 `-review` 变体；变体缺失按「提交 400
capability_rejected」失败，不静默跳过审批）。`kb` 源暂不支持 `human`（400）。

仅适用于**能处理审批的宿主**（有人审界面/决定来源）。流程：

1. 以 `wait: false` 提交（人审不能同步等）。
2. 轮询 `capability_result(job_id)`：停在审批门时返回 200 +
   `status: "approval_required"`、`verdict: "pass_with_warnings"`（约束尚未裁决）、
   `errors: []`。宿主向审批人展示上下文。
3. 审批人决定后，宿主调用（`job_id` 就是任务 id）：
   - 放行：`client.approve(job_id, note="…")`（HTTP `POST /tasks/{job_id}/approve`）
   - 驳回：`client.reject(job_id, reason="…")`（HTTP `POST /tasks/{job_id}/reject`）
4. **放行后**：任务恢复执行，继续用 `wait_result` 轮询——期间可能先收到 409，最终拿到
   `done` 或 `failed`。
5. **驳回后**：任务终止为 cancelled，能力面结果是 `status: "failed"` +
   `reason_code: "cancelled"`、`recoverable: false`。

纪律：

- 普通 `resume` 不能绕过审批门（对 `awaiting_approval` 的任务会被拒绝）；只有
  `approve`/`reject` 能推动。
- 无人值守（AI-to-AI）宿主不要选 `human`，也不要设 `review_floor: human`。
- 待批超时策略由宿主负责；能力面不会替人自动批准。

## 8. 精修与修订血缘（v4）

**自动精修**（`constraints.max_refinements: 1..3`）：只在提交 `wait: true` 时开启。
首轮 `verdict` 为 `pass_with_warnings`/`fail` 时，引擎把失败项作为 feedback 自动再生，
有界 N 轮，返回最好一轮；每轮记录在 `DocumentResult.refinements`，**不改写**
`spec_hash`。

**修订血缘**（`revision_of`，仅 v4）：宿主驱动的「驳回/不满意 → 带反馈重交」回路：

```python
revised = dict(spec)
revised["feedback"] = ["补充风险项的量化数据", "must_cover 缺项：风险项"]
revised["revision_of"] = submitted["spec_hash"]   # 父 spec 的 sha256:<64 hex>

revised_job = client.submit_capability(revised, wait=False)
```

- `revision_of` 必须是对父 spec 重算的 `spec_hash`（即上一次提交响应里的那个值）。
- 子 spec 因包含 `revision_of` 而 hash 必然不同；结果原样回传 `revision_of`，形成链。
- 宿主自己保存 `spec_hash ↔ job_id` 映射；nexusloom 不替你维护修订树。
- `feedback` 渲染进生成指令，不参与路由；`v1`/`v3` 下出现 `feedback` 会被拒绝，
  `v1`/`v2` 下出现 `max_refinements` 会被拒绝。

## 9. 取消与状态清理

**取消**：`client.cancel_capability(job_id)`（`POST /api/capability/document/{job_id}/cancel`）

- 按作用域：不可见（不存在/属他人）→ 404。
- 已终态幂等：返回 `{"job_id", "cancelled": false, "status": <当前态>}`。
- 取消后结果投影为 `status: "failed"`、`reason_code: "cancelled"`、
  `recoverable: false`。
- 同一路径的 `GET` 一律 `405` + `Allow: POST`（不要用 GET 试取消）。

**状态文件**：能力面在 `state_root()/capability/` 下写三类文件——

| 文件 | 内容 |
|---|---|
| `<job_id>.json` | 提交时的 spec（结果端点靠它复验并投影；删了该 job 的结果端点返回 404） |
| `<job_id>.sources.json` | 源物化报告：仅摘要（sha256/大小/数字集合），**不存原文** |
| `<job_id>.refinements.json` | 自动精修每轮记录（仅开启精修时） |

`state_root()` 默认是仓库根 `bus_data/`，可用 `LOOM_STATE_DIR` 指向持久卷。这些文件
不自动过期，需要宿主/运维排程清理：

```bash
python scripts/capability_gc.py --days 30            # 预览（缺省 dry-run）
python scripts/capability_gc.py --days 30 --apply    # 真删
python scripts/capability_gc.py --days 30 --json     # 机器可读
```

`days` 取 `1..3650`；只删 `state_root()/capability/` 目录直属、mtime 早于
`now - days*24h` 的 `*.json`（不递归、不碰其它状态）；清理前先预览。注意
`*.sources.json` 的数字集合可能含源中的敏感数字，状态目录请按敏感数据管理（权限、
备份、保留期）。

## 10. 安全与信任边界

| 边界 | 规则 |
|---|---|
| 身份/租户 | Principal 走 Bearer（`tokens.yaml` 或 `ADMIN_API_KEY`）；非 admin 只见自己的任务；越权与不存在同返 404 |
| 回环信任 | 只在「未配置任何凭证」时对回环地址生效；启用 `tokens.yaml` 后回环同样要凭证 |
| `file` 源 | 只在 `allowed_source_roots` 内解析；`..`、符号链接逃逸一律拒；未配置 ⇒ `file` 不可用（fail-closed） |
| 源物化 | `file`/`text` 提交时读入并校验，内容内联进生成输入（不把可被 writer 打开的路径交出去）；报告只存摘要 |
| 输出路径 | `output_name` 只允许 `[A-Za-z0-9._-]{1,100}`，不得含路径分隔符、不得为 `.`/`..` 或含 `..` |
| 下载 | 文件选择只来自服务端账本，客户端没有任何可影响文件选择的输入 |
| 密钥 | 只经环境变量/密钥服务；`metadata` 是调用方透传进追溯的字段，**不要放密钥** |
| 规格严格性 | 未知字段拒绝；`metadata` ≤20 键、键 ≤64、值 ≤500；`sources` ≤20 条 |

宿主侧提醒：宿主负责把**用户输入**与你自己的 `base_url`/凭证隔离（SDK 不做 URL 白名单，
`base_url` 与 Bearer 同属部署配置）；**不要把用户可控内容拼进 base_url**。

## 11. 明确未承诺 / 已知边界

| 项 | 现状 |
|---|---|
| MCP 能力面 | `ability` profile 只有 `generate_document`/`get_task`（运行时自由文本面），不暴露 `DocumentSpec` 契约；需要契约请走 HTTP/SDK |
| npm 包 | JS SDK 是仓库内文件（`sdk/js/`），未发布 registry；自用复制即可 |
| 推送回调 | 能力面无完成回调/webhook，宿主轮询 `capability_result`（409 = 继续等） |
| `review: human` + `wait: true` | 会卡在审批门（`job_id` 尚未返回，宿主无法批准）——必须 `wait: false` |
| `review: human` 的流水线 | 路由到 `<base>-review` 审批变体（默认 `docgen-review`）；缺变体提交 400；`kb` 源暂不支持 `human`（400） |
| 多租户深度隔离 | 能力面只做 Principal 级任务可见性；跨租户配额/计费/网络隔离是宿主与运维的事 |
| 类型化输入流水线 | 能力面 v1 只走自由文本输入入口；声明了类型化 `inputs` 的 pipeline 显式拒绝 |
| 真实模型质量标定 | 仓库 CI 以离线/桩为主；接真实模型后的质量与成本需宿主在目标环境自行验收 |
| 自动续跑 | 重启后依赖既有恢复/队列机制；能力面不提供自动重试已失败 job 的承诺 |
| 状态过期 | 无自动过期；用 §9 的 GC 脚本并自行排程 |

## 12. 宿主接入清单

- [ ] 运行时启动（回环或 `ADMIN_API_KEY` + 非回环告警检查），凭证只经环境变量注入
- [ ] 租户映射到具名 token（`tokens.yaml`），不共用 admin key
- [ ] `config.json` 的 `capability` 块配齐：`default_pipeline`/`type_pipelines`、
      `allowed_source_roots`、`available_formats`、`review_floor`
- [ ] 宿主提交 `DocumentSpec v4`；处理 400 的 `fields` 逐项报错
- [ ] 轮询 `capability_result`：只把 409 当等待；404/400 终止
- [ ] 按 `status` + `verdict` + `checks` + `uncertainties` 做宿主侧呈现/分派
- [ ] 产物用 `download(job_id)` 取回并校验摘要（`path` 只做展示）
- [ ] 若启用 `review: human`：实现 `approve`/`reject` 界面与流程，提交用 `wait: false`；
      自定义基础流水线时同时提供尾部带 approval 闸门的 `<base>-review` 变体
- [ ] 修订回路用 `spec_hash` 作为 `revision_of`，宿主自己存修订树
- [ ] 排程 `scripts/capability_gc.py`；状态目录按敏感数据做权限/备份/保留期
- [ ] 宿主自己做待批超时、租户配额与审计归档；不要把密钥放进 `metadata` 或日志

相关文档：[文档能力契约](capability-spec.md) ·
[Python SDK](sdk.md) · [HTTP API](api.md) · [部署](deployment.md)
