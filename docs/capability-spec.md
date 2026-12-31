# 文档能力契约（DocumentSpec v1–v4）

nexusloom 的定位是**能力挂件**，不独立使用：它只回答一件事——给我一份文档规格，
还我一份过质量门禁的产物 + 一份可追溯的生成记录 xor 一份可程序化分诊的失败。

本契约是能力面的**唯一**对外承诺。`pipeline` / 节点 / DAG / 审批台账 / 锁指纹 /
账本等运行时内部模型属运维面，不承诺稳定、不要求调用方理解。

## 1. DocumentSpec 字段

| 字段 | 类型 | 必填 | 规则与缺省 |
|---|---|---|---|
| `schema_version` | int | 是 | `1`/`2`/`3`/`4`；其他值拒绝。v1 基线；v2 加 `feedback`；v3 加 `constraints.max_refinements`；v4 为超集（`feedback` + `max_refinements` + `revision_of`） |
| `type` | enum | 是 | `report` `minutes` `guide` `summary` `proposal` `letter` `other`（闭集） |
| `topic` | str | 是 | strip 后 1–500 字符；文档主题（不是检索词） |
| `title` | str | 否 | strip 后 1–200 字符；缺省由引擎从 `topic` 定 |
| `audience` | object | 否 | 缺省 = 通用读者；见 §1.1 |
| `constraints` | object | 否 | 验收标准（不是生成保证）；见 §1.2 |
| `sources` | list | 否 | 最多 20 条；缺省 = 联网检索；见 §1.3 |
| `review` | enum | 否 | `auto`（缺省）`human`；`human` = 生成后停在人审门（引擎路由到基础流水线的 `<base>-review` 审批变体，默认 `docgen` → `docgen-review`；该变体缺失或 `kb` 源 + `human` ⇒ 提交 400）。**仅适用于能批准的宿主**；无人值守宿主用 `auto`（见 §4 决策 4） |
| `output_name` | str | 否 | `[A-Za-z0-9._-]{1,100}`，不得含路径分隔符、不得为 `.`/`..`、不得含 `..` |
| `metadata` | dict[str,str] | 否 | 调用方透传，进追溯不参与路由；≤20 键，键 ≤64 且 `[A-Za-z0-9._-]`，值 ≤500 |
| `feedback` | str[] | 否 | 仅 `schema_version: 2/4`。精修回路：调用方透传的改进指令（如上次 `verdict` 失败项），≤50 条，每条 strip 后 1–200 字符；渲染进生成指令，不参与路由 |
| `revision_of` | str | 否 | 仅 `schema_version: 4`。修订血缘：父 spec 的 `spec_hash`（`sha256:<64 hex>`）。子 spec 的 hash 因包含该字段而必然不同；结果原样回传，供「驳回→带反馈重交」追溯 |

**未知字段一律拒绝**（严格模式）。拼错 `tpoic` 不能静默变成"没主题"。

### 1.1 audience

| 字段 | 规则 |
|---|---|
| `role` | str，≤100（如「自动化工程师」） |
| `level` | `beginner` `intermediate` `expert`（闭集） |
| `language` | BCP-47 简化：`^[a-z]{2,3}(-[A-Z]{2})?$`（如 `zh-CN`） |
| `tone` | `formal` `neutral` `casual`（闭集） |

### 1.2 constraints

| 字段 | 规则 |
|---|---|
| `length` | `{min?, max?, unit}`；`unit` ∈ `words` `chars` `sections`；正整数；`min ≤ max` |
| `must_cover` | str[]，≤50 项，每项 strip 后 1–200；与 `must_avoid` 不得有交集 |
| `must_avoid` | str[]，同 `must_cover` 规则 |
| `budget` | `{currency, max}`；`currency` 三个大写字母（如 `CNY`）；`max` 数值 >0 |
| `deadline_seconds` | 正整数 1–86400（墙钟上限） |
| `max_refinements` | 整数 0–3，缺省 `0`（不自动精修）。`>0` 且 `wait=True` 时开启自动精修回路：首轮 verdict 为 fail/pass_with_warnings 则带上一轮失败项作为 feedback 自动再生，有界 N 轮，返回最好一轮。每轮反馈不改写 canonical spec（`spec_hash` 对调用方恒定），只记进 `refinements` |
| `formats` | 非空子集：`md` `html` `docx` `pdf` `xlsx` `pptx`；不重复；缺省 `["md"]`；`md` 恒可用；装配层传入 `available_formats` 时按可用集 fail-closed（缺 render extra 整体拒绝，不静默降级），未传时只校验闭集（引擎内核不 import 文档层，可用性探测在装配层） |

### 1.3 sources

| 字段 | 规则 |
|---|---|
| `kind` | `file` `url` `text` `kb`（闭集） |
| `ref` | kind 决定语义：`file`=挂载根内相对路径（见 §4 决策 2）；`url`=http(s) 绝对地址；`text`=内联文本（≤100k 字符）；`kb`=对宿主已建知识库的查询（≤200 字符，走 `capability-kb` 流水线检索，不负责索引） |
| `id` | 可选，`[A-Za-z0-9_-]{1,32}`，同一 spec 内唯一；缺省按序编号 |
| `note` | 可选，≤200 字符 |
| `required` | bool，缺省 `false`；对 `file`/`text`：`true` 且物化失败 ⇒ 整体 fail，不降级；`url`/`kb` 由流水线消费，不承诺 |

## 2. 两条语义铁律

1. **`constraints` 是验收标准，不是生成保证。** 生成后逐条检查，结果写进
   `result.generation_record.checks[]`；不满足 ≠ 没生成。
   `budget` / `deadline_seconds` 超限 ⇒ `status: failed`（不可交付）；
   `length` / `must_cover` / `must_avoid` 不满足 ⇒ `status: done` +
   `verdict: pass_with_warnings` / `fail`（产物仍交付，质量如实呈现）。
2. **`spec_hash` 是规格指纹。** 规范化 JSON（键排序、去 `None`、紧凑分隔符、
   `ensure_ascii=False`、UTF-8）的 sha256，形如 `sha256:<64 hex>`。
不填默认值：同一 spec 显式写 `review: auto` 与省略 `review` 的 hash 不同；
要相同 hash 就同一写法。同一写法无论提交多少次 hash 恒定。

## 3. DocumentResult v1（对偶，出参）

| 字段 | 规则 |
|---|---|
| `job_id` | 能力面作业 id（`run_id` 的对外别名） |
| `status` | `done` `failed` `approval_required` |
| `verdict` | `pass` `pass_with_warnings` `fail`；按 `constraints` 检查裁决 |
| `capability` | `{"name": "document", "version": 4}` |
| `spec_hash` | 服务端重算的规格指纹（与提交方算的逐字节相等才受理） |
| `revision_of` | 父 spec 的 `spec_hash`（提交时给出才有；原样回传，构成修订链） |
| `artifacts` | `[{name, mime, bytes, sha256, path?}]` |
| `sources_used` | `[{source_id, kind, ref, bytes?, sha256?}]`；file/text 行带物化摘要，`ref` 对 text 是 `<text:sha256前缀>`（不落原文），url/kb 是声明行 |
| `section_attributions` | `[{section, sources: [source_id...], attributed: bool}]`；`attributed=false` 表示该节由 LLM 重构生成、无确定性段→源映射（如实标记，不猜） |
| `refinements` | `[{round, verdict, feedback: [str...], checks: [name...]}]`；自动精修回路（`max_refinements>0`）每轮一行，`round: 0` 是首轮（无 feedback）。未开启回路时为空 |
| `checks` | `[{name, kind: deterministic\|semantic, result: pass\|fail\|warn, threshold?, actual?, detail?}]` |
| `uncertainties` | `[{kind: missing_source\|ambiguous\|low_confidence\|conflict, location?, detail}]`（一等输出，不藏） |
| `errors` | failed 时 `[{reason_code, message, recoverable}]`；`reason_code` 为闭集 |

投影规则（`loom_core/capability_result.py`，2026-11-29 第二刀）：

- **状态映射**：`done`→`done`；`failed`/`cancelled`→`failed`（`reason_code`
  分别为 `engine_failure` / `cancelled`，后者 `recoverable=false`）；
  `paused`+审批等待→`approval_required`；其余未终态拒绝投影。
- **verdict**：`done` 时按 checks 裁决（`must_avoid` 命中、`length` 超上限、
  `deadline` 超限为 fail；`length` 低于下限、`must_cover` 缺项为 warn）；
  `approval_required` → `pass_with_warnings`（约束未裁决）；`failed` → `fail`。
- **artifacts** 只投影落盘交付物（`kind=deliverable`，缺则按 `output_path` 补）；
  节点级 artifact 属运行时内部，不进能力结果。
- **sources_used**：`text`/`file` 源在提交时物化（读入内容、算 sha256/bytes、
  数字集合），内容随 `LOOM_SPEC_JSON` 内联进生成输入（**file 不再交出可被
  writer 打开的路径**）；结果只列 `status=used` 的行，`ref` 对 text 是
  `<text:sha256前缀>`（不落原文）。`url` 交 fetcher、`kb` 交知识库检索，
  按声明列出（kb 的段级归因见 `section_attributions`）。报告落盘
  `state_root()/capability/<job_id>.sources.json`（只存摘要，不存原文，
  并持久化提交时的源根供历史复验）；旧作业无报告时退回声明行（v1 路由口径）
  并在 `uncertainties` 记 `missing_source`。显式注入 `sources_used` 优先于报告。
- **语义接地检查（v1 最小闭环）**：存在已物化源时追加两条 `kind=semantic` 的
  软检查——`requirement_grounding`（每个 `must_cover` 要点至少命中一个源文本；
  缺项 ⇒ warn）与 `numeric_grounding`（正文数字均可在源数字集合中检出；
  未检出 ⇒ warn，detail 列前 5 个）。它们只证明「文本级接地」，不证明真伪；
  warn 使 `verdict=pass_with_warnings`，不改变 `status`。
- **length.unit=words 按空白分词**；CJK 文档建议用 `chars`。

## 3.5 提交语义（`capability_submit.submit_spec`，2026-11-30 第三刀）

- 入口：`submit_spec(orch, raw_spec, *, owner="", wait=False) -> str`（job_id）。
- pipeline 由 `type` 路由（`TYPE_PIPELINES` 表，缺省 `config.default_pipeline`，
  再缺省 `docgen`）；`review: human` 在此之上路由到基础流水线的
  `<base>-review` 审批变体（默认 `docgen` → `docgen-review`，尾部带 approval
  闸门节点；缺该变体或 base 已是 `-review` 变体时按约定读）；`kb` 源暂不支持
  `review: human`（`capability-kb` 无审批变体，提交 400）。**调用方不直接选
  pipeline**。
- v1 只支持自由文本入口：pipeline 声明了类型化 inputs 时显式拒绝（适配层不在
  本模块做）；输入文档由 `spec_to_query` 确定性渲染（topic 首行，受众/约束/源分节）。
- `wait=False` 临时输入文件留给引擎/系统清理；`wait=True` 返回后即删；提交异常必删。
- HTTP 形态：`POST /api/capability/document`（body `{spec, wait}`）→
  `{job_id, spec_hash, waited}`；Python SDK `submit_capability` 与 JS SDK
  `submitCapability` 是它的零依赖客户端。
- 结果取回（A 方案，2026-12-01 拍板）：提交时 spec 落盘到
  `state_root()/capability/<job_id>.json`；`GET /api/capability/document/{job_id}`
  读回 spec 并对任务 + 交付账本投影，返回 `DocumentResult` JSON。spec 文件缺失
  或任务不可见均 404（越权与不存在同答案）。**未终态返回 409**
  （`{"error": "job not terminal", "job_id", "status"}`）——投影只对终态或
  `paused`+审批等待态生效，409 是「还没好，继续等」而非服务器故障，宿主按
  `status` 决定轮询还是处理审批（Python SDK `capability_result` / JS SDK
  `capabilityResult` 抛 `LoomError`，`status == 409` 可判）。spec 文件不纳入
  v1 自动 GC，随状态目录管理。
- 生成导向（2026-12-08）：提交渲染的输入文档尾部追加一行
  `# LOOM_SPEC_JSON: <json>` 机器可读注释，携带完整规格
  （`type`→`prompt_profile`、受众、约束、text/file 源内联内容或落盘路径）。
  writer 解析后按 `prompt_profile` 选模板（`TYPE_PROMPT_PROFILES`），
  把受众/篇幅/必含/禁含作为生成指令注入 system prompt，并优先以
  调用方 text/file 资料接地；fetcher 直取 url 源。该注释行以 `#` 开头，
  引擎检索词提取跳过之。`TYPE_PROMPT_PROFILES` 为 type→prompt profile
  映射，缺省 `generic-tech`。
- 源物化（2026-12-13）：`file`/`text` 在提交时读入并校验（读通、sha256/bytes、
  数字 token 集合；单源 >50,000 字符截断并标记，二进制/非 UTF-8 标为不可用）；
  内容随 `LOOM_SPEC_JSON` 内联（总预算 300,000 字符）。`required=true` 且
  file/text 物化失败 ⇒ 整体拒绝（400）。源根优先级：显式参数 >
  `orch.config` 的 `capability.allowed_source_roots` > `LOOM_CAPABILITY_SOURCE_ROOTS`
  （pathsep 分隔）；未配置 ⇒ `file` 源不可用。`url`/`kb` 不物化
  （由 fetcher / 知识库消费），`required` 对这两类不承诺。
  报告只存摘要（sha256/大小/数字 token 集合），不存原文；数字集合可能含源中的
  敏感数字，请按状态目录的敏感性管理。
- 取消（2026-12-14）：`POST /api/capability/document/{job_id}/cancel`（按作用域；
  不可见=404，已终态幂等返回 `cancelled=false` + 当前状态；GET 同一路径一律
  405 + `Allow: POST`）。取消后的结果投影为 `status=failed` /
  `reason_code=cancelled`（`recoverable=false`）。
- 状态清理：`state_root()/capability/*.json`（spec / sources / refinements）
  v1 无自动过期 ⇒ 运维用 `python scripts/capability_gc.py --days N [--apply]`
  有界清理（缺省 dry-run；`days` 取 1..3650；只碰目录直属 `*.json`）。
- 宿主装配（2026-12-14）：接缝收敛为一份 `CapabilityConfig`——读
  `orch.config["capability"]` 的 `default_pipeline` / `type_pipelines` /
  `allowed_source_roots` / `available_formats` / `review_floor`。
  优先级：显式参数 > orch.config > 环境变量（`LOOM_CAPABILITY_SOURCE_ROOTS`、
  `LOOM_CAPABILITY_REVIEW_FLOOR`）；`type_pipelines` 覆盖全局路由表。
  `submit_spec(..., config=...)` 可显式传入同一份配置（宿主单点装配）。

## 4. v1 已拍板的四个点（2026-11-29）

1. **`type` 用闭集**：可路由、可校验；扩展走 `schema_version` 升级，不加自由字符串。
2. **`file` 源的边界**：只在运维面配置的 `allowed_source_roots` 内解析；未配置 ⇒
   `file` 拒绝（fail-closed）；`..` 与符号链接逃逸一律拒。
3. **约束不满足不算 status 失败**：`status: done` + `verdict`（软约束），
   仅预算/截止超限才 `status: failed`（硬失败）。
4. **`review` 缺省 `auto`**：无人值守宿主是常态；运维可配置下限强制 `human`
   （配置项 `LOOM_CAPABILITY_REVIEW_FLOOR`），强制后 spec 里的 `auto` 被抬升并按
   `review: human` 路由到 `<base>-review` 审批变体。
   **`review: human` 的边界**：它要求宿主具备批准能力（能处理
   `approval_required` 并放行/驳回），且宿主/引擎必须存在对应审批变体流水线
   （默认 `docgen-review`；自定义基础流水线需提供同名 `-review` 变体）。
   **无人值守宿主（AI-to-AI）不应选 `human`**——否则运行停在人审门、无人放行，
   成为死路；这类宿主用 `auto`（缺省）。需要人审的宿主才显式选 `human` 并自行
   处理批准。

## 5. 版本与弃用纪律

- 能力名 `document`，版本 = `schema_version`。破坏性变更升版本，旧版至少保留一个周期。
- 未知字段拒绝是 v1 纪律；新增可选字段也必须升版本（否则旧服务端会误拒）。
- **v1 → v2 过渡（2026-12-09）**：`schema_version` 接受 `1` 或 `2`；`2` 新增可选 `feedback` 字段（精修回路）。`1` 与 `2` 的其余字段语义不变；`feedback` 在 `1` 下被拒（未知字段）。过渡期结束后 `1` 弃用，届时再升 `3`。
- **v2 → v3 过渡（2026-12-10）**：`schema_version` 接受 `1`/`2`/`3`；`3` 新增可选 `constraints.max_refinements`（自动精修回路）。`1`/`2` 下显式出现 `max_refinements` 仍拒绝（未知字段）。结果面 `capability.version` 2→3 增 `section_attributions`/`refinements`。
- 内部字段（节点名/锁指纹/DAG 等）不进 `DocumentResult` 的承诺面；运维面接口随时可变。
- 任何「生成保证」性质的措辞（如"一定会覆盖"）禁止出现在本文档——只承诺**检查与呈现**。

## 6. 与 MAOP 的接缝（预留）

`DocumentSpec` 不含身份与权限：principal 走传输层（Bearer），审批记录归 MAOP 委托链。
nexusloom 只回传追溯三件：`job_id`、`spec_hash`、`generation_record`。
MAOP 的四件最小契约（委托请求/权限声明/审批查询/产物追溯标识）定稿后，
本契约按追溯标识规范对齐字段名，不新增私有格式。
