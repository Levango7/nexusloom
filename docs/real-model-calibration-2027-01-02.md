# 真实模型标定报告（2027-01-02）

**范围**：用真实模型走一遍公开能力面（`DocumentSpec v4 → DocumentResult`），量化
verdict 通过率、约束检查表现、语义接地告警与误报、产物结构与耗时，作为挂件质量的
第一份真实模型基线。

**模型**：`deepseek-v4.1-flash-1214`（会话同款模型；权重相同，最终样本经 Sybil
端点 `deepseek-ai/DeepSeek-V4.1-Flash-1214` 跑完，原因见 §4 端点记录）。

**链路**：真 `AdminAPI`（HTTP）+ 真 `PipelineOrchestrator` + 默认 `docgen` 流水线 +
`LoomClient.submit_capability / capability_result / download`；每份文档为独立规格，
`wait=false` 提交、遇到 409 继续轮询；`formats=["md"]`；全程无人工改稿。

## 1. 标定语料与口径

- 共 **12 份**文档，覆盖 6 种 `type`（report / summary / proposal / guide / minutes /
  letter，另有 other 1 份），每份提供 `text` 内联素材 1 条 + 2–3 条 `must_cover` +
  1 条 `must_avoid` + 篇幅上下限（200–2500 字不等）。
- 12 份最终结果：**status=done 12/12**（全部拿到可下载产物）；含重试共 70 次提交
  （最终成功那次的 attempts：`1,5,6,7,7,7,7,7,7,7,7,8`；`report-q4-support` 为 1）。
- 判定口径：`verdict` 由 `capability_result` 计算；`length`/`must_cover`/`must_avoid`
  为确定性检查，`requirement_grounding`/`numeric_grounding` 为语义软检查（warn-only）。
- 「假阳性」按人工抽查分类：看命中的是真实事实错误还是字面/语境误报。

## 2. 结果总览

- **verdict 分布**：`pass` **2/12**、`pass_with_warnings` **1/12**、`fail` **9/12**。
- **9 个 fail 全部包含 `length` 超限**；其中 2 个同时叠加 `must_avoid` 命中（均被人工
  复核为否定句假阳性）。**若只消除篇幅超限，2 个仍会因 must_avoid 假阳性 fail；两者
  都消除后 0 个 fail（5 pass + 7 pass_with_warnings）。**
- 确定性检查通过率：
  - `must_cover` **12/12 pass**（无漏项）
  - `must_avoid` **10/12 pass**，2 个 fail（**2/2 为假阳性**，见 §3.2）
  - `length` **3/12 pass**、9/12 fail（超限 1.79–12.5 倍，见 §3.1）
- 语义软检查：
  - `requirement_grounding` **10/12 pass**、2 warn（**2/2 为同义词字面匹配假阳性**，见 §3.3）
  - `numeric_grounding` **6/12 pass**、6 warn（**真信号 + 噪声混合**，见 §3.4）
- **产物质量**：`download(job_id)` 12/12 成功且字节数与 `artifacts[0].bytes` 逐一相等；
  但 10/12 份产物含多个 H1、同封信重复拼接等结构问题（见 §3.5），
  `section_attributions` 11/50 节标 attributed（见 §3.6）。
- **耗时**：最终成功那次的耗时中位数 **86.4s**（13.2–160.4s，总和 1018s）；其中
  检索/抓取占 30–60s（即使提供了 text 素材），见 §3.7。

| 文档 | type | verdict | 篇幅(实际/上限) | must_cover | must_avoid | requirement_grounding | numeric_grounding | 归因节数 | 字节 | 耗时 |
|---|---|---|---|---|---|---|---|---|---|---|
| report-q4-support | report | fail | 14613/2500 | pass | pass | pass | warn(45) | 1/5 | 28937 | 71.0s |
| report-incident | report | fail | 20907/2500 | pass | pass | pass | warn(114) | 1/5 | 35577 | 69.1s |
| summary-weekly | summary | pass | 462/900 | pass | pass | pass | pass | 1/4 | 1262 | 104.8s |
| summary-paper | summary | pass | 346/900 | pass | pass | pass | pass | 1/4 | 882 | 160.4s |
| proposal-vendor | proposal | fail | 5151/2000 | pass | pass | warn | warn(8) | 1/4 | 11962 | 103.9s |
| proposal-training | proposal | fail | 3906/1800 | pass | pass | pass | pass | 1/4 | 9774 | 87.4s |
| guide-onboarding | guide | fail | 13157/2500 | pass | fail | pass | warn(15) | 0/4 | 28347 | 61.3s |
| guide-backup | guide | fail | 12332/2000 | pass | fail | pass | warn(10) | 1/4 | 24610 | 34.9s |
| minutes-review | minutes | fail | 2790/1500 | pass | pass | pass | pass | 1/4 | 5964 | 85.4s |
| minutes-incident | minutes | fail | 2146/1200 | pass | pass | pass | pass | 1/4 | 4582 | 13.2s |
| letter-thanks | letter | pass_with_warnings | 773/800 | pass | pass | warn | pass | 1/4 | 2049 | 131.4s |
| other-checklist | other | fail | 14999/1200 | pass | pass | pass | warn(29) | 1/4 | 26045 | 95.2s |

## 3. 关键发现

### 3.1 篇幅超限是 verdict fail 的唯一主因（9/12）

9 份超限文档的实际字数为上限的：other-checklist **12.5×**、report-incident **8.36×**、
guide-backup **6.17×**、report-q4-support **5.85×**、guide-onboarding **5.26×**、
proposal-vendor **2.58×**、proposal-training **2.17×**、minutes-review **1.86×**、
minutes-incident **1.79×**。只有 delivery-brief（summary）与 letter 模板落在界内
（0.38–0.97×）。

引擎当前只在事后计算 `length`，生成侧仅在 system prompt 里追加一行
「篇幅目标：min..max chars」（writer `_build_spec_directives`），多轮分节模板
（generic-tech 5 节、proposal 5 节、minutes 4 节）每节各自成篇、没有总字数预算，
模型基本忽略该行。**建议**：把篇幅映射为每节 `max_tokens`/字数预算并在拼装后截断
重排；或对 5 节模板提供精简档。

### 3.2 `must_avoid` 子串误杀：2/2 假阳性

- `guide-backup` 命中「跳过恢复验证」：产物写的是
  「严禁跳过恢复验证」「任何情况下都**不得以…为由跳过恢复验证**」——语义与禁含相反。
- `guide-onboarding` 命中「直接修改生产配置」：产物写的是
  「禁止个人直连生产或直接修改生产配置[2]」——同样被否定词包住。

`must_avoid` 当前是裸子串匹配（`item in text`），不区分否定/引用/反例语境。
**建议**：命中前做同句否定词判定（禁止/不得/严禁/避免/不可…），或把 must_avoid
改为「模型审查 + 子串候选」双闸；同时在契约侧提醒宿主别把会被否定复述的短语放进
`must_avoid`（这是当前实现下的字面陷阱）。

### 3.3 `requirement_grounding` 同义词假阳性：2/2

- `proposal-vendor` 的 `must_cover` 是「预算」「交付周期」，素材里写的是
  「报价每年 18 万元」「实施周期 6 周」——语义覆盖，但字面未出现。
- `letter-thanks` 的 `must_cover` 是「感谢」「后续联系」，素材里有「支持」「后续由
  ……负责对接」——同样字面不含。

该检查是 `must_cover` 词项对源文本的字面子串命中（warn-only），会把同义表述误报成
「源中未检出」。**建议**：验收写作时保留提示作用，但报告口径不要把它当「接地失败」
证据；若要更准，加同义词/分词或改成文档侧关键词命中。

### 3.4 `numeric_grounding`：真信号与噪声并存（6/12 warn）

**真信号（有价值的拦截）**：`report-incident` 素材写「中断 42 分钟，14:05 告警 /
14:12 定位 / 14:28 扩容 / 14:47 恢复」，产物改成「14:02–15:10、不可用 68 分钟」，
并生成大量不存在的统计数——`numeric_grounding` 报 114 个未检出数字，source 数字
覆盖 7/12（其余 11 份为 2/2–7/9）。`report-q4-support` 也出现 `0.72`、`90`、`15`
等素材中不存在的指标（45 个未检出）。

**噪声（误报来源）**：从 6 份 warn 的 detail 抽查，未检出数字大量来自：
- 章节编号（guide-backup 的 `2.1/2.2/2.3/2.4`、other-checklist 的 `2.14`）
- 参考文献 URL 里的数字（proposal-vendor 的 `116538, 202403, 6692896, 348`）
- 代码块/版本串（`LIMIT 100`、`release: "v2.14.0"`、`localhost:8080`）
- 模型补充的外部年份（`2010 年`）与派生计算（`19.44 万元` = 18 万×1.08）

**建议**：数字抽取前剥离 URL、代码块、标题编号与版本号；只把正文陈述里的数字纳入
接地比对（可显著降低噪声，保留「42→68 分钟」这类真实拦截）。

### 3.5 产物结构缺陷：多 H1、整篇重复

- H1 重复：12 份中 **10 份含多个 `# ` 标题**；典型：guide-onboarding 19 个、
  other-checklist 16 个、guide-backup 14 个、report-incident 12 个、report-q4 4 个。
  多轮 section 各自输出带标题的完整迷你文档，`_assemble_sections` 直接拼接。
- 整篇重复：`letter-thanks` 拼出了 3 封完整感谢信（1 个 `#` 标题 + `## 感谢与后续对接函`
  完整版 + 另一个 `#` 标题完整版）；`proposal`/`report` 也普遍出现同一主题多套结构。
- **建议**：拼接前去掉每节自带 H1/同义标题，强制单一顶层标题；letter 的 3 节模板需要
  按「同一封信的段落」改 prompt，而不是三个独立成文段。

### 3.6 `section_attributions` 系统性失真（11/50 节 attributed）

12 份产物的 `section_attributions` 一致显示 4–5 节里只有 1 节（guide-onboarding 0 节）
`attributed=true`，但人工抽查正文大量使用素材内容。根因是归因在 LLM 重构**之前**的
骨架填充阶段计算（骨架节名「简介/核心概念/实践与应用/总结」），重构后的最终标题
（「概述与背景/核心指标…」）完全不同，实际重构文本没有重新计算归因。

**建议**：重构后基于最终文本重新做段→源归因；或明示 `attributed=false` 只表示
「重构前骨架未命中」而非「无源」。当前结果会把真接地文档误标成未归因。

### 3.7 提供 text 素材时仍做联网检索/抓取

即使每家文档都带了 `text` 源，默认 `docgen` 仍执行 researcher→fetcher：
日志显示每份仍搜 Bing/Sogou/360 并下载 8–13 篇网页（30–60s/份），输出附带
最多 9 个外部 URL。模型因此混入网络内容并偶尔引用不在素材集合的 URL
（见 §3.8），也拖慢单份耗时。

**建议**：当 spec 已带 required text/file 源且宿主未要求联网时，路由到跳过检索的
精简流水线（或给 docgen 加 `skip_research` 开关）；至少把外网抓取限制在配置内。

### 3.8 质量门与真实模型的摩擦

- `report-incident` 第一次生成质量分 67.6 < 70 触发重做；第二次模型写出了
  `https://sre.google/workbook/incident-response/` 作为引用，该 URL 不在本次素材
  来源集合，被质量门按「引用不可追溯」直接 HARD_FLOOR 拒收（最终样本是后续第 8 次
  尝试成功的）。真实模型会**编造引用 URL**，这是 provenance 闸门的真实拦截。
- `summary-paper` 的 delivery-brief 模板产出 350 字左右，质量分连续 69.4/69.8/69.4
  在 threshold=70 边缘，重生成 4 次（日志「已达上限」）才收口；`summary-weekly` 同理
  重试 4 次才过线。短文档模板与 technical-doc 评分线（70）不匹配，带来不必要的
  重复调用（也是 429 的放大器）。
  **建议**：按 prompt_profile 设置不同质量阈值/权重，或允许能力面显式跳过质量重构。

### 3.9 供应商连续失败后的健康状态污染（运维侧）

免费端点（TokenRouter / OrcaRouter / ModelScope）在突发并发（writer 5 节并行）
下频繁返回 429（`free_rate_limited` / upstream 429）。`LLMRouter` 在连续失败 3 次
后把供应商标为不健康；`WriterAgent._llm_available()` 只看 `get_active_providers()`
（不健康即空），于是**同一进程内后续文档直接判「无 LLM API Key」秒失败**，不会尝试
健康恢复。标定脚本不得不每份任务前 `reset_router()` 并放慢节奏；最终 12 份共用了
70 次提交才凑齐（多数浪费在 429 与质量门重试）。

**建议**：`_llm_available()` / 调用前允许带冷却重试或调用 `check_health()` 复活；
把「429/空响应」与「确实没配置 Key」的错误文案区分开。

### 3.10 标定前已发现并修复的缺陷：输入规格行泄漏为标题

探针（首份文档）发现：能力面输入文档没有 H1 时，writer 的标题回退逻辑取输入文件里
第一条 `# ` 行——正是 `# LOOM_SPEC_JSON: {...}` 规格行，导致整份规格（含 text 源
原文）被拼成成品标题，并连带造成 `must_avoid` 假命中、`numeric_grounding` 假告警。
修复（本 PR）：标题跳过 marker 行，优先取规格的 `title`/`topic`；新增 2 条回归测试。
本报告 12 份样本均在修复后生成，标题均正确、无 marker 泄漏。

## 4. 端点与复现说明

- 会话模型名 `deepseek/deepseek-v4.1-flash-1214-free` 在 ZCode 配置里对应
  `new-provider-6`（TokenRouter）与 `new-provider-5`（OrcaRouter）；两者在标定期间
  频发 429（`free_rate_limited`/upstream 429），`new-provider`（ModelScope）也有
  限流。同一权重模型 `deepseek-ai/DeepSeek-V4.1-Flash-1214` 在 `new-provider-14`
  （Sybil）上可用，最终样本经该端点跑完。
- 标定脚本/原始结果留在本地沙箱（`calib-sandbox/`，未入库）；本报告表格与指标由
  `results.json` 汇总，逐份产物副本为 `artifact_<id>.md`。

## 5. 结论与优先级建议

**链路是通的**：12/12 最终 status=done、结果投影与产物下载逐字节一致、`must_cover`
12/12 命中、provenance 闸门能拦住编造引用——能力面的执行、检查与追溯机制在真实
模型下成立。

**离「直接可交付」的主要差距与建议优先级**：

1. **P1 篇幅控制**：9/12 fail 由 length 超限造成（最高 12.5×）；生成侧需字数/预算
   约束而非事后只报 fail。
2. **P1 结构拼装**：10/12 多 H1、letter 拼出 3 封完整信；拼接需去重并统一标题。
3. **P1 `section_attributions`**：停在重构前骨架，11/50 节 attributed，误导为未归因；
   需按最终文本重算或诚实降级说明。
4. **P1 供应商健康恢复**：连续 429 后把「没 key」与「暂时失败」混为一谈；加冷却重试/
   复活，别让一个瞬时 429 废掉整进程后续任务。
5. **P2 判定器假阳性**：`must_avoid` 否定句误杀、`requirement_grounding` 同义词
   字面误报、`numeric_grounding` 纳入标题编号/URL/代码数字。
6. **P2 检索/抓取与质量门**：有内联素材时默认不联网；短模板阈值按 profile 校准，
   减少无谓重生成。

**当前真实模型基线（默认 docgen + 现有模板）**：verdict pass 2/12、pass_with_warnings
1/12、fail 9/12；修掉篇幅与两处假阳性后，这批文档的检查结果可全数落到 pass 或
pass_with_warnings，无 fail。
