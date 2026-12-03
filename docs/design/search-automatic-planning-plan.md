# 检索自动规划与参数精简路线

状态：路线 A 已获用户批准。设计基线为 `dev=0c6e9f7`；2026-12-02 第一阶段 #3359/#3360/#3361 已收口。第二阶段 #3362 的 Spark 全局后过滤已完成针对性与新 JVM 验证，native 距离范围子卡 #3364 正在执行获批的 Linux 构建与回归，尚未发布或启用新构件；第三阶段 #3363 按用户 2026-12-02 的最新指示，在独立 worktree 与 native 验收并行开发，集成时验证能力组合及现有降级合同。下文保留实施前问题和分阶段合同，不能把 native 源码准备好当作运行时能力已交付。

用户已否决引擎层 profile/preset。本路线不新增 `spark.sql.lance.search.profile`，不新增 exact 会话开关，也不把 `fts.profile.enabled` 的 profiling/计时诊断能力当作被否决的 preset。

## 1. 决策与范围

推荐路线是**能力驱动的自动规划**：在能保持查询语义时选择优化路径；优化路径不支持时，若存在可保持语义的正确路径则降级并给出可见原因；若不存在，则明确失败，绝不静默改变结果。参数精简的开发可在独立 worktree 与能力补齐并行，集成时再核对能力与降级是否正确组合；只隐藏或废弃确实没有用户取舍的开关，不通过删除文档伪装接口精简。

卡片对照：

| 卡片 | 阶段 | 状态（2026-12-02） | 责任 |
|---|---|---|---|
| #3358 | 伞卡 | doing | 跟踪“先降级、再补能力、最后收敛参数” |
| #3359 | 第一阶段：向量降级与索引选择 | 已实现并验证 | postfilter/bounds 等单查询退 namespace；按 metric 唯一匹配；保留显式 index/fast_search 契约 |
| #3360 | 第一阶段：FTS 部分覆盖降级 | 已实现并验证 | 部分覆盖退回正确非分布式路径；协调 auto deferral 与 snapshot；保留 force 边界 |
| #3361 | 文档收口 | done | 废弃 profile 稿、记录路线、修订 config/search-guide |
| #3362 | 第二阶段：补齐分布式能力 | doing：后过滤已合入；bounds 连接器侧就绪，等配套构件正式化 | Spark 全局 postfilter 与 JNI 距离范围 |
| #3364 | Native 子卡 | review：Linux 构建、真实扫描与旧客户端验证已完成，未发布 | Java Query API、两个 JNI 入口及配套构件验证 |
| #3363 | 第三阶段：参数收敛 | doing：独立 worktree 并行实现与目标回归已完成 | 优先分布式的默认决策、bounded merge/cache 兼容别名；保留真实取舍 |

#3357 是邻会话的向量 payload 延迟取数优化，不属于本路线管理范围。其判据会从“字节阈值”转向 k/回表形状，因此 #3359、#3360 和后续集成不得把旧的 32 MiB 条件写成永久合同；必须兼容 #3357 最终落地的 deferral 条件，并保留 `off` 回滚与 `force` 的显式失败边界。

本路线不授权 grouping A/B、10M/100M benchmark、镜像构建或长时构件任务；这些仍按用户规则另行请示。未批准的 grouping 实验不运行，也不在文档中预写收益。

## 2. 实施前的事实与问题（基线 0c6e9f7）

### 2.1 向量路径

设计基线 `dev=0c6e9f7` 的分布式 `VECTOR_SEARCH` 只支持 prefilter；带 filter 未显式 `prefilter=true`、`prefilter=false`、`lower_bound` 或 `upper_bound` 会在规划时失败（`lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala:858-892`）。`query_parallelism` 在分布式关闭时也会失败，尽管它本质上是性能提示。

索引选择方面，当前 `VectorIndexSelection` 对同列多索引且未命名的情况直接报歧义，避免按 manifest 顺序暗选（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/VectorIndexSelection.java:61-110`）。需要区分两类边界：**显式 index 与显式 metric 冲突**会硬失败，不能用 flat 掩盖用户明确指定的索引合同（同文件 `174-210`）；**未指定 index、显式 metric 无匹配**则由 #3359 走精确 flat 降级。前者是永久语义冲突，后者已在第一阶段改为能力降级，不能混为一谈。

批量查询必须走分布式，因为 namespace `queryTable` 没有 per-query attribution；显式 `index` 也只能由分布式路径 honor，namespace 无法按名选索引（`lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala:506-531`）。这两类不能伪造 fallback。

### 2.2 FTS 路径

当前分布式 FTS 在索引没有覆盖全部 fragment 时直接失败（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedFtsScan.java:165-178`）。这保证了不漏 fragment，但把“索引尚未刷新”的错误变成了用户查询失败。

延迟取数方面，FTS 的 `auto` 只在段级计划可用且 k 落在窗口内时启用；`SEARCH` 的单查询 `deferral` 参数优先于会话模式（`lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala:198-214,263-300`）。延迟 fetch 依赖搜索计划发布的 pinned snapshot；`LanceFetchPayloadExec` 在找不到 pin 时会失败（`lance-spark-base_2.12/src/main/scala/org/apache/spark/sql/execution/datasources/v2/LanceFetchPayloadExec.scala:163-173`）。因此 FTS fallback 不能只替换 scan，还必须协调 deferral 资格和 snapshot。

### 2.3 参数不是同一类东西

现有 25 个 `spark.sql.lance.search.*` 配置至少包含五类：语义/召回取舍、资源预算、写权限与凭证寿命、诊断观测、兼容回退。它们不能一并隐藏。尤其 `fts.stats.sidecar.enabled` 是真实的落盘权限控制，`dataset.lease.*` 涉及内存与凭证寿命，`batch.chunk.*` 与 deferral chunk 涉及 executor 内存预算；这些即使用户不常调，也必须保留可控制入口。

## 3. 路线 A 的规划合同

自动规划必须按以下顺序决策：

1. **先校验显式意图**：index、metric、fast_search、bypass、prefilter、bounds、batch、version 等不能互相矛盾。
2. **确定语义合同**：过滤发生在 top-k 之前还是之后、距离边界如何应用、offset 顺序、ANN 候选宽度、tie 规则、snapshot 是否固定。
3. **选择能 honor 合同的优化路径**：只有路径能力覆盖合同时才走分布式、段级并行、deferral、grouping 等优化。
4. **不能 honor 时找正确退路**：单查询可表达时退 namespace；FTS 部分覆盖时退正确非分布式路径。退路必须带 WARN、EXPLAIN/日志原因和实际路径。
5. **没有正确退路就失败**：命名索引或批量无法由 namespace 表达时，不能忽略 index、不能丢 query_id、不能返回近似假结果。

“优化路径结果完全相同”必须限定为：**在相同索引、metric、nprobes/refine、filter、offset、snapshot 与 tie 规则下，保持既定的 ANN 候选/排名合同**。它不承诺近似索引与 flat exact 逐行相同，不承诺跨引擎 bitwise 相同，也不承诺 namespace 与分布式在 nprobes 映射差异下候选集完全一致。需要对照时使用 golden probes，并记录候选宽度、tie 和降级原因。

## 4. 向量路线

### 4.1 第一阶段 #3359：能降级则降级

| 情况 | 路线 A 行为 | 不能做的事情 |
|---|---|---|
| 单查询 + postfilter/`prefilter=false` | 退 namespace，保持 top-k 后过滤语义，WARN 说明原因 | 不能偷偷改成 prefilter |
| 单查询 + `lower_bound`/`upper_bound` | 退 namespace，WARN 说明当前分布式能力不足 | 不能只传两个字段就宣称语义完整 |
| 上述查询带 `query_parallelism` | 它是性能提示，fallback 时可忽略并 WARN | 不能把提示缺失当查询错误 |
| 显式 `index` | 保留按名选择契约；namespace 无法表达时明确失败 | 不能忽略 index 或改搜第一个索引 |
| 批量查询 | 继续要求分布式，保持 `query_id` 归属 | 不能退成单查询循环或丢 attribution |
| `fast_search=true` | 保留“只搜已索引 fragment”的明确合同 | 不能为补全结果偷偷加入未索引 fragment |
| `bypass_vector_index=true` | 保留精确 flat 扫描语义 | 不能自动改回 ANN |

### 4.2 未命名索引与 metric

- 未指定 index、显式指定 metric：若该列**恰好只有一个度量匹配**的向量索引，则选择它；选择结果必须在 EXPLAIN/日志可见。
- 没有度量匹配索引：走精确 flat 降级，并明确记录“requested metric 无匹配索引，已 bypass”。这不是静默更改显式 index 合同，因为用户没有指定 index。
- 多个同 metric 匹配索引：当前阶段保留明确歧义失败，避免按名称或 manifest 顺序暗选；后续若要自动选择，必须有独立的成本/稳定性依据。
- 未指定 metric 且同列多索引：继续报歧义，不猜。
- 显式 index 与显式 metric 冲突：继续硬失败；即使用户没写 fast_search，也不能用 flat 掩盖冲突。

### 4.3 第二阶段 #3362：补齐能力，减少 fallback

#3362 依赖 #3359 验收，包含两条能力线：

1. **Spark 全局 postfilter**：在全局 top-k 之后应用 filter，保持 namespace 默认 postfilter、offset 和结果顺序；批量必须保持 per-query top-k 与 `query_id`。
2. **JNI 距离范围**：把 `lower_bound`/`upper_bound` 透传到 native，但这不是“补两个字段”就完成。必须核实 lower 如何参与筛选、与 top-k/offset 的先后顺序、边界包含性、NULL/filter 交互、近似候选下的 recall 合同、batch、snapshot 和 deferred payload。

当前取证只说明 lance-fork 的 `Scanner::distance_range` 存在，但 `java/lance-jni/src/utils.rs` 仍把 `Query.lower_bound/upper_bound` 写为 `None`。因此 native 能力不等于 connector 已支持，更不等于所有路径正确。#3362 需要代码、TDD 和 golden probes 共同证明后，才能减少 #3359 的 namespace fallback。

## 5. FTS 路线

### 5.1 第一阶段 #3360：部分覆盖安全降级

部分覆盖时不能继续只搜已索引 fragment，也不能靠“过滤后补几行”伪造 BM25。路线 A 允许退到 namespace 或已有正确本地 FTS 路径，但必须满足：

- 不漏 fragment，不吞异常，不把部分索引结果当全表结果。
- 保持查询形状、版本 pin 和既有 namespace 语义；若 native namespace 对部分覆盖的评分本身有局限，如实写进文档，不宣称与全覆盖 BM25 等价。
- `SEARCH` 与 `lance_match` 都覆盖；k=10/100/2000 都要验证。
- 完整覆盖路径不退化，已有正确分数和排序合同不变。

### 5.2 deferral 与 fallback 协调

- `auto`：fallback 后若没有段级计划或 pinned snapshot，应保持 fused/正确路径，不能因缺少 snapshot 再失败。
- `off`：始终 fused，作为一键回滚。
- `force`：保留“明确要求延迟计划”的边界。`SEARCH` 无法满足 force 时清楚失败；`lance_match` 的多数不可改写形状仍保持 fused，但已经进入资格检查后发现部分覆盖或空表时也明确失败，避免留下缺少 snapshot 的 fetch。此边界已同步到使用文档。
- 版本 pin：fallback 不能把 ranking 与 payload 读到不同 snapshot；#3357 的新 deferral 判据合入后，按最终条件重新验证，不能沿用旧字节阈值假设。

FTS typo 拒绝保持不变：未知 DDL 选项、错误参数名仍要报错，不能因为自动规划而吞掉。

## 6. 参数分类与精简边界

| 类别 | 代表参数 | 是否可自动/隐藏 | 理由 |
|---|---|---|---|
| 语义与召回取舍 | `distance_type`、`nprobes`、`ef`、`refine_factor`、`k`、`candidates`、`rrf_k`、`prefilter`、`lower_bound`/`upper_bound`、`fast_search`、`bypass_vector_index` | 不可一概隐藏 | 直接影响候选、召回、过滤与排名 |
| 资源预算 | `batch.chunk.bytes/queries/min.queries`、`payload.deferral.chunk.rows/fetch.tasks`、`dataset.lease.max.entries/max.age.ms/idle.timeout.ms`、`metadata.cache.entries`、native cache backend/budget | 必须保留可控入口 | 涉及 executor/driver 内存、并发和凭证寿命 |
| 写权限与持久化 | `fts.stats.sidecar.enabled`、`fts.stats.vocabulary.enabled`、`executor_credential_refresh` | 必须保留 | sidecar 会真实写 `_lance_spark/`；只读存储不能自动开启 |
| 诊断观测 | `fts.profile.enabled`、plan/metric 日志 | 保留 | 这是 profiling/计时诊断，不是被否决的 profile preset |
| 兼容与回退 | `distributed.enabled`、`fts.distributed.enabled`、`payload.deferral.mode=off`、`batch.merge.mode=spark` | 阶段保留，后续兼容弃用 | 用于回滚、对照和排障；不能直接删除 |
| 可自动判断的执行细节 | 路径选择、安全 fallback、affinity 偏好、受支持计划内的 `auto` deferral、dataset/metadata cache 复用、列裁剪、批量共享 scan、有界归并 | 可以自动，但需可解释 | 不改变用户语义合同，属于逻辑优化 |
| grouping | `segment.grouping.enabled`、`fts.segment.grouping.enabled` | 暂不自动启用 | 需要真实部署证据；未批准 A/B，不预写结论 |

可自动兼得的优化包括：避免在全局 top-k 前重复读 payload、复用固定版本 dataset、缓存版本级规划元数据、缩小 columns、批量共享 native scan、有界 top-k 归并，以及能力不足时的正确 fallback。它们共同的前提是**不改变候选/排名合同**；任何会改变 recall、过滤顺序或 tie 边界的做法都不是“无损自动”。

## 7. 错误边界与可观测性

自动规划不能把以下错误变成静默成功：

- 无 metric 且同列多索引；多个同 metric 匹配索引的当前歧义。
- 显式 index 与 metric 冲突；显式 index 在 namespace 无法 honor。
- `bypass_vector_index=true` 与 `fast_search=true` 同时出现。
- 批量查询退到无法提供 `query_id` 的路径。
- FTS 未知选项/typo；部分覆盖却返回不完整结果。
- fallback 后 snapshot 缺失导致 ranking/payload 跨版本。

需要保留的可见信息：实际执行路径、fallback 原因、选中的索引名与 metric、是否 bypass、filter 的 pre/post 语义、snapshot/version、deferral 是否启用、batch chunk 计划。`fts.profile.enabled` 继续提供 FTS 规划和 task 计时，不得删除或改名。

## 8. 与 #3357 的集成约束

#3357 在另一会话修改 `LancePayloadDeferral.scala`、`LanceSearchTableFunctions.scala` 和 `docs/src/config.md`，与本路线 #3359/#3360 有共享文件。集成时必须：

- 以 #3357 最终判据为准，不在本路线文档或实现里硬编码旧 32 MiB 阈值。
- 保留 `off` 一键回滚；`force` 仍要求延迟计划并清楚失败。
- fallback 不能假设向量 deferral 永远可用；namespace/flat 路径可能没有对应 snapshot 或 rowid fetch 合同。
- 合并后重跑 `SELECT *`、窄投影、filter、batch、k=10/100/2000 的语义探针，确认候选、距离、rowid 顺序和 query_id 不串。

## 9. 分阶段落地与验收

### 9.1 阶段顺序

1. **#3361 文档**：废弃 profile 稿，建立本路线与参数分类，修订 config/search-guide。
2. **#3359/#3360 立即实施**：TDD、针对性测试、真实本地 Spark smoke；root 按共享文件顺序集成。
3. **#3362 能力补齐**：在 #3359 验收后核实 native/JNI 与 Spark 语义；涉及构件、集群或长时任务先请示。
4. **#3363 参数收敛**：#3359/#3360 已验收后，即可独立 worktree 与 #3362 并行开发；逐项建立读取点、资源/权限边界和兼容弃用方案，集成时检验 native 新旧能力与降级组合；不删文档冒充完成。

### 9.2 验收矩阵

| 范围 | 必须覆盖 |
|---|---|
| 向量 fallback | 单查询 postfilter、`prefilter=false`、bounds；offset/version；WARN/EXPLAIN 原因；`query_parallelism` 提示忽略 |
| 向量显式契约 | 命名索引、fast_search、bypass、metric 冲突；不能 fallback 的场景明确失败 |
| 索引选择 | 唯一 metric 匹配且不是 manifest 第一；无匹配 flat；多个同 metric 歧义；无 metric 多索引歧义 |
| 批量 | 继续分布式；`query_id`、chunk、bounded merge、snapshot 不变 |
| FTS 降级 | `SEARCH`/`lance_match`；k=10/100/2000；indexed+unindexed fragment；完整覆盖不退化 |
| FTS deferral | auto/off/force；fallback 后无 missing snapshot；pinned version 一致；typo 仍拒绝 |
| #3357 兼容 | 新 deferral 判据、窄投影/`SELECT *`、filter、batch、rowid 顺序 |
| 参数边界 | sidecar 只读权限、cache/chunk/lease 内存与凭证寿命、diagnostics 保留 |
| 文档 | 当前事实与 planned 状态分开；不出现 profile/preset 或新 exact 会话开关 |

性能验收另行授权，使用冻结数据、索引、query/truth、资源和缓存口径。路线 A 的 fallback 可能牺牲性能，不能把“语义正确”描述成“没有成本”；grouping 是否启用必须由真实 A/B 决定。

## 10. 第一阶段验收记录（2026-12-02）

第一阶段未引入 profile/preset，也未执行 benchmark。集成验证：base 61 tests、Spark 3.5 模块 135 tests，全为 0 failures/0 errors/0 skipped；另用全新 JVM 的本地 Spark 应用做 10 个 smoke 回归，覆盖 namespace 后过滤/距离范围、版本与分页、非首个匹配索引、无匹配平扫、同度量歧义、FTS 部分覆盖/空表/资格检查后 append。FTS 同时覆盖两种 SQL 入口及 k=10/100/2000。测试自身关闭 session 并清理其创建的表。

EXPLAIN 的 namespace scan 会直接给出 fallback 原因。分布式 scan 在执行前展示 metric 选择策略，完成元数据规划后展示实际 index 或 exact-flat；日志在规划缓存命中时仍明确记录平扫降级。描述 plan 不额外触发索引 I/O。native 部分覆盖 BM25 的既有评分局限仍然存在；新增覆盖检查有规划成本，未测性能，不声称零开销。#3357 的邻会话改动未混入本阶段。

## 11. 第二阶段进展：Spark 后过滤与 native 验证分开验收

Spark 后过滤已用真实 namespace golden 证明顺序：`k=2, offset=1, filter='id>=1'` 先取最近三行 `[0,1,2]`，过滤为 `[1,2]`，再 offset 得到 `[2]`。分布式路径按同样顺序执行，不补齐被过滤的候选；批量在每个 `query_id` 内独立 top-k 后过滤。过滤引用的存储列只在内部读取，最终投影仍按用户声明；普通比较、AND/OR/NOT、IS NULL 和字面量 IN 使用保守 AST 白名单，其他表达式保留正确退路。`prefilter=true` 仍下推 native，不受该后过滤白名单限制。后过滤采用 fused 读取，显式 `force` 和非法 deferral mode 会明确失败。

验证：base 19 例、Spark 3.5 定向套件先通过 117 例（含 indexed/unindexed、batch、payload deferral 回归），另 6 例全新 JVM 本地 Spark smoke 覆盖分页 golden、NULL 与过滤专用列、命名索引、native 复杂预过滤、版本与 force 边界。随后邻会话 #3357 以 `d5fb37b` 合入，集成保留其 `vectorPlan` 的 k 窗口和回表切片，后过滤仍保持 fused；新组合重新通过 125 例目标测试及 base 19 例，均为 0 failures/errors/skipped。后过滤已合入 `dev=9627b79`。未跑全量或性能基准。

Native 源码补丁为 lance-fork `ebd4bf5`：Java Query 新增可选 Float bounds，真实 `blocking_scanner` 与 FFI Query 转换都透传；只改其中一条入口不能证明 Scanner 生效。纯 Java API 2 例通过，旧 internal.7 native 的四组真实边界回归先失败，证明不能用旧库做新 Java API 的验收。用户已明确批准 shai 独立目录的 Linux 功能构建与回归；macOS 构建和构件发布未获本次授权。新运行时验证及配套 artifact/pin 完成前，连接器仍使用 internal.7，距离边界继续降级；#3362 不提前完成；#3363 已按用户新指示在独立 worktree 并行开发，不能假设尚未验收的 native API 已可用。

## 12. 第三阶段与 native 运行时验收（2026-12-02）

参数收敛按用户指示在独立 worktree 并行开发，收窄为三项可证实的改动，其余 22 个配置不动：

1. **执行路径默认按能力选择**。`spark.sql.lance.search.distributed.enabled` 与 `spark.sql.lance.search.fts.distributed.enabled` 未显式配置时默认走分布式；语义不满足时沿用既有降级（向量单查询退 namespace、FTS 部分覆盖退融合扫描），显式 `false` 保留为逃生口。不新增 `auto` 枚举、profile 或 exact 会话开关。
2. **批量合并只保留一条实现**。`batch.merge.mode=spark` 的 Spark window 计划被删除；旧值作为兼容别名映射到 `bounded` 并只 WARN 一次，非法值仍在规划期报错，因此候选 materialize 风险不再由配置选择决定。
3. **缓存关闭收敛到 `entries=0`**。`metadata.cache.enabled=false` 作为兼容别名等价于 `entries=0`，且优先于 `entries`（避免旧配置意外重新开启缓存），同样只 WARN 一次。
   `dataset.lease.enabled` **不**做同样收敛：`max.entries=0` 只是不保留空闲 entry，并发同 key 仍共享一次 open，而 `enabled=false` 完全绕过 registry，二者不等价。

配套修掉一个真实回归：FTS 默认改分布式后，`LIMIT` 仍要先记录再交还 Spark，否则 namespace fallback 会以 `Integer.MAX_VALUE` 读全量匹配。新增回归覆盖无排序 `LIMIT` 的 namespace k 与旧别名不再产生 window 计划。

Native 运行时验收（获批的 shai Linux 独立构建，未发布）：`cargo build --profile release-no-lto -j2` 退出 0，耗时约 1 小时 16 分；产物 `liblance_jni.so` 306,707,792 字节，SHA256 `708a6dd3…9451f066f`。真实 `VectorSearchTest` 5 例（边界 API + flat/IVF_FLAT × pre/post）0 失败 0 错误 0 跳过；以 internal.7 编译的旧客户端在新候选 jar 上默认查询返回 `[0,1,2]`、带上界返回 `[1]`，两次 `/proc/self/maps` 确认加载的正是上述库。候选 jar `c1fff44e…4721ab78f` 与 POM `f9066887…a65074e407` 仅用于 Linux 验证，`mvn package` 因 ShadeMojo 等待 Central 源码 classifier 被人工终止（退出 143），**不能记为打包通过**。

连接器侧据此加入能力桥接：绑定暴露可选 Float bounds 时把上下界传给 `Query`；旧绑定保持 namespace fallback，批量/命名索引等无法等价降级的组合仍明确失败。反射只用于判断 API 是否存在，不作为 native 正确性证据；混合新旧 Java/原生构件被明确拒绝。Java 侧另有可离线复现的正向证据：用候选 jar（sha256 `c1fff44e…4721ab78f`）替换 classpath 后，在不加载任何原生库的情况下调用桥接，`available()` 为真，上下界分别写入 `Optional[1.0]` / `Optional[25.0]`，单边边界不会污染另一侧，未请求时保持为空；旧绑定路径由 `LanceVectorDistanceBoundsTest` 覆盖，请求边界时抛出可读的 `UnsupportedOperationException` 而不是静默丢弃。原生提交 `ebd4bf5` 已 fast-forward 合入 lance-fork 的 `internal/14.0.3`（本地分支，未推送）；构件发布仍未进行。

集成后另跑 base 模块全量 1001 例，0 失败 0 错误 0 跳过。发布与 macOS 构件仍未授权，因此"发布版本上 bounds 可用"这一条不能声称已完成。macOS 构件与正式发布未获授权，`internal.7` 未被覆盖，因此当前分发的连接器仍走 bounds 降级路径。

## 13. 构件收口：internal.8 发布与 pin 升级（2026-12-03）

用户确认继续收口后，把距离边界的 native 补丁做成可分发构件并升级连接器 pin，而不是让 dev 继续 pin 在不含 bounds 的 internal.7：

- lance-fork 在 `ebd4bf5` 上把版本升到 `14.0.3-internal.8`（`53f72db`），按既有内部流程打包双平台库，发布到 fork 的 GitHub Packages；`internal.7` 未覆盖。jar 209,365,334 B sha256 `4ea372a6…f51ad5`，内嵌 linux-x86-64 `.so`（306,707,792 B，`708a6dd3…`）与 darwin-aarch64 `.dylib`（260,860,176 B，`0fd28e77…`）；空仓库解析与嵌入库 sha 校验均通过。
- `lance-spark` 的 `dev` 把 `<lance.version>` 从 `14.0.3-internal.7` 升到 `14.0.3-internal.8`。这是行为分界：internal.7 没有 bounds native，默认构建下边界静默降级；internal.8 下 `[lower, upper)` 在 native 搜索内生效，批量与命名索引不再失败。旧客户端（internal.7 编译）在新 jar 上运行通过。
- 验收：Linux 侧同 commit 的两 fragment 测试 5/0/0/0、旧客户端兼容与正式 jar 的 JNI 加载均通过；macOS 侧 bounds 测试 2/0/0/0；连接器 base 全量 1001 例、3.5 目标集 283 例（2 例 SEARCH structuredQuery 能力跳过），0 失败 0 错误。

剩余限制：macOS 库是 release-no-lto（非 fat LTO），性能数字不可与 release 构件对比；GitHub Packages 仍需 token；SEARCH structuredQuery 跳过项需 `lance-core` 后续补能力。详见 `docs/design/internal-core-internal8.md`。
