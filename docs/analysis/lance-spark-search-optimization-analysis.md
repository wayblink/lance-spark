# lance-spark 在 Lance 上的向量与文本检索优化分析

日期：2026-11-25

分析基线：`lance-spark` 主线 `d55b2e8`（`0.9.0-beta.2`，`lance-core 12.0.0`）。对照实现为工作区 `/Users/jyxc-dz-0101035/workspace/iceberg` 的 `iceberg-index` 分支 `b0ea0e304e`；历史端到端数据来自 `iceberg-tools-wt/3233` 的 R3/R2 产物。本文只做代码和已有运行证据分析，不在本轮提交长 benchmark。

## 结论先行

`iceberg-index` 在当前暖态向量和文本查询中更快，根因不是“Lance 原生索引算法一定比 Java 慢”，而是两套系统把搜索放在了不同的执行层：

- `iceberg-index` 自己维护 IVF/RaBitQ 和 BM25 内核，把索引文件驻留在 executor JVM，搜索阶段只返回 `(data_file, row_position, score)`，全局 top-k 之后再按命中位置窄列回表。
- `lance-spark` 把向量搜索交给 Lance Dataset/JNI。分布式路径按“一个索引段或一个未覆盖 fragment 一个 Spark input partition”执行；每个 task 都打开 Dataset、创建 scanner、加载 Arrow batch，然后由 Spark 做全局排序和 limit。默认 namespace 路径则只有一个 input partition，并通过 `queryTable` 取得完整 Arrow IPC 响应。

因此，当前最值得做的不是重写 IVF 或 BM25，而是把 `lance-spark` 的执行形态从“每段独立打开、每个查询独立提交、每段先回表、Spark 再归并”推进到“批量查询、打开一次复用、候选先归并、窄列回表、可观测可调度”。

推荐优先级如下：

1. **P0：批量查询进入主线，并让一个 task/scan 回答一批 query。** `dev/card/3233` 的 `b102cc7` 已经有 `Query.setKeys` 批量路径，但主线 `d55b2e8` 没有，不能把 dev 的结果当作当前版本能力。
2. **P0：把搜索 scan 的投影、任务打开、JNI/Arrow、候选数量、归并时间接入 Spark metrics。** 现在普通 Lance scan 有这些指标，搜索专用 scan 没接，无法证明时间到底花在 native 打分、对象存储、打开 Dataset、Arrow batch 还是 Spark merge。
3. **P0/P1：减少固定任务成本。** 对小段做成本感知的 segment/fragment coalesce，在一个 reader 内使用 `indexSegments(List<UUID>)` 搜索多个段；保留 `(distance,rowid)` 的确定性排序和 snapshot 语义。
4. **P1：把全局 `Sort + Limit` 收敛成有界 top-k/k-way merge。** 先用 Spark 3.5/4.x 的 `explain` 证明当前是否已经被优化为 `TakeOrderedAndProject`；如果没有，再实现 connector 侧的 bounded heap，避免把 `U × (k+offset)` 候选全部物化到全局排序。
5. **P1：补上 prepared index/FTS 的 executor 驻留能力，或至少复用 executor 内 Dataset/scanner 相关资源。** `LanceRuntime` 的共享 session 可能让 native metadata/page cache 命中，但它不等于 connector 已经缓存了可直接搜索的 prepared index。
6. **P1：修正 FTS 的能力探测和语义验收。** structured FTS、multi-match 的 AND/OR 语义、namespace `queryTable` 与 local fragment scan 的 ranked top-k 不能靠“测试返回了几行”证明正确。

## 版本边界

| 代码线 | 版本 | 本文含义 |
|---|---|---|
| `lance-spark` 主线 `d55b2e8` | `0.9.0-beta.2` / `lance-core 12.0.0` | 当前源码审查和旧镜像能力基线；只有单 query `setKey` 路径 |
| `lance-spark-wt/sync-091`，`b102cc7` | `0.9.1-beta.1` / `lance-core 14.0.3` | 已出现 `Query.setKeys` 批量路径；属于 dev，不能反推主线 |
| `iceberg`，`b0ea0e304` | `iceberg-index` 分支；`lance` format module 依赖 `lance-core 5.0.0-beta.6-poc1` | Lance 只负责数据文件读取；向量/BM25 使用 `index-vector`/`index-text` 自有内核 |

这几个版本没有对齐。即使两侧都读 Lance，JNI/native 行为、缓存和 API 能力也不能直接认为相同。

## lance-spark 当前执行路径

### 向量检索

Spark 3.5 扩展在 `lance-spark-3.5_2.12/src/main/scala/org/lance/spark/extensions/LanceSparkSessionExtensions.scala` 注册 `vector_search`，函数实现位于 `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala:50-101`。参数在分析期被解析为 foldable literal；当前主线没有可接收 query DataFrame 的 batch API。

`relation()` 根据 `spark.sql.lance.search.distributed.enabled` 分为两条路：

- 默认 namespace 路径：`LanceSearchScan.planInputPartitions()` 固定一个 `InputPartition`（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceSearchScan.java:24-59`）。reader 调 `namespace.queryTable(...).getData()`，先把完整 Arrow IPC 响应放进 `byte[]`，再由 `ArrowFileReader` 读取（`LanceSearchColumnarPartitionReader.java:79-95`）。namespace 已经返回排名结果，connector 不再自行做向量全局排序。
- 分布式路径：`LanceDistributedSearchScan.planPartitionsOnce()` 在 driver 打开 Dataset，枚举 fragment、读取 index description/statistics、解析索引覆盖，得到 `U = live index segments + uncovered fragments` 个 input partition（`LanceDistributedSearchScan.java:112-245`）。每个 executor task 再执行 `ExecutorNamespace.acquire → Utils.openDatasetBuilder(...).build() → dataset.newScan(ScanOptions.nearest(...)) → scanBatches()`（`LanceDistributedSearchColumnarPartitionReader.java:114-130`）。索引段使用 `indexSegments(UUID)`，未覆盖 fragment 使用 `fragmentIds` 并强制 `use_index=false`（同文件 `141-189`）。

分布式 logical plan 在 `LanceSearchTableFunctions.scala:304-360` 包了一层全局 `Sort(distance ASC, rowid ASC)` 和 `LocalLimit/GlobalLimit`。即使用户不要求 rowid，也会内部读取 rowid 作为确定性 tie-break。代码能证明的是“全局排序语义”；Spark 是否在具体版本把它优化成 `TakeOrderedAndProject`，需要 `explain`，不能静态断言一定发生完整 shuffle。

### 文本检索

`SEARCH` 在 `LanceSearchTableFunctions.scala:104-159` 构造 `FullTextQuery`，在 relation 上加 `_score DESC` 和 `LIMIT`。有 `queryTable` 能力时通常是单分区 namespace 查询；不满足条件时会走 per-fragment Lance scan。local FTS 的成本形态与 namespace 全局 top-k 不同，不能只看 Spark partition 数就断言 native 内部一定单线程。

`AbstractLanceFtsPredicateRule.scala:65-107` 只把一个顶层 AND 的 FTS 谓词下推，OR/NOT/多 FTS 组合会被拒绝。当前测试和注释对 structured FTS 的 namespace 支持存在矛盾：部分测试 `@Disabled`/`xfail`，另有真实 namespace top-N 用例。因此正确结论是“能力和语义需要短 smoke 重新确认”，不是直接断言目录 namespace 一定不支持。

### 混合检索

`HYBRID_SEARCH` 不是分布式向量路径。`LanceHybridSearchScan` 固定一个 input partition；`LanceHybridSearchRowPartitionReader` 先执行一次 vector `queryTable`，再执行一次 FTS `queryTable`，把两侧结果复制成 `List`/`Map`，按 row id 做 RRF，再全量排序（`LanceHybridSearchRowPartitionReader.java:61-100,102-148`）。它存在额外的两次请求、逐行 copy、HashMap 和全量排序成本，应单独优化，不能混入 VECTOR_SEARCH 的归因。

## iceberg-index 为什么在暖态占优

`iceberg-index` 的搜索不调用 Lance Dataset nearest/FTS。向量由 `VectorIndexAdapter → IvfKernel/RaBitQQuantizer` 搜索；文本由 `TextIndexAdapter` 自己的 posting/BM25 搜索。Lance 只在命中 row positions 后通过 `LanceFormatModel` 做窄列位置回表：`LanceFormatModel.ReadBuilder.positions → LanceFileReader.readAll(columns, ranges, batchSize)`。

对照实现的关键结构差异如下：

| 维度 | iceberg-index | lance-spark | 对性能的含义 |
|---|---|---|---|
| 索引驻留对象 | 向量 cache 可驻留解析后的 payload、list directory、centroids、quantizer、prepared search | `LanceRuntime` 可复用 session/native cache，但 connector 没有按 index segment 管理 prepared search 的显式驻留合同 | “暖”两边不是同一种暖；Lance page/metadata cache 命中不能等价于 prepared index 命中 |
| 文本 cache | `PreparedShard` 当前主要保存 `byte[]`；`open()` 会重新 decode | Lance FTS 由 namespace/native 或 fragment scan 处理 | iceberg 文本 cache 只省对象存储读，仍有解压、posting/document 对象和 BM25 打分；它本身仍有优化空间 |
| 任务单位 | 一个 index file 一个 Spark task；一个 task 可打开一次索引并循环多个 query | 一个 segment/fragment 一个 input partition；每个 task 打开 Dataset/scanner | 小段多时，Lance 的固定 open/scan/task 调度成本会被重复支付 |
| 批量 | `DistributedIndexSearch.searchBatch` 在 task 内一次打开并准备 index，再循环 query | 主线只有单 query；100 次调用会重复 Spark action、规划和 task reader | 批量是当前最直接的结构性差距 |
| 结果传递 | 先返回地址和 score，bounded top-k 后再按位置回表；可只读请求列 | native scan 内候选、refine 和 output columns 一起完成；每段先返回本地 top-k，Spark 再全局排序 | Lance 链路更短，但可能在全局胜者尚未确定前就为每段读取 payload；列宽会显著放大成本 |
| 返回格式 | 某些 CALL/index-hit 入口会整行 JSON/driver 物化；表函数可窄列 | 分布式向量 reader 是 Arrow ColumnarBatch；默认 queryTable 先完整 `byte[]` 再 ArrowFileReader | 不能把某个入口的端到端数字直接当索引内核速度 |
| FTS 全局统计 | 已发布 snapshot statistics 时只读 query terms；否则分布式合并 | 依赖 Lance namespace/local scan 的实现形态 | 需先确认实际计划和 structured query 语义再比 BM25 |

文本侧还要特别防止一个误判：`iceberg-index` 的 `PreparedShard` 不是已经解码好的 posting cache。`TextIndexAdapter.java:253-260,353-388` 表明它保存 payload bytes，`TextIndexPayload.shard` 会解压文档长度和 query terms 的 posting，`TextIndexAdapter.scoreCandidates` 再遍历 posting 构建 score map 后才做 top-k。因此未来如果只增加 payload residency，暖态仍可能受常见词 `O(df)`、解压、对象分配和 GC 限制。

## 已有暖态数据能说明什么

以下是 R3/R2 的历史证据，使用前必须读完表下注释；它们不能直接当作当前主线 `d55b2e8` 的完整基线。

### 向量：暖态 p50 只说明端到端差距，不说明 native 打分占比

| 数据集 / 场景 | k | iceberg-index 暖态 p50 | lance-spark p50 | 可用解读 |
|---|---:|---:|---:|---|
| 10M 单查询 | 10 | 2,088 ms | 9,025 ms | 小 k 下 iceberg 端到端明显更快 |
| 10M 单查询 | 100 | 7,766 ms | 12,244 ms | 差距收窄；返回列和入口影响很大 |
| 10M 单查询 | 2,000 | 68,155 ms | 28,998 ms | lance 反超；大 k 的回表/返回口径主导，不能据此说 Lance 内核全面更快 |
| 100M 单查询 | 10 | 4,604 ms | 40,388 ms | 小 k 下差距很大 |
| 100M 单查询 | 100 | 8,593 ms | 78,176 ms | 差距仍很大 |
| 100M 单查询 | 2,000 | 149,760 ms | 219,832 ms | 差距收窄；两侧样本少、尾延迟不能过度解读 |

这些数字来自 `iceberg-tools-wt/3233/docs/r3-standard-table-2026-11-24.md`，但存在边界：R3 的 Lance 镜像不是当前主线；10M k=100/k=2000 的部分 truth 只有 10 个 id 或缺 query truth，不能把表中 `recall@k=1.00` 当作完整 k 的召回证明；本地旧 events 副本还出现过与最终接受 attempt 不同的 p50。100M k=2000 的 driver 事件更能说明归因风险：某 iceberg 样本约 146.6 s 中，索引搜索 `collectAsMap` 只有约 1.39 s，后续 `countByValue` 约 43.5 s、`collectAsList` 约 100.3 s。总耗时主要是回表、计数和调度，不能归因给向量索引打分。

纯 Lance 另一条证据显示 100M k=100/k=2000 的 distributed scan 仍输出全表字段，即使外层只选择 `doc_uuid,_distance`；driver 计划中可见约 317 个 output partitions 和宽 schema。因此当前端到端数字混入了 native scan 的列读取、Arrow 回表、局部 k 和 Spark 合并成本。要比较算法，必须先固定返回列并采集阶段计时。

### 文本：当前可确认的是入口和回表形态

R2 的 10M 同口径结果如下：

| 入口 | iceberg-index warm_min p50 | lance-spark p50 | 解释 |
|---|---:|---:|---|
| iceberg CALL，整行 | 798 ms（缓存关）/ 793 ms（缓存开） | — | 改写后二次方位置过滤已修复；整行回表仍是主成本 |
| iceberg SQL 改写 | 770 / 428 ms | — | 列裁剪后缓存收益明显 |
| iceberg 表函数，单列 | 863 / 489 ms | — | 更接近索引 + 窄列回表 |
| lance `lance_match` | — | 3,040 ms | 入口、namespace/native、列宽和 FTS 语义仍需对齐 |

来源：`iceberg-tools-wt/3233/docs/bm25-full-2026-11-24-r2.md`。R2 已推翻早期“CALL 慢是 BM25 内核慢”的结论：CALL 从约 5.65 s 降到约 0.8 s，主要来自回表位置过滤从 `ArrayList.contains` 改为排序数组二分、释放窗口/广播，以及 SQL 改写的列裁剪；表函数本身基本持平。这个教训直接适用于 lance-spark：先把 output projection、回表和固定打开成本量出来，再谈索引算法。

## 优化空间：按收益和依赖排序

### P0：connector 内可落地

**1. 把 query projection 变成搜索计划的一等信息。**

当前 `VECTOR_SEARCH(columns => ...)` 可以下推列，但外层 `SELECT doc_uuid FROM VECTOR_SEARCH(...)` 不一定能反向改变 TVF 已生成的 output columns；未指定时 native scan 可能输出整表。应让 V2 search relation 支持 projection pushdown，至少保证搜索阶段只取 `rowid + distance/score + 用户最终列`，并在必要时把候选阶段和最终 payload 阶段分开。使用侧在功能不变前提下立刻指定 `columns`，这是当前最安全的优化。

验收要看：输出一列与输出 96/全列的 `bytes_read`、Arrow batch 数、JNI batch load、task wall time；答案和 rowid 顺序必须一致。

**2. 接入搜索专用 metrics。**

普通 `LanceScan` 已有 `scannerCreateTimeNs`、`batchLoadTimeNs` 等 `LanceCustomMetrics`，但 `LanceDistributedSearchScan` 没有 `supportedCustomMetrics()`，`LanceDistributedSearchColumnarPartitionReader` 也没有对应 tracker。补充以下字段：driver planning、index discovery/statistics、task open Dataset、scanner create、batch load、bytes/batches、indexed/fallback units、candidate rows、local top-k rows、Spark merge time。没有这组指标，就不能判断优化是否真的减少 native CPU 或只改变了调度。

**3. 在主线接入批量 query。**

主线 `LanceSearchQuery` 只有一个 `vector`，`LanceDistributedSearchColumnarPartitionReader` 只调用 `Query.Builder.setKey`。dev `b102cc7` 已有 `setKeys`，建议把它作为独立能力回合并主线，设计为一条 TVF/内部 API 接收 query table 或 query matrix，并在每个 task 中打开一次 Dataset/scanner 后回答多个 query。批量结果必须携带 query id，按每个 query 独立 top-k 返回。

不要把“连续执行 100 次单 query”称作批量。历史探针已显示，同一 Dataset handle 连续 query 明显比每条新开 handle 便宜；dev 批量路径也已能把 10 query 的总时间从循环量级压下去，但旧镜像 R3 不具备该入口。

**4. 规划阶段缓存 index metadata。**

`LanceDistributedSearchScan` 每个 Scan 对象只缓存一次 `plannedPartitions`。跨 action 仍可能重复 `describeIndices`、`getIndexes`、`getIndexStatistics` 和 metric details 读取。可按 `(catalog/table id, pinned version, vector column, index name)` 缓存 manifest coverage、metric、segment UUID 和 fragment bitmap，并在 version/ref 变化时失效。若 query 已显式提供 distance metric，避免为非 mixed plan 提前读取昂贵 statistics；显式 index 仍必须校验 metric。

**5. 验证并启用 bounded top-k。**

先对 Spark 3.5/4.x 的实际物理计划执行 `explain`，确认 `Sort + Limit` 是否被下推为局部 top-N/TakeOrdered。若没有，改为每 partition 保留 `(distance,rowid)` 有界堆，最终做 k-way merge。这个改动的收益随 segment 数 `U`、k 和 offset 增长，但必须保留 deterministic tie-break。

### P1：需要 Lance core/JNI 或跨层配合

**6. segment/fragment coalescing。**

当前一个 segment 一个 input partition，导致每个 task 都付 Dataset.open/newScan/scanBatches 的固定成本。可以在 driver 按估算行数、索引字节和 fragment 数把多个 segment 合并到一个 partition，并在一个 `ScanOptions.indexSegments(List<UUID>)` 中执行；或者在一个 executor reader 中顺序处理多个 unit 并共享 Dataset。需要验证：一个 task 内多 segment 的 native top-k 语义、失败重试、prefilter/filter 和 mixed plan 的 exactness。

不要简单按段数平均分组。应按候选量/索引字节/预计 nprobe 工作量做成本平衡，否则会把尾部从 task 数问题变成 straggler 问题。

**7. 提供流式 queryTable/Arrow C stream。**

默认 namespace 路径把 `queryTable(...).getData()` 整包物化成 `byte[]`，大 k、宽列和大 FTS 结果会形成峰值内存和一次额外 IPC 缓冲。需要 namespace/core 提供分块或 Arrow C stream 接口，connector 直接按 batch 消费。它主要改善峰值内存、首批延迟和宽结果，不会直接减少 native 打分。

**8. 明确 prepared index residency。**

如果目标是和 `iceberg-index` 的暖态驻留竞争，需要 Lance core 暴露可观察的 index cache/residency 语义：缓存单位、预算、命中、bytes、覆盖、版本和并发。仅复用 `LanceRuntime` 的 session 不足以证明 index 已 prepared；如果 native 已有 cache，也要把 entries/bytes/hits/coverage 接到 Spark 指标中。

**9. FTS 统一 ranked top-k 与 structured query 语义。**

namespace `queryTable`、local fragment scan、structured FTS 和 string FTS 目前可能走不同实现。应先完成能力探测：是否支持 structured query、是否支持 score、是否能在 namespace 内做全局 top-k、是否能传 requested columns。multi-match 的 AND/OR 需要用严格结果集验收，不能以“返回结果是期望集合的 superset”通过。只有语义稳定后，才适合做 local per-fragment bounded top-k 和跨 fragment merge。

### P2：架构级选项

**10. 将搜索服务从通用 Spark scan 中抽出。**

如果目标是在线重复查询的最低延迟，Spark connector 的语义（task 调度、snapshot、Arrow、全局 sort、回表）本身会形成固定下限。可以保留 `lance-spark` 作为分析入口，同时提供 executor-local 或独立 search service：长生命周期驻留 prepared index，批量接收 query，返回 row ids/score，再由 Spark 做窄列回表。这个方向改动大、部署复杂，只有在 P0/P1 后仍无法达到目标时才值得做。

不建议首轮就在 lance-spark 中重新实现一套 IVF/BM25 Java 内核：这会造成两套索引格式、两套构建/刷新/删除语义和两套 recall 口径，维护成本大于当前已确认的执行层收益。

## 不建议优先投入的方向

- **先优化 IVF 训练或建索引。** 本问题是查询差距；构建快慢不能直接解释暖态查询。除非指标证明 query CPU 在 native assign/scan 占主导，否则先做执行和回表。
- **把 Java/Rust 作为根因。** 当前数据没有证明语言本身导致差距；固定 open、task、投影、回表和 batch 形态才是可操作变量。
- **盲目增加 executor 数。** task 数由 segment/fragment 决定，增加 executor 可能只增加空闲资源；先做 task coalescing 和成本平衡。
- **把 range-read 当首要优化。** 历史同应用对照显示 range-read 没有稳定净收益，不能代替 projection、prepared cache 和批量路径。
- **只看 cache hit。** `iceberg-index` 文本 cache hit 仍可能重新解码 posting/doc-length；Lance session/page cache 命中也不等于 prepared index 命中。必须同时记录解码、对象分配和 score 工作量。

## 建议的验证顺序

下一轮只需要小规模、可分阶段的探针，不需要先跑完整 10M/100M 网格：

1. 对主线和 dev 分别执行同一 SQL 的 `EXPLAIN`，确认 default/distributed VECTOR_SEARCH 的物理计划、是否发生 Exchange、是否命中 TakeOrdered；记录 Spark 和 lance-core 版本。
2. 在同一小表、同一索引、同一 query 上接入/临时打印 planning、task open、scanner create、batch load、bytes、local top-k、global merge；先证明时间分母。
3. 固定 `k=10/100/2000`，分别测 `columns => array('doc_uuid')` 和全列；确认纯 Lance 外层 projection 是否真的传入 native `ScanOptions.columns`。
4. 固定单 query，比较每 task 一个 segment、多个 segment coalesced、同一 executor 连续 query；观察 Dataset open 次数、scanner 次数和尾延迟。
5. 加入 query batch（优先 10/100 × k=100），验证每个 query 的答案、query id、top-k 顺序和 snapshot 一致性；与循环单 query 比较时只比较同一入口、同一回表列、同一资源。
6. 文本单独做 structured FTS smoke：match、phrase、multi-match AND/OR、filter、score、limit、requested columns，分别验证 namespace 和 local fragment 路径。通过后再测 BM25 latency。
7. 最后才做标准暖态性能表。报告必须写清：executor 数与 core/heap、driver、cache bytes、索引段/文件数、nprobe/refine、query 数、返回列、recall truth 完整性、实际 index name、以及是否发生回表。

最终目标应当是把端到端时间拆成“规划 / task open / native index scan / Arrow batch / global top-k / payload 回表 / 输出编码”七段。拿到这七段后，才能决定下一步是优化 Spark 计划、Lance JNI、索引驻留，还是回表协议；在此之前，把所有差距归结为“Lance 原生索引慢”都不够准确。
