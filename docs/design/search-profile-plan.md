# 检索 profile 配置收敛设计

> **历史提案，不实施。** 2026-12-02 用户已否决引擎层 profile/preset，明确按“先降级、再补能力、最后收敛参数”的路线 A 推进。本文仅保留为历史设计与论证记录，不代表当前实现或后续方向；现行路线见 [检索自动规划与参数精简路线](search-automatic-planning-plan.md)。现有 `spark.sql.lance.search.fts.profile.enabled` 是 profiling/计时诊断开关，不属于被否决的 profile 预设，继续保留。

状态：历史设计稿，未实现；原基线 `dev=f5c94f1`（card/3356 worktree）。当前代码没有 `spark.sql.lance.search.profile`，本文给出的 profile 名称、映射和校验规则均已被否决。本文不声称任何性能收益；其中涉及映射和收益的论述不能作为路线 A 的事实依据。

**清单基线提醒**：下文「25 个配置」是 `f5c94f1` 时的口径。`#3357`（`d5fb37b`）之后，向量单查询的延迟取数判据由估算字节改为 k 窗口，新增 `spark.sql.lance.search.vector.payload.deferral.auto.min.k`（默认 50）与 `...auto.max.k`（默认 1000），`min.bytes` 降为窗口外的第二触发，单查询回表也改为按排位切片并行；因此当前代码共有 27 个 `spark.sql.lance.search.*` 配置。本节清单只作历史对照，不应据此推导现行默认值，现行参数以 [配置参考](../src/config.md) 与 [检索使用指南](../src/search-guide.md) 为准。

## 1. 结论与推荐

推荐新增一个会话级配置 `spark.sql.lance.search.profile`，取值为 `default | latency | throughput | exact`。它是现有 25 个 `spark.sql.lance.search.*` 细粒度配置之上的“缺省配置层”，不是新的执行引擎，也不改变 `VECTOR_SEARCH`、`SEARCH`、`lance_match` 的返回契约。

核心规则：

1. **profile 只填未显式设置的值**：优先级为「表函数单查询参数 > 会话/启动时显式配置 > profile 映射 > 代码内建默认值」。显式 `SET` 即使设成旧默认值，也必须覆盖 profile。
2. **profile 不物化进 SQLConf**：不能实现为一组 `SET`，否则无法区分用户显式设置与 profile 注入值，后续切换 profile 也会失效。
3. **`exact` 的定义是绕过 ANN 候选生成**：对 `VECTOR_SEARCH` 注入 `bypass_vector_index=true`、`fast_search=false`，让每个 fragment 以 `use_index=false` 计算精确距离，再走现有全局 top-k 归并。它不是“只打开 prefilter”或“只做严格排序”；`refine_factor=1` 也不会把近似候选变成 exact。
4. **延迟取数与 exact 正交**：延迟取数只改变 payload 在哪里读，不改变候选、距离或排名。`exact` profile 为了 plan 简单默认关闭延迟取数，但用户显式设为 `auto/force` 仍可保持 exact。
5. **v1 不统一搜索入口**：向量、文本、hybrid 的参数、执行计划和语义差异太大；profile 作为正交配置层可以同时服务现有入口，迁移成本最低。

## 2. 现状配置清单

以下清单覆盖 `dev=f5c94f1` 中 `spark.sql.lance.search.*` 的全部 25 个配置（当时的基线，非现行清单，见文首提醒）。默认值以当时的代码为准，文档只作为交叉核对。

### 2.1 执行、调度与可观测性

| 配置 | 当前默认值 | 作用 | 代码证据 |
|---|---:|---|---|
| `spark.sql.lance.search.distributed.enabled` | `false` | `VECTOR_SEARCH` 是否由 Spark executor 分布式执行；批量查询必须开启 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala:812-846` |
| `spark.sql.lance.search.segment.affinity.enabled` | `false` | 向量段优先回到曾搜索该段的 host；只是偏好，不保证落点 | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/SegmentAffinity.java:34-64` |
| `spark.sql.lance.search.segment.grouping.enabled` | `false` | 向量单查询按 host 分组段，每 core 一个 task；依赖 affinity 和可见 executor host | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/SegmentAffinity.java:37-64`、`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchScan.java:572-588` |
| `spark.sql.lance.search.fts.distributed.enabled` | `false` | 简单 FTS 查询是否按索引段分布式执行 | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/DistributedFtsSettings.java:20-21` |
| `spark.sql.lance.search.fts.affinity.enabled` | `true` | FTS 段优先回到曾搜索该段的 host | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/DistributedFtsSettings.java:49-60` |
| `spark.sql.lance.search.fts.segment.grouping.enabled` | `false` | FTS 按 host 分组段，每 core 一个 task；依赖 affinity 和可见 host | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/DistributedFtsSettings.java:62-77` |
| `spark.sql.lance.search.fts.profile.enabled` | `false` | 打开 FTS driver/task 耗时、缓存命中及结构化日志；这是观测开关，不是本文的 profile 选择器 | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/DistributedFtsSettings.java:79-91`、`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedFtsScan.java:82-84,119` |

### 2.2 Payload 延迟取数

| 配置 | 当前默认值 | 作用 | 代码证据 |
|---|---:|---|---|
| `spark.sql.lance.search.payload.deferral.mode` | `auto` | `off` 融合读取；`auto` 按成本模型；`force` 强制延迟取数并对不支持的类型失败 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LancePayloadDeferral.scala:48-74,96-135,148-182` |
| `spark.sql.lance.search.payload.deferral.min.bytes` | `33554432` | 向量单查询 `auto` 的每单元 payload 估算阈值 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LancePayloadDeferral.scala:49,70,126-129` |
| `spark.sql.lance.search.fts.payload.deferral.auto.min.k` | `25` | FTS `auto` 延迟取数窗口下界，包含该值 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LancePayloadDeferral.scala:66,73,184-193` |
| `spark.sql.lance.search.fts.payload.deferral.auto.max.k` | `200` | FTS `auto` 延迟取数窗口上界，包含该值 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LancePayloadDeferral.scala:67,74,184-193` |
| `spark.sql.lance.search.vector.payload.deferral.auto.min.k` | `50` | （#3357 之后新增）向量单查询 `auto` 延迟取数窗口下界 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LancePayloadDeferral.scala` |
| `spark.sql.lance.search.vector.payload.deferral.auto.max.k` | `1000` | （#3357 之后新增）该窗口上界 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LancePayloadDeferral.scala` |
| `spark.sql.lance.search.payload.deferral.chunk.rows` | `1024` | 每次延迟回表请求的行数上限；真实 Arrow 宽度还会进一步降低 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LancePayloadDeferral.scala:50,71,272-277` |
| `spark.sql.lance.search.payload.deferral.fetch.tasks` | `8` | 单条搜索查询延迟回表的 task 数上限（#3357 之后含向量单查询）；`0` 走单 task | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LancePayloadDeferral.scala:52-58,72,279-288` |

`SEARCH` 的 `deferral => 'off' | 'auto' | 'force'` 是单查询参数，优先级高于会话配置，见 `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala:198-204,263-300`。

### 2.3 向量批量查询

| 配置 | 当前默认值 | 作用 | 代码证据 |
|---|---:|---|---|
| `spark.sql.lance.search.batch.chunk.bytes` | `67108864` | 每个 native scan 的估算工作集预算 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceBatchChunking.scala:47-61` |
| `spark.sql.lance.search.batch.chunk.queries` | `0` | 每个 native scan 的查询数硬上限；`0` 不设上限 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceBatchChunking.scala:50-64` |
| `spark.sql.lance.search.batch.min.queries` | `1` | 每个 native scan 至少携带的查询数 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceBatchChunking.scala:53-64` |
| `spark.sql.lance.search.batch.merge.mode` | `bounded` | `bounded` 每查询有界 top-k；`spark` 使用 window plan，主要作对照 | `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceBatchTopK.scala:67-96` |

批量配置的约束在 `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceBatchChunkConfig.scala:32-55`：`chunk.bytes > 0`、`min.queries >= 1`、`chunk.queries >= 0`，启用硬上限时不能小于 `min.queries`。

### 2.4 Dataset lease、规划缓存与 FTS 统计

| 配置 | 当前默认值 | 作用 | 代码证据 |
|---|---:|---|---|
| `spark.sql.lance.search.dataset.lease.enabled` | `true` | executor 复用同一固定版本、同一凭证下的已打开 dataset | `lance-spark-base_2.12/src/main/java/org/lance/spark/internal/DatasetLeaseSettings.java:36-52,70-87` |
| `spark.sql.lance.search.dataset.lease.max.entries` | `8` | 每个 executor 保留的空闲 dataset 数量 | `lance-spark-base_2.12/src/main/java/org/lance/spark/internal/DatasetLeaseSettings.java:39-50` |
| `spark.sql.lance.search.dataset.lease.max.age.ms` | `60000` | dataset 最大复用年龄 | `lance-spark-base_2.12/src/main/java/org/lance/spark/internal/DatasetLeaseSettings.java:42-52` |
| `spark.sql.lance.search.dataset.lease.idle.timeout.ms` | `60000` | 空闲 dataset 关闭时间 | `lance-spark-base_2.12/src/main/java/org/lance/spark/internal/DatasetLeaseSettings.java:45-52` |
| `spark.sql.lance.search.metadata.cache.enabled` | `true` | driver 复用版本级搜索规划元数据 | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/SearchPlanCache.java:40-42`、`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchScan.java:485-505` |
| `spark.sql.lance.search.metadata.cache.entries` | `8` | driver 缓存的版本数；`0` 关闭 | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/SearchPlanCache.java:40-42` |
| `spark.sql.lance.search.fts.stats.sidecar.enabled` | `true` | 是否允许连接器在 `_lance_spark/` 下读写 FTS 统计侧车 | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/DistributedFtsSettings.java:23-32` |
| `spark.sql.lance.search.fts.stats.vocabulary.enabled` | `true` | 是否优先使用构建期 `corpus_stats.tdf`，旧索引回退到一次性词表导出 | `lance-spark-base_2.12/src/main/java/org/lance/spark/search/DistributedFtsSettings.java:34-47` |

## 3. Profile 语义与适用负载

### 3.1 `default`

`default` 是“当前行为”的显式名字，映射完全等于第 2 节的内建默认值。未设置 profile 时也按 `default` 处理，保证老用户零行为变化。它适合尚未测量、混合负载、需要完全控制每个细参数的场景。

### 3.2 `latency`

`latency` 面向交互式单查询、低到中并发、重复访问同一数据版本的负载：开启向量和 FTS 分布式执行，保留段亲和以利用暖缓存，但关闭 grouping，让 Spark 保持段级任务粒度，避免单个 chunk 过大造成长尾。Payload 继续使用 `auto` 成本模型；FTS 统计、dataset lease 和 driver 规划缓存保持开启，减少固定开销。

局限：affinity 只是偏好，不是缓存保证；冷缓存、动态扩缩容、host 热点或段大小倾斜时，fine-grained task 可能增加调度和打开次数。该 profile 不承诺 p95，必须用真实负载验证。

### 3.3 `throughput`

`throughput` 面向持续高并发、批量向量查询和重复文本查询：开启分布式执行与段亲和，并开启 grouping，让每个 host 按 core 组合段、减少 native scan 和调度波次。向量批量本身仍保持段级 task，因为现有 grouping 明确不适用于批量；批量的吞吐主要来自共享 scan、有界归并和 dataset lease。

局限：grouping 会降低任务粒度，在段大小倾斜、动态分配或 host 负载不均时可能放大 straggler；`spark.executor.cores` 不可读时回退为 4，可能与真实部署不符。`batch.chunk.bytes` 不随 profile 硬编码放大，因为内存预算必须结合 executor heap、payload 宽度和并发度确定。

**latency/throughput 的共同前提**：两者都默认开启 `fts.distributed.enabled=true`，而分布式 FTS 要求索引覆盖每一个 fragment；部分覆盖索引会在规划时失败，不会自动退回 namespace。用户应先 `REFRESH INDEX` / `OPTIMIZE INDEX` 把索引补到全覆盖，或显式 `SET spark.sql.lance.search.fts.distributed.enabled=false` 覆盖 profile，回到 namespace 路径。

### 3.4 `exact`

`exact` 面向正确性基线、truth 生成、回归对照和小数据量精确检索，不面向大规模低延迟在线查询。它开启向量分布式执行以并行扫描所有 fragment，但关闭向量段亲和/分组；FTS 保持现有 namespace 参考路径；payload 默认融合读取。

使用 `exact` 时要注意：它默认 `spark.sql.lance.search.distributed.enabled=true`，因此带 `filter` 的向量查询必须显式给出 `prefilter => true`，否则会按现有分布式约束规划失败；需要保留 namespace 默认 post-filter 语义时，显式 `SET spark.sql.lance.search.distributed.enabled=false`。profile 不替用户选择 filter 语义。

精确定义见第 6 节。`exact` 不保证 hybrid 融合结果精确，也不改变 filter 的 prefilter/postfilter 语义。

## 4. 完整配置映射

下表是提案值，不是当前实现。`default` 列同时是未设置 profile 时的行为。

### 4.1 执行与调度

| 配置 | default | latency | throughput | exact |
|---|---|---|---|---|
| `spark.sql.lance.search.distributed.enabled` | `false` | `true` | `true` | `true` |
| `spark.sql.lance.search.segment.affinity.enabled` | `false` | `true` | `true` | `false` |
| `spark.sql.lance.search.segment.grouping.enabled` | `false` | `false` | `true` | `false` |
| `spark.sql.lance.search.fts.distributed.enabled` | `false` | `true` | `true` | `false` |
| `spark.sql.lance.search.fts.affinity.enabled` | `true` | `true` | `true` | `true` |
| `spark.sql.lance.search.fts.segment.grouping.enabled` | `false` | `false` | `true` | `false` |
| `spark.sql.lance.search.fts.profile.enabled` | `false` | `false` | `false` | `false` |

`exact` 的 FTS affinity 保留当前默认值，但由于 `fts.distributed.enabled=false`，它在 reference 路径上不产生作用；这样避免 profile 无意义地改变无关配置。

### 4.2 Payload 延迟取数

| 配置 | default | latency | throughput | exact |
|---|---|---|---|---|
| `spark.sql.lance.search.payload.deferral.mode` | `auto` | `auto` | `auto` | `off` |
| `spark.sql.lance.search.payload.deferral.min.bytes` | `33554432` | `33554432` | `33554432` | `33554432` |
| `spark.sql.lance.search.fts.payload.deferral.auto.min.k` | `25` | `25` | `25` | `25` |
| `spark.sql.lance.search.fts.payload.deferral.auto.max.k` | `200` | `200` | `200` | `200` |
| `spark.sql.lance.search.payload.deferral.chunk.rows` | `1024` | `1024` | `1024` | `1024` |
| `spark.sql.lance.search.payload.deferral.fetch.tasks` | `8` | `8` | `8` | `8` |

`exact` 只在 `mode=off` 时让其余延迟参数不生效；用户显式覆盖为 `auto/force` 后，这些参数重新生效，exact 候选契约不变。

表中参数是 `f5c94f1` 时的历史映射。#3357 新增的 `vector.payload.deferral.auto.min.k` / `auto.max.k` 只在向量单查询的 `auto` 分支参与决策，历史提案若仍然实施会与 `mode` 同向映射（`default/latency/throughput` 保持 auto，`exact` 随 `mode=off` 失效），本文不再展开。

### 4.3 向量批量

| 配置 | default | latency | throughput | exact |
|---|---|---|---|---|
| `spark.sql.lance.search.batch.chunk.bytes` | `67108864` | `67108864` | `67108864` | `67108864` |
| `spark.sql.lance.search.batch.chunk.queries` | `0` | `0` | `0` | `0` |
| `spark.sql.lance.search.batch.min.queries` | `1` | `1` | `1` | `1` |
| `spark.sql.lance.search.batch.merge.mode` | `bounded` | `bounded` | `bounded` | `bounded` |

Profile 不代替资源调优。批量内存预算应通过显式 `SET` 按真实 schema、k、并发和 executor heap 调整。

### 4.4 Lease、规划缓存与 FTS 统计

| 配置 | default | latency | throughput | exact |
|---|---|---|---|---|
| `spark.sql.lance.search.dataset.lease.enabled` | `true` | `true` | `true` | `true` |
| `spark.sql.lance.search.dataset.lease.max.entries` | `8` | `8` | `8` | `8` |
| `spark.sql.lance.search.dataset.lease.max.age.ms` | `60000` | `60000` | `60000` | `60000` |
| `spark.sql.lance.search.dataset.lease.idle.timeout.ms` | `60000` | `60000` | `60000` | `60000` |
| `spark.sql.lance.search.metadata.cache.enabled` | `true` | `true` | `true` | `true` |
| `spark.sql.lance.search.metadata.cache.entries` | `8` | `8` | `8` | `8` |
| `spark.sql.lance.search.fts.stats.sidecar.enabled` | `true` | `true` | `true` | `true` |
| `spark.sql.lance.search.fts.stats.vocabulary.enabled` | `true` | `true` | `true` | `true` |

### 4.5 表函数参数缺省值

| 参数 | default | latency | throughput | exact |
|---|---|---|---|---|
| `VECTOR_SEARCH.bypass_vector_index` | 不注入 | 不注入 | 不注入 | `true` |
| `VECTOR_SEARCH.fast_search` | 不注入 | 不注入 | 不注入 | `false` |
| `VECTOR_SEARCH.nprobes/ef/refine_factor` | 不注入 | 不注入 | 不注入 | 不注入；flat scan 不使用索引调参 |
| `VECTOR_SEARCH.prefilter` | 不注入 | 不注入 | 不注入 | 不注入，保持现有 filter 语义 |
| `SEARCH.deferral` | 不注入 | 不注入 | 不注入 | 不注入；会话 `mode=off` 已生效 |
| `HYBRID_SEARCH` 向量侧 `bypass_vector_index` | 不注入 | 不注入 | 不注入 | `true`，仅保证向量侧候选精确 |

`HYBRID_SEARCH` 的两侧始终走 namespace，现有 `spark.sql.lance.search.distributed.enabled` 对它无效（`docs/src/operations/dql/hybrid-search.md:69-70`）。因此 `latency/throughput` 的分布式、affinity、grouping 不改变 hybrid；`exact` 只把向量侧改为 bypass，不把 RRF 融合变成精确算法。

## 5. 优先级、显式设置识别与解析结果

### 5.1 优先级

从高到低：

1. **表函数单查询参数**：如 `SEARCH(deferral => 'off')`、`VECTOR_SEARCH(bypass_vector_index => false)`。
2. **会话显式配置**：SQL `SET`、PySpark `spark.conf.set`、JDBC/Spark Connect 服务端会话配置。
3. **启动时显式配置**：`spark-submit --conf`、`spark-defaults.conf` 等 SparkConf。
4. **profile 映射**。
5. **代码内建默认值**。

会话配置覆盖启动配置；如果某个 Spark 版本已把静态 SparkConf 合并进 `RuntimeConfig`，实现必须通过跨版本测试保证上述逻辑仍然成立。

### 5.2 如何识别“显式设置”

不能通过“值是否等于默认值”判断。例如 `SET spark.sql.lance.search.distributed.enabled=false` 虽然等于内建默认值，但它是用户显式覆盖，必须压过 `latency` profile 的 `true`。

推荐实现一个 `SearchConfigResolver`：

- 先查活跃 session 的 `RuntimeConfig.getOption(key)`；存在即显式会话值。
- 再查 `SparkContext.getConf.getOption(key)`；存在即显式启动值。
- 两者都没有才使用 profile 映射。
- profile 也没有映射时使用现有代码常量。
- 全程只读，不调用 `spark.conf.set`，不把 profile 值写回 SQLConf。

解析结果应保存每个值的来源，至少区分 `ExplicitSession`、`ExplicitSparkConf`、`Profile`、`BuiltinDefault`，用于测试和一条不含凭证的 driver 日志。来源信息不必序列化给 executor，executor 只需要最终有效值。

### 5.3 Profile 切换与缓存

Profile 在每次查询规划时重新解析，后续查询立即生效；已经构建的 scan/partition 可以保留当时的有效值快照，避免同一 DataFrame 的两次 action 使用不同配置。

Driver 的 metadata cache 继续按数据版本和请求 knob 缓存。当前 key 已包含 `index/vector_column/distance_type/fast_search/bypass_vector_index`（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchScan.java:511-531`），因此 `default/latency/throughput/exact` 的切换不会把 exact 的 flat plan 与索引 plan 混用。affinity、grouping、deferral 不影响索引发现结果，不需要进入该 cache key。

## 6. `exact` 的准确定义

> `exact` 指向量候选生成不使用 ANN 索引：所有 fragment 都以 `use_index=false` 计算查询距离，再按现有全局 top-k 契约归并。它不是“只严格过滤”“只严格排序”，也不是“把 nprobes 调大”或“加 refine_factor”。

代码依据：分布式扫描在 `bypass_vector_index=true` 时不选向量索引，并把所有 fragment 放入 fallback 集合（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchScan.java:413-482`）；fallback reader 显式调用 `q.setUseIndex(false)`（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchColumnarPartitionReader.java:420-424`）。namespace 路径也会把 `bypassVectorIndex` 传给 `queryTable`（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceSearchQuery.java:326-399`）。

必须同时明确的边界：

- **`fast_search=false` 是 exact 的一部分**。`fast_search=true` 会丢掉未覆盖 fragment，与 exact 的全量候选契约冲突；现有 builder 也禁止 `bypass_vector_index` 与 `fast_search` 同时为 true（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceSearchQuery.java:708-710`）。
- **`refine_factor=1` 不是 exact**。混合索引/未索引 plan 自动加的 `refine_factor=1` 只是对索引候选重打分，不扩大候选集（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchScan.java:302-311`）。
- **filter 语义不变**。分布式向量查询带 filter 时仍必须显式 `prefilter=true`；否则现有代码会失败，而不是悄悄从 post-filter 改成 pre-filter（`lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala:826-846`）。exact profile 不替用户选 filter 语义。
- **payload deferral 不属于 exact 的定义**。它只改变 payload 读取位置。`exact` 默认 `off` 是降低 plan 复杂度的实现选择；显式 `auto/force` 只要仍保持 `bypass_vector_index=true`，候选和距离仍精确。
- **FTS 的 exact 是现有 BM25 全索引语义**。FTS 倒排打分本身是精确的；`exact` profile 保持 namespace reference 路径，避免引入分布式 tie 边界差异。若显式开启 `fts.distributed.enabled=true`，分数仍按全索引统计计算，但当前分布式归并在 `_score` 并列时不保证边界行唯一；需要稳定顺序时使用 `_score DESC, _rowid ASC`，该多键排序会退出分布式 top-k pushdown（`docs/src/operations/dql/fts.md:169-172`）。
- **精确是相对于 Lance 的距离实现和浮点结果**，不承诺与另一个引擎逐 bit 相同。向量全局归并使用 `_distance ASC, _rowid ASC`，见 `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceSearchTableFunctions.scala:558-560,692-705`。
- **hybrid 不被 exact 完全覆盖**。exact 只保证 hybrid 向量侧不使用 ANN；RRF 的 `candidates`、`rrf_k` 和融合排名仍按现有算法执行。

## 7. 非法值、冲突与降级

| 情况 | 建议行为 |
|---|---|
| profile 为空、拼错或不在四个值内 | 在首次搜索规划时失败，信息包含配置名、非法值和允许值；大小写/首尾空格可归一化 |
| `exact` + 显式 `bypass_vector_index=false` | 失败。这是对 exact 契约的直接否定，不能静默降级 |
| `exact` + 显式 `fast_search=true` | 失败，与现有 builder 约束一致 |
| `exact` + 显式 `nprobes/ef/refine_factor` | v1 记 WARN 并继续；flat scan 不使用这些索引调参，避免老会话的全局调参阻止切换 exact |
| `exact` + 显式 `index => '...'` | 允许；只用该索引确定向量列，实际搜索仍 bypass，并记录“index ignored”警告 |
| grouping=true、affinity=false | 保持现有降级：无 host 可分组，回退段级 task；profile 激活时可记 WARN，不新增硬失败 |
| `fts.stats.vocabulary.enabled=true`、`fts.stats.sidecar.enabled=false` | 保持现有语义：vocabulary 实际关闭，不报错 |
| `dataset.lease.enabled=false`、max.entries 仍为正数 | lease 关闭优先，其他值不生效 |
| `batch.chunk.queries > 0` 且小于 `batch.min.queries` | 沿用现有参数校验错误 |
| `exact` + `distributed.enabled=false` + 批量向量查询 | 沿用现有错误：批量必须走分布式；单查询可走 namespace exact |
| `exact` + 分布式 filter 但未给 `prefilter` | 沿用现有错误，profile 不改变 filter 语义 |
| `SEARCH(deferral => ...)` 与会话 mode 不同 | 单查询参数优先，现有行为不变 |

校验只在 profile 显式激活时增加“契约冲突”检查；未设置 profile 时保持老代码的容错/报错行为，避免兼容性回归。

## 8. 向后兼容策略

1. **未设置 profile 等于 `default`**，所有 25 个配置继续使用现有默认值。
2. **不删除、不改名、不改变旧配置含义**；profile 只是上层缺省值。
3. **老用户只设细粒度配置时，行为完全不变**；这些值被视为显式配置，压过任何 profile。
4. **`SET profile=default` 不会清除已经显式 SET 的细粒度值**。要回到纯内建默认，需要先 `RESET` 对应细粒度配置，或新建 session。
5. **默认值仍留在现有代码常量中**，profile 映射引用同一份默认值，避免双份真相漂移。
6. **先 shadow 解析、再切换读取路径**：第一版可只记录“如果启用 profile 会解析成什么”，不影响查询；确认无差异后再让各 reader 使用 resolver。
7. **文档同步更新**：`docs/src/config.md` 与 `docs/src/search-guide.md` 增加 profile 说明，但本任务只写设计稿，不改参考页。

## 9. 使用示例

以下示例假设 profile 已实现；当前 `dev=f5c94f1` 还不能执行这些 SET。

### 9.1 SQL

```sql
-- 交互式单查询
SET spark.sql.lance.search.profile=latency;
SELECT id, _distance
FROM VECTOR_SEARCH(
  table => 'lance.default.items',
  query_vector => array(0.12, 0.34, 0.56),
  vector_column => 'embedding',
  num_results => 10,
  columns => array('id')
);

-- 批量/高并发：同一 session 切换 profile，后续规划生效
SET spark.sql.lance.search.profile=throughput;
SELECT query_id, id, _distance
FROM VECTOR_SEARCH(
  table => 'lance.default.items',
  queries => array('0.12,0.34,0.56', '0.9,0.1,0.0'),
  vector_column => 'embedding',
  num_results => 100,
  columns => array('id')
);

-- exact 不需要再写 bypass_vector_index => true
SET spark.sql.lance.search.profile=exact;
SELECT id, _distance
FROM VECTOR_SEARCH(
  table => 'lance.default.items',
  query_vector => array(0.12, 0.34, 0.56),
  vector_column => 'embedding',
  num_results => 10,
  columns => array('id')
);

-- 显式 SET 覆盖 profile：即使值等于旧默认值也算显式
SET spark.sql.lance.search.profile=latency;
SET spark.sql.lance.search.distributed.enabled=false;

-- 回到内建默认：先清掉显式覆盖，再选 default
RESET spark.sql.lance.search.distributed.enabled;
SET spark.sql.lance.search.profile=default;
```

### 9.2 PySpark

```python
spark.conf.set("spark.sql.lance.search.profile", "latency")
latency_df = spark.sql("""
  SELECT id, _distance
  FROM VECTOR_SEARCH(
    table => 'lance.default.items',
    query_vector => array(0.12, 0.34, 0.56),
    vector_column => 'embedding',
    num_results => 10,
    columns => array('id')
  )
""")

spark.conf.set("spark.sql.lance.search.profile", "throughput")
spark.conf.set("spark.sql.lance.search.batch.chunk.bytes", str(128 * 1024 * 1024))

spark.conf.set("spark.sql.lance.search.profile", "exact")
exact_df = spark.sql("""
  SELECT id, _distance
  FROM VECTOR_SEARCH(
    table => 'lance.default.items',
    query_vector => array(0.12, 0.34, 0.56),
    vector_column => 'embedding',
    num_results => 10,
    columns => array('id')
  )
""")
```

### 9.3 spark-submit

```bash
spark-submit \
  --conf spark.sql.lance.search.profile=throughput \
  --conf spark.sql.lance.search.batch.chunk.bytes=134217728 \
  app.py
```

Spark Connect 场景应在服务端 session 用 SQL `SET` 或 PySpark `spark.conf.set` 设置 profile；客户端本地 `spark-submit --conf` 不会自动配置远端 Connect server。Executor 不应读取 profile 或任何 `spark.sql.lance.search.*`，所需有效值必须由 driver 解析后随 plan 序列化。

## 10. 传播与部署边界

当前实现已经遵循“driver 解析、executor 使用快照”的方向：

- `DatasetLeaseSettings` 的注释明确说明 executor 只有 SparkConf、读不到 session SQLConf，因此在 driver 解析并序列化（`lance-spark-base_2.12/src/main/java/org/lance/spark/internal/DatasetLeaseSettings.java:23-30`）。
- 向量批量 chunk plan 在 scan 构造时于 driver 计算（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedSearchScan.java:90-142`）。
- FTS 的 `profileEnabled` 在 driver 构造 scan 时固定，placement、host 和 grouping slots 也在 driver 规划（`lance-spark-base_2.12/src/main/java/org/lance/spark/search/LanceDistributedFtsScan.java:82-84,119,199-251,294-346`）。
- 延迟 payload 的 fetch source 携带 `DatasetLeaseSettings`，且 `toString` 故意不输出凭证（`lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceFetchPayloadSource.scala:19-51`）。

因此 profile Resolver 应输出不可变的 `ResolvedSearchConfig`，只把 executor 需要的有效值序列化进 scan/partition；不要序列化 profile 来源、SQLConf 或凭证。Spark 3.4/3.5/4.0/4.1 需要分别验证 `RuntimeConfig` 与 SparkConf 的存在性查询语义。

## 11. 风险与反例

- **exact 可能极慢**：全 fragment 精确距离计算的成本随数据量线性增长；exact 不应成为默认 profile，也不应直接用于大规模在线查询。
- **throughput grouping 可能放大长尾**：一个 chunk 含多个段，最大段决定 task 时长；host 倾斜或动态扩缩容时可能不如段级 task。
- **latency fine-grained task 可能增加固定成本**：段数很多时，调度、dataset open 和缓存加载次数都会增加。
- **affinity 不是缓存保证**：Spark 仍可把任务调走；`LANCE_INDEX_CACHE_SIZE` 小于 host 工作集时，分组也无法让索引常驻。
- **`auto` deferral 是启发式**：宽 payload、少量 fragment、随机 winner 分布都可能让实际成本与估算相反；profile 不应把 `auto` 描述成始终更快。
- **FTS 分布式 tie 边界不确定**：需要稳定分页时必须显式加 `_rowid`，但这会退出当前分布式 top-k pushdown。
- **filter 语义可能被误认为 profile 能统一**：实际上分布式只支持 prefilter，namespace 默认 post-filter；profile 不应静默替用户选择。
- **profile 是 session 级**：同一 session 混跑延迟敏感和批量作业时会互相影响；不同 SLO 应使用不同 session/endpoint。
- **配置传播跨环境不同**：Spark Connect 的客户端 `--conf`、服务端 `spark-defaults.conf`、executor 环境变量的可见性不同，必须靠 driver 快照消除差异。
- **映射会随默认值演进而漂移**：profile 表必须版本化，并在默认值变化时跑兼容测试。

## 12. 替代方案与取舍

### 12.1 为什么不做统一搜索入口

可以想象一个 `LANCE_SEARCH(mode => 'vector' | 'text' | 'hybrid', profile => ...)`，但向量、文本、hybrid 的参数、返回列、过滤语义、执行拓扑和 tie 规则不同。统一入口会变成一个新的公共 API，带来解析、兼容、文档和迁移成本，却不能让现有三个入口自动 benefit。profile 是正交层，能同时作用于现有入口，因此不推荐统一入口。

### 12.2 为什么不是仅文档预设

只给文档让用户复制 10 多个 SET，会有三个问题：用户容易漏项；文档与代码默认值漂移；非法组合仍要用户自己发现。profile 把映射变成单一真相，可测试、可校验、可在日志中解释。文档仍然是必要的，但不能替代代码中的配置层。

### 12.3 为什么不自动物化成一组 SET

物化会污染“显式设置”判断：profile 写入的值会变成用户配置，导致后续切换 profile 无法生效，也无法解释值来自哪里。Resolver 只读计算有效值，是更可靠的方案。

### 12.4 为什么不做自动调 profile

自动选择会引入负载依赖、非确定性和基准污染；同一 session 的查询形态也在变化。v1 先提供可解释的固定预设，未来可以在显式 opt-in 下增加基于真实指标的推荐，但不能静默切换 exact/latency 契约。

## 13. 分阶段落地建议

1. **P0：契约与清单固化**：把 25 个配置、默认值、校验和来源固化成测试；新增 `SearchProfile` 枚举与 resolver 接口，但不在生产读取。
2. **P1：`default` 与 shadow 模式**：实现 `spark.sql.lance.search.profile=default`，所有值走 resolver；对未显式激活 profile 的查询记录 shadow 差异，确保零行为变化。
3. **P2：latency/throughput/exact**：让各 reader 使用 resolver；exact 注入查询缺省值；保持旧配置和旧错误语义；补 SQL/PySpark/spark-submit/Connect 示例。
4. **P3：校验、可观测性与文档**：增加非法 profile、契约冲突、来源日志；更新 `docs/src/config.md`、`docs/src/search-guide.md`；跨 Spark 版本回归。
5. **P4：基准与 Canary**：按标准八格和真实负载验证映射。若 grouping、affinity 或 deferral 的假设不成立，调整 profile 映射并记录证据，不用理论收益替代测量。

## 14. 验收测试

实现应按 TDD 先写失败测试，至少覆盖以下不变量：

- **默认等价**：不设 profile 与 `profile=default` 的有效配置、物理 plan、结果和错误完全一致。
- **映射完整**：四个 profile 对 25 个配置的解析结果与第 4 节一致；query 缺省值符合第 4.5 节。
- **显式覆盖**：`SET key=false/0/旧默认值` 仍覆盖 profile；会话值覆盖 SparkConf；未设置与显式设置默认值可区分。
- **不物化**：应用 profile 后 `RuntimeConfig.getOption(key)` 仍为 `None`；切换 profile 对后续查询生效。
- **非法值**：未知/空 profile 失败并列出允许值；大小写和首尾空格按约定归一化。
- **exact 契约**：向量查询 `bypass_vector_index=true`、`fast_search=false`，plan 中没有索引段 task；与手工 `bypass_vector_index=true` 结果逐行一致；批量 exact 保持 `query_id` 归属。
- **exact 冲突**：显式 `bypass_vector_index=false` 或 `fast_search=true` 失败；显式 `index` 只用于选列并给出忽略警告。
- **exact 与 deferral 正交**：`mode=off/auto/force` 下 exact 候选、距离和排名一致；unsupported payload 沿用各 mode 现有行为。
- **filter 语义**：exact 不改变 prefilter/postfilter 选择；分布式 filter 缺 `prefilter` 仍失败。
- **FTS 语义**：distributed 与 namespace 分数一致；partial coverage 失败；tie 边界按文档验证；sidecar/vocabulary 开关保持现有降级。
- **传播**：executor 在没有 session SQLConf 时仍使用 driver 序列化的 lease/chunk/profile 快照；Spark Connect 服务端 `SET` 生效；`spark-submit --conf` 在普通应用生效。
- **缓存**：profile 切换不会让 metadata cache 返回错误 index plan；lease 不跨版本/凭证复用。
- **兼容性**：只设旧细粒度配置的查询与基线一致；`RESET` 后恢复 profile/内建默认。
- **跨版本**：Spark 3.4、3.5、4.0、4.1 的配置存在性查询、plan 序列化和 Connect 行为一致。

性能验收另行执行，不在单元测试中写死延迟数字；任何对外性能结论必须使用冻结的数据、索引、query/truth、资源和缓存口径，并标明 profile 映射只是待验证预设。
