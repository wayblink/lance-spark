# 向量索引 DDL 设计稿：IVF + RaBitQ、段级独立统计、分布式构建

> 状态：已实现（向量索引 DDL + 段内多分区 k-means，2026-11-18）· 起始 2026-11-10 · 对应伞卡 #3015
>
> **Abstract (EN).** Let Spark SQL create vector indexes (`USING ivf_rq`) with a fully distributed
> build: the driver only plans, every Spark task trains the IVF centroids of *its own* fragment
> batch and builds one independent index segment from them, and the driver commits the segments
> atomically into one named index. No global statistics are computed and no data is redistributed.
> The read path needs no changes: distributed `VECTOR_SEARCH` already searches one segment per task
> and merges.

## 1. 目标与非目标

**目标**：在 Spark SQL 里建成可用的 IVF + RaBitQ 向量索引，满足三条约束——分布式构建、只要 IVF + RaBitQ、不做全局 IVF 统计（每个索引文件用自己的局部统计）。

**非目标**：不加 optimizer 改写（不做 `ORDER BY vec_distance(...)` 自动改写）；不实现 PQ / SQ / HNSW / FLAT 的 DDL；不实现跨引擎共享；不动查询执行路径。

**为什么不做全局统计**：全局 k-means 需要一个进程扫样本（`VectorTrainer` 只接受整个 `Dataset`），是单点、也是唯一无法并行的步骤；而 Lance 的段级索引本来就不要求段间共享统计。去掉它以后整个构建过程 embarrassingly parallel，且与 Iceberg 侧"每个索引文件独立"的模型同构。

## 2. 现状

读侧已完备：`LanceDistributedSearchScan` 的规划器把查询拆成"每个向量索引段一个 task + 每个未覆盖 fragment 一个 flat task"，每 task 在 executor 上 `dataset.newScan(ScanOptions.nearest(...).indexSegments(uuid))`，索引检索与回表在同一次 scan 内完成，最后由 `LanceSearchTableFunctions` 包一层全局 `Sort + Limit` 归并。

写侧缺的只是 DDL：`AddIndexExec.scala:607` 的 `methodToIndexTypes` 没有向量方法，`BaseSparkDistributedVectorSearchIndexTest.java:71` 的注释记录了这一点（"no `CREATE INDEX ... USING IVF_*` DDL yet (blocked on #605)"）。scalar / FTS 的段式构建骨架已经跑通：`batchFragments`（连续 fragment 区间、按行数均衡）→ `ScalarSegmentIndexJob` → 每 task `createIndex(withFragmentIds)` → driver `commitIndexSegments`。向量索引复用这条骨架，只换参数对象并补"段内算质心"。

## 3. 硬约束（来自 lance-core native 库）

本地无 Rust 源码，以下取自 `lance-core` jar 内 `nativelib/*/liblance_jni.dylib|so` 的字符串：

| 字符串 | 含义 |
|---|---|
| `missing precomputed IVF centroids; please provide IvfBuildParams.centroids for distributed segment build` | 带 `fragmentIds` 的段构建**必须**显式给质心 |
| `Pre-computed IVF centroids is provided, skip IVF training` | 给了质心就跳过训练——即"无全局统计"是被支持的路径 |
| `vector dimension must be divisible by 8 for IVF_RQ_rabit_codes` | `dimension % 8 == 0` 硬约束 |
| `RabitQ Matrix metadata missing rotate_mat during serialization`（及 `rotate_mat` / `rotation_type` / `fast_rotation_signs` / `add_factors` / `scale_factors`） | RaBitQ 的旋转与修正因子**逐索引文件**存储，由构建期在段内生成 |
| `missing precomputed PQ codebook; please provide PQBuildParams.codebook for distributed indexing` | 反证：PQ 必须共享码本（等价于必须全局训练），故"无全局统计"只能走 RQ |

Java API 侧对应：`IndexType.IVF_RQ`、`VectorIndexParams.Builder(IvfBuildParams).setDistanceType(...).setRqParams(RQBuildParams)`、`IvfBuildParams.Builder.setNumPartitions/setMaxIters/setCentroids`、`RQBuildParams.Builder.setNumBits`、`IndexOptions.withFragmentIds/withIndexName/replace`、`Dataset.commitExistingIndexSegments`。

## 4. 目标模型

一个**段**就是一个独立索引文件：有自己的 UUID、自己的 IVF 质心、自己的 RaBitQ 旋转与修正因子，覆盖一段连续的 fragment 区间。

```
表版本 → manifest → fragment(id) ──┬── data file #1 (按列切)
                                   └── data file #2
命名索引 'vec_idx'
  ├── 段 A (uuid=…, 覆盖 fragment 0..9)   ← 用自己的 10 个 fragment 算质心
  └── 段 B (uuid=…, 覆盖 fragment 10..19) ← 用自己的 10 个 fragment 算质心
```

对应关系是**划分**：同一逻辑索引内每个 fragment 恰好属于一个段；一个段覆盖多个 fragment（数据文件 → 索引文件多对一）；不同逻辑索引各自独立覆盖同一批 fragment。段与段之间不共享任何统计量。

与 Iceberg 侧索引层的对照：

| Iceberg 索引层 | Lance |
|---|---|
| 一个索引文件覆盖多个 data file | 一个段覆盖一段连续 fragment 区间 |
| 索引文件各自建 HNSW/IVF、各自量化器 | 段各自 centroids、各自 `rotate_mat` |
| tracking 文件记覆盖的 data file 路径 | 表元数据记段的 fragment 覆盖集（id 而非路径） |
| 查询逐文件出候选，再按真实距离重排 | 逐段出候选，`refine_factor` 用原始向量重打分 |
| 归并在 driver/算子侧 | 归并是 Spark 的 `Sort + Limit` |

## 5. 设计

### 5.1 SQL 形状

```sql
ALTER TABLE lance.db.items CREATE INDEX vec_idx USING ivf_rq (embedding) WITH (
    metric          = 'l2',      -- l2 | cosine | dot
    num_partitions  = 256,       -- 每段 IVF 列表数；默认 sqrt(段内行数)，上限 4096
    num_bits        = 4,         -- RaBitQ 每维位数 1..8
    num_segments    = 8          -- 段数，同时是构建并行度与查询 task 数
);
```

输出沿用 `CREATE INDEX` 的既有形状（`fragments_indexed`、`index_name`），段数可通过 `SHOW INDEXES` 的 `num_segments` 观察。

### 5.2 执行流程

1. **规划（driver）**：解析参数 → 校验 → `IndexUtils.fragmentWorkloads(ds)` 取 fragment 与行数 → `batchFragments` 切成 `num_segments` 个连续区间 → 按「总行数 ÷ 段数」算默认 `num_partitions`。driver 不读向量数据。
2. **构建（executor，每批一个 task）**：打开数据集 → 只扫本批 fragment 的向量列 → 算 `float[nlist][dim]` 质心 → `createIndex(IndexOptions(...IVF_RQ...).withFragmentIds(batch).replace(true))` 产出**未提交**段。未提交段对读者不可见，失败不影响查询正确性。
3. **提交（driver）**：`commitExistingIndexSegments(name, column, segments)` 在同一个事务里并入命名索引，并移除被重叠覆盖的旧段。

### 5.3 段内统计

- `num_partitions = 1`：质心取本段向量的均值，一条 128 维向量只需 128 个 float，无需任何聚类。IVF 退化为"单列表 + RaBitQ 编码"，检索是编码上的线性扫描（popcount 打分）。
- `num_partitions = k > 1`：段内在自己的 fragment 区间上跑一次小规模 k-means，产出 `k × dim` 质心矩阵（见 §5.7）。采样用 reservoir sampling，迭代次数按 `rows × k × dim` 预算自适应，seed 固定所以同一份数据重建得到同一模型。默认 `k = sqrt(段内行数)`（上限 4096），与「无全局统计」不冲突：每个段仍然只用自己的数据。
- 多分区后 `nprobes` 才真正起作用：段内只有 1 个列表时怎么探测都是全扫，`k` 个列表时 `nprobes < k` 会漏候选。实测不传 `nprobes` 时 Lance 默认覆盖全部列表，所以默认不会漏召回；要用多分区换速度才显式设小。回归测试用平均 recall@10 ≥ 0.9 而不是逐行相同，因为 RaBitQ 的旋转每次构建随机（见 §8 第 4、5 条）。

两种情况下 RaBitQ 的旋转矩阵与修正因子都由 Lance 在段内构建期生成并存入该段的元数据，因此段间天然独立。

**NULL 向量不参与统计**：质心只对真正带向量的行求均值，NULL 行按「没有 embedding」跳过，而不是当成零向量拉低质心（Lance 本身也不给这些行建码）。两种 Arrow 表示都要认：list 槽位标记为 null，以及 list 槽位看起来有效但子向量元素未置位——后者是 HDFS 读回 NULL 向量的形状，也正是 #3082 里 `IllegalStateException: Value at index is null` 的来源。跳过的行数在 executor 日志里报，段构建失败时的异常消息里也带上「用了多少条向量、跳过多少条 NULL」，便于把 NULL 导致的失败与其他失败区分开。

### 5.4 查询（不改代码）

分布式 `VECTOR_SEARCH` 已经按段切 task、段内 `nprobes` + `refine_factor`、全局 `Sort + Limit`。

**为什么归并结果是对的**：设段内检索对候选按**真实距离**重打分（`refine_factor` 打开）并返回本段 top-k。若行 x 属于全局 top-k，则 x 必属于其所在段的局部 top-k——否则该段内存在 k 个比 x 更近的行，它们在全局也比 x 更近，与 x 属于全局 top-k 矛盾。因此「各段返回自己的 top-k + 全局按真实距离排序」给出精确结果，与段间是否共享统计无关。

这个推理的前提是**段内真的返回了它自己的 top-k**。量化误差与 `nprobes` 只影响这一件事（段内召回）。实测边界：8 bit + refine 10 召回接近 1（多分区时偶有单个候选差异，来自 RaBitQ 每构建随机旋转），1 bit 必须加宽 refine（见 §8）。

### 5.5 索引选择

`VECTOR_SEARCH` 不带 `index` 时沿用旧行为：manifest（创建）序里该列的第一个索引，与 lance-core 自身一致。带 `index => '<name>'` 时按名精确匹配，**只在分布式执行路径生效**——namespace 的 `queryTable` 请求没有索引字段，所以非分布式路径直接拒绝该参数，而不是静默忽略。按名选中的索引同时决定搜索列（`vector_column` 可省；给了按字段路径比较，未加引号的 `my-vec` 与规范化后的 `` `my-vec` `` 视为同一列）；名字不存在、名字为空、或 `distance_type` 与索引 metric 冲突都直接报错，不回退平扫。`bypass_vector_index = true` 时不搜索命名索引，但仍用它决定搜索列。按名路径只列举一次索引（列举会读向量统计，100M 表上重复一次足以把 driver 撑爆）。

### 5.6 维护

- `REFRESH INDEX`：只对本索引未覆盖的 fragment 建新段，跑的是同一个 `VectorSegmentIndexJob`。
- **参数来源**：Lance 把参数记在索引文件里、不作为元数据可读回，所以 `CREATE INDEX` 成功后把参数写进表属性 `lance.index.<name>.vector`（JSON：`num_partitions`/`num_bits`/`metric`）。`REFRESH INDEX` 读这个属性复现原构建。
- **显式参数是交叉校验，不是覆盖**：`REFRESH ... WITH (num_bits = 8)` 与记录的 4 冲突时失败，并同时给出两个值。缺属性（老索引或被人为 unset）时拒绝并提示重建，不猜默认值。
- **`OPTIMIZE INDEX` 对向量索引被拒绝**（native 硬限制）：`optimizeIndices` 报 `vector index segments do not share IVF centroids`。这是「段级独立质心」的必然代价——质心各不相同，Lance 就无法合并段。因此向量的 `num_segments` 是终态，想改只能重建；段边界也限定了表级 `OPTIMIZE` 能压缩到哪里。
- 一个元数据怪癖：**构建出来的 IVF_RQ 索引，`Index.indexType()` 报的是 `VECTOR` 而不是 `IVF_RQ`**。识别向量索引要靠这个值，不能靠 `methodForIndexType`。

### 5.7 段内质心训练

`CreateIndex` 的向量路径把段划分（`batchFragments`）留在 driver，`num_partitions` 的默认值也在这里解析并写进表属性，因为 `REFRESH INDEX` 必须复现同一个分区布局。

每个 task 打开数据集后只读自己的 fragment：

| 场景 | 做法 | 成本 |
|---|---|---|
| `k = 1` | 流式求和取均值 | 一遍扫描，O(dim) 内存 |
| `k > 1` | reservoir 采样 `min(行数, clamp(8k, 2048, 8192))` 行，Lloyd 迭代 1–10 次（按 `8e9 / (rows·k·dim)` 自适应），固定 seed | 一遍扫描 + 聚类；最坏 ~2–4 s/段 |
| `k > 行数` | 采样行循环复用为质心，保证矩阵形状为 `k × dim` | 多几个空列表 |
| 全 NULL 段 | 全 0 质心（与均值路径一致） | — |
| `metric = cosine` | 采样时归一化，最终质心归一化 | 等价于 L2 聚类 |

Lance native 侧只做两件事：校验 `centroids.len() == k · dim`，然后跳过 IVF 训练（`Pre-computed IVF centroids is provided, skip IVF training`）。因此质心矩阵的正确性完全由 connector 侧（Scala task）的这段训练负责。

## 6. 风险与缓解

| 风险 | 影响 | 缓解 |
|---|---|---|
| 段内召回不足（1bit 量化 + 小段） | 结果不完整（但不是"错"，因为全局排序仍按真实距离） | V1 打桩给出 `num_bits × refine_factor × 段大小` 矩阵；给默认值定阈值；CI 加召回门 |
| 段数过多 | 查询 task 数 = 段数，规划与调度开销上升 | `num_segments` 默认按 `min(fragment 数, spark.default.parallelism)`，与 scalar 一致 |
| 参数不继承 | 新旧段 `nlist` 混排，`nprobes` 语义不可描述 | 表属性持久化 + 冲突失败（§5.6） |
| `dim % 8 != 0` | 构建期才炸，浪费一次调度 | 规划期校验（`vectorDimension`） |
| 暴露 `num_bits=1` 被误用 | 用户配出低召回索引并归咎 connector | 文档写清"1bit 必须配 `refine_factor ≥ N`"，N 由 V1 给出 |
| 向量列含 NULL 行 | 质心计算读到空槽位抛 `IllegalStateException: Value at index is null`（#3082，10.78M 行 HDFS 表 506 行 NULL） | 质心累加器按行跳过 NULL（list 级 null 或子向量元素未置位都算），并回传跳过计数；回归测试覆盖两种表示 |

## 7. TDD 计划

测试先于实现，顺序即卡序：

1. **V1 打桩**（#3016）：段级 IVF_RQ 召回矩阵。断言"`num_bits=8` + `refine_factor ≥ 10` 时分布式结果与 `bypass_vector_index=true` 的精确结果集合相等"，并把 `num_bits ∈ {1,4,8}` × `refine_factor ∈ {1,10,30}` × 段数 ∈ {1,2,4} 的 recall@10 打成表。
2. **V2 DDL**（#3017）：解析、参数、校验。断言每条规划期规则都给出指名参数的错误信息。
3. **V3 执行**（#3018）：`num_segments` → 段数（含 clamp 到 fragment 数、`num_segments=1` 单段）；段覆盖互不重叠且并集为全表；单列限制；driver 零 `collect`。
   **失败语义**没有专门的故障注入测试：向量路径复用 scalar 的 `runSegmentTasks` + `commitIndexSegments`（提交只在全部 task 成功后发生），该语义已由 `BaseAddIndexTest` 的 RTREE 构建失败用例覆盖；为向量再造一个故障注入口子（隐藏选项强制某 task 失败）成本高于收益，暂不做。
4. **V4 维护**（#3019）：refresh 只覆盖新 fragment；参数冲突失败；`OPTIMIZE INDEX` 减段后结果不变。
5. **V5 文档与集成测试**（#3020）：用户文档 + PySpark 集成测试（happy path + 两个错误路径）。

## 8. Spike 结果（V1，2026-11-10；第 5 条为 2026-11-18 的多分区补充）

环境：`lance-core` 12.0.0、Spark 3.5、Scala 2.12、JDK 11、`local[2]`。数据：2000 行 × 128 维确定性伪随机向量，8 个 fragment（每 250 行一个），切成 2 个段（每段 4 个 fragment），每段质心 = 本段均值，`num_partitions = 1`。测试：`BaseSegmentLocalIvfRqTest` / `SparkSegmentLocalIvfRqTest`，5 个查询，k = 10，基线为同一 SQL 加 `bypass_vector_index => true`。

| 段数 | num_bits | refine_factor | recall@10 |
|---|---|---|---|
| 2 | 1 | 1 | 0.52 |
| 2 | 1 | 10 | 0.98 |
| 2 | 1 | 30 | 1.0 |
| 2 | 4 | 1 | 0.98 |
| 2 | 4 | 10 | 1.0 |
| 2 | 4 | 30 | 1.0 |
| 2 | 8 | 1 | 1.0 |
| 2 | 8 | 10 | 1.0 |
| 2 | 8 | 30 | 1.0 |

结论：

1. **方案成立**。`num_partitions = 1` 被接受，段内质心用均值即可，不需要任何 k-means，也不需要全局统计；2 个段各自覆盖 4 个连续 fragment，覆盖互不重叠、并集为全表；分布式 `VECTOR_SEARCH` 直接从这个索引答案，**查询侧零改动**。
2. **`refine_factor` 确实是有效的候选宽度旋钮**：1 bit 从 0.52（refine 1）到 0.98（refine 10）到 1.0（refine 30），与「段内独立统计 + 精确重排」的预期一致。
3. **8 bit + refine 10 与精确扫描逐行相同**（5 个查询全等），因此它可以作为「行为等价」的回归断言写进测试。
4. **1 bit 不是 bit-exact**：同参数（1 bit、refine 30）另一次构建出现 9/10。RaBitQ 的旋转符号在构建期随机生成（`fast_rotation_signs`），两次构建的候选集略有差异，宽 refine 只能把召回推到 0.95–1.0 而非必然 1.0。因此 **1 bit 不能作默认值**，文档必须写明它对 refine 的依赖。
5. **多分区（`num_partitions = 8`）可构建、召回不降**：每段 1000 行 × 128 维、`num_bits = 8`、`refine_factor = 10`、`nprobes = 8` 时平均 recall@10 ≥ 0.9（一次构建与 exact 逐行相同，另一次偶有 1 个 id 差异，同第 4 条的原因）。不传 `nprobes` 时 Lance 默认覆盖该段的全部列表（实测与 `nprobes = 8` 逐行相同），所以默认不会漏召回，代价是默认查询更慢；要用多分区换速度需显式设 `nprobes < num_partitions`。

默认值建议：`num_bits = 4`，`num_partitions = sqrt(段内行数)`（上限 4096；段内只有 1 个列表时 `nprobes` 无意义），`num_segments` 沿用 `min(fragment 数, spark.default.parallelism)`，文档要求 `refine_factor ≥ 10`；1 bit 允许但必须写明需 `refine_factor ≥ 30` 且召回非严格。

留给实现阶段的开放问题：1 bit + refine 30 为何不是 bit-exact（怀疑 over-fetch 有上限或候选去重），不影响 DDL 与构建路径的可行性。

## 9. 未决问题

- 上游 #605 的取向未知：若维护者有意把向量构建留给 SDK/Ray，本改动需要先与上游对齐再合并。
- `train = false`（延迟建索引）对向量索引是否应支持：当前 native 库有 `Creating empty vector indices with train=False is not yet implemented.`，故 DDL 层直接拒绝。
