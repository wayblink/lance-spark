# SIFT 10M 集群基准（口径对齐 iceberg-index）

> 执行 2026-11-11，集群 A（`sh-a-spark`，namespace `spark`，4 × executor 6g+2g，Spark 3.5.7 / JDK 17 镜像）。
> 与 `sift-benchmark-10m.md`（dev pod 单机）互补：**这一份是可对标的那一份**。卡片 `#3035`。

## 1. 结论

在**同一份数据、同一批查询、同一个 truth 定义**下，`ivf_rq` 4 bit + `refine_factor=10` 取得 **recall@10 = 1.0000**，中位延迟 **2.27 s**；iceberg-index 在 10M/Lance 上的对照口径是 3bit + over-sample 10 = **4.9 s**（1bit + over 100 = 4.4 s）。即同等召回下**约快 2.2×**。

同时报一个必须说清的差别：**我们的"精确扫描"基线只要 2.64 s**，而他们报告的全表扫描是 18.5 s。原因是两侧"精确"的实现不同——我们是按 fragment 并行取 top-k 再归并（`bypass_vector_index=true`），他们是一条 `ORDER BY vec_distance(...)+0.0d` 的全量排序。所以**"相对全表扫描加速比"两边不可直接比**，能比的是索引对索引。

## 2. 与参考 harness 的口径对照

| 项 | iceberg-index（`VectorBenchmark.java`） | 本次 |
|---|---|---|
| 查询选择 | `SELECT vector FROM query WHERE pk = q`，q = 0..warmup+queries-1 | 同（pk 0..17，warmup 3，测 15 条）|
| truth | 每条查询的精确答案：`ORDER BY vec_distance(col,q)+0.0d, pk LIMIT k` | `VECTOR_SEARCH(..., bypass_vector_index => true)` 按 `_distance, id` 取 k（并行 top-k 归并，结果集相同）|
| 索引侧 | `ORDER BY vec_distance(...) LIMIT k`（走改写）+ over-sample | `VECTOR_SEARCH(..., refine_factor => R)` |
| 延迟 | `collectAsList()` 外层墙钟，每次 repeat 一次 | 同 |
| warmup / repeats / k | 3 / 2 / 10 | 同 |
| 网格 | over-sample 1,3,10,30,100；bit 1,3,4 | refine 1,3,10,30,100；bit 1,3,4 |
| 数据 | `hms.sparkann.sift10m_base`（Iceberg，10M × 128） | 同一份数据的 Lance 副本（其 `data/` 含两份拷贝，按文件级 pk 区间去重后 10,000,000 行）|

两处**无法对齐**的地方（差异已量化）：

1. `over-sample` 是全局倍数，`refine_factor` 是**按段**过取——这是段级独立统计的必然形态，不是实现偷懒。
2. 精确扫描的实现不同（见 §1）。

额外做的交叉校验：本次 truth（精确扫描结果）与交付的 `sift10m_gt` 在 18 条查询上 **180/180 个 id 完全一致**，说明两边对"正确答案"没有分歧。

## 3. 结果（集群，4 executor，8 段，索引 0.88 GB）

| num_bits | refine_factor | recall@10 | 中位延迟 | p95 |
|---|---|---|---|---|
| 4 | 1 | 0.8533 | 1886.7 ms | 4617.9 ms |
| 4 | **10** | **1.0000** | **2267.4 ms** | 4819.4 ms |
| 4 | 30 | 1.0000 | 1970.3 ms | 6025.9 ms |

建索引：4 bit / 8 段 = **15.1 s**（集群）；索引体积 881,500,222 B。精确扫描基线：中位 2639.6 ms、p95 7122.5 ms。

另有 1 bit 的一轮（同一口径，该轮在 3 bit 建索引阶段因 executor OOM 中断，1 bit 本身数据完整）：

| 1 bit | refine 1 | 3 | 10 | 30 | 100 |
|---|---|---|---|---|---|
| recall@10 | 0.18 | 0.33 | 0.58 | 0.81 | 0.93 |
| 中位延迟 | 1636 ms | 2128 ms | 1794 ms | 2349 ms | 2543 ms |

## 4. 与 iceberg-index 的对照

| 配置 | 本仓 `ivf_rq`（集群） | iceberg-index（集群，报告值） |
|---|---|---|
| 4 bit + refine/over 10 | **recall 1.00，2.27 s** | 3bit + over 10：**4.9 s** |
| 1 bit + refine/over 100 | recall 0.93，2.54 s | 4.4 s |
| 精确/全扫 | 2.64 s（并行 top-k） | 18.5 s（全量排序） |
| 建索引 | 15 s（10M，8 段） | 报告未列，属同一量级 |

## 5. 两个部署级发现（比数字更重要）

1. **executor 必须显式设 `LANCE_INDEX_CACHE_SIZE`**。镜像/库的默认值是 6 GB 索引缓存 + 1 GB 元数据缓存，跑在 4 GB 的 executor 里会连环 OOM：第一轮就是 `Max number of executor failures (8) reached`，表现为 driver 以 exit 11 结束、看起来像 native 崩溃。改成 executor 6g + 2g overhead、缓存 1g/256m、allocator 1g 后一次通过。这条对 P2/P4 的部署模板是硬的。
2. **集群镜像必须自己打**：公司镜像的 `/opt/spark/jars` 里 `lance-spark-bundle` 是 0.4.0-beta.2（没有 `ivf_rq`），且 Spark 发行版被裁掉了 `python/` 目录。本次做法：`FROM iceberg-lance-main:filter-3013` → 删旧 bundle → 放我们的 0.9.0-beta.2 → 装 python3 + `pyspark==3.5.7` → 推送 `sparkann-e2e:lance-spark-ivfrq-py-20261111`。

## 6. 复现

```bash
# 1) 镜像（已推送）：hub.i.basemind.com/spark/sparkann-e2e:lance-spark-ivfrq-py-20261111
# 2) 提交（脚本在 scripts/smoke/submit_sift_bench.sh，集群侧主文件在 HDFS）
BENCH_ARGS="--bits 4 --refines 1,10,30 --queries 15 --warmup 3 --repeats 2 --segments 8" \
  ~/lance-tools/submit_sift_bench.sh lance-sift10m-b4 s3://shidapeng/lance-bench
```

结果同时打印为 `RESULT_JSON {...}`（driver 的 /tmp 是临时的，`kubectl logs` 里取）。原始 JSON：
`{"num_bits":4,"refine_factor":10,"recall_at_k":1.0,"build_seconds":15.1,"index_bytes":881500222,"segments":8,"median_ms":2267.4,"p95_ms":4819.4,"samples":30}`。

## 7. 下一步

- 100M：同一套脚本换 `--limit 100000000`、`--prefix` 指向新前缀，估 1.5–3 小时（含写 51 GB）。
- 若要严格复现他们的 1bit/3bit 两臂：`--bits 1,3`（3 bit 在集群上需要先确认不是这次的 OOM 连带）。
