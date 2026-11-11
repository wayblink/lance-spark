# SIFT 10M 基准：lance-spark `ivf_rq` vs iceberg-index

> 执行：2026-11-11，环境 `shai`（k8s dev pod，Ubuntu 22.04 / JDK 11 / Spark 3.5.8 / 32 GiB / `local[4]`）。
> 对应卡片 `#3035`。脚本：`scripts/smoke/sift_bench.py`（评测）、`sift_probe.py`、`sift_filter_check.py`（数据校验）。

## 1. 结论

1. **10M 通过**。同一份数据上，`ivf_rq` 在 **4 bit + `refine_factor=10`** 时 recall@10 = **1.00**，中位延迟 **1.78 s**；8 bit 同样 1.00 但更慢（2.75 s）；1 bit 需要 `refine_factor=100` 才到 0.98。
2. **与 iceberg-index 同量级或更好**：他们 10M/Lance 的 3bit + over-sample 10 是 4.9 s、1bit + over 100 是 4.4 s（全表扫描 18.5 s）。我们是 4bit + refine 10 = 1.78 s、1bit + refine 100 = 2.91 s。**但延迟口径不完全可比**（见 §4）：他们在集群上跑，我们在单个 dev pod 上 `local[4]` 跑。
3. **召回口径可比**：同一份 base、同一份 `gt_ids`、同样 k=10、同样 L2。召回只由索引结构与 `refine_factor` 决定，与核数无关。

## 2. 数据与口径

| 项 | 取值 |
|---|---|
| base | Hive `hms.sparkann.sift10m_base`（Iceberg 表）。其 `data/` 目录含**两份拷贝**（20,000,000 行，10,000,000 个 distinct `pk`，pk ∈ [0, 10M)），按文件级 pk 区间去重后取 10M 行 |
| query | `sift10m_query`（`pk` + 128 维 `vector`，10,000 条），取 20 条（每隔 500 条一条） |
| ground truth | `sift10m_gt`（`pk` + `gt_ids`）。**先过滤 `id < 10,000,000` 再取前 10**——gt 是在 11M 集合上算的，不过滤会系统性低估召回 |
| 距离 / k | L2 / 10 |
| 召回 | |命中 ∩ gt| / |gt|，逐查询平均 |
| 写入 | `array<float>`，16 个 partition → 16 个 fragment，写入后 `count(*) = 10,000,000` |
| 索引 | `ivf_rq`，`num_segments = 8`，段内单分区 IVF + 段内均值质心（无全局统计） |

## 3. 结果（20 条查询，单 pod `local[4]`）

| num_bits | refine_factor | recall@10 | 中位延迟 | p95 延迟 |
|---|---|---|---|---|
| 1 | 1 | 0.25 | 1484 ms | 4817 ms |
| 1 | 10 | 0.68 | 1593 ms | 4945 ms |
| 1 | 30 | 0.87 | 1284 ms | 3964 ms |
| 1 | 100 | **0.98** | 2906 ms | 8068 ms |
| 4 | 1 | 0.86 | 1486 ms | 4168 ms |
| 4 | 10 | **1.00** | **1780 ms** | 4375 ms |
| 4 | 30 | 1.00 | 1687 ms | 5563 ms |
| 4 | 100 | 1.00 | 2398 ms | 5089 ms |
| 8 | 1 | 0.95 | 3273 ms | 7463 ms |
| 8 | 10 | **1.00** | 2751 ms | 5207 ms |
| 8 | 30 | 1.00 | 3350 ms | 11552 ms |
| 8 | 100 | 1.00 | 4440 ms | 6612 ms |

索引规模（`SHOW INDEXES` 报的 `size_bytes`）：8 bit → 1.52 GB；4 bit → 0.88 GB。建索引耗时：4 bit / 8 段 = **58 s**；8 bit = **166 s**（均含 10M 行编码，单 pod）。

## 4. 与 iceberg-index 的对照（同一份数据）

| 配置 | 本仓 `ivf_rq`（单 pod） | iceberg-index（集群，报告值） |
|---|---|---|
| 1 bit + 宽候选（refine/over = 100） | recall 0.98，2.91 s | **4.4 s**（recall 记为精确） |
| 3–4 bit + 中候选（10） | recall **1.00**，**1.78 s** | 4.9 s（3bit + over 10） |
| 全表扫描（参照） | — | 18.5 s |

**口径差异（必须写清，不能直接宣称"快 2.7 倍"）**：

- 他们在 k8s 集群上跑（多 executor），我们在 32 GiB 的 dev pod 上 `local[4]`；
- 他们的延迟含驱动侧整轮开销与不同的并行度；
- `over-sample` 与 `refine_factor` 语义相近但不完全相同（都是"过取候选 → 按真实距离重排"），over-sample 是全局倍数，我们的 refine 是**按段**生效；
- 他们的查询集是 6–15 条，我们是 20 条（每 500 条取一条），召回均值有采样差异。

因此当前可以下的结论是：**召回同量级且 4 bit 即达 1.00；延迟在单 pod 上已与他们的集群数字相当**，要对标延迟必须上集群。

## 5. 关于 1 bit（与 V1 打桩一致）

1 bit 在 10M 上需要 **100 倍候选**才到 0.98，且**不是 bit-exact**（V1 里同参数两次构建出现 9/10）。这与 iceberg-index 报告里"1bit 要 100 倍候选、3bit 只要 10 倍"的结论一致；我们的数据还显示 8 bit 在 recall 上没有额外收益（1.00 已封顶），只是更慢、索引更大——**默认值定 4 bit 是对的**。

## 6. 100M 的打算

- 数据：`sift100m_base`（98 GB，同样需要按 pk 去重，`data/` 很可能也是多份拷贝）、`sift100m_gt`（9.1 MB）。
- 落盘：float32 → 约 51 GB 到 `s3://shidapeng/lance-bench/sift100m`。
- 在 dev pod 上估 **8–12 小时**（读 98–196 GB + 写 51 GB + 建索引 + 查询）；不建议。
- 更合理：上 k8s 集群（他们 `sparkann-e2e` 镜像那套），预计 1.5–3 小时，需要先把我们的 bundle 做进镜像。
- 需要决定：先花 1–2 小时把镜像做出来走集群，还是接受 pod 上的 8–12 小时。

## 7. 现场保留物

| 路径 | 内容 |
|---|---|
| `s3://shidapeng/lance-bench/sift10m` | 10M 行的 Lance 表 + `sift_vec` 索引（供后续补测臂复用，约 6 GB） |
| `~/lance-tools/{sift_bench,sift_probe,sift_source_check,sift_filter_check}.py` | 脚本副本 |
| `~/lance-tools/bench-10m-{b4,bits}.json` + 对应 `.log` | 原始测量结果 |
