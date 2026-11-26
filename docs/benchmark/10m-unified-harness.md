# 10M 向量：对外数字只用 iceberg-tools harness 产出

卡片 #3255，2026-11-26。**本文是口径决定页**：lance-spark 对外引用的性能数字一律由
iceberg-tools 仓库的 `vector-benchmark`（`FormatBenchmark.java` + `format_benchmark/plan.py`
+ `run-format-benchmark.sh`）产出；lance-spark 仓库里的 `scripts/benchmark/` 只作内部诊断，
不再产出可对外对账的数字。

## 结论

1. **recall 回到 0.97–0.99**，不再出现 0.80/0.88/0.81。之前低的根因是我方 harness 不传
   `refine_factor`：对方的纯 Lance 臂发 `refine_factor => max(1, 0) = 1`，即"恰好 k 个候选"；
   不传时 Lance 不做 refine，候选不足 → recall 掉。统一后 recall 与 iceberg-tools 历史一致。
2. **tip（f3f417c）相对 base（b102cc7）**：k=10 **3.05×**、k=100 **2.47×**、k=2000 **2.99×**
   （同窗口暖态、相邻提交，p50）。
3. **与 iceberg-index 同窗口暖态比**：k=100 tip 快 **1.30×**（2854.8 vs 3717.5 ms）、
   k=2000 tip 快 **5.74×**（7912.3 vs 45419.2 ms）；k=10 的冰列是历史暖臂（标 `*`，
   不同窗口），tip 快 1.81×，只作参考。历史单臂 `cache=on` 数字不是暖态（缓存从空开始填），
   本页不用它下结论。
4. `spark.sql.lance.search.dataset.lease.enabled=false` 在**单查询 k=2000** 上没有收益：
   tip 7912.3 ms vs lease-off 8007.5 ms（差 1.2%，噪声内）。所以"lease 在 k=2000 回退"
   目前只能确认是**批量入口**现象；本页 harness 只测单查询 topk，批量要单独的批量口径。
5. base 的 `BatchScan` 读 **104 列**、tip 只读 **3 列**（`uniq_id`/`_distance`/`_rowid`），
   这是本页所有 k 差距的机制主因（#3257 的 required-column pushdown），不是缓存伪影。

## 为什么废掉第二套 harness

同一张表、同一个索引、同一个 nprobe，两套 harness 差在下面这些地方，导致数字不可对账：

| 项 | lance-spark 旧 harness（作废） | iceberg-tools harness（唯一口径） |
| --- | --- | --- |
| refine_factor | 不传（Lance 默认不 refine） | 纯 Lance 臂发 `refine_factor => max(1, 0) = 1` |
| index | `index => 'r3-ivf-4b'` | 不传（表上只有这一个向量索引） |
| version | `version => 56` | 不传（latest） |
| with_row_id | `true` | 不传 |
| 缓存预算 | 6 GiB | 22 GiB（23,622,320,128 B） |
| 样本 | 10 query × 3 repeat | k=10/100：10×2；k=2000：10×1 |
| 查询集 | 自造 10 条（qid 0..9） | HDFS 上历史同一份 10 条（q0000..q0009） |

前四项里 `refine_factor` 是 recall 的主因，`index/version` 还会改变查询入口（钉住索引与版本，
省掉每查询的解析；不钉则每次都解析），所以跨 harness 的绝对值只能看同一实现内部的相对值。

## 统一口径怎么跑

新增 params（不改 iceberg-tools 既有文件），每镜像每 k 一份：

- `vector-benchmark/params/lance-base-10m-k{10,100,2000}.yaml`
- `vector-benchmark/params/lance-tip-10m-k{10,100,2000}.yaml`
- `vector-benchmark/params/lance-tip-leaseoff-10m-k{10,100,2000}.yaml`（只多一条 lease=false）

做法：以 `r3-10m-vector-k100.yaml` / `r3-10m-vector-k2000.yaml` 为底，**只改**
`resources.image`/`image_digest`、`queries.topk`、`queries.repeats`；`index` 块、资源、
`cache`、`spark.conf`、`non_alignable` 逐字保留。因此臂标签仍是
`index/r3-ivf-4b/refine_factor=0/nprobe=8/cache=on`，与对方历史格子同标签。

单格式命令（跑在 shai，`~/runs/3255/unify/vb`）：

```bash
bash ./run-format-benchmark.sh --params params/lance-tip-10m-k2000.yaml \
  --format pure-lance --skip-index \
  --index-from-dir ~/runs/3233/10m/vector/build-pure-r2 \
  --out ~/runs/3255/unify/out-a3/tip-k2000/unify-r3-10m-k2000-tipf3f417c
```

索引**不重建**，用 #3233 建好的 `r3-ivf-4b`（32 段、4-bit RaBitQ、10,784,907 行、
14,258,676,863 B、build 102,333 ms）；`--index-from-dir` 把 build 记录带进结果。
queries/truth 用历史同一份文件的**字节拷贝**（新 HDFS 目录，历史目录不覆盖），结果里带 sha256。

资源与口径：12 executors × 4 cores × 30g heap + 12g overhead，driver 4c/12g，`task.cpus=1`，
22 GiB executor index cache，`queries.cache: [true]`（纯 Lance 侧是 no-op 对照，同 SQL 同配置）。

本轮为避开节点 `ephemeral-storage` 驱逐，提交时给 driver 加了
`spark.kubernetes.driver.node.selector.kubernetes.io/hostname=cpu-1122...`；只改调度位置，
不改 params、资源、SQL、索引或查询。

## 实际执行的 lance SQL（原文）

k=10：

```sql
SELECT uniq_id, _distance FROM VECTOR_SEARCH(table => 'lance.smoke.mm_fixed', query_vector => {q}, vector_column => 'qwen_3_4b_embedding', k => 10, refine_factor => 1, nprobes => 8)
```

k=100 / k=2000 同一条语句，只把 `k =>` 改成 100 / 2000。`{q}` 是绑定参数。

说明：任务书里写的 `doc_uuid` 是旧 harness 的列名；统一 params 的 `dataset.id_column` 是
`uniq_id`（queries/truth 里的 id 就是 uniq_id 值），所以 SQL 选 `uniq_id`，语义相同。
tip 镜像是同一个 SQL、同一个表、同一个索引，物理计划里 `BatchScan` 的列从 104 列降到 3 列。

## 结果（同窗口、同 params、同 queries/truth）

单元格是 p50（p95），单位 ms；每格样本数见 recall 表。冰列是**本次同窗口冷→暖两臂**的暖臂。

| 场景 | k | base b102cc7 | tip f3f417c | tip + lease=false | iceberg-index（暖） | 比值（tip vs base） |
| --- | --- | --- | --- | --- | --- | --- |
| 向量单查询 | 10 | 3529.4（6461.8） | 1156.4（3191.7） | — | 2088.4*（4390.9） | 3.05×（对冰 1.81×*） |
| 向量单查询 | 100 | 7041.2（42472.1） | 2854.8（5068.1） | — | 3717.5（6256.6） | 2.47×（对冰 1.30×） |
| 向量单查询 | 2000 | 23647.7（29523.8） | 7912.3（10656.4） | 8007.5（11817.8） | 45419.2（51037.1） | 2.99×（对冰 5.74×） |

recall（truth 深度 10 的口径：返回集与精确 top-10 的交集 / 10，每个 k 都用这一份真值）：

| 场景 | k | base | tip | tip + lease=false | iceberg-index | 样本数（base / tip / lease / ice） |
| --- | --- | --- | --- | --- | --- | --- |
| 向量单查询 | 10 | 0.97 | 0.97 | — | 0.95* | 20 / 20 / — / 20* |
| 向量单查询 | 100 | 0.99 | 0.99 | — | 0.98 | 20 / 20 / — / 20+20 |
| 向量单查询 | 2000 | 0.99 | 0.99 | 0.99 | 0.98 | 10 / 10 / 10 / 10+10 |

比值方向：k=10/100/2000 都是"tip 快 N×"（tip vs base 3.05× / 2.47× / 2.99×）。对冰列：
k=100 tip 快 1.30×（3717.5 / 2854.8）、k=2000 tip 快 5.74×（45419.2 / 7912.3）——两格都是本次
同窗口冷→暖两臂的暖臂；k=10 冰列是 2026-11-24 的历史暖臂（`*`），tip 快 1.81×，跨窗口只作参考。
冰侧的暖臂并不总是比冷臂快很多：k=2000 冷臂 51690.2、暖臂 45419.2（同应用先冷后暖），
说明 k=2000 的成本主要在候选扫描，不在索引文件加载。

`*` k=10 的冰列是 2026-11-24 16:43 的历史冷→暖两臂的暖臂（不同窗口），只作参考；
k=100 / k=2000 的冰列是本次同窗口（2026-11-26T04:23–04:52Z）冷→暖复测的暖臂。

**tip vs lease-off**：k=2000 7912.3 vs 8007.5 ms，tip 快 1.2%（噪声内），所以单查询 k=2000
没有 lease 回退。lease 的开/关只改一条 conf，params 的 sha256 不同、镜像相同。

## 与 iceberg-index 的历史数字为什么不能直接比

#3233 的 k=100 / k=2000 格子是**单臂 `cache=on`**：应用起来时 executor cache 是空的，
20/10 个样本里包含填充成本，标着 `cache=on` 但不是暖态（k=100：7983.8/21254.1，recall 0.98；
k=2000：82569.7/149910.6，recall 0.98）。只有 k=10 那格是**同应用先冷后暖两臂**
（暖臂 2088.4/4390.9，recall 0.95），才是真正的暖查询。

因此本页的冰列在本次窗口用 `r3-10m-vector-{k100,k2000}-coldwarm.yaml` 重测了冷→暖两臂，只取**暖臂**
（k=100：冷 10683.0 / 暖 3717.5；k=2000：冷 51690.2 / 暖 45419.2）。k=10 的冷→暖两臂是
2026-11-24 的同一模型（冷 9117.7 / 暖 2088.4），本次没有重测，表里标 `*`。历史单臂数字
（k=100 7983.8、k=2000 82569.7）只作附录，不用来算倍数。

## 证据

| 项 | 值 |
| --- | --- |
| 镜像 | base `sparkann-e2e:r3-20261125-lsbatch-b102cc7@sha256:374dddc63fc0de9b52bb604135594a38298c920be2950e9f1c87be72eb2ee0fb`（lance-spark b102cc7）；tip `sparkann-e2e:r3-20261125-tip@sha256:c7fe79da3b1e00274e7f765593083190c96963ada35337c69887d139de91b15b`（f3f417c）；冰 `r3-20261124-3d6fbf938b@sha256:70bb4930d429acb8b057f07fce337e47c337dad1a3176ad255a76e7a0eb6ea52` |
| 真实 jar 哈希 | `provenance.json` 现场计算：base bundle `c6b5c026…`、tip bundle `f4f4b8c7…`、lance-core 两者相同 `fe089991…`、iceberg-spark-runtime 均 `2e9d4ef8…`。镜像 label `lance-spark.bundle.sha256` 是旧值（3ee4c4fb），不可信，以 provenance 为准 |
| params | 路径见上；sha256：base k10 `8bd1385b…`、k100 `33524aef…`、k2000 `18544cd1…`；tip k10 `9e863529…`、k100 `a8267236…`、k2000 `3ce1cce2…`；leaseoff k10 `ef7714df…`、k100 `e0bc7e71…`、k2000 `c01ec04e…`；冰 coldwarm k100 `21593676…`、k2000 `cdd2a5ca…` |
| queries/truth | `hdfs://hdfs-namenode-0001…/sparkann/bench/format/oss32-r3-10m-k100/{queries.jsonl,truth.jsonl}`，sha256 `a41295a6769a21aeab644987a5d70430f2a4f1230ed8e55496d5f1271a6cefe5` / `88296783e45e0efc799af2571acdaaf8c108951d14341a9ab073c2db03498f83`；本次每个 run 目录各存一份字节拷贝 |
| 索引 | `r3-ivf-4b`，32 segments，10,784,907 行，14,258,676,863 B，build 102,333 ms；来源 `~/runs/3233/10m/vector/build-pure-r2` |
| 结果 | 每格 `results-*.json` + `events-*.jsonl` + `logs/*.driver.log` + `*.window.log`，在 shai `~/runs/3255/unify/out-a3/<cell>/`；被作废的两次尝试留在 `out/`、`out-a2/`，不用于结论 |
| 窗口 | 单查询 7 格：2026-11-26T03:57:03Z–04:22:50Z；冰侧冷→暖复测：04:23:19Z–04:52:39Z。每个 `*.window.log` 每 30s 记录一次外部 benchmark pod；该窗口内 `six-100m-*` 仅为 `ContainerStatusUnknown`（从未 Running），故不构成采样污染。out-a2 的 k=100 两格（base 8193.7 / tip 18691.5）与 100M 链 `six-100m-k2000-ice/pure` 的 Running 窗口重叠，逐样本双峰（tip 2.0–34.4s），已判废，不进表 |

## 不能对齐的项（表下必须读）

- **查询入口**：冰侧是 `ORDER BY vec_distance(...) LIMIT k` 走重写，纯 Lance 是
  `VECTOR_SEARCH` 表函数；解析、优化、调度开销不同，延迟差里含入口成本。
- **IVF 分区语义**：冰侧每个索引文件 round(sqrt(entries)) 个 list、探 8 个；纯 Lance 每段 581
  分区、探 8 个。"8" 相同，但宽度不同。
- **缓存**：只有冰侧有 executor 索引缓存；纯 Lance 的 `cache=on` 是同 SQL 同配置的 no-op 对照。
- **列裁剪**：base 读 104 列、tip 读 3 列（本页主要结论的机制），倍数不能跨镜像当作纯引擎差。
- **truth 深度**：truth 每 query 只有 10 个精确 id，所以本页的 recall 是"精确 top-10 的召回"，
  不是 recall@k；k=100/2000 的 recall 分母仍是 10。所有臂同一口径，可比。
- **driver 节点**：本轮 driver 钉在 cpu-1122（避开 ephemeral-storage 驱逐），历史格子没有钉；
  driver 位置不影响 executor 侧扫描，但严格说不是同一调度条件。

## 复现

1. 在 iceberg-tools worktree 的 `vector-benchmark/params/` 放本页列出的 params（或从本文的提交里取）。
2. 在 shai 上把 `vector-benchmark/` 部署到任意新目录（不要覆盖既有 `~/runs/3233/vb`）。
3. 为每个 run 在 HDFS `$BASE/<run-name>/` 播种 queries.jsonl / truth.jsonl（sha 必须一致）。
4. 用上面的单格式命令跑；`--skip-index --index-from-dir ~/runs/3233/10m/vector/build-pure-r2`。
5. 冰侧把 `--format pure-lance` 换成 `--format lance-iceberg`、params 换成 `r3-10m-vector-*-coldwarm.yaml`、
   `--index-from-dir` 换成 `~/runs/3233/10m/vector/build-r2`。
6. 结果读 `results-*.json` 的 `arms[].p50_ms/p95_ms/recall/samples`，窗口读 `<out>.window.log`。
