# FTS 索引侧车与缓存设计（对标 iceberg-index）

状态：草案（card #3325）。目标：表级 BM25 统计常驻 driver、段 payload 常驻 executor、任务按位置调度，把 100M 新 query 的规划成本从 ~100s 降到毫秒级，同时保持与 `queryTable` 全量扫描逐行等价。

## 1. 问题

100M 的 `fts-bm25` 有 317 个索引段，每段 1 个 partition：`tokens` 91MB、`invert` 58MB、`docs` 2MB，总 46.8GB。段内没有持久化语料统计，driver 每次新 query 都要逐段查词典算 df，且是对象存储往返（~102s/query）。executor 侧依赖 Lance 原生 6GiB 缓存，无字节预算记账与命中指标；分区位置表只按哈希，不知道真实驻留。

## 2. 对标 iceberg-index

| iceberg-index | 本设计 |
|---|---|
| `driver_metadata_cache` | driver 侧 `FtsStatsCache`：段 totals + 版本级 term→df 侧车，常驻 |
| `ExecutorIndexCache`（字节预算/淘汰/hits/bytes 指标） | executor 侧 `FtsSegmentCache`：段 payload 记账，指标暴露 |
| `IndexFileRdds.tasks(..., locationsTable, locality)` | `LanceDistributedFtsScan` 位置表由 文件→executor 表 生成 preferredLocations |

## 3. 侧车格式 v1

目录：`_indices/<segment-uuid>/stats.lance`（每段，小文件）
- `num_docs: u64`、`total_tokens: u64`

目录：`_indices/_fts_stats/<column>-<version>.lance`（版本级）
- `terms: List<u8>`（排序）、`df: List<u32>`（全局 df，= 各段 posting 长度之和）

写入：建索引/OPTIMIZE 时写；查询发现缺失时计算并持久化（幂等、按 version 命名、并发写用 CAS/忽略已存在）。
读取：driver 读一次，常驻内存；executor 只读段文件本体，不读侧车（统计由 driver 下发）。

## 4. 语义

侧车只存统计，不改变打分：每段仍用表级 IDF 打分，结果与 `queryTable` 全量扫描逐行等价。P3 若自研索引格式替换 lance inverted index，需保持该等价性并通过差分测试。

## 5. 阶段

- P1：侧车 v1 + driver 缓存（本卡第一步，验收：100M 新 query 规划 ms 级、distributed 与 queryTable 逐行等价）
- P2：executor 记账 + 位置表（指标：cache hits/bytes/evictions、locality 命中率）
- P3：自研 FTS 索引格式（用户已授权，单独评审）
- P4：100M 度量与取证
