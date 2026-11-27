# FTS 索引侧车与缓存设计（对标 iceberg-index）

状态：P1 已实现（card/3325）。目标：表级 BM25 统计常驻 driver、段 payload 常驻 executor、任务按位置调度，把 100M 新 query 的规划成本从 ~100s 降到毫秒级，同时保持与 `queryTable` 全量扫描逐行等价。

## 1. 问题

100M 的 `fts-bm25` 有 317 个索引段，每段 1 个 partition：`tokens` 91MB、`invert` 58MB、`docs` 2MB，总 46.8GB。段内没有持久化语料统计，driver 每次新 query 都要逐段查词典算 df，且是对象存储往返（~102s/query）。executor 侧依赖 Lance 原生 6GiB 缓存，无字节预算记账与命中指标；分区位置表只按哈希，不知道真实驻留。

## 2. 对标 iceberg-index

| iceberg-index | 本设计 |
|---|---|
| `driver_metadata_cache` | driver 侧 `FtsStatsCache`：进程内 LRU（版本 + query 键）+ 版本/query 级侧车，重启后可复用 |
| `ExecutorIndexCache`（字节预算/淘汰/hits/bytes 指标） | executor 侧 `FtsSegmentCache`：段 payload 记账，指标暴露 |
| `IndexFileRdds.tasks(..., locationsTable, locality)` | `LanceDistributedFtsScan` 位置表由 文件→executor 表 生成 preferredLocations |

## 3. 侧车格式 v1（P1 已实现）

位置：`<dataset-root>/_lance_spark/fts_stats/<column>/v<version>-<sha256(queryText)>.json`。

不复用初稿的 `_indices/_fts_stats/`：`_indices/<uuid>/` 由 Lance 按索引 UUID 管理，`cleanup_old_versions` 会把不是已引用索引 UUID 的一级目录当作孤儿索引删除（`rust/lance/src/dataset/cleanup.rs` 的 `_indices` 分支）。`_lance_spark/` 是不被 Lance 管理的普通目录，未知顶层目录和 `.json` 文件会被 cleanup 放过。

每个条目是一份不可变快照（UTF-8 JSON）：

```json
{
  "schema": "lance-spark-fts-stats/1",
  "column": "body",
  "version": 17,
  "indexFingerprint": "<sha256(ftsIndexSegments(column) JSON)>",
  "queryText": "alpha beta",
  "statistics": {
    "total_tokens": 9,
    "num_docs": 6,
    "token_docs": {"alpha": 5, "beta": 3}
  }
}
```

- `statistics` 就是 `Dataset.ftsCorpusStatistics(column, queryText)` 返回的 `MemBM25Scorer` JSON，原样保存；读回只重序列化同一棵 JSON 树，不重算、不改字段，交给 `ScanOptions.ftsCorpusStatistics` 后与原生计算语义一致。
- 命中条件：schema、column、version、queryText 全等，且 `indexFingerprint` 等于当前 `ftsIndexSegments(column)` 的 sha256。提交新版本或重建索引（段 UUID 变化）都会失效；损坏、截断、超大条目按 miss 处理，重算但不再写坏文件。
- 写入：首次原生计算后写一次；文件名已含 version 与 query hash，重复写返回 `ALREADY_PRESENT`，不做读-改-写，并发写不会互相覆盖不同键。失败（只读表、无权限、scheme 没有对应 Hadoop FileSystem）只记一次 WARN，查询继续走进程内缓存。
- 读取：进程内 LRU 未命中时先读侧车；侧车缺失/不可用才调原生 `ftsCorpusStatistics`。
- 清理：旧版本条目暂不主动删除，按 version 目录累积；后续可结合 `cleanup_old_versions` 的保留窗口删除低版本目录。

### 3.1 为什么按 query 而不是全局词表

初稿设想版本级 `terms: List<u8>` + `df: List<u32>`（全量词表）。P1 无法在 Java 层生成：JNI 只暴露 `Dataset.ftsCorpusStatistics(column, queryText)`，它用索引自己的 analyzer 把 query 分词后逐段取这些词的 df；driver 侧没有 analyzer，也无法枚举全部词。要落成全局词表侧车，需要上游新增“导出词表 + 全局 df”的接口（例如 `Dataset.ftsCorpusVocabulary(column)`），这是后续阶段（侧车走向新 query 毫秒级）的前置依赖。在它出现前，侧车只能省掉“重复 query / 重启后同一 query”的原生统计扫描，新 query 仍要一次原生统计。

## 4. 语义

侧车只存统计，不改变打分：每段仍用表级 IDF 打分，结果与 `queryTable` 全量扫描逐行等价。P3 若自研索引格式替换 lance inverted index，需保持该等价性并通过差分测试。

## 5. 阶段

- P1（已完成，card/3325）：侧车 v1 + driver 缓存。测试覆盖：同一 query 第二次规划不重算、新缓存实例从侧车读回、侧车路径下 distributed 与 queryTable 逐行等价、写侧车失败仍可查询。100M 新 query 的毫秒级规划需等 §3.1 的上游词表接口。
- P2：executor 记账 + 位置表（指标：cache hits/bytes/evictions、locality 命中率）
- P3：自研 FTS 索引格式（用户已授权，单独评审）
- P4：100M 度量与取证
