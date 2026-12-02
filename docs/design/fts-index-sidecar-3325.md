# FTS 索引侧车与缓存设计（对标 iceberg-index）

状态：P1 按 query 侧车已实现（card/3325），P2 段级并行与位置调度已落地（card/3320），词表导出 v2 已实现（card/3327），查询优先使用索引构建期持久化的词表（card/3327，internal.5），DDL 分段提交也写构建期词表（card/3332，internal.6），internal.7 增加段预载与缓存统计 API。目标：表级 BM25 统计常驻 driver、段 payload 常驻 executor、任务按位置调度，把 100M 新 query 的规划成本从 ~100s 降到毫秒级，同时保持与 `queryTable` 全量扫描逐行等价。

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

### 3.1 为什么 P1 按 query 而不是全局词表

初稿设想版本级 `terms: List<u8>` + `df: List<u32>`（全量词表）。P1 无法在 Java 层生成：JNI 只暴露 `Dataset.ftsCorpusStatistics(column, queryText)`，它用索引自己的 analyzer 把 query 分词后逐段取这些词的 df；driver 侧没有 analyzer，也无法枚举全部词。因此 P1 只能省掉“重复 query / 重启后同一 query”的原生统计扫描，新 query 仍要一次原生统计。

P1 依赖的上游接口已由 lance-fork 补齐（`7c8033b` 导出词表、`ec1af0a` 按词点查，构件 `14.0.3-internal.4`）：`Dataset.writeFtsCorpusStats(column, outputPath)` 导出 `(term, df)` 表并在 summary 里给出 `num_docs`/`total_tokens`/`fingerprint`，`Dataset.ftsCorpusStatisticsFromVocabulary(column, queryText, tablePath)` 用索引 analyzer 分词后点查，返回与 `ftsCorpusStatistics` 相同的 scorer JSON。分词留在 Rust 侧，是 v2 的前提（Java driver 仍然没有 analyzer）。

### 3.2 词表导出 v2（P2 之后，card/3327）

词表有两个来源，优先用索引构建期已经持久化的那份，driver 自己的导出只作为回退：

- **构建期表**（首选）：`_indices/<segment-uuid>/corpus_stats.tdf`，建索引时由 native 导出，旁边有 `corpus_stats.tdf.json` 记录它覆盖的段集合与 fingerprint。`Dataset.ftsCorpusStatsFile(column)` 只在该表仍描述当前 manifest 的段集合、且文件确实存在时返回 URI，索引重建、追加、合并或文件被删都返回 `null`，因此不会拿到过期表。命中时 driver 不 stat、不写、不删，直接把这个 URI 交给 `ftsCorpusStatisticsFromVocabulary`。这一路是 lance-fork `1788138`（构件 `14.0.3-internal.5`）新增的：建索引/`optimize_indices` 提交后导出，`Dataset.ftsCorpusStatsFile` 负责校验。
- **driver 导出**（回退）：索引没有构建期表（旧格式索引、构建钩子失败、非 FTS/非行粒度索引）时才走。位置：`<dataset-root>/_lance_spark/fts_vocabulary/<column>/v<version>.tdf`，与 v1 同根、不同子目录，同样避开 `_indices/`。一个文件覆盖该版本所有 query，流程是：

  1. 首次需要统计时调 `Dataset.writeFtsCorpusStats(column, path)` 导出排好序的 `(term, df)` 表（LANCETDF v2，footer 带 `num_docs`/`total_tokens`），返回 summary JSON（`column`、`num_docs`、`total_tokens`、`terms`、`bytes`、`fingerprint`）。
  2. 之后每条 query 调 `Dataset.ftsCorpusStatisticsFromVocabulary(column, queryText, path)`：索引 analyzer 分词去重 → 按词二分点查 df → 用文件 footer 的 totals 构造与 `MemBM25Scorer` 一致的 scorer JSON。100M 上这把“一次原生全段统计（~55s）”换成一次毫秒级点查。

获取顺序（`FtsStatsCache.statistics`）：内存 `FtsPlanCache`（version+query）→ v2 词表（先构建期表，再 driver 导出）→ v1 按 query 侧车 → 原生 `ftsCorpusStatistics`。v2 命中时后两条都不执行；v2 不可用才轮到 v1 与原生，因此 v1 保留为“词表写不了（只读表等）时”的按 query 回退。

- 来源判定：每个 `(dataset root, version, column)` 只做一次判定并缓存。判定顺序是先问 `ftsCorpusStatsFile`（构建期表），返回非空即采用，记为 built 来源，不 stat 也不写；返回 `null`、抛异常或 URI 非法才进入 driver 导出。因此同一版本的第二条 query、第二次 plan 都不会再触发 native 的段 sidecar 探测。
- 导出触发：只在内存未命中、v2 开启且没有构建期表时进行；每个 `(dataset root, version, column)` 在进程内只导出一次。文件已存在（别的 driver 或重启前导过）直接复用，不再 stat/写。版本或列变化就是新键，各自导出。
- summary 校验：`column` 匹配、`num_docs`/`total_tokens`/`bytes` 存在且 `bytes > 0`、`fingerprint` 非空；任一不满足按导出失败处理，并删掉刚写的文件，避免半截文件被后续 query 反复使用。
- 降级：导出失败（只读表、无权限、scheme 没有对应 Hadoop FileSystem、summary 不可信）记一次 WARN 并在进程内缓存为不可用，之后直接走 v1/原生；词表点查失败（文件损坏/被删/格式过旧）记一次 WARN、计数 fallback 并清缓存：当前 query 立刻回退原生，下一次规划重建导出。两条来源的善后不同——driver 自己的导出会被删掉以便重建，**构建期表属于索引目录，连接器绝不删除或改写**，只把该 `(root, version, column)` 标记为 built 不可用，下一次规划跳过它去写 driver 导出。任何一条路径都不影响查询成功与打分。
- 配置：`spark.sql.lance.search.fts.stats.sidecar.enabled`（默认 true，控制 v1+v2 与 `_lance_spark/` 读写）、`spark.sql.lance.search.fts.stats.vocabulary.enabled`（默认 true，单独关 v2 用于回退对比）。
- 计数与日志：`FtsVocabularySidecar.stats()` 暴露 `exportAttempts` / `exports` / `exportFailures` / `hits` / `misses` / `fallbacks` / `builtHits` / `builtMisses`。`builtHits` 只在一个版本首次采用构建期表时 +1（缓存命中不重复计数），`builtMisses` 表示该版本没有可用构建期表、回退到 driver 导出。采用时打 DEBUG `Adopted the build-time ... table`，导出路径沿用原有告警；测试经 `FtsStatsTestSupport.snapshot()` 读 `vocabularyBuiltHits` / `vocabularyBuiltMisses`，断言“构建期表命中时 `nativeLoads == 0` 且 `vocabularyExports == 0`”。
- 边界与风险：导出文件大小随词表增长（100M 文本远大于小表；导出过程在 driver 本地临时盘 spill，空间约等于输出大小）；旧版本 `.tdf` 目前不主动清理，按文件名版本累积；对象存储路径沿用 dataset URI（`s3://` 由 Rust 侧解析），存在性检查/删除经 Hadoop FS（`s3`→`s3a`），与 v1 一样依赖 Hadoop `s3a` 配置；只读表首次规划记一次 WARN 后固定走回退路径。
- 构建期表的覆盖面：native `Dataset.createIndex`、`optimize_indices` 的追加/合并，以及 Spark SQL 的 `ALTER TABLE ... CREATE INDEX ... USING fts`（`AddIndexExec` 的分布式段构建后走 `commit_existing_index_segments`）都会在提交成功后写这份表（`14.0.3-internal.6` 起；三条路径共用 `Dataset::maybe_persist_fts_corpus_stats`，失败只 WARN、查询回退 driver 导出）。不写表的情形：非 FTS 索引提交、list-element 粒度的 FTS 索引（语料统计按行文档计）、提交失败、以及本次提交的段覆盖不完整（RefreshIndex 的增量场景）。
- 进程内已采用构建期表后文件被外部删除：缓存决定不会重新探测，当前缓存的路径点查失败 → 计一次 fallback 并回退原生打分，下一次规划标记 built 不可用、改走 driver 导出。实测路径见 `aDeletedBuildTimeVocabularyIsExportedLazily`（删文件发生在首次判定之前）与单测 `aBrokenBuildTimeTableIsNotRemovedAndIsSkippedAfterwards`（判定之后）。

## 4. 语义

侧车只存统计，不改变打分：每段仍用表级 IDF 打分，结果与 `queryTable` 全量扫描逐行等价。P3 若自研索引格式替换 lance inverted index，需保持该等价性并通过差分测试。

## 5. 阶段

- P1（已完成，card/3325）：按 query 侧车 + driver 缓存。测试覆盖：同一 query 第二次规划不重算、新缓存实例从侧车读回、侧车路径下 distributed 与 queryTable 逐行等价、写侧车失败仍可查询。
- P2（已完成，card/3320）：executor 记账 + 位置表（指标：cache hits/bytes/evictions、locality 命中率）。
- v2（已完成，card/3327）：词表导出 + 按词点查，新 query 不再做原生统计；测试覆盖：第二条不同 query `nativeLoads == 0`、导出被删/损坏回退、开关关闭回退、distributed 与 queryTable 逐行等价。
- 构建期表优先（已完成，card/3327，internal.5）：单测覆盖采用构建期表（不 stat、不导出）、无表/抛异常时回退导出、点查失败不删索引文件且后续跳过、同版本只解析一次；集成覆盖 native 建索引后 `vocabularyBuiltHits == 1` 且 `vocabularyExports == 0`、删掉构建期表后 `vocabularyBuiltMisses == 1` / `vocabularyExports == 1` / `nativeLoads == 0`、关闭 vocabulary 时不触碰构建期表、以及 distributed 与 `queryTable` 逐行等价。
- P3：自研 FTS 索引格式（用户已授权，单独评审）
- P4：100M 度量与取证
