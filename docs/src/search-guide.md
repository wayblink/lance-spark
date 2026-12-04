# 向量与文本检索指南

本文介绍 `lance-spark` `dev` 分支的向量索引、全文索引，以及对应的 Spark SQL 用法、参数和调优方法。索引保存在 Lance 数据集中，不是 Spark 表索引；创建、刷新、删除索引都是 Lance 表事务的一部分。

!!! note "适用范围"
    本文描述 `dev` 当前能力，不保证所有已发布 bundle 行为一致。示例使用 Spark 3.5+ 的命名参数语法；Spark 3.4 可使用 `VECTOR_SEARCH` 的位置参数形式，但 `SEARCH(...)` 必需的 `search_columns` 没有位置参数槽，因此应使用 `WHERE lance_match(...)`。

## 1. 先理解两类索引

| 维度 | 向量索引 | 文本索引 |
|---|---|---|
| SQL 方法 | `USING ivf_rq` | `USING fts`，别名 `USING inverted` |
| 解决的问题 | 找出与查询向量最相似的行 | 找出包含查询词或短语的行，并按 BM25 相关性排序 |
| 索引内容 | 段内 IVF 质心 + RaBitQ 量化码 | 倒排表、词项统计；可选位置信息 |
| 主要入口 | `VECTOR_SEARCH(...)` | `SEARCH(...)`、`lance_match(...)`、`lance_match_phrase(...)`、`lance_multi_match(...)` |
| 排序字段 | `_distance`，越小越近 | `_score`，越大越相关 |
| 是否精确 | 近似检索；可用 `refine_factor` 提高召回，或用 `bypass_vector_index=true` 走精确扫描 | 倒排上的 BM25 精确打分；分布式路径要求索引覆盖全部 fragment |
| 常见组合 | 单查询、批量查询、混合检索 | 关键词、模糊词、短语、多列检索、混合检索 |

两类索引都由一个或多个物理 **segment（段）** 组成一个逻辑索引。段是并行构建和查询的重要单位：段越多，构建和检索的并行度越高，但每个段带来的数据集打开、索引加载、缓存和调度开销也越多。

分布式检索的总体流程是：

```text
Spark SQL
  → driver 规划索引段和未覆盖 fragment
  → executor 并行检索，各单位返回本地 top-k
  → Spark 全局归并得到最终 top-k
  → 可选：按 _rowid 回表读取最终胜出行的 payload
```

## 2. 前置条件

先启用 Lance Spark SQL 扩展，并把 Lance catalog 设为当前 catalog。未限定的 `lance_match` 等函数按默认 catalog 解析；默认 catalog 不是 Lance 时会报函数不存在。

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("lance-search")
    .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
    .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
    .config("spark.sql.catalog.lance.impl", "dir")
    .config("spark.sql.catalog.lance.root", "/path/to/lance/database")
    .config("spark.sql.defaultCatalog", "lance")
    .getOrCreate()
)
```

`VECTOR_SEARCH`、`SEARCH`、`HYBRID_SEARCH` 要求 `table` 是 namespace-backed Lance 表，例如 `lance.default.docs`，不能直接传数据集路径。分布式检索（向量、全文和混合）还要求 executor 能访问底层对象存储；需要临时凭证时，保持 `spark.sql.catalog.lance.executor_credential_refresh=true`（默认值）。

## 3. 五分钟示例

下面用一张同时包含文本和向量的表演示完整流程。向量维度必须是 8 的倍数，并且要在建表时声明为 fixed-size list。索引 DDL 使用 Lance 扩展语法 `ALTER TABLE ... CREATE INDEX`；标准 `CREATE INDEX ... ON ...` 在 Spark 4 上会报错并提示改用该语法。

```sql
CREATE NAMESPACE IF NOT EXISTS lance.default;

CREATE TABLE lance.default.docs (
    id BIGINT,
    title STRING,
    body STRING,
    embedding ARRAY<FLOAT>
)
USING lance
TBLPROPERTIES (
    'embedding.arrow.fixed-size-list.size' = '8'
);

INSERT INTO lance.default.docs VALUES
    (1, 'Vector Search', 'lance vector search', array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8)),
    (2, 'Full Text Search', 'spark sql full text search', array(0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.2, 0.1)),
    (3, 'Connector', 'lance spark connector', array(0.2, 0.2, 0.3, 0.3, 0.4, 0.4, 0.5, 0.5));

ALTER TABLE lance.default.docs
CREATE INDEX docs_vec USING ivf_rq (embedding)
WITH (
    metric = 'l2',
    num_partitions = 8,
    num_bits = 4,
    num_segments = 1
);

ALTER TABLE lance.default.docs
CREATE INDEX docs_fts USING fts (body)
WITH (
    base_tokenizer = 'simple',
    language = 'English',
    max_token_length = 40,
    lower_case = true,
    stem = false,
    remove_stop_words = false,
    ascii_folding = false,
    with_position = true,
    num_segments = 1
);
```

查询向量。上面的小示例显式使用 1 段；更大的表可以增加 `num_segments`，但实际段数不会超过 fragment 数：

```sql
SELECT id, body, _distance
FROM VECTOR_SEARCH(
    table => 'lance.default.docs',
    query_vector => array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8),
    vector_column => 'embedding',
    columns => array('id', 'body'),
    k => 10
)
ORDER BY _distance;
```

查询文本：

```sql
SELECT id, body, _score
FROM SEARCH(
    table => 'lance.default.docs',
    query => 'lance search',
    search_columns => array('body'),
    columns => array('id', 'body'),
    k => 10
)
ORDER BY _score DESC;
```

也可以使用 SQL 谓词形式：

```sql
SELECT id, body, _score
FROM lance.default.docs
WHERE lance_match(body, 'lance search')
ORDER BY _score DESC
LIMIT 10;
```

## 4. 向量索引

### 4.1 索引原理与适用场景

`ivf_rq` 把每个段中的向量按 IVF 列表组织，再用 RaBitQ 压缩向量编码。查询时只探测部分 IVF 列表，计算量化码距离，必要时回读原始向量重排。

它适合大规模、固定维度向量的近似最近邻检索。当前 SQL 建索引只支持 `ivf_rq`；不要把它与精确全表扫描混为一谈。若要求精确结果，使用 `bypass_vector_index => true`，但代价是扫描原始向量。

### 4.2 创建索引

```sql
ALTER TABLE lance.default.docs
CREATE INDEX docs_vec USING ivf_rq (embedding)
WITH (
    metric = 'l2',
    num_partitions = 256,
    num_bits = 4,
    num_segments = 8
);
```

| 参数 | 类型 | 默认值 / 取值 | 说明 |
|---|---|---|---|
| `metric` | String | `l2`；可选 `cosine`、`dot` | 距离度量。别名：`l2`/`euclidean`，`dot`/`ip`/`inner_product` |
| `num_partitions` | Integer | 约 `sqrt(每个段的平均行数)`，默认上限 4096；显式范围 1–65536 | 每个段的 IVF 列表数。`nprobes` 不随列表数同步扩大时，值越大通常扫描候选越少；训练和质心矩阵成本越高 |
| `num_bits` | Integer | `4`；范围 1–8 | 每个维度的 RaBitQ 位数。位数越低索引越紧凑，但量化误差更大 |
| `num_segments` | Integer | `min(fragment_count, spark.default.parallelism)`；必须为正整数 | 并行构建任务数，实际值会 clamp 到 fragment 数。每个段覆盖一段连续 fragment |
| `train` | Boolean | `true` | 向量索引不支持 `train=false`，因为空索引没有段内统计可用 |

`nprobes`、`ef`、`refine_factor` 是查询参数，不是 `CREATE INDEX` 参数；写入向量索引 `WITH` 子句会报未知选项。示例中的 `num_segments=8` 会 clamp 到实际 fragment 数；小表上看到 1 段是正常行为。

硬约束：

- 索引列必须是 float 或 double fixed-size list，维度必须是 8 的倍数。
- 一个索引只能包含一个向量列。
- 空表不能创建 `ivf_rq` 索引。
- `NULL` 向量不参与索引，也不会从 `VECTOR_SEARCH` 返回。
- 同名 `CREATE INDEX` 会替换旧索引。
- 向量段各自训练质心，不能像 FTS 段那样合并；`OPTIMIZE INDEX` 会明确拒绝向量索引。

如果现有表是普通 `ARRAY<FLOAT>`，不能通过事后 `SET TBLPROPERTIES` 把它变成 fixed-size list。需要重建表，并在建表时声明维度：

```sql
CREATE TABLE lance.default.docs_fixed
USING lance
TBLPROPERTIES ('embedding.arrow.fixed-size-list.size' = '8')
AS SELECT * FROM lance.default.docs;
```

重建会重写全部数据；维度不匹配的向量会写入失败，不会被补齐或截断。

### 4.3 单查询语法

```sql
SELECT id, title, _distance
FROM VECTOR_SEARCH(
    table => 'lance.default.docs',
    query_vector => array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8),
    vector_column => 'embedding',
    num_results => 10,
    distance_type => 'l2',
    columns => array('id', 'title')
)
ORDER BY _distance;
```

Spark 3.4 可简化成位置参数，只支持 `table`、`query_vector`、`k` 三个位置：

```sql
SELECT *
FROM VECTOR_SEARCH('lance.default.docs', array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8), 5);
```

### 4.4 批量查询

批量查询支持两种输入：内联向量字符串，或一张每行一个向量的查询表。

```sql
SELECT query_id, id, _distance
FROM VECTOR_SEARCH(
    table => 'lance.default.docs',
    queries => array(
        '0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8',
        '0.8,0.7,0.6,0.5,0.4,0.3,0.2,0.1'
    ),
    vector_column => 'embedding',
    k => 10
)
ORDER BY query_id, _distance;
```

```sql
CREATE TABLE lance.default.query_vectors (
    query_id INT,
    embedding ARRAY<FLOAT>
)
USING lance
TBLPROPERTIES ('embedding.arrow.fixed-size-list.size' = '8');

INSERT INTO lance.default.query_vectors VALUES
    (10, array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8)),
    (20, array(0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.2, 0.1));

SELECT query_id, id, _distance
FROM VECTOR_SEARCH(
    table => 'lance.default.docs',
    query_table => 'lance.default.query_vectors',
    query_id_column => 'query_id',
    query_vector_column => 'embedding',
    vector_column => 'embedding',
    k => 10
)
ORDER BY query_id, _distance;
```

批量查询的 `k` 是每个查询的结果数，总行数最多为 `查询数 × k`。`query_id` 从 0 开始，按输入顺序编号；`query_table` 中 `NULL` 向量会被跳过且不留编号空洞。若希望跨运行稳定映射，给 `query_id_column` 提供唯一值。查询表当前会在 driver 上读取为本地迭代器，超大查询表应先评估 driver 内存和网络开销。

批量查询走分布式路径（默认即开启）；显式设 `spark.sql.lance.search.distributed.enabled=false` 会被拒绝，且不支持 `offset`。

### 4.5 VECTOR_SEARCH 参数

| 参数 | 类型 | 必填 | 默认值 / 约束 | 说明 |
|---|---|---|---|---|
| `table` | String | 是 | — | namespace-backed Lance 表名 |
| `query_vector` | Array numeric | 三选一 | — | 单查询向量 |
| `queries` | Array&lt;String&gt; | 三选一 | — | 批量查询；每个元素是逗号分隔的浮点数 |
| `query_table` | String | 三选一 | — | 批量查询表 |
| `query_id_column` | String | 否 | — | 查询表的排序列；建议唯一 |
| `query_vector_column` | String | 否 | `vector` | 查询表中的向量列 |
| `vector_column` | String | 否 | Lance 默认 `vector` | 目标向量列，支持嵌套路径 |
| `num_results` / `limit` / `k` | Integer | 否 | `10`，必须为正整数 | 返回结果数 |
| `distance_type` | String | 否 | 由索引或 Lance 决定 | 查询层支持 `l2`、`cosine`、`dot`、`hamming` 及别名；`ivf_rq` 建索引只支持前三者 |
| `columns` | Array&lt;String&gt; | 否 | 全部列 | 输出列；`_distance` 总会包含，`array('*')` 表示全部列 |
| `filter` | String | 否 | — | Lance 过滤表达式 |
| `offset` | Integer | 否 | `0`，非负 | 跳过结果数；批量查询不支持 |
| `version` | Long | 否 | 当前版本 | 搜索指定 Lance 表版本 |
| `nprobes` | Integer | 否 | Lance 决定 | 每个段探测的 IVF 列表数；提高可增加召回，也增加扫描量 |
| `ef` | Integer | 否 | Lance 决定 | 图索引搜索参数；当前 SQL 建索引不创建图索引 |
| `refine_factor` | Integer | 否 | Lance 决定 | 过取 `k × refine_factor` 个候选，用原始向量重排 |
| `index` / `index_name` | String | 否 | 未命名时按显式 metric 唯一匹配；未设 metric 的多索引仍报歧义 | 按名选择仅分布式路径支持；没有 metric 匹配索引时允许精确平扫降级 |
| `query_parallelism` | Integer | 否 | 未设置；取值 `-1`/`0`/正整数 | 单查询内分区并行度：`-1` 使用 CPU 池，`0` 自动策略，正数限制并行度；namespace 路径忽略并 WARN |
| `lower_bound` / `upper_bound` | Float | 否 | — | 距离边界（下界含、上界不含）；需要支持该 API 的 Lance Java/JNI 构件，否则单查询退回 namespace 保留范围语义 |
| `bypass_vector_index` | Boolean | 否 | `false` | 绕过向量索引，走精确 flat KNN |
| `fast_search` | Boolean | 否 | `false` | 只搜索已索引 fragment；不能与 `bypass_vector_index` 同时为 `true` |
| `prefilter` | Boolean | 否 | 路径相关 | `true` 在 top-k 前过滤；省略或 `false` 时，受支持的标量过滤在 Spark 全局候选选优之后、offset 之前执行；不补齐被过滤的行 |
| `with_row_id` | Boolean | 否 | `false` | 输出 `_rowid` |

### 4.6 结果与排序

结果包含请求的表列和 nullable `_distance`。设置 `with_row_id=true` 或把 `_rowid` 放进 `columns` 时，还会返回 `_rowid`。批量结果额外包含非空 `query_id`。

分布式全局归并按 `_distance ASC, _rowid ASC` 排序，因此距离相同的行也有稳定顺序。外层仍需 `ORDER BY` 时，Spark 会再执行一次排序；延迟取数节点本身不保证输出顺序。

### 4.7 执行路径与多索引选择

默认由 executor 分布式执行，为每个向量索引段创建一个搜索单元，并为每个未覆盖 fragment 创建 flat KNN 单元，最后全局归并。需要回到 driver 侧、由 namespace 的 `queryTable` 执行（Spark 侧只有一个输入分区）时，显式关闭：

```sql
SET spark.sql.lance.search.distributed.enabled=false;
```

`bypass_vector_index=true` 只走 flat 单元；`fast_search=true` 只使用已索引单元，可能漏掉未索引数据。

同一列上存在多个向量索引时，显式 `distance_type` 可以选出唯一的度量匹配索引；多个同度量索引或没有指定度量仍会报歧义并列出名字，不按 manifest 顺序暗选。需要明确控制时，使用：

```sql
SELECT id, _distance
FROM VECTOR_SEARCH(
    table => 'lance.default.docs',
    index => 'docs_vec',
    query_vector => array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8),
    k => 10
)
ORDER BY _distance;
```

指定 `index` 后，名字不存在、索引度量与 `distance_type` 冲突、或同时给出的 `vector_column` 与索引列不一致，仍在规划期报错。未命名索引而显式指定度量时，分布式路径优先使用唯一匹配索引；没有可用匹配索引则按请求度量精确平扫并说明原因，`fast_search=true` 则拒绝这种降级。namespace 不能按名选索引：如果无法保证它会选择这个匹配索引，就显式转为精确平扫，避免查错索引；需要强制使用索引时，应开启分布式并指定 `index`。`bypass_vector_index=true` 始终跳过索引搜索。

### 4.8 向量索引维护

追加数据会产生新 fragment，旧索引不会自动覆盖它们。先检查覆盖率，再选择刷新或重建：

```sql
SHOW INDEXES FROM lance.default.docs;

ALTER TABLE lance.default.docs REFRESH INDEX docs_vec;
```

`REFRESH INDEX` 读取建索引时记录在表属性 `lance.index.<index_name>.vector` 中的参数，只构建未覆盖 fragment。`WITH` 中显式给出的 `num_partitions`、`num_bits`、`metric` 必须与原构建一致，否则报错；它们不是覆盖参数。旧索引没有记录该属性时，需要重新 `CREATE INDEX`。刷新新段可用 `WITH (num_segments=N)`，默认 `min(未覆盖 fragment 数, spark.default.parallelism)`；`train`、`build_mode`、`rows_per_range` 会被拒绝。

向量索引不能用 `OPTIMIZE INDEX` 合并段。要改变 `num_segments` 或段布局，只能用同名 `CREATE INDEX` 重建。

## 5. 文本索引

### 5.1 索引原理与适用场景

FTS 在文本列上建立倒排索引，把词项映射到包含它的文档，并用 BM25 计算相关性。它适合关键词检索、短语检索、多列检索和与向量检索组合的混合检索。

FTS 的分析器、语言、停用词和词干化行为由 Lance 原生实现决定。中文或其他语言场景应先用小样本验证分词和召回，不要假设 `simple` 就能满足所有语言需求。

### 5.2 创建索引

```sql
ALTER TABLE lance.default.docs
CREATE INDEX docs_fts USING fts (body)
WITH (
    base_tokenizer = 'simple',
    language = 'English',
    max_token_length = 40,
    lower_case = true,
    stem = false,
    remove_stop_words = false,
    ascii_folding = false,
    with_position = true,
    format_version = 2,
    num_segments = 8
);
```

`USING inverted` 与 `USING fts` 等价。下列常用参数都可省略，默认值由 Lance native 决定；为了可复现，示例仍显式写出完整配置。

| 参数 | 类型 | 默认值 / 取值 | 说明 |
|---|---|---|---|
| `base_tokenizer` | String | `simple` | 基础分词器；可选 `simple`、`whitespace`、`raw`、`code`、`ngram`、`icu`、`icu/split`、`lindera/*`、`jieba/*` 等 |
| `language` | String | `English` | 用于词干化和停用词，不是中文分词开关；支持的语言枚举由 Lance 决定 |
| `max_token_length` | Integer | `40` | token 的 UTF-8 字节数上限，严格小于该值；默认 `40` 下，`simple` 的连续中文 token 最多保留 13 个汉字（39 字节），14 个汉字会被丢弃 |
| `lower_case` | Boolean | `true` | 是否转小写 |
| `stem` | Boolean | `true` | 是否启用词干化 |
| `remove_stop_words` | Boolean | `true` | 是否移除停用词 |
| `ascii_folding` | Boolean | `true` | 是否把重音字符折叠为 ASCII，例如 `é` → `e` |
| `with_position` | Boolean | `false` | 是否记录位置信息；短语查询必须为 `true`；`ngram` 不支持该参数 |
| `num_segments` | Integer | `min(fragment_count, spark.default.parallelism)` | 并行构建段数，实际 clamp 到 fragment 数 |
| `train` | Boolean | `true` | FTS 支持延迟注册空索引；随后用 `REFRESH INDEX` 或同名 `CREATE INDEX` 填充。`train=false` 不能与 `num_segments` 同用 |
| `format_version` | Integer | 未设置；可选 `1`、`2`、`3` | 逐索引 FTS 格式版本；未设置时优先看环境变量，否则 text/block128 默认 v2，code 或 block256 默认 v3 |

FTS 还支持一批直接透传给 native 的高级参数：`analyzer`（`text`/`code`）、`lance_tokenizer`（`text`/`json`）、`min_ngram_length`、`max_ngram_length`、`prefix_only`、`block_size`、`split_identifiers`、`split_on_numerics`、`preserve_original`、`index_operators`、`memory_limit`、`num_workers`、`document_granularity`。`custom_stop_words` 需要数组，当前 Spark SQL 常量语法无法表达，需使用 Lance SDK。`CREATE INDEX` 与 `REFRESH INDEX` 都会在规划期拒绝未知 FTS 选项，并在错误中列出支持项；`build_mode`、`rows_per_range` 对 FTS 无效，也会明确拒绝。修改分析器参数后应重建索引并验证命中集合。

!!! warning "中文分词"
    `simple` 按 Unicode 字母数字切词，连续中文会成为一个 token，不做中文分词。需要中文分词时可评估 `icu`、`icu/split` 或 `jieba/*`；`icu` 系列有 CJK 词典分词和中文停用词测试，`jieba/*` 需要额外提供语言模型目录，仓库不打包。`language` 没有 `Chinese` 枚举，主要控制词干化和停用词，不要把它当作中文分词器。

逐索引格式版本参数叫 `format_version`，不是 `fts_version`。未设置时，Lance 优先使用环境变量 `LANCE_FTS_FORMAT_VERSION`；否则 text/block128 默认 v2，code 或 block256 默认 v3。需要固定版本时，在 driver 和 executor 上都设置环境变量：

```bash
LANCE_FTS_FORMAT_VERSION=2 spark-submit \
  --conf spark.executorEnv.LANCE_FTS_FORMAT_VERSION=2 \
  ...
```

Lance 14 更新了英文等拉丁语系停用词。若旧索引使用了 `remove_stop_words=true`，`OPTIMIZE INDEX` 不会重新分词，应重建索引以应用新停用词。

### 5.3 SEARCH 表函数

```sql
SELECT id, body, _score
FROM SEARCH(
    table => 'lance.default.docs',
    query => 'vector database',
    search_columns => array('body'),
    columns => array('id', 'body'),
    k => 10
)
ORDER BY _score DESC;
```

| 参数 | 类型 | 必填 | 默认值 / 约束 | 说明 |
|---|---|---|---|---|
| `table` | String | 是 | — | namespace-backed Lance 表名 |
| `query` / `search_query` | String | 是 | — | 全文查询文本 |
| `search_columns` | Array&lt;String&gt; | 是 | — | 要搜索的文本列；一列走 `match`，多列走 `multi_match` |
| `num_results` / `limit` / `k` | Integer | 否 | `10` | 返回结果数 |
| `columns` | Array&lt;String&gt; | 否 | 全部列 | 输出列；`_score` 总会包含 |
| `filter` | String | 否 | — | 过滤表达式；可能阻止分布式或延迟取数路径 |
| `version` | Long | 否 | 当前版本 | 搜索指定 Lance 表版本 |
| `with_row_id` | Boolean | 否 | `false` | 输出 `_rowid` |
| `deferral` | String | 否 | 跟随 session 配置 | 单查询覆盖延迟取数模式：`off`、`auto`、`force` |

`SEARCH` 必须使用命名参数，因为 `search_columns` 没有位置参数槽。Spark 3.4 上应使用 `WHERE lance_match(...)`。

### 5.4 WHERE 谓词形式

#### lance_match

```sql
lance_match(column, query)
lance_match(column, query, 'key=value,...')
```

| 选项 | 类型 | 默认值 | 约束 | 说明 |
|---|---|---|---|---|
| `fuzziness` | Integer | 未设置，由引擎决定 | ≥ 0 | 编辑距离；省略时引擎按 token 长度决定 |
| `operator` | String | `OR` | `AND` / `OR` | 查询词之间是任一匹配还是全部匹配 |
| `boost` | Float | `1.0` | 有限非负数 | 评分倍率，不影响行选择 |
| `prefix_length` | Integer | `0` | ≥ 0 | 模糊匹配时必须精确匹配的前缀长度 |
| `max_expansions` | Integer | `50` | ≥ 1 | 模糊词项最大扩展数 |

示例：

```sql
SELECT id, body, _score
FROM lance.default.docs
WHERE lance_match(body, 'machin lerning', 'fuzziness=1,operator=AND')
ORDER BY _score DESC
LIMIT 20;
```

#### lance_match_phrase

```sql
lance_match_phrase(column, query)
lance_match_phrase(column, query, slop)
```

`slop` 是词项之间允许的位置距离，默认 `0` 表示精确短语，必须为非负整数。FTS 索引必须使用 `with_position=true` 创建。

```sql
SELECT id, body, _score
FROM lance.default.docs
WHERE lance_match_phrase(body, 'vector search', 0)
ORDER BY _score DESC
LIMIT 20;
```

#### lance_multi_match

```sql
lance_multi_match(query, col1, col2, ...)
lance_multi_match(query, 'operator=AND|OR', col1, col2, ...)
```

至少需要两个带 FTS 索引的列。行匹配语义是“任意一列匹配”；`operator` 控制的是该列内查询词的关系，不是跨列关系。下面示例假设 `title` 和 `body` 都已建立 FTS 索引。

```sql
SELECT id, title, body, _score
FROM lance.default.docs
WHERE lance_multi_match('lance spark', 'operator=AND', title, body)
ORDER BY _score DESC
LIMIT 20;
```

### 5.5 相关性与限制

`_score` 是隐藏元数据列，不出现在 `SELECT *` 中；只有存在 FTS 查询时才能引用。若表中已有同名存储列 `_score`，FTS、`SEARCH` 和 `HYBRID_SEARCH` 会拒绝该表，需要先重命名存储列。

当前 FTS 查询还有以下限制：

- 一个 `WHERE` 只能使用一个 FTS 谓词；多列搜索使用 `lance_multi_match`。
- FTS 谓词不能放在 `OR` 或 `NOT` 中。
- 查询文本必须是字符串字面量，不能是列引用或任意表达式。
- 无界查询会返回所有匹配行；需要 top-k 时使用 `ORDER BY _score DESC LIMIT k`。
- 分布式 FTS 只在简单单列 `match`、`fuzziness` 未设置或为 `0`、Spark 下推 `_score DESC`（或 `_score DESC, _rowid ASC`）的 TopN、无任何 pushed/residual filter、无聚合、非 branch/tag、索引覆盖全部 fragment 时启用。
- 分布式 FTS 同分时按 `_score` 降序、`_rowid` 升序归并，每个段在截断前也按同一顺序打破同分。需要稳定全序时使用 `ORDER BY _score DESC, _rowid ASC`，该多键排序仍支持分布式 top-k。只按 `_score` 排序时同分边界的选择仍不确定；其他次级排序键、`_rowid DESC` 或更多排序键会退出分布式和 top-k 下推。
- 部分覆盖的索引可能改变 BM25 分数或排名；依赖分数阈值时，先 `REFRESH INDEX` 或 `OPTIMIZE INDEX` 到完整覆盖。

### 5.6 分布式 FTS 与延迟取数

简单文本查询默认每个 FTS 段一个 Spark task；不满足条件时自动退回 namespace 的 `queryTable`（catalog-only namespace 则回退本地 fragment 扫描）。需要让文本查询留在单 task 路径时显式关闭：

```sql
SET spark.sql.lance.search.fts.distributed.enabled=false;
```

driver 只计算一次全语料统计，各段用相同统计打分。若索引没有覆盖全部 fragment，查询会退回 namespace 或已有本地 FTS 路径，不漏掉追加后未索引的数据，并以 WARN 说明原因；namespace 路径的 `EXPLAIN` 也会标明降级。`auto` 同时保留融合取数，避免回表拿不到快照。空表在 `off`/`auto` 下返回空结果。降级与关闭分布式的行为一致，但不修复 Lance native 部分覆盖与完整覆盖之间的 BM25 分数差异。

分布式 FTS 的段任务原本各自读取本地 top-k 的 payload，全局只需要其中 `k` 行。`spark.sql.lance.search.payload.deferral.mode=auto` 默认开启延迟取数：段任务只返回 `_score` 和 `_rowid`，全局排序后按 rowid 回表。

文本 `auto` 使用 `k` 窗口，默认 `[25, 200]`；窗口外保持 fused 路径。这个窗口是在约 326k 行/段的 10M 和 100M 语料上校准的，段密度或 payload 宽度差异很大的部署应重新测量。单条 `SEARCH` 可以用 `deferral => 'force'` 或 `deferral => 'off'` 覆盖 session 设置；`force` 遇到不能满足段级计划的 `SEARCH` 会报错。`WHERE lance_match(...)` 形式没有单查询覆盖参数。多数不可改写的查询形状在会话 `force` 下仍保持融合；已经进入延迟取数资格判断后发现部分覆盖或空表，则会明确报告不能满足 `force`，不会带着缺失快照继续回表。

## 6. 混合检索

`HYBRID_SEARCH` 先分别执行向量查询和文本查询，再用 reciprocal rank fusion 融合：

```sql
SELECT id, body, _distance, _score, _relevance_score
FROM HYBRID_SEARCH(
    table => 'lance.default.docs',
    query_vector => array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8),
    query => 'lance search',
    vector_column => 'embedding',
    search_columns => array('body'),
    columns => array('id', 'body'),
    num_results => 10,
    candidates => 50,
    rrf_k => 60.0
)
ORDER BY _relevance_score DESC;
```

`candidates` 是每侧参与融合的候选数，默认 `num_results + offset`；显式值小于该下限时会被提升到 `num_results + offset`。`rrf_k` 默认 `60.0` 且必须为有限正数。

两侧分布式开关同时开启、恰好一个显式 `search_columns`、无 `filter`、FTS 索引覆盖全部 fragment 时，`HYBRID_SEARCH` 走分布式执行：向量段任务和文本段任务经一次 Union/exchange 进入全局 `LanceHybridRrf`，每侧先保留全局 `candidates` 个不同 row id，再计算 RRF。payload 按列处理：数值、日期时间和布尔列在合计名义宽度不超过 64 字节时随候选返回；字符串和二进制列默认只对最终赢家回表，因为 schema 无法证明其实际宽度。显式设置 `spark.sql.lance.search.hybrid.payload.carry.strings=true` 后，才按每个 32 字节的名义宽度携带这类标识列；FTS 文本列本身始终不随候选返回。两侧使用同一个数字快照，`index` 或 `index_name` 可指定向量索引，名字、列和 metric 在搜索任务开始前校验。

不满足条件时回退到单任务 namespace `queryTable` 路径，`EXPLAIN` 会显示 `LanceHybridSearchScan [fallback: ...]` 及原因；回退不要求 driver 直连对象存储，但只有显式传入 `version` 才能保证两次查询读取同一快照。显式指定的向量索引无法被 namespace API 保留，因此不会静默回退。分段近似向量搜索的候选可能与整索引查询不同，`candidates` 不变并不能保证 ANN 结果逐行一致。详见 [HYBRID_SEARCH](operations/dql/hybrid-search.md#execution)。

## 7. 索引维护命令

| 命令 | 用途 | 向量索引 | FTS 索引 |
|---|---|---|---|
| `SHOW INDEXES FROM table` | 查看覆盖率、段数、大小 | 支持 | 支持 |
| `REFRESH INDEX name` | 只构建未覆盖 fragment | 支持；读取原构建参数，显式参数必须一致 | 支持；必须复用原分析器配置 |
| `OPTIMIZE INDEX name` | driver 侧补覆盖并合并段 | 拒绝；段质心不同不能合并 | 支持；`num_indices_to_merge` 控制合并段数 |
| `CREATE INDEX name ...` | 全量构建或同名替换重建 | 支持；改变段布局需重建 | 支持；改变分析器需重建 |
| `DROP INDEX name` | 从 manifest 删除索引 | 支持 | 支持 |
| `VACUUM` | 回收旧版本和物理文件 | 支持 | 支持 |

```sql
SHOW INDEXES FROM lance.default.docs;

ALTER TABLE lance.default.docs REFRESH INDEX docs_fts
WITH (
    base_tokenizer = 'simple',
    language = 'English',
    max_token_length = 40,
    lower_case = true,
    stem = false,
    remove_stop_words = false,
    ascii_folding = false,
    with_position = true
);

ALTER TABLE lance.default.docs OPTIMIZE INDEX docs_fts
WITH (num_indices_to_merge = 4);

ALTER TABLE lance.default.docs DROP INDEX docs_fts;
VACUUM lance.default.docs;
```

`SHOW INDEXES` 返回 `name`、`fields`、`index_type`、`num_indexed_fragments`、`num_indexed_rows`、`num_unindexed_fragments`、`num_unindexed_rows`、`indexed_percent`、`num_segments`、`size_bytes`。`indexed_percent < 100` 表示还有未覆盖数据；行数是近似值。`OPTIMIZE INDEX ... WITH (num_indices_to_merge = 0)` 表示只补覆盖、不请求合并现有段。

`DROP INDEX` 不会立即删除物理索引文件，旧版本仍可能引用它们；需要回收空间时再执行 `VACUUM`。索引名包含 `-` 时，所有命令都要用反引号引用，例如 ``REFRESH INDEX `docs-fts` ``。

表级 `OPTIMIZE` 是数据 fragment 压实，不等于 `OPTIMIZE INDEX`。频繁追加和刷新会增加索引段数，并限制后续 fragment 压实能力；维护顺序上通常先压实数据，再刷新索引。

## 8. Spark 参数列表

### 8.0 规划原则

检索规划按能力选择路径，不提供 profile/preset 入口：只有优化路径能保持查询语义时才使用，否则选择正确的降级路径或明确失败。表征真实召回、内存、凭证寿命或写权限取舍的参数仍然保留；`fts.profile.enabled` 只是计时诊断开关，不是 profile 预设。具体执行限制以下文当前说明为准。

### 8.1 执行与调度

| 参数 | 默认值 | 作用 |
|---|---|---|
| `spark.sql.lance.search.distributed.enabled` | `true` | 向量检索由 Spark executor 分布式执行；`false` 改回 driver 侧 namespace `queryTable` |
| `spark.sql.lance.search.fts.distributed.enabled` | `true` | 简单 FTS 查询走段级分布式执行；不满足条件或显式 `false` 时走 namespace/本地融合扫描 |
| `spark.sql.lance.search.vector.affinity.enabled` | `true` | 向量段优先回到上次执行的 executor，利用本地索引缓存（与 FTS 侧默认一致）；`false` 交由调度器放置 |
| `spark.sql.lance.search.vector.grouping.enabled` | `false` | 向量单查询按 executor ID 分组段，以 Spark 报告的任务槽位限制组数；隐含开启 affinity |
| `spark.sql.lance.search.fts.affinity.enabled` | `true` | FTS 段优先回到上次执行的 executor |
| `spark.sql.lance.search.fts.grouping.enabled` | `false` | FTS 按 executor ID 分组段，以 Spark 报告的任务槽位限制组数；隐含开启 affinity |
| `spark.sql.lance.search.fts.profile.enabled` | `false` | 输出 FTS 规划、task、缓存命中和耗时指标 |

段亲和以 executor ID 为归属键，同 host 的多个 executor 不合并。host 仅参与 Spark 位置编码；实际调度保持软亲和。grouping 使用 Spark 报告的 executor 任务容量（含 task CPU/资源限制）；拓扑或容量不可用时保持一段一 task。扩缩容采用稳定分配，只迁移受影响的段。

### 8.2 延迟取数

| 参数 | 默认值 | 作用 |
|---|---|---|
| `spark.sql.lance.search.payload.deferral.mode` | `auto` | `off` 融合读取，`auto` 按成本模型，`force` 强制延迟取数 |
| `spark.sql.lance.search.vector.payload.deferral.auto.min.k` | `50` | 向量单查询 `auto` 延迟取数窗口下界（含该值）；低于它时回表的固定开销占主导 |
| `spark.sql.lance.search.vector.payload.deferral.auto.max.k` | `1000` | 该窗口上界（含该值）；高于它时融合侧的行号成片、随机回表反而更贵。每查询段数远多于本基准表时可调高 |
| `spark.sql.lance.search.payload.deferral.min.bytes` | `33554432` | 向量单查询 `auto` 的第二判据：k 在窗口外、但单单元 payload 估算达到该字节数（32 MiB）时仍延迟取数，覆盖极宽的行 |
| `spark.sql.lance.search.fts.payload.deferral.auto.min.k` | `25` | FTS `auto` 延迟取数窗口下界，包含该值 |
| `spark.sql.lance.search.fts.payload.deferral.auto.max.k` | `200` | FTS `auto` 延迟取数窗口上界，包含该值 |
| `spark.sql.lance.search.payload.deferral.chunk.rows` | `1024` | 每次回表请求的行数上限；宽行还会受约 16 MiB payload 预算限制 |
| `spark.sql.lance.search.payload.deferral.fetch.tasks` | `8` | 单条搜索查询（向量或 FTS）回表任务数上限；每约 256 个赢家切一个连续片段，小 k 仍单 task，`0` 保持单 task。向量批量仍按请求行数切分 |

向量单查询的 `auto` 先看赢家行数：融合路径让每个搜索单元各读一份本地 top-k，赢家又是稀疏 rowid，成本随「单元数 × k」的随机读增长，而 payload 字节可能很小。100M 校准（143 个单元）里 `k=10` / `k=100` 的融合取数各耗 2.9 s / 4.6 s，引擎本身约 0.4 s；`k=2000` 因 rowid 成片，融合取数低于前两档但仍高于行数阈值。低于行数阈值时固定开销占主导，保持融合；payload 极宽时由字节阈值兜底。向量批量查询在 `auto` 下默认不延迟取数，因为每个查询都要单独回表，成本随批量大小增长；需要时用 `force` 显式覆盖。嵌套 `struct`、`map` 等无法安全按 rowid 回表的列会导致 `auto` 回退，`force` 则直接报错。

### 8.3 向量批量查询

| 参数 | 默认值 | 作用 |
|---|---|---|
| `spark.sql.lance.search.batch.chunk.bytes` | `67108864` | 每个 native scan 的估算工作集预算，64 MiB；必须为正数 |
| `spark.sql.lance.search.batch.chunk.queries` | `0` | 每个 native scan 的查询数硬上限；`0` 表示不设上限，启用时必须不小于 `batch.min.queries` |
| `spark.sql.lance.search.batch.min.queries` | `1` | 每个 native scan 至少携带的查询数，必须至少为 1；预算不足时允许超预算并告警 |
| `spark.sql.lance.search.batch.merge.mode` | `bounded` | `bounded` 使用每查询有界 top-k。`spark` 已弃用，仅作兼容别名映射到 `bounded` 并 WARN 一次；非法值仍报错 |

`chunk.bytes` 是估算值，不是内存分配器；宽 payload 或高维向量接近 executor 内存上限时，应结合实际堆内存调低。

### 8.4 Dataset 复用与规划缓存

| 参数 | 默认值 | 作用 |
|---|---|---|
| `spark.sql.lance.search.dataset.lease.enabled` | `true` | executor 复用同一固定版本、同一凭证下的已打开 dataset |
| `spark.sql.lance.search.dataset.lease.max.entries` | `8` | 每个 executor 保留的空闲 dataset 数量 |
| `spark.sql.lance.search.dataset.lease.max.age.ms` | `60000` | dataset 最大复用年龄，超过后重建 |
| `spark.sql.lance.search.dataset.lease.idle.timeout.ms` | `60000` | 空闲 dataset 关闭时间 |
| `spark.sql.lance.search.metadata.cache.enabled` | 已弃用 | 兼容别名：`false` 等价于 `entries=0`（仍优先于 `entries`）并 WARN 一次；新配置直接用 `entries` |
| `spark.sql.lance.search.metadata.cache.entries` | `8` | driver 缓存的版本数；`0` 关闭 |

lease 不会跨版本、凭证或 namespace 复用，也不会为 `latest` 缓存一个可能过期的快照。

### 8.5 FTS 统计侧车

| 参数 | 默认值 | 作用 |
|---|---|---|
| `spark.sql.lance.search.fts.stats.sidecar.enabled` | `true` | 允许连接器在 `_lance_spark/` 下读写统计缓存 |
| `spark.sql.lance.search.fts.stats.vocabulary.enabled` | `true` | 优先使用建索引时生成的 `corpus_stats.tdf`，旧索引回退到一次性词表导出 |

只读表或不允许 driver 写存储的部署，可关闭 `sidecar.enabled`；这会增加重复查询的统计成本，但不会删除 Lance 建索引时写入 `_indices/` 的 `corpus_stats.tdf`。

### 8.6 Catalog 缓存与环境变量

| 参数 / 环境变量 | 默认值 | 作用 |
|---|---|---|
| `spark.sql.catalog.<name>.index_cache_backend` | 未设置 | 原生索引缓存 backend URI，例如 `moka://?capacity=6442450944` |
| `spark.sql.catalog.<name>.metadata_cache_backend` | 未设置 | 原生元数据缓存 backend URI |
| `spark.sql.catalog.<name>.executor_credential_refresh` | `true` | executor 打开 dataset 时是否通过 namespace 刷新临时凭证 |
| `LANCE_INDEX_CACHE_SIZE` | 6 GB | 未配置 backend 时的索引缓存字节数 |
| `LANCE_METADATA_CACHE_SIZE` | 1 GB | 未配置 backend 时的元数据缓存字节数 |
| `LANCE_IO_THREADS` | `64` | Lance 原生 I/O 线程数 |
| `LANCE_ALLOCATOR_SIZE` | 不限 | Arrow allocator 上限 |
| `LANCE_FTS_FORMAT_VERSION` | 未设置 | 环境级 FTS 格式版本覆盖；逐索引使用 `format_version`，需要在 driver 和 executor 保持一致 |

缓存 backend URI 优先于旧的 `LANCE_INDEX_CACHE_SIZE` / `LANCE_METADATA_CACHE_SIZE`。每个 catalog 有独立 session 和缓存；多 catalog 部署的总缓存预算按 catalog 数量叠加。

## 9. 调优建议

### 9.1 向量索引

1. **先定召回，再定位.** 用 `bypass_vector_index=true` 的精确结果作为对照，固定 queries、数据版本和资源，比较 recall@k、p50/p95、读取字节和索引缓存命中。不要只看延迟。
2. **`num_bits` 与 `refine_factor` 一起调.** `4` 位是默认起点；`num_bits >= 4` 时可从 `refine_factor=10` 开始，`1` 位码建议从 `30` 开始。提高 `refine_factor` 会增加原始向量回读，但通常能恢复量化损失的召回。
3. **`nprobes` 控制每个段的候选宽度.** 召回不足时优先提高 `nprobes`；它按段生效，不是全表共享。分布式路径把 `nprobes` 当精确探测数量，切换执行路径后应重新验证召回。
4. **`num_partitions` 不要盲目调大.** 每个构建 task 需要 `num_partitions × dimension` 的 float 质心矩阵；高维向量上过大值会直接增加 executor 堆压力。只有 `nprobes` 不随列表数同步扩大时，增加列表数才会减少每次扫描的候选；否则要同时评估召回和总扫描量。
5. **`num_segments` 是一次性取舍.** 更多段提高构建并行度，但增加查询固定开销、缓存压力和 driver 规划量；向量段不能合并，选型时尤其要谨慎。
6. **大表、多段、重复查询优先开分布式.** 配合段 affinity 和 grouping 可减少冷加载和调度波次；grouping 默认关闭，应在目标部署上验证。
7. **批量查询不要逐条发 SQL.** 批量共享一次索引打开和 scan，但要用 `batch.chunk.bytes` 限制单次 native scan 工作集。`auto` 延迟取数对批量默认不生效，宽 payload 批量要额外关注。
8. **始终缩小 `columns`.** 特别是开启延迟取数时，回表读取的是 TVF 声明的列，而不是外层 `SELECT` 的最窄列；省略 `columns` 会把向量列本身也当 payload 读取。

### 9.2 文本索引

1. **先保证语义正确.** `lower_case`、`stem`、`remove_stop_words`、`ascii_folding` 会改变命中集合和 BM25 分数；需要短语时一定开 `with_position`。修改这些参数需要重建索引。
2. **控制段数.** FTS 段数影响构建并行度、查询 task 数、固定开销和缓存压力。与向量不同，FTS 可以 `OPTIMIZE INDEX` 合并段，因此可以后续调整。
3. **保持完整覆盖.** 分布式 FTS 要求索引覆盖全部 fragment；部分覆盖会安全退回普通读取，可能更慢。追加数据后先 `SHOW INDEXES`，再 `REFRESH INDEX`；依赖分数阈值时，先确保 `indexed_percent=100`。
4. **给 top-k 留出下推空间.** `ORDER BY _score DESC LIMIT k` 是最有利的形状。额外过滤、模糊查询、多列 `multi_match`、聚合、branch/tag 或同分稳定排序要求，可能让查询回到默认路径。
5. **按实际段密度调延迟取数窗口.** 默认 `[25, 200]` 只是校准起点。段密度和 payload 宽度都会改变 fused 与回表之间的成本边界；差异很大时，用 `off`/`force` 做 A/B，而不是全局盲开。
6. **稳定工作负载再开 grouping.** affinity 默认开启；grouping 默认关闭。先确认缓存确实驻留，再比较一段一 task 与按 executor 任务槽位分组的 p50/p95 和读取字节。
7. **避免无界 FTS 查询.** 没有受支持的 top-k 下推时，所有匹配行都会返回。交互式检索应始终带合理的 `LIMIT`。

### 9.3 缓存与集群

- 用 `spark.sql.catalog.<name>.index_cache_backend` 和 `metadata_cache_backend` 显式配置缓存，不要用 read option 调整 catalog session 缓存。
- 索引缓存预算应覆盖热点索引工作集；`numIndexCacheHits` 只说明缓存查找命中，不证明整个索引文件或全部 IVF 列表驻留。向量路径结合 `numBytesRead`、`numPartsLoaded`、executor 落点和缓存预算判断；FTS profile 主要提供 cache hits/misses、open/scan/batch 耗时和规划指标，不要套用向量扫描的 IO 计数。
- 重复查询同一版本时，dataset lease 和 planning cache 能省掉 dataset 打开与索引发现；表持续提交新版本时，它们的收益会下降。
- executor 数量、每 executor core/堆、缓存预算、数据布局、索引参数和查询集合必须在性能对照中保持一致；任何一项不对齐都要在结论中说明偏差方向。
- 用 Spark SQL 物理计划确认实际路径：向量是否出现 `LanceDistributedSearchScan`，FTS 是否出现 `LanceDistributedFtsScan`，批量是否出现 `LanceBatchTopK`，延迟取数是否出现 `LanceFetchPayload`，以及批量计划的 `chunkQueries`。

## 10. 常见问题

| 现象 | 原因与处理 |
|---|---|
| `VECTOR_SEARCH` / `SEARCH` 不存在 | 未启用 `org.lance.spark.extensions.LanceSparkSessionExtensions` |
| `lance_match` 函数不存在 | `spark.sql.defaultCatalog` 不是 Lance catalog |
| `SEARCH` 在 Spark 3.4 上报参数错误 | `search_columns` 需要命名参数；改用 `WHERE lance_match(...)` |
| 向量索引创建失败，提示不是 fixed-size list | 普通 `ARRAY<FLOAT>` 不能后加维度；按示例重建表 |
| 向量维度报错 | `ivf_rq` 要求维度是 8 的倍数 |
| 带过滤的分布式向量查询报错 | 基本标量后过滤已支持普通、批量和命名索引查询；复杂表达式仍可能退回 namespace。批量/命名索引无法保持合同的退路会明确报错；后过滤需融合取数，`force` 不能被静默忽略 |
| 指定 `index` 报错 | 按名选择只在分布式向量路径支持；显式设 `spark.sql.lance.search.distributed.enabled=false` 时会报错 |
| 查询结果与预期索引不一致 | 使用 `index => 'name'` 或显式 `distance_type` 消除歧义；namespace 不能保证选中匹配索引时会转精确平扫 |
| `distance_type` 与索引度量冲突 | 命名索引仍报错；未命名时先匹配度量，再平扫降级。`fast_search=true` 不允许平扫 |
| 短语查询失败 | 建索引时没有 `with_position=true`；重建 FTS 索引 |
| 分布式 FTS 没生效 | 检查是否简单单列 `match`、无模糊/过滤/聚合、非 branch/tag、索引是否全覆盖 |
| `REFRESH INDEX` 向量参数冲突 | 显式参数与原构建不同；去掉参数或保持一致，改参数请重建索引 |
| `OPTIMIZE INDEX` 向量被拒绝 | 向量段质心不同不能合并；这是当前设计限制 |
| `_score` 列冲突 | 表中有同名存储列；先重命名该列 |
| 批量 `query_id` 每次映射不同 | `query_table` 没有唯一且稳定的 `query_id_column` |
| 向量延迟取数没有生效 | 单查询检查投影行数是否达到 `payload.deferral.auto.min.k`（默认 10）且 payload 类型可回表；批量在 `auto` 下始终 fused，需要显式 `force` |
| FTS 延迟取数没有生效 | 检查 `k` 是否在 `[25, 200]`、是否满足段级计划、payload 是否支持 rowid 回表，以及 `SEARCH` 的 `deferral` 覆盖 |
| 缓存命中但查询仍慢 | 命中计数不等于驻留；检查读取字节、加载 part、缓存预算和 executor 落点 |

## 11. 详细参考

- [CREATE INDEX](operations/ddl/create-index.md)：完整索引方法与 DDL 选项
- [VECTOR_SEARCH](operations/dql/vector-search.md)：向量查询、批量查询、执行计划与指标
- [Full-Text Search](operations/dql/fts.md)：FTS 函数、分布式执行与限制
- [SEARCH](operations/dql/search.md)：文本表函数参数
- [HYBRID_SEARCH](operations/dql/hybrid-search.md)：混合检索与 RRF
- [REFRESH INDEX](operations/ddl/refresh-index.md)、[OPTIMIZE INDEX](operations/ddl/optimize-index.md)、[SHOW INDEXES](operations/ddl/show-indexes.md)：索引维护
- [Configuration](config.md) 与 [Performance Tuning](performance.md)：完整配置、缓存和指标说明
