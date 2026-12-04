# Configuration

Spark DSV2 catalog integrates with Lance through [Lance Namespace](https://github.com/lance-format/lance-namespace).

## Spark SQL Extensions

Lance provides SQL extensions that add additional functionality beyond standard Spark SQL. To enable these extensions, configure your Spark application with:

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-example") \
        .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-example")
        .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-example")
        .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
        .getOrCreate();
    ```

=== "Spark Shell"
    ```shell
    spark-shell \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.extensions=org.lance.spark.extensions.LanceSparkSessionExtensions
    ```

=== "Spark Submit"
    ```shell
    spark-submit \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.extensions=org.lance.spark.extensions.LanceSparkSessionExtensions \
      your-application.jar
    ```

### Features Requiring Extensions

The following features require the Lance Spark SQL extension to be enabled:

- [VECTOR_SEARCH](operations/dql/vector-search.md) - Run vector similarity search through Lance namespace execution
- [SEARCH](operations/dql/search.md) - Run full-text search through Lance namespace execution
- [HYBRID_SEARCH](operations/dql/hybrid-search.md) - Combine vector and full-text search with reciprocal rank fusion
- [Full-Text Search](operations/dql/fts.md) - `lance_match`, `lance_match_phrase`, and `lance_multi_match` SQL functions for querying FTS indexes
- [ADD COLUMNS with backfill](operations/dml/add-columns.md) - Add new columns and backfill existing rows with data
- [UPDATE COLUMNS with backfill](operations/dml/update-columns.md) - Update existing columns using data from a source
- [OPTIMIZE](operations/ddl/optimize.md) - Compact table fragments for improved query performance
- [OPTIMIZE INDEX](operations/ddl/optimize-index.md) - Incrementally maintain a named index
- [VACUUM](operations/ddl/vacuum.md) - Remove old versions and reclaim storage space

## Per-write Transaction Properties

Attach optional string properties to a write using prefixed options:

```python
df.writeTo("lance.default.events").option(
    "transaction_properties.request_id", "example-42"
).option(
    "transaction_properties.application", "import"
).append()
```

Prefixed property names must be non-empty and are normalized to lowercase,
independently of the system locale, following Spark's case-insensitive option
semantics. Values retain their case, Unicode and empty strings.

Alternatively, pass a JSON object through `transaction_properties`. JSON property
names preserve their exact case and may be empty:

```python
df.writeTo("lance.default.events").option(
    "transaction_properties", '{"request_id":"example-42","application":"import"}'
).append()
```

Properties are persisted in the same native transaction as the data change.
They are not table properties, catalog defaults, storage options or read options.
Use one format per write: combining the JSON option and prefixed options is
rejected, even if the JSON object is empty or the property names differ.
Malformed JSON, duplicate JSON keys, ambiguous case-insensitive prefixed names,
and non-string or null property values are rejected before committing. JSON values
also retain their case, Unicode and empty strings. Omitting both forms or passing
`{}` keeps existing metadata-free behavior; a no-op does not gain a metadata-only
commit.

For SQL, use the synchronous JVM API rather than a shared session setting:

```scala
import org.lance.spark.LanceSpark
import scala.collection.JavaConverters._

LanceSpark.executeSql(
  spark,
  "DELETE FROM lance.default.events WHERE expired = true",
  Map("request_id" -> "example-43").asJava)
```

`executeSql` copies the map before planning and binds it to that statement's write
target. Concurrent calls can use the same Spark session without sharing property
maps. It returns after executing the command and does not return a commit receipt
or query results. Supported statements are `INSERT`, `INSERT OVERWRITE`,
`CREATE/REPLACE TABLE AS SELECT`, `UPDATE`, `DELETE`, `MERGE`, and the Lance
`ADD COLUMNS` / `UPDATE COLUMNS` backfill commands, subject to the Spark version's
existing operation support. Backfill commands require the SQL extensions above.
The API uses classic Spark, not Spark Connect.

This includes staged create/replace commits. It excludes schema-only DDL,
index operations, compaction, vacuum, primary-key commands and streaming writes.
Do not configure operation metadata in table properties or catalog/session defaults.

Consumers can inspect each retained native version using `Dataset.checkoutVersion`
and `Dataset.readTransaction`, then read `Transaction.transactionProperties`.
Transaction history may be removed by cleanup, and a transaction's `readVersion`
is not its committed version. Properties provide correlation, not exactly-once
writes or retry deduplication.

!!! warning
    Properties are caller-supplied persisted data. Do not include credentials,
    tokens or sensitive payloads.

## Basic Setup

Configure Spark with the `LanceNamespaceSparkCatalog` by setting the appropriate Spark catalog implementation
and namespace-specific options:

| Parameter                                   | Type   | Required | Description                                                                                                                |
|---------------------------------------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------|
| `spark.sql.catalog.{name}`                  | String | ✓        | Set to `org.lance.spark.LanceNamespaceSparkCatalog`                                                                        |
| `spark.sql.catalog.{name}.impl`             | String | ✓        | Namespace implementation, short name like `dir`, `rest`, `hive3`, `glue` or full Java implementation class                 |
| `spark.sql.catalog.{name}.storage.*`        | -      | ✗        | Lance IO storage options. See [Lance Object Store Guide](https://lance.org/guide/object_store) for all available options.  |
| `spark.sql.catalog.{name}.index_cache_backend` | String | ✗     | Registered native index cache backend URI, for example `moka://?capacity=6442450944`. |
| `spark.sql.catalog.{name}.metadata_cache_backend` | String | ✗  | Registered native metadata cache backend URI, for example `moka://?capacity=1073741824`. |
| `spark.sql.catalog.{name}.single_level_ns`  | Boolean | ✗       | Enable single-level mode with virtual "default" namespace. Default: `false`. See [Note on Namespace Levels](#note-on-namespace-levels). |
| `spark.sql.catalog.{name}.parent`           | String | ✗        | Parent prefix for multi-level namespaces. See [Note on Namespace Levels](#note-on-namespace-levels).                             |
| `spark.sql.catalog.{name}.parent_delimiter` | String | ✗        | Delimiter for parent prefix (default: `.`). See [Note on Namespace Levels](#note-on-namespace-levels).                           |

## Read and Write Options

Connector option names are case-insensitive. Use the snake_case names below in
new applications. These historical spellings remain supported:

| Recommended name | Compatibility alias | Scope |
| --- | --- | --- |
| `push_down_filters` | `pushDownFilters` | Read |
| `push_down_function_predicates` | `pushDownFunctionPredicates` | Read |
| `top_n_push_down` | `topN_push_down` | Read |
| `full_text_query` | `fullTextQuery` | Read |
| `max_rows_per_file` | `max_row_per_file` | Write |

A per-read or per-write option overrides the corresponding catalog default,
including when their case or alias differs. Conflicting values for two spellings
of the same option within one scope are rejected. Storage option keys and values
retain their original spelling.

Set connector defaults using `spark.sql.catalog.<name>.storage.<option>`; override
them on an individual operation:

```python
spark.conf.set("spark.sql.catalog.lance.storage.push_down_filters", "false")
df = spark.read.option("push_down_filters", "true").table("lance.default.events")
df.writeTo("lance.default.copy").option("max_rows_per_file", "1000000").append()
```

| Read option | Default | Unit / accepted values |
| --- | --- | --- |
| `push_down_filters` | `true` | Boolean; push supported filters into Lance. |
| `push_down_function_predicates` | `true` | Boolean; allow supported scalar-function predicates. |
| `top_n_push_down` | `true` | Boolean; push supported ordering and limit into Lance. |
| `full_text_query` | Unset | JSON-encoded Lance full-text query. See [full-text search](operations/dql/fts.md). |
| `batch_size` | `8192` | Positive integer, rows per native batch. |
| `use_scalar_index` | `true` | Boolean. |
| `runtime_filter_max_keys` | `100000` | Positive integer, maximum runtime-filter keys. |
| `runtime_filter_max_bytes` | `4194304` | Positive integer, maximum encoded runtime-filter bytes. |
| `block_size` | Native default | Integer, read block size in bytes. |
| `index_cache_size` | Catalog session | Legacy integer, 20 MiB units; does not resize the shared catalog cache. |
| `metadata_cache_size` | Catalog session | Legacy integer, 4 MiB units; does not resize the shared catalog cache. |
| `executor_credential_refresh` | `true` | Boolean; refresh namespace credentials on executors. |
| `arrow_batch_reads` | `false` | Boolean; see [Arrow Batch Reads](#arrow-batch-reads). |
| `version`, `branch`, `tag` | Latest snapshot | Mutually exclusive references; see [Branch and Tag Read Options](#branch-and-tag-read-options). |

| Write option | Default | Unit / accepted values |
| --- | --- | --- |
| `write_mode` | `append` | `append`, `create`, `overwrite`; case-insensitive. Spark writer APIs also select the operation mode. |
| `max_rows_per_file` | Native default | Integer, rows per file. |
| `max_rows_per_group` | Native default | Integer, rows per group. |
| `max_bytes_per_file` | Native default | Long integer, bytes per file. |
| `batch_size` | `8192` | Positive integer, rows per batch. |
| `max_batch_bytes` | `268435456` | Positive long integer, bytes per batch; flushes when either batch limit is reached. |
| `use_queued_write_buffer` | `false` | Boolean. |
| `queue_depth` | `8` | Integer, queued batches. |
| `use_large_var_types` | `false` | Boolean; use Arrow large variable-width types. |
| `enable_stable_row_ids` | Inherited/native default | Boolean. |
| `file_format_version` | Inherited/native default | Format version or release selector; see [Blob v2 Writes](#blob-v2-writes). |
| `blob_pack_file_size_threshold` | Native default | Positive long integer, bytes. |

Integer options use signed 32-bit values; long integer options use signed 64-bit
values. Native Lance validates file, group, block and cache limits. Transaction
properties are operation-only and do not inherit catalog defaults; see
[Per-write Transaction Properties](#per-write-transaction-properties).

The shared catalog `Session` owns cache capacity. Configure `index_cache_backend`
and `metadata_cache_backend` on the catalog, or the corresponding environment
settings, rather than the legacy read-level cache sizes. See
[session sharing](performance.md#session-sharing) for precedence and isolation.

## Distributed Vector Search

`VECTOR_SEARCH` executes with Spark tasks by default. Set
`spark.sql.lance.search.distributed.enabled=false` to run it through the namespace server's
`queryTable` endpoint instead, which keeps the work on the driver and needs no object-store access
on executors.

`HYBRID_SEARCH` uses distributed execution only when both this switch and
`spark.sql.lance.search.fts.distributed.enabled` are enabled and its query is eligible. Its payload
policy is independent of `spark.sql.lance.search.payload.deferral.mode`; chunk-row and fetch-task
settings still apply to the final fetch. The namespace fallback keeps the `queryTable` path and does
not require driver object-store access; pass `version` explicitly when both fallback searches must
read the same snapshot. See [hybrid execution](operations/dql/hybrid-search.md#execution).

Distributed search opens the Lance dataset from executors, so each executor must have network
access to the backing object store. Storage credentials may come from the configured namespace;
the `executor_credential_refresh` catalog option controls whether executors reconstruct the
namespace client and refresh credentials when opening the dataset.

The planner creates one task for every selected vector-index segment and one flat-search task for
each unindexed fragment. `bypass_vector_index=true` uses only flat-search tasks, while
`fast_search=true` searches only indexed fragments.

A fragment-restricted native scan can only prefilter, but the connector can apply supported scalar
postfilters in Spark: select global `k + offset` candidates, filter them, then apply offset and the
final limit. This preserves postfilter semantics without refilling rows and works for batch queries
and named indexes. Filter-only columns stay internal. Postfiltered queries keep fused payload reads
under `off`/`auto`; `force` is rejected when this plan cannot provide deferred reads.

Distance bounds need a Lance Java/JNI binding that exposes them: the connector checks the binding
at planning time, forwards the bounds when it is there, and otherwise falls back to a namespace
implementing `queryTable`. Unsupported postfilter expressions fall back the same way. Batch
attribution and named-index selection cannot be carried by that API, so incompatible combinations
fail with an explanation. Fallback reasons are visible in WARN logs and `EXPLAIN`; namespace
execution ignores `query_parallelism` with a warning because it is a performance hint. Native
`prefilter=true` support is unchanged. The planner never silently changes filter order, distance
bounds, version, or offset.

Search planning is capability-driven: there is no profile or preset entry point. The connector
uses an optimized path only when it preserves query semantics; otherwise it selects a correct
fallback or fails explicitly. Parameters that represent real recall, memory, credential-lifetime,
or write-permission tradeoffs remain user-visible. `fts.profile.enabled` remains a diagnostic
switch, not a profile preset.

### Batch query chunking

| Option | Default | Description |
| --- | --- | --- |
| `spark.sql.lance.search.batch.chunk.bytes` | `67108864` | Estimated working set one native scan of a batch search may hold: the queries' keys plus the `queries x k` rows it returns. A larger batch is cut into chunks in input order, one native scan each, so executor memory stays bounded. `query_id` is unaffected by the cut. |
| `spark.sql.lance.search.batch.chunk.queries` | `0` | Hard cap on queries per native scan, whatever the byte budget allows. `0` disables the cap. |
| `spark.sql.lance.search.batch.min.queries` | `1` | Floor on queries per native scan. A budget smaller than the floor leaves the chunk over budget and logs a warning, instead of opening one scan per query. |

A batch inside the budget runs as one native scan per search unit, so the defaults change nothing
for a batch of the size a query normally has. See [batch size and
chunking](operations/dql/vector-search.md#batch-size-and-chunking) for the rule, the metrics and the
estimate's limits.

### Deferred payload fetch

| Option | Default | Description |
| --- | --- | --- |
| `spark.sql.lance.search.payload.deferral.mode` | `auto` | `auto` defers the payload to a row-id fetch when the measured cost model says it is cheaper: for single-query `VECTOR_SEARCH` when one unit's winner rows (`num_results x queries`) fall inside the k window below (or their estimated payload volume reaches the byte threshold), for both text paths (`SEARCH`, and `WHERE lance_match(...) ORDER BY _score DESC LIMIT k`) when the requested `k` is inside the k window below. A vector batch with more than one query keeps the fused plan under `auto`; `force` overrides that. `off` reads the payload inside each search task (fused) on these vector and text paths. Distributed `HYBRID_SEARCH` chooses its own narrow-versus-final-fetch policy independently of this mode. Both fall back to fused when a payload column cannot be fetched by row id, and a `SEARCH` query can override the mode for itself with `deferral => 'off' | 'auto' | 'force'`. `force` always defers and fails on such a column; a `SEARCH` query that cannot run the segment-parallel scan fails under `force` too, because only that plan publishes the snapshot the fetch needs. A `lance_match` plan whose shape cannot be deferred (a filter, several sort keys, a metadata payload column, the distributed scan off) keeps the fused plan in every mode instead of failing, because the switch is session-wide. See [VECTOR_SEARCH execution](operations/dql/vector-search.md#deferring-the-payload-read) and [full-text search](operations/dql/fts.md#deferring-the-payload-read). |
| `spark.sql.lance.search.vector.payload.deferral.auto.min.k` | `50` | Lower bound of the `k` window that a single-query `VECTOR_SEARCH`'s `auto` defers in: below it the fetch cannot amortize its own job (a second dataset open plus its tasks) against the per-unit copies it removes. Measured 2026-12-02 on 100M (143 units): `k=10` lost ~25% deferred, `k=25` already won 2x. |
| `spark.sql.lance.search.vector.payload.deferral.auto.max.k` | `1000` | Upper bound of that window. Above it the fused copies coalesce - consecutive winners land in the same fragments, so one unit reads them as a few contiguous ranges - while the fetch still pays a random read per row; the same runs showed the fused plan winning back `k=2000` on a table with only 32 units. Raise it for a table with many more segments per query. |
| `spark.sql.lance.search.payload.deferral.min.bytes` | `33554432` | Second `auto` trigger for `VECTOR_SEARCH`: defer even outside the k window when `num_results x queries x estimated row width` reaches this volume, the payload a single search task would read. It catches a few very wide rows that the row count alone would keep fused. It does not apply to the text paths (`SEARCH` and `lance_match`), whose `auto` uses the k window below. |
| `spark.sql.lance.search.fts.payload.deferral.auto.min.k` | `25` | Lower bound of the `k` window that the text paths' (`SEARCH` and `lance_match`) `auto` defers in. At smaller `k` the row-id fetch's fixed job overhead is larger than the per-segment payload copies it removes. |
| `spark.sql.lance.search.fts.payload.deferral.auto.max.k` | `200` | Upper bound of that window, for both text paths. At larger `k` the fetch's random winner reads grow with `k` and the fused copy wins. |
| `spark.sql.lance.search.payload.deferral.chunk.rows` | `1024` | Row cap per deferred payload fetch request. A ~16 MiB payload budget computed from the dataset's real Arrow schema lowers it for wide rows, so a 2560-dimensional vector payload fetches far fewer rows per request. |
| `spark.sql.lance.search.payload.deferral.fetch.tasks` | `8` | Upper bound on the Spark tasks a single-query search's deferred payload fetch - `VECTOR_SEARCH` or full text - splits into. The winners are split into contiguous rank slices, one task per ~256 winners, so the partitions concatenate back into ranking order and a small k stays on one task; the count is also bounded by the winner count. `0` keeps the single-task behaviour. A batch vector search keeps its request-sized split, because its `num_results x queries` winners partition by the request row cap instead. Each task still issues `chunk.rows`-sized requests, so this changes parallelism without raising the per-request memory bound. |
| `spark.sql.lance.search.hybrid.payload.carry.strings` | `false` | Distributed `HYBRID_SEARCH` normally fetches variable-length string and binary payload for the final winners because the schema does not prove their width. Set `true` to carry identifier-sized string/binary columns with the candidates, charging 32 nominal bytes per column inside the hybrid 64-byte carry budget. The FTS text column is never carried. |

For the same per-unit candidates, distance values, snapshot, and tie rules, the deferred shape
keeps the ranking contract identical. It only changes where the payload columns are read, and it
verifies each fetched row id rather than trusting response order.
The text paths (`SEARCH` and `lance_match`) use the same switch and the same fetch: their
candidates are the query's `k`, `_score` plays the role of `_distance`, and the fetch reads the
payload columns of the global top-k instead of `segments x k` copies. They apply only to the
segment-parallel plan; see [deferring the payload
read](operations/dql/fts.md#deferring-the-payload-read). The switch defaults to `auto`, which is
the k window for both text paths and its own k window (with the byte threshold behind it)
for `VECTOR_SEARCH`.
Executors refresh namespace credentials for the fetch the same way the search tasks do, and the
credentials themselves are kept out of the plan text.

### Dataset lease and planning cache

A distributed search opens the dataset once per task, and planning reads the fragment list and the
vector-index metadata once per query. Both are fixed by the dataset version, so both are reused.
The segment-parallel full-text scan takes the same lease, and its segments carry a preferred host
the same way vector search segments do:

| Option | Default | Description |
| --- | --- | --- |
| `spark.sql.lance.search.dataset.lease.enabled` | `true` | Reuse an opened dataset on the executor when a later task searches the same pinned version under the same credentials. `false` restores one open per task. |
| `spark.sql.lance.search.dataset.lease.max.entries` | `8` | Idle datasets one executor keeps open, least recently used evicted first. `0` behaves like the lease being off. |
| `spark.sql.lance.search.dataset.lease.max.age.ms` | `60000` | Maximum age of a reused dataset. After it, the dataset and the executor-side namespace client behind it are rebuilt, which bounds how long a client may serve before credentials are re-fetched. |
| `spark.sql.lance.search.dataset.lease.idle.timeout.ms` | `60000` | Idle time after which an unused dataset is closed. |
| `spark.sql.lance.search.fts.distributed.enabled` | `true` | Run a simple full-text match as one Spark task per FTS index segment instead of the namespace `queryTable` path. The driver computes corpus statistics once, so scores match a whole-index scan. Also gates the text side of distributed `HYBRID_SEARCH`. Ranked text queries require `ORDER BY _score DESC LIMIT k` or `_score DESC, _rowid ASC LIMIT k`, `fuzziness` unset or `0`, no pushed or residual filter, no aggregation, no branch/tag read, and an FTS index covering every fragment. Partial coverage keeps a correct namespace/local fused scan instead, with a warning; this preserves distributed-off behavior rather than repairing native partial-coverage BM25 scores. Set `false` to answer every text query on the namespace/local path. |
| `spark.sql.lance.search.fts.affinity.enabled` | `true` | Prefer the host that searched the same FTS segment before, so a later query on the same version finds that segment in the host's index cache. The preference is advisory: Spark still moves the task when the host is busy, and results are unchanged. On by default, like `spark.sql.lance.search.fts.affinity.enabled`; `false` leaves placement to the scheduler for a deployment where the locality wait costs more than the cache reuse.
| `spark.sql.lance.search.fts.grouping.enabled` | `false` | (Was `spark.sql.lance.search.fts.segment.grouping.enabled`; the old name still works and warns once.) Group the FTS index segments by the host each of them prefers and plan at most one task per executor core instead of one task per segment: the driver splits a host's segments into `min(spark.executor.cores, segments on that host)` balanced chunks, and each task searches its chunk in one native scan. The index runs in one scheduling wave instead of one per free slot, all of a host's cores stay busy, and each task reads the segments its own host already has cached. Requires `spark.sql.lance.search.fts.affinity.enabled` and at least one visible executor host; otherwise the segment-per-task plan stays. `spark.executor.cores` is read on the driver and falls back to `4`; off by default, since the best chunking depends on the deployment. |
| `spark.sql.lance.search.fts.profile.enabled` | `false` | Profile the distributed full-text scan: the driver logs one `FTS_PLAN_METRICS` line (plan/open/segment/statistics time, where the statistics came from, the planned partition count, whether grouping was on and its per-host slot budget), each segment task logs one `FTS_TASK_METRICS` line (open milliseconds, scan milliseconds, returned rows, native index cache hits/misses, partition and the segment uuids it searched, comma separated when grouping) and the scan adds those timings and cache counters to its task metrics. `false` keeps the two segment counters and adds no timing or logging. |
| `spark.sql.lance.search.fts.stats.sidecar.enabled` | `true` | Control the connector-side full-text statistics caches under `<dataset-root>/_lance_spark/`: the per-query `fts_stats/` cache and the fallback `fts_vocabulary/` export. `false` keeps planning in memory and never writes those connector-side files; it does not remove the build-time `corpus_stats.tdf` that Lance writes inside `_indices/`. |
| `spark.sql.lance.search.fts.stats.vocabulary.enabled` | `true` | Answer distributed full-text queries from the index build-time `corpus_stats.tdf` first, falling back to a one-time driver export under `<dataset-root>/_lance_spark/fts_vocabulary/` for older indexes without a valid table. `false` disables this vocabulary path and uses the older per-query statistics cache or native computation. |
| `spark.sql.lance.search.vector.affinity.enabled` | `true` | (Was `spark.sql.lance.search.segment.affinity.enabled`; the old name still works and warns once.) Prefer the same executor host for the same index segment, so a later query on the same version finds the segment in that host's index cache. The preference is advisory: Spark still moves the task when the host is busy, and results are unchanged. `false` leaves placement to the scheduler. |
| `spark.sql.lance.search.vector.grouping.enabled` | `false` | (Was `spark.sql.lance.search.segment.grouping.enabled`; the old name still works and warns once.) Group the vector index segments by the host each of them prefers and plan at most one task per executor core instead of one task per segment: the driver splits a host's segments into `min(spark.executor.cores, segments on that host)` contiguous chunks balanced by the bytes each segment reports (unknown sizes count as one unit), and each task searches its chunk through one native scan (several segment uuids per scan). Affinity alone is advisory, so a host with more segments than cores runs part of its index cold on another executor; grouping plans exactly one task per slot, so every task starts on the host whose cache should hold its segments and the index runs in one scheduling wave. Applies to single-query `VECTOR_SEARCH` only; a batch search keeps the segment-per-task shape because it already shares one scan across its queries. Turning grouping on also turns the placement on (it implies `spark.sql.lance.search.vector.affinity.enabled`), but it still needs at least one visible executor host; without one the segment-per-task plan stays. `spark.executor.cores` is read on the driver and falls back to `4`. |
| `spark.sql.lance.search.metadata.cache.enabled` | deprecated | Compatibility alias: `false` is equivalent to `entries=0` and still wins over `entries`, with one WARN. Use `entries` instead. |
| `spark.sql.lance.search.metadata.cache.entries` | `8` | Versions whose planning metadata (fragments, selected index, its segments, column and metric) is kept on the driver, least recently used evicted first. `0` disables the cache. |

The lease key is the catalog, the namespace identity, the table (or dataset URI), the pinned
version, a digest of the storage options, and the open variant (block and cache sizes). A dataset is
only leased when the read options pin a concrete version, which the distribution planner always
does: "latest" or a moving tag would turn a reuse into a query that silently reads an older
snapshot. Rotated credentials are a different key, so a reuse never crosses a credential change; the
maximum age bounds the namespace client even when the credentials are byte-identical.

The planning cache is keyed the same way plus the knobs that select an index, column or metric
(`index`, `vector_column`, `distance_type`, `fast_search`, `bypass_vector_index`). It is only used
for a version that has already been planned, and a discovery that fell back to flat search because
the index listing failed is never cached. The driver still opens the dataset per query when the
query asks for "latest", because that open is how the version is resolved; a pinned `version => N`
query re-plans from the cache without re-reading anything.

#### When there is no benefit

The lease saves nothing when every task already runs on its own executor JVM (one task per
executor), when each task's search dominates its open cost, or when the credentials change on every
query. It also does not help a read whose options carry no pinned version, because only a pinned
reference is leased: "latest" or a moving tag would let a reuse answer from an older snapshot. The
distributed search always pins, and the deferred payload fetch now carries the same pin, so both can
reuse a leased dataset. The planning cache helps repeated queries against one version and does
nothing for a table that commits between queries, since each version is planned once. Turning both
off changes performance only: results, recall, the ranking contract and the pin semantics are
identical.

## Cache Backends

Each Spark catalog owns an isolated Lance `Session`. Select registered native cache backends for
the index and metadata cache independently by setting backend URIs:

```python
spark = SparkSession.builder \
    .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
    .config("spark.sql.catalog.lance.impl", "dir") \
    .config("spark.sql.catalog.lance.root", "/path/to/lance/database") \
    .config(
        "spark.sql.catalog.lance.index_cache_backend",
        "moka://?capacity=6442450944",
    ) \
    .config(
        "spark.sql.catalog.lance.metadata_cache_backend",
        "moka://?capacity=1073741824",
    ) \
    .getOrCreate()
```

`moka` is registered by Lance Core. Other backend kinds must already be registered by the native
Lance runtime packaged with the application. These options select a registered backend; they do
not register a Java cache implementation.

The connector serializes the backend URIs with its read and write options, so driver and executor
JVMs create equivalent process-local sessions. A catalog's session is fixed when that catalog is
first used. To switch backends in one Spark application, configure a second catalog:

```python
spark = SparkSession.builder \
    .config("spark.sql.catalog.memory_lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
    .config("spark.sql.catalog.memory_lance.impl", "dir") \
    .config("spark.sql.catalog.memory_lance.root", "/path/to/lance/database") \
    .config(
        "spark.sql.catalog.memory_lance.index_cache_backend",
        "moka://?capacity=6442450944",
    ) \
    .config("spark.sql.catalog.other_lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
    .config("spark.sql.catalog.other_lance.impl", "dir") \
    .config("spark.sql.catalog.other_lance.root", "/path/to/lance/database") \
    .config(
        "spark.sql.catalog.other_lance.index_cache_backend",
        "other://?option=value",
    ) \
    .getOrCreate()
```

For structured Java SDK configuration, build a `Session` with `CacheBackendConfig` and register it
before the catalog is first used:

```java
import org.lance.CacheBackendConfig;
import org.lance.Session;
import org.lance.spark.LanceRuntime;

Session session = Session.builder()
    .indexCacheBackend(
        CacheBackendConfig.builder("moka")
            .option("capacity", "6442450944")
            .build())
    .metadataCacheBackend(
        CacheBackendConfig.builder("moka")
            .option("capacity", "1073741824")
            .build())
    .build();
LanceRuntime.registerSession("lance", session);
```

Registration transfers session ownership to `LanceRuntime`; do not close it directly. In cluster
mode, programmatic registration must run in every JVM that accesses Lance. Catalog URI options are
recommended when the same configuration should be distributed automatically.

The corresponding environment fallbacks are `LANCE_INDEX_CACHE_BACKEND` and
`LANCE_METADATA_CACHE_BACKEND`. Per-catalog URIs take precedence over environment backend URIs.
Backend URIs take precedence over the legacy `LANCE_INDEX_CACHE_SIZE` and
`LANCE_METADATA_CACHE_SIZE` settings for the same cache tier.

## OpenTelemetry Metrics

Lance Spark can bridge Lance's native Java metrics into the JVM OpenTelemetry
pipeline. Enable it with:

```shell
--conf spark.lance.otel.enabled=true
```

You can also set the JVM system property
`-Dspark.lance.otel.enabled=true`, or set
`LANCE_SPARK_OTEL_ENABLED=true` in each JVM environment. When multiple sources
are set, Spark configuration takes precedence over the JVM system property,
which takes precedence over the environment variable. Values must be `true` or
`false` (case-insensitive); invalid values disable the bridge and produce a
warning.

The bridge uses the OpenTelemetry `GlobalOpenTelemetry` meter provider, so
configure your exporter, resource, and reader with the standard OpenTelemetry
Java SDK settings. Spark driver and executor JVMs are independent processes;
set the Spark conf or environment variable for every process that should emit
Lance metrics.

## Example Namespace Implementations

### Directory Namespace

=== "Scala"
    ```scala
    import org.apache.spark.sql.SparkSession

    val spark = SparkSession.builder()
        .appName("lance-dir-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "dir")
        .config("spark.sql.catalog.lance.root", "/path/to/lance/database")
        .getOrCreate()
    ```

=== "Java"
    ```java
    import org.apache.spark.sql.SparkSession;

    SparkSession spark = SparkSession.builder()
        .appName("lance-dir-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "dir")
        .config("spark.sql.catalog.lance.root", "/path/to/lance/database")
        .getOrCreate();
    ```

=== "Spark Shell"
    ```shell
    spark-shell \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
      --conf spark.sql.catalog.lance.impl=dir \
      --conf spark.sql.catalog.lance.root=/path/to/lance/database
    ```

=== "Spark Submit"
    ```shell
    spark-submit \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
      --conf spark.sql.catalog.lance.impl=dir \
      --conf spark.sql.catalog.lance.root=/path/to/lance/database \
      your-application.jar
    ```

#### Directory Configuration Parameters

| Parameter                       | Required | Description                                        |
|---------------------------------|----------|----------------------------------------------------|
| `spark.sql.catalog.{name}.root` | ✗        | Storage root location (default: current directory) |

Example settings:

=== "Local Storage"
    ```python
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("lance-dir-local-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "/path/to/lance/database") \
        .getOrCreate()
    ```

=== "S3"
    ```python
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("lance-dir-minio-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "s3://bucket-name/lance-data") \
        .config("spark.sql.catalog.lance.storage.access_key_id", "abc") \
        .config("spark.sql.catalog.lance.storage.secret_access_key", "def")
        .config("spark.sql.catalog.lance.storage.session_token", "ghi") \
        .getOrCreate()
    ```

=== "MinIO"
    ```python
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("lance-dir-minio-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "s3://bucket-name/lance-data") \
        .config("spark.sql.catalog.lance.storage.endpoint", "http://minio:9000") \
        .config("spark.sql.catalog.lance.storage.aws_allow_http", "true") \
        .config("spark.sql.catalog.lance.storage.access_key_id", "admin") \
        .config("spark.sql.catalog.lance.storage.secret_access_key", "password") \
        .getOrCreate()
    ```

### REST Namespace

Here we use LanceDB Cloud as an example of the REST namespace:

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-rest-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "rest") \
        .config("spark.sql.catalog.lance.headers.x-api-key", "your-api-key") \
        .config("spark.sql.catalog.lance.headers.x-lancedb-database", "your-database") \
        .config("spark.sql.catalog.lance.uri", "https://your-database.us-east-1.api.lancedb.com") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-rest-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "rest")
        .config("spark.sql.catalog.lance.headers.x-api-key", "your-api-key")
        .config("spark.sql.catalog.lance.headers.x-lancedb-database", "your-database")
        .config("spark.sql.catalog.lance.uri", "https://your-database.us-east-1.api.lancedb.com")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-rest-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "rest")
        .config("spark.sql.catalog.lance.headers.x-api-key", "your-api-key")
        .config("spark.sql.catalog.lance.headers.x-lancedb-database", "your-database")
        .config("spark.sql.catalog.lance.uri", "https://your-database.us-east-1.api.lancedb.com")
        .getOrCreate();
    ```

=== "Spark Shell"
    ```shell
    spark-shell \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
      --conf spark.sql.catalog.lance.impl=rest \
      --conf spark.sql.catalog.lance.headers.x-api-key=your-api-key \
      --conf spark.sql.catalog.lance.headers.x-lancedb-database=your-database \
      --conf spark.sql.catalog.lance.uri=https://your-database.us-east-1.api.lancedb.com
    ```

=== "Spark Submit"
    ```shell
    spark-submit \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
      --conf spark.sql.catalog.lance.impl=rest \
      --conf spark.sql.catalog.lance.headers.x-api-key=your-api-key \
      --conf spark.sql.catalog.lance.headers.x-lancedb-database=your-database \
      --conf spark.sql.catalog.lance.uri=https://your-database.us-east-1.api.lancedb.com \
      your-application.jar
    ```

#### REST Configuration Parameters

| Parameter                            | Required | Description                                                 |
|--------------------------------------|----------|-------------------------------------------------------------|
| `spark.sql.catalog.{name}.uri`       | ✓        | REST API endpoint URL (e.g., `https://api.lancedb.com`)     |
| `spark.sql.catalog.{name}.headers.*` | ✗        | HTTP headers for authentication (e.g., `headers.x-api-key`) |

### AWS Glue Namespace

AWS Glue is Amazon's managed metastore service that provides a centralized catalog for your data assets.

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-glue-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "glue") \
        .config("spark.sql.catalog.lance.region", "us-east-1") \
        .config("spark.sql.catalog.lance.catalog_id", "123456789012") \
        .config("spark.sql.catalog.lance.access_key_id", "your-access-key") \
        .config("spark.sql.catalog.lance.secret_access_key", "your-secret-key") \
        .config("spark.sql.catalog.lance.root", "s3://your-bucket/lance") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-glue-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "glue")
        .config("spark.sql.catalog.lance.region", "us-east-1")
        .config("spark.sql.catalog.lance.catalog_id", "123456789012")
        .config("spark.sql.catalog.lance.access_key_id", "your-access-key")
        .config("spark.sql.catalog.lance.secret_access_key", "your-secret-key")
        .config("spark.sql.catalog.lance.root", "s3://your-bucket/lance")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-glue-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "glue")
        .config("spark.sql.catalog.lance.region", "us-east-1")
        .config("spark.sql.catalog.lance.catalog_id", "123456789012")
        .config("spark.sql.catalog.lance.access_key_id", "your-access-key")
        .config("spark.sql.catalog.lance.secret_access_key", "your-secret-key")
        .config("spark.sql.catalog.lance.root", "s3://your-bucket/lance")
        .getOrCreate();
    ```

#### Additional Dependencies

Using the Glue namespace requires additional dependencies beyond the main Lance Spark bundle:
- `lance-namespace-glue`: Lance Glue namespace implementation
- AWS Glue related dependencies: The easiest way is to use `software.amazon.awssdk:bundle` which includes all necessary AWS SDK components, though you can specify individual dependencies if preferred

Example with Spark Shell:
```shell
spark-shell \
  --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0,org.lance:lance-namespace-glue:0.4.2,software.amazon.awssdk:bundle:2.20.0 \
  --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
  --conf spark.sql.catalog.lance.impl=glue \
  --conf spark.sql.catalog.lance.root=s3://your-bucket/lance
```

#### Glue Configuration Parameters

| Parameter                                    | Required | Description                                                                                                     |
|----------------------------------------------|----------|-----------------------------------------------------------------------------------------------------------------|
| `spark.sql.catalog.{name}.region`            | ✗        | AWS region for Glue operations (e.g., `us-east-1`). If not specified, derives from the default AWS region chain |
| `spark.sql.catalog.{name}.catalog_id`        | ✗        | Glue catalog ID, defaults to the AWS account ID of the caller                                                   |
| `spark.sql.catalog.{name}.endpoint`          | ✗        | Custom Glue service endpoint for connecting to compatible metastores                                            |
| `spark.sql.catalog.{name}.access_key_id`     | ✗        | AWS access key ID for static credentials                                                                        |
| `spark.sql.catalog.{name}.secret_access_key` | ✗        | AWS secret access key for static credentials                                                                    |
| `spark.sql.catalog.{name}.session_token`     | ✗        | AWS session token for temporary credentials                                                                     |
| `spark.sql.catalog.{name}.root`              | ✗        | Storage root location (e.g., `s3://bucket/path`), defaults to current directory                                 |

### Apache Hive Namespace

Lance supports both Hive 2.x and Hive 3.x metastores for metadata management.

!!! warning "`hdfs://` roots need an HDFS-enabled build"
    The published bundles do not carry the HDFS provider, so a catalog whose `root` is
    `hdfs://…` fails at creation with `the Lance native library on this Spark classpath has no HDFS
    provider`. That is a property of the artifact, not of the configuration: use a bundle built with
    the `hdfs` feature, or put the root on an object store. See
    [Storage Backends](install.md#storage-backends).

#### Hive 3.x Namespace

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-hive3-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "hive3") \
        .config("spark.sql.catalog.lance.parent", "hive") \
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083") \
        .config("spark.sql.catalog.lance.client.pool-size", "5") \
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-hive3-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "hive3")
        .config("spark.sql.catalog.lance.parent", "hive")
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083")
        .config("spark.sql.catalog.lance.client.pool-size", "5")
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-hive3-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "hive3")
        .config("spark.sql.catalog.lance.parent", "hive")
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083")
        .config("spark.sql.catalog.lance.client.pool-size", "5")
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
        .getOrCreate();
    ```

#### Hive 2.x Namespace

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-hive2-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "hive2") \
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083") \
        .config("spark.sql.catalog.lance.client.pool-size", "3") \
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-hive2-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "hive2")
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083")
        .config("spark.sql.catalog.lance.client.pool-size", "3")
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-hive2-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "hive2")
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083")
        .config("spark.sql.catalog.lance.client.pool-size", "3")
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
        .getOrCreate();
    ```

#### Additional Dependencies

Using Hive namespaces requires additional JARs beyond the main Lance Spark bundle:
- For Hive 2.x: `lance-namespace-hive2`
- For Hive 3.x: `lance-namespace-hive3`

Example with Spark Shell for Hive 3.x:
```shell
spark-shell \
  --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0,org.lance:lance-namespace-hive3:0.4.2 \
  --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
  --conf spark.sql.catalog.lance.impl=hive3 \
  --conf spark.sql.catalog.lance.hadoop.hive.metastore.uris=thrift://metastore:9083 \
  --conf spark.sql.catalog.lance.root=hdfs://namenode:8020/lance
```

#### Hive Configuration Parameters

| Parameter                                   | Required | Description                                                                             |
|---------------------------------------------|----------|-----------------------------------------------------------------------------------------|
| `spark.sql.catalog.{name}.hadoop.*`         | ✗        | Additional Hadoop configuration options, will override the default Hadoop configuration |
| `spark.sql.catalog.{name}.client.pool-size` | ✗        | Connection pool size for metastore clients (default: 3)                                 |
| `spark.sql.catalog.{name}.root`             | ✗        | Storage root location for Lance tables (default: current directory)                     |

## Note on Namespace Levels

Spark provides at least a 3 level hierarchy of **catalog → multi-level namespace → table**.
Most users treat Spark as a 3 level hierarchy with 1 level namespace.

### For Namespaces with Less Than 3 Levels

Some namespace implementations have a flat 2-level hierarchy of **root namespace → table**. The `LanceNamespaceSparkCatalog` provides a configuration `single_level_ns` to enable single-level mode with a virtual "default" namespace.

**DirectoryNamespace**: By default, uses multi-level namespace mode with manifest-based storage. Tables are stored with hash-prefixed paths for better scalability.

=== "Multi-level namespace (default, recommended)"
    ```python
    # Default: multi-level namespace mode with manifest-based storage
    spark = SparkSession.builder \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "s3://bucket/lance") \
        .getOrCreate()

    # Create namespaces explicitly, then create tables
    spark.sql("CREATE NAMESPACE lance.mydb")
    spark.sql("CREATE TABLE lance.mydb.users (id INT, name STRING)")
    ```

=== "Single-level with virtual namespace"
    ```python
    # Enable single-level mode for backward compatibility
    spark = SparkSession.builder \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.single_level_ns", "true") \
        .getOrCreate()

    # Use the virtual "default" namespace (no CREATE NAMESPACE needed)
    spark.sql("CREATE TABLE lance.default.users (id INT, name STRING)")
    ```

**RestNamespace**: If `ListNamespaces` returns an error, `single_level_ns=true` is automatically enabled.

### For Namespaces with More Than 3 Levels

Some namespace implementations like Hive3 support more than 3 levels of hierarchy.
For example, Hive3 has a 4 level hierarchy: **root metastore → catalog → database → table**.

To handle this, the `LanceNamespaceSparkCatalog` provides `parent` and `parent_delimiter` configurations which
allow you to specify a parent prefix that gets prepended to all namespace operations.

For example, with Hive3:

- Setting `parent=hive` (using default `parent_delimiter=.`)
- When Spark requests namespace `["database1"]`, it gets transformed to `["hive.database1"]` for the API call
- This allows the 4-level Hive3 structure to work within Spark's 3-level model

The parent configuration effectively "anchors" your Spark catalog at a specific level within the deeper namespace
hierarchy, making the extra levels transparent to Spark users while maintaining compatibility with the underlying
namespace implementation.

## Branch and Tag Read Options

Set `branch` to read the current head of a named branch, or `tag` to read a tagged
snapshot. Specify only one of `branch`, `tag`, or `version`. Branch and tag options
are read-only.

```python
df = spark.read \
    .format("lance") \
    .option("branch", "audit") \
    .load("/path/to/dataset.lance")
```

```python
df = spark.read \
    .format("lance") \
    .option("tag", "release_candidate") \
    .load("/path/to/dataset.lance")

tagged = spark.read.option("tag", "release_candidate").table("lance.db.users")
```

Spark analyzes the current table schema before applying the `version` or `tag` read option.
Select columns compatible with the snapshot; missing columns or incompatible types,
including nested fields, fail during planning. Use SQL `VERSION AS OF 'release_candidate'`
to analyze the query against the historical schema instead.

## Arrow Batch Reads

Set `arrow_batch_reads` to `true` to expose supported scans as Spark `ArrowColumnVector`
batches, so an engine that processes Arrow data, such as Apache Gluten, can take them as Arrow.
This is disabled by default.

```python
df = spark.read \
    .format("lance") \
    .option("arrow_batch_reads", "true") \
    .load("/path/to/dataset.lance")
```

If any selected column is unsupported, the whole scan uses the regular reader. This includes
blob columns and columns holding a blob in a struct or list, JSON columns, `_score`, and Arrow
types Spark cannot read directly, such as unsigned integers or nanosecond timestamps.
`LanceScan.arrowBatchSchema()` reports whether a scan supports Arrow batches;
`LanceScan.withArrowBatches()` turns them on for a planned scan and throws if it does not.

`FixedSizeList` (vector) columns become Arrow `List`s, and `_rowid`, `_rowaddr`, and the row
version columns are exposed as signed 64-bit integers.

Native vectors may be reused on `next()`, while converted vectors are released. Consumers must
copy or transfer data they need to keep before advancing.

## Memory Configuration

Lance Spark uses Arrow for data transfer between native code and Spark, and maintains caches for improved performance.

### Arrow Allocator

Set via environment variable `LANCE_ALLOCATOR_SIZE` (default: unlimited).

Controls the maximum memory allocation for Arrow buffers used in data transfer between Lance native code and Spark.
[Arrow batch reads](#arrow-batch-reads) allocate their buffers from a child of Spark's root allocator instead, so
that a consumer under that root can take them without copying. `LANCE_ALLOCATOR_SIZE` caps that allocator too, as a
separate budget.

| Environment Variable   | Default          | Description                              |
|------------------------|------------------|------------------------------------------|
| `LANCE_ALLOCATOR_SIZE` | `Long.MAX_VALUE` | Arrow allocator size in bytes (global).  |

```bash
export LANCE_ALLOCATOR_SIZE=4294967296  # 4GB
```

### Caching

Lance Spark maintains index and metadata caches to minimize redundant I/O. Cache sizes are configured via environment variables:

| Environment Variable       | Default | Description                      |
|----------------------------|---------|----------------------------------|
| `LANCE_INDEX_CACHE_SIZE`   | 6GB     | Index cache size in bytes.       |
| `LANCE_METADATA_CACHE_SIZE`| 1GB     | Metadata cache size in bytes.    |

For details on how caching works and tuning recommendations, see [Performance Tuning - Caching](performance.md#caching).

## Blob v2 Reads

Lance exposes blob v2 columns as `struct<kind:short, position:long, size:long, blob_id:long, blob_uri:string>`. Descriptor queries do not fetch bytes.

```sql
SELECT id, payload.size, payload.kind FROM lance.ns.tbl;
```

A column is blob v2 when the Arrow field has `ARROW:extension:name = lance.blob.v2`.

SQL filter pushdown is disabled on blob v2 tables; zonemap fragment pruning still runs. See [Blob v2 Writes](#blob-v2-writes) for copying blobs between tables.

## Blob v2 Writes

To write blob v2 columns, set `file_format_version` to `2.2` or higher and
`<column>.lance.encoding = blob` in `TBLPROPERTIES`.

Spark accepts `BINARY` on write. The connector maps that to the Arrow blob write struct at encode time. On read the same columns come back as descriptor structs ([Blob v2 Reads](#blob-v2-reads)).

Copy blobs between Lance tables with a direct column select in `INSERT ... SELECT` or CTAS. See [INSERT INTO](operations/dml/insert-into.md#copying-blob-v2-columns) and [CREATE TABLE](operations/ddl/create-table.md#blob-v2-columns).

```sql
CREATE TABLE lance.mydb.users (
    id INT NOT NULL,
    content BINARY
) USING lance
TBLPROPERTIES (
    'content.lance.encoding' = 'blob',
    'file_format_version' = '2.2'
);
```

With `file_format_version = '2.2'` or higher, blob columns are written using blob v2
encoding and `ARROW:extension:name = lance.blob.v2 metadata`. The `stable` and `next`
release selectors resolve to `2.2` or newer, so they select blob v2 as well.

When neither the table nor the catalog sets `file_format_version`, the table follows
Lance's default version, which is `2.2`, so its blob columns are blob v2. A catalog-level
`file_format_version` is applied first, so a catalog pinned to `2.0`, `2.1` or `legacy`
still produces v1 blob columns.

Creating a table from a schema read back from an existing v1 blob table is the exception:
that schema already carries `lance-encoding:blob = true`, which Lance writes as blob v2
from `2.2` on, so the new table is created at `2.1` and its blob columns stay v1. Pinning a version
of `2.2` or newer for such a schema is rejected — rebuild the column as blob v2 instead.
A schema that mixes v1 and v2 blob columns is rejected as well, because no single file
format version can store both.

With an older version, such as `2.0`, `2.1` or `legacy`, blob columns use the legacy v1
encoding with `lance-encoding:blob = true` metadata. Pin one of those versions to keep a
blob column on v1 and read it back as `BINARY` instead of a descriptor struct.

Blob v2 writes must go through the catalog path. Use SQL DDL with `TBLPROPERTIES`, as
shown above, or use the `DataFrameWriterV2` API:

```python
df.writeTo("lance.ns.users") \
    .tableProperty("content.lance.encoding", "blob") \
    .tableProperty("file_format_version", "2.2") \
    .create()
```

Setting only `file_format_version` does not enable blob encoding. Without
`<column>.lance.encoding = blob`, the column is written as plain `BINARY`.
