# VECTOR_SEARCH

Run vector similarity search from Spark SQL using Lance namespace execution.

!!! warning "Spark Extension Required"
    `VECTOR_SEARCH` requires the Lance Spark SQL extension to be enabled. See [Spark SQL Extensions](../../config.md#spark-sql-extensions) for configuration details.

!!! note "Namespace Tables Required"
    `VECTOR_SEARCH` resolves the `table` argument through a Spark catalog and executes through the Lance namespace `queryTable` API. Use a Lance namespace catalog table such as `lance.default.items`, not a raw Lance dataset path.

!!! note "Named Arguments"
    Named arguments require Spark 3.5 or later. On Spark 3.4, use the positional form.

!!! note "Replacing `nearest` Read Option"
    The previous DataFrame `nearest` read option has been removed. Use `VECTOR_SEARCH` for vector similarity search so execution goes through the Lance namespace API.

## Basic Usage

`VECTOR_SEARCH` returns the selected table columns plus `_distance`.

=== "SQL"
    ```sql
    SELECT id, title, _distance
    FROM VECTOR_SEARCH(
        table => 'lance.default.items',
        query_vector => array(0.12, 0.34, 0.56, 0.78),
        vector_column => 'embedding',
        num_results => 10,
        distance_type => 'l2',
        columns => array('id', 'title')
    )
    ORDER BY _distance;
    ```

## Column projection

`VECTOR_SEARCH` propagates the columns required by the outer Spark query to the Lance search scan. For example, the following query asks the native scan for `id` and the generated distance only; it does not need to materialize unrelated table columns:

```sql
SELECT id, _distance
FROM VECTOR_SEARCH(
    table => 'lance.default.items',
    query_vector => array(0.12, 0.34, 0.56, 0.78),
    num_results => 10
)
ORDER BY _distance;
```

`SELECT *` keeps the full table projection. A narrower outer projection is pushed into the native search: the scan reads only the payload columns the query uses, plus the fields ranking depends on (`_distance`, and the distributed tie-breaking `_rowid`). An explicit `columns => array(...)` decides the visible output schema and is the authoritative way to say which columns the result exposes, but it is not a request to materialize each of them in the native scan - a projected column is read only when the outer query needs it. A projection made only of metadata fields may conservatively keep the original native projection to preserve Lance's empty-column semantics. Nested struct reads keep the full struct layout internally so Arrow child-field positions stay aligned.

## Positional Form

Use positional arguments for simple calls and Spark 3.4 compatibility.

=== "SQL"
    ```sql
    SELECT *
    FROM VECTOR_SEARCH('lance.default.items', array(0.12, 0.34, 0.56), 5);
    ```

## Arguments

| Argument | Type | Required | Description |
|----------|------|----------|-------------|
| `table` | String | Yes | Catalog table name to search. |
| `query_vector` | Array numeric literal | One of three | Query vector for a single-query search. |
| `queries` | Array string literal | One of three | Batch search: one comma-separated vector per element, for example `array('0.1,0.2', '0.3,0.4')`. |
| `query_table` | String | One of three | Batch search: a table holding one query vector per row. |
| `query_id_column` | String | No | Column of `query_table` to order the queries by, so `query_id` in the result is stable across runs. |
| `query_vector_column` | String | No | Vector column of `query_table`. Defaults to `vector`. |
| `vector_column` | String | No | Vector column name, or a path such as `payload.vec` for a nested column. Lance defaults to `vector` when omitted. |
| `num_results`, `limit`, or `k` | Integer | No | Number of results. Defaults to `10`. |
| `distance_type` | String | No | Distance metric: `l2` (`euclidean`), `cosine`, `dot` (`ip`, `inner_product`), or `hamming`. Aliases are normalized to the canonical name. |
| `columns` | Array string literal | No | Output table columns. `_distance` is always included. Use `array('*')` or omit this argument for all table columns. |
| `filter` | String | No | SQL filter expression evaluated by Lance. |
| `offset` | Integer | No | Number of results to skip. Lance Spark requests `num_results + offset` rows from Lance before applying the offset. Not supported with a batch search. |
| `version` | Long | No | Positive Lance table version to search. |
| `nprobes`, `ef` | Integer | No | Vector index search tuning parameters. Raise `nprobes` to probe more IVF partitions, which is what recovers recall lost to an approximate search. |
| `index` or `index_name` | String | No | Name of the vector index to search. Required when metric-based implicit selection remains ambiguous. Distributed execution only; the namespace path rejects it and explains how to enable distributed search. |
| `refine_factor` | Integer | No | Over-fetch `num_results * refine_factor` candidates from the index, then re-score them against the original vectors and keep the best `num_results`. Improves accuracy for quantized indexes such as IVF_PQ, at the cost of reading the vectors back. |
| `query_parallelism` | Integer | No | Partitions searched in parallel inside one query. `-1` uses the CPU pool size, `0` keeps the automatic policy (a single worker for IVF indexes), and a positive value caps the parallelism. The namespace `queryTable` request cannot carry this hint, so namespace execution ignores it with a warning. |
| `lower_bound`, `upper_bound` | Float | No | Distance bounds. |
| `bypass_vector_index`, `fast_search`, `prefilter`, `with_row_id` | Boolean | No | Lance query options. `with_row_id` adds `_rowid` to the output. `bypass_vector_index` and `fast_search` cannot both be true. |

Named argument names are case-insensitive. Unknown names, repeated names, and multiple
aliases for the same argument (for example, `k => 5, limit => 10`) fail during planning.
Use either named arguments or positional arguments in one call.

Integer arguments accept only exact, finite integer values within their declared range;
fractional values and overflow fail during planning with the argument name. `k` (including
`limit` and `num_results`) and `version` must be positive.
`offset` must be nonnegative, and `k + offset` must fit in a signed 32-bit integer.
`nprobes`, `ef`, and `refine_factor` must be positive.
`query_parallelism` accepts `-1`, `0`, or a positive integer.

## Output

The result includes the requested table columns and a nullable `_distance` float column. If `with_row_id => true`, or if `_rowid` is listed in `columns`, the result also includes Lance row ids.

A batch search returns `k` rows per query and puts a non-null `query_id` integer first. The id is
the query's position in the batch, zero-based: with `query_table` and `query_id_column` it follows
that column's order, otherwise the order the queries were given in.

`query_id` is exactly that position and nothing else, which makes it a contract rather than a
convenience:

- A business id is payload only. Duplicate ids, `NULL` ids, ids out of insertion order, and an
  ordering column that is not unique all leave the numbering `0..n-1` untouched; a unique ordering
  column is what makes the *mapping* between an id and a position stable across runs, and without
  one the order among rows that tie on the ordering value is unspecified.
- Rows of `query_table` whose vector is `NULL` are skipped, and skipping does not leave holes: the
  numbering stays contiguous over the rows that were kept.
- Chunking (below) never renumbers. Whatever number of native scans answers the batch, query `i` is
  still query `i`, and a chunked batch returns the same rows as an unchunked one.

## Batch search

One search can answer many queries. Name them inline, or point at a table that holds one vector per
row:

=== "Inline queries"
    ```sql
    SELECT query_id, id, _distance
    FROM VECTOR_SEARCH(
        table => 'lance.default.items',
        queries => array('0.12,0.34,0.56,0.78', '0.9,0.1,0.0,0.0'),
        vector_column => 'embedding',
        num_results => 10
    )
    ORDER BY query_id, _distance;
    ```

=== "Query table"
    ```sql
    SELECT query_id, id, _distance
    FROM VECTOR_SEARCH(
        table => 'lance.default.items',
        query_table => 'lance.default.item_queries',
        query_id_column => 'query_id',
        query_vector_column => 'embedding',
        vector_column => 'embedding',
        num_results => 10
    )
    ORDER BY query_id, _distance;
    ```

Why it is faster than a loop: each task opens its index segment once and answers every query in
that same scan, instead of paying the open-and-load cost per query. `num_results` is per query, so
`n` queries return at most `n * num_results` rows; the merge ranks rows inside their query, so one
query's results cannot crowd out another's.

A batch search runs on the distributed path, which is the default; an explicit
`spark.sql.lance.search.distributed.enabled=false` is rejected, because the namespace `queryTable`
response carries no per-query attribution: the namespace path refuses a batch rather than return
rows that cannot be assigned to a query. `offset` and a batch are mutually exclusive.

### Batch size and chunking

One native scan answers a whole chunk of queries, and how many queries a chunk holds is decided from
a byte budget:

| Option | Default | Description |
| --- | --- | --- |
| `spark.sql.lance.search.batch.chunk.bytes` | `67108864` | Estimated working set one native scan may hold: the queries' keys plus the `queries x k` rows it returns. Lower it to bound executor memory, raise it to open fewer scans. |
| `spark.sql.lance.search.batch.chunk.queries` | `0` | Hard cap on queries per native scan, whatever the budget allows. `0` disables the cap. |
| `spark.sql.lance.search.batch.min.queries` | `1` | Floor on queries per native scan. If the budget admits fewer, the floor wins and a warning reports that the chunk is over budget; the alternative would be one scan per query, whose index lookup usually costs more than the memory it saves. |

A batch whose estimated working set fits the budget runs as one native scan per search unit, which
is what the defaults do for the sizes a batch normally has: 100 queries of a 1536-dimensional table
at `k = 100` is about 14 MiB, well under 64 MiB. A larger batch is cut into chunks of
`floor(budget / (dimension x 4 + k x estimated row width))` queries, in input order.

Chunking changes no answer: each task opens the dataset once and runs one scan per chunk, the
per-scan `query_index` is shifted back to the batch position, and the global ranking is the same
merge either way. What it bounds is the memory in flight - at most
`units x chunkQueries x k` rows instead of `units x queries x k`. It does not bound the query
matrix, which every task carries in full, and it is applied inside a task rather than by adding
tasks: more tasks would open the dataset and its index once per chunk and would run concurrently,
so the peak would not drop.

The division is visible where the other executions details are:

- `EXPLAIN` shows it on the scan node, for example
  `LanceDistributedSearchScan [scanId=..., queries=100, chunkQueries=25, chunks=4, ...]`.
- The driver logs one planning line per batch search with `chunks`, `queriesPerNativeScan`,
  `estimatedBytesPerNativeScan` and `worstCaseRowsInFlight`.
- The scan node's task metrics add `numBatchChunks` (native scans opened, summed over tasks),
  `numBatchChunkQueries` (queries submitted, summed) and `numBatchChunkBytes` (estimated bytes
  submitted, summed). Divide by the task count for the per-task value; a single-query search leaves
  all three at zero.

The budget is an estimate, not an allocator: a Spark `ArrayType` does not record a
fixed-size-list length, so a payload column is charged a nominal width. Measure the real footprint if
a batch is at the edge of what an executor can hold, and lower `chunk.bytes` with the observed width
rather than the estimated one.

### How a batch is ranked

The merge ranks rows inside their query and keeps `num_results` per query, whatever the number of
search units. It does not sort the candidates: each task keeps a bounded heap of `num_results` rows
per query, so across the cluster the merge holds exactly the answer (`queries x num_results` rows),
never the candidates (`units x queries x num_results` rows).

| Option | Default | Description |
| --- | --- | --- |
| `spark.sql.lance.search.batch.merge.mode` | `bounded` | `bounded` merges with `num_results` rows of state per query. `spark` is deprecated: it is accepted as an alias for `bounded` with one WARN, and a misspelled value still fails. |

The plan names the merge: `EXPLAIN` shows `LanceBatchTopK(...)`, and the node reports `numInputRows`
(candidates it read), `numRetainedRows` (rows it kept, which is what the node returns) and
`numDistinctQueries`. Those counters are the bound: `numRetainedRows` equals the rows returned and
cannot exceed `queries x num_results`, while `numInputRows` is `units x queries x num_results` for a
table with enough rows per unit.

The old `merge.mode=spark` window plan is gone: Spark bounded it only below
`spark.sql.optimizer.windowGroupLimitThreshold` (Spark 3.5 default `1000`); above that, the sort and
the window materialized every candidate. The value is kept as a deprecated alias so an existing
session keeps working, and it produces one WARN; the bounded merge is the only plan.

Tie-breaking is the same in both modes, and the same as one search at a time: `_distance` ascending,
then `_rowid` ascending. Without the row id, tied distances would land on the `num_results` boundary
in task-arrival order, and a batch would stop being repeatable.

#### When it does not help

- A table with one search unit, or a batch whose units all fit in one task: nothing is amplified, so
  there is no candidate volume for the merge to drop.
- A small `num_results` with few units: the merge was already cheap; the documented gain is in what
  the reduce side no longer sorts and materializes, not in the number of rows a unit reads.
- The shuffle volume is unchanged. Every unit still ships its `num_results` rows per query to the
  merge, so a wide payload column still crosses the exchange `units` times; defer the payload
  (`spark.sql.lance.search.payload.deferral.mode`) when that volume dominates.

## Choosing an index

`VECTOR_SEARCH(..., index => 'item_vec_cosine')` searches the named index. This only works with
distributed execution: the namespace `queryTable` API has no index field, so with
`spark.sql.lance.search.distributed.enabled=false` the option fails instead of being ignored.

With an explicit `distance_type`, Spark resolves the metric recorded by each candidate index: a unique matching metric selects that index even when it is not first in the manifest. Multiple matching indexes remain ambiguous. If no index matches, distributed execution warns and uses exact flat search; `fast_search => true` still fails because it requires an index. A query without `distance_type` and multiple indexes remains ambiguous. The namespace request cannot select an index: if its implicit choice cannot be verified to be the matching index, the connector explicitly bypasses indexes for exact search with the requested metric. `fast_search` rejects that fallback. Metadata-based namespace decisions pin the inspected version before execution.

Without an explicit metric, zero indexes keeps flat search, one index is used implicitly, and more than one fails with the available names. On the namespace path, an index name still fails with an actionable message because `queryTable` cannot select it. A named index decides the search column, so `vector_column` can be omitted; when both are given they must agree, compared as field paths so an unquoted `my-vec` matches the quoted canonical form. An empty name is rejected, and `bypass_vector_index => true` still uses a named index to resolve the column even though it does not search that index.

An unknown name fails and lists the vector indexes the table has. An explicit `distance_type` must match a named index metric. A mismatch, or a metric that cannot be verified, fails during planning instead of silently replacing a user-selected index with a flat scan; `fast_search => true` fails as well. `bypass_vector_index => true` skips index and metric validation and remains an exact flat search.

## Segment-local vector indexes

An `ivf_rq` index is stored as independent segments, each covering a contiguous run of fragments and
carrying its own IVF centroids and RaBitQ rotation. There is no shared model across segments, so
`nprobes` and `refine_factor` apply **per segment**. A segment with one IVF list probes that list
however small `nprobes` is. A segment with more lists probes at most `nprobes` of them, so values
below the partition count trade recall for speed; leaving `nprobes` unset uses Lance's default,
which probes every list for the segment sizes we measured. `refine_factor` over-fetches candidates
and re-scores them against the stored vectors, so it recovers the loss from coarse codes.

Use `refine_factor >= 10` for `num_bits >= 4` and `>= 30` for `1`-bit codes. With 8-bit codes and
`refine_factor = 10` the distributed result reproduces an exact `bypass_vector_index = true` scan row
for row; narrower candidate sets trade recall for less re-reading.

## Execution

By default Spark opens the dataset from its executors, searches vector-index segments and uncovered
fragments in parallel, and globally merges their candidates. Setting
`spark.sql.lance.search.distributed.enabled=false` plans one input partition on the driver and calls
the Lance namespace `queryTable` API instead. The merge ranks by the distance each task reported, so each
task returns only its own top `num_results + offset` rows: a row outside a task's local top k
cannot enter the global top k. `nprobes` and `refine_factor` apply per task. A batch search ranks
inside each query with a bounded per-query merge before the top-k cut, so every query keeps its own
`num_results` rows without sorting the candidates (see
[How a batch is ranked](#how-a-batch-is-ranked)).

### Segment placement and grouping

Segment placement is on by default (`spark.sql.lance.search.vector.affinity.enabled=true`).
Each segment is assigned to an executor ID using stable rendezvous hashing; host is only part of
Spark's executor-location encoding. Two executors sharing a host retain independent ownership and
process-local caches. Spark may run a task elsewhere when the preferred executor is unavailable or
busy; affinity does not guarantee cache residency or exclusive execution.

Set `spark.sql.lance.search.vector.grouping.enabled=true` to combine an executor's assigned
segments into `min(reported task slots, assigned segments)` native scans. Spark's live capacity
accounts for task CPUs and resource limits. Chunks are contiguous and balanced by reported segment
bytes; unknown sizes weigh one. Grouping implies affinity, including when the affinity switch is
false. Batch searches keep one task per segment; unindexed fragments keep one task each.

Topology is discovered during partition planning. The driver is excluded by executor ID in a
cluster; in local mode it is the actual executor. Missing topology or capacity leaves all segments
in unplaced segment-per-task partitions. New queries discover current executors; an already
planned scan retains its pinned snapshot and partitions, and Spark handles unavailable preferred
executors. Adding an executor only moves segments assigned to it; removing one only moves its
previous segments among the remaining executors.

The driver logs `executors`, total `taskSlots`, and `maxExecutorSegmentBytes` for grouped vector
plans. The byte figure sums all groups assigned to each executor before taking the maximum. It is
a planning estimate, excluding FTS and other catalog workloads, and does not measure actual resident
cache bytes. Grouping can reduce scheduling overhead and candidate traffic, but concurrent queries
and native scan threading still determine throughput and scheduling waves.

Distributed execution treats `nprobes` as an exact probe count. A namespace server can instead
forward it as a lower bound and let the search probe further, in which case the two paths reach
different recall for the same tuning. Re-check recall after enabling the flag; raise `nprobes`, or
use `bypass_vector_index => true` for an exact baseline, if the results need to be comparable.

Each distributed task reports the read-path metrics on its scan node — `numIops`, `numBytesRead`,
`numIndexComparisons` and the open/create/load timings — which is what lets a slow search be
attributed to storage or to the search itself. Namespace execution reports none of them. See
[Performance Tuning](../../performance.md#vector-search-metrics) for how to read the numbers.

The native segment scan supports prefiltering. Without `prefilter=true`, supported scalar filters
run in Spark after selecting the global `k + offset` candidates, before applying `offset` and the
final limit. Filtering does not refill rejected neighbors. This also works for batch queries
(each query keeps its own top-k) and named indexes. Filter-only columns are read internally and
removed from the visible result. Basic column comparisons, `AND`/`OR`/`NOT`, `IS NULL` and literal
`IN` are supported; nested fields and other expressions keep the existing namespace fallback for
single queries when available. Native `prefilter=true` expressions keep their existing support.

Postfiltered distributed queries use the fused payload plan under `off`/`auto`; `force` fails
with an explanation instead of ignoring the requested deferred plan.

Distance bounds (`lower_bound` is inclusive, `upper_bound` exclusive) are forwarded to the native
query when the Lance Java/JNI binding on the executors exposes them; the connector checks that
binding at planning time. With an older binding a single query falls back to namespace execution
and keeps the range, while batch and named-index queries fail with an explanation. Bounds filter
before the top-k, so they are never applied to the merged winners. WARN logs and `EXPLAIN` state
fallback reasons; `query_parallelism` is ignored with a warning on namespace execution.

A namespace fallback must support `queryTable` and preserve every requested feature. Batch or
named-index queries with unsupported filter expressions cannot take this route, because the
namespace API cannot carry query attribution or index selection; those combinations still fail
with an explanation. No postfilter is silently moved ahead of top-k.

### Deferring the payload read

A distributed search runs one task per index segment (plus one per unindexed fragment), and every
task reads its own local top-k **including the payload columns**. Only `num_results` rows per query
survive the global merge, so the fused plan reads the payload `units` times and ships all of it
through Spark's sort or exchange.

`spark.sql.lance.search.payload.deferral.mode` selects a second plan shape:

| Value | Behaviour |
| --- | --- |
| `off` | Fused only: the native search reads payload inside every unit. |
| `auto` (default) | Defer when one unit's winner rows (`num_results x queries`) fall inside the window `spark.sql.lance.search.vector.payload.deferral.auto.min.k` (default 50) .. `...auto.max.k` (default 1000), or when their estimated volume (`num_results x queries x row width`) reaches `spark.sql.lance.search.payload.deferral.min.bytes` (default 32 MiB). A payload column that cannot be fetched by row id falls back to the fused plan with a warning. |
| `force` | Defer whenever the result carries a payload column, and **fail** if one of them cannot be fetched by row id instead of quietly running the fused plan. |

The switch is shared with the text paths and defaults to `auto` everywhere, and both decide by the
requested `k` inside a measured window. For `VECTOR_SEARCH` the fused plan copies one unit's winners
in every segment, so the amplified work is `units x k` scattered row ids: on 100M (143 units,
2026-12-02) `k=50..1000` deferred ran 3-10x faster (6.1 s of fused payload reads at `k=50`, 7.7 s at
`k=100`, against 0.6-0.7 s), while `k=10` lost ~25% to the fetch's own job cost and `k=2000` lost on
a table with only 32 units, where the fused copies coalesce into a few contiguous ranges. The
`min.bytes` threshold stays as a second trigger for payload wide enough to be worth deferring on its
own. A batch with more than one query keeps the fused plan under `auto`; use `force` to override.
`off` is the one-switch rollback for every search path, and a `SEARCH` query's own `deferral`
argument wins over the session value. See [deferring the payload read](fts.md#deferring-the-payload-read).

With deferral, each unit reads only `_distance` and `_rowid` (plus `query_index` for a batch), Spark
ranks the candidates exactly as before, and the payload for the winners is then read by stable row
id at the **pinned snapshot** the search ran on. The second phase is chunked:
`spark.sql.lance.search.payload.deferral.chunk.rows` (default 1024) caps the rows per fetch request,
and the request is also bounded to about 16 MiB of payload measured from the dataset's **real Arrow
schema** - a 2560-dimensional vector column costs 10 KiB per row, so a wide payload automatically
gets fewer rows per request while a narrow one keeps the configured cap. A single-query search also
splits its winners into contiguous rank slices, one fetch task per ~256 winners and at most
`spark.sql.lance.search.payload.deferral.fetch.tasks` (default 8), so the k-row fetch runs as
several Spark tasks without changing the returned order; a batch keeps the request-sized split.

A payload column cannot be deferred when `Dataset.takeRows` would not round-trip it: a nested
`struct`/`map` column (the scan schema may carry widened child fields, so the two Arrow layouts can
disagree) or a column whose name collides with an internal ranking column. `force` reports those
columns by name; `auto` falls back to the fused plan.

The fetch opens the dataset the way the search tasks do, including the executor-side namespace
credential refresh, so a long fetch does not run on a token that expired during the first phase. It
reopens the dataset at the version the scan pinned, never at `latest`: a fetch that is not handed a
pinned version fails instead of risking payload from a newer snapshot. It verifies every returned
`_rowid` against the requested one and fails the task on a mismatch, because lance-core silently
drops a row id that is not in the snapshot and a positional mapping would attach payload to the wrong
row. A retried fetch task re-reads its chunk from the pinned snapshot, so it returns the same rows. The plan shows `LanceFetchPayload([columns], narrow=[...], batch=...,
chunkRows=...)`, which makes the choice visible in `EXPLAIN`; credentials are kept out of that text.
The node does not publish an ordering, so an outer `ORDER BY` still sorts.

#### When it is not faster

- `num_results` below `spark.sql.lance.search.vector.payload.deferral.auto.min.k`, or above `...auto.max.k`,
  with a narrow projection: the fused plan copies only a few winners per unit (or reads a large k as
  a few contiguous ranges), and the deferral adds a second dataset open plus a random-access pass.
  A table with few search units shifts that upper edge down. `off` or `force` bypasses the window if
  a workload disagrees.
- A single searchable unit: nothing is amplified, so the deferral only adds the second read. The
  plan cannot see the unit count, so this case is not detected; `off` is the rollback.
- Payload the query does not need but the TVF still declares: the deferred fetch reads the columns
  the TVF declares (`columns => ...`, or the whole table when the argument is omitted), not the
  subset a narrower outer `SELECT` picks. Omitting `columns` therefore makes the fetch read the
  vector column too - usable as a diagnostic, not as the recommended shape: pass
  `columns => array(...)` so deferred and fused read the same payload.
- A table whose rows are scattered over many fragments: `takeRows` has to touch every fragment that
  holds a winner, so random access can cost more than the sequential per-unit reads it replaces.

`auto` is a planning heuristic, not a measurement: it knows the declared projection, `num_results`
and the payload width, but not how many units the dataset will produce. The row threshold keeps a
small `k` on the fused plan, yet a table with few units can still lose a little to the extra fetch
at a `k` above it. Keep `off` unless a workload is wide and multi-segment, and re-check recall and
latency after enabling it.

The pinned snapshot is recorded while the search scan plans, once per materialization. Two
concurrent actions on the *same* `VECTOR_SEARCH` DataFrame in one session can therefore interleave
their planning and let one fetch read the other's snapshot; run such actions sequentially (or issue
separate queries) if they must be independent.

## Validation


The Docker integration suite covers `VECTOR_SEARCH` against the directory namespace and a REST namespace backed by a directory namespace. The `Spark Search Docker` GitHub Actions workflow runs both backends for pull requests.
