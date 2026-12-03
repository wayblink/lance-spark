# Full-Text Search

Query Lance tables using full-text search (FTS) with the `lance_match`, `lance_match_phrase`, and `lance_multi_match` SQL functions. These functions push FTS predicates down to the Lance inverted index for efficient text search.

!!! warning "Prerequisites"
    - The Lance Spark SQL extension must be enabled. See [Spark SQL Extensions](../../config.md#spark-sql-extensions).
    - The Lance catalog must be the session's default catalog (`spark.sql.defaultCatalog`). Spark resolves unqualified function names against the default catalog; if it points elsewhere, calls to `lance_match`, `lance_match_phrase`, and `lance_multi_match` fail with a "function not found" error.
    - An FTS index must exist on the target column(s). See [CREATE INDEX — FTS Options](../ddl/create-index.md#fts-inverted-options).
    - `lance_match_phrase` requires the FTS index to be built with `with_position = true`.

## lance_match

Keyword search against a single FTS-indexed column.

```sql
lance_match(column, query)
lance_match(column, query, 'key=value,...')
```

**Arguments:**

| Position | Name    | Type   | Description                        |
|----------|---------|--------|------------------------------------|
| 1        | column  | String | Column name with an FTS index.     |
| 2        | query   | String | Search query text.                 |
| 3        | options | String | Optional comma-separated key=value options. |

**Options:**

| Key              | Type    | Default | Constraints      | Description                                                    |
|------------------|---------|---------|------------------|----------------------------------------------------------------|
| `fuzziness`      | Integer | not set (auto) | ≥ 0       | Edit distance for fuzzy matching. When omitted, the engine determines fuzziness by token length. |
| `operator`       | String  | `OR`    | `AND` or `OR`    | Whether all terms must match (`AND`) or any term (`OR`).       |
| `boost`          | Float   | `1.0`   | finite, non-negative | Scoring multiplier (affects ranking, not row selection).        |
| `prefix_length`  | Integer | `0`     | ≥ 0              | Number of leading characters that must match exactly for fuzzy. |
| `max_expansions` | Integer | `50`    | ≥ 1              | Maximum fuzzy term expansions.                                 |

**Examples:**

```sql
-- Basic keyword search
SELECT * FROM lance.db.documents WHERE lance_match(body, 'machine learning');

-- Fuzzy search with AND operator
SELECT * FROM lance.db.documents
WHERE lance_match(body, 'machin lerning', 'fuzziness=1,operator=AND');

-- Boosted search with prefix length
SELECT * FROM lance.db.documents
WHERE lance_match(body, 'spark', 'boost=2.0,prefix_length=2');
```

## lance_match_phrase

Phrase search against a single FTS-indexed column. Returns rows where the query terms appear consecutively (or within a `slop` distance).

!!! note
    The FTS index must be built with `with_position = true` for phrase queries. The `ngram` tokenizer does not support position indexing.

```sql
lance_match_phrase(column, query)
lance_match_phrase(column, query, slop)
```

**Arguments:**

| Position | Name   | Type    | Description                                              |
|----------|--------|---------|----------------------------------------------------------|
| 1        | column | String  | Column name with a positional FTS index.                 |
| 2        | query  | String  | Phrase to search for.                                    |
| 3        | slop   | Integer | Optional. Max positional distance between terms (default: 0 = exact). Must be ≥ 0. |

**Examples:**

```sql
-- Exact phrase match
SELECT * FROM lance.db.documents WHERE lance_match_phrase(body, 'machine learning');

-- Phrase match allowing 2 words between terms
SELECT * FROM lance.db.documents WHERE lance_match_phrase(body, 'deep networks', 2);
```

## lance_multi_match

Search across multiple FTS-indexed columns with a single query. A row matches if **any** column matches. The `operator` controls whether all terms must match within that column (AND) or any term can match (OR, default).

```sql
lance_multi_match(query, col1, col2, ...)
lance_multi_match(query, 'operator=AND|OR', col1, col2, ...)
```

**Arguments:**

| Position | Name     | Type   | Description                                                              |
|----------|----------|--------|--------------------------------------------------------------------------|
| 1        | query    | String | Search query text.                                                       |
| 2        | options  | String | Optional. `'operator=AND'` or `'operator=OR'`. If omitted, default is OR. |
| 2+       | columns  | String | Two or more column names, each with an FTS index.                        |

When the second argument is a string literal containing `=`, it is treated as an options string; unknown option keys then fail during planning. Otherwise it is treated as the first column name.

**Examples:**

```sql
-- Search across title and body (OR — row matches if either column matches)
SELECT * FROM lance.db.documents
WHERE lance_multi_match('machine learning', title, body);

-- AND operator — a single column must contain ALL query terms.
SELECT * FROM lance.db.documents
WHERE lance_multi_match('machine learning', 'operator=AND', title, body);
```

## Relevance Score (`_score`)

The `_score` metadata column exposes the BM25 relevance score computed by the FTS index. It is available only when a full-text search query is active.

```sql
-- Project _score alongside data columns
SELECT id, body, _score FROM lance.db.documents
WHERE lance_match(body, 'machine learning');

-- Sort by relevance
SELECT id, _score FROM lance.db.documents
WHERE lance_match(body, 'vector database')
ORDER BY _score DESC;

-- Combine with scalar filters
SELECT id, _score FROM lance.db.documents
WHERE lance_match(body, 'deep learning') AND year >= 2024
ORDER BY _score DESC;
```

`_score` is a hidden metadata column — it does not appear in `SELECT *` output. Selecting or filtering on this metadata column without an FTS predicate raises an error at planning time.

If the table has a stored column named `_score`, Spark resolves `_score` to that data column instead. It remains visible in `SELECT *` and supports ordinary reads, filters, and ordering without FTS. Full-text search, including `SEARCH` and `HYBRID_SEARCH`, rejects tables with a stored `_score` column of any type, even when the column is not projected. Rename the stored column to use FTS and access relevance scores.

!!! note "Ranked retrieval depends on the scan path"
    On a query-capable namespace, such as the directory namespace, a single `ORDER BY _score DESC LIMIT k` can push the generated relevance-score top-k into `queryTable`. Spark retains a final sort and limit. Ascending or multi-key ordering and residual filters do not use this optimization.

    Pushed scalar filters are evaluated before namespace top-k selection. Filters on `_score` remain in Spark, so they prevent top-k pushdown.

    Local per-fragment scans return all matching rows; Spark sorts and limits them. Pushed ranked retrieval for this path remains a future extension.

!!! note "Index coverage affects relevance scores"
    As of Lance 14.0.3, partially indexed data can produce different scores or rankings before and after index optimization, even when the data and query are unchanged ([Lance issue #9058](https://github.com/lance-format/lance/issues/9058)). Run `ALTER TABLE lance.db.documents OPTIMIZE INDEX fts_body` after appends and use a fully indexed snapshot when relying on score thresholds or corpus-relative ranking.

!!! warning "Rebuild existing FTS indexes when upgrading to Lance 14+"
    Lance 14 updated stop-word lists for English and other Latin-script languages. `OPTIMIZE INDEX` merges segments without re-tokenizing existing postings, so rebuild pre-14 FTS indexes with `ALTER TABLE ... CREATE INDEX <name> USING fts (...)` when stop-word filtering (`remove_stop_words = true`) is enabled.

## Distributed execution

A text query plans one task per FTS index segment by default: the driver reads the segment coverage
and computes the corpus statistics once, then each task searches only its own fragments and scores
them with those statistics, so the merged result matches a whole-index scan. Set
`spark.sql.lance.search.fts.distributed.enabled=false` to answer through the namespace `queryTable`
path in one Spark task instead.

The distributed plan applies only when every condition holds; otherwise the query keeps
the default path:

- the predicate is `lance_match` with an explicit column and `fuzziness` unset or `0`
- the query has `ORDER BY _score DESC LIMIT k` or
  `ORDER BY _score DESC, _rowid ASC LIMIT k`, which bounds each task's local top-k
- the FTS index covers every fragment of the selected snapshot
- no pushed or residual filter is present, no aggregation is requested, and the read is not on a
  branch or tag

When coverage is partial (for example, after an append), `SEARCH` and `lance_match` automatically
keep the non-distributed fused scan, using namespace `queryTable` when available or the existing
local FTS path otherwise. They search the unindexed fragments too; they do not silently rank only
the indexed rows. A WARN reports the coverage reason, and the namespace fallback's `EXPLAIN`
contains `FTS fallback: ... covered N of M`. Coverage and the selected scan use a fixed snapshot;
an append after planning does not change that query. Empty tables return no rows without requiring
an index. Storage, authentication and damaged-index errors still fail normally.

This fallback preserves the behavior of disabling distributed FTS on that snapshot. It does not
correct native partial-coverage BM25: scores and rankings can still change after `OPTIMIZE INDEX`
or a rebuild, as described above. Use a fully indexed snapshot for corpus-relative ranking.

Scores and ordering are the same as the default path for fully covered snapshots when scores do
not tie. When the query orders by `_score DESC` alone, the distributed merge has no secondary key,
so which tied row survives the global limit is not defined.
Use `ORDER BY _score DESC, _rowid ASC` when a stable total order is required; that multi-key sort
also supports distributed top-k: each segment breaks score ties by row id before truncation, and
Spark applies the same global ordering. Other secondary keys, descending row ids, and additional
sort keys keep the non-distributed path. Otherwise treat the tied boundary as unspecified.

The segment-per-task shape turns the dataset open and the segment's index load into per-query fixed
cost, so both are paid once per executor rather than once per task:

- each segment task borrows the dataset through the executor-side lease, so a task that finds the
  pinned version already open on its executor reuses that open - and the index cache behind it -
  instead of reading the manifest again. The `spark.sql.lance.search.dataset.lease.*` options tune
  it.
- each segment prefers the host that searched it before (`spark.sql.lance.search.fts.affinity.enabled`,
  on by default), so a later query on the same version finds the segment warm in that host's cache.
  The preference is advisory: Spark still moves the task when the host is busy, and the rows are
  identical either way.
- with `spark.sql.lance.search.fts.segment.grouping.enabled=true` the driver groups the segments by
  the host each of them prefers, splits each host's segments into
  `min(spark.executor.cores, segments on that host)` balanced chunks and plans one task per chunk.
  That keeps every core of the host busy while each task searches only a few segments in one native
  scan, so a table with more segments than free executor slots runs the index in one scheduling wave
  instead of one per slot, and every task reads the segments its own host has cached. For a 100M
  table with 317 segments on 36 executors and 4 cores each this is about 144 tasks of 2-3 segments
  instead of 317 tasks in three waves. `spark.executor.cores` is read on the driver; anything it
  cannot answer falls back to `4`, which only makes the chunks slightly coarser or finer. The switch
  is off by default because the best chunking depends on the deployment, so measure it there.
  Affinity off, or no executor visible at planning time, leaves no host to group by, and the
  segment-per-task plan stays; grouping never drops a segment.

Planning caches the segment coverage per dataset version on the driver. Corpus vocabulary is
persisted when the FTS index is built, under
`<dataset-root>/_indices/<anchor-segment>/corpus_stats.tdf`, by native `createIndex`,
`optimize_indices`, and the Spark DDL segment-commit path. The driver validates that the table
still covers the current segment set and uses term-to-document-frequency lookups for each query,
so a new query text does not need another native statistics pass.

Older indexes that predate this build-time table, or whose table is missing or invalid, fall back
to a one-time driver export under `<dataset-root>/_lance_spark/fts_vocabulary/`. A later driver or
restarted job serving the same version reuses that export. The older per-query statistics cache
remains under `<dataset-root>/_lance_spark/fts_stats/`. Set
`spark.sql.lance.search.fts.stats.vocabulary.enabled=false` to disable the vocabulary path, or
`spark.sql.lance.search.fts.stats.sidecar.enabled=false` to disable the connector-side persistence.

### Deferring the payload read

A segment task returns its own local top-k, so the fused plan reads `segments x k` payload rows per
query even though only the global `k` survive. Both full-text entry points - the `SEARCH(...)` table
function and the `WHERE lance_match(...) ORDER BY _score DESC LIMIT k` predicate form - defer that
read by default: their segment tasks return only `_score` and `_rowid`, Spark ranks globally, and
the payload columns of the winners are fetched by row id afterwards, reducing the payload read to
`k` rows. Outside the calibrated `k` window they keep the fused plan, which is cheaper there:

```sql
-- No deferral setting: k=100 is inside the default window, so SEARCH defers the payload.
SELECT uniq_id, _score
FROM SEARCH(table => 'lance.db.documents',
            query => 'vector database',
            search_columns => array('content'),
            columns => array('uniq_id'),
            k => 100);
```

The predicate form is the shape most SQL clients and the benchmarks use - the `LIMIT` over
`ORDER BY _score DESC` has to sit directly above the scan - and defers on the same default:

```sql
SELECT uniq_id, _score
FROM lance.db.documents
WHERE lance_match(content, 'vector database')
ORDER BY _score DESC
LIMIT 100;
```

`spark.sql.lance.search.payload.deferral.mode` controls the vector and text paths (distributed
`HYBRID_SEARCH` chooses its own payload policy and is not affected) and defaults to `auto`.
For the text paths, `auto` chooses by the requested `k`, not by the payload volume. The fused plan
copies `k` payload rows per segment, while the deferred fetch reads the `k` winners by row id: at
small `k` the fetch's fixed job overhead is larger than the copies it removes, and at large `k` its
random winner reads grow with `k` and lose to the fused copy. `auto` therefore defers only when `k`
is inside the window set by `spark.sql.lance.search.fts.payload.deferral.auto.min.k` and
`spark.sql.lance.search.fts.payload.deferral.auto.max.k`, whose defaults are 25 and 200, and keeps
the fused plan outside it. The same window applies to both text entry points. Set either bound to
move the window; `force` always defers and `off` always keeps the fused plan. For `VECTOR_SEARCH`
the same `auto` decides with its own `k` window (`...vector.payload.deferral.auto.min.k` /
`...max.k`, default 50..1000), plus the payload byte threshold as a second trigger - see [deferred
payload fetch](../../config.md#deferred-payload-fetch) - so `off` is the one-switch rollback for
the vector and text paths.

The deferred plan runs on the segment-parallel scan only. A `SEARCH` query that cannot use it - a
`multi_match` over several columns, a pushed filter, a branch or tag read, or the distributed scan
switched off - keeps the fused plan under `auto` and fails under `force` instead of silently
measuring the fused path. Partial coverage or an empty table also keeps both entry points fused
under `auto`; `force` fails with the coverage/empty-table reason before building a deferred fetch.
A `lance_match` query with another unsupported shape keeps the fused plan in every
mode, because the switch is session-wide: a `force` that failed every filtered or multi-ordered
query would be too blunt to turn on. A payload column that cannot be fetched by row id (a struct,
a map, an array of them, or a connector-computed metadata column) is still rejected under `force`.
A filter anywhere in the `WHERE` clause - on a payload column or beside the match - keeps the fused
plan for the `lance_match` form: it has to be applied before the ranking, while the deferred plan
reads only `_score` and `_rowid` until the top-k is final, so evaluating it afterwards could drop
winners.

The window defaults were calibrated on a 10M and a 100M corpus (about 326k rows per FTS index
segment at either scale): `k=100` was inside the span where the deferred plan won, while `k=10` and
`k=2000` were outside it. Because the boundary depends on rows per segment and payload width rather
than on the table size alone, a deployment with a very different segment density should re-measure
it, and can use an explicit `off` or `force` in the meantime.

The session switch and the window are one layer; a single `SEARCH` query can override both with the
optional `deferral` argument:

```sql
-- one query: defer even outside the window, or force the fused plan, without touching the session
SELECT uniq_id, _score
FROM SEARCH(table => 'lance.db.documents',
            query => 'vector database',
            search_columns => array('content'),
            columns => array('uniq_id'),
            k => 500,
            deferral => 'force');
```

The argument is case-insensitive and accepts `off`, `auto` and `force`, and it wins over
`spark.sql.lance.search.payload.deferral.mode` in both directions: `deferral => 'force'` defers for
any `k`, `deferral => 'off'` keeps the fused plan, and `deferral => 'auto'` applies the k window
even when the session says `force`. The predicate form has no per-query argument, so it follows the
session switch and the window. `force` still fails at planning time when a `SEARCH` query cannot
run the segment-parallel scan.

The fetch runs on up to `spark.sql.lance.search.payload.deferral.fetch.tasks` partitions (default
8, `0` keeps one task). A single full-text query's winners are split into contiguous rank slices, so
concatenating the partitions in order still yields the ranking order and no extra sort is needed.
Each task still issues `chunk.rows`-sized requests, so the per-request memory bound is unchanged;
`chunk.rows` and the task count are independent knobs.

The fetch opens the dataset again, so it reads the version the scan pinned while planning: a commit
that lands between the ranking and the fetch cannot attach payload to rows the search never saw.
The ranking contract does not change - same scores, same order, same `k` rows - only where the
payload is read.

## Known Limitations

- **No local pushed ranked retrieval.** Local per-fragment scans score all matching rows before Spark applies `ORDER BY _score DESC LIMIT k`.
- **Column names must match the schema exactly.** Column references are resolved at planning time; aliases or expressions are not supported.
- **`lance_match_phrase` requires positional index.** The FTS index must be built with `with_position = true`. Without it, phrase queries will fail.
- **Unbounded WHERE-filter queries return every match.** Without a supported namespace top-k push, every matching row is evaluated. `wand_factor` is not exposed.
- **One FTS predicate per query.** Only a single FTS function call is allowed per `WHERE` clause. For multi-column search, use `lance_multi_match` instead of combining multiple `lance_match` calls with OR.
- **FTS predicates cannot appear inside OR.** `WHERE lance_match(a, 'x') OR other_condition` is not supported — OR semantics cannot be preserved when pushing a single FTS query to the scanner.
- **Query-serving namespaces must implement structured FTS queries.** The directory namespace supports this request format. Custom REST implementations must evaluate the structured full-text query rather than ignore it. Catalog-only namespaces (Glue, Hive, Iceberg) fall back to local per-fragment scans.

## Cost Model

On the local per-fragment scan path, each Spark task independently opens all committed FTS index segments to build a global BM25 scorer. Total segment-open cost per query is proportional to `N_fragments × M_index_segments`. For example, a 500-fragment dataset with 20 index segments causes 10,000 segment opens per query. Running `OPTIMIZE` periodically compacts data fragments, reducing the fragment count and therefore the total number of segment opens — this is the primary user-facing mitigation for latency-sensitive workloads.
