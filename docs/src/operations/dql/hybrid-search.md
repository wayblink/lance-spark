# HYBRID_SEARCH

Run vector search and full-text search together from Spark SQL, then rerank the combined results with reciprocal rank fusion.

!!! warning "Spark Extension Required"
    `HYBRID_SEARCH` requires the Lance Spark SQL extension to be enabled. See [Spark SQL Extensions](../../config.md#spark-sql-extensions) for configuration details.

!!! note "Namespace Tables Required"
    `HYBRID_SEARCH` resolves the `table` argument through a Spark catalog. Eligible queries search index segments in Spark tasks; other supported queries use the Lance namespace `queryTable` API. Use a Lance namespace catalog table such as `lance.default.documents`, not a raw Lance dataset path.

!!! note "Named Arguments"
    Named arguments require Spark 3.5 or later. On Spark 3.4, use the positional form.

## Basic Usage

`HYBRID_SEARCH` returns the selected table columns plus `_distance`, `_score`, and `_relevance_score`. Rows that only match one side have null for the other side's metric.

Tables with a stored `_score` column must rename it before using full-text search. See [relevance scores](fts.md#relevance-score-_score).

=== "SQL"
    ```sql
    SELECT id, body, _distance, _score, _relevance_score
    FROM HYBRID_SEARCH(
        table => 'lance.default.documents',
        query_vector => array(0.12, 0.34, 0.56, 0.78),
        query => 'vector database',
        vector_column => 'embedding',
        search_columns => array('body'),
        columns => array('id', 'body'),
        num_results => 10,
        candidates => 50,
        rrf_k => 60.0
    )
    ORDER BY _relevance_score DESC;
    ```

## Positional Form

Use positional arguments for simple calls and Spark 3.4 compatibility.

=== "SQL"
    ```sql
    SELECT *
    FROM HYBRID_SEARCH('lance.default.documents', array(0.12, 0.34, 0.56), 'lance', 5);
    ```

## Arguments

| Argument | Type | Required | Description |
|----------|------|----------|-------------|
| `table` | String | Yes | Catalog table name to search. |
| `query_vector` | Array numeric literal | Yes | Query vector. |
| `query` or `search_query` | String | Yes | Full-text query string. |
| `vector_column` | String | No | Vector column name, or a path such as `payload.vec` for a nested column. Lance defaults to `vector` when omitted. |
| `index` or `index_name` | String | No | Vector index to search. The name, vector column and distance metric are validated before search tasks run. Requires distributed hybrid execution; a query that would fall back fails rather than ignoring the name. |
| `search_columns` | Array string literal | No | Text columns to search. When omitted, Lance uses the indexed columns configured for the FTS index. |
| `num_results`, `limit`, or `k` | Integer | No | Number of final reranked results. Defaults to `10`. |
| `candidates`, `num_candidates`, or `candidate_count` | Integer | No | Number of rows to fetch from each side before reranking. Defaults to `num_results + offset`. Values below `num_results + offset` are raised to that minimum. |
| `rrf_k` | Float | No | Reciprocal rank fusion constant. Defaults to `60.0`; must be finite and positive. |
| `columns` | Array string literal | No | Output table columns. `_distance`, `_score`, and `_relevance_score` are always included. Use `array('*')` or omit this argument for all table columns. |
| `filter` | String | No | SQL filter expression evaluated by Lance on both side queries. |
| `prefilter` | Boolean | No | Apply `filter` before candidate selection on both the vector and full-text sides when `true`, or after selection when `false`. If omitted, Lance uses its default. |
| `offset` | Integer | No | Number of reranked results to skip after fusion. Defaults to `0`. |
| `version` | Long | No | Positive Lance table version to search. |
| `distance_type` | String | No | Distance metric: `l2` (`euclidean`), `cosine`, `dot` (`ip`, `inner_product`), or `hamming`. Aliases are normalized to the canonical name. |
| `nprobes`, `ef`, `refine_factor` | Integer | No | Vector index search tuning parameters. |
| `lower_bound`, `upper_bound` | Float | No | Distance bounds. |
| `bypass_vector_index`, `fast_search`, `with_row_id` | Boolean | No | Lance query options. `with_row_id` adds `_rowid` to the output. `bypass_vector_index` and `fast_search` cannot both be true. |

Distributed hybrid execution requires both `spark.sql.lance.search.distributed.enabled=true` and
`spark.sql.lance.search.fts.distributed.enabled=true` (their defaults). It also requires exactly one
explicit `search_columns` entry, no `filter`, and a fully covered FTS index. The namespace must
implement `listTableIndices` and `describeTableVersion` and report the index's indexed and unindexed
row counts; without them the query falls back, because the driver has no other way to prove coverage
without opening the table itself. Branch and tag reads are rejected: the namespace fallback cannot
preserve their selected reference.

## Reranking

Hybrid search performs reciprocal rank fusion in Spark:

```text
_relevance_score = sum(1.0 / (rank + rrf_k))
```

Ranks are zero-based in each side's result set. `candidates` controls how many rows are fetched from each side before reranking.

Named argument names are case-insensitive. Unknown names, repeated names, and multiple
aliases for the same argument (for example, `k => 5, limit => 10`) fail during planning.
Use either named arguments or positional arguments in one call.

Integer arguments accept only exact, finite integer values within their declared range;
fractional values and overflow fail during planning with the argument name. `k` (including
`limit` and `num_results`) and `version` must be positive.
`offset` must be nonnegative, and `k + offset` must fit in a signed 32-bit integer.
`nprobes`, `ef`, and `refine_factor` must be positive.
`candidates` (including its aliases) must be positive.

## Output

The result includes the requested table columns plus nullable `_distance` and `_score` float columns and a non-null `_relevance_score` float column. If `with_row_id => true`, or if `_rowid` is listed in `columns`, the result also includes Lance row ids.

## Execution

For an eligible query, vector and text segment tasks feed one global `LanceHybridRrf` merge through
`Union` and a single exchange. Spark can schedule both sides in the same stage; available slots and
locality determine their actual overlap. The merge retains at most `candidates` distinct row ids
per side before assigning ranks, regardless of the number of segments.

Both branches use executor-ID affinity and per-executor grouping, controlled by the corresponding
`search.vector.*` and `search.fts.*` options. Grouping implies affinity on each branch. Executors
on the same host are independent cache owners; host is used only for Spark location encoding.
The branches share an executor's CPU and catalog cache, so their reported capacities are not two
independent resource reservations. Grouping reduces candidates per branch while global top-C and
RRF ranks are still computed after both branches converge. See [vector placement](vector-search.md#segment-placement-and-grouping).


The merge orders received candidates on each side by its metric, then `_rowid` ascending. Fusion orders by its
double-precision score descending, best side rank ascending, then row id ascending; the returned
`_relevance_score` is a float. The default candidate window remains `k + offset`.

The row-ID tie-break applies to candidates emitted by native searches. A native local top-C cut
can discard tied rows before Spark sees them; a later merge cannot recover those rows. Changing
grouping can therefore change candidate membership at a tied cutoff. This is not a guarantee of
identical tied membership across physical plans; compare recall as well as latency when tuning.


Payload is selected per column. Numeric, date/time and boolean columns can travel with the
candidates while their combined nominal width stays at or below 64 bytes. Variable-length string
and binary columns are fetched by default because the schema does not prove their width; set
`spark.sql.lance.search.hybrid.payload.carry.strings=true` to opt into an identifier-sized 32-byte
estimate for those columns. The FTS text column itself is never carried. Remaining columns are read
only for the final winners by `LanceFetchPayload`. With string carrying enabled, a mixed projection
such as `array('id', 'uniq_id', 'body')` carries the identifiers and fetches only `body`; with the
default it carries `id` and fetches both strings. Hybrid chooses this payload policy independently of
`spark.sql.lance.search.payload.deferral.mode`; the existing chunk-row and fetch-task settings
still bound the final fetch. Small result sets use at most one fetch task per 256 winners. Request
only the columns needed by the query.

Eligible distributed queries resolve one numeric snapshot during analysis. Both segment scans and
any final payload fetch use that version. The namespace fallback does not open the dataset on the
driver: it keeps the original `queryTable` behavior, so it remains usable when only the namespace
service can access storage. Pass `version` explicitly when both fallback side queries must read the
same snapshot.

Disabling either distributed switch, using a filter or multiple/implicit text columns, partial
FTS coverage, or an unsupported payload shape keeps the single-partition namespace path. It issues
the two searches sequentially and retains its memory requirements. A WARN and
`LanceHybridSearchScan [fallback: ...]` in `EXPLAIN` identify the reason. An explicit vector index
prevents this fallback because the namespace API cannot select it.

Segmented approximate vector search can produce different candidates from a whole-index query.
Identical side candidates have identical fusion semantics; unchanged `candidates` alone does not
guarantee identical ANN results. Compare index selection and search parameters when evaluating
recall or performance.

## Validation

The Docker integration suite covers `HYBRID_SEARCH` against the directory namespace and a REST namespace backed by a directory namespace. The `Spark Search Docker` GitHub Actions workflow runs both backends for pull requests.
