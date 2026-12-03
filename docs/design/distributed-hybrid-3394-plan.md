# Distributed HYBRID_SEARCH Implementation Plan

> Execute task by task using superpowers:executing-plans. The existing design and the user's
> conditional implementation request authorize local development; cluster runs remain separate.

**Goal:** Replace the single-task hybrid scan with bounded distributed candidate search and RRF.

**Architecture:** Segment scans emit narrow candidates. One bounded merge computes each side's
 global candidates before zero-based RRF; only final winners materialize payload. All readers use
 one numeric snapshot. Preserve fallback behavior with explicit reasons.

**Tech Stack:** Scala, Spark Catalyst/V2 scans, lance-core JNI, Maven/JUnit, real Lance fixtures.

## Task 1: Stable full-text candidate ordering

Files: `lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScanBuilder.java`,
`lance-spark-base_2.12/src/test/java/org/lance/spark/read/BaseDistributedFtsSearchTest.java`.

- [x] Add a real-dataset regression with multiple segments and more than k tied hits per segment.
- [x] Run `./mvnw test -pl lance-spark-3.5_2.13 -Dtest=DistributedFtsSearchTest#scoreAndRowIdOrderingKeepsTheDistributedScan` and observe the missing distributed plan.
- [x] Accept `_score DESC, _rowid ASC` for distributed FTS partial top-N; retain Spark's global sort/limit. Reject any other secondary key or direction.
- [x] Assert multiple actual FTS segments with more than k equal-score hits in each; disable grouping.
- [x] Stop and fix lance-core first if native truncation fails the row-id tie contract; no Spark-only workaround or unbounded scan.
- [x] Compare limited output to an unbounded full sort, including the row ids at the boundary.

## Task 2: Bounded global candidate selection and RRF kernel

Files: new `lance-spark-base_2.12/src/main/scala/org/lance/spark/search/LanceHybridRrf.scala`,
new `lance-spark-base_2.12/src/test/scala/org/lance/spark/search/LanceHybridRrfTest.scala`.

- [x] Add failing tests for overlap, one-side-only/empty results, ties at each candidate boundary,
  global rather than segment ranks, offset, output null metrics and exact zero-based scoring.
- [x] Define each side as distinct row IDs before assigning contiguous ranks. Duplicate IDs keep the best metric and contribute once per side; test arrival-order invariance.
- [x] Implement two bounded best-candidate sets; no list of all segment results. Merge at most
  2 × candidates identities, using double scores and the old best-rank/row-id tie breakers.
- [x] Test scheduling-independent input permutations, duplicate identities, and retained-state bound.
- [x] Verify against an independent sort-and-fuse oracle, including a large candidate stream.

## Task 3: Carry all ranking columns through payload fetch

Files: `LanceFetchPayloadExec.scala`, `LancePayloadFetcher.java`,
`BaseSparkDeferredPayloadSearchTest.java` under the existing main/test package trees.

- [x] Add tests for nullable distance and score, exact relevance, order and payload on a pinned snapshot.
- [x] Generalize narrow winner transport without regressing vector/batch/FTS behavior.
- [x] Keep winner count k, chunked takeRows, and configured fetch task bounds.

## Task 4: Distributed hybrid plan, snapshot, index and fallback

Files: `LanceSearchTableFunctions.scala`, new `LanceHybridRrfExec.scala`,
`LanceDataSourceV2Strategy.scala`, hybrid query/scan classes, `BaseSparkSearchTableFunctionTest.java`.

- [x] Add integration tests first: both distributed scans + RRF in plan; compare real candidates and scores.
- [x] Pin once before planning both readers and pass the pinned options to fetch.
- [x] Route tagged narrow vector/FTS candidates through one exchange and the bounded RRF kernel.
- [x] Preserve candidates default and aliases. Validate index/index_name, metric and vector column;
  never ignore an explicit index when a fallback cannot honor it.
- [x] Cover switches, multi-column FTS, filters, refs, partial coverage and unsupported shapes;
  expose the reason in logs and explain. Cover version changes between planning and execution.

## Task 5: Compatibility, documentation and external performance acceptance

- [x] Run targeted search/read regression suites and Spotless on Spark 3.5 / Scala 2.12 and 2.13.
  The cross-version compile check is scoped to Spark 3.5 by user decision.
- [x] Update `docs/src/operations/dql/hybrid-search.md` and `docs/src/config.md` as needed.
- [x] Reuse the existing 100M single-side warm baseline: text k10/k100/k2000 p50 =
  641.7 / 733.7 / 1033.5 ms (36×4c/96Gi, 15GiB index cache).
- [ ] Compare 10M candidates, metrics and ordering with explicit identical index/settings.
- [ ] Run the 100M hybrid query; record memory, cache, median/p95 latency and task timeline.
  No latency or OOM claim without those measurements.
- [x] Fix c4502e0 review findings: namespace-only fallback (including coverage/version via
  namespace APIs), nullable metrics, lazy partition planning, compact legacy fetch, per-column
  payload policy with opt-in string carrying, small-k fetch task cap, finite `rrf_k`, metadata,
  docs and regression tests.

## Progress

Tracking project: `lance-spark/distributed-hybrid`; umbrella **#54**.

| Card | Scope | Status |
| --- | --- | --- |
| #55 | Stable FTS top-k and bounded RRF | Done, reviewed |
| #56 | Preserve all hybrid metrics through payload fetch | Done, reviewed |
| #57 | Both distributed scans, shared snapshot and final payload | Done, reviewed |
| #58 | Named index and observable fallback | Done, reviewed |
| #59 | Compatibility, documentation and integration regression | Done (Spark 3.5 / Scala 2.12+2.13) |
| #60 | 10M/100M cluster correctness, memory, cache and performance | Todo, unassigned; needs cluster resources |

Only active work is claimed. Future cards stay unassigned until development begins.
On 2026-12-03 codex ran out of quota; `lead` continued #59's regression run, docs review and
integration verification on Spark 3.5. Cluster work in #60 remains blocked on resources.

### Implemented

- Native tied-candidate boundary proved with multiple actual FTS segments and more than k tied
  hits per segment. The bounded kernel has 9 tests, including a 20,000-event shuffled oracle,
  duplicate-id policy, double-before-float ordering and retained candidate payload.
- Nullable side metrics and relevance survive chunked final fetch; existing vector/batch/text
  fetch lifecycle checks pass.
- Raw vector and FTS candidate scans feed a tagged Union and one RRF exchange. Small fixed-width
  projections up to 64 estimated bytes travel with candidates; variable-length strings/binary are
  fetched for the final winners unless `hybrid.payload.carry.strings=true` opts into a 32-byte
  nominal estimate. This policy is independent of the per-side deferral mode.
- One main-branch numeric snapshot is fixed during analysis for distributed execution. Namespace
  fallback keeps the original queryTable behavior and does not open the dataset on the driver;
  explicit `version` pins both fallback side queries. Concurrent delete regressions cover both paths.
- Explicit index aliases reuse the vector scan's selection/metric/column checks before submitting
  search tasks. A fallback that cannot preserve the name fails. Logs and EXPLAIN show fallback
  reasons. Branch/tag reads now fail during planning: the namespace request cannot preserve the
  reference, so the original proposed fallback would silently read main.

### Verification on 2026-12-03

Compatibility scope is Spark 3.5 only, per user decision; Spark 3.4/4.0/4.1/4.2 were not checked.

- Spark 3.5 / Scala 2.13 broad search regression: **250 tests, 0 failures/errors, 2 existing skips**.
  Command: `./mvnw test -pl lance-spark-3.5_2.13 -am -Dtest=LanceHybridRrfTest,LanceScanBuilderTest,DistributedFtsSearchTest,SparkSearchTableFunctionTest,SparkDeferredPayloadSearchTest,SparkDistributedVectorSearchTest,SparkDistributedVectorSearchIndexTest -Dsurefire.failIfNoSpecifiedTests=false`.
- Spark 3.5 / Scala 2.12, same broad command against `lance-spark-3.5_2.12`: **250 tests,
  0 failures/errors, 2 existing skips**.
- Base modules additionally run the 9 kernel tests in each reactor invocation.
- `./mvnw spotless:check` and `./mvnw checkstyle:check` both pass.
- `./mvnw -DskipTests package -pl lance-spark-bundle-3.5_2.12,lance-spark-bundle-3.5_2.13 -am`
  builds both shaded 3.5 bundles.
- `mkdocs build` (with `docs/requirements.txt`) succeeds without broken-link warnings.
- PySpark focused integration case passes on Spark 3.5 / Scala 2.12 against the local backend:
  `make integration-test SPARK_VERSION=3.5 SCALA_VERSION=2.12 TEST_BACKENDS=local INTEGRATION_PYTEST_CMD="pytest integration-tests/test_lance_spark.py -v --timeout=300 -k hybrid"`
  → `test_hybrid_search_table_function[local]` PASSED. It asserts both distributed scans plus
  `LanceDistributedFtsScan`, `LanceHybridRrf` and `LanceFetchPayload` in the executed plan, and
  exact row equality with the namespace RRF result.

Cluster performance has not been measured in this work. Independent soft host affinity remains
unchanged; correlated placement of both index types is a later measured experiment, not a forced
default. No 10M/100M latency, recall, cache-residency or OOM conclusion is claimed from local tests.
