# Executor search affinity implementation plan

**Goal:** Assign vector and FTS index segments to executor IDs, including executors sharing one host, and group within each executor's reported task capacity. User approved this architecture in the chat and requested implementation plus a renewed hybrid review (card #62).

**Architecture:** A Scala bridge in Spark's namespace reads live executor identity and task-slot information and encodes Spark executor task locations. Segment affinity uses executor ID as identity; host only participates in location encoding. Grouping retains the existing native scan and top-C/RRF contracts, changing placement and group boundaries only. Both search paths use the same topology discovery and grouping semantics.

**Tech stack:** Scala 2.12/2.13, Spark 3.4–4.1, Java existing planner code, real Lance dataset tests, Maven wrapper.

## Decisions and alternatives

- Use executor-qualified TaskLocation rather than hostname preferences. Changing only the hash key would leave Spark unable to prefer the warmed JVM.
- Use active executor maxTasks rather than configured executor.cores or an application-wide count. Spark computes maxTasks using task CPU/resource requirements; capacity is an upper bound, not currently free capacity.
- Compare active status metadata with live block-manager registrations; missing metadata leaves a segment unpreferred rather than inventing four slots. Driver ID is excluded in a cluster; local mode's driver is the actual executor.
- Use stable rendezvous assignment by segment key and executorId. Host hash/modulo was rejected because it conflates processes and reshuffles ownership on topology changes. Cache-state directories/hard pinning are outside this change.
- Grouping implies affinity for both vector and FTS. Options and legacy aliases remain compatible. A new query discovers current executors; an already pinned scan keeps its partitions and snapshot, with Spark handling lost preferred executors.

## Tasks

- [x] 1. Add regressions proving same-host executors remain distinct, executor location is understood by Spark, assignment ignores host/order and changes only affected ownership on add/remove, and per-executor capacity caps groups. Run failing assertions before implementation.
- [x] 2. Implement Scala executor topology/location bridge and executor-ID assignment. Exercise local Spark task.cpus and driver-ID filtering, including unavailable topology.
- [x] 3. Replace host grouping and both scans' host/slot overrides with executor descriptors. Rename diagnostics to executor working set; retain fragment/segment coverage and native local top-C.
- [x] 4. Update existing placement/grouping tests to executor semantics. Add real Lance vector/FTS/hybrid regressions covering grouped results, narrow projection and same-host topology.
- [x] 5. Update config and search docs, documenting executor identity, advisory process locality, resource capacity, local mode and replan lifecycle. Avoid promising one scheduling wave or cache residency.
- [x] 6. Run Spotless and targeted Maven tests on Spark 3.5 Scala 2.12/2.13 and Spark 4.1 Scala 2.13. Re-review the complete hybrid pipeline and modified diff independently. Record remaining measured/unmeasured performance limits in this document and card #62.

## Verification commands

Use ./mvnw test -pl lance-spark-3.5_2.13 -am -Dtest=LanceSearchExecutorTest,SegmentAffinityTest,SegmentGroupingTest,LanceDistributedSearchScanTest,DistributedFtsSearchTest,SparkDistributedVectorSearchIndexTest,SparkSearchTableFunctionTest,SparkDeferredPayloadSearchTest -Dsurefire.failIfNoSpecifiedTests=false; repeat relevant suites for lance-spark-3.5_2.12 and lance-spark-4.1_2.13. Run ./mvnw spotless:check -pl lance-spark-base_2.12 and git diff --check.

The implementation was initially left uncommitted. On 2026-12-04 the user authorized merging the completed changes into dev and pushing origin/dev. Preserve earlier uncommitted review fixes. Cluster benchmarks are not available locally, so report behavioral evidence separately from performance hypotheses.

## Renewed hybrid logic analysis and independent review

Two independent read-only reviews covered the executor implementation and the complete hybrid path. No additional correctness blocker was found. Optional review feedback was addressed: the FTS grouping-implies-affinity regression now asserts group count at a one-slot capacity, and the obsolete zero-slot grouping test was removed (zero/missing capacity is tested at topology discovery).

### Data and scheduling flow

1. Hybrid resolves one numeric dataset snapshot. FTS coverage and vector selection validation do not freeze executor placement during analysis.
2. At partition planning, each branch obtains a fresh executor snapshot from live block-manager registrations and active, non-excluded status records with positive maxTasks. The driver ID is excluded in cluster mode and is the actual executor in local mode. Status lag or missing topology safely yields unplaced partitions without losing segments.
3. Stable rendezvous ownership is a function of segment key and executorId only. Same-host executors stay independent. Each executor's owned segments are split into nonempty groups within its reported task-slot capacity. Byte balancing remains vector-only; FTS balances segment count.
4. Native scans emit local top-C candidates; vector fragment fallbacks remain separate tasks. With Uv vector groups, Ut text groups and F flat units, merge input is bounded approximately by C*(Uv+Ut+F), while the global merger retains at most 2*C distinct candidates across sides. All global side ranks and RRF scores are assigned after the Union/exchange.
5. Narrow carried payload preserves row identity and nullable side metrics. Final winners fetch remaining payload from the pinned snapshot. The existing copy/Arrow lifetime and returned-row-ID checks remain in place. Executor placement does not change those invariants.

### Remaining limits and constructive next steps

| Priority | Code-established limit | Next measurement/change |
| --- | --- | --- |
| High | Each hybrid branch independently uses the executor capacity; together they compete for the same slots, native threads and catalog cache. maxTasks describes capacity, not a reservation or current free slots. | Measure per-branch wall time, native CPU/thread utilization, locality misses, P95/P99 under concurrent queries. Then evaluate a joint branch budget with measured vector/FTS cost shares. |
| High | Catalog/session index caches are shared within a JVM, but two indexes and other datasets compete for capacity. maxExecutorSegmentBytes sums known vector sizes only; it does not observe cache residency. | Record actual per-executor/backend hit/miss, eviction and remote bytes plus the joint vector+FTS working set before changing cache size or assignment. |
| Medium | Rendezvous is unweighted by executor capacity or segment cost. Grouping balances only within an owner; heterogeneous executors or unusually large segments can still cause skew. | Measure max task duration and assigned bytes per executor; evaluate stable capacity/cost weighting instead of shifting ownership according to transient free slots. |
| Medium | A single AllTuples reducer consumes every emitted candidate; payload is copied before candidate admission. | Measure shuffle bytes and reducer/GC time. Consider admission-before-copy and associative distinct per-side top-C only if merge cost is material. Intermediate local RRF ranks would not be equivalent. |
| Medium | Fetch parallelism is approximately one task per 256 winners; rank slices have no executor preference and do not represent physical row-ID ranges. | Measure fetch/open/I/O separately for small-k wide payload. Evaluate byte-aware task count and physical locality without changing output/ranking semantics. |
| Medium | Shared native catalog cache does not imply one shared Dataset handle: FTS and vector pass different namespace identities into DatasetLease. | Instrument opens/lease hits per branch; assess credential and namespace equivalence before considering any handle-key unification. Never weaken isolation merely to improve hits. |

### Tie-boundary contract

Native top-C can discard tied candidates before Spark sees them. The global row-ID tie-break only orders received candidates; it cannot recover omitted tied rows. Existing real multi-segment equivalence fixtures use distinct metrics. The hybrid documentation now states this boundary explicitly; the change does not claim identical tied membership or ANN recall across physical plans.

### Validation status

Initial regression reproduction: the old host implementation merged two colocated executor targets (expected 2, actual 1) and halved grouping capacity (expected 4, actual 2). Final validation commands and results are recorded below when complete. No production cluster benchmark was run and no latency speedup is claimed.

Final targeted results (2026-12-04):

| Module | Tests | Failures/errors | Skipped |
| --- | ---: | ---: | ---: |
| lance-spark-3.5_2.13 | 247 | 0 | 2 existing disabled structured-query cases |
| lance-spark-3.5_2.12 | 247 | 0 | 2 existing disabled structured-query cases |
| lance-spark-4.1_2.13 | 247 | 0 | 2 existing disabled structured-query cases |

Each reactor's base module additionally passed 13 selected Scala tests. Logs: `/tmp/lance-executor-35.log`, `/tmp/lance-executor-212.log`, `/tmp/lance-executor-41.log`. Scala 2.12's first validation caught two overlong log-message literals; both were wrapped and the full target rerun passed. Spotless and `git diff --check` passed. A real local Spark run verifies executor-qualified task placement and CPU-aware slots; colocated multi-executor topology is injected into real Lance planning/reader regressions, not measured on a production multi-JVM cluster. Earlier uncommitted review fixes remain in place. At the time of this initial validation, no commits or pushes had been made.


## Dev integration (2026-12-04)

The user authorized merging and publishing the completed changes. Source commits `906b0818`
(search review fixes) and `55038dcf` (executor affinity/grouping) were fast-forwarded into `dev`.
Fresh pre-push verification on Spark 3.5 Scala 2.12/2.13 and Spark 4.1 Scala 2.13 completed:
each target ran 247 tests with zero failures/errors and two existing skips; each base module
additionally passed 13 tests. Spotless and diff checks passed. Logs are
`/tmp/lance-merge-dev-35.log`, `/tmp/lance-merge-dev-212.log`, `/tmp/lance-merge-dev-41.log`
and `/tmp/lance-merge-dev-spotless.log`. Push destination is `origin/dev`.

The byte-partitioning improvement remains deferred based on the user's expectation of relatively
uniform segment sizes; no additional splitting algorithm or RRF architecture change is included.
