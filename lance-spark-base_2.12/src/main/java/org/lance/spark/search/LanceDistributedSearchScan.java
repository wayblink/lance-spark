/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lance.spark.search;

import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.index.Index;
import org.lance.index.IndexCriteria;
import org.lance.index.IndexDescription;
import org.lance.spark.LanceRef;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.internal.DatasetLease;
import org.lance.spark.internal.DatasetLeaseSettings;
import org.lance.spark.read.metric.LanceCustomMetrics;
import org.lance.spark.utils.FieldPathUtils;
import org.lance.spark.utils.Utils;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.metric.CustomMetric;
import org.apache.spark.sql.connector.metric.CustomTaskMetric;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/**
 * Plans a vector search as one Spark task per searchable unit of the dataset: one task per segment
 * of the vector index, plus one flat-KNN task per fragment no segment covers (unless {@code
 * fast_search} asked for indexed data only).
 *
 * <p>Each unit returns its own local top {@code k}; merging them into the global top {@code k} is
 * the caller's job - {@code LanceSearchTableFunctions} wraps this scan in a global sort and limit.
 * The merge sorts by the distance each unit reported, so a unit never needs to return more than
 * {@code k} rows: a row outside its local top {@code k} cannot enter the global top {@code k}.
 */
public class LanceDistributedSearchScan implements Scan, Batch, Serializable {
  private static final long serialVersionUID = -917364523098172364L;
  private static final Logger LOG = LoggerFactory.getLogger(LanceDistributedSearchScan.class);

  /** Must stay the field namespace execution defaults to; see vector-search.md. */
  private static final String DEFAULT_VECTOR_COLUMN = "vector";

  /** How many grouped tasks one host runs; the session's executor cores, else four. */
  static final String EXECUTOR_CORES_CONF = "spark.executor.cores";

  static final int DEFAULT_GROUPING_SLOTS = 4;

  private final StructType schema;
  private final LanceSearchQuery query;

  /**
   * Where the snapshot this scan plans on is published for the deferred payload fetch that runs
   * after the ranking. Driver-only; the fetch reads it after this scan planned its tasks.
   */
  private final LanceSearchVersionPin versionPin;

  /**
   * How a batch search is cut into native scans, resolved once on the driver so every task cuts it
   * the same way and an {@code EXPLAIN} can show the division. A single-vector search gets a
   * one-chunk plan, which the reader takes as "nothing to cut".
   */
  private final LanceBatchChunkPlan batchChunkPlan;

  private final String scanId = UUID.randomUUID().toString();
  private transient long driverPlanningTimeNs;
  private transient long driverIndexDiscoveryTimeNs;
  private transient boolean metadataCacheHit;
  private transient String resolvedSelection;

  /** Tests only: plan against this host list instead of the session's executors. */
  private transient List<String> affinityHostsOverride;

  /** Tests only: group into this many tasks per host instead of reading spark.executor.cores. */
  private transient Integer groupingSlotsOverride;

  /**
   * Planned once per scan. Spark builds a fresh {@code BatchScanExec} for every materialization of
   * the same logical plan, so replanning would pin a new dataset version each time: two actions on
   * one DataFrame could then read different versions. Driver-only, hence transient.
   */
  private transient InputPartition[] plannedPartitions;

  public LanceDistributedSearchScan(StructType schema, LanceSearchQuery query) {
    this(schema, query, new LanceSearchVersionPin());
  }

  public LanceDistributedSearchScan(
      StructType schema, LanceSearchQuery query, LanceSearchVersionPin versionPin) {
    Objects.requireNonNull(
        query.getReadOptions(), "query.readOptions is required for distributed search");
    this.schema = schema;
    this.query = query;
    this.versionPin = versionPin;
    this.batchChunkPlan = planBatchChunks(schema, query);
  }

  /**
   * The chunk plan of this scan. Pure arithmetic from the batch size, the vector dimension, {@code
   * k} and the scan's own row width: it needs no dataset, so the description can state it before
   * planning opens anything.
   */
  private static LanceBatchChunkPlan planBatchChunks(StructType schema, LanceSearchQuery query) {
    if (query == null || !query.isBatch()) {
      return LanceBatchChunkPlan.singleQuery();
    }
    return LanceBatchChunking.plan(
        query.getQueryCount(),
        query.getVectorDim(),
        query.getK() == null ? 0 : query.getK(),
        LanceBatchChunking.estimatedRowWidth(schema),
        LanceBatchChunking.fromActiveSession());
  }

  @Override
  public StructType readSchema() {
    return schema;
  }

  @Override
  public String description() {
    String selection =
        query.getDistanceType() == null
            ? ""
            : ", distance_type="
                + query.getDistanceType()
                + ", selection="
                + (resolvedSelection == null
                    ? "unique-metric-index-or-exact-flat"
                    : resolvedSelection);
    if (batchChunkPlan.isSingleChunk() && !query.isBatch()) {
      return "LanceDistributedSearchScan [scanId=" + scanId + selection + "]";
    }
    return "LanceDistributedSearchScan [scanId="
        + scanId
        + selection
        + ", "
        + batchChunkPlan.describe()
        + "]";
  }

  @Override
  public Batch toBatch() {
    return this;
  }

  /** Tests only: whether task partitions have already been planned and cached. */
  boolean hasPlannedPartitionsForTest() {
    return plannedPartitions != null;
  }

  /** Tests only: plans against {@code hosts} instead of the session's executors. */
  void pinToHostsForTest(List<String> hosts) {
    this.affinityHostsOverride = hosts == null ? null : new ArrayList<>(hosts);
    this.plannedPartitions = null;
  }

  /** Tests only: groups into {@code slots} tasks per host instead of spark.executor.cores. */
  void pinGroupingSlotsForTest(int slots) {
    this.groupingSlotsOverride = Math.max(1, slots);
    this.plannedPartitions = null;
  }

  @Override
  public PartitionReaderFactory createReaderFactory() {
    return new LanceDistributedSearchPartitionReaderFactory();
  }

  /**
   * The same per-task counters the read path reports, so a benchmark can attribute a wall-clock
   * difference to storage, to native search, or to neither (card #3089).
   */
  @Override
  public CustomMetric[] supportedCustomMetrics() {
    return LanceCustomMetrics.distributedSearchMetrics();
  }

  /** A snapshot only: reporting metrics must not trigger dataset or index I/O. */
  @Override
  public synchronized CustomTaskMetric[] reportDriverMetrics() {
    long planning = driverPlanningTimeNs;
    long discovery = driverIndexDiscoveryTimeNs;
    return new CustomTaskMetric[] {
      new CustomTaskMetric() {
        @Override
        public String name() {
          return LanceCustomMetrics.DRIVER_PLANNING_TIME_NS;
        }

        @Override
        public long value() {
          return planning;
        }
      },
      new CustomTaskMetric() {
        @Override
        public String name() {
          return LanceCustomMetrics.DRIVER_INDEX_DISCOVERY_TIME_NS;
        }

        @Override
        public long value() {
          return discovery;
        }
      }
    };
  }

  /**
   * Validates index/column/metric selection without planning or caching task partitions.
   *
   * <p>Hybrid planning uses this before it commits to distributed execution. Partition planning
   * must stay lazy until Spark schedules the scan, when executor hosts are visible; otherwise an
   * early {@code EXPLAIN} can freeze an empty affinity list for every later execution.
   */
  public void validateSelection() {
    try (Dataset dataset =
        Utils.openDatasetBuilder(query.getReadOptions())
            .initialStorageOptions(query.getInitialStorageOptions())
            .build()) {
      LanceRef pinnedRef = Utils.pinOpenedRef(dataset, query.getReadOptions().getRef());
      loadSnapshot(dataset, pinnedRef);
    }
  }

  @Override
  public synchronized InputPartition[] planInputPartitions() {
    if (plannedPartitions == null) {
      plannedPartitions = planPartitionsOnce();
    }
    return plannedPartitions.clone();
  }

  private InputPartition[] planPartitionsOnce() {
    long started = System.nanoTime();
    driverIndexDiscoveryTimeNs = 0L;
    boolean succeeded = false;
    try {
      InputPartition[] partitions = planPartitions();
      succeeded = true;
      return partitions;
    } finally {
      driverPlanningTimeNs = System.nanoTime() - started;
      try {
        LOG.info(
            "Lance distributed search planning: scanId={}, succeeded={}, planningTimeNs={}, "
                + "indexDiscoveryTimeNs={}",
            scanId,
            succeeded,
            driverPlanningTimeNs,
            driverIndexDiscoveryTimeNs);
      } catch (RuntimeException ignored) {
        // Diagnostics must not replace a successful result or the original planning failure.
      }
    }
  }

  /**
   * Plans the search units, reusing the version-scoped discovery an earlier query on this driver
   * already did when there is one.
   *
   * <p>Fragments, the selected vector index and its segments are fixed by the dataset version, so
   * they can answer a later query on that same version. On a hit the open remains - it is how a
   * "latest" request learns which version to plan - but the fragment listing and index discovery,
   * the two reads that make planning expensive on a large table, are skipped.
   */
  private InputPartition[] planPartitions() {
    Dataset dataset =
        Utils.openDatasetBuilder(query.getReadOptions())
            .initialStorageOptions(query.getInitialStorageOptions())
            .build();
    try {
      LanceRef pinnedRef = Utils.pinOpenedRef(dataset, query.getReadOptions().getRef());
      LanceSparkReadOptions pinnedOptions = query.getReadOptions().withRef(pinnedRef);
      PlanSnapshot snapshot = loadSnapshot(dataset, pinnedRef);
      if (snapshot.fragments.isEmpty()) {
        LOG.info("Lance distributed vector search: empty dataset, returning empty result");
        return new InputPartition[0];
      }

      boolean mixedPlan = !snapshot.liveSegments.isEmpty() && !snapshot.fallbackFragments.isEmpty();
      LanceSearchQuery resolvedQuery =
          query.toBuilder().vectorColumn(snapshot.column).readOptions(pinnedOptions).build();
      // Indexed tasks search with the index's metric when none is given, while flat tasks would
      // default to L2; the global merge needs both on the same metric.
      if ((resolvedQuery.getDistanceType() == null || resolvedQuery.getDistanceType().isEmpty())
          && mixedPlan) {
        if (snapshot.metric == null) {
          throw new IllegalArgumentException(
              "Cannot determine the distance metric for vector index '"
                  + snapshot.indexName
                  + "'; pass distance_type explicitly before mixing indexed and unindexed "
                  + "fragments");
        }
        resolvedQuery = resolvedQuery.toBuilder().distanceType(snapshot.metric).build();
      }
      // A quantized index reports quantized distances while a flat unit reports exact ones, and
      // the merge ranks them against each other. refine_factor makes an indexed unit re-score
      // against the original vectors, which is what knn_combined does - and it too only does it
      // for a mixed plan, so an all-indexed plan is left reporting what namespace would report.
      // A factor of 1 re-scores without enlarging the candidate set: the gate is presence, not
      // value.
      LanceSearchQuery indexedQuery =
          mixedPlan && resolvedQuery.getRefineFactor() == null
              ? resolvedQuery.toBuilder().refineFactor(1).build()
              : resolvedQuery;

      // Publish the pinned snapshot before planning the units: the deferred payload fetch opens
      // the dataset again and must land on this version, not on whatever is latest by then.
      if (versionPin != null) {
        versionPin.record(resolvedQuery.getReadOptions());
      }

      List<LanceDistributedSearchInputPartition> units =
          planUnits(
              indexedQuery,
              resolvedQuery,
              snapshot.liveSegments,
              snapshot.segmentBytes(),
              snapshot.fallbackFragments);

      long indexedCount = units.stream().filter(u -> !u.getIndexSegments().isEmpty()).count();
      logBatchChunking(resolvedQuery, units.size(), indexedCount);
      LOG.info(
          "Lance distributed vector search: scanId={}, column={}, indexName={}, units={} "
              + "(indexed={}, fallback={}), candidateK={}, metadataCacheHit={}",
          scanId,
          snapshot.column,
          snapshot.indexName == null ? "none" : snapshot.indexName,
          units.size(),
          indexedCount,
          units.size() - indexedCount,
          resolvedQuery.getK(),
          metadataCacheHit);

      return units.toArray(new InputPartition[0]);
    } finally {
      dataset.close();
    }
  }

  /** Loads and caches version-scoped discovery without creating task partitions. */
  private PlanSnapshot loadSnapshot(Dataset dataset, LanceRef pinnedRef) {
    SearchPlanCache<PlanSnapshot> cache = metadataCache();
    SearchPlanCache.Key key = cacheKey(pinnedRef);
    PlanSnapshot snapshot = cache == null ? null : cache.get(key);
    metadataCacheHit = snapshot != null;
    if (snapshot == null) {
      snapshot = discover(dataset);
      // A discovery that fell back to flat KNN because the index listing failed is not a fact
      // about this version: caching it would keep searching flat until eviction.
      if (cache != null && !snapshot.discoveryFailed) {
        cache.put(key, snapshot);
      }
    }
    resolvedSelection = snapshot.liveSegments.isEmpty() ? "exact-flat" : snapshot.indexName;
    if (snapshot.liveSegments.isEmpty()
        && !snapshot.fragments.isEmpty()
        && query.getDistanceType() != null
        && !Boolean.TRUE.equals(query.getBypassVectorIndex())
        && query.getIndexName() == null) {
      LOG.warn(
          "Vector search uses exact flat fallback: no usable index for distance_type '{}'; "
              + "snapshot={}, metadataCacheHit={}",
          query.getDistanceType(),
          pinnedRef,
          metadataCacheHit);
    }
    return snapshot;
  }

  /**
   * Everything planning shares with a later query on the same version: the fragments that exist,
   * the index that was selected with its live segments, and the column and metric the units were
   * built with.
   */
  static final class PlanSnapshot {
    private final Set<Integer> fragments;
    private final List<UUID> liveSegments;
    private final Map<UUID, Long> segmentBytes;
    private final Set<Integer> fallbackFragments;
    private final String column;
    private final String indexName;
    private final String metric;
    private final boolean discoveryFailed;

    PlanSnapshot(
        Set<Integer> fragments,
        List<UUID> liveSegments,
        Map<UUID, Long> segmentBytes,
        Set<Integer> fallbackFragments,
        String column,
        String indexName,
        String metric,
        boolean discoveryFailed) {
      this.fragments = Collections.unmodifiableSet(new HashSet<>(fragments));
      this.liveSegments = Collections.unmodifiableList(new ArrayList<>(liveSegments));
      this.segmentBytes = Collections.unmodifiableMap(new HashMap<>(segmentBytes));
      this.fallbackFragments = Collections.unmodifiableSet(new TreeSet<>(fallbackFragments));
      this.column = column;
      this.indexName = indexName;
      this.metric = metric;
      this.discoveryFailed = discoveryFailed;
    }

    /**
     * Bytes each live segment holds, as the index metadata reports them. Grouping uses them to
     * balance a host's chunks by size; a missing entry means the size was not reported.
     */
    Map<UUID, Long> segmentBytes() {
      return segmentBytes;
    }
  }

  /**
   * Reads the version-scoped planning metadata from the dataset: its fragments, the vector index
   * selected for this query, the live segments, and the column and metric to search them with.
   */
  private PlanSnapshot discover(Dataset dataset) {
    Set<Integer> existingFragments = new HashSet<>();
    for (Fragment fragment : dataset.getFragments()) {
      existingFragments.add(fragment.getId());
    }
    if (existingFragments.isEmpty()) {
      // An empty dataset plans no units. Return before discovery, so an empty table cannot start
      // depending on whether its (absent) index can be listed.
      return new PlanSnapshot(
          existingFragments,
          Collections.emptyList(),
          Collections.emptyMap(),
          Collections.emptySet(),
          resolveVectorColumn(),
          null,
          null,
          false);
    }

    boolean fastSearch = Boolean.TRUE.equals(query.getFastSearch());
    boolean bypassVectorIndex = Boolean.TRUE.equals(query.getBypassVectorIndex());
    String requestedIndex = query.getIndexName();
    if (requestedIndex != null && requestedIndex.isEmpty()) {
      // An empty name is a mistake, not "no name": treating it as absent would run some other
      // index while the caller believes they picked one.
      throw new IllegalArgumentException(
          "index must name a vector index; an empty name cannot select one");
    }
    boolean[] discoveryFailed = new boolean[] {false};
    long discoveryStart = System.nanoTime();
    NamedVectorIndex namedIndex;
    String column;
    Optional<VectorIndexInfo> vectorIndex;
    try {
      namedIndex =
          requestedIndex != null
              ? resolveNamedVectorIndex(dataset, requestedIndex, query.getVectorColumn())
              : null;
      // A named index decides the column, even when the search bypasses the index: the caller
      // named an index, so the column it was built on is the one they mean.
      column = namedIndex != null ? namedIndex.column : resolveVectorColumn();
      if (namedIndex != null && bypassVectorIndex) {
        // bypass_vector_index means "do not search an index"; naming one is not a conflict worth
        // failing on, but it must not look as if the named index was used.
        LOG.warn("Ignoring index {} because bypass_vector_index=true", requestedIndex);
      }
      vectorIndex =
          bypassVectorIndex
              ? Optional.empty()
              : selectVectorIndex(
                  dataset,
                  column,
                  query.getDistanceType(),
                  fastSearch,
                  namedIndex == null ? null : namedIndex.description,
                  namedIndex == null ? null : namedIndex.allIndices,
                  discoveryFailed);
    } finally {
      driverIndexDiscoveryTimeNs = System.nanoTime() - discoveryStart;
    }

    // A segment whose fragments are all gone (compaction, deletion) is stale: no unit for it.
    Set<Integer> fallbackFragments = new TreeSet<>(existingFragments);
    List<UUID> liveSegments = new ArrayList<>();
    Map<UUID, Long> segmentBytes = new HashMap<>();
    if (vectorIndex.isPresent()) {
      for (VectorIndexSegment segment : vectorIndex.get().getSegments()) {
        fallbackFragments.removeAll(segment.getFragmentIds());
        if (!Collections.disjoint(segment.getFragmentIds(), existingFragments)) {
          liveSegments.add(segment.getUuid());
          if (segment.getSizeBytes() > 0L) {
            segmentBytes.put(segment.getUuid(), segment.getSizeBytes());
          }
        }
      }
    }
    if (fastSearch) {
      fallbackFragments.clear();
    }

    return new PlanSnapshot(
        existingFragments,
        liveSegments,
        segmentBytes,
        fallbackFragments,
        column,
        vectorIndex.map(VectorIndexInfo::getIndexName).orElse(null),
        vectorIndex.map(info -> info.getMetric().orElse(null)).orElse(null),
        discoveryFailed[0]);
  }

  /** The planning cache, configured from the active session, or null when it is switched off. */
  private SearchPlanCache<PlanSnapshot> metadataCache() {
    int entries = 0;
    try {
      SparkSession spark = planningSession();
      if (spark != null) {
        entries = SearchPlanCache.effectiveEntries(spark);
      }
    } catch (RuntimeException e) {
      LOG.warn(
          "Lance search metadata cache disabled: invalid cache configuration ({})", e.getMessage());
    }
    METADATA_CACHE.configure(entries);
    return entries > 0 ? METADATA_CACHE : null;
  }

  /**
   * The cache key: the resolved table, the pinned snapshot it was planned on, and every request
   * knob that can select a different index, column or metric.
   */
  private SearchPlanCache.Key cacheKey(LanceRef pinnedRef) {
    LanceSparkReadOptions options = query.getReadOptions();
    // The namespace identity is part of the resource: a table id is only unique inside one
    // namespace root, so two tables with the same id must not answer each other's plan.
    String resource =
        DatasetLease.identityDigest(
                options, query.getNamespaceImpl(), query.getNamespaceProperties())
            + ";"
            + DatasetLease.resourceIdentity(options);
    String knobs =
        "column="
            + query.getVectorColumn()
            + ";index="
            + query.getIndexName()
            + ";metric="
            + query.getDistanceType()
            + ";fast="
            + query.getFastSearch()
            + ";bypass="
            + query.getBypassVectorIndex();
    return SearchPlanCache.Key.of(resource, pinnedRef.toString(), knobs);
  }

  /** The process-wide driver cache; a new scan reuses what an earlier query on this version did. */
  private static final SearchPlanCache<PlanSnapshot> METADATA_CACHE =
      new SearchPlanCache<>(SearchPlanCache.DEFAULT_ENTRIES);

  /** Exposed so tests can start from an empty cache and read the hit counters. */
  static SearchPlanCache<PlanSnapshot> metadataCacheForTest() {
    return METADATA_CACHE;
  }

  private List<LanceDistributedSearchInputPartition> planUnits(
      LanceSearchQuery indexedQuery,
      LanceSearchQuery fallbackQuery,
      List<UUID> liveSegments,
      Map<UUID, Long> segmentBytes,
      Set<Integer> fallbackFragments) {
    List<LanceDistributedSearchInputPartition> units = new ArrayList<>();
    DatasetLeaseSettings leaseSettings = DatasetLeaseSettings.fromActiveSession();
    List<String> hosts = preferredHosts();
    boolean grouped = shouldGroupSegments(indexedQuery, liveSegments, hosts);
    if (!grouped) {
      LOG.info(
          "Distributed vector search keeps one task per segment: hosts={}, segments={}, batch={}, "
              + "groupingEnabled={}",
          hosts.size(),
          liveSegments.size(),
          indexedQuery.isBatch(),
          groupingEnabled());
    }
    if (grouped) {
      units.addAll(
          groupedIndexUnits(indexedQuery, liveSegments, segmentBytes, hosts, leaseSettings));
    } else {
      for (UUID segmentUuid : liveSegments) {
        units.add(
            LanceDistributedSearchInputPartition.forIndexSegment(
                    schema, indexedQuery, segmentUuid, batchChunkPlan, scanId, leaseSettings)
                .withPreferredHosts(SegmentAffinity.preferredHost(segmentUuid.toString(), hosts)));
      }
    }
    for (Integer fragmentId : fallbackFragments) {
      units.add(
          LanceDistributedSearchInputPartition.forFragment(
                  schema, fallbackQuery, fragmentId, batchChunkPlan, scanId, leaseSettings)
              .withPreferredHosts(SegmentAffinity.preferredHost("fragment-" + fragmentId, hosts)));
    }
    return units;
  }

  /**
   * Whether a host's segments should be rolled into one task per executor core.
   *
   * <p>Grouping is a placement fix, not a batching one: affinity pins each segment to a host, but
   * Spark only honours that while the host has a free slot, so a table with more segments per host
   * than cores runs part of the index cold on another executor. Rolling a host's segments into
   * {@code min(cores, segments)} chunks reduces task count while preserving preferred hosts.
   * Available slots and actual placement remain subject to Spark scheduling. A batch search already
   * shares one scan across its queries and cuts it for memory, so it keeps the segment-per-task
   * shape.
   */
  private boolean shouldGroupSegments(
      LanceSearchQuery indexedQuery, List<UUID> liveSegments, List<String> hosts) {
    return !hosts.isEmpty()
        && liveSegments.size() > 1
        && !indexedQuery.isBatch()
        && groupingEnabled();
  }

  /** One indexed unit per (host, core) chunk of that host's segments. */
  private List<LanceDistributedSearchInputPartition> groupedIndexUnits(
      LanceSearchQuery indexedQuery,
      List<UUID> liveSegments,
      Map<UUID, Long> segmentBytes,
      List<String> hosts,
      DatasetLeaseSettings leaseSettings) {
    List<SegmentGrouping.Segment> segments = new ArrayList<>(liveSegments.size());
    for (UUID segmentUuid : liveSegments) {
      // The vector path scopes a unit by segment UUID alone; fragments are FTS's part of a group.
      segments.add(new SegmentGrouping.Segment(segmentUuid, Collections.emptyList()));
    }
    int slots = groupingSlots();
    List<SegmentGrouping.Group> groups =
        SegmentGrouping.byHost(segments, hosts, slots, segmentBytes);
    List<LanceDistributedSearchInputPartition> units = new ArrayList<>(groups.size());
    for (SegmentGrouping.Group group : groups) {
      units.add(
          LanceDistributedSearchInputPartition.forIndexSegments(
                  schema, indexedQuery, group.segmentUuids(), batchChunkPlan, scanId, leaseSettings)
              .withPreferredHosts(new String[] {group.host()}));
    }
    logGroupingCoverage(
        liveSegments.size(),
        groups.size(),
        slots,
        hosts.size(),
        maxHostBytes(groups, segmentBytes));
    return units;
  }

  /** Largest planned host working set, independent of how many tasks split its segments. */
  static long maxHostBytes(List<SegmentGrouping.Group> groups, Map<UUID, Long> segmentBytes) {
    Map<String, Long> hostBytes = new HashMap<>();
    for (SegmentGrouping.Group group : groups) {
      long groupBytes = 0L;
      for (UUID segmentUuid : group.segmentUuids()) {
        groupBytes += segmentBytes.getOrDefault(segmentUuid, 0L);
      }
      hostBytes.merge(group.host(), groupBytes, Long::sum);
    }
    return hostBytes.values().stream().mapToLong(Long::longValue).max().orElse(0L);
  }

  /** Whether grouping is switched on, read from the active session like the affinity switch. */
  private boolean groupingEnabled() {
    SparkSession spark = planningSession();
    if (spark == null) {
      LOG.warn("Distributed vector search cannot read the grouping switch without a session");
      return false;
    }
    return SegmentAffinity.groupingEnabled(spark);
  }

  /**
   * The index cache budget lance-core will run with, when this process carries it. The
   * executor-side budget is the environment's {@code LANCE_INDEX_CACHE_SIZE}; the driver usually
   * has it too, and when it does not the coverage line omits the ratio rather than guessing one.
   */
  static long indexCacheBudgetBytes() {
    String configured = System.getenv("LANCE_INDEX_CACHE_SIZE");
    if (configured == null || configured.trim().isEmpty()) {
      return 0L;
    }
    try {
      return Math.max(0L, Long.parseLong(configured.trim()));
    } catch (NumberFormatException e) {
      LOG.debug("Unparsable LANCE_INDEX_CACHE_SIZE '{}': {}", configured, e.getMessage());
      return 0L;
    }
  }

  /**
   * One line per grouped plan: the chunks one host got at most, their bytes, and whether that fits
   * the index cache budget. This is the coverage evidence iceberg-index's placement planner
   * reports, and the first thing to read when a grouped round is still slow: a host whose working
   * set exceeds its budget evicts segments between queries, so grouping cannot make it warm.
   */
  private void logGroupingCoverage(
      int segments, int units, int slotsPerHost, int hosts, long maxHostBytes) {
    long budget = indexCacheBudgetBytes();
    if (budget <= 0L) {
      LOG.info(
          "Lance distributed vector search grouping: scanId={}, segments={}, units={}, "
              + "slotsPerHost={}, hosts={}, maxHostBytes={}, cacheBudgetBytes=unknown",
          scanId,
          segments,
          units,
          slotsPerHost,
          hosts,
          maxHostBytes);
      return;
    }
    LOG.info(
        "Lance distributed vector search grouping: scanId={}, segments={}, units={}, "
            + "slotsPerHost={}, hosts={}, maxHostBytes={}, cacheBudgetBytes={}, coverage={}",
        scanId,
        segments,
        units,
        slotsPerHost,
        hosts,
        maxHostBytes,
        budget,
        String.format(Locale.ROOT, "%.2f", (double) maxHostBytes / (double) budget));
    if (maxHostBytes > budget) {
      LOG.warn(
          "Lance distributed vector search grouping: a host's segments hold {} bytes but the index "
              + "cache budget is {} bytes, so its segments cannot all stay resident; expect cold "
              + "reads between queries",
          maxHostBytes,
          budget);
    }
  }

  /**
   * How many grouped tasks one host should run: its executor cores, or four when the session does
   * not say. Grouping needs the number to be at least one; a larger budget than the host's segment
   * count simply yields one task per segment.
   */
  int groupingSlots() {
    if (groupingSlotsOverride != null) {
      return Math.max(1, groupingSlotsOverride);
    }
    try {
      SparkSession spark = planningSession();
      if (spark == null) {
        return DEFAULT_GROUPING_SLOTS;
      }
      String cores =
          spark.conf().get(EXECUTOR_CORES_CONF, String.valueOf(DEFAULT_GROUPING_SLOTS)).trim();
      return Math.max(1, Integer.parseInt(cores));
    } catch (RuntimeException e) {
      return DEFAULT_GROUPING_SLOTS;
    }
  }

  /** Hosts to pin units to, or none when affinity is off or no executor is visible yet. */
  private List<String> preferredHosts() {
    if (affinityHostsOverride != null) {
      return affinityHostsOverride;
    }
    SparkSession spark = planningSession();
    if (spark == null) {
      // Planning can run on a thread that never bound a session; silently dropping the placement
      // would turn grouping off without saying so.
      LOG.warn("Distributed vector search plans without an active session: units are unplaced");
      return Collections.emptyList();
    }
    try {
      // Grouping is affinity plus a chunk budget: it cannot place a task without the host. Asking
      // for grouping and then doing nothing because the separate affinity switch is off is the one
      // outcome a caller cannot see, so grouping implies affinity.
      if (!SegmentAffinity.enabled(spark) && !groupingEnabled()) {
        LOG.info(
            "Distributed vector search plans unplaced: neither segment affinity nor segment "
                + "grouping is on");
        return Collections.emptyList();
      }
      List<String> hosts = SegmentAffinity.executorHosts(spark.sparkContext());
      if (hosts.isEmpty()) {
        LOG.warn("Distributed vector search plans unplaced: no executor host is visible yet");
      }
      return hosts;
    } catch (RuntimeException e) {
      LOG.warn("Distributed vector search plans unplaced: cannot resolve executor hosts", e);
      return Collections.emptyList();
    }
  }

  /**
   * The session planning should read its conf and SparkContext from. {@code active()} is a thread
   * local and returns nothing when Spark itself drives the call, so fall back to the default
   * session instead of silently planning unplaced.
   */
  private static SparkSession planningSession() {
    return Utils.getActiveOrDefaultSparkSession();
  }

  /**
   * States how the batch is cut, and the two numbers a reader of the log needs to judge it: the
   * worst-case rows in flight (`units x chunkQueries x k`) and the query matrix, which chunking
   * cannot shrink because every task needs every query vector.
   */
  private void logBatchChunking(LanceSearchQuery scanQuery, int units, long indexedUnits) {
    if (!scanQuery.isBatch()) {
      return;
    }
    long k = scanQuery.getK() == null ? 0 : scanQuery.getK();
    long rowsInFlight = units * (long) batchChunkPlan.chunkQueries() * k;
    LOG.info(
        "Lance distributed batch search: scanId={}, {}, units={} (indexed={}, fallback={}), "
            + "worstCaseRowsInFlight={}",
        scanId,
        batchChunkPlan.describe(),
        units,
        indexedUnits,
        units - indexedUnits,
        rowsInFlight);
    if (!batchChunkPlan.isSingleChunk()) {
      LOG.info(
          "Lance distributed batch search chunking: scanId={}, queriesPerNativeScan={}, "
              + "nativeScansPerTask={}, estimatedBytesPerNativeScan={}",
          scanId,
          batchChunkPlan.chunkQueries(),
          batchChunkPlan.chunks(),
          batchChunkPlan.estimatedBytesPerChunk());
    }
    if (batchChunkPlan.exceededBudget()) {
      LOG.warn(
          "Lance distributed batch search: scanId={}, {} queries per native scan is above "
              + "{} because {} is {}; chunking cannot make a chunk smaller than that floor, so "
              + "the working set per scan is about {} bytes",
          scanId,
          batchChunkPlan.chunkQueries(),
          LanceBatchChunking.BudgetBytesConf(),
          LanceBatchChunking.MinQueriesConf(),
          batchChunkPlan.perQueryBytes(),
          batchChunkPlan.estimatedBytesPerChunk());
    }
    if (!batchChunkPlan.isSingleChunk()
        && batchChunkPlan.estimatedMatrixBytes() > batchChunkPlan.estimatedBytesPerChunk()) {
      // Chunking bounds one scan, never the query matrix: each task receives all N vectors.
      LOG.info(
          "Lance distributed batch search: scanId={}, queryMatrixBytes={} is carried whole by "
              + "every task; only the per-scan working set is chunked",
          scanId,
          batchChunkPlan.estimatedMatrixBytes());
    }
  }

  private String resolveVectorColumn() {
    String declared = query.getVectorColumn();
    if (declared != null && !declared.isEmpty()) {
      return declared;
    }
    return DEFAULT_VECTOR_COLUMN;
  }

  /** A named vector index, the column it indexes, and the listing it was found in. */
  private static final class NamedVectorIndex {
    private final IndexDescription description;
    private final String column;
    private final List<IndexDescription> allIndices;

    NamedVectorIndex(
        IndexDescription description, String column, List<IndexDescription> allIndices) {
      this.description = description;
      this.column = column;
      this.allIndices = allIndices;
    }
  }

  /**
   * The index the user named, or a failure that lists what can be named instead.
   *
   * <p>Deliberately never falls back: a name that does not resolve is a mistake in the query, and
   * searching some other index silently is how a benchmark measures the wrong thing.
   *
   * <p>The listing is returned to the caller so selection reuses it. Index discovery reads more
   * than names - on a large table the vector statistics it loads are the expensive part - so
   * listing twice per query would double a cost that has already been enough to OOM a driver.
   */
  private static NamedVectorIndex resolveNamedVectorIndex(
      Dataset dataset, String requestedIndex, String declaredColumn) {
    List<IndexDescription> indices;
    try {
      indices = dataset.describeIndices(new IndexCriteria.Builder().build());
    } catch (Exception e) {
      throw new IllegalStateException(
          "Cannot resolve vector index '" + requestedIndex + "': index discovery failed", e);
    }

    IndexDescription named = null;
    List<String> available = new ArrayList<>();
    for (IndexDescription idx : indices) {
      if (!isVectorIndex(idx)) {
        continue;
      }
      available.add(idx.getName());
      if (idx.getName().equals(requestedIndex)) {
        named = idx;
      }
    }
    if (named == null) {
      Collections.sort(available);
      throw new IllegalArgumentException(
          "Vector index '"
              + requestedIndex
              + "' does not exist"
              + (available.isEmpty()
                  ? "; the table has no vector indexes"
                  : ". Available vector indexes: " + String.join(", ", available)));
    }

    String indexColumn = columnOfIndex(dataset, named);
    if (declaredColumn != null
        && !declaredColumn.isEmpty()
        && !sameVectorColumn(declaredColumn, indexColumn)) {
      throw new IllegalArgumentException(
          "vector_column '"
              + declaredColumn
              + "' does not match vector index '"
              + requestedIndex
              + "', which is built on '"
              + indexColumn
              + "'");
    }
    return new NamedVectorIndex(named, indexColumn, indices);
  }

  /**
   * Whether the caller's {@code vector_column} names the same field as the canonical path an index
   * was built on.
   *
   * <p>Compared as parsed paths, not as strings: {@link FieldPathUtils#canonicalPath} quotes a part
   * only when it has to, so a column whose name contains a hyphen has the canonical form {@code
   * `my-vec`} while a caller may legitimately write {@code my-vec}.
   */
  static boolean sameVectorColumn(String declared, String canonical) {
    try {
      return FieldPathUtils.parseCanonicalPath(declared)
          .equals(FieldPathUtils.parseCanonicalPath(canonical));
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  /** The column a vector index was built on, as the canonical path the scan needs. */
  private static String columnOfIndex(Dataset dataset, IndexDescription index) {
    List<Integer> fieldIds = index.getFieldIds();
    if (fieldIds == null || fieldIds.isEmpty()) {
      throw new IllegalArgumentException(
          "Vector index '" + index.getName() + "' does not record the column it indexes");
    }
    String column = FieldPathUtils.pathByFieldId(dataset.getLanceSchema(), fieldIds.get(0));
    if (column == null || column.isEmpty()) {
      throw new IllegalArgumentException(
          "Cannot resolve the column of vector index '"
              + index.getName()
              + "': field id "
              + fieldIds.get(0)
              + " is not in the dataset schema");
    }
    return column;
  }

  private static Optional<VectorIndexInfo> selectVectorIndex(
      Dataset dataset,
      String column,
      String requestedMetric,
      boolean fastSearch,
      IndexDescription namedIndex,
      List<IndexDescription> knownIndices,
      boolean[] discoveryFailed) {
    List<IndexDescription> indices;
    if (knownIndices != null) {
      // The named path already listed the indexes; asking the dataset again would read the same
      // statistics twice.
      indices = knownIndices;
    } else {
      try {
        indices = dataset.describeIndices(new IndexCriteria.Builder().build());
      } catch (Exception e) {
        discoveryFailed[0] = true;
        failFastSearchWhenIndexDiscoveryFails(fastSearch, e);
        LOG.warn("describeIndices failed, falling back to flat search: {}", e.getMessage());
        return Optional.empty();
      }
    }

    // A column can carry several vector indexes. Without an explicit name that is ambiguous,
    // rather than an invitation to pick whichever index happens to come first.
    Optional<IndexDescription> selected =
        namedIndex != null
            ? Optional.of(namedIndex)
            : VectorIndexSelection.selectIndexOnColumn(
                dataset, indices, column, requestedMetric, false);
    if (!selected.isPresent() && fastSearch) {
      throw new IllegalArgumentException(
          "fast_search cannot use a vector index on column '"
              + column
              + "' with distance_type '"
              + requestedMetric
              + "': no matching index exists");
    }
    if (!selected.isPresent()) {
      return Optional.empty();
    }
    IndexDescription idx = selected.get();

    String normalizedRequested = LanceSearchQuery.canonicalizeDistanceType(requestedMetric);
    Optional<String> indexMetric = VectorIndexSelection.resolveIndexMetric(dataset, idx);
    VectorIndexSelection.requireCompatibleMetric(idx, normalizedRequested, indexMetric, fastSearch);

    List<VectorIndexSegment> segments = new ArrayList<>();
    for (Index segment : idx.getSegments()) {
      segments.add(
          new VectorIndexSegment(
              segment.uuid(),
              requireFragmentCoverage(idx.getName(), segment.fragments()),
              segment.getSizeBytes().orElse(0L)));
    }
    return Optional.of(new VectorIndexInfo(idx.getName(), segments, indexMetric));
  }

  static Set<String> indexMetricTypes(Map<String, Object> statistics) {
    return VectorIndexSelection.indexMetricTypes(statistics);
  }

  /** An explicit metric needs a resolved, equal index metric; omission accepts any index. */
  static boolean indexMetricIsUsable(String requested, Optional<String> indexMetric) {
    return VectorIndexSelection.indexMetricIsUsable(requested, indexMetric);
  }

  /**
   * Splitting a search into indexed and flat units needs to know which fragments each index segment
   * covers. Indices written before Lance 0.8 did not persist that bitmap, and lance-core refuses
   * the same plan for the same reason - {@code Dataset::unindexed_fragments} in
   * rust/lance/src/index.rs returns "Please upgrade lance to 0.8+ to use this function" - so
   * namespace execution fails on these datasets too.
   */
  static Set<Integer> requireFragmentCoverage(
      String indexName, Optional<List<Integer>> fragmentIds) {
    return fragmentIds
        .map(ids -> (Set<Integer>) new HashSet<>(ids))
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Vector index '"
                        + indexName
                        + "' has a segment without a fragment bitmap; please upgrade the dataset "
                        + "to Lance 0.8+ to search it"));
  }

  static void failFastSearchWhenIndexDiscoveryFails(boolean fastSearch, Exception cause) {
    if (fastSearch) {
      throw new IllegalStateException(
          "fast_search cannot continue because vector index discovery failed", cause);
    }
  }

  static boolean isVectorIndexTypeUrl(String typeUrl) {
    return VectorIndexSelection.isVectorIndexTypeUrl(typeUrl);
  }

  private static boolean isVectorIndex(IndexDescription idx) {
    return VectorIndexSelection.isVectorIndex(idx);
  }

  /** Lightweight view of a vector index for planning. */
  private static final class VectorIndexInfo {
    private final String indexName;
    private final List<VectorIndexSegment> segments;
    private final Optional<String> metric;

    VectorIndexInfo(String indexName, List<VectorIndexSegment> segments, Optional<String> metric) {
      this.indexName = indexName;
      this.segments = Collections.unmodifiableList(new ArrayList<>(segments));
      this.metric = metric;
    }

    String getIndexName() {
      return indexName;
    }

    List<VectorIndexSegment> getSegments() {
      return segments;
    }

    Optional<String> getMetric() {
      return metric;
    }
  }

  /** One physical segment of a vector index. */
  private static final class VectorIndexSegment {
    private final UUID uuid;
    private final Set<Integer> fragmentIds;
    private final long sizeBytes;

    VectorIndexSegment(UUID uuid, Set<Integer> fragmentIds, long sizeBytes) {
      this.uuid = uuid;
      this.fragmentIds = Collections.unmodifiableSet(new HashSet<>(fragmentIds));
      this.sizeBytes = Math.max(0L, sizeBytes);
    }

    UUID getUuid() {
      return uuid;
    }

    Set<Integer> getFragmentIds() {
      return fragmentIds;
    }

    /** The bytes this segment holds, or zero when the index metadata does not report a size. */
    long getSizeBytes() {
      return sizeBytes;
    }
  }
}
