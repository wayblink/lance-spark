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
import org.lance.ipc.FullTextQuery;
import org.lance.spark.LanceConstant;
import org.lance.spark.LanceRef;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.internal.DatasetLeaseSettings;
import org.lance.spark.read.metric.LanceCustomMetrics;
import org.lance.spark.utils.Utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.metric.CustomMetric;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Runs a full-text match as one Spark task per FTS index segment.
 *
 * <p>The namespace {@code queryTable} path answers a text query in a single task, which leaves the
 * work sequential and gives the executor's index cache one open per segment to pay for. This scan
 * plans one partition per committed segment, hands each task the fragment scope and the corpus-wide
 * statistics the driver computed once, and lets Spark merge the per-segment top-k. The scores are
 * therefore identical to a scan over the whole index.
 *
 * <p>With {@code spark.sql.lance.search.fts.grouping.enabled} the scan plans the segments host by
 * host instead, at most one task per executor core, and each task searches its chunk of the host's
 * segments in one native scan.
 */
public class LanceDistributedFtsScan implements Scan, Batch {
  private static final long serialVersionUID = -2982129340073669543L;
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Logger LOG = LoggerFactory.getLogger(LanceDistributedFtsScan.class);
  private static final long NANOS_PER_MILLI = 1_000_000L;

  /** The Spark conf that states how many FTS tasks one host should run at a time. */
  static final String EXECUTOR_CORES_CONF = "spark.executor.cores";

  static final int DEFAULT_EXECUTOR_CORES = 4;

  private final StructType schema;
  private final LanceSparkReadOptions readOptions;
  private final Map<String, String> initialStorageOptions;
  private final String fullTextQueryJson;
  private final String column;
  private final String queryText;
  private final int limit;
  private final List<String> outputColumns;
  // Resolved on the driver when the plan is built, so planning and every task agree on the switch
  // and a task never reads the SQL conf on an executor.
  private final boolean profileEnabled;

  /**
   * The hosts segments are pinned to instead of the executors the session reports; {@code null}
   * means "ask the session". Package-private so a test can plan placement without a cluster.
   */
  private List<String> affinityHostsOverride;

  /** Slots per host the grouping uses; {@code null} means "ask the session's executor cores". */
  private Integer groupingSlotsOverride;

  /**
   * Where planning publishes the snapshot it pinned, for the deferred payload fetch that runs after
   * the ranking; {@code null} when the caller does not defer. Driver-only: planning happens on the
   * driver, and the fetch reads the pin there before it ships row ids to its tasks.
   */
  private LanceSearchVersionPin versionPin;

  public LanceDistributedFtsScan(
      StructType schema,
      LanceSparkReadOptions readOptions,
      Map<String, String> initialStorageOptions,
      FullTextQuery.MatchQuery query,
      int limit) {
    this.schema = schema;
    this.readOptions = readOptions;
    this.initialStorageOptions =
        initialStorageOptions == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new HashMap<>(initialStorageOptions));
    this.fullTextQueryJson = org.lance.spark.utils.FullTextQueryUtils.fullTextQueryToString(query);
    this.column = query.getColumn();
    this.queryText = query.getQueryText();
    this.limit = limit;
    this.outputColumns = outputColumns(schema);
    this.profileEnabled = DistributedFtsSettings.profileEnabled();
  }

  /**
   * Resolves coverage and the version together, before choosing a distributed or deferred plan.
   * Storage, authentication and corrupt-index failures propagate; only reported partial coverage is
   * an eligibility decision.
   */
  public static Coverage coverage(
      LanceSparkReadOptions options, Map<String, String> storageOptions, String column) {
    try (Dataset dataset =
        Utils.openDatasetBuilder(options).initialStorageOptions(storageOptions).build()) {
      return coverage(dataset, options, column);
    }
  }

  /** Reuses the scan builder's open handle; the caller owns it. */
  public static Coverage coverage(Dataset dataset, LanceSparkReadOptions options, String column) {
    try {
      LanceSparkReadOptions pinned = options.withRef(Utils.pinOpenedRef(dataset, options.getRef()));
      if (dataset.getFragments().isEmpty()) {
        return new Coverage(pinned, true, "the table is empty (no fragments to cover)");
      }
      long version = dataset.getVersion().getId();
      String json =
          FtsPlanCache.segments(
              pinned.getDatasetUri(), version, column, () -> dataset.ftsIndexSegments(column));
      JsonNode root = MAPPER.readTree(json);
      if (root == null
          || !root.path("totalFragments").isIntegralNumber()
          || !root.path("coveredFragments").isIntegralNumber()
          || !root.path("segments").isArray()) {
        throw new IllegalStateException("Invalid FTS segment coverage description for " + column);
      }
      int total = root.path("totalFragments").asInt();
      int covered = root.path("coveredFragments").asInt();
      if (total <= 0 || covered < 0 || covered > total) {
        throw new IllegalStateException("Invalid FTS fragment coverage counts for " + column);
      }
      String reason =
          covered == total && total > 0 && !root.path("segments").isEmpty()
              ? null
              : "the FTS index does not cover every fragment (covered "
                  + covered
                  + " of "
                  + total
                  + ")";
      return new Coverage(pinned, false, reason);
    } catch (IOException e) {
      throw new RuntimeException("Failed to parse the FTS index description", e);
    }
  }

  /** The pinned snapshot and its segment-parallel eligibility. */
  public static final class Coverage {
    private final LanceSparkReadOptions readOptions;
    private final boolean empty;
    private final String unavailableReason;

    private Coverage(LanceSparkReadOptions readOptions, boolean empty, String unavailableReason) {
      this.readOptions = readOptions;
      this.empty = empty;
      this.unavailableReason = unavailableReason;
    }

    public LanceSparkReadOptions readOptions() {
      return readOptions;
    }

    public boolean isEmpty() {
      return empty;
    }

    public Optional<String> unavailableReason() {
      return Optional.ofNullable(unavailableReason);
    }
  }

  @Override
  public StructType readSchema() {
    return schema;
  }

  @Override
  public String description() {
    return "LanceDistributedFtsScan(column=" + column + ", segments=" + "planned" + ")";
  }

  @Override
  public Batch toBatch() {
    return this;
  }

  @Override
  public InputPartition[] planInputPartitions() {
    long planStart = profileEnabled ? System.nanoTime() : 0L;
    try (Dataset dataset =
        Utils.openDatasetBuilder(readOptions)
            .initialStorageOptions(initialStorageOptions)
            .build()) {
      long openNs = profileEnabled ? System.nanoTime() - planStart : 0L;
      // Planning reads the version, the segment list and the corpus statistics from the snapshot
      // this open resolved. Unless the caller asked for a fixed version that open is a "latest"
      // read, so the version has to be pinned onto the read options the tasks get: a concurrent
      // commit or compaction between planning and execution would otherwise open a different
      // snapshot than the one the fragment scope and the statistics were computed from.
      LanceRef pinnedRef = Utils.pinOpenedRef(dataset, readOptions.getRef());
      LanceSparkReadOptions pinnedOptions = readOptions.withRef(pinnedRef);
      // The deferred payload fetch reopens the dataset after the ranking; publishing the pinned
      // options here is what makes it read the snapshot this plan's segment list and statistics
      // came from instead of "latest".
      if (versionPin != null) {
        versionPin.record(pinnedOptions);
      }
      String datasetUri = pinnedOptions.getDatasetUri();
      long version = dataset.getVersion().getId();
      long segmentsStart = profileEnabled ? System.nanoTime() : 0L;
      String segmentsJson =
          FtsPlanCache.segments(
              datasetUri, version, column, () -> dataset.ftsIndexSegments(column));
      long segmentsNs = profileEnabled ? System.nanoTime() - segmentsStart : 0L;
      JsonNode root = MAPPER.readTree(segmentsJson);
      int totalFragments = root.path("totalFragments").asInt();
      int coveredFragments = root.path("coveredFragments").asInt();
      if (totalFragments == 0 || coveredFragments != totalFragments) {
        throw new IllegalArgumentException(
            "Distributed full-text search needs the FTS index to cover every fragment of the table"
                + " (covered "
                + coveredFragments
                + " of "
                + totalFragments
                + "); rebuild the index or disable "
                + DistributedFtsSettings.ENABLED_CONF
                + " to use the namespace queryTable path");
      }

      // The stats counters are process wide and only read when profiling, so the breakdown can
      // say whether the planning time went to the exported vocabulary, the sidecars or a native
      // computation instead of leaving the caller to guess.
      FtsStatsCache.Stats sidecarBefore = profileEnabled ? FtsStatsCache.stats() : null;
      FtsVocabularySidecar.Stats vocabularyBefore =
          profileEnabled ? FtsVocabularySidecar.stats() : null;
      long statsStart = profileEnabled ? System.nanoTime() : 0L;
      byte[] statistics =
          FtsStatsCache.statistics(
              datasetUri,
              dataset.uri(),
              version,
              column,
              queryText,
              segmentsJson,
              vocabularyLoader(dataset, version),
              () -> dataset.ftsCorpusStatistics(column, queryText));
      long statsNs = profileEnabled ? System.nanoTime() - statsStart : 0L;
      JsonNode segments = root.path("segments");
      // Both decisions are resolved once on the driver: an executor cannot read the SQL conf, and
      // the host list is only meaningful while planning.
      DatasetLeaseSettings leaseSettings = DatasetLeaseSettings.fromActiveSession();
      List<String> hosts = affinityHosts();
      List<SegmentGrouping.Segment> planned = new ArrayList<>(segments.size());
      for (JsonNode segment : segments) {
        List<Integer> fragments = new ArrayList<>();
        for (JsonNode fragmentId : segment.path("fragments")) {
          fragments.add(fragmentId.asInt());
        }
        planned.add(
            new SegmentGrouping.Segment(UUID.fromString(segment.path("uuid").asText()), fragments));
      }
      if (planned.isEmpty()) {
        throw new IllegalArgumentException(
            "Distributed full-text search found no FTS index segments for column '" + column + "'");
      }
      // Without a host there is nothing to group by - affinity is off, no executor is visible yet,
      // or planning runs outside a session - so the segment-per-task shape stays.
      boolean grouped = DistributedFtsSettings.segmentGroupingEnabled() && !hosts.isEmpty();
      int slotsPerHost = grouped ? groupingSlots() : 0;
      List<InputPartition> partitions = new ArrayList<>();
      if (grouped) {
        for (SegmentGrouping.Group group : SegmentGrouping.byHost(planned, hosts, slotsPerHost)) {
          partitions.add(
              new LanceDistributedFtsInputPartition(
                  schema,
                  pinnedOptions,
                  initialStorageOptions,
                  fullTextQueryJson,
                  group.segmentUuids(),
                  group.fragmentIds(),
                  statistics,
                  limit,
                  outputColumns,
                  leaseSettings,
                  new String[] {group.host()}));
        }
      } else {
        for (SegmentGrouping.Segment segment : planned) {
          partitions.add(
              new LanceDistributedFtsInputPartition(
                  schema,
                  pinnedOptions,
                  initialStorageOptions,
                  fullTextQueryJson,
                  Collections.singletonList(segment.uuid()),
                  segment.fragmentIds(),
                  statistics,
                  limit,
                  outputColumns,
                  leaseSettings,
                  SegmentAffinity.preferredHost(segment.uuid().toString(), hosts)));
        }
      }
      if (LOG.isDebugEnabled()) {
        LOG.debug(
            "Lance distributed FTS plan: column={}, segments={}, partitions={}, affinityHosts={},"
                + " grouped={}",
            column,
            planned.size(),
            partitions.size(),
            hosts.size(),
            grouped);
      }
      if (profileEnabled) {
        LOG.warn(
            "FTS_PLAN_METRICS plan_ms={} open_ms={} segments_ms={} stats_ms={} partitions={}"
                + " version={} stats_source={} grouped={} slots_per_host={}",
            (System.nanoTime() - planStart) / NANOS_PER_MILLI,
            openNs / NANOS_PER_MILLI,
            segmentsNs / NANOS_PER_MILLI,
            statsNs / NANOS_PER_MILLI,
            partitions.size(),
            version,
            statsSource(
                sidecarBefore,
                FtsStatsCache.stats(),
                vocabularyBefore,
                FtsVocabularySidecar.stats()),
            grouped,
            slotsPerHost);
      }
      return partitions.toArray(new InputPartition[0]);
    } catch (IOException e) {
      throw new RuntimeException("Failed to parse the FTS index description", e);
    }
  }

  /**
   * Hosts to pin segments to: the hosts the session's executors run on while affinity is on, none
   * when it is off, when no executor is visible yet, or when planning happens outside a session (a
   * unit test). Empty simply means "let Spark place the task", which is also the answer when a
   * preference cannot be computed.
   */
  private List<String> affinityHosts() {
    if (!DistributedFtsSettings.affinityEnabled()) {
      return Collections.emptyList();
    }
    if (affinityHostsOverride != null) {
      return affinityHostsOverride;
    }
    SparkSession spark = Utils.getActiveOrDefaultSparkSession();
    if (spark == null) {
      return Collections.emptyList();
    }
    try {
      return SegmentAffinity.executorHosts(spark.sparkContext());
    } catch (RuntimeException e) {
      return Collections.emptyList();
    }
  }

  /**
   * Publishes this scan's pinned snapshot to {@code pin} when it plans. Called while the scan is
   * built, which happens before its partitions are planned and therefore before the deferred fetch
   * runs.
   */
  public void publishVersionTo(LanceSearchVersionPin pin) {
    this.versionPin = pin;
  }

  /** Plans placement against {@code hosts} instead of the executors. Only tests use it. */
  void pinToHostsForTest(List<String> hosts) {
    this.affinityHostsOverride = hosts;
  }

  /** Groups against {@code slots} instead of the session's executor cores. Only tests use it. */
  void pinGroupingSlotsForTest(int slots) {
    this.groupingSlotsOverride = slots;
  }

  /**
   * How many grouped tasks one host should run at a time: its executor cores. Grouping needs the
   * number on the driver while planning, and the executor size is a static Spark conf, so it is
   * read here instead of from a live executor. Anything unreadable falls back to the default, which
   * only makes the tasks slightly coarser or finer - never incorrect.
   */
  int groupingSlots() {
    if (groupingSlotsOverride != null) {
      return Math.max(1, groupingSlotsOverride);
    }
    SparkSession spark = Utils.getActiveOrDefaultSparkSession();
    if (spark == null) {
      return DEFAULT_EXECUTOR_CORES;
    }
    try {
      return Math.max(
          1, spark.sparkContext().getConf().getInt(EXECUTOR_CORES_CONF, DEFAULT_EXECUTOR_CORES));
    } catch (RuntimeException e) {
      return DEFAULT_EXECUTOR_CORES;
    }
  }

  /**
   * The vocabulary lookup for this plan, or {@code null} when the vocabulary is disabled or the
   * dataset root cannot be addressed.
   *
   * <p>The loader runs only when the in-process cache misses, so a repeated query never pays for
   * resolving or exporting the table. It first asks the native library for the corpus term table
   * the FTS index build persisted ({@code ftsCorpusStatsFile}), which costs no stat and no write;
   * only when the index has none does the sidecar export one through {@code writeFtsCorpusStats}
   * with the dataset's own storage options. It then asks the native library to tokenize the query
   * and look the tokens up. Every step degrades to {@link Optional#empty()}: the per-query
   * statistics path stays correct.
   */
  private Supplier<Optional<byte[]>> vocabularyLoader(Dataset dataset, long version) {
    if (!DistributedFtsSettings.vocabularyEnabled()) {
      return null;
    }
    Optional<URI> root = FtsVocabularySidecar.parseRoot(dataset.uri());
    if (!root.isPresent()) {
      return null;
    }
    return () ->
        FtsStatsCache.vocabulary()
            .statistics(
                root.get(),
                version,
                column,
                queryText,
                builtColumn -> dataset.ftsCorpusStatsFile(builtColumn),
                path -> dataset.writeFtsCorpusStats(column, path),
                (lookupColumn, lookupQuery, vocabularyPath) ->
                    dataset.ftsCorpusStatisticsFromVocabulary(
                        lookupColumn, lookupQuery, vocabularyPath));
  }

  /**
   * Names why the statistics step was cheap or expensive: the in-process plan cache, the exported
   * vocabulary, the per-query sidecar, or a native computation (with a sidecar write). The counters
   * are process wide, so a concurrent plan in the same driver can be folded in; for a single
   * benchmark query they describe exactly this step.
   */
  private static String statsSource(
      FtsStatsCache.Stats sidecarBefore,
      FtsStatsCache.Stats sidecarAfter,
      FtsVocabularySidecar.Stats vocabularyBefore,
      FtsVocabularySidecar.Stats vocabularyAfter) {
    if (vocabularyAfter.hits > vocabularyBefore.hits) {
      return "vocabulary";
    }
    if (vocabularyAfter.exports > vocabularyBefore.exports) {
      return vocabularyAfter.fallbacks > vocabularyBefore.fallbacks
          ? "vocabulary-fallback"
          : "vocabulary-export";
    }
    if (sidecarAfter.sidecarHits > sidecarBefore.sidecarHits) {
      return "sidecar";
    }
    if (sidecarAfter.sidecarWrites > sidecarBefore.sidecarWrites) {
      return "native+sidecar";
    }
    if (sidecarAfter.nativeLoads > sidecarBefore.nativeLoads) {
      return "native";
    }
    return "memory";
  }

  @Override
  public PartitionReaderFactory createReaderFactory() {
    return new LanceDistributedFtsPartitionReaderFactory(profileEnabled);
  }

  @Override
  public CustomMetric[] supportedCustomMetrics() {
    // The profile adds timings and cache counters on top of the two segment counters, so the scan
    // declares the profile set while profiling and the plain set otherwise.
    CustomMetric[] segmentMetrics =
        profileEnabled
            ? LanceCustomMetrics.distributedFtsProfileMetrics()
            : LanceCustomMetrics.distributedFtsMetrics();
    // The segment tasks report the dataset lease counters as well: they either opened the dataset
    // or reused the open an earlier task on this executor made. BatchScanExec fails a query whose
    // task reports a name the scan did not declare, so both are added here; the metric classes are
    // the ones the search path already declares instead of a second definition.
    CustomMetric[] metrics = Arrays.copyOf(segmentMetrics, segmentMetrics.length + 2);
    metrics[segmentMetrics.length] = new LanceCustomMetrics.NumDatasetOpensMetric();
    metrics[segmentMetrics.length + 1] = new LanceCustomMetrics.NumDatasetLeaseHitsMetric();
    return metrics;
  }

  /**
   * The columns the native scan must project: every output field except {@code _rowid}, which the
   * task asks for through {@code withRowId} instead of as a data column.
   *
   * <p>{@code _score} stays in this list: the task requests it explicitly and disables Lance's
   * scoring auto-projection, which is the deprecated path (it also logs a warning per task) and
   * which would otherwise attach the score column to the result implicitly.
   */
  private static List<String> outputColumns(StructType schema) {
    List<String> columns = new ArrayList<>(schema.fields().length);
    for (StructField field : schema.fields()) {
      if (!field.name().equals(LanceConstant.ROW_ID)) {
        columns.add(field.name());
      }
    }
    return columns;
  }
}
