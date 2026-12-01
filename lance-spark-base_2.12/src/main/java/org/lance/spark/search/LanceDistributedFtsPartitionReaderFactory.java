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
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;
import org.lance.ipc.ScanStats;
import org.lance.spark.LanceConstant;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.internal.DatasetLease;
import org.lance.spark.read.metric.LanceCustomMetrics;
import org.lance.spark.utils.FullTextQueryUtils;

import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.spark.TaskContext;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.metric.CustomTaskMetric;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * Creates one reader per FTS segment partition; each reader borrows the dataset through the
 * executor-side lease, so a segment task on an executor that already searched the same pinned
 * version under the same credentials reuses that open instead of paying for its own manifest read
 * and getting a cold index cache with it.
 *
 * <p>The optional profile (see {@link DistributedFtsSettings#PROFILE_ENABLED_CONF}) is resolved on
 * the driver when the scan creates this factory and travels to the tasks, so a task never has to
 * read the SQL conf on an executor.
 */
public class LanceDistributedFtsPartitionReaderFactory implements PartitionReaderFactory {
  private static final long serialVersionUID = -3163072556286678602L;

  private final boolean profileEnabled;

  public LanceDistributedFtsPartitionReaderFactory(boolean profileEnabled) {
    this.profileEnabled = profileEnabled;
  }

  @Override
  public boolean supportColumnarReads(InputPartition partition) {
    return true;
  }

  @Override
  public PartitionReader<InternalRow> createReader(InputPartition partition) {
    throw new UnsupportedOperationException("Lance distributed FTS scan reads columnar batches");
  }

  @Override
  public PartitionReader<ColumnarBatch> createColumnarReader(InputPartition partition) {
    return new LanceDistributedFtsPartitionReader(
        (LanceDistributedFtsInputPartition) partition, profileEnabled);
  }

  /** Reads one partition's top-k rows for the query. */
  static class LanceDistributedFtsPartitionReader implements PartitionReader<ColumnarBatch> {
    private static final Logger LOG =
        LoggerFactory.getLogger(LanceDistributedFtsPartitionReader.class);
    private static final long NANOS_PER_MILLI = 1_000_000L;

    private final LanceDistributedFtsInputPartition partition;
    private final boolean profileEnabled;
    private final CustomTaskMetric[] taskMetrics;

    /** The lease this task holds; closing it releases the dataset for the next task. */
    private DatasetLease.Handle datasetLease;

    private Dataset dataset;
    private LanceScanner scanner;
    private ArrowReader reader;
    private ColumnarBatch current;
    private boolean datasetOpened;
    private boolean datasetReused;

    private long openNs;
    private long scannerCreateNs;
    private long batchLoadNs;
    private long rows;
    // -1 means "not measured": either profiling is off, or the scanner did not report stats.
    private long indexCacheHits = -1L;
    private long indexCacheMisses = -1L;
    private boolean statsCaptured;
    private boolean metricsLogged;

    LanceDistributedFtsPartitionReader(
        LanceDistributedFtsInputPartition partition, boolean profileEnabled) {
      this.partition = partition;
      this.profileEnabled = profileEnabled;
      this.taskMetrics = buildTaskMetrics();
    }

    @Override
    public boolean next() throws IOException {
      if (reader == null) {
        open();
      }
      long batchStart = System.nanoTime();
      boolean hasNext = reader.loadNextBatch();
      batchLoadNs += System.nanoTime() - batchStart;
      if (!hasNext) {
        // Publish the scanner counters before the task-completion listener samples the metrics.
        captureScanStats();
        return false;
      }
      current =
          LanceSearchColumnarPartitionReader.toColumnarBatch(
              reader.getVectorSchemaRoot(), partition.getSchema());
      rows += current.numRows();
      return true;
    }

    private void open() throws IOException {
      try {
        LanceSparkReadOptions readOptions = partition.getReadOptions();
        // The storage options the driver resolved at planning time travel with the partition, so a
        // task does not have to resolve them again. The lease adds the reuse: an earlier segment
        // task on this executor opened the same pinned version under the same credentials, so this
        // one joins that open - manifest read and index cache included - instead of starting cold.
        // The timer wraps the lease so the profile reports the reuse as an almost free open.
        long openStart = System.nanoTime();
        datasetLease =
            DatasetLease.acquire(
                readOptions,
                partition.getInitialStorageOptions(),
                // The plan carries no namespace client: the driver vended the storage options and
                // pinned the version, which is all this open needs.
                null,
                Collections.emptyMap(),
                partition.getLeaseSettings());
        dataset = datasetLease.dataset();
        datasetOpened = datasetLease.opened();
        datasetReused = datasetLease.reused();
        openNs = System.nanoTime() - openStart;
        ScanOptions.Builder options =
            new ScanOptions.Builder()
                .fragmentIds(partition.getFragmentIds())
                .columns(partition.getOutputColumns())
                .limit(partition.getLimit())
                .fullTextQuery(
                    FullTextQueryUtils.stringToFullTextQuery(partition.getFullTextQueryJson()))
                // One segment unless grouping is on, in which case the task searches every segment
                // its host owns in this one scan.
                .ftsSegments(partition.getSegmentUuids())
                .ftsCorpusStatistics(partition.getCorpusStatistics())
                // The partition projects _score itself when it is selected; auto-projection is the
                // deprecated path and warns once per segment task.
                .disableScoringAutoprojection(true);
        if (schemaHasRowId(partition.getSchema())) {
          options.withRowId(true);
        }
        // Stats are the only source of the native index cache counters, and they are only
        // recorded when asked for; without the flag the scanner reports nothing and the counters
        // stay -1 instead of pretending to be zero.
        if (profileEnabled) {
          options.collectStats(true);
        }
        long scanStart = System.nanoTime();
        scanner = dataset.newScan(options.build());
        reader = scanner.scanBatches();
        scannerCreateNs = System.nanoTime() - scanStart;
      } catch (RuntimeException e) {
        close();
        throw new IOException(
            "Failed to open the FTS segment scan for " + partition.getSegmentUuids(), e);
      }
    }

    /**
     * Reads the scanner's cache counters once. They are cumulative for the one scan this task ran,
     * and the scanner is closed in {@link #close()}, so this must happen first.
     */
    private void captureScanStats() {
      if (!profileEnabled || statsCaptured || scanner == null) {
        return;
      }
      statsCaptured = true;
      try {
        Optional<ScanStats> stats = scanner.getStats();
        if (stats.isPresent()) {
          indexCacheHits = stats.get().getIndexCacheHits();
          indexCacheMisses = stats.get().getIndexCacheMisses();
        }
      } catch (Throwable ignored) {
        // Diagnostics only: a scanner that cannot answer must not fail the query.
      }
    }

    /** One structured line per segment task, only under the profile switch. */
    private void logTaskMetrics() {
      if (!profileEnabled || metricsLogged) {
        return;
      }
      metricsLogged = true;
      TaskContext context = TaskContext.get();
      int partitionId = context == null ? -1 : context.partitionId();
      LOG.warn(
          taskMetricsLine(
              openNs,
              scannerCreateNs,
              batchLoadNs,
              rows,
              indexCacheHits,
              indexCacheMisses,
              partitionId,
              partition.getSegmentUuids(),
              partition.getFragmentIds().size()));
    }

    /**
     * The {@code segment} field lists every segment the task searched, comma separated; it stays a
     * single UUID unless segment grouping is on.
     */
    static String taskMetricsLine(
        long openNs,
        long scannerNs,
        long batchNs,
        long rows,
        long hits,
        long misses,
        int partition,
        List<UUID> segments,
        int fragments) {
      return String.format(
          Locale.ROOT,
          "FTS_TASK_METRICS open_ms=%d scanner_ms=%d batch_ms=%d scan_ms=%d rows=%d hits=%d"
              + " misses=%d partition=%d segment=%s fragments=%d",
          openNs / NANOS_PER_MILLI,
          scannerNs / NANOS_PER_MILLI,
          batchNs / NANOS_PER_MILLI,
          (scannerNs + batchNs) / NANOS_PER_MILLI,
          rows,
          hits,
          misses,
          partition,
          segments.stream().map(UUID::toString).collect(Collectors.joining(",")),
          fragments);
    }

    /**
     * The two segment counters the scan always declares, the lease counters it declares with them,
     * and the profile counters when the switch is on. The array holds live views, so Spark sees the
     * final values without an allocation per poll.
     */
    private CustomTaskMetric[] buildTaskMetrics() {
      List<CustomTaskMetric> metrics = new ArrayList<>(profileEnabled ? 9 : 4);
      metrics.add(
          metric(
              LanceCustomMetrics.NUM_FTS_SEGMENTS_SEARCHED,
              () -> (long) partition.getSegmentUuids().size()));
      metrics.add(
          metric(
              LanceCustomMetrics.NUM_FTS_FRAGMENTS_SEARCHED,
              () -> (long) partition.getFragmentIds().size()));
      if (profileEnabled) {
        metrics.add(metric(LanceCustomMetrics.DATASET_OPEN_TIME_NS, () -> openNs));
        metrics.add(metric(LanceCustomMetrics.SCANNER_CREATE_TIME_NS, () -> scannerCreateNs));
        metrics.add(metric(LanceCustomMetrics.BATCH_LOAD_TIME_NS, () -> batchLoadNs));
        metrics.add(metric(LanceCustomMetrics.NUM_INDEX_CACHE_HITS, () -> indexCacheHits));
        metrics.add(metric(LanceCustomMetrics.NUM_INDEX_CACHE_MISSES, () -> indexCacheMisses));
      }
      metrics.add(metric(LanceCustomMetrics.NUM_DATASET_OPENS, () -> datasetOpened ? 1L : 0L));
      metrics.add(metric(LanceCustomMetrics.NUM_DATASET_LEASE_HITS, () -> datasetReused ? 1L : 0L));
      return metrics.toArray(new CustomTaskMetric[0]);
    }

    private static CustomTaskMetric metric(String name, LongSupplier value) {
      return new CustomTaskMetric() {
        @Override
        public String name() {
          return name;
        }

        @Override
        public long value() {
          return value.getAsLong();
        }
      };
    }

    private static boolean schemaHasRowId(StructType schema) {
      for (StructField field : schema.fields()) {
        if (field.name().equals(LanceConstant.ROW_ID)) {
          return true;
        }
      }
      return false;
    }

    @Override
    public ColumnarBatch get() {
      return current;
    }

    @Override
    public CustomTaskMetric[] currentMetricsValues() {
      return taskMetrics;
    }

    @Override
    public void close() throws IOException {
      // Before any handle is closed: the counters live on the scanner.
      captureScanStats();
      logTaskMetrics();
      try {
        if (current != null) {
          current.close();
          current = null;
        }
      } finally {
        try {
          if (reader != null) {
            reader.close();
            reader = null;
          }
        } finally {
          try {
            if (scanner != null) {
              scanner.close();
              scanner = null;
            }
          } catch (Exception e) {
            throw new IOException("Failed to close the FTS segment scanner", e);
          } finally {
            // The lease owns the dataset: closing it either returns the open to the executor's
            // cache for the next segment task or, when the lease is off, closes it here.
            if (datasetLease != null) {
              datasetLease.close();
              datasetLease = null;
              dataset = null;
            }
          }
        }
      }
    }
  }
}
