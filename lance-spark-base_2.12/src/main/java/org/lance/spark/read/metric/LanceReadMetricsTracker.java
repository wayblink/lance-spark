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
package org.lance.spark.read.metric;

import org.lance.ipc.ScanStats;

import org.apache.spark.sql.connector.metric.CustomTaskMetric;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * Accumulates read-path metrics on the executor side. Thread-confined (one instance per
 * PartitionReader, single-threaded access). Returns snapshot values via {@link
 * #currentMetricsValues()} — Spark calls this once per {@code next()} invocation on the
 * PartitionReader.
 *
 * <p>The {@link CustomTaskMetric} array and per-metric instances are allocated once per tracker
 * (not per call): each {@code value()} invocation reads the current long field directly, so {@code
 * currentMetricsValues()} is allocation-free on the hot path.
 *
 * <p>The dataset-lease counters ({@code numDatasetOpens}, {@code numDatasetLeaseHits}) belong only
 * to a lease-aware reader. Spark builds the scan node's metric columns from {@code
 * Scan.supportedCustomMetrics()}, so a tracker that reported a name its scan did not declare would
 * either be dropped or fail the task; the plain read path holds no lease and therefore declares the
 * 14 read-path metrics, while the distributed search reader declares those plus the two lease
 * counters.
 */
public class LanceReadMetricsTracker {
  private long numFragmentsScanned;
  private long numBatchesLoaded;
  private long numRowsScanned;
  private long numIops;
  private long numRequests;
  private long numBytesRead;
  private long numIndicesLoaded;
  private long numPartsLoaded;
  private long numIndexComparisons;
  private long numIndexCacheHits;
  private long numIndexCacheMisses;
  private long datasetOpenTimeNs;
  private long numDatasetOpens;
  private long numDatasetLeaseHits;
  private long scannerCreateTimeNs;
  private long batchLoadTimeNs;

  private final CustomTaskMetric[] taskMetrics;

  /** Plain read path: it holds no dataset lease, so the lease counters are not declared. */
  public LanceReadMetricsTracker() {
    this(false);
  }

  /**
   * @param leaseAware true for a reader that acquires a dataset lease and reports {@code
   *     numDatasetOpens} / {@code numDatasetLeaseHits}; false for the plain read path, whose scan
   *     declares only the 14 read-path metrics.
   */
  public LanceReadMetricsTracker(boolean leaseAware) {
    List<CustomTaskMetric> metrics = new ArrayList<>(leaseAware ? 16 : 14);
    metrics.add(metric(LanceCustomMetrics.NUM_FRAGMENTS_SCANNED, () -> numFragmentsScanned));
    metrics.add(metric(LanceCustomMetrics.NUM_BATCHES_LOADED, () -> numBatchesLoaded));
    metrics.add(metric(LanceCustomMetrics.NUM_ROWS_SCANNED, () -> numRowsScanned));
    metrics.add(metric(LanceCustomMetrics.NUM_IOPS, () -> numIops));
    metrics.add(metric(LanceCustomMetrics.NUM_REQUESTS, () -> numRequests));
    metrics.add(metric(LanceCustomMetrics.NUM_BYTES_READ, () -> numBytesRead));
    metrics.add(metric(LanceCustomMetrics.NUM_INDICES_LOADED, () -> numIndicesLoaded));
    metrics.add(metric(LanceCustomMetrics.NUM_PARTS_LOADED, () -> numPartsLoaded));
    metrics.add(metric(LanceCustomMetrics.NUM_INDEX_COMPARISONS, () -> numIndexComparisons));
    metrics.add(metric(LanceCustomMetrics.NUM_INDEX_CACHE_HITS, () -> numIndexCacheHits));
    metrics.add(metric(LanceCustomMetrics.NUM_INDEX_CACHE_MISSES, () -> numIndexCacheMisses));
    metrics.add(metric(LanceCustomMetrics.DATASET_OPEN_TIME_NS, () -> datasetOpenTimeNs));
    if (leaseAware) {
      metrics.add(metric(LanceCustomMetrics.NUM_DATASET_OPENS, () -> numDatasetOpens));
      metrics.add(metric(LanceCustomMetrics.NUM_DATASET_LEASE_HITS, () -> numDatasetLeaseHits));
    }
    metrics.add(metric(LanceCustomMetrics.SCANNER_CREATE_TIME_NS, () -> scannerCreateTimeNs));
    metrics.add(metric(LanceCustomMetrics.BATCH_LOAD_TIME_NS, () -> batchLoadTimeNs));
    this.taskMetrics = metrics.toArray(new CustomTaskMetric[0]);
  }

  /** One live view: {@code value()} reads the tracker field on every poll. */
  private static CustomTaskMetric metric(String metricName, LongSupplier valueSupplier) {
    return new CustomTaskMetric() {
      @Override
      public String name() {
        return metricName;
      }

      @Override
      public long value() {
        return valueSupplier.getAsLong();
      }
    };
  }

  public void addNumFragmentsScanned(long n) {
    numFragmentsScanned += n;
  }

  public void addNumBatchesLoaded(long n) {
    numBatchesLoaded += n;
  }

  public void addNumRowsScanned(long n) {
    numRowsScanned += n;
  }

  public void addDatasetOpenTimeNs(long ns) {
    datasetOpenTimeNs += ns;
  }

  /** One acquisition of a dataset lease: either this task opened it or it reused an open. */
  public void addDatasetLease(boolean opened, boolean reused) {
    if (opened) {
      numDatasetOpens++;
    }
    if (reused) {
      numDatasetLeaseHits++;
    }
  }

  public void addScannerCreateTimeNs(long ns) {
    scannerCreateTimeNs += ns;
  }

  public void addBatchLoadTimeNs(long ns) {
    batchLoadTimeNs += ns;
  }

  public void addScanStats(Optional<ScanStats> scanStats) {
    if (scanStats.isEmpty()) return;

    ScanStats stats = scanStats.get();
    numIops += stats.getIops();
    numRequests += stats.getRequests();
    numBytesRead += stats.getBytesRead();
    numIndicesLoaded += stats.getIndicesLoaded();
    numPartsLoaded += stats.getPartsLoaded();
    numIndexComparisons += stats.getIndexComparisons();
    numIndexCacheHits += stats.getIndexCacheHits();
    numIndexCacheMisses += stats.getIndexCacheMisses();
  }

  /** Returns current snapshot of all metrics. Called by PartitionReader.currentMetricsValues(). */
  public CustomTaskMetric[] currentMetricsValues() {
    return taskMetrics;
  }

  // Accessors for testing
  public long getNumFragmentsScanned() {
    return numFragmentsScanned;
  }

  public long getNumBatchesLoaded() {
    return numBatchesLoaded;
  }

  public long getNumRowsScanned() {
    return numRowsScanned;
  }

  public long getDatasetOpenTimeNs() {
    return datasetOpenTimeNs;
  }

  public long getScannerCreateTimeNs() {
    return scannerCreateTimeNs;
  }

  public long getBatchLoadTimeNs() {
    return batchLoadTimeNs;
  }

  public long getNumIops() {
    return numIops;
  }

  public long getNumRequests() {
    return numRequests;
  }

  public long getNumBytesRead() {
    return numBytesRead;
  }

  public long getNumIndicesLoaded() {
    return numIndicesLoaded;
  }

  public long getNumPartsLoaded() {
    return numPartsLoaded;
  }

  public long getNumIndexComparisons() {
    return numIndexComparisons;
  }

  public long getNumDatasetOpens() {
    return numDatasetOpens;
  }

  public long getNumDatasetLeaseHits() {
    return numDatasetLeaseHits;
  }
}
