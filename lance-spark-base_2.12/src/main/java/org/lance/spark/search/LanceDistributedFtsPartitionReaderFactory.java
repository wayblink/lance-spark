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
import org.lance.spark.LanceConstant;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.internal.DatasetLease;
import org.lance.spark.read.metric.LanceCustomMetrics;
import org.lance.spark.utils.FullTextQueryUtils;

import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.metric.CustomTaskMetric;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;

import java.io.IOException;
import java.util.Collections;
import java.util.function.LongSupplier;

/**
 * Creates one reader per FTS segment partition; each reader borrows the dataset through the
 * executor-side lease, so a segment task on an executor that already searched the same pinned
 * version under the same credentials reuses that open instead of paying for its own manifest read
 * and getting a cold index cache with it.
 */
public class LanceDistributedFtsPartitionReaderFactory implements PartitionReaderFactory {
  private static final long serialVersionUID = -3163072556286678602L;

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
    return new LanceDistributedFtsPartitionReader((LanceDistributedFtsInputPartition) partition);
  }

  /** Reads one segment's top-k rows for the query. */
  static class LanceDistributedFtsPartitionReader implements PartitionReader<ColumnarBatch> {
    private final LanceDistributedFtsInputPartition partition;
    private final CustomTaskMetric[] taskMetrics;

    /** The lease this task holds; closing it releases the dataset for the next task. */
    private DatasetLease.Handle datasetLease;

    private Dataset dataset;
    private LanceScanner scanner;
    private ArrowReader reader;
    private ColumnarBatch current;
    private boolean datasetOpened;
    private boolean datasetReused;

    LanceDistributedFtsPartitionReader(LanceDistributedFtsInputPartition partition) {
      this.partition = partition;
      this.taskMetrics = buildTaskMetrics();
    }

    @Override
    public boolean next() throws IOException {
      if (reader == null) {
        open();
      }
      if (!reader.loadNextBatch()) {
        return false;
      }
      current =
          LanceSearchColumnarPartitionReader.toColumnarBatch(
              reader.getVectorSchemaRoot(), partition.getSchema());
      return true;
    }

    private void open() throws IOException {
      try {
        LanceSparkReadOptions readOptions = partition.getReadOptions();
        // The storage options the driver resolved at planning time travel with the partition, so a
        // task does not have to resolve them again. The lease adds the reuse: an earlier segment
        // task on this executor opened the same pinned version under the same credentials, so this
        // one joins that open - manifest read and index cache included - instead of starting cold.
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
        ScanOptions.Builder options =
            new ScanOptions.Builder()
                .fragmentIds(partition.getFragmentIds())
                .columns(partition.getOutputColumns())
                .limit(partition.getLimit())
                .fullTextQuery(
                    FullTextQueryUtils.stringToFullTextQuery(partition.getFullTextQueryJson()))
                .ftsSegments(Collections.singletonList(partition.getSegmentUuid()))
                .ftsCorpusStatistics(partition.getCorpusStatistics())
                // The partition projects _score itself when it is selected; auto-projection is the
                // deprecated path and warns once per segment task.
                .disableScoringAutoprojection(true);
        if (schemaHasRowId(partition.getSchema())) {
          options.withRowId(true);
        }
        scanner = dataset.newScan(options.build());
        reader = scanner.scanBatches();
      } catch (RuntimeException e) {
        close();
        throw new IOException(
            "Failed to open the FTS segment scan for " + partition.getSegmentUuid(), e);
      }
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

    /**
     * The two segment counters plus the lease counters. The array holds live views, so Spark reads
     * the final values without an allocation per poll.
     */
    private CustomTaskMetric[] buildTaskMetrics() {
      return new CustomTaskMetric[] {
        metric(LanceCustomMetrics.NUM_FTS_SEGMENTS_SEARCHED, () -> 1L),
        metric(
            LanceCustomMetrics.NUM_FTS_FRAGMENTS_SEARCHED,
            () -> (long) partition.getFragmentIds().size()),
        metric(LanceCustomMetrics.NUM_DATASET_OPENS, () -> datasetOpened ? 1L : 0L),
        metric(LanceCustomMetrics.NUM_DATASET_LEASE_HITS, () -> datasetReused ? 1L : 0L),
      };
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

    @Override
    public CustomTaskMetric[] currentMetricsValues() {
      return taskMetrics;
    }

    @Override
    public void close() throws IOException {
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
