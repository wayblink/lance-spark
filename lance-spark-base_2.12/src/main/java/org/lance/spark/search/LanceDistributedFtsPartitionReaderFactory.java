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
import org.lance.spark.read.metric.LanceCustomMetrics;
import org.lance.spark.utils.FullTextQueryUtils;
import org.lance.spark.utils.Utils;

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

/**
 * Creates one reader per FTS segment partition; each reader opens the dataset with the catalog
 * session.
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
    private Dataset dataset;
    private LanceScanner scanner;
    private ArrowReader reader;
    private ColumnarBatch current;

    LanceDistributedFtsPartitionReader(LanceDistributedFtsInputPartition partition) {
      this.partition = partition;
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
        // task does not have to resolve them again.
        dataset =
            Utils.openDatasetBuilder(readOptions)
                .initialStorageOptions(partition.getInitialStorageOptions())
                .build();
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

    @Override
    public CustomTaskMetric[] currentMetricsValues() {
      return new CustomTaskMetric[] {
        new CustomTaskMetric() {
          @Override
          public String name() {
            return LanceCustomMetrics.NUM_FTS_SEGMENTS_SEARCHED;
          }

          @Override
          public long value() {
            return 1L;
          }
        },
        new CustomTaskMetric() {
          @Override
          public String name() {
            return LanceCustomMetrics.NUM_FTS_FRAGMENTS_SEARCHED;
          }

          @Override
          public long value() {
            return partition.getFragmentIds().size();
          }
        },
      };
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
            if (dataset != null) {
              dataset.close();
              dataset = null;
            }
          }
        }
      }
    }
  }
}
