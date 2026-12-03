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
package org.lance.spark.write;

import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.spark.LanceDataset;
import org.lance.spark.LanceRuntime;
import org.lance.spark.LanceSparkWriteOptions;
import org.lance.spark.arrow.LanceArrowWriter;
import org.lance.spark.arrow.LanceArrowWriter$;
import org.lance.spark.internal.ExecutorNamespace;
import org.lance.spark.utils.Utils;

import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.LanceArrowUtils;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Spools bounded Arrow batches to one IPC stream per fragment. Lance still receives a complete
 * fragment stream, while executor Arrow memory is independent of the fragment's row count.
 */
public abstract class AbstractBackfillWriter implements DataWriter<InternalRow> {
  private final LanceSparkWriteOptions writeOptions;
  private final int fragmentIdField;
  private final StructType writerSchema;
  private final int[] sourceFields;
  private final Map<Integer, Path> fragments = new LinkedHashMap<>();
  private final Map<String, String> initialStorageOptions;
  private final String namespaceImpl;
  private final Map<String, String> namespaceProperties;
  private final List<String> tableId;
  private Path temporaryDirectory;
  private BufferAllocator batchAllocator;
  private VectorSchemaRoot data;
  private LanceArrowWriter writer;
  private int currentFragment;
  private int batchRows;
  private boolean closed;

  protected AbstractBackfillWriter(
      LanceSparkWriteOptions writeOptions,
      StructType schema,
      List<String> targetColumns,
      Map<String, String> initialStorageOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties,
      List<String> tableId) {
    this.writeOptions = writeOptions;
    this.fragmentIdField = schema.fieldIndex(LanceDataset.FRAGMENT_ID_COLUMN.name());
    this.initialStorageOptions = initialStorageOptions;
    this.namespaceImpl = namespaceImpl;
    this.namespaceProperties = namespaceProperties;
    this.tableId = tableId;
    StructType ws = new StructType();
    for (StructField field : schema.fields()) {
      if (targetColumns.contains(field.name())
          || field.name().equals(LanceDataset.ROW_ADDRESS_COLUMN.name())) {
        ws = ws.add(field);
      }
    }
    this.writerSchema = ws;
    this.sourceFields = new int[ws.size()];
    for (int i = 0; i < sourceFields.length; i++) {
      sourceFields[i] = schema.fieldIndex(ws.fields()[i].name());
    }
  }

  @Override
  public void write(InternalRow record) throws IOException {
    if (closed) {
      throw new IOException("Backfill writer is closed");
    }
    try {
      int fragmentId = record.getInt(fragmentIdField);
      if (data != null && currentFragment != fragmentId) {
        flushBatch();
      }
      if (data == null) {
        currentFragment = fragmentId;
        batchAllocator =
            LanceRuntime.allocator().newChildAllocator("backfill-batch", 0, Long.MAX_VALUE);
        data =
            VectorSchemaRoot.create(
                LanceArrowUtils.toArrowSchema(writerSchema, "UTC", false), batchAllocator);
        writer = LanceArrowWriter$.MODULE$.create(data, writerSchema);
      }
      for (int i = 0; i < sourceFields.length; i++) {
        writer.field(i).write(record, sourceFields[i]);
      }
      batchRows++;
      if (batchRows >= writeOptions.getBatchSize()
          || batchAllocator.getAllocatedMemory() + writer.estimatedBufferedBytes()
              >= writeOptions.getMaxBatchBytes()) {
        flushBatch();
      }
    } catch (IOException | RuntimeException | Error failure) {
      closeOnFailure(failure);
      throw failure;
    }
  }

  private void closeOnFailure(Throwable failure) {
    try {
      close();
    } catch (IOException | RuntimeException | Error cleanup) {
      suppress(failure, cleanup);
    }
  }

  private static Throwable suppress(Throwable failure, Throwable cleanup) {
    if (failure == null) {
      return cleanup;
    }
    if (failure != cleanup) {
      failure.addSuppressed(cleanup);
    }
    return failure;
  }

  private void flushBatch() throws IOException {
    if (data == null) {
      return;
    }
    try {
      writer.finish();
      if (temporaryDirectory == null) {
        temporaryDirectory = Files.createTempDirectory("lance-backfill-");
      }
      Path path = fragments.get(currentFragment);
      boolean firstBatch = path == null;
      if (firstBatch) {
        path = temporaryDirectory.resolve(currentFragment + ".arrow");
        fragments.put(currentFragment, path);
      }
      // Open a file only during its append. Interleaved fragments do not retain file descriptors.
      try (WriteChannel channel =
              new WriteChannel(
                  FileChannel.open(
                      path,
                      StandardOpenOption.CREATE,
                      StandardOpenOption.WRITE,
                      StandardOpenOption.APPEND));
          ArrowRecordBatch batch = new VectorUnloader(data).getRecordBatch()) {
        if (firstBatch) {
          MessageSerializer.serialize(channel, data.getSchema());
        }
        MessageSerializer.serialize(channel, batch);
      }
    } catch (IOException | RuntimeException | Error failure) {
      try {
        closeBatch();
      } catch (RuntimeException | Error cleanup) {
        suppress(failure, cleanup);
      }
      throw failure;
    }
    closeBatch();
  }

  private void closeBatch() {
    Throwable failure = null;
    try {
      if (data != null) {
        data.close();
      }
    } catch (RuntimeException | Error cleanup) {
      failure = cleanup;
    } finally {
      data = null;
      writer = null;
      batchRows = 0;
    }
    if (batchAllocator != null) {
      BufferAllocator allocator = batchAllocator;
      batchAllocator = null;
      try {
        allocator.close();
      } catch (RuntimeException | Error cleanup) {
        failure = suppress(failure, cleanup);
      }
    }
    if (failure instanceof RuntimeException) {
      throw (RuntimeException) failure;
    }
    if (failure instanceof Error) {
      throw (Error) failure;
    }
  }

  /** Processes the complete stream for one fragment, retaining Lance's merge/update semantics. */
  protected abstract void processFragment(Fragment fragment, ArrowArrayStream stream);

  protected abstract WriterCommitMessage buildCommitMessage();

  @Override
  public WriterCommitMessage commit() throws IOException {
    WriterCommitMessage message;
    try {
      flushBatch();
      if (!fragments.isEmpty()) {
        try (ExecutorNamespace namespace =
                ExecutorNamespace.acquireWrite(namespaceImpl, namespaceProperties);
            Dataset dataset =
                Utils.openDatasetBuilder(writeOptions)
                    .initialStorageOptions(initialStorageOptions)
                    .namespaceClient(namespace.getNamespace(), tableId)
                    .build()) {
          for (Map.Entry<Integer, Path> entry : fragments.entrySet()) {
            try (ArrowReader reader =
                    new ArrowStreamReader(
                        Files.newInputStream(entry.getValue()), LanceRuntime.allocator());
                ArrowArrayStream stream = ArrowArrayStream.allocateNew(LanceRuntime.allocator())) {
              Data.exportArrayStream(LanceRuntime.allocator(), reader, stream);
              processFragment(new Fragment(dataset, entry.getKey()), stream);
            }
          }
        }
      }
      message = buildCommitMessage();
    } catch (IOException | RuntimeException | Error failure) {
      closeOnFailure(failure);
      throw failure;
    }
    close();
    return message;
  }

  @Override
  public void abort() throws IOException {
    close();
  }

  @Override
  public void close() throws IOException {
    // Closing always forbids more writes, but failed file deletion remains retryable.
    closed = true;
    Throwable failure = null;
    try {
      closeBatch();
    } catch (RuntimeException | Error cleanup) {
      failure = cleanup;
    }
    Iterator<Path> paths = fragments.values().iterator();
    while (paths.hasNext()) {
      try {
        Files.deleteIfExists(paths.next());
        paths.remove();
      } catch (IOException cleanup) {
        failure = suppress(failure, cleanup);
      }
    }
    if (temporaryDirectory != null && fragments.isEmpty()) {
      try {
        Files.deleteIfExists(temporaryDirectory);
        temporaryDirectory = null;
      } catch (IOException cleanup) {
        failure = suppress(failure, cleanup);
      }
    }
    if (failure instanceof IOException) {
      throw (IOException) failure;
    }
    if (failure instanceof RuntimeException) {
      throw (RuntimeException) failure;
    }
    if (failure instanceof Error) {
      throw (Error) failure;
    }
  }
}
