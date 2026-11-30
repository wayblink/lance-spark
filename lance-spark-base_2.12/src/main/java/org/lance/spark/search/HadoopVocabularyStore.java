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

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;

/**
 * The default {@link FtsVocabularySidecar.FileStore}: a Hadoop {@code FileSystem} entry for the
 * dataset root.
 *
 * <p>The export file itself is written by the native library through the dataset's storage options;
 * this store only checks whether it is there and removes it when it can no longer answer a query.
 * It reuses {@link HadoopSidecarStore}'s configuration, including the {@code s3} to {@code s3a}
 * mapping, so both sidecars see the same storage.
 */
final class HadoopVocabularyStore implements FtsVocabularySidecar.FileStore {

  @Override
  public boolean exists(URI file) throws IOException {
    Path path = HadoopSidecarStore.toPath(file);
    FileSystem fileSystem = path.getFileSystem(HadoopSidecarStore.configuration());
    return fileSystem.exists(path);
  }

  @Override
  public void delete(URI file) throws IOException {
    Path path = HadoopSidecarStore.toPath(file);
    FileSystem fileSystem = path.getFileSystem(HadoopSidecarStore.configuration());
    fileSystem.delete(path, false);
  }
}
