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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;

import java.io.File;
import java.io.IOException;
import java.net.URI;

/**
 * The default {@link SidecarStore}: a Hadoop {@code FileSystem} entry for the dataset root.
 *
 * <p>The Hadoop configuration comes from the active Spark session when there is one, so the
 * connector reuses the credentials and endpoints the user configured under {@code spark.hadoop.*}
 * (for example {@code fs.s3a.access.key}). Without an active session (unit tests) a plain {@link
 * Configuration} is used, which serves {@code file:} paths and any default-credential provider.
 *
 * <p>Object stores that Lance addresses with {@code s3://} are read through Hadoop's {@code s3a}
 * client; other schemes keep their name and need their own Hadoop implementation on the classpath.
 * Anything the file system cannot do (missing credentials, a read-only table, no implementation for
 * the scheme) surfaces as an {@link IOException}, which the sidecar treats as "not cached".
 */
final class HadoopSidecarStore implements SidecarStore {

  @Override
  public byte[] read(URI entry) throws IOException {
    Path path = toPath(entry);
    FileSystem fileSystem = path.getFileSystem(configuration());
    if (!fileSystem.exists(path)) {
      return null;
    }
    FileStatus status = fileSystem.getFileStatus(path);
    if (!status.isFile()
        || status.getLen() <= 0
        || status.getLen() > FtsStatsSidecar.MAX_ENTRY_BYTES) {
      return null;
    }
    byte[] data = new byte[(int) status.getLen()];
    try (FSDataInputStream input = fileSystem.open(path)) {
      input.readFully(0, data);
    }
    return data;
  }

  @Override
  public boolean write(URI entry, byte[] data) throws IOException {
    Path path = toPath(entry);
    FileSystem fileSystem = path.getFileSystem(configuration());
    fileSystem.mkdirs(path.getParent());
    try (FSDataOutputStream output = fileSystem.create(path, false)) {
      output.write(data);
      return true;
    } catch (FileAlreadyExistsException e) {
      return false;
    }
  }

  /** The Spark Hadoop configuration, or a plain one outside a Spark session. */
  private static Configuration configuration() {
    try {
      return SparkSession.active().sparkContext().hadoopConfiguration();
    } catch (RuntimeException e) {
      return new Configuration();
    }
  }

  private static Path toPath(URI entry) {
    String scheme = entry.getScheme();
    if (scheme == null) {
      return new Path(new File(entry.getPath()).getAbsolutePath());
    }
    if ("s3".equalsIgnoreCase(scheme) || "s3n".equalsIgnoreCase(scheme)) {
      return new Path("s3a:" + entry.getSchemeSpecificPart());
    }
    return new Path(entry);
  }
}
