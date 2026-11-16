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
package org.lance.spark.utils;

import org.lance.spark.LanceSparkReadOptions;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NativeStorageSupportTest {

  private static ByteArrayInputStream bytes(String value) {
    return new ByteArrayInputStream(value.getBytes(StandardCharsets.US_ASCII));
  }

  private static final byte[][] MARKERS = {
    "hdfs_atomic_write_dir".getBytes(StandardCharsets.US_ASCII),
    "hdfs_kerberos_ticket_cache_path".getBytes(StandardCharsets.US_ASCII)
  };

  @Test
  void findsMarkerAtTheStartMiddleAndEnd() throws Exception {
    assertTrue(NativeStorageSupport.containsAny(bytes("hdfs_atomic_write_dir tail"), MARKERS));
    assertTrue(
        NativeStorageSupport.containsAny(
            bytes("x".repeat(70000) + "hdfs_atomic_write_dir"), MARKERS));
    assertTrue(
        NativeStorageSupport.containsAny(
            bytes("p".repeat(200000) + "hdfs_kerberos_ticket_cache_path"), MARKERS));
  }

  @Test
  void findsMarkerSplitAcrossChunkBoundaries() throws Exception {
    // The scan reads in blocks, so a marker that straddles two reads is the case that a naive
    // implementation misses.
    String padding = "p".repeat(64 * 1024 - 5);
    assertTrue(NativeStorageSupport.containsAny(bytes(padding + "hdfs_atomic_write_dir"), MARKERS));
  }

  @Test
  void ignoresLibraryWithoutTheBackend() throws Exception {
    // A stock library contains HDFS_USER_ but never the backend's option keys; a loose match on
    // "hdfs" would report a provider that is not there.
    assertFalse(
        NativeStorageSupport.containsAny(
            bytes("Baked HDFS_USER_ and HDFS_USI strings only"), MARKERS));
    assertFalse(NativeStorageSupport.containsAny(bytes(""), MARKERS));
  }

  @Test
  void onlyHdfsLocationsAreChecked() {
    NativeStorageSupport.requireSupported(null);
    NativeStorageSupport.requireSupported("s3://bucket/table");
    NativeStorageSupport.requireSupported("/tmp/table");
  }

  @Test
  void missingProviderNamesTheArtifactToUse() {
    UnsupportedOperationException error =
        assertThrows(
            UnsupportedOperationException.class,
            () -> NativeStorageSupport.checkSupported(false, "hdfs://namenode:8020/lance"));

    String message = error.getMessage();
    assertTrue(message.contains("hdfs://namenode:8020/lance"), message);
    assertTrue(message.contains("no HDFS provider"), message);
    assertTrue(message.contains("lance-spark-bundle-*-hdfs.jar"), message);
    assertTrue(message.contains("s3://"), message);
  }

  @Test
  void supportedProviderPassesTheCheck() {
    NativeStorageSupport.checkSupported(true, "hdfs://namenode:8020/lance");
  }

  @Test
  void nativeProviderErrorIsRewritten() {
    RuntimeException nativeError =
        new IllegalArgumentException(
            "Invalid user input: No object store provider found for scheme: 'hdfs'");

    RuntimeException rewritten = NativeStorageSupport.explain(nativeError);

    assertTrue(rewritten instanceof UnsupportedOperationException);
    assertTrue(rewritten.getMessage().contains("lance-spark-bundle-*-hdfs.jar"));
    assertSame(nativeError, rewritten.getCause());
  }

  @Test
  void otherErrorsAndOtherSchemesAreReturnedUntouched() {
    RuntimeException connection = new RuntimeException("Connection refused");
    assertSame(connection, NativeStorageSupport.explain(connection));

    RuntimeException s3 =
        new IllegalArgumentException("No object store provider found for scheme: 's3'");
    assertSame(s3, NativeStorageSupport.explain(s3));

    RuntimeException noSchemeText = new RuntimeException("something else entirely");
    assertSame(noSchemeText, NativeStorageSupport.explain(noSchemeText));
  }

  @Test
  void openingAnHdfsDatasetFailsBeforeTouchingStorage() {
    // Runs against the stock library; on a build with the hdfs feature the check is a no-op and
    // this test has nothing to assert.
    Assumptions.assumeFalse(
        NativeStorageSupport.nativeLibraryHasHdfsProvider(),
        "classpath already has the hdfs build");

    LanceSparkReadOptions options =
        LanceSparkReadOptions.builder().datasetUri("hdfs://namenode:8020/lance/t").build();

    UnsupportedOperationException error =
        assertThrows(
            UnsupportedOperationException.class, () -> Utils.openDatasetBuilder(options).build());

    assertTrue(error.getMessage().contains("lance-spark-bundle-*-hdfs.jar"), error.getMessage());
    assertTrue(error.getMessage().contains("hdfs://namenode:8020/lance/t"), error.getMessage());
  }

  @Test
  void hdfsPrefixIsCaseInsensitive() {
    assertTrue(NativeStorageSupport.startsWithHdfs("HDFS://namenode/lance"));
    assertFalse(NativeStorageSupport.startsWithHdfs("s3a://bucket/table"));
  }
}
