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
package org.lance.spark;

import org.lance.CacheBackendConfig;
import org.lance.Dataset;
import org.lance.Session;
import org.lance.namespace.DirectoryNamespace;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.spark.utils.Utils;

import org.apache.arrow.memory.BufferAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LanceRuntimeCacheBackendTest {

  @AfterEach
  void clearSessions() {
    LanceRuntime.clearGlobalSession();
  }

  @Test
  void createsAndReusesSessionFromBackendUris() {
    Session session =
        LanceRuntime.session("cache-uri", "moka://?capacity=1048576", "moka://?capacity=524288");

    assertSame(
        session,
        LanceRuntime.session("cache-uri", "moka://?capacity=1048576", "moka://?capacity=524288"));
  }

  @Test
  void rejectsChangingBackendAfterCatalogSessionIsCreated() {
    LanceRuntime.session("cache-switch", "moka://?capacity=1048576", "moka://?capacity=524288");

    IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () ->
                LanceRuntime.session(
                    "cache-switch", "moka://?capacity=2097152", "moka://?capacity=524288"));

    assertTrue(error.getMessage().contains("already initialized"));
  }

  @Test
  void switchesBackendConfigurationByCatalog() {
    Session smallCache =
        LanceRuntime.session("small-cache", "moka://?capacity=1048576", "moka://?capacity=524288");
    Session largeCache =
        LanceRuntime.session("large-cache", "moka://?capacity=2097152", "moka://?capacity=1048576");

    assertFalse(smallCache.isSameAs(largeCache));
  }

  @Test
  void configuredSessionIsUsedToOpenRealDataset() {
    String indexBackend = "moka://?capacity=1048576";
    String metadataBackend = "moka://?capacity=524288";
    LanceSparkReadOptions readOptions =
        LanceSparkReadOptions.builder()
            .datasetUri(TestUtils.TestTable1Config.datasetUri)
            .catalogName("dataset-cache")
            .indexCacheBackend(indexBackend)
            .metadataCacheBackend(metadataBackend)
            .build();

    try (Dataset dataset = Utils.openDatasetBuilder(readOptions).build()) {
      assertEquals(TestUtils.TestTable1Config.expectedValues.size(), dataset.countRows());
      assertTrue(
          dataset
              .session()
              .isSameAs(LanceRuntime.session("dataset-cache", indexBackend, metadataBackend)));
    }
  }

  @Test
  void registersStructuredJavaSdkSession() {
    Session registered =
        Session.builder()
            .indexCacheBackend(
                CacheBackendConfig.builder("moka").option("capacity", "1048576").build())
            .metadataCacheBackend(
                CacheBackendConfig.builder("moka").option("capacity", "524288").build())
            .build();

    LanceRuntime.registerSession("structured-cache", registered);

    assertSame(registered, LanceRuntime.session("structured-cache"));
  }

  @Test
  void rejectsReplacingRegisteredSession() {
    Session first = Session.builder().build();
    Session second = Session.builder().build();
    try {
      LanceRuntime.registerSession("registered-cache", first);
      IllegalStateException error =
          assertThrows(
              IllegalStateException.class,
              () -> LanceRuntime.registerSession("registered-cache", second));
      assertTrue(error.getMessage().contains("already initialized"));
    } finally {
      second.close();
    }
  }

  /**
   * A namespace open must reuse the catalog session. lance-core 14.0.3 rebuilds the read options
   * inside its namespace path without carrying the session over, so without the connector restoring
   * it every executor task gets private caches and private object store clients.
   */
  @Test
  void namespaceOpenedDatasetSharesTheCatalogSession(@TempDir Path tempDir) throws IOException {
    String tableName = copyExampleDataset(tempDir);
    String catalog = "namespace-session";
    String indexBackend = "moka://?capacity=1048576";
    String metadataBackend = "moka://?capacity=524288";
    DirectoryNamespace namespace = connectDirNamespace(dirNamespaceProperties(tempDir));

    try (Dataset dataset =
        Utils.openDatasetBuilder(
                namespaceReadOptions(catalog, indexBackend, metadataBackend, namespace, tableName))
            .build()) {
      assertTrue(
          dataset.session().isSameAs(LanceRuntime.session(catalog, indexBackend, metadataBackend)),
          "a namespace open must reuse the catalog session");
    } finally {
      namespace.close();
    }
  }

  /**
   * The runtime-namespace branch is the one executors and the driver use for tables opened by a
   * {@code spark.sql.catalog.<name>.impl} catalog, so it has to reuse the catalog session too.
   */
  @Test
  void runtimeNamespaceOpenedDatasetSharesTheCatalogSession(@TempDir Path tempDir)
      throws IOException {
    String tableName = copyExampleDataset(tempDir);
    String catalog = "runtime-namespace-session";
    String indexBackend = "moka://?capacity=1048576";
    String metadataBackend = "moka://?capacity=524288";
    LanceSparkReadOptions readOptions =
        LanceSparkReadOptions.builder()
            .datasetUri(TestUtils.TestTable1Config.datasetUri)
            .catalogName(catalog)
            .indexCacheBackend(indexBackend)
            .metadataCacheBackend(metadataBackend)
            .build();

    try (Dataset dataset =
        Utils.openDatasetBuilder(readOptions)
            .runtimeNamespace(
                "dir", dirNamespaceProperties(tempDir), Collections.singletonList(tableName))
            .build()) {
      assertTrue(
          dataset.session().isSameAs(LanceRuntime.session(catalog, indexBackend, metadataBackend)),
          "a runtime namespace open must reuse the catalog session");
    }
  }

  /**
   * Only the native namespace implementations share the catalog session. A namespace implemented in
   * Java is opened and closed by the task that created it, and a cached object store keyed on that
   * namespace could outlive its client and fail to refresh credentials, so those opens keep a
   * session of their own.
   */
  @Test
  void javaImplementedNamespaceKeepsAPrivateSession(@TempDir Path tempDir) throws IOException {
    String tableName = copyExampleDataset(tempDir);
    String catalog = "java-namespace-session";
    String indexBackend = "moka://?capacity=1048576";
    String metadataBackend = "moka://?capacity=524288";
    DirectoryNamespace delegate = connectDirNamespace(dirNamespaceProperties(tempDir));
    LanceNamespace javaNamespace = new JavaImplementedNamespace(delegate);

    try (Dataset dataset =
        Utils.openDatasetBuilder(
                namespaceReadOptions(
                    catalog, indexBackend, metadataBackend, javaNamespace, tableName))
            .build()) {
      assertFalse(
          dataset.session().isSameAs(LanceRuntime.session(catalog, indexBackend, metadataBackend)),
          "a Java-implemented namespace must keep a session of its own");
    } finally {
      delegate.close();
    }
  }

  private static LanceSparkReadOptions namespaceReadOptions(
      String catalog,
      String indexCacheBackend,
      String metadataCacheBackend,
      LanceNamespace namespace,
      String tableName) {
    return LanceSparkReadOptions.builder()
        .datasetUri(TestUtils.TestTable1Config.datasetUri)
        .namespace(namespace)
        .tableId(Collections.singletonList(tableName))
        .catalogName(catalog)
        .indexCacheBackend(indexCacheBackend)
        .metadataCacheBackend(metadataCacheBackend)
        .build();
  }

  private static Map<String, String> dirNamespaceProperties(Path root) {
    Map<String, String> properties = new HashMap<>();
    properties.put("root", root.toString());
    // Root-level tables are "<table>.lance" directories; manifest mode would need a commit first.
    properties.put("manifest_enabled", "false");
    properties.put("dir_listing_enabled", "true");
    return properties;
  }

  private static DirectoryNamespace connectDirNamespace(Map<String, String> properties) {
    return (DirectoryNamespace) LanceNamespace.connect("dir", properties, LanceRuntime.allocator());
  }

  /** Copies the example dataset so the namespace root can be a temporary directory. */
  private static String copyExampleDataset(Path targetRoot) throws IOException {
    String tableName = TestUtils.TestTable1Config.datasetName;
    URL resource = TestUtils.class.getResource("/example_db/" + tableName + ".lance");
    assertNotNull(resource, "example dataset resource is missing");
    Path source;
    try {
      source = Paths.get(resource.toURI());
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException("example dataset resource is not a file URI", e);
    }
    Path target = targetRoot.resolve(tableName + ".lance");
    try (Stream<Path> paths = Files.walk(source)) {
      paths.forEach(
          path -> {
            try {
              Path destination = target.resolve(source.relativize(path).toString());
              if (Files.isDirectory(path)) {
                Files.createDirectories(destination);
              } else {
                Files.createDirectories(destination.getParent());
                Files.copy(path, destination, StandardCopyOption.REPLACE_EXISTING);
              }
            } catch (IOException e) {
              throw new UncheckedIOException(e);
            }
          });
    }
    return tableName;
  }

  /** A namespace implemented in Java, as Glue, Hive, Iceberg, Unity and Polaris are. */
  private static final class JavaImplementedNamespace implements LanceNamespace {
    private final LanceNamespace delegate;

    JavaImplementedNamespace(LanceNamespace delegate) {
      this.delegate = delegate;
    }

    @Override
    public void initialize(Map<String, String> properties, BufferAllocator allocator) {
      // The delegate is already initialized; the JNI wrapper never re-initializes this object.
    }

    @Override
    public String namespaceId() {
      return "java::" + delegate.namespaceId();
    }

    @Override
    public DescribeTableResponse describeTable(DescribeTableRequest request) {
      return delegate.describeTable(request);
    }
  }
}
