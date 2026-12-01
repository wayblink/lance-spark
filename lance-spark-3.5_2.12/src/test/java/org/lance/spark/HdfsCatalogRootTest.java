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

import org.lance.spark.utils.NativeStorageSupport;

import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A catalog whose root needs HDFS must fail when it is created, not when the first table is read.
 *
 * <p>Runs only on a classpath whose native library lacks the provider — the case the stock bundles
 * ship — because that is the case the check exists for.
 */
class HdfsCatalogRootTest {

  private static String rootCauseMessage(Throwable error) {
    Throwable current = error;
    while (current.getCause() != null) {
      current = current.getCause();
    }
    String message = current.getMessage();
    return message == null ? current.toString() : message;
  }

  @Test
  void catalogCreationFailsWhenTheLibraryHasNoHdfsProvider() {
    Assumptions.assumeFalse(
        NativeStorageSupport.nativeLibraryHasHdfsProvider(),
        "classpath already has the hdfs build");

    String catalogName = "hdfs_root_" + UUID.randomUUID().toString().replace("-", "");
    SparkSession spark =
        SparkSession.builder()
            .appName("hdfs-root-rejected")
            .master("local[1]")
            .config("spark.ui.enabled", "false")
            .config(
                "spark.sql.catalog." + catalogName, "org.lance.spark.LanceNamespaceSparkCatalog")
            .config("spark.sql.catalog." + catalogName + ".impl", "dir")
            .config("spark.sql.catalog." + catalogName + ".root", "hdfs://namenode:8020/lance")
            .getOrCreate();

    try {
      Exception error =
          assertThrows(
              Exception.class,
              () -> {
                // Initialising the catalog is what applies the root; no namespace is contacted
                // because the scheme check runs first.
                spark.sessionState().catalogManager().catalog(catalogName);
                spark.sql("CREATE NAMESPACE " + catalogName + ".probe");
              });

      String message = rootCauseMessage(error);
      assertTrue(message.contains("no HDFS provider"), message);
      assertTrue(message.contains("lance-spark-bundle-*-hdfs.jar"), message);
    } finally {
      spark.stop();
    }
  }
}
