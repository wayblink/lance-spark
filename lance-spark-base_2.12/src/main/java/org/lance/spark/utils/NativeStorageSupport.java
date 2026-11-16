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

import org.apache.spark.TaskContext;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/**
 * Detects whether the Lance native library on this classpath can serve a given storage scheme.
 *
 * <p>HDFS is a compile-time feature of {@code lance-jni}: the stock {@code lance-core} artifacts do
 * not contain the provider, so {@code hdfs://} fails deep inside the native library with {@code No
 * object store provider found for scheme: 'hdfs'}, after the job has already started. That error
 * names neither the cause nor the fix. This class turns it into a failure at the first use — or at
 * catalog start-up — and says which artifact is needed.
 *
 * <p>The feature leaves distinctive strings in the shared library (the storage option keys the HDFS
 * backend reads), so the library itself answers the question without opening a dataset: no
 * connection attempt, no JVM inside the JVM, no network. The scan runs once per JVM on the driver.
 * On executors it is skipped — they open datasets in tasks, the driver has already validated the
 * classpath there, and a 200 MB scan per executor buys nothing.
 */
public final class NativeStorageSupport {

  public static final String HDFS_SCHEME = "hdfs://";

  /** Resource names used by {@code org.lance.JniLoader}, in its lookup order. */
  private static final String[] FALLBACK_RESOURCES = {
    "/nativelib/darwin-aarch64/liblance_jni.dylib",
    "/nativelib/darwin-x86-64/liblance_jni.dylib",
    "/nativelib/linux-x86-64/liblance_jni.so",
    "/nativelib/linux-aarch64/liblance_jni.so",
    "/nativelib/liblance_jni.so",
    "/nativelib/liblance_jni.dylib"
  };

  /**
   * Strings that only exist when an HDFS client is linked in. {@code hdfs_native} is the pure-Rust
   * client's crate path, which both providers route through; the two option keys belong to the JNI
   * backend. Generic words like "hdfs" are useless here — the stock library already contains {@code
   * HDFS_USER_}, so a loose match would report a provider that is not there.
   */
  private static final byte[][] HDFS_MARKERS = {
    ascii("hdfs_native"), ascii("hdfs_atomic_write_dir"), ascii("hdfs_kerberos_ticket_cache_path")
  };

  private static final String PROVIDER_MISSING = "No object store provider found for scheme";

  /**
   * Escape hatch for an unusual build whose library does not carry the marker strings: the check is
   * then skipped and the native error is still rewritten. Set in an environment where the artifact
   * is known good.
   */
  private static final String SKIP_CHECK_ENV = "LANCE_SKIP_STORAGE_SCHEME_CHECK";

  /** {@code null} until the library has been asked once. */
  private static volatile Boolean hdfsProviderPresent;

  private NativeStorageSupport() {}

  /**
   * Fails fast when {@code location} needs HDFS and the native library cannot provide it.
   *
   * @param location a dataset URI, a catalog root, or a namespace property value
   */
  public static void requireSupported(String location) {
    if (location == null || !startsWithHdfs(location)) {
      return;
    }
    if (TaskContext.get() != null || skipRequested()) {
      // An executor task: the driver validated the classpath, and the native error is translated
      // by explain() if it is still hit.
      return;
    }
    checkSupported(nativeLibraryHasHdfsProvider(), location);
  }

  private static boolean skipRequested() {
    String value = System.getenv(SKIP_CHECK_ENV);
    return value != null && !value.isEmpty() && !value.equalsIgnoreCase("false");
  }

  /** Whether the loaded library reports the HDFS provider. Cached for the life of the JVM. */
  public static boolean nativeLibraryHasHdfsProvider() {
    Boolean known = hdfsProviderPresent;
    if (known == null) {
      known = scanForHdfsProvider();
      hdfsProviderPresent = known;
    }
    return known;
  }

  /** Visible for tests: reset the cached answer. */
  static void resetCache() {
    hdfsProviderPresent = null;
  }

  /** The decision itself, without touching the library — so both branches are testable. */
  static void checkSupported(boolean providerPresent, String location) {
    if (!providerPresent) {
      throw new UnsupportedOperationException(missingProviderMessage(location));
    }
  }

  static String missingProviderMessage(String location) {
    return "Cannot access '"
        + location
        + "': the Lance native library on this Spark classpath has no HDFS provider. HDFS is a"
        + " compile-time feature of lance-jni and the stock lance-core / lance-spark bundles"
        + " (12.0.0 through 15.x) do not include it, so hdfs:// paths cannot be opened, created or"
        + " committed with them. Use a bundle built with the hdfs feature"
        + " (lance-spark-bundle-*-hdfs.jar), or keep the dataset on an object store (s3://, gs://,"
        + " az://, oss://).";
  }

  /**
   * Rewrites the native provider error with the same guidance, for paths that reach the library
   * before this class can check them (a namespace service returning an hdfs:// location, or an
   * executor task). Every other error is returned unchanged.
   *
   * @param error an error thrown by a dataset open or write
   * @return the error to throw instead
   */
  public static RuntimeException explain(RuntimeException error) {
    String message = error.getMessage();
    if (message == null || !message.contains(PROVIDER_MISSING)) {
      return error;
    }
    String scheme = schemeIn(message);
    if (scheme == null || !scheme.equalsIgnoreCase("hdfs")) {
      return error;
    }
    UnsupportedOperationException translated =
        new UnsupportedOperationException(missingProviderMessage("hdfs://"));
    translated.initCause(error);
    return translated;
  }

  static boolean startsWithHdfs(String location) {
    return location.regionMatches(true, 0, HDFS_SCHEME, 0, HDFS_SCHEME.length());
  }

  /** Extracts the scheme from the native error text, e.g. {@code ... scheme: 'hdfs'}. */
  private static String schemeIn(String message) {
    int start = message.indexOf("scheme:");
    if (start < 0) {
      return null;
    }
    int quote = message.indexOf('\'', start);
    if (quote < 0) {
      return null;
    }
    int end = message.indexOf('\'', quote + 1);
    if (end < 0) {
      return null;
    }
    return message.substring(quote + 1, end);
  }

  /**
   * Scans the library the loader will use — {@code getResourceAsStream} resolves to the first
   * classpath entry, which is exactly what {@code JarJniLoader} extracts — for the HDFS markers.
   * Returns {@code false} when no library resource is packaged for this platform, and lets the
   * native error speak in that case rather than failing a valid classpath.
   */
  private static boolean scanForHdfsProvider() {
    for (String resource : libraryResources()) {
      try (InputStream library = org.lance.Dataset.class.getResourceAsStream(resource)) {
        if (library == null) {
          continue;
        }
        return containsAny(library, HDFS_MARKERS);
      } catch (IOException e) {
        return false;
      }
    }
    return false;
  }

  /**
   * The platform-scoped resource path the loader computes. {@code JarJniLoader} resolves {@code
   * /nativelib/<Platform.RESOURCE_PREFIX>/liblance_jni.so}; asking jar-jni itself keeps this in
   * step if a new platform is added. The fallbacks cover a classpath where jar-jni is not visible,
   * and the un-scoped names cover a future flat layout.
   */
  static String[] libraryResources() {
    String fromLoader = libraryResourceFromJarJni();
    if (fromLoader == null) {
      return FALLBACK_RESOURCES;
    }
    String[] resources = new String[FALLBACK_RESOURCES.length + 1];
    resources[0] = fromLoader;
    System.arraycopy(FALLBACK_RESOURCES, 0, resources, 1, FALLBACK_RESOURCES.length);
    return resources;
  }

  static String libraryResourceFromJarJni() {
    try {
      Class<?> platform = Class.forName("io.questdb.jar.jni.Platform");
      Class<?> conventions = Class.forName("io.questdb.jar.jni.PlatformConventions");
      String prefix = (String) platform.getField("RESOURCE_PREFIX").get(null);
      String libPrefix = (String) conventions.getField("LIB_PREFIX").get(null);
      String libSuffix = (String) conventions.getField("LIB_SUFFIX").get(null);
      return "/nativelib/" + prefix + "/" + libPrefix + "lance_jni" + libSuffix;
    } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
      return null;
    }
  }

  /** Streaming search for any of {@code markers}; bounded by the stream's own length. */
  static boolean containsAny(InputStream stream, byte[][] markers) throws IOException {
    int longest = 0;
    for (byte[] marker : markers) {
      longest = Math.max(longest, marker.length);
    }
    byte[] window = new byte[Math.max(longest * 2, 64 * 1024)];
    int carried = 0;
    int read;
    while ((read = stream.read(window, carried, window.length - carried)) > 0) {
      int filled = carried + read;
      for (byte[] marker : markers) {
        if (indexOf(window, filled, marker) >= 0) {
          return true;
        }
      }
      carried = Math.min(longest - 1, filled);
      System.arraycopy(window, filled - carried, window, 0, carried);
    }
    return false;
  }

  private static int indexOf(byte[] haystack, int length, byte[] needle) {
    outer:
    for (int i = 0; i <= length - needle.length; i++) {
      for (int j = 0; j < needle.length; j++) {
        if (haystack[i + j] != needle[j]) {
          continue outer;
        }
      }
      return i;
    }
    return -1;
  }

  private static byte[] ascii(String value) {
    return value.getBytes(StandardCharsets.US_ASCII);
  }
}
