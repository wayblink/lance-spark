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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Optional;

/**
 * Persistent, version-scoped store for the BM25 corpus statistics a distributed full-text search
 * needs on the driver.
 *
 * <p>Layout: {@code
 * <dataset-root>/_lance_spark/fts_stats/<column>/v<version>-<sha256(query)>.json}. The directory
 * sits outside the directories Lance manages: entries under {@code _indices/<uuid>/} are treated as
 * index files by {@code cleanup_old_versions} and deleted once no retained manifest references the
 * UUID, while an unknown top-level directory is left alone.
 *
 * <p>Each entry is an immutable snapshot of one {@code (column, version, query)} triple:
 *
 * <pre>{@code
 * {
 *   "schema": "lance-spark-fts-stats/1",
 *   "column": "body",
 *   "version": 17,
 *   "indexFingerprint": "<sha256 of the ftsIndexSegments(column) JSON>",
 *   "queryText": "alpha beta",
 *   "statistics": {"total_tokens": 9, "num_docs": 6, "token_docs": {"alpha": 5, "beta": 3}}
 * }
 * }</pre>
 *
 * <p>{@code statistics} is the payload returned by {@code Dataset.ftsCorpusStatistics(column,
 * queryText)} stored verbatim; reading it back only re-serializes the same JSON tree, so the
 * payload the scan receives is semantically identical to a fresh native computation. An entry is
 * served only when the schema, column, version and query text match and the index fingerprint
 * equals the fingerprint of the segments currently describing the column. A committed version or a
 * rebuilt index therefore invalidates old entries instead of silently changing scores. Corrupt,
 * truncated or oversized entries are a miss; they are never an error.
 *
 * <p>The sidecar holds one entry per query text rather than one vocabulary-wide term-to-df map: the
 * native API tokenizes the query with the index analyzer before reading the per-segment
 * dictionaries, and the driver has no analyzer, so a query that was never computed cannot be
 * answered from the cache. A globally shared term dictionary needs an upstream API that exports the
 * whole vocabulary (tracked in the design document).
 */
final class FtsStatsSidecar {
  static final String FORMAT = "lance-spark-fts-stats/1";
  static final String RELATIVE_DIRECTORY = "_lance_spark/fts_stats";
  static final long MAX_ENTRY_BYTES = 8L * 1024 * 1024;

  private static final Logger LOG = LoggerFactory.getLogger(FtsStatsSidecar.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String STATISTICS = "statistics";

  private final SidecarStore store;

  FtsStatsSidecar(SidecarStore store) {
    this.store = store;
  }

  /** The statistics for this query at this index state, or empty when the entry is unusable. */
  Optional<byte[]> read(
      URI datasetRoot, long version, String column, String queryText, String indexFingerprint) {
    try {
      URI entry = entryUri(datasetRoot, version, column, queryText);
      byte[] bytes = store.read(entry);
      if (bytes == null || bytes.length == 0 || bytes.length > MAX_ENTRY_BYTES) {
        return Optional.empty();
      }
      JsonNode root = MAPPER.readTree(bytes);
      if (!matches(root, version, column, queryText, indexFingerprint)) {
        return Optional.empty();
      }
      return Optional.of(MAPPER.writeValueAsBytes(root.get(STATISTICS)));
    } catch (IOException | RuntimeException e) {
      LOG.debug("FTS statistics sidecar read failed: {}", e.toString());
      return Optional.empty();
    }
  }

  /**
   * Persists the payload for this query and index state. Best effort: every failure is reported as
   * an outcome, never thrown, so a read-only table keeps working from the in-memory cache.
   */
  WriteOutcome write(
      URI datasetRoot,
      long version,
      String column,
      String queryText,
      String indexFingerprint,
      byte[] statistics) {
    if (statistics == null) {
      return WriteOutcome.INVALID_PAYLOAD;
    }
    JsonNode payload;
    try {
      payload = MAPPER.readTree(statistics);
    } catch (IOException e) {
      return WriteOutcome.INVALID_PAYLOAD;
    }
    if (payload == null || !payload.isObject()) {
      return WriteOutcome.INVALID_PAYLOAD;
    }

    ObjectNode entry = MAPPER.createObjectNode();
    entry.put("schema", FORMAT);
    entry.put("column", column);
    entry.put("version", version);
    entry.put("indexFingerprint", indexFingerprint);
    entry.put("queryText", queryText);
    entry.set(STATISTICS, payload);

    try {
      URI target = entryUri(datasetRoot, version, column, queryText);
      return store.write(target, MAPPER.writeValueAsBytes(entry))
          ? WriteOutcome.WRITTEN
          : WriteOutcome.ALREADY_PRESENT;
    } catch (IOException | RuntimeException e) {
      LOG.debug("FTS statistics sidecar write failed: {}", e.toString());
      return WriteOutcome.FAILED;
    }
  }

  /** The URI of the entry for one query; the file name is stable and content addressed. */
  static URI entryUri(URI datasetRoot, long version, String column, String queryText) {
    String relative =
        RELATIVE_DIRECTORY
            + "/"
            + safeTableName(column)
            + "/v"
            + version
            + "-"
            + sha256(queryText)
            + ".json";
    String base = datasetRoot.toString();
    if (!base.endsWith("/")) {
      base = base + "/";
    }
    return URI.create(base + relative);
  }

  /** A stable fingerprint of the index state described by {@code ftsIndexSegments(column)}. */
  static String fingerprint(String segmentsJson) {
    return sha256(segmentsJson);
  }

  /** Parses a dataset root, resolving a plain local path against the file system. */
  static Optional<URI> parseRoot(String datasetRoot) {
    if (datasetRoot == null || datasetRoot.isEmpty()) {
      return Optional.empty();
    }
    try {
      URI uri = new URI(datasetRoot);
      if (uri.getScheme() != null) {
        return Optional.of(uri);
      }
      return Optional.of(new File(datasetRoot).getAbsoluteFile().toURI());
    } catch (URISyntaxException e) {
      LOG.debug(
          "The dataset root {} cannot be used for the sidecar: {}", datasetRoot, e.toString());
      return Optional.empty();
    }
  }

  private static boolean matches(
      JsonNode root, long version, String column, String queryText, String indexFingerprint) {
    return root != null
        && root.isObject()
        && FORMAT.equals(root.path("schema").asText())
        && root.path("version").isIntegralNumber()
        && root.path("version").asLong() == version
        && column.equals(root.path("column").asText())
        && queryText.equals(root.path("queryText").asText())
        && indexFingerprint.equals(root.path("indexFingerprint").asText())
        && root.path(STATISTICS).isObject();
  }

  /** A column name that is safe as a single path segment; shared with the vocabulary sidecar. */
  static String safeTableName(String column) {
    StringBuilder name = new StringBuilder();
    boolean changed = false;
    for (int i = 0; i < column.length() && i < 48; i++) {
      char c = column.charAt(i);
      if ((c >= 'a' && c <= 'z')
          || (c >= 'A' && c <= 'Z')
          || (c >= '0' && c <= '9')
          || c == '_'
          || c == '-'
          || c == '.') {
        name.append(c);
      } else {
        name.append('_');
        changed = true;
      }
    }
    if (changed || column.length() > 48) {
      name.append('-').append(sha256(column).substring(0, 12));
    }
    return name.length() == 0 ? "column" : name.toString();
  }

  private static String sha256(String value) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
      StringBuilder hex = new StringBuilder(hash.length * 2);
      for (byte b : hash) {
        hex.append(Character.forDigit((b >> 4) & 0xF, 16));
        hex.append(Character.forDigit(b & 0xF, 16));
      }
      return hex.toString();
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is required by the FTS statistics sidecar", e);
    }
  }

  /** What happened to a persistence attempt. */
  enum WriteOutcome {
    WRITTEN,
    ALREADY_PRESENT,
    FAILED,
    INVALID_PAYLOAD
  }
}
