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

import java.io.IOException;
import java.net.URI;

/**
 * Byte-level storage used by {@link FtsStatsSidecar}; one small object per key.
 *
 * <p>The interface exists so tests can inject a failing or in-memory store and so a later transport
 * (for example an object store without a Hadoop {@code FileSystem}) can replace the default one
 * without touching the planning code. Implementations may throw {@link IOException}: the sidecar
 * treats every failure as a cache miss.
 */
interface SidecarStore {

  /** The stored bytes, or {@code null} when no entry exists for the key. */
  byte[] read(URI entry) throws IOException;

  /** Stores the bytes; returns {@code false} when an entry already exists. */
  boolean write(URI entry, byte[] data) throws IOException;
}
