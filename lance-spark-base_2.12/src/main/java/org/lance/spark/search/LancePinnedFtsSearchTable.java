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

import org.lance.spark.LanceDataset;
import org.lance.spark.read.LanceScanBuilder;

import org.apache.spark.sql.connector.catalog.MetadataColumn;
import org.apache.spark.sql.connector.catalog.SupportsMetadataColumns;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

import java.io.Serializable;
import java.util.Set;

/**
 * The dataset a deferred {@code SEARCH(...)} reads from: the same table as the fused plan, plus the
 * place where the segment-parallel scan publishes the snapshot it planned on.
 *
 * <p>The deferred plan is two phases. The first phase is the ordinary distributed full-text scan -
 * {@link org.lance.spark.read.LanceScanBuilder} still decides whether the query can run one task
 * per FTS index segment - narrowed to {@code _score} and {@code _rowid}. The second phase fetches
 * the payload for the global winners by row id, and it must read the snapshot the first phase
 * searched: opening "latest" a second time would attach payload to rows the search never saw. The
 * scan pins that snapshot while it plans (as it must for its own tasks) and records it in the
 * {@link LanceSearchVersionPin} handed to this table, which is the same pin the fetch node reads.
 *
 * <p>Everything else delegates to the dataset: this wrapper adds a driver-local rendezvous, not a
 * second way to read a Lance table.
 */
public class LancePinnedFtsSearchTable
    implements SupportsRead, SupportsMetadataColumns, Serializable {
  private static final long serialVersionUID = -6357219449215465218L;

  private final LanceDataset delegate;
  private final LanceSearchVersionPin versionPin;

  public LancePinnedFtsSearchTable(LanceDataset delegate, LanceSearchVersionPin versionPin) {
    this.delegate = delegate;
    this.versionPin = versionPin;
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    // LanceDataset always builds a LanceScanBuilder; the wrapper forwards the whole pushdown
    // protocol to it rather than reimplementing how an FTS query becomes a scan.
    return new LancePinnedFtsSearchScanBuilder(
        (LanceScanBuilder) delegate.newScanBuilder(options), versionPin);
  }

  @Override
  public String name() {
    return delegate.name();
  }

  @Override
  public StructType schema() {
    return delegate.schema();
  }

  @Override
  public Set<TableCapability> capabilities() {
    return delegate.capabilities();
  }

  @Override
  public MetadataColumn[] metadataColumns() {
    return delegate.metadataColumns();
  }
}
