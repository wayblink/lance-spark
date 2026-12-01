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

import org.lance.spark.read.LanceScanBuilder;

import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.SupportsPushDownAggregates;
import org.apache.spark.sql.connector.read.SupportsPushDownLimit;
import org.apache.spark.sql.connector.read.SupportsPushDownOffset;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.connector.read.SupportsPushDownTopN;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.types.StructType;

/**
 * Forwards the whole scan-building protocol to the connector's own {@link LanceScanBuilder} and
 * publishes the snapshot of the built scan to the deferred payload fetch.
 *
 * <p>Deferral must not change how a query is planned - whether it runs one task per FTS segment,
 * how the top-k bound reaches the scan, which predicates are pushed - so every pushdown is
 * forwarded instead of reimplemented. Only {@link #build()} is different: if the resulting scan is
 * the segment-parallel FTS scan, its pinned version is recorded in the fetch's {@link
 * LanceSearchVersionPin}. Any other scan means the deferred plan cannot be served (the fetch would
 * have no snapshot to read), so it fails here, at planning, instead of at execution.
 */
public class LancePinnedFtsSearchScanBuilder
    implements SupportsPushDownRequiredColumns,
        SupportsPushDownV2Filters,
        SupportsPushDownLimit,
        SupportsPushDownOffset,
        SupportsPushDownTopN,
        SupportsPushDownAggregates {

  private final LanceScanBuilder delegate;
  private final LanceSearchVersionPin versionPin;

  public LancePinnedFtsSearchScanBuilder(
      LanceScanBuilder delegate, LanceSearchVersionPin versionPin) {
    this.delegate = delegate;
    this.versionPin = versionPin;
  }

  @Override
  public void pruneColumns(StructType requiredSchema) {
    delegate.pruneColumns(requiredSchema);
  }

  @Override
  public Predicate[] pushPredicates(Predicate[] predicates) {
    return delegate.pushPredicates(predicates);
  }

  @Override
  public Predicate[] pushedPredicates() {
    return delegate.pushedPredicates();
  }

  @Override
  public boolean pushLimit(int limit) {
    return delegate.pushLimit(limit);
  }

  @Override
  public boolean pushOffset(int offset) {
    return delegate.pushOffset(offset);
  }

  @Override
  public boolean pushTopN(SortOrder[] orders, int limit) {
    return delegate.pushTopN(orders, limit);
  }

  @Override
  public boolean pushAggregation(Aggregation aggregation) {
    return delegate.pushAggregation(aggregation);
  }

  @Override
  public boolean isPartiallyPushed() {
    return delegate.isPartiallyPushed();
  }

  @Override
  public Scan build() {
    Scan scan = delegate.build();
    if (!(scan instanceof LanceDistributedFtsScan)) {
      throw new IllegalStateException(
          "A deferred SEARCH payload needs the segment-parallel full-text scan, but the query"
              + " planned "
              + scan.getClass().getName()
              + ". The payload is deferred only when the query is one simple match on one column"
              + " with no pushed filter, when "
              + DistributedFtsSettings.ENABLED_CONF
              + "=true, and when the table is not read from a branch or tag. Set "
              // The switch lives on the Scala companion; read it from there so the name has one
              // definition rather than a copy in this message.
              + LancePayloadDeferral$.MODULE$.ModeConf()
              + "=off to read the payload inside the scan instead.");
    }
    ((LanceDistributedFtsScan) scan).publishVersionTo(versionPin);
    return scan;
  }
}
