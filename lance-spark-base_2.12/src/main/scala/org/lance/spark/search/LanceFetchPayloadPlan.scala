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
package org.lance.spark.search

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, NamedExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.types.StructType

/**
 * The deferred-payload shape of a search: the ranked, narrow winners plus a
 * [[LanceFetchPayload]] that materializes the payload for exactly those rows.
 *
 * <p>`VECTOR_SEARCH`, `SEARCH` and the `lance_match` plan rewrite all end in this node, so the
 * column-identity rules it depends on live here once: the payload columns become aliases over
 * [[LancePayloadPlaceholder]] - attributes of the child with the declared type, whose values the
 * fetch replaces - while the narrow columns (`_distance`/`_score`, `_rowid`, `query_index`) are
 * passed through by name. The fetch node's output is the child projection's output, so the caller
 * sees `outputSchema` in the order it declared.
 */
private[spark] object LanceFetchPayloadPlan {

  /**
   * Wraps `winners` in the payload fetch.
   *
   * @param winners the global top-k, in rank order, carrying only the narrow columns
   * @param outputSchema the columns the fetch produces, in their eventual order
   * @param payloadNames the columns of `outputSchema` materialized by row id
   * @param narrowColumns the internal columns `winners` carries, in its output order
   * @param rankingColumn the narrow column that holds the rank value
   */
  def attach(
      winners: LogicalPlan,
      outputSchema: StructType,
      payloadNames: Seq[String],
      narrowColumns: Seq[String],
      rankingColumn: String,
      isBatch: Boolean,
      source: LanceFetchPayloadSource,
      settings: LancePayloadDeferral.Settings,
      rangeGrouping: Boolean,
      versionPin: LanceSearchVersionPin): LogicalPlan = {
    // The payload columns have to be attributes of the child, not invented ones: Spark rejects a
    // plan whose output names attributes its input does not provide. They are null placeholders
    // here and this node replaces their values with the fetched payload; the scan below never reads
    // them, because the placeholder references no input column.
    val childProjection: Seq[NamedExpression] = outputSchema.fields.map { field =>
      if (payloadNames.contains(field.name)) {
        Alias(
          LancePayloadPlaceholder(field.name, field.dataType, field.nullable),
          field.name)(
          NamedExpression.newExprId,
          Seq.empty,
          Some(field.metadata),
          Seq.empty): NamedExpression
      } else {
        columnOf(winners, field.name)
      }
    }.toSeq
    val child = Project(childProjection, winners)
    // The placeholder carries the declared data type and nullability, so the node's output can
    // simply mirror the child: a NOT NULL payload column stays NOT NULL.
    val columns = child.output
    val fetched = columns.filter(column => payloadNames.contains(column.name))
    LanceFetchPayload(
      child,
      columns,
      fetched,
      narrowColumns,
      rankingColumn,
      isBatch,
      source,
      settings.chunkRows,
      settings.fetchTasks,
      rangeGrouping,
      versionPin)
  }

  /** The attribute `name` of `plan`'s output; a missing one is a bug in the caller's schema. */
  def columnOf(plan: LogicalPlan, name: String): Attribute =
    plan.output
      .find(attr => attr.name == name)
      .getOrElse {
        throw new IllegalStateException(s"Internal column $name is missing from the search plan.")
      }
}
