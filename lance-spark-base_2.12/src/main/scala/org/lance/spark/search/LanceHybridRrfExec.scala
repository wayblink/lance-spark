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

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.physical.{AllTuples, Distribution, Partitioning, SinglePartition}
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{BinaryType, DataType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Both raw scan branches feed one shuffle stage through Union. A single reduce task consumes
 * candidates in scheduling order, retaining only each side's best distinct candidates before RRF.
 * No child collect or side-specific global sort serializes the two search jobs.
 */
case class LanceHybridRrfExec(
    child: SparkPlan,
    candidates: Int,
    k: Int,
    offset: Int,
    rrfK: Float,
    side: Attribute,
    rowId: Attribute,
    metric: Attribute,
    payload: Seq[Attribute],
    columns: Seq[Attribute]) extends UnaryExecNode {
  override def output: Seq[Attribute] = columns
  override def nodeName: String = "LanceHybridRrf"
  override def requiredChildDistribution: Seq[Distribution] = Seq(AllTuples)
  override def outputPartitioning: Partitioning = SinglePartition

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numInputRows" -> SQLMetrics.createMetric(sparkContext, "segment candidates"),
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "hybrid winners"))

  override protected def doExecute(): RDD[InternalRow] = {
    val sidePosition = child.output.indexWhere(_.exprId == side.exprId)
    val rowIdPosition = child.output.indexWhere(_.exprId == rowId.exprId)
    val metricPosition = child.output.indexWhere(_.exprId == metric.exprId)
    require(
      Seq(sidePosition, rowIdPosition, metricPosition).forall(_ >= 0),
      "hybrid candidate columns are missing")
    val payloadPositions = payload.map(a => child.output.indexWhere(_.exprId == a.exprId))
    require(payloadPositions.forall(_ >= 0), "hybrid candidate payload columns are missing")
    val payloadTypes = payload.map(_.dataType)
    val carriedNames = columns.map(_.name).filterNot(name =>
      Set("_rowid", "_distance", "_score", "_relevance_score").contains(name))
    val bound = candidates
    val count = k
    val skip = offset
    val constant = rrfK
    val names = columns.map(_.name)
    val schema = StructType(columns.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))
    val inputRows = metrics("numInputRows")
    val outputRows = metrics("numOutputRows")
    child.execute().mapPartitions { rows =>
      val merge = new LanceHybridRrf(bound, count, skip, constant)
      rows.foreach { row =>
        inputRows.add(1)
        val id = row.getLong(rowIdPosition)
        val value = if (row.isNullAt(metricPosition)) None else Some(row.getFloat(metricPosition))
        val carried = payloadPositions.zip(payloadTypes).map { case (position, dataType) =>
          if (row.isNullAt(position)) null
          else copyVariableLength(row.get(position, dataType), dataType)
        }
        row.getInt(sidePosition) match {
          case 0 => merge.addVector(id, value, carried)
          case 1 => merge.addFullText(id, value, carried)
          case other => throw new IllegalStateException(s"Unknown hybrid side $other")
        }
      }
      val project = UnsafeProjection.create(schema)
      merge.result().iterator.map { result =>
        outputRows.add(1)
        val values: Array[Any] = names.map {
          case "_rowid" => result.rowId
          case "_distance" => result.distance.map(_.asInstanceOf[Any]).orNull
          case "_score" => result.score.map(_.asInstanceOf[Any]).orNull
          case "_relevance_score" => result.relevance
          case other => result.payload(carriedNames.indexOf(other))
        }.toArray
        project(new GenericInternalRow(values)).copy()
      }
    }
  }

  /**
   * The candidate row Spark hands to this node is reused between iterations, and a string or
   * binary value read from it is a view over that row's bytes. The merge keeps values for the
   * final winners, so a retained view would show the last candidate's bytes instead of its own.
   * Copy the variable-length payload before storing it.
   */
  private def copyVariableLength(value: Any, dataType: DataType): Any = dataType match {
    case StringType => value.asInstanceOf[UTF8String].copy()
    case BinaryType => value.asInstanceOf[Array[Byte]].clone()
    case _ => value
  }

  override protected def withNewChildInternal(newChild: SparkPlan): LanceHybridRrfExec =
    LanceHybridRrfExec(newChild, candidates, k, offset, rrfK, side, rowId, metric, payload, columns)
}
