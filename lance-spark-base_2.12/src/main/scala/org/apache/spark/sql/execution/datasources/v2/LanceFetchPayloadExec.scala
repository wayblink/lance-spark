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
package org.apache.spark.sql.execution.datasources.v2

import org.apache.arrow.memory.{BufferAllocator, RootAllocator}
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.sql.util.LanceArrowUtils
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.lance.spark.arrow.LanceArrowWriter
import org.lance.spark.search.{FetchRowIdRuns, LanceFetchPayloadSource, LancePayloadFetcher, LancePayloadMetrics, LanceSearchProjection, LanceSearchVersionPin}
import org.lance.spark.vectorized.LanceArrowColumnVector

import java.util.NoSuchElementException
import java.util.concurrent.{Callable, ExecutionException, Executors, Future}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * Counts the fetch work of the worker threads that share one fetcher. `AtomicLong` because the
 * reorder path calls this from several threads and merges the totals into the SQL metrics once.
 */
final private class CountingPayloadMetrics extends LancePayloadMetrics {
  private val requests = new AtomicLong()
  private val rows = new AtomicLong()
  private val bytes = new AtomicLong()

  override def add(requestCount: Int, rowCount: Long, decodedBytes: Long): Unit = {
    requests.addAndGet(requestCount)
    rows.addAndGet(rowCount)
    bytes.addAndGet(decodedBytes)
  }

  def totals: (Int, Long, Long) = (
    math.min(requests.get(), Int.MaxValue.toLong).toInt,
    rows.get(),
    bytes.get())
}

/**
 * A columnar batch whose columns own their Arrow vectors: `ColumnarBatch.close()` closes the
 * vectors, and this subclass also releases the allocator that backs them. Without it the
 * per-batch `RootAllocator` would outlive the batch until GC.
 */
final private class RankOrderedBatch(
    columns: Array[ColumnVector],
    numRows: Int,
    allocator: BufferAllocator)
  extends ColumnarBatch(columns, numRows) {

  override def close(): Unit = {
    try {
      super.close()
    } finally {
      allocator.close()
    }
  }
}

/**
 * Second phase of a deferred distributed search - vector or full text: the child produced the
 * global winners (`k` per query, in rank order) with only the ranking columns, and this node
 * materializes the payload for exactly those rows.
 *
 * <p>The winners are collected on the driver so the payload fetch can be split into bounded chunks
 * that each read by row id at the pinned snapshot; the collected data is `k x queries` rows of at
 * most three narrow columns. This is the same driver-side materialization Spark itself uses for a
 * scalar subquery, and it runs on the action thread while the plan executes - not during planning,
 * where a nested job could block Spark's DAGScheduler event thread.
 *
 * <p>A failed fetch task is retried by Spark and re-reads its chunk from the pinned snapshot, so a
 * retry produces the same rows: no state is carried across attempts.
 *
 * <p>A full-text query whose payload fits one task takes the `reorderByRank` path: the winners are
 * sorted by row id and split into whole row-id runs ([[FetchRowIdRuns]]), the runs are fetched in
 * parallel, and one final task puts every row back in the rank order the child produced using the
 * rank index recorded while sorting. That final task is the `Coalesce(1)` shape - the parallel
 * partitions are materialized inside it and reordered in memory - so the plan needs neither a
 * global `Sort` nor an `Exchange`. The other shapes keep the rank-contiguous slices.
 *
 * <p>The node does not publish an `outputOrdering`: the winners are ranked, but the fetch splits
 * them over several partitions, so claiming an order would be a per-partition claim an outer
 * `ORDER BY` cannot rely on. An outer sort therefore still sorts, which is what the fused plan
 * does as well.
 */
case class LanceFetchPayloadExec(
    child: SparkPlan,
    columns: Seq[Attribute],
    fetched: Seq[Attribute],
    narrowColumns: Seq[String],
    rankingColumn: String,
    isBatch: Boolean,
    source: LanceFetchPayloadSource,
    chunkRows: Int,
    fetchTasks: Int,
    rangeGrouping: Boolean,
    reorderByRank: Boolean,
    pin: LanceSearchVersionPin)
  extends UnaryExecNode {

  override def output: Seq[Attribute] = columns

  override def supportsColumnar: Boolean = true

  override def nodeName: String = "LanceFetchPayload"

  /**
   * Plan text names the columns and the chunk size only. `productIterator` would otherwise print
   * the credential holder, and a plan string reaches `EXPLAIN`, the Spark UI SQL page and the
   * event log's `physicalPlanDescription`.
   */
  override def stringArgs: Iterator[Any] =
    Iterator(
      fetched.map(_.name).mkString("[", ", ", "]"),
      narrowColumns.mkString("[", ", ", "]"),
      rankingColumn,
      isBatch,
      chunkRows,
      fetchTasks,
      rangeGrouping,
      reorderByRank)

  override lazy val metrics: Map[String, SQLMetric] =
    Map(
      "numDeferredPayloadRequests" -> SQLMetrics.createMetric(
        sparkContext,
        "number of takeRows requests for the deferred payload"),
      "numDeferredPayloadRows" -> SQLMetrics.createMetric(
        sparkContext,
        "number of rows read for the deferred payload"),
      "numDeferredPayloadBytes" -> SQLMetrics.createMetric(
        sparkContext,
        "decoded payload bytes read for the deferred payload"))

  private def payloadMetrics: LancePayloadMetrics = new LancePayloadMetrics {
    override def add(requests: Int, rows: Long, decodedBytes: Long): Unit = {
      if (requests > 0) {
        metrics("numDeferredPayloadRequests").add(requests)
      }
      if (rows > 0) {
        metrics("numDeferredPayloadRows").add(rows)
      }
      if (decodedBytes > 0) {
        metrics("numDeferredPayloadBytes").add(decodedBytes)
      }
    }
  }

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    // The narrow columns are the child's output minus the payload placeholders: a set difference,
    // not a name lookup, so a real table column called `query_index` is payload and cannot be
    // mistaken for the batch's internal one. The order has to be the planner's ranking layout.
    val fetchedNames = fetched.map(_.name).toSet
    val narrowIndexes =
      child.output.indices.filterNot(position => fetchedNames.contains(child.output(position).name))
    val narrow = narrowIndexes.map(child.output(_).name)
    if (narrow != narrowColumns) {
      throw new IllegalStateException(
        "A deferred vector search expects the narrow columns " + narrowColumns.mkString(
          "[",
          ", ",
          "]") +
          " below the payload fetch, but got " + narrow.mkString("[", ", ", "]"))
    }
    val distanceIndex = narrow.indexWhere(_ == rankingColumn)
    val rowIdIndex = narrow.indexWhere(_ == LancePayloadFetcher.ROW_ID_COLUMN)
    val queryIndexIndex = narrow.indexWhere(_ == LanceSearchProjection.QUERY_INDEX)
    if (distanceIndex < 0 || rowIdIndex < 0) {
      throw new IllegalStateException(
        "A deferred search needs " + rankingColumn + " and _rowid below the payload fetch, but " +
          "got " + narrow.mkString("[", ", ", "]"))
    }
    val distancePosition = narrowIndexes(distanceIndex)
    val rowIdPosition = narrowIndexes(rowIdIndex)
    val queryIndexPosition = if (queryIndexIndex >= 0) narrowIndexes(queryIndexIndex) else -1

    // The child already applied the global ranking, so its order and k rows per query are the
    // answer; only the row identities have to survive into the fetch. Extracting primitives keeps
    // this bounded by three columns per winner instead of copying whole rows.
    val winners: Array[(Long, Float, Int)] =
      child
        .execute()
        .mapPartitions { rows =>
          val collected = new ArrayBuffer[(Long, Float, Int)]()
          while (rows.hasNext) {
            val row = rows.next()
            val queryIndex = if (queryIndexPosition >= 0) row.getInt(queryIndexPosition) else -1
            collected += ((row.getLong(rowIdPosition), row.getFloat(distancePosition), queryIndex))
          }
          collected.iterator
        }
        .collect()

    val sc = sparkContext
    if (winners.isEmpty) {
      return sc.emptyRDD[ColumnarBatch]
    }

    // The scan recorded the snapshot while it planned its tasks, which happens after this plan was
    // built and before the collect above returned. A missing pin means the fetch would open
    // "latest" - exactly the race the deferred path must not have - so it fails instead.
    val pinned = Option(pin.lookup).getOrElse {
      throw new IllegalStateException(
        "The deferred VECTOR_SEARCH payload fetch found no pinned snapshot: the search did not " +
          "record the version it ran on. Refusing to read the payload from the latest version, " +
          "which could mix two snapshots. Disable " +
          "spark.sql.lance.search.payload.deferral.mode to use the fused plan.")
    }
    // The source was built while planning, when no version was known yet, so opening it as-is
    // would read latest. Handing the fetcher a copy with the pinned ref is what puts the payload
    // read on the same snapshot the ranking saw; the fetcher itself refuses an unpinned source.
    val pinnedSource = source.withReadOptions(pinned)
    val schema = StructType(columns.map(a => StructField(a.name, a.dataType, a.nullable)))
    // The reorder path runs its fetches on worker threads inside one task, so its counters have to
    // be atomic; the slice path reports straight into the SQL metrics from its own Spark tasks.
    val fetchMetrics = new CountingPayloadMetrics()
    val fetcher =
      new LancePayloadFetcher(
        pinnedSource,
        schema,
        fetched.map(_.name).asJava,
        narrow.asJava,
        rankingColumn,
        chunkRows,
        if (rangeGrouping && reorderByRank) fetchMetrics else payloadMetrics)

    if (rangeGrouping && reorderByRank) {
      return rankOrderedFetch(winners, fetcher, schema, fetchMetrics)
    }

    // Two independent bounds: chunkRows caps one takeRows request (the memory and IPC bound),
    // while fetchTasks caps how many Spark tasks the winners are split over. A task can issue
    // several requests, so a single query with winners = k is no longer one serial task just
    // because k <= chunkRows.
    val rowsPerRequest = math.max(chunkRows, 1)
    val slices: Seq[Array[(Long, Float, Int)]] =
      if (rangeGrouping) {
        // A single full-text query's winners are k rows, which chunkRows alone would keep on one
        // or two tasks. Split them into up to fetch.tasks contiguous rank slices: concatenating
        // the partitions in order still yields the ranking order, so no reorder is needed.
        val partitions = math.max(1, math.min(math.max(fetchTasks, 1), winners.length))
        val rowsPerTask = math.max(1, (winners.length + partitions - 1) / partitions)
        winners.grouped(rowsPerTask).toSeq
      } else {
        // The vector path keeps the historical split: one request-sized chunk per task. Its
        // winners can be `k x queries` (a 200k-row batch), so its natural partition count is the
        // row cap, not the small fetch.tasks cap that fits a single full-text query.
        winners.grouped(rowsPerRequest).toSeq
      }
    sc.parallelize(slices, slices.length).mapPartitions { sliceIterator =>
      sliceIterator.flatMap { slice =>
        slice.grouped(rowsPerRequest).flatMap { chunk =>
          val rowIds = new Array[Long](chunk.length)
          val distances = new Array[Float](chunk.length)
          val queryIndexes = new Array[Int](chunk.length)
          var i = 0
          while (i < chunk.length) {
            val winner = chunk(i)
            rowIds(i) = winner._1
            distances(i) = winner._2
            queryIndexes(i) = winner._3
            i += 1
          }
          fetcher.fetch(rowIds, distances, queryIndexes).asScala
        }
      }
    }
  }

  /**
   * Fetches the winners by contiguous row-id range in parallel, then rebuilds the ranking order on
   * one task from the rank index each row carries.
   *
   * <p>A range is the unit of fetch work: a task starts only at a run boundary, so it never cuts a
   * contiguous row-id range in half, and the ranges are balanced by run count. The fetch output is
   * row-id ordered, not rank ordered; the rank index recorded while sorting the winners lets the
   * final task place every row back at its ranked position. That task is the `Coalesce(1)` shape:
   * the parallel partitions are materialized inside it and the reorder is an in-memory permutation
   * of `k` rows, so no global `Sort` or `Exchange` is needed above the fetch.
   *
   * <p>The caller keeps this path only when the estimated payload fits the byte and row bounds, so
   * a batch-sized winner set keeps the rank-contiguous slices instead of gathering into one task.
   */
  private def rankOrderedFetch(
      winners: Array[(Long, Float, Int)],
      fetcher: LancePayloadFetcher,
      schema: StructType,
      fetchMetrics: CountingPayloadMetrics): RDD[ColumnarBatch] = {
    // Sort by row id and remember where each winner sat in the ranking. `sortBy` is stable, so
    // duplicate row ids keep the rank order the child produced.
    val byRowId = winners.zipWithIndex.sortBy { case ((rowId, _, _), _) => rowId }
    val rowCount = byRowId.length
    val rowIds = new Array[Long](rowCount)
    val distances = new Array[Float](rowCount)
    val queryIndexes = new Array[Int](rowCount)
    val ranks = new Array[Int](rowCount)
    var i = 0
    while (i < rowCount) {
      val ((rowId, distance, queryIndex), rank) = byRowId(i)
      rowIds(i) = rowId
      distances(i) = distance
      queryIndexes(i) = queryIndex
      ranks(i) = rank
      i += 1
    }
    val groups = FetchRowIdRuns.groups(rowIds, math.max(fetchTasks, 1))
    val timeZoneId = session.sessionState.conf.sessionLocalTimeZone
    val taskCount = math.max(1, groups.length)

    sparkContext.parallelize(Seq(0), 1).mapPartitions { _ =>
      val pool = Executors.newFixedThreadPool(taskCount)
      val futures = new ArrayBuffer[Future[Array[(Int, InternalRow)]]](groups.length)
      try {
        var group = 0
        while (group < groups.length) {
          val range = groups(group)
          futures += pool.submit(new Callable[Array[(Int, InternalRow)]] {
            override def call(): Array[(Int, InternalRow)] =
              fetchRowIdGroup(fetcher, range, rowIds, distances, queryIndexes, ranks)
          })
          group += 1
        }
        val fetched = futures.map { future =>
          try {
            future.get()
          } catch {
            case e: ExecutionException =>
              throw Option(e.getCause).getOrElse(e)
          }
        }.toSeq
        val totals = fetchMetrics.totals
        payloadMetrics.add(totals._1, totals._2, totals._3)
        Iterator(assembleRankOrderedBatch(fetched, schema, timeZoneId))
      } finally {
        pool.shutdownNow()
      }
    }
  }

  /** One row-id range: fetch the range's rows in row-id order, with the rank each row carries. */
  private def fetchRowIdGroup(
      fetcher: LancePayloadFetcher,
      range: Array[Int],
      rowIds: Array[Long],
      distances: Array[Float],
      queryIndexes: Array[Int],
      ranks: Array[Int]): Array[(Int, InternalRow)] = {
    val from = range(0)
    val length = range(1) - from
    val ids = new Array[Long](length)
    val rangeDistances = new Array[Float](length)
    val rangeQueryIndexes = new Array[Int](length)
    var i = 0
    while (i < length) {
      ids(i) = rowIds(from + i)
      rangeDistances(i) = distances(from + i)
      rangeQueryIndexes(i) = queryIndexes(from + i)
      i += 1
    }
    val collected = new ArrayBuffer[(Int, InternalRow)](length)
    val batches = fetcher.fetch(ids, rangeDistances, rangeQueryIndexes)
    var position = 0
    while (batches.hasNext) {
      val batch = batches.next()
      try {
        var row = 0
        while (row < batch.numRows()) {
          // The rank is attached before the batch is closed; `copy` detaches the row from the
          // Arrow buffers the fetcher's reader owns.
          collected += ((ranks(from + position), batch.getRow(row).copy()))
          position += 1
          row += 1
        }
      } finally {
        batch.close()
      }
    }
    collected.toArray
  }

  /** Rebuilds one batch in rank order from the rows the range fetches produced. */
  private def assembleRankOrderedBatch(
      fetched: Seq[Array[(Int, InternalRow)]],
      schema: StructType,
      timeZoneId: String): ColumnarBatch = {
    val rows = fetched.iterator.flatten.toArray.sortBy(_._1)
    val arrowSchema = LanceArrowUtils.toArrowSchema(schema, timeZoneId, true)
    val allocator: RootAllocator = new RootAllocator(Long.MaxValue)
    try {
      val root = VectorSchemaRoot.create(arrowSchema, allocator)
      val writer = LanceArrowWriter.create(root, schema)
      var i = 0
      while (i < rows.length) {
        writer.write(rows(i)._2)
        i += 1
      }
      writer.finish()
      val columns: Array[ColumnVector] =
        root.getFieldVectors.asScala
          .map(vector => new LanceArrowColumnVector(vector): ColumnVector)
          .toArray
      new RankOrderedBatch(columns, rows.length, allocator)
    } catch {
      case t: Throwable =>
        allocator.close()
        throw t
    }
  }

  override protected def doExecute(): RDD[InternalRow] = {
    doExecuteColumnar().mapPartitions { batches =>
      new Iterator[InternalRow] {
        private var current: Iterator[InternalRow] = Iterator.empty
        private var batch: ColumnarBatch = _

        private def releaseBatch(): Unit = {
          if (batch != null) {
            batch.close()
            batch = null
          }
        }

        override def hasNext: Boolean = {
          while (!current.hasNext) {
            releaseBatch()
            if (!batches.hasNext) {
              return false
            }
            batch = batches.next()
            current = batch.rowIterator().asScala
          }
          true
        }

        override def next(): InternalRow = {
          if (!hasNext) {
            throw new NoSuchElementException("no more deferred search rows")
          }
          current.next()
        }
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)
}
