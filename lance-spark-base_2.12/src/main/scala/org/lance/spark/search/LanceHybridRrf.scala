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

import java.util.{Comparator, TreeSet}

import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Bounded global candidate selection followed by the existing hybrid search's zero-based RRF.
 *
 * Inputs are segment candidates in any arrival order. Each side retains at most `candidates`
 * distinct row ids, ordered by its metric and then row id. Only those global winners receive
 * ranks: a segment-local rank or a discarded candidate must never contribute to fusion. Duplicate
 * ids keep the best metric and contribute once per side. Null metrics sort after non-null metrics
 * on their side and still receive a rank, matching the old reader's nullable-score contract.
 * Both the ordered set and its identity index are bounded; there are no stale heap entries as
 * candidates are replaced.
 *
 * The caller must use one snapshot and ensure each segment truncates by the same metric/row-id
 * order. This merger cannot recover tied candidates already discarded by a segment reader.
 */
final private[spark] class LanceHybridRrf(candidates: Int, k: Int, offset: Int, rrfK: Float) {
  import LanceHybridRrf._

  require(candidates > 0, "candidates must be positive")
  require(k > 0, "k must be positive")
  require(offset >= 0, "offset must be non-negative")
  require(rrfK > 0.0f && !rrfK.isInfinity, "rrf_k must be finite and positive")

  private val vector = new CandidateSet(descending = false)
  private val text = new CandidateSet(descending = true)

  def addVector(rowId: Long, distance: Float, payload: Seq[Any] = Seq.empty): Unit =
    addVector(rowId, Some(distance), payload)

  def addVector(rowId: Long, distance: Option[Float], payload: Seq[Any]): Unit =
    vector.add(Candidate(rowId, distance, payload))

  def addFullText(rowId: Long, score: Float, payload: Seq[Any] = Seq.empty): Unit =
    addFullText(rowId, Some(score), payload)

  def addFullText(rowId: Long, score: Option[Float], payload: Seq[Any]): Unit =
    text.add(Candidate(rowId, score, payload))

  /** At most twice `candidates`, regardless of the number of segments or input rows. */
  def retainedCandidates: Int = vector.size + text.size

  /** Repeatable snapshot of the answer; does not drain candidate state. */
  def result(): Seq[Result] = {
    val merged = mutable.LongMap.empty[Winner]
    vector.ranked.zipWithIndex.foreach { case (candidate, rank) =>
      val row = merged.getOrElseUpdate(candidate.rowId, new Winner(candidate.rowId))
      row.distance = candidate.metric
      // A nullable distance still identifies the row as present on the vector side: presence, not
      // the metric value, decides which side supplies the payload.
      row.vectorPresent = true
      row.payload = candidate.payload
      row.addRank(rank)
    }
    text.ranked.zipWithIndex.foreach { case (candidate, rank) =>
      val row = merged.getOrElseUpdate(candidate.rowId, new Winner(candidate.rowId))
      row.score = candidate.metric
      if (!row.vectorPresent) row.payload = candidate.payload
      row.addRank(rank)
    }
    // Keep double precision until after ordering, matching LanceHybridSearchRowPartitionReader.
    // Float rounding can turn distinct relevance values into ties and change the k boundary.
    merged.values.toSeq.sortWith { (left, right) =>
      val scoreOrder = java.lang.Double.compare(right.relevance, left.relevance)
      if (scoreOrder != 0) scoreOrder < 0
      else if (left.bestRank != right.bestRank) left.bestRank < right.bestRank
      else left.rowId < right.rowId
    }.drop(offset).take(k).map { row =>
      Result(row.rowId, row.distance, row.score, row.relevance.toFloat, row.payload)
    }
  }

  final private class Winner(val rowId: Long) {
    var payload: Seq[Any] = Seq.empty
    var vectorPresent: Boolean = false
    var distance: Option[Float] = None
    var score: Option[Float] = None
    var relevance: Double = 0.0d
    var bestRank: Int = Int.MaxValue

    def addRank(rank: Int): Unit = {
      relevance += 1.0d / (rank.toDouble + rrfK.toDouble)
      bestRank = math.min(bestRank, rank)
    }
  }

  final private class CandidateSet(descending: Boolean) {
    private val order = new Comparator[Candidate] {
      override def compare(left: Candidate, right: Candidate): Int = {
        val metricOrder = (left.metric, right.metric) match {
          case (Some(leftValue), Some(rightValue)) =>
            if (descending) java.lang.Float.compare(rightValue, leftValue)
            else java.lang.Float.compare(leftValue, rightValue)
          case (None, None) => 0
          case (None, _) => 1
          case (_, None) => -1
        }
        if (metricOrder != 0) metricOrder
        else java.lang.Long.compare(left.rowId, right.rowId)
      }
    }
    private val sorted = new TreeSet[Candidate](order)
    private val byId = mutable.LongMap.empty[Candidate]

    def size: Int = sorted.size()

    def ranked: Seq[Candidate] = sorted.iterator().asScala.toVector

    def add(candidate: Candidate): Unit = {
      byId.get(candidate.rowId) match {
        case Some(previous) =>
          if (order.compare(candidate, previous) >= 0) return
          sorted.remove(previous)
          byId.remove(previous.rowId)
        case None =>
      }
      if (sorted.size() < candidates || order.compare(candidate, sorted.last()) < 0) {
        sorted.add(candidate)
        byId.update(candidate.rowId, candidate)
        if (sorted.size() > candidates) {
          val removed = sorted.pollLast()
          byId.remove(removed.rowId)
        }
      }
    }
  }
}

private[spark] object LanceHybridRrf {

  private case class Candidate(rowId: Long, metric: Option[Float], payload: Seq[Any])

  case class Result(
      rowId: Long,
      distance: Option[Float],
      score: Option[Float],
      relevance: Float,
      payload: Seq[Any])
}
