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

import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test

import scala.util.Random

class LanceHybridRrfTest {
  @Test
  def ranksEachSideGloballyBeforeFusion(): Unit = {
    val merge = new LanceHybridRrf(2, 3, 0, 60.0f)
    // Task arrival order is deliberately different from each side's ranking order.
    merge.addVector(3L, 3.0f)
    merge.addVector(2L, 2.0f)
    merge.addVector(1L, 1.0f)
    merge.addFullText(4L, 2.0f)
    merge.addFullText(3L, 3.0f)
    merge.addFullText(2L, 4.0f)
    val rows = merge.result()
    assertEquals(Seq(2L, 1L, 3L), rows.map(_.rowId))
    assertEquals((1.0d / 61 + 1.0d / 60).toFloat, rows.head.relevance)
    assertEquals(Some(2.0f), rows.head.distance)
    assertEquals(Some(4.0f), rows.head.score)
    assertEquals(None, rows(1).score)
    assertEquals(None, rows(2).distance, "row 3 is outside the vector candidate window")
  }

  @Test
  def resolvesCandidateAndFusionTiesByRowId(): Unit = {
    val merge = new LanceHybridRrf(2, 4, 0, 1.0f)
    Seq(9L, 3L, 1L).foreach(merge.addVector(_, 0.0f))
    Seq(8L, 4L, 2L).foreach(merge.addFullText(_, 10.0f))
    assertEquals(Seq(1L, 2L, 3L, 4L), merge.result().map(_.rowId))
  }

  @Test
  def usesBestRankBeforeRowIdForEqualFusionScores(): Unit = {
    // Rank pairs (1, 5) and (2, 2) both sum to 2/3 when rrf_k=1.
    val merge = new LanceHybridRrf(6, 6, 0, 1.0f)
    Seq(20L, 9L, 1L, 21L, 22L, 23L).zipWithIndex.foreach {
      case (id, rank) => merge.addVector(id, rank.toFloat)
    }
    Seq(30L, 31L, 1L, 32L, 33L, 9L).zipWithIndex.foreach {
      case (id, rank) => merge.addFullText(id, (10 - rank).toFloat)
    }
    val rows = merge.result()
    assertTrue(rows.indexWhere(_.rowId == 9L) < rows.indexWhere(_.rowId == 1L))
    assertEquals(rows.find(_.rowId == 9L).get.relevance, rows.find(_.rowId == 1L).get.relevance)
  }

  @Test
  def ordersByDoubleBeforeRoundingTheOutputToFloat(): Unit = {
    val merge = new LanceHybridRrf(2, 2, 0, 100000000.0f)
    merge.addVector(9L, 0.0f)
    merge.addVector(1L, 1.0f)
    val rows = merge.result()
    assertEquals(rows.head.relevance, rows(1).relevance, "the output floats collapse to a tie")
    assertEquals(Seq(9L, 1L), rows.map(_.rowId), "the double scores still differ")
  }

  @Test
  def handlesEmptySidesAndOffsetAfterFusion(): Unit = {
    val merge = new LanceHybridRrf(4, 2, 1, 60.0f)
    assertTrue(merge.result().isEmpty)
    Seq(3L, 1L, 2L).foreach(id => merge.addFullText(id, 1.0f))
    val rows = merge.result()
    assertEquals(Seq(2L, 3L), rows.map(_.rowId))
    assertTrue(rows.forall(_.distance.isEmpty))
    assertEquals((1.0d / 61).toFloat, rows.head.relevance)
    val pastEnd = new LanceHybridRrf(1, 1, Int.MaxValue, 60.0f)
    pastEnd.addVector(1L, 1.0f)
    assertTrue(pastEnd.result().isEmpty)
  }

  @Test
  def aNullVectorDistanceStillMakesTheVectorSideSupplyThePayload(): Unit = {
    // Presence on a side, not the metric value, decides which side's carrier wins: a null
    // distance is still a vector hit, and its payload must not be replaced by the text side's.
    val merge = new LanceHybridRrf(2, 2, 0, 60.0f)
    merge.addVector(1L, None, Seq("vector"))
    merge.addFullText(1L, Some(1.0f), Seq("text"))
    assertEquals(Seq("vector"), merge.result().head.payload)
  }

  @Test
  def keepsNullMetricsAfterNonNullOnEachSide(): Unit = {
    val merge = new LanceHybridRrf(3, 4, 0, 60.0f)
    merge.addVector(1L, None, Seq.empty)
    merge.addVector(2L, Some(1.0f), Seq.empty)
    merge.addFullText(3L, None, Seq.empty)
    merge.addFullText(4L, Some(2.0f), Seq.empty)
    val rows = merge.result()
    assertEquals(Seq(2L, 4L, 1L, 3L), rows.map(_.rowId))
    assertTrue(rows.find(_.rowId == 1L).get.distance.isEmpty)
    assertTrue(rows.find(_.rowId == 3L).get.score.isEmpty)
  }

  @Test
  def duplicateIdentitiesContributeOnlyOncePerSide(): Unit = {
    val merge = new LanceHybridRrf(2, 2, 0, 60.0f)
    merge.addVector(1L, 5.0f)
    merge.addVector(2L, 2.0f)
    merge.addVector(1L, 1.0f)
    merge.addVector(1L, 9.0f)
    merge.addFullText(1L, 3.0f)
    merge.addFullText(1L, 3.0f)
    val rows = merge.result()
    assertEquals(Seq(1L, 2L), rows.map(_.rowId))
    assertEquals((2.0d / 60).toFloat, rows.head.relevance)
    assertEquals(Some(1.0f), rows.head.distance)
    assertEquals(3, merge.retainedCandidates)
    assertEquals(rows, merge.result(), "reading a result must not drain the candidate state")
  }

  @Test
  def matchesFullSortOracleWithBoundedStateAndShuffledInput(): Unit = {
    val random = new Random(3394L)
    val events = (0 until 20000).map { _ =>
      (random.nextBoolean(), random.nextInt(500).toLong, random.nextInt(20).toFloat)
    }
    def side(vector: Boolean): Seq[(Long, Float)] = {
      val unique = events.filter(_._1 == vector).groupBy(_._2).map {
        case (id, entries) =>
          id -> (if (vector) entries.map(_._3).min else entries.map(_._3).max)
      }.toSeq
      unique.sortBy { case (id, metric) => (if (vector) metric else -metric, id) }.take(17)
    }
    val vector = side(true)
    val text = side(false)
    val ids = (vector.map(_._1) ++ text.map(_._1)).distinct
    val expected = ids.map { id =>
      val v = vector.indexWhere(_._1 == id)
      val t = text.indexWhere(_._1 == id)
      val ranks = Seq(v, t).filter(_ >= 0)
      (id, ranks.map(rank => 1.0d / (60.0d + rank)).sum, ranks.min)
    }.sortBy { case (id, relevance, rank) => (-relevance, rank, id) }.slice(3, 14)
    Seq(events, random.shuffle(events)).foreach { input =>
      val merge = new LanceHybridRrf(17, 11, 3, 60.0f)
      input.foreach { case (isVector, id, metric) =>
        if (isVector) merge.addVector(id, metric) else merge.addFullText(id, metric)
        assertTrue(merge.retainedCandidates <= 34)
      }
      val rows = merge.result()
      assertEquals(expected.map(_._1), rows.map(_.rowId))
      assertEquals(expected.map(_._2.toFloat), rows.map(_.relevance))
    }
  }

  @Test
  def retainsPayloadForTheSelectedCandidateAndPrefersTheVectorSide(): Unit = {
    val merge = new LanceHybridRrf(2, 3, 0, 60.0f)
    merge.addVector(1L, 9.0f, Seq("old"))
    merge.addVector(2L, 2.0f, Seq("vector two"))
    merge.addVector(1L, 1.0f, Seq("vector one"))
    merge.addFullText(1L, 2.0f, Seq("text one"))
    merge.addFullText(3L, 1.0f, Seq("text three"))
    val rows = merge.result().map(r => r.rowId -> r.payload).toMap
    assertEquals(Seq("vector one"), rows(1L))
    assertEquals(Seq("vector two"), rows(2L))
    assertEquals(Seq("text three"), rows(3L))
  }

  @Test
  def rejectsInvalidBoundsAndRrfConstant(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => new LanceHybridRrf(0, 1, 0, 60.0f))
    assertThrows(classOf[IllegalArgumentException], () => new LanceHybridRrf(1, 0, 0, 60.0f))
    assertThrows(classOf[IllegalArgumentException], () => new LanceHybridRrf(1, 1, -1, 60.0f))
    Seq(0.0f, -1.0f, Float.NaN, Float.PositiveInfinity).foreach { value =>
      assertThrows(classOf[IllegalArgumentException], () => new LanceHybridRrf(1, 1, 0, value))
    }
  }
}
