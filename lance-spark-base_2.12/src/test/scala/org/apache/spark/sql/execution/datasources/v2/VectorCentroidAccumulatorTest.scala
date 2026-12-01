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
import org.apache.arrow.vector.{Float4Vector, Float8Vector}
import org.apache.arrow.vector.complex.FixedSizeListVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType}
import org.junit.jupiter.api.{AfterEach, Test}
import org.junit.jupiter.api.Assertions._

import scala.collection.JavaConverters._

/**
 * Centroid arithmetic for one IVF + RaBitQ segment.
 *
 * <p>The case these tests pin down is the one that broke a 10.7M-row Lance table on HDFS: rows
 * without a vector must be skipped, whichever of Arrow's two "no value here" shapes they arrive in.
 */
class VectorCentroidAccumulatorTest {

  private val dimension = 4
  private val column = "vector"
  private val allocator: BufferAllocator = new RootAllocator()
  private val created = scala.collection.mutable.ArrayBuffer.empty[FixedSizeListVector]

  @AfterEach
  def releaseAllocator(): Unit = {
    created.foreach(_.close())
    allocator.close()
  }

  /**
   * A batch of `rows.size` rows; `None` is a row without a vector.
   *
   * <p>`nullAsListNull = false` leaves the list slot valid and only the elements unset, which is how
   * a NULL vector came back from the Lance scanner on HDFS - the shape that used to throw
   * `IllegalStateException: Value at index is null`.
   */
  def batch(
      rows: Seq[Option[Float]],
      nullAsListNull: Boolean = true): FixedSizeListVector = {
    val list = newList(floatElement(), allocator)
    list.allocateNew()
    val child = list.getDataVector
    rows.zipWithIndex.foreach {
      case (Some(value), row) =>
        list.setNotNull(row)
        var i = 0
        while (i < dimension) {
          child match {
            case f4: Float4Vector => f4.setSafe(row * dimension + i, value)
            case f8: Float8Vector => f8.setSafe(row * dimension + i, value.toDouble)
            case other => throw new IllegalStateException(s"unexpected child vector $other")
          }
          i += 1
        }
      case (None, row) =>
        if (nullAsListNull) {
          list.setNull(row)
        } else {
          // Parent-valid, elements unset: the shape HDFS reads a NULL vector back as.
          list.setNotNull(row)
        }
    }
    list.setValueCount(rows.size)
    list
  }

  private def floatElement(): Field =
    new Field(
      "item",
      FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
      null)

  private def doubleElement(): Field =
    new Field(
      "item",
      FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
      null)

  private def newList(element: Field, allocator: BufferAllocator): FixedSizeListVector = {
    val field = new Field(
      column,
      FieldType.nullable(new ArrowType.FixedSizeList(dimension)),
      Seq(element).asJava)
    val list = new FixedSizeListVector(field, allocator, null)
    list.initializeChildrenFromFields(Seq(element).asJava)
    created += list
    list
  }

  @Test
  def averagesOnlyTheRowsThatCarryAVector(): Unit = {
    val accumulator = new VectorCentroidAccumulator(column, dimension)
    accumulator.accumulate(batch(Seq(Some(1.0f), None, Some(3.0f), None)))

    assertEquals(2L, accumulator.rows, "only the two non-null rows take part in the mean")
    assertEquals(2L, accumulator.nullRows, "the two NULL rows must be counted as skipped")
    accumulator
      .centroids()
      .foreach(value =>
        assertEquals(2.0f, value, 1e-6f, s"the mean of 1.0 and 3.0 is 2.0, got $value"))
  }

  @Test
  def skipsRowsWhoseListSlotIsValidButWhoseElementsAreUnset(): Unit = {
    val accumulator = new VectorCentroidAccumulator(column, dimension)
    accumulator.accumulate(
      batch(Seq(Some(1.0f), None, Some(3.0f), None), nullAsListNull = false))

    assertEquals(2L, accumulator.rows, "a row with unset elements carries no vector")
    assertEquals(2L, accumulator.nullRows, "such a row must be counted as skipped")
    accumulator
      .centroids()
      .foreach(value =>
        assertEquals(2.0f, value, 1e-6f, s"the mean of 1.0 and 3.0 is 2.0, got $value"))
  }

  @Test
  def accumulatesAcrossBatches(): Unit = {
    val accumulator = new VectorCentroidAccumulator(column, dimension)
    accumulator.accumulate(batch(Seq(Some(2.0f))))
    accumulator.accumulate(batch(Seq(None, Some(4.0f))))

    assertEquals(2L, accumulator.rows)
    assertEquals(1L, accumulator.nullRows)
    accumulator.centroids().foreach(value => assertEquals(3.0f, value, 1e-6f))
  }

  @Test
  def anAllNullBatchYieldsAZeroCentroidAndCountsEveryRow(): Unit = {
    val accumulator = new VectorCentroidAccumulator(column, dimension)
    accumulator.accumulate(batch(Seq(None, None, None)))

    assertEquals(0L, accumulator.rows)
    assertEquals(3L, accumulator.nullRows, "every row must be reported as skipped")
    assertArrayEquals(new Array[Float](dimension), accumulator.centroids())
  }

  @Test
  def readsDoublePrecisionElements(): Unit = {
    val list = newList(doubleElement(), allocator)
    list.allocateNew()
    list.setNotNull(0)
    val child = list.getDataVector.asInstanceOf[Float8Vector]
    var i = 0
    while (i < dimension) {
      child.setSafe(i, 6.0d)
      i += 1
    }
    list.setValueCount(1)

    val accumulator = new VectorCentroidAccumulator(column, dimension)
    accumulator.accumulate(list)

    assertEquals(1L, accumulator.rows)
    assertEquals(0L, accumulator.nullRows)
    accumulator.centroids().foreach(value => assertEquals(6.0f, value, 1e-6f))
  }

  @Test
  def rejectsADimensionThatDoesNotMatchTheData(): Unit = {
    val accumulator = new VectorCentroidAccumulator(column, dimension + 1)
    val error = assertThrows(
      classOf[IllegalArgumentException],
      () => accumulator.accumulate(batch(Seq(Some(1.0f)))))
    assertTrue(
      error.getMessage.contains(s"declared dimension ${dimension + 1}"),
      s"the error must name the declared dimension, got: ${error.getMessage}")
    assertTrue(
      error.getMessage.contains(s"list size $dimension"),
      s"the error must name the data's list size, got: ${error.getMessage}")
  }
}
