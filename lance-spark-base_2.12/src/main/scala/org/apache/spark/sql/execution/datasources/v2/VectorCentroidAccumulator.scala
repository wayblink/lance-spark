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

import org.apache.arrow.vector.{Float4Vector, Float8Vector, ValueVector}
import org.apache.arrow.vector.complex.FixedSizeListVector

/**
 * Running sum of one segment's vectors, used as that segment's single IVF centroid.
 *
 * <p>Not every row takes part: a vector is skipped when it carries no value, and the count of
 * skipped rows is kept so the build can report what it left out instead of silently averaging over
 * fewer rows than the segment holds.
 */
private[v2] class VectorCentroidAccumulator(column: String, dimension: Int) {

  private val sums = Array.fill[Double](dimension)(0.0d)
  private var vectorCount = 0L
  private var nullVectorCount = 0L

  /** Vectors averaged so far, i.e. the rows the centroid is derived from. */
  def rows: Long = vectorCount

  /** Rows skipped so far because they carry no vector. */
  def nullRows: Long = nullVectorCount

  /** Adds every row of one Arrow batch, skipping the ones without a vector. */
  def accumulate(list: FixedSizeListVector): Unit = {
    if (list.getListSize != dimension) {
      throw new IllegalArgumentException(
        s"Cannot build a vector index on column '$column': declared dimension $dimension does " +
          s"not match the data's list size ${list.getListSize}")
    }
    val child = list.getDataVector
    child match {
      case _: Float4Vector | _: Float8Vector => ()
      case other =>
        throw new UnsupportedOperationException(
          s"Cannot build a vector index on column '$column': unsupported element type " +
            s"${other.getField.getType}")
    }

    var row = 0
    while (row < list.getValueCount) {
      val base = row * dimension
      if (isMissing(list, row) || !hasEveryElement(child, base)) {
        nullVectorCount += 1
      } else {
        addRow(child, base)
        vectorCount += 1
      }
      row += 1
    }
  }

  /**
   * True when the slot carries no value.
   *
   * <p>An absent or empty validity buffer means every slot is valid, so the buffer is checked before
   * the vector is asked about the slot: Arrow's `isNull` reads the buffer unconditionally.
   */
  private def isMissing(vector: ValueVector, index: Int): Boolean = {
    val validity = vector.getValidityBuffer
    validity != null && validity.capacity() > 0 && vector.isNull(index)
  }

  /**
   * True when all `dimension` elements of the row are set.
   *
   * <p>A row whose elements are missing is a row without a vector, even if its list slot claims to
   * be valid: that is the shape reading a NULL vector back from some storage backends produces, and
   * reading such an element is what threw `IllegalStateException: Value at index is null`.
   */
  private def hasEveryElement(child: ValueVector, base: Int): Boolean = {
    var i = 0
    while (i < dimension) {
      if (isMissing(child, base + i)) {
        return false
      }
      i += 1
    }
    true
  }

  private def addRow(child: ValueVector, base: Int): Unit = child match {
    case f4: Float4Vector =>
      var i = 0
      while (i < dimension) {
        sums(i) += f4.get(base + i).toDouble
        i += 1
      }
    case f8: Float8Vector =>
      var i = 0
      while (i < dimension) {
        sums(i) += f8.get(base + i)
        i += 1
      }
    case other =>
      throw new UnsupportedOperationException(
        s"Cannot build a vector index on column '$column': unsupported element type " +
          s"${other.getField.getType}")
  }

  /** The mean of the accumulated vectors; all zeroes when nothing was accumulated. */
  def centroids(): Array[Float] = {
    val result = new Array[Float](dimension)
    if (vectorCount > 0) {
      var i = 0
      while (i < dimension) {
        result(i) = (sums(i) / vectorCount).toFloat
        i += 1
      }
    }
    result
  }
}
