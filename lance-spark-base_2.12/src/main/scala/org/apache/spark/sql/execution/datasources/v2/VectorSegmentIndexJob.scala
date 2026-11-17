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

import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.complex.FixedSizeListVector
import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.util.LanceSerializeUtil.{decode, encode}
import org.lance.Dataset
import org.lance.index.{Index, IndexOptions, IndexParams, IndexType}
import org.lance.index.vector.{IvfBuildParams, RQBuildParams, VectorIndexParams}
import org.lance.ipc.ScanOptions
import org.lance.spark.LanceSparkReadOptions
import org.lance.spark.utils.Utils

import java.util.Collections

import scala.collection.JavaConverters._

/**
 * Distributed build of IVF + RaBitQ vector index segments.
 *
 * <p>Each Spark task owns one contiguous run of fragments and derives the IVF centroids from those
 * fragments alone, so no global statistics are computed and no data is redistributed: the driver
 * plans, the executors read their own fragments, and the driver commits the resulting segments into
 * one named index. Segments are independent of each other, which is the same shape the Iceberg side
 * uses for per-file indexes.
 *
 * <p>Lance requires precomputed centroids for a fragment-restricted build
 * ("missing precomputed IVF centroids ... for distributed segment build"), so the task computes them
 * from the fragment data it is about to index. With a single IVF partition the centroids only affect
 * the RaBitQ residual, so the mean of the batch is enough; asking for more partitions uses the same
 * mean-seeded k-means-free layout and stays a per-segment decision.
 */
class VectorSegmentIndexJob(
    sc: SparkContext,
    indexName: String,
    column: String,
    dimension: Int,
    numPartitions: Int,
    numBits: Int,
    distanceType: String,
    readOptions: LanceSparkReadOptions,
    fragmentWorkloads: List[FragmentWorkload],
    numSegments: Option[Int],
    nsImpl: Option[String],
    nsProps: Option[Map[String, String]],
    tableId: Option[List[String]],
    initialStorageOpts: Option[Map[String, String]]) {

  def run(): Seq[Index] = {
    val encodedReadOptions = encode(readOptions)
    val batches = IndexUtils.batchFragments(
      fragmentWorkloads,
      numSegments,
      sc.defaultParallelism)

    val tasks = batches.map { batch =>
      VectorSegmentIndexTask(
        encodedReadOptions,
        indexName,
        column,
        dimension,
        numPartitions,
        numBits,
        distanceType,
        batch,
        nsImpl,
        nsProps,
        tableId,
        initialStorageOpts)
    }

    IndexUtils.runSegmentTasks(
      sc,
      tasks.toSeq,
      s"${IndexType.IVF_RQ.name()} index build failed. Uncommitted segments are not visible to " +
        "readers and will not affect query correctness.")(_.execute())
  }
}

/** One segment: IVF + RaBitQ over a single contiguous run of fragments. */
case class VectorSegmentIndexTask(
    encodedReadOptions: String,
    indexName: String,
    column: String,
    dimension: Int,
    numPartitions: Int,
    numBits: Int,
    distanceType: String,
    fragmentIds: List[Integer],
    namespaceImpl: Option[String],
    namespaceProperties: Option[Map[String, String]],
    tableId: Option[List[String]],
    initialStorageOptions: Option[Map[String, String]]) extends Serializable {

  def execute(): String = {
    val readOptions = decode[LanceSparkReadOptions](encodedReadOptions)
    val dataset = Utils.openDatasetBuilder(readOptions)
      .initialStorageOptions(initialStorageOptions.map(_.asJava).orNull)
      .runtimeNamespace(
        namespaceImpl.orNull,
        namespaceProperties.map(_.asJava).orNull,
        tableId.map(_.asJava).orNull)
      .build()

    try {
      val stats = VectorSegmentIndexTask.meanCentroids(dataset, column, dimension, fragmentIds)
      val ivfParams = new IvfBuildParams.Builder()
        .setNumPartitions(numPartitions)
        .setMaxIters(1)
        .setCentroids(stats.centroids)
        .build()
      val rqParams = new RQBuildParams.Builder().setNumBits(numBits.toByte).build()
      val params: IndexParams = IndexParams
        .builder()
        .setVectorIndexParams(
          new VectorIndexParams.Builder(ivfParams)
            .setDistanceType(VectorDistanceType.toLance(distanceType))
            .setRqParams(rqParams)
            .build())
        .build()

      val indexOptions = IndexOptions
        .builder(Collections.singletonList(column), IndexType.IVF_RQ, params)
        .withIndexName(indexName)
        .withFragmentIds(fragmentIds.asJava)
        .replace(true)
        .build()

      try {
        encode(dataset.createIndex(indexOptions))
      } catch {
        case e: Exception =>
          throw new RuntimeException(
            s"Building the ${IndexType.IVF_RQ.name()} segment over ${fragmentIds.size} fragment(s) " +
              s"failed. Its centroid was derived from ${stats.rows} vector(s) and skipped " +
              s"${stats.nullRows} NULL vector(s).",
            e)
      }
    } finally {
      dataset.close()
    }
  }
}

/** What one segment's centroid computation covered, so a failure can say what it left out. */
case class VectorCentroidStats(centroids: Array[Float], rows: Long, nullRows: Long)

object VectorSegmentIndexTask extends Logging {

  /**
   * Mean of the batch's vectors, flattened as the `num_partitions x dimension` matrix Lance expects
   * for a single partition. Only the fragments in [[fragmentIds]] are read, which is what keeps the
   * segment's statistics local.
   *
   * <p>Rows without a vector are skipped rather than averaged in: a NULL vector is "no embedding",
   * not a zero embedding, and Lance does not index those rows either. The skipped count comes back
   * with the centroid so the caller can report it when the segment build fails.
   */
  def meanCentroids(
      dataset: Dataset,
      column: String,
      dimension: Int,
      fragmentIds: List[Integer]): VectorCentroidStats = {
    val accumulator = new VectorCentroidAccumulator(column, dimension)

    val scanOptions = new ScanOptions.Builder()
      .columns(Collections.singletonList(column))
      .fragmentIds(fragmentIds.asJava)
      .build()
    val scanner = dataset.newScan(scanOptions)
    val reader = scanner.scanBatches()
    try {
      while (reader.loadNextBatch()) {
        val vector: ValueVector = reader.getVectorSchemaRoot.getVector(0)
        vector match {
          case fixed: FixedSizeListVector => accumulator.accumulate(fixed)
          case other =>
            throw new UnsupportedOperationException(
              s"Cannot build a vector index on column '$column': expected a fixed-size list of " +
                s"floats, got ${other.getField.getType}")
        }
      }
    } finally {
      reader.close()
      scanner.close()
    }

    if (accumulator.rows == 0) {
      logWarning(
        s"Every vector of column '$column' in fragments " +
          s"${fragmentIds.mkString("[", ", ", "]")} is NULL, so the segment centroid falls back to " +
          s"zeroes (${accumulator.nullRows} row(s) skipped)")
    } else if (accumulator.nullRows > 0) {
      logInfo(
        s"Skipping ${accumulator.nullRows} NULL vector(s) of " +
          s"${accumulator.rows + accumulator.nullRows} while deriving the IVF centroid of column " +
          s"'$column' from fragments ${fragmentIds.mkString("[", ", ", "]")}")
    }
    VectorCentroidStats(accumulator.centroids(), accumulator.rows, accumulator.nullRows)
  }
}

/** Distance metric accepted by the IVF + RaBitQ build and by `VECTOR_SEARCH`. */
sealed abstract class VectorDistanceType(val sqlName: String) {
  def toLance: org.lance.index.DistanceType
}

object VectorDistanceType {
  case object L2 extends VectorDistanceType("l2") {
    override def toLance: org.lance.index.DistanceType = org.lance.index.DistanceType.L2
  }
  case object Cosine extends VectorDistanceType("cosine") {
    override def toLance: org.lance.index.DistanceType = org.lance.index.DistanceType.Cosine
  }
  case object Dot extends VectorDistanceType("dot") {
    override def toLance: org.lance.index.DistanceType = org.lance.index.DistanceType.Dot
  }

  val all: Seq[VectorDistanceType] = Seq(L2, Cosine, Dot)

  private val byName: Map[String, VectorDistanceType] =
    all.flatMap { metric =>
      val aliases = metric match {
        case L2 => Seq("l2", "euclidean")
        case Cosine => Seq("cosine")
        case Dot => Seq("dot", "ip", "inner_product")
      }
      aliases.map(_ -> metric)
    }.toMap

  def parse(value: String): Option[VectorDistanceType] =
    byName.get(value.toLowerCase(java.util.Locale.ROOT))

  /** Lance distance type for an SQL metric name; also used inside a Spark task. */
  def toLance(value: String): org.lance.index.DistanceType =
    parse(value)
      .getOrElse(throw new IllegalArgumentException(s"Unsupported metric: $value"))
      .toLance
}
