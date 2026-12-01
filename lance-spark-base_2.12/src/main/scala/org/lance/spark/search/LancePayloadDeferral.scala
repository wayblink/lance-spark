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

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._

import java.util.Locale

/**
 * Decides whether a distributed search - vector or full text - reads its payload inside the native
 * per-unit scan (the fused plan) or defers it to a row-id fetch after the global ranking.
 *
 * <p>The unit of the cost model is a single search task's payload volume: `k x queries x row
 * width` for a vector search, `k x row width` for a single full-text query. A distributed plan runs one such task per index segment (or per unindexed fragment), and
 * every task reads its own local top-k with payload even though only `k x queries` rows survive the
 * global ranking, so the fused plan reads that volume `units` times. Deferring removes those extra
 * copies but adds one random-access pass over the winners, chunked so a single Arrow IPC buffer
 * stays bounded.
 *
 * <p>The number of units is not known while the logical plan is built (it needs index discovery),
 * so the threshold is stated per unit and the mode is explicit:
 *
 * <ul>
 *   <li>`off` - always fused. The default until the tradeoff is measured on a cluster.
 *   <li>`auto` - defer when one unit's estimated payload volume reaches the threshold. A payload
 *       column that cannot be fetched by row id makes it fall back to fused with a warning.
 *   <li>`force` - defer whenever the result carries a payload column, and fail if one of them
 *       cannot be fetched by row id instead of silently running the fused plan.
 * </ul>
 */
object LancePayloadDeferral {
  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)

  val ModeConf = "spark.sql.lance.search.payload.deferral.mode"
  val MinBytesConf = "spark.sql.lance.search.payload.deferral.min.bytes"
  val ChunkRowsConf = "spark.sql.lance.search.payload.deferral.chunk.rows"

  /**
   * Number of fetch tasks (Spark partitions) for the deferred payload read. `0` derives it from
   * `ceil(winners / chunk.rows)`, capped at the session's default parallelism: the request size
   * stays the memory bound, while the fetch runs on more than one task. A positive value overrides
   * that count; like `chunk.rows`, it never changes which plan (fused or deferred) is chosen.
   */
  val FetchTasksConf = "spark.sql.lance.search.payload.deferral.fetch.tasks"

  /**
   * Upper bound on the estimated payload volume of one deferred fetch whose winners can be
   * reordered into ranking order on a single task. Above it the fetch keeps the contiguous rank
   * slices, because gathering the payload into one partition would make that partition the
   * bottleneck. A non-positive value disables the reorder and always keeps rank slices. The
   * decision is made while planning from `k x estimated row width`, so it is stable for a plan.
   */
  val ReorderMaxBytesConf = "spark.sql.lance.search.payload.deferral.fetch.reorder.max.bytes"

  /**
   * Row bound that pairs with [[ReorderMaxBytesConf]]. The byte estimate uses a nominal width for
   * variable-length columns, while a vector column can be far wider than its nominal width, so a
   * large `k` can pass the byte bound while its decoded payload does not fit one task's memory.
   */
  val MaxReorderRows = 32768L

  /**
   * `auto` for a full-text search chooses by the requested `k` instead of the estimated bytes: the
   * fused scan copies `k` payload rows per segment, so below the window the fetch cannot win its
   * fixed job overhead back, and above it the winner row-id reads grow with `k` and lose to the
   * fused copy. The window is the measured span where the row-id fetch is the better plan.
   */
  val FtsAutoMinKConf = "spark.sql.lance.search.fts.payload.deferral.auto.min.k"
  val FtsAutoMaxKConf = "spark.sql.lance.search.fts.payload.deferral.auto.max.k"

  val DefaultMode = "off"
  val DefaultMinBytes = 32L * 1024 * 1024
  val DefaultChunkRows = 1024
  val DefaultFetchTasks = 8
  val DefaultReorderMaxBytes = 16L * 1024 * 1024
  val DefaultFtsAutoMinK = 25
  val DefaultFtsAutoMaxK = 200

  /** Nominal widths for variable-length types, used only to size the decision. */
  private val VariableWidthNominal = 128L

  /** Nominal width for a nested or collection column, likewise only a sizing estimate. */
  private val NestedNominal = 1024L

  final case class Settings(
      chunkRows: Int,
      fetchTasks: Int,
      estimatedRowWidth: Long,
      estimatedPayloadBytes: Long)

  /**
   * Returns the deferral settings when the payload should be fetched after ranking, or `None` for
   * the fused plan.
   *
   * @param unsupportedPayloadColumns payload columns that cannot be deferred (nested types, or a
   *     name that collides with an internal ranking column). `force` fails on them; `auto` falls
   *     back to fused and says why.
   */
  def plan(
      spark: SparkSession,
      functionName: String,
      schema: StructType,
      payloadColumns: Seq[String],
      candidates: Long,
      unsupportedPayloadColumns: Seq[String],
      batchQueries: Long = 1L): Option[Settings] = {
    if (payloadColumns.isEmpty || candidates <= 0) {
      return None
    }
    val mode = this.mode(spark)
    mode match {
      case "off" | "false" => None
      case "auto" | "true" =>
        if (batchQueries > 1L) {
          // A batch shares one fused scan across its queries, while the deferred fetch walks the
          // winners of each query in turn, so its cost grows with the query count instead of
          // amortising. Measured on 100 queries x k=2000: 759 s deferred against 33 s fused.
          logger.info(
            s"$functionName keeps the fused payload plan: a batch of $batchQueries queries " +
              "pays the deferred fetch per query (set the mode to force to override)")
          return None
        }
        if (unsupportedPayloadColumns.nonEmpty) {
          logger.warn(
            s"$functionName keeps the fused payload plan: " +
              s"${unsupportedPayloadColumns.mkString("[", ", ", "]")} cannot be fetched by row id")
          return None
        }
        val threshold = spark.conf.get(MinBytesConf, DefaultMinBytes.toString).trim.toLong
        val width = estimatedPayloadWidth(schema, payloadColumns)
        val bytes = estimatedBytes(candidates, width)
        if (bytes >= threshold) Some(settings(spark, width, bytes)) else None
      case "force" | "always" =>
        forcedSettings(spark, schema, payloadColumns, candidates, unsupportedPayloadColumns)
      case other =>
        throw new IllegalArgumentException(
          s"$ModeConf must be one of off, auto or force, but was '$other'")
    }
  }

  /**
   * The full-text variant of [[plan]]: `auto` defers exactly when `k` is inside the measured
   * window `[min.k, max.k]`, and does not consult the byte threshold inside it. `off` and `force`
   * keep their shared meaning, so `force` still defers for any `k` and fails on a payload column
   * that cannot be fetched by row id.
   *
   * @param k the requested number of winners. A full-text segment task copies `k` payload rows
   *     before the global ranking, so the fused cost grows with `k` as well; the window records
   *     where the deferred fetch (whose winner reads are random) is still the better plan.
   */
  def ftsPlan(
      spark: SparkSession,
      functionName: String,
      schema: StructType,
      payloadColumns: Seq[String],
      k: Long,
      unsupportedPayloadColumns: Seq[String],
      modeOverride: Option[String]): Option[Settings] = {
    if (payloadColumns.isEmpty || k <= 0) {
      return None
    }
    val mode = modeOverride.getOrElse(this.mode(spark))
    mode match {
      case "off" | "false" => None
      case "auto" | "true" =>
        if (unsupportedPayloadColumns.nonEmpty) {
          logger.warn(
            s"$functionName keeps the fused payload plan: " +
              s"${unsupportedPayloadColumns.mkString("[", ", ", "]")} cannot be fetched by row id")
          return None
        }
        val (minK, maxK) = ftsAutoWindow(spark)
        if (k < minK || k > maxK) {
          None
        } else {
          val width = estimatedPayloadWidth(schema, payloadColumns)
          Some(settings(spark, width, estimatedBytes(k, width)))
        }
      case "force" | "always" =>
        forcedSettings(spark, schema, payloadColumns, k, unsupportedPayloadColumns)
      case other =>
        throw new IllegalArgumentException(
          s"$ModeConf must be one of off, auto or force, but was '$other'")
    }
  }

  /** The inclusive `k` window that `auto` defers inside, validated so a typo cannot hide. */
  def ftsAutoWindow(spark: SparkSession): (Long, Long) = {
    val minK = spark.conf.get(FtsAutoMinKConf, DefaultFtsAutoMinK.toString).trim.toLong
    val maxK = spark.conf.get(FtsAutoMaxKConf, DefaultFtsAutoMaxK.toString).trim.toLong
    if (minK < 1 || maxK < minK) {
      throw new IllegalArgumentException(
        s"$FtsAutoMinKConf ($minK) and $FtsAutoMaxKConf ($maxK) must form a non-empty k window " +
          s"with a positive minimum, e.g. 25 and 1000. Set $ModeConf=off or force to bypass it.")
    }
    (minK, maxK)
  }

  private def forcedSettings(
      spark: SparkSession,
      schema: StructType,
      payloadColumns: Seq[String],
      candidates: Long,
      unsupportedPayloadColumns: Seq[String]): Option[Settings] = {
    if (unsupportedPayloadColumns.nonEmpty) {
      throw new IllegalArgumentException(
        s"$ModeConf=force cannot fetch payload column(s) "
          + unsupportedPayloadColumns.mkString("[", ", ", "]")
          + " by row id: a nested column does not round-trip through Dataset.takeRows with the "
          + "scan's Arrow layout, and a column named like an internal ranking column cannot be "
          + "told apart from it. Rename the column or set $ModeConf=off to use the fused plan.")
    }
    val width = estimatedPayloadWidth(schema, payloadColumns)
    Some(settings(spark, width, estimatedBytes(candidates, width)))
  }

  /** The configured mode, normalized; also read by callers that gate deferral on the plan shape. */
  def mode(spark: SparkSession): String =
    spark.conf.get(ModeConf, DefaultMode).trim.toLowerCase(Locale.ROOT)

  /**
   * A per-query `deferral` value, normalized to one of off/auto/force.
   *
   * <p>The table-function argument exists because the session switch is shared by every query a
   * session runs, while the right plan can vary by `k` within one session. An unknown value is
   * rejected at planning time rather than silently keeping the session default.
   */
  def normalizeFtsMode(value: String): String = {
    val normalized = value.trim.toLowerCase(Locale.ROOT)
    normalized match {
      case "off" | "false" => "off"
      case "auto" | "true" => "auto"
      case "force" | "always" => "force"
      case other =>
        throw new IllegalArgumentException(
          s"SEARCH deferral must be one of off, auto or force, but was '$other'")
    }
  }

  def estimatedBytes(candidates: Long, rowWidth: Long): Long = {
    if (candidates <= 0 || rowWidth <= 0) {
      0L
    } else if (candidates > Long.MaxValue / rowWidth) {
      Long.MaxValue
    } else {
      candidates * rowWidth
    }
  }

  /**
   * Estimated width of one row of `payloadColumns`, from Spark types only.
   *
   * <p>Used for the planning decision and the log line, not as the memory bound: a Spark
   * `ArrayType` does not carry the fixed-size-list length, so a 2560 dimensional vector looks 10x
   * smaller here than it is. The fetch sizes each request from the dataset's real Arrow schema.
   */
  def estimatedPayloadWidth(schema: StructType, payloadColumns: Seq[String]): Long = {
    payloadColumns.foldLeft(0L) { (total, name) =>
      val field = schema.fields.find(_.name == name)
      total + field.map(f => estimatedWidth(f.dataType)).getOrElse(VariableWidthNominal)
    }
  }

  def estimatedWidth(dataType: DataType): Long = dataType match {
    case BooleanType | ByteType => 1L
    case ShortType => 2L
    case IntegerType | FloatType | DateType => 4L
    case LongType | DoubleType | TimestampType => 8L
    case d: DecimalType => math.min(16L, math.max(1L, (d.precision + 1L) / 2L))
    case StringType | BinaryType => VariableWidthNominal
    case _: ArrayType | _: MapType | _: StructType => NestedNominal
    case _ => VariableWidthNominal
  }

  /** Configured row cap for one fetch request; the fetcher lowers it from the real Arrow width. */
  private def settings(spark: SparkSession, width: Long, bytes: Long): Settings = {
    val configured = spark.conf.get(ChunkRowsConf, DefaultChunkRows.toString).trim.toInt
    val chunkRows = math.max(configured, 1)
    Settings(chunkRows, fetchTaskCap(spark), width, bytes)
  }

  /**
   * Upper bound on the number of fetch tasks a full-text query may split into. `0` (or less) asks
   * for the single-task behaviour; a positive value is the cap. The actual count is the smaller of
   * this cap and the number of discontiguous row-id ranges, because a range is the unit of work -
   * splitting a contiguous range over tasks only adds fixed task cost.
   */
  def fetchTaskCap(spark: SparkSession): Int = {
    val configured = spark.conf.get(FetchTasksConf, DefaultFetchTasks.toString).trim.toInt
    math.max(configured, 1)
  }

  /**
   * Whether a deferred full-text fetch may reorder its winners on one task: the winner row ids are
   * fetched by contiguous row-id range in parallel, and the per-winner rank indexes let one final
   * task rebuild the ranking order without a Spark sort or exchange. Bounded by the estimated
   * payload volume, which is `k x estimated row width` at planning time, so a shape whose payload
   * would not fit one task keeps the rank-contiguous slices instead.
   */
  def reorderByRank(spark: SparkSession, settings: Settings): Boolean = {
    val maxBytes = spark.conf.get(ReorderMaxBytesConf, DefaultReorderMaxBytes.toString).trim.toLong
    if (maxBytes <= 0 || settings.estimatedPayloadBytes <= 0 || settings.estimatedRowWidth <= 0) {
      return false
    }
    // estimatedPayloadBytes is exactly rows x width, so this recovers the winner count.
    val rows = settings.estimatedPayloadBytes / settings.estimatedRowWidth
    settings.estimatedPayloadBytes <= maxBytes && rows <= MaxReorderRows
  }
}
