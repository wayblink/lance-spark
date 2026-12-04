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
import org.apache.spark.sql.catalyst.{CatalystCompat, InternalRow}
import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedStar}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Ascending, Attribute, AttributeReference, CreateArray, Descending, EqualTo, Expression, GreaterThan, GreaterThanOrEqual, In, IsNotNull, IsNull, LessThan, LessThanOrEqual, Literal, NamedExpression, Not, Or, SortOrder}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{Filter, GlobalLimit, Limit, LocalLimit, LogicalPlan, Offset, Project, Union}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{ArrayType, DataType, DataTypes, MapType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.lance.index.IndexCriteria
import org.lance.ipc.FullTextQuery
import org.lance.namespace.errors.{UnsupportedOperationException => LanceNamespaceUnsupported}
import org.lance.namespace.model.{DescribeTableVersionRequest, ListTableIndicesRequest}
import org.lance.spark.{LanceDataset, LanceRef, LanceRuntime, LanceSparkReadOptions}
import org.lance.spark.internal.DatasetLeaseSettings
import org.lance.spark.search.LanceSearchQuery.SearchType
import org.lance.spark.utils.{FullTextQueryUtils, Utils}

import java.io.Closeable
import java.math.{BigDecimal, BigInteger}
import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

object LanceSearchTableFunctions {
  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)

  private val DefaultK: Integer = Integer.valueOf(10)
  private val TableArg = "table"
  private val QueryVectorArg = "query_vector"
  private val QueryArg = "query"
  private val SearchQueryArg = "search_query"
  private val ColumnsArg = "columns"
  private val SearchColumnsArg = "search_columns"
  private val DistanceMetricColumn = "_distance"
  private val FtsScoreColumn = "_score"
  private val HybridScoreColumn = "_relevance_score"
  private val RowIdColumn = "_rowid"
  private val QueryIdColumn = "query_id"
  private val HybridCarryStringsConf =
    "spark.sql.lance.search.hybrid.payload.carry.strings"

  /** The column lance-core appends to a batch result, naming the query each row belongs to. */
  private val QueryIndexColumn = "query_index"
  private val NamedArgumentExpressionClass =
    "org.apache.spark.sql.catalyst.expressions.NamedArgumentExpression"

  /**
   * Winners one deferred-fetch task should read before another task is worth its fixed
   * dataset-open cost. Above it the k winners are split across up to
   * `spark.sql.lance.search.payload.deferral.fetch.tasks` rank slices; below it a single task
   * reads them all.
   */
  private val PayloadRowsPerFetchTask = 256L

  def vectorSearch(args: Seq[Expression]): LogicalPlan = {
    val parsed = parseArgs("VECTOR_SEARCH", args, Seq(TableArg, QueryVectorArg, "k"))
    val tableName = requiredString(parsed, TableArg)
    // Three ways to say what to search for; resolved here so the rest of the function only sees
    // either one vector or a batch.
    val queryVector = optionalFloatArray(parsed, QueryVectorArg)
    val inlineQueries = optionalStringArray(parsed, "queries").map(parseInlineQueries)
    val queryTableName = optionalString(parsed, "query_table")
    val providedSources =
      Seq(queryVector.isDefined, inlineQueries.isDefined, queryTableName.isDefined).count(identity)
    if (providedSources > 1) {
      throw new IllegalArgumentException(
        s"VECTOR_SEARCH accepts either query_vector, queries or query_table, not several at once")
    }
    if (providedSources == 0) {
      throw new IllegalArgumentException("query_vector is required")
    }
    val batchQueries: Option[Seq[Seq[java.lang.Float]]] =
      inlineQueries.orElse(
        queryTableName.map(name =>
          readQueryTable(
            name,
            optionalString(parsed, "query_vector_column").getOrElse("vector"),
            optionalString(parsed, "query_id_column"))))
    val isBatch = batchQueries.isDefined
    val batchSize = batchQueries.map(_.size).getOrElse(0)
    val dimension = batchQueries.map(_.headOption.map(_.size).getOrElse(0)).getOrElse(0)
    val k = optionalInt(parsed, "num_results")
      .orElse(optionalInt(parsed, "limit"))
      .orElse(optionalInt(parsed, "k"))
      .getOrElse(DefaultK)
    val outputColumns = optionalStringArray(parsed, ColumnsArg).getOrElse(Seq.empty)
    val filter = optionalString(parsed, "filter").orNull
    val withRowId = effectiveWithRowId(parsed, outputColumns)
    val offset = optionalInt(parsed, "offset")
    if (isBatch && offset.isDefined) {
      throw new IllegalArgumentException(
        "offset is not supported with a batch search: every query has its own k rows")
    }
    val version = optionalLong(parsed, "version")
    val requestK = offset.map(value => resultWindow(k, value)).getOrElse(k)
    val resolved = resolveLanceTable(tableName, version)
    val schemaColumns =
      requestOutputColumns(resolved.table.schema(), outputColumns, DistanceMetricColumn)
    val requestColumns = namespaceOutputColumns(schemaColumns)
    val baseSchema =
      outputSchema(resolved.table.schema(), schemaColumns, DistanceMetricColumn, withRowId)
    val schema =
      if (isBatch) {
        StructType(
          StructField(QueryIdColumn, DataTypes.IntegerType, nullable = false) +: baseSchema.fields)
      } else {
        baseSchema
      }

    // The builder takes the Java nested list lance-core expects; built here so the element type is
    // the boxed one its signature names.
    val batchRows: java.util.List[java.util.List[java.lang.Float]] =
      batchQueries
        .map { queries =>
          val rows = new java.util.ArrayList[java.util.List[java.lang.Float]](queries.size)
          queries.foreach { query =>
            val row = new java.util.ArrayList[java.lang.Float](query.size)
            query.foreach(value => row.add(value))
            rows.add(row)
          }
          rows
        }
        .orNull

    val builder = LanceSearchQuery
      .builder(SearchType.VECTOR)
      .tableId(resolved.table.readOptions().getTableId)
      .namespaceImpl(resolved.table.getNamespaceImpl)
      .namespaceProperties(resolved.table.getNamespaceProperties)
      // Only the distributed path reads these; it opens the dataset itself.
      .readOptions(resolved.table.readOptions())
      .initialStorageOptions(resolved.table.getInitialStorageOptions)
      .outputColumns(requestColumns.asJava)
      .vector(queryVector.getOrElse(Seq.empty[java.lang.Float]).asJava)
      .vectors(batchRows)
      .topK(requestK)
      .vectorColumn(optionalString(parsed, "vector_column").orNull)
      .indexName(
        optionalString(parsed, "index").orElse(optionalString(parsed, "index_name")).orNull)
      .distanceType(optionalString(parsed, "distance_type").orNull)
      .filter(filter)
      .offset(offset.orNull)
      .version(version.orNull)
      .withRowId(withRowId.orNull)
      .nprobes(optionalInt(parsed, "nprobes").orNull)
      .ef(optionalInt(parsed, "ef").orNull)
      .refineFactor(optionalInt(parsed, "refine_factor").orNull)
      .queryParallelism(optionalInt(parsed, "query_parallelism").orNull)
      .lowerBound(optionalFloat(parsed, "lower_bound").orNull)
      .upperBound(optionalFloat(parsed, "upper_bound").orNull)
      .bypassVectorIndex(optionalBoolean(parsed, "bypass_vector_index").orNull)
      .fastSearch(optionalBoolean(parsed, "fast_search").orNull)
      .prefilter(optionalBoolean(parsed, "prefilter").orNull)

    relation("VECTOR_SEARCH", schema, builder.build(), resolved)
  }

  def search(args: Seq[Expression]): LogicalPlan = {
    val parsed = parseArgs("SEARCH", args, Seq(TableArg, QueryArg, "k", "deferral"))
    val tableName = requiredString(parsed, TableArg)
    val queryText = optionalString(parsed, QueryArg)
      .orElse(optionalString(parsed, SearchQueryArg))
      .getOrElse(throw new IllegalArgumentException("SEARCH requires query"))
    val searchColumns = optionalStringArray(parsed, SearchColumnsArg).getOrElse(Seq.empty)
    if (searchColumns.isEmpty) {
      throw new IllegalArgumentException(
        "SEARCH requires search_columns for full-text search, " +
          "e.g. search_columns => array('body')")
    }
    val k = optionalInt(parsed, "num_results")
      .orElse(optionalInt(parsed, "limit"))
      .orElse(optionalInt(parsed, "k"))
      .getOrElse(DefaultK)
    val outputColumns = optionalStringArray(parsed, ColumnsArg).getOrElse(Seq.empty)
    val withRowId = effectiveWithRowId(parsed, outputColumns)
    val version = optionalLong(parsed, "version")
    val resolved = resolveLanceTable(tableName, version)

    // Build the canonical FullTextQuery and carry it through the shared scan path via options,
    // instead of the bespoke LanceSearchTable. One column -> match, several -> multi_match.
    val fullTextQuery =
      if (searchColumns.size == 1) {
        FullTextQuery.`match`(queryText, searchColumns.head)
      } else {
        FullTextQuery.multiMatch(queryText, searchColumns.asJava)
      }
    val options = new java.util.HashMap[String, String]()
    options.put(
      LanceSparkReadOptions.CONFIG_FULL_TEXT_QUERY,
      FullTextQueryUtils.fullTextQueryToString(fullTextQuery))
    version.foreach(v => options.put(LanceSparkReadOptions.CONFIG_VERSION, v.toString))

    val filter = optionalString(parsed, "filter")
    // Per-query override of the session-wide mode. It wins over the session conf both ways:
    // `force` defers, `off` fuses, and `auto` runs the k-window decision even when the session
    // says force. An unknown value fails here, before any planning work.
    val deferralOverride = optionalString(parsed, "deferral")
      .flatMap(value => Option(value))
      .map(LancePayloadDeferral.normalizeFtsMode)
    val deferred = deferredFtsPlan(
      k,
      searchColumns,
      filter,
      outputColumns,
      withRowId,
      options,
      resolved,
      deferralOverride)
    if (deferred.isDefined) {
      return deferred.get
    }

    val relation = DataSourceV2Relation.create(
      resolved.table,
      Some(resolved.catalog),
      Some(resolved.identifier),
      new CaseInsensitiveStringMap(options))

    // SEARCH is ranked top-k: optional filter, project requested columns + _score, order by
    // _score descending, limit k. k flows to the scan through Spark's limit pushdown; _score is
    // resolved as a metadata column on LanceDataset.
    val filtered = filter
      .map(f =>
        Filter(SparkSession.active.sessionState.sqlParser.parseExpression(f), relation))
      .getOrElse(relation)
    val projected = Project(searchProjectList(outputColumns, withRowId), filtered)
    val ordered =
      CatalystCompat.sort(
        Seq(SortOrder(UnresolvedAttribute(FtsScoreColumn), Descending)),
        global = true,
        projected)
    Limit(Literal(k.intValue()), ordered)
  }

  /**
   * The plan whose segment tasks return only `_score` and `_rowid` and whose payload is fetched by
   * row id after the global top-k, or `None` for the fused plan.
   *
   * <p>This reuses the deferred-payload machinery of `VECTOR_SEARCH`: the same switch
   * (`spark.sql.lance.search.payload.deferral.mode`), the same cost decision, the same fetch node
   * and the same snapshot pin. What differs is the ranking column and where the payload comes from:
   * a text query's payload is the requested table columns, and its rank value is `_score`.
   *
   * <p>Deferral is only possible when the first phase is the segment-parallel full-text scan: that
   * scan publishes the snapshot it planned on, and it is the plan whose per-segment payload copies
   * the fetch removes. Every other shape keeps the fused plan; `force` fails instead of silently
   * measuring the fused path.
   */
  private def deferredFtsPlan(
      k: Integer,
      searchColumns: Seq[String],
      filter: Option[String],
      outputColumns: Seq[String],
      withRowId: Option[java.lang.Boolean],
      options: java.util.HashMap[String, String],
      resolved: ResolvedLanceTable,
      deferralOverride: Option[String]): Option[LogicalPlan] = {
    val mode = deferralOverride.getOrElse(
      LancePayloadDeferral.normalizeFtsMode(LancePayloadDeferral.mode(SparkSession.active)))
    if (mode == "off") {
      return None
    }
    // `_rowid` is the identity the fetch needs, so the fetch schema always carries it; it is
    // projected away below when the caller did not ask for it, exactly like the fused plan.
    val fetchSchema = outputSchema(
      resolved.table.schema(),
      outputColumns,
      FtsScoreColumn,
      Some(java.lang.Boolean.TRUE))
    val payloadFields = fetchSchema.fields.filterNot(field => isFtsRankingColumn(field.name)).toSeq
    if (payloadFields.isEmpty) {
      return None
    }
    ftsDeferralUnavailableReason(searchColumns, filter, resolved, options) match {
      case Some(reason) =>
        if (mode == "force") {
          throw new IllegalArgumentException(
            s"deferral => 'force' cannot defer the SEARCH payload: $reason. " +
              s"Set ${LancePayloadDeferral.ModeConf}=off or add deferral => 'off' to read the " +
              "payload inside the scan.")
        }
        logger.warn("SEARCH keeps the fused payload plan: {}", reason)
        None
      case None =>
        val unsupported = payloadFields.filterNot(isDeferrablePayload).map(_.name)
        val columns = payloadFields.map(_.name).mkString("[", ", ", "]")
        val decision =
          LancePayloadDeferral.ftsPlan(
            SparkSession.active,
            "SEARCH",
            fetchSchema,
            payloadFields.map(_.name),
            k.longValue(),
            unsupported,
            Some(mode))
        decision match {
          case Some(settings) =>
            logger.info(
              s"SEARCH deferred payload: k=${k.intValue()}, columns=$columns, " +
                s"estimatedRowWidth=${settings.estimatedRowWidth}, " +
                s"estimatedBytesPerUnit=${settings.estimatedPayloadBytes}, " +
                s"chunkRows=${settings.chunkRows}")
          case None =>
            logger.info(s"SEARCH fused payload: k=${k.intValue()}, columns=$columns")
        }
        decision.map { settings =>
          val plan = deferredFtsRelation(
            fetchSchema,
            payloadFields.map(_.name),
            settings,
            k,
            options,
            resolved)
          if (withRowId.contains(java.lang.Boolean.TRUE)) plan
          else finishSearch(plan, isBatch = false, fetchSchema, wantsRowId = false)
        }
    }
  }

  /** Why this SEARCH cannot run as a segment-parallel scan, or `None` when it can. */
  private def ftsDeferralUnavailableReason(
      searchColumns: Seq[String],
      filter: Option[String],
      resolved: ResolvedLanceTable,
      options: java.util.HashMap[String, String]): Option[String] = {
    if (!DistributedFtsSettings.enabled()) {
      return Some(
        s"the segment-parallel full-text scan is off (${DistributedFtsSettings.ENABLED_CONF}=false)")
    }
    if (searchColumns.size != 1) {
      return Some(
        "a search over more than one column runs multi_match, which the segment-parallel " +
          "full-text scan cannot execute")
    }
    if (filter.isDefined) {
      return Some(
        "a SEARCH filter is pushed into the scan, and the segment-parallel full-text scan runs " +
          "unfiltered queries only")
    }
    val ref = resolved.table.readOptions().getRef
    if (ref != null && ref.isBranchOrTag) {
      return Some("the segment-parallel full-text scan cannot read a branch or a tag")
    }
    val coverage = LanceDistributedFtsScan.coverage(
      resolved.table.readOptions(),
      resolved.table.getInitialStorageOptions,
      searchColumns.head)
    // The eligibility decision and the later scan/fetch must read the same snapshot, including
    // when the check keeps the fused plan. Never reopen a second "latest" after this decision.
    options.put(
      LanceSparkReadOptions.CONFIG_VERSION,
      coverage.readOptions().getRef.getVersionNumber.get.toString)
    if (coverage.unavailableReason().isPresent) Some(coverage.unavailableReason().get())
    else None
  }

  /** The narrow ranking plus the row-id fetch, both on the snapshot the scan publishes. */
  private def deferredFtsRelation(
      fetchSchema: StructType,
      payloadNames: Seq[String],
      settings: LancePayloadDeferral.Settings,
      k: Integer,
      options: java.util.HashMap[String, String],
      resolved: ResolvedLanceTable): LogicalPlan = {
    val versionPin = new LanceSearchVersionPin()
    val relation = DataSourceV2Relation.create(
      new LancePinnedFtsSearchTable(resolved.table, versionPin),
      Some(resolved.catalog),
      Some(resolved.identifier),
      new CaseInsensitiveStringMap(options))
    // `_score` and `_rowid` are metadata columns: they only become attributes of the relation once
    // the analyzer adds them, which is after a table function has returned its plan. Adding them
    // here lets the ranking and the fetch address them by name while the plan is built.
    val withMetadata = relation.withMetadataColumns()
    val score = columnOf(withMetadata, FtsScoreColumn)
    val rowId = columnOf(withMetadata, RowIdColumn)
    val narrow = Project(Seq(score, rowId), withMetadata)
    val ordered = CatalystCompat.sort(Seq(SortOrder(score, Descending)), global = true, narrow)
    val winners = Limit(Literal(k.intValue()), ordered)
    val source = new LanceFetchPayloadSource(
      resolved.table.readOptions(),
      resolved.table.getInitialStorageOptions,
      resolved.table.getNamespaceImpl,
      resolved.table.getNamespaceProperties,
      DatasetLeaseSettings.fromActiveSession)
    fetchPayload(
      winners,
      fetchSchema,
      payloadNames,
      Seq(FtsScoreColumn, RowIdColumn),
      FtsScoreColumn,
      isBatch = false,
      source,
      settings,
      rangeGrouping = true,
      versionPin)
  }

  /** Whether a result column is ranking state rather than payload. */
  private def isFtsRankingColumn(name: String): Boolean =
    name.equalsIgnoreCase(FtsScoreColumn) || name.equalsIgnoreCase(RowIdColumn)

  private def searchProjectList(
      outputColumns: Seq[String],
      withRowId: Option[java.lang.Boolean]): Seq[NamedExpression] = {
    val normalized = normalizeOutputColumns(outputColumns)
    val buf = ArrayBuffer.empty[NamedExpression]
    if (normalized.isEmpty) {
      buf += UnresolvedStar(None)
    } else {
      normalized.foreach(column => buf += UnresolvedAttribute.quoted(column))
    }
    if (!normalized.exists(_.equalsIgnoreCase(FtsScoreColumn))) {
      buf += UnresolvedAttribute.quoted(FtsScoreColumn)
    }
    if (withRowId.contains(java.lang.Boolean.TRUE) &&
      !normalized.exists(_.equalsIgnoreCase(RowIdColumn))) {
      buf += UnresolvedAttribute.quoted(RowIdColumn)
    }
    buf.toSeq
  }

  def hybridSearch(args: Seq[Expression]): LogicalPlan = {
    val parsed = parseArgs("HYBRID_SEARCH", args, Seq(TableArg, QueryVectorArg, QueryArg, "k"))
    val tableName = requiredString(parsed, TableArg)
    val queryVector = requiredFloatArray(parsed, QueryVectorArg)
    val queryText = optionalString(parsed, QueryArg)
      .orElse(optionalString(parsed, SearchQueryArg))
      .getOrElse(throw new IllegalArgumentException("HYBRID_SEARCH requires query"))
    val k = optionalInt(parsed, "num_results")
      .orElse(optionalInt(parsed, "limit"))
      .orElse(optionalInt(parsed, "k"))
      .getOrElse(DefaultK)
    val offset = optionalInt(parsed, "offset").getOrElse(Integer.valueOf(0))
    val window = resultWindow(k, offset)
    val candidateK = optionalInt(parsed, "candidates")
      .orElse(optionalInt(parsed, "num_candidates"))
      .orElse(optionalInt(parsed, "candidate_count"))
      .map(value => Integer.valueOf(math.max(value.intValue(), window.intValue())))
      .getOrElse(window)
    val outputColumns = optionalStringArray(parsed, ColumnsArg).getOrElse(Seq.empty)
    val filter = optionalString(parsed, "filter").orNull
    val withRowId = effectiveWithRowId(parsed, outputColumns)
    val rrfK = optionalFloat(parsed, "rrf_k").getOrElse(java.lang.Float.valueOf(60.0f))
    val version = optionalLong(parsed, "version")

    val resolved = resolveLanceTable(tableName, version)
    Utils.validateFullTextSearchSchema(resolved.table.schema())
    val readOptions = resolved.table.readOptions()
    val movingRef = readOptions.getRef != null && readOptions.getRef.isBranchOrTag
    val vectorSchemaColumns =
      hybridSideOutputColumns(resolved.table.schema(), outputColumns, DistanceMetricColumn)
    val ftsSchemaColumns =
      hybridSideOutputColumns(resolved.table.schema(), outputColumns, FtsScoreColumn)
    val vectorSchema =
      outputSchema(
        resolved.table.schema(),
        vectorSchemaColumns,
        DistanceMetricColumn,
        Some(java.lang.Boolean.TRUE))
    val ftsSchema =
      outputSchema(
        resolved.table.schema(),
        ftsSchemaColumns,
        FtsScoreColumn,
        Some(java.lang.Boolean.TRUE))
    val schema = hybridOutputSchema(resolved.table.schema(), outputColumns, withRowId)

    val vectorRequestColumns = namespaceOutputColumns(vectorSchemaColumns)
    val ftsRequestColumns = namespaceOutputColumns(ftsSchemaColumns)

    val vectorQuery = LanceSearchQuery
      .builder(SearchType.VECTOR)
      .tableId(resolved.table.readOptions().getTableId)
      .namespaceImpl(resolved.table.getNamespaceImpl)
      .namespaceProperties(resolved.table.getNamespaceProperties)
      .readOptions(readOptions)
      .initialStorageOptions(resolved.table.getInitialStorageOptions)
      .outputColumns(vectorRequestColumns.asJava)
      .vector(queryVector.asJava)
      .topK(candidateK)
      .vectorColumn(optionalString(parsed, "vector_column").orNull)
      .indexName(optionalString(parsed, "index").orElse(
        optionalString(parsed, "index_name")).orNull)
      .distanceType(optionalString(parsed, "distance_type").orNull)
      .filter(filter)
      .version(version.orNull)
      .withRowId(java.lang.Boolean.TRUE)
      .nprobes(optionalInt(parsed, "nprobes").orNull)
      .ef(optionalInt(parsed, "ef").orNull)
      .refineFactor(optionalInt(parsed, "refine_factor").orNull)
      .lowerBound(optionalFloat(parsed, "lower_bound").orNull)
      .upperBound(optionalFloat(parsed, "upper_bound").orNull)
      .bypassVectorIndex(optionalBoolean(parsed, "bypass_vector_index").orNull)
      .fastSearch(optionalBoolean(parsed, "fast_search").orNull)
      .prefilter(optionalBoolean(parsed, "prefilter").orNull)
      .build()

    val ftsQuery = LanceSearchQuery
      .builder(SearchType.FULL_TEXT)
      .tableId(resolved.table.readOptions().getTableId)
      .namespaceImpl(resolved.table.getNamespaceImpl)
      .namespaceProperties(resolved.table.getNamespaceProperties)
      .readOptions(readOptions)
      .initialStorageOptions(resolved.table.getInitialStorageOptions)
      .outputColumns(ftsRequestColumns.asJava)
      .textQuery(queryText)
      .searchColumns(optionalStringArray(parsed, SearchColumnsArg).getOrElse(Seq.empty).asJava)
      .topK(candidateK)
      .filter(filter)
      .prefilter(optionalBoolean(parsed, "prefilter").orNull)
      .version(version.orNull)
      .withRowId(java.lang.Boolean.TRUE)
      .build()

    val hybridQuery =
      new LanceHybridSearchQuery(vectorQuery, ftsQuery, vectorSchema, ftsSchema, k, offset, rrfK)
    distributedHybridRelation(schema, hybridQuery, resolved) match {
      case Right(plan) => plan
      case Left(reason) =>
        if (movingRef) {
          throw new IllegalArgumentException(
            "HYBRID_SEARCH cannot read a branch or tag through namespace fallback: " +
              "the namespace queryTable API cannot preserve the selected reference. " + reason)
        }
        if (vectorQuery.getIndexName != null) {
          throw new IllegalArgumentException(
            s"HYBRID_SEARCH index => '${vectorQuery.getIndexName}' cannot fall back: $reason. " +
              "The namespace queryTable API cannot choose a named vector index.")
        }
        logger.warn(s"HYBRID_SEARCH uses namespace fallback: $reason")
        hybridRelation("HYBRID_SEARCH", schema, hybridQuery.withFallbackReason(reason), resolved)
    }
  }

  /** Resolve one snapshot before either side can plan a segment or the fetch can reopen it. */
  private def distributedHybridRelation(
      schema: StructType,
      query: LanceHybridSearchQuery,
      resolved: ResolvedLanceTable): Either[String, LogicalPlan] = {
    val vector = query.getVectorQuery
    val fts = query.getFullTextQuery
    val columns = fts.getSearchColumns.asScala.toSeq
    val ref = vector.getReadOptions.getRef
    val fullSchema = if (schema.fields.exists(_.name == RowIdColumn)) schema
    else schema.add(StructField(RowIdColumn, DataTypes.LongType, nullable = false))
    val payload =
      fullSchema.fields.filterNot(f => isHybridMetricColumn(f.name) || f.name == RowIdColumn)
    if (!distributedSearchEnabled) return Left("spark.sql.lance.search.distributed.enabled=false")
    if (!DistributedFtsSettings.enabled())
      return Left(s"${DistributedFtsSettings.ENABLED_CONF}=false")
    if (columns.size != 1) return Left("distributed hybrid search needs exactly one search column")
    if (Option(vector.getFilter).exists(_.nonEmpty))
      return Left("filter is not supported by distributed hybrid search")
    if (ref != null && ref.isBranchOrTag)
      return Left("branch or tag reads are not supported by distributed hybrid search")
    distributedFallbackReason(vector, resolved.table.schema()) match {
      case Some(reason) => return Left(reason)
      case None =>
    }
    if (payload.exists(f => !isDeferrablePayload(f)))
      return Left("the requested nested payload cannot be fetched by row id")

    val textColumns = columns.map(_.toLowerCase(Locale.ROOT)).toSet
    val carryStrings = java.lang.Boolean.parseBoolean(
      SparkSession.active.conf.get(HybridCarryStringsConf, "false"))
    val carriedFields = ArrayBuffer.empty[StructField]
    var carriedWidth = 0L
    payload.foreach { field =>
      val width = estimatedHybridCarryWidth(field.dataType, carryStrings)
      if (width > 0L &&
        !textColumns.contains(field.name.toLowerCase(Locale.ROOT)) &&
        carriedWidth + width <= 64L) {
        carriedFields += field
        carriedWidth += width
      }
    }
    val carried = carriedFields.toArray
    val fetchedFields = payload.filterNot(field => carried.exists(_.name == field.name))
    val namespaceCoverage = namespaceHybridCoverage(vector, columns.head)
    val namespaceVersion = namespaceCoverage match {
      case Left(reason) => return Left(reason)
      case Right(version) => version
    }
    val pinnedReadOptions = vector.getReadOptions.withRef(LanceRef.ofMain(namespaceVersion))
    val dataset = Utils.openDatasetBuilder(pinnedReadOptions)
      .initialStorageOptions(resolved.table.getInitialStorageOptions).build()
    val coverage =
      try {
        LanceDistributedFtsScan.coverage(dataset, pinnedReadOptions, columns.head)
      } finally dataset.close()
    if (coverage.unavailableReason().isPresent) return Left(coverage.unavailableReason().get())
    val pinned = coverage.readOptions()
    val versionPin = new LanceSearchVersionPin()
    versionPin.record(pinned)
    val scanQuery = vector.toBuilder
      .readOptions(pinned)
      .initialStorageOptions(resolved.table.getInitialStorageOptions)
      .version(pinned.getRef.getVersionNumber.get)
      // `_rowid` is a virtual column: it comes from withRowId, never from the projection. Asking
      // for it as a data column too returns a second, per-fragment row id in the same response.
      // Keep an explicit projection even without carried payload: an empty list means all columns
      // to the native scanner and would undo payload deferral for every vector candidate.
      .outputColumns((carried.map(_.name).toSeq :+ DistanceMetricColumn).asJava)
      .withRowId(true).build()
    val vectorSchema = StructType(Seq(
      StructField(RowIdColumn, DataTypes.LongType, nullable = false),
      StructField(DistanceMetricColumn, DataTypes.FloatType, nullable = true)) ++ carried)
    val textSchema = StructType(Seq(
      StructField(RowIdColumn, DataTypes.LongType, nullable = false),
      StructField(FtsScoreColumn, DataTypes.FloatType, nullable = true)) ++ carried)
    // Resolve the named index/column/metric before either side submits a search task. Partition
    // planning stays lazy until Spark schedules the scan, when executor hosts are visible.
    val vectorScan = new LanceDistributedSearchScan(vectorSchema, scanQuery, null)
    vectorScan.validateSelection()
    val vectorRelation = DataSourceV2Relation.create(
      new LanceHybridCandidateTable("HYBRID_SEARCH_VECTOR", vectorScan),
      Some(resolved.catalog),
      Some(resolved.identifier),
      CaseInsensitiveStringMap.empty())
    val textScan = new LanceDistributedFtsScan(
      textSchema,
      pinned,
      resolved.table.getInitialStorageOptions,
      FullTextQuery.`match`(fts.getTextQuery, columns.head).asInstanceOf[FullTextQuery.MatchQuery],
      vector.getK)
    val textRelation = DataSourceV2Relation.create(
      new LanceHybridCandidateTable("HYBRID_SEARCH_FTS", textScan),
      Some(resolved.catalog),
      Some(resolved.identifier),
      CaseInsensitiveStringMap.empty())
    def tagged(plan: LogicalPlan, side: Int, metric: String): LogicalPlan = Project(
      Seq(
        Alias(Literal(side), "_hybrid_side")(),
        Alias(columnOf(plan, RowIdColumn), "_hybrid_rowid")(),
        Alias(columnOf(plan, metric), "_hybrid_metric")()) ++ carried.zipWithIndex.map {
        case (field, index) => Alias(columnOf(plan, field.name), s"_hybrid_payload_$index")()
      },
      plan)
    val candidates = Union(Seq(
      tagged(vectorRelation, 0, DistanceMetricColumn),
      tagged(textRelation, 1, FtsScoreColumn)))
    val rankingSchema = StructType(fullSchema.fields.filter(f =>
      isHybridMetricColumn(f.name) || f.name == RowIdColumn || carried.exists(_.name == f.name)))
    val resultColumns = rankingSchema.fields.map(f =>
      AttributeReference(f.name, f.dataType, f.nullable, f.metadata)()).toSeq
    val winners = LanceHybridRrfPlan(
      candidates,
      vector.getK,
      query.getK,
      query.getOffset,
      query.getRrfK,
      candidates.output(0),
      candidates.output(1),
      candidates.output(2),
      candidates.output.drop(3),
      resultColumns)
    val ranked = if (fetchedFields.isEmpty) winners
    else {
      val width =
        LancePayloadDeferral.estimatedPayloadWidth(fullSchema, fetchedFields.map(_.name).toSeq)
      val fetchSlices = math.max(
        1L,
        (query.getK.toLong + PayloadRowsPerFetchTask - 1L) / PayloadRowsPerFetchTask)
      val settings = LancePayloadDeferral.Settings(
        math.max(
          1,
          SparkSession.active.conf.get(
            LancePayloadDeferral.ChunkRowsConf,
            LancePayloadDeferral.DefaultChunkRows.toString).toInt),
        math.min(
          LancePayloadDeferral.fetchTaskCap(SparkSession.active).toLong,
          fetchSlices).toInt,
        width,
        width * query.getK.toLong)
      fetchPayload(
        winners,
        fullSchema,
        fetchedFields.map(_.name).toSeq,
        rankingSchema.fieldNames.toSeq,
        HybridScoreColumn,
        isBatch = false,
        new LanceFetchPayloadSource(
          pinned,
          resolved.table.getInitialStorageOptions,
          resolved.table.getNamespaceImpl,
          resolved.table.getNamespaceProperties,
          DatasetLeaseSettings.fromActiveSession),
        settings,
        rangeGrouping = true,
        versionPin)
    }
    Right(Project(schema.fields.map(f => columnOf(ranked, f.name)).toSeq, ranked))
  }

  /**
   * Checks FTS coverage and resolves the version through the namespace, without opening the
   * dataset on the driver. This keeps partial-coverage and empty-table fallbacks usable in
   * namespace-only deployments. The distributed path still opens the pinned version afterwards
   * to build segment tasks.
   */
  private def namespaceHybridCoverage(
      vector: LanceSearchQuery,
      column: String): Either[String, Long] = {
    val namespace = LanceRuntime.getOrCreateNamespace(
      vector.getNamespaceImpl,
      vector.getNamespaceProperties)
    if (namespace == null) return Left("Lance namespace is required for hybrid search")
    try {
      val requestedVersion: Option[Long] = Option(vector.getVersion).map(_.longValue).orElse(
        Option(vector.getReadOptions.getRef).flatMap(ref =>
          Option(ref.getVersionNumber).filter(_.isPresent).map(_.get.longValue)))
      val request = new ListTableIndicesRequest().id(vector.getTableId)
      requestedVersion.foreach(value => request.version(java.lang.Long.valueOf(value)))
      val response = namespace.listTableIndices(request)
      if (response == null) return Left("namespace did not return table index metadata")
      val indices = Option(response.getIndexes).map(_.asScala.toSeq).getOrElse(Seq.empty)
      val fts = indices.find { index =>
        val indexType = Option(index.getIndexType).getOrElse("")
        (indexType.equalsIgnoreCase("inverted") || indexType.equalsIgnoreCase("fts")) &&
        Option(index.getColumns).exists(_.asScala.exists(_.equalsIgnoreCase(column)))
      }
      if (fts.isEmpty) return Left(s"no full-text index covers column '$column'")
      val index = fts.get
      val indexed = Option(index.getNumIndexedRows).map(_.longValue)
      val unindexed = Option(index.getNumUnindexedRows).map(_.longValue)
      (indexed, unindexed) match {
        case (Some(0L), Some(0L)) =>
          return Left("the table is empty (no fragments to cover)")
        case (Some(rows), Some(0L)) if rows > 0L =>
        case (Some(_), Some(missing)) =>
          return Left(s"the FTS index does not cover every fragment ($missing unindexed rows)")
        case _ =>
          return Left("namespace did not report FTS index coverage")
      }
      val version: Long = requestedVersion.getOrElse {
        val versionRequest = new DescribeTableVersionRequest().id(vector.getTableId)
        val response = namespace.describeTableVersion(versionRequest)
        if (response == null || response.getVersion == null || response.getVersion.getVersion == null) {
          return Left("namespace did not return a table version")
        }
        response.getVersion.getVersion.longValue()
      }
      Right(version)
    } catch {
      case _: LanceNamespaceUnsupported | _: UnsupportedOperationException =>
        Left("namespace cannot verify FTS coverage without driver storage access")
    } finally {
      if (namespace != null && namespace.isInstanceOf[Closeable]) {
        namespace.asInstanceOf[Closeable].close()
      }
    }
  }

  /**
   * Nominal bytes for a payload column that may travel with hybrid candidates. Variable-length
   * strings and binary columns are fetched by default because Spark/Lance schema does not prove
   * their width; `hybrid.payload.carry.strings=true` opts into an identifier-sized 32-byte estimate.
   * The FTS text column is never carried, and the total is capped at 64 bytes.
   */
  private def estimatedHybridCarryWidth(dataType: DataType, carryStrings: Boolean): Long =
    dataType match {
      case DataTypes.BooleanType | DataTypes.ByteType => 1L
      case DataTypes.ShortType => 2L
      case DataTypes.IntegerType | DataTypes.FloatType | DataTypes.DateType => 4L
      case DataTypes.LongType | DataTypes.DoubleType | DataTypes.TimestampType => 8L
      case DataTypes.StringType | DataTypes.BinaryType => if (carryStrings) 32L else 0L
      case _ => 0L
    }

  private def relation(
      functionName: String,
      schema: StructType,
      query: LanceSearchQuery,
      resolved: ResolvedLanceTable): LogicalPlan = {
    val fallbackReason = distributedFallbackReason(query, resolved.table.schema())
    if (distributedSearchEnabled && fallbackReason.isEmpty) {
      distributedRelation(functionName, schema, query, resolved)
    } else {
      if (fallbackReason.isDefined &&
        (query.isBatch || Option(query.getIndexName).exists(_.nonEmpty))) {
        throw new IllegalArgumentException(
          s"$functionName cannot fall back to namespace execution: ${fallbackReason.get}. " +
            "The namespace API cannot preserve a batch's query_id or a named index. " +
            "This query needs distributed post-filter/distance-bound support.")
      }
      if (fallbackReason.isDefined && !LanceRuntime.supportsQueryTable(query.getNamespaceImpl)) {
        throw new IllegalArgumentException(
          s"$functionName cannot preserve this query through the namespace: ${fallbackReason.get}. " +
            "The configured namespace does not implement queryTable.")
      }
      if (query.isBatch) {
        throw new IllegalArgumentException(
          s"$functionName with a batch of queries requires distributed search: the namespace " +
            "queryTable response carries no query attribution, so every row would be missing its " +
            "query_id. Set spark.sql.lance.search.distributed.enabled=true to run it as Spark " +
            "tasks.")
      }
      val requestedIndex = query.getIndexName
      if (requestedIndex != null && !requestedIndex.isEmpty) {
        // The namespace queryTable request has no index field, so the server would pick the index
        // itself. Failing here is the only honest answer: silently ignoring the name is exactly
        // the "measured the wrong index" failure this option exists to prevent.
        throw new IllegalArgumentException(
          s"$functionName index => '$requestedIndex' requires distributed search: the namespace " +
            "queryTable API cannot choose an index, so the server would pick it. Set " +
            "spark.sql.lance.search.distributed.enabled=true to search a named index.")
      }
      fallbackReason.foreach(reason =>
        logger.warn(s"$functionName uses namespace fallback: $reason"))
      if (query.getQueryParallelism != null) {
        logger.warn(
          "Ignoring query_parallelism on namespace VECTOR_SEARCH; it is a performance hint only")
      }
      val (namespaceQuery, metricFallback) = prepareNamespaceVectorSearch(query)
      val effectiveFallback = metricFallback.orElse(fallbackReason)
      metricFallback.foreach(reason =>
        logger.warn(s"$functionName uses exact flat fallback: $reason"))
      searchRelation(functionName, schema, namespaceQuery, resolved, effectiveFallback)
    }
  }

  /** Namespace requests cannot name an index; use flat search when implicit selection is unsafe. */
  private def prepareNamespaceVectorSearch(
      query: LanceSearchQuery): (LanceSearchQuery, Option[String]) = {
    if (java.lang.Boolean.TRUE.equals(query.getBypassVectorIndex)) {
      return (query, None)
    }
    val dataset = Utils
      .openDatasetBuilder(query.getReadOptions)
      .initialStorageOptions(query.getInitialStorageOptions)
      .runtimeNamespace(query.getNamespaceImpl, query.getNamespaceProperties, query.getTableId)
      .build()
    try {
      val indices = dataset.describeIndices(new IndexCriteria.Builder().build()).asScala.toSeq
      val column = Option(query.getVectorColumn).filter(_.nonEmpty).getOrElse("vector")
      val selected = VectorIndexSelection.selectIndexOnColumn(
        dataset,
        indices.asJava,
        column,
        query.getDistanceType,
        true)
      val pinned = query.toBuilder.version(dataset.version()).build()
      val fastSearch = java.lang.Boolean.TRUE.equals(query.getFastSearch)
      if (!selected.isPresent && query.getDistanceType != null) {
        if (fastSearch) {
          throw new IllegalArgumentException(
            s"fast_search cannot use a vector index with distance_type '${query.getDistanceType}': " +
              "no matching index exists on the selected column")
        }
        return (
          pinned.toBuilder.bypassVectorIndex(true).build(),
          Some(
            s"no vector index matches distance_type '${query.getDistanceType}'; exact flat search"))
      }
      if (selected.isPresent && query.getDistanceType != null) {
        val index = selected.get()
        val vectorNames = indices.filter(VectorIndexSelection.isVectorIndex).map(_.getName).toSet
        val fieldId = index.getFieldIds.get(0)
        val first = dataset.getIndexes.asScala.find(segment =>
          vectorNames.contains(segment.name()) && !segment.fields().isEmpty &&
            segment.fields().get(0) == fieldId)
        if (!first.exists(_.name() == index.getName)) {
          if (fastSearch) {
            throw new IllegalArgumentException(
              "fast_search cannot use the matching index through namespace queryTable; enable " +
                "spark.sql.lance.search.distributed.enabled and specify index => '<name>'")
          }
          return (
            pinned.toBuilder.bypassVectorIndex(true).build(),
            Some("namespace queryTable cannot select the matching index; exact flat search " +
              s"with distance_type '${query.getDistanceType}'"))
        }
      }
      (pinned, None)
    } catch {
      case e: IllegalArgumentException => throw e
      case e: Exception =>
        throw new IllegalStateException(
          "Cannot validate vector index selection before namespace queryTable: " +
            "index discovery failed",
          e)
    } finally {
      dataset.close()
    }
  }

  /** Search served by the namespace itself: one partition, results already globally ranked. */
  private def searchRelation(
      functionName: String,
      schema: StructType,
      query: LanceSearchQuery,
      resolved: ResolvedLanceTable,
      fallbackReason: Option[String] = None): LogicalPlan =
    DataSourceV2Relation.create(
      new LanceSearchTable(functionName, schema, query, fallbackReason.orNull),
      Some(resolved.catalog),
      Some(resolved.identifier),
      CaseInsensitiveStringMap.empty())

  /**
   * Search executed by Spark tasks, one per searchable unit of the dataset. Every worker requests
   * `k + offset` rows (LanceSearchQuery.k = userK + offset, set by
   * LanceSearchTableFunctions.vectorSearch), so the merge has to happen here: sort globally, drop
   * the first `offset` rows, then take `userK`.
   */
  private def distributedRelation(
      functionName: String,
      schema: StructType,
      query: LanceSearchQuery,
      resolved: ResolvedLanceTable): LogicalPlan = {
    // lance-core sorts by (`_distance`, row id); on distance alone, tied rows land on the k and
    // offset boundaries in task arrival order and paging stops being repeatable. So read the row
    // id even when the query did not ask for it, and project it away afterwards.
    val wantsRowId = java.lang.Boolean.TRUE == query.getWithRowId
    // A batch carries its query allocation through the native `query_index` column; `query_id` is
    // produced on top of the scan, so it must not be part of the scan's own schema.
    val relationSchema =
      if (query.isBatch) StructType(schema.fields.filterNot(_.name == QueryIdColumn))
      else schema
    val postfilter =
      Option(query.getFilter)
        .filter(value => !value.isEmpty && java.lang.Boolean.TRUE != query.getPrefilter)
    val filterColumns = postfilter.toSeq.flatMap(value =>
      filterReferencedColumns(value, resolved.table.schema())).distinct
    val filterFields = filterColumns
      .filterNot(column => relationSchema.fields.exists(_.name.equalsIgnoreCase(column)))
      .map(column => findField(resolved.table.schema(), column))
    val internalRelationSchema = StructType(relationSchema.fields ++ filterFields)
    val scanSchema =
      if (wantsRowId) internalRelationSchema
      else internalRelationSchema.add(StructField(RowIdColumn, DataTypes.LongType, nullable = true))
    val scanColumns =
      if (query.getOutputColumns.isEmpty) Seq.empty
      else (query.getOutputColumns.asScala.toSeq ++ filterColumns).distinct
    val scanQuery = query.toBuilder
      .filter(if (postfilter.isDefined) null else query.getFilter)
      .outputColumns(scanColumns.asJava)
      .withRowId(true)
      .build()
    val postfilterExpression =
      postfilter.map(value => SparkSession.active.sessionState.sqlParser.parseExpression(value))

    val batchSchema =
      if (scanQuery.isBatch) {
        // lance-core appends the query each row belongs to; the reader needs the column in the
        // schema for it to survive into the Spark batch.
        StructType(
          StructField(
            QueryIndexColumn,
            DataTypes.IntegerType,
            nullable = false) +: scanSchema.fields)
      } else {
        scanSchema
      }

    // Everything the ranking does not read is payload: it is either read inside the native search
    // (fused) or fetched by row id after the global ranking (deferred).
    val payloadFields =
      batchSchema.fields.filterNot(field => isRankingColumn(field.name, scanQuery.isBatch)).toSeq
    val candidates =
      scanQuery.getK.longValue() * math.max(scanQuery.getQueryCount().toLong, 1L)
    // The internal ranking columns the child carries, in the order the ranking plan exposes them.
    val narrowColumns =
      if (scanQuery.isBatch) {
        Seq(QueryIndexColumn, DistanceMetricColumn, RowIdColumn)
      } else {
        Seq(DistanceMetricColumn, RowIdColumn)
      }
    // A payload column cannot be deferred when takeRows would not round-trip it (nested layout) or
    // when its name collides with a narrow column, which would make the two indistinguishable.
    val unsupportedPayload =
      payloadFields.filter { field =>
        !isDeferrablePayload(field) ||
        narrowColumns.exists(_.equalsIgnoreCase(field.name))
      }.map(_.name)
    val deferral =
      if (postfilter.isDefined) {
        val mode = LancePayloadDeferral.mode(SparkSession.active)
        if (!Set("off", "false", "auto", "true", "force", "always").contains(mode)) {
          throw new IllegalArgumentException(
            s"${LancePayloadDeferral.ModeConf} must be one of off, auto or force, but was '$mode'")
        }
        if (mode == "force" || mode == "always") {
          throw new IllegalArgumentException(
            "Forced payload deferral cannot evaluate a postfilter before offset with a " +
              "ranking-only scan. Use auto or off for the fused distributed postfilter plan.")
        }
        None
      } else {
        LancePayloadDeferral.vectorPlan(
          SparkSession.active,
          "VECTOR_SEARCH",
          batchSchema,
          payloadFields.map(_.name),
          candidates,
          unsupportedPayload,
          math.max(scanQuery.getQueryCount().toLong, 1L)).map { settings =>
          if (scanQuery.isBatch) {
            settings
          } else {
            val slices = math.max(
              1L,
              (candidates + PayloadRowsPerFetchTask - 1) / PayloadRowsPerFetchTask)
            settings.copy(fetchTasks = math.min(settings.fetchTasks.toLong, slices).toInt)
          }
        }
      }

    // The scan pins the snapshot while it plans; the fetch node reads that pin afterwards so the
    // payload comes from the version the search actually saw.
    val versionPin = new LanceSearchVersionPin()

    def relation(tableSchema: StructType): LogicalPlan =
      DataSourceV2Relation.create(
        new LanceDistributedSearchTable(functionName, tableSchema, scanQuery, versionPin),
        Some(resolved.catalog),
        Some(resolved.identifier),
        CaseInsensitiveStringMap.empty())

    if (logger.isInfoEnabled) {
      val columns = payloadFields.map(_.name).mkString("[", ", ", "]")
      deferral match {
        case Some(settings) =>
          logger.info(
            s"VECTOR_SEARCH deferred payload: columns=$columns, candidatesPerUnit=$candidates, " +
              s"estimatedRowWidth=${settings.estimatedRowWidth}, " +
              s"estimatedBytesPerUnit=${settings.estimatedPayloadBytes}, " +
              s"chunkRows=${settings.chunkRows}")
        case None =>
          logger.info(
            s"VECTOR_SEARCH fused payload: columns=$columns, candidatesPerUnit=$candidates")
      }
    }

    val ranked = deferral match {
      case None =>
        rankSearch(relation(batchSchema), scanQuery, postfilterExpression)
      case Some(settings) =>
        val narrowSchema =
          StructType(
            batchSchema.fields.filterNot(field => payloadFields.exists(_.name == field.name)))
        val winners = rankSearch(relation(narrowSchema), scanQuery)
        fetchPayload(
          winners,
          batchSchema,
          payloadFields.map(_.name),
          narrowColumns,
          DistanceMetricColumn,
          scanQuery.isBatch,
          new LanceFetchPayloadSource(
            scanQuery.getReadOptions,
            resolved.table.getInitialStorageOptions,
            scanQuery.getNamespaceImpl,
            scanQuery.getNamespaceProperties,
            DatasetLeaseSettings.fromActiveSession),
          settings,
          // A single query fetches k winners, like the full-text path, so split them into
          // `fetch.tasks` contiguous rank slices and read them in parallel. A batch can carry
          // k x queries winners; its natural partition count is the request row cap, not the
          // small fetch.tasks cap, so it keeps the historical request-sized split.
          rangeGrouping = !scanQuery.isBatch,
          versionPin)
    }

    finishSearch(ranked, scanQuery.isBatch, schema, wantsRowId)
  }

  /** Whether a column is one the ranking itself needs, and so stays in the narrow scan. */
  private def isRankingColumn(name: String, batch: Boolean): Boolean =
    name.equalsIgnoreCase(DistanceMetricColumn) ||
      name.equalsIgnoreCase(RowIdColumn) ||
      (batch && name.equalsIgnoreCase(QueryIndexColumn))

  /** Whether a payload column can be fetched by row id without changing its Arrow layout. */
  private def isDeferrablePayload(field: StructField): Boolean = field.dataType match {
    case _: StructType | _: MapType => false
    case ArrayType(element, _) =>
      !element.isInstanceOf[StructType] && !element.isInstanceOf[MapType]
    case _ => true
  }

  private def columnOf(plan: LogicalPlan, name: String): Attribute =
    plan.output
      .find(attr => attr.name == name)
      .getOrElse {
        throw new IllegalStateException(
          s"Internal column ${name} is missing from vector_search plan.")
      }

  /** The global ranking of a search: sort and limit one query, rank inside each query for a batch. */
  private def rankSearch(
      rel: LogicalPlan,
      query: LanceSearchQuery,
      postfilter: Option[Expression] = None): LogicalPlan = {
    if (query.isBatch) {
      // A batch cannot reuse the sort-and-limit below: that keeps the global k, and the rows a
      // query needs can be any distance, so ranking has to happen inside each query first.
      val ranked = batchRanking(rel, query.getK)
      return postfilter.map(expr => Filter(expr, ranked)).getOrElse(ranked)
    }

    val sortOrder =
      Seq(
        SortOrder(columnOf(rel, DistanceMetricColumn), Ascending),
        SortOrder(columnOf(rel, RowIdColumn), Ascending))
    // Built through the compat factory: Spark 4.x widened this constructor's signature.
    val sorted = CatalystCompat.sort(sortOrder, global = true, rel)
    val totalCandidates = query.getK
    val effectiveOffset =
      if (query.getOffset != null) query.getOffset.intValue() else 0
    val userK = math.max(totalCandidates - effectiveOffset, 0)
    val candidateLimited =
      GlobalLimit(Literal(totalCandidates), LocalLimit(Literal(totalCandidates), sorted))
    val filtered =
      postfilter.map(expr => Filter(expr, candidateLimited)).getOrElse(candidateLimited)
    if (effectiveOffset > 0) {
      GlobalLimit(
        Literal(userK),
        LocalLimit(Literal(userK), Offset(Literal(effectiveOffset), filtered)))
    } else {
      filtered
    }
  }

  /**
   * Adds the payload columns of the declared schema to the narrow result by row id.
   *
   * <p>The shape itself is built by [[LanceFetchPayloadPlan]], which the `lance_match` rewrite
   * shares, so the two plan paths cannot drift apart.
   */
  private def fetchPayload(
      winners: LogicalPlan,
      outputSchema: StructType,
      payloadNames: Seq[String],
      narrowColumns: Seq[String],
      rankingColumn: String,
      isBatch: Boolean,
      source: LanceFetchPayloadSource,
      settings: LancePayloadDeferral.Settings,
      rangeGrouping: Boolean,
      versionPin: LanceSearchVersionPin): LogicalPlan =
    LanceFetchPayloadPlan.attach(
      winners,
      outputSchema,
      payloadNames,
      narrowColumns,
      rankingColumn,
      isBatch,
      source,
      settings,
      rangeGrouping,
      versionPin)

  /** The caller-visible projection: `query_id` for a batch, `_rowid` only when it was asked for. */
  private def finishSearch(
      plan: LogicalPlan,
      isBatch: Boolean,
      schema: StructType,
      wantsRowId: Boolean): LogicalPlan = {
    if (isBatch) {
      val projected = schema.fields.map { field =>
        val source =
          if (field.name == QueryIdColumn) columnOf(plan, QueryIndexColumn)
          else columnOf(plan, field.name)
        Alias(source, field.name)(): NamedExpression
      }.toSeq
      Project(projected, plan)
    } else {
      val projected = schema.fields.map { field =>
        Alias(columnOf(plan, field.name), field.name)(): NamedExpression
      }.toSeq
      Project(projected, plan)
    }
  }

  /**
   * The global top-k of every query: each task returns its own top k per query, and the merge has
   * to keep k per query rather than k overall, so the rows are ranked inside their query first.
   * Row id breaks ties the way lance-core does (by `_distance`, then row id).
   *
   * <p>[[LanceBatchTopK]] keeps k rows of state per query and never sorts the candidates. The old
   * `batch.merge.mode=spark` window plan is gone; that value is a deprecated alias for the bounded
   * merge and only produces a warning, while a misspelled value still fails.
   */
  private def batchRanking(rel: LogicalPlan, k: Integer): LogicalPlan = {
    val partitionSpec = Seq(columnOf(rel, QueryIndexColumn))
    val orderSpec =
      Seq(
        SortOrder(columnOf(rel, DistanceMetricColumn), Ascending),
        SortOrder(columnOf(rel, RowIdColumn), Ascending))
    LanceBatchTopK.validateMergeMode(SparkSession.active)
    LanceBatchTopK(
      rel,
      k.intValue(),
      partitionSpec,
      orderSpec)

  }

  /** Returns canonical top-level columns referenced by a Spark filter expression. */
  private def filterReferencedColumns(filter: String, schema: StructType): Seq[String] = {
    val expression = SparkSession.active.sessionState.sqlParser.parseExpression(filter)
    expression.collect { case attribute: UnresolvedAttribute => attribute.nameParts.head }
      .distinct
      .map(name => findField(schema, name).name)
  }

  /** Only expressions with a known scalar Spark/native contract use the Spark postfilter. */
  private def isSparkPostfilterable(filter: String, schema: StructType): Boolean = {
    val expression =
      try {
        SparkSession.active.sessionState.sqlParser.parseExpression(filter)
      } catch {
        case _: ParseException => return false
      }
    !expression.exists {
      case attribute: UnresolvedAttribute =>
        attribute.nameParts.size != 1 ||
        !schema.fields.exists(_.name.equalsIgnoreCase(attribute.nameParts.head))
      case in: In => !in.list.forall(_.isInstanceOf[Literal])
      case _: Literal | _: EqualTo | _: GreaterThan | _: GreaterThanOrEqual |
          _: LessThan | _: LessThanOrEqual | _: And | _: Or | _: Not |
          _: IsNull | _: IsNotNull => false
      case _ => true
    }
  }

  private def distributedSearchEnabled: Boolean =
    java.lang.Boolean.parseBoolean(
      SparkSession.active.conf.get("spark.sql.lance.search.distributed.enabled", "true"))

  /** A performance preference must not change a query's filter or distance-bound semantics. */
  private def distributedFallbackReason(
      query: LanceSearchQuery,
      schema: StructType): Option[String] = {
    if (!distributedSearchEnabled) {
      return None
    }
    val hasFilter = query.getFilter != null && !query.getFilter.isEmpty
    if (hasFilter && java.lang.Boolean.TRUE != query.getPrefilter &&
      !isSparkPostfilterable(query.getFilter, schema)) {
      Some("filter expression is not supported by Spark distributed post-filter")
    } else if (java.lang.Boolean.FALSE == query.getPrefilter && !hasFilter) {
      Some("prefilter=false is not supported by the distributed scan")
    } else if ((query.getLowerBound != null || query.getUpperBound != null) &&
      !LanceVectorDistanceBounds.available()) {
      Some("lower_bound/upper_bound are not supported by this Lance Java/JNI binding")
    } else {
      None
    }
  }

  private def hybridRelation(
      functionName: String,
      schema: StructType,
      query: LanceHybridSearchQuery,
      resolved: ResolvedLanceTable): LogicalPlan = {
    val table = new LanceHybridSearchTable(functionName, schema, query)
    DataSourceV2Relation.create(
      table,
      Some(resolved.catalog),
      Some(resolved.identifier),
      CaseInsensitiveStringMap.empty())
  }

  /** Parses the inline `queries => array('0.1,0.2', ...)` form, one comma-separated list each. */
  private def parseInlineQueries(encoded: Seq[String]): Seq[Seq[java.lang.Float]] = {
    if (encoded.isEmpty) {
      throw new IllegalArgumentException("queries must name at least one query vector")
    }
    val parsed = encoded.map { one =>
      val values = one.split(",").map(_.trim)
      if (values.exists(_.isEmpty)) {
        throw new IllegalArgumentException(
          s"Every query in queries must be a comma-separated list of numbers, got: '$one'")
      }
      values.map { value =>
        try {
          java.lang.Float.valueOf(value)
        } catch {
          case _: NumberFormatException =>
            throw new IllegalArgumentException(
              s"'$value' in queries is not a number (query: '$one')")
        }
      }.toSeq
    }
    val dimension = parsed.head.size
    parsed.zipWithIndex.foreach { case (query, index) =>
      if (query.size != dimension) {
        throw new IllegalArgumentException(
          s"Every query vector must have dimension $dimension, but query $index has ${query.size}")
      }
    }
    parsed
  }

  /**
   * Reads one query vector per row of a table, ordered by its id column when one is given so the
   * `query_id` a result carries means the same thing on every run.
   */
  private def readQueryTable(
      name: String,
      vectorColumn: String,
      idColumn: Option[String]): Seq[Seq[java.lang.Float]] = {
    val spark = SparkSession.active
    val qualified = name
    val sql =
      s"SELECT `$vectorColumn` FROM $qualified" + idColumn.map(id => s" ORDER BY `$id`").getOrElse(
        "")
    val queries = scala.collection.mutable.ArrayBuffer.empty[Seq[java.lang.Float]]
    val iterator = spark.sql(sql).toLocalIterator()
    while (iterator.hasNext) {
      val row = iterator.next()
      val values = row.getList[Any](0)
      if (values != null) {
        val query = new Array[java.lang.Float](values.size())
        var i = 0
        while (i < query.length) {
          query(i) = java.lang.Float.valueOf(values.get(i).asInstanceOf[Number].floatValue())
          i += 1
        }
        queries += query.toSeq
      }
    }
    if (queries.isEmpty) {
      throw new IllegalArgumentException(
        s"query_table '$name' holds no vector rows; a batch search needs at least one query")
    }
    val dimension = queries.head.size
    queries.zipWithIndex.foreach { case (query, index) =>
      if (query.size != dimension) {
        throw new IllegalArgumentException(
          s"Every query vector must have dimension $dimension, but row $index of '$name' has " +
            s"${query.size}")
      }
    }
    queries.toSeq
  }

  private val CommonArguments =
    Set(TableArg, "k", "limit", "num_results", ColumnsArg, "filter", "version", "with_row_id")
  private val VectorArguments = Set(
    QueryVectorArg,
    "vector_column",
    "distance_type",
    "nprobes",
    "ef",
    "refine_factor",
    "lower_bound",
    "upper_bound",
    "bypass_vector_index",
    "fast_search",
    "prefilter")
  private val IntegerArguments = Set(
    "k",
    "limit",
    "num_results",
    "offset",
    "nprobes",
    "ef",
    "refine_factor",
    "query_parallelism",
    "candidates",
    "num_candidates",
    "candidate_count")
  private val ArgumentAliases = Seq(
    Seq("k", "limit", "num_results"),
    Seq("index", "index_name"),
    Seq(QueryArg, SearchQueryArg),
    Seq("candidates", "num_candidates", "candidate_count"))

  private def allowedArguments(functionName: String): Set[String] = functionName match {
    case "VECTOR_SEARCH" =>
      CommonArguments ++ VectorArguments ++ Set(
        "queries",
        "query_table",
        "query_vector_column",
        "query_id_column",
        "query_parallelism",
        "index",
        "index_name",
        "offset")
    case "SEARCH" =>
      CommonArguments ++ Set(QueryArg, SearchQueryArg, SearchColumnsArg, "deferral")
    case "HYBRID_SEARCH" =>
      CommonArguments ++ VectorArguments ++ Set(
        QueryArg,
        SearchQueryArg,
        SearchColumnsArg,
        "index",
        "index_name",
        "offset",
        "candidates",
        "num_candidates",
        "candidate_count",
        "rrf_k")
  }

  private def parseArgs(
      functionName: String,
      args: Seq[Expression],
      positionalNames: Seq[String]): ParsedArgs = {
    val named = scala.collection.mutable.LinkedHashMap.empty[String, Expression]
    val positional = ArrayBuffer.empty[Expression]
    val allowed = allowedArguments(functionName)

    args.foreach { expr =>
      namedArgument(expr) match {
        case Some((key, value)) =>
          val name = normalizeName(key)
          if (!allowed.contains(name)) {
            throw new IllegalArgumentException(s"$functionName has unknown argument '$name'")
          }
          if (named.contains(name)) {
            throw new IllegalArgumentException(s"$functionName has duplicate argument '$name'")
          }
          named.put(name, value)
        case None =>
          positional += expr
      }
    }

    if (named.nonEmpty && positional.nonEmpty) {
      throw new IllegalArgumentException(
        s"$functionName does not support mixing named and positional arguments")
    }
    val parsed = if (named.nonEmpty) {
      ArgumentAliases.foreach { aliases =>
        val supplied = aliases.filter(named.contains)
        if (supplied.size > 1) {
          throw new IllegalArgumentException(
            s"$functionName arguments ${supplied.mkString(", ")} are mutually exclusive aliases")
        }
      }
      ParsedArgs(named.toMap)
    } else {
      if (positional.size > positionalNames.size) {
        throw new IllegalArgumentException(s"$functionName received too many positional arguments")
      }
      ParsedArgs(positionalNames.zip(positional).map { case (name, expr) => name -> expr }.toMap)
    }
    // Validate all integer options before table resolution or query-table execution.
    IntegerArguments.foreach(name => optionalInt(parsed, name))
    optionalLong(parsed, "version")
    parsed
  }

  private def resultWindow(k: Integer, offset: Integer): Integer = {
    try {
      Integer.valueOf(Math.addExact(k.intValue(), offset.intValue()))
    } catch {
      case _: ArithmeticException =>
        throw new IllegalArgumentException("k + offset must fit in a signed 32-bit integer")
    }
  }

  private def requiredString(parsed: ParsedArgs, name: String): String =
    optionalString(parsed, name).getOrElse(throw new IllegalArgumentException(s"$name is required"))

  private def requiredFloatArray(parsed: ParsedArgs, name: String): Seq[java.lang.Float] =
    optionalFloatArray(parsed, name).getOrElse(
      throw new IllegalArgumentException(s"$name is required"))

  private def optionalString(parsed: ParsedArgs, name: String): Option[String] =
    parsed.get(name).map {
      case attr: UnresolvedAttribute => attr.name
      case expr => literalValue(expr) match {
          case value: org.apache.spark.unsafe.types.UTF8String => value.toString
          case value: String => value
          case null => null
          case other => other.toString
        }
    }

  private def optionalStringArray(parsed: ParsedArgs, name: String): Option[Seq[String]] =
    parsed.get(name).map(expr =>
      literalArray(expr).map {
        case value: org.apache.spark.unsafe.types.UTF8String => value.toString
        case value: String => value
        case other => other.toString
      })

  private def optionalFloatArray(parsed: ParsedArgs, name: String): Option[Seq[java.lang.Float]] =
    parsed.get(name).map(expr => literalArray(expr).map(toFloat))

  private def optionalInt(parsed: ParsedArgs, name: String): Option[Integer] =
    parsed.get(name).map { expression =>
      val minimum = if (name == "query_parallelism") -1 else if (name == "offset") 0 else 1
      try {
        val value = exactInteger(expression).intValueExact()
        if (value < minimum) {
          throw new IllegalArgumentException(s"$name must be at least $minimum")
        }
        Integer.valueOf(value)
      } catch {
        case NonFatal(error) =>
          throw new IllegalArgumentException(
            s"$name must be an exact integer between $minimum and ${Int.MaxValue}",
            error)
      }
    }

  private def optionalLong(parsed: ParsedArgs, name: String): Option[java.lang.Long] =
    parsed.get(name).map { expression =>
      try {
        val value = exactInteger(expression).longValueExact()
        if (value <= 0) {
          throw new IllegalArgumentException(s"$name must be positive")
        }
        java.lang.Long.valueOf(value)
      } catch {
        case NonFatal(error) =>
          throw new IllegalArgumentException(
            s"$name must be an exact integer between 1 and ${Long.MaxValue}",
            error)
      }
    }

  private def exactInteger(expression: Expression): BigInteger = {
    val number = toNumber(literalValue(expression))
    val decimal = number match {
      case value: java.lang.Float => new BigDecimal(value.doubleValue())
      case value: java.lang.Double => new BigDecimal(value.doubleValue())
      case value => new BigDecimal(value.toString)
    }
    decimal.toBigIntegerExact
  }

  private def optionalFloat(parsed: ParsedArgs, name: String): Option[java.lang.Float] =
    parsed.get(name).map(value => toFloat(literalValue(value)))

  private def optionalBoolean(parsed: ParsedArgs, name: String): Option[java.lang.Boolean] =
    parsed.get(name).map(value =>
      java.lang.Boolean.valueOf(literalValue(value).asInstanceOf[Boolean]))

  private def literalArray(expr: Expression): Seq[Any] = expr match {
    case array: CreateArray => array.children.map(literalValue)
    case literal: Literal if literal.value == null => Seq.empty
    case other =>
      literalValue(other) match {
        case values: Seq[_] => values
        case values: Array[_] => values.toSeq
        case value =>
          throw new IllegalArgumentException(s"Expected array literal, got $value")
      }
  }

  private def literalValue(expr: Expression): Any = expr match {
    case literal: Literal => literal.value
    case array: CreateArray => array.children.map(literalValue)
    case other if other.foldable => other.eval(InternalRow.empty)
    case other =>
      throw new IllegalArgumentException(s"Argument must be a foldable literal: ${other.sql}")
  }

  private def toNumber(value: Any): Number = value match {
    case number: Number => number
    case decimal: org.apache.spark.sql.types.Decimal => decimal.toJavaBigDecimal
    case other => throw new IllegalArgumentException(s"Expected numeric literal, got $other")
  }

  private def toFloat(value: Any): java.lang.Float =
    java.lang.Float.valueOf(toNumber(value).floatValue())

  private def namedArgument(expr: Expression): Option[(String, Expression)] = {
    if (expr.getClass.getName != NamedArgumentExpressionClass) {
      None
    } else {
      val key = expr.getClass.getMethod("key").invoke(expr).asInstanceOf[String]
      val value = expr.getClass.getMethod("value").invoke(expr).asInstanceOf[Expression]
      Some((key, value))
    }
  }

  private def normalizeName(name: String): String =
    name.toLowerCase(Locale.ROOT)

  private def normalizeOutputColumns(columns: Seq[String]): Seq[String] =
    if (columns.exists(_ == "*")) {
      Seq.empty
    } else {
      columns
    }

  private def requestOutputColumns(
      baseSchema: StructType,
      columns: Seq[String],
      metricName: String): Seq[String] = {
    val normalizedColumns = normalizeOutputColumns(columns)
    if (normalizedColumns.isEmpty) {
      normalizedColumns
    } else {
      val resolvedColumns = normalizedColumns.map { column =>
        if (column.equalsIgnoreCase(metricName)) {
          metricName
        } else if (column.equalsIgnoreCase(RowIdColumn)) {
          RowIdColumn
        } else {
          findField(baseSchema, column).name
        }
      }
      if (resolvedColumns.exists(_.equalsIgnoreCase(metricName))) {
        resolvedColumns
      } else {
        resolvedColumns :+ metricName
      }
    }
  }

  private def hybridSideOutputColumns(
      baseSchema: StructType,
      columns: Seq[String],
      metricName: String): Seq[String] = {
    val normalizedColumns = normalizeOutputColumns(columns)
    if (normalizedColumns.isEmpty) {
      normalizedColumns
    } else {
      val resolvedColumns = normalizedColumns.flatMap { column =>
        if (isHybridMetricColumn(column) || column.equalsIgnoreCase(RowIdColumn)) {
          None
        } else {
          Some(findField(baseSchema, column).name)
        }
      }
      if (resolvedColumns.exists(_.equalsIgnoreCase(metricName))) {
        resolvedColumns
      } else {
        resolvedColumns :+ metricName
      }
    }
  }

  private def namespaceOutputColumns(columns: Seq[String]): Seq[String] =
    normalizeOutputColumns(columns).filterNot(_.equalsIgnoreCase(RowIdColumn))

  private def effectiveWithRowId(
      parsed: ParsedArgs,
      outputColumns: Seq[String]): Option[java.lang.Boolean] =
    if (normalizeOutputColumns(outputColumns).exists(_.equalsIgnoreCase(RowIdColumn))) {
      Some(java.lang.Boolean.TRUE)
    } else {
      optionalBoolean(parsed, "with_row_id")
    }

  private def outputSchema(
      baseSchema: StructType,
      columns: Seq[String],
      metricName: String,
      withRowId: Option[java.lang.Boolean]): StructType = {
    val normalizedColumns = normalizeOutputColumns(columns)
    val fields =
      if (normalizedColumns.isEmpty) {
        baseSchema.fields.toSeq
      } else {
        normalizedColumns.map { column =>
          if (column.equalsIgnoreCase(metricName)) {
            StructField(metricName, DataTypes.FloatType, nullable = true)
          } else if (column.equalsIgnoreCase(RowIdColumn)) {
            StructField(RowIdColumn, DataTypes.LongType, nullable = true)
          } else {
            findField(baseSchema, column)
          }
        }
      }
    val result = ArrayBuffer(fields: _*)
    if (!result.exists(_.name.equalsIgnoreCase(metricName))) {
      result += StructField(metricName, DataTypes.FloatType, nullable = true)
    }
    if (withRowId.contains(java.lang.Boolean.TRUE) &&
      !result.exists(_.name.equalsIgnoreCase(RowIdColumn))) {
      result += StructField(RowIdColumn, DataTypes.LongType, nullable = true)
    }
    new StructType(result.toArray)
  }

  private def hybridOutputSchema(
      baseSchema: StructType,
      columns: Seq[String],
      withRowId: Option[java.lang.Boolean]): StructType = {
    val normalizedColumns = normalizeOutputColumns(columns)
    val fields =
      if (normalizedColumns.isEmpty) {
        baseSchema.fields.toSeq
      } else {
        normalizedColumns.map { column =>
          if (column.equalsIgnoreCase(DistanceMetricColumn)) {
            StructField(DistanceMetricColumn, DataTypes.FloatType, nullable = true)
          } else if (column.equalsIgnoreCase(FtsScoreColumn)) {
            StructField(FtsScoreColumn, DataTypes.FloatType, nullable = true)
          } else if (column.equalsIgnoreCase(HybridScoreColumn)) {
            StructField(HybridScoreColumn, DataTypes.FloatType, nullable = false)
          } else if (column.equalsIgnoreCase(RowIdColumn)) {
            StructField(RowIdColumn, DataTypes.LongType, nullable = true)
          } else {
            findField(baseSchema, column)
          }
        }
      }
    val result = ArrayBuffer(fields: _*)
    if (!result.exists(_.name.equalsIgnoreCase(DistanceMetricColumn))) {
      result += StructField(DistanceMetricColumn, DataTypes.FloatType, nullable = true)
    }
    if (!result.exists(_.name.equalsIgnoreCase(FtsScoreColumn))) {
      result += StructField(FtsScoreColumn, DataTypes.FloatType, nullable = true)
    }
    if (!result.exists(_.name.equalsIgnoreCase(HybridScoreColumn))) {
      result += StructField(HybridScoreColumn, DataTypes.FloatType, nullable = false)
    }
    if (withRowId.contains(java.lang.Boolean.TRUE) &&
      !result.exists(_.name.equalsIgnoreCase(RowIdColumn))) {
      result += StructField(RowIdColumn, DataTypes.LongType, nullable = true)
    }
    new StructType(result.toArray)
  }

  private def isHybridMetricColumn(column: String): Boolean =
    column.equalsIgnoreCase(DistanceMetricColumn) ||
      column.equalsIgnoreCase(FtsScoreColumn) ||
      column.equalsIgnoreCase(HybridScoreColumn)

  private def findField(schema: StructType, column: String): StructField =
    schema.fields
      .find(_.name.equalsIgnoreCase(column))
      .getOrElse(throw new IllegalArgumentException(s"Unknown column '$column'"))

  private def resolveLanceTable(
      tableName: String,
      version: Option[java.lang.Long]): ResolvedLanceTable = {
    val spark = SparkSession.active
    val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(tableName).toArray
    if (parts.isEmpty) {
      throw new IllegalArgumentException("table is required")
    }
    val catalogManager = spark.sessionState.catalogManager
    val (catalog, identifier) =
      if (parts.length >= 2 && isConfiguredCatalog(spark, parts.head)) {
        val catalog = catalogManager.catalog(parts.head)
        val identParts = parts.tail
        (catalog, Identifier.of(identParts.dropRight(1), identParts.last))
      } else {
        val namespace =
          if (parts.length > 1) parts.dropRight(1) else catalogManager.currentNamespace
        (catalogManager.currentCatalog, Identifier.of(namespace, parts.last))
      }

    val tableCatalog = catalog match {
      case tableCatalog: TableCatalog => tableCatalog
      case other =>
        throw new IllegalArgumentException(s"Catalog '${other.name()}' is not a table catalog")
    }

    val table =
      version
        .map(value => tableCatalog.loadTable(identifier, value.toString))
        .getOrElse(tableCatalog.loadTable(identifier))
    table match {
      case table: LanceDataset =>
        if (table.getNamespaceImpl == null || table.readOptions().getTableId == null) {
          throw new IllegalArgumentException(
            "Lance search table functions require namespace-backed Lance tables")
        }
        ResolvedLanceTable(tableCatalog, identifier, table)
      case other =>
        throw new IllegalArgumentException(
          s"Table '$tableName' is not a Lance table: ${other.getClass.getName}")
    }
  }

  private def isConfiguredCatalog(spark: SparkSession, name: String): Boolean =
    spark.sessionState.catalogManager.isCatalogRegistered(name) ||
      spark.conf.getOption(s"spark.sql.catalog.$name").isDefined

  private case class ParsedArgs(args: Map[String, Expression]) {
    def get(name: String): Option[Expression] = args.get(normalizeName(name))
  }

  private case class ResolvedLanceTable(
      catalog: TableCatalog,
      identifier: Identifier,
      table: LanceDataset)
}
