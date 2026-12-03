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
import org.apache.spark.sql.catalyst.CatalystCompat
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Descending, Expression, Literal, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{GlobalLimit, Limit, LocalLimit, LogicalPlan, Project, Sort}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.lance.ipc.FullTextQuery
import org.lance.spark.{LanceConstant, LanceDataset, LanceSparkReadOptions, TypedOptions}
import org.lance.spark.internal.DatasetLeaseSettings
import org.lance.spark.utils.FullTextQueryUtils

import java.util.Locale

/**
 * Plans `LIMIT k` over `ORDER BY _score DESC` over a Lance full-text scan as a deferred payload
 * read: the segment-parallel search returns only `_score` and `_rowid`, the global top-k runs
 * first, and a [[LanceFetchPayload]] materializes the payload for those `k` winners by row id.
 *
 * <p>Why a rule and not a strategy: the shape to rewrite - `Limit` over `Sort` over a
 * `DataSourceV2Relation` whose read options carry the match query - is what the analyzer and the
 * FTS predicate rule produce for `lance_match`, and the payload fetch has to sit *above* the
 * ranking while the scan below stays the one the connector's own scan builder plans. A physical
 * strategy only sees the plan after Spark has pushed the top-k into the scan and decided on the
 * required columns, so it could no longer turn the scan's output into the narrow
 * `_score`/`_rowid` pair; a logical rule runs before that pushdown and can.
 *
 * <p>The rewrite reuses the whole deferred-search machinery: [[LancePinnedFtsSearchTable]] wraps
 * the dataset so the scan publishes the snapshot it planned on, [[LancePayloadDeferral.ftsPlan]]
 * decides, and [[LanceFetchPayloadPlan]] builds the node. Nothing here is specific to text except
 * the ranking column and how the scan is recognised.
 *
 * <p>Only an otherwise-deferrable plan is rewritten: one match query over one column, no pushed
 * filter (a filter on a payload column cannot be applied before the ranking, because that column
 * is not read yet), and no branch or tag. Every other shape keeps the fused plan. The rule is
 * active by default because `spark.sql.lance.search.payload.deferral.mode` defaults to `auto`;
 * setting it to `off` restores the previous fused-only behavior.
 */
class LanceMatchPayloadDeferralRule extends Rule[LogicalPlan] {

  private val logger = org.slf4j.LoggerFactory.getLogger(getClass)
  private val coverageTag = TreeNodeTag[LanceDistributedFtsScan.Coverage]("lance.fts.coverage")

  override def apply(plan: LogicalPlan): LogicalPlan = activeSession match {
    // Auto is the default, so the rule walks the plan unless the session explicitly disabled
    // deferral. Every Spark version must stay correct on both paths.
    case Some(spark) if LancePayloadDeferral.mode(spark) != "off" =>
      plan.transformDown {
        case limit: GlobalLimit => defer(limit, spark).getOrElse(limit)
      }
    case _ => plan
  }

  /** The session whose settings decide the plan, or `None` when no session is active. */
  private def activeSession: Option[SparkSession] =
    try {
      Some(SparkSession.active)
    } catch {
      case _: RuntimeException => None
    }

  /** The deferred shape of one `Limit`, or `None` when this node is not a candidate. */
  private def defer(limit: GlobalLimit, spark: SparkSession): Option[LogicalPlan] = {
    val (k, sort) = winnersOf(limit) match {
      case Some(shape) => shape
      case None => return None
    }
    val relation = relationOf(sort.child) match {
      case Some(found) => found
      case None => return None
    }
    val dataset = relation.table match {
      case lance: LanceDataset => lance
      case _ => return None
    }
    // Every condition LanceScanBuilder.isDistributedFtsCandidate() applies, as far as the logical
    // plan can tell, so a rewrite here always lands on the segment-parallel scan whose
    // per-segment payload copies this defers. What the plan cannot see cannot be present either:
    // the chain below the sort is exactly the relation, so there is no filter to push.
    if (!DistributedFtsSettings.enabled() || !deferrableQuery(relation, dataset)) {
      return None
    }
    val outputs = limit.output
    // Payload columns are matched by name in the fetch and in the restored projection, so a query
    // that exposes two columns under one name keeps the fused plan.
    if (outputs.map(_.name).distinct.size != outputs.size) {
      return None
    }
    val payload = outputs.filterNot(attribute => isRankingColumn(attribute.name))
    if (payload.isEmpty) {
      return None
    }
    val unsupported = payload.filter { attribute =>
      !isDeferrablePayload(attribute.dataType) || !isStoredColumn(dataset, attribute.name)
    }.map(_.name)

    // Check coverage before narrowing the relation. A fallback scan cannot publish the snapshot
    // the fetch needs. Pin a successful check onto the relation too: an append between this rule
    // and scan planning must not invalidate the coverage decision.
    val query = fullTextQueryOption(relation) match {
      case Some(json) =>
        FullTextQueryUtils.stringToFullTextQuery(json).asInstanceOf[FullTextQuery.MatchQuery]
      case None => return None
    }
    val coverage = relation.getTagValue(coverageTag).getOrElse {
      val checked = LanceDistributedFtsScan.coverage(
        dataset.readOptions(),
        dataset.getInitialStorageOptions,
        query.getColumn)
      relation.setTagValue(coverageTag, checked)
      if (checked.unavailableReason().isPresent && LancePayloadDeferral.mode(spark) != "force") {
        logger.warn(
          "lance_match keeps the fused payload plan: {}",
          checked.unavailableReason().get())
      }
      checked
    }
    if (coverage.unavailableReason().isPresent) {
      val reason = coverage.unavailableReason().get()
      if (LancePayloadDeferral.mode(spark) == "force") {
        throw new IllegalArgumentException(
          s"force cannot defer the lance_match payload: $reason. " +
            s"Set ${LancePayloadDeferral.ModeConf}=auto or off to keep the fused scan.")
      }
      return None
    }
    val pinnedOptions = new java.util.HashMap[String, String](relation.options.asCaseSensitiveMap())
    pinnedOptions.put(
      LanceSparkReadOptions.CONFIG_VERSION,
      coverage.readOptions().getRef.getVersionNumber.get.toString)
    val versionPin = new LanceSearchVersionPin()
    // Same table, same options, plus the place where the scan publishes its snapshot: the fetch
    // has to read the version the ranking saw, not "latest" a second time.
    val pinned = DataSourceV2Relation.create(
      new LancePinnedFtsSearchTable(dataset, versionPin),
      relation.catalog,
      relation.identifier,
      new CaseInsensitiveStringMap(pinnedOptions))
    // `_score` and `_rowid` are metadata columns: they only become attributes of a relation once
    // the analyzer adds them, and this relation is created after that point, so add them here.
    val withMetadata = pinned.withMetadataColumns()
    val score = attributeOf(withMetadata, LanceConstant.SCORE)
    val rowId = attributeOf(withMetadata, LanceConstant.ROW_ID)
    if (score.isEmpty || rowId.isEmpty) {
      return None
    }
    val fetchSchema = StructType(
      payload.map(attribute =>
        StructField(attribute.name, attribute.dataType, attribute.nullable)) ++
        Seq(
          StructField(score.get.name, score.get.dataType, score.get.nullable),
          StructField(rowId.get.name, rowId.get.dataType, rowId.get.nullable)))
    val decision = LancePayloadDeferral.ftsPlan(
      spark,
      "lance_match",
      fetchSchema,
      payload.map(_.name),
      k,
      unsupported,
      modeOverride = None)
    decision.map { settings =>
      logger.info(
        s"lance_match deferred payload: k=$k, " +
          s"columns=${payload.map(_.name).mkString("[", ", ", "]")}, " +
          s"estimatedRowWidth=${settings.estimatedRowWidth}, chunkRows=${settings.chunkRows}")
      val narrow = Project(Seq(score.get, rowId.get), withMetadata)
      // Built through the compat factory: Spark 4.x widened this constructor's signature.
      val ordered =
        CatalystCompat.sort(Seq(SortOrder(score.get, Descending)), global = true, narrow)
      val ranked = Limit(Literal(k.toInt), ordered)
      val fetched = LanceFetchPayloadPlan.attach(
        ranked,
        fetchSchema,
        payload.map(_.name),
        Seq(LanceConstant.SCORE, LanceConstant.ROW_ID),
        LanceConstant.SCORE,
        isBatch = false,
        new LanceFetchPayloadSource(
          dataset.readOptions(),
          dataset.getInitialStorageOptions,
          dataset.getNamespaceImpl,
          dataset.getNamespaceProperties,
          DatasetLeaseSettings.fromActiveSession),
        settings,
        rangeGrouping = true,
        versionPin)
      restoreOutputs(outputs, fetched)
    }
  }

  /** The `k` and the `Sort` of a `LIMIT k` over `_score DESC`, or `None` for any other limit. */
  private def winnersOf(limit: GlobalLimit): Option[(Long, Sort)] = {
    val k = limit.limitExpr match {
      case Literal(value: Int, _) => value.toLong
      case _ => return None
    }
    limit.child match {
      case local: LocalLimit if local.limitExpr == limit.limitExpr =>
        sortBelow(local.child) match {
          case Some(sort) if isScoreDesc(sort) => Some((k, sort))
          case _ => None
        }
      case _ => None
    }
  }

  /**
   * The sort a limit bounds: the node itself, or the one under the projection `ORDER BY` leaves
   * above it when the sort key is not part of the result - `SELECT id ... ORDER BY _score DESC`
   * plans as `Limit` over `Project [id]` over `Sort [_score DESC]`.
   *
   * <p>Only a projection of plain attributes is crossed: the payload is fetched by column name, so
   * a projection that computes or renames anything is a different shape and keeps the fused plan.
   */
  private def sortBelow(plan: LogicalPlan): Option[Sort] = plan match {
    case sort: Sort => Some(sort)
    case project: Project if project.projectList.forall(_.isInstanceOf[Attribute]) =>
      sortBelow(project.child)
    case _ => None
  }

  /** Whether the sort is the global `_score DESC` whose top-k the scan bounds per segment. */
  private def isScoreDesc(sort: Sort): Boolean = {
    if (!sort.global) {
      return false
    }
    sort.order match {
      case Seq(order) =>
        order.direction == Descending &&
        order.nullOrdering == order.direction.defaultNullOrdering &&
        isAttributeNamed(order.child, LanceConstant.SCORE)
      case _ => false
    }
  }

  /** The relation a projected scan reads, or `None` when any other operator sits above it. */
  private def relationOf(plan: LogicalPlan): Option[DataSourceV2Relation] = plan match {
    case project: Project => relationOf(project.child)
    case relation: DataSourceV2Relation => Some(relation)
    case _ => None
  }

  /**
   * The full-text query a relation carries, reading the typed option through its canonical key so
   * every accepted spelling ({@code fullTextQuery}, {@code full_text_query}, any case) resolves the
   * same way the scan's own {@link LanceSparkReadOptions} does.
   */
  private def fullTextQueryOption(relation: DataSourceV2Relation): Option[String] =
    Option(
      new CaseInsensitiveStringMap(TypedOptions.lookup(relation.options.asCaseSensitiveMap()))
        .get(LanceSparkReadOptions.CONFIG_FULL_TEXT_QUERY))

  /**
   * Whether this scan runs the segment-parallel full-text search, from what the plan and the read
   * options say: one simple match on one column, pushed from a WHERE clause, with no fuzziness
   * (the driver computes the corpus statistics from the query text), top-k pushdown enabled, and
   * not a branch or a tag.
   *
   * <p>The predicate marker matters: a table function such as {@code SEARCH} plans the same
   * `Limit`/`Sort` shape itself and has already decided about its payload, including a per-query
   * {@code deferral} argument that must win over the session-wide mode. Only a relation the
   * predicate rule produced is the {@code lance_match} path.
   */
  private def deferrableQuery(relation: DataSourceV2Relation, dataset: LanceDataset): Boolean = {
    if (relation.options.get(LanceSparkReadOptions.CONFIG_FTS_PREDICATE_PUSHDOWN) == null) {
      return false
    }
    val readOptions = dataset.readOptions()
    if (!readOptions.isTopNPushDown) {
      return false
    }
    val ref = readOptions.getRef
    if (ref != null && ref.isBranchOrTag) {
      return false
    }
    fullTextQueryOption(relation)
      .flatMap(json => Option(FullTextQueryUtils.stringToFullTextQuery(json))) match {
      case Some(matchQuery: FullTextQuery.MatchQuery) =>
        val column = matchQuery.getColumn
        val fuzziness = matchQuery.getFuzziness
        column != null && !column.isEmpty && (!fuzziness.isPresent || fuzziness.get.intValue() <= 0)
      case _ => false
    }
  }

  /**
   * Re-points the fetch's output at the attributes the original plan exposed. A rule has to keep
   * the output its parent already resolved: the parent holds `AttributeReference`s by expression
   * id, while the pinned relation this rewrite reads from has fresh ids.
   */
  private def restoreOutputs(outputs: Seq[Attribute], plan: LogicalPlan): LogicalPlan = {
    val restoration = outputs.map { attribute =>
      val produced = LanceFetchPayloadPlan.columnOf(plan, attribute.name)
      if (produced.exprId == attribute.exprId) {
        produced
      } else {
        Alias(produced, attribute.name)(
          attribute.exprId,
          attribute.qualifier,
          Some(attribute.metadata))
      }
    }
    Project(restoration, plan)
  }

  private def attributeOf(plan: LogicalPlan, name: String): Option[Attribute] =
    plan.output.find(attribute => attribute.name.equalsIgnoreCase(name))

  private def isAttributeNamed(expression: Expression, name: String): Boolean = expression match {
    case attribute: Attribute => attribute.name.equalsIgnoreCase(name)
    case _ => false
  }

  /** Whether a result column is ranking state rather than payload. */
  private def isRankingColumn(name: String): Boolean =
    name.equalsIgnoreCase(LanceConstant.SCORE) || name.equalsIgnoreCase(LanceConstant.ROW_ID)

  /** Whether a payload column can be fetched by row id without changing its Arrow layout. */
  private def isDeferrablePayload(dataType: DataType): Boolean = dataType match {
    case _: StructType | _: MapType => false
    case ArrayType(element, _) =>
      !element.isInstanceOf[StructType] && !element.isInstanceOf[MapType]
    case _ => true
  }

  /** Whether the dataset stores the column, as opposed to a connector-computed metadata column. */
  private def isStoredColumn(dataset: LanceDataset, name: String): Boolean = {
    val normalized = name.toLowerCase(Locale.ROOT)
    dataset.schema().fields.exists(field => field.name.toLowerCase(Locale.ROOT) == normalized)
  }
}
