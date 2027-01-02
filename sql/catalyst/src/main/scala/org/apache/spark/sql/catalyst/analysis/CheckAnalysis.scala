/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.catalyst.analysis

import scala.collection.mutable

import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.ExtendedAnalysisException
import org.apache.spark.sql.catalyst.analysis.ResolveWithCTE.checkIfSelfReferenceIsPlacedCorrectly
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, CollectWithOrdering, FileTypeDeduplicatingAggregates, Measure}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.streaming.WriteToStream
import org.apache.spark.sql.catalyst.trees.TreeNode
import org.apache.spark.sql.catalyst.trees.TreePattern.{GENERATOR, LATERAL_COLUMN_ALIAS_REFERENCE, PLAN_EXPRESSION, PYTHON_UDF, UNRESOLVED_WINDOW_EXPRESSION}
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, MetadataColumnHelper, StoredExpressionText, StringUtils, TypeUtils}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, LookupCatalog, SupportsWrite, TableCapability}
import org.apache.spark.sql.connector.catalog.constraints.Check
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryErrorsBase}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.metricview.logical.MetricViewPlaceholder
import org.apache.spark.sql.types._
import org.apache.spark.util.ArrayImplicits._

/**
 * Throws user facing errors when passed invalid queries that fail to analyze.
 */
trait CheckAnalysis extends LookupCatalog with QueryErrorsBase with PlanToString {

  protected def isView(nameParts: Seq[String]): Boolean

  protected def conf: org.apache.spark.sql.internal.SQLConf


  /**
   * Override to provide additional checks for correct analysis.
   * These rules will be evaluated after our built-in check rules.
   */
  val extendedCheckRules: Seq[LogicalPlan => Unit] = Nil

  // Error that is not supposed to throw immediately on triggering, e.g. certain internal errors.
  // The error will be thrown at the end of the whole check analysis process, if no other error
  // occurs.
  val preemptedError = new PreemptedError()

  /**
   * Fails the analysis at the point where a specific tree node was parsed using a provided
   * error class and message parameters.
   */
  def failAnalysis(errorClass: String, messageParameters: Map[String, String]): Nothing = {
    throw new AnalysisException(
      errorClass = errorClass,
      messageParameters = messageParameters)
  }

  /** Search path for a DDL target in a not-found error. */
  private def ddlSearchPathForError(catalogPath: Seq[String]): Seq[String] =
    NotFoundErrorSearchPath.ddl(catalogPath, errors = this)

  /** Configured SQL resolution scopes for a not-found error. */
  private def fullSearchPathForError(catalogPath: Seq[String]): Seq[String] =
    NotFoundErrorSearchPath.full(
      catalogManager = catalogManager,
      catalogPath = catalogPath,
      errors = this)

  /**
   * Catalog + namespace path for error messages. When resolving inside a view body,
   * uses the view's defining catalog/namespace from AnalysisContext so the error
   * reflects where the view was trying to resolve.
   */
  protected final def catalogPathForError: Seq[String] = {
    val ctx = AnalysisContext.get.catalogAndNamespace
    if (ctx.nonEmpty) ctx
    else (currentCatalog.name +: catalogManager.currentNamespace).toSeq
  }

  /** Search path for an unresolved query relation. */
  private def searchPathForUnresolvedRelation(multipartIdentifier: Seq[String]): Seq[String] =
    NotFoundErrorSearchPath.forUnresolvedRelation(
      catalogManager = catalogManager,
      multipartIdentifier = multipartIdentifier,
      catalogPath = catalogPathForError,
      errors = this)

  /**
   * Returns the first UnresolvedTableOrView in the plan tree, if any.
   * Used to report table-not-found for DESCRIBE TABLE with full search path when the
   * relation is wrapped in SubqueryAlias (e.g. by Hive analyzer).
   */
  private def firstUnresolvedTableOrView(plan: LogicalPlan): Option[UnresolvedTableOrView] = {
    plan match {
      case u: UnresolvedTableOrView => Some(u)
      case s: SubqueryAlias if !s.child.resolved => firstUnresolvedTableOrView(s.child)
      case _ => None
    }
  }

  protected def hasMapType(dt: DataType): Boolean = {
    dt.existsRecursively(_.isInstanceOf[MapType])
  }

  protected def hasVariantType(dt: DataType): Boolean = {
    dt.existsRecursively(_.isInstanceOf[VariantType])
  }

  protected def hasFileType(dt: DataType): Boolean = {
    dt.existsRecursively(_.isInstanceOf[FileType])
  }

  protected def mapColumnInSetOperation(plan: LogicalPlan): Option[Attribute] = plan match {
    case _: Intersect | _: Except | _: Distinct =>
      plan.output.find(a => hasMapType(a.dataType))
    case d: Deduplicate =>
      d.keys.find(a => hasMapType(a.dataType))
    case _ => None
  }

  protected def variantColumnInSetOperation(plan: LogicalPlan): Option[Attribute] = plan match {
    case _: Intersect | _: Except | _: Distinct =>
      plan.output.find(a => hasVariantType(a.dataType))
    case d: Deduplicate =>
      d.keys.find(a => hasVariantType(a.dataType))
    case _ => None
  }

  protected def fileColumnInSetOperation(plan: LogicalPlan): Option[Attribute] = plan match {
    case _: Intersect | _: Except | _: Distinct =>
      plan.output.find(a => hasFileType(a.dataType))
    case d: Deduplicate =>
      d.keys.find(a => hasFileType(a.dataType))
    case d: DeduplicateWithinWatermark =>
      d.keys.find(a => hasFileType(a.dataType))
    case _ => None
  }

  protected def variantExprInPartitionExpression(plan: LogicalPlan): Option[Expression] =
    plan match {
      case r: RepartitionByExpression =>
        r.partitionExpressions.find(e => hasVariantType(e.dataType))
      case _ => None
    }

  // The FILE grouping key of a stateful processor (transformWithState in Scala, Java and
  // Python, transformWithStateInPandas, applyInPandasWithState, and mapGroupsWithState and
  // flatMapGroupsWithState in Scala and Java), if any.
  protected def fileTransformWithStateKey(plan: LogicalPlan): Option[Attribute] = plan match {
    case t: TransformWithState =>
      t.groupingAttributes.find(a => hasFileType(a.dataType))
    case t: TransformWithStateInPySpark =>
      t.child.output.take(t.groupingAttributesLen).find(a => hasFileType(a.dataType))
    case f: FlatMapGroupsInPandasWithState =>
      f.groupingAttributes.find(a => hasFileType(a.dataType))
    case f: FlatMapGroupsWithState =>
      f.groupingAttributes.find(a => hasFileType(a.dataType))
    case _ => None
  }

  // Covers both REPARTITION / DISTRIBUTE BY and the REBALANCE hint.
  protected def fileExprInPartitionExpression(plan: LogicalPlan): Option[Expression] =
    plan match {
      case r: HasPartitionExpressions =>
        r.partitionExpressions.find(e => hasFileType(e.dataType))
      case _ => None
    }

  private def checkLimitLikeClause(name: String, limitExpr: Expression): Unit = {
    limitExpr match {
      case e if !e.foldable => limitExpr.failAnalysis(
        errorClass = "INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE",
        messageParameters = Map(
          "name" -> name,
          "expr" -> toSQLExpr(limitExpr)))
      case e if e.dataType != IntegerType => limitExpr.failAnalysis(
        errorClass = "INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE",
        messageParameters = Map(
          "name" -> name,
          "expr" -> toSQLExpr(limitExpr),
          "dataType" -> toSQLType(e.dataType)))
      case e =>
        e.eval() match {
          case null => limitExpr.failAnalysis(
            errorClass = "INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL",
            messageParameters = Map(
              "name" -> name,
              "expr" -> toSQLExpr(limitExpr)))
          case v: Int if v < 0 => limitExpr.failAnalysis(
            errorClass = "INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE",
            messageParameters = Map(
              "name" -> name,
              "expr" -> toSQLExpr(limitExpr),
              "v" -> toSQLValue(v, IntegerType)))
          case _ => // OK
        }
    }
  }

  /** Check and throw exception when a given resolved plan contains LateralColumnAliasReference. */
  private def checkNotContainingLCA(exprs: Seq[Expression], plan: LogicalPlan): Unit = {
    exprs.foreach(_.transformDownWithPruning(_.containsPattern(LATERAL_COLUMN_ALIAS_REFERENCE)) {
      case lcaRef: LateralColumnAliasReference =>
        // this should be a low priority internal error to be preempted
        preemptedError.set(
          SparkException.internalError(
            "Resolved plan should not contain any " +
            s"LateralColumnAliasReference.\nDebugging information: plan:\n$plan",
            context = lcaRef.origin.getQueryContext,
            summary = lcaRef.origin.context.summary)
        )
        lcaRef
    })
  }

  private def isMapWithStringKey(e: Expression): Boolean = if (e.resolved) {
    e.dataType match {
      case m: MapType => m.keyType.isInstanceOf[StringType]
      case _ => false
    }
  } else {
    false
  }

  /**
   * The PARTITION BY, ORDER BY and FILL columns of a GAP FILL clause that are not resolved. Names
   * in the values, such as BIN WIDTH or a CONSTANT, are left out, because they can also name a
   * function such as `current_date` or a session variable, which are not input columns.
   */
  private def unresolvedClauseColumns(g: UnresolvedGapFill): Seq[UnresolvedAttribute] =
    (g.partitionColumns ++ (g.timeColumn +: g.fillColumns.map(_.column))).collect {
      case a: UnresolvedAttribute => a
    }

  private def failUnresolvedAttribute(
      operator: LogicalPlan,
      a: Attribute,
      errorClass: String): Nothing = {
    // An unresolved attribute tagged with `PLAN_ID_TAG` is a Spark Connect DataFrame column
    // reference (`df.col_name` or `df["col_name"]`). If it ends up unresolved, it means the
    // referenced column is not reachable from the current operator — typically because the
    // user referenced a column from the wrong DataFrame. Raise the dedicated error so the
    // message points at the wrong DataFrame reference instead of the generic unresolved column.
    if (a.containsTag(LogicalPlan.PLAN_ID_TAG)) {
      throw QueryCompilationErrors.cannotResolveDataFrameColumn(a)
    }
    val missingCol = a.sql
    val candidates = operator.inputSet.toSeq
      .map(attr => attr.qualifier :+ attr.name)
    val orderedCandidates =
      StringUtils.orderSuggestedIdentifiersBySimilarity(missingCol, candidates)
    throw QueryCompilationErrors.unresolvedAttributeError(
      errorClass, missingCol, orderedCandidates, a.origin)
  }

  /**
   * Checks whether the operator allows non-deterministic expressions.
   */
  private def operatorAllowsNonDeterministicExpressions(plan: LogicalPlan): Boolean = {
    plan match {
      case p: SupportsNonDeterministicExpression =>
        p.allowNonDeterministicExpression
      case _ => false
    }
  }

  /**
   * Checks whether the target of a DELETE is a table or a temporary view that stores its analyzed
   * plan and reads a table as is. The legacy config also accepts other views that only select
   * columns of a table. Read options that limit the rows are not checked, except time travel.
   */
  private def isDeleteTarget(plan: LogicalPlan): Boolean = plan match {
    case s: SubqueryAlias => isDeleteTarget(s.child)
    case v: View if v.isTempViewStoringAnalyzedPlan => isDeleteTarget(v.child)
    case _: View | _: Project | _: ResolvedHint | _: ExternalLookupHint | _: PipeOperator |
        _: WithCTE if conf.getConf(SQLConf.LEGACY_ALLOW_DELETE_FROM_VIEW) =>
      isDeleteTarget(plan.children.last)
    case r: DataSourceV2Relation if r.timeTravelSpec.isDefined ||
        CatalogV2Util.containsTimeTravelOptions(r.options) => false
    case other => other.isInstanceOf[LeafNode]
  }

  private def checkForUnspecifiedWindow(expressions: Seq[Expression]): Unit = {
    expressions.foreach(_.transformDownWithPruning(
      _.containsPattern(UNRESOLVED_WINDOW_EXPRESSION)) {
      case UnresolvedWindowExpression(_, windowSpec) =>
        throw QueryCompilationErrors.windowSpecificationNotDefinedError(windowSpec.name)
      }
    )
  }

  private object UnsupportedPythonUDFInLambda {
    def unapply(expression: Expression): Option[(HigherOrderFunction, PythonUDF)] = {
      expression match {
        case hof: HigherOrderFunction if hof.resolved &&
            hof.functions.exists(_.exists(_.isInstanceOf[PythonUDF])) &&
            !PythonUDF.hasFreeLambdaVariable(hof) =>
          val unsupported = if (!conf.pythonUDFInHigherOrderFunctionEnabled ||
              !PythonUDF.canRewritePythonUDFInLambda(hof)) {
            val udfs = hof.functions.flatMap(_.collect { case u: PythonUDF => u })
            Some(udfs.find(!PythonUDF.isElementwiseRewritableUDF(_)).getOrElse(udfs.head))
          } else if (conf.legacyPandasConversionUDF) {
            PythonUDF.arrowUDFWithUuidInput(hof.functions)
          } else {
            None
          }
          unsupported.map(hof -> _)
        case _ => None
      }
    }
  }

  private object ResolvedHigherOrderFunctionWithExternalUDF {
    def unapply(expression: Expression): Option[(HigherOrderFunction, Expression)] = {
      expression match {
        case hof: HigherOrderFunction if hof.resolved =>
          hof.functions.iterator.flatMap(_.collectFirst {
            case udf: ExternalUserDefinedFunction => udf
          }).take(1).toSeq.headOption.map(udf => (hof, udf))
        case _ => None
      }
    }
  }

  private def containsUnsupportedLCA(e: Expression, operator: LogicalPlan): Boolean = {
    e.containsPattern(LATERAL_COLUMN_ALIAS_REFERENCE) && operator.expressions.exists {
      case a: Alias
        if e.collect { case l: LateralColumnAliasReference => l.nameParts.head }.contains(a.name) =>
        a.exists(_.isInstanceOf[Generator])
      case _ => false
    }
  }

  /**
   * Checks for errors in a `SELECT` clause, such as a trailing comma or an empty select list.
   *
   * @param plan The logical plan of the query.
   * @param starRemoved Whether a '*' (wildcard) was removed from the select list.
   * @throws AnalysisException if the select list is empty or ends with a trailing comma.
   */
  protected def checkTrailingCommaInSelect(
      plan: LogicalPlan,
      starRemoved: Boolean = false): Unit = {
    val exprList = plan match {
      case proj: Project if proj.projectList.nonEmpty =>
        proj.projectList
      case agg: Aggregate if agg.aggregateExpressions.nonEmpty =>
        agg.aggregateExpressions
      case _ =>
        Seq.empty
    }

    exprList.lastOption match {
      case Some(Alias(UnresolvedAttribute(Seq(name)), _)) =>
        if (name.equalsIgnoreCase("FROM") && plan.exists(_.isInstanceOf[OneRowRelation])) {
          if (exprList.size > 1  || starRemoved) {
            throw QueryCompilationErrors.trailingCommaInSelectError(exprList.last.origin)
          }
        }
      case _ =>
    }
  }

  def checkAnalysis(plan: LogicalPlan): Unit = {
    // We should inline all CTE relations to restore the original plan shape, as the analysis check
    // may need to match certain plan shapes. For dangling CTE relations, they will still be kept
    // in the original `WithCTE` node, as we need to perform analysis check for them as well.
    val inlineCTE = InlineCTE(alwaysInline = true, keepDanglingRelations = true, isAnalysis = true)
    val inlinedPlan: LogicalPlan = try {
      inlineCTE(plan)
    } catch {
      case e: AnalysisException =>
        throw new ExtendedAnalysisException(e, plan)
    }
    preemptedError.clear()
    try {
      if (SQLConf.get.restrictedModeEnabled) {
        checkRestrictedMode(inlinedPlan)
      }
      checkAnalysis0(inlinedPlan)
      preemptedError.getErrorOpt().foreach(throw _) // throw preempted error if any
    } catch {
      case e: AnalysisException =>
        throw new ExtendedAnalysisException(e, inlinedPlan)
    } finally {
      preemptedError.clear()
    }
    // Check MATERIALIZED CTE relations on the original plan, as `inlinedPlan` has them inlined.
    // This runs after `checkAnalysis0`, so that resolution errors are reported first.
    MaterializedCTECheck(plan)
    // So are the lookup sides of external lookup joins that read MATERIALIZED CTEs.
    CheckExternalLookupJoin.checkKeptCTEs(plan)
    plan.setAnalyzed()
  }

  /**
   * Rejects SQL features that load or execute externally provided code or scripts when the
   * restricted execution mode is enabled. Unlike `checkAnalysis0`, which skips already-analyzed
   * sub-plans (`case p if p.analyzed`), this walks the whole plan -- including analyzed sub-plans
   * reused from a temporary view or a cached Dataset, and the bodies of analysis-only commands
   * (CTAS, `CACHE TABLE ... AS SELECT`, `CREATE`/`ALTER VIEW`) which move into `innerChildren`
   * once analyzed -- and descends into subquery plans, so these features cannot slip through.
   */
  private def checkRestrictedMode(plan: LogicalPlan): Unit = {
    def checkExpression(expr: Expression): Unit = expr.foreach {
      // A try_reflect call stays a RuntimeReplaceable wrapper until optimization, so match it
      // before its CallMethodViaReflection replacement to report the right function name.
      case t: TryReflect =>
        throw QueryCompilationErrors.restrictedModeFeatureError(
          s"The ${toSQLId(t.prettyName)} function")
      case c: CallMethodViaReflection =>
        throw QueryCompilationErrors.restrictedModeFeatureError(
          s"The ${toSQLId(c.prettyName)} function")
      case s: SubqueryExpression =>
        checkPlan(s.plan)
      case _ =>
    }
    def checkPlan(p: LogicalPlan): Unit = p.foreach {
      case _: ScriptTransformation =>
        throw QueryCompilationErrors.restrictedModeFeatureError(
          "The TRANSFORM ... USING clause")
      case node =>
        node.expressions.foreach(checkExpression)
        // `checkExpression` already descends into the node's subquery plans (via
        // `SubqueryExpression`), which are also part of `innerChildren`. Recurse only into the
        // inner plans that are not those subqueries -- the analyzed body of an analysis-only
        // command (CTAS, `CACHE TABLE ... AS SELECT`, `CREATE`/`ALTER VIEW`) that moves from
        // `children` into `innerChildren` once analyzed, which `foreach` (following `children`)
        // would not otherwise reach. This keeps each subquery traversed exactly once, so
        // validation stays linear instead of doubling at every nesting level.
        val subqueryPlans = node.subqueries
        node.innerChildren.foreach {
          case inner: LogicalPlan if !subqueryPlans.exists(_ eq inner) => checkPlan(inner)
          case _ =>
        }
    }
    checkPlan(plan)
  }

  def checkAnalysis0(plan: LogicalPlan): Unit = {
    // The target table is not a child plan of the insert command. We should report errors for table
    // not found first, instead of errors in the input query of the insert command, by doing a
    // top-down traversal.
    plan.foreach {
      case InsertIntoStatement(u: UnresolvedRelation, _, _, _, _, _, _, _, _) =>
        u.tableNotFound(
          u.multipartIdentifier,
          searchPathForUnresolvedRelation(u.multipartIdentifier))

      // TODO (SPARK-27484): handle streaming write commands when we have them.
      case write: V2WriteCommand if write.table.isInstanceOf[UnresolvedRelation] =>
        val ur = write.table.asInstanceOf[UnresolvedRelation]
        write.table.tableNotFound(
          ur.multipartIdentifier,
          searchPathForUnresolvedRelation(ur.multipartIdentifier))

      // We should check for trailing comma errors first, since we would get less obvious
      // unresolved column errors if we do it bottom up
      case proj: Project =>
        checkTrailingCommaInSelect(proj)
      case agg: Aggregate =>
        checkTrailingCommaInSelect(agg)
      case unionLoop: UnionLoop =>
        // Recursive CTEs have already substituted Union to UnionLoop at this stage.
        // Here we perform additional checks for them.
        checkIfSelfReferenceIsPlacedCorrectly(unionLoop, unionLoop.id)

      // The child `Filter` holds the same condition. Check it first so that an error of the
      // subquery in the `Filter` does not hide that the constraint cannot have a subquery. A
      // missing table is still reported first, by the bottom-up traversal.
      case AddCheckConstraint(Filter(_, relation), check, _) if relation.resolved =>
        check.failIfContainsSubquery()

      case _ =>
    }

    // We transform up and order the rules so as to catch the first possible failure instead
    // of the result of cascading resolution failures.
    plan.foreachUp {
      // A runnable CALL must be the root of its plan: its columns are known only after it runs,
      // so an operator above it would be resolved against no columns. A staged CALL, as under
      // EXPLAIN, does not run and may be nested. `checkSubqueryExpression` rejects a runnable
      // CALL that is the plan of a subquery expression. With the legacy config
      // `spark.sql.legacy.runCallDuringAnalysis`, the analysis runs a CALL and replaces it with
      // its result.
      case c: Call if (c ne plan) && c.execute && !runsCallDuringAnalysis =>
        throw QueryCompilationErrors.nestedCallError(c.origin)

      case p if p.analyzed => // Skip already analyzed sub-plans

      case leaf: LeafNode
          if !SQLConf.get.charVarcharFirstClassTypes &&
            leaf.output.exists(attr => CharVarcharUtils.hasCharVarchar(attr.dataType)) =>
        throw SparkException.internalError(
          s"Logical plan should not have output of char/varchar type when " +
            s"${SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key} and " +
            s"${SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key} are both false: " + leaf)

      case u: UnresolvedNamespace =>
        u.schemaNotFound(u.multipartIdentifier)

      case u: UnresolvedTable =>
        // DDL: use TABLE_OR_VIEW_NOT_FOUND with search path filtered to system.session + catalog.
        u.tableNotFound(
          u.multipartIdentifier,
          ddlSearchPathForError(catalogPathForError))

      case u: UnresolvedView =>
        u.tableNotFound(
          u.multipartIdentifier,
          ddlSearchPathForError(catalogPathForError))

      case d: DescribeRelation if !d.relation.resolved =>
        // DESCRIBE TABLE / DESC TABLE: same search path as SELECT
        // (searchPathForUnresolvedRelation). Relation may be wrapped in SubqueryAlias (e.g. Hive).
        firstUnresolvedTableOrView(d.relation).foreach { u =>
          u.tableNotFound(
            u.multipartIdentifier,
            searchPathForUnresolvedRelation(u.multipartIdentifier))
        }

      case u: UnresolvedTableOrView =>
        val searchPath = NotFoundErrorSearchPath.forUnresolvedTableOrView(
          catalogManager = catalogManager,
          unresolvedTableOrView = u,
          catalogPath = catalogPathForError,
          errors = this)
        u.tableNotFound(u.multipartIdentifier, searchPath)

      case u: UnresolvedRelation =>
        u.tableNotFound(
          u.multipartIdentifier,
          searchPathForUnresolvedRelation(u.multipartIdentifier))

      case u: UnresolvedFunctionName =>
        val searchPath = fullSearchPathForError(catalogPathForError)
        throw QueryCompilationErrors.unresolvedRoutineError(
          u.multipartIdentifier,
          searchPath,
          u.origin)

      case u: UnresolvedHint =>
        throw SparkException.internalError(
          msg = s"Hint not found: ${toSQLId(u.name)}",
          context = u.origin.getQueryContext,
          summary = u.origin.context.summary)

      case r: V2Reference =>
        throw SparkException.internalError(
          s"V2Reference should be resolved during analysis: ${r.name}")

      // ResolveGapFill runs only in the Resolution batch. With the gate on, an input that
      // resolves in a later batch leaves the node here with unresolved PARTITION BY, ORDER BY or
      // FILL columns that the input has, and GAP FILL is not supported. Such a column that the
      // input does not have is then reported as unresolved. Over an input that resolved in time,
      // every clause error goes on to the checks below. Each of their two passes reports the first
      // error it finds in the field order of UnresolvedGapFill: PARTITION BY, ORDER BY,
      // BIN WIDTH, ALIGN TO, the range bounds, FILL, then MAX GAP, whatever order the query
      // writes ALIGN TO, RANGE, FILL and MAX GAP in. So an error of the first pass, such as
      // UNRESOLVED_MAP_KEY, comes before an error of the second, such as UNRESOLVED_COLUMN, even
      // when the second is in an earlier clause.
      case g: UnresolvedGapFill if g.childrenResolved && unresolvedClauseColumns(g).exists(
          a => g.child.resolve(a.nameParts, g.conf.resolver).isDefined) =>
        unresolvedClauseColumns(g).find { a =>
          g.child.resolve(a.nameParts, g.conf.resolver).isEmpty
        } match {
          case Some(column) => failUnresolvedAttribute(g, column, "UNRESOLVED_COLUMN")
          case None => throw QueryCompilationErrors.gapFillNotSupportedError()
        }

      case u: UnresolvedInlineTable
          if !SQLConf.get.getConf(SQLConf.INLINE_TABLE_NON_FOLDABLE_EXPRESSIONS_ENABLED) &&
            unresolvedInlineTableContainsScalarSubquery(u) =>
        throw QueryCompilationErrors.inlineTableContainsScalarSubquery(u)

      case command: V2PartitionCommand =>
        PartitionSpecResolution.validate(command, this)

      case o: OverwriteByExpression if o.deleteExpr.exists(_.isInstanceOf[SubqueryExpression]) =>
        o.deleteExpr.failAnalysis (
          errorClass = "UNSUPPORTED_FEATURE.OVERWRITE_BY_SUBQUERY",
          messageParameters = Map.empty)

      case i: InsertIntoSuppliedRelation
          if i.replaceWhere.exists(_.exists(_.isInstanceOf[SubqueryExpression])) =>
        i.replaceWhere.get.failAnalysis(
          errorClass = "UNSUPPORTED_FEATURE.OVERWRITE_BY_SUBQUERY",
          messageParameters = Map.empty)

      case i: InsertIntoSuppliedRelation
          if i.replaceWhere.exists(c => c.resolved && c.dataType != BooleanType) =>
        val condition = i.replaceWhere.get
        condition.failAnalysis(
          errorClass = "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN",
          messageParameters = Map(
            "sqlExpr" -> toSQLExpr(condition),
            "filter" -> toSQLExpr(condition),
            "type" -> toSQLType(condition.dataType)))

      case p: PlanWithUnresolvedIdentifier if !p.identifierExpr.resolved =>
        p.identifierExpr.failAnalysis(
          errorClass = "NOT_A_CONSTANT_STRING.NOT_CONSTANT",
          messageParameters = Map("name" -> "IDENTIFIER", "expr" -> p.identifierExpr.sql)
        )

      // Invariant check: the temporary UnresolvedInsert is lowered to InsertIntoStatement once
      // its target identifier is evaluated, so it must never survive analysis.
      case insert: UnresolvedInsert =>
        throw SparkException.internalError(
          s"UnresolvedInsert target was not lowered during analysis: ${insert.table.nodeName}")

      case c: CacheTableAsSelect if c.tempViewName.resolved =>
        // The parser builds `tempViewName` as either a `Literal[StringType]` (for direct
        // identifiers and `IDENTIFIER('literal')`) or an `ExpressionWithUnresolvedIdentifier`
        // that resolves to such a Literal. Validate the post-analysis shape so any future
        // construction path that violates the invariant fails loudly here, not deep inside
        // execution via `tempViewNameString`. The `resolved` guard ensures that when the
        // IDENTIFIER expression itself failed to resolve (e.g. `IDENTIFIER(<unresolved-col>)`),
        // we fall through to the catch-all `LogicalPlan` case so the user sees the proper
        // `UNRESOLVED_COLUMN` error rather than an internal error.
        c.tempViewName match {
          case Literal(value, _: StringType) if value != null => // OK
          case other =>
            throw SparkException.internalError(
              "CacheTableAsSelect.tempViewName must be a non-null string literal after " +
                s"analysis, but got: ${other.sql}")
        }

      case operator: LogicalPlan =>
        operator transformExpressionsDown {
          case hof: HigherOrderFunction if hof.arguments.exists {
            case LambdaFunction(_, _, _) => true
            case _ => false
          } =>
            throw new AnalysisException(
              errorClass =
                "INVALID_LAMBDA_FUNCTION_CALL.PARAMETER_DOES_NOT_ACCEPT_LAMBDA_FUNCTION",
              messageParameters = Map.empty,
              origin = hof.origin
            )
          // Check argument data types of higher-order functions downwards first.
          // If the arguments of the higher-order functions are resolved but the type check fails,
          // the argument functions will not get resolved, but we should report the argument type
          // check failure instead of claiming the argument functions are unresolved.
          case hof: HigherOrderFunction
              if hof.argumentsResolved && hof.checkArgumentDataTypes().isFailure =>
            hof.checkArgumentDataTypes() match {
              case checkRes: TypeCheckResult.DataTypeMismatch =>
                hof.dataTypeMismatch(hof, checkRes)
              case checkRes: TypeCheckResult.InvalidFormat =>
                hof.invalidFormat(checkRes)
            }

          // A Python UDF cannot be evaluated inside a lambda, because it needs a separate
          // physical operator that cannot see the lambda's variables. For some shapes
          // `ExtractPythonUDFFromLambda` rewrites the plan in the optimizer so the UDF is
          // applied to the whole array outside the lambda instead; those are allowed through
          // here. Everything else must still fail, or nothing downstream can evaluate it.
          //
          // Judge only at a *nest root* - a HOF that iterates real columns, not a free lambda
          // variable. `canRewritePythonUDFInLambda` validates the whole nest below the root
          // (a UDF in a nested lambda is lifted out one level at a time), and a root's
          // `functions.exists` sees UDFs at every depth, so firing on inner HOFs too would
          // double-report and reject nests the rule actually handles.
          //
          // When spark.sql.legacy.execution.pythonUDF.pandas.conversion.enabled is on, analysis
          // also rejects Arrow-optimized UDFs with UUID arguments even though the rule can lift
          // them. The legacy pandas conversion can turn UUIDs into bytes. ArrowEvalPythonExec
          // checks the setting again in the configuration it sends to the Python worker.
          case UnsupportedPythonUDFInLambda(hof, udf) =>
            throw QueryCompilationErrors.pythonUDFInLambdaError(udf, hof.origin)

          case ResolvedHigherOrderFunctionWithExternalUDF(hof, udf) =>
            hof.failAnalysis(
              errorClass = "UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_EXTERNAL_UDF",
              messageParameters = Map("funcName" -> toSQLExpr(udf)))

          // If an attribute can't be resolved as a map key of string type, either the key should be
          // surrounded with single quotes, or there is a typo in the attribute name.
          case GetMapValue(map, key: Attribute) if isMapWithStringKey(map) && !key.resolved =>
            failUnresolvedAttribute(operator, key, "UNRESOLVED_MAP_KEY")

          case e: Expression if containsUnsupportedLCA(e, operator) =>
            val lcaRefNames =
              e.collect { case lcaRef: LateralColumnAliasReference => lcaRef.name }.distinct
            failAnalysis(
              errorClass = "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GENERATOR",
              messageParameters =
                Map("lca" -> toSQLId(lcaRefNames), "generatorExpr" -> toSQLExpr(e)))
        }

        // Fail if we still have an unresolved all in group by. This needs to run before the
        // general unresolved check below to throw a more tailored error message.
        new ResolveReferencesInAggregate(catalogManager).checkUnresolvedGroupByAll(operator)

        // Early checks for column definitions, to produce better error messages
        ColumnDefinition.checkColumnDefinitions(operator)

        var stagedError: Option[() => Unit] = None
        getAllExpressions(operator).foreach(_.foreachUp {
          case a: Attribute if !a.resolved =>
            failUnresolvedAttribute(operator, a, "UNRESOLVED_COLUMN")

          case s: Star =>
            withPosition(s) {
              throw QueryCompilationErrors.invalidStarUsageError(operator.nodeName, Seq(s))
            }

          // Should be before `e.checkInputDataTypes()` to produce the correct error for unknown
          // window expressions nested inside other expressions
          case UnresolvedWindowExpression(_, WindowSpecReference(windowName)) =>
            throw QueryCompilationErrors.windowSpecificationNotDefinedError(windowName)

          case e: Expression if e.checkInputDataTypes().isFailure =>
            TypeCoercionValidation.failOnTypeCheckResult(e, Some(operator))

          case c: Cast if !c.resolved =>
            throw SparkException.internalError(
              msg = s"Found the unresolved Cast: ${c.simpleString(SQLConf.get.maxToStringFields)}",
              context = c.origin.getQueryContext,
              summary = c.origin.context.summary)
          case e: RuntimeReplaceable if !e.replacement.resolved =>
            throw SparkException.internalError(
              s"Cannot resolve the runtime replaceable expression ${toSQLExpr(e)}. " +
              s"The replacement is unresolved: ${toSQLExpr(e.replacement)}.")

          // Only the Spark Connect planner creates UnresolvedPlanId (a DataFrame subquery by plan
          // id), and only its WithRelations transform resolves it. A survivor usually means the
          // client never attached the referenced plan to the request, so report an invalid Spark
          // Connect plan. If the planner analyzes the plan before substituting an attached plan
          // id, it rethrows this error as an INTERNAL_ERROR.
          case u: UnresolvedPlanId =>
            throw QueryCompilationErrors.subqueryPlanNotAttached(u)

          // `Grouping` and `GroupingID` are considered as of having lower priority than the other
          // nodes which cause errors.
          case g: Grouping =>
            if (stagedError.isEmpty) stagedError = Some(() => g.failAnalysis(
              errorClass = "UNSUPPORTED_GROUPING_EXPRESSION", messageParameters = Map.empty))
          case g: GroupingID =>
            if (stagedError.isEmpty) stagedError = Some(() => g.failAnalysis(
              errorClass = "UNSUPPORTED_GROUPING_EXPRESSION", messageParameters = Map.empty))
          // `ResolveMetricView` replaces each `measure()` that reads a measure of a metric view, so
          // a remaining one cannot be evaluated. Like `Grouping`, it has a lower priority.
          case m: Measure =>
            if (stagedError.isEmpty) stagedError = Some(() => m.failAnalysis(
              errorClass = "INVALID_MEASURE_FUNCTION_USAGE",
              messageParameters = Map("sqlExpr" -> toSQLExpr(m))))

          case e: Expression if e.children.exists(_.isInstanceOf[WindowFunction]) &&
              !e.isInstanceOf[WindowExpression] && e.resolved =>
            val w = e.children.find(_.isInstanceOf[WindowFunction]).get
            e.failAnalysis(
              errorClass = "WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE",
              messageParameters = Map("funcName" -> toSQLExpr(w)))

          case agg @ AggregateExpression(collect: CollectWithOrdering, _, _, _, _)
            if agg.isDistinct && collect.hasDistinctOrderAmbiguity =>
              collect.throwDistinctOrderError()

          case expr @ FileTypeDeduplicatingAggregates.RejectedDistinct(mismatch) =>
            expr.dataTypeMismatch(expr, mismatch)

          // Like GAP FILL, INTERPOLATE rejects every streaming input, also a window per
          // micro-batch, because the rows around a value can arrive in a later batch.
          case w @ WindowExpression(f: InterpolateFunction, _)
              if operator.children.exists(_.isStreaming) =>
            throw QueryCompilationErrors.interpolateStreamingNotSupportedError(
              f.prettyName, w.origin)

          case w: WindowExpression =>
            WindowResolution.validateResolvedWindowExpression(w)

          case s: SubqueryExpression =>
            // A subquery inside a generation expression is unsupported. Surface a
            // generated-column-specific error here, before the generic subquery validation below
            // reports a less helpful message.
            operator match {
              case create: V2CreateTablePlan =>
                create.columns.find { col =>
                  col.generationExpression.exists(_.child.exists(_ eq s))
                } match {
                  case Some(col) =>
                    throw new AnalysisException(
                      errorClass = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
                      messageParameters = Map(
                        "fieldName" -> col.name,
                        "expressionStr" -> col.generationExpression.get.originalSQL,
                        "reason" -> "subquery expressions are not allowed for generated columns"
                      )
                    )
                  case None =>
                    checkSubqueryExpression(operator, s)
                }
              case _ =>
                checkSubqueryExpression(operator, s)
            }

          case e: ExpressionWithRandomSeed if !e.seedExpression.foldable =>
            e.failAnalysis(
              errorClass = "SEED_EXPRESSION_IS_UNFOLDABLE",
              messageParameters = Map(
                "seedExpr" -> toSQLExpr(e.seedExpression),
                "exprWithSeed" -> toSQLExpr(e)))

          case p: Parameter =>
            p.failAnalysis(
              errorClass = "UNBOUND_SQL_PARAMETER",
              messageParameters = Map("name" -> p.name))

          case ma @ MultiAlias(child, names) if child.resolved && !child.isInstanceOf[Generator] =>
            ma.failAnalysis(
              errorClass = "MULTI_ALIAS_WITHOUT_GENERATOR",
              messageParameters = Map("expr" -> toSQLExpr(child), "names" -> names.mkString(", ")))
          case _ =>
        })

        // Check for unresolved TABLE arguments after the main check above to allow other analysis
        // errors to apply first, providing better error messages.
        getAllExpressions(operator).foreach(_.foreachUp {
          case expr: FunctionTableSubqueryArgumentExpression =>
            expr.failAnalysis(
              errorClass = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_TABLE_ARGUMENT",
              messageParameters = Map("treeNode" -> planToString(plan)))
          case _ =>
        })

        if (stagedError.isDefined) stagedError.get.apply()

        operator match {
          case RelationTimeTravel(u: UnresolvedRelation, _, _) =>
            u.tableNotFound(
              u.multipartIdentifier,
              searchPathForUnresolvedRelation(u.multipartIdentifier))

          case RelationChanges(u: UnresolvedRelation, _) =>
            u.tableNotFound(
              u.multipartIdentifier,
              searchPathForUnresolvedRelation(u.multipartIdentifier))

          case etw: EventTimeWatermark =>
            etw.eventTime.dataType match {
              case s: StructType
                if s.find(_.name == "end").map(_.dataType) == Some(TimestampType) =>
              case _: TimestampType =>
              case _ =>
                etw.failAnalysis(
                  errorClass = "EVENT_TIME_IS_NOT_ON_TIMESTAMP_TYPE",
                  messageParameters = Map(
                    "eventName" -> toSQLId(etw.eventTime.name),
                    "eventType" -> toSQLType(etw.eventTime.dataType)))
            }

          case f: Filter if f.condition.dataType != BooleanType =>
            f.failAnalysis(
              errorClass = "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN",
              messageParameters = Map(
                "sqlExpr" -> f.expressions.map(toSQLExpr).mkString(","),
                "filter" -> toSQLExpr(f.condition),
                "type" -> toSQLType(f.condition.dataType)))

          case j @ Join(_, _, _, Some(condition), _) if condition.dataType != BooleanType =>
            j.failAnalysis(
              errorClass = "JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE",
              messageParameters = Map(
                "joinCondition" -> toSQLExpr(condition),
                "conditionType" -> toSQLType(condition.dataType)))

          case j: AsOfJoin if j.condition.exists(_.dataType != BooleanType) =>
            val condition = j.condition.get
            j.failAnalysis(
              errorClass = "JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE",
              messageParameters = Map(
                "joinCondition" -> toSQLExpr(condition),
                "conditionType" -> toSQLType(condition.dataType)))

          case j: AsOfJoin =>
            AsOfJoinValidation.validateTolerance(j)

          // Reject streaming inputs early. The optimizer rewrite is built around an
          // unconditioned cross-product fed into a global `Aggregate` keyed by a per-row
          // identifier (`__qid`). That shape doesn't compose cleanly with structured-streaming
          // semantics: a stateful aggregate keyed by a freshly-generated identifier accumulates
          // state indefinitely (every batch creates new keys, old keys never match again) and a
          // cross-product against a streaming right side has no bounded state model today.
          // Failing at analysis time is clearer than letting either fail at runtime. Streaming
          // support is tracked as a follow-up; resolving it likely comes from a different
          // grouping strategy or a dedicated physical operator.
          case j: NearestByJoin if j.isStreaming =>
            j.failAnalysis(
              errorClass = "NEAREST_BY_JOIN.STREAMING_NOT_SUPPORTED",
              messageParameters = Map.empty)

          case j: NearestByJoin if !conf.crossJoinEnabled =>
            j.failAnalysis(
              errorClass = "NEAREST_BY_JOIN.CROSS_JOIN_NOT_ENABLED",
              messageParameters = Map.empty)

          case j @ NearestByJoin(_, _, _, _, _, rankingExpression, _)
              if !RowOrdering.isOrderable(rankingExpression.dataType) =>
            j.failAnalysis(
              errorClass = "NEAREST_BY_JOIN.NON_ORDERABLE_RANKING_EXPRESSION",
              messageParameters = Map(
                "expression" -> toSQLExpr(rankingExpression),
                "type" -> toSQLType(rankingExpression.dataType)))

          case g @ Generate(gapFill: GapFillRows, _, _, _, _, window: Window) =>
            val child = window.child
            // A subquery of the input can refer to the input itself. Only a reference that leaves
            // the input, here or from such a subquery, refers to an outer query.
            if (child.exists(_.expressions.exists(_.exists {
              case _: OuterReference | _: OuterScopeReference => true
              case _ => false
            }))) {
              g.failAnalysis(
                errorClass = "GAP_FILL_CORRELATED_INPUT",
                messageParameters = Map.empty)
            }
            if (child.isStreaming) {
              g.failAnalysis(
                errorClass = "GAP_FILL_STREAMING_NOT_SUPPORTED",
                messageParameters = Map.empty)
            }
            // GAP FILL reads every input column, so a metadata column that it does not read was
            // added under the Generate after GAP FILL was resolved. Such a column also moves the
            // columns that pass through, so this check must stay before the next one. A metadata
            // column that the input already selects can still reach the Project above the
            // Generate through metadata output, and the next case rejects it there.
            val read = gapFill.references ++ AttributeSet(window.partitionSpec)
            child.output.find(c => c.isMetadataCol && !read.contains(c)).foreach { column =>
              g.failAnalysis(
                errorClass = "GAP_FILL_METADATA_COLUMN_NOT_SUPPORTED",
                messageParameters = Map("columnName" -> toSQLId(Seq(column.name))))
            }
            // An added row copies its passed columns from an input row of its partition, so only
            // partition columns can pass through.
            val partitionColumns = AttributeSet(window.partitionSpec)
            g.requiredChildOutput.find(!partitionColumns.contains(_)).foreach { column =>
              throw SparkException.internalError(
                s"GAP FILL passes the input column $column through, but it is not a PARTITION BY " +
                  "column.")
            }

          // When a select above GAP FILL drops the column that GAP FILL outputs for a metadata
          // column that the input selects, a later reference resolves to the column of the input
          // through metadata output, and AddMetadataColumns adds it to this Project. The Generate
          // does not pass it through. The error is raised on the Generate, which keeps the origin
          // of the GAP FILL clause.
          case p @ Project(_, g @ Generate(_: GapFillRows, _, _, _, _, _))
              if p.missingInput.exists(_.isMetadataCol) =>
            val column = p.missingInput.find(_.isMetadataCol).get
            g.failAnalysis(
              errorClass = "GAP_FILL_METADATA_COLUMN_NOT_SUPPORTED",
              messageParameters = Map("columnName" -> toSQLId(Seq(column.name))))

          case z: Zip =>
            // ResolveZip succeeded for all valid inputs, so a surviving Zip means the two
            // sides either don't share a base or contain a non-scalar Python UDF. Either way
            // we surface ZIP_PLANS_NOT_MERGEABLE -- without this we'd fall through to the
            // generic unresolved-operator INTERNAL_ERROR catch-all.
            z.failAnalysis(
              errorClass = "ZIP_PLANS_NOT_MERGEABLE",
              messageParameters = Map.empty)

          case a: Aggregate =>
            a.groupingExpressions.foreach(
              expression =>
                if (!expression.deterministic) {
                  throw SparkException.internalError(
                    msg = s"Non-deterministic expression '${toSQLExpr(expression)}' should not " +
                      "appear in grouping expression.",
                    context = expression.origin.getQueryContext,
                    summary = expression.origin.context.summary
                  )
                }
            )
            ExprUtils.assertValidAggregation(a)

          case CollectMetrics(name, metrics, _, _) =>
            if (name == null || name.isEmpty) {
              operator.failAnalysis(
                errorClass = "INVALID_OBSERVED_METRICS.MISSING_NAME",
                messageParameters = Map("operator" -> planToString(operator)))
            }
            // Check if an expression is a valid metric. A metric must meet the following criteria:
            // - Is not a window function;
            // - Is not nested aggregate function;
            // - Is not a distinct aggregate function;
            // - Has only non-deterministic functions that are nested inside an aggregate function;
            // - Has only attributes that are nested inside an aggregate function.
            def checkMetric(s: Expression, e: Expression, seenAggregate: Boolean = false): Unit = {
              e match {
                case _: WindowExpression =>
                  e.failAnalysis(
                    "INVALID_OBSERVED_METRICS.WINDOW_EXPRESSIONS_UNSUPPORTED",
                    Map("expr" -> toSQLExpr(s)))
                case a: AggregateExpression if seenAggregate =>
                  e.failAnalysis(
                    "INVALID_OBSERVED_METRICS.NESTED_AGGREGATES_UNSUPPORTED",
                    Map("expr" -> toSQLExpr(s)))
                case a: AggregateExpression if a.isDistinct =>
                  e.failAnalysis(
                    "INVALID_OBSERVED_METRICS.AGGREGATE_EXPRESSION_WITH_DISTINCT_UNSUPPORTED",
                    Map("expr" -> toSQLExpr(s)))
                case a: AggregateExpression if a.filter.isDefined =>
                  e.failAnalysis(
                    "INVALID_OBSERVED_METRICS.AGGREGATE_EXPRESSION_WITH_FILTER_UNSUPPORTED",
                    Map("expr" -> toSQLExpr(s)))
                case _: AggregateExpression | _: AggregateFunction =>
                  e.children.foreach(checkMetric (s, _, seenAggregate = true))
                case _: Attribute if !seenAggregate =>
                  e.failAnalysis(
                    "INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE",
                    Map("expr" -> toSQLExpr(s)))
                case a: Alias =>
                  checkMetric(s, a.child, seenAggregate)
                case a if !e.deterministic && !seenAggregate =>
                  e.failAnalysis(
                    "INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_NON_DETERMINISTIC",
                    Map("expr" -> toSQLExpr(s)))
                case _ =>
                  e.children.foreach(checkMetric (s, _, seenAggregate))
              }
            }
            metrics.foreach(m => checkMetric(m, m))

          // see Analyzer.ResolveUnpivot
          // given ids must be AttributeReference when no values given
          case up @Unpivot(Some(ids), None, _, _, _, _)
            if up.childrenResolved && ids.forall(_.resolved) &&
              ids.exists(! _.isInstanceOf[AttributeReference]) =>
            throw QueryCompilationErrors.unpivotRequiresAttributes("id", "value", up.ids.get)
          // given values must be AttributeReference when no ids given
          case up @Unpivot(None, Some(values), _, _, _, _)
            if up.childrenResolved && values.forall(_.forall(_.resolved)) &&
              values.exists(_.exists(! _.isInstanceOf[AttributeReference])) =>
            throw QueryCompilationErrors.unpivotRequiresAttributes("value", "id", values.flatten)
          // given values must not be empty seq
          case up @Unpivot(Some(ids), Some(Seq()), _, _, _, _)
            if up.childrenResolved && ids.forall(_.resolved) =>
            throw QueryCompilationErrors.unpivotRequiresValueColumns()
          // all values must have same length as there are value column names
          case up @Unpivot(Some(ids), Some(values), _, _, _, _)
            if up.childrenResolved && ids.forall(_.resolved) &&
              values.exists(_.length != up.valueColumnNames.length) =>
            throw QueryCompilationErrors.unpivotValueSizeMismatchError(up.valueColumnNames.length)
          // see TypeCoercionBase.UnpivotCoercion
          case up: Unpivot if up.canBeCoercioned && !up.valuesTypeCoercioned =>
            throw QueryCompilationErrors.unpivotValueDataTypeMismatchError(up.values.get)

          case Sort(orders, _, _, _) =>
            orders.foreach { order =>
              TypeUtils.tryThrowNotOrderableExpression(order)
            }

          case Window(_, partitionSpec, _, _, _) =>
            // Both `partitionSpec` and `orderSpec` must be orderable. We only need an extra check
            // for `partitionSpec` here because `orderSpec` has the type check itself.
            partitionSpec.foreach { p =>
              TypeUtils.tryThrowNotOrderableExpression(p)
            }

          case GlobalLimit(limitExpr, _) => checkLimitLikeClause("limit", limitExpr)

          case LocalLimit(limitExpr, child) =>
            checkLimitLikeClause("limit", limitExpr)
            child match {
              case Offset(offsetExpr, _) =>
                val limit = limitExpr.eval().asInstanceOf[Int]
                val offset = offsetExpr.eval().asInstanceOf[Int]
                if (Int.MaxValue - limit < offset) {
                  child.failAnalysis(
                    errorClass = "SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT",
                    messageParameters = Map(
                      "limit" -> limit.toString,
                      "offset" -> offset.toString))
                }
              case _ =>
            }

          case Offset(offsetExpr, _) => checkLimitLikeClause("offset", offsetExpr)

          case Tail(limitExpr, _) => checkLimitLikeClause("tail", limitExpr)

          case e @ (_: Union | _: SetOperation) if operator.children.length > 1 =>
            def dataTypes(plan: LogicalPlan): Seq[DataType] = plan.output.map(_.dataType)

            val ref = dataTypes(operator.children.head)
            operator.children.tail.zipWithIndex.foreach { case (child, ti) =>
              // Check the number of columns
              if (child.output.length != ref.length) {
                throw QueryCompilationErrors.numColumnsMismatch(
                  operator = operator.nodeName,
                  firstNumColumns = ref.length,
                  invalidOrdinalNum = ti + 1,
                  invalidNumColumns = child.output.length,
                  origin = operator.origin
                )
              }

              val dataTypesAreCompatibleFn =
                TypeCoercionValidation.getDataTypesAreCompatibleFn(operator)
              // Check if the data types match.
              dataTypes(child).zip(ref).zipWithIndex.foreach { case ((dt1, dt2), ci) =>
                // SPARK-18058: we shall not care about the nullability of columns
                if (!dataTypesAreCompatibleFn(dt1, dt2)) {
                  throw QueryCompilationErrors.incompatibleColumnTypeError(
                    operator = operator.nodeName,
                    columnOrdinalNumber = ci,
                    tableOrdinalNumber = ti + 1,
                    dataType1 = dt1,
                    dataType2 = dt2,
                    hint = TypeCoercionValidation.getHintForOperatorCoercion(operator),
                    origin = operator.origin
                  )
                }
              }
            }

          case create: V2CreateTablePlan =>
            CreateTableValidation.validateV2CreateTablePlan(create, SQLConf.get)
            val constraints = create match {
              case CreateTable(_, _, _, s: TableSpec, _, _, _) => s.constraints
              case ReplaceTable(_, _, _, s: TableSpec, _, _, _) => s.constraints
              case _ => Nil
            }
            constraints.foreach {
              case c: Check => failIfSessionDependent(c.predicateSql, create)
              case _ =>
            }

          // A view can hold a FILE without a qualifier, which a table cannot store. When the
          // target and source are both in the session catalog, `ResolveSessionCatalog` has
          // already rewritten this into `CreateTableLikeCommand`, which checks the source when
          // it runs.
          case CreateTableLike(_: ResolvedIdentifier, source, _, _, _, _, _) =>
            source match {
              case ResolvedTable(_, _, table, _) =>
                TypeUtils.checkNoUnknownFileTypeWrite(
                  CatalogV2Util.v2ColumnsToStructType(table.columns))
              case view: ResolvedPersistentView =>
                TypeUtils.checkNoUnknownFileTypeWrite(view.info.schema)
              case ResolvedTempView(_, metadata) =>
                TypeUtils.checkNoUnknownFileTypeWrite(metadata.schema)
              case _ =>
            }

          case write: V2WriteCommand if write.resolved =>
            write match {
              case rowLevelWrite: RowLevelWrite => rowLevelWrite.checkProjectionOrdinals()
              case _ =>
            }
            write.query.schema.foreach(f => TypeUtils.failWithIntervalType(Seq(f.name), f.dataType))
            // A table that accepts any schema skips the check that the query matches the table,
            // so a FILE without a qualifier in the query would reach the connector, which may
            // evolve its schema from the data and store it.
            if (write.table.skipSchemaResolution) {
              TypeUtils.checkNoUnknownFileTypeWrite(write.query.schema)
            }

          // A streaming write also hands the schema of its query to the connector without
          // matching it to the table, so the same applies to a sink that accepts any schema. A V1
          // sink does not implement SupportsWrite and does not report capabilities.
          case write: WriteToStream
              if write.sink.isInstanceOf[SupportsWrite] &&
                write.sink.capabilities.contains(TableCapability.ACCEPT_ANY_SCHEMA) =>
            TypeUtils.checkNoUnknownFileTypeWrite(write.inputQuery.schema)

          case d: DeleteFromTable if !isDeleteTarget(d.table) =>
            d.table.collectFirst {
              case v: View if !isDeleteTarget(v) => v.desc
              case m: MetricViewPlaceholder => m.metadata
            }.foreach { view =>
              throw QueryCompilationErrors.expectTableNotViewError(
                view.fullIdent, "DELETE", suggestAlternative = false, d)
            }

          case a: AddCheckConstraint if !a.checkConstraint.deterministic =>
            a.checkConstraint.child.failAnalysis(
              errorClass = "NON_DETERMINISTIC_CHECK_CONSTRAINT",
              messageParameters = Map("checkCondition" -> a.checkConstraint.condition)
            )

          case a: AddCheckConstraint =>
            a.checkConstraint.failIfCallsUserDefinedFunction()
            failIfSessionDependent(a.checkConstraint.condition, a.checkConstraint.child)

          case alter: AlterTableCommand =>
            AlterTableValidation.validate(alter, this)

          case c: CreateVariable
              if c.resolved && c.defaultExpr.child.containsPattern(PLAN_EXPRESSION) =>
            val ident = c.names(0).asInstanceOf[ResolvedIdentifier]
            val varName = toSQLId(
              (ident.catalog.name +: ident.identifier.namespace :+ ident.identifier.name)
                .toImmutableArraySeq)
            throw QueryCompilationErrors.defaultValuesMayNotContainSubQueryExpressions(
              "DECLARE VARIABLE",
              varName,
              c.defaultExpr.originalSQL)

          case c: Call if c.resolved =>
            if (!c.bound) {
              val readingChild = c.args.map {
                case NamedArgumentExpression(_, value) => value
                case arg => arg
              }.filter(_.references.nonEmpty)
              // A rule such as `TimeWindowing` put an operator under the CALL for these arguments.
              if (readingChild.nonEmpty) {
                val invalidExprSqls = (readingChild ++
                  PlanHelper.specialExpressionsInUnsupportedOperator(c)).map(toSQLExpr).distinct
                c.failAnalysis(
                  errorClass = "UNSUPPORTED_EXPR_FOR_OPERATOR",
                  messageParameters = Map(
                    "operator" -> c.nodeName,
                    "invalidExprSqls" -> invalidExprSqls.mkString(", ")))
              }
              throw SparkException.internalError(
                s"CALL is resolved but not bound: ${c.procedure.nodeName}")
            }
            c.checkArgTypes() match {
              case TypeCheckResult.TypeCheckSuccess =>
              case mismatch: TypeCheckResult.DataTypeMismatch =>
                c.dataTypeMismatch("CALL", mismatch)
              case _ =>
                throw SparkException.internalError("Invalid input for procedure")
            }
            // Reject a subquery in an argument: pass the value directly instead. Whether such an
            // argument could be invoked would otherwise depend on the optimizer rewriting it, e.g.
            // folding a one-row scalar subquery into a literal. A `Call` runs after the analysis,
            // so this fails before the procedure runs, and also when it would not run, as for
            // `EXPLAIN CALL`. Under `spark.sql.legacy.runCallDuringAnalysis`, `InvokeProcedures`
            // runs a CALL during analysis, but leaves a `Call` with such an argument for this
            // check. The checks of the subquery itself run before it. The legacy config
            // `spark.sql.legacy.allowSubqueryInCallArguments` keeps accepting such an argument,
            // which must then fold: the planner checks it before `CallExec` runs, and
            // `InvokeProcedures` before it invokes the procedure.
            c.procedure match {
              case ResolvedBoundProcedure(_, _, procedure)
                  if !SQLConf.get.getConf(SQLConf.LEGACY_ALLOW_SUBQUERY_IN_CALL_ARGUMENTS) =>
                c.args.iterator
                  .filter(_.containsPattern(PLAN_EXPRESSION))
                  .flatMap(_.collectFirst { case s: SubqueryExpression => s })
                  .nextOption()
                  .foreach { subquery =>
                    throw QueryCompilationErrors.subqueryInCallError(
                      procedure.name, subquery.origin)
                  }
              // The legacy config is set. An unbound procedure has failed the analysis above.
              case _ =>
            }

          case _ => // Falls back to the following checks
        }

        operator match {
          case o if o.children.nonEmpty && o.missingInput.nonEmpty =>
            val resolver = plan.conf.resolver
            val attrsWithSameName = o.missingInput.filter { missing =>
              o.inputSet.exists(input => resolver(missing.name, input.name))
            }

            throw QueryCompilationErrors.missingAttributesError(
              operator = o,
              missingInput = o.missingInput,
              input = o.inputSet,
              attributesWithSameName = attrsWithSameName
            )

          case p @ Project(projectList, _) =>
            checkForUnspecifiedWindow(projectList)

          case agg@Aggregate(_, aggregateExpressions, _, _) if
            PlanHelper.specialExpressionsInUnsupportedOperator(agg).isEmpty =>
            checkForUnspecifiedWindow(aggregateExpressions)

          case j: Join if !j.duplicateResolved =>
            val conflictingAttributes =
              j.left.outputSet.intersect(j.right.outputSet).map(toSQLExpr(_)).mkString(", ")
            throw SparkException.internalError(
              msg = s"""
                       |Failure when resolving conflicting references in ${j.nodeName}:
                       |${planToString(plan)}
                       |Conflicting attributes: $conflictingAttributes.""".stripMargin,
              context = j.origin.getQueryContext,
              summary = j.origin.context.summary)

          case i: Intersect if !i.duplicateResolved =>
            val conflictingAttributes =
              i.left.outputSet.intersect(i.right.outputSet).map(toSQLExpr(_)).mkString(", ")
            throw SparkException.internalError(
              msg = s"""
                       |Failure when resolving conflicting references in ${i.nodeName}:
                       |${planToString(plan)}
                       |Conflicting attributes: $conflictingAttributes.""".stripMargin,
              context = i.origin.getQueryContext,
              summary = i.origin.context.summary)

          case e: Except if !e.duplicateResolved =>
            val conflictingAttributes =
              e.left.outputSet.intersect(e.right.outputSet).map(toSQLExpr(_)).mkString(", ")
            throw SparkException.internalError(
              msg = s"""
                       |Failure when resolving conflicting references in ${e.nodeName}:
                       |${planToString(plan)}
                       |Conflicting attributes: $conflictingAttributes.""".stripMargin,
              context = e.origin.getQueryContext,
              summary = e.origin.context.summary)

          case j: AsOfJoin if !j.duplicateResolved =>
            val conflictingAttributes =
              j.left.outputSet.intersect(j.right.outputSet).map(toSQLExpr(_)).mkString(", ")
            throw SparkException.internalError(
              msg = s"""
                       |Failure when resolving conflicting references in ${j.nodeName}:
                       |${planToString(plan)}
                       |Conflicting attributes: $conflictingAttributes.""".stripMargin,
              context = j.origin.getQueryContext,
              summary = j.origin.context.summary)

          case j: NearestByJoin if !j.duplicateResolved =>
            val conflictingAttributes =
              j.left.outputSet.intersect(j.right.outputSet).map(toSQLExpr(_)).mkString(", ")
            throw SparkException.internalError(
              msg = s"""
                       |Failure when resolving conflicting references in ${j.nodeName}:
                       |${planToString(plan)}
                       |Conflicting attributes: $conflictingAttributes.""".stripMargin,
              context = j.origin.getQueryContext,
              summary = j.origin.context.summary)

          // TODO: although map type is not orderable, technically map type should be able to be
          // used in equality comparison, remove this type check once we support it.
          case o if mapColumnInSetOperation(o).isDefined =>
            val mapCol = mapColumnInSetOperation(o).get
            throw QueryCompilationErrors.unsupportedSetOperationOnMapType(
              mapCol = mapCol,
              origin = operator.origin
            )

          // TODO: Remove this type check once we support Variant ordering
          case o if variantColumnInSetOperation(o).isDefined =>
            val variantCol = variantColumnInSetOperation(o).get
            throw QueryCompilationErrors.unsupportedSetOperationOnVariantType(
              variantCol = variantCol,
              origin = operator.origin
            )

          // FILE is not comparable (it has no defined equality), so it cannot be in a set
          // operation.
          case o if fileColumnInSetOperation(o).isDefined =>
            throw QueryCompilationErrors.unsupportedSetOperationOnFileType(
              fileCol = fileColumnInSetOperation(o).get,
              origin = operator.origin
            )

          case o if variantExprInPartitionExpression(o).isDefined =>
            val variantExpr = variantExprInPartitionExpression(o).get
            o.failAnalysis(
              errorClass = "UNSUPPORTED_FEATURE.PARTITION_BY_VARIANT",
              messageParameters = Map(
                "expr" -> toSQLExpr(variantExpr),
                "dataType" -> toSQLType(variantExpr.dataType)))

          // FILE has no defined equality, so, as in GROUP BY, it cannot be the grouping key of
          // a stateful processor.
          case t if fileTransformWithStateKey(t).isDefined =>
            val key = fileTransformWithStateKey(t).get
            t.failAnalysis(
              errorClass = "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE",
              messageParameters = Map(
                "sqlExpr" -> toSQLExpr(key),
                "dataType" -> toSQLType(key.dataType)))

          // FILE is not comparable, so it cannot be a partitioning/DISTRIBUTE BY key.
          case o if fileExprInPartitionExpression(o).isDefined =>
            val fileExpr = fileExprInPartitionExpression(o).get
            o.failAnalysis(
              errorClass = "UNSUPPORTED_FEATURE.PARTITION_BY_FILE",
              messageParameters = Map(
                "expr" -> toSQLExpr(fileExpr),
                "dataType" -> toSQLType(fileExpr.dataType)))

          case o if o.expressions.exists(!_.deterministic) &&
            !operatorAllowsNonDeterministicExpressions(o) &&
            !o.isInstanceOf[Project] &&
            // non-deterministic expressions inside CollectMetrics have been
            // already validated inside checkMetric function
            !o.isInstanceOf[CollectMetrics] &&
            !o.isInstanceOf[Filter] &&
            !o.isInstanceOf[Aggregate] &&
            !o.isInstanceOf[Window] &&
            !o.isInstanceOf[Expand] &&
            !o.isInstanceOf[Generate] &&
            !o.isInstanceOf[CreateVariable] &&
            !o.isInstanceOf[MapInPandas] &&
            !o.isInstanceOf[MapInArrow] &&
            // Lateral join is checked in checkSubqueryExpression.
            !o.isInstanceOf[LateralJoin] =>
            // The rule above is used to check Aggregate operator.
            o.failAnalysis(
              errorClass = "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
              messageParameters = Map("sqlExprs" -> o.expressions.map(toSQLExpr(_)).mkString(", "))
            )

          case _: UnresolvedHint => throw SparkException.internalError(
            "Logical hint operator should be removed during analysis.")

          case f @ Filter(condition, _)
            if PlanHelper.specialExpressionsInUnsupportedOperator(f).nonEmpty =>
            val invalidExprSqls = PlanHelper.specialExpressionsInUnsupportedOperator(f).map(_.sql)
            f.failAnalysis(
              errorClass = "INVALID_WHERE_CONDITION",
              messageParameters = Map(
                "condition" -> toSQLExpr(condition),
                "expressionList" -> invalidExprSqls.mkString(", ")))

          case other if PlanHelper.specialExpressionsInUnsupportedOperator(other).nonEmpty =>
            val invalidExprSqls =
              PlanHelper.specialExpressionsInUnsupportedOperator(other).map(toSQLExpr)
            other.failAnalysis(
              errorClass = "UNSUPPORTED_EXPR_FOR_OPERATOR",
              messageParameters = Map(
                "operator" -> other.nodeName,
                "invalidExprSqls" -> invalidExprSqls.mkString(", ")))

          case j @ LateralJoin(_, right, _, _)
              if !j.containsTag(LateralJoin.BY_TABLE_ARGUMENT) =>
            right.plan.foreach {
              case Generate(pyudtf: PythonUDTF, _, _, _, _, _)
                  if pyudtf.evalType == PythonEvalType.SQL_ARROW_UDTF =>
                  j.failAnalysis(
                    errorClass = "LATERAL_JOIN_WITH_ARROW_UDTF_UNSUPPORTED",
                    messageParameters = Map.empty)
              case _ =>
            }

          case _ => // Analysis successful!
        }

        NanosTimestampSubtractionCheck.checkOperator(operator)
    }
    checkCollectedMetrics(plan)
    checkFileTypeInUserDefinedRoutines(plan)
    checkPythonFunctionTypes(plan)
    extendedCheckRules.foreach(_(plan))
    plan.foreachUp {
      case o if !o.resolved =>
        throw SparkException.internalError(
          msg = s"Found the unresolved operator: ${o.simpleString(SQLConf.get.maxToStringFields)}",
          context = o.origin.getQueryContext,
          summary = o.origin.context.summary)
      // If the plan is resolved, all lateral column alias references should have been either
      // restored or resolved. Add check for extra safe.
      case o if o.expressions.exists(_.containsPattern(LATERAL_COLUMN_ALIAS_REFERENCE)) =>
        checkNotContainingLCA(o.expressions, o)
      case _ =>
    }
  }

  /**
   * Checks that the [[UserDefinedExpression]]s in a query declare only a plain FILE in their
   * return type, as [[TypeUtils.checkNoQualifierInRegisteredRoutineReturnType]] does when a
   * routine is registered. This covers routines whose signature is not checked when they are
   * created, such as UDFs that are not registered and UDAF classes registered with
   * `CREATE FUNCTION ... AS`. SQL functions are checked by `CREATE FUNCTION`. V2 catalog functions
   * are checked when they are bound, whichever way they are invoked; an
   * [[ApplyFunctionExpression]] is checked here too. A non-scalar Python
   * UDF is skipped, as its data type is the schema of the rows it returns. As in
   * `checkAnalysis0`, sub-plans that are already analyzed are skipped, as they were checked when
   * they were analyzed.
   */
  /**
   * Checks for disabled FILE, VECTOR, UUID and OBJECT types, and for repeated attribute names of an
   * OBJECT, in Python function results, including the rows returned by map and grouped functions,
   * the buffer schema of a Python aggregator, and the element schema of a Python UDTF. Check during
   * analysis so the session analyzing the query supplies the settings, regardless of where the
   * function call was built. As in `checkAnalysis0`, skip already analyzed sub-plans.
   */
  private def checkPythonFunctionTypes(plan: LogicalPlan): Unit = {
    val conf = SQLConf.get
    def check(operator: LogicalPlan): Unit = if (!operator.analyzed) {
      operator.expressions.foreach(_.foreach {
        case udf: PythonUDF => TypeUtils.failIfPythonTypeDisabled(udf.dataType, conf)
        case udaf: PythonUDAF => TypeUtils.failIfPythonTypeDisabled(udaf.dataType, conf)
        case agg: PythonAggregate =>
          TypeUtils.failIfPythonTypeDisabled(agg.dataType, conf)
          TypeUtils.failIfPythonTypeDisabled(agg.bufferSchema, conf)
        case udtf: PythonUDTF => TypeUtils.failIfPythonTypeDisabled(udtf.elementSchema, conf)
        case _ =>
      })
      operator.children.foreach(check)
    }
    if (plan.containsAnyPattern(PYTHON_UDF, GENERATOR)) {
      check(plan)
    }
  }

  private def checkFileTypeInUserDefinedRoutines(plan: LogicalPlan): Unit = {
    def check(operator: LogicalPlan): Unit = if (!operator.analyzed) {
      operator.expressions.foreach(_.foreach {
        case udf: PythonUDF if !PythonUDF.isScalarPythonUDF(udf) =>
        case routine: UserDefinedExpression
            if routine.dataType.existsRecursively(_.isInstanceOf[FileType]) =>
          TypeUtils.checkNoQualifierInRegisteredRoutineReturnType(routine.dataType, routine.name)
        case _ =>
      })
      operator.children.foreach(check)
    }
    if (SQLConf.get.isFileTypeEnabled) {
      check(plan)
    }
  }

  private def getAllExpressions(plan: LogicalPlan): Seq[Expression] = {
    plan match {
      // We only resolve `groupingExpressions` if `aggregateExpressions` is resolved first (See
      // `ResolveReferencesInAggregate`). We should check errors in `aggregateExpressions` first.
      case a: Aggregate => a.aggregateExpressions ++ a.groupingExpressions
      case _ => plan.expressions
    }
  }

  def checkSubqueryExpression(plan: LogicalPlan, expr: SubqueryExpression): Unit = {
    if (expr.plan.isStreaming) {
      plan.failAnalysis("INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY", Map.empty)
    }
    checkAnalysis0(expr.plan)
    expr.plan match {
      case c: Call if c.execute && !runsCallDuringAnalysis =>
        throw QueryCompilationErrors.nestedCallError(c.origin)
      case _ =>
    }
    ValidateSubqueryExpression(plan, expr)
  }

  private def runsCallDuringAnalysis: Boolean =
    SQLConf.get.getConf(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS)

  /**
   * Validate that collected metrics names are unique. The same name cannot be used for metrics
   * with different results. However, multiple instances of metrics with same result and name are
   * allowed (e.g. self-joins).
   */
  private def checkCollectedMetrics(plan: LogicalPlan): Unit = {
    val metricsMap = mutable.Map.empty[String, CollectMetrics]
    def check(plan: LogicalPlan): Unit = plan.foreach { node =>
      node match {
        case metrics @ CollectMetrics(name, _, _, dataframeId) =>
          metricsMap.get(name) match {
            case Some(other) =>
              // Exact duplicates are allowed. They can be the result
              // of a CTE that is used multiple times or a self join.
              if (dataframeId != other.dataframeId) {
                failAnalysis(
                  errorClass = "DUPLICATED_METRICS_NAME",
                  messageParameters = Map("metricName" -> name))
              }
            case None =>
              metricsMap.put(name, metrics)
          }
        case _ =>
      }
      node.expressions.foreach(_.foreach {
        case subquery: SubqueryExpression =>
          check(subquery.plan)
        case _ =>
      })
    }
    check(plan)
  }

  /**
   * Fails a DDL with a CHECK condition that the parser reads differently under the settings a
   * later write reads it with. This covers a condition with a predicate too, because a connector
   * may store only the text. The comparison takes the ANSI value of the session, so a write can
   * still analyze an accepted condition differently, such as with an implicit cast under ANSI
   * mode, or fail to resolve it.
   */
  private def failIfSessionDependent(condition: String, node: TreeNode[_]): Unit = {
    if (!conf.getConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT) &&
        !StoredExpressionText.readsAsInSession(catalogManager.v1SessionCatalog.parser, condition,
          StoredExpressionText.fixedConf(conf))) {
      node.failAnalysis(
        errorClass = "SESSION_DEPENDENT_CHECK_CONSTRAINT",
        messageParameters = Map("checkCondition" -> condition))
    }
  }

  private def unresolvedInlineTableContainsScalarSubquery(
      unresolvedInlineTable: UnresolvedInlineTable) = {
    unresolvedInlineTable.rows.exists { row =>
      row.exists { expression =>
        expression.exists(_.isInstanceOf[ScalarSubquery])
      }
    }
  }
}

// a heap of the preempted error that only keeps the top priority element, representing the sole
// error to be thrown at the end of the whole check analysis process, if no other error occurs.
class PreemptedError() {
  case class ErrorWithPriority(error: Exception with SparkThrowable, priority: Int) {}

  private var errorOpt: Option[ErrorWithPriority] = None

  // Set/overwrite the given error as the preempted error, if no other errors are preempted, or it
  // has a higher priority than the existing one.
  // If the priority is not provided, it will be calculated based on error class. Currently internal
  // errors have the lowest priority.
  def set(error: Exception with SparkThrowable, priority: Option[Int] = None): Unit = {
    val calculatedPriority = priority.getOrElse {
      error.getCondition match {
        case c if c.startsWith("INTERNAL_ERROR") => 1
        case _ => 2
      }
    }
    if (errorOpt.isEmpty || calculatedPriority > errorOpt.get.priority) {
      errorOpt = Some(ErrorWithPriority(error, calculatedPriority))
    }
  }

  def getErrorOpt(): Option[Exception with SparkThrowable] = errorOpt.map(_.error)

  def clear(): Unit = errorOpt = None
}
