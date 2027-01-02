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

package org.apache.spark.sql.connect.planner

import java.util.{HashMap, Properties, UUID}
import java.util.concurrent.atomic.AtomicReference

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import com.google.common.collect.Lists
import com.google.protobuf.{Any => ProtoAny, ByteString}
import io.grpc.{Context, Status, StatusRuntimeException}
import io.grpc.stub.StreamObserver

import org.apache.spark.{SparkClassNotFoundException, SparkEnv, SparkException}
import org.apache.spark.annotation.{DeveloperApi, Since}
import org.apache.spark.api.python.{PythonEvalType, SimplePythonFunction}
import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.{CheckpointCommand, CreateResourceProfileCommand, ExecutePlanResponse, SqlCommand, StreamingForeachFunction, StreamingQueryCommand, StreamingQueryCommandResult, StreamingQueryInstanceId, StreamingQueryManagerCommand, StreamingQueryManagerCommandResult, WriteStreamOperationStart, WriteStreamOperationStartResult}
import org.apache.spark.connect.proto.ExecutePlanResponse.SqlCommandResult
import org.apache.spark.connect.proto.Parse.ParseFormat
import org.apache.spark.connect.proto.StreamingQueryManagerCommandResult.StreamingQueryInstance
import org.apache.spark.connect.proto.WriteStreamOperationStart.TriggerCase
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.internal.LogKeys.{DATAFRAME_ID, SESSION_ID}
import org.apache.spark.resource.{ExecutorResourceRequest, ResourceProfile, TaskResourceProfile, TaskResourceRequest}
import org.apache.spark.sql.{AnalysisException, Column, Encoders, ForeachWriter, Row}
import org.apache.spark.sql.catalyst.{expressions, AliasIdentifier, FunctionIdentifier, InternalRow, QueryPlanningTracker}
import org.apache.spark.sql.catalyst.analysis.{ChangelogContextUtils, FunctionRegistry, GlobalTempView, LocalTempView, MultiAlias, NamedStreamingRelation, RelationChanges, UnresolvedAlias, UnresolvedAttribute, UnresolvedDataFrameStar, UnresolvedDeduplicate, UnresolvedDeserializer, UnresolvedExtractValue, UnresolvedFunction, UnresolvedOrdinal, UnresolvedPlanId, UnresolvedRegex, UnresolvedRelation, UnresolvedStar, UnresolvedStarWithColumns, UnresolvedStarWithColumnsRenames, UnresolvedSubqueryColumnAliases, UnresolvedTableValuedFunction, UnresolvedTranspose}
import org.apache.spark.sql.catalyst.analysis.CallAnalysis
import org.apache.spark.sql.catalyst.encoders.{encoderFor, AgnosticEncoder, ExpressionEncoder, RowEncoder}
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders.{ProductEncoder, RowEncoder => AgnosticRowEncoder, StringEncoder, UnboundRowEncoder}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.parser.{NamedParameterContext, ParameterContext, ParseException, ParserUtils, PositionalParameterContext}
import org.apache.spark.sql.catalyst.plans.{Cross, FullOuter, Inner, JoinType, LeftAnti, LeftOuter, LeftSemi, RightOuter, UsingJoin}
import org.apache.spark.sql.catalyst.plans.logical
import org.apache.spark.sql.catalyst.plans.logical.{AppendColumns, Assignment, BinByOutputAliases, CoGroup, CollectMetrics, CommandResult, DeduplicateAllColumnsAsKey, DeduplicateKeyColumns, DeleteAction, DeserializeToObject, Except, FlatMapGroupsWithState, InsertAction, InsertStarAction, Intersect, JoinWith, LocalRelation, LogicalGroupState, LogicalPlan, MapGroups, MapPartitions, MergeAction, Project, Sample, SerializeFromObject, Sort, SubqueryAlias, TimeModes, TransformWithState, TypedFilter, Union, Unpivot, UnresolvedBinBy, UnresolvedCTERelation, UnresolvedHint, UnresolvedWith, UpdateAction, UpdateEventTimeWatermarkColumn, UpdateStarAction}
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin, TreePattern}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.types.ops.UuidTypeOps
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, CharVarcharUtils, TypeUtils}
import org.apache.spark.sql.classic.{Catalog, DataFrameWriter, Dataset, MergeIntoWriter, RelationalGroupedDataset, SparkSession, TypedAggUtils, UserDefinedFunctionUtils}
import org.apache.spark.sql.classic.ClassicConversions._
import org.apache.spark.sql.connect.client.arrow.ArrowSerializer
import org.apache.spark.sql.connect.common.{DataTypeProtoConverter, ForeachWriterPacket, InvalidPlanInput, LiteralValueProtoConverter, StorageLevelProtoConverter, StreamingListenerPacket, UdfPacket, UdfSerialization}
import org.apache.spark.sql.connect.config.Connect.CONNECT_GRPC_ARROW_MAX_BATCH_SIZE
import org.apache.spark.sql.connect.ml.MLHandler
import org.apache.spark.sql.connect.pipelines.PipelinesHandler
import org.apache.spark.sql.connect.plugin.SparkConnectPluginRegistry
import org.apache.spark.sql.connect.service.{ExecuteHolder, SessionHolder, SparkConnectService}
import org.apache.spark.sql.connect.utils.{MetricGenerator, PipelineAnalysisContextUtils}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.aggregate.{ScalaAggregator, TypedAggregateExpression}
import org.apache.spark.sql.execution.arrow.ArrowConverters
import org.apache.spark.sql.execution.command.{CreateViewCommand, ExternalCommandExecutor}
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions
import org.apache.spark.sql.execution.datasources.v2.python.UserDefinedPythonDataSource
import org.apache.spark.sql.execution.python.{UserDefinedPythonFunction, UserDefinedPythonTableFunction}
import org.apache.spark.sql.execution.python.streaming.PythonForeachWriter
import org.apache.spark.sql.execution.stat.StatFunctions
import org.apache.spark.sql.execution.streaming.operators.stateful.flatmapgroupswithstate.GroupStateImpl.groupStateTimeoutFromString
import org.apache.spark.sql.execution.streaming.runtime.StreamingQueryWrapper
import org.apache.spark.sql.expressions.{Aggregator, ReduceAggregator, SparkUserDefinedFunction, UserDefinedAggregator, UserDefinedFunction}
import org.apache.spark.sql.pipelines.graph.FlowAnalysis
import org.apache.spark.sql.streaming.{GroupStateTimeout, OutputMode, StatefulProcessor, StatefulProcessorWithInitialState, StreamingQuery, StreamingQueryListener, StreamingQueryProgress, Trigger}
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.{ArrowUtils, CaseInsensitiveStringMap}
import org.apache.spark.storage.CacheId
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

object SparkConnectPlanner {

  /**
   * Context for transforming the relation returned by a pipeline flow during its analysis.
   *
   * The reads in each transformed relation are resolved with `resolveReads` before transforming
   * its parent, so transformations that analyze their inputs do so against the pipeline. SQL with
   * references is parsed as a CTE instead of being executed, and cached remote relations are
   * transformed to their plans in `cachedRelations` as they were when the flow was defined.
   */
  private case class PipelineFlowContext(
      resolveReads: LogicalPlan => LogicalPlan,
      cachedRelations: Map[String, LogicalPlan])
}

class SparkConnectPlanner private (
    val sessionHolder: SessionHolder,
    val executeHolderOpt: Option[ExecuteHolder],
    private val pipelineFlow: Option[SparkConnectPlanner.PipelineFlowContext])
    extends Logging {

  def this(sessionHolder: SessionHolder, executeHolderOpt: Option[ExecuteHolder] = None) = {
    this(sessionHolder, executeHolderOpt, None)
  }

  def this(executeHolder: ExecuteHolder) = {
    this(executeHolder.sessionHolder, Some(executeHolder), None)
  }

  if (!executeHolderOpt.forall { e => e.sessionHolder == sessionHolder }) {
    throw SparkException.internalError("executeHolder does not belong to sessionHolder")
  }

  @Since("4.0.0")
  @DeveloperApi
  def session: SparkSession = sessionHolder.session
  import sessionHolder.session.toRichColumn

  private[connect] def parser = session.sessionState.sqlParser

  private[connect] def userId: String = sessionHolder.userId

  private[connect] def sessionId: String = sessionHolder.sessionId

  private lazy val executeHolder = executeHolderOpt.getOrElse {
    throw SparkException.internalError("executeHolder is not set")
  }

  private lazy val pythonExec =
    sys.env.getOrElse("PYSPARK_PYTHON", sys.env.getOrElse("PYSPARK_DRIVER_PYTHON", "python3"))

  /**
   * The root of the query plan is a relation and we apply the transformations to it. The resolved
   * logical plan will not get cached. If the result needs to be cached, use
   * `transformRelation(rel, cachePlan = true)` instead.
   * @param rel
   *   The relation to transform.
   * @return
   *   The resolved logical plan.
   */
  @DeveloperApi
  def transformRelation(rel: proto.Relation): LogicalPlan =
    transformRelation(rel, cachePlan = false)

  /**
   * The root of the query plan is a relation and we apply the transformations to it.
   * @param rel
   *   The relation to transform.
   * @param cachePlan
   *   Set to true for a performance optimization, if the plan is likely to be reused, e.g. built
   *   upon by further dataset transformation. The default is false.
   * @return
   *   The resolved logical plan.
   */
  @DeveloperApi
  def transformRelation(rel: proto.Relation, cachePlan: Boolean): LogicalPlan = {
    relationDepth += 1
    try transformRelationAtDepth(rel, cachePlan)
    finally relationDepth -= 1
  }

  // How many relations are being transformed: 1 while the root relation of a request is, more
  // while an input of a relation is.
  private var relationDepth = 0

  /** Transforms the relations of `f` as the root relations of their own requests. */
  private def asRootRelations[T](f: => T): T = {
    val outerDepth = relationDepth
    relationDepth = 0
    try f
    finally relationDepth = outerDepth
  }

  private def transformRelationAtDepth(rel: proto.Relation, cachePlan: Boolean): LogicalPlan = {
    val transformUncached: proto.Relation => LogicalPlan = { rel =>
      val plan = rel.getRelTypeCase match {
        // DataFrame API
        case proto.Relation.RelTypeCase.SHOW_STRING => transformShowString(rel.getShowString)
        case proto.Relation.RelTypeCase.HTML_STRING => transformHtmlString(rel.getHtmlString)
        case proto.Relation.RelTypeCase.READ => transformReadRel(rel.getRead)
        case proto.Relation.RelTypeCase.RELATION_CHANGES =>
          transformRelationChanges(rel.getRelationChanges)
        case proto.Relation.RelTypeCase.PROJECT => transformProject(rel.getProject)
        case proto.Relation.RelTypeCase.FILTER => transformFilter(rel.getFilter)
        case proto.Relation.RelTypeCase.LIMIT => transformLimit(rel.getLimit)
        case proto.Relation.RelTypeCase.OFFSET => transformOffset(rel.getOffset)
        case proto.Relation.RelTypeCase.TAIL => transformTail(rel.getTail)
        case proto.Relation.RelTypeCase.JOIN => transformJoinOrJoinWith(rel.getJoin)
        case proto.Relation.RelTypeCase.AS_OF_JOIN => transformAsOfJoin(rel.getAsOfJoin)
        case proto.Relation.RelTypeCase.LATERAL_JOIN => transformLateralJoin(rel.getLateralJoin)
        case proto.Relation.RelTypeCase.NEAREST_BY_JOIN =>
          transformNearestByJoin(rel.getNearestByJoin)
        case proto.Relation.RelTypeCase.ZIP => transformZip(rel.getZip)
        case proto.Relation.RelTypeCase.DEDUPLICATE => transformDeduplicate(rel.getDeduplicate)
        case proto.Relation.RelTypeCase.SET_OP => transformSetOperation(rel.getSetOp)
        case proto.Relation.RelTypeCase.SORT => transformSort(rel.getSort)
        case proto.Relation.RelTypeCase.DROP => transformDrop(rel.getDrop)
        case proto.Relation.RelTypeCase.AGGREGATE => transformAggregate(rel.getAggregate)
        case proto.Relation.RelTypeCase.SQL => transformSql(rel.getSql)
        case proto.Relation.RelTypeCase.WITH_RELATIONS =>
          transformWithRelations(rel.getWithRelations)
        case proto.Relation.RelTypeCase.LOCAL_RELATION =>
          transformLocalRelation(rel.getLocalRelation)
        case proto.Relation.RelTypeCase.SAMPLE => transformSample(rel.getSample)
        case proto.Relation.RelTypeCase.RANGE => transformRange(rel.getRange)
        case proto.Relation.RelTypeCase.SUBQUERY_ALIAS =>
          transformSubqueryAlias(rel.getSubqueryAlias)
        case proto.Relation.RelTypeCase.REPARTITION => transformRepartition(rel.getRepartition)
        case proto.Relation.RelTypeCase.FILL_NA => transformNAFill(rel.getFillNa)
        case proto.Relation.RelTypeCase.DROP_NA => transformNADrop(rel.getDropNa)
        case proto.Relation.RelTypeCase.REPLACE => transformReplace(rel.getReplace)
        case proto.Relation.RelTypeCase.SUMMARY => transformStatSummary(rel.getSummary)
        case proto.Relation.RelTypeCase.DESCRIBE => transformStatDescribe(rel.getDescribe)
        case proto.Relation.RelTypeCase.COV => transformStatCov(rel.getCov)
        case proto.Relation.RelTypeCase.CORR => transformStatCorr(rel.getCorr)
        case proto.Relation.RelTypeCase.APPROX_QUANTILE =>
          transformStatApproxQuantile(rel.getApproxQuantile)
        case proto.Relation.RelTypeCase.CROSSTAB =>
          transformStatCrosstab(rel.getCrosstab)
        case proto.Relation.RelTypeCase.FREQ_ITEMS => transformStatFreqItems(rel.getFreqItems)
        case proto.Relation.RelTypeCase.SAMPLE_BY =>
          transformStatSampleBy(rel.getSampleBy)
        case proto.Relation.RelTypeCase.TO_SCHEMA => transformToSchema(rel.getToSchema)
        case proto.Relation.RelTypeCase.TO_DF =>
          transformToDF(rel.getToDf)
        case proto.Relation.RelTypeCase.WITH_COLUMNS_RENAMED =>
          transformWithColumnsRenamed(rel.getWithColumnsRenamed)
        case proto.Relation.RelTypeCase.WITH_COLUMNS => transformWithColumns(rel.getWithColumns)
        case proto.Relation.RelTypeCase.WITH_WATERMARK =>
          transformWithWatermark(rel.getWithWatermark)
        case proto.Relation.RelTypeCase.CACHED_LOCAL_RELATION =>
          transformCachedLocalRelation(rel.getCachedLocalRelation)
        case proto.Relation.RelTypeCase.CHUNKED_CACHED_LOCAL_RELATION =>
          transformChunkedCachedLocalRelation(rel.getChunkedCachedLocalRelation)
        case proto.Relation.RelTypeCase.HINT => transformHint(rel.getHint)
        case proto.Relation.RelTypeCase.UNPIVOT => transformUnpivot(rel.getUnpivot)
        case proto.Relation.RelTypeCase.BIN_BY => transformBinBy(rel.getBinBy)
        case proto.Relation.RelTypeCase.TRANSPOSE => transformTranspose(rel.getTranspose)
        case proto.Relation.RelTypeCase.UNRESOLVED_TABLE_VALUED_FUNCTION =>
          transformUnresolvedTableValuedFunction(rel.getUnresolvedTableValuedFunction)
        case proto.Relation.RelTypeCase.REPARTITION_BY_EXPRESSION =>
          transformRepartitionByExpression(rel.getRepartitionByExpression)
        case proto.Relation.RelTypeCase.MAP_PARTITIONS =>
          transformMapPartitions(rel.getMapPartitions)
        case proto.Relation.RelTypeCase.GROUP_MAP =>
          transformGroupMap(rel.getGroupMap)
        case proto.Relation.RelTypeCase.CO_GROUP_MAP =>
          transformCoGroupMap(rel.getCoGroupMap)
        case proto.Relation.RelTypeCase.APPLY_IN_PANDAS_WITH_STATE =>
          transformApplyInPandasWithState(rel.getApplyInPandasWithState)
        case proto.Relation.RelTypeCase.COMMON_INLINE_USER_DEFINED_TABLE_FUNCTION =>
          transformCommonInlineUserDefinedTableFunction(
            rel.getCommonInlineUserDefinedTableFunction)
        case proto.Relation.RelTypeCase.CACHED_REMOTE_RELATION =>
          transformCachedRemoteRelation(rel.getCachedRemoteRelation)
        case proto.Relation.RelTypeCase.COLLECT_METRICS =>
          transformCollectMetrics(rel.getCollectMetrics, rel.getCommon.getPlanId)
        case proto.Relation.RelTypeCase.PARSE => transformParse(rel.getParse)

        // Catalog API (internal-only)
        case proto.Relation.RelTypeCase.CATALOG => transformCatalog(rel.getCatalog)

        // ML Relation
        case proto.Relation.RelTypeCase.ML_RELATION =>
          MLHandler.transformMLRelation(rel.getMlRelation, sessionHolder).logicalPlan

        // Handle plugins for Spark Connect Relation types.
        case proto.Relation.RelTypeCase.EXTENSION =>
          transformRelationPlugin(rel.getExtension)

        case other =>
          throw InvalidInputErrors.invalidOneOfField(other, rel.getDescriptorForType)
      }
      if (rel.hasCommon && rel.getCommon.hasPlanId) {
        plan.setTagValue(LogicalPlan.PLAN_ID_TAG, rel.getCommon.getPlanId)
      }
      plan
    }
    val plan = pipelineFlow match {
      // The reads of a pipeline flow's relation are resolved against the pipeline, so its plans
      // neither come from nor go into the plan cache, which is shared by the session.
      case Some(flow) => flow.resolveReads(transformUncached(rel))
      case None => usePlanCacheUnlessCallsStaged(rel, cachePlan)(transformUncached)
    }

    if (executeHolderOpt.isDefined) {
      plan.foreachWithSubqueriesAndPruning(_.containsPattern(TreePattern.COLLECT_METRICS)) {
        case collectMetrics: CollectMetrics if !collectMetrics.child.isStreaming =>
          // TODO this might be too complex for no good reason. It might
          //  be easier to inspect the plan after it completes.
          val observation = session.observationManager.getOrNewObservation(
            collectMetrics.name,
            collectMetrics.dataframeId)
          executeHolder.addObservation(collectMetrics.name, observation)
        case _ =>
      }
    }
    plan
  }

  /**
   * Under `CallAnalysis.withoutExecution`, as for a Spark Connect EXPLAIN or PERSIST request,
   * transforming a relation stages a CALL instead of running it. A plan for which a CALL was
   * staged is not cached, so a later execution of the relation runs the CALL. Other plans are
   * cached as usual, so the SQL of a relation with references is not executed again. A plan from
   * the cache may have been transformed without staging, so its CALLs are staged in a copy.
   */
  private def usePlanCacheUnlessCallsStaged(rel: proto.Relation, cachePlan: Boolean)(
      transform: proto.Relation => LogicalPlan): LogicalPlan = {
    if (!CallAnalysis.executionSuppressed) {
      sessionHolder.usePlanCache(rel, cachePlan)(transform)
    } else {
      var transformed = false
      var stagedCall = false
      val plan = sessionHolder.usePlanCache(rel, cachePlan = false) { rel =>
        val (plan, staged) = CallAnalysis.trackingStagedCalls(transform(rel))
        transformed = true
        stagedCall = staged
        plan.get
      }
      if (!transformed) CallAnalysis.stageCalls(plan)
      else if (cachePlan && !stagedCall) sessionHolder.usePlanCache(rel, cachePlan)(_ => plan)
      else plan
    }
  }

  /**
   * Returns a DataFrame of `input`, the plan of the input of a transformation that builds a
   * DataFrame to compute its own plan. A CALL there would run as the root of that DataFrame,
   * though it is nested under the transformation, so it fails with NESTED_CALL instead, as a CALL
   * under another relation does.
   */
  private def inputDataFrame(input: LogicalPlan): Dataset[Row] =
    CallAnalysis.asNestedInput(Dataset.ofRows(session, input))

  /**
   * Returns `input`, the plan of the input of a transformation that runs a query over its input,
   * or caches it, when it is transformed. Fails if a pipeline flow's relation is transformed and
   * `input` reads a table of the pipeline: while the flow is analyzed, the table is a placeholder
   * without data, so the query would compute its result, such as the values of a pivot or an
   * inferred schema, from no data, and a cached input would outlive the analysis.
   */
  private def queriedInput(
      input: LogicalPlan,
      subCondition: String,
      parameters: Map[String, String] = Map.empty): LogicalPlan = {
    if (pipelineFlow.isDefined) {
      FlowAnalysis.pipelineTableRead(input).foreach { table =>
        throw new AnalysisException(
          s"PIPELINE_DATASET_QUERIED_DURING_FLOW_ANALYSIS.$subCondition",
          parameters + ("datasetIdentifier" -> table.quotedString))
      }
    }
    input
  }

  private def transformRelationPlugin(extension: ProtoAny): LogicalPlan = {
    SparkConnectPluginRegistry.relationRegistry
      // Lazily traverse the collection.
      .view
      // Apply the transformation.
      .map(p => p.transform(extension.toByteArray, this))
      // Find the first non-empty transformation or throw.
      .find(_.isPresent)
      .getOrElse(throw InvalidInputErrors.noHandlerFoundForExtension(extension.getTypeUrl))
      .get()
  }

  private def transformCatalog(catalog: proto.Catalog): LogicalPlan = {
    catalog.getCatTypeCase match {
      case proto.Catalog.CatTypeCase.CURRENT_DATABASE => transformCurrentDatabase()
      case proto.Catalog.CatTypeCase.SET_CURRENT_DATABASE =>
        transformSetCurrentDatabase(catalog.getSetCurrentDatabase)
      case proto.Catalog.CatTypeCase.LIST_DATABASES =>
        transformListDatabases(catalog.getListDatabases)
      case proto.Catalog.CatTypeCase.LIST_TABLES => transformListTables(catalog.getListTables)
      case proto.Catalog.CatTypeCase.LIST_FUNCTIONS =>
        transformListFunctions(catalog.getListFunctions)
      case proto.Catalog.CatTypeCase.LIST_COLUMNS => transformListColumns(catalog.getListColumns)
      case proto.Catalog.CatTypeCase.GET_DATABASE => transformGetDatabase(catalog.getGetDatabase)
      case proto.Catalog.CatTypeCase.GET_TABLE => transformGetTable(catalog.getGetTable)
      case proto.Catalog.CatTypeCase.GET_FUNCTION => transformGetFunction(catalog.getGetFunction)
      case proto.Catalog.CatTypeCase.DATABASE_EXISTS =>
        transformDatabaseExists(catalog.getDatabaseExists)
      case proto.Catalog.CatTypeCase.TABLE_EXISTS => transformTableExists(catalog.getTableExists)
      case proto.Catalog.CatTypeCase.FUNCTION_EXISTS =>
        transformFunctionExists(catalog.getFunctionExists)
      case proto.Catalog.CatTypeCase.CREATE_EXTERNAL_TABLE =>
        transformCreateExternalTable(catalog.getCreateExternalTable)
      case proto.Catalog.CatTypeCase.CREATE_TABLE => transformCreateTable(catalog.getCreateTable)
      case proto.Catalog.CatTypeCase.DROP_TEMP_VIEW =>
        transformDropTempView(catalog.getDropTempView)
      case proto.Catalog.CatTypeCase.DROP_GLOBAL_TEMP_VIEW =>
        transformDropGlobalTempView(catalog.getDropGlobalTempView)
      case proto.Catalog.CatTypeCase.RECOVER_PARTITIONS =>
        transformRecoverPartitions(catalog.getRecoverPartitions)
      case proto.Catalog.CatTypeCase.IS_CACHED => transformIsCached(catalog.getIsCached)
      case proto.Catalog.CatTypeCase.CACHE_TABLE => transformCacheTable(catalog.getCacheTable)
      case proto.Catalog.CatTypeCase.UNCACHE_TABLE =>
        transformUncacheTable(catalog.getUncacheTable)
      case proto.Catalog.CatTypeCase.CLEAR_CACHE => transformClearCache()
      case proto.Catalog.CatTypeCase.REFRESH_TABLE =>
        transformRefreshTable(catalog.getRefreshTable)
      case proto.Catalog.CatTypeCase.REFRESH_BY_PATH =>
        transformRefreshByPath(catalog.getRefreshByPath)
      case proto.Catalog.CatTypeCase.CURRENT_CATALOG =>
        transformCurrentCatalog()
      case proto.Catalog.CatTypeCase.SET_CURRENT_CATALOG =>
        transformSetCurrentCatalog(catalog.getSetCurrentCatalog)
      case proto.Catalog.CatTypeCase.LIST_CATALOGS =>
        transformListCatalogs(catalog.getListCatalogs)
      case proto.Catalog.CatTypeCase.DROP_TABLE => transformDropTable(catalog.getDropTable)
      case proto.Catalog.CatTypeCase.DROP_VIEW => transformDropView(catalog.getDropView)
      case proto.Catalog.CatTypeCase.CREATE_DATABASE =>
        transformCreateDatabase(catalog.getCreateDatabase)
      case proto.Catalog.CatTypeCase.DROP_DATABASE =>
        transformDropDatabase(catalog.getDropDatabase)
      case proto.Catalog.CatTypeCase.LIST_PARTITIONS =>
        transformListPartitions(catalog.getListPartitions)
      case proto.Catalog.CatTypeCase.LIST_VIEWS => transformListViews(catalog.getListViews)
      case proto.Catalog.CatTypeCase.GET_TABLE_PROPERTIES =>
        transformGetTableProperties(catalog.getGetTableProperties)
      case proto.Catalog.CatTypeCase.GET_CREATE_TABLE_STRING =>
        transformGetCreateTableString(catalog.getGetCreateTableString)
      case proto.Catalog.CatTypeCase.TRUNCATE_TABLE =>
        transformTruncateTable(catalog.getTruncateTable)
      case proto.Catalog.CatTypeCase.ANALYZE_TABLE =>
        transformAnalyzeTable(catalog.getAnalyzeTable)
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, catalog.getDescriptorForType)
    }
  }

  private def transformShowString(rel: proto.ShowString): LogicalPlan = {
    val showString = inputDataFrame(
      queriedInput(transformRelation(rel.getInput), "QUERY", Map("operation" -> "showString")))
      .showString(rel.getNumRows, rel.getTruncate, rel.getVertical)
    LocalRelation.fromProduct(
      output = AttributeReference("show_string", StringType, false)() :: Nil,
      data = Tuple1.apply(showString) :: Nil)
  }

  private def transformHtmlString(rel: proto.HtmlString): LogicalPlan = {
    val htmlString = inputDataFrame(
      queriedInput(transformRelation(rel.getInput), "QUERY", Map("operation" -> "htmlString")))
      .htmlString(rel.getNumRows, rel.getTruncate)
    LocalRelation.fromProduct(
      output = AttributeReference("html_string", StringType, false)() :: Nil,
      data = Tuple1.apply(htmlString) :: Nil)
  }

  private def transformSql(sql: proto.SQL): LogicalPlan = {
    val parameterContext = buildParameterContext(sql)
    val plan = parameterContext match {
      case Some(ctx) =>
        // Use parsePlanWithParameters for proper position mapping
        parser.parsePlanWithParameters(sql.getQuery, ctx)
      case None =>
        // No parameters - use regular parsing
        parser.parsePlan(sql.getQuery)
    }
    // Under `CallAnalysis.withoutExecution`, a CALL is staged where the SQL is parsed, so that a
    // transform that analyzes it, as for a reference of a relation with references, accepts a
    // CALL that is not the root of its plan, as EXPLAIN does.
    if (CallAnalysis.executionSuppressed) CallAnalysis.stageCalls(plan) else plan
  }

  /**
   * Build a ParameterContext from the protobuf SQL message. Returns None if no parameters are
   * present. Resolves and validates parameter expressions to ensure they are all Literals.
   */
  private def buildParameterContext(sql: proto.SQL): Option[ParameterContext] = {
    val args = sql.getArgsMap
    val namedArguments = sql.getNamedArgumentsMap
    val posArgs = sql.getPosArgsList
    val posArguments = sql.getPosArgumentsList

    if (!namedArguments.isEmpty) {
      // Use named arguments (expressions) - resolve and validate
      val paramMap = namedArguments.asScala.toMap.transform((_, v) => transformExpression(v))
      val resolvedParams = session.resolveAndValidateParameters(paramMap)
      Some(NamedParameterContext(resolvedParams))
    } else if (!posArguments.isEmpty) {
      // Use positional arguments (expressions) - resolve and validate
      val paramList = posArguments.asScala.map(transformExpression).toSeq
      val paramMap = paramList.zipWithIndex.map { case (expr, idx) =>
        s"_pos_$idx" -> expr
      }.toMap
      val resolvedParams = session.resolveAndValidateParameters(paramMap)
      // Look up by the positional key instead of relying on `resolvedParams.values`:
      // the map does not preserve insertion order for 5+ entries.
      Some(PositionalParameterContext(paramList.indices.map(idx => resolvedParams(s"_pos_$idx"))))
    } else if (!args.isEmpty) {
      // Use named arguments (literals) - already resolved
      val paramMap = args.asScala.toMap.transform((_, v) => transformLiteral(v))
      Some(NamedParameterContext(paramMap))
    } else if (!posArgs.isEmpty) {
      // Use positional arguments (literals) - already resolved
      val paramList = posArgs.asScala.map(transformLiteral).toSeq
      Some(PositionalParameterContext(paramList))
    } else {
      // No parameters
      None
    }
  }

  private def transformSqlWithRefs(query: proto.WithRelations): LogicalPlan = {
    if (!isValidSQLWithRefs(query)) {
      throw InvalidInputErrors.invalidSQLWithReferences(query)
    }
    if (pipelineFlow.isDefined) {
      val cteRelations = query.getReferencesList.asScala.map { ref =>
        val alias = ref.getSubqueryAlias.getAlias
        UnresolvedCTERelation(
          alias,
          SubqueryAlias(alias, transformRelation(ref.getSubqueryAlias.getInput)))
      }
      UnresolvedWith(transformSql(query.getRoot.getSql), cteRelations.toSeq)
    } else {
      executeSQLWithRefs(query).logicalPlan
    }
  }

  private def transformSubqueryAlias(alias: proto.SubqueryAlias): LogicalPlan = {
    val aliasIdentifier =
      if (alias.getQualifierCount > 0) {
        AliasIdentifier.apply(alias.getAlias, alias.getQualifierList.asScala.toSeq)
      } else {
        AliasIdentifier.apply(alias.getAlias)
      }
    SubqueryAlias(aliasIdentifier, transformRelation(alias.getInput))
  }

  /**
   * All fields of [[proto.Sample]] are optional. However, given those are proto primitive types,
   * we cannot differentiate if the field is not or set when the field's value equals to the type
   * default value. In the future if this ever become a problem, one solution could be that to
   * wrap such fields into proto messages.
   */
  private def transformSample(rel: proto.Sample): LogicalPlan = {
    val plan = if (rel.getDeterministicOrder) {
      val inputPlan = transformRelation(rel.getInput)
      val input = inputDataFrame(inputPlan)

      // It is possible that the underlying dataframe doesn't guarantee the ordering of rows in its
      // constituent partitions each time a split is materialized which could result in
      // overlapping splits. To prevent this, we explicitly sort each input partition to make the
      // ordering deterministic. Note that MapTypes cannot be sorted and are explicitly pruned out
      // from the sort order.
      val sortOrder = input.logicalPlan.output
        .filter(attr => RowOrdering.isOrderable(attr.dataType))
        .map(SortOrder(_, Ascending))
      if (sortOrder.nonEmpty) {
        Sort(sortOrder, global = false, input.logicalPlan)
      } else {
        // Without an orderable column, the input is cached to make its order deterministic.
        queriedInput(inputPlan, "SAMPLE_WITHOUT_ORDERABLE_COLUMN")
        input.cache()
        input.logicalPlan
      }
    } else {
      transformRelation(rel.getInput)
    }

    Sample(
      rel.getLowerBound,
      rel.getUpperBound,
      rel.getWithReplacement,
      if (rel.hasSeed) Some(rel.getSeed) else None,
      plan)
  }

  private def transformRepartition(rel: proto.Repartition): LogicalPlan = {
    logical.Repartition(rel.getNumPartitions, rel.getShuffle, transformRelation(rel.getInput))
  }

  private def transformRange(rel: proto.Range): LogicalPlan = {
    val start = rel.getStart
    val end = rel.getEnd
    val step = rel.getStep
    val numPartitions = if (rel.hasNumPartitions) {
      rel.getNumPartitions
    } else {
      session.leafNodeDefaultParallelism
    }
    logical.Range(start, end, step, numPartitions)
  }

  private def transformNAFill(rel: proto.NAFill): LogicalPlan = {
    if (rel.getValuesCount == 0) {
      throw InvalidInputErrors.naFillValuesEmpty()
    }
    if (rel.getValuesCount > 1 && rel.getValuesCount != rel.getColsCount) {
      throw InvalidInputErrors.naFillValuesLengthMismatch()
    }

    val dataset = inputDataFrame(transformRelation(rel.getInput))

    val cols = rel.getColsList.asScala.toArray
    val values = rel.getValuesList.asScala.toArray
    if (values.length == 1) {
      val value = LiteralValueProtoConverter.toScalaValue(values.head)
      val columns = if (cols.nonEmpty) Some(cols.toImmutableArraySeq) else None
      dataset.na.fillValue(value, columns).logicalPlan
    } else {
      val valueMap = mutable.Map.empty[String, Any]
      cols.zip(values).foreach { case (col, value) =>
        valueMap.update(col, LiteralValueProtoConverter.toScalaValue(value))
      }
      dataset.na.fill(valueMap = valueMap.toMap).logicalPlan
    }
  }

  private def transformNADrop(rel: proto.NADrop): LogicalPlan = {
    val dataset = inputDataFrame(transformRelation(rel.getInput))

    val cols = rel.getColsList.asScala.toArray

    (cols.nonEmpty, rel.hasMinNonNulls) match {
      case (true, true) =>
        dataset.na.drop(minNonNulls = rel.getMinNonNulls, cols = cols).logicalPlan
      case (true, false) =>
        dataset.na.drop(cols = cols).logicalPlan
      case (false, true) =>
        dataset.na.drop(minNonNulls = rel.getMinNonNulls).logicalPlan
      case (false, false) =>
        dataset.na.drop().logicalPlan
    }
  }

  private def transformReplace(rel: proto.NAReplace): LogicalPlan = {
    val replacement = mutable.Map.empty[Any, Any]
    rel.getReplacementsList.asScala.foreach { replace =>
      replacement.update(
        LiteralValueProtoConverter.toScalaValue(replace.getOldValue),
        LiteralValueProtoConverter.toScalaValue(replace.getNewValue))
    }

    if (rel.getColsCount == 0) {
      inputDataFrame(transformRelation(rel.getInput)).na
        .replace("*", replacement.toMap)
        .logicalPlan
    } else {
      inputDataFrame(transformRelation(rel.getInput)).na
        .replace(rel.getColsList.asScala.toSeq, replacement.toMap)
        .logicalPlan
    }
  }

  private def transformStatSummary(rel: proto.StatSummary): LogicalPlan = {
    inputDataFrame(transformRelation(rel.getInput))
      .summary(rel.getStatisticsList.asScala.toSeq: _*)
      .logicalPlan
  }

  private def transformStatDescribe(rel: proto.StatDescribe): LogicalPlan = {
    inputDataFrame(transformRelation(rel.getInput))
      .describe(rel.getColsList.asScala.toSeq: _*)
      .logicalPlan
  }

  private def transformStatCov(rel: proto.StatCov): LogicalPlan = {
    val df = inputDataFrame(transformRelation(rel.getInput))
    StatFunctions
      .calculateCovImpl(df, Seq(rel.getCol1, rel.getCol2))
      .logicalPlan
  }

  private def transformStatCorr(rel: proto.StatCorr): LogicalPlan = {
    val df = inputDataFrame(transformRelation(rel.getInput))
    if (rel.hasMethod) {
      StatFunctions
        .calculateCorrImpl(df, Seq(rel.getCol1, rel.getCol2), rel.getMethod)
        .logicalPlan
    } else {
      StatFunctions
        .calculateCorrImpl(df, Seq(rel.getCol1, rel.getCol2))
        .logicalPlan
    }
  }

  private def transformStatApproxQuantile(rel: proto.StatApproxQuantile): LogicalPlan = {
    val cols = rel.getColsList.asScala.toArray
    val probabilities = rel.getProbabilitiesList.asScala.map(_.doubleValue()).toArray
    val approxQuantile = inputDataFrame(
      queriedInput(
        transformRelation(rel.getInput),
        "QUERY",
        Map("operation" -> "approxQuantile"))).stat
      .approxQuantile(cols, probabilities, rel.getRelativeError)
    LocalRelation.fromProduct(
      output =
        AttributeReference("approx_quantile", ArrayType(ArrayType(DoubleType)), false)() :: Nil,
      data = Tuple1.apply(approxQuantile) :: Nil)
  }

  private def transformStatCrosstab(rel: proto.StatCrosstab): LogicalPlan = {
    // A crosstab pivots without values.
    inputDataFrame(
      queriedInput(transformRelation(rel.getInput), "QUERY", Map("operation" -> "crosstab"))).stat
      .crosstab(rel.getCol1, rel.getCol2)
      .logicalPlan
  }

  private def transformStatFreqItems(rel: proto.StatFreqItems): LogicalPlan = {
    val cols = rel.getColsList.asScala.toSeq
    val df = inputDataFrame(transformRelation(rel.getInput))
    if (rel.hasSupport) {
      df.stat.freqItems(cols, rel.getSupport).logicalPlan
    } else {
      df.stat.freqItems(cols).logicalPlan
    }
  }

  private def transformStatSampleBy(rel: proto.StatSampleBy): LogicalPlan = {
    val fractions = rel.getFractionsList.asScala.map { protoFraction =>
      val stratum = transformLiteral(protoFraction.getStratum) match {
        case Literal(s, StringType) if s != null => s.toString
        case literal => literal.value
      }
      (stratum, protoFraction.getFraction)
    }

    inputDataFrame(transformRelation(rel.getInput)).stat
      .sampleBy(
        col = Column(transformExpression(rel.getCol)),
        fractions = fractions.toMap,
        seed = if (rel.hasSeed) rel.getSeed else Utils.random.nextLong)
      .logicalPlan
  }

  private def transformToSchema(rel: proto.ToSchema): LogicalPlan = {
    val schema = transformDataType(rel.getSchema)
    assertPlan(schema.isInstanceOf[StructType])

    inputDataFrame(transformRelation(rel.getInput))
      .to(schema.asInstanceOf[StructType])
      .logicalPlan
  }

  private def transformToDF(rel: proto.ToDF): LogicalPlan = {
    UnresolvedSubqueryColumnAliases(
      rel.getColumnNamesList.asScala.toSeq,
      transformRelation(rel.getInput))
  }

  private def transformMapPartitions(rel: proto.MapPartitions): LogicalPlan = {
    val baseRel = transformRelation(rel.getInput)
    val commonUdf = rel.getFunc
    commonUdf.getFunctionCase match {
      case proto.CommonInlineUserDefinedFunction.FunctionCase.SCALAR_SCALA_UDF =>
        val analyzed = session.sessionState.executePlan(baseRel).analyzed
        transformTypedMapPartitions(commonUdf, analyzed)
      case proto.CommonInlineUserDefinedFunction.FunctionCase.PYTHON_UDF =>
        val pythonUdf = transformPythonUDF(commonUdf)
        val isBarrier = if (rel.hasIsBarrier) rel.getIsBarrier else false
        val profile = if (rel.hasProfileId) {
          val profileId = rel.getProfileId
          Some(session.sparkContext.resourceProfileManager.resourceProfileFromId(profileId))
        } else {
          None
        }
        pythonUdf.evalType match {
          case PythonEvalType.SQL_MAP_PANDAS_ITER_UDF =>
            logical.MapInPandas(
              pythonUdf,
              DataTypeUtils.toAttributes(pythonUdf.dataType.asInstanceOf[StructType]),
              baseRel,
              isBarrier,
              profile)
          case PythonEvalType.SQL_MAP_ARROW_ITER_UDF =>
            logical.MapInArrow(
              pythonUdf,
              DataTypeUtils.toAttributes(pythonUdf.dataType.asInstanceOf[StructType]),
              baseRel,
              isBarrier,
              profile)
          case _ =>
            throw InvalidInputErrors.functionEvalTypeNotSupported(pythonUdf.evalType)
        }
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, commonUdf.getDescriptorForType)
    }
  }

  private def generateObjAttr[T](enc: ExpressionEncoder[T]): Attribute = {
    val dataType = enc.deserializer.dataType
    val nullable = !enc.clsTag.runtimeClass.isPrimitive
    AttributeReference("obj", dataType, nullable)()
  }

  private def transformTypedMapPartitions(
      fun: proto.CommonInlineUserDefinedFunction,
      child: LogicalPlan): LogicalPlan = {
    val udf = TypedScalaUdf(fun, Some(child.output))
    val deserialized = DeserializeToObject(udf.inputDeserializer(), udf.inputObjAttr, child)
    val mapped = MapPartitions(
      udf.function.asInstanceOf[Iterator[Any] => Iterator[Any]],
      udf.outputObjAttr,
      deserialized)
    SerializeFromObject(udf.outputNamedExpression, mapped)
  }

  private def transformGroupMap(rel: proto.GroupMap): LogicalPlan = {
    val commonUdf = rel.getFunc
    commonUdf.getFunctionCase match {
      case proto.CommonInlineUserDefinedFunction.FunctionCase.SCALAR_SCALA_UDF =>
        transformTypedGroupMap(rel, commonUdf)

      case proto.CommonInlineUserDefinedFunction.FunctionCase.PYTHON_UDF =>
        val pythonUdf = transformPythonUDF(commonUdf)
        val cols =
          rel.getGroupingExpressionsList.asScala.toSeq.map(expr =>
            Column(transformExpression(expr)))
        val group = inputDataFrame(transformRelation(rel.getInput))
          .groupBy(cols: _*)

        pythonUdf.evalType match {
          case PythonEvalType.SQL_GROUPED_MAP_PANDAS_UDF |
              PythonEvalType.SQL_GROUPED_MAP_PANDAS_ITER_UDF =>
            group.flatMapGroupsInPandas(Column(pythonUdf)).logicalPlan

          case PythonEvalType.SQL_GROUPED_MAP_ARROW_UDF |
              PythonEvalType.SQL_GROUPED_MAP_ARROW_ITER_UDF =>
            group.flatMapGroupsInArrow(Column(pythonUdf)).logicalPlan

          case PythonEvalType.SQL_TRANSFORM_WITH_STATE_PANDAS_UDF |
              PythonEvalType.SQL_TRANSFORM_WITH_STATE_PANDAS_INIT_STATE_UDF =>
            transformTransformWithStateInPySpark(pythonUdf, group, rel, usePandas = true)

          case PythonEvalType.SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_UDF |
              PythonEvalType.SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_INIT_STATE_UDF =>
            transformTransformWithStateInPySpark(pythonUdf, group, rel, usePandas = false)

          case _ =>
            throw InvalidInputErrors.functionEvalTypeNotSupported(pythonUdf.evalType)
        }

      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, commonUdf.getDescriptorForType)
    }
  }

  private def transformTypedGroupMap(
      rel: proto.GroupMap,
      commonUdf: proto.CommonInlineUserDefinedFunction): LogicalPlan = {
    val unpackedUdf = unpackUdf(commonUdf)
    val udf = TypedScalaUdf(unpackedUdf, None)
    val ds = UntypedKeyValueGroupedDataset(
      rel.getInput,
      rel.getGroupingExpressionsList,
      rel.getSortingExpressionsList)

    if (rel.hasTransformWithStateInfo) {
      val hasInitialState = !rel.getInitialGroupingExpressionsList.isEmpty && rel.hasInitialInput

      val twsInfo = rel.getTransformWithStateInfo
      val keyDeserializer = udf.inputDeserializer(ds.groupingAttributes)
      val outputAttr = udf.outputObjAttr

      val timeMode = TimeModes(twsInfo.getTimeMode)
      val outputMode = InternalOutputModes(rel.getOutputMode)

      val twsNode = if (hasInitialState) {
        val statefulProcessor = unpackedUdf.function
          .asInstanceOf[StatefulProcessorWithInitialState[Any, Any, Any, Any]]
        val initDs = UntypedKeyValueGroupedDataset(
          rel.getInitialInput,
          rel.getInitialGroupingExpressionsList,
          rel.getSortingExpressionsList)
        new TransformWithState(
          keyDeserializer,
          ds.valueDeserializer,
          ds.groupingAttributes,
          ds.dataAttributes,
          statefulProcessor,
          timeMode,
          outputMode,
          udf.inEnc.asInstanceOf[ExpressionEncoder[Any]],
          outputAttr,
          ds.analyzed,
          hasInitialState,
          initDs.groupingAttributes,
          initDs.dataAttributes,
          initDs.valueDeserializer,
          initDs.analyzed)
      } else {
        val statefulProcessor =
          unpackedUdf.function.asInstanceOf[StatefulProcessor[Any, Any, Any]]
        new TransformWithState(
          keyDeserializer,
          ds.valueDeserializer,
          ds.groupingAttributes,
          ds.dataAttributes,
          statefulProcessor,
          timeMode,
          outputMode,
          udf.inEnc.asInstanceOf[ExpressionEncoder[Any]],
          outputAttr,
          ds.analyzed,
          hasInitialState,
          ds.groupingAttributes,
          ds.dataAttributes,
          keyDeserializer,
          LocalRelation(ds.vEncoder.schema))
      }
      val serializedPlan = SerializeFromObject(udf.outputNamedExpression, twsNode)

      if (twsInfo.hasEventTimeColumnName) {
        val eventTimeWrappedPlan = UpdateEventTimeWatermarkColumn(
          UnresolvedAttribute(twsInfo.getEventTimeColumnName),
          None,
          serializedPlan)
        eventTimeWrappedPlan
      } else {
        serializedPlan
      }
    } else if (rel.hasIsMapGroupsWithState) {
      val hasInitialState = !rel.getInitialGroupingExpressionsList.isEmpty && rel.hasInitialInput
      val initialDs = if (hasInitialState) {
        UntypedKeyValueGroupedDataset(
          rel.getInitialInput,
          rel.getInitialGroupingExpressionsList,
          rel.getSortingExpressionsList)
      } else {
        UntypedKeyValueGroupedDataset(
          rel.getInput,
          rel.getGroupingExpressionsList,
          rel.getSortingExpressionsList)
      }
      val timeoutConf = if (!rel.hasTimeoutConf) {
        GroupStateTimeout.NoTimeout
      } else {
        groupStateTimeoutFromString(rel.getTimeoutConf)
      }
      val outputMode = if (!rel.hasOutputMode) {
        OutputMode.Update
      } else {
        InternalOutputModes(rel.getOutputMode)
      }

      val stateSchema = DataTypeProtoConverter.toCatalystType(rel.getStateSchema) match {
        case s: StructType => s
        case other =>
          throw InvalidInputErrors.invalidSchemaTypeNonStruct(other)
      }
      val stateEncoder = TypedScalaUdf.encoderFor(
        // the state agnostic encoder is the second element in the input encoders.
        unpackedUdf.inputEncoders.tail.head,
        "state",
        Some(DataTypeUtils.toAttributes(stateSchema)))

      val flatMapGroupsWithState = if (hasInitialState) {
        new FlatMapGroupsWithState(
          udf.function
            .asInstanceOf[(Any, Iterator[Any], LogicalGroupState[Any]) => Iterator[Any]],
          udf.inputDeserializer(ds.groupingAttributes),
          ds.valueDeserializer,
          ds.groupingAttributes,
          ds.dataAttributes,
          udf.outputObjAttr,
          stateEncoder.asInstanceOf[ExpressionEncoder[Any]],
          outputMode,
          rel.getIsMapGroupsWithState,
          timeoutConf,
          hasInitialState,
          initialDs.groupingAttributes,
          initialDs.dataAttributes,
          initialDs.valueDeserializer,
          initialDs.analyzed,
          ds.analyzed)
      } else {
        new FlatMapGroupsWithState(
          udf.function
            .asInstanceOf[(Any, Iterator[Any], LogicalGroupState[Any]) => Iterator[Any]],
          udf.inputDeserializer(ds.groupingAttributes),
          ds.valueDeserializer,
          ds.groupingAttributes,
          ds.dataAttributes,
          udf.outputObjAttr,
          stateEncoder.asInstanceOf[ExpressionEncoder[Any]],
          outputMode,
          rel.getIsMapGroupsWithState,
          timeoutConf,
          hasInitialState,
          ds.groupingAttributes,
          ds.dataAttributes,
          udf.inputDeserializer(ds.groupingAttributes),
          LocalRelation(initialDs.vEncoder.schema), // empty data set
          ds.analyzed)
      }
      SerializeFromObject(udf.outputNamedExpression, flatMapGroupsWithState)
    } else {
      val mapped = new MapGroups(
        udf.function.asInstanceOf[(Any, Iterator[Any]) => IterableOnce[Any]],
        udf.inputDeserializer(ds.groupingAttributes),
        ds.valueDeserializer,
        ds.groupingAttributes,
        ds.dataAttributes,
        ds.sortOrder,
        udf.outputObjAttr,
        ds.analyzed)
      SerializeFromObject(udf.outputNamedExpression, mapped)
    }
  }

  private def transformCoGroupMap(rel: proto.CoGroupMap): LogicalPlan = {
    val commonUdf = rel.getFunc
    commonUdf.getFunctionCase match {
      case proto.CommonInlineUserDefinedFunction.FunctionCase.SCALAR_SCALA_UDF =>
        transformTypedCoGroupMap(rel, commonUdf)

      case proto.CommonInlineUserDefinedFunction.FunctionCase.PYTHON_UDF =>
        val inputCols =
          rel.getInputGroupingExpressionsList.asScala.toSeq.map(expr =>
            Column(transformExpression(expr)))
        val otherCols =
          rel.getOtherGroupingExpressionsList.asScala.toSeq.map(expr =>
            Column(transformExpression(expr)))

        val input = inputDataFrame(transformRelation(rel.getInput))
          .groupBy(inputCols: _*)
        val other = inputDataFrame(transformRelation(rel.getOther))
          .groupBy(otherCols: _*)

        val pythonUdf = createUserDefinedPythonFunction(commonUdf)
          .builder(input.df.logicalPlan.output ++ other.df.logicalPlan.output)
          .asInstanceOf[PythonUDF]

        pythonUdf.evalType match {
          case PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF =>
            input.flatMapCoGroupsInPandas(other, Column(pythonUdf)).logicalPlan

          case PythonEvalType.SQL_COGROUPED_MAP_ARROW_UDF =>
            input.flatMapCoGroupsInArrow(other, Column(pythonUdf)).logicalPlan

          case _ =>
            throw InvalidInputErrors.functionEvalTypeNotSupported(pythonUdf.evalType)
        }

      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, commonUdf.getDescriptorForType)
    }
  }

  private def transformTypedCoGroupMap(
      rel: proto.CoGroupMap,
      commonUdf: proto.CommonInlineUserDefinedFunction): LogicalPlan = {
    val udf = TypedScalaUdf(commonUdf)
    val left = UntypedKeyValueGroupedDataset(
      rel.getInput,
      rel.getInputGroupingExpressionsList,
      rel.getInputSortingExpressionsList)
    val right = UntypedKeyValueGroupedDataset(
      rel.getOther,
      rel.getOtherGroupingExpressionsList,
      rel.getOtherSortingExpressionsList)

    val mapped = CoGroup(
      udf.function.asInstanceOf[(Any, Iterator[Any], Iterator[Any]) => IterableOnce[Any]],
      // The `leftGroup` and `rightGroup` are guaranteed te be of same schema, so it's safe to
      // resolve the `keyDeserializer` based on either of them, here we pick the left one.
      udf.inputDeserializer(left.groupingAttributes),
      left.valueDeserializer,
      right.valueDeserializer,
      left.groupingAttributes,
      right.groupingAttributes,
      left.dataAttributes,
      right.dataAttributes,
      left.sortOrder,
      right.sortOrder,
      udf.outputObjAttr,
      left.analyzed,
      right.analyzed)
    SerializeFromObject(udf.outputNamedExpression, mapped)
  }

  /**
   * This is the untyped version of [[org.apache.spark.sql.KeyValueGroupedDataset]].
   */
  private case class UntypedKeyValueGroupedDataset(
      kEncoder: ExpressionEncoder[_],
      vEncoder: ExpressionEncoder[_],
      analyzed: LogicalPlan,
      analyzedData: LogicalPlan,
      groupingAttributes: Seq[Attribute],
      sortOrder: Seq[SortOrder]) {
    val dataAttributes: Seq[Attribute] = analyzedData.output
    val valueDeserializer: Expression =
      UnresolvedDeserializer(vEncoder.deserializer, dataAttributes)
  }

  private object UntypedKeyValueGroupedDataset {
    def apply(
        input: proto.Relation,
        groupingExprs: java.util.List[proto.Expression],
        sortingExprs: java.util.List[proto.Expression]): UntypedKeyValueGroupedDataset = {

      // Compute sort order
      val sortExprs =
        sortingExprs.asScala.toSeq.map(expr => transformExpression(expr))
      val sortOrder: Seq[SortOrder] = MapGroups.sortOrder(sortExprs)

      apply(transformRelation(input), groupingExprs, sortOrder)
    }

    def apply(
        logicalPlan: LogicalPlan,
        groupingExprs: java.util.List[proto.Expression],
        sortOrder: Seq[SortOrder]): UntypedKeyValueGroupedDataset = {
      // If created via ds#groupByKey, then there should be only one groupingFunc.
      // If created via relationalGroupedDS#as, then we are expecting a dummy groupingFuc
      // (for types) + groupingExprs
      if (groupingExprs.size() == 1) {
        createFromGroupByKeyFunc(logicalPlan, groupingExprs, sortOrder)
      } else if (groupingExprs.size() > 1) {
        createFromRelationalDataset(logicalPlan, groupingExprs, sortOrder)
      } else {
        throw InvalidInputErrors.groupingExpressionAbsentForKeyValueGroupedDataset()
      }
    }

    private def createFromRelationalDataset(
        logicalPlan: LogicalPlan,
        groupingExprs: java.util.List[proto.Expression],
        sortOrder: Seq[SortOrder]): UntypedKeyValueGroupedDataset = {
      val analyzed = session.sessionState.executePlan(logicalPlan).analyzed

      assertPlan(!groupingExprs.isEmpty)
      val dummyFunc = TypedScalaUdf(groupingExprs.get(0), None)
      val groupExprs = groupingExprs.asScala.toSeq.drop(1).map(expr => transformExpression(expr))

      val (qe, aliasedGroupings) =
        RelationalGroupedDataset.handleGroupingExpression(analyzed, session, groupExprs)

      UntypedKeyValueGroupedDataset(
        dummyFunc.outEnc,
        dummyFunc.inEnc,
        qe.analyzed,
        analyzed,
        aliasedGroupings,
        sortOrder)
    }

    private def createFromGroupByKeyFunc(
        logicalPlan: LogicalPlan,
        groupingExprs: java.util.List[proto.Expression],
        sortOrder: Seq[SortOrder]): UntypedKeyValueGroupedDataset = {
      val analyzed = session.sessionState.executePlan(logicalPlan).analyzed

      assertPlan(groupingExprs.size() == 1)
      val groupFunc =
        TypedScalaUdf(groupingExprs.get(0), Some(analyzed.output), Some("Dataset.groupByKey"))
      val vEnc = groupFunc.inEnc
      val kEnc = groupFunc.outEnc

      val withGroupingKey = AppendColumns(groupFunc.function, vEnc, kEnc, analyzed)
      // The input logical plan of KeyValueGroupedDataset need to be executed and analyzed
      val withGroupingKeyAnalyzed = session.sessionState.executePlan(withGroupingKey).analyzed

      UntypedKeyValueGroupedDataset(
        kEnc,
        vEnc,
        withGroupingKeyAnalyzed,
        analyzed,
        withGroupingKey.newColumns,
        sortOrder)
    }
  }

  /**
   * The UDF used in typed APIs, where the input column is absent.
   */
  private case class TypedScalaUdf(
      function: AnyRef,
      funcOutEnc: AgnosticEncoder[_],
      funcInEnc: AgnosticEncoder[_],
      inputAttrs: Option[Seq[Attribute]]) {
    import TypedScalaUdf.encoderFor
    def outputNamedExpression: Seq[NamedExpression] = outEnc.namedExpressions
    def inputDeserializer(inputAttributes: Seq[Attribute] = Nil): Expression =
      UnresolvedDeserializer(inEnc.deserializer, inputAttributes)

    def outEnc: ExpressionEncoder[_] = encoderFor(funcOutEnc, "output", inputAttrs)
    def outputObjAttr: Attribute = generateObjAttr(outEnc)
    def inEnc: ExpressionEncoder[_] = encoderFor(funcInEnc, "input", inputAttrs)
    def inputObjAttr: Attribute = generateObjAttr(inEnc)
  }

  private object TypedScalaUdf {
    def apply(expr: proto.Expression, inputAttrs: Option[Seq[Attribute]]): TypedScalaUdf = {
      apply(expr, inputAttrs, None)
    }

    def apply(
        expr: proto.Expression,
        inputAttrs: Option[Seq[Attribute]],
        operation: Option[String]): TypedScalaUdf = {
      if (expr.hasCommonInlineUserDefinedFunction
        && expr.getCommonInlineUserDefinedFunction.hasScalarScalaUdf) {
        withExpressionOrigin(expr) {
          apply(unpackUdf(expr.getCommonInlineUserDefinedFunction, operation), inputAttrs)
        }
      } else {
        throw InvalidInputErrors.expectingScalaUdfButGot(expr.getExprTypeCase)
      }
    }

    def apply(udf: UdfPacket, inputAttrs: Option[Seq[Attribute]]): TypedScalaUdf = {
      // There might be more than one inputs, but we only interested in the first one.
      // Most typed API takes one UDF input.
      // For the few that takes more than one inputs, e.g. grouping function mapping UDFs,
      // the first input which is the key of the grouping function.
      assertPlan(udf.inputEncoders.nonEmpty)
      val inEnc = udf.inputEncoders.head // single input encoder or key encoder
      TypedScalaUdf(udf.function, udf.outputEncoder, inEnc, inputAttrs)
    }

    def apply(
        commonUdf: proto.CommonInlineUserDefinedFunction,
        inputAttrs: Option[Seq[Attribute]] = None): TypedScalaUdf = {
      val udf = unpackUdf(commonUdf)
      apply(udf, inputAttrs)
    }

    def encoderFor(
        encoder: AgnosticEncoder[_],
        errorType: String,
        inputAttrs: Option[Seq[Attribute]] = None): ExpressionEncoder[_] = {
      if (encoder == UnboundRowEncoder) {
        inputAttrs
          .map(attrs =>
            ExpressionEncoder(RowEncoder.encoderFor(StructType(attrs.map(a =>
              StructField(a.name, a.dataType, a.nullable))))))
          .getOrElse(throw InvalidInputErrors.rowNotSupportedForUdf(errorType))
      } else {
        // Nested unbound row encoders
        val unboundTransformed = encoder match {
          case pe: ProductEncoder[_] =>
            pe.copy(fields = pe.fields.map { field =>
              field.copy(enc = encoderFor(field.enc, errorType, inputAttrs).encoder)
            })
          case re: AgnosticRowEncoder =>
            re.copy(fields = re.fields.map { field =>
              field.copy(enc = encoderFor(field.enc, errorType, inputAttrs).encoder)
            })
          case _ => encoder
        }
        ExpressionEncoder(unboundTransformed)
      }
    }
  }

  private def transformApplyInPandasWithState(rel: proto.ApplyInPandasWithState): LogicalPlan = {
    val pythonUdf = transformPythonUDF(rel.getFunc)
    val cols =
      rel.getGroupingExpressionsList.asScala.toSeq.map(expr => Column(transformExpression(expr)))

    val outputSchema = parseSchema(rel.getOutputSchema)

    val stateSchema = parseSchema(rel.getStateSchema)

    inputDataFrame(transformRelation(rel.getInput))
      .groupBy(cols: _*)
      .applyInPandasWithState(
        Column(pythonUdf),
        outputSchema,
        stateSchema,
        rel.getOutputMode,
        rel.getTimeoutConf)
      .logicalPlan
  }

  private def transformTransformWithStateInPySpark(
      pythonUdf: PythonUDF,
      groupedDs: RelationalGroupedDataset,
      rel: proto.GroupMap,
      usePandas: Boolean): LogicalPlan = {
    val twsInfo = rel.getTransformWithStateInfo
    val outputSchema: StructType = {
      transformDataType(twsInfo.getOutputSchema) match {
        case s: StructType => s
        case dt =>
          throw InvalidInputErrors.invalidSchemaTypeNonStruct(dt)
      }
    }

    if (rel.hasInitialInput) {
      val initialGroupingCols = rel.getInitialGroupingExpressionsList.asScala.toSeq.map(expr =>
        Column(transformExpression(expr)))

      val initialStateDs = inputDataFrame(transformRelation(rel.getInitialInput))
        .groupBy(initialGroupingCols: _*)

      // Explicitly creating UDF on resolved column to avoid ambiguity of analysis on initial state
      // columns and the input columns
      val resolvedPythonUDF = createUserDefinedPythonFunction(rel.getFunc)
        .builder(groupedDs.df.logicalPlan.output)
        .asInstanceOf[PythonUDF]

      if (usePandas) {
        groupedDs
          .transformWithStateInPandas(
            Column(resolvedPythonUDF),
            outputSchema,
            rel.getOutputMode,
            twsInfo.getTimeMode,
            initialStateDs,
            twsInfo.getEventTimeColumnName)
          .logicalPlan
      } else {
        // use Row
        groupedDs
          .transformWithStateInPySpark(
            Column(resolvedPythonUDF),
            outputSchema,
            rel.getOutputMode,
            twsInfo.getTimeMode,
            initialStateDs,
            twsInfo.getEventTimeColumnName)
          .logicalPlan
      }

    } else {
      if (usePandas) {
        groupedDs
          .transformWithStateInPandas(
            Column(pythonUdf),
            outputSchema,
            rel.getOutputMode,
            twsInfo.getTimeMode,
            null,
            twsInfo.getEventTimeColumnName)
          .logicalPlan
      } else {
        // use Row
        groupedDs
          .transformWithStateInPySpark(
            Column(pythonUdf),
            outputSchema,
            rel.getOutputMode,
            twsInfo.getTimeMode,
            null,
            twsInfo.getEventTimeColumnName)
          .logicalPlan
      }
    }
  }

  private def transformCommonInlineUserDefinedTableFunction(
      fun: proto.CommonInlineUserDefinedTableFunction): LogicalPlan = {
    fun.getFunctionCase match {
      case proto.CommonInlineUserDefinedTableFunction.FunctionCase.PYTHON_UDTF =>
        val function = createPythonUserDefinedTableFunction(fun)
        function.builder(
          fun.getArgumentsList.asScala.map(transformExpression).toSeq,
          session.sessionState.sqlParser)
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, fun.getDescriptorForType)
    }
  }

  private def transformPythonTableFunction(fun: proto.PythonUDTF): SimplePythonFunction = {
    SimplePythonFunction(
      command = fun.getCommand.toByteArray.toImmutableArraySeq,
      // Empty environment variables
      envVars = new HashMap[String, String](),
      pythonIncludes = sessionHolder.artifactManager.getPythonIncludes.asJava,
      pythonExec = pythonExec,
      pythonVer = fun.getPythonVer,
      // Empty broadcast variables
      broadcastVars = Lists.newArrayList(),
      // Accumulator if available
      accumulator = sessionHolder.pythonAccumulator.orNull)
  }

  private def transformPythonDataSource(ds: proto.PythonDataSource): SimplePythonFunction = {
    SimplePythonFunction(
      command = ds.getCommand.toByteArray.toImmutableArraySeq,
      // Empty environment variables
      envVars = new HashMap[String, String](),
      pythonIncludes = sessionHolder.artifactManager.getPythonIncludes.asJava,
      pythonExec = pythonExec,
      pythonVer = ds.getPythonVer,
      // Empty broadcast variables
      broadcastVars = Lists.newArrayList(),
      // Accumulator if available
      accumulator = sessionHolder.pythonAccumulator.orNull)
  }

  private def transformCachedRemoteRelation(rel: proto.CachedRemoteRelation): LogicalPlan = {
    pipelineFlow
      .flatMap(_.cachedRelations.get(rel.getRelationId))
      .getOrElse(sessionHolder.getDataFrameOrThrow(rel.getRelationId).logicalPlan)
  }

  private def transformWithColumnsRenamed(rel: proto.WithColumnsRenamed): LogicalPlan = {
    val (colNames, newColNames) = if (rel.getRenamesCount > 0) {
      rel.getRenamesList.asScala.toSeq.map { rename =>
        (rename.getColName, rename.getNewColName)
      }.unzip
    } else {
      // for backward compatibility
      rel.getRenameColumnsMapMap.asScala.toSeq.unzip
    }

    val child = transformRelation(rel.getInput)
    // Try the eager analysis first.
    val eagerPlan = if (hasUnsubstitutedPlanId(child)) {
      None
    } else {
      try {
        Some(
          inputDataFrame(child)
            .withColumnsRenamed(colNames, newColNames)
            .logicalPlan)
      } catch {
        case _: AnalysisException | _: SparkException => None
      }
    }
    eagerPlan.getOrElse(
      Project(
        Seq(UnresolvedStarWithColumnsRenames(existingNames = colNames, newNames = newColNames)),
        child))
  }

  private def transformWithColumns(rel: proto.WithColumns): LogicalPlan = {
    val (colNames, exprs, metadata) =
      rel.getAliasesList.asScala.toSeq.map { alias =>
        if (alias.getNameCount != 1) {
          throw InvalidInputErrors.withColumnsRequireSingleNamePart(alias.getNameList.toString)
        }

        val metadata = if (alias.hasMetadata && alias.getMetadata.nonEmpty) {
          Metadata.fromJson(alias.getMetadata)
        } else {
          Metadata.empty
        }

        (alias.getName(0), transformExpression(alias.getExpr), metadata)
      }.unzip3

    val child = transformRelation(rel.getInput)
    // Try the eager analysis first.
    val eagerPlan = if (hasUnsubstitutedPlanId(child, exprs)) {
      None
    } else {
      try {
        Some(
          inputDataFrame(child)
            .withColumns(colNames, exprs.map(expr => Column(expr)), metadata)
            .logicalPlan)
      } catch {
        case _: AnalysisException | _: SparkException => None
      }
    }
    eagerPlan.getOrElse(
      Project(
        Seq(
          UnresolvedStarWithColumns(
            colNames = colNames,
            exprs = exprs,
            explicitMetadata = Some(metadata))),
        child))
  }

  /**
   * Returns true if the plan or expressions still reference a subquery plan by plan id, which
   * [[transformWithRelations]] substitutes only after the root relation is transformed. Eager
   * analysis cannot succeed before that, and its failure would be posted as a failed SQL
   * execution, so callers should build a lazy plan instead.
   */
  private def hasUnsubstitutedPlanId(plan: LogicalPlan, exprs: Seq[Expression] = Nil): Boolean = {
    plan.containsPattern(TreePattern.UNRESOLVED_PLAN_ID) ||
    exprs.exists(_.containsPattern(TreePattern.UNRESOLVED_PLAN_ID))
  }

  private def transformWithWatermark(rel: proto.WithWatermark): LogicalPlan = {
    inputDataFrame(transformRelation(rel.getInput))
      .withWatermark(rel.getEventTime, rel.getDelayThreshold)
      .logicalPlan
  }

  private def transformCachedLocalRelation(rel: proto.CachedLocalRelation): LogicalPlan = {
    val blockManager = session.sparkContext.env.blockManager
    val blockId = session.artifactManager.getCachedBlockId(rel.getHash).getOrElse {
      throw InvalidInputErrors.cannotFindCachedLocalRelation(rel.getHash)
    }
    val bytes = blockManager.getLocalBytes(blockId)
    bytes
      .map { blockData =>
        try {
          val localRelation = proto.Relation
            .newBuilder()
            .getLocalRelation
            .getParserForType
            .parseFrom(blockData.toInputStream())
          transformLocalRelation(localRelation)
        } finally {
          blockManager.releaseLock(blockId)
        }
      }
      .getOrElse {
        throw InvalidInputErrors.notFoundCachedLocalRelation(blockId.hash, blockId.sessionUUID)
      }
  }

  private def transformHint(rel: proto.Hint): LogicalPlan = {

    val params = rel.getParametersList.asScala.toSeq.map(transformExpression)
    UnresolvedHint(rel.getName, params, transformRelation(rel.getInput))
  }

  private def transformTranspose(rel: proto.Transpose): LogicalPlan = {
    // The analysis of a transpose collects its input to compute the output columns.
    val child =
      queriedInput(transformRelation(rel.getInput), "QUERY", Map("operation" -> "transpose"))
    val indices = rel.getIndexColumnsList.asScala.map(transformExpression).toSeq

    UnresolvedTranspose(indices = indices, child = child)
  }

  private def transformUnresolvedTableValuedFunction(
      rel: proto.UnresolvedTableValuedFunction): LogicalPlan = {
    UnresolvedTableValuedFunction(
      rel.getFunctionName,
      rel.getArgumentsList.asScala.map(transformExpression).toSeq)
  }

  private def transformBinBy(rel: proto.BinBy): LogicalPlan = {
    UnresolvedBinBy(
      binWidthExpr = transformExpression(rel.getBinWidth),
      rangeStartCol = transformExpression(rel.getRangeStart),
      rangeEndCol = transformExpression(rel.getRangeEnd),
      originExpr = if (rel.hasAlignTo) Some(transformExpression(rel.getAlignTo)) else None,
      distributeColumns = rel.getDistributeUniformList.asScala.map(transformExpression).toSeq,
      outputAliases = BinByOutputAliases(
        binStart = if (rel.hasBinStartName) Some(rel.getBinStartName) else None,
        binEnd = if (rel.hasBinEndName) Some(rel.getBinEndName) else None,
        binRatio =
          if (rel.hasBinDistributeRatioName) Some(rel.getBinDistributeRatioName) else None),
      child = transformRelation(rel.getInput))
  }

  private def transformUnpivot(rel: proto.Unpivot): LogicalPlan = {
    val ids = rel.getIdsList.asScala.toArray.map { expr =>
      Column(transformExpression(expr))
    }

    if (!rel.hasValues) {
      Unpivot(
        Some(ids.map(_.named).toImmutableArraySeq),
        None,
        None,
        rel.getVariableColumnName,
        Seq(rel.getValueColumnName),
        transformRelation(rel.getInput))
    } else {
      val values = rel.getValues.getValuesList.asScala.toArray.map { expr =>
        Column(transformExpression(expr))
      }

      Unpivot(
        Some(ids.map(_.named).toImmutableArraySeq),
        Some(values.map(v => Seq(v.named)).toImmutableArraySeq),
        None,
        rel.getVariableColumnName,
        Seq(rel.getValueColumnName),
        transformRelation(rel.getInput))
    }
  }

  private def transformRepartitionByExpression(
      rel: proto.RepartitionByExpression): LogicalPlan = {
    val numPartitionsOpt = if (rel.hasNumPartitions) {
      Some(rel.getNumPartitions)
    } else {
      None
    }
    val partitionExpressions = rel.getPartitionExprsList.asScala.map(transformExpression).toSeq
    logical.RepartitionByExpression(
      partitionExpressions,
      transformRelation(rel.getInput),
      numPartitionsOpt)
  }

  private def transformCollectMetrics(rel: proto.CollectMetrics, planId: Long): LogicalPlan = {
    val metrics = rel.getMetricsList.asScala.toSeq.map { expr =>
      Column(transformExpression(expr))
    }
    CollectMetrics(rel.getName, metrics.map(_.named), transformRelation(rel.getInput), planId)
  }

  private def transformDeduplicate(rel: proto.Deduplicate): LogicalPlan = {
    if (!rel.hasInput) {
      throw InvalidInputErrors.deduplicateNeedsInput()
    }
    if (rel.getAllColumnsAsKeys && rel.getColumnNamesCount > 0) {
      throw InvalidInputErrors.deduplicateAllColumnsAndSubset()
    }
    if (!rel.getAllColumnsAsKeys && rel.getColumnNamesCount == 0) {
      throw InvalidInputErrors.deduplicateRequiresColumnsOrAll()
    }
    val keySpec = if (rel.getAllColumnsAsKeys) {
      DeduplicateAllColumnsAsKey
    } else {
      DeduplicateKeyColumns(rel.getColumnNamesList.asScala.toSeq)
    }
    UnresolvedDeduplicate(
      keySpec = keySpec,
      withinWatermark = rel.getWithinWatermark,
      viaSparkClassic = false,
      child = transformRelation(rel.getInput))
  }

  private def transformDataType(t: proto.DataType): DataType = {
    t.getKindCase match {
      case proto.DataType.KindCase.UNPARSED =>
        parseDatatypeString(t.getUnparsed.getDataTypeString)
      case _ => DataTypeProtoConverter.toCatalystType(t)
    }
  }

  private[connect] def parseDatatypeString(sqlText: String): DataType = {
    try {
      parser.parseTableSchema(sqlText)
    } catch {
      case e: ParseException =>
        try {
          parser.parseDataType(sqlText)
        } catch {
          case _: ParseException =>
            try {
              parser.parseDataType(s"struct<${sqlText.trim}>")
            } catch {
              case _: ParseException =>
                throw e
            }
        }
    }
  }

  private def transformLocalRelation(rel: proto.LocalRelation): LogicalPlan = {
    var schema: StructType = null
    if (rel.hasSchema) {
      val schemaType = DataType.parseTypeWithFallback(
        rel.getSchema,
        parseDatatypeString,
        fallbackParser = DataType.fromJson)
      schema = toStructTypeOrWrap(schemaType)
    }

    if (rel.hasData) {
      val (rows, structType) = ArrowConverters.fromIPCStream(rel.getData.toByteArray)
      try {
        buildLocalRelationFromRows(rows, structType, Option(schema))
      } finally {
        rows.close()
      }
    } else {
      if (schema == null) {
        throw InvalidInputErrors.schemaRequiredForLocalRelation()
      }
      val physicalSchema = DataType
        .replaceCharVarcharWithCollationPreservingString(normalizeLocalRelationType(schema))
        .asInstanceOf[StructType]
      buildLocalRelationFromRows(Iterator.empty, physicalSchema, Some(schema))
    }
  }

  private def readChunkedCachedLocalRelationBlock(hash: String): Array[Byte] = {
    val blockManager = session.sparkContext.env.blockManager
    val blockId = CacheId(sessionHolder.session.sessionUUID, hash)
    val bytes = blockManager.getLocalBytes(blockId)
    bytes
      .map { blockData =>
        try {
          blockData.toInputStream().readAllBytes()
        } finally {
          blockManager.releaseLock(blockId)
        }
      }
      .getOrElse {
        throw InvalidInputErrors.notFoundChunkedCachedLocalRelationBlock(
          blockId.hash,
          blockId.sessionUUID)
      }
  }

  private def getBlockSize(hash: String): Long = {
    val blockManager = session.sparkContext.env.blockManager
    val blockId = CacheId(sessionHolder.session.sessionUUID, hash)
    blockManager.getStatus(blockId).map(status => status.memSize + status.diskSize).getOrElse(0L)
  }

  private def transformChunkedCachedLocalRelation(
      rel: proto.ChunkedCachedLocalRelation): LogicalPlan = {
    if (rel.getDataHashesCount == 0) {
      throw InvalidInputErrors.chunkedCachedLocalRelationWithoutData()
    }
    val dataHashes = rel.getDataHashesList.asScala
    val allHashes = dataHashes ++ (
      if (rel.hasSchemaHash) {
        Seq(rel.getSchemaHash)
      } else {
        Seq.empty
      }
    )
    val allSizes = allHashes.map(hash => getBlockSize(hash))
    val totalSize = allSizes.sum

    val relationSizeLimit = session.sessionState.conf.localRelationSizeLimit
    val chunkSizeLimit = session.sessionState.conf.localRelationChunkSizeLimit
    if (totalSize > relationSizeLimit) {
      throw InvalidInputErrors.localRelationSizeLimitExceeded(totalSize, relationSizeLimit)
    }
    if (allSizes.exists(_ > chunkSizeLimit)) {
      throw InvalidInputErrors.localRelationChunkSizeLimitExceeded(chunkSizeLimit)
    }

    var schema: StructType = null
    if (rel.hasSchemaHash) {
      val schemaBytes = readChunkedCachedLocalRelationBlock(rel.getSchemaHash)
      val schemaString = new String(schemaBytes)
      val schemaType = DataType.parseTypeWithFallback(
        schemaString,
        parseDatatypeString,
        fallbackParser = DataType.fromJson)
      schema = toStructTypeOrWrap(schemaType)
    }

    // Load and combine all batches
    val (rows, structType) =
      ArrowConverters.fromIPCStream(dataHashes.iterator.map(readChunkedCachedLocalRelationBlock))
    try {
      buildLocalRelationFromRows(rows, structType, Option(schema))
    } finally {
      rows.close()
    }
  }

  private def toStructTypeOrWrap(dt: DataType): StructType = dt match {
    case s: StructType => s
    case d => StructType(Seq(StructField("value", d)))
  }

  private def normalizeLocalRelationType(dt: DataType): DataType = dt match {
    case udt: UserDefinedType[_] => normalizeLocalRelationType(udt.sqlType)
    // An OBJECT is handled as a STRUCT here. restoreRequestedLogicalType restores it if the
    // requested schema has an OBJECT, whether the uploaded data is marked as one or not.
    case StructLike(fields) =>
      val newFields = fields.zipWithIndex.map {
        case (StructField(_, dataType, nullable, metadata), i) =>
          StructField(s"col_$i", normalizeLocalRelationType(dataType), nullable, metadata)
      }
      StructType(newFields)
    case ArrayType(elementType, containsNull) =>
      ArrayType(normalizeLocalRelationType(elementType), containsNull)
    case MapType(keyType, valueType, valueContainsNull) =>
      MapType(
        normalizeLocalRelationType(keyType),
        normalizeLocalRelationType(valueType),
        valueContainsNull)
    case _ => dt
  }

  /**
   * Restores requested logical wrappers that remain compatible after local-data reconciliation.
   *
   * For example, `createDataFrame(rows, schemaWithChar)` produces CHAR under standard semantics,
   * STRING under legacy-as-string, and is rejected by the default policy. Existing UDT wrappers
   * are retained without extending CHAR/VARCHAR reconciliation into their storage types.
   */
  private def restoreRequestedLogicalType(actual: DataType, requested: DataType): DataType =
    (actual, requested) match {
      case (_, requestedUdt: UserDefinedType[_]) => requestedUdt
      case (actualString: StringType, requestedString: StringType)
          if !actualString.isInstanceOf[CharType] &&
            !actualString.isInstanceOf[VarcharType] &&
            !requestedString.isInstanceOf[CharType] &&
            !requestedString.isInstanceOf[VarcharType] &&
            DataType.equalsIgnoreCompatibleCollation(actualString, requestedString) =>
        requestedString
      case (StructType(actualFields), StructLike(requestedFields)) =>
        val fields = actualFields.zip(requestedFields).map { case (actualField, requestedField) =>
          actualField.copy(
            name = requestedField.name,
            dataType = restoreRequestedLogicalType(actualField.dataType, requestedField.dataType))
        }
        requested match {
          case _: SqlObjectType => SqlObjectType(fields)
          case _ => StructType(fields)
        }
      case (ArrayType(actualElement, containsNull), ArrayType(requestedElement, _)) =>
        ArrayType(restoreRequestedLogicalType(actualElement, requestedElement), containsNull)
      case (
            MapType(actualKey, actualValue, valueContainsNull),
            MapType(requestedKey, requestedValue, _)) =>
        MapType(
          restoreRequestedLogicalType(actualKey, requestedKey),
          restoreRequestedLogicalType(actualValue, requestedValue),
          valueContainsNull)
      case _ => actual
    }

  private def buildLocalRelationFromRows(
      rows: Iterator[InternalRow],
      structType: StructType,
      schemaOpt: Option[StructType]): LogicalPlan = {
    if (structType == null) {
      throw InvalidInputErrors.inputDataForLocalRelationNoSchema()
    }

    // Check both uploaded data and the requested schema before applying any projection.
    val conf = session.sessionState.conf
    (structType +: schemaOpt.toSeq).foreach { schema =>
      TypeUtils.failIfFileTypeDisabled(schema, conf)
      UuidTypeOps.checkArrowInput(schema, conf)
      TypeUtils.checkObjectTypes(schema, conf)
    }
    schemaOpt.foreach(TypeUtils.failIfVectorTypeDisabled(_, conf))

    val attributes = DataTypeUtils.toAttributes(structType)
    val initialProjection = UnsafeProjection.create(attributes, attributes)
    val data = rows.map(initialProjection)

    schemaOpt match {
      case None =>
        logical.LocalRelation(attributes, data.map(_.copy()).toArray.toImmutableArraySeq)
      case Some(schema) =>
        val normalized = normalizeLocalRelationType(schema).asInstanceOf[StructType]

        import org.apache.spark.util.ArrayImplicits._
        val project = Dataset
          .ofRows(
            session,
            logicalPlan = logical.LocalRelation(
              normalizeLocalRelationType(structType).asInstanceOf[StructType]))
          .toDF(normalized.names.toImmutableArraySeq: _*)
          // Arrow's time type carries a storage unit but loses Spark's fractional precision.
          .to(normalized, allowTimePrecisionNarrowing = true)
          .logicalPlan
          .asInstanceOf[Project]

        val proj = UnsafeProjection.create(project.projectList, project.child.output)
        val output = project.output.zip(schema.fields).map { case (attribute, field) =>
          AttributeReference(
            field.name,
            restoreRequestedLogicalType(attribute.dataType, field.dataType),
            attribute.nullable,
            field.metadata)()
        }
        logical.LocalRelation(output, data.map(proj).map(_.copy()).toSeq)
    }
  }

  /** Parse as DDL, with a fallback to JSON. Throws an exception if if fails to parse. */
  private def parseSchema(schema: String): StructType = {
    DataType.parseTypeWithFallback(
      schema,
      StructType.fromDDL,
      fallbackParser = DataType.fromJson) match {
      case s: StructType => s
      case other => throw InvalidInputErrors.invalidSchemaStringNonStructType(schema, other)
    }
  }

  private def transformReadRel(rel: proto.Read): LogicalPlan = {

    rel.getReadTypeCase match {
      case proto.Read.ReadTypeCase.NAMED_TABLE =>
        val temporalIdent =
          parser.parseTemporalTableIdentifier(rel.getNamedTable.getUnparsedIdentifier)
        if (temporalIdent.isTemporal && rel.getIsStreaming) {
          throw QueryCompilationErrors.timeTravelUnsupportedError(
            QueryCompilationErrors.toSQLId(temporalIdent.nameParts))
        }
        val relation = UnresolvedRelation(
          temporalIdent.nameParts,
          new CaseInsensitiveStringMap(rel.getNamedTable.getOptionsMap),
          isStreaming = rel.getIsStreaming)
        if (rel.getIsStreaming) {
          val sourceName = if (rel.getNamedTable.hasSourceName) {
            val name = rel.getNamedTable.getSourceName
            session.readStream.validateSourceName(name)
            Some(name)
          } else {
            None
          }
          NamedStreamingRelation.withUserProvidedName(relation, sourceName)
        } else {
          temporalIdent.wrapTimeTravel(relation)
        }

      case proto.Read.ReadTypeCase.DATA_SOURCE if !rel.getIsStreaming =>
        val reader = session.read
        val localMap = CaseInsensitiveMap[String](rel.getDataSource.getOptionsMap.asScala.toMap)
        if (rel.getDataSource.getFormat == "jdbc" && rel.getDataSource.getPredicatesCount > 0) {
          if (!localMap.contains(JDBCOptions.JDBC_URL) ||
            !localMap.contains(JDBCOptions.JDBC_TABLE_NAME)) {
            throw InvalidInputErrors.invalidJdbcParams()
          }

          val url = localMap.get(JDBCOptions.JDBC_URL).get
          val table = localMap.get(JDBCOptions.JDBC_TABLE_NAME).get
          val predicates = rel.getDataSource.getPredicatesList.asScala.toArray
          val properties = new Properties()
          properties.putAll(rel.getDataSource.getOptionsMap)
          reader.jdbc(url, table, predicates, properties).queryExecution.analyzed
        } else if (rel.getDataSource.getPredicatesCount == 0) {
          if (rel.getDataSource.hasFormat) {
            reader.format(rel.getDataSource.getFormat)
          }
          localMap.foreach { case (key, value) => reader.option(key, value) }
          if (rel.getDataSource.hasSchema && rel.getDataSource.getSchema.nonEmpty) {
            reader.schema(parseSchema(rel.getDataSource.getSchema))
          }
          if (rel.getDataSource.getPathsCount == 0) {
            reader.load().queryExecution.analyzed
          } else if (rel.getDataSource.getPathsCount == 1) {
            reader.load(rel.getDataSource.getPaths(0)).queryExecution.analyzed
          } else {
            reader.load(rel.getDataSource.getPathsList.asScala.toSeq: _*).queryExecution.analyzed
          }
        } else {
          throw InvalidInputErrors.predicatesNotSupportedForDataSource(
            rel.getDataSource.getFormat)
        }

      case proto.Read.ReadTypeCase.DATA_SOURCE if rel.getIsStreaming =>
        val streamSource = rel.getDataSource
        val reader = session.readStream
        if (streamSource.hasFormat) {
          reader.format(streamSource.getFormat)
        }
        reader.options(streamSource.getOptionsMap.asScala)
        if (streamSource.getSchema.nonEmpty) {
          reader.schema(parseSchema(streamSource.getSchema))
        }
        if (streamSource.hasSourceName) {
          reader.name(streamSource.getSourceName)
        }
        val streamDF = streamSource.getPathsCount match {
          case 0 => reader.load()
          case 1 => reader.load(streamSource.getPaths(0))
          case _ =>
            throw InvalidInputErrors.multiplePathsNotSupportedForStreamingSource()
        }

        streamDF.queryExecution.analyzed

      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, rel.getDescriptorForType)
    }
  }

  private def transformRelationChanges(rel: proto.RelationChanges): LogicalPlan = {
    val tableName = rel.getUnparsedIdentifier
    val options = new CaseInsensitiveStringMap(rel.getOptionsMap)
    val timeZone = session.sessionState.conf.sessionLocalTimeZone
    val ctx = ChangelogContextUtils.fromOptions(options, timeZone)
    val ident = parser.parseMultipartIdentifier(tableName)
    val relation = UnresolvedRelation(ident, options, isStreaming = rel.getIsStreaming)
    RelationChanges(relation, ctx)
  }

  private def transformParse(rel: proto.Parse): LogicalPlan = {
    val localMap = CaseInsensitiveMap[String](rel.getOptionsMap.asScala.toMap)
    def dataFrameReader = {
      val reader = session.read
      if (rel.hasSchema) {
        DataTypeProtoConverter.toCatalystType(rel.getSchema) match {
          case s: StructType => reader.schema(s)
          case other => throw InvalidInputErrors.invalidSchemaTypeNonStruct(other)
        }
      }
      localMap.foreach { case (key, value) => reader.option(key, value) }
      reader
    }
    lazy val input = if (!rel.hasSchema) {
      // Without a schema, the schema is inferred from the input.
      queriedInput(
        transformRelation(rel.getInput),
        "PARSE_WITHOUT_SCHEMA",
        Map("format" -> rel.getFormat.name.stripPrefix("PARSE_FORMAT_")))
    } else if (rel.getFormat == ParseFormat.PARSE_FORMAT_CSV &&
      localMap.get("header").exists(_.trim.equalsIgnoreCase("true"))) {
      // With a header, the header is read from the first line of the input.
      queriedInput(transformRelation(rel.getInput), "PARSE_CSV_WITH_HEADER")
    } else {
      transformRelation(rel.getInput)
    }
    def ds: Dataset[String] = {
      val df = inputDataFrame(input)
      val fields = df.schema.fields
      if (fields.length != 1) {
        throw QueryCompilationErrors.dataframeInputNotSingleColumnError(fields.length)
      }
      if (fields.head.dataType != org.apache.spark.sql.types.StringType) {
        throw QueryCompilationErrors.dataframeInputNotStringTypeError(fields.head.dataType)
      }
      df.as(Encoders.STRING)
    }

    val parsed = rel.getFormat match {
      case ParseFormat.PARSE_FORMAT_CSV =>
        dataFrameReader.csv(ds).queryExecution.analyzed
      case ParseFormat.PARSE_FORMAT_JSON =>
        dataFrameReader.json(ds).queryExecution.analyzed
      case ParseFormat.PARSE_FORMAT_XML =>
        dataFrameReader.xml(ds).queryExecution.analyzed
      case other => throw InvalidInputErrors.invalidEnum(other)
    }
    // Parsing wraps the input in an RDD, so the resulting plan no longer contains the input plan.
    if (pipelineFlow.isDefined) FlowAnalysis.withPipelineTableRead(input, parsed) else parsed
  }

  private def transformFilter(rel: proto.Filter): LogicalPlan = {
    assertPlan(rel.hasInput)
    val baseRel = transformRelation(rel.getInput)
    val cond = rel.getCondition
    if (isTypedScalaUdfExpr(cond)) {
      transformTypedFilter(cond, baseRel)
    } else {
      logical.Filter(condition = transformExpression(cond), child = baseRel)
    }
  }

  private def isTypedScalaUdfExpr(expr: proto.Expression): Boolean = {
    expr.getExprTypeCase match {
      case proto.Expression.ExprTypeCase.COMMON_INLINE_USER_DEFINED_FUNCTION =>
        val udf = expr.getCommonInlineUserDefinedFunction
        // A typed scala udf is a scala udf && the udf argument is an unresolved start.
        udf.getFunctionCase ==
          proto.CommonInlineUserDefinedFunction.FunctionCase.SCALAR_SCALA_UDF &&
          udf.getArgumentsCount == 1 &&
          udf.getArguments(0).getExprTypeCase == proto.Expression.ExprTypeCase.UNRESOLVED_STAR
      case _ =>
        false
    }
  }

  private def transformTypedFilter(expr: proto.Expression, child: LogicalPlan): TypedFilter = {
    val analyzed = session.sessionState.executePlan(child).analyzed
    val udf = TypedScalaUdf(expr, Some(analyzed.output), Some("Dataset.filter"))
    TypedFilter(udf.function, analyzed)(udf.inEnc)
  }

  private def transformProject(rel: proto.Project): LogicalPlan = {
    val baseRel = if (rel.hasInput) {
      transformRelation(rel.getInput)
    } else {
      logical.OneRowRelation()
    }

    val logicalPlan =
      if (rel.getExpressionsList.asScala.toSeq.exists(
          _.getExprTypeCase == proto.Expression.ExprTypeCase.TYPED_AGGREGATE_EXPRESSION)) {
        session.sessionState.executePlan(baseRel).analyzed
      } else {
        baseRel
      }

    val projection = rel.getExpressionsList.asScala.toSeq
      .map(transformExpression(_, Some(logicalPlan)))
      .map(toNamedExpression)

    logical.Project(projectList = projection, child = logicalPlan)
  }

  /**
   * Transforms an input protobuf expression into the Catalyst expression. This is usually not
   * called directly. Typically the planner will traverse the expressions automatically, only
   * plugins are expected to manually perform expression transformations.
   *
   * @param exp
   *   the input expression
   * @return
   *   Catalyst expression
   */
  @DeveloperApi
  def transformExpression(exp: proto.Expression): Expression = transformExpression(exp, None)

  /**
   * Transforms an input protobuf expression into the Catalyst expression. This is usually not
   * called directly. Typically the planner will traverse the expressions automatically, only
   * plugins are expected to manually perform expression transformations.
   *
   * @param exp
   *   the input expression
   * @param baseRelationOpt
   *   inputs of the base relation that contains this expression
   * @return
   *   Catalyst expression
   */
  @DeveloperApi
  def transformExpression(
      exp: proto.Expression,
      baseRelationOpt: Option[LogicalPlan]): Expression = {
    if (exp.hasCommon && exp.getCommon.hasOrigin) {
      val origin = transformOrigin(exp.getCommon.getOrigin)
      CurrentOrigin.withOrigin(origin) {
        doTransformExpression(exp, baseRelationOpt)
      }
    } else {
      doTransformExpression(exp, baseRelationOpt)
    }
  }

  /**
   * Installs the origin carried by `expr` (if any) as the current origin while `f` runs. Typed
   * UDFs are decoded directly instead of going through `transformExpression`, so without this the
   * expression's query context would be lost and unpacking failures would surface only internal
   * planner frames. Falls back to the current origin when `expr` carries none.
   */
  private def withExpressionOrigin[T](expr: proto.Expression)(f: => T): T = {
    val origin = if (expr.hasCommon && expr.getCommon.hasOrigin) {
      transformOrigin(expr.getCommon.getOrigin)
    } else {
      CurrentOrigin.get
    }
    CurrentOrigin.withOrigin(origin)(f)
  }

  private def transformOrigin(origin: proto.Origin): Origin = {
    if (origin.hasPythonOrigin) {
      CurrentOrigin.withOrigin {
        val pythonOrigin = origin.getPythonOrigin
        val pysparkErrorContext = (pythonOrigin.getFragment, pythonOrigin.getCallSite)
        CurrentOrigin.get.copy(pysparkErrorContext = Some(pysparkErrorContext))
      }
    } else if (origin.hasJvmOrigin) {
      transformJvmOrigin(origin.getJvmOrigin)
    } else {
      Origin()
    }
  }

  private def transformJvmOrigin(origin: proto.JvmOrigin): Origin = {
    Origin(
      line = if (origin.hasLine) Some(origin.getLine) else None,
      startPosition = if (origin.hasStartPosition) Some(origin.getStartPosition) else None,
      startIndex = if (origin.hasStartIndex) Some(origin.getStartIndex) else None,
      stopIndex = if (origin.hasStopIndex) Some(origin.getStopIndex) else None,
      sqlText = if (origin.hasSqlText) Some(origin.getSqlText) else None,
      objectType = if (origin.hasObjectType) Some(origin.getObjectType) else None,
      objectName = if (origin.hasObjectName) Some(origin.getObjectName) else None,
      stackTrace = if (origin.getStackTraceCount > 0) {
        Some(origin.getStackTraceList.asScala.map(transformStackTraceElement).toArray)
      } else {
        None
      })
  }

  private def transformStackTraceElement(element: proto.StackTraceElement): StackTraceElement = {
    new StackTraceElement(
      /* classLoaderName */ if (element.hasClassLoaderName) element.getClassLoaderName else null,
      /* moduleName */ if (element.hasModuleName) element.getModuleName else null,
      /* moduleVersion */ if (element.hasModuleVersion) element.getModuleVersion else null,
      /* @NotNull declaringClass */ element.getDeclaringClass,
      /* @NotNull methodName */ element.getMethodName,
      /* fileName */ if (element.hasFileName) element.getFileName else null,
      /* lineNumber */ element.getLineNumber)
  }

  private def doTransformExpression(
      exp: proto.Expression,
      baseRelationOpt: Option[LogicalPlan]): Expression = {
    exp.getExprTypeCase match {
      case proto.Expression.ExprTypeCase.LITERAL => transformLiteral(exp.getLiteral)
      case proto.Expression.ExprTypeCase.UNRESOLVED_ATTRIBUTE =>
        transformUnresolvedAttribute(exp.getUnresolvedAttribute)
      case proto.Expression.ExprTypeCase.UNRESOLVED_FUNCTION =>
        transformUnresolvedFunction(exp.getUnresolvedFunction)
      case proto.Expression.ExprTypeCase.ALIAS => transformAlias(exp.getAlias)
      case proto.Expression.ExprTypeCase.EXPRESSION_STRING =>
        transformExpressionString(exp.getExpressionString)
      case proto.Expression.ExprTypeCase.UNRESOLVED_STAR =>
        transformUnresolvedStar(exp.getUnresolvedStar)
      case proto.Expression.ExprTypeCase.CAST => transformCast(exp.getCast)
      case proto.Expression.ExprTypeCase.UNRESOLVED_REGEX =>
        transformUnresolvedRegex(exp.getUnresolvedRegex)
      case proto.Expression.ExprTypeCase.UNRESOLVED_EXTRACT_VALUE =>
        transformUnresolvedExtractValue(exp.getUnresolvedExtractValue)
      case proto.Expression.ExprTypeCase.UPDATE_FIELDS =>
        transformUpdateFields(exp.getUpdateFields)
      case proto.Expression.ExprTypeCase.SORT_ORDER =>
        transformSortOrder(order = exp.getSortOrder, shouldReplaceOrdinals = false)
      case proto.Expression.ExprTypeCase.LAMBDA_FUNCTION =>
        transformLambdaFunction(exp.getLambdaFunction)
      case proto.Expression.ExprTypeCase.UNRESOLVED_NAMED_LAMBDA_VARIABLE =>
        transformUnresolvedNamedLambdaVariable(exp.getUnresolvedNamedLambdaVariable)
      case proto.Expression.ExprTypeCase.WINDOW =>
        transformWindowExpression(exp.getWindow)
      case proto.Expression.ExprTypeCase.EXTENSION =>
        transformExpressionPlugin(exp.getExtension)
      case proto.Expression.ExprTypeCase.COMMON_INLINE_USER_DEFINED_FUNCTION =>
        transformCommonInlineUserDefinedFunction(exp.getCommonInlineUserDefinedFunction)
      case proto.Expression.ExprTypeCase.CALL_FUNCTION =>
        transformCallFunction(exp.getCallFunction)
      case proto.Expression.ExprTypeCase.NAMED_ARGUMENT_EXPRESSION =>
        transformNamedArgumentExpression(exp.getNamedArgumentExpression)
      case proto.Expression.ExprTypeCase.MERGE_ACTION =>
        transformMergeAction(exp.getMergeAction)
      case proto.Expression.ExprTypeCase.TYPED_AGGREGATE_EXPRESSION =>
        transformTypedAggregateExpression(exp.getTypedAggregateExpression, baseRelationOpt)
      case proto.Expression.ExprTypeCase.SUBQUERY_EXPRESSION =>
        transformSubqueryExpression(exp.getSubqueryExpression)
      case proto.Expression.ExprTypeCase.DIRECT_SHUFFLE_PARTITION_ID =>
        transformDirectShufflePartitionID(exp.getDirectShufflePartitionId)
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, exp.getDescriptorForType)
    }
  }

  private def toNamedExpression(expr: Expression): NamedExpression = expr match {
    case named: NamedExpression => named
    case expr => UnresolvedAlias(expr)
  }

  private def transformUnresolvedAttribute(
      attr: proto.Expression.UnresolvedAttribute): UnresolvedAttribute = {
    val expr = UnresolvedAttribute.quotedString(attr.getUnparsedIdentifier)
    if (attr.hasPlanId) {
      expr.setTagValue(LogicalPlan.PLAN_ID_TAG, attr.getPlanId)
    }
    if (attr.hasIsMetadataColumn && attr.getIsMetadataColumn) {
      expr.setTagValue(LogicalPlan.IS_METADATA_COL, ())
    }
    expr
  }

  private def transformExpressionPlugin(extension: ProtoAny): Expression = {
    SparkConnectPluginRegistry.expressionRegistry
      // Lazily traverse the collection.
      .view
      // Apply the transformation.
      .map(p => p.transform(extension.toByteArray, this))
      // Find the first non-empty transformation or throw.
      .find(_.isPresent)
      .getOrElse(throw InvalidInputErrors.noHandlerFoundForExtension(extension.getTypeUrl))
      .get
  }

  /**
   * Transforms the protocol buffers literals into the appropriate Catalyst literal expression.
   * @return
   *   Expression
   */
  private def transformLiteral(lit: proto.Expression.Literal): Literal = {
    LiteralExpressionProtoConverter.toCatalystExpression(lit)
  }

  private def transformLimit(limit: proto.Limit): LogicalPlan = {
    logical.Limit(
      limitExpr = expressions.Literal(limit.getLimit, IntegerType),
      transformRelation(limit.getInput))
  }

  private def transformTail(tail: proto.Tail): LogicalPlan = {
    logical.Tail(
      limitExpr = expressions.Literal(tail.getLimit, IntegerType),
      transformRelation(tail.getInput))
  }

  private def transformOffset(offset: proto.Offset): LogicalPlan = {
    logical.Offset(
      offsetExpr = expressions.Literal(offset.getOffset, IntegerType),
      transformRelation(offset.getInput))
  }

  /**
   * Translates a scalar function from proto to the Catalyst expression.
   */
  private def transformUnresolvedFunction(
      fun: proto.Expression.UnresolvedFunction): Expression = {
    if (fun.getIsUserDefinedFunction) {
      UnresolvedFunction(
        parser.parseMultipartIdentifier(fun.getFunctionName),
        fun.getArgumentsList.asScala.map(transformExpression).toSeq,
        isDistinct = fun.getIsDistinct)
    } else {
      val name = fun.getFunctionName
      val internal = if (fun.hasIsInternal) {
        fun.getIsInternal
      } else {
        // Spark Connect historically used the global namespace to look up a couple of internal
        // functions (e.g. product, collect_top_k, unwrap_udt, ...). In Spark 4 we moved these
        // functions to a dedicated namespace, however in order to stay backwards compatible we
        // still need to allow Connect to use the global namespace. Here we check if a function is
        // registered in the internal function registry, and we reroute the lookup to the internal
        // registry.
        FunctionRegistry.internal.functionExists(FunctionIdentifier(name))
      }
      UnresolvedFunction(
        name :: Nil,
        fun.getArgumentsList.asScala.map(transformExpression).toSeq,
        isDistinct = fun.getIsDistinct,
        isInternal = internal)
    }
  }

  /**
   * Translates a user-defined function from proto to the Catalyst expression.
   *
   * @param fun
   *   Proto representation of the function call.
   * @return
   *   Expression.
   */
  private def transformCommonInlineUserDefinedFunction(
      fun: proto.CommonInlineUserDefinedFunction): Expression = {
    fun.getFunctionCase match {
      case proto.CommonInlineUserDefinedFunction.FunctionCase.PYTHON_UDF =>
        transformPythonFuncExpression(fun)
      case proto.CommonInlineUserDefinedFunction.FunctionCase.SCALAR_SCALA_UDF =>
        transformScalaUDF(fun)
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, fun.getDescriptorForType)
    }
  }

  /**
   * Translates a SQL function from proto to the Catalyst expression.
   *
   * @param fun
   *   Proto representation of the function call.
   * @return
   *   Expression.
   */
  private def transformCallFunction(fun: proto.CallFunction): Expression = {
    val funcName = fun.getFunctionName
    UnresolvedFunction(
      parser.parseMultipartIdentifier(funcName),
      fun.getArgumentsList.asScala.map(transformExpression).toSeq,
      false)
  }

  private def transformNamedArgumentExpression(
      namedArg: proto.NamedArgumentExpression): Expression = {
    NamedArgumentExpression(namedArg.getKey, transformExpression(namedArg.getValue))
  }

  private def unpackUdf(
      fun: proto.CommonInlineUserDefinedFunction,
      operation: Option[String] = None): UdfPacket = {
    unpackScalaUDF[UdfPacket](fun.getScalarScalaUdf, operation)
  }

  private def unpackForeachWriter(fun: proto.ScalarScalaUDF): ForeachWriterPacket = {
    unpackScalaUDF[ForeachWriterPacket](fun)
  }

  private[connect] def unpackScalaUDF[T](
      fun: proto.ScalarScalaUDF,
      operation: Option[String] = None): T = {
    try {
      logDebug(s"Unpack using class loader: ${Utils.getContextOrSparkClassLoader}")
      UdfSerialization
        .deserialize[T](fun.getPayload.toByteArray, Utils.getContextOrSparkClassLoader)
    } catch {
      case t: Throwable =>
        Utils.getRootCause(t) match {
          case nsm: NoSuchMethodException =>
            throw new SparkClassNotFoundException(
              "INTERNAL_ERROR",
              Map[String, String](
                "message" -> (s"Failed to load class correctly due to $nsm. " +
                  "Make sure the artifact where the class is defined is installed by calling" +
                  " session.addArtifact.")))
          case cnf: ClassNotFoundException =>
            throw new SparkClassNotFoundException(
              "INTERNAL_ERROR",
              Map[String, String](
                "message" -> (s"Failed to load class: ${cnf.getMessage}. " +
                  "Make sure the artifact where the class is defined is installed by calling" +
                  " session.addArtifact.")))
          case _ =>
            val context = CurrentOrigin.get.getQueryContext
            val operationContext = operation.map(op => s" for $op").getOrElse("")
            throw new SparkException(
              errorClass = "INTERNAL_ERROR",
              messageParameters = Map(
                "message" -> s"Failed to unpack scala udf$operationContext."),
              cause = t,
              context = context,
              summary = context.map(_.summary()).mkString("\n"))
        }
    }
  }

  /**
   * Translates a Scala user-defined function or aggregator from proto to the corresponding
   * Catalyst expression.
   *
   * @param fun
   *   Proto representation of the Scala user-defined function or aggregator.
   * @return
   *   An expression, either a ScalaUDF or a ScalaAggregator.
   */
  private def transformScalaUDF(fun: proto.CommonInlineUserDefinedFunction): Expression = {
    val children = fun.getArgumentsList.asScala.map(transformExpression).toSeq
    transformScalaFunction(fun) match {
      case udf: SparkUserDefinedFunction =>
        UserDefinedFunctionUtils.toScalaUDF(udf, children)
      case uda: UserDefinedAggregator[_, _, _] =>
        ScalaAggregator(uda, children).toAggregateExpression(fun.getIsDistinct)
      case other =>
        throw InvalidInputErrors.unsupportedUserDefinedFunctionImplementation(other.getClass)
    }
  }

  /**
   * Translates a Scala user-defined function or aggregator. from proto to a UserDefinedFunction.
   *
   * @param fun
   *   Proto representation of the Scala user-defined function or aggregator.
   * @return
   *   A concrete UserDefinedFunction implementation, either a SparkUserDefinedFunction or a
   *   UserDefinedAggregator.
   */
  private def transformScalaFunction(
      fun: proto.CommonInlineUserDefinedFunction): UserDefinedFunction = {
    val udf = fun.getScalarScalaUdf
    val udfPacket = unpackUdf(fun)
    if (udf.getAggregate) {
      assertPlan(udfPacket.inputEncoders.size == 1, "UDAF should have exactly one input encoder")
      UserDefinedAggregator(
        aggregator = udfPacket.function.asInstanceOf[Aggregator[Any, Any, Any]],
        inputEncoder = ExpressionEncoder(udfPacket.inputEncoders.head),
        givenName = Option(fun.getFunctionName),
        nullable = udf.getNullable,
        deterministic = fun.getDeterministic)
    } else {
      SparkUserDefinedFunction(
        f = udfPacket.function,
        dataType = transformDataType(udf.getOutputType),
        inputEncoders = udfPacket.inputEncoders.map(e => Try(ExpressionEncoder(e)).toOption),
        outputEncoder = Option(ExpressionEncoder(udfPacket.outputEncoder)),
        givenName = Option(fun.getFunctionName),
        nullable = udf.getNullable,
        deterministic = fun.getDeterministic)
    }
  }

  /**
   * Translates a Python user-defined function from proto to the Catalyst expression.
   *
   * @param fun
   *   Proto representation of the Python user-defined function.
   * @return
   *   PythonUDF.
   */
  private def transformPythonUDF(fun: proto.CommonInlineUserDefinedFunction): PythonUDF = {
    transformPythonFuncExpression(fun).asInstanceOf[PythonUDF]
  }

  private def transformPythonFuncExpression(
      fun: proto.CommonInlineUserDefinedFunction): Expression = {
    createUserDefinedPythonFunction(fun)
      .builder(fun.getArgumentsList.asScala.map(transformExpression).toSeq) match {
      case udaf: PythonUDAF => udaf.toAggregateExpression()
      case agg: PythonAggregate =>
        // The two-stage incremental aggregation operators do not implement DISTINCT. The SQL path
        // rejects it in FunctionResolution, but a Connect aggregate is already resolved and skips
        // that guard, so reject `is_distinct` here rather than silently dropping it and returning a
        // non-distinct result.
        if (fun.getIsDistinct) {
          throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(agg.name, "DISTINCT")
        }
        agg.toAggregateExpression()
      case other => other
    }
  }

  private def createUserDefinedPythonFunction(
      fun: proto.CommonInlineUserDefinedFunction): UserDefinedPythonFunction = {
    val udf = fun.getPythonUdf
    val function = transformPythonFunction(udf)
    UserDefinedPythonFunction(
      name = fun.getFunctionName,
      func = function,
      dataType = transformDataType(udf.getOutputType),
      pythonEvalType = udf.getEvalType,
      udfDeterministic = fun.getDeterministic,
      // Set only for incremental Python aggregators (see PythonAggregate).
      bufferType = if (udf.hasBufferType) transformDataType(udf.getBufferType) else null)
  }

  private def transformPythonFunction(fun: proto.PythonUDF): SimplePythonFunction = {
    SimplePythonFunction(
      command = fun.getCommand.toByteArray.toImmutableArraySeq,
      // Empty environment variables
      envVars = new HashMap[String, String](),
      pythonExec = pythonExec,
      // Merge the user specified includes with the includes managed by the artifact manager.
      pythonIncludes = (fun.getAdditionalIncludesList.asScala.toSeq ++
        sessionHolder.artifactManager.getPythonIncludes).asJava,
      pythonVer = fun.getPythonVer,
      // Empty broadcast variables
      broadcastVars = Lists.newArrayList(),
      // Accumulator if available
      accumulator = sessionHolder.pythonAccumulator.orNull)
  }

  /**
   * Translates a LambdaFunction from proto to the Catalyst expression.
   */
  private def transformLambdaFunction(lambda: proto.Expression.LambdaFunction): LambdaFunction = {
    if (lambda.getArgumentsCount == 0 || lambda.getArgumentsCount > 3) {
      throw InvalidInputErrors.lambdaFunctionArgumentCountInvalid(lambda.getArgumentsCount)
    }

    LambdaFunction(
      function = transformExpression(lambda.getFunction),
      arguments = lambda.getArgumentsList.asScala.toSeq
        .map(transformUnresolvedNamedLambdaVariable))
  }

  private def transformUnresolvedNamedLambdaVariable(
      variable: proto.Expression.UnresolvedNamedLambdaVariable): UnresolvedNamedLambdaVariable = {
    if (variable.getNamePartsCount == 0) {
      throw InvalidInputErrors.unresolvedNamedLambdaVariableRequiresNamePart()
    }

    UnresolvedNamedLambdaVariable(variable.getNamePartsList.asScala.toSeq)
  }

  private def transformAlias(alias: proto.Expression.Alias): NamedExpression = {
    if (alias.getNameCount == 1) {
      val metadata = if (alias.hasMetadata() && alias.getMetadata.nonEmpty) {
        Some(Metadata.fromJson(alias.getMetadata))
      } else {
        None
      }
      Alias(transformExpression(alias.getExpr), alias.getName(0))(explicitMetadata = metadata)
    } else {
      if (alias.hasMetadata) {
        throw InvalidInputErrors.aliasWithMultipleIdentifiersAndMetadata()
      }
      MultiAlias(transformExpression(alias.getExpr), alias.getNameList.asScala.toSeq)
    }
  }

  private def transformExpressionString(expr: proto.Expression.ExpressionString): Expression = {
    parser.parseExpression(expr.getExpression)
  }

  private def transformUnresolvedStar(star: proto.Expression.UnresolvedStar): Expression = {
    (star.hasUnparsedTarget, star.hasPlanId) match {
      case (false, false) =>
        // functions.col("*")
        UnresolvedStar(None)

      case (true, false) =>
        // functions.col("s.*")
        val target = star.getUnparsedTarget
        if (!target.endsWith(".*")) {
          throw InvalidInputErrors.unresolvedStarTargetInvalid(target)
        }
        val parts = UnresolvedAttribute.parseAttributeName(target.dropRight(2))
        UnresolvedStar(Some(parts))

      case (false, true) =>
        // dataframe.col("*")
        UnresolvedDataFrameStar(star.getPlanId)

      case _ =>
        throw InvalidInputErrors.unresolvedStarWithBothTargetAndPlanId()
    }
  }

  private def transformCast(cast: proto.Expression.Cast): Expression = {
    val rawDataType = cast.getCastToTypeCase match {
      case proto.Expression.Cast.CastToTypeCase.TYPE => transformDataType(cast.getType)
      case _ => parser.parseDataType(cast.getTypeStr)
    }
    val dataType = CharVarcharUtils.replaceCharVarcharWithStringForCast(rawDataType)
    val castExpr = cast.getEvalMode match {
      case proto.Expression.Cast.EvalMode.EVAL_MODE_LEGACY =>
        Cast(transformExpression(cast.getExpr), dataType, None, EvalMode.LEGACY)
      case proto.Expression.Cast.EvalMode.EVAL_MODE_ANSI =>
        Cast(transformExpression(cast.getExpr), dataType, None, EvalMode.ANSI)
      case proto.Expression.Cast.EvalMode.EVAL_MODE_TRY =>
        Cast(transformExpression(cast.getExpr), dataType, None, EvalMode.TRY)
      case _ =>
        Cast(transformExpression(cast.getExpr), dataType)
    }
    castExpr.setTagValue(Cast.USER_SPECIFIED_CAST, ())
    castExpr
  }

  private def transformUnresolvedRegex(regex: proto.Expression.UnresolvedRegex): Expression = {
    val caseSensitive = session.sessionState.conf.caseSensitiveAnalysis
    regex.getColName match {
      case ParserUtils.escapedIdentifier(columnNameRegex) =>
        UnresolvedRegex(columnNameRegex, None, caseSensitive)
      case ParserUtils.qualifiedEscapedIdentifier(nameParts, columnNameRegex) =>
        UnresolvedRegex(columnNameRegex, Some(nameParts), caseSensitive)
      case _ =>
        val expr = UnresolvedAttribute.quotedString(regex.getColName)
        if (regex.hasPlanId) {
          expr.setTagValue(LogicalPlan.PLAN_ID_TAG, regex.getPlanId)
        }
        expr
    }
  }

  private def transformUnresolvedExtractValue(
      extract: proto.Expression.UnresolvedExtractValue): UnresolvedExtractValue = {
    UnresolvedExtractValue(
      transformExpression(extract.getChild),
      transformExpression(extract.getExtraction))
  }

  private def transformUpdateFields(update: proto.Expression.UpdateFields): UpdateFields = {
    if (update.hasValueExpression) {
      // add or replace a field
      UpdateFields.apply(
        col = transformExpression(update.getStructExpression),
        fieldName = update.getFieldName,
        expr = transformExpression(update.getValueExpression))
    } else {
      // drop a field
      UpdateFields.apply(
        col = transformExpression(update.getStructExpression),
        fieldName = update.getFieldName)
    }
  }

  private def transformWindowExpression(window: proto.Expression.Window) = {
    if (!window.hasWindowFunction) {
      throw InvalidInputErrors.windowFunctionRequired()
    }

    val frameSpec = if (window.hasFrameSpec) {
      val protoFrameSpec = window.getFrameSpec

      val frameType = protoFrameSpec.getFrameType match {
        case proto.Expression.Window.WindowFrame.FrameType.FRAME_TYPE_ROW => RowFrame

        case proto.Expression.Window.WindowFrame.FrameType.FRAME_TYPE_RANGE => RangeFrame

        case other => throw InvalidInputErrors.invalidEnum(other)
      }

      if (!protoFrameSpec.hasLower) {
        throw InvalidInputErrors.lowerBoundRequiredInWindowFrame()
      }
      val lower = protoFrameSpec.getLower.getBoundaryCase match {
        case proto.Expression.Window.WindowFrame.FrameBoundary.BoundaryCase.CURRENT_ROW =>
          CurrentRow

        case proto.Expression.Window.WindowFrame.FrameBoundary.BoundaryCase.UNBOUNDED =>
          UnboundedPreceding

        case proto.Expression.Window.WindowFrame.FrameBoundary.BoundaryCase.VALUE =>
          transformExpression(protoFrameSpec.getLower.getValue)

        case other =>
          throw InvalidInputErrors.invalidOneOfField(
            other,
            protoFrameSpec.getLower.getDescriptorForType)
      }

      if (!protoFrameSpec.hasUpper) {
        throw InvalidInputErrors.upperBoundRequiredInWindowFrame()
      }
      val upper = protoFrameSpec.getUpper.getBoundaryCase match {
        case proto.Expression.Window.WindowFrame.FrameBoundary.BoundaryCase.CURRENT_ROW =>
          CurrentRow

        case proto.Expression.Window.WindowFrame.FrameBoundary.BoundaryCase.UNBOUNDED =>
          UnboundedFollowing

        case proto.Expression.Window.WindowFrame.FrameBoundary.BoundaryCase.VALUE =>
          transformExpression(protoFrameSpec.getUpper.getValue)

        case other =>
          throw InvalidInputErrors.invalidOneOfField(
            other,
            protoFrameSpec.getUpper.getDescriptorForType)
      }

      SpecifiedWindowFrame(frameType = frameType, lower = lower, upper = upper)

    } else {
      UnspecifiedFrame
    }

    val windowSpec = WindowSpecDefinition(
      partitionSpec = window.getPartitionSpecList.asScala.toSeq.map(transformExpression),
      orderSpec = window.getOrderSpecList.asScala.toSeq.map(orderSpec =>
        transformSortOrder(order = orderSpec, shouldReplaceOrdinals = false)),
      frameSpecification = frameSpec)

    WindowExpression(
      windowFunction = transformExpression(window.getWindowFunction),
      windowSpec = windowSpec)
  }

  private def transformSetOperation(u: proto.SetOperation): LogicalPlan = {
    if (!u.hasLeftInput || !u.hasRightInput) {
      throw InvalidInputErrors.setOperationMustHaveTwoInputs()
    }
    val leftPlan = transformRelation(u.getLeftInput)
    val rightPlan = transformRelation(u.getRightInput)
    val isAll = if (u.hasIsAll) u.getIsAll else false

    u.getSetOpType match {
      case proto.SetOperation.SetOpType.SET_OP_TYPE_EXCEPT =>
        if (u.getByName) {
          throw InvalidInputErrors.exceptDoesNotSupportUnionByName()
        }
        Except(leftPlan, rightPlan, isAll)
      case proto.SetOperation.SetOpType.SET_OP_TYPE_INTERSECT =>
        if (u.getByName) {
          throw InvalidInputErrors.intersectDoesNotSupportUnionByName()
        }
        Intersect(leftPlan, rightPlan, isAll)
      case proto.SetOperation.SetOpType.SET_OP_TYPE_UNION =>
        if (!u.getByName && u.getAllowMissingColumns) {
          throw InvalidInputErrors.unionByNameAllowMissingColRequiresByName()
        }
        val union = Union(Seq(leftPlan, rightPlan), u.getByName, u.getAllowMissingColumns)
        if (isAll) {
          union
        } else {
          logical.Distinct(union)
        }

      case other =>
        throw InvalidInputErrors.invalidEnum(other)
    }
  }

  private def transformJoinWith(rel: proto.Join): LogicalPlan = {
    val joined =
      session.sessionState.executePlan(transformJoin(rel)).analyzed.asInstanceOf[logical.Join]

    JoinWith.typedJoinWith(
      joined,
      session.sessionState.conf.dataFrameSelfJoinAutoResolveAmbiguity,
      session.sessionState.analyzer.resolver,
      rel.getJoinDataType.getIsLeftStruct,
      rel.getJoinDataType.getIsRightStruct)
  }

  private def transformJoinOrJoinWith(rel: proto.Join): LogicalPlan = {
    if (rel.hasJoinDataType) {
      transformJoinWith(rel)
    } else {
      transformJoin(rel)
    }
  }

  private def transformJoin(rel: proto.Join): LogicalPlan = {
    assertPlan(rel.hasLeft && rel.hasRight, "Both join sides must be present")
    if (rel.hasJoinCondition && rel.getUsingColumnsCount > 0) {
      throw InvalidInputErrors.usingColumnsOrJoinConditionSetInJoin()
    }
    val joinCondition =
      if (rel.hasJoinCondition) Some(transformExpression(rel.getJoinCondition)) else None
    val catalystJointype = transformJoinType(
      if (rel.getJoinType != null) rel.getJoinType else proto.Join.JoinType.JOIN_TYPE_INNER)
    val joinType = if (rel.getUsingColumnsCount > 0) {
      UsingJoin(catalystJointype, rel.getUsingColumnsList.asScala.toSeq)
    } else {
      catalystJointype
    }
    logical.Join(
      left = transformRelation(rel.getLeft),
      right = transformRelation(rel.getRight),
      joinType = joinType,
      condition = joinCondition,
      hint = logical.JoinHint.NONE)
  }

  private def transformJoinType(t: proto.Join.JoinType): JoinType = {
    t match {
      case proto.Join.JoinType.JOIN_TYPE_INNER => Inner
      case proto.Join.JoinType.JOIN_TYPE_LEFT_ANTI => LeftAnti
      case proto.Join.JoinType.JOIN_TYPE_FULL_OUTER => FullOuter
      case proto.Join.JoinType.JOIN_TYPE_LEFT_OUTER => LeftOuter
      case proto.Join.JoinType.JOIN_TYPE_RIGHT_OUTER => RightOuter
      case proto.Join.JoinType.JOIN_TYPE_LEFT_SEMI => LeftSemi
      case proto.Join.JoinType.JOIN_TYPE_CROSS => Cross
      case other => throw InvalidInputErrors.invalidEnum(other)
    }
  }

  private def transformAsOfJoin(rel: proto.AsOfJoin): LogicalPlan = {
    val left = inputDataFrame(transformRelation(rel.getLeft))
    val right = inputDataFrame(transformRelation(rel.getRight))
    val leftAsOf = Column(transformExpression(rel.getLeftAsOf))
    val rightAsOf = Column(transformExpression(rel.getRightAsOf))
    val joinType = rel.getJoinType
    val tolerance = if (rel.hasTolerance) Column(transformExpression(rel.getTolerance)) else null
    val allowExactMatches = rel.getAllowExactMatches
    val direction = rel.getDirection

    val joined = if (rel.getUsingColumnsCount > 0) {
      val usingColumns = rel.getUsingColumnsList.asScala.toSeq
      left.joinAsOf(
        other = right,
        leftAsOf = leftAsOf,
        rightAsOf = rightAsOf,
        usingColumns = usingColumns,
        joinType = joinType,
        tolerance = tolerance,
        allowExactMatches = allowExactMatches,
        direction = direction)
    } else {
      val joinExprs = if (rel.hasJoinExpr) Column(transformExpression(rel.getJoinExpr)) else null
      left.joinAsOf(
        other = right,
        leftAsOf = leftAsOf,
        rightAsOf = rightAsOf,
        joinExprs = joinExprs,
        joinType = joinType,
        tolerance = tolerance,
        allowExactMatches = allowExactMatches,
        direction = direction)
    }
    joined.logicalPlan
  }

  private def transformLateralJoin(rel: proto.LateralJoin): LogicalPlan = {
    assertPlan(rel.hasLeft && rel.hasRight, "Both join sides must be present")
    val joinCondition =
      if (rel.hasJoinCondition) Some(transformExpression(rel.getJoinCondition)) else None
    val joinType = transformJoinType(
      if (rel.getJoinType != null) rel.getJoinType else proto.Join.JoinType.JOIN_TYPE_INNER)
    logical.LateralJoin(
      left = transformRelation(rel.getLeft),
      right = LateralSubquery(transformRelation(rel.getRight)),
      joinType = joinType,
      condition = joinCondition)
  }

  private def transformNearestByJoin(rel: proto.NearestByJoin): LogicalPlan = {
    assertPlan(rel.hasLeft && rel.hasRight, "Both join sides must be present")
    assertPlan(rel.hasRankingExpression, "Ranking expression must be present")
    // proto3 string fields default to "" when not set; reject the empty case explicitly so the
    // user sees a "must be set" error instead of a misleading "unsupported value" error.
    assertPlan(rel.getJoinType.nonEmpty, "NearestByJoin.join_type must be set")
    assertPlan(rel.getMode.nonEmpty, "NearestByJoin.mode must be set")
    assertPlan(rel.getDirection.nonEmpty, "NearestByJoin.direction must be set")
    val left = inputDataFrame(transformRelation(rel.getLeft))
    val right = inputDataFrame(transformRelation(rel.getRight))
    val rankingExpression = Column(transformExpression(rel.getRankingExpression))
    left
      .nearestByJoin(
        right,
        rankingExpression,
        rel.getNumResults,
        rel.getMode,
        rel.getDirection,
        rel.getJoinType)
      .logicalPlan
  }

  private def transformZip(rel: proto.Zip): LogicalPlan = {
    assertPlan(rel.hasLeft && rel.hasRight, "Both zip sides must be present")
    logical.Zip(transformRelation(rel.getLeft), transformRelation(rel.getRight))
  }

  private def transformSort(sort: proto.Sort): LogicalPlan = {
    assertPlan(sort.getOrderCount > 0, "'order' must be present and contain elements.")
    logical.Sort(
      child = transformRelation(sort.getInput),
      global = sort.getIsGlobal,
      order = sort.getOrderList.asScala.toSeq.map(order =>
        transformSortOrder(order = order, shouldReplaceOrdinals = true)))
  }

  private def transformSortOrder(
      order: proto.Expression.SortOrder,
      shouldReplaceOrdinals: Boolean = false) = {
    val childWithReplacedOrdinals = if (shouldReplaceOrdinals) {
      transformSortOrderAndReplaceOrdinals(order.getChild)
    } else {
      transformExpression(order.getChild)
    }
    expressions.SortOrder(
      child = childWithReplacedOrdinals,
      direction = order.getDirection match {
        case proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_ASCENDING =>
          expressions.Ascending
        case _ => expressions.Descending
      },
      nullOrdering = order.getNullOrdering match {
        case proto.Expression.SortOrder.NullOrdering.SORT_NULLS_FIRST =>
          expressions.NullsFirst
        case _ => expressions.NullsLast
      },
      sameOrderExpressions = Seq.empty)
  }

  /**
   * Transforms an input protobuf sort order expression into the Catalyst expression and converts
   * top-level integer [[Literal]]s to [[UnresolvedOrdinal]]s, if `orderByOrdinal` is enabled.
   */
  private def transformSortOrderAndReplaceOrdinals(sortItem: proto.Expression) = {
    val transformedSortItem = transformExpression(sortItem)
    if (session.sessionState.conf.orderByOrdinal) {
      replaceIntegerLiteralWithOrdinal(transformedSortItem)
    } else {
      transformedSortItem
    }
  }

  private def transformDrop(rel: proto.Drop): LogicalPlan = {
    var output = inputDataFrame(transformRelation(rel.getInput))
    if (rel.getColumnsCount > 0) {
      val cols = rel.getColumnsList.asScala.toSeq.map(expr => Column(transformExpression(expr)))
      output = output.drop(cols.head, cols.tail: _*)
    }
    if (rel.getColumnNamesCount > 0) {
      val colNames = rel.getColumnNamesList.asScala.toSeq
      output = output.drop(colNames: _*)
    }
    output.logicalPlan
  }

  private def transformAggregate(rel: proto.Aggregate): LogicalPlan = {
    rel.getGroupType match {
      case proto.Aggregate.GroupType.GROUP_TYPE_GROUPBY
          // This relies on the assumption that a KVGDS always requires the head to be a Typed UDF.
          // This is the case for datasets created via groupByKey,
          // and also via RelationalGroupedDS#as, as the first is a dummy UDF currently.
          if !rel.getGroupingExpressionsList.isEmpty &&
            isTypedScalaUdfExpr(rel.getGroupingExpressionsList.get(0)) =>
        transformKeyValueGroupedAggregate(rel)
      case _ =>
        transformRelationalGroupedAggregate(rel)
    }
  }

  private def transformKeyValueGroupedAggregate(rel: proto.Aggregate): LogicalPlan = {
    val input = transformRelation(rel.getInput)
    val ds = UntypedKeyValueGroupedDataset(input, rel.getGroupingExpressionsList, Seq.empty)

    val keyColumn = TypedAggUtils.aggKeyColumn(ds.kEncoder, ds.groupingAttributes)
    val namedColumns = rel.getAggregateExpressionsList.asScala.toSeq
      .map(expr => transformExpressionWithTypedReduceExpression(expr, ds.analyzedData))
      .map(toNamedExpression)
    logical.Aggregate(ds.groupingAttributes, keyColumn +: namedColumns, ds.analyzed)
  }

  private def transformRelationalGroupedAggregate(rel: proto.Aggregate): LogicalPlan = {
    if (!rel.hasInput) {
      throw InvalidInputErrors.aggregateNeedsPlanInput()
    }
    val input = transformRelation(rel.getInput)

    val logicalPlan =
      if (rel.getAggregateExpressionsList.asScala.toSeq.exists(
          _.getExprTypeCase == proto.Expression.ExprTypeCase.TYPED_AGGREGATE_EXPRESSION)) {
        session.sessionState.executePlan(input).analyzed
      } else {
        input
      }

    val groupingExpressions =
      rel.getGroupingExpressionsList.asScala.toSeq.map(transformExpression)
    val groupingExpressionsWithOrdinals =
      groupingExpressions.map(replaceOrdinalsInGroupingExpressions)
    val aggExprs = rel.getAggregateExpressionsList.asScala.toSeq
      .map(expr => transformExpressionWithTypedReduceExpression(expr, logicalPlan))
    val aliasedAgg = (groupingExpressions ++ aggExprs).map(toNamedExpression)

    rel.getGroupType match {
      case proto.Aggregate.GroupType.GROUP_TYPE_GROUPBY =>
        logical.Aggregate(
          groupingExpressions = groupingExpressionsWithOrdinals,
          aggregateExpressions = aliasedAgg,
          child = logicalPlan)

      case proto.Aggregate.GroupType.GROUP_TYPE_ROLLUP =>
        logical.Aggregate(
          groupingExpressions = Seq(Rollup(groupingExpressionsWithOrdinals.map(Seq(_)))),
          aggregateExpressions = aliasedAgg,
          child = logicalPlan)

      case proto.Aggregate.GroupType.GROUP_TYPE_CUBE =>
        logical.Aggregate(
          groupingExpressions = Seq(Cube(groupingExpressionsWithOrdinals.map(Seq(_)))),
          aggregateExpressions = aliasedAgg,
          child = logicalPlan)

      case proto.Aggregate.GroupType.GROUP_TYPE_PIVOT =>
        if (!rel.hasPivot) {
          throw InvalidInputErrors.aggregateWithPivotRequiresPivot()
        }

        val pivotExpr = transformExpression(rel.getPivot.getCol)
        val valueExprs = if (rel.getPivot.getValuesCount > 0) {
          rel.getPivot.getValuesList.asScala.toSeq.map(transformLiteral)
        } else {
          RelationalGroupedDataset
            .collectPivotValues(
              inputDataFrame(queriedInput(logicalPlan, "PIVOT_WITHOUT_VALUES")),
              Column(pivotExpr))
            .map(expressions.Literal.apply)
        }
        logical.Pivot(
          groupByExprsOpt = Some(groupingExpressionsWithOrdinals.map(toNamedExpression)),
          pivotColumn = pivotExpr,
          pivotValues = valueExprs,
          aggregates = aggExprs,
          child = logicalPlan)

      case proto.Aggregate.GroupType.GROUP_TYPE_GROUPING_SETS =>
        val groupingSetsExpressionsWithOrdinals =
          rel.getGroupingSetsList.asScala.toSeq.map { getGroupingSets =>
            getGroupingSets.getGroupingSetList.asScala.toSeq
              .map(groupingExpressions => {
                val transformedGroupingExpression = transformExpression(groupingExpressions)
                replaceOrdinalsInGroupingExpressions(transformedGroupingExpression)
              })
          }
        logical.Aggregate(
          groupingExpressions = Seq(
            GroupingSets(
              groupingSets = groupingSetsExpressionsWithOrdinals,
              userGivenGroupByExprs = groupingExpressionsWithOrdinals)),
          aggregateExpressions = aliasedAgg,
          child = logicalPlan)

      case other => throw InvalidInputErrors.invalidEnum(other)
    }
  }

  /**
   * Replaces top-level integer [[Literal]]s to [[UnresolvedOrdinal]]s, if `groupByOrdinal` is
   * enabled.
   */
  private def replaceOrdinalsInGroupingExpressions(groupingExpression: Expression) =
    if (session.sessionState.conf.groupByOrdinal) {
      replaceIntegerLiteralWithOrdinal(groupingExpression)
    } else {
      groupingExpression
    }

  @deprecated("TypedReduce is now implemented using a normal UDAF aggregator.", "4.0.0")
  private def transformTypedReduceExpression(
      fun: proto.Expression.UnresolvedFunction,
      dataAttributes: Seq[Attribute]): Expression = {
    assertPlan(fun.getFunctionName == "reduce")
    assertPlan(fun.getArgumentsCount == 1, "reduce requires single child expression")
    val udf = fun.getArgumentsList.asScala match {
      case collection.Seq(e)
          if e.hasCommonInlineUserDefinedFunction &&
            e.getCommonInlineUserDefinedFunction.hasScalarScalaUdf =>
        withExpressionOrigin(e) {
          unpackUdf(e.getCommonInlineUserDefinedFunction, Some("Dataset.reduce"))
        }
      case other =>
        throw InvalidInputErrors.reduceShouldCarryScalarScalaUdf(other)
    }
    val encoder = udf.outputEncoder
    val reduce = ReduceAggregator(udf.function)(encoder).toColumn.expr
    TypedAggUtils.withInputType(reduce, encoderFor(encoder), dataAttributes)
  }

  private def transformExpressionWithTypedReduceExpression(
      expr: proto.Expression,
      plan: LogicalPlan): Expression = {
    expr.getExprTypeCase match {
      case proto.Expression.ExprTypeCase.UNRESOLVED_FUNCTION
          if expr.getUnresolvedFunction.getFunctionName == "reduce" =>
        // The reduce func needs the input data attribute, thus handle it specially here.
        // This special handling is now deprecated and will be removed in the future.
        transformTypedReduceExpression(expr.getUnresolvedFunction, plan.output)
      case _ => transformExpression(expr, Some(plan))
    }
  }

  private def transformTypedAggregateExpression(
      expr: proto.TypedAggregateExpression,
      baseRelationOpt: Option[LogicalPlan]): AggregateExpression = {
    val udf = expr.getScalarScalaUdf
    assertPlan(udf.getAggregate)

    val udfPacket = unpackScalaUDF[UdfPacket](udf)
    assertPlan(udfPacket.inputEncoders.size == 1, "UDAF should have exactly one input encoder")

    val aggregator = udfPacket.function.asInstanceOf[Aggregator[Any, Any, Any]]
    val tae =
      TypedAggregateExpression(aggregator)(aggregator.bufferEncoder, aggregator.outputEncoder)
    val taeWithInput = baseRelationOpt match {
      case Some(baseRelation) =>
        val inputEncoder = TypedScalaUdf.encoderFor(
          udfPacket.inputEncoders.head,
          "input",
          Some(baseRelation.output))
        TypedAggUtils
          .withInputType(tae, inputEncoder, baseRelation.output)
          .asInstanceOf[TypedAggregateExpression]
      case _ =>
        tae
    }
    taeWithInput.toAggregateExpression()
  }

  private def transformMergeAction(action: proto.MergeAction): MergeAction = {
    val condition = if (action.hasCondition) {
      Some(transformExpression(action.getCondition))
    } else {
      None
    }
    val assignments = action.getAssignmentsList.asScala.map { assignment =>
      val key = transformExpression(assignment.getKey)
      val value = transformExpression(assignment.getValue)
      Assignment(key, value)
    }.toSeq
    action.getActionType match {
      case proto.MergeAction.ActionType.ACTION_TYPE_DELETE =>
        assertPlan(assignments.isEmpty, "Delete action should not have assignment.")
        DeleteAction(condition)
      case proto.MergeAction.ActionType.ACTION_TYPE_INSERT =>
        InsertAction(condition, assignments)
      case proto.MergeAction.ActionType.ACTION_TYPE_INSERT_STAR =>
        assertPlan(assignments.isEmpty, "InsertStar action should not have assignment.")
        InsertStarAction(condition)
      case proto.MergeAction.ActionType.ACTION_TYPE_UPDATE =>
        UpdateAction(condition, assignments)
      case proto.MergeAction.ActionType.ACTION_TYPE_UPDATE_STAR =>
        assertPlan(assignments.isEmpty, "UpdateStar action should not have assignment.")
        UpdateStarAction(condition)
      case other =>
        throw InvalidInputErrors.invalidEnum(other)
    }
  }

  /**
   * Exposed for testing. Processes a command without a response observer.
   *
   * Called only from SparkConnectPlannerTestUtils.
   */
  private[planner] def processWithoutResponseObserverForTesting(command: proto.Command): Unit = {
    process(command, new MockObserver())
  }

  def transformCommand(command: proto.Command): Option[QueryPlanningTracker => LogicalPlan] = {
    command.getCommandTypeCase match {
      case proto.Command.CommandTypeCase.WRITE_OPERATION =>
        Some(transformWriteOperation(command.getWriteOperation))
      case proto.Command.CommandTypeCase.WRITE_OPERATION_V2 =>
        Some(transformWriteOperationV2(command.getWriteOperationV2))
      case proto.Command.CommandTypeCase.MERGE_INTO_TABLE_COMMAND =>
        Some(transformMergeIntoTableCommand(command.getMergeIntoTableCommand))
      case proto.Command.CommandTypeCase.CREATE_DATAFRAME_VIEW =>
        Some(_ => transformCreateViewCommand(command.getCreateDataframeView))
      case _ =>
        None
    }
  }

  def process(
      command: proto.Command,
      responseObserver: StreamObserver[ExecutePlanResponse]): Unit = {
    val transformerOpt = transformCommand(command)
    if (transformerOpt.isDefined) {
      transformAndRunCommand(transformerOpt.get)
      return
    }
    command.getCommandTypeCase match {
      case proto.Command.CommandTypeCase.REGISTER_FUNCTION =>
        handleRegisterUserDefinedFunction(command.getRegisterFunction)
      case proto.Command.CommandTypeCase.REGISTER_TABLE_FUNCTION =>
        handleRegisterUserDefinedTableFunction(command.getRegisterTableFunction)
      case proto.Command.CommandTypeCase.REGISTER_DATA_SOURCE =>
        handleRegisterUserDefinedDataSource(command.getRegisterDataSource)
      case proto.Command.CommandTypeCase.EXTENSION =>
        handleCommandPlugin(command.getExtension)
      case proto.Command.CommandTypeCase.SQL_COMMAND =>
        handleSqlCommand(command.getSqlCommand, responseObserver)
      case proto.Command.CommandTypeCase.WRITE_STREAM_OPERATION_START =>
        handleWriteStreamOperationStart(command.getWriteStreamOperationStart, responseObserver)
      case proto.Command.CommandTypeCase.STREAMING_QUERY_COMMAND =>
        handleStreamingQueryCommand(command.getStreamingQueryCommand, responseObserver)
      case proto.Command.CommandTypeCase.STREAMING_QUERY_MANAGER_COMMAND =>
        handleStreamingQueryManagerCommand(
          command.getStreamingQueryManagerCommand,
          responseObserver)
      case proto.Command.CommandTypeCase.STREAMING_QUERY_LISTENER_BUS_COMMAND =>
        val handler = new SparkConnectStreamingQueryListenerHandler(executeHolder)
        handler.handleListenerCommand(
          command.getStreamingQueryListenerBusCommand,
          responseObserver)
      case proto.Command.CommandTypeCase.GET_RESOURCES_COMMAND =>
        handleGetResourcesCommand(responseObserver)
      case proto.Command.CommandTypeCase.CREATE_RESOURCE_PROFILE_COMMAND =>
        handleCreateResourceProfileCommand(
          command.getCreateResourceProfileCommand,
          responseObserver)
      case proto.Command.CommandTypeCase.CHECKPOINT_COMMAND =>
        handleCheckpointCommand(command.getCheckpointCommand, responseObserver)
      case proto.Command.CommandTypeCase.LOAD_OR_COMPUTE_DATAFRAME_COMMAND =>
        handleLoadOrComputeDataFrameCommand(
          command.getLoadOrComputeDataframeCommand,
          responseObserver)
      case proto.Command.CommandTypeCase.REMOVE_CACHED_REMOTE_RELATION_COMMAND =>
        handleRemoveCachedRemoteRelationCommand(command.getRemoveCachedRemoteRelationCommand)
      case proto.Command.CommandTypeCase.ML_COMMAND =>
        handleMlCommand(command.getMlCommand, responseObserver)
      case proto.Command.CommandTypeCase.PIPELINE_COMMAND =>
        handlePipelineCommand(command.getPipelineCommand, responseObserver)
      case proto.Command.CommandTypeCase.EXECUTE_EXTERNAL_COMMAND =>
        handleExecuteExternalCommand(command.getExecuteExternalCommand, responseObserver)

      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, command.getDescriptorForType)
    }
  }

  private def handleMlCommand(
      command: proto.MlCommand,
      responseObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = {
    val result = MLHandler.handleMlCommand(sessionHolder, command)
    executeHolder.eventsManager.postFinished()
    responseObserver.onNext(
      proto.ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setMlCommandResult(result)
        .build())
  }

  private def handlePipelineCommand(
      command: proto.PipelineCommand,
      responseObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = {
    // A flow's relation is transformed when the flow is analyzed, after this request completed,
    // so it is transformed by a planner that is not bound to this request. The flow keeps the
    // function below, so it refers to the session holder through a local value: referring to the
    // field would capture this planner, and with it this request, for the lifetime of the flow.
    val flowSessionHolder = sessionHolder
    val res = PipelinesHandler.handlePipelinesCommand(
      sessionHolder,
      command,
      responseObserver,
      (rel, cachedRelations, resolveReads) =>
        new SparkConnectPlanner(
          flowSessionHolder,
          None,
          Some(SparkConnectPlanner.PipelineFlowContext(resolveReads, cachedRelations)))
          .transformRelation(rel),
      transformExpression)
    executeHolder.eventsManager.postFinished()
    responseObserver.onNext(
      proto.ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setPipelineCommandResult(res)
        .build())
  }

  private def handleExecuteExternalCommand(
      command: proto.ExecuteExternalCommand,
      responseObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = {
    if (command.getRunner.isEmpty) {
      throw InvalidInputErrors.cannotBeEmpty("runner", command.getDescriptorForType)
    }
    if (command.getCommand.isEmpty) {
      throw InvalidInputErrors.cannotBeEmpty("command", command.getDescriptorForType)
    }
    val executor = ExternalCommandExecutor(
      session,
      command.getRunner,
      command.getCommand,
      command.getOptionsMap.asScala.toMap)
    val result = executor.execute()
    executeHolder.eventsManager.postFinished(Some(result.size))

    // Return a SQLCommandResult that contains a LocalRelation.
    val arrowData = ArrowSerializer.serialize(
      result.iterator,
      StringEncoder,
      ArrowUtils.rootAllocator,
      session.sessionState.conf.sessionLocalTimeZone,
      session.sessionState.conf.arrowUseLargeVarTypes)
    val sqlCommandResult = SqlCommandResult.newBuilder()
    sqlCommandResult.getRelationBuilder.getLocalRelationBuilder.setData(arrowData)
    responseObserver.onNext(
      ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setSqlCommandResult(sqlCommandResult)
        .build())
  }

  private def handleSqlCommand(
      command: SqlCommand,
      responseObserver: StreamObserver[ExecutePlanResponse]): Unit = {
    val tracker = executeHolder.eventsManager.createQueryPlanningTracker()
    val userContext = executeHolder.request.getUserContext
    // To avoid explicit handling of the result on the client, we build the expected input
    // of the relation on the server. The client has to simply forward the result.
    val result = SqlCommandResult.newBuilder()

    val relation = if (command.hasInput) {
      command.getInput
    } else {
      // for backward compatibility
      proto.Relation
        .newBuilder()
        .setSql(
          proto.SQL
            .newBuilder()
            .setQuery(command.getSql)
            .putAllArgs(command.getArgsMap)
            .putAllNamedArguments(command.getNamedArgumentsMap)
            .addAllPosArgs(command.getPosArgsList)
            .addAllPosArguments(command.getPosArgumentsList)
            .build())
        .build()
    }

    // Block unsupported SQL commands if the request comes from Spark Declarative Pipelines.
    // For a valid SQL-with-references WITH_RELATIONS, transformRelation would route
    // through executeSQLWithRefs and eagerly run the root SQL as a side effect, producing
    // a CommandResult that bypasses the blocklist. blockUnsupportedSqlCommandIn checks such
    // a relation at the top level or as a direct reference input without executing it. See
    // its scaladoc for a known limitation.
    if (PipelineAnalysisContextUtils.hasPipelineAnalysisContext(userContext)) {
      blockUnsupportedSqlCommandIn(relation)
    }

    // If the spark.sql() is called inside a pipeline flow function, we don't need to execute
    // the SQL command and defer the actual analysis and execution to the flow function.
    if (PipelineAnalysisContextUtils.isInsidePipelineFlowFunction(userContext)) {
      result.setRelation(relation)
      executeHolder.eventsManager.postFinished()
      responseObserver.onNext(
        ExecutePlanResponse
          .newBuilder()
          .setSessionId(sessionHolder.sessionId)
          .setServerSideSessionId(sessionHolder.serverSessionId)
          .setSqlCommandResult(result)
          .build)
      return
    }

    val df = relation.getRelTypeCase match {
      case proto.Relation.RelTypeCase.SQL =>
        executeSQL(relation.getSql, tracker)
      case proto.Relation.RelTypeCase.WITH_RELATIONS =>
        executeSQLWithRefs(relation.getWithRelations, tracker)
      case other =>
        throw InvalidInputErrors.sqlCommandExpectsSqlOrWithRelations(other)
    }

    // Check if command or SQL Script has been executed.
    val isCommand = df.queryExecution.commandExecuted.isInstanceOf[CommandResult]
    val isSqlScript = df.queryExecution.isSqlScript
    result.setIsCommand(isCommand)
    val rows = df.logicalPlan match {
      case lr: LocalRelation => lr.data
      case cr: CommandResult => cr.rows
      case _ => Seq.empty
    }

    // Only filled when isCommand
    val metrics = ExecutePlanResponse.Metrics.newBuilder()
    if (isCommand || isSqlScript) {
      // Convert the results to Arrow.
      val schema = df.schema
      val maxBatchSize = (SparkEnv.get.conf.get(CONNECT_GRPC_ARROW_MAX_BATCH_SIZE) * 0.7).toLong
      val timeZoneId = session.sessionState.conf.sessionLocalTimeZone
      val largeVarTypes = session.sessionState.conf.arrowUseLargeVarTypes

      // Convert the data.
      val bytes = if (rows.isEmpty) {
        ArrowConverters.createEmptyArrowBatch(
          schema,
          timeZoneId,
          errorOnDuplicatedFieldNames = false,
          largeVarTypes = largeVarTypes)
      } else {
        val batches = ArrowConverters.toBatchWithSchemaIterator(
          rowIter = rows.iterator,
          schema = schema,
          maxRecordsPerBatch = -1,
          maxEstimatedBatchSize = maxBatchSize,
          timeZoneId = timeZoneId,
          errorOnDuplicatedFieldNames = false,
          largeVarTypes = largeVarTypes)
        // On the driver, nothing else closes the converter if the conversion fails.
        Utils.tryWithSafeFinally {
          assert(batches.hasNext)
          val bytes = batches.next()
          assert(!batches.hasNext, s"remaining batches: ${batches.size}")
          bytes
        } {
          batches.close()
        }
      }

      result.setRelation(
        proto.Relation
          .newBuilder()
          .setLocalRelation(
            proto.LocalRelation
              .newBuilder()
              .setData(ByteString.copyFrom(bytes))))
      metrics.addAllMetrics(MetricGenerator.transformPlan(df).asJava)
    } else {
      // No execution triggered for relations. Manually set ready
      tracker.setReadyForExecution()
      result.setRelation(relation)
    }
    executeHolder.eventsManager.postFinished(Some(rows.size))
    // Exactly one SQL Command Result Batch
    responseObserver.onNext(
      ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setSqlCommandResult(result)
        .build())

    // Send Metrics when isCommand (i.e. show tables) which is eagerly executed & has metrics
    // Skip metrics when !isCommand (i.e. select 1) which is not executed & doesn't have metrics
    if (isCommand) {
      responseObserver.onNext(
        ExecutePlanResponse
          .newBuilder()
          .setSessionId(sessionHolder.sessionId)
          .setServerSideSessionId(sessionHolder.serverSessionId)
          .setMetrics(metrics.build)
          .build)
    }
  }

  /**
   * Applies [[PipelinesHandler.blockUnsupportedSqlCommand]] to a relation without executing a
   * valid SQL-with-references [[proto.WithRelations]] at the top level or as a direct reference
   * input. For such a relation, the root SQL is parsed (not executed) and each reference input is
   * checked with this method again. Any other relation is passed to [[transformRelation]].
   *
   * Known limitation: [[transformRelation]] still executes a SQL-with-references
   * [[proto.WithRelations]] that is nested under another relation (for example a `Limit`) or
   * wrapped in a Dataset-building relation such as `SHOW_STRING`, as it did before this check.
   */
  private def blockUnsupportedSqlCommandIn(rel: proto.Relation): Unit = {
    rel.getRelTypeCase match {
      case proto.Relation.RelTypeCase.WITH_RELATIONS
          if isValidSQLWithRefs(rel.getWithRelations) =>
        val withRel = rel.getWithRelations
        PipelinesHandler.blockUnsupportedSqlCommand(transformSql(withRel.getRoot.getSql))
        withRel.getReferencesList.asScala.foreach { ref =>
          blockUnsupportedSqlCommandIn(ref.getSubqueryAlias.getInput)
        }
      case _ =>
        PipelinesHandler.blockUnsupportedSqlCommand(transformRelation(rel))
    }
  }

  private def isValidSQLWithRefs(query: proto.WithRelations): Boolean = {
    query.getRoot.getRelTypeCase match {
      case proto.Relation.RelTypeCase.SQL =>
      case _ => return false
    }
    if (query.getReferencesCount == 0) {
      return false
    }
    query.getReferencesList.iterator().asScala.foreach { ref =>
      ref.getRelTypeCase match {
        case proto.Relation.RelTypeCase.SUBQUERY_ALIAS =>
        case _ => return false
      }
    }
    true
  }

  private def executeSQLWithRefs(
      query: proto.WithRelations,
      tracker: QueryPlanningTracker = new QueryPlanningTracker) = {
    if (!isValidSQLWithRefs(query)) {
      throw InvalidInputErrors.invalidSQLWithReferences(query)
    }

    // Eagerly execute commands of the provided SQL string, with given references. Under
    // `CallAnalysis.withoutExecution`, as for EXPLAIN, a command or SQL script there runs as it
    // does on execution, with its CALLs, and its result is reused like other results.
    val sql = query.getRoot.getSql
    CallAnalysis.stagingUnlessCommandRuns(deferCommands =>
      this.synchronized {
        try {
          // A reference is the root of the DataFrame of its temporary view, so a CALL there runs.
          // A command that builds the DataFrame is deferred like one of the root, so it runs once.
          // Registering the view is not a command of the SQL, so it is not deferred.
          asRootRelations {
            query.getReferencesList.asScala.foreach { ref =>
              val reference = deferCommands {
                Dataset.ofRows(session, transformRelation(ref.getSubqueryAlias.getInput))
              }
              CallAnalysis.allowingCommands {
                reference.createOrReplaceTempView(ref.getSubqueryAlias.getAlias)
              }
            }
          }
          // A CALL at the root of the SQL of a relation that is the input of another relation is
          // nested under that relation, so it fails with NESTED_CALL instead of running here.
          deferCommands {
            if (relationDepth > 1) CallAnalysis.asNestedInput(executeSQL(sql, tracker))
            else executeSQL(sql, tracker)
          }
        } finally {
          // drop all temporary views
          query.getReferencesList.asScala.foreach { ref =>
            session.catalog.dropTempView(ref.getSubqueryAlias.getAlias)
          }
        }
      })
  }

  private def executeSQL(
      sql: proto.SQL,
      tracker: QueryPlanningTracker = new QueryPlanningTracker) = {
    // Eagerly execute commands of the provided SQL string.
    val args = sql.getArgsMap
    val namedArguments = sql.getNamedArgumentsMap
    val posArgs = sql.getPosArgsList
    val posArguments = sql.getPosArgumentsList
    if (!namedArguments.isEmpty) {
      session.sql(
        sql.getQuery,
        namedArguments.asScala.toMap.transform((_, e) => Column(transformExpression(e))),
        tracker)
    } else if (!posArguments.isEmpty) {
      session.sql(
        sql.getQuery,
        posArguments.asScala.map(e => Column(transformExpression(e))).toArray,
        tracker)
    } else if (!args.isEmpty) {
      session.sql(
        sql.getQuery,
        args.asScala.toMap.transform((_, v) => transformLiteral(v)),
        tracker)
    } else if (!posArgs.isEmpty) {
      session.sql(sql.getQuery, posArgs.asScala.map(transformLiteral).toArray, tracker)
    } else {
      session.sql(sql.getQuery, Map.empty[String, Any], tracker)
    }
  }

  private def handleRegisterUserDefinedFunction(
      fun: proto.CommonInlineUserDefinedFunction): Unit = {
    fun.getFunctionCase match {
      case proto.CommonInlineUserDefinedFunction.FunctionCase.PYTHON_UDF =>
        handleRegisterPythonUDF(fun)
      case proto.CommonInlineUserDefinedFunction.FunctionCase.JAVA_UDF =>
        handleRegisterJavaUDF(fun)
      case proto.CommonInlineUserDefinedFunction.FunctionCase.SCALAR_SCALA_UDF =>
        handleRegisterScalaUDF(fun)
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, fun.getDescriptorForType)
    }
    executeHolder.eventsManager.postFinished()
  }

  private def handleRegisterUserDefinedTableFunction(
      fun: proto.CommonInlineUserDefinedTableFunction): Unit = {
    fun.getFunctionCase match {
      case proto.CommonInlineUserDefinedTableFunction.FunctionCase.PYTHON_UDTF =>
        val function = createPythonUserDefinedTableFunction(fun)
        session.udtf.registerPython(fun.getFunctionName, function)
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, fun.getDescriptorForType)
    }
    executeHolder.eventsManager.postFinished()
  }

  private def handleRegisterUserDefinedDataSource(
      fun: proto.CommonInlineUserDefinedDataSource): Unit = {
    fun.getDataSourceCase match {
      case proto.CommonInlineUserDefinedDataSource.DataSourceCase.PYTHON_DATA_SOURCE =>
        val ds = fun.getPythonDataSource
        // A client that does not set the lookup fields registers no lookup support.
        val dataSource = UserDefinedPythonDataSource(
          transformPythonDataSource(ds),
          implementsLookupReader = ds.getImplementsLookupReader,
          implementsReader = ds.getImplementsReader)
        session.dataSource.registerPython(fun.getName, dataSource)
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, fun.getDescriptorForType)
    }
    executeHolder.eventsManager.postFinished()
  }

  private def createPythonUserDefinedTableFunction(
      fun: proto.CommonInlineUserDefinedTableFunction): UserDefinedPythonTableFunction = {
    val udtf = fun.getPythonUdtf
    val returnType = if (udtf.hasReturnType) {
      transformDataType(udtf.getReturnType) match {
        case s: StructType => Some(s)
        case dt => throw InvalidInputErrors.invalidSchemaTypeNonStruct(dt)
      }
    } else {
      None
    }

    UserDefinedPythonTableFunction(
      name = fun.getFunctionName,
      func = transformPythonTableFunction(udtf),
      returnType = returnType,
      pythonEvalType = udtf.getEvalType,
      udfDeterministic = fun.getDeterministic)
  }

  private def handleRegisterPythonUDF(fun: proto.CommonInlineUserDefinedFunction): Unit = {
    val udpf = createUserDefinedPythonFunction(fun)
    session.udf.registerPython(fun.getFunctionName, udpf)
  }

  private def handleRegisterJavaUDF(fun: proto.CommonInlineUserDefinedFunction): Unit = {
    val udf = fun.getJavaUdf
    val dataType = if (udf.hasOutputType) {
      transformDataType(udf.getOutputType)
    } else {
      null
    }
    if (udf.getAggregate) {
      session.udf.registerJavaUDAF(fun.getFunctionName, udf.getClassName)
    } else {
      session.udf.registerJava(fun.getFunctionName, udf.getClassName, dataType)
    }
  }

  private def handleRegisterScalaUDF(fun: proto.CommonInlineUserDefinedFunction): Unit = {
    val udf = transformScalaFunction(fun)
    session.udf.register(fun.getFunctionName, udf)
  }

  private def handleCommandPlugin(extension: ProtoAny): Unit = {
    SparkConnectPluginRegistry.commandRegistry
      // Lazily traverse the collection.
      .view
      // Apply the transformation.
      .map(p => p.process(extension.toByteArray, this))
      // Find the first non-empty transformation or throw.
      .find(_ == true)
      .getOrElse(throw InvalidInputErrors.noHandlerFoundForExtension(extension.getTypeUrl))
    executeHolder.eventsManager.postFinished()
  }

  private def transformCreateViewCommand(
      createView: proto.CreateDataFrameViewCommand): LogicalPlan = {
    val viewType = if (createView.getIsGlobal) GlobalTempView else LocalTempView

    val tableIdentifier =
      try {
        parser.parseTableIdentifier(createView.getName)
      } catch {
        case _: ParseException =>
          throw QueryCompilationErrors.invalidViewNameError(createView.getName)
      }

    CreateViewCommand(
      name = tableIdentifier,
      userSpecifiedColumns = Nil,
      comment = None,
      collation = None,
      properties = Map.empty,
      originalText = None,
      plan = transformRelation(createView.getInput),
      allowExisting = false,
      replace = createView.getReplace,
      viewType = viewType)
  }

  /**
   * Transforms the write operation.
   *
   * The input write operation contains a reference to the input plan and transforms it to the
   * corresponding logical plan. Afterwards, creates the DataFrameWriter and translates the
   * parameters of the WriteOperation into the corresponding methods calls.
   *
   * @param writeOperation
   */
  private def transformWriteOperation(writeOperation: proto.WriteOperation)(
      tracker: QueryPlanningTracker): LogicalPlan = {
    // Transform the input plan into the logical plan.
    val plan = transformRelation(writeOperation.getInput)
    // And create a Dataset from the plan.
    val dataset = Dataset.ofRows(session, plan, tracker)

    val w = dataset.write.asInstanceOf[DataFrameWriter[_]]
    if (writeOperation.getMode != proto.WriteOperation.SaveMode.SAVE_MODE_UNSPECIFIED) {
      w.mode(SaveModeConverter.toSaveMode(writeOperation.getMode))
    }

    if (writeOperation.getOptionsCount > 0) {
      writeOperation.getOptionsMap.asScala.foreach { case (key, value) => w.option(key, value) }
    }

    if (writeOperation.getSortColumnNamesCount > 0) {
      val names = writeOperation.getSortColumnNamesList.asScala
      w.sortBy(names.head, names.tail.toSeq: _*)
    }

    if (writeOperation.hasBucketBy) {
      val op = writeOperation.getBucketBy
      val cols = op.getBucketColumnNamesList.asScala
      w.bucketBy(op.getNumBuckets, cols.head, cols.tail.toSeq: _*)
    }

    if (writeOperation.getPartitioningColumnsCount > 0) {
      val names = writeOperation.getPartitioningColumnsList.asScala
      w.partitionBy(names.toSeq: _*)
    }

    if (writeOperation.getClusteringColumnsCount > 0) {
      val names = writeOperation.getClusteringColumnsList.asScala
      w.clusterBy(names.head, names.tail.toSeq: _*)
    }

    if (writeOperation.hasSource) {
      w.format(writeOperation.getSource)
    }

    if (writeOperation.getWithSchemaEvolution) {
      w.withSchemaEvolution()
    }

    writeOperation.getSaveTypeCase match {
      case proto.WriteOperation.SaveTypeCase.SAVETYPE_NOT_SET => w.saveCommand(None)
      case proto.WriteOperation.SaveTypeCase.PATH =>
        w.saveCommand(Some(writeOperation.getPath))
      case proto.WriteOperation.SaveTypeCase.TABLE =>
        val tableName = writeOperation.getTable.getTableName
        writeOperation.getTable.getSaveMethod match {
          case proto.WriteOperation.SaveTable.TableSaveMethod.TABLE_SAVE_METHOD_SAVE_AS_TABLE =>
            w.saveAsTableCommand(tableName)
          case proto.WriteOperation.SaveTable.TableSaveMethod.TABLE_SAVE_METHOD_INSERT_INTO =>
            w.insertIntoCommand(tableName)
          case other => throw InvalidInputErrors.invalidEnum(other)
        }
      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, writeOperation.getDescriptorForType)
    }
  }

  private def transformAndRunCommand(transformer: QueryPlanningTracker => LogicalPlan): Unit = {
    val tracker = executeHolder.eventsManager.createQueryPlanningTracker()
    val qe = new QueryExecution(session, transformer(tracker), tracker)
    qe.assertCommandExecuted()
    executeHolder.eventsManager.postFinished()
  }

  /**
   * Transforms the write operation.
   *
   * The input write operation contains a reference to the input plan and transforms it to the
   * corresponding logical plan. Afterwards, creates the DataFrameWriter and translates the
   * parameters of the WriteOperation into the corresponding methods calls.
   *
   * @param writeOperation
   */
  private def transformWriteOperationV2(writeOperation: proto.WriteOperationV2)(
      tracker: QueryPlanningTracker): LogicalPlan = {
    // Transform the input plan into the logical plan.
    val plan = transformRelation(writeOperation.getInput)
    // And create a Dataset from the plan.
    val dataset = Dataset.ofRows(session, plan, tracker)

    val w = dataset.writeTo(table = writeOperation.getTableName)

    if (writeOperation.getOptionsCount > 0) {
      writeOperation.getOptionsMap.asScala.foreach { case (key, value) => w.option(key, value) }
    }

    if (writeOperation.getTablePropertiesCount > 0) {
      writeOperation.getTablePropertiesMap.asScala.foreach { case (key, value) =>
        w.tableProperty(key, value)
      }
    }

    if (writeOperation.getPartitioningColumnsCount > 0) {
      val names = writeOperation.getPartitioningColumnsList.asScala
        .map(transformExpression)
        .map(Column(_))
        .toSeq
      w.partitionedBy(names.head, names.tail: _*)
    }

    if (writeOperation.getClusteringColumnsCount > 0) {
      val names = writeOperation.getClusteringColumnsList.asScala
      w.clusterBy(names.head, names.tail.toSeq: _*)
    }

    if (writeOperation.getWithSchemaEvolution) {
      w.withSchemaEvolution()
    }

    writeOperation.getMode match {
      case proto.WriteOperationV2.Mode.MODE_CREATE =>
        if (writeOperation.hasProvider) {
          w.using(writeOperation.getProvider)
        }
        w.createCommand()
      case proto.WriteOperationV2.Mode.MODE_OVERWRITE =>
        w.overwriteCommand(Column(transformExpression(writeOperation.getOverwriteCondition)))
      case proto.WriteOperationV2.Mode.MODE_OVERWRITE_PARTITIONS =>
        w.overwritePartitionsCommand()
      case proto.WriteOperationV2.Mode.MODE_APPEND =>
        w.appendCommand()
      case proto.WriteOperationV2.Mode.MODE_REPLACE =>
        if (writeOperation.hasProvider) {
          w.using(writeOperation.getProvider)
        }
        w.replaceCommand(orCreate = false)
      case proto.WriteOperationV2.Mode.MODE_CREATE_OR_REPLACE =>
        if (writeOperation.hasProvider) {
          w.using(writeOperation.getProvider)
        }
        w.replaceCommand(orCreate = true)
      case other =>
        throw InvalidInputErrors.invalidEnum(other)
    }
  }

  private def handleWriteStreamOperationStart(
      writeOp: WriteStreamOperationStart,
      responseObserver: StreamObserver[ExecutePlanResponse]): Unit = {
    val plan = transformRelation(writeOp.getInput)
    val tracker = executeHolder.eventsManager.createQueryPlanningTracker()
    val dataset = Dataset.ofRows(session, plan, tracker)
    // Call manually as writeStream does not trigger ReadyForExecution
    tracker.setReadyForExecution()

    val writer = dataset.writeStream

    if (writeOp.getFormat.nonEmpty) {
      writer.format(writeOp.getFormat)
    }

    writer.options(writeOp.getOptionsMap)

    if (writeOp.getPartitioningColumnNamesCount > 0) {
      writer.partitionBy(writeOp.getPartitioningColumnNamesList.asScala.toList: _*)
    }

    if (writeOp.getClusteringColumnNamesCount > 0) {
      writer.clusterBy(writeOp.getClusteringColumnNamesList.asScala.toList: _*)
    }

    writeOp.getTriggerCase match {
      case TriggerCase.PROCESSING_TIME_INTERVAL =>
        writer.trigger(Trigger.ProcessingTime(writeOp.getProcessingTimeInterval))
      case TriggerCase.AVAILABLE_NOW =>
        writer.trigger(Trigger.AvailableNow())
      case TriggerCase.ONCE =>
        writer.trigger(Trigger.Once())
      case TriggerCase.CONTINUOUS_CHECKPOINT_INTERVAL =>
        writer.trigger(Trigger.Continuous(writeOp.getContinuousCheckpointInterval))
      case TriggerCase.REAL_TIME_BATCH_DURATION =>
        writer.trigger(Trigger.RealTime(writeOp.getRealTimeBatchDuration))
      case TriggerCase.TRIGGER_NOT_SET =>
    }

    if (writeOp.getOutputMode.nonEmpty) {
      writer.outputMode(writeOp.getOutputMode)
    }

    if (writeOp.getQueryName.nonEmpty) {
      writer.queryName(writeOp.getQueryName)
    }

    if (writeOp.hasForeachWriter) {
      if (writeOp.getForeachWriter.hasPythonFunction) {
        val foreach = writeOp.getForeachWriter.getPythonFunction
        val pythonFcn = transformPythonFunction(foreach)
        writer.foreachImplementation(
          new PythonForeachWriter(pythonFcn, dataset.schema).asInstanceOf[ForeachWriter[Any]])
      } else {
        val foreachWriterPkt = unpackForeachWriter(writeOp.getForeachWriter.getScalaFunction)
        val clientWriter = foreachWriterPkt.foreachWriter
        val encoder: Option[ExpressionEncoder[Any]] = Try(
          ExpressionEncoder(
            foreachWriterPkt.datasetEncoder.asInstanceOf[AgnosticEncoder[Any]])).toOption
        writer.foreachImplementation(clientWriter.asInstanceOf[ForeachWriter[Any]], encoder)
      }
    }

    // This is filled when a foreachBatch runner is started (Python or Scala).
    var foreachBatchRunnerCleaner: Option[AutoCloseable] = None
    // Filled when foreachBatch is used, to set query id after query starts.
    var foreachBatchQueryIdRef: Option[AtomicReference[String]] = None

    if (writeOp.hasForeachBatch) {
      val foreachBatchFn = writeOp.getForeachBatch.getFunctionCase match {
        case StreamingForeachFunction.FunctionCase.PYTHON_FUNCTION =>
          val pythonFn = transformPythonFunction(writeOp.getForeachBatch.getPythonFunction)
          val (fn, cleaner, queryIdRef) =
            StreamingForeachBatchHelper.pythonForeachBatchWrapper(
              pythonFn,
              sessionHolder,
              executeHolder.sparkSessionTags)
          foreachBatchRunnerCleaner = Some(cleaner)
          foreachBatchQueryIdRef = Some(queryIdRef)
          fn

        case StreamingForeachFunction.FunctionCase.SCALA_FUNCTION =>
          val (fn, cleaner, queryIdRef) = StreamingForeachBatchHelper.scalaForeachBatchWrapper(
            writeOp.getForeachBatch.getScalaFunction.getPayload.toByteArray,
            sessionHolder)
          foreachBatchRunnerCleaner = Some(cleaner)
          foreachBatchQueryIdRef = Some(queryIdRef)
          fn

        case other =>
          throw InvalidInputErrors.invalidOneOfField(
            other,
            writeOp.getForeachBatch.getDescriptorForType)
      }

      writer.foreachBatch(foreachBatchFn)
    }

    val query =
      try {
        writeOp.getPath match {
          case "" if writeOp.hasTableName => writer.toTable(writeOp.getTableName)
          case "" => writer.start()
          case path => writer.start(path)
        }
      } catch {
        case NonFatal(ex) => // Failed to start the query, clean up foreach runner if any.
          logInfo(
            log"Removing foreachBatch worker, query failed to start " +
              log"for session ${MDC(SESSION_ID, sessionId)}.")
          foreachBatchRunnerCleaner.foreach(_.close())
          throw ex
      }

    // Set the query id so the sanity check in dataFrameCachingWrapper can use it.
    foreachBatchQueryIdRef.foreach(_.set(query.id.toString))
    // Register the cleaner with the query if foreachBatch is used. Do this before
    // registerNewStreamingQuery so that if that call throws, the cleaner is already wired to reap
    // the cloned SessionHolder a batch may have created (it never expires by inactivity, so an
    // unregistered one would leak until server shutdown).
    foreachBatchRunnerCleaner.foreach { cleaner =>
      sessionHolder.streamingForeachBatchRunnerCleanerCache.registerCleanerForQuery(
        query,
        cleaner)
    }
    // Register the new query so that its reference is cached and is stopped on session timeout.
    SparkConnectService.streamingSessionManager.registerNewStreamingQuery(
      sessionHolder,
      query,
      executeHolder.sparkSessionTags,
      executeHolder.operationId)
    executeHolder.eventsManager.postFinished()

    val resultBuilder = WriteStreamOperationStartResult
      .newBuilder()
      .setQueryId(
        StreamingQueryInstanceId
          .newBuilder()
          .setId(query.id.toString)
          .setRunId(query.runId.toString)
          .build())
      .setName(Option(query.name).getOrElse(""))

    // The query started event for this query is sent to the client, and is handled by
    // the client side listeners before client's DataStreamWriter.start() returns.
    // This is to ensure that the onQueryStarted call back is called before the start() call, which
    // is defined in the onQueryStarted API.
    // So the flow is:
    // 1. On the server side, the query is started above.
    // 2. Per the contract of the onQueryStarted API, the queryStartedEvent is added to the
    //    streamingServersideListenerHolder.streamingQueryStartedEventCache, by the onQueryStarted
    //    call back of streamingServersideListenerHolder.streamingQueryServerSideListener.
    // 3. The queryStartedEvent is sent to the client.
    // 4. The client side listener handles the queryStartedEvent and calls the onQueryStarted API,
    //    before the client side DataStreamWriter.start().
    // This way we ensure that the onQueryStarted API is called before the start() call in Connect.
    val queryStartedEvent = Option(
      sessionHolder.streamingServersideListenerHolder.streamingQueryStartedEventCache.remove(
        query.runId.toString))
    queryStartedEvent.foreach {
      logInfo(
        log"[SessionId: ${MDC(LogKeys.SESSION_ID, sessionId)}]" +
          log"[UserId: ${MDC(LogKeys.USER_ID, userId)}] " +
          log"[operationId: ${MDC(LogKeys.OPERATION_ID, executeHolder.operationId)}] " +
          log"[query id: ${MDC(LogKeys.QUERY_ID, query.id)}]" +
          log"[query runId: ${MDC(LogKeys.QUERY_RUN_ID, query.runId)}] " +
          log"Adding QueryStartedEvent to response")
      e => resultBuilder.setQueryStartedEventJson(e.json)
    }

    responseObserver.onNext(
      ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setWriteStreamOperationStartResult(resultBuilder.build())
        .build())
  }

  private def handleStreamingQueryCommand(
      command: StreamingQueryCommand,
      responseObserver: StreamObserver[ExecutePlanResponse]): Unit = {

    val id = command.getQueryId.getId
    val runId = command.getQueryId.getRunId

    val respBuilder = StreamingQueryCommandResult
      .newBuilder()
      .setQueryId(command.getQueryId)

    // Find the query in connect service level cache, otherwise check session's active streams.
    val query = SparkConnectService.streamingSessionManager
      // Common case: query is cached in the cache.
      .getCachedQuery(id, runId, executeHolder.sparkSessionTags, session)
      .map(_.query)
      .orElse { // Else try to find it in active streams. Mostly will not be found here either.
        Option(session.streams.get(id))
      } match {
      case Some(query) if query.runId.toString == runId =>
        query
      case Some(query) =>
        throw InvalidInputErrors.streamingQueryRunIdMismatch(id, runId, query.runId.toString)
      case None =>
        throw InvalidInputErrors.streamingQueryNotFound(id)
    }

    command.getCommandCase match {
      case StreamingQueryCommand.CommandCase.STATUS =>
        val queryStatus = query.status

        val statusResult = StreamingQueryCommandResult.StatusResult
          .newBuilder()
          .setStatusMessage(queryStatus.message)
          .setIsDataAvailable(queryStatus.isDataAvailable)
          .setIsTriggerActive(queryStatus.isTriggerActive)
          .setIsActive(query.isActive)
          .build()

        respBuilder.setStatus(statusResult)

      case StreamingQueryCommand.CommandCase.LAST_PROGRESS |
          StreamingQueryCommand.CommandCase.RECENT_PROGRESS =>
        val progressReports = if (command.getLastProgress) {
          Option(query.lastProgress).toSeq
        } else {
          query.recentProgress.toImmutableArraySeq
        }
        respBuilder.setRecentProgress(
          StreamingQueryCommandResult.RecentProgressResult
            .newBuilder()
            .addAllRecentProgressJson(
              progressReports.map(StreamingQueryProgress.jsonString).asJava)
            .build())

      case StreamingQueryCommand.CommandCase.STOP =>
        query.stop()

      case StreamingQueryCommand.CommandCase.PROCESS_ALL_AVAILABLE =>
        // This might take a long time, Spark-connect client keeps this connection alive.
        query.processAllAvailable()

      case StreamingQueryCommand.CommandCase.EXPLAIN =>
        val result = query match {
          case q: StreamingQueryWrapper =>
            q.streamingQuery.explainInternal(command.getExplain.getExtended)
          case _ =>
            throw SparkException.internalError(s"Unexpected type for streaming query: $query")
        }
        val explain = StreamingQueryCommandResult.ExplainResult
          .newBuilder()
          .setResult(result)
          .build()
        respBuilder.setExplain(explain)

      case StreamingQueryCommand.CommandCase.EXCEPTION =>
        val result = query.exception
        if (result.isDefined) {
          // Throw StreamingQueryException directly and rely on error translation on the
          // client-side to reconstruct the exception. Keep the remaining implementation
          // for backward-compatibility
          if (!command.getException) {
            throw result.get
          }
          val e = result.get
          val exception_builder = StreamingQueryCommandResult.ExceptionResult
            .newBuilder()
          exception_builder
            .setExceptionMessage(e.toString())
            .setErrorClass(e.getCondition)

          val stackTrace = Option(Utils.stackTraceToString(e))
          stackTrace.foreach { s =>
            exception_builder.setStackTrace(s)
          }
          respBuilder.setException(exception_builder.build())
        }

      case StreamingQueryCommand.CommandCase.AWAIT_TERMINATION =>
        val timeout = if (command.getAwaitTermination.hasTimeoutMs) {
          Some(command.getAwaitTermination.getTimeoutMs)
        } else {
          None
        }
        val terminated = handleStreamingAwaitTermination(query, timeout)
        respBuilder.getAwaitTerminationBuilder.setTerminated(terminated)

      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, command.getDescriptorForType)
    }

    executeHolder.eventsManager.postFinished()
    responseObserver.onNext(
      ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setStreamingQueryCommandResult(respBuilder.build())
        .build())
  }

  /**
   * A helper function to handle streaming awaitTermination(). awaitTermination() can be a long
   * running command. In this function, we periodically check if the RPC call has been cancelled.
   * If so, we can stop the operation and release resources early.
   * @param query
   *   the query waits to be terminated
   * @param timeoutOptionMs
   *   optional. Timeout to wait for termination. If None, no timeout is set
   * @return
   *   if the query has terminated
   */
  private def handleStreamingAwaitTermination(
      query: StreamingQuery,
      timeoutOptionMs: Option[Long]): Boolean = {
    // How often to check if RPC is cancelled and call awaitTermination()
    val awaitTerminationIntervalMs = 10000
    val startTimeMs = System.currentTimeMillis()

    val timeoutTotalMs = timeoutOptionMs.getOrElse(Long.MaxValue)
    var timeoutLeftMs = timeoutTotalMs
    require(timeoutLeftMs > 0, "Timeout has to be positive")

    val grpcContext = Context.current
    while (!grpcContext.isCancelled) {
      val awaitTimeMs = math.min(awaitTerminationIntervalMs, timeoutLeftMs)

      val terminated = query.awaitTermination(awaitTimeMs)
      if (terminated) {
        return true
      }

      timeoutLeftMs = timeoutTotalMs - (System.currentTimeMillis() - startTimeMs)
      if (timeoutLeftMs <= 0) {
        return false
      }
    }

    // gRPC is cancelled
    logWarning("RPC context is cancelled when executing awaitTermination()")
    throw new StatusRuntimeException(Status.CANCELLED)
  }

  private def buildStreamingQueryInstance(query: StreamingQuery): StreamingQueryInstance = {
    val builder = StreamingQueryInstance
      .newBuilder()
      .setId(
        StreamingQueryInstanceId
          .newBuilder()
          .setId(query.id.toString)
          .setRunId(query.runId.toString)
          .build())
    if (query.name != null) {
      builder.setName(query.name)
    }
    builder.build()
  }

  private def handleStreamingQueryManagerCommand(
      command: StreamingQueryManagerCommand,
      responseObserver: StreamObserver[ExecutePlanResponse]): Unit = {
    val respBuilder = StreamingQueryManagerCommandResult.newBuilder()

    command.getCommandCase match {
      case StreamingQueryManagerCommand.CommandCase.ACTIVE =>
        val active_queries = session.streams.active
        respBuilder.getActiveBuilder.addAllActiveQueries(
          active_queries
            .map(query => buildStreamingQueryInstance(query))
            .toImmutableArraySeq
            .asJava)

      case StreamingQueryManagerCommand.CommandCase.GET_QUERY =>
        Option(session.streams.get(command.getGetQuery)).foreach { q =>
          respBuilder.setQuery(buildStreamingQueryInstance(q))
        }

      case StreamingQueryManagerCommand.CommandCase.AWAIT_ANY_TERMINATION =>
        if (command.getAwaitAnyTermination.hasTimeoutMs) {
          val terminated =
            session.streams.awaitAnyTermination(command.getAwaitAnyTermination.getTimeoutMs)
          respBuilder.getAwaitAnyTerminationBuilder.setTerminated(terminated)
        } else {
          session.streams.awaitAnyTermination()
          respBuilder.getAwaitAnyTerminationBuilder.setTerminated(true)
        }

      case StreamingQueryManagerCommand.CommandCase.RESET_TERMINATED =>
        session.streams.resetTerminated()
        respBuilder.setResetTerminated(true)

      case StreamingQueryManagerCommand.CommandCase.ADD_LISTENER =>
        val listener = if (command.getAddListener.hasPythonListenerPayload) {
          new PythonStreamingQueryListener(
            transformPythonFunction(command.getAddListener.getPythonListenerPayload),
            sessionHolder)
        } else {
          val listenerPacket = Utils
            .deserialize[StreamingListenerPacket](
              command.getAddListener.getListenerPayload.toByteArray,
              Utils.getContextOrSparkClassLoader)

          listenerPacket.listener.asInstanceOf[StreamingQueryListener]
        }

        val id = command.getAddListener.getId
        sessionHolder.cacheListenerById(id, listener)
        session.streams.addListener(listener)
        respBuilder.setAddListener(true)

      case StreamingQueryManagerCommand.CommandCase.REMOVE_LISTENER =>
        val listenerId = command.getRemoveListener.getId
        sessionHolder.getListener(listenerId) match {
          case Some(listener) =>
            session.streams.removeListener(listener)
            sessionHolder.removeCachedListener(listenerId)
            respBuilder.setRemoveListener(true)
          case None =>
            respBuilder.setRemoveListener(false)
        }

      case StreamingQueryManagerCommand.CommandCase.LIST_LISTENERS =>
        respBuilder.getListListenersBuilder
          .addAllListenerIds(sessionHolder.listListenerIds().asJava)

      case other =>
        throw InvalidInputErrors.invalidOneOfField(other, command.getDescriptorForType)
    }

    executeHolder.eventsManager.postFinished()
    responseObserver.onNext(
      ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setStreamingQueryManagerCommandResult(respBuilder.build())
        .build())
  }

  private def handleGetResourcesCommand(
      responseObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = {
    executeHolder.eventsManager.postFinished()
    responseObserver.onNext(
      proto.ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setGetResourcesCommandResult(
          proto.GetResourcesCommandResult
            .newBuilder()
            .putAllResources(
              session.sparkContext.resources.toMap
                .transform((_, resource) =>
                  proto.ResourceInformation
                    .newBuilder()
                    .setName(resource.name)
                    .addAllAddresses(resource.addresses.toImmutableArraySeq.asJava)
                    .build())
                .asJava)
            .build())
        .build())
  }

  private def handleCreateResourceProfileCommand(
      createResourceProfileCommand: CreateResourceProfileCommand,
      responseObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = {
    val rp = createResourceProfileCommand.getProfile
    val ereqs = rp.getExecutorResourcesMap.asScala.map { case (name, res) =>
      name -> new ExecutorResourceRequest(
        res.getResourceName,
        res.getAmount,
        res.getDiscoveryScript,
        res.getVendor)
    }.toMap
    val treqs = rp.getTaskResourcesMap.asScala.map { case (name, res) =>
      name -> new TaskResourceRequest(res.getResourceName, res.getAmount)
    }.toMap

    // Create the ResourceProfile and register it, reusing an already-registered profile with
    // equal resources if one exists so that equivalent profiles share a single id (and thus
    // can reuse the same executors instead of triggering new allocations).
    val newProfile = if (ereqs.isEmpty) {
      new TaskResourceProfile(treqs)
    } else {
      new ResourceProfile(ereqs, treqs)
    }
    val profile =
      session.sparkContext.resourceProfileManager.getOrAddEquivalentProfile(newProfile)

    executeHolder.eventsManager.postFinished()
    responseObserver.onNext(
      proto.ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setCreateResourceProfileCommandResult(
          proto.CreateResourceProfileCommandResult
            .newBuilder()
            .setProfileId(profile.id)
            .build())
        .build())
  }

  private def handleCheckpointCommand(
      checkpointCommand: CheckpointCommand,
      responseObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = {
    def dataFrameAlreadyExists(dfId: String): InvalidPlanInput =
      InvalidPlanInput(
        "CONNECT_INVALID_PLAN.DATAFRAME_ALREADY_EXISTS",
        Map("dfId" -> dfId, "sessionId" -> sessionId))

    val dfId = if (checkpointCommand.hasRelationId) {
      if (checkpointCommand.getRelationId.isEmpty) {
        throw InvalidPlanInput("CONNECT_INVALID_PLAN.CHECKPOINT_RELATION_ID_EMPTY", Map.empty)
      }
      // Reject an ID in use before running the checkpoint, which can be expensive.
      if (sessionHolder.dataFrameCache.containsKey(checkpointCommand.getRelationId)) {
        throw dataFrameAlreadyExists(checkpointCommand.getRelationId)
      }
      checkpointCommand.getRelationId
    } else {
      UUID.randomUUID().toString
    }
    val target = Dataset
      .ofRows(session, transformRelation(checkpointCommand.getRelation))
    val checkpointed = if (checkpointCommand.getLocal) {
      if (checkpointCommand.hasStorageLevel) {
        target.localCheckpoint(
          eager = checkpointCommand.getEager,
          storageLevel =
            StorageLevelProtoConverter.toStorageLevel(checkpointCommand.getStorageLevel))
      } else {
        target.localCheckpoint(eager = checkpointCommand.getEager)
      }
    } else {
      target.checkpoint(eager = checkpointCommand.getEager)
    }

    logInfo(log"Caching DataFrame with id ${MDC(DATAFRAME_ID, dfId)}")
    // Another request can have cached the same ID while the checkpoint was running.
    if (sessionHolder.dataFrameCache.putIfAbsent(dfId, checkpointed) != null) {
      throw dataFrameAlreadyExists(dfId)
    }

    executeHolder.eventsManager.postFinished()
    responseObserver.onNext(
      proto.ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setCheckpointCommandResult(
          proto.CheckpointCommandResult
            .newBuilder()
            .setRelation(proto.CachedRemoteRelation.newBuilder().setRelationId(dfId).build())
            .build())
        .build())
  }

  private def handleLoadOrComputeDataFrameCommand(
      command: proto.LoadOrComputeDataFrameCommand,
      responseObserver: StreamObserver[proto.ExecutePlanResponse]): Unit = {
    val materialized = if (command.hasRelation) {
      session.materializeDataFrame(
        Dataset.ofRows(session, transformRelation(command.getRelation)),
        command.getPath)
      true
    } else {
      session.isDataFrameMaterialized(command.getPath)
    }

    executeHolder.eventsManager.postFinished()
    responseObserver.onNext(
      proto.ExecutePlanResponse
        .newBuilder()
        .setSessionId(sessionId)
        .setServerSideSessionId(sessionHolder.serverSessionId)
        .setLoadOrComputeDataframeCommandResult(
          proto.LoadOrComputeDataFrameCommandResult
            .newBuilder()
            .setMaterialized(materialized)
            .build())
        .build())
  }

  private def handleRemoveCachedRemoteRelationCommand(
      removeCachedRemoteRelationCommand: proto.RemoveCachedRemoteRelationCommand): Unit = {
    val dfId = removeCachedRemoteRelationCommand.getRelation.getRelationId
    logInfo(log"Removing DataFrame with id ${MDC(DATAFRAME_ID, dfId)} from the cache")
    sessionHolder.removeCachedDataFrame(dfId)
    executeHolder.eventsManager.postFinished()
  }

  private def transformMergeIntoTableCommand(cmd: proto.MergeIntoTableCommand)(
      tracker: QueryPlanningTracker): LogicalPlan = {
    def transformActions(actions: java.util.List[proto.Expression]): Seq[MergeAction] =
      actions.asScala.map(transformExpression).map(_.asInstanceOf[MergeAction]).toSeq

    val matchedActions = transformActions(cmd.getMatchActionsList)
    val notMatchedActions = transformActions(cmd.getNotMatchedActionsList)
    val notMatchedBySourceActions = transformActions(cmd.getNotMatchedBySourceActionsList)

    val sourceDs = Dataset.ofRows(session, transformRelation(cmd.getSourceTablePlan), tracker)
    val mergeInto = sourceDs
      .mergeInto(cmd.getTargetTableName, Column(transformExpression(cmd.getMergeCondition)))
      .asInstanceOf[MergeIntoWriter[Row]]
    mergeInto.matchedActions ++= matchedActions
    mergeInto.notMatchedActions ++= notMatchedActions
    mergeInto.notMatchedBySourceActions ++= notMatchedBySourceActions
    if (cmd.getWithSchemaEvolution) {
      mergeInto.withSchemaEvolution()
    }
    mergeInto.mergeCommand()
  }

  private val emptyLocalRelation = LocalRelation(
    output = AttributeReference("value", StringType, false)() :: Nil,
    data = Seq.empty)

  private def transformCurrentDatabase(): LogicalPlan = {
    session.createDataset(session.catalog.currentDatabase :: Nil)(Encoders.STRING).logicalPlan
  }

  private def transformSetCurrentDatabase(
      getSetCurrentDatabase: proto.SetCurrentDatabase): LogicalPlan = {
    session.catalog.setCurrentDatabase(getSetCurrentDatabase.getDbName)
    emptyLocalRelation
  }

  private def transformListDatabases(getListDatabases: proto.ListDatabases): LogicalPlan = {
    if (getListDatabases.hasPattern) {
      session.catalog.listDatabases(getListDatabases.getPattern).logicalPlan
    } else {
      session.catalog.listDatabases().logicalPlan
    }
  }

  private def transformListTables(getListTables: proto.ListTables): LogicalPlan = {
    if (getListTables.hasDbName) {
      if (getListTables.hasPattern) {
        session.catalog.listTables(getListTables.getDbName, getListTables.getPattern).logicalPlan
      } else {
        session.catalog.listTables(getListTables.getDbName).logicalPlan
      }
    } else if (getListTables.hasPattern) {
      val currentDatabase = session.catalog.currentDatabase
      session.catalog.listTables(currentDatabase, getListTables.getPattern).logicalPlan
    } else {
      session.catalog.listTables().logicalPlan
    }
  }

  private def transformListFunctions(getListFunctions: proto.ListFunctions): LogicalPlan = {
    if (getListFunctions.hasDbName) {
      if (getListFunctions.hasPattern) {
        session.catalog
          .listFunctions(getListFunctions.getDbName, getListFunctions.getPattern)
          .logicalPlan
      } else {
        session.catalog.listFunctions(getListFunctions.getDbName).logicalPlan
      }
    } else if (getListFunctions.hasPattern) {
      val currentDatabase = session.catalog.currentDatabase
      session.catalog.listFunctions(currentDatabase, getListFunctions.getPattern).logicalPlan
    } else {
      session.catalog.listFunctions().logicalPlan
    }
  }

  private def transformListColumns(getListColumns: proto.ListColumns): LogicalPlan = {
    if (getListColumns.hasDbName) {
      session.catalog
        .listColumns(dbName = getListColumns.getDbName, tableName = getListColumns.getTableName)
        .logicalPlan
    } else {
      session.catalog.listColumns(getListColumns.getTableName).logicalPlan
    }
  }

  private def transformGetDatabase(getGetDatabase: proto.GetDatabase): LogicalPlan = {
    Catalog
      .makeDataset(session.catalog.getDatabase(getGetDatabase.getDbName) :: Nil, session)
      .logicalPlan
  }

  private def transformGetTable(getGetTable: proto.GetTable): LogicalPlan = {
    if (getGetTable.hasDbName) {
      Catalog
        .makeDataset(
          session.catalog.getTable(
            dbName = getGetTable.getDbName,
            tableName = getGetTable.getTableName) :: Nil,
          session)
        .logicalPlan
    } else {
      Catalog
        .makeDataset(session.catalog.getTable(getGetTable.getTableName) :: Nil, session)
        .logicalPlan
    }
  }

  private def transformGetFunction(getGetFunction: proto.GetFunction): LogicalPlan = {
    if (getGetFunction.hasDbName) {
      Catalog
        .makeDataset(
          session.catalog.getFunction(
            dbName = getGetFunction.getDbName,
            functionName = getGetFunction.getFunctionName) :: Nil,
          session)
        .logicalPlan
    } else {
      Catalog
        .makeDataset(session.catalog.getFunction(getGetFunction.getFunctionName) :: Nil, session)
        .logicalPlan
    }
  }

  private def transformDatabaseExists(getDatabaseExists: proto.DatabaseExists): LogicalPlan = {
    session
      .createDataset(session.catalog.databaseExists(getDatabaseExists.getDbName) :: Nil)(
        Encoders.scalaBoolean)
      .logicalPlan
  }

  private def transformTableExists(getTableExists: proto.TableExists): LogicalPlan = {
    if (getTableExists.hasDbName) {
      session
        .createDataset(
          session.catalog.tableExists(
            dbName = getTableExists.getDbName,
            tableName = getTableExists.getTableName) :: Nil)(Encoders.scalaBoolean)
        .logicalPlan
    } else {
      session
        .createDataset(session.catalog.tableExists(getTableExists.getTableName) :: Nil)(
          Encoders.scalaBoolean)
        .logicalPlan
    }
  }

  private def transformFunctionExists(getFunctionExists: proto.FunctionExists): LogicalPlan = {
    if (getFunctionExists.hasDbName) {
      session
        .createDataset(
          session.catalog.functionExists(
            dbName = getFunctionExists.getDbName,
            functionName = getFunctionExists.getFunctionName) :: Nil)(Encoders.scalaBoolean)
        .logicalPlan
    } else {
      session
        .createDataset(session.catalog.functionExists(getFunctionExists.getFunctionName) :: Nil)(
          Encoders.scalaBoolean)
        .logicalPlan
    }
  }

  private def transformCreateExternalTable(
      getCreateExternalTable: proto.CreateExternalTable): LogicalPlan = {
    val schema = if (getCreateExternalTable.hasSchema) {
      val struct = transformDataType(getCreateExternalTable.getSchema)
      assertPlan(struct.isInstanceOf[StructType])
      struct.asInstanceOf[StructType]
    } else {
      new StructType
    }

    val source = if (getCreateExternalTable.hasSource) {
      getCreateExternalTable.getSource
    } else {
      session.sessionState.conf.defaultDataSourceName
    }

    val options = if (getCreateExternalTable.hasPath) {
      (getCreateExternalTable.getOptionsMap.asScala ++
        Map("path" -> getCreateExternalTable.getPath)).asJava
    } else {
      getCreateExternalTable.getOptionsMap
    }
    session.catalog
      .createTable(
        tableName = getCreateExternalTable.getTableName,
        source = source,
        schema = schema,
        options = options)
      .logicalPlan
  }

  private def transformCreateTable(getCreateTable: proto.CreateTable): LogicalPlan = {
    val schema = if (getCreateTable.hasSchema) {
      val struct = transformDataType(getCreateTable.getSchema)
      assertPlan(struct.isInstanceOf[StructType])
      struct.asInstanceOf[StructType]
    } else {
      new StructType
    }

    val source = if (getCreateTable.hasSource) {
      getCreateTable.getSource
    } else {
      session.sessionState.conf.defaultDataSourceName
    }

    val description = if (getCreateTable.hasDescription) {
      getCreateTable.getDescription
    } else {
      ""
    }

    val options = if (getCreateTable.hasPath) {
      (getCreateTable.getOptionsMap.asScala ++
        Map("path" -> getCreateTable.getPath)).asJava
    } else {
      getCreateTable.getOptionsMap
    }

    session.catalog
      .createTable(
        tableName = getCreateTable.getTableName,
        source = source,
        schema = schema,
        description = description,
        options = options)
      .logicalPlan
  }

  private def transformDropTempView(getDropTempView: proto.DropTempView): LogicalPlan = {
    session
      .createDataset(session.catalog.dropTempView(getDropTempView.getViewName) :: Nil)(
        Encoders.scalaBoolean)
      .logicalPlan
  }

  private def transformDropGlobalTempView(
      getDropGlobalTempView: proto.DropGlobalTempView): LogicalPlan = {
    session
      .createDataset(
        session.catalog.dropGlobalTempView(getDropGlobalTempView.getViewName) :: Nil)(
        Encoders.scalaBoolean)
      .logicalPlan
  }

  private def transformRecoverPartitions(
      getRecoverPartitions: proto.RecoverPartitions): LogicalPlan = {
    session.catalog.recoverPartitions(getRecoverPartitions.getTableName)
    emptyLocalRelation
  }

  private def transformIsCached(getIsCached: proto.IsCached): LogicalPlan = {
    session
      .createDataset(session.catalog.isCached(getIsCached.getTableName) :: Nil)(
        Encoders.scalaBoolean)
      .logicalPlan
  }

  private def transformCacheTable(getCacheTable: proto.CacheTable): LogicalPlan = {
    if (getCacheTable.hasStorageLevel) {
      session.catalog.cacheTable(
        getCacheTable.getTableName,
        StorageLevelProtoConverter.toStorageLevel(getCacheTable.getStorageLevel))
    } else {
      session.catalog.cacheTable(getCacheTable.getTableName)
    }
    emptyLocalRelation
  }

  private def transformUncacheTable(getUncacheTable: proto.UncacheTable): LogicalPlan = {
    session.catalog.uncacheTable(getUncacheTable.getTableName)
    emptyLocalRelation
  }

  private def transformClearCache(): LogicalPlan = {
    session.catalog.clearCache()
    emptyLocalRelation
  }

  private def transformRefreshTable(getRefreshTable: proto.RefreshTable): LogicalPlan = {
    session.catalog.refreshTable(getRefreshTable.getTableName)
    emptyLocalRelation
  }

  private def transformRefreshByPath(getRefreshByPath: proto.RefreshByPath): LogicalPlan = {
    session.catalog.refreshByPath(getRefreshByPath.getPath)
    emptyLocalRelation
  }

  private def transformCurrentCatalog(): LogicalPlan = {
    session.createDataset(session.catalog.currentCatalog() :: Nil)(Encoders.STRING).logicalPlan
  }

  private def transformSetCurrentCatalog(
      getSetCurrentCatalog: proto.SetCurrentCatalog): LogicalPlan = {
    session.catalog.setCurrentCatalog(getSetCurrentCatalog.getCatalogName)
    emptyLocalRelation
  }

  private def transformListCatalogs(getListCatalogs: proto.ListCatalogs): LogicalPlan = {
    if (getListCatalogs.hasPattern) {
      session.catalog.listCatalogs(getListCatalogs.getPattern).logicalPlan
    } else {
      session.catalog.listCatalogs().logicalPlan
    }
  }

  private def transformDropTable(p: proto.DropTable): LogicalPlan = {
    session.catalog.dropTable(p.getTableName, p.getIfExists, p.getPurge)
    emptyLocalRelation
  }

  private def transformDropView(p: proto.DropView): LogicalPlan = {
    session.catalog.dropView(p.getViewName, p.getIfExists)
    emptyLocalRelation
  }

  private def transformCreateDatabase(p: proto.CreateDatabase): LogicalPlan = {
    val jmap = new java.util.HashMap[String, String]()
    p.getPropertiesMap.asScala.foreach { case (k, v) => jmap.put(k, v) }
    session.catalog.createDatabase(p.getDbName, p.getIfNotExists, jmap)
    emptyLocalRelation
  }

  private def transformDropDatabase(p: proto.DropDatabase): LogicalPlan = {
    session.catalog.dropDatabase(p.getDbName, p.getIfExists, p.getCascade)
    emptyLocalRelation
  }

  private def transformListPartitions(p: proto.ListPartitions): LogicalPlan = {
    session.catalog.listPartitions(p.getTableName).logicalPlan
  }

  private def transformListViews(p: proto.ListViews): LogicalPlan = {
    if (p.hasDbName) {
      if (p.hasPattern) {
        session.catalog.listViews(p.getDbName, p.getPattern).logicalPlan
      } else {
        session.catalog.listViews(p.getDbName).logicalPlan
      }
    } else if (p.hasPattern) {
      val currentDatabase = session.catalog.currentDatabase
      session.catalog.listViews(currentDatabase, p.getPattern).logicalPlan
    } else {
      session.catalog.listViews().logicalPlan
    }
  }

  private def transformGetTableProperties(p: proto.GetTableProperties): LogicalPlan = {
    val props = session.catalog.getTableProperties(p.getTableName).asScala
    val attrs = Seq(
      AttributeReference("key", StringType, nullable = false)(),
      AttributeReference("value", StringType, nullable = true)())
    val rows = props.map { case (k, v) =>
      InternalRow(UTF8String.fromString(k), UTF8String.fromString(v))
    }.toSeq
    LocalRelation(attrs, rows)
  }

  private def transformGetCreateTableString(p: proto.GetCreateTableString): LogicalPlan = {
    session
      .createDataset(session.catalog.getCreateTableString(p.getTableName, p.getAsSerde) :: Nil)(
        Encoders.STRING)
      .logicalPlan
  }

  private def transformTruncateTable(p: proto.TruncateTable): LogicalPlan = {
    session.catalog.truncateTable(p.getTableName)
    emptyLocalRelation
  }

  private def transformAnalyzeTable(p: proto.AnalyzeTable): LogicalPlan = {
    session.catalog.analyzeTable(p.getTableName, p.getNoScan)
    emptyLocalRelation
  }

  private def transformSubqueryExpression(
      getSubqueryExpression: proto.SubqueryExpression): Expression = {
    val planId = getSubqueryExpression.getPlanId
    getSubqueryExpression.getSubqueryType match {
      case proto.SubqueryExpression.SubqueryType.SUBQUERY_TYPE_SCALAR =>
        UnresolvedScalarSubqueryPlanId(planId)
      case proto.SubqueryExpression.SubqueryType.SUBQUERY_TYPE_EXISTS =>
        UnresolvedExistsPlanId(planId)
      case proto.SubqueryExpression.SubqueryType.SUBQUERY_TYPE_TABLE_ARG =>
        if (getSubqueryExpression.hasTableArgOptions) {
          val options = getSubqueryExpression.getTableArgOptions
          UnresolvedTableArgPlanId(
            planId,
            partitionSpec = options.getPartitionSpecList.asScala
              .map(transformExpression)
              .toSeq,
            orderSpec = options.getOrderSpecList.asScala
              .map(orderSpec =>
                transformSortOrder(order = orderSpec, shouldReplaceOrdinals = false))
              .toSeq,
            withSinglePartition =
              options.hasWithSinglePartition && options.getWithSinglePartition)
        } else {
          UnresolvedTableArgPlanId(planId)
        }
      case proto.SubqueryExpression.SubqueryType.SUBQUERY_TYPE_IN =>
        UnresolvedInSubqueryPlanId(
          getSubqueryExpression.getInSubqueryValuesList.asScala.map { value =>
            transformExpression(value)
          }.toSeq,
          planId)
      case other => throw InvalidInputErrors.invalidEnum(other)
    }
  }

  private def transformDirectShufflePartitionID(
      directShufflePartitionID: proto.Expression.DirectShufflePartitionID): Expression = {
    DirectShufflePartitionID(transformExpression(directShufflePartitionID.getChild))
  }

  private def transformWithRelations(getWithRelations: proto.WithRelations): LogicalPlan = {
    if (isValidSQLWithRefs(getWithRelations)) {
      transformSqlWithRefs(getWithRelations)
    } else {
      val referencePlanIds = getWithRelations.getReferencesList.asScala.collect {
        case ref if ref.hasCommon && ref.getCommon.hasPlanId => ref.getCommon.getPlanId
      }.toSet

      // Wrap the plan to keep the original planId.
      val plan =
        try {
          Project(Seq(UnresolvedStar(None)), transformRelation(getWithRelations.getRoot))
        } catch {
          // Some transforms analyze the root eagerly, before the referenced plans are substituted
          // below. A plan id that is attached here is then a server-side issue, not a client error.
          case e: AnalysisException
              if e.getCondition == "CONNECT_INVALID_PLAN.SUBQUERY_PLAN_NOT_ATTACHED" &&
                e.getMessageParameters.asScala.get("planId").exists { id =>
                  referencePlanIds.contains(id.toLong)
                } =>
            throw SparkException.internalError(
              s"The subquery plan referenced by plan id ${e.getMessageParameters.get("planId")} " +
                "is attached in WithRelations but was analyzed before it was substituted.",
              e)
        }

      val relations = getWithRelations.getReferencesList.asScala.map { ref =>
        if (ref.hasCommon && ref.getCommon.hasPlanId) {
          val planId = ref.getCommon.getPlanId
          val plan = transformRelation(ref)
          planId -> plan
        } else {
          throw InvalidInputErrors.invalidWithRelationReference()
        }
      }.toMap

      val missingPlanIds = mutable.Set.empty[Long]
      val withRelations = plan
        .transformAllExpressionsWithPruning(_.containsPattern(TreePattern.UNRESOLVED_PLAN_ID)) {
          case u: UnresolvedPlanId =>
            if (relations.contains(u.planId)) {
              u.withPlan(relations(u.planId))
            } else {
              missingPlanIds += u.planId
              u
            }
        }
      assertPlan(
        missingPlanIds.isEmpty,
        "Missing relation in WithRelations: " +
          s"${missingPlanIds.mkString("(", ", ", ")")} not in " +
          s"${relations.keys.mkString("(", ", ", ")")}")
      withRelations
    }
  }

  /**
   * Replaces a top-level integer [[Literal]] in a grouping expression with [[UnresolvedOrdinal]]
   * that has the same index.
   */
  private def replaceIntegerLiteralWithOrdinal(groupingExpression: Expression) =
    groupingExpression match {
      case literal @ Literal(value: Int, IntegerType) =>
        CurrentOrigin.withOrigin(literal.origin) { UnresolvedOrdinal(value) }
      case other => other
    }

  private def assertPlan(assertion: Boolean, message: => String = ""): Unit = {
    if (!assertion) throw InvalidInputErrors.assertionFailure(message)
  }
}
