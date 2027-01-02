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

package org.apache.spark.sql.connect.pipelines

import scala.jdk.CollectionConverters._
import scala.util.Using

import com.google.protobuf.Descriptors.FieldDescriptor
import com.google.protobuf.Message
import io.grpc.stub.StreamObserver

import org.apache.spark.SparkException
import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.{ExecutePlanResponse, PipelineCommandResult, Relation, ResolvedIdentifier}
import org.apache.spark.connect.proto.PipelineCommand.DefineFlow.AutoCdcFlowDetails
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{CATALOG_NAME, COMMAND, DATABASE_NAME}
import org.apache.spark.sql.{AnalysisException, Column}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{OptionalReferences, PlanWithUnresolvedIdentifier, UnresolvedAttribute, UnresolvedExecuteImmediate, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.{Call, Command, CreateNamespace, CreateTable, CreateTableAsSelect, CreateView, DescribeRelation, DescribeTablePartition, DropView, InsertIntoDir, InsertIntoStatement, LogicalPlan, RenameTable, ShowColumns, ShowCreateTable, ShowFunctions, ShowTableProperties, ShowTables, ShowViews, Union, UnresolvedInsert, UnresolvedWith}
import org.apache.spark.sql.classic.ClassicConversions._
import org.apache.spark.sql.connect.common.DataTypeProtoConverter
import org.apache.spark.sql.connect.service.SessionHolder
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.NamespaceHelper
import org.apache.spark.sql.connector.catalog.CatalogV2Util.isSessionCatalog
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.command.{ShowCatalogsCommand, ShowNamespacesCommand}
import org.apache.spark.sql.pipelines.Language.Python
import org.apache.spark.sql.pipelines.autocdc.{ChangeArgs, ColumnSelection, ScdType, UnqualifiedColumnName}
import org.apache.spark.sql.pipelines.common.RunState.{CANCELED, FAILED}
import org.apache.spark.sql.pipelines.graph.{AllTables, AutoCdcFlow, FlowAnalysis, GraphIdentifierManager, GraphRegistrationContext, IdentifierHelper, NoTables, PipelineUpdateContextImpl, QueryContext, QueryOrigin, QueryOriginType, Sink, SinkImpl, SomeTables, SqlGraphRegistrationContext, Table, TableFilter, TemporaryView, UntypedFlow}
import org.apache.spark.sql.pipelines.logging.{PipelineEvent, RunProgress}
import org.apache.spark.sql.types.StructType

/** Handler for SparkConnect PipelineCommands */
private[connect] object PipelinesHandler extends Logging {

  /**
   * Handles the pipeline command
   * @param sessionHolder
   *   Context about the session state
   * @param cmd
   *   Command to be handled
   * @param responseObserver
   *   The response observer where the response will be sent
   * @param transformFlowRelationFunc
   *   Function used to convert the relation that a flow returns to a LogicalPlan, given the plans
   *   of the DataFrames cached on the server that the relation refers to, by their ID, and a
   *   function that resolves the reads of datasets in a plan. It is called when the flow is
   *   analyzed.
   * @param transformExpressionFunc
   *   Function used to convert a proto expression to a Catalyst expression.
   * @return
   *   The response after handling the command
   */
  def handlePipelinesCommand(
      sessionHolder: SessionHolder,
      cmd: proto.PipelineCommand,
      responseObserver: StreamObserver[ExecutePlanResponse],
      transformFlowRelationFunc: (
          Relation,
          Map[String, LogicalPlan],
          LogicalPlan => LogicalPlan) => LogicalPlan,
      transformExpressionFunc: proto.Expression => Expression): PipelineCommandResult = {
    // Currently most commands do not include any information in the response. We just send back
    // an empty response to the client to indicate that the command was handled successfully
    val defaultResponse = PipelineCommandResult.getDefaultInstance
    cmd.getCommandTypeCase match {
      case proto.PipelineCommand.CommandTypeCase.CREATE_DATAFLOW_GRAPH =>
        val createdGraphId =
          createDataflowGraph(cmd.getCreateDataflowGraph, sessionHolder)
        PipelineCommandResult
          .newBuilder()
          .setCreateDataflowGraphResult(
            PipelineCommandResult.CreateDataflowGraphResult.newBuilder
              .setDataflowGraphId(createdGraphId)
              .build())
          .build()
      case proto.PipelineCommand.CommandTypeCase.DROP_DATAFLOW_GRAPH =>
        logInfo(log"Drop pipeline cmd received: ${MDC(COMMAND, cmd)}")
        sessionHolder.dataflowGraphRegistry
          .dropDataflowGraph(cmd.getDropDataflowGraph.getDataflowGraphId)
        defaultResponse
      case proto.PipelineCommand.CommandTypeCase.DEFINE_OUTPUT =>
        logInfo(log"Define pipelines output cmd received: ${MDC(COMMAND, cmd)}")
        val resolvedDataset =
          defineOutput(cmd.getDefineOutput, sessionHolder)
        val identifierBuilder = ResolvedIdentifier.newBuilder()
        resolvedDataset.catalog.foreach(identifierBuilder.setCatalogName)
        resolvedDataset.database.foreach(identifierBuilder.addNamespace)
        identifierBuilder.setTableName(resolvedDataset.identifier)
        val identifier = identifierBuilder.build()
        PipelineCommandResult
          .newBuilder()
          .setDefineOutputResult(
            PipelineCommandResult.DefineOutputResult
              .newBuilder()
              .setResolvedIdentifier(identifier)
              .build())
          .build()
      case proto.PipelineCommand.CommandTypeCase.DEFINE_FLOW =>
        logInfo(log"Define pipelines flow cmd received: ${MDC(COMMAND, cmd)}")
        val resolvedFlow =
          defineFlow(
            cmd.getDefineFlow,
            transformFlowRelationFunc,
            transformExpressionFunc,
            sessionHolder)
        val identifierBuilder = ResolvedIdentifier.newBuilder()
        resolvedFlow.catalog.foreach(identifierBuilder.setCatalogName)
        resolvedFlow.database.foreach { ns =>
          identifierBuilder.addNamespace(ns)
        }
        identifierBuilder.setTableName(resolvedFlow.identifier)
        val identifier = identifierBuilder.build()
        PipelineCommandResult
          .newBuilder()
          .setDefineFlowResult(
            PipelineCommandResult.DefineFlowResult
              .newBuilder()
              .setResolvedIdentifier(identifier)
              .build())
          .build()
      case proto.PipelineCommand.CommandTypeCase.START_RUN =>
        logInfo(log"Start pipeline cmd received: ${MDC(COMMAND, cmd)}")
        startRun(cmd.getStartRun, responseObserver, sessionHolder)
        defaultResponse
      case proto.PipelineCommand.CommandTypeCase.DEFINE_SQL_GRAPH_ELEMENTS =>
        logInfo(log"Register sql datasets cmd received: ${MDC(COMMAND, cmd)}")
        defineSqlGraphElements(cmd.getDefineSqlGraphElements, sessionHolder)
        defaultResponse
      case other => throw new UnsupportedOperationException(s"$other not supported")
    }
  }

  /**
   * Block SQL commands that have side effects or modify data.
   *
   * Pipeline definitions should be declarative and side-effect free. This prevents users from
   * inadvertently modifying catalogs, creating tables, or performing other stateful operations
   * outside the pipeline API boundary during pipeline registration or analysis.
   *
   * This is a best-effort approach: we block known problematic commands while allowing a curated
   * set of read-only operations (e.g., SHOW, DESCRIBE).
   */
  def blockUnsupportedSqlCommand(queryPlan: LogicalPlan): Unit = {
    queryPlan match {
      // The parser can leave a statement named by an IDENTIFIER clause, such as
      // IDENTIFIER('a' || 'b'), unbuilt until analysis evaluates the clause. Build the statement
      // with a placeholder name and check it instead.
      case p: PlanWithUnresolvedIdentifier =>
        blockUnsupportedSqlCommand(p.planBuilder(Seq("placeholder"), p.children))
      // The parser puts a DML statement with a CTE prefix, such as WITH ... INSERT INTO ..., under
      // UnresolvedWith and builds a multi-insert, FROM ... INSERT ... INSERT ..., as a Union of
      // its INSERTs. Check the statements under them.
      case w: UnresolvedWith => blockUnsupportedSqlCommand(w.child)
      case u: Union => u.children.foreach(blockUnsupportedSqlCommand)
      case _ =>
    }
    val allowlistedCommands = Set(
      classOf[DescribeRelation],
      classOf[DescribeTablePartition],
      classOf[ShowTables],
      classOf[ShowTableProperties],
      classOf[ShowNamespacesCommand],
      classOf[ShowColumns],
      classOf[ShowFunctions],
      classOf[ShowViews],
      classOf[ShowCatalogsCommand],
      classOf[ShowCreateTable])
    val isSqlCommandExplicitlyAllowlisted = allowlistedCommands.exists(_.isInstance(queryPlan))
    val isUnsupportedSqlPlan = if (isSqlCommandExplicitlyAllowlisted) {
      false
    } else {
      // Disable all [[Command]] except the ones that are explicitly allowlisted
      // in "allowlistedCommands".
      queryPlan.isInstanceOf[Command] ||
      // EXECUTE IMMEDIATE runs a SQL string that is parsed only during analysis, and CALL runs a
      // procedure when the query executes. A Call is not a Command, so it is listed explicitly.
      queryPlan.isInstanceOf[UnresolvedExecuteImmediate] ||
      queryPlan.isInstanceOf[Call] ||
      // Following commands are not subclasses of [[Command]] but have side effects.
      queryPlan.isInstanceOf[CreateTableAsSelect] ||
      queryPlan.isInstanceOf[CreateTable] ||
      queryPlan.isInstanceOf[CreateView] ||
      queryPlan.isInstanceOf[InsertIntoStatement] ||
      queryPlan.isInstanceOf[UnresolvedInsert] ||
      queryPlan.isInstanceOf[InsertIntoDir] ||
      queryPlan.isInstanceOf[RenameTable] ||
      queryPlan.isInstanceOf[CreateNamespace] ||
      queryPlan.isInstanceOf[DropView]
    }
    if (isUnsupportedSqlPlan) {
      throw new AnalysisException(
        "UNSUPPORTED_PIPELINE_SPARK_SQL_COMMAND",
        Map("command" -> queryPlan.getClass.getSimpleName))
    }
  }

  private def createDataflowGraph(
      cmd: proto.PipelineCommand.CreateDataflowGraph,
      sessionHolder: SessionHolder): String = {
    val session = sessionHolder.session
    val catalog = session.catalog
    val currentCatalog = catalog.currentCatalog()
    val defaultCatalog = Option
      .when(cmd.hasDefaultCatalog)(cmd.getDefaultCatalog)
      .getOrElse {
        logInfo(
          log"No default catalog was supplied. " +
            log"Falling back to the current catalog: ${MDC(CATALOG_NAME, currentCatalog)}.")
        currentCatalog
      }

    val defaultDatabase = Option
      .when(cmd.hasDefaultDatabase)(cmd.getDefaultDatabase)
      .getOrElse {
        val database = if (defaultCatalog == currentCatalog) {
          catalog.currentDatabase
        } else {
          val state = session.sessionState
          val selectedCatalog = state.catalogManager.catalog(defaultCatalog)
          // Switching to the session catalog resets its namespace to the configured database.
          val namespace = if (isSessionCatalog(selectedCatalog)) {
            Array(state.conf.defaultDatabase)
          } else {
            selectedCatalog.defaultNamespace()
          }
          namespace.quoted
        }
        logInfo(
          log"No default database was supplied. " +
            log"Using the selected catalog's default database: ${MDC(DATABASE_NAME, database)}.")
        database
      }
    if (defaultDatabase.trim.isEmpty) {
      throw new AnalysisException(
        errorClass = "PIPELINE_MISSING_DEFAULT_DATABASE",
        messageParameters = Map("catalog" -> QueryCompilationErrors.toSQLId(defaultCatalog)))
    }

    val defaultSqlConf = cmd.getSqlConfMap.asScala.toMap

    catalog.setCurrentCatalog(defaultCatalog)
    catalog.setCurrentDatabase(defaultDatabase)

    sessionHolder.dataflowGraphRegistry.createDataflowGraph(
      defaultCatalog = defaultCatalog,
      defaultDatabase = defaultDatabase,
      defaultSqlConf = defaultSqlConf)
  }

  private def defineSqlGraphElements(
      cmd: proto.PipelineCommand.DefineSqlGraphElements,
      sessionHolder: SessionHolder): Unit = {
    val dataflowGraphId = cmd.getDataflowGraphId

    val graphElementRegistry =
      sessionHolder.dataflowGraphRegistry.getDataflowGraphOrThrow(dataflowGraphId)
    val sqlGraphElementRegistrationContext = new SqlGraphRegistrationContext(graphElementRegistry)
    sqlGraphElementRegistrationContext.processSqlFile(
      cmd.getSqlText,
      cmd.getSqlFilePath,
      sessionHolder.session)
  }

  private def defineOutput(
      output: proto.PipelineCommand.DefineOutput,
      sessionHolder: SessionHolder): TableIdentifier = {
    val dataflowGraphId = output.getDataflowGraphId
    val graphElementRegistry =
      sessionHolder.dataflowGraphRegistry.getDataflowGraphOrThrow(dataflowGraphId)

    output.getOutputType match {
      case proto.OutputType.MATERIALIZED_VIEW | proto.OutputType.TABLE =>
        val qualifiedIdentifier = GraphIdentifierManager
          .parseAndQualifyTableIdentifier(
            rawTableIdentifier = GraphIdentifierManager
              .parseTableIdentifier(output.getOutputName, sessionHolder.session),
            currentCatalog = Some(graphElementRegistry.defaultCatalog),
            currentDatabase = Some(graphElementRegistry.defaultDatabase))
          .identifier

        val tableDetails = output.getTableDetails
        graphElementRegistry.registerTable(
          Table(
            identifier = qualifiedIdentifier,
            comment = Option(output.getComment),
            specifiedSchema = tableDetails.getSchemaCase match {
              case proto.PipelineCommand.DefineOutput.TableDetails.SchemaCase.SCHEMA_DATA_TYPE =>
                Some(
                  DataTypeProtoConverter
                    .toCatalystType(tableDetails.getSchemaDataType)
                    .asInstanceOf[StructType])
              case proto.PipelineCommand.DefineOutput.TableDetails.SchemaCase.SCHEMA_STRING =>
                Some(StructType.fromDDL(tableDetails.getSchemaString))
              case proto.PipelineCommand.DefineOutput.TableDetails.SchemaCase.SCHEMA_NOT_SET =>
                None
            },
            partitionCols = Option(tableDetails.getPartitionColsList.asScala.toSeq)
              .filter(_.nonEmpty),
            clusterCols = Option(tableDetails.getClusteringColumnsList.asScala.toSeq)
              .filter(_.nonEmpty),
            properties = tableDetails.getTablePropertiesMap.asScala.toMap,
            origin = QueryOrigin(
              filePath = Option.when(output.getSourceCodeLocation.hasFileName)(
                output.getSourceCodeLocation.getFileName),
              line = Option.when(output.getSourceCodeLocation.hasLineNumber)(
                output.getSourceCodeLocation.getLineNumber),
              objectType = Option(QueryOriginType.Table.toString),
              objectName = Option(qualifiedIdentifier.unquotedString),
              language = Some(Python)),
            format = Option.when(tableDetails.hasFormat)(tableDetails.getFormat),
            normalizedPath = None,
            isStreamingTable = output.getOutputType == proto.OutputType.TABLE))
        qualifiedIdentifier
      case proto.OutputType.TEMPORARY_VIEW =>
        val viewIdentifier = GraphIdentifierManager
          .parseAndValidateTemporaryViewIdentifier(rawViewIdentifier = GraphIdentifierManager
            .parseTableIdentifier(output.getOutputName, sessionHolder.session))
        graphElementRegistry.registerView(
          TemporaryView(
            identifier = viewIdentifier,
            comment = Option(output.getComment),
            origin = QueryOrigin(
              filePath = Option.when(output.getSourceCodeLocation.hasFileName)(
                output.getSourceCodeLocation.getFileName),
              line = Option.when(output.getSourceCodeLocation.hasLineNumber)(
                output.getSourceCodeLocation.getLineNumber),
              objectType = Some(QueryOriginType.View.toString),
              objectName = Option(viewIdentifier.unquotedString),
              language = Some(Python)),
            properties = Map.empty,
            sqlText = None))
        viewIdentifier
      case proto.OutputType.SINK =>
        val identifier = GraphIdentifierManager
          .parseTableIdentifier(output.getOutputName, sessionHolder.session)
        val sinkDetails = output.getSinkDetails
        graphElementRegistry.registerSink(
          SinkImpl(
            identifier = identifier,
            format = sinkDetails.getFormat,
            options = sinkDetails.getOptionsMap.asScala.toMap,
            origin = QueryOrigin(
              filePath = Option.when(output.getSourceCodeLocation.hasFileName)(
                output.getSourceCodeLocation.getFileName),
              line = Option.when(output.getSourceCodeLocation.hasLineNumber)(
                output.getSourceCodeLocation.getLineNumber),
              objectType = Option(QueryOriginType.Sink.toString),
              objectName = Option(identifier.unquotedString),
              language = Some(Python))))
        identifier
      case _ =>
        throw new IllegalArgumentException(s"Unknown output type: ${output.getOutputType}")
    }
  }

  /**
   * Returns the IDs of the DataFrames cached on the server, such as checkpoints, that `message`
   * refers to with a [[proto.CachedRemoteRelation]], at any depth.
   */
  private def cachedRemoteRelationIds(message: Message): Set[String] = message match {
    case cached: proto.CachedRemoteRelation => Set(cached.getRelationId)
    case _ =>
      message.getAllFields.asScala.iterator.flatMap {
        case (field, value) if field.getJavaType == FieldDescriptor.JavaType.MESSAGE =>
          val values = if (field.isRepeated) {
            value.asInstanceOf[java.util.List[Message]].asScala
          } else {
            Seq(value.asInstanceOf[Message])
          }
          values.flatMap(cachedRemoteRelationIds)
        case _ => Nil
      }.toSet
  }

  private def defineFlow(
      flow: proto.PipelineCommand.DefineFlow,
      transformFlowRelationFunc: (
          Relation,
          Map[String, LogicalPlan],
          LogicalPlan => LogicalPlan) => LogicalPlan,
      transformExpressionFunc: proto.Expression => Expression,
      sessionHolder: SessionHolder): TableIdentifier = {
    if (flow.hasOnce) {
      throw new AnalysisException(
        "DEFINE_FLOW_ONCE_OPTION_NOT_SUPPORTED",
        Map("flowName" -> flow.getFlowName))
    }
    val dataflowGraphId = flow.getDataflowGraphId
    val graphElementRegistry =
      sessionHolder.dataflowGraphRegistry.getDataflowGraphOrThrow(dataflowGraphId)
    val defaultCatalog = graphElementRegistry.defaultCatalog
    val defaultDatabase = graphElementRegistry.defaultDatabase

    val isImplicitFlow = flow.getFlowName == flow.getTargetDatasetName
    val rawFlowIdentifier = GraphIdentifierManager
      .parseTableIdentifier(name = flow.getFlowName, spark = sessionHolder.session)

    // If the flow is not an implicit flow (i.e. one defined as part of dataset creation), then
    // it must be a single-part identifier.
    if (!isImplicitFlow && !IdentifierHelper.isSinglePartIdentifier(rawFlowIdentifier)) {
      throw new AnalysisException(
        "MULTIPART_FLOW_NAME_NOT_SUPPORTED",
        Map("flowName" -> flow.getFlowName))
    }

    val rawDestinationIdentifier = GraphIdentifierManager
      .parseTableIdentifier(name = flow.getTargetDatasetName, spark = sessionHolder.session)
    val flowWritesToView =
      graphElementRegistry.getViews
        .filter(_.isInstanceOf[TemporaryView])
        .exists(_.identifier == rawDestinationIdentifier)
    val flowWritesToSink =
      graphElementRegistry.getSinks
        .filter(_.isInstanceOf[Sink])
        .exists(_.identifier == rawDestinationIdentifier)
    // If the flow is created implicitly as part of defining a view or that it writes to a sink,
    // then we do not qualify the flow identifier and the flow destination. This is because
    // views and sinks are not permitted to have multipart
    val isImplicitFlowForTempView = isImplicitFlow && flowWritesToView
    val Seq(flowIdentifier, destinationIdentifier) =
      Seq(rawFlowIdentifier, rawDestinationIdentifier).map { rawIdentifier =>
        if (isImplicitFlowForTempView || flowWritesToSink) {
          rawIdentifier
        } else {
          GraphIdentifierManager
            .parseAndQualifyFlowIdentifier(
              rawFlowIdentifier = rawIdentifier,
              currentCatalog = Some(defaultCatalog),
              currentDatabase = Some(defaultDatabase))
            .identifier
        }
      }

    flow.getDetailsCase match {
      case proto.PipelineCommand.DefineFlow.DetailsCase.RELATION_FLOW_DETAILS =>
        val relation = flow.getRelationFlowDetails.getRelation
        // The plans of the cached DataFrames are taken now, as the client may release them on the
        // server before the flow is analyzed.
        val cachedRelations = cachedRemoteRelationIds(relation).map { id =>
          id -> sessionHolder.getDataFrameOrThrow(id).logicalPlan
        }.toMap
        graphElementRegistry.registerFlow(
          UntypedFlow(
            identifier = flowIdentifier,
            destinationIdentifier = destinationIdentifier,
            // The relation is transformed when the flow is analyzed rather than now, so that the
            // datasets it reads are resolved against the pipeline, also by the transformations
            // that analyze their input.
            func = FlowAnalysis.createFlowFunctionFromPlanBuilder(resolveReads =>
              transformFlowRelationFunc(relation, cachedRelations, resolveReads)),
            sqlConf = flow.getSqlConfMap.asScala.toMap,
            once = false,
            queryContext = QueryContext(Option(defaultCatalog), Option(defaultDatabase)),
            origin = flowOrigin(flow, flowIdentifier)))
      case proto.PipelineCommand.DefineFlow.DetailsCase.AUTO_CDC_FLOW_DETAILS =>
        graphElementRegistry.registerFlow(
          buildAutoCdcFlow(
            autoCdcDetails = flow.getAutoCdcFlowDetails,
            flow = flow,
            flowIdentifier = flowIdentifier,
            destinationIdentifier = destinationIdentifier,
            defaultCatalog = defaultCatalog,
            defaultDatabase = defaultDatabase,
            sessionHolder = sessionHolder,
            transformExpressionFunc = transformExpressionFunc))
      case other =>
        throw new UnsupportedOperationException(s"Unsupported DefineFlow details case: $other")
    }
    flowIdentifier
  }

  /**
   * Build an [[AutoCdcFlow]] from the proto-supplied AutoCDC flow details.
   *
   * The flow's source expression is encoded by the Python client as a streaming-table name; we
   * model that on the server side as a streaming [[UnresolvedRelation]] so that pipelines flow
   * analysis (which already handles `STREAM(t)` references) can resolve it against the rest of
   * the dataflow graph.
   */
  private def buildAutoCdcFlow(
      autoCdcDetails: AutoCdcFlowDetails,
      flow: proto.PipelineCommand.DefineFlow,
      flowIdentifier: TableIdentifier,
      destinationIdentifier: TableIdentifier,
      defaultCatalog: String,
      defaultDatabase: String,
      sessionHolder: SessionHolder,
      transformExpressionFunc: proto.Expression => Expression): AutoCdcFlow = {
    // TODO(SPARK-57092): apply_as_truncates is declared on AutoCdcFlowDetails but is not yet
    //   honored by the engine; wire it through once SCD1 truncate support lands.

    if (!autoCdcDetails.hasSource) {
      throw new AnalysisException("AUTOCDC_MISSING_SOURCE", Map.empty)
    }
    if (!autoCdcDetails.hasSequenceBy) {
      throw new AnalysisException("AUTOCDC_MISSING_SEQUENCE_BY", Map.empty)
    }

    val sourcePlan: LogicalPlan = UnresolvedRelation(
      multipartIdentifier = GraphIdentifierManager
        .parseTableIdentifier(name = autoCdcDetails.getSource, spark = sessionHolder.session)
        .nameParts,
      isStreaming = true)

    // Like the SQL form of the flow, reject optional references (`x?`): a column that the source
    // does not have must not silently change which rows the flow deletes, or how it sequences
    // them. The expressions still carry the markers of the parser.
    val transformChangeArgument: proto.Expression => Expression = expr => {
      val expression = transformExpressionFunc(expr)
      OptionalReferences.unresolvedOptionalReference(expression).foreach { reference =>
        throw QueryCompilationErrors.optionalReferenceInDmlNotSupportedError(
          "AUTO CDC",
          reference.origin)
      }
      expression
    }

    val toColumn: proto.Expression => Column = expr => Column(transformChangeArgument(expr))

    val asUnqualifiedColumnName: proto.Expression => UnqualifiedColumnName = expr =>
      transformChangeArgument(expr) match {
        case a: UnresolvedAttribute => UnqualifiedColumnName(a.nameParts)
        case other =>
          throw new AnalysisException(
            "AUTOCDC_NON_COLUMN_IDENTIFIER",
            Map("expression" -> other.sql))
      }

    val keys = autoCdcDetails.getKeysList.asScala.toSeq.map(asUnqualifiedColumnName)

    val columnSelection: Option[ColumnSelection] = {
      val included = autoCdcDetails.getColumnListList.asScala.toSeq
      val excluded = autoCdcDetails.getExceptColumnListList.asScala.toSeq
      if (included.nonEmpty && excluded.nonEmpty) {
        throw new AnalysisException("AUTOCDC_BOTH_COLUMN_LIST_AND_EXCEPT_COLUMN_LIST", Map.empty)
      } else if (included.nonEmpty) {
        Some(ColumnSelection.IncludeColumns(included.map(asUnqualifiedColumnName)))
      } else if (excluded.nonEmpty) {
        Some(ColumnSelection.ExcludeColumns(excluded.map(asUnqualifiedColumnName)))
      } else {
        None
      }
    }

    // Get user specified SCD type, or default to SCD1 if unspecified.
    val scdType: ScdType = autoCdcDetails.getStoredAsScdType match {
      case proto.PipelineCommand.DefineFlow.SCDType.SCD_TYPE_1 |
          proto.PipelineCommand.DefineFlow.SCDType.SCD_TYPE_UNSPECIFIED =>
        ScdType.Type1
      case proto.PipelineCommand.DefineFlow.SCDType.SCD_TYPE_2 =>
        ScdType.Type2
      case other =>
        throw new UnsupportedOperationException(s"Unsupported AutoCDC SCD type: $other")
    }

    // SCD2-only history-tracking column selection. Mirrors the column_list/except_column_list
    // handling above: at most one side may be non-empty, and an empty selection means "track
    // every eligible column" (None).
    val trackHistorySelection: Option[ColumnSelection] = {
      val included = autoCdcDetails.getTrackHistoryColumnListList.asScala.toSeq
      val excluded = autoCdcDetails.getTrackHistoryExceptColumnListList.asScala.toSeq
      if (included.nonEmpty && excluded.nonEmpty) {
        throw new AnalysisException(
          "AUTOCDC_BOTH_TRACK_HISTORY_COLUMN_LIST_AND_EXCEPT_COLUMN_LIST",
          Map.empty)
      } else if (included.nonEmpty) {
        Some(ColumnSelection.IncludeColumns(included.map(asUnqualifiedColumnName)))
      } else if (excluded.nonEmpty) {
        Some(ColumnSelection.ExcludeColumns(excluded.map(asUnqualifiedColumnName)))
      } else {
        None
      }
    }

    // History-tracking columns only make sense under SCD2. The Python client rejects this
    // client-side, but a raw Connect client can still send it, so mirror the check here to
    // surface a clean user-facing error rather than the internal error the [[ChangeArgs]]
    // guard would otherwise raise.
    if (scdType != ScdType.Type2 && trackHistorySelection.isDefined) {
      throw new AnalysisException("AUTOCDC_TRACK_HISTORY_REQUIRES_SCD2", Map.empty)
    }

    // Ignore-null (partial update) selection. The three inputs are mutually exclusive:
    // ignore_null_updates (all columns), ignore_null_updates_column_list (an include list), and
    // ignore_null_updates_except_column_list (an except list). "All columns" is represented as an
    // ExcludeColumns selection with an empty list; this cannot be expressed via the repeated
    // except field alone (an empty repeated field is indistinguishable from an unset one), which
    // is why the dedicated boolean exists.
    val ignoreNullSelection: Option[ColumnSelection] = {
      val all = autoCdcDetails.getIgnoreNullUpdates
      val included = autoCdcDetails.getIgnoreNullUpdatesColumnListList.asScala.toSeq
      val excluded = autoCdcDetails.getIgnoreNullUpdatesExceptColumnListList.asScala.toSeq
      if (Seq(all, included.nonEmpty, excluded.nonEmpty).count(identity) > 1) {
        throw new AnalysisException("AUTOCDC_CONFLICTING_IGNORE_NULL_UPDATES_OPTIONS", Map.empty)
      } else if (all) {
        Some(ColumnSelection.ExcludeColumns(Seq.empty))
      } else if (included.nonEmpty) {
        Some(ColumnSelection.IncludeColumns(included.map(asUnqualifiedColumnName)))
      } else if (excluded.nonEmpty) {
        Some(ColumnSelection.ExcludeColumns(excluded.map(asUnqualifiedColumnName)))
      } else {
        None
      }
    }

    val changeArgs = ChangeArgs(
      keys = keys,
      sequencing = toColumn(autoCdcDetails.getSequenceBy),
      storedAsScdType = scdType,
      deleteCondition =
        Option.when(autoCdcDetails.hasApplyAsDeletes)(toColumn(autoCdcDetails.getApplyAsDeletes)),
      columnSelection = columnSelection,
      trackHistorySelection = trackHistorySelection,
      ignoreNullSelection = ignoreNullSelection)

    AutoCdcFlow(
      identifier = flowIdentifier,
      destinationIdentifier = destinationIdentifier,
      func = FlowAnalysis.createFlowFunctionFromLogicalPlan(sourcePlan),
      sqlConf = flow.getSqlConfMap.asScala.toMap,
      queryContext = QueryContext(Option(defaultCatalog), Option(defaultDatabase)),
      origin = flowOrigin(flow, flowIdentifier),
      changeArgs = changeArgs)
  }

  private def flowOrigin(
      flow: proto.PipelineCommand.DefineFlow,
      flowIdentifier: TableIdentifier): QueryOrigin = QueryOrigin(
    filePath =
      Option.when(flow.getSourceCodeLocation.hasFileName)(flow.getSourceCodeLocation.getFileName),
    line = Option.when(flow.getSourceCodeLocation.hasLineNumber)(
      flow.getSourceCodeLocation.getLineNumber),
    objectType = Some(QueryOriginType.Flow.toString),
    objectName = Option(flowIdentifier.unquotedString),
    language = Some(Python))

  private def startRun(
      cmd: proto.PipelineCommand.StartRun,
      responseObserver: StreamObserver[ExecutePlanResponse],
      sessionHolder: SessionHolder): Unit = {
    val dataflowGraphId = cmd.getDataflowGraphId
    val graphElementRegistry =
      sessionHolder.dataflowGraphRegistry.getDataflowGraphOrThrow(dataflowGraphId)
    val tableFiltersResult = createTableFilters(cmd, graphElementRegistry, sessionHolder)

    // Use the PipelineEventSender to send events back to the client asynchronously.
    Using.resource(new PipelineEventSender(responseObserver, sessionHolder)) { eventSender =>
      // We will use this variable to store the run failure event if it occurs. This will be set
      // by the event callback.
      @volatile var runFailureEvent = Option.empty[PipelineEvent]
      // Define a callback which will stream logs back to the SparkConnect client when an internal
      // pipeline event is emitted during pipeline execution. We choose to pass a callback rather
      // the responseObserver to the pipelines execution code so that the pipelines module does not
      // need to take a dependency on SparkConnect.
      val eventCallback = { event: PipelineEvent =>
        event.details match {
          // Failed runs are recorded in the event log. We do not pass these to the SparkConnect
          // client since the failed run will already result in an unhandled exception that is
          // propagated to the SparkConnect client. This special handling ensures that the client
          // does not see the same error twice for a failed run.
          case RunProgress(state) if state == FAILED => runFailureEvent = Some(event)
          case RunProgress(state) if state == CANCELED =>
            throw new RuntimeException("Pipeline run was canceled.")
          case _ =>
            eventSender.sendEvent(event)
        }
      }

      if (cmd.getStorage.isEmpty) {
        // server-side validation to ensure that storage is always specified
        throw new IllegalArgumentException("Storage must be specified to start a run.")
      }

      val pipelineUpdateContext = new PipelineUpdateContextImpl(
        graphElementRegistry.toDataflowGraph,
        eventCallback,
        tableFiltersResult.refresh,
        tableFiltersResult.fullRefresh,
        cmd.getStorage)
      sessionHolder.cachePipelineExecution(dataflowGraphId, pipelineUpdateContext)

      if (cmd.getDry) {
        pipelineUpdateContext.pipelineExecution.dryRunPipeline()
      } else {
        pipelineUpdateContext.pipelineExecution.runPipeline()
      }

      // Rethrow any exceptions that caused the pipeline run to fail so that the exception is
      // propagated back to the SC client / CLI.
      runFailureEvent.foreach(throwRunFailure)
    }
  }

  /**
   * Rethrows the failure behind a terminal run-failure event so it reaches the Spark Connect
   * client. Most failures carry the underlying cause (e.g. a flow's QueryExecutionFailure), but
   * some termination reasons (UnexpectedRunFailure, FailureStoppingFlow) have none. When the
   * cause is absent, throw a PIPELINE_RUN_FAILED error built from the event message rather than
   * calling Option.get, which would throw a NoSuchElementException and hide the real failure.
   * Using PIPELINE_RUN_FAILED instead of INTERNAL_ERROR avoids mislabeling operational failures
   * as bugs.
   */
  private[connect] def throwRunFailure(failureEvent: PipelineEvent): Nothing = {
    throw failureEvent.error.getOrElse(
      new SparkException(
        errorClass = "PIPELINE_RUN_FAILED",
        messageParameters = Map("message" -> failureEvent.message),
        cause = null))
  }

  /**
   * Creates the table filters for the full refresh and refresh operations based on the StartRun
   * command user provided. Also validates the command parameters to ensure that they are
   * consistent and do not conflict with each other.
   *
   * If `fullRefreshAll` is true, create `AllTables` filter for full refresh.
   *
   * If `fullRefreshTables` and `refreshTables` are both empty, create `AllTables` filter for
   * refresh as a default behavior.
   *
   * If both non-empty, verifies that there is no overlap and creates SomeTables filters for both.
   *
   * If one non-empty and the other empty, create `SomeTables` filter for the non-empty one, and
   * `NoTables` filter for the empty one.
   */
  private def createTableFilters(
      startRunCommand: proto.PipelineCommand.StartRun,
      graphElementRegistry: GraphRegistrationContext,
      sessionHolder: SessionHolder): TableFilters = {
    // Convert table names to fully qualified TableIdentifier objects
    def parseTableNames(tableNames: Seq[String]): Set[TableIdentifier] = {
      tableNames.map { name =>
        GraphIdentifierManager
          .parseAndQualifyTableIdentifier(
            rawTableIdentifier =
              GraphIdentifierManager.parseTableIdentifier(name, sessionHolder.session),
            currentCatalog = Some(graphElementRegistry.defaultCatalog),
            currentDatabase = Some(graphElementRegistry.defaultDatabase))
          .identifier
      }.toSet
    }

    val fullRefreshTables = startRunCommand.getFullRefreshSelectionList.asScala.toSeq
    val fullRefreshAll = startRunCommand.getFullRefreshAll
    val refreshTables = startRunCommand.getRefreshSelectionList.asScala.toSeq

    if (refreshTables.nonEmpty && fullRefreshAll) {
      throw new IllegalArgumentException(
        "Cannot specify a subset to refresh when full refresh all is set to true.")
    }

    if (fullRefreshTables.nonEmpty && fullRefreshAll) {
      throw new IllegalArgumentException(
        "Cannot specify a subset to full refresh when full refresh all is set to true.")
    }
    val refreshTableNames = parseTableNames(refreshTables)
    val fullRefreshTableNames = parseTableNames(fullRefreshTables)

    if (refreshTables.nonEmpty && fullRefreshTables.nonEmpty) {
      // check if there is an intersection between the subset
      val intersection = refreshTableNames.intersect(fullRefreshTableNames)
      if (intersection.nonEmpty) {
        throw new IllegalArgumentException(
          "Datasets specified for refresh and full refresh cannot overlap: " +
            s"${intersection.mkString(", ")}")
      }
    }

    if (fullRefreshAll) {
      return TableFilters(fullRefresh = AllTables, refresh = NoTables)
    }

    (fullRefreshTables, refreshTables) match {
      case (Nil, Nil) =>
        // If both are empty, we default to refreshing all tables
        TableFilters(fullRefresh = NoTables, refresh = AllTables)
      case (_, Nil) =>
        TableFilters(fullRefresh = SomeTables(fullRefreshTableNames), refresh = NoTables)
      case (Nil, _) =>
        TableFilters(fullRefresh = NoTables, refresh = SomeTables(refreshTableNames))
      case (_, _) =>
        // If both are specified, we create filters for both after validation
        TableFilters(
          fullRefresh = SomeTables(fullRefreshTableNames),
          refresh = SomeTables(refreshTableNames))
    }
  }

  /**
   * A case class to hold the table filters for full refresh and refresh operations.
   */
  private case class TableFilters(fullRefresh: TableFilter, refresh: TableFilter)
}
