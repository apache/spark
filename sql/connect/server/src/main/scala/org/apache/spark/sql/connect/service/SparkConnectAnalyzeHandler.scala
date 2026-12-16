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

package org.apache.spark.sql.connect.service

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.protobuf.Message
import io.grpc.stub.StreamObserver

import org.apache.spark.connect.proto
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.BYTE_SIZE
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.analysis.{CallAnalysis, InvokeProcedures, ResolveExecuteImmediate, UnresolvedExecuteImmediate}
import org.apache.spark.sql.catalyst.encoders.RowEncoder
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, Literal, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical.{Call, CompoundBody, LogicalPlan, OneRowRelation, Project, SingleStatement, SubqueryAlias, UnresolvedWith}
import org.apache.spark.sql.classic.{DataFrame, Dataset}
import org.apache.spark.sql.connect.common.{DataTypeProtoConverter, InvalidPlanInput, StorageLevelProtoConverter}
import org.apache.spark.sql.connect.planner.SparkConnectPlanner
import org.apache.spark.sql.connect.utils.PipelineAnalysisContextUtils
import org.apache.spark.sql.execution.{CodegenMode, CommandExecutionMode, CostMode, ExtendedMode, FormattedMode, SimpleMode}
import org.apache.spark.sql.execution.command.v2.ParameterBindingUtils
import org.apache.spark.sql.types.{DataType, StringType, StructType}
import org.apache.spark.util.ArrayImplicits._

private[connect] class SparkConnectAnalyzeHandler(
    responseObserver: StreamObserver[proto.AnalyzePlanResponse])
    extends Logging {

  def handle(request: proto.AnalyzePlanRequest): Unit = {
    val previousSessionId = request.hasClientObservedServerSideSessionId match {
      case true => Some(request.getClientObservedServerSideSessionId)
      case false => None
    }
    val sessionHolder = SparkConnectService.getOrCreateIsolatedSession(
      request.getUserContext.getUserId,
      request.getSessionId,
      previousSessionId)
    // `withSession` ensures that session-specific artifacts (such as JARs and class files) are
    // available during processing (such as deserialization).
    sessionHolder.withSession { _ =>
      val response = process(request, sessionHolder)
      responseObserver.onNext(response)
      responseObserver.onCompleted()
    }
  }

  def process(
      request: proto.AnalyzePlanRequest,
      sessionHolder: SessionHolder): proto.AnalyzePlanResponse = {
    lazy val planner = new SparkConnectPlanner(sessionHolder)
    val session = sessionHolder.session
    val builder = proto.AnalyzePlanResponse.newBuilder()
    val userContext = request.getUserContext

    // Pipeline has not yet supported eager analysis inside flow function.
    if (PipelineAnalysisContextUtils.isInsidePipelineFlowFunction(userContext)) {
      throw new AnalysisException("ATTEMPT_ANALYSIS_IN_PIPELINE_QUERY_FUNCTION", Map())
    }

    // Log compressed sizes from gRPC Context (set by RequestDecompressionInterceptor)
    val compressedSize = RequestDecompressionContext.getCompressedSize
    val otherCompressedSize = RequestDecompressionContext.getOtherCompressedSize
    if (compressedSize.isDefined || otherCompressedSize.isDefined) {
      logDebug(
        log"AnalyzePlan request received with compressed plan: " +
          log"compressedSize=${MDC(BYTE_SIZE, compressedSize.getOrElse(0L))} bytes" +
          otherCompressedSize
            .map { size =>
              log", otherCompressedSize=${MDC(BYTE_SIZE, size)} bytes"
            }
            .getOrElse(log""))
    }

    def transformRelation(rel: proto.Relation) = planner.transformRelation(rel, cachePlan = true)
    def transformRelationPlan(plan: proto.Plan) = transformRelation(plan.getRoot)

    def getDataFrame(rel: LogicalPlan, mode: CommandExecutionMode.Value): DataFrame = {
      val qe = session.sessionState.executePlan(rel, mode)
      new Dataset[Row](qe, () => RowEncoder.encoderFor(qe.commandExecuted.schema))
    }

    def getDataFrameWithoutExecuting(rel: LogicalPlan): DataFrame =
      getDataFrame(rel, CommandExecutionMode.SKIP)

    def resultSchema(rel: LogicalPlan): StructType = {
      val qe = session.sessionState.executePlan(rel, CommandExecutionMode.SKIP)
      qe.analyzed match {
        case call: Call if call.execute => getDataFrame(call, CommandExecutionMode.ALL).schema
        case _ =>
          new Dataset[Row](qe, () => RowEncoder.encoderFor(qe.commandExecuted.schema)).schema
      }
    }

    // Analyzes an expression of an EXECUTE IMMEDIATE statement without running a CALL, or
    // returns None if it does not resolve.
    def analyzeExpression(expression: Expression): Option[Expression] = expression match {
      case literal: Literal => Some(literal)
      case other =>
        try {
          Some(CallAnalysis.withoutExecution {
            val project = Project(Seq(Alias(other, "value")()), OneRowRelation())
            session.sessionState
              .executePlan(project, CommandExecutionMode.SKIP)
              .analyzed
              .expressions
              .head
              .asInstanceOf[Alias]
              .child
          })
        } catch {
          case _: AnalysisException => None
        }
    }

    // Parses the text of an EXECUTE IMMEDIATE statement with its USING arguments bound, as
    // ResolveExecuteImmediate does, or returns None if an argument does not resolve or bind.
    def parseWithArguments(sql: String, args: Seq[Expression]): Option[LogicalPlan] = {
      val analyzedArgs = args.map {
        case alias: Alias => analyzeExpression(alias.child).map(Alias(_, alias.name)())
        case arg => analyzeExpression(arg)
      }
      if (analyzedArgs.exists(_.isEmpty)) {
        None
      } else {
        // Arguments that cannot be bound leave the statement unclassified. A parse error of the
        // text with bound arguments fails the request.
        val bindable =
          try {
            ParameterBindingUtils.buildUnifiedParameters(analyzedArgs.flatten)
            true
          } catch {
            case NonFatal(_) => false
          }
        if (bindable) {
          Some(ResolveExecuteImmediate.parseInnerStatement(session, sql, analyzedArgs.flatten))
        } else {
          None
        }
      }
    }

    // Marks every CALL in a plan, including those in CTE definitions, as not to be run.
    def stageCalls(plan: LogicalPlan): LogicalPlan = plan.transformDown {
      case c: Call => c.copy(execute = false)
      case w: UnresolvedWith =>
        w.copy(cteRelations = w.cteRelations.map { cte =>
          cte.copy(plan = stageCalls(cte.plan).asInstanceOf[SubqueryAlias])
        })
    }

    // Check for CALL without invoking it. Reject dynamic SQL when its text cannot be fixed.
    def mayRunCall(plan: LogicalPlan): Boolean = plan match {
      case _: Call => true
      case executeImmediate: UnresolvedExecuteImmediate =>
        val expression = analyzeExpression(executeImmediate.sqlStmtStr)
        val text = expression
          .filter { e =>
            // VariableReference can be foldable, but its value may change before execution.
            !e.exists(_.isInstanceOf[VariableReference]) && e.foldable &&
            e.dataType.isInstanceOf[StringType]
          }
          .flatMap { e =>
            try {
              Option(e.eval()).map(_.toString)
            } catch {
              case NonFatal(_) => None
            }
          }
        // Its references may be installed only by the normal SQL-with-references path. Unknown or
        // mutable statement text, or arguments that cannot be bound, cannot safely be classified
        // before execution.
        text.flatMap(parseWithArguments(_, executeImmediate.args)).forall(mayRunCall)
      case script: CompoundBody => scriptStatements(script).exists(mayRunCall)
      case _ => false
    }

    request.getAnalyzeCase match {
      case proto.AnalyzePlanRequest.AnalyzeCase.SCHEMA =>
        val rel = transformRelationPlan(request.getSchema.getPlan)
        // A CALL must run to discover its result schema.
        val schema = resultSchema(rel)
        builder.setSchema(
          proto.AnalyzePlanResponse.Schema
            .newBuilder()
            .setSchema(DataTypeProtoConverter.toConnectProtoType(schema))
            .build())
      case proto.AnalyzePlanRequest.AnalyzeCase.EXPLAIN =>
        // Stage any CALL so EXPLAIN renders it without invoking the procedure, as
        // ExplainCommand does: a runnable `Call` is planned to CallExec, which runs it.
        val explainString = CallAnalysis.withoutExecution {
          val rel = planner.transformRelationForExplain(request.getExplain.getPlan.getRoot)
          val queryExecution = getDataFrameWithoutExecuting(stageCalls(rel)).queryExecution
          request.getExplain.getExplainMode match {
            case proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_SIMPLE =>
              queryExecution.explainString(SimpleMode)
            case proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED =>
              queryExecution.explainString(ExtendedMode)
            case proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_CODEGEN =>
              queryExecution.explainString(CodegenMode)
            case proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_COST =>
              queryExecution.explainString(CostMode)
            case proto.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_FORMATTED =>
              queryExecution.explainString(FormattedMode)
            case other => throw new UnsupportedOperationException(s"Unknown Explain Mode $other!")
          }
        }
        builder.setExplain(
          proto.AnalyzePlanResponse.Explain
            .newBuilder()
            .setExplainString(explainString)
            .build())

      case proto.AnalyzePlanRequest.AnalyzeCase.TREE_STRING =>
        val rel = transformRelationPlan(request.getTreeString.getPlan)
        val schema = resultSchema(rel)
        val treeString = if (request.getTreeString.hasLevel) {
          schema.treeString(request.getTreeString.getLevel)
        } else {
          schema.treeString
        }
        builder.setTreeString(
          proto.AnalyzePlanResponse.TreeString
            .newBuilder()
            .setTreeString(treeString)
            .build())

      case proto.AnalyzePlanRequest.AnalyzeCase.IS_LOCAL =>
        val rel = transformRelationPlan(request.getIsLocal.getPlan)
        val isLocal = getDataFrameWithoutExecuting(rel).isLocal
        builder.setIsLocal(
          proto.AnalyzePlanResponse.IsLocal
            .newBuilder()
            .setIsLocal(isLocal)
            .build())

      case proto.AnalyzePlanRequest.AnalyzeCase.IS_STREAMING =>
        val rel = transformRelationPlan(request.getIsStreaming.getPlan)
        val isStreaming = getDataFrameWithoutExecuting(rel).isStreaming
        builder.setIsStreaming(
          proto.AnalyzePlanResponse.IsStreaming
            .newBuilder()
            .setIsStreaming(isStreaming)
            .build())

      case proto.AnalyzePlanRequest.AnalyzeCase.INPUT_FILES =>
        val rel = transformRelationPlan(request.getInputFiles.getPlan)
        val inputFiles = getDataFrameWithoutExecuting(rel).inputFiles
        builder.setInputFiles(
          proto.AnalyzePlanResponse.InputFiles
            .newBuilder()
            .addAllFiles(inputFiles.toImmutableArraySeq.asJava)
            .build())

      case proto.AnalyzePlanRequest.AnalyzeCase.SPARK_VERSION =>
        builder.setSparkVersion(
          proto.AnalyzePlanResponse.SparkVersion
            .newBuilder()
            .setVersion(session.version)
            .addCapabilities("serverSideMavenArtifacts.v1")
            .build())

      case proto.AnalyzePlanRequest.AnalyzeCase.DDL_PARSE =>
        val schema = planner.parseDatatypeString(request.getDdlParse.getDdlString)
        builder.setDdlParse(
          proto.AnalyzePlanResponse.DDLParse
            .newBuilder()
            .setParsed(DataTypeProtoConverter.toConnectProtoType(schema))
            .build())

      case proto.AnalyzePlanRequest.AnalyzeCase.SAME_SEMANTICS =>
        val targetRel = transformRelationPlan(request.getSameSemantics.getTargetPlan)
        val otherRel = transformRelationPlan(request.getSameSemantics.getOtherPlan)
        val target = getDataFrameWithoutExecuting(targetRel)
        val other = getDataFrameWithoutExecuting(otherRel)
        builder.setSameSemantics(
          proto.AnalyzePlanResponse.SameSemantics
            .newBuilder()
            .setResult(target.sameSemantics(other)))

      case proto.AnalyzePlanRequest.AnalyzeCase.SEMANTIC_HASH =>
        val rel = transformRelationPlan(request.getSemanticHash.getPlan)
        val semanticHash = getDataFrameWithoutExecuting(rel)
          .semanticHash()
        builder.setSemanticHash(
          proto.AnalyzePlanResponse.SemanticHash
            .newBuilder()
            .setResult(semanticHash))

      case proto.AnalyzePlanRequest.AnalyzeCase.PERSIST =>
        val relation = request.getPersist.getRelation
        // A CALL has no output schema until it runs, so its unexecuted plan cannot be cached.
        def unexecutedCall =
          new AnalysisException("UNSUPPORTED_FEATURE.PERSIST_UNEXECUTED_CALL", Map.empty)
        // With the legacy config, the analysis runs a CALL and caches its result, as for the
        // result of `spark.sql("CALL ...")`.
        val runsCallDuringAnalysis = InvokeProcedures.enabled
        // SQL that runs before the analysis below is classified from its text: transforming the
        // relation executes the root and references of a SQL-with-references relation wherever it
        // is nested, and the analysis runs a SQL script. A statement that cannot be parsed or
        // analyzed here fails the request, so the relation is not transformed while a CALL cannot
        // be ruled out.
        if (!runsCallDuringAnalysis &&
          existsEagerSql(relation) { (sql, withReferences) =>
            planner.transformRelationWithoutSqlExecution(
              proto.Relation.newBuilder().setSql(sql).build()) match {
              case plan if withReferences => mayRunCall(plan)
              case script: CompoundBody => mayRunCall(script)
              case _ => false
            }
          }) {
          throw unexecutedCall
        }
        val rel = transformRelation(relation)
        val target = if (runsCallDuringAnalysis) {
          getDataFrameWithoutExecuting(rel)
        } else {
          // Analyze the plan with every CALL staged, so that none runs, and reject it if a CALL is
          // left, including one that EXECUTE IMMEDIATE parses. The cache is built from this
          // analyzed plan, so what is classified is what is cached, even if a session variable
          // that holds the text of an EXECUTE IMMEDIATE changes later.
          val staged = CallAnalysis.withoutExecution {
            val dataFrame = getDataFrameWithoutExecuting(stageCalls(rel))
            dataFrame.queryExecution.assertAnalyzed()
            dataFrame
          }
          val calls = staged.queryExecution.analyzed.collectWithSubqueries { case c: Call => c }
          if (calls.nonEmpty) {
            throw unexecutedCall
          }
          staged
        }
        if (request.getPersist.hasStorageLevel) {
          target.persist(
            StorageLevelProtoConverter.toStorageLevel(request.getPersist.getStorageLevel))
        } else {
          target.persist()
        }
        builder.setPersist(proto.AnalyzePlanResponse.Persist.newBuilder().build())

      case proto.AnalyzePlanRequest.AnalyzeCase.UNPERSIST =>
        val rel = transformRelation(request.getUnpersist.getRelation)
        val target = getDataFrameWithoutExecuting(rel)
        if (request.getUnpersist.hasBlocking) {
          target.unpersist(request.getUnpersist.getBlocking)
        } else {
          target.unpersist()
        }
        builder.setUnpersist(proto.AnalyzePlanResponse.Unpersist.newBuilder().build())

      case proto.AnalyzePlanRequest.AnalyzeCase.GET_STORAGE_LEVEL =>
        val rel = transformRelation(request.getGetStorageLevel.getRelation)
        val target = getDataFrameWithoutExecuting(rel)
        val storageLevel = target.storageLevel
        builder.setGetStorageLevel(
          proto.AnalyzePlanResponse.GetStorageLevel
            .newBuilder()
            .setStorageLevel(StorageLevelProtoConverter.toConnectProtoType(storageLevel))
            .build())

      case proto.AnalyzePlanRequest.AnalyzeCase.JSON_TO_DDL =>
        val ddl = DataType
          .fromJson(request.getJsonToDdl.getJsonString)
          .asInstanceOf[StructType]
          .toDDL
        builder.setJsonToDdl(
          proto.AnalyzePlanResponse.JsonToDDL
            .newBuilder()
            .setDdlString(ddl)
            .build())

      // NOTE: When adding a new AnalyzePlanRequest case here, also update
      // RequestDecompressionInterceptor.decompressAnalyzePlanRequest() to handle
      // this case. The interceptor has a default case that throws UnsupportedOperationException
      // for unhandled cases, which will fail tests and block CI if you forget to update it.
      case other =>
        throw InvalidPlanInput(
          "CONNECT_INVALID_PLAN.UNKNOWN_ANALYZE_METHOD",
          Map("other" -> other.toString))
    }

    builder
      .setSessionId(request.getSessionId)
      .setServerSideSessionId(sessionHolder.serverSessionId)
    builder.build()
  }

  /**
   * Whether `p` holds for a SQL relation in a message, including those in references and nested
   * relations. `p` also gets whether the SQL is part of a relation with references, whose root
   * and references transforming the relation executes for a SQL root. The message is walked
   * once, depth first, and stops at the first match. A SQL relation equal to one already seen in
   * the same role is skipped, as `p` depends only on its value and role.
   */
  private def existsEagerSql(value: Any)(p: (proto.SQL, Boolean) => Boolean): Boolean = {
    val seen = Map(
      false -> mutable.HashSet.empty[proto.SQL],
      true -> mutable.HashSet.empty[proto.SQL])
    def exists(value: Any, withReferences: Boolean): Boolean = value match {
      // Transforming a relation with a SQL root executes its root and references. The references
      // of another root are classified the same way, to be safe.
      case withRelations: proto.WithRelations =>
        withRelations.getAllFields.values().asScala.exists(exists(_, withReferences = true))
      case sql: proto.SQL => seen(withReferences).add(sql) && p(sql, withReferences)
      case message: Message =>
        message.getAllFields.values().asScala.exists(exists(_, withReferences))
      case values: java.util.Collection[_] => values.asScala.exists(exists(_, withReferences))
      case _ => false
    }
    exists(value, withReferences = false)
  }

  /** Returns the statements of a SQL script, including those of its exception handlers. */
  private def scriptStatements(plan: LogicalPlan): Seq[LogicalPlan] = plan.collect {
    case statement: SingleStatement => Seq(statement.parsedPlan)
    case body: CompoundBody => body.handlers.flatMap(handler => scriptStatements(handler.body))
  }.flatten
}
