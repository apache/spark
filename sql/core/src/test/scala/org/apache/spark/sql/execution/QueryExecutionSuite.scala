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
package org.apache.spark.sql.execution

import scala.collection.mutable
import scala.concurrent.duration.DurationInt
import scala.io.Source
import scala.util.Try

import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart}
import org.apache.spark.sql.{AnalysisException, ExtendedExplainGenerator, FastOperator, SaveMode}
import org.apache.spark.sql.catalyst.{QueryPlanningTracker, QueryPlanningTrackerCallback, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{CurrentNamespace, UnresolvedFunction, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{Alias, NamedLambdaVariable, RegExpReplace, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.logical.{Command, CommandResult, LogicalPlan, OneRowRelation, Project, ShowTables, SubqueryAlias, Union, WithCTE}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.util.StringUtils.PlanStringConcat
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.datasources.v2.ShowTablesExec
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.storage.ShuffleIndexBlockId
import org.apache.spark.util.Utils

case class QueryExecutionTestRecord(
    c0: Int, c1: Int, c2: Int, c3: Int, c4: Int,
    c5: Int, c6: Int, c7: Int, c8: Int, c9: Int,
    c10: Int, c11: Int, c12: Int, c13: Int, c14: Int,
    c15: Int, c16: Int, c17: Int, c18: Int, c19: Int,
    c20: Int, c21: Int, c22: Int, c23: Int, c24: Int,
    c25: Int, c26: Int)

class QueryExecutionSuite extends SharedSparkSession {
  import testImplicits._

  override protected def sparkConf =
    super.sparkConf.set(SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key, "0")

  private def collectLambdaVariables(plan: LogicalPlan): Seq[NamedLambdaVariable] = {
    plan.collect {
      case node => node.expressions.flatMap(_.collect {
        case variable: NamedLambdaVariable => variable
      })
    }.flatten
  }

  private def collectRegExpReplaceExpressions(plan: LogicalPlan): Seq[RegExpReplace] = {
    plan.collect {
      case node => node.expressions.flatMap(_.collect {
        case expression: RegExpReplace => expression
      })
    }.flatten
  }

  def checkDumpedPlans(path: String, expected: Int): Unit = Utils.tryWithResource(
    Source.fromFile(path)) { source =>
    assert(source.getLines().toList
      .takeWhile(_ != "== Whole Stage Codegen ==") == List(
      "== Parsed Logical Plan ==",
      s"Range (0, $expected, step=1, splits=Some(2))",
      "",
      "== Analyzed Logical Plan ==",
      "id: bigint",
      s"Range (0, $expected, step=1, splits=Some(2))",
      "",
      "== Optimized Logical Plan ==",
      s"Range (0, $expected, step=1, splits=Some(2))",
      "",
      "== Physical Plan ==",
      s"*(1) Range (0, $expected, step=1, splits=2)",
      ""))
  }

  test("dumping query execution info to a file") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/plans.txt"
      val df = spark.range(0, 10)
      df.queryExecution.debug.toFile(path)

      checkDumpedPlans(path, expected = 10)
    }
  }

  test("dumping query execution info to an existing file") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/plans.txt"
      val df = spark.range(0, 10)
      df.queryExecution.debug.toFile(path)

      val df2 = spark.range(0, 1)
      df2.queryExecution.debug.toFile(path)
      checkDumpedPlans(path, expected = 1)
    }
  }

  test("dumping query execution info to non-existing folder") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/newfolder/plans.txt"
      val df = spark.range(0, 100)
      df.queryExecution.debug.toFile(path)
      checkDumpedPlans(path, expected = 100)
    }
  }

  test("SPARK-58208: optimizedPlan uses fresh stateful expressions") {
    val df = spark.range(1).selectExpr("transform(array(id), x -> x + 1) AS v")
    val queryExecution = df.queryExecution

    val beforeOptimize = collectLambdaVariables(queryExecution.withCachedData)
    val optimized = collectLambdaVariables(queryExecution.optimizedPlan)

    assert(beforeOptimize.nonEmpty)
    assert(beforeOptimize.size == optimized.size)
    beforeOptimize.zip(optimized).foreach { case (before, after) =>
      assert(before.exprId == after.exprId)
      assert(before.value ne after.value)
    }
  }

  test("SPARK-58208: optimizedPlan keeps structurally equal fresh stateful expressions") {
    val df = spark.range(1).selectExpr(
      "regexp_replace(cast(id AS STRING), cast(id AS STRING), 'x') AS v")
    val queryExecution = df.queryExecution

    val beforeOptimize = collectRegExpReplaceExpressions(queryExecution.withCachedData)
    val optimized = collectRegExpReplaceExpressions(queryExecution.optimizedPlan)

    assert(beforeOptimize.size == 1)
    assert(optimized.size == 1)
    assert(beforeOptimize.head ne optimized.head)
  }

  test("dumping query execution info by invalid path") {
    val path = "1234567890://plans.txt"
    val exception = intercept[IllegalArgumentException] {
      spark.range(0, 100).queryExecution.debug.toFile(path)
    }

    assert(exception.getMessage.contains("Illegal character in scheme name"))
  }

  test("dumping query execution info to a file - explainMode=formatted") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/plans.txt"
      val df = spark.range(0, 10)
      df.queryExecution.debug.toFile(path, explainMode = Option("formatted"))
      val lines = Utils.tryWithResource(Source.fromFile(path))(_.getLines().toList)
      assert(lines
        .takeWhile(_ != "== Whole Stage Codegen ==").map(_.replaceAll("#\\d+", "#x")) == List(
        "== Physical Plan ==",
        s"* Range (1)",
        "",
        "",
        s"(1) Range [codegen id : 1]",
        "Output [1]: [id#xL]",
        s"Arguments: Range (0, 10, step=1, splits=Some(2))",
        "",
        ""))
    }
  }

  test("limit number of fields by sql config") {
    def relationPlans: String = {
      val ds = spark.createDataset(Seq(QueryExecutionTestRecord(
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
        16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26)))
      ds.queryExecution.toString
    }
    withSQLConf(SQLConf.MAX_TO_STRING_FIELDS.key -> "26") {
      assert(relationPlans.contains("more fields"))
    }
    withSQLConf(SQLConf.MAX_TO_STRING_FIELDS.key -> "27") {
      assert(!relationPlans.contains("more fields"))
    }
  }

  test("check maximum fields restriction") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/plans.txt"
      val ds = spark.createDataset(Seq(QueryExecutionTestRecord(
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
        16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26)))
      ds.queryExecution.debug.toFile(path)
      Utils.tryWithResource(Source.fromFile(path)) { source =>
        val localRelations = source.getLines().filter(_.contains("LocalRelation"))
        assert(!localRelations.exists(_.contains("more fields")))
      }
    }
  }

  test("toString() exception/error handling") {
    spark.experimental.extraStrategies = Seq[SparkStrategy]((_: LogicalPlan) => Nil)

    def qe: QueryExecution = new QueryExecution(spark, OneRowRelation())

    // Nothing!
    assert(qe.toString.contains("OneRowRelation"))

    // Throw an AnalysisException - this should be captured.
    spark.experimental.extraStrategies = Seq[SparkStrategy](
      (_: LogicalPlan) => throw new AnalysisException(
        "UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY",
        messageParameters = Map("dataSourceType" -> "XXX")))
    assert(qe.toString.contains("org.apache.spark.sql.AnalysisException"))

    // Planning may fail before the UI can build SparkPlanInfo. Listeners still need the end event.
    withSQLConf(SQLConf.UI_EXPLAIN_MODE.key -> "none") {
      val df = spark.range(1)
      val captured = org.apache.spark.sql.QueryTest.withQueryExecutionsCaptured(spark) {
        intercept[AnalysisException](df.collect())
      }
      assert(captured == Seq(df.queryExecution))
    }

    // Throw an Error - this should not be captured.
    spark.experimental.extraStrategies = Seq[SparkStrategy](
      (_: LogicalPlan) => throw new Error("error"))
    val error = intercept[Error](qe.toString)
    assert(error.getMessage.contains("error"))

    spark.experimental.extraStrategies = Nil
  }

  test("SPARK-28346: clone the query plan between different stages") {
    val tag1 = new TreeNodeTag[String]("a")
    val tag2 = new TreeNodeTag[String]("b")
    val tag3 = new TreeNodeTag[String]("c")

    def assertNoTag(tag: TreeNodeTag[String], plans: QueryPlan[_]*): Unit = {
      plans.foreach { plan =>
        assert(plan.getTagValue(tag).isEmpty)
      }
    }

    val df = spark.range(10)
    val analyzedPlan = df.queryExecution.analyzed
    val cachedPlan = df.queryExecution.withCachedData
    val optimizedPlan = df.queryExecution.optimizedPlan

    analyzedPlan.setTagValue(tag1, "v")
    assertNoTag(tag1, cachedPlan, optimizedPlan)

    cachedPlan.setTagValue(tag2, "v")
    assertNoTag(tag2, analyzedPlan, optimizedPlan)

    optimizedPlan.setTagValue(tag3, "v")
    assertNoTag(tag3, analyzedPlan, cachedPlan)

    val tag4 = new TreeNodeTag[String]("d")
    try {
      spark.experimental.extraStrategies = Seq(new SparkStrategy() {
        override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
          plan.foreach {
            case r: org.apache.spark.sql.catalyst.plans.logical.Range =>
              r.setTagValue(tag4, "v")
            case _ =>
          }
          Seq(FastOperator(plan.output))
        }
      })
      // trigger planning
      df.queryExecution.sparkPlan
      assert(optimizedPlan.getTagValue(tag4).isEmpty)
    } finally {
      spark.experimental.extraStrategies = Nil
    }

    val tag5 = new TreeNodeTag[String]("e")
    df.queryExecution.executedPlan.setTagValue(tag5, "v")
    assertNoTag(tag5, df.queryExecution.sparkPlan)
  }

  test("Logging plan changes for execution") {
    val testAppender = new LogAppender("plan changes")
    withLogAppender(testAppender) {
      withSQLConf(SQLConf.PLAN_CHANGE_LOG_LEVEL.key -> "INFO") {
        spark.range(1).groupBy("id").count().queryExecution.executedPlan
      }
    }
    Seq("=== Applying Rule org.apache.spark.sql.execution",
        "=== Result of Batch Preparations ===",
        "Output Information:").foreach { expectedMsg =>
      assert(testAppender.loggingEvents.exists(
        _.getMessage.getFormattedMessage.contains(expectedMsg)))
    }
  }

  test("SPARK-34129: Add table name to LogicalRelation.simpleString") {
    withTable("spark_34129") {
      spark.sql("CREATE TABLE spark_34129(id INT) using parquet")
      val df = spark.table("spark_34129")
      assert(df.queryExecution.optimizedPlan.toString.startsWith(
        s"Relation $SESSION_CATALOG_NAME.default.spark_34129["))
    }
  }

  test("SPARK-35378: Eagerly execute non-root Command") {
    val mockCallback1 = MockCallbackEagerCommand()
    val mockCallback2 = MockCallbackEagerCommand()
    def qe(logicalPlan: LogicalPlan, callback: QueryPlanningTrackerCallback): QueryExecution =
      new QueryExecution(spark, logicalPlan, new QueryPlanningTracker(Some(callback)))

    val showTables = ShowTables(CurrentNamespace, None)
    val showTablesQe = qe(showTables, mockCallback1)
    showTablesQe.assertAnalyzed()
    mockCallback1.assertAnalyzed()
    assert(showTablesQe.commandExecuted.isInstanceOf[CommandResult])
    mockCallback1.assertCommandExecuted()
    assert(showTablesQe.executedPlan.isInstanceOf[CommandResultExec])
    val showTablesResultExec = showTablesQe.executedPlan.asInstanceOf[CommandResultExec]
    assert(showTablesResultExec.commandPhysicalPlan.isInstanceOf[ShowTablesExec])

    val project = Project(showTables.output, SubqueryAlias("s", showTables))
    val projectQe = qe(project, mockCallback2)
    projectQe.assertAnalyzed()
    mockCallback2.assertAnalyzed()
    assert(projectQe.commandExecuted.isInstanceOf[Project])
    mockCallback2.assertCommandExecuted()
    assert(projectQe.commandExecuted.children.length == 1)
    assert(projectQe.commandExecuted.children(0).isInstanceOf[SubqueryAlias])
    assert(projectQe.commandExecuted.children(0).children.length == 1)
    assert(projectQe.commandExecuted.children(0).children(0).isInstanceOf[CommandResult])
    assert(projectQe.executedPlan.isInstanceOf[CommandResultExec])
    val cmdResultExec = projectQe.executedPlan.asInstanceOf[CommandResultExec]
    assert(cmdResultExec.commandPhysicalPlan.isInstanceOf[ShowTablesExec])
  }

  test("SPARK-44145: non eagerly executed command setReadyForExecution") {
    val mockCallback = MockCallback()

    val showTables = ShowTables(CurrentNamespace, None)
    val showTablesQe = new QueryExecution(
      spark,
      showTables,
      new QueryPlanningTracker(Some(mockCallback)),
      CommandExecutionMode.SKIP)
    showTablesQe.assertAnalyzed()
    mockCallback.assertAnalyzed()
    showTablesQe.assertOptimized()
    mockCallback.assertOptimized()
    showTablesQe.assertSparkPlanPrepared()
    mockCallback.assertSparkPlanPrepared()
    showTablesQe.assertExecutedPlanPrepared()
    mockCallback.assertExecutedPlanPrepared()
  }

  test("SPARK-44145: Plan setReadyForExecution") {
    val mockCallback = MockCallback()
    val plan: LogicalPlan = org.apache.spark.sql.catalyst.plans.logical.Range(0, 1, 1, 1)
    val df = Dataset.ofRows(spark, plan, new QueryPlanningTracker(Some(mockCallback)))
    df.queryExecution.assertAnalyzed()
    mockCallback.assertAnalyzed()
    df.queryExecution.assertOptimized()
    mockCallback.assertOptimized()
    df.queryExecution.assertSparkPlanPrepared()
    mockCallback.assertSparkPlanPrepared()
    df.queryExecution.assertExecutedPlanPrepared()
    mockCallback.assertExecutedPlanPrepared()
  }

  private def cleanupShuffles(): Unit = {
    val blockManager = spark.sparkContext.env.blockManager
    blockManager.diskBlockManager.getAllBlocks().foreach {
      case ShuffleIndexBlockId(shuffleId, _, _) =>
        spark.sparkContext.shuffleDriverComponents.removeShuffle(shuffleId, true)
      case _ =>
    }
  }

  test("SPARK-53413: Cleanup shuffle dependencies for commands") {
    Seq(true, false).foreach { adaptiveEnabled => {
      withSQLConf((SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, adaptiveEnabled.toString),
        (SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key, true.toString)) {
        val plan = spark.range(100).repartition(10).logicalPlan
        val df = Dataset.ofRows(spark, plan)
        df.write.format("noop").mode(SaveMode.Overwrite).save()

        val blockManager = spark.sparkContext.env.blockManager
        assert(blockManager.migratableResolver.getStoredShuffles().isEmpty)
        assert(blockManager.diskBlockManager.getAllBlocks().isEmpty)
        }
      }
    }
  }

  test("SPARK-53413: Cleanup shuffle dependencies for DataWritingCommandExec") {
    withTempDir { dir =>
      Seq(true, false).foreach { adaptiveEnabled => {
        withSQLConf((SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, adaptiveEnabled.toString),
          (SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key, true.toString)) {
          val plan = spark.range(100).repartition(10).logicalPlan
          val df = Dataset.ofRows(spark, plan)
          // V1 API write
          df.write.format("csv").mode(SaveMode.Overwrite).save(dir.getCanonicalPath)

          val blockManager = spark.sparkContext.env.blockManager
          assert(blockManager.migratableResolver.getStoredShuffles().isEmpty)
          assert(blockManager.diskBlockManager.getAllBlocks().isEmpty)
          }
        }
      }
    }
  }

  test("SPARK-47764: Cleanup shuffle dependencies - DoNotCleanup mode") {
    Seq(true, false).foreach { adaptiveEnabled => {
      withSQLConf((SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, adaptiveEnabled.toString)) {
        val plan = spark.range(100).repartition(10).logicalPlan
        val df = Dataset.ofRows(spark, plan, DoNotCleanup)
        df.collect()

        val blockManager = spark.sparkContext.env.blockManager
        assert(blockManager.migratableResolver.getStoredShuffles().nonEmpty)
        assert(blockManager.diskBlockManager.getAllBlocks().nonEmpty)
        cleanupShuffles()
        }
      }
    }
  }

  test("SPARK-47764: Cleanup shuffle dependencies - SkipMigration mode") {
    Seq(true, false).foreach { adaptiveEnabled => {
      withSQLConf((SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, adaptiveEnabled.toString)) {
        val plan = spark.range(100).repartition(10).logicalPlan
        val df = Dataset.ofRows(spark, plan, SkipMigration)
        df.collect()

        val blockManager = spark.sparkContext.env.blockManager
        assert(blockManager.migratableResolver.getStoredShuffles().isEmpty)
        assert(blockManager.diskBlockManager.getAllBlocks().nonEmpty)
        cleanupShuffles()
        }
      }
    }
  }

  test("SPARK-47764: Cleanup shuffle dependencies - RemoveShuffleFiles mode") {
    Seq(true, false).foreach { adaptiveEnabled => {
      withSQLConf((SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, adaptiveEnabled.toString)) {
        val plan = spark.range(100).repartition(10).logicalPlan
        val df = Dataset.ofRows(spark, plan, RemoveShuffleFiles)
        df.collect()

        val blockManager = spark.sparkContext.env.blockManager
        assert(blockManager.migratableResolver.getStoredShuffles().isEmpty)
        assert(blockManager.diskBlockManager.getAllBlocks().isEmpty)
        cleanupShuffles()
        }
      }
    }
  }

  test("SPARK-55035: Shuffle cleanup performed in child executions") {
    val sourceDF = spark.range(100).repartition(10)
    sourceDF.createOrReplaceTempView("source")

    val createTablePlan = spark.sessionState.sqlParser.parsePlan(
      """
        CREATE TABLE child_exec_test
        USING parquet
        AS SELECT * FROM source WHERE id < 50
      """)
    val df = Dataset.ofRows(spark, createTablePlan, RemoveShuffleFiles)
    df.collect()

    val blockManager = spark.sparkContext.env.blockManager
    assert(blockManager.migratableResolver.getStoredShuffles().isEmpty)
    assert(blockManager.diskBlockManager.getAllBlocks().isEmpty)
    cleanupShuffles()
  }

  test("SPARK-35378: Return UnsafeRow in CommandResultExecCheck execute methods") {
    val plan = spark.sql("SHOW FUNCTIONS").queryExecution.executedPlan
    assert(plan.isInstanceOf[CommandResultExec])
    plan.executeCollect().foreach { row => assert(row.isInstanceOf[UnsafeRow]) }
    plan.executeTake(10).foreach { row => assert(row.isInstanceOf[UnsafeRow]) }
    plan.executeTail(10).foreach { row => assert(row.isInstanceOf[UnsafeRow]) }
  }

  test("SPARK-38198: check specify maxFields when call toFile method") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/plans.txt"
      // Define a dataset with 6 columns
      val ds = spark.createDataset(Seq((0, 1, 2, 3, 4, 5), (6, 7, 8, 9, 10, 11)))
      // `CodegenMode` and `FormattedMode` doesn't use the maxFields, so not tested in this case
      Seq(SimpleMode.name, ExtendedMode.name, CostMode.name).foreach { modeName =>
        val maxFields = 3
        ds.queryExecution.debug.toFile(path, explainMode = Some(modeName), maxFields = maxFields)
        Utils.tryWithResource(Source.fromFile(path)) { source =>
          val tableScan = source.getLines().filter(_.contains("LocalTableScan"))
          assert(tableScan.exists(_.contains("more fields")),
            s"Specify maxFields = $maxFields doesn't take effect when explainMode is $modeName")
        }
      }
    }
  }

  test("SPARK-47289: extended explain info") {
    val concat = new PlanStringConcat()
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.EXTENDED_EXPLAIN_PROVIDERS.key -> "org.apache.spark.sql.execution.ExtendedInfo") {
      val left = Seq((1, 10L), (2, 100L), (3, 1000L)).toDF("l1", "l2")
      val right = Seq((1, 2), (2, 3), (3, 5)).toDF("r1", "r2")
      val data = left.join(right, $"l1" === $"r1")
      val df = data.selectExpr("l2 + r2")
      // execute the plan so that the final adaptive plan is available
      df.collect()
      val qe = df.queryExecution
      qe.extendedExplainInfo(concat.append, qe.executedPlan)
      val info = concat.toString
      val expected = "\n== Extended Information (Test) ==\n" +
        "Scan Info: LocalTableScan\n" +
        "Project Info: Project\n" +
        "SMJ Info: SortMergeJoin"
      assert(info == expected)
    }
  }

  test("SPARK-50600: Failed analysis should send analyzed event") {
    val mockCallback = MockCallback()

    def table(ref: String): LogicalPlan = UnresolvedRelation(TableIdentifier(ref))

    val unresolvedUndefinedFunc = UnresolvedFunction("unknown", Seq.empty, isDistinct = false)
    val plan = Project(Seq(Alias(unresolvedUndefinedFunc, "call1")()), table("table"))
    val dataset = Try {
      val df = Dataset.ofRows(spark, plan, new QueryPlanningTracker(Some(mockCallback)))
      df.queryExecution.assertAnalyzed()
    }
    assert(dataset.failed.get.isInstanceOf[AnalysisException])
    mockCallback.assertAnalyzed()
  }

  test("dynamic INSERT target analysis is tracked") {
    withTable("target_table") {
      sql("CREATE TABLE target_table (id INT) USING parquet")

      val tracker = new QueryPlanningTracker
      val plan = spark.sessionState.sqlParser.parsePlan(
        "INSERT INTO IDENTIFIER(lower('TARGET_TABLE')) VALUES (1)")
      new QueryExecution(spark, plan, tracker).assertAnalyzed()

      val identifierResolution = tracker.rules.collectFirst {
        case (name, summary) if name.endsWith("ResolveIdentifierClause") => summary
      }.getOrElse(fail("ResolveIdentifierClause was not tracked"))
      assert(identifierResolution.numEffectiveInvocations === 1)
    }
  }

  test("dynamic INSERT target analysis failure is reported") {
    var failedPlan: LogicalPlan = null
    val callback = new QueryPlanningTrackerCallback {
      override def analysisFailed(
          tracker: QueryPlanningTracker,
          parsedPlan: LogicalPlan): Unit = failedPlan = parsedPlan

      override def analyzed(tracker: QueryPlanningTracker, analyzedPlan: LogicalPlan): Unit =
        fail("analysis should fail")

      override def readyForExecution(tracker: QueryPlanningTracker): Unit =
        fail("query should not be ready for execution")
    }
    val plan = spark.sessionState.sqlParser.parsePlan(
      "INSERT INTO IDENTIFIER(1) VALUES (1)")
    val qe = new QueryExecution(
      spark,
      plan,
      new QueryPlanningTracker(Some(callback)))

    intercept[AnalysisException](qe.assertAnalyzed())
    assert(failedPlan eq plan)
  }

  test("SPARK-51265: IncrementalExecution should set the command execution code correctly") {
    withTempView("s") {
      val streamDf = spark.readStream.format("rate").load()
      streamDf.createOrReplaceTempView("s")
      withTable("output") {
        val ex = intercept[AnalysisException] {
          // Creates a table from streaming source with batch query. This should fail.
          spark.sql("CREATE TABLE output USING csv AS SELECT * FROM s")
        }
        assert(
          ex.getMessage.contains("Queries with streaming sources must be executed with " +
            "writeStream.start(), or from a streaming table or flow definition within a Spark " +
            "Declarative Pipeline.")
        )
      }
    }
  }

  test("determineShuffleCleanupMode should return correct mode based on SQL configuration") {
    withSQLConf((SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key, "false")) {
      assert(QueryExecution.determineShuffleCleanupMode(conf) === DoNotCleanup)
    }
    withSQLConf((SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key, "true")) {
      assert(QueryExecution.determineShuffleCleanupMode(conf) === RemoveShuffleFiles)
    }
  }

  test("SPARK-55064: Jobs are tracked in DAGScheduler before query finished") {
    val jobs = new mutable.HashSet[Int]()

    var sqlExecutionEndVerified: Boolean = false
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        jobs += jobStart.jobId
      }

      override def onOtherEvent(event: SparkListenerEvent): Unit = {
        event match {
          case e: SparkListenerSQLExecutionEnd =>
            val jobsTracked = e.jobIds
            assert(jobsTracked == jobs)
            jobs.clear()
            sqlExecutionEndVerified = true
          case _ =>
        }
      }
    }
    spark.sparkContext.addSparkListener(listener)

    try {
      withTable("t1", "t2") {
        spark.range(10).selectExpr("id as A", "id as D")
          .write.partitionBy("A").mode("overwrite").saveAsTable("t1")
        spark.range(2).selectExpr("id as B", "id as C")
          .write.mode("overwrite").saveAsTable("t2")

        Seq(true, false).foreach { adaptiveEnabled =>
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptiveEnabled.toString) {
            sqlExecutionEndVerified = false
            val df = sql(
              """
                |SELECT avg(A) FROM t1
                |WHERE A = (
                |  SELECT B from t2 where C = 1
                |)
              """.stripMargin)

            df.collect()
            spark.sparkContext.listenerBus.waitUntilEmpty()
            assert(sqlExecutionEndVerified)
            // The jobs tracked by DAGScheduler should be cleared after the query is done.
            eventually(timeout(10.seconds)) {
              assert(spark.sparkContext.dagScheduler.activeQueryToJobs.isEmpty)
              assert(spark.sparkContext.dagScheduler.jobIdToQueryExecutionId.isEmpty)
            }
          }
        }
      }
      eventually(timeout(10.seconds)) {
        assert(spark.sparkContext.dagScheduler.activeQueryToJobs.isEmpty)
        assert(spark.sparkContext.dagScheduler.jobIdToQueryExecutionId.isEmpty)
      }
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  case class MockCallbackEagerCommand(
      var trackerAnalyzed: QueryPlanningTracker = null,
      var trackerReadyForExecution: QueryPlanningTracker = null)
      extends QueryPlanningTrackerCallback {
    def analyzed(trackerFromCallback: QueryPlanningTracker, plan: LogicalPlan): Unit = {
      trackerAnalyzed = trackerFromCallback
      assert(trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.ANALYSIS))
      assert(!trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.OPTIMIZATION))
      assert(!trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.PLANNING))
      assert(plan != null)
    }
    def readyForExecution(trackerFromCallback: QueryPlanningTracker): Unit = {
      trackerReadyForExecution = trackerFromCallback
      assert(trackerReadyForExecution.phases.keySet.contains(QueryPlanningTracker.ANALYSIS))
      assert(!trackerReadyForExecution.phases.keySet.contains(QueryPlanningTracker.OPTIMIZATION))
      assert(!trackerReadyForExecution.phases.keySet.contains(QueryPlanningTracker.PLANNING))
    }
    def assertAnalyzed(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution == null)
    }
    def assertCommandExecuted(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution != null)
    }
    def assertOptimized(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution != null)
    }
    def assertSparkPlanPrepared(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution != null)
    }
    def assertExecutedPlanPrepared(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution != null)
    }
  }
  case class MockCallback(
      var trackerAnalyzed: QueryPlanningTracker = null,
      var trackerReadyForExecution: QueryPlanningTracker = null)
      extends QueryPlanningTrackerCallback {
    override def analysisFailed(
        trackerFromCallback: QueryPlanningTracker,
        analyzedPlan: LogicalPlan): Unit = {
      trackerAnalyzed = trackerFromCallback
      assert(!trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.ANALYSIS))
      assert(!trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.OPTIMIZATION))
      assert(!trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.PLANNING))
      assert(analyzedPlan != null)
    }
    def analyzed(trackerFromCallback: QueryPlanningTracker, plan: LogicalPlan): Unit = {
      trackerAnalyzed = trackerFromCallback
      assert(trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.ANALYSIS))
      assert(!trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.OPTIMIZATION))
      assert(!trackerAnalyzed.phases.keySet.contains(QueryPlanningTracker.PLANNING))
      assert(plan != null)
    }
    def readyForExecution(trackerFromCallback: QueryPlanningTracker): Unit = {
      trackerReadyForExecution = trackerFromCallback
      assert(trackerReadyForExecution.phases.keySet.contains(QueryPlanningTracker.ANALYSIS))
      assert(trackerReadyForExecution.phases.keySet.contains(QueryPlanningTracker.OPTIMIZATION))
      assert(trackerReadyForExecution.phases.keySet.contains(QueryPlanningTracker.PLANNING))
    }
    def assertAnalyzed(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution == null)
    }
    def assertCommandExecuted(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution == null)
    }
    def assertOptimized(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution == null)
    }
    def assertSparkPlanPrepared(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution == null)
    }
    def assertExecutedPlanPrepared(): Unit = {
      assert(trackerAnalyzed != null)
      assert(trackerReadyForExecution != null)
    }
  }

  test("SPARK-59689: isEagerlyExecutedCommand classifies eager-command plan shapes") {
    val parser = spark.sessionState.sqlParser
    // A bare command and a non-command query, obtained without executing them.
    val command = parser.parsePlan("SET spark.sql.ansi.enabled=true")
    assert(command.isInstanceOf[Command])
    val query = parser.parsePlan("SELECT 1")
    assert(!query.isInstanceOf[Command])

    // The WithCTE-wrapped shapes cannot arise from SQL parsing (a CTE on a DML command is pushed
    // into the command's query child), so build them directly. This is the classifier EXECUTE
    // IMMEDIATE's deferral and INTO rejection both gate on.
    assert(QueryExecution.isEagerlyExecutedCommand(command))
    assert(QueryExecution.isEagerlyExecutedCommand(Union(Seq(command, command))))
    assert(QueryExecution.isEagerlyExecutedCommand(WithCTE(command, Nil)))
    assert(QueryExecution.isEagerlyExecutedCommand(WithCTE(Union(Seq(command, command)), Nil)))

    // Queries -- including a Union or WithCTE that wraps them -- are not eager commands.
    assert(!QueryExecution.isEagerlyExecutedCommand(query))
    assert(!QueryExecution.isEagerlyExecutedCommand(Union(Seq(query, query))))
    assert(!QueryExecution.isEagerlyExecutedCommand(WithCTE(query, Nil)))
    assert(!QueryExecution.isEagerlyExecutedCommand(Union(Seq(command, query))))
  }

  test("SPARK-63562: rendering a QueryExecution does not lock it") {
    // A thread that is planning the query can need the lock of the QueryExecution while the
    // rendering thread waits for the analyzed plan, so the rendering must not hold that lock.
    val qe = spark.range(1).queryExecution
    qe.executedPlan
    val rendering = new Thread(() => qe.toString)
    rendering.setDaemon(true)
    qe.synchronized {
      rendering.start()
      rendering.join(60 * 1000)
      assert(!rendering.isAlive, "toString waits for the lock of the QueryExecution")
    }
  }
}

class ExtendedInfo extends ExtendedExplainGenerator {

  override def title: String = "Test"

  override def generateExtendedInfo(plan: SparkPlan): String = {
    val info = mutable.LinkedHashSet[String]() // don't allow duplicates
    extensionInfo(plan, info)
    info.mkString("\n")
  }

  def getActualPlan(plan: SparkPlan): SparkPlan = {
    plan match {
      case p : AdaptiveSparkPlanExec => getActualPlan(p.executedPlan)
      case p : QueryStageExec => p.plan
      case p : WholeStageCodegenExec => p.child
      case p => p
    }
  }

  def extensionInfo(p: SparkPlan, info: mutable.Set[String]): Unit = {
    //    val info = mutable.Set[String]() // don't allow duplicates
    val actualPlan = getActualPlan(p)
    if (actualPlan.innerChildren.nonEmpty) {
      actualPlan.innerChildren.foreach(c => {
        extensionInfo(c.asInstanceOf[SparkPlan], info)
      })
    }
    if (actualPlan.children.nonEmpty) {
      actualPlan.children.foreach(c => {
        extensionInfo(c, info)
      })
    }
    actualPlan match {
      case p : LocalTableScanExec => info += s"Scan Info: ${p.nodeName}"
      case p : SortMergeJoinExec => info += s"SMJ Info: ${p.nodeName}"
      case p : ProjectExec => info += s"Project Info: ${p.nodeName}"
      case _ =>
    }
    ()
  }
}
