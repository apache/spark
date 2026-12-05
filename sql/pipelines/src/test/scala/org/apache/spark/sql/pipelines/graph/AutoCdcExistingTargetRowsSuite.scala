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

package org.apache.spark.sql.pipelines.graph

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.pipelines.autocdc.{AutoCdcReservedNames, ChangeArgs, ColumnSelection,
  ScdType, UnqualifiedColumnName}
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.test.SharedSparkSession

/**
 * End-to-end tests for an AutoCDC flow whose target table already exists without the reserved
 * CDC metadata column, i.e. a target that the flow did not create.
 *
 * See the Auto CDC requirements in the programming guide for what is not detected.
 */
class AutoCdcExistingTargetRowsSuite
    extends ExecutionTest
    with SharedSparkSession
    with AutoCdcGraphExecutionTestMixin {

  import testImplicits._

  private def targetName: String = s"$catalog.$namespace.target"

  /** Rows (id, name, seq) the target holds before the AutoCDC flow first runs. */
  private val existingData = Seq((1, "a", 1L), (2, "b", 2L), (3, "c", 3L))
  private val existingRows = existingData.map(Row.fromTuple)

  private def createTargetTable(): Unit =
    spark.sql(s"CREATE TABLE $targetName (id INT NOT NULL, name STRING, seq BIGINT)")

  /** Creates the target outside the pipeline, holding `existingData`. */
  private def createTargetOutsidePipeline(): Unit = {
    createTargetTable()
    existingData.toDF("id", "name", "seq").writeTo(targetName).append()
  }

  /** Creates the target holding `existingData` with an earlier run of an append flow. */
  private def createTargetWithAppendFlow(): Unit = {
    val stream = MemoryStream[(Int, String, Long)]
    stream.addData(existingData)
    runPipeline(new TestGraphRegistrationContext(spark) {
      registerTable(
        "target",
        query = Some(dfFlowFunc(stream.toDF().toDF("id", "name", "seq"))),
        catalog = Some(catalog),
        database = Some(namespace))
    })
  }

  /**
   * A pipeline whose AutoCDC flow upserts id 2 at seq 20, deletes id 3 at seq 30 and inserts
   * id 4 at seq 40.
   */
  private def autoCdcPipeline(scdType: ScdType): TestGraphRegistrationContext = {
    val stream = MemoryStream[(Int, String, Long, Boolean)]
    stream.addData((2, "b2", 20L, false), (3, null, 30L, true), (4, "d", 40L, false))
    singleAutoCdcFlowPipeline(
      flowName = "flow",
      target = "target",
      sourceDf = stream.toDF().toDF("id", "name", "seq", "is_delete"),
      keys = Seq("id"),
      sequencing = $"seq",
      deleteCondition = Some($"is_delete"),
      columnSelection =
        Some(ColumnSelection.ExcludeColumns(Seq(UnqualifiedColumnName("is_delete")))),
      scdType = scdType)
  }

  /** The user columns of the target's current rows. */
  private def currentRows(scdType: ScdType) = {
    val target = spark.table(targetName)
    val current = scdType match {
      case ScdType.Type1 => target
      case ScdType.Type2 => target.where("__END_AT IS NULL")
    }
    current.select("id", "name", "seq")
  }

  /** The rows the AutoCDC flow leaves current when it applies all three changes. */
  private val changedRows = Seq(Row(2, "b2", 20L), Row(4, "d", 40L))

  /** How the target exists before the AutoCDC flow first runs, and whether it holds rows. */
  private val targetOrigins: Seq[(String, () => Unit, Boolean)] = Seq(
    ("a non-empty target created outside the pipeline", () => createTargetOutsidePipeline(), true),
    ("a non-empty target fed by an append flow in an earlier run",
      () => createTargetWithAppendFlow(), true),
    ("an empty target created outside the pipeline", () => createTargetTable(), false)
  )

  for {
    scdType <- Seq(ScdType.Type1, ScdType.Type2)
    (origin, createTarget, holdsRows) <- targetOrigins
  } {
    val expectation =
      if (holdsRows) "fails before writing, and a full refresh then applies the changes"
      else "applies the changes"
    test(s"SPARK-62474: $scdType flow into $origin $expectation") {
      createTarget()

      if (holdsRows) {
        // The rejected run leaves the target untouched, so a second run fails the same way.
        (1 to 2).foreach { _ =>
          val ex = intercept[RuntimeException] { runPipeline(autoCdcPipeline(scdType)) }
          checkErrorInPipelineFailure(
            failure = ex,
            condition = "AUTOCDC_INVALID_STATE.TARGET_HAS_ROWS_WITHOUT_METADATA",
            sqlState = Some("42000"),
            parameters = Map(
              "tableName" -> targetName,
              "metadataColumnName" -> AutoCdcReservedNames.cdcMetadataColName))
          assert(spark.table(targetName).columns.toSeq == Seq("id", "name", "seq"))
          checkAnswer(spark.table(targetName), existingRows)
        }

        val updateCtx = TestPipelineUpdateContext(
          spark,
          autoCdcPipeline(scdType).toDataflowGraph,
          storageRoot,
          fullRefreshTables = SomeTables(Set(
            fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)))))
        updateCtx.pipelineExecution.runPipeline()
        updateCtx.pipelineExecution.awaitCompletion()
      } else {
        runPipeline(autoCdcPipeline(scdType))
      }
      checkAnswer(currentRows(scdType), changedRows)
    }
  }

  test("SPARK-62474: an AutoCDC flow into a non-empty target that does not support " +
    "row-level operations fails with AUTOCDC_TARGET_DOES_NOT_SUPPORT_MERGE and keeps the rows") {
    // The session catalog's default format, parquet, does not support row-level operations.
    val parquetCatalog = TestGraphRegistrationContext.DEFAULT_CATALOG
    val parquetDatabase = TestGraphRegistrationContext.DEFAULT_DATABASE
    val parquetTarget = s"$parquetCatalog.$parquetDatabase.target"
    spark.sql(s"CREATE TABLE $parquetTarget (id INT NOT NULL, name STRING, seq BIGINT)")
    existingData.toDF("id", "name", "seq").write.insertInto(parquetTarget)

    val stream = MemoryStream[(Int, String, Long)]
    stream.addData((2, "b2", 20L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target")
      registerFlow(AutoCdcFlow(
        identifier = fullyQualifiedIdentifier("flow"),
        destinationIdentifier = fullyQualifiedIdentifier("target"),
        func = dfFlowFunc(stream.toDF().toDF("id", "name", "seq")),
        queryContext = QueryContext(
          currentCatalog = Some(parquetCatalog),
          currentDatabase = Some(parquetDatabase)),
        origin = QueryOrigin.empty,
        changeArgs = ChangeArgs(
          keys = Seq(UnqualifiedColumnName("id")),
          sequencing = $"seq",
          storedAsScdType = ScdType.Type1)))
    }

    val ex = intercept[RuntimeException] { runPipeline(ctx) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_TARGET_DOES_NOT_SUPPORT_MERGE",
      sqlState = Some("0A000"),
      parameters = Map(
        "tableName" -> s"`$parquetCatalog`.`$parquetDatabase`.`target`",
        "format" -> "parquet"))
    checkAnswer(spark.table(parquetTarget), existingRows)
  }
}
