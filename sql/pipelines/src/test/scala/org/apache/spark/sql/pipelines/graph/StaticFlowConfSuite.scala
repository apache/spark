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

import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.immutable.ListMap

import org.apache.logging.log4j.Level

import org.apache.spark.SparkConf
import org.apache.spark.internal.config.DRIVER_MEMORY
import org.apache.spark.sql.internal.{SharedState, SQLConf, StaticSQLConf}
import org.apache.spark.sql.pipelines.common.FlowStatus
import org.apache.spark.sql.pipelines.logging.EventLevel
import org.apache.spark.sql.pipelines.util.SparkSessionUtils
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests how a pipeline handles confs that a running session cannot modify: pipeline-level ones
 * are skipped once per graph, flow-level ones fail the flow before it is analyzed.
 */
class StaticFlowConfSuite extends ExecutionTest with SharedSparkSession {
  private val allowListKey = StaticSQLConf.REFLECT_ALLOW_LIST.key

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(allowListKey, "java\\.util\\.UUID\\.randomUUID")

  /** Runs the graph to completion and returns the messages of its error events. */
  private def runAndGetErrors(ctx: TestGraphRegistrationContext): Seq[String] = {
    val updateContext = TestPipelineUpdateContext(spark, ctx.toDataflowGraph, storageRoot)
    updateContext.pipelineExecution.runPipeline()
    updateContext.pipelineExecution.awaitCompletion()
    updateContext.eventBuffer.getEvents.filter(_.error.nonEmpty).map(_.messageWithError)
  }

  /**
   * Asserts that the run failed because a flow was rejected before analysis with `condition`
   * naming `key`, and that its only other error is the run's summary of the flows that failed.
   */
  private def assertFlowRejected(errors: Seq[String], condition: String, key: String): Unit = {
    val (flowErrors, runErrors) = errors.partition(_.startsWith("Failed to resolve flow:"))
    assert(flowErrors.nonEmpty, errors.mkString("\n"))
    assert(flowErrors.forall(e => e.contains(condition) && e.contains(key)), errors.mkString("\n"))
    assert(runErrors.forall(_.contains("Failed to resolve flows in the pipeline")),
      errors.mkString("\n"))
  }

  private def tableExists(name: String): Boolean =
    spark.catalog.tableExists(fullyQualifiedIdentifier(name).toString)

  test("SPARK-61825: a flow-level static conf fails the flow before it is analyzed") {
    val plan = spark.sessionState.sqlParser.parsePlan(
      "SELECT reflect('java.lang.System', 'getProperty', 'java.version') AS v")
    // The flow's plan is built when the flow is analyzed, as for a flow defined over Spark
    // Connect, where building the plan may already analyze parts of it.
    val planBuilt = new AtomicBoolean(false)
    val ctx = new TestGraphRegistrationContext(spark) {
      registerMaterializedView(
        "mv",
        query = FlowAnalysis.createFlowFunctionFromPlanBuilder { _ =>
          planBuilt.set(true)
          plan
        },
        sqlConf = Map(allowListKey -> ".*"))
    }
    assertFlowRejected(runAndGetErrors(ctx), "CANNOT_MODIFY_STATIC_CONFIG", allowListKey)
    assert(!planBuilt.get, "the flow's plan was built before its static conf was rejected")
    assert(!tableExists("mv"))
  }

  test("SPARK-61825: a flow-level core conf fails the flow whatever the order of its confs") {
    val session = spark
    import session.implicits._
    val rejectsCoreConfsKey = SQLConf.SET_COMMAND_REJECTS_SPARK_CORE_CONFS.key
    withSQLConf(rejectsCoreConfsKey -> "true") {
      Seq(
        "flag_first" -> ListMap(rejectsCoreConfsKey -> "false", DRIVER_MEMORY.key -> "1234m"),
        "flag_last" -> ListMap(DRIVER_MEMORY.key -> "1234m", rejectsCoreConfsKey -> "false")
      ).foreach { case (name, flowConf) =>
        val ctx = new TestGraphRegistrationContext(spark) {
          registerMaterializedView(name, query = dfFlowFunc(Seq(1).toDF("x")), sqlConf = flowConf)
        }
        assertFlowRejected(runAndGetErrors(ctx), "CANNOT_MODIFY_CONFIG", DRIVER_MEMORY.key)
        assert(!tableExists(name))
      }
    }
  }

  test("SPARK-61825: a pipeline-level static conf is skipped with one warning per graph") {
    val session = spark
    import session.implicits._
    val appender = new LogAppender("pipeline-level conf warnings")
    val helperLogger = SparkSessionUtils.getClass.getName.stripSuffix("$")
    withLogAppender(appender, Seq(helperLogger), level = Some(Level.WARN)) {
      val ctx = new TestGraphRegistrationContext(spark, sqlConf = Map(allowListKey -> ".*")) {
        registerMaterializedView("a", query = dfFlowFunc(Seq(1, 2).toDF("x")))
        registerMaterializedView("b", query = readFlowFunc("a"))
        registerMaterializedView("c", query = readFlowFunc("b"))
      }
      val updateContext = TestPipelineUpdateContext(spark, ctx.toDataflowGraph, storageRoot)
      updateContext.pipelineExecution.runPipeline()
      updateContext.pipelineExecution.awaitCompletion()
      Seq("a", "b", "c").foreach { name =>
        assertFlowProgressEvent(
          eventBuffer = updateContext.eventBuffer,
          identifier = fullyQualifiedIdentifier(name),
          expectedFlowStatus = FlowStatus.COMPLETED,
          expectedEventLevel = EventLevel.INFO)
      }
    }
    val warnings = appender.loggingEvents
      .map(_.getMessage.getFormattedMessage)
      .filter(_.contains(allowListKey))
    assert(warnings.size == 1, warnings.mkString("\n"))
  }

  test("SPARK-61825: a pipeline-level warehouse directory does not set up the warehouse again") {
    val session = spark
    import session.implicits._
    val appender = new LogAppender("warehouse path messages")
    val warehouseKey = StaticSQLConf.WAREHOUSE_PATH.key
    withTempDir { dir =>
      withLogAppender(appender, Seq(SharedState.getClass.getName.stripSuffix("$"))) {
        val ctx = new TestGraphRegistrationContext(
            spark, sqlConf = Map(warehouseKey -> dir.getCanonicalPath)) {
          registerMaterializedView("a", query = dfFlowFunc(Seq(1).toDF("x")))
          registerMaterializedView("b", query = readFlowFunc("a"))
        }
        assert(runAndGetErrors(ctx).isEmpty)
      }
    }
    val messages = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
    assert(!messages.exists(_.contains("Warehouse path is")), messages.mkString("\n"))
  }
}
