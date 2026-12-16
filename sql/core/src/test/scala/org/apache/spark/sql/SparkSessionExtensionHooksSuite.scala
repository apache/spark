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
package org.apache.spark.sql

import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

import org.apache.spark.internal.config
import org.apache.spark.shuffle.local.pipelined.PipelinedChannelShuffleManager
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.{ColumnarRule, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanHelper, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange._
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf

class SparkSessionExtensionHooksSuite extends PlanTest with AdaptiveSparkPlanHelper {
  private val selectiveJoinSql = "SELECT a.id FROM range(0, 50, 1, 2) a JOIN " +
    "(SELECT id FROM range(0, 50, 1, 2) WHERE id % 50 < 2) b ON a.id = b.id"
  private val repartSql = "SELECT /*+ REPARTITION(2, id) */ id FROM range(0, 4, 1, 1)"

  private def withExtSession(ext: SparkSessionExtensions => Unit)(f: SparkSession => Unit): Unit = {
    val spark = SparkSession.builder().master("local[4]").appName(getClass.getSimpleName)
      .config("spark.ui.enabled", "false")
      .config(config.SHUFFLE_MANAGER_INCREMENTAL.key,
        classOf[PipelinedChannelShuffleManager].getName).withExtensions(ext).getOrCreate()
    try withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "1m",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")(f(spark))
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  private def joinPlan(spark: SparkSession): SparkPlan = {
    val df = spark.sql(selectiveJoinSql)
    assert(df.collect().map(_.getLong(0)).sorted.toSeq === Seq(0L, 1L))
    df.queryExecution.executedPlan
  }

  private def checkPlacement(spark: SparkSession, pipelined: Boolean): Unit = {
    Seq(false, true).foreach { aqe =>
      withSQLConf(
          SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val df = spark.sql(repartSql)
        assert(df.collect().map(_.getLong(0)).sorted.toSeq === Seq(0L, 1L, 2L, 3L))
        val plan = df.queryExecution.executedPlan
        assert(collect(plan) { case s: ShuffleExchangeExec => s.pipelined } === Seq(pipelined))
      }
    }
  }

  test("SPARK-63025: unconfigured sessions keep ordinary AQE stages and local pipelining") {
    withExtSession(_ => ()) { spark =>
      assert(spark.sessionState.pipelinedExchangePlacementPolicy eq
        NoopPipelinedExchangePlacementPolicy)
      assert(spark.sessionState.adaptiveRulesHolder.resultStageOptimizerRules.isEmpty)
      assert(spark.sessionState.adaptiveRulesHolder.physicalPreparationRules.isEmpty)
      assert(!spark.extensions.hasOptimizerOrPlannerExtensions)
      assert(collect(joinPlan(spark)) { case s: ShuffleQueryStageExec => s }.size === 2)
      checkPlacement(spark, pipelined = true)
    }
  }

  test("SPARK-63025: preparation and result rules run in order in their own session and phase") {
    val events = new ConcurrentLinkedQueue[String]()
    def record(tag: String)(session: org.apache.spark.sql.SparkSession): Rule[SparkPlan] = plan => {
      assert(session eq plan.session)
      events.add(tag)
      plan
    }
    withExtSession { ext =>
      ext.injectPhysicalPreparationRule(record("prep1"))
      ext.injectPhysicalPreparationRule(record("prep2"))
      ext.injectQueryStageOptimizerRule(record("stage"))
      ext.injectResultStageOptimizerRule(record("result1"))
      ext.injectResultStageOptimizerRule(record("result2"))
      ext.injectColumnar(s => new ColumnarRule {
        override def preColumnarTransitions: Rule[SparkPlan] = record("columnar")(s)
      })
    } { spark =>
      Seq(spark, spark.cloneSession()).foreach { session =>
        session.withActive {
          events.clear()
          joinPlan(session)
          val log = events.asScala.toList
          assert(!log.exists(_.startsWith("prep")))
          assert(log.count(_ == "result1") === 1)
          assert(log.takeRight(4) === Seq("stage", "result1", "result2", "columnar"))
          events.clear()
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
            assert(session.sql(repartSql).collect().length === 4)
            assert(events.asScala.toList === Seq("prep1", "prep2", "columnar"))
          }
        }
      }
    }
  }

  test("SPARK-63025: policies compose for exchange vetoes, AQE deferral and subgroup barriers") {
    withExtSession { ext =>
      ext.injectPipelinedExchangePlacementPolicy(_ => new PipelinedExchangePlacementPolicy {
        override def shouldDeferExchangeStage(e: Exchange, plan: SparkPlan, c: SQLConf): Boolean =
          c.getConfString("spark.test.deferAll", "false").toBoolean ||
            collect(plan) { case j: SortMergeJoinExec => j.left }.exists(_.exists(_ eq e))
        override def canPipelineExchange(
            ex: ShuffleExchangeLike, p: SparkPlan, aqe: Boolean, c: SQLConf): Boolean =
          !c.getConfString("spark.test.vetoPipeline", "false").toBoolean
      })
      ext.injectPipelinedExchangePlacementPolicy(_ => new PipelinedExchangePlacementPolicy {
        override def selectSubgroupBarrierIds(
            ids: Set[Int], p: SparkPlan, aqe: Boolean, c: SQLConf): Set[Int] =
          if (c.getConfString("spark.test.cutSubgroup", "false").toBoolean) ids else Set.empty
      })
    } { spark =>
      assert(spark.extensions.hasOptimizerOrPlannerExtensions)
      val plan = joinPlan(spark)
      assert(collect(plan) { case s: ShuffleQueryStageExec => s }.size === 1)
      assert(exists(plan)(_.isInstanceOf[BroadcastHashJoinExec]))
      withSQLConf("spark.test.deferAll" -> "true") { joinPlan(spark) }
      val clone = spark.cloneSession()
      clone.withActive {
        checkPlacement(clone, pipelined = true)
        Seq("spark.test.vetoPipeline", "spark.test.cutSubgroup").foreach { flag =>
          withSQLConf(flag -> "true") { checkPlacement(clone, pipelined = false) }
        }
      }
    }
  }
}
