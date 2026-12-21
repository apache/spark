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

import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, SinglePartition}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.{ColumnarRule, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanHelper, AQEEnablePipelinedShuffle, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange._
import org.apache.spark.sql.internal.SQLConf

class SparkSessionExtensionHooksSuite extends PlanTest with LocalSparkSession
  with AdaptiveSparkPlanHelper {
  private val repartSql = "SELECT /*+ REPARTITION(2, id) */ id FROM range(0, 4, 1, 1)"

  private def withExtSession(ext: SparkSessionExtensions => Unit)(f: SparkSession => Unit): Unit = {
    val session = SparkSession.builder().master("local[4]").appName(getClass.getSimpleName)
      .config("spark.ui.enabled", "false")
      .config("spark.shuffle.manager.incremental",
        "org.apache.spark.shuffle.local.pipelined.PipelinedChannelShuffleManager")
      .withExtensions(ext).getOrCreate()
    spark = session
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "1m",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")(f(session))
  }

  private def joinPlan(spark: SparkSession): SparkPlan = {
    val df = spark.sql("SELECT a.id FROM range(0, 50, 1, 2) a JOIN " +
      "(SELECT id FROM range(0, 50, 1, 2) WHERE id % 50 < 2) b ON a.id = b.id")
    assert(df.collect().map(_.getLong(0)).sorted.toSeq === Seq(0L, 1L))
    df.queryExecution.executedPlan
  }

  private def checkPlacement(spark: SparkSession, pipelined: Boolean): Unit =
    for (aqe <- Seq(false, true)) {
      withSQLConf(
          SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key -> "true",
          SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        val df = spark.sql(repartSql)
        assert(df.collect().map(_.getLong(0)).sorted.toSeq === Seq(0L, 1L, 2L, 3L))
        def flags(p: SparkPlan) = collect(p) { case s: ShuffleExchangeExec => s.pipelined }
        assert(flags(df.queryExecution.executedPlan) === Seq(pipelined))
        val sum = spark.sql(s"SELECT sum(id) FROM ($repartSql)").toDF("total")
        assert(sum.collect().toSeq === Seq(Row(6L)))
        val result = sum.queryExecution.executedPlan
        assert(flags(result) === Seq(pipelined || aqe, pipelined), result)
        if (aqe && !pipelined) {
          assert(collect(result) { case q: ShuffleQueryStageExec => q.isMaterialized } == Seq(true))
          assert(sum.collect().toSeq === Seq(Row(6L)))
        }
      }
    }

  test("SPARK-63025: unconfigured sessions keep ordinary AQE stages and local pipelining") {
    withExtSession(_ => ()) { spark =>
      val holder = spark.sessionState.adaptiveRulesHolder
      assert(holder.pipelinedExchangePlacementPolicy eq NoopPipelinedExchangePlacementPolicy)
      assert(holder.resultStageOptimizerRules.isEmpty && holder.physicalPreparationRules.isEmpty)
      assert(!spark.extensions.hasOptimizerOrPlannerExtensions)
      assert(collect(joinPlan(spark)) { case s: ShuffleQueryStageExec => s }.size === 2)
      checkPlacement(spark, pipelined = true)
    }
  }

  test("SPARK-63025: rejected suffix capacity leaves no barriers across evaluations or actions") {
    withExtSession { ext =>
      ext.injectPipelinedExchangePlacementPolicy(_ => new PipelinedExchangePlacementPolicy {
        override def canPipelineExchange(
            ex: ShuffleExchangeLike, p: SparkPlan, aqe: Boolean, c: SQLConf): Boolean =
          ex.shuffleOrigin != REPARTITION_BY_NUM
      })
    } { spark =>
      withSQLConf(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "true") {
        val leaf = spark.range(0, 4, 1, 1).queryExecution.sparkPlan
        def chain(width: Int): SparkPlan = ShuffleExchangeExec(SinglePartition,
          ShuffleExchangeExec(HashPartitioning(leaf.output, width), leaf, REPARTITION_BY_NUM))
        def barriers(p: SparkPlan) = p.collect {
          case s: ShuffleExchangeLike if s.containsTag(PipelinedExchangePlacementPolicy.barrier) =>
            s.shuffleOrigin
        }

        // Four producers plus one final reader cannot fit local[4], even after the cut.
        val wide = chain(4)
        for (_ <- 1 to 2) {
          assert(AQEEnablePipelinedShuffle(wide) eq wide)
          assert(barriers(wide).isEmpty)
          assert(wide.executeCollect().map(_.getLong(0)).sorted.toSeq === Seq(0L, 1L, 2L, 3L))
          assert(barriers(wide).isEmpty)
        }
        val narrow = chain(2)
        val accepted = AQEEnablePipelinedShuffle(narrow)
        assert(accepted.collect { case s: ShuffleExchangeExec => s.pipelined } === Seq(true, false))
        assert(barriers(accepted) === Seq(REPARTITION_BY_NUM))
        assert(barriers(narrow).isEmpty)
      }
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
      Seq("prep1", "prep2").foreach(t => ext.injectPhysicalPreparationRule(record(t)))
      ext.injectQueryStageOptimizerRule(record("stage"))
      Seq("result1", "result2").foreach(t => ext.injectResultStageOptimizerRule(record(t)))
      ext.injectColumnar(s => new ColumnarRule {
        override def preColumnarTransitions: Rule[SparkPlan] = record("columnar")(s)
      })
    } { spark =>
      for (session <- Seq(spark, spark.cloneSession())) session.withActive {
        events.clear()
        joinPlan(session)
        val log = events.toArray(Array.empty[String]).toList
        assert(!log.exists(_.startsWith("prep")))
        assert(log.count(_ == "result1") === 1)
        assert(log.takeRight(4) === Seq("stage", "result1", "result2", "columnar"))
        events.clear()
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          assert(session.sql(repartSql).collect().length === 4)
          assert(events.toArray.toSeq === Seq("prep1", "prep2", "columnar"))
        }
      }
    }
  }

  test("SPARK-63025: placement policies compose and bind to each cloned session") {
    withExtSession { ext =>
      ext.injectPipelinedExchangePlacementPolicy(session => new PipelinedExchangePlacementPolicy {
        override def canPipelineExchange(
            ex: ShuffleExchangeLike, p: SparkPlan, aqe: Boolean, c: SQLConf): Boolean = {
          assert(session eq p.session)
          ex.shuffleOrigin != REPARTITION_BY_NUM || c.getConfString("spark.test.cut", "") != "veto"
        }
      })
      ext.injectPipelinedExchangePlacementPolicy(_ => new PipelinedExchangePlacementPolicy {
        override def selectSubgroupBarrierIds(
            ids: Set[Int], p: SparkPlan, aqe: Boolean, c: SQLConf): Set[Int] =
          if (c.getConfString("spark.test.cut", "") != "barrier") Set.empty
          else ids.intersect(p.collect { case s: ShuffleExchangeLike
              if s.shuffleOrigin == REPARTITION_BY_NUM => s.id }.toSet)
      })
    } { spark =>
      assert(spark.extensions.hasOptimizerOrPlannerExtensions)
      val clone = spark.cloneSession()
      assert(clone.sessionState.pipelinedExchangePlacementPolicy ne
        spark.sessionState.pipelinedExchangePlacementPolicy)
      clone.withActive {
        for (cut <- Seq("veto", "barrier")) withSQLConf("spark.test.cut" -> cut) {
          checkPlacement(clone, pipelined = false)
        }
      }
      checkPlacement(spark, pipelined = true)
    }
  }
}
