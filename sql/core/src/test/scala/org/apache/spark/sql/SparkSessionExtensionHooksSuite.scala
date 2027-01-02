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

import org.apache.spark.{MapOutputTrackerMaster, SparkEnv}
import org.apache.spark.sql.catalyst.plans.{Inner, PlanTest}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, SinglePartition}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.{ColumnarRule, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{
  AdaptiveSparkPlanHelper,
  AQEEnablePipelinedShuffle,
  ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange._
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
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

  private def cutRepartition(ext: SparkSessionExtensions): Unit = {
    ext.injectPipelinedExchangePlacementPolicy(_ => new PipelinedExchangePlacementPolicy {
      override def canPipelineExchange(
          ex: ShuffleExchangeLike, p: SparkPlan, aqe: Boolean, c: SQLConf): Boolean =
        ex.shuffleOrigin != REPARTITION_BY_NUM
    })
  }

  test("SPARK-63025: rejected suffix capacity leaves no barriers across evaluations or actions") {
    withExtSession(cutRepartition) { spark =>
      withSQLConf(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "true") {
        val leaf = spark.range(0, 4, 1, 1).queryExecution.sparkPlan
        def chain(width: Int): SparkPlan = ShuffleExchangeExec(SinglePartition,
          ShuffleExchangeExec(HashPartitioning(leaf.output, width), leaf, REPARTITION_BY_NUM))
        def barriers(p: SparkPlan): Seq[ShuffleOrigin] = p.collect {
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
        // Without AQE the prefix cannot be materialized before the pipelined job.
        assert(EnablePipelinedShuffle(narrow) eq narrow)
        val accepted = AQEEnablePipelinedShuffle(narrow)
        assert(accepted.collect { case s: ShuffleExchangeExec => s.pipelined } === Seq(true, false))
        assert(barriers(accepted) === Seq(REPARTITION_BY_NUM))
        assert(barriers(narrow).isEmpty)

        // Cutting one join input cuts both. Without a suffix even that pair stays untagged.
        val left = narrow.children.head
        val other = spark.range(0, 2, 1, 1).queryExecution.sparkPlan
        val right = ShuffleExchangeExec(HashPartitioning(other.output, 2), other)
        val join = SortMergeJoinExec(left.output, right.output, Inner, None, left, right)
        assert(AQEEnablePipelinedShuffle(join) eq join)
        val above = ShuffleExchangeExec(SinglePartition, join)
        assert(barriers(AQEEnablePipelinedShuffle(above)) ===
          Seq(REPARTITION_BY_NUM, ENSURE_REQUIREMENTS))
        assert(barriers(join).isEmpty)
      }
    }
  }

  test("SPARK-63025: policies see custom and reused shuffles without enabling unsafe groups") {
    val seen = new ConcurrentLinkedQueue[Int]()
    val candidates = new ConcurrentLinkedQueue[Set[Int]]()
    withExtSession { ext =>
      ext.injectPipelinedExchangePlacementPolicy(_ => new PipelinedExchangePlacementPolicy {
        override def selectSubgroupBarrierIds(
            ids: Set[Int], p: SparkPlan, aqe: Boolean, c: SQLConf): Set[Int] = {
          candidates.add(ids)
          Set.empty
        }
        override def canPipelineExchange(
            ex: ShuffleExchangeLike, p: SparkPlan, aqe: Boolean, c: SQLConf): Boolean = {
          seen.add(ex.id)
          true
        }
      })
    } { spark =>
      withSQLConf(SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "true") {
        val leaf = spark.range(0, 4, 1, 1).queryExecution.sparkPlan
        val native = ShuffleExchangeExec(HashPartitioning(leaf.output, 2), leaf)
        val custom = MyShuffleExchangeExec(native)
        for (rule <- Seq(EnablePipelinedShuffle, AQEEnablePipelinedShuffle);
            (input, expected) <- Seq(custom -> custom,
              ReusedExchangeExec(custom.output, custom) -> custom,
              ReusedExchangeExec(native.output, native) -> native)) {
          val plan = ShuffleExchangeExec(SinglePartition, input)
          seen.clear()
          assert(rule(plan) eq plan)
          assert(candidates.poll() === Set(plan.id, expected.id))
          assert(seen.toArray.toSeq === Seq(plan.id, expected.id))
          assert(!expected.containsTag(PipelinedExchangePlacementPolicy.barrier))
        }
        val other = spark.range(0, 2, 1, 1).queryExecution.sparkPlan
        val right = ShuffleExchangeExec(HashPartitioning(other.output, 2), other)
        val join = SortMergeJoinExec(custom.output, right.output, Inner, None, custom, right)
        seen.clear()
        assert(AQEEnablePipelinedShuffle(join) eq join)
        assert(candidates.poll() === Set(custom.id, right.id))
        assert(seen.toArray.toSeq === Seq(custom.id, right.id))
      }
    }
  }

  test("SPARK-63025: repeated actions recover reused barriers including columnar replacements") {
    val testTag = TreeNodeTag[String]("spark.test.exchangeTag")
    withExtSession { ext =>
      cutRepartition(ext)
      ext.injectColumnar(_ => new ColumnarRule {
        override def postColumnarTransitions: Rule[SparkPlan] = plan => plan.transformDown {
          case s: ShuffleExchangeExec if !s.pipelined &&
              s.conf.getConfString("spark.test.custom").toBoolean => MyShuffleExchangeExec(s)
        }
      })
      // Leave only the reuse alias in the result plan, so scanning for a direct stage cannot
      // accidentally find the original exchange and mask a missed barrier.
      ext.injectResultStageOptimizerRule(_ => plan => plan.transformDown {
        case q: ShuffleQueryStageExec => q.newReuseInstance(q.id, q.output)
        case s: ShuffleExchangeExec if s.pipelined =>
          s.setTagValue(testTag, "preserved")
          s
      })
    } { spark =>
      for (custom <- Seq(true, false); cleanup <- Seq(false, true)) {
        withSQLConf(
            SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "true",
            SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key -> cleanup.toString,
            "spark.test.custom" -> custom.toString) {
          // spark.sql itself pins DoNotCleanup. Use a Dataset transformation to honor the conf.
          val df = spark.sql(s"SELECT sum(id) FROM ($repartSql)").toDF("total")
          val plan = df.queryExecution.executedPlan
          def flags: Seq[Boolean] = collect(plan) { case s: ShuffleExchangeExec => s.pipelined }
          def tags: Seq[Option[String]] = collect(plan) {
            case s: ShuffleExchangeExec => s.getTagValue(testTag)
          }
          assert(df.collect().toSeq === Seq(Row(6L)))
          val Seq(stage) = collect(plan) { case q: ShuffleQueryStageExec => q }
          assert(stage.plan.isInstanceOf[ReusedExchangeExec])
          assert(stage.shuffle.isInstanceOf[MyShuffleExchangeExec] === custom)
          assert(stage.shuffle.containsTag(PipelinedExchangePlacementPolicy.barrier))
          assert(flags === Seq(true))
          assert(tags === Seq(Some("preserved")))
          assert(PipelinedExchangePlacementPolicy.hasOutputs(stage.shuffle) ===
            (!custom && !cleanup))
          assert(PipelinedExchangePlacementPolicy.hasOutputs(stage) === !cleanup)
          assert(df.collect().toSeq === Seq(Row(6L)))
          assert(flags === Seq(!cleanup))
          assert(tags === Seq(Some("preserved")))
        }
      }

      withSQLConf(
          SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key -> "true",
          SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key -> "false",
          "spark.test.custom" -> "true") {
        // Unmaterialized custom stage must report false without forcing dependency initialization.
        val leaf = spark.range(0, 4, 1, 2).queryExecution.sparkPlan
        val native = ShuffleExchangeExec(HashPartitioning(leaf.output, 2), leaf)
        val unmaterialized = ShuffleQueryStageExec(
          0, MyShuffleExchangeExec(native), native.canonicalized)
        assert(!PipelinedExchangePlacementPolicy.hasOutputs(unmaterialized))
        assert(!PipelinedExchangePlacementPolicy.hasOutputs(native))

        // Partial map output loss on a 2-mapper custom stage must fall back and preserve tags.
        val twoMappers = "SELECT /*+ REPARTITION(2, id) */ id FROM range(0, 4, 1, 2)"
        val df = spark.sql(s"SELECT sum(id) FROM ($twoMappers)").toDF("total")
        val plan = df.queryExecution.executedPlan
        assert(df.collect().toSeq === Seq(Row(6L)))
        val Seq(stage) = collect(plan) { case q: ShuffleQueryStageExec => q }
        assert(stage.shuffle.isInstanceOf[MyShuffleExchangeExec])
        assert(PipelinedExchangePlacementPolicy.hasOutputs(stage))
        val tracker = SparkEnv.get.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
        tracker.unregisterMapOutput(
          stage.shuffle.shuffleId, 0, SparkEnv.get.blockManager.blockManagerId)
        assert(tracker.getNumAvailableOutputs(stage.shuffle.shuffleId) === 1)
        assert(!PipelinedExchangePlacementPolicy.hasOutputs(stage))
        assert(df.collect().toSeq === Seq(Row(6L)))
        assert(collect(plan) {
          case s: ShuffleExchangeExec => (s.pipelined, s.getTagValue(testTag))
        } === Seq((false, Some("preserved"))))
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
