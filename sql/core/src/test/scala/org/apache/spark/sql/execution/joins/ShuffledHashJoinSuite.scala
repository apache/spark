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

package org.apache.spark.sql.execution.joins

import org.scalatest.concurrent.{Signaler, ThreadSignaler}
import org.scalatest.time.{Seconds, Span}

import org.apache.spark.{SparkEnv, SparkFunSuite}
import org.apache.spark.shuffle.streaming.StreamingShuffleManager
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.LocalSparkSession.withSparkSession
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.catalyst.expressions.{
  Add, Alias, AttributeReference, BoundReference, IntegralDivide, Literal, Remainder}
import org.apache.spark.sql.catalyst.expressions.aggregate.Count
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.exchange.{
  BroadcastExchangeExec,
  PipelinedShuffleEligibility,
  PipelinedShuffleTestSession,
  ShuffleExchangeExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.LongType

class ShuffledHashJoinSuite extends SparkFunSuite
  with SQLConfHelper with PipelinedShuffleTestSession {

  // Keep one partition even for an empty build, and bypass optimizer empty-relation propagation.
  private def scan(rows: InternalRow*): LocalTableScanExec = {
    LocalTableScanExec(Seq(AttributeReference("k", LongType)()), rows, None, useSingleTask = true)
  }

  private def join(left: SparkPlan, right: SparkPlan, kind: JoinType): ShuffledHashJoinExec = {
    ShuffledHashJoinExec(Seq(left.output.head), right.output, kind, BuildRight, None, left, right)
  }

  private def run(plan: SparkPlan): Seq[Row] = {
    val executed = CollapseCodegenStages()(plan)
    assert(executed.isInstanceOf[WholeStageCodegenExec] == conf.wholeStageEnabled)
    implicit val signaler: Signaler = ThreadSignaler
    failAfter(Span(60, Seconds))(executed.executeCollectPublic().toSeq)
  }

  private def checkProbeProjection(spark: SparkSession, streaming: Boolean): Unit = {
    for (codegen <- Seq(false, true); kind <- Seq(Inner, LeftSemi)) {
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
          SQLConf.CODEGEN_FALLBACK.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.SHUFFLE_PARTITIONS.key -> "2",
          SQLConf.ANSI_ENABLED.key -> "true") {
        val df = spark.sql(
          s"""SELECT /*+ SHUFFLE_HASH(b) */ p.bad
             |FROM (SELECT id, IF(spark_partition_id() >= 0, raise_error('probe-evaluated'), id) bad
             |      FROM (SELECT /*+ REPARTITION(2, id) */ id FROM range(0,100,1,2))) p
             |${kind.sql} JOIN (SELECT id FROM range(0,4,1,2) WHERE spark_partition_id() < 0) b
             |ON p.id=b.id""".stripMargin)
        val prepared = df.queryExecution.executedPlan
        // The local SQL rule only selects channel shuffles. Exercise the same physical plan
        // with the streaming transport, whose writers require termination acknowledgements.
        val plan = if (streaming) {
          PipelinedShuffleEligibility.markExchanges(prepared)(_ => true)
        } else {
          prepared
        }
        val shj = plan.collectFirst { case j: ShuffledHashJoinExec => j }.get
        assert(shj.joinType == kind && shj.buildSide == BuildRight)
        assert(shj.left.exists(_.isInstanceOf[WholeStageCodegenExec]) == codegen)
        assert(shj.left.exists {
          case p: ProjectExec => p.child.exists {
            case s: ShuffleExchangeExec => s.pipelined
            case _ => false
          }
          case _ => false
        }, plan)
        implicit val signaler: Signaler = ThreadSignaler
        failAfter(Span(60, Seconds)) {
          assert(if (streaming) plan.executeCollect().isEmpty else df.collect().isEmpty)
        }
        if (!streaming) {
          val probe = shj.left.collectFirst { case s: ShuffleExchangeExec => s }.get
          assert(probe.longMetric("recordsRead").value == 100)
        }
      }
    }
  }

  test("SPARK-63062: drain a channel shuffle without evaluating the probe projection") {
    withPipelinedSession("probe-projection", aqe = false, channelBatchSize = 2,
        channelQueueCapacity = 1) { spark =>
      checkProbeProjection(spark, streaming = false)
    }
  }

  test("SPARK-63062: evaluate the projected probe with a nonempty build") {
    withPipelinedSession("projected-probe", aqe = false) { spark =>
      for (codegen <- Seq(false, true)) {
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
            SQLConf.CODEGEN_FALLBACK.key -> "false",
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
          val df = spark.sql(
            """SELECT /*+ SHUFFLE_HASH(b) */ p.v
              |FROM (SELECT id, IF(spark_partition_id() >= 0, id + 10, id) v
              |      FROM (SELECT /*+ REPARTITION(2, id) */ id FROM range(0,100,1,2))) p
              |JOIN range(0,4,1,2) b ON p.id=b.id""".stripMargin)
          val plan = df.queryExecution.executedPlan
          assert(plan.collect { case s: ShuffleExchangeExec => s.pipelined } == Seq(true, true))
          assert(df.collect().map(_.getLong(0)).sorted.toSeq == Seq(10L, 11L, 12L, 13L))
        }
      }
    }
  }

  test("SPARK-63062: drain a streaming shuffle without evaluating the probe projection") {
    val session = SparkSession.builder().master("local[8]").appName("streaming-projection")
      .config("spark.shuffle.manager.incremental", "streaming")
      .config("spark.shuffle.streaming.writerConnectionTimeout", "30s")
      .getOrCreate()
    withSparkSession(session) { spark =>
      assert(SparkEnv.get.pipelinedShuffleManager.isInstanceOf[StreamingShuffleManager])
      checkProbeProjection(spark, streaming = true)
    }
  }

  test("SPARK-63062: drain a streaming shuffle writer with an empty build") {
    val session = SparkSession.builder().master("local[4]").appName("streaming-probe")
      .config("spark.shuffle.manager.incremental", "streaming")
      .config("spark.shuffle.streaming.writerConnectionTimeout", "30s")
      .getOrCreate()
    withSparkSession(session) { _ =>
      assert(SparkEnv.get.pipelinedShuffleManager.isInstanceOf[StreamingShuffleManager])
      for (codegen <- Seq(true, false)) {
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
            SQLConf.CODEGEN_FALLBACK.key -> "false") {
          val rows = (1L to 100L).map(i => InternalRow(i))
          val exchange = ShuffleExchangeExec(SinglePartition, scan(rows: _*), pipelined = true)
          // The streaming shuffle does not report recordsRead. Count rows at its consumer.
          val batches = RowToColumnarExec(exchange)
          assert(run(join(ColumnarToRowExec(batches), scan(), Inner)).isEmpty)
          assert(batches.longMetric("numInputRows").value == rows.size)
        }
      }
    }
  }

  for (codegen <- Seq(true, false)) {
    test(s"SPARK-63062: decide whether to probe per partition (codegen=$codegen)") {
      withPipelinedSession("mixed-build", aqe = false) { spark =>
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
            SQLConf.CODEGEN_FALLBACK.key -> "false") {
          def twoPartitions(keys: Long*): RDDScanExec = {
            val rows = spark.sparkContext.parallelize(keys.map(k => InternalRow(k)), 2)
            RDDScanExec(Seq(AttributeReference("k", LongType)()), rows, "keys")
          }
          // Only partition 1 has build rows. Do not skip its matches or read partition 0.
          val probe = twoPartitions(1L, 2L, 3L, 4L)
          assert(run(join(probe, twoPartitions(3L), Inner)) == Seq(Row(3L, 3L)))
          assert(probe.longMetric("numOutputRows").value == 2)
        }
      }
    }

    test(s"SPARK-63062: skip only probes that cannot produce rows (codegen=$codegen)") {
      withPipelinedSession("empty-build", aqe = false) { _ =>
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
            SQLConf.CODEGEN_FALLBACK.key -> "false") {
          for (kind <- Seq(Inner, LeftSemi)) {
            val probe = scan(InternalRow(1L), InternalRow(2L))
            assert(run(join(probe, scan(), kind)).isEmpty)
            assert(probe.longMetric("numOutputRows").value == 0)
            val regular = ShuffleExchangeExec(SinglePartition, scan(InternalRow(1L)))
            assert(run(join(regular, scan(), kind)).isEmpty)
            assert(regular.longMetric("recordsRead").value == 0)
            val columnar = ColumnarToRowExec(RowToColumnarExec(probe))
            assert(run(join(columnar, scan(), kind)).isEmpty)
            assert(probe.longMetric("numOutputRows").value == 0)
            val expected = if (kind == Inner) Row(1L, 1L) else Row(1L)
            assert(run(join(columnar, scan(InternalRow(1L)), kind)) == Seq(expected))
          }

          val probe = scan(InternalRow(1L), InternalRow(null))
          val anti = join(probe, scan(), LeftAnti)
          assert(run(anti) == Seq(Row(1L), Row(null)))
          assert(run(join(probe, scan(InternalRow(null)), LeftAnti)) == Seq(Row(1L), Row(null)))
          assert(run(join(probe, scan(), LeftOuter)) == Seq(Row(1L, null), Row(null, null)))

          // Only broadcast hash joins implement null-aware anti join. Fuse one above the
          // shuffled join and distinguish an empty build from one containing a null key.
          for (hasNull <- Seq(true, false)) {
            val build = if (hasNull) scan(InternalRow(null)) else scan()
            val mode = HashedRelationBroadcastMode(
              Seq(BoundReference(0, LongType, nullable = true)), isNullAware = true)
            val naaj = BroadcastHashJoinExec(anti.output, build.output, LeftAnti, BuildRight,
              None, anti, BroadcastExchangeExec(mode, build), isNullAwareAntiJoin = true)
            assert(run(naaj) == (if (hasNull) Nil else Seq(Row(1L), Row(null))))
          }

          // The two shuffled joins get separate stages. The upper one's fused parent still
          // has to emit its global count when the upper join skips the lower join's output.
          val lowerProbe = scan(InternalRow(1L))
          val lowerBuild = ShuffleExchangeExec(SinglePartition, scan(InternalRow(1L)),
            pipelined = true)
          val upper = join(join(lowerProbe, lowerBuild, Inner), scan(), Inner)
          val count = Count(Seq(Literal(1))).toAggregateExpression()
          val agg = HashAggregateExec(None, false, None, Nil, Seq(count),
            Seq(count.resultAttribute), 0, Seq(Alias(count.resultAttribute, "count")()), upper)
          assert(run(agg) == Seq(Row(0L)))
          assert(lowerBuild.longMetric("recordsRead").value == 1)
          assert(lowerProbe.longMetric("numOutputRows").value == 0)
        }
      }
    }

    test(s"SPARK-63062: drain pipelined probes without evaluating keys (codegen=$codegen)") {
      withPipelinedSession("drain-probe", aqe = false, channelBatchSize = 2,
          channelQueueCapacity = 1) { _ =>
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
            SQLConf.CODEGEN_FALLBACK.key -> "false",
            SQLConf.ANSI_ENABLED.key -> "true") {
          for (kind <- Seq(Inner, LeftSemi); staged <- Seq(false, true)) {
            val rows = (1L to 100L).map(i => InternalRow(i))
            val exchange = ShuffleExchangeExec(SinglePartition, scan(rows: _*), pipelined = true)
            val probe = if (staged) {
              val stage = ShuffleQueryStageExec(0, exchange, exchange.canonicalized)
              ColumnarToRowExec(RowToColumnarExec(stage))
            } else {
              exchange
            }
            // A real probe would throw, even though its lookup could never find a match.
            val key = Remainder(probe.output.head, Literal(0L))
            val build = scan()
            val plan = ShuffledHashJoinExec(Seq(key), build.output, kind, BuildRight, None,
              probe, build)
            assert(run(plan).isEmpty)
            assert(exchange.longMetric("recordsRead").value == rows.size)
          }

          def probe: SparkPlan = {
            ShuffleExchangeExec(SinglePartition, scan(InternalRow(1L)), pipelined = true)
          }
          assert(run(join(probe, scan(InternalRow(1L)), LeftSemi)) == Seq(Row(1L)))
          assert(run(join(probe, scan(), LeftAnti)) == Seq(Row(1L)))
          assert(run(join(probe, scan(), LeftOuter)) == Seq(Row(1L, null)))
        }
      }
    }

    test("SPARK-63062: drain chained shuffled hash join without evaluating throwing " +
        s"projection (codegen=$codegen)") {
      withPipelinedSession("chained-shj-projection", aqe = false, channelBatchSize = 2,
          channelQueueCapacity = 1) { _ =>
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
            SQLConf.CODEGEN_FALLBACK.key -> "false",
            SQLConf.ANSI_ENABLED.key -> "true") {
          val rows = (1L to 100L).map(i => InternalRow(i))
          for (kind <- Seq(Inner, LeftSemi)) {
            val lowerProbe = ShuffleExchangeExec(SinglePartition, scan(rows: _*), pipelined = true)
            val lowerBuild = ShuffleExchangeExec(
              SinglePartition, scan(rows.take(4): _*), pipelined = true)
            val lower = join(lowerProbe, lowerBuild, Inner)
            val bad = Alias(IntegralDivide(Literal(1L), Literal(0L)), "bad")()
            val projected = ProjectExec(Seq(lower.output.head, bad), lower)
            assert(run(join(projected, scan(), kind)).isEmpty)
            assert(lowerProbe.longMetric("recordsRead").value == rows.size)
            assert(lowerBuild.longMetric("recordsRead").value == 4)
          }

          // Non-empty upper build must still evaluate the projection between the joins.
          val lowerProbe = ShuffleExchangeExec(SinglePartition, scan(rows: _*), pipelined = true)
          val lowerBuild = ShuffleExchangeExec(
            SinglePartition, scan(rows.take(4): _*), pipelined = true)
          val lower = join(lowerProbe, lowerBuild, Inner)
          val bad = Alias(IntegralDivide(Literal(1L), Literal(0L)), "bad")()
          val projected = ProjectExec(Seq(lower.output.head, bad), lower)
          val err = intercept[Exception] {
            run(join(projected, scan(InternalRow(1L)), Inner))
          }
          assert(Iterator.iterate[Throwable](err)(_.getCause).takeWhile(_ != null)
            .exists(_.isInstanceOf[ArithmeticException]))

          // Preserved outer join with empty upper build must evaluate the intervening projection.
          val outerProbe = ShuffleExchangeExec(SinglePartition, scan(rows: _*), pipelined = true)
          val outerLowerBuild = ShuffleExchangeExec(
            SinglePartition, scan(rows.take(2): _*), pipelined = true)
          val outerLower = join(outerProbe, outerLowerBuild, Inner)
          val plusTen = Alias(Add(outerLower.output.head, Literal(10L)), "v")()
          val outerProjected = ProjectExec(Seq(plusTen), outerLower)
          assert(run(join(outerProjected, scan(), LeftOuter)) ==
            Seq(Row(11L, null), Row(12L, null)))

          // Non-pipelined lower probe needs no draining at all when the upper build is empty.
          val scanProbe = scan(InternalRow(1L), InternalRow(2L))
          val scanLowerBuild = ShuffleExchangeExec(
            SinglePartition, scan(InternalRow(1L)), pipelined = true)
          val scanLower = join(scanProbe, scanLowerBuild, Inner)
          val scanBad = Alias(IntegralDivide(Literal(1L), Literal(0L)), "bad")()
          val scanProjected = ProjectExec(Seq(scanLower.output.head, scanBad), scanLower)
          assert(run(join(scanProjected, scan(), Inner)).isEmpty)
          assert(scanLowerBuild.longMetric("recordsRead").value == 1)
          assert(scanProbe.longMetric("numOutputRows").value == 0)
        }
      }
    }
  }
}
