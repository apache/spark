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

package org.apache.spark.sql.execution.exchange

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.DirectShufflePartitionID
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.physical.{SinglePartition, _}
import org.apache.spark.sql.catalyst.statsEstimation.StatsTestPlan
import org.apache.spark.sql.connector.catalog.functions._
import org.apache.spark.sql.execution.{
  DummySparkPlan, ProjectExec, SortExec, UnaryExecNode, UnionExec}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.BroadcastQueryStageExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.joins.{
  BroadcastHashJoinExec, ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.execution.python.FlatMapCoGroupsInPandasExec
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, IntegerType, LongType, StructField, StructType}

class EnsureRequirementsSuite extends SharedSparkSession {
  private val exprA = Literal(1)
  private val exprB = Literal(2)
  private val exprC = Literal(3)
  private val exprD = Literal(4)

  private val EnsureRequirements = new EnsureRequirements()

  test("reorder should handle PartitioningCollection") {
    val plan1 = DummySparkPlan(
      outputPartitioning = PartitioningCollection(Seq(
        HashPartitioning(exprA :: exprB :: Nil, 5),
        HashPartitioning(exprA :: Nil, 5))))
    val plan2 = DummySparkPlan()

    // Test PartitioningCollection on the left side of join.
    val smjExec1 = SortMergeJoinExec(
      exprB :: exprA :: Nil, exprA :: exprB :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec1) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB))
        assert(rightKeys === Seq(exprB, exprA))
      case other => fail(other.toString)
    }

    // Test PartitioningCollection on the right side of join.
    val smjExec2 = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprB :: exprA :: Nil, Inner, None, plan2, plan1)
    EnsureRequirements.apply(smjExec2) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _), _) =>
        assert(leftKeys === Seq(exprB, exprA))
        assert(rightKeys === Seq(exprA, exprB))
      case other => fail(other.toString)
    }

    // Both sides are PartitioningCollection, but left side cannot be reordered to match
    // and it should fall back to the right side.
    val smjExec3 = SortMergeJoinExec(
      exprD :: exprC :: Nil, exprB :: exprA :: Nil, Inner, None, plan1, plan1)
    EnsureRequirements.apply(smjExec3) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _), _) =>
        assert(leftKeys === Seq(exprC, exprD))
        assert(rightKeys === Seq(exprA, exprB))
      case other => fail(other.toString)
    }
  }

  test("reorder should handle KeyGroupedPartitioning") {
    // partitioning on the left
    val plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(Seq(
        years(exprA), bucket(4, exprB), days(exprC)), 4)
    )
    val plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(Seq(
        years(exprB), bucket(4, exprA), days(exprD)), 4)
    )
    val smjExec = SortMergeJoinExec(
      exprB :: exprC :: exprA :: Nil, exprA :: exprD :: exprB :: Nil,
      Inner, None, plan1, plan2
    )
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: KeyGroupedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: KeyGroupedPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB, exprC))
        assert(rightKeys === Seq(exprB, exprA, exprD))
      case other => fail(other.toString)
    }

    // partitioning on the right
    val plan3 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(Seq(
        bucket(4, exprD), days(exprA), years(exprC)), 4)
    )
    val smjExec2 = SortMergeJoinExec(
      exprB :: exprD :: exprC :: Nil, exprA :: exprC :: exprD :: Nil,
      Inner, None, plan1, plan3
    )
    EnsureRequirements.apply(smjExec2) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _), _) =>
        assert(leftKeys === Seq(exprC, exprB, exprD))
        assert(rightKeys === Seq(exprD, exprA, exprC))
      case other => fail(other.toString)
    }
  }

  test("reorder should fallback to the other side partitioning") {
    val plan1 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprB :: exprC :: Nil, 5))
    val plan2 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprB :: exprC :: Nil, 5))

    // Test fallback to the right side, which has HashPartitioning.
    val smjExec1 = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprC :: exprB :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec1) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprB, exprA))
        assert(rightKeys === Seq(exprB, exprC))
      case other => fail(other.toString)
    }

    // Test fallback to the right side, which has PartitioningCollection.
    val plan3 = DummySparkPlan(
      outputPartitioning = PartitioningCollection(Seq(HashPartitioning(exprB :: exprC :: Nil, 5))))
    val smjExec2 = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprC :: exprB :: Nil, Inner, None, plan1, plan3)
    EnsureRequirements.apply(smjExec2) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _), _) =>
        assert(leftKeys === Seq(exprB, exprA))
        assert(rightKeys === Seq(exprB, exprC))
      case other => fail(other.toString)
    }

    // The right side has HashPartitioning, so it is matched first, but no reordering match is
    // found, and it should fall back to the left side, which has a PartitioningCollection.
    val smjExec3 = SortMergeJoinExec(
      exprC :: exprB :: Nil, exprA :: exprB :: Nil, Inner, None, plan3, plan1)
    EnsureRequirements.apply(smjExec3) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _), _) =>
        assert(leftKeys === Seq(exprB, exprC))
        assert(rightKeys === Seq(exprB, exprA))
      case other => fail(other.toString)
    }
  }

  test("SPARK-35675: EnsureRequirements remove shuffle should respect PartitioningCollection") {
    import testImplicits._
    withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df1 = Seq((1, 2)).toDF("c1", "c2")
      val df2 = Seq((1, 3)).toDF("c3", "c4")
      val res = df1.join(df2, $"c1" === $"c3").repartition($"c1")
      assert(res.queryExecution.executedPlan.collect {
        case s: ShuffleExchangeLike => s
      }.size == 2)
    }
  }

  private def applyEnsureRequirementsWithSubsetKeys(plan: SparkPlan): SparkPlan = {
    var res: SparkPlan = null
    withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      res = EnsureRequirements.apply(plan)
    }
    res
  }

  test("Successful compatibility check with HashShuffleSpec") {
    val plan1 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: Nil, 5))
    val plan2 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprB :: Nil, 5))

    var smjExec = SortMergeJoinExec(
      exprA :: Nil, exprB :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprA))
        assert(rightKeys === Seq(exprB))
      case other => fail(other.toString)
    }

    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprB :: exprC :: Nil, Inner, None, plan1, plan2)
    // By default we can't eliminate shuffles if the partitions keys are subset of join keys.
    assert(EnsureRequirements.apply(smjExec)
      .collect { case s: ShuffleExchangeLike => s }.length == 2)
    // with the config set, it should also work if both partition keys are subset of their
    // corresponding cluster keys
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB))
        assert(rightKeys === Seq(exprB, exprC))
      case other => fail(other.toString)
    }

    smjExec = SortMergeJoinExec(
      exprB :: exprA :: Nil, exprC :: exprB :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprB, exprA))
        assert(rightKeys === Seq(exprC, exprB))
      case other => fail(other.toString)
    }
  }

  test("Successful compatibility check with HashShuffleSpec and duplicate keys") {
    var plan1 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprB :: Nil, 5))
    var plan2 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprC :: Nil, 5))
    var smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB, exprB))
        assert(rightKeys === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }

    plan1 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprB :: exprA :: Nil, 5))
    plan2 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprC :: exprA :: Nil, 5))
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB, exprB))
        assert(rightKeys === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }

    plan1 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprB :: exprA :: Nil, 5))
    plan2 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprC :: exprA :: Nil, 5))
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprD :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB, exprB))
        assert(rightKeys === Seq(exprA, exprC, exprD))
      case other => fail(other.toString)
    }

    plan1 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprB :: Nil, 5))
    plan2 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprC :: Nil, 5))
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB, exprB))
        assert(rightKeys === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }
  }

  test("incompatible & repartitioning with HashShuffleSpec") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> 5.toString) {
      var plan1 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprA :: Nil, 10))
      var plan2 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprD :: Nil, 5))
      var smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _), _), _) =>
          assert(leftKeys === Seq(exprA, exprB))
          assert(rightKeys === Seq(exprC, exprD))
          assert(p.expressions == Seq(exprC))
        case other => fail(other.toString)
      }

      // RHS has more partitions so should be chosen
      plan1 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprA :: Nil, 5))
      plan2 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprD :: Nil, 10))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
          assert(leftKeys === Seq(exprA, exprB))
          assert(rightKeys === Seq(exprC, exprD))
          assert(p.expressions == Seq(exprB))
        case other => fail(other.toString)
      }

      // If both sides have the same # of partitions, should pick the first one from left
      plan1 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprA :: Nil, 5))
      plan2 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprD :: Nil, 5))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _), _), _) =>
          assert(leftKeys === Seq(exprA, exprB))
          assert(rightKeys === Seq(exprC, exprD))
          assert(p.expressions == Seq(exprC))
        case other => fail(other.toString)
      }
    }
  }

  test("Incompatible & repartitioning with HashShuffleSpec and duplicate keys") {
    var plan1 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprB :: exprA :: Nil, 10))
    var plan2 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprC :: exprB :: Nil, 5))
    var smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB, exprB))
        assert(rightKeys === Seq(exprA, exprC, exprC))
        assert(p.expressions == Seq(exprA, exprC, exprA))
      case other => fail(other.toString)
    }

    plan1 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprB :: exprA :: Nil, 10))
    plan2 = DummySparkPlan(
      outputPartitioning = HashPartitioning(exprA :: exprC :: exprB :: Nil, 5))
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprD :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB, exprB))
        assert(rightKeys === Seq(exprA, exprC, exprD))
        assert(p.expressions == Seq(exprA, exprC, exprA))
      case other => fail(other.toString)
    }
  }

  test("Successful compatibility check with other specs") {
    var plan1 = DummySparkPlan(outputPartitioning = SinglePartition)
    var plan2 = DummySparkPlan(outputPartitioning = SinglePartition)
    var smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, SinglePartition, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, SinglePartition, _, _), _), _) =>
      case other => fail(other.toString)
    }

    plan1 = DummySparkPlan(outputPartitioning = SinglePartition)
    plan2 = DummySparkPlan(outputPartitioning = HashPartitioning(exprC :: exprD :: Nil, 1))
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, SinglePartition, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
      case other => fail(other.toString)
    }

    plan1 = DummySparkPlan(outputPartitioning = PartitioningCollection(Seq(
        HashPartitioning(Seq(exprA), 10), HashPartitioning(Seq(exprA, exprB), 10))))
    plan2 = DummySparkPlan(outputPartitioning = HashPartitioning(Seq(exprC, exprD), 10))
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _), _) =>
      case other => fail(other.toString)
    }
  }

  test("Incompatible & repartitioning with other specs") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> 5.toString) {

      // SinglePartition <-> RangePartitioning(10)
      // Only RHS should be shuffled and be converted to SinglePartition <-> SinglePartition
      var plan1 = DummySparkPlan(outputPartitioning = SinglePartition)
      var plan2 = DummySparkPlan(outputPartitioning = RangePartitioning(
        Seq(SortOrder.apply(exprC, Ascending, sameOrderExpressions = Seq.empty)), 10))
      var smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(left.numPartitions == 5)
          assert(right.numPartitions == 5)
        case other => fail(other.toString)
      }

      // HashPartitioning(10) <-> RangePartitioning(5)
      // Only RHS should be shuffled and be converted to
      //   HashPartitioning(10) <-> HashPartitioning(10)
      plan1 = DummySparkPlan(outputPartitioning = HashPartitioning(Seq(exprA, exprB), 10))
      plan2 = DummySparkPlan(outputPartitioning = RangePartitioning(
        Seq(SortOrder.apply(exprC, Ascending, sameOrderExpressions = Seq.empty)), 5))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: HashPartitioning, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(left.numPartitions == 10)
          assert(right.numPartitions == 10)
          assert(right.expressions == Seq(exprC, exprD))
        case other => fail(other.toString)
      }

      // HashPartitioning(1) <-> RangePartitioning(10)
      // If the conf is not set, both sides should be shuffled and be converted to
      // HashPartitioning(5) <-> HashPartitioning(5)
      // If the conf is set, only RHS should be shuffled and be converted to
      // HashPartitioning(1) <-> HashPartitioning(1)
      plan1 = DummySparkPlan(outputPartitioning = HashPartitioning(Seq(exprA), 1))
      plan2 = DummySparkPlan(outputPartitioning = RangePartitioning(
        Seq(SortOrder.apply(exprC, Ascending, sameOrderExpressions = Seq.empty)), 10))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(left.numPartitions == 5)
          assert(left.expressions == Seq(exprA, exprB))
          assert(right.numPartitions == 5)
          assert(right.expressions == Seq(exprC, exprD))
        case other => fail(other.toString)
      }
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: HashPartitioning, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(left.numPartitions == 1)
          assert(right.numPartitions == 1)
          assert(right.expressions == Seq(exprC))
        case other => fail(other.toString)
      }

      // RangePartitioning(1) <-> RangePartitioning(1)
      // Both sides should be shuffled and be converted to
      //   HashPartitioning(5) <-> HashPartitioning(5)
      plan1 = DummySparkPlan(outputPartitioning = RangePartitioning(
        Seq(SortOrder.apply(exprA, Ascending, sameOrderExpressions = Seq.empty)), 1))
      plan2 = DummySparkPlan(outputPartitioning = RangePartitioning(
        Seq(SortOrder.apply(exprD, Ascending, sameOrderExpressions = Seq.empty)), 1))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(left.numPartitions == conf.numShufflePartitions)
          assert(left.expressions == Seq(exprA, exprB))
          assert(right.numPartitions == conf.numShufflePartitions)
          assert(right.expressions == Seq(exprC, exprD))
        case other => fail(other.toString)
      }

      plan1 = DummySparkPlan(outputPartitioning = PartitioningCollection(Seq(
        HashPartitioning(Seq(exprA), 10), HashPartitioning(Seq(exprB), 10))))
      plan2 = DummySparkPlan(outputPartitioning = PartitioningCollection(Seq(
        HashPartitioning(Seq(exprC), 10), HashPartitioning(Seq(exprD), 10))))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: exprC :: exprD :: Nil, exprA :: exprB :: exprC :: exprD :: Nil,
        Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: PartitioningCollection, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(left.numPartitions == 10)
          assert(right.numPartitions == 10)
          assert(right.expressions == Seq(exprA))
        case other => fail(other.toString)
      }

      plan1 = DummySparkPlan(outputPartitioning = PartitioningCollection(Seq(
        HashPartitioning(Seq(exprA), 10), HashPartitioning(Seq(exprB), 10))))
      plan2 = DummySparkPlan(outputPartitioning = PartitioningCollection(Seq(
        HashPartitioning(Seq(exprC), 20), HashPartitioning(Seq(exprD), 20))))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: exprC :: exprD :: Nil, exprA :: exprB :: exprC :: exprD :: Nil,
        Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: PartitioningCollection, _, _), _), _) =>
          assert(left.numPartitions == 20)
          assert(left.expressions == Seq(exprC))
          assert(right.numPartitions == 20)
        case other => fail(other.toString)
      }
    }
  }

  test("EnsureRequirements should respect spark.sql.shuffle.partitions") {
    val defaultNumPartitions = 10
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> defaultNumPartitions.toString) {

      // HashPartitioning(5) <-> HashPartitioning(5)
      // No shuffle should be inserted
      var plan1: SparkPlan = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprA :: exprB :: Nil, 5))
      var plan2: SparkPlan = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprC :: exprD :: Nil, 5))
      var smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: HashPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: HashPartitioning, _, _), _), _) =>
          assert(left.expressions === Seq(exprA, exprB))
          assert(right.expressions === Seq(exprC, exprD))
        case other => fail(other.toString)
      }

      // HashPartitioning(6) <-> HashPartitioning(5)
      // Should shuffle RHS and convert to HashPartitioning(6) <-> HashPartitioning(6)
      plan1 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprA :: exprB :: Nil, 6))
      plan2 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprC :: exprD :: Nil, 5))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: HashPartitioning, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(left.expressions === Seq(exprA, exprB))
          assert(right.expressions === Seq(exprC, exprD))
          assert(left.numPartitions == 6)
          assert(right.numPartitions == 6)
        case other => fail(other.toString)
      }

      // RangePartitioning(10) <-> HashPartitioning(5)
      // Should shuffle LHS and convert to HashPartitioning(5) <-> HashPartitioning(5)
      plan1 = DummySparkPlan(
        outputPartitioning = RangePartitioning(
          Seq(SortOrder.apply(exprA, Ascending, sameOrderExpressions = Seq.empty)), 10))
      plan2 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprC :: exprD :: Nil, 5))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: HashPartitioning, _, _), _), _) =>
          assert(left.expressions === Seq(exprA, exprB))
          assert(right.expressions === Seq(exprC, exprD))
          assert(left.numPartitions == 5)
          assert(right.numPartitions == 5)
        case other => fail(other.toString)
      }

      // SinglePartition <-> HashPartitioning(5)
      // Should shuffle LHS and convert to HashPartitioning(5) <-> HashPartitioning(5)
      plan1 = DummySparkPlan(outputPartitioning = SinglePartition)
      plan2 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprC :: exprD :: Nil, 5))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: HashPartitioning, _, _), _), _) =>
          assert(left.expressions === Seq(exprA, exprB))
          assert(right.expressions === Seq(exprC, exprD))
          assert(left.numPartitions == 5)
          assert(right.numPartitions == 5)
        case other => fail(other.toString)
      }

      // ShuffleExchange(7) <-> HashPartitioning(6)
      // Should shuffle LHS and convert to HashPartitioning(6) <-> HashPartitioning(6)
      plan1 = ShuffleExchangeExec(
        outputPartitioning = HashPartitioning(exprA :: exprB :: Nil, 7),
        child = DummySparkPlan())
      plan2 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprC :: exprD :: Nil, 6))
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: HashPartitioning, _, _), _), _) =>
          assert(left.expressions === Seq(exprA, exprB))
          assert(right.expressions === Seq(exprC, exprD))
          assert(left.numPartitions == 6)
          assert(right.numPartitions == 6)
        case other => fail(other.toString)
      }

      // ShuffleExchange(7) <-> ShuffleExchange(6)
      // Should consider `spark.sql.shuffle.partitions` and shuffle both sides, and
      // convert to HashPartitioning(10) <-> HashPartitioning(10)
      plan1 = ShuffleExchangeExec(
        outputPartitioning = HashPartitioning(exprA :: Nil, 7),
        child = DummySparkPlan())
      plan2 = ShuffleExchangeExec(
        outputPartitioning = HashPartitioning(exprC :: Nil, 6),
        child = DummySparkPlan())
      smjExec = SortMergeJoinExec(
        exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(left.expressions === Seq(exprA, exprB))
          assert(right.expressions === Seq(exprC, exprD))
          assert(left.numPartitions == conf.numShufflePartitions)
          assert(right.numPartitions == conf.numShufflePartitions)
        case other => fail(other.toString)
      }
    }
  }

  test("Respect spark.sql.shuffle.partitions with AQE") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> 8.toString,
      SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key -> 10.toString) {
      Seq(true, false).foreach { enable =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> s"$enable") {
          val plan1 = DummySparkPlan(
            outputPartitioning = HashPartitioning(exprA :: exprB :: Nil, 9))
          val plan2 = DummySparkPlan(
            outputPartitioning = UnknownPartitioning(8))
          val smjExec = SortMergeJoinExec(
            exprA :: exprB :: Nil, exprC :: exprD :: Nil, Inner, None, plan1, plan2)
          EnsureRequirements.apply(smjExec) match {
            case SortMergeJoinExec(leftKeys, rightKeys, _, _,
            SortExec(_, _, DummySparkPlan(_, _, left: HashPartitioning, _, _), _),
            SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
              assert(leftKeys === Seq(exprA, exprB))
              assert(rightKeys === Seq(exprC, exprD))
              assert(left.numPartitions == 9)
              assert(right.numPartitions == 9)
            case other => fail(other.toString)
          }
        }
      }
    }
  }

  test("SPARK-40703: shuffle for SinglePartitionShuffleSpec") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> 20.toString) {
      // We should re-shuffle the side with single partition when the other side is
      // `HashPartitioning` with shuffle node, and respect the minimum parallelism.
      var plan1: SparkPlan = ShuffleExchangeExec(
        outputPartitioning = HashPartitioning(exprA :: Nil, 10),
        DummySparkPlan())
      var plan2 = DummySparkPlan(outputPartitioning = SinglePartition)
      var smjExec = SortMergeJoinExec(exprA :: Nil, exprC :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(leftKeys === Seq(exprA))
          assert(rightKeys === Seq(exprC))
          assert(left.numPartitions == 20)
          assert(right.numPartitions == 20)
        case other => fail(other.toString)
      }

      // We should also re-shuffle the side with only a single partition even the other side does
      // not have `ShuffleExchange`, but just `HashPartitioning`. However in this case the minimum
      // shuffle parallelism will be ignored since we don't want to introduce extra shuffle.
      plan1 = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprA :: Nil, 10))
      plan2 = DummySparkPlan(outputPartitioning = SinglePartition)
      smjExec = SortMergeJoinExec(exprA :: Nil, exprC :: Nil, Inner, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, DummySparkPlan(_, _, _: HashPartitioning, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
          assert(leftKeys === Seq(exprA))
          assert(rightKeys === Seq(exprC))
          assert(right.numPartitions == 10)
        case other => fail(other.toString)
      }
    }
  }

  test("SPARK-41986: Introduce shuffle on SinglePartition") {
    val filesMaxPartitionBytes = conf.filesMaxPartitionBytes
    withSQLConf(SQLConf.MAX_SINGLE_PARTITION_BYTES.key -> filesMaxPartitionBytes.toString) {
      Seq(filesMaxPartitionBytes, filesMaxPartitionBytes + 1).foreach { size =>
        val logicalPlan = StatsTestPlan(Nil, 1L, AttributeMap.empty, Some(size))
        val left = DummySparkPlan(outputPartitioning = SinglePartition)
        left.setLogicalLink(logicalPlan)
        val right = DummySparkPlan(outputPartitioning = SinglePartition)
        right.setLogicalLink(logicalPlan)
        val smjExec = SortMergeJoinExec(exprA :: Nil, exprC :: Nil, Inner, None, left, right)

        if (size <= filesMaxPartitionBytes) {
          EnsureRequirements.apply(smjExec) match {
            case SortMergeJoinExec(leftKeys, rightKeys, _, _,
            SortExec(_, _, _: DummySparkPlan, _),
            SortExec(_, _, _: DummySparkPlan, _), _) =>
              assert(leftKeys === Seq(exprA))
              assert(rightKeys === Seq(exprC))
            case other => fail(other.toString)
          }
        } else {
          EnsureRequirements.apply(smjExec) match {
            case SortMergeJoinExec(leftKeys, rightKeys, _, _,
            SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
            SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
              assert(leftKeys === Seq(exprA))
              assert(rightKeys === Seq(exprC))
              assert(left.numPartitions == 5)
              assert(right.numPartitions == 5)
            case other => fail(other.toString)
          }
        }
      }
    }
  }

  test("Check with KeyGroupedPartitioning") {
    // simplest case: identity transforms
    var plan1 = new DummySparkPlanWithBatchScanChild(
      KeyGroupedPartitioning(exprA :: exprB :: Nil, 5))
    var plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(exprA :: exprC :: Nil, 5))
    var smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB))
        assert(right.expressions === Seq(exprA, exprC))
      case other => fail(other.toString)
    }

    // matching bucket transforms from both sides
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: bucket(16, exprB) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: bucket(16, exprC) :: Nil, 4)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprA), bucket(16, exprB)))
        assert(right.expressions === Seq(bucket(4, exprA), bucket(16, exprC)))
      case other => fail(other.toString)
    }

    // partition collections
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: bucket(16, exprB) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection(Seq(
        KeyGroupedPartitioning(bucket(4, exprA) :: bucket(16, exprC) :: Nil, 4),
        KeyGroupedPartitioning(bucket(4, exprA) :: bucket(16, exprC) :: Nil, 4))
      )
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprA), bucket(16, exprB)))
      case other => fail(other.toString)
    }
    smjExec = SortMergeJoinExec(
      exprA :: exprC :: Nil, exprA :: exprB :: Nil, Inner, None, plan2, plan1)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
        assert(right.expressions === Seq(bucket(4, exprA), bucket(16, exprB)))
      case other => fail(other.toString)
    }

    // bucket + years transforms from both sides
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(bucket(4, exprA) :: years(exprB) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(bucket(4, exprA) :: years(exprC) :: Nil, 4)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprA), years(exprB)))
        assert(right.expressions === Seq(bucket(4, exprA), years(exprC)))
      case other => fail(other.toString)
    }

    // by default spark.sql.requireAllClusterKeysForCoPartition is true, so when there isn't
    // exact match on all partition keys, Spark will fallback to shuffle.
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: bucket(4, exprB) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: bucket(4, exprC) :: Nil, 4)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprB))
        assert(right.expressions === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }
  }

  test(s"KeyGroupedPartitioning with ${REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key} = false") {
    var plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprB) :: years(exprC) :: Nil, 4)
    )
    var plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprC) :: years(exprB) :: Nil, 4)
    )

    // simple case
    var smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprC :: Nil, exprA :: exprC :: exprB :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprB), years(exprC)))
        assert(right.expressions === Seq(bucket(4, exprC), years(exprB)))
      case other => fail(other.toString)
    }

    // should also work with distributions with duplicated keys
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: years(exprB) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: years(exprC) :: Nil, 4)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprA), years(exprB)))
        assert(right.expressions === Seq(bucket(4, exprA), years(exprC)))
      case other => fail(other.toString)
    }

    // both partitioning and distribution have duplicated keys
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        years(exprA) :: bucket(4, exprB) :: days(exprA) :: Nil, 5))
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        years(exprA) :: bucket(4, exprC) :: days(exprA) :: Nil, 5))
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(years(exprA), bucket(4, exprB), days(exprA)))
        assert(right.expressions === Seq(years(exprA), bucket(4, exprC), days(exprA)))
      case other => fail(other.toString)
    }

    // invalid case: partitioning key positions don't match
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: bucket(4, exprB) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprB) :: bucket(4, exprC) :: Nil, 4)
    )

    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprC :: Nil, exprA :: exprB :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprC))
        assert(right.expressions === Seq(exprA, exprB, exprC))
      case other => fail(other.toString)
    }

    // invalid case: different number of buckets (we don't support coalescing/repartitioning yet)
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: bucket(4, exprB) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        bucket(4, exprA) :: bucket(8, exprC) :: Nil, 4)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprB))
        assert(right.expressions === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }

    // invalid case: partition key positions match but with different transforms
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(years(exprA) :: bucket(4, exprB) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(days(exprA) :: bucket(4, exprC) :: Nil, 4)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprB))
        assert(right.expressions === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }


    // invalid case: multiple references in transform
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        years(exprA) :: buckets(4, Seq(exprB, exprC)) :: Nil, 4)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(
        years(exprA) :: buckets(4, Seq(exprB, exprC)) :: Nil, 4)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprB))
        assert(right.expressions === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }
  }

  test("SPARK-41413: check compatibility when partition values mismatch") {
    withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true") {
      val leftPartValues = Seq(Array[Any](1, 1), Array[Any](2, 2)).map(new GenericInternalRow(_))
      val rightPartValues = Seq(Array[Any](1, 1), Array[Any](2, 2), Array[Any](3, 3))
          .map(new GenericInternalRow(_))

      var plan1 = new DummySparkPlanWithBatchScanChild(
        outputPartitioning = KeyGroupedPartitioning(bucket(4, exprB) :: bucket(8, exprC) :: Nil,
          leftPartValues.length, leftPartValues)
      )
      var plan2 = new DummySparkPlanWithBatchScanChild(
        outputPartitioning = KeyGroupedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil,
          rightPartValues.length, rightPartValues)
      )

      // simple case
      var smjExec = SortMergeJoinExec(
        exprA :: exprB :: exprC :: Nil, exprA :: exprC :: exprB :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
          assert(left.expressions === Seq(bucket(4, exprB), bucket(8, exprC)))
          assert(right.expressions === Seq(bucket(4, exprC), bucket(8, exprB)))
        case other => fail(other.toString)
      }

      // With partition collections
      plan1 = new DummySparkPlanWithBatchScanChild(outputPartitioning =
        PartitioningCollection(
          Seq(KeyGroupedPartitioning(bucket(4, exprB) :: bucket(8, exprC) :: Nil,
            leftPartValues.length, leftPartValues),
            KeyGroupedPartitioning(bucket(4, exprB) :: bucket(8, exprC) :: Nil,
              leftPartValues.length, leftPartValues))
        )
      )

      smjExec = SortMergeJoinExec(
        exprA :: exprB :: exprC :: Nil, exprA :: exprC :: exprB :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: PartitioningCollection, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: KeyGroupedPartitioning, _, _), _), _) =>
          assert(left.partitionings.length == 2)
          assert(left.partitionings.head.isInstanceOf[KeyGroupedPartitioning])
          assert(left.partitionings.head.asInstanceOf[KeyGroupedPartitioning].expressions ==
            Seq(bucket(4, exprB), bucket(8, exprC)))
          assert(right.expressions === Seq(bucket(4, exprC), bucket(8, exprB)))
        case other => fail(other.toString)
      }

      // Nested partition collections
      plan2 = new DummySparkPlanWithBatchScanChild(outputPartitioning =
        PartitioningCollection(
          Seq(
            PartitioningCollection(
              Seq(
                KeyGroupedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil,
                  rightPartValues.length, rightPartValues),
                KeyGroupedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil,
                  rightPartValues.length, rightPartValues))),
              PartitioningCollection(
                Seq(
                  KeyGroupedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil,
                    rightPartValues.length, rightPartValues),
                  KeyGroupedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil,
                    rightPartValues.length, rightPartValues)))
          )
        )
      )

      smjExec = SortMergeJoinExec(
        exprA :: exprB :: exprC :: Nil, exprA :: exprC :: exprB :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: PartitioningCollection, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: PartitioningCollection, _, _), _), _) =>
          assert(left.partitionings.length == 2)
          assert(left.partitionings.head.isInstanceOf[KeyGroupedPartitioning])
          assert(left.partitionings.head.asInstanceOf[KeyGroupedPartitioning].expressions ==
              Seq(bucket(4, exprB), bucket(8, exprC)))
          assert(right.partitionings.length == 2)
          assert(right.partitionings.head.isInstanceOf[PartitioningCollection])
        case other => fail(other.toString)
      }
    }
  }

  test("SPARK-41471: shuffle right side when" +
    " spark.sql.sources.v2.bucketing.shuffle.enabled is true") {
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {

      val a1 = AttributeReference("a1", IntegerType)()

      val partitionValue = Seq(50, 51, 52).map(v => InternalRow.fromSeq(Seq(v)))
      val plan1 = new DummySparkPlanWithBatchScanChild(outputPartitioning = KeyGroupedPartitioning(
          identity(a1) :: Nil, 4, partitionValue))
      val plan2 = DummySparkPlan(outputPartitioning = SinglePartition)

      val smjExec = ShuffledHashJoinExec(
        a1 :: Nil, a1 :: Nil, Inner, BuildRight, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case ShuffledHashJoinExec(_, _, _, _, _,
        DummySparkPlan(_, _, left: KeyGroupedPartitioning, _, _),
        ShuffleExchangeExec(KeyGroupedPartitioning(attrs, 4, pv, _, _, _),
        DummySparkPlan(_, _, SinglePartition, _, _), _, _), _) =>
          assert(left.expressions == a1 :: Nil)
          assert(attrs == a1 :: Nil)
          assert(partitionValue == pv)
        case other => fail(other.toString)
      }
    }
  }

  test("SPARK-42168: FlatMapCoGroupInPandas and Window function with differing key order") {
    val lKey = AttributeReference("key", IntegerType)()
    val lKey2 = AttributeReference("key2", IntegerType)()

    val rKey = AttributeReference("key", IntegerType)()
    val rKey2 = AttributeReference("key2", IntegerType)()
    val rValue = AttributeReference("value", IntegerType)()

    val left = DummySparkPlan()
    val right = WindowExec(
      Alias(
        WindowExpression(
          Sum(rValue).toAggregateExpression(),
          WindowSpecDefinition(
            Seq(rKey2, rKey),
            Nil,
            SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
          )
        ), "sum")() :: Nil,
      Seq(rKey2, rKey),
      Nil,
      DummySparkPlan()
    )

    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)

    val flapMapCoGroup = FlatMapCoGroupsInPandasExec(
      Seq(lKey, lKey2),
      Seq(rKey, rKey2),
      pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil,
      left,
      right
    )

    val result = EnsureRequirements.apply(flapMapCoGroup)
    result match {
      case FlatMapCoGroupsInPandasExec(leftKeys, rightKeys, _, _,
        SortExec(leftOrder, false, _, _), SortExec(rightOrder, false, _, _)) =>
        assert(leftKeys === Seq(lKey, lKey2))
        assert(rightKeys === Seq(rKey, rKey2))
        assert(leftKeys.map(k => SortOrder(k, Ascending)) === leftOrder)
        assert(rightKeys.map(k => SortOrder(k, Ascending)) === rightOrder)
      case other => fail(other.toString)
    }
  }

  test("SPARK-59080: the re-shuffled side lands on the member the keyed side was matched on") {
    val id = AttributeReference("id", IntegerType)()
    val t1 = AttributeReference("t1", IntegerType)()
    val t2 = AttributeReference("t2", IntegerType)()
    // Same arity and the same keys, different expressions: what an alias cross-product produces
    // when one column is selected twice. Clustering on (id, t1), the first member covers `id` only
    // and keeps two partitions, the second covers both positions and keeps three. The coarse
    // member comes first so that reading the collection's head would pick the wrong one.
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1))
    val keyed = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection(Seq(
        KeyGroupedPartitioning(Seq(id, t2), keys.size, keys),
        KeyGroupedPartitioning(Seq(id, t1), keys.size, keys))))
    val unpartitioned = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_JOIN_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val smj = SortMergeJoinExec(Seq(id, t1), Seq(id, t1), Inner, None, keyed, unpartitioned)
      val planned = EnsureRequirements.apply(smj).asInstanceOf[SortMergeJoinExec]

      // The keyed side is grouped on both join keys, which is the finest member. On this branch
      // the resolved member is recorded on the scan rather than on a grouping node.
      assert(planned.left.collect { case b: BatchScanExec => b.spjParams.joinKeyPositions } ===
        Seq(Some(Seq(0, 1))),
        "the keyed side must be grouped on the member covering both join keys")
      // And the shuffled side lands on that same member. Reading the collection instead would take
      // whichever member came first and could put the two sides on different key sets.
      val shuffles = planned.right.collect { case s: ShuffleExchangeExec => s }
      assert(shuffles.map(_.outputPartitioning.numPartitions) === Seq(3),
        "the re-shuffled side must land on the same member, not on whichever came first")
    }
  }

  test("SPARK-59080: pushed-down positions index into the child's own partition expressions") {
    val nL = AttributeReference("nL", IntegerType)()
    val iL = AttributeReference("iL", IntegerType)()
    val iR = AttributeReference("iR", IntegerType)()
    val nR = AttributeReference("nR", IntegerType)()
    // Both sides declare the same two key columns, in the opposite order, so the cogroup key sits
    // at position 1 on the left and at position 0 on the right. Both project onto {1, 2}, so the
    // sides are co-partitioned and neither is re-shuffled.
    val leftKeys = Seq(InternalRow(1, 1), InternalRow(2, 1), InternalRow(3, 2))
    val rightKeys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 3))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(Seq(nL, iL), leftKeys.size, leftKeys))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyGroupedPartitioning(Seq(iR, nR), rightKeys.size, rightKeys))

    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    // A cogroup requires `ClusteredDistribution` on both children but is not a `ShuffledJoin`, so
    // `checkKeyGroupCompatible` declines and both children go through the per-child branch that
    // pushes the positions down. Unlike the Scala `CoGroupExec`, whose key comes from an
    // `AppendColumns` no `KeyGroupedPartitioning` satisfies, the Pandas one groups on real columns,
    // so both sides stay keyed.
    val cogroup = FlatMapCoGroupsInPandasExec(
      Seq(iL), Seq(iR), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_JOIN_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val result = EnsureRequirements.apply(cogroup)

      assert(result.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "the sides are co-partitioned on the cogroup key")
      assert(result.collect { case b: BatchScanExec => b.spjParams.joinKeyPositions } ===
        Seq(Some(Seq(1)), Some(Seq(0))),
        "the positions pushed into a child must index into that child's own expressions")
    }
  }

  test("SPARK-63200: an empty layout pairs as it stands but is not shuffled onto") {
    // A layout with no partition cannot receive another child's rows, but two sides that pair
    // with it as they stand shuffle nothing.
    val idL = AttributeReference("idL", LongType)()
    val idR = AttributeReference("idR", LongType)()
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))), Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF, true)
    val left = new DummySparkPlanWithBatchScanChild(
      KeyGroupedPartitioning(Seq(idL), 0))
    val right = new DummySparkPlanWithBatchScanChild(
      KeyGroupedPartitioning(Seq(idR), 0))
    val cogroup = FlatMapCoGroupsInPandasExec(Seq(idL), Seq(idR), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      assert(EnsureRequirements.apply(cogroup).collect {
        case s: ShuffleExchangeExec => s
      }.isEmpty, "the two sides are read as they stand")
      val plain = cogroup.copy(right = DummySparkPlan(outputPartitioning = UnknownPartitioning(0)))
      val partitionings = EnsureRequirements.apply(plain).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }
      assert(partitionings.size == 2 && partitionings.forall(_.isInstanceOf[HashPartitioning]),
        s"a plain side is not shuffled onto it, got $partitionings")
    }
  }

  def bucket(numBuckets: Int, expr: Expression): TransformExpression = {
    TransformExpression(BucketFunction, Seq(expr), Some(numBuckets))
  }

  def buckets(numBuckets: Int, expr: Seq[Expression]): TransformExpression = {
    TransformExpression(BucketFunction, expr, Some(numBuckets))
  }

  test("ShufflePartitionIdPassThrough - avoid unnecessary shuffle when children are compatible") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      val passThrough_a_5 = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprA), 5)

      val leftPlan = DummySparkPlan(outputPartitioning = passThrough_a_5)
      val rightPlan = DummySparkPlan(outputPartitioning = passThrough_a_5)
      val join = SortMergeJoinExec(exprA :: Nil, exprA :: Nil, Inner, None, leftPlan, rightPlan)

      EnsureRequirements.apply(join) match {
        case SortMergeJoinExec(
            leftKeys,
            rightKeys,
            _,
            _,
            SortExec(_, _, DummySparkPlan(_, _, _: ShufflePartitionIdPassThrough, _, _), _),
            SortExec(_, _, DummySparkPlan(_, _, _: ShufflePartitionIdPassThrough, _, _), _),
            _
            ) =>
          assert(leftKeys === Seq(exprA))
          assert(rightKeys === Seq(exprA))
        case other => fail(s"We don't expect shuffle on either side, but got: $other")
      }
    }
  }

  test("ShufflePartitionIdPassThrough incompatibility - different partitions") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      // Different number of partitions - should add shuffles
      val leftPlan = DummySparkPlan(
        outputPartitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprA), 5))
      val rightPlan = DummySparkPlan(
        outputPartitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprB), 8))
      val join = SortMergeJoinExec(exprA :: Nil, exprB :: Nil, Inner, None, leftPlan, rightPlan)

      EnsureRequirements.apply(join) match {
        case SortMergeJoinExec(_, _, _, _,
          SortExec(_, _, ShuffleExchangeExec(p1: HashPartitioning, _, _, _), _),
          SortExec(_, _, ShuffleExchangeExec(p2: HashPartitioning, _, _, _), _), _) =>
          // Both sides should be shuffled to default partitions
          assert(p1.numPartitions == 10)
          assert(p2.numPartitions == 10)
          assert(p1.expressions == Seq(exprA))
          assert(p2.expressions == Seq(exprB))
        case other => fail(s"Expected shuffles on both sides, but got: $other")
      }
    }
  }

  test("ShufflePartitionIdPassThrough incompatibility - key position mismatch") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      // Key position mismatch - should add shuffles
      val leftPlan = DummySparkPlan(
        outputPartitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprA), 5))
      val rightPlan = DummySparkPlan(
        outputPartitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprC), 5))
      // Join on different keys than partitioning keys
      val join = SortMergeJoinExec(exprA :: exprB :: Nil, exprD :: exprC :: Nil, Inner, None,
        leftPlan, rightPlan)

      EnsureRequirements.apply(join) match {
        case SortMergeJoinExec(_, _, _, _,
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _),
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _), _) =>
          // Both sides shuffled due to key mismatch
        case other => fail(s"Expected shuffles on both sides, but got: $other")
      }
    }
  }

  test("ShufflePartitionIdPassThrough vs HashPartitioning - always shuffles") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      // ShufflePartitionIdPassThrough vs HashPartitioning - always adds shuffles
      val leftPlan = DummySparkPlan(
        outputPartitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprA), 5))
      val rightPlan = DummySparkPlan(
        outputPartitioning = HashPartitioning(exprB :: Nil, 5))
      val join = SortMergeJoinExec(exprA :: Nil, exprB :: Nil, Inner, None, leftPlan, rightPlan)

      EnsureRequirements.apply(join) match {
        case SortMergeJoinExec(_, _, _, _,
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _),
          SortExec(_, _, _: DummySparkPlan, _), _) =>
          // Left side shuffled, right side kept as-is
        case other => fail(s"Expected shuffle on the left side, but got: $other")
      }
    }
  }

  test("ShufflePartitionIdPassThrough vs SinglePartition - shuffles added") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "5") {
      // Even when compatible (numPartitions=1), shuffles added due to canCreatePartitioning=false
      val leftPlan = DummySparkPlan(
        outputPartitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprA), 1))
      val rightPlan = DummySparkPlan(outputPartitioning = SinglePartition)
      val join = SortMergeJoinExec(exprA :: Nil, exprB :: Nil, Inner, None, leftPlan, rightPlan)

      EnsureRequirements.apply(join) match {
        case SortMergeJoinExec(_, _, _, _,
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _),
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _), _), _) =>
          // Both sides shuffled due to canCreatePartitioning = false
        case other => fail(s"Expected shuffles on both sides, but got: $other")
      }
    }
  }


  test("ShufflePartitionIdPassThrough - compatible with multiple clustering keys") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      val passThrough_a_5 = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprA), 5)
      val passThrough_b_5 = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprB), 5)

      // Both partitioned by exprA, joined on (exprA, exprB)
      // Should be compatible because exprA positions overlap
      val leftPlanA = DummySparkPlan(outputPartitioning = passThrough_a_5)
      val rightPlanA = DummySparkPlan(outputPartitioning = passThrough_a_5)
      val joinA = SortMergeJoinExec(exprA :: exprB :: Nil, exprA :: exprB :: Nil, Inner, None,
        leftPlanA, rightPlanA)

      EnsureRequirements.apply(joinA) match {
        case SortMergeJoinExec(
            leftKeys,
            rightKeys,
            _,
            _,
            SortExec(_, _, DummySparkPlan(_, _, _: ShufflePartitionIdPassThrough, _, _), _),
            SortExec(_, _, DummySparkPlan(_, _, _: ShufflePartitionIdPassThrough, _, _), _),
            _
            ) =>
          assert(leftKeys === Seq(exprA, exprB))
          assert(rightKeys === Seq(exprA, exprB))
        case other => fail(s"We don't expect shuffle on either side with multiple " +
          s"clustering keys, but got: $other")
      }

      // Both sides partitioned by exprB and join on (exprA, exprB)
      // Should be compatible because partition key exprB matches at position 1 in join keys
      val leftPlanB = DummySparkPlan(outputPartitioning = passThrough_b_5)
      val rightPlanB = DummySparkPlan(outputPartitioning = passThrough_b_5)
      val joinB = SortMergeJoinExec(exprA :: exprB :: Nil, exprA :: exprB :: Nil, Inner, None,
        leftPlanB, rightPlanB)

      EnsureRequirements.apply(joinB) match {
        case SortMergeJoinExec(
            leftKeys,
            rightKeys,
            _,
            _,
            SortExec(_, _, DummySparkPlan(_, _, _: ShufflePartitionIdPassThrough, _, _), _),
            SortExec(_, _, DummySparkPlan(_, _, _: ShufflePartitionIdPassThrough, _, _), _),
            _
            ) =>
          // No shuffles because exprB (partition key) appears at position 1 in join keys
          assert(leftKeys === Seq(exprA, exprB))
          assert(rightKeys === Seq(exprA, exprB))
        case other => fail(s"Expected no shuffles due to position overlap at position 1, " +
          s"but got: $other")
      }
    }
  }

  test("ShufflePartitionIdPassThrough - incompatible when partition key not in join keys") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      // Partitioned by exprA and exprB respectively, but joining on completely different keys
      // Should require shuffles because partition keys don't match join keys
      val leftPlan = DummySparkPlan(
        outputPartitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprA), 5))
      val rightPlan = DummySparkPlan(
        outputPartitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(exprB), 5))
      val join = SortMergeJoinExec(exprC :: Nil, exprD :: Nil, Inner, None, leftPlan, rightPlan)

      EnsureRequirements.apply(join) match {
        case SortMergeJoinExec(_, _, _, _,
          SortExec(_, _, ShuffleExchangeExec(p1: HashPartitioning, _, _, _), _),
          SortExec(_, _, ShuffleExchangeExec(p2: HashPartitioning, _, _, _), _), _) =>
          // Both sides should be shuffled because partition keys not in join keys
          assert(p1.numPartitions == 10)
          assert(p2.numPartitions == 10)
          assert(p1.expressions == Seq(exprC))
          assert(p2.expressions == Seq(exprD))
        case other => fail(s"Expected shuffles on both sides due to key mismatch, but got: $other")
      }
    }
  }

  test("SPARK-60579: ensureOrdering checks every branch and broadcast stages") {
    val a1 = AttributeReference("a1", IntegerType)()
    val a2 = AttributeReference("a2", IntegerType)()
    val b1 = AttributeReference("b1", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2), InternalRow(3))
    val reversed = Seq((InternalRow(3), 1), (InternalRow(2), 1), (InternalRow(1), 1))
    val descOrder = Seq(SortOrder(a1, Descending))

    withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true") {
      // Union of two BatchScan branches reorders both scans in place.
      val scanBranch1 = ProjectExec(Seq(a1),
        new DummySparkPlanWithBatchScanChild(KeyGroupedPartitioning(Seq(a1), keys.size, keys)))
      val scanBranch2 = ProjectExec(Seq(a2),
        new DummySparkPlanWithBatchScanChild(KeyGroupedPartitioning(Seq(a2), keys.size, keys)))
      val reorderableUnion = SortExec(descOrder, global = true,
        UnionExec(Seq(scanBranch1, scanBranch2)))
      val plannedUnion = EnsureRequirements.apply(reorderableUnion)
      assert(plannedUnion.collect { case s: ShuffleExchangeExec => s }.isEmpty)
      assert(plannedUnion.collect { case b: BatchScanExec => b.spjParams.commonPartitionValues } ===
        Seq(Some(reversed), Some(reversed)))

      // Union with a non-reorderable leaf falls back to a range shuffle without mutating the scan.
      val staticBranch = ProjectExec(Seq(a2),
        DummySparkPlan(outputPartitioning = KeyGroupedPartitioning(Seq(a2), keys.size, keys)))
      val mixedUnion = SortExec(descOrder, global = true,
        UnionExec(Seq(scanBranch1, staticBranch)))
      val plannedMixed = EnsureRequirements.apply(mixedUnion)
      assert(plannedMixed.collect {
        case s @ ShuffleExchangeExec(_: RangePartitioning, _, _, _) => s
      }.size == 1)
      assert(plannedMixed.collect { case b: BatchScanExec => b.spjParams.commonPartitionValues } ===
        Seq(None))

      // A PartitioningCollection that already satisfies OrderedDistribution via RangePartitioning
      // needs neither a push nor a shuffle.
      val alreadyOrdered = DummySparkPlan(
        outputPartitioning = PartitioningCollection(Seq(
          RangePartitioning(descOrder, keys.size),
          KeyGroupedPartitioning(Seq(a1), keys.size, keys))))
      val plannedAlreadyOrdered = EnsureRequirements.apply(
        SortExec(descOrder, global = true, alreadyOrdered))
      assert(plannedAlreadyOrdered.collect { case s: ShuffleExchangeExec => s }.isEmpty)

      // BroadcastQueryStageExec and ReusedExchangeExec on a broadcast build side do not block
      // reordering the streamed BatchScan.
      val streamed =
        new DummySparkPlanWithBatchScanChild(KeyGroupedPartitioning(Seq(a1), keys.size, keys))
      val buildChild = ProjectExec(Seq(b1), DummySparkPlan())
      // The mode the join requires: over its bound key, cast to long.
      val mode = BroadcastHashJoinExec(Seq(a1), Seq(b1), Inner, BuildRight, None, streamed,
        buildChild).requiredChildDistribution(1).asInstanceOf[BroadcastDistribution].mode
      val bcast = BroadcastExchangeExec(mode, buildChild)
      Seq(
        BroadcastQueryStageExec(0, bcast, bcast),
        ReusedExchangeExec(Seq(b1), bcast)
      ).foreach { buildLeaf =>
        val bhj = BroadcastHashJoinExec(
          Seq(a1), Seq(b1), Inner, BuildRight, None, streamed, buildLeaf)
        val plannedBhj = EnsureRequirements.apply(SortExec(descOrder, global = true, bhj))
        // The build leaf is kept as it is, so the walk reaches it.
        assert(plannedBhj.collect { case b: BroadcastExchangeExec => b }.isEmpty)
        assert(plannedBhj.collect { case s: ShuffleExchangeExec => s }.isEmpty)
        assert(plannedBhj.collect { case b: BatchScanExec => b.spjParams.commonPartitionValues } ===
          Seq(Some(reversed)))
      }

      // A local sort below does not block reordering, whereas a kept global sort does.
      val ascOrder = Seq(SortOrder(a1, Ascending))
      val overLocalSort = SortExec(descOrder, global = true,
        SortExec(ascOrder, global = false, streamed))
      val plannedLocal = EnsureRequirements.apply(overLocalSort)
      assert(plannedLocal.collect { case s: ShuffleExchangeExec => s }.isEmpty)
      assert(plannedLocal.collect { case b: BatchScanExec => b.spjParams.commonPartitionValues } ===
        Seq(Some(reversed)))

      val overGlobalSort = SortExec(descOrder, global = true,
        SortExec(ascOrder, global = true, streamed))
      val plannedGlobal = EnsureRequirements.apply(overGlobalSort)
      assert(plannedGlobal.collect {
        case s @ ShuffleExchangeExec(_: RangePartitioning, _, _, _) => s
      }.size == 1)
      assert(plannedGlobal.collect {
        case b: BatchScanExec => b.spjParams.commonPartitionValues
      } === Seq(None))

      // A non-deterministic expression on the streamed path blocks reordering, whereas one behind
      // a broadcast exchange on the build side does not.
      val overNonDet = SortExec(descOrder, global = true,
        ProjectExec(Seq(a1, Alias(Rand(Literal(7L)), "r")()), streamed))
      val plannedNonDet = EnsureRequirements.apply(overNonDet)
      assert(plannedNonDet.collect {
        case s @ ShuffleExchangeExec(_: RangePartitioning, _, _, _) => s
      }.size == 1)
      assert(plannedNonDet.collect {
        case b: BatchScanExec => b.spjParams.commonPartitionValues
      } === Seq(None))
    }

    // `isReplicable` also stops at BroadcastExchangeExec on a broadcast build side, so a
    // non-deterministic expression there does not block partial clustering.
    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
      val splitKeys = Seq(InternalRow(1), InternalRow(1), InternalRow(2), InternalRow(3))
      val repKeys = Seq(InternalRow(1), InternalRow(2))
      val splitChild = DynamicKeyGroupedDummyPlan(
        Seq(b1),
        KeyGroupedPartitioning(
          Seq(b1), 3, Seq(InternalRow(1), InternalRow(2), InternalRow(3)), splitKeys))
      val repStreamed = DynamicKeyGroupedDummyPlan(
        Seq(a1),
        KeyGroupedPartitioning(Seq(a1), repKeys.size, repKeys, repKeys))
      val nonDetBuildChild = ProjectExec(
        Seq(a2, Alias(Rand(Literal(7L)), "r")()),
        new DummySparkPlanWithBatchScanChild(KeyGroupedPartitioning(Seq(a2), keys.size, keys)))
      val mode = BroadcastHashJoinExec(
        Seq(a1), Seq(a2), Inner, BuildRight, None, repStreamed, nonDetBuildChild)
        .requiredChildDistribution(1).asInstanceOf[BroadcastDistribution].mode
      val bcast = BroadcastExchangeExec(mode, nonDetBuildChild)
      val repSide = BroadcastHashJoinExec(
        Seq(a1), Seq(a2), Inner, BuildRight, None, repStreamed, bcast)
      val smj = SortMergeJoinExec(Seq(a1), Seq(b1), Inner, None, repSide, splitChild)
      val planned = EnsureRequirements.apply(smj)
      assert(planned.collect { case s: ShuffleExchangeExec => s }.isEmpty)
      val scans = planned.collect { case b: BatchScanExec => b }
      // Streamed replicated scan, broadcast build scan (untouched), and split scan.
      assert(scans.map(_.spjParams.applyPartialClustering) === Seq(true, false, true))
      assert(scans.map(_.spjParams.replicatePartitions) === Seq(true, false, false))
    }
  }

  test("SPARK-58996: EnsureRequirements is idempotent on partially clustered joins and still " +
    "shuffles operators above them") {
    val a1 = AttributeReference("a1", IntegerType)()
    val b1 = AttributeReference("b1", IntegerType)()
    val leftOrig = Seq(InternalRow(1), InternalRow(2))
    val rightOrig = Seq(InternalRow(1), InternalRow(1), InternalRow(2), InternalRow(3))

    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
      val left = DynamicKeyGroupedDummyPlan(
        Seq(a1),
        KeyGroupedPartitioning(Seq(a1), leftOrig.size, leftOrig, leftOrig))
      val right = DynamicKeyGroupedDummyPlan(
        Seq(b1),
        KeyGroupedPartitioning(
          Seq(b1), 3, Seq(InternalRow(1), InternalRow(2), InternalRow(3)), rightOrig))
      val smj = SortMergeJoinExec(Seq(a1), Seq(b1), Inner, None, left, right)

      val pass1 = EnsureRequirements.apply(smj)
      assert(pass1.collect { case s: ShuffleExchangeExec => s }.isEmpty)
      val pass1Params = pass1.collect { case b: BatchScanExec => b.spjParams }
      assert(pass1Params.map(_.applyPartialClustering) === Seq(true, true))
      assert(pass1Params.map(_.replicatePartitions) === Seq(true, false))

      // Re-running EnsureRequirements preserves the first pass's alignment without adding shuffles.
      val pass2 = EnsureRequirements.apply(pass1)
      assert(pass2.collect { case s: ShuffleExchangeExec => s }.isEmpty)
      assert(pass2.collect { case b: BatchScanExec => b.spjParams } === pass1Params)

      // A single-child operator above an already-planned partially clustered join still shuffles
      // the join's output, while keeping the join itself shuffle-free.
      val aboveJoin = DummySparkPlan(
        children = Seq(pass1),
        requiredChildDistribution = Seq(ClusteredDistribution(Seq(a1))),
        requiredChildOrdering = Seq(Nil))
      val plannedAbove = EnsureRequirements.apply(aboveJoin)
      plannedAbove.children.head match {
        case s: ShuffleExchangeExec =>
          assert(s.child.collect { case ex: ShuffleExchangeExec => ex }.isEmpty)
        case other => fail(s"expected ShuffleExchangeExec above partially clustered join: $other")
      }

      // If a re-run reorders the join keys, the local sort is updated to match the new ordering
      // without adding shuffles.
      val a2 = AttributeReference("a2", IntegerType)()
      val b2 = AttributeReference("b2", IntegerType)()
      val reorderedSmj = SortMergeJoinExec(
        Seq(a2, a1), Seq(b2, b1), Inner, None, pass1.children.head, pass1.children(1))
      val plannedReordered = EnsureRequirements.apply(reorderedSmj)
      assert(plannedReordered.collect { case s: ShuffleExchangeExec => s }.isEmpty)
      assert(SortOrder.orderingSatisfies(
        plannedReordered.children.head.outputOrdering, reorderedSmj.requiredChildOrdering.head))
      assert(SortOrder.orderingSatisfies(
        plannedReordered.children(1).outputOrdering, reorderedSmj.requiredChildOrdering(1)))

      // A single-key side satisfies `AllTuples` on the first pass (`numPartitions == 1`), and
      // keeps its replicated child without inserting a `SinglePartition` shuffle on the re-run.
      val oneKeyOrig = Seq(InternalRow(1))
      val threeSplitsOrig = Seq(InternalRow(1), InternalRow(1), InternalRow(1))
      val threeSplitsLeft = DynamicKeyGroupedDummyPlan(
        Seq(a1),
        KeyGroupedPartitioning(Seq(a1), 1, oneKeyOrig, threeSplitsOrig))
      val oneKeyRight = DynamicKeyGroupedDummyPlan(
        Seq(b1),
        KeyGroupedPartitioning(Seq(b1), 1, oneKeyOrig, oneKeyOrig))
      assert(oneKeyRight.outputPartitioning.satisfies(AllTuples))
      val replicated = EnsureRequirements.apply(
        SortMergeJoinExec(Seq(a1), Seq(b1), Inner, None, threeSplitsLeft, oneKeyRight)).children(1)
      assert(replicated.outputPartitioning.numPartitions == 3)
      val replicatedAllTuplesParent = DummySparkPlan(
        children = Seq(replicated),
        requiredChildDistribution = Seq(AllTuples),
        requiredChildOrdering = Seq(Nil))
      assert(EnsureRequirements.apply(replicatedAllTuplesParent)
        .collect { case s: ShuffleExchangeExec => s }.isEmpty)

      // A `BroadcastDistribution` requirement (which `KeyGroupedPartitioning` cannot satisfy on
      // the first pass) still inserts a `BroadcastExchangeExec`.
      val mode = BroadcastHashJoinExec(
        Seq(a1), Seq(b1), Inner, BuildRight, None, threeSplitsLeft, replicated)
        .requiredChildDistribution(1).asInstanceOf[BroadcastDistribution].mode
      val bcastParent = DummySparkPlan(
        children = Seq(replicated),
        requiredChildDistribution = Seq(BroadcastDistribution(mode)),
        requiredChildOrdering = Seq(Nil))
      EnsureRequirements.apply(bcastParent).children.head match {
        case _: BroadcastExchangeExec =>
        case other => fail(s"expected BroadcastExchangeExec: $other")
      }
    }
  }

  /**
   * The shuffles `EnsureRequirements` plans for a join of two sides partitioned by functions that
   * share a canonical name and a bucket count, so `isSameFunction` holds, with result types that
   * differ, `BIGINT` and `INT`, so the two sides' keys cannot be read as they stand. The `BIGINT`
   * side has a reducer that casts its keys onto the `INT` side's. The `INT` side implements no
   * reducer back, or answers `null` with `answersNull`.
   */
  private def sameNameTwoResultTypesShuffles(answersNull: Boolean, longSideFirst: Boolean): Int = {
    val castingBucket = new ScalarFunction[Long] with ReducibleFunction[Long, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
      override def resultType(): DataType = LongType
      override def name(): String = "test.sameNameBucket"
      override def canonicalName(): String = name()
      override def produceResult(input: InternalRow): Long =
        Math.floorMod(input.getLong(1), input.getInt(0).toLong)
      override def reducer(
          thisNumBuckets: Int,
          other: ReducibleFunction[_, _],
          otherNumBuckets: Int): Reducer[Long, Int] = new Reducer[Long, Int] {
        override def reduce(bucket: Long): Int = bucket.toInt
      }
    }
    val intBucket = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "test.sameNameBucket"
      override def canonicalName(): String = name()
      override def produceResult(input: InternalRow): Int =
        Math.floorMod(input.getLong(1), input.getInt(0))
      override def reducer(
          thisNumBuckets: Int,
          other: ReducibleFunction[_, _],
          otherNumBuckets: Int): Reducer[Int, Int] =
        if (answersNull) null else throw new UnsupportedOperationException()
    }
    val a = AttributeReference("a", LongType)()
    val b = AttributeReference("b", LongType)()
    val longKeys = Seq(InternalRow(0L), InternalRow(1L), InternalRow(2L))
    val longSide = new DummySparkPlanWithBatchScanChild(outputPartitioning =
      KeyGroupedPartitioning(
        Seq(TransformExpression(castingBucket, Seq(a), Some(4))), longKeys.size, longKeys))
    val intKeys = Seq(InternalRow(0), InternalRow(1))
    val intSide = new DummySparkPlanWithBatchScanChild(outputPartitioning =
      KeyGroupedPartitioning(
        Seq(TransformExpression(intBucket, Seq(b), Some(4))), intKeys.size, intKeys))
    val smj =
      if (longSideFirst) SortMergeJoinExec(Seq(a), Seq(b), Inner, None, longSide, intSide)
      else SortMergeJoinExec(Seq(b), Seq(a), Inner, None, intSide, longSide)
    EnsureRequirements.apply(smj).collect { case s: ShuffleExchangeExec => s }.size
  }

  test("SPARK-62858: a same-function pair of two result types shuffles without a usable reducer") {
    // When the `INT` side implements no reducer, Spark cannot tell the cast from a two-sided
    // reducer, so it does not use it, `isCompatible` refuses the pair, and both sides shuffle. When
    // the `INT` side answers `null`, the reducer is one-sided and the `BIGINT` side is reduced.
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      // A one-sided reducer whose result type differs from its expression is retargeted only on
      // later branches (SPARK-59045), so only the refusal is exercised here.
      Seq(true, false).foreach { longSideFirst =>
        assert(sameNameTwoResultTypesShuffles(answersNull = false, longSideFirst) == 2,
          s"no usable reducer, long side first: $longSideFirst")
      }
    }
  }

  test("SPARK-62877: a same-function pair of two result types shuffles when nothing reduces") {
    // Without compatible transforms, or under partial clustering, nothing reduces the keys, so the
    // pair is read as it stands only if its result types compare alike. These differ, so both sides
    // shuffle, whatever the `INT` side answers, rather than failing with
    // STORAGE_PARTITION_JOIN_INCOMPATIBLE_REDUCED_TYPES.
    Seq(
      "no compatible transforms" -> Seq(
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "false",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false"),
      "partial clustering" -> Seq(
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true")
    ).foreach { case (mode, confs) =>
      withSQLConf((Seq(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true") ++ confs): _*) {
        for (answersNull <- Seq(false, true); longSideFirst <- Seq(true, false)) {
          assert(sameNameTwoResultTypesShuffles(answersNull, longSideFirst) == 2,
            s"$mode, answers null: $answersNull, long side first: $longSideFirst")
        }
      }
    }
  }

  def years(expr: Expression): TransformExpression = {
    TransformExpression(YearsFunction, Seq(expr))
  }

  def days(expr: Expression): TransformExpression = {
    TransformExpression(DaysFunction, Seq(expr))
  }

  private class DummySparkPlanWithBatchScanChild(outputPartitioning: Partitioning)
    extends DummySparkPlan(
      children = Seq(BatchScanExec(Seq.empty, null, Seq.empty, table = null)),
      outputPartitioning = outputPartitioning,
      requiredChildDistribution = Seq(UnspecifiedDistribution),
      requiredChildOrdering = Seq(Seq.empty)
    )

  private case class DynamicKeyGroupedDummyPlan(
      override val output: Seq[Attribute],
      basePartitioning: KeyGroupedPartitioning,
      child: SparkPlan = BatchScanExec(Seq.empty, null, Seq.empty, table = null))
    extends UnaryExecNode {
    override protected def doExecute(): RDD[InternalRow] =
      throw new UnsupportedOperationException()
    override def outputPartitioning: Partitioning = child match {
      case scan: BatchScanExec =>
        scan.getOutputKeyGroupedPartitioning(basePartitioning, scan.spjParams)
      case _ => basePartitioning
    }
    override protected def withNewChildInternal(newChild: SparkPlan): DynamicKeyGroupedDummyPlan =
      copy(child = newChild)
  }
}
