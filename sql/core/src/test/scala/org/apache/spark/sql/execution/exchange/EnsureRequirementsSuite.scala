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

import org.apache.logging.log4j.Level

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.rdd.RDD
import org.apache.spark.serializer.JavaSerializer
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.DirectShufflePartitionID
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.physical.{SinglePartition, _}
import org.apache.spark.sql.catalyst.statsEstimation.StatsTestPlan
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.connector.catalog.functions._
import org.apache.spark.sql.execution.{BinaryExecNode, CoGroupExec, DummySparkPlan, LeafExecNode, SafeForKWayMerge, SortExec, UnaryExecNode}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, GroupPartitionsExec}
import org.apache.spark.sql.execution.joins.{ShuffledHashJoinExec, SortMergeAsOfJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.execution.python.FlatMapCoGroupsInPandasExec
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, BinaryType, BooleanType, DataType, DateType, DayTimeIntervalType, Decimal, DecimalType, IntegerType, LongType, NullType, ObjectType, StringType, StructField, StructType, TimestampLTZNanosType, TimestampNTZNanosType, TimestampNTZType, TimestampType, TimeType, UserDefinedType, YearMonthIntervalType}
import org.apache.spark.unsafe.types.{TimestampNanosVal, UTF8String}

class EnsureRequirementsSuite extends SharedSparkSession {
  private val exprA = AttributeReference("a", IntegerType)()
  private val exprB = AttributeReference("b", IntegerType)()
  private val exprC = AttributeReference("c", IntegerType)()
  private val exprD = AttributeReference("d", IntegerType)()
  // Filler attributes, only ever used to mean "not a cluster key".
  private val exprX = AttributeReference("x", IntegerType)()
  private val exprY = AttributeReference("y", IntegerType)()
  private val exprZ = AttributeReference("z", IntegerType)()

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
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB))
        assert(rightKeys === Seq(exprB, exprA))
      case other => fail(other.toString)
    }

    // Test PartitioningCollection on the right side of join.
    val smjExec2 = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprB :: exprA :: Nil, Inner, None, plan2, plan1)
    EnsureRequirements.apply(smjExec2) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _),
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
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _), _) =>
        assert(leftKeys === Seq(exprC, exprD))
        assert(rightKeys === Seq(exprA, exprB))
      case other => fail(other.toString)
    }
  }

  test("reorder should handle KeyedPartitioning") {
    // partitioning on the left
    val plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(years(exprA), bucket(4, exprB), days(exprC)), Seq.empty)
    )
    val plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(years(exprB), bucket(4, exprA), days(exprD)), Seq.empty)
    )
    val smjExec = SortMergeJoinExec(
      exprB :: exprC :: exprA :: Nil, exprA :: exprD :: exprB :: Nil,
      Inner, None, plan1, plan2
    )
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: KeyedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: KeyedPartitioning, _, _), _), _) =>
        assert(leftKeys === Seq(exprA, exprB, exprC))
        assert(rightKeys === Seq(exprB, exprA, exprD))
      case other => fail(other.toString)
    }

    // partitioning on the right
    val plan3 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(bucket(4, exprD), days(exprA), years(exprC)), Seq.empty)
    )
    val smjExec2 = SortMergeJoinExec(
      exprB :: exprD :: exprC :: Nil, exprA :: exprC :: exprD :: Nil,
      Inner, None, plan1, plan3
    )
    EnsureRequirements.apply(smjExec2) match {
      case SortMergeJoinExec(leftKeys, rightKeys, _, _,
      SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _),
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
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _),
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
        SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _, _), _),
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
        SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _, _), _), _) =>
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
      SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _, _), _), _) =>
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
      SortExec(_, _, ShuffleExchangeExec(p: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
          assert(left.numPartitions == 5)
          assert(left.expressions == Seq(exprA, exprB))
          assert(right.numPartitions == 5)
          assert(right.expressions == Seq(exprC, exprD))
        case other => fail(other.toString)
      }
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: HashPartitioning, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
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
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
            SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
        SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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
            SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
            SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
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

  test("Check with KeyedPartitioning") {
    // simplest case: identity transforms
    var plan1 = new DummySparkPlanWithBatchScanChild(
      KeyedPartitioning(exprA :: exprB :: Nil, Seq.empty))
    var plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(exprA :: exprC :: Nil, Seq.empty))
    var smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB))
        assert(right.expressions === Seq(exprA, exprC))
      case other => fail(other.toString)
    }

    // matching bucket transforms from both sides
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(bucket(4, exprA) :: bucket(16, exprB) :: Nil, Seq.empty)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(bucket(4, exprA) :: bucket(16, exprC) :: Nil, Seq.empty)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprA), bucket(16, exprB)))
        assert(right.expressions === Seq(bucket(4, exprA), bucket(16, exprC)))
      case other => fail(other.toString)
    }

    // partition collections
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(bucket(4, exprA) :: bucket(16, exprB) :: Nil, Seq.empty)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(bucket(4, exprA) :: bucket(16, exprC) :: Nil, Seq.empty),
        KeyedPartitioning(bucket(4, exprA) :: bucket(16, exprC) :: Nil, Seq.empty))
      )
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprA), bucket(16, exprB)))
      case other => fail(other.toString)
    }
    smjExec = SortMergeJoinExec(
      exprA :: exprC :: Nil, exprA :: exprB :: Nil, Inner, None, plan2, plan1)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, _: PartitioningCollection, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
        assert(right.expressions === Seq(bucket(4, exprA), bucket(16, exprB)))
      case other => fail(other.toString)
    }

    // bucket + years transforms from both sides
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprA) :: years(exprB) :: Nil, Seq.empty)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprA) :: years(exprC) :: Nil, Seq.empty)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
        SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
        SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprA), years(exprB)))
        assert(right.expressions === Seq(bucket(4, exprA), years(exprC)))
      case other => fail(other.toString)
    }
  }

  test("KeyedPartitioning with subset of join keys") {
    var plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprB) :: years(exprC) :: Nil, Seq.empty)
    )
    var plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprC) :: years(exprB) :: Nil, Seq.empty)
    )

    // simple case: join key exprA is not covered by either side's partition keys, so by default
    // the coverage check of requireAllClusterKeysForCoPartition falls back to shuffle to avoid
    // joining on a partitioning coarser than the join keys
    var smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprC :: Nil, exprA :: exprC :: exprB :: Nil, Inner, None, plan1, plan2)
    assert(EnsureRequirements.apply(smjExec)
      .collect { case s: ShuffleExchangeLike => s }.length == 2)
    // with requireAllClusterKeysForCoPartition=false, SPJ is allowed
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprB), years(exprC)))
        assert(right.expressions === Seq(bucket(4, exprC), years(exprB)))
      case other => fail(other.toString)
    }

    // should also work with distributions with duplicated keys
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprA) :: years(exprB) :: Nil, Seq.empty)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprA) :: years(exprC) :: Nil, Seq.empty)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(bucket(4, exprA), years(exprB)))
        assert(right.expressions === Seq(bucket(4, exprA), years(exprC)))
      case other => fail(other.toString)
    }

    // both partitioning and distribution have duplicated keys
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(years(exprA) :: bucket(4, exprB) :: days(exprA) :: Nil, Seq.empty))
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(years(exprA) :: bucket(4, exprC) :: days(exprA) :: Nil, Seq.empty))
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(years(exprA), bucket(4, exprB), days(exprA)))
        assert(right.expressions === Seq(years(exprA), bucket(4, exprC), days(exprA)))
      case other => fail(other.toString)
    }

    // a column partitioned by more than one transform: partition expressions outnumber the
    // join keys, but every join key is covered, so SPJ is allowed with default configs
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: Nil, exprA :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
      SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
        assert(left.expressions === Seq(years(exprA), bucket(4, exprB), days(exprA)))
        assert(right.expressions === Seq(years(exprA), bucket(4, exprC), days(exprA)))
      case other => fail(other.toString)
    }

    // invalid case: partitioning key positions don't match
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprA) :: bucket(4, exprB) :: Nil, Seq.empty)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprB) :: bucket(4, exprC) :: Nil, Seq.empty)
    )

    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprC :: Nil, exprA :: exprB :: exprC :: Nil, Inner, None, plan1, plan2)
    applyEnsureRequirementsWithSubsetKeys(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprC))
        assert(right.expressions === Seq(exprA, exprB, exprC))
      case other => fail(other.toString)
    }

    // invalid case: different number of buckets (we don't support coalescing/repartitioning yet)
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprA) :: bucket(4, exprB) :: Nil, Seq.empty)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(bucket(4, exprA) :: bucket(8, exprC) :: Nil, Seq.empty)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprB))
        assert(right.expressions === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }

    // invalid case: partition key positions match but with different transforms
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(years(exprA) :: bucket(4, exprB) :: Nil, Seq.empty)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(days(exprA) :: bucket(4, exprC) :: Nil, Seq.empty)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprB))
        assert(right.expressions === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }


    // invalid case: multiple references in transform
    plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(years(exprA) :: buckets(4, Seq(exprB, exprC)) :: Nil, Seq.empty)
    )
    plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(years(exprA) :: buckets(4, Seq(exprB, exprC)) :: Nil, Seq.empty)
    )
    smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    EnsureRequirements.apply(smjExec) match {
      case SortMergeJoinExec(_, _, _, _,
      SortExec(_, _, ShuffleExchangeExec(left: HashPartitioning, _, _, _, _), _),
      SortExec(_, _, ShuffleExchangeExec(right: HashPartitioning, _, _, _, _), _), _) =>
        assert(left.expressions === Seq(exprA, exprB, exprB))
        assert(right.expressions === Seq(exprA, exprC, exprC))
      case other => fail(other.toString)
    }
  }

  test("KeyedPartitioning: duplicated join keys in hand-built plans do not block SPJ") {
    // Queries produce this key list only in unusual configurations: BooleanSimplification
    // normally dedups the conjunction, but it is an excludable rule
    // (spark.sql.optimizer.excludedRules), and EnsureRequirements must also stay robust
    // for hand-built or rewritten plans. The coverage check treats duplicated cluster
    // keys as covered, so SPJ is allowed with either config value.
    val plan1 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(bucket(4, exprA) :: bucket(4, exprB) :: Nil, Seq.empty))
    val plan2 = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(bucket(4, exprA) :: bucket(4, exprC) :: Nil, Seq.empty))
    val smjExec = SortMergeJoinExec(
      exprA :: exprB :: exprB :: Nil, exprA :: exprC :: exprC :: Nil, Inner, None, plan1, plan2)
    Seq("true", "false").foreach { requireAllKeys =>
      withSQLConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> requireAllKeys) {
        EnsureRequirements.apply(smjExec) match {
          case SortMergeJoinExec(_, _, _, _,
            SortExec(_, _, DummySparkPlan(_, _, left: KeyedPartitioning, _, _), _),
            SortExec(_, _, DummySparkPlan(_, _, right: KeyedPartitioning, _, _), _), _) =>
            assert(left.expressions === Seq(bucket(4, exprA), bucket(4, exprB)))
            assert(right.expressions === Seq(bucket(4, exprA), bucket(4, exprC)))
          case other => fail(s"Expected no shuffle, but got: $other")
        }
      }
    }
  }

  test("SPARK-41413: check compatibility when partition values mismatch") {
    withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true") {
      val leftPartValues = Seq(Array[Any](1, 1), Array[Any](2, 2)).map(new GenericInternalRow(_))
      val rightPartValues = Seq(Array[Any](1, 1), Array[Any](2, 2), Array[Any](3, 3))
          .map(new GenericInternalRow(_))

      var plan1 = new DummySparkPlanWithBatchScanChild(
        outputPartitioning =
          KeyedPartitioning(bucket(4, exprB) :: bucket(8, exprC) :: Nil, leftPartValues)
      )
      var plan2 = new DummySparkPlanWithBatchScanChild(
        outputPartitioning =
          KeyedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil, rightPartValues)
      )

      // simple case
      var smjExec = SortMergeJoinExec(
        exprA :: exprB :: exprC :: Nil, exprA :: exprC :: exprB :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
            SortExec(_, _,
              GroupPartitionsExec(DummySparkPlan(_, _, left: KeyedPartitioning, _, _),
                _, _, _, _, _, _, _, _), _),
            SortExec(_, _,
              GroupPartitionsExec(DummySparkPlan(_, _, right: KeyedPartitioning, _, _),
                _, _, _, _, _, _, _, _), _),
            _) =>
          assert(left.expressions === Seq(bucket(4, exprB), bucket(8, exprC)))
          assert(right.expressions === Seq(bucket(4, exprC), bucket(8, exprB)))
        case other => fail(other.toString)
      }

      // With partition collections
      plan1 = new DummySparkPlanWithBatchScanChild(outputPartitioning =
        PartitioningCollection.fromPartitionings(
          Seq(KeyedPartitioning(bucket(4, exprB) :: bucket(8, exprC) :: Nil, leftPartValues),
            KeyedPartitioning(bucket(4, exprB) :: bucket(8, exprC) :: Nil, leftPartValues))
        )
      )

      smjExec = SortMergeJoinExec(
        exprA :: exprB :: exprC :: Nil, exprA :: exprC :: exprB :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
            SortExec(_, _,
              GroupPartitionsExec(DummySparkPlan(_, _, left: PartitioningCollection, _, _),
                _, _, _, _, _, _, _, _), _),
            SortExec(_, _,
              GroupPartitionsExec(DummySparkPlan(_, _, right: KeyedPartitioning, _, _),
                _, _, _, _, _, _, _, _), _),
            _) =>
          assert(left.partitionings.length == 2)
          assert(left.partitionings.head.isInstanceOf[KeyedPartitioning])
          assert(left.partitionings.head.asInstanceOf[KeyedPartitioning].expressions ==
            Seq(bucket(4, exprB), bucket(8, exprC)))
          assert(right.expressions === Seq(bucket(4, exprC), bucket(8, exprB)))
        case other => fail(other.toString)
      }

      // Nested partition collections
      plan2 = new DummySparkPlanWithBatchScanChild(outputPartitioning =
        PartitioningCollection.fromPartitionings(
          Seq(
            PartitioningCollection.fromPartitionings(
              Seq(
                KeyedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil, rightPartValues),
                KeyedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil, rightPartValues))),
              PartitioningCollection.fromPartitionings(
                Seq(
                  KeyedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil, rightPartValues),
                  KeyedPartitioning(bucket(4, exprC) :: bucket(8, exprB) :: Nil, rightPartValues)))
          )
        )
      )

      smjExec = SortMergeJoinExec(
        exprA :: exprB :: exprC :: Nil, exprA :: exprC :: exprB :: Nil, Inner, None, plan1, plan2)
      applyEnsureRequirementsWithSubsetKeys(smjExec) match {
        case SortMergeJoinExec(_, _, _, _,
            SortExec(_, _,
              GroupPartitionsExec(DummySparkPlan(_, _, left: PartitioningCollection, _, _),
                _, _, _, _, _, _, _, _), _),
            SortExec(_, _,
              GroupPartitionsExec(DummySparkPlan(_, _, right: PartitioningCollection, _, _),
                _, _, _, _, _, _, _, _), _),
            _) =>
          assert(left.partitionings.length == 2)
          assert(left.partitionings.head.isInstanceOf[KeyedPartitioning])
          assert(left.partitionings.head.asInstanceOf[KeyedPartitioning].expressions ==
              Seq(bucket(4, exprB), bucket(8, exprC)))
          assert(right.partitionings.length == 2)
          assert(right.partitionings.head.isInstanceOf[PartitioningCollection])
        case other => fail(other.toString)
      }
    }
  }

  test("SPARK-60618: skip identity alignment only when all leaves are shuffle stages") {
    val keys = Seq(InternalRow(1), InternalRow(2))
    val extraKeys = keys :+ InternalRow(3)

    def stage(partitionKeys: Seq[InternalRow]): ShuffleQueryStageExec = {
      val leaf = DummySparkPlan(outputPartitioning = UnknownPartitioning(partitionKeys.size))
      val exchange = ShuffleExchangeExec(KeyedPartitioning(Seq(exprA), partitionKeys), leaf)
      ShuffleQueryStageExec(0, exchange, exchange)
    }

    def planned(left: SparkPlan, rightKeys: Seq[InternalRow]): SortMergeJoinExec = {
      val right = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprB), rightKeys))
      val join = SortMergeJoinExec(Seq(exprA), Seq(exprB), Inner, None, left, right)
      EnsureRequirements.apply(join).asInstanceOf[SortMergeJoinExec]
    }

    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      val identityStage = stage(keys)
      val identity = planned(identityStage, extraKeys)
      assert(groupPartitionsNodes(identity.left).isEmpty)
      assert(identity.left.exists(_ eq identityStage))
      assert(groupPartitionsNodes(identity.right).size == 1)
      assert(ValidateRequirements.validate(identity))

      val wrapped = DummyPassthroughUnaryExec(identityStage)
      val wrappedPlan = planned(wrapped, extraKeys)
      assert(groupPartitionsNodes(wrappedPlan.left).isEmpty,
        "an identity alignment over a wrapped shuffle stage is skipped")
      assert(wrappedPlan.left.exists(_ eq identityStage))
      assert(ValidateRequirements.validate(wrappedPlan))

      val stagePair = DummyOrderFromLeftBinaryExec(identityStage, stage(keys))
      val stagesPlan = planned(stagePair, extraKeys)
      assert(groupPartitionsNodes(stagesPlan.left).isEmpty,
        "an identity alignment over multiple shuffle-stage leaves is skipped")
      assert(ValidateRequirements.validate(stagesPlan))

      val mixed = DummyOrderFromLeftBinaryExec(identityStage,
        DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprA), keys)))
      val mixedPlan = planned(mixed, extraKeys)
      assert(groupPartitionsNodes(mixedPlan.left).size == 1,
        "a child with a non-stage leaf retains its identity alignment")
      assert(groupPartitionsNodes(mixedPlan.left).head.grouping.isIdentity)
      assert(ValidateRequirements.validate(mixedPlan))

      val identityExchange = identityStage.plan
      val exchangePlan = planned(identityExchange, extraKeys)
      assert(groupPartitionsNodes(exchangePlan.left).size == 1,
        "an exchange outside a query stage retains its alignment node")
      assert(groupPartitionsNodes(exchangePlan.left).head.grouping.isIdentity)
      assert(ValidateRequirements.validate(exchangePlan))

      val pruningStage = stage(extraKeys)
      val nonIdentity = planned(pruningStage, keys)
      val grouping = groupPartitionsNodes(nonIdentity.left)
      assert(grouping.size == 1 && !grouping.head.grouping.isIdentity,
        "a shuffle stage still needs non-identity alignment")
      assert(ValidateRequirements.validate(nonIdentity))
    }

    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
      def stageJoin(joinType: JoinType): SortMergeJoinExec = {
        val rightExchange = ShuffleExchangeExec(KeyedPartitioning(Seq(exprB), extraKeys),
          DummySparkPlan(outputPartitioning = UnknownPartitioning(extraKeys.size)))
        SortMergeJoinExec(Seq(exprA), Seq(exprB), joinType, None,
          stage(keys), ShuffleQueryStageExec(1, rightExchange, rightExchange))
      }
      Seq(Inner, LeftOuter).foreach { joinType =>
        val planned = EnsureRequirements.apply(stageJoin(joinType))
          .asInstanceOf[SortMergeJoinExec]
        val left = groupPartitionsNodes(planned.left)
        val right = groupPartitionsNodes(planned.right)
        assert(left.size == 1 && right.size == 1,
          s"$joinType: a chosen replicate side keeps both alignment nodes")
        assert(left.head.grouping.isIdentity,
          s"$joinType: the left alignment is the identity")
        assert(ValidateRequirements.validate(planned))
      }
    }
  }

  test("SPARK-60618: log a push only when an alignment node is retained") {
    val keys = Seq(InternalRow(1), InternalRow(2))
    def stage(expr: Attribute, id: Int, values: Seq[InternalRow]): ShuffleQueryStageExec = {
      val leaf = DummySparkPlan(outputPartitioning = UnknownPartitioning(values.size))
      val exchange = ShuffleExchangeExec(KeyedPartitioning(Seq(expr), values), leaf)
      ShuffleQueryStageExec(id, exchange, exchange)
    }
    def join(rightKeys: Seq[InternalRow]): SortMergeJoinExec =
      SortMergeJoinExec(Seq(exprA), Seq(exprB), FullOuter, None,
        stage(exprA, 0, keys), stage(exprB, 1, rightKeys))

    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
      def check(rightKeys: Seq[InternalRow], expectPush: Boolean): Unit = {
        val appender = new LogAppender("storage partition alignment")
        withLogAppender(appender, loggerNames = Seq(classOf[EnsureRequirements].getName),
            level = Some(Level.INFO)) {
          val planned = EnsureRequirements.apply(join(rightKeys))
          assert(ValidateRequirements.validate(planned))
          assert(groupPartitionsNodes(planned).nonEmpty == expectPush)
        }
        val pushLogged = appender.loggingEvents.exists(_.getMessage.getFormattedMessage
          .contains("Pushing common partition values for storage-partitioned join"))
        assert(pushLogged == expectPush)
      }
      check(keys, expectPush = false)
      check(keys :+ InternalRow(3), expectPush = true)
    }
  }

  test("SPARK-41471: shuffle right side when" +
    " spark.sql.sources.v2.bucketing.shuffle.enabled is true") {
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {

      val a1 = AttributeReference("a1", IntegerType)()

      val partitionKeys = Seq(50, 51, 52).map(v => InternalRow.fromSeq(Seq(v)))
      val plan1 = new DummySparkPlanWithBatchScanChild(
        outputPartitioning = KeyedPartitioning(identity(a1) :: Nil, partitionKeys))
      val plan2 = DummySparkPlan(outputPartitioning = SinglePartition)

      val smjExec = ShuffledHashJoinExec(
        a1 :: Nil, a1 :: Nil, Inner, BuildRight, None, plan1, plan2)
      EnsureRequirements.apply(smjExec) match {
        case ShuffledHashJoinExec(_, _, _, _, _,
        DummySparkPlan(_, _, left: KeyedPartitioning, _, _),
        ShuffleExchangeExec(shuffled: KeyedPartitioning,
        DummySparkPlan(_, _, SinglePartition, _, _), _, _, _), _) =>
          assert(left.expressions == a1 :: Nil)
          assert(shuffled.expressions == a1 :: Nil)
          assert(partitionKeys == shuffled.partitionKeys.map(_.row))
        case other => fail(other.toString)
      }
    }
  }

  test("SPARK-59199: mergeAndDedupPartitions filters partitions per join type") {
    def partitioning(values: Int*): KeyedPartitioning =
      KeyedPartitioning(Seq(exprA), values.map(v => InternalRow(v)))
    val left = partitioning(1, 2, 3)
    val right = partitioning(2, 3, 4)
    val intersected = partitioning(2, 3).partitionKeys
    val union = partitioning(1, 2, 3, 4).partitionKeys
    def merge(joinType: JoinType, filterPartitions: Boolean): Seq[InternalRow] =
      EnsureRequirements.mergeAndDedupPartitions(
        left.partitionKeys, right.partitionKeys, joinType, left.keyOrdering,
        filterPartitions).map(_.row)

    val expected = Seq(
      Inner -> intersected,
      Cross -> intersected,
      LeftSemi -> intersected,
      LeftOuter -> left.partitionKeys,
      LeftAnti -> left.partitionKeys,
      LeftSingle -> left.partitionKeys,
      ExistenceJoin(exprA) -> left.partitionKeys,
      RightOuter -> right.partitionKeys,
      FullOuter -> union)

    expected.foreach { case (joinType, keys) =>
      assert(merge(joinType, filterPartitions = true) === keys.map(_.row), joinType)
      assert(merge(joinType, filterPartitions = false) === union.map(_.row), joinType)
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
          SortExec(_, _, ShuffleExchangeExec(p1: HashPartitioning, _, _, _, _), _),
          SortExec(_, _, ShuffleExchangeExec(p2: HashPartitioning, _, _, _, _), _), _) =>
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
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _),
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _), _) =>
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
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _),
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
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _),
          SortExec(_, _, ShuffleExchangeExec(_: HashPartitioning, _, _, _, _), _), _) =>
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
          SortExec(_, _, ShuffleExchangeExec(p1: HashPartitioning, _, _, _, _), _),
          SortExec(_, _, ShuffleExchangeExec(p2: HashPartitioning, _, _, _, _), _), _) =>
          // Both sides should be shuffled because partition keys not in join keys
          assert(p1.numPartitions == 10)
          assert(p2.numPartitions == 10)
          assert(p1.expressions == Seq(exprC))
          assert(p2.expressions == Seq(exprD))
        case other => fail(s"Expected shuffles on both sides due to key mismatch, but got: $other")
      }
    }
  }

  def years(expr: Expression): TransformExpression = {
    TransformExpression(YearsFunction, Seq(expr))
  }

  def days(expr: Expression): TransformExpression = {
    TransformExpression(DaysFunction, Seq(expr))
  }

  /** A `years` that declares the `INT` it is applied to here, so that Spark can evaluate it. */
  private object IntYearsFunction extends ScalarFunction[Int] {
    override def inputTypes(): Array[DataType] = Array(IntegerType)
    override def resultType(): DataType = IntegerType
    override def name(): String = "years"
    override def canonicalName(): String = name()
    override def produceResult(input: InternalRow): Int = input.getInt(0)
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
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(id, t2), keys),
        KeyedPartitioning(Seq(id, t1), keys))))
    val unpartitioned = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))

    // The coarse member covers only `id`. With the co-partition key requirement on, it cannot
    // serve at all. With it off, it can, and only the ranking keeps it from being picked. The
    // placement is the same either way.
    Seq("true", "false").foreach { requireAll =>
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> requireAll) {
        val smj = SortMergeJoinExec(Seq(id, t1), Seq(id, t1), Inner, None, keyed, unpartitioned)
        val planned = EnsureRequirements.apply(smj).asInstanceOf[SortMergeJoinExec]

        // The keyed side needs no grouping node at all: the member covering both join keys is
        // already the child's layout, so its spec reports no projection. Picking the coarse
        // member instead would project onto `id` alone and insert a node carrying `Some(Seq(0))`.
        assert(groupPartitionsNodes(planned.left).isEmpty,
          s"requireAll = $requireAll: the member covering both join keys is already the layout")
        // And the shuffled side lands on that same member. Reading the collection instead would
        // take whichever member came first and could put the two sides on different key sets.
        val shuffles = planned.right.collect { case s: ShuffleExchangeExec => s }
        assert(shuffles.map(_.outputPartitioning.numPartitions) === Seq(3),
          s"requireAll = $requireAll: the re-shuffled side must land on the same member")
      }
    }
  }

  private class DummySparkPlanWithBatchScanChild(outputPartitioning: Partitioning)
    extends DummySparkPlan(
      children = Seq(BatchScanExec(Seq.empty, null, Seq.empty, table = null)),
      outputPartitioning = outputPartitioning,
      requiredChildDistribution = Seq(UnspecifiedDistribution),
      requiredChildOrdering = Seq(Seq.empty)
    )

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
      outputPartitioning = KeyedPartitioning(Seq(nL, iL), leftKeys))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(iR, nR), rightKeys))

    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    // A cogroup requires `ClusteredDistribution` on both children but is not a `ShuffledJoin`, so
    // `checkKeyGroupCompatible` declines and both children go through the per-child branch that
    // pushes the positions down. Unlike the Scala `CoGroupExec`, whose key comes from an
    // `AppendColumns` no `KeyedPartitioning` satisfies, the Pandas one groups on real columns, so
    // both sides stay keyed.
    val cogroup = FlatMapCoGroupsInPandasExec(
      Seq(iL), Seq(iR), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val result = EnsureRequirements.apply(cogroup)

      assert(result.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "the sides are co-partitioned on the cogroup key")
      assert(groupPartitionsNodes(result).map(_.joinKeyPositions) ===
        Seq(Some(Seq(1)), Some(Seq(0))),
        "the positions pushed into a child must index into that child's own expressions")
      assert(result.children.map(_.outputPartitioning).forall {
        case k: KeyedPartitioning => k.expressions == Seq(iL) || k.expressions == Seq(iR)
        case _ => false
      }, "each side must end up grouped on its own cogroup key")
    }
  }

  test("SPARK-59688: a cogroup does not pair two key spaces as they stand") {
    val idL = AttributeReference("idL", LongType)()
    val idR = AttributeReference("idR", LongType)()
    // `flip_low_bit` permutes its key space, so the two sides report the same key list, [0, 1],
    // while a key stands for different rows on each. A cogroup has no reduce branch:
    // `checkKeyGroupCompatible` declines for anything that is not a `ShuffledJoin`, so
    // `pickCoPartitionTarget` pairs the children on `isCompatibleWith` alone. Reading that pair as
    // it stands would hand the user's function rows that do not belong together, and unlike a join
    // there is no equi-predicate to drop them again.
    val keys = Seq(InternalRow(0L), InternalRow(1L))
    val left = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(idL), keys))
    val right = DummySparkPlan(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(FlipLowBitFunction, Seq(idR))), keys))
    assert(left.outputPartitioning.satisfies(ClusteredDistribution(Seq(idL))) &&
      right.outputPartitioning.satisfies(ClusteredDistribution(Seq(idR))),
      "test setup: each side answers its own clustering, so only the pairing is in question")

    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val cogroup = FlatMapCoGroupsInPandasExec(
      Seq(idL), Seq(idR), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val result = EnsureRequirements.apply(cogroup)
      val shuffles = result.collect { case s: ShuffleExchangeExec => s }
      assert(shuffles.size == 1,
        s"one side must be laid out on the other rather than read as it stands:\n$result")
      // Which side, and onto what: the transform side is the one laid out, on the identity side's
      // keys, so the answer is not merely "something was shuffled".
      assert(shuffles.head.outputPartitioning match {
        case k: KeyedPartitioning => k.expressions == Seq(idR) && k.numPartitions == keys.size
        case _ => false
      }, s"the transform side must be laid out on the identity side's keys, got " +
        s"${shuffles.head.outputPartitioning}\n$result")
      assert(EnsureRequirements.apply(result) == result, "and the rule must be idempotent")

      // Positive control: this path still pairs a side with one that holds the same key space, so
      // the refusal above is the two key spaces' doing rather than the pairing always failing.
      val sameSpace = cogroup.copy(left = DummySparkPlan(outputPartitioning = KeyedPartitioning(
        Seq(TransformExpression(FlipLowBitFunction, Seq(idL))), keys)))
      assert(EnsureRequirements.apply(sameSpace).collect {
        case s: ShuffleExchangeExec => s
      }.isEmpty, "two sides holding one key space must still be read as they stand")
    }
  }

  test("SPARK-60522: a cogroup over a transform Spark cannot evaluate still pairs as it stands") {
    // `pickCoPartitionTarget` decides both which layout the other children are shuffled onto and
    // which a child is read against as it stands. Only the first evaluates the transform, so a
    // transform Spark cannot evaluate is refused only for that. A cogroup has only this path,
    // since `checkKeyGroupCompatible` declines for anything that is not a `ShuffledJoin`. So two
    // sides on the same such transform and keys, which nothing has to evaluate, keep their
    // layout, while a plain side is not shuffled onto it.
    val nonScalar = NonScalarBucketFunction
    val idL = AttributeReference("idL", LongType)()
    val idR = AttributeReference("idR", LongType)()
    val keys = Seq(InternalRow(0), InternalRow(1), InternalRow(2), InternalRow(3))
    val left = DummySparkPlan(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(nonScalar, Seq(idL), Some(4))), keys))
    val right = DummySparkPlan(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(nonScalar, Seq(idR), Some(4))), keys))
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val cogroup = FlatMapCoGroupsInPandasExec(Seq(idL), Seq(idR), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)

    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      assert(EnsureRequirements.apply(cogroup).collect {
        case s: ShuffleExchangeExec => s
      }.isEmpty, "the two sides are read as they stand")
      val plain = cogroup.copy(right = DummySparkPlan(outputPartitioning = UnknownPartitioning(0)))
      assert(!EnsureRequirements.apply(plain).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }.exists(_.isInstanceOf[KeyedPartitioning]), "a plain side is not shuffled onto it")
      // A sort-merge join over the same children is paired by `checkKeyGroupCompatible` first.
      val join = SortMergeJoinExec(Seq(idL), Seq(idR), Inner, None, left, right)
      assert(EnsureRequirements.apply(join).collect {
        case s: ShuffleExchangeExec => s
      }.isEmpty, "a join still pairs them as they stand")
    }
  }

  test("SPARK-60522: a layout Spark cannot evaluate does not lower the shuffle parallelism") {
    // Only a member that can serve as the layout keeps its child from being re-shuffled, so the
    // parallelism guard treats a keyed side whose transform Spark cannot evaluate, and which the
    // other side does not pair with, as one to re-shuffle. With both sides re-shuffled, an existing
    // shuffle with fewer partitions than `spark.sql.shuffle.partitions` is not the layout.
    val nonScalar = NonScalarBucketFunction
    val idL = AttributeReference("idL", LongType)()
    val idR = AttributeReference("idR", LongType)()
    val left = DummySparkPlan(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(nonScalar, Seq(idL), Some(4))), (0 until 4).map(InternalRow(_))))
    val right = ShuffleExchangeExec(HashPartitioning(Seq(idR), 5), DummySparkPlan())
    val join = SortMergeJoinExec(Seq(idL), Seq(idR), Inner, None, left, right)
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "200") {
      val partitionings = EnsureRequirements.apply(join).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }
      assert(partitionings.size == 2 && partitionings.forall {
        case h: HashPartitioning => h.numPartitions == 200
        case _ => false
      }, s"both sides at spark.sql.shuffle.partitions, got $partitionings")
    }
  }

  test("SPARK-60027: a cogroup shuffled onto a decimal bucket places a key of more precision") {
    // A cogroup that does not coerce its keys, e.g. a Pandas or Arrow cogroup, can shuffle a side
    // keyed on a `DECIMAL(12,2)` onto a bucket over a `DECIMAL(10,2)` column. The function gets
    // the `Decimal` itself and reads its unscaled digits, as Iceberg's does, so each row lands
    // where the keyed side put its value.
    val decimalBucket = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, DecimalType(10, 2))
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "bucket"
      def invoke(numBuckets: Int, value: Decimal): Int =
        Math.floorMod(value.toJavaBigDecimal.unscaledValue.hashCode, numBuckets)
    }
    val cL = AttributeReference("cL", DecimalType(10, 2))()
    val cR = AttributeReference("cR", DecimalType(12, 2))()
    val left = DummySparkPlan(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(decimalBucket, Seq(cL), Some(4))), (0 until 4).map(InternalRow(_))))
    val right = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val cogroup = FlatMapCoGroupsInPandasExec(Seq(cL), Seq(cR), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val keyed = EnsureRequirements.apply(cogroup).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }.collect { case k: KeyedPartitioning => k }
      assert(keyed.size == 1, "the right side is shuffled onto the bucket layout")
      val placed = BindReferences.bindReference(keyed.head.expressions.head, Seq(cR))
      Seq("123.45", "0.07", "-9.99").foreach { v =>
        val stored = TransformExpression(decimalBucket,
          Seq(Literal(Decimal(BigDecimal(v), 10, 2), DecimalType(10, 2))), Some(4))
        assert(placed.eval(InternalRow(Decimal(BigDecimal(v), 12, 2))) ==
          stored.eval(InternalRow.empty), v)
      }
    }
  }

  test("SPARK-60813: a cogroup places a key stored as the layout's column by its bytes") {
    // A cogroup pairs its groups by comparing key rows, so a key stored as the layout's column is
    // goes to the function by storage (`TransformExpression.storedKey`), even where a datetime
    // value of its type would be read differently, and lands where the keyed side put the same
    // bytes, as the hash shuffle pairs them, with the keyed side on either side, and on an
    // executor too, which resolves the call of a deserialized copy again.
    def readAs(declared: DataType): ScalarFunction[Int] = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, declared)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "bucket"
      override def produceResult(input: InternalRow): Int =
        Math.floorMod(input.get(1, declared).hashCode, input.getInt(0))
    }
    def values(dataType: DataType): Seq[Any] = dataType match {
      case TimestampType | TimestampNTZType => Seq(0L, 7L, -3L, 1000L)
      case _: TimeType => Seq(7L, 3600000000001L, 86399999999999L)
      case _: DayTimeIntervalType => Seq(7L, -1L, 90061123456L)
      case _: YearMonthIntervalType => Seq(14, 7, -25)
      case _: TimestampNTZNanosType =>
        Seq(TimestampNanosVal.fromParts(3600123456L, 789.toShort),
          TimestampNanosVal.fromParts(-1L, 5.toShort))
      case StructType(Array(field)) => values(field.dataType).map(InternalRow(_))
    }
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    // (the column's type, the layout's function, the key's type)
    Seq[(DataType, ScalarFunction[Int], DataType)](
      // The test catalog's `bucket`, which declares the `BIGINT` both are held as.
      (TimestampType, BucketFunction, TimeType(9)),
      // A function declaring the column's own type, as Iceberg's `bucket` does.
      (TimestampType, readAs(TimestampType), TimestampNTZType),
      (TimestampNTZType, readAs(TimestampNTZType), TimestampType),
      (TimestampType, readAs(TimestampType), TimeType(9)),
      (TimestampType, readAs(TimestampType), DayTimeIntervalType()),
      (TimeType(6), readAs(TimeType(6)), TimeType(9)),
      (DayTimeIntervalType(0, 1), readAs(DayTimeIntervalType(0, 1)), DayTimeIntervalType()),
      (TimestampNTZNanosType(7), readAs(TimestampNTZNanosType(7)), TimestampNTZNanosType(9)),
      (DateType, readAs(DateType), YearMonthIntervalType()),
      // A datetime member is compared by storage too.
      (new StructType().add("t", TimestampType), readAs(new StructType().add("t", TimestampType)),
        new StructType().add("t", TimeType(9)))
    ).foreach { case (columnType, function, keyType) =>
      Seq(true, false).foreach { keyedLeft =>
        val name = s"a $keyType key onto a $columnType column, keyed on the " +
          (if (keyedLeft) "left" else "right")
        val cL = AttributeReference("cL", columnType)()
        val cR = AttributeReference("cR", keyType)()
        val layout = TransformExpression(function, Seq(cL), Some(4))
        val keyedPlan = DummySparkPlan(outputPartitioning =
          KeyedPartitioning(Seq(layout), (0 until 4).map(InternalRow(_))))
        val plainPlan = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
        val output = AttributeReference("value", IntegerType)() :: Nil
        val cogroup = if (keyedLeft) {
          FlatMapCoGroupsInPandasExec(Seq(cL), Seq(cR), pythonUdf, output, keyedPlan, plainPlan)
        } else {
          FlatMapCoGroupsInPandasExec(Seq(cR), Seq(cL), pythonUdf, output, plainPlan, keyedPlan)
        }
        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
          val keyed = EnsureRequirements.apply(cogroup).collect {
            case s: ShuffleExchangeExec => s.outputPartitioning
          }.collect { case k: KeyedPartitioning => k }
          assert(keyed.size == 1, s"$name: the other side is shuffled onto the bucket layout")
          val placed = BindReferences.bindReference(keyed.head.expressions.head, Seq(cR))
          val serializer = new JavaSerializer(new SparkConf()).newInstance()
          val onExecutor = serializer.deserialize[Expression](serializer.serialize(placed))
          val stored = BindReferences.bindReference(layout: Expression, Seq(cL))
          values(keyType).foreach { v =>
            assert(placed.eval(InternalRow(v)) == stored.eval(InternalRow(v)), s"$name: $v")
            assert(onExecutor.eval(InternalRow(v)) == stored.eval(InternalRow(v)),
              s"$name, on an executor: $v")
          }
        }
      }
    }
  }

  test("SPARK-60813: a join side shuffled onto a transform equals the layout over its key") {
    // A join's key has the column's type, so the transform rebuilt over it is not marked and
    // equals the layout's over that key, which e.g. `UnionExec` compares to keep a layout.
    val l = AttributeReference("l", LongType)()
    val r = AttributeReference("r", LongType)()
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val left = new DummySparkPlanWithBatchScanChild(outputPartitioning =
        KeyedPartitioning(Seq(bucket(4, l)), (0 until 4).map(InternalRow(_))))
      val right = DummySparkPlan(outputPartitioning = SinglePartition)
      val join = SortMergeJoinExec(l :: Nil, r :: Nil, Inner, None, left, right)
      val shuffled = EnsureRequirements.apply(join).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }.collect { case k: KeyedPartitioning => k }
      assert(shuffled.size == 1, shuffled)
      assert(shuffled.head.expressions.head.semanticEquals(bucket(4, r)), shuffled.head)
    }
  }

  test("SPARK-61812: a cogroup places a decimal key of more precision, keyed on either side") {
    // A key of more precision than the layout's `DECIMAL(10,2)` column, also as a user-defined type
    // over it, is placed by the digits the keyed side's are (`TransformExpression.storedKey`),
    // whichever side of the cogroup is keyed. The function reads its argument from the row, since
    // a magic `invoke` cannot take a user-defined type (see SPARK-60027's test for that).
    class DecimalUDT extends UserDefinedType[Decimal] {
      override def sqlType: DataType = DecimalType(12, 2)
      override def serialize(obj: Decimal): Any = obj
      override def deserialize(datum: Any): Decimal = datum.asInstanceOf[Decimal]
      override def userClass: Class[Decimal] = classOf[Decimal]
    }
    val decimalBucket = DecimalBucketFunction(DecimalType(10, 2))
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    for (keyType <- Seq(DecimalType(12, 2), new DecimalUDT); keyedLeft <- Seq(true, false)) {
      val side = if (keyedLeft) "left" else "right"
      val name = s"a ${keyType.simpleString} key, keyed on the $side"
      val column = AttributeReference("column", DecimalType(10, 2))()
      val key = AttributeReference("key", keyType)()
      val keyedPlan = DummySparkPlan(outputPartitioning = KeyedPartitioning(
        Seq(TransformExpression(decimalBucket, Seq(column), Some(4))),
        (0 until 4).map(InternalRow(_))))
      val plainPlan = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
      val output = AttributeReference("value", IntegerType)() :: Nil
      val cogroup = if (keyedLeft) {
        FlatMapCoGroupsInPandasExec(Seq(column), Seq(key), pythonUdf, output, keyedPlan, plainPlan)
      } else {
        FlatMapCoGroupsInPandasExec(Seq(key), Seq(column), pythonUdf, output, plainPlan, keyedPlan)
      }
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
        val keyed = EnsureRequirements.apply(cogroup).collect {
          case s: ShuffleExchangeExec => s.outputPartitioning
        }.collect { case k: KeyedPartitioning => k }
        assert(keyed.size == 1, s"$name: the other side is shuffled onto the bucket layout")
        val placed = BindReferences.bindReference(keyed.head.expressions.head, Seq(key))
        Seq("123.45", "0.07", "-9.99").foreach { v =>
          val stored = TransformExpression(decimalBucket,
            Seq(Literal(Decimal(BigDecimal(v), 10, 2), DecimalType(10, 2))), Some(4))
          assert(placed.eval(InternalRow(Decimal(BigDecimal(v), 12, 2))) ==
            stored.eval(InternalRow.empty), s"$name: $v")
        }
      }
    }
  }

  test("SPARK-61812: a join shuffles both sides, not onto a layout declaring a narrower decimal") {
    // A function declaring a narrower decimal than its column would get values the write path's
    // cast turns into `NULL` or a failure, so Spark does not evaluate it: both sides shuffle, with
    // the layout on either side. One declaring the column's own or a wider decimal keeps the
    // layout. Two sides on the same layout evaluate nothing, so they keep it whatever it declares.
    val l = AttributeReference("l", DecimalType(12, 2))()
    val r = AttributeReference("r", DecimalType(12, 2))()
    def keyed(declared: DecimalType, key: Attribute): SparkPlan =
      new DummySparkPlanWithBatchScanChild(outputPartitioning = KeyedPartitioning(
        Seq(TransformExpression(DecimalBucketFunction(declared), Seq(key), Some(4))),
        (0 until 4).map(InternalRow(_))))
    def shuffles(left: SparkPlan, right: SparkPlan): Seq[Partitioning] =
      EnsureRequirements.apply(SortMergeJoinExec(l :: Nil, r :: Nil, Inner, None, left, right))
        .collect { case s: ShuffleExchangeExec => s.outputPartitioning }
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      val declarations =
        Seq(DecimalType(10, 2) -> false, DecimalType(12, 2) -> true, DecimalType(20, 2) -> true)
      for ((declared, keepsLayout) <- declarations; keyedLeft <- Seq(true, false)) {
        val name = s"$declared, keyed on the ${if (keyedLeft) "left" else "right"}"
        val other = DummySparkPlan(outputPartitioning = SinglePartition)
        val planned = if (keyedLeft) {
          shuffles(keyed(declared, l), other)
        } else {
          shuffles(other, keyed(declared, r))
        }
        if (keepsLayout) {
          assert(planned.size == 1 && planned.head.isInstanceOf[KeyedPartitioning],
            s"$name: $planned")
        } else {
          assert(planned.size == 2 && planned.forall(_.isInstanceOf[HashPartitioning]),
            s"$name: $planned")
        }
      }
      val sameLayout = shuffles(keyed(DecimalType(10, 2), l), keyed(DecimalType(10, 2), r))
      assert(sameLayout.isEmpty, s"two sides on one layout: $sameLayout")
    }
  }

  test("SPARK-61812: a cogroup checks its keys against a layout Spark cannot evaluate too") {
    // Spark does not shuffle a cogroup side onto a layout it cannot evaluate, e.g. one whose
    // function declares a narrower decimal than its column, or a decimal of another scale. The
    // sides take the hash shuffle, where a key stored as the column is pairs. A key stored
    // otherwise, e.g. a `DECIMAL(20,2)` or a `BIGINT` against a `DECIMAL(12,2)` column, would
    // pair its groups wrongly there, as onto the layout, so it fails while planning, with the
    // layout on either side. With `spark.sql.sources.v2.bucketing.shuffle.enabled` off no layout
    // is in the decision, and such a cogroup is SPARK-60782's.
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    // A typed cogroup's keys can be of other types too, e.g. over Spark Connect (SPARK-60782).
    def typedCoGroup(leftKey: Attribute, rightKey: Attribute, left: SparkPlan,
        right: SparkPlan): SparkPlan = CoGroupExec(
      (_: Any, _: Iterator[Any], _: Iterator[Any]) => Iterator.empty, Literal(0), Literal(0),
      Literal(0), Seq(leftKey), Seq(rightKey), left.output, right.output, Nil, Nil,
      AttributeReference("obj", ObjectType(classOf[Object]))(), left, right)
    def plan(declared: DecimalType, keyType: DataType, keyedLeft: Boolean,
        typed: Boolean = false): SparkPlan = {
      val column = AttributeReference("column", DecimalType(12, 2))()
      val key = AttributeReference("key", keyType)()
      val keyed = DummySparkPlan(outputPartitioning = KeyedPartitioning(
        Seq(TransformExpression(DecimalBucketFunction(declared), Seq(column), Some(4))),
        (0 until 4).map(InternalRow(_))))
      val plain = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
      val output = AttributeReference("value", IntegerType)() :: Nil
      EnsureRequirements.apply((typed, keyedLeft) match {
        case (true, true) => typedCoGroup(column, key, keyed, plain)
        case (true, false) => typedCoGroup(key, column, plain, keyed)
        case (false, true) =>
          FlatMapCoGroupsInPandasExec(Seq(column), Seq(key), pythonUdf, output, keyed, plain)
        case (false, false) =>
          FlatMapCoGroupsInPandasExec(Seq(key), Seq(column), pythonUdf, output, plain, keyed)
      })
    }
    for (declared <- Seq(DecimalType(10, 2), DecimalType(12, 3)); keyedLeft <- Seq(true, false)) {
      val side = s"declaring $declared, keyed on the ${if (keyedLeft) "left" else "right"}"
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
        Seq(DecimalType(12, 2), DecimalType(15, 2)).foreach { keyType =>
          val shuffles = plan(declared, keyType, keyedLeft).collect {
            case s: ShuffleExchangeExec => s.outputPartitioning
          }
          assert(shuffles.size == 2 && shuffles.forall(_.isInstanceOf[HashPartitioning]),
            s"a $keyType key, $side: $shuffles")
        }
        for (keyType <- Seq(DecimalType(20, 2), LongType); typed <- Seq(false, true)) {
          val e = intercept[SparkException](plan(declared, keyType, keyedLeft, typed))
          assert(e.getCondition == "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH",
            s"a $keyType key, $side${if (typed) ", typed" else ""}: $e")
        }
      }
    }
  }

  test("SPARK-61812: a key of one user-defined type class with the column's is placed") {
    // Two instances of one user-defined type are equal whatever their `sqlType`. A key of one over
    // a `DECIMAL(12,2)`, onto a column of one over a `DECIMAL(10,2)`, is of another stored type, so
    // the transform rebuilt over it is marked, and takes it by its digits, as for a plain
    // `DECIMAL(12,2)` key, for a cogroup and a join alike. Such keys stored otherwise, e.g. over a
    // `DECIMAL(20,2)`, compare as equal types in the key check, as in a join's condition, and are
    // left to SPARK-60782.
    class DecimalUDT(underlying: DecimalType) extends UserDefinedType[Decimal] {
      override def sqlType: DataType = underlying
      override def serialize(obj: Decimal): Any = obj
      override def deserialize(datum: Any): Decimal = datum.asInstanceOf[Decimal]
      override def userClass: Class[Decimal] = classOf[Decimal]
    }
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val column = AttributeReference("column", new DecimalUDT(DecimalType(10, 2)))()
    val key = AttributeReference("key", new DecimalUDT(DecimalType(12, 2)))()
    val keyed = DummySparkPlan(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(DecimalBucketFunction(DecimalType(10, 2)), Seq(column), Some(4))),
      (0 until 4).map(InternalRow(_))))
    val plain = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
    val output = AttributeReference("value", IntegerType)() :: Nil
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      Seq(
        "a cogroup" -> EnsureRequirements.apply(
          FlatMapCoGroupsInPandasExec(Seq(column), Seq(key), pythonUdf, output, keyed, plain)),
        "a join" -> EnsureRequirements.apply(
          SortMergeJoinExec(Seq(column), Seq(key), Inner, None, keyed, plain))
      ).foreach { case (name, planned) =>
        val keyedShuffles = planned.collect { case s: ShuffleExchangeExec => s.outputPartitioning }
          .collect { case k: KeyedPartitioning => k }
        assert(keyedShuffles.size == 1, s"$name: $planned")
        val placed = keyedShuffles.head.expressions.head.asInstanceOf[TransformExpression]
        assert(placed.storedKey, s"$name: $placed")
      }
      // A join or a cogroup stacked on a join whose shuffled side was marked: the marked
      // transform is the template, and a key stored as its column is stays marked.
      val k = AttributeReference("k", new DecimalUDT(DecimalType(12, 2)))()
      val m = AttributeReference("m", new DecimalUDT(DecimalType(12, 2)))()
      val inner = SortMergeJoinExec(Seq(column), Seq(k), Inner, None, keyed, plain)
      Seq(
        SortMergeJoinExec(Seq(k), Seq(m), Inner, None, inner, plain),
        FlatMapCoGroupsInPandasExec(Seq(k), Seq(m), pythonUdf, output, inner, plain)
      ).foreach { stacked =>
        val placed = EnsureRequirements.apply(stacked).collect {
          case s: ShuffleExchangeExec => s.outputPartitioning
        }.collect {
          case p: KeyedPartitioning => p.expressions.head.asInstanceOf[TransformExpression]
        }
        assert(placed.size == 2 && placed.forall(_.storedKey), stacked)
      }
      // A join's keys compare as equal types, so the key check takes one over a `DECIMAL(20,2)`.
      val wider = AttributeReference("wider", new DecimalUDT(DecimalType(20, 2)))()
      EnsureRequirements.apply(
        SortMergeJoinExec(Seq(column), Seq(wider), Inner, None, keyed, plain))
    }
  }

  test("SPARK-61812: a cogroup takes a key stored as a sibling layout's column by its bytes") {
    // A `BINARY` key against a string column, a nanosecond timestamp with a time zone against one
    // without, or a `VOID` key, all null, against a column whose null is its null bit alone, is
    // stored, hashed and ordered alike in a key row, so the hash shuffle pairs its groups, and the
    // key check against a sibling layout takes it: where the layout is outranked by a hash layout,
    // where Spark cannot evaluate it, and where it would be picked, which places no such key, since
    // the function is handed no value whose physical type differs from the declared one's other
    // than by a decimal's precision. A string of a collation without binary equality is stored
    // otherwise, and so is a `VOID` against a `DECIMAL(20,2)`, whose null keeps a payload, so
    // their key rows are other bytes, which `CoGroupedIterator` asserts never order as equal: they
    // fail while planning.
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    def bucket(declared: DataType): ScalarFunction[Int] = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, declared)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    def plan(columnType: DataType, keyType: DataType, declared: DataType,
        outranked: Boolean): SparkPlan = {
      val column = AttributeReference("column", columnType)()
      val key = AttributeReference("key", keyType)()
      val keyed = DummySparkPlan(outputPartitioning = KeyedPartitioning(
        Seq(TransformExpression(bucket(declared), Seq(column), Some(16))),
        (0 until 16).map(InternalRow(_))))
      val other = DummySparkPlan(outputPartitioning =
        if (outranked) HashPartitioning(Seq(key), 200) else UnknownPartitioning(0))
      EnsureRequirements.apply(FlatMapCoGroupsInPandasExec(Seq(column), Seq(key), pythonUdf,
        AttributeReference("value", IntegerType)() :: Nil, keyed, other))
    }
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      Seq[(DataType, DataType)](
        (StringType, BinaryType),
        (TimestampNTZNanosType(9), TimestampLTZNanosType(9)),
        (IntegerType, NullType),
        (StringType, NullType)
      ).foreach { case (columnType, keyType) =>
        // (the layout, the type its function declares, whether a hash layout outranks it)
        Seq(
          ("outranked", columnType, true),
          ("unevaluable", BooleanType, false),
          ("unevaluable and outranked", BooleanType, true),
          ("picked", columnType, false)
        ).foreach { case (layout, declared, outranked) =>
          val name = s"a $keyType key against a $columnType column, $layout"
          val shuffles = plan(columnType, keyType, declared, outranked).collect {
            case s: ShuffleExchangeExec => s.outputPartitioning
          }
          assert(shuffles.nonEmpty && shuffles.forall(_.isInstanceOf[HashPartitioning]),
            s"$name: $shuffles")
        }
      }
      Seq(
        StringType -> StringType("UTF8_LCASE"),
        DecimalType(20, 2) -> NullType
      ).foreach { case (columnType, keyType) =>
        val e = intercept[SparkException](
          plan(columnType, keyType, columnType, outranked = true))
        assert(e.getCondition == "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH", s"$keyType: $e")
      }
    }
  }

  test("SPARK-61812: a cogroup key of a user-defined type over the column's type is not placed") {
    // A key of a user-defined type over an `INT` against an `INT` column is stored as the column
    // is, so the transform rebuilt over it is not marked. A magic `invoke(int, int)` cannot take
    // the type's `Object`, so the layout is not picked for it, and both sides take the hash
    // shuffle, where the key pairs, rather than failing while planning onto the layout.
    class IntUDT extends UserDefinedType[Integer] {
      override def sqlType: DataType = IntegerType
      override def serialize(obj: Integer): Any = obj
      override def deserialize(datum: Any): Integer = datum.asInstanceOf[Integer]
      override def userClass: Class[Integer] = classOf[Integer]
    }
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val column = AttributeReference("column", IntegerType)()
    val key = AttributeReference("key", new IntUDT)()
    val keyed = DummySparkPlan(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(IntBucketFunction, Seq(column), Some(4))),
      (0 until 4).map(InternalRow(_))))
    val plain = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      val shuffles = EnsureRequirements.apply(FlatMapCoGroupsInPandasExec(Seq(column), Seq(key),
        pythonUdf, AttributeReference("value", IntegerType)() :: Nil, keyed, plain)).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }
      assert(shuffles.size == 2 && shuffles.forall(_.isInstanceOf[HashPartitioning]), shuffles)
    }
  }

  test("SPARK-61812: a cogroup checks its keys against an identity layout too") {
    // A child shuffled onto an identity layout is placed by looking its key up among the layout's
    // partition keys, compared at the key's own type, so a key stored otherwise than the column,
    // e.g. a `BIGINT` against `DECIMAL(12,2)` partition keys, would fail a task, or a
    // `DECIMAL(20,2)` pair its groups wrongly. Such a key fails while planning, naming the
    // transform `identity`, as at a transform position. A key stored as the column is, e.g. a
    // `DECIMAL(15,2)`, is shuffled onto the layout. One stored as the column is only by its
    // bytes, a `BINARY` against a string or a `VOID`, is not read as the column's values, so the
    // layout is not picked for it, and both sides take the hash shuffle, where it pairs.
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val column = AttributeReference("column", DecimalType(12, 2))()
    val keyed = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(column),
      (1 to 4).map(i => InternalRow(Decimal(BigDecimal(i), 12, 2)))))
    def plan(keyType: DataType): SparkPlan = {
      val key = AttributeReference("key", keyType)()
      EnsureRequirements.apply(FlatMapCoGroupsInPandasExec(Seq(column), Seq(key), pythonUdf,
        AttributeReference("value", IntegerType)() :: Nil, keyed,
        DummySparkPlan(outputPartitioning = UnknownPartitioning(0))))
    }
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      Seq(LongType -> "\"BIGINT\"", DecimalType(20, 2) -> "\"DECIMAL(20,2)\"").foreach {
        case (keyType, typeName) =>
          checkError(
            exception = intercept[SparkException](plan(keyType)),
            condition = "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH",
            parameters = Map(
              "transform" -> "identity",
              "columnType" -> "\"DECIMAL(12,2)\"",
              "inputTypes" -> "(\"DECIMAL(12,2)\")",
              "key" -> "\"key\"",
              "keyType" -> typeName))
      }
      val shuffles = plan(DecimalType(15, 2)).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }
      assert(shuffles.size == 1 && shuffles.head.isInstanceOf[KeyedPartitioning], shuffles)
      Seq[(DataType, InternalRow, DataType)](
        (StringType, InternalRow(UTF8String.fromString("a")), BinaryType),
        (IntegerType, InternalRow(1), NullType)
      ).foreach { case (columnType, partitionKey, keyType) =>
        val c = AttributeReference("c", columnType)()
        val k = AttributeReference("k", keyType)()
        val planned = EnsureRequirements.apply(FlatMapCoGroupsInPandasExec(Seq(c), Seq(k),
          pythonUdf, AttributeReference("value", IntegerType)() :: Nil,
          DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(c), Seq(partitionKey))),
          DummySparkPlan(outputPartitioning = UnknownPartitioning(0))))
        val bytesAlike = planned.collect { case s: ShuffleExchangeExec => s.outputPartitioning }
        assert(bytesAlike.size == 2 && bytesAlike.forall(_.isInstanceOf[HashPartitioning]),
          s"a $keyType key against a $columnType column: $bytesAlike")
      }
      // Two datetime types of one physical type are read alike, so a `TIME` key is shuffled onto
      // a `TIMESTAMP` identity layout, as it is placed by its storage at a transform position.
      val ts = AttributeReference("ts", TimestampType)()
      val time = AttributeReference("time", TimeType(6))()
      val kept = EnsureRequirements.apply(FlatMapCoGroupsInPandasExec(Seq(ts), Seq(time),
        pythonUdf, AttributeReference("value", IntegerType)() :: Nil,
        DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(ts), Seq(InternalRow(1L)))),
        DummySparkPlan(outputPartitioning = UnknownPartitioning(0)))).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }
      assert(kept.size == 1 && kept.head.isInstanceOf[KeyedPartitioning], kept)
    }
  }

  test("SPARK-61812: a repeated cogroup key is checked at every identity position") {
    // A column at two cluster positions: the child is placed by the key at the first, which is
    // stored as the column is, but the cogroup compares the whole key rows, so the key at the
    // second, a `BIGINT` against `DECIMAL(12,2)` partition keys, fails while planning too.
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val column = AttributeReference("column", DecimalType(12, 2))()
    val keyed = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(column),
      (1 to 4).map(i => InternalRow(Decimal(BigDecimal(i), 12, 2)))))
    val k1 = AttributeReference("k1", DecimalType(15, 2))()
    val k2 = AttributeReference("k2", LongType)()
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      val e = intercept[SparkException](EnsureRequirements.apply(FlatMapCoGroupsInPandasExec(
        Seq(column, column), Seq(k1, k2), pythonUdf,
        AttributeReference("value", IntegerType)() :: Nil, keyed,
        DummySparkPlan(outputPartitioning = UnknownPartitioning(0)))))
      assert(e.getCondition == "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH", e)
      assert(e.getMessageParameters.get("keyType") == "\"BIGINT\"", e.getMessageParameters)
    }
  }

  test("SPARK-61812: the target choice resolves no call again over a key of the column's type") {
    // Choosing the layout to shuffle the children onto asks whether Spark can evaluate it over
    // each shuffled child's keys. Over a key of the column's type, that is the reported
    // transform's own answer, which it keeps, so a planning pass after the first resolves the
    // connector's function no more, which `inputTypes()` is asked at.
    val resolutions = new java.util.concurrent.atomic.AtomicInteger()
    val function = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = {
        resolutions.incrementAndGet()
        Array(IntegerType, IntegerType)
      }
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    def keyed(column: Attribute): SparkPlan = DummySparkPlan(outputPartitioning =
      KeyedPartitioning(Seq(TransformExpression(function, Seq(column), Some(4))),
        (0 until 4).map(InternalRow(_))))
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val output = AttributeReference("value", IntegerType)() :: Nil
    val left = keyed(a)
    Seq(
      "a cogroup on one layout" -> FlatMapCoGroupsInPandasExec(Seq(a), Seq(b), pythonUdf,
        output, left, keyed(b)),
      "a cogroup whose layout is outranked" -> FlatMapCoGroupsInPandasExec(Seq(a), Seq(b),
        pythonUdf, output, left,
        DummySparkPlan(outputPartitioning = HashPartitioning(Seq(b), 200))),
      "a join whose layout is outranked" -> SortMergeJoinExec(Seq(a), Seq(b), Inner, None, left,
        DummySparkPlan(outputPartitioning = HashPartitioning(Seq(b), 200)))
    ).foreach { case (name, plan) =>
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
        EnsureRequirements.apply(plan)
        val before = resolutions.get()
        (1 to 5).foreach(_ => EnsureRequirements.apply(plan))
        assert(resolutions.get() == before, s"$name: ${resolutions.get() - before}")
      }
    }
  }

  test("SPARK-61812: a join shuffles both sides where a key's nested decimal has more digits") {
    // Two keys an equi-join pairs can differ in a nested decimal's precision: one user-defined
    // type class over two structs, or two structs over one user-defined type class over two
    // decimals. The bucket layout's function would be handed the key's nested decimal, of more
    // digits than it declares, which it cannot take even by storage, so that layout cannot serve,
    // and both sides take the hash shuffle, as for any layout Spark cannot evaluate.
    class StructUDT(underlying: StructType) extends UserDefinedType[Any] {
      override def sqlType: DataType = underlying
      override def serialize(obj: Any): Any = obj
      override def deserialize(datum: Any): Any = datum
      override def userClass: Class[Any] = classOf[Any]
    }
    class DecimalUDT(underlying: DecimalType) extends UserDefinedType[Decimal] {
      override def sqlType: DataType = underlying
      override def serialize(obj: Decimal): Any = obj
      override def deserialize(datum: Any): Decimal = datum.asInstanceOf[Decimal]
      override def userClass: Class[Decimal] = classOf[Decimal]
    }
    def struct(dataType: DataType): StructType = new StructType().add("d", dataType)
    def bucket(declared: DataType): ScalarFunction[Int] = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, declared)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      Seq[(DataType, DataType)](
        (new StructUDT(struct(DecimalType(10, 2))), new StructUDT(struct(DecimalType(12, 2)))),
        (struct(new DecimalUDT(DecimalType(10, 2))), struct(new DecimalUDT(DecimalType(12, 2))))
      ).foreach { case (columnType, keyType) =>
        val column = AttributeReference("column", columnType)()
        val key = AttributeReference("key", keyType)()
        val keyed = new DummySparkPlanWithBatchScanChild(outputPartitioning = KeyedPartitioning(
          Seq(TransformExpression(bucket(columnType), Seq(column), Some(4))),
          (0 until 4).map(InternalRow(_))))
        val plain = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
        Seq(
          SortMergeJoinExec(Seq(column), Seq(key), Inner, None, keyed, plain),
          SortMergeJoinExec(Seq(key), Seq(column), Inner, None, plain, keyed)
        ).foreach { join =>
          val shuffles = EnsureRequirements.apply(join).collect {
            case s: ShuffleExchangeExec => s.outputPartitioning
          }
          assert(shuffles.size == 2 && shuffles.forall(_.isInstanceOf[HashPartitioning]),
            s"a $keyType key against a $columnType column: $shuffles")
        }
      }
    }
  }

  test("SPARK-60027: a cogroup key Spark cannot place fails while planning, or is hash-shuffled") {
    // A cogroup that does not coerce its keys, e.g. a Pandas or Arrow cogroup (SPARK-60782), can
    // have another key stored otherwise than the layout's column: a `BIGINT` against a function
    // declaring `INT`, or a string of another collation, which master paired wrongly, an `INT`
    // widened to a `BIGINT` column's declared type, which master failed on in a task, or a
    // `DECIMAL(20,2)`, stored as bytes, against a `DECIMAL(10,2)` column, stored as a `long`. The
    // cogroup compares the key rows, and falling back to a hash shuffle would pair such groups
    // wrongly too, so it fails, while planning, with an error that names the key and its type. The
    // storage check needs no call, and the call over a key it takes is asked quietly, so nothing is
    // logged about the transform first. A key stored as the column is but that the function cannot
    // take even by storage, a nested decimal of more precision than declared, leaves the layout
    // unpicked, so both sides take the hash shuffle, where such a key pairs or fails, as over any
    // layout Spark cannot evaluate, and nothing is logged either. A key stored otherwise fails over
    // a layout Spark cannot evaluate too, see SPARK-61812's test.
    def bucket(valueType: DataType): ScalarFunction[Int] = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, valueType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    def plan(columnType: DataType, keyType: DataType): SparkPlan = {
      val cL = AttributeReference("cL", columnType)()
      val cR = AttributeReference("cR", keyType)()
      val left = DummySparkPlan(outputPartitioning = KeyedPartitioning(
        Seq(TransformExpression(bucket(columnType), Seq(cL), Some(4))),
        (0 until 4).map(InternalRow(_))))
      val right = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
      FlatMapCoGroupsInPandasExec(Seq(cL), Seq(cR), pythonUdf,
        AttributeReference("value", IntegerType)() :: Nil, left, right)
    }
    def withNothingLogged(body: => Unit): Unit = {
      val appender = new LogAppender("a cogroup key the layout cannot place")
      withLogAppender(appender, loggerNames = Seq(classOf[TransformExpression].getName),
          level = Some(Level.INFO)) {
        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true")(body)
      }
      assert(appender.loggingEvents.isEmpty,
        appender.loggingEvents.map(_.getMessage.getFormattedMessage))
    }
    // (the column's type, the key's, as the error names them)
    Seq(
      (IntegerType, LongType, "\"INT\"", "\"BIGINT\""),
      (StringType, StringType("UTF8_LCASE"), "\"STRING\"", "\"STRING COLLATE UTF8_LCASE\""),
      (LongType, IntegerType, "\"BIGINT\"", "\"INT\""),
      (DecimalType(10, 2), DecimalType(20, 2), "\"DECIMAL(10,2)\"", "\"DECIMAL(20,2)\"")
    ).foreach { case (columnType, keyType, declared, key) =>
      val cogroup = plan(columnType, keyType)
      withNothingLogged {
        checkError(
          exception = intercept[SparkException](EnsureRequirements.apply(cogroup)),
          condition = "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH",
          parameters = Map(
            "transform" -> "bucket(4)",
            "columnType" -> declared,
            "inputTypes" -> ("(\"INT\", " + declared + ")"),
            "key" -> "\"cR\"",
            "keyType" -> key))
      }
    }
    val nested = plan(ArrayType(DecimalType(10, 2)), ArrayType(DecimalType(12, 2)))
    withNothingLogged {
      val shuffles = EnsureRequirements.apply(nested).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }
      assert(shuffles.size == 2 && shuffles.forall(_.isInstanceOf[HashPartitioning]), shuffles)
    }
  }

  test("SPARK-60027: the key type error names the cogroup key that does not match") {
    // A column at two cluster positions: the layout's transform is rebuilt over the key at the
    // first, `x`, which matches, and the error names the one that does not, `y`.
    val intBucket = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket"
      override def canonicalName(): String = "bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    val c = AttributeReference("c", IntegerType)()
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", LongType)()
    val left = DummySparkPlan(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(intBucket, Seq(c), Some(4))), (0 until 4).map(InternalRow(_))))
    val right = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val cogroup = FlatMapCoGroupsInPandasExec(Seq(c, c), Seq(x, y), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val e = intercept[SparkException](EnsureRequirements.apply(cogroup))
      checkError(
        exception = e,
        condition = "STORAGE_PARTITION_JOIN_KEY_TYPE_MISMATCH",
        parameters = Map(
          "transform" -> "bucket(4)",
          "columnType" -> "\"INT\"",
          "inputTypes" -> "(\"INT\", \"INT\")",
          "key" -> "\"y\"",
          "keyType" -> "\"BIGINT\""))
      // The message says what is wrong whichever layout is picked, as the check asks it of every
      // sibling layout, not only of one a child is shuffled onto.
      assert(e.getMessage.contains("The key \"y\" of type \"BIGINT\" of a co-partitioned " +
        "child does not match the column of type \"INT\" of another child's storage " +
        "partitioning, partitioned by the transform bucket(4), which declares the input types " +
        "(\"INT\", \"INT\"), so their groups can pair wrongly however the children are " +
        "shuffled."), e.getMessage)
    }
  }

  test("SPARK-60522: a cogroup picks among a child's layouts by what Spark can evaluate") {
    // The left child offers two layouts: a `bucket` Spark cannot evaluate, listed first so that
    // ranking alone would pick it, and its own column. A child that pairs with the first as it
    // stands evaluates nothing, so it keeps it. A child that pairs with neither is shuffled, and
    // only onto the one Spark can evaluate.
    val nonScalar = NonScalarBucketFunction
    // Over `INT` columns, so that both layouts hold `INT` keys, as a collection's members must.
    val idL = AttributeReference("idL", IntegerType)()
    val idR = AttributeReference("idR", IntegerType)()
    val keys = (0 until 4).map(InternalRow(_))
    val left = DummySparkPlan(outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
      KeyedPartitioning(Seq(TransformExpression(nonScalar, Seq(idL), Some(4))), keys),
      KeyedPartitioning(Seq(idL), keys))))
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    def cogroup(right: SparkPlan): FlatMapCoGroupsInPandasExec =
      FlatMapCoGroupsInPandasExec(Seq(idL), Seq(idR), pythonUdf,
        AttributeReference("value", IntegerType)() :: Nil, left, right)

    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val sameBucket = DummySparkPlan(outputPartitioning = KeyedPartitioning(
        Seq(TransformExpression(nonScalar, Seq(idR), Some(4))), keys))
      assert(EnsureRequirements.apply(cogroup(sameBucket)).collect {
        case s: ShuffleExchangeExec => s
      }.isEmpty, "paired with the layout Spark cannot evaluate as it stands")

      val plain = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
      val shuffled = EnsureRequirements.apply(cogroup(plain)).collect {
        case s: ShuffleExchangeExec => s.outputPartitioning
      }
      assert(shuffled.size == 1 && (shuffled.head match {
        case k: KeyedPartitioning => k.expressions == Seq(idR)
        case _ => false
      }), s"shuffled onto the column, the layout Spark can evaluate, got $shuffled")
    }
  }

  test("SPARK-59971: a cogroup runs on a keyed side only if it covers every cogroup key") {
    val idL = AttributeReference("idL", IntegerType)()
    val tL = AttributeReference("tL", IntegerType)()
    val idR = AttributeReference("idR", IntegerType)()
    val tR = AttributeReference("tR", IntegerType)()
    // The cogroup is on `(id, t)`, and the left side is partitioned by `id` alone.
    val left = new DummySparkPlanWithBatchScanChild(outputPartitioning =
      KeyedPartitioning(Seq(idL), Seq(InternalRow(1), InternalRow(2), InternalRow(3))))
    val right = DummySparkPlan(outputPartitioning = UnknownPartitioning(0))
    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)
    val cogroup = FlatMapCoGroupsInPandasExec(
      Seq(idL, tL), Seq(idR, tR), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)

    Seq(true, false).foreach { requireAll =>
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> requireAll.toString) {
        val shuffles = EnsureRequirements.apply(cogroup).collect {
          case s: ShuffleExchangeExec => s.outputPartitioning match {
            case h: HashPartitioning => ("hash", h.expressions)
            case k: KeyedPartitioning => ("keyed", k.expressions)
            case p => (p.toString, Nil)
          }
        }
        val expected = if (requireAll) {
          // `id` alone does not cover `t`, so both sides are shuffled on all the cogroup keys.
          Seq(("hash", Seq(idL, tL)), ("hash", Seq(idR, tR)))
        } else {
          // Without the requirement, only the right side is shuffled, onto the left side's keys.
          Seq(("keyed", Seq(idR)))
        }
        assert(shuffles === expected, s"requireAll = $requireAll")
      }
    }
  }

  test("SPARK-59256: a collection is ranked on its best member, not on whichever came first") {
    val id = AttributeReference("id", IntegerType)()
    val t1 = AttributeReference("t1", IntegerType)()
    val t2 = AttributeReference("t2", IntegerType)()
    // Clustering on (id, t1). The collection's first member matches `id` only and keeps two
    // partitions, the second covers both positions and keeps five. Reading the first member's
    // count ranks this child at 2 and loses to the hashed child's 3, even though the member the
    // shuffle would actually be built from offers 5.
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(1, 3),
      InternalRow(2, 1), InternalRow(2, 2))
    val keyed = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(id, t2), keys),
        KeyedPartitioning(Seq(id, t1), keys))))
    val hashed = DummySparkPlan(outputPartitioning = HashPartitioning(Seq(id, t1), 3))
    val distribution = ClusteredDistribution(Seq(id, t1))

    // The coarse member covers only `id`. With the co-partition key requirement on, it cannot
    // serve at all. With it off, it can, and only the ranking keeps it from deciding. The
    // placement is the same either way.
    Seq("true", "false").foreach { requireAll =>
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> requireAll) {
        // Pin the premise, ordered: the coarse member really is the one a head read would take.
        val memberPartitions = keyed.outputPartitioning.createShuffleSpec(distribution)
          .flatten.map(_.numPartitions)
        assert(memberPartitions === Seq(2, 5))

        val parent = DummySparkPlan(
          children = Seq(keyed, hashed),
          requiredChildDistribution = Seq(distribution, distribution),
          requiredChildOrdering = Seq(Nil, Nil))
        val planned = EnsureRequirements.apply(parent)
        assert(planned.children.head.collect { case s: ShuffleExchangeExec => s }.isEmpty,
          s"requireAll = $requireAll: the keyed side wins the ranking, so it is not re-shuffled")
        val shuffles = planned.children(1).collect { case s: ShuffleExchangeExec => s }
        assert(shuffles.map(_.outputPartitioning.numPartitions) === Seq(5),
          s"requireAll = $requireAll: the hashed side lands on the keyed side's finest member")
      }
    }
  }

  test("SPARK-59256: the join is planned on a member pair, not on each side's first member") {
    val aL = AttributeReference("aL", IntegerType)()
    val bL = AttributeReference("bL", IntegerType)()
    val cL = AttributeReference("cL", IntegerType)()
    val aR = AttributeReference("aR", IntegerType)()
    val bR = AttributeReference("bR", IntegerType)()
    val cR = AttributeReference("cR", IntegerType)()
    // The join keys are wider than the partitioning arity, so a member can satisfy the distribution
    // without covering every join key.
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1), InternalRow(2, 2))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(aL, bL), keys),
        KeyedPartitioning(Seq(aL, cL), keys))))
    // The b-member and the c-member are in the opposite order here.
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(aR, cR), keys),
        KeyedPartitioning(Seq(aR, bR), keys))))

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val smj = SortMergeJoinExec(
        Seq(aL, bL, cL), Seq(aR, bR, cR), Inner, None, left, right)
      val planned = EnsureRequirements.apply(smj)

      // Taking each side's first member pairs (aL, bL) with (aR, cR), which meet only on `a`.
      // With the subset permission the pair is planned, projected onto `a`, so it needs a grouping
      // node on each side but no shuffle. `v2BucketingShuffleEnabled` is left off on purpose: a
      // keyed spec cannot be a shuffle reference without it. Pairing finds (aL, bL) with
      // (aR, bR), co-partitioned as they stand, so neither side moves, and only the second
      // assertion below tells the two pairs apart.
      assert(planned.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "the paired members are co-partitioned, so neither side is shuffled")
      assert(groupPartitionsNodes(planned).isEmpty,
        "the fine pair is co-partitioned as they stand, so no grouping node is needed; the " +
          "first-member pair would need one")
    }
  }

  test("SPARK-59256: the finest agreeing pair wins, not the first one") {
    val aL = AttributeReference("aL", IntegerType)()
    val bL = AttributeReference("bL", IntegerType)()
    val zL = AttributeReference("zL", IntegerType)()
    val aR = AttributeReference("aR", IntegerType)()
    val bR = AttributeReference("bR", IntegerType)()
    val wR = AttributeReference("wR", IntegerType)()
    // Each side leads with a member whose second expression is not a join key, so it projects onto
    // `a` alone, and follows with one covering both. Both pairings agree on the keys, so the choice
    // is the ranking's: the coarse pair leaves 2 partitions a side, the fine one 4 and 2.
    val leftKeys =
      Seq(InternalRow(1, 10), InternalRow(1, 11), InternalRow(2, 20), InternalRow(2, 21))
    val rightKeys = Seq(InternalRow(1, 10), InternalRow(2, 20))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(aL, zL), leftKeys),
        KeyedPartitioning(Seq(aL, bL), leftKeys))))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(aR, wR), rightKeys),
        KeyedPartitioning(Seq(aR, bR), rightKeys))))

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val smj = SortMergeJoinExec(Seq(aL, bL), Seq(aR, bR), Inner, None, left, right)
      val planned = EnsureRequirements.apply(smj)

      assert(planned.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "both pairings agree on the keys, so neither side is shuffled either way")
      // The fine pair's members are each their child's own layout, so no projection is reported and
      // the nodes only align to the merged keys. Taking the first agreeing pair instead groups both
      // sides on `a` alone, i.e. positions `Some(Seq(0))`.
      assert(groupPartitionsNodes(planned).map(_.joinKeyPositions) === Seq(None, None),
        "the join must be planned on the pair that keeps the most partitions")
    }
  }

  test("SPARK-59256: a tie goes to the pair the children already report") {
    val aL = AttributeReference("aL", IntegerType)()
    val bL = AttributeReference("bL", IntegerType)()
    val zL = AttributeReference("zL", IntegerType)()
    val aR = AttributeReference("aR", IntegerType)()
    val bR = AttributeReference("bR", IntegerType)()
    val wR = AttributeReference("wR", IntegerType)()
    // As in the test above, each side leads with a member whose second expression is not a join
    // key. Here the key it drops is functionally determined by the one it keeps, so the coarse
    // member projects onto as many groups as the identity member has and the ranking cannot
    // separate the two pairings. Only the identity pair is co-partitioned as it stands.
    val keys = Seq(InternalRow(1, 10), InternalRow(2, 20))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(aL, zL), keys),
        KeyedPartitioning(Seq(aL, bL), keys))))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(aR, wR), keys),
        KeyedPartitioning(Seq(aR, bR), keys))))

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      // Pin the premise, ordered: the coarse member comes first and offers the same parallelism, so
      // the rank is a tie and enumeration order would decide it.
      val memberPartitions = left.outputPartitioning
        .createShuffleSpec(ClusteredDistribution(Seq(aL, bL))).flatten.map(_.numPartitions)
      assert(memberPartitions === Seq(2, 2))

      val smj = SortMergeJoinExec(Seq(aL, bL), Seq(aR, bR), Inner, None, left, right)
      val planned = EnsureRequirements.apply(smj)

      assert(planned.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "both pairings agree on the keys, so neither side is shuffled either way")
      // Taking the coarse pair groups both sides on `a` alone, which drops `b` from the keys the
      // identity member still declares.
      assert(groupPartitionsNodes(planned).isEmpty,
        "the identity pair is co-partitioned as it stands, so nothing is inserted")
    }
  }

  test("SPARK-59256: a filtered one-sided join is ranked on the side whose keys survive") {
    val p = AttributeReference("p", IntegerType)()
    val q = AttributeReference("q", IntegerType)()
    val zL = AttributeReference("zL", IntegerType)()
    val wL = AttributeReference("wL", IntegerType)()
    val u = AttributeReference("u", IntegerType)()
    val v = AttributeReference("v", IntegerType)()
    val zR = AttributeReference("zR", IntegerType)()
    val wR = AttributeReference("wR", IntegerType)()
    // Each side offers a member covering the join keys at positions 0 and 1 and one covering them
    // at 0 and 2, so all four pairings agree on the keys and only the ranking separates them. The
    // key rows make the two projections differ: 4 and 6 groups on the left, 8 and 4 on the right.
    val leftKeys = Seq(
      InternalRow(1, 1, 1), InternalRow(1, 1, 2), InternalRow(1, 2, 3),
      InternalRow(2, 1, 4), InternalRow(2, 2, 5), InternalRow(2, 2, 6))
    val rightKeys = Seq(
      InternalRow(1, 1, 1), InternalRow(1, 2, 1), InternalRow(1, 3, 2), InternalRow(1, 4, 2),
      InternalRow(2, 1, 1), InternalRow(2, 2, 1), InternalRow(2, 3, 2), InternalRow(2, 4, 2))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(p, q, wL), leftKeys),
        KeyedPartitioning(Seq(p, zL, q), leftKeys))))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(u, zR, v), rightKeys),
        KeyedPartitioning(Seq(u, v, wR), rightKeys))))

    withSQLConf(
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      // A `LeftOuter` join under partition filtering keeps the left's keys and drops the right's,
      // so the right's count says nothing about what the join gets. Ranking on the larger of the
      // two takes the left's 4-group member, because the right member it pairs with offers 8.
      val leftOuter = SortMergeJoinExec(Seq(p, q), Seq(u, v), LeftOuter, None, left, right)
      val plannedLeft = EnsureRequirements.apply(leftOuter)
      assert(plannedLeft.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "every pairing agrees on the keys, so neither side is shuffled whichever one wins")
      assert(groupPartitionsNodes(plannedLeft).map(_.expectedKeyCount) ===
        Seq(Some(6), Some(6)),
        "the join runs on the surviving side's best member, not on the dropped side's")

      // The mirror image. `RightOuter` keeps the right's keys, and there the right's 8-group member
      // wins even though the left member it pairs with offers only 3.
      val rightOuter = SortMergeJoinExec(Seq(p, q), Seq(u, v), RightOuter, None, left, right)
      val plannedRight = EnsureRequirements.apply(rightOuter)
      assert(plannedRight.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "and neither side is shuffled here either")
      assert(groupPartitionsNodes(plannedRight).map(_.expectedKeyCount) ===
        Seq(Some(8), Some(8)),
        "the surviving side is the right one now, so its best member decides")
    }
  }

  test("SPARK-59256: the pairing reaches a default configuration through a key position swap") {
    val xL = AttributeReference("xL", IntegerType)()
    val yL = AttributeReference("yL", IntegerType)()
    val aR = AttributeReference("aR", IntegerType)()
    val bR = AttributeReference("bR", IntegerType)()
    // What a projection over a table partitioned by two transforms of one column produces. For
    // `SELECT c AS x, c AS y`, `AliasAwareOutputExpression.projectKeyedPartitionings` offers both
    // aliases at both positions and cross-products them, and the co-partition key requirement,
    // on by default, keeps the two members that name both attributes. They agree on the function
    // at each position, as anything the default config can build must, and differ only in which
    // attribute sits where. That is enough for `areKeysCompatible` to accept one and refuse the
    // other, and the refused one comes first.
    val leftKeys = Seq(InternalRow(1, 10), InternalRow(2, 20))
    val rightKeys = Seq(InternalRow(1, 10), InternalRow(3, 30))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(days(yL), years(xL)), leftKeys),
        KeyedPartitioning(Seq(days(xL), years(yL)), leftKeys))))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(days(aR), years(bR)), rightKeys))

    // `pushPartValues` stays at its default (on), which is all the push branch needs.
    def assertPairingPushesKeys(expected: Int, clue: String): Unit = {
      val smj = SortMergeJoinExec(Seq(xL, yL), Seq(aR, bR), Inner, None, left, right)
      val planned = EnsureRequirements.apply(smj)

      // Without the pairing, the left's first member is taken and its `days(yL)` is matched
      // against `days(aR)`, which names the other join key, so the join declines and both sides
      // are shuffled onto the default partitioning.
      assert(planned.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "the second member pairs with the other side, so neither side is shuffled")
      assert(groupPartitionsNodes(planned).map(_.expectedKeyCount) ===
        Seq(Some(expected), Some(expected)), clue)
    }

    // The unset arm is what pins the shipped default: an explicit true would keep passing if
    // `createWithDefault(true)` were reverted. It pushes the intersection of the two key sets;
    // the pinned-off rollback arm pushes their union.
    assertPairingPushesKeys(1, "the unset default pushes the intersection of the key sets")
    withSQLConf(SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "false") {
      assertPairingPushesKeys(3, "filtering off pushes the union of the key sets")
    }
  }

  test("SPARK-59256: no agreeing pair leaves the join alone however many members each side has") {
    val aL = AttributeReference("aL", IntegerType)()
    val bL = AttributeReference("bL", IntegerType)()
    val aR = AttributeReference("aR", IntegerType)()
    val bR = AttributeReference("bR", IntegerType)()
    // The two sides differ in arity, which `areKeysCompatible` refuses whatever the keys are, so
    // none of the four pairs agrees and the fallback reports each side's first member. A negative
    // pin: it holds with the per-side pick too, which is the point - the fallback must not start
    // claiming a co-partitioning the old code did not claim.
    val oneKeys = Seq(InternalRow(1), InternalRow(2))
    val twoKeys = Seq(InternalRow(1, 10), InternalRow(2, 20))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(aL), oneKeys),
        KeyedPartitioning(Seq(bL), oneKeys))))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(aR, bR), twoKeys),
        KeyedPartitioning(Seq(bR, aR), twoKeys))))

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val smj = SortMergeJoinExec(Seq(aL, bL), Seq(aR, bR), Inner, None, left, right)
      val planned = EnsureRequirements.apply(smj)

      // The shuffle is what pins this, not the absence of grouping nodes: a fallback that wrongly
      // claimed compatibility would return the children untouched and skip the push branch, so
      // there would be no grouping node either way.
      assert(planned.collect { case s: ShuffleExchangeExec => s }.nonEmpty,
        "no pair agrees, so the join is not planned as storage-partitioned")
      assert(groupPartitionsNodes(planned).isEmpty, "and nothing is grouped")
    }
  }

  test("SPARK-58968: a grouped KeyedPartitioning must still honour requiredNumPartitions") {
    val exprKey = AttributeReference("k", IntegerType)()
    // A grouped KeyedPartitioning with three distinct keys and three partitions.
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(exprKey), Seq(InternalRow(1), InternalRow(2), InternalRow(3))))
    // `requiredNumPartitions` is a hard requirement - `Partitioning.satisfies` refuses to satisfy a
    // distribution whose partition count differs, and neither `keysSatisfy` nor
    // `satisfies0` checks it on its own. A stateful streaming operator asks for this shape
    // through `StatefulOperatorPartitioning.getCompatibleDistribution`.
    val parent = parentRequiring(
      child,
      ClusteredDistribution(Seq(exprKey), requiredNumPartitions = Some(5)))

    val newChild = EnsureRequirements.apply(parent).children.head
    assert(newChild.isInstanceOf[ShuffleExchangeExec],
      s"expected a shuffle to reach 5 partitions, got ${newChild.getClass.getSimpleName}")
    assert(newChild.outputPartitioning.numPartitions == 5)
  }

  test("SPARK-58968: a KeyedPartitioning with no partition expressions is kept as it is") {
    // No in-tree producer builds one. The scan gates on `supportsExpressions`, and the projecting
    // and grouping nodes derive their expressions from an existing partitioning. But the guard
    // that keeps such a member is what stops it from falling to the shuffle branch, where
    // `UnspecifiedDistribution.createPartitioning` throws outright.
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq.empty, Seq(InternalRow(), InternalRow())))
    val parent = parentRequiring(child, UnspecifiedDistribution)

    assert(EnsureRequirements.apply(parent).children.head eq child)
  }

  test("SPARK-58968: a partitioning that covers no cluster key is shuffled, not projected") {
    val exprKey = AttributeReference("k", IntegerType)()
    // Nothing at `KeyedPartitioning` construction requires a partition expression to reference a
    // column. A DSv2 scan cannot report one that does not, because `supportsExpressions` refuses
    // it, but no other producer is held to that, so a reference-free expression is possible here.
    //
    // Such a partitioning has no attributes to check against the cluster keys, which makes
    // `keysSatisfy` vacuously true, and it covers no position to project onto. Projecting to
    // no position at all would put every row on a single partition, so the child has to be
    // shuffled.
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(Literal(1)), Seq(InternalRow(1), InternalRow(2), InternalRow(3))))
    val parent = parentRequiring(child, ClusteredDistribution(Seq(exprKey)))

    val newChild = EnsureRequirements.apply(parent).children.head
    assert(newChild.isInstanceOf[ShuffleExchangeExec],
      s"expected a shuffle, got ${newChild.getClass.getSimpleName}")
    assert(groupPartitionsNodes(newChild).isEmpty)
  }

  test("SPARK-58968: no GroupPartitionsExec when a cluster key is the partition expression " +
      "itself") {
    val exprId = AttributeReference("id", IntegerType)()
    val exprTs = AttributeReference("ts", IntegerType)()
    val transform = years(exprTs)
    // Partitioned by (id, years(ts)) with two partitions sharing id = 1, so projecting to [id]
    // would merge them.
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 3))

    // Both cluster keys are covered, `id` at the reference level and `years(ts)` at the expression
    // level. The partitioning is exactly the clustering, so no projection is needed. Deriving the
    // positions from `KeyedShuffleSpec.keyPositions` alone would look up `years(ts)` by its
    // *reference* `ts`, which is not a cluster key, drop it, and coalesce for nothing. And under
    // `requireAllClusterKeys` the resulting `KeyedPartitioning([id])` would not even satisfy the
    // distribution the node was inserted for.
    Seq(true, false).foreach { requireAllClusterKeys =>
      val child = new DummySparkPlanWithBatchScanChild(
        outputPartitioning = KeyedPartitioning(Seq(exprId, transform), keys))
      val parent = parentRequiring(
        child,
        ClusteredDistribution(Seq(exprId, transform), requireAllClusterKeys))

      withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val newChild = EnsureRequirements.apply(parent).children.head
        // Note: do not interpolate the plan into an assertion message here. `BatchScanExec`'s table
        // is null in this fixture, so rendering the tree throws, and `assert`'s clue is by-value.
        assert(groupPartitionsNodes(newChild).isEmpty,
          s"requireAllClusterKeys=$requireAllClusterKeys: the partitioning already satisfies")
        assert(newChild.outputPartitioning.numPartitions == 3)
      }
    }
  }

  test("SPARK-58968: a transform position is kept when its reference is a cluster key") {
    // `positionsCoveringClusterKeys` keeps a position three ways. The other tests all keep plain
    // attributes, which the expression-level test matches on its own, so this is the one that
    // turns on the reference-level test: `bucket(4, exprA + 1)` is not a cluster key, and neither
    // is its argument `exprA + 1`, but its reference `exprA` is.
    //
    // It is also the shape the soundness argument is about. `keysSatisfy`'s subset branch keeps
    // only a position whose expression is a function of the cluster keys (see
    // `isFunctionOfClusterKeys`), so coalescing on the projected keys cannot separate rows
    // sharing a key.
    //
    // Two of the three buckets carry the same value, so projecting to position 0 merges them,
    // which is what keeps this out of the needs-no-node case.
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(
        Seq(bucket(4, Add(exprA, Literal(1))), exprB),
        Seq(InternalRow(1, 10), InternalRow(1, 20), InternalRow(2, 30))))
    val parent = parentRequiring(child, ClusteredDistribution(Seq(exprA)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      val gpes = groupPartitionsNodes(newChild)
      assert(gpes.map(_.joinKeyPositions) == Seq(Some(Seq(0))),
        "expected a node projecting to the bucket position, whose reference is the cluster key")
      assert(gpes.map(_.groupedPartitions.size) == Seq(2))
    }
  }

  test("SPARK-58968: a non-grouped KeyedPartitioning may still group when the resulting count " +
      "matches requiredNumPartitions") {
    val exprKey = AttributeReference("k", IntegerType)()
    // Three partitions and two distinct keys, so a plain (non-projecting) GroupPartitionsExec
    // produces two, which is exactly what the distribution asks for. The requirement has to be
    // checked against the count the node would produce, not against the count the partitioning has
    // now. Refusing to group here would cost a shuffle for nothing.
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(exprKey), Seq(InternalRow(1), InternalRow(1), InternalRow(2))))
    val parent = parentRequiring(
      child,
      ClusteredDistribution(Seq(exprKey), requiredNumPartitions = Some(2)))

    val newChild = EnsureRequirements.apply(parent).children.head
    assert(groupPartitionsNodes(newChild).size == 1,
      s"expected a GroupPartitionsExec, got ${newChild.getClass.getSimpleName}")
    assert(newChild.collect { case s: ShuffleExchangeExec => s }.isEmpty, "no shuffle needed")
    assert(newChild.outputPartitioning.numPartitions == 2)
  }

  test("SPARK-58968: a single-partition KeyedPartitioning under OrderedDistribution") {
    val exprKey = AttributeReference("k", IntegerType)()
    // One partition, so `partitionKeys.sliding(2)` yields a single window of size one. A
    // `case Seq(k1, k2)` lambda cannot match it and throws `MatchError` at planning time. A v2
    // table whose rows all share one partition value reports exactly this -
    // `DataSourceV2ScanExecBase` has no single-partition short-circuit.
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(exprKey), Seq(InternalRow(1))))
    val parent = parentRequiring(child, OrderedDistribution(Seq(SortOrder(exprKey, Ascending))))

    withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      assert(groupPartitionsNodes(newChild).isEmpty,
        "a single partition is trivially sorted, so no node is needed")
      assert(newChild.outputPartitioning.numPartitions == 1)
    }
  }

  test("SPARK-59671: an ordering spread carries its own reason and serves only the ordering") {
    val exprKey = AttributeReference("k", IntegerType)()
    // The keys arrive out of order for the ascending ordering the operator reads, and key 1 holds
    // two splits. The spread that settles the order keeps the splits, so the layout it reports
    // stays ungrouped, on purpose and for the ordering only.
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(exprKey),
        Seq(InternalRow(2), InternalRow(1), InternalRow(1))))
    val ordering = OrderedDistribution(Seq(SortOrder(exprKey, Ascending)))

    withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true") {
      val newChild = EnsureRequirements.apply(parentRequiring(child, ordering)).children.head
      val groupings = groupPartitionsNodes(newChild)
      assert(groupings.size == 1,
        s"the unsorted keys are spread into order, got ${newChild.getClass.getSimpleName} " +
          s"with ${groupings.size} grouping nodes")
      assert(groupings.head.distributePartitions)
      assert(groupings.head.ungroupingOrigin == Some(SPLIT_FOR_ORDERING))
      val layout = newChild.outputPartitioning.asInstanceOf[KeyedPartitioning]
      assert(!layout.isGrouped)
      assert(layout.partitionKeys.map(_.row.getInt(0)) == Seq(1, 1, 2))
      // The spread serves the ordering it was built for...
      assert(layout.satisfies(ordering))
      // ...and its stamp is no pairing role: the same layout must not serve a clustering.
      assert(!layout.satisfies(ClusteredDistribution(Seq(exprKey))))
    }
  }

  test("SPARK-58968: a projection whose resulting count matches requiredNumPartitions still " +
      "groups") {
    val exprN = AttributeReference("n", IntegerType)()
    val exprI = AttributeReference("i", IntegerType)()
    // Three partitions on (n, i), and projecting to the cluster key [i] leaves two, which is
    // what the distribution asks for. It mirrors the test below, where the projected count misses
    // the requirement and we shuffle. Here it matches and the node is the right answer.
    val keys = Seq(InternalRow(1, 1), InternalRow(2, 1), InternalRow(3, 2))
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(exprN, exprI), keys))
    val parent = parentRequiring(
      child,
      ClusteredDistribution(Seq(exprI), requiredNumPartitions = Some(2)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      assert(groupPartitionsNodes(newChild).map(_.joinKeyPositions) ==
        Seq(Some(Seq(1))), "expected a node projecting to the cluster key [i]")
      assert(newChild.collect { case s: ShuffleExchangeExec => s }.isEmpty, "no shuffle needed")
      assert(newChild.outputPartitioning.numPartitions == 2)
    }
  }

  test("SPARK-58968: requiredNumPartitions is honoured with allowKeysSubsetOfPartitionKeys off") {
    val exprKey = AttributeReference("k", IntegerType)()
    // Three partitions, two distinct keys, so a coalescing node would leave two - one short of the
    // requirement. `master` inserted that node and left the plan with the wrong partition count;
    // this path does not depend on the subset config, which is left at its default here.
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(exprKey), Seq(InternalRow(1), InternalRow(1), InternalRow(2))))
    val parent = parentRequiring(
      child,
      ClusteredDistribution(Seq(exprKey), requiredNumPartitions = Some(3)))

    val newChild = EnsureRequirements.apply(parent).children.head
    assert(newChild.isInstanceOf[ShuffleExchangeExec],
      s"expected a shuffle, got ${newChild.getClass.getSimpleName}")
    assert(newChild.outputPartitioning.numPartitions == 3)
  }

  test("SPARK-58968: a projection that would break requiredNumPartitions falls back to a shuffle") {
    val exprN = AttributeReference("n", IntegerType)()
    val exprI = AttributeReference("i", IntegerType)()
    // Partitioned by (n, i) with three partitions. Projecting to the cluster key [i] leaves two.
    val keys = Seq(InternalRow(1, 1), InternalRow(2, 1), InternalRow(3, 2))
    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(exprN, exprI), keys))
    // The partitioning matches `requiredNumPartitions` as it stands, but it needs a projection to
    // satisfy the clustering, and a `GroupPartitionsExec` derives its count from the keys it is
    // given, so it would produce two partitions and break the requirement the check just passed.
    // A shuffle is the only thing that gets both right.
    val parent = parentRequiring(
      child,
      ClusteredDistribution(Seq(exprI), requiredNumPartitions = Some(3)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      assert(newChild.isInstanceOf[ShuffleExchangeExec],
        s"expected a shuffle, got ${newChild.getClass.getSimpleName}")
      assert(newChild.outputPartitioning.numPartitions == 3)
    }
  }

  test("SPARK-58968: cogroup on a non-leading subset of the partition keys projects to that key") {
    val nL = AttributeReference("nL", IntegerType)()
    val iL = AttributeReference("iL", IntegerType)()
    val nR = AttributeReference("nR", IntegerType)()
    val iR = AttributeReference("iR", IntegerType)()
    // Partition keys are (n, i). Projecting to position 1 (= i, the cogroup key) leaves [1, 2],
    // projecting to position 0 (= n) would leave [1, 2, 3].
    val keys = Seq(InternalRow(1, 1), InternalRow(2, 1), InternalRow(3, 2))

    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(nL, iL), keys))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(nR, iR), keys))

    val pythonUdf = PythonUDF("pyUDF", null,
      StructType(Seq(StructField("value", IntegerType))),
      Seq.empty,
      PythonEvalType.SQL_COGROUPED_MAP_PANDAS_UDF,
      true)

    // FlatMapCoGroupsInPandasExec requires ClusteredDistribution on both children but is not a
    // ShuffledJoin, so the projection must come from the multi-child co-partitioning block, not
    // from an inline GroupPartitionsExec. Otherwise the positions get applied twice and the
    // second application indexes into the unprojected partition expressions.
    val cogroup = FlatMapCoGroupsInPandasExec(
      Seq(iL), Seq(iR), pythonUdf,
      AttributeReference("value", IntegerType)() :: Nil, left, right)

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val result = EnsureRequirements.apply(cogroup)
      val gpes = groupPartitionsNodes(result)
      assert(gpes.map(_.joinKeyPositions) == Seq(Some(Seq(1)), Some(Seq(1))),
        "both sides must be grouped on the cogroup key i, which is at position 1")
      assert(gpes.map(_.groupedPartitions.size) == Seq(2, 2))
      assert(result.children.map(_.outputPartitioning).forall {
        case k: KeyedPartitioning => k.expressions == Seq(iL) || k.expressions == Seq(iR)
        case _ => false
      }, "the reported partitioning must be on the cogroup key")
    }
  }

  test("SPARK-58968: a required count filters the candidates, it does not veto the winner") {
    // Projecting to [a] leaves 2 partitions, to [a, b] leaves 3, and the distribution asks for 2.
    // So only the narrower set can honour the count, and it is the one the containment prune would
    // drop and the ranking would lose. Testing the count on the winner instead, or pruning before
    // filtering, sends the whole child to a shuffle.
    val keys = Seq(
      InternalRow(1, 1, 1), InternalRow(1, 2, 2), InternalRow(2, 2, 3), InternalRow(2, 2, 4))
    val onlyA =
      KeyedPartitioning(Seq(exprA, exprX, exprY), keys).withLayout(_.copy(isGrouped = false))
    val aAndB = onlyA.copy(expressions = Seq(exprA, exprB, exprY))

    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection(Seq(onlyA, aAndB)))
    val parent = parentRequiring(
      child,
      ClusteredDistribution(Seq(exprA, exprB), requiredNumPartitions = Some(2)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      assert(newChild.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "the candidate that honours the required count must not lose to the one that cannot")
      val gpes = groupPartitionsNodes(newChild)
      assert(gpes.map(_.joinKeyPositions) == Seq(Some(Seq(0))))
      assert(gpes.map(_.groupedPartitions.size) == Seq(2))
    }
  }

  test("SPARK-58968: a contained position set never wins, not even on a tie") {
    // The third key column is constant, so projecting to [a] and to [a, b] both leave 3 partitions.
    // `{0}` is contained in `{0, 1}` and is dropped for that reason alone, which settles the tie
    // toward the wider set, the one that still names `b`. Ranking by count alone would take
    // whichever the child reports first.
    val keys = Seq(InternalRow(1, 1, 7), InternalRow(2, 2, 7), InternalRow(3, 3, 7))
    val onlyA =
      KeyedPartitioning(Seq(exprA, exprX, exprY), keys).withLayout(_.copy(isGrouped = false))
    val aAndB = onlyA.copy(expressions = Seq(exprA, exprB, exprY))

    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection(Seq(onlyA, aAndB)))
    val parent = parentRequiring(child, ClusteredDistribution(Seq(exprA, exprB)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      val gpes = groupPartitionsNodes(newChild)
      assert(gpes.map(_.joinKeyPositions) == Seq(Some(Seq(0, 1))),
        "the containing set must win the tie, so that the projection still names b")
      assert(gpes.map(_.groupedPartitions.size) == Seq(3))
    }
  }

  test("SPARK-58968: a narrower projection wins when it leaves more partitions") {
    // The first key column has 4 distinct values, the second and third 3 between them. So the
    // member covering position 0 alone leaves more partitions than the one covering positions 1 and
    // 2, and neither position set contains the other, so coverage would pick the wrong one.
    val keys = Seq(
      InternalRow(1, 9, 9), InternalRow(2, 9, 9), InternalRow(3, 8, 8), InternalRow(4, 7, 7))
    // `isGrouped = false` keeps both members out of the needs-no-node case, so both are candidates
    // and the ranking decides. The wider one comes first, so taking the widest gives positions
    // [1, 2] and 3 partitions instead.
    val onlyB =
      KeyedPartitioning(Seq(exprX, exprB, exprC), keys).withLayout(_.copy(isGrouped = false))
    val onlyA = onlyB.copy(expressions = Seq(exprA, exprY, exprZ))

    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection(Seq(onlyB, onlyA)))
    val parent = parentRequiring(child, ClusteredDistribution(Seq(exprA, exprB, exprC)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      val gpes = groupPartitionsNodes(newChild)
      assert(gpes.map(_.joinKeyPositions) == Seq(Some(Seq(0))),
        "the projection leaving the most partitions must win over the one covering more keys")
      assert(gpes.map(_.groupedPartitions.size) == Seq(4))
    }
  }

  test("SPARK-58968: the candidate covering the most cluster keys wins") {
    // Partition keys are (a, <second key column>, y). Projecting to the first position alone
    // leaves 2 partitions, projecting to the first two leaves 3.
    val keys = Seq(
      InternalRow(1, 1, 1), InternalRow(1, 1, 2), InternalRow(1, 2, 3), InternalRow(2, 2, 4))
    // Two members of one collection name the second key column differently. `x` is not a cluster
    // key and `b` is, so they disagree on how many cluster keys they cover, one against two.
    // Only the wider one keeps partitions that share an `a` but differ in `b` apart, which is why
    // the widest coverage is picked rather than the first member. `copy` keeps the `partitionKeys`
    // reference `PartitioningCollection` requires its members to share.
    val onlyA = KeyedPartitioning(Seq(exprA, exprX, exprY), keys)
    val aAndB = onlyA.copy(expressions = Seq(exprA, exprB, exprY))

    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection(Seq(onlyA, aAndB)))
    val parent = parentRequiring(child, ClusteredDistribution(Seq(exprA, exprB)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      val gpes = groupPartitionsNodes(newChild)
      assert(gpes.map(_.joinKeyPositions) == Seq(Some(Seq(0, 1))),
        "the projection must come from the member covering both cluster keys")
      assert(gpes.map(_.groupedPartitions.size) == Seq(3))
    }
  }

  test("SPARK-58968: the candidate whose projection leaves the most partitions wins") {
    // The first key column has 2 distinct values, the second 3. Both members below cover one
    // cluster key, so the coverage prefilter keeps both and the projected counts decide.
    val keys = Seq(
      InternalRow(1, 5, 1), InternalRow(1, 6, 2), InternalRow(2, 7, 3), InternalRow(2, 7, 4))
    // The member leaving fewer partitions comes first, so taking the first, or the fewest, gives
    // position 0 and 2 partitions instead.
    val onlyA = KeyedPartitioning(Seq(exprA, exprY, exprZ), keys)
    val onlyB = onlyA.copy(expressions = Seq(exprX, exprB, exprZ))

    val child = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = PartitioningCollection(Seq(onlyA, onlyB)))
    val parent = parentRequiring(child, ClusteredDistribution(Seq(exprA, exprB)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val newChild = EnsureRequirements.apply(parent).children.head
      val gpes = groupPartitionsNodes(newChild)
      assert(gpes.map(_.joinKeyPositions) == Seq(Some(Seq(1))),
        "the projection must come from the member leaving the most partitions")
      assert(gpes.map(_.groupedPartitions.size) == Seq(3))
    }
  }

  test("SPARK-58968: equally covering candidates follow the child's own order") {
    // Projecting to either of the first two key columns leaves 2 partitions, so the two members
    // below cover one cluster key each and their projections are equally good. Nothing ranks
    // them. The choice is still visible in the plan, because they project to different keys, so it
    // follows the order the child reports its partitionings in.
    val keys = Seq(
      InternalRow(1, 5, 1), InternalRow(1, 6, 2), InternalRow(2, 5, 3), InternalRow(2, 6, 4))
    val onlyA = KeyedPartitioning(Seq(exprA, exprY, exprZ), keys)
    val onlyB = onlyA.copy(expressions = Seq(exprX, exprB, exprZ))

    Seq(Seq(onlyA, onlyB) -> Seq(0), Seq(onlyB, onlyA) -> Seq(1)).foreach {
      case (members, expectedPositions) =>
        val child = new DummySparkPlanWithBatchScanChild(
          outputPartitioning = PartitioningCollection(members))
        val parent = parentRequiring(child, ClusteredDistribution(Seq(exprA, exprB)))

        withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
          val newChild = EnsureRequirements.apply(parent).children.head
          val gpes = groupPartitionsNodes(newChild)
          assert(gpes.map(_.joinKeyPositions) == Seq(Some(expectedPositions)),
            s"the first of the two equally covering members must win, expected " +
              s"$expectedPositions")
          assert(gpes.map(_.groupedPartitions.size) == Seq(2))
        }
    }
  }

  test("SPARK-56549: tryEnableSortedMerge traversal continues through plain unary nodes") {
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val exprKey = AttributeReference("k", IntegerType)()
      val partitionKeys = Seq(InternalRow(1), InternalRow(2), InternalRow(1))
      val ordering = Seq(SortOrder(exprKey, Ascending))
      val leaf = DummyLeafSafeForKWayMerge(
        outputPartitioning = KeyedPartitioning(Seq(exprKey), partitionKeys),
        outputOrdering = ordering)
      val gpe = GroupPartitionsExec(leaf)

      // Baseline: GPE at root -- at least one alternative has sorted merge enabled.
      assert(EnsureRequirements.tryEnableSortedMerge(gpe).exists(anyGpeEnabled))
      // Plain unary wrapper (e.g. FilterExec): traversal continues and sorted merge is enabled.
      assert(EnsureRequirements.tryEnableSortedMerge(DummyPassthroughUnaryExec(gpe))
        .exists(anyGpeEnabled))
      // Two levels of plain unary wrappers: still enabled.
      assert(EnsureRequirements.tryEnableSortedMerge(
        DummyPassthroughUnaryExec(DummyPassthroughUnaryExec(gpe)))
        .exists(anyGpeEnabled))
    }
  }

  test("SPARK-56549: tryEnableSortedMerge traversal continues through binary nodes that " +
    "propagate ordering from one child (e.g. ShuffledHashJoinExec stream side)") {
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val exprKey = AttributeReference("k", IntegerType)()
      val partitionKeys = Seq(InternalRow(1), InternalRow(2), InternalRow(1))
      val ordering = Seq(SortOrder(exprKey, Ascending))
      val leaf = DummyLeafSafeForKWayMerge(
        outputPartitioning = KeyedPartitioning(Seq(exprKey), partitionKeys),
        outputOrdering = ordering)
      val gpe = GroupPartitionsExec(leaf)
      val otherChild = DummyLeafSafeForKWayMerge()

      // Binary node whose ordering comes from left child (GPE side): sorted merge enabled.
      assert(EnsureRequirements.tryEnableSortedMerge(DummyOrderFromLeftBinaryExec(gpe, otherChild))
        .exists(anyGpeEnabled))
      // Binary node with GPE only on the non-ordering (right) side: the binary node's
      // outputPartitioning = left.outputPartitioning carries no KeyedPartitioning, so the pruning
      // condition stops traversal at the root; no GPE is enabled.
      assert(!EnsureRequirements.tryEnableSortedMerge(DummyOrderFromLeftBinaryExec(otherChild, gpe))
        .exists(anyGpeEnabled))
    }
  }

  test("SPARK-56549: tryEnableSortedMerge traversal through binary nodes with " +
    "PartitioningCollection (KP from both children, e.g. SHJ InnerLike)") {
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val exprKey = AttributeReference("k", IntegerType)()
      val partitionKeys = Seq(InternalRow(1), InternalRow(2), InternalRow(1))
      val ordering = Seq(SortOrder(exprKey, Ascending))
      val leaf = DummyLeafSafeForKWayMerge(
        outputPartitioning = KeyedPartitioning(Seq(exprKey), partitionKeys),
        outputOrdering = ordering)
      val gpe = GroupPartitionsExec(leaf)
      val otherChild = DummyLeafSafeForKWayMerge(
        outputPartitioning = UnknownPartitioning(gpe.outputPartitioning.numPartitions))

      // GPE on ordering (left) side: sorted merge is enabled and the binary's outputOrdering
      // becomes non-empty.
      assert(EnsureRequirements.tryEnableSortedMerge(DummyBothKPBinaryExec(gpe, otherChild))
        .exists(p => anyGpeEnabled(p) && p.outputOrdering.nonEmpty))

      // GPE on non-ordering (right) side: the PartitioningCollection on the binary node includes
      // KP from the right child, so traversal enters the binary and sorted merge IS enabled on the
      // GPE. However, the binary's outputOrdering remains empty: it comes from the left (non-GPE)
      // child. The call site's find correctly rejects all such alternatives.
      assert(EnsureRequirements.tryEnableSortedMerge(DummyBothKPBinaryExec(otherChild, gpe))
        .exists(anyGpeEnabled))
      assert(!EnsureRequirements.tryEnableSortedMerge(DummyBothKPBinaryExec(otherChild, gpe))
        .exists(_.outputOrdering.nonEmpty))
    }
  }

  test("SPARK-56549: tryEnableSortedMerge traversal stops at SortExec and Exchange") {
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val exprKey = AttributeReference("k", IntegerType)()
      val partitionKeys = Seq(InternalRow(1), InternalRow(2), InternalRow(1))
      val ordering = Seq(SortOrder(exprKey, Ascending))
      val leaf = DummyLeafSafeForKWayMerge(
        outputPartitioning = KeyedPartitioning(Seq(exprKey), partitionKeys),
        outputOrdering = ordering)
      val gpe = GroupPartitionsExec(leaf)

      // SortExec: the pruning condition (!isInstanceOf[SortExec]) stops traversal, so the GPE
      // inside is not enabled in any alternative.
      assert(!EnsureRequirements.tryEnableSortedMerge(
        SortExec(ordering, global = false, child = gpe)).exists(anyGpeEnabled))
      // Exchange produces non-KeyedPartitioning output so the hasKeyedPartitioning half of the
      // pruning condition stops traversal; GPE inside is not enabled.
      assert(!EnsureRequirements.tryEnableSortedMerge(DummyExchangeExec(gpe)).exists(anyGpeEnabled))
      // Plain unary wrapper above a SortExec: traversal reaches the wrapper but stops at the
      // SortExec; GPE inside is still not enabled.
      assert(!EnsureRequirements.tryEnableSortedMerge(
        DummyPassthroughUnaryExec(SortExec(ordering, global = false, child = gpe)))
        .exists(anyGpeEnabled))
    }
  }

  test("SPARK-58996: only a local sort is looked through when peeling GroupPartitionsExec") {
    // A global `SortExec` requires `OrderedDistribution`, which a `KeyedPartitioning` can satisfy
    // (behind `spark.sql.sources.v2.bucketing.sorting.enabled`) through a `GroupPartitionsExec`
    // built to emit the partition keys in sorted order. Peeling that node off would destroy the
    // ordering it exists to provide. Only a local sort may be looked through.
    val leaf = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(InternalRow(1), InternalRow(2))))
    val gpe = GroupPartitionsExec(leaf)
    val ordering = Seq(SortOrder(exprA, Ascending))

    // A bare GroupPartitionsExec is peeled off.
    assert(EnsureRequirements.peelGroupPartitions(gpe) === leaf)

    // A local sort is looked through and the GroupPartitionsExec below it is peeled off too.
    val localSort = SortExec(ordering, global = false, gpe)
    assert(EnsureRequirements.peelGroupPartitions(localSort) === leaf)

    // A grouping stacked over another is peeled off with everything below it.
    assert(EnsureRequirements.peelGroupPartitions(GroupPartitionsExec(localSort)) === leaf,
      "a stacked grouping must be peeled off down to the pre-alignment plan")

    // A global sort stops the descent, so the plan comes back untouched.
    val globalSort = SortExec(ordering, global = true, gpe)
    assert(EnsureRequirements.peelGroupPartitions(globalSort) === globalSort,
      "a GroupPartitionsExec below a global sort must never be peeled off")
  }

  test("SPARK-58996: withJoinKeyPositions reuses only a topmost GroupPartitionsExec") {
    // Non-join multi-child operators (a cogroup, say) reach `withJoinKeyPositions`, so it must
    // not descend to a node that may belong to another operator: over anything but a topmost
    // `GroupPartitionsExec` it wraps, leaving the nodes below untouched.
    val leaf = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(InternalRow(1), InternalRow(2))))
    val gpe = GroupPartitionsExec(leaf)
    val ordering = Seq(SortOrder(exprA, Ascending))

    // A topmost GroupPartitionsExec is rewritten in place.
    EnsureRequirements.withJoinKeyPositions(gpe, Seq(0)) match {
      case g: GroupPartitionsExec => assert(g.joinKeyPositions === Some(Seq(0)))
      case other => fail(s"expected a rewritten GroupPartitionsExec, got $other")
    }

    // A GroupPartitionsExec below a local sort is left alone; a new node wraps the sort.
    EnsureRequirements.withJoinKeyPositions(SortExec(ordering, global = false, gpe), Seq(0))
      match {
      case g: GroupPartitionsExec =>
        assert(g.joinKeyPositions === Some(Seq(0)))
        g.child match {
          case SortExec(_, false, childGpe: GroupPartitionsExec, _) =>
            assert(childGpe.joinKeyPositions.isEmpty,
              "the GroupPartitionsExec below the sort must stay untouched")
          case other => fail(s"expected the sort to be wrapped, got $other")
        }
      case other => fail(s"expected a wrapping GroupPartitionsExec, got $other")
    }
  }

  test("SPARK-59289: an aligned grouping is wrapped by withJoinKeyPositions, not rebuilt") {
    // The rebuild reads `g.child` and reproduces a plain grouping, which is neither a merged key
    // count, nor a reducer, nor a replication. So a node carrying one of those is wrapped instead:
    // the positions index what it reports, and that is what the node built over it projects.
    //
    // The rebuild is this change's: the base replaced a node's positions with a `copy`, which
    // re-derives nothing and so had no case to tell apart. A re-run can hand this site an aligned
    // node, and a planner crash would be the wrong answer where a sound plan is available.
    val leaf = DummySparkPlan(outputPartitioning =
      KeyedPartitioning(Seq(exprA, exprB), Seq(InternalRow(1, 1), InternalRow(1, 1))))
    val aligned = GroupPartitionsExec(leaf, expectedPartitionKeys = Some(Seq(
      (InternalRowComparableWrapper(InternalRow(1, 1), Seq(exprA, exprB)), 2))))
    assert(aligned.expectedKeyCount.isDefined, "test setup: this is an aligned node")

    EnsureRequirements.withJoinKeyPositions(aligned, Seq(0)) match {
      case g: GroupPartitionsExec =>
        assert(g.joinKeyPositions === Some(Seq(0)))
        assert(g.child eq aligned, "the aligned node keeps its merge and stays below the new one")
      case other => fail(s"expected a wrapping GroupPartitionsExec, got $other")
    }
  }

  test("SPARK-58996: reusing a GroupPartitionsExec keeps its tags") {
    // Tags are instance state that a `copy` does not carry, so every rewrite must copy them
    // back onto the new node. The join path no longer rewrites a node, it peels the old one off
    // and builds a fresh one, so only the non-join path is left to check.
    val tag = TreeNodeTag[String]("test tag")
    val leaf = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(InternalRow(1), InternalRow(2))))
    val gpe = GroupPartitionsExec(leaf)
    gpe.setTagValue(tag, "kept")

    // The non-join path: a topmost node is rewritten in place.
    EnsureRequirements.withJoinKeyPositions(gpe, Seq(0)) match {
      case g: GroupPartitionsExec => assert(g.getTagValue(tag) === Some("kept"))
      case other => fail(s"expected a rewritten GroupPartitionsExec, got $other")
    }
  }

  test("SPARK-58996: the shuffle site strips every grouping the rule inserted") {
    // When a join child that already carries the rule's groupings must be re-shuffled, every
    // grouping is stripped down to the pre-alignment plan: a replicating grouping repeats every
    // row, so none of them may feed the shuffle. End-to-end this site only sees the stacked
    // shape if a first pass succeeds with SPJ and a second pass gives it up, which no query
    // reaches today; this pins the site itself so the descent cannot silently rot. With only a
    // one-level peel the shuffle would land over the local sort and the grouping below it.
    val leaf = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(InternalRow(1), InternalRow(1))))
    val inner = GroupPartitionsExec(leaf, expectedPartitionKeys = Some(Seq(
      (InternalRowComparableWrapper(InternalRow(1), Seq(exprA)), 2))))
    assert(!inner.outputPartitioning.asInstanceOf[KeyedPartitioning].isGrouped,
      "precondition: the inner grouping reports a non-grouped partitioning")
    val ordering = Seq(SortOrder(exprA, Ascending))
    val stackedChild = SortExec(ordering, global = false, inner)

    val distribution = ClusteredDistribution(Seq(exprA))
    val sibling = DummySparkPlan(outputPartitioning = HashPartitioning(Seq(exprA), 4))
    val parent = DummySparkPlan(
      children = Seq(stackedChild, sibling),
      requiredChildDistribution = Seq(distribution, distribution),
      requiredChildOrdering = Seq(Nil, Nil))

    EnsureRequirements.apply(parent).children.head match {
      case s: ShuffleExchangeExec =>
        assert(s.child eq leaf,
          s"every grouping the rule inserted must be stripped before the shuffle:\n" +
            s"${s.treeString}")
      case other => fail(s"expected the stacked child to be re-shuffled, got $other")
    }
  }

  test("SPARK-58996: the replicate-side fallback counts pre-alignment partitions") {
    // The replicate side is chosen by plan statistics; when there is none (the dummy plans carry
    // no `logicalLink`, which forces the fallback), the side with fewer partitions is picked.
    // The counts must come from the pre-alignment partitioning. On a re-run the join children
    // arrive already aligned -- a local sort over an aligned `GroupPartitionsExec` -- and both
    // aligned reports hold the same keys, so counting them decides nothing. On a bare first pass
    // the pre-fix count read the aligned report's distinct keys, because the children loop had
    // already wrapped the non-grouped side, and picked a different side wherever one holds more
    // than one split per key. Both shapes read the choice back off the `distributePartitions`
    // flags.
    def distribute(child: SparkPlan): Boolean = child.collectFirst {
      case g: GroupPartitionsExec => g
    }.get.distributePartitions

    def flags(smj: SparkPlan): (Boolean, Boolean) =
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
        val Seq(newLeft, newRight) = EnsureRequirements.apply(smj).children
        (distribute(newLeft), distribute(newRight))
      }

    // The re-run shape: each child is the output of a first pass, a local sort over an aligned
    // `GroupPartitionsExec`.
    def distributeFlags(
        leftKeys: Seq[InternalRow], leftSplits: Int,
        rightKeys: Seq[InternalRow], rightSplits: Int): (Boolean, Boolean) = {
      def alignedChild(expr: AttributeReference, keys: Seq[InternalRow], splits: Int) = {
        val leaf = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(expr), keys))
        val gpe = GroupPartitionsExec(leaf,
          expectedPartitionKeys = Some(Seq(
            (InternalRowComparableWrapper(InternalRow(1), Seq(expr)), splits))))
        SortExec(Seq(SortOrder(expr, Ascending)), global = false, gpe)
      }
      flags(SortMergeJoinExec(Seq(exprA), Seq(exprB), Inner, None,
        alignedChild(exprA, leftKeys, leftSplits), alignedChild(exprB, rightKeys, rightSplits)))
    }

    // The bare first-pass shape: the children are the scans themselves.
    def firstPassFlags(
        leftKeys: Seq[InternalRow], rightKeys: Seq[InternalRow]): (Boolean, Boolean) =
      flags(SortMergeJoinExec(Seq(exprA), Seq(exprB), Inner, None,
        DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprA), leftKeys)),
        DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprB), rightKeys))))

    // Re-run shape. The left side holds one partition against three on the right: it is
    // replicated, so it does not distribute. Counting the aligned reports instead sees one key
    // on both sides and always picks the right side.
    assert(distributeFlags(
      leftKeys = Seq(InternalRow(1)), leftSplits = 1,
      rightKeys = Seq(InternalRow(1), InternalRow(1), InternalRow(1)), rightSplits = 3) ===
        ((false, true)))

    // The mirrored control: the right side is replicated.
    assert(distributeFlags(
      leftKeys = Seq(InternalRow(1), InternalRow(1), InternalRow(1)), leftSplits = 3,
      rightKeys = Seq(InternalRow(1)), rightSplits = 1) ===
        ((true, false)))

    // Bare first pass where the pre-fix count disagrees: the left side holds three splits under
    // one distinct key, the right two splits under two keys. The pre-fix count saw one distinct
    // key against two and replicated the left side; the pre-alignment count replicates the side
    // with fewer splits.
    assert(firstPassFlags(
      leftKeys = Seq(InternalRow(1), InternalRow(1), InternalRow(1)),
      rightKeys = Seq(InternalRow(1), InternalRow(2))) ===
        ((true, false)))

    // The first-pass control where both counts agree.
    assert(firstPassFlags(
      leftKeys = Seq(InternalRow(1), InternalRow(2)),
      rightKeys = Seq(InternalRow(1), InternalRow(2), InternalRow(3))) ===
        ((false, true)))
  }

  test("SPARK-59671: the alignment stamps one repeating side, only where the join type may") {
    // The replicate side is the one with fewer pre-alignment partitions (the dummy plans carry no
    // `logicalLink`, which forces the fallback). A join type may duplicate one side, both, or
    // neither, and the stamps follow: a side that may not repeat groups instead, and a join type
    // that may repeat neither side builds no spread pair at all.
    def stampsOf(smj: SparkPlan): Seq[(Option[UngroupingOrigin], Boolean)] =
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
        EnsureRequirements.apply(smj).children.map { child =>
          val gpe = child.collectFirst { case g: GroupPartitionsExec => g }.get
          (gpe.ungroupingOrigin,
            gpe.outputPartitioning.asInstanceOf[KeyedPartitioning].isGrouped)
        }
      }
    def smj(joinType: JoinType, leftKeys: Seq[InternalRow],
        rightKeys: Seq[InternalRow]): SortMergeJoinExec =
      SortMergeJoinExec(Seq(exprA), Seq(exprB), joinType, None,
        DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprA), leftKeys)),
        DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprB), rightKeys)))
    val threeSplits = Seq(InternalRow(1), InternalRow(1), InternalRow(1))
    val twoKeys = Seq(InternalRow(1), InternalRow(2))

    // The right side holds fewer partitions and is picked to repeat. An inner join may duplicate
    // either side and a left outer join the right one, so both get one spread and one repeating
    // side.
    assert(stampsOf(smj(Inner, threeSplits, twoKeys)) ===
      Seq((Some(SPLIT_FOR_JOIN), false), (Some(REPLICATED_FOR_JOIN), false)))
    assert(stampsOf(smj(LeftOuter, threeSplits, twoKeys)) ===
      Seq((Some(SPLIT_FOR_JOIN), false), (Some(REPLICATED_FOR_JOIN), false)))

    // The mirrored left outer join picks the left side, which it may not duplicate: the spread
    // is skipped and both sides group.
    assert(stampsOf(smj(LeftOuter, Seq(InternalRow(1)), threeSplits)) ===
      Seq((None, true), (None, true)))

    // A full outer join may duplicate neither side: both group, whichever is picked.
    assert(stampsOf(smj(FullOuter, threeSplits, twoKeys)) ===
      Seq((None, true), (None, true)))
  }

  test("SPARK-59671: an as-of join gets no keyed alignment, so its sides shuffle") {
    // `EnsureRequirements.checkKeyGroupCompatible` plans a keyed alignment for the sort-merge and
    // shuffled-hash joins only, and an as-of join is a `ShuffledJoin` outside that list: its
    // matches are read in the order within a partition, which neither a spread nor a repeating
    // side preserves. The same shapes an inner join stamps and aligns must fall back to a
    // shuffle here.
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
      val asOf = SortMergeAsOfJoinExec(
        leftKeys = Seq(exprA),
        rightKeys = Seq(exprB),
        leftSortExprs = Seq(exprA),
        rightSortExprs = Seq(exprB),
        asOfCondition = GreaterThan(exprA, exprB),
        direction = Backward,
        joinType = Inner,
        condition = None,
        left = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprA),
          Seq(InternalRow(1), InternalRow(1), InternalRow(1)))),
        right = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprB),
          Seq(InternalRow(1), InternalRow(2)))))
      EnsureRequirements.apply(asOf).children.foreach { child =>
        assert(groupPartitionsNodes(child).isEmpty,
          s"an as-of join builds no stamped side:\n$child")
        assert(child.collectFirst { case s: ShuffleExchangeExec => s }.isDefined,
          s"the side shuffles onto a hash layout:\n$child")
      }
    }
  }

  test("SPARK-58996: a single-child operator over a partially clustered layout still gets " +
      "grouped") {
    // A partially clustered `GroupPartitionsExec` reports a non-grouped partitioning by design,
    // so an operator above it that needs `ClusteredDistribution` (an aggregate or a window, say)
    // must still have that partitioning grouped -- stacking a second `GroupPartitionsExec` here
    // is legitimate. See the aggregate and window cases in `KeyGroupedPartitioningSuite`.
    //
    // With one child the multi-child block never runs, so this does not exercise
    // the peel: it pins the intentional non-idempotence of the children loop's
    // wrap for single-child operators. If that wrap were "generalized" into a reuse of the node
    // below, the returned child would stay non-grouped and this assertion would fail, which is
    // exactly what the `peelGroupPartitions` scaladoc argues must not happen.
    val leaf = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(
        Seq(exprA), Seq(InternalRow(1), InternalRow(1), InternalRow(2))))
    val keys = Seq(
      (InternalRowComparableWrapper(InternalRow(1), Seq(exprA)), 2),
      (InternalRowComparableWrapper(InternalRow(2), Seq(exprA)), 1))
    val gpe = GroupPartitionsExec(leaf, expectedPartitionKeys = Some(keys))
    assert(!gpe.outputPartitioning.asInstanceOf[KeyedPartitioning].isGrouped,
      "precondition: a partially clustered GroupPartitionsExec is not grouped")

    val distribution = ClusteredDistribution(Seq(exprA))
    val parent = DummySparkPlan(
      children = Seq(gpe),
      requiredChildDistribution = Seq(distribution),
      requiredChildOrdering = Seq(Nil))

    val newChild = EnsureRequirements.apply(parent).children.head
    assert(newChild.outputPartitioning.satisfies(distribution),
      s"EnsureRequirements must satisfy the required distribution:\n${newChild.treeString}")
  }

  test("SPARK-59272: a marked layout is laid out on as it stands, not on its re-sorted keys") {
    // The other site that inserts a grouping node after deciding the child needs no shuffle: the
    // one-side-shuffle loop, through `withJoinKeyPositions`. A marked layout declares that its
    // undeclared rows sit at `hash(key) % numPartitions` over the keys in the order it reports,
    // so a spec that offers the *sorted* keys sends the other child's undeclared rows where this
    // one does not hold them, and the node that re-sorts this side gives up the keyed claim after
    // the decision was taken.
    //
    // `createShuffleSpec` refuses that projection, and the storage-partitioned join survives it:
    // the other child is laid out on the marked side's own order instead, so one keyed shuffle
    // replaces a grouping node that would have reported nothing.
    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      // Grouped but not sorted, which is what a one-side shuffle onto a union's key order leaves
      // behind. `KeyedPartitioning.apply` keeps the order it is given.
      val marked = KeyedPartitioning(Seq(exprA),
        Seq(InternalRow(3), InternalRow(4), InternalRow(1), InternalRow(2)))
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
      assert(marked.isGrouped, "test setup: the keys are distinct, so the layout is grouped")

      val smj = SortMergeJoinExec(Seq(exprA), Seq(exprB), Inner, None,
        DummySparkPlan(outputPartitioning = marked),
        DummySparkPlan(outputPartitioning = UnknownPartitioning(0)))
      val planned = EnsureRequirements.apply(smj)

      assert(ValidateRequirements.validate(planned),
        s"the marked side must not be left reporting a layout it gave up:\n${planned.treeString}")
      assert(!planned.exists(_.isInstanceOf[GroupPartitionsExec]),
        s"no grouping node is worth inserting over the marked side:\n${planned.treeString}")

      // And the join is still storage-partitioned, on the marked side's own key order. Without
      // this the assertions above would also pass on a plan that shuffled both sides.
      val shuffles = planned.collect { case s: ShuffleExchangeExec => s }
      assert(shuffles.size == 1, s"only the other side is shuffled:\n${planned.treeString}")
      shuffles.head.outputPartitioning match {
        case kp: KeyedPartitioning =>
          assert(kp.partitionKeys == marked.partitionKeys,
            "the shuffled side is laid out on the keys in the order the marked side reports them")
        case other => fail(s"expected the shuffle to be keyed, got $other")
      }
    }
  }

  test("SPARK-59272: every plan the rule produces for a generated pair of shapes validates") {
    // A generated sweep asserting the property rather than a count: every plan this rule produces
    // for a pair of shapes has to satisfy both children's required distribution. Plain regrouping
    // keeps a marked layout keyed, with lost routing if partitions move. Rewritten keys, or an
    // expected-key alignment that prunes, pads, replicates, or splits other than as the identity,
    // drop the keyed claim, so either insertion site must account for the grouping node's output
    // before deciding the child's fate.
    //
    // `v2BucketingPartiallyClusteredDistributionEnabled` is deliberately not one of the cells.
    // That family leaves both children keyed but ungrouped on purpose, so neither satisfies its
    // distribution on its own and the oracle below rejects a plan this rule is right to produce.
    // The ungrouped input shapes below still exercise plain regrouping with this config off.
    def shapes(a: Attribute): Seq[(String, KeyedPartitioning)] = {
      val keySets = Seq(
        "12" -> Seq(InternalRow(1), InternalRow(2)),
        "123" -> Seq(InternalRow(1), InternalRow(2), InternalRow(3)),
        "45" -> Seq(InternalRow(4), InternalRow(5)),
        // Not ascending, which is what a one-side shuffle onto a union's key order leaves behind.
        // `KeyedPartitioning.apply` keeps the order it is given, and for a marked layout that
        // order is part of the claim.
        "312" -> Seq(InternalRow(3), InternalRow(1), InternalRow(2)),
        // Duplicate keys separated by another key force regrouping on either side of the join.
        "121-interleaved" -> Seq(InternalRow(1), InternalRow(2), InternalRow(1)))
      // `years` over an `INT` attribute through a function that declares `INT`, so that Spark can
      // evaluate it and a child can be shuffled onto it. The test catalog's `years` declares a
      // `TIMESTAMP`, which an `INT` attribute is not stored as.
      val exprSets = Seq(
        "id" -> Seq[Expression](a),
        "bucket4" -> Seq[Expression](bucket(4, a)),
        "years" -> Seq[Expression](TransformExpression(IntYearsFunction, Seq(a))))
      for {
        (keyName, keys) <- keySets
        (exprName, exprs) <- exprSets
        // Hash routing locates undeclared keys; lost routing retains only full-key clustering.
        (originName, origin) <- Seq(
          "unmarked" -> None,
          "hash-routing" -> Some(HASH_ROUTING),
          "routing-lost" -> Some(ROUTING_LOST))
      } yield {
        val kp = KeyedPartitioning(exprs, keys).withLayout(_.copy(unknownKeysOrigin = origin))
        (s"$exprName/$keyName/$originName", kp)
      }
    }

    // `LeftSemi` and `LeftAnti` share their arms of `rank` and `mergeAndDedupPartitions` with
    // `Inner` and `LeftOuter`, so they would repeat those cells exactly.
    val joinTypes = Seq(Inner, LeftOuter, RightOuter, FullOuter)
    val configCells = for {
      // Without keyed shuffle no keyed spec can serve as a shuffle template, so the second
      // grouping site is never entered. Marked inputs can still come from a union.
      keyedShuffle <- Seq(false, true)
      pushPartValues <- Seq(false, true)
      subsetKeys <- Seq(false, true)
      partitionFilter <- Seq(false, true)
    } yield Seq(
      SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> keyedShuffle.toString,
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushPartValues.toString,
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> subsetKeys.toString,
      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> partitionFilter.toString)

    val leftShapes = shapes(exprA)
    val rightShapes = shapes(exprB)
    configCells.foreach { settings =>
      withSQLConf(settings: _*) {
        for {
          (leftName, leftPartitioning) <- leftShapes
          (rightName, rightPartitioning) <- rightShapes
          joinType <- joinTypes
        } {
          val smj = SortMergeJoinExec(Seq(exprA), Seq(exprB), joinType, None,
            DummySparkPlan(outputPartitioning = leftPartitioning),
            DummySparkPlan(outputPartitioning = rightPartitioning))
          val planned = EnsureRequirements.apply(smj)
          // `ValidateRequirements` is the property, and it is the gate an invalid plan costs the
          // query: `AdaptiveSparkPlanExec` drops every shuffle read rewrite on a stage that fails
          // it. Its per-side half asks each child to satisfy its distribution, and its pairwise
          // half compares the two children's specs, which is where a pairing committed on keys the
          // two sides do not share shows up.
          if (!ValidateRequirements.validate(planned)) {
            fail(s"the planned join must satisfy both children's required distribution. " +
              s"left=$leftName right=$rightName joinType=$joinType " +
              s"settings=${settings.mkString(",")}\n${planned.treeString}")
          }
        }
      }
    }
  }

  test("SPARK-59272: partition filtering leaves a marked pair's merged keys alone") {
    // Both arms of the filter would narrow this pair below the marked side's three declared keys:
    // `Inner` intersects to [1, 2], and `LeftOuter` keeps the unmarked left's [1, 2]. Either way
    // the marked side's alignment would prune one of its three groups, and it would forfeit its
    // keyed claim. See `filtersKeys` in
    // `EnsureRequirements.checkKeyGroupCompatible`. Both settings push all three keys and neither
    // side is shuffled.
    //
    // The two join types put the marker on opposite sides on purpose, because that is the side
    // `rank` reads for the one-sided arms.
    val marked = KeyedPartitioning(Seq(exprA), Seq(InternalRow(1), InternalRow(2), InternalRow(3)))
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    val plain = KeyedPartitioning(Seq(exprB), Seq(InternalRow(1), InternalRow(2)))
    val markedRight = KeyedPartitioning(
      Seq(exprB), Seq(InternalRow(1), InternalRow(2), InternalRow(3)))
      .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    val plainLeft = KeyedPartitioning(Seq(exprA), Seq(InternalRow(1), InternalRow(2)))

    Seq(
      (Inner: JoinType, marked, plain),
      (LeftOuter, plainLeft, markedRight)).foreach { case (joinType, left, right) =>
      Seq(false, true).foreach { partitionFilter =>
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> partitionFilter.toString) {
          val smj = SortMergeJoinExec(Seq(exprA), Seq(exprB), joinType, None,
            DummySparkPlan(outputPartitioning = left),
            DummySparkPlan(outputPartitioning = right))
          val planned = EnsureRequirements.apply(smj)

          assert(planned.collect { case s: ShuffleExchangeExec => s }.isEmpty,
            s"$joinType: a marked pair keeps its storage-partitioned join either way:\n" +
              planned.treeString)
          assert(groupPartitionsNodes(planned).map(_.expectedKeyCount) ===
            Seq(Some(3), Some(3)),
            s"$joinType: both sides are pushed the marked side's three keys:\n" +
              planned.treeString)
          assert(ValidateRequirements.validate(planned),
            s"$joinType: the planned join must satisfy both children's required distribution:\n" +
              planned.treeString)
        }
      }
    }
  }

  test("SPARK-59289: a grouped side is paired on its own key order, not a sorted one") {
    // Both sides are grouped, so neither gets a node to reorder anything, and the left's keys are
    // not sorted. Planning the pairing against `toGrouped`, which sorts, would claim an order the
    // left does not have: the two would look compatible, the left would keep its own report and
    // the right would keep the sorted one, and the join would carry two `KeyedPartitioning`s over
    // different keys. `toGrouped` is therefore only for a source that is not grouped.
    val unsorted = Seq(InternalRow(3), InternalRow(4), InternalRow(1), InternalRow(2))
    val sorted = Seq(InternalRow(1), InternalRow(2), InternalRow(3), InternalRow(4))
    val left = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprA), unsorted))
    val right = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprB), sorted))
    val smj = SortMergeJoinExec(exprA :: Nil, exprB :: Nil, Inner, None, left, right)

    withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "true") {
      val planned = EnsureRequirements.apply(smj)
      val declared = planned.children.map { child =>
        child.outputPartitioning.asInstanceOf[Expression]
          .collectFirst { case k: KeyedPartitioning => k.partitionKeys }
      }
      assert(declared.forall(_.isDefined), s"both sides stay keyed:\n${planned.treeString}")
      assert(declared.head == declared(1),
        s"both sides must declare one key sequence:\n${planned.treeString}")
    }
  }

  test("SPARK-60044: pushing join key positions into a merging node keeps its ordering") {
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2))
    // Safe for the merge, so the rebuilt node can merge, which `Seq(0)` makes it do.
    val leaf = DummyLeafSafeForKWayMerge(
      outputPartitioning = KeyedPartitioning(Seq(exprA, exprB), keys))
    val frozen = Seq(SortOrder(exprA, Ascending), SortOrder(exprB, Ascending))
    val merging = GroupPartitionsExec(leaf, sortedMergeOrdering = Some(frozen))
    assert(leaf.outputOrdering.isEmpty, "test setup: the child reports no ordering now")
    EnsureRequirements.withJoinKeyPositions(merging, Seq(0)) match {
      case g: GroupPartitionsExec =>
        assert(g.sortedMergeOrdering.contains(frozen))
        assert(g.outputOrdering == frozen, "the rebuilt node merges by the frozen ordering")
      case other => fail(s"expected a rebuilt GroupPartitionsExec, got $other")
    }
  }

  test("SPARK-59289: pushing join key positions into a node re-derives its grouping") {
    // The positions are an input to the node's grouping, so `withJoinKeyPositions` rebuilds through
    // the factory. A `copy` would keep the grouping the old positions produced, and nothing about
    // the node would look wrong.
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2))
    val leaf = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA, exprB), keys))
    val coalescing = GroupPartitionsExec(leaf)
    assert(coalescing.outputPartitioning.numPartitions == 2, "test setup: nothing merged yet")

    val projected = EnsureRequirements.withJoinKeyPositions(coalescing, Seq(0))
    assert(projected.outputPartitioning.numPartitions == 1,
      "projecting [a, b] onto [a] merges the two partitions that share a = 1")
  }

  test("SPARK-59289: single-partition children still honour a required partition count") {
    // Both sides are already `SinglePartition` and small, so there is no co-partitioning to
    // arrange. Each child still has to satisfy its own requirement, and a stateful operator's
    // `ClusteredDistribution` carries a partition count that one partition does not meet.
    val logicalPlan = StatsTestPlan(Nil, 1L, AttributeMap.empty, Some(1L))
    val left = DummySparkPlan(outputPartitioning = SinglePartition)
    left.setLogicalLink(logicalPlan)
    val right = DummySparkPlan(outputPartitioning = SinglePartition)
    right.setLogicalLink(logicalPlan)
    val parent = DummySparkPlan(
      children = Seq(left, right),
      requiredChildDistribution = Seq(
        ClusteredDistribution(Seq(exprA), requiredNumPartitions = Some(5)),
        ClusteredDistribution(Seq(exprC), requiredNumPartitions = Some(5))),
      requiredChildOrdering = Seq(Nil, Nil))

    val planned = EnsureRequirements.apply(parent)
    assert(ValidateRequirements.validate(planned),
      s"each child must satisfy its own distribution:\n${planned.treeString}")
  }

  test("SPARK-59289: a local sort with no grouping under it is left alone") {
    // `peelGroupPartitions` peels the local sorts this rule added over a grouping. A sort with no
    // grouping beneath it is the user's `sortWithinPartitions`, and the ordering step only puts
    // back the ordering the operator required, so peeling it would lose that ordering for good.
    val keys = Seq(InternalRow(1), InternalRow(2))
    val leaf = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprA), keys))
    val userSort = SortExec(Seq(SortOrder(exprB, Ascending)), global = false, leaf)
    assert(EnsureRequirements.peelGroupPartitions(userSort) === userSort)

    // Over a grouping it is this rule's own, and both come off.
    val ruleSort = SortExec(Seq(SortOrder(exprB, Ascending)), global = false,
      GroupPartitionsExec(leaf))
    assert(EnsureRequirements.peelGroupPartitions(ruleSort) === leaf)
  }

  test("SPARK-59289: a partitioning is never projected onto no position") {
    // The join key is `years(ts)` itself, so each side's partition expression is its own
    // clustering key, which `keyPositions` maps to nothing. The pair meets at that position through
    // the identity form and is taken as it stands: no grouping, no collapse onto one partition, no
    // shuffle. The V2 co-partition key requirement looks at the expression's reference, `ts`, which
    // is not a key, so it refuses this form and is turned off here. The guard against projecting
    // onto no position is pinned by the SPARK-62737 test of that name.
    val exprTs = AttributeReference("ts", IntegerType)()
    val transform = years(exprTs)
    val keys = Seq(InternalRow(1), InternalRow(2))
    val left = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(transform), keys))
    val right = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(transform), keys))
    val smj = SortMergeJoinExec(transform :: Nil, transform :: Nil, Inner, None, left, right)
    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val planned = EnsureRequirements.apply(smj)
      assert(groupPartitionsNodes(planned).isEmpty,
        "a grouping here could only be the one that collapses both sides onto a single partition")
      assert(planned.children.forall(_.outputPartitioning.numPartitions == keys.size),
        "the pair keeps its partitions instead of collapsing to one")
      assert(planned.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "a layout placed by its own key pairs as it stands")
      assert(ValidateRequirements.validate(planned))
    }
  }

  test("SPARK-62737: a shuffle target is never projected onto no position") {
    // `bucket(4, b + c)` is a function of the cluster keys `b` and `c` together, so the left side
    // satisfies the clustering as it stands, but `keyPositions` maps no position: it has two
    // references. The shuffle step asks for its spec, and projecting it onto no position would
    // coalesce every partition into one, a layout the co-partition key requirement (turned off
    // here) would otherwise be the only thing to refuse. The guard keeps the spec unprojected,
    // which cannot serve as a layout (`canCreatePartitioning`), so both sides are shuffled.
    val b = AttributeReference("b", IntegerType)()
    val c = AttributeReference("c", IntegerType)()
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(bucket(4, Add(b, c))),
        Seq(InternalRow(0), InternalRow(1), InternalRow(2))))
    val right = DummySparkPlan()
    val smj = SortMergeJoinExec(Seq(b, c), Seq(x, y), Inner, None, left, right)
    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "5") {
      val planned = EnsureRequirements.apply(smj)
      val shuffles = planned.collect { case s: ShuffleExchangeExec => s.outputPartitioning }
      assert(shuffles.map(_.numPartitions) === Seq(5, 5),
        s"both sides are shuffled rather than coalesced onto one partition, got $shuffles")
      val projections = groupPartitionsNodes(planned).map(_.joinKeyPositions)
      assert(projections.isEmpty, s"nothing is projected, got $projections")
      assert(ValidateRequirements.validate(planned))
    }
  }

  test("SPARK-62561: an own-key layout does not pair with a function of the other side's key") {
    // The left side is partitioned by `bucket(4, a)`, its own join key, and the right side by
    // `bucket(4, b)`, a function of its join key `b`. The join `bucket(4, a) = b` is not
    // co-partitioned: a matching row sits under `bucket(4, a)` on the left and under
    // `bucket(4, b)` on the right, so neither side can serve and both are shuffled. The V2
    // co-partition key requirement reads the left expression's reference `a`, which is not a key,
    // so it is turned off here to reach the pairing.
    val keys = Seq(InternalRow(1), InternalRow(2))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(bucket(4, exprA)), keys))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(bucket(4, exprB)), keys))
    val smj =
      SortMergeJoinExec(bucket(4, exprA) :: Nil, exprB :: Nil, Inner, None, left, right)
    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false") {
      val planned = EnsureRequirements.apply(smj)
      val shuffles = planned.collect { case s: ShuffleExchangeExec => s }
      assert(shuffles.size == 2,
        s"neither side can serve the pair, so both are shuffled, got ${shuffles.size}")
      assert(ValidateRequirements.validate(planned),
        "the planned tree has to satisfy its requirements")
    }
  }

  test("SPARK-62561: the identity form does not reduce keys that already match") {
    // `a` clustered on [a] against `bucket(4, b)` clustered on [bucket(4, b)] for a join
    // `a = bucket(4, b)`: both expressions are their own cluster key, so each side's keys already
    // are the join key's values on the other side. The push branch must not re-key one of them.
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(exprA), Seq(InternalRow(1), InternalRow(5))))
    val right = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(bucket(4, exprB)), Seq(InternalRow(1), InternalRow(2))))
    val smj =
      SortMergeJoinExec(exprA :: Nil, bucket(4, exprB) :: Nil, Inner, None, left, right)
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val planned = EnsureRequirements.apply(smj)
      assert(planned.collect { case s: ShuffleExchangeExec => s }.isEmpty,
        "the pair is co-partitioned as it stands")
      val groupings = planned.collect { case g: GroupPartitionsExec => g }
      assert(groupings.forall(_.reducers.isEmpty),
        "a key that already equals the other side's must not be re-keyed")
      assert(ValidateRequirements.validate(planned),
        "the planned tree has to satisfy its requirements")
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
        override def resultType(): DataType = IntegerType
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
    val longSide = new DummySparkPlanWithBatchScanChild(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(castingBucket, Seq(a), Some(4))),
      Seq(InternalRow(0L), InternalRow(1L), InternalRow(2L))))
    val intSide = new DummySparkPlanWithBatchScanChild(outputPartitioning = KeyedPartitioning(
      Seq(TransformExpression(intBucket, Seq(b), Some(4))),
      Seq(InternalRow(0), InternalRow(1))))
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
      Seq(true, false).foreach { longSideFirst =>
        assert(sameNameTwoResultTypesShuffles(answersNull = false, longSideFirst) == 2,
          s"no usable reducer, long side first: $longSideFirst")
        assert(sameNameTwoResultTypesShuffles(answersNull = true, longSideFirst) == 0,
          s"a one-sided reducer, long side first: $longSideFirst")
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

  test("SPARK-59289: a second pass leaves a pairing this rule already made alone") {
    val aL = AttributeReference("aL", IntegerType)()
    val bL = AttributeReference("bL", IntegerType)()
    val bR = AttributeReference("bR", IntegerType)()
    // The left is keyed on (aL, bL) and the join is on bL alone, so the left's spec projects onto
    // position 1, and the right, which reports nothing, is shuffled onto that layout. The first
    // pass therefore ends with a projecting grouping node over the left and a keyed shuffle over
    // the right. That is the shape the second pass used to re-pair: peeling the node hands the
    // pairing a raw left that projects again, so it stopped being co-partitioned as it stands and
    // both sides were aligned to a merged key set they already held.
    val leftKeys = Seq(InternalRow(1, 10), InternalRow(2, 20))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(aL, bL), leftKeys))
    val right = DummySparkPlan(outputPartitioning = UnknownPartitioning(3))

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val smj = SortMergeJoinExec(Seq(bL), Seq(bR), Inner, None, left, right)
      val planned = EnsureRequirements.apply(smj)
      assert(groupPartitionsNodes(planned).map(_.joinKeyPositions) === Seq(Some(Seq(1))),
        "test setup: the left keeps its own layout with a projection")
      assert(planned.collect { case s: ShuffleExchangeExec => s }.size == 1,
        "test setup: the right is shuffled onto it")

      assert(EnsureRequirements.apply(planned) == planned,
        "the rule must leave a plan it has already paired alone")
    }
  }

  test("SPARK-62737: a pair is projected onto the positions its two sides meet at") {
    val b = AttributeReference("b", IntegerType)()
    val c = AttributeReference("c", IntegerType)()
    val d = AttributeReference("d", IntegerType)()
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val key = Add(b, c)
    val bucketD = bucket(4, d)
    val bucketY = bucket(4, y)
    // The left reports `[b + c, bucket(4, d)]`, one identity-form and one reference-form
    // position. Each right side meets it at a different set of positions, or in a different order,
    // and the pair is projected onto exactly those: the left keeps its order, so a right side in
    // another order is the one reordered.
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning = KeyedPartitioning(Seq(key, bucketD),
        Seq(InternalRow(1, 0), InternalRow(2, 1))))
    // Per right side, the projection each side's grouping node is given.
    val rights = Seq(
      ("reference form only", KeyedPartitioning(Seq(bucketY), Seq(InternalRow(0), InternalRow(1))),
        Seq(Seq(1)), Nil),
      ("identity form only", KeyedPartitioning(Seq(x), Seq(InternalRow(1), InternalRow(2))),
        Seq(Seq(0)), Nil),
      ("both, reordered", KeyedPartitioning(Seq(bucketY, x),
        Seq(InternalRow(0, 1), InternalRow(1, 2))), Nil, Seq(Seq(1, 0))))

    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      rights.foreach { case (name, rightPartitioning, leftPositions, rightPositions) =>
        val right = new DummySparkPlanWithBatchScanChild(outputPartitioning = rightPartitioning)
        val smj = SortMergeJoinExec(Seq(key, d), Seq(x, y), Inner, None, left, right)
        val planned = EnsureRequirements.apply(smj)
        val shuffles = planned.collect { case s: ShuffleExchangeExec => s.outputPartitioning }
        assert(shuffles.isEmpty, s"$name: the two sides pair, got $shuffles")
        def projections(child: SparkPlan): Seq[Seq[Int]] =
          groupPartitionsNodes(child).flatMap(_.joinKeyPositions)
        assert(projections(planned.children.head) === leftPositions, name)
        assert(projections(planned.children(1)) === rightPositions, name)
        assert(ValidateRequirements.validate(planned), name)
      }
    }
  }

  test("SPARK-59289: pushed positions compose with the ones a node already carries") {
    val aL = AttributeReference("aL", IntegerType)()
    val cL = AttributeReference("cL", IntegerType)()
    val tsL = AttributeReference("tsL", IntegerType)()
    val tsR = AttributeReference("tsR", IntegerType)()
    val aR = AttributeReference("aR", IntegerType)()
    // Partitioned by [bucket(4, cL), years(tsL), aL] and clustered on [years(tsL), aL], so the two
    // position derivations disagree twice over. `positionsCoveringClusterKeys` keeps 1 and 2,
    // because `years(tsL)` *is* a clustering key while `cL` is not named at all.
    // `KeyedShuffleSpec.keyPositions` reads an expression's reference instead, so over the
    // projected report [years(tsL), aL] it keeps only position 1, `tsL` being no clustering key of
    // its own.
    //
    // The right side reports nothing, so the pairing declines and the shuffle step pushes that 1
    // into the node the per-child step already built. Read as a raw position it means
    // `years(tsL)`, and the join would run grouped on the wrong column. Composed through the
    // node's own [1, 2] it means `aL`, which is what the clustering asked for.
    // Projecting onto 1 and 2 merges the first two, so the source does not satisfy as it stands
    // and the per-child step really does put a projecting node there.
    val keys = Seq(InternalRow(1, 1, 1), InternalRow(2, 1, 1), InternalRow(3, 2, 2))
    val left = new DummySparkPlanWithBatchScanChild(
      outputPartitioning =
        KeyedPartitioning(Seq(bucket(4, cL), years(tsL), aL), keys))
    val right = DummySparkPlan(outputPartitioning = UnknownPartitioning(3))
    val parent = DummySparkPlan(
      children = Seq(left, right),
      requiredChildDistribution = Seq(
        ClusteredDistribution(Seq(years(tsL), aL)), ClusteredDistribution(Seq(tsR, aR))),
      requiredChildOrdering = Seq(Nil, Nil))

    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val planned = EnsureRequirements.apply(parent)
      val reported = planned.children.head.outputPartitioning.asInstanceOf[Expression]
        .collectFirst { case k: KeyedPartitioning => k.expressions }
      assert(reported.contains(Seq(aL)),
        s"the left must end up grouped on aL, not on years(tsL), got $reported")
    }
  }

  private def anyGpeEnabled(plan: SparkPlan): Boolean =
    plan.collectFirst { case gpe: GroupPartitionsExec if gpe.enableSortedMerge => true }.isDefined

  /** A parent that requires `distribution` of its single `child` and no ordering. */
  private def parentRequiring(child: SparkPlan, distribution: Distribution): DummySparkPlan =
    DummySparkPlan(
      children = Seq(child),
      requiredChildDistribution = Seq(distribution),
      requiredChildOrdering = Seq(Seq.empty))

  private def groupPartitionsNodes(plan: SparkPlan): Seq[GroupPartitionsExec] =
    plan.collect { case g: GroupPartitionsExec => g }
}

private case class DummyLeafSafeForKWayMerge(
    override val outputOrdering: Seq[SortOrder] = Nil,
    override val outputPartitioning: Partitioning = UnknownPartitioning(0)
  ) extends LeafExecNode with SafeForKWayMerge {
  override protected def doExecute(): RDD[InternalRow] = null
  override def output: Seq[Attribute] = Seq.empty
}

private case class DummyPassthroughUnaryExec(child: SparkPlan) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override def outputOrdering: Seq[SortOrder] = child.outputOrdering
  override def outputPartitioning: Partitioning = child.outputPartitioning
  override protected def doExecute(): RDD[InternalRow] = null
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)
}

// Models a binary join whose output ordering comes from the left child (e.g. SHJ stream=left).
private case class DummyOrderFromLeftBinaryExec(left: SparkPlan, right: SparkPlan)
    extends BinaryExecNode {
  override def output: Seq[Attribute] = left.output ++ right.output
  override def outputOrdering: Seq[SortOrder] = left.outputOrdering
  override def outputPartitioning: Partitioning = left.outputPartitioning
  override protected def doExecute(): RDD[InternalRow] = null
  override protected def withNewChildrenInternal(
      newLeft: SparkPlan, newRight: SparkPlan): SparkPlan =
    copy(left = newLeft, right = newRight)
}

// Models a binary join whose outputPartitioning is a PartitioningCollection containing both
// children's partitionings (e.g. SHJ InnerLike), while outputOrdering still comes from the left
// child only.
private case class DummyBothKPBinaryExec(left: SparkPlan, right: SparkPlan)
    extends BinaryExecNode {
  override def output: Seq[Attribute] = left.output ++ right.output
  override def outputOrdering: Seq[SortOrder] = left.outputOrdering
  override def outputPartitioning: Partitioning =
    PartitioningCollection.fromPartitionings(Seq(left.outputPartitioning, right.outputPartitioning))
  override protected def doExecute(): RDD[InternalRow] = null
  override protected def withNewChildrenInternal(
      newLeft: SparkPlan, newRight: SparkPlan): SparkPlan =
    copy(left = newLeft, right = newRight)
}

// Exchange produces non-KeyedPartitioning output (UnknownPartitioning by default);
// do not override outputPartitioning or outputOrdering here.
private case class DummyExchangeExec(child: SparkPlan) extends Exchange {
  override def output: Seq[Attribute] = child.output
  override protected def doExecute(): RDD[InternalRow] = null
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)
}
