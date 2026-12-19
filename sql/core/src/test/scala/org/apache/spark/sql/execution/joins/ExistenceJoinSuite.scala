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

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical.{Join, JoinHint}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, NullAwareHashPartitioning}
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.exchange.{EnsureRequirements, ShuffleExchangeExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{BooleanType, DoubleType, IntegerType, StructType}

class ExistenceJoinSuite extends SharedSparkSession {
  import testImplicits.{localSeqToDatasetHolder, newProductEncoder, toRichColumn}

  private val EnsureRequirements = new EnsureRequirements()

  private lazy val left = spark.createDataFrame(
    sparkContext.parallelize(Seq(
      Row(1, 2.0),
      Row(1, 2.0),
      Row(2, 1.0),
      Row(2, 1.0),
      Row(3, 3.0),
      Row(null, null),
      Row(null, 5.0),
      Row(6, null)
    )), new StructType().add("a", IntegerType).add("b", DoubleType))

  private lazy val right = spark.createDataFrame(
    sparkContext.parallelize(Seq(
      Row(2, 3.0),
      Row(2, 3.0),
      Row(3, 2.0),
      Row(4, 1.0),
      Row(null, null),
      Row(null, 5.0),
      Row(6, null)
    )), new StructType().add("c", IntegerType).add("d", DoubleType))

  private lazy val rightUniqueKey = spark.createDataFrame(
    sparkContext.parallelize(Seq(
      Row(2, 3.0),
      Row(3, 2.0),
      Row(4, 1.0),
      Row(null, 5.0),
      Row(6, null)
    )), new StructType().add("c", IntegerType).add("d", DoubleType))

  private lazy val singleConditionEQ = EqualTo(left.col("a").expr, right.col("c").expr)

  private lazy val composedConditionEQ = {
    And(EqualTo(left.col("a").expr, right.col("c").expr),
      LessThan(left.col("b").expr, right.col("d").expr))
  }

  private lazy val composedConditionNEQ = {
    And(LessThan(left.col("a").expr, right.col("c").expr),
      LessThan(left.col("b").expr, right.col("d").expr))
  }

  // SPARK-62518: the residual condition is nondeterministic. `rand(10) < 2` is always true, so
  // the answer is the one of `singleConditionEQ`.
  private lazy val nondeterministicCondition = {
    And(EqualTo(left.col("a").expr, right.col("c").expr),
      LessThan(Rand(10), Literal(2.0)))
  }

  // SPARK-62518: `rand(10) < 0` is always false, so the semi join returns nothing. A test that
  // ignores the residual would return the rows of `singleConditionEQ` instead.
  private lazy val nondeterministicFalseCondition = {
    And(EqualTo(left.col("a").expr, right.col("c").expr),
      LessThan(Rand(10), Literal(0.0)))
  }

  test("ordinary left anti equi-join spreads NULL keys in shuffle partitioning") {
    val nullableLeft = Seq(
      (Integer.valueOf(1), "left-1"),
      (Integer.valueOf(2), "left-2"),
      (null.asInstanceOf[Integer], "left-null-1"),
      (null.asInstanceOf[Integer], "left-null-2")).toDF("k", "lv")
    val nullableRight = Seq(
      (Integer.valueOf(1), "right-1"),
      (null.asInstanceOf[Integer], "right-null")).toDF("k", "rv")
    val joinCondition = EqualTo(nullableLeft("k").expr, nullableRight("k").expr)
    val join = Join(nullableLeft.logicalPlan, nullableRight.logicalPlan,
      LeftAnti, Some(joinCondition), JoinHint.NONE)

    val (_, leftKeys, rightKeys, boundCondition, _, _, _, _) =
      ExtractEquiJoinKeys.unapply(join).getOrElse(fail("Failed to extract equi-join keys"))
    val expectedAnswer = Seq(
      Row(2, "left-2"),
      Row(null, "left-null-1"),
      Row(null, "left-null-2"))

    def checkJoin(createJoin: (SparkPlan, SparkPlan) => SparkPlan): Unit = {
      val plan = EnsureRequirements.apply(createJoin(
        nullableLeft.queryExecution.sparkPlan,
        nullableRight.queryExecution.sparkPlan))
      val partitionings = plan.collect {
        case exchange: ShuffleExchangeExec => exchange.outputPartitioning
      }
      assert(partitionings.size == 2)
      assert(partitionings.forall(_.isInstanceOf[NullAwareHashPartitioning]))

      checkAnswer2(
        nullableLeft,
        nullableRight,
        (left: SparkPlan, right: SparkPlan) => EnsureRequirements.apply(createJoin(left, right)),
        expectedAnswer,
        sortAnswers = true)
    }

    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "true") {
      checkJoin((left, right) =>
        SortMergeJoinExec(leftKeys, rightKeys, LeftAnti, boundCondition, left, right))
      checkJoin((left, right) =>
        ShuffledHashJoinExec(
          leftKeys, rightKeys, LeftAnti, BuildRight, boundCondition, left, right))
    }
  }

  test("ordinary left anti equi-join keeps hash partitioning when null-aware shuffle is disabled") {
    val nullableLeft = Seq(
      (Integer.valueOf(1), "left-1"),
      (null.asInstanceOf[Integer], "left-null")).toDF("k", "lv")
    val nullableRight = Seq(
      (Integer.valueOf(1), "right-1"),
      (null.asInstanceOf[Integer], "right-null")).toDF("k", "rv")
    val joinCondition = EqualTo(nullableLeft("k").expr, nullableRight("k").expr)
    val join = Join(nullableLeft.logicalPlan, nullableRight.logicalPlan,
      LeftAnti, Some(joinCondition), JoinHint.NONE)
    val (_, leftKeys, rightKeys, boundCondition, _, _, _, _) =
      ExtractEquiJoinKeys.unapply(join).getOrElse(fail("Failed to extract equi-join keys"))

    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      val plan = EnsureRequirements.apply(
        SortMergeJoinExec(leftKeys, rightKeys, LeftAnti, boundCondition,
          nullableLeft.queryExecution.sparkPlan, nullableRight.queryExecution.sparkPlan))
      val partitionings = plan.collect {
        case exchange: ShuffleExchangeExec => exchange.outputPartitioning
      }
      assert(partitionings.size == 2)
      assert(partitionings.forall(_.isInstanceOf[HashPartitioning]))
    }
  }

  test("ordinary left anti equi-join keeps hash partitioning for non-nullable join keys") {
    val nonNullableLeft = spark.range(3).toDF("k")
    val nonNullableRight = spark.range(3).toDF("k")
    val joinCondition = EqualTo(nonNullableLeft("k").expr, nonNullableRight("k").expr)
    val join = Join(nonNullableLeft.logicalPlan, nonNullableRight.logicalPlan,
      LeftAnti, Some(joinCondition), JoinHint.NONE)
    val (_, leftKeys, rightKeys, boundCondition, _, _, _, _) =
      ExtractEquiJoinKeys.unapply(join).getOrElse(fail("Failed to extract equi-join keys"))

    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "true") {
      val plan = EnsureRequirements.apply(
        SortMergeJoinExec(leftKeys, rightKeys, LeftAnti, boundCondition,
          nonNullableLeft.queryExecution.sparkPlan, nonNullableRight.queryExecution.sparkPlan))
      val partitionings = plan.collect {
        case exchange: ShuffleExchangeExec => exchange.outputPartitioning
      }
      assert(partitionings.size == 2)
      assert(partitionings.forall(_.isInstanceOf[HashPartitioning]))
    }
  }

  // Condition: a = c (equi-key) AND b < 3.0 (left-only) AND d < 4.0 (right-only)
  private lazy val mixedResidualCondition = {
    And(
      And(
        EqualTo(left.col("a").expr, right.col("c").expr),
        LessThan(left.col("b").expr, Literal(3.0))),
      LessThan(right.col("d").expr, Literal(4.0)))
  }

  // Condition: a = c (equi-key) AND d < 4.0 (right-only)
  private lazy val rightOnlyResidualCondition = {
    And(
      EqualTo(left.col("a").expr, right.col("c").expr),
      LessThan(right.col("d").expr, Literal(4.0)))
  }

  // Condition: a = c (equi-key) AND b < 3.0 (left-only): the residual conjunct references
  // only the streamed side, so the split hoists it entirely and restCondition is None.
  private lazy val leftOnlyResidualCondition = {
    And(
      EqualTo(left.col("a").expr, right.col("c").expr),
      LessThan(left.col("b").expr, Literal(3.0)))
  }

  protected def testWithSplitStreamedSideCondOnAndOff(
      testName: String)(f: String => Unit): Unit = {
    Seq("false", "true").foreach { configValue =>
      testWithWholeStageCodegenOnAndOff(
        s"$testName (splitStreamedSideJoinCondition=$configValue)") { _ =>
        withSQLConf(
          SQLConf.SPLIT_STREAMED_SIDE_JOIN_CONDITION.key -> configValue) {
          f(configValue)
        }
      }
    }
  }

  // Note: the input dataframes and expression must be evaluated lazily because
  // the SQLContext should be used only within a test to keep SQL tests stable
  private def testExistenceJoin(
      testName: String,
      joinType: JoinType,
      leftRows: => DataFrame,
      rightRows: => DataFrame,
      condition: => Option[Expression],
      expectedAnswer: Seq[Row]): Unit = {

    def extractJoinParts(): Option[ExtractEquiJoinKeys.ReturnType] = {
      val join = Join(leftRows.logicalPlan, rightRows.logicalPlan,
        Inner, condition, JoinHint.NONE)
      ExtractEquiJoinKeys.unapply(join)
    }

    val existsAttr = AttributeReference("exists", BooleanType, false)()
    val leftSemiPlus = ExistenceJoin(existsAttr)
    def createLeftSemiPlusJoin(join: SparkPlan): SparkPlan = {
      joinType match {
        case LeftSemi =>
          val output = join.output.dropRight(1)
          ProjectExec(output, FilterExec(existsAttr, join))
        case LeftAnti =>
          val output = join.output.dropRight(1)
          ProjectExec(output, FilterExec(Not(existsAttr), join))
        case _ =>
          // Only LeftSemi/LeftAnti can be expressed by filtering an ExistenceJoin result.
          join
      }
    }

    val testSemiPlusWrapper = joinType == LeftSemi || joinType == LeftAnti

    testWithSplitStreamedSideCondOnAndOff(s"$testName using ShuffledHashJoin") { _ =>
      extractJoinParts().foreach { case (_, leftKeys, rightKeys, boundCondition, _, _, _, _) =>
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
            EnsureRequirements.apply(
              ShuffledHashJoinExec(
                leftKeys, rightKeys, joinType, BuildRight, boundCondition, left, right)),
            expectedAnswer,
            sortAnswers = true)
          if (testSemiPlusWrapper) {
            checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
              EnsureRequirements.apply(
                createLeftSemiPlusJoin(ShuffledHashJoinExec(
                  leftKeys, rightKeys, leftSemiPlus, BuildRight, boundCondition, left, right))),
              expectedAnswer,
              sortAnswers = true)
          }
        }
      }
    }

    testWithSplitStreamedSideCondOnAndOff(s"$testName using BroadcastHashJoin") { _ =>
      extractJoinParts().foreach { case (_, leftKeys, rightKeys, boundCondition, _, _, _, _) =>
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
            EnsureRequirements.apply(
              BroadcastHashJoinExec(
                leftKeys, rightKeys, joinType, BuildRight, boundCondition, left, right)),
            expectedAnswer,
            sortAnswers = true)
          if (testSemiPlusWrapper) {
            checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
              EnsureRequirements.apply(
                createLeftSemiPlusJoin(BroadcastHashJoinExec(
                  leftKeys, rightKeys, leftSemiPlus, BuildRight, boundCondition, left, right))),
              expectedAnswer,
              sortAnswers = true)
          }
        }
      }
    }

    testWithSplitStreamedSideCondOnAndOff(s"$testName using SortMergeJoin") { _ =>
      extractJoinParts().foreach { case (_, leftKeys, rightKeys, boundCondition, _, _, _, _) =>
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
            EnsureRequirements.apply(
              SortMergeJoinExec(leftKeys, rightKeys, joinType, boundCondition, left, right)),
            expectedAnswer,
            sortAnswers = true)
          if (testSemiPlusWrapper) {
            checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
              EnsureRequirements.apply(
                createLeftSemiPlusJoin(SortMergeJoinExec(
                  leftKeys, rightKeys, leftSemiPlus, boundCondition, left, right))),
              expectedAnswer,
              sortAnswers = true)
          }
        }
      }
    }

    Seq("false", "true").foreach { configValue =>
      test(s"$testName using BroadcastNestedLoopJoin build left" +
        s" (splitStreamedSideJoinCondition=$configValue)") {
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1",
          SQLConf.SPLIT_STREAMED_SIDE_JOIN_CONDITION.key -> configValue) {
          checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
            EnsureRequirements.apply(
              BroadcastNestedLoopJoinExec(left, right, BuildLeft, joinType, condition)),
            expectedAnswer,
            sortAnswers = true)
          if (testSemiPlusWrapper) {
            checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
              EnsureRequirements.apply(
                createLeftSemiPlusJoin(BroadcastNestedLoopJoinExec(
                  left, right, BuildLeft, leftSemiPlus, condition))),
              expectedAnswer,
              sortAnswers = true)
          }
        }
      }
    }

    testWithSplitStreamedSideCondOnAndOff(
      s"$testName using BroadcastNestedLoopJoin build right") { _ =>
      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
        checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
          EnsureRequirements.apply(
            BroadcastNestedLoopJoinExec(left, right, BuildRight, joinType, condition)),
          expectedAnswer,
          sortAnswers = true)
        if (testSemiPlusWrapper) {
          checkAnswer2(leftRows, rightRows, (left: SparkPlan, right: SparkPlan) =>
            EnsureRequirements.apply(
              createLeftSemiPlusJoin(BroadcastNestedLoopJoinExec(
                left, right, BuildRight, leftSemiPlus, condition))),
            expectedAnswer,
            sortAnswers = true)
        }
      }
    }
  }

  testExistenceJoin(
    "test no condition with non-empty right side for left semi join",
    LeftSemi,
    left,
    right,
    None,
    Seq(Row(1, 2.0), Row(1, 2.0), Row(2, 1.0), Row(2, 1.0), Row(3, 3.0), Row(null, null),
      Row(null, 5.0), Row(6, null)))

  testExistenceJoin(
    "test no condition with empty right side for left semi join",
    LeftSemi,
    left,
    spark.emptyDataFrame,
    None,
    Seq.empty)

  testExistenceJoin(
    "test nondeterministic condition for left semi join",
    LeftSemi,
    left,
    right,
    Some(nondeterministicCondition),
    Seq(Row(2, 1.0), Row(2, 1.0), Row(3, 3.0), Row(6, null)))

  testExistenceJoin(
    "test nondeterministic false condition for left semi join",
    LeftSemi,
    left,
    right,
    Some(nondeterministicFalseCondition),
    Seq.empty)

  testExistenceJoin(
    "test nondeterministic condition for left anti join",
    LeftAnti,
    left,
    right,
    Some(nondeterministicCondition),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(null, null), Row(null, 5.0)))

  test("SPARK-62518: SortMergeJoin initializes the condition with the join partition's index") {
    withTempView("pl", "pr") {
      sql("CREATE TEMP VIEW pl AS SELECT id AS k, id % 10 AS lo FROM range(0, 200)")
      sql("CREATE TEMP VIEW pr AS SELECT id AS k, id % 10 AS v FROM range(0, 100)")
      val query =
        "SELECT pl.k FROM pl WHERE EXISTS (SELECT 1 FROM pr WHERE pr.k = pl.k " +
          "AND pl.lo + spark_partition_id() >= pr.v + 2)"
      def count(usePartitionEvaluator: String, coalesce: Boolean): Long = withSQLConf(
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
          SQLConf.SHUFFLE_PARTITIONS.key -> "4",
          SQLConf.USE_PARTITION_EVALUATOR.key -> usePartitionEvaluator) {
        val df = sql(query)
        assert(df.queryExecution.executedPlan.collect {
          case _: SortMergeJoinExec => true
        }.nonEmpty)
        val result = if (coalesce) df.coalesce(1) else df
        result.collect().length.toLong
      }
      val withEvaluator = count("true", coalesce = false)
      val withoutEvaluator = count("false", coalesce = false)
      assert(withEvaluator > 0)
      assert(withoutEvaluator == withEvaluator)
      // A partition-merging operator above the join must not change the index the condition
      // is initialized with: it is the join partition's index, not the task's.
      val withEvaluatorCoalesced = count("true", coalesce = true)
      val withoutEvaluatorCoalesced = count("false", coalesce = true)
      assert(withEvaluatorCoalesced == withEvaluator)
      assert(withoutEvaluatorCoalesced == withEvaluatorCoalesced)
    }
  }

  testExistenceJoin(
    "test single condition (equal) for left semi join",
    LeftSemi,
    left,
    right,
    Some(singleConditionEQ),
    Seq(Row(2, 1.0), Row(2, 1.0), Row(3, 3.0), Row(6, null)))

  testExistenceJoin(
    "test single unique condition (equal) for left semi join",
    LeftSemi,
    left,
    right.select(right.col("c")).distinct(), /* Trigger BHJs and SHJs unique key code path! */
    Some(singleConditionEQ),
    Seq(Row(2, 1.0), Row(2, 1.0), Row(3, 3.0), Row(6, null)))

  testExistenceJoin(
    "test composed condition (equal & non-equal) for left semi join",
    LeftSemi,
    left,
    right,
    Some(composedConditionEQ),
    Seq(Row(2, 1.0), Row(2, 1.0)))

  testExistenceJoin(
    "test composed condition (both non-equal) for left semi join",
    LeftSemi,
    left,
    right,
    Some(composedConditionNEQ),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(2, 1.0), Row(2, 1.0)))

  testExistenceJoin(
    "test no condition with non-empty right side for left anti join",
    LeftAnti,
    left,
    right,
    None,
    Seq.empty)

  testExistenceJoin(
    "test no condition with empty right side for left anti join",
    LeftAnti,
    left,
    spark.emptyDataFrame,
    None,
    Seq(Row(1, 2.0), Row(1, 2.0), Row(2, 1.0), Row(2, 1.0), Row(3, 3.0), Row(null, null),
      Row(null, 5.0), Row(6, null)))

  testExistenceJoin(
    "test single condition (equal) for left anti join",
    LeftAnti,
    left,
    right,
    Some(singleConditionEQ),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(null, null), Row(null, 5.0)))


  testExistenceJoin(
    "test single unique condition (equal) for left anti join",
    LeftAnti,
    left,
    right.select(right.col("c")).distinct(), /* Trigger BHJs and SHJs unique key code path! */
    Some(singleConditionEQ),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(null, null), Row(null, 5.0)))

  testExistenceJoin(
    "test composed condition (equal & non-equal) test for left anti join",
    LeftAnti,
    left,
    right,
    Some(composedConditionEQ),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(3, 3.0), Row(6, null), Row(null, 5.0), Row(null, null)))

  testExistenceJoin(
    "test composed condition (both non-equal) for left anti join",
    LeftAnti,
    left,
    right,
    Some(composedConditionNEQ),
    Seq(Row(3, 3.0), Row(6, null), Row(null, 5.0), Row(null, null)))

  testExistenceJoin(
    "test composed unique condition (both non-equal) for left anti join",
    LeftAnti,
    left,
    rightUniqueKey,
    Some(And(EqualTo(left.col("a").expr, rightUniqueKey.col("c").expr),
      LessThan(left.col("b").expr, rightUniqueKey.col("d").expr))),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(3, 3.0), Row(null, null), Row(null, 5.0), Row(6, null)))

  // ---- Tests for streamed-side-only residual predicate hoisting ----

  // LeftAnti: rows where b >= 3.0 OR no right match with d < 4.0
  // (1, 2.0): no c=1 match -> emitted
  // (2, 1.0): match exists -> dropped
  // (3, 3.0): b=3.0 >= 3.0 -> emitted
  // (null, null): null key -> emitted
  // (null, 5.0): b=5.0 >= 3.0 -> emitted
  // (6, null): b=null -> emitted
  testExistenceJoin(
    "test mixed residual condition for left anti join",
    LeftAnti,
    left,
    right,
    Some(mixedResidualCondition),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(3, 3.0), Row(null, null), Row(null, 5.0), Row(6, null)))

  // LeftOuter: rows where b < 3.0 and right match with d < 4.0 get matched; others emitted as
  // null-padded. Equi-matches: (2,1.0)-(2,3.0), (3,3.0)-(3,2.0), (6,null)-(6,null).
  // For (2,1.0): b<3.0 true, right d=3.0<4.0 true -> matched output (2,1.0,2,3.0).
  //   Both sides contain two rows with the matching key, so the Cartesian product emits 4 rows.
  // For (3,3.0): b<3.0 false -> emitted as (3,3.0,null,null)
  // For (6,null): b<3.0 null -> emitted as (6,null,null,null)
  // For (1,2.0): no equi-match -> emitted as (1,2.0,null,null)
  // Null keys are emitted as null-padded.
  testExistenceJoin(
    "test mixed residual condition for left outer join",
    LeftOuter,
    left,
    right,
    Some(mixedResidualCondition),
    Seq(
      Row(1, 2.0, null, null),
      Row(1, 2.0, null, null),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(3, 3.0, null, null),
      Row(null, null, null, null),
      Row(null, 5.0, null, null),
      Row(6, null, null, null)))

  // ExistenceJoin with the same mixed residual condition: exists=true only for (2,1.0).
  testExistenceJoin(
    "test mixed residual condition for existence join",
    ExistenceJoin(AttributeReference("exists", BooleanType, false)()),
    left,
    right,
    Some(mixedResidualCondition),
    Seq(
      Row(1, 2.0, false),
      Row(1, 2.0, false),
      Row(2, 1.0, true),
      Row(2, 1.0, true),
      Row(3, 3.0, false),
      Row(null, null, false),
      Row(null, 5.0, false),
      Row(6, null, false)))

  // Inner join is outside the split whitelist: nothing is hoisted and the results must be
  // identical with the split config on and off.
  testExistenceJoin(
    "test mixed residual condition for inner join",
    Inner,
    left,
    right,
    Some(mixedResidualCondition),
    Seq(
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0)))

  // Right-only residual: nothing is hoistable (the only residual conjunct references the
  // non-streamed side), so d < 4.0 must stay in the join condition and the results must be
  // identical with the split config on and off. Compared to the mixed condition above, the
  // b < 3.0 conjunct is gone, so (3, 3.0) now matches.

  // LeftAnti: (2, 1.0) and (3, 3.0) match -> dropped; (6, null) has a key match but d is
  // null -> no qualifying match -> emitted.
  testExistenceJoin(
    "test right-only residual condition for left anti join",
    LeftAnti,
    left,
    right,
    Some(rightOnlyResidualCondition),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(null, null), Row(null, 5.0), Row(6, null)))

  // LeftOuter: (2, 1.0) matches both right (2, 3.0) rows (2 left rows -> 4 output rows);
  // (3, 3.0) matches (3, 2.0); everything else is emitted null-padded, including (6, null)
  // whose key match has d = null.
  testExistenceJoin(
    "test right-only residual condition for left outer join",
    LeftOuter,
    left,
    right,
    Some(rightOnlyResidualCondition),
    Seq(
      Row(1, 2.0, null, null),
      Row(1, 2.0, null, null),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(3, 3.0, 3, 2.0),
      Row(null, null, null, null),
      Row(null, 5.0, null, null),
      Row(6, null, null, null)))

  // ExistenceJoin with the same right-only residual condition: exists=true for (2, 1.0) and
  // (3, 3.0).
  testExistenceJoin(
    "test right-only residual condition for existence join",
    ExistenceJoin(AttributeReference("exists", BooleanType, false)()),
    left,
    right,
    Some(rightOnlyResidualCondition),
    Seq(
      Row(1, 2.0, false),
      Row(1, 2.0, false),
      Row(2, 1.0, true),
      Row(2, 1.0, true),
      Row(3, 3.0, true),
      Row(null, null, false),
      Row(null, 5.0, false),
      Row(6, null, false)))

  // Left-only residual: the only residual conjunct references the streamed side, so the
  // split hoists it entirely and restCondition is None. These cases cover the fully-hoisted
  // shape (SortMergeJoinExec codegen's conditionForCodegen = None branch and the
  // interpreted always-true rest walk). The expected answers happen to match the
  // mixed-condition ones above because d < 4.0 is true for every equi-match in the
  // fixtures; the point of these cases is the restCondition = None code shape.

  // LeftAnti: (2, 1.0) matches -> dropped; (3, 3.0) fails the hoisted b < 3.0; (6, null)
  // evaluates it to null; null keys never match.
  testExistenceJoin(
    "test left-only residual condition for left anti join",
    LeftAnti,
    left,
    right,
    Some(leftOnlyResidualCondition),
    Seq(Row(1, 2.0), Row(1, 2.0), Row(3, 3.0), Row(null, null), Row(null, 5.0), Row(6, null)))

  // LeftOuter: (2, 1.0) matches both right (2, 3.0) rows (2 left rows -> 4 output rows);
  // everything else is emitted null-padded, including (3, 3.0) which fails the hoisted
  // b < 3.0 and (6, null) for which it is null.
  testExistenceJoin(
    "test left-only residual condition for left outer join",
    LeftOuter,
    left,
    right,
    Some(leftOnlyResidualCondition),
    Seq(
      Row(1, 2.0, null, null),
      Row(1, 2.0, null, null),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(3, 3.0, null, null),
      Row(null, null, null, null),
      Row(null, 5.0, null, null),
      Row(6, null, null, null)))

  // ExistenceJoin with the same left-only residual condition: exists=true only for (2, 1.0).
  testExistenceJoin(
    "test left-only residual condition for existence join",
    ExistenceJoin(AttributeReference("exists", BooleanType, false)()),
    left,
    right,
    Some(leftOnlyResidualCondition),
    Seq(
      Row(1, 2.0, false),
      Row(1, 2.0, false),
      Row(2, 1.0, true),
      Row(2, 1.0, true),
      Row(3, 3.0, false),
      Row(null, null, false),
      Row(null, 5.0, false),
      Row(6, null, false)))

  // Inner join is outside the split whitelist: with a fully streamed-side-only residual,
  // nothing may be hoisted and the results must be identical with the split config on and
  // off.
  testExistenceJoin(
    "test left-only residual condition for inner join",
    Inner,
    left,
    right,
    Some(leftOnlyResidualCondition),
    Seq(
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0),
      Row(2, 1.0, 2, 3.0)))

  // RightOuter streams the right side, so here d < 4.0 is the streamed-side-only conjunct
  // and IS hoistable (the mirror of the left-streamed cases above). The hash joins use
  // BuildLeft so that the right side is the streamed one; right rows with no qualifying
  // left match are emitted null-padded.
  testWithSplitStreamedSideCondOnAndOff(
      "test right-only residual condition for right outer join") { _ =>
    val join = Join(left.logicalPlan, right.logicalPlan,
      Inner, Some(rightOnlyResidualCondition), JoinHint.NONE)
    ExtractEquiJoinKeys.unapply(join).foreach {
      case (_, leftKeys, rightKeys, boundCondition, _, _, _, _) =>
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          val expected = Seq(
            Row(2, 1.0, 2, 3.0),
            Row(2, 1.0, 2, 3.0),
            Row(2, 1.0, 2, 3.0),
            Row(2, 1.0, 2, 3.0),
            Row(3, 3.0, 3, 2.0),
            Row(null, null, 4, 1.0),
            Row(null, null, null, null),
            Row(null, null, null, 5.0),
            Row(null, null, 6, null))
          checkAnswer2(left, right, (l: SparkPlan, r: SparkPlan) =>
            EnsureRequirements.apply(
              SortMergeJoinExec(leftKeys, rightKeys, RightOuter, boundCondition, l, r)),
            expected, sortAnswers = true)
          checkAnswer2(left, right, (l: SparkPlan, r: SparkPlan) =>
            EnsureRequirements.apply(
              BroadcastHashJoinExec(
                leftKeys, rightKeys, RightOuter, BuildLeft, boundCondition, l, r)),
            expected, sortAnswers = true)
          checkAnswer2(left, right, (l: SparkPlan, r: SparkPlan) =>
            EnsureRequirements.apply(
              ShuffledHashJoinExec(
                leftKeys, rightKeys, RightOuter, BuildLeft, boundCondition, l, r)),
            expected, sortAnswers = true)
        }
    }
  }

}
