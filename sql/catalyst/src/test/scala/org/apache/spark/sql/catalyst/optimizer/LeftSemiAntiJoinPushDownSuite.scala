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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.catalyst.statsEstimation.StatsTestPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType}

class LeftSemiAntiJoinPushDownSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Subqueries", Once,
        EliminateSubqueryAliases) ::
      Batch("Filter Pushdown", FixedPoint(10),
        CombineFilters,
        PushPredicateThroughNonJoin,
        PushDownLeftSemiAntiJoin,
        PushLeftSemiLeftAntiThroughJoin,
        BooleanSimplification,
        CollapseProject) :: Nil
  }

  val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)
  val testRelation1 = LocalRelation($"d".int)
  val testRelation2 = LocalRelation($"e".int)

  test("Project: LeftSemi join pushdown") {
    val originalQuery = testRelation
      .select(star())
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))
      .select($"a", $"b", $"c")
      .analyze
    comparePlans(optimized, correctAnswer)
  }

  test("Project: LeftSemi join no pushdown - non-deterministic proj exprs") {
    val originalQuery = testRelation
      .select(Rand(1), $"b", $"c")
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    comparePlans(optimized, originalQuery.analyze)
  }

  test("Project: LeftSemi join pushdown - non-correlated scalar subq") {
    val subq = ScalarSubquery(testRelation.groupBy($"b")(sum($"c").as("sum")).analyze)
    val originalQuery = testRelation
      .select(subq.as("sum"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"sum" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = Some(subq === $"d"))
      .select(subq.as("sum"))
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Project: LeftSemi join no pushdown - correlated scalar subq in projection list") {
    val testRelation2 = LocalRelation($"e".int, $"f".int)
    val subqPlan = testRelation2.groupBy($"e")(sum($"f").as("sum")).where($"e" === $"a")
    val subqExpr = ScalarSubquery(subqPlan)
    val originalQuery = testRelation
      .select(subqExpr.as("sum"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"sum" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    comparePlans(optimized, originalQuery.analyze)
  }

  test("Aggregate: LeftSemi join pushdown") {
    val originalQuery = testRelation
      .groupBy($"b")($"b", sum($"c"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))
      .groupBy($"b")($"b", sum($"c"))
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-63142: Aggregate: stream-stream LeftSemi join stays above a streaming Aggregate") {
    val streamingLeft = LocalRelation(Seq($"a".int, $"b".int, $"c".int), isStreaming = true)
    // The plan of a streaming source without data in a micro-batch, which can be broadcast.
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    // A new plan for each run, as the optimizer skips a rule on a plan it did not change before.
    def query(right: LogicalPlan): LogicalPlan = streamingLeft
      .groupBy($"b")($"b", sum($"c"))
      .join(right, joinType = LeftSemi, condition = Some($"b" === right.output.head)).analyze
    def pushedDown(right: LogicalPlan): LogicalPlan = streamingLeft
      .join(right, joinType = LeftSemi, condition = Some($"b" === right.output.head))
      .groupBy($"b")($"b", sum($"c")).analyze

    comparePlans(Optimize.execute(query(streamingRight)), query(streamingRight))
    // A stream-static join is stateless, so it is still pushed down.
    comparePlans(Optimize.execute(query(testRelation1)), pushedDown(testRelation1))

    withSQLConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE.key -> "true") {
      comparePlans(Optimize.execute(query(streamingRight)), pushedDown(streamingRight))
    }
  }

  test("Aggregate: LeftSemi join no pushdown - non-deterministic aggr expressions") {
    val originalQuery = testRelation
      .groupBy($"b")($"b", Rand(10).as("c"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    comparePlans(optimized, originalQuery.analyze)
  }

  test("Aggregate: LeftSemi join partial pushdown") {
    val originalQuery = testRelation
      .groupBy($"b")($"b", sum($"c").as("sum"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d" && $"sum" === 10))

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))
      .groupBy($"b")($"b", sum($"c").as("sum"))
      .where($"sum" === 10)
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Aggregate: LeftAnti join no pushdown") {
    val originalQuery = testRelation
      .groupBy($"b")($"b", sum($"c").as("sum"))
      .join(testRelation1, joinType = LeftAnti, condition = Some($"b" === $"d" && $"sum" === 10))

    val optimized = Optimize.execute(originalQuery.analyze)
    comparePlans(optimized, originalQuery.analyze)
  }

  test("Aggregate: NAAJ pushdown follows the effective broadcast threshold") {
    val aggregate = testRelation.groupBy($"b")($"b")
    val equality = $"b" === $"d"
    val smallRight = StatsTestPlan(
      outputList = testRelation1.output,
      rowCount = 5 * 1024 * 1024,
      attributeStats = AttributeMap.empty,
      size = Some(5 * 1024 * 1024))
    val originalQuery = aggregate.join(
      smallRight,
      joinType = LeftAnti,
      condition = Some(equality || IsNull(equality)))
    val pushedDownQuery = testRelation
      .join(
        smallRight,
        joinType = LeftAnti,
        condition = Some(equality || IsNull(equality)))
      .groupBy($"b")($"b")
    val largeRight = StatsTestPlan(
      outputList = testRelation1.output,
      rowCount = 20 * 1024 * 1024,
      attributeStats = AttributeMap.empty,
      size = Some(20 * 1024 * 1024))
    val largeRightQuery = aggregate.join(
      largeRight,
      joinType = LeftAnti,
      condition = Some(equality || IsNull(equality)))

    withSQLConf(
      SQLConf.OPTIMIZE_NULL_AWARE_ANTI_JOIN.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10MB",
      SQLConf.NULL_AWARE_ANTI_JOIN_BROADCAST_THRESHOLD.key -> "0") {
      comparePlans(Optimize.execute(originalQuery.analyze), pushedDownQuery.analyze)
      comparePlans(Optimize.execute(largeRightQuery.analyze), largeRightQuery.analyze)
    }

    withSQLConf(
      SQLConf.OPTIMIZE_NULL_AWARE_ANTI_JOIN.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.NULL_AWARE_ANTI_JOIN_BROADCAST_THRESHOLD.key -> "0") {
      comparePlans(Optimize.execute(originalQuery.analyze), originalQuery.analyze)
    }
  }

  test("Aggregate: LeftSemi join no pushdown") {
    val originalQuery = testRelation
      .groupBy($"b")($"b", sum($"c").as("sum"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d" && $"sum" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    comparePlans(optimized, originalQuery.analyze)
  }

  test("Aggregate: LeftSemi join pushdown - non-correlated scalar subq aggr exprs") {
    val subq = ScalarSubquery(testRelation.groupBy($"b")(sum($"c").as("sum")).analyze)
    val originalQuery = testRelation
      .groupBy($"a") ($"a", subq.as("sum"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"sum" === $"d" && $"a" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = Some(subq === $"d" && $"a" === $"d"))
      .groupBy($"a") ($"a", subq.as("sum"))
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Window: LeftSemi join pushdown") {
    val winExpr = windowExpr(count($"b"),
      windowSpec($"a" :: Nil, $"b".asc :: Nil, UnspecifiedFrame))

    val originalQuery = testRelation
      .select($"a", $"b", $"c", winExpr.as("window"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"a" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = Some($"a" === $"d"))
      .select($"a", $"b", $"c")
      .window(winExpr.as("window") :: Nil, $"a" :: Nil, $"b".asc :: Nil)
      .select($"a", $"b", $"c", $"window").analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Window: LeftSemi join partial pushdown") {
    // Attributes from join condition which does not refer to the window partition spec
    // are kept up in the plan as a Filter operator above Window.
    val winExpr = windowExpr(count($"b"),
      windowSpec($"a" :: Nil, $"b".asc :: Nil, UnspecifiedFrame))

    val originalQuery = testRelation
      .select($"a", $"b", $"c", winExpr.as("window"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"a" === $"d" && $"b" > 5))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = Some($"a" === $"d"))
      .select($"a", $"b", $"c")
      .window(winExpr.as("window") :: Nil, $"a" :: Nil, $"b".asc :: Nil)
      .where($"b" > 5)
      .select($"a", $"b", $"c", $"window").analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Window: LeftAnti no pushdown") {
    // Attributes from join condition which does not refer to the window partition spec
    // are kept up in the plan as a Filter operator above Window.
    val winExpr = windowExpr(count($"b"),
      windowSpec($"a" :: Nil, $"b".asc :: Nil, UnspecifiedFrame))

    val originalQuery = testRelation
      .select($"a", $"b", $"c", winExpr.as("window"))
      .join(testRelation1, joinType = LeftAnti, condition = Some($"a" === $"d" && $"b" > 5))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer = testRelation
      .select($"a", $"b", $"c")
      .window(winExpr.as("window") :: Nil, $"a" :: Nil, $"b".asc :: Nil)
      .join(testRelation1, joinType = LeftAnti, condition = Some($"a" === $"d" && $"b" > 5))
      .select($"a", $"b", $"c", $"window").analyze
    comparePlans(optimized, correctAnswer)
  }

  test("Union: LeftSemi join pushdown") {
    val testRelation2 = LocalRelation($"x".int, $"y".int, $"z".int)

    val originalQuery = Union(Seq(testRelation, testRelation2))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"a" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer = Union(Seq(
      testRelation.join(testRelation1, joinType = LeftSemi, condition = Some($"a" === $"d")),
      testRelation2.join(testRelation1, joinType = LeftSemi, condition = Some($"x" === $"d"))))
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Union: LeftSemi join pushdown in self join scenario") {
    val testRelation2 = LocalRelation($"x".int, $"y".int, $"z".int)
    val attrX = testRelation2.output.head

    val originalQuery = Union(Seq(testRelation, testRelation2))
      .join(testRelation2, joinType = LeftSemi, condition = Some($"a" === attrX))

    val optimized = Optimize.execute(originalQuery.analyze)

    val correctAnswer = Union(Seq(
      testRelation.join(testRelation2, joinType = LeftSemi, condition = Some($"a" === $"x")),
      // We can't construct the actual query, as relations deduplication will create new attribute
      // IDs. Here we use a fake join condition (always true) to verify the query plan shape.
      testRelation2.join(testRelation2, joinType = LeftSemi, condition = Some(attrX === attrX))))
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-62478: Union: stream-stream LeftSemi join stays above a streaming Union") {
    val left1 = LocalRelation(Seq($"a".int), isStreaming = true)
    val left2 = LocalRelation(Seq($"x".int), isStreaming = true)
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    // A new plan for each run, as the optimizer skips a rule on a plan it did not change before.
    def query(right: LogicalPlan): LogicalPlan = Union(Seq(left1, left2))
      .join(right, joinType = LeftSemi, condition = Some($"a" === right.output.head)).analyze
    def pushedDown(right: LogicalPlan): LogicalPlan = Union(Seq(
      left1.join(right, joinType = LeftSemi, condition = Some($"a" === right.output.head)),
      left2.join(right, joinType = LeftSemi, condition = Some($"x" === right.output.head))))
      .analyze

    comparePlans(Optimize.execute(query(streamingRight)), query(streamingRight))
    // A stream-static join is stateless, so it is still pushed down.
    comparePlans(Optimize.execute(query(testRelation1)), pushedDown(testRelation1))
    // So is a join of a batch union with a streaming right side.
    val batchLeft1 = LocalRelation(Seq($"a".int))
    val batchLeft2 = LocalRelation(Seq($"x".int))
    comparePlans(
      Optimize.execute(Union(Seq(batchLeft1, batchLeft2))
        .join(streamingRight, joinType = LeftSemi, condition = Some($"a" === $"d")).analyze),
      Union(Seq(
        batchLeft1.join(streamingRight, joinType = LeftSemi, condition = Some($"a" === $"d")),
        batchLeft2.join(streamingRight, joinType = LeftSemi, condition = Some($"x" === $"d"))))
        .analyze)

    withSQLConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key -> "true") {
      comparePlans(Optimize.execute(query(streamingRight)), pushedDown(streamingRight))
    }
  }

  test("Unary: LeftSemi join pushdown") {
    val originalQuery = testRelation
      .select(star())
      .repartition(1)
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))
      .select($"a", $"b", $"c")
      .repartition(1)
      .analyze
    comparePlans(optimized, correctAnswer)
  }

  test("Unary: LeftSemi join pushdown - empty join condition") {
    val originalQuery = testRelation
      .select(star())
      .repartition(1)
      .join(testRelation1, joinType = LeftSemi, condition = None)

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = testRelation
      .join(testRelation1, joinType = LeftSemi, condition = None)
      .select($"a", $"b", $"c")
      .repartition(1)
      .analyze
    comparePlans(optimized, correctAnswer)
  }

  test("Unary: LeftSemi join partial pushdown") {
    val testRelationWithArrayType = LocalRelation($"a".int, $"b".int, $"c_arr".array(IntegerType))
    val originalQuery = testRelationWithArrayType
      .generate(Explode($"c_arr"), alias = Some("arr"), outputNames = Seq("out_col"))
      .join(testRelation1, joinType = LeftSemi,
        condition = Some($"b" === $"d" && $"b" === $"out_col"))

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = testRelationWithArrayType
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d"))
      .generate(Explode($"c_arr"), alias = Some("arr"), outputNames = Seq("out_col"))
      .where($"b" === $"out_col")
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Unary: LeftAnti join no pushdown") {
    val testRelationWithArrayType = LocalRelation($"a".int, $"b".int, $"c_arr".array(IntegerType))
    val originalQuery = testRelationWithArrayType
      .generate(Explode($"c_arr"), alias = Some("arr"), outputNames = Seq("out_col"))
      .join(testRelation1, joinType = LeftAnti,
        condition = Some($"b" === $"d" && $"b" === $"out_col"))

    val optimized = Optimize.execute(originalQuery.analyze)
    comparePlans(optimized, originalQuery.analyze)
  }

  test("Unary: LeftSemi join - no pushdown") {
    val testRelationWithArrayType = LocalRelation($"a".int, $"b".int, $"c_arr".array(IntegerType))
    val originalQuery = testRelationWithArrayType
      .generate(Explode($"c_arr"), alias = Some("arr"), outputNames = Seq("out_col"))
      .join(testRelation1, joinType = LeftSemi,
        condition = Some($"b" === $"d" && $"d" === $"out_col"))

    val optimized = Optimize.execute(originalQuery.analyze)
    comparePlans(optimized, originalQuery.analyze)
  }

  test("Unary: LeftSemi join pushdown through Expand") {
    val expand = Expand(Seq(Seq($"a", $"b", "null"), Seq($"a", "null", $"c")),
      Seq($"a", $"b", $"c"), testRelation)
    val originalQuery = expand
      .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d" && $"b" === 1))

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = Expand(Seq(Seq($"a", $"b", "null"), Seq($"a", "null", $"c")),
      Seq($"a", $"b", $"c"), testRelation
        .join(testRelation1, joinType = LeftSemi, condition = Some($"b" === $"d" && $"b" === 1)))
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  Seq(Some($"d" === $"e"), None).foreach { case innerJoinCond =>
    Seq(LeftSemi, LeftAnti).foreach { case outerJT =>
      Seq(Inner, LeftOuter, Cross, RightOuter).foreach { case innerJT =>
        test(s"$outerJT pushdown empty join cond join type $innerJT join cond $innerJoinCond") {
          val joinedRelation = testRelation1.join(testRelation2, joinType = innerJT, innerJoinCond)
          val originalQuery = joinedRelation.join(testRelation, joinType = outerJT, None)
          val optimized = Optimize.execute(originalQuery.analyze)

          val correctAnswer = if (innerJT == RightOuter) {
            val pushedDownJoin = testRelation2.join(testRelation, joinType = outerJT, None)
            testRelation1.join(pushedDownJoin, joinType = innerJT, innerJoinCond).analyze
          } else {
            val pushedDownJoin = testRelation1.join(testRelation, joinType = outerJT, None)
            pushedDownJoin.join(testRelation2, joinType = innerJT, innerJoinCond).analyze
          }
          comparePlans(optimized, correctAnswer)
        }
      }
    }
  }

  Seq(Some($"d" === $"e"), None).foreach { case innerJoinCond =>
    Seq(LeftSemi, LeftAnti).foreach { case outerJT =>
      Seq(Inner, LeftOuter, Cross).foreach { case innerJT =>
        test(s"$outerJT pushdown to left of join type: $innerJT join condition $innerJoinCond") {
          val joinedRelation = testRelation1.join(testRelation2, joinType = innerJT, innerJoinCond)
          val originalQuery =
            joinedRelation.join(testRelation, joinType = outerJT, condition = Some($"a" === $"d"))
          val optimized = Optimize.execute(originalQuery.analyze)

          val pushedDownJoin =
            testRelation1.join(testRelation, joinType = outerJT, condition = Some($"a" === $"d"))
          val correctAnswer =
            pushedDownJoin.join(testRelation2, joinType = innerJT, innerJoinCond).analyze
          comparePlans(optimized, correctAnswer)
        }
      }
    }
  }

  Seq(Some($"e" === $"d"), None).foreach { case innerJoinCond =>
    Seq(LeftSemi, LeftAnti).foreach { case outerJT =>
      Seq(Inner, RightOuter, Cross).foreach { case innerJT =>
        test(s"$outerJT pushdown to right of join type: $innerJT join condition $innerJoinCond") {
          val joinedRelation = testRelation1.join(testRelation2, joinType = innerJT, innerJoinCond)
          val originalQuery =
            joinedRelation.join(testRelation, joinType = outerJT, condition = Some($"a" === $"e"))
          val optimized = Optimize.execute(originalQuery.analyze)

          val pushedDownJoin =
            testRelation2.join(testRelation, joinType = outerJT, condition = Some($"a" === $"e"))
          val correctAnswer =
            testRelation1.join(pushedDownJoin, joinType = innerJT, innerJoinCond).analyze
          comparePlans(optimized, correctAnswer)
        }
      }
    }
  }

  Seq(LeftSemi, LeftAnti).foreach { case jt =>
    test(s"$jt no pushdown - join condition refers left leg - join type for RightOuter") {
      val joinedRelation = testRelation1.join(testRelation2, joinType = RightOuter, None)
      val originalQuery =
        joinedRelation.join(testRelation, joinType = jt, condition = Some($"a" === $"d"))
      val optimized = Optimize.execute(originalQuery.analyze)
      comparePlans(optimized, originalQuery.analyze)
    }
  }

  Seq(LeftSemi, LeftAnti).foreach { case jt =>
    test(s"$jt no pushdown - join condition refers right leg - join type for LeftOuter") {
      val joinedRelation = testRelation1.join(testRelation2, joinType = LeftOuter, None)
      val originalQuery =
        joinedRelation.join(testRelation, joinType = jt, condition = Some($"a" === $"e"))
      val optimized = Optimize.execute(originalQuery.analyze)
      comparePlans(optimized, originalQuery.analyze)
    }
  }

  Seq(LeftSemi, LeftAnti).foreach { case outerJT =>
    Seq(Inner, LeftOuter, RightOuter, Cross).foreach { case innerJT =>
      test(s"$outerJT no pushdown - join condition refers both leg - join type $innerJT") {
        val joinedRelation = testRelation1.join(testRelation2, joinType = innerJT, None)
        val originalQuery = joinedRelation
          .join(testRelation, joinType = outerJT, condition = Some($"a" === $"d" && $"a" === $"e"))
        val optimized = Optimize.execute(originalQuery.analyze)
        comparePlans(optimized, originalQuery.analyze)
      }
    }
  }

  Seq(LeftSemi, LeftAnti).foreach { case outerJT =>
    Seq(Inner, LeftOuter, RightOuter, Cross).foreach { case innerJT =>
      test(s"$outerJT no pushdown - join condition refers none of the leg - join type $innerJT") {
        val joinedRelation = testRelation1.join(testRelation2, joinType = innerJT, None)
        val originalQuery = joinedRelation
          .join(testRelation, joinType = outerJT, condition = Some($"d" + $"e" === $"a"))
        val optimized = Optimize.execute(originalQuery.analyze)
        comparePlans(optimized, originalQuery.analyze)
      }
    }
  }

  Seq(LeftSemi, LeftAnti).foreach { case jt =>
    test(s"$jt no pushdown when child join type is FullOuter") {
      val joinedRelation = testRelation1.join(testRelation2, joinType = FullOuter, None)
      val originalQuery =
        joinedRelation.join(testRelation, joinType = jt, condition = Some($"a" === $"e"))
      val optimized = Optimize.execute(originalQuery.analyze)
      comparePlans(optimized, originalQuery.analyze)
    }
  }

  Seq(LeftSemi, LeftAnti).foreach { jt =>
    test(s"SPARK-34081: $jt only push down if join can be planned as broadcast join") {
      Seq(-1, 100000).foreach { threshold =>
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> threshold.toString) {
          val originalQuery = testRelation
            .groupBy($"b")($"b")
            .join(testRelation1, joinType = jt, condition = Some($"b" <=> $"d"))

          val optimized = Optimize.execute(originalQuery.analyze)
          val correctAnswer = if (threshold > 0) {
            testRelation
              .join(testRelation1, joinType = jt, condition = Some($"b" <=> $"d"))
              .groupBy($"b")($"b")
              .analyze
          } else {
            originalQuery.analyze
          }

          comparePlans(optimized, correctAnswer)
        }
      }
    }
  }

  // Build a streaming or a static leaf relation over an attribute each test chooses.
  private def streamingRelation(attr: AttributeReference): LogicalPlan =
    LocalRelation(Seq(attr), isStreaming = true)
  private def staticRelation(attr: AttributeReference): LogicalPlan = LocalRelation(attr)

  Seq(LeftSemi, LeftAnti).foreach { case outerJT =>
    Seq(Inner, LeftOuter).foreach { case innerJT =>
      test(s"SPARK-63326: stream-stream $outerJT join is not pushed to a static left side of " +
        s"a join - join type $innerJT") {
        def query: LogicalPlan = {
          val joined = staticRelation($"d".int)
            .join(streamingRelation($"e".int), joinType = innerJT, Some($"d" === $"e"))
          joined.join(streamingRelation($"a".int), joinType = outerJT,
            condition = Some($"a" === $"d")).analyze
        }
        comparePlans(Optimize.execute(query), query)
      }

      test(s"SPARK-63326: $outerJT join with a static right side is pushed to a static left " +
        s"side of a join - join type $innerJT") {
        def query: LogicalPlan = {
          val joined = staticRelation($"d".int)
            .join(streamingRelation($"e".int), joinType = innerJT, Some($"d" === $"e"))
          joined.join(staticRelation($"a".int), joinType = outerJT,
            condition = Some($"a" === $"d")).analyze
        }
        val correctAnswer = staticRelation($"d".int)
          .join(staticRelation($"a".int), joinType = outerJT, condition = Some($"a" === $"d"))
          .join(streamingRelation($"e".int), joinType = innerJT, Some($"d" === $"e")).analyze
        comparePlans(Optimize.execute(query), correctAnswer)
      }

      test(s"SPARK-63326: stream-stream $outerJT join is pushed to a streaming left side of " +
        s"a join - join type $innerJT") {
        def query: LogicalPlan = {
          val joined = streamingRelation($"d".int)
            .join(staticRelation($"e".int), joinType = innerJT, Some($"d" === $"e"))
          joined.join(streamingRelation($"a".int), joinType = outerJT,
            condition = Some($"a" === $"d")).analyze
        }
        val correctAnswer = streamingRelation($"d".int)
          .join(streamingRelation($"a".int), joinType = outerJT, condition = Some($"a" === $"d"))
          .join(staticRelation($"e".int), joinType = innerJT, Some($"d" === $"e")).analyze
        comparePlans(Optimize.execute(query), correctAnswer)
      }
    }

    Seq(Inner, RightOuter).foreach { case innerJT =>
      test(s"SPARK-63326: stream-stream $outerJT join is not pushed to a static right side of " +
        s"a join - join type $innerJT") {
        def query: LogicalPlan = {
          val joined = streamingRelation($"d".int)
            .join(staticRelation($"e".int), joinType = innerJT, Some($"d" === $"e"))
          joined.join(streamingRelation($"a".int), joinType = outerJT,
            condition = Some($"a" === $"e")).analyze
        }
        comparePlans(Optimize.execute(query), query)
      }

      test(s"SPARK-63326: stream-stream $outerJT join is pushed to a streaming right side of " +
        s"a join - join type $innerJT") {
        def query: LogicalPlan = {
          val joined = staticRelation($"d".int)
            .join(streamingRelation($"e".int), joinType = innerJT, Some($"d" === $"e"))
          joined.join(streamingRelation($"a".int), joinType = outerJT,
            condition = Some($"a" === $"e")).analyze
        }
        val correctAnswer = staticRelation($"d".int)
          .join(streamingRelation($"e".int)
            .join(streamingRelation($"a".int), joinType = outerJT,
              condition = Some($"a" === $"e")), joinType = innerJT, Some($"d" === $"e")).analyze
        comparePlans(Optimize.execute(query), correctAnswer)
      }
    }
  }

  test("SPARK-63326: canPushStatefulJoinToStaticSide pushes a stream-stream LeftSemi join " +
    "to a static side") {
    def query: LogicalPlan = staticRelation($"d".int)
      .join(streamingRelation($"e".int), joinType = Inner, Some($"d" === $"e"))
      .join(streamingRelation($"a".int), joinType = LeftSemi, condition = Some($"a" === $"d"))
      .analyze
    val pushedDown = staticRelation($"d".int)
      .join(streamingRelation($"a".int), joinType = LeftSemi, condition = Some($"a" === $"d"))
      .join(streamingRelation($"e".int), joinType = Inner, Some($"d" === $"e")).analyze

    comparePlans(Optimize.execute(query), query)
    withSQLConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_TO_STATIC_SIDE.key -> "true") {
      comparePlans(Optimize.execute(query), pushedDown)
    }
  }

  test("SPARK-63326: a stream-stream LeftSemi join without an equality between its inputs " +
    "is still pushed to a static side") {
    // A stream-stream join without an equality predicate can't be planned, so it keeps the
    // earlier plan, where the join above it is the only stream-stream join.
    def query(condition: Expression): LogicalPlan = staticRelation($"d".int)
      .join(streamingRelation($"e".int), joinType = Inner, Some($"d" === $"e"))
      .join(streamingRelation($"a".int), joinType = LeftSemi, condition = Some(condition))
      .analyze
    def pushedDown(condition: Expression): LogicalPlan = staticRelation($"d".int)
      .join(streamingRelation($"a".int), joinType = LeftSemi, condition = Some(condition))
      .join(streamingRelation($"e".int), joinType = Inner, Some($"d" === $"e")).analyze

    val range = $"a" > $"d" && $"a" < $"d" + 20
    comparePlans(Optimize.execute(query(range)), pushedDown(range))
    // With an equality next to the range, the join stays where it is.
    val withEquality = $"a" === $"d" && range
    comparePlans(Optimize.execute(query(withEquality)), query(withEquality))
  }

  test("SPARK-63326: a stream-stream LeftSemi join whose equalities are with constants is " +
      "still pushed to a static side") {
    // The columns k and t of the static side are defined as literals, so the optimizer moves
    // the equalities with them into filters: a join above would have no equality.
    def constants: LogicalPlan = staticRelation($"d".int)
      .select($"d", Literal(1).as("k"), Alias(Literal(2) + Literal(3), "t")())
    def query(condition: Expression): LogicalPlan = constants
      .join(streamingRelation($"e".int), joinType = Inner, Some($"d" === $"e"))
      .join(streamingRelation($"a".int), joinType = LeftSemi, condition = Some(condition))
      .analyze
    def pushedDown(condition: Expression): LogicalPlan = constants
      .join(streamingRelation($"a".int), joinType = LeftSemi, condition = Some(condition))
      .join(streamingRelation($"e".int), joinType = Inner, Some($"d" === $"e")).analyze

    val allConstants = $"a" === $"k" && $"a" === $"t"
    comparePlans(Optimize.execute(query(allConstants)), pushedDown(allConstants))
    // An equality with a column that is not a constant keeps the join above.
    val oneKey = $"a" === $"k" && $"a" === $"d"
    comparePlans(Optimize.execute(query(oneKey)), query(oneKey))
  }

  test("SPARK-63326: only a column that no expression computes is a join key") {
    def literal: LogicalPlan = staticRelation($"d".int).select($"d", Literal(1).as("k"))
    def semiOver(staticSide: LogicalPlan, condition: Expression,
        right: LogicalPlan = streamingRelation($"a".int)): LogicalPlan = staticSide
      .join(streamingRelation($"e".int), joinType = Inner, Some($"d" === $"e"))
      .join(right, joinType = LeftSemi, condition = Some(condition)).analyze
    // Whether the stateful semi join stays above the stream-static join, or is pushed onto its
    // static side as before.
    def staysAbove(query: LogicalPlan): Boolean = Optimize.execute(query)
      .collectFirst { case j @ Join(_, _, LeftSemi, _, _) => j.isStateful }.get

    // A column that the static side reads unchanged, renames or casts counts as a key.
    Seq(
      staticRelation($"d".int).select($"d", $"d".as("k")),
      staticRelation($"d".int).select($"d", $"d".cast(LongType).as("k"))).foreach { side =>
      assert(staysAbove(semiOver(side, $"a" === $"k")), side)
    }
    // A Union takes its columns from its first child, and no rule folds them, so it counts as
    // a key although the first child defines it as a literal.
    def union: LogicalPlan = Union(Seq(literal,
      staticRelation($"f".int).select($"f".as("d"), $"f".as("k"))))
    assert(staysAbove(semiOver(union, $"a" === $"k")))
    // A value that the static side computes might fold into a constant in a later rule, such as
    // the null check of a column that is not nullable, so it is not a key: the join is pushed
    // onto the static side as before.
    Seq(
      literal,
      staticRelation($"d".int).select($"d", ($"d" + 1).as("k")),
      staticRelation($"d".int).select($"d", Coalesce(Seq(Literal(1), $"d")).as("k")),
      staticRelation($"d".int).select($"d", $"d".isNotNull.cast(IntegerType).as("k")))
      .foreach { side =>
        assert(!staysAbove(semiOver(side, $"a" === $"k")), side)
      }
    // So is a literal of the null-supplying side of an outer join.
    def outer: LogicalPlan = staticRelation($"g".int)
      .join(literal, joinType = LeftOuter, condition = Some($"g" === $"d"))
      .select($"g".as("d"), $"k")
    assert(!staysAbove(semiOver(outer, $"a" === $"k")))
    // A literal column of the right input stays a key: the plan of that input differs between
    // micro-batches, so the decision does not read it.
    def literalRight: LogicalPlan = streamingRelation($"b".int).select(Literal(1).as("a"))
    assert(staysAbove(semiOver(staticRelation($"d".int).select($"d".as("d"), $"d".as("k")),
      $"a" === $"k", literalRight)))
  }

  test("SPARK-40628: Do not push complex left semi/anti join condition through project") {
    val originalQuery = testRelation
      .select(($"a" + 1).as("new_a"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"new_a" === $"d"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), originalQuery)
  }
}
