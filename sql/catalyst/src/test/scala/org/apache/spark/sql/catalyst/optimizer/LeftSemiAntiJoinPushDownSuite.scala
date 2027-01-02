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

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{CollectList, First}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.catalyst.statsEstimation.StatsTestPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, DoubleType, IntegerType, ObjectType, SqlObjectType,
  StringType, StructField, StructType}

class LeftSemiAntiJoinPushDownSuite extends PlanTest {

  // A Union of the plan that the user wrote, as a streaming query tags it when it starts.
  private def userUnion(children: LogicalPlan*): Union = {
    val union = Union(children)
    union.setTagValue(PushDownLeftSemiAntiJoin.USER_STREAMING_UNION, true)
    union
  }

  // Whether a new query keeps one join for the stream-stream left semi join in `plan`.
  private def cannotSplit(
      plan: LogicalPlan,
      canPushThroughAggregate: Boolean = false,
      prunesEmptyUnionChildren: Boolean = false): Boolean =
    PushDownLeftSemiAntiJoin.hasStatefulLeftSemiJoinThatCannotBeSplit(
      plan, canPushThroughAggregate, prunesEmptyUnionChildren)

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

  for {
    evalType <- Seq(PythonEvalType.SQL_TABLE_UDF, PythonEvalType.SQL_ARROW_TABLE_UDF)
    joinType <- Seq(LeftSemi, LeftAnti)
    predicate <- Seq("false", "null", "none", "key")
  } {
    test(s"SPARK-61734: $joinType stays above Python UDTF $evalType with $predicate") {
      val key = testRelation.output.head
      val sorted = Sort(Seq(SortOrder(key, Ascending)), global = false, testRelation)
      val schema = StructType(Seq(StructField("n", IntegerType)))
      val function = PythonUDTF(
        "partition_count", null, schema, None,
        Seq(CreateNamedStruct(Seq(Literal("a"), key))),
        evalType, udfDeterministic = true,
        pythonUDTFPartitionColumnIndexes = Some(PythonUDTFPartitionColumnIndexes(Seq(0))),
        tableArguments = Some(Seq(true)))
      val generated = Generate(
        function, Nil, outer = false, None, Seq(AttributeReference("n", IntegerType)()), sorted)
      val condition = predicate match {
        case "false" => Some(Literal.FalseLiteral)
        case "null" => Some(Literal(null, BooleanType))
        case "none" => None
        case "key" => Some(EqualTo(key, testRelation1.output.head))
      }
      val original = Join(generated, testRelation1, joinType, condition, JoinHint.NONE)
      comparePlans(PushDownLeftSemiAntiJoin(original), original)
    }
  }

  for (joinType <- Seq(LeftSemi, LeftAnti)) {
    test(s"SPARK-61734: $joinType still pushes through native Generate") {
      val generated = Generate(
        Explode(CreateArray(Seq(Literal(1), Literal(2)))), Nil, outer = false, None,
        Seq(AttributeReference("value", IntegerType)()), testRelation)
      val condition = Some(EqualTo(testRelation.output.head, testRelation1.output.head))
      val original = Join(generated, testRelation1, joinType, condition, JoinHint.NONE)
      val expected = generated.copy(
        child = Join(testRelation, testRelation1, joinType, condition, JoinHint.NONE))
      comparePlans(PushDownLeftSemiAntiJoin(original), expected)
    }
  }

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

  test("SPARK-62164: Window: join pushdown with an OBJECT as partition key") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      // Equal values with a DOUBLE can be stored differently.
      for {
        (attributeType, pushed) <- Seq(IntegerType -> true, DoubleType -> false)
        joinType <- Seq(LeftSemi, LeftAnti)
      } {
        val key = AttributeReference("k", SqlObjectType(Array(StructField("a", attributeType))))()
        val relation = LocalRelation(key, $"i".int)
        val window = windowExpr(count($"i"), windowSpec(key :: Nil, Nil, UnspecifiedFrame)).as("w")
        def plan(child: LogicalPlan): LogicalPlan = child.window(window :: Nil, key :: Nil, Nil)
        def join(child: LogicalPlan): LogicalPlan = child.join(
          testRelation1, joinType, Some(key.cast(StringType) === $"d".cast(StringType)))
        val expected = if (pushed) plan(join(relation)) else join(plan(relation))
        comparePlans(Optimize.execute(join(plan(relation)).analyze), expected.analyze)
      }

      // A condition on another partition column is still moved.
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val key = AttributeReference("k", SqlObjectType(Array(StructField("a", DoubleType))))()
        val i = AttributeReference("i", IntegerType)()
        val relation = LocalRelation(key, i)
        val keys = Seq(key, i)
        val window = windowExpr(count(i), windowSpec(keys, Nil, UnspecifiedFrame)).as("w")
        def plan(child: LogicalPlan): LogicalPlan = child.window(window :: Nil, keys, Nil)
        def join(child: LogicalPlan): LogicalPlan =
          child.join(testRelation1, joinType, Some(i === $"d"))
        comparePlans(
          Optimize.execute(join(plan(relation)).analyze), plan(join(relation)).analyze)
      }
    }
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

  test("SPARK-62903: Union: stream-stream LeftSemi join is pushed below a streaming Union") {
    val left1 = LocalRelation(Seq($"a".int), isStreaming = true)
    val left2 = LocalRelation(Seq($"x".int), isStreaming = true)
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    // A new plan for each run, as the optimizer skips a rule on a plan it did not change before.
    def query(right: LogicalPlan): LogicalPlan = userUnion(left1, left2)
      .join(right, joinType = LeftSemi, condition = Some($"a" === right.output.head)).analyze
    def pushedDown(right: LogicalPlan): LogicalPlan = Union(Seq(
      left1.join(right, joinType = LeftSemi, condition = Some($"a" === right.output.head)),
      left2.join(right, joinType = LeftSemi, condition = Some($"x" === right.output.head))))
      .analyze

    // A new query plans one join per Union child, as Spark 4.3 does (SPARK-62903).
    comparePlans(Optimize.execute(query(streamingRight)), pushedDown(streamingRight))
    // A checkpoint written by a build with SPARK-62478 keeps the join above the Union.
    withSQLConf(
        SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key -> "false") {
      comparePlans(Optimize.execute(query(streamingRight)), query(streamingRight))
    }
    // So does a Union that is not of the user's plan, for example one that a source returns in
    // the plan of a micro-batch: its number of children can change between micro-batches.
    def sourceUnion: LogicalPlan = Union(Seq(left1, left2))
      .join(streamingRight, joinType = LeftSemi, condition = Some($"a" === $"d")).analyze
    comparePlans(Optimize.execute(sourceUnion), sourceUnion)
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

    // A checkpoint written before SPARK-62478 pushes it down, also below a Union that is not of
    // the user's plan: it planned one join per child of such a Union too.
    withSQLConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key -> "true",
        SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key -> "false") {
      comparePlans(Optimize.execute(query(streamingRight)), pushedDown(streamingRight))
      comparePlans(Optimize.execute(sourceUnion), Union(Seq(
        left1.join(streamingRight, joinType = LeftSemi, condition = Some($"a" === $"d")),
        left2.join(streamingRight, joinType = LeftSemi, condition = Some($"x" === $"d"))))
        .analyze)
    }
  }

  test("SPARK-62903: Union: the split follows the query's decision on copies of the right input") {
    val left1 = LocalRelation(Seq($"a".int), isStreaming = true)
    val left2 = LocalRelation(Seq($"x".int), isStreaming = true)
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    // A static leaf that is not an in-memory relation, such as a table.
    val staticTable = StatsTestPlan(Seq($"g".int), 1, AttributeMap(Seq.empty[(Attribute,
      ColumnStat)]))
    val staticLocal = LocalRelation(Seq($"h".int))
    val streamingDoubles = LocalRelation(Seq($"k".int, $"x".double), isStreaming = true)
    def query(right: LogicalPlan): LogicalPlan = userUnion(left1, left2)
      .join(right, joinType = LeftSemi, condition = Some($"a" === right.output.head)).analyze
    def staysAboveUnion(plan: LogicalPlan): Boolean = plan.exists {
      case Join(_: Union, _, LeftSemi, _, _) => true
      case _ => false
    }
    val sameRows = Seq(
      streamingRight.where($"d" > 0).select(($"d" + 1).as("d1")),
      streamingRight.union(LocalRelation(Seq($"e".int), isStreaming = true)),
      streamingRight.repartition(2),
      streamingRight.orderBy($"d".asc),
      // A limit and a sample have no single correct answer: each copy gives a valid one.
      streamingRight.limit(1),
      streamingRight.sample(0.0, 0.5, withReplacement = false, 1L),
      staticLocal.limit(1).join(streamingRight,
        condition = Some(streamingRight.output.head === $"h")),
      Distinct(streamingRight),
      // Each copy deduplicates the same rows, and builds the same state.
      streamingRight.deduplicate(streamingRight.output.head),
      DeduplicateWithinWatermark(streamingRight.output.take(1), streamingRight.where($"d" > 0)),
      // A join with a static input, in memory or a table that Spark 4.3 read in each copy.
      streamingRight.join(staticLocal, joinType = LeftOuter,
        condition = Some(streamingRight.output.head === $"h")),
      streamingRight.join(staticTable, condition = Some(streamingRight.output.head === $"g")),
      // A stream-stream join owns its state, and builds the same state in every copy.
      streamingRight.join(LocalRelation(Seq($"f".int), isStreaming = true),
        condition = Some(streamingRight.output.head === $"f")),
      // An aggregation builds the same state from the same rows, as in Spark 4.3.
      streamingRight.groupBy($"d")(count($"d").as("c")),
      streamingDoubles.groupBy($"k")(min($"x").as("lo")),
      // Aggregate functions that depend on the order of their rows can differ in two copies, as
      // in Spark 4.3, such as a sum of doubles.
      streamingDoubles.groupBy($"k")(sum($"x").as("s")),
      streamingRight.groupBy($"d")($"d",
        Alias(First($"d", ignoreNulls = false).toAggregateExpression(), "f")()),
      streamingRight.groupBy($"d")($"d", Alias(CollectList($"d").toAggregateExpression(), "l")()))
    val differentRows = Seq(
      streamingRight.where(Rand(Literal(1L)) > 0.5),
      streamingRight.select($"d", (Rand(Literal(1L)) > 0.5).as("p")))
    sameRows.foreach { right =>
      assert(PushDownLeftSemiAntiJoin.canCopyRightInput(right.analyze), right)
    }
    differentRows.foreach { right =>
      assert(!PushDownLeftSemiAntiJoin.canCopyRightInput(right.analyze), right)
    }
    // The optimizer follows only the conf that the query records when it first starts, so that
    // no micro-batch decides differently: false when a right input fails the check.
    (sameRows ++ differentRows).foreach { right =>
      assert(!staysAboveUnion(Optimize.execute(query(right))), right)
      withSQLConf(
          SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION.key -> "false") {
        assert(staysAboveUnion(Optimize.execute(query(right))), right)
      }
    }
    assert(cannotSplit(
      query(streamingRight.where(Rand(Literal(1L)) > 0.5))))
    assert(!cannotSplit(
      query(streamingRight)))
    // A Union input that holds a stream-stream join that the split semi join would be pushed
    // through: the query keeps one join. A full outer join becomes a left or right outer join
    // once the semi join's condition gives one of its sides a not-null filter, so it counts too.
    // So does a join of a streaming plan with a static one, of any type: the split semi join can
    // move onto the static side, where it keeps no state and outputs its rows in every
    // micro-batch.
    val other = LocalRelation(Seq($"y".int), isStreaming = true)
    def withInput(input: LogicalPlan): LogicalPlan = Union(Seq(left1, input))
      .join(streamingRight, joinType = LeftSemi,
        condition = Some($"a" === streamingRight.output.head)).analyze
    Seq[JoinType](Inner, LeftOuter, RightOuter, FullOuter).foreach { joinType =>
      assert(cannotSplit(withInput(
        left2.join(other, joinType, Some($"x" === $"y")).select($"x".as("x")))), joinType)
    }
    val staticSide = testRelation1.select($"d".as("z"))
    Seq[JoinType](Inner, LeftOuter, RightOuter, FullOuter).foreach { joinType =>
      assert(cannotSplit(withInput(
        left2.join(staticSide, joinType, Some($"x" === $"z")).select($"x".as("x")))), joinType)
      assert(cannotSplit(withInput(
        staticSide.join(left2, joinType, Some($"x" === $"z")).select($"x".as("x")))), joinType)
    }
    // A stream-stream left semi join in a Union input is split, as the split semi join is not
    // pushed through it.
    assert(!cannotSplit(withInput(
      left2.join(other, LeftSemi, Some($"x" === $"y")).select($"x".as("x")))))
    // A relation that is not streaming, also in the plan of a subquery expression, keeps one
    // join: each micro-batch's optimizer rewrites a LATERAL subquery, or a correlated scalar
    // subquery, into a join of the stream with the static plan, and the split semi join can then
    // move onto the static side.
    val outer = left2.output.head
    val lateral = LateralJoin(left2, LateralSubquery(
      testRelation1.where($"d" === OuterReference(outer)).select($"d".as("z")), Seq(outer)),
      Inner, None)
    assert(cannotSplit(withInput(lateral.select($"x".as("x")))))
    val scalar = ScalarSubquery(
      testRelation1.where($"d" === OuterReference(outer)).groupBy()(max($"d").as("m")),
      Seq(outer))
    assert(cannotSplit(withInput(left2.select($"x".as("x"), scalar.as("m")).select($"x".as("x")))))
    // A union input of a static relation alone is read in each micro-batch by its own join.
    assert(cannotSplit(withInput(testRelation1.select($"d".as("x")))))
    // A union of static tables outside the streaming union, such as the static side of a
    // stream-static join, is not a streaming union input: no join is split over it.
    val staticUnion = Union(Seq(testRelation1.select($"d".as("z")),
      testRelation2.select($"e".as("z"))))
    assert(!cannotSplit(Union(Seq(left1, left2.select($"x".as("a"))))
      .join(staticUnion, Inner, Some($"a" === $"z"))
      .join(streamingRight, joinType = LeftSemi,
        condition = Some($"a" === streamingRight.output.head)).analyze))
    // A union input that joins two static plans keeps one join too, as it reads static
    // relations.
    assert(cannotSplit(withInput(
      testRelation1.join(testRelation2, Inner, Some($"d" === $"e")).select($"d".as("x")))))
    // A Union input that holds a streaming aggregation, also below a projection: when the query
    // allows a stateful join below an aggregation, a split semi join would move below it in a
    // micro-batch in which the right input has no data. By default a stateful join stays above
    // a streaming aggregate (SPARK-63142), so the query splits. A batch aggregation of a static
    // relation is not a streaming one.
    val streamingAgg = LocalRelation(Seq($"x".int, $"y".int), isStreaming = true)
      .groupBy($"x")($"x".as("x"), count($"y").as("n"))
    val aggInputs = Seq(
      streamingAgg.select($"x".as("x")),
      streamingAgg.select($"x".as("x"), $"n").where($"n" > 0).select($"x".as("x")))
    aggInputs.foreach { input =>
      assert(cannotSplit(withInput(input), canPushThroughAggregate = true), input)
      assert(!cannotSplit(withInput(input)), input)
    }
    // A batch aggregation of a static relation is not a streaming one, but it reads a static
    // relation, which keeps one join whatever the aggregate setting is.
    assert(cannotSplit(withInput(
      testRelation1.groupBy($"d")($"d".as("x"), count($"d").as("n")).select($"x".as("x")))))
  }

  test("SPARK-62903: canCopyRightInput rejects windows, operators that run user code and CTE " +
      "references") {
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    val rowNumber = WindowExpression(RowNumber(), WindowSpecDefinition(
      Nil, Seq($"d".asc), SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow)))
    val objectAttr = AttributeReference("obj", ObjectType(classOf[Object]))()
    Seq[LogicalPlan](
      streamingRight.window(Seq(rowNumber.as("rn")), Nil, Seq($"d".asc)),
      MapPartitions(identity, objectAttr, streamingRight),
      CTERelationRef(0L, _resolved = true, streamingRight.output, isStreaming = true)
    ).foreach { right =>
      assert(!PushDownLeftSemiAntiJoin.canCopyRightInput(right), right)
    }
    // The plans of subquery expressions are checked as well: each split join gets its own copy of
    // such a plan.
    val staticKeys = LocalRelation(Seq($"s".int))
    val ranked = staticKeys.window(Seq(rowNumber.as("rn")), Nil, Seq($"s".asc))
    val mapped = MapPartitions(identity, objectAttr, staticKeys)
    def inSubquery(subquery: LogicalPlan): LogicalPlan = streamingRight.where(
      InSubquery(Seq(streamingRight.output.head), ListQuery(subquery)))
    def exists(subquery: LogicalPlan): LogicalPlan =
      streamingRight.where(Exists(subquery))
    Seq(inSubquery(ranked), inSubquery(mapped), exists(ranked), exists(mapped)).foreach { right =>
      assert(!PushDownLeftSemiAntiJoin.canCopyRightInput(right), right)
    }
    // A subquery over a static relation through projections, filters and a deterministic
    // aggregation passes.
    val plain = staticKeys.where($"s" > 0).select($"s".as("s")).groupBy($"s")($"s")
    Seq(inSubquery(plain), exists(plain)).foreach { right =>
      assert(PushDownLeftSemiAntiJoin.canCopyRightInput(right), right)
    }
  }

  test("SPARK-62903: canCopyRightInput accepts generators, Expand, rebalance, hints, Intersect " +
      "and Except with deterministic expressions") {
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    val batchRight = LocalRelation(Seq($"d".int))
    val generated = AttributeReference("g", IntegerType)()
    def generate(generator: Generator): LogicalPlan =
      Generate(generator, Nil, outer = false, None, Seq(generated), streamingRight)
    def expand(value: Expression): LogicalPlan = Expand(
      Seq(Seq(streamingRight.output.head, Literal(1)), Seq(value, Literal(2))),
      Seq(AttributeReference("d2", IntegerType)(), AttributeReference("gid", IntegerType)()),
      streamingRight)
    val array = CreateArray(Seq(streamingRight.output.head, Literal(5)))
    val sameRows = Seq[LogicalPlan](
      generate(Explode(array)),
      expand(streamingRight.output.head + 1),
      RebalancePartitions(Seq(streamingRight.output.head), streamingRight),
      ResolvedHint(streamingRight, HintInfo()),
      Intersect(streamingRight, batchRight, isAll = false),
      Except(streamingRight, batchRight, isAll = false))
    sameRows.foreach { right =>
      assert(PushDownLeftSemiAntiJoin.canCopyRightInput(right), right)
    }
    // The same Generate and Expand with a non-deterministic expression fail the check.
    Seq[LogicalPlan](
      generate(Explode(CreateArray(Seq(Cast(Rand(Literal(1L)) * 10, IntegerType))))),
      expand(Cast(Rand(Literal(1L)) * 10, IntegerType))).foreach { right =>
      assert(!PushDownLeftSemiAntiJoin.canCopyRightInput(right), right)
    }
  }

  test("SPARK-62903: a stream-stream left semi join without a Union has nothing to split") {
    val left1 = LocalRelation(Seq($"a".int), isStreaming = true)
    val left2 = LocalRelation(Seq($"x".int), isStreaming = true)
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    val differentRows = streamingRight.where(Rand(Literal(1L)) > 0.5)
    def semi(left: LogicalPlan, right: LogicalPlan): LogicalPlan = left
      .join(right, joinType = LeftSemi, condition = Some(left.output.head === $"d")).analyze
    // The right input fails the copy check, which only matters when the join has a Union.
    assert(!cannotSplit(
      semi(left1, differentRows)))
    assert(cannotSplit(
      semi(userUnion(left1, left2), differentRows)))
    // A Union of batch relations has nothing to split either: a streaming relation joined with it
    // makes the semi join stateful, so only the check that the Union is streaming decides.
    val batchUnion = Union(Seq(LocalRelation(Seq($"a".int)), LocalRelation(Seq($"x".int))))
    assert(!cannotSplit(semi(left1.join(batchUnion), differentRows)))
  }

  test("SPARK-62903: a query that lets the optimizer prune a union input without data keeps " +
      "one join") {
    val left1 = LocalRelation(Seq($"a".int), isStreaming = true)
    val left2 = LocalRelation(Seq($"x".int), isStreaming = true)
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    def semi(left: LogicalPlan): LogicalPlan = left
      .join(streamingRight, joinType = LeftSemi, condition = Some(left.output.head === $"d"))
      .analyze
    // The right input passes the copy rule and no union input holds a join or an aggregation, so
    // the query splits unless the optimizer can remove a union input without data.
    assert(!cannotSplit(semi(userUnion(left1, left2))))
    assert(cannotSplit(semi(userUnion(left1, left2)), prunesEmptyUnionChildren = true))
    // A stream-stream left semi join without a streaming Union has nothing to split.
    assert(!cannotSplit(semi(left1), prunesEmptyUnionChildren = true))
  }

  test("SPARK-62903: a DISTINCT of a stream in a Union input is split unless a join can move " +
      "below an aggregate") {
    val left1 = LocalRelation(Seq($"a".int), isStreaming = true)
    val streamingRight = LocalRelation(Seq($"d".int), isStreaming = true)
    val streamingInput = LocalRelation(Seq($"x".int), isStreaming = true)
    val staticInput = LocalRelation(Seq($"x".int))
    def withInput(input: LogicalPlan): LogicalPlan = userUnion(left1, input)
      .join(streamingRight, joinType = LeftSemi, condition = Some($"a" === $"d")).analyze
    // The analyzed plan of a SQL `SELECT DISTINCT` or `UNION` is a Distinct, which the optimizer
    // replaces with an aggregation before this rule runs.
    Seq[LogicalPlan](
      Distinct(streamingInput),
      Distinct(streamingInput).select($"x".as("x"))).foreach { input =>
      assert(cannotSplit(withInput(input), canPushThroughAggregate = true), input)
      assert(!cannotSplit(withInput(input)), input)
    }
    // A Distinct of a static relation is not a streaming aggregation, but it reads a static
    // relation, which keeps one join whatever the aggregate setting is.
    assert(cannotSplit(withInput(Distinct(staticInput))))
    assert(cannotSplit(withInput(Distinct(staticInput)), canPushThroughAggregate = true))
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

  test("SPARK-40628: Do not push complex left semi/anti join condition through project") {
    val originalQuery = testRelation
      .select(($"a" + 1).as("new_a"))
      .join(testRelation1, joinType = LeftSemi, condition = Some($"new_a" === $"d"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), originalQuery)
  }
}
