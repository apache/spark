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

import scala.reflect.runtime.universe.TypeTag

import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftSemi, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DoubleType, IntegerType, MetadataBuilder, StringType, StructType, TimestampType}

class ColumnPruningSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("Column pruning", FixedPoint(100),
      PushPredicateThroughNonJoin,
      ColumnPruning,
      RemoveNoopOperators,
      CollapseProject) :: Nil
  }

  test("Column pruning for an external lookup join keeps the lookup columns its parent reads") {
    val stream = LocalRelation($"id".int, $"label".string)
    val lookup = LocalRelation($"key".int, $"value".string, $"extra".string)
    val Seq(streamId, label) = stream.output
    val Seq(lookupKey, value, _) = lookup.output
    val condition = Some(streamId === lookupKey)
    val noCache =
      ExternalLookupCacheOptions(enabled = false, maxBytes = 1, ttlMillis = 0)
    val join = ExternalLookupJoin(stream, lookup, Inner, condition, noCache, lookup.output)

    val optimized = Optimize.execute(Project(Seq(label, value), join))
    val correctAnswer = Project(Seq(label, value),
      ExternalLookupJoin(stream, Project(Seq(lookupKey, value), lookup), Inner, condition,
        noCache, Seq(value)))
    comparePlans(optimized, correctAnswer)
  }

  test("Column pruning for an external lookup semi or anti join keeps no lookup column") {
    val stream = LocalRelation($"id".int, $"label".string)
    val lookup = LocalRelation($"key".int, $"value".string)
    val streamId = stream.output.head
    val lookupKey = lookup.output.head
    val condition = Some(streamId === lookupKey)
    val noCache =
      ExternalLookupCacheOptions(enabled = false, maxBytes = 1, ttlMillis = 0)
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val join = ExternalLookupJoin(stream, lookup, joinType, condition, noCache, lookup.output)
      val correctAnswer = ExternalLookupJoin(
        stream, Project(Seq(lookupKey), lookup), joinType, condition, noCache, Seq.empty)
      comparePlans(Optimize.execute(join), correctAnswer)
    }
  }

  test("Column pruning for Generate when Generate.unrequiredChildIndex = child.output") {
    val input = LocalRelation($"a".int, $"b".int, $"c".array(StringType))

    val query =
      input
        .generate(Explode($"c"), outputNames = "explode" :: Nil)
        .select($"c", $"explode")
        .analyze

    val optimized = Optimize.execute(query)

    val correctAnswer =
      input
        .select($"c")
        .generate(Explode($"c"), outputNames = "explode" :: Nil)
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Column pruning for Generate computes the pass-through positions for the pruned child") {
    // The generator no longer reads `arr`, as after FoldablePropagation, but the pass-through
    // positions of the Generate still leave `arr` out. The Project reads the whole output.
    val input = LocalRelation($"arr".array(IntegerType), $"k".int)
    val generator = Explode(CreateArray(Seq(Literal(1), Literal(2))))
    val query =
      input
        .generate(generator, unrequiredChildIndex = Seq(0), outputNames = "x" :: Nil)
        .select($"k", $"x")
        .analyze

    // One pass of the rule prunes `arr` and computes the positions for the pruned child, so the
    // Generate still passes `k` through. A later pass must not be needed to repair them.
    val pruned = ColumnPruning(query)
    val generate = pruned.collectFirst { case g: Generate => g }.get
    assert(generate.child.output.map(_.name) == Seq("k"))
    assert(generate.requiredChildOutput.map(_.name) == Seq("k"))
    assert(pruned.missingInput.isEmpty)

    val optimized = Optimize.execute(query)

    val correctAnswer =
      input
        .select($"k")
        .generate(generator, outputNames = "x" :: Nil)
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Fill Generate.unrequiredChildIndex if possible") {
    val input = LocalRelation($"b".array(StringType))

    val query =
      input
        .generate(Explode($"b"), outputNames = "explode" :: Nil)
        .select(($"explode" + 1).as("result"))
        .analyze

    val optimized = Optimize.execute(query)

    val correctAnswer =
      input
        .generate(Explode($"b"), unrequiredChildIndex = input.output.zipWithIndex.map(_._2),
          outputNames = "explode" :: Nil)
         .select(($"explode" + 1).as("result"))
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Another fill Generate.unrequiredChildIndex if possible") {
    val input = LocalRelation($"a".int, $"b".int, $"c1".string, $"c2".string)

    val query =
      input
        .generate(Explode(CreateArray(Seq($"c1", $"c2"))), outputNames = "explode" :: Nil)
        .select($"a", $"c1", $"explode")
        .analyze

    val optimized = Optimize.execute(query)

    val correctAnswer =
      input
        .select($"a", $"c1", $"c2")
        .generate(Explode(CreateArray(Seq($"c1", $"c2"))),
          unrequiredChildIndex = Seq(2),
          outputNames = "explode" :: Nil)
        .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-62702: Nested column aliasing keeps Generate.unrequiredChildIndex " +
      "on the same columns") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val structType = StructType.fromDDL("x int, y int, z int")
      // The Project reads the nested fields
      val query1 =
        LocalRelation($"s".struct(structType), $"arr".array(IntegerType))
          .generate(Explode($"arr"), unrequiredChildIndex = Seq(1), outputNames = "explode" :: Nil)
          .select($"s".getField("x"), $"s".getField("y"), $"explode")
          .analyze
      // Only the generator reads the nested fields
      val query2 =
        LocalRelation($"s".struct(structType), $"k".long, $"u".int)
          .generate(Explode(CreateArray(Seq($"s".getField("x"), $"s".getField("y"), $"u"))),
            outputNames = "explode" :: Nil)
          .select($"explode", $"k")
          .analyze

      Seq(
        query1 -> Seq("arr"),
        query2 -> Seq("_extract_x", "_extract_y", "u")
      ).foreach { case (query, unrequiredColumns) =>
        val optimized = ColumnPruning(query)
        val g = optimized.collectFirst { case g: Generate => g }.get
        assert(g.unrequiredChildIndex.map(g.child.output(_).name) === unrequiredColumns)
        assert(LogicalPlanIntegrity.validateNoDanglingReferences(optimized).isEmpty)
      }
    }
  }

  test("SPARK-62702: Keep a child column the generator no longer reads while nested column " +
      "aliasing rewrites the Generate") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val elementType = StructType.fromDDL("a int, b int, c int")
      val input =
        LocalRelation($"k".long, $"arr1".array(elementType), $"arr2".array(elementType))
      // The generator no longer reads `arr2`, e.g. after SimplifyConditionals. Pruning it would
      // change the state schema of a streaming operator below that outputs it.
      val query =
        input
          .generate(Explode($"arr1"), unrequiredChildIndex = Seq(1, 2),
            outputNames = "explode" :: Nil)
          .select($"explode".getField("a"), $"explode".getField("b"), $"k")
          .analyze

      comparePlans(Optimize.execute(query), query)
    }
  }

  test("Nested column pruning for Generate") {
    def runTest(
        origGenerator: Generator,
        replacedGenerator: Seq[String] => Generator,
        aliasedExprs: Seq[String] => Seq[Expression],
        unrequiredChildIndex: Seq[Int],
        generatorOutputNames: Seq[String]): Unit = {
      withSQLConf(SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "true") {
        val structType = StructType.fromDDL("d double, e array<string>, f double, g double, " +
          "h array<struct<h1: int, h2: double>>")
        val input = LocalRelation($"a".int, $"b".int, $"c".struct(structType))
        val generatorOutputs = generatorOutputNames.map(UnresolvedAttribute(_))

        val selectedExprs = Seq(UnresolvedAttribute("a"), $"c".getField("d")) ++
          generatorOutputs

        val query =
          input
            .generate(origGenerator, outputNames = generatorOutputNames)
            .select(selectedExprs: _*)
            .analyze

        val optimized = Optimize.execute(query)

        val aliases = NestedColumnAliasingSuite.collectGeneratedAliases(optimized).toSeq

        val selectedFields = UnresolvedAttribute("a") +: aliasedExprs(aliases)
        val finalSelectedExprs = Seq(UnresolvedAttribute("a"), $"${aliases(0)}".as("c.d")) ++
          generatorOutputs

        val correctAnswer =
          input
            .select(selectedFields: _*)
            .generate(replacedGenerator(aliases),
              unrequiredChildIndex = unrequiredChildIndex,
              outputNames = generatorOutputNames)
            .select(finalSelectedExprs: _*)
            .analyze

        comparePlans(optimized, correctAnswer)
      }
    }

    runTest(
      Explode($"c".getField("e")),
      aliases => Explode($"${aliases(1)}".as("c.e")),
      aliases => Seq($"c".getField("d").as(aliases(0)), $"c".getField("e").as(aliases(1))),
      Seq(2),
      Seq("explode")
    )
    runTest(Stack(2 :: $"c".getField("f") :: $"c".getField("g") :: Nil),
      aliases => Stack(2 :: $"${aliases(1)}".as("c.f") :: $"${aliases(2)}".as("c.g") :: Nil),
      aliases => Seq(
        $"c".getField("d").as(aliases(0)),
        $"c".getField("f").as(aliases(1)),
        $"c".getField("g").as(aliases(2))),
      Seq(2, 3),
      Seq("stack")
    )
    runTest(
      PosExplode($"c".getField("e")),
      aliases => PosExplode($"${aliases(1)}".as("c.e")),
      aliases => Seq($"c".getField("d").as(aliases(0)), $"c".getField("e").as(aliases(1))),
      Seq(2),
      Seq("pos", "explode")
    )
    runTest(
      Inline($"c".getField("h")),
      aliases => Inline($"${aliases(1)}".as("c.h")),
      aliases => Seq($"c".getField("d").as(aliases(0)), $"c".getField("h").as(aliases(1))),
      Seq(2),
      Seq("h1", "h2")
    )
  }

  test("Column pruning for Project on Sort") {
    val input = LocalRelation($"a".int, $"b".string, $"c".double)

    val query = input.orderBy($"b".asc).select($"a").analyze
    val optimized = Optimize.execute(query)

    val correctAnswer = input.select($"a", $"b").orderBy($"b".asc).select($"a").analyze

    comparePlans(optimized, correctAnswer)
  }

  test("Column pruning for Expand") {
    val input = LocalRelation($"a".int, $"b".string, $"c".double)
    val query =
      Aggregate(
        Seq($"aa", $"gid"),
        Seq(sum($"c").as("sum")),
        Expand(
          Seq(
            Seq($"a", $"b", $"c", Literal.create(null, StringType), 1),
            Seq($"a", $"b", $"c", $"a", 2)),
          Seq($"a", $"b", $"c", $"aa".int, $"gid".int),
          input)).analyze
    val optimized = Optimize.execute(query)

    val expected =
      Aggregate(
        Seq($"aa", $"gid"),
        Seq(sum($"c").as("sum")),
        Expand(
          Seq(
            Seq($"c", Literal.create(null, StringType), 1),
            Seq($"c", $"a", 2)),
          Seq($"c", $"aa".int, $"gid".int),
          Project(Seq($"a", $"c"),
            input))).analyze

    comparePlans(optimized, expected)
  }

  test("Column pruning on Filter") {
    val input = LocalRelation($"a".int, $"b".string, $"c".double)
    val plan1 = Filter($"a" > 1, input).analyze
    comparePlans(Optimize.execute(plan1), plan1)
    val query = Project($"a" :: Nil, Filter($"c" > Literal(0.0), input)).analyze
    comparePlans(Optimize.execute(query), query)
    val plan2 = Filter($"b" > 1, Project(Seq($"a", $"b"), input)).analyze
    val expected2 = Project(Seq($"a", $"b"), Filter($"b" > 1, input)).analyze
    comparePlans(Optimize.execute(plan2), expected2)
    val plan3 = Project(Seq($"a"), Filter($"b" > 1, Project(Seq($"a", $"b"), input))).analyze
    val expected3 = Project(Seq($"a"), Filter($"b" > 1, input)).analyze
    comparePlans(Optimize.execute(plan3), expected3)
  }

  test("Column pruning on except/intersect/distinct") {
    val input = LocalRelation($"a".int, $"b".string, $"c".double)
    val query = Project($"a" :: Nil, Except(input, input, isAll = false)).analyze
    comparePlans(Optimize.execute(query), query)

    val query2 = Project($"a" :: Nil, Intersect(input, input, isAll = false)).analyze
    comparePlans(Optimize.execute(query2), query2)
    val query3 = Project($"a" :: Nil, Distinct(input)).analyze
    comparePlans(Optimize.execute(query3), query3)
  }

  test("Column pruning on Project") {
    val input = LocalRelation($"a".int, $"b".string, $"c".double)
    val query = Project($"a" :: Nil, Project(Seq($"a", $"b"), input)).analyze
    val expected = Project(Seq($"a"), input).analyze
    comparePlans(Optimize.execute(query), expected)
  }

  test("Eliminate the Project with an empty projectList") {
    val input = OneRowRelation()
    val expected = Project(Literal(1).as("1") :: Nil, input).analyze

    val query1 =
      Project(Literal(1).as("1") :: Nil, Project(Literal(1).as("1") :: Nil, input)).analyze
    comparePlans(Optimize.execute(query1), expected)

    val query2 =
      Project(Literal(1).as("1") :: Nil, Project(Nil, input)).analyze
    comparePlans(Optimize.execute(query2), expected)

    // to make sure the top Project will not be removed.
    comparePlans(Optimize.execute(expected), expected)
  }

  test("column pruning for group") {
    val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)
    val originalQuery =
      testRelation
        .groupBy($"a")($"a", count($"b"))
        .select($"a")

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer =
      testRelation
        .select($"a")
        .groupBy($"a")($"a").analyze

    comparePlans(optimized, correctAnswer)
  }

  test("column pruning for group with alias") {
    val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)

    val originalQuery =
      testRelation
        .groupBy($"a")($"a" as "c", count($"b"))
        .select($"c")

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer =
      testRelation
        .select($"a")
        .groupBy($"a")($"a" as "c").analyze

    comparePlans(optimized, correctAnswer)
  }

  test("column pruning for Project(ne, Limit)") {
    val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)

    val originalQuery =
      testRelation
        .select($"a", $"b")
        .limit(2)
        .select($"a")

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer =
      testRelation
        .select($"a")
        .limit(2).analyze

    comparePlans(optimized, correctAnswer)
  }

  test("push down project past sort") {
    val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)
    val x = testRelation.subquery("x")

    // push down valid
    val originalQuery = {
      x.select($"a", $"b")
        .sortBy(SortOrder($"a", Ascending))
        .select($"a")
    }

    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer =
      x.select($"a")
        .sortBy(SortOrder($"a", Ascending)).analyze

    comparePlans(optimized, correctAnswer)

    // push down invalid
    val originalQuery1 = {
      x.select($"a", $"b")
        .sortBy(SortOrder($"a", Ascending))
        .select($"b")
    }

    val optimized1 = Optimize.execute(originalQuery1.analyze)
    val correctAnswer1 =
      x.select($"a", $"b")
        .sortBy(SortOrder($"a", Ascending))
        .select($"b").analyze

    comparePlans(optimized1, correctAnswer1)
  }

  test("Column pruning on Window with useless aggregate functions") {
    val input = LocalRelation($"a".int, $"b".string, $"c".double, $"d".int)
    val winSpec = windowSpec($"a" :: Nil, $"d".asc :: Nil, UnspecifiedFrame)
    val winExpr = windowExpr(count($"d"), winSpec)

    val originalQuery = input.groupBy($"a", $"c", $"d")($"a", $"c", $"d",
      winExpr.as("window")).select($"a", $"c")
    val correctAnswer = input.select($"a", $"c", $"d").groupBy($"a", $"c", $"d")($"a", $"c").analyze
    val optimized = Optimize.execute(originalQuery.analyze)

    comparePlans(optimized, correctAnswer)
  }

  test("Column pruning on Window with selected agg expressions") {
    val input = LocalRelation($"a".int, $"b".string, $"c".double, $"d".int)
    val winSpec = windowSpec($"a" :: Nil, $"b".asc :: Nil, UnspecifiedFrame)
    val winExpr = windowExpr(count($"b"), winSpec)

    val originalQuery =
      input.select($"a", $"b", $"c", $"d", winExpr.as("window"))
        .where($"window" > 1).select($"a", $"c")
    val correctAnswer =
      input.select($"a", $"b", $"c")
        .window(winExpr.as("window") :: Nil, $"a" :: Nil, $"b".asc :: Nil)
        .where($"window" > 1).select($"a", $"c").analyze
    val optimized = Optimize.execute(originalQuery.analyze)

    comparePlans(optimized, correctAnswer)
  }

  test("Column pruning on Window in select") {
    val input = LocalRelation($"a".int, $"b".string, $"c".double, $"d".int)
    val winSpec = windowSpec($"a" :: Nil, $"b".asc :: Nil, UnspecifiedFrame)
    val winExpr = windowExpr(count($"b"), winSpec)

    val originalQuery = input.select($"a", $"b", $"c", $"d",
      winExpr.as("window")).select($"a", $"c")
    val correctAnswer = input.select($"a", $"c").analyze
    val optimized = Optimize.execute(originalQuery.analyze)

    comparePlans(optimized, correctAnswer)
  }

  test("Column pruning on Union") {
    val input1 = LocalRelation($"a".int, $"b".string, $"c".double)
    val input2 = LocalRelation($"c".int, $"d".string, $"e".double)
    val query = Project($"b" :: Nil, Union(input1 :: input2 :: Nil)).analyze
    val expected = Union(Project($"b" :: Nil, input1) :: Project($"d" :: Nil, input2) :: Nil)
      .analyze
    comparePlans(Optimize.execute(query), expected)
  }

  private def watermarkedJoinInputs(): (LocalRelation, LocalRelation) = {
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000L).build()
    val left = LocalRelation(
      $"leftKey".int,
      AttributeReference("leftTime", TimestampType, metadata = metadata)(),
      $"leftExtra".int).copy(isStreaming = true)
    val right = LocalRelation(
      $"rightKey".int,
      AttributeReference("rightTime", TimestampType, metadata = metadata)(),
      $"rightExtra".int).copy(isStreaming = true)
    (left, right)
  }

  test("SPARK-60850: stream-stream join retains event time during column pruning") {
    val (left, right) = watermarkedJoinInputs()
    val join = Join(left, right, Inner,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    val query = Project(Seq(left.output.head), join)

    Seq(false, true).foreach { enabled =>
      withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> enabled.toString) {
        val kept = if (enabled) 2 else 1
        val expected = Project(Seq(left.output.head), join.copy(
          left = Project(left.output.take(kept), left),
          right = Project(right.output.take(kept), right)))
        comparePlans(Optimize.execute(query), expected)
        assert(!join.references.exists(_.metadata.contains(EventTimeWatermark.delayKey)))
      }
    }
  }

  test("SPARK-60850: left-semi right-input pruning retains event time") {
    val (left, right) = watermarkedJoinInputs()
    val join = Join(left, right, LeftSemi,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    Seq(false, true).foreach { enabled =>
      withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> enabled.toString) {
        val kept = if (enabled) 2 else 1
        comparePlans(Optimize.execute(join),
          join.copy(right = Project(right.output.take(kept), right)))
      }
    }
  }

  test("SPARK-60850: batch and stream-static joins keep their original pruning") {
    val (left, right) = watermarkedJoinInputs()
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      Seq((false, false), (true, false), (false, true)).foreach {
        case (leftStreaming, rightStreaming) =>
          val leftInput = left.copy(isStreaming = leftStreaming)
          val rightInput = right.copy(isStreaming = rightStreaming)
          val join = Join(leftInput, rightInput, Inner,
            Some(left.output.head === right.output.head), JoinHint.NONE)
          val query = Project(Seq(left.output.head), join)
          val expected = Project(Seq(left.output.head), join.copy(
            left = Project(left.output.take(1), leftInput),
            right = Project(right.output.take(1), rightInput)))
          comparePlans(Optimize.execute(query), expected)
      }
    }
  }

  test("SPARK-60850: actual event-time references are retained in either mode") {
    val (left, right) = watermarkedJoinInputs()
    val equality = left.output.head === right.output.head
    val condition = equality && (left.output(1) > right.output(1))
    Seq(false, true).foreach { enabled =>
      withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> enabled.toString) {
        Seq(
          (Some(condition), Seq(left.output.head)),
          (Some(equality), Seq(left.output(1), right.output(1)))).foreach {
          case (joinCondition, output) =>
            val join = Join(left, right, Inner, joinCondition, JoinHint.NONE)
            val expected = Project(output, join.copy(
              left = Project(left.output.take(2), left),
              right = Project(right.output.take(2), right)))
            comparePlans(Optimize.execute(Project(output, join)), expected)
        }
      }
    }
  }

  test("SPARK-60850: event-time aliases survive repeated column pruning") {
    val (left, right) = watermarkedJoinInputs()
    val aliased = Project(Seq(left.output.head, Alias(left.output(1), "aliasedTime")(),
      left.output(2)), left)
    val join = Join(aliased, right, Inner,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val optimized = Optimize.execute(Project(Seq(left.output.head), join))
      val optimizedJoin = optimized.collectFirst { case join: Join => join }.get
      assert(optimizedJoin.left.output.map(_.name) == Seq("leftKey", "aliasedTime"))
      assert(optimizedJoin.right.output.map(_.name) == Seq("rightKey", "rightTime"))
      comparePlans(Optimize.execute(optimized), optimized)
    }
  }

  test("SPARK-60850: column pruning does not resurrect explicitly removed event time") {
    val (left, right) = watermarkedJoinInputs()
    val projected = Project(Seq(left.output.head, left.output(2)), left)
    val join = Join(projected, right, Inner,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val optimized = Optimize.execute(Project(Seq(left.output.head), join))
      val optimizedJoin = optimized.collectFirst { case join: Join => join }.get
      assert(optimizedJoin.left.output == left.output.take(1))
      assert(optimizedJoin.right.output == right.output.take(2))
    }
  }

  test("SPARK-60850: chained joins keep legacy pruning") {
    val (left, right) = watermarkedJoinInputs()
    val third = right.newInstance()
    val first = Join(left, right, Inner,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    val projected = Project(left.output.take(2), first)
    val second = Join(projected, third, Inner,
      Some(left.output.head === third.output.head), JoinHint.NONE)
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val optimized = Optimize.execute(Project(Seq(left.output.head), second))
      val joins = optimized.collect { case join: Join => join }
      assert(joins.size == 2)
      joins.flatMap(_.children).foreach { input =>
        assert(!input.output.exists(_.metadata.contains(EventTimeWatermark.delayKey)))
        assert(!input.output.exists(_.name.endsWith("Extra")))
      }
      comparePlans(Optimize.execute(optimized), optimized)
    }
  }

  test("SPARK-60850: join followed by aggregation keeps legacy pruning") {
    val (left, right) = watermarkedJoinInputs()
    val join = Join(left, right, Inner,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    val aggregate = Aggregate(Seq(left.output.head), Seq(left.output.head), join)
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val optimized = Optimize.execute(aggregate)
      val optimizedJoin = optimized.collectFirst { case j: Join => j }.get
      assert(optimizedJoin.left.output == Seq(left.output.head))
      assert(optimizedJoin.right.output == Seq(right.output.head))
    }
  }

  test("SPARK-60850: joins with residual predicates keep legacy pruning") {
    val (left, right) = watermarkedJoinInputs()
    val condition = (left.output.head === right.output.head) &&
      (left.output(2) > right.output(2))
    val join = Join(left, right, Inner, Some(condition), JoinHint.NONE)
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val optimized = Optimize.execute(Project(Seq(left.output.head), join))
      val optimizedJoin = optimized.collectFirst { case j: Join => j }.get
      assert(optimizedJoin.left.output == Seq(left.output.head, left.output(2)))
      assert(optimizedJoin.right.output == Seq(right.output.head, right.output(2)))
    }
  }

  test("SPARK-60850: materialized CTE joins keep legacy pruning") {
    val (left, right) = watermarkedJoinInputs()
    val join = Join(left, right, Inner,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    val definition = CTERelationDef(Project(Seq(left.output.head), join),
      materialized = Some(true))
    val ref = CTERelationRef(definition.id, true, definition.output, isStreaming = true)
    val query = WithCTE(Project(Seq(ref.output.head), ref), Seq(definition))
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val optimized = Optimize.execute(query)
      val optimizedJoin = optimized.collectFirst { case j: Join => j }.get
      assert(optimizedJoin.left.output == Seq(left.output.head))
      assert(optimizedJoin.right.output == Seq(right.output.head))
    }
  }

  test("SPARK-60850: ambiguous event-time inputs keep legacy pruning") {
    val (left, right) = watermarkedJoinInputs()
    val otherTime = AttributeReference("otherTime", TimestampType,
      metadata = left.output(1).metadata)()
    val ambiguous = left.copy(output = left.output :+ otherTime)
    val join = Join(ambiguous, right, Inner,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val optimized = Optimize.execute(Project(Seq(left.output.head), join))
      val optimizedJoin = optimized.collectFirst { case join: Join => join }.get
      assert(optimizedJoin.left.output == left.output.take(1))
      assert(optimizedJoin.right.output == right.output.take(1))
    }
  }

  test("SPARK-60850: window-valued event time keeps legacy pruning") {
    val (left, right) = watermarkedJoinInputs()
    val windowType = new StructType().add("start", TimestampType).add("end", TimestampType)
    val window = AttributeReference("window", windowType, metadata = left.output(1).metadata)()
    val windowed = left.copy(output = Seq(left.output.head, window, left.output(2)))
    val join = Join(windowed, right, Inner,
      Some(left.output.head === right.output.head), JoinHint.NONE)
    withSQLConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS.key -> "true") {
      val optimized = Optimize.execute(Project(Seq(left.output.head), join))
      val optimizedJoin = optimized.collectFirst { case join: Join => join }.get
      assert(optimizedJoin.left.output == left.output.take(1))
      assert(optimizedJoin.right.output == right.output.take(1))
    }
  }

  test("Remove redundant projects in column pruning rule") {
    val input = LocalRelation($"key".int, $"value".string)

    val query =
      Project(Seq($"x.key", $"y.key"),
        Join(
          SubqueryAlias("x", input),
          SubqueryAlias("y", input), Inner, None, JoinHint.NONE)).analyze

    val optimized = Optimize.execute(query)

    val expected =
      Join(
        Project(Seq($"x.key"), SubqueryAlias("x", input)),
        Project(Seq($"y.key"), SubqueryAlias("y", input)),
        Inner, None, JoinHint.NONE).analyze

    comparePlans(optimized, expected)
  }

  implicit private def productEncoder[T <: Product : TypeTag]: ExpressionEncoder[T] =
    ExpressionEncoder[T]()
  private val func = identity[Iterator[OtherTuple]] _

  test("Column pruning on MapPartitions") {
    val input = LocalRelation($"_1".int, $"_2".int, $"c".int)
    val plan1 = MapPartitions(func, input)
    val correctAnswer1 =
      MapPartitions(func, Project(Seq($"_1", $"_2"), input)).analyze
    comparePlans(Optimize.execute(plan1.analyze), correctAnswer1)
  }

  test("push project down into sample") {
    val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)
    val x = testRelation.subquery("x")

    val query1 = Sample(0.0, 0.6, false, 11L, x).select($"a")
    val optimized1 = Optimize.execute(query1.analyze)
    val expected1 = Sample(0.0, 0.6, false, 11L, x.select($"a"))
    comparePlans(optimized1, expected1.analyze)

    val query2 = Sample(0.0, 0.6, false, 11L, x).select($"a" as "aa")
    val optimized2 = Optimize.execute(query2.analyze)
    val expected2 = Sample(0.0, 0.6, false, 11L, x.select($"a" as "aa"))
    comparePlans(optimized2, expected2.analyze)
  }

  test("SPARK-24696 ColumnPruning rule fails to remove extra Project") {
    val input = LocalRelation($"key".int, $"value".string)
    val query = input.select($"key").where(rand(0L) > 0.5).where($"key" < 10).analyze
    val optimized = Optimize.execute(query)
    val expected = input.where(rand(0L) > 0.5).where($"key" < 10).select($"key").analyze
    comparePlans(optimized, expected)
  }

  test("SPARK-36559 Prune and drop distributed-sequence if the produced column is not referred") {
    val input = LocalRelation($"a".int, $"b".int, $"c".int)
    val plan1 = AttachDistributedSequence($"d".int, input).select($"a")
    val correctAnswer1 = Project(Seq($"a"), input).analyze
    comparePlans(Optimize.execute(plan1.analyze), correctAnswer1)
  }

  test("SPARK-39445: Remove the window if windowExpressions is empty in column pruning") {
    object CustomOptimize extends RuleExecutor[LogicalPlan] {
      val batches = Batch("Column pruning", FixedPoint(10),
        ColumnPruning,
        CollapseProject) :: Nil
    }

    val relation = LocalRelation($"a".int, $"b".string, $"c".double, $"d".int)
    val winSpec = windowSpec($"a" :: Nil, $"b".asc :: Nil, UnspecifiedFrame)
    val winExpr = windowExpr(count($"b"), winSpec)

    val originalQuery = relation.select($"a", $"b", $"c", $"d",
      winExpr.as("window")).select($"a", $"c")
    val correctAnswer = relation.select($"a", $"c")

    comparePlans(CustomOptimize.execute(originalQuery.analyze), correctAnswer.analyze)
  }

  test("Column pruning for BinBy") {
    // Two range inputs, one DISTRIBUTE column, one unused pass-through.
    val tsStart = AttributeReference("ts_start", TimestampType, nullable = false)()
    val tsEnd = AttributeReference("ts_end", TimestampType, nullable = false)()
    val value = AttributeReference("value", DoubleType, nullable = false)()
    val label = AttributeReference("label", StringType, nullable = true)()
    val relation = LocalRelation(tsStart, tsEnd, value, label)

    // Produced attributes: scaled DISTRIBUTE column + three appended columns.
    val scaledValue = AttributeReference("value", DoubleType, nullable = true)()
    val binStart = AttributeReference("bin_start", TimestampType, nullable = true)()
    val binEnd = AttributeReference("bin_end", TimestampType, nullable = true)()
    val binRatio = AttributeReference("bin_distribute_ratio", DoubleType, nullable = true)()

    val query = relation
      .binBy(tsStart, tsEnd, Seq(value), Seq(scaledValue), Seq(binStart, binEnd, binRatio))
      .select(binStart)

    val optimized = Optimize.execute(query)

    // `label` is pruned from the child; the range and DISTRIBUTE inputs the kernel reads stay.
    val correctAnswer = relation
      .select(tsStart, tsEnd, value)
      .binBy(tsStart, tsEnd, Seq(value), Seq(scaledValue), Seq(binStart, binEnd, binRatio))
      .select(binStart)

    comparePlans(optimized, correctAnswer, checkAnalysis = false)

    // The pruned BinBy keeps the tags, such as the plan id of Spark Connect.
    query.collectFirst { case b: BinBy => b }.get.setTagValue(LogicalPlan.PLAN_ID_TAG, 7L)
    val prunedBinBy = Optimize.execute(query).collectFirst { case b: BinBy => b }.get
    assert(prunedBinBy.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(7L))

    // A pass-through column that the Project reads stays.
    val readsLabel = relation
      .binBy(tsStart, tsEnd, Seq(value), Seq(scaledValue), Seq(binStart, binEnd, binRatio))
      .select(label, binStart)
    comparePlans(Optimize.execute(readsLabel), readsLabel, checkAnalysis = false)
  }
}
