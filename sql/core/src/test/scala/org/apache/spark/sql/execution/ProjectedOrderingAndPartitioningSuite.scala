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

package org.apache.spark.sql.execution

import scala.collection.immutable.BitSet

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Ascending, Attribute,
  AttributeReference, Literal, SortOrder, TransformExpression}
import org.apache.spark.sql.catalyst.plans.logical.BinBy
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, HashPartitioning, KeyedPartitioning, Partitioning, PartitioningCollection, UnknownPartitioning}
import org.apache.spark.sql.connector.catalog.functions.{BucketFunction, YearsFunction}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, count, lit, row_number}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DoubleType, IntegerType, StringType, TimestampType}

class ProjectedOrderingAndPartitioningSuite
  extends SharedSparkSession with AdaptiveSparkPlanHelper {
  import testImplicits._

  test("SPARK-42049: Improve AliasAwareOutputExpression - ordering - multi-alias") {
    Seq(0, 1, 2, 5).foreach { limit =>
      withSQLConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT.key -> limit.toString) {
        val df = spark.range(2).orderBy($"id").selectExpr("id as x", "id as y", "id as z")
        val outputOrdering = df.queryExecution.optimizedPlan.outputOrdering
        limit match {
          case 5 =>
            assert(outputOrdering.size == 1)
            assert(outputOrdering.head.sameOrderExpressions.size == 2)
            assert(outputOrdering.head.sameOrderExpressions.map(_.asInstanceOf[Attribute].name)
              .toSet.subsetOf(Set("x", "y", "z")))
          case 2 =>
            assert(outputOrdering.size == 1)
            assert(outputOrdering.head.sameOrderExpressions.size == 1)
            assert(outputOrdering.head.sameOrderExpressions.map(_.asInstanceOf[Attribute].name)
              .toSet.subsetOf(Set("x", "y", "z")))
          case 1 =>
            assert(outputOrdering.size == 1)
            assert(outputOrdering.head.sameOrderExpressions.isEmpty)
          case 0 =>
            assert(outputOrdering.isEmpty)
        }
      }
    }
  }

  test("SPARK-42049: Improve AliasAwareOutputExpression - partitioning - multi-alias") {
    Seq(0, 1, 2, 5).foreach { limit =>
      withSQLConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT.key -> limit.toString) {
        val df = spark.range(2).repartition($"id").selectExpr("id as x", "id as y", "id as z")
        val outputPartitioning = stripAQEPlan(df.queryExecution.executedPlan).outputPartitioning
        limit match {
          case 5 =>
            val p = outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
            assert(p.size == 3)
            assert(p.flatMap(_.asInstanceOf[HashPartitioning].expressions
              .map(_.asInstanceOf[Attribute].name)).toSet == Set("x", "y", "z"))
          case 2 =>
            val p = outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
            assert(p.size == 2)
            p.flatMap(_.asInstanceOf[HashPartitioning].expressions
              .map(_.asInstanceOf[Attribute].name)).toSet.subsetOf(Set("x", "y", "z"))
          case 1 =>
            val p = outputPartitioning.asInstanceOf[HashPartitioning]
            assert(p.expressions.size == 1)
            assert(p.expressions.map(_.asInstanceOf[Attribute].name)
              .toSet.subsetOf(Set("x", "y", "z")))
          case 0 =>
            assert(outputPartitioning.isInstanceOf[UnknownPartitioning])
        }
      }
    }
  }

  test("SPARK-58323: AliasAware output ordering and partitioning are strict, not lazy") {
    // A multi-alias projection makes `sameOrderExpressions` and the projected
    // `PartitioningCollection` non-trivial. Both must be strict collections: the underlying
    // `multiTransform` produces a `LazyList`, and storing it unforced lets each plan node re-wrap
    // the child's lazy list. Across a deep projection chain that nesting overflows the stack when
    // the ordering/partitioning is later serialized or deeply traversed.
    withSQLConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT.key -> "5") {
      // Ordering (AliasAwareQueryOutputOrdering): id -> {x, y, z} gives sameOrderExpressions.
      val orderDf = spark.range(2).orderBy($"id").selectExpr("id as x", "id as y", "id as z")
      val outputOrdering = orderDf.queryExecution.optimizedPlan.outputOrdering
      assert(outputOrdering.head.sameOrderExpressions.nonEmpty)
      outputOrdering.foreach { so =>
        assert(!so.sameOrderExpressions.isInstanceOf[LazyList[_]],
          s"sameOrderExpressions must be strict, was ${so.sameOrderExpressions.getClass.getName}")
      }

      // Partitioning (PartitioningPreservingUnaryExecNode): repartition(id) -> {x, y, z}.
      val partDf = spark.range(2).repartition($"id").selectExpr("id as x", "id as y", "id as z")
      val outputPartitioning = stripAQEPlan(partDf.queryExecution.executedPlan).outputPartitioning
      val partitionings = outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
      assert(partitionings.size == 3)
      assert(!partitionings.isInstanceOf[LazyList[_]],
        s"partitionings must be strict, was ${partitionings.getClass.getName}")
    }
  }

  test("SPARK-42049: Improve AliasAwareOutputExpression - ordering - multi-references") {
    val df = spark.range(2).selectExpr("id as a", "id as b")
      .orderBy($"a" + $"b").selectExpr("a as x", "b as y")
    val outputOrdering = df.queryExecution.optimizedPlan.outputOrdering
    assert(outputOrdering.size == 1)
    assert(outputOrdering.head.sql == "(x + y) ASC NULLS FIRST")
    assert(outputOrdering.head.sameOrderExpressions.isEmpty)
  }

  test("SPARK-42049: Improve AliasAwareOutputExpression - partitioning - multi-references") {
    val df = spark.range(2).selectExpr("id as a", "id as b")
      .repartition($"a" + $"b").selectExpr("a as x", "b as y")
    val outputPartitioning = stripAQEPlan(df.queryExecution.executedPlan).outputPartitioning
    // (a + b), (a + y), (x + b) are pruned since their references are not the subset of output
    outputPartitioning match {
      case p: HashPartitioning => assert(p.sql == "hashpartitioning((x + y))")
      case _ => fail(s"Unexpected $outputPartitioning")
    }
  }

  test("SPARK-46609: Avoid exponential explosion in PartitioningPreservingUnaryExecNode") {
    withSQLConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT.key -> "2") {
      val output = Seq(AttributeReference("a", StringType)(), AttributeReference("b", StringType)())
      val plan = ProjectExec(
        Seq(
          Alias(output(0), "a1")(),
          Alias(output(0), "a2")(),
          Alias(output(1), "b1")(),
          Alias(output(1), "b2")()
        ),
        DummyLeafPlanExec(output)
      )
      assert(plan.outputPartitioning.asInstanceOf[PartitioningCollection].partitionings.length == 2)
    }
  }

  test("SPARK-42049: Improve AliasAwareOutputExpression - multi-references to complex " +
    "expressions") {
    val df2 = spark.range(2).repartition($"id" + $"id").selectExpr("id + id as a", "id + id as b")
    val outputPartitioning = stripAQEPlan(df2.queryExecution.executedPlan).outputPartitioning
    val partitionings = outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
    assert(partitionings.map {
      case p: HashPartitioning => p.sql
      case _ => fail(s"Unexpected $outputPartitioning")
    } == Seq("hashpartitioning(b)", "hashpartitioning(a)"))

    val df = spark.range(2).orderBy($"id" + $"id").selectExpr("id + id as a", "id + id as b")
    val outputOrdering = df.queryExecution.optimizedPlan.outputOrdering
    assert(outputOrdering.size == 1)
    assert(outputOrdering.head.sql == "b ASC NULLS FIRST")
    assert(outputOrdering.head.sameOrderExpressions.map(_.sql) == Seq("a"))
  }

  test("SPARK-42049: Improve AliasAwareOutputExpression - multi-references to children of " +
    "complex expressions") {
    val df2 = spark.range(2).repartition($"id" + $"id").selectExpr("id as a", "id as b")
    val outputPartitioning = stripAQEPlan(df2.queryExecution.executedPlan).outputPartitioning
    val partitionings = outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
    // (a + b) is the same as (b + a) so expect only one
    assert(partitionings.map {
      case p: HashPartitioning => p.sql
      case _ => fail(s"Unexpected $outputPartitioning")
    } == Seq("hashpartitioning((b + b))", "hashpartitioning((a + b))", "hashpartitioning((a + a))"))

    val df = spark.range(2).orderBy($"id" + $"id").selectExpr("id as a", "id as b")
    val outputOrdering = df.queryExecution.optimizedPlan.outputOrdering
    assert(outputOrdering.size == 1)
    assert(outputOrdering.head.sql == "(b + b) ASC NULLS FIRST")
    // (a + b) is the same as (b + a) so expect only one
    assert(outputOrdering.head.sameOrderExpressions.map(_.sql) == Seq("(a + b)", "(a + a)"))
  }

  test("SPARK-42049: Improve AliasAwareOutputExpression - multi-references to complex " +
    "expressions and to their children") {
    val df2 = spark.range(2).repartition($"id" + $"id")
      .selectExpr("id + id as aa", "id + id as bb", "id as a", "id as b")
    val outputPartitioning = stripAQEPlan(df2.queryExecution.executedPlan).outputPartitioning
    val partitionings = outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
    // (a + b) is the same as (b + a) so expect only one
    assert(partitionings.map {
      case p: HashPartitioning => p.sql
      case _ => fail(s"Unexpected $outputPartitioning")
    } == Seq("hashpartitioning(bb)", "hashpartitioning(aa)", "hashpartitioning((b + b))",
      "hashpartitioning((a + b))", "hashpartitioning((a + a))"))

    val df = spark.range(2).orderBy($"id" + $"id")
      .selectExpr("id + id as aa", "id + id as bb", "id as a", "id as b")
    val outputOrdering = df.queryExecution.optimizedPlan.outputOrdering
    assert(outputOrdering.size == 1)
    assert(outputOrdering.head.sql == "bb ASC NULLS FIRST")
    // (a + b) is the same as (b + a) so expect only one
    assert(outputOrdering.head.sameOrderExpressions.map(_.sql) ==
      Seq("aa", "(b + b)", "(a + b)", "(a + a)"))
  }

  test("SPARK-42049: Improve AliasAwareOutputExpression - ordering partly projected") {
    val df = spark.range(2).orderBy($"id" + 1, $"id" + 2)

    val df1 = df.selectExpr("id + 1 AS a", "id + 2 AS b")
    val outputOrdering1 = df1.queryExecution.optimizedPlan.outputOrdering
    assert(outputOrdering1.size == 2)
    assert(outputOrdering1.map(_.sql) == Seq("a ASC NULLS FIRST", "b ASC NULLS FIRST"))

    val df2 = df.selectExpr("id + 1 AS a")
    val outputOrdering2 = df2.queryExecution.optimizedPlan.outputOrdering
    assert(outputOrdering2.size == 1)
    assert(outputOrdering2.head.sql == "a ASC NULLS FIRST")

    val df3 = df.selectExpr("id + 2 AS b")
    val outputOrdering3 = df3.queryExecution.optimizedPlan.outputOrdering
    assert(outputOrdering3.isEmpty)
  }

  test("SPARK-42049: Improve AliasAwareOutputExpression - no alias but still prune expressions") {
    val df = spark.range(2).select($"id" + 1 as "a", $"id" + 2 as "b")

    val df1 = df.repartition($"a", $"b").selectExpr("a")
    val outputPartitioning = stripAQEPlan(df1.queryExecution.executedPlan).outputPartitioning
    assert(outputPartitioning.isInstanceOf[UnknownPartitioning])

    val df2 = df.orderBy("a", "b").select("a")
    val outputOrdering = df2.queryExecution.optimizedPlan.outputOrdering
    assert(outputOrdering.size == 1)
    assert(outputOrdering.head.child.asInstanceOf[Attribute].name == "a")
    assert(outputOrdering.head.sameOrderExpressions.isEmpty)
  }

  test("SPARK-46367: KeyedPartitioning expressions are projected through " +
      "PartitioningPreservingUnaryExecNode") {
    val a = AttributeReference("a", IntegerType)()
    val partitionKeys = Seq(InternalRow(1), InternalRow(2), InternalRow(3))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(a),
      partitioning = KeyedPartitioning(Seq(a), partitionKeys))
    val b = Alias(a, "b")()
    val project = ProjectExec(Seq(b), child)

    project.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions === Seq(b.toAttribute),
          "expressions must reference the aliased attribute, not the original")
        assert(kp.partitionKeys ===
          child.partitioning.asInstanceOf[KeyedPartitioning].partitionKeys,
          "partition keys must be preserved after projection")
      case other =>
        fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-46367: narrowing projection on KeyedPartitioning produces projected partition keys") {
    // KP([x, y], [(1,1),(1,2),(2,1),(2,2)]) through Project(x) should produce
    // KP([x], [(1),(1),(2),(2)]) -- granularity narrows from 2 to 1.
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val keys2d = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1), InternalRow(2, 2))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(x, y),
      partitioning = KeyedPartitioning(Seq(x, y), keys2d))
    val project = ProjectExec(Seq(x), child)

    project.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions === Seq(x),
          "the projected partitioning must keep the projected expression")
        assert(kp.numPartitions === 4,
          "partition count must be preserved")
      case other =>
        fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-46367: narrowing projection with alias shares partition keys across alternatives") {
    // KP([x, y], ...) through Project(x, x as x_alias) should produce
    // PC(KP([x], keys1d), KP([x_alias], keys1d)) where both KPs reference the same keys1d object.
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val keys2d = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1), InternalRow(2, 2))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(x, y),
      partitioning = KeyedPartitioning(Seq(x, y), keys2d))
    val xAlias = Alias(x, "x_alias")()
    val project = ProjectExec(Seq(x, xAlias), child)

    project.outputPartitioning match {
      case pc: PartitioningCollection =>
        val kps = pc.partitionings.map(_.asInstanceOf[KeyedPartitioning])
        assert(kps.forall(_.expressions.length == 1),
          "all projected KPs must have 1 expression")
        assert(kps.map(_.expressions.head.asInstanceOf[Attribute].name).toSet
          === Set("x", "x_alias"),
          "both the original and aliased attribute must appear")
        // The invariant: all KPs in the collection must share the same partitionKeys object.
        assert(kps.tail.forall(_.layout eq kps.head.layout),
          "all KPs must share the same partitionKeys object")
      case other =>
        fail(s"Expected PartitioningCollection, got $other")
    }
  }

  test("SPARK-46367: narrowing projection from 3 to 2 expressions with alias") {
    // KP([x, y, z], keys3d) through Project(x, x as x_alias, y) -- z is dropped.
    // Expected: PC(KP([x, y], keys2d), KP([x_alias, y], keys2d)) where both share keys2d.
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val z = AttributeReference("z", IntegerType)()
    val keys3d = Seq(InternalRow(1, 1, 1), InternalRow(1, 1, 2), InternalRow(1, 2, 1),
      InternalRow(2, 1, 1), InternalRow(2, 2, 2))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(x, y, z),
      partitioning = KeyedPartitioning(Seq(x, y, z), keys3d))
    val xAlias = Alias(x, "x_alias")()
    val project = ProjectExec(Seq(x, xAlias, y), child)

    project.outputPartitioning match {
      case pc: PartitioningCollection =>
        val kps = pc.partitionings.map(_.asInstanceOf[KeyedPartitioning])
        assert(kps.forall(_.expressions.length == 2),
          "projected KPs must have 2 expressions (z dropped, x and y kept)")
        assert(kps.map(_.expressions.map(_.asInstanceOf[Attribute].name)).toSet ===
          Set(Seq("x", "y"), Seq("x_alias", "y")))
        assert(kps.tail.forall(_.layout eq kps.head.layout),
          "all projected KPs must share the same partitionKeys object")
      case other =>
        fail(s"Expected PartitioningCollection, got $other")
    }
  }

  test("SPARK-46367: non-prefix narrowing projection preserves original KP expression order") {
    // KP([x, y, z], keys3d) through Project(z, y) -- x is dropped (non-prefix).
    // The output expression order is [z, y], but the projected KP expressions must follow the
    // original position order [y, z] because the per-position algorithm iterates positions 0..N-1
    // and z is at position 2, y at position 1.
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val z = AttributeReference("z", IntegerType)()
    // Projected to positions [1(y), 2(z)]: (1,1),(1,2),(2,1),(1,1),(2,2) -- (1,1) appears twice.
    val keys3d = Seq(InternalRow(1, 1, 1), InternalRow(1, 1, 2), InternalRow(1, 2, 1),
      InternalRow(2, 1, 1), InternalRow(2, 2, 2))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(x, y, z),
      partitioning = KeyedPartitioning(Seq(x, y, z), keys3d))
    val project = ProjectExec(Seq(z, y), child)

    project.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions.map(_.asInstanceOf[Attribute].name) === Seq("y", "z"),
          "expressions must follow original KP position order [y, z], not output order [z, y]")
        assert(kp.isCollapsed, "dropping x maps (1,1,1) and (2,1,1) onto the same key (1,1)")
        assert(!kp.isGrouped, "projected keys have duplicate (1,1) entries")
      case other =>
        fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-46367: non-prefix narrowing projection with alias produces cross-product " +
      "in original KP expression order") {
    // KP([x, y, z], keys3d) through Project(z, z as z_alias, y) -- x is dropped (non-prefix).
    // Projectable positions: y (pos 1) -> [y], z (pos 2) -> [z, z_alias].
    // Cross-product: PC(KP([y, z], keys2d), KP([y, z_alias], keys2d)) -- expressions in
    // original position order [y, z/z_alias], NOT in output expression order [z, z_alias, y].
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val z = AttributeReference("z", IntegerType)()
    val keys3d = Seq(InternalRow(1, 1, 1), InternalRow(1, 1, 2), InternalRow(1, 2, 1),
      InternalRow(2, 1, 1), InternalRow(2, 2, 2))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(x, y, z),
      partitioning = KeyedPartitioning(Seq(x, y, z), keys3d))
    val zAlias = Alias(z, "z_alias")()
    val project = ProjectExec(Seq(z, zAlias, y), child)

    project.outputPartitioning match {
      case pc: PartitioningCollection =>
        val kps = pc.partitionings.map(_.asInstanceOf[KeyedPartitioning])
        assert(kps.forall(_.expressions.length == 2),
          "projected KPs must have 2 expressions (x dropped)")
        assert(kps.map(_.expressions.map(_.asInstanceOf[Attribute].name)).toSet ===
          Set(Seq("y", "z"), Seq("y", "z_alias")),
          "expressions must follow original KP position order [y, z/z_alias], not output order")
        assert(kps.tail.forall(_.layout eq kps.head.layout),
          "all projected KPs must share the same partitionKeys object")
        assert(kps.forall(_.isCollapsed), "all KPs must be marked as collapsed")
        assert(kps.forall(!_.isGrouped), "projected keys have duplicate (1,1) entries")
      case other =>
        fail(s"Expected PartitioningCollection, got $other")
    }
  }

  test("SPARK-46367: PartitioningCollection KPs with mixed projectability produce correct " +
      "per-position cross-product") {
    // PC(KP([x,y], keys2d), KP([x,y_alias], keys2d)) through Project(x, x as x_alias, y_alias):
    // Per-position projection across both KPs:
    //   position 0: ExpressionSet({x, x}) = {x} => projectExpression(x) = [x, x_alias]
    //   position 1: ExpressionSet({y, y_alias})  => projectExpression(y) = [] (y not in output),
    //                                                projectExpression(y_alias) = [y_alias]
    //               => alternatives: [y_alias]
    // Cross-product [x, x_alias] x [y_alias] => KP([x,y_alias], keys2d), KP([x_alias,y_alias],
    // keys2d). Both share the same keys2d object.
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val yAlias = AttributeReference("y_alias", IntegerType)()
    val keys2d = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1), InternalRow(2, 2))
    val childPartitioning = PartitioningCollection.fromPartitionings(Seq(
      KeyedPartitioning(Seq(x, y), keys2d),
      KeyedPartitioning(Seq(x, yAlias), keys2d)))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(x, y, yAlias), partitioning = childPartitioning)
    val xAlias = Alias(x, "x_alias")()
    val project = ProjectExec(Seq(x, xAlias, yAlias), child)

    project.outputPartitioning match {
      case pc: PartitioningCollection =>
        val kps = pc.partitionings.map(_.asInstanceOf[KeyedPartitioning])
        assert(kps.forall(_.expressions.length == 2),
          "only full-granularity (2-expr) results must be returned; narrowed ones are subsumed")
        assert(kps.map(_.expressions.map(_.asInstanceOf[Attribute].name)).toSet ===
          Set(Seq("x", "y_alias"), Seq("x_alias", "y_alias")),
          "both x/y_alias and x_alias/y_alias projections must appear")
        // The invariant: all KPs must share the same partitionKeys object.
        assert(kps.tail.forall(_.layout eq kps.head.layout),
          "all KPs must share the same partitionKeys object")
      case other =>
        fail(s"Expected PartitioningCollection, got $other")
    }
  }

  test("SPARK-46367: narrowing projection with duplicate keys requires " +
      "allowKeysSubsetOfPartitionKeys to satisfy ClusteredDistribution") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()

    // Scenario 1: projected keys have duplicates (x-values: 1, 1, 2) -> isGrouped=false.
    // GroupPartitionsExec would merge the two x=1 partitions, carrying the same skew risk as
    // allowKeysSubsetOfPartitionKeys. EnsureRequirements calls mayGroupToSatisfy() directly.
    val keys2d = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1))
    val project = ProjectExec(Seq(x),
      DummyLeafExecWithPartitioning(output = Seq(x, y),
        partitioning = KeyedPartitioning(Seq(x, y), keys2d)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      project.outputPartitioning match {
        case kp: KeyedPartitioning =>
          assert(!kp.isGrouped, "collapsed keys must have duplicates (1 appears twice)")
          assert(kp.isCollapsed, "dropping y maps (1,1) and (1,2) onto the same key 1")
          assert(!kp.mayGroupToSatisfy(ClusteredDistribution(Seq(x))),
            "collapsed ungrouped KP must not satisfy via mayGroupToSatisfy without config")
        case other => fail(s"Expected KeyedPartitioning, got $other")
      }
    }

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      project.outputPartitioning match {
        case kp: KeyedPartitioning =>
          assert(kp.mayGroupToSatisfy(ClusteredDistribution(Seq(x))),
            "collapsed ungrouped KP must satisfy via mayGroupToSatisfy when config is enabled")
        case other => fail(s"Expected KeyedPartitioning, got $other")
      }
    }

    // Scenario 2: projected keys are distinct (x-values: 1, 2, 3) -> isGrouped=true.
    // Each projected key maps to exactly one original partition so GroupPartitionsExec does not
    // merge any partitions. Nothing collapsed either. The projection dropped a position but kept
    // every key distinct, so the partitioning is not coarser than the layout it came from. There is
    // no skew risk, so it must satisfy ClusteredDistribution regardless of config.
    val keys2dDistinct = Seq(InternalRow(1, 1), InternalRow(2, 2), InternalRow(3, 3))
    val projectDistinct = ProjectExec(Seq(x),
      DummyLeafExecWithPartitioning(output = Seq(x, y),
        partitioning = KeyedPartitioning(Seq(x, y), keys2dDistinct)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      projectDistinct.outputPartitioning match {
        case kp: KeyedPartitioning =>
          assert(kp.isGrouped, "distinct projected keys must be grouped")
          assert(!kp.isCollapsed,
            "dropping y lost no distinct key, so this partitioning is not coarser than its source")
          assert(kp.satisfies(ClusteredDistribution(Seq(x))),
            "a grouped KP must satisfy ClusteredDistribution without config (no merging)")
        case other => fail(s"Expected KeyedPartitioning, got $other")
      }
    }
  }

  test("SPARK-58968: keysMaySatisfy asks the collapse gate of a non-grouped partitioning only") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val distribution = ClusteredDistribution(Seq(x))

    // Dropping y maps (1,1) and (1,2) onto the same key 1, so the projection collapses and its keys
    // hold a duplicate.
    val keys2d = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1))
    val collapsed = KeyedPartitioning(Seq(x, y), keys2d).project(Seq(0))
    assert(collapsed.isCollapsed && !collapsed.isGrouped)
    val grouped = collapsed.toGrouped
    assert(grouped.isCollapsed && grouped.isGrouped)

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      // A node over the non-grouped one would coalesce the two x=1 partitions, which the gate
      // refuses.
      assert(!collapsed.keysMaySatisfy(distribution))
      // That coalescing already happened, so the gate has nothing left to govern and the keys
      // decide. `mayGroupToSatisfy` is the wrong question here, and refuses it.
      assert(grouped.keysMaySatisfy(distribution))
      assert(!grouped.mayGroupToSatisfy(distribution))
    }
  }

  test("SPARK-59057: PartitioningCollection normalizes isCollapsed across its members") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val z = AttributeReference("z", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2))

    def allCollapsed(p: Partitioning): Boolean =
      PartitioningCollection.flatten(p).collect { case kp: KeyedPartitioning => kp }
        .forall(_.isCollapsed)

    // See the `PartitioningCollection` class doc for why a collapsed member marks the others.
    val collection = PartitioningCollection.fromPartitionings(Seq(
      KeyedPartitioning(Seq(x), keys),
      KeyedPartitioning(Seq(y), keys).withLayout(_.copy(isCollapsed = true))))
    assert(allCollapsed(collection), "a collapsed member must mark the whole collection")

    // Nested collections are normalized too, so a collapsed sibling reaches into them.
    val nested = PartitioningCollection.fromPartitionings(Seq(
      PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(x), keys), KeyedPartitioning(Seq(y), keys))),
      KeyedPartitioning(Seq(z), keys).withLayout(_.copy(isCollapsed = true))))
    assert(allCollapsed(nested),
      "a collapsed sibling must mark the members of a nested collection")
  }

  test("SPARK-59057: a projection that keeps every distinct key collapses nothing") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()

    // The source reports two splits for the same partition value, so its keys already contain a
    // duplicate before any projection. Dropping y maps (1,1),(1,1) onto 1 and (2,2) onto 2: two
    // distinct keys before, two after. Grouping would merge only the two splits that already
    // shared a key, which is what GroupPartitionsExec does for any partitioning and needs no
    // opt-in, so `mayGroupToSatisfy` must accept it with the config off.
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 1), InternalRow(2, 2))
    val project = ProjectExec(Seq(x),
      DummyLeafExecWithPartitioning(output = Seq(x, y),
        partitioning = KeyedPartitioning(Seq(x, y), keys)))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      project.outputPartitioning match {
        case kp: KeyedPartitioning =>
          assert(!kp.isGrouped, "the duplicate key comes from the source's two splits")
          assert(!kp.isCollapsed, "the projection lost no distinct key")
          assert(kp.mayGroupToSatisfy(ClusteredDistribution(Seq(x))),
            "grouping merges only splits that already shared a key, so no opt-in is needed")
        case other => fail(s"Expected KeyedPartitioning, got $other")
      }
    }
  }

  test("SPARK-58974: the collapse skew guard applies regardless of requireAllClusterKeys") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()

    // The projected keys have duplicates (x-values: 1, 1, 2), so grouping this partitioning merges
    // two partitions that held distinct keys. `requireAllClusterKeys` decides which key sets count
    // as matching; it does not authorise that merge, so the guard must answer the same either way.
    val keys = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1))
    val project = ProjectExec(Seq(x),
      DummyLeafExecWithPartitioning(output = Seq(x, y),
        partitioning = KeyedPartitioning(Seq(x, y), keys)))
    val kp = project.outputPartitioning.asInstanceOf[KeyedPartitioning]
    assert(kp.isCollapsed && !kp.isGrouped)

    Seq(true, false).foreach { requireAll =>
      // Both values on purpose: the whole claim of the fix is that the guard answers the same
      // either way, so the `false` iteration is the control that must keep behaving as before.
      // The required clustering is exactly this partitioning's single key, so the
      // `requireAllClusterKeys` branch on its own would accept it.
      val required = ClusteredDistribution(Seq(x), requireAllClusterKeys = requireAll)
      withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
        assert(!kp.mayGroupToSatisfy(required),
          s"requireAllClusterKeys=$requireAll must not group a collapsed partitioning whose keys " +
            "are no longer distinct")
      }
      withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        assert(kp.mayGroupToSatisfy(required),
          s"requireAllClusterKeys=$requireAll: the opt-in must allow the grouping")
      }
    }
  }

  test("SPARK-46367: isCollapsed is sticky across chained PartitioningPreservingUnaryExecNodes") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()

    val keys2d = Seq(InternalRow(1, 1), InternalRow(1, 2), InternalRow(2, 1))
    val innerProject = ProjectExec(Seq(x),
      DummyLeafExecWithPartitioning(output = Seq(x, y),
        partitioning = KeyedPartitioning(Seq(x, y), keys2d)))
    val outerProject = ProjectExec(Seq(x), innerProject)

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      outerProject.outputPartitioning match {
        case kp: KeyedPartitioning =>
          assert(!kp.isGrouped, "duplicate keys must survive the second hop")
          assert(kp.isCollapsed,
            "isCollapsed must be sticky: a second hop that keeps all positions must not reset it")
          assert(!kp.mayGroupToSatisfy(ClusteredDistribution(Seq(x))),
            "collapsed ungrouped KP must still not satisfy ClusteredDistribution without config " +
              "after a second PartitioningPreservingUnaryExecNode hop")
        case other => fail(s"Expected KeyedPartitioning, got $other")
      }
    }
  }

  test("SPARK-46367: alias substitution propagates through bucket transform expression") {
    // KP([bucket(32, id)], keys1d) through Project(id as pk) should produce
    // KP([bucket(32, pk)], keys1d): the alias is pushed into the bucket's column argument.
    val id = AttributeReference("id", IntegerType)()
    val bucketExpr = TransformExpression(BucketFunction, Seq(Literal(32), id), BitSet(0))
    val keys1d = Seq(InternalRow(0), InternalRow(1), InternalRow(2))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(id),
      partitioning = KeyedPartitioning(Seq(bucketExpr), keys1d))
    val pk = Alias(id, "pk")()
    val project = ProjectExec(Seq(pk), child)

    project.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions.length === 1)
        kp.expressions.head match {
          case te: TransformExpression =>
            assert(te.isSameFunction(bucketExpr),
              "bucket function and numBuckets must be preserved after alias substitution")
            assert(te.columnSlots.head.asInstanceOf[Attribute].name === "pk",
              "bucket's column argument must be rewritten to the aliased attribute")
          case other => fail(s"Expected TransformExpression, got $other")
        }
        assert(kp.layout eq child.partitioning.asInstanceOf[KeyedPartitioning].layout,
          "partition keys must be unchanged")
        assert(!kp.isCollapsed, "no position dropped: nothing collapsed")
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-46367: narrowing projection drops transform when its column is absent") {
    // KP([bucket(32, id), years(ts)], keys2d) through Project(id) -- ts is dropped.
    // bucket(32, id) is projectable (id in output); years(ts) is not (ts absent).
    // Result: KP([bucket(32, id)], keys1d, isCollapsed=true, isGrouped=false).
    val id = AttributeReference("id", IntegerType)()
    val ts = AttributeReference("ts", IntegerType)()
    val bucketExpr = TransformExpression(BucketFunction, Seq(Literal(32), id), BitSet(0))
    val yearsExpr = TransformExpression(YearsFunction, Seq(ts), BitSet.empty)
    // Projected to position [0] (bucket): (0),(1),(0) -- bucket value 0 appears twice.
    val keys2d = Seq(InternalRow(0, 2020), InternalRow(1, 2020), InternalRow(0, 2021))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(id, ts),
      partitioning = KeyedPartitioning(Seq(bucketExpr, yearsExpr), keys2d))
    val project = ProjectExec(Seq(id), child)

    project.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions.length === 1, "years(ts) must be dropped: ts not in output")
        kp.expressions.head match {
          case te: TransformExpression =>
            assert(te.isSameFunction(bucketExpr), "bucket must be the surviving expression")
            assert(te.columnSlots.head.asInstanceOf[Attribute].name === "id")
          case other => fail(s"Expected TransformExpression, got $other")
        }
        assert(kp.isCollapsed, "dropping years(ts) maps (0,2020) and (0,2021) onto bucket 0")
        assert(!kp.isGrouped, "projected bucket keys (0,1,0) have duplicates")
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-46367: alias substitution rewrites years transform while preserving bucket") {
    // KP([bucket(32, id), years(ts)], keys2d) through Project(id, ts as ts_alias).
    // bucket(32, id) keeps id (no alias for id); years(ts) is rewritten to years(ts_alias).
    // Result: KP([bucket(32, id), years(ts_alias)], keys2d), nothing collapsed.
    val id = AttributeReference("id", IntegerType)()
    val ts = AttributeReference("ts", IntegerType)()
    val bucketExpr = TransformExpression(BucketFunction, Seq(Literal(32), id), BitSet(0))
    val yearsExpr = TransformExpression(YearsFunction, Seq(ts), BitSet.empty)
    val keys2d = Seq(InternalRow(0, 2020), InternalRow(1, 2020), InternalRow(0, 2021))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(id, ts),
      partitioning = KeyedPartitioning(Seq(bucketExpr, yearsExpr), keys2d))
    val tsAlias = Alias(ts, "ts_alias")()
    val project = ProjectExec(Seq(id, tsAlias), child)

    project.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions.length === 2, "both positions must survive")
        kp.expressions(0) match {
          case te: TransformExpression =>
            assert(te.isSameFunction(bucketExpr))
            assert(te.columnSlots.head.asInstanceOf[Attribute].name === "id",
              "bucket's argument must remain id (no alias for id in this projection)")
          case other => fail(s"Expected TransformExpression at pos 0, got $other")
        }
        kp.expressions(1) match {
          case te: TransformExpression =>
            assert(te.isSameFunction(yearsExpr))
            assert(te.columnSlots.head.asInstanceOf[Attribute].name === "ts_alias",
              "years() argument must be rewritten to ts_alias")
          case other => fail(s"Expected TransformExpression at pos 1, got $other")
        }
        assert(kp.layout eq child.partitioning.asInstanceOf[KeyedPartitioning].layout,
          "partition keys must be unchanged")
        assert(!kp.isCollapsed, "both positions projected: nothing collapsed")
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-46367: mixed-arity KeyedPartitionings rejected by PartitioningCollection") {
    // PartitioningCollection enforces matching expression arity (and shared partitionKeys
    // references) across all its KeyedPartitionings, so the invariant required by
    // `AliasAwareOutputExpression` cannot be violated by the input.
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val keys2d = Seq(InternalRow(1, 1), InternalRow(2, 2))
    val keys1d = Seq(InternalRow(1), InternalRow(2))
    val e = intercept[IllegalArgumentException] {
      PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(x, y), keys2d),
        KeyedPartitioning(Seq(x), keys1d)))
    }
    assert(e.getMessage.contains("partitionKeys"))
  }

  test("SPARK-59121: a projection drops the reduced key marker with its own position") {
    // KP([bucket(32, id) reduced together with bucket(24, id), years(ts)], keys2d). The marker
    // rides on the expression, so a projection that keeps the reduced position keeps it, and one
    // that drops that position leaves a partitioning whose expressions describe their keys again.
    val id = AttributeReference("id", IntegerType)()
    val ts = AttributeReference("ts", IntegerType)()
    val reducedExpr = TransformExpression(BucketFunction, Seq(Literal(32), id), BitSet(0))
      .reducedTogetherWith(TransformExpression(BucketFunction, Seq(Literal(24), id), BitSet(0)))
    val yearsExpr = TransformExpression(YearsFunction, Seq(ts), BitSet.empty)
    val keys2d = Seq(InternalRow(0, 2020), InternalRow(1, 2021))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(id, ts),
      partitioning = KeyedPartitioning(Seq(reducedExpr, yearsExpr), keys2d))

    ProjectExec(Seq(id), child).outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions === Seq(reducedExpr), "the reduced position survives, marked")
        assert(!kp.expressionsDescribeKeys)
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }

    ProjectExec(Seq(ts), child).outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions === Seq(yearsExpr), "only the unreduced position survives")
        assert(kp.expressionsDescribeKeys, "no reduced position is left to refuse")
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-58138: BIN BY preserves a child partitioning on a pass-through column") {
    val tsStart = AttributeReference("ts_start", TimestampType)()
    val tsEnd = AttributeReference("ts_end", TimestampType)()
    val value = AttributeReference("value", DoubleType)()
    val scaledValue = AttributeReference("value", DoubleType)()
    val host = AttributeReference("host", IntegerType)()
    val binBy = BinByExec(
      binWidthMicros = 300000000L, originMicros = 0L, rangeStart = tsStart, rangeEnd = tsEnd,
      distributeColumns = Seq(value),
      scaledDistributeColumns = Seq(scaledValue),
      outputColumns = BinBy.buildOutputColumns(
        Seq(tsStart, tsEnd, value, host), Seq(value), Seq(scaledValue)),
      appendedAttributes = Seq(
        AttributeReference("bin_start", TimestampType)(),
        AttributeReference("bin_end", TimestampType)(),
        AttributeReference("bin_distribute_ratio", DoubleType)()),
      timeZoneId = None,
      child = DummyLeafExecWithPartitioning(
        output = Seq(tsStart, tsEnd, value, host),
        partitioning = HashPartitioning(Seq(host), 4)))

    binBy.outputPartitioning match {
      case p: HashPartitioning =>
        assert(p.expressions === Seq(host))
        assert(p.numPartitions === 4)
      case other => fail(s"Expected HashPartitioning, got $other")
    }
  }

  test("SPARK-58138: BIN BY drops a child partitioning on a scaled DISTRIBUTE column") {
    val tsStart = AttributeReference("ts_start", TimestampType)()
    val tsEnd = AttributeReference("ts_end", TimestampType)()
    val value = AttributeReference("value", DoubleType)()
    val scaledValue = AttributeReference("value", DoubleType)()
    val binBy = BinByExec(
      binWidthMicros = 300000000L, originMicros = 0L, rangeStart = tsStart, rangeEnd = tsEnd,
      distributeColumns = Seq(value),
      scaledDistributeColumns = Seq(scaledValue),
      outputColumns = BinBy.buildOutputColumns(
        Seq(tsStart, tsEnd, value), Seq(value), Seq(scaledValue)),
      appendedAttributes = Seq(
        AttributeReference("bin_start", TimestampType)(),
        AttributeReference("bin_end", TimestampType)(),
        AttributeReference("bin_distribute_ratio", DoubleType)()),
      timeZoneId = None,
      child = DummyLeafExecWithPartitioning(
        output = Seq(tsStart, tsEnd, value),
        partitioning = HashPartitioning(Seq(value), 4)))

    binBy.outputPartitioning match {
      case p: UnknownPartitioning => assert(p.numPartitions === 4)
      case other => fail(s"Expected UnknownPartitioning, got $other")
    }
  }

  test("SPARK-58138: BIN BY drops a mixed pass-through and DISTRIBUTE partitioning whole") {
    val tsStart = AttributeReference("ts_start", TimestampType)()
    val tsEnd = AttributeReference("ts_end", TimestampType)()
    val value = AttributeReference("value", DoubleType)()
    val scaledValue = AttributeReference("value", DoubleType)()
    val host = AttributeReference("host", IntegerType)()
    val binBy = BinByExec(
      binWidthMicros = 300000000L, originMicros = 0L, rangeStart = tsStart, rangeEnd = tsEnd,
      distributeColumns = Seq(value),
      scaledDistributeColumns = Seq(scaledValue),
      outputColumns = BinBy.buildOutputColumns(
        Seq(tsStart, tsEnd, value, host), Seq(value), Seq(scaledValue)),
      appendedAttributes = Seq(
        AttributeReference("bin_start", TimestampType)(),
        AttributeReference("bin_end", TimestampType)(),
        AttributeReference("bin_distribute_ratio", DoubleType)()),
      timeZoneId = None,
      child = DummyLeafExecWithPartitioning(
        output = Seq(tsStart, tsEnd, value, host),
        partitioning = HashPartitioning(Seq(value, host), 4)))

    binBy.outputPartitioning match {
      case p: UnknownPartitioning => assert(p.numPartitions === 4)
      case other => fail(s"Expected UnknownPartitioning, got $other")
    }
  }

  test("SPARK-58405: eliminate redundant shuffle when aggregate groups by an alias of " +
    "the window partition key") {
    // Register the `testData` view (scoped to just these tests that need it).
    testData
    // The window output `vset` is consumed downstream so the window is not eliminated.
    // The window is hash-partitioned by `key`; the outer aggregate groups by `userid`, which is
    // an alias of `key`. Since `key` is already a partition key of the window, the outer
    // aggregate's shuffle on `userid` is redundant.
    val df = sql(
      """
        |SELECT userid, count(*), sum(size(vset))
        |FROM (
        |  SELECT key AS userid,
        |         collect_set(value) OVER (PARTITION BY key) AS vset
        |  FROM testData
        |) u
        |GROUP BY 1
      """.stripMargin)

    // Correctness: results must match grouping the same window output by `key` directly.
    val expected = sql(
      """
        |SELECT key, count(*), sum(size(vset))
        |FROM (
        |  SELECT key,
        |         collect_set(value) OVER (PARTITION BY key) AS vset
        |  FROM testData
        |)
        |GROUP BY 1
      """.stripMargin)
    checkAnswer(df, expected.collect())

    // `collect` from `AdaptiveSparkPlanHelper` descends into the finalized AQE plan, so AQE can
    // stay enabled. `checkAnswer` above has already materialized the query.
    val plan = df.queryExecution.executedPlan
    val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
    assert(shuffles.size == 1,
      s"Expected 1 shuffle but found ${shuffles.size}:\n$plan")
  }

  test("SPARK-58405: eliminate redundant shuffle for a repartition consumer of a window " +
    "partitioned by an aliased key") {
    // Register the `testData` view (scoped to just these tests that need it).
    testData
    // Consumer-agnostic: a repartition on `userid` (an alias of the window key `key`) reuses the
    // window's shuffle rather than adding its own.
    val df = sql(
      """
        |SELECT /*+ REPARTITION(userid) */ userid, vset
        |FROM (
        |  SELECT key AS userid,
        |         collect_set(value) OVER (PARTITION BY key) AS vset
        |  FROM testData
        |) u
      """.stripMargin)

    df.collect()
    val plan = df.queryExecution.executedPlan
    val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
    assert(shuffles.size == 1,
      s"Expected 1 shuffle but found ${shuffles.size}:\n$plan")
  }

  test("SPARK-58405: eliminate redundant shuffle and sort for a window consumer partitioned " +
    "and ordered by aliased keys") {
    // Register the `testData` view (scoped to just these tests that need it).
    testData
    // Stacked windows: the outer window is PARTITION BY userid ORDER BY tstamp, where `userid`
    // and `tstamp` are aliases of the inner window's partition key `key` and order key `value`.
    // The inner window's child is already partitioned by `key` and ordered by `[key, value]`;
    // pulling both `key AS userid` and `value AS tstamp` above the inner window projects the
    // partitioning and the full ordering up through the aliases, so the outer window needs
    // neither a redundant shuffle nor a redundant sort. Without the rule the outer window adds
    // one of each (2 shuffles, 2 sorts). `size(vset)` keeps the inner window output live so it
    // is not pruned away.
    val df = sql(
      """
        |SELECT userid, tstamp,
        |       sum(size(vset)) OVER (PARTITION BY userid ORDER BY tstamp) AS s
        |FROM (
        |  SELECT key AS userid, value AS tstamp,
        |         collect_set(value) OVER (PARTITION BY key ORDER BY value) AS vset
        |  FROM testData
        |) u
      """.stripMargin)

    df.collect()
    val plan = df.queryExecution.executedPlan
    val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
    val sorts = collect(plan) { case s: SortExec => s }
    assert(shuffles.size == 1,
      s"Expected 1 shuffle but found ${shuffles.size}:\n$plan")
    assert(sorts.size == 1,
      s"Expected 1 sort but found ${sorts.size}:\n$plan")
  }

  test("SPARK-58405: eliminate redundant shuffle across a chain of windows over an aliased key") {
    // Register the `testData` view (scoped to just these tests that need it).
    testData
    // Two adjacent windows (different order specs, so they are not collapsed and leave no Project
    // between them) both partition by `key`; the aggregate downstream groups by `userid`, an alias
    // of `key`. Pulling `key AS userid` up across the whole window chain lets the parent project's
    // `HashPartitioning(userid)` satisfy the aggregate, so no redundant shuffle is inserted.
    // `sum(r1)`/`sum(r2)` keep both window outputs live so the chain is not pruned away.
    val df = sql(
      """
        |SELECT userid, count(*), sum(r1), sum(r2)
        |FROM (
        |  SELECT key AS userid,
        |         row_number() OVER (PARTITION BY key ORDER BY value) AS r1,
        |         rank()       OVER (PARTITION BY key ORDER BY value DESC) AS r2
        |  FROM testData
        |) u
        |GROUP BY 1
      """.stripMargin)

    val expected = sql(
      """
        |SELECT key, count(*), sum(r1), sum(r2)
        |FROM (
        |  SELECT key,
        |         row_number() OVER (PARTITION BY key ORDER BY value) AS r1,
        |         rank()       OVER (PARTITION BY key ORDER BY value DESC) AS r2
        |  FROM testData
        |)
        |GROUP BY 1
      """.stripMargin)
    checkAnswer(df, expected.collect())

    val plan = df.queryExecution.executedPlan
    val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
    assert(shuffles.size == 1,
      s"Expected 1 shuffle but found ${shuffles.size}:\n$plan")
  }

  test("SPARK-50593: alias projection must not substitute a transform's literal parameter") {
    // `aliasMap` is built from ANY Alias child, so `32 AS w` maps Literal(32) -> w, and
    // `projectExpression` matches on `aliasMap.contains(e.canonicalized)` for any expression. A
    // Literal has no children, so the `containsChild.nonEmpty` fallback does not re-offer it: the
    // substitution would be unconditional, turning bucket(32, id) into bucket(w, pk).
    val id = AttributeReference("id", IntegerType)()
    val bucketExpr = TransformExpression(BucketFunction, Seq(Literal(32), id), BitSet(0))
    val keys1d = Seq(InternalRow(0), InternalRow(1), InternalRow(2))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(id),
      partitioning = KeyedPartitioning(Seq(bucketExpr), keys1d))
    val pk = Alias(id, "pk")()
    val w = Alias(Literal(32), "w")()
    val project = ProjectExec(Seq(pk, w), child)

    project.outputPartitioning match {
      case kp: KeyedPartitioning =>
        kp.expressions.head match {
          case te: TransformExpression =>
            assert(te.children.head === Literal(32),
              "the literal parameter must survive the projection, not become the alias `w`")
            assert(te.references.size === 1,
              "one reference only -- KeyedShuffleSpec.keyPositions asserts this")
            assert(te.isSameFunction(bucketExpr),
              "identity must be preserved, so SPJ is not silently lost")
            assert(te.columnSlots.head.asInstanceOf[Attribute].name === "pk",
              "the column slot is still retargeted at the aliased attribute")
          case other => fail(s"Expected TransformExpression, got $other")
        }
        assert(KeyedPartitioning.supportsExpressions(kp.expressions),
          "the projected partitioning must still be SPJ-eligible")
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-50593: alias projection keeps a transform ordering in step with its partitioning") {
    // A scan no longer reports an ordering that holds a partition transform (SPARK-59995), but an
    // ordering over one still goes through the same alias projection as the partitioning. Projected
    // through `32 AS w`, both must keep the literal, or the two stop matching.
    val id = AttributeReference("id", IntegerType)()
    val bucketExpr = TransformExpression(BucketFunction, Seq(Literal(32), id), BitSet(0))
    val child = DummyLeafExecWithPartitioning(
      output = Seq(id),
      partitioning = KeyedPartitioning(Seq(bucketExpr), Seq(InternalRow(0), InternalRow(1))),
      ordering = Seq(SortOrder(bucketExpr, Ascending)))
    val project = ProjectExec(Seq(Alias(id, "pk")(), Alias(Literal(32), "w")()), child)

    val orderExpr = project.outputOrdering match {
      case Seq(so) => so.child
      case other => fail(s"Expected one sort order, got $other")
    }
    assert(orderExpr.references.size === 1, s"the literal became an attribute: $orderExpr")
    project.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(orderExpr.semanticEquals(kp.expressions.head),
          s"ordering $orderExpr no longer matches partitioning ${kp.expressions.head}")
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-50593: alias projection keeps literals of nested transforms") {
    val id = AttributeReference("id", IntegerType)()
    val nested = TransformExpression(BucketFunction,
      Seq(Literal(4), TransformExpression(BucketFunction, Seq(Literal(32), id), BitSet(0))),
        BitSet(0))
    val child = DummyLeafExecWithPartitioning(Seq(id), UnknownPartitioning(2),
      Seq(SortOrder(nested, Ascending)))
    val project = ProjectExec(Seq(Alias(id, "pk")(), Alias(Literal(32), "w")()), child)
    val orderExpr = project.outputOrdering.head.child
    val projectedId = project.output.head
    assert(orderExpr === TransformExpression(BucketFunction, Seq(Literal(4),
      TransformExpression(BucketFunction, Seq(Literal(32), projectedId), BitSet(0))), BitSet(0)),
      s"the nested transforms should keep their literals: $orderExpr")
  }

  test("SPARK-50593: alias projection maps a literal that is not a transform parameter") {
    // Only a transform's own literal parameters stay literals. Any other literal maps to the alias
    // that holds it: a parent above a cache, where FoldablePropagation cannot inline
    // the alias, asks for `(a, z)`.
    val a = AttributeReference("a", IntegerType)()
    val child = DummyLeafExecWithPartitioning(Seq(a), HashPartitioning(Seq(a, Literal(0)), 5))
    val z = Alias(Literal(0), "z")()
    val project = ProjectExec(Seq(a, z), child)
    // The constant spelling `(a, 0)` is advertised too (SPARK-62263).
    assert(project.outputPartitioning.satisfies(ClusteredDistribution(Seq(a, z.toAttribute))),
      project.outputPartitioning)
  }

  test("SPARK-62263: a foldable alias advertises both partitioning spellings") {
    val a = AttributeReference("a", IntegerType)()
    val child = DummyLeafExecWithPartitioning(Seq(a), HashPartitioning(Seq(Add(a, Literal(1))), 4))
    val one = Alias(Literal(1), "one")()
    val plan = ProjectExec(Seq(a, one), child)
    // Both spellings are advertised, whichever one a requirement keeps.
    assert(plan.outputPartitioning.satisfies(
      ClusteredDistribution(Seq(Add(a, Literal(1))))))
    assert(plan.outputPartitioning.satisfies(
      ClusteredDistribution(Seq(Add(a, one.toAttribute)))))
  }

  test("SPARK-62263: a foldable alias must not force a redundant shuffle") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val base = spark.range(10).selectExpr("cast(id as int) as a")
      val left = base.repartition($"a" + 1).selectExpr("a", "1 as one")
      val right = base.selectExpr("a as k")
      val df = left.join(right, left("a") + 1 === right("k"))

      // Correct result: a in 0..8 joins with k = a + 1.
      val rows = df.collect().map(r => (r.getInt(0), r.getInt(2))).toSet
      assert(rows == (0 until 9).map(i => (i, i + 1)).toSet, rows)

      // The Project must keep the constant spelling `a + 1` the child advertises, so the join
      // reuses the user's `repartition(a + 1)` instead of adding a second exchange.
      val plan = df.queryExecution.executedPlan
      val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
      assert(shuffles.size == 2,
        s"Expected 2 shuffles but found ${shuffles.size}: " +
          s"${shuffles.map(_.outputPartitioning).mkString(", ")}\n$plan")
    }
  }

  test("SPARK-62263: an alias-spelled requirement right above the projection") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      // FoldablePropagation rewrites `a + one` to `a + 1` here, so master plans 3 shuffles.
      val base = spark.range(10).selectExpr("cast(id as int) as a")
      val left = base.repartition($"a" + 1).selectExpr("a", "1 as one")
      val right = base.selectExpr("a as k")
      val df = left.join(right, left("a") + left("one") === right("k"))
      val plan = df.queryExecution.executedPlan
      val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
      assert(shuffles.size == 2,
        s"Expected 2 shuffles but found ${shuffles.size}: " +
          s"${shuffles.map(_.outputPartitioning).mkString(", ")}\n$plan")
    }
  }

  test("SPARK-62263: an alias-spelled requirement across CollectMetrics") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      // CollectMetrics stops FoldablePropagation, so the join keeps the alias spelling.
      val base = spark.range(10).selectExpr("cast(id as int) as a")
      val right = base.selectExpr("a as k")
      val proj = base.repartition($"a" + 1).selectExpr("a", "1 as one")
      val obs = proj.observe("m", count(lit(1)))
      val df = obs.join(right, obs("a") + obs("one") === right("k"))
      val plan = df.queryExecution.executedPlan
      val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
      assert(shuffles.size == 2,
        s"Expected 2 shuffles but found ${shuffles.size}: " +
          s"${shuffles.map(_.outputPartitioning).mkString(", ")}\n$plan")
      assert(df.collect().size == 9)
    }
  }

  test("SPARK-62263: an alias-spelled requirement over a local checkpoint") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      // A checkpoint records only the first advertised partitioning, so the alias spelling must
      // stay first.
      val base = spark.range(10).selectExpr("cast(id as int) as a")
      val right = base.selectExpr("a as k")
      val proj = base.repartition($"a" + 1).selectExpr("a", "1 as one")
      val cp = proj.localCheckpoint()
      cp.count()
      val df = cp.join(right, cp("a") + cp("one") === right("k"))
      val plan = df.queryExecution.executedPlan
      val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
      // The repartition is materialized inside the checkpoint, so only the right side shuffles;
      // the checkpoint side reuses the recorded partitioning.
      assert(shuffles.size == 1,
        s"Expected only the right side to shuffle but found ${shuffles.size}: " +
          s"${shuffles.map(_.outputPartitioning).mkString(", ")}\n$plan")
    }
  }

  test("SPARK-62263: both spellings survive an attribute rename") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val base = spark.range(10).selectExpr("cast(id as int) as a")
      val df = base.repartition($"a" + 1).selectExpr("a as x", "1 as one")
      val partitionings = df.queryExecution.executedPlan.outputPartitioning match {
        case c: PartitioningCollection => c.partitionings
        case p => Seq(p)
      }
      val hashes = partitionings.collect { case h: HashPartitioning => h.expressions.map(_.sql) }
      assert(hashes.contains(Seq("(x + one)")), hashes)
      assert(hashes.contains(Seq("(x + 1)")), hashes)
    }
  }

  test("SPARK-62263: a multi-key partitioning is not crowded out by the alternatives") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      // Forking each of seven aliased literals into an alias and a literal would fill
      // `EXPRESSION_PROJECTION_CANDIDATE_LIMIT` from the first collection member and drop the
      // join's `hashpartitioning(b1..b7)`, so the window would shuffle again.
      val l = spark.range(20).selectExpr((1 to 7).map(i => s"cast(id as int) as a$i"): _*)
      val r = spark.range(20).selectExpr((1 to 7).map(i => s"cast(id as int) as b$i"): _*)
      val w = Window.partitionBy((1 to 7).map(i => col(s"b$i")): _*).orderBy("a1")
      val df = l.join(r, (1 to 7).map(i => l(s"a$i") + 1 === r(s"b$i")).reduce(_ && _))
        .selectExpr("*", "1 as one")
        .observe("m", count(lit(1))) // keeps FoldablePropagation from lifting `one`
        .withColumn("rn", row_number().over(w))
      val plan = df.queryExecution.executedPlan
      val shuffles = collect(plan) { case e: ShuffleExchangeExec => e }
      assert(shuffles.size == 2,
        s"Expected 2 shuffles but found ${shuffles.size}: " +
          s"${shuffles.map(_.outputPartitioning).mkString(", ")}\n$plan")
    }
  }

  test("SPARK-62263: a foldable alias advertises both ordering spellings") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val base = spark.range(10).selectExpr("cast(id as int) as a")
      val df = base.sortWithinPartitions($"a" + 1).selectExpr("a", "1 as one")
      df.collect()
      val ordering = df.queryExecution.executedPlan.outputOrdering
      assert(ordering.size == 1, ordering)
      // The alias spelling stays primary; the constant spelling is an alternative.
      assert(ordering.head.sql == "(a + one) ASC NULLS FIRST", ordering.head.sql)
      assert(ordering.head.sameOrderExpressions.map(_.sql) == Seq("(a + 1)"),
        ordering.head.sameOrderExpressions)
    }
  }

  test("SPARK-62263: a multi-key KeyedPartitioning is not crowded out by the alternatives") {
    val a = (1 to 5).map(i => AttributeReference(s"a$i", IntegerType)())
    val b = (1 to 5).map(i => AttributeReference(s"b$i", IntegerType)())
    val one = Alias(Literal(1), "one")()
    val keys = Seq(InternalRow(1, 1, 1, 1, 1), InternalRow(2, 2, 2, 2, 2))
    val childPartitioning = PartitioningCollection.fromPartitionings(Seq(
      KeyedPartitioning(a.map(Add(_, Literal(1))), keys),
      KeyedPartitioning(b, keys)))
    val child = DummyLeafExecWithPartitioning(a ++ b, childPartitioning)
    val plan = ProjectExec(a ++ b :+ one, child)

    // Without separating the two spellings, 3^5 = 243 combinations would fill
    // `EXPRESSION_PROJECTION_CANDIDATE_LIMIT` (100) and drop `[b1..b5]`. Separating them keeps all
    // 32 master combinations first, followed by 31 constant-containing combinations (`2^5 - 1`).
    val kps = plan.outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
    assert(kps.size == 63, kps.size)
    assert(plan.outputPartitioning.satisfies(ClusteredDistribution(b)))
    assert(plan.outputPartitioning.satisfies(ClusteredDistribution(a.map(Add(_, Literal(1))))))
    assert(plan.outputPartitioning.satisfies(ClusteredDistribution(a.map(Add(_, one.toAttribute)))))

    // Outer aliases on expressions that also contain a foldable alias must not emit duplicate KPs.
    val z = a.take(2).zipWithIndex.map { case (attr, i) =>
      Alias(Add(attr, Literal(1)), s"z${i + 1}")()
    }
    val keys2d = Seq(InternalRow(1, 1), InternalRow(2, 2))
    val dedupChild = DummyLeafExecWithPartitioning(
      a.take(2), KeyedPartitioning(a.take(2).map(Add(_, Literal(1))), keys2d))
    val dedupPlan = ProjectExec(a.take(2) ++ z :+ one, dedupChild)
    val dedupKps = dedupPlan.outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
    assert(dedupKps.size == 5, dedupKps.size)

    // Non-leaf foldable aliases already keep their expression in the first pass.
    val three = Alias(Add(Literal(1), Literal(2)), "three")()
    val nonLeafChild = DummyLeafExecWithPartitioning(
      Seq(a.head), KeyedPartitioning(Seq(Add(a.head, Add(Literal(1), Literal(2)))),
        Seq(InternalRow(1), InternalRow(2))))
    val nonLeafPlan = ProjectExec(Seq(a.head, three), nonLeafChild)
    val nonLeafKps =
      nonLeafPlan.outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
    assert(nonLeafKps.size == 2, nonLeafKps.size)

    // Positions without a foldable alias fall back to `aliasSpelling` in the constant pass.
    val partialChildPartitioning = PartitioningCollection.fromPartitionings(Seq(
      KeyedPartitioning(Seq(Add(a(0), Literal(1)), a(1)), keys2d),
      KeyedPartitioning(b.take(2), keys2d)))
    val partialPlan = ProjectExec(
      a.take(2) ++ b.take(2) :+ one,
      DummyLeafExecWithPartitioning(a.take(2) ++ b.take(2), partialChildPartitioning))
    assert(partialPlan.outputPartitioning.satisfies(
      ClusteredDistribution(Seq(Add(a(0), Literal(1)), b(1)))))
    assert(partialPlan.outputPartitioning.satisfies(
      ClusteredDistribution(Seq(Add(a(0), Literal(1)), a(1)))))
  }

  test("SPARK-62263: constant spellings do not crowd out later members or sameOrderExpressions") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      // NB1: 64 alias combinations on member 0 (a_i / x_i) plus 64 constant combinations must not
      // crowd out member 1 `HashPartitioning(b1..b6)` under candidate limit 100.
      val l = spark.range(10).selectExpr((1 to 6).map(i => s"cast(id as int) as a$i"): _*)
      val r = spark.range(10).selectExpr((1 to 6).map(i => s"cast(id as int) as b$i"): _*)
      val projExprs = (1 to 6).flatMap(i => Seq(s"a$i", s"a$i as x$i")) ++
        (1 to 6).map(i => s"b$i") :+ "1 as one"
      val w = Window.partitionBy((1 to 6).map(i => col(s"b$i")): _*).orderBy("a1")
      val dfPart = l.join(r, (1 to 6).map(i => l(s"a$i") + 1 === r(s"b$i")).reduce(_ && _))
        .selectExpr(projExprs: _*)
        .observe("m", count(lit(1)))
        .withColumn("rn", row_number().over(w))
      val partPlan = dfPart.queryExecution.executedPlan
      val shuffles = collect(partPlan) { case e: ShuffleExchangeExec => e }
      assert(shuffles.size == 2,
        s"Expected 2 shuffles but found ${shuffles.size}:\n$partPlan")

      // NB2: 64 alias combinations on `SortOrder.child` plus 64 constant combinations must not
      // crowd out `sameOrderExpressions` (`b1`) under candidate limit 100.
      withSQLConf(SQLConf.PREFER_SORTMERGEJOIN.key -> "true") {
        val rSingle = spark.range(10).selectExpr("cast(id as int) as b1")
        val sumKey = (1 to 6).map(i => l(s"a$i")).reduce(_ + _) + 1
        val ordExprs = (1 to 6).flatMap(i => Seq(s"a$i", s"a$i as x$i")) ++
          Seq("b1", "1 as one")
        val dfSort = l.join(rSingle, sumKey === rSingle("b1"))
          .selectExpr(ordExprs: _*)
          .observe("m", count(lit(1)))
          .sortWithinPartitions($"b1")
        val sortPlan = dfSort.queryExecution.executedPlan
        val sorts = collect(sortPlan) { case s: SortExec => s }
        assert(sorts.size == 2,
          s"Expected 2 sorts but found ${sorts.size}:\n$sortPlan")
      }
    }

    // KeyedPartitioning + HashPartitioning: `KP`'s constant spelling must come after `HP`'s alias
    // spelling so a tight candidate limit does not drop `HP`.
    val a = (1 to 2).map(i => AttributeReference(s"a$i", IntegerType)())
    val b = (1 to 2).map(i => AttributeReference(s"b$i", IntegerType)())
    val one = Alias(Literal(1), "one")()
    val two = Alias(Literal(2), "two")()
    val keys2d = Seq(InternalRow(1, 1), InternalRow(2, 2))
    withSQLConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT.key -> "2") {
      val mixed = PartitioningCollection.fromPartitionings(Seq(
        KeyedPartitioning(Seq(Add(a(0), Literal(1))), Seq(InternalRow(1), InternalRow(2))),
        HashPartitioning(Seq(b(0)), 2)))
      val mixedPlan = ProjectExec(
        Seq(a(0), b(0), one),
        DummyLeafExecWithPartitioning(Seq(a(0), b(0)), mixed))
      assert(mixedPlan.outputPartitioning.satisfies(ClusteredDistribution(Seq(b(0)))))
    }

    // NB3: When two KP members have foldable leaves at different positions, each member's own
    // constant spelling as well as the cross-member constant spelling must be advertised.
    val crossKp = PartitioningCollection.fromPartitionings(Seq(
      KeyedPartitioning(Seq(Add(a(0), Literal(1)), a(1)), keys2d),
      KeyedPartitioning(Seq(b(0), Add(b(1), Literal(2))), keys2d)))
    val crossPlan = ProjectExec(
      a ++ b ++ Seq(one, two),
      DummyLeafExecWithPartitioning(a ++ b, crossKp))
    val crossKps = crossPlan.outputPartitioning.asInstanceOf[PartitioningCollection].partitionings
    assert(crossKps.size == 7, crossKps.size)
    assert(crossPlan.outputPartitioning.satisfies(
      ClusteredDistribution(Seq(Add(a(0), Literal(1)), a(1)))))
    assert(crossPlan.outputPartitioning.satisfies(
      ClusteredDistribution(Seq(b(0), Add(b(1), Literal(2))))))
    assert(crossPlan.outputPartitioning.satisfies(
      ClusteredDistribution(Seq(Add(a(0), Literal(1)), Add(b(1), Literal(2))))))
  }
}

private case class DummyLeafExecWithPartitioning(
    output: Seq[Attribute],
    partitioning: Partitioning,
    ordering: Seq[SortOrder] = Nil
  ) extends LeafExecNode {
  override protected def doExecute(): RDD[InternalRow] = null
  override def outputPartitioning: Partitioning = partitioning
  override def outputOrdering: Seq[SortOrder] = ordering
}

private case class DummyLeafPlanExec(output: Seq[Attribute]) extends LeafExecNode {
  override protected def doExecute(): RDD[InternalRow] = null
  override def outputPartitioning: Partitioning = {
    PartitioningCollection(output.map(attr => HashPartitioning(Seq(attr), 4)))
  }
}
