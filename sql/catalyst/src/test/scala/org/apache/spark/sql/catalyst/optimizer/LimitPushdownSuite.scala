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
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, GenericInternalRow, NamedExpression, PythonUDF, ScalarSubquery}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.types.IntegerType

class LimitPushdownSuite extends PlanTest {

  private object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Subqueries", Once,
        EliminateSubqueryAliases) ::
      Batch("Limit pushdown", FixedPoint(100),
        LimitPushDown,
        EliminateLimits,
        ConstantFolding,
        BooleanSimplification) :: Nil
  }

  private val testRelation = LocalRelation.fromExternalRows(
    Seq("a".attr.int, "b".attr.int, "c".attr.int),
    1.to(6).map(_ => Row(1, 2, 3)))
  private val testRelation2 = LocalRelation.fromExternalRows(
    Seq("d".attr.int, "e".attr.int, "f".attr.int),
    1.to(6).map(_ => Row(1, 2, 3)))
  private val x = testRelation.subquery("x")
  private val y = testRelation.subquery("y")

  // Union ---------------------------------------------------------------------------------------

  test("Union: limit to each side") {
    val unionQuery = Union(testRelation, testRelation2).limit(1)
    val unionOptimized = Optimize.execute(unionQuery.analyze)
    val unionCorrectAnswer =
      Limit(1, Union(LocalLimit(1, testRelation), LocalLimit(1, testRelation2))).analyze
    comparePlans(unionOptimized, unionCorrectAnswer)
  }

  test("Union: limit to each side with constant-foldable limit expressions") {
    val unionQuery = Union(testRelation, testRelation2).limit(Add(1, 1))
    val unionOptimized = Optimize.execute(unionQuery.analyze)
    val unionCorrectAnswer =
      Limit(2, Union(LocalLimit(2, testRelation), LocalLimit(2, testRelation2))).analyze
    comparePlans(unionOptimized, unionCorrectAnswer)
  }

  test("Union: limit to each side with the new limit number") {
    val unionQuery = Union(testRelation, testRelation2.limit(3)).limit(1)
    val unionOptimized = Optimize.execute(unionQuery.analyze)
    val unionCorrectAnswer =
      Limit(1, Union(LocalLimit(1, testRelation), LocalLimit(1, testRelation2))).analyze
    comparePlans(unionOptimized, unionCorrectAnswer)
  }

  test("Union: no limit to both sides if children having smaller limit values") {
    val unionQuery =
      Union(testRelation.limit(1), testRelation2.select($"d", $"e", $"f").limit(1)).limit(2)
    val unionOptimized = Optimize.execute(unionQuery.analyze)
    val unionCorrectAnswer =
      Union(testRelation.limit(1), testRelation2.select($"d", $"e", $"f").limit(1)).analyze
    comparePlans(unionOptimized, unionCorrectAnswer)
  }

  test("Union: limit to each sides if children having larger limit values") {
    val unionQuery =
      Union(testRelation.limit(3), testRelation2.select($"d", $"e", $"f").limit(4)).limit(2)
    val unionOptimized = Optimize.execute(unionQuery.analyze)
    val unionCorrectAnswer =
      Limit(2, Union(
        LocalLimit(2, testRelation), LocalLimit(2, testRelation2.select($"d", $"e", $"f")))).analyze
    comparePlans(unionOptimized, unionCorrectAnswer)
  }

  // Outer join ----------------------------------------------------------------------------------

  test("left outer join") {
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.join(y, LeftOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, y), LeftOuter, condition).limit(1).analyze
      } else {
        LocalLimit(1, x).join(y, LeftOuter, condition).limit(1).analyze
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("left outer join and left sides are limited") {
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.limit(2).join(y, LeftOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, y), LeftOuter, condition).limit(1).analyze
      } else {
        LocalLimit(1, x).join(y, LeftOuter, condition).limit(1).analyze
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("left outer join and right sides are limited") {
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.join(y.limit(2), LeftOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, y), LeftOuter, condition).limit(1).analyze
      } else {
        LocalLimit(1, x).join(Limit(2, y), LeftOuter, condition).limit(1).analyze
      }
      comparePlans( Optimize.execute(originalQuery), optimized)
    }
  }

  test("right outer join") {
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.join(y, RightOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, y), RightOuter, condition).limit(1).analyze
      } else {
        x.join(LocalLimit(1, y), RightOuter, condition).limit(1).analyze
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("right outer join and right sides are limited") {
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.join(y.limit(2), RightOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, y), RightOuter, condition).limit(1).analyze
      } else {
        x.join(LocalLimit(1, y), RightOuter, condition).limit(1).analyze
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("right outer join and left sides are limited") {
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.limit(2).join(y, RightOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, y), RightOuter, condition).limit(1).analyze
      } else {
        Limit(2, x).join(LocalLimit(1, y), RightOuter, condition).limit(1).analyze
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("larger limits are not pushed on top of smaller ones in right outer join") {
    val originalQuery = x.join(y.limit(5), RightOuter).limit(10)
    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer = Limit(10, x.join(Limit(5, y), RightOuter)).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("full outer join where neither side is limited and both sides have same statistics") {
    assert(x.stats.sizeInBytes === y.stats.sizeInBytes)
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.join(y, FullOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, y), FullOuter, condition).limit(1).analyze
      } else {
        // No pushdown for FULL OUTER JOINS.
        originalQuery
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("full outer join where neither side is limited and left side has larger statistics") {
    val nulls = new GenericInternalRow(
      Seq.fill(testRelation.output.length)(null).toArray.asInstanceOf[Array[Any]])
    val xBig = testRelation.copy(data = Seq.fill(10)(nulls)).subquery("x")
    assert(xBig.stats.sizeInBytes > y.stats.sizeInBytes)
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = xBig.join(y, FullOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, xBig).join(LocalLimit(1, y), FullOuter, condition).limit(1).analyze
      } else {
        // No pushdown for FULL OUTER JOINS.
        originalQuery
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("full outer join where neither side is limited and right side has larger statistics") {
    val nulls = new GenericInternalRow(
      Seq.fill(testRelation.output.length)(null).toArray.asInstanceOf[Array[Any]])
    val yBig = testRelation.copy(data = Seq.fill(10)(nulls)).subquery("y")
    assert(x.stats.sizeInBytes < yBig.stats.sizeInBytes)
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.join(yBig, FullOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, yBig), FullOuter, condition).limit(1).analyze
      } else {
        // No pushdown for FULL OUTER JOINS.
        originalQuery
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("full outer join where both sides are limited") {
    Seq(Some("x.a".attr === "y.b".attr), None).foreach { condition =>
      val originalQuery = x.limit(2).join(y.limit(2), FullOuter, condition).limit(1).analyze
      val optimized = if (condition.isEmpty) {
        LocalLimit(1, x).join(LocalLimit(1, y), FullOuter, condition).limit(1).analyze
      } else {
        // No pushdown for FULL OUTER JOINS.
        originalQuery
      }
      comparePlans(Optimize.execute(originalQuery), optimized)
    }
  }

  test("SPARK-33433: Change Aggregate max rows to 1 if grouping is empty") {
    val analyzed1 = Limit(1, Union(
      x.groupBy()(count(1)),
      y.groupBy()(count(1)))).analyze
    val optimized1 = Optimize.execute(analyzed1)
    comparePlans(analyzed1, optimized1)

    // test push down
    val analyzed2 = Limit(1, Union(
      x.groupBy($"a")(count(1)),
      y.groupBy($"b")(count(1)))).analyze
    val optimized2 = Optimize.execute(analyzed2)
    val expected2 = Limit(1, Union(
      LocalLimit(1, x.groupBy($"a")(count(1))),
      LocalLimit(1, y.groupBy($"b")(count(1))))).analyze
    comparePlans(expected2, optimized2)
  }

  test("SPARK-26138: pushdown limit through InnerLike when condition is empty") {
    Seq(Cross, Inner).foreach { joinType =>
      val originalQuery = x.join(y, joinType).limit(1)
      val optimized = Optimize.execute(originalQuery.analyze)
      val correctAnswer = Limit(1, LocalLimit(1, x).join(LocalLimit(1, y), joinType)).analyze
      comparePlans(optimized, correctAnswer)
    }
  }

  test("SPARK-26138: Should not pushdown limit through InnerLike when condition is not empty") {
    Seq(Cross, Inner).foreach { joinType =>
      val originalQuery = x.join(y, joinType, Some("x.a".attr === "y.b".attr)).limit(1)
      val optimized = Optimize.execute(originalQuery.analyze)
      val correctAnswer = Limit(1, x.join(y, joinType, Some("x.a".attr === "y.b".attr))).analyze
      comparePlans(optimized, correctAnswer)
    }
  }

  test("SPARK-34514: Push down limit through LEFT SEMI and LEFT ANTI join") {
    // Push down when condition is empty
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val originalQuery = x.join(y, joinType).limit(5)
      val optimized = Optimize.execute(originalQuery.analyze)
      val correctAnswer = Limit(5, LocalLimit(5, x).join(LocalLimit(1, y), joinType)).analyze
      comparePlans(optimized, correctAnswer)
    }

    // No push down when condition is not empty
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val originalQuery = x.join(y, joinType, Some("x.a".attr === "y.b".attr)).limit(1)
      val optimized = Optimize.execute(originalQuery.analyze)
      val correctAnswer = Limit(1, x.join(y, joinType, Some("x.a".attr === "y.b".attr))).analyze
      comparePlans(optimized, correctAnswer)
    }
  }

  test("SPARK-34622: Fix Push down limit through join if its output is not match the LocalLimit") {
    val joinCondition = Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr)
    val originalQuery = x.join(y, LeftOuter, joinCondition).select("x.a".attr).limit(5)
    val optimized = Optimize.execute(originalQuery.analyze)
    val correctAnswer =
      Limit(5, LocalLimit(5, x).join(y, LeftOuter, joinCondition).select("x.a".attr)).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-36183: Push down limit 1 through Aggregate if it is group only") {
    // Push down when it is group only and limit 1.
    comparePlans(
      Optimize.execute(x.groupBy("x.a".attr)("x.a".attr).limit(1).analyze),
      LocalLimit(1, x).select("x.a".attr).limit(1).analyze)

    comparePlans(
      Optimize.execute(x.groupBy("x.a".attr)("x.a".attr).select("x.a".attr).limit(1).analyze),
      LocalLimit(1, x).select("x.a".attr).select("x.a".attr).limit(1).analyze)

    comparePlans(
      Optimize.execute(x.union(y).groupBy("x.a".attr)("x.a".attr).limit(1).analyze),
      LocalLimit(1, LocalLimit(1, x).union(LocalLimit(1, y))).select("x.a".attr).limit(1).analyze)

    comparePlans(
      Optimize.execute(
        x.groupBy("x.a".attr)("x.a".attr)
          .select("x.a".attr.as("a1"), "x.a".attr.as("a2")).limit(1).analyze),
      LocalLimit(1, x).select("x.a".attr)
        .select("x.a".attr.as("a1"), "x.a".attr.as("a2")).limit(1).analyze)

    // No push down
    comparePlans(
      Optimize.execute(x.groupBy("x.a".attr)("x.a".attr).limit(2).analyze),
      x.groupBy("x.a".attr)("x.a".attr).limit(2).analyze)

    comparePlans(
      Optimize.execute(x.groupBy("x.a".attr)("x.a".attr, count("x.a".attr)).limit(1).analyze),
      x.groupBy("x.a".attr)("x.a".attr, count("x.a".attr)).limit(1).analyze)
  }

  test("SPARK-60150: Push down limit 1 below a group only Aggregate on a float key") {
    val d = $"d".double
    val i = $"i".int
    val relation = LocalRelation.fromExternalRows(Seq(d, i), Seq(Row(-0.0d, 1), Row(0.0d, 2)))
    // The aggregate outputs the float key normalized, and a project would output it raw, so the
    // aggregate is kept and only the limit is pushed below it.
    comparePlans(
      Optimize.execute(relation.groupBy(d)(d).limit(1).analyze),
      LocalLimit(1, relation).groupBy(d)(d).limit(1).analyze)
    comparePlans(
      Optimize.execute(relation.groupBy(d)(d).select(d).limit(1).analyze),
      LocalLimit(1, relation).groupBy(d)(d).select(d).limit(1).analyze)
    // Replaced by a project when the float key is not output.
    comparePlans(
      Optimize.execute(relation.groupBy(d, i)(i).limit(1).analyze),
      LocalLimit(1, relation).select(i).limit(1).analyze)
  }

  test("Push down limit 1 through Offset") {
    comparePlans(
      Optimize.execute(testRelation.offset(2).limit(1).analyze),
      GlobalLimit(1, Offset(2, LocalLimit(3, testRelation))).analyze)
  }

  test("SPARK-60501: keep a limit above a Project with a scalar subquery with a domain join " +
      "with keepLimitAbove") {
    val Seq(a, _, _) = testRelation.output
    val Seq(d, e, _) = testRelation2.output
    val agg = testRelation2.groupBy()(max(e).as("m")).analyze
    def withDomainJoin(marked: Boolean): NamedExpression = {
      val domainJoin = DomainJoin(Seq(d), testRelation2, keepLimitAbove = marked)
      ScalarSubquery(domainJoin.groupBy()(max(e).as("m")), outerAttrs = Seq(a)).as("s")
    }
    // The joins that RewriteCorrelatedScalarSubquery builds for a domain join with keepLimitAbove
    // compute the input of the Project again, so a limit there could keep other rows.
    val join = testRelation.join(testRelation2, LeftOuter, Some(a === d))
    val groupOnly = testRelation.groupBy(a)(a)
    // Not analyzed, since the analyzer would recompute the outer references from the plan.
    val keptAbove = Project(Seq(a, withDomainJoin(marked = true)), join).limit(2)
    comparePlans(Optimize.execute(keptAbove), keptAbove)
    val limitOneKeptAbove = Project(Seq(a, withDomainJoin(marked = true)), groupOnly).limit(1)
    comparePlans(Optimize.execute(limitOneKeptAbove), limitOneKeptAbove)
    // Other scalar subqueries, also correlated ones and ones with domain joins without
    // keepLimitAbove, keep the pushdown of before.
    Seq(withDomainJoin(marked = false), ScalarSubquery(agg, outerAttrs = Seq(a)).as("s"),
        ScalarSubquery(agg).as("s")).foreach { s =>
      comparePlans(
        Optimize.execute(Project(Seq(a, s), join).limit(2)),
        Project(Seq(a, s),
          LocalLimit(2, testRelation).join(testRelation2, LeftOuter, Some(a === d))).limit(2))
      comparePlans(
        Optimize.execute(Project(Seq(a, s), groupOnly).limit(1)),
        Project(Seq(a, s), Project(Seq(a), LocalLimit(1, testRelation))).limit(1))
    }
  }

  test("SPARK-39511: Push limit 1 to right side if join type is LeftSemiOrAnti") {
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      comparePlans(
        Optimize.execute(x.join(y, joinType).analyze),
        x.join(LocalLimit(1, y), joinType).analyze)
    }

    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      comparePlans(
        Optimize.execute(x.join(y.limit(2), joinType).analyze),
        x.join(LocalLimit(1, y), joinType).analyze)
    }

    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val originalQuery1 = x.join(LocalLimit(1, y), joinType).analyze
      val originalQuery2 = x.join(y.limit(1), joinType).analyze

      comparePlans(Optimize.execute(originalQuery1), originalQuery1)
      comparePlans(Optimize.execute(originalQuery2), originalQuery2)
    }
  }

  // A GlobalLimit over a global Sort keeps the top rows. A LocalLimit keeps the first rows of each
  // partition, so it cannot replace that GlobalLimit.
  private def top5 = testRelation.orderBy($"a".asc).limit(5)

  test("SPARK-62092: Union keeps the GlobalLimit over a global Sort") {
    val originalQuery = Union(top5, testRelation2).limit(3)
    val correctAnswer =
      Limit(3, Union(LocalLimit(3, top5), LocalLimit(3, testRelation2))).analyze
    comparePlans(Optimize.execute(originalQuery.analyze), correctAnswer)
  }

  test("SPARK-62092: outer join keeps the GlobalLimit over a global Sort on the outer side") {
    val condition = Some("x.a".attr === "y.a".attr)
    comparePlans(
      Optimize.execute(top5.subquery("x").join(y, LeftOuter, condition).limit(3).analyze),
      Limit(3, LocalLimit(3, top5.subquery("x")).join(y, LeftOuter, condition)).analyze)
    comparePlans(
      Optimize.execute(x.join(top5.subquery("y"), RightOuter, condition).limit(3).analyze),
      Limit(3, x.join(LocalLimit(3, top5.subquery("y")), RightOuter, condition)).analyze)
  }

  test("SPARK-62092: the GlobalLimit stays when a Project or Filter sits above the Sort") {
    val projected = testRelation.orderBy($"a".asc).select($"a", $"b").limit(5)
    val filtered = testRelation.orderBy($"a".asc).where($"b" > 0).limit(5)
    Seq(
      (projected, testRelation2.select($"d", $"e")),
      (filtered, testRelation2)).foreach { case (child, other) =>
      comparePlans(
        Optimize.execute(Union(child, other).limit(3).analyze),
        Limit(3, Union(LocalLimit(3, child), LocalLimit(3, other))).analyze)
    }
  }

  test("SPARK-62092: Python UDF input keeps the GlobalLimit over a global Sort") {
    val child = top5.analyze
    val udf = PythonUDF("pythonUDF", null, IntegerType, Seq(child.output.head),
      PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true)
    val result = AttributeReference("f", IntegerType)()
    comparePlans(
      Optimize.execute(Limit(3, BatchEvalPython(Seq(udf), child.output, Seq(result), child))
        .analyze),
      Limit(3, BatchEvalPython(
        Seq(udf), child.output, Seq(result), LocalLimit(3, child))).analyze)
  }

  test("SPARK-62092: the GlobalLimit stays when a Python UDF sits between the limit and the Sort") {
    val sorted = testRelation.orderBy($"a".asc).analyze
    val udf = PythonUDF("pythonUDF", null, IntegerType, Seq(sorted.output.head),
      PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true)
    val result = AttributeReference("f", IntegerType)()
    def evalPython(child: LogicalPlan): LogicalPlan =
      BatchEvalPython(Seq(udf), sorted.output, Seq(result), child)
    // The UDF rule also puts a LocalLimit under the UDF.
    val kept = GlobalLimit(5, LocalLimit(5, evalPython(LocalLimit(5, sorted))))
    comparePlans(
      Optimize.execute(Union(Limit(5, evalPython(sorted)), Limit(5, evalPython(sorted)))
        .limit(3).analyze),
      Limit(3, Union(LocalLimit(3, kept), LocalLimit(3, kept))).analyze)
  }

  test("SPARK-62092: the GlobalLimit is still removed over a local Sort") {
    val localSort = testRelation.sortBy($"a".asc).limit(5)
    comparePlans(
      Optimize.execute(Union(localSort, testRelation2).limit(3).analyze),
      Limit(3, Union(
        LocalLimit(3, testRelation.sortBy($"a".asc)),
        LocalLimit(3, testRelation2))).analyze)
  }

  test("SPARK-62092: only emptiness of a LEFT SEMI/ANTI right side matters, so its limit goes") {
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      comparePlans(
        Optimize.execute(x.join(top5, joinType).analyze),
        x.join(LocalLimit(1, testRelation.orderBy($"a".asc)), joinType).analyze)
    }
  }
}
