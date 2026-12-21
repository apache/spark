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

package org.apache.spark.sql.catalyst.plans

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression}
import org.apache.spark.sql.catalyst.optimizer.EliminateResolvedHint
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.types.BooleanType

/**
 * Tests for the sameResult function of [[LogicalPlan]].
 */
class SameResultSuite extends SparkFunSuite {
  val testRelation = LocalRelation($"a".int, $"b".int, $"c".int)
  val testRelation2 = LocalRelation($"a".int, $"b".int, $"c".int)

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("EliminateResolvedHint", Once, EliminateResolvedHint) :: Nil
  }

  def assertSameResult(a: LogicalPlan, b: LogicalPlan, result: Boolean = true): Unit = {
    val aAnalyzed = a.analyze
    val bAnalyzed = b.analyze

    if (aAnalyzed.sameResult(bAnalyzed) != result) {
      val comparison = sideBySide(aAnalyzed.toString, bAnalyzed.toString).mkString("\n")
      fail(s"Plans should return sameResult = $result\n$comparison")
    }
  }

  test("relations") {
    assertSameResult(testRelation, testRelation2)
  }

  test("projections") {
    assertSameResult(testRelation.select($"a"), testRelation2.select($"a"))
    assertSameResult(testRelation.select($"b"), testRelation2.select($"b"))
    assertSameResult(testRelation.select($"a", $"b"), testRelation2.select($"a", $"b"))
    assertSameResult(testRelation.select($"b", $"a"), testRelation2.select($"b", $"a"))

    assertSameResult(testRelation, testRelation2.select($"a"), result = false)
    assertSameResult(testRelation.select($"b", $"a"),
      testRelation2.select($"a", $"b"), result = false)
  }

  test("filters") {
    assertSameResult(testRelation.where($"a" === $"b"), testRelation2.where($"a" === $"b"))
  }

  test("sorts") {
    assertSameResult(testRelation.orderBy($"a".asc), testRelation2.orderBy($"a".asc))
  }

  test("union") {
    assertSameResult(Union(Seq(testRelation, testRelation2)),
      Union(Seq(testRelation2, testRelation)))
  }

  test("hint") {
    val df1 = testRelation.join(ResolvedHint(testRelation))
    val df2 = testRelation.join(testRelation)
    assertSameResult(df1, df2)
  }

  test("join hint") {
    val df1 = testRelation.join(testRelation.hint("broadcast"))
    val df2 = testRelation.join(testRelation)
    val df1Optimized = Optimize.execute(df1.analyze)
    val df2Optimized = Optimize.execute(df2.analyze)
    assertSameResult(df1Optimized, df2Optimized)
  }

  test("SPARK-61818: existence join") {
    val Seq(a, b, _) = testRelation.output
    val a2 = testRelation2.output.head
    def existenceJoin(condition: Expression): LogicalPlan = {
      // `RewritePredicateSubquery` creates a fresh `exists` attribute for every join it builds.
      val exists = AttributeReference("exists", BooleanType, nullable = false)()
      testRelation.join(testRelation2, ExistenceJoin(exists), Some(condition))
        .where(exists || b > 0)
    }
    assertSameResult(existenceJoin(a === a2), existenceJoin(a === a2))
    assertSameResult(existenceJoin(a === a2), existenceJoin(a > a2), result = false)
  }

  // Before analysis only allowExactMatches says whether exact matches count, so the canonical form
  // must keep it. Analysis clears the match operands, so only the joins compared unanalyzed fail
  // if the canonical form drops the field before analysis.
  test("SPARK-62650: as-of joins with and without exact matches") {
    val a = testRelation.output.head
    val a2 = testRelation2.output.head
    def asOfJoin(allowExactMatches: Boolean, direction: String): LogicalPlan =
      AsOfJoin(testRelation, testRelation2, a, a2, None, Inner, tolerance = None,
        allowExactMatches = allowExactMatches, direction = AsOfJoinDirection(direction))
    for (direction <- Seq("backward", "forward", "nearest")) {
      withClue(s"$direction: ") {
        assertSameResult(asOfJoin(true, direction), asOfJoin(true, direction))
        assertSameResult(asOfJoin(false, direction), asOfJoin(false, direction))
        assertSameResult(asOfJoin(true, direction), asOfJoin(false, direction), result = false)
        assert(asOfJoin(true, direction).sameResult(asOfJoin(true, direction)))
        assert(asOfJoin(false, direction).sameResult(asOfJoin(false, direction)))
        assert(!asOfJoin(true, direction).sameResult(asOfJoin(false, direction)))
      }
    }
  }
}
