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

package org.apache.spark.sql.catalyst.analysis

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.types.IntegerType

/**
 * Test suite for moving non-deterministic expressions into Project.
 */
class PullOutNondeterministicSuite extends AnalysisTest {

  private lazy val a = $"a".int
  private lazy val b = $"b".int
  private lazy val r = LocalRelation(a, b)
  private lazy val rnd = Rand(10).as("_nondeterministic")
  private lazy val rndref = rnd.toAttribute
  // A subquery on this plan is nondeterministic, with the nondeterministic leaf in its plan.
  private lazy val ndPlan = LocalRelation($"c".int).where(Rand(10) > Literal(0.5))

  test("no-op on filter") {
    checkAnalysis(
      r.where(Rand(10) > Literal(1.0)),
      r.where(Rand(10) > Literal(1.0))
    )
  }

  test("sort") {
    checkAnalysis(
      r.sortBy(SortOrder(Rand(10), Ascending)),
      r.select(a, b, rnd).sortBy(SortOrder(rndref, Ascending)).select(a, b)
    )
  }

  test("aggregate") {
    checkAnalysis(
      r.groupBy(Rand(10))(Rand(10).as("rnd")),
      r.select(a, b, rnd).groupBy(rndref)(rndref.as("rnd"))
    )
  }

  private def checkPullOutSubquery(subquery: Expression): Unit = {
    val pulled = subquery.as("_nondeterministic")
    checkAnalysis(
      r.groupBy(subquery)(subquery.as("s"), count(b).as("cnt")),
      r.select(a, b, pulled)
        .groupBy(pulled.toAttribute)(pulled.toAttribute.as("s"), count(b).as("cnt"))
    )
  }

  test("SPARK-62351: aggregate with a nondeterministic scalar subquery in grouping") {
    checkPullOutSubquery(ScalarSubquery(ndPlan))
  }

  test("SPARK-62351: aggregate with a nondeterministic IN subquery in grouping") {
    checkPullOutSubquery(InSubquery(Seq(a), ListQuery(ndPlan, numCols = 1)))
  }

  test("SPARK-62351: aggregate with a nondeterministic EXISTS subquery in grouping") {
    checkPullOutSubquery(Exists(ndPlan))
  }

  test("SPARK-62351: aggregate with a nondeterministic leaf and subquery in grouping") {
    val subquery = ScalarSubquery(ndPlan)
    val pulled = subquery.as("_nondeterministic")
    checkAnalysis(
      r.groupBy(Rand(10), subquery)(count(b).as("cnt")),
      r.select(a, b, rnd, pulled).groupBy(rndref, pulled.toAttribute)(count(b).as("cnt"))
    )
  }

  test("SPARK-62351: aggregate function in grouping is left for CheckAnalysis") {
    val ndUdaf = PythonUDAF("pyUDAF", null, IntegerType, Seq(a), udfDeterministic = false)
      .toAggregateExpression()
    Seq(ndUdaf, sum(a)).foreach { agg =>
      val plan = r.groupBy(Rand(10), agg)(count(b).as("cnt"))
      comparePlans(PullOutNondeterministic(plan), plan)
      assertAnalysisError(plan, Seq("GROUP_BY_AGGREGATE"))
    }
  }
}
