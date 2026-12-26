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

import java.time.LocalDate

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.types.{DateType, IntegerType, MapType, StringType}

class UnwrapYearInBinaryComparisonSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches: List[Batch] =
      Batch("Unwrap year in binary comparison", FixedPoint(10),
        UnwrapYearInBinaryComparison) :: Nil
  }

  private val testRelation = LocalRelation(
    $"d".date,
    $"ts".timestamp,
    $"s".string,
    AttributeReference("m", MapType(StringType, DateType))(),
    $"st".struct($"d".date))
  private val Seq(d, ts, s, m, st) = testRelation.output
  private val start2020 = Literal(LocalDate.of(2020, 1, 1))
  private val start2021 = Literal(LocalDate.of(2021, 1, 1))

  private def assertRewrite(cond: Expression, expected: Expression): Unit = {
    comparePlans(
      Optimize.execute(testRelation.where(cond).analyze),
      testRelation.where(expected).analyze)
  }

  test("year compared with a literal becomes a date range") {
    assertRewrite(Year(d) === 2020, d >= start2020 && d < start2021)
    assertRewrite(Year(d) > 2020, d >= start2021)
    assertRewrite(Year(d) >= 2020, d >= start2020)
    assertRewrite(Year(d) < 2020, d < start2020)
    assertRewrite(Year(d) <= 2020, d < start2021)
  }

  test("equality is rewritten only if the argument is a column or a struct field") {
    Seq(GetStructField(st, 0), Cast(ts, DateType, Some("UTC"))).foreach { date =>
      assertRewrite(Year(date) === 2020, date >= start2020 && date < start2021)
    }
    Seq(Cast(s, DateType), GetMapValue(m, "k"), DateAdd(d, 1)).foreach { date =>
      assertRewrite(Year(date) === 2020, Year(date) === 2020)
      assertRewrite(Year(date) > 2020, date >= start2021)
      assertRewrite(Year(date) < 2020, date < start2020)
    }
  }

  test("literal on the left side") {
    assertRewrite(Literal(2020) < Year(d), d >= start2021)
    assertRewrite(Literal(2020) > Year(d), d < start2020)
    assertRewrite(Literal(2020) <= Year(d), d >= start2020)
    assertRewrite(Literal(2020) === Year(d), d >= start2020 && d < start2021)
  }

  test("not rewritten") {
    val nonDeterministic = DateAdd(d, Cast(Rand(0) * 10, IntegerType))
    Seq(
      Year(d) <=> 2020,
      Year(d) < 1000000,
      Year(nonDeterministic) === 2020).foreach { cond =>
      assertRewrite(cond, cond)
    }
  }
}
