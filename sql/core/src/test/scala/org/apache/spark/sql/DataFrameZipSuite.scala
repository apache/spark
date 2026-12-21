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

package org.apache.spark.sql

import org.apache.spark.sql.catalyst.expressions.{Rand, UniformIntegralDraw}
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.functions.{lit, rand, uniform}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.MetadataBuilder

class DataFrameZipSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  test("zip: select different columns from the same DataFrame") {
    val df = Seq((1, 2, 3), (4, 5, 6), (7, 8, 9)).toDF("a", "b", "c")
    val left = df.select("a")
    val right = df.select("b")

    checkAnswer(
      left.zip(right),
      Row(1, 2) :: Row(4, 5) :: Row(7, 8) :: Nil)
  }

  test("zip: select with expressions over the same DataFrame") {
    val df = Seq((1, 10), (2, 20), (3, 30)).toDF("a", "b")
    val left = df.select(($"a" + 1).as("a_plus_1"))
    val right = df.select(($"b" * 2).as("b_times_2"))

    checkAnswer(
      left.zip(right),
      Row(2, 20) :: Row(3, 40) :: Row(4, 60) :: Nil)
  }

  test("zip: one side selects all columns") {
    val df = Seq((1, 2), (3, 4)).toDF("a", "b")
    val right = df.select(($"a" + $"b").as("sum"))

    checkAnswer(
      df.zip(right),
      Row(1, 2, 3) :: Row(3, 4, 7) :: Nil)
  }

  test("zip: resolved plan is a Project") {
    val df = Seq((1, 2)).toDF("a", "b")
    val left = df.select("a")
    val right = df.select("b")
    val zipped = left.zip(right)

    assert(zipped.queryExecution.analyzed.isInstanceOf[Project])
  }

  test("zip: different base plans throws AnalysisException") {
    val df1 = Seq((1, 2)).toDF("a", "b")
    val df2 = Seq((3, 4, 5)).toDF("x", "y", "z")

    checkError(
      exception = intercept[AnalysisException] {
        df1.select("a").zip(df2.select("x")).queryExecution.assertAnalyzed()
      },
      condition = "ZIP_PLANS_NOT_MERGEABLE"
    )
  }

  test("zip: different base plans from spark.range throws AnalysisException") {
    val df1 = spark.range(10).toDF("id1")
    val df2 = spark.range(20).toDF("id2")

    checkError(
      exception = intercept[AnalysisException] {
        df1.zip(df2).queryExecution.assertAnalyzed()
      },
      condition = "ZIP_PLANS_NOT_MERGEABLE"
    )
  }

  test("zip: withColumn on both sides") {
    val df = Seq((1, 10), (2, 20), (3, 30)).toDF("a", "b")
    val left = df.withColumn("a_plus_1", $"a" + 1)
    val right = df.withColumn("b_times_2", $"b" * 2)
    val zipped = left.zip(right)

    assert(zipped.queryExecution.analyzed.isInstanceOf[Project])
    checkAnswer(
      zipped,
      Row(1, 10, 2, 1, 10, 20) ::
        Row(2, 20, 3, 2, 20, 40) ::
        Row(3, 30, 4, 3, 30, 60) :: Nil)
  }

  test("zip: chained withColumn (multiple Project layers on the same side)") {
    val df = Seq((1, 10), (2, 20)).toDF("a", "b")
    val left = df
      .withColumn("a_plus_1", $"a" + 1)
      .withColumn("a_plus_2", $"a" + 2)
    val right = df.withColumn("b_times_2", $"b" * 2)
    val zipped = left.zip(right)

    assert(zipped.queryExecution.analyzed.isInstanceOf[Project])
    checkAnswer(
      zipped,
      Row(1, 10, 2, 3, 1, 10, 20) ::
        Row(2, 20, 3, 4, 2, 20, 40) :: Nil)
  }

  test("zip: longer chain of selects on both sides") {
    val df = Seq((1, 2, 3), (4, 5, 6)).toDF("a", "b", "c")
    val left = df.select("a", "b", "c").select("a", "b").select("a")
    val right = df.select("c")
    val zipped = left.zip(right)

    assert(zipped.queryExecution.analyzed.isInstanceOf[Project])
    checkAnswer(zipped, Row(1, 3) :: Row(4, 6) :: Nil)
  }

  test("zip: parent and child with chain") {
    val df = Seq((1, 2), (3, 4)).toDF("a", "b")
    val child = df.select(($"a" + 1).as("a_plus_1")).select(($"a_plus_1" * 2).as("doubled"))
    val zipped = df.zip(child)

    assert(zipped.queryExecution.analyzed.isInstanceOf[Project])
    checkAnswer(zipped, Row(1, 2, 4) :: Row(3, 4, 8) :: Nil)
  }

  test("zip: withColumnRenamed on both sides") {
    val df = Seq((1, 2), (3, 4)).toDF("a", "b")
    val left = df.withColumnRenamed("a", "a1")
    val right = df.withColumnRenamed("b", "b1")

    checkAnswer(
      left.zip(right),
      Row(1, 2, 1, 2) :: Row(3, 4, 3, 4) :: Nil)
  }

  test("zip: nondeterministic alias used multiple times stays a single expression") {
    // df.withColumn("r", rand()).withColumn("x", r + r) -- if the rewrite naively inlined
    // r into r+r, rand() would be evaluated twice per row and x would no longer equal 2*r.
    // The depth-layered chain keeps each user alias in its own Alias entry, and
    // CollapseProject's canCollapseExpressions guard refuses to inline a non-deterministic
    // producer consumed more than once -- so the optimized plan must contain rand() exactly
    // once.
    val df = spark.range(10).toDF("id")
    val left = df.withColumn("r", rand()).withColumn("x", $"r" + $"r").select("x")
    val right = df.select("id")

    val optimized = left.zip(right).queryExecution.optimizedPlan
    val randCount = optimized.flatMap { p =>
      p.expressions.flatMap(_.collect { case _: Rand => 1 })
    }.sum
    assert(randCount == 1,
      s"rand() must appear exactly once after the rewrite, got $randCount; plan:\n$optimized")
  }

  test("zip: shared parent alias is not double-evaluated") {
    // Both sides derive from the same `parent` whose alias `r` is a nondeterministic random int.
    // Each side's chain walk collects `r`, so without de-duplication the layered chain would emit
    // `r` twice and evaluate the producer once per copy. Assert the optimized plan keeps a single
    // random draw.
    val df = spark.range(10).toDF("id")
    // `uniform(0, 1000000)` (no explicit seed) is a nondeterministic random int producer.
    val parent = df.withColumn("r", uniform(lit(0), lit(1000000)))
    val left = parent.select("r")
    val right = parent.withColumn("x", $"r" + $"r").select("x")
    val zipped = left.zip(right)

    // Structural guard against duplication: the producer (the random draw inside uniform's
    // replacement) must appear exactly once in the optimized plan.
    val optimized = zipped.queryExecution.optimizedPlan
    val randCount = optimized.flatMap { p =>
      p.expressions.flatMap(_.collect { case _: UniformIntegralDraw | _: Rand => 1 })
    }.sum
    assert(randCount == 1,
      s"the random producer must appear exactly once after the rewrite, got $randCount; " +
        s"plan:\n$optimized")

    // Result correctness: the emitted `x` must equal `r + r` for the exact `r` emitted in the
    // output, i.e. the merge wired `x` to the same producer instance that feeds the `r` column.
    // `r` is an int in [0, 1000000) so `r + r` is exact and cannot overflow Int. Reduce to a
    // single boolean via distinct.
    checkAnswer(zipped.select(($"x" === $"r" + $"r").as("ok")).distinct(), Row(true))
  }

  test("zip: shared-producer dedup preserves output column names") {
    // When both sides project the same deterministic expression under different names, the
    // dedup merges the producers but must keep each side's user-given output name intact.
    val df = Seq((1, 2), (3, 4)).toDF("a", "b")
    // Same column `a` aliased differently on each side.
    val zipped = df.select($"a".as("x")).zip(df.select($"a".as("y")))
    assert(zipped.columns === Array("x", "y"),
      s"expected schema [x, y] but got ${zipped.columns.mkString("[", ", ", "]")}")
    checkAnswer(zipped, Row(1, 1) :: Row(3, 3) :: Nil)

    // Same expression over shared base, different output names.
    val zipped2 = df.select(($"a" + 1).as("x")).zip(df.select(($"a" + 1).as("y")))
    assert(zipped2.columns === Array("x", "y"),
      s"expected schema [x, y] but got ${zipped2.columns.mkString("[", ", ", "]")}")
    checkAnswer(zipped2, Row(2, 2) :: Row(4, 4) :: Nil)
  }

  test("zip: shared-producer dedup preserves each side's output column metadata") {
    // Both sides project the same producer under different names AND different metadata. The
    // dedup shares the producer (value), but each output column must keep its own metadata --
    // the dropped column must not inherit the survivor's.
    val mx = new MetadataBuilder().putString("desc", "left").build()
    val my = new MetadataBuilder().putString("desc", "right").build()
    val df = Seq((1, 2), (3, 4)).toDF("a", "b")
    val zipped = df.select($"a".as("x", mx)).zip(df.select($"a".as("y", my)))
    assert(zipped.columns === Array("x", "y"))
    assert(zipped.schema("x").metadata === mx,
      s"column x lost its metadata: ${zipped.schema("x").metadata}")
    assert(zipped.schema("y").metadata === my,
      s"column y inherited the survivor's metadata: ${zipped.schema("y").metadata}")
    checkAnswer(zipped, Row(1, 1) :: Row(3, 3) :: Nil)
  }
}
