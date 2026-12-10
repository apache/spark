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

import scala.util.Random

import org.apache.spark.sql.catalyst.expressions.aggregate.KllSketchTestUtils
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.tags.SlowSQLTest

@SlowSQLTest
class KllMergeAggKRuleSuite extends QueryTest with SharedSparkSession
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  import KllSketchTestUtils.{heapify, sketch}

  private object KllMergeAggKRule {
    // smallestK is true for the k rule, which is the legacy conf off.
    val confKey = SQLConf.LEGACY_KLL_MERGE_AGG_FIRST_INPUT_K.key
    val types = Seq("bigint", "float", "double")
    // An input with c items compacts for every k that the tests use with c.
    val c = 10000

    // The k, n and estimation mode of a sketch.
    def state(t: String, bytes: Array[Byte]): (Int, Long, Boolean) = {
      val s = heapify(t, bytes)
      (s.getK, s.getN, s.isEstimationMode)
    }
    def kAndN(t: String, bytes: Array[Byte]): (Int, Long) = {
      val (k, n, _) = state(t, bytes)
      (k, n)
    }
    // The k rule for non-NULL (k, n) inputs: the smallest k of the non-empty inputs, or of all
    // inputs if every one is empty, and 200 without input.
    def ruleK(inputs: Seq[(Int, Int)]): Int = {
      val nonEmpty = inputs.filter(_._2 > 0)
      (if (nonEmpty.nonEmpty) nonEmpty else inputs).map(_._1).minOption.getOrElse(200)
    }
    // (k, n) inputs and the expected k, the same in every merge order.
    val anyOrder = Seq(
      // Only empty inputs: the smallest of their k, not the default k of a partition without input.
      Seq((1000, 0)) -> 1000,
      Seq((1000, 0), (1000, 0)) -> 1000,
      Seq((100, 0), (1000, 0), (400, 0)) -> 100,
      // Empty inputs do not take part.
      Seq((8, 0), (100, 10)) -> 100,
      Seq((400, c), (8, 0)) -> 400,
      Seq((1000, 0), (50, c), (1000, 0)) -> 50,
      // Exact and compacting inputs.
      Seq((1000, 10), (200, c), (400, 10)) -> 200,
      Seq((1000, c), (8, 3)) -> 8,
      Seq((400, c), (100, c), (1000, c)) -> 100)
    // Merges the rows of each case, in order, in a group of its own. With one partition and a
    // high fallback threshold, the object hash aggregate reads each group in order.
    def mergedInOrder(
        t: String,
        cases: Seq[Seq[Option[Array[Byte]]]],
        smallestK: Boolean): Seq[(Int, Long)] = {
      withSQLConf(confKey -> (!smallestK).toString,
          SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> "100000") {
        val rows = for ((inputs, id) <- cases.zipWithIndex; s <- inputs) yield (id, s)
        val df = spark.sparkContext.parallelize(rows, 1).toDF("id", "s").groupBy("id")
          .agg(expr(s"kll_merge_agg_$t(s)").as("m")).orderBy("id")
        val result = df.collect().map(r => kAndN(t, r.getAs[Array[Byte]](1))).toSeq
        // A SortAggregate would not keep the order of the rows in a group.
        assert(collect(df.queryExecution.executedPlan) { case a: ObjectHashAggregateExec => a }
          .nonEmpty)
        result
      }
    }
    // Merges `rows` in a global aggregate over `numPartitions` partitions.
    def mergedGlobal(
        t: String,
        rows: Seq[Option[Array[Byte]]],
        numPartitions: Int,
        smallestK: Boolean,
        kArg: String = ""): Array[Byte] =
      withSQLConf(confKey -> (!smallestK).toString) {
        spark.sparkContext.parallelize(rows, numPartitions).toDF("s")
          .agg(expr(s"kll_merge_agg_$t(s$kArg)")).head().getAs[Array[Byte]](0)
      }
    // Merges (group, sketch) rows in a GROUP BY, one partition per `numPartitions` slice.
    def mergedByGroup(
        t: String,
        rows: Seq[(Int, Option[Array[Byte]])],
        numPartitions: Int,
        smallestK: Boolean): Map[Int, (Int, Long)] =
      withSQLConf(confKey -> (!smallestK).toString) {
        spark.sparkContext.parallelize(rows, numPartitions).toDF("g", "s").groupBy("g")
          .agg(expr(s"kll_merge_agg_$t(s)")).collect()
          .map(r => r.getInt(0) -> kAndN(t, r.getAs[Array[Byte]](1))).toMap
      }
  }

  test("SPARK-61368: kll_merge_agg without k follows the k rule, " +
      "and the k of the first input with the legacy conf on") {
    import KllMergeAggKRule._

    // Ten exact inputs whose merge compacts.
    val tenExact = Seq(1300, 1000, 1900, 1100, 1600, 1200, 1800, 1400, 1700, 1500).map((_, 1000))
    // (k, n) of each input, merged in this order, and the expected k with the k rule.
    val examples: Seq[(Seq[(Int, Int)], Int)] = Seq(
      // The smallest k of the non-empty inputs, compacting or exact, in any position.
      Seq((400, 8000), (100, 2000)) -> 100,
      Seq((100, 2000), (400, 8000)) -> 100,
      Seq((400, 3), (100, 2000)) -> 100,
      Seq((200, 4000), (100, 101)) -> 100,
      Seq((65535, 70000), (8, 9)) -> 8,
      Seq((400, c), (100, c), (1000, c)) -> 100,
      Seq((1000, 10), (400, c), (16, 5), (200, c), (50, 50)) -> 16,
      Seq((65535, 10), (8, c)) -> 8,
      Seq((200, 10), (100, c), (50, c)) -> 50,
      Seq((400, c), (200, c), (100, c), (50, c)) -> 50,
      Seq((8, 3), (400, 8000)) -> 8,
      Seq((8, 3), (65535, 70000)) -> 8,
      Seq((50, 10), (400, c)) -> 50,
      Seq((50, c), (1000, c), (400, 10)) -> 50,
      Seq((200, c), (200, 50), (200, c)) -> 200,
      // An exact input with a smaller k lowers k, also after the first input.
      Seq((400, 8000), (8, 3)) -> 8,
      Seq((200, 4000), (100, 100)) -> 100,
      Seq((400, c), (8, 8)) -> 8,
      Seq((1000, 10), (8, 3), (50, 49), (100, 100)) -> 8,
      Seq((1000, c), (100, 50), (200, 199)) -> 100,
      // No input compacts, also when the result compacts.
      Seq((20, 3), (8, 3)) -> 8,
      Seq((1000, 10), (200, 10), (8, 3)) -> 8,
      Seq((8, 3), (200, 10), (1000, 10)) -> 8,
      Seq((65535, 10), (8, 3)) -> 8,
      Seq((100, 60), (200, 60)) -> 100,
      tenExact -> 1000,
      // Empty inputs do not take part.
      Seq((8, 0), (400, 8000)) -> 400,
      Seq((8, 0), (400, 3)) -> 400,
      Seq((400, 0), (8, 160)) -> 8,
      Seq((400, 8000), (8, 0)) -> 400,
      Seq((20, 3), (8, 0)) -> 20,
      Seq((8, 0), (100, 10), (400, c)) -> 100,
      Seq((50, 0), (8, 0), (1000, c), (16, 3)) -> 16,
      Seq((400, c), (8, 0), (200, c)) -> 200,
      Seq((8, 0), (1000, 10), (8, 3)) -> 8,
      // Only empty inputs: the smallest k.
      Seq((1000, 0)) -> 1000,
      Seq((1000, 0), (1000, 0), (1000, 0)) -> 1000,
      Seq((8, 0), (400, 0)) -> 8,
      Seq((1000, 0), (8, 0)) -> 8,
      Seq((400, 0), (1000, 0), (100, 0)) -> 100,
      Seq((65535, 0), (8, 0)) -> 8,
      // One input.
      Seq((1000, 10)) -> 1000,
      Seq((100, c)) -> 100)
    examples.foreach { case (inputs, k) => assert(ruleK(inputs) == k, s"inputs $inputs") }
    val rng = new Random(20261123)
    val random = Seq.fill(200) {
      val inputs = Seq.fill(1 + rng.nextInt(6)) {
        val k = Seq(8, 50, 100, 200, 400, 1000)(rng.nextInt(6))
        // 20% empty, 40% exact, 40% compacting.
        val n = rng.nextInt(5) match {
          case 0 => 0
          case kind if kind < 3 => 1 + rng.nextInt(k)
          case _ => k + 1 + rng.nextInt(2 * k)
        }
        (k, n)
      }
      inputs -> ruleK(inputs)
    }

    // No input compacts, but the result does. It has the smallest k.
    for (inputs <- Seq(Seq((100, 60), (200, 60)), tenExact)) {
      val rows = inputs.map { case (k, n) => Some(sketch("bigint", k, n)) }
      val merged = mergedGlobal("bigint", rows, 1, smallestK = true)
      assert(state("bigint", merged) == ((inputs.map(_._1).min, inputs.map(_._2.toLong).sum, true)))
    }

    val cases = examples ++ random
    val ns = cases.map(_._1.map(_._2.toLong).sum)
    for (t <- types) {
      val sketches = cases.map(_._1.map { case (k, n) =>
        val bytes = sketch(t, k, n)
        // The examples call an input compacting iff n > k.
        assert(state(t, bytes)._3 == (n > k), (t, k, n))
        Some(bytes)
      })
      assert(mergedInOrder(t, sketches, smallestK = true) == cases.map(_._2).zip(ns), t)
      assert(mergedInOrder(t, sketches, smallestK = false) ==
        cases.map(_._1.head._1).zip(ns), t)
    }
  }

  // One partition per sketch, plus one with only a NULL and two empty partitions. The merge order
  // is not fixed, so each case gives the same k in every order.
  test("SPARK-61368: kll_merge_agg k rule ignores partitions without input sketches") {
    import KllMergeAggKRule._
    for (t <- types; (inputs, k) <- anyOrder) {
      val sketches = inputs.map { case (k, n) => Some(sketch(t, k, n)) }
      val n = inputs.map(_._2.toLong).sum
      val layouts = Seq(None +: sketches, sketches :+ None, None +: sketches.reverse,
        sketches.reverse :+ None)
      for (rows <- layouts) {
        assert(kAndN(t, mergedGlobal(t, rows, rows.size + 2, smallestK = true)) ==
          ((k, n)), (t, inputs))
      }
    }
  }

  // DISTINCT and FILTER plan the aggregate in other ways. Each case gives the same k in every
  // merge order.
  test("SPARK-61368: kll_merge_agg k rule with DISTINCT and with FILTER") {
    import KllMergeAggKRule._
    for (t <- types; (inputs, k) <- anyOrder) {
      val sketches = inputs.map { case (k, n) => Some(sketch(t, k, n)) }
      val n = inputs.map(_._2.toLong).sum
      withSQLConf(confKey -> "false") {
        // Each input appears twice, and DISTINCT keeps one of them.
        val rows = None +: (sketches ++ sketches)
        val distinct = spark.sparkContext.parallelize(rows, rows.size + 2).toDF("s")
          .agg(expr(s"kll_merge_agg_$t(DISTINCT s)")).head().getAs[Array[Byte]](0)
        assert(kAndN(t, distinct) == ((k, n)), (t, inputs))
        // FILTER drops every row of three partitions, so their k = 8 inputs do not count, and
        // the partitions send no sketch.
        val keep = Seq.fill(3)((false, Some(sketch(t, 8, c)))) ++ sketches.map((true, _))
        val filtered = spark.sparkContext.parallelize(keep, keep.size).toDF("keep", "s")
          .agg(expr(s"kll_merge_agg_$t(s) FILTER (WHERE keep)")).head().getAs[Array[Byte]](0)
        assert(kAndN(t, filtered) == ((k, n)), (t, inputs))
      }
      // Legacy conf on: the k of the first input read. One partition and one shuffle partition
      // keep the read order.
      withSQLConf(confKey -> "true", SQLConf.SHUFFLE_PARTITIONS.key -> "1",
          SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> "100000") {
        val rows = None +: (sketches ++ sketches)
        val distinct = spark.sparkContext.parallelize(rows, 1).toDF("s")
          .agg(expr(s"kll_merge_agg_$t(DISTINCT s)")).head().getAs[Array[Byte]](0)
        assert(kAndN(t, distinct) == ((inputs.head._1, n)), (t, inputs))
        val keep = Seq.fill(3)((false, Some(sketch(t, 8, c)))) ++ sketches.map((true, _))
        val filtered = spark.sparkContext.parallelize(keep, 1).toDF("keep", "s")
          .agg(expr(s"kll_merge_agg_$t(s) FILTER (WHERE keep)")).head().getAs[Array[Byte]](0)
        assert(kAndN(t, filtered) == ((inputs.head._1, n)), (t, inputs))
      }
    }
  }

  test("SPARK-61368: kll_merge_agg k rule in GROUP BY with the sort-based fallback " +
      "and with SortAggregate") {
    import KllMergeAggKRule._
    // The inputs of a group and the expected k, the same in every input order.
    val kinds = Seq(
      Seq((50, 0), (1000, 10), (8, 0)) -> 1000,
      Seq((300, 0), (300, 0)) -> 300,
      Seq((50, 0), (100, c), (1000, 10)) -> 100,
      Seq((1000, c), (8, 3)) -> 8,
      Seq((300, 0), (50, 0)) -> 50,
      Seq((400, c), (100, c), (1000, c)) -> 100)
    val groups = 200
    for (t <- types) {
      val sketchOf = kinds.flatMap(_._1).distinct.map { case (k, n) => (k, n) -> sketch(t, k, n) }
        .toMap
      val inputs = for (g <- 0 until groups; in <- kinds(g % kinds.size)._1) yield (g, in)
      val expected = (0 until groups).map(g => g -> kinds(g % kinds.size)._2).toMap
      for (objectHash <- Seq(true, false); threshold <- Seq(1, 128); numPartitions <- Seq(1, 4)) {
        withSQLConf(confKey -> "false", SQLConf.USE_OBJECT_HASH_AGG.key -> objectHash.toString,
            SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> threshold.toString) {
          val shuffled = new Random(threshold).shuffle(inputs)
          val rows = shuffled.map { case (g, in) => (g, sketchOf(in)) }
          val df = spark.sparkContext.parallelize(rows, numPartitions).toDF("g", "s")
            .groupBy("g").agg(expr(s"kll_merge_agg_$t(s)").as("m"))
          val ks = df.collect().map(r => r.getInt(0) -> state(t, r.getAs[Array[Byte]](1))._1).toMap
          assert(ks == expected, (t, objectHash, threshold, numPartitions))
          val plan = stripAQEPlan(df.queryExecution.executedPlan)
          assert(if (objectHash) plan.isInstanceOf[ObjectHashAggregateExec]
            else plan.isInstanceOf[SortAggregateExec], plan)
        }
      }
      // Legacy conf on: the sort fallback does not keep the row order. Without the fallback, one
      // partition reads the rows in order, so each group keeps the k of its first input.
      withSQLConf(confKey -> "true", SQLConf.USE_OBJECT_HASH_AGG.key -> "true",
          SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> "100000") {
        val shuffled = new Random(1).shuffle(inputs)
        val firstK = shuffled.groupBy(_._1).map { case (g, rs) => g -> rs.head._2._1 }
        val rows = shuffled.map { case (g, in) => (g, sketchOf(in)) }
        val df = spark.sparkContext.parallelize(rows, 1).toDF("g", "s")
          .groupBy("g").agg(expr(s"kll_merge_agg_$t(s)").as("m"))
        val ks = df.collect().map(r => r.getInt(0) -> state(t, r.getAs[Array[Byte]](1))._1).toMap
        assert(ks == firstK, t)
        assert(stripAQEPlan(df.queryExecution.executedPlan).isInstanceOf[ObjectHashAggregateExec])
      }
    }
  }

  test("SPARK-61368: kll_merge_agg k rule in running and sliding window frames") {
    import KllMergeAggKRule._
    val inputs = Seq(None, Some((1000, 0)), Some((8, 0)), Some((1000, 10)), Some((8, 3)),
      Some((200, c)), Some((50, 0)), Some((100, c)), None)
    // The frame (-2, -1) holds no rows for the first row of each window partition.
    val frames = Seq((Window.unboundedPreceding, Window.currentRow), (-1L, Window.currentRow),
      (-2L, 1L), (-2L, -1L))
    for (t <- types; smallestK <- Seq(true, false); (start, end) <- frames) {
      // Window partition 1 has the inputs in reverse order.
      val orders = Seq(inputs, inputs.reverse)
      val rows = for ((ordered, p) <- orders.zipWithIndex; (in, i) <- ordered.zipWithIndex)
        yield (p, i, in.map { case (k, n) => sketch(t, k, n) })
      withSQLConf(confKey -> (!smallestK).toString) {
        val window = Window.partitionBy("p").orderBy("i").rowsBetween(start, end)
        val ks = rows.toDF("p", "i", "s")
          .select($"p", $"i", expr(s"kll_merge_agg_$t(s)").over(window).as("m"))
          .orderBy("p", "i").collect().map(r => state(t, r.getAs[Array[Byte]](2))._1).toSeq
        // A frame reads its rows in order, so the rule applies to the rows of the frame.
        val expected = for (ordered <- orders; i <- ordered.indices) yield {
          val from = if (start == Window.unboundedPreceding) 0 else math.max(0, i + start.toInt)
          val frame = ordered.slice(from, i + end.toInt + 1).flatten
          if (smallestK) ruleK(frame) else frame.headOption.map(_._1).getOrElse(200)
        }
        assert(ks == expected, (t, smallestK, start, end))
      }
    }
  }

  // The inner merge compacts. The nested and the flat merge give the same k: 100 with the k
  // rule, and the k of the first input (1000) with the legacy conf on.
  test("SPARK-61368: kll_merge_agg gives the same k for a nested and a flat merge") {
    import KllMergeAggKRule._
    for (t <- types; smallestK <- Seq(true, false)) {
      val first = Some(sketch(t, 1000, 10))
      val rest = Seq(Some(sketch(t, 100, 60)), Some(sketch(t, 200, 60)))
      val inner = mergedGlobal(t, rest, 1, smallestK)
      assert(state(t, inner) == ((100, 120L, true)), (t, smallestK))
      val k = if (smallestK) 100 else 1000
      assert(kAndN(t, mergedGlobal(t, Seq(first, Some(inner)), 1, smallestK)) == ((k, 130L)),
        (t, smallestK))
      assert(kAndN(t, mergedGlobal(t, first +: rest, 1, smallestK)) == ((k, 130L)),
        (t, smallestK))
    }
  }

  // Each group holds the inputs of a case in one order. The rows of a group reach the aggregate
  // from different partitions and in different orders.
  test("SPARK-61368: kll_merge_agg k does not depend on the order or the partitioning") {
    import KllMergeAggKRule._
    val cases = Seq(
      Seq((10, 7), (20, 4), (100, 200)) -> 10,
      Seq((10, 0), (20, 5), (30, 0), (40, 5)) -> 20,
      Seq((10, 0), (30, 0), (25, 0)) -> 10)
    val orders = for ((inputs, k) <- cases; order <- inputs.permutations) yield (order, k)
    for (t <- types; numPartitions <- Seq(1, 3, 7)) {
      val rows = for (((order, _), g) <- orders.zipWithIndex; (k, n) <- order)
        yield (g, sketch(t, k, n))
      withSQLConf(confKey -> "false") {
        val ks = spark.sparkContext.parallelize(rows, numPartitions).toDF("g", "s")
          .groupBy("g").agg(expr(s"kll_merge_agg_$t(s)")).collect()
          .map(r => r.getInt(0) -> kAndN(t, r.getAs[Array[Byte]](1))).toMap
        assert(ks == orders.zipWithIndex.map { case ((order, k), g) =>
          g -> ((k, order.map(_._2.toLong).sum))
        }.toMap, (t, numPartitions))
      }
    }
  }

  test("SPARK-61368: kll_merge_agg skips NULL inputs and gives the default k without input") {
    import KllMergeAggKRule._
    // Inputs in merge order, with None for a NULL. The expected k is kSmallest for the k rule,
    // and kFirst for the legacy conf on.
    val cases = Seq(
      Seq(None) -> ((200, 200)),
      Seq(None, None) -> ((200, 200)),
      Seq(None, Some((1000, 0))) -> ((1000, 1000)),
      Seq(None, Some((1000, 10)), None, Some((100, c))) -> ((100, 1000)),
      Seq(Some((1000, 0)), None, Some((400, 10))) -> ((400, 1000)))
    for (t <- types; smallestK <- Seq(true, false)) {
      val sketches = cases.map(_._1.map(_.map { case (k, n) => sketch(t, k, n) }))
      val expected = cases.map { case (inputs, (kSmallest, kFirst)) =>
        (if (smallestK) kSmallest else kFirst, inputs.flatten.map(_._2.toLong).sum)
      }
      assert(mergedInOrder(t, sketches, smallestK) == expected, (t, smallestK))
      assert(kAndN(t, mergedGlobal(t, Seq.empty, 2, smallestK)) == ((200, 0L)), (t, smallestK))
    }
  }

  test("SPARK-61368: kll_merge_agg takes the smallest k of the empty sketches that SQL " +
      "builds, and gives the default k for only NULLs") {
    import KllMergeAggKRule._
    for (t <- types; smallestK <- Seq(true, false)) {
      def sketchOf(query: String): Array[Byte] = sql(query).head().getAs[Array[Byte]](0)
      // Empty sketches as users get them: over no rows, over only NULLs, and from a merge of
      // only NULL sketches.
      val noRows = sketchOf(s"SELECT kll_sketch_agg_$t(CAST(id AS $t), 1000) FROM range(0)")
      val onlyNulls = sketchOf(s"SELECT kll_sketch_agg_$t(CAST(NULL AS $t), 8) FROM range(5)")
      val mergedNulls = sketchOf(s"SELECT kll_merge_agg_$t(CAST(NULL AS BINARY)) FROM range(5)")
      assert(Seq(noRows, onlyNulls, mergedNulls).map(state(t, _)) ==
        Seq((1000, 0L, false), (8, 0L, false), (200, 0L, false)), t)
      // Inputs in merge order and the expected k with the k rule and with the legacy conf on.
      val cases = Seq(
        Seq(noRows, onlyNulls) -> ((8, 1000)),
        Seq(onlyNulls, noRows) -> ((8, 8)),
        Seq(mergedNulls, noRows) -> ((200, 200)),
        Seq(noRows, mergedNulls, onlyNulls) -> ((8, 1000)))
      assert(mergedInOrder(t, cases.map(_._1.map(Some(_))), smallestK) ==
        cases.map { case (_, (kSmallest, kFirst)) =>
          (if (smallestK) kSmallest else kFirst, 0L)
        }, (t, smallestK))
    }
  }

  test("SPARK-61368: kll_merge_agg with k keeps that k, with and without the k rule") {
    import KllMergeAggKRule._
    val cases = Seq(
      Seq(Some((100, c)), Some((100, c))),
      Seq(Some((1000, 10)), Some((100, c))),
      Seq(Some((1000, 0)), Some((1000, 0))),
      Seq(Some((8, 3)), None),
      Seq(None))
    for (t <- types; smallestK <- Seq(true, false); numPartitions <- Seq(1, 2, 4);
        inputs <- cases) {
      val rows = inputs.map(_.map { case (k, n) => sketch(t, k, n) })
      val n = inputs.flatten.map(_._2.toLong).sum
      assert(kAndN(t, mergedGlobal(t, rows, numPartitions, smallestK, kArg = ", 400")) ==
        ((400, n)), (t, smallestK, numPartitions, inputs))
    }
  }

  test("SPARK-61368: kll_merge_agg keeps the conf value from when it was resolved") {
    import KllMergeAggKRule._
    val rows = Seq(sketch("bigint", 1000, 10), sketch("bigint", 200, c))
    def merged(): DataFrame =
      spark.sparkContext.parallelize(rows, 1).toDF("s").agg(expr("kll_merge_agg_bigint(s)"))
    val builtSmallest = withSQLConf(confKey -> "false") { merged() }
    val builtFirst = withSQLConf(confKey -> "true") { merged() }
    withSQLConf(confKey -> "true") {
      assert(kAndN("bigint", builtSmallest.head().getAs[Array[Byte]](0)) == ((200, 10L + c)))
    }
    withSQLConf(confKey -> "false") {
      assert(kAndN("bigint", builtFirst.head().getAs[Array[Byte]](0)) == ((1000, 10L + c)))
    }
  }

  // 50000 is the median of the union [0, 100000), so its rank is about 0.5.
  test("SPARK-61368: kll_merge_agg keeps the data of every input when a later input sets k") {
    import KllMergeAggKRule._
    for (t <- types; numPartitions <- Seq(1, 2)) {
      val rows = Seq(Some(sketch(t, 400, 50000)), Some(sketch(t, 100, 50000, 50000)))
      val merged = mergedGlobal(t, rows, numPartitions, smallestK = true)
      assert(kAndN(t, merged) == ((100, 100000L)), (t, numPartitions))
      val rank = Seq(merged).toDF("m")
        .selectExpr(s"kll_sketch_get_rank_$t(m, CAST(50000 AS $t))").head().getDouble(0)
      assert(math.abs(rank - 0.5) < 0.1, (t, numPartitions))
    }
  }

  // Each row is its own partition, so a NULL row is a partition with only NULLs.
  test("SPARK-61368: kll_merge_agg keeps the data k beside NULL-only partitions") {
    import KllMergeAggKRule._
    for (t <- types; nulls <- 1 to 3; pos <- 0 to nulls) {
      val rows = Seq.fill(nulls)(Option.empty[Array[Byte]])
        .patch(pos, Seq(Some(sketch(t, 1000, 10))), 0)
      assert(mergedByGroup(t, rows.map(1 -> _), rows.size, smallestK = true) ==
        Map(1 -> ((1000, 10L))), (t, nulls, pos))
      for (numPartitions <- Seq(rows.size, rows.size + 2)) {
        val merged = mergedGlobal(t, rows, numPartitions, smallestK = true)
        assert(kAndN(t, merged) == ((1000, 10L)), (t, nulls, pos, numPartitions))
      }
    }
    // With the legacy conf on, the first input sets k: a NULL partition read first gives k 200.
    for (t <- types) {
      val data = Some(sketch(t, 1000, 10))
      assert(kAndN(t, mergedGlobal(t, Seq(None, data), 2, smallestK = false)) ==
        ((200, 10L)), t)
      assert(kAndN(t, mergedGlobal(t, Seq(data, None), 2, smallestK = false)) ==
        ((1000, 10L)), t)
    }
  }

  test("SPARK-61368: kll_merge_agg takes the empty k 400 beside NULL-only partitions") {
    import KllMergeAggKRule._
    for (t <- types; nulls <- 1 to 2; pos <- 0 to nulls) {
      val rows = Seq.fill(nulls)(Option.empty[Array[Byte]])
        .patch(pos, Seq(Some(sketch(t, 400, 0))), 0)
      assert(mergedByGroup(t, rows.map(1 -> _), rows.size, smallestK = true) ==
        Map(1 -> ((400, 0L))), (t, nulls, pos))
      assert(kAndN(t, mergedGlobal(t, rows, rows.size, smallestK = true)) ==
        ((400, 0L)), (t, nulls, pos))
    }
  }

  test("SPARK-61368: kll_merge_agg with only NULL partitions gives the default k 200") {
    import KllMergeAggKRule._
    for (t <- types) {
      val rows = Seq.fill(3)(Option.empty[Array[Byte]])
      assert(mergedByGroup(t, rows.map(1 -> _), 3, smallestK = true) ==
        Map(1 -> ((200, 0L))), t)
      assert(kAndN(t, mergedGlobal(t, rows, 5, smallestK = true)) == ((200, 0L)), t)
    }
  }

  test("SPARK-61368: kll_merge_agg k in a multi-stage DISTINCT plan with NULL partitions") {
    import KllMergeAggKRule._
    // Group 1: k 1000 data and NULLs. Group 2: an empty k 400 sketch and NULLs. Group 3: NULLs.
    // Group 4: a k 1000 and a k 8 sketch, so the first input and the smallest k differ.
    val expected = Map(1 -> ((1000, 10L)), 2 -> ((400, 0L)), 3 -> ((200, 0L)), 4 -> ((8, 13L)))
    def rowsOf(t: String): Seq[(Int, Option[Array[Byte]])] = Seq(
      1 -> Some(sketch(t, 1000, 10)), 1 -> None, 1 -> None,
      2 -> Some(sketch(t, 400, 0)), 2 -> None,
      3 -> None, 3 -> None,
      4 -> Some(sketch(t, 1000, 10)), 4 -> Some(sketch(t, 8, 3)))
    for (t <- types; seed <- 0 until 3) {
      val rows = rowsOf(t)
      withSQLConf(confKey -> "false") {
        // DISTINCT makes the plan multi-stage, so both merges go through partial merges.
        val df = spark.sparkContext.parallelize(new Random(seed).shuffle(rows), rows.size + seed)
          .toDF("g", "s").groupBy("g")
          .agg(expr(s"kll_merge_agg_$t(s)").as("m"),
            expr(s"kll_merge_agg_$t(DISTINCT s)").as("d"))
        val ks = df.collect().map { r =>
          r.getInt(0) -> (kAndN(t, r.getAs[Array[Byte]](1)), kAndN(t, r.getAs[Array[Byte]](2)))
        }.toMap
        assert(ks == expected.map { case (g, k) => g -> (k, k) }, (t, seed))
        val plan = stripAQEPlan(df.queryExecution.executedPlan)
        assert(collect(plan) { case a: BaseAggregateExec => a }.size >= 3, plan)
      }
    }
    // Legacy conf on: each group keeps the k of its first non-NULL row. One partition and one
    // shuffle partition keep the row order.
    val expectedFirst = expected.updated(4, (1000, 13L))
    for (t <- types) {
      withSQLConf(confKey -> "true", SQLConf.SHUFFLE_PARTITIONS.key -> "1",
          SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key -> "100000") {
        val df = spark.sparkContext.parallelize(rowsOf(t), 1).toDF("g", "s").groupBy("g")
          .agg(expr(s"kll_merge_agg_$t(s)").as("m"),
            expr(s"kll_merge_agg_$t(DISTINCT s)").as("d"))
        val ks = df.collect().map { r =>
          r.getInt(0) -> (kAndN(t, r.getAs[Array[Byte]](1)), kAndN(t, r.getAs[Array[Byte]](2)))
        }.toMap
        assert(ks == expectedFirst.map { case (g, k) => g -> (k, k) }, t)
      }
    }
  }

  test("SPARK-61368: kll_merge_agg k rule through Dataset.observe over several partitions") {
    import KllMergeAggKRule._
    for (t <- types) {
      // An empty k 8 partition does not count, so the k 400 sketch sets k.
      val mixed = Seq(Some(sketch(t, 1000, 10)), None, Some(sketch(t, 8, 0)), None,
        Some(sketch(t, 400, 3)))
      // Only NULL partitions and an empty k 400 sketch: the empty k 400 sets k.
      val empties = Seq(None, Some(sketch(t, 400, 0)), None)
      withSQLConf(confKey -> "false") {
        for ((name, rows, expected) <- Seq(("mixed", mixed, (400, 13L)),
            ("empties", empties, (400, 0L)))) {
          val observation = Observation(name)
          spark.sparkContext.parallelize(rows, rows.size).toDF("s")
            .observe(observation, expr(s"kll_merge_agg_$t(s)").as("m"))
            .collect()
          val merged = observation.get.apply("m").asInstanceOf[Array[Byte]]
          assert(kAndN(t, merged) == expected, (t, name))
        }
      }
    }
  }
}
