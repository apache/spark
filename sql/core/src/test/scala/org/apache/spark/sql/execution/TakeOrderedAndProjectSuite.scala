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

import scala.util.Random

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{Alias, GenericInternalRow, Literal, Rand, UnsafeProjection}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._


class TakeOrderedAndProjectSuite extends SharedSparkSession {

  private var rand: Random = _
  private var seed: Long = 0

  protected override def beforeAll(): Unit = {
    super.beforeAll()
    seed = System.currentTimeMillis()
    rand = new Random(seed)
  }

  private def generateRandomInputData(numRows: Int, numParts: Int): DataFrame = {
    val schema = new StructType()
      .add("a", IntegerType, nullable = false)
      .add("b", IntegerType, nullable = false)
    val rdd = if (numParts > 0) {
      val inputData = Seq.fill(numRows)(Row(rand.nextInt(), rand.nextInt()))
      sparkContext.parallelize(Random.shuffle(inputData), numParts)
    } else {
      sparkContext.emptyRDD[Row]
    }
    assert(rdd.getNumPartitions == numParts)
    spark.createDataFrame(rdd, schema)
  }

  /**
   * Adds a no-op filter to the child plan in order to prevent executeCollect() from being
   * called directly on the child plan.
   */
  private def noOpFilter(plan: SparkPlan): SparkPlan = FilterExec(Literal(true), plan)

  val limit = 250
  val sortOrder = $"a".desc :: $"b".desc :: Nil

  test("TakeOrderedAndProject.doExecute without project") {
    withClue(s"seed = $seed") {
      Seq((0, 0), (10000, 1), (10000, 10)).foreach { case (n, m) =>
        checkThatPlansAgree(
          generateRandomInputData(n, m),
          input =>
            noOpFilter(TakeOrderedAndProjectExec(limit, sortOrder, input.output, input)),
          input =>
            GlobalLimitExec(limit,
              LocalLimitExec(limit,
                SortExec(sortOrder, true, input))),
          sortAnswers = false)
      }
    }
  }

  test("TakeOrderedAndProject.doExecute with project") {
    withClue(s"seed = $seed") {
      Seq((0, 0), (10000, 1), (10000, 10)).foreach { case (n, m) =>
        checkThatPlansAgree(
          generateRandomInputData(n, m),
          input =>
            noOpFilter(
              TakeOrderedAndProjectExec(limit, sortOrder, Seq(input.output.last), input)),
          input =>
            GlobalLimitExec(limit,
              LocalLimitExec(limit,
                ProjectExec(Seq(input.output.last),
                  SortExec(sortOrder, true, input)))),
          sortAnswers = false)
      }
    }
  }

  test("TakeOrderedAndProject.doExecute with local sort") {
    withClue(s"seed = $seed") {
      val expected = (input: SparkPlan) => {
        GlobalLimitExec(limit,
          LocalLimitExec(limit,
            ProjectExec(Seq(input.output.last),
              SortExec(sortOrder, true, input))))
      }

      // test doExecute
      Seq((10000, 10), (200, 10)).foreach { case (n, m) =>
        checkThatPlansAgree(
          generateRandomInputData(n, m),
          input =>
            noOpFilter(
              TakeOrderedAndProjectExec(limit, sortOrder, Seq(input.output.last),
                SortExec(sortOrder, false, input))),
          input => expected(input),
          sortAnswers = false)
      }

      // test executeCollect
      Seq((10000, 10), (200, 10)).foreach { case (n, m) =>
        checkThatPlansAgree(
          generateRandomInputData(n, m),
          input =>
            TakeOrderedAndProjectExec(limit, sortOrder, Seq(input.output.last),
              SortExec(sortOrder, false, input)),
          input => expected(input),
          sortAnswers = false)
      }
    }
  }

  test("SPARK-47104: Non-deterministic expressions in projection") {
    val expected = (input: SparkPlan) => {
      GlobalLimitExec(limit,
        LocalLimitExec(limit,
          SortExec(sortOrder, true, input)))
    }
    val schema = StructType.fromDDL("a int, b int, c double")
    val rdd = sparkContext.parallelize(
      Seq(Row(1, 2, 0.0953472826424725d),
        Row(2, 3, 0.5234194256885571d),
        Row(3, 4, 0.7604953758285915d)), 1)
    val df = spark.createDataFrame(rdd, schema)
    val projection = df.queryExecution.sparkPlan.output.take(2) :+
      Alias(Rand(Literal(0, IntegerType)), "_uuid")()

    // test executeCollect
    checkThatPlansAgree(
      df,
      input =>
        TakeOrderedAndProjectExec(limit, sortOrder, projection,
          SortExec(sortOrder, false, input)),
      input => expected(input),
      sortAnswers = false)

    // test doExecute
    checkThatPlansAgree(
      df,
      input =>
        noOpFilter(TakeOrderedAndProjectExec(limit, sortOrder, projection,
          SortExec(sortOrder, false, input))),
      input => expected(input),
      sortAnswers = false)
  }

  test("SPARK-59581: takeOrderedByCopyOnRetain copies only retained rows") {
    val ord: Ordering[InternalRow] = (x: InternalRow, y: InternalRow) =>
      java.lang.Integer.compare(x.getInt(0), y.getInt(0))

    // Yields a single reused UnsafeRow across all elements (same contract as whole-stage codegen).
    def reusedUnsafeIter(data: Seq[(Int, Int)]): Iterator[InternalRow] = {
      val proj = UnsafeProjection.create(Array[DataType](IntegerType, IntegerType))
      val reusableInput = new GenericInternalRow(2)
      data.iterator.map { case (k, v) =>
        reusableInput.setInt(0, k)
        reusableInput.setInt(1, v)
        proj(reusableInput)
      }
    }

    // Yields a single reused GenericInternalRow while counting copy() calls.
    def countingIter(data: Seq[(Int, Int)]): (Iterator[InternalRow], () => Int) = {
      var copies = 0
      val reusable = new GenericInternalRow(Array[Any](0, 0)) {
        override def copy(): GenericInternalRow = {
          copies += 1
          super.copy()
        }
      }
      val iter = data.iterator.map { case (k, v) =>
        reusable.setInt(0, k)
        reusable.setInt(1, v)
        reusable
      }
      (iter, () => copies)
    }

    def checkShape(name: String, data: Seq[(Int, Int)], num: Int): Int = {
      val expectedKeys = data.map(_._1).sorted.take(math.max(0, num))

      // Verify detached UnsafeRow copies retain their original (key, payload) pairs.
      val unsafeOut =
        TakeOrderedAndProjectExec.takeOrderedByCopyOnRetain(reusedUnsafeIter(data), num, ord).toSeq
      assert(unsafeOut.map(_.getInt(0)) === expectedKeys, s"$name (UnsafeRow keys, num=$num)")
      assert(unsafeOut.forall(r => r.getInt(1) == r.getInt(0) * 3 + 1),
        s"$name (UnsafeRow payload detached, num=$num)")

      // Verify the same with the copy-counting reused row.
      val (iter, getCopies) = countingIter(data)
      val out = TakeOrderedAndProjectExec.takeOrderedByCopyOnRetain(iter, num, ord).toSeq
      assert(out.map(_.getInt(0)) === expectedKeys, s"$name (counting keys, num=$num)")
      assert(out.forall(r => r.getInt(1) == r.getInt(0) * 3 + 1),
        s"$name (counting payload detached, num=$num)")
      getCopies()
    }

    def mkData(keys: Seq[Int]): Seq[(Int, Int)] = keys.map(k => (k, k * 3 + 1))

    // Empty and non-positive limits.
    assert(checkShape("empty", Seq.empty, 10) === 0)
    assert(checkShape("num=0", mkData(0 until 100), 0) === 0)
    assert(checkShape("num=-5", mkData(0 until 100), -5) === 0)

    // num == 1 fast path.
    assert(checkShape("asc num=1", mkData(0 until 1000), 1) === 1)
    checkShape("desc num=1", mkData((0 until 1000).reverse), 1)
    assert(checkShape("equal num=1", mkData(Seq.fill(1000)(7)), 1) === 1)

    // N <= num (no trimming needed, including num > initial buffer size 1024).
    assert(checkShape("N < num", mkData((0 until 50).reverse), 100) === 50)
    assert(checkShape("N == num", mkData((0 until 50).reverse), 50) === 50)
    assert(checkShape("N > 1024, N < num", mkData((0 until 1500).reverse), 2000) === 1500)

    // Ascending and all-equal: only the first `num` rows are copied.
    assert(checkShape("asc num=25", mkData(0 until 10000), 25) === 25)
    assert(checkShape("equal num=25", mkData(Seq.fill(10000)(42)), 25) === 25)

    // Heavy duplicates with ties at the boundary.
    val dupCopies = checkShape("duplicates num=100", mkData((0 until 10000).map(_ % 5)), 100)
    assert(dupCopies < 500)

    // Reverse-sorted (triggers repeated quickselect trims, including num > 1024).
    checkShape("desc num=25", mkData((0 until 5000).reverse), 25)
    checkShape("desc num=1500", mkData((0 until 5000).reverse), 1500)

    // Random input: copies should be O(num * log(N / num)), far below N.
    val rng = new Random(42)
    val randomData = mkData(Seq.fill(10000)(rng.nextInt()))
    val randomCopies = checkShape("random num=25", randomData, 25)
    assert(randomCopies < 500, s"expected far fewer copies than 10000, got $randomCopies")
    checkShape("random num=1500", randomData, 1500)
  }
}
