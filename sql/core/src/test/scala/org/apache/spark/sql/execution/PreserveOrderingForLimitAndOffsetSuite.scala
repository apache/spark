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

import org.apache.spark.SparkException
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.{DataFrame, Dataset, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils._
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, MapIndexPartitioning, RangePartitioning, SinglePartition}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.{ORDERED_LIMIT, ShuffleExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.functions.{array, explode, explode_outer, posexplode, rand, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, StructType}

class PreserveOrderingForLimitAndOffsetSuite extends SharedSparkSession
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  private def assertHasTopKSort(plan: SparkPlan): Unit = {
    assert(find(plan) {
      case _: TakeOrderedAndProjectExec => true
      case _ => false
    }.isDefined)
  }

  private def assertHasCollectLimitExec(plan: SparkPlan): Unit = {
    assert(find(plan) {
      case _: CollectLimitExec => true
      case _ => false
    }.isDefined)
  }

  private def assertHasGlobalLimitExec(plan: SparkPlan): Unit = {
    assert(find(plan) {
      case _: GlobalLimitExec => true
      case _ => false
    }.isDefined, s"No GlobalLimitExec in:\n$plan")
  }

  private def hasLocalSort(plan: SparkPlan): Boolean = find(plan) {
    case s: SortExec => !s.global
    case _ => false
  }.isDefined

  /** The map-index shuffles of `plan`, staged or not. `collect` sees a staged one twice. */
  private def orderedShuffles(plan: SparkPlan): Seq[ShuffleExchangeLike] = collect(plan) {
    case s: ShuffleQueryStageExec => s.shuffle
    case s: ShuffleExchangeLike => s
  }.filter(_.outputPartitioning == MapIndexPartitioning).distinct

  /** Checks that the executed LIMIT/OFFSET of `df` reads a map-index shuffle and has no sort. */
  private def checkOrderPreserved(df: Dataset[_]): SparkPlan = {
    val executed = df.queryExecution.executedPlan
    val plan = executed match {
      // When a stage turns out empty, AQE replaces the limit and everything under it with an
      // empty relation, and only the initial plan shows what the limit was planned over.
      case a: AdaptiveSparkPlanExec if find(a) {
          case _: GlobalLimitExec => true
          case _ => false
        }.isEmpty && collect(a) { case e: EmptyRelationExec => e }.nonEmpty =>
        a.initialPlan
      case p => p
    }
    assertHasGlobalLimitExec(plan)
    val ordered = orderedShuffles(plan)
    assert(ordered.nonEmpty, s"No map-index shuffle in:\n$plan")
    ordered.foreach { s =>
      assert(s.shuffleOrigin == ORDERED_LIMIT, s"Origin ${s.shuffleOrigin} in:\n$plan")
      assert(s.outputPartitioning.numPartitions == 1)
    }
    assert(!hasLocalSort(plan), s"A local sort was inserted in:\n$plan")
    plan
  }

  test("root LIMIT preserves data ordering with top-K sort") {
    val df = spark.range(10).orderBy($"id" % 8).limit(2)
    df.collect()
    val physicalPlan = df.queryExecution.executedPlan
    assertHasTopKSort(physicalPlan)
    // Nothing to preserve for LIMIT with top-K sort optimization.
    assert(orderedShuffles(physicalPlan).isEmpty)
    assert(!hasLocalSort(physicalPlan))
  }

  test("middle LIMIT preserves data ordering with top-K sort") {
    val df = spark.range(10).orderBy($"id" % 8).limit(2).distinct()
    df.collect()
    val physicalPlan = df.queryExecution.executedPlan
    assertHasTopKSort(physicalPlan)
    // Nothing to preserve for LIMIT with top-K sort optimization.
    assert(orderedShuffles(physicalPlan).isEmpty)
    assert(!hasLocalSort(physicalPlan))
  }

  test("root LIMIT preserves data ordering with CollectLimitExec") {
    withSQLConf(SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1") {
      val df = spark.range(10).orderBy($"id" % 8).limit(2)
      df.collect()
      val physicalPlan = df.queryExecution.executedPlan
      assertHasCollectLimitExec(physicalPlan)
      // Nothing to preserve for root LIMIT
      assert(orderedShuffles(physicalPlan).isEmpty)
      assert(!hasLocalSort(physicalPlan))
    }
  }

  test("middle LIMIT preserves data ordering with the map-index shuffle") {
    withSQLConf(
      SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1",
      // To trigger the bug, we have to disable the coalescing optimization. Otherwise we use only
      // one partition to read the range-partition shuffle and there is only one shuffle block for
      // the final single-partition shuffle, random fetch order is no longer an issue.
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
      val df = 1.to(10).map(v => v -> v).toDF("c1", "c2").orderBy($"c1" % 8)
      verifyOrderPreserved(df.limit(2))
      verifyOrderPreserved(df.filter($"c2" > rand()).limit(2))
      verifyOrderPreserved(df.select($"c2").limit(2))
      verifyOrderPreserved(df.filter($"c2" > rand()).select($"c2").limit(2))

      assume(shouldTestPythonUDFs)
      val pythonTestUDF = TestPythonUDF(name = "pyUDF", Some(IntegerType))
      verifyOrderPreserved(df.filter(pythonTestUDF($"c2") > rand()).limit(2))
      verifyOrderPreserved(df.select(pythonTestUDF($"c2")).limit(2))
    }
  }

  test("root OFFSET preserves data ordering with CollectLimitExec") {
    val df = spark.range(10).orderBy($"id" % 8).offset(2)
    df.collect()
    val physicalPlan = df.queryExecution.executedPlan
    assertHasCollectLimitExec(physicalPlan)
    // Nothing to preserve for root OFFSET
    assert(orderedShuffles(physicalPlan).isEmpty)
    assert(!hasLocalSort(physicalPlan))
  }

  test("middle OFFSET preserves data ordering with the map-index shuffle") {
    val df = 1.to(10).map(v => v -> v).toDF("c1", "c2").orderBy($"c1" % 8)
    verifyOrderPreserved(df.offset(2))
    verifyOrderPreserved(df.filter($"c2" > rand()).offset(2))
    verifyOrderPreserved(df.select($"c2").offset(2))
    verifyOrderPreserved(df.filter($"c2" > rand()).select($"c2").offset(2))

    assume(shouldTestPythonUDFs)
    val pythonTestUDF = TestPythonUDF(name = "pyUDF", Some(IntegerType))
    verifyOrderPreserved(df.filter(pythonTestUDF($"c2") > rand()).offset(2))
    verifyOrderPreserved(df.select(pythonTestUDF($"c2")).offset(2))
  }

  private val ignoreGenerate = SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_GENERATE

  // Generators between a global sort and a non-root LIMIT/OFFSET, with the expected rows.
  private def generateLimitQueries(): Seq[(DataFrame, Seq[Row])] = {
    val df = 1.to(10).map(v => (v, Seq(v, -v))).toDF("c1", "c2").orderBy($"c1".desc)
    val nullKeys = Seq[(Option[Int], Seq[Int])]((Some(3), Seq()), (Some(2), null),
      (None, Seq(9)), (Some(1), Seq(1, -1))).toDF("k", "a").orderBy($"k".desc_nulls_last)
    Seq(
      df.select(explode($"c2")).limit(2) -> Seq(Row(10), Row(-10)),
      df.select($"c1", posexplode($"c2")).limit(2) -> Seq(Row(10, 0, 10), Row(10, 1, -10)),
      df.select(explode($"c2").as("e")).select($"e" + 1).limit(2) -> Seq(Row(11), Row(-9)),
      df.select(explode($"c2")).offset(18) -> Seq(Row(1), Row(-1)),
      df.selectExpr("explode(filter(c2, x -> x > 100))").limit(2) -> Seq(),
      df.select(explode($"c2").as("e")).select(explode(array($"e", $"e" + 100))).limit(2) ->
        Seq(Row(10), Row(110)),
      nullKeys.select(explode_outer($"a")).limit(3) -> Seq(Row(null), Row(null), Row(1)))
  }

  private def withGenerateLimitConfs(extra: (String, String)*)(f: => Unit): Unit = withSQLConf(
    Seq(SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
      SQLConf.ORDERING_AWARE_LIMIT_OFFSET.key -> "true") ++ extra: _*)(f)

  test("SPARK-61573: middle LIMIT/OFFSET preserves data ordering through Generate") {
    withGenerateLimitConfs() {
      generateLimitQueries().foreach { case (df, expected) =>
        verifyOrderPreserved(df)
        // UNION ALL keeps duplicates and makes the LIMIT/OFFSET non-root, which forces a shuffle.
        checkAnswer(df.union(df), expected ++ expected)
      }
    }
  }

  test("SPARK-61573: middle LIMIT/OFFSET preserves data ordering through Generate " +
      "(gate off reproduces the bug)") {
    withGenerateLimitConfs(ignoreGenerate.key -> "true") {
      generateLimitQueries().foreach { case (df, _) =>
        val shuffled = df.distinct()
        shuffled.collect()
        val plan = shuffled.queryExecution.executedPlan
        assert(orderedShuffles(plan).isEmpty)
        assert(!hasLocalSort(plan))
      }
    }
  }

  test("SPARK-61573: middle LIMIT/OFFSET preserves data ordering through a Python UDTF") {
    assume(shouldTestPythonUDFs)
    val udtfScript =
      """
        |class PlusMinusUDTF:
        |    def eval(self, v: int):
        |        yield v,
        |        yield -v,
        |""".stripMargin
    val evalTypes = Seq(PythonEvalType.SQL_TABLE_UDF) ++
      (if (shouldTestPandasUDFs) Seq(PythonEvalType.SQL_ARROW_TABLE_UDF) else Nil)
    withTempView("t") {
      1.to(10).map(v => (v, v * 2)).toDF("c1", "c2").createOrReplaceTempView("t")
      evalTypes.foreach { evalType =>
        val name = s"plusMinusUDTF$evalType"
        spark.udtf.registerPython(name, createUserDefinedPythonTableFunction(
          "PlusMinusUDTF", udtfScript, Some(StructType.fromDDL("e int")), evalType = evalType))
        // The selected columns omit the sort key c1, which the map-index shuffle does not need.
        val sorted = "(SELECT * FROM t ORDER BY c1 DESC) s"
        val df = sql(s"SELECT u.e FROM $sorted, LATERAL $name(s.c1) u")
        val withInput = sql(s"SELECT s.c2, u.e FROM $sorted, LATERAL $name(s.c1) u")
        Seq(
          df.limit(2) -> Seq(Row(10), Row(-10)),
          df.offset(18) -> Seq(Row(1), Row(-1)),
          withInput.limit(2) -> Seq(Row(20, 10), Row(20, -10))).foreach { case (query, expected) =>
            withGenerateLimitConfs() {
              verifyOrderPreserved(query)
              checkAnswer(query.union(query), expected ++ expected)
            }
            withGenerateLimitConfs(ignoreGenerate.key -> "true") {
              val shuffled = query.distinct()
              shuffled.collect()
              val plan = shuffled.queryExecution.executedPlan
              assert(orderedShuffles(plan).isEmpty)
              assert(!hasLocalSort(plan))
            }
          }
      }
    }
  }

  private def verifyOrderPreserved(df: Dataset[_]): Unit = {
    // Do distinct to trigger a shuffle, so that the LIMIT/OFFSET below won't be planned as
    // `CollectLimitExec`
    val shuffled = df.distinct()
    shuffled.collect()
    val physicalPlan = checkOrderPreserved(shuffled)
    // Make sure the schema does not change.
    assert(physicalPlan.schema == shuffled.schema)
  }

  // The tests below read the LIMIT/OFFSET's rows. A nondeterministic filter above the limit keeps
  // it a middle limit, planned as `GlobalLimitExec` over the map-index shuffle (a root one would
  // be a `CollectLimitExec`), and is neither folded away nor pushed below the limit.
  private val keepAll = udf((_: Long) => true).asNondeterministic()

  // The sort's range partitions, each becoming one reducer of the map-index shuffle.
  private val rangePartitions = 5

  private def withOrderedLimit(extra: (String, String)*)(f: => Unit): Unit = withSQLConf(
    Seq(SQLConf.ORDERING_AWARE_LIMIT_OFFSET.key -> "true",
      SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1",
      SQLConf.SHUFFLE_PARTITIONS.key -> rangePartitions.toString,
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") ++ extra: _*)(f)

  private def hundred = spark.range(1, 101, 1, 10)

  private def forAqeOnAndOff(f: => Unit): Unit = Seq("true", "false").foreach { aqe =>
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe)(f)
  }

  /** Checks the rows of `df`, in order, and that they came through a map-index shuffle. */
  private def checkOrdered(df: Dataset[_], expected: Seq[Long]): Unit = {
    checkAnswer(df.toDF(), expected.map(Row(_)))
    checkOrderPreserved(df)
  }

  test("middle LIMIT, OFFSET and their pairs over a global sort return the sorted slice") {
    forAqeOnAndOff {
      withOrderedLimit() {
        val sorted = hundred.orderBy($"id".desc)
        checkOrdered(sorted.limit(3).filter(keepAll($"id")), Seq(100, 99, 98))
        checkOrdered(sorted.offset(97).filter(keepAll($"id")), Seq(3, 2, 1))
        checkOrdered(sorted.limit(5).offset(2).filter(keepAll($"id")), Seq(98, 97, 96))
        checkOrdered(sorted.offset(2).limit(3).filter(keepAll($"id")), Seq(98, 97, 96))
      }
    }
  }

  test("a projection that drops the sort column is not widened") {
    forAqeOnAndOff {
      withOrderedLimit() {
        val df = hundred.orderBy($"id".desc).select(($"id" * 2).as("d")).limit(3)
          .filter(keepAll($"d"))
        checkOrdered(df, Seq(200, 198, 196))
        // The shuffle carries exactly the projected column: the order needs no sort key.
        orderedShuffles(df.queryExecution.executedPlan).foreach { s =>
          assert(s.output.map(_.name) == Seq("d"), s.output)
        }
      }
    }
  }

  test("with the rule off the single-partition shuffle is left as it is") {
    withOrderedLimit(SQLConf.ORDERING_AWARE_LIMIT_OFFSET.key -> "false") {
      val df = hundred.orderBy($"id".desc).limit(3).filter(keepAll($"id"))
      df.collect()
      val plan = df.queryExecution.executedPlan
      assert(orderedShuffles(plan).isEmpty, plan)
      assert(!hasLocalSort(plan), plan)
      assert(collect(plan) {
        case s: ShuffleQueryStageExec => s.shuffle
        case s: ShuffleExchangeLike => s
      }.exists(_.outputPartitioning == SinglePartition), plan)
    }
  }

  test("the map-index shuffle is read as one ordered partition over the non-empty reducers") {
    withOrderedLimit(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "20") {
      // A nondeterministic filter above the sort, so it is not pushed below it, keeps ten of the
      // hundred sorted rows: most of the twenty range partitions, and so most reducers of the
      // map-index shuffle, are empty.
      val keepLarge = udf((id: Long) => id > 90).asNondeterministic()
      val df = hundred.orderBy($"id".desc).filter(keepLarge($"id")).limit(3)
        .filter(keepAll($"id"))
      checkOrdered(df, Seq(100, 99, 98))
      val stages = collect(df.queryExecution.executedPlan) {
        case s: ShuffleQueryStageExec if s.shuffle.outputPartitioning == MapIndexPartitioning => s
      }
      assert(stages.nonEmpty)
      stages.foreach { stage =>
        val sizes = stage.mapStats.get.bytesByPartitionId
        assert(sizes.length == stage.shuffle.numPartitions, "one reducer per range partition")
        assert(sizes.length > 3 && sizes.count(_ > 0) < sizes.length, sizes.mkString(", "))
        val rdd = stage.shuffle.asInstanceOf[ShuffleExchangeExec].execute()
        assert(rdd.getNumPartitions == 1)
        rdd.partitions.map(_.asInstanceOf[ShuffledRowRDDPartition].spec).toSeq match {
          case Seq(OrderedCoalescedPartitionSpec(reducers)) =>
            // Only the reducers with data are listed, in index order.
            assert(reducers == sizes.indices.filter(sizes(_) > 0), reducers)
            assert(reducers.nonEmpty && reducers.length < sizes.length, reducers)
          case other => fail(s"Unexpected specs $other")
        }
      }
    }
  }

  test("without AQE every reducer is listed") {
    withOrderedLimit(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = hundred.orderBy($"id".desc).limit(3).filter(keepAll($"id"))
      checkOrdered(df, Seq(100, 99, 98))
      val exchange = orderedShuffles(df.queryExecution.executedPlan).head
        .asInstanceOf[ShuffleExchangeExec]
      assert(exchange.numPartitions == rangePartitions)
      val rdd = exchange.execute()
      assert(rdd.getNumPartitions == 1)
      rdd.partitions.map(_.asInstanceOf[ShuffledRowRDDPartition].spec).toSeq match {
        case Seq(OrderedCoalescedPartitionSpec(reducers)) =>
          assert(reducers == (0 until rangePartitions), reducers)
        case other => fail(s"Unexpected specs $other")
      }
    }
  }

  test("an inner LIMIT that AQE eliminates leaves the order in the stage's partitions") {
    withOrderedLimit(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      // 100 rows under a LIMIT 150: AQE's EliminateLimits removes the inner limit as soon as the
      // range stage's row count is known. The outer limit then sits over the sorted chain and
      // gets its own map-index shuffle.
      val df = hundred.orderBy($"id".desc).filter(keepAll($"id")).limit(150)
        .filter(keepAll($"id")).limit(3).filter(keepAll($"id"))
      checkOrdered(df, Seq(100, 99, 98))
      val plan = df.queryExecution.executedPlan
      assert(collect(plan) { case g: GlobalLimitExec if g.limit == 150 => g }.isEmpty,
        s"The inner limit was not eliminated in:\n$plan")
      assert(orderedShuffles(plan).size == 1, s"Not exactly one map-index shuffle in:\n$plan")
    }
  }

  test("a materialized map-index stage whose LIMIT AQE then eliminates is read in order") {
    withOrderedLimit(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      // A filter above the sort keeps the 50 even ids, but its selectivity is unknown until it
      // runs, so the inner LIMIT 60 survives the first re-plan (the range stage holds 100 rows)
      // and is eliminated only once the map-index stage below it is materialized with 50 rows.
      // The outer limit is then planned directly over that stage: the stage reports a single
      // partition, nothing is added above it, and its read is the ordered one.
      val evens = udf((id: Long) => id % 2 == 0).asNondeterministic()
      val df = hundred.orderBy($"id".desc).filter(evens($"id")).limit(60)
        .filter(keepAll($"id")).limit(3).filter(keepAll($"id"))
      checkOrdered(df, Seq(100, 98, 96))
      val plan = df.queryExecution.executedPlan
      assert(collect(plan) { case g: GlobalLimitExec if g.limit == 60 => g }.isEmpty,
        s"The inner limit was not eliminated in:\n$plan")
      assert(orderedShuffles(plan).size == 1, s"Not exactly one map-index shuffle in:\n$plan")
      // The outer limit reads the map-index stage directly, without a second shuffle.
      val outerChildren = collect(plan) { case g: GlobalLimitExec if g.limit == 3 => g.child }
      assert(outerChildren.exists { child =>
        // A stage is a leaf to `TreeNode.collect`, so an exchange found there would be a new one
        // above the stage, not the stage's own.
        child.collect { case s: ShuffleQueryStageExec => s }
          .exists(_.shuffle.outputPartitioning == MapIndexPartitioning) &&
          child.collect { case s: ShuffleExchangeLike => s }.isEmpty
      }, s"The outer limit does not read the map-index stage directly in:\n$plan")
    }
  }

  test("a map-index shuffle reports its child's ordering only for a globally ordered child") {
    // The shuffle concatenates its child's partitions in index order, so the child's ordering
    // holds across them only when the child is range-partitioned on a prefix of it, as under a
    // global sort, or has one partition. A child sorted within hash partitions is not globally
    // ordered; a shuffle that still reported its ordering would let a sort above it be dropped.
    withOrderedLimit(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      def shuffleOver(ds: Dataset[_]): ShuffleExchangeExec = {
        val child = ds.queryExecution.executedPlan
        assert(child.outputOrdering.nonEmpty, s"The child reports no ordering:\n$child")
        ShuffleExchangeExec(MapIndexPartitioning, child, ORDERED_LIMIT)
      }
      val globalSort = shuffleOver(hundred.orderBy($"id".desc))
      assert(globalSort.child.outputPartitioning.isInstanceOf[RangePartitioning])
      assert(globalSort.outputOrdering == globalSort.child.outputOrdering)

      val onePartition = shuffleOver(spark.range(1, 101, 1, 1).sortWithinPartitions($"id".desc))
      assert(onePartition.child.outputPartitioning == SinglePartition)
      assert(onePartition.outputOrdering == onePartition.child.outputOrdering)

      val hashSorted = shuffleOver(hundred.repartition(5, $"id").sortWithinPartitions($"id"))
      assert(hashSorted.child.outputPartitioning.isInstanceOf[HashPartitioning])
      assert(hashSorted.outputOrdering.isEmpty, hashSorted.outputOrdering)

      // Range-partitioned on one column but sorted within each partition on another.
      val rangeOther =
        shuffleOver(hundred.repartitionByRange(5, $"id").sortWithinPartitions($"id" % 7))
      assert(rangeOther.child.outputPartitioning.isInstanceOf[RangePartitioning])
      assert(rangeOther.outputOrdering.isEmpty, rangeOther.outputOrdering)
    }
  }

  test("a map-index shuffle refuses a read with other specs") {
    withOrderedLimit(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = hundred.orderBy($"id".desc).limit(3).filter(keepAll($"id"))
      checkOrdered(df, Seq(100, 99, 98))
      val exchange = orderedShuffles(df.queryExecution.executedPlan).head
        .asInstanceOf[ShuffleExchangeExec]
      val n = exchange.numPartitions
      Seq(
        Array[ShufflePartitionSpec](CoalescedPartitionSpec(0, n)),
        Array.tabulate[ShufflePartitionSpec](n)(i => CoalescedPartitionSpec(i, i + 1))
      ).foreach { specs =>
        val e = intercept[SparkException](exchange.getShuffleRDD(specs))
        assert(e.getMessage.contains("must be read as one OrderedCoalescedPartitionSpec"),
          e.getMessage)
      }
    }
  }

  test("concatWithLookahead keeps the order and opens one iterator ahead") {
    val opened = scala.collection.mutable.ArrayBuffer.empty[Int]
    def part(i: Int): () => Iterator[Int] = () => { opened += i; Iterator(i * 10, i * 10 + 1) }
    val it = OrderedCoalescedPartitionSpec.concatWithLookahead((0 until 4).iterator.map(part))
    assert(opened.isEmpty, "nothing is opened before the first element is asked for")
    assert(it.next() == 0)
    assert(opened.toSeq == Seq(0, 1), "the first iterator and the one after it are open")
    assert(it.next() == 1)
    assert(it.next() == 10)
    assert(opened.toSeq == Seq(0, 1, 2), "moving into an iterator opens the next one")
    assert(it.toSeq == Seq(11, 20, 21, 30, 31))
    assert(opened.toSeq == Seq(0, 1, 2, 3))
    // Empty iterators in the middle are skipped.
    val sparse = OrderedCoalescedPartitionSpec.concatWithLookahead(
      Iterator(() => Iterator(1), () => Iterator[Int](), () => Iterator[Int](), () => Iterator(2)))
    assert(sparse.toSeq == Seq(1, 2))
    assert(!OrderedCoalescedPartitionSpec.concatWithLookahead(Iterator[() => Iterator[Int]]())
      .hasNext)
    val e = intercept[SparkException](OrderedCoalescedPartitionSpec(Seq(2, 1)))
    assert(e.getMessage.contains("ascending order"))
  }
}
