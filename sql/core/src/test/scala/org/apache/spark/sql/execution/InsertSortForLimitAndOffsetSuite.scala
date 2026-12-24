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

import org.apache.spark.{SparkConf, SparkEnv, TaskContext}
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.internal.config.SHUFFLE_MANAGER
import org.apache.spark.shuffle.{BaseShuffleHandle, ShuffleHandle, ShuffleReader}
import org.apache.spark.shuffle.ShuffleReadMetricsReporter
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.{DataFrame, Dataset, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils._
import org.apache.spark.sql.catalyst.plans.physical.RangePartitioning
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.python.EvalPythonUDTFExec
import org.apache.spark.sql.functions.{array, explode, explode_outer, posexplode, rand}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.apache.spark.tags.SlowSQLTest

@SlowSQLTest
class InsertSortForLimitAndOffsetSuite extends SharedSparkSession
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  // Local shuffle blocks are read in map order, which hides a LIMIT/OFFSET that relies on the
  // arrival order of the blocks. Read them in reverse instead, so that such a query returns the
  // wrong rows deterministically.
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SHUFFLE_MANAGER.key, classOf[ReverseMapOrderShuffleManager].getName)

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
    }.isDefined)
  }

  private def hasLocalSort(plan: SparkPlan): Boolean = {
    find(plan) {
      case GlobalLimitExec(_, s: SortExec, _) => !s.global
      case GlobalLimitExec(_, ProjectExec(_, s: SortExec), _) => !s.global
      case _ => false
    }.isDefined
  }

  test("root LIMIT preserves data ordering with top-K sort") {
    val df = spark.range(10).orderBy($"id" % 8).limit(2)
    df.collect()
    val physicalPlan = df.queryExecution.executedPlan
    assertHasTopKSort(physicalPlan)
    // Extra local sort is not needed for LIMIT with top-K sort optimization.
    assert(!hasLocalSort(physicalPlan))
  }

  test("middle LIMIT preserves data ordering with top-K sort") {
    val df = spark.range(10).orderBy($"id" % 8).limit(2).distinct()
    df.collect()
    val physicalPlan = df.queryExecution.executedPlan
    assertHasTopKSort(physicalPlan)
    // Extra local sort is not needed for LIMIT with top-K sort optimization.
    assert(!hasLocalSort(physicalPlan))
  }

  test("root LIMIT preserves data ordering with CollectLimitExec") {
    withSQLConf(SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1") {
      val df = spark.range(10).orderBy($"id" % 8).limit(2)
      df.collect()
      val physicalPlan = df.queryExecution.executedPlan
      assertHasCollectLimitExec(physicalPlan)
      // Extra local sort is not needed for root LIMIT
      assert(!hasLocalSort(physicalPlan))
    }
  }

  test("middle LIMIT preserves data ordering with the extra sort") {
    withSQLConf(
      SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1",
      // To trigger the bug, we have to disable the coalescing optimization. Otherwise we use only
      // one partition to read the range-partition shuffle and there is only one shuffle block for
      // the final single-partition shuffle, random fetch order is no longer an issue.
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
      val df = 1.to(10).map(v => v -> v).toDF("c1", "c2").orderBy($"c1" % 8)
      verifySortAdded(df.limit(2))
      verifySortAdded(df.filter($"c2" > rand()).limit(2))
      verifySortAdded(df.select($"c2").limit(2))
      verifySortAdded(df.filter($"c2" > rand()).select($"c2").limit(2))

      assume(shouldTestPythonUDFs)
      val pythonTestUDF = TestPythonUDF(name = "pyUDF", Some(IntegerType))
      verifySortAdded(df.filter(pythonTestUDF($"c2") > rand()).limit(2))
      verifySortAdded(df.select(pythonTestUDF($"c2")).limit(2))
    }
  }

  test("root OFFSET preserves data ordering with CollectLimitExec") {
    val df = spark.range(10).orderBy($"id" % 8).offset(2)
    df.collect()
    val physicalPlan = df.queryExecution.executedPlan
    assertHasCollectLimitExec(physicalPlan)
    // Extra local sort is not needed for root OFFSET
    assert(!hasLocalSort(physicalPlan))
  }

  test("middle OFFSET preserves data ordering with the extra sort") {
    val df = 1.to(10).map(v => v -> v).toDF("c1", "c2").orderBy($"c1" % 8)
    verifySortAdded(df.offset(2))
    verifySortAdded(df.filter($"c2" > rand()).offset(2))
    verifySortAdded(df.select($"c2").offset(2))
    verifySortAdded(df.filter($"c2" > rand()).select($"c2").offset(2))

    assume(shouldTestPythonUDFs)
    val pythonTestUDF = TestPythonUDF(name = "pyUDF", Some(IntegerType))
    verifySortAdded(df.filter(pythonTestUDF($"c2") > rand()).offset(2))
    verifySortAdded(df.select(pythonTestUDF($"c2")).offset(2))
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
        verifySortAdded(df)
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
        assert(!hasLocalSort(shuffled.queryExecution.executedPlan))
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
        // The selected columns omit the sort key c1, so the rule must pass it through. With c2
        // selected, the widened pass-through columns (c2, c1) reorder the child's output.
        val sorted = "(SELECT * FROM t ORDER BY c1 DESC) s"
        val df = sql(s"SELECT u.e FROM $sorted, LATERAL $name(s.c1) u")
        val withInput = sql(s"SELECT s.c2, u.e FROM $sorted, LATERAL $name(s.c1) u")
        Seq(
          df.limit(2) -> Seq(Row(10), Row(-10)),
          df.offset(18) -> Seq(Row(1), Row(-1)),
          withInput.limit(2) -> Seq(Row(20, 10), Row(20, -10))).foreach { case (query, expected) =>
            withGenerateLimitConfs() {
              verifySortAdded(query)
              checkAnswer(query.union(query), expected ++ expected)
            }
            withGenerateLimitConfs(ignoreGenerate.key -> "true") {
              val shuffled = query.distinct()
              shuffled.collect()
              assert(!hasLocalSort(shuffled.queryExecution.executedPlan))
            }
          }
      }
    }
  }

  // Keeps a cached global sort in several partitions. Coalescing would read its small range
  // shuffle into one partition, and the shuffle under the LIMIT/OFFSET would then have one block.
  private def withCachedSortConfs(f: => Unit): Unit =
    withSQLConf(SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false")(f)

  private def assertReadsCacheInPartitions(df: DataFrame): Unit = {
    val scans = collect(df.queryExecution.executedPlan) { case s: InMemoryTableScanExec => s }
    // The scan of a cache without the partitioning keys does not report its partitions.
    assert(scans.nonEmpty &&
      scans.forall(_.relation.cacheBuilder.cachedColumnBuffers.getNumPartitions > 1))
  }

  test("SPARK-62945: middle LIMIT/OFFSET over a cached global sort preserves data ordering") {
    withCachedSortConfs {
      val sorted = 1.to(10).map(v => v -> -v).toDF("c1", "c2").orderBy($"c1".desc)
      Seq[(DataFrame => DataFrame, Seq[Row])](
        (_.limit(3), Seq(Row(10, -10), Row(9, -9), Row(8, -8))),
        (_.filter($"c1" % 2 === 0).limit(2), Seq(Row(10, -10), Row(8, -8))),
        (_.offset(7), Seq(Row(3, -3), Row(2, -2), Row(1, -1))),
        (_.limit(5).offset(2), Seq(Row(8, -8), Row(7, -7), Row(6, -6))),
        // The scan does not read the sort key, so the rule sorts by the row position.
        (_.select($"c2").limit(3), Seq(Row(-10), Row(-9), Row(-8))),
        (_.select($"c2").offset(7), Seq(Row(-3), Row(-2), Row(-1))),
        (_.select($"c2").limit(5).offset(2), Seq(Row(-8), Row(-7), Row(-6))),
        (_.filter($"c1" % 2 === 0).select($"c2").limit(2), Seq(Row(-10), Row(-8)))
      ).foreach { case (query, expected) =>
        // The query either reads a cache that is already built, or builds it.
        for (materialized <- Seq(true, false); aqe <- Seq("true", "false")) withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          val cached = sorted.cache()
          try {
            if (materialized) cached.count()
            val df = query(cached)
            // UNION ALL keeps duplicates and makes the LIMIT/OFFSET non-root.
            checkAnswer(df.union(df), expected ++ expected)
            assertReadsCacheInPartitions(df)
            verifySortAdded(df)
          } finally {
            cached.unpersist(blocking = true)
          }
        }
      }
    }
  }

  test("SPARK-62945: middle LIMIT/OFFSET over a cached sort that is range partitioned by a " +
      "prefix of its ordering preserves data ordering") {
    withCachedSortConfs {
      // Range partitioned by `a` and sorted by `a, b DESC`, so all the rows of one `a` are in one
      // partition. Sorting by `a` alone after the shuffle can reorder the rows tied on `a`: the
      // null keys arrive last, and the sort moves each of them ahead of the rows it already has.
      val nulls = 6.to(1, -1).map(b => Row(null, b))
      val ones = 4.to(1, -1).map(b => Row(1, b))
      val cached = (1.to(6).map(b => (Option.empty[Int], b)) ++ 1.to(4).map(b => (Some(1), b)))
        .toDF("a", "b").repartitionByRange(2, $"a").orderBy($"a", $"b".desc).cache()
      try {
        assert(cached.rdd.mapPartitions(rows => Iterator(rows.size)).collect().count(_ > 0) == 2)
        val scan = collectFirst(cached.queryExecution.executedPlan) {
          case s: InMemoryTableScanExec => s
        }.get
        assert(scan.outputPartitioning.asInstanceOf[RangePartitioning].ordering.length == 1)
        assert(scan.outputOrdering.length == 2)
        Seq(
          cached.limit(8) -> (nulls ++ ones).take(8),
          cached.offset(7) -> (nulls ++ ones).drop(7),
          cached.select($"b").limit(8) -> (nulls ++ ones).take(8).map(r => Row(r(1)))
        ).foreach { case (df, expected) =>
          checkAnswer(df.union(df), expected ++ expected)
          verifySortAdded(df)
        }
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  test("SPARK-62945: middle LIMIT/OFFSET over a cached ORDER BY query preserves data ordering") {
    withCachedSortConfs {
      // The cache is built under each setting. With AQE off, only the scan of the cache can tell
      // that a cache without the sort key reads a global sort.
      for (aqe <- Seq("true", "false")) withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        withTempView("src", "sorted", "sorted_c2") {
          1.to(10).map(v => v -> -v).toDF("c1", "c2").createOrReplaceTempView("src")
          sql("CACHE TABLE sorted AS SELECT * FROM src ORDER BY c1 DESC")
          sql("CACHE TABLE sorted_c2 AS SELECT c2 FROM src ORDER BY c1 DESC")
          val sortedQuery = "SELECT * FROM src ORDER BY c1 DESC"
          val first3 = Seq(Row(10, -10), Row(9, -9), Row(8, -8))
          val offset2 = Seq(Row(8, -8), Row(7, -7), Row(6, -6))
          Seq(
            "SELECT * FROM sorted LIMIT 3" -> first3,
            "SELECT * FROM sorted LIMIT 3 OFFSET 2" -> offset2,
            // These do not name the cache, but read it because they contain the cached query.
            s"SELECT * FROM ($sortedQuery) LIMIT 3" -> first3,
            s"SELECT * FROM ($sortedQuery) LIMIT 3 OFFSET 2" -> offset2,
            // The scan does not read the sort key, so the rule sorts by the row position.
            "SELECT c2 FROM sorted LIMIT 3" -> first3.map(r => Row(r(1))),
            "SELECT c2 FROM sorted LIMIT 3 OFFSET 2" -> offset2.map(r => Row(r(1))),
            s"SELECT c2 FROM ($sortedQuery) LIMIT 3" -> first3.map(r => Row(r(1))),
            s"SELECT c2 FROM ($sortedQuery) LIMIT 3 OFFSET 2" -> offset2.map(r => Row(r(1))),
            // This cache does not have the sort key.
            "SELECT * FROM sorted_c2 LIMIT 3" -> first3.map(r => Row(r(1))),
            "SELECT * FROM sorted_c2 LIMIT 3 OFFSET 2" -> offset2.map(r => Row(r(1))),
            "SELECT * FROM (SELECT c2 FROM src ORDER BY c1 DESC) LIMIT 3" ->
              first3.map(r => Row(r(1)))
          ).foreach { case (query, expected) =>
            assertReadsCacheInPartitions(sql(query))
            withTable("t") {
              sql(s"CREATE TABLE t USING parquet AS $query")
              checkAnswer(spark.table("t"), expected)
              sql(s"INSERT INTO t $query")
              checkAnswer(spark.table("t"), expected ++ expected)
            }
            checkAnswer(sql(s"($query) UNION ALL ($query)"), expected ++ expected)
            verifySortAdded(sql(query))
          }
        }
      }
    }
  }

  test("SPARK-62945: middle LIMIT over a filtered or computed read of a cached global sort " +
      "keeps the output of the query after AQE re-planning") {
    withCachedSortConfs {
      withTempView("src", "sorted", "kv") {
        1.to(10).map(v => v -> -v).toDF("c1", "c2").createOrReplaceTempView("src")
        1.to(10).map(k => k -> s"v$k").toDF("k", "v").createOrReplaceTempView("kv")
        sql("CACHE TABLE sorted AS SELECT * FROM src ORDER BY c1 DESC")
        val evens = Seq(Row(10, -10), Row(8, -8))
        Seq(
          ("SELECT * FROM sorted WHERE c1 % 2 = 0 LIMIT 2", "c1", evens),
          ("SELECT c1 + 1 AS x, c2 FROM sorted LIMIT 2", "x", Seq(Row(11, -10), Row(10, -9))),
          // This does not name the cache, but reads it because it contains the cached query.
          ("SELECT * FROM (SELECT * FROM src ORDER BY c1 DESC) WHERE c1 % 2 = 0 LIMIT 2", "c1",
            evens)
        ).foreach { case (query, key, expected) =>
          // The other branch does not read the cache, so it is not re-planned with the first.
          val union = sql(s"($query) UNION ALL (SELECT 1, 2)")
          checkAnswer(union, expected :+ Row(1, 2))
          assert(hasLocalSort(union.queryExecution.executedPlan))
          val limits = collect(union.queryExecution.executedPlan) { case l: GlobalLimitExec => l }
          assert(limits.nonEmpty)
          limits.foreach(l => assert(l.output.map(_.name) == sql(query).columns.toSeq))
          assertReadsCacheInPartitions(sql(query))
          withTable("t") {
            sql(s"CREATE TABLE t USING parquet AS $query")
            checkAnswer(spark.table("t"), expected)
            sql(s"INSERT INTO t $query")
            checkAnswer(spark.table("t"), expected ++ expected)
          }
          withTempPath { path =>
            sql(query).write.parquet(path.getCanonicalPath)
            checkAnswer(spark.read.parquet(path.getCanonicalPath), expected)
          }
          // The join does not keep the order of the limit.
          assert(sql(s"SELECT * FROM ($query) q JOIN kv ON q.$key = kv.k").collect().toSet ==
            expected.filter(_.getInt(0) <= 10).map(r => Row(r(0), r(1), r(0), s"v${r(0)}")).toSet)
        }
      }
    }
  }

  test("SPARK-62945: middle LIMIT over a cache with a generator or another cache above the " +
      "global sort preserves data ordering") {
    withCachedSortConfs {
      val src = 1.to(10).map(v => v -> -v).toDF("c1", "c2")
      def exploded: DataFrame =
        src.orderBy($"c1".desc).select($"c1", explode(array($"c2", $"c2" - 100)))
      val explodedFirst3 = Seq(Row(10, -10), Row(10, -110), Row(9, -9))
      val first3 = Seq(Row(-10), Row(-9), Row(-8))
      for (aqe <- Seq("true", "false")) withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val cached = exploded.cache()
        val keyDropped = src.orderBy($"c1".desc).select($"c2").cache()
        val nested = keyDropped.filter($"c2" < 0).cache()
        try {
          // The second query does not name the cache, but reads it because it is the cached query.
          Seq(cached -> explodedFirst3, exploded -> explodedFirst3, nested -> first3).foreach {
            case (df, expected) =>
              checkAnswer(df.limit(3).union(df.limit(3)), expected ++ expected)
              verifySortAdded(df.limit(3))
              assertReadsCacheInPartitions(df.limit(3))
          }
          withSQLConf(ignoreGenerate.key -> "true") {
            val shuffled = cached.limit(3).distinct()
            shuffled.collect()
            assert(!hasLocalSort(shuffled.queryExecution.executedPlan))
          }
        } finally {
          Seq(nested, keyDropped, cached).foreach(_.unpersist(blocking = true))
        }
      }

      assume(shouldTestPythonUDFs)
      val pythonTestUDF = TestPythonUDF(name = "pyUDF", Some(IntegerType))
      val withUDF = src.orderBy($"c1".desc).select($"c1", pythonTestUDF($"c2").as("u")).cache()
      try {
        val df = withUDF.limit(3)
        checkAnswer(df.union(df).select($"c1"), Seq(10, 9, 8, 10, 9, 8).map(Row(_)))
        verifySortAdded(df)
      } finally {
        withUDF.unpersist(blocking = true)
      }
    }
  }

  test("SPARK-62945: middle LIMIT/OFFSET over a cached global sort read through a LATERAL " +
      "Python UDTF preserves data ordering") {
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
    withCachedSortConfs {
      for (aqe <- Seq("true", "false")) withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        // Drops `sorted` before `t`, which its query reads: dropping `t` first leaves the cache
        // of `sorted` in place for the next setting.
        withTempView("sorted", "t") {
          1.to(10).map(v => (v, v * 2)).toDF("c1", "c2").createOrReplaceTempView("t")
          sql("CACHE TABLE sorted AS SELECT * FROM t ORDER BY c1 DESC")
          evalTypes.foreach { evalType =>
            val name = s"plusMinusUDTF$evalType"
            spark.udtf.registerPython(name, createUserDefinedPythonTableFunction(
              "PlusMinusUDTF", udtfScript, Some(StructType.fromDDL("e int")),
              evalType = evalType))
            val df = sql(s"SELECT u.e FROM sorted s, LATERAL $name(s.c1) u")
            Seq(df.limit(2) -> Seq(Row(10), Row(-10)), df.offset(18) -> Seq(Row(1), Row(-1)))
              .foreach { case (query, expected) =>
                // The plan has the Python UDTF and the scan of the cache, but no global sort, so
                // only the walk through the Python UDTF to the scan of the cache can add the sort.
                val plan = query.queryExecution.executedPlan
                assert(collect(plan) { case u: EvalPythonUDTFExec => u }.nonEmpty)
                assert(collect(plan) { case s: SortExec if s.global => s }.isEmpty)
                assertReadsCacheInPartitions(query)
                // UNION ALL keeps duplicates and makes the LIMIT/OFFSET non-root.
                checkAnswer(query.union(query), expected ++ expected)
                verifySortAdded(query)
                withSQLConf(ignoreGenerate.key -> "true") {
                  val shuffled = query.distinct()
                  shuffled.collect()
                  assert(!hasLocalSort(shuffled.queryExecution.executedPlan))
                }
              }
          }
        }
      }
    }
  }

  test("SPARK-62945: middle LIMIT/OFFSET over a range partitioned input sorted within each " +
      "partition by the range partitioning columns first preserves data ordering") {
    withCachedSortConfs {
      val range = spark.range(0, 10, 1, 4).toDF()
      Seq(range.offset(7) -> Seq(7L, 8L, 9L), range.limit(3) -> Seq(0L, 1L, 2L)).foreach {
        case (df, expected) =>
          checkAnswer(df.union(df), (expected ++ expected).map(Row(_)))
          verifySortAdded(df)
      }
      val rangeSorted = 1.to(10).map(v => v -> -v).toDF("a", "b")
        .repartitionByRange(2, $"a").sortWithinPartitions($"a")
      val first3 = Seq(Row(1, -1), Row(2, -2), Row(3, -3))
      checkAnswer(rangeSorted.limit(3).union(rangeSorted.limit(3)), first3 ++ first3)
      verifySortAdded(rangeSorted.limit(3))
      // The cache does not have the range partitioning key.
      val cached = rangeSorted.select($"b").cache()
      try {
        val df = cached.limit(3)
        checkAnswer(df.union(df), (first3 ++ first3).map(r => Row(r(1))))
        verifySortAdded(df)
        assertReadsCacheInPartitions(df)
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  test("SPARK-62945: the legacy conf inserts the sort only for a global sort below the " +
      "LIMIT/OFFSET") {
    withCachedSortConfs {
      val src = 1.to(10).map(v => v -> -v).toDF("c1", "c2")
      val cached = src.orderBy($"c1".desc).cache()
      try {
        cached.count()
        // Each query is planned again, under the conf of the time, by each action.
        val queries = Seq(
          cached.offset(7), spark.range(0, 10, 1, 4).toDF().offset(7), src.orderBy($"c1").offset(7))
        def hasSort(df: DataFrame): Boolean = {
          val shuffled = df.distinct()
          shuffled.collect()
          hasLocalSort(shuffled.queryExecution.executedPlan)
        }
        withSQLConf(
            SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_SORTED_INPUT.key -> "true") {
          assert(queries.map(hasSort) == Seq(false, false, true))
        }
        assert(queries.map(hasSort) == Seq(true, true, true))
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  private def verifySortAdded(df: Dataset[_]): Unit = {
    // Do distinct to trigger a shuffle, so that the LIMIT/OFFSET below won't be planned as
    // `CollectLimitExec`
    val shuffled = df.distinct()
    shuffled.collect()
    val physicalPlan = shuffled.queryExecution.executedPlan
    assertHasGlobalLimitExec(physicalPlan)
    // Extra local sort is needed for middle LIMIT/OFFSET
    assert(hasLocalSort(physicalPlan))
    // Make sure the schema does not change.
    assert(physicalPlan.schema == shuffled.schema)
  }
}

/**
 * Reads the map outputs of a reduce partition in reverse map order. Only for shuffles without an
 * aggregator or key ordering, which a reader must apply across all map outputs.
 */
private[spark] class ReverseMapOrderShuffleManager(conf: SparkConf)
  extends SortShuffleManager(conf) {

  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    val dep = handle.asInstanceOf[BaseShuffleHandle[K, _, C]].dependency
    if (dep.aggregator.isDefined || dep.keyOrdering.isDefined) {
      super.getReader(
        handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics)
    } else {
      val mapIndices = SparkEnv.get.mapOutputTracker.getMapSizesByExecutorId(
          handle.shuffleId, startMapIndex, endMapIndex, startPartition, endPartition)
        .flatMap(_._2.map(_._3)).toSeq.distinct.sorted.reverse
      val readers = mapIndices.map { i =>
        super.getReader[K, C](handle, i, i + 1, startPartition, endPartition, context, metrics)
      }
      () => readers.iterator.flatMap(_.read())
    }
  }
}
