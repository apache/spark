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

package org.apache.spark.sql.execution.datasources

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, NullsFirst, SortOrder}
import org.apache.spark.sql.catalyst.optimizer.RemoveRedundantSorts
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Offset, Sort}
import org.apache.spark.sql.execution.{QueryExecution, SortExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.row_number
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, LongType, StringType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.tags.SlowSQLTest

trait V1WriteCommandSuiteBase extends QueryTest with AdaptiveSparkPlanHelper {

  import testImplicits._

  setupTestData()

  override def beforeAll(): Unit = {
    super.beforeAll()
    (0 to 20).map(i => (i, i % 5, (i % 10).toString))
      .toDF("i", "j", "k")
      .write
      .saveAsTable("t0")
  }

  override def afterAll(): Unit = {
    sql("drop table if exists t0")
    super.afterAll()
  }

  def withPlannedWrite(testFunc: Boolean => Any): Unit = {
    Seq(true, false).foreach { enabled =>
      withSQLConf(SQLConf.PLANNED_WRITE_ENABLED.key -> enabled.toString) {
        testFunc(enabled)
      }
    }
  }

  /**
   * Execute a write query and check ordering of the plan.
   */
  protected def executeAndCheckOrdering(
      hasLogicalSort: Boolean,
      orderingMatched: Boolean,
      hasEmpty2Null: Boolean = false)(query: => Unit): Unit = {
    executeAndCheckOrderingAndCustomValidate(
      hasLogicalSort, Some(orderingMatched), hasEmpty2Null)(query)(_ => ())
  }

  /**
   * Execute a write query and check ordering of the plan, then do custom validation
   */
  protected def executeAndCheckOrderingAndCustomValidate(
      hasLogicalSort: Boolean,
      orderingMatched: Option[Boolean],
      hasEmpty2Null: Boolean = false)(query: => Unit)(
      customValidate: LogicalPlan => Unit): Unit = {
    @volatile var optimizedPlan: LogicalPlan = null

    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        val conf = qe.sparkSession.sessionState.conf
        qe.optimizedPlan match {
          case w: V1WriteCommand =>
            if (hasLogicalSort && conf.getConf(SQLConf.PLANNED_WRITE_ENABLED)) {
              assert(w.query.isInstanceOf[WriteFiles])
              assert(w.partitionColumns == w.query.asInstanceOf[WriteFiles].partitionColumns)
              optimizedPlan = w.query.asInstanceOf[WriteFiles].child
            } else {
              optimizedPlan = w.query
            }
          case _ =>
        }
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }
    spark.listenerManager.register(listener)

    query

    orderingMatched.foreach { matched =>
      // Check whether the output ordering is matched before FileFormatWriter executes rdd.
      assert(FileFormatWriter.outputOrderingMatched == matched,
        s"Expect orderingMatched: $matched, " +
          s"Actual: ${FileFormatWriter.outputOrderingMatched}")
    }

    sparkContext.listenerBus.waitUntilEmpty()

    assert(optimizedPlan != null)
    // Check whether exists a logical sort node of the write query.
    // If user specified sort matches required ordering, the sort node may not at the top of query.
    assert(optimizedPlan.exists(_.isInstanceOf[Sort]) == hasLogicalSort,
      s"Expect hasLogicalSort: $hasLogicalSort," +
        s"Actual: ${optimizedPlan.exists(_.isInstanceOf[Sort])}")

    // Check empty2null conversion.
    val empty2nullExpr = optimizedPlan.exists(p => V1WritesUtils.hasEmptyToNull(p.expressions))
    assert(empty2nullExpr == hasEmpty2Null,
      s"Expect hasEmpty2Null: $hasEmpty2Null, Actual: $empty2nullExpr. Plan:\n$optimizedPlan")

    customValidate(optimizedPlan)

    spark.listenerManager.unregister(listener)
  }
}

@SlowSQLTest
class V1WriteCommandSuite extends SharedSparkSession with V1WriteCommandSuiteBase {

  import testImplicits._

  test("v1 write without partition columns") {
    withPlannedWrite { enabled =>
      withTable("t") {
        executeAndCheckOrdering(hasLogicalSort = false, orderingMatched = true) {
          sql("CREATE TABLE t USING PARQUET AS SELECT * FROM t0")
        }
      }
    }
  }

  test("v1 write with non-string partition columns") {
    withPlannedWrite { enabled =>
      withTable("t") {
        executeAndCheckOrdering(hasLogicalSort = enabled, orderingMatched = enabled) {
          sql("CREATE TABLE t USING PARQUET PARTITIONED BY (j) AS SELECT i, k, j FROM t0")
        }
      }
    }
  }

  test("v1 write with string partition columns") {
    withPlannedWrite { enabled =>
      withTable("t") {
        executeAndCheckOrdering(
          hasLogicalSort = enabled, orderingMatched = enabled, hasEmpty2Null = enabled) {
          sql("CREATE TABLE t USING PARQUET PARTITIONED BY (k) AS SELECT * FROM t0")
        }
      }
    }
  }

  test("v1 write with CHAR/VARCHAR partition columns applies empty2null") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // The partition values must vary, otherwise the sort on a foldable key is pruned and
      // there is no output ordering left to match.
      Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
        withPlannedWrite { enabled =>
          withTable("t") {
            sql(s"CREATE TABLE t(i INT) USING PARQUET PARTITIONED BY (p $typ)")
            executeAndCheckOrdering(
              hasLogicalSort = enabled, orderingMatched = enabled, hasEmpty2Null = enabled) {
              sql("INSERT INTO t SELECT i, k FROM t0")
            }
          }
        }
      }
    }
  }

  test("v1 write with partition, bucketed and sort columns") {
    withPlannedWrite { enabled =>
      withTable("t") {
        sql(
          """
            |CREATE TABLE t(i INT, j INT) USING PARQUET
            |PARTITIONED BY (k STRING)
            |CLUSTERED BY (i, j) SORTED BY (j) INTO 2 BUCKETS
            |""".stripMargin)
        executeAndCheckOrdering(
          hasLogicalSort = enabled, orderingMatched = enabled, hasEmpty2Null = enabled) {
          sql("INSERT INTO t SELECT * FROM t0")
        }
      }
    }
  }

  test("v1 write with already sorted plan - non-string partition column") {
    withPlannedWrite { enabled =>
      withTable("t") {
        sql(
          """
            |CREATE TABLE t(i INT, k STRING) USING PARQUET
            |PARTITIONED BY (j INT)
            |""".stripMargin)
        executeAndCheckOrdering(hasLogicalSort = true, orderingMatched = true) {
          sql("INSERT INTO t SELECT i, k, j FROM t0 ORDER BY j")
        }
      }
    }
  }

  test("v1 write with already sorted plan - string partition column") {
    withPlannedWrite { enabled =>
      withTable("t") {
        sql(
          """
            |CREATE TABLE t(i INT, j INT) USING PARQUET
            |PARTITIONED BY (k STRING)
            |""".stripMargin)
        executeAndCheckOrdering(
          hasLogicalSort = true, orderingMatched = true, hasEmpty2Null = enabled) {
          sql("INSERT INTO t SELECT * FROM t0 ORDER BY k")
        }
      }
    }
  }

  test("SPARK-62801: v1 write with already sorted plan - NOT NULL string partition column") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withPlannedWrite { _ =>
        withTable("t") {
          sql("CREATE TABLE t(i INT, j INT, k STRING NOT NULL) USING PARQUET PARTITIONED BY (k)")
          executeAndCheckOrderingAndCustomValidate(
            hasLogicalSort = true, orderingMatched = Some(true)) {
            sql("INSERT INTO t SELECT i, j, coalesce(k, '') AS k FROM t0 ORDER BY k")
          } { optimizedPlan =>
            assert(optimizedPlan.collect { case s: Sort => s }.length == 1)
          }
        }
      }
    }
  }

  test("SPARK-41914: v1 write with AQE and in-partition sorted - non-string partition column") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      withPlannedWrite { enabled =>
        withTable("t") {
          sql(
            """
              |CREATE TABLE t(b INT, value STRING) USING PARQUET
              |PARTITIONED BY (key INT)
              |""".stripMargin)
          executeAndCheckOrdering(hasLogicalSort = true, orderingMatched = true) {
            sql(
              """
                |INSERT INTO t
                |SELECT b, value, key
                |FROM testData JOIN testData2 ON key = a
                |SORT BY key, value
                |""".stripMargin)
          }

          // inspect the actually executed plan (that is different to executeAndCheckOrdering)
          assert(FileFormatWriter.executedPlan.isDefined)
          val executedPlan = FileFormatWriter.executedPlan.get

          val plan = if (enabled) {
            assert(executedPlan.isInstanceOf[WriteFilesExecBase])
            executedPlan.asInstanceOf[WriteFilesExecBase].child
          } else {
            executedPlan.transformDown {
              case a: AdaptiveSparkPlanExec => stripAQEPlan(a)
            }
          }

          // assert the outer most sort in the executed plan
          assert(plan.collectFirst {
            case s: SortExec => s
          }.exists {
            case SortExec(Seq(
              SortOrder(AttributeReference("key", IntegerType, _, _), Ascending, NullsFirst, _),
              SortOrder(AttributeReference("value", StringType, _, _), Ascending, NullsFirst, _)
            ), false, _, _) => true
            case _ => false
          }, plan)
        }
      }
    }
  }

  test("SPARK-41914: v1 write with AQE and in-partition sorted - string partition column") {
    withPlannedWrite { enabled =>
      withTable("t") {
        sql(
          """
            |CREATE TABLE t(key INT, b INT) USING PARQUET
            |PARTITIONED BY (value STRING)
            |""".stripMargin)
        executeAndCheckOrdering(
          hasLogicalSort = true, orderingMatched = true, hasEmpty2Null = enabled) {
          sql(
            """
              |INSERT INTO t
              |SELECT key, b, value
              |FROM testData JOIN testData2 ON key = a
              |SORT BY value, key
              |""".stripMargin)
        }

        // inspect the actually executed plan (that is different to executeAndCheckOrdering)
        assert(FileFormatWriter.executedPlan.isDefined)
        val executedPlan = FileFormatWriter.executedPlan.get

        val plan = if (enabled) {
          assert(executedPlan.isInstanceOf[WriteFilesExecBase])
          executedPlan.asInstanceOf[WriteFilesExecBase].child
        } else {
          executedPlan.transformDown {
            case a: AdaptiveSparkPlanExec => stripAQEPlan(a)
          }
        }

        // assert the outer most sort in the executed plan
        assert(plan.collectFirst {
          case s: SortExec => s
        }.exists {
          case SortExec(Seq(
            SortOrder(AttributeReference("value", StringType, _, _), Ascending, NullsFirst, _),
            SortOrder(AttributeReference("key", IntegerType, _, _), Ascending, NullsFirst, _)
          ), false, _, _) => true
          case _ => false
        }, plan)
      }
    }
  }

  // A non-root OFFSET reads its input through a single-partition shuffle whose reader fetches the
  // blocks in random order. The rows that SORT BY sorted within each partition reach the writer
  // unclustered by the partition column, so the planned write must sort them again.
  Seq("INSERT", "CTAS").foreach { form =>
    Seq(true, false).foreach { aqe =>
      test(s"v1 write of SORT BY ... OFFSET sorts by the partition column - $form, AQE $aqe") {
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
            SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
            SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
          withTable("t") {
            val query = "SELECT id AS v, CAST(id % 3 AS INT) AS p " +
              "FROM range(0, 30, 1, 3) SORT BY p OFFSET 1"
            if (form == "INSERT") {
              sql("CREATE TABLE t(v BIGINT, p INT) USING PARQUET PARTITIONED BY (p)")
            }
            executeAndCheckOrderingAndCustomValidate(
                hasLogicalSort = true, orderingMatched = None) {
              if (form == "INSERT") {
                sql(s"INSERT INTO t $query")
              } else {
                sql(s"CREATE TABLE t USING PARQUET PARTITIONED BY (p) AS $query")
              }
            } { optimizedPlan =>
              val sortsByPAboveOffset = optimizedPlan match {
                case Sort(Seq(SortOrder(AttributeReference("p", IntegerType, _, _),
                    Ascending, NullsFirst, _)), false, child, _) =>
                  child.exists(_.isInstanceOf[Offset])
                case _ => false
              }
              assert(sortsByPAboveOffset,
                s"The planned write must sort by p above the OFFSET:\n$optimizedPlan")
            }
            assert(FileFormatWriter.outputOrderingMatched,
              "The rows must reach the writer sorted by the partition column.")
            checkAnswer(sql("SELECT count(*), count(DISTINCT v) FROM t"), Row(29L, 29L))
          }
        }
      }
    }
  }

  test("v1 write of SORT BY ... OFFSET keeps the previous plan with the legacy flag") {
    withSQLConf(
        SQLConf.LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
      withTable("t") {
        sql("CREATE TABLE t(v BIGINT, p INT) USING PARQUET PARTITIONED BY (p)")
        executeAndCheckOrderingAndCustomValidate(hasLogicalSort = true, orderingMatched = None) {
          sql("INSERT INTO t SELECT id AS v, CAST(id % 3 AS INT) AS p " +
            "FROM range(0, 30, 1, 3) SORT BY p OFFSET 1")
        } { optimizedPlan =>
          // As before the flag existed, the planned write does not sort above the offset.
          assert(optimizedPlan.isInstanceOf[Offset],
            s"Expected no sort above the OFFSET:\n$optimizedPlan")
        }
        checkAnswer(sql("SELECT count(*), count(DISTINCT v) FROM t"), Row(29L, 29L))
      }
    }
  }

  test("v1 write from a cached SORT BY ... OFFSET sorts by the partition column") {
    // The cached rows went through the single-partition shuffle of the offset, so the cache must
    // not report that they are sorted by p, and the planned write must sort them again.
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
      withTempView("c") {
        sql("CACHE TABLE c AS SELECT id AS v, CAST(id % 3 AS INT) AS p " +
          "FROM range(0, 30, 1, 3) SORT BY p OFFSET 1")
        try {
          withTable("t") {
            sql("CREATE TABLE t(v BIGINT, p INT) USING PARQUET PARTITIONED BY (p)")
            executeAndCheckOrderingAndCustomValidate(
                hasLogicalSort = true, orderingMatched = None) {
              sql("INSERT INTO t SELECT v, p FROM c")
            } { optimizedPlan =>
              val sortsByP = optimizedPlan match {
                case Sort(Seq(SortOrder(AttributeReference("p", IntegerType, _, _),
                    Ascending, NullsFirst, _)), false, _, _) => true
                case _ => false
              }
              assert(sortsByP, s"The planned write must sort by p:\n$optimizedPlan")
            }
            val cached = spark.table("c").queryExecution.withCachedData.collectFirst {
              case r: InMemoryRelation => r
            }
            assert(cached.exists(_.outputOrdering.isEmpty), cached)
            checkAnswer(sql("SELECT count(*), count(DISTINCT v) FROM t"), Row(29L, 29L))
          }
        } finally {
          sql("UNCACHE TABLE IF EXISTS c")
        }
      }
    }
  }

  // The OFFSET reads a local sort by p and c of a global sort by p. RemoveRedundantSorts turns the
  // global sort into a range repartition by p, so that the rows of one p share a partition and
  // the OFFSET reports the ordering by p and c. Without the rule, the global sort keeps the range
  // partitioning by p and q of its child, the rows of one p are in several partitions, and the
  // planned write must sort the rows by p above the OFFSET.
  Seq(true, false).foreach { excluded =>
    Seq(true, false).foreach { aqe =>
      test("v1 write of an OFFSET of a local sort over a global sort - " +
          s"RemoveRedundantSorts excluded $excluded, AQE $aqe") {
        withSQLConf(
            SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
              (if (excluded) RemoveRedundantSorts.ruleName else ""),
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
            SQLConf.SHUFFLE_PARTITIONS.key -> "4",
            SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
            SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
          withTable("t") {
            withTempView("v") {
              spark.range(0, 40, 1, 4)
                .select(($"id" % 3).as("q"), $"id".as("c"), ($"id" % 5).as("p"))
                .repartitionByRange(4, $"p", $"q").orderBy($"p").sortWithinPartitions($"p", $"c")
                .offset(1).createOrReplaceTempView("v")
              sql("CREATE TABLE t(q BIGINT, c BIGINT, p BIGINT) USING PARQUET PARTITIONED BY (p)")
              executeAndCheckOrderingAndCustomValidate(
                  hasLogicalSort = true, orderingMatched = None) {
                sql("INSERT INTO t SELECT q, c, p FROM v")
              } { optimizedPlan =>
                if (excluded) {
                  val sortsByPAboveOffset = optimizedPlan match {
                    case Sort(Seq(SortOrder(AttributeReference("p", LongType, _, _),
                        Ascending, NullsFirst, _)), false, child, _) =>
                      child.exists(_.isInstanceOf[Offset])
                    case _ => false
                  }
                  assert(sortsByPAboveOffset,
                    s"The planned write must sort by p above the OFFSET:\n$optimizedPlan")
                } else {
                  val sortsAboveOffset = optimizedPlan.exists {
                    case s: Sort => s.child.exists(_.isInstanceOf[Offset])
                    case _ => false
                  }
                  assert(!sortsAboveOffset,
                    s"Expected no sort above the OFFSET:\n$optimizedPlan")
                }
              }
              if (excluded) {
                assert(FileFormatWriter.outputOrderingMatched,
                  "The rows must reach the writer sorted by the partition column.")
              }
              checkAnswer(sql("SELECT count(*), count(DISTINCT c) FROM t"), Row(39L, 39L))
            }
          }
        }
      }
    }
  }

  test("v1 write from a cached OFFSET over a window without partition keys does not sort again") {
    // The window reads all the rows as one partition, so the local sort by k above it sorts them
    // all, and the OFFSET reports that ordering, which the cache records. Neither a local sort by
    // k of the cached rows nor a planned write of them partitioned by k sorts them again. The scan
    // of the cache reports no physical ordering, as the root of the cached plan is a
    // CollectLimitExec, so the writer does not see the order. It writes every row with one writer
    // that opens a file per value of k, which a second run of rows of a value would collide with.
    Seq(true, false).foreach { aqe =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
          SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0") {
        val cached = spark.range(0, 400, 1, 4).select($"id".as("ts"), ($"id" % 7).as("k"))
          .withColumn("rn", row_number().over(Window.orderBy($"ts")))
          .sortWithinPartitions($"k").offset(10).select($"ts", $"rn", $"k").cache()
        try {
          assert(cached.count() == 390L)
          val sorted = cached.sortWithinPartitions($"k")
          val keys = sorted.collect().toSeq.map(_.getAs[Long]("k"))
          assert(keys.length == 390 && keys == keys.sorted, s"Expected the rows sorted by k: $keys")
          val plan = sorted.queryExecution.executedPlan
          assert(collect(plan) { case s: SortExec => s }.isEmpty,
            s"Expected no sort over the scan of the cache:\n$plan")
          withTable("t") {
            withTempView("c") {
              cached.createOrReplaceTempView("c")
              sql("CREATE TABLE t(ts BIGINT, rn INT, k BIGINT) USING PARQUET PARTITIONED BY (k)")
              executeAndCheckOrderingAndCustomValidate(
                  hasLogicalSort = false, orderingMatched = None) {
                sql("INSERT INTO t SELECT ts, rn, k FROM c")
              }(_ => ())
              checkAnswer(sql("SELECT count(*), count(DISTINCT ts) FROM t"), Row(390L, 390L))
            }
          }
        } finally {
          cached.unpersist(blocking = true)
        }
      }
    }
  }

  test("v1 write with null and empty string column values") {
    withPlannedWrite { enabled =>
      withTempPath { path =>
        executeAndCheckOrdering(
          hasLogicalSort = enabled, orderingMatched = enabled, hasEmpty2Null = enabled) {
          Seq((0, None), (1, Some("")), (2, None), (3, Some("x")))
            .toDF("id", "p")
            .write
            .partitionBy("p")
            .parquet(path.toString)
          checkAnswer(
            spark.read.parquet(path.toString).where("p IS NULL").sort($"id"),
            Seq(Row(0, null), Row(1, null), Row(2, null)))
          // Check the empty string and null values should be written to the same file.
          val files = path.listFiles().filterNot(
            f => f.getName.startsWith(".") || f.getName.startsWith("_"))
          assert(files.length == 2)
        }
      }
    }
  }

  test("v1 write with AQE changing SMJ to BHJ") {
    withPlannedWrite { enabled =>
      withTable("t") {
        sql(
          """
            |CREATE TABLE t(key INT, value STRING) USING PARQUET
            |PARTITIONED BY (a INT)
            |""".stripMargin)
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
          // The top level sort added by V1 write will be removed by the physical rule
          // RemoveRedundantSorts initially, and during the execution AQE will change
          // SMJ to BHJ which will remove the original output ordering from the SMJ.
          // In this case AQE should still add back the sort node from the logical plan
          // during re-planning, and ordering should be matched in FileFormatWriter.
          executeAndCheckOrdering(hasLogicalSort = enabled, orderingMatched = enabled) {
            sql(
              """
                |INSERT INTO t
                |SELECT key, value, a
                |FROM testData JOIN testData2 ON key = a
                |WHERE value = '1'
                |""".stripMargin)
          }
        }
      }
    }
  }

  test("SPARK-37194: Avoid unnecessary sort in v1 write if it's not dynamic partition") {
    withPlannedWrite { enabled =>
      withTable("t") {
        sql(
          """
            |CREATE TABLE t(key INT, value STRING) USING PARQUET
            |PARTITIONED BY (p1 INT, p2 STRING)
            |""".stripMargin)

        // partition columns are static
        executeAndCheckOrdering(hasLogicalSort = false, orderingMatched = true) {
          sql(
            """
              |INSERT INTO t PARTITION(p1=1, p2='a')
              |SELECT key, value FROM testData
              |""".stripMargin)
        }

        // one static partition column and one dynamic partition column
        executeAndCheckOrdering(
          hasLogicalSort = enabled, orderingMatched = enabled, hasEmpty2Null = enabled) {
          sql(
            """
              |INSERT INTO t PARTITION(p1=1, p2)
              |SELECT key, value, value FROM testData
              |""".stripMargin)
        }

        // partition columns are dynamic
        executeAndCheckOrdering(
          hasLogicalSort = enabled, orderingMatched = enabled, hasEmpty2Null = enabled) {
          sql(
            """
              |INSERT INTO t PARTITION(p1, p2)
              |SELECT key, value, key, value FROM testData
              |""".stripMargin)
        }
      }
    }
  }

  test("v1 write with empty2null in aggregate") {
    withPlannedWrite { enabled =>
      withTable("t") {
        executeAndCheckOrdering(
          hasLogicalSort = enabled, orderingMatched = enabled, hasEmpty2Null = enabled) {
          sql(
            """
              |CREATE TABLE t USING PARQUET
              |PARTITIONED BY (k) AS
              |SELECT SUM(i) AS i, SUM(j) AS j, k
              |FROM t0 WHERE i > 0 GROUP BY k
              |""".stripMargin)
        }
      }
    }
  }

  test("v1 write with sort by literal column preserve custom order") {
    withPlannedWrite { enabled =>
      withTable("t") {
        sql(
          """
            |CREATE TABLE t(i INT, j INT, k STRING) USING PARQUET
            |PARTITIONED BY (k)
            |""".stripMargin)
        // Skip checking orderingMatched temporarily to avoid touching `FileFormatWriter`,
        // see details at https://github.com/apache/spark/pull/52584#issuecomment-3407716019
        executeAndCheckOrderingAndCustomValidate(
          hasLogicalSort = true, orderingMatched = None) {
          sql(
            """
              |INSERT OVERWRITE t
              |SELECT i, j, '0' as k FROM t0 SORT BY k, i
              |""".stripMargin)
        } { optimizedPlan =>
          assert {
            optimizedPlan.outputOrdering.exists {
              case SortOrder(attr: AttributeReference, _, _, _) => attr.name == "i"
              case _ => false
            }
          }
        }
      }
    }
  }

  test("SPARK-58444: planned write should not enable concurrent writer when ordering " +
    "already matched") {
    // The concurrent output writer keeps one open writer per dynamic partition and falls back
    // to the sort-based sequential writer once the number of open writers reaches
    // `maxConcurrentOutputFileWriters`. When the input is already sorted by the required
    // ordering, FileFormatWriter should NOT enable the concurrent writer at all, so that this
    // wasteful fall-back never happens. This test pins that behavior via the fall-back log.
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
      SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "2") {
      withTable("t") {
        sql("CREATE TABLE t(i INT, k STRING) USING PARQUET PARTITIONED BY (j INT)")

        // t0 has 5 distinct values of `j` (i % 5), which is greater than the
        // maxConcurrentOutputFileWriters threshold (2), so a single-task concurrent write over
        // all partitions would trigger the fall-back. Use an int partition column to avoid the
        // empty2null projection that a string partition column would add.
        val fallbackMsg = "Fall back from concurrent writers"
        val loggerName = classOf[DynamicPartitionDataConcurrentWriter].getName
        val expected = spark.table("t0").select($"i", $"k", $"j")

        // Case 1: input already sorted by the dynamic partition column, collapsed into a single
        // task. The output ordering matches the required ordering, so the concurrent writer must
        // be disabled -> no fall-back log.
        val matchedAppender = new LogAppender("ordering matched, no concurrent writer")
        withLogAppender(matchedAppender, Seq(loggerName)) {
          expected.repartition(1).sortWithinPartitions("j")
            .write.mode("overwrite").insertInto("t")
        }
        assert(FileFormatWriter.outputOrderingMatched,
          "Expected the output ordering to match the required ordering.")
        assert(!matchedAppender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains(fallbackMsg)),
          "Concurrent writer should be disabled when ordering already matches, " +
            "so no fall-back to the sort-based writer should happen.")
        checkAnswer(spark.table("t"), expected)

        // Case 2 (control): input NOT sorted. Ordering does not match, so the concurrent writer
        // stays enabled and falls back once open writers exceed the threshold. This proves the
        // log assertion above is actually discriminating and not vacuously true.
        val unmatchedAppender = new LogAppender("ordering not matched, concurrent writer")
        withLogAppender(unmatchedAppender, Seq(loggerName)) {
          expected.repartition(1)
            .write.mode("overwrite").insertInto("t")
        }
        assert(!FileFormatWriter.outputOrderingMatched,
          "Expected the output ordering NOT to match the required ordering.")
        assert(unmatchedAppender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains(fallbackMsg)),
          "Concurrent writer should fall back to the sort-based writer when ordering " +
            "does not match.")
        checkAnswer(spark.table("t"), expected)
      }
    }
  }

  test("SPARK-62949: v1 write with already sorted plan - " +
    "nullable input to NOT NULL partition column") {
    withSQLConf(
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString) {
      withPlannedWrite { _ =>
        withTable("t") {
          sql("CREATE TABLE t(i INT, j INT, k STRING NOT NULL) USING PARQUET PARTITIONED BY (k)")
          executeAndCheckOrderingAndCustomValidate(
            hasLogicalSort = true, orderingMatched = Some(true)) {
            sql("INSERT INTO t SELECT * FROM t0 ORDER BY k")
          } { optimizedPlan =>
            assert(optimizedPlan.collect { case s: Sort => s }.length == 1, optimizedPlan)
          }
        }
      }
    }
  }
}
