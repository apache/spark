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

import java.io.File

import org.apache.spark.network.util.JavaUtils
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeReference, NullsFirst, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, RebalancePartitions, Sort}
import org.apache.spark.sql.execution.{QueryExecution, SortExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.exchange.{REBALANCE_PARTITIONS_BY_COL, ShuffleExchangeExec}
import org.apache.spark.sql.functions.{count, lit}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, StringType}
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
   * Runs the test body with the rebalance before write on or off, and with the configs that it
   * depends on set.
   */
  protected def withRebalanceBeforeWrite(
      enabled: Boolean,
      confs: (String, String)*)(f: => Unit): Unit = {
    val pinned = Seq(
      SQLConf.REBALANCE_BEFORE_WRITE_ENABLED.key -> enabled.toString,
      SQLConf.PLANNED_WRITE_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "5")
    withSQLConf((pinned ++ confs): _*)(f)
  }

  /**
   * A BIGINT column `id` from 0 until `numRows` in `numPartitions` partitions. Unlike a range,
   * it has no output ordering.
   */
  protected def unorderedIds(numRows: Int, numPartitions: Int): DataFrame = {
    spark.sparkContext.range(0L, numRows.toLong, 1L, numPartitions).toDF("id")
  }

  /**
   * Runs a write and returns the query of its V1 write command in the optimized plan.
   */
  protected def optimizedWriteQuery(write: => Unit): LogicalPlan = {
    @volatile var query: LogicalPlan = null
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        qe.optimizedPlan match {
          case w: V1WriteCommand => query = w.query
          case _ =>
        }
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }
    spark.listenerManager.register(listener)
    try {
      write
      sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.listenerManager.unregister(listener)
    }
    assert(query != null)
    query
  }

  /**
   * The names of the partition expressions of each rebalance in the plan.
   */
  protected def rebalanceKeys(plan: LogicalPlan): Seq[Seq[String]] = {
    plan.collect { case r: RebalancePartitions => r }.map(_.partitionExpressions.map {
      case a: Attribute => a.name
      case other => other.sql
    })
  }

  /**
   * The number of data files under a directory, hidden files and directories left out.
   */
  protected def numDataFiles(dir: File): Int = {
    def listFiles(f: File): Seq[File] = {
      if (f.getName.startsWith(".") || f.getName.startsWith("_")) {
        Nil
      } else if (f.isDirectory) {
        f.listFiles().toSeq.flatMap(listFiles)
      } else {
        Seq(f)
      }
    }
    listFiles(dir).length
  }

  /**
   * The number of data files under the location of a table.
   */
  protected def numDataFiles(table: String): Int = {
    numDataFiles(
      new File(spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location))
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

  test("SPARK-31264: rebalance before v1 write - dynamic partition") {
    // 10 input partitions, each of them has rows of all 20 table partitions. There are more
    // table partitions than shuffle partitions, and the file count must not depend on how far
    // AQE coalesces the shuffle partitions.
    Seq(true, false).foreach { parallelismFirst =>
      Seq(true, false).foreach { enabled =>
        withRebalanceBeforeWrite(enabled,
            SQLConf.COALESCE_PARTITIONS_PARALLELISM_FIRST.key -> parallelismFirst.toString) {
          withTable("t") {
            sql("CREATE TABLE t(i BIGINT) USING PARQUET PARTITIONED BY (p BIGINT)")
            val query = optimizedWriteQuery {
              unorderedIds(200, 10).selectExpr("id AS i", "id % 20 AS p").write.insertInto("t")
            }
            assert(rebalanceKeys(query) == (if (enabled) Seq(Seq("p")) else Nil), query)
            // One file per table partition, instead of one per task and table partition.
            assert(numDataFiles("t") == (if (enabled) 20 else 200))
            checkAnswer(spark.table("t"), spark.range(200).selectExpr("id AS i", "id % 20 AS p"))

            if (enabled) {
              // The sort that the writer needs is above the rebalance.
              assert(query.collectFirst { case s: Sort => s }.exists { s =>
                !s.global && s.child.isInstanceOf[RebalancePartitions]
              }, query)
              assert(FileFormatWriter.outputOrderingMatched)
              val shuffles = collect(FileFormatWriter.executedPlan.get) {
                case s: ShuffleExchangeExec => s
              }
              assert(shuffles.map(_.shuffleOrigin) == Seq(REBALANCE_PARTITIONS_BY_COL))
            }
          }
        }
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - query with its own shuffle") {
    Seq(true, false).foreach { enabled =>
      withRebalanceBeforeWrite(enabled) {
        withTable("t") {
          withTempView("src") {
            unorderedIds(200, 10).createOrReplaceTempView("src")
            sql("CREATE TABLE t(i BIGINT) USING PARQUET PARTITIONED BY (p BIGINT)")
            val query = optimizedWriteQuery {
              sql("INSERT INTO t SELECT max(id), id % 20 FROM src GROUP BY id % 20")
            }
            assert(rebalanceKeys(query) == (if (enabled) Seq(Seq("p")) else Nil), query)
            assert(numDataFiles("t") == 20)
            checkAnswer(spark.table("t"), spark.range(180, 200).selectExpr("id", "id % 20"))
          }
        }
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - static partition column") {
    withRebalanceBeforeWrite(enabled = true) {
      withTable("t") {
        withTempView("src") {
          unorderedIds(100, 10).createOrReplaceTempView("src")
          sql("CREATE TABLE t(i BIGINT) USING PARQUET PARTITIONED BY (p BIGINT, q STRING)")
          // `p` is static and is not a rebalance key, `q` is dynamic.
          val query = optimizedWriteQuery {
            sql("INSERT INTO t PARTITION (p = 1, q) SELECT id, CAST(id % 2 AS STRING) FROM src")
          }
          assert(rebalanceKeys(query) == Seq(Seq("q")), query)
          assert(numDataFiles("t") == 2)
          checkAnswer(spark.table("t"),
            spark.range(100).selectExpr("id", "1L", "CAST(id % 2 AS STRING)"))
        }
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - constant dynamic partition column") {
    withRebalanceBeforeWrite(enabled = true) {
      withTable("t") {
        withTempView("src") {
          unorderedIds(100, 10).createOrReplaceTempView("src")
          sql("CREATE TABLE t(i BIGINT) USING PARQUET PARTITIONED BY (p BIGINT, q STRING)")
          // A column that the query gives a constant is not a rebalance key. When all of them
          // are constant, every row goes to one table partition and there is no rebalance.
          Seq(
            ("2L", "'a'", Nil, 10),
            ("2L", "CAST(NULL AS STRING)", Nil, 10),
            ("2L", "CAST(id % 2 AS STRING)", Seq(Seq("q")), 2),
            ("id % 2", "'a'", Seq(Seq("p")), 2)
          ).foreach { case (p, q, expectedKeys, expectedFiles) =>
            val query = optimizedWriteQuery {
              sql(s"INSERT OVERWRITE t SELECT id, $p AS p, $q AS q FROM src")
            }
            assert(rebalanceKeys(query) == expectedKeys, s"$p, $q\n$query")
            assert(numDataFiles("t") == expectedFiles, s"$p, $q")
            checkAnswer(spark.table("t"), spark.range(100).selectExpr("id", p, q))
          }
        }
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - empty and null string partition values") {
    Seq(true, false).foreach { enabled =>
      withRebalanceBeforeWrite(enabled) {
        withTable("t") {
          sql("CREATE TABLE t(i BIGINT) USING PARQUET PARTITIONED BY (q STRING)")
          val query = optimizedWriteQuery {
            unorderedIds(90, 10)
              .selectExpr("id AS i", "CASE id % 3 WHEN 0 THEN '' WHEN 2 THEN 'a' END AS q")
              .write.insertInto("t")
          }
          assert(rebalanceKeys(query) == (if (enabled) Seq(Seq("q")) else Nil), query)
          // The empty string and NULL are the same table partition.
          assert(numDataFiles("t") == (if (enabled) 2 else 20))
          checkAnswer(spark.table("t"),
            spark.range(90).selectExpr("id", "CASE WHEN id % 3 = 2 THEN 'a' END"))
        }
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - a large table partition is split by the " +
    "advisory partition size") {
    def writtenFiles(advisorySize: Option[String]): Int = {
      var numFiles = -1
      val confs = advisorySize.map(SQLConf.REBALANCE_BEFORE_WRITE_ADVISORY_PARTITION_SIZE.key -> _)
      withRebalanceBeforeWrite(enabled = true, confs.toSeq: _*) {
        withTable("t") {
          sql("CREATE TABLE t(i BIGINT, s STRING) USING PARQUET PARTITIONED BY (p BIGINT)")
          // Every row is in the table partition p=0, which makes one large shuffle partition.
          val data = unorderedIds(20000, 10)
            .selectExpr("id AS i", "uuid() AS s", "CAST(id / 1000000 AS BIGINT) AS p")
          val query = optimizedWriteQuery(data.write.insertInto("t"))
          assert(rebalanceKeys(query) == Seq(Seq("p")), query)
          assert(query.collect { case r: RebalancePartitions => r.optAdvisoryPartitionSize } ==
            Seq(advisorySize.map(JavaUtils.byteStringAsBytes)), query)
          assert(spark.table("t").count() == 20000)
          checkAnswer(spark.table("t").selectExpr("sum(i)", "count(DISTINCT i)", "max(p)"),
            Row(19999L * 20000 / 2, 20000L, 0L))
          numFiles = numDataFiles("t")
        }
      }
      numFiles
    }

    // The 10 map outputs of the table partition are much larger than 10k together, so it is
    // split, at most into one piece per map output.
    val numFilesWithSmallSize = writtenFiles(Some("10k"))
    assert(numFilesWithSmallSize > 1 && numFilesWithSmallSize <= 10)
    // They are much smaller than 1g and the default advisory size of AQE.
    assert(writtenFiles(Some("1g")) == 1)
    assert(writtenFiles(None) == 1)
  }

  test("SPARK-31264: rebalance before v1 write - dynamic partition overwrite") {
    Seq(true, false).foreach { enabled =>
      withRebalanceBeforeWrite(enabled,
          SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
        withTable("t") {
          sql("CREATE TABLE t(i BIGINT) USING PARQUET PARTITIONED BY (p BIGINT)")
          unorderedIds(100, 10).selectExpr("id AS i", "id % 4 AS p").write.insertInto("t")
          val query = optimizedWriteQuery {
            unorderedIds(100, 10).selectExpr("id + 1000 AS i", "id % 2 AS p")
              .write.mode("overwrite").insertInto("t")
          }
          assert(rebalanceKeys(query) == (if (enabled) Seq(Seq("p")) else Nil), query)
          // The table partitions 2 and 3 are not written and stay as they are.
          checkAnswer(spark.table("t"),
            spark.range(100).where("id % 4 >= 2").selectExpr("id", "id % 4")
              .union(spark.range(100).selectExpr("id + 1000", "id % 2")))
          // One file per table partition, or one per task and table partition.
          assert(numDataFiles("t") == (if (enabled) 4 else 40))
        }
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - CTAS and a write to a path") {
    Seq(true, false).foreach { enabled =>
      withRebalanceBeforeWrite(enabled) {
        val expectedKeys = if (enabled) Seq(Seq("p")) else Nil
        val expectedFiles = if (enabled) 20 else 200
        withTempView("src") {
          unorderedIds(200, 10).selectExpr("id AS i", "id % 20 AS p").createOrReplaceTempView("src")
          withTable("t") {
            val query = optimizedWriteQuery {
              sql("CREATE TABLE t USING PARQUET PARTITIONED BY (p) AS SELECT i, p FROM src")
            }
            assert(rebalanceKeys(query) == expectedKeys, query)
            assert(numDataFiles("t") == expectedFiles)
            checkAnswer(spark.table("t"), spark.table("src"))
          }
          withTempPath { path =>
            val query = optimizedWriteQuery {
              spark.table("src").write.partitionBy("p").parquet(path.getCanonicalPath)
            }
            assert(rebalanceKeys(query) == expectedKeys, query)
            assert(numDataFiles(path) == expectedFiles)
            checkAnswer(spark.read.parquet(path.getCanonicalPath), spark.table("src"))
          }
        }
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - the partition column name of the table " +
    "is kept") {
    withRebalanceBeforeWrite(enabled = true) {
      withTable("t") {
        withTempView("src") {
          unorderedIds(100, 10).selectExpr("id AS i", "id % 2 AS p").createOrReplaceTempView("src")
          sql("CREATE TABLE t(I BIGINT, P BIGINT) USING PARQUET PARTITIONED BY (P)")
          val query = optimizedWriteQuery(sql("INSERT INTO t SELECT i, p FROM src"))
          assert(rebalanceKeys(query) == Seq(Seq("P")), query)
          checkAnswer(sql("SHOW PARTITIONS t"), Seq(Row("P=0"), Row("P=1")))
          checkAnswer(spark.table("t"), spark.table("src"))
        }
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - concurrent output writers") {
    withRebalanceBeforeWrite(enabled = true,
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "30") {
      withTable("t") {
        sql("CREATE TABLE t(i BIGINT) USING PARQUET PARTITIONED BY (p BIGINT)")
        var executedPlan: SparkPlan = null
        val listener = new QueryExecutionListener {
          override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
            executedPlan = qe.executedPlan
          }
          override def onFailure(funcName: String, qe: QueryExecution, e: Exception): Unit = {}
        }
        spark.listenerManager.register(listener)
        val query = try {
          val plan = optimizedWriteQuery {
            unorderedIds(200, 10).selectExpr("id AS i", "id % 20 AS p").write.insertInto("t")
          }
          sparkContext.listenerBus.waitUntilEmpty()
          plan
        } finally {
          spark.listenerManager.unregister(listener)
        }
        assert(rebalanceKeys(query) == Seq(Seq("p")), query)
        // The concurrent writers need no sort.
        assert(!query.exists(_.isInstanceOf[Sort]), query)
        assert(numDataFiles("t") == 20)
        // SPARK-43281: the concurrent writers update the file metrics. AQE plans the command
        // inside `AdaptiveSparkPlanExec`, because the write has a shuffle.
        val metrics = collectFirst(executedPlan) {
          case d: DataWritingCommandExec => d.cmd.metrics
        }
        assert(metrics.isDefined, executedPlan)
        assert(metrics.get("numFiles").value == 20)
        assert(metrics.get("numOutputRows").value == 200)
        assert(metrics.get("numOutputBytes").value > 0)
        checkAnswer(spark.table("t"), spark.range(200).selectExpr("id AS i", "id % 20 AS p"))
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - the partitioning or ordering of the query " +
    "is kept") {
    withRebalanceBeforeWrite(enabled = true) {
      withTable("t") {
        sql("CREATE TABLE t(i INT, k STRING) USING PARQUET PARTITIONED BY (j INT)")
        Seq(
          "SELECT /*+ REPARTITION(3) */ i, k, j FROM t0",
          "SELECT /*+ REPARTITION(j) */ i, k, j FROM t0",
          "SELECT /*+ COALESCE(1) */ i, k, j FROM t0",
          "SELECT i, k, j FROM t0 DISTRIBUTE BY i",
          "SELECT i, k, j FROM t0 DISTRIBUTE BY j SORT BY j, i",
          "SELECT i, k, j FROM t0 SORT BY i",
          "SELECT i, k, j FROM t0 ORDER BY j",
          "SELECT i, k, j FROM (SELECT * FROM t0 ORDER BY i) WHERE i > 1",
          "SELECT i, k, j FROM t0 ORDER BY i OFFSET 1",
          "SELECT i, k, j FROM t0 LIMIT 5",
          // At most one row.
          "VALUES (1, 'a', 1)",
          "SELECT max(i), max(k), max(j) FROM t0",
          "SELECT i, k, j FROM t0 WHERE false"
        ).foreach { select =>
          val query = optimizedWriteQuery(sql(s"INSERT OVERWRITE t $select"))
          assert(rebalanceKeys(query).isEmpty, s"$select\n$query")
          checkAnswer(spark.table("t"), sql(select.replace("/*+ REPARTITION(j) */", "")))
        }

        // A rebalance hint is kept as it is.
        val hinted = optimizedWriteQuery {
          sql("INSERT OVERWRITE t SELECT /*+ REBALANCE(i) */ i, k, j FROM t0")
        }
        assert(rebalanceKeys(hinted) == Seq(Seq("i")), hinted)

        val t0 = spark.table("t0").select("i", "k", "j")
        // A repartition below an observation.
        val observed = optimizedWriteQuery {
          t0.repartition(3).observe("m", count(lit(1))).write.mode("overwrite").insertInto("t")
        }
        assert(rebalanceKeys(observed).isEmpty, observed)
        // A cached relation that is sorted.
        val sorted = t0.sort("i").cache()
        try {
          val cached = optimizedWriteQuery(sorted.write.mode("overwrite").insertInto("t"))
          assert(rebalanceKeys(cached).isEmpty, cached)
        } finally {
          sorted.unpersist()
        }

        // Several rows of a local relation are rebalanced as any other query.
        val values = optimizedWriteQuery {
          sql("INSERT OVERWRITE t VALUES (1, 'a', 1), (2, 'b', 2)")
        }
        assert(rebalanceKeys(values) == Seq(Seq("j")), values)
        checkAnswer(spark.table("t"), Seq(Row(1, "a", 1), Row(2, "b", 2)))
      }
    }
  }

  test("SPARK-31264: rebalance before v1 write - where it is not added") {
    def assertNoRebalance(write: => Unit): Unit = {
      val query = optimizedWriteQuery(write)
      assert(rebalanceKeys(query).isEmpty, query)
    }

    withTable("bucketed", "unpartitioned", "t") {
      sql("CREATE TABLE bucketed(i INT, k STRING) USING PARQUET PARTITIONED BY (j INT) " +
        "CLUSTERED BY (i) INTO 2 BUCKETS")
      sql("CREATE TABLE unpartitioned(i INT, k STRING, j INT) USING PARQUET")
      sql("CREATE TABLE t(i INT, k STRING) USING PARQUET PARTITIONED BY (j INT)")
      val insert = "INSERT INTO t SELECT i, k, j FROM t0"

      withRebalanceBeforeWrite(enabled = true) {
        // It is added here, so that the cases below are not vacuous.
        assert(rebalanceKeys(optimizedWriteQuery(sql(insert))) == Seq(Seq("j")))

        assertNoRebalance(sql("INSERT INTO bucketed SELECT i, k, j FROM t0"))
        assertNoRebalance(sql("INSERT INTO unpartitioned SELECT i, k, j FROM t0"))
      }
      // Disabled, which is the default.
      withRebalanceBeforeWrite(enabled = false)(assertNoRebalance(sql(insert)))
      assert(!SQLConf.REBALANCE_BEFORE_WRITE_ENABLED.defaultValue.get)
      // Without one of the configs that it requires.
      Seq(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED,
        SQLConf.COALESCE_PARTITIONS_ENABLED,
        SQLConf.ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS,
        SQLConf.PLANNED_WRITE_ENABLED
      ).foreach { required =>
        withRebalanceBeforeWrite(enabled = true, required.key -> "false") {
          assertNoRebalance(sql(insert))
        }
      }
    }
  }
}
