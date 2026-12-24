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

import java.time.Instant

import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkConf, SparkNumberFormatException, SparkThrowable}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.Hex
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{CommandResult, CTERelationDef, CTERelationRef, LogicalPlan}
import org.apache.spark.sql.connector.{LookupOnlyTableCatalogOptionsSource, WritableLookupOnlyTableCatalog}
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, Identifier, InMemoryPartitionTableCatalog, Table, TableCatalog, TableChange}
import org.apache.spark.sql.execution.{CommandExecutionMode, CommandResultExec, ExternalRDD, LogicalRDD}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.{InsertIntoDataSourceCommand, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, ExternalLookupRelation, FileTable}
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetTable
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{InsertableFileRelation, InsertableFileSource, PlainInsertableSource, SimpleInsert, SimpleInsertSource}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, IntegerType, SQLUserDefinedType, StructType, UserDefinedType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

/**
 * The base trait for SQL INSERT.
 */
trait SQLInsertTestSuite extends QueryTest with AdaptiveSparkPlanHelper {

  import testImplicits._

  def format: String

  def checkV1AndV2Error(
      exception: SparkThrowable,
      v1ErrorClass: String,
      v2ErrorClass: String,
      v1Parameters: Map[String, String],
      v2Parameters: Map[String, String]): Unit

  protected def createTable(
      table: String,
      cols: Seq[String],
      colTypes: Seq[String],
      partCols: Seq[String] = Nil): Unit = {
    val values = cols.zip(colTypes).map(tuple => tuple._1 + " " + tuple._2).mkString("(", ", ", ")")
    val partitionSpec = if (partCols.nonEmpty) {
      partCols.mkString("PARTITIONED BY (", ",", ")")
    } else ""
    sql(s"CREATE TABLE $table$values USING $format $partitionSpec")
  }

  protected def processInsert(
      tableName: String,
      input: DataFrame,
      cols: Seq[String] = Nil,
      partitionExprs: Seq[String] = Nil,
      overwrite: Boolean,
      byName: Boolean = false): Unit = {
    val tmpView = "tmp_view"
    val partitionList = if (partitionExprs.nonEmpty) {
      partitionExprs.mkString("PARTITION (", ",", ")")
    } else ""
    withTempView(tmpView) {
      input.createOrReplaceTempView(tmpView)
      val overwriteStr = if (overwrite) "OVERWRITE" else "INTO"
      val columnList = if (cols.nonEmpty && !byName) cols.mkString("(", ",", ")") else ""
      val byNameStr = if (byName) "BY NAME" else ""
      sql(
        s"INSERT $overwriteStr TABLE $tableName $partitionList $byNameStr " +
          s"$columnList SELECT * FROM $tmpView")
    }
  }

  protected def verifyTable(tableName: String, expected: DataFrame): Unit = {
    checkAnswer(spark.table(tableName), expected)
  }

  test("insert with column list - follow table output order") {
    withTable("t1") {
      val df = Seq((1, 2L, "3")).toDF()
      val cols = Seq("c1", "c2", "c3")
      createTable("t1", cols, Seq("int", "long", "string"))
      Seq(false, true).foreach { m =>
        processInsert("t1", df, cols, overwrite = m)
        verifyTable("t1", df)
      }
    }
  }

  test("insert with column list - follow table output order + partitioned table") {
    val cols = Seq("c1", "c2", "c3", "c4")
    val df = Seq((1, 2, 3, 4)).toDF(cols: _*)
    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      Seq(false, true).foreach { m =>
        processInsert("t1", df, cols, overwrite = m)
        verifyTable("t1", df)
      }
    }

    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      Seq(false, true).foreach { m =>
        processInsert(
          "t1", df.selectExpr("c1", "c2"), cols.take(2), Seq("c3=3", "c4=4"), overwrite = m)
        verifyTable("t1", df)
      }
    }

    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      Seq(false, true).foreach { m =>
        processInsert("t1", df.selectExpr("c1", "c2", "c4"),
          cols.filterNot(_ == "c3"), Seq("c3=3", "c4"), overwrite = m)
        verifyTable("t1", df)
      }
    }
  }

  test("insert with column list - table output reorder") {
    withTable("t1") {
      val cols = Seq("c1", "c2", "c3")
      val df = Seq((1, 2, 3)).toDF(cols: _*)
      createTable("t1", cols, Seq("int", "int", "int"))
      Seq(false, true).foreach { m =>
        processInsert("t1", df, cols.reverse, overwrite = m)
        verifyTable("t1", df.selectExpr(cols.reverse: _*))
      }
    }
  }

  test("insert with column list - by name") {
    withTable("t1") {
      val cols = Seq("c1", "c2", "c3")
      val df = Seq((3, 2, 1)).toDF(cols.reverse: _*)
      createTable("t1", cols, Seq("int", "int", "int"))
      processInsert("t1", df, overwrite = false, byName = true)
      verifyTable("t1", df.selectExpr(cols: _*))
    }
  }

  test("insert with column list - by name + partitioned table") {
    val cols = Seq("c1", "c2", "c3", "c4")
    val df = Seq((4, 3, 2, 1)).toDF(cols.reverse: _*)
    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      processInsert("t1", df, overwrite = false, byName = true)
      verifyTable("t1", df.selectExpr(cols: _*))
    }

    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      processInsert("t1", df.selectExpr("c2", "c1", "c4"),
        partitionExprs = Seq("c3=3", "c4"), overwrite = false, byName = true)
      verifyTable("t1", df.selectExpr(cols: _*))
    }

    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      processInsert("t1", df.selectExpr("c2", "c1"),
        partitionExprs = Seq("c3=3", "c4=4"), overwrite = false, byName = true)
      verifyTable("t1", df.selectExpr(cols: _*))
    }
  }

  test("insert overwrite with column list - by name") {
    withTable("t1") {
      val cols = Seq("c1", "c2", "c3")
      val df = Seq((3, 2, 1)).toDF(cols.reverse: _*)
      createTable("t1", cols, Seq("int", "int", "int"))
      processInsert("t1", df, overwrite = false)
      verifyTable("t1", df.selectExpr(cols.reverse: _*))
      processInsert("t1", df, overwrite = true, byName = true)
      verifyTable("t1", df.selectExpr(cols: _*))
    }
  }

  test("insert overwrite with column list - by name + partitioned table") {
    val cols = Seq("c1", "c2", "c3", "c4")
    val df = Seq((4, 3, 2, 1)).toDF(cols.reverse: _*)
    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      processInsert("t1", df.selectExpr("c2", "c1", "c4"),
        partitionExprs = Seq("c3=3", "c4"), overwrite = false)
      verifyTable("t1", df.selectExpr("c2", "c1", "c3", "c4"))
      processInsert("t1", df.selectExpr("c2", "c1", "c4"),
        partitionExprs = Seq("c3=3", "c4"), overwrite = true, byName = true)
      verifyTable("t1", df.selectExpr(cols: _*))
    }

    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      processInsert("t1", df.selectExpr("c2", "c1"),
        partitionExprs = Seq("c3=3", "c4=4"), overwrite = false)
      verifyTable("t1", df.selectExpr("c2", "c1", "c3", "c4"))
      processInsert("t1", df.selectExpr("c2", "c1"),
        partitionExprs = Seq("c3=3", "c4=4"), overwrite = true, byName = true)
      verifyTable("t1", df.selectExpr(cols: _*))
    }
  }

  test("insert by name: mismatch column name") {
    withTable("t1") {
      val cols = Seq("c1", "c2", "c3")
      val cols2 = Seq("x1", "c2", "c3")
      val df = Seq((3, 2, 1)).toDF(cols2.reverse: _*)
      createTable("t1", cols, Seq("int", "int", "int"))
      checkV1AndV2Error(
        exception = intercept[AnalysisException] {
          processInsert("t1", df, overwrite = false, byName = true)
        },
        v1ErrorClass = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS",
        v2ErrorClass = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS",
        v1Parameters = Map("tableName" -> "`spark_catalog`.`default`.`t1`",
          "extraColumns" -> "`x1`"),
        v2Parameters = Map("tableName" -> "`testcat`.`t1`", "extraColumns" -> "`x1`")
      )
      val df2 = Seq((3, 2, 1, 0)).toDF(Seq("c3", "c2", "c1", "c0"): _*)
      checkV1AndV2Error(
        exception = intercept[AnalysisException] {
          processInsert("t1", df2, overwrite = false, byName = true)
        },
        v1ErrorClass = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
        v2ErrorClass = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
        v1Parameters = Map("tableName" -> "`spark_catalog`.`default`.`t1`",
          "tableColumns" -> "`c1`, `c2`, `c3`",
          "dataColumns" -> "`c3`, `c2`, `c1`, `c0`"),
        v2Parameters = Map("tableName" -> "`testcat`.`t1`",
          "tableColumns" -> "`c1`, `c2`, `c3`",
          "dataColumns" -> "`c3`, `c2`, `c1`, `c0`")
      )
    }
  }

  test("insert with column list - table output reorder + partitioned table") {
    val cols = Seq("c1", "c2", "c3", "c4")
    val df = Seq((1, 2, 3, 4)).toDF(cols: _*)
    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      Seq(false, true).foreach { m =>
        processInsert("t1", df, cols.reverse, overwrite = m)
        verifyTable("t1", df.selectExpr(cols.reverse: _*))
      }
    }

    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      Seq(false, true).foreach { m =>
        processInsert(
          "t1", df.selectExpr("c1", "c2"), cols.take(2).reverse, Seq("c3=3", "c4=4"), overwrite = m)
        verifyTable("t1", df.selectExpr("c2", "c1", "c3", "c4"))
      }
    }

    withTable("t1") {
      createTable("t1", cols, Seq("int", "int", "int", "int"), cols.takeRight(2))
      Seq(false, true).foreach { m =>
        processInsert("t1",
          df.selectExpr("c1", "c2", "c4"), Seq("c4", "c2", "c1"), Seq("c3=3", "c4"), overwrite = m)
        verifyTable("t1", df.selectExpr("c4", "c2", "c3", "c1"))
      }
    }
  }

  test("insert with column list - duplicated columns") {
    withTable("t1") {
      val cols = Seq("c1", "c2", "c3")
      createTable("t1", cols, Seq("int", "long", "string"))
      checkError(
        exception = intercept[AnalysisException](
          sql(s"INSERT INTO t1 (c1, c2, c2) values(1, 2, 3)")),
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`c2`"))
    }
  }

  test("insert with column list - invalid columns") {
    withTable("t1") {
      val cols = Seq("c1", "c2", "c3")
      createTable("t1", cols, Seq("int", "long", "string"))
      checkError(
        exception =
          intercept[AnalysisException](sql(s"INSERT INTO t1 (c1, c2, c4) values(1, 2, 3)")),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = None,
        parameters = Map("objectName" -> "`c4`", "proposal" -> "`c1`, `c2`, `c3`"),
        context = ExpectedContext(
          fragment = "INSERT INTO t1 (c1, c2, c4)", start = 0, stop = 26
        ))
    }
  }

  test("insert with column list - mismatched column list size") {
    def test: Unit = {
      withTable("t1") {
        val cols = Seq("c1", "c2", "c3")
        createTable("t1", cols, Seq("int", "long", "string"))
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"INSERT INTO t1 (c1, c2) values(1, 2, 3)")
          },
          sqlState = None,
          condition = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
          parameters = Map(
            "tableName" -> ".*`t1`",
            "tableColumns" -> "`c1`, `c2`",
            "dataColumns" -> "`col1`, `col2`, `col3`"),
          matchPVals = true
        )
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"INSERT INTO t1 (c1, c2, c3) values(1, 2)")
          },
          sqlState = None,
          condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
          parameters = Map(
            "tableName" -> ".*`t1`",
            "tableColumns" -> "`c1`, `c2`, `c3`",
            "dataColumns" -> "`col1`, `col2`"),
          matchPVals = true
        )
      }
    }
    withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "false") {
      test
    }
    withSQLConf(SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true") {
      test
    }
  }

  test("SPARK-34223: static partition with null raise NPE") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c string) USING PARQUET PARTITIONED BY (c)")
      sql("INSERT OVERWRITE t PARTITION (c=null) VALUES ('1')")
      checkAnswer(spark.table("t"), Row("1", null))
    }
  }

  test("SPARK-33474: Support typed literals as partition spec values") {
    withTable("t1") {
      val binaryStr = "Spark SQL"
      val binaryHexStr = Hex.hex(UTF8String.fromString(binaryStr).getBytes).toString
      sql(
        """
          | CREATE TABLE t1(name STRING, part1 DATE, part2 TIMESTAMP, part3 BINARY,
          |  part4 STRING, part5 STRING, part6 STRING, part7 STRING)
          | USING PARQUET PARTITIONED BY (part1, part2, part3, part4, part5, part6, part7)
         """.stripMargin)

      sql(
        s"""
           | INSERT OVERWRITE t1 PARTITION(
           | part1 = date'2019-01-01',
           | part2 = timestamp'2019-01-01 11:11:11',
           | part3 = X'$binaryHexStr',
           | part4 = 'p1',
           | part5 = date'2019-01-01',
           | part6 = timestamp'2019-01-01 11:11:11',
           | part7 = X'$binaryHexStr'
           | ) VALUES('a')
        """.stripMargin)
      checkAnswer(sql(
        """
          | SELECT
          |   name,
          |   CAST(part1 AS STRING),
          |   CAST(part2 as STRING),
          |   CAST(part3 as STRING),
          |   part4,
          |   part5,
          |   part6,
          |   part7
          | FROM t1
        """.stripMargin),
        Row("a", "2019-01-01", "2019-01-01 11:11:11", "Spark SQL", "p1",
          "2019-01-01", "2019-01-01 11:11:11", "Spark SQL"))

      checkV1AndV2Error(
        exception = intercept[AnalysisException] {
          sql("CREATE TABLE t2(name STRING, part INTERVAL) USING PARQUET PARTITIONED BY (part)")
        },
        v1ErrorClass = "INVALID_PARTITION_COLUMN_DATA_TYPE",
        v2ErrorClass = "UNSUPPORTED_FEATURE.INTERVAL_TYPE_IN_TABLE",
        v1Parameters = Map("type" -> "\"INTERVAL\""),
        v2Parameters = Map("columnName" -> "`part`", "columnType" -> "\"INTERVAL\""))
    }
  }

  test("SPARK-34556: " +
    "checking duplicate static partition columns should respect case sensitive conf") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c string) USING PARQUET PARTITIONED BY (c)")
      checkError(
        exception = intercept[ParseException] {
          sql("INSERT OVERWRITE t PARTITION (c='2', C='3') VALUES (1)")
        },
        sqlState = None,
        condition = "DUPLICATE_KEY",
        parameters = Map("keyColumn" -> "`c`"),
        context = ExpectedContext("PARTITION (c='2', C='3')", 19, 42)
      )
    }
    // The following code is skipped for Hive because columns stored in Hive Metastore is always
    // case insensitive and we cannot create such table in Hive Metastore.
    if (!format.startsWith("hive")) {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        withTable("t") {
          sql(s"CREATE TABLE t(i int, c string, C string) USING PARQUET PARTITIONED BY (c, C)")
          sql("INSERT OVERWRITE t PARTITION (c='2', C='3') VALUES (1)")
          checkAnswer(spark.table("t"), Row(1, "2", "3"))
        }
      }
    }
  }

  test("SPARK-30844: static partition should also follow StoreAssignmentPolicy") {
    val testingPolicies = if (format == "foo") {
      // DS v2 doesn't support the legacy policy
      Seq(SQLConf.StoreAssignmentPolicy.ANSI, SQLConf.StoreAssignmentPolicy.STRICT)
    } else {
      SQLConf.StoreAssignmentPolicy.values
    }

    def shouldThrowException(policy: SQLConf.StoreAssignmentPolicy.Value): Boolean = policy match {
      case SQLConf.StoreAssignmentPolicy.ANSI | SQLConf.StoreAssignmentPolicy.STRICT =>
        true
      case SQLConf.StoreAssignmentPolicy.LEGACY =>
        false
    }

    testingPolicies.foreach { policy =>
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> policy.toString) {
        withTable("t") {
          sql("create table t(a int, b string) using parquet partitioned by (a)")
          if (shouldThrowException(policy)) {
            checkError(
              exception = intercept[SparkNumberFormatException] {
                sql("insert into t partition(a='ansi') values('ansi')")
              },
              condition = "CAST_INVALID_INPUT",
              parameters = Map(
                "expression" -> "'ansi'",
                "sourceType" -> "\"STRING\"",
                "targetType" -> "\"INT\"",
                "ansiConfig" -> "\"spark.sql.ansi.enabled\""
              ),
              context = ExpectedContext("insert into t partition(a='ansi')", 0, 32)
            )
          } else {
            sql("insert into t partition(a='ansi') values('ansi')")
            checkAnswer(sql("select * from t"), Row("ansi", null) :: Nil)
          }
        }
      }
    }
  }

  test("SPARK-38228: legacy store assignment should not fail on error under ANSI mode") {
    // DS v2 doesn't support the legacy policy
    if (format != "foo") {
      Seq(true, false).foreach { ansiEnabled =>
        withSQLConf(
          SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.LEGACY.toString,
          SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
          withTable("t") {
            sql("create table t(a int) using parquet")
            sql("insert into t values('ansi')")
            checkAnswer(spark.table("t"), Row(null))
          }
        }
      }
    }
  }

  test("SPARK-41982: treat the partition field as string literal " +
    "when keepPartitionSpecAsStringLiteral is enabled") {
    withSQLConf(SQLConf.LEGACY_KEEP_PARTITION_SPEC_AS_STRING_LITERAL.key -> "true") {
      withTable("t") {
        sql("create table t(i string, j int) using orc partitioned by (dt string)")
        sql("insert into t partition(dt=08) values('a', 10)")
        Seq(
          "select * from t where dt='08'",
          "select * from t where dt=08"
        ).foreach { query =>
          checkAnswer(sql(query), Seq(Row("a", 10, "08")))
        }
        checkError(
          exception = intercept[AnalysisException] {
            sql("alter table t drop partition(dt='8')")
          },
          condition = "PARTITIONS_NOT_FOUND",
          sqlState = None,
          parameters = Map(
            "partitionList" -> "PARTITION \\(`dt` = 8\\)",
            "tableName" -> ".*`t`"),
          matchPVals = true
        )
      }
    }

    withSQLConf(SQLConf.LEGACY_KEEP_PARTITION_SPEC_AS_STRING_LITERAL.key -> "false") {
      withTable("t") {
        sql("create table t(i string, j int) using orc partitioned by (dt string)")
        sql("insert into t partition(dt=08) values('a', 10)")
        checkAnswer(sql("select * from t where dt='08'"), sql("select * from t where dt='07'"))
        checkAnswer(sql("select * from t where dt=08"), Seq(Row("a", 10, "8")))
        checkError(
          exception = intercept[AnalysisException] {
            sql("alter table t drop partition(dt='08')")
          },
          condition = "PARTITIONS_NOT_FOUND",
          sqlState = None,
          parameters = Map(
            "partitionList" -> "PARTITION \\(`dt` = 08\\)",
            "tableName" -> ".*.`t`"),
          matchPVals = true
        )
      }
    }
  }

  test("SPARK-48817: test multi inserts") {
    withTable("t1", "t2", "t3") {
      createTable("t1", Seq("i"), Seq("int"))
      createTable("t2", Seq("i"), Seq("int"))
      createTable("t3", Seq("i"), Seq("int"))
      sql(s"INSERT INTO t1 VALUES (1), (2), (3)")
      val df = sql(
        """
          |FROM (select /*+ REPARTITION(3) */ i from t1)
          |INSERT INTO t2 SELECT i
          |INSERT INTO t3 SELECT i
          |""".stripMargin
      )
      checkAnswer(spark.table("t2"), Seq(Row(1), Row(2), Row(3)))
      checkAnswer(spark.table("t3"), Seq(Row(1), Row(2), Row(3)))

      val commandResults = df.queryExecution.executedPlan.collect {
        case c: CommandResultExec => c
      }
      assert(commandResults.size == 1)

      val reusedExchanges = collect(commandResults.head.commandPhysicalPlan) {
        case r: ReusedExchangeExec => r
      }
      assert(reusedExchanges.size == 1)
    }
  }

  // Creates t1 = (1), (2), t2 = (3) and an empty t3 for the multi-insert read-after-write tests.
  protected def withMultiInsertTables(f: => Unit): Unit = {
    withTable("t1", "t2", "t3") {
      Seq("t1", "t2", "t3").foreach(createTable(_, Seq("i"), Seq("int")))
      sql("INSERT INTO t1 VALUES (1), (2)")
      sql("INSERT INTO t2 VALUES (3)")
      f
    }
  }

  // The clauses of a multi-insert run one after another, so a clause reading `t1` after an earlier
  // clause wrote it can see that write. Such a statement must fail before any clause runs.
  protected def checkMultiInsertReadsEarlierTarget(
      query: String,
      readingClause: Int,
      writingClause: Int): Unit = {
    checkMultiInsertReadAfterWriteError(query, "t1", readingClause, writingClause)
    checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
    checkAnswer(spark.table("t2"), Row(3))
    checkAnswer(spark.table("t3"), Nil)
  }

  // Checks that `query` fails before any clause runs, as its clause `readingClause` reads `table`
  // after the earlier clause `writingClause` writes it.
  protected def checkMultiInsertReadAfterWriteError(
      query: String,
      table: String,
      readingClause: Int,
      writingClause: Int): Unit = {
    checkError(
      exception = intercept[AnalysisException](sql(query)),
      condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
      sqlState = Some("42809"),
      parameters = Map(
        "relation" -> s".*`$table`",
        "readingClause" -> readingClause.toString,
        "writingClause" -> writingClause.toString),
      matchPVals = true)
  }

  test("multi-insert rejects a clause that reads the source an earlier clause appends to") {
    withMultiInsertTables {
      checkMultiInsertReadsEarlierTarget(
        "FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i",
        readingClause = 2,
        writingClause = 1)
    }
  }

  test("multi-insert rejects a clause whose subquery reads a table an earlier clause writes") {
    withMultiInsertTables {
      checkMultiInsertReadsEarlierTarget(
        "FROM t2 INSERT INTO t1 SELECT i " +
          "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM t1)",
        readingClause = 2,
        writingClause = 1)
    }
  }

  test("multi-insert rejects a clause that reads an earlier clause's target through a view") {
    withMultiInsertTables {
      withTempView("v") {
        sql("CREATE TEMPORARY VIEW v AS SELECT i FROM t1")
        // The first clause writes t3, which the third clause writes again without reading it.
        checkMultiInsertReadsEarlierTarget(
          "FROM t2 INSERT INTO t3 SELECT i INSERT INTO t1 SELECT i " +
            "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM v)",
          readingClause = 3,
          writingClause = 2)
      }
    }
  }

  test("multi-insert rejects a clause that reads an earlier clause's target through a CTE") {
    withMultiInsertTables {
      // Each clause references the recursive CTE, whose definition reads t1 in its anchor.
      checkMultiInsertReadsEarlierTarget(
        """WITH RECURSIVE r(i) AS (SELECT i FROM t1 UNION ALL SELECT i + 10 FROM r WHERE i < 10)
          |FROM r
          |INSERT INTO t1 SELECT i
          |INSERT INTO t3 SELECT i
          |""".stripMargin,
        readingClause = 2,
        writingClause = 1)
    }
  }

  test("multi-insert rejects a clause that reads an earlier clause's target through a CTE of a " +
      "WITH clause without RECURSIVE") {
    withMultiInsertTables {
      // Without RECURSIVE, the analyzer puts the query of the CTE into each clause that reads it.
      checkMultiInsertReadsEarlierTarget(
        "WITH c AS (SELECT i FROM t1) FROM t2 INSERT INTO t1 SELECT i " +
          "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM c)",
        readingClause = 2,
        writingClause = 1)
    }
  }

  // The second clause reads the view v after the first clause appends to t1.
  private val multiInsertReadingView =
    "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM v)"

  // Checks that the analyzed plan of `query`, which the check sees, holds a CTE definition that no
  // CTE reference of the plan references, and whose body reads t1, directly or through the CTEs
  // that it references. The legacy conf keeps the check from failing the analysis.
  private def checkHasUnreferencedCteThatReadsT1(query: String): Unit = {
    val plan = withSQLConf(SQLConf.LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE.key -> "true") {
      spark.sessionState.executePlan(
        spark.sessionState.sqlParser.parsePlan(query), CommandExecutionMode.SKIP).analyzed
    }
    val cteDefs = plan.collectWithSubqueries { case cteDef: CTERelationDef => cteDef }
    val referencedIds = plan.collectWithSubqueries { case ref: CTERelationRef => ref.cteId }.toSet
    // The relation that reads t1 depends on the format of the suite.
    def readsT1(p: LogicalPlan): Boolean = p.collectFirstWithSubqueries {
      case r: CTERelationRef if cteDefs.exists(d => d.id == r.cteId && readsT1(d.child)) => true
      case l: LogicalRelation if l.catalogTable.exists(_.identifier.table == "t1") => true
      case h: HiveTableRelation if h.tableMeta.identifier.table == "t1" => true
      case v2: DataSourceV2Relation if v2.identifier.exists(_.name() == "t1") => true
    }.isDefined
    assert(cteDefs.exists(d => !referencedIds.contains(d.id) && readsT1(d.child)), plan.treeString)
  }

  // Checks that the second clause of `multiInsertReadingView` can read the view `viewQuery`, whose
  // CTE that nothing references reads t1: Spark drops that CTE without running it.
  private def checkReadsViewWithUnreferencedCte(viewQuery: String): Unit = {
    withMultiInsertTables {
      withTempView("v") {
        sql(s"CREATE TEMPORARY VIEW v AS $viewQuery")
        // The analyzer resolves the query of a view on its own, so the CTEs of the view stay
        // definitions and references in the plan of the statement.
        checkHasUnreferencedCteThatReadsT1(multiInsertReadingView)
        val optimized = sql("SELECT * FROM v").queryExecution.optimizedPlan
        assert(optimized.collectWithSubqueries { case d: CTERelationDef => d }.isEmpty,
          optimized.treeString)
        sql(multiInsertReadingView)
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(2), Row(3)))
        checkAnswer(spark.table("t2"), Row(3))
        checkAnswer(spark.table("t3"), Row(3))
      }
    }
  }

  test("multi-insert allows a clause to read a view with a CTE that nothing references and that " +
      "reads a table an earlier clause writes") {
    checkReadsViewWithUnreferencedCte("WITH unused AS (SELECT i FROM t1) SELECT i FROM t2")
  }

  test("multi-insert allows a clause to read a view with a CTE that nothing references and that " +
      "reads through another CTE a table an earlier clause writes") {
    // The only reference to a is in the CTE that nothing references, so Spark drops a too.
    checkReadsViewWithUnreferencedCte(
      "WITH a AS (SELECT i FROM t1), unused AS (SELECT i FROM a) SELECT i FROM t2")
  }

  test("multi-insert allows a clause whose subquery has a CTE that nothing references and that " +
      "reads a table an earlier clause writes") {
    withMultiInsertTables {
      // The analyzer substitutes the CTEs of a subquery on their own, so the CTE of the subquery
      // stays a definition in the plan of the statement.
      val query = "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i " +
        "WHERE EXISTS (WITH unused AS (SELECT i FROM t1) SELECT 1 FROM t2)"
      checkHasUnreferencedCteThatReadsT1(query)
      sql(query)
      checkAnswer(spark.table("t1"), Seq(Row(1), Row(2), Row(3)))
      checkAnswer(spark.table("t2"), Row(3))
      checkAnswer(spark.table("t3"), Row(3))
    }
  }

  test("multi-insert rejects a clause that reads an earlier clause's target through a CTE of a " +
      "view") {
    withMultiInsertTables {
      withTempView("v") {
        sql("CREATE TEMPORARY VIEW v AS WITH used AS (SELECT i FROM t1) SELECT i FROM used")
        checkMultiInsertReadsEarlierTarget(
          multiInsertReadingView,
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  // Creates s with the rows `sRows`, ta = (1), tb = (2), empty y and z, and the cached temporary
  // views a = `WITH x AS (SELECT i FROM ta) SELECT i FROM x` and b = `bQuery`, a query of tb.
  // CACHE TABLE ... AS WITH stores the analyzed plan of its view if
  // spark.sql.legacy.storeAnalyzedPlanForView is true, and the CTE ids of that plan start from 0.
  // Checks that the stored plans of a and b have the CTE ids `cteIds`.
  private def withCachedViewsWithCtes(
      sRows: String,
      bQuery: String,
      cteIds: Seq[Seq[Long]])(f: => Unit): Unit = {
    withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> "true") {
      withTable("s", "y", "z", "ta", "tb") {
        Seq("s", "y", "z", "ta", "tb").foreach(createTable(_, Seq("i"), Seq("int")))
        sql(s"INSERT INTO s VALUES $sRows")
        sql("INSERT INTO ta VALUES (1)")
        sql("INSERT INTO tb VALUES (2)")
        withTempView("a", "b") {
          sql("CACHE TABLE a AS WITH x AS (SELECT i FROM ta) SELECT i FROM x")
          sql(s"CACHE TABLE b AS $bQuery")
          val storedCteIds = Seq("a", "b").map { view =>
            spark.sessionState.catalog.getRawTempView(view).flatMap(_.plan).toSeq
              .flatMap(_.collectWithSubqueries { case cteDef: CTERelationDef => cteDef.id })
          }
          assert(storedCteIds == cteIds, storedCteIds)
          f
        }
      }
    }
  }

  // Creates s = (1) and the views a over ta and b over tb, whose stored plans each have one CTE,
  // with the same id.
  private def withViewsWhoseCtesHaveTheSameId(f: => Unit): Unit = withCachedViewsWithCtes(
    sRows = "(1)",
    bQuery = "WITH x AS (SELECT i FROM tb) SELECT i FROM x",
    cteIds = Seq(Seq(0L), Seq(0L)))(f)

  // Creates s = (1), (2) and the views a over ta and b over tb. The stored plan of a has one CTE,
  // with the id 0. That of b has two CTEs in one WITH clause: x over tb, with the id 0, and w over
  // x, with the id 1.
  private def withViewsWhoseCtesShareOneId(f: => Unit): Unit = withCachedViewsWithCtes(
    sRows = "(1), (2)",
    bQuery = "WITH x AS (SELECT i FROM tb), w AS (SELECT i FROM x) SELECT i FROM w",
    cteIds = Seq(Seq(0L), Seq(0L, 1L)))(f)

  test("multi-insert rejects a clause that reads a view whose CTE has the id of the CTE of " +
      "another view that reads an earlier clause's target") {
    withViewsWhoseCtesHaveTheSameId {
      // At run time, Spark gives the CTE reference of b the body of the CTE of a, so the second
      // clause reads ta and, depending on the plan, can read it after the first clause wrote it.
      checkMultiInsertReadAfterWriteError(
        """WITH RECURSIVE c AS (SELECT i FROM a)
          |FROM s
          |INSERT INTO ta SELECT i
          |INSERT INTO z SELECT i WHERE i IN (SELECT i FROM b)
          |""".stripMargin,
        table = "ta",
        readingClause = 2,
        writingClause = 1)
      checkAnswer(spark.table("ta"), Row(1))
      checkAnswer(spark.table("z"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads through a CTE a view whose CTE has the id of " +
      "the CTE of another view that reads an earlier clause's target") {
    withViewsWhoseCtesHaveTheSameId {
      // The third clause reads b through c. The CTE of b has the id of the CTE of a, which reads
      // ta, so the check counts the third clause as a read of ta, which the second clause writes.
      checkMultiInsertReadAfterWriteError(
        """WITH RECURSIVE c AS (SELECT i FROM b)
          |FROM s
          |INSERT INTO y SELECT i WHERE EXISTS (SELECT 1 FROM a)
          |INSERT INTO ta SELECT i
          |INSERT INTO z SELECT i WHERE EXISTS (SELECT 1 FROM c)
          |""".stripMargin,
        table = "ta",
        readingClause = 3,
        writingClause = 2)
      checkAnswer(spark.table("y"), Nil)
      checkAnswer(spark.table("ta"), Row(1))
      checkAnswer(spark.table("z"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads an earlier clause's target through a view " +
      "when another view has a CTE with the same id") {
    withViewsWhoseCtesHaveTheSameId {
      checkMultiInsertReadAfterWriteError(
        "FROM s INSERT INTO tb SELECT i WHERE EXISTS (SELECT 1 FROM a) " +
          "INSERT INTO z SELECT i WHERE EXISTS (SELECT 1 FROM b)",
        table = "tb",
        readingClause = 2,
        writingClause = 1)
      checkAnswer(spark.table("tb"), Row(2))
      checkAnswer(spark.table("z"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads an earlier clause's target through a CTE of a " +
      "WITH RECURSIVE clause that reads a view when another view has a CTE with the same id") {
    withViewsWhoseCtesHaveTheSameId {
      checkMultiInsertReadAfterWriteError(
        """WITH RECURSIVE c AS (SELECT i FROM b)
          |FROM s
          |INSERT INTO tb SELECT i WHERE EXISTS (SELECT 1 FROM a)
          |INSERT INTO z SELECT i WHERE EXISTS (SELECT 1 FROM c)
          |""".stripMargin,
        table = "tb",
        readingClause = 2,
        writingClause = 1)
      checkAnswer(spark.table("tb"), Row(2))
      checkAnswer(spark.table("z"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads a view whose CTE has the id of one of the CTEs " +
      "of another view that reads an earlier clause's target") {
    withViewsWhoseCtesShareOneId {
      // The second clause references the CTE of a, whose id 0 is also the id of the CTE of b over
      // tb, so it reads every definition of that id, also the one over tb, which the first clause
      // writes. A check that reads only the first definition of an id that it visits, that of a,
      // would not reject the statement: the third clause, which reads b, also reaches the CTE of
      // b over tb only through a reference to the id 0.
      checkMultiInsertReadAfterWriteError(
        "FROM s INSERT INTO tb SELECT i " +
          "INSERT INTO z SELECT i WHERE i IN (SELECT i FROM a) " +
          "INSERT INTO y SELECT i WHERE i IN (SELECT i FROM b)",
        table = "tb",
        readingClause = 2,
        writingClause = 1)
      checkAnswer(spark.table("s"), Seq(Row(1), Row(2)))
      checkAnswer(spark.table("ta"), Row(1))
      checkAnswer(spark.table("tb"), Row(2))
      checkAnswer(spark.table("y"), Nil)
      checkAnswer(spark.table("z"), Nil)
    }
  }

  test("multi-insert rejects a clause whose scalar subquery reads a table an earlier clause " +
      "writes") {
    withMultiInsertTables {
      checkMultiInsertReadsEarlierTarget(
        "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i + (SELECT max(i) FROM t1)",
        readingClause = 2,
        writingClause = 1)
    }
  }

  test("multi-insert rejects a clause that reads an earlier clause's target when EXECUTE " +
      "IMMEDIATE runs it") {
    withMultiInsertTables {
      // EXECUTE IMMEDIATE checks the analysis of the statement before it runs it.
      checkMultiInsertReadsEarlierTarget(
        "EXECUTE IMMEDIATE 'FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i'",
        readingClause = 2,
        writingClause = 1)
    }
  }

  test("multi-insert rejects a clause that reads a table an earlier dynamic overwrite writes") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
      withTable("p", "snap") {
        createTable("p", Seq("id", "d"), Seq("int", "string"), Seq("d"))
        createTable("snap", Seq("id", "d"), Seq("int", "string"))
        sql("INSERT INTO p VALUES (1, 'a'), (2, 'b')")
        checkError(
          exception = intercept[AnalysisException] {
            sql("FROM p INSERT OVERWRITE TABLE p PARTITION (d) SELECT id * 10, d " +
              "INSERT INTO snap SELECT id, d")
          },
          condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
          sqlState = Some("42809"),
          parameters = Map(
            "relation" -> ".*`p`",
            "readingClause" -> "2",
            "writingClause" -> "1"),
          matchPVals = true)
        checkAnswer(spark.table("p"), Seq(Row(1, "a"), Row(2, "b")))
        checkAnswer(spark.table("snap"), Nil)
      }
    }
  }

  test("multi-insert names the first of the earlier clauses that write the table a clause reads") {
    withMultiInsertTables {
      checkMultiInsertReadsEarlierTarget(
        "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t1 SELECT i + 1 " +
          "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM t1)",
        readingClause = 3,
        writingClause = 1)
    }
  }

  test("multi-insert names the earliest of the clauses that write the tables a clause reads, " +
      "whichever of the tables the clause reads first") {
    withMultiInsertTables {
      withTable("t4") {
        createTable("t4", Seq("i"), Seq("int"))
        // The third clause reads t1, which the second clause writes, before t3, which the first
        // clause writes.
        checkMultiInsertReadAfterWriteError(
          "FROM t2 INSERT INTO t3 SELECT i INSERT INTO t1 SELECT i INSERT INTO t4 SELECT i " +
            "WHERE i NOT IN (SELECT i FROM t1) AND i NOT IN (SELECT i FROM t3)",
          table = "t3",
          readingClause = 3,
          writingClause = 1)
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
        checkAnswer(spark.table("t2"), Row(3))
        checkAnswer(spark.table("t3"), Nil)
        checkAnswer(spark.table("t4"), Nil)
      }
    }
  }

  test("multi-insert rejects a clause that reads and writes a table that an earlier clause " +
      "writes") {
    withMultiInsertTables {
      // The second clause writes t1 itself, but it reads t1 after the first clause appended to it.
      // The first clause appends: a static INSERT OVERWRITE of a file source table whose query
      // reads the table fails with UNSUPPORTED_OVERWRITE.TABLE before the check runs.
      checkMultiInsertReadsEarlierTarget(
        "FROM t1 INSERT INTO t1 SELECT i WHERE i > 1 INSERT INTO t1 SELECT i",
        readingClause = 2,
        writingClause = 1)
    }
  }

  test("multi-insert allows a clause to read a table that only a later clause writes") {
    withMultiInsertTables {
      sql("FROM t1 INSERT INTO t3 SELECT i INSERT INTO t1 SELECT i + 10")
      checkAnswer(spark.table("t3"), Seq(Row(1), Row(2)))
      checkAnswer(spark.table("t1"), Seq(Row(1), Row(2), Row(11), Row(12)))
    }
  }

  test("multi-insert allows several clauses to write the same table") {
    withMultiInsertTables {
      sql("FROM t1 INSERT INTO t3 SELECT i WHERE i < 2 INSERT INTO t3 SELECT i * 10 WHERE i >= 2")
      checkAnswer(spark.table("t3"), Seq(Row(1), Row(20)))
    }
  }

  test("multi-insert allows a clause to read the result of a command whose query reads a table " +
      "an earlier clause writes") {
    withMultiInsertTables {
      withTempView("m") {
        // The plan of the DataFrame of an INSERT is its result, which holds the rows that the
        // INSERT returned when it ran. It also holds the plan of the INSERT, which reads t1, but
        // only to display it for EXPLAIN. The rows depend on the format, so the clause counts
        // them.
        val m = sql("INSERT INTO t3 SELECT i FROM t1")
        assert(m.queryExecution.commandExecuted.isInstanceOf[CommandResult])
        val resultRows = m.collect().length
        m.createOrReplaceTempView("m")
        assert(spark.table("m").queryExecution.analyzed.exists(_.isInstanceOf[CommandResult]))
        sql("FROM t2 INSERT INTO t1 SELECT i " +
          "INSERT INTO t3 SELECT i + CAST((SELECT count(*) FROM m) AS INT)")
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(2), Row(3)))
        checkAnswer(spark.table("t3"), Seq(Row(1), Row(2), Row(3 + resultRows)))
      }
    }
  }

  test("multi-insert does not relate a read of a DataFrame that Spark builds from an RDD to an " +
      "earlier write") {
    withMultiInsertTables {
      withTempView("rdd_rows", "rdd_products", "rdd_checkpoint") {
        val t1 = spark.table("t1")
        spark.createDataFrame(t1.rdd, t1.schema).createOrReplaceTempView("rdd_rows")
        spark.createDataFrame(t1.rdd.map(row => Tuple1(row.getInt(0)))).toDF("i")
          .createOrReplaceTempView("rdd_products")
        spark.table("t1").localCheckpoint(eager = false).createOrReplaceTempView("rdd_checkpoint")
        Seq(
          "rdd_rows" -> classOf[LogicalRDD],
          "rdd_products" -> classOf[ExternalRDD[_]],
          "rdd_checkpoint" -> classOf[LogicalRDD]).foreach { case (view, rddNode) =>
          // The view reads t1 only through the RDD, so no relation of the plan gives it a key.
          val analyzed = spark.table(view).queryExecution.analyzed
          val nodes = analyzed.collectWithSubqueries { case p => p }
          assert(nodes.exists(rddNode.isInstance), analyzed.treeString)
          assert(!nodes.exists {
            case _: LogicalRelation | _: HiveTableRelation | _: DataSourceV2Relation |
                 _: ExternalLookupRelation => true
            case _ => false
          }, analyzed.treeString)
          // The check gives the read of the view no key, as the RDD names neither a table nor a
          // location, so it does not relate the read to the write of t1, as the migration guide
          // says. Only the analysis is checked, as what such a statement reads depends on when the
          // RDD lists the data. The scan of a Hive text table lists its files in the first job that
          // runs it, so when the first clause reads the RDD and overwrites the table, a later
          // clause that reads the RDD fails for a file that the overwrite removed, or, if
          // spark.sql.files.ignoreMissingFiles was true when the RDD was built, reads no rows.
          spark.sessionState.executePlan(
            spark.sessionState.sqlParser.parsePlan(
              s"FROM $view INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i"),
            CommandExecutionMode.SKIP).assertAnalyzed()
        }
        // The same statement over t1 itself is rejected.
        checkMultiInsertReadsEarlierTarget(
          "FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i",
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  test("multi-insert runs a clause that reads an earlier clause's target under the legacy conf") {
    withSQLConf(SQLConf.LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE.key -> "true") {
      withMultiInsertTables {
        // The second clause reads t1 after the first clause appended to it, as it did before the
        // check was added, so the contents of t3 are not checked.
        sql("FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i")
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(1), Row(2), Row(2)))
      }
    }
  }

  test("SPARK-50340: unwrap UDT before insertion") {
    withTempView("v") {
      Seq((1, MyInt(2))).toDF("c1", "c2").createTempView("v")

      withTable("t") {
        createTable("t", Seq("c1", "c2"), Seq("int", "int"))
        sql("INSERT INTO t SELECT * FROM v")
        checkAnswer(spark.table("t"), Row(1, 2))
      }

      // can upcast UDT input
      withTable("t") {
        createTable("t", Seq("c1", "c2"), Seq("int", "long"))
        sql("INSERT INTO t SELECT * FROM v")
        checkAnswer(spark.table("t"), Row(1, 2L))
      }

      // Array of UDT
      withTable("t") {
        createTable("t", Seq("c1", "c2"), Seq("int", "array<int>"))
        sql("INSERT INTO t SELECT c1, array(c2) FROM v")
        checkAnswer(spark.table("t"), Row(1, Seq(2)))
      }

      // Map of UDT
      withTable("t") {
        createTable("t", Seq("c1", "c2"), Seq("int", "map<int, int>"))
        sql("INSERT INTO t SELECT c1, map(c2, c2) FROM v")
        checkAnswer(spark.table("t"), Row(1, Map(2 -> 2)))
      }

      // Struct of UDT
      withTable("t") {
        createTable("t", Seq("c1", "c2"), Seq("int", "struct<f1 int, f2 int>"))
        sql("INSERT INTO t SELECT c1, struct(c2 as f1, c2 as f2) FROM v")
        checkAnswer(spark.table("t"), Row(1, Row(2, 2)))
      }
    }
  }

  test("SPARK-58816: insert with column list resolves structs inside arrays positionally") {
    withTable("t") {
      createTable("t", Seq("arr"), Seq("ARRAY<STRUCT<x: INT, y: INT>>"))
      // Source has fields in (y, x) order; target expects (x, y).
      // Positional resolution must rename y->x and x->y so the cast maps by position.
      sql("INSERT INTO t (arr) SELECT array(named_struct('y', 20, 'x', 10))")
      checkAnswer(spark.table("t"), Row(Seq(Row(20, 10))))

      // Contrast: INSERT BY NAME must continue to resolve by name, giving {x:10, y:20}.
      sql("INSERT INTO t BY NAME SELECT array(named_struct('y', 20, 'x', 10)) AS arr")
      checkAnswer(spark.table("t"), Seq(Row(Seq(Row(20, 10))), Row(Seq(Row(10, 20)))))
    }
  }

  test("SPARK-58816: insert with column list resolves structs inside maps positionally") {
    withTable("t") {
      // Map value: MAP<STRING, STRUCT<x: INT, y: INT>>
      createTable("t", Seq("m"), Seq("MAP<STRING, STRUCT<x: INT, y: INT>>"))
      sql("INSERT INTO t (m) SELECT map('k', named_struct('y', 20, 'x', 10))")
      checkAnswer(spark.table("t"), Row(Map("k" -> Row(20, 10))))
    }
    // Map key: MAP<STRUCT<x: INT, y: INT>, STRING> -- exercises the key recursion branch.
    withTable("t") {
      createTable("t", Seq("m"), Seq("MAP<STRUCT<x: INT, y: INT>, STRING>"))
      sql("INSERT INTO t (m) SELECT map(named_struct('y', 20, 'x', 10), 'v')")
      checkAnswer(spark.table("t"), Row(Map(Row(20, 10) -> "v")))
    }
  }

  test("SPARK-59538: flag-off preserves equal-arity positional resolution") {
    withSQLConf(
        SQLConf.INSERT_COLUMN_LIST_DIFFERENT_ARITY_STRUCTS_RESOLVE_BY_POSITION.key -> "false") {
      withTable("t") {
        createTable(
          "t",
          Seq("s", "arr", "m", "nested"),
          Seq(
            "STRUCT<x: INT, y: INT>",
            "ARRAY<STRUCT<x: INT, y: INT>>",
            "MAP<STRING, STRUCT<x: INT, y: INT>>",
            "STRUCT<arr: ARRAY<STRUCT<x: INT, y: INT>>>"))
        sql(
          """INSERT INTO t (s, arr, m, nested)
            |SELECT
            |  named_struct('y', 20, 'x', 10),
            |  array(named_struct('y', 20, 'x', 10)),
            |  map('k', named_struct('y', 20, 'x', 10)),
            |  named_struct('arr', array(named_struct('y', 20, 'x', 10)))
            |""".stripMargin)
        checkAnswer(
          spark.table("t"),
          Row(
            Row(20, 10),
            Seq(Row(20, 10)),
            Map("k" -> Row(20, 10)),
            Row(Seq(Row(20, 10)))))
      }
    }
  }

  test("SPARK-58816: insert with column list resolves structs positionally at all nesting levels") {
    // All three nesting modes must behave identically: direct struct, array-of-struct,
    // map-of-struct.  Source fields are (y, x); target fields are (x, y).
    // Positional resolution writes y->x slot and x->y slot for each case.
    withTable("t") {
      createTable(
        "t",
        Seq("s", "arr", "m"),
        Seq(
          "STRUCT<x: INT, y: INT>",
          "ARRAY<STRUCT<x: INT, y: INT>>",
          "MAP<STRING, STRUCT<x: INT, y: INT>>"))
      sql(
        """INSERT INTO t (s, arr, m)
          |SELECT
          |  named_struct('y', 20, 'x', 10),
          |  array(named_struct('y', 20, 'x', 10)),
          |  map('k', named_struct('y', 20, 'x', 10))
          |""".stripMargin)
      // After positional resolution: first field slot gets 20, second gets 10 in all three cases.
      checkAnswer(
        spark.table("t"),
        Row(Row(20, 10), Seq(Row(20, 10)), Map("k" -> Row(20, 10))))
    }
    // Deep mixed nesting: ARRAY<STRUCT<nested: ARRAY<STRUCT<x: INT, y: INT>>>>.
    // Two recursive transitions (Array->Struct->Array->Struct) must all be renamed positionally.
    withTable("t") {
      createTable(
        "t", Seq("col"),
        Seq("ARRAY<STRUCT<nested: ARRAY<STRUCT<x: INT, y: INT>>>>"))
      sql(
        """INSERT INTO t (col)
          |SELECT array(named_struct(
          |  'nested', array(named_struct('y', 20, 'x', 10))))""".stripMargin)
      checkAnswer(spark.table("t"), Row(Seq(Row(Seq(Row(20, 10))))))
    }
  }
}

@SQLUserDefinedType(udt = classOf[MyIntUDT])
private case class MyInt(i: Int)

private class MyIntUDT extends UserDefinedType[MyInt] {
  override def sqlType: DataType = IntegerType
  override def serialize(obj: MyInt): Any = obj.i
  override def deserialize(datum: Any): MyInt = MyInt(datum.asInstanceOf[Int])
  override def userClass: Class[MyInt] = classOf[MyInt]
}

class FileSourceSQLInsertTestSuite extends SQLInsertTestSuite with SharedSparkSession {

  override def format: String = "parquet"

  override def checkV1AndV2Error(
      exception: SparkThrowable,
      v1ErrorClass: String,
      v2ErrorClass: String,
      v1Parameters: Map[String, String],
      v2Parameters: Map[String, String]): Unit = {
    checkError(exception = exception, sqlState = None, condition = v1ErrorClass,
      parameters = v1Parameters)
  }

  override protected def sparkConf: SparkConf = {
    super.sparkConf.set(SQLConf.USE_V1_SOURCE_LIST, format)
  }

  test("multi-insert rejects a clause that reads by path a table an earlier clause writes") {
    withMultiInsertTables {
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1")).location
      checkMultiInsertReadsEarlierTarget(
        "FROM t2 INSERT INTO t1 SELECT i " +
          s"INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM parquet.`$location`)",
        readingClause = 2,
        writingClause = 1)
    }
  }

  // Runs `f` with a temporary view pv2 over a DataFrame read of the location of t1 that Spark
  // plans as a DSv2 file source scan, which has no catalog and no identifier.
  private def withDsv2FileView(f: => Unit): Unit = {
    val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1")).location
    withTempView("pv2") {
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
        spark.read.parquet(location.toString).createOrReplaceTempView("pv2")
      }
      val relations = spark.table("pv2").queryExecution.analyzed.collect {
        case r: DataSourceV2Relation => r
      }
      assert(relations.length == 1, relations)
      assert(relations.head.catalog.isEmpty)
      assert(relations.head.identifier.isEmpty)
      assert(relations.head.table.isInstanceOf[FileTable], relations.head.table)
      f
    }
  }

  test("multi-insert rejects a clause that reads by path through a DSv2 file source scan a " +
      "table an earlier clause overwrites") {
    withMultiInsertTables {
      withDsv2FileView {
        checkMultiInsertReadsEarlierTarget(
          "FROM t2 s INSERT OVERWRITE TABLE t1 SELECT s.i " +
            "INSERT INTO t3 SELECT s.i WHERE EXISTS (SELECT 1 FROM pv2 p WHERE p.i + 2 = s.i)",
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  test("multi-insert rejects a clause that reads by path through a DSv2 file source scan a " +
      "table an earlier clause appends to") {
    withMultiInsertTables {
      withDsv2FileView {
        // Without the check, the statement gives t3 = (3), the answer at the start of the
        // statement, but the check compares tables, not the data that a scan sees.
        checkMultiInsertReadsEarlierTarget(
          "FROM t2 s INSERT INTO t1 SELECT s.i " +
            "INSERT INTO t3 SELECT s.i WHERE s.i NOT IN (SELECT i FROM pv2)",
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  test("multi-insert rejects a clause that reads a DSv2 file source view that an earlier clause " +
      "inserts into") {
    withMultiInsertTables {
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1")).location
      withDsv2FileView {
        checkError(
          exception = intercept[AnalysisException] {
            sql("FROM t2 INSERT INTO pv2 SELECT i " +
              "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM pv2)")
          },
          condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
          sqlState = Some("42809"),
          // An INSERT into pv2 falls back to a file source insert through the file index of pv2,
          // without a table, which names its target by its output path, the location of t1.
          parameters = Map(
            "relation" -> new Path(location).toString,
            "readingClause" -> "2",
            "writingClause" -> "1"))
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
        checkAnswer(spark.table("t2"), Row(3))
        checkAnswer(spark.table("t3"), Nil)
      }
    }
  }

  // Runs `f` with t1, t2 and t3 of withMultiInsertTables and a catalog ftcat whose table ns.ft is
  // a DSv2 file source table over the location of t1, which has a catalog and an identifier.
  private def withParquetPathCatalog(f: => Unit): Unit = {
    withMultiInsertTables {
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1")).location
      try {
        withSQLConf(
            "spark.sql.catalog.ftcat" -> classOf[ParquetPathCatalog].getName,
            "spark.sql.catalog.ftcat.path" -> location.toString) {
          val relations = spark.table("ftcat.ns.ft").queryExecution.analyzed.collect {
            case r: DataSourceV2Relation => r
          }
          assert(relations.length == 1, relations)
          assert(relations.head.catalog.isDefined)
          assert(relations.head.identifier.isDefined)
          relations.head.table match {
            case fileTable: FileTable =>
              assert(fileTable.fileIndex.rootPaths == Seq(new Path(location)))
            case other => fail(s"ftcat.ns.ft is not a FileTable: $other")
          }
          f
        }
      } finally {
        // The catalog keeps the path that it was created with.
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  test("multi-insert rejects a clause that reads a catalog's DSv2 file source table that an " +
      "earlier clause overwrites") {
    withParquetPathCatalog {
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1")).location
      checkError(
        exception = intercept[AnalysisException] {
          sql("FROM t2 s INSERT OVERWRITE TABLE ftcat.ns.ft SELECT s.i " +
            "INSERT INTO t3 SELECT s.i " +
            "WHERE EXISTS (SELECT 1 FROM ftcat.ns.ft p WHERE p.i + 2 = s.i)")
        },
        condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
        sqlState = Some("42809"),
        // An INSERT into ftcat.ns.ft falls back to a file source insert without a table, which
        // names its target by its output path, the location of t1.
        parameters = Map(
          "relation" -> new Path(location).toString,
          "readingClause" -> "2",
          "writingClause" -> "1"))
      checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
      checkAnswer(spark.table("t2"), Row(3))
      checkAnswer(spark.table("t3"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads a catalog's DSv2 file source table that an " +
      "earlier clause appends to") {
    withParquetPathCatalog {
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1")).location
      // Without the check, the statement gives t3 = (3), the answer at the start of the
      // statement, but the check compares tables, not the data that a scan sees.
      checkError(
        exception = intercept[AnalysisException] {
          sql("FROM t2 s INSERT INTO ftcat.ns.ft SELECT s.i " +
            "INSERT INTO t3 SELECT s.i WHERE s.i NOT IN (SELECT i FROM ftcat.ns.ft)")
        },
        condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
        sqlState = Some("42809"),
        parameters = Map(
          "relation" -> new Path(location).toString,
          "readingClause" -> "2",
          "writingClause" -> "1"))
      checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
      checkAnswer(spark.table("t2"), Row(3))
      checkAnswer(spark.table("t3"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads through a catalog's DSv2 file source table a " +
      "table an earlier clause overwrites") {
    withParquetPathCatalog {
      checkMultiInsertReadsEarlierTarget(
        "FROM t2 s INSERT OVERWRITE TABLE t1 SELECT s.i " +
          "INSERT INTO t3 SELECT s.i " +
          "WHERE EXISTS (SELECT 1 FROM ftcat.ns.ft p WHERE p.i + 2 = s.i)",
        readingClause = 2,
        writingClause = 1)
    }
  }

  test("multi-insert rejects a clause that reads an earlier clause's target through a " +
      "persistent view") {
    withMultiInsertTables {
      withView("pv") {
        sql("CREATE VIEW pv AS SELECT i FROM t1")
        checkMultiInsertReadsEarlierTarget(
          "FROM t2 INSERT INTO t1 SELECT i " +
            "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM pv)",
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  // An INSERT into a relation of a V1 source that is not a file source plans an
  // InsertIntoDataSourceCommand, and INSERT OVERWRITE DIRECTORY with a data source plans an
  // InsertIntoDataSourceDirCommand. Both hold their query outside of their children. A DSv2
  // insert cannot share a multi-insert with them, as its output has other columns.
  private def withInsertableSink(f: => Unit): Unit = {
    withTempView("sink") {
      sql(s"CREATE TEMPORARY VIEW sink (i INT) USING ${classOf[SimpleInsertSource].getName}")
      f
    }
  }

  test("multi-insert rejects an insertable relation clause that reads an earlier clause's target") {
    withMultiInsertTables {
      withInsertableSink {
        checkMultiInsertReadsEarlierTarget(
          "FROM t1 INSERT INTO t1 SELECT i INSERT INTO sink SELECT i",
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  test("multi-insert rejects a directory clause that reads an earlier clause's target") {
    withMultiInsertTables {
      withTempPath { dir =>
        checkMultiInsertReadsEarlierTarget(
          "FROM t1 INSERT INTO t1 SELECT i " +
            s"INSERT OVERWRITE DIRECTORY '${dir.toURI}' USING parquet SELECT i",
          readingClause = 2,
          writingClause = 1)
        assert(!dir.exists())
      }
    }
  }

  // The second clause, whose query is outside of its children, references the recursive CTE.
  private def recursiveCteMultiInsert(secondClause: String): String =
    s"""WITH RECURSIVE r(i) AS (SELECT i FROM t1 UNION ALL SELECT i + 10 FROM r WHERE i < 10)
       |FROM r
       |INSERT INTO t1 SELECT i
       |$secondClause
       |""".stripMargin

  // With RECURSIVE, the CTEs of a multi-insert stay definitions and references, also a CTE that
  // does not reference itself. CheckAnalysis inlines such a CTE into the first clause, and drops
  // its definition, in the copy of the plan that most checks get. It does not reach the reference
  // in the query of the second clause, which is outside of its children, so in that copy the
  // reference has no body.
  private def recursiveWithMultiInsert(source: String, secondClause: String): String =
    s"""WITH RECURSIVE c AS (SELECT i FROM $source)
       |FROM c
       |INSERT INTO t1 SELECT i
       |$secondClause
       |""".stripMargin

  test("multi-insert rejects an insertable relation clause that reads an earlier clause's target " +
      "through a CTE of a WITH RECURSIVE clause") {
    withMultiInsertTables {
      withInsertableSink {
        checkMultiInsertReadsEarlierTarget(
          recursiveWithMultiInsert("t1", "INSERT INTO sink SELECT i"),
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  test("multi-insert rejects a directory clause that reads an earlier clause's target through a " +
      "CTE of a WITH RECURSIVE clause") {
    withMultiInsertTables {
      withTempPath { dir =>
        checkMultiInsertReadsEarlierTarget(
          recursiveWithMultiInsert(
            "t1", s"INSERT OVERWRITE DIRECTORY '${dir.toURI}' USING parquet SELECT i"),
          readingClause = 2,
          writingClause = 1)
        assert(!dir.exists())
      }
    }
  }

  test("multi-insert rejects an insertable relation clause that reads an earlier clause's target " +
      "through a chain of CTEs of a WITH RECURSIVE clause") {
    withMultiInsertTables {
      withInsertableSink {
        // The second clause references b, whose definition reads t1 only through a.
        checkMultiInsertReadsEarlierTarget(
          """WITH RECURSIVE a AS (SELECT i FROM t1), b AS (SELECT i FROM a)
            |FROM b
            |INSERT INTO t1 SELECT i
            |INSERT INTO sink SELECT i
            |""".stripMargin,
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  test("multi-insert allows an insertable relation clause to read through a CTE of a WITH " +
      "RECURSIVE clause a table that no earlier clause writes") {
    withMultiInsertTables {
      withInsertableSink {
        // Only the analysis is checked. The run fails in the second clause, after the first clause
        // wrote, as the query of the second clause has a CTE reference without its definition
        // when it is planned, with or without this check.
        spark.sessionState.executePlan(
          spark.sessionState.sqlParser.parsePlan(
            recursiveWithMultiInsert("t2", "INSERT INTO sink SELECT i")),
          CommandExecutionMode.SKIP).assertAnalyzed()
      }
    }
  }

  test("multi-insert rejects an insertable relation clause that reads an earlier clause's target " +
      "through a recursive CTE") {
    withMultiInsertTables {
      withInsertableSink {
        checkMultiInsertReadsEarlierTarget(
          recursiveCteMultiInsert("INSERT INTO sink SELECT i"),
          readingClause = 2,
          writingClause = 1)
      }
    }
  }

  test("multi-insert rejects a directory clause that reads an earlier clause's target through " +
      "a recursive CTE") {
    withMultiInsertTables {
      withTempPath { dir =>
        checkMultiInsertReadsEarlierTarget(
          recursiveCteMultiInsert(
            s"INSERT OVERWRITE DIRECTORY '${dir.toURI}' USING parquet SELECT i"),
          readingClause = 2,
          writingClause = 1)
        assert(!dir.exists())
      }
    }
  }

  test("multi-insert names the earliest clause that writes a table a clause reads when the " +
      "clauses write the table under different keys") {
    withMultiInsertTables {
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1")).location
      withTempView("pv") {
        // The first clause writes t1 through pv, which has only the path of t1, and the second
        // clause writes t1 by its name and path. The third clause reads t1 by its name first.
        sql(s"CREATE TEMPORARY VIEW pv USING parquet OPTIONS (path '$location')")
        checkError(
          exception = intercept[AnalysisException] {
            sql("FROM t2 INSERT INTO pv SELECT i INSERT INTO t1 SELECT i " +
              "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM t1)")
          },
          condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
          sqlState = Some("42809"),
          // The first clause names its target by its output path, the location of t1.
          parameters = Map(
            "relation" -> new Path(location).toString,
            "readingClause" -> "3",
            "writingClause" -> "1"))
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
        checkAnswer(spark.table("t2"), Row(3))
        checkAnswer(spark.table("t3"), Nil)
      }
    }
  }

  test("multi-insert rejects a clause that reads a path that an earlier clause writes through a " +
      "view without a table") {
    withMultiInsertTables {
      withTempPath { dir =>
        spark.range(5, 6).selectExpr("CAST(id AS INT) AS i").write.parquet(dir.toURI.toString)
        withTempView("pv") {
          // An INSERT into the view plans an InsertIntoHadoopFsRelationCommand without a table,
          // which names its target by the output path.
          sql(s"CREATE TEMPORARY VIEW pv USING parquet OPTIONS (path '${dir.toURI}')")
          checkError(
            exception = intercept[AnalysisException] {
              sql("FROM t2 INSERT INTO pv SELECT i " +
                "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM pv)")
            },
            condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
            sqlState = Some("42809"),
            parameters = Map(
              "relation" -> new Path(dir.toURI.toString).toString,
              "readingClause" -> "2",
              "writingClause" -> "1"))
          checkAnswer(spark.table("pv"), Row(5))
          checkAnswer(spark.table("t3"), Nil)
        }
      }
    }
  }

  test("multi-insert rejects a clause that reads a file relation that an earlier clause writes " +
      "as an insertable relation") {
    withMultiInsertTables {
      withTempPath { dir =>
        spark.range(1, 3).selectExpr("CAST(id AS INT) AS i").write.parquet(dir.toURI.toString)
        withTempView("v") {
          // An INSERT into v plans an InsertIntoDataSourceCommand, and a read of v plans a file
          // source scan of the same relation.
          sql(s"CREATE TEMPORARY VIEW v USING ${classOf[InsertableFileSource].getName} " +
            s"OPTIONS (path '${dir.toURI}')")
          checkError(
            exception = intercept[AnalysisException] {
              sql("FROM v INSERT INTO v SELECT i INSERT INTO t3 SELECT i")
            },
            condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
            sqlState = Some("42809"),
            // A file source relation without a table is named by its root path.
            parameters = Map(
              "relation" -> new Path(dir.toURI.toString).toString,
              "readingClause" -> "2",
              "writingClause" -> "1"))
          checkAnswer(spark.table("v"), Seq(Row(1), Row(2)))
          checkAnswer(spark.table("t3"), Nil)

          sql("FROM v INSERT INTO t3 SELECT i INSERT INTO v SELECT i")
          checkAnswer(spark.table("t3"), Seq(Row(1), Row(2)))
        }
      }
    }
  }

  test("multi-insert relates a path without a scheme to the same path with a scheme") {
    withMultiInsertTables {
      withTempPath { dir =>
        val path = new Path(dir.getCanonicalPath)
        val qualifiedPath = new Path(dir.getCanonicalFile.toURI.toString)
        spark.range(1, 3).selectExpr("CAST(id AS INT) AS i").write.parquet(qualifiedPath.toString)
        withTempView("v") {
          withTable("t4") {
            // The relation of v has the root path without a scheme. A read by path and the table
            // t4 have the same path with a scheme.
            sql(s"CREATE TEMPORARY VIEW v USING ${classOf[InsertableFileSource].getName} " +
              s"OPTIONS (path '$path')")
            sql(s"CREATE TABLE t4 (i INT) USING parquet LOCATION '$qualifiedPath'")
            checkError(
              exception = intercept[AnalysisException] {
                sql("FROM t2 INSERT INTO v SELECT i INSERT INTO t3 SELECT i " +
                  s"WHERE i NOT IN (SELECT i FROM parquet.`$qualifiedPath`)")
              },
              condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
              sqlState = Some("42809"),
              parameters = Map(
                "relation" -> path.toString,
                "readingClause" -> "2",
                "writingClause" -> "1"))
            checkError(
              exception = intercept[AnalysisException] {
                sql("FROM t2 INSERT INTO t4 SELECT i " +
                  "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM v)")
              },
              condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
              sqlState = Some("42809"),
              parameters = Map(
                "relation" -> "`spark_catalog`.`default`.`t4`",
                "readingClause" -> "2",
                "writingClause" -> "1"))
            checkAnswer(spark.table("v"), Seq(Row(1), Row(2)))
            // t4 holds the files of v, and the second statement did not append to it.
            checkAnswer(spark.table("t4"), Seq(Row(1), Row(2)))
            checkAnswer(spark.table("t3"), Nil)
          }
        }
      }
    }
  }

  test("multi-insert rejects a clause that reads an insertable relation that an earlier clause " +
      "writes") {
    withMultiInsertTables {
      withInsertableSink {
        // The view has no table, so only the relation relates the write to the read. The error
        // names the relation by its class, not by its string.
        checkError(
          exception = intercept[AnalysisException] {
            sql("FROM t2 INSERT INTO sink SELECT i " +
              "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM sink)")
          },
          condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
          sqlState = Some("42809"),
          parameters = Map(
            "relation" -> classOf[SimpleInsert].getName,
            "readingClause" -> "2",
            "writingClause" -> "1"))
        checkAnswer(spark.table("t3"), Nil)
      }
    }
  }

  test("multi-insert names a relation without a table and without a path by its class") {
    withMultiInsertTables {
      withTempView("plain_sink") {
        // The string of the relation is its class name and an object hash.
        sql("CREATE TEMPORARY VIEW plain_sink (i INT) " +
          s"USING ${classOf[PlainInsertableSource].getName}")
        checkError(
          exception = intercept[AnalysisException] {
            sql("FROM t2 INSERT INTO plain_sink SELECT i " +
              "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM plain_sink)")
          },
          condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
          sqlState = Some("42809"),
          parameters = Map(
            "relation" -> "org.apache.spark.sql.sources.PlainInsertableRelation",
            "readingClause" -> "2",
            "writingClause" -> "1"))
        checkAnswer(spark.table("t3"), Nil)
      }
    }
  }

  test("multi-insert rejects a clause that reads a data source table that an earlier insertable " +
      "relation clause writes") {
    withMultiInsertTables {
      withTable("sink_t") {
        sql(s"CREATE TABLE sink_t (i INT) USING ${classOf[SimpleInsertSource].getName}")
        // An INSERT into the table plans an InsertIntoDataSourceCommand of a relation that has
        // the table, which names the target.
        val insert = spark.sessionState.executePlan(
          spark.sessionState.sqlParser.parsePlan("INSERT INTO sink_t SELECT i FROM t2"),
          CommandExecutionMode.SKIP).analyzed
        assert(insert.exists {
          case c: InsertIntoDataSourceCommand => c.logicalRelation.catalogTable.isDefined
          case _ => false
        }, insert.treeString)
        checkError(
          exception = intercept[AnalysisException] {
            sql("FROM t2 INSERT INTO sink_t SELECT i " +
              "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM sink_t)")
          },
          condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
          sqlState = Some("42809"),
          parameters = Map(
            "relation" -> "`spark_catalog`.`default`.`sink_t`",
            "readingClause" -> "2",
            "writingClause" -> "1"))
        checkAnswer(spark.table("t3"), Nil)
      }
    }
  }

  test("multi-insert names an insertable file relation with several paths by its class") {
    withMultiInsertTables {
      withTempPath { dir1 =>
        withTempPath { dir2 =>
          Seq(dir1, dir2).foreach { dir =>
            spark.range(1, 2).selectExpr("CAST(id AS INT) AS i").write.parquet(dir.toURI.toString)
          }
          withTempView("v") {
            // An INSERT into v plans an InsertIntoDataSourceCommand of a file source relation
            // with two root paths, and a read of its second path relates to it by that path.
            sql(s"CREATE TEMPORARY VIEW v USING ${classOf[InsertableFileSource].getName} " +
              s"OPTIONS (paths '${dir1.toURI},${dir2.toURI}')")
            checkError(
              exception = intercept[AnalysisException] {
                sql("FROM t2 INSERT INTO v SELECT i INSERT INTO t3 SELECT i " +
                  s"WHERE i NOT IN (SELECT i FROM parquet.`${dir2.toURI}`)")
              },
              condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
              sqlState = Some("42809"),
              parameters = Map(
                "relation" -> classOf[InsertableFileRelation].getName,
                "readingClause" -> "2",
                "writingClause" -> "1"))
            checkAnswer(spark.table("t3"), Nil)
          }
        }
      }
    }
  }

  test("multi-insert read-after-write error advises reordering the clauses, not splitting them") {
    withMultiInsertTables {
      // The text of the error only: getMessage also has the plan, whose paths, such as those under
      // the warehouse directory, can contain any word.
      val message = intercept[AnalysisException] {
        sql("FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i")
      }.getSimpleMessage
      // Moving a clause ahead of another clause that writes the same table can change the result,
      // as when an INSERT INTO moves ahead of an INSERT OVERWRITE.
      assert(message.contains("Reorder the INSERT clauses so that each clause that reads a table " +
        "comes before every other clause that writes it, without changing the order of the " +
        "clauses that write the same table."))
      assert(message.contains("If no such order exists, combine the clauses that write that " +
        "table into one INSERT statement, or read the data from a copy that you make before the " +
        "statement."))
      assert(!message.contains("split"))
    }
  }

}

@DataSourceV2Test
class DSV2SQLInsertTestSuite extends SQLInsertTestSuite with SharedSparkSession {

  override def format: String = "foo"

  override def checkV1AndV2Error(
      exception: SparkThrowable,
      v1ErrorClass: String,
      v2ErrorClass: String,
      v1Parameters: Map[String, String],
      v2Parameters: Map[String, String]): Unit = {
    checkError(exception = exception, sqlState = None, condition = v2ErrorClass,
      parameters = v2Parameters)
  }
  protected override def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.catalog.testcat", classOf[InMemoryPartitionTableCatalog].getName)
      .set(SQLConf.DEFAULT_CATALOG.key, "testcat")
  }

  test("static partition column name should not be used in the column list") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c string) USING PARQUET PARTITIONED BY (c)")
      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT OVERWRITE t PARTITION (c='1') (c) VALUES ('2')")
        },
        condition = "STATIC_PARTITION_COLUMN_IN_INSERT_COLUMN_LIST",
        parameters = Map("staticName" -> "c"))
    }
  }

  test("multi-insert rejects a clause that reads a table an earlier INSERT OVERWRITE writes") {
    withTable("events", "events_archive") {
      sql("CREATE TABLE events (id INT, d STRING) USING foo")
      sql("CREATE TABLE events_archive (id INT, d STRING) USING foo")
      sql("INSERT INTO events VALUES (1, '2026-01-01'), (2, '2026-06-01')")
      checkError(
        exception = intercept[AnalysisException] {
          sql(
            """FROM events
              |INSERT OVERWRITE events SELECT * WHERE d >= '2026-03-01'
              |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
              |""".stripMargin)
        },
        condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
        sqlState = Some("42809"),
        parameters = Map(
          "relation" -> "`testcat`.`events`",
          "readingClause" -> "2",
          "writingClause" -> "1"))
      checkAnswer(spark.table("events"), Seq(Row(1, "2026-01-01"), Row(2, "2026-06-01")))
      checkAnswer(spark.table("events_archive"), Nil)

      // The archiving clause reads the rows before the overwrite removes them when it comes first.
      sql(
        """FROM events
          |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
          |INSERT OVERWRITE events SELECT * WHERE d >= '2026-03-01'
          |""".stripMargin)
      checkAnswer(spark.table("events"), Row(2, "2026-06-01"))
      checkAnswer(spark.table("events_archive"), Row(1, "2026-01-01"))
    }
  }

  test("multi-insert rejects a clause that reads a table an earlier INSERT INTO REPLACE WHERE " +
      "writes") {
    withTable("p", "snap") {
      // The in-memory table overwrites by a condition on its partition columns only.
      createTable("p", Seq("id", "d"), Seq("int", "string"), Seq("d"))
      createTable("snap", Seq("id", "d"), Seq("int", "string"))
      sql("INSERT INTO p VALUES (1, 'a'), (2, 'b')")
      // An INSERT INTO ... REPLACE WHERE is a V2 overwrite by a condition.
      checkError(
        exception = intercept[AnalysisException] {
          sql("FROM p INSERT INTO p REPLACE WHERE d = 'a' SELECT id * 10, d WHERE d = 'a' " +
            "INSERT INTO snap SELECT id, d")
        },
        condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
        sqlState = Some("42809"),
        parameters = Map(
          "relation" -> "`testcat`.`p`",
          "readingClause" -> "2",
          "writingClause" -> "1"))
      checkAnswer(spark.table("p"), Seq(Row(1, "a"), Row(2, "b")))
      checkAnswer(spark.table("snap"), Nil)
    }
  }

  test("multi-insert compares table names with regard to case if spark.sql.caseSensitive is true") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      withMultiInsertTables {
        withTable("T1") {
          // The in-memory catalog keeps a name as it is spelled, so t1 and T1 are two tables.
          createTable("T1", Seq("i"), Seq("int"))
          // The second clause reads t1, which no clause writes.
          sql("FROM t2 INSERT INTO T1 SELECT i " +
            "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM t1)")
          checkAnswer(spark.table("T1"), Row(3))
          checkAnswer(spark.table("t3"), Row(3))

          checkError(
            exception = intercept[AnalysisException] {
              sql("FROM t2 INSERT INTO T1 SELECT i " +
                "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM T1)")
            },
            condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
            sqlState = Some("42809"),
            parameters = Map(
              "relation" -> "`testcat`.`T1`",
              "readingClause" -> "2",
              "writingClause" -> "1"))
          checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
          checkAnswer(spark.table("T1"), Row(3))
          checkAnswer(spark.table("t3"), Row(3))
        }
      }
    }
  }

  // Creates events = (1, 2026-01-01), (2, 2026-06-01) and an empty events_archive, keeps these rows
  // of events as the given version, and adds (3, 2026-02-01) to events. The in-memory catalog
  // keeps a version as a copy of the table, named by the table name and the version, which a time
  // travel to the version reads: the string of a VERSION AS OF, or the microseconds since the
  // epoch of a TIMESTAMP AS OF.
  private def withVersionedEvents(version: String)(f: => Unit): Unit = {
    withTable("events", s"events$version", "events_archive") {
      sql("CREATE TABLE events (id INT, d STRING) USING foo")
      sql("CREATE TABLE events_archive (id INT, d STRING) USING foo")
      sql("INSERT INTO events VALUES (1, '2026-01-01'), (2, '2026-06-01')")
      spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[BasicInMemoryTableCatalog]
        .pinTable(Identifier.of(Array.empty, "events"), version)
      sql("INSERT INTO events VALUES (3, '2026-02-01')")
      f
    }
  }

  private def archiveAndPruneWithTimeTravel(timeTravel: String, ctes: String = ""): String =
    s"""$ctes
       |FROM events $timeTravel
       |INSERT OVERWRITE events SELECT * WHERE d >= '2026-03-01'
       |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
       |""".stripMargin

  // The in-memory catalog loads a copy for a time travel, which the overwrite does not change, but
  // the check cannot tell whether a connector does so. A subquery in the timestamp is evaluated
  // during the analysis, also when it reads a CTE that the statement keeps, as with RECURSIVE.
  private val march1Micros = Instant.parse("2026-03-01T00:00:00Z").getEpochSecond * 1000000L
  Seq(
    ("VERSION AS OF", "v1", "", "VERSION AS OF 'v1'"),
    ("TIMESTAMP AS OF", march1Micros.toString, "", "TIMESTAMP AS OF '2026-03-01 00:00:00'"),
    ("TIMESTAMP AS OF a subquery that reads a CTE of a WITH RECURSIVE clause",
      march1Micros.toString, "WITH RECURSIVE cutoff AS (SELECT TIMESTAMP '2026-03-01' AS ts)",
      "TIMESTAMP AS OF (SELECT ts FROM cutoff)")
  ).foreach { case (kind, version, ctes, timeTravel) =>
    test(s"multi-insert rejects a clause that reads a table an earlier clause writes with $kind") {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        withVersionedEvents(version) {
          checkError(
            exception = intercept[AnalysisException] {
              sql(archiveAndPruneWithTimeTravel(timeTravel, ctes))
            },
            condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
            sqlState = Some("42809"),
            parameters = Map(
              "relation" -> "`testcat`.`events`",
              "readingClause" -> "2",
              "writingClause" -> "1"))
          checkAnswer(spark.table("events"),
            Seq(Row(1, "2026-01-01"), Row(2, "2026-06-01"), Row(3, "2026-02-01")))
          checkAnswer(spark.table("events_archive"), Nil)
        }
      }
    }
  }

  test("multi-insert runs a clause that reads with time travel a table an earlier clause writes " +
      "under the legacy conf") {
    withSQLConf(SQLConf.LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE.key -> "true") {
      withVersionedEvents("v1") {
        // The overwrite does not change the copy that the in-memory catalog keeps of version v1,
        // so the archiving clause reads the old rows.
        sql(archiveAndPruneWithTimeTravel("VERSION AS OF 'v1'"))
        checkAnswer(spark.table("events"), Row(2, "2026-06-01"))
        checkAnswer(spark.table("events_archive"), Row(1, "2026-01-01"))
      }
    }
  }

  test("multi-insert relates a DSv2 read of a table that is not a file source table to an " +
      "earlier write by the table name, not the location") {
    withTempDir { dir =>
      withTable("events", "eventsv1", "events_archive") {
        sql(s"CREATE TABLE events (id INT, d STRING) USING foo LOCATION '${dir.toURI}'")
        sql("CREATE TABLE events_archive (id INT, d STRING) USING foo")
        sql("INSERT INTO events VALUES (1, '2026-01-01'), (2, '2026-06-01')")
        // The in-memory catalog keeps version v1 of events as a copy named eventsv1, which has
        // the location of events.
        val catalog = spark.sessionState.catalogManager.catalog("testcat")
          .asInstanceOf[BasicInMemoryTableCatalog]
        catalog.pinTable(Identifier.of(Array.empty, "events"), "v1")
        def location(table: String): String = catalog.loadTable(Identifier.of(Array.empty, table))
          .properties().get(TableCatalog.PROP_LOCATION)
        assert(location("events") != null)
        assert(location("eventsv1") == location("events"))

        // The overwrite does not change the copy, so the archiving clause reads its old rows.
        sql(
          """FROM eventsv1
            |INSERT OVERWRITE events SELECT * WHERE d >= '2026-03-01'
            |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
            |""".stripMargin)
        checkAnswer(spark.table("events"), Row(2, "2026-06-01"))
        checkAnswer(spark.table("events_archive"), Row(1, "2026-01-01"))
      }
    }
  }

  test("multi-insert allows a clause to read the inserted row count of an INSERT whose query " +
      "reads a table an earlier clause writes") {
    withTable("events", "audit", "src", "log") {
      Seq("events", "audit", "src").foreach(createTable(_, Seq("id"), Seq("int")))
      createTable("log", Seq("n"), Seq("bigint"))
      sql("INSERT INTO src VALUES (1)")
      withTempView("m") {
        // The plan of the DataFrame of the INSERT is its result, which holds the row counts that
        // the INSERT returned when it ran. It also holds the plan of the INSERT, which reads
        // events, but only to display it for EXPLAIN.
        val m = sql("INSERT INTO audit SELECT id FROM events")
        assert(m.queryExecution.commandExecuted.isInstanceOf[CommandResult])
        val insertedRows = m.collect().map(_.getAs[Long]("num_inserted_rows")).toSeq
        assert(insertedRows.length == 1, insertedRows)
        m.createOrReplaceTempView("m")
        assert(spark.table("m").queryExecution.analyzed.exists(_.isInstanceOf[CommandResult]))
        sql("FROM src INSERT INTO events SELECT id " +
          "INSERT INTO log SELECT (SELECT max(num_inserted_rows) FROM m)")
        checkAnswer(spark.table("events"), Row(1))
        checkAnswer(spark.table("log"), insertedRows.map(Row(_)))
      }
    }
  }

  test("multi-insert rejects a clause whose external lookup join reads a table that an earlier " +
      "clause writes") {
    import testImplicits._
    withSQLConf(
        SQLConf.JOIN_EXTERNAL_LOOKUP_ENABLED.key -> "true",
        s"spark.sql.catalog.${WritableLookupOnlyTableCatalog.NAME}" ->
          classOf[WritableLookupOnlyTableCatalog].getName) {
      // A DataFrame read of a lookup-only table is an ExternalLookupRelation, which holds the DSv2
      // relation of the table outside of its children.
      val dim = spark.read.format(classOf[LookupOnlyTableCatalogOptionsSource].getName).load()
      assert(dim.queryExecution.analyzed.isInstanceOf[ExternalLookupRelation])
      // An external lookup join needs a streaming left side. A batch statement over a stream
      // fails before its first clause runs, so the check makes such a statement fail analysis
      // instead.
      val facts = MemoryStream[Int]
      facts.addData(1, 2)
      withTempView("dim_v", "facts") {
        dim.createOrReplaceTempView("dim_v")
        facts.toDF().toDF("id").createOrReplaceTempView("facts")
        withTable("dim_archive") {
          sql("CREATE TABLE dim_archive (id INT, department STRING) USING foo")
          checkError(
            exception = intercept[AnalysisException] {
              sql(
                s"""FROM facts f JOIN dim_v d ON f.id = d.id
                   |INSERT INTO ${WritableLookupOnlyTableCatalog.NAME}.ns.dim
                   |  SELECT f.id, d.department
                   |INSERT INTO dim_archive SELECT f.id, d.department
                   |""".stripMargin)
            },
            condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
            sqlState = Some("42809"),
            parameters = Map(
              "relation" -> s"`${WritableLookupOnlyTableCatalog.NAME}`.`ns`.`dim`",
              "readingClause" -> "2",
              "writingClause" -> "1"))
          checkAnswer(spark.table("dim_archive"), Nil)
        }
      }
    }
  }

}

// A catalog whose table ns.ft is a DSv2 Parquet table (i INT) over the path in its option `path`.
class ParquetPathCatalog extends TableCatalog {
  private var catalogName: String = _
  private var path: String = _

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    catalogName = name
    path = options.get("path")
  }

  override def name(): String = catalogName

  override def loadTable(ident: Identifier): Table = {
    if (!ident.namespace().sameElements(Array("ns")) || ident.name() != "ft") {
      throw new NoSuchTableException(ident)
    }
    ParquetTable(ident.name(), SparkSession.active,
      new CaseInsensitiveStringMap(java.util.Map.of("path", path)), Seq(path),
      Some(new StructType().add("i", IntegerType)), classOf[ParquetFileFormat])
  }

  override def listTables(namespace: Array[String]): Array[Identifier] =
    throw new UnsupportedOperationException()

  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    throw new UnsupportedOperationException()

  override def dropTable(ident: Identifier): Boolean = throw new UnsupportedOperationException()

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    throw new UnsupportedOperationException()
}
