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
import org.apache.spark.sql.connector.{SimpleExternalLookupDataSource, SimpleExternalLookupTable}
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, Identifier, InMemoryPartitionTableCatalog, SupportsCatalogOptions, SupportsRead, SupportsWrite, Table, TableCapability, TableCatalog, TableChange}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, WriteBuilder}
import org.apache.spark.sql.execution.{CommandExecutionMode, CommandResultExec, ExternalRDD, LogicalRDD}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, InMemoryFileIndex, InsertIntoDataSourceCommand, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, ExternalLookupRelation, FileTable}
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetTable
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{BaseRelation, InsertableRelation, RelationProvider, SchemaRelationProvider, SimpleInsert, SimpleInsertSource}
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
      query: String, readingClause: Int = 2, writingClause: Int = 1): Unit = {
    checkMultiInsertReadAfterWriteError(query, "t1", readingClause, writingClause)
    checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
    checkAnswer(spark.table("t2"), Row(3))
    checkAnswer(spark.table("t3"), Nil)
  }

  // Checks that `query` fails before any clause runs, as its clause `readingClause` reads the
  // relation that the error names `relation`, a regular expression if `matchPVals` is true, after
  // the earlier clause `writingClause` writes it.
  protected def checkReadAfterWriteError(
      query: String,
      relation: String,
      readingClause: Int = 2,
      writingClause: Int = 1,
      matchPVals: Boolean = false): Unit = {
    checkError(
      exception = intercept[AnalysisException](sql(query)),
      condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
      sqlState = Some("42809"),
      parameters = Map(
        "relation" -> relation,
        "readingClause" -> readingClause.toString,
        "writingClause" -> writingClause.toString),
      matchPVals = matchPVals)
  }

  // As `checkReadAfterWriteError`, for the table `table` in the catalog of the suite.
  protected def checkMultiInsertReadAfterWriteError(
      query: String, table: String, readingClause: Int, writingClause: Int): Unit =
    checkReadAfterWriteError(query, s".*`$table`", readingClause, writingClause, matchPVals = true)

  // Analyzes `query` without running it, and returns the analyzed plan.
  protected def analyzeWithoutRunning(query: String): LogicalPlan = {
    val qe = spark.sessionState.executePlan(
      spark.sessionState.sqlParser.parsePlan(query), CommandExecutionMode.SKIP)
    qe.assertAnalyzed()
    qe.analyzed
  }

  // Statements whose clause `readingClause` reads `table` after the earlier clause `writingClause`
  // writes it, over the tables of withMultiInsertTables, an empty t4, the view v over t1 and the
  // view cv, whose CTE reads t1.
  Seq(
    ("multi-insert rejects a clause that reads the source an earlier clause appends to",
      "FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i", "t1", 2, 1),
    ("multi-insert rejects a clause whose subquery reads a table an earlier clause writes",
      "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM t1)",
      "t1", 2, 1),
    // The first clause writes t3, which the third clause writes again without reading it.
    ("multi-insert rejects a clause that reads an earlier clause's target through a view",
      "FROM t2 INSERT INTO t3 SELECT i INSERT INTO t1 SELECT i " +
        "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM v)", "t1", 3, 2),
    // Each clause references the recursive CTE, whose definition reads t1 in its anchor.
    ("multi-insert rejects a clause that reads an earlier clause's target through a CTE",
      "WITH RECURSIVE r(i) AS (SELECT i FROM t1 UNION ALL SELECT i + 10 FROM r WHERE i < 10) " +
        "FROM r INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i", "t1", 2, 1),
    // Without RECURSIVE, the analyzer puts the query of the CTE into each clause that reads it.
    ("multi-insert rejects a clause that reads an earlier clause's target through a CTE of a " +
      "WITH clause without RECURSIVE", "WITH c AS (SELECT i FROM t1) FROM t2 INSERT INTO t1 " +
      "SELECT i INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM c)", "t1", 2, 1),
    ("multi-insert rejects a clause that reads an earlier clause's target through a CTE of a view",
      "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM cv)",
      "t1", 2, 1),
    ("multi-insert rejects a clause whose scalar subquery reads a table an earlier clause writes",
      "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i + (SELECT max(i) FROM t1)",
      "t1", 2, 1),
    // EXECUTE IMMEDIATE checks the analysis of the statement before it runs it.
    ("multi-insert rejects a clause that reads an earlier clause's target when EXECUTE " +
      "IMMEDIATE runs it",
      "EXECUTE IMMEDIATE 'FROM t1 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i'", "t1", 2, 1),
    ("multi-insert names the first of the earlier clauses that write the table a clause reads",
      "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t1 SELECT i + 1 " +
        "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM t1)", "t1", 3, 1),
    // The third clause reads t1, which the second clause writes, before t3, which the first
    // clause writes.
    ("multi-insert names the earliest of the clauses that write the tables a clause reads, " +
      "whichever of the tables the clause reads first",
      "FROM t2 INSERT INTO t3 SELECT i INSERT INTO t1 SELECT i INSERT INTO t4 SELECT i " +
        "WHERE i NOT IN (SELECT i FROM t1) AND i NOT IN (SELECT i FROM t3)", "t3", 3, 1),
    // The second clause writes t1 itself, but it reads t1 after the first clause appended to it.
    // The first clause appends: a static INSERT OVERWRITE of a file source table whose query
    // reads the table fails with UNSUPPORTED_OVERWRITE.TABLE before the check runs.
    ("multi-insert rejects a clause that reads and writes a table that an earlier clause writes",
      "FROM t1 INSERT INTO t1 SELECT i WHERE i > 1 INSERT INTO t1 SELECT i", "t1", 2, 1)
  ).foreach { case (name, query, table, readingClause, writingClause) =>
    test(name) {
      withMultiInsertTables {
        withTable("t4") {
          withTempView("v", "cv") {
            createTable("t4", Seq("i"), Seq("int"))
            sql("CREATE TEMPORARY VIEW v AS SELECT i FROM t1")
            sql("CREATE TEMPORARY VIEW cv AS WITH used AS (SELECT i FROM t1) SELECT i FROM used")
            checkMultiInsertReadAfterWriteError(query, table, readingClause, writingClause)
          }
          checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
          checkAnswer(spark.table("t2"), Row(3))
          checkAnswer(spark.table("t3"), Nil)
          checkAnswer(spark.table("t4"), Nil)
        }
      }
    }
  }

  // Checks that the analyzed plan of `query`, which the check sees, holds a CTE definition that no
  // CTE reference of the plan references, and whose body reads t1, directly or through the CTEs
  // that it references. The legacy conf keeps the check from failing the analysis.
  private def checkHasUnreferencedCteThatReadsT1(query: String): Unit = {
    val plan = withSQLConf(SQLConf.LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE.key -> "true") {
      analyzeWithoutRunning(query)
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

  // The second clause reads the view v after the first clause appends to t1.
  private val multiInsertReadingView =
    "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM v)"

  // Statements whose second clause reads, after the first clause appends to t1, a CTE that nothing
  // references and whose body reads t1, with the view v over `viewQuery`, which the third statement
  // does not read: Spark drops such a CTE without running it. The analyzer resolves the query of a
  // view on its own and substitutes the CTEs of a subquery on their own, so the CTE of the view or
  // of the subquery stays a definition in the plan of the statement.
  Seq(
    ("multi-insert allows a clause to read a view with a CTE that nothing references and that " +
      "reads a table an earlier clause writes",
      "WITH unused AS (SELECT i FROM t1) SELECT i FROM t2", multiInsertReadingView),
    // The only reference to a is in the CTE that nothing references, so Spark drops a too.
    ("multi-insert allows a clause to read a view with a CTE that nothing references and that " +
      "reads through another CTE a table an earlier clause writes",
      "WITH a AS (SELECT i FROM t1), unused AS (SELECT i FROM a) SELECT i FROM t2",
      multiInsertReadingView),
    ("multi-insert allows a clause whose subquery has a CTE that nothing references and that " +
      "reads a table an earlier clause writes", "SELECT i FROM t2",
      "FROM t2 INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i " +
        "WHERE EXISTS (WITH unused AS (SELECT i FROM t1) SELECT 1 FROM t2)")
  ).foreach { case (name, viewQuery, query) =>
    test(name) {
      withMultiInsertTables {
        withTempView("v") {
          sql(s"CREATE TEMPORARY VIEW v AS $viewQuery")
          checkHasUnreferencedCteThatReadsT1(query)
          val optimized = sql("SELECT * FROM v").queryExecution.optimizedPlan
          assert(optimized.collectWithSubqueries { case d: CTERelationDef => d }.isEmpty,
            optimized.treeString)
          sql(query)
          checkAnswer(spark.table("t1"), Seq(Row(1), Row(2), Row(3)))
          checkAnswer(spark.table("t2"), Row(3))
          checkAnswer(spark.table("t3"), Row(3))
        }
      }
    }
  }

  // Creates s with the rows `sRows`, ta = (1), tb = (2), empty y and z, and the cached temporary
  // views a = `WITH x AS (SELECT i FROM ta) SELECT i FROM x` and b = `bQuery`, a query of tb.
  // CACHE TABLE ... AS WITH stores the analyzed plan of its view if
  // spark.sql.legacy.storeAnalyzedPlanForView is true, and the CTE ids of that plan start from 0.
  // Checks that the stored plans of a and b have the CTE ids `cteIds`.
  private def withCachedViewsWithCtes(
      sRows: String, bQuery: String, cteIds: Seq[Seq[Long]])(f: => Unit): Unit = {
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

  // Statements over s = (1) and the views a over ta and b over tb, whose stored plans each have one
  // CTE, with the same id, whose clause `readingClause` reads `table` after the earlier clause
  // `writingClause` writes it.
  Seq(
    // At run time, Spark gives the CTE reference of b the body of the CTE of a, so the second
    // clause reads ta and, depending on the plan, can read it after the first clause wrote it.
    ("multi-insert rejects a clause that reads a view whose CTE has the id of the CTE of another " +
      "view that reads an earlier clause's target",
      "WITH RECURSIVE c AS (SELECT i FROM a) FROM s INSERT INTO ta SELECT i " +
        "INSERT INTO z SELECT i WHERE i IN (SELECT i FROM b)", "ta", 2, 1),
    // The third clause reads b through c. The CTE of b has the id of the CTE of a, which reads
    // ta, so the check counts the third clause as a read of ta, which the second clause writes.
    ("multi-insert rejects a clause that reads through a CTE a view whose CTE has the id of the " +
      "CTE of another view that reads an earlier clause's target",
      "WITH RECURSIVE c AS (SELECT i FROM b) FROM s " +
        "INSERT INTO y SELECT i WHERE EXISTS (SELECT 1 FROM a) INSERT INTO ta SELECT i " +
        "INSERT INTO z SELECT i WHERE EXISTS (SELECT 1 FROM c)", "ta", 3, 2),
    ("multi-insert rejects a clause that reads an earlier clause's target through a view when " +
      "another view has a CTE with the same id",
      "FROM s INSERT INTO tb SELECT i WHERE EXISTS (SELECT 1 FROM a) " +
        "INSERT INTO z SELECT i WHERE EXISTS (SELECT 1 FROM b)", "tb", 2, 1),
    ("multi-insert rejects a clause that reads an earlier clause's target through a CTE of a " +
      "WITH RECURSIVE clause that reads a view when another view has a CTE with the same id",
      "WITH RECURSIVE c AS (SELECT i FROM b) FROM s INSERT INTO tb SELECT i " +
        "WHERE EXISTS (SELECT 1 FROM a) INSERT INTO z SELECT i WHERE EXISTS (SELECT 1 FROM c)",
      "tb", 2, 1)
  ).foreach { case (name, query, table, readingClause, writingClause) =>
    test(name) {
      withCachedViewsWithCtes(
          "(1)", "WITH x AS (SELECT i FROM tb) SELECT i FROM x", Seq(Seq(0L), Seq(0L))) {
        checkMultiInsertReadAfterWriteError(query, table, readingClause, writingClause)
        checkAnswer(spark.table("s"), Row(1))
        checkAnswer(spark.table("ta"), Row(1))
        checkAnswer(spark.table("tb"), Row(2))
        checkAnswer(spark.table("y"), Nil)
        checkAnswer(spark.table("z"), Nil)
      }
    }
  }

  test("multi-insert rejects a clause that reads a view whose CTE has the id of one of the CTEs " +
      "of another view that reads an earlier clause's target") {
    // s = (1), (2). The stored plan of a has one CTE, with the id 0. That of b has two CTEs in one
    // WITH clause: x over tb, with the id 0, and w over x, with the id 1.
    withCachedViewsWithCtes(
        "(1), (2)", "WITH x AS (SELECT i FROM tb), w AS (SELECT i FROM x) SELECT i FROM w",
        Seq(Seq(0L), Seq(0L, 1L))) {
      // The second clause references the CTE of a, whose id 0 is also the id of the CTE of b over
      // tb, so it reads every definition of that id, also the one over tb, which the first clause
      // writes. A check that reads only the first definition of an id that it visits, that of a,
      // would not reject the statement: the third clause, which reads b, also reaches the CTE of
      // b over tb only through a reference to the id 0.
      checkMultiInsertReadAfterWriteError(
        "FROM s INSERT INTO tb SELECT i INSERT INTO z SELECT i WHERE i IN (SELECT i FROM a) " +
          "INSERT INTO y SELECT i WHERE i IN (SELECT i FROM b)", "tb", 2, 1)
      checkAnswer(spark.table("s"), Seq(Row(1), Row(2)))
      checkAnswer(spark.table("ta"), Row(1))
      checkAnswer(spark.table("tb"), Row(2))
      checkAnswer(spark.table("y"), Nil)
      checkAnswer(spark.table("z"), Nil)
    }
  }

  test("multi-insert rejects a clause that reads a table an earlier dynamic overwrite writes") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
      withTable("p", "snap") {
        createTable("p", Seq("id", "d"), Seq("int", "string"), Seq("d"))
        createTable("snap", Seq("id", "d"), Seq("int", "string"))
        sql("INSERT INTO p VALUES (1, 'a'), (2, 'b')")
        checkMultiInsertReadAfterWriteError("FROM p INSERT OVERWRITE TABLE p PARTITION (d) " +
          "SELECT id * 10, d INSERT INTO snap SELECT id, d", "p", 2, 1)
        checkAnswer(spark.table("p"), Seq(Row(1, "a"), Row(2, "b")))
        checkAnswer(spark.table("snap"), Nil)
      }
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
          analyzeWithoutRunning(s"FROM $view INSERT INTO t1 SELECT i INSERT INTO t3 SELECT i")
        }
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

  // Runs `f` with the location of t1 over the tables of withMultiInsertTables and these relations:
  // the persistent view pview over t1; the temporary view pv USING parquet over the location, which
  // has no table; the temporary view pv2 over a DataFrame read of the location that Spark plans as
  // a DSv2 file source scan, which has no catalog and no identifier; and the table ns.ft of the
  // catalog ftcat, a DSv2 file source table over the location, which has a catalog and an
  // identifier.
  private def withRelationsOfT1(f: java.net.URI => Unit): Unit = {
    withMultiInsertTables {
      val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t1")).location
      def v2Relations(name: String): Seq[DataSourceV2Relation] =
        spark.table(name).queryExecution.analyzed.collect { case r: DataSourceV2Relation => r }
      withView("pview") {
        withTempView("pv", "pv2") {
          sql("CREATE VIEW pview AS SELECT i FROM t1")
          sql(s"CREATE TEMPORARY VIEW pv USING parquet OPTIONS (path '$location')")
          withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
            spark.read.parquet(location.toString).createOrReplaceTempView("pv2")
          }
          val pv2 = v2Relations("pv2")
          assert(pv2.length == 1 && pv2.head.catalog.isEmpty && pv2.head.identifier.isEmpty, pv2)
          assert(pv2.head.table.isInstanceOf[FileTable], pv2.head.table)
          try {
            withSQLConf(
                "spark.sql.catalog.ftcat" -> classOf[ParquetPathCatalog].getName,
                "spark.sql.catalog.ftcat.path" -> location.toString) {
              val ft = v2Relations("ftcat.ns.ft")
              assert(ft.length == 1 && ft.head.catalog.isDefined && ft.head.identifier.isDefined,
                ft)
              ft.head.table match {
                case fileTable: FileTable =>
                  assert(fileTable.fileIndex.rootPaths == Seq(new Path(location)))
                case other => fail(s"ftcat.ns.ft is not a FileTable: $other")
              }
              f(location)
            }
          } finally {
            // The catalog keeps the path that it was created with.
            spark.sessionState.catalogManager.reset()
          }
        }
      }
    }
  }

  // Statements whose clause `readingClause` reads t1 or its location after the first clause writes
  // it, over the relations of withRelationsOfT1. The error names t1 or, if `namesPath`, the
  // location: Spark plans an INSERT into pv, pv2 or ftcat.ns.ft as a file source insert without a
  // table, which names its target by its output path.
  Seq[(String, java.net.URI => String, Boolean, Int)](
    ("multi-insert rejects a clause that reads by path a table an earlier clause writes",
      location => "FROM t2 INSERT INTO t1 SELECT i " +
        s"INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM parquet.`$location`)", false, 2),
    ("multi-insert rejects a clause that reads by path through a DSv2 file source scan a table " +
      "an earlier clause overwrites",
      _ => "FROM t2 s INSERT OVERWRITE TABLE t1 SELECT s.i " +
        "INSERT INTO t3 SELECT s.i WHERE EXISTS (SELECT 1 FROM pv2 p WHERE p.i + 2 = s.i)",
      false, 2),
    // Without the check, the statement gives t3 = (3), the answer at the start of the
    // statement, but the check compares tables, not the data that a scan sees.
    ("multi-insert rejects a clause that reads by path through a DSv2 file source scan a table " +
      "an earlier clause appends to",
      _ => "FROM t2 s INSERT INTO t1 SELECT s.i " +
        "INSERT INTO t3 SELECT s.i WHERE s.i NOT IN (SELECT i FROM pv2)", false, 2),
    ("multi-insert rejects a clause that reads a DSv2 file source view that an earlier clause " +
      "inserts into",
      _ => "FROM t2 INSERT INTO pv2 SELECT i " +
        "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM pv2)", true, 2),
    ("multi-insert rejects a clause that reads a catalog's DSv2 file source table that an " +
      "earlier clause overwrites",
      _ => "FROM t2 s INSERT OVERWRITE TABLE ftcat.ns.ft SELECT s.i INSERT INTO t3 SELECT s.i " +
        "WHERE EXISTS (SELECT 1 FROM ftcat.ns.ft p WHERE p.i + 2 = s.i)", true, 2),
    // Without the check, the statement gives t3 = (3) too.
    ("multi-insert rejects a clause that reads a catalog's DSv2 file source table that an " +
      "earlier clause appends to",
      _ => "FROM t2 s INSERT INTO ftcat.ns.ft SELECT s.i " +
        "INSERT INTO t3 SELECT s.i WHERE s.i NOT IN (SELECT i FROM ftcat.ns.ft)", true, 2),
    ("multi-insert rejects a clause that reads through a catalog's DSv2 file source table a " +
      "table an earlier clause overwrites",
      _ => "FROM t2 s INSERT OVERWRITE TABLE t1 SELECT s.i INSERT INTO t3 SELECT s.i " +
        "WHERE EXISTS (SELECT 1 FROM ftcat.ns.ft p WHERE p.i + 2 = s.i)", false, 2),
    ("multi-insert rejects a clause that reads an earlier clause's target through a persistent " +
      "view",
      _ => "FROM t2 INSERT INTO t1 SELECT i " +
        "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM pview)", false, 2),
    // The first clause writes t1 through pv, which has only the path of t1, and the second clause
    // writes t1 by its name and path. The third clause reads t1 by its name first.
    ("multi-insert names the earliest clause that writes a table a clause reads when the clauses " +
      "write the table under different keys",
      _ => "FROM t2 INSERT INTO pv SELECT i INSERT INTO t1 SELECT i " +
        "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM t1)", true, 3),
    ("multi-insert rejects a clause that reads a path that an earlier clause writes through a " +
      "view without a table",
      _ => "FROM t2 INSERT INTO pv SELECT i " +
        "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM pv)", true, 2)
  ).foreach { case (name, query, namesPath, readingClause) =>
    test(name) {
      withRelationsOfT1 { location =>
        val relation =
          if (namesPath) new Path(location).toString else "`spark_catalog`.`default`.`t1`"
        checkReadAfterWriteError(query(location), relation, readingClause)
        checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
        checkAnswer(spark.table("t2"), Row(3))
        checkAnswer(spark.table("t3"), Nil)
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

  // The FROM clause of a statement whose second clause, which holds its query outside of its
  // children, reads t1 after the first clause appends to it, and whether the second clause is also
  // tested as a directory clause. With RECURSIVE, the CTEs of a multi-insert stay definitions and
  // references, also a CTE that does not reference itself. CheckAnalysis inlines such a CTE into
  // the first clause, and drops its definition, in the copy of the plan that most checks get. It
  // does not reach the reference in the query of the second clause, so in that copy the reference
  // has no body.
  Seq(
    ("", "FROM t1", true),
    (" through a CTE of a WITH RECURSIVE clause",
      "WITH RECURSIVE c AS (SELECT i FROM t1) FROM c", true),
    // The second clause references b, whose definition reads t1 only through a.
    (" through a chain of CTEs of a WITH RECURSIVE clause",
      "WITH RECURSIVE a AS (SELECT i FROM t1), b AS (SELECT i FROM a) FROM b", false),
    (" through a recursive CTE",
      "WITH RECURSIVE r(i) AS (SELECT i FROM t1 UNION ALL SELECT i + 10 FROM r WHERE i < 10) " +
        "FROM r", true)
  ).foreach { case (through, from, alsoDirectory) =>
    (if (alsoDirectory) Seq(false, true) else Seq(false)).foreach { directory =>
      val clause = if (directory) "a directory" else "an insertable relation"
      test(s"multi-insert rejects $clause clause that reads an earlier clause's target$through") {
        withMultiInsertTables {
          withInsertableSink {
            withTempPath { dir =>
              val sink =
                if (directory) s"OVERWRITE DIRECTORY '${dir.toURI}' USING parquet" else "INTO sink"
              checkMultiInsertReadsEarlierTarget(
                s"$from INSERT INTO t1 SELECT i INSERT $sink SELECT i")
              assert(!dir.exists())
            }
          }
        }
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
        analyzeWithoutRunning("WITH RECURSIVE c AS (SELECT i FROM t2) FROM c " +
          "INSERT INTO t1 SELECT i INSERT INTO sink SELECT i")
      }
    }
  }

  // A clause writes x, a relation of a V1 source that accepts inserts, through an
  // InsertIntoDataSourceCommand, and a later clause reads x. If x is not a table, only the relation
  // relates the write to the read, and the error names the relation by its class, not by its
  // string, which can be its class name and an object hash that changes from run to run.
  Seq(
    ("multi-insert rejects a clause that reads an insertable relation that an earlier clause " +
      "writes", "TEMPORARY VIEW", classOf[SimpleInsertSource].getName,
      classOf[SimpleInsert].getName),
    ("multi-insert names a relation without a table and without a path by its class",
      "TEMPORARY VIEW", classOf[PlainInsertableSource].getName,
      classOf[PlainInsertableRelation].getName),
    ("multi-insert rejects a clause that reads a data source table that an earlier insertable " +
      "relation clause writes", "TABLE", classOf[SimpleInsertSource].getName,
      "`spark_catalog`.`default`.`x`")
  ).foreach { case (name, kind, source, relation) =>
    test(name) {
      withMultiInsertTables {
        withTable("x") {
          withTempView("x") {
            sql(s"CREATE $kind x (i INT) USING $source")
            // The relation of the InsertIntoDataSourceCommand has the table if x is a table.
            val insert = analyzeWithoutRunning("INSERT INTO x SELECT i FROM t2")
            assert(insert.exists {
              case c: InsertIntoDataSourceCommand =>
                c.logicalRelation.catalogTable.isDefined == (kind == "TABLE")
              case _ => false
            }, insert.treeString)
            checkReadAfterWriteError("FROM t2 INSERT INTO x SELECT i " +
              "INSERT INTO t3 SELECT i WHERE EXISTS (SELECT 1 FROM x)", relation)
            checkAnswer(spark.table("t3"), Nil)
          }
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
          // source scan of the same relation. A file source relation without a table is named by
          // its root path.
          sql(s"CREATE TEMPORARY VIEW v USING ${classOf[InsertableFileSource].getName} " +
            s"OPTIONS (path '${dir.toURI}')")
          checkReadAfterWriteError("FROM v INSERT INTO v SELECT i INSERT INTO t3 SELECT i",
            new Path(dir.toURI.toString).toString)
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
            checkReadAfterWriteError("FROM t2 INSERT INTO v SELECT i INSERT INTO t3 SELECT i " +
              s"WHERE i NOT IN (SELECT i FROM parquet.`$qualifiedPath`)", path.toString)
            checkReadAfterWriteError("FROM t2 INSERT INTO t4 SELECT i " +
              "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM v)",
              "`spark_catalog`.`default`.`t4`")
            checkAnswer(spark.table("v"), Seq(Row(1), Row(2)))
            // t4 holds the files of v, and the second statement did not append to it.
            checkAnswer(spark.table("t4"), Seq(Row(1), Row(2)))
            checkAnswer(spark.table("t3"), Nil)
          }
        }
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
            checkReadAfterWriteError("FROM t2 INSERT INTO v SELECT i INSERT INTO t3 SELECT i " +
              s"WHERE i NOT IN (SELECT i FROM parquet.`${dir2.toURI}`)",
              classOf[InsertableFileRelation].getName)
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

  // Creates events = (1, 2026-01-01), (2, 2026-06-01), with `eventsClauses` after its schema, and
  // an empty events_archive.
  private def withEvents(eventsClauses: String = "")(f: => Unit): Unit = {
    withTable("events", "events_archive") {
      sql(s"CREATE TABLE events (id INT, d STRING) USING foo $eventsClauses")
      sql("CREATE TABLE events_archive (id INT, d STRING) USING foo")
      sql("INSERT INTO events VALUES (1, '2026-01-01'), (2, '2026-06-01')")
      f
    }
  }

  // Reads events with `from`, archives its rows from before March 2026 and prunes them from events.
  private def archiveAndPrune(from: String): String =
    s"$from INSERT OVERWRITE events SELECT * WHERE d >= '2026-03-01' " +
      "INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'"

  private def testcat: BasicInMemoryTableCatalog =
    spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[BasicInMemoryTableCatalog]

  test("multi-insert rejects a clause that reads a table an earlier INSERT OVERWRITE writes") {
    withEvents() {
      checkReadAfterWriteError(archiveAndPrune("FROM events"), "`testcat`.`events`")
      checkAnswer(spark.table("events"), Seq(Row(1, "2026-01-01"), Row(2, "2026-06-01")))
      checkAnswer(spark.table("events_archive"), Nil)

      // The archiving clause reads the rows before the overwrite removes them when it comes first.
      sql("FROM events INSERT INTO events_archive SELECT * WHERE d < '2026-03-01' " +
        "INSERT OVERWRITE events SELECT * WHERE d >= '2026-03-01'")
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
      checkReadAfterWriteError("FROM p INSERT INTO p REPLACE WHERE d = 'a' SELECT id * 10, d " +
        "WHERE d = 'a' INSERT INTO snap SELECT id, d", "`testcat`.`p`")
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

          checkReadAfterWriteError("FROM t2 INSERT INTO T1 SELECT i " +
            "INSERT INTO t3 SELECT i WHERE i NOT IN (SELECT i FROM T1)", "`testcat`.`T1`")
          checkAnswer(spark.table("t1"), Seq(Row(1), Row(2)))
          checkAnswer(spark.table("T1"), Row(3))
          checkAnswer(spark.table("t3"), Row(3))
        }
      }
    }
  }

  // Runs `f` over the tables of withEvents after it keeps the rows of events as the given version
  // and adds (3, 2026-02-01) to events. The in-memory catalog keeps a version as a copy of the
  // table, named by the table name and the version, which a time travel to the version reads: the
  // string of a VERSION AS OF, or the microseconds since the epoch of a TIMESTAMP AS OF.
  private def withVersionedEvents(version: String)(f: => Unit): Unit = {
    withTable(s"events$version") {
      withEvents() {
        testcat.pinTable(Identifier.of(Array.empty, "events"), version)
        sql("INSERT INTO events VALUES (3, '2026-02-01')")
        f
      }
    }
  }

  // The in-memory catalog loads a copy for a time travel, which the overwrite does not change, but
  // the check cannot tell whether a connector does so. A subquery in the timestamp is evaluated
  // during the analysis, also when it reads a CTE that the statement keeps, as with RECURSIVE.
  private val march1Micros = Instant.parse("2026-03-01T00:00:00Z").getEpochSecond * 1000000L
  Seq(
    ("VERSION AS OF", "v1", "FROM events VERSION AS OF 'v1'"),
    ("TIMESTAMP AS OF", march1Micros.toString, "FROM events TIMESTAMP AS OF '2026-03-01 00:00:00'"),
    ("TIMESTAMP AS OF a subquery that reads a CTE of a WITH RECURSIVE clause",
      march1Micros.toString, "WITH RECURSIVE cutoff AS (SELECT TIMESTAMP '2026-03-01' AS ts) " +
        "FROM events TIMESTAMP AS OF (SELECT ts FROM cutoff)")
  ).foreach { case (kind, version, from) =>
    test(s"multi-insert rejects a clause that reads a table an earlier clause writes with $kind") {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        withVersionedEvents(version) {
          checkReadAfterWriteError(archiveAndPrune(from), "`testcat`.`events`")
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
        sql(archiveAndPrune("FROM events VERSION AS OF 'v1'"))
        checkAnswer(spark.table("events"), Row(2, "2026-06-01"))
        checkAnswer(spark.table("events_archive"), Row(1, "2026-01-01"))
      }
    }
  }

  test("multi-insert does not relate a DSv2 read of a table that is not a file source table to a " +
      "write of another table at the same location") {
    withTempDir { dir =>
      withTable("eventsv1") {
        withEvents(s"LOCATION '${dir.toURI}'") {
          // The in-memory catalog keeps version v1 of events as a copy named eventsv1, which has
          // the location of events.
          testcat.pinTable(Identifier.of(Array.empty, "events"), "v1")
          def location(table: String): String = testcat.loadTable(Identifier.of(Array.empty, table))
            .properties().get(TableCatalog.PROP_LOCATION)
          assert(location("events") != null)
          assert(location("eventsv1") == location("events"))

          // The overwrite does not change the copy, so the archiving clause reads its old rows.
          sql(archiveAndPrune("FROM eventsv1"))
          checkAnswer(spark.table("events"), Row(2, "2026-06-01"))
          checkAnswer(spark.table("events_archive"), Row(1, "2026-01-01"))
        }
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
          checkReadAfterWriteError("FROM facts f JOIN dim_v d ON f.id = d.id " +
            s"INSERT INTO ${WritableLookupOnlyTableCatalog.NAME}.ns.dim " +
            "SELECT f.id, d.department INSERT INTO dim_archive SELECT f.id, d.department",
            s"`${WritableLookupOnlyTableCatalog.NAME}`.`ns`.`dim`")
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

/**
 * A test source whose relation is both a file source relation and an [[InsertableRelation]]. It
 * reads the Parquet files of column `i INT` under the `path` option, or under each path of the
 * comma-separated `paths` option, and an insert into it writes Parquet files under its path. An
 * INSERT into such a relation plans an InsertIntoDataSourceCommand, while a read of it plans a
 * file source scan.
 */
class InsertableFileSource extends RelationProvider {
  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String]): BaseRelation = {
    val paths = parameters.get("paths").map(_.split(",").toSeq).getOrElse(Seq(parameters("path")))
    new InsertableFileRelation(sqlContext.sparkSession, paths.map(new Path(_)))
  }
}

/** The relation of [[InsertableFileSource]]. Only a relation with one path can be written. */
class InsertableFileRelation(spark: SparkSession, paths: Seq[Path])
  extends HadoopFsRelation(
    location = new InMemoryFileIndex(spark, paths, Map.empty, None),
    partitionSchema = new StructType(),
    dataSchema = new StructType().add("i", "int"),
    bucketSpec = None,
    fileFormat = new ParquetFileFormat,
    options = Map.empty)(spark) with InsertableRelation {
  override def insert(data: DataFrame, overwrite: Boolean): Unit = {
    require(paths.length == 1, s"Cannot insert into the paths ${paths.mkString(", ")}")
    data.write.mode(if (overwrite) SaveMode.Overwrite else SaveMode.Append)
      .parquet(paths.head.toString)
  }
}

/**
 * A test source whose relation is an [[InsertableRelation]] that is not a file source relation.
 * An insert into it keeps no data. The relation does not override `toString`, so its string is
 * its class name and an object hash, which changes from run to run.
 */
class PlainInsertableSource extends SchemaRelationProvider {
  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      schema: StructType): BaseRelation = new PlainInsertableRelation(schema, sqlContext)
}

class PlainInsertableRelation(
    override val schema: StructType,
    @transient override val sqlContext: SQLContext)
  extends BaseRelation with InsertableRelation {
  override def insert(data: DataFrame, overwrite: Boolean): Unit = {}
}

/**
 * A catalog whose only table, `ns.dim`, is [[WritableLookupOnlyTable]]. Register it under
 * [[WritableLookupOnlyTableCatalog.NAME]], the catalog that
 * [[LookupOnlyTableCatalogOptionsSource]] reads the table from.
 */
class WritableLookupOnlyTableCatalog extends TableCatalog {
  private var catalogName: String = _

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit =
    catalogName = name
  override def name(): String = catalogName
  override def listTables(namespace: Array[String]): Array[Identifier] =
    Array(WritableLookupOnlyTableCatalog.IDENTIFIER)
  override def loadTable(ident: Identifier): Table =
    if (ident == WritableLookupOnlyTableCatalog.IDENTIFIER) {
      WritableLookupOnlyTable
    } else {
      throw new NoSuchTableException(ident.namespace().mkString("."), ident.name())
    }
  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    throw new UnsupportedOperationException()
  override def dropTable(ident: Identifier): Boolean = throw new UnsupportedOperationException()
  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    throw new UnsupportedOperationException()
}

object WritableLookupOnlyTableCatalog {
  val NAME = "lookup_only_cat"
  val IDENTIFIER: Identifier = Identifier.of(Array("ns"), "dim")
}

/**
 * A table that only an external lookup join can read, as [[SimpleExternalLookupTable]], and that
 * a statement can write. Spark builds no write for it in the tests that use it: their statements
 * fail analysis.
 */
object WritableLookupOnlyTable extends Table with SupportsRead with SupportsWrite {
  override def name(): String = "WritableLookupOnlyTable"
  override def schema(): StructType = SimpleExternalLookupDataSource.outputSchema
  override def capabilities(): java.util.Set[TableCapability] =
    java.util.EnumSet.of(TableCapability.EXTERNAL_LOOKUP, TableCapability.BATCH_WRITE)
  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    SimpleExternalLookupTable.newScanBuilder(options)
  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
    throw new UnsupportedOperationException(s"No write of ${name()} is expected")
}

/**
 * A source that reads [[WritableLookupOnlyTable]] through its catalog. A DataFrame read of a
 * lookup-only table with it is an `ExternalLookupRelation` of a DSv2 relation that has the catalog
 * and the identifier of the table.
 */
class LookupOnlyTableCatalogOptionsSource extends SupportsCatalogOptions {
  override def inferSchema(options: CaseInsensitiveStringMap): StructType =
    SimpleExternalLookupDataSource.outputSchema
  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: java.util.Map[String, String]): Table = WritableLookupOnlyTable
  override def extractIdentifier(options: CaseInsensitiveStringMap): Identifier =
    WritableLookupOnlyTableCatalog.IDENTIFIER
  override def extractCatalog(options: CaseInsensitiveStringMap): String =
    WritableLookupOnlyTableCatalog.NAME
}
