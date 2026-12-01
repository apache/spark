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

import java.io.{File, PrintWriter}
import java.net.URI
import java.util.TimeZone
import java.util.concurrent.TimeUnit

import scala.collection.mutable

import org.apache.spark.sql.catalyst.{InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.MultiInstanceRelation
import org.apache.spark.sql.catalyst.catalog.CatalogColumnStat
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, AttributeReference}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.{DateTimeTestUtils, DateTimeUtils}
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.{withDefaultTimeZone, PST, UTC}
import org.apache.spark.sql.catalyst.util.DateTimeUtils.{getZoneId, TimeZoneUTC}
import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils.nanosVal
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.timestamp_seconds
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.test.SQLTestData.ArrayData
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils


/**
 * End-to-end suite testing statistics collection and use on both entire table and columns.
 */
class StatisticsCollectionSuite extends StatisticsCollectionTestBase with SharedSparkSession {
  import testImplicits._

  test("estimates the size of a limit 0 on outer join") {
    withTempView("test") {
      Seq(("one", 1), ("two", 2), ("three", 3), ("four", 4)).toDF("k", "v")
        .createOrReplaceTempView("test")
      val df1 = spark.table("test")
      val df2 = spark.table("test").limit(0)
      val df = df1.join(df2, Seq("k"), "left")

      val sizes = df.queryExecution.analyzed.collect { case g: Join =>
        g.stats.sizeInBytes
      }

      assert(sizes.size === 1, s"number of Join nodes is wrong:\n ${df.queryExecution}")
      assert(sizes.head === BigInt(128),
        s"expected exact size 96 for table 'test', got: ${sizes.head}")
    }
  }

  test("analyzing views is not supported") {
    val tableName = "tbl"
    withTable(tableName) {
      spark.range(10).write.saveAsTable(tableName)
      val viewName = "view"
      withView(viewName) {
        sql(s"CREATE VIEW $viewName AS SELECT * FROM $tableName")
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ANALYZE TABLE $viewName COMPUTE STATISTICS")
          },
          condition = "UNSUPPORTED_FEATURE.ANALYZE_VIEW",
          parameters = Map.empty
        )
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ANALYZE TABLE $viewName COMPUTE STATISTICS FOR COLUMNS id")
          },
          condition = "UNSUPPORTED_FEATURE.ANALYZE_VIEW",
          parameters = Map.empty
        )
      }
    }
  }

  test("statistics collection of a table with zero column") {
    val table_no_cols = "table_no_cols"
    withTable(table_no_cols) {
      val rddNoCols = sparkContext.parallelize(1 to 10).map(_ => Row.empty)
      val dfNoCols = spark.createDataFrame(rddNoCols, StructType(Seq.empty))
      dfNoCols.write.format("json").saveAsTable(table_no_cols)
      sql(s"ANALYZE TABLE $table_no_cols COMPUTE STATISTICS")
      checkTableStats(table_no_cols, hasSizeInBytes = true, expectedRowCounts = Some(10))
    }
  }

  test("analyze empty table") {
    val table = "emptyTable"
    withTable(table) {
      val df = Seq.empty[Int].toDF("key")
      df.write.format("json").saveAsTable(table)
      sql(s"ANALYZE TABLE $table COMPUTE STATISTICS noscan")
      val fetchedStats1 = checkTableStats(table, hasSizeInBytes = true, expectedRowCounts = None)
      assert(fetchedStats1.get.sizeInBytes == 0)
      sql(s"ANALYZE TABLE $table COMPUTE STATISTICS")
      val fetchedStats2 = checkTableStats(table, hasSizeInBytes = true, expectedRowCounts = Some(0))
      assert(fetchedStats2.get.sizeInBytes == 0)

      val expectedColStat =
        "key" -> CatalogColumnStat(Some(0), None, None, Some(0),
          Some(IntegerType.defaultSize), Some(IntegerType.defaultSize))

      // There won't be histogram for empty column.
      Seq("true", "false").foreach { histogramEnabled =>
        withSQLConf(SQLConf.HISTOGRAM_ENABLED.key -> histogramEnabled) {
          checkColStats(df, mutable.LinkedHashMap(expectedColStat))
        }
      }
    }
  }

  test("analyze column command - unsupported types and invalid columns") {
    val tableName = "column_stats_test1"
    withTable(tableName) {
      Seq(ArrayData(Seq(1, 2, 3), Seq(Seq(1, 2, 3)))).toDF().write.saveAsTable(tableName)

      // Test unsupported data types
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS data")
        },
        condition = "UNSUPPORTED_FEATURE.ANALYZE_UNSUPPORTED_COLUMN_TYPE",
        parameters = Map(
          "columnType" -> "\"ARRAY<INT>\"",
          "columnName" -> "`data`",
          "tableName" -> "`spark_catalog`.`default`.`column_stats_test1`"
        )
      )

      // Test invalid columns
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS some_random_column")
        },
        condition = "COLUMN_NOT_FOUND",
        parameters = Map(
          "colName" -> "`some_random_column`",
          "caseSensitiveConfig" -> "\"spark.sql.caseSensitive\""
        )
      )
    }
  }

  test("SPARK-59273: collect CHAR/VARCHAR column statistics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val tableName = "char_varchar_column_stats"
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName(c CHAR(3), v VARCHAR(3)) USING parquet")
        sql(s"INSERT INTO $tableName VALUES ('a', 'x'), ('bb', 'yz'), (NULL, NULL)")
        sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS c, v")

        val columnStats = getCatalogTable(tableName).stats.get.colStats
        assert(columnStats.keySet === Set("c", "v"))
        assert(columnStats("c").distinctCount.contains(BigInt(2)))
        assert(columnStats("v").distinctCount.contains(BigInt(2)))
        assert(columnStats("c").nullCount.contains(BigInt(1)))
        assert(columnStats("v").nullCount.contains(BigInt(1)))
      }
    }
  }

  test("SPARK-59273: CBO plans CHAR/VARCHAR predicates after ANALYZE") {
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.CBO_ENABLED.key -> "true") {
      val tableName = "char_varchar_cbo_stats"
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName(c CHAR(3), v VARCHAR(3)) USING parquet")
        sql(s"INSERT INTO $tableName VALUES ('a', 'x'), ('bb', 'yz'), (NULL, NULL)")
        sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS c, v")

        // CBO FilterEstimation used to throw a MatchError on CharType/VarcharType after ANALYZE.
        sql(s"SELECT c FROM $tableName WHERE c = 'a'").collect()
        sql(s"SELECT c FROM $tableName WHERE c IN ('a  ', 'bb ')").collect()
        sql(s"SELECT v FROM $tableName WHERE v IN ('x', 'yz')").collect()
        sql(s"SELECT v FROM $tableName WHERE v > 'x'").collect()

        checkAnswer(
          sql(s"SELECT v FROM $tableName WHERE v IN ('x', 'yz')"),
          Row("x") :: Row("yz") :: Nil)
        checkAnswer(
          sql(s"SELECT v FROM $tableName WHERE v > 'x'"),
          Row("yz"))
      }
    }
  }

  private def estimatedRows(query: String)(
      pick: PartialFunction[LogicalPlan, LogicalPlan]): Option[BigInt] = {
    val plan = sql(query).queryExecution.optimizedPlan
    plan.collectFirst(pick).getOrElse(fail(s"no matching node in\n${plan.treeString}"))
      .stats.rowCount
  }

  test("SPARK-60810: CBO keeps CHAR column statistics through read-side padding") {
    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      val tableName = "char_read_side_padding_stats"
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName(c CHAR(5)) USING parquet")
        sql(s"INSERT INTO $tableName SELECT CAST(id % 10 AS STRING) FROM range(1000)")
        sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS c")

        // Above the padding Project, which carries the column's statistics.
        assert(estimatedRows(s"SELECT c, count(*) FROM $tableName GROUP BY c") {
          case a: Aggregate => a
        }.contains(BigInt(10)))
        // Pushed below it, where the predicate compares the padding expression itself.
        assert(estimatedRows(s"SELECT * FROM $tableName WHERE c = '3'") {
          case f: Filter => f
        }.contains(BigInt(100)))
        assert(estimatedRows(s"SELECT * FROM $tableName WHERE c IN ('3', '4')") {
          case f: Filter => f
        }.contains(BigInt(200)))
      }
    }
  }

  test("SPARK-60810: CBO plans an outer join on CHAR columns that hold only nulls") {
    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable("char_nulls_a", "char_nulls_b", "char_nulls_c") {
        Seq("char_nulls_a", "char_nulls_b").foreach { t =>
          sql(s"CREATE TABLE $t(id INT, c CHAR(5)) USING parquet")
          sql(s"INSERT INTO $t SELECT CAST(id AS INT), CAST(NULL AS STRING) FROM range(10)")
          sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR COLUMNS id, c")
        }
        sql("CREATE TABLE char_nulls_c(x INT) USING parquet")
        sql("INSERT INTO char_nulls_c VALUES (1)")
        sql("ANALYZE TABLE char_nulls_c COMPUTE STATISTICS FOR COLUMNS x")

        // The padded keys carry a distinct count of 0 on both sides, so they match no rows and
        // the full outer join keeps the rows of both sides.
        val df = sql(
          """SELECT * FROM (
            |  SELECT a.id AS aid, b.id AS bid
            |  FROM char_nulls_a a FULL OUTER JOIN char_nulls_b b ON a.c = b.c) j
            |CROSS JOIN char_nulls_c""".stripMargin)
        val plan = df.queryExecution.optimizedPlan
        val fullOuter = plan.collectFirst {
          case j: Join if j.joinType == org.apache.spark.sql.catalyst.plans.FullOuter => j
        }.getOrElse(fail(s"no full outer join in\n${plan.treeString}"))
        assert(fullOuter.stats.rowCount.contains(BigInt(20)), plan.treeString)
        checkAnswer(df.selectExpr("count(*)"), Row(20))
      }
    }
  }

  test("SPARK-60810: partition pruning estimates a filter on a CHAR partition column") {
    withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      val tableName = "char_partition_pruning_stats"
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName(v INT, p CHAR(5)) USING parquet PARTITIONED BY (p)")
        sql(s"INSERT INTO $tableName SELECT CAST(id AS INT), CAST(id % 10 AS STRING) " +
          "FROM range(1000)")
        sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS v, p")

        // PruneFileSourcePartitions estimates the pushed-down partition filter, which compares
        // the padding expression, and saves the result as the pruned relation's statistics.
        val plan = sql(s"SELECT * FROM $tableName WHERE p = '3'").queryExecution.optimizedPlan
        val prunedStats = plan.collectFirst {
          case l: LogicalRelation => l.catalogTable.flatMap(_.stats)
        }.flatten.getOrElse(fail(s"no catalog statistics in\n${plan.treeString}"))
        assert(prunedStats.rowCount.contains(BigInt(100)), plan.treeString)
      }
    }
  }

  // Both make CHAR and VARCHAR first-class types, which a comparison with a STRING casts.
  private val firstClassCharVarcharConfs = Seq(
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO)

  // 1000 rows of 10 distinct 5-character values, which CHAR(5) stores without padding, so that
  // the predicates below match the same rows for CHAR(5), VARCHAR(5) and STRING.
  private val fiveCharValues = "CAST(10000 + id % 10 AS STRING) FROM range(1000)"

  /** Asserts the estimated row count of the node `pick` selects and the query's row count. */
  private def checkRows(query: String, expectedRows: Long, clue: String)(
      pick: PartialFunction[LogicalPlan, LogicalPlan]): Unit = {
    assert(estimatedRows(query)(pick).contains(BigInt(expectedRows)), s"$clue, $query")
    assert(sql(query).count() == expectedRows, s"$clue, $query")
  }

  test("SPARK-60830: CBO keeps CHAR/VARCHAR column statistics as first-class types") {
    for (mode <- firstClassCharVarcharConfs; colType <- Seq("CHAR(5)", "VARCHAR(5)")) {
      withSQLConf(SQLConf.CBO_ENABLED.key -> "true", mode.key -> "true") {
        val tableName = "char_varchar_first_class_stats"
        val stringTable = "char_varchar_first_class_strings"
        withTable(tableName, stringTable) {
          sql(s"CREATE TABLE $tableName(c $colType) USING parquet")
          sql(s"CREATE TABLE $stringTable(s STRING) USING parquet")
          Seq(tableName, stringTable).foreach { t =>
            sql(s"INSERT INTO $t SELECT $fiveCharValues")
          }
          sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS c")
          sql(s"ANALYZE TABLE $stringTable COMPUTE STATISTICS FOR COLUMNS s")

          val clue = s"${mode.key}, $colType"
          checkRows(s"SELECT c, count(*) FROM $tableName GROUP BY c", 10, clue) {
            case a: Aggregate => a
          }
          Seq("c = '10003'" -> 100, "c IN ('10003', '10004')" -> 200, "c IS NULL" -> 0).foreach {
            case (condition, expectedRows) =>
              checkRows(s"SELECT * FROM $tableName WHERE $condition", expectedRows, clue) {
                case f: Filter => f
              }
          }
          // The join key of the CHAR/VARCHAR column is cast to STRING, on either side.
          Seq(s"$tableName JOIN $stringTable ON c = s", s"$stringTable JOIN $tableName ON s = c")
            .foreach { join =>
              checkRows(s"SELECT * FROM $join", 100000, clue) { case j: Join => j }
            }
          // So is the column in a union with a STRING column.
          checkRows(s"SELECT k, count(*) FROM (SELECT c AS k FROM $tableName UNION ALL " +
              s"SELECT s FROM $stringTable) GROUP BY k", 10, clue) {
            case a: Aggregate => a
          }
        }
      }
    }
  }

  test("SPARK-60830: CBO keeps CHAR/VARCHAR column statistics through an explicit cast") {
    // Without first-class CHAR/VARCHAR types, SimplifyCasts keeps a cast to STRING of a VARCHAR
    // column and of a CHAR join key. Other CHAR predicates are pushed below the padding Project.
    Seq("CHAR(5)", "VARCHAR(5)").foreach { colType =>
      withSQLConf(
          SQLConf.CBO_ENABLED.key -> "true",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        val tableName = "char_varchar_explicit_cast_stats"
        val stringTable = "char_varchar_explicit_cast_strings"
        withTable(tableName, stringTable) {
          sql(s"CREATE TABLE $tableName(c $colType) USING parquet")
          sql(s"CREATE TABLE $stringTable(s STRING) USING parquet")
          Seq(tableName, stringTable).foreach { t =>
            sql(s"INSERT INTO $t SELECT $fiveCharValues")
          }
          sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS c")
          sql(s"ANALYZE TABLE $stringTable COMPUTE STATISTICS FOR COLUMNS s")

          checkRows(s"SELECT * FROM $tableName WHERE CAST(c AS STRING) = '10003'", 100,
              colType) {
            case f: Filter => f
          }
          checkRows(s"SELECT * FROM $tableName JOIN $stringTable ON CAST(c AS STRING) = s",
              100000, colType) {
            case j: Join => j
          }
          checkRows(s"SELECT k, count(*) FROM (SELECT CAST(c AS STRING) AS k FROM $tableName) " +
              "GROUP BY k", 10, colType) {
            case a: Aggregate => a
          }
        }
      }
    }
  }

  test("SPARK-60830: a join side unique on a CHAR/VARCHAR column stays unique through a cast") {
    // The key is cast to STRING by the comparison under either conf, and explicitly otherwise.
    val modes = firstClassCharVarcharConfs.map(c => Seq(c.key -> "true") -> "s = g.c") :+
      (Seq.empty[(String, String)] -> "s = CAST(g.c AS STRING)")
    for ((modeConfs, condition) <- modes; cbo <- Seq("true", "false");
         colType <- Seq("CHAR(5)", "VARCHAR(5)")) {
      withSQLConf(Seq(SQLConf.CBO_ENABLED.key -> cbo) ++ modeConfs: _*) {
        val tableName = "char_varchar_unique_join_key"
        val stringTable = "char_varchar_unique_join_strings"
        withTable(tableName, stringTable) {
          sql(s"CREATE TABLE $tableName(c $colType) USING parquet")
          sql(s"CREATE TABLE $stringTable(s STRING) USING parquet")
          Seq(tableName, stringTable).foreach { t =>
            sql(s"INSERT INTO $t SELECT $fiveCharValues")
          }
          val clue = s"$modeConfs, CBO $cbo, $colType"
          val grouped = s"(SELECT c FROM $tableName GROUP BY c) g"
          // The left outer join with the unique side adds no rows, so it is removed.
          val leftJoin = sql(s"SELECT s FROM $stringTable LEFT JOIN $grouped ON $condition")
          assert(leftJoin.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.isEmpty,
            clue)
          assert(leftJoin.count() == 1000, clue)
          // The size-only estimate of the inner join is the sum of the sides, not their product.
          val join = sql(s"SELECT * FROM $stringTable JOIN $grouped ON $condition")
            .queryExecution.optimizedPlan.collectFirst { case j: Join => j }
            .getOrElse(fail(s"no join, $clue"))
          assert(join.stats.sizeInBytes ==
            join.left.stats.sizeInBytes + join.right.stats.sizeInBytes, clue)
          // A left join with a side that projects the cast is removed as well.
          val projected = sql(s"SELECT s FROM $stringTable LEFT JOIN " +
            s"(SELECT CAST(c AS STRING) AS k FROM $tableName GROUP BY c) g ON s = g.k")
          assert(projected.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.isEmpty,
            clue)
          assert(projected.count() == 1000, clue)
        }
      }
    }
  }

  test("SPARK-60830: partition pruning estimates a filter on a first-class CHAR/VARCHAR column") {
    for (mode <- firstClassCharVarcharConfs; colType <- Seq("CHAR(5)", "VARCHAR(5)")) {
      withSQLConf(SQLConf.CBO_ENABLED.key -> "true", mode.key -> "true") {
        val tableName = "char_varchar_partition_pruning_stats"
        withTable(tableName) {
          sql(s"CREATE TABLE $tableName(v INT, p $colType) USING parquet PARTITIONED BY (p)")
          sql(s"INSERT INTO $tableName SELECT CAST(id AS INT), $fiveCharValues")
          sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS v, p")

          val query = s"SELECT * FROM $tableName WHERE p = '10003'"
          val plan = sql(query).queryExecution.optimizedPlan
          val prunedStats = plan.collectFirst {
            case l: LogicalRelation => l.catalogTable.flatMap(_.stats)
          }.flatten.getOrElse(fail(s"no catalog statistics in\n${plan.treeString}"))
          assert(prunedStats.rowCount.contains(BigInt(100)), s"${mode.key}, $colType")
          assert(sql(query).count() == 100, s"${mode.key}, $colType")
        }
      }
    }
  }

  test("test table-level statistics for data source table") {
    val tableName = "tbl"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName(i INT, j STRING) USING parquet")
      Seq(1 -> "a", 2 -> "b").toDF("i", "j").write.mode("overwrite").insertInto(tableName)

      // noscan won't count the number of rows
      sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS noscan")
      checkTableStats(tableName, hasSizeInBytes = true, expectedRowCounts = None)

      // without noscan, we count the number of rows
      sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS")
      checkTableStats(tableName, hasSizeInBytes = true, expectedRowCounts = Some(2))
    }
  }

  test("SPARK-15392: DataFrame created from RDD should not be broadcasted") {
    val rdd = sparkContext.range(1, 100).map(i => Row(i, i))
    val df = spark.createDataFrame(rdd, new StructType().add("a", LongType).add("b", LongType))
    assert(df.queryExecution.analyzed.stats.sizeInBytes >
      spark.sessionState.conf.autoBroadcastJoinThreshold)
    assert(df.selectExpr("a").queryExecution.analyzed.stats.sizeInBytes >
      spark.sessionState.conf.autoBroadcastJoinThreshold)
  }

  test("column stats round trip serialization") {
    // Make sure we serialize and then deserialize and we will get the result data
    val df = data.toDF(stats.keys.toSeq :+ "carray" : _*)
    Seq(stats, statsWithHgms).foreach { s =>
      s.zip(df.schema).foreach { case ((k, v), field) =>
        withClue(s"column $k with type ${field.dataType}") {
          val roundtrip = CatalogColumnStat.fromMap("table_is_foo", field.name, v.toMap(k))
          assert(roundtrip == Some(v))
        }
      }
    }
  }

  test("SPARK-33812: column stats round trip serialization with splitting histogram property") {
    withSQLConf(SQLConf.HIVE_TABLE_PROPERTY_LENGTH_THRESHOLD.key -> "10") {
      statsWithHgms.foreach { case (k, v) =>
        val roundtrip = CatalogColumnStat.fromMap("t", k, v.toMap(k))
        assert(roundtrip == Some(v))
      }
    }
  }

  test("analyze column command - result verification") {
    // (data.head.productArity - 1) because the last column does not support stats collection.
    assert(stats.size == data.head.productArity - 1)
    val df = data.toDF(stats.keys.toSeq :+ "carray" : _*)
    checkColStats(df, stats)

    // test column stats with histograms
    withSQLConf(SQLConf.HISTOGRAM_ENABLED.key -> "true", SQLConf.HISTOGRAM_NUM_BINS.key -> "2") {
      checkColStats(df, statsWithHgms)
    }
  }

  test("column stats collection for null columns") {
    val dataTypes: Seq[(DataType, Int)] = Seq(
      BooleanType, ByteType, ShortType, IntegerType, LongType,
      DoubleType, FloatType, DecimalType.SYSTEM_DEFAULT,
      StringType, BinaryType, DateType, TimestampType
    ).zipWithIndex

    val df = sql("select " + dataTypes.map { case (tpe, idx) =>
      s"cast(null as ${tpe.sql}) as col$idx"
    }.mkString(", "))

    val expectedColStats = dataTypes.map { case (tpe, idx) =>
      (s"col$idx", CatalogColumnStat(Some(0), None, None, Some(1),
        Some(tpe.defaultSize.toLong), Some(tpe.defaultSize.toLong)))
    }

    // There won't be histograms for null columns.
    Seq("true", "false").foreach { histogramEnabled =>
      withSQLConf(SQLConf.HISTOGRAM_ENABLED.key -> histogramEnabled) {
        checkColStats(df, mutable.LinkedHashMap(expectedColStats: _*))
      }
    }
  }

  test("SPARK-25028: column stats collection for null partitioning columns") {
    val table = "analyze_partition_with_null"
    withTempDir { dir =>
      withTable(table) {
        sql(s"""
             |CREATE TABLE $table (value string, name string)
             |USING PARQUET
             |PARTITIONED BY (name)
             |LOCATION '${dir.toURI}'""".stripMargin)
        val df = Seq(("a", null), ("b", null)).toDF("value", "name")
        df.write.mode("overwrite").insertInto(table)
        sql(s"ANALYZE TABLE $table PARTITION (name) COMPUTE STATISTICS")
        val partitions = spark.sessionState.catalog.listPartitions(TableIdentifier(table))
        assert(partitions.head.stats.get.rowCount.get == 2)
      }
    }
  }

  test("number format in statistics") {
    val numbers = Seq(
      BigInt(0) -> (("0.0 B", "0")),
      BigInt(100) -> (("100.0 B", "100")),
      BigInt(2047) -> (("2047.0 B", "2.05E+3")),
      BigInt(2048) -> (("2.0 KiB", "2.05E+3")),
      BigInt(3333333) -> (("3.2 MiB", "3.33E+6")),
      BigInt(4444444444L) -> (("4.1 GiB", "4.44E+9")),
      BigInt(5555555555555L) -> (("5.1 TiB", "5.56E+12")),
      BigInt(6666666666666666L) -> (("5.9 PiB", "6.67E+15")),
      BigInt(1L << 10 ) * (1L << 60) -> (("1024.0 EiB", "1.18E+21")),
      BigInt(1L << 11) * (1L << 60) -> (("2.36E+21 B", "2.36E+21"))
    )
    numbers.foreach { case (input, (expectedSize, expectedRows)) =>
      val stats = Statistics(sizeInBytes = input, rowCount = Some(input))
      val expectedString = s"sizeInBytes=$expectedSize, rowCount=$expectedRows"
      assert(stats.simpleString == expectedString)
    }
  }

  test("change stats after set location command") {
    val table = "change_stats_set_location_table"
    val tableLoc = new File(spark.sessionState.catalog.defaultTablePath(TableIdentifier(table)))
    Seq(false, true).foreach { autoUpdate =>
      withSQLConf(SQLConf.AUTO_SIZE_UPDATE_ENABLED.key -> autoUpdate.toString) {
        withTable(table) {
          spark.range(100).select($"id", $"id" % 5 as "value").write.saveAsTable(table)
          // analyze to get initial stats
          sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR COLUMNS id, value")
          val fetched1 = checkTableStats(
            table, hasSizeInBytes = true, expectedRowCounts = Some(100))
          assert(fetched1.get.sizeInBytes > 0)
          assert(fetched1.get.colStats.size == 2)

          // set location command
          val initLocation = spark.sessionState.catalog.getTableMetadata(TableIdentifier(table))
            .storage.locationUri.get.toString
          withTempDir { newLocation =>
            sql(s"ALTER TABLE $table SET LOCATION '${newLocation.toURI.toString}'")
            if (autoUpdate) {
              val fetched2 = checkTableStats(table, hasSizeInBytes = true, expectedRowCounts = None)
              assert(fetched2.get.sizeInBytes == 0)
              assert(fetched2.get.colStats.isEmpty)

              // set back to the initial location
              sql(s"ALTER TABLE $table SET LOCATION '$initLocation'")
              val fetched3 = checkTableStats(table, hasSizeInBytes = true, expectedRowCounts = None)
              assert(fetched3.get.sizeInBytes == fetched1.get.sizeInBytes)
            } else {
              checkTableStats(table, hasSizeInBytes = false, expectedRowCounts = None)
              // SPARK-19724: clean up the previous table location.
              waitForTasksToFinish()
              Utils.deleteRecursively(tableLoc)
            }
          }
        }
      }
    }
  }

  test("change stats after insert command for datasource table") {
    val table = "change_stats_insert_datasource_table"
    Seq(false, true).foreach { autoUpdate =>
      withSQLConf(SQLConf.AUTO_SIZE_UPDATE_ENABLED.key -> autoUpdate.toString) {
        withTable(table) {
          sql(s"CREATE TABLE $table (i int, j string) USING PARQUET")
          // analyze to get initial stats
          sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR COLUMNS i, j")
          val fetched1 = checkTableStats(table, hasSizeInBytes = true, expectedRowCounts = Some(0))
          assert(fetched1.get.sizeInBytes == 0)
          assert(fetched1.get.colStats.size == 2)

          // table lookup will make the table cached
          spark.table(table)
          assert(isTableInCatalogCache(table))

          // insert into command
          sql(s"INSERT INTO TABLE $table SELECT 1, 'abc'")
          if (autoUpdate) {
            val fetched2 = checkTableStats(table, hasSizeInBytes = true, expectedRowCounts = None)
            assert(fetched2.get.sizeInBytes > 0)
            assert(fetched2.get.colStats.isEmpty)
          } else {
            checkTableStats(table, hasSizeInBytes = false, expectedRowCounts = None)
          }

          // check that tableRelationCache inside the catalog was invalidated after insert
          assert(!isTableInCatalogCache(table))
        }
      }
    }
  }

  test("auto gather stats after insert command") {
    val table = "change_stats_insert_datasource_table"
    Seq(false, true).foreach { autoUpdate =>
      withSQLConf(SQLConf.AUTO_SIZE_UPDATE_ENABLED.key -> autoUpdate.toString) {
        withTable(table) {
          sql(s"CREATE TABLE $table (i int, j string) USING PARQUET")
          // insert into command
          sql(s"INSERT INTO TABLE $table SELECT 1, 'abc'")
          val stats = getCatalogTable(table).stats
          if (autoUpdate) {
            assert(stats.isDefined)
            assert(stats.get.sizeInBytes >= 0)
          } else {
            assert(stats.isEmpty)
          }
        }
      }
    }
  }

  test("invalidation of tableRelationCache after inserts") {
    val table = "invalidate_catalog_cache_table"
    Seq(false, true).foreach { autoUpdate =>
      withSQLConf(SQLConf.AUTO_SIZE_UPDATE_ENABLED.key -> autoUpdate.toString) {
        withTable(table) {
          spark.range(100).write.saveAsTable(table)
          sql(s"ANALYZE TABLE $table COMPUTE STATISTICS")
          spark.table(table)
          val initialSizeInBytes = getTableFromCatalogCache(table).stats.sizeInBytes
          spark.range(100).write.mode(SaveMode.Append).saveAsTable(table)
          spark.table(table)
          assert(getTableFromCatalogCache(table).stats.sizeInBytes == 2 * initialSizeInBytes)
        }
      }
    }
  }

  test("invalidation of tableRelationCache after alter table add partition") {
    val table = "invalidate_catalog_cache_table"
    Seq(false, true).foreach { autoUpdate =>
      withSQLConf(SQLConf.AUTO_SIZE_UPDATE_ENABLED.key -> autoUpdate.toString) {
        withTempDir { dir =>
          withTable(table) {
            val path = dir.getCanonicalPath
            sql(s"""
              |CREATE TABLE $table (col1 int, col2 int)
              |USING PARQUET
              |PARTITIONED BY (col2)
              |LOCATION '${dir.toURI}'""".stripMargin)
            sql(s"ANALYZE TABLE $table COMPUTE STATISTICS")
            spark.table(table)
            assert(getTableFromCatalogCache(table).stats.sizeInBytes == 0)
            spark.catalog.recoverPartitions(table)
            val df = Seq((1, 2), (1, 2)).toDF("col2", "col1")
            df.write.parquet(s"$path/col2=1")
            sql(s"ALTER TABLE $table ADD PARTITION (col2=1) LOCATION '${dir.toURI}'")
            spark.table(table)
            val cachedTable = getTableFromCatalogCache(table)
            val cachedTableSizeInBytes = cachedTable.stats.sizeInBytes
            val defaultSizeInBytes = conf.defaultSizeInBytes
            if (autoUpdate) {
              assert(cachedTableSizeInBytes != defaultSizeInBytes && cachedTableSizeInBytes > 0)
            } else {
              assert(cachedTableSizeInBytes == defaultSizeInBytes)
            }
          }
        }
      }
    }
  }

  test("Simple queries must be working, if CBO is turned on") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      withTable("TBL1", "TBL") {
        import org.apache.spark.sql.functions._
        val df = spark.range(1000L).select($"id",
          $"id" * 2 as "FLD1",
          $"id" * 12 as "FLD2",
          lit(null).cast(DoubleType) + $"id" as "fld3")
        df.write
          .mode(SaveMode.Overwrite)
          .bucketBy(10, "id", "FLD1", "FLD2")
          .sortBy("id", "FLD1", "FLD2")
          .saveAsTable("TBL")
        sql("ANALYZE TABLE TBL COMPUTE STATISTICS ")
        sql("ANALYZE TABLE TBL COMPUTE STATISTICS FOR COLUMNS ID, FLD1, FLD2, FLD3")
        val df2 = spark.sql(
          """
             |SELECT t1.id, t1.fld1, t1.fld2, t1.fld3
             |FROM tbl t1
             |JOIN tbl t2 on t1.id=t2.id
             |WHERE  t1.fld3 IN (-123.23,321.23)
          """.stripMargin)
        df2.createTempView("TBL2")
        sql("SELECT * FROM tbl2 WHERE fld3 IN (0,1)  ").queryExecution.executedPlan
      }
    }
  }

  test("store and retrieve column stats in different time zones") {
    val (start, end) = (0, TimeUnit.DAYS.toSeconds(2))

    def checkTimestampStats(
        t: DataType,
        srcTimeZone: TimeZone,
        dstTimeZone: TimeZone)(checker: ColumnStat => Unit): Unit = {
      val table = "time_table"
      val column = "T"
      val original = TimeZone.getDefault
      try {
        withTable(table) {
          TimeZone.setDefault(srcTimeZone)
          spark.range(start, end)
            .select(timestamp_seconds($"id").cast(t).as(column))
            .write.saveAsTable(table)
          sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR COLUMNS $column")

          TimeZone.setDefault(dstTimeZone)
          val stats = getCatalogTable(table)
            .stats.get.colStats(column).toPlanStat(column, t)
          checker(stats)
        }
      } finally {
        TimeZone.setDefault(original)
      }
    }

    DateTimeTestUtils.outstandingZoneIds.foreach { zid =>
      val timeZone = TimeZone.getTimeZone(zid)
      checkTimestampStats(DateType, TimeZoneUTC, timeZone) { stats =>
        assert(stats.min.get.asInstanceOf[Int] == TimeUnit.SECONDS.toDays(start))
        assert(stats.max.get.asInstanceOf[Int] == TimeUnit.SECONDS.toDays(end - 1))
      }
      checkTimestampStats(TimestampType, TimeZoneUTC, timeZone) { stats =>
        assert(stats.min.get.asInstanceOf[Long] == TimeUnit.SECONDS.toMicros(start))
        assert(stats.max.get.asInstanceOf[Long] == TimeUnit.SECONDS.toMicros(end - 1))
      }
    }
  }

  private def checkDescTimestampColStats(
      tableName: String,
      timestampColumn: String,
      expectedMinTimestamp: String,
      expectedMaxTimestamp: String): Unit = {

    def extractColumnStatsFromDesc(statsName: String, rows: Array[Row]): String = {
      rows.collect {
        case r: Row if r.getString(0) == statsName =>
          r.getString(1)
      }.head
    }

    val descTsCol = sql(s"DESC FORMATTED $tableName $timestampColumn").collect()
    assert(extractColumnStatsFromDesc("min", descTsCol) == expectedMinTimestamp)
    assert(extractColumnStatsFromDesc("max", descTsCol) == expectedMaxTimestamp)
  }

  test("SPARK-38140: describe column stats (min, max) for timestamp column: desc results should " +
    "be consistent with the written value if writing and desc happen in the same time zone") {

    val zoneIdAndOffsets =
      Seq((UTC, "+0000"), (PST, "-0800"), (getZoneId("Asia/Hong_Kong"), "+0800"))

    zoneIdAndOffsets.foreach { case (zoneId, offset) =>
      withDefaultTimeZone(zoneId) {
        val table = "insert_desc_same_time_zone"
        val tsCol = "timestamp_typed_col"
        withTable(table) {
          val minTimestamp = "make_timestamp(2022, 1, 1, 0, 0, 1.123456)"
          val maxTimestamp = "make_timestamp(2022, 1, 3, 0, 0, 2.987654)"
          sql(s"CREATE TABLE $table ($tsCol Timestamp) USING parquet")
          sql(s"INSERT INTO $table VALUES $minTimestamp, $maxTimestamp")
          sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR ALL COLUMNS")

          checkDescTimestampColStats(
            tableName = table,
            timestampColumn = tsCol,
            expectedMinTimestamp = "2022-01-01 00:00:01.123456 " + offset,
            expectedMaxTimestamp = "2022-01-03 00:00:02.987654 " + offset)
        }
      }
    }
  }

  test("SPARK-38140: describe column stats (min, max) for timestamp column: desc should show " +
    "different results if writing in UTC and desc in other time zones") {

    val table = "insert_desc_diff_time_zones"
    val tsCol = "timestamp_typed_col"

    withDefaultTimeZone(UTC) {
      withTable(table) {
        val minTimestamp = "make_timestamp(2022, 1, 1, 0, 0, 1.123456)"
        val maxTimestamp = "make_timestamp(2022, 1, 3, 0, 0, 2.987654)"
        sql(s"CREATE TABLE $table ($tsCol Timestamp) USING parquet")
        sql(s"INSERT INTO $table VALUES $minTimestamp, $maxTimestamp")
        sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR ALL COLUMNS")

        checkDescTimestampColStats(
          tableName = table,
          timestampColumn = tsCol,
          expectedMinTimestamp = "2022-01-01 00:00:01.123456 +0000",
          expectedMaxTimestamp = "2022-01-03 00:00:02.987654 +0000")

        TimeZone.setDefault(DateTimeUtils.getTimeZone("PST"))
        checkDescTimestampColStats(
          tableName = table,
          timestampColumn = tsCol,
          expectedMinTimestamp = "2021-12-31 16:00:01.123456 -0800",
          expectedMaxTimestamp = "2022-01-02 16:00:02.987654 -0800")

        TimeZone.setDefault(DateTimeUtils.getTimeZone("Asia/Hong_Kong"))
        checkDescTimestampColStats(
          tableName = table,
          timestampColumn = tsCol,
          expectedMinTimestamp = "2022-01-01 08:00:01.123456 +0800",
          expectedMaxTimestamp = "2022-01-03 08:00:02.987654 +0800")
      }
    }
  }

  test("SPARK-42777: describe column stats (min, max) for timestamp_ntz column") {
    val table = "insert_desc_same_time_zone"
    val tsCol = "timestamp_ntz_typed_col"
    withTable(table) {
      val minTimestamp = "make_timestamp_ntz(2022, 1, 1, 0, 0, 1.123456)"
      val maxTimestamp = "make_timestamp_ntz(2022, 1, 3, 0, 0, 2.987654)"
      sql(s"CREATE TABLE $table ($tsCol timestamp_ntz) USING parquet")
      sql(s"INSERT INTO $table VALUES $minTimestamp, $maxTimestamp")
      sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR ALL COLUMNS")

      checkDescTimestampColStats(
        tableName = table,
        timestampColumn = tsCol,
        expectedMinTimestamp = "2022-01-01 00:00:01.123456",
        expectedMaxTimestamp = "2022-01-03 00:00:02.987654")

      // Converting TimestampNTZ catalog stats to plan stats
      val columnStat = getCatalogTable(table)
        .stats.get.colStats(tsCol).toPlanStat(tsCol, TimestampNTZType)
      assert(columnStat.min.contains(1640995201123456L))
      assert(columnStat.max.contains(1641168002987654L))
    }
  }

  test("SPARK-57812: describe column stats (min, max) for nanosecond timestamp columns") {
    withDefaultTimeZone(UTC) {
      val table = "nanos_stats_desc_time_zones"
      val ltzCol = "ltz_col"
      val ntzCol = "ntz_col"
      withTable(table) {
        sql(s"CREATE TABLE $table ($ltzCol TIMESTAMP_LTZ(9), $ntzCol TIMESTAMP_NTZ(9)) " +
          "USING parquet")
        sql(s"INSERT INTO $table VALUES " +
          "(TIMESTAMP_LTZ'2022-01-01 00:00:01.123456789', " +
          "TIMESTAMP_NTZ'2022-01-01 00:00:01.123456789'), " +
          "(TIMESTAMP_LTZ'2022-01-03 00:00:02.987654321', " +
          "TIMESTAMP_NTZ'2022-01-03 00:00:02.987654321')")
        sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR ALL COLUMNS")

        // LTZ catalog storage is always UTC; DESC re-renders it in the session time zone, so the
        // stats written above in UTC show up shifted to each zone's offset.
        Seq(
          ("UTC", "2022-01-01 00:00:01.123456789 +0000", "2022-01-03 00:00:02.987654321 +0000"),
          ("PST", "2021-12-31 16:00:01.123456789 -0800", "2022-01-02 16:00:02.987654321 -0800"),
          ("Asia/Hong_Kong",
            "2022-01-01 08:00:01.123456789 +0800", "2022-01-03 08:00:02.987654321 +0800")
        ).foreach { case (zone, expectedLtzMin, expectedLtzMax) =>
          TimeZone.setDefault(DateTimeUtils.getTimeZone(zone))
          checkDescTimestampColStats(
            tableName = table,
            timestampColumn = ltzCol,
            expectedMinTimestamp = expectedLtzMin,
            expectedMaxTimestamp = expectedLtzMax)
          // NTZ is zone-independent, so DESC shows the stored wall-clock value with no offset.
          checkDescTimestampColStats(
            tableName = table,
            timestampColumn = ntzCol,
            expectedMinTimestamp = "2022-01-01 00:00:01.123456789",
            expectedMaxTimestamp = "2022-01-03 00:00:02.987654321")
        }

        // Converting nanosecond-timestamp catalog stats to plan stats must not throw.
        val catalogStats = getCatalogTable(table).stats.get.colStats
        val ltzPlanStat = catalogStats(ltzCol).toPlanStat(ltzCol, TimestampLTZNanosType(9))
        assert(ltzPlanStat.min.isDefined && ltzPlanStat.max.isDefined)
        val ntzPlanStat = catalogStats(ntzCol).toPlanStat(ntzCol, TimestampNTZNanosType(9))
        assert(ntzPlanStat.min.isDefined && ntzPlanStat.max.isDefined)
      }
    }
  }

  test("SPARK-57812: describe column stats (min, max) for nanosecond timestamp columns " +
    "written and described in the same time zone") {
    // The test above writes in UTC, where the UTC and session time zone renderings coincide, so
    // it can't catch a write path that stores the LTZ stats string in the session time zone.
    // Here the stats are written in other zones too, and DESC in the writing zone must still
    // show the inserted wall-clock value with that zone's offset.
    val zoneIdAndOffsets =
      Seq((UTC, "+0000"), (PST, "-0800"), (getZoneId("Asia/Hong_Kong"), "+0800"))

    zoneIdAndOffsets.foreach { case (zoneId, offset) =>
      withDefaultTimeZone(zoneId) {
        val table = "nanos_stats_desc_same_time_zone"
        val ltzCol = "ltz_col"
        val ntzCol = "ntz_col"
        withTable(table) {
          sql(s"CREATE TABLE $table ($ltzCol TIMESTAMP_LTZ(9), $ntzCol TIMESTAMP_NTZ(9)) " +
            "USING parquet")
          sql(s"INSERT INTO $table VALUES " +
            "(TIMESTAMP_LTZ'2022-01-01 00:00:01.123456789', " +
            "TIMESTAMP_NTZ'2022-01-01 00:00:01.123456789'), " +
            "(TIMESTAMP_LTZ'2022-01-03 00:00:02.987654321', " +
            "TIMESTAMP_NTZ'2022-01-03 00:00:02.987654321')")
          sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR ALL COLUMNS")

          checkDescTimestampColStats(
            tableName = table,
            timestampColumn = ltzCol,
            expectedMinTimestamp = "2022-01-01 00:00:01.123456789 " + offset,
            expectedMaxTimestamp = "2022-01-03 00:00:02.987654321 " + offset)
          checkDescTimestampColStats(
            tableName = table,
            timestampColumn = ntzCol,
            expectedMinTimestamp = "2022-01-01 00:00:01.123456789",
            expectedMaxTimestamp = "2022-01-03 00:00:02.987654321")
        }
      }
    }
  }

  test("SPARK-57812: nanosecond timestamp column stats do not depend on the time parser policy") {
    withDefaultTimeZone(UTC) {
      val table = "nanos_stats_time_parser_policy"
      withTable(table) {
        sql(s"CREATE TABLE $table (ltz TIMESTAMP_LTZ(9), ntz TIMESTAMP_NTZ(9)) USING parquet")
        sql(s"INSERT INTO $table VALUES " +
          "(TIMESTAMP_LTZ'2022-01-01 00:00:01.123456789', " +
          "TIMESTAMP_NTZ'2022-01-01 00:00:01.123456789'), " +
          "(TIMESTAMP_LTZ'2022-01-03 00:00:02.987654321', " +
          "TIMESTAMP_NTZ'2022-01-03 00:00:02.987654321')")
        val expectedMin = nanosVal(1640995201123456L, 789)
        val expectedMax = nanosVal(1641168002987654L, 321)

        // The legacy formatters cannot represent nanoseconds, so stats written under any policy
        // must be readable under any other, both by DESC and by the plan stats of a CBO query.
        val policies = LegacyBehaviorPolicy.values.toSeq.map(_.toString)
        for (writePolicy <- policies; readPolicy <- policies) {
          withSQLConf(SQLConf.LEGACY_TIME_PARSER_POLICY.key -> writePolicy) {
            // Also refreshes the table, so the plan stats read below are recomputed.
            sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR ALL COLUMNS")
          }
          withSQLConf(
              SQLConf.LEGACY_TIME_PARSER_POLICY.key -> readPolicy,
              SQLConf.CBO_ENABLED.key -> "true") {
            checkDescTimestampColStats(
              tableName = table,
              timestampColumn = "ltz",
              expectedMinTimestamp = "2022-01-01 00:00:01.123456789 +0000",
              expectedMaxTimestamp = "2022-01-03 00:00:02.987654321 +0000")
            checkDescTimestampColStats(
              tableName = table,
              timestampColumn = "ntz",
              expectedMinTimestamp = "2022-01-01 00:00:01.123456789",
              expectedMaxTimestamp = "2022-01-03 00:00:02.987654321")
            val planStats = spark.table(table).queryExecution.optimizedPlan.stats.attributeStats
              .map { case (attr, stat) => attr.name -> stat }
            Seq("ltz", "ntz").foreach { col =>
              assert(planStats(col).min.contains(expectedMin))
              assert(planStats(col).max.contains(expectedMax))
            }
          }
        }
      }
    }
  }

  test("SPARK-57812: histogram collection is skipped, not crashed, for nanosecond timestamps") {
    withSQLConf(SQLConf.HISTOGRAM_ENABLED.key -> "true") {
      val table = "nanos_histogram_skip"
      withTable(table) {
        sql(s"CREATE TABLE $table (ltz TIMESTAMP_LTZ(9)) USING parquet")
        sql(s"INSERT INTO $table VALUES " +
          "(TIMESTAMP_LTZ'2022-01-01 00:00:01.123456789'), " +
          "(TIMESTAMP_LTZ'2022-01-03 00:00:02.987654321')")
        // ApproximatePercentile/ApproxCountDistinctForIntervals don't know TimestampNanosVal, so
        // this must not attempt a histogram for `ltz`; basic stats are still collected.
        sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR COLUMNS ltz")

        val colStat = getCatalogTable(table).stats.get.colStats("ltz")
        assert(colStat.histogram.isEmpty)
        assert(colStat.min.isDefined && colStat.max.isDefined)
      }
    }
  }

  test("SPARK-57812: CBO estimation does not crash on nanosecond timestamp predicates") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      withTable("nanos_cbo_t1", "nanos_cbo_t2") {
        sql("CREATE TABLE nanos_cbo_t1(k1 TIMESTAMP_LTZ(9), k2 TIMESTAMP_LTZ(9), " +
          "n TIMESTAMP_NTZ(9)) USING parquet")
        sql("CREATE TABLE nanos_cbo_t2(k TIMESTAMP_LTZ(9)) USING parquet")
        sql("INSERT INTO nanos_cbo_t1 VALUES " +
          "(TIMESTAMP_LTZ'2022-01-01 00:00:00.123456789', TIMESTAMP_LTZ'2022-01-02 00:00:00.1', " +
          "TIMESTAMP_NTZ'2022-01-01 00:00:00.123456789'), " +
          "(TIMESTAMP_LTZ'2022-01-03 00:00:00.987654321', TIMESTAMP_LTZ'2022-01-04 00:00:00.1', " +
          "TIMESTAMP_NTZ'2022-01-03 00:00:00.987654321')")
        sql("INSERT INTO nanos_cbo_t2 VALUES " +
          "(TIMESTAMP_LTZ'2022-01-01 00:00:00.123456789'), " +
          "(TIMESTAMP_LTZ'2022-01-03 00:00:00.987654321')")
        sql("ANALYZE TABLE nanos_cbo_t1 COMPUTE STATISTICS FOR COLUMNS k1, k2, n")
        sql("ANALYZE TABLE nanos_cbo_t2 COMPUTE STATISTICS FOR COLUMNS k")

        // Once ANALYZE persists nanosecond timestamp min/max, every predicate below reaches CBO
        // estimation: the join key (JoinEstimation) and the range, equality, IN-list and
        // two-column predicates (FilterEstimation). EstimationUtils.canConvertToDouble is false
        // for nanosecond timestamps, so their min/max give no value range: comparisons get no
        // estimate, and equality and IN use the distinct count. .executedPlan forces the
        // lazily-cached LogicalPlan.stats these predicates need, the same way the join-based
        // "Simple queries must be working, if CBO is turned on" test above does.
        sql(
          """
            |SELECT t1.k1 FROM nanos_cbo_t1 t1
            |JOIN nanos_cbo_t2 t2 ON t1.k1 = t2.k
            |WHERE t1.k1 > TIMESTAMP_LTZ'2022-01-01 00:00:00.123456789'
            |  AND t1.n > TIMESTAMP_NTZ'2022-01-01 00:00:00.123456789'
            |  AND t1.n = TIMESTAMP_NTZ'2022-01-03 00:00:00.987654321'
            |  AND t1.n IN (TIMESTAMP_NTZ'2022-01-01 00:00:00.123456789',
            |               TIMESTAMP_NTZ'2022-01-03 00:00:00.987654321')
            |  AND t1.k1 IN (TIMESTAMP_LTZ'2022-01-01 00:00:00.123456789',
            |                TIMESTAMP_LTZ'2022-01-03 00:00:00.987654321')
            |  AND t1.k2 > t1.k1
          """.stripMargin).queryExecution.executedPlan
      }
    }
  }

  test("SPARK-57812: UNION propagates min/max stats for nanosecond timestamp columns") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      withTable("nanos_union_t1", "nanos_union_t2") {
        sql("CREATE TABLE nanos_union_t1(k TIMESTAMP_LTZ(9)) USING parquet")
        sql("CREATE TABLE nanos_union_t2(k TIMESTAMP_LTZ(9)) USING parquet")
        sql("INSERT INTO nanos_union_t1 VALUES (TIMESTAMP_LTZ'2022-01-01 00:00:00.123456789')")
        sql("INSERT INTO nanos_union_t2 VALUES (TIMESTAMP_LTZ'2022-01-03 00:00:00.987654321')")
        sql("ANALYZE TABLE nanos_union_t1 COMPUTE STATISTICS FOR COLUMNS k")
        sql("ANALYZE TABLE nanos_union_t2 COMPUTE STATISTICS FOR COLUMNS k")

        // Without TimestampLTZNanosType in UnionEstimation.isTypeSupported, min/max here would
        // silently come back None instead of the actual overlapping range -- not a crash, but
        // bad enough estimation input to e.g. make a downstream join look empty.
        val stats = sql("SELECT k FROM nanos_union_t1 UNION ALL SELECT k FROM nanos_union_t2")
          .queryExecution.optimizedPlan.stats
        assert(stats.attributeStats.nonEmpty)
        assert(stats.attributeStats.values.forall(cs => cs.min.isDefined && cs.max.isDefined))
      }
    }
  }

  test("SPARK-61724: CBO estimates joins and filters on analyzed TIMESTAMP_NTZ columns") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      withTable("ntz_cbo") {
        // 100 rows of 10 values, from 2020-01-01 to 2020-01-10.
        sql("CREATE TABLE ntz_cbo USING parquet AS SELECT " +
          "make_timestamp_ntz(2020, 1, CAST(id % 10 AS INT) + 1, 0, 0, 0) AS k FROM range(100)")
        sql("ANALYZE TABLE ntz_cbo COMPUTE STATISTICS FOR COLUMNS k")
        def estimatedRows(query: String): Option[BigInt] =
          sql(query).queryExecution.optimizedPlan.stats.rowCount
        assert(estimatedRows("SELECT * FROM ntz_cbo a JOIN ntz_cbo b ON a.k = b.k")
          .contains(BigInt(1000)))
        // 8.5 of the 9 days between the min and the max.
        assert(estimatedRows("SELECT * FROM ntz_cbo WHERE k > TIMESTAMP_NTZ'2020-01-01 12:00:00'")
          .contains(BigInt(95)))
        assert(estimatedRows(
          """SELECT * FROM (SELECT k FROM ntz_cbo UNION ALL SELECT k FROM ntz_cbo) u
            |JOIN ntz_cbo b ON u.k = b.k""".stripMargin).contains(BigInt(2000)))
      }
    }
  }

  private def getStatAttrNames(tableName: String): Set[String] = {
    val queryStats = spark.table(tableName).queryExecution.optimizedPlan.stats.attributeStats
    queryStats.map(_._1.name).toSet
  }

  test("analyzes column statistics in cached query") {
    withTempView("cachedQuery") {
      sql(
        """CACHE TABLE cachedQuery AS
          |  SELECT c0, avg(c1) AS v1, avg(c2) AS v2
          |  FROM (SELECT id % 3 AS c0, id % 5 AS c1, 2 AS c2 FROM range(1, 30))
          |  GROUP BY c0
        """.stripMargin)

      // Analyzes one column in the cached logical plan
      sql("ANALYZE TABLE cachedQuery COMPUTE STATISTICS FOR COLUMNS v1")
      assert(getStatAttrNames("cachedQuery") === Set("v1"))

      // Analyzes two more columns
      sql("ANALYZE TABLE cachedQuery COMPUTE STATISTICS FOR COLUMNS c0, v2")
      assert(getStatAttrNames("cachedQuery")  === Set("c0", "v1", "v2"))
    }
  }

  test("SPARK-60337: no histogram for nanosecond timestamp columns") {
    withSQLConf(SQLConf.HISTOGRAM_ENABLED.key -> "true") {
      withTempView("nanos") {
        sql(
          """CACHE TABLE nanos AS SELECT * FROM VALUES
            |  (TIMESTAMP_NTZ '2020-01-01 12:00:00.123456789', CAST(NULL AS TIMESTAMP_LTZ(7)), 1),
            |  (TIMESTAMP_NTZ '2021-06-01 00:00:00.000000001', CAST(NULL AS TIMESTAMP_LTZ(7)), 2)
            |  AS t(ntz, ltz, i)
          """.stripMargin)
        sql("ANALYZE TABLE nanos COMPUTE STATISTICS FOR COLUMNS ntz, ltz, i")
        val stats = spark.table("nanos").queryExecution.optimizedPlan.stats.attributeStats
          .map { case (attr, stat) => attr.name -> stat }
        assert(stats.keySet === Set("ntz", "ltz", "i"))
        assert(stats("ntz").histogram.isEmpty)
        assert(stats("ntz").nullCount.contains(0))
        assert(stats("ltz").histogram.isEmpty)
        assert(stats("ltz").nullCount.contains(2))
        assert(stats("i").histogram.isDefined)
      }
    }
  }

  test("analyzes column statistics in cached local temporary view") {
    withTempView("tempView") {
      // Analyzes in a temporary view
      sql("CREATE TEMPORARY VIEW tempView AS SELECT 1 id")
      checkError(
        exception = intercept[AnalysisException] {
          sql("ANALYZE TABLE tempView COMPUTE STATISTICS FOR COLUMNS id")
        },
        condition = "UNSUPPORTED_FEATURE.ANALYZE_UNCACHED_TEMP_VIEW",
        parameters = Map("viewName" -> "`tempView`")
      )

      // Cache the view then analyze it
      sql("CACHE TABLE tempView")
      assert(getStatAttrNames("tempView") !== Set("id"))
      sql("ANALYZE TABLE tempView COMPUTE STATISTICS FOR COLUMNS id")
      assert(getStatAttrNames("tempView") === Set("id"))
    }
  }

  test("analyzes column statistics in cached global temporary view") {
    withGlobalTempView("gTempView") {
      val globalTempDB = spark.sharedState.globalTempDB
      val e1 = intercept[AnalysisException] {
        sql(s"ANALYZE TABLE $globalTempDB.gTempView COMPUTE STATISTICS FOR COLUMNS id")
      }
      checkErrorTableNotFound(e1, s"`$globalTempDB`.`gTempView`",
        ExpectedContext(s"$globalTempDB.gTempView", 14, 13 + s"$globalTempDB.gTempView".length))
      // Analyzes in a global temporary view
      sql("CREATE GLOBAL TEMP VIEW gTempView AS SELECT 1 id")
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ANALYZE TABLE $globalTempDB.gTempView COMPUTE STATISTICS FOR COLUMNS id")
        },
        condition = "UNSUPPORTED_FEATURE.ANALYZE_UNCACHED_TEMP_VIEW",
        parameters = Map("viewName" -> "`global_temp`.`gTempView`")
      )

      // Cache the view then analyze it
      sql(s"CACHE TABLE $globalTempDB.gTempView")
      assert(getStatAttrNames(s"$globalTempDB.gTempView") !== Set("id"))
      sql(s"ANALYZE TABLE $globalTempDB.gTempView COMPUTE STATISTICS FOR COLUMNS id")
      assert(getStatAttrNames(s"$globalTempDB.gTempView") === Set("id"))
    }
  }

  test("analyzes column statistics in cached catalog view") {
    withTempDatabase { database =>
      sql(s"CREATE VIEW $database.v AS SELECT 1 c")
      sql(s"CACHE TABLE $database.v")
      assert(getStatAttrNames(s"$database.v") !== Set("c"))
      sql(s"ANALYZE TABLE $database.v COMPUTE STATISTICS FOR COLUMNS c")
      assert(getStatAttrNames(s"$database.v") === Set("c"))
    }
  }

  test("analyze stats for collated strings") {
    val tableName = "collated_strings"
    Seq[String]("sr_CI").foreach { collation =>
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName (c STRING COLLATE $collation) USING PARQUET")
        sql(s"INSERT INTO $tableName VALUES ('a'), ('A')")
        sql(s"ANALYZE TABLE $tableName COMPUTE STATISTICS FOR COLUMNS c")

        val table = getCatalogTable(tableName)
        assert(table.stats.get.colStats("c") ==
          CatalogColumnStat(Some(1), None, None, Some(0), Some(1), Some(1)))
      }
    }
  }

  test("analyzes table statistics in cached catalog view") {
    def getTableStats(tableName: String): Statistics = {
      spark.table(tableName).queryExecution.optimizedPlan.stats
    }

    withTempDatabase { database =>
      sql(s"CREATE VIEW $database.v AS SELECT 1 c")
      // Cache data eagerly by default, so this operation collects table stats
      sql(s"CACHE TABLE $database.v")
      val stats1 = getTableStats(s"$database.v")
      assert(stats1.sizeInBytes > 0)
      assert(stats1.rowCount === Some(1))
      sql(s"UNCACHE TABLE $database.v")

      // Cache data lazily, then analyze table stats
      sql(s"CACHE LAZY TABLE $database.v")
      val stats2 = getTableStats(s"$database.v")
      assert(stats2.sizeInBytes === OneRowRelation().computeStats().sizeInBytes)
      assert(stats2.rowCount === None)

      sql(s"ANALYZE TABLE $database.v COMPUTE STATISTICS NOSCAN")
      val stats3 = getTableStats(s"$database.v")
      assert(stats3.sizeInBytes === OneRowRelation().computeStats().sizeInBytes)
      assert(stats3.rowCount === None)

      sql(s"ANALYZE TABLE $database.v COMPUTE STATISTICS")
      val stats4 = getTableStats(s"$database.v")
      assert(stats4.sizeInBytes === stats1.sizeInBytes)
      assert(stats4.rowCount === Some(1))
    }
  }

  test(s"CTAS should update statistics if ${SQLConf.AUTO_SIZE_UPDATE_ENABLED.key} is enabled") {
    val tableName = "spark_27694"
    Seq(false, true).foreach { updateEnabled =>
      withSQLConf(SQLConf.AUTO_SIZE_UPDATE_ENABLED.key -> updateEnabled.toString) {
        withTable(tableName) {
          // Create a data source table using the result of a query.
          sql(s"CREATE TABLE $tableName USING parquet AS SELECT 'a', 'b'")
          val catalogTable = getCatalogTable(tableName)
          if (updateEnabled) {
            assert(catalogTable.stats.nonEmpty)
          } else {
            assert(catalogTable.stats.isEmpty)
          }
        }
      }
    }
  }

  test("Metadata files and temporary files should not be counted as data files") {
    withTempDir { tempDir =>
      val tableName = "t1"
      val stagingDirName = ".test-staging-dir"
      val tableLocation = s"${tempDir.toURI}/$tableName"
      withSQLConf(
        SQLConf.AUTO_SIZE_UPDATE_ENABLED.key -> "true",
        "hive.exec.stagingdir" -> stagingDirName) {
        withTable("t1") {
          sql(s"CREATE TABLE $tableName(c1 BIGINT) USING PARQUET LOCATION '$tableLocation'")
          sql(s"INSERT INTO TABLE $tableName VALUES(1)")

          val staging = new File(new URI(s"$tableLocation/$stagingDirName"))
          Utils.tryWithResource(new PrintWriter(staging)) { stagingWriter =>
            stagingWriter.write("12")
          }

          val metadata = new File(new URI(s"$tableLocation/_metadata"))
          Utils.tryWithResource(new PrintWriter(metadata)) { metadataWriter =>
            metadataWriter.write("1234")
          }

          sql(s"INSERT INTO TABLE $tableName VALUES(1)")

          val stagingFileSize = staging.length()
          val metadataFileSize = metadata.length()
          val tableLocationSize = getDataSize(new File(new URI(tableLocation)))

          val stats = checkTableStats(tableName, hasSizeInBytes = true, expectedRowCounts = None)
          assert(stats.get.sizeInBytes === tableLocationSize - stagingFileSize - metadataFileSize)
        }
      }
    }
  }

  Seq(true, false).foreach { caseSensitive =>
    test(s"SPARK-30903: Fail fast on duplicate columns when analyze columns " +
      s"- caseSensitive=$caseSensitive") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        val table = "test_table"
        withTable(table) {
          sql(s"CREATE TABLE $table (value string, name string) USING PARQUET")
          val dupCol = if (caseSensitive) "value" else "VaLuE"
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"ANALYZE TABLE $table COMPUTE STATISTICS FOR COLUMNS value, name, $dupCol")
            },
            condition = "COLUMN_ALREADY_EXISTS",
            parameters = Map("columnName" -> "`value`"))
        }
      }
    }
  }

  test("SPARK-34119: Keep necessary stats after PruneFileSourcePartitions") {
    withTable("SPARK_34119") {
      withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
        sql(s"CREATE TABLE SPARK_34119 using parquet PARTITIONED BY (p) AS " +
          "(SELECT id, CAST(id % 5 AS STRING) AS p FROM range(10))")
        sql(s"ANALYZE TABLE SPARK_34119 COMPUTE STATISTICS FOR ALL COLUMNS")

        checkOptimizedPlanStats(sql(s"SELECT id FROM SPARK_34119"),
          160L,
          Some(10),
          Seq(ColumnStat(
            distinctCount = Some(10),
            min = Some(0),
            max = Some(9),
            nullCount = Some(0),
            avgLen = Some(LongType.defaultSize),
            maxLen = Some(LongType.defaultSize))))

        checkOptimizedPlanStats(sql("SELECT id FROM SPARK_34119 WHERE p = '2'"),
          32L,
          Some(2),
          Seq(ColumnStat(
            distinctCount = Some(2),
            min = Some(0),
            max = Some(9),
            nullCount = Some(0),
            avgLen = Some(LongType.defaultSize),
            maxLen = Some(LongType.defaultSize))))
      }
    }
  }

  test("SPARK-33687: analyze all tables in a specific database") {
    withTempDatabase { database =>
      spark.catalog.setCurrentDatabase(database)
      withTempDir { dir =>
        withTable("t1", "t2") {
          spark.range(10).write.saveAsTable("t1")
          sql(s"CREATE EXTERNAL TABLE t2 USING parquet LOCATION '${dir.toURI}' " +
            "AS SELECT * FROM range(20)")
          withView("v1", "v2") {
            sql("CREATE VIEW v1 AS SELECT 1 c1")
            sql("CREATE VIEW v2 AS SELECT 2 c2")
            sql("CACHE TABLE v1")
            sql("CACHE LAZY TABLE v2")

            sql(s"ANALYZE TABLES IN $database COMPUTE STATISTICS NOSCAN")
            checkTableStats("t1", hasSizeInBytes = true, expectedRowCounts = None)
            checkTableStats("t2", hasSizeInBytes = true, expectedRowCounts = None)
            assert(getCatalogTable("v1").stats.isEmpty)
            checkOptimizedPlanStats(spark.table("v1"), 4, Some(1), Seq.empty)
            checkOptimizedPlanStats(spark.table("v2"), 1, None, Seq.empty)

            sql("ANALYZE TABLES COMPUTE STATISTICS")
            checkTableStats("t1", hasSizeInBytes = true, expectedRowCounts = Some(10))
            checkTableStats("t2", hasSizeInBytes = true, expectedRowCounts = Some(20))
            checkOptimizedPlanStats(spark.table("v1"), 4, Some(1), Seq.empty)
            checkOptimizedPlanStats(spark.table("v2"), 4, Some(1), Seq.empty)
          }
        }
      }
    }

    val e = intercept[AnalysisException] {
      sql(s"ANALYZE TABLES IN db_not_exists COMPUTE STATISTICS")
    }
    checkError(e,
      condition = "SCHEMA_NOT_FOUND",
      parameters = Map("schemaName" -> "`spark_catalog`.`db_not_exists`"))
  }

  test("SPARK-43383: Add rowCount statistics to LocalRelation") {
    withSQLConf("spark.sql.test.localRelationRowCount" -> "true") {
      val optimizedPlan = spark.sql("select * from values(1),(2),(3),(4),(5),(6)")
        .queryExecution.optimizedPlan
      assert(optimizedPlan.isInstanceOf[LocalRelation])

      val stats = optimizedPlan.stats
      assert(stats.rowCount.isDefined && stats.rowCount.get == 6)
    }
  }

  test("SPARK-39834: build the stats for LogicalRDD based on origin stats") {
    def buildExpectedColumnStats(attrs: Seq[Attribute]): AttributeMap[ColumnStat] = {
      AttributeMap(
        attrs.map {
          case attr if attr.dataType == BooleanType =>
            attr -> ColumnStat(
              distinctCount = Some(2),
              min = Some(false),
              max = Some(true),
              nullCount = Some(0),
              avgLen = Some(1),
              maxLen = Some(1))

          case attr if attr.dataType == ByteType =>
            attr -> ColumnStat(
              distinctCount = Some(2),
              min = Some(1),
              max = Some(2),
              nullCount = Some(0),
              avgLen = Some(1),
              maxLen = Some(1))

          case attr => attr -> ColumnStat()
        }
      )
    }

    val outputList = Seq(
      AttributeReference("cbool", BooleanType)(),
      AttributeReference("cbyte", ByteType)(),
      AttributeReference("cint", IntegerType)()
    )

    val expectedSize = 16
    val statsPlan = OutputListAwareStatsTestPlan(
      outputList = outputList,
      rowCount = 2,
      size = Some(expectedSize))

    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      val df = classic.Dataset.ofRows(spark, statsPlan)
        // add some map-like operations which optimizer will optimize away, and make a divergence
        // for output between logical plan and optimized plan
        // logical plan
        // Project [cb#6 AS cbool#12, cby#7 AS cbyte#13, ci#8 AS cint#14]
        // +- Project [cbool#0 AS cb#6, cbyte#1 AS cby#7, cint#2 AS ci#8]
        //    +- OutputListAwareStatsTestPlan [cbool#0, cbyte#1, cint#2], 2, 16
        // optimized plan
        // OutputListAwareStatsTestPlan [cbool#0, cbyte#1, cint#2], 2, 16
        .selectExpr("cbool AS cb", "cbyte AS cby", "cint AS ci")
        .selectExpr("cb AS cbool", "cby AS cbyte", "ci AS cint")

      // We can't leverage LogicalRDD.fromDataset here, since it triggers physical planning and
      // there is no matching physical node for OutputListAwareStatsTestPlan.
      val optimizedPlan = df.queryExecution.optimizedPlan
      val rewrite = LogicalRDD.buildOutputAssocForRewrite(optimizedPlan.output,
        df.logicalPlan.output)
      val logicalRDD = LogicalRDD(
        df.logicalPlan.output, spark.sparkContext.emptyRDD[InternalRow], isStreaming = true)(
        spark, Some(LogicalRDD.rewriteStatistics(optimizedPlan.stats, rewrite.get)), None)

      val stats = logicalRDD.computeStats()
      val expectedStats = Statistics(sizeInBytes = expectedSize, rowCount = Some(2),
        attributeStats = buildExpectedColumnStats(logicalRDD.output))
      assert(stats === expectedStats)

      // This method re-issues expression IDs for all outputs. We expect column stats to be
      // reflected as well.
      val newLogicalRDD = logicalRDD.newInstance()
      val newStats = newLogicalRDD.computeStats()
      val newExpectedStats = Statistics(sizeInBytes = expectedSize, rowCount = Some(2),
        attributeStats = buildExpectedColumnStats(newLogicalRDD.output))
      assert(newStats === newExpectedStats)
    }
  }
}

/**
 * This class is used for unit-testing. It's a logical plan whose output and stats are passed in.
 */
case class OutputListAwareStatsTestPlan(
    outputList: Seq[Attribute],
    rowCount: BigInt,
    size: Option[BigInt] = None) extends LeafNode with MultiInstanceRelation {
  override def output: Seq[Attribute] = outputList
  override def computeStats(): Statistics = {
    val columnInfo = outputList.map { attr =>
      attr.dataType match {
        case BooleanType =>
          attr -> ColumnStat(
            distinctCount = Some(2),
            min = Some(false),
            max = Some(true),
            nullCount = Some(0),
            avgLen = Some(1),
            maxLen = Some(1))

        case ByteType =>
          attr -> ColumnStat(
            distinctCount = Some(2),
            min = Some(1),
            max = Some(2),
            nullCount = Some(0),
            avgLen = Some(1),
            maxLen = Some(1))

        case _ =>
          attr -> ColumnStat()
      }
    }
    val attrStats = AttributeMap(columnInfo)

    Statistics(
      // If sizeInBytes is useless in testing, we just use a fake value
      sizeInBytes = size.getOrElse(Int.MaxValue),
      rowCount = Some(rowCount),
      attributeStats = attrStats)
  }
  override def newInstance(): LogicalPlan = copy(outputList = outputList.map(_.newInstance()))
}
