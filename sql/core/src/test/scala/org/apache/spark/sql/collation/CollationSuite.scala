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

package org.apache.spark.sql.collation

import java.sql.Timestamp

import scala.jdk.CollectionConverters.{MapHasAsJava, SeqHasAsJava}

import com.ibm.icu.util.VersionInfo.ICU_VERSION

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.ExtendedAnalysisException
import org.apache.spark.sql.catalyst.analysis.ResolvedIdentifier
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.catalyst.util.CollationFactory
import org.apache.spark.sql.connector.{DatasourceV2SQLBase, FakeV2ProviderWithCustomSchema}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Identifier, InMemoryTable}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.CatalogHelper
import org.apache.spark.sql.connector.catalog.CatalogV2Util.withDefaultOwnership
import org.apache.spark.sql.errors.DataTypeErrors.toSQLType
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.{HashAggregateExec, ObjectHashAggregateExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.joins._
import org.apache.spark.sql.execution.window.{Final, WindowExec, WindowGroupLimitExec}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, IntegerType, MapType, Metadata, MetadataBuilder, StringType, StructField, StructType, TestUDT, TimestampType}
import org.apache.spark.tags.ExtendedSQLTest
import org.apache.spark.unsafe.types.CalendarInterval

@ExtendedSQLTest
class CollationSuite extends DatasourceV2SQLBase with AdaptiveSparkPlanHelper {
  protected val v2Source = classOf[FakeV2ProviderWithCustomSchema].getName

  private val collationPreservingSources = Seq("parquet")
  private val collationNonPreservingSources = Seq("orc", "csv", "json", "text")
  private val allFileBasedDataSources = collationPreservingSources ++  collationNonPreservingSources
  private val fullyQualifiedPrefix = s"${CollationFactory.CATALOG}.${CollationFactory.SCHEMA}."
  private val collations = Seq("UTF8_BINARY", "UTF8_LCASE", "UNICODE", "UNICODE_CI")

  override protected def sparkConf =
    super.sparkConf.set(SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key, "0")

  @inline
  private def isSortMergeForced: Boolean = {
    SQLConf.get.getConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD) == -1
  }

  private def checkRightTypeOfJoinUsed(queryPlan: SparkPlan): Unit = {
    assert(
      collectFirst(queryPlan) {
        case _: SortMergeJoinExec => assert(isSortMergeForced)
        case _: HashJoin => assert(!isSortMergeForced)
      }.nonEmpty
    )
  }

  private def checkCollationKeyInQueryPlan(queryPlan: SparkPlan, collationName: String): Unit = {
    // Only if collation doesn't support binary equality, collation key should be injected.
    if (!CollationFactory.fetchCollation(collationName).supportsBinaryEquality) {
      assert(queryPlan.toString().contains("collationkey"))
    } else {
      assert(!queryPlan.toString().contains("collationkey"))
    }
  }

  test("collate returns proper type") {
    Seq(
      "utf8_binary",
      "utf8_lcase",
      "unicode",
      "unicode_ci",
      "unicode_rtrim_ci",
      "utf8_lcase_rtrim",
      "utf8_binary_rtrim"
    ).foreach { collationName =>
      checkAnswer(sql(s"select 'aaa' collate $collationName"), Row("aaa"))
      val collationId = CollationFactory.collationNameToId(collationName)
      assert(
        sql(s"select 'aaa' collate $collationName").schema(0).dataType
        == StringType(collationId)
      )
    }
  }

  test("collation name is case insensitive") {
    Seq(
      "uTf8_BiNaRy",
      "utf8_lcase",
      "uNicOde",
      "UNICODE_ci",
      "uNiCoDE_rtRIm_cI",
      "UtF8_lCaSE_rtRIM",
      "utf8_biNAry_RtRiM"
    ).foreach { collationName =>
      checkAnswer(sql(s"select 'aaa' collate $collationName"), Row("aaa"))
      val collationId = CollationFactory.collationNameToId(collationName)
      assert(
        sql(s"select 'aaa' collate $collationName").schema(0).dataType
        == StringType(collationId)
      )
    }
  }

  test("collation expression returns name of collation") {
    Seq(
      "utf8_binary",
      "utf8_lcase",
      "unicode",
      "unicode_ci",
      "unicode_ci_rtrim",
      "utf8_lcase_rtrim",
      "utf8_binary_rtrim"
    ).foreach { collationName =>
      checkAnswer(
        sql(s"select collation('aaa' collate $collationName)"),
        Row(fullyQualifiedPrefix + collationName.toUpperCase())
      )
    }
  }

  test("collate function syntax") {
    assert(sql(s"select collate('aaa', 'utf8_binary')").schema(0).dataType ==
      StringType("UTF8_BINARY"))
    assert(sql(s"select collate('aaa', 'utf8_binary_rtrim')").schema(0).dataType ==
      StringType("UTF8_BINARY_RTRIM"))
    assert(sql(s"select collate('aaa', 'utf8_lcase')").schema(0).dataType ==
      StringType("UTF8_LCASE"))
    assert(sql(s"select collate('aaa', 'utf8_lcase_rtrim')").schema(0).dataType ==
      StringType("UTF8_LCASE_RTRIM"))
  }

  test("collate function syntax invalid arg count") {
    Seq("'aaa','a','b'", "'aaa'", "", "'aaa'").foreach(args => {
      val paramCount = if (args == "") 0 else args.split(',').length.toString
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"select collate($args)")
        },
        condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
        sqlState = "42605",
        parameters = Map(
          "functionName" -> "`collate`",
          "expectedNum" -> "2",
          "actualNum" -> paramCount.toString,
          "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot),
        context = ExpectedContext(fragment = s"collate($args)", start = 7, stop = 15 + args.length)
      )
    })
  }

  test("collate function invalid collation data type") {
    checkError(
      exception = intercept[AnalysisException](sql("select collate('abc', 123)")),
      condition = "UNEXPECTED_INPUT_TYPE",
      sqlState = "42K09",
      Map(
        "functionName" -> "`collate`",
        "paramIndex" -> "first",
        "inputSql" -> "\"123\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"STRING\""),
      context = ExpectedContext(fragment = s"collate('abc', 123)", start = 7, stop = 25)
    )
  }

  test("NULL as collation name") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("select collate('abc', cast(null as string))") },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_NULL",
      sqlState = "42K09",
      Map("exprName" -> "`collation`", "sqlExpr" -> "\"CAST(NULL AS STRING)\""),
      context = ExpectedContext(
        fragment = s"collate('abc', cast(null as string))", start = 7, stop = 42)
    )
  }

  test("collate function invalid input data type") {
    checkError(
      exception = intercept[ExtendedAnalysisException] { sql(s"select collate(1, 'UTF8_BINARY')") },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = "42K09",
      parameters = Map(
        "sqlExpr" -> "\"collate(1, UTF8_BINARY)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"1\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"STRING\""),
      context = ExpectedContext(
        fragment = s"collate(1, 'UTF8_BINARY')", start = 7, stop = 31))
  }

  test("collation expression returns default collation") {
    checkAnswer(sql(s"select collation('aaa')"), Row(fullyQualifiedPrefix + "UTF8_BINARY"))
  }

  test("invalid collation name throws exception") {
    checkError(
      exception = intercept[SparkException] { sql("select 'aaa' collate UTF8_BS") },
      condition = "COLLATION_INVALID_NAME",
      sqlState = "42704",
      parameters = Map("collationName" -> "UTF8_BS", "proposals" -> "UTF8_LCASE"))
  }

  test("fail on table creation with collated strings as map key") {
    withTable("table_1", "table_2") {
      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE TABLE table_1 (col MAP<STRING COLLATE UNICODE, STRING>) USING parquet")
        },
        condition = "UNSUPPORTED_FEATURE.COLLATIONS_IN_MAP_KEYS"
      )
      withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        sql("CREATE TABLE table_2 (col MAP<STRING COLLATE UNICODE, STRING>) USING parquet")
      }
    }
  }

  test("fail on adding column with collated map key") {
    withTable("table_1") {
      sql("CREATE TABLE table_1 (id INTEGER) USING parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER TABLE table_1 ADD COLUMN col1 MAP<ARRAY<STRING COLLATE UNICODE>, INTEGER>")
        },
        condition = "UNSUPPORTED_FEATURE.COLLATIONS_IN_MAP_KEYS"
      )
      withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        sql("ALTER TABLE table_1 ADD COLUMN col1 MAP<ARRAY<STRING COLLATE UNICODE>, INTEGER>")
      }
    }
  }

  test("disable bucketing on collated string column") {
    def createTable(bucketColumns: String*): Unit = {
      val tableName = "test_partition_tbl"
      withTable(tableName) {
        withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
          sql(
            s"""
               |CREATE TABLE $tableName (
               |  id INT,
               |  c1 STRING COLLATE UNICODE,
               |  c2 STRING,
               |  struct_col STRUCT<col1: STRING COLLATE UNICODE, col2: STRING>,
               |  array_col ARRAY<STRING COLLATE UNICODE>,
               |  map_col MAP<STRING COLLATE UNICODE, STRING>
               |) USING parquet
               |CLUSTERED BY (${bucketColumns.mkString(",")})
               |INTO 4 BUCKETS""".stripMargin
          )
        }
      }
    }
    // should work fine on default collated columns
    createTable("id")
    createTable("c2")
    createTable("id", "c2")

    val failBucketingColumns = Seq(
      Seq("c1"), Seq("c1", "id"), Seq("c1", "c2"),
      Seq("struct_col"), Seq("array_col"), Seq("map_col")
    )

    failBucketingColumns.foreach { bucketColumns =>
      checkError(
        exception = intercept[AnalysisException] {
          createTable(bucketColumns: _*)
        },
        condition = "INVALID_BUCKET_COLUMN_DATA_TYPE",
        parameters = Map("type" -> ".*STRING COLLATE UNICODE.*"),
        matchPVals = true
      )
    }
  }

  test("check difference betweeen SR_AI and SR_Latn_AI collations") {
    // scalastyle:off nonascii
    Seq(
      ("c", "ć"),
      ("c", "č"),
      ("ć", "č"),
      ("C", "Ć"),
      ("C", "Č"),
      ("Ć", "Č"),
      ("s", "š"),
      ("S", "Š"),
      ("z", "ž"),
      ("Z", "Ž")
    ).foreach {
      case (c1, c2) =>
        // SR_Latn_AI
        checkAnswer(sql(s"SELECT '$c1' = '$c2' COLLATE SR_Latn_AI"), Row(false))
        // SR_AI
        checkAnswer(sql(s"SELECT '$c1' = '$c2' COLLATE SR_AI"), Row(true))
    }
    // scalastyle:on nonascii
  }

  test("equality check respects collation") {
    Seq(
      ("utf8_binary", "aaa", "AAA", false),
      ("utf8_binary", "aaa", "aaa", true),
      ("utf8_binary_rtrim", "aaa", "AAA", false),
      ("utf8_binary_rtrim", "aaa", "aaa  ", true),
      ("utf8_lcase", "aaa", "aaa", true),
      ("utf8_lcase", "aaa", "AAA", true),
      ("utf8_lcase", "aaa", "bbb", false),
      ("utf8_lcase_rtrim", "aaa", "AAA  ", true),
      ("utf8_lcase_rtrim", "aaa", "bbb", false),
      ("unicode", "aaa", "aaa", true),
      ("unicode", "aaa", "AAA", false),
      ("unicode_rtrim", "aaa  ", "aaa ", true),
      ("unicode_rtrim", "aaa", "AAA", false),
      ("unicode_CI", "aaa", "aaa", true),
      ("unicode_CI", "aaa", "AAA", true),
      ("unicode_CI", "aaa", "bbb", false),
      ("unicode_CI_rtrim", "aaa", "aaa", true),
      ("unicode_CI_rtrim", "aaa ", "AAA  ", true),
      ("unicode_CI_rtrim", "aaa", "bbb", false)
    ).foreach {
      case (collationName, left, right, expected) =>
        checkAnswer(
          sql(s"select '$left' collate $collationName = '$right' collate $collationName"),
          Row(expected))
        checkAnswer(
          sql(s"select collate('$left', '$collationName') = collate('$right', '$collationName')"),
          Row(expected))
    }
  }

  test("comparisons respect collation") {
    Seq(
      ("utf8_binary", "AAA", "aaa", true),
      ("utf8_binary", "aaa", "aaa", false),
      ("utf8_binary", "aaa", "BBB", false),
      ("utf8_binary_rtrim", "aaa ", "aaa  ", false),
      ("utf8_lcase", "aaa", "aaa", false),
      ("utf8_lcase", "AAA", "aaa", false),
      ("utf8_lcase", "aaa", "bbb", true),
      ("utf8_lcase_rtrim", "AAA  ", "aaa", false),
      ("unicode", "aaa", "aaa", false),
      ("unicode", "aaa", "AAA", true),
      ("unicode", "aaa", "BBB", true),
      ("unicode_rtrim", "aaa ", "aaa", false),
      ("unicode_CI", "aaa", "aaa", false),
      ("unicode_CI", "aaa", "AAA", false),
      ("unicode_CI", "aaa", "bbb", true),
      ("unicode_CI_rtrim", "aaa ", "aaa", false)
    ).foreach {
      case (collationName, left, right, expected) =>
        checkAnswer(
          sql(s"select '$left' collate $collationName < '$right' collate $collationName"),
          Row(expected))
        checkAnswer(
          sql(s"select collate('$left', '$collationName') < collate('$right', '$collationName')"),
          Row(expected))
    }
  }

  test("checkCollation throws exception for incompatible collationIds") {
    val left: String = "abc" // collate with 'UNICODE_CI'
    val leftCollationName: String = "UNICODE_CI";
    var right: String = null // collate with 'UNICODE'
    val rightCollationName: String = "UNICODE";
    // contains
    right = left.substring(1, 2);
    checkError(
      exception = intercept[AnalysisException] {
        spark.sql(s"SELECT contains(collate('$left', '$leftCollationName')," +
          s"collate('$right', '$rightCollationName'))")
      },
      condition = "COLLATION_MISMATCH.EXPLICIT",
      sqlState = "42P21",
      parameters = Map(
        "explicitTypes" ->
          s""""STRING COLLATE $leftCollationName", "STRING COLLATE $rightCollationName""""
      )
    )
    // startsWith
    right = left.substring(0, 1);
    checkError(
      exception = intercept[AnalysisException] {
        spark.sql(s"SELECT startsWith(collate('$left', '$leftCollationName')," +
          s"collate('$right', '$rightCollationName'))")
      },
      condition = "COLLATION_MISMATCH.EXPLICIT",
      sqlState = "42P21",
      parameters = Map(
        "explicitTypes" ->
          s""""STRING COLLATE $leftCollationName", "STRING COLLATE $rightCollationName""""
      )
    )
    // endsWith
    right = left.substring(2, 3);
    checkError(
      exception = intercept[AnalysisException] {
        spark.sql(s"SELECT endsWith(collate('$left', '$leftCollationName')," +
          s"collate('$right', '$rightCollationName'))")
      },
      condition = "COLLATION_MISMATCH.EXPLICIT",
      sqlState = "42P21",
      parameters = Map(
        "explicitTypes" ->
          s""""STRING COLLATE $leftCollationName", "STRING COLLATE $rightCollationName""""
      )
    )
  }

  test("aggregates count respects collation") {
    Seq(
      ("utf8_binary_rtrim", Seq("aaa", "aaa "), Seq(Row(2, "aaa"))),
      ("utf8_binary", Seq("AAA", "aaa"), Seq(Row(1, "AAA"), Row(1, "aaa"))),
      ("utf8_binary", Seq("aaa", "aaa"), Seq(Row(2, "aaa"))),
      ("utf8_binary", Seq("aaa", "bbb"), Seq(Row(1, "aaa"), Row(1, "bbb"))),
      ("utf8_lcase", Seq("aaa", "aaa"), Seq(Row(2, "aaa"))),
      ("utf8_lcase", Seq("AAA", "aaa"), Seq(Row(2, "AAA"))),
      ("utf8_lcase", Seq("aaa", "bbb"), Seq(Row(1, "aaa"), Row(1, "bbb"))),
      ("utf8_lcase_rtrim", Seq("aaa", "AAA  "), Seq(Row(2, "aaa"))),
      ("unicode", Seq("AAA", "aaa"), Seq(Row(1, "AAA"), Row(1, "aaa"))),
      ("unicode", Seq("aaa", "aaa"), Seq(Row(2, "aaa"))),
      ("unicode", Seq("aaa", "bbb"), Seq(Row(1, "aaa"), Row(1, "bbb"))),
      ("unicode_rtrim", Seq("aaa", "aaa "), Seq(Row(2, "aaa"))),
      ("unicode_CI", Seq("aaa", "aaa"), Seq(Row(2, "aaa"))),
      ("unicode_CI", Seq("AAA", "aaa"), Seq(Row(2, "AAA"))),
      ("unicode_CI", Seq("aaa", "bbb"), Seq(Row(1, "aaa"), Row(1, "bbb"))),
      ("unicode_CI_rtrim", Seq("aaa", "AAA "), Seq(Row(2, "aaa")))
    ).foreach {
      case (collationName: String, input: Seq[String], expected: Seq[Row]) =>
        checkAnswer(sql(
          s"""
          with t as (
          select collate(col1, '$collationName') as c
          from
          values ${input.map(s => s"('$s')").mkString(", ")}
        )
        SELECT COUNT(*), c FROM t GROUP BY c
        """), expected)
    }
  }

  test("hash agg is used for binary and non-binary collations") {
    val tableNameNonBinary = "T_NON_BINARY"
    val tableNameBinary = "T_BINARY"
    withTable(tableNameNonBinary) {
      withTable(tableNameBinary) {
        sql(s"CREATE TABLE $tableNameNonBinary (c STRING COLLATE UTF8_LCASE) USING PARQUET")
        sql(s"INSERT INTO $tableNameNonBinary VALUES ('aaa')")
        sql(s"CREATE TABLE $tableNameBinary (c STRING COLLATE UTF8_BINARY) USING PARQUET")
        sql(s"INSERT INTO $tableNameBinary VALUES ('aaa')")

        val dfNonBinary = sql(s"SELECT COUNT(*), c FROM $tableNameNonBinary GROUP BY c")
        assert(collectFirst(dfNonBinary.queryExecution.executedPlan) {
          case _: HashAggregateExec | _: ObjectHashAggregateExec => ()
        }.nonEmpty)

        val dfBinary = sql(s"SELECT COUNT(*), c FROM $tableNameBinary GROUP BY c")
        assert(collectFirst(dfBinary.queryExecution.executedPlan) {
          case _: HashAggregateExec | _: ObjectHashAggregateExec => ()
        }.nonEmpty)
      }
    }
  }

  test("text writing to parquet with collation enclosed with backticks") {
    withTempPath{ path =>
      sql(s"select 'a' COLLATE `UNICODE`").write.parquet(path.getAbsolutePath)

      checkAnswer(
        spark.read.parquet(path.getAbsolutePath),
        Row("a"))
    }
  }

  test("create table with collation") {
    val tableName = "dummy_tbl"
    val collationName = "UTF8_LCASE"
    val collationId = CollationFactory.collationNameToId(collationName)

    allFileBasedDataSources.foreach { format =>
      withTable(tableName) {
        sql(
        s"""
           |CREATE TABLE $tableName (
           |  c1 STRING COLLATE $collationName
           |)
           |USING $format
           |""".stripMargin)

        sql(s"INSERT INTO $tableName VALUES ('aaa')")
        sql(s"INSERT INTO $tableName VALUES ('AAA')")

        checkAnswer(sql(s"SELECT DISTINCT COLLATION(c1) FROM $tableName"),
          Seq(Row(fullyQualifiedPrefix + collationName)))
        assert(sql(s"select c1 FROM $tableName").schema.head.dataType == StringType(collationId))
      }
    }
  }

  test("write collated data to different data sources with dataframe api") {
    val collationName = "UNICODE_CI"

    allFileBasedDataSources.foreach { format =>
      withTempPath { path =>
        val df = sql(s"SELECT c COLLATE $collationName AS c FROM VALUES ('aaa') AS data(c)")
        df.write.format(format).save(path.getAbsolutePath)

        val readback = spark.read.format(format).load(path.getAbsolutePath)
        val readbackCollation = if (collationPreservingSources.contains(format)) {
          collationName
        } else {
          "UTF8_BINARY"
        }

        checkAnswer(readback, Row("aaa"))
        checkAnswer(
          readback.selectExpr(s"collation(${readback.columns.head})"),
          Row(fullyQualifiedPrefix + readbackCollation))
      }
    }
  }

  test("add collated column with alter table") {
    val tableName = "alter_column_tbl"
    val defaultCollation = "UTF8_BINARY"
    val collationName = "UTF8_LCASE"
    val collationId = CollationFactory.collationNameToId(collationName)

    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $tableName (c1 STRING)
           |USING PARQUET
           |""".stripMargin)

      sql(s"INSERT INTO $tableName VALUES ('aaa')")
      sql(s"INSERT INTO $tableName VALUES ('AAA')")

      checkAnswer(sql(s"SELECT DISTINCT COLLATION(c1) FROM $tableName"),
        Seq(Row(fullyQualifiedPrefix + defaultCollation)))

      sql(
        s"""
           |ALTER TABLE $tableName
           |ADD COLUMN c2 STRING COLLATE $collationName
           |""".stripMargin)

      sql(s"INSERT INTO $tableName VALUES ('aaa', 'aaa')")
      sql(s"INSERT INTO $tableName VALUES ('AAA', 'AAA')")

      checkAnswer(sql(s"SELECT DISTINCT COLLATION(c2) FROM $tableName"),
        Seq(Row(fullyQualifiedPrefix + collationName)))
      assert(sql(s"select c2 FROM $tableName").schema.head.dataType == StringType(collationId))
    }
  }

  test("SPARK-48413: Alter column with collation") {
    val tableName = "testcat.alter_column_tbl"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (
           |c1 STRING,
           |c2 ARRAY<STRING>,
           |c3 MAP<INT, STRING>,
           |c4 STRUCT<t: STRING>)
           |USING PARQUET
           |""".stripMargin)
      sql(s"INSERT INTO $tableName VALUES ('a', array('b'), map(1, 'c'), struct('d'))")
      sql(s"ALTER TABLE $tableName ALTER COLUMN c1 TYPE STRING COLLATE UTF8_LCASE")
      sql(s"ALTER TABLE $tableName ALTER COLUMN c2.element TYPE STRING COLLATE UNICODE_CI")
      sql(s"ALTER TABLE $tableName ALTER COLUMN c3.value TYPE STRING COLLATE UTF8_BINARY")
      sql(s"ALTER TABLE $tableName ALTER COLUMN c4.t TYPE STRING COLLATE UNICODE")
      checkAnswer(sql(s"SELECT collation(c1), collation(c2[0]), " +
        s"collation(c3[1]), collation(c4.t) FROM $tableName"),
        Seq(Row(fullyQualifiedPrefix + "UTF8_LCASE", fullyQualifiedPrefix + "UNICODE_CI",
          fullyQualifiedPrefix + "UTF8_BINARY", fullyQualifiedPrefix + "UNICODE")))
    }
  }

  test("SPARK-50262: Alter column with collation preserve metadata") {
    def createMetadata(column: String): Metadata =
      new MetadataBuilder().putString("key", column).build()

    val tableName = "testcat.alter_column_tbl"
    withTable(tableName) {
      val df = spark.createDataFrame(
        java.util.List.of[Row](),
        StructType(Seq(
          StructField("c1", StringType, metadata = createMetadata("c1")),
          StructField("c2", ArrayType(StringType), metadata = createMetadata("c2")),
          StructField("c3", MapType(IntegerType, StringType), metadata = createMetadata("c3")),
          StructField("c4",
            StructType(Seq(StructField("t", StringType, metadata = createMetadata("c4t")))),
            metadata = createMetadata("c4"))
        ))
      )
      df.write.format("parquet").saveAsTable(tableName)

      sql(s"INSERT INTO $tableName VALUES ('a', array('b'), map(1, 'c'), struct('d'))")
      sql(s"ALTER TABLE $tableName ALTER COLUMN c1 TYPE STRING COLLATE UTF8_LCASE")
      sql(s"ALTER TABLE $tableName ALTER COLUMN c2.element TYPE STRING COLLATE UNICODE_CI")
      sql(s"ALTER TABLE $tableName ALTER COLUMN c3.value TYPE STRING COLLATE UTF8_BINARY")
      sql(s"ALTER TABLE $tableName ALTER COLUMN c4.t TYPE STRING COLLATE UNICODE")
      val testCatalog = catalog("testcat").asTableCatalog
      val columns = testCatalog.loadTable(Identifier.of(Array(), "alter_column_tbl")).columns()
      val c1Metadata = columns.find(_.name() == "c1").get.metadataInJSON()
      assert(c1Metadata === createMetadata("c1").json)
      val c2Metadata = columns.find(_.name() == "c2").get.metadataInJSON()
      assert(c2Metadata === createMetadata("c2").json)
      val c3Metadata = columns.find(_.name() == "c3").get.metadataInJSON()
      assert(c3Metadata === createMetadata("c3").json)
      val c4Metadata = columns.find(_.name() == "c4").get.metadataInJSON()
      assert(c4Metadata === createMetadata("c4").json)
      val c4tMetadata = columns.find(_.name() == "c4").get.dataType()
        .asInstanceOf[StructType].find(_.name == "t").get.metadata
      assert(c4tMetadata === createMetadata("c4t"))
    }
  }

  test("SPARK-47210: Implicit casting of collated strings") {
    val tableName = "parquet_dummy_implicit_cast_t22"
    withTable(tableName) {
      spark.sql(
        s"""
           | CREATE TABLE $tableName(c1 STRING COLLATE UTF8_LCASE,
           | c2 STRING COLLATE UNICODE, c3 STRING COLLATE UNICODE_CI, c4 STRING)
           | USING PARQUET
           |""".stripMargin)
      sql(s"INSERT INTO $tableName VALUES ('a', 'a', 'a', 'a')")
      sql(s"INSERT INTO $tableName VALUES ('A', 'A', 'A', 'A')")

      // collate literal to c1's collation
      checkAnswer(sql(s"SELECT c1 FROM $tableName WHERE c1 = 'a'"),
        Seq(Row("a"), Row("A")))
      checkAnswer(sql(s"SELECT c1 FROM $tableName WHERE 'a' = c1"),
        Seq(Row("a"), Row("A")))

      // collate c1 to UTF8_BINARY because it is explicitly set
      checkAnswer(sql(s"SELECT c1 FROM $tableName WHERE c1 = COLLATE('a', 'UTF8_BINARY')"),
        Seq(Row("a")))

      // explicit collation propagates up
      checkAnswer(
        sql(s"SELECT c1 FROM $tableName " +
          s"WHERE c1 = SUBSTR(COLLATE('a', 'UNICODE'), 0)"),
        Row("a"))

      // in operator
      checkAnswer(sql(s"SELECT c1 FROM $tableName WHERE c1 IN ('a')"),
        Seq(Row("a"), Row("A")))
      // explicitly set collation inside IN operator
      checkAnswer(sql(s"SELECT c1 FROM $tableName WHERE c1 IN ('b', COLLATE('a', 'UTF8_BINARY'))"),
        Seq(Row("a")))

      // concat without type mismatch
      checkAnswer(sql(s"SELECT c1 FROM $tableName WHERE c1 || 'a' || 'a' = 'aaa'"),
        Seq(Row("a"), Row("A")))
      checkAnswer(sql(s"SELECT c1 FROM $tableName WHERE c1 || COLLATE(c2, 'UTF8_BINARY') = 'aa'"),
        Seq(Row("a")))


      // concat + in
      checkAnswer(sql(s"SELECT c1 FROM $tableName where c1 || 'a' " +
        s"IN (COLLATE('aa', 'UTF8_LCASE'))"), Seq(Row("a"), Row("A")))
      checkAnswer(sql(s"SELECT c1 FROM $tableName where (c1 || 'a') " +
        s"IN (COLLATE('aa', 'UTF8_BINARY'))"), Seq(Row("a")))
      checkAnswer(sql(s"SELECT c1 FROM $tableName where c1 || 'a' " +
        s"IN (COLLATE('aa', 'UTF8_LCASE_RTRIM'))"), Seq(Row("a"), Row("A")))
      checkAnswer(sql(s"SELECT c1 FROM $tableName where (c1 || 'a') " +
        s"IN (COLLATE('aa', 'UTF8_BINARY_RTRIM'))"), Seq(Row("a")))


      // different explicit collations are set
      checkError(
        exception = intercept[AnalysisException] {
          sql(
            s"""
               |SELECT c1 FROM $tableName
               |WHERE COLLATE('a', 'UTF8_BINARY') = COLLATE('a', 'UNICODE')"""
              .stripMargin)
        },
        condition = "COLLATION_MISMATCH.EXPLICIT",
        parameters = Map(
          "explicitTypes" -> """"STRING COLLATE UTF8_BINARY", "STRING COLLATE UNICODE""""
        )
      )

      // in operator has different collations
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT c1 FROM $tableName WHERE c1 IN " +
            "(COLLATE('a', 'UTF8_BINARY'), COLLATE('b', 'UNICODE'))")
        },
        condition = "COLLATION_MISMATCH.EXPLICIT",
        parameters = Map(
          "explicitTypes" -> """"STRING COLLATE UTF8_BINARY", "STRING COLLATE UNICODE""""
        )
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT c1 FROM $tableName WHERE COLLATE(c1, 'UNICODE') IN " +
            "(COLLATE('a', 'UTF8_BINARY'))")
        },
        condition = "COLLATION_MISMATCH.EXPLICIT",
        parameters = Map(
          "explicitTypes" -> """"STRING COLLATE UNICODE", "STRING COLLATE UTF8_BINARY""""
        )
      )

      // concat + in
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT c1 FROM $tableName where c1 || COLLATE('a', 'UTF8_BINARY') IN " +
            s"(COLLATE('aa', 'UNICODE'))")
        },
        condition = "COLLATION_MISMATCH.EXPLICIT",
        parameters = Map(
          "explicitTypes" -> """"STRING COLLATE UTF8_BINARY", "STRING COLLATE UNICODE""""
        )
      )

      // array creation supports implicit casting
      checkAnswer(sql(s"SELECT typeof(array('a' COLLATE UNICODE, 'b')[1])"),
        Seq(Row("string collate UNICODE")))

      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT array('A', 'a' COLLATE UNICODE) == array('b' COLLATE UNICODE_CI)")
        },
        condition = "COLLATION_MISMATCH.EXPLICIT",
        parameters = Map(
          "explicitTypes" -> """"STRING COLLATE UNICODE", "STRING COLLATE UNICODE_CI""""
        )
      )

      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT array('A', 'a' COLLATE UNICODE) == array('b' COLLATE UNICODE_CI_RTRIM)")
        },
        condition = "COLLATION_MISMATCH.EXPLICIT",
        parameters = Map(
          "explicitTypes" -> """"STRING COLLATE UNICODE", "STRING COLLATE UNICODE_CI_RTRIM""""
        )
      )

      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT array_join(array('a', 'b' collate UNICODE), 'c' collate UNICODE_CI)")
        },
        condition = "COLLATION_MISMATCH.EXPLICIT",
        parameters = Map(
          "explicitTypes" -> """"STRING COLLATE UNICODE", "STRING COLLATE UNICODE_CI""""
        )
      )
    }
  }

  test("SPARK-49138: ArrayAppend and CreateMap coercion testing") {
    val df_array_append = sql(s"SELECT array_append(array('a', 'b'), 'c' COLLATE UNICODE)")
    // array_append expression
    checkAnswer(df_array_append, Seq(Row(Seq("a", "b", "c"))))
    assert(df_array_append.schema.head.dataType == ArrayType(StringType("UNICODE"), true))

    // make sure we fail this query even when collations are in
    checkError(
      exception = intercept[AnalysisException] {
        sql("select map('a' COLLATE UTF8_LCASE, 'b', 'c')")
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map("functionName" -> "`map`", "expectedNum" -> "2n (n > 0)",
        "actualNum" -> "3", "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    // make sure we fail this query even when collations are in
    checkError(
      exception = intercept[AnalysisException] {
        sql("select map('a' COLLATE UTF8_LCASE, 'b', 'c' COLLATE UNICODE, 'c')")
      },
      condition = "COLLATION_MISMATCH.EXPLICIT",
      sqlState = "42P21",
      parameters = Map(
        "explicitTypes" ->
          s""""STRING COLLATE UTF8_LCASE", "STRING COLLATE UNICODE""""
      )
    )

    // map creation keys respects proper collation
    val df_create_map = sql("select map('a' COLLATE UTF8_LCASE, 'b', 'c', 'c')")
    checkAnswer(df_create_map, Seq(Row(Map("a" -> "b", "c" -> "c"))))
    assert(df_create_map.schema.head.dataType ==
      MapType(StringType("UTF8_LCASE"), StringType("UTF8_BINARY"), false))
  }

  test("SPARK-47692: Parameter marker with EXECUTE IMMEDIATE implicit casting") {
    sql(s"DECLARE stmtStr1 = 'SELECT collation(:var1 || :var2)';")
    sql(s"DECLARE stmtStr2 = 'SELECT collation(:var1 || (\\\'a\\\' COLLATE UNICODE))';")

    checkAnswer(
      sql(
        """EXECUTE IMMEDIATE stmtStr1 USING
          | 'a' AS var1,
          | 'b' AS var2;""".stripMargin),
      Seq(Row(fullyQualifiedPrefix + "UTF8_BINARY"))
    )

    checkAnswer(
      sql(
        """EXECUTE IMMEDIATE stmtStr2 USING
          | 'a' AS var1;""".stripMargin),
      Seq(Row(fullyQualifiedPrefix + "UNICODE"))
    )
  }

  test("SPARK-47210: Cast of default collated strings in IN expression") {
    val tableName = "t1"
    withTable(tableName) {
      spark.sql(
        s"""
           | CREATE TABLE $tableName(utf8_binary STRING COLLATE UTF8_BINARY,
           | utf8_lcase STRING COLLATE UTF8_LCASE)
           | USING PARQUET
           |""".stripMargin)
      sql(s"INSERT INTO $tableName VALUES ('aaa', 'aaa')")
      sql(s"INSERT INTO $tableName VALUES ('AAA', 'AAA')")
      sql(s"INSERT INTO $tableName VALUES ('bbb', 'bbb')")
      sql(s"INSERT INTO $tableName VALUES ('BBB', 'BBB')")

      checkAnswer(sql(s"SELECT * FROM $tableName " +
        s"WHERE utf8_lcase IN " +
        s"('aaa' COLLATE UTF8_LCASE, 'bbb' COLLATE UTF8_LCASE)"),
        Seq(Row("aaa", "aaa"), Row("AAA", "AAA"), Row("bbb", "bbb"), Row("BBB", "BBB")))
      checkAnswer(sql(s"SELECT * FROM $tableName " +
        s"WHERE utf8_lcase IN ('aaa' COLLATE UTF8_LCASE, 'bbb')"),
        Seq(Row("aaa", "aaa"), Row("AAA", "AAA"), Row("bbb", "bbb"), Row("BBB", "BBB")))
    }
  }

  test("create v2 table with collation column") {
    val tableName = "testcat.table_name"
    val collationName = "UTF8_LCASE"
    val collationId = CollationFactory.collationNameToId(collationName)

    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $tableName (c1 string COLLATE $collationName)
           |USING $v2Source
           |""".stripMargin)

      val testCatalog = catalog("testcat").asTableCatalog
      val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))

      assert(table.name == tableName)
      assert(table.partitioning.isEmpty)
      assert(table.properties == withDefaultOwnership(Map("provider" -> v2Source)).asJava)
      assert(table.columns().head.dataType() == StringType(collationId))

      val rdd = spark.sparkContext.parallelize(table.asInstanceOf[InMemoryTable].rows)
      checkAnswer(spark.internalCreateDataFrame(rdd,
        CatalogV2Util.v2ColumnsToStructType(table.columns)), Seq.empty)

      sql(s"INSERT INTO $tableName VALUES ('a'), ('A')")

      checkAnswer(sql(s"SELECT DISTINCT COLLATION(c1) FROM $tableName"),
        Seq(Row(fullyQualifiedPrefix + collationName)))
      assert(sql(s"select c1 FROM $tableName").schema.head.dataType == StringType(collationId))
    }
  }

  test("disable partition on collated string column") {
    def createTable(partitionColumns: String*): Unit = {
      val tableName = "test_partition_tbl"
      withTable(tableName) {
        sql(
          s"""
             |CREATE TABLE $tableName
             |(id INT, c1 STRING COLLATE UNICODE, c2 string)
             |USING parquet
             |PARTITIONED BY (${partitionColumns.mkString(",")})
             |""".stripMargin)
      }
    }

    // should work fine on non collated columns
    createTable("id")
    createTable("c2")
    createTable("id", "c2")

    Seq(Seq("c1"), Seq("c1", "id"), Seq("c1", "c2")).foreach { partitionColumns =>
      checkError(
        exception = intercept[AnalysisException] {
          createTable(partitionColumns: _*)
        },
        condition = "INVALID_PARTITION_COLUMN_DATA_TYPE",
        parameters = Map("type" -> "\"STRING COLLATE UNICODE\"")
      );
    }
  }

  test("shuffle respects collation") {
    val in = (('a' to 'z') ++ ('A' to 'Z')).map(_.toString * 3).map(Row.apply(_))

    val schema = StructType(StructField(
      "col",
      StringType(CollationFactory.collationNameToId("UTF8_LCASE"))) :: Nil)
    val df = spark.createDataFrame(sparkContext.parallelize(in), schema)

    df.repartition(10, df.col("col")).foreachPartition(
      (rowIterator: Iterator[Row]) => {
        val partitionData = rowIterator.map(r => r.getString(0)).toArray
        partitionData.foreach(s => {
          // assert that both lower and upper case of the string are present in the same partition.
          assert(partitionData.contains(s.toLowerCase()))
          assert(partitionData.contains(s.toUpperCase()))
        })
    })
  }

  test("Generated column expressions using collations - errors out") {
    checkError(
      exception = intercept[AnalysisException] {
        sql(
          s"""
             |CREATE TABLE testcat.test_table(
             |  c1 STRING COLLATE UNICODE,
             |  c2 STRING COLLATE UNICODE GENERATED ALWAYS AS (SUBSTRING(c1, 0, 1))
             |)
             |USING $v2Source
             |""".stripMargin)
      },
      condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      parameters = Map(
        "fieldName" -> "c2",
        "expressionStr" -> "SUBSTRING(c1, 0, 1)",
        "reason" ->
          "generation expression cannot contain non utf8 binary collated string type"))

    checkError(
      exception = intercept[AnalysisException] {
        sql(
          s"""
             |CREATE TABLE testcat.test_table(
             |  c1 STRING COLLATE UNICODE,
             |  c2 STRING COLLATE UNICODE GENERATED ALWAYS AS (LOWER(c1))
             |)
             |USING $v2Source
             |""".stripMargin)
      },
      condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      parameters = Map(
        "fieldName" -> "c2",
        "expressionStr" -> "LOWER(c1)",
        "reason" ->
          "generation expression cannot contain non utf8 binary collated string type"))

    checkError(
      exception = intercept[AnalysisException] {
        sql(
          s"""
             |CREATE TABLE testcat.test_table(
             |  struct1 STRUCT<a: STRING COLLATE UNICODE>,
             |  c2 STRING COLLATE UNICODE GENERATED ALWAYS AS (UCASE(struct1.a))
             |)
             |USING $v2Source
             |""".stripMargin)
      },
      condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      parameters = Map(
        "fieldName" -> "c2",
        "expressionStr" -> "UCASE(struct1.a)",
        "reason" ->
          "generation expression cannot contain non utf8 binary collated string type"))
  }

  test("Generated column expressions using table default collation - errors out") {
    // The referenced columns are declared as plain STRING (default UTF8_BINARY), but the
    // table-level DEFAULT COLLATION makes them effectively non-UTF8 binary collated. The
    // generation expression must be rejected the same way an explicit per-column COLLATE would be.
    checkError(
      exception = intercept[AnalysisException] {
        sql(
          s"""
             |CREATE TABLE testcat.test_table(
             |  c1 STRING,
             |  c2 STRING GENERATED ALWAYS AS (SUBSTRING(c1, 0, 1))
             |)
             |USING $v2Source
             |DEFAULT COLLATION UNICODE
             |""".stripMargin)
      },
      condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      parameters = Map(
        "fieldName" -> "c2",
        "expressionStr" -> "SUBSTRING(c1, 0, 1)",
        "reason" ->
          "generation expression cannot contain non utf8 binary collated string type"))

    checkError(
      exception = intercept[AnalysisException] {
        sql(
          s"""
             |CREATE TABLE testcat.test_table(
             |  c1 STRING,
             |  c2 STRING GENERATED ALWAYS AS (LOWER(c1))
             |)
             |USING $v2Source
             |DEFAULT COLLATION UTF8_LCASE
             |""".stripMargin)
      },
      condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      parameters = Map(
        "fieldName" -> "c2",
        "expressionStr" -> "LOWER(c1)",
        "reason" ->
          "generation expression cannot contain non utf8 binary collated string type"))

    checkError(
      exception = intercept[AnalysisException] {
        sql(
          s"""
             |CREATE TABLE testcat.test_table(
             |  struct1 STRUCT<a: STRING>,
             |  c2 STRING GENERATED ALWAYS AS (UCASE(struct1.a))
             |)
             |USING $v2Source
             |DEFAULT COLLATION UNICODE
             |""".stripMargin)
      },
      condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      parameters = Map(
        "fieldName" -> "c2",
        "expressionStr" -> "UCASE(struct1.a)",
        "reason" ->
          "generation expression cannot contain non utf8 binary collated string type"))
  }

  test("Generated column with non-string output referencing collated column - errors out") {
    // The non-UTF8 collation check is structural: a generation expression that references a
    // collated string column is rejected even when the generated column's own type is not a
    // string (here INT). This must hold both for an explicit per-column collation and for a
    // table-level DEFAULT COLLATION.
    checkError(
      exception = intercept[AnalysisException] {
        sql(
          s"""
             |CREATE TABLE testcat.test_table(
             |  c1 STRING COLLATE UNICODE,
             |  c2 INT GENERATED ALWAYS AS (LENGTH(c1))
             |)
             |USING $v2Source
             |""".stripMargin)
      },
      condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      parameters = Map(
        "fieldName" -> "c2",
        "expressionStr" -> "LENGTH(c1)",
        "reason" ->
          "generation expression cannot contain non utf8 binary collated string type"))

    checkError(
      exception = intercept[AnalysisException] {
        sql(
          s"""
             |CREATE TABLE testcat.test_table(
             |  c1 STRING,
             |  c2 INT GENERATED ALWAYS AS (LENGTH(c1))
             |)
             |USING $v2Source
             |DEFAULT COLLATION UNICODE
             |""".stripMargin)
      },
      condition = "UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      parameters = Map(
        "fieldName" -> "c2",
        "expressionStr" -> "LENGTH(c1)",
        "reason" ->
          "generation expression cannot contain non utf8 binary collated string type"))
  }

  test("Generated column with UTF8_BINARY default collation is allowed") {
    withTable("testcat.test_table") {
      sql(
        s"""
           |CREATE TABLE testcat.test_table(
           |  c1 STRING,
           |  c2 STRING GENERATED ALWAYS AS (SUBSTRING(c1, 0, 1))
           |)
           |USING $v2Source
           |DEFAULT COLLATION UTF8_BINARY
           |""".stripMargin)
    }
  }

  test("Unresolved column in generated column under DEFAULT COLLATION reports a friendly error") {
    val query =
      s"""
         |CREATE TABLE testcat.test_table(
         |  c1 STRING,
         |  c2 INT GENERATED ALWAYS AS (LENGTH(c_typo))
         |)
         |USING $v2Source
         |DEFAULT COLLATION UNICODE
         |""".stripMargin
    val start = query.indexOf("c_typo")
    checkError(
      exception = intercept[AnalysisException](sql(query)),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      parameters = Map(
        "objectName" -> "`c_typo`",
        "proposal" -> "`c1`, `c2`"),
      queryContext = Array(ExpectedContext("c_typo", start, start + "c_typo".length - 1)))
  }

  test("CREATE TABLE with DEFAULT COLLATION correctly applies collation") {
    val t = "testcat.ns1.tbl"
    withTable(t) {
      val queryExecutions = QueryTest.withQueryExecutionsCaptured(spark) {
        sql(s"CREATE TABLE $t (c1 STRING, c2 STRING COLLATE UNICODE) " +
          s"DEFAULT COLLATION UTF8_LCASE")
      }
      val resolvedIdentifier = queryExecutions.flatMap { qe =>
        qe.analyzed.collectFirst { case ri: ResolvedIdentifier => ri }
      }.headOption
      assert(resolvedIdentifier.nonEmpty,
        "Expected a ResolvedIdentifier in the analyzed CREATE TABLE plan")
      val output = resolvedIdentifier.get.output
      assert(output.nonEmpty,
        "Expected the ResolvedIdentifier to expose the table columns as output")

      // c1 has no explicit collation, so it inherits the table default collation.
      assert(output.find(_.name == "c1").map(_.dataType).contains(StringType("UTF8_LCASE")))
      // c2 has an explicit collation and must be left untouched.
      assert(output.find(_.name == "c2").map(_.dataType).contains(StringType("UNICODE")))
    }
  }

  test("Cast expression for collations") {
    checkAnswer(
      sql(s"SELECT collation(cast('a' as string collate utf8_lcase))"),
      Seq(Row(fullyQualifiedPrefix + "UTF8_LCASE")))

    checkAnswer(
      sql(s"SELECT collation('a' :: string collate utf8_lcase)"),
      Seq(Row(fullyQualifiedPrefix + "UTF8_LCASE")))

    checkAnswer(sql(s"SELECT cast(1 as string)"), Seq(Row("1")))
    checkAnswer(sql(s"SELECT cast('A' as string)"), Seq(Row("A")))
  }

  test("cast using the dataframe api") {
    val tableName = "cast_table"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (name STRING COLLATE UTF8_LCASE) USING PARQUET")

      var df = spark.read.table(tableName)
        .withColumn("name", col("name").cast("STRING COLLATE UNICODE"))

      assert(df.schema.fields.head.dataType === StringType("UNICODE"))

      df = spark.read.table(tableName)
        .withColumn("name", col("name").cast("STRING COLLATE UTF8_BINARY"))

      assert(df.schema.fields.head.dataType === StringType)
    }
  }

  test("Create dataframe with non utf8 binary collation") {
    val schema = StructType(Seq(StructField("Name", StringType("UNICODE_CI"))))
    val data = Seq(Row("Alice"), Row("Bob"), Row("bob"))
    val df = spark.createDataFrame(sparkContext.parallelize(data), schema)

    checkAnswer(
      df.groupBy("name").count(),
      Seq(Row("Alice", 1), Row("Bob", 2))
    )
  }

  test("Aggregation on complex containing collated strings") {
    val table = "table_agg"
    // array
    withTable(table) {
      sql(s"create table $table (a array<string collate utf8_lcase>) using parquet")
      sql(s"insert into $table values (array('aaa')), (array('AAA'))")
      val result = sql(s"select distinct a from $table").collect()
      assert(result.length === 1)
      val data = result.head.getSeq[String](0)
      assert(data === Array("aaa") || data === Array("AAA"))
    }
    // map doesn't support aggregation
    withTable(table) {
      withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        sql(s"create table $table (m map<string collate utf8_lcase, string>) using parquet")
      }
      val query = s"select distinct m from $table"
      checkError(
        exception = intercept[ExtendedAnalysisException](sql(query)),
        condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
        parameters = Map(
          "colName" -> "`m`",
          "dataType" -> toSQLType(MapType(
            StringType(CollationFactory.collationNameToId("UTF8_LCASE")),
            StringType))),
        context = ExpectedContext(query, 0, query.length - 1)
      )
    }
    // struct
    withTable(table) {
      sql(s"create table $table (s struct<fld:string collate utf8_lcase>) using parquet")
      sql(s"insert into $table values (named_struct('fld', 'aaa')), (named_struct('fld', 'AAA'))")
      val result = sql(s"select s.fld from $table group by s").collect()
      assert(result.length === 1)
      val data = result.head.getString(0)
      assert(data === "aaa" || data === "AAA")
    }
  }

  test("Joins on complex types containing collated strings") {
    val tableLeft = "table_join_le"
    val tableRight = "table_join_ri"
    // array
    withTable(tableLeft, tableRight) {
      Seq(tableLeft, tableRight).map(tab =>
        sql(s"create table $tab (a array<string collate utf8_lcase>) using parquet"))
      Seq((tableLeft, "array('aaa')"), (tableRight, "array('AAA')")).map{
        case (tab, data) => sql(s"insert into $tab values ($data)")
      }
      checkAnswer(sql(
        s"""
           |select $tableLeft.a from $tableLeft
           |join $tableRight on $tableLeft.a = $tableRight.a
           |""".stripMargin), Seq(Row(Seq("aaa"))))
    }
    // map doesn't support joins
    withTable(tableLeft, tableRight) {
      withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        Seq(tableLeft, tableRight).map(tab =>
          sql(s"create table $tab (m map<string collate utf8_lcase, string>) using parquet"))
      }
      val query =
        s"select $tableLeft.m from $tableLeft join $tableRight on $tableLeft.m = $tableRight.m"
      val ctx = s"$tableLeft.m = $tableRight.m"
      checkError(
        exception = intercept[AnalysisException](sql(query)),
        condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
        parameters = Map(
          "functionName" -> "`=`",
          "dataType" -> toSQLType(MapType(
            StringType(CollationFactory.collationNameToId("UTF8_LCASE")),
            StringType
          )),
          "sqlExpr" -> "\"(m = m)\""),
        context = ExpectedContext(ctx, query.length - ctx.length, query.length - 1))
    }
    // struct
    withTable(tableLeft, tableRight) {
      Seq(tableLeft, tableRight).map(tab =>
        sql(s"create table $tab (s struct<fld:string collate utf8_lcase>) using parquet"))
      Seq(
        (tableLeft, "named_struct('fld', 'aaa')"),
        (tableRight, "named_struct('fld', 'AAA')")
      ).map {
        case (tab, data) => sql(s"insert into $tab values ($data)")
      }
      checkAnswer(sql(
        s"""
           |select $tableLeft.s.fld from $tableLeft
           |join $tableRight on $tableLeft.s = $tableRight.s
           |""".stripMargin), Seq(Row("aaa")))
    }
  }

  test("Check order by on table with collated string column") {
    val tableName = "t"
    Seq(
      // (collationName, data, expResult)
      (
        "", // non-collated
        Seq((5, "bbb"), (3, "a"), (1, "A"), (4, "aaaa"), (6, "cc"), (2, "BbB")),
        Seq(1, 2, 3, 4, 5, 6)
      ),
      (
        "UTF8_BINARY",
        Seq((5, "bbb"), (3, "a"), (1, "A"), (4, "aaaa"), (6, "cc"), (2, "BbB")),
        Seq(1, 2, 3, 4, 5, 6)
      ),
      (
        "UTF8_LCASE",
        Seq((2, "bbb"), (1, "a"), (1, "A"), (1, "aaaa"), (3, "cc"), (2, "BbB")),
        Seq(1, 1, 1, 2, 2, 3)
      ),
      (
        "UNICODE",
        Seq((4, "bbb"), (1, "a"), (2, "A"), (3, "aaaa"), (6, "cc"), (5, "BbB")),
        Seq(1, 2, 3, 4, 5, 6)
      ),
      (
        "UNICODE_CI",
        Seq((2, "bbb"), (1, "a"), (1, "A"), (1, "aaaa"), (3, "cc"), (2, "BbB")),
        Seq(1, 1, 1, 2, 2, 3)
      )
    ).foreach {
      case (collationName, data, expResult) =>
        val collationSetup = if (collationName.isEmpty) "" else "collate " + collationName
        withTable(tableName) {
          sql(s"create table $tableName (c1 integer, c2 string $collationSetup)")
          data.foreach {
            case (c1, c2) =>
              sql(s"insert into $tableName values ($c1, '$c2')")
          }
          checkAnswer(sql(s"select c1 from $tableName order by c2"), expResult.map(Row(_)))
        }
    }
  }

  test("Check order by on StructType") {
    Seq(
      // (collationName, data, expResult)
      (
        "", // non-collated
        Seq((5, "b", "A"), (3, "aa", "A"), (6, "b", "B"), (2, "A", "c"), (1, "A", "D"),
          (4, "aa", "B")),
        Seq(1, 2, 3, 4, 5, 6)
      ),
      (
        "UTF8_BINARY",
        Seq((5, "b", "A"), (3, "aa", "A"), (6, "b", "B"), (2, "A", "c"), (1, "A", "D"),
          (4, "aa", "B")),
        Seq(1, 2, 3, 4, 5, 6)
      ),
      (
        "UTF8_LCASE",
        Seq((3, "A", "C"), (2, "A", "b"), (2, "a", "b"), (4, "B", "c"), (1, "a", "a"),
          (5, "b", "d")),
        Seq(1, 2, 2, 3, 4, 5)
      ),
      (
        "UNICODE",
        Seq((4, "A", "C"), (3, "A", "b"), (2, "a", "b"), (5, "b", "c"), (1, "a", "a"),
          (6, "b", "d")),
        Seq(1, 2, 3, 4, 5, 6)
      ),
      (
        "UNICODE_CI",
        Seq((3, "A", "C"), (2, "A", "b"), (2, "a", "b"), (4, "B", "c"), (1, "a", "a"),
          (5, "b", "d")),
        Seq(1, 2, 2, 3, 4, 5)
      )
    ).foreach {
      case (collationName, data, expResult) =>
        val collationSetup = if (collationName.isEmpty) "" else "collate " + collationName
        val tableName = "t"
        withTable(tableName) {
          sql(s"create table $tableName (c1 integer, c2 struct<" +
            s"s1: string $collationSetup," +
            s"s2: string $collationSetup>)")
          data.foreach {
            case (c1, s1, s2) =>
              sql(s"insert into $tableName values ($c1, struct('$s1', '$s2'))")
          }
          checkAnswer(sql(s"select c1 from $tableName order by c2"), expResult.map(Row(_)))
        }
    }
  }

  test("Check order by on StructType with few collated fields") {
    val data = Seq(
      (2, "b", "a", "a", "a", "a"),
      (4, "b", "b", "B", "a", "a"),
      (1, "a", "a", "a", "a", "a"),
      (6, "b", "b", "b", "B", "B"),
      (3, "b", "b", "a", "a", "a"),
      (5, "b", "b", "b", "B", "a"))
    val tableName = "t"
    withTable(tableName) {
      sql(s"create table $tableName (c1 integer, c2 struct<" +
        s"s1: string, " +
        s"s2: string collate UTF8_BINARY, " +
        s"s3: string collate UTF8_LCASE, " +
        s"s4: string collate UNICODE, " +
        s"s5: string collate UNICODE_CI>)")
      data.foreach {
        case (order, s1, s2, s3, s4, s5) =>
          sql(s"insert into $tableName values ($order, struct('$s1', '$s2', '$s3', '$s4', '$s5'))")
      }
      val expResult = Seq(1, 2, 3, 4, 5, 6)
      checkAnswer(sql(s"select c1 from $tableName order by c2"), expResult.map(Row(_)))
    }
  }

  test("Check order by on ArrayType with collated strings") {
    Seq(
      // (collationName, order, data)
      (
        "",
        Seq((3, Seq("b", "Aa", "c")), (2, Seq("A", "b")), (1, Seq("A")), (2, Seq("A", "b"))),
        Seq(1, 2, 2, 3)
      ),
      (
        "UTF8_BINARY",
        Seq((3, Seq("b", "Aa", "c")), (2, Seq("A", "b")), (1, Seq("A")), (2, Seq("A", "b"))),
        Seq(1, 2, 2, 3)
      ),
      (
        "UTF8_LCASE",
        Seq((4, Seq("B", "a")), (4, Seq("b", "A")), (2, Seq("aa")), (1, Seq("A")),
          (5, Seq("b", "e")), (3, Seq("b"))),
        Seq(1, 2, 3, 4, 4, 5)
      ),
      (
        "UNICODE",
        Seq((5, Seq("b", "C")), (4, Seq("b", "AA")), (1, Seq("a")), (4, Seq("b", "AA")),
          (3, Seq("b")), (2, Seq("A", "a"))),
        Seq(1, 2, 3, 4, 4, 5)
      ),
      (
        "UNICODE_CI",
        Seq((4, Seq("B", "a")), (4, Seq("b", "A")), (2, Seq("aa")), (1, Seq("A")),
          (5, Seq("b", "e")), (3, Seq("b"))),
        Seq(1, 2, 3, 4, 4, 5)
      )
    ).foreach {
      case (collationName, dataWithOrder, expResult) =>
        val collationSetup = if (collationName.isEmpty) "" else "collate " + collationName
        val tableName1 = "t1"
        val tableName2 = "t2"
        withTable(tableName1, tableName2) {
          sql(s"create table $tableName1 (c1 integer, c2 array<string $collationSetup>)")
          sql(s"create table $tableName2 (c1 integer," +
            s" c2 struct<f1: array<string $collationSetup>>)")
          dataWithOrder.foreach {
            case (order, data) =>
              val arrayData = data.map(d => s"'$d'").mkString(", ")
              sql(s"insert into $tableName1 values ($order, array($arrayData))")
              sql(s"insert into $tableName2 values ($order, struct(array($arrayData)))")
          }
          checkAnswer(sql(s"select c1 from $tableName1 order by c2"), expResult.map(Row(_)))
          checkAnswer(sql(s"select c1 from $tableName2 order by c2"), expResult.map(Row(_)))
        }
    }
  }

  test("Check order by on StructType with different types containing collated strings") {
    val data = Seq(
      (5, ("b", Seq(("b", "B", "a"), ("a", "a", "a")), "a")),
      (2, ("b", Seq(("a", "a", "a")), "a")),
      (2, ("b", Seq(("a", "a", "a")), "a")),
      (4, ("b", Seq(("b", "a", "a")), "a")),
      (3, ("b", Seq(("a", "a", "a"), ("a", "a", "a")), "a")),
      (5, ("b", Seq(("b", "B", "a")), "a")),
      (4, ("b", Seq(("b", "a", "a")), "a")),
      (6, ("b", Seq(("b", "b", "B")), "A")),
      (5, ("b", Seq(("b", "b", "a")), "a")),
      (1, ("a", Seq(("a", "a", "a")), "a")),
      (7, ("b", Seq(("b", "b", "B")), "b")),
      (6, ("b", Seq(("b", "b", "B")), "a")),
      (5, ("b", Seq(("b", "b", "a")), "a"))
    )
    val tableName = "t"
    withTable(tableName) {
      sql(s"create table $tableName " +
        s"(c1 integer," +
        s"c2 string," +
        s"c3 array<struct<f1: string collate UTF8_BINARY," +
        s"f2 string collate UTF8_LCASE," +
        s"f3 string collate UNICODE>>," +
        s"c4 string collate UNICODE_CI)")
      data.foreach {
        case (c1, (c2, c3, c4)) =>
          val c3String = c3.map { case (f1, f2, f3) => s"struct('$f1', '$f2', '$f3')"}
            .mkString(", ")
          sql(s"insert into $tableName values ($c1, '$c2', array($c3String), '$c4')")
      }
      val expResult = Seq(1, 2, 2, 3, 4, 4, 5, 5, 5, 5, 6, 6, 7)
      checkAnswer(sql(s"select c1 from $tableName order by c2, c3, c4"), expResult.map(Row(_)))
    }
  }

  for (collation <- Seq("UTF8_BINARY", "UTF8_LCASE", "UNICODE", "UNICODE_CI",
    "UNICODE_CI_RTRIM", "")) {
    for (codeGen <- Seq("NO_CODEGEN", "CODEGEN_ONLY")) {
      val collationSetup = if (collation.isEmpty) "" else " COLLATE " + collation
      val supportsBinaryEquality = collation.isEmpty || collation == "UNICODE" ||
        CollationFactory.fetchCollation(collation).supportsBinaryEquality

      test(s"Group by on map containing$collationSetup strings ($codeGen)") {
        val tableName = "t"

        withTable(tableName) {
          withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> codeGen,
            SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true"
          ) {
            sql(s"create table $tableName" +
              s" (m map<string$collationSetup, string$collationSetup>)")
            sql(s"insert into $tableName values (map('aaa', 'AAA'))")
            sql(s"insert into $tableName values (map('AAA', 'aaa'))")
            sql(s"insert into $tableName values (map('aaa', 'AAA'))")
            sql(s"insert into $tableName values (map('bbb', 'BBB'))")
            sql(s"insert into $tableName values (map('aAA', 'AaA'))")
            sql(s"insert into $tableName values (map('BBb', 'bBB'))")
            sql(s"insert into $tableName values (map('aaaa', 'AAA'))")

            val df = sql(s"select count(*) from $tableName group by m")
            if (supportsBinaryEquality) {
              checkAnswer(df, Seq(Row(2), Row(1), Row(1), Row(1), Row(1), Row(1)))
            } else {
              checkAnswer(df, Seq(Row(4), Row(2), Row(1)))
            }
          }
        }
      }

      test(s"Group by on map containing structs with $collationSetup strings ($codeGen)") {
        val tableName = "t"

        withTable(tableName) {
          withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> codeGen,
            SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true"
          ) {
            sql(s"create table $tableName" +
              s" (m map<struct<fld1: string$collationSetup, fld2: string$collationSetup>, " +
              s"struct<fld1: string$collationSetup, fld2: string$collationSetup>>)")
            sql(s"insert into $tableName values " +
              s"(map(struct('aaa', 'bbb'), struct('ccc', 'ddd')))")
            sql(s"insert into $tableName values " +
              s"(map(struct('Aaa', 'BBB'), struct('cCC', 'dDd')))")
            sql(s"insert into $tableName values " +
              s"(map(struct('AAA', 'BBb'), struct('cCc', 'DDD')))")
            sql(s"insert into $tableName values " +
              s"(map(struct('aaa', 'bbB'), struct('CCC', 'DDD')))")

            val df = sql(s"select count(*) from $tableName group by m")
            if (supportsBinaryEquality) {
              checkAnswer(df, Seq(Row(1), Row(1), Row(1), Row(1)))
            } else {
              checkAnswer(df, Seq(Row(4)))
            }
          }
        }
      }

      test(s"Group by on map containing arrays with$collationSetup strings ($codeGen)") {
        val tableName = "t"

        withTable(tableName) {
          withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> codeGen,
            SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true"
          ) {
            sql(s"create table $tableName " +
              s"(m map<array<string$collationSetup>, array<string$collationSetup>>)")
            sql(s"insert into $tableName values (map(array('aaa', 'bbb'), array('ccc', 'ddd')))")
            sql(s"insert into $tableName values (map(array('AAA', 'BbB'), array('Ccc', 'ddD')))")
            sql(s"insert into $tableName values (map(array('AAA', 'BbB', 'Ccc'), array('ddD')))")
            sql(s"insert into $tableName values (map(array('aAa', 'Bbb'), array('CCC', 'DDD')))")
            sql(s"insert into $tableName values (map(array('AAa', 'BBb'), array('cCC', 'DDd')))")
            sql(s"insert into $tableName values (map(array('AAA', 'BBB', 'CCC'), array('DDD')))")

            val df = sql(s"select count(*) from $tableName group by m")
            if (supportsBinaryEquality) {
              checkAnswer(df, Seq(Row(1), Row(1), Row(1), Row(1), Row(1), Row(1)))
            } else {
              checkAnswer(df, Seq(Row(4), Row(2)))
            }
          }
        }
      }

      test(s"Check that order by on map with$collationSetup strings fails ($codeGen)") {
        val tableName = "t"
        withTable(tableName) {
          withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> codeGen,
            SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true"
          ) {
            sql(s"create table $tableName" +
              s" (m map<string$collationSetup, string$collationSetup>, " +
              s"  c integer)")
            sql(s"insert into $tableName values (map('aaa', 'AAA'), 1)")
            sql(s"insert into $tableName values (map('BBb', 'bBB'), 2)")

            val query = s"select c from $tableName order by m"
            val ctx = "m"
            checkError(
              exception = intercept[AnalysisException](sql(query)),
              condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
              parameters = Map(
                "functionName" -> "`sortorder`",
                "dataType" -> s"\"MAP<STRING$collationSetup, STRING$collationSetup>\"",
                "sqlExpr" -> "\"m ASC NULLS FIRST\""
              ),
              context = ExpectedContext(
                fragment = ctx,
                start = query.length - ctx.length,
                stop = query.length - 1
              )
            )
          }
        }
      }
    }
  }

  test("Support operations on complex types containing collated strings") {
    checkAnswer(sql("select reverse('abc' collate utf8_lcase)"), Seq(Row("cba")))
    checkAnswer(sql(
      """
        |select reverse(array('a' collate utf8_lcase,
        |'b' collate utf8_lcase))
        |""".stripMargin), Seq(Row(Seq("b", "a"))))
    checkAnswer(sql(
      """
        |select array_join(array('a' collate utf8_lcase,
        |'b' collate utf8_lcase), ', ' collate utf8_lcase)
        |""".stripMargin), Seq(Row("a, b")))
    checkAnswer(sql(
      """
        |select array_join(array('a' collate utf8_lcase,
        |'b' collate utf8_lcase, null), ', ' collate utf8_lcase,
        |'c' collate utf8_lcase)
        |""".stripMargin), Seq(Row("a, b, c")))
    checkAnswer(sql(
      """
        |select concat('a' collate utf8_lcase, 'b' collate utf8_lcase)
        |""".stripMargin), Seq(Row("ab")))
    checkAnswer(sql(
      """
        |select concat(array('a' collate utf8_lcase, 'b' collate utf8_lcase))
        |""".stripMargin), Seq(Row(Seq("a", "b"))))
    checkAnswer(sql(
      """
        |select map('a' collate utf8_lcase, 1, 'b' collate utf8_lcase, 2)
        |['A' collate utf8_lcase]
        |""".stripMargin), Seq(Row(1)))
    checkAnswer(sql(
      """
        |select map('a' collate utf8_lcase, 1, 'b' collate utf8_lcase, 2)['A']
        |""".stripMargin), Seq(Row(1)))
  }

  test("window aggregates should respect collation") {
    val t1 = "T_NON_BINARY"
    val t2 = "T_BINARY"

    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1 (c STRING COLLATE UTF8_LCASE, i int) USING PARQUET")
      sql(s"INSERT INTO $t1 VALUES ('aA', 2), ('Aa', 1), ('ab', 3), ('aa', 1)")

      sql(s"CREATE TABLE $t2 (c STRING, i int) USING PARQUET")
      // Same input but already normalized to lowercase.
      sql(s"INSERT INTO $t2 VALUES ('aa', 2), ('aa', 1), ('ab', 3), ('aa', 1)")

      val dfNonBinary =
        sql(s"SELECT lower(c), i, nth_value(i, 2) OVER (PARTITION BY c ORDER BY i) FROM $t1")
      val dfBinary =
        sql(s"SELECT c, i, nth_value(i, 2) OVER (PARTITION BY c ORDER BY i) FROM $t2")
      checkAnswer(dfNonBinary, dfBinary)
    }
  }

  test("Window functions with implicit collation rule") {
    val table = "table"
    withTable(table) {
      sql(s"CREATE TABLE $table(s1 string, s2 string collate utf8_lcase, i int)")
      sql(s"INSERT INTO $table VALUES ('aA', 'aA', 2), ('Aa', 'Aa', 1)," +
        s"('ab', 'ab', 3), ('aa', 'aa', 1)")

      checkAnswer(
        sql(s"select s1 collate unicode = " +
          s"(first(s1) over (partition by s1 order by i)) from $table;"),
        Seq(Row(true), Row(true), Row(true), Row(true)))
      checkAnswer(
        sql(s"select s1 = " +
          s"(first(s1 collate unicode) over (partition by s1 order by i)) from $table;"),
        Seq(Row(true), Row(true), Row(true), Row(true)))
      checkAnswer(
        sql(s"select s2 = " +
          s"(first(s2) over (partition by s2 order by i)) from $table;"),
        Seq(Row(true), Row(true), Row(true), Row(true)))
    }
  }

  test("CommonExpressionRef inherits different collation strengths") {
    val table = "table"
    // Implicit collation strength
    withTable(table) {
      sql(s"CREATE TABLE $table (c1 STRING COLLATE UTF8_LCASE)")
      sql(s"INSERT INTO $table VALUES ('test'), ('OTHER')")

      checkAnswer(
        sql(s"SELECT NULLIF(c1, 'TEST') FROM $table"),
        Seq(Row(null), Row("OTHER"))
      )
    }

    // Explicit collation strength
    withTable(table) {
      sql(s"CREATE TABLE $table (c1 STRING COLLATE UNICODE)")
      sql(s"INSERT INTO $table VALUES ('test'), ('OTHER')")
      checkAnswer(
        sql(s"SELECT NULLIF('test' COLLATE UTF8_LCASE, c1) FROM $table"),
        Seq(Row(null), Row("test"))
      )
    }

    // Default collation strength
    withTable(table) {
      sql(s"CREATE TABLE $table (c1 STRING COLLATE UNICODE_CI)")
      sql(s"INSERT INTO $table VALUES ('TEST'), ('OTHER')")
      checkAnswer(
        sql(s"SELECT NULLIF('test', c1) FROM $table"),
        Seq(Row(null), Row("test"))
      )
    }
  }

  test("CommonExpressionRef of BETWEEN inherits different collation strengths") {
    val table = "table"
    // Implicit collation strength
    withTable(table) {
      sql(s"CREATE TABLE $table (c1 STRING COLLATE UTF8_LCASE)")
      sql(s"INSERT INTO $table VALUES ('test'), ('OTHER')")
      checkAnswer(
        sql(s"SELECT c1 BETWEEN 'TEST' AND 'TEST' FROM $table"),
        Seq(Row(true), Row(false))
      )
    }

    // Explicit collation strength
    withTable(table) {
      sql(s"CREATE TABLE $table (c1 STRING COLLATE UNICODE)")
      sql(s"INSERT INTO $table VALUES ('TEST'), ('OTHER')")
      checkAnswer(
        sql(s"SELECT 'test' COLLATE UTF8_LCASE BETWEEN c1 AND c1 FROM $table"),
        Seq(Row(true), Row(false))
      )
    }
  }

  test("hash join should be used for collated strings if sort merge join is not forced") {
    val t1 = "T_1"
    val t2 = "T_2"

    case class HashJoinTestCase[R](collation: String, data1: String, data2: String, result: R)
    val testCases = Seq(
      HashJoinTestCase("UTF8_BINARY", "aa", "AA", Seq(Row("aa", 1, "aa", 2))),
      HashJoinTestCase("UTF8_LCASE", "aa", "AA", Seq(Row("aa", 1, "AA", 2), Row("aa", 1, "aa", 2))),
      HashJoinTestCase("UNICODE", "aa", "AA", Seq(Row("aa", 1, "aa", 2))),
      HashJoinTestCase("UNICODE_CI", "aa", "AA", Seq(Row("aa", 1, "AA", 2), Row("aa", 1, "aa", 2))),
      HashJoinTestCase("UNICODE_CI_RTRIM", "aa", "AA ", Seq(Row("aa", 1, "AA ", 2),
        Row("aa", 1, "aa", 2)))
    )
    for {
      t <- testCases
      broadcastJoinThreshold <- Seq(-1, SQLConf.get.getConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD))
    } {
      withTable(t1, t2) {
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> broadcastJoinThreshold.toString) {
          sql(s"CREATE TABLE $t1 (x STRING COLLATE ${t.collation}, i int) USING PARQUET")
          sql(s"INSERT INTO $t1 VALUES ('${t.data1}', 1)")

          sql(s"CREATE TABLE $t2 (y STRING COLLATE ${t.collation}, j int) USING PARQUET")
          sql(s"INSERT INTO $t2 VALUES ('${t.data2}', 2), ('${t.data1}', 2)")

          val df = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.x = $t2.y")
          checkAnswer(df, t.result)

          val queryPlan = df.queryExecution.executedPlan

          // confirm that right kind of join is used.
          checkRightTypeOfJoinUsed(queryPlan)

          if (isSortMergeForced) {
            // Confirm proper injection of collation key.
            checkCollationKeyInQueryPlan(queryPlan, t.collation)
          }
          else {
            // Only if collation doesn't support binary equality, collation key should be injected.
            if (!CollationFactory.fetchCollation(t.collation).supportsBinaryEquality) {
              assert(collectFirst(queryPlan) {
                case b: HashJoin => b.leftKeys.head
              }.head.isInstanceOf[CollationKey])
            } else {
              assert(!collectFirst(queryPlan) {
                case b: HashJoin => b.leftKeys.head
              }.head.isInstanceOf[CollationKey])
            }
          }
        }
      }
    }
  }

  test("hash join should be used for arrays of collated strings if sort merge join is not forced") {
    val t1 = "T_1"
    val t2 = "T_2"

    case class HashJoinTestCase[R](collation: String, data1: String, data2: String, result: R)
    val testCases = Seq(
      HashJoinTestCase("UTF8_BINARY", "aa", "AA",
        Seq(Row(Seq("aa"), 1, Seq("aa"), 2))),
      HashJoinTestCase("UTF8_LCASE", "aa", "AA",
        Seq(Row(Seq("aa"), 1, Seq("AA"), 2), Row(Seq("aa"), 1, Seq("aa"), 2))),
      HashJoinTestCase("UNICODE", "aa", "AA",
        Seq(Row(Seq("aa"), 1, Seq("aa"), 2))),
      HashJoinTestCase("UNICODE_CI", "aa", "AA",
        Seq(Row(Seq("aa"), 1, Seq("AA"), 2), Row(Seq("aa"), 1, Seq("aa"), 2))),
      HashJoinTestCase("UNICODE_CI_RTRIM", "aa", "AA ",
        Seq(Row(Seq("aa"), 1, Seq("AA "), 2), Row(Seq("aa"), 1, Seq("aa"), 2)))
    )

    for {
      t <- testCases
      broadcastJoinThreshold <- Seq(-1, SQLConf.get.getConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD))
    } {
      withTable(t1, t2) {
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> broadcastJoinThreshold.toString) {
          sql(s"CREATE TABLE $t1 (x ARRAY<STRING COLLATE ${t.collation}>, i int) USING PARQUET")
          sql(s"INSERT INTO $t1 VALUES (array('${t.data1}'), 1)")

          sql(s"CREATE TABLE $t2 (y ARRAY<STRING COLLATE ${t.collation}>, j int) USING PARQUET")
          sql(s"INSERT INTO $t2 VALUES (array('${t.data2}'), 2), (array('${t.data1}'), 2)")

          val df = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.x = $t2.y")
          checkAnswer(df, t.result)

          val queryPlan = df.queryExecution.executedPlan

          // confirm that right kind of join is used.
          checkRightTypeOfJoinUsed(queryPlan)

          if (isSortMergeForced) {
            // Confirm proper injection of collation key.
            checkCollationKeyInQueryPlan(queryPlan, t.collation)
          }
          else {
            // Only if collation doesn't support binary equality, collation key should be injected.
            if (!CollationFactory.fetchCollation(t.collation).supportsBinaryEquality) {
              assert(collectFirst(queryPlan) {
                case b: BroadcastHashJoinExec => b.leftKeys.head
              }.head.asInstanceOf[ArrayTransform].function.asInstanceOf[LambdaFunction].
                function.isInstanceOf[CollationKey])
            } else {
              assert(!collectFirst(queryPlan) {
                case b: BroadcastHashJoinExec => b.leftKeys.head
              }.head.isInstanceOf[ArrayTransform])
            }
          }
        }
      }
    }
  }

  test("hash join should be used for arrays of arrays of collated strings " +
    "if sort merge join is not forced") {
    val t1 = "T_1"
    val t2 = "T_2"

    case class HashJoinTestCase[R](collation: String, data1: String, data2: String, result: R)
    val testCases = Seq(
      HashJoinTestCase("UTF8_BINARY", "aa", "AA",
        Seq(Row(Seq(Seq("aa")), 1, Seq(Seq("aa")), 2))),
      HashJoinTestCase("UTF8_LCASE", "aa", "AA",
        Seq(Row(Seq(Seq("aa")), 1, Seq(Seq("AA")), 2), Row(Seq(Seq("aa")), 1, Seq(Seq("aa")), 2))),
      HashJoinTestCase("UNICODE", "aa", "AA",
        Seq(Row(Seq(Seq("aa")), 1, Seq(Seq("aa")), 2))),
      HashJoinTestCase("UNICODE_CI", "aa", "AA",
        Seq(Row(Seq(Seq("aa")), 1, Seq(Seq("AA")), 2), Row(Seq(Seq("aa")), 1, Seq(Seq("aa")), 2))),
      HashJoinTestCase("UNICODE_CI_RTRIM", "aa", "AA ",
        Seq(Row(Seq(Seq("aa")), 1, Seq(Seq("AA ")), 2), Row(Seq(Seq("aa")), 1, Seq(Seq("aa")), 2)))
    )

    for {
      t <- testCases
      broadcastJoinThreshold <- Seq(-1, SQLConf.get.getConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD))
    } {
      withTable(t1, t2) {
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> broadcastJoinThreshold.toString) {
          sql(s"CREATE TABLE $t1 (x ARRAY<ARRAY<STRING COLLATE ${t.collation}>>, i int) USING " +
            s"PARQUET")
          sql(s"INSERT INTO $t1 VALUES (array(array('${t.data1}')), 1)")

          sql(s"CREATE TABLE $t2 (y ARRAY<ARRAY<STRING COLLATE ${t.collation}>>, j int) USING " +
            s"PARQUET")
          sql(s"INSERT INTO $t2 VALUES (array(array('${t.data2}')), 2)," +
            s" (array(array('${t.data1}')), 2)")

          val df = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.x = $t2.y")
          checkAnswer(df, t.result)

          val queryPlan = df.queryExecution.executedPlan

          // confirm that right kind of join is used.
          checkRightTypeOfJoinUsed(queryPlan)

          if (isSortMergeForced) {
            // Confirm proper injection of collation key.
            checkCollationKeyInQueryPlan(queryPlan, t.collation)
          }
          else {
            // Only if collation doesn't support binary equality, collation key should be injected.
            if (!CollationFactory.fetchCollation(t.collation).supportsBinaryEquality) {
              assert(collectFirst(queryPlan) {
                case b: BroadcastHashJoinExec => b.leftKeys.head
              }.head.asInstanceOf[ArrayTransform].function.
                asInstanceOf[LambdaFunction].function.asInstanceOf[ArrayTransform].function.
                asInstanceOf[LambdaFunction].function.isInstanceOf[CollationKey])
            } else {
              assert(!collectFirst(queryPlan) {
                case b: BroadcastHashJoinExec => b.leftKeys.head
              }.head.isInstanceOf[ArrayTransform])
            }
          }
        }
      }
    }
  }

  test("hash and sort merge join should respect collation for struct of strings") {
    val t1 = "T_1"
    val t2 = "T_2"

    case class HashJoinTestCase[R](collation: String, data1 : String, data2: String, result: R)
    val testCases = Seq(
      HashJoinTestCase("UTF8_BINARY", "aa", "AA",
        Seq(Row(Row("aa"), 1, Row("aa"), 2))),
      HashJoinTestCase("UTF8_LCASE", "aa", "AA",
        Seq(Row(Row("aa"), 1, Row("AA"), 2), Row(Row("aa"), 1, Row("aa"), 2))),
      HashJoinTestCase("UNICODE", "aa", "AA",
        Seq(Row(Row("aa"), 1, Row("aa"), 2))),
      HashJoinTestCase("UNICODE_CI", "aa", "AA",
        Seq(Row(Row("aa"), 1, Row("AA"), 2), Row(Row("aa"), 1, Row("aa"), 2))),
      HashJoinTestCase("UNICODE_CI_RTRIM", "aa", "AA ",
        Seq(Row(Row("aa"), 1, Row("AA "), 2), Row(Row("aa"), 1, Row("aa"), 2)))
    )
    for {
      t <- testCases
      broadcastJoinThreshold <- Seq(-1, SQLConf.get.getConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD))
    } {
      withTable(t1, t2) {
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> broadcastJoinThreshold.toString) {
          sql(s"CREATE TABLE $t1 (x STRUCT<f:STRING COLLATE ${t.collation}>, i int) USING PARQUET")
          sql(s"INSERT INTO $t1 VALUES (named_struct('f', '${t.data1}'), 1)")

          sql(s"CREATE TABLE $t2 (y STRUCT<f:STRING COLLATE ${t.collation}>, j int) USING PARQUET")
          sql(s"INSERT INTO $t2 VALUES (named_struct('f', '${t.data2}'), 2)," +
            s" (named_struct('f', '${t.data1}'), 2)")

          val df = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.x = $t2.y")
          checkAnswer(df, t.result)

          val queryPlan = df.queryExecution.executedPlan

          // confirm that right kind of join is used.
          checkRightTypeOfJoinUsed(queryPlan)

          // Confirm proper injection of collation key.
          checkCollationKeyInQueryPlan(queryPlan, t.collation)
        }
      }
    }
  }

  test("hash and sort merge join should respect collation " +
    "for struct of array of struct of strings") {
    val t1 = "T_1"
    val t2 = "T_2"

    case class HashJoinTestCase[R](collation: String, data1: String, data2: String, result: R)
    val testCases = Seq(
      HashJoinTestCase("UTF8_BINARY", "aa", "AA",
        Seq(Row(Row(Seq(Row("aa"))), 1, Row(Seq(Row("aa"))), 2))),
      HashJoinTestCase("UTF8_LCASE", "aa", "AA",
        Seq(Row(Row(Seq(Row("aa"))), 1, Row(Seq(Row("AA"))), 2),
          Row(Row(Seq(Row("aa"))), 1, Row(Seq(Row("aa"))), 2))),
      HashJoinTestCase("UNICODE", "aa", "AA",
        Seq(Row(Row(Seq(Row("aa"))), 1, Row(Seq(Row("aa"))), 2))),
      HashJoinTestCase("UNICODE_CI", "aa", "AA",
        Seq(Row(Row(Seq(Row("aa"))), 1, Row(Seq(Row("AA"))), 2),
          Row(Row(Seq(Row("aa"))), 1, Row(Seq(Row("aa"))), 2))),
      HashJoinTestCase("UNICODE_CI_RTRIM", "aa", "AA ",
        Seq(Row(Row(Seq(Row("aa"))), 1, Row(Seq(Row("AA "))), 2),
          Row(Row(Seq(Row("aa"))), 1, Row(Seq(Row("aa"))), 2)))
    )

    for {
      t <- testCases
      broadcastJoinThreshold <- Seq(-1, SQLConf.get.getConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD))
    } {
      withTable(t1, t2) {
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> broadcastJoinThreshold.toString) {
          sql(s"CREATE TABLE $t1 (x STRUCT<f:ARRAY<STRUCT<f:STRING COLLATE ${t.collation}>>>, " +
            s"i int) USING PARQUET")
          sql(s"INSERT INTO $t1 VALUES (named_struct('f', array(named_struct('f', " +
            s"'${t.data1}'))), 1)")

          sql(s"CREATE TABLE $t2 (y STRUCT<f:ARRAY<STRUCT<f:STRING COLLATE ${t.collation}>>>, " +
            s"j int) USING PARQUET")
          sql(s"INSERT INTO $t2 VALUES (named_struct('f', array(named_struct('f', " +
            s"'${t.data2}'))), 2), (named_struct('f', array(named_struct('f', '${t.data1}'))), 2)")

          val df = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.x = $t2.y")
          checkAnswer(df, t.result)

          val queryPlan = df.queryExecution.executedPlan

          // confirm that right kind of join is used.
          checkRightTypeOfJoinUsed(queryPlan)

          // Confirm proper injection of collation key.
          checkCollationKeyInQueryPlan(queryPlan, t.collation)
        }
      }
    }
  }

  test("rewrite with collationkey should be a non-excludable rule") {
    val t1 = "T_1"
    val t2 = "T_2"
    val collation = "UTF8_LCASE"
    val collationRewriteJoinRule = "org.apache.spark.sql.catalyst.analysis.RewriteCollationJoin"
    withTable(t1, t2) {
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> collationRewriteJoinRule) {
        sql(s"CREATE TABLE $t1 (x STRING COLLATE $collation, i int) USING PARQUET")
        sql(s"INSERT INTO $t1 VALUES ('aa', 1)")

        sql(s"CREATE TABLE $t2 (y STRING COLLATE $collation, j int) USING PARQUET")
        sql(s"INSERT INTO $t2 VALUES ('AA', 2), ('aa', 2)")

        val df = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.x = $t2.y")
        checkAnswer(df, Seq(Row("aa", 1, "AA", 2), Row("aa", 1, "aa", 2)))

        val queryPlan = df.queryExecution.executedPlan

        // confirm that sort merge join is used instead of hash join
        assert(
          collectFirst(queryPlan) {
            case _: HashJoin => ()
          }.nonEmpty
        )
        assert(
          collectFirst(queryPlan) {
            case _: SortMergeJoinExec => ()
          }.isEmpty
        )
      }
    }
  }

  test("rewrite with collationkey shouldn't disrupt multiple join conditions") {
    val t1 = "T_1"
    val t2 = "T_2"

    case class HashMultiJoinTestCase[R](
      type1: String,
      type2: String,
      data1: String,
      data2: String,
      result: R
    )
    val testCases = Seq(
      HashMultiJoinTestCase("STRING COLLATE UTF8_BINARY", "INT",
        "'a', 0, 1", "'a', 0, 1", Row("a", 0, 1, "a", 0, 1)),
      HashMultiJoinTestCase("STRING COLLATE UTF8_BINARY", "STRING COLLATE UTF8_BINARY",
        "'a', 'a', 1", "'a', 'a', 1", Row("a", "a", 1, "a", "a", 1)),
      HashMultiJoinTestCase("STRING COLLATE UTF8_BINARY", "STRING COLLATE UTF8_LCASE",
        "'a', 'a', 1", "'a', 'A', 1", Row("a", "a", 1, "a", "A", 1)),
      HashMultiJoinTestCase("STRING COLLATE UTF8_LCASE", "STRING COLLATE UNICODE_CI",
        "'a', 'a', 1", "'A', 'A', 1", Row("a", "a", 1, "A", "A", 1)),
      HashMultiJoinTestCase("STRING COLLATE UTF8_LCASE", "STRING COLLATE UNICODE_CI_RTRIM",
        "'a', 'a', 1", "'A', 'A ', 1", Row("a", "a", 1, "A", "A ", 1))
    )

    for {
      t <- testCases
      broadcastJoinThreshold <- Seq(-1, SQLConf.get.getConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD))
    } {
      withTable(t1, t2) {
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> broadcastJoinThreshold.toString) {
          sql(s"CREATE TABLE $t1 (x ${t.type1}, y ${t.type2}, i int) USING PARQUET")
          sql(s"INSERT INTO $t1 VALUES (${t.data1})")
          sql(s"CREATE TABLE $t2 (x ${t.type1}, y ${t.type2}, i int) USING PARQUET")
          sql(s"INSERT INTO $t2 VALUES (${t.data2})")

          val df = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.x = $t2.x AND $t1.y = $t2.y")
          checkAnswer(df, t.result)

          val queryPlan = df.queryExecution.executedPlan

          // confirm that right kind of join is used.
          checkRightTypeOfJoinUsed(queryPlan)
        }
      }
    }
  }

  test("inline COLLATE expressions in join conditions should not use nested loop join") {
    withTable("table1", "table2", "table3") {
      sql("CREATE TABLE table1 (id STRING, col1 STRING) USING PARQUET")
      sql("INSERT INTO table1 VALUES ('1', 'a'), ('2', 'b')")

      sql("CREATE TABLE table2 (id STRING, col1 STRING) USING PARQUET")
      sql("INSERT INTO table2 VALUES ('1', 'a'), ('2', 'b')")

      sql("CREATE TABLE table3 (col1 STRING COLLATE UTF8_LCASE_RTRIM) USING PARQUET")
      sql("INSERT INTO table3 VALUES ('a'), ('b')")

      val df = sql(
        """SELECT t1.col1 COLLATE UTF8_LCASE_RTRIM AS result
          |FROM table1 t1
          |INNER JOIN table2 t2 ON t2.id = t1.id
          |INNER JOIN table3 t3 ON t3.col1 = t1.col1 COLLATE UTF8_LCASE_RTRIM
          |""".stripMargin
      )

      checkAnswer(df, Seq(Row("a"), Row("b")))

      val queryPlan = df.queryExecution.executedPlan
      assert(collectFirst(queryPlan) {
        case _: BroadcastNestedLoopJoinExec => ()
      }.isEmpty)
    }
  }

  test("hll sketch aggregate should respect collation") {
    case class HllSketchAggTestCase[R](c: String, result: R)
    val testCases = Seq(
      HllSketchAggTestCase("UTF8_BINARY", 5),
      HllSketchAggTestCase("UTF8_BINARY_RTRIM", 4),
      HllSketchAggTestCase("UTF8_LCASE", 4),
      HllSketchAggTestCase("UTF8_LCASE_RTRIM", 3),
      HllSketchAggTestCase("UNICODE", 5),
      HllSketchAggTestCase("UNICODE_RTRIM", 4),
      HllSketchAggTestCase("UNICODE_CI", 4),
      HllSketchAggTestCase("UNICODE_CI_RTRIM", 3)
    )
    testCases.foreach(t => {
      val q = s"SELECT hll_sketch_estimate(hll_sketch_agg(col collate ${t.c})) FROM " +
        "VALUES ('a'), ('A'), ('b'), ('b'), ('c'), ('c ') tab(col)"
      val df = sql(q)
      checkAnswer(df, Seq(Row(t.result)))
    })
  }

  test("theta sketch aggregate should respect collation") {
    case class ThetaSketchAggTestCase[R](c: String, result: R)
    val testCases = Seq(
      ThetaSketchAggTestCase("UTF8_BINARY", 5),
      ThetaSketchAggTestCase("UTF8_BINARY_RTRIM", 4),
      ThetaSketchAggTestCase("UTF8_LCASE", 4),
      ThetaSketchAggTestCase("UTF8_LCASE_RTRIM", 3),
      ThetaSketchAggTestCase("UNICODE", 5),
      ThetaSketchAggTestCase("UNICODE_RTRIM", 4),
      ThetaSketchAggTestCase("UNICODE_CI", 4),
      ThetaSketchAggTestCase("UNICODE_CI_RTRIM", 3)
    )
    testCases.foreach(t => {
      val q = s"SELECT theta_sketch_estimate(theta_sketch_agg(col collate ${t.c})) FROM " +
        "VALUES ('a'), ('A'), ('b'), ('b'), ('c'), ('c ') tab(col)"
      val df = sql(q)
      checkAnswer(df, Seq(Row(t.result)))
    })
  }

  test("cache table with collated columns") {
    val collations = Seq("UTF8_BINARY", "UTF8_LCASE", "UNICODE", "UNICODE_CI", "SR_CI_AI")
    val lazyOptions = Seq(false, true)

    for (
      collation <- collations;
      lazyTable <- lazyOptions
    ) {
      val lazyStr = if (lazyTable) "LAZY" else ""

      def checkCacheTable(values: String): Unit = {
        sql(s"CACHE $lazyStr TABLE tbl AS SELECT col FROM VALUES ($values) AS (col)")
        // Checks in-memory fetching code path.
        val all = sql("SELECT col FROM tbl")
        assert(all.queryExecution.executedPlan.collectFirst {
          case _: InMemoryTableScanExec => true
        }.nonEmpty)
        checkAnswer(all, Row("a"))
        // Checks column stats code path.
        checkAnswer(sql("SELECT col FROM tbl WHERE col = 'a'"), Row("a"))
        checkAnswer(sql("SELECT col FROM tbl WHERE col = 'b'"), Seq.empty)
      }

      withTable("tbl") {
        checkCacheTable(s"'a' COLLATE $collation")
      }
      withTable("tbl") {
        checkCacheTable("'a'")
      }
    }
  }

  test("TVF collations()") {
    assert(sql("SELECT * FROM collations()").collect().length >= 562)

    // verify that the output ordering is as expected (UTF8_BINARY, UTF8_LCASE, etc.)
    val df = sql("SELECT * FROM collations() limit 10")
    val icvVersion = ICU_VERSION.toString
    checkAnswer(df,
      Seq(Row("SYSTEM", "BUILTIN", "UTF8_BINARY", null, null,
        "ACCENT_SENSITIVE", "CASE_SENSITIVE", "NO_PAD", null),
        Row("SYSTEM", "BUILTIN", "UTF8_BINARY_RTRIM", null, null,
          "ACCENT_SENSITIVE", "CASE_SENSITIVE", "RTRIM", null),
        Row("SYSTEM", "BUILTIN", "UTF8_LCASE", null, null,
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "NO_PAD", null),
        Row("SYSTEM", "BUILTIN", "UTF8_LCASE_RTRIM", null, null,
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "RTRIM", null),
        Row("SYSTEM", "BUILTIN", "UNICODE", null, null,
          "ACCENT_SENSITIVE", "CASE_SENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "UNICODE_AI", null, null,
          "ACCENT_INSENSITIVE", "CASE_SENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "UNICODE_AI_RTRIM", null, null,
          "ACCENT_INSENSITIVE", "CASE_SENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "UNICODE_CI", null, null,
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "UNICODE_CI_AI", null, null,
          "ACCENT_INSENSITIVE", "CASE_INSENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "UNICODE_CI_AI_RTRIM", null, null,
          "ACCENT_INSENSITIVE", "CASE_INSENSITIVE", "RTRIM", icvVersion)))

    checkAnswer(sql("SELECT * FROM collations() WHERE NAME LIKE '%UTF8_BINARY%'"),
      Seq(Row("SYSTEM", "BUILTIN", "UTF8_BINARY", null, null,
        "ACCENT_SENSITIVE", "CASE_SENSITIVE", "NO_PAD", null),
      Row("SYSTEM", "BUILTIN", "UTF8_BINARY_RTRIM", null, null,
        "ACCENT_SENSITIVE", "CASE_SENSITIVE", "RTRIM", null)))

    checkAnswer(sql("SELECT * FROM collations() WHERE NAME LIKE '%zh_Hant_HKG%'"),
      Seq(Row("SYSTEM", "BUILTIN", "zh_Hant_HKG", "Chinese", "Hong Kong SAR China",
        "ACCENT_SENSITIVE", "CASE_SENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hant_HKG_AI", "Chinese", "Hong Kong SAR China",
          "ACCENT_INSENSITIVE", "CASE_SENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hant_HKG_AI_RTRIM", "Chinese", "Hong Kong SAR China",
          "ACCENT_INSENSITIVE", "CASE_SENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hant_HKG_CI", "Chinese", "Hong Kong SAR China",
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hant_HKG_CI_AI", "Chinese", "Hong Kong SAR China",
          "ACCENT_INSENSITIVE", "CASE_INSENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hant_HKG_CI_AI_RTRIM", "Chinese", "Hong Kong SAR China",
          "ACCENT_INSENSITIVE", "CASE_INSENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hant_HKG_CI_RTRIM", "Chinese", "Hong Kong SAR China",
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hant_HKG_RTRIM", "Chinese", "Hong Kong SAR China",
          "ACCENT_SENSITIVE", "CASE_SENSITIVE", "RTRIM", icvVersion)))

    checkAnswer(sql("SELECT * FROM collations() WHERE COUNTRY = 'Singapore'"),
      Seq(Row("SYSTEM", "BUILTIN", "zh_Hans_SGP", "Chinese", "Singapore",
        "ACCENT_SENSITIVE", "CASE_SENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hans_SGP_AI", "Chinese", "Singapore",
          "ACCENT_INSENSITIVE", "CASE_SENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hans_SGP_AI_RTRIM", "Chinese", "Singapore",
          "ACCENT_INSENSITIVE", "CASE_SENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hans_SGP_CI", "Chinese", "Singapore",
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hans_SGP_CI_AI", "Chinese", "Singapore",
          "ACCENT_INSENSITIVE", "CASE_INSENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hans_SGP_CI_AI_RTRIM", "Chinese", "Singapore",
          "ACCENT_INSENSITIVE", "CASE_INSENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hans_SGP_CI_RTRIM", "Chinese", "Singapore",
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "zh_Hans_SGP_RTRIM", "Chinese", "Singapore",
          "ACCENT_SENSITIVE", "CASE_SENSITIVE", "RTRIM", icvVersion)))

    checkAnswer(sql("SELECT * FROM collations() WHERE LANGUAGE = 'English' " +
      "and COUNTRY = 'United States'"),
      Seq(Row("SYSTEM", "BUILTIN", "en_USA", "English", "United States",
        "ACCENT_SENSITIVE", "CASE_SENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "en_USA_AI", "English", "United States",
          "ACCENT_INSENSITIVE", "CASE_SENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "en_USA_AI_RTRIM", "English", "United States",
          "ACCENT_INSENSITIVE", "CASE_SENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "en_USA_CI", "English", "United States",
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "en_USA_CI_AI", "English", "United States",
          "ACCENT_INSENSITIVE", "CASE_INSENSITIVE", "NO_PAD", icvVersion),
        Row("SYSTEM", "BUILTIN", "en_USA_CI_AI_RTRIM", "English", "United States",
          "ACCENT_INSENSITIVE", "CASE_INSENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "en_USA_CI_RTRIM", "English", "United States",
          "ACCENT_SENSITIVE", "CASE_INSENSITIVE", "RTRIM", icvVersion),
        Row("SYSTEM", "BUILTIN", "en_USA_RTRIM", "English", "United States",
          "ACCENT_SENSITIVE", "CASE_SENSITIVE", "RTRIM", icvVersion)))

    checkAnswer(sql("SELECT NAME, LANGUAGE, ACCENT_SENSITIVITY, CASE_SENSITIVITY " +
      "FROM collations() WHERE COUNTRY = 'United States'"),
      Seq(Row("en_USA", "English", "ACCENT_SENSITIVE", "CASE_SENSITIVE"),
        Row("en_USA_AI", "English", "ACCENT_INSENSITIVE", "CASE_SENSITIVE"),
        Row("en_USA_AI_RTRIM", "English", "ACCENT_INSENSITIVE", "CASE_SENSITIVE"),
        Row("en_USA_CI", "English", "ACCENT_SENSITIVE", "CASE_INSENSITIVE"),
        Row("en_USA_CI_AI", "English", "ACCENT_INSENSITIVE", "CASE_INSENSITIVE"),
        Row("en_USA_CI_AI_RTRIM", "English", "ACCENT_INSENSITIVE", "CASE_INSENSITIVE"),
        Row("en_USA_CI_RTRIM", "English", "ACCENT_SENSITIVE", "CASE_INSENSITIVE"),
        Row("en_USA_RTRIM", "English", "ACCENT_SENSITIVE", "CASE_SENSITIVE")))

    checkAnswer(sql("SELECT NAME FROM collations() WHERE ICU_VERSION is null"),
      Seq(Row("UTF8_BINARY"), Row("UTF8_LCASE"), Row("UTF8_BINARY_RTRIM"),
        Row("UTF8_LCASE_RTRIM")))
  }

  test("fully qualified name") {
    Seq("UTF8_BINARY", "UTF8_LCASE", "UNICODE", "UNICODE_CI_AI").foreach { collation =>
      // Make sure that the collation expression returns the correct fully qualified name.
      val df = sql(s"SELECT collation('a' collate $collation)")
      checkAnswer(df,
        Seq(Row(s"${CollationFactory.CATALOG}.${CollationFactory.SCHEMA}.$collation")))

      // Make sure the user can specify the fully qualified name as a collation name.
      Seq("contains", "startswith", "endswith").foreach{ binaryFunction =>
        val dfRegularName = sql(
          s"SELECT $binaryFunction('a' collate $collation, 'A' collate $collation)")
        val dfFullyQualifiedName = sql(
          s"SELECT $binaryFunction('a' collate system.builtin.$collation, 'A' collate $collation)")
        checkAnswer(dfRegularName, dfFullyQualifiedName)
      }
    }

    // Wrong collation names raise a Spark exception.
    Seq(
      ("system.builtin2.UTF8_BINARY", "UTF8_BINARY"),
      ("system.UTF8_BINARY", "UTF8_BINARY"),
      ("builtin.UTF8_LCASE", "UTF8_LCASE")
    ).foreach { case(collationName, proposal) =>
      checkError(
        exception = intercept[SparkException] {
          sql(s"SELECT 'a' COLLATE ${collationName}")
        },
        condition = "COLLATION_INVALID_NAME",
        sqlState = "42704",
        parameters = Map("collationName" -> collationName.split("\\.").last,
          "proposals" -> proposal))
    }

    // Case insensitive fully qualified names are supported.
    checkAnswer(
      sql("SELECT 'a' collate sYstEm.bUiltIn.utf8_lCAse = 'A'"),
      Seq(Row(true))
    )

    // Make sure DDLs can use fully qualified names.
    withTable("t") {
      sql(s"CREATE TABLE t (c STRING COLLATE system.builtin.UTF8_LCASE)")
    }
  }

  test("null aware anti join from NOT IN with collated columns") {
    val expectedAnswer = Seq()
    val (tableName1, tableName2) = ("t1", "t2")
    withTable(tableName1, tableName2) {
      sql(s"CREATE TABLE $tableName1 (C1 STRING COLLATE UTF8_LCASE_RTRIM)")
      sql(s"CREATE TABLE $tableName2 (C1 STRING COLLATE UTF8_LCASE_RTRIM)")
      sql(s"INSERT INTO $tableName1 VALUES ('a')")
      sql(s"INSERT INTO $tableName2 VALUES ('A   ')")

      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        expectedAnswer)

      sql(s"INSERT INTO $tableName1 VALUES (NULL)")
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        expectedAnswer)

      sql(s"INSERT INTO $tableName1 VALUES ('b')")
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        expectedAnswer ++ Seq(Row("b")))
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)" +
        s" AND C1 = 'B  '"), Row("b"))
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)" +
        s" AND C1 > 'b'"), Seq())
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)" +
        s" AND C1 = 'c'"), Seq())

      // This case results in empty output due to NULL in the t2.
      sql(s"INSERT INTO $tableName2 VALUES (NULL)")
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        Seq())
    }
  }

  test("null aware anti join from NOT IN with collated columns in array type") {
    val expectedAnswer = Seq()
    val (tableName1, tableName2) = ("t1", "t2")
    withTable(tableName1, tableName2) {
      sql(s"CREATE TABLE $tableName1 (C1 ARRAY<STRING COLLATE UTF8_LCASE_RTRIM>)")
      sql(s"CREATE TABLE $tableName2 (C1 ARRAY<STRING COLLATE UTF8_LCASE_RTRIM>)")
      sql(s"INSERT INTO $tableName1 VALUES (ARRAY('a  ', 'Aa '))")
      sql(s"INSERT INTO $tableName2 VALUES (ARRAY('A', 'aa'))")

      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        expectedAnswer)

      sql(s"INSERT INTO $tableName1 VALUES (NULL)")
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        expectedAnswer)

      // This case results in empty output due to NULL in the t2.
      sql(s"INSERT INTO $tableName2 VALUES (NULL)")
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        Seq())
    }
  }

  test("null aware anti join from NOT IN with collated columns in struct type") {
    val expectedAnswer = Seq()
    val (tableName1, tableName2) = ("t1", "t2")
    withTable(tableName1, tableName2) {
      sql(s"CREATE TABLE $tableName1 (C1 STRUCT<x: STRING COLLATE UTF8_LCASE_RTRIM," +
        s" y: STRING COLLATE UTF8_LCASE_RTRIM>)")
      sql(s"CREATE TABLE $tableName2 (C1 STRUCT<x: STRING COLLATE UTF8_LCASE_RTRIM," +
        s" y: STRING COLLATE UTF8_LCASE_RTRIM>)")
      sql(s"INSERT INTO $tableName1 VALUES (named_struct('x', 'a  ', 'y', 'Aa '))")
      sql(s"INSERT INTO $tableName2 VALUES (named_struct('x', 'A', 'y', 'aa'))")

      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        expectedAnswer)

      sql(s"INSERT INTO $tableName1 VALUES (NULL)")
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        expectedAnswer)

      // This case results in empty output due to NULL in the t2.
      sql(s"INSERT INTO $tableName2 VALUES (NULL)")
      checkAnswer(sql(s"SELECT * FROM $tableName1 WHERE C1 NOT IN (SELECT * FROM $tableName2)"),
        Seq())
    }
  }

  test("ConstantPropagation: does not replace attributes with non-binary-stable collation") {
    withTable("t1") {
      sql("CREATE TABLE t1 (c STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO')")

      checkAnswer(
        sql("SELECT * FROM t1 WHERE 'hello' = c AND c = 'HELLO' COLLATE UNICODE"),
        Row("HELLO")
      )
    }
  }

  test("ConstantPropagation: does not replace non-binary-stable attributes with EqualNullSafe") {
    withTable("t1") {
      sql("CREATE TABLE t1 (c STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO'), (NULL)")

      checkAnswer(
        sql("SELECT * FROM t1 WHERE 'hello' <=> c AND c <=> 'HELLO' COLLATE UNICODE"),
        Row("HELLO")
      )
    }
  }

  test("SPARK-57727: constraint inference does not substitute non-binary-stable attributes") {
    withTable("t1") {
      sql("CREATE TABLE t1 (a STRING COLLATE UTF8_LCASE, b STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello', 'HELLO')")

      checkAnswer(
        sql("SELECT a, b FROM t1 WHERE a = b AND a = 'hello' COLLATE UTF8_BINARY"),
        Row("hello", "HELLO")
      )
    }
  }

  test("SPARK-57727: same-collation constraint inference is preserved") {
    withTable("t1") {
      sql("CREATE TABLE t1 (a STRING COLLATE UTF8_LCASE, b STRING COLLATE UTF8_LCASE)")

      val optimized =
        sql("SELECT a, b FROM t1 WHERE a = b AND a = 'hello'").queryExecution.optimizedPlan
      val inferredOnB = optimized.exists {
        case Filter(cond, _) => cond.exists {
          case e: EqualTo => e.references.exists(_.name == "b") && e.toString.contains("hello")
          case _ => false
        }
        case _ => false
      }
      assert(inferredOnB, s"expected inferred 'b = hello' filter to be preserved:\n$optimized")
    }
  }

  test("ConstantPropagation: replaces binary-stable attributes with contradicting predicates") {
    withTable("t1") {
      sql("CREATE TABLE t1 (c STRING)")
      sql("INSERT INTO t1 VALUES ('hello'), ('world')")

      checkAnswer(
        sql("SELECT * FROM t1 WHERE c = 'hello' AND c = 'world'"),
        Seq.empty
      )
    }
  }

  test("ConstantPropagation: replaces binary-stable attributes across collation cast") {
    withTable("t1") {
      sql("CREATE TABLE t1 (c STRING)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO')")

      checkAnswer(
        sql("SELECT * FROM t1 WHERE c = 'hello' AND c COLLATE UTF8_LCASE = 'HELLO'"),
        Row("hello")
      )
    }
  }

  test("ConstantPropagation: does not replace non-binary-stable " +
    "attributes with explicit CAST collation") {
    withTable("t1") {
      sql("CREATE TABLE t1 (c STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO')")

      checkAnswer(
        sql("""SELECT * FROM t1 WHERE c = 'hello'
              |AND CAST(c AS STRING COLLATE UNICODE) = 'HELLO'""".stripMargin),
        Row("HELLO")
      )
    }
  }

  test("ConstantPropagation: replaces non-binary-stable attributes in same-collation comparison") {
    withTable("t1") {
      sql("CREATE TABLE t1 (col1 STRING COLLATE UTF8_LCASE, col2 STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello', 'hello'), ('HELLO', 'hello'), ('hello', 'world')")

      checkAnswer(
        sql("SELECT * FROM t1 WHERE col1 = 'hello' AND col1 = col2"),
        Seq(Row("hello", "hello"), Row("HELLO", "hello"))
      )
    }
  }

  test("ConstantPropagation: does not replace non-binary-stable attribute " +
    "in different-collation column comparison") {
    withTable("t1") {
      sql("CREATE TABLE t1 (col1 STRING COLLATE UTF8_LCASE, col2 STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello', 'hello'), ('HELLO', 'HELLO')")

      checkAnswer(
        sql("SELECT * FROM t1 WHERE col1 = 'hello' AND col1 COLLATE UNICODE = col2"),
        Seq(Row("HELLO", "HELLO"), Row("hello", "hello"))
      )
    }
  }

  test("ConstantPropagation: attribute is not propagated from inside NOT") {
    withTable("t1") {
      sql("CREATE TABLE t1 (c STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO'), ('world')")

      checkAnswer(
        sql("SELECT * FROM t1 WHERE NOT(c = 'world') AND c = 'HELLO' COLLATE UNICODE"),
        Row("HELLO")
      )
    }
  }

  test("ConstantPropagation: non-binary-stable attribute is not replaced inside NOT") {
    withTable("t1") {
      sql("CREATE TABLE t1 (c STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO')")

      checkAnswer(
        sql("SELECT * FROM t1 WHERE 'HELLO' = c AND NOT(c = 'HELLO' COLLATE UNICODE)"),
        Row("hello")
      )
    }
  }

  test("ConstantPropagation: predicates do not propagate across OR branches") {
    withTable("t1") {
      sql("CREATE TABLE t1 (c STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO'), ('world')")

      checkAnswer(
        sql("""SELECT * FROM t1 WHERE (c = 'hello' AND c = 'HELLO' COLLATE UNICODE)
              |OR c = 'world'""".stripMargin),
        Seq(Row("HELLO"), Row("world"))
      )
    }
  }

  test("ConstantPropagation: non-binary-stable join matches case-insensitively") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (a STRING COLLATE UTF8_LCASE)")
      sql("CREATE TABLE t2 (b STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO'), ('world')")
      sql("INSERT INTO t2 VALUES ('hello')")

      checkAnswer(
        sql("SELECT t1.a FROM t1 JOIN t2 ON t1.a = t2.b WHERE t1.a = 'hello'"),
        Seq(Row("hello"), Row("HELLO"))
      )
    }
  }

  test("ConstantPropagation: does not replace non-binary-stable attribute " +
    "in cross-collation join condition") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (a STRING COLLATE UTF8_LCASE)")
      sql("CREATE TABLE t2 (b STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO'), ('world')")
      sql("INSERT INTO t2 VALUES ('hello')")

      checkAnswer(
        sql("""SELECT t1.a FROM t1 JOIN t2 ON t1.a = t2.b COLLATE UNICODE
              |WHERE t1.a = 'hello'""".stripMargin),
        Row("hello")
      )
    }
  }

  test("ConstantPropagation: does not replace non-binary-stable attribute " +
    "in cross-collation join filter") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (a STRING COLLATE UTF8_LCASE)")
      sql("CREATE TABLE t2 (b STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO'), ('world')")
      sql("INSERT INTO t2 VALUES ('hello')")

      checkAnswer(
        sql("""SELECT t1.a FROM t1 JOIN t2 ON t1.a = t2.b
              |WHERE t1.a = 'hello' AND t1.a = 'HELLO' COLLATE UNICODE""".stripMargin),
        Row("HELLO")
      )
    }
  }

  test("ConstantPropagation: binary-stable join correctly replaces attributes") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (a STRING)")
      sql("CREATE TABLE t2 (b STRING)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO')")
      sql("INSERT INTO t2 VALUES ('hello')")

      checkAnswer(
        sql("SELECT t1.a FROM t1 JOIN t2 ON t1.a = t2.b WHERE t1.a = 'hello'"),
        Row("hello")
      )
    }
  }

  test("ConstantPropagation: binary-stable join replaces attributes " +
    "across collation cast in join condition") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (a STRING)")
      sql("CREATE TABLE t2 (b STRING)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO')")
      sql("INSERT INTO t2 VALUES ('hello')")

      checkAnswer(
        sql("""SELECT t1.a FROM t1 JOIN t2 ON t1.a = t2.b COLLATE UTF8_LCASE
              |WHERE t1.a = 'hello'""".stripMargin),
        Row("hello")
      )
    }
  }

  test("ConstantPropagation: does not replace non-binary-stable attribute " +
    "in null-safe join filter") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (a STRING COLLATE UTF8_LCASE)")
      sql("CREATE TABLE t2 (b STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO'), (NULL)")
      sql("INSERT INTO t2 VALUES ('hello'), (NULL)")

      checkAnswer(
        sql("""SELECT t1.a FROM t1 JOIN t2 ON t1.a <=> t2.b
              |WHERE t1.a = 'hello' AND t1.a = 'HELLO' COLLATE UNICODE""".stripMargin),
        Row("HELLO")
      )
    }
  }

  test("ConstantPropagation: non-binary-stable null-safe join condition " +
    "matches case-insensitively") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (a STRING COLLATE UTF8_LCASE)")
      sql("CREATE TABLE t2 (b STRING COLLATE UTF8_LCASE)")
      sql("INSERT INTO t1 VALUES ('hello'), ('HELLO'), ('world')")
      sql("INSERT INTO t2 VALUES ('hello')")

      checkAnswer(
        sql("SELECT t1.a FROM t1 JOIN t2 ON t1.a <=> t2.b WHERE t1.a = 'hello'"),
        Seq(Row("hello"), Row("HELLO"))
      )
    }
  }

  test("INSERT VALUES with NULLs into collated columns") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql("CREATE TABLE t (c1 STRING COLLATE UTF8_LCASE, c2 STRING COLLATE UTF8_LCASE)")
          sql("INSERT INTO t VALUES ('a', NULL), (NULL, NULL)")
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(Row("a", null), Row(null, null))
          )
        }
      }
    }
  }

  test("INSERT VALUES with DEFAULT into collated columns") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql("CREATE TABLE t (c1 STRING COLLATE UTF8_LCASE, c2 STRING COLLATE UTF8_LCASE)")
          sql("INSERT INTO t VALUES ('a', DEFAULT), (DEFAULT, DEFAULT)")
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(Row("a", null), Row(null, null))
          )
        }
      }
    }
  }

  test("INSERT VALUES with explicit conflicting collations") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql("CREATE TABLE t (c1 STRING COLLATE UTF8_LCASE)")
          sql("INSERT INTO t VALUES ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE)")
          sql(
            """INSERT INTO t
              |VALUES ('c' COLLATE UTF8_LCASE), ('d' COLLATE UNICODE)
              |AS vals(c1)""".stripMargin)
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(Row("a"), Row("b"), Row("c"), Row("d"))
          )
        }
      }
    }
  }

  test("INSERT VALUES with CAST to conflicting collated string types") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql("CREATE TABLE t (c1 STRING COLLATE UTF8_LCASE)")
          sql(
            """INSERT INTO t VALUES
              |  (CAST('a' AS STRING COLLATE UTF8_LCASE)),
              |  (CAST('b' AS STRING COLLATE UNICODE))""".stripMargin)
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(Row("a"), Row("b"))
          )
        }
      }
    }
  }

  test("INSERT VALUES with mixed collations and NULLs") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql(
            """CREATE TABLE t (
              |  c1 STRING COLLATE UTF8_LCASE,
              |  c2 STRING COLLATE UNICODE
              |)""".stripMargin)
          sql("INSERT INTO t VALUES ('hello', 'world'), (NULL, NULL)")
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(Row("hello", "world"), Row(null, null))
          )
        }
      }
    }
  }

  test("INSERT OVERWRITE VALUES with collated columns") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql("CREATE TABLE t (c1 STRING COLLATE UTF8_LCASE)")
          sql("INSERT INTO t VALUES ('x')")
          sql("INSERT OVERWRITE t VALUES ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE)")
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(Row("a"), Row("b"))
          )
        }
      }
    }
  }

  test("INSERT REPLACE WHERE VALUES with collated columns") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("testcat.t") {
          sql("CREATE TABLE testcat.t (c1 STRING COLLATE UTF8_LCASE)")
          sql("INSERT INTO testcat.t VALUES ('x')")
          sql(
            """INSERT INTO testcat.t REPLACE WHERE TRUE
              |  VALUES ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE)""".stripMargin)
          checkAnswer(
            sql("SELECT * FROM testcat.t"),
            Seq(Row("a"), Row("b"))
          )
          sql(
            """INSERT INTO testcat.t REPLACE WHERE TRUE
              |  VALUES ('c' COLLATE UTF8_LCASE), ('d' COLLATE UNICODE)
              |  AS vals(c1)""".stripMargin)
          checkAnswer(
            sql("SELECT * FROM testcat.t"),
            Seq(Row("c"), Row("d"))
          )
        }
      }
    }
  }

  test("INSERT VALUES with nested collated types") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql("CREATE TABLE t (c1 ARRAY<STRING COLLATE UTF8_LCASE>)")
          sql("INSERT INTO t VALUES (array('a', 'b')), (array('c'))")
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(Row(Seq("a", "b")), Row(Seq("c")))
          )
        }
      }
    }
  }

  test("collation stripping for type resolution must not affect expression evaluation") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql("CREATE TABLE t (c1 BOOLEAN)")
          sql("INSERT INTO t VALUES ('a' COLLATE UTF8_LCASE = 'A')")
          checkAnswer(sql("SELECT * FROM t"), Row(true))
        }
      }
    }
  }

  test("INSERT SELECT FROM VALUES with conflicting collations should fail") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql("CREATE TABLE t (c1 STRING COLLATE UTF8_LCASE)")
          checkError(
            exception = intercept[AnalysisException] {
              sql(
                """INSERT INTO t
                  |SELECT * FROM VALUES
                  |  ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE) AS T(c1)""".stripMargin)
            },
            condition = "INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE",
            parameters = Map("colName" -> "`c1`"),
            queryContext = Array(ExpectedContext(
              "VALUES\n  ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE) AS T(c1)"))
          )
        }
      }
    }
  }

  test("standalone SELECT VALUES with conflicting collations should fail") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        checkError(
          exception = intercept[AnalysisException] {
            sql(
              "SELECT * FROM VALUES ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE) AS T(c1)")
          },
          condition = "INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE",
          parameters = Map("colName" -> "`c1`"),
          queryContext = Array(ExpectedContext(
            "VALUES ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE) AS T(c1)"))
        )
      }
    }
  }

  test("CTAS with conflicting collations in VALUES should fail") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          checkError(
            exception = intercept[AnalysisException] {
              sql(
                """CREATE TABLE t AS
                  |SELECT * FROM VALUES
                  |  ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE) AS T(c1)""".stripMargin)
            },
            condition = "INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE",
            parameters = Map("colName" -> "`c1`"),
            queryContext = Array(ExpectedContext(
              "VALUES\n  ('a' COLLATE UTF8_LCASE), ('b' COLLATE UNICODE) AS T(c1)"))
          )
        }
      }
    }
  }

  test("CTAS with DEFAULT COLLATION and plain string literals in inline table") {
    Seq(true, false).foreach { eagerEval =>
      withSQLConf(
        SQLConf.EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED.key -> eagerEval.toString) {
        withTable("t") {
          sql(
            """CREATE TABLE t DEFAULT COLLATION UTF8_LCASE AS
              |SELECT * FROM VALUES ('a'), ('b') AS T(c1) WHERE c1 = 'A'
              |""".stripMargin)
          checkAnswer(sql("SELECT COUNT(*) FROM t"), Seq(Row(1)))
          checkAnswer(sql("SELECT DISTINCT COLLATION(c1) FROM t"),
            Row(s"${fullyQualifiedPrefix}UTF8_LCASE"))
        }
      }
    }
  }

  test("array_position respects schema-level non-binary collation") {
    val q =
      """SELECT array_position(a, 'HELLO') AS pos
        |FROM (
        |  SELECT CAST(array(
        |           CASE id WHEN 0 THEN 'hello'
        |                   WHEN 1 THEN 'HELLO'
        |                   ELSE 'world'
        |           END
        |         ) AS ARRAY<STRING COLLATE UTF8_LCASE>) AS a
        |  FROM range(3)
        |)""".stripMargin
    checkAnswer(sql(q), Seq(Row(1L), Row(1L), Row(0L)))
  }

  test("execute immediate parameter with explicit COLLATE has implicit strength") {
    collations.foreach { collation =>
      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE
             | 'SELECT COLLATION(? || "world" COLLATE $collation)'
             | USING 'hello' COLLATE UNICODE""".stripMargin),
        Row(s"$fullyQualifiedPrefix$collation"))

      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE
             | 'SELECT COLLATION(? || "world" COLLATE $collation)'
             | USING 'hello' COLLATE UTF8_LCASE""".stripMargin),
        Row(s"$fullyQualifiedPrefix$collation"))

      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE 'SELECT ? = "HELLO" COLLATE $collation'
             | USING 'hello' COLLATE UTF8_LCASE""".stripMargin),
        Row(collation == "UTF8_LCASE" || collation == "UNICODE_CI"))
    }
  }

  test("execute immediate parameter without explicit COLLATE") {
    checkAnswer(
      sql(
        """EXECUTE IMMEDIATE 'SELECT COLLATION(? || "world")'
          | USING 'hello'""".stripMargin),
      Row(s"${fullyQualifiedPrefix}UTF8_BINARY"))

    collations.foreach { collation =>
      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE
             | 'SELECT COLLATION(? || "world" COLLATE $collation)'
             | USING 'hello'""".stripMargin),
        Row(s"$fullyQualifiedPrefix$collation"))
    }
  }

  test("execute immediate parameter implicit vs column collation") {
    withTable("t") {
      sql(
        """CREATE TABLE t (
          |  lcase_col STRING COLLATE UTF8_LCASE,
          |  unicode_col STRING COLLATE UNICODE
          |) USING parquet""".stripMargin)
      sql("INSERT INTO t VALUES ('hello', 'hello')")

      checkAnswer(
        sql(
          """EXECUTE IMMEDIATE
            | 'SELECT ? = lcase_col FROM t'
            | USING 'hello' COLLATE UTF8_LCASE""".stripMargin),
        Row(true))

      checkError(
        exception = intercept[AnalysisException] {
          sql(
            """EXECUTE IMMEDIATE
              | 'SELECT ? = unicode_col FROM t'
              | USING 'hello' COLLATE UTF8_LCASE""".stripMargin)
        },
        condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        parameters = Map("expr" ->
          "\"(CAST(hello AS STRING COLLATE UTF8_LCASE) = unicode_col)\""),
        queryContext = Array(
          ExpectedContext("EXECUTE IMMEDIATE", "", 7, 21, "? = unicode_col")))
    }
  }

  test("execute immediate complex type parameter collation and strength") {
    withTable("t") {
      sql(
        """CREATE TABLE t (
          |  lcase_col STRING COLLATE UTF8_LCASE,
          |  unicode_col STRING COLLATE UNICODE
          |) USING parquet""".stripMargin)
      sql("INSERT INTO t VALUES ('hello', 'hello')")

      checkAnswer(
        sql(
          """EXECUTE IMMEDIATE
            | 'SELECT ?[0] = lcase_col FROM t'
            | USING ARRAY('hello' COLLATE UTF8_LCASE)""".stripMargin),
        Row(true))

      checkError(
        exception = intercept[AnalysisException] {
          sql(
            """EXECUTE IMMEDIATE
              | 'SELECT ?[0] = unicode_col FROM t'
              | USING ARRAY('hello' COLLATE UTF8_LCASE)""".stripMargin)
        },
        condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        parameters = Map("expr" ->
          "\"(array(hello)[0] = unicode_col)\""),
        queryContext = Array(
          ExpectedContext("EXECUTE IMMEDIATE", "", 7, 24, "?[0] = unicode_col")))

      checkAnswer(
        sql(
          """EXECUTE IMMEDIATE
            | 'SELECT element_at(?, 1) = lcase_col FROM t'
            | USING ARRAY('hello' COLLATE UTF8_LCASE)""".stripMargin),
        Row(true))

      checkError(
        exception = intercept[AnalysisException] {
          sql(
            """EXECUTE IMMEDIATE
              | 'SELECT element_at(?, 1) = unicode_col FROM t'
              | USING ARRAY('hello' COLLATE UTF8_LCASE)""".stripMargin)
        },
        condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        parameters = Map("expr" ->
          "\"(element_at(array(hello), 1) = unicode_col)\""),
        queryContext = Array(
          ExpectedContext("EXECUTE IMMEDIATE", "", 7, 36,
            "element_at(?, 1) = unicode_col")))

      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE
             | 'SELECT element_at(?, "key") = lcase_col FROM t'
             | USING MAP('key', 'hello' COLLATE UTF8_LCASE)""".stripMargin),
        Row(true))

      checkError(
        exception = intercept[AnalysisException] {
          sql(
            s"""EXECUTE IMMEDIATE
               | 'SELECT element_at(?, "key") = unicode_col FROM t'
               | USING MAP('key', 'hello' COLLATE UTF8_LCASE)""".stripMargin)
        },
        condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        parameters = Map("expr" ->
          "\"(element_at(map(key, hello), key) = unicode_col)\""),
        queryContext = Array(
          ExpectedContext(
            "EXECUTE IMMEDIATE", "", 7, 40,
            """element_at(?, "key") = unicode_col""")))

      checkAnswer(
        sql(
          """EXECUTE IMMEDIATE
            | 'SELECT ?.f1 = lcase_col FROM t'
            | USING NAMED_STRUCT('f1', 'hello' COLLATE UTF8_LCASE)""".stripMargin),
        Row(true))

      checkError(
        exception = intercept[AnalysisException] {
          sql(
            """EXECUTE IMMEDIATE
              | 'SELECT ?.f1 = unicode_col FROM t'
              | USING NAMED_STRUCT('f1', 'hello' COLLATE UTF8_LCASE)""".stripMargin)
        },
        condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        parameters = Map("expr" ->
          "\"(named_struct(f1, hello).f1 = unicode_col)\""),
        queryContext = Array(
          ExpectedContext("EXECUTE IMMEDIATE", "", 7, 24, "?.f1 = unicode_col")))
    }
  }

  test("execute immediate complex type parameter with explicit COLLATE") {
    collations.foreach { collation =>
      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE 'SELECT COLLATION(?[0])'
             | USING ARRAY('hello' COLLATE $collation)""".stripMargin),
        Row(s"$fullyQualifiedPrefix$collation"))

      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE 'SELECT COLLATION(element_at(?, "value"))'
             | USING MAP('value', 'hello' COLLATE $collation)""".stripMargin),
        Row(s"$fullyQualifiedPrefix$collation"))

      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE 'SELECT COLLATION(?.f1)'
             | USING NAMED_STRUCT('f1', 'hello' COLLATE $collation)""".stripMargin),
        Row(s"$fullyQualifiedPrefix$collation"))
    }
  }

  test("execute immediate variable parameter preserves collation") {
    collations.foreach { collation =>
      withSessionVariable("v1") {
        sql(s"DECLARE VARIABLE v1 STRING COLLATE $collation DEFAULT 'hello'")
        checkAnswer(
          sql("EXECUTE IMMEDIATE 'SELECT COLLATION(?)' USING v1"),
          Row(s"$fullyQualifiedPrefix$collation"))
      }
    }
  }

  test("execute immediate variable parameter has implicit strength") {
    collations.foreach { collation =>
      withSessionVariable("v1") {
        sql("DECLARE VARIABLE v1 STRING COLLATE UTF8_LCASE DEFAULT 'hello'")
        checkAnswer(
          sql(
            s"""EXECUTE IMMEDIATE 'SELECT ? = "HELLO" COLLATE $collation'
               | USING v1""".stripMargin),
          Row(collation == "UTF8_LCASE" || collation == "UNICODE_CI"))
      }
    }
  }

  test("execute immediate variable parameter implicit vs column collation") {
    withTable("t") {
      sql(
        """CREATE TABLE t (
          |  lcase_col STRING COLLATE UTF8_LCASE,
          |  unicode_col STRING COLLATE UNICODE
          |) USING parquet""".stripMargin)
      sql("INSERT INTO t VALUES ('hello', 'hello')")

      withSessionVariable("v1") {
        sql("DECLARE VARIABLE v1 STRING COLLATE UTF8_LCASE DEFAULT 'hello'")
        checkAnswer(
          sql("EXECUTE IMMEDIATE 'SELECT ? = lcase_col FROM t' USING v1"),
          Row(true))

        checkError(
          exception = intercept[AnalysisException] {
            sql("EXECUTE IMMEDIATE 'SELECT ? = unicode_col FROM t' USING v1")
          },
          condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
          parameters = Map("expr" ->
            "\"(CAST(hello AS STRING COLLATE UTF8_LCASE) = unicode_col)\""),
          queryContext = Array(
            ExpectedContext("EXECUTE IMMEDIATE", "", 7, 21, "? = unicode_col")))
      }
    }
  }

  test("execute immediate two parameters with different collations") {
    checkError(
      exception = intercept[AnalysisException] {
        sql(
          """EXECUTE IMMEDIATE 'SELECT ? = ?'
            | USING 'hello' COLLATE UTF8_LCASE, 'hello' COLLATE UNICODE""".stripMargin)
      },
      condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
      parameters = Map("expr" ->
        "\"(CAST(hello AS STRING COLLATE UTF8_LCASE) = CAST(hello AS STRING COLLATE UNICODE))\""),
      queryContext = Array(
        ExpectedContext("EXECUTE IMMEDIATE", "", 7, 11, "? = ?")))

    withSessionVariable("v1", "v2") {
      sql("DECLARE VARIABLE v1 STRING COLLATE UTF8_LCASE DEFAULT 'hello'")
      sql("DECLARE VARIABLE v2 STRING COLLATE UNICODE DEFAULT 'hello'")

      checkError(
        exception = intercept[AnalysisException] {
          sql("EXECUTE IMMEDIATE 'SELECT ? = ?' USING v1, v2")
        },
        condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        parameters = Map("expr" ->
          "\"(CAST(hello AS STRING COLLATE UTF8_LCASE) = CAST(hello AS STRING COLLATE UNICODE))\""),
        queryContext = Array(
          ExpectedContext("EXECUTE IMMEDIATE", "", 7, 11, "? = ?")))
    }

    withSessionVariable("v1") {
      sql("DECLARE VARIABLE v1 STRING COLLATE UNICODE DEFAULT 'hello'")

      checkError(
        exception = intercept[AnalysisException] {
          sql(
            """EXECUTE IMMEDIATE 'SELECT ? = ?'
              | USING v1, 'hello' COLLATE UTF8_LCASE""".stripMargin)
        },
        condition = "INDETERMINATE_COLLATION_IN_EXPRESSION",
        parameters = Map("expr" ->
          "\"(CAST(hello AS STRING COLLATE UNICODE) = CAST(hello AS STRING COLLATE UTF8_LCASE))\""),
        queryContext = Array(
          ExpectedContext("EXECUTE IMMEDIATE", "", 7, 11, "? = ?")))
    }
  }

  test("execute immediate null parameter with collation") {
    checkAnswer(
      sql(
        """EXECUTE IMMEDIATE 'SELECT COLLATION(COALESCE(?, "hello"))'
          | USING NULL""".stripMargin),
      Row(s"${fullyQualifiedPrefix}UTF8_BINARY"))

    checkAnswer(
      sql(
        """EXECUTE IMMEDIATE 'SELECT COALESCE(?, "hello") = "hello"'
          | USING NULL""".stripMargin),
      Row(true))

    withSessionVariable("v1") {
      sql("DECLARE VARIABLE v1 STRING COLLATE UTF8_LCASE")
      checkAnswer(
        sql("EXECUTE IMMEDIATE 'SELECT ?, COLLATION(?)' USING v1, v1"),
        Row(null, s"${fullyQualifiedPrefix}UTF8_LCASE"))
    }

    // Both COALESCE sides have default strength but different collations, so the result
    // is the IndeterminateCollation, whose name is "null".
    checkAnswer(
      sql(
        """EXECUTE IMMEDIATE 'SELECT COLLATION(COALESCE(?, "hello"))'
          | USING CAST(NULL AS STRING COLLATE UNICODE)""".stripMargin),
      Row("null"))

    withTable("t") {
      sql(
        """CREATE TABLE t (
          |  lcase_col STRING COLLATE UTF8_LCASE,
          |  unicode_col STRING COLLATE UNICODE
          |) USING parquet""".stripMargin)
      sql("INSERT INTO t VALUES ('hello', 'hello')")

      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE
             | 'SELECT COALESCE(?, lcase_col) FROM t'
             | USING CAST(NULL AS STRING COLLATE UTF8_LCASE)""".stripMargin),
        Row("hello"))

      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE
             | 'SELECT COALESCE(?, unicode_col) FROM t'
             | USING CAST(NULL AS STRING COLLATE UTF8_LCASE)""".stripMargin),
        Row("hello"))

      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE
             | 'SELECT COALESCE(?, unicode_col) FROM t'
             | USING NULL""".stripMargin),
        Row("hello"))
    }
  }

  test("execute immediate named parameter collation strength") {
    collations.foreach { collation =>
      checkAnswer(
        sql(
          s"""EXECUTE IMMEDIATE
             | 'SELECT COLLATION(:p || "world" COLLATE $collation)'
             | USING 'hello' COLLATE UNICODE AS p""".stripMargin),
        Row(s"$fullyQualifiedPrefix$collation"))
    }

    checkAnswer(
      sql(
        """EXECUTE IMMEDIATE
          | 'SELECT :p = "HELLO" COLLATE UTF8_LCASE'
          | USING 'hello' COLLATE UNICODE AS p""".stripMargin),
      Row(true))
  }

  test("parameterized query vs column collation") {
    withTable("t") {
      sql(
        """CREATE TABLE t (
          |  binary_col STRING,
          |  unicode_col STRING COLLATE UNICODE
          |) USING parquet""".stripMargin)
      sql("INSERT INTO t VALUES ('hello', 'hello')")

      checkAnswer(
        spark.sql(
          "SELECT :p = binary_col FROM t",
          Map("p" -> "hello")),
        Row(true))

      checkAnswer(
        spark.sql(
          "SELECT :p = unicode_col FROM t",
          Map("p" -> "hello")),
        Row(true))
    }
  }

  test("parameterized query collation strength") {
    checkAnswer(
      spark.sql(
        "SELECT :p = 'HELLO', :p = 'HELLO' COLLATE UTF8_LCASE",
        Map("p" -> "hello")),
      Row(false, true))
  }

  test("RANK/DENSE_RANK/ROW_NUMBER with collated PARTITION BY via WindowGroupLimitExec") {
    // Pins the threshold at 1; the default of 1000 already yields WindowGroupLimitExec
    // for WHERE r <= 1.
    withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "1") {
      withTable("t") {
        sql("CREATE TABLE t (s STRING COLLATE UTF8_LCASE, i INT) USING PARQUET")
        sql("INSERT INTO t VALUES ('foo', 1), ('FOO', 2), ('bar', 3), ('BAR', 4)")

        // 'foo'/'FOO' and 'bar'/'BAR' collapse to one partition each under UTF8_LCASE.
        val rankDf = sql("""SELECT s, i, r FROM (
                           |  SELECT s, i, RANK() OVER (PARTITION BY s ORDER BY i) AS r
                           |  FROM t) WHERE r <= 1""".stripMargin)
        assert(collectFirst(rankDf.queryExecution.executedPlan) {
          case _: WindowGroupLimitExec => ()
        }.isDefined, "expected WindowGroupLimitExec in plan")
        checkAnswer(rankDf, Row("foo", 1, 1) :: Row("bar", 3, 1) :: Nil)

        val denseDf = sql("""SELECT s, i, r FROM (
                            |  SELECT s, i, DENSE_RANK() OVER (PARTITION BY s ORDER BY i) AS r
                            |  FROM t) WHERE r <= 1""".stripMargin)
        assert(collectFirst(denseDf.queryExecution.executedPlan) {
          case _: WindowGroupLimitExec => ()
        }.isDefined, "expected WindowGroupLimitExec in plan for DENSE_RANK")
        checkAnswer(denseDf, Row("foo", 1, 1) :: Row("bar", 3, 1) :: Nil)

        val rnDf = sql("""SELECT s, i, r FROM (
                         |  SELECT s, i, ROW_NUMBER() OVER (PARTITION BY s ORDER BY i) AS r
                         |  FROM t) WHERE r <= 1""".stripMargin)
        assert(collectFirst(rnDf.queryExecution.executedPlan) {
          case _: WindowGroupLimitExec => ()
        }.isDefined, "expected WindowGroupLimitExec in plan for ROW_NUMBER")
        checkAnswer(rnDf, Row("foo", 1, 1) :: Row("bar", 3, 1) :: Nil)
      }

      // UTF8_BINARY: 'foo' and 'FOO' are distinct partitions, so all four rows get rank 1.
      withTable("t2") {
        sql("CREATE TABLE t2 (s STRING, i INT) USING PARQUET")
        sql("INSERT INTO t2 VALUES ('foo', 1), ('FOO', 2), ('bar', 3), ('BAR', 4)")

        checkAnswer(
          sql("""SELECT s, i, r FROM (
                |  SELECT s, i, RANK() OVER (PARTITION BY s ORDER BY i) AS r
                |  FROM t2) WHERE r <= 1""".stripMargin),
          Row("FOO", 2, 1) :: Row("BAR", 4, 1) :: Row("bar", 3, 1) :: Row("foo", 1, 1) :: Nil)
      }
    }
  }

  test("WindowGroupLimitExec collapses collated partitions (forwarded-row regression)") {
    // The final query result is identical with or without collation-aware grouping -- the
    // downstream WindowExec + Filter always recompute it -- so checkAnswer alone cannot
    // catch a regression to binary grouping. The only observable that distinguishes the
    // fix is how many rows WindowGroupLimitExec forwards: binary grouping fails to collapse
    // 'a'/'A' and forwards every row, while collation-aware grouping collapses each
    // UTF8_LCASE partition to its top-k.
    //
    // We assert on the Final node's numOutputRows only. With a single shuffle partition
    // every window partition lands in one reduce task, so that count is deterministic
    // across environments (2 = one survivor per collated partition). The Partial node's
    // count depends on scan parallelism, so it is intentionally excluded. AQE is disabled
    // to keep executedPlan stable and avoid shuffle-partition coalescing.
    withSQLConf(
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      withTable("t") {
        sql("CREATE TABLE t (s STRING COLLATE UTF8_LCASE, i INT) USING PARQUET")
        // Alternating spellings within each UTF8_LCASE partition maximize the gap: under
        // binary grouping every adjacent row starts a new group. Distinct ORDER BY values
        // (i) keep which row survives WHERE r <= 1 deterministic (no ties).
        sql("""INSERT INTO t VALUES
              |  ('a', 1), ('A', 2), ('a', 3), ('A', 4), ('a', 5), ('A', 6),
              |  ('b', 7), ('B', 8), ('b', 9), ('B', 10)""".stripMargin)
        val df = sql("""SELECT s, i, r FROM (
                       |  SELECT s, i, ROW_NUMBER() OVER (PARTITION BY s ORDER BY i) AS r
                       |  FROM t) WHERE r <= 1""".stripMargin)
        // Collation-correct answer, unaffected by the fix.
        checkAnswer(df, Row("a", 1, 1) :: Row("b", 7, 1) :: Nil)
        val finalForwarded = collect(df.queryExecution.executedPlan) {
          case w: WindowGroupLimitExec if w.mode == Final =>
            w.metrics("numOutputRows").value
        }.sum
        // Post-fix collapses each collated partition to its single survivor (2 rows).
        // Pre-fix binary grouping forwards all 10 rows.
        assert(finalForwarded == 2,
          s"WindowGroupLimitExec(Final) should forward 2 rows, got $finalForwarded")
      }
    }
  }

  test("WindowGroupLimitExec collation grouping with Double in mixed partition spec") {
    // A mixed spec with one DOUBLE and one collated STRING key takes the UnsafeRowKeyOperations
    // path, which must compare every field: with byte grouping 'foo'/'FOO' split each d value
    // into separate groups so the Final node forwards all 5 rows, while a comparator over s
    // alone would collapse the d = 1.0 and d = 2.0 groups into one and forward a single row
    // (dropping the d = 2.0 survivor). Only collation-aware grouping over all fields forwards
    // exactly one survivor per (d, collated s) group. checkAnswer catches the s-only case,
    // but not byte grouping, whose answer WindowExec recomputes correctly, so we also assert
    // on the Final node's numOutputRows (deterministic with one shuffle partition, see the
    // test above).
    withSQLConf(
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      withTable("t_dbl") {
        sql("CREATE TABLE t_dbl (d DOUBLE, s STRING COLLATE UTF8_LCASE, i INT) USING PARQUET")
        // Alternating spellings within each (d, s) partition maximize the gap between byte
        // and collation grouping. Distinct ORDER BY values (i) keep which row survives
        // WHERE r <= 1 deterministic (no ties).
        sql("""INSERT INTO t_dbl VALUES
              |  (1.0D, 'foo', 1), (1.0D, 'FOO', 2), (1.0D, 'foo', 3),
              |  (2.0D, 'foo', 4), (2.0D, 'FOO', 5)""".stripMargin)
        val df = sql("""SELECT d, s, i FROM (
                       |  SELECT d, s, i, ROW_NUMBER() OVER (PARTITION BY d, s ORDER BY i) AS r
                       |  FROM t_dbl) WHERE r <= 1""".stripMargin)
        checkAnswer(df, Row(1.0, "foo", 1) :: Row(2.0, "foo", 4) :: Nil)
        val finalForwarded = collect(df.queryExecution.executedPlan) {
          case w: WindowGroupLimitExec if w.mode == Final =>
            w.metrics("numOutputRows").value
        }.sum
        // Post-fix: one survivor per (d, collated s) group = 2 rows. Pre-fix byte grouping
        // forwards all 5 rows; a comparator over s alone would forward only 1.
        assert(finalForwarded == 2,
          s"WindowGroupLimitExec(Final) should forward 2 rows, got $finalForwarded")
      }
    }
  }

  test("WindowGroupLimitExec collation grouping with groups under and over the limit") {
    // Exercises the cached group-equality check at every kind of group boundary: group 'a'
    // ends under the limit (r <= 2 but only one row, so the limit is never reached), group
    // 'b' exceeds it (one row is skipped via skipRemainingRows), and group 'c' ends exactly
    // at the limit. Groups 'b' and 'c' mix spellings, so the checks of their later rows --
    // including the skipped row ('B', 5), spelled unlike the group's first row -- run the
    // collation comparison instead of the byte-equality fast path. The default window
    // group limit threshold (1000) already admits r <= 2.
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      withTable("t") {
        sql("CREATE TABLE t (s STRING COLLATE UTF8_LCASE, i INT) USING PARQUET")
        sql("""INSERT INTO t VALUES
              |  ('a', 1),
              |  ('b', 3), ('B', 4), ('B', 5),
              |  ('c', 6), ('C', 7)""".stripMargin)
        val df = sql("""SELECT s, i, r FROM (
                       |  SELECT s, i, ROW_NUMBER() OVER (PARTITION BY s ORDER BY i) AS r
                       |  FROM t) WHERE r <= 2""".stripMargin)
        checkAnswer(df,
          Row("a", 1, 1) ::
          Row("b", 3, 1) :: Row("B", 4, 2) ::
          Row("c", 6, 1) :: Row("C", 7, 2) :: Nil)
        val finalForwarded = collect(df.queryExecution.executedPlan) {
          case w: WindowGroupLimitExec if w.mode == Final =>
            w.metrics("numOutputRows").value
        }.sum
        // Post-fix: 1 row from 'a', 2 from 'b' (its third row is skipped), 2 from 'c' = 5
        // rows. Pre-fix byte grouping: each spelling forms its own byte-group ('b' alone,
        // then the two 'B' rows together), and every byte-group fits within the limit, so
        // all 6 rows are forwarded.
        assert(finalForwarded == 5,
          s"WindowGroupLimitExec(Final) should forward 5 rows, got $finalForwarded")
      }
    }
  }

  test("WindowGroupLimitExec collation grouping with struct and array partition keys") {
    // A struct or array key holding a mixed-spelling UTF8_LCASE string must compare over
    // every nested field: byte grouping splits each spelling into its own group and
    // forwards every row, while a comparison over the collated string alone would also
    // merge keys whose other fields differ. The answer check catches a comparison over the
    // string alone, which drops a survivor, but not byte grouping, whose answer the WindowExec
    // above the limit recomputes, so the Final node's numOutputRows is asserted as in the tests
    // above, and the answers are compared against the same query with the limit disabled.
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      // Struct key: ('a', 1) / ('A', 1) / ('a', 1) alternate spellings of one collation
      // group, ('a', 2) is a second group that differs only in its non-collated field.
      withTable("t_st") {
        sql("""CREATE TABLE t_st (st STRUCT<s: STRING COLLATE UTF8_LCASE, i INT>, ts TIMESTAMP)
              |  USING PARQUET""".stripMargin)
        sql("""INSERT INTO t_st VALUES
              |  (named_struct('s', 'a', 'i', 1), timestamp'2026-01-01 10:00:00'),
              |  (named_struct('s', 'A', 'i', 1), timestamp'2026-01-01 10:05:00'),
              |  (named_struct('s', 'a', 'i', 1), timestamp'2026-01-01 10:08:00'),
              |  (named_struct('s', 'a', 'i', 2), timestamp'2026-01-01 10:02:00')""".stripMargin)
        val df = sql("""SELECT st, ts, r FROM (
                       |  SELECT st, ts, ROW_NUMBER() OVER (PARTITION BY st ORDER BY ts) AS r
                       |  FROM t_st) WHERE r <= 1""".stripMargin)
        // The answer must equal the same query with the window group limit disabled:
        // a check that wrongly merged two collation groups would drop rows the
        // WindowExec above the limit needs.
        val limitedAnswer = df.collect()
        withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "-1") {
          val unlimitedAnswer = sql("""SELECT st, ts, r FROM (
                                      |  SELECT st, ts,
                                      |    ROW_NUMBER() OVER (PARTITION BY st ORDER BY ts) AS r
                                      |  FROM t_st) WHERE r <= 1""".stripMargin).collect()
          assert(limitedAnswer.toSet == unlimitedAnswer.toSet)
        }
        val finalForwarded = collect(df.queryExecution.executedPlan) {
          case w: WindowGroupLimitExec if w.mode == Final =>
            w.metrics("numOutputRows").value
        }.sum
        // Post-fix: one survivor per collation group ('a'/'A' with i = 1, and i = 2) =
        // 2 rows. Pre-fix byte grouping forwards one row per run of byte-equal keys = 4; a
        // comparator over the string field alone would forward 1.
        assert(finalForwarded == 2,
          s"WindowGroupLimitExec(Final) should forward 2 rows, got $finalForwarded")
      }

      // Array key: ['a', 'b'] / ['A', 'B'] alternate spellings of one collation group,
      // ['a', 'c'] is a second group that differs in its second element.
      withTable("t_arr") {
        sql("CREATE TABLE t_arr (arr ARRAY<STRING COLLATE UTF8_LCASE>, i INT) USING PARQUET")
        sql("""INSERT INTO t_arr VALUES
              |  (array('a', 'b'), 1), (array('A', 'B'), 2), (array('a', 'c'), 3)""".stripMargin)
        val df = sql("""SELECT arr, r FROM (
                       |  SELECT arr, ROW_NUMBER() OVER (PARTITION BY arr ORDER BY i) AS r
                       |  FROM t_arr) WHERE r <= 1""".stripMargin)
        val limitedAnswer = df.collect()
        withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "-1") {
          val unlimitedAnswer = sql("""SELECT arr, r FROM (
                                      |  SELECT arr,
                                      |    ROW_NUMBER() OVER (PARTITION BY arr ORDER BY i) AS r
                                      |  FROM t_arr) WHERE r <= 1""".stripMargin).collect()
          assert(limitedAnswer.toSet == unlimitedAnswer.toSet)
        }
        val finalForwarded = collect(df.queryExecution.executedPlan) {
          case w: WindowGroupLimitExec if w.mode == Final =>
            w.metrics("numOutputRows").value
        }.sum
        // Post-fix: one survivor per collation group = 2 rows. Pre-fix byte grouping
        // forwards one row per byte group = 3.
        assert(finalForwarded == 2,
          s"WindowGroupLimitExec(Final) should forward 2 rows, got $finalForwarded")
      }
    }
  }

  test("session window aggregation groups collated keys (plain and distinct aggregates)") {
    // The two session-window grouping iterators compare the grouping key without the
    // session column: MergingSessionsIterator for plain aggregates, and
    // UpdatingSessionsIterator for DISTINCT aggregates (also used by pandas grouped
    // aggregation over session windows). Before collation-aware grouping they compared
    // that key by bytes, so a UTF8_LCASE key whose rows mix spellings split into one
    // session per spelling ('foo' 10:00, 'FOO' 10:05, 'foo' 10:08 gave three one-row
    // sessions), and the DISTINCT path hit its sortedness guard ("The iterator must be
    // sorted by key and session start!") as soon as a spelling recurred after the first
    // session of its byte-group. The merged session length is asserted as end - start in
    // seconds so the expectation does not depend on the session time zone.
    withTable("t") {
      sql("CREATE TABLE t (s STRING COLLATE UTF8_LCASE, ts TIMESTAMP, v INT) USING PARQUET")
      sql("""INSERT INTO t VALUES
            |  ('foo', timestamp'2026-01-01 10:00:00', 1),
            |  ('FOO', timestamp'2026-01-01 10:05:00', 2),
            |  ('foo', timestamp'2026-01-01 10:08:00', 3)""".stripMargin)

      checkAnswer(
        sql("""SELECT s,
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(*) FROM t
              |  GROUP BY s, session_window(ts, '10 minutes')""".stripMargin),
        // One merged session from 10:00 to 10:18; the grouping key reported is the first
        // spelling of the collated group, which the sort on session start makes
        // deterministic.
        Row("foo", 1080L, 3L) :: Nil)

      // count(DISTINCT v) plans UpdatingSessionsExec before the aggregation. The
      // spelling of the reported key depends on shuffle arrival order, so only the
      // session length and the count are asserted.
      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t
              |  GROUP BY s, session_window(ts, '10 minutes')""".stripMargin),
        Row(1080L, 3L) :: Nil)

      // A query whose only DISTINCT aggregate reads the grouping column: the partial
      // aggregate under the one-distinct plan evaluates its expressions over the rows
      // UpdatingSessionsIterator emits, so those rows must keep each row's own spelling
      // of s. If the iterator rewrote the grouping columns to the session's first key,
      // count(DISTINCT s COLLATE UTF8_BINARY) would see one value instead of two and
      // collect_list three copies of 'foo'.
      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT s COLLATE UTF8_BINARY),
              |  sort_array(collect_list(s COLLATE UTF8_BINARY)) FROM t
              |  GROUP BY s, session_window(ts, '10 minutes')""".stripMargin),
        Row(1080L, 2L, Seq("FOO", "foo", "foo")) :: Nil)
    }

    // UTF8_BINARY keeps 'foo' and 'FOO' in separate sessions; the two 'foo' rows still
    // merge with each other (10:00 to 10:18 spans both).
    withTable("t2") {
      sql("CREATE TABLE t2 (s STRING, ts TIMESTAMP, v INT) USING PARQUET")
      sql("""INSERT INTO t2 VALUES
            |  ('foo', timestamp'2026-01-01 10:00:00', 1),
            |  ('FOO', timestamp'2026-01-01 10:05:00', 2),
            |  ('foo', timestamp'2026-01-01 10:08:00', 3)""".stripMargin)

      checkAnswer(
        sql("""SELECT s, count(*) FROM t2
              |  GROUP BY s, session_window(ts, '10 minutes')""".stripMargin),
        Row("foo", 2L) :: Row("FOO", 1L) :: Nil)
    }
  }

  test("session window aggregation groups collated keys nested in a struct") {
    // Same as the direct-key test, but the collated string sits inside the struct
    // grouping key, so the binary-stability check must recurse into the struct to
    // select the ordering-based comparison.
    withTable("t") {
      sql("""CREATE TABLE t (st STRUCT<s: STRING COLLATE UTF8_LCASE>, ts TIMESTAMP, v INT)
            |  USING PARQUET""".stripMargin)
      sql("""INSERT INTO t VALUES
            |  (named_struct('s', 'foo'), timestamp'2026-01-01 10:00:00', 1),
            |  (named_struct('s', 'FOO'), timestamp'2026-01-01 10:05:00', 2),
            |  (named_struct('s', 'foo'), timestamp'2026-01-01 10:08:00', 3)""".stripMargin)

      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(*) FROM t
              |  GROUP BY st, session_window(ts, '10 minutes')""".stripMargin),
        Row(1080L, 3L) :: Nil)

      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t
              |  GROUP BY st, session_window(ts, '10 minutes')""".stripMargin),
        Row(1080L, 3L) :: Nil)

      // As in the direct-key test, the one-distinct plan's aggregates read the grouping
      // column from the rows UpdatingSessionsIterator emits, so the nested collated
      // field must keep each row's own spelling.
      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT st.s COLLATE UTF8_BINARY),
              |  sort_array(collect_list(st.s COLLATE UTF8_BINARY)) FROM t
              |  GROUP BY st, session_window(ts, '10 minutes')""".stripMargin),
        Row(1080L, 2L, Seq("FOO", "foo", "foo")) :: Nil)
    }

    // Without the collation the struct keys are compared by bytes and the spellings
    // stay in separate sessions.
    withTable("t2") {
      sql("CREATE TABLE t2 (st STRUCT<s: STRING>, ts TIMESTAMP, v INT) USING PARQUET")
      sql("""INSERT INTO t2 VALUES
            |  (named_struct('s', 'foo'), timestamp'2026-01-01 10:00:00', 1),
            |  (named_struct('s', 'FOO'), timestamp'2026-01-01 10:05:00', 2),
            |  (named_struct('s', 'foo'), timestamp'2026-01-01 10:08:00', 3)""".stripMargin)

      checkAnswer(
        sql("""SELECT count(*) FROM t2
              |  GROUP BY st, session_window(ts, '10 minutes')""".stripMargin),
        Row(2L) :: Row(1L) :: Nil)
    }
  }

  test("session window aggregation merges sessions computed in a subquery") {
    // UpdatingSessionsIterator binds the merged session into each buffered row through a
    // projection that must find the session column by expression ID: through a subquery,
    // the session attribute in the grouping list carries the subquery's qualifier while
    // the same column of the input schema does not, and matching by attribute equality
    // leaves the merged session unbound, so every emitted row keeps its own per-event
    // session instead of the merged one.
    withTable("t") {
      sql("CREATE TABLE t (s STRING COLLATE UTF8_LCASE, ts TIMESTAMP, v INT) USING PARQUET")
      sql("""INSERT INTO t VALUES
            |  ('foo', timestamp'2026-01-01 10:00:00', 1),
            |  ('FOO', timestamp'2026-01-01 10:05:00', 2),
            |  ('foo', timestamp'2026-01-01 10:08:00', 3)""".stripMargin)

      // The one-distinct plan runs UpdatingSessionsExec over the subquery's output.
      checkAnswer(
        sql("""SELECT
              |  CAST(sw.end AS LONG) - CAST(sw.start AS LONG) AS session_length,
              |  count(DISTINCT v)
              |  FROM (SELECT s, v, session_window(ts, '10 minutes') AS sw FROM t) sub
              |  GROUP BY s, sw""".stripMargin),
        Row(1080L, 3L) :: Nil)

      // The aggregates read the grouping column from the rows the iterator emits, so
      // this also checks that each row keeps its own spelling through the subquery.
      checkAnswer(
        sql("""SELECT
              |  CAST(sw.end AS LONG) - CAST(sw.start AS LONG) AS session_length,
              |  count(DISTINCT s COLLATE UTF8_BINARY),
              |  sort_array(collect_list(s COLLATE UTF8_BINARY))
              |  FROM (SELECT s, v, session_window(ts, '10 minutes') AS sw FROM t) sub
              |  GROUP BY s, sw""".stripMargin),
        Row(1080L, 2L, Seq("FOO", "foo", "foo")) :: Nil)
    }

    // Binary-stable keys take the same path and must keep merging through a subquery.
    withTable("t2") {
      sql("CREATE TABLE t2 (s STRING, ts TIMESTAMP, v INT) USING PARQUET")
      sql("""INSERT INTO t2 VALUES
            |  ('foo', timestamp'2026-01-01 10:00:00', 1),
            |  ('foo', timestamp'2026-01-01 10:05:00', 2),
            |  ('foo', timestamp'2026-01-01 10:08:00', 3)""".stripMargin)

      checkAnswer(
        sql("""SELECT
              |  CAST(sw.end AS LONG) - CAST(sw.start AS LONG) AS session_length,
              |  count(DISTINCT v)
              |  FROM (SELECT s, v, session_window(ts, '10 minutes') AS sw FROM t2) sub
              |  GROUP BY s, sw""".stripMargin),
        Row(1080L, 3L) :: Nil)
    }
  }

  test("session window aggregation keeps distinct collated keys in separate sessions") {
    // No other session test holds collated strings that differ under the collation (the
    // interval test's groups differ only in the interval). Here a second
    // collation group ('bar'/'BAR') overlaps the 'foo' session in time, so a checker
    // that wrongly treated keys differing under the collation as equal, or compared
    // only some fields of a multi-column key, would merge the sessions of distinct keys
    // or hit the iterators' sortedness guard.
    withTable("t") {
      sql("CREATE TABLE t (s STRING COLLATE UTF8_LCASE, ts TIMESTAMP, v INT) USING PARQUET")
      sql("""INSERT INTO t VALUES
            |  ('foo', timestamp'2026-01-01 10:00:00', 1),
            |  ('FOO', timestamp'2026-01-01 10:05:00', 2),
            |  ('foo', timestamp'2026-01-01 10:08:00', 3),
            |  ('bar', timestamp'2026-01-01 10:02:00', 4),
            |  ('BAR', timestamp'2026-01-01 10:06:00', 5)""".stripMargin)

      // 'foo' merges 10:00 to 10:18 (18 minutes) and 'bar' 10:02 to 10:16 (14 minutes);
      // the reported spelling is the first row of each group in session-start order.
      checkAnswer(
        sql("""SELECT s,
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(*) FROM t
              |  GROUP BY s, session_window(ts, '10 minutes')""".stripMargin),
        Row("foo", 1080L, 3L) :: Row("bar", 840L, 2L) :: Nil)

      // The one-distinct plan exercises UpdatingSessionsIterator over the same data.
      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t
              |  GROUP BY s, session_window(ts, '10 minutes')""".stripMargin),
        Row(1080L, 3L) :: Row(840L, 2L) :: Nil)
    }

    // Struct key: the second collation group sits inside the struct field.
    withTable("t3") {
      sql("""CREATE TABLE t3 (st STRUCT<s: STRING COLLATE UTF8_LCASE>, ts TIMESTAMP, v INT)
            |  USING PARQUET""".stripMargin)
      sql("""INSERT INTO t3 VALUES
            |  (named_struct('s', 'foo'), timestamp'2026-01-01 10:00:00', 1),
            |  (named_struct('s', 'FOO'), timestamp'2026-01-01 10:05:00', 2),
            |  (named_struct('s', 'foo'), timestamp'2026-01-01 10:08:00', 3),
            |  (named_struct('s', 'bar'), timestamp'2026-01-01 10:02:00', 4),
            |  (named_struct('s', 'BAR'), timestamp'2026-01-01 10:06:00', 5)""".stripMargin)

      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(*) FROM t3
              |  GROUP BY st, session_window(ts, '10 minutes')""".stripMargin),
        Row(1080L, 3L) :: Row(840L, 2L) :: Nil)

      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t3
              |  GROUP BY st, session_window(ts, '10 minutes')""".stripMargin),
        Row(1080L, 3L) :: Row(840L, 2L) :: Nil)
    }

    // Two-column key: the rows with i = 1 merge (10:00 to 10:15) and the row with i = 2
    // is a different group even though its collated key matches, so it forms its own
    // session. Only i is asserted, not the reported spelling of s.
    withTable("t4") {
      sql("""CREATE TABLE t4 (s STRING COLLATE UTF8_LCASE, i INT, ts TIMESTAMP, v INT)
            |  USING PARQUET""".stripMargin)
      sql("""INSERT INTO t4 VALUES
            |  ('foo', 1, timestamp'2026-01-01 10:00:00', 1),
            |  ('FOO', 1, timestamp'2026-01-01 10:05:00', 2),
            |  ('FOO', 2, timestamp'2026-01-01 10:06:00', 3)""".stripMargin)

      checkAnswer(
        sql("""SELECT i,
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(*) FROM t4
              |  GROUP BY s, i, session_window(ts, '10 minutes')""".stripMargin),
        Row(1, 900L, 2L) :: Row(2, 600L, 1L) :: Nil)
    }
  }

  test("session window aggregation groups collated keys holding a calendar interval") {
    // A grouping key with a non-binary collated string and a CALENDAR INTERVAL reaches
    // both session iterators, and their group-key checker must compare the interval:
    // the interpreted ordering cannot (its physical ordering is unsupported), so the
    // checker uses the generated comparator, which compares intervals with
    // CalendarInterval.compareTo. ('foo', 1 day) and ('FOO', 1 day) are one group whose
    // sessions merge (10:00 to 10:15), while ('foo', 2 days) is a separate group (10:08
    // to 10:18) even though its collated string matches. The base is a view over VALUES
    // because no file format stores intervals.
    withTempView("t_iv") {
      sql("""CREATE OR REPLACE TEMP VIEW t_iv AS
            |SELECT s COLLATE UTF8_LCASE AS s, make_interval(0, 0, 0, d) AS iv, ts, v
            |FROM VALUES
            |  ('foo', 1, timestamp'2026-01-01 10:00:00', 1),
            |  ('FOO', 1, timestamp'2026-01-01 10:05:00', 2),
            |  ('foo', 2, timestamp'2026-01-01 10:08:00', 3) AS src(s, d, ts, v)""".stripMargin)

      // The plain aggregate runs MergingSessionsIterator over the (s, iv) key. The sort
      // on the collated key plus session start makes the reported spelling ('foo', the
      // first row of each group) deterministic.
      checkAnswer(
        sql("""SELECT s, iv,
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(*) FROM t_iv
              |  GROUP BY s, iv, session_window(ts, '10 minutes')""".stripMargin),
        Row("foo", new CalendarInterval(0, 1, 0L), 900L, 2L) ::
        Row("foo", new CalendarInterval(0, 2, 0L), 600L, 1L) :: Nil)

      // The one-distinct plan runs UpdatingSessionsIterator over the same key; the
      // spelling of the reported key depends on arrival order, so only the session
      // length and count are asserted.
      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t_iv
              |  GROUP BY s, iv, session_window(ts, '10 minutes')""".stripMargin),
        Row(900L, 2L) :: Row(600L, 1L) :: Nil)

      // The interval as the first grouping column reaches the same comparisons with the
      // fields swapped.
      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t_iv
              |  GROUP BY iv, s, session_window(ts, '10 minutes')""".stripMargin),
        Row(900L, 2L) :: Row(600L, 1L) :: Nil)

      // The interval sits beside the collated string inside the struct key, so both the
      // collation and the interval comparison recurse into it.
      withTempView("t_st") {
        sql("""CREATE OR REPLACE TEMP VIEW t_st AS
              |SELECT named_struct('s', s, 'iv', iv) AS st, ts, v FROM t_iv""".stripMargin)

        checkAnswer(
          sql("""SELECT
                |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
                |    AS session_length,
                |  count(*) FROM t_st
                |  GROUP BY st, session_window(ts, '10 minutes')""".stripMargin),
          Row(900L, 2L) :: Row(600L, 1L) :: Nil)

        checkAnswer(
          sql("""SELECT
                |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
                |    AS session_length,
                |  count(DISTINCT v) FROM t_st
                |  GROUP BY st, session_window(ts, '10 minutes')""".stripMargin),
          Row(900L, 2L) :: Row(600L, 1L) :: Nil)
      }
    }
  }

  test("session window aggregation groups collated keys holding a user-defined type") {
    // A grouping key with a non-binary collated string and a user-defined type inside an
    // array or map reaches both session iterators, and their group-key checker must
    // compare that value: the interpreted ordering unwraps a user-defined type only when
    // a key field itself is one, so one nested inside an array or map reaches a physical
    // ordering that does not support it; the checker uses the generated comparator,
    // which compares the user-defined type through its SQL type at every depth.
    // ('foo', [v(1.0)]) and ('FOO', [v(1.0)]) are one group whose sessions merge (10:00
    // to 10:15), while ('foo', [v(3.0, 4.0)]) is a separate group (10:08 to 10:18) even
    // though its collated string matches. The base is a view over createDataFrame
    // because SQL cannot declare a user-defined type column or construct its values.
    val collatedString = StringType(CollationFactory.collationNameToId("UTF8_LCASE"))
    val udt = new TestUDT.MyDenseVectorUDT

    // Array key: the user-defined type is the array's element type.
    withTempView("t_arr") {
      val schema = StructType(Seq(
        StructField("s", collatedString, nullable = false),
        StructField("arr", ArrayType(udt, containsNull = false), nullable = false),
        StructField("ts", TimestampType, nullable = false),
        StructField("v", IntegerType, nullable = false)))
      def vector(xs: Double*): Seq[TestUDT.MyDenseVector] =
        Seq(new TestUDT.MyDenseVector(xs.toArray))
      val rows = Seq(
        Row("foo", vector(1.0), Timestamp.valueOf("2026-01-01 10:00:00"), 1),
        Row("FOO", vector(1.0), Timestamp.valueOf("2026-01-01 10:05:00"), 2),
        Row("foo", vector(3.0, 4.0), Timestamp.valueOf("2026-01-01 10:08:00"), 3))
      spark.createDataFrame(rows.asJava, schema).createOrReplaceTempView("t_arr")

      // The plain aggregate runs MergingSessionsIterator over the (s, arr) key. The sort
      // on the collated key plus session start makes the reported spelling ('foo', the
      // first row of each group) deterministic.
      checkAnswer(
        sql("""SELECT s,
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(*) FROM t_arr
              |  GROUP BY s, arr, session_window(ts, '10 minutes')""".stripMargin),
        Row("foo", 900L, 2L) :: Row("foo", 600L, 1L) :: Nil)

      // The one-distinct plan runs UpdatingSessionsIterator over the same key.
      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t_arr
              |  GROUP BY s, arr, session_window(ts, '10 minutes')""".stripMargin),
        Row(900L, 2L) :: Row(600L, 1L) :: Nil)

      // The array as the first grouping column reaches the same comparisons with the
      // fields swapped.
      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t_arr
              |  GROUP BY arr, s, session_window(ts, '10 minutes')""".stripMargin),
        Row(900L, 2L) :: Row(600L, 1L) :: Nil)
    }

    // Map key: the user-defined type is the map's value type.
    withTempView("t_map") {
      val schema = StructType(Seq(
        StructField("s", collatedString, nullable = false),
        StructField("m", MapType(StringType, udt, valueContainsNull = false), nullable = false),
        StructField("ts", TimestampType, nullable = false),
        StructField("v", IntegerType, nullable = false)))
      def pointMap(xs: Double*): Map[String, TestUDT.MyDenseVector] =
        Map("a" -> new TestUDT.MyDenseVector(xs.toArray))
      val rows = Seq(
        Row("foo", pointMap(1.0), Timestamp.valueOf("2026-01-01 10:00:00"), 1),
        Row("FOO", pointMap(1.0), Timestamp.valueOf("2026-01-01 10:05:00"), 2),
        Row("foo", pointMap(3.0, 4.0), Timestamp.valueOf("2026-01-01 10:08:00"), 3))
      spark.createDataFrame(rows.asJava, schema).createOrReplaceTempView("t_map")

      checkAnswer(
        sql("""SELECT s,
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(*) FROM t_map
              |  GROUP BY s, m, session_window(ts, '10 minutes')""".stripMargin),
        Row("foo", 900L, 2L) :: Row("foo", 600L, 1L) :: Nil)

      checkAnswer(
        sql("""SELECT
              |  CAST(session_window.end AS LONG) - CAST(session_window.start AS LONG)
              |    AS session_length,
              |  count(DISTINCT v) FROM t_map
              |  GROUP BY s, m, session_window(ts, '10 minutes')""".stripMargin),
        Row(900L, 2L) :: Row(600L, 1L) :: Nil)
    }
  }

  test("window aggregation groups collated keys holding a user-defined type") {
    // A window partitioned by a collated string and an array of a user-defined type runs
    // WindowExec, whose partition checker (WindowEvaluatorFactory) reaches a key with the
    // user-defined type nested inside the array: the interpreted ordering unwraps a
    // user-defined type only when a key field itself is one, so the checker uses the
    // generated comparator, which compares the user-defined type through its SQL type at
    // every depth. ('foo', [v(1.0)]) and ('FOO', [v(1.0)]) are one partition, while
    // ('foo', [v(3.0, 4.0)]) is a separate partition even though its collated string
    // matches. The base is a view over createDataFrame because SQL cannot declare a
    // user-defined type column or construct its values.
    val collatedString = StringType(CollationFactory.collationNameToId("UTF8_LCASE"))
    val udt = new TestUDT.MyDenseVectorUDT

    withTempView("t_win") {
      val schema = StructType(Seq(
        StructField("s", collatedString, nullable = false),
        StructField("arr", ArrayType(udt, containsNull = false), nullable = false),
        StructField("v", IntegerType, nullable = false)))
      def vector(xs: Double*): Seq[TestUDT.MyDenseVector] =
        Seq(new TestUDT.MyDenseVector(xs.toArray))
      val rows = Seq(
        Row("foo", vector(1.0), 1),
        Row("FOO", vector(1.0), 2),
        Row("foo", vector(3.0, 4.0), 3))
      spark.createDataFrame(rows.asJava, schema).createOrReplaceTempView("t_win")

      val result = sql("SELECT v, COUNT(*) OVER (PARTITION BY s, arr) AS cnt FROM t_win")
      assert(collectFirst(result.queryExecution.executedPlan) {
        case _: WindowExec => ()
      }.isDefined, "expected WindowExec in plan")
      checkAnswer(result, Row(1, 2L) :: Row(2, 2L) :: Row(3, 1L) :: Nil)
    }
  }
}
