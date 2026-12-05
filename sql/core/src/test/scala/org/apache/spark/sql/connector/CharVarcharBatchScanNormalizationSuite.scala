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

package org.apache.spark.sql.connector

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, QueryTest, Row, SparkSession, SQLContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, EqualTo, Expression, IsNotNull, Literal}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.{CharVarcharCodegenUtils, CharVarcharUtils}
import org.apache.spark.sql.connector.catalog.{InMemoryBaseTable, InMemoryTableCatalog, SupportsRead, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.{GeneralScalarExpression, LiteralValue, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{Batch, InputPartition, LocalScan, PartitionReader, PartitionReaderFactory, Scan, ScanBuilder, SupportsPushDownFilters, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters, V1Scan}
import org.apache.spark.sql.execution.{FilterExec, RowDataSourceScanExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanRelation, FileScan, PushedDownOperators}
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.{SimpleTableProvider, SupportsPushDownCatalystFilters}
import org.apache.spark.sql.sources
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{CharType, IntegerType, Metadata, StringType, StructType, VarcharType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Checks the DSv2 batch scan that normalizes the CHAR and VARCHAR values it returns, which
 * replaces the projection that ApplyCharTypePadding inserts above the scan under
 * `spark.sql.charVarchar.readSideInScan.enabled`.
 */
class CharVarcharBatchScanNormalizationSuite extends QueryTest with SharedSparkSession
  with AdaptiveSparkPlanHelper {

  // The read-side defaults and the in-memory DSv2 catalog are pinned, as the assertions depend on
  // them.
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.READ_SIDE_CHAR_PADDING.key, "true")
    .set(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "false")
    .set(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key, "false")
    .set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

  private val scanOn = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true"
  private val scanOff = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false"

  // Stores raw values, which the write does not pad, and reads them through a table that declares
  // CHAR and VARCHAR columns.
  private def withRawTable(f: => Unit): Unit = {
    withTable("testcat.t") {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql("CREATE TABLE testcat.t (id INT, c CHAR(5), v VARCHAR(3)) USING foo")
        sql("INSERT INTO testcat.t VALUES (1, 'ab', 'ab'), (2, 'a', 'abc  '), (3, 'abcde', 'x')")
      }
      f
    }
  }

  private def batchScanOf(df: DataFrame): BatchScanExec = {
    // sparkPlan rather than executedPlan: AQE wraps the latter, hiding the scan from collectFirst.
    df.queryExecution.sparkPlan.collectFirst { case s: BatchScanExec => s }
      .getOrElse(fail(s"no batch scan in:\n${df.queryExecution.sparkPlan}"))
  }

  test("the batch scan pads CHAR values, and no projection is inserted above it") {
    withSQLConf(scanOn) {
      withRawTable {
        val df = sql("SELECT id, c FROM testcat.t ORDER BY id")
        checkAnswer(df, Seq(Row(1, "ab   "), Row(2, "a    "), Row(3, "abcde")))
        assert(batchScanOf(df).charVarcharReadNormalization.isDefined)
      }
    }
  }

  test("the batch scan normalizes the same values as the projection does") {
    withRawTable {
      val queries = Seq(
        "SELECT c FROM testcat.t ORDER BY id",
        "SELECT v FROM testcat.t ORDER BY id",
        "SELECT id FROM testcat.t WHERE c = 'a'",
        "SELECT id FROM testcat.t WHERE c = 'ab   '",
        "SELECT id FROM testcat.t WHERE v = 'abc'",
        "SELECT c, count(*) FROM testcat.t GROUP BY c ORDER BY c",
        "SELECT id FROM testcat.t ORDER BY c LIMIT 1",
        "SELECT t1.id, t2.id FROM testcat.t t1 JOIN testcat.t t2 ON t1.c = t2.c ORDER BY 1, 2")
      queries.foreach { query =>
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        withSQLConf(scanOn) {
          checkAnswer(sql(query), expected)
        }
      }
    }
  }

  test("a filter on a normalized CHAR column stays above the scan") {
    withSQLConf(scanOn) {
      withRawTable {
        // The source compares raw values, which the padded literal does not equal, so the source
        // must not get the filter.
        val df = sql("SELECT id FROM testcat.t WHERE c = 'a   '")
        checkAnswer(df, Row(2))
        val scan = batchScanOf(df)
        assert(scan.charVarcharReadNormalization.isDefined)
        assert(df.queryExecution.sparkPlan.collectFirst { case f: FilterExec => f }.isDefined)
        scan.scan match {
          case s: InMemoryBaseTable#InMemoryBatchScan =>
            assert(s.pushedFilters.isEmpty, s.pushedFilters.mkString(", "))
          case other => fail(s"unexpected scan $other")
        }
      }
    }
  }

  test("a file scan prunes raw partitions even when it cannot push a CHAR comparison") {
    withSQLConf(scanOn, SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempPath { dir =>
        sql("SELECT * FROM VALUES ('a', 7), ('b', 7), ('a', 8) AS t(c, p)")
          .write.partitionBy("p").parquet(dir.getCanonicalPath)
        // Declare the raw file column as CHAR, as a catalog table does in its field metadata.
        val schema = CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(
          StructType.fromDDL("c CHAR(5), p INT"))
        val df = spark.read.schema(schema).parquet(dir.getCanonicalPath)
          .filter("p = 7 AND c = 'a'")
        checkAnswer(df.select("c", "p"), Row("a    ", 7))
        val scan = batchScanOf(df)
        assert(scan.charVarcharReadNormalization.isDefined)
        val partitionFilters = scan.scan.asInstanceOf[FileScan].partitionFilters
        assert(partitionFilters.exists {
          case EqualTo(a: AttributeReference, Literal(7, _)) => a.name == "p"
          case _ => false
        }, partitionFilters)
      }
    }
  }

  test("a cached table is read from the cache, with the same values, under either setting") {
    Seq(scanOff, scanOn).foreach { flag =>
      withSQLConf(flag) {
        withRawTable {
          sql("CACHE TABLE testcat.t")
          try {
            val df = sql("SELECT c FROM testcat.t ORDER BY id")
            checkAnswer(df, Seq(Row("ab   "), Row("a    "), Row("abcde")))
            val plan = df.queryExecution.executedPlan
            assert(collectFirst(plan) { case s: InMemoryTableScanExec => s }.isDefined,
              s"$flag did not read the cache:\n$plan")
          } finally {
            sql("UNCACHE TABLE IF EXISTS testcat.t")
          }
        }
      }
    }
  }

  test("a write under one setting invalidates the cache entry that the other setting built") {
    Seq((scanOff, scanOn), (scanOn, scanOff)).foreach { case (cacheFlag, writeFlag) =>
      withRawTable {
        withSQLConf(cacheFlag) {
          sql("CACHE TABLE testcat.t")
        }
        try {
          withSQLConf(writeFlag) {
            sql("INSERT INTO testcat.t VALUES (4, 'x', 'y')")
          }
          withSQLConf(cacheFlag) {
            checkAnswer(sql("SELECT id FROM testcat.t ORDER BY id"),
              Seq(Row(1), Row(2), Row(3), Row(4)))
          }
        } finally {
          sql("UNCACHE TABLE IF EXISTS testcat.t")
        }
      }
    }
  }

  test("a temp view over the table keeps the values the scan normalizes") {
    withRawTable {
      withTempView("tv") {
        val expected = Seq(Row(1, "ab   "), Row(2, "a    "), Row(3, "abcde"))
        withSQLConf(scanOn) {
          spark.table("testcat.t").select("id", "c").createOrReplaceTempView("tv")
          checkAnswer(sql("SELECT id, c FROM tv ORDER BY id"), expected)
          checkAnswer(sql("SELECT id FROM tv WHERE c = 'a    '"), Row(2))
        }
        // The same view read with another setting at hand.
        withSQLConf(scanOff) {
          checkAnswer(sql("SELECT id, c FROM tv ORDER BY id"), expected)
        }
      }
    }
  }

  test("a V1 fallback scan returns the normalized values") {
    val format = classOf[CharVarcharV1ScanTableProvider].getName
    Seq(scanOff, scanOn).foreach { flag =>
      withSQLConf(flag) {
        val df = spark.read.format(format).load()
        checkAnswer(df.select("id", "c").orderBy("id"),
          Seq(Row(1, "ab   "), Row(2, "a    "), Row(3, "abcde")))
        // The source holds the raw value 'a', which a padded literal does not equal.
        checkAnswer(df.filter("c = 'a    '").select("id"), Row(2))
        checkAnswer(df.filter("c = 'a'").select("id"), Row(2))
        assert(df.queryExecution.executedPlan.collectFirst {
          case s: RowDataSourceScanExec => s
        }.isDefined)
      }
    }
  }

  test("a scan that only reads columnar batches returns the normalized values") {
    val format = classOf[CharVarcharColumnarTableProvider].getName
    Seq(scanOff, scanOn).foreach { flag =>
      withSQLConf(flag) {
        val df = spark.read.format(format).load()
        checkAnswer(df.select("id", "c").orderBy("id"),
          Seq(Row(1, "ab   "), Row(2, "a    "), Row(3, "abcde")))
        checkAnswer(df.filter("c = 'a    '").select("id"), Row(2))
      }
    }
  }

  // Whether a failure, or one of its causes, is the length check of a VARCHAR value.
  private def failsLengthCheck(df: => DataFrame): Boolean = {
    val e = intercept[Exception](df.collect())
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists {
      case t: SparkThrowable => t.getCondition == "EXCEED_LIMIT_LENGTH"
      case _ => false
    }
  }

  // A row with an overlong VARCHAR value, which only a filter on another column discards.
  private def withOverlongTable(f: => Unit): Unit = {
    withTable("testcat.s") {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        sql("CREATE TABLE testcat.s (id INT, v VARCHAR(3), w VARCHAR(3)) USING foo")
        sql("INSERT INTO testcat.s VALUES (1, 'ab', 'ab'), (2, 'abcdef', 'abcdef')")
      }
      f
    }
  }

  test("under standard semantics, a filter on another column drops a row before the check") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withOverlongTable {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            checkAnswer(sql("SELECT v FROM testcat.s WHERE id = 1"), Row("ab"))
            // A filter on the checked column itself still checks every row.
            assert(failsLengthCheck(sql("SELECT id FROM testcat.s WHERE v = 'ab'")), flag)
          }
        }
        withSQLConf(scanOn) {
          val scan = batchScanOf(sql("SELECT v FROM testcat.s WHERE id = 1"))
          assert(scan.preNormalizationFilters.nonEmpty)
        }
      }
    }
  }

  test("under standard semantics, a filter that can fail does not move before the check") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true", scanOn) {
      withTable("testcat.o") {
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
          sql("CREATE TABLE testcat.o (id INT, v VARCHAR(3)) USING foo")
          sql(s"INSERT INTO testcat.o VALUES (${Int.MaxValue}, 'abcdef'), (1, 'ab')")
        }
        // The addition overflows for the first row under ANSI, so it must not run before the
        // check of the VARCHAR value, which the filter on that column written before it does not
        // let it skip. The inferred IsNotNull filters cannot fail.
        val df = sql("SELECT id FROM testcat.o WHERE v = 'ab' AND id + 1 > 0")
        assert(!batchScanOf(df).preNormalizationFilters.exists(_.exists(_.isInstanceOf[Add])))
        assert(failsLengthCheck(df))
        // Unconditional filters on the other columns still run first.
        val first = sql("SELECT v FROM testcat.o WHERE id = 1 AND v = 'ab'")
        assert(batchScanOf(first).preNormalizationFilters.nonEmpty)
        checkAnswer(first, Row("ab"))
      }
    }
  }

  test("under standard semantics, the scan does not check a column that the query does not read") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withOverlongTable {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            checkAnswer(sql("SELECT id FROM testcat.s ORDER BY id"), Seq(Row(1), Row(2)))
            assert(failsLengthCheck(sql("SELECT id, v FROM testcat.s")), flag)
          }
        }
      }
    }
  }

  // The scan takes the declared type of a column from the output of its relation, not from the
  // schema it reports, which a source may build without it.
  test("a scan that reports plain STRING for CHAR columns returns the padded values") {
    val format = classOf[CharVarcharBareStringTableProvider].getName
    Seq(scanOff, scanOn).foreach { flag =>
      withSQLConf(flag) {
        def df: DataFrame = spark.read.format(format).load()
        checkAnswer(df.select("id", "c").orderBy("id"),
          Seq(Row(1, "ab   "), Row(2, "a    "), Row(3, "abcde")))
        // The projection lists the columns in another order than the table does.
        checkAnswer(df.select("c", "id").orderBy("id"),
          Seq(Row("ab   ", 1), Row("a    ", 2), Row("abcde", 3)))
        checkAnswer(df.filter("c = 'a    '").select("id"), Row(2))
      }
    }
    withSQLConf(scanOn) {
      val scan = batchScanOf(spark.read.format(format).load().select("c", "id"))
      val ordinal = scan.output.indexWhere(_.name == "c")
      assert(CharVarcharUtils.getRawType(scan.output(ordinal).metadata).isEmpty,
        "the scan output must have lost the declared type")
      assert(scan.charVarcharReadNormalization.map(_.columns.map(_.ordinal)) ==
        Some(Seq(ordinal)))
    }
  }

  Seq(
    ("a V1 fallback scan", classOf[CharVarcharV1ScanTableProvider].getName),
    ("a scan that only reads columnar batches", classOf[CharVarcharColumnarTableProvider].getName),
    ("a local scan", classOf[CharVarcharLocalScanTableProvider].getName)
  ).foreach { case (name, format) =>
    test(s"under standard semantics, $name checks only the rows and columns that are read") {
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            def df: DataFrame = spark.read.format(format).load()
            checkAnswer(df.filter("id = 1").select("v"), Row("ab"))
            // The column that the query does not read holds an overlong value.
            checkAnswer(df.select("id").orderBy("id"), Seq(Row(1), Row(2), Row(3)))
            assert(failsLengthCheck(df.select("id", "v")), flag)
          }
        }
      }
    }
  }

  test("a V1 fallback scan with filters canonicalizes the same under different exprIds") {
    val relation = new CharVarcharV1Relation(spark.sqlContext, CharVarcharRawData.schema)
    def newScan(): RowDataSourceScanExec = {
      val id = AttributeReference("id", IntegerType)()
      val c = AttributeReference("c", StringType)()
      RowDataSourceScanExec(Seq(id, c), CharVarcharRawData.schema, Set.empty, Set.empty,
        PushedDownOperators(None, None, None, None, Seq.empty, Seq.empty, Seq.empty, None),
        sparkContext.emptyRDD, relation, None, None, None, Seq(EqualTo(id, Literal(1))))
    }
    val (first, second) = (newScan(), newScan())
    assert(first.output != second.output)
    assert(first.canonicalized == second.canonicalized)
  }

  test("an inferred filter over a normalized column is not kept") {
    val format = classOf[CharVarcharInferredFilterTableProvider].getName
    def inferredNames(flag: (String, String)): Set[String] = withSQLConf(flag) {
      val plan = spark.read.format(format).load().filter("id > 0").queryExecution.optimizedPlan
      plan.collectFirst { case r: DataSourceV2ScanRelation => r }
        .getOrElse(fail(s"no scan relation in:\n$plan"))
        .inferredFilters.flatMap(_.references.map(_.name)).toSet
    }
    // The source infers that both columns are not null.
    assert(inferredNames(scanOff) == Set("id", "c"))
    assert(inferredNames(scanOn) == Set("id"))
  }

  test("a key layout over a normalized column is not planned into the scan") {
    withTable("testcat.p") {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql("CREATE TABLE testcat.p (id INT, c CHAR(5)) USING foo PARTITIONED BY (c)")
        sql("INSERT INTO testcat.p VALUES (1, 'ab'), (2, 'a'), (3, 'abcde')")
      }
      withSQLConf(scanOff) {
        assert(batchScanOf(sql("SELECT id, c FROM testcat.p")).keyGroupedPartitioning.isDefined)
      }
      withSQLConf(scanOn) {
        val df = sql("SELECT id, c FROM testcat.p")
        assert(batchScanOf(df).keyGroupedPartitioning.isEmpty)
        checkAnswer(df.orderBy("id"), Seq(Row(1, "ab   "), Row(2, "a    "), Row(3, "abcde")))
      }
    }
  }

  // The read mode of a relation comes from the session at analysis. A relation that an earlier
  // read recorded a mode on must not hand it to a later read that analyzes under other settings,
  // which here turns off the padding. Standard semantics would also tell, but reading a cached
  // table under it fails on the schema refresh whichever way the scan reads.
  private val noPadding = SQLConf.READ_SIDE_CHAR_PADDING.key -> "false"

  test("a fresh read of a cached table follows the current settings, not the cached read mode") {
    withRawTable {
      withSQLConf(scanOn) {
        sql("CACHE TABLE testcat.t")
      }
      try {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag, noPadding) {
            checkAnswer(sql("SELECT c FROM testcat.t ORDER BY id"),
              Seq(Row("ab"), Row("a"), Row("abcde")))
          }
        }
      } finally {
        sql("UNCACHE TABLE IF EXISTS testcat.t")
      }
    }
  }

  test("a read next to a view of the table follows the current settings, not the view's mode") {
    withRawTable {
      withTempView("tv") {
        withSQLConf(scanOn) {
          spark.table("testcat.t").createOrReplaceTempView("tv")
        }
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag, noPadding) {
            // The view keeps the mode it was analyzed with, so its CHAR values stay padded. The
            // plain read of the same table in the query does not share it.
            checkAnswer(
              sql("SELECT tv.c, t.c FROM tv JOIN testcat.t t ON tv.id = t.id ORDER BY tv.id"),
              Seq(Row("ab   ", "ab"), Row("a    ", "a"), Row("abcde", "abcde")))
          }
        }
      }
    }
  }

  test("the scan does not normalize without a CHAR or VARCHAR read mode") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
      withRawTable {
        val df = sql("SELECT c FROM testcat.t ORDER BY id")
        checkAnswer(df, Seq(Row("ab"), Row("a"), Row("abcde")))
        assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
      }
    }
  }

  private def offeredFilters(df: DataFrame): Seq[String] = {
    batchScanOf(df).scan.asInstanceOf[CharVarcharFilterScan].offered
  }

  private def filterSource(mode: String): DataFrame = {
    spark.read.format(classOf[CharVarcharFilterTableProvider].getName)
      .option("mode", mode).load()
  }

  private def hasFilterExec(df: DataFrame): Boolean = {
    df.queryExecution.sparkPlan.collectFirst { case f: FilterExec => f }.isDefined
  }

  private def offeredPadding(offered: Seq[String]): Boolean = {
    offered.exists(_.contains(CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING))
  }

  test("a CHAR predicate that the source supports is pushed, with the rows of the other setting") {
    Seq("c = 'a'", "c = 'ab   '", "c = 'abcde'", "c IS NOT NULL", "c <> 'a'", "c = 'abcdefg'",
        "c IN ('a', 'abcde')", "c = 'a' OR c = 'ab'", "c = 'a' AND id > 1").foreach { cond =>
      val expected = withSQLConf(scanOff) {
        filterSource("v2").filter(cond).select("id").collect().toSeq
      }
      withSQLConf(scanOn) {
        val df = filterSource("v2").filter(cond).select("id")
        val offered = offeredFilters(df)
        checkAnswer(df, expected)
        if (cond == "c = 'a'") {
          // The source evaluated the padding on the raw values, and Spark kept no filter.
          assert(offeredPadding(offered), offered.mkString(", "))
          assert(!hasFilterExec(df), df.queryExecution.sparkPlan.toString)
          assert(expected == Seq(Row(2)))
        }
      }
    }
  }

  test("a CHAR predicate that the source rejects stays above the scan, unchanged") {
    Seq("c = 'a'", "c IN ('a', 'abcde')").foreach { cond =>
      val expected = withSQLConf(scanOff) {
        filterSource("v2reject").filter(cond).select("id").collect().toSeq
      }
      withSQLConf(scanOn) {
        val df = filterSource("v2reject").filter(cond).select("id")
        val offered = offeredFilters(df)
        assert(offeredPadding(offered), offered.mkString(", "))
        checkAnswer(df, expected)
        // The filter above the scan is the one of the query, over the normalized column.
        val filters = df.queryExecution.sparkPlan.collect { case f: FilterExec => f.condition }
        assert(filters.nonEmpty)
        filters.foreach { condition =>
          assert(!condition.exists(_.isInstanceOf[StaticInvoke]), condition.toString)
        }
        if (cond == "c = 'a'") {
          assert(filters.exists(_.exists {
            case Literal(v: UTF8String, _) => v.toString == "a    "
            case _ => false
          }), filters.toString)
        }
      }
    }
  }

  test("under standard semantics, no CHAR or VARCHAR predicate is pushed") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      Seq("c = 'a'", "c IS NOT NULL", "v = 'ab'").foreach { cond =>
        val expected = withSQLConf(scanOff) {
          filterSource("v2").filter(cond).select("id").collect().toSeq
        }
        withSQLConf(scanOn) {
          val df = filterSource("v2").filter(cond).select("id")
          assert(offeredFilters(df).isEmpty, cond)
          checkAnswer(df, expected)
          assert(hasFilterExec(df))
        }
      }
    }
  }

  test("a partially pushed CHAR predicate is rechecked on normalized values") {
    withSQLConf(scanOn) {
      val df = filterSource("partial").filter("c = 'a'").select("id")
      assert(offeredPadding(offeredFilters(df)))
      val filter = df.queryExecution.sparkPlan.collectFirst { case f: FilterExec => f.condition }
        .getOrElse(fail(s"missing residual in ${df.queryExecution.sparkPlan}"))
      assert(filter.exists(_.isInstanceOf[EqualTo]) && !filter.exists(_.isInstanceOf[StaticInvoke]))
      val scan = df.queryExecution.optimizedPlan.collectFirst {
        case r: DataSourceV2ScanRelation => r
      }.get
      assert(!scan.pushedFilters.exists(_.isInstanceOf[EqualTo]), scan.pushedFilters)
      // The source prunes NULLs but returns nonmatching, non-null rows too.
      checkAnswer(df, Row(2))
    }
  }

  test("a rejected CHAR predicate still guards the next conjunct on an aliased table") {
    Seq(scanOff, scanOn).foreach { flag =>
      withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true") {
        val df = filterSource("v2reject").as("t")
          .filter("t.c = 'a' AND 1 / (t.id - 1) > 0").select("id")
        checkAnswer(df, Row(2))
      }
    }
  }

  test("a VARCHAR predicate is not given the padding of a CHAR column") {
    withSQLConf(scanOn) {
      val df = filterSource("v2").filter("v = 'ab'").select("id")
      val offered = offeredFilters(df)
      assert(!offeredPadding(offered), offered.mkString(", "))
      checkAnswer(df, Row(1))
    }
  }

  test("a predicate on a CHAR field of a struct is not pushed") {
    val cond = "s.f = 'a'"
    val expected = withSQLConf(scanOff) {
      filterSource("v2").filter(cond).select("id").collect().toSeq
    }
    withSQLConf(scanOn) {
      val df = filterSource("v2").filter(cond).select("id")
      assert(offeredFilters(df).isEmpty)
      checkAnswer(df, expected)
      assert(hasFilterExec(df))
    }
  }

  test("a source that takes V1 filters does not get a CHAR predicate") {
    val expected = withSQLConf(scanOff) {
      filterSource("v1").filter("c = 'a'").select("id").collect().toSeq
    }
    withSQLConf(scanOn) {
      val df = filterSource("v1").filter("c = 'a'").select("id")
      assert(offeredFilters(df).isEmpty)
      checkAnswer(df, expected)
      assert(hasFilterExec(df))
    }
    assert(expected == Seq(Row(2)))
  }
}

/** The table of the sources below: raw CHAR values, which the sources do not pad. */
object CharVarcharRawData {
  val schema: StructType = new StructType().add("id", "int").add("c", CharType(5))
    .add("v", VarcharType(3))
  // Only the VARCHAR value of row 2 is overlong.
  val rows: Seq[Row] = Seq(Row(1, "ab", "ab"), Row(2, "a", "abcdef"), Row(3, "abcde", "x"))
}

/** A source that the planner reads through a V1 relation, as a JDBC table is read. */
class CharVarcharV1ScanTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = new CharVarcharV1ScanTable
}

class CharVarcharV1ScanTable extends Table with SupportsRead {
  override def name(): String = "char-varchar-v1-scan"

  override def schema(): StructType = CharVarcharRawData.schema

  override def capabilities(): java.util.Set[TableCapability] = {
    java.util.EnumSet.of(TableCapability.BATCH_READ)
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new ScanBuilder with SupportsPushDownRequiredColumns {
      private var requiredSchema: StructType = CharVarcharRawData.schema

      override def pruneColumns(requiredSchema: StructType): Unit = {
        this.requiredSchema = requiredSchema
      }

      override def build(): Scan = {
        // The relation reports STRING for a CHAR or VARCHAR column, with the declared type in the
        // field metadata, so its rows are not checked as they are converted.
        val required = CharVarcharUtils.replaceCharVarcharWithStringInSchema(requiredSchema)
        new V1Scan {
          override def readSchema(): StructType = required

          override def toV1TableScan[T <: BaseRelation with TableScan](context: SQLContext): T = {
            new CharVarcharV1Relation(context, required).asInstanceOf[T]
          }
        }
      }
    }
  }
}

class CharVarcharV1Relation(context: SQLContext, requiredSchema: StructType)
  extends BaseRelation with TableScan {
  override def sqlContext: SQLContext = context

  override def schema: StructType = requiredSchema

  // A JDBC relation returns catalyst rows as they are, which are not checked or converted.
  override def needConversion: Boolean = false

  override def buildScan(): RDD[Row] = {
    val ordinals = requiredSchema.map(field => CharVarcharRawData.schema.fieldIndex(field.name))
    val rows = CharVarcharRawData.rows.map { row =>
      InternalRow.fromSeq(ordinals.map(row.get).map {
        case s: String => UTF8String.fromString(s)
        case other => other
      })
    }
    SparkSession.active.sparkContext.makeRDD(rows).asInstanceOf[RDD[Row]]
  }
}

/** A source whose readers only return columnar batches. */
class CharVarcharColumnarTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = new CharVarcharColumnarTable
}

class CharVarcharColumnarTable extends Table with SupportsRead {
  override def name(): String = "char-varchar-columnar"

  override def schema(): StructType = CharVarcharRawData.schema

  override def capabilities(): java.util.Set[TableCapability] = {
    java.util.EnumSet.of(TableCapability.BATCH_READ)
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new ScanBuilder {
      override def build(): Scan = new CharVarcharColumnarScan
    }
  }
}

class CharVarcharColumnarScan extends Scan with Batch {
  override def readSchema(): StructType = CharVarcharRawData.schema

  override def toBatch: Batch = this

  override def columnarSupportMode(): Scan.ColumnarSupportMode = {
    Scan.ColumnarSupportMode.SUPPORTED
  }

  override def planInputPartitions(): Array[InputPartition] = Array(new InputPartition {})

  override def createReaderFactory(): PartitionReaderFactory = new PartitionReaderFactory {
    override def supportColumnarReads(partition: InputPartition): Boolean = true

    override def createReader(partition: InputPartition): PartitionReader[
        InternalRow] = {
      throw new UnsupportedOperationException("Only columnar reads are supported")
    }

    override def createColumnarReader(partition: InputPartition): PartitionReader[ColumnarBatch] =
      new PartitionReader[ColumnarBatch] {
        private var done = false

        override def next(): Boolean = {
          val more = !done
          done = true
          more
        }

        override def get(): ColumnarBatch = {
          val rows = CharVarcharRawData.rows
          val ids = new OnHeapColumnVector(rows.length, IntegerType)
          val cs = new OnHeapColumnVector(rows.length, StringType)
          val vs = new OnHeapColumnVector(rows.length, StringType)
          rows.zipWithIndex.foreach { case (row, i) =>
            ids.putInt(i, row.getInt(0))
            cs.putByteArray(i, UTF8String.fromString(row.getString(1)).getBytes)
            vs.putByteArray(i, UTF8String.fromString(row.getString(2)).getBytes)
          }
          new ColumnarBatch(Array[ColumnVector](ids, cs, vs), rows.length)
        }

        override def close(): Unit = {}
      }
  }
}

/**
 * A source whose scan reports plain STRING for the CHAR and VARCHAR columns it returns, with no
 * declared type in the field metadata, as a source does that builds its read schema itself. The
 * table declares the types, which only the output of its relation carries.
 */
class CharVarcharBareStringTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = {
    new CharVarcharBareStringTable
  }
}

class CharVarcharBareStringTable extends Table with SupportsRead {
  override def name(): String = "char-varchar-bare-string"

  override def schema(): StructType = CharVarcharRawData.schema

  override def capabilities(): java.util.Set[TableCapability] = {
    java.util.EnumSet.of(TableCapability.BATCH_READ)
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new ScanBuilder with SupportsPushDownRequiredColumns {
      private var requiredSchema: StructType = CharVarcharRawData.schema

      override def pruneColumns(requiredSchema: StructType): Unit = {
        this.requiredSchema = requiredSchema
      }

      override def build(): Scan = {
        val required = StructType(
          CharVarcharUtils.replaceCharVarcharWithStringInSchema(requiredSchema)
            .map(_.copy(metadata = Metadata.empty)))
        new CharVarcharBareStringScan(required)
      }
    }
  }
}

class CharVarcharBareStringScan(required: StructType) extends Scan with Batch {
  override def readSchema(): StructType = required

  override def toBatch: Batch = this

  override def planInputPartitions(): Array[InputPartition] = Array(new InputPartition {})

  override def createReaderFactory(): PartitionReaderFactory = {
    // The ordinals, not the scan, go to the factory, which is serialized, unlike the scan.
    val ordinals = required.map(field => CharVarcharRawData.schema.fieldIndex(field.name))
    new CharVarcharBareStringReaderFactory(ordinals)
  }
}

/** Returns the raw values of the columns at `ordinals` of the table: it does not pad or check. */
class CharVarcharBareStringReaderFactory(ordinals: Seq[Int]) extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val rows = CharVarcharRawData.rows.iterator.map { row =>
      InternalRow.fromSeq(ordinals.map(row.get).map {
        case s: String => UTF8String.fromString(s)
        case other => other
      })
    }
    new PartitionReader[InternalRow] {
      override def next(): Boolean = rows.hasNext

      override def get(): InternalRow = rows.next()

      override def close(): Unit = {}
    }
  }
}

/** A source whose scan holds its rows in memory, as a LocalScan does. */
class CharVarcharLocalScanTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = new CharVarcharLocalScanTable
}

class CharVarcharLocalScanTable extends Table with SupportsRead {
  override def name(): String = "char-varchar-local-scan"

  override def schema(): StructType = CharVarcharRawData.schema

  override def capabilities(): java.util.Set[TableCapability] = {
    java.util.EnumSet.of(TableCapability.BATCH_READ)
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new ScanBuilder {
      override def build(): Scan = new LocalScan {
        override def readSchema(): StructType = CharVarcharRawData.schema

        override def rows(): Array[InternalRow] = CharVarcharRawData.rows.map { row =>
          InternalRow(row.getInt(0), UTF8String.fromString(row.getString(1)),
            UTF8String.fromString(row.getString(2)))
        }.toArray
      }
    }
  }
}

/** A source whose scan builder infers that every column is not null, from any pushed filter. */
class CharVarcharInferredFilterTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = new CharVarcharColumnarTable {
    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
      new ScanBuilder with SupportsPushDownCatalystFilters {
        override def pushFilters(filters: Seq[Expression]): Seq[Expression] = filters

        override def inferredFilters: Seq[Expression] = Seq(
          IsNotNull(AttributeReference("id", IntegerType)()),
          IsNotNull(AttributeReference("c", StringType)()))

        override def pushedFilters: Array[Predicate] = Array.empty

        override def build(): Scan = new CharVarcharColumnarScan
      }
    }
  }
}

/** The table of the V2 filter sources: raw CHAR values, with a CHAR field in a struct. */
object CharVarcharFilterData {
  val schema: StructType = new StructType().add("id", "int").add("c", CharType(5))
    .add("v", VarcharType(3)).add("s", new StructType().add("f", CharType(5)))

  private def u(s: String): UTF8String = UTF8String.fromString(s)

  val rows: Seq[InternalRow] = Seq(
    InternalRow(1, u("ab"), u("ab"), InternalRow(u("ab"))),
    InternalRow(2, u("a"), u("abc"), InternalRow(u("a"))),
    InternalRow(3, u("abcde"), u("x"), InternalRow(u("abcde"))),
    InternalRow(4, null, null, null))
}

/** A condition that a source evaluates on the raw rows. */
sealed trait CharVarcharFilterCondition extends Serializable
case object CharIsNotNull extends CharVarcharFilterCondition
case class CharPaddedEquals(length: Int, value: String) extends CharVarcharFilterCondition

/**
 * A source of raw CHAR values whose scan builder takes the filters as the option `mode` says:
 * `v2` takes V2 predicates and evaluates `CHAR_READ_SIDE_PADDING(c, n, ' ') = value` and
 * `c IS NOT NULL`, `partial` uses the equality only to prune NULLs, `v2reject` rejects the
 * padding, and `v1` takes V1 filters, which it rejects.
 */
class CharVarcharFilterTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = {
    new CharVarcharFilterTable(options.getOrDefault("mode", "v2"))
  }
}

class CharVarcharFilterTable(mode: String) extends Table with SupportsRead {
  override def name(): String = "char-varchar-filter"

  override def schema(): StructType = CharVarcharFilterData.schema

  override def capabilities(): java.util.Set[TableCapability] = {
    java.util.EnumSet.of(TableCapability.BATCH_READ)
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = mode match {
    case "v1" => new ScanBuilder with SupportsPushDownFilters {
      private var offered = Seq.empty[String]

      override def pushFilters(filters: Array[sources.Filter]): Array[sources.Filter] = {
        offered = filters.toSeq.map(_.toString)
        filters
      }

      override def pushedFilters(): Array[sources.Filter] = Array.empty

      override def build(): Scan = new CharVarcharFilterScan(offered, Seq.empty)
    }
    case _ => new ScanBuilder with SupportsPushDownV2Filters {
      private var pushed = Array.empty[Predicate]
      private var conditions = Seq.empty[CharVarcharFilterCondition]
      private var offered = Seq.empty[String]

      override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
        offered = predicates.toSeq.map(_.toString)
        val (accepted, rejected) = predicates.partition(toCondition(_).isDefined)
        pushed = accepted
        conditions = accepted.toSeq.flatMap(toCondition).map {
          case _: CharPaddedEquals if mode == "partial" => CharIsNotNull
          case other => other
        }
        if (mode == "partial") rejected ++ accepted.filter(_.name() == "=") else rejected
      }

      override def pushedPredicates(): Array[Predicate] = pushed

      override def build(): Scan = new CharVarcharFilterScan(offered, conditions)

      private def toCondition(p: Predicate): Option[CharVarcharFilterCondition] = {
        (p.name(), p.children().toSeq) match {
          case ("=", Seq(g: GeneralScalarExpression, v: LiteralValue[_]))
              if mode != "v2reject" && g.name() == CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING =>
            g.children().toSeq match {
              case Seq(r: NamedReference, LiteralValue(n: Int, _), _)
                  if r.fieldNames().toSeq == Seq("c") =>
                Some(CharPaddedEquals(n, v.value.toString))
              case _ => None
            }
          case ("IS_NOT_NULL", Seq(r: NamedReference)) if r.fieldNames().toSeq == Seq("c") =>
            Some(CharIsNotNull)
          case _ => None
        }
      }
    }
  }
}

class CharVarcharFilterScan(val offered: Seq[String], conditions: Seq[CharVarcharFilterCondition])
  extends Scan with Batch {
  // The scan reports STRING with the declared type in the metadata, as the V1 source above does.
  override def readSchema(): StructType = {
    CharVarcharUtils.replaceCharVarcharWithStringInSchema(CharVarcharFilterData.schema)
  }

  override def toBatch: Batch = this

  override def planInputPartitions(): Array[InputPartition] = Array(new InputPartition {})

  override def createReaderFactory(): PartitionReaderFactory = {
    new CharVarcharFilterReaderFactory(conditions)
  }
}

/** Returns the raw rows that satisfy the conditions, which it evaluates on the raw values. */
class CharVarcharFilterReaderFactory(conditions: Seq[CharVarcharFilterCondition])
  extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val rows = CharVarcharFilterData.rows.iterator.filter { row =>
      conditions.forall {
        case CharIsNotNull => !row.isNullAt(1)
        case CharPaddedEquals(length, value) =>
          !row.isNullAt(1) &&
            CharVarcharCodegenUtils.readSidePadding(row.getUTF8String(1), length).toString == value
      }
    }
    new PartitionReader[InternalRow] {
      override def next(): Boolean = rows.hasNext

      override def get(): InternalRow = rows.next()

      override def close(): Unit = {}
    }
  }
}
