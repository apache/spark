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
import org.apache.spark.sql.catalyst.util.{CharVarcharCodegenUtils, CharVarcharUtils, GenericArrayData}
import org.apache.spark.sql.connector.catalog.{InMemoryBaseTable, InMemoryTableCatalog, SupportsRead, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.{Expressions, GeneralScalarExpression, LiteralValue, NamedReference, Transform}
import org.apache.spark.sql.connector.expressions.filter.{PartitionPredicate, Predicate}
import org.apache.spark.sql.connector.read.{Batch, InputPartition, LocalScan, PartitionReader, PartitionReaderFactory, Scan, ScanBuilder, SupportsPushDownFilters, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters, V1Scan}
import org.apache.spark.sql.execution.{ExtendedMode, FilterExec, LocalTableScanExec, RowDataSourceScanExec}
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

  test("a V1 fallback encodes external Rows after first-class CHAR is disabled") {
    val format = classOf[CharVarcharExternalRowTableProvider].getName
    for (flag <- Seq(scanOff, scanOn); reportChar <- Seq(false, true)) {
      withSQLConf(flag, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
        val query = withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
          val df = spark.read.format(format)
            .option("readType", if (reportChar) "CHAR(3)" else "STRING").load()
          assert(df.schema("c").dataType === CharType(3))
          val projected = df.selectExpr("hex(c)")
          projected.queryExecution.assertAnalyzed()
          projected
        }
        withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
          val scan = query.queryExecution.sparkPlan.collectFirst {
            case s: RowDataSourceScanExec => s
          }.get
          assert(scan.relation.needConversion)
          val readType = if (reportChar) CharType(3) else StringType
          assert(scan.relation.schema("c").dataType === readType)
          assert(scan.output.map(_.dataType) === Seq(CharType(3)))
          checkAnswer(query, Seq(Row("616263"), Row("782020")))
        }
      }
    }
  }

  test("a V1 fallback retains its analyzed external Row encoder with or without padding") {
    val format = classOf[CharVarcharExternalRowTableProvider].getName
    val preserve = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key
    for {
      flag <- Seq(scanOff, scanOn)
      padding <- Seq(false, true)
      (declareChar, firstClass) <- Seq((true, false), (true, true), (false, true))
      prune <- Seq(false, true)
      reportChar <- Seq(false, true)
    } {
      withSQLConf(flag,
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> padding.toString,
          preserve -> firstClass.toString) {
        val df = spark.read.format(format).option("prune", prune)
          .option("declaredType", if (declareChar) "CHAR(3)" else "STRING")
          .option("readType", if (reportChar) "CHAR(3)" else "STRING").load()
        val expectedType = if (firstClass && declareChar) CharType(3) else StringType
        assert(df.schema("c").dataType == expectedType)
        val query = df.selectExpr("octet_length(c)")
        query.queryExecution.assertAnalyzed()
        // Without pruning the encoder takes the relation's type. With pruning it takes the
        // reported type, in the analyzed representation. Only a CHAR encoder trims "abc ";
        // either that encoder or read-side padding pads "x".
        val charEncoder = firstClass && (if (prune) reportChar else declareChar)
        withSQLConf(preserve -> (!firstClass).toString) {
          checkAnswer(query, Seq(Row(if (charEncoder) 3 else 4),
            Row(if (charEncoder || (declareChar && padding)) 3 else 1)))
        }
      }
    }
  }

  test("partition pruning respects the analyzed CHAR encoder of a V1 fallback") {
    val preserve = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key
    // Use the unpruned projection as the reference for the two scan-owned reads.
    for {
      firstClass <- Seq(true, false)
      (flag, prune) <- Seq((scanOff, false), (scanOn, false), (scanOn, true))
    } {
      val query = withSQLConf(flag, preserve -> firstClass.toString) {
        val df = spark.read.format(classOf[CharVarcharPartitionedRowTableProvider].getName)
          .option("prunePartitions", prune).load()
          .filter("id > 0 AND octet_length(c) = 3").select("id")
        df.queryExecution.assertAnalyzed()
        df
      }
      withSQLConf(preserve -> (!firstClass).toString) {
        // The CHAR(3) encoder trims "abc " before the scan pads it. A STRING encoder does not.
        checkAnswer(query, if (firstClass) Seq(Row(1), Row(2)) else Seq(Row(2)))
        val scan = query.queryExecution.optimizedPlan.collectFirst {
          case r: DataSourceV2ScanRelation => r
        }.get
        val strict = scan.pushedFilters.flatMap(_.references.map(_.name)).toSet
        val expected = if (!prune) Set.empty else if (firstClass) Set("id") else Set("id", "c")
        assert(strict == expected)
      }
    }
  }

  test("a pruned scan returns the declared CHAR width when its reader reports another bound") {
    val format = classOf[CharVarcharExternalRowTableProvider].getName
    for (flag <- Seq(scanOff, scanOn); readType <- Seq(CharType(3), VarcharType(3))) {
      withSQLConf(flag, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
          SQLConf.PLAN_CHANGE_VALIDATION.key -> "true") {
        val df = spark.read.format(format).option("prune", true)
          .option("declaredType", "CHAR(5)").option("readType", readType.sql).load().select("c")
        assert(df.queryExecution.optimizedPlan.output.head.dataType == CharType(5))
        val scan = df.queryExecution.sparkPlan.collectFirst {
          case s: RowDataSourceScanExec => s
        }.get
        assert(scan.relation.schema("c").dataType == readType)
        checkAnswer(df, Seq(Row("abc  "), Row("x    ")))
      }
    }
  }

  test("padding preserves the declared types of unaffected fields in a pruned scan") {
    val format = classOf[MixedCharVarcharExternalRowTableProvider].getName
    for (flag <- Seq(scanOff, scanOn); padding <- Seq(false, true)) {
      withSQLConf(flag, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> padding.toString,
          SQLConf.PLAN_CHANGE_VALIDATION.key -> "true") {
        val df = spark.read.format(format).load().select("s", "n")
        val outputTypes = df.queryExecution.optimizedPlan.output.map(_.dataType)
        assert(outputTypes == df.schema.fields.toSeq.map(_.dataType))
        // Measure the scan values before collecting: the external Row deserializer itself pads
        // CHAR(4), even when read-side padding is off.
        val lengths = df.selectExpr("octet_length(s)", "octet_length(n.onlyRead)",
          "octet_length(n.otherKind)", "octet_length(n.otherLength)",
          "octet_length(n.onlyDeclared)")
        checkAnswer(lengths, Row(3, 2, 3, 2, if (padding) 4 else 1))
      }
    }
  }

  test("a V1 fallback defers only the external Row checks the scan applies") {
    val format = classOf[MixedCharVarcharExternalRowTableProvider].getName
    for (flag <- Seq(scanOff, scanOn)) {
      withSQLConf(flag, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
        val (pruned, mixed) = withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
          val df = spark.read.format(format).load()
          // The checked struct can be pruned away. The source still reports s as CHAR(3),
          // so its external Row encoder, not a scan check, pads the declared STRING.
          val pruned = df.selectExpr("octet_length(s)", "id")
          val mixed = df.selectExpr("octet_length(s)", "octet_length(n.same)",
            "octet_length(n.onlyRead)", "octet_length(n.otherKind)", "octet_length(n.otherLength)",
            "octet_length(n.onlyDeclared)", "n.plain", "id")
          pruned.queryExecution.assertAnalyzed()
          mixed.queryExecution.assertAnalyzed()
          (pruned, mixed)
        }
        withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
          checkAnswer(pruned, Row(3, 42))
          checkAnswer(mixed, Row(3, 3, 2, 3, 2, 4, "plain", 42))
        }
      }
    }
    withSQLConf(scanOn, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // The connector returns an overlength VARCHAR even though only id is needed.
      val df = spark.read.format(format).option("returnAll", true).load()
      checkAnswer(df.select("id"), Row(42))
      assert(failsLengthCheck(df.select("unused")))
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

  test("a later raw predicate does not suppress an earlier division error") {
    val format = classOf[CharVarcharColumnarTableProvider].getName
    Seq(scanOff, scanOn).foreach { flag =>
      withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
        val df = spark.read.format(format).load()
        val division = "1 DIV (id - 2) > 0"
        val fails = df.filter(s"substring(c, 1, 1) = 'a' AND $division AND id > 2")
        val e = intercept[org.apache.spark.SparkArithmeticException](fails.collect())
        assert(e.getCondition === "DIVIDE_BY_ZERO")
        checkAnswer(df.filter(s"id > 2 AND $division").select("c"), Row("abcde"))
      }
    }
  }

  private def withNestedMap(f: => Unit): Unit = {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      withTable("testcat.nested_map") {
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
          sql("CREATE TABLE testcat.nested_map (k STRING, m MAP<CHAR(2), INT>) USING foo")
          sql("INSERT INTO testcat.nested_map VALUES ('0', map('a', 1, 'a ', 2)), " +
            "('1', map('z', 3))")
        }
        f
      }
    }
  }

  test("residual filters read a normalized map only when they reach its value") {
    withNestedMap {
      val division = "10 DIV element_at(map_values(m), 1) > 0"
      val cast = "CAST(k AS INT) > 0"
      // False on the colliding row, true on the other, without folding to a constant.
      val random = "rand(1) < CAST(k AS INT)"
      for (flag <- Seq(scanOff, scanOn); codegen <- Seq(true, false); infer <- Seq(true, false)) {
        withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> infer.toString,
            SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false") {
          def query(predicate: String): DataFrame =
            sql(s"SELECT m FROM testcat.nested_map WHERE $predicate")
          val guards = Seq(cast, s"k <> '0' AND $cast",
            "CAST(k AS INT) >= 0 AND 1 DIV (CAST(k AS INT) + 1) = 0",
            s"k <> '0' AND $division", s"$cast AND $division", s"$random AND $division",
            s"$cast AND element_at(m, 'z ') = 3")
          guards.foreach { guard =>
            checkAnswer(query(guard), Row(Map("z " -> 3)))
          }
          // Neither a later rejection nor an earlier NULL skips evaluation of the map.
          Seq(s"$division AND $cast", s"$division AND $random", s"k IN ('1', NULL) AND $division",
            s"m IS NOT NULL AND $cast", "true").foreach { condition =>
            val e = intercept[org.apache.spark.SparkRuntimeException](query(condition).collect())
            assert(e.getCondition === "DUPLICATED_MAP_KEY", condition)
          }
          // The map is referenced only in a skipped branch, not in the output.
          checkAnswer(sql(s"SELECT k FROM testcat.nested_map WHERE k = '0' OR $division"),
            Seq(Row("0"), Row("1")))
        }
      }
    }
  }

  test("a residual scalar subquery filters raw rows before map key normalization") {
    withNestedMap {
      withTable("testcat.allowed") {
        sql("CREATE TABLE testcat.allowed (k STRING) USING foo")
        sql("INSERT INTO testcat.allowed VALUES ('0'), ('1')")
        for (flag <- Seq(scanOff, scanOn); codegen <- Seq(true, false)) {
          withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
            val df = sql("SELECT m FROM testcat.nested_map " +
              "WHERE k = (SELECT max(k) FROM testcat.allowed)")
            checkAnswer(df, Row(Map("z " -> 3)))
          }
        }
      }
    }
  }

  test("an explicit map null check is evaluated even if a later conjunct implies it") {
    withNestedMap {
      for (flag <- Seq(scanOff, scanOn); codegen <- Seq(true, false)) {
        withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true") {
          val df = sql("SELECT m FROM testcat.nested_map WHERE m IS NOT NULL AND " +
            "CAST(k AS INT) > 0 AND 10 DIV element_at(map_values(m), 1) > 0")
          val e = intercept[org.apache.spark.SparkRuntimeException](df.collect())
          assert(e.getCondition === "DUPLICATED_MAP_KEY")
        }
      }
    }
  }

  test("constant propagation keeps the equality guarding a normalized map") {
    withNestedMap {
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(flag, SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
          checkAnswer(sql("SELECT k FROM testcat.nested_map " +
            "WHERE (k < '1' OR m IS NOT NULL) AND k = '1'"), Row("1"))
        }
      }
    }
  }

  test("planning a normalizing local scan does not execute a throwable raw filter") {
    val format = classOf[CharVarcharLocalScanTableProvider].getName
    withSQLConf(scanOn, SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      Seq("true", "false").foreach { codegen =>
        withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
          val df = spark.read.format(format).load().filter("1 DIV (id - 2) >= -1")
            .select("c", "a")
          val scan = df.queryExecution.sparkPlan.collectFirst { case s: LocalTableScanExec => s }
            .getOrElse(fail(s"no local scan in:\n${df.queryExecution.sparkPlan}"))
          assert(scan.normalization.exists(!_.isTopLevel))
          assert(scan.preNormalizationFilters.isEmpty)
          assert(df.queryExecution.explainString(ExtendedMode).contains(scan.nodeName))
          assert(df.take(1).toSeq === Seq(Row("ab   ", Seq("1 "))))
          val e = intercept[org.apache.spark.SparkArithmeticException](df.collect())
          assert(e.getCondition === "DIVIDE_BY_ZERO")
        }
      }
    }
  }

  test("a NULL raw prefix does not suppress an ANSI cast of a normalized array element") {
    val format = classOf[CharVarcharLocalScanTableProvider].getName
    withSQLConf(scanOn, SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
        SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false") {
      val df = spark.read.format(format).load()
        .filter("id IN (1, NULL) AND CAST(a[0] AS INT) > 0")
      val e = intercept[org.apache.spark.SparkNumberFormatException](df.collect())
      assert(e.getCondition === "CAST_INVALID_INPUT")
    }
  }

  test("a NULL raw conjunct before division respects the filter's short-circuit mode") {
    val format = classOf[CharVarcharLocalScanTableProvider].getName
    for (legacy <- Seq(true, false); flag <- Seq(scanOff, scanOn)) {
      withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> legacy.toString) {
        val df = spark.read.format(format).load()
          .filter("id IN (1, NULL) AND 1 DIV (id - 2) >= -1").select("a")
        if (legacy) {
          checkAnswer(df, Row(Seq("1 ")))
        } else {
          val e = intercept[org.apache.spark.SparkArithmeticException](df.collect())
          assert(e.getCondition === "DIVIDE_BY_ZERO")
        }
      }
    }
  }

  test("a trailing null check stays with a division that reads its column") {
    val format = classOf[CharVarcharLocalScanTableProvider].getName
    for (flag <- Seq(scanOff, scanOn); codegen <- Seq(true, false)) {
      withSQLConf(flag, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.ANSI_ENABLED.key -> "true", SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val df = spark.read.format(format).load()
          .filter("10 DIV coalesce(k, 0) > 0 AND k IS NOT NULL").select("id", "a")
        if (codegen) {
          // FilterExec checks k for NULL before evaluating the division that reads it.
          checkAnswer(df, Seq(Row(1, Seq("1 ")), Row(3, Seq("1 "))))
        } else {
          val e = intercept[org.apache.spark.SparkArithmeticException](df.collect())
          assert(e.getCondition === "DIVIDE_BY_ZERO")
        }
      }
    }
  }

  test("a local scan checks only the rows its consumer requests") {
    val format = classOf[CharVarcharLocalScanTableProvider].getName
    withSQLConf(scanOn, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1") {
      val df = spark.read.format(format).load()
      val scan = df.queryExecution.executedPlan.collectFirst { case s: LocalTableScanExec => s }
        .getOrElse(fail(s"no local scan in:\n${df.queryExecution.executedPlan}"))
      assert(scan.normalization.nonEmpty)
      assert(df.queryExecution.explainString(ExtendedMode).contains(scan.nodeName))
      assert(scan.canonicalized.isInstanceOf[LocalTableScanExec])
      assert(scan.executeTake(1).head.getUTF8String(1).toString === "ab   ")
      assert(scan.executeTail(1).head.getInt(0) === 3)
      assert(scan.execute().take(1).head.getUTF8String(1).toString === "ab   ")
      val e = intercept[org.apache.spark.SparkRuntimeException](scan.executeCollect())
      assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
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
  // which here turns off the padding.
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

/** A V1 fallback returning external Rows whose read and declared string types can differ. */
class CharVarcharExternalRowTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = new CharVarcharV1ScanTable {
    override def schema(): StructType =
      new StructType().add("c", options.getOrDefault("declaredType", "CHAR(3)"))

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
      val readType = options.getOrDefault("readType", "STRING")
      def scan(readColumn: Boolean): V1Scan = new V1Scan {
        override def readSchema(): StructType =
          if (readColumn) new StructType().add("c", readType) else new StructType()

        override def toV1TableScan[T <: BaseRelation with TableScan](context: SQLContext): T = {
          new BaseRelation with TableScan {
            override def sqlContext: SQLContext = context
            override def schema: StructType = readSchema()
            override def buildScan(): RDD[Row] = {
              val rows = Seq("abc ", "x").map(s => if (readColumn) Row(s) else Row.empty)
              context.sparkContext.parallelize(rows)
            }
          }.asInstanceOf[T]
        }
      }
      if (options.getBoolean("prune", false)) {
        new SupportsPushDownRequiredColumns {
          private var readColumn = true
          override def pruneColumns(requiredSchema: StructType): Unit =
            readColumn = requiredSchema.nonEmpty
          override def build(): Scan = scan(readColumn)
        }
      } else {
        () => scan(readColumn = true)
      }
    }
  }
}

/** A V1 fallback that can fully evaluate partition predicates before encoding external Rows. */
class CharVarcharPartitionedRowTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = new CharVarcharV1ScanTable {
    override def schema(): StructType = StructType.fromDDL("id INT, c CHAR(3)")
    override def partitioning(): Array[Transform] =
      Array(Expressions.identity("id"), Expressions.identity("c"))

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
      new SupportsPushDownV2Filters {
        private var pushed = Array.empty[PartitionPredicate]
        override def supportsIterativePushdown(): Boolean =
          options.getBoolean("prunePartitions", false)
        override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
          pushed ++= predicates.collect { case p: PartitionPredicate => p }
          predicates.filterNot(_.isInstanceOf[PartitionPredicate])
        }
        override def pushedPredicates(): Array[Predicate] = pushed.toArray[Predicate]
        override def build(): Scan = new V1Scan {
          override def readSchema(): StructType = schema()
          override def toV1TableScan[T <: BaseRelation with TableScan](context: SQLContext): T = {
            new BaseRelation with TableScan {
              override def sqlContext: SQLContext = context
              override def schema: StructType = readSchema()
              override def buildScan(): RDD[Row] = {
                val rows = Seq((0, "x"), (1, "abc "), (2, "x")).filter { case (id, c) =>
                  val key = InternalRow(id, UTF8String.fromString(c))
                  pushed.forall(_.eval(key))
                }
                context.sparkContext.parallelize(rows.map { case (id, c) => Row(id, c) })
              }
            }.asInstanceOf[T]
          }
        }
      }
  }
}

/** A pruning V1 fallback whose external Row types differ from its declared types. */
class MixedCharVarcharExternalRowTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = new CharVarcharV1ScanTable {
    override def schema(): StructType = StructType.fromDDL(
      "s STRING, n STRUCT<same:CHAR(3), onlyRead:STRING, otherKind:VARCHAR(5), " +
        "otherLength:VARCHAR(5), onlyDeclared:CHAR(4), plain:STRING>, id INT, unused VARCHAR(1)")

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
      new SupportsPushDownRequiredColumns {
        private val reported = StructType.fromDDL(
          "s CHAR(3), n STRUCT<same:CHAR(3), onlyRead:CHAR(2), otherKind:CHAR(3), " +
            "otherLength:VARCHAR(2), onlyDeclared:STRING, plain:STRING>, id INT, unused VARCHAR(1)")
        private var required = reported

        override def pruneColumns(requiredSchema: StructType): Unit = {
          if (!options.getBoolean("returnAll", false)) {
            required = StructType(requiredSchema.map(f => reported(f.name)))
          }
        }

        override def build(): Scan = new V1Scan {
          override def readSchema(): StructType = required
          override def toV1TableScan[T <: BaseRelation with TableScan](context: SQLContext): T = {
            new BaseRelation with TableScan {
              override def sqlContext: SQLContext = context
              override def schema: StructType = required
              override def buildScan(): RDD[Row] = {
                val data = Row("x", Row("x", "x", "x", "x  ", "x", "plain"), 42, "overlength")
                val row = Row.fromSeq(required.map(f => data.get(reported.fieldIndex(f.name))))
                context.sparkContext.parallelize(Seq(row))
              }
            }.asInstanceOf[T]
          }
        }
      }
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

  override def schema(): StructType =
    CharVarcharRawData.schema.add("a", "ARRAY<CHAR(2)>").add("k", IntegerType)

  override def capabilities(): java.util.Set[TableCapability] = {
    java.util.EnumSet.of(TableCapability.BATCH_READ)
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new ScanBuilder {
      override def build(): Scan = new LocalScan {
        override def readSchema(): StructType = CharVarcharLocalScanTable.this.schema()

        override def rows(): Array[InternalRow] = CharVarcharRawData.rows.map { row =>
          val element = UTF8String.fromString(if (row.getInt(0) == 2) "x" else "1")
          InternalRow(row.getInt(0), UTF8String.fromString(row.getString(1)),
            UTF8String.fromString(row.getString(2)),
            new GenericArrayData(Array(element)), if (row.getInt(0) == 2) null else row.get(0))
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
