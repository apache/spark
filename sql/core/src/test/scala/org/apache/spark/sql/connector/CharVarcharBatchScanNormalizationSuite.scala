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
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row, SparkSession, SQLContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, BoundReference, EqualTo, Expression, GenericInternalRow, IsNotNull, Literal}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, CharVarcharCodegenUtils, CharVarcharUtils, GenericArrayData}
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.{InMemoryBaseTable, InMemoryTableCatalog, SupportsRead, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, Expressions, GeneralScalarExpression, LiteralValue, NamedReference, Transform}
import org.apache.spark.sql.connector.expressions.filter.{PartitionPredicate, Predicate}
import org.apache.spark.sql.connector.read.{Batch, InputPartition, LocalScan, PartitionReader, PartitionReaderFactory, Scan, ScanBuilder, SupportsPushDownFilters, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters, V1Scan}
import org.apache.spark.sql.execution.{ExtendedMode, FilterExec, LocalTableScanExec, RowDataSourceScanExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, DataSourceV2ScanRelation, DataSourceV2Strategy, FileScan, V2ScanRelationPushDown}
import org.apache.spark.sql.execution.vectorized.{ConstantColumnVector, OnHeapColumnVector}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.{InferredFilter, SimpleTableProvider, SupportsPushDownCatalystFilters}
import org.apache.spark.sql.sources
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{CharType, DataType, IntegerType, Metadata, StringType, StructType, VarcharType}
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
    // The test session excludes ConvertToLocalRelation. Direct checked reads use the scan
    // only with the normal optimizer, so exercise that path rather than forcing the fallback.
    .set(SQLConf.OPTIMIZER_EXCLUDED_RULES.key, "")
    .set(SQLConf.READ_SIDE_CHAR_PADDING.key, "true")
    .set(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "false")
    .set(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key, "false")
    .set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

  private val scanOn = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true"
  private val scanOff = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false"
  private val standard = SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key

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
        val df = sql("SELECT * FROM testcat.t")
        checkAnswer(df, Seq(Row(1, "ab   ", "ab"), Row(2, "a    ", "abc  "),
          Row(3, "abcde", "x")))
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

  test("a partial CHAR read preserves the row batch reader's lazy payload") {
    val table = new SimpleBatchTable {
      override def schema(): StructType = StructType.fromDDL("c CHAR(2), payload STRING")
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new SimpleScanBuilder {
          override def readSchema(): StructType = StructType.fromDDL("c STRING, payload STRING")
          override def planInputPartitions(): Array[InputPartition] =
            Array(RangeInputPartition(0, 1))
          override def createReaderFactory(): PartitionReaderFactory = LazyCharRowReaderFactory
        }
    }
    for (flag <- Seq(scanOff, scanOn); codegen <- Seq(false, true)) {
      withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
          SQLConf.PLAN_CHANGE_VALIDATION.key -> "true") {
        val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
        val partial = df.select("c")
        checkAnswer(partial, Row("a "))
        assert(batchScanOf(partial).charVarcharReadNormalization.isEmpty)
        assert(batchScanOf(df).charVarcharReadNormalization.isDefined == (flag == scanOn))
      }
    }
  }

  test("a partial CHAR read preserves the local reader's payload failure") {
    val table = new SimpleBatchTable {
      override def schema(): StructType = StructType.fromDDL("c CHAR(2), payload STRING")
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = () =>
        new LocalScan {
          override def readSchema(): StructType = StructType.fromDDL("c STRING, payload STRING")
          override def rows(): Array[InternalRow] = Array(LazyCharRowReaderFactory.row)
        }
    }
    for (flag <- Seq(scanOff, scanOn); codegen <- Seq(false, true)) {
      withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
        // Unlike a distributed row batch, LocalScan copies its full row before the projection.
        val err = intercept[IllegalArgumentException](df.select("c").collect())
        assert(err.getMessage.contains("read an unrequested payload"))
      }
    }
  }

  test("a whole-row CHAR check preserves the reader's first failure") {
    for {
      kind <- Seq("row", "columnar", "partition-defined", "local", "v1")
      badIntRow <- Seq(0, 1)
      (wholeStage, maxFields) <- Seq((false, 100), (true, 100), (true, 1))
      flag <- Seq(scanOff, scanOn)
    } {
      withClue(s"$kind, badIntRow=$badIntRow, wholeStage=$wholeStage, maxFields=$maxFields: ") {
        withSQLConf(flag, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage.toString,
            SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> maxFields.toString) {
          val table = new CompetingReadFailuresTable(kind, badIntRow)
          val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
          val error = intercept[Exception](df.collect())
          val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList
          // LocalScan copies all rows up front. Columnar-to-row and the V1 row scan can copy
          // one raw row before the read projection when they are not fused with it.
          val decodeFirst = kind == "local" || (badIntRow == 0 && kind != "row" &&
            (!wholeStage || maxFields < 2))
          if (decodeFirst) {
            assert(causes.exists(_.isInstanceOf[NumberFormatException]), causes)
          } else {
            assert(causes.exists {
              case e: SparkThrowable => e.getCondition == "EXCEED_LIMIT_LENGTH"
              case _ => false
            }, causes)
          }
          val scanOwnsCheck = df.queryExecution.sparkPlan.collectFirst {
            case s: BatchScanExec => s.charVarcharReadNormalization.nonEmpty
            case s: LocalTableScanExec => s.normalization.nonEmpty
            case s: RowDataSourceScanExec => s.normalization.nonEmpty
          }
          assert(scanOwnsCheck.contains(kind == "row" && flag == scanOn))
        }
      }
    }
  }

  test("copying an unchecked field preserves the ordinary projection's getter order") {
    val nested = StructType.fromDDL("x INT")
    for {
      first <- Seq(nested, IntegerType)
      standard <- Seq(false, true)
      failNullCheck <- Seq(false, true)
      wholeStage <- Seq(false, true)
      flag <- Seq(scanOff, scanOn)
    } {
      withClue(s"$first, standard=$standard, failNullCheck=$failNullCheck, codegen=$wholeStage: ") {
        withSQLConf(flag, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage.toString) {
          val factory = new CompetingGetters(first == nested, standard, failNullCheck)
          val table = new WholeRowLayoutTable(first, factory)
          val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
          val error = intercept[Exception](df.collect())
          val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList
          val firstFailure = causes.collectFirst {
            case e: SparkThrowable if e.getCondition == "EXCEED_LIMIT_LENGTH" => "length"
            case e: IllegalStateException if e.getMessage == "CHAR null check" => "null check"
            case e: IllegalStateException if e.getMessage == "CHAR getter" => "getter"
            case _: NumberFormatException => "INT getter"
          }
          // A fused projection gets the top-level columns before copying a struct's fields.
          // Getting a scalar INT itself still precedes even the null check on the CHAR.
          val expected = if (first != nested || !wholeStage) {
            "INT getter"
          } else if (failNullCheck) {
            "null check"
          } else if (standard) {
            "length"
          } else {
            "getter"
          }
          assert(firstFailure.contains(expected), causes)
          assert(batchScanOf(df).charVarcharReadNormalization.nonEmpty ==
            (first == IntegerType && flag == scanOn))
        }
      }
    }
  }

  test("an unpruned scan needs a flat layout in both the declared and the reported schema") {
    val reconstructed = Seq(DataType.fromDDL("STRUCT<x: INT>"), DataType.fromDDL("ARRAY<INT>"),
      DataType.fromDDL("MAP<INT, INT>"), new BadgeUDT)
    for {
      field <- reconstructed
      (declared, reported) <- Seq((IntegerType, field), (field, IntegerType), (field, field))
      standard <- Seq(false, true)
    } {
      withSQLConf(scanOn, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString) {
        val table = new SimpleBatchTable {
          override def schema(): StructType =
            new StructType().add("n", declared).add("c", CharType(2))
          override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
            new SimpleScanBuilder {
              override def readSchema(): StructType =
                new StructType().add("n", reported).add("c", StringType)
              override def columnarSupportMode(): Scan.ColumnarSupportMode =
                Scan.ColumnarSupportMode.UNSUPPORTED
              override def planInputPartitions(): Array[InputPartition] = Array.empty
            }
        }
        val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
        assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
        val r = df.queryExecution.analyzed.collectFirst { case r: DataSourceV2Relation => r }.get
        assert(V2ScanRelationPushDown.rebuildScan(r, r.output, Nil, isSubquery = false).isEmpty)
      }
    }
  }

  test("a scan rebuild cannot discard a required read projection") {
    withSQLConf(scanOn) {
      withRawTable {
        val df = spark.table("testcat.t")
        val r = df.queryExecution.analyzed.collectFirst { case r: DataSourceV2Relation => r }.get
        assert(r.charVarcharReadMode.isDefined)
        def rebuild(cols: Seq[AttributeReference], filters: Seq[Expression] = Nil)
            : Option[DataSourceV2ScanRelation] =
          V2ScanRelationPushDown.rebuildScan(r, cols, filters, isSubquery = true)
        assert(rebuild(r.output.take(1)).isEmpty)
        assert(rebuild(r.output.reverse).isEmpty)
        assert(rebuild(r.output, Seq(IsNotNull(r.output.head))).isEmpty)
        assert(rebuild(r.output).isDefined)
      }
    }
  }

  test("padding a local map checks duplicate keys after raw rows are materialized") {
    def table(padKeys: Boolean, badPayload: Boolean): Table = new SimpleBatchTable {
      override def schema(): StructType = StructType.fromDDL(
        if (padKeys) "m MAP<CHAR(2), STRING>, n INT" else "m MAP<STRING, CHAR(2)>, n INT")
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = () =>
        new LocalScan {
          override def readSchema(): StructType = StructType.fromDDL("m MAP<STRING, STRING>, n INT")
          override def rows(): Array[InternalRow] = {
            // Either padding introduces a collision, or the stored map already has one.
            val keys = Array("a", if (padKeys) "a " else "a")
            def strings(ss: Array[String]): GenericArrayData =
              new GenericArrayData(ss.map(UTF8String.fromString))
            val m = new ArrayBasedMapData(strings(keys), strings(Array("x", "y")))
            Array(InternalRow(m, 0), new GenericInternalRow(Array[Any](m, 0)) {
              override def getInt(ordinal: Int): Int = if (badPayload) "bad".toInt else 0
            })
          }
        }
    }
    for (flag <- Seq(scanOff, scanOn); padKeys <- Seq(false, true)) {
      withSQLConf(flag, SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        def df(badPayload: Boolean): DataFrame =
          Dataset.ofRows(spark, DataSourceV2Relation.create(table(padKeys, badPayload), None, None))
        val error = intercept[NumberFormatException](df(badPayload = true).collect())
        assert(error.getMessage.contains("bad"))
        val duplicate = intercept[Exception](df(badPayload = false).collect())
        assert(Iterator.iterate[Throwable](duplicate)(_.getCause).takeWhile(_ != null).exists {
          case t: SparkThrowable => t.getCondition == "DUPLICATED_MAP_KEY"
          case _ => false
        })
      }
    }
  }

  test("a residual CHAR filter reads the ordinary padding projection") {
    withRawTable {
      for (flag <- Seq(scanOff, scanOn)) {
        withSQLConf(flag) {
          val df = sql("SELECT id FROM testcat.t WHERE c = 'a   '")
          checkAnswer(df, Row(2))
          assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
          assert(df.queryExecution.sparkPlan.exists(_.isInstanceOf[FilterExec]))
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
        assert(scan.charVarcharReadNormalization.isEmpty)
        assert(df.queryExecution.sparkPlan.exists(_.isInstanceOf[FilterExec]))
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
        val direct = df.select("id", "c")
        checkAnswer(direct, Seq(Row(1, "ab   "), Row(2, "a    "), Row(3, "abcde")))
        // The source holds the raw value 'a', which a padded literal does not equal.
        checkAnswer(df.filter("c = 'a    '").select("id"), Row(2))
        checkAnswer(df.filter("c = 'a'").select("id"), Row(2))
        val scan = direct.queryExecution.sparkPlan.collectFirst {
          case s: RowDataSourceScanExec => s
        }.get
        assert(scan.normalization.isEmpty)
        assert(df.queryExecution.sparkPlan.collectFirst {
          case s: RowDataSourceScanExec => s.normalization.isDefined
        }.contains(flag == scanOn))
      }
    }
  }

  test("a V1 fallback preserves encoder timing independently of read normalization") {
    val format = classOf[CharVarcharExternalRowTableProvider].getName
    val preserve = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key
    for {
      flag <- Seq(scanOff, scanOn)
      mode <- Seq("raw", "padding", "check")
      atAnalysis <- Seq(false, true)
      prune <- Seq(false, true)
      reportChar <- Seq(false, true)
    } {
      withSQLConf(flag,
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> (mode == "check").toString,
          SQLConf.READ_SIDE_CHAR_PADDING.key -> (mode == "padding").toString,
          preserve -> atAnalysis.toString) {
        val df = spark.read.format(format).option("prune", prune)
          .option("readType", if (reportChar) "CHAR(3)" else "STRING").load()
        val analyzedChar = mode == "check" || atAnalysis
        assert(df.schema("c").dataType == (if (analyzedChar) CharType(3) else StringType))
        val query = df.selectExpr("octet_length(c)")
        query.queryExecution.assertAnalyzed()
        val atPlanning = !atAnalysis
        withSQLConf(preserve -> atPlanning.toString,
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.READ_SIDE_CHAR_PADDING.key -> (mode != "padding").toString) {
          // A pruning source supplies the encoder's types at pruning. Other sources use the
          // analyzed output, which the encoder cannot consume if CHAR is since disabled.
          val charEncoder = if (prune) reportChar && atPlanning else analyzedChar
          if (charEncoder && !atPlanning) {
            checkError(
              exception = intercept[AnalysisException](query.collect()),
              condition = "UNSUPPORTED_DATA_TYPE_FOR_ENCODER",
              parameters = Map("dataType" -> "\"CHAR(3)\""))
          } else {
            // The input strings are "abc " and "x". Padding alone never trims the former.
            val lengths = Seq(if (charEncoder || mode == "check") 3 else 4,
              if (charEncoder || mode != "raw") 3 else 1)
            checkAnswer(query, lengths.map(Row(_)))
            // Read the same bytes from the direct scan, without a result Row deserializer.
            val direct = df.queryExecution
            val scan = direct.sparkPlan.collectFirst { case s: RowDataSourceScanExec => s }.get
            assert(scan.normalization.isDefined == (flag == scanOn && mode == "padding"))
            assert(direct.toRdd.map(_.getUTF8String(0).numBytes()).collect().toSeq == lengths)
          }
        }
      }
    }
  }

  test("a pruned V1 fallback fixes the external Row type at pruning, not encoder creation") {
    val format = classOf[CharVarcharExternalRowTableProvider].getName
    val preserve = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key
    for (flag <- Seq(scanOff, scanOn); atPruning <- Seq(false, true)) {
      withSQLConf(flag, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false",
          preserve -> atPruning.toString) {
        val query = spark.read.format(format).option("prune", true).option("readType", "CHAR(3)")
          .load().selectExpr("octet_length(c)")
        query.queryExecution.optimizedPlan
        withSQLConf(preserve -> (!atPruning).toString) {
          if (atPruning) {
            checkError(
              exception = intercept[AnalysisException](query.collect()),
              condition = "UNSUPPORTED_DATA_TYPE_FOR_ENCODER",
              parameters = Map("dataType" -> "\"CHAR(3)\""))
          } else {
            checkAnswer(query, Seq(Row(4), Row(1)))
          }
        }
      }
    }
  }

  test("partition pruning respects the CHAR encoder of a V1 fallback") {
    val preserve = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key
    for {
      firstClass <- Seq(true, false)
      atPlanning <- Seq(true, false)
      // Include a pruning reader whose reported CHAR becomes first-class only at pruning.
      prunesColumns <- if (!firstClass && atPlanning) Seq(false, true) else Seq(false)
      flag <- Seq(scanOff, scanOn)
      prune <- Seq(false, true)
    } {
      withSQLConf(flag, preserve -> firstClass.toString,
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
        val query = spark.read.format(classOf[CharVarcharPartitionedRowTableProvider].getName)
          .option("prunePartitions", prune).option("pruneColumns", prunesColumns).load()
          .filter("id > 0 AND octet_length(c) = 3").select("id")
        query.queryExecution.assertAnalyzed()
        withSQLConf(preserve -> atPlanning.toString) {
          val charEncoder = if (prunesColumns) atPlanning else firstClass
          if (charEncoder && !atPlanning) {
            checkError(
              exception = intercept[AnalysisException](query.collect()),
              condition = "UNSUPPORTED_DATA_TYPE_FOR_ENCODER",
              parameters = Map("dataType" -> "\"CHAR(3)\""))
          } else {
            // A CHAR(3) encoder trims "abc " before read-side padding; a STRING encoder does not.
            checkAnswer(query, if (charEncoder) Seq(Row(1), Row(2)) else Seq(Row(2)))
            val scan = query.queryExecution.optimizedPlan.collectFirst {
              case r: DataSourceV2ScanRelation => r
            }.get
            val strict = scan.pushedFilters.flatMap(_.references.map(_.name)).toSet
            val expected = if (!prune) Set.empty else if (charEncoder) Set("id") else Set("id", "c")
            assert(strict == expected)
          }
        }
      }
    }
  }

  test("partition pruning keeps the analyzed input type of a V1 fallback") {
    val preserve = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key
    withSQLConf(scanOff, SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      val options = new CaseInsensitiveStringMap(java.util.Map.of("prunePartitions", "true"))
      val table = new CharVarcharPartitionedRowTableProvider().getTable(options)
      val analyzed = withSQLConf(preserve -> "false") {
        DataSourceV2Relation.create(table, None, None, options)
      }
      withSQLConf(preserve -> "true") {
        val query = Dataset.ofRows(spark, analyzed).filter("octet_length(c) = 3").select("id")
        // The non-pruning reader still encodes STRING, so pruning must not trim "abc ".
        checkAnswer(query, Seq(Row(0), Row(2)))
        val pushed = query.queryExecution.optimizedPlan.collectFirst {
          case r: DataSourceV2ScanRelation => r.pushedFilters
        }.get
        assert(pushed.exists(_.references.exists(_.name == "c")))
        // A fresh read of the relation, as from a cache, is built again with the current types.
        val fresh = DataSourceV2Relation.newInstanceForRead(analyzed)
        assert(fresh.output.map(_.dataType) ===
          DataSourceV2Relation.create(table, None, None, options).output.map(_.dataType))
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

  test("a pruned scan retains the declared CHAR collation when its reader reports STRING") {
    val format = classOf[CharVarcharExternalRowTableProvider].getName
    val collation = "SYSTEM.BUILTIN.UTF8_LCASE"
    for (flag <- Seq(scanOff, scanOn); standard <- Seq(false, true)) {
      withSQLConf(flag, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
        val df = spark.read.format(format).option("prune", true)
          .option("declaredType", "CHAR(3) COLLATE UTF8_LCASE").option("readType", "STRING").load()
        checkAnswer(df.selectExpr("c", "collation(c)"),
          Seq(Row(if (standard) "abc" else "abc ", collation), Row("x  ", collation)))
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

  test("a V1 fallback preserves the checks of its external Row encoder") {
    val format = classOf[MixedCharVarcharExternalRowTableProvider].getName
    for (flag <- Seq(scanOff, scanOn)) {
      withSQLConf(flag, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
        val (pruned, mixed) = withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
          val df = spark.read.format(format).load()
          // Pruning runs with first-class types disabled below, so reported CHAR/VARCHAR types
          // get STRING encoders. Checks on declared columns still use their analyzed types.
          val pruned = df.selectExpr("octet_length(s)", "id")
          val mixed = df.selectExpr("octet_length(s)", "octet_length(n.same)",
            "octet_length(n.onlyRead)", "octet_length(n.otherKind)", "octet_length(n.otherLength)",
            "octet_length(n.onlyDeclared)", "n.plain", "id")
          pruned.queryExecution.assertAnalyzed()
          mixed.queryExecution.assertAnalyzed()
          (pruned, mixed)
        }
        withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
          checkAnswer(pruned, Row(1, 42))
          checkAnswer(mixed, Row(1, 3, 1, 1, 3, 4, "plain", 42))
        }
      }
    }
    for (flag <- Seq(scanOff, scanOn)) {
      withSQLConf(flag, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        // The connector ignores pruning. Its encoder checks the VARCHAR before SELECT sees id.
        val df = spark.read.format(format).option("returnAll", true).load()
        assert(failsLengthCheck(df.select("id")))
        assert(failsLengthCheck(df.select("unused")))
      }
    }
  }

  test("a pushed CHAR filter runs before the V1 fallback encodes external Rows") {
    for (flag <- Seq(scanOff, scanOn); v2 <- Seq(false, true)) {
      withSQLConf(flag, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        val table = new FilteringExternalRowTable(v2)
        val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
        assert(failsLengthCheck(df.select("v")))
        val query = df.where("c IS NOT NULL").select("v")
        checkAnswer(query, Row("y"))
        val scan = query.queryExecution.sparkPlan.collectFirst {
          case s: RowDataSourceScanExec => s
        }
        assert(scan.exists(s => s.relation.needConversion && s.normalization.isEmpty))
        assert(!hasFilterExec(query))
        val nulls = df.where("c IS NULL").select("v")
        assert(!hasFilterExec(nulls))
        assert(failsLengthCheck(nulls)) // The accepted filter keeps the overlength row.
      }
    }
  }

  test("a leading raw null test can prune external Rows before a checked VARCHAR predicate") {
    for (flag <- Seq(scanOff, scanOn)) {
      withSQLConf(flag, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
        val table = new FilteringExternalRowTable(v2 = true)
        val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
        val query = df.where("id IS NOT NULL AND v IS NOT NULL").select("v")
        checkAnswer(query, Row("y"))
        assert(hasFilterExec(query)) // The checked VARCHAR null test still runs in Spark.
      }
    }
  }

  test("a scan that only reads columnar batches returns the normalized values") {
    val format = classOf[CharVarcharColumnarTableProvider].getName
    Seq(scanOff, scanOn).foreach { flag =>
      withSQLConf(flag) {
        val df = spark.read.format(format).load()
        val direct = df.select("id", "c")
        checkAnswer(direct, Seq(Row(1, "ab   "), Row(2, "a    "), Row(3, "abcde")))
        assert(batchScanOf(direct).charVarcharReadNormalization.isEmpty)
        assert(batchScanOf(df).charVarcharReadNormalization.isDefined == (flag == scanOn))
        checkAnswer(df.filter("c = 'a    '").select("id"), Row(2))
      }
    }
  }

  // Whether a failure, or one of its causes, is a CHAR/VARCHAR length check.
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
            val df = sql("SELECT v FROM testcat.s WHERE id = 1")
            checkAnswer(df, Row("ab"))
            assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
            val plan = df.queryExecution.optimizedPlan
            assert(plan.exists {
              case p: Project => p.projectList.exists(_.exists {
                case s: StaticInvoke => s.functionName == "varcharTypeReadSideCheck"
                case _ => false
              })
              case _ => false
            }, plan)
            // A filter on the checked column itself still checks every row.
            assert(failsLengthCheck(sql("SELECT id FROM testcat.s WHERE v = 'ab'")), flag)
          }
        }
      }
    }
  }

  test("under standard semantics, a filter that can fail does not move before the check") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("testcat.o") {
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
          sql("CREATE TABLE testcat.o (id INT, v VARCHAR(3)) USING foo")
          sql(s"INSERT INTO testcat.o VALUES (${Int.MaxValue}, 'abcdef'), (1, 'ab')")
        }
        // Both v and id + 1 fail on the same row. The length error must be observed first.
        for (flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag) {
            assert(failsLengthCheck(sql("SELECT id FROM testcat.o WHERE v = 'ab' AND id + 1 > 0")))
            checkAnswer(sql("SELECT v FROM testcat.o WHERE id = 1 AND v = 'ab'"), Row("ab"))
          }
        }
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

  test("a length check runs at its first use in a filter or CASE branch") {
    val format = classOf[CharVarcharColumnarTableProvider].getName
    for (flag <- Seq(scanOff, scanOn); codegen <- Seq(true, false)) {
      withSQLConf(flag, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val df = spark.read.format(format).load()
        if (flag == scanOn) {
          assert(!df.queryExecution.analyzed.exists(_.isInstanceOf[Project]))
          assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
        }
        assert(failsLengthCheck(df.filter("v IS NOT NULL AND id = 1").select("id")))
        checkAnswer(df.selectExpr("CASE WHEN id = 2 THEN NULL ELSE v END"),
          Seq(Row("ab"), Row(null), Row("x")))
      }
    }
  }

  test("sampling preserves when a checked column is evaluated") {
    val format = classOf[CharVarcharColumnarTableProvider].getName
    for (flag <- Seq(scanOff, scanOn); codegen <- Seq(true, false)) {
      withSQLConf(flag, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
        val df = spark.read.format(format).load().sample(0.1, 123L).select("v")
        // This seed rejects all three rows. Only the fused sample skips their values.
        if (codegen) {
          checkAnswer(df, Seq.empty[Row])
        } else {
          assert(failsLengthCheck(df))
        }
      }
    }
  }

  test("reading a struct field does not check an unused sibling when pruning is disabled") {
    withTable("testcat.nested_struct") {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql("CREATE TABLE testcat.nested_struct (n STRUCT<safe:INT, bad:VARCHAR(1)>) USING foo")
        sql("INSERT INTO testcat.nested_struct SELECT named_struct('safe', 42, 'bad', 'long')")
      }
      for (flag <- Seq(scanOff, scanOn)) {
        withSQLConf(flag, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
            SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false") {
          checkAnswer(sql("SELECT n.safe FROM testcat.nested_struct"), Row(42))
          assert(failsLengthCheck(sql("SELECT n.bad FROM testcat.nested_struct")))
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
        // A reordered partial read must use the projection, not normalize a whole raw row.
        val reordered = df.select("c", "id").orderBy("id")
        checkAnswer(reordered,
          Seq(Row("ab   ", 1), Row("a    ", 2), Row("abcde", 3)))
        assert(batchScanOf(reordered).charVarcharReadNormalization.isEmpty)
        checkAnswer(df.filter("c = 'a    '").select("id"), Row(2))
      }
    }
    withSQLConf(scanOn) {
      val direct = spark.read.format(format).load()
      val scan = batchScanOf(direct)
      val ordinal = scan.output.indexWhere(_.name == "c")
      assert(ordinal >= 0)
      assert(CharVarcharUtils.getRawType(scan.output(ordinal).metadata).isEmpty,
        "the scan output must have lost the declared type")
      assert(scan.charVarcharReadNormalization.map(_.columns.map(_.ordinal)) ==
        Some(Seq(ordinal)))
      checkAnswer(direct, Seq(Row(1, "ab   ", "ab"), Row(2, "a    ", "abcdef"),
        Row(3, "abcde", "x")))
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

  test("raw partition pushdown keeps its place relative to a throwable filter") {
    val table = "testcat.raw_pushdown"
    withTable(table) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"CREATE TABLE $table (id INT, c CHAR(3)) USING foo PARTITIONED BY (id)")
        sql(s"INSERT INTO $table VALUES (0, 'x'), (1, 'a')")
      }
      for (flag <- Seq(scanOff, scanOn)) {
        withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
          val predicate = "1 DIV id > 0 AND id IN (1, 2)"
          // The source prunes the zero denominator, even with the IN written after the division.
          for ((column, expected) <- Seq("id" -> Row(1), "c" -> Row("a  "))) {
            val df = sql(s"SELECT $column FROM $table WHERE $predicate")
            val scan = batchScanOf(df)
            assert(scan.charVarcharReadNormalization.isEmpty)
            val pushed = scan.scan.asInstanceOf[InMemoryBaseTable#InMemoryBatchScan].pushedFilters
            assert(pushed.exists(_.isInstanceOf[org.apache.spark.sql.sources.In]))
            checkAnswer(df, expected)
          }
          // If the predicate also uses a padded value, Catalyst must see the real projection when
          // deciding what can run ahead of the division. The alias forms the same mixed predicate.
          val queries = Seq(
            s"SELECT c FROM $table WHERE c = 'a  ' AND $predicate",
            s"SELECT k FROM (SELECT id, c AS k, 1 DIV id AS q FROM $table) t " +
              "WHERE k = 'a  ' AND q > 0 AND id IN (1, 2)")
          queries.foreach { query =>
            val df = sql(query)
            assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
            checkAnswer(df, Row("a  "))
          }
        }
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

  test("a CASE branch pads map keys only on rows that use the map") {
    withNestedMap {
      for (flag <- Seq(scanOff, scanOn); codegen <- Seq(true, false)) {
        withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
          checkAnswer(sql("SELECT CASE WHEN k = '0' THEN NULL ELSE m END FROM testcat.nested_map"),
            Seq(Row(null), Row(Map("z " -> 3))))
        }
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

  test("planning a local scan does not execute a throwable raw filter") {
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
          assert(scan.normalization.isEmpty)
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

  test("the ordinary projection checks a local scan's materialized rows") {
    val format = classOf[CharVarcharLocalScanTableProvider].getName
    withSQLConf(scanOn, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "1") {
      val df = spark.read.format(format).load()
      val scan = df.queryExecution.executedPlan.collectFirst { case s: LocalTableScanExec => s }
        .getOrElse(fail(s"no local scan in:\n${df.queryExecution.executedPlan}"))
      assert(scan.normalization.isEmpty)
      assert(df.queryExecution.explainString(ExtendedMode).contains(scan.nodeName))
      assert(scan.canonicalized.isInstanceOf[LocalTableScanExec])
      assert(scan.executeCollect().head.getUTF8String(1).toString === "ab")
      assert(df.head().getString(1) === "ab   ")
      assert(failsLengthCheck(df))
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

    test(s"a potentially failing predicate in $name filters rows before checking the output") {
      for (flag <- Seq(scanOff, scanOn); codegen <- Seq(true, false)) {
        withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
          val df = spark.read.format(format).load()
          checkAnswer(df.filter("1 DIV id = 1").select("v"), Row("ab"))
        }
      }
    }
  }

  test("a normalizing V1 fallback scan canonicalizes the same under different exprIds") {
    val format = classOf[CharVarcharV1ScanTableProvider].getName
    withSQLConf(scanOn, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      val df = spark.read.format(format).load()
      val scan = df.queryExecution.sparkPlan.collectFirst { case s: RowDataSourceScanExec => s }
        .getOrElse(fail(s"no row scan in:\n${df.queryExecution.sparkPlan}"))
      assert(scan.normalization.isDefined)
      val renewed = scan.copy(output = scan.output.map(_.newInstance()))
      assert(scan.output != renewed.output)
      assert(scan.canonicalized == renewed.canonicalized)
    }
  }

  test("a filtered read keeps the source's inferred filters on its raw columns") {
    val format = classOf[CharVarcharInferredFilterTableProvider].getName
    def inferredNames(flag: (String, String)): Set[String] = withSQLConf(flag) {
      val plan = spark.read.format(format).load().filter("id > 0").queryExecution.optimizedPlan
      plan.collectFirst { case r: DataSourceV2ScanRelation => r }
        .getOrElse(fail(s"no scan relation in:\n$plan"))
        .inferredFilters.flatMap(_.references.map(_.name)).toSet
    }
    // The source infers that both columns are not null.
    assert(inferredNames(scanOff) == Set("id", "c"))
    assert(inferredNames(scanOn) == Set("id", "c"))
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
        val df = sql("SELECT c FROM testcat.t")
        checkAnswer(df, Seq(Row("ab"), Row("a"), Row("abcde")))
        assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
      }
    }
  }

  private def offeredFilters(df: DataFrame): Seq[String] = {
    batchScanOf(df).scan.asInstanceOf[CharVarcharFilterScan].offered
  }

  private def filterSource(mode: String, malformed: Boolean = false): DataFrame = {
    spark.read.format(classOf[CharVarcharFilterTableProvider].getName)
      .option("mode", mode).option("malformed", malformed).load()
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
        // The scan returns raw values. The residual must apply padding to its raw CHAR column.
        assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
        val filters = df.queryExecution.sparkPlan.collect { case f: FilterExec => f.condition }
        assert(filters.exists(_.exists {
          case CharVarcharUtils.ReadSidePadding(a: AttributeReference, 5) => a.name == "c"
          case _ => false
        }), filters)
        if (cond == "c = 'a'") {
          assert(filters.exists(_.exists {
            case Literal(v: UTF8String, _) => v.toString == "a    "
            case _ => false
          }), filters.toString)
        }
      }
    }
  }

  test("SPARK-62679: a checked CHAR predicate trims excess blanks, even when pushed") {
    val emoji = CharVarcharFilterData.emoji
    val native = Seq("v2")
    val cases = Seq(
      ("c = 'abc  '", Seq(Row(5, "abc  ")), native ++ Seq("partial", "v2reject")),
      // Standard CHAR vs STRING preserves the unpadded literal's length.
      ("c = 'abc'", Nil, native),
      ("c = CAST('abc' AS CHAR(5))", Seq(Row(5, "abc  ")), native),
      (s"c = '$emoji    '", Seq(Row(6, s"$emoji    ")), native),
      ("c = '     '", Seq(Row(7, "     ")), native),
      ("c IS NULL", Seq(Row(4, null)), native),
      ("c = 'abc  ' OR c IS NULL", Seq(Row(4, null), Row(5, "abc  ")), native),
      ("c IN ('abc  ', 'abcde')", Seq(Row(3, "abcde"), Row(5, "abc  ")), native))
    withSQLConf(standard -> "true", SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "1",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      for ((cond, answer, modes) <- cases) {
        def query(mode: String): DataFrame = filterSource(mode).filter(cond).select("id", "c")
        val expected = withSQLConf(scanOff) { query("v2reject").collect().toSeq }
        assert(expected == answer, cond)
        withSQLConf(scanOn) {
          modes.foreach { mode =>
            val df = query(mode)
            val offered = offeredFilters(df)
            assert(offered.exists(_.contains(CharVarcharFilterData.checkMarker)), (mode, offered))
            assert(!offeredPadding(offered), offered)
            // A filtered read uses the ordinary check on raw rows, even after full acceptance.
            assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
            assert(hasFilterExec(df))
            val scan = df.queryExecution.optimizedPlan.collectFirst {
              case r: DataSourceV2ScanRelation => r
            }.get
            assert(scan.pushedFilters.isEmpty, scan.pushedFilters)
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("SPARK-62679: a V2 source may screen malformed CHAR but cannot invent a match") {
    withSQLConf(standard -> "true", SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      for (column <- Seq("id", "c")) {
        def query(mode: String, literal: String): DataFrame = {
          filterSource(mode, malformed = true).filter(s"c = '$literal'").select(column)
        }
        // Without screening the invalid "abcdeX" is reached even when only id is requested.
        withSQLConf(scanOff) {
          val df = query("v2", "abc  ")
          assert(!offeredFilters(df).exists(_.contains(CharVarcharFilterData.checkMarker)))
          assert(failsLengthCheck(df))
        }
        withSQLConf(scanOn) {
          assert(failsLengthCheck(query("v2reject", "abc  ")))
          // The native equality discards "abcdeX" for this literal. The partial filter only
          // discards NULLs, so this invalid row still reaches Spark's check.
          checkAnswer(query("v2", "abc  "), if (column == "id") Row(5) else Row("abc  "))
          assert(failsLengthCheck(query("partial", "abc  ")))
          // The fully accepted equality truncates "abcdeX" when screening and returns it for
          // "abcde". Its id must not escape even when the projection doesn't read c.
          assert(failsLengthCheck(query("v2", "abcde")))
          // Neither treating invalid input as NULL nor using raw nullness validates a survivor.
          for (cond <- Seq("c IS NULL", "c IS NOT NULL")) {
            assert(failsLengthCheck(filterSource("v2", malformed = true)
              .filter(cond).select(column)), (cond, column))
          }
        }
      }
    }
  }

  test("SPARK-62679: checked CHAR filters prune independently unless another may fail") {
    withSQLConf(scanOn, standard -> "true", SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      def query(cond: String): DataFrame =
        filterSource("v2", malformed = true).filter(cond).select("id")
      // contains() has no pruning translation. The equality still prunes and screens "abcdeX",
      // just as it does on its own.
      for (cond <- Seq("c = 'abc  '", "c = 'abc  ' AND contains(c, 'b')")) {
        val df = query(cond)
        val offered = offeredFilters(df)
        assert(offered.count(_.contains(CharVarcharFilterData.checkMarker)) == 1, offered)
        checkAnswer(df, Row(5))
      }
      // A VARCHAR filter is never offered, but the ordinary filter beside it may now prune.
      val varchar = query("v = 'ab' AND id < 3")
      val varcharOffers = offeredFilters(varchar)
      assert(varcharOffers.exists(_.contains("id")), varcharOffers)
      assert(!varcharOffers.exists(o => o.contains(CharVarcharFilterData.checkMarker) ||
        o.contains("v")), varcharOffers)
      checkAnswer(varchar, Row(1))
      // An ANSI division may fail, so nothing that could hide its error is offered.
      val df = query("c = 'abc  ' AND id / (id - 9) < 100")
      val offered = offeredFilters(df)
      assert(!offered.exists(_.contains(CharVarcharFilterData.checkMarker)), offered)
      assert(failsLengthCheck(df))
    }
  }

  test("SPARK-62679: checked CHAR pushdown uses the analyzed read mode") {
    withSQLConf(scanOn, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      for (checked <- Seq(false, true)) {
        val df = withSQLConf(standard -> checked.toString) {
          // A pruning reader can acquire a first-class CHAR encoder if the config changes.
          // Use an unpruned reader to isolate the analyzed choice between padding and checking.
          val query = filterSource("unpruned").filter("c = 'abc  '").select("id")
          query.queryExecution.assertAnalyzed()
          query
        }
        withSQLConf(standard -> (!checked).toString) {
          val offered = offeredFilters(df)
          assert(offered.exists(_.contains(CharVarcharFilterData.checkMarker)) == checked, offered)
          assert(offeredPadding(offered) == !checked, offered)
          checkAnswer(df, if (checked) Seq(Row(5)) else Nil)
        }
      }
    }
  }

  test("SPARK-62679: checked CHAR pushdown excludes VARCHAR, nested CHAR and V1 filters") {
    withSQLConf(scanOn, standard -> "true", SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      for ((mode, condition, id) <- Seq(
          ("v2", "v = 'ab'", 1), ("v2", "s.f = 'a    '", 2), ("v1", "c = 'abc  '", 5))) {
        val df = filterSource(mode).filter(condition).select("id")
        val offered = offeredFilters(df)
        assert(offered.isEmpty, (condition, offered))
        checkAnswer(df, Row(id))
      }
    }
  }

  test("SPARK-62679: a rejected checked CHAR filter is not retried on raw partition keys") {
    withSQLConf(scanOn, standard -> "true", SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
      val df = filterSource("partition").filter("id > 3 AND c = 'abc  '").select("id", "c")
      val scan = batchScanOf(df).scan.asInstanceOf[CharVarcharFilterScan]
      assert(scan.offered.exists(_.contains(CharVarcharFilterData.checkMarker)), scan.offered)
      val retried = scan.conditions.collect { case CharPartitionMatches(p) =>
        p.references().toSeq.flatMap(_.fieldNames())
      }.flatten
      assert(retried == Seq("id"), retried)
      // The raw partition key for row 5 has three trailing blanks, not two.
      checkAnswer(df, Row(5, "abc  "))
    }
  }

  test("SPARK-62679: collated CHAR supports checked null tests but not comparisons") {
    withSQLConf(scanOn, standard -> "true", SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
        SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "1") {
      val cases = Seq(
        ("c IS NULL", true, Seq(4)),
        ("c IS NOT NULL", true, Seq(1, 2, 3, 5, 6, 7)),
        ("c = 'ABC  '", false, Seq(5)),
        ("c IN ('ABC  ', 'ZZZZZ')", false, Seq(5)))
      for ((cond, push, ids) <- cases) {
        val df = filterSource("collated").filter(cond).select("id")
        val offered = offeredFilters(df)
        if (push) {
          assert(offered.exists(_.contains(CharVarcharFilterData.checkMarker)), (cond, offered))
        } else {
          assert(offered.isEmpty, (cond, offered))
        }
        checkAnswer(df, ids.map(Row(_)))
      }
    }
  }

  test("SPARK-62679: a mixed OR is not offered as a checked CHAR predicate") {
    for (flag <- Seq(scanOff, scanOn)) {
      withSQLConf(flag, standard -> "true", SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
        val df = filterSource("v2").filter("c = 'abc  ' OR id = 2").select("id")
        val offered = offeredFilters(df)
        assert(offered.isEmpty, (flag, offered))
        checkAnswer(df, Seq(Row(2), Row(5)))
      }
    }
  }

  test("SPARK-62679: checked CHAR pruning cannot skip an earlier division error") {
    withSQLConf(scanOn, standard -> "true", SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
        SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> "true") {
      // Row 1 does not match the CHAR equality. Pruning it would hide the division by zero.
      val source = filterSource("v2")
      val eq = "c = 'abc  '"
      val control = source.filter(eq).select("id")
      val accepted = batchScanOf(control).scan.asInstanceOf[CharVarcharFilterScan].conditions
      assert(accepted.contains(CharCheckedEquals(5, "abc  ")), accepted)
      checkAnswer(control, Row(5))
      val df = source.filter(s"1 DIV (id - 1) > 0 AND $eq").select("id")
      assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
      assert(!offeredFilters(df).exists(_.contains(CharVarcharFilterData.checkMarker)))
      val err = intercept[org.apache.spark.SparkArithmeticException](df.collect())
      assert(err.getCondition == "DIVIDE_BY_ZERO")
    }
  }

  test("a partially pushed CHAR predicate is rechecked on normalized values") {
    withSQLConf(scanOn) {
      val df = filterSource("partial").filter("c = 'a'").select("id")
      assert(offeredPadding(offeredFilters(df)))
      val filter = df.queryExecution.sparkPlan.collectFirst { case f: FilterExec => f.condition }
        .getOrElse(fail(s"missing residual in ${df.queryExecution.sparkPlan}"))
      assert(filter.exists {
        case EqualTo(CharVarcharUtils.ReadSidePadding(a: AttributeReference, 5), Literal(v, _)) =>
          a.name == "c" && v == UTF8String.fromString("a    ")
        case _ => false
      }, filter)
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
    withSQLConf(scanOn, SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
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
    withSQLConf(scanOn, SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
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

private trait SingleRowReaderFactory extends PartitionReaderFactory {
  def row: InternalRow
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] =
    new PartitionReader[InternalRow] {
      private var ready = true
      override def next(): Boolean = {
        val result = ready
        ready = false
        result
      }
      override def get(): InternalRow = row
      override def close(): Unit = ()
    }
}

private object LazyCharRowReaderFactory extends SingleRowReaderFactory {
  override def row: InternalRow = new GenericInternalRow(2) {
    override protected def genericGet(i: Int): Any = {
      require(i == 0, "read an unrequested payload")
      UTF8String.fromString("a")
    }
  }
}

private class CompetingGetters(nested: Boolean, standard: Boolean, failNullCheck: Boolean)
  extends SingleRowReaderFactory {
  override def row: InternalRow = {
    val struct = new GenericInternalRow(Array[Any](0)) {
      override def getInt(i: Int): Int = "bad".toInt
    }
    new GenericInternalRow(Array[Any](if (nested) struct else 0, UTF8String.fromString("abc"))) {
      override def getInt(i: Int): Int = "bad".toInt
      override def isNullAt(i: Int): Boolean = {
        if (i == 1 && failNullCheck) throw new IllegalStateException("CHAR null check")
        false
      }
      override def getUTF8String(i: Int): UTF8String = {
        if (!standard) throw new IllegalStateException("CHAR getter")
        super.getUTF8String(i)
      }
    }
  }
}

private class WholeRowLayoutTable(first: DataType, factory: PartitionReaderFactory)
  extends SimpleBatchTable {
  override def schema(): StructType = new StructType().add("n", first).add("c", CharType(2))
  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    new SimpleScanBuilder {
      override def readSchema(): StructType = new StructType().add("n", first).add("c", StringType)
      override def columnarSupportMode(): Scan.ColumnarSupportMode =
        Scan.ColumnarSupportMode.UNSUPPORTED
      override def planInputPartitions(): Array[InputPartition] = Array(RangeInputPartition(0, 1))
      override def createReaderFactory(): PartitionReaderFactory = factory
    }
}

// Row 0 has an overlong CHAR. Decoding the INT fails on either that row or the next one.
private class CompetingReadFailuresFactory(badIntRow: Int) extends PartitionReaderFactory {
  private def text(i: Int): UTF8String = UTF8String.fromString(if (i == 0) "abc" else "x")
  private def number(i: Int): Int = (if (i == badIntRow) "bad" else "42").toInt

  def row(i: Int): InternalRow = new GenericInternalRow(Array[Any](text(i), 0)) {
    override def getInt(ordinal: Int): Int = number(i)
  }

  override def createReader(partition: InputPartition): PartitionReader[InternalRow] =
    new PartitionReader[InternalRow] {
      private var index = -1
      override def next(): Boolean = {
        index += 1
        index < 2
      }
      override def get(): InternalRow = row(index)
      override def close(): Unit = ()
    }

  override def supportColumnarReads(partition: InputPartition): Boolean = true
  override def createColumnarReader(partition: InputPartition): PartitionReader[ColumnarBatch] =
    new PartitionReader[ColumnarBatch] {
      private var index = -1
      override def next(): Boolean = {
        index += 1
        index == 0
      }
      override def get(): ColumnarBatch = {
        val c = new ConstantColumnVector(2, StringType) {
          override def getUTF8String(i: Int): UTF8String = text(i)
        }
        val n = new ConstantColumnVector(2, IntegerType) {
          override def getInt(i: Int): Int = number(i)
        }
        new ColumnarBatch(Array[ColumnVector](c, n), 2)
      }
      override def close(): Unit = ()
    }
}

private class CompetingReadFailuresTable(kind: String, badIntRow: Int) extends SimpleBatchTable {
  override def schema(): StructType = StructType.fromDDL("c CHAR(2), n INT")
  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    val read = StructType.fromDDL("c STRING, n INT")
    val factory = new CompetingReadFailuresFactory(badIntRow)
    kind match {
      case "local" => () => new LocalScan {
        override def readSchema(): StructType = read
        override def rows(): Array[InternalRow] = Array.tabulate(2)(factory.row)
      }
      case "v1" => () => new V1Scan {
        override def readSchema(): StructType = read
        override def toV1TableScan[T <: BaseRelation with TableScan](context: SQLContext): T = {
          new BaseRelation with TableScan {
            override def sqlContext: SQLContext = context
            override def schema: StructType = read
            override def needConversion: Boolean = false
            override def buildScan(): RDD[Row] =
              context.sparkContext.parallelize(Seq(factory.row(0), factory.row(1)), 1)
                .asInstanceOf[RDD[Row]]
          }.asInstanceOf[T]
        }
      }
      case _ => new SimpleScanBuilder {
        override def readSchema(): StructType = read
        override def planInputPartitions(): Array[InputPartition] = Array(RangeInputPartition(0, 2))
        override def createReaderFactory(): PartitionReaderFactory = factory
        override def columnarSupportMode(): Scan.ColumnarSupportMode = kind match {
          case "row" => Scan.ColumnarSupportMode.UNSUPPORTED
          case "columnar" => Scan.ColumnarSupportMode.SUPPORTED
          case "partition-defined" => Scan.ColumnarSupportMode.PARTITION_DEFINED
        }
      }
    }
  }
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

/** A V1 fallback that filters stored values before returning external Rows. */
private class FilteringExternalRowTable(v2: Boolean) extends CharVarcharV1ScanTable {
  private val rowSchema = StructType.fromDDL("c CHAR(3), v VARCHAR(1), id INT")
  override def schema(): StructType = rowSchema

  private def scan(keep: Row => Boolean): Scan = new V1Scan {
    override def readSchema(): StructType = rowSchema
    override def toV1TableScan[T <: BaseRelation with TableScan](context: SQLContext): T = {
      new BaseRelation with TableScan {
        override def sqlContext: SQLContext = context
        override def schema: StructType = rowSchema
        override def buildScan(): RDD[Row] =
          context.sparkContext.parallelize(Seq(Row(null, "too long", null), Row("x", "y", 1))
            .filter(keep))
      }.asInstanceOf[T]
    }
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = if (v2) {
    new SupportsPushDownV2Filters {
      private var pushed = Array.empty[Predicate]
      override def pushPredicates(filters: Array[Predicate]): Array[Predicate] = {
        val (accepted, rest) = filters.partition(p =>
          Set("IS_NULL", "IS_NOT_NULL").contains(p.name()) &&
            p.children().head.isInstanceOf[NamedReference])
        pushed = accepted
        rest
      }
      override def pushedPredicates(): Array[Predicate] = pushed
      override def build(): Scan = scan { row =>
        pushed.forall { p =>
          val i = rowSchema.fieldIndex(p.references().head.fieldNames().head)
          row.isNullAt(i) == (p.name() == "IS_NULL")
        }
      }
    }
  } else {
    new SupportsPushDownCatalystFilters {
      private var predicates = Seq.empty[Expression]
      override def pushFilters(filters: Seq[Expression]): Seq[Expression] = {
        predicates = filters
        Nil
      }
      override def pushedFilters: Array[Predicate] =
        predicates.flatMap(DataSourceV2Strategy.translateFilterV2).toArray
      override def build(): Scan = {
        val bound = predicates.map(_.transform {
          case a: AttributeReference =>
            BoundReference(rowSchema.fieldIndex(a.name), a.dataType, a.nullable)
        })
        scan { row =>
          val raw = InternalRow(UTF8String.fromString(row.getString(0)),
            UTF8String.fromString(row.getString(1)), row.get(2))
          bound.forall(_.eval(raw) == true)
        }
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

    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
      class Builder extends SupportsPushDownV2Filters {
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
      if (options.getBoolean("pruneColumns", false)) {
        new Builder with SupportsPushDownRequiredColumns {
          // Keep the full schema, including the reported CHAR type used by the external encoder.
          override def pruneColumns(requiredSchema: StructType): Unit = ()
        }
      } else {
        new Builder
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
        private var originalFilters = Seq.empty[Expression]

        override def pushFilters(filters: Seq[Expression]): Seq[Expression] = {
          originalFilters = filters
          filters
        }

        override def inferredFilters: Seq[InferredFilter] = Seq(
          IsNotNull(AttributeReference("id", IntegerType)()),
          IsNotNull(AttributeReference("c", StringType)()))
          .map(InferredFilter(_, originalFilters))

        override def pushedFilters: Array[Predicate] = Array.empty

        override def build(): Scan = new CharVarcharColumnarScan
      }
    }
  }
}

/** The table of the V2 filter sources: raw CHAR values, with a CHAR field in a struct. */
object CharVarcharFilterData {
  def schemaFor(c: CharType): StructType = new StructType().add("id", "int").add("c", c)
    .add("v", VarcharType(3)).add("s", new StructType().add("f", CharType(5)))
  val schema: StructType = schemaFor(CharType(5))
  val checkMarker = "CHAR_READ_SIDE_CHECK"
  val emoji: String = Character.toString(0x1F600)

  private def u(s: String): UTF8String = UTF8String.fromString(s)

  val rows: Seq[InternalRow] = Seq(
    InternalRow(1, u("ab"), u("ab"), InternalRow(u("ab"))),
    InternalRow(2, u("a"), u("abc"), InternalRow(u("a"))),
    InternalRow(3, u("abcde"), u("x"), InternalRow(u("abcde"))),
    InternalRow(4, null, null, null),
    InternalRow(5, u("abc   "), null, null),
    InternalRow(6, u(emoji), null, null),
    InternalRow(7, u("      "), null, null))

  val malformedRow: InternalRow = InternalRow(8, u("abcdeX"), null, null)
}

/** A condition that a source evaluates on the raw rows. */
sealed trait CharVarcharFilterCondition extends Serializable
case object CharIsNotNull extends CharVarcharFilterCondition
case class CharNullOrInvalid(length: Int) extends CharVarcharFilterCondition
case class CharPaddedEquals(length: Int, value: String) extends CharVarcharFilterCondition
case class CharCheckedEquals(length: Int, value: String) extends CharVarcharFilterCondition
case class CharPartitionMatches(predicate: PartitionPredicate) extends CharVarcharFilterCondition

/**
 * A source of raw CHAR values whose scan builder takes the filters as the option `mode` says:
 * `v2` handles equalities on the padded or checked column. `partial` prunes nonmatches
 * conservatively and returns the equality for Spark to recheck. `v2reject` rejects both
 * markers; `unpruned` is like `v2` without column pruning. `v1` rejects V1 filters.
 * `partition` accepts only second-pass predicates on its raw partition keys; `collated` gives c a
 * case-insensitive collation.
 */
class CharVarcharFilterTableProvider extends SimpleTableProvider {
  override def getTable(options: CaseInsensitiveStringMap): Table = {
    new CharVarcharFilterTable(options.getOrDefault("mode", "v2"),
      options.getBoolean("malformed", false))
  }
}

class CharVarcharFilterTable(mode: String, malformed: Boolean) extends Table with SupportsRead {
  override def name(): String = "char-varchar-filter"

  override def schema(): StructType = if (mode == "collated") {
    CharVarcharFilterData.schemaFor(CharType(5, "UTF8_LCASE"))
  } else {
    CharVarcharFilterData.schema
  }

  override def partitioning(): Array[Transform] = if (mode == "partition") {
    Array(Expressions.identity("id"), Expressions.identity("c"))
  } else {
    Array.empty
  }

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

      override def build(): Scan =
        new CharVarcharFilterScan(offered, Seq.empty, schema(), malformed)
    }
    case "unpruned" => new FilterBuilder
    case _ => new FilterBuilder with SupportsPushDownRequiredColumns {
      override def pruneColumns(requiredSchema: StructType): Unit = {
        required = requiredSchema
      }
    }
  }

  private class FilterBuilder extends SupportsPushDownV2Filters {
    private var pushed = Array.empty[Predicate]
    private var conditions = Seq.empty[CharVarcharFilterCondition]
    private var offered = Seq.empty[String]
    protected var required: StructType = schema()

    override def supportsIterativePushdown(): Boolean = mode == "partition"

    override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
      offered ++= predicates.toSeq.map(_.toString)
      val (accepted, rejected) = predicates.partition(toCondition(_).isDefined)
      pushed ++= accepted
      conditions ++= accepted.toSeq.flatMap(toCondition).map {
        case _: CharPaddedEquals | _: CharCheckedEquals if mode == "partial" => CharIsNotNull
        case other => other
      }
      if (mode == "partial") rejected ++ accepted.filter(_.name() == "=") else rejected
    }

    override def pushedPredicates(): Array[Predicate] = pushed

    override def build(): Scan =
      new CharVarcharFilterScan(offered, conditions, required, malformed)

    private def toCondition(p: Predicate): Option[CharVarcharFilterCondition] = p match {
      case part: PartitionPredicate => Some(CharPartitionMatches(part))
      case _ if mode == "partition" => None
      case _ => dataCondition(p)
    }

    private def dataCondition(p: Predicate): Option[CharVarcharFilterCondition] = {
      def width(e: V2Expression, marker: String): Option[Int] = e match {
        case g: GeneralScalarExpression if mode != "v2reject" && g.name() == marker =>
          g.children().toSeq match {
            case Seq(r: NamedReference, LiteralValue(n: Int, IntegerType),
                LiteralValue(pad: UTF8String, StringType))
                if r.fieldNames().toSeq == Seq("c") && pad.toString == " " => Some(n)
            case _ => None
          }
        case _ => None
      }
      (p.name(), p.children().toSeq) match {
        case ("=", Seq(col, LiteralValue(v: UTF8String, _))) =>
          width(col, CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING)
            .map(CharPaddedEquals(_, v.toString)).orElse {
              width(col, CharVarcharFilterData.checkMarker).map(CharCheckedEquals(_, v.toString))
            }
        case ("IS_NULL", Seq(col)) =>
          width(col, CharVarcharFilterData.checkMarker).map(CharNullOrInvalid.apply)
        case ("IS_NOT_NULL", Seq(r: NamedReference)) if r.fieldNames().toSeq == Seq("c") =>
          Some(CharIsNotNull)
        case ("IS_NOT_NULL", Seq(col)) =>
          width(col, CharVarcharFilterData.checkMarker).map(_ => CharIsNotNull)
        case _ => None
      }
    }
  }
}

class CharVarcharFilterScan(
    val offered: Seq[String],
    val conditions: Seq[CharVarcharFilterCondition],
    required: StructType,
    malformed: Boolean) extends Scan with Batch {
  // With first-class types off, report STRING with the declared type in the metadata.
  override def readSchema(): StructType = {
    CharVarcharUtils.replaceCharVarcharWithStringInSchema(required)
  }

  override def toBatch: Batch = this

  override def planInputPartitions(): Array[InputPartition] = Array(new InputPartition {})

  override def createReaderFactory(): PartitionReaderFactory = {
    val ordinals = required.map(f => CharVarcharFilterData.schema.fieldIndex(f.name))
    new CharVarcharFilterReaderFactory(conditions, ordinals, malformed)
  }
}

/** Returns the raw rows that satisfy the conditions, which it evaluates on the raw values. */
class CharVarcharFilterReaderFactory(
    conditions: Seq[CharVarcharFilterCondition],
    ordinals: Seq[Int],
    malformed: Boolean) extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val data = CharVarcharFilterData.rows
    val rows = (if (malformed) data :+ CharVarcharFilterData.malformedRow else data).iterator
    val matching = rows.filter { row =>
      conditions.forall {
        case CharIsNotNull => !row.isNullAt(1)
        case CharPartitionMatches(p) => p.eval(InternalRow(row.getInt(0), row.getUTF8String(1)))
        case CharNullOrInvalid(length) =>
          // A source-side conversion to NULL can also admit an invalid row for IS NULL.
          row.isNullAt(1) || row.getUTF8String(1).trimRight().numChars() > length
        case CharPaddedEquals(length, value) =>
          !row.isNullAt(1) &&
            CharVarcharCodegenUtils.readSidePadding(row.getUTF8String(1), length).toString == value
        case CharCheckedEquals(length, value) =>
          // RPAD computes the checked value for every valid input. For invalid input it may
          // truncate a nonblank suffix and return a candidate that Spark still has to check.
          val raw = row.getUTF8String(1)
          raw != null && raw.rpad(length, UTF8String.fromString(" ")).toString == value
      }
    }
    new PartitionReader[InternalRow] {
      override def next(): Boolean = matching.hasNext

      override def get(): InternalRow = {
        val row = matching.next()
        InternalRow.fromSeq(ordinals.map(i => row.get(i, CharVarcharFilterData.schema(i).dataType)))
      }

      override def close(): Unit = {}
    }
  }
}
