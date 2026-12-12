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

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, CharVarcharReadMode, CharVarcharReadNormalization, GenericArrayData, NormalizedColumn}
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, Identifier, SupportsRead, Table, TableCapability, TableInfo}
import org.apache.spark.sql.connector.read.{LocalScan, Scan, ScanBuilder, SupportsPushDownRequiredColumns}
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{CharType, StringType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class LocalScanSuite extends SharedSparkSession {
  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.set(SQLConf.DEFAULT_CATALOG.key, "testcat")
    spark.conf.set("spark.sql.catalog.testcat", classOf[TestLocalScanCatalog].getName)
    sql("CREATE TABLE testcat.tbl(i int)")
  }

  override def afterAll(): Unit = {
    spark.conf.unset(SQLConf.DEFAULT_CATALOG.key)
    spark.conf.unset("spark.sql.catalog.testcat")
    super.afterAll()
  }

  test("full scan") {
    val df = spark.table("testcat.tbl")
    assert(df.schema == TestLocalScanTable.schema)

    val localScan = df.queryExecution.executedPlan.collect {
      case s: LocalTableScanExec => s
    }
    assert(localScan.length == 1)
    checkAnswer(df, TestLocalScanTable.data.map(Row(_)))
  }

  test("local scan rows and pattern matches expose the same lazy scan output") {
    val input = InternalRow(UTF8String.fromString("a"))
    val rows = Seq(input)
    val plain = LocalTableScanExec(Seq(AttributeReference("c", StringType)()), rows, None)
    val LocalTableScanExec(_, plainRows, _, _) = plain
    // Connect can stream these rows directly, without copying them to UnsafeRows first.
    assert(plainRows eq rows)
    assert(plain.rows eq rows)

    val normalization = CharVarcharReadNormalization(
      CharVarcharReadMode.Padding, Seq(NormalizedColumn(0, CharType(2))))
    val padded = plain.copy(normalization = Some(normalization))
    val LocalTableScanExec(_, paddedRows, _, _) = padded
    assert(paddedRows.size == 1)

    // Extracting the rows and checking their count must not evaluate row getters.
    input.update(0, UTF8String.fromString("b"))
    assert(paddedRows.head.getUTF8String(0).toString == "b ")
    assert(padded.rows.head eq paddedRows.head)
    assert(padded.executeCollect().head eq paddedRows.head)

    // Even a zero-limit tail materializes the local input before taking the suffix.
    val fresh = padded.copy()
    assert(fresh.executeTail(0).isEmpty)
    input.update(0, UTF8String.fromString("c"))
    assert(fresh.executeTail(1).head.getUTF8String(0).toString == "b ")
  }

  test("a non-pruning local scan keeps its complete positional row") {
    val table = new TestLocalScanTable("positional") {
      override def schema(): StructType = StructType.fromDDL("a INT, b INT")
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = () =>
        new LocalScan {
          override def readSchema(): StructType = StructType.fromDDL("A INT, B INT")
          override def rows(): Array[InternalRow] = Array(InternalRow(11, 22))
        }
    }
    for (flag <- Seq(false, true)) {
      withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> flag.toString,
          SQLConf.CASE_SENSITIVE.key -> "false") {
        val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None)).select("b")
        checkAnswer(df, Row(22))
        val local = df.queryExecution.executedPlan.collectFirst { case s: LocalTableScanExec => s }
        // Connect can send the local rows directly. Their layout must always match local.output.
        assert(local.map(_.output.map(_.name)).contains(Seq("a", "b")))
      }
    }
  }

  private def pruningTable(declared: String, reported: String, value: Any): Table =
    new TestLocalScanTable("pruning") {
      override def schema(): StructType = new StructType().add("n", declared)
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new SupportsPushDownRequiredColumns {
          // This reader does not honor nested pruning and reports its own field order.
          override def pruneColumns(required: StructType): Unit = ()
          override def build(): Scan = new LocalScan {
            override def readSchema(): StructType = new StructType().add("n", reported)
            override def rows(): Array[InternalRow] = Array(InternalRow(value))
          }
        }
    }

  private def withCharRead(
      inScan: Boolean,
      standard: Boolean = false,
      preserve: Boolean = false)(f: => Unit): Unit = {
    withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
      // The test session excludes ConvertToLocalRelation; direct reads require ordinary rules.
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "",
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> preserve.toString,
      SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
      SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
      SQLConf.PLAN_CHANGE_VALIDATION.key -> "true")(f)
  }

  test("normalizing a pruned local scan tolerates a collated STRING beside a CHAR") {
    val table = pruningTable("STRUCT<c: CHAR(2), s: STRING>",
      "STRUCT<c: STRING, s: STRING COLLATE UTF8_LCASE>",
      InternalRow(UTF8String.fromString("a"), UTF8String.fromString("Z")))
    for (inScan <- Seq(false, true)) {
      withCharRead(inScan) {
        val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
        val query = df.selectExpr("n.c", "collation(n.s)")
        val scan = query.queryExecution.sparkPlan.collectFirst {
          case s: LocalTableScanExec => s
        }.get
        assert(scan.normalization.isEmpty)
        checkAnswer(query, Row("a ", "SYSTEM.BUILTIN.UTF8_BINARY"))
      }
    }
  }

  test("a pruning reader's field order does not change whole normalized values") {
    val declared = "STRUCT<a: CHAR(2), b: STRING>"
    val reported = "STRUCT<b: STRING, a: STRING>"
    val read = InternalRow(UTF8String.fromString("B"), UTF8String.fromString("A"))
    val expected = Row("A ", "B")
    val structs = new GenericArrayData(Array(read))
    val ints = new GenericArrayData(Array(1))
    val cases = Seq(
      pruningTable(declared, reported, read) -> Row(expected),
      pruningTable(s"ARRAY<$declared>", s"ARRAY<$reported>", structs) -> Row(Seq(expected)),
      pruningTable(s"MAP<INT,$declared>", s"MAP<INT,$reported>",
        new ArrayBasedMapData(ints, structs)) -> Row(Map(1 -> expected)),
      pruningTable(s"MAP<$declared,INT>", s"MAP<$reported,INT>",
        new ArrayBasedMapData(structs, ints)) -> Row(Map(expected -> 1)))
    for (inScan <- Seq(false, true); (standard, preserve) <- Seq(
        (false, false), (false, true), (true, false))) {
      withCharRead(inScan, standard, preserve) {
        cases.foreach { case (table, result) =>
          val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
          // Both a bare nested read and a projected one keep the ordinary read projection.
          assert(df.queryExecution.sparkPlan.collectFirst {
            case s: LocalTableScanExec => s.normalization.isEmpty
          }.contains(true))
          checkAnswer(df, result)
          checkAnswer(df.selectExpr("n AS v"), result)
        }
        val scalar = pruningTable("CHAR(2)", "STRING", UTF8String.fromString("A"))
        val direct = Dataset.ofRows(spark, DataSourceV2Relation.create(scalar, None, None))
        assert(direct.queryExecution.sparkPlan.collectFirst {
          case s: LocalTableScanExec => s.normalization.isDefined
        }.contains(inScan && !standard))
        checkAnswer(direct, Row("A "))
      }
    }
  }
}

class TestLocalScanCatalog extends BasicInMemoryTableCatalog {
  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    val table = new TestLocalScanTable(ident.toString)
    tables.put(ident, table)
    table
  }
}

object TestLocalScanTable {
  val schema = new StructType().add("i", "int")
  val data = Seq(1, 2, 3)
}

class TestLocalScanTable(override val name: String) extends Table with SupportsRead {
  override def schema(): StructType = TestLocalScanTable.schema

  override def capabilities(): java.util.Set[TableCapability] =
    java.util.EnumSet.of(TableCapability.BATCH_READ)

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    new TestLocalScanBuilder

  private class TestLocalScanBuilder extends ScanBuilder {
    override def build(): Scan = new TestLocalScan
  }

  private class TestLocalScan extends LocalScan {
    override def rows(): Array[InternalRow] = TestLocalScanTable.data.map(InternalRow(_)).toArray

    override def readSchema(): StructType = TestLocalScanTable.schema
  }
}
