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
import org.apache.spark.sql.connector.catalog.{InMemoryBaseTable, InMemoryTableCatalog, SupportsRead, Table, TableCapability}
import org.apache.spark.sql.connector.read.{Batch, InputPartition, LocalScan, PartitionReader, PartitionReaderFactory, Scan, ScanBuilder, SupportsPushDownRequiredColumns, V1Scan}
import org.apache.spark.sql.execution.{FilterExec, RowDataSourceScanExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SimpleTableProvider
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{CharType, IntegerType, StringType, StructType, VarcharType}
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

  Seq(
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

  test("the scan does not normalize without a CHAR or VARCHAR read mode") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
      withRawTable {
        val df = sql("SELECT c FROM testcat.t ORDER BY id")
        checkAnswer(df, Seq(Row("ab"), Row("a"), Row("abcde")))
        assert(batchScanOf(df).charVarcharReadNormalization.isEmpty)
      }
    }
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
        val required = requiredSchema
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

  override def buildScan(): RDD[Row] = {
    val ordinals = requiredSchema.map(field => CharVarcharRawData.schema.fieldIndex(field.name))
    val rows = CharVarcharRawData.rows.map(row => Row.fromSeq(ordinals.map(row.get)))
    SparkSession.active.sparkContext.makeRDD(rows)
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
