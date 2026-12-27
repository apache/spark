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

import org.apache.spark.SparkRuntimeException
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, QueryTest, Row, SQLContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, IsNotNull}
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, RowDataSourceScanExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{BaseRelation, CatalystScan, EqualTo, Filter,
  IsNotNull => SourceIsNotNull, PrunedFilteredScan, PrunedScan, SchemaRelationProvider, TableScan}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StructType
import org.apache.spark.unsafe.types.UTF8String

/**
 * Checks the scan of a legacy source, which is planned as RowDataSourceScanExec, and normalizes
 * the CHAR and VARCHAR values it returns, instead of the projection that ApplyCharTypePadding
 * inserts above the scan.
 */
class CharVarcharRowScanNormalizationSuite extends QueryTest with SharedSparkSession {

  private val scanOn = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true"
  private val scanOff = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false"

  private val defaultValues = Seq((1, "a", "ab"), (2, "ab", "abc"), (3, "abcde", "x"))

  // Declares the table t over the raw values of RawValuesSource, read through a source of `kind`.
  private def withRawTable(kind: String, values: Seq[(Int, String, String)])(f: => Unit): Unit = {
    RawValuesSource.values = values
    RawValuesSource.pushed = Nil
    RawValuesSource.catalystPreds = Nil
    withTable("t") {
      sql(s"CREATE TABLE t (id INT, c CHAR(5), v VARCHAR(3)) USING " +
        s"${classOf[RawValuesSource].getName} OPTIONS (kind '$kind')")
      f
    }
  }

  private def rowScanOf(df: DataFrame): RowDataSourceScanExec = {
    val plan = df.queryExecution.sparkPlan
    plan.collectFirst { case s: RowDataSourceScanExec => s }
      .getOrElse(fail(s"no row scan in:\n$plan"))
  }

  private def scanNormalizes(df: DataFrame): Boolean = rowScanOf(df).normalization.isDefined

  test("a PrunedFilteredScan returns normalized CHAR values, as the projection does") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable("internal", defaultValues) {
        val query = "SELECT id, c, v FROM t ORDER BY id"
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        assert(expected === Seq(Row(1, "a    ", "ab"), Row(2, "ab   ", "abc"),
          Row(3, "abcde", "x")))
        val df = sql(query)
        checkAnswer(df, expected)
        assert(scanNormalizes(df))
      }
    }
  }

  test("a TableScan returns normalized CHAR values") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable("table", defaultValues) {
        val df = sql("SELECT c FROM t WHERE id = 1")
        checkAnswer(df, Row("a    "))
        assert(scanNormalizes(df))
      }
    }
  }

  test("a TableScan without whole-stage codegen pads rows and counts them before filtering") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false") {
      withRawTable("table", defaultValues) {
        val df = sql("SELECT * FROM t WHERE length(c) = 5 AND id = 1")
        val scan = df.queryExecution.executedPlan match {
          case FilterExec(_, s: RowDataSourceScanExec) => s
          case plan => fail(s"expected a filter directly above the row scan:\n$plan")
        }
        assert(scan.normalization.isDefined)
        // The filter passes the scan's UnsafeRows through to collect without a projection.
        assert(df.collect().toSeq === Seq(Row(1, "a    ", "ab")))
        assert(scan.longMetric("numOutputRows").value === defaultValues.size.toLong)
      }
    }
  }

  test("standard semantics: a TableScan does not check a column that the query does not read") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withRawTable("table", Seq((1, "abcdefgh", "ab"))) {
        val expected = withSQLConf(scanOff) { sql("SELECT id FROM t").collect().toSeq }
        checkAnswer(sql("SELECT id FROM t"), expected)
        checkAnswer(sql("SELECT count(*) FROM t"), Row(1L))
        // The query reads c, so the scan checks it and the overlong value fails the query.
        val e = intercept[SparkRuntimeException] { sql("SELECT c FROM t").collect() }
        assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
      }
    }
  }

  test("a TableScan normalizes a column that only a filter reads") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable("table", defaultValues) {
        val query = "SELECT id FROM t WHERE c = 'a'"
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        val df = sql(query)
        checkAnswer(df, expected)
        assert(rowScanOf(df).normalization.map(_.columns.map(_.ordinal)) === Some(Seq(1)))
      }
    }
  }

  test("a CatalystScan returns normalized CHAR values") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable("catalyst", defaultValues) {
        val df = sql("SELECT c FROM t WHERE id = 2")
        checkAnswer(df, Row("ab   "))
        assert(scanNormalizes(df))
      }
    }
  }

  test("a source that converts its rows returns normalized CHAR values") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable("rows", defaultValues) {
        val query = "SELECT id, c, v FROM t ORDER BY id"
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        val df = sql(query)
        checkAnswer(df, expected)
        assert(scanNormalizes(df))
      }
    }
  }

  test("a PrunedScan normalizes its requested columns and reports them in EXPLAIN") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withRawTable("pruned", defaultValues) {
        val query = "SELECT c FROM t"
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        val df = sql(query)
        checkAnswer(df, expected)
        assert(expected.toSet === Set(Row("a    "), Row("ab   "), Row("abcde")))
        val scan = rowScanOf(df)
        assert(scan.normalization.isDefined)
        assert(scan.metadata("ReadSideNormalization") === "Padding(c)")
      }
    }
  }

  gridTest("a legacy scan only offers IS NOT NULL on a normalized CHAR column")(
      Seq("internal", "catalyst")) { kind =>
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true") {
      withRawTable(kind, defaultValues :+ (4, null, "v")) {
        // Cover both scanBuilder paths: c appears only in the filter, or also in the projection.
        for (columns <- Seq("id", "id, c")) {
          val query = s"SELECT $columns FROM t WHERE c = 'a'"
          val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
          val df = sql(query)
          checkAnswer(df, expected)
          assert(scanNormalizes(df))
          assert(df.queryExecution.sparkPlan.isInstanceOf[ProjectExec] === (columns == "id"))
          if (kind == "internal") {
            assert(RawValuesSource.pushed.filter(_.references.contains("c")) ===
              Seq(SourceIsNotNull("c")))
          } else {
            val onChar = RawValuesSource.catalystPreds.filter(_.references.exists(_.name == "c"))
            assert(onChar.collect { case IsNotNull(a: Attribute) => a.name } === Seq("c"))
            assert(onChar.size === 1)
          }
        }

        checkAnswer(sql("SELECT id FROM t WHERE c IS NULL"), Row(4))
        assert(RawValuesSource.pushed.forall(!_.references.contains("c")))
        assert(RawValuesSource.catalystPreds.forall(!_.references.exists(_.name == "c")))
      }
    }
  }

  test("a source-handled IS NOT NULL does not prune a column that the scan must check") {
    withSQLConf(scanOn, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withRawTable("internal", Seq((1, null, "ab"), (2, "abcdefgh", "ab"))) {
        val df = sql("SELECT id FROM t WHERE c IS NOT NULL")
        val scan = rowScanOf(df)
        assert(scan.handledFilters.contains(SourceIsNotNull("c")))
        assert(scan.output.exists(_.name == "c"))
        val e = intercept[SparkRuntimeException] { df.collect() }
        assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
      }
    }
  }

  test("a filter on a column that is not normalized is still pushed to the source") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable("internal", defaultValues) {
        val df = sql("SELECT c FROM t WHERE id = 2")
        checkAnswer(df, Row("ab   "))
        assert(scanNormalizes(df))
        assert(RawValuesSource.pushed.contains(EqualTo("id", 2)))
      }
    }
  }

  test("a scan without CHAR or VARCHAR columns is not normalized") {
    withSQLConf(scanOn) {
      withRawTable("internal", defaultValues) {
        val df = sql("SELECT id FROM t WHERE id > 1")
        checkAnswer(df, Seq(Row(2), Row(3)))
        assert(!scanNormalizes(df))
        assert(!rowScanOf(df).metadata.contains("ReadSideNormalization"))
      }
    }
  }

  test("standard semantics: the scan checks an overlong source value that it reads") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true", scanOn,
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable("internal", Seq((1, "ab", "ab"), (2, "abcdefgh", "ab"))) {
        val df = sql("SELECT c FROM t WHERE id = 1")
        assert(scanNormalizes(df))
        val e = intercept[SparkRuntimeException](df.collect())
        assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
      }
    }
  }
}

/**
 * A source that stores raw values. The relations below return the raw values as they are, and
 * a relation that does not convert its rows gets no padding from the conversion, so the scan
 * must do it.
 */
class RawValuesSource extends SchemaRelationProvider {
  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      schema: StructType): BaseRelation = {
    parameters.getOrElse("kind", "rows") match {
      case "rows" => new RawValuesRelation(schema)(sqlContext)
      case "internal" => new RawInternalRelation(schema)(sqlContext)
      case "pruned" => new RawPrunedRelation(schema)(sqlContext)
      case "table" => new RawTableRelation(schema)(sqlContext)
      case "catalyst" => new RawCatalystRelation(schema)(sqlContext)
    }
  }
}

object RawValuesSource {
  @volatile var values: Seq[(Int, String, String)] = Nil
  @volatile var pushed: Seq[Filter] = Nil
  @volatile var catalystPreds: Seq[Expression] = Nil

  // The raw values of one row, in the order of the columns, as Java objects.
  def rawValues(columns: Seq[String], id: Int, c: String, v: String): Seq[Any] = {
    columns.map {
      case "id" => id
      case "c" => c
      case "v" => v
    }
  }

  // The same values as Catalyst values: strings are UTF8String.
  def internalValues(columns: Seq[String], id: Int, c: String, v: String): InternalRow = {
    InternalRow.fromSeq(rawValues(columns, id, c, v).map {
      case s: String => UTF8String.fromString(s)
      case other => other
    })
  }
}

class RawValuesRelation(override val schema: StructType)(
    @transient val sqlContext: SQLContext) extends BaseRelation with PrunedFilteredScan {

  override def buildScan(requiredColumns: Array[String], filters: Array[Filter]): RDD[Row] = {
    RawValuesSource.pushed = filters.toSeq
    sqlContext.sparkContext.parallelize(RawValuesSource.values.map { case (id, c, v) =>
      Row.fromSeq(RawValuesSource.rawValues(requiredColumns.toSeq, id, c, v))
    })
  }
}

class RawInternalRelation(override val schema: StructType)(
    @transient val sqlContext: SQLContext) extends BaseRelation with PrunedFilteredScan {

  override def needConversion: Boolean = false

  override def unhandledFilters(filters: Array[Filter]): Array[Filter] =
    filters.filterNot(_ == SourceIsNotNull("c"))

  override def buildScan(requiredColumns: Array[String], filters: Array[Filter]): RDD[Row] = {
    RawValuesSource.pushed = filters.toSeq
    val rows = if (filters.contains(SourceIsNotNull("c"))) {
      RawValuesSource.values.filter(_._2 != null)
    } else {
      RawValuesSource.values
    }
    sqlContext.sparkContext.parallelize(rows.map { case (id, c, v) =>
      RawValuesSource.internalValues(requiredColumns.toSeq, id, c, v)
    }).asInstanceOf[RDD[Row]]
  }
}

class RawPrunedRelation(override val schema: StructType)(
    @transient val sqlContext: SQLContext) extends BaseRelation with PrunedScan {

  override def buildScan(requiredColumns: Array[String]): RDD[Row] = {
    sqlContext.sparkContext.parallelize(RawValuesSource.values.map { case (id, c, v) =>
      Row.fromSeq(RawValuesSource.rawValues(requiredColumns.toSeq, id, c, v))
    })
  }
}

class RawTableRelation(override val schema: StructType)(
    @transient val sqlContext: SQLContext) extends BaseRelation with TableScan {

  override def needConversion: Boolean = false

  override def buildScan(): RDD[Row] = {
    sqlContext.sparkContext.parallelize(RawValuesSource.values.map { case (id, c, v) =>
      RawValuesSource.internalValues(schema.fieldNames.toSeq, id, c, v)
    }).asInstanceOf[RDD[Row]]
  }
}

class RawCatalystRelation(override val schema: StructType)(
    @transient val sqlContext: SQLContext) extends BaseRelation with CatalystScan {

  override def needConversion: Boolean = false

  override def buildScan(requiredColumns: Seq[Attribute], filters: Seq[Expression]): RDD[Row] = {
    RawValuesSource.catalystPreds = filters
    val columns = requiredColumns.map(_.name)
    sqlContext.sparkContext.parallelize(RawValuesSource.values.map { case (id, c, v) =>
      RawValuesSource.internalValues(columns, id, c, v)
    }).asInstanceOf[RDD[Row]]
  }
}
