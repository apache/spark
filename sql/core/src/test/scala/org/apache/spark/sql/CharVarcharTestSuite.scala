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

import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean

import scala.util.Try

import org.apache.logging.log4j.Level

import org.apache.spark.{SparkConf, SparkException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.{InternalRow, QualifiedTableName, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistry, UnresolvedRelation}
import org.apache.spark.sql.catalyst.analysis.resolver.ResolverGuard
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{
  Alias, ArrayJoin, Attribute, AttributeReference, Cast, Concat, EqualTo, Expression, GreaterThan,
  In, InSet, KnownNotNull, Literal, ScalarSubquery, StringRPad, StringToMap, Upper
}
import org.apache.spark.sql.catalyst.expressions.Cast.toSQLId
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParseException}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate, AppendData, Filter, LogicalPlan, OneRowRelation, Project, Union, View
}
import org.apache.spark.sql.catalyst.util.{
  CharVarcharCodegenUtils, CharVarcharUtils, V2ExpressionBuilder
}
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.{
  RangeInputPartition, SchemaRequiredDataSource, SimpleBatchTable, SimpleScanBuilder,
  V2InMemoryRelationCatalog
}
import org.apache.spark.sql.connector.catalog.{
  CatalogManager, CatalogV2Util, Identifier, InMemoryPartitionTableCatalog,
  InMemoryRowLevelOperationTableCatalog, InMemoryTable, Table, TableProvider
}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read.{
  InputPartition, PartitionReader, PartitionReaderFactory, ScanBuilder
}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.command.{
  CreateDataSourceTableAsSelectCommand,
  DropTableCommand,
  InsertIntoDataSourceDirCommand
}
import org.apache.spark.sql.execution.datasources.{
  ApplyCharTypePadding, CatalogFileIndex, FileIndex, HadoopFsRelation, InMemoryFileIndex,
  LogicalRelation
}
import org.apache.spark.sql.execution.datasources.v2.{
  DataSourceV2Relation, DataSourceV2ScanRelation, PushDownUtils
}
import org.apache.spark.sql.functions
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.sources.{
  BaseRelation, InsertableRelation, SchemaRelationProvider, SimpleInsertSource, TableScan
}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.{DataSourceV2Test, SlowSQLTest}
import org.apache.spark.unsafe.types.UTF8String

// The base trait for char/varchar tests that need to be run with different table implementations.
trait CharVarcharTestSuite extends QueryTest {

  def format: String

  def checkColType(f: StructField, dt: DataType): Unit = {
    assert(f.dataType == CharVarcharUtils.replaceCharVarcharWithString(dt))
    assert(CharVarcharUtils.getRawType(f.metadata) == Some(dt))
  }

  def checkPlainResult(df: DataFrame, dt: String, insertVal: String): Unit = {
    val dataType = CatalystSqlParser.parseDataType(dt)
    checkColType(df.schema(1), dataType)
    dataType match {
      case c: CharType =>
        // char value will be padded if (<= len) or trimmed if (> len)
        val fixLenStr = if (insertVal != null) {
          insertVal.take(c.length).padTo(c.length, " ").mkString
        } else null
        checkAnswer(df, Row("1", fixLenStr))
      case v: VarcharType =>
        // varchar value will be remained if (<= len) or trimmed if (> len)
        val varLenStrWithUpperBound = if (insertVal != null) {
          insertVal.take(v.length)
        } else null
        checkAnswer(df, Row("1", varLenStrWithUpperBound))
    }
  }

  def assertLengthCheckFailure(query: String): Unit = {
    assertLengthCheckFailure(() => sql(query))
  }

  def assertLengthCheckFailure(func: () => Unit, limit: Int = 5): Unit = {
    checkError(
      exception = intercept[SparkRuntimeException](func()),
      condition = "EXCEED_LIMIT_LENGTH",
      parameters = Map("limit" -> limit.toString)
    )
  }

  test("apply char padding/trimming and varchar trimming: top-level columns") {
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable("t") {
        sql(s"CREATE TABLE t(i STRING, c $typ) USING $format")
        (0 to 5).map(n => "a" + " ".repeat(n)).foreach { v =>
          sql(s"INSERT OVERWRITE t VALUES ('1', '$v')")
          checkPlainResult(spark.table("t"), typ, v)
        }
        sql("INSERT OVERWRITE t VALUES ('1', null)")
        checkPlainResult(spark.table("t"), typ, null)
      }
    }
  }

  test("preserve char/varchar type info") {
    Seq(CharType(5), VarcharType(5)).foreach { typ =>
      for {
        char_varchar_as_string <- Seq(false, true)
        preserve_char_varchar <- Seq(false, true)
      } {
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> char_varchar_as_string.toString,
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> preserve_char_varchar.toString) {
          withTable("t") {
            val name = typ.typeName
            sql(s"CREATE TABLE t(i STRING, c $name) USING $format")
            val schema = spark.table("t").schema
            assert(schema.fields(0).dataType == StringType)
            val expectedType = if (preserve_char_varchar) typ else StringType
            assert(schema.fields(1).dataType == expectedType)
          }
        }
      }
    }
  }

  test("char type values should be padded or trimmed: partitioned columns") {
    // via dynamic partitioned columns
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c CHAR(5)) USING $format PARTITIONED BY (c)")
      (0 to 5).map(n => "a" + " ".repeat(n)).foreach { v =>
        sql(s"INSERT OVERWRITE t VALUES ('1', '$v')")
        checkPlainResult(spark.table("t"), "CHAR(5)", v)
      }
    }

    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c CHAR(5)) USING $format PARTITIONED BY (c)")
      (0 to 5).map(n => "a" + " ".repeat(n)).foreach { v =>
        // via dynamic partitioned columns with drop partition command
        sql(s"INSERT INTO t VALUES ('1', '$v')")
        checkPlainResult(spark.table("t"), "CHAR(5)", v)
        sql(s"ALTER TABLE t DROP PARTITION(c='a')")
        checkAnswer(spark.table("t"), Nil)

        // via static partitioned columns with drop partition command
        sql(s"INSERT INTO t PARTITION (c ='$v') VALUES ('1')")
        checkPlainResult(spark.table("t"), "CHAR(5)", v)
        sql(s"ALTER TABLE t DROP PARTITION(c='a')")
        checkAnswer(spark.table("t"), Nil)
      }
    }
  }

  test("char type values should not be padded when charVarcharAsString is true") {
    withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
      withTable("t") {
        sql(s"CREATE TABLE t(a STRING, b CHAR(5), c CHAR(5)) USING $format partitioned by (c)")
        sql("INSERT INTO t VALUES ('abc', 'abc', 'abc')")
        checkAnswer(sql("SELECT b FROM t WHERE b='abc'"), Row("abc"))
        checkAnswer(sql("SELECT b FROM t WHERE b in ('abc')"), Row("abc"))
        checkAnswer(sql("SELECT c FROM t WHERE c='abc'"), Row("abc"))
        checkAnswer(sql("SELECT c FROM t WHERE c in ('abc')"), Row("abc"))
      }
    }
  }

  test("varchar type values length check and trim: partitioned columns") {
    (0 to 5).foreach { n =>
      // SPARK-34192: we need to create a a new table for each round of test because of
      // trailing spaces in partition column will be treated differently.
      // This is because Mysql and Derby(used in tests) considers 'a' = 'a '
      // whereas others like (Postgres, Oracle) doesn't exhibit this problem.
      // see more at:
      // https://issues.apache.org/jira/browse/HIVE-13618
      // https://issues.apache.org/jira/browse/SPARK-34192
      withTable("t") {
        sql(s"CREATE TABLE t(i STRING, c VARCHAR(5)) USING $format PARTITIONED BY (c)")
        val v = "a" + " ".repeat(n)
        // via dynamic partitioned columns
        sql(s"INSERT INTO t VALUES ('1', '$v')")
        checkPlainResult(spark.table("t"), "VARCHAR(5)", v)
        sql(s"ALTER TABLE t DROP PARTITION(c='$v')")
        checkAnswer(spark.table("t"), Nil)

        // via static partitioned columns
        sql(s"INSERT INTO t PARTITION (c='$v') VALUES ('1')")
        checkPlainResult(spark.table("t"), "VARCHAR(5)", v)
        sql(s"ALTER TABLE t DROP PARTITION(c='$v')")
        checkAnswer(spark.table("t"), Nil)
      }
    }
  }

  test("oversize char/varchar values for alter table partition operations") {
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable("t") {
        sql(s"CREATE TABLE t(i STRING, c $typ) USING $format PARTITIONED BY (c)")
        Seq("ADD", "DROP").foreach { op =>
          assertLengthCheckFailure(s"ALTER TABLE t $op PARTITION(c='abcdef')")
        }
        assertLengthCheckFailure(
          "ALTER TABLE t PARTITION (c='abcdef') RENAME TO PARTITION (c='2')")
        assertLengthCheckFailure(
          "ALTER TABLE t PARTITION (c='1') RENAME TO PARTITION (c='abcdef')")
      }
    }
  }

  test("SPARK-34233: char/varchar with null value for partitioned columns") {
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable("t") {
        sql(s"CREATE TABLE t(i STRING, c $typ) USING $format PARTITIONED BY (c)")
        sql("INSERT INTO t VALUES ('1', null)")
        checkPlainResult(spark.table("t"), typ, null)
        sql("INSERT OVERWRITE t VALUES ('1', null)")
        checkPlainResult(spark.table("t"), typ, null)
        sql("INSERT OVERWRITE t PARTITION (c=null) VALUES ('1')")
        checkPlainResult(spark.table("t"), typ, null)
        sql("ALTER TABLE t DROP PARTITION(c=null)")
        checkAnswer(spark.table("t"), Nil)
      }
    }
  }

  test("char type values should be padded: nested in struct") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c STRUCT<c: CHAR(5)>) USING $format")
      sql("INSERT INTO t VALUES ('1', struct('a'))")
      checkAnswer(spark.table("t"), Row("1", Row("a" + " ".repeat(4))))
      checkColType(spark.table("t").schema(1), new StructType().add("c", CharType(5)))

      sql("INSERT OVERWRITE t VALUES ('1', null)")
      checkAnswer(spark.table("t"), Row("1", null))
      sql("INSERT OVERWRITE t VALUES ('1', struct(null))")
      checkAnswer(spark.table("t"), Row("1", Row(null)))
    }
  }

  test("char type values should be padded: nested in array") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c ARRAY<CHAR(5)>) USING $format")
      sql("INSERT INTO t VALUES ('1', array('a', 'ab'))")
      checkAnswer(spark.table("t"), Row("1", Seq("a" + " ".repeat(4), "ab" + " ".repeat(3))))
      checkColType(spark.table("t").schema(1), ArrayType(CharType(5)))

      sql("INSERT OVERWRITE t VALUES ('1', null)")
      checkAnswer(spark.table("t"), Row("1", null))
      sql("INSERT OVERWRITE t VALUES ('1', array(null))")
      checkAnswer(spark.table("t"), Row("1", Seq(null)))
    }
  }

  test("char type values should be padded: nested in map key") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c MAP<CHAR(5), STRING>) USING $format")
      sql("INSERT INTO t VALUES ('1', map('a', 'ab'))")
      checkAnswer(spark.table("t"), Row("1", Map(("a" + " ".repeat(4), "ab"))))
      checkColType(spark.table("t").schema(1), MapType(CharType(5), StringType))

      sql("INSERT OVERWRITE t VALUES ('1', null)")
      checkAnswer(spark.table("t"), Row("1", null))
    }
  }

  test("char type values should be padded: nested in map value") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c MAP<STRING, CHAR(5)>) USING $format")
      sql("INSERT INTO t VALUES ('1', map('a', 'ab'))")
      checkAnswer(spark.table("t"), Row("1", Map(("a", "ab" + " ".repeat(3)))))
      checkColType(spark.table("t").schema(1), MapType(StringType, CharType(5)))

      sql("INSERT OVERWRITE t VALUES ('1', null)")
      checkAnswer(spark.table("t"), Row("1", null))
      sql("INSERT OVERWRITE t VALUES ('1', map('a', null))")
      checkAnswer(spark.table("t"), Row("1", Map("a" -> null)))
    }
  }

  test("char type values should be padded: nested in both map key and value") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c MAP<CHAR(5), CHAR(10)>) USING $format")
      sql("INSERT INTO t VALUES ('1', map('a', 'ab'))")
      checkAnswer(spark.table("t"), Row("1", Map(("a" + " ".repeat(4), "ab" + " ".repeat(8)))))
      checkColType(spark.table("t").schema(1), MapType(CharType(5), CharType(10)))

      sql("INSERT OVERWRITE t VALUES ('1', null)")
      checkAnswer(spark.table("t"), Row("1", null))
    }
  }

  test("char type values should be padded: nested in struct of array") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c STRUCT<c: ARRAY<CHAR(5)>>) USING $format")
      sql("INSERT INTO t VALUES ('1', struct(array('a', 'ab')))")
      checkAnswer(spark.table("t"), Row("1", Row(Seq("a" + " ".repeat(4), "ab" + " ".repeat(3)))))
      checkColType(spark.table("t").schema(1),
        new StructType().add("c", ArrayType(CharType(5))))

      sql("INSERT OVERWRITE t VALUES ('1', null)")
      checkAnswer(spark.table("t"), Row("1", null))
      sql("INSERT OVERWRITE t VALUES ('1', struct(null))")
      checkAnswer(spark.table("t"), Row("1", Row(null)))
      sql("INSERT OVERWRITE t VALUES ('1', struct(array(null)))")
      checkAnswer(spark.table("t"), Row("1", Row(Seq(null))))
    }
  }

  test("char type values should be padded: nested in array of struct") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c ARRAY<STRUCT<c: CHAR(5)>>) USING $format")
      sql("INSERT INTO t VALUES ('1', array(struct('a'), struct('ab')))")
      checkAnswer(spark.table("t"),
        Row("1", Seq(Row("a" + " ".repeat(4)), Row("ab" + " ".repeat(3)))))
      checkColType(spark.table("t").schema(1),
        ArrayType(new StructType().add("c", CharType(5))))

      sql("INSERT OVERWRITE t VALUES ('1', null)")
      checkAnswer(spark.table("t"), Row("1", null))
      sql("INSERT OVERWRITE t VALUES ('1', array(null))")
      checkAnswer(spark.table("t"), Row("1", Seq(null)))
      sql("INSERT OVERWRITE t VALUES ('1', array(struct(null)))")
      checkAnswer(spark.table("t"), Row("1", Seq(Row(null))))
    }
  }

  test("char type values should be padded: nested in array of array") {
    withTable("t") {
      sql(s"CREATE TABLE t(i STRING, c ARRAY<ARRAY<CHAR(5)>>) USING $format")
      sql("INSERT INTO t VALUES ('1', array(array('a', 'ab')))")
      checkAnswer(spark.table("t"), Row("1", Seq(Seq("a" + " ".repeat(4), "ab" + " ".repeat(3)))))
      checkColType(spark.table("t").schema(1), ArrayType(ArrayType(CharType(5))))

      sql("INSERT OVERWRITE t VALUES ('1', null)")
      checkAnswer(spark.table("t"), Row("1", null))
      sql("INSERT OVERWRITE t VALUES ('1', array(null))")
      checkAnswer(spark.table("t"), Row("1", Seq(null)))
      sql("INSERT OVERWRITE t VALUES ('1', array(array(null)))")
      checkAnswer(spark.table("t"), Row("1", Seq(Seq(null))))
    }
  }

  private def testTableWrite(f: String => Unit): Unit = {
    withTable("t") { f("char") }
    withTable("t") { f("varchar") }
  }

  test("length check for input string values: top-level columns") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c $typeName(5)) USING $format")
      sql("INSERT INTO t VALUES (null)")
      checkAnswer(spark.table("t"), Row(null))
      assertLengthCheckFailure("INSERT INTO t VALUES ('123456')")
    }
  }

  test("length check for input string values: partitioned columns") {
    // DS V2 doesn't support partitioned table.
    if (!conf.contains(SQLConf.DEFAULT_CATALOG.key)) {
      val tableName = "t"
      testTableWrite { typeName =>
        sql(s"CREATE TABLE $tableName(i INT, c $typeName(5)) USING $format PARTITIONED BY (c)")
        sql(s"INSERT INTO $tableName VALUES (1, null)")
        checkAnswer(spark.table(tableName), Row(1, null))
        assertLengthCheckFailure(s"INSERT INTO $tableName VALUES (1, '123456')")
      }
    }
  }

  test("length check for input string values: nested in struct") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c STRUCT<c: $typeName(5)>) USING $format")
      sql("INSERT INTO t SELECT struct(null)")
      checkAnswer(spark.table("t"), Row(Row(null)))
      assertLengthCheckFailure("INSERT INTO t SELECT struct('123456')")
    }
  }

  test("length check for input string values: nested in array") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c ARRAY<$typeName(5)>) USING $format")
      sql("INSERT INTO t VALUES (array(null))")
      checkAnswer(spark.table("t"), Row(Seq(null)))
      assertLengthCheckFailure("INSERT INTO t VALUES (array('a', '123456'))")
    }
  }

  test("length check for input string values: nested in map key") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c MAP<$typeName(5), STRING>) USING $format")
      assertLengthCheckFailure("INSERT INTO t VALUES (map('123456', 'a'))")
    }
  }

  test("length check for input string values: nested in map value") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c MAP<STRING, $typeName(5)>) USING $format")
      sql("INSERT INTO t VALUES (map('a', null))")
      checkAnswer(spark.table("t"), Row(Map("a" -> null)))
      assertLengthCheckFailure("INSERT INTO t VALUES (map('a', '123456'))")
    }
  }

  test("length check for input string values: nested in both map key and value") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c MAP<$typeName(5), $typeName(5)>) USING $format")
      assertLengthCheckFailure("INSERT INTO t VALUES (map('123456', 'a'))")
      assertLengthCheckFailure("INSERT INTO t VALUES (map('a', '123456'))")
    }
  }

  test("length check for input string values: nested in struct of array") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c STRUCT<c: ARRAY<$typeName(5)>>) USING $format")
      sql("INSERT INTO t SELECT struct(array(null))")
      checkAnswer(spark.table("t"), Row(Row(Seq(null))))
      assertLengthCheckFailure("INSERT INTO t SELECT struct(array('123456'))")
    }
  }

  test("length check for input string values: nested in array of struct") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c ARRAY<STRUCT<c: $typeName(5)>>) USING $format")
      sql("INSERT INTO t VALUES (array(struct(null)))")
      checkAnswer(spark.table("t"), Row(Seq(Row(null))))
      assertLengthCheckFailure("INSERT INTO t VALUES (array(struct('123456')))")
    }
  }

  test("length check for input string values: nested in array of array") {
    testTableWrite { typeName =>
      sql(s"CREATE TABLE t(c ARRAY<ARRAY<$typeName(5)>>) USING $format")
      sql("INSERT INTO t VALUES (array(array(null)))")
      checkAnswer(spark.table("t"), Row(Seq(Seq(null))))
      assertLengthCheckFailure("INSERT INTO t VALUES (array(array('123456')))")
    }
  }

  test("length check for input string values: with trailing spaces") {
    withTable("t") {
      sql(s"CREATE TABLE t(c1 CHAR(5), c2 VARCHAR(5)) USING $format")
      sql("INSERT INTO t VALUES ('12 ', '12 ')")
      sql("INSERT INTO t VALUES ('1234  ', '1234  ')")
      checkAnswer(spark.table("t"), Seq(
        Row("12" + " ".repeat(3), "12 "),
        Row("1234 ", "1234 ")))
    }
  }

  test("length check for input string values: with implicit cast") {
    withTable("t") {
      sql(s"CREATE TABLE t(c1 CHAR(5), c2 VARCHAR(5)) USING $format")
      sql("INSERT INTO t VALUES (1234, 1234)")
      checkAnswer(spark.table("t"), Row("1234 ", "1234"))
      assertLengthCheckFailure("INSERT INTO t VALUES (123456, 1)")
      assertLengthCheckFailure("INSERT INTO t VALUES (1, 123456)")
    }
  }

  private def testConditions(df: DataFrame, conditions: Seq[(String, Boolean)]): Unit = {
    checkAnswer(df.selectExpr(conditions.map(_._1): _*), Row.fromSeq(conditions.map(_._2)))
  }

  test("char type comparison: top-level columns") {
    withTable("t") {
      sql(s"CREATE TABLE t(c1 CHAR(2), c2 CHAR(5)) USING $format")
      sql("INSERT INTO t VALUES ('a', 'a')")
      testConditions(spark.table("t"), Seq(
        ("c1 = 'a'", true),
        ("'a' = c1", true),
        ("c1 = 'a  '", true),
        ("c1 > 'a'", false),
        ("c1 IN ('a', 'b')", true),
        ("c1 = c2", true),
        ("c1 < c2", false),
        ("c1 IN (c2)", true),
        ("c1 <=> null", false)))
    }
  }

  test("char type comparison: partitioned columns") {
    withTable("t") {
      sql(s"CREATE TABLE t(i INT, c1 CHAR(2), c2 CHAR(5)) USING $format PARTITIONED BY (c1, c2)")
      sql("INSERT INTO t VALUES (1, 'a', 'a')")
      testConditions(spark.table("t"), Seq(
        ("c1 = 'a'", true),
        ("'a' = c1", true),
        ("c1 = 'a  '", true),
        ("c1 > 'a'", false),
        ("c1 IN ('a', 'b')", true),
        ("c1 = c2", true),
        ("c1 < c2", false),
        ("c1 IN (c2)", true),
        ("c1 <=> null", false)))
    }
  }

  private def testNullConditions(df: DataFrame, conditions: Seq[String]): Unit = {
    conditions.foreach { cond =>
      checkAnswer(df.selectExpr(cond), Row(null))
    }
  }

  test("SPARK-34233: char type comparison with null values") {
    val conditions = Seq("c = null", "c IN ('e', null)", "c IN (null)")
    withTable("t") {
      sql(s"CREATE TABLE t(c CHAR(2)) USING $format")
      sql("INSERT INTO t VALUES ('a')")
      testNullConditions(spark.table("t"), conditions)
    }

    withTable("t") {
      sql(s"CREATE TABLE t(i INT, c CHAR(2)) USING $format PARTITIONED BY (c)")
      sql("INSERT INTO t VALUES (1, 'a')")
      testNullConditions(spark.table("t"), conditions)
    }
  }

  test("SPARK-59278: char type IN list with a NULL ahead of the matching literal") {
    // A NULL element must not shift the literals that follow it. `c IN (null, 'a')` is TRUE
    // because one of the comparisons is TRUE, and NULL OR TRUE is TRUE. Both spellings of NULL
    // are covered: an untyped NULL goes through InConversion, which casts only that NULL to the
    // wider common type, while a pre-typed STRING NULL needs no coercion at all. The CHAR-backed
    // value stays unchanged in both cases.
    val nulls = Seq("null", "cast(null as string)")
    val trueConditions = nulls.flatMap { n =>
      Seq(
        (s"c IN ($n, 'a')", true),
        (s"c IN ($n, 'a  ')", true),
        (s"c IN ('a', $n)", true),
        (s"c IN ($n, 'x', $n, 'a')", true),
        // 'bcd' widens the comparison to 3 characters, so the padded 'a' has to match 'a  '.
        (s"c IN ($n, 'a', 'bcd')", true))
    }
    val nullConditions = nulls.flatMap { n =>
      Seq(s"c IN ($n, 'b')", s"c IN ($n, 'abc')")
    }

    def checkTable(): Unit = {
      testConditions(spark.table("t"), trueConditions)
      testNullConditions(spark.table("t"), nullConditions)
    }

    withTable("t") {
      sql(s"CREATE TABLE t(c CHAR(2)) USING $format")
      sql("INSERT INTO t VALUES ('a')")
      checkTable()
    }

    withTable("t") {
      sql(s"CREATE TABLE t(i INT, c CHAR(2)) USING $format PARTITIONED BY (c)")
      sql("INSERT INTO t VALUES (1, 'a')")
      checkTable()
    }

    // Without read-side padding the column is padded in the predicate instead of at scan.
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
      withTable("t") {
        sql(s"CREATE TABLE t(c CHAR(2)) USING $format")
        sql("INSERT INTO t VALUES ('a')")
        checkTable()
      }
    }

    // Once the list is long enough, OptimizeIn freezes it into an InSet whose HashSet is built
    // by evaluating the elements, so a list corrupted at analysis time cannot be recovered from
    // later. The NULL has to reach the set as a NULL instead of displacing the literals after it.
    withSQLConf(SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "1") {
      withTable("t") {
        sql(s"CREATE TABLE t(c CHAR(2)) USING $format")
        sql("INSERT INTO t VALUES ('a')")
        val df = sql("SELECT c IN (null, 'a', 'b'), c IN (null, 'x', 'y') FROM t")
        assert(
          df.queryExecution.optimizedPlan.exists(
            _.expressions.exists(_.exists(_.isInstanceOf[InSet]))),
          "the IN list was expected to be converted to an InSet")
        checkAnswer(df, Row(true, null))
      }
      // The InSet path looks the padded value up in a CollationAwareSet, so a collated column
      // has to keep its collation through both padding and the set conversion.
      withTable("t") {
        sql(s"CREATE TABLE t(c CHAR(2) COLLATE UTF8_LCASE) USING $format")
        sql("INSERT INTO t VALUES ('a')")
        checkAnswer(
          sql("SELECT c IN (null, 'A', 'b'), c IN (null, 'x', 'y') FROM t"),
          Row(true, null))
      }
    }

    // NOT IN, and a correlated subquery where the value is an OuterReference.
    withTable("t1", "t2") {
      sql(s"CREATE TABLE t1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE t2(c CHAR(5)) USING $format")
      sql("INSERT INTO t1 VALUES ('a')")
      sql("INSERT INTO t2 VALUES ('a')")
      checkAnswer(
        sql("SELECT c NOT IN (null, 'a'), c NOT IN (null, 'b') FROM t1"),
        Row(false, null))
      checkAnswer(
        sql("SELECT c FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t1.c IN (null, 'a'))"),
        Row("a "))
      checkAnswer(
        sql("SELECT c FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t1.c IN (null, 'zz'))"),
        Nil)
    }

    // A collated CHAR column used to fail analysis with DATA_DIFF_TYPES, because the NULL
    // elements were rebuilt as default-collation StringType literals while the padded ones
    // kept the column's collation.
    withTable("t") {
      sql(s"CREATE TABLE t(c CHAR(2) COLLATE UTF8_LCASE) USING $format")
      sql("INSERT INTO t VALUES ('a')")
      checkAnswer(
        sql("SELECT c IN (null, 'A'), c IN ('A', null), c IN (null, 'zz') FROM t"),
        Row(true, true, null))
    }
  }

  test("char type comparison: IN list mixing CHAR columns with other elements") {
    // `c IN (e1, e2)` must return what `c = e1 OR c = e2` returns, where each equality pads its
    // own sides: c is padded against a CHAR column of another length and a string literal, but
    // not against a STRING or VARCHAR column.
    val lists = Seq(
      Seq("c5", "s"), Seq("s", "c5"), Seq("c5", "v"), Seq("c5", "'x'"), Seq("s", "'a'"),
      Seq("c5", "s", "v", "'x'", "null"), Seq("c5b", "s"), Seq("c5b", "v"), Seq("c5b", "s", "'b'"),
      Seq("s", "v"))

    def checkInAsOr(table: String, value: String): Unit = {
      val df = spark.table(table)
      val ins = lists.flatMap { list =>
        val elems = list.mkString(", ")
        Seq(s"$value IN ($elems)", s"$value NOT IN ($elems)")
      }
      val ors = lists.flatMap { list =>
        val or = list.map(e => s"$value = $e").mkString(" OR ")
        Seq(s"$or", s"NOT ($or)")
      }
      checkAnswer(df.selectExpr(ins: _*), df.selectExpr(ors: _*))
    }

    withTable("t") {
      sql(s"CREATE TABLE t(c CHAR(2), c5 CHAR(5), c5b CHAR(5), s STRING, v VARCHAR(5)) " +
        s"USING $format")
      sql("INSERT INTO t VALUES ('a', 'a', 'b', 'a', 'a')")
      testConditions(spark.table("t"), Seq(
        ("c = c5", true),
        ("c = s", false),
        ("c = v", false),
        ("c IN (c5, s)", true),
        ("c IN (s, c5)", true),
        ("c NOT IN (c5, s)", false),
        ("c IN (c5, v)", true),
        ("c IN (c5, 'x')", true),
        ("c IN (s, 'a')", true),
        ("c IN (c5, s, v, 'x', null)", true),
        // s and v hold 'a' without the padding of c, so they must not be padded to match it.
        ("c IN (c5b, s)", false),
        ("c IN (c5b, v)", false),
        ("c IN (c5b, s, 'b')", false),
        ("c IN (s, v)", false)))
      checkInAsOr("t", "c")

      // A list of only columns and literals keeps all its literals in one IN.
      val ins = spark.table("t").selectExpr("c IN (c5, 'x', s, 'y')").queryExecution.analyzed
        .flatMap(_.expressions.flatMap(_.collect { case i: In => i }))
      assert(ins.length == 3 && ins.exists(i => i.list.length == 2 && i.list.forall(_.foldable)))
    }

    // Without read-side padding the CHAR columns are padded in the predicate instead.
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
      withTable("t") {
        sql(s"CREATE TABLE t(c CHAR(2), c5 CHAR(5), c5b CHAR(5), s STRING, v VARCHAR(5)) " +
          s"USING $format")
        sql("INSERT INTO t VALUES ('a', 'a', 'b', 'a', 'a')")
        testConditions(spark.table("t"), Seq(
          ("c IN (c5, s)", true),
          ("c IN (c5, v)", true),
          ("c IN (c5, 'x')", true),
          ("c IN (s, 'a')", true)))
        checkInAsOr("t", "c")
      }
    }

    // s and v hold the value that c reads, so they match c only if c is not padded for them.
    Seq("true", "false").foreach { readSidePadding =>
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> readSidePadding) {
        withTable("t") {
          sql(s"CREATE TABLE t(c CHAR(2), c5 CHAR(5), c5b CHAR(5), s STRING, v VARCHAR(5)) " +
            s"USING $format")
          sql("INSERT INTO t VALUES ('a', 'a', 'b', 'a ', 'a ')")
          testConditions(spark.table("t"), Seq(
            ("c = s", true),
            ("c = v", true),
            ("c IN (c5b, s)", true),
            ("c IN (c5b, v)", true)))
          checkInAsOr("t", "c")
        }
      }
    }

    // The value is an OuterReference in a correlated subquery.
    withTable("t1", "t2") {
      sql(s"CREATE TABLE t1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE t2(c5 CHAR(5), c5b CHAR(5), s STRING) USING $format")
      sql("INSERT INTO t1 VALUES ('a')")
      sql("INSERT INTO t2 VALUES ('a', 'b', 'a')")
      checkAnswer(
        sql("SELECT c FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t1.c IN (t2.c5, t2.s))"),
        Row("a "))
      checkAnswer(
        sql("SELECT c FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t1.c IN (t2.c5b, t2.s))"),
        Nil)
    }

    // The value is an OuterReference, and the IN is split into three INs: one for a CHAR column,
    // one for a literal and one for a STRING column. Each of 'a', 'b' and 'c' only matches the
    // elements of one of them.
    withTable("t1", "t2") {
      sql(s"CREATE TABLE t1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE t2(c5 CHAR(5), s STRING) USING $format")
      sql("INSERT INTO t1 VALUES ('a'), ('b'), ('c'), ('d')")
      sql("INSERT INTO t2 VALUES ('b', 'c ')")
      val expected = Seq(Row("a "), Row("b "), Row("c "))
      checkAnswer(
        sql("SELECT c FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t1.c IN (t2.c5, 'a', t2.s))"),
        expected)
      checkAnswer(
        sql("SELECT c FROM t1 WHERE NOT EXISTS " +
          "(SELECT 1 FROM t2 WHERE t1.c NOT IN (t2.c5, 'a', t2.s))"),
        expected)
    }

    // CHAR fields nested in structs.
    withTable("t") {
      sql(s"CREATE TABLE t(c STRUCT<f: CHAR(2)>, c5 STRUCT<f: CHAR(5)>, s STRUCT<f: STRING>) " +
        s"USING $format")
      sql("INSERT INTO t VALUES (struct('a'), struct('a'), struct('a'))")
      testConditions(spark.table("t"), Seq(
        ("c = c5", true),
        ("c = s", false),
        ("c IN (c5, s)", true),
        ("c IN (s, c5)", true),
        ("c IN (s)", false)))
      // The padding of a struct refers to it once per field and in its NULL check, also when it is
      // an outer reference.
      Seq("t.c = t2.c5", "t.c IN (t2.c5, t2.s)").foreach { cond =>
        checkAnswer(
          sql(s"SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM t AS t2 WHERE $cond)"),
          Row(1))
      }
    }

    // Struct columns whose CHAR fields have different shapes are padded in separate INs.
    withTable("t") {
      sql(s"CREATE TABLE t(c STRUCT<f: CHAR(2), g: CHAR(2)>, x STRUCT<f: CHAR(5), g: STRING>, " +
        s"y STRUCT<f: CHAR(5), g: CHAR(5)>) USING $format")
      sql("INSERT INTO t VALUES (named_struct('f', 'a', 'g', 'b'), " +
        "named_struct('f', 'z', 'g', 'z'), named_struct('f', 'a', 'g', 'b'))")
      testConditions(spark.table("t"), Seq(
        ("c = x", false),
        ("c = y", true),
        ("c IN (x, y)", true),
        ("c IN (y, x)", true),
        ("c NOT IN (x, y)", false)))
    }
  }

  test("char type comparison: IN list keeps the order of elements that can fail") {
    // Like the OR of the equalities, the IN must not evaluate an element that can fail if an
    // element written ahead of it matches.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("t") {
        sql(s"CREATE TABLE t(i INT, c CHAR(2), c2 CHAR(2), c5 CHAR(5), c5a CHAR(5), s STRING, " +
          s"arr ARRAY<STRING>) USING $format")
        sql("INSERT INTO t VALUES (1, 'a', 'a', 'b', 'a', 'x', array('y'))")
        val cond = "c IN (s, c2, element_at(arr, 10), c5)"
        testConditions(spark.table("t"), Seq((cond, true)))
        checkAnswer(spark.table("t").where(cond).select("c"), Row("a "))

        // The matching element needs padding: a CHAR column of another length, or a string
        // literal shorter than the value. Check each condition on its own, as an element that
        // fails and is shared by several items of a SELECT list may be evaluated for all of them.
        Seq(
          "c IN (s, c5a, element_at(arr, 10))" -> true,
          "c NOT IN (s, c5a, element_at(arr, 10))" -> false,
          "c IN (s, 'a', c5, element_at(arr, 10))" -> true,
          "c NOT IN (s, 'a', c5, element_at(arr, 10))" -> false
        ).foreach { case (cond, expected) =>
          testConditions(spark.table("t"), Seq((cond, expected)))
        }
        // If no element matches and one is NULL, the IN is NULL, like the OR of the equalities.
        checkAnswer(
          sql("SELECT c IN (s, c5, CAST(NULL AS STRING), element_at(arr, 1)), " +
            "c NOT IN (s, c5, CAST(NULL AS STRING), element_at(arr, 1)) FROM t"),
          Row(null, null))

        // Constant folding leaves a constant that fails to execution inside a conditional branch,
        // which may never be taken, so the analysis must not evaluate it to pad it.
        checkAnswer(
          sql("SELECT CASE WHEN i > 0 THEN c IN (c2, element_at(array('a'), 10)) END FROM t"),
          Row(true))
        checkAnswer(
          sql("SELECT CASE WHEN i > 0 THEN c IN ('a', element_at(array('a'), 10)) END FROM t"),
          Row(true))
        checkAnswer(
          sql("SELECT CASE WHEN i < 0 THEN c = element_at(array('a'), 10) END FROM t"),
          Row(null))
        assert(sql("SELECT c IN (c5, element_at(array('a'), 10)) FROM t").schema.length == 1)
        // A constant that fails and that the query reaches still fails: it is only left unpadded.
        Seq(
          "c IN (c5, element_at(array('a'), 10))",
          "c = element_at(array('a'), 10)").foreach { cond =>
          val e = intercept[SparkThrowable](sql(s"SELECT $cond FROM t").collect())
          assert(e.getCondition == "INVALID_ARRAY_INDEX_IN_ELEMENT_AT", cond)
        }
        // A constant that can fail but does not is padded like a string literal.
        testConditions(spark.table("t"), Seq(("c IN (c5, element_at(array('a'), 1))", true)))

        // A list that mixes padding kinds but pads nothing, as c2 has the length of c, keeps its
        // IN.
        val ins = spark.table("t").selectExpr("c IN (c2, s)").queryExecution.analyzed
          .flatMap(_.expressions.flatMap(_.collect { case i: In => i }))
        assert(ins.length == 1 && ins.head.list.length == 2)
      }
    }
  }

  test("SPARK-62675: char type comparison with a subquery that returns a constant string") {
    def checkTable(): Unit = {
      // A subquery that returns a constant string is padded like the string literal, so each
      // condition returns the same rows as the condition with the literal.
      Seq(
        "c = (SELECT 'US')" -> "c = 'US'",
        "(SELECT 'US') = c" -> "'US' = c",
        "c <> (SELECT 'US')" -> "c <> 'US'",
        "c < (SELECT 'US')" -> "c < 'US'",
        "c = (SELECT v FROM (SELECT 'US' AS v) s)" -> "c = 'US'",
        "c = (SELECT 'US    ')" -> "c = 'US    '",
        "c = (SELECT CAST(NULL AS STRING))" -> "c = CAST(NULL AS STRING)",
        "c IN ('XX', (SELECT 'US'))" -> "c IN ('XX', 'US')",
        "c IN ((SELECT 'US'), (SELECT 'DE'))" -> "c IN ('US', 'DE')",
        "c IN ('XX', (SELECT 'US    '))" -> "c IN ('XX', 'US    ')",
        "c NOT IN ('XX', (SELECT 'US'))" -> "c NOT IN ('XX', 'US')",
        "c IN (SELECT 'US' AS v)" -> "c IN ('US')",
        "c IN (SELECT 'US    ' AS v)" -> "c IN ('US    ')",
        "c NOT IN (SELECT 'US' AS v)" -> "c NOT IN ('US')",
        "c = (WITH k AS (SELECT 'US' AS v) SELECT v FROM k)" -> "c = 'US'",
        "c = (SELECT 'US' FROM (SELECT 1) s)" -> "c = 'US'",
        "c = (SELECT v FROM (SELECT 'US' AS v, 1 AS x) s)" -> "c = 'US'",
        "c IN ('DE', (SELECT 'US' FROM (SELECT 1) s))" -> "c IN ('DE', 'US')",
        "c IN (SELECT 'US' AS v FROM (SELECT 1) s)" -> "c IN ('US')",
        "c = (SELECT 'US' LIMIT 1)" -> "c = 'US'",
        "c = (SELECT 'US' AS v ORDER BY v)" -> "c = 'US'",
        "c = (SELECT DISTINCT 'US')" -> "c = 'US'",
        "c = (SELECT 'US' WHERE true)" -> "c = 'US'",
        "c IN ('DE', (SELECT 'US' LIMIT 1))" -> "c IN ('DE', 'US')",
        "c IN (SELECT 'US' AS v LIMIT 1)" -> "c IN ('US')",
        "c = (SELECT regexp_replace('UXS', 'X', ''))" -> "c = 'US'",
        "c IN ('US', (SELECT CAST(NULL AS STRING)))" -> "c IN ('US', CAST(NULL AS STRING))",
        "c IN (SELECT CAST(NULL AS STRING))" -> "c IN (CAST(NULL AS STRING))",
        "c = (SELECT v AS w FROM (SELECT 'US' AS v) s)" -> "c = 'US'",
        "c = (SELECT w FROM (SELECT 'US') s(w))" -> "c = 'US'",
        "c = (WITH k(w) AS (SELECT 'US') SELECT w FROM k)" -> "c = 'US'",
        // A constant subquery is padded with the string literals when the list mixes padding.
        "c IN (s, (SELECT 'US'))" -> "c IN (s, 'US')",
        "c IN ((SELECT 'US'), s, 'XX')" -> "c IN ('US', s, 'XX')",
        "c NOT IN (s, (SELECT 'US'))" -> "c NOT IN (s, 'US')"
      ).foreach { case (cond, literalCond) =>
        withClue(cond) {
          checkAnswer(
            sql(s"SELECT id FROM t WHERE $cond"),
            sql(s"SELECT id FROM t WHERE $literalCond"))
        }
      }
      checkAnswer(sql("SELECT id FROM t WHERE c = (SELECT 'US')"), Seq(Row(1), Row(3)))
      checkAnswer(sql("SELECT id FROM t WHERE c <> (SELECT 'US')"), Row(2))
      // The literal element of the list is padded too.
      checkAnswer(
        sql("SELECT id FROM t WHERE c IN ('DE', (SELECT 'US'))"),
        Seq(Row(1), Row(2), Row(3)))
      checkAnswer(sql("SELECT id FROM t WHERE c NOT IN ('DE', (SELECT 'US'))"), Nil)
      checkAnswer(
        sql("SELECT id FROM t WHERE c = (SELECT 'US' FROM (SELECT 1) s)"),
        Seq(Row(1), Row(3)))

      // A constant read through a CTE.
      Seq(
        "c = (SELECT v FROM k)",
        "c IN ('XX', (SELECT v FROM k))",
        "c IN (SELECT v FROM k)").foreach { cond =>
        withClue(cond) {
          checkAnswer(
            sql(s"WITH k AS (SELECT 'US' AS v) SELECT id FROM t WHERE $cond"),
            Seq(Row(1), Row(3)))
        }
      }
      checkAnswer(
        sql("WITH k AS (SELECT 'US' AS v) SELECT id FROM t WHERE c NOT IN (SELECT v FROM k)"),
        Row(2))

      // A constant read from a CTE column other than the first.
      Seq(
        "c = (SELECT cc FROM p)" -> Seq(Row(1), Row(3)),
        "c IN ('XX', (SELECT cc FROM p))" -> Seq(Row(1), Row(3)),
        "c IN (SELECT cc FROM p)" -> Seq(Row(1), Row(3)),
        "c NOT IN (SELECT cc FROM p)" -> Seq(Row(2))).foreach { case (cond, expected) =>
        withClue(cond) {
          checkAnswer(
            sql(s"WITH p AS (SELECT 1 AS n, 'US' AS cc) SELECT id FROM t WHERE $cond"),
            expected)
        }
      }

      // A constant read through a view.
      Seq("spark_catalog.default.v_us", "tv_us").foreach { view =>
        Seq(
          s"c = (SELECT v FROM $view)",
          s"c IN ('XX', (SELECT v FROM $view))",
          s"c IN (SELECT v FROM $view)").foreach { cond =>
          withClue(cond) {
            checkAnswer(sql(s"SELECT id FROM t WHERE $cond"), Seq(Row(1), Row(3)))
          }
        }
      }

      // The subquery is padded when it runs if the optimizer keeps it.
      Seq(
        "c = (SELECT v FROM k)",
        "c IN ('XX', (SELECT v FROM k))",
        "c IN (SELECT v FROM k)").foreach { cond =>
        withClue(cond) {
          checkAnswer(
            sql(s"WITH k AS MATERIALIZED (SELECT 'US' AS v) SELECT id FROM t WHERE $cond"),
            Seq(Row(1), Row(3)))
        }
      }
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          "org.apache.spark.sql.catalyst.optimizer.OptimizeOneRowRelationSubquery") {
        Seq(
          "c = (SELECT 'US')",
          "c IN ('XX', (SELECT 'US'))",
          "c IN (SELECT 'US' AS v)").foreach { cond =>
          withClue(cond) {
            checkAnswer(sql(s"SELECT id FROM t WHERE $cond"), Seq(Row(1), Row(3)))
          }
        }
      }

      // A subquery that returns a STRING column is compared without padding, like the column.
      Seq(
        "c = (SELECT s FROM t WHERE id = 1)",
        "c = s",
        "c IN (SELECT s FROM t)").foreach { cond =>
        withClue(cond) {
          checkAnswer(sql(s"SELECT id FROM t WHERE $cond"), Nil)
        }
      }
    }

    withTable("t") {
      withView("spark_catalog.default.v_us", "tv_us") {
        sql(s"CREATE TABLE t(id INT, c CHAR(5), s STRING) USING $format")
        sql("INSERT INTO t VALUES (1, 'US', 'US'), (2, 'DE', 'DE'), (3, 'US', 'US')")
        sql("CREATE VIEW spark_catalog.default.v_us AS SELECT 'US' AS v")
        sql("CREATE TEMPORARY VIEW tv_us AS SELECT 'US' AS v")
        checkTable()
        // Without read-side padding the column is padded in the predicate instead of at scan.
        withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
          checkTable()
        }
      }
    }
  }

  test("char type comparison: partition pruning") {
    withTable("t") {
      sql(s"CREATE TABLE t(i INT, c1 CHAR(2), c2 VARCHAR(5)) USING $format PARTITIONED BY (c1, c2)")
      sql("INSERT INTO t VALUES (1, 'a', 'a')")
      Seq(("c1 = 'a'", true),
        ("'a' = c1", true),
        ("c1 = 'a  '", true),
        ("c1 > 'a'", false),
        ("c1 IN ('a', 'b')", true),
        ("c2 = 'a  '", false),
        ("c2 = 'a'", true),
        ("c2 IN ('a', 'b')", true)).foreach { case (con, res) =>
        val df = spark.table("t")
        withClue(con) {
          checkAnswer(df.where(con), df.where(res.toString))
        }
      }
    }
  }

  test("char type comparison: join") {
    withTable("t1", "t2") {
      sql(s"CREATE TABLE t1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE t2(c CHAR(5)) USING $format")
      sql("INSERT INTO t1 VALUES ('a')")
      sql("INSERT INTO t2 VALUES ('a')")
      checkAnswer(sql("SELECT t1.c FROM t1 JOIN t2 ON t1.c = t2.c"), Row("a "))
    }
  }

  test("char type comparison: nested in struct") {
    withTable("t") {
      sql(s"CREATE TABLE t(c1 STRUCT<c: CHAR(2)>, c2 STRUCT<c: CHAR(5)>) USING $format")
      sql("INSERT INTO t VALUES (struct('a'), struct('a'))")
      testConditions(spark.table("t"), Seq(
        ("c1 = c2", true),
        ("c1 < c2", false),
        ("c1 IN (c2)", true)))
    }
  }

  test("SPARK-61972: union of char columns of different lengths") {
    withTable("t3", "t5", "s3", "s5", "m3", "m5", "n3", "i3", "i5", "b3", "w3", "w10", "w5") {
      sql(s"CREATE TABLE t3(id INT, c CHAR(3)) USING $format")
      sql(s"CREATE TABLE t5(id INT, c CHAR(5)) USING $format")
      sql("INSERT INTO t3 VALUES (1, 'a')")
      sql("INSERT INTO t5 VALUES (2, 'a')")
      Seq(("t3", "t5"), ("t5", "t3")).foreach { case (first, second) =>
        val union = s"SELECT id, c FROM $first UNION ALL SELECT id, c FROM $second"
        // the output is CHAR(5), whichever child comes first, and every value is padded to it
        val df = sql(s"SELECT * FROM ($union) u WHERE c = 'a'")
        checkAnswer(df, Seq(Row(1, "a" + " ".repeat(4)), Row(2, "a" + " ".repeat(4))))
        checkColType(df.schema(1), CharType(5))
        checkAnswer(
          sql(s"SELECT c FROM $first UNION SELECT c FROM $second"),
          Row("a" + " ".repeat(4)))
      }

      sql(s"CREATE TABLE s3(s STRUCT<c: CHAR(3)>) USING $format")
      sql(s"CREATE TABLE s5(s STRUCT<c: CHAR(5)>) USING $format")
      sql("INSERT INTO s3 SELECT named_struct('c', 'a')")
      sql("INSERT INTO s5 SELECT named_struct('c', 'a')")
      val df = sql("SELECT s FROM s3 UNION ALL SELECT s FROM s5")
      checkAnswer(df, Seq(Row(Row("a" + " ".repeat(4))), Row(Row("a" + " ".repeat(4)))))
      checkColType(df.schema(0), new StructType().add("c", CharType(5)))

      // Structs that differ in the nullability of a CHAR field as well are padded, not cast.
      sql(s"CREATE TABLE n3(s STRUCT<c: CHAR(3) NOT NULL>) USING $format")
      sql("INSERT INTO n3 SELECT named_struct('c', 'a')")
      val nullability = sql("SELECT s FROM n3 UNION ALL SELECT s FROM s5")
      checkAnswer(
        nullability, Seq(Row(Row("a" + " ".repeat(4))), Row(Row("a" + " ".repeat(4)))))
      checkColType(nullability.schema(0), new StructType().add("c", CharType(5)))

      // A set operation over a union whose type is widened keeps the CHAR fields of the cast.
      sql(s"CREATE TABLE i3(s STRUCT<k: INT, c: CHAR(3)>) USING $format")
      sql(s"CREATE TABLE i5(s STRUCT<k: INT, c: CHAR(5)>) USING $format")
      sql(s"CREATE TABLE b3(s STRUCT<k: BIGINT, c: CHAR(3)>) USING $format")
      sql("INSERT INTO i3 SELECT named_struct('k', 1, 'c', 'a')")
      sql("INSERT INTO i5 SELECT named_struct('k', 1, 'c', 'a')")
      sql("INSERT INTO b3 SELECT named_struct('k', 1L, 'c', 'a')")
      val inner = "SELECT s FROM i3 UNION ALL SELECT s FROM i5"
      checkAnswer(
        sql(s"SELECT s FROM b3 INTERSECT ($inner)"), Row(Row(1L, "a" + " ".repeat(4))))
      checkAnswer(sql(s"SELECT s FROM b3 EXCEPT ($inner)"), Nil)

      // A widening cast keeps the CHAR and VARCHAR types only where the children can be padded
      // to the same lengths.
      sql(s"CREATE TABLE w3(s STRUCT<v: VARCHAR(3), n: INT>, m MAP<INT, CHAR(3)>) USING $format")
      sql(s"CREATE TABLE w10(s STRUCT<v: VARCHAR(10), n: BIGINT>, m MAP<BIGINT, CHAR(5)>) " +
        s"USING $format")
      val noKeptTypes = sql("SELECT s, m FROM w3 UNION ALL SELECT s, m FROM w10")
      noKeptTypes.schema.foreach { field =>
        assert(CharVarcharUtils.getRawType(field.metadata).isEmpty)
      }
      // The same CHAR types need no padding, and are kept.
      sql(s"CREATE TABLE w5(m MAP<BIGINT, CHAR(3)>) USING $format")
      checkColType(
        sql("SELECT m FROM w3 UNION ALL SELECT m FROM w5").schema(0),
        MapType(LongType, CharType(3)))

      // With the legacy flag, the output has the CHAR length of its first child, as before.
      withSQLConf(SQLConf.LEGACY_NO_CHAR_WIDENING_IN_SET_OPERATIONS.key -> "true") {
        val legacy = sql("SELECT c FROM t3 UNION ALL SELECT c FROM t5")
        checkColType(legacy.schema(0), CharType(3))
        checkAnswer(legacy, Seq(Row("a  "), Row("a" + " ".repeat(4))))
        // and a widening cast of the first child keeps no CHAR type, as nothing is padded
        withTable("lc3", "lc5") {
          sql(s"CREATE TABLE lc3(s STRUCT<k: INT, c: CHAR(3)>) USING $format")
          sql(s"CREATE TABLE lc5(s STRUCT<k: BIGINT, c: CHAR(5)>) USING $format")
          val legacyCast = sql("SELECT s FROM lc3 UNION ALL SELECT s FROM lc5")
          assert(CharVarcharUtils.getRawType(legacyCast.schema(0).metadata).isEmpty)
        }
      }

      // a struct with fields of other types
      sql(s"CREATE TABLE m3(s STRUCT<id: INT, c: CHAR(3)>) USING $format")
      sql(s"CREATE TABLE m5(s STRUCT<id: INT, c: CHAR(5)>) USING $format")
      sql("INSERT INTO m3 SELECT named_struct('id', 1, 'c', 'a')")
      sql("INSERT INTO m5 SELECT named_struct('id', 2, 'c', 'a')")
      val mixed = sql("SELECT s FROM m3 UNION ALL SELECT s FROM m5")
      checkAnswer(mixed, Seq(Row(Row(1, "a" + " ".repeat(4))), Row(Row(2, "a" + " ".repeat(4)))))
      checkColType(mixed.schema(0), new StructType().add("id", IntegerType).add("c", CharType(5)))
    }
  }

  test("SPARK-61972: every reference to a union of char columns gets the widest length") {
    withTable("t3", "t4", "t5") {
      sql(s"CREATE TABLE t3(id INT, c CHAR(3)) USING $format")
      sql(s"CREATE TABLE t4(id INT, c CHAR(4)) USING $format")
      sql(s"CREATE TABLE t5(id INT, c CHAR(5)) USING $format")
      sql("INSERT INTO t3 VALUES (1, 'a')")
      sql("INSERT INTO t4 VALUES (3, 'a')")
      sql("INSERT INTO t5 VALUES (2, 'a'), (4, 'abcde')")
      val union = "SELECT id, c FROM t3 UNION ALL SELECT id, c FROM t5"
      val padded = "a" + " ".repeat(4)

      // a union of a union
      val nested = s"SELECT c FROM ($union) UNION ALL SELECT c FROM t4"
      checkAnswer(sql(nested), Seq(Row(padded), Row(padded), Row("abcde"), Row(padded)))
      checkColType(sql(nested).schema(0), CharType(5))
      checkAnswer(
        sql(s"SELECT * FROM ($nested) WHERE c = 'a'"),
        Seq(Row(padded), Row(padded), Row(padded)))
      // a renamed column
      checkAnswer(
        sql(s"SELECT k FROM (SELECT c AS k FROM ($union)) WHERE k = 'a'"),
        Seq(Row(padded), Row(padded)))
      // a CTE with more than one reference
      checkAnswer(
        sql(s"""WITH u AS ($union)
               |SELECT u1.id FROM u u1 JOIN u u2 ON u1.id = u2.id
               |WHERE u1.c = 'a' AND u2.c = 'a'""".stripMargin),
        Seq(Row(1), Row(2)))
      // an outer reference in a correlated subquery
      checkAnswer(
        sql(s"SELECT id FROM ($union) u WHERE EXISTS (SELECT 1 FROM t3 WHERE u.c = 'a')"),
        Seq(Row(1), Row(2)))
    }
  }

  test("SPARK-61972: set operations and IN subqueries of char columns of different lengths") {
    withTable("t3", "t5", "t35", "tc", "k3", "k5") {
      sql(s"CREATE TABLE t3(id INT, c CHAR(3)) USING $format")
      sql(s"CREATE TABLE t5(id INT, c CHAR(5)) USING $format")
      sql(s"CREATE TABLE t35(c3 CHAR(3), c5 CHAR(5)) USING $format")
      sql("INSERT INTO t3 VALUES (1, 'a')")
      sql("INSERT INTO t5 VALUES (2, 'a')")
      sql("INSERT INTO t35 VALUES ('a', 'a')")
      val union = "SELECT c FROM t3 UNION ALL SELECT c FROM t5"
      val padded = "a" + " ".repeat(4)

      checkAnswer(sql(s"SELECT id FROM t3 WHERE c IN ($union)"), Row(1))
      checkAnswer(sql("SELECT id FROM t3 WHERE c IN (SELECT c FROM t5)"), Row(1))
      checkAnswer(sql("SELECT id FROM t5 WHERE c IN (SELECT c FROM t3)"), Row(2))
      checkAnswer(sql("SELECT id FROM t3 WHERE c NOT IN (SELECT c FROM t5)"), Nil)
      checkAnswer(sql("SELECT id FROM t3 WHERE (id, c) IN (SELECT 1, c FROM t5)"), Row(1))
      checkAnswer(sql(s"SELECT 1 WHERE 'a' IN ($union)"), Row(1))
      checkAnswer(sql("SELECT 1 WHERE 'a' IN (SELECT c FROM t5)"), Row(1))
      checkAnswer(sql("SELECT 1 WHERE 'abcdef' IN (SELECT c FROM t5)"), Nil)
      checkAnswer(sql("SELECT 1 WHERE lower('A') IN (SELECT c FROM t5)"), Row(1))
      checkAnswer(sql("SELECT 1 WHERE (SELECT c FROM t5) IN ('a')"), Row(1))
      checkAnswer(sql("SELECT 1 WHERE (SELECT c FROM t5) IN ('b', 'a')"), Row(1))
      // A comparison of types that don't match is an analysis error.
      val mismatch = intercept[AnalysisException](
        sql("SELECT 1 WHERE (SELECT c FROM t5) = array('a')").collect())
      assert(mismatch.getCondition.startsWith("DATATYPE_MISMATCH"))
      // scalar subqueries
      checkAnswer(
        sql("SELECT id FROM (SELECT id, c FROM t3 UNION ALL SELECT id, c FROM t5) " +
          "WHERE c = (SELECT c FROM t3)"),
        Seq(Row(1), Row(2)))
      checkAnswer(sql("SELECT id FROM t5 WHERE c = (SELECT c FROM t3)"), Row(2))
      checkAnswer(sql("SELECT id FROM t3 WHERE (SELECT c FROM t5) = c"), Row(1))
      checkAnswer(sql("SELECT id FROM t3 WHERE (SELECT c FROM t5) = 'a'"), Row(1))
      checkAnswer(sql("SELECT id FROM t3 WHERE 'a' = (SELECT c FROM t5)"), Row(1))

      Seq("SELECT c FROM t3 INTERSECT SELECT c FROM t5", s"SELECT c FROM t3 INTERSECT ($union)",
          "SELECT c FROM t5 INTERSECT SELECT c FROM t3").foreach { query =>
        checkAnswer(sql(query), Row(padded))
        checkColType(sql(query).schema(0), CharType(5))
      }
      // a child that outputs a column twice
      Seq(
        "UNION ALL" -> Seq(Row(padded, padded), Row(padded, padded)),
        "INTERSECT" -> Seq(Row(padded, padded)),
        "EXCEPT" -> Nil).foreach { case (op, expected) =>
        val df = sql(s"SELECT * FROM (SELECT c, c FROM t3 $op SELECT c, c FROM t5)")
        checkAnswer(df, expected)
        df.schema.foreach(field => checkColType(field, CharType(5)))
      }
      // Each position of a column that a child outputs twice has the widest length of the children
      // at that position.
      Seq(
        "UNION ALL" -> Seq(Row("a  ", padded), Row("a  ", padded)),
        "INTERSECT" -> Seq(Row("a  ", padded)),
        "EXCEPT" -> Nil).foreach { case (op, expected) =>
        val df = sql(s"SELECT * FROM (SELECT c, c FROM t3 $op SELECT c3, c5 FROM t35) s(p, q)")
        checkAnswer(df, expected)
        checkAnswer(df.where("p = 'a'"), expected)
        checkColType(df.schema(0), CharType(3))
        checkColType(df.schema(1), CharType(5))
      }
      Seq("SELECT c FROM t3 EXCEPT SELECT c FROM t5", s"SELECT c FROM t3 EXCEPT ($union)",
          "SELECT c FROM t5 EXCEPT SELECT c FROM t3").foreach { query =>
        checkAnswer(sql(query), Nil)
        checkColType(sql(query).schema(0), CharType(5))
      }

      // A position of a repeated column is padded on its own also when another position of it has
      // a child without a raw type, which leaves that position as it is.
      withTable("t3s", "t5s") {
        sql(s"CREATE TABLE t3s(c3 CHAR(3), s STRING) USING $format")
        sql("INSERT INTO t3s VALUES ('a', 'a    ')")
        val shared = sql("SELECT c, c FROM t5 INTERSECT SELECT c3, s FROM t3s")
        checkAnswer(shared, Row(padded, padded))
        checkColType(shared.schema(0), CharType(5))
        sql(s"CREATE TABLE t5s(c5 CHAR(5), s STRING) USING $format")
        sql("INSERT INTO t5s VALUES ('a', 'a  ')")
        Seq("INTERSECT" -> Seq(Row(padded, "a  ")), "EXCEPT" -> Nil).foreach {
          case (op, expected) =>
            val df = sql(s"SELECT c, c FROM t3 $op SELECT c5, s FROM t5s")
            checkAnswer(df, expected)
            checkColType(df.schema(0), CharType(5))
            checkColType(df.schema(1), CharType(3))
        }
      }
      // A repeated column of a UNION ALL keeps its own lengths when another column needs its
      // type widened too, as the output is deduplicated before the padding.
      val widened = sql("SELECT c, c, 1 FROM t3 UNION ALL SELECT c3, c5, 1L FROM t35")
      checkAnswer(widened, Seq(Row("a  ", padded, 1L), Row("a  ", padded, 1L)))
      checkColType(widened.schema(0), CharType(3))
      checkColType(widened.schema(1), CharType(5))
      // A nullable struct with a NOT NULL field keeps its nullability when it is padded: the
      // union has the type of a scan of the struct.
      sql(s"CREATE TABLE k3(s STRUCT<k: INT NOT NULL, c: CHAR(3)>) USING $format")
      sql(s"CREATE TABLE k5(s STRUCT<k: INT NOT NULL, c: CHAR(5)>) USING $format")
      sql("INSERT INTO k3 SELECT named_struct('k', 1, 'c', 'a')")
      sql("INSERT INTO k3 SELECT NULL")
      sql("INSERT INTO k5 SELECT named_struct('k', 2, 'c', 'a')")
      val notNullField = sql("SELECT s FROM k3 UNION ALL SELECT s FROM k5")
      checkAnswer(notNullField, Seq(Row(Row(1, padded)), Row(null), Row(Row(2, padded))))
      assert(notNullField.schema(0).dataType == sql("SELECT s FROM k5").schema(0).dataType)

      // a union in the recursive term of a recursive CTE that reads the recursive reference
      // keeps the CHAR length of the reference, as the recursive CTE does
      checkAnswer(
        sql("""WITH RECURSIVE r(c, n) AS (
               |  SELECT c, 0 FROM t3
               |  UNION ALL
               |  SELECT c, n + 1 FROM (SELECT c, n FROM r UNION ALL SELECT c, 10 FROM t5)
               |  WHERE n < 2)
               |SELECT n FROM r WHERE c = 'a'""".stripMargin),
        Seq(Row(0), Row(1), Row(2)))
      // the values of the recursive term are narrowed to the CHAR lengths of the anchor
      checkAnswer(
        sql("""WITH RECURSIVE r(c, n) AS (
               |  SELECT c, 0 FROM t3
               |  UNION ALL
               |  (WITH x AS (SELECT c, n FROM r WHERE n < 2)
               |   SELECT c, n + 1 FROM x UNION ALL SELECT c, 10 FROM t5 WHERE false))
               |SELECT n FROM r WHERE c = 'a'""".stripMargin),
        Seq(Row(0), Row(1), Row(2)))

      // An optimizer rule can give the children different metadata, such as one that pushes an
      // alias with explicit metadata through the union, or one that simplifies an expression of
      // no raw type into a column of one.
      val metadata = CharVarcharUtils.withRawType(Metadata.empty, CharType(10))
      checkAnswer(
        spark.table("t5").union(spark.table("t5")).select(functions.col("c").as("c", metadata)),
        Seq(Row(padded), Row(padded)))
      checkAnswer(
        sql("SELECT IF(true, c3, c5) AS x, c3, c5 FROM t35 " +
          "UNION ALL SELECT IF(false, c3, c5) AS x, c3, c5 FROM t35"),
        Seq(Row("a  ", "a  ", padded), Row(padded, "a  ", padded)))

      // In the legacy mode, CHAR is a STRING and nothing is padded.
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        withTable("l3", "l5") {
          sql(s"CREATE TABLE l3(c CHAR(3)) USING $format")
          sql(s"CREATE TABLE l5(c CHAR(5)) USING $format")
          sql("INSERT INTO l3 VALUES ('a')")
          sql("INSERT INTO l5 VALUES ('a')")
          checkAnswer(sql("SELECT c FROM l3 UNION ALL SELECT c FROM l5"), Seq(Row("a"), Row("a")))
          checkAnswer(sql("SELECT c FROM l3 UNION SELECT c FROM l5"), Row("a"))
        }
      }

      // A comparison with a constant that fails, in a branch that is never evaluated, is left
      // to the evaluation of the query.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkAnswer(
          sql("SELECT CASE WHEN false THEN (SELECT c FROM t3) = CAST(1 / 0 AS STRING) " +
            "ELSE true END"),
          Row(true))
      }
      // The recursive term keeps the nullability of its arrays when it is narrowed.
      withSQLConf(
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
          SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN") {
        checkAnswer(
          sql("""WITH RECURSIVE r(a, n) AS (
                 |  SELECT array(named_struct('c', c)), 0 FROM t3
                 |  UNION ALL
                 |  SELECT array(IF(r.n = 0, NULL, named_struct('c', t5.c))), r.n + 1
                 |  FROM r CROSS JOIN t5 WHERE r.n < 1)
                 |SELECT n, a FROM r""".stripMargin),
          Seq(Row(0, Seq(Row("a  "))), Row(1, Seq(null))))
      }

      // A recursive term of arrays with NOT NULL elements keeps their nullability.
      withTable("a3", "a5") {
        sql(s"CREATE TABLE a3(arr ARRAY<STRUCT<a: CHAR(3) NOT NULL>>) USING $format")
        sql(s"CREATE TABLE a5(arr ARRAY<STRUCT<a: CHAR(5) NOT NULL>>) USING $format")
        sql("INSERT INTO a3 SELECT array(named_struct('a', 'x'))")
        sql("INSERT INTO a5 SELECT array(named_struct('a', 'y'))")
        checkAnswer(
          sql("""WITH RECURSIVE r(arr, d) AS (
                 |  SELECT arr, 0 FROM a3
                 |  UNION ALL
                 |  SELECT a5.arr, d + 1 FROM a5, r WHERE d < 1)
                 |SELECT d, arr FROM r""".stripMargin),
          Seq(Row(0, Seq(Row("x  "))), Row(1, Seq(Row("y  ")))))
      }

      // the default collation, implicit or explicit, is the same collation
      sql(s"CREATE TABLE tc(id INT, c CHAR(5) COLLATE UTF8_BINARY) USING $format")
      sql("INSERT INTO tc VALUES (3, 'a')")
      checkAnswer(
        sql("SELECT id FROM (SELECT id, c FROM t3 UNION ALL SELECT id, c FROM tc) WHERE c = 'a'"),
        Seq(Row(1), Row(3)))

      // the output keeps the qualifier of the first child
      checkAnswer(
        spark.table("t3").union(spark.table("t5")).select("t3.c"),
        Seq(Row(padded), Row(padded)))
      // A DataFrame of the set operation has the widest length, also in a Project over it.
      val du = spark.table("t3").union(spark.table("t5")).select("c")
      checkColType(du.schema(0), CharType(5))
      checkAnswer(du.filter(functions.col("c") === "a"), Seq(Row(padded), Row(padded)))
      // The children keep their own values: only what they output is padded.
      checkAnswer(
        sql("SELECT c, length(c) FROM t3 UNION ALL SELECT c, length(c) FROM t5"),
        Seq(Row(padded, 3), Row(padded, 5)))
      checkAnswer(
        sql("SELECT id FROM t3 WHERE length(c) = 3 AND c LIKE 'a__' " +
          "UNION ALL SELECT id FROM t5"),
        Seq(Row(1), Row(2)))
      checkAnswer(
        sql("SELECT c FROM t3 WHERE EXISTS (SELECT 1 FROM t3 x WHERE x.c = t3.c) " +
          "UNION ALL SELECT c FROM t5"),
        Seq(Row(padded), Row(padded)))
      // The padding of the shorter child's scan to the widest length matches as one padding of
      // the column, which a source can be given.
      val plan = sql(s"SELECT * FROM ($union) WHERE c = 'a'").queryExecution.optimizedPlan
      val comparisons = plan.collect { case f: Filter => f.condition }.flatMap(_.collect {
        case e: EqualTo => e.left
      })
      val (paddings, columns) = comparisons.partition {
        case CharVarcharUtils.ReadSidePadding(_: Attribute, 5) => true
        case _ => false
      }
      // A V2 scan leaves the padding of a filtered read to the projection, see SPARK-62530.
      val scanPads = conf.getConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED) &&
        plan.exists(_.isInstanceOf[LogicalRelation])
      if (scanPads) {
        // The scan of the longer child pads its values itself, so its comparison reads the column.
        assert(paddings.length == 1 && columns.length == 1 && columns.head.isInstanceOf[Attribute])
      } else {
        assert(paddings.length == 2 && columns.isEmpty)
      }
    }
  }

  test("SPARK-61972: chains of set operations that need padding resolve in one iteration") {
    withTable("a5", "a3", "b5", "x3", "x5") {
      sql(s"CREATE TABLE a5(c CHAR(5), b BIGINT) USING $format")
      sql(s"CREATE TABLE a3(c CHAR(3), i INT) USING $format")
      sql(s"CREATE TABLE b5(a CHAR(5), b CHAR(5)) USING $format")
      sql(s"CREATE TABLE x3(c CHAR(3)) USING $format")
      sql(s"CREATE TABLE x5(c CHAR(5)) USING $format")
      sql("INSERT INTO a5 VALUES ('a', 1)")
      sql("INSERT INTO a3 VALUES ('a', 2)")
      sql("INSERT INTO b5 VALUES ('a', 'a')")
      sql("INSERT INTO x3 VALUES ('a')")
      sql("INSERT INTO x5 VALUES ('a')")
      def chain(first: String, rest: String): String =
        (first +: Seq.fill(150)(rest)).mkString(" UNION ALL ")
      // Each level has its types widened and its CHAR lengths padded.
      val widened = sql(chain("SELECT c, b FROM a5", "SELECT c, i FROM a3"))
      checkColType(widened.schema(0), CharType(5))
      checkAnswer(widened.where("c = 'a'").selectExpr("count(*)"), Row(151))
      // Each level outputs a column twice, which is deduplicated before it is padded.
      val repeated = sql(chain("SELECT a, b FROM b5", "SELECT c, c FROM x3"))
      checkAnswer(repeated.where("a = 'a' AND b = 'a'").selectExpr("count(*)"), Row(151))
      // Nested by-name unions, as Spark Connect builds them for a reduce of unionByName.
      val byName = (1 to 150).foldLeft[LogicalPlan](UnresolvedRelation(Seq("x3"))) {
        case (left, i) =>
          val right = UnresolvedRelation(Seq(if (i % 2 == 0) "x3" else "x5"))
          Union(Seq(left, right), byName = true, allowMissingCol = false)
      }
      val byNameDf = Dataset.ofRows(spark.asInstanceOf[classic.SparkSession], byName)
      checkColType(byNameDf.schema(0), CharType(5))
      checkAnswer(byNameDf.where("c = 'a'").selectExpr("count(*)"), Row(151))
    }
  }

  test("SPARK-61972: set operations of char arrays and of structs with other field names") {
    withTable("r3", "r5", "rs3", "rs5", "sa3", "sb5", "t5") {
      sql(s"CREATE TABLE r3(a ARRAY<CHAR(3)>) USING $format")
      sql(s"CREATE TABLE r5(a ARRAY<CHAR(5)>) USING $format")
      sql(s"CREATE TABLE rs3(a ARRAY<STRUCT<c: CHAR(3)>>) USING $format")
      sql(s"CREATE TABLE rs5(a ARRAY<STRUCT<c: CHAR(5)>>) USING $format")
      sql(s"CREATE TABLE sa3(s STRUCT<a: CHAR(3)>) USING $format")
      sql(s"CREATE TABLE sb5(s STRUCT<b: CHAR(5)>) USING $format")
      sql(s"CREATE TABLE t5(id INT, c CHAR(5)) USING $format")
      sql("INSERT INTO r3 SELECT array('a')")
      sql("INSERT INTO r5 SELECT array('a')")
      sql("INSERT INTO rs3 SELECT array(named_struct('c', 'a'))")
      sql("INSERT INTO rs5 SELECT array(named_struct('c', 'a'))")
      sql("INSERT INTO sa3 SELECT named_struct('a', 'a')")
      sql("INSERT INTO sb5 SELECT named_struct('b', 'a')")
      sql("INSERT INTO t5 VALUES (1, 'a')")
      val padded = "a" + " ".repeat(4)
      val arrays = sql("SELECT a FROM r3 UNION ALL SELECT a FROM r5")
      checkAnswer(arrays, Seq(Row(Seq(padded)), Row(Seq(padded))))
      checkColType(arrays.schema(0), ArrayType(CharType(5)))
      val structArrays = sql("SELECT a FROM rs3 UNION ALL SELECT a FROM rs5")
      checkAnswer(structArrays, Seq(Row(Seq(Row(padded))), Row(Seq(Row(padded)))))
      checkColType(
        structArrays.schema(0), ArrayType(StructType(Seq(StructField("c", CharType(5))))))
      // The output has the field names of the first child.
      val renamed = sql("SELECT s FROM sa3 UNION ALL SELECT s FROM sb5")
      checkAnswer(renamed, Seq(Row(Row(padded)), Row(Row(padded))))
      checkColType(renamed.schema(0), StructType(Seq(StructField("a", CharType(5)))))

      // The optimizer that a transpose runs on its input doesn't see an unresolved union.
      val metadata = CharVarcharUtils.withRawType(Metadata.empty, CharType(10))
      val transposed = spark.table("t5").union(spark.table("t5"))
        .select(functions.col("c").as("c", metadata), functions.col("id"))
        .transpose()
      assert(transposed.collect().length == 1)
    }
  }

  test("SPARK-61972: recursive CTEs over char columns of different lengths") {
    withTable("t3", "t5") {
      sql(s"CREATE TABLE t3(id INT, c CHAR(3)) USING $format")
      sql(s"CREATE TABLE t5(id INT, c CHAR(5)) USING $format")
      sql("INSERT INTO t3 VALUES (1, 'a')")
      sql("INSERT INTO t5 VALUES (10, 'a')")
      val padded = "a" + " ".repeat(4)
      // A union in the recursive term is padded during analysis, and its values are narrowed to
      // the CHAR length of the anchor. Its execution doesn't pad it again.
      checkAnswer(
        sql("""WITH RECURSIVE r(c, n) AS (
               |  SELECT c, 0 FROM t3
               |  UNION ALL
               |  SELECT c, n + 1 FROM (SELECT c, n FROM r UNION ALL SELECT c, id FROM t5)
               |  WHERE n < 2)
               |SELECT n FROM r WHERE c = 'a'""".stripMargin),
        Seq(Row(0), Row(1), Row(2)))
      // The rows of its CHAR(5) branch, which a LIMIT stops, have the anchor's length.
      checkAnswer(
        sql("""WITH RECURSIVE r(c, n) AS (
               |  SELECT c, 0 FROM t3
               |  UNION ALL
               |  SELECT c, n + 1 FROM (SELECT c, n FROM r UNION ALL SELECT c, 0 FROM t5))
               |SELECT count_if(c = 'a'), count_if(length(c) = 3), count(*)
               |FROM (SELECT c FROM r LIMIT 5)""".stripMargin),
        Row(5, 5, 5))
      // An anchor padded to a longer length than the recursive term reads pads its values.
      val widerAnchor = "(SELECT id, c FROM t3 UNION ALL SELECT id, c FROM t5)"
      checkAnswer(
        sql(s"""WITH RECURSIVE r(id, c, n) AS (
               |  SELECT id, c, 0 FROM $widerAnchor
               |  UNION ALL
               |  SELECT t3.id, t3.c, r.n + 1 FROM r JOIN t3 ON r.id = t3.id
               |  WHERE r.c = 'a' AND r.n < 3)
               |SELECT id, n FROM r""".stripMargin),
        Seq(Row(1, 0), Row(10, 0), Row(1, 1), Row(1, 2), Row(1, 3)))
      checkAnswer(
        sql(s"""WITH RECURSIVE r(id, c, n) AS (
               |  SELECT id, c, 0 FROM $widerAnchor
               |  UNION ALL
               |  SELECT t5.id, t3.c, r.n + 1 FROM r JOIN t5 ON r.c = t5.c, t3 WHERE r.n < 2)
               |SELECT id, n FROM r""".stripMargin),
        Seq(Row(1, 0), Row(10, 0), Row(10, 1), Row(10, 1), Row(10, 2), Row(10, 2)))
      checkAnswer(
        sql("""WITH RECURSIVE r(c, n) AS (
               |  SELECT c, 0 FROM t5
               |  UNION ALL
               |  SELECT t3.c, n + 1 FROM r CROSS JOIN t3 WHERE n < 2)
               |SELECT n, c FROM r WHERE c = 'a'""".stripMargin),
        Seq(Row(0, padded), Row(1, padded), Row(2, padded)))

      // A widening cast of the recursive term keeps its CHAR types, which are narrowed.
      withTable("sb3", "si5") {
        sql(s"CREATE TABLE sb3(s STRUCT<k: BIGINT, c: CHAR(3)>) USING $format")
        sql(s"CREATE TABLE si5(s STRUCT<k: INT, c: CHAR(5)>) USING $format")
        sql("INSERT INTO sb3 SELECT named_struct('k', 1L, 'c', 'a')")
        sql("INSERT INTO si5 SELECT named_struct('k', 2, 'c', 'b')")
        checkAnswer(
          sql("""WITH RECURSIVE r(s, n) AS (
                 |  SELECT s, 0 FROM sb3
                 |  UNION ALL
                 |  SELECT si5.s, n + 1 FROM r CROSS JOIN si5 WHERE n < 1)
                 |SELECT n, s FROM r""".stripMargin),
          Seq(Row(0, Row(1L, "a  ")), Row(1, Row(2L, "b  "))))
      }

      // With the legacy flag, the values of the recursive term keep their own lengths.
      withSQLConf(SQLConf.LEGACY_NO_CHAR_WIDENING_IN_SET_OPERATIONS.key -> "true") {
        checkAnswer(
          sql("""WITH RECURSIVE r(c, n) AS (
                 |  SELECT c, 0 FROM t3
                 |  UNION ALL
                 |  SELECT t5.c, n + 1 FROM r CROSS JOIN t5 WHERE n < 1)
                 |SELECT n, c FROM r""".stripMargin),
          Seq(Row(0, "a  "), Row(1, padded)))
      }
    }
  }

  test("SPARK-61972: subquery comparisons of char columns of different lengths") {
    withTable("t3", "t5", "s3", "s5", "r3", "r5") {
      sql(s"CREATE TABLE t3(id INT, c CHAR(3)) USING $format")
      sql(s"CREATE TABLE t5(id INT, c CHAR(5)) USING $format")
      sql(s"CREATE TABLE s3(s STRUCT<c: CHAR(3)>) USING $format")
      sql(s"CREATE TABLE s5(s STRUCT<c: CHAR(5)>) USING $format")
      sql(s"CREATE TABLE r3(a ARRAY<CHAR(3)>) USING $format")
      sql(s"CREATE TABLE r5(a ARRAY<CHAR(5)>) USING $format")
      sql("INSERT INTO t3 VALUES (1, 'a')")
      sql("INSERT INTO t5 VALUES (2, 'a')")
      sql("INSERT INTO s3 SELECT named_struct('c', 'a')")
      sql("INSERT INTO s5 SELECT named_struct('c', 'a')")
      sql("INSERT INTO r3 SELECT array('a')")
      sql("INSERT INTO r5 SELECT array('a')")
      // nested CHAR fields and elements, and a correlated subquery whose column is shorter
      checkAnswer(sql("SELECT 1 FROM s3 WHERE s IN (SELECT s FROM s5)"), Row(1))
      checkAnswer(sql("SELECT 1 FROM r3 WHERE a IN (SELECT a FROM r5)"), Row(1))
      checkAnswer(sql("SELECT id FROM t5 WHERE c IN (SELECT c FROM t3 WHERE t3.id <> t5.id)"),
        Row(2))
      // A constant that fails, in a branch that is never evaluated, is left to the evaluation.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkAnswer(
          sql("SELECT CASE WHEN false THEN (SELECT c FROM t3) IN (CAST(1 / 0 AS STRING)) " +
            "ELSE true END"),
          Row(true))
        checkAnswer(
          sql("SELECT CASE WHEN false THEN CAST(1 / 0 AS STRING) IN (SELECT c FROM t3) " +
            "ELSE true END"),
          Row(true))
      }

      // The legacy flag restores the comparisons without padding, but a CHAR column compared with
      // an IN subquery is padded either way (SPARK-62939).
      withSQLConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_SUBQUERY_COMPARISONS.key -> "true") {
        checkAnswer(sql("SELECT id FROM t3 WHERE c IN (SELECT c FROM t5)"), Row(1))
        checkAnswer(sql("SELECT id FROM t3 WHERE c NOT IN (SELECT c FROM t5)"), Nil)
        checkAnswer(sql("SELECT id FROM t3 WHERE (id, c) IN (SELECT 1, c FROM t5)"), Row(1))
        checkAnswer(sql("SELECT 1 WHERE 'a' IN (SELECT c FROM t5)"), Nil)
        checkAnswer(sql("SELECT id FROM t5 WHERE c = (SELECT c FROM t3)"), Nil)
        checkAnswer(sql("SELECT 1 WHERE (SELECT c FROM t5) IN ('a')"), Nil)
      }
    }
  }

  test("SPARK-61972: a view or SQL function body analyzed under a legacy CHAR flag") {
    withTable("t3", "t5") {
      sql(s"CREATE TABLE t3(c CHAR(3)) USING $format")
      sql(s"CREATE TABLE t5(c CHAR(5)) USING $format")
      sql("INSERT INTO t3 VALUES ('a')")
      sql("INSERT INTO t5 VALUES ('a')")
      val body = "WITH u AS (SELECT c FROM t3 UNION ALL SELECT c FROM t5) " +
        "SELECT a.c FROM u a JOIN u b ON a.c = b.c"
      Seq(
        SQLConf.LEGACY_NO_CHAR_WIDENING_IN_SET_OPERATIONS.key,
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key).foreach { key =>
        withClue(key) {
          // In the session catalog, which can hold views and SQL functions.
          val (v, f) = ("spark_catalog.default.v", "spark_catalog.default.f")
          withView(v) {
            withUserDefinedFunction(f -> false) {
              withSQLConf(key -> "true") {
                sql(s"CREATE VIEW $v AS $body")
                sql(s"CREATE FUNCTION $f() RETURNS TABLE(c STRING) RETURN $body")
              }
              // A session without the flag reads them.
              assert(sql(s"SELECT * FROM $v").count() == 2)
              assert(sql(s"SELECT c FROM $v WHERE c IS NOT NULL").count() == 2)
              assert(sql(s"SELECT * FROM $f()").count() == 2)
            }
          }
        }
      }
    }
  }

  test("SPARK-59278: char type comparison: struct nullability is preserved") {
    // Padding rebuilds a struct field by field, which must not turn a NULL struct into a
    // non-NULL struct of NULL fields. Single-field (s*) and multi-field (m*) structs agree.
    withTable("t") {
      sql("CREATE TABLE t(id INT, " +
        "m1 STRUCT<c: CHAR(2), i: INT>, m2 STRUCT<c: CHAR(5), i: INT>, " +
        s"s1 STRUCT<c: CHAR(2)>, s2 STRUCT<c: CHAR(5)>) USING $format")
      sql("INSERT INTO t VALUES (1, null, null, null, null)")
      sql("INSERT INTO t VALUES (2, struct('a', 1), null, struct('a'), null)")
      sql("INSERT INTO t VALUES (3, null, struct('a', 1), null, struct('a'))")
      checkAnswer(
        sql("SELECT m1 = m2, s1 = s2, m1 <=> m2, s1 <=> s2 FROM t ORDER BY id"),
        Seq(
          // Both sides NULL: `=` is NULL, null-safe `<=>` is true.
          Row(null, null, true, true),
          // Exactly one side NULL: `=` is NULL, `<=>` is false.
          Row(null, null, false, false),
          Row(null, null, false, false)))
    }

    // Arrays keep their nullability through ArrayTransform, NULL elements included.
    withTable("t") {
      sql("CREATE TABLE t(id INT, a1 ARRAY<STRUCT<c: CHAR(2), i: INT>>, " +
        s"a2 ARRAY<STRUCT<c: CHAR(5), i: INT>>) USING $format")
      sql("INSERT INTO t VALUES (1, null, null)")
      sql("INSERT INTO t VALUES (2, array(null, struct('a', 1)), array(null, struct('a', 1)))")
      checkAnswer(
        sql("SELECT a1 = a2, a1 <=> a2 FROM t ORDER BY id"),
        Seq(Row(null, true), Row(true, true)))
    }
  }

  test("SPARK-59278: char type comparison: non-orderable struct keeps its original error") {
    // A struct holding a MAP is not comparable. Padding must leave the comparison alone so
    // CheckAnalysis reports the attribute the user wrote, not the rewritten struct.
    withTable("t") {
      sql("CREATE TABLE t(s1 STRUCT<c: CHAR(2), m: MAP<STRING, STRING>>, " +
        s"s2 STRUCT<c: CHAR(5), m: MAP<STRING, STRING>>) USING $format")
      val e = intercept[AnalysisException](sql("SELECT s1 = s2 FROM t").collect())
      assert(e.getCondition == "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE")
      assert(e.getMessageParameters.get("sqlExpr") == "\"(s1 = s2)\"")
    }
  }

  test("SPARK-59278: char type comparison: multi-field struct") {
    // Padding is decided per field, but a struct that needs padding in any field has to be
    // rebuilt as a whole. A field that needs no padding must not discard the padding computed
    // for the fields before it, whatever its position in the struct or its nesting depth.
    Seq(
      // CHAR field first, non-char field last.
      ("STRUCT<c: CHAR(2), i: INT>", "STRUCT<c: CHAR(5), i: INT>", "struct('a', 1)"),
      // Non-char field first, CHAR field last. This order already worked.
      ("STRUCT<i: INT, c: CHAR(2)>", "STRUCT<i: INT, c: CHAR(5)>", "struct(1, 'a')"),
      // Both fields are CHAR, but only the first one needs padding.
      ("STRUCT<a: CHAR(2), b: CHAR(5)>", "STRUCT<a: CHAR(5), b: CHAR(5)>", "struct('a', 'b')"),
      // Multi-field struct nested one level down.
      ("STRUCT<s: STRUCT<c: CHAR(2), i: INT>>", "STRUCT<s: STRUCT<c: CHAR(5), i: INT>>",
        "struct(struct('a', 1))"),
      // Multi-field struct inside an array.
      ("ARRAY<STRUCT<c: CHAR(2), i: INT>>", "ARRAY<STRUCT<c: CHAR(5), i: INT>>",
        "array(struct('a', 1))")
    ).foreach { case (type1, type2, value) =>
      withClue(s"$type1 vs $type2: ") {
        withTable("t") {
          sql(s"CREATE TABLE t(c1 $type1, c2 $type2) USING $format")
          sql(s"INSERT INTO t VALUES ($value, $value)")
          testConditions(spark.table("t"), Seq(
            ("c1 = c2", true),
            ("c1 < c2", false),
            ("c1 IN (c2)", true)))
        }
      }
    }
  }

  test("char type comparison: nested in array") {
    withTable("t") {
      sql(s"CREATE TABLE t(c1 ARRAY<CHAR(2)>, c2 ARRAY<CHAR(5)>) USING $format")
      sql("INSERT INTO t VALUES (array('a', 'b'), array('a', 'b'))")
      testConditions(spark.table("t"), Seq(
        ("c1 = c2", true),
        ("c1 < c2", false),
        ("c1 IN (c2)", true)))
    }
  }

  test("char type comparison: nested in struct of array") {
    withTable("t") {
      sql("CREATE TABLE t(c1 STRUCT<a: ARRAY<CHAR(2)>>, c2 STRUCT<a: ARRAY<CHAR(5)>>) " +
        s"USING $format")
      sql("INSERT INTO t VALUES (struct(array('a', 'b')), struct(array('a', 'b')))")
      testConditions(spark.table("t"), Seq(
        ("c1 = c2", true),
        ("c1 < c2", false),
        ("c1 IN (c2)", true)))
    }
  }

  test("char type comparison: nested in array of struct") {
    withTable("t") {
      sql("CREATE TABLE t(c1 ARRAY<STRUCT<c: CHAR(2)>>, c2 ARRAY<STRUCT<c: CHAR(5)>>) " +
        s"USING $format")
      sql("INSERT INTO t VALUES (array(struct('a')), array(struct('a')))")
      testConditions(spark.table("t"), Seq(
        ("c1 = c2", true),
        ("c1 < c2", false),
        ("c1 IN (c2)", true)))
    }
  }

  test("char type comparison: nested in array of array") {
    withTable("t") {
      sql("CREATE TABLE t(c1 ARRAY<ARRAY<CHAR(2)>>, c2 ARRAY<ARRAY<CHAR(5)>>) " +
        s"USING $format")
      sql("INSERT INTO t VALUES (array(array('a')), array(array('a')))")
      testConditions(spark.table("t"), Seq(
        ("c1 = c2", true),
        ("c1 < c2", false),
        ("c1 IN (c2)", true)))
    }
  }

  test("SPARK-33892: DESCRIBE TABLE w/ char/varchar") {
    withTable("t") {
      sql(s"CREATE TABLE t(v VARCHAR(3), c CHAR(5)) USING $format")
      checkAnswer(sql("desc t").selectExpr("data_type").where("data_type like '%char%'"),
        Seq(Row("char(5)"), Row("varchar(3)")))
    }
  }

  test("SPARK-34003: fix char/varchar fails w/ both group by and order by ") {
    withTable("t") {
      sql(s"CREATE TABLE t(v VARCHAR(3), i INT) USING $format")
      sql("INSERT INTO t VALUES ('c', 1)")
      checkAnswer(sql("SELECT v, sum(i) FROM t GROUP BY v ORDER BY v"), Row("c", 1))
    }
  }

  test("SPARK-34003: fix char/varchar fails w/ order by functions") {
    withTable("t") {
      sql(s"CREATE TABLE t(v VARCHAR(3), i INT) USING $format")
      sql("INSERT INTO t VALUES ('c', 1)")
      checkAnswer(sql("SELECT substr(v, 1, 2), sum(i) FROM t GROUP BY v ORDER BY substr(v, 1, 2)"),
        Row("c", 1))
      checkAnswer(sql("SELECT sum(i) FROM t GROUP BY v ORDER BY substr(v, 1, 2)"),
        Row(1))
    }
  }

  test("SPARK-34114: varchar type will strip tailing spaces to certain length at write time") {
    withTable("t") {
      sql(s"CREATE TABLE t(v VARCHAR(3)) USING $format")
      sql("INSERT INTO t VALUES ('c      ')")
      checkAnswer(spark.table("t"), Row("c  "))
    }
  }

  test("SPARK-34114: varchar type will remain the value length with spaces at read time") {
    withTable("t") {
      sql(s"CREATE TABLE t(v VARCHAR(3)) USING $format")
      sql("INSERT INTO t VALUES ('c ')")
      checkAnswer(spark.table("t"), Row("c "))
    }
  }

  test("SPARK-34833: right-padding applied correctly for correlated subqueries - join keys") {
    withTable("t1", "t2") {
      sql(s"CREATE TABLE t1(v VARCHAR(3), c CHAR(5)) USING $format")
      sql(s"CREATE TABLE t2(v VARCHAR(5), c CHAR(8)) USING $format")
      sql("INSERT INTO t1 VALUES ('c', 'b')")
      sql("INSERT INTO t2 VALUES ('a', 'b')")
      Seq("t1.c = t2.c", "t2.c = t1.c",
        "t1.c = 'b'", "'b' = t1.c", "t1.c = 'b    '", "'b    ' = t1.c",
        "t1.c = 'b      '", "'b      ' = t1.c").foreach { predicate =>
        checkAnswer(sql(
          s"""
             |SELECT v FROM t1
             |WHERE 'a' IN (SELECT v FROM t2 WHERE $predicate)
           """.stripMargin),
          Row("c"))
      }
    }
  }

  test("SPARK-34833: right-padding applied correctly for correlated subqueries - other preds") {
    withTable("t") {
      sql(s"CREATE TABLE t(c0 INT, c1 CHAR(5), c2 CHAR(7)) USING $format")
      sql("INSERT INTO t VALUES (1, 'abc', 'abc')")
      Seq("c1 = 'abc'", "'abc' = c1", "c1 = 'abc  '", "'abc  ' = c1",
        "c1 = 'abc    '", "'abc    ' = c1", "c1 = c2", "c2 = c1",
        "c1 IN ('xxx', 'abc', 'xxxxx')", "c1 IN ('xxx', 'abc  ', 'xxxxx')",
        "c1 IN ('xxx', 'abc    ', 'xxxxx')",
        "c1 IN (c2)", "c2 IN (c1)").foreach { predicate =>
        checkAnswer(sql(
          s"""
             |SELECT c0 FROM t t1
             |WHERE (
             |  SELECT count(*) AS c
             |  FROM t
             |  WHERE c0 = t1.c0 AND $predicate
             |) > 0
         """.stripMargin),
          Row(1))
      }
    }
  }

  test("SPARK-62939: char type comparison: IN subquery returning a CHAR column") {
    // `v IN (SELECT c FROM ...)` must return what `EXISTS (SELECT 1 FROM ... WHERE c = v)` returns,
    // where the equality pads the shorter CHAR column to the length of the longer one. A STRING
    // column returned by the subquery is compared unpadded, as `c = s` is. Each IN query is
    // checked against its EXISTS query, with <IN> and <EXISTS> both negated or neither. No column
    // holds NULL, so NOT IN returns what NOT EXISTS returns.
    val inAndExists: Seq[(String, String)] = Seq(
      // A CHAR(5) value and a CHAR(8) column, and the other way around.
      "SELECT id FROM t5 WHERE c5 <IN> (SELECT c8 FROM t8)" ->
        "SELECT id FROM t5 WHERE <EXISTS> (SELECT 1 FROM t8 WHERE t8.c8 = t5.c5)",
      "SELECT id FROM t8 WHERE c8 <IN> (SELECT c5 FROM t5)" ->
        "SELECT id FROM t8 WHERE <EXISTS> (SELECT 1 FROM t5 WHERE t5.c5 = t8.c8)",
      // Multiple columns, each padded with the column at its position.
      "SELECT id FROM t5 WHERE (c5, s) <IN> (SELECT c8, s FROM t8)" ->
        "SELECT id FROM t5 WHERE <EXISTS> (SELECT 1 FROM t8 WHERE t8.c8 = t5.c5 AND t8.s = t5.s)",
      "SELECT id FROM t8 WHERE (s, c8) <IN> (SELECT s, c5 FROM t5)" ->
        "SELECT id FROM t8 WHERE <EXISTS> (SELECT 1 FROM t5 WHERE t5.s = t8.s AND t5.c5 = t8.c8)",
      "SELECT id FROM t5 WHERE (c5, c5) <IN> (SELECT c8, k FROM t8)" ->
        "SELECT id FROM t5 WHERE <EXISTS> (SELECT 1 FROM t8 WHERE t8.c8 = t5.c5 AND t8.k = t5.c5)",
      // A correlated subquery.
      "SELECT id FROM t5 WHERE c5 <IN> (SELECT c8 FROM t8 WHERE t8.id = t5.id)" ->
        "SELECT id FROM t5 WHERE <EXISTS> (SELECT 1 FROM t8 WHERE t8.id = t5.id AND t8.c8 = t5.c5)",
      // A correlated subquery whose correlation reads the padded column.
      "SELECT id FROM t8 WHERE c8 <IN> (SELECT c5 FROM t5 WHERE t5.c5 = t8.c8)" ->
        "SELECT id FROM t8 WHERE <EXISTS> (SELECT 1 FROM t5 WHERE t5.c5 = t8.c8)",
      // A value that is an outer reference.
      ("SELECT id FROM t5 WHERE EXISTS (SELECT 1 FROM t8 WHERE t8.id = t5.id AND " +
        "t5.c5 <IN> (SELECT c8 FROM t8))") ->
        ("SELECT id FROM t5 WHERE EXISTS (SELECT 1 FROM t8 WHERE t8.id = t5.id) AND " +
        "<EXISTS> (SELECT 1 FROM t8 WHERE t8.c8 = t5.c5)"),
      // A STRING column, compared unpadded.
      "SELECT id FROM t5 WHERE c5 <IN> (SELECT k FROM t8)" ->
        "SELECT id FROM t5 WHERE <EXISTS> (SELECT 1 FROM t8 WHERE t8.k = t5.c5)",
      // A CHAR column of the same length.
      "SELECT id FROM t5 WHERE c5 <IN> (SELECT c5 FROM t5 x WHERE x.id = 1)" ->
        "SELECT id FROM t5 WHERE <EXISTS> (SELECT 1 FROM t5 x WHERE x.id = 1 AND x.c5 = t5.c5)")

    Seq("true", "false").foreach { readSidePadding =>
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> readSidePadding) {
        withTable("t5", "t8") {
          sql(s"CREATE TABLE t5(id INT, c5 CHAR(5), s STRING) USING $format")
          sql("INSERT INTO t5 VALUES (1, 'AB1', 'x'), (2, 'CD22', 'y'), (3, 'EF333', 'z')")
          sql(s"CREATE TABLE t8(id INT, c8 CHAR(8), s STRING, k STRING) USING $format")
          sql("INSERT INTO t8 VALUES (1, 'AB1', 'x', 'AB1  '), (2, 'EF333', 'q', 'CD22'), " +
            "(3, 'EF333', 'z', 'EF333'), (4, 'ZZ9', 'w', 'ZZ9')")

          checkAnswer(sql("SELECT id FROM t5 WHERE c5 IN (SELECT c8 FROM t8)"), Seq(Row(1), Row(3)))
          checkAnswer(sql("SELECT id FROM t5 WHERE c5 NOT IN (SELECT c8 FROM t8)"), Row(2))
          checkAnswer(sql("SELECT id FROM t8 WHERE c8 IN (SELECT c5 FROM t5)"),
            Seq(Row(1), Row(2), Row(3)))
          checkAnswer(sql("SELECT id FROM t8 WHERE c8 NOT IN (SELECT c5 FROM t5)"), Row(4))
          checkAnswer(sql("SELECT id FROM t5 WHERE (c5, s) IN (SELECT c8, s FROM t8)"),
            Seq(Row(1), Row(3)))
          checkAnswer(sql("SELECT id FROM t5 WHERE c5 IN (SELECT k FROM t8)"), Seq(Row(1), Row(3)))
          checkAnswer(sql("SELECT id, c5 IN (SELECT c8 FROM t8) FROM t5"),
            Seq(Row(1, true), Row(2, false), Row(3, true)))

          inAndExists.foreach { case (in, exists) =>
            Seq(("IN", "EXISTS"), ("NOT IN", "NOT EXISTS")).foreach { case (inKw, existsKw) =>
              checkAnswer(
                sql(in.replace("<IN>", inKw)),
                sql(exists.replace("<EXISTS>", existsKw)))
            }
          }

          // The single-pass resolver pads the same way: the dual run fails if the plans of the
          // two analyzers differ.
          withSQLConf(
              SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
              SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
            inAndExists.map(_._1.replace("<IN>", "IN")).foreach { query =>
              val parsed = spark.sessionState.sqlParser.parsePlan(query)
              val unsupportedReason = new ResolverGuard(spark.sessionState.catalogManager)
                .apply(parsed).planUnsupportedReason
              assert(unsupportedReason.isEmpty, s"$query: $unsupportedReason")
              sql(query).collect()
            }
          }
        }
      }
    }
  }

  test("SPARK-62939: char type comparison: IN subquery over CHAR values stored without padding") {
    // Values stored without padding, as another writer may store them, are padded when they are
    // compared, also with read-side padding off, where both CHAR columns of a comparison are
    // padded. Each IN query is checked against its EXISTS query, as in the test above.
    val inAndExists: Seq[(String, String)] = Seq(
      // CHAR columns of the same length, the value stored without padding.
      "SELECT id FROM u5 WHERE c5 <IN> (SELECT c5 FROM p5)" ->
        "SELECT id FROM u5 WHERE <EXISTS> (SELECT 1 FROM p5 WHERE p5.c5 = u5.c5)",
      // A longer subquery column stored without padding.
      "SELECT id FROM p5 WHERE c5 <IN> (SELECT c8 FROM u8)" ->
        "SELECT id FROM p5 WHERE <EXISTS> (SELECT 1 FROM u8 WHERE u8.c8 = p5.c5)",
      // A longer value stored without padding.
      "SELECT id FROM u8 WHERE c8 <IN> (SELECT c5 FROM p5)" ->
        "SELECT id FROM u8 WHERE <EXISTS> (SELECT 1 FROM p5 WHERE p5.c5 = u8.c8)")

    Seq("true", "false").foreach { readSidePadding =>
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> readSidePadding) {
        withTable("u5", "p5", "u8") {
          sql(s"CREATE TABLE u5(id INT, c5 CHAR(5)) USING $format")
          sql(s"CREATE TABLE p5(id INT, c5 CHAR(5)) USING $format")
          sql(s"CREATE TABLE u8(id INT, c8 CHAR(8)) USING $format")
          withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
            sql("INSERT INTO u5 VALUES (1, 'AB1'), (2, 'CD22')")
            sql("INSERT INTO u8 VALUES (1, 'AB1'), (2, 'ZZ9')")
          }
          sql("INSERT INTO u5 VALUES (3, 'AB1')")
          sql("INSERT INTO p5 VALUES (1, 'AB1'), (2, 'EF333')")

          checkAnswer(sql("SELECT id FROM u5 WHERE c5 IN (SELECT c5 FROM p5)"), Seq(Row(1), Row(3)))
          checkAnswer(sql("SELECT id FROM u5 WHERE c5 NOT IN (SELECT c5 FROM p5)"), Row(2))
          checkAnswer(sql("SELECT id FROM p5 WHERE c5 IN (SELECT c8 FROM u8)"), Row(1))
          checkAnswer(sql("SELECT id FROM p5 WHERE c5 NOT IN (SELECT c8 FROM u8)"), Row(2))
          checkAnswer(sql("SELECT id FROM u8 WHERE c8 IN (SELECT c5 FROM p5)"), Row(1))
          checkAnswer(sql("SELECT id FROM u8 WHERE c8 NOT IN (SELECT c5 FROM p5)"), Row(2))

          inAndExists.foreach { case (in, exists) =>
            Seq(("IN", "EXISTS"), ("NOT IN", "NOT EXISTS")).foreach { case (inKw, existsKw) =>
              checkAnswer(
                sql(in.replace("<IN>", inKw)),
                sql(exists.replace("<EXISTS>", existsKw)))
            }
          }

          // Checked last: a read with the legacy config would change how these queries read the
          // tables.
          withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
            checkAnswer(sql("SELECT c5 FROM u5"), Seq(Row("AB1"), Row("CD22"), Row("AB1  ")))
            checkAnswer(sql("SELECT c8 FROM u8"), Seq(Row("AB1"), Row("ZZ9")))
          }
        }
      }
    }
  }

  test("SPARK-60876: char type comparison: outer reference returned by a LATERAL subquery") {
    withTable("t1", "t2") {
      sql(s"CREATE TABLE t1(c CHAR(5), s STRING, v VARCHAR(3)) USING $format")
      sql("INSERT INTO t1 VALUES ('ab', 'x', 'v1'), ('cd', 'y', 'v2')")
      sql(s"CREATE TABLE t2(c CHAR(8)) USING $format")
      sql("INSERT INTO t2 VALUES ('ab')")
      Seq("true", "false").foreach { readSidePadding =>
        withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> readSidePadding) {
          Seq(
            "LATERAL (SELECT t1.c) l WHERE l.c = 'ab'",
            "LATERAL (SELECT t1.c AS k) l WHERE l.k = 'ab'",
            "LATERAL (SELECT t1.*) l WHERE l.c IN ('ab', 'xyz')",
            "LATERAL (SELECT t1.c AS k) l, t2 WHERE l.k = t2.c").foreach { q =>
            checkAnswer(sql(s"SELECT t1.s FROM t1, $q"), Row("x"))
          }
        }
      }
      Seq(
        "SELECT l.c FROM t1, LATERAL (SELECT t1.c) l",
        "SELECT l.k FROM t1, LATERAL (SELECT t1.c AS k) l",
        "SELECT l.c FROM t1, LATERAL (SELECT t1.*) l").foreach { q =>
        checkColType(sql(q).schema.head, CharType(5))
      }
      checkColType(
        sql("SELECT l.v FROM t1, LATERAL (SELECT t1.v) l").schema.head, VarcharType(3))
    }
  }

  test("SPARK-60876: char type comparison: outer reference returned by a correlated subquery") {
    withTable("t1", "t2") {
      sql(s"CREATE TABLE t1(c CHAR(5), s STRING) USING $format")
      sql("INSERT INTO t1 VALUES ('ab', 'x'), ('cd', 'y')")
      sql(s"CREATE TABLE t2(i INT) USING $format")
      sql("INSERT INTO t2 VALUES (1)")
      checkAnswer(sql(
        """SELECT s FROM t1 WHERE EXISTS (
          |  SELECT 1 FROM (SELECT t1.c AS k FROM t2) x WHERE x.k = 'ab')
        """.stripMargin),
        Row("x"))
      checkAnswer(sql(
        """SELECT s FROM t1 WHERE s IN (
          |  SELECT x.s FROM (SELECT t1.c AS k, t1.s FROM t2) x WHERE x.k = 'ab')
        """.stripMargin),
        Row("x"))
      checkAnswer(sql(
        """SELECT s, (SELECT max(x.k) FROM (SELECT t1.c AS k) x WHERE x.k = 'ab') FROM t1
        """.stripMargin),
        Seq(Row("x", "ab   "), Row("y", null)))
    }
  }

  test("SPARK-60876: CTAS over an outer reference returned by a LATERAL subquery") {
    withTable("t1", "ct", "ct_str") {
      sql(s"CREATE TABLE t1(c CHAR(5), v VARCHAR(3)) USING $format")
      sql("INSERT INTO t1 VALUES ('ab', 'xy')")
      sql(s"CREATE TABLE ct USING $format AS SELECT l.k, l.w " +
        "FROM t1, LATERAL (SELECT t1.c AS k, t1.v AS w) l")
      checkColType(spark.table("ct").schema(0), CharType(5))
      checkColType(spark.table("ct").schema(1), VarcharType(3))
      checkAnswer(sql("SELECT k FROM ct WHERE k = 'ab'"), Row("ab   "))
      assertLengthCheckFailure("INSERT INTO ct VALUES ('abcdefgh', 'xy')")
      // A cast in the query keeps STRING.
      sql(s"CREATE TABLE ct_str USING $format AS SELECT l.k " +
        "FROM t1, LATERAL (SELECT CAST(t1.c AS STRING) AS k) l")
      assert(CharVarcharUtils.getRawType(spark.table("ct_str").schema.head.metadata).isEmpty)
    }
  }

  test("SPARK-35359: create table and insert data over length values") {
    Seq("char", "varchar").foreach { typ =>
      withSQLConf((SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "true")) {
        withTable("t") {
          sql(s"CREATE TABLE t (col $typ(2)) using $format")
          sql("INSERT INTO t SELECT 'aaa'")
          checkAnswer(sql("select * from t"), Row("aaa"))
        }
      }
    }
  }

  test("SPARK-48792: Fix INSERT with partial column list to a table with char/varchar") {
    assume(format != "foo",
      "TODO: TableOutputResolver.resolveOutputColumns supportColDefaultValue is false")
    Seq("char", "varchar").foreach { typ =>
      withTable("students") {
        sql(s"CREATE TABLE students (name $typ(64), address $typ(64)) USING $format")
        sql("INSERT INTO students VALUES ('Kent Yao', 'Hangzhou')")
        sql("INSERT INTO students (address) VALUES ('<unknown>')")
        checkAnswer(sql("SELECT count(*) FROM students"), Row(2))
      }
    }
  }

  test(s"insert string literal into char/varchar column when " +
    s"${SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key} is true") {
    withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      withTable("t") {
        sql(s"CREATE TABLE t(c1 CHAR(5), c2 VARCHAR(5)) USING $format")
        sql("INSERT INTO t VALUES ('1234', '1234')")
        checkAnswer(spark.table("t"), Row("1234 ", "1234"))
        assertLengthCheckFailure("INSERT INTO t VALUES ('123456', '1')")
        assertLengthCheckFailure("INSERT INTO t VALUES ('1', '123456')")
      }
    }
  }

  test(s"insert from string column into char/varchar column when " +
    s"${SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key} is true") {
    withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      withTable("a", "b") {
        sql(s"CREATE TABLE a AS SELECT '1234' as c1, '1234' as c2")
        sql(s"CREATE TABLE b(c1 CHAR(5), c2 VARCHAR(5)) USING $format")
        sql("INSERT INTO b SELECT * FROM a")
        checkAnswer(spark.table("b"), Row("1234 ", "1234"))
        spark.table("b").show()
      }
    }
  }

  test(s"cast from char/varchar when ${SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key} is true") {
    withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      Seq("char(5)", "varchar(5)").foreach { typ =>
        Seq(
          "int" -> ("123", 123),
          "long" -> ("123 ", 123L),
          "boolean" -> ("true ", true),
          "boolean" -> ("false", false),
          "double" -> ("1.2", 1.2)
        ).foreach { case (toType, (from, to)) =>
          assert(sql(s"select cast($from :: $typ as $toType)").collect() === Array(Row(to)))
        }
      }
    }
  }

  test(s"cast to char/varchar when ${SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key} is true") {
    withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      Seq("char(10)", "varchar(10)").foreach { typ =>
        Seq(
          123 -> "123",
          123L-> "123",
          true -> "true",
          false -> "false",
          1.2 -> "1.2"
        ).foreach { case (from, to) =>
          val paddedTo = if (typ == "char(10)") {
            to.padTo(10, ' ')
          } else {
            to
          }
          sql(s"select cast($from as $typ)").collect() === Array(Row(paddedTo))
        }
      }
    }
  }

  test("implicitly cast char/varchar into atomics") {
    Seq("char", "varchar").foreach { typ =>
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true") {
        checkAnswer(sql(
          s"""
             |SELECT
             |NOT('false'::$typ(5)),
             |1 + ('4'::$typ(5)),
             |2L + ('4'::$typ(5)),
             |3S + ('4'::$typ(5)),
             |4Y - ('4'::$typ(5)),
             |1.2 / ('0.6'::$typ(5)),
             |MINUTE('2009-07-30 12:58:59'::$typ(30)),
             |if(true, '0'::$typ(5), 1),
             |if(false, '0'::$typ(5), 1)
          """.stripMargin), Row(true, 5, 6, 7, 0, 2.0, 58, 0, 1))
      }
    }
  }

  test("SPARK-62940: read-side CHAR padding keeps the column type when the CHAR/VARCHAR type " +
    "configs change after the table is resolved") {
    // The literals compared with c either fill the CHAR length or match no row whether or not they
    // are padded, and the join compares c with the STRING column s, which a comparison does not
    // pad, so the results do not depend on whether a comparison pads its shorter side.
    def checkQueries(): Unit = {
      checkAnswer(sql("SELECT id FROM t WHERE c = 'abcde'"), Row(2))
      checkAnswer(sql("SELECT id FROM t WHERE c IN ('abcde', 'xyz')"), Row(2))
      checkAnswer(sql("SELECT t1.id, t2.id FROM t t1 JOIN t t2 ON t1.c = t2.s"), Row(2, 2))
      checkAnswer(
        sql("SELECT c, count(*) FROM t GROUP BY c HAVING c <> 'abcde'"), Row("ab   ", 1))
      checkAnswer(
        sql("SELECT CASE WHEN id = 1 THEN c ELSE 'none' END FROM t"),
        Seq(Row("ab   "), Row("none")))
      checkAnswer(sql("SELECT concat(c, '|') FROM t"), Seq(Row("ab   |"), Row("abcde|")))
    }
    val typesAsString = Seq(
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false")
    val typesAsStringNoPadding = typesAsString :+ (SQLConf.READ_SIDE_CHAR_PADDING.key -> "false")
    val charAsType = Seq(
      Seq(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true"),
      Seq(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "false"))
    // The table is resolved with CHAR as STRING and read with CHAR as a type, through a relation
    // that the session catalog or CACHE TABLE cached and that is rebuilt with the current types.
    for {
      resolveConfs <- Seq(typesAsString, typesAsStringNoPadding)
      readConfs <- charAsType
      cacheTable <- Seq(false, true)
    } {
      withTable("t") {
        withSQLConf(resolveConfs: _*) {
          sql(s"CREATE TABLE t(id INT, c CHAR(5), s STRING) USING $format")
          sql("INSERT INTO t VALUES (1, 'ab', 'ab'), (2, 'abcde', 'abcde')")
          checkAnswer(sql("SELECT id FROM t WHERE c = 'abcde'"), Row(2))
          if (cacheTable) sql("CACHE TABLE t")
        }
        withSQLConf(readConfs: _*) {
          checkQueries()
        }
      }
    }
  }

  protected val charAsString = Seq(
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false")
  protected val preserveCharType = Seq(
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false")
  protected val standardSemantics = Seq(
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true")

  // The schema and rows of a query, or the condition of the error it fails with.
  protected def readOutcome(query: String): Either[String, (StructType, Set[Row])] = {
    try {
      val df = sql(query)
      Right((df.schema, df.collect().toSet))
    } catch {
      case e: Exception with SparkThrowable => Left(e.getCondition)
    }
  }

  protected def readsCachedData(query: String): Boolean =
    sql(query).queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation])

  test("SPARK-62940: a persisted view body reads a table with the CHAR/VARCHAR typing of the " +
    "view, also after a direct read of the table in the same query") {
    withTable("t") {
      withView("spark_catalog.default.v") {
        withSQLConf(charAsString: _*) {
          sql(s"CREATE TABLE t(id INT, c CHAR(5)) USING $format")
          sql("INSERT INTO t VALUES (1, 'ab')")
        }
        withSQLConf(standardSemantics: _*) {
          sql("CREATE VIEW spark_catalog.default.v AS SELECT id, c = 'ab' AS eq FROM t")
        }
        withSQLConf(charAsString: _*) {
          // For a DSv2 table, the view fails to read in this session, alone or not.
          val alone = readOutcome("SELECT eq FROM spark_catalog.default.v")
          // The direct read comes first, so its relation is in the per-query cache when the view
          // body is resolved.
          val joined = readOutcome(
            "SELECT v.eq FROM t JOIN spark_catalog.default.v v ON t.id = v.id")
          assert(joined.map(_._2) === alone.map(_._2))
        }
      }
    }
  }

  test("SPARK-50847: Deny ApplyCharTypePadding from applying on specific In expressions") {
    withTable("mytable") {
      sql(s"CREATE TABLE mytable(col CHAR(10)) USING $format")
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT * FROM mytable where col IN (ARRAY('a'))")
        },
        condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
        parameters = Map(
          "functionName" -> toSQLId("in"),
          "dataType" -> "[\"STRING\", \"ARRAY<STRING>\"]",
          "sqlExpr" -> s""""(col IN (array(a)))""""
        ),
        queryContext = Array(ExpectedContext(fragment = "IN (ARRAY('a'))", start = 32, stop = 46))
      )
    }
  }

  test(
    "SPARK-51732: rpad should be applied on attributes with same ExprId if those attributes " +
      "should be deduplicated 2"
  ) {
    withSQLConf(
      SQLConf.READ_SIDE_CHAR_PADDING.key -> "false",
      SQLConf.LEGACY_NO_CHAR_PADDING_IN_PREDICATE.key -> "false"
    ) {
      withTable("mytable") {
        sql(s"CREATE TABLE mytable(col CHAR(10))")
        val plan = sql(
          """
            |SELECT t1.col
            |FROM mytable t1
            |WHERE (SELECT count(*) AS cnt FROM mytable t2 WHERE (t1.col = t2.col)) > 0
          """.stripMargin).queryExecution.analyzed
        val subquery = plan.asInstanceOf[Project]
          .child.asInstanceOf[Filter]
          .condition.asInstanceOf[GreaterThan]
          .left.asInstanceOf[ScalarSubquery]
        val subqueryFilterCondition = subquery.plan.asInstanceOf[Aggregate]
          .child.asInstanceOf[Filter]
          .condition.asInstanceOf[EqualTo]

        // rpad should  be applied to both left and right hand side of t1.col = t2.col because the
        // attributes are deduplicated.
        assert(subqueryFilterCondition.left.isInstanceOf[StringRPad])
        assert(subqueryFilterCondition.right.isInstanceOf[StringRPad])
      }
    }
  }

  // The schema a table stores in its catalog, with its field metadata.
  protected def storedSchema(table: String): StructType = {
    val schemas = spark.table(table).queryExecution.analyzed.collect {
      case l: LogicalRelation if l.catalogTable.isDefined => l.catalogTable.get.schema
      case h: HiveTableRelation => h.tableMeta.schema
      case d: DataSourceV2Relation => CatalogV2Util.v2ColumnsToStructType(d.table.columns())
    }
    assert(schemas.length == 1)
    schemas.head
  }

  protected def hasUnionMergeMetadata(schema: StructType): Boolean = schema.exists { f =>
    f.metadata.contains(CharVarcharUtils.UNION_FIRST_SELECT_TYPE_METADATA_KEY) ||
      f.metadata.contains(CharVarcharUtils.UNION_VARCHAR_NOT_WIDENED_METADATA_KEY)
  }

  test("SPARK-62573: a UNION of VARCHAR columns of different lengths has the widest length") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withTable("t3", "t5", "t10", "ts", "tc", "u", "un") {
        sql(s"CREATE TABLE t3 (v VARCHAR(3), a ARRAY<VARCHAR(3)>, m MAP<VARCHAR(4), VARCHAR(3)>, " +
          s"s STRUCT<x: VARCHAR(10), y: VARCHAR(3), i: INT>) USING $format")
        sql(s"CREATE TABLE t5 (v VARCHAR(5)) USING $format")
        sql(s"CREATE TABLE t10 (v VARCHAR(10), a ARRAY<VARCHAR(10)>, " +
          s"m MAP<VARCHAR(2), VARCHAR(10)>, s STRUCT<x: VARCHAR(3), y: VARCHAR(10), i: INT>) " +
          s"USING $format")
        sql(s"CREATE TABLE ts (v STRING) USING $format")
        sql(s"CREATE TABLE tc (v CHAR(10)) USING $format")
        sql("INSERT INTO t3 VALUES ('xy', array('xy'), map('kkkk', 'xy'), " +
          "named_struct('x', 'abcdefghij', 'y', 'xy', 'i', 1))")
        sql("INSERT INTO t10 VALUES ('abcdefgh', array('abcdefgh'), map('kk', 'abcdefgh'), " +
          "named_struct('x', 'xyz', 'y', 'abcdefgh', 'i', 2))")

        def declared(df: DataFrame): Option[String] =
          CharVarcharUtils.getRawTypeString(df.schema.head.metadata)
        def declaredSql(query: String): Option[String] = declared(sql(query))
        def col(table: String): DataFrame = spark.table(table).select("v")
        def chain(tables: Seq[String]): String =
          tables.map(t => s"SELECT v FROM $t").mkString(" UNION ALL ")

        // The widest length, whatever the order of the children.
        assert(declaredSql(chain(Seq("t3", "t10"))) === Some("varchar(10)"))
        assert(declaredSql(chain(Seq("t10", "t3"))) === Some("varchar(10)"))
        assert(declaredSql("SELECT v FROM t3 UNION SELECT v FROM t10") === Some("varchar(10)"))
        assert(declared(col("t3").unionByName(col("t10"))) === Some("varchar(10)"))
        // Three SELECTs, which SQL builds as nested unions and Dataset.union as one union, with
        // the widest SELECT in each position.
        Seq(Seq("t3", "t5", "t10"), Seq("t3", "t10", "t5"), Seq("t10", "t3", "t5")).foreach { ts =>
          assert(declaredSql(chain(ts)) === Some("varchar(10)"), ts)
          assert(declared(ts.map(col).reduce(_ union _)) === Some("varchar(10)"), ts)
        }
        // A recursive CTE takes the widest length of its anchor and recursive term.
        val recursive = sql(
          """WITH RECURSIVE r(v, n) AS (
            |  SELECT v, 0 FROM t3
            |  UNION ALL
            |  SELECT t10.v, r.n + 1 FROM r JOIN t10 ON r.n < 1)
            |SELECT v FROM r""".stripMargin)
        assert(declared(recursive) === Some("varchar(10)"))
        checkAnswer(recursive, Seq(Row("xy"), Row("abcdefgh")))
        // VARCHAR nested in arrays, maps and structs: each position takes its widest length.
        assert(declaredSql("SELECT a FROM t3 UNION ALL SELECT a FROM t10") ===
          Some("array<varchar(10)>"))
        assert(declaredSql("SELECT m FROM t3 UNION ALL SELECT m FROM t10") ===
          Some("map<varchar(4),varchar(10)>"))
        assert(declaredSql("SELECT s FROM t3 UNION ALL SELECT s FROM t10") ===
          Some("struct<x:varchar(10),y:varchar(10),i:int>"))

        // A table created from the union is declared with the widest length, so it can hold its
        // own rows, and does not store the union's internal metadata.
        val widened = sql(chain(Seq("t3", "t10")))
        assert(hasUnionMergeMetadata(widened.schema))
        sql(s"CREATE TABLE u USING $format AS ${chain(Seq("t3", "t10"))}")
        assert(CharVarcharUtils.getRawType(spark.table("u").schema.head.metadata) ===
          Some(VarcharType(10)))
        assert(!hasUnionMergeMetadata(storedSchema("u")))
        sql("INSERT INTO u SELECT v FROM u")
        checkAnswer(sql("SELECT count(*) FROM u"), Row(4))

        // Unchanged: equal lengths, and a SELECT that returns a STRING, a CHAR or a NULL literal,
        // which keeps the first SELECT's declared type wherever it is and however the union is
        // nested: in SQL, in a subquery and through Dataset.union.
        assert(declaredSql(chain(Seq("t3", "t3"))) === Some("varchar(3)"))
        val mixed = Seq("SELECT v FROM ts", "SELECT v FROM tc", "SELECT NULL").flatMap { other =>
          Seq(
            s"SELECT v FROM t3 UNION ALL $other",
            s"SELECT v FROM t3 UNION ALL $other UNION ALL SELECT v FROM t10",
            s"SELECT v FROM t3 UNION ALL SELECT v FROM t10 UNION ALL $other",
            s"SELECT v FROM (SELECT v FROM t3 UNION ALL $other) UNION ALL SELECT v FROM t10")
        }
        mixed.foreach(q => assert(declaredSql(q) === Some("varchar(3)"), q))
        Seq(Seq("t3", "ts", "t10"), Seq("t3", "t10", "ts"), Seq("t3", "tc", "t10")).foreach { ts =>
          assert(declared(ts.map(col).reduce(_ union _)) === Some("varchar(3)"), ts)
        }
        // CombineUnions flattens nested unions, which must not change the declared types.
        (mixed :+ chain(Seq("t3", "t5", "t10"))).foreach { q =>
          val qe = sql(q).queryExecution
          assert(qe.optimizedPlan.output.map(_.metadata) === qe.analyzed.output.map(_.metadata), q)
        }
        sql(s"CREATE TABLE un USING $format AS SELECT v FROM t3 UNION ALL SELECT NULL")
        assert(CharVarcharUtils.getRawType(spark.table("un").schema.head.metadata) ===
          Some(VarcharType(3)))
        assert(!hasUnionMergeMetadata(storedSchema("un")))
      }
    }
  }

  test("SPARK-62573: CREATE TABLE AS SELECT stores no union keys in nested fields") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      def hasUnionKeys(dt: DataType): Boolean = dt match {
        case s: StructType => hasUnionMergeMetadata(s) || s.exists(f => hasUnionKeys(f.dataType))
        case a: ArrayType => hasUnionKeys(a.elementType)
        case m: MapType => hasUnionKeys(m.keyType) || hasUnionKeys(m.valueType)
        case _ => false
      }
      withTable("t3", "t10", "yn", "yw") {
        sql(s"CREATE TABLE t3 (v VARCHAR(3)) USING $format")
        sql(s"CREATE TABLE t10 (v VARCHAR(10)) USING $format")
        sql("INSERT INTO t3 VALUES ('xy')")
        sql("INSERT INTO t10 VALUES ('abcdefgh')")
        // named_struct, array and map copy the metadata of the union's column into the nested
        // fields, for a union that could not widen and for one that widened.
        Seq("yn" -> "SELECT v FROM t3 UNION ALL SELECT NULL",
            "yw" -> "SELECT v FROM t3 UNION ALL SELECT v FROM t10").foreach { case (t, union) =>
          sql(s"CREATE TABLE $t USING $format AS SELECT named_struct('v', v) AS s, " +
            s"array(named_struct('v', v)) AS a, map('k', named_struct('v', v)) AS m FROM ($union)")
          assert(!hasUnionKeys(storedSchema(t)), t)
        }
      }
    }
  }
}

// Some basic char/varchar tests which doesn't rely on table implementation.
@SlowSQLTest
class BasicCharVarcharTestSuite extends SharedSparkSession {
  import testImplicits._

  test("SPARK-61972: charTypeNarrowing pads values that fit and narrows trailing spaces") {
    def narrow(s: String): String =
      CharVarcharCodegenUtils.charTypeNarrowing(UTF8String.fromString(s), 3).toString
    assert(narrow("a") == "a  ")
    assert(narrow("a    ") == "a  ")
    // Values with other characters past the length are returned as they are.
    assert(narrow("abcd ") == "abcd ")
    assert(narrow("abcde") == "abcde")
  }

  test("SPARK-62573: the declared VARCHAR type of a UNION does not depend on its nesting") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      def attr(declared: Option[String]): Attribute = {
        val metadata = declared.map { t =>
          new MetadataBuilder()
            .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, t).build()
        }.getOrElse(Metadata.empty)
        AttributeReference("v", StringType, nullable = true, metadata)()
      }
      def merge(children: Attribute*): Attribute =
        Union.mergeChildOutputs(children.map(Seq(_))).head
      def declared(a: Attribute): Option[String] = CharVarcharUtils.getRawTypeString(a.metadata)

      // None stands for a STRING or NULL child. SQL and Spark Connect build a chain of unions
      // as nested unions, classic Dataset.union and CombineUnions as one union.
      val types = Seq(Some("varchar(3)"), Some("varchar(10)"), Some("varchar(5)"), None,
        Some("char(10)"))
      for (a <- types; b <- types; c <- types) {
        val Seq(x, y, z) = Seq(a, b, c).map(attr)
        val flat = merge(x, y, z)
        assert(merge(merge(x, y), z).metadata === flat.metadata, (a, b, c))
        assert(merge(x, merge(y, z)).metadata === flat.metadata, (a, b, c))
      }
      for (a <- types; b <- types; c <- types; d <- types) {
        val Seq(w, x, y, z) = Seq(a, b, c, d).map(attr)
        val flat = merge(w, x, y, z)
        assert(merge(merge(merge(w, x), y), z).metadata === flat.metadata, (a, b, c, d))
        assert(merge(merge(w, x), merge(y, z)).metadata === flat.metadata, (a, b, c, d))
      }
      val Seq(v3, v5, v10, s) =
        Seq(Some("varchar(3)"), Some("varchar(5)"), Some("varchar(10)"), None).map(attr)
      assert(declared(merge(v3, v10, v5)) === Some("varchar(10)"))
      assert(declared(merge(merge(v3, s), v10)) === Some("varchar(3)"))
      assert(declared(merge(merge(v3, v10), s)) === Some("varchar(3)"))
      assert(declared(merge(s, v3, v10)) === None)
    }
  }

  private def assertParseExceedLimit(query: String, expectedLimit: String = "5"): Unit = {
    assertParseExceedLimitError(sql(query).collect(), expectedLimit)
  }

  private def assertParseExceedLimitError(body: => Any, expectedLimit: String = "5"): Unit = {
    val e = intercept[SparkException] { body }
    val cause = e.getCause match {
      case r: SparkRuntimeException => r
      case other =>
        Option(other).flatMap(t => Option(t.getCause)).getOrElse(other) match {
          case r: SparkRuntimeException => r
          case _ => fail(s"expected EXCEED_LIMIT_LENGTH cause, got: $e")
        }
    }
    checkError(
      exception = cause,
      condition = "EXCEED_LIMIT_LENGTH",
      parameters = Map("limit" -> expectedLimit))
  }

  private def assertUnsupportedJsonMapKey(
      query: String, key: String, dataTypeSql: String): Unit = {
    assertUnsupportedJsonMapKeyError(sql(query).collect(), key, dataTypeSql)
  }

  private def assertUnsupportedJsonMapKeyError(
      body: => Any, key: String, dataTypeSql: String): Unit = {
    val error = intercept[Exception] { body }
    val cause = Iterator.iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst {
        case e: SparkRuntimeException
          if e.getCondition == "UNSUPPORTED_JSON_CHAR_VARCHAR_MAP_KEY" => e
      }
      .getOrElse(fail("expected UNSUPPORTED_JSON_CHAR_VARCHAR_MAP_KEY cause", error))
    checkError(
      exception = cause,
      condition = "UNSUPPORTED_JSON_CHAR_VARCHAR_MAP_KEY",
      sqlState = "0A000",
      parameters = Map("key" -> s"'$key'", "dataType" -> s""""$dataTypeSql""""))
  }

  private def assertUnsupportedXmlMapKey(
      query: String, key: String, dataTypeSql: String): Unit = {
    assertUnsupportedXmlMapKeyError(sql(query).collect(), key, dataTypeSql)
  }

  private def assertUnsupportedXmlMapKeyError(
      body: => Any, key: String, dataTypeSql: String): Unit = {
    val error = intercept[Exception] { body }
    val cause = Iterator.iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst {
        case e: SparkRuntimeException
          if e.getCondition == "UNSUPPORTED_XML_CHAR_VARCHAR_MAP_KEY" => e
      }
      .getOrElse(fail("expected UNSUPPORTED_XML_CHAR_VARCHAR_MAP_KEY cause", error))
    checkError(
      exception = cause,
      condition = "UNSUPPORTED_XML_CHAR_VARCHAR_MAP_KEY",
      sqlState = "0A000",
      parameters = Map("key" -> s"'$key'", "dataType" -> s""""$dataTypeSql""""))
  }

  test("SPARK-62573: a UNION merges every column, sharing parsed declared types") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withTable("c5", "c10") {
        sql("CREATE TABLE c5 (a VARCHAR(5) COLLATE UTF8_LCASE, b VARCHAR(5) COLLATE UTF8_LCASE, " +
          "c VARCHAR(5) COLLATE UTF8_LCASE) USING parquet")
        sql("CREATE TABLE c10 (a VARCHAR(10) COLLATE UTF8_LCASE, " +
          "b VARCHAR(10) COLLATE UTF8_LCASE, c VARCHAR(10) COLLATE UTF8_LCASE) USING parquet")
        // Collated declared types are parsed, once per call, and every column widens.
        assert(sql("SELECT * FROM c5 UNION ALL SELECT * FROM c10").schema
          .map(f => CharVarcharUtils.getRawTypeString(f.metadata)) ===
          Seq.fill(3)(Some("varchar(10) collate UTF8_LCASE")))
      }
      // A struct field name with special characters does not parse back from catalogString, so
      // each column that declares such a type keeps the first child's declared type.
      def attr(name: String, declared: String): AttributeReference = AttributeReference(
        name, new StructType().add("a.b", StringType), nullable = true,
        new MetadataBuilder()
          .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, declared)
          .build())()
      val merged = Union.mergeChildOutputs(Seq(
        Seq(attr("s1", "struct<a.b:varchar(3)>"), attr("s2", "struct<a.b:varchar(3)>")),
        Seq(attr("s1", "struct<a.b:varchar(10)>"), attr("s2", "struct<a.b:varchar(10)>"))))
      assert(merged.map(a => CharVarcharUtils.getRawTypeString(a.metadata)) ===
        Seq.fill(2)(Some("struct<a.b:varchar(3)>")))
    }
  }

  test("SPARK-62573: UNION coercion keeps the declared VARCHAR type of a cast that changes " +
      "only nullability") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      def declaredStruct(length: Int): Metadata = new MetadataBuilder()
        .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY,
          s"struct<x:varchar($length)>")
        .build()
      // t2.s.x is NOT NULL, so the union casts t2.s to the nullable struct of t1.s, but only
      // when it adds casts at all, which i, an INT in t1 and a BIGINT in t2, makes it do.
      val schema1 = new StructType()
        .add("s", new StructType().add("x", StringType), nullable = true, declaredStruct(3))
        .add("i", IntegerType)
      val schema2 = new StructType()
        .add("s", new StructType().add("x", StringType, nullable = false), nullable = true,
          declaredStruct(10))
        .add("i", LongType)
      spark.createDataFrame(java.util.Arrays.asList(Row(Row("ab"), 1)), schema1)
        .createOrReplaceTempView("t1")
      spark.createDataFrame(java.util.Arrays.asList(Row(Row("abcdefgh"), 2L)), schema2)
        .createOrReplaceTempView("t2")
      withTempView("t1", "t2") {
        def declared(query: String): Seq[Option[String]] = {
          val qe = sql(query).queryExecution
          val analyzed = qe.analyzed.output.map(a => CharVarcharUtils.getRawTypeString(a.metadata))
          val optimized =
            qe.optimizedPlan.output.map(a => CharVarcharUtils.getRawTypeString(a.metadata))
          // The optimizer removes a cast that changes only nullability, which must not change
          // the union's declared type.
          assert(analyzed === optimized, query)
          analyzed
        }
        val union = "SELECT s, i FROM t1 UNION ALL SELECT s, i FROM t2"
        val recursive = "WITH RECURSIVE r(s, n) AS (SELECT s, CAST(0 AS BIGINT) FROM t1 " +
          "UNION ALL SELECT t2.s, 1 FROM t2 JOIN r ON r.n < 1) SELECT s FROM r"
        Seq("false", "true").foreach { singlePass =>
          withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
            assert(declared(union) === Seq(Some("struct<x:varchar(10)>"), None), singlePass)
          }
        }
        // The recursive term is cast to the anchor's types.
        assert(declared(recursive) === Seq(Some("struct<x:varchar(10)>")))
        checkAnswer(sql(recursive), Seq(Row(Row("ab")), Row(Row("abcdefgh"))))
        withSQLConf(SQLConf.LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH.key -> "true") {
          assert(declared(union) === Seq(Some("struct<x:varchar(3)>"), None))
          assert(declared(recursive) === Seq(Some("struct<x:varchar(3)>")))
        }
        // A cast that changes more than nullability keeps no declared type, as before. With ANSI
        // on, the INT field makes the union cast t1.s to a struct of BIGINT. With ANSI off, the
        // field widens to STRING, so t1.s is not cast and keeps its declared type.
        val otherType =
          "SELECT s, i FROM t1 UNION ALL SELECT CAST(NULL AS STRUCT<x: INT>), i FROM t2"
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          assert(declared(otherType) === Seq(None, None))
        }
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          assert(declared(otherType) === Seq(Some("struct<x:varchar(3)>"), None))
        }
        // The cast of t2.s keeps the declared type only for a union, and not under the legacy
        // configuration.
        def castMetadata(query: String): Seq[Metadata] = sql(query).queryExecution.analyzed
          .collect { case p: Project => p.projectList }.flatten
          .collect { case a @ Alias(_: Cast, "s") => a.metadata }
        assert(castMetadata(union).map(CharVarcharUtils.getRawTypeString) ===
          Seq(Some("struct<x:varchar(10)>")))
        withSQLConf(SQLConf.LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH.key -> "true") {
          assert(castMetadata(union) === Seq(Metadata.empty))
        }
        // INTERSECT and EXCEPT take their output from the first child only, so their casts keep
        // no metadata, as before.
        Seq("INTERSECT", "EXCEPT").foreach { op =>
          val query = s"SELECT s, i FROM t2 $op SELECT s, i FROM t1"
          assert(castMetadata(query) === Seq(Metadata.empty), op)
          assert(sql(query).queryExecution.analyzed.output.map(a =>
            CharVarcharUtils.getRawTypeString(a.metadata)) === Seq(None, None), op)
        }
      }
    }
  }

  test("user-specified schema in cast") {
    def assertNoCharType(df: DataFrame): Unit = {
      checkAnswer(df, Row("0"))
      assert(df.schema.map(_.dataType) == Seq(StringType))
    }

    val logAppender = new LogAppender("The Spark cast operator does not support char/varchar" +
      " type and simply treats them as string type. Please use string type directly to avoid" +
      " confusion.")
    withLogAppender(logAppender) {
      assertNoCharType(spark.range(1).select($"id".cast("char(5)")))
      assertNoCharType(spark.range(1).select($"id".cast(CharType(5))))
      assertNoCharType(spark.range(1).selectExpr("CAST(id AS CHAR(5))"))
      assertNoCharType(sql("SELECT CAST(id AS CHAR(5)) FROM range(1)"))
    }
  }

  test("SPARK-58797: CAST to CHAR/VARCHAR with standardSemantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val charDf = sql("SELECT CAST('ab' AS CHAR(5)) AS c")
      assert(charDf.schema.head.dataType === CharType(5))
      checkAnswer(charDf, Row("ab   "))

      val varcharDf = sql("SELECT CAST('hello' AS VARCHAR(5)) AS v")
      assert(varcharDf.schema.head.dataType === VarcharType(5))
      checkAnswer(varcharDf, Row("hello"))

      // ISO 6.13: character-to-character CAST truncates rather than erroring.
      checkAnswer(sql("SELECT CAST('hello!' AS VARCHAR(5)) AS v"), Row("hello"))
      checkAnswer(sql("SELECT CAST('abcdef' AS CHAR(2)) AS c"), Row("ab"))
      checkAnswer(sql("SELECT CAST('abcdef' AS VARCHAR(2)) AS v"), Row("ab"))
      checkAnswer(sql("SELECT try_cast('abcdef' AS CHAR(2)) AS c"), Row("ab"))
      checkAnswer(sql("SELECT try_cast('abcdef' AS VARCHAR(2)) AS v"), Row("ab"))

      // Multi-byte characters: length is in characters, not octets.
      // scalastyle:off nonascii
      checkAnswer(sql("SELECT CAST('你好' AS VARCHAR(2)) AS v"), Row("你好"))
      checkAnswer(sql("SELECT CAST('你好啊' AS VARCHAR(2)) AS v"), Row("你好"))
      // scalastyle:on nonascii

      // ISO 6.13 numeric-to-character CAST still errors when the literal does not fit.
      checkError(
        exception = intercept[SparkRuntimeException] {
          sql("SELECT CAST(12345 AS VARCHAR(4))").collect()
        },
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "4")
      )
      checkAnswer(sql("SELECT CAST(12345 AS VARCHAR(5)) AS v"), Row("12345"))
      checkAnswer(sql("SELECT try_cast(12345 AS VARCHAR(4)) AS v"), Row(null))

      // LCT must wrap the inner CAST, not retarget it (truncation / overflow stay).
      checkAnswer(
        sql("SELECT coalesce(CAST('abcdef' AS VARCHAR(2)), CAST('x' AS VARCHAR(4))) AS c"),
        Row("ab"))
      checkAnswer(
        sql("""SELECT CASE WHEN true THEN CAST('abcdef' AS VARCHAR(2))
          |ELSE CAST('x' AS VARCHAR(4)) END AS c""".stripMargin),
        Row("ab"))
      checkAnswer(
        sql("SELECT CAST('abcdef' AS VARCHAR(2)) IN (CAST('ab' AS VARCHAR(4)))"),
        Row(true))
      checkAnswer(
        sql("""SELECT coalesce(
          |  CAST('abcdef' AS VARCHAR(2) COLLATE UTF8_LCASE),
          |  CAST('x' AS VARCHAR(4) COLLATE UTF8_LCASE)) AS c""".stripMargin),
        Row("ab"))
      checkAnswer(
        sql("SELECT coalesce(try_cast(12345 AS VARCHAR(4)), CAST('x' AS VARCHAR(5))) AS c"),
        Row("x"))
      checkError(
        exception = intercept[SparkRuntimeException] {
          sql("SELECT coalesce(CAST(12345 AS VARCHAR(4)), CAST('x' AS VARCHAR(5)))").collect()
        },
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "4")
      )

      // CAST CHAR to VARCHAR keeps the pad; CAST VARCHAR to CHAR pads to the target.
      checkAnswer(
        sql("SELECT concat('<', CAST(CAST('a' AS CHAR(2)) AS VARCHAR(2)), '>')"),
        Row("<a >"))
      checkAnswer(
        sql("SELECT concat('<', CAST(CAST('a' AS VARCHAR(2)) AS CHAR(4)), '>')"),
        Row("<a   >"))
    }
  }

  test("SPARK-62168: a user CAST to CHAR or VARCHAR also truncates on the executors") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      for (wholeStage <- Seq("true", "false");
           mode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")) {
        withSQLConf(
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
          withClue(s"$wholeStage, $mode: ") {
            checkAnswer(
              sql("SELECT CAST(concat('abcde', id) AS CHAR(2)), " +
                "CAST(concat('abcde', id) AS VARCHAR(2)) FROM range(1)"),
              Row("ab", "ab"))
          }
        }
      }
    }
  }

  test("SPARK-58797: store assignment with standardSemantics and charVarcharAsString") {
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
      val wide = new StructType().add("c", CharType(10))
      val df = spark.createDataFrame(java.util.Arrays.asList(Row("spark")), wide)
      checkError(
        exception = intercept[SparkRuntimeException] {
          df.to(new StructType().add("c", CharType(3))).collect()
        },
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))
      withTable("std_and_as_string") {
        sql("CREATE TABLE std_and_as_string (v VARCHAR(2)) USING parquet")
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql("INSERT INTO std_and_as_string VALUES ('abc')")
          },
          condition = "EXCEED_LIMIT_LENGTH",
          parameters = Map("limit" -> "2"))
      }
    }
  }

  test("SPARK-58798: least common type for COALESCE/CASE with CHAR/VARCHAR") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      assert(sql(
        "SELECT coalesce(cast('hello' AS VARCHAR(5)), cast('world' AS VARCHAR(10))) AS c")
        .schema.head.dataType === VarcharType(10))
      assert(sql(
        "SELECT coalesce(cast('hello' AS VARCHAR(5)), cast('world!' AS CHAR(6))) AS c")
        .schema.head.dataType === VarcharType(6))
      assert(sql(
        "SELECT coalesce(cast('hello' AS CHAR(5)), cast('world!' AS CHAR(6))) AS c")
        .schema.head.dataType === CharType(6))
      assert(sql(
        "SELECT coalesce(cast('hello' AS VARCHAR(5)), 'world') AS c")
        .schema.head.dataType === StringType)
      assert(sql(
        """SELECT CASE WHEN true THEN cast('a' AS CHAR(2))
          |ELSE cast('bb' AS CHAR(4)) END AS c""".stripMargin)
        .schema.head.dataType === CharType(4))
      // LCT(NULL, T) = T
      assert(sql("SELECT coalesce(null, cast('a' AS CHAR(5))) AS c")
        .schema.head.dataType === CharType(5))
      // SPARK-58798 intent: LCT widen nests Cast. Inner CAST('abcdef' AS VARCHAR(2)/CHAR(2))
      // truncates to "ab"; retargeting the inner Cast to length 4 would yield "abcd".
      checkAnswer(
        sql("SELECT coalesce(cast('abcdef' AS VARCHAR(2)), cast('x' AS VARCHAR(4))) AS c"),
        Row("ab"))
      checkAnswer(
        sql("SELECT coalesce(cast('abcdef' AS CHAR(2)), cast('x' AS CHAR(4))) AS c"),
        Row("ab  "))
    }
  }

  test("SPARK-60036: collation-only LCT copy keeps USER_SPECIFIED_CAST") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // VARCHAR length is unchanged; only the STRING field collation changes, so
      // changeType uses Cast.copy. Without copying USER_SPECIFIED_CAST, the
      // VARCHAR(2) field would raise EXCEED_LIMIT_LENGTH instead of truncating.
      val df = sql(
        """SELECT coalesce(
          |  CAST(named_struct('v', 'abcdef', 's', 'foo')
          |    AS STRUCT<v VARCHAR(2), s STRING>),
          |  named_struct('v', CAST('xy' AS VARCHAR(2)),
          |    's', collate('bar', 'UTF8_LCASE'))
          |) AS c""".stripMargin)
      assert(df.schema.head.dataType === StructType(Seq(
        StructField("v", VarcharType(2)),
        StructField("s", StringType("UTF8_LCASE")))))
      checkAnswer(df, Row(Row("ab", "foo")))
    }
  }

  test("SPARK-58799: transforming string functions return STRING") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      assert(sql("SELECT upper(cast('ab' AS CHAR(2))) AS c")
        .schema.head.dataType === StringType)
      assert(sql("SELECT lower(cast('AB' AS VARCHAR(2))) AS c")
        .schema.head.dataType === StringType)
      assert(sql(
        "SELECT cast('a' AS CHAR(1)) || cast('b' AS VARCHAR(1)) AS c")
        .schema.head.dataType === StringType)
      // Pads from CHAR participate in the concatenated value.
      checkAnswer(
        sql("SELECT cast('he' AS CHAR(4)) || cast('llo' AS CHAR(3)) AS c"),
        Row("he  llo"))
      // Collated CHAR must promote to the same collation, not UTF8_BINARY STRING.
      assert(sql(
        """SELECT concat(
          |  cast('a' AS CHAR(2) COLLATE UTF8_LCASE),
          |  cast('b' AS CHAR(3) COLLATE UTF8_LCASE)) AS c""".stripMargin)
        .schema.head.dataType === StringType("UTF8_LCASE"))
      checkAnswer(
        sql("""SELECT concat(
          |  cast('a' AS CHAR(2) COLLATE UTF8_LCASE),
          |  cast('b' AS CHAR(3) COLLATE UTF8_LCASE)) AS c""".stripMargin),
        Row("a  b  "))
      assert(sql(
        """SELECT elt(
          |  1,
          |  cast('ab' AS CHAR(5) COLLATE UTF8_LCASE),
          |  cast('x' AS CHAR(1) COLLATE UTF8_LCASE)) AS c""".stripMargin)
        .schema.head.dataType === StringType("UTF8_LCASE"))
      checkAnswer(
        sql("""SELECT elt(
          |  1,
          |  cast('ab' AS CHAR(5) COLLATE UTF8_LCASE),
          |  cast('x' AS CHAR(1) COLLATE UTF8_LCASE)) AS c""".stripMargin),
        Row("ab   "))
      assert(sql("SELECT substr(cast('hello' AS VARCHAR(5)), 1, 2) AS c")
        .schema.head.dataType === StringType)
      assert(sql(
        "SELECT upper(coalesce(cast('a' AS CHAR(2)), cast('b' AS CHAR(4)))) AS c")
        .schema.head.dataType === StringType)
    }
  }

  test("SPARK-58798: LCT preserves collation on CHAR/VARCHAR") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val c1 = CharType(2, "UTF8_LCASE")
      val c2 = CharType(4, "UTF8_LCASE")
      assert(StringHelper.tightestCommonString(c1, c2).contains(CharType(4, "UTF8_LCASE")))
      val v1 = VarcharType(3, "UTF8_LCASE")
      val v2 = VarcharType(5, "UTF8_LCASE")
      assert(StringHelper.tightestCommonString(v1, v2).contains(VarcharType(5, "UTF8_LCASE")))
      assert(StringHelper.tightestCommonString(c1, v2).contains(VarcharType(5, "UTF8_LCASE")))
    }
  }

  test("SPARK-58799: regexp/mask/split return STRING under standardSemantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      assert(sql("SELECT regexp_replace(cast('ab' AS CHAR(2)), 'a', 'x') AS c")
        .schema.head.dataType === StringType)
      assert(sql("SELECT regexp_extract(cast('ab' AS VARCHAR(2)), '(a)', 1) AS c")
        .schema.head.dataType === StringType)
      assert(sql("SELECT split(cast('a,b' AS CHAR(3)), ',') AS c")
        .schema.head.dataType === ArrayType(StringType, containsNull = false))
      assert(sql("SELECT mask(cast('ab' AS CHAR(2))) AS c")
        .schema.head.dataType === StringType)
    }
  }

  test("SPARK-58796: preserve vs standardSemantics result-type matrix") {
    // preserve-only: transforming ops may keep Char/Varchar (leaky experimental path).
    withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      assert(sql("SELECT upper(cast('ab' AS CHAR(2))) AS c")
        .schema.head.dataType === CharType(2))
    }
    // standardSemantics: transforming ops return STRING even if preserve is also on.
    withSQLConf(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      assert(sql("SELECT upper(cast('ab' AS CHAR(2))) AS c")
        .schema.head.dataType === StringType)
    }
  }

  test("SPARK-58797: standardSemantics wins over charVarcharAsString") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val df = sql("SELECT CAST('ab' AS CHAR(5)) AS c")
      assert(df.schema.head.dataType === CharType(5))
      checkAnswer(df, Row("ab   "))
    }
  }

  test("SPARK-58796: createDataFrame allows CHAR/VARCHAR when standardSemantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val df = spark.range(1).map(_.toString).toDF()
      val schema = new StructType().add("id", CharType(5))
      val created = spark.createDataFrame(df.collectAsList(), schema)
      assert(created.schema.head.dataType === CharType(5))
      checkAnswer(created, Row("0    "))

      // RowEncoder must retain a declared collation on the constrained type, not rebuild
      // CharType(length) / VarcharType(length) with the default collation.
      val collated = new StructType()
        .add("c", CharType(5, "UTF8_LCASE"))
        .add("v", VarcharType(5, "UTF8_LCASE"))
      val collatedDf = spark.createDataFrame(
        java.util.Arrays.asList(Row("ab", "cd")), collated)
      assert(collatedDf.schema("c").dataType === CharType(5, "UTF8_LCASE"))
      assert(collatedDf.schema("v").dataType === VarcharType(5, "UTF8_LCASE"))
      checkAnswer(collatedDf, Row("ab   ", "cd"))
    }
  }

  test("SPARK-58803: Dataset/encoder/UDF CHAR/VARCHAR under standardSemantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // createDataFrame / RowEncoder write-side: pad CHAR, reject oversize.
      val charSchema = new StructType().add("c", CharType(3))
      checkAnswer(
        spark.createDataFrame(java.util.Arrays.asList(Row("ab")), charSchema),
        Row("ab "))
      checkError(
        exception = intercept[SparkRuntimeException] {
          spark.createDataFrame(java.util.Arrays.asList(Row("abcd")), charSchema).collect()
        },
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))
      val varcharSchema = new StructType().add("v", VarcharType(3))
      checkAnswer(
        spark.createDataFrame(java.util.Arrays.asList(Row("ab")), varcharSchema),
        Row("ab"))
      // Oversize by trailing blanks only: trim just enough to fit the limit.
      checkAnswer(
        spark.createDataFrame(java.util.Arrays.asList(Row("abc ")), varcharSchema),
        Row("abc"))
      checkError(
        exception = intercept[SparkRuntimeException] {
          spark.createDataFrame(java.util.Arrays.asList(Row("abcd")), varcharSchema).collect()
        },
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))

      // Explicit Encoders.CHAR / VARCHAR: typed Dataset write-side checks.
      val charDs = spark.createDataset(Seq("ab"))(Encoders.CHAR(4))
      assert(charDs.schema.head.dataType === CharType(4))
      checkAnswer(charDs.toDF(), Row("ab  "))
      checkError(
        exception = intercept[SparkRuntimeException] {
          spark.createDataset(Seq("abcde"))(Encoders.VARCHAR(3)).collect()
        },
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))

      // UDF register: return type stays CHAR/VARCHAR; write-side pad / length apply.
      spark.udf.register("std_char_udf", () => "B", CharType(3))
      spark.udf.register("std_varchar_udf", (x: String) => x, VarcharType(3))
      val charUdf = sql("SELECT std_char_udf() AS c")
      assert(charUdf.schema.head.dataType === CharType(3))
      checkAnswer(charUdf, Row("B  "))
      val varcharUdf = sql("SELECT std_varchar_udf('ab') AS v")
      assert(varcharUdf.schema.head.dataType === VarcharType(3))
      checkAnswer(varcharUdf, Row("ab"))
      checkError(
        exception = intercept[SparkException] {
          sql("SELECT std_varchar_udf('abcd')").collect()
        }.getCause.asInstanceOf[SparkRuntimeException],
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))

      // Java udf(..., returnType) path and Dataset.encoder from CHAR result schema.
      val javaUdf = functions.udf(
        new org.apache.spark.sql.api.java.UDF0[String] {
          override def call(): String = "a"
        },
        CharType(5))
      val javaUdfDf = spark.range(1).select(javaUdf().as("c"))
      assert(javaUdfDf.schema.head.dataType === CharType(5))
      checkAnswer(javaUdfDf, Row("a    "))
      assert(javaUdfDf.encoder.schema.head.dataType === CharType(5))

      // Dataset.to: CHAR/VARCHAR target schema allowed; Cast applies store assignment.
      withTable("std_cv_to") {
        sql("CREATE TABLE std_cv_to (c CHAR(10), v VARCHAR(255)) USING parquet")
        sql("INSERT INTO std_cv_to VALUES ('spark', 'awesome')")
        val df = sql("SELECT * FROM std_cv_to")
        assert(df.schema("c").dataType === CharType(10))
        assert(df.schema("v").dataType === VarcharType(255))
        val reordered = StructType.fromDDL("v VARCHAR(255), c CHAR(10)")
        val toDf = df.to(reordered)
        assert(toDf.schema.map(_.dataType) === Seq(VarcharType(255), CharType(10)))
        checkAnswer(toDf, Row("awesome", "spark     "))
        // Narrowing CHAR length is store assignment and must enforce length.
        checkError(
          exception = intercept[SparkRuntimeException] {
            df.select($"c").to(new StructType().add("c", CharType(3))).collect()
          },
          condition = "EXCEED_LIMIT_LENGTH",
          parameters = Map("limit" -> "3"))
      }

      // DataFrameReader / DataStreamReader user schemas keep CHAR/VARCHAR.
      val readerSchema = new StructType().add("id", CharType(5))
      val csvInput = spark.range(1).map(_.toString)
      val csvDf = spark.read.schema(readerSchema).csv(csvInput)
      assert(csvDf.schema.head.dataType === CharType(5))
      checkAnswer(csvDf, Row("0    "))
      val csvDfDdl = spark.read.schema("id VARCHAR(5)").csv(csvInput)
      assert(csvDfDdl.schema.head.dataType === VarcharType(5))
      withTempPath { dir =>
        spark.range(1).write.save(dir.toString)
        val streamDf = spark.readStream.schema(readerSchema).load(dir.toString)
        assert(streamDf.schema.head.dataType === CharType(5))
        val streamDdl = spark.readStream.schema("id VARCHAR(5)").load(dir.toString)
        assert(streamDdl.schema.head.dataType === VarcharType(5))
      }
    }
  }

  test("SPARK-58794: promotion unifies CHAR/VARCHAR with STRING at plain-string inputs") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTable("std_promote") {
        sql("CREATE TABLE std_promote (c CHAR(5), v VARCHAR(5)) USING parquet")
        sql("INSERT INTO std_promote VALUES ('ab', 'ab')")

        // Expressions requiring all their string inputs to share one type must accept a
        // CHAR/VARCHAR argument alongside a STRING one by promoting it to STRING.
        Seq(
          "overlay(c PLACING 'x' FROM 1)" -> "xb   ",
          "overlay(v PLACING 'x' FROM 1)" -> "xb",
          "string_agg(c, '-')" -> "ab   ",
          "listagg(c, '-')" -> "ab   ",
          "elt(1, c, 'x')" -> "ab   ",
          // right() is RuntimeReplaceable; its literal branches must agree with the substring
          // branch, which promotion has already reduced to STRING.
          "right(c, 2)" -> "  ",
          "left(c, 2)" -> "ab").foreach { case (expr, expected) =>
          val df = sql(s"SELECT $expr AS r FROM std_promote")
          assert(df.schema.head.dataType === StringType, s"$expr should return STRING")
          checkAnswer(df, Row(expected))
        }

        // Transforming expressions must not inherit the input's length constraint: each of these
        // produces a value whose length differs from the CHAR(5) input.
        Seq(
          "reverse(c)" -> "   ba",
          "hex(c)" -> "6162202020",
          "array_join(array(c, c), '-')" -> "ab   -ab   ").foreach { case (expr, expected) =>
          val df = sql(s"SELECT $expr AS r FROM std_promote")
          assert(df.schema.head.dataType === StringType, s"$expr should return STRING")
          checkAnswer(df, Row(expected))
        }

        // Promotion must not reach pass-through / least-common-type sites, which preserve
        // CHAR/VARCHAR.
        Seq(
          "c", "coalesce(c, c)", "case when true then c else c end", "max(c)",
          "element_at(array(c), 1)", "transform(array(c), x -> x)[0]",
          "first_value(c) over (order by 1)").foreach { expr =>
          val df = sql(s"SELECT $expr AS r FROM std_promote")
          assert(df.schema.head.dataType === CharType(5), s"$expr should stay CHAR(5)")
        }

        // reverse() on non-string inputs is unaffected by the promotion.
        assert(sql("SELECT reverse(array(1, 2)) AS r").schema.head.dataType ===
          ArrayType(IntegerType, containsNull = false))
      }
    }
  }

  // Pass-through and container functions that may keep CHAR(n)/VARCHAR(n): aggregates
  // and ordering that return an input unchanged, null-handling, element access,
  // array/map/struct constructors, and collection rearrangements that keep element types.
  // Legitimacy is still per shape: reverse(array(c)) may keep CHAR, reverse(c) must not.
  private val charVarcharPassThroughFunctions = Set(
    "any_value", "approx_top_k", "approx_top_k_accumulate", "array", "array_agg", "array_compact",
    "array_distinct", "array_max", "array_min", "array_repeat", "array_sort", "arrays_zip",
    "coalesce", "collect_list", "collect_set", "collect_union", "concat", "explode",
    "explode_outer", "filter", "first", "first_value", "flatten", "get", "greatest", "ifnull",
    "lag", "last", "last_value", "lead", "least", "map", "map_concat", "map_entries",
    "map_filter", "map_keys", "map_values", "map_zip_with", "max", "max_by", "measure", "min",
    "min_by", "mode", "named_struct", "nth_value", "nullif", "nullifzero", "nvl", "nvl2",
    "reverse", "shuffle", "sort_array", "struct", "transform", "transform_keys",
    "transform_values", "trim_array", "when", "zip_with")

  // String-transforming shapes of otherwise pass-through functions. These must reduce to
  // unconstrained STRING even though the same function keeps CHAR on collection inputs.
  private val charVarcharTransformingCalls = Set(
    "concat(c)", "concat(c, c)", "concat(c, c, c)", "concat(c, 'x')", "concat('x', c)",
    "reverse(c)", "transform(array(c), x -> reverse(x))")

  private val inventoryScalarShapes = Seq(
    "%s(c)", "%s(c, c)", "%s(c, 'x')", "%s('x', c)", "%s(c, 1)", "%s(array(c))",
    "%s(array(c), '-')")

  private val inventoryNestedShapes = Seq(
    "%s(c, c, c)", "%s(array(array(c)))", "%s(named_struct('x', c))",
    "%s(map(c, 1))", "%s(map(1, c))")

  // HOF lambdas and window OVER are the shapes the scalar/nested templates
  // never typecheck. Nested already has "%s(c, c, c)" (translate, and overlay /
  // split_part / substring_index via ANSI cast of the third arg to INT) and
  // scalar already has "%s('x', c)" (format_string / printf). The other
  // templates here add literal argument positions (translate's from/to,
  // overlay / split_part / substring_index's count) and a format string that
  // actually consumes c ('%%s' survives String.format as '%s').
  private val inventoryGatedShapes = Seq(
    "%s(c, 'x', 1)", "%s(c, '-', 1)", "%s(c, c, 1)", "%s(c, 'ab', 'xy')",
    "%s('%%s', c)", "%s(array(c), x -> x)", "%s(array(c), x -> reverse(x))",
    "%s(c) OVER (ORDER BY 1)", "%s(c, 1) OVER (ORDER BY 1)")

  // These must typecheck (not Try.toOption), including on UTF8_LCASE:
  // StringTypeNonCSAICollation rejects only case-sensitive accent-insensitive
  // collations (e.g. UNICODE_AI), not UTF8_LCASE.
  private val requiredTransformingCalls = Seq(
    "translate(c, 'ab', 'xy')",
    "overlay(c, 'x', 1)",
    "overlay(c PLACING 'x' FROM 1)",
    "format_string('%s', c)",
    "printf('%s', c)",
    "split_part(c, '-', 1)",
    "substring_index(c, '-', 1)",
    "transform(array(c), x -> reverse(x))[0]")

  private val requiredPassThroughCalls = Seq(
    "transform(array(c), x -> x)[0]",
    "filter(array(c), x -> true)[0]",
    "lag(c) OVER (ORDER BY 1)",
    "lead(c) OVER (ORDER BY 1)",
    "nth_value(c, 1) OVER (ORDER BY 1)",
    "first_value(c) OVER (ORDER BY 1)")

  private def assertNoInventoriedCharVarcharLeaks(argumentShapes: Seq[String]): Unit = {
    val (passThroughLeaks, transformingLeaks) =
      FunctionRegistry.functionSet.map(_.funcName).toSeq.sorted.flatMap { name =>
        argumentShapes.map(_.format(name)).flatMap { call =>
          // Most shapes do not typecheck for a given function; those are simply not evidence.
          val keepsCharVarchar =
            Try(sql(s"SELECT $call AS r FROM std_inventory").schema.head.dataType)
              .toOption
              .exists(CharVarcharUtils.hasCharVarchar)
          Option.when(keepsCharVarchar &&
            (!charVarcharPassThroughFunctions.contains(name) ||
              charVarcharTransformingCalls.contains(call)))((name, call))
        }
      }.partition { case (_, call) => !charVarcharTransformingCalls.contains(call) }

    assert(passThroughLeaks.isEmpty,
      "these inventoried calls returned a CHAR/VARCHAR type; if they legitimately pass through " +
        "their input type, add the function name to charVarcharPassThroughFunctions: " +
        passThroughLeaks.map(_._2).mkString(", "))
    assert(transformingLeaks.isEmpty,
      "these transforming calls returned a CHAR/VARCHAR type; fix the expression to return " +
        "plain STRING: " + transformingLeaks.map(_._2).mkString(", "))
  }

  private def assertRequiredInventoryCalls(
      transforming: Seq[String],
      passThrough: Seq[String]): Unit = {
    transforming.foreach { call =>
      val dt = sql(s"SELECT $call AS r FROM std_inventory").schema.head.dataType
      assert(!CharVarcharUtils.hasCharVarchar(dt),
        s"$call typechecked but returned $dt; expected plain STRING")
    }
    passThrough.foreach { call =>
      val dt = sql(s"SELECT $call AS r FROM std_inventory").schema.head.dataType
      assert(CharVarcharUtils.hasCharVarchar(dt),
        s"$call typechecked but returned $dt; expected CHAR/VARCHAR")
    }
  }

  private def withInventoryCol(colDdl: String)(body: => Unit): Unit = {
    withTable("std_inventory") {
      sql(s"CREATE TABLE std_inventory ($colDdl) USING parquet")
      body
    }
  }

  test("SPARK-58794: inventoried shapes do not leak CHAR/VARCHAR under standardSemantics") {
    withInventoryCol("c CHAR(5)") {
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        assertNoInventoriedCharVarcharLeaks(inventoryScalarShapes)
      }
    }
  }

  test("SPARK-59016: nested inventoried shapes do not leak CHAR/VARCHAR") {
    withInventoryCol("c CHAR(5)") {
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        assertNoInventoriedCharVarcharLeaks(inventoryNestedShapes)
      }
    }
  }

  test("SPARK-59016: gated inventoried shapes do not leak CHAR/VARCHAR") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      Seq(
        "c CHAR(5)",
        "c VARCHAR(5)",
        "c CHAR(5) COLLATE UTF8_LCASE",
        "c VARCHAR(5) COLLATE UNICODE").foreach { colDdl =>
        withInventoryCol(colDdl) {
          assertNoInventoriedCharVarcharLeaks(inventoryGatedShapes)
        }
      }
    }
  }

  test("SPARK-59016: typecheck-gated transforming calls return STRING") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      Seq(
        "c CHAR(5)",
        "c VARCHAR(5)",
        "c CHAR(5) COLLATE UNICODE",
        "c CHAR(5) COLLATE UTF8_LCASE").foreach { colDdl =>
        withInventoryCol(colDdl) {
          assertRequiredInventoryCalls(
            requiredTransformingCalls, requiredPassThroughCalls)
        }
      }
    }
  }

  test("SPARK-58794: collated mixed-length LCT ignores collation strength for length") {
    val mixedLength =
      """SELECT coalesce(
        |  cast('a' AS CHAR(2) COLLATE UTF8_LCASE),
        |  cast('bb' AS CHAR(4) COLLATE UTF8_LCASE)) AS c""".stripMargin
    val mixedStrength =
      """SELECT coalesce(
        |  cast('a' AS CHAR(2) COLLATE UTF8_LCASE),
        |  cast(1 AS CHAR(4) COLLATE UTF8_LCASE)) AS c""".stripMargin

    Seq(
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true").foreach { case (key, value) =>
      withSQLConf(key -> value) {
        assert(sql(mixedLength).schema.head.dataType === CharType(4, "UTF8_LCASE"),
          s"$key=$value same-strength mixed CHAR lengths")
        assert(sql(mixedStrength).schema.head.dataType === CharType(4, "UTF8_LCASE"),
          s"$key=$value Implicit CHAR(2) vs Default CHAR(4) must widen, not narrow")
        // Mixed strength must still pad the Implicit CHAR(2) to CHAR(4), not keep length 2.
        checkAnswer(sql(mixedStrength), Row("a   "))
      }
    }
  }

  test("SPARK-58794: typed CHAR Literal is re-padded when LCT widens the length") {
    // CollationTypeCoercion.changeType used to `copy(dataType)` on Literal, which would
    // leave CHAR(2) "a " as a CHAR(4) value without the extra pad. SQL CAST is a Cast
    // node so goldens do not cover this; Literal.create does.
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val c2 = Column(Literal.create("a", CharType(2, "UTF8_LCASE")))
      val c4 = Column(Literal.create("bb", CharType(4, "UTF8_LCASE")))
      val coalesced = functions.coalesce(c2, c4)
      val df = spark.range(1).select(coalesced.as("c"))
      assert(df.schema.head.dataType === CharType(4, "UTF8_LCASE"))
      checkAnswer(df, Row("a   "))
    }
  }

  test("SPARK-58794: CHAR/VARCHAR vs non-string follow STRING for compare and COALESCE") {
    // Comparisons promote the string side to the other atomic type; COALESCE uses the same
    // STRING promotion (and the same BOOLEAN path). CHAR/VARCHAR extend StringType, so they must
    // match the STRING analogue on schema, values, and analysis errors. Exact-length CHAR keeps
    // padding from confounding comparisons with the unpadded STRING value.
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      def followString(cvSql: String, strSql: String): Unit = {
        val strResult = Try {
          val df = sql(strSql)
          (df.schema.map(_.dataType), df.collect().toSeq)
        }
        val cvResult = Try {
          val df = sql(cvSql)
          (df.schema.map(_.dataType), df.collect().toSeq)
        }
        (strResult, cvResult) match {
          case (scala.util.Success((st, sr)), scala.util.Success((ct, cr))) =>
            assert(ct === st, s"schema:\n  $cvSql -> $ct\n  $strSql -> $st")
            assert(cr === sr, s"rows:\n  $cvSql -> $cr\n  $strSql -> $sr")
          case (scala.util.Failure(eStr: SparkThrowable),
              scala.util.Failure(eCv: SparkThrowable)) =>
            assert(eCv.getCondition === eStr.getCondition,
              s"$cvSql vs $strSql: ${eCv.getCondition} != ${eStr.getCondition}")
          case (s, c) =>
            fail(s"$cvSql vs $strSql: STRING success=${s.isSuccess} CV success=${c.isSuccess}")
        }
      }

      val combos = Seq(
        ("cast('123' AS CHAR(3))", "cast('123' AS VARCHAR(3))", "cast('123' AS STRING)", "123"),
        ("cast('1.5' AS CHAR(3))", "cast('1.5' AS VARCHAR(3))", "cast('1.5' AS STRING)", "1.5"),
        ("cast('2020-01-02' AS CHAR(10))", "cast('2020-01-02' AS VARCHAR(10))",
          "cast('2020-01-02' AS STRING)", "date'2020-01-02'"),
        ("cast('2020-01-02 03:04:05' AS CHAR(19))", "cast('2020-01-02 03:04:05' AS VARCHAR(19))",
          "cast('2020-01-02 03:04:05' AS STRING)", "timestamp'2020-01-02 03:04:05'"),
        ("cast('true' AS CHAR(4))", "cast('true' AS VARCHAR(4))", "cast('true' AS STRING)", "true"),
        // Padded CHAR vs the same padded STRING / VARCHAR bytes.
        ("cast('123' AS CHAR(5))", "cast('123  ' AS VARCHAR(5))", "cast('123  ' AS STRING)", "123"))

      val templates: Seq[(String, String) => String] = Seq(
        (cv, other) => s"SELECT typeof(coalesce($cv, $other))",
        (cv, other) => s"SELECT coalesce($cv, $other)",
        (cv, other) => s"SELECT $cv = $other",
        (cv, other) => s"SELECT $cv < $other",
        (cv, other) => s"SELECT $cv IN ($other)")

      for ((charExpr, varcharExpr, stringExpr, other) <- combos) {
        for (mk <- templates) {
          followString(mk(charExpr, other), mk(stringExpr, other))
          followString(mk(varcharExpr, other), mk(stringExpr, other))
        }
      }
    }
  }

  test("SPARK-58794: ImplicitTypeCasts promotes CHAR/VARCHAR to STRING") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      def analyzed(sqlText: String): LogicalPlan = sql(sqlText).queryExecution.analyzed
      def exprs(plan: LogicalPlan): Seq[Expression] =
        plan.flatMap(_.expressions.flatMap(e => e +: e.collect { case c => c }))

      val upper = exprs(analyzed("SELECT upper(cast('ab' AS CHAR(2)))"))
        .collect { case u: Upper => u }.head
      assert(upper.child.dataType === StringType)

      val concat = exprs(analyzed(
        "SELECT concat(cast('a' AS CHAR(2)), cast('b' AS CHAR(3)))"))
        .collect { case c: Concat => c }.head
      assert(concat.children.forall(_.dataType == StringType))

      val arrayJoin = exprs(analyzed(
        "SELECT array_join(array(cast('ab' AS CHAR(5))), '-')"))
        .collect { case a: ArrayJoin => a }.head
      assert(arrayJoin.array.dataType === ArrayType(StringType, containsNull = false))

      val stringToMap = exprs(analyzed("SELECT str_to_map(cast('a:1' AS CHAR(5)))"))
        .collect { case s: StringToMap => s }.head
      assert(stringToMap.first.dataType === StringType)
      assert(stringToMap.dataType === MapType(StringType, StringType, valueContainsNull = true))
    }
  }

  test("SPARK-58794: parameterized CHAR/VARCHAR lengths under standardSemantics") {
    // Length positions accept parameter markers (`integerValue` -> `parameterMarker`). Under
    // standardSemantics the bound type stays first-class: CAST keeps CHAR/VARCHAR, pads and
    // enforces length, and DDL schemas retain the substituted n.
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val charDf = spark.sql("SELECT cast('ab' AS CHAR(:n)) AS c", Map("n" -> 5))
      assert(charDf.schema.head.dataType === CharType(5))
      checkAnswer(
        spark.sql("SELECT concat('<', cast('ab' AS CHAR(:n)), '>')", Map("n" -> 5)),
        Row("<ab   >"))

      val varcharDf = spark.sql("SELECT cast('hello' AS VARCHAR(?)) AS c", Array(5))
      assert(varcharDf.schema.head.dataType === VarcharType(5))
      checkAnswer(
        spark.sql("SELECT cast('abcdef' AS VARCHAR(?))", Array(2)),
        Row("ab"))

      withTable("param_varchar", "param_char") {
        spark.sql(
          "CREATE TABLE param_varchar (c VARCHAR(:n)) USING parquet", Map("n" -> 7))
        assert(spark.table("param_varchar").schema.head.dataType === VarcharType(7))
        spark.sql("CREATE TABLE param_char (c CHAR(?)) USING parquet", Array(4))
        assert(spark.table("param_char").schema.head.dataType === CharType(4))
      }

      // Non-integral / negative lengths fail when substituted into the length position.
      checkError(
        exception = intercept[ParseException] {
          spark.sql("SELECT cast('a' AS CHAR(:n))", Map("n" -> -1))
        },
        condition = "PARSE_SYNTAX_ERROR",
        parameters = Map("error" -> "'-'", "hint" -> ""),
        context = ExpectedContext(fragment = ":n", start = 24, stop = 25))
      checkError(
        exception = intercept[ParseException] {
          spark.sql("SELECT cast('a' AS CHAR(:n))", Map("n" -> 1.5))
        },
        condition = "PARSE_SYNTAX_ERROR",
        parameters = Map("error" -> "'1.5D'", "hint" -> ""),
        context = ExpectedContext(fragment = ":n", start = 24, stop = 25))
    }
  }

  test("SPARK-58942: CHAR column vs string literal under standardSemantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTable("contacts", "contacts_by_code") {
        sql("CREATE TABLE contacts (code CHAR(4), name VARCHAR(10)) USING parquet")
        sql("INSERT INTO contacts VALUES ('ab', 'Ada')")
        // A predicate on a CHAR partition column goes through partition pruning instead of a
        // scan filter, so check the same predicates against a table partitioned by the column.
        sql("CREATE TABLE contacts_by_code (name VARCHAR(10), code CHAR(4)) USING parquet " +
          "PARTITIONED BY (code)")
        sql("INSERT INTO contacts_by_code VALUES ('Ada', 'ab')")
        Seq("contacts", "contacts_by_code").foreach { t =>
          checkAnswer(sql(s"SELECT name FROM $t WHERE code = 'ab'"), Seq.empty)
          checkAnswer(sql(s"SELECT name FROM $t WHERE code = 'ab  '"), Row("Ada"))
          checkAnswer(sql(s"SELECT name FROM $t WHERE code IN ('ab', 'cd')"), Seq.empty)
          checkAnswer(sql(s"SELECT name FROM $t WHERE code IN ('ab  ', 'cd')"), Row("Ada"))
        }
        checkAnswer(
          sql("SELECT name FROM contacts WHERE code COLLATE UTF8_BINARY_RTRIM = " +
            "'ab' COLLATE UTF8_BINARY_RTRIM"),
          Row("Ada"))
      }
    }
  }

  test("SPARK-58794: language surfaces keep CHAR/VARCHAR under standardSemantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // CTAS / CREATE VIEW inherit projected CHAR/VARCHAR.
      withTable("std_src", "std_ctas") {
        sql("CREATE TABLE std_src (c CHAR(5), v VARCHAR(5)) USING parquet")
        sql("INSERT INTO std_src VALUES ('ab', 'ab')")
        sql("CREATE TABLE std_ctas USING parquet AS SELECT c, v FROM std_src")
        assert(spark.table("std_ctas").schema.map(_.dataType) ===
          Seq(CharType(5), VarcharType(5)))
        checkAnswer(
          sql("SELECT concat('<', c, '>'), concat('<', v, '>') FROM std_ctas"),
          Row("<ab   >", "<ab>"))
        val cteDf = sql(
          "WITH t AS (SELECT c, v FROM std_src) SELECT typeof(c), typeof(v) FROM t")
        checkAnswer(cteDf, Row("char(5)", "varchar(5)"))
      }
      withTable("std_view_src") {
        withView("std_cv_view", "std_cv_view_v") {
          sql("CREATE TABLE std_view_src (c CHAR(4), v VARCHAR(4)) USING parquet")
          sql("INSERT INTO std_view_src VALUES ('xy', 'ab')")
          sql("CREATE VIEW std_cv_view AS SELECT c FROM std_view_src")
          sql("CREATE VIEW std_cv_view_v AS SELECT v FROM std_view_src")
          assert(spark.table("std_cv_view").schema.head.dataType === CharType(4))
          assert(spark.table("std_cv_view_v").schema.head.dataType === VarcharType(4))
          checkAnswer(
            sql("SELECT concat('<', c, '>') FROM std_cv_view"), Row("<xy  >"))
          checkAnswer(sql("SELECT v FROM std_cv_view_v"), Row("ab"))
        }
      }

      // ALTER COLUMN equal-length CHAR/VARCHAR remains supported with first-class types.
      // VARCHAR widen / CHAR->VARCHAR are allowed by CheckAnalysis on V2 tables
      // (see DSV2CharVarcharDDLTestSuite); V1 file-source ALTER only evolves collation
      // (same StringConstraint), so length changes stay rejected there.
      withTable("std_alter") {
        sql("CREATE TABLE std_alter (c CHAR(4), v VARCHAR(4)) USING parquet")
        sql("ALTER TABLE std_alter CHANGE COLUMN c TYPE CHAR(4)")
        sql("ALTER TABLE std_alter CHANGE COLUMN v TYPE VARCHAR(4)")
        assert(spark.table("std_alter").schema.map(_.dataType) ===
          Seq(CharType(4), VarcharType(4)))
        intercept[AnalysisException] {
          sql("ALTER TABLE std_alter CHANGE COLUMN c TYPE CHAR(5)")
        }
        intercept[AnalysisException] {
          sql("ALTER TABLE std_alter CHANGE COLUMN v TYPE VARCHAR(5)")
        }
      }

      // Session variables: DECLARE / SET keep the type and apply CAST assignment.
      sql("DECLARE OR REPLACE VARIABLE std_char_var CHAR(4)")
      sql("DECLARE OR REPLACE VARIABLE std_varchar_var VARCHAR(4)")
      try {
        sql("SET VARIABLE std_char_var = 'ab'")
        val charVarDf = sql("SELECT std_char_var AS c")
        assert(charVarDf.schema.head.dataType === CharType(4))
        checkAnswer(sql("SELECT concat('<', std_char_var, '>')"), Row("<ab  >"))
        // Oversize by trailing blanks only is trimmed to fit CHAR(n).
        sql("SET VARIABLE std_char_var = 'abcd '")
        checkAnswer(sql("SELECT concat('<', std_char_var, '>')"), Row("<abcd>"))
        intercept[SparkRuntimeException] {
          sql("SET VARIABLE std_char_var = 'abcde'").collect()
        }

        sql("SET VARIABLE std_varchar_var = 'ab'")
        val varcharVarDf = sql("SELECT std_varchar_var AS v")
        assert(varcharVarDf.schema.head.dataType === VarcharType(4))
        checkAnswer(sql("SELECT concat('<', std_varchar_var, '>')"), Row("<ab>"))
        // Oversize by trailing blanks only is trimmed to fit.
        sql("SET VARIABLE std_varchar_var = 'abcd '")
        checkAnswer(sql("SELECT std_varchar_var"), Row("abcd"))
        intercept[SparkRuntimeException] {
          sql("SET VARIABLE std_varchar_var = 'abcde'").collect()
        }
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS std_char_var")
        sql("DROP TEMPORARY VARIABLE IF EXISTS std_varchar_var")
      }

      // SQL scripting local variables keep CHAR/VARCHAR inside a compound statement.
      val localVarScript =
        """
          |BEGIN
          |  DECLARE c CHAR(4);
          |  DECLARE v VARCHAR(4);
          |  SET c = 'ab';
          |  SET v = 'cd';
          |  SELECT typeof(c), concat('<', c, '>'), typeof(v), concat('<', v, '>');
          |END
          |""".stripMargin
      val localVarDf = sql(localVarScript)
      assert(localVarDf.schema.map(_.dataType) ===
        Seq(StringType, StringType, StringType, StringType))
      checkAnswer(localVarDf, Row("char(4)", "<ab  >", "varchar(4)", "<cd>"))
      // Trailing-blank trim on local SET into CHAR/VARCHAR.
      checkAnswer(
        sql(
          """
            |BEGIN
            |  DECLARE c CHAR(4);
            |  DECLARE v VARCHAR(4);
            |  SET c = 'abcd ';
            |  SET v = 'abcd ';
            |  SELECT concat('<', c, '>'), v;
            |END
            |""".stripMargin),
        Row("<abcd>", "abcd"))
      intercept[SparkRuntimeException] {
        sql(
          """
            |BEGIN
            |  DECLARE c CHAR(4);
            |  SET c = 'abcde';
            |END
            |""".stripMargin).collect()
      }
      intercept[SparkRuntimeException] {
        sql(
          """
            |BEGIN
            |  DECLARE v VARCHAR(4);
            |  SET v = 'abcde';
            |END
            |""".stripMargin).collect()
      }

      // Cursor FETCH INTO CHAR/VARCHAR locals applies store assignment (pad / length).
      withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
        val cursorScript =
          """
            |BEGIN
            |  DECLARE fetched_c CHAR(4);
            |  DECLARE fetched_v VARCHAR(4);
            |  DECLARE cur CURSOR FOR
            |    SELECT cast('ab' AS CHAR(4)) AS c, cast('cd' AS VARCHAR(4)) AS v;
            |  OPEN cur;
            |  FETCH cur INTO fetched_c, fetched_v;
            |  SELECT typeof(fetched_c), concat('<', fetched_c, '>'),
            |         typeof(fetched_v), concat('<', fetched_v, '>');
            |  CLOSE cur;
            |END
            |""".stripMargin
        checkAnswer(
          sql(cursorScript),
          Row("char(4)", "<ab  >", "varchar(4)", "<cd>"))

        // FETCH plain STRING into CHAR pads via assignment cast.
        checkAnswer(
          sql(
            """
              |BEGIN
              |  DECLARE fetched CHAR(4);
              |  DECLARE cur CURSOR FOR SELECT 'ab' AS c;
              |  OPEN cur;
              |  FETCH cur INTO fetched;
              |  SELECT typeof(fetched), concat('<', fetched, '>');
              |  CLOSE cur;
              |END
              |""".stripMargin),
          Row("char(4)", "<ab  >"))

        // FETCH into a wider CHAR pads; trailing blanks trim into a shorter target.
        checkAnswer(
          sql(
            """
              |BEGIN
              |  DECLARE fetched CHAR(5);
              |  DECLARE cur CURSOR FOR SELECT cast('xy' AS CHAR(2)) AS c;
              |  OPEN cur;
              |  FETCH cur INTO fetched;
              |  SELECT concat('<', fetched, '>');
              |  CLOSE cur;
              |END
              |""".stripMargin),
          Row("<xy   >"))
        checkAnswer(
          sql(
            """
              |BEGIN
              |  DECLARE fetched_c CHAR(4);
              |  DECLARE fetched_v VARCHAR(4);
              |  DECLARE cur CURSOR FOR
              |    SELECT cast('abcd ' AS CHAR(5)) AS c, cast('abcd ' AS VARCHAR(5)) AS v;
              |  OPEN cur;
              |  FETCH cur INTO fetched_c, fetched_v;
              |  SELECT concat('<', fetched_c, '>'), fetched_v;
              |  CLOSE cur;
              |END
              |""".stripMargin),
          Row("<abcd>", "abcd"))
        intercept[SparkRuntimeException] {
          sql(
            """
              |BEGIN
              |  DECLARE fetched VARCHAR(2);
              |  DECLARE cur CURSOR FOR SELECT cast('abcd' AS VARCHAR(4)) AS v;
              |  OPEN cur;
              |  FETCH cur INTO fetched;
              |  CLOSE cur;
              |END
              |""".stripMargin).collect()
        }
      }

      // SQL FUNCTION params/RETURNS apply store assignment (pad, blank-trim, overflow).
      sql("CREATE OR REPLACE TEMPORARY FUNCTION std_char_fn() RETURNS CHAR(3) RETURN 'a'")
      sql(
        """CREATE OR REPLACE TEMPORARY FUNCTION std_varchar_ret()
          |RETURNS VARCHAR(3) RETURN 'ab'""".stripMargin)
      sql(
        """CREATE OR REPLACE TEMPORARY FUNCTION std_char_param(x CHAR(3))
          |RETURNS CHAR(3) RETURN x""".stripMargin)
      sql(
        """CREATE OR REPLACE TEMPORARY FUNCTION std_varchar_param(x VARCHAR(3))
          |RETURNS VARCHAR(3) RETURN x""".stripMargin)
      try {
        val fnDf = sql("SELECT std_char_fn() AS c")
        assert(fnDf.schema.head.dataType === CharType(3))
        checkAnswer(sql("SELECT concat('<', std_char_fn(), '>')"), Row("<a  >"))
        val retVarcharDf = sql("SELECT std_varchar_ret() AS v")
        assert(retVarcharDf.schema.head.dataType === VarcharType(3))
        checkAnswer(retVarcharDf, Row("ab"))

        // STRING -> CHAR(n) param: pad; trailing blanks trim; non-blank overflow errors.
        val charParamDf = sql("SELECT std_char_param('a') AS c")
        assert(charParamDf.schema.head.dataType === CharType(3))
        checkAnswer(sql("SELECT concat('<', std_char_param('a'), '>')"), Row("<a  >"))
        checkAnswer(
          sql("SELECT concat('<', std_char_param('abc '), '>')"),
          Row("<abc>"))
        intercept[SparkRuntimeException] {
          sql("SELECT std_char_param('abcd')").collect()
        }

        val paramDf = sql("SELECT std_varchar_param('ab') AS v")
        assert(paramDf.schema.head.dataType === VarcharType(3))
        checkAnswer(paramDf, Row("ab"))
        checkAnswer(sql("SELECT std_varchar_param('abc ')"), Row("abc"))
        intercept[SparkRuntimeException] {
          sql("SELECT std_varchar_param('abcd')").collect()
        }
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS std_char_fn")
        sql("DROP TEMPORARY FUNCTION IF EXISTS std_varchar_ret")
        sql("DROP TEMPORARY FUNCTION IF EXISTS std_char_param")
        sql("DROP TEMPORARY FUNCTION IF EXISTS std_varchar_param")
      }
    }
  }

  test("SPARK-58814: major formats preserve CHAR/VARCHAR schemas and values") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      Seq("parquet", "orc").foreach { format =>
        Seq("v1" -> format, "v2" -> "").foreach { case (sourceVersion, useV1List) =>
          withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> useV1List) {
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              val input = spark.range(1).selectExpr(
                "cast('ab' AS CHAR(4)) AS c",
                "cast('xy' AS VARCHAR(3)) AS v",
                "named_struct('c', cast('z' AS CHAR(2))) AS s",
                "array(cast('q' AS VARCHAR(2))) AS a",
                "map(cast('k' AS CHAR(2)), cast('v' AS VARCHAR(2))) AS m")
              input.write.mode("overwrite").format(format).save(path)

              val vectorizedReaderModes = if (format == "orc") Seq(true, false) else Seq(true)
              vectorizedReaderModes.foreach { vectorizedReaderEnabled =>
                withSQLConf(
                    SQLConf.ORC_VECTORIZED_READER_ENABLED.key ->
                      vectorizedReaderEnabled.toString) {
                  val readBack = spark.read.format(format).load(path)
                  assert(DataType.equalsIgnoreNullability(readBack.schema, input.schema),
                    s"$format $sourceVersion lost CHAR/VARCHAR schema")
                  checkAnswer(
                    readBack.selectExpr(
                      "concat('<', c, '>')",
                      "v",
                      "concat('<', s.c, '>')",
                      "a",
                      "m"),
                    Row("<ab  >", "xy", "<z >", Seq("q"), Map("k " -> "v")))

                  withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
                    val readOff = spark.read.format(format).load(path)
                    assert(DataType.equalsIgnoreNullability(
                      readOff.schema,
                      CharVarcharUtils.replaceCharVarcharWithString(input.schema)))
                  }
                  withSQLConf(
                      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
                      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
                      SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
                    assert(DataType.equalsIgnoreNullability(
                      spark.read.format(format).load(path).schema,
                      input.schema))
                  }
                }
              }
            }
          }
        }
      }

      Seq("parquet", "orc", "csv").foreach { format =>
        Seq("v1" -> format, "v2" -> "").foreach { case (sourceVersion, useV1List) =>
          withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> useV1List) {
            withTempPath { dir =>
              Seq("ab").toDF("c").write.format(format).save(dir.getCanonicalPath)
              val charDf = spark.read.schema("c CHAR(4)").format(format)
                .load(dir.getCanonicalPath)
              checkAnswer(charDf.selectExpr("concat('<', c, '>')"), Row("<ab  >"))
            }
            withTempPath { dir =>
              Seq("abcdef").toDF("c").write.format(format).save(dir.getCanonicalPath)
              Seq("CHAR", "VARCHAR").foreach { typ =>
                withClue(s"$format $sourceVersion $typ: ") {
                  // CSV's default PERMISSIVE mode treats a length overflow as a corrupt
                  // field (null). FAILFAST surfaces EXCEED_LIMIT_LENGTH, matching from_csv.
                  val reader = spark.read.schema(s"c $typ(4)").format(format)
                  if (format == "csv") {
                    val csvDf = reader.option("mode", "FAILFAST")
                      .load(dir.getCanonicalPath)
                    assertParseExceedLimitError(csvDf.collect(), expectedLimit = "4")
                  } else {
                    val readDf = reader.load(dir.getCanonicalPath)
                    checkError(
                      exception = intercept[SparkRuntimeException] {
                        readDf.collect()
                      },
                      condition = "EXCEED_LIMIT_LENGTH",
                      parameters = Map("limit" -> "4"))
                  }
                }
              }
            }

            val table = s"std_${format}_${sourceVersion}_assignment"
            withTable(table) {
              sql(s"CREATE TABLE $table (c CHAR(4), v VARCHAR(4)) USING $format")
              sql(s"INSERT INTO $table VALUES ('ab', 'xy')")
              assert(spark.table(table).schema.map(_.dataType) ===
                Seq(CharType(4), VarcharType(4)))
              checkAnswer(
                sql(s"SELECT concat('<', c, '>'), v FROM $table"),
                Row("<ab  >", "xy"))
              checkError(
                exception = intercept[SparkRuntimeException] {
                  sql(s"INSERT INTO $table VALUES ('abcde', 'xy')").collect()
                },
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "4"))
            }
          }
        }
      }

      Seq("v1" -> "orc", "v2" -> "").foreach { case (sourceVersion, useV1List) =>
        Seq(true, false).foreach { vectorizedReaderEnabled =>
          withSQLConf(
              SQLConf.USE_V1_SOURCE_LIST.key -> useV1List,
              SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorizedReaderEnabled.toString) {
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              spark.range(1).selectExpr(
                "named_struct('c', 'abcdef') AS s",
                "array('abcdef') AS a",
                "map('abcdef', 'ok') AS mk",
                "map('ok', 'abcdef') AS mv")
                .write.mode("overwrite").orc(path)
              val readBack = spark.read.schema(
                """s STRUCT<c: CHAR(4)>,
                  |a ARRAY<VARCHAR(4)>,
                  |mk MAP<CHAR(4), VARCHAR(4)>,
                  |mv MAP<CHAR(4), VARCHAR(4)>""".stripMargin).orc(path)
              Seq("s.c", "a", "mk", "mv").foreach { field =>
                withClue(
                    s"ORC $sourceVersion vectorized=$vectorizedReaderEnabled $field: ") {
                  checkError(
                    exception = intercept[SparkRuntimeException] {
                      readBack.selectExpr(field).collect()
                    },
                    condition = "EXCEED_LIMIT_LENGTH",
                    parameters = Map("limit" -> "4"))
                }
              }
            }
            // Spark ORC files store CHAR/VARCHAR as STRING plus spark.sql.catalyst.type metadata.
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              val input = Dataset.ofRows(spark, Project(Seq(
                Alias(Literal(UTF8String.fromString("ab"), CharType(4)), "c")(),
                Alias(Literal(UTF8String.fromString("xy"), VarcharType(4)), "v")()),
                OneRowRelation()))
              input.write.mode("overwrite").orc(path)
              val readBack = spark.read.orc(path)
              assert(readBack.schema.map(_.dataType) === Seq(CharType(4), VarcharType(4)))
              checkAnswer(
                readBack.selectExpr("concat('<', c, '>')", "v"),
                Row("<ab  >", "xy"))
            }

            withTempPath { dir =>
              val path = dir.getCanonicalPath
              Seq("abcdef").toDF("v").write.mode("overwrite").orc(path)
              val table = "std_orc_view_source"
              val view = "std_orc_view"
              withTable(table) {
                withView(view) {
                  sql(s"CREATE TABLE $table (v VARCHAR(4)) USING orc LOCATION '$path'")
                  sql(s"CREATE VIEW $view AS SELECT v FROM $table")
                  // The view was created under standard semantics, but the caller session does not
                  // use them.
                  withSQLConf(
                      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
                      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
                    withClue(
                        s"ORC view $sourceVersion vectorized=$vectorizedReaderEnabled: ") {
                      checkError(
                        exception = intercept[SparkRuntimeException] {
                          sql(s"SELECT * FROM $view").collect()
                        },
                        condition = "EXCEED_LIMIT_LENGTH",
                        parameters = Map("limit" -> "4"))
                    }
                  }
                }
              }
            }
          }
        }
      }

      // First-class types off: CAST CHAR is STRING before the writer, so ORC does not stamp CHAR.
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark.range(1).selectExpr("cast('ab' AS CHAR(4)) AS c")
            .write.mode("overwrite").orc(path)
          assert(spark.read.orc(path).schema.head.dataType === StringType)
        }
      }
      // ORC stamps collated unbounded STRING as plain "string"; the inferred type is the
      // same as Avro, which omits the catalyst property on unbounded STRING.
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.range(1).selectExpr("cast('ab' AS STRING COLLATE UTF8_LCASE) AS c")
          .write.mode("overwrite").orc(path)
        assert(spark.read.orc(path).schema.head.dataType === StringType)
      }

      // Avro conversion stamps CHAR/VARCHAR (including nested fields and CHAR map keys).
      // The avro data source lives in connector/avro; sql/core still owns toAvroType,
      // serializer, and deserializer, so round-trip CHAR/VARCHAR here with a DataFileWriter.
      val converters = org.apache.spark.sql.avro.SchemaConverters
      Seq(CharType(5), VarcharType(7)).foreach { dt =>
        val avro = converters.toAvroType(dt, nullable = false)
        val back = converters.toSqlType(avro).dataType
        assert(back === dt, s"Avro round-trip lost $dt, got $back")
      }
      val nestedSchema = new StructType()
        .add("c", CharType(4))
        .add("s", new StructType().add("f", VarcharType(3)))
        .add("m", MapType(CharType(2), VarcharType(3)))
      val nestedAvro = converters.toAvroType(nestedSchema, nullable = false)
      assert(converters.toSqlType(nestedAvro).dataType === nestedSchema)
      val badStamp = org.apache.avro.SchemaBuilder.builder().stringType()
      badStamp.addProp("spark.sql.catalyst.type", "int")
      val badStampErr = intercept[Exception] {
        converters.toSqlType(badStamp)
      }
      assert(badStampErr.getMessage.contains("STRING subtype") ||
        Option(badStampErr.getCause).exists(_.getMessage.contains("STRING subtype")))
      // Flag-off replace happens before Avro sees the type, so CHAR is not stamped.
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        val replaced = CharVarcharUtils.replaceCharVarcharWithString(CharType(4))
        assert(replaced === StringType)
        val replacedAvro = converters.toAvroType(replaced, nullable = false)
        assert(replacedAvro.getProp("spark.sql.catalyst.type") === null)
        assert(converters.toSqlType(replacedAvro).dataType === StringType)
      }

      withTempPath { file =>
        val ser = new org.apache.spark.sql.avro.AvroSerializer(
          nestedSchema, nestedAvro, nullable = false)
        // File-scan deserializers do not assign CHAR padding; values are stored padded.
        val row = org.apache.spark.sql.catalyst.InternalRow(
          org.apache.spark.unsafe.types.UTF8String.fromString("ab  "),
          org.apache.spark.sql.catalyst.InternalRow(
            org.apache.spark.unsafe.types.UTF8String.fromString("xy")),
          new org.apache.spark.sql.catalyst.util.ArrayBasedMapData(
            new org.apache.spark.sql.catalyst.util.GenericArrayData(Array(
              org.apache.spark.unsafe.types.UTF8String.fromString("k "))),
            new org.apache.spark.sql.catalyst.util.GenericArrayData(Array(
              org.apache.spark.unsafe.types.UTF8String.fromString("v")))))
        val record = ser.serialize(row)
          .asInstanceOf[org.apache.avro.generic.GenericRecord]
        val writer = new org.apache.avro.file.DataFileWriter(
          new org.apache.avro.generic.GenericDatumWriter[org.apache.avro.generic.GenericRecord](
            nestedAvro))
        writer.create(nestedAvro, file)
        writer.append(record)
        writer.close()
        val reader = new org.apache.avro.file.DataFileReader(
          file,
          new org.apache.avro.generic.GenericDatumReader[org.apache.avro.generic.GenericRecord]())
        try {
          assert(converters.toSqlType(reader.getSchema).dataType === nestedSchema)
          val deser = new org.apache.spark.sql.avro.AvroDeserializer(
            nestedAvro, nestedSchema, "CORRECTED", false, "", -1)
          val back = deser.deserialize(reader.next()).get
            .asInstanceOf[org.apache.spark.sql.catalyst.InternalRow]
          assert(back.getUTF8String(0).toString === "ab  ")
          val nestedField = back.getStruct(1, 1)
          assert(nestedField.getUTF8String(0).toString === "xy")
          val mapData = back.getMap(2)
          assert(mapData.numElements() === 1)
          assert(mapData.keyArray().getUTF8String(0).toString === "k ")
          assert(mapData.valueArray().getUTF8String(0).toString === "v")
        } finally {
          reader.close()
        }
      }

      // SPARK-60242: from_avro-equivalent decode assigns CHAR/VARCHAR STRING values.
      // File-scan deserializers (default) and to_avro encoding do not.
      Seq(CharType(4), VarcharType(4)).foreach { dt =>
        val avro = converters.toAvroType(dt, nullable = false)
        val fromAvroDeser = new org.apache.spark.sql.avro.AvroDeserializer(
          avro, dt, "CORRECTED", false, "", -1,
          applyCharVarcharAssignment = true,
          charVarcharStandardSemanticsOverride = None)
        val scanDeser = new org.apache.spark.sql.avro.AvroDeserializer(
          avro, dt, "CORRECTED", false, "", -1)
        val padded = dt match {
          case _: CharType => "ab  "
          case _ => "ab"
        }
        assert(
          fromAvroDeser.deserialize(new org.apache.avro.util.Utf8("ab")).get.toString === padded,
          s"from_avro-equivalent decode should assign $dt")
        assert(
          scanDeser.deserialize(new org.apache.avro.util.Utf8("ab")).get.toString === "ab",
          s"file-scan decode should not assign $dt")
        checkError(
          exception = intercept[SparkRuntimeException] {
            fromAvroDeser.deserialize(new org.apache.avro.util.Utf8("abcde"))
          },
          condition = "EXCEED_LIMIT_LENGTH",
          parameters = Map("limit" -> "4"))
        val ser = new org.apache.spark.sql.avro.AvroSerializer(dt, avro, nullable = false)
        val encoded = ser.serialize(
          org.apache.spark.unsafe.types.UTF8String.fromString("ab"))
          .asInstanceOf[org.apache.avro.util.Utf8]
        assert(encoded.toString === "ab", s"to_avro-equivalent encode should not assign $dt")
      }

      val enumSchema = org.apache.avro.Schema.createEnum(
        "Spark60242Enum", "", "", java.util.Arrays.asList("ab", "cd"))
      val enumVal = new org.apache.avro.generic.GenericData.EnumSymbol(enumSchema, "ab")
      val enumDeser = new org.apache.spark.sql.avro.AvroDeserializer(
        enumSchema, CharType(4), "CORRECTED", false, "", -1,
        applyCharVarcharAssignment = true,
        charVarcharStandardSemanticsOverride = None)
      assert(
        enumDeser.deserialize(enumVal).get.toString === "ab",
        "ENUM symbols must not be CHAR-padded")

      val mapDt = MapType(CharType(2), IntegerType)
      val mapAvro = converters.toAvroType(mapDt, nullable = false)
      val shortKeyMap = new java.util.HashMap[AnyRef, AnyRef]()
      shortKeyMap.put(new org.apache.avro.util.Utf8("a"), Integer.valueOf(1))
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        val captured = new org.apache.spark.sql.avro.AvroDeserializer(
          mapAvro, mapDt, "CORRECTED", false, "", -1,
          applyCharVarcharAssignment = false,
          charVarcharStandardSemanticsOverride = Some(true))
        checkError(
          exception = intercept[SparkRuntimeException] {
            captured.deserialize(shortKeyMap)
          },
          condition = "UNSUPPORTED_AVRO_CHAR_VARCHAR_MAP_KEY",
          sqlState = "0A000",
          parameters = Map("key" -> "'a'", "dataType" -> "\"CHAR(2)\""))
        val live = new org.apache.spark.sql.avro.AvroDeserializer(
          mapAvro, mapDt, "CORRECTED", false, "", -1)
        val liveMap = live.deserialize(shortKeyMap).get
          .asInstanceOf[org.apache.spark.sql.catalyst.util.MapData]
        assert(liveMap.keyArray().getUTF8String(0).toString === "a")
      }

      // JSON has no embedded schema, so a user-specified schema supplies the logical type.
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.range(1).selectExpr("cast(id AS STRING) AS c").write.mode("overwrite")
          .json(s"$path/json")
        val jsonDf = spark.read.schema("c CHAR(5)").json(s"$path/json")
        assert(jsonDf.schema.head.dataType === CharType(5))
        checkAnswer(jsonDf.selectExpr("concat('<', c, '>')"), Row("<0    >"))
      }
    }
  }

  test("SPARK-58814: preserve-only ORC CHAR/VARCHAR inference and STRING values") {
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      Seq("v1" -> "orc", "v2" -> "").foreach { case (sourceVersion, useV1List) =>
        Seq(true, false).foreach { vectorizedReaderEnabled =>
          withSQLConf(
              SQLConf.USE_V1_SOURCE_LIST.key -> useV1List,
              SQLConf.ORC_VECTORIZED_READER_ENABLED.key ->
                vectorizedReaderEnabled.toString) {
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              spark.range(1).selectExpr(
                "cast('ab' AS CHAR(4)) AS c",
                "cast('xy' AS VARCHAR(4)) AS v")
                .write.mode("overwrite").orc(path)
              val inferred = spark.read.orc(path)
              withClue(s"ORC $sourceVersion vectorized=$vectorizedReaderEnabled infer: ") {
                assert(inferred.schema.map(_.dataType) === Seq(CharType(4), VarcharType(4)))
                checkAnswer(
                  inferred.selectExpr("concat('<', c, '>')", "v"),
                  Row("<ab  >", "xy"))
              }
            }
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              Seq("abcdef").toDF("c").write.mode("overwrite").orc(path)
              Seq("CHAR", "VARCHAR").foreach { typ =>
                withClue(
                    s"ORC $sourceVersion vectorized=$vectorizedReaderEnabled $typ: ") {
                  val readDf = spark.read.schema(s"c $typ(4)").orc(path)
                  assert(readDf.schema.head.dataType ===
                    (if (typ == "CHAR") CharType(4) else VarcharType(4)))
                  // Collect InternalRows so CHAR does not hit SafeProjection write-side
                  // checks. This pins that ORC did not truncate the stored STRING.
                  val values = readDf.queryExecution.toRdd.map(_.getUTF8String(0).toString)
                    .collect()
                  assert(values === Array("abcdef"))
                }
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-58802: single-pass resolver agrees with fixed-point under standardSemantics") {
    // Pin dual run explicitly so this coverage cannot be silently lost: the HybridAnalyzer
    // compares output schema and normalized plan across the
    // two analyzers and fails with HYBRID_ANALYZER_EXCEPTION on any divergence. Resolver has no
    // Char/Varchar-specific logic; it inherits Expression.dataType and shared TypeCoercion, so
    // this matrix is the proof that least common type, CAST, and promotion stay aligned.
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_EXPOSE_RESOLVER_GUARD_FAILURE.key -> "true") {
      def sql(sqlText: String): DataFrame = {
        val parsed = spark.sessionState.sqlParser.parsePlan(sqlText)
        val unsupportedReason =
          new ResolverGuard(spark.sessionState.catalogManager).apply(parsed).planUnsupportedReason
        assert(
          unsupportedReason.isEmpty,
          s"ResolverGuard skipped dual-run for [$sqlText]: $unsupportedReason")
        spark.sql(sqlText)
      }

      // CAST / try_cast introduce the type.
      assert(sql("SELECT CAST('ab' AS CHAR(5)) AS c").schema.head.dataType === CharType(5))
      assert(sql("SELECT CAST('hello' AS VARCHAR(5)) AS c").schema.head.dataType ===
        VarcharType(5))
      assert(sql("SELECT try_cast('abcdef' AS CHAR(2)) AS c").schema.head.dataType ===
        CharType(2))
      checkAnswer(sql("SELECT try_cast('abcdef' AS VARCHAR(2)) AS c"), Row("ab"))
      checkAnswer(
        sql("SELECT coalesce(CAST('abcdef' AS VARCHAR(2)), CAST('x' AS VARCHAR(4))) AS c"),
        Row("ab"))
      checkAnswer(
        sql("SELECT CAST('abcdef' AS VARCHAR(2)) IN (CAST('ab' AS VARCHAR(4)))"),
        Row(true))
      checkAnswer(
        sql("""SELECT coalesce(
          |  CAST('abcdef' AS VARCHAR(2) COLLATE UTF8_LCASE),
          |  CAST('x' AS VARCHAR(4) COLLATE UTF8_LCASE)) AS c""".stripMargin),
        Row("ab"))

      // Least common type: COALESCE / CASE / NULL / CHAR+VARCHAR / CHAR+STRING.
      assert(sql(
        "SELECT coalesce(CAST('a' AS VARCHAR(3)), CAST('bb' AS VARCHAR(7))) AS c")
        .schema.head.dataType === VarcharType(7))
      assert(sql(
        "SELECT coalesce(CAST('a' AS CHAR(2)), CAST('bb' AS VARCHAR(4))) AS c")
        .schema.head.dataType === VarcharType(4))
      assert(sql(
        "SELECT coalesce(CAST('a' AS CHAR(2)), 'bb') AS c")
        .schema.head.dataType === StringType)
      assert(sql(
        "SELECT coalesce(CAST('a' AS CHAR(5)), CAST(NULL AS CHAR(5))) AS c")
        .schema.head.dataType === CharType(5))
      assert(sql(
        "SELECT CASE WHEN true THEN CAST('a' AS CHAR(2)) ELSE CAST('bb' AS CHAR(4)) END AS c")
        .schema.head.dataType === CharType(4))
      assert(sql(
        "SELECT CASE WHEN false THEN CAST('a' AS VARCHAR(2)) ELSE CAST('bb' AS CHAR(4)) END AS c")
        .schema.head.dataType === VarcharType(4))

      // IN-list common type (side condition uses LCT; result is boolean).
      checkAnswer(
        sql("SELECT CAST('a' AS CHAR(2)) IN (CAST('a ' AS CHAR(2)), CAST('bbb' AS VARCHAR(3)))"),
        Row(true))

      // Transforming operators return STRING.
      assert(sql("SELECT upper(CAST('ab' AS CHAR(2))) AS c").schema.head.dataType === StringType)
      assert(sql("SELECT lower(CAST('AB' AS VARCHAR(2))) AS c").schema.head.dataType ===
        StringType)
      assert(sql("SELECT CAST('a' AS CHAR(1)) || CAST('b' AS VARCHAR(1)) AS c")
        .schema.head.dataType === StringType)
      assert(sql("SELECT concat(CAST('a' AS CHAR(2)), CAST('b' AS CHAR(3))) AS c")
        .schema.head.dataType === StringType)
      assert(sql("SELECT substr(CAST('hello' AS VARCHAR(5)), 1, 2) AS c")
        .schema.head.dataType === StringType)
      assert(sql("SELECT trim(CAST('ab  ' AS CHAR(4))) AS c").schema.head.dataType === StringType)
      assert(sql("SELECT regexp_replace(CAST('ab' AS CHAR(2)), 'a', 'x') AS c")
        .schema.head.dataType === StringType)
      assert(sql("SELECT mask(CAST('ab' AS CHAR(2))) AS c").schema.head.dataType === StringType)
      assert(sql("SELECT split(CAST('a,b' AS CHAR(3)), ',') AS c").schema.head.dataType ===
        ArrayType(StringType, containsNull = false))
      // Promotion after least common type: coalesce stays CHAR, upper widens to STRING.
      assert(sql(
        "SELECT upper(coalesce(CAST('a' AS CHAR(2)), CAST('b' AS CHAR(4)))) AS c")
        .schema.head.dataType === StringType)

      // Set-operation LCT.
      val union = sql(
        """SELECT CAST('a' AS VARCHAR(3)) AS c
          |UNION ALL
          |SELECT CAST('abcd' AS VARCHAR(8)) AS c""".stripMargin)
      assert(union.schema.head.dataType === VarcharType(8))
      checkAnswer(union, Seq(Row("a"), Row("abcd")))

      val intersect = sql(
        """SELECT CAST('ab' AS CHAR(2)) AS c
          |INTERSECT
          |SELECT CAST('ab' AS CHAR(4)) AS c""".stripMargin)
      assert(intersect.schema.head.dataType === CharType(4))
      checkAnswer(intersect, Seq(Row("ab  ")))

      // Nested types keep CHAR/VARCHAR through analysis.
      assert(sql("SELECT array(CAST('a' AS CHAR(2)), CAST('bb' AS CHAR(3))) AS c")
        .schema.head.dataType === ArrayType(CharType(3), containsNull = false))
      assert(sql("SELECT struct(CAST('a' AS CHAR(2)) AS f) AS c")
        .schema.head.dataType ===
        StructType(Seq(StructField("f", CharType(2), nullable = false))))

      // Collated mixed-length LCT (the CollationTypeCoercion equal-strength and
      // mixed-strength paths). Set ops have a separate resolver path.
      assert(sql(
        """SELECT coalesce(
          |  CAST('a' AS CHAR(2) COLLATE UTF8_LCASE),
          |  CAST('bb' AS CHAR(4) COLLATE UTF8_LCASE)) AS c""".stripMargin)
        .schema.head.dataType === CharType(4, "UTF8_LCASE"))
      assert(sql(
        """SELECT coalesce(
          |  CAST('a' AS CHAR(2) COLLATE UTF8_LCASE),
          |  CAST(1 AS CHAR(4) COLLATE UTF8_LCASE)) AS c""".stripMargin)
        .schema.head.dataType === CharType(4, "UTF8_LCASE"))
      checkAnswer(
        sql("SELECT CAST('a' AS CHAR(2) COLLATE UTF8_LCASE) = " +
          "CAST('a' AS CHAR(4) COLLATE UTF8_LCASE)"),
        Row(true))
      checkAnswer(
        sql("SELECT CAST('a' AS CHAR(2) COLLATE UTF8_LCASE) IN " +
          "(CAST('a' AS CHAR(4) COLLATE UTF8_LCASE))"),
        Row(true))
      checkAnswer(
        sql("SELECT CAST('a' AS CHAR(2) COLLATE UTF8_LCASE) = " +
          "CAST('a' AS VARCHAR(2) COLLATE UTF8_LCASE)"),
        Row(false))
      checkAnswer(
        sql("SELECT CAST('a' AS CHAR(2) COLLATE UTF8_LCASE) IN " +
          "(CAST('a' AS VARCHAR(2) COLLATE UTF8_LCASE))"),
        Row(false))

      val mixedCharUnion = sql(
        """SELECT CAST('a' AS CHAR(2)) AS c
          |UNION ALL
          |SELECT CAST('bb' AS CHAR(4)) AS c""".stripMargin)
      assert(mixedCharUnion.schema.head.dataType === CharType(4))
      checkAnswer(mixedCharUnion, Seq(Row("a   "), Row("bb  ")))

      // Bare column references keep the declared type through dual-run analysis.
      withTable("char_varchar_dual_run") {
        spark.sql("CREATE TABLE char_varchar_dual_run (c CHAR(5), v VARCHAR(5)) USING parquet")
        spark.sql("INSERT INTO char_varchar_dual_run VALUES ('ab', 'ab')")
        val df = sql("SELECT c, v FROM char_varchar_dual_run")
        assert(df.schema("c").dataType === CharType(5))
        assert(df.schema("v").dataType === VarcharType(5))
        checkAnswer(df, Row("ab   ", "ab"))
      }
    }
  }

  test("invalidate char/varchar in functions") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("""SELECT from_json('{"a": "str"}', 'a CHAR(5)')""")
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING",
      parameters = Map.empty,
      context = ExpectedContext(
        fragment = "from_json('{\"a\": \"str\"}', 'a CHAR(5)')",
        start = 7,
        stop = 44)
    )
    withSQLConf((SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "true")) {
      val df = sql("""SELECT from_json('{"a": "str"}', 'a CHAR(5)')""")
      checkAnswer(df, Row(Row("str")))
      val schema = df.schema.head.dataType.asInstanceOf[StructType]
      assert(schema.map(_.dataType) == Seq(StringType))
    }
  }

  test("invalidate char/varchar in SparkSession createDataframe") {
    val df = spark.range(10).map(_.toString).toDF()
    val schema = new StructType().add("id", CharType(5))
    checkError(
      exception = intercept[AnalysisException] {
        spark.createDataFrame(df.collectAsList(), schema)
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"
    )
    checkError(
      exception = intercept[AnalysisException] {
        spark.createDataFrame(df.rdd, schema)
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"
    )
    checkError(
      exception = intercept[AnalysisException] {
        spark.createDataFrame(df.toJavaRDD, schema)
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"
    )
    withSQLConf((SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "true")) {
      val df1 = spark.createDataFrame(df.collectAsList(), schema)
      checkAnswer(df1, df)
      assert(df1.schema.head.dataType === StringType)
    }
  }

  test("invalidate char/varchar in spark.read.schema") {
    checkError(
      exception = intercept[AnalysisException] {
        spark.read.schema(new StructType().add("id", CharType(5)))
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING")
    checkError(
      exception = intercept[AnalysisException] {
        spark.read.schema("id char(5)")
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"
    )
    withSQLConf((SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "true")) {
      val ds = spark.range(10).map(_.toString)
      val df1 = spark.read.schema(new StructType().add("id", CharType(5))).csv(ds)
      assert(df1.schema.map(_.dataType) == Seq(StringType))
      val df2 = spark.read.schema("id char(5)").csv(ds)
      assert(df2.schema.map(_.dataType) == Seq(StringType))

      def checkSchema(df: DataFrame): Unit = {
        val schemas = df.queryExecution.analyzed.collect {
          case l: LogicalRelation => l.relation.schema
          case d: DataSourceV2Relation => CatalogV2Util.v2ColumnsToStructType(d.table.columns())
        }
        assert(schemas.length == 1)
        assert(schemas.head.map(_.dataType) == Seq(StringType))
      }

      // user-specified schema in DataFrameReader: DSV1
      checkSchema(spark.read.schema(new StructType().add("id", CharType(5)))
        .format(classOf[SimpleInsertSource].getName).load())
      checkSchema(spark.read.schema("id char(5)")
        .format(classOf[SimpleInsertSource].getName).load())

      // user-specified schema in DataFrameReader: DSV2
      checkSchema(spark.read.schema(new StructType().add("id", CharType(5)))
        .format(classOf[SchemaRequiredDataSource].getName).load())
      checkSchema(spark.read.schema("id char(5)")
        .format(classOf[SchemaRequiredDataSource].getName).load())
    }
  }

  test("invalidate char/varchar in udf's result type") {
    checkError(
      exception = intercept[AnalysisException] {
        spark.udf.register("testchar", () => "B", VarcharType(1))
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"
    )
    checkError(
      exception = intercept[AnalysisException] {
        spark.udf.register("testchar2", (x: String) => x, VarcharType(1))
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"
    )
    withSQLConf((SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "true")) {
      spark.udf.register("testchar", () => "B", VarcharType(1))
      spark.udf.register("testchar2", (x: String) => x, VarcharType(1))
      val df1 = spark.sql("select testchar()")
      checkAnswer(df1, Row("B"))
      assert(df1.schema.head.dataType === StringType)
      val df2 = spark.sql("select testchar2('abc')")
      checkAnswer(df2, Row("abc"))
      assert(df2.schema.head.dataType === StringType)
    }
  }

  test("invalidate char/varchar in spark.readStream.schema") {
    checkError(
      exception = intercept[AnalysisException] {
        spark.readStream.schema(new StructType().add("id", CharType(5)))
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"
    )
    checkError(
      exception = intercept[AnalysisException] {
        spark.readStream.schema("id char(5)")
      },
      condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"
    )
    withSQLConf((SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "true")) {
      withTempPath { dir =>
        spark.range(2).write.save(dir.toString)
        val df1 = spark.readStream.schema(new StructType().add("id", CharType(5)))
          .load(dir.toString)
        assert(df1.schema.map(_.dataType) == Seq(StringType))
        val df2 = spark.readStream.schema("id char(5)").load(dir.toString)
        assert(df2.schema.map(_.dataType) == Seq(StringType))
      }
    }
  }

  test("SPARK-44409: Handle char/varchar in Dataset.to to keep consistent with others") {
    val newSchema = StructType.fromDDL("v varchar(255), c char(10)")
    withTable("t") {
      sql("CREATE TABLE t(c char(10), v varchar(255)) USING parquet")
      sql("INSERT INTO t VALUES('spark', 'awesome')")
      val df = sql("SELECT * FROM t")
      checkError(exception = intercept[AnalysisException] {
        df.to(newSchema)
      }, condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING", parameters = Map.empty)
      withSQLConf((SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "true")) {
        val df1 = df.to(newSchema)
        checkAnswer(df1, df.select("v", "c"))
        assert(df1.schema.last.dataType === StringType)
      }
    }
  }

  test("SPARK-59001: empty CHAR/VARCHAR partition values become null like STRING") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // CHAR(n>0) pads '' to spaces; CHAR(0) is the empty CHAR that empty2null should treat
      // the same as VARCHAR/STRING.
      Seq("CHAR(0)", "VARCHAR(5)").foreach { typ =>
        withTempPath { path =>
          sql(s"SELECT 0 AS id, CAST('' AS $typ) AS p UNION ALL SELECT 1, CAST(NULL AS $typ)")
            .write.mode("overwrite").partitionBy("p").parquet(path.getCanonicalPath)
          val df = spark.read.parquet(path.getCanonicalPath)
          checkAnswer(df.where("p IS NULL").select("id"), Seq(Row(0), Row(1)))
          val dirs = path.listFiles().filterNot(
            f => f.getName.startsWith(".") || f.getName.startsWith("_"))
          assert(dirs.length === 1, dirs.map(_.getName).mkString(","))
        }
      }
    }
  }

  test("SPARK-59001: text datasource accepts CHAR/VARCHAR as a string family type") {
    Seq("text", "").foreach { useV1SourceList =>
      withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> useV1SourceList) {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          sql("SELECT CAST('ab' AS CHAR(4)) AS value").write.mode("overwrite").text(path)
          val df = spark.read.schema("value CHAR(4)").text(path)
          assert(df.schema.head.dataType === CharType(4))
          checkAnswer(df.selectExpr("concat('<', value, '>')"), Row("<ab  >"))
        }
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          sql("SELECT CAST('cd' AS VARCHAR(5)) AS value").write.mode("overwrite").text(path)
          val df = spark.read.schema("value VARCHAR(5)").text(path)
          assert(df.schema.head.dataType === VarcharType(5))
          checkAnswer(df, Row("cd"))
        }
        // Oversize non-blank text values fail on scan, matching parquet/orc/avro.
        Seq("CHAR", "VARCHAR").foreach { typ =>
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            sql("SELECT 'abcdef' AS value").write.mode("overwrite").text(path)
            checkError(
              exception = intercept[SparkRuntimeException] {
                spark.read.schema(s"value $typ(2)").text(path).collect()
              },
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "2"))
          }
        }
      }
    }
  }

  test("SPARK-59274: from_json/csv/xml honor CHAR/VARCHAR under standardSemantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // CHAR padding is part of the STRING value after CAST. Parsers do not rtrim it.
      // from_json on padded CHAR must match the same document as STRING with trailing spaces.
      checkAnswer(
        sql("""SELECT from_json(CAST('{"a":1}' AS CHAR(12)), 'a INT')"""),
        sql("""SELECT from_json('{"a":1}     ', 'a INT')"""))
      // XML ignores trailing whitespace, so a padded CHAR document still parses.
      checkAnswer(
        sql(
          """SELECT from_xml(
            |  CAST('<ROW><a>1</a></ROW>' AS CHAR(30)),
            |  'a INT')""".stripMargin),
        Row(Row(1)))
      // Malformed padded CHAR documents keep the full pad in the corrupt record.
      // Reinstating rtrim would drop those trailing spaces from _unparsed.
      checkAnswer(
        sql(
          """SELECT from_json(
            |  CAST('{"a":' AS CHAR(12)),
            |  'a INT, _unparsed STRING',
            |  map('columnNameOfCorruptRecord', '_unparsed'))""".stripMargin),
        Row(Row(null, "{\"a\":       ")))
      checkAnswer(
        sql(
          """SELECT from_xml(
            |  CAST('<ROW>' AS CHAR(10)),
            |  'a INT, _unparsed STRING',
            |  map('columnNameOfCorruptRecord', '_unparsed'))""".stripMargin),
        Row(Row(null, "<ROW>     ")))
      // With a space delimiter, CHAR padding tokenizes into extra empty fields.
      checkAnswer(
        sql(
          """SELECT schema_of_csv(
            |  CAST('1' AS CHAR(3)),
            |  map('delimiter', ' '))""".stripMargin),
        Row("STRUCT<_c0: INT, _c1: STRING, _c2: STRING>"))
      checkAnswer(
        sql(
          """SELECT from_csv(
            |  CAST('1' AS CHAR(3)),
            |  '_c0 INT',
            |  map('delimiter', ' '))""".stripMargin),
        Row(Row(1)))
      checkError(
        exception = intercept[SparkException] {
          sql(
            """SELECT from_csv(
              |  CAST('1' AS CHAR(3)),
              |  '_c0 INT',
              |  map('delimiter', ' ', 'mode', 'FAILFAST'))""".stripMargin).collect()
        },
        condition = "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION",
        parameters = Map("badRecord" -> "[1]", "failFastMode" -> "FAILFAST"))
      Seq(
        "CAST('1 ' AS VARCHAR(2))",
        "CAST('1 ' AS STRING)").foreach { input =>
        checkAnswer(
          sql(s"SELECT schema_of_csv($input, map('delimiter', ' '))"),
          Row("STRUCT<_c0: INT, _c1: STRING>"))
      }
      // Default comma delimiter: padding lands on the unquoted last field.
      checkAnswer(
        sql("SELECT schema_of_csv(CAST('1' AS CHAR(3)))"),
        Row("STRUCT<_c0: DOUBLE>"))
      checkAnswer(
        sql("SELECT from_csv(CAST('1,2' AS CHAR(5)), 'a INT, b INT')"),
        Row(Row(1, null)))
      checkAnswer(
        sql("SELECT from_csv(CAST('1,ab' AS CHAR(6)), 'a INT, b STRING')"),
        Row(Row(1, "ab  ")))
      checkAnswer(
        sql(
          """SELECT from_csv(
            |  CAST('1,2' AS CHAR(5)),
            |  'a INT, b INT',
            |  map('ignoreTrailingWhiteSpace', 'true'))""".stripMargin),
        Row(Row(1, 2)))
      withTable("csv_char_doc") {
        sql("CREATE TABLE csv_char_doc(c CHAR(5)) USING parquet")
        sql("INSERT INTO csv_char_doc VALUES ('1,2')")
        checkAnswer(
          sql("SELECT from_csv(c, 'a INT, b INT') FROM csv_char_doc"),
          Row(Row(1, null)))
      }

      val jsonChar = sql("""SELECT from_json('{"a": "str"}', 'a CHAR(5)')""")
      val jsonCharType = jsonChar.schema.head.dataType.asInstanceOf[StructType]
      assert(jsonCharType.head.dataType === CharType(5))
      checkAnswer(jsonChar, Row(Row("str  ")))

      val jsonVarchar = sql("""SELECT from_json('{"a": "ab"}', 'a VARCHAR(5)')""")
      val jsonVarcharType = jsonVarchar.schema.head.dataType.asInstanceOf[StructType]
      assert(jsonVarcharType.head.dataType === VarcharType(5))
      checkAnswer(jsonVarchar, Row(Row("ab")))

      // Default PERMISSIVE mode returns a parsed struct whose failed field is null.
      Seq("CHAR(5)", "VARCHAR(5)").foreach { dataType =>
        checkAnswer(
          sql(s"""SELECT from_json('{"a": "abcdef"}', 'a $dataType')"""),
          Row(Row(null)))
        assertParseExceedLimit(
          s"""SELECT from_json(
             |  '{"a": "abcdef"}',
             |  'a $dataType',
             |  map('mode', 'FAILFAST'))""".stripMargin)
      }

      checkAnswer(sql("SELECT from_csv('str', 'a CHAR(5)')"), Row(Row("str  ")))
      Seq("CHAR(5)", "VARCHAR(5)").foreach { dataType =>
        checkAnswer(sql(s"SELECT from_csv('abcdef', 'a $dataType')"), Row(Row(null)))
        assertParseExceedLimit(
          s"SELECT from_csv('abcdef', 'a $dataType', map('mode', 'FAILFAST'))")
      }

      checkAnswer(
        sql("SELECT from_xml('<ROW><a>str</a></ROW>', 'a CHAR(5)')"),
        Row(Row("str  ")))
      checkAnswer(
        sql(
          """SELECT from_xml(
            |  '<ROW><a></a></ROW>',
            |  'a CHAR(5)',
            |  map('nullValue', 'NULL'))""".stripMargin),
        Row(Row("     ")))
      Seq("CHAR(5)", "VARCHAR(5)").foreach { dataType =>
        checkAnswer(
          sql(s"SELECT from_xml('<ROW><a>abcdef</a></ROW>', 'a $dataType')"),
          Row(Row(null)))
        assertParseExceedLimit(
          s"SELECT from_xml('<ROW><a>abcdef</a></ROW>', 'a $dataType', " +
            "map('mode', 'FAILFAST'))")
      }
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><ab>1</ab></m></ROW>', 'm MAP<CHAR(2), INT>')"),
        Row(Row(Map("ab" -> 1))))
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><ab>1</ab></m></ROW>', 'm MAP<CHAR(4), INT>')"),
        Row(Row(null)))
      checkAnswer(
        sql(
          """SELECT from_xml(
            |  '<ROW><other>str</other></ROW>',
            |  'xs_any CHAR(5)',
            |  map('wildcardColName', 'xs_any'))""".stripMargin),
        Row(Row("str  ")))
      checkAnswer(
        sql(
          """SELECT from_xml(
            |  '<ROW><first>a</first><second>bc</second></ROW>',
            |  'xs_any ARRAY<CHAR(5)>',
            |  map('wildcardColName', 'xs_any'))""".stripMargin),
        Row(Row(Seq("a    ", "bc   "))))
      checkAnswer(
        sql(
          """SELECT from_xml(
            |  '<ROW><other>abcdef</other></ROW>',
            |  'xs_any CHAR(5)',
            |  map('wildcardColName', 'xs_any'))""".stripMargin),
        Row(Row(null)))
      checkAnswer(
        sql(
          """SELECT from_xml(
            |  '<ROW><other>abcdef</other></ROW>',
            |  'xs_any ARRAY<CHAR(5)>',
            |  map('wildcardColName', 'xs_any'))""".stripMargin),
        Row(Row(null)))
      assertParseExceedLimit(
        """SELECT from_xml(
          |  '<ROW><other>abcdef</other></ROW>',
          |  'xs_any CHAR(5)',
          |  map('wildcardColName', 'xs_any', 'mode', 'FAILFAST'))""".stripMargin)
      assertParseExceedLimit(
        """SELECT from_xml(
          |  '<ROW><other>abcdef</other></ROW>',
          |  'xs_any ARRAY<CHAR(5)>',
          |  map('wildcardColName', 'xs_any', 'mode', 'FAILFAST'))""".stripMargin)
      withTempPath { path =>
        Seq("<ROW><m><ab>1</ab></m></ROW>").toDS().write.text(path.getCanonicalPath)
        val xmlDataFrame = spark.read
          .option("rowTag", "ROW")
          .schema("m MAP<CHAR(2), INT>")
          .xml(path.getCanonicalPath)
        assert(
          xmlDataFrame.schema("m").dataType ===
            MapType(CharType(2), IntegerType, valueContainsNull = true))
        checkAnswer(xmlDataFrame, Row(Map("ab" -> 1)))
      }
      withTempPath { path =>
        Seq("""{"c":"ab"}""").toDS().write.text(path.getCanonicalPath)
        val jsonDataFrame = spark.read.schema("c CHAR(4)").json(path.getCanonicalPath)
        assert(jsonDataFrame.schema("c").dataType === CharType(4))
        checkAnswer(jsonDataFrame, Row("ab  "))
      }
      withTempPath { path =>
        Seq("abcdef").toDS().write.text(path.getCanonicalPath)
        val csvOverflow = spark.read.schema("c VARCHAR(4)").csv(path.getCanonicalPath)
        assert(csvOverflow.schema("c").dataType === VarcharType(4))
        checkAnswer(csvOverflow, Row(null))
      }

      checkAnswer(
        sql("""SELECT schema_of_json(CAST('{"a":1}' AS VARCHAR(20)))"""),
        Row("STRUCT<a: BIGINT>"))
      checkAnswer(
        sql("SELECT schema_of_csv(CAST('1,abc' AS VARCHAR(20)))"),
        Row("STRUCT<_c0: INT, _c1: STRING>"))
      checkAnswer(
        sql("SELECT schema_of_xml(CAST('<ROW><a>1</a></ROW>' AS VARCHAR(40)))"),
        Row("STRUCT<a: BIGINT>"))
      checkAnswer(
        sql("""SELECT length(CAST('{"a":1}' AS CHAR(20)))"""),
        Row(20))
      checkAnswer(
        sql("""SELECT schema_of_json(CAST('{"a":1}' AS CHAR(20)))"""),
        Row("STRUCT<a: BIGINT>"))
      checkAnswer(
        sql("SELECT length(CAST('1' AS CHAR(3)))"),
        Row(3))
      checkAnswer(
        sql("SELECT length(CAST('<ROW><a>1</a></ROW>' AS CHAR(30)))"),
        Row(30))
      checkAnswer(
        sql("SELECT schema_of_xml(CAST('<ROW><a>1</a></ROW>' AS CHAR(30)))"),
        Row("STRUCT<a: BIGINT>"))
      Seq(
        "schema_of_json(CAST('{\"a\":1}' AS CHAR(20) COLLATE SR_AI))" ->
          "STRUCT<a: BIGINT>",
        "schema_of_csv(CAST('1' AS CHAR(3) COLLATE SR_AI), map('delimiter', ' '))" ->
          "STRUCT<_c0: INT, _c1: STRING, _c2: STRING>",
        "schema_of_xml(CAST('<ROW><a>1</a></ROW>' AS CHAR(30) COLLATE SR_AI))" ->
          "STRUCT<a: BIGINT>").foreach { case (expression, expected) =>
        checkAnswer(sql(s"SELECT $expression"), Row(expected))
      }
    }
  }

  test("SPARK-60103: XML CHAR/VARCHAR map keys are not padded or trimmed") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><ab>1</ab></m></ROW>', 'm MAP<CHAR(2), INT>').m"),
        Row(Map("ab" -> 1)))
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><ab>1</ab></m></ROW>', 'm MAP<VARCHAR(3), INT>').m"),
        Row(Map("ab" -> 1)))
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m><ab>1</ab><AB>2</AB></m></ROW>',
          |  'm MAP<VARCHAR(2), INT>').m""".stripMargin),
        Row(Map("ab" -> 1, "AB" -> 2)))
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m><ab>1</ab><ab>2</ab></m></ROW>',
          |  'm MAP<CHAR(2), INT>').m""".stripMargin),
        Row(Map("ab" -> 2)))
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m><outer><xy>1</xy></outer></m></ROW>',
          |  'm MAP<STRING, MAP<CHAR(2), INT>>').m""".stripMargin),
        Row(Map("outer" -> Map("xy" -> 1))))

      // A key that fails length-check still lets later struct fields parse.
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m><a>1</a></m><tail>2</tail></ROW>',
          |  'm MAP<CHAR(2), INT>, tail INT')""".stripMargin),
        Row(Row(null, 2)))
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m><outer><z>1</z></outer></m><tail>2</tail></ROW>',
          |  'm MAP<STRING, MAP<CHAR(2), INT>>, tail INT')""".stripMargin),
        Row(Row(null, 2)))
      assertUnsupportedXmlMapKey(
        """SELECT from_xml(
          |  '<ROW><m><outer><z>1</z></outer></m></ROW>',
          |  'm MAP<STRING, MAP<CHAR(2), INT>>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        key = "z",
        dataTypeSql = "CHAR(2)")

      // ARRAY<MAP<...>> uses convertField's MapType arm; a short key must still keep tail.
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m><a>1</a></m><m><ab>2</ab></m><tail>9</tail></ROW>',
          |  'm ARRAY<MAP<CHAR(2), INT>>, tail INT')""".stripMargin),
        Row(Row(Seq(Map("ab" -> 2)), 9)))
      assertUnsupportedXmlMapKey(
        """SELECT from_xml(
          |  '<ROW><m><a>1</a></m><m><ab>2</ab></m></ROW>',
          |  'm ARRAY<MAP<CHAR(2), INT>>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        key = "a",
        dataTypeSql = "CHAR(2)")

      // Default valueTag is "_VALUE" (6 characters). Text-only elements are malformed
      // records (convertField), so use mixed content to reach convertMap.
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><ab>1</ab>xy</m></ROW>', 'm MAP<CHAR(2), STRING>')"),
        Row(Row(null)))
      assertUnsupportedXmlMapKey(
        """SELECT from_xml(
          |  '<ROW><m><ab>1</ab>xy</m></ROW>',
          |  'm MAP<CHAR(2), STRING>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        key = "_VALUE",
        dataTypeSql = "CHAR(2)")

      // Too-short CHAR, CHAR overflow, and VARCHAR overflow are not EXCEED_LIMIT_LENGTH.
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><a>1</a></m></ROW>', 'm MAP<CHAR(2), INT>')"),
        Row(Row(null)))
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><abc>1</abc></m></ROW>', 'm MAP<CHAR(2), INT>')"),
        Row(Row(null)))
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><abcd>1</abcd></m></ROW>', 'm MAP<VARCHAR(3), INT>')"),
        Row(Row(null)))
      assertUnsupportedXmlMapKey(
        """SELECT from_xml(
          |  '<ROW><m><a>1</a></m></ROW>',
          |  'm MAP<CHAR(2), INT>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        key = "a",
        dataTypeSql = "CHAR(2)")
      assertUnsupportedXmlMapKey(
        """SELECT from_xml(
          |  '<ROW><m><abc>1</abc></m></ROW>',
          |  'm MAP<CHAR(2), INT>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        key = "abc",
        dataTypeSql = "CHAR(2)")
      assertUnsupportedXmlMapKey(
        """SELECT from_xml(
          |  '<ROW><m><abcd>1</abcd></m></ROW>',
          |  'm MAP<VARCHAR(3), INT>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        key = "abcd",
        dataTypeSql = "VARCHAR(3)")

      // A name longer than the 128-character echo cap is truncated with a trailing "..." in the
      // error, as for JSON object names.
      val longName = "a" * 200
      assertUnsupportedXmlMapKey(
        s"""SELECT from_xml(
          |  '<ROW><m><$longName>1</$longName></m></ROW>',
          |  'm MAP<CHAR(2), INT>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        key = "a" * 128 + "...",
        dataTypeSql = "CHAR(2)")

      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m a="1"><bc>2</bc></m></ROW>',
          |  'm MAP<CHAR(2), INT>',
          |  map('attributePrefix', ''))""".stripMargin),
        Row(Row(null)))
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m ab="1"><cd>2</cd></m></ROW>',
          |  'm MAP<CHAR(2), INT>',
          |  map('attributePrefix', ''))""".stripMargin),
        Row(Row(Map("ab" -> 1, "cd" -> 2))))
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m abc="1"><cd>2</cd></m></ROW>',
          |  'm MAP<VARCHAR(2), INT>',
          |  map('attributePrefix', ''))""".stripMargin),
        Row(Row(null)))
      assertUnsupportedXmlMapKey(
        """SELECT from_xml(
          |  '<ROW><m abc="1"><cd>2</cd></m></ROW>',
          |  'm MAP<VARCHAR(2), INT>',
          |  map('attributePrefix', '', 'mode', 'FAILFAST'))""".stripMargin,
        key = "abc",
        dataTypeSql = "VARCHAR(2)")

      // Default attributePrefix "_" is part of the key: local name ab is key _ab.
      // Attribute-only elements are SQL NULL (convertField EndElement), so include a child.
      checkAnswer(
        sql("SELECT from_xml('<ROW><m ab=\"1\"><xy>2</xy></m></ROW>', 'm MAP<CHAR(2), INT>')"),
        Row(Row(null)))
      checkAnswer(
        sql("SELECT from_xml('<ROW><m ab=\"1\"><xyz>2</xyz></m></ROW>', 'm MAP<CHAR(3), INT>')"),
        Row(Row(Map("_ab" -> 1, "xyz" -> 2))))
      assertUnsupportedXmlMapKey(
        """SELECT from_xml(
          |  '<ROW><m ab="1"><xy>2</xy></m></ROW>',
          |  'm MAP<CHAR(2), INT>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        key = "_ab",
        dataTypeSql = "CHAR(2)")

      // MAP<STRING> empty, attribute-only, and text-only elements stay SQL NULL, matching
      // convertField on master. ARRAY<MAP> empty elements are null entries, not {}.
      checkAnswer(
        sql("SELECT from_xml('<ROW><m></m></ROW>', 'm MAP<STRING, INT>')"),
        Row(Row(null)))
      checkAnswer(
        sql("SELECT from_xml('<ROW><m a=\"1\"></m></ROW>', 'm MAP<STRING, INT>')"),
        Row(Row(null)))
      checkAnswer(
        sql("SELECT from_xml('<ROW><m>xy</m></ROW>', 'm MAP<STRING, STRING>')"),
        Row(Row(null)))
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m></m><tail>9</tail></ROW>',
          |  'm ARRAY<MAP<STRING, INT>>, tail INT')""".stripMargin),
        Row(Row(Seq(null), 9)))

      withTempPath { path =>
        Seq(
          """<ROWS><ROW><m><ab>1</ab></m></ROW><ROW><m><a>1</a></m></ROW></ROWS>"""
        ).toDS().write.text(path.getCanonicalPath)
        val schema = "m MAP<CHAR(2), INT>"
        val permissive = spark.read
          .option("rowTag", "ROW")
          .schema(schema)
          .xml(path.getCanonicalPath)
        checkAnswer(permissive, Seq(Row(Map("ab" -> 1)), Row(null)))
        val failFast = spark.read
          .option("rowTag", "ROW")
          .option("mode", "FAILFAST")
          .schema(schema)
          .xml(path.getCanonicalPath)
        assertUnsupportedXmlMapKeyError(failFast.collect(), key = "a", dataTypeSql = "CHAR(2)")
        val ignoreCorrupt = spark.read
          .option("rowTag", "ROW")
          .option("ignoreCorruptFiles", "true")
          .schema(schema)
          .xml(path.getCanonicalPath)
        checkAnswer(ignoreCorrupt, Seq(Row(Map("ab" -> 1)), Row(null)))
      }

      withTempPath { path =>
        Seq(
          """<ROWS><ROW><m><a>1</a></m></ROW><ROW><m><ab>2</ab></m></ROW></ROWS>"""
        ).toDS().write.text(path.getCanonicalPath)
        val arraySchema = "m ARRAY<MAP<CHAR(2), INT>>"
        val arrayPermissive = spark.read
          .option("rowTag", "ROW")
          .schema(arraySchema)
          .xml(path.getCanonicalPath)
        checkAnswer(arrayPermissive, Seq(Row(null), Row(Seq(Map("ab" -> 2)))))
      }

      // format("xml").load() skips INVALID_XML_MAP_KEY_TYPE. Non-string keys must stay a
      // malformed record (MatchError), not a mistyped map that fails with ClassCastException.
      withTempPath { path =>
        Seq("""<ROWS><ROW><m><a>x</a></m></ROW></ROWS>""")
          .toDS().write.text(path.getCanonicalPath)
        val intKeySchema = "m MAP<INT, STRING>"
        val permissiveInt = spark.read
          .format("xml")
          .option("rowTag", "ROW")
          .schema(intKeySchema)
          .load(path.getCanonicalPath)
        checkAnswer(permissiveInt, Seq(Row(null)))
        val failFastInt = spark.read
          .format("xml")
          .option("rowTag", "ROW")
          .option("mode", "FAILFAST")
          .schema(intKeySchema)
          .load(path.getCanonicalPath)
        val error = intercept[Exception] { failFastInt.collect() }
        val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null)
        assert(
          !causes.exists(_.isInstanceOf[ClassCastException]),
          s"MAP<INT, STRING> XML read must not ClassCastException: $error")
      }

      withSQLConf(
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
        checkAnswer(
          sql("""SELECT from_xml(
            |  '<ROW><m><ab>1</ab><ab>2</ab></m></ROW>',
            |  'm MAP<VARCHAR(2), INT>').m""".stripMargin),
          Row(Map("ab" -> 2)))
      }

      // Value overflow still uses EXCEED_LIMIT_LENGTH. A last-win duplicate whose winning
      // value overflows nulls the map, matching the non-duplicate case.
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m><ab>x</ab><ab>abcdef</ab></m></ROW>',
          |  'm MAP<CHAR(2), CHAR(2)>')""".stripMargin),
        Row(Row(null)))
      assertParseExceedLimit(
        """SELECT from_xml(
          |  '<ROW><m><ab>x</ab><ab>abcdef</ab></m></ROW>',
          |  'm MAP<CHAR(2), CHAR(2)>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        expectedLimit = "2")

      withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        checkAnswer(
          sql("""SELECT from_xml(
            |  '<ROW><m><ab>1</ab><AB>2</AB></m></ROW>',
            |  'm MAP<VARCHAR(2) COLLATE UTF8_LCASE, INT>').m""".stripMargin),
          Row(Map("ab" -> 1, "AB" -> 2)))
      }
    }

    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      checkAnswer(
        sql("SELECT from_xml('<ROW><m><a>1</a></m></ROW>', 'm MAP<CHAR(3), INT>')"),
        Row(Row(Map("a  " -> 1))))
      assertParseExceedLimit(
        """SELECT from_xml(
          |  '<ROW><m><abcd>1</abcd></m></ROW>',
          |  'm MAP<CHAR(3), INT>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        expectedLimit = "3")
      assertParseExceedLimit(
        """SELECT from_xml(
          |  '<ROW><m><abcd>1</abcd></m></ROW>',
          |  'm MAP<VARCHAR(3), INT>',
          |  map('mode', 'FAILFAST'))""".stripMargin,
        expectedLimit = "3")
    }
  }

  test("SPARK-60103: XML map value overflow keeps siblings") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      Seq("CHAR(5)", "VARCHAR(5)").foreach { valueType =>
        val xml = "<ROW><m><xy>abcdef</xy></m><tail>9</tail></ROW>"
        val schema = s"m MAP<CHAR(2), $valueType>, tail INT"
        withClue(valueType) {
          checkAnswer(sql(s"SELECT from_xml('$xml', '$schema')"), Row(Row(null, 9)))
          assertParseExceedLimit(
            s"SELECT from_xml('$xml', '$schema', map('mode', 'FAILFAST'))",
            expectedLimit = "5")
        }
      }
    }
  }

  test("SPARK-59274: nested XML attribute failures preserve parser position") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      Seq("STRUCT<c CHAR(2), v INT>", "ARRAY<STRUCT<c VARCHAR(2), v INT>>")
        .foreach { nestedType =>
          val xml = "<ROW><nested c=\"abc\"><v>1</v></nested><tail>9</tail></ROW>"
          val schema = s"nested $nestedType, tail INT"
          val permissiveQuery =
            s"""SELECT from_xml(
               |  '$xml',
               |  '$schema',
               |  map('attributePrefix', ''))""".stripMargin
          checkAnswer(sql(permissiveQuery), Row(Row(null, 9)))
          assertParseExceedLimit(
            s"""SELECT from_xml(
               |  '$xml',
               |  '$schema',
               |  map('attributePrefix', '', 'mode', 'FAILFAST'))""".stripMargin,
            expectedLimit = "2")
        }
    }
  }

  test("SPARK-60108: JSON CHAR/VARCHAR map keys are not padded or trimmed") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      // Exact CHAR and within-limit VARCHAR names are accepted as-is: the trailing space in
      // "ab " is preserved for CHAR(3) and not trimmed for VARCHAR(3).
      checkAnswer(
        sql("""SELECT from_json('{"ab ": 1}', 'MAP<CHAR(3), INT>')"""),
        Row(Map("ab " -> 1)))
      checkAnswer(
        sql("""SELECT from_json('{"ab": 1}', 'MAP<VARCHAR(3), INT>')"""),
        Row(Map("ab" -> 1)))
      // Binary-distinct names ("ab" vs "ab ") are both kept.
      checkAnswer(
        sql("""SELECT map_entries(from_json('{"ab": 1, "ab ": 2}', 'MAP<VARCHAR(3), INT>'))"""),
        Row(Seq(Row("ab", 1), Row("ab ", 2))))
      // Duplicate names are kept, exactly as for STRING keys; mapKeyDedupPolicy is not applied.
      // checkAnswer alone would collapse the duplicates when it builds a Scala Map, so pin the
      // behavior with size and map_entries.
      checkAnswer(
        sql("""SELECT size(from_json('{"abc": 1, "abc": 2}', 'MAP<CHAR(3), INT>'))"""),
        Row(2))
      checkAnswer(
        sql("""SELECT map_entries(from_json('{"abc": 1, "abc": 2}', 'MAP<CHAR(3), INT>'))"""),
        Row(Seq(Row("abc", 1), Row("abc", 2))))
      // Length counts characters (code points), not UTF-16 units or bytes: one non-BMP code
      // point is exactly CHAR(1) and is kept verbatim, and the same name is rejected by CHAR(2).
      // scalastyle:off nonascii (the \u escape is decoded before the nonascii check runs)
      val nonBmp = "\uD83D\uDE00" // U+1F600, one code point stored as a UTF-16 surrogate pair
      // scalastyle:on nonascii
      checkAnswer(
        sql(s"""SELECT map_keys(from_json('{"$nonBmp": 1}', 'MAP<CHAR(1), INT>'))[0]"""),
        Row(nonBmp))
      checkAnswer(sql(s"""SELECT from_json('{"$nonBmp": 1}', 'MAP<CHAR(2), INT>')"""), Row(null))

      // Length-0 boundary: CHAR(0)/VARCHAR(0) accept only the empty-string name, and any
      // non-empty name is rejected (the empty key is still kept as a real map entry).
      checkAnswer(
        sql("""SELECT from_json('{"": 1}', 'MAP<CHAR(0), INT>')"""),
        Row(Map("" -> 1)))
      checkAnswer(
        sql("""SELECT from_json('{"": 1}', 'MAP<VARCHAR(0), INT>')"""),
        Row(Map("" -> 1)))
      checkAnswer(sql("""SELECT from_json('{"a": 1}', 'MAP<CHAR(0), INT>')"""), Row(null))
      checkAnswer(sql("""SELECT from_json('{"a": 1}', 'MAP<VARCHAR(0), INT>')"""), Row(null))
      assertUnsupportedJsonMapKey(
        """SELECT from_json('{"a": 1}', 'MAP<CHAR(0), INT>', map('mode', 'FAILFAST'))""",
        key = "a",
        dataTypeSql = "CHAR(0)")
      assertUnsupportedJsonMapKey(
        """SELECT from_json('{"a": 1}', 'MAP<VARCHAR(0), INT>', map('mode', 'FAILFAST'))""",
        key = "a",
        dataTypeSql = "VARCHAR(0)")

      // A key longer than the 128-character echo cap is truncated with a trailing "..." in the
      // error so a huge JSON object name does not bloat the message.
      val longKey = "a" * 200
      assertUnsupportedJsonMapKey(
        s"""SELECT from_json('{"$longKey": 1}', 'MAP<CHAR(3), INT>', map('mode', 'FAILFAST'))""",
        key = "a" * 128 + "...",
        dataTypeSql = "CHAR(3)")

      // Valid keys inside nested containers.
      checkAnswer(
        sql("""SELECT from_json('{"outer": {"xy ": 1}}',
          |  'MAP<STRING, MAP<CHAR(3), INT>>')""".stripMargin),
        Row(Map("outer" -> Map("xy " -> 1))))
      checkAnswer(
        sql("""SELECT from_json('[{"ab ": 1}]', 'ARRAY<MAP<CHAR(3), INT>>')"""),
        Row(Seq(Map("ab " -> 1))))

      // A rejected key makes the row a bad record: null in PERMISSIVE (not EXCEED_LIMIT_LENGTH),
      // and in FAILFAST the UNSUPPORTED_JSON_CHAR_VARCHAR_MAP_KEY cause is surfaced.
      checkAnswer(sql("""SELECT from_json('{"a": 1}', 'MAP<CHAR(3), INT>')"""), Row(null))
      checkAnswer(sql("""SELECT from_json('{"abcd": 1}', 'MAP<CHAR(3), INT>')"""), Row(null))
      checkAnswer(sql("""SELECT from_json('{"abcd": 1}', 'MAP<VARCHAR(3), INT>')"""), Row(null))
      checkAnswer(sql("""SELECT from_json('{"ab ": 1}', 'MAP<VARCHAR(2), INT>')"""), Row(null))
      assertUnsupportedJsonMapKey(
        """SELECT from_json('{"a": 1}', 'MAP<CHAR(3), INT>', map('mode', 'FAILFAST'))""",
        key = "a",
        dataTypeSql = "CHAR(3)")
      assertUnsupportedJsonMapKey(
        """SELECT from_json('{"abcd": 1}', 'MAP<CHAR(3), INT>', map('mode', 'FAILFAST'))""",
        key = "abcd",
        dataTypeSql = "CHAR(3)")
      assertUnsupportedJsonMapKey(
        """SELECT from_json('{"abcd": 1}', 'MAP<VARCHAR(3), INT>', map('mode', 'FAILFAST'))""",
        key = "abcd",
        dataTypeSql = "VARCHAR(3)")
      // A rejected key inside a nested container is surfaced too (not swallowed).
      assertUnsupportedJsonMapKey(
        """SELECT from_json('{"outer": {"a": 1}}',
          |  'MAP<STRING, MAP<CHAR(3), INT>>', map('mode', 'FAILFAST'))""".stripMargin,
        key = "a",
        dataTypeSql = "CHAR(3)")
      assertUnsupportedJsonMapKey(
        """SELECT from_json('[{"a": 1}]',
          |  'ARRAY<MAP<CHAR(3), INT>>', map('mode', 'FAILFAST'))""".stripMargin,
        key = "a",
        dataTypeSql = "CHAR(3)")

      // The DataFrame functions.from_json path constructs JsonToStructs the same way and must
      // behave identically: accepted key kept, rejected key null in PERMISSIVE and surfaced in
      // FAILFAST.
      checkAnswer(
        spark.range(1).select(
          functions.from_json(
            functions.lit("""{"ab ": 1}"""), "MAP<CHAR(3), INT>", Map.empty[String, String])),
        Row(Map("ab " -> 1)))
      checkAnswer(
        spark.range(1).select(
          functions.from_json(
            functions.lit("""{"a": 1}"""), "MAP<CHAR(3), INT>", Map.empty[String, String])),
        Row(null))
      assertUnsupportedJsonMapKeyError(
        spark.range(1).select(
          functions.from_json(
            functions.lit("""{"a": 1}"""),
            "MAP<CHAR(3), INT>",
            Map("mode" -> "FAILFAST"))).collect(),
        key = "a",
        dataTypeSql = "CHAR(3)")

      // SPARK-60108: a rejected key must not corrupt a sibling field of an enclosing struct.
      // The map becomes null but the following `tail` field is still parsed, and an inner name
      // ("tail") is not mistaken for the outer field. This holds in both partial-results modes.
      Seq(true, false).foreach { partial =>
        withSQLConf(SQLConf.JSON_ENABLE_PARTIAL_RESULTS.key -> partial.toString) {
          val schema = "m MAP<CHAR(3), INT>, tail INT"
          checkAnswer(
            sql(s"""SELECT from_json('{"m":{"a":1},"tail":1}', '$schema')"""),
            Row(Row(null, 1)))
          checkAnswer(
            sql(s"""SELECT from_json('{"m":{"a":1,"tail":5},"tail":1}', '$schema')"""),
            Row(Row(null, 1)))
          assertUnsupportedJsonMapKey(
            s"""SELECT from_json('{"m":{"a":1},"tail":1}', '$schema',
               |  map('mode', 'FAILFAST'))""".stripMargin,
            key = "a",
            dataTypeSql = "CHAR(3)")
        }
      }

      // A rejected key whose value is an object or array exercises skipChildren(): the entire
      // nested value is consumed so the map is nulled and the sibling `tail` field survives, and
      // in FAILFAST the key is still surfaced. This holds in both partial-results modes.
      Seq(true, false).foreach { partial =>
        withSQLConf(SQLConf.JSON_ENABLE_PARTIAL_RESULTS.key -> partial.toString) {
          checkAnswer(
            sql("""SELECT from_json('{"m":{"a":{"x":1}},"tail":2}',
              |  'm MAP<CHAR(3), STRUCT<x: INT>>, tail INT')""".stripMargin),
            Row(Row(null, 2)))
          checkAnswer(
            sql("""SELECT from_json('{"m":{"a":[1,2,3]},"tail":2}',
              |  'm MAP<CHAR(3), ARRAY<INT>>, tail INT')""".stripMargin),
            Row(Row(null, 2)))
          assertUnsupportedJsonMapKey(
            """SELECT from_json('{"a":{"x":1}}',
              |  'MAP<CHAR(3), STRUCT<x: INT>>', map('mode', 'FAILFAST'))""".stripMargin,
            key = "a",
            dataTypeSql = "CHAR(3)")
          assertUnsupportedJsonMapKey(
            """SELECT from_json('{"a":[1,2,3]}',
              |  'MAP<CHAR(3), ARRAY<INT>>', map('mode', 'FAILFAST'))""".stripMargin,
            key = "a",
            dataTypeSql = "CHAR(3)")
        }
      }

      // SPARK-60108: a value that fails non-partially inside a CHAR/VARCHAR-keyed map (here an
      // array element that is not an INT) must not let the map loop resume on a non-field token
      // and NPE in the key check. The key "k" is a valid CHAR(1), so the key check is a no-op and
      // the result must match the STRING-keyed baseline, in both partial-results modes.
      Seq(true, false).foreach { partial =>
        withSQLConf(SQLConf.JSON_ENABLE_PARTIAL_RESULTS.key -> partial.toString) {
          val json = """{"m":{"k":["x",2]},"tail":1}"""
          val stringBaseline =
            sql(s"SELECT from_json('$json', 'm MAP<STRING, ARRAY<INT>>, tail INT')")
              .collect().toSeq
          checkAnswer(
            sql(s"SELECT from_json('$json', 'm MAP<CHAR(1), ARRAY<INT>>, tail INT')"),
            stringBaseline)
        }
      }

      // SPARK-60108: in PERMISSIVE mode a rejected key inside an array of maps nulls the whole
      // array (array containment), dropping the otherwise-valid first element.
      checkAnswer(
        sql("""SELECT from_json('[{"abc":1},{"a":2}]', 'ARRAY<MAP<CHAR(3), INT>>')"""),
        Row(null))

      // multiLine + streaming top-level array: a bad key in one element must not add spurious
      // rows. Two elements in, two rows out, with the bad element reported in _corrupt_record.
      withTempPath { file =>
        val document = """[{"m":{"a":1}},{"m":{"abc":2}}]"""
        java.nio.file.Files.write(file.toPath,
          document.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        val df = spark.read
          .schema("m MAP<CHAR(3), INT>, _corrupt_record STRING")
          .option("multiLine", true)
          .option("enableStreamingTopLevelArray", true)
          .json(file.getCanonicalPath)
        checkAnswer(df, Seq(Row(null, document), Row(Map("abc" -> 2), null)))
      }

      withTempPath { path =>
        Seq("""{"m":{"ab ":1}}""", """{"m":{"a":1}}""").toDS()
          .repartition(1)
          .write.text(path.getCanonicalPath)
        val schema = "m MAP<CHAR(3), INT>"
        val permissive = spark.read.schema(schema).json(path.getCanonicalPath)
        checkAnswer(permissive, Seq(Row(Map("ab " -> 1)), Row(null)))
        val failFast = spark.read.option("mode", "FAILFAST").schema(schema)
          .json(path.getCanonicalPath)
        assertUnsupportedJsonMapKeyError(failFast.collect(), key = "a", dataTypeSql = "CHAR(3)")
      }

      // SPARK-60108: a catalog JSON table keeps its MAP<CHAR(n), _> key type to the scan under
      // standard semantics, so the scan runs the same key check (an off-width key is a bad
      // record, nulled by the default PERMISSIVE mode) and, unlike `from_json`, rebuilds the map
      // read-side, so `mapKeyDedupPolicy` applies and a duplicate name raises DUPLICATED_MAP_KEY
      // under the default EXCEPTION policy.
      withTable("t_spark_60108") {
        withTempPath { path =>
          Seq("""{"m":{"ab ":1}}""", """{"m":{"a":1}}""").toDS()
            .repartition(1).write.text(path.getCanonicalPath)
          sql(s"""CREATE TABLE t_spark_60108 (m MAP<CHAR(3), INT>)
                 |USING json OPTIONS (path '${path.getCanonicalPath}')""".stripMargin)
          checkAnswer(spark.table("t_spark_60108"), Seq(Row(Map("ab " -> 1)), Row(null)))
        }
      }
      withTable("t_spark_60108_dup") {
        withTempPath { path =>
          Seq("""{"m":{"abc":1,"abc":2}}""").toDS()
            .repartition(1).write.text(path.getCanonicalPath)
          sql(s"""CREATE TABLE t_spark_60108_dup (m MAP<CHAR(3), INT>)
                 |USING json OPTIONS (path '${path.getCanonicalPath}')""".stripMargin)
          val error = intercept[Exception](spark.table("t_spark_60108_dup").collect())
          val cause = Iterator.iterate[Throwable](error)(_.getCause)
            .takeWhile(_ != null)
            .collectFirst {
              case e: SparkRuntimeException if e.getCondition == "DUPLICATED_MAP_KEY" => e
            }
            .getOrElse(fail("expected DUPLICATED_MAP_KEY cause", error))
          checkError(
            exception = cause,
            condition = "DUPLICATED_MAP_KEY",
            parameters = Map(
              "key" -> "abc",
              "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\""))
        }
      }

      // mapKeyDedupPolicy is not applied: EXCEPTION does not raise DUPLICATED_MAP_KEY, the
      // duplicate names are simply kept, like STRING keys in JSON (XML, in contrast, keeps the
      // last, matching STRING keys in XML).
      withSQLConf(
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
        checkAnswer(
          sql("""SELECT map_entries(from_json('{"abc": 1, "abc": 2}', 'MAP<VARCHAR(3), INT>'))"""),
          Row(Seq(Row("abc", 1), Row("abc", 2))))
      }

      // Collation is not consulted: binary-distinct names are both kept, and the collation is
      // reported in the error message rather than dropped.
      withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        checkAnswer(
          sql("""SELECT map_entries(from_json('{"ab": 1, "AB": 2}',
            |  'MAP<VARCHAR(2) COLLATE UTF8_LCASE, INT>'))""".stripMargin),
          Row(Seq(Row("ab", 1), Row("AB", 2))))
        assertUnsupportedJsonMapKey(
          """SELECT from_json('{"abc": 1}',
            |  'MAP<VARCHAR(2) COLLATE UTF8_LCASE, INT>', map('mode', 'FAILFAST'))""".stripMargin,
          key = "abc",
          dataTypeSql = "VARCHAR(2) COLLATE UTF8_LCASE")
      }
    }

    // The flag has PERSISTED binding, so a view created under standard semantics keeps the
    // key check when queried from a session with the flag off (SPARK-60108, review follow-up).
    withView("v_spark_60108") {
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        sql("""CREATE VIEW v_spark_60108 AS
          |SELECT from_json('{"a": 1}', 'MAP<CHAR(3), INT>', map('mode', 'FAILFAST')) AS m"""
          .stripMargin)
      }
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        assertUnsupportedJsonMapKeyError(
          sql("SELECT * FROM v_spark_60108").collect(), key = "a", dataTypeSql = "CHAR(3)")
      }
    }

    // With the flag off the new key check is not applied: a name that FAILFAST rejects under
    // standard semantics is accepted, and from_json leaves the raw object name in place. (Any
    // CHAR padding seen when the result is collected comes from the CHAR encoder, not from_json,
    // so to_json is used here to observe exactly what from_json produced.)
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      checkAnswer(
        sql("""SELECT to_json(from_json('{"a": 1}',
          |  'MAP<CHAR(3), INT>', map('mode', 'FAILFAST')))""".stripMargin),
        Row("""{"a":1}"""))
      checkAnswer(
        sql("""SELECT to_json(from_json('{"abcd": 1}',
          |  'MAP<VARCHAR(3), INT>', map('mode', 'FAILFAST')))""".stripMargin),
        Row("""{"abcd":1}"""))
    }
  }

  test("SPARK-60229: from_json(to_json) keeps CHAR/VARCHAR map key check") {
    Seq(
      ("CHAR(3)", "a", "t_spark_60229_char"),
      ("VARCHAR(3)", "abcd", "t_spark_60229_varchar")
    ).foreach { case (keyType, badKey, viewName) =>
      withView(viewName) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
          sql(s"""CREATE TEMPORARY VIEW $viewName AS
            |SELECT from_json('{"$badKey":1}', 'MAP<$keyType, INT>') AS m""".stripMargin)
        }
        withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
          checkAnswer(
            sql(s"SELECT from_json(to_json(m), 'MAP<$keyType, INT>') FROM $viewName"),
            Row(null))
          assertUnsupportedJsonMapKey(
            s"""SELECT from_json(to_json(m), 'MAP<$keyType, INT>', map('mode', 'FAILFAST'))
               |FROM $viewName""".stripMargin,
            key = badKey,
            dataTypeSql = keyType)
        }
      }
    }
  }

  test("SPARK-60229: nested struct map key rejection does not steal sibling fields") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val schema = "s STRUCT<m MAP<CHAR(3), INT>, tail INT>, tail INT"
      // Inner tail after the map: without draining s, the parent can take inner tail=5
      // and then hit s's END_OBJECT, never seeing outer tail=1.
      val jsonAfter = """{"s":{"m":{"a":1},"tail":5},"tail":1}"""
      // Inner tail after an already-parsed outer tail: without draining s, inner
      // tail=5 overwrites the sibling that was already 1.
      val jsonBefore = """{"tail":1,"s":{"m":{"a":1},"tail":5}}"""
      Seq(true, false).foreach { partial =>
        withSQLConf(SQLConf.JSON_ENABLE_PARTIAL_RESULTS.key -> partial.toString) {
          val expected = if (partial) {
            Row(Row(Row(null, 5), 1))
          } else {
            Row(Row(null, 1))
          }
          Seq(jsonAfter, jsonBefore).foreach { json =>
            checkAnswer(sql(s"SELECT from_json('$json', '$schema')"), expected)
            assertUnsupportedJsonMapKey(
              s"""SELECT from_json('$json', '$schema', map('mode', 'FAILFAST'))""",
              key = "a",
              dataTypeSql = "CHAR(3)")
          }
        }
      }

      // A failing array element must not leak inner field names to the parent, and
      // later siblings must still be parsed.
      val arrayJson = """{"tail":1,"arr":[{"m":{"a":1},"tail":5}],"after":2}"""
      val arraySchema =
        "tail INT, arr ARRAY<STRUCT<m MAP<CHAR(3), INT>, tail INT>>, after INT"
      Seq(true, false).foreach { partial =>
        withSQLConf(SQLConf.JSON_ENABLE_PARTIAL_RESULTS.key -> partial.toString) {
          val expected = if (partial) {
            Row(Row(1, Seq(Row(null, 5)), 2))
          } else {
            Row(Row(1, null, 2))
          }
          checkAnswer(sql(s"SELECT from_json('$arrayJson', '$arraySchema')"), expected)
          assertUnsupportedJsonMapKey(
            s"""SELECT from_json('$arrayJson', '$arraySchema',
               |  map('mode', 'FAILFAST'))""".stripMargin,
            key = "a",
            dataTypeSql = "CHAR(3)")
        }
      }
    }
  }

  test("SPARK-59274: JSON map value overflow keeps EXCEED_LIMIT_LENGTH") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val json = """{"m":{"k":"abcdef"},"tail":1}"""
      val goodJson = """{"m":{"k":"ab"},"tail":2}"""
      Seq("CHAR(2)", "VARCHAR(2)").foreach { valueType =>
        val schema = s"m MAP<STRING, $valueType>, tail INT"
        val fromJson = s"SELECT from_json('$json', '$schema')"
        Seq(true, false).foreach { partial =>
          withSQLConf(SQLConf.JSON_ENABLE_PARTIAL_RESULTS.key -> partial.toString) {
            withClue(s"$valueType partial=$partial") {
              // SPARK-60229: a nested map value failure consumes the map object, so
              // sibling `tail` is parsed in both partial-results modes.
              checkAnswer(sql(fromJson), Row(Row(null, 1)))
              assertParseExceedLimit(
                s"SELECT from_json('$json', '$schema', map('mode', 'FAILFAST'))",
                expectedLimit = "2")

              withTempPath { path =>
                Seq(json, goodJson).toDS()
                  .repartition(1)
                  .write.text(path.getCanonicalPath)
                val fileSchema = schema
                val permissive = spark.read.schema(fileSchema).json(path.getCanonicalPath)
                checkAnswer(permissive, Seq(Row(null, 1), Row(Map("k" -> "ab"), 2)))
                val failFast = spark.read
                  .option("mode", "FAILFAST")
                  .schema(fileSchema)
                  .json(path.getCanonicalPath)
                assertParseExceedLimitError(failFast.collect(), expectedLimit = "2")
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-59274: XML rowTag attribute overflow uses parse mode") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      Seq("CHAR(2)", "VARCHAR(2)").foreach { attrType =>
        withTempPath { path =>
          Seq(
            """<ROWS><ROW c="abcdef"><v>1</v></ROW><ROW c="ok"><v>2</v></ROW></ROWS>"""
          ).toDS().write.text(path.getCanonicalPath)
          val schema = s"c $attrType, v INT"
          withClue(attrType) {
            val permissive = spark.read
              .option("rowTag", "ROW")
              .option("attributePrefix", "")
              .schema(schema)
              .xml(path.getCanonicalPath)
            checkAnswer(permissive, Seq(Row(null, 1), Row("ok", 2)))
            val failFast = spark.read
              .option("rowTag", "ROW")
              .option("attributePrefix", "")
              .option("mode", "FAILFAST")
              .schema(schema)
              .xml(path.getCanonicalPath)
            assertParseExceedLimitError(failFast.collect(), expectedLimit = "2")
          }
        }
      }
    }
  }

  test("SPARK-59274: mixed XML rowTag attributes keep valid siblings") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val xml = """<ROW good="ok" bad="abcdef"/>"""
      val schema = "good CHAR(2), bad VARCHAR(2)"
      val opts = "map('attributePrefix', '')"
      checkAnswer(
        sql(s"SELECT from_xml('$xml', '$schema', $opts)"),
        Row(Row("ok", null)))
      assertParseExceedLimit(
        s"SELECT from_xml('$xml', '$schema', map('attributePrefix', '', 'mode', 'FAILFAST'))",
        expectedLimit = "2")
      withTempPath { path =>
        Seq(
          """<ROWS><ROW good="ok" bad="abcdef"/><ROW good="ab" bad="cd"/></ROWS>"""
        ).toDS().write.text(path.getCanonicalPath)
        val permissive = spark.read
          .option("rowTag", "ROW")
          .option("attributePrefix", "")
          .schema(schema)
          .xml(path.getCanonicalPath)
        checkAnswer(permissive, Seq(Row("ok", null), Row("ab", "cd")))
        val failFast = spark.read
          .option("rowTag", "ROW")
          .option("attributePrefix", "")
          .option("mode", "FAILFAST")
          .schema(schema)
          .xml(path.getCanonicalPath)
        assertParseExceedLimitError(failFast.collect(), expectedLimit = "2")
      }
    }
  }

  test("SPARK-59274: ordinary STRING map duplicate behavior is unchanged") {
    Seq("false", "true").foreach { standardSemantics =>
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardSemantics) {
        checkAnswer(
          sql(
            """SELECT size(m), map_entries(m)
              |FROM (
              |  SELECT from_json('{"a":1,"a":2}', 'MAP<STRING, INT>') AS m
              |)""".stripMargin),
          Row(2, Seq(Row("a", 1), Row("a", 2))))
        checkAnswer(
          sql("""SELECT from_xml(
            |  '<ROW><m><a>1</a><a>2</a></m></ROW>',
            |  'm MAP<STRING, INT>').m""".stripMargin),
          Row(Map("a" -> 2)))
      }
    }
  }

  test("SPARK-59274: collated XML CHAR/VARCHAR map keys last-win on exact names") {
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
      checkAnswer(
        sql("""SELECT from_xml(
          |  '<ROW><m><ab>1</ab><AB>2</AB></m></ROW>',
          |  'm MAP<CHAR(2) COLLATE UTF8_LCASE, INT>').m""".stripMargin),
        Row(Map("ab" -> 1, "AB" -> 2)))
    }
  }

  test("SPARK-60243: charAsVarchar still rewrites DDL under standardSemantics") {
    // charAsVarchar is a CREATE/ALTER rewrite; standardSemantics does not disable it.
    // CAST remains first-class CHAR even when both flags are on.
    withSQLConf(
        SQLConf.CHAR_AS_VARCHAR.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val castDf = sql("SELECT CAST('ab' AS CHAR(5)) AS c")
      assert(castDf.schema.head.dataType === CharType(5))
      checkAnswer(castDf.selectExpr("concat('<', c, '>')"), Row("<ab   >"))

      withTable("std_char_as_varchar") {
        sql("CREATE TABLE std_char_as_varchar (c CHAR(5)) USING parquet")
        assert(spark.table("std_char_as_varchar").schema.head.dataType === VarcharType(5))
        sql("INSERT INTO std_char_as_varchar VALUES ('ab')")
        checkAnswer(spark.table("std_char_as_varchar"), Row("ab"))
        checkError(
          exception = intercept[SparkRuntimeException] {
            sql("INSERT INTO std_char_as_varchar VALUES ('abcdef')")
          },
          condition = "EXCEED_LIMIT_LENGTH",
          parameters = Map("limit" -> "5"))
      }
    }
  }

  test("SPARK-60243: standardSemantics ignores readSideCharPadding=false") {
    // The override warning is once-per-JVM (AtomicBoolean). Reset immediately before
    // the padded scan so setup statements do not consume it.
    val warned = readSidePaddingOverrideWarned()
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        sql("SELECT 'ab' AS c").write.mode("overwrite").parquet(path)
        withTable("std_read_pad_override") {
          sql(s"CREATE TABLE std_read_pad_override (c CHAR(4)) USING parquet LOCATION '$path'")
          warned.set(false)
          val logAppender = new LogAppender("readSideCharPadding override warning")
          withLogAppender(logAppender) {
            checkAnswer(
              sql("SELECT concat('<', c, '>') FROM std_read_pad_override"),
              Row("<ab  >"))
          }
          assert(logAppender.loggingEvents.exists { e =>
            val msg = e.getMessage.getFormattedMessage
            e.getLevel == Level.WARN &&
              msg.contains(SQLConf.READ_SIDE_CHAR_PADDING.key) &&
              msg.contains(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key)
          })
        }
      }
    }
  }

  test("SPARK-60243: deep nested CHAR/VARCHAR file round-trips under standardSemantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val nestedTypes = Seq(
        ("CHAR(4)", CharType(4), "c", "<ab  >", "<xy  >"),
        ("VARCHAR(4)", VarcharType(4), "v", "<ab>", "<xy>"))
      Seq("parquet", "orc").foreach { fmt =>
        nestedTypes.foreach { case (ddl, dt, field, arrExpected, structExpected) =>
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            sql(s"SELECT array(array(cast('ab' AS $ddl))) AS a")
              .write.mode("overwrite").format(fmt).save(path)
            val df = spark.read.format(fmt).load(path)
            assert(df.schema.head.dataType === ArrayType(ArrayType(dt)), s"$fmt $ddl array")
            checkAnswer(df.selectExpr("concat('<', a[0][0], '>')"), Row(arrExpected))
          }
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            sql(s"SELECT array(named_struct('$field', cast('xy' AS $ddl))) AS a")
              .write.mode("overwrite").format(fmt).save(path)
            val df = spark.read.format(fmt).load(path)
            assert(df.schema.head.dataType ===
              ArrayType(StructType(Seq(StructField(field, dt, nullable = true)))),
              s"$fmt $ddl struct")
            checkAnswer(
              df.selectExpr(s"concat('<', a[0].$field, '>')"),
              Row(structExpected))
          }
        }
      }
    }
  }

  private def readSidePaddingOverrideWarned(): AtomicBoolean = {
    val field = ApplyCharTypePadding.getClass.getDeclaredField("readSidePaddingOverrideWarned")
    field.setAccessible(true)
    field.get(ApplyCharTypePadding).asInstanceOf[AtomicBoolean]
  }
}

@SlowSQLTest
class FileSourceCharVarcharTestSuite extends CharVarcharTestSuite with SharedSparkSession {
  override def format: String = "parquet"
  override protected def sparkConf: SparkConf = {
    super.sparkConf.set(SQLConf.USE_V1_SOURCE_LIST, "parquet")
  }

  test("SPARK-62675: char type comparison with a constant subquery over unpadded values") {
    withTempPath { dir =>
      withTable("t") {
        sql("SELECT * FROM VALUES (1, 'US'), (2, 'DE'), (3, 'US') AS v(id, c)")
          .write.format(format).save(dir.toString)
        sql(s"CREATE TABLE t (id INT, c CHAR(5)) USING $format LOCATION '$dir'")
        withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
          Seq(
            "c = (SELECT 'US')" -> "c = 'US'",
            "c IN ('XX', (SELECT 'US'))" -> "c IN ('XX', 'US')",
            "c IN (SELECT 'US' AS v)" -> "c IN ('US')",
            "c NOT IN (SELECT 'US' AS v)" -> "c NOT IN ('US')"
          ).foreach { case (cond, literalCond) =>
            withClue(cond) {
              val expected = sql(s"SELECT id FROM t WHERE $literalCond")
              checkAnswer(sql(s"SELECT id FROM t WHERE $cond"), expected)
              assert(expected.count() == (if (cond.contains("NOT IN")) 1 else 2))
            }
          }
          // A list whose only element is a subquery that is not recognized as a constant is
          // compared as the comparison with that subquery is.
          checkAnswer(
            sql("SELECT id FROM t WHERE c IN ((SELECT 'US' FROM t WHERE id = 1))"),
            sql("SELECT id FROM t WHERE c = (SELECT 'US' FROM t WHERE id = 1)"))
        }
      }
    }
  }

  private def cachedRelation(table: String): LogicalPlan = {
    spark.sessionState.catalog.getCachedTable(
      QualifiedTableName(CatalogManager.SESSION_CATALOG_NAME, "default", table))
  }

  test("SPARK-62940: a V1 table's cached relation is rebuilt when the CHAR/VARCHAR typing " +
    "configs change") {
    // (configs the relation is cached with, configs it is read with, the type a read of c has)
    val cases = Seq(
      (charAsString, preserveCharType, CharType(5)),
      (charAsString, standardSemantics :+ (SQLConf.READ_SIDE_CHAR_PADDING.key -> "false"),
        CharType(5)),
      (preserveCharType, charAsString, StringType),
      (standardSemantics, charAsString, StringType))
    val queries = Seq(
      "SELECT c FROM t",
      "SELECT v, st FROM t",
      "SELECT id FROM t WHERE c = 'ab'",
      "SELECT c FROM t UNION ALL SELECT d FROM u")
    for ((cacheConfs, readConfs, readType) <- cases; query <- queries) {
      withTable("t", "u") {
        withSQLConf(cacheConfs: _*) {
          sql(s"CREATE TABLE t(id INT, c CHAR(5), v VARCHAR(5), st STRUCT<c: CHAR(5)>) " +
            s"USING $format")
          sql(s"CREATE TABLE u(d CHAR(7)) USING $format")
          sql("INSERT INTO t VALUES (1, 'ab', 'ab', named_struct('c', 'ab')), " +
            "(2, 'abcde', 'abcde', named_struct('c', 'abcde'))")
          // The INSERT invalidates the cached relation; this read caches it.
          sql("SELECT * FROM t").collect()
          assert(cachedRelation("t") != null)
        }
        withSQLConf(readConfs: _*) {
          val df = sql(query)
          val (schema, rows) = (df.schema, df.collect().toSeq)
          if (query == "SELECT c FROM t") {
            assert(schema.map(_.dataType) === Seq(readType))
            assert(rows.map(_.getString(0)).toSet === Set("ab   ", "abcde"))
          }
          if (query == "SELECT v, st FROM t") {
            val expected = if (readType == StringType) {
              Seq(StringType, new StructType().add("c", StringType))
            } else {
              Seq(VarcharType(5), new StructType().add("c", CharType(5)))
            }
            assert(schema.map(_.dataType) === expected)
          }
          // The read gives what a read after REFRESH TABLE gives.
          sql("REFRESH TABLE t")
          val fresh = sql(query)
          assert(schema === fresh.schema, query)
          checkAnswer(fresh, rows)
        }
      }
    }
  }

  test("SPARK-62940: a V1 union of a CHAR(5) read through a stale cached relation with a " +
    "CHAR(7) column pads to seven characters") {
    withTable("t", "u") {
      withSQLConf(charAsString: _*) {
        sql(s"CREATE TABLE t(c CHAR(5)) USING $format")
        sql(s"CREATE TABLE u(d CHAR(7)) USING $format")
        sql("INSERT INTO t VALUES ('ab')")
        sql("SELECT * FROM t").collect()
      }
      withSQLConf(preserveCharType: _*) {
        val df = sql("SELECT c FROM t UNION ALL SELECT d FROM u")
        assert(df.schema.map(_.dataType) === Seq(CharType(7)))
        checkAnswer(df, Row("ab     "))
      }
    }
  }

  test("SPARK-62940: a V1 table's cached relation is reused while its CHAR/VARCHAR typing " +
    "matches the configs") {
    withTable("t", "plain") {
      withSQLConf(charAsString: _*) {
        sql(s"CREATE TABLE t(c CHAR(5)) USING $format")
        sql(s"CREATE TABLE plain(s STRING) USING $format")
        sql("SELECT * FROM t").collect()
        sql("SELECT * FROM plain").collect()
        val cached = cachedRelation("t")
        sql("SELECT * FROM t").collect()
        assert(cachedRelation("t") eq cached)
      }
      val plainCached = cachedRelation("plain")
      withSQLConf(preserveCharType: _*) {
        sql("SELECT * FROM t").collect()
        val rebuilt = cachedRelation("t")
        assert(rebuilt.output.map(_.dataType) === Seq(CharType(5)))
        // A rebuilt relation is not rebuilt again on the next read.
        sql("SELECT * FROM t").collect()
        assert(cachedRelation("t") eq rebuilt)
        // A table without CHAR/VARCHAR columns keeps its cached relation.
        sql("SELECT * FROM plain").collect()
        assert(cachedRelation("plain") eq plainCached)
      }
    }
  }

  test("SPARK-62940: a V1 table whose catalog schema keeps CHAR as STRING keeps its cached " +
    "relation under first-class CHAR/VARCHAR typing") {
    withTable("src", "t") {
      withSQLConf(charAsString: _*) {
        sql(s"CREATE TABLE src(c CHAR(5)) USING $format")
        spark.catalog.createTable("t", format, spark.table("src").schema, Map.empty[String, String])
        sql("INSERT INTO t VALUES ('ab')")
      }
      val field = spark.sessionState.catalog.getTableRawMetadata(TableIdentifier("t")).schema("c")
      assert(field.dataType === StringType)
      assert(CharVarcharUtils.getRawType(field.metadata) === Some(CharType(5)))
      withSQLConf(preserveCharType: _*) {
        // The read-side padding still applies, in the STRING type of the column.
        checkAnswer(sql("SELECT * FROM t"), Row("ab   "))
        val cached = cachedRelation("t")
        assert(cached.output.map(_.dataType) === Seq(StringType))
        checkAnswer(sql("SELECT * FROM t"), Row("ab   "))
        assert(cachedRelation("t") eq cached)
        // The read reports the column as STRING, the type the plan above it is resolved against.
        assert(sql("SELECT c FROM t").schema.map(_.dataType) === Seq(StringType))
        checkAnswer(sql("SELECT count(*) FROM t WHERE c = 'ab   '"), Row(1))
      }
    }
  }

  test("SPARK-62940: reads that alternate between a persisted view of other CHAR/VARCHAR typing " +
    "and the session's keep the cached relation's file index") {
    // A table without partitions, and one partitioned by a column that is not CHAR/VARCHAR, whose
    // partitions the catalog tracks.
    for (partitioned <- Seq(false, true)) {
      withTable("t") {
        withView("v") {
          withSQLConf(charAsString: _*) {
            if (partitioned) {
              sql(s"CREATE TABLE t(id INT, c CHAR(5), p INT) USING $format PARTITIONED BY (p)")
              sql("INSERT INTO t VALUES (1, 'ab', 1), (2, 'abcde', 2)")
            } else {
              sql(s"CREATE TABLE t(id INT, c CHAR(5)) USING $format")
              sql("INSERT INTO t VALUES (1, 'ab'), (2, 'abcde')")
            }
            sql("CREATE VIEW v AS SELECT * FROM t")
          }
          def fileIndex: FileIndex = cachedRelation("t") match {
            case LogicalRelation(fs: HadoopFsRelation, _, _, _, _, _) => fs.location
          }
          val queries = Seq(
            "SELECT * FROM v",
            "SELECT * FROM t",
            "SELECT a.id, b.c FROM v a JOIN t b ON a.id = b.id")
          withSQLConf(preserveCharType: _*) {
            sql("SELECT * FROM v").collect()
            val index = fileIndex
            assert(index.isInstanceOf[CatalogFileIndex] === partitioned, index)
            val outcomes = (1 to 2).flatMap(_ => queries.map { q =>
              val outcome = readOutcome(q)
              assert(fileIndex eq index, s"$q, partitioned=$partitioned")
              q -> outcome
            })
            assert(outcomes.forall(_._2.isRight), outcomes)
            // Every read gives what a read after REFRESH TABLE gives.
            outcomes.foreach { case (q, outcome) =>
              sql("REFRESH TABLE t")
              assert(readOutcome(q) === outcome, s"$q, partitioned=$partitioned")
            }
          }
        }
      }
    }
  }

  test("SPARK-62940: a V1 table whose partitions the catalog tracks is read with the current " +
    "CHAR/VARCHAR typing") {
    withTable("t") {
      withSQLConf(charAsString: _*) {
        sql(s"CREATE TABLE t(id INT, c CHAR(5), pc CHAR(3)) USING $format PARTITIONED BY (pc)")
        sql("INSERT INTO t VALUES (1, 'ab', 'x'), (2, 'abcde', 'yz')")
        sql("SELECT * FROM t").collect()
      }
      withSQLConf(preserveCharType: _*) {
        val queries = Seq("SELECT * FROM t", "SELECT id FROM t WHERE pc = 'x  '")
        val outcomes = queries.map(q => q -> readOutcome(q))
        assert(outcomes.head._2.map(_._1.map(_.dataType)) ===
          Right(Seq(IntegerType, CharType(5), CharType(3))))
        outcomes.foreach { case (q, outcome) =>
          sql("REFRESH TABLE t")
          assert(readOutcome(q) === outcome, q)
        }
      }
    }
  }

  test("SPARK-62940: a V1 table with a CHAR/VARCHAR partition column whose partitions the " +
    "catalog does not track is read with the current CHAR/VARCHAR typing") {
    withTable("t") {
      withSQLConf(
          (charAsString :+ (SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key -> "false")): _*) {
        sql(s"CREATE TABLE t(id INT, c CHAR(5), pc CHAR(3)) USING $format PARTITIONED BY (pc)")
        sql("INSERT INTO t VALUES (1, 'ab', 'x'), (2, 'abcde', 'yz')")
      }
      withSQLConf(charAsString: _*) {
        sql("SELECT * FROM t").collect()
        // The cached relation lists the table's location, not the catalog's partitions.
        cachedRelation("t") match {
          case LogicalRelation(fs: HadoopFsRelation, _, _, _, _, _) =>
            assert(fs.location.isInstanceOf[InMemoryFileIndex], fs.location)
        }
      }
      withSQLConf(preserveCharType: _*) {
        val queries = Seq("SELECT * FROM t", "SELECT id FROM t WHERE pc = 'x  '")
        val outcomes = queries.map(q => q -> readOutcome(q))
        assert(outcomes.head._2.map(_._1.map(_.dataType)) ===
          Right(Seq(IntegerType, CharType(5), CharType(3))))
        outcomes.foreach { case (q, outcome) =>
          sql("REFRESH TABLE t")
          assert(readOutcome(q) === outcome, q)
        }
      }
    }
  }

  // A V1 table `t` that a test caches with CACHE TABLE: the columns of its DDL, the configs it is
  // cached and read with besides the CHAR/VARCHAR typing, the VALUES of its rows, the rows that
  // `query` reads from it, a function that builds a row of a file added outside Spark from a
  // one-row DataFrame, and the rows `query` then reads. A partitioned table has one partition,
  // which the file is added to.
  private case class CachedCharTable(
      columns: String,
      confs: Seq[(String, String)],
      values: String,
      query: String,
      rows: Seq[Row],
      added: DataFrame => DataFrame,
      rowsWithAdded: Seq[Row],
      partitionedBy: Option[String] = None) {
    def create(format: String): String = s"CREATE TABLE t($columns) USING $format" +
      partitionedBy.fold("")(c => s" PARTITIONED BY ($c)")
  }

  private def cachedCharTables: Seq[CachedCharTable] = {
    val padding = SQLConf.READ_SIDE_CHAR_PADDING.key -> "true"
    val noPadding = SQLConf.READ_SIDE_CHAR_PADDING.key -> "false"
    Seq(
      // The analyzed read of the table is its relation.
      CachedCharTable("v VARCHAR(10)", Seq(noPadding), "('a'), ('b')", "SELECT * FROM t",
        Seq(Row("a"), Row("b")), _.selectExpr("'z' AS v"), Seq(Row("a"), Row("b"), Row("z"))),
      // The analyzed read of the table is its relation under the read-side padding projection.
      CachedCharTable("c CHAR(5)", Seq(padding), "('a'), ('b')", "SELECT * FROM t",
        Seq(Row("a    "), Row("b    ")), _.selectExpr("'z' AS c"),
        Seq(Row("a    "), Row("b    "), Row("z    "))),
      // A CHAR/VARCHAR partition column, whose partitions the catalog tracks, so that the table is
      // resolved again under other typing, with another file index.
      CachedCharTable("id INT, c CHAR(5), pc CHAR(3)", Seq(noPadding), "(1, 'ab', 'x')",
        "SELECT id FROM t", Seq(Row(1)), _.selectExpr("2 AS id", "'zz' AS c"), Seq(Row(1), Row(2)),
        partitionedBy = Some("pc")))
  }

  // Adds a file to the table `t` outside Spark, so no write re-caches its entries by their path.
  private def addFileOutsideSpark(table: CachedCharTable): Unit = {
    val catalog = spark.sessionState.catalog
    val location = new File(table.partitionedBy match {
      case Some(_) => catalog.listPartitions(TableIdentifier("t")).head.location
      case None => catalog.getTableMetadata(TableIdentifier("t")).location
    })
    withTempPath { dir =>
      table.added(spark.range(1).toDF()).write.format(format).save(dir.toString)
      dir.listFiles().filter(_.getName.endsWith(s".$format")).foreach { f =>
        Files.copy(f.toPath, new File(location, s"external-${f.getName}").toPath)
      }
    }
  }

  test("SPARK-62940: TRUNCATE TABLE and REFRESH TABLE under any CHAR/VARCHAR typing rebuild the " +
    "CACHE TABLE entry of a V1 table") {
    for (table <- cachedCharTables; command <- Seq("TRUNCATE TABLE", "REFRESH TABLE");
        typing <- Seq(preserveCharType, standardSemantics, charAsString)) {
      val clue = s"$command with ${typing.mkString(", ")} of t(${table.columns})"
      withTable("t") {
        withSQLConf((charAsString ++ table.confs): _*) {
          sql(table.create(format))
          sql(s"INSERT INTO t VALUES ${table.values}")
          sql("SELECT * FROM t").collect()
          sql("CACHE TABLE t")
          assert(readsCachedData(table.query), clue)
        }
        withSQLConf((typing ++ table.confs): _*) {
          // Under other typing, the read does not match the entry by plan.
          assert(readsCachedData(table.query) === (typing == charAsString), clue)
          if (command == "REFRESH TABLE") addFileOutsideSpark(table)
          sql(s"$command t")
        }
        withSQLConf((charAsString ++ table.confs): _*) {
          assert(spark.sharedState.cacheManager.numCachedEntries === 1, clue)
          assert(readsCachedData(table.query), clue)
          val expected = if (command == "TRUNCATE TABLE") Nil else table.rowsWithAdded
          checkAnswer(sql(table.query), expected)
        }
      }
    }
  }

  test("SPARK-62940: UNCACHE TABLE under any CHAR/VARCHAR typing removes the CACHE TABLE entry " +
    "of a V1 table") {
    val uncaches = Seq[(String, () => Unit)](
      "UNCACHE TABLE" -> (() => sql("UNCACHE TABLE t")),
      "spark.catalog.uncacheTable" -> (() => spark.catalog.uncacheTable("t")))
    for (table <- cachedCharTables.take(2); (name, uncache) <- uncaches;
        typing <- Seq(preserveCharType, standardSemantics, charAsString)) {
      val clue = s"$name with ${typing.mkString(", ")} of t(${table.columns})"
      withTable("t") {
        withSQLConf((charAsString ++ table.confs): _*) {
          sql(table.create(format))
          sql(s"INSERT INTO t VALUES ${table.values}")
          sql("SELECT * FROM t").collect()
          sql("CACHE TABLE t")
          assert(readsCachedData(table.query), clue)
        }
        withSQLConf((typing ++ table.confs): _*) {
          // Under other typing, the read does not match the entry by plan.
          assert(readsCachedData(table.query) === (typing == charAsString), clue)
          uncache()
          assert(!spark.catalog.isCached("t"), clue)
        }
        withSQLConf((charAsString ++ table.confs): _*) {
          assert(!spark.catalog.isCached("t"), clue)
          assert(spark.sharedState.cacheManager.numCachedEntries === 0, clue)
          assert(!readsCachedData(table.query), clue)
          checkAnswer(sql(table.query), table.rows)
        }
      }
    }
  }

  test("SPARK-62940: REFRESH TABLE and UNCACHE TABLE under other CHAR/VARCHAR typing rebuild and " +
    "remove a CACHE TABLE entry that reads a V1 table only inside a subquery") {
    val cachedQuery = "SELECT id FROM u WHERE id IN (SELECT id FROM t)"
    def isRelationOfT(plan: LogicalPlan): Boolean = plan match {
      case r: LogicalRelation => r.catalogTable.exists(_.identifier.table == "t")
      case _ => false
    }
    val tables = Seq(
      // A table that keeps its file index under other typing, read under the read-side padding
      // projection.
      CachedCharTable("id INT, c CHAR(5)", Seq(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true"),
        "(1, 'ab')", "SELECT id FROM t", Seq(Row(1)), _.selectExpr("2 AS id", "'zz' AS c"),
        Seq(Row(1), Row(2))),
      // A CHAR partition column, whose partitions the catalog tracks, so that the table is
      // resolved again under other typing, with another file index.
      cachedCharTables(2))
    val commands = Seq[(String, () => Unit)](
      "REFRESH TABLE" -> (() => sql("REFRESH TABLE t")),
      "UNCACHE TABLE" -> (() => sql("UNCACHE TABLE t")),
      "spark.catalog.uncacheTable" -> (() => spark.catalog.uncacheTable("t")))
    for (table <- tables; (name, command) <- commands) {
      val clue = s"$name of t(${table.columns})"
      val refresh = name == "REFRESH TABLE"
      withTable("t", "u") {
        withTempView("x") {
          withSQLConf((charAsString ++ table.confs): _*) {
            sql(table.create(format))
            sql(s"INSERT INTO t VALUES ${table.values}")
            // `u` holds every id of `t`, also after the file is added, so `x` reads the rows that
            // `table.query` reads.
            sql(s"CREATE TABLE u(id INT) USING $format")
            sql("INSERT INTO u VALUES (1), (2)")
            sql(s"CACHE TABLE x AS $cachedQuery")
            val entry = spark.sharedState.cacheManager.lookupCachedData(spark.table("x"))
            assert(entry.isDefined, clue)
            // The entry reads `t` only inside a subquery.
            assert(!entry.get.plan.exists(isRelationOfT), clue)
            assert(entry.get.plan.exists(_.subqueries.exists(_.exists(isRelationOfT))), clue)
            checkAnswer(spark.table("x"), table.rows)
          }
          withSQLConf((preserveCharType ++ table.confs): _*) {
            // Under other typing, the query does not match the entry by plan.
            assert(!readsCachedData(cachedQuery), clue)
            if (refresh) addFileOutsideSpark(table)
            command()
          }
          withSQLConf((charAsString ++ table.confs): _*) {
            if (refresh) {
              assert(spark.sharedState.cacheManager.numCachedEntries === 1, clue)
              assert(readsCachedData("SELECT * FROM x"), clue)
              checkAnswer(spark.table("x"), table.rowsWithAdded)
            } else {
              assert(spark.sharedState.cacheManager.numCachedEntries === 0, clue)
              assert(!spark.catalog.isCached("x"), clue)
            }
          }
        }
      }
    }
  }

  test("SPARK-62940: the legacy DROP TABLE under any CHAR/VARCHAR typing removes the CACHE TABLE " +
    "entry of a V1 table") {
    val legacy = SQLConf.LEGACY_USE_V1_COMMAND.key -> "true"
    // Whether the statement, analyzed without running it, is the legacy DropTableCommand.
    def isDropTableCommand(sqlText: String): Boolean = spark.sessionState.analyzer
      .execute(spark.sessionState.sqlParser.parsePlan(sqlText)).isInstanceOf[DropTableCommand]
    for (table <- cachedCharTables.take(2);
        typing <- Seq(preserveCharType, standardSemantics, charAsString)) {
      val clue = s"DROP TABLE with ${typing.mkString(", ")} of t(${table.columns})"
      withTable("t") {
        withSQLConf((charAsString ++ table.confs :+ legacy): _*) {
          sql(table.create(format))
          sql(s"INSERT INTO t VALUES ${table.values}")
          sql("CACHE TABLE t")
          assert(readsCachedData(table.query), clue)
        }
        withSQLConf((typing ++ table.confs :+ legacy): _*) {
          assert(isDropTableCommand("DROP TABLE t"), clue)
          sql("DROP TABLE t")
        }
        assert(spark.sharedState.cacheManager.numCachedEntries === 0, clue)
      }
    }
    // A cached view is removed by plan, as before.
    withTable("t") {
      withView("v") {
        withSQLConf((charAsString :+ legacy): _*) {
          sql(s"CREATE TABLE t(c CHAR(5)) USING $format")
          sql("CREATE VIEW v AS SELECT * FROM t")
          sql("CACHE TABLE v")
          assert(spark.sharedState.cacheManager.numCachedEntries === 1)
          assert(isDropTableCommand("DROP VIEW v"))
          sql("DROP VIEW v")
          assert(spark.sharedState.cacheManager.numCachedEntries === 0)
        }
      }
    }
  }

  test("SPARK-62940: an INSERT under other CHAR/VARCHAR typing refreshes the CACHE TABLE entry " +
    "of a non-file V1 table") {
    val key = "insert-under-other-typing"
    KeyedInsertRelation.rows.remove(key)
    withTable("t") {
      withSQLConf(preserveCharType: _*) {
        sql(s"CREATE TABLE t(id INT, c CHAR(5)) USING ${classOf[KeyedInsertSource].getName} " +
          s"OPTIONS (key '$key')")
        sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
      }
      withSQLConf(charAsString: _*) {
        sql("CACHE TABLE t")
        checkAnswer(sql("SELECT id FROM t"), Seq(Row(1), Row(2)))
      }
      withSQLConf(preserveCharType: _*) {
        sql("INSERT INTO t VALUES (3, 'x')")
      }
      withSQLConf(charAsString: _*) {
        assert(readsCachedData("SELECT id FROM t"))
        checkAnswer(sql("SELECT id FROM t"), Seq(Row(1), Row(2), Row(3)))
      }
    }
  }

  test("SPARK-62940: a V1 file table's CACHE TABLE entry is used again once the CHAR/VARCHAR " +
    "typing returns") {
    val padding = SQLConf.READ_SIDE_CHAR_PADDING.key -> "true"
    for (partitioned <- Seq(false, true)) {
      val clue = s"partitioned=$partitioned"
      withTable("t") {
        withSQLConf((charAsString :+ padding): _*) {
          if (partitioned) {
            sql(s"CREATE TABLE t(id INT, c CHAR(5), p INT) USING $format PARTITIONED BY (p)")
            sql("INSERT INTO t VALUES (1, 'ab', 1), (2, 'abcde', 2)")
          } else {
            sql(s"CREATE TABLE t(id INT, c CHAR(5)) USING $format")
            sql("INSERT INTO t VALUES (1, 'ab'), (2, 'abcde')")
          }
          // The INSERT invalidates the cached relation; this read caches it.
          sql("SELECT * FROM t").collect()
          // A partitioned table's partitions are tracked by the catalog.
          cachedRelation("t") match {
            case LogicalRelation(fs: HadoopFsRelation, _, _, _, _, _) =>
              assert(fs.location.isInstanceOf[CatalogFileIndex] === partitioned, clue)
              assert(fs.location.isInstanceOf[InMemoryFileIndex] === !partitioned, clue)
            case other => fail(s"$clue: not a file relation: $other")
          }
          sql("CACHE TABLE t")
          assert(readsCachedData("SELECT * FROM t"), clue)
        }
        withSQLConf((preserveCharType :+ padding): _*) {
          // The read re-types the session catalog's cached relation.
          val df = sql("SELECT id, c FROM t")
          assert(df.schema.map(_.dataType) === Seq(IntegerType, CharType(5)), clue)
          df.collect()
        }
        // Back to the typing the entry was cached with, with no command in between.
        withSQLConf((charAsString :+ padding): _*) {
          assert(readsCachedData("SELECT * FROM t"), clue)
          checkAnswer(sql("SELECT id, c FROM t"), Seq(Row(1, "ab   "), Row(2, "abcde")))
        }
      }
    }
  }

  test("create table w/ location and fit length values") {
    withTempPath { dir =>
      withTable("t") {
        sql("SELECT '12' as col1, '12' as col2").write.format(format).save(dir.toString)
        sql(s"CREATE TABLE t (col1 char(3), col2 varchar(3)) using $format LOCATION '$dir'")
        checkAnswer(sql("select * from t"), Row("12 ", "12"))
      }
    }
  }

  test("create table w/ location and over length values") {
    Seq("char", "varchar").foreach { typ =>
      withTempPath { dir =>
        withTable("t") {
          sql("SELECT '123456' as col").write.format(format).save(dir.toString)
          sql(s"CREATE TABLE t (col $typ(2)) using $format LOCATION '$dir'")
          checkAnswer(sql("select * from t"), Row("123456"))
        }
      }
    }
  }

  test("SPARK-61972: a view of a union that stores a shorter char length") {
    withTable("t3", "t5") {
      withView("v") {
        sql(s"CREATE TABLE t3(id INT, c CHAR(3), v VARCHAR(10)) USING $format")
        sql(s"CREATE TABLE t5(id INT, c CHAR(5), v VARCHAR(10)) USING $format")
        sql("INSERT INTO t3 VALUES (1, 'a', 'x')")
        sql("INSERT INTO t5 VALUES (2, 'a', 'x'), (3, 'abcde', 'x')")
        sql("CREATE VIEW v AS SELECT id, c FROM t3 UNION ALL SELECT id, c FROM t5")
        // a view created before the union had the widest length stores the first child's length
        val catalog = spark.sessionState.catalog
        val view = catalog.getTableMetadata(TableIdentifier("v"))
        val storedSchema = StructType(view.schema.map { field =>
          if (field.name == "c") {
            field.copy(metadata = CharVarcharUtils.withRawType(field.metadata, CharType(3)))
          } else {
            field
          }
        })
        catalog.alterTable(view.copy(schema = storedSchema))

        checkColType(spark.table("v").schema(1), CharType(3))
        checkAnswer(
          spark.table("v"),
          Seq(Row(1, "a" + " ".repeat(2)), Row(2, "a" + " ".repeat(2)), Row(3, "abcde")))
        checkAnswer(sql("SELECT id FROM v WHERE c = 'a'"), Seq(Row(1), Row(2)))
        checkAnswer(sql("SELECT id FROM v WHERE c = 'abcde'"), Row(3))
        // With the legacy flag, the view returns what it did before Spark 5.0.
        withSQLConf(SQLConf.LEGACY_NO_CHAR_WIDENING_IN_SET_OPERATIONS.key -> "true") {
          checkAnswer(sql("SELECT id FROM v WHERE c = 'a'"), Row(1))
        }
      }

      // a struct built from the columns has the raw types in the metadata of its fields
      withView("vs") {
        sql("CREATE VIEW vs AS SELECT id, named_struct('id', id, 'c', c, 'v', v) AS s " +
          "FROM (SELECT id, c, v FROM t3 UNION ALL SELECT id, c, v FROM t5)")
        val catalog = spark.sessionState.catalog
        val view = catalog.getTableMetadata(TableIdentifier("vs"))
        val storedSchema = StructType(view.schema.map {
          case field @ StructField("s", StructType(Array(id, c, v)), _, _) =>
            assert(CharVarcharUtils.getRawType(v.metadata).contains(VarcharType(10)))
            val metadata = CharVarcharUtils.withRawType(c.metadata, CharType(3))
            field.copy(dataType = StructType(Array(id, c.copy(metadata = metadata), v)))
          case field => field
        })
        catalog.alterTable(view.copy(schema = storedSchema))

        checkAnswer(
          sql("SELECT id FROM (SELECT id, s.c AS c FROM vs) WHERE c = 'a'"),
          Seq(Row(1), Row(2)))
        checkAnswer(sql("SELECT s.c FROM vs WHERE id = 3"), Row("abcde"))
      }

      // A view with type evolution reads the CHAR length of its query and keeps the stored one.
      withView("ve") {
        sql("CREATE VIEW ve WITH SCHEMA TYPE EVOLUTION AS " +
          "SELECT id, c FROM t3 UNION ALL SELECT id, c FROM t5")
        val catalog = spark.sessionState.catalog
        val view = catalog.getTableMetadata(TableIdentifier("ve"))
        catalog.alterTable(view.copy(schema = StructType(view.schema.map {
          case field if field.name == "c" =>
            field.copy(metadata = CharVarcharUtils.withRawType(field.metadata, CharType(3)))
          case field => field
        })))
        checkColType(spark.table("ve").schema(1), CharType(5))
        checkAnswer(sql("SELECT id FROM ve WHERE c = 'a'"), Seq(Row(1), Row(2)))
        checkAnswer(sql("SELECT id FROM ve WHERE c = 'abcde'"), Row(3))
        val stored = catalog.getTableMetadata(TableIdentifier("ve")).schema("c")
        assert(CharVarcharUtils.getRawType(stored.metadata).contains(CharType(3)))
      }

      // a view that casts a field of the struct to its stored type
      withView("vk") {
        withTable("k3", "k5") {
          sql(s"CREATE TABLE k3(k BIGINT, c CHAR(3)) USING $format")
          sql(s"CREATE TABLE k5(k BIGINT, c CHAR(5)) USING $format")
          sql("CREATE VIEW vk AS SELECT named_struct('k', k, 'c', c) AS s " +
            "FROM (SELECT k, c FROM k3 UNION ALL SELECT k, c FROM k5)")
          val catalog = spark.sessionState.catalog
          val view = catalog.getTableMetadata(TableIdentifier("vk"))
          val storedSchema = StructType(view.schema.map {
            case field @ StructField("s", StructType(Array(k, c)), _, _) =>
              val metadata = CharVarcharUtils.withRawType(c.metadata, CharType(3))
              field.copy(dataType = StructType(Array(k, c.copy(metadata = metadata))))
            case field => field
          })
          catalog.alterTable(view.copy(schema = storedSchema))
        }
        // The tables are created again with an INT field, which the view casts to BIGINT.
        withTable("k3", "k5") {
          sql(s"CREATE TABLE k3(k INT, c CHAR(3)) USING $format")
          sql(s"CREATE TABLE k5(k INT, c CHAR(5)) USING $format")
          sql("INSERT INTO k3 VALUES (1, 'a')")
          sql("INSERT INTO k5 VALUES (2, 'a')")
          checkAnswer(
            sql("SELECT k FROM (SELECT s.k AS k, s.c AS c FROM vk) WHERE c = 'a'"),
            Seq(Row(1L), Row(2L)))
        }
      }

      // a nullable struct with a NOT NULL field
      withView("vn") {
        sql("CREATE VIEW vn AS SELECT id, IF(id > 0, named_struct('k', 1, 'c', c), NULL) AS s " +
          "FROM (SELECT id, c FROM t3 UNION ALL SELECT id, c FROM t5)")
        val catalog = spark.sessionState.catalog
        val view = catalog.getTableMetadata(TableIdentifier("vn"))
        val storedSchema = StructType(view.schema.map {
          case field @ StructField("s", StructType(Array(k, c)), true, _) if !k.nullable =>
            val metadata = CharVarcharUtils.withRawType(c.metadata, CharType(3))
            field.copy(dataType = StructType(Array(k, c.copy(metadata = metadata))))
          case field => field
        })
        assert(storedSchema != view.schema)
        catalog.alterTable(view.copy(schema = storedSchema))

        checkAnswer(
          sql("SELECT id FROM (SELECT id, s.c AS c FROM vn) WHERE c = 'a'"),
          Seq(Row(1), Row(2)))
      }
    }
  }

  test("SPARK-61972: a view of a union of VARCHAR columns under standard semantics") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTable("v3", "v5") {
        withView("vv") {
          sql(s"CREATE TABLE v3(c VARCHAR(3)) USING $format")
          sql(s"CREATE TABLE v5(c VARCHAR(5)) USING $format")
          sql("INSERT INTO v3 VALUES ('a')")
          sql("INSERT INTO v5 VALUES ('abcde')")
          sql("CREATE VIEW vv AS SELECT c FROM v3 UNION ALL SELECT c FROM v5")
          assert(spark.table("vv").schema.head.dataType === VarcharType(5))
          checkAnswer(spark.table("vv"), Seq(Row("a"), Row("abcde")))
        }
      }
    }
  }

  test("SPARK-61972: char columns of different lengths without read-side padding") {
    withTempPath { dir =>
      withTable("t3", "t5", "tc") {
        sql("SELECT 'a' as c").write.format(format).save(dir.toString)
        sql(s"CREATE TABLE t3 (c CHAR(3)) USING $format LOCATION '$dir'")
        sql(s"CREATE TABLE t5 (c CHAR(5)) USING $format LOCATION '$dir'")
        sql(s"CREATE TABLE tc (c CHAR(5) COLLATE UTF8_BINARY) USING $format LOCATION '$dir'")
        withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
          checkAnswer(sql("SELECT c FROM t3 WHERE c IN (SELECT c FROM t5)"), Row("a"))
          checkAnswer(sql("SELECT c FROM t5 WHERE c IN (SELECT c FROM t3)"), Row("a"))
          checkAnswer(sql("SELECT 1 WHERE 'a' IN (SELECT c FROM t5)"), Row(1))
          checkAnswer(
            sql("SELECT c FROM t3 INTERSECT SELECT c FROM t5"), Row("a" + " ".repeat(4)))
          checkAnswer(sql("SELECT c FROM t3 EXCEPT SELECT c FROM t5"), Nil)
          checkAnswer(
            sql("SELECT c FROM t3 UNION SELECT c FROM t5"), Row("a" + " ".repeat(4)))
          // the default collation given explicitly is the same raw type
          checkAnswer(
            sql("SELECT c FROM t3 UNION ALL SELECT c FROM tc"),
            Seq(Row("a" + " ".repeat(4)), Row("a" + " ".repeat(4))))
        }
      }
    }
  }

  test("SPARK-61972: a union of char columns does not truncate over length values") {
    withTempPath { dir =>
      withTable("e3", "e5") {
        sql("SELECT 'abcdef' as c").write.format(format).save(dir.toString)
        sql(s"CREATE TABLE e3 (c CHAR(3)) USING $format LOCATION '$dir'")
        sql(s"CREATE TABLE e5 (c CHAR(5)) USING $format LOCATION '$dir'")
        // subqueries. A CHAR column compared with an IN subquery is padded as a comparison of
        // two CHAR columns is (SPARK-62939), which truncates over length values.
        checkAnswer(sql("SELECT c FROM e3 WHERE c IN (SELECT c FROM e5)"), Nil)
        checkAnswer(sql("SELECT c FROM e5 WHERE c IN (SELECT c FROM e3)"), Nil)
        checkAnswer(sql("SELECT c FROM e3 WHERE c = (SELECT c FROM e5)"), Row("abcdef"))
        checkAnswer(sql("SELECT 1 WHERE 'abcde' IN (SELECT c FROM e3)"), Nil)
        checkAnswer(sql("SELECT 1 WHERE (SELECT c FROM e3) = 'abcde'"), Nil)
        checkAnswer(sql("SELECT 1 WHERE (SELECT c FROM e3) IN ('abcde')"), Nil)
      }
    }
    withTempPath { dir =>
      withTable("t", "t5") {
        sql("SELECT '123456' as c").write.format(format).save(dir.toString)
        sql(s"CREATE TABLE t (c CHAR(2)) USING $format LOCATION '$dir'")
        sql(s"CREATE TABLE t5 (c CHAR(5)) USING $format")
        sql("INSERT INTO t5 VALUES ('a')")
        checkAnswer(
          sql("SELECT c FROM t UNION ALL SELECT c FROM t5"),
          Seq(Row("123456"), Row("a" + " ".repeat(4))))
      }
    }
  }

  test("SPARK-60243: read-side overflow on pre-existing CHAR/VARCHAR partitions") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      Seq("CHAR", "VARCHAR").foreach { typ =>
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          sql("SELECT 1 AS id, 'abcdef' AS p")
            .write.mode("overwrite").partitionBy("p").format(format).save(path)
          withTable("std_part_oversize") {
            sql(
              s"""CREATE TABLE std_part_oversize (id INT, p $typ(2))
                 |USING $format LOCATION '$path'""".stripMargin)
            assertLengthCheckFailure(
              () => sql("SELECT * FROM std_part_oversize").collect(), limit = 2)
          }
        }
      }
    }
  }

  test("SPARK-58801: standardSemantics scan pads CHAR and errors on oversize") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTempPath { dir =>
        withTable("t") {
          sql("SELECT '12' as col").write.format(format).save(dir.toString)
          sql(s"CREATE TABLE t (col CHAR(3)) using $format LOCATION '$dir'")
          checkAnswer(sql("SELECT * FROM t"), Row("12 "))
        }
      }
      Seq("CHAR", "VARCHAR").foreach { typ =>
        withTempPath { dir =>
          withTable("t") {
            sql("SELECT '123456' as col").write.format(format).save(dir.toString)
            sql(s"CREATE TABLE t (col $typ(2)) using $format LOCATION '$dir'")
            assertLengthCheckFailure(() => sql("SELECT * FROM t").collect(), limit = 2)
          }
        }
      }
      // An oversized value consisting only of trailing blanks is trimmed successfully.
      withTempPath { dir =>
        withTable("t") {
          sql("SELECT '12  ' as col").write.format(format).save(dir.toString)
          sql(s"CREATE TABLE t (col VARCHAR(2)) using $format LOCATION '$dir'")
          checkAnswer(sql("SELECT * FROM t"), Row("12"))
        }
      }
    }
  }

  test("SPARK-58794: EXTERNAL TABLE CHAR/VARCHAR pad, assignment, and oversize") {
    // External file tables use the same store assignment on write and pad +
    // length-check on scan. Hive TRANSFORM uses the same assignment via Project
    // (SPARK-60090); covered in BaseScriptTransformationSuite,
    // SparkScriptTransformationSuite, and HiveScriptTransformationSuite.
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        // Pre-existing short file values: CHAR pads on scan; types stay first-class.
        sql("SELECT 'ab' AS c, 'cd' AS v").write.format(format).save(path)
        withTable("std_ext") {
          sql(
            s"""CREATE EXTERNAL TABLE std_ext (c CHAR(5), v VARCHAR(5))
               |USING $format LOCATION '$path'""".stripMargin)
          assert(spark.table("std_ext").schema.map(_.dataType) ===
            Seq(CharType(5), VarcharType(5)))
          checkAnswer(
            sql("SELECT concat('<', c, '>'), concat('<', v, '>') FROM std_ext"),
            Row("<ab   >", "<cd>"))

          // INSERT into EXTERNAL applies write-side assignment (pad / length).
          sql("INSERT INTO std_ext VALUES ('x', 'yz')")
          checkAnswer(
            sql("SELECT concat('<', c, '>'), concat('<', v, '>') FROM std_ext " +
              "WHERE c LIKE 'x%'"),
            Row("<x    >", "<yz>"))
          assertLengthCheckFailure("INSERT INTO std_ext VALUES ('too-long', 'ok')")
        }
      }
      // Bypass-writer oversize non-blank values fail on scan.
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        sql("SELECT 'abcdef' AS c").write.format(format).save(path)
        withTable("std_ext_oversize") {
          sql(
            s"""CREATE EXTERNAL TABLE std_ext_oversize (c CHAR(3))
               |USING $format LOCATION '$path'""".stripMargin)
          assertLengthCheckFailure(() => sql("SELECT * FROM std_ext_oversize").collect(), limit = 3)
        }
      }
    }
  }

  test("alter table set location w/ fit length values") {
    withTempPath { dir =>
      withTable("t") {
        sql("SELECT '12' as col1, '12' as col2").write.format(format).save(dir.toString)
        sql(s"CREATE TABLE t (col1 char(3), col2 varchar(3)) using $format")
        sql(s"ALTER TABLE t SET LOCATION '$dir'")
        checkAnswer(spark.table("t"), Row("12 ", "12"))
      }
    }
  }

  test("alter table set location w/ over length values") {
    Seq("char", "varchar").foreach { typ =>
      withTempPath { dir =>
        withTable("t") {
          sql("SELECT '123456' as col").write.format(format).save(dir.toString)
          sql(s"CREATE TABLE t (col $typ(2)) using $format")
          sql(s"ALTER TABLE t SET LOCATION '$dir'")
          checkAnswer(spark.table("t"), Row("123456"))
        }
      }
    }
  }

  test("SPARK-34114: should not trim right for read-side length check and char padding") {
    Seq("char", "varchar").foreach { typ =>
      withTempPath { dir =>
        withTable("t") {
          sql("SELECT '12  ' as col").write.format(format).save(dir.toString)
          sql(s"CREATE TABLE t (col $typ(2)) using $format LOCATION '$dir'")
          checkAnswer(spark.table("t"), Row("12  "))
        }
      }
    }
  }

  test("SPARK-40697: read-side char padding should only be applied if necessary") {
    withTable("t") {
      sql(
        s"""
          |CREATE TABLE t (
          |  c1 CHAR(5),
          |  c2 STRUCT<i VARCHAR(5)>,
          |  c3 ARRAY<VARCHAR(5)>,
          |  c4 MAP<INT, VARCHAR(5)>
          |) USING $format
          |""".stripMargin)
      spark.read.table("t").queryExecution.analyzed.foreach {
        case Project(projectList, _) =>
          assert(projectList.length == 4)
          assert(projectList.drop(1).forall(_.isInstanceOf[Attribute]))
        case _ =>
      }
    }
  }

  test("char/varchar type values length check: partitioned columns of other types") {
    val tableName = "t"
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName(i STRING, c $typ) USING $format PARTITIONED BY (c)")
        Seq(1, 10, 100, 1000, 10000).foreach { v =>
          sql(s"INSERT OVERWRITE $tableName VALUES ('1', $v)")
          checkPlainResult(spark.table(tableName), typ, v.toString)
          sql(s"ALTER TABLE $tableName DROP PARTITION(c=$v)")
          checkAnswer(spark.table(tableName), Nil)
        }
        assertLengthCheckFailure(s"INSERT OVERWRITE $tableName VALUES ('1', 100000)")
        assertLengthCheckFailure("ALTER TABLE t DROP PARTITION(c=100000)")
      }
    }
  }

  test("SPARK-48498: always do char padding in predicates") {
    import testImplicits._
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
      withTempPath { dir =>
        withTable("t1", "t2") {
          Seq(
            "12" -> "12",
            "12" -> "12 ",
            "12 " -> "12",
            "12 " -> "12 "
          ).toDF("c1", "c2").write.format(format).save(dir.toString)

          sql(s"CREATE TABLE t1 (c1 CHAR(3), c2 STRING) USING $format LOCATION '$dir'")
          // Comparing CHAR column with STRING column directly compares the stored value.
          checkAnswer(
            sql("SELECT c1 = c2 FROM t1"),
            Seq(Row(true), Row(false), Row(false), Row(true))
          )
          checkAnswer(
            sql("SELECT c1 IN (c2) FROM t1"),
            Seq(Row(true), Row(false), Row(false), Row(true))
          )
          // No matter the CHAR type value is padded or not in the storage, we should always pad it
          // before comparison with STRING literals.
          checkAnswer(
            sql("SELECT c1 = '12', c1 = '12 ', c1 = '12  ' FROM t1 WHERE c2 = '12'"),
            Seq(Row(true, true, true), Row(true, true, true))
          )
          checkAnswer(
            sql("SELECT c1 IN ('12'), c1 IN ('12 '), c1 IN ('12  ') FROM t1 WHERE c2 = '12'"),
            Seq(Row(true, true, true), Row(true, true, true))
          )

          sql(s"CREATE TABLE t2 (c1 CHAR(3), c2 CHAR(5)) USING $format LOCATION '$dir'")
          // Comparing CHAR column with CHAR column compares the padded values.
          checkAnswer(
            sql("SELECT c1 = c2, c2 = c1 FROM t2"),
            Seq(Row(true, true), Row(true, true), Row(true, true), Row(true, true))
          )
          checkAnswer(
            sql("SELECT c1 IN (c2), c2 IN (c1) FROM t2"),
            Seq(Row(true, true), Row(true, true), Row(true, true), Row(true, true))
          )
        }
      }
    }
  }

  test("SPARK-62573: UNION of VARCHAR columns: views, files, collations and other modes") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withTable("t3", "t10", "t10_bin", "t3_lcase", "t10_lcase", "tx", "ty", "tn3", "tn10") {
        withView("v_union") {
          sql(s"CREATE TABLE t3 (v VARCHAR(3)) USING $format")
          sql(s"CREATE TABLE t10 (v VARCHAR(10)) USING $format")
          sql(s"CREATE TABLE t10_bin (v VARCHAR(10) COLLATE UTF8_BINARY) USING $format")
          sql(s"CREATE TABLE t3_lcase (v VARCHAR(3) COLLATE UTF8_LCASE) USING $format")
          sql(s"CREATE TABLE t10_lcase (v VARCHAR(10) COLLATE UTF8_LCASE) USING $format")
          sql(s"CREATE TABLE tx (s STRUCT<x: VARCHAR(3)>) USING $format")
          sql(s"CREATE TABLE ty (s STRUCT<y: VARCHAR(10)>) USING $format")
          sql(s"CREATE TABLE tn3 (s STRUCT<ts: TIMESTAMP, v: VARCHAR(3)>) USING $format")
          sql(s"CREATE TABLE tn10 (s STRUCT<ts: TIMESTAMP, v: VARCHAR(10)>) USING $format")
          sql("INSERT INTO t3 VALUES ('xy')")
          sql("INSERT INTO t10 VALUES ('abcdefgh')")

          def declared(df: DataFrame): Option[String] =
            CharVarcharUtils.getRawTypeString(df.schema.head.metadata)
          def declaredSql(query: String): Option[String] = declared(sql(query))

          // A view created from the union stores the widest length, without the union's internal
          // metadata.
          sql("CREATE VIEW v_union AS SELECT v FROM t3 UNION ALL SELECT v FROM t10")
          val viewSchema = spark.sessionState.catalog
            .getTableRawMetadata(TableIdentifier("v_union")).schema
          assert(viewSchema.head.dataType === VarcharType(10))
          assert(!hasUnionMergeMetadata(viewSchema))
          checkAnswer(sql("SELECT v FROM v_union"), Seq(Row("xy"), Row("abcdefgh")))

          // A file written from the union does not store the union's internal metadata.
          withTempPath { dir =>
            sql("SELECT v FROM t3 UNION ALL SELECT v FROM t10").write.parquet(dir.getCanonicalPath)
            assert(!hasUnionMergeMetadata(spark.read.parquet(dir.getCanonicalPath).schema))
          }

          // The union keeps the first SELECT's form of the same effective collation.
          assert(declaredSql("SELECT v FROM t3 UNION ALL SELECT v FROM t10_bin") ===
            Some("varchar(10)"))
          assert(declaredSql("SELECT v FROM t10_bin UNION ALL SELECT v FROM t3") ===
            Some("varchar(10) collate UTF8_BINARY"))
          assert(declaredSql("SELECT v FROM t3_lcase UNION ALL SELECT v FROM t10_lcase") ===
            Some("varchar(10) collate UTF8_LCASE"))

          // Struct fields are paired by position and keep the first SELECT's names.
          assert(declaredSql("SELECT s FROM tx UNION ALL SELECT s FROM ty") ===
            Some("struct<x:varchar(10)>"))

          // The parser reads a bare TIMESTAMP as TIMESTAMP_NTZ under this setting, so the union
          // keeps the first SELECT's declared type rather than declare a different timestamp type.
          withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_NTZ") {
            assert(declaredSql("SELECT s FROM tn3 UNION ALL SELECT s FROM tn10") ===
              Some("struct<ts:timestamp,v:varchar(3)>"))
          }

          // The legacy configuration keeps the first SELECT's length.
          withSQLConf(SQLConf.LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH.key -> "true") {
            val df = sql("SELECT v FROM t3 UNION ALL SELECT v FROM t10")
            assert(declared(df) === Some("varchar(3)"))
            assert(!hasUnionMergeMetadata(df.schema))
          }

          // A declared-type string that does not parse, such as a struct field name that
          // catalogString leaves unquoted, keeps the first child's declared type.
          def attr(declared: String): AttributeReference = AttributeReference(
            "s", new StructType().add("a.b", StringType), nullable = true,
            new MetadataBuilder()
              .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, declared)
              .build())()
          val merged = Union.mergeChildOutputs(
            Seq(Seq(attr("struct<a.b:varchar(3)>")), Seq(attr("struct<a.b:varchar(10)>"))))
          assert(CharVarcharUtils.getRawTypeString(merged.head.metadata) ===
            Some("struct<a.b:varchar(3)>"))
        }
      }
    }
  }

  test("SPARK-62573: the union keys are stored neither in nested fields nor by ALTER VIEW") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      def hasUnionKeys(dt: DataType): Boolean = dt match {
        case s: StructType => hasUnionMergeMetadata(s) || s.exists(f => hasUnionKeys(f.dataType))
        case a: ArrayType => hasUnionKeys(a.elementType)
        case m: MapType => hasUnionKeys(m.keyType) || hasUnionKeys(m.valueType)
        case _ => false
      }
      withTable("t3", "t10", "y", "z", "yw") {
        withView("v_union") {
          sql(s"CREATE TABLE t3 (v VARCHAR(3)) USING $format")
          sql(s"CREATE TABLE t10 (v VARCHAR(10)) USING $format")
          sql("INSERT INTO t3 VALUES ('xy')")
          sql("INSERT INTO t10 VALUES ('abcdefgh')")
          def location(table: String): String = spark.sessionState.catalog
            .getTableMetadata(TableIdentifier(table)).location.toString

          // named_struct copies the metadata of the union's column into its field.
          sql(s"CREATE TABLE y USING $format AS SELECT named_struct('v', v) AS s " +
            "FROM (SELECT v FROM t3 UNION ALL SELECT NULL)")
          assert(!hasUnionKeys(storedSchema("y")))
          assert(!hasUnionKeys(spark.read.format(format).load(location("y")).schema))
          // So a union over the field widens, and a table created from it holds its own rows.
          sql(s"CREATE TABLE z USING $format AS SELECT s.v AS v FROM y UNION ALL SELECT v FROM t10")
          assert(CharVarcharUtils.getRawTypeString(spark.table("z").schema("v").metadata) ===
            Some("varchar(10)"))
          sql("INSERT INTO z SELECT v FROM z")
          assert(spark.table("z").count() === 6)

          sql(s"CREATE TABLE yw USING $format AS SELECT named_struct('v', v) AS s, " +
            "array(named_struct('v', v)) AS a, map('k', named_struct('v', v)) AS m " +
            "FROM (SELECT v FROM t3 UNION ALL SELECT v FROM t10)")
          assert(!hasUnionKeys(storedSchema("yw")))
          assert(!hasUnionKeys(spark.read.format(format).load(location("yw")).schema))
          // The nested fields keep their declared types.
          assert(spark.table("yw").schema("s").dataType.asInstanceOf[StructType]("v").metadata
            .getString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY) === "varchar(10)")

          sql("CREATE VIEW v_union AS SELECT v FROM t3")
          sql("CREATE OR REPLACE VIEW v_union AS SELECT named_struct('v', v) AS s, " +
            "array(named_struct('v', v)) AS a FROM (SELECT v FROM t3 UNION ALL SELECT v FROM t10)")
          assert(!hasUnionKeys(spark.sessionState.catalog
            .getTableRawMetadata(TableIdentifier("v_union")).schema))
          sql("ALTER VIEW v_union AS SELECT v FROM t3 UNION ALL SELECT v FROM t10")
          val viewSchema = spark.sessionState.catalog
            .getTableRawMetadata(TableIdentifier("v_union")).schema
          assert(viewSchema.head.dataType === VarcharType(10))
          assert(!hasUnionMergeMetadata(viewSchema))
        }
      }
    }
  }

  // A file source test, because the single-pass analyzer does not resolve Data Source V2 tables.
  test("char type comparison: unaliased subquery whose correlated IN list is split") {
    withTable("n1", "n2", "st", "stb") {
      sql(s"CREATE TABLE n1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE n2(c5 CHAR(5), s STRING) USING $format")
      sql(s"CREATE TABLE st(c STRUCT<f: CHAR(2)>, c5 STRUCT<f: CHAR(5)>, s STRUCT<f: STRING>) " +
        s"USING $format")
      sql(s"CREATE TABLE stb(c STRUCT<f: CHAR(2)>) USING $format")
      sql("INSERT INTO n1 VALUES ('a')")
      sql("INSERT INTO n2 VALUES ('a', 'a')")
      sql("INSERT INTO st VALUES (struct('a'), struct('a'), struct('a'))")
      sql("INSERT INTO stb SELECT named_struct('f', 'a')")
      // An unaliased subquery is named after its outer references, which are collected before
      // the comparisons of the subquery are padded, so the subqueries keep their names, whether
      // the IN is split or not.
      val condition = "n1.c IN (n2.c5, n2.s)"
      val unaliased = s"SELECT EXISTS (SELECT 1 FROM n2 WHERE $condition), " +
        s"(SELECT count(*) FROM n2 WHERE $condition), (SELECT $condition FROM n2) FROM n1"
      val n1 = spark.createDataFrame(spark.table("n1").collectAsList(), spark.table("n1").schema)
      val unaliasedColumn = functions.expr("EXISTS (SELECT 1 FROM n2 WHERE c IN (n2.c5, n2.s))")
      Seq(
        "false" -> (Seq("exists(c)", "scalarsubquery(c)", "scalarsubquery(c)"), Row(true, 1, true)),
        "true" -> (Seq("exists(c)", "scalarsubquery(c)", "scalarsubquery(c)"), Row(false, 0, false))
      ).foreach { case (legacy, (names, row)) =>
        withSQLConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST.key -> legacy) {
          // The single-pass analyzer names the columns as the fixed-point analyzer does, without
          // falling back to it.
          Seq("false", "true").foreach { singlePass =>
            withSQLConf(
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
              val df = sql(unaliased)
              assert(df.columns.toSeq === names, s"legacy=$legacy, singlePass=$singlePass")
              assert(df.collect().toSeq === Seq(row))
              // An unaliased column of a DataFrame is named after its SQL too.
              assert(n1.select(unaliasedColumn).columns.toSeq === names.take(1))
            }
          }
        }
      }

      // Both analyzers name the columns and return the rows the same way for nested subqueries
      // too. In `nested`, the IN of the inner EXISTS, whose value is the middle `m.c`, is split.
      val nested = "SELECT EXISTS (SELECT 1 FROM n1 AS m WHERE m.c = n1.c AND " +
        "EXISTS (SELECT 1 FROM n2 WHERE m.c IN (n2.c5, n2.s))) FROM n1"
      // An uncorrelated comparison in a correlated subquery, and an uncorrelated subquery.
      val uncorrelated = s"SELECT EXISTS (SELECT 1 FROM n2 WHERE $condition AND n2.c5 = 'a'), " +
        "(SELECT count(*) FROM n2, n1 AS x WHERE x.c = n2.c5) FROM n1"
      Seq(
        nested -> (Seq("exists(c)"), Row(true)),
        uncorrelated -> (Seq("exists(c)", "scalarsubquery()"), Row(true, 1))
      ).foreach { case (query, (names, row)) =>
        Seq("false", "true").foreach { singlePass =>
          withSQLConf(
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
              SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
            val df = sql(query)
            assert(df.columns.toSeq === names, s"$query, singlePass=$singlePass")
            assert(df.collect().toSeq === Seq(row), s"$query, singlePass=$singlePass")
          }
        }
      }

      val mixedWithLiteral =
        "SELECT c FROM n1 WHERE EXISTS (SELECT 1 FROM n2 WHERE n1.c IN (n2.c5, 'a', n2.s))"
      // The padding of a struct refers to it once per field and in its NULL check, also when it is
      // an outer reference.
      val structQueries = Seq(
        "SELECT 1 FROM st WHERE EXISTS (SELECT 1 FROM st AS st2 WHERE st.c = st2.c5)",
        "SELECT 1 FROM st WHERE EXISTS (SELECT 1 FROM st AS st2 WHERE st.c IN (st2.c5, st2.s))")
      val splitLateral = s"SELECT * FROM n1, LATERAL (SELECT 1 FROM n2 WHERE $condition)"
      val dualRunQueries =
        Seq(unaliased, nested, uncorrelated, mixedWithLiteral, splitLateral) ++ structQueries
      // The single-pass analyzer pads the correlated comparisons the same way: the dual run
      // fails if the plans of the two analyzers differ.
      def checkInDualRun(queries: Seq[String]): Unit = withSQLConf(
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
          SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
        queries.foreach { query =>
          val parsed = spark.sessionState.sqlParser.parsePlan(query)
          val unsupportedReason = new ResolverGuard(spark.sessionState.catalogManager)
            .apply(parsed).planUnsupportedReason
          assert(unsupportedReason.isEmpty, s"$query: $unsupportedReason")
          sql(query).collect()
        }
      }
      checkInDualRun(dualRunQueries)
      // The dual run returns the plan of the fixed-point analyzer without comparing the plans if
      // the single-pass analyzer does not support a query, so the queries that the dual run alone
      // runs above also run in the single-pass analyzer alone.
      checkAnswerInEachAnalyzer(mixedWithLiteral, Row("a "))
      checkAnswerInEachAnalyzer(splitLateral, Row("a ", 1))
      structQueries.foreach(checkAnswerInEachAnalyzer(_, Row(1)))

      // With the read-side padding off, a correlated comparison of CHAR columns of the same
      // length is padded too, as is one of two struct columns of the same type. Both analyzers
      // name the subqueries after their unpadded comparisons, also of two reads of a table, of
      // two tables and in a LATERAL subquery.
      val self = "SELECT EXISTS (SELECT 1 FROM st AS st2 WHERE st.c = st2.c) FROM st"
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        checkAnswerInEachAnalyzer(self, Row(true), Seq("exists(c)"))
      }
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
        val lateral = "SELECT EXISTS (SELECT 1 FROM st AS st2 WHERE l.c = st2.c) " +
          "FROM %s AS x, LATERAL (SELECT c FROM st) AS l"
        Seq(
          self -> (Seq("exists(c)"), Row(true)),
          "SELECT EXISTS (SELECT 1 FROM st AS st2 WHERE st2.c = st.c) FROM st" ->
            (Seq("exists(c)"), Row(true)),
          "SELECT (SELECT count(*) FROM st AS st2 WHERE st.c = st2.c) FROM st" ->
            (Seq("scalarsubquery(c)"), Row(1)),
          "SELECT EXISTS (SELECT 1 FROM stb WHERE st.c IN (SELECT st2.c FROM st AS st2)) FROM st" ->
            (Seq("exists(c)"), Row(true)),
          lateral.format("st") -> (Seq("exists(c)"), Row(true)),
          lateral.format("stb") -> (Seq("exists(c)"), Row(true)),
          "SELECT EXISTS (SELECT 1 FROM stb WHERE st.c = stb.c) FROM st" ->
            (Seq("exists(c)"), Row(true)),
          "SELECT 1 FROM st WHERE EXISTS (SELECT 1 FROM stb WHERE st.c = stb.c)" ->
            (Seq("1"), Row(1)),
          "SELECT one FROM st, LATERAL (SELECT 1 AS one FROM st AS st2 WHERE st.c = st2.c)" ->
            (Seq("one"), Row(1))
        ).foreach { case (query, (names, row)) =>
          checkAnswerInEachAnalyzer(query, row, names)
        }
        checkAnswerInEachAnalyzer(
          "SELECT EXISTS (SELECT 1 FROM st AS st2 WHERE st.c IN (st2.c, st2.s)) FROM st",
          Row(true), Seq("exists(c)"))
        structQueries.foreach(checkAnswerInEachAnalyzer(_, Row(1)))
        checkAnswerInEachAnalyzer(unaliased, Row(true, 1, true),
          Seq("exists(c)", "scalarsubquery(c)", "scalarsubquery(c)"))
        checkAnswerInEachAnalyzer(nested, Row(true), Seq("exists(c)"))
        checkAnswerInEachAnalyzer(
          uncorrelated, Row(true, 1), Seq("exists(c)", "scalarsubquery()"))
        checkAnswerInEachAnalyzer(mixedWithLiteral, Row("a "))
        checkAnswerInEachAnalyzer(splitLateral, Row("a ", 1))
        checkInDualRun(dualRunQueries)
      }

      // With CHAR and VARCHAR read as STRING, neither analyzer pads or splits the IN. This runs
      // last: the dual run of `unaliased` reports a plan mismatch after it.
      withSQLConf(
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        checkAnswerInEachAnalyzer(
          s"SELECT EXISTS (SELECT 1 FROM n2 WHERE $condition) FROM n1",
          Row(false),
          Seq("exists(c)"))
      }
    }
  }

  test("char type comparison: correlated padding of CHAR and array columns") {
    withTable("n1", "n3", "ar", "arb", "t1", "t2", "t3") {
      sql(s"CREATE TABLE n1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE n3(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE ar(a ARRAY<CHAR(2)>) USING $format")
      sql(s"CREATE TABLE arb(a ARRAY<CHAR(2)>) USING $format")
      Seq("t1", "t2", "t3").foreach(t => sql(s"CREATE TABLE $t(k INT, c CHAR(5)) USING $format"))
      sql("INSERT INTO n1 VALUES ('a')")
      sql("INSERT INTO n3 VALUES ('a')")
      sql("INSERT INTO ar VALUES (array('a'))")
      sql("INSERT INTO arb VALUES (array('a'))")
      Seq("t1", "t2", "t3").foreach(t => sql(s"INSERT INTO $t VALUES (1, 'a')"))
      def check(query: String, row: Row, names: Seq[String]): Unit = {
        // Check that the single-pass analyzer pads a comparison: without the padding, the other
        // checks pass too.
        withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          val analyzed = sql(query).queryExecution.analyzed
          val padded = analyzed.collectWithSubqueries {
            case p if p.expressions.exists(_.exists(_.isInstanceOf[StringRPad])) => p
          }
          assert(padded.nonEmpty, s"$query is not padded:\n$analyzed")
        }
        checkAnswerInEachAnalyzer(query, row, names)
      }
      // With the read-side padding off, a correlated comparison of two columns of the same CHAR
      // type is padded too, also for another read of the same table.
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
        Seq(
          "SELECT c FROM n1 WHERE EXISTS (SELECT 1 FROM n3 WHERE n3.c = n1.c)" ->
            (Seq("c"), Row("a ")),
          "SELECT EXISTS (SELECT 1 FROM n1 AS m WHERE m.c = n1.c) FROM n1" ->
            (Seq("exists(c)"), Row(true)),
          "SELECT EXISTS (SELECT 1 FROM n3 WHERE n1.c IN (SELECT m.c FROM n1 AS m)) FROM n1" ->
            (Seq("exists(c)"), Row(true)),
          "SELECT EXISTS (SELECT 1 FROM arb WHERE arb.a = ar.a) FROM ar" ->
            (Seq("exists(a)"), Row(true)),
          // An IN subquery whose list query alone refers to the table of the EXISTS.
          "SELECT EXISTS (SELECT 1 FROM t2 WHERE t2.c IN " +
            "(SELECT t3.c FROM t3 WHERE t3.k = t2.k)) FROM t1" -> (Seq("exists()"), Row(true))
        ).foreach { case (query, (names, row)) => check(query, row, names) }
      }
      // Such an IN subquery over columns of different types, with the read-side padding on.
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        check(
          "SELECT EXISTS (SELECT 1 FROM t2 WHERE t2.c IN (SELECT n3.c FROM n3 WHERE t2.k = 1)) " +
            "FROM t1",
          Row(true),
          Seq("exists()"))
      }
    }
  }

  test("char type comparison: padding keeps the outer references of a subquery") {
    withTable("n1", "n2", "st") {
      sql(s"CREATE TABLE n1(c CHAR(2), d STRING) USING $format")
      sql(s"CREATE TABLE n2(c5 CHAR(5), s STRING) USING $format")
      sql(s"CREATE TABLE st(c STRUCT<f: CHAR(2)>, c5 STRUCT<f: CHAR(5)>) USING $format")
      sql("INSERT INTO n1 VALUES ('a', 'x')")
      sql("INSERT INTO n2 VALUES ('a', 'a')")
      sql("INSERT INTO st VALUES (struct('a'), struct('a'))")
      // An unaliased subquery is named after its outer references in order. They keep their order
      // when the split IN also holds another outer column, and an outer column that the IN holds
      // twice is named twice.
      checkAnswerInEachAnalyzer(
        "SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c IN (n2.c5, n2.s, n1.d)) FROM n1",
        Row(true),
        Seq("exists(c, d)"))
      checkAnswerInEachAnalyzer(
        "SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c IN (n2.c5, n2.s, n1.c)) FROM n1",
        Row(true),
        Seq("exists(c, c)"))
      // The padded equality of a struct that is an outer reference is still an equality. Without
      // the decorrelation framework, the analyzer accepts a correlated predicate below an
      // aggregate only if it is such an equality.
      withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> "false") {
        checkAnswerInEachAnalyzer(
          "SELECT (SELECT count(*) FROM st AS st2 WHERE st.c = st2.c5) FROM st",
          Row(1),
          Seq("scalarsubquery(c)"))
      }
    }
  }

  test("char type comparison: correlated IN list with a subquery that returns a constant") {
    withTable("n1", "n2") {
      sql(s"CREATE TABLE n1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE n2(c5 CHAR(5), s STRING) USING $format")
      sql("INSERT INTO n1 VALUES ('a')")
      sql("INSERT INTO n2 VALUES ('a', 'a')")
      // A list that mixes a subquery that returns a constant string with a STRING column is
      // split, and the unaliased subquery keeps its name. The legacy config keeps the list unsplit
      // and unpadded.
      val mixed = "SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c IN ((SELECT 'a'), n2.s)) FROM n1"
      Seq(
        "false" -> (Seq("exists(c)"), Row(true)),
        "true" -> (Seq("exists(c)"), Row(false))
      ).foreach { case (legacy, (names, row)) =>
        withSQLConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST.key -> legacy) {
          checkAnswerInEachAnalyzer(mixed, row, names)
        }
      }
      // A constant subquery can read a CTE defined outside of the subquery that holds the IN.
      checkAnswerInEachAnalyzer(
        "WITH k AS (SELECT 'a' AS v) " +
          "SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c IN ((SELECT v FROM k), n2.s)) FROM n1",
        Row(true),
        Seq("exists(c)"))
      // Both analyzers pad the comparisons of a subquery in the pass over the whole query, which
      // finds such a CTE. So they pad a list that mixes a string literal with such a constant
      // subquery as one IN, and build the same plan, which the dual run checks. The value matches
      // the CTE only when it is padded to the length of the CTE's value.
      checkAnswerInEachAnalyzer(
        "WITH k AS (SELECT 'a  ' AS v) " +
          "SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c IN ((SELECT v FROM k), 'b')) FROM n1",
        Row(true),
        Seq("exists(c)"))
      // A constant subquery compared with an outer CHAR column is padded like a string literal.
      checkAnswerInEachAnalyzer(
        "SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c = (SELECT 'a  ')) FROM n1",
        Row(true),
        Seq("exists(c)"))
    }
  }

  test("char type comparison: mixed IN list config with struct and array values") {
    withTable("st", "ar") {
      sql(s"CREATE TABLE st(c STRUCT<f: CHAR(2)>, c5 STRUCT<f: CHAR(5)>, s STRUCT<f: STRING>) " +
        s"USING $format")
      sql(s"CREATE TABLE ar(a ARRAY<CHAR(2)>, a5 ARRAY<CHAR(5)>, s ARRAY<STRING>) USING $format")
      sql("INSERT INTO st VALUES (struct('a'), struct('a'), struct('a'))")
      sql("INSERT INTO ar VALUES (array('a'), array('a'), array('a'))")
      val structValue =
        "SELECT EXISTS (SELECT 1 FROM st AS st2 WHERE st.c IN (st2.c5, st2.s)) FROM st"
      val arrayValue =
        "SELECT EXISTS (SELECT 1 FROM ar AS ar2 WHERE ar.a IN (ar2.a5, ar2.s)) FROM ar"
      // Without the config, the IN is split, so the value is padded for `c5` and matches it. The
      // config keeps the IN as it is, which matches no element.
      Seq(
        "false" -> Seq(
          structValue -> (Seq("exists(c)"), Row(true)),
          arrayValue -> (Seq("exists(a)"), Row(true))),
        "true" -> Seq(
          structValue -> (Seq("exists(c)"), Row(false)),
          arrayValue -> (Seq("exists(a)"), Row(false)))
      ).foreach { case (legacy, queries) =>
        withSQLConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST.key -> legacy) {
          queries.foreach { case (query, (names, row)) =>
            checkAnswerInEachAnalyzer(query, row, names)
          }
        }
      }
    }
  }

  /**
   * Checks the answer of a query in the fixed-point analyzer, in the single-pass analyzer alone
   * and tentatively, and in dual run, which fails if the plans of the two analyzers differ. The
   * single-pass analyzer alone runs before the others: it fails rather than fall back to the
   * fixed-point analyzer, so the other modes run it too. If `expectedColumns` is not empty, it
   * also checks the column names of the query in each of them.
   */
  private def checkAnswerInEachAnalyzer(
      query: String,
      expected: Row,
      expectedColumns: Seq[String] = Nil): Unit = {
    Seq(
      "single-pass" -> Seq(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false"),
      "tentative" -> Seq(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false"),
      "dual run" -> Seq(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0"),
      "fixed-point" -> Seq(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false")
    ).foreach { case (analyzer, analyzerConf) =>
      withSQLConf(analyzerConf: _*) {
        val df = sql(query)
        if (expectedColumns.nonEmpty) {
          assert(df.columns.toSeq === expectedColumns, s"$query in $analyzer")
        }
        // Not `checkAnswer`, whose plans the single-pass analyzer does not resolve.
        assert(df.collect().toSeq === Seq(expected), s"$query in $analyzer")
      }
    }
  }

  // When the query reads only the view, as here, both analyzers pad the subqueries of the view
  // body with the value of spark.sql.legacy.noCharPaddingInMixedInList stored in the view, unless
  // the session that reads it sets the config.
  test("char type comparison: subqueries of a view keep its mixed IN list config") {
    withTable("n1", "n2") {
      sql(s"CREATE TABLE n1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE n2(c5 CHAR(5), s STRING) USING $format")
      sql("INSERT INTO n1 VALUES ('a')")
      sql("INSERT INTO n2 VALUES ('a', 'a')")
      val legacyKey = SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST.key
      withView("v") {
        withSQLConf(legacyKey -> "true") {
          sql("CREATE VIEW v AS SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c IN (n2.c5, n2.s)) " +
            "AS e FROM n1")
        }
        // A view follows the value of the session only if the session sets it.
        assert(!spark.sessionState.conf.contains(legacyKey))
        // The IN is not split, as with the config set to true.
        checkAnswerInEachAnalyzer("SELECT e FROM v", Row(false))
        withSQLConf(legacyKey -> "false") {
          // The IN is split, as the session sets the config to false.
          checkAnswerInEachAnalyzer("SELECT e FROM v", Row(true))
        }
      }
    }
  }

  test("char type comparison: subqueries of a view keep its read-side padding config") {
    withTable("n1", "n2") {
      sql(s"CREATE TABLE n1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE n2(c2 CHAR(2)) USING $format")
      sql("INSERT INTO n1 VALUES ('a')")
      sql("INSERT INTO n2 VALUES ('a')")
      withView("v") {
        withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
          sql("CREATE VIEW v AS SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c = n2.c2) AS e FROM n1")
        }
        withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
          checkAnswerInEachAnalyzer("SELECT e FROM v", Row(true))
        }
      }
    }
  }

  test("char type comparison: split IN lists in the EXISTS and LATERAL subqueries of a view") {
    withTable("n1", "n2") {
      sql(s"CREATE TABLE n1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE n2(c5 CHAR(5), s STRING) USING $format")
      sql("INSERT INTO n1 VALUES ('a')")
      sql("INSERT INTO n2 VALUES ('a', 'a')")
      withView("v") {
        val condition = "n1.c IN (n2.c5, n2.s)"
        sql(s"CREATE VIEW v AS SELECT EXISTS (SELECT 1 FROM n2 WHERE $condition) AS e, x.k " +
          s"FROM n1, LATERAL (SELECT 1 AS k FROM n2 WHERE $condition) x")
        // The IN is split, so the EXISTS and the LATERAL subquery each match a row.
        checkAnswerInEachAnalyzer("SELECT e, k FROM v", Row(true, 1))
      }
    }
  }

  test("char type comparison: a view read in a subquery pads the comparisons of its body") {
    withTable("n1", "n2") {
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        sql(s"CREATE TABLE n1(c CHAR(2)) USING $format")
        sql(s"CREATE TABLE n2(x INT) USING $format")
        sql("INSERT INTO n1 VALUES ('a')")
        sql("INSERT INTO n2 VALUES (1)")
        withView("v") {
          // The comparison matches only when 'a' is padded to the length of `c`. Both analyzers
          // leave the comparisons of a subquery to the analysis of the whole query, which skips
          // the view body, as it is marked analyzed once it is resolved. So the view body must be
          // padded when it is resolved, also when it is read in a subquery.
          sql("CREATE VIEW v AS SELECT c FROM n1 WHERE c = 'a'")
          Seq(
            "SELECT x FROM n2 WHERE EXISTS (SELECT 1 FROM v)",
            "SELECT (SELECT count(*) FROM v) FROM n2"
          ).foreach { query =>
            withSQLConf(
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
              val analyzed = sql(query).queryExecution.analyzed
              assert(analyzed.collect { case view: View => view }.isEmpty &&
                analyzed.collectWithSubqueries { case view: View => view }.nonEmpty,
                s"$query does not read the view in a subquery alone:\n$analyzed")
            }
            checkAnswerInEachAnalyzer(query, Row(1))
          }
        }
      }
    }
  }

  test("char type comparison: subqueries of the query of a V1 CTAS and of a directory insert") {
    withTable("n1", "n2") {
      sql(s"CREATE TABLE n1(c CHAR(2)) USING $format")
      sql(s"CREATE TABLE n2(c5 CHAR(5), s STRING) USING $format")
      sql("INSERT INTO n1 VALUES ('a')")
      sql("INSERT INTO n2 VALUES ('a', 'a')")
      val query = "SELECT EXISTS (SELECT 1 FROM n2 WHERE n1.c IN (n2.c5, n2.s)) AS e FROM n1"
      val ctas = s"CREATE TABLE r USING $format AS $query"
      def insertDir(dir: File): String =
        s"INSERT OVERWRITE DIRECTORY '${dir.toURI}' USING $format $query"
      // These commands hold their query as an inner child, which is padded, its subqueries
      // included, when the command runs and analyzes the query again. The split IN matches only
      // when it is padded; the legacy config keeps it unsplit and unpadded.
      Seq("false" -> true, "true" -> false).foreach { case (legacy, expected) =>
        withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
            SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
            SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST.key -> legacy) {
          withTable("r") {
            val analyzed = spark.sessionState.executePlan(
              spark.sessionState.sqlParser.parsePlan(ctas)).analyzed
            assert(analyzed.isInstanceOf[CreateDataSourceTableAsSelectCommand], analyzed)
            sql(ctas)
            checkAnswer(spark.table("r"), Row(expected))
          }
          withTempPath { dir =>
            val analyzed = spark.sessionState.executePlan(
              spark.sessionState.sqlParser.parsePlan(insertDir(dir))).analyzed
            assert(analyzed.isInstanceOf[InsertIntoDataSourceDirCommand], analyzed)
            sql(insertDir(dir))
            checkAnswer(spark.read.format(format).load(dir.getCanonicalPath), Row(expected))
          }
        }
      }
    }
  }
}

/**
 * Runs the file source tests with the scan that normalizes the CHAR and VARCHAR values it
 * returns, see spark.sql.charVarchar.readSideInScan.enabled.
 */
@SlowSQLTest
class FileSourceCharVarcharScanTestSuite extends FileSourceCharVarcharTestSuite {
  override protected def sparkConf: SparkConf = {
    super.sparkConf.set(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key, "true")
  }
}

@DataSourceV2Test
class DSV2CharVarcharTestSuite extends CharVarcharTestSuite
  with SharedSparkSession {
  override def format: String = "foo"
  protected override def sparkConf = {
    super.sparkConf
      .set("spark.sql.catalog.testcat", classOf[InMemoryPartitionTableCatalog].getName)
      .set(SQLConf.DEFAULT_CATALOG.key, "testcat")
  }

  test("SPARK-62940: a DSv2 table cached under other CHAR/VARCHAR typing is read with the " +
    "current types") {
    val cacheConfs = charAsString :+ (SQLConf.READ_SIDE_CHAR_PADDING.key -> "false")
    withTable("t", "fresh") {
      withSQLConf(cacheConfs: _*) {
        Seq("t", "fresh").foreach { name =>
          sql(s"CREATE TABLE $name(id INT, c CHAR(5)) USING $format")
          sql(s"INSERT INTO $name VALUES (1, 'ab'), (2, 'abcde')")
        }
        sql("CACHE TABLE t")
        assert(readsCachedData("SELECT * FROM t"))
      }
      val queries = Seq(
        "SELECT c FROM %s",
        "SELECT id FROM %s WHERE c = 'ab'",
        "SELECT c FROM %s UNION ALL SELECT CAST('x' AS CHAR(7))")
      val readConfs = Seq(
        preserveCharType,
        standardSemantics,
        standardSemantics :+ (SQLConf.READ_SIDE_CHAR_PADDING.key -> "false"))
      for (confs <- readConfs; query <- queries) {
        withSQLConf(confs: _*) {
          // A copy of the table that was never cached gives the result of a fresh read.
          assert(readOutcome(query.format("t")) === readOutcome(query.format("fresh")),
            (confs, query))
        }
      }
      withSQLConf(preserveCharType: _*) {
        assert(sql("SELECT c FROM t").schema.map(_.dataType) === Seq(CharType(5)))
      }
      // Under unchanged configs, the read still uses the cached data.
      withSQLConf(cacheConfs: _*) {
        assert(readsCachedData("SELECT * FROM t"))
      }
    }
  }

  test("SPARK-62940: a DSv2 table whose catalog schema keeps CHAR as STRING, cached with CACHE " +
    "TABLE under other CHAR/VARCHAR typing, reads like a never-cached copy, and as STRING " +
    "without scan-side reads") {
    // The catalog schema stores c as STRING with its CHAR(5) declaration, as a table created from
    // the DataFrame schema of a CHAR table does, and the table reports that schema as its columns.
    val annotated = new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, "char(5)").build()
    val schema = new StructType().add("id", IntegerType).add("c", StringType, true, annotated)
    val (t, fresh) = ("spark_catalog.default.t", "spark_catalog.default.fresh")
    val cacheConfs = charAsString :+ (SQLConf.READ_SIDE_CHAR_PADDING.key -> "false")
    def relationOf(query: String): DataSourceV2Relation = sql(query).queryExecution.analyzed
      .collectFirst { case r: DataSourceV2Relation => r }.get
    withTable(t, fresh) {
      val cachedTable = withSQLConf(cacheConfs: _*) {
        Seq(t, fresh).foreach { name =>
          spark.catalog.createTable(name, classOf[CatalogSchemaSource].getName, schema,
            Map.empty[String, String])
        }
        sql(s"CACHE TABLE $t")
        assert(readsCachedData(s"SELECT * FROM $t"))
        relationOf(s"SELECT * FROM $t").table
      }
      val queries = Seq("SELECT c FROM %s", "SELECT id FROM %s WHERE c = 'ab'")
      for (typing <- Seq(preserveCharType, standardSemantics); inScan <- Seq(false, true)) {
        withSQLConf((typing :+
            (SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString)): _*) {
          // The read takes the table of the CACHE TABLE entry.
          assert(relationOf(s"SELECT * FROM $t").table eq cachedTable, (typing, inScan))
          queries.foreach { query =>
            // A copy of the table that was never cached gives the result of a fresh read.
            assert(readOutcome(query.format(t)) === readOutcome(query.format(fresh)),
              (typing, inScan, query))
          }
          if (!inScan) {
            assert(sql(s"SELECT c FROM $t").schema.map(_.dataType) === Seq(StringType))
          }
        }
      }
    }
  }

  test("SPARK-62940: a v2 view without CHAR/VARCHAR columns is loaded once in a query that " +
    "references it under two CHAR/VARCHAR typings, each with its own plan of the view") {
    val catalogName = "view_typing_relcat"
    withSQLConf(s"spark.sql.catalog.$catalogName" -> classOf[V2InMemoryRelationCatalog].getName) {
      val catalog = spark.sessionState.catalogManager.catalog(catalogName)
        .asInstanceOf[V2InMemoryRelationCatalog]
      val view = s"$catalogName.ns.v"
      withView(view, "spark_catalog.default.pv") {
        withSQLConf(charAsString: _*) {
          sql(s"CREATE VIEW $view AS SELECT 1 AS x")
        }
        withSQLConf(standardSemantics: _*) {
          sql(s"CREATE VIEW spark_catalog.default.pv AS SELECT x FROM $view")
        }
        // The persisted view body is analyzed under standard semantics, saved with the view.
        val saved = spark.sessionState.catalog
          .getTableMetadata(TableIdentifier("pv", Some("default"))).viewSQLConfigs
        assert(saved.get(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key).contains("true"), saved)
        withSQLConf(charAsString: _*) {
          catalog.resetLoadRelationCalls()
          val df = sql(s"SELECT a.x FROM $view a JOIN spark_catalog.default.pv b ON a.x = b.x")
          assert(catalog.loadRelationCalls === Seq(Identifier.of(Array("ns"), "v")))
          checkAnswer(df, Row(1))
        }
      }
      // Under spark.sql.legacy.useCurrentConfigsForView, the text of a view is parsed under the
      // configs of the referencing context, which type its CAST to CHAR. A temp view body is
      // analyzed under its captured configs, here first-class typing.
      val castView = s"$catalogName.ns.cast_v"
      withView(castView) {
        withTempView("tv") {
          withSQLConf((charAsString :+
              (SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "true")): _*) {
            sql(s"CREATE VIEW $castView AS SELECT length(CAST('ab' AS CHAR(5))) AS n")
            withSQLConf(preserveCharType: _*) {
              sql(s"CREATE TEMP VIEW tv AS SELECT n FROM $castView")
            }
            checkAnswer(sql("SELECT n FROM tv"), Row(5))
            checkAnswer(sql(s"SELECT n FROM $castView"), Row(2))
            for ((query, expected) <- Seq(
                s"SELECT v.n, t.n FROM $castView v CROSS JOIN tv t" -> Row(2, 5),
                s"SELECT t.n, v.n FROM tv t CROSS JOIN $castView v" -> Row(5, 2))) {
              catalog.resetLoadRelationCalls()
              val df = sql(query)
              assert(catalog.loadRelationCalls === Seq(Identifier.of(Array("ns"), "cast_v")),
                query)
              checkAnswer(df, expected)
            }
          }
        }
      }
    }
  }

  test("SPARK-62573: V2 writes check the declared VARCHAR length of a UNION") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withTable("t3", "t10", "ts", "tu", "w3", "w10") {
        sql(s"CREATE TABLE t3 (v VARCHAR(3)) USING $format")
        sql(s"CREATE TABLE t10 (v VARCHAR(10)) USING $format")
        sql(s"CREATE TABLE ts (v STRING) USING $format")
        sql(s"CREATE TABLE w3 (v VARCHAR(3)) USING $format")
        sql(s"CREATE TABLE w10 (v VARCHAR(10)) USING $format")
        sql("INSERT INTO t3 VALUES ('xy')")
        sql("INSERT INTO t10 VALUES ('abcdefgh')")
        sql("INSERT INTO ts VALUES ('abcdefghijklmnop')")

        // V2 writes check the lengths even when the declared types of the query and the table
        // match. The union now declares VARCHAR(10), and the legacy union keeps the first
        // SELECT's VARCHAR(3), which matches the column but does not bound 'abcdefgh'.
        val union = "SELECT v FROM t3 UNION ALL SELECT v FROM t10"
        Seq("false" -> "varchar(10)", "true" -> "varchar(3)").foreach { case (legacy, declared) =>
          withSQLConf(SQLConf.LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH.key -> legacy) {
            assert(CharVarcharUtils.getRawTypeString(
              sql(union).queryExecution.analyzed.output.head.metadata) === Some(declared))
            assertLengthCheckFailure(() => sql(s"INSERT INTO w3 $union"), limit = 3)
          }
        }

        // A union with a STRING SELECT keeps the first SELECT's VARCHAR(3) however it is nested,
        // so writing it into VARCHAR(10) still checks the lengths of the STRING values.
        Seq(
          "SELECT v FROM t3 UNION ALL SELECT v FROM ts UNION ALL SELECT v FROM t10",
          "SELECT v FROM t3 UNION ALL SELECT v FROM t10 UNION ALL SELECT v FROM ts",
          "SELECT v FROM (SELECT v FROM t3 UNION ALL SELECT v FROM ts) UNION ALL SELECT v FROM t10"
        ).foreach(q => assertLengthCheckFailure(() => sql(s"INSERT INTO w10 $q"), limit = 10))
        def col(table: String): DataFrame = spark.table(table).select("v")
        assertLengthCheckFailure(
          () => col("t3").union(col("ts")).union(col("t10")).writeTo("w10").append(), limit = 10)

        // A V2 CTAS checks the lengths too, so a V2 table created from a union with a STRING
        // SELECT cannot declare VARCHAR(3) and hold a longer value.
        assertLengthCheckFailure(() => sql(s"CREATE TABLE tu USING $format AS " +
          "SELECT v FROM t3 UNION ALL SELECT v FROM ts"), limit = 3)
      }
    }
  }

  test("SPARK-62573: V2 writes of a UNION stay resolved and check the lengths") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      val tu = "spark_catalog.default.tu"
      withTable("t3", "t10", "t10s", "ts", tu, "w3", "w10", "t1", "t2", "w1") {
        withView("spark_catalog.default.vm") {
          sql(s"CREATE TABLE t3 (v VARCHAR(3)) USING $format")
          sql(s"CREATE TABLE t10 (v VARCHAR(10)) USING $format")
          sql(s"CREATE TABLE t10s (v VARCHAR(10)) USING $format")
          sql(s"CREATE TABLE ts (v STRING) USING $format")
          sql("INSERT INTO t3 VALUES ('xy')")
          sql("INSERT INTO t10 VALUES ('abcdefgh')")
          sql("INSERT INTO t10s VALUES ('abc')")
          sql("INSERT INTO ts VALUES ('abcdefghijklmnop')")
          // A table and a view created from a union with a STRING SELECT declare VARCHAR(3) but
          // hold a longer value. The table is a file source table, since a V2 CTAS checks the
          // lengths.
          sql(s"CREATE TABLE $tu USING parquet AS " +
            "SELECT v FROM testcat.t3 UNION ALL SELECT v FROM testcat.ts")
          sql("CREATE VIEW spark_catalog.default.vm AS " +
            "SELECT v FROM testcat.t3 UNION ALL SELECT v FROM testcat.ts")
          sql(s"CREATE TABLE t1 (s STRUCT<x: VARCHAR(3)>, i INT) USING $format")
          sql(s"CREATE TABLE t2 (s STRUCT<x: VARCHAR(10) NOT NULL>, i BIGINT) USING $format")
          sql("INSERT INTO t1 VALUES (named_struct('x', 'ab'), 1)")
          sql("INSERT INTO t2 VALUES (named_struct('x', 'abc'), 2)")

          // Every write behaves the same with the legacy configuration, as on the base branch.
          Seq("false", "true").foreach { legacy =>
            withSQLConf(SQLConf.LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH.key -> legacy) {
              def write(table: String, query: String, expected: Seq[Row]): Unit = {
                sql(s"DROP TABLE IF EXISTS $table")
                val columns = if (table == "w1") "s STRUCT<x: VARCHAR(3)>, i BIGINT" else {
                  s"v VARCHAR(${table.drop(1)})"
                }
                sql(s"CREATE TABLE $table ($columns) USING $format")
                sql(s"INSERT INTO $table $query")
                checkAnswer(spark.table(table), expected)
              }
              // The optimizer removes the empty SELECT, which must not change the declared type
              // that the write was resolved against.
              write("w10", "SELECT v FROM t3 UNION ALL SELECT v FROM t10 WHERE false",
                Seq(Row("xy")))
              write("w3", "SELECT v FROM t3 UNION ALL SELECT v FROM ts WHERE false " +
                "UNION ALL SELECT v FROM t10s", Seq(Row("xy"), Row("abc")))
              // The optimizer removes the cast of t2.s that changes only nullability.
              write("w1", "SELECT s, i FROM t1 UNION ALL SELECT s, i FROM t2",
                Seq(Row(Row("ab"), 1L), Row(Row("abc"), 2L)))
              // The declared VARCHAR(3) of tu and vm does not bound their values, so writing a
              // union over them into VARCHAR(10) checks the lengths.
              Seq(tu, "spark_catalog.default.vm").foreach { source =>
                assertLengthCheckFailure(() => sql(
                  s"INSERT INTO w10 SELECT v FROM $source UNION ALL SELECT v FROM t10"),
                  limit = 10)
              }
            }
          }
          // The struct union declares the widest type in a V2 catalog that keeps nested NOT NULL,
          // in the analyzed and the optimized plan.
          val structUnion = sql("SELECT s, i FROM t1 UNION ALL SELECT s, i FROM t2").queryExecution
          Seq(structUnion.analyzed, structUnion.optimizedPlan).foreach { plan =>
            assert(CharVarcharUtils.getRawTypeString(plan.output.head.metadata) ===
              Some("struct<x:varchar(10)>"))
          }

          // The other V2 write commands of the union over vm check the lengths too.
          sql("DROP TABLE IF EXISTS w10")
          sql(s"CREATE TABLE w10 (v VARCHAR(10)) USING $format")
          val overVm = "SELECT v FROM spark_catalog.default.vm UNION ALL SELECT v FROM t10"
          assertLengthCheckFailure(() => sql(s"INSERT OVERWRITE w10 $overVm"), limit = 10)
          assertLengthCheckFailure(() => sql(overVm).writeTo("w10").append(), limit = 10)
          assertLengthCheckFailure(
            () => sql(overVm).writeTo("w10").overwrite(functions.lit(true)), limit = 10)
          assertLengthCheckFailure(
            () => sql(overVm).writeTo("w10").overwritePartitions(), limit = 10)

          // Whether a V2 write gets the output projection, by the analyzed write query.
          sql("DROP TABLE IF EXISTS w3")
          sql(s"CREATE TABLE w3 (v VARCHAR(3)) USING $format")
          def projected(insert: String): Boolean = {
            val analyzed = spark.sessionState.executePlan(
              spark.sessionState.sqlParser.parsePlan(insert)).analyzed
            analyzed.collectFirst { case a: AppendData => a.query }.get.isInstanceOf[Project]
          }
          Seq("false", "true").foreach { legacy =>
            withSQLConf(SQLConf.LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH.key -> legacy) {
              // A write into a CHAR/VARCHAR column always gets the projection, also when the
              // union declares the column's type: a union with a STRING SELECT keeps the first
              // SELECT's VARCHAR(3), a union whose first SELECT is the widest has VARCHAR(10),
              // and the legacy union keeps VARCHAR(3).
              assert(projected("INSERT INTO w3 SELECT v FROM t3 UNION ALL SELECT v FROM ts"))
              assert(projected("INSERT INTO w10 SELECT v FROM t10 UNION ALL SELECT v FROM t3"))
              assert(projected("INSERT INTO w3 SELECT v FROM t3 UNION ALL SELECT v FROM t10"))
              // A write into a STRING column of a union of STRING columns gets none.
              assert(!projected("INSERT INTO ts SELECT v FROM ts UNION ALL SELECT v FROM ts"))
              // The legacy union is pruned, as before. The widened union keeps its empty SELECT,
              // whose removal would change its declared type.
              val emptySelect = sql("SELECT v FROM t3 UNION ALL SELECT v FROM t10 WHERE false")
              assert(emptySelect.queryExecution.optimizedPlan.exists(_.isInstanceOf[Union]) ===
                (legacy == "false"))
            }
          }

          // A union whose empty SELECT does not change its declared type is still pruned.
          val pruned = sql("SELECT v FROM t10 UNION ALL SELECT v FROM t3 WHERE false")
          assert(!pruned.queryExecution.optimizedPlan.exists(_.isInstanceOf[Union]))
        }
      }
    }
  }

  // A struct with a CHAR field next to NOT NULL fields, at the top level, inside a nested
  // struct, an array element and a map value.
  private val nestedNotNullStruct = "STRUCT<c: CHAR(2), z: STRING NOT NULL>"
  private val nestedNotNullColumns = s"i INT, s STRUCT<c: CHAR(2), z: STRING NOT NULL, " +
    s"n: $nestedNotNullStruct NOT NULL, o: $nestedNotNullStruct>, " +
    s"a ARRAY<$nestedNotNullStruct>, m MAP<STRING, $nestedNotNullStruct>"
  private val nestedNotNullPaths = Seq("s.z", "s.n", "s.n.z", "s.o.z", "a[].z", "m{}.z")

  private def notNullPaths(dt: DataType, path: String = ""): Seq[String] = dt match {
    case st: StructType =>
      st.fields.toSeq.flatMap { f =>
        val fieldPath = if (path.isEmpty) f.name else s"$path.${f.name}"
        (if (f.nullable) Nil else Seq(fieldPath)) ++ notNullPaths(f.dataType, fieldPath)
      }
    case ArrayType(et, containsNull) =>
      (if (containsNull) Nil else Seq(s"$path[]")) ++ notNullPaths(et, s"$path[]")
    case MapType(_, vt, valueContainsNull) =>
      (if (valueContainsNull) Nil else Seq(s"$path{}")) ++ notNullPaths(vt, s"$path{}")
    case _ => Nil
  }

  private def withCodegenModes(f: => Unit): Unit = {
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { mode =>
      withSQLConf(
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString) {
        f
      }
    }
  }

  test("SPARK-61579: reading a struct with a CHAR field keeps its nested NOT NULL fields") {
    Seq(false, true).foreach { standardSemantics =>
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardSemantics.toString) {
        withTable("t") {
          sql(s"CREATE TABLE t($nestedNotNullColumns) USING $format")
          sql(
            """INSERT INTO t VALUES
              |(1, NULL, NULL, NULL),
              |(2,
              | named_struct('c', 'a', 'z', 'z1', 'n', named_struct('c', 'b', 'z', 'z2'),
              |   'o', NULL),
              | array(named_struct('c', 'd', 'z', 'z3'), NULL),
              | map('k', named_struct('c', 'e', 'z', 'z4'), 'k2', NULL)),
              |(3,
              | named_struct('c', NULL, 'z', 'z5', 'n', named_struct('c', NULL, 'z', 'z6'),
              |   'o', named_struct('c', 'f', 'z', 'z7')),
              | array(), map())""".stripMargin)
          val df = spark.table("t")
          assert(notNullPaths(df.schema) === nestedNotNullPaths)
          assert(notNullPaths(df.queryExecution.executedPlan.schema) === nestedNotNullPaths)
          // Reading the table into the schema it was declared with does not widen any field.
          val declared = CharVarcharUtils.replaceCharVarcharWithStringInSchema(
            StructType.fromDDL(nestedNotNullColumns))
          checkAnswer(df.to(declared), df)
          withCodegenModes {
            checkAnswer(
              spark.table("t"),
              Seq(
                Row(1, null, null, null),
                Row(2,
                  Row("a ", "z1", Row("b ", "z2"), null),
                  Seq(Row("d ", "z3"), null),
                  Map("k" -> Row("e ", "z4"), "k2" -> null)),
                Row(3,
                  Row(null, "z5", Row(null, "z6"), Row("f ", "z7")),
                  Nil,
                  Map.empty)))
            checkAnswer(sql("SELECT s.n.z, s.o.c, a[0].c, m['k'].z FROM t WHERE i = 2"),
              Row("z2", null, "d ", "z4"))
          }
          withCodegenModes {
            assertLengthCheckFailure(
              () => sql("""INSERT INTO t VALUES (4,
                |named_struct('c', 'a', 'z', 'z', 'n', named_struct('c', 'abc', 'z', 'z'),
                |  'o', NULL),
                |NULL, NULL)""".stripMargin),
              limit = 2)
          }
        }
      }
    }
  }

  test("SPARK-61579: reads through a rebuilt struct keep field metadata, pruning and pushdown") {
    // The same table declared without the nested NOT NULL is read as before the change.
    def columns(notNull: String): String = {
      val a = s"a: ARRAY<STRUCT<x: INT, y: INT>> $notNull"
      s"i INT, s STRUCT<c: CHAR(2), z: STRING $notNull COMMENT 'zip', d: CHAR(2) $notNull, " +
        s"$a, p: STRUCT<q: STRING, r: STRING, $a> $notNull>"
    }
    withTable("t", "t_nullable") {
      sql(s"CREATE TABLE t(${columns("NOT NULL")}) USING $format")
      sql(s"CREATE TABLE t_nullable(${columns("")}) USING $format")
      Seq("t", "t_nullable").foreach { name =>
        sql(s"""INSERT INTO $name VALUES
          |(1, named_struct('c', 'a', 'z', 'x', 'd', 'ab',
          |  'a', array(named_struct('x', 1, 'y', 2)),
          |  'p', named_struct('q', 'q', 'r', 'r', 'a', array(named_struct('x', 3, 'y', 4))))),
          |(2, NULL)""".stripMargin)
      }
      val z = spark.table("t").schema("s").dataType.asInstanceOf[StructType]("z")
      assert(!z.nullable)
      assert(z.getComment() === Some("zip"))

      def readSchema(df: DataFrame): String = df.queryExecution.optimizedPlan.collectFirst {
        case r: DataSourceV2ScanRelation => r.scan.readSchema().catalogString
      }.get
      // The expressions above the scan, apart from the tags, and the predicates translated for a
      // data source.
      def evaluated(df: DataFrame): Seq[(String, Option[String])] = {
        df.queryExecution.optimizedPlan.flatMap(_.expressions).map { e =>
          val untagged = e.transform {
            case KnownNotNull(child) => child
            case a: AttributeReference => a.withQualifier(Nil)
          }
          untagged.sql -> new V2ExpressionBuilder(e, isPredicate = true).build().map(_.describe())
        }
      }
      // The names, types and field metadata of the output, without nullability.
      def output(plan: LogicalPlan): Seq[(String, String, Seq[Metadata])] = {
        def metadata(dt: DataType): Seq[Metadata] = dt match {
          case st: StructType => st.fields.toSeq.flatMap(f => f.metadata +: metadata(f.dataType))
          case _ => Nil
        }
        plan.output.map(a => (a.name, a.dataType.catalogString, a.metadata +: metadata(a.dataType)))
      }
      Seq(
        "SELECT s FROM %s",
        "SELECT s.p, s.z FROM %s",
        "SELECT s.p.q FROM %s",
        "SELECT s.z FROM %s",
        "SELECT i FROM %s WHERE s.z = 'x'",
        "SELECT i FROM %s WHERE s.p.q = 'q'",
        "SELECT s.d FROM %s",
        "SELECT i FROM %s WHERE s.d = 'ab'",
        "SELECT s.a.x FROM %s",
        "SELECT s.p.a.x FROM %s").foreach { query =>
        val df = sql(query.format("t"))
        val base = sql(query.format("t_nullable"))
        checkAnswer(df, base)
        assert(output(df.queryExecution.analyzed) === output(base.queryExecution.analyzed), query)
        assert(output(df.queryExecution.optimizedPlan) ===
          output(base.queryExecution.optimizedPlan), query)
        assert(readSchema(df) === readSchema(base), query)
        assert(evaluated(df) === evaluated(base), query)
      }
      // The comparison on a NOT NULL CHAR field still translates with its read-side padding.
      assert(evaluated(sql("SELECT i FROM t WHERE s.d = 'ab'")).flatMap(_._2)
        .exists(_.contains(CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING)))
    }
  }

  test("SPARK-61579: reading keeps a NOT NULL below the first level of an element") {
    val element = "STRUCT<c: CHAR(2), z: STRING NOT NULL>"
    val columns = "a ARRAY<STRUCT<c: CHAR(2), n: STRUCT<z: STRING NOT NULL> NOT NULL>>, " +
      s"aa ARRAY<ARRAY<$element>>, am ARRAY<MAP<STRING, $element>>"
    Seq(false, true).foreach { standardSemantics =>
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardSemantics.toString) {
        withTable("t") {
          sql(s"CREATE TABLE t($columns) USING $format")
          sql("""INSERT INTO t VALUES (
            |array(named_struct('c', 'a', 'n', named_struct('z', 'x'))),
            |array(array(named_struct('c', 'b', 'z', 'y'))),
            |array(map('k', named_struct('c', 'd', 'z', 'w'))))""".stripMargin)
          val df = spark.table("t")
          val expected = Seq("a[].n", "a[].n.z", "aa[][].z", "am[]{}.z")
          assert(notNullPaths(df.schema) === expected)
          assert(notNullPaths(df.queryExecution.executedPlan.schema) === expected)
          val declared = CharVarcharUtils.replaceCharVarcharWithStringInSchema(
            StructType.fromDDL(columns))
          checkAnswer(df.to(declared), Row(
            Seq(Row("a ", Row("x"))), Seq(Seq(Row("b ", "y"))), Seq(Map("k" -> Row("d ", "w")))))
        }
      }
    }
  }

  // A column whose nested fields are NOT NULL next to CHAR fields, and the values that put a NULL
  // into one of them.
  private val writeCheckColumns = "i INT, s STRUCT<c: CHAR(2), z: STRING NOT NULL, " +
    "d: CHAR(2) NOT NULL, n: STRUCT<c: CHAR(2), z: STRING NOT NULL> NOT NULL>, " +
    "a ARRAY<STRUCT<c: CHAR(2), z: STRING NOT NULL>>"
  private def writeCheckStruct(z: String = "'z'", d: String = "'d'", n: String = ""): String = {
    val nested = if (n.nonEmpty) n else "named_struct('c', 'b', 'z', 'y')"
    s"named_struct('c', 'a', 'z', $z, 'd', $d, 'n', $nested)"
  }
  private val writeCheckArray = "array(named_struct('c', 'e', 'z', 'x'))"
  private val nullString = "CAST(NULL AS STRING)"
  private val writeCheckNulls = Seq(
    "s.z" -> (writeCheckStruct(z = nullString), writeCheckArray),
    "s.d" -> (writeCheckStruct(d = nullString), writeCheckArray),
    "s.n" -> (writeCheckStruct(n = "CAST(NULL AS STRUCT<c: STRING, z: STRING>)"), writeCheckArray),
    "s.n.z" -> (writeCheckStruct(n = s"named_struct('c', 'b', 'z', $nullString)"),
      writeCheckArray),
    "a[].z" -> (writeCheckStruct(), s"array(named_struct('c', 'e', 'z', $nullString))"))

  private def assertNotNullViolation(what: String)(f: => Any): Unit = {
    val e = intercept[Exception](f)
    val conditions = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).collect {
      case t: SparkThrowable => t.getCondition
    }.toSeq
    assert(conditions.contains("NOT_NULL_ASSERT_VIOLATION"), s"$what: $e")
  }

  test("SPARK-61579: MERGE UPDATE SET * with nested type coercion checks a nested NOT NULL") {
    withSQLConf(
        "spark.sql.catalog.rowlevel" -> classOf[InMemoryRowLevelOperationTableCatalog].getName,
        SQLConf.MERGE_INTO_NESTED_TYPE_COERCION_ENABLED.key -> "true") {
      withTable("rowlevel.t", "rowlevel.src") {
        val columns =
          "i INT, s STRUCT<c: CHAR(2), n: STRUCT<c: CHAR(2), z: STRING NOT NULL> NOT NULL>"
        sql(s"CREATE TABLE rowlevel.t($columns)")
        sql(s"CREATE TABLE rowlevel.src(${columns.replace(" NOT NULL", "")})")
        sql("INSERT INTO rowlevel.t VALUES " +
          "(1, named_struct('c', 'a', 'n', named_struct('c', 'b', 'z', 'y')))")
        sql("""INSERT INTO rowlevel.src VALUES
          |(1, named_struct('c', 'x', 'n', named_struct('c', 'w', 'z', 'v'))), (2, NULL),
          |(3, named_struct('c', 'u', 'n', NULL))""".stripMargin)
        sql("""MERGE INTO rowlevel.t t USING (SELECT * FROM rowlevel.src WHERE i < 3) src
          |ON t.i = src.i
          |WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""".stripMargin)
        checkAnswer(spark.table("rowlevel.t"), Seq(Row(1, Row("x ", Row("w ", "v"))), Row(2, null)))
        assertNotNullViolation("NULL in s.n") {
          sql("""MERGE INTO rowlevel.t t USING (SELECT * FROM rowlevel.src WHERE i = 3) src
            |ON t.i = 1 WHEN MATCHED THEN UPDATE SET *""".stripMargin)
        }
      }
    }
  }

  test("SPARK-61579: writes check a nested NOT NULL next to a CHAR field") {
    withSQLConf(
        "spark.sql.catalog.rowlevel" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      withTable("rowlevel.t", "rowlevel.src") {
        sql(s"CREATE TABLE rowlevel.t($writeCheckColumns)")
        // The source declares the same columns without the nested NOT NULL.
        sql(s"CREATE TABLE rowlevel.src(${writeCheckColumns.replace(" NOT NULL", "")})")
        sql(s"INSERT INTO rowlevel.t VALUES (1, ${writeCheckStruct()}, $writeCheckArray)")
        writeCheckNulls.zipWithIndex.foreach { case ((field, (struct, array)), index) =>
          val i = index + 2
          sql(s"INSERT INTO rowlevel.src VALUES ($i, $struct, $array)")
          val source = s"(SELECT * FROM rowlevel.src WHERE i = $i) src"
          Seq(
            s"INSERT INTO rowlevel.t VALUES ($i, $struct, $array)",
            s"INSERT INTO rowlevel.t SELECT * FROM rowlevel.src WHERE i = $i",
            s"UPDATE rowlevel.t SET s = $struct, a = $array WHERE i = 1",
            s"""MERGE INTO rowlevel.t t USING $source ON t.i = 1
               |WHEN MATCHED THEN UPDATE SET s = src.s, a = src.a""".stripMargin,
            s"""MERGE INTO rowlevel.t t USING $source ON t.i = src.i
               |WHEN NOT MATCHED THEN INSERT *""".stripMargin).foreach { query =>
            assertNotNullViolation(s"NULL in $field: $query")(sql(query).collect())
          }
        }
        checkAnswer(spark.table("rowlevel.t"),
          Row(1, Row("a ", "z", "d ", Row("b ", "y")), Seq(Row("e ", "x"))))
      }
    }
  }

  test("SPARK-61579: the legacy config ignores a nested NOT NULL next to a CHAR field") {
    withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL.key -> "true") {
      withTable("t", "src") {
        sql(s"CREATE TABLE t($writeCheckColumns) USING $format")
        sql(s"CREATE TABLE src(${writeCheckColumns.replace(" NOT NULL", "")}) USING $format")
        sql(s"""INSERT INTO src VALUES
          |(1, ${writeCheckStruct(z = nullString)}, $writeCheckArray),
          |(2, ${writeCheckStruct(d = nullString)}, $writeCheckArray)""".stripMargin)
        sql("INSERT INTO t SELECT * FROM src")
        val df = spark.table("t")
        assert(notNullPaths(df.schema).isEmpty)
        checkAnswer(sql("SELECT i FROM t WHERE s.z IS NULL"), Row(1))
        checkAnswer(sql("SELECT i, s.d FROM t"), Seq(Row(1, "d "), Row(2, null)))
      }
    }
  }

  test("char type comparison: UPDATE whose correlated IN list is split") {
    withSQLConf(
        "spark.sql.catalog.rowlevel" -> classOf[InMemoryRowLevelOperationTableCatalog].getName,
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable("rowlevel.t", "n2") {
        sql("CREATE TABLE rowlevel.t(pk INT, c CHAR(2))")
        sql(s"CREATE TABLE n2(c5 CHAR(5), s STRING) USING $format")
        sql("INSERT INTO rowlevel.t VALUES (1, 'a'), (2, 'b')")
        sql("INSERT INTO n2 VALUES ('a', 'zz')")
        // The condition pads each reference to the target in place, also in a subquery that
        // splits an IN, so the UPDATE reads the target once.
        sql("UPDATE rowlevel.t SET pk = pk + 10 " +
          "WHERE EXISTS (SELECT 1 FROM n2 WHERE t.c IN (n2.c5, n2.s))")
        checkAnswer(spark.table("rowlevel.t"), Seq(Row(11, "a "), Row(2, "b ")))
      }
    }
  }

  test("SPARK-61579: writes between tables with a nested NOT NULL next to a CHAR field") {
    withSQLConf(
        "spark.sql.catalog.rowlevel" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      withTable("rowlevel.t", "rowlevel.src") {
        Seq("rowlevel.t", "rowlevel.src").foreach { name =>
          sql(s"CREATE TABLE $name($nestedNotNullColumns)")
        }
        sql(
          """INSERT INTO rowlevel.t VALUES
            |(1, named_struct('c', 'a', 'z', 'z1', 'n', named_struct('c', 'b', 'z', 'z2'),
            |  'o', NULL), NULL, NULL),
            |(2, NULL, NULL, NULL)""".stripMargin)
        sql(
          """INSERT INTO rowlevel.src VALUES
            |(1, named_struct('c', 'x', 'z', 'z3', 'n', named_struct('c', 'y', 'z', 'z4'),
            |  'o', named_struct('c', 'w', 'z', 'z5')), NULL, NULL),
            |(3, named_struct('c', 'v', 'z', 'z6', 'n', named_struct('c', 'u', 'z', 'z7'),
            |  'o', NULL), array(named_struct('c', 't', 'z', 'z8')), NULL)""".stripMargin)
        sql("INSERT INTO rowlevel.t SELECT * FROM rowlevel.src WHERE i = 3")
        sql(
          """MERGE INTO rowlevel.t USING rowlevel.src ON t.i = src.i
            |WHEN MATCHED THEN UPDATE SET *
            |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
        sql("UPDATE rowlevel.t SET i = i + 10 WHERE i = 2")
        checkAnswer(
          spark.table("rowlevel.t"),
          Seq(
            Row(1, Row("x ", "z3", Row("y ", "z4"), Row("w ", "z5")), null, null),
            Row(12, null, null, null),
            Row(3, Row("v ", "z6", Row("u ", "z7"), null), Seq(Row("t ", "z8")), null)))
      }
    }
  }

  test("SPARK-58794: VARCHAR widen and CHAR->VARCHAR under standardSemantics") {
    // V2 CheckAnalysis allows length-preserving CHAR->VARCHAR and VARCHAR widen;
    // V1 file-source ALTER does not (collation-only evolution).
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTable("std_v2_alter") {
        sql(s"CREATE TABLE std_v2_alter (c CHAR(4), v VARCHAR(4)) USING $format")
        sql("ALTER TABLE std_v2_alter CHANGE COLUMN v TYPE VARCHAR(5)")
        assert(spark.table("std_v2_alter").schema("v").dataType === VarcharType(5))
        sql("ALTER TABLE std_v2_alter CHANGE COLUMN c TYPE VARCHAR(5)")
        assert(spark.table("std_v2_alter").schema.map(_.dataType) ===
          Seq(VarcharType(5), VarcharType(5)))
        intercept[AnalysisException] {
          sql("ALTER TABLE std_v2_alter CHANGE COLUMN v TYPE VARCHAR(4)")
        }
        intercept[AnalysisException] {
          sql("ALTER TABLE std_v2_alter CHANGE COLUMN c TYPE CHAR(5)")
        }
      }
    }
  }

  test("char/varchar type values length check: partitioned columns of other types") {
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable("t") {
        sql(s"CREATE TABLE t(i STRING, c $typ) USING $format PARTITIONED BY (c)")
        Seq(1, 10, 100, 1000, 10000).foreach { v =>
          sql(s"INSERT OVERWRITE t VALUES ('1', $v)")
          checkPlainResult(spark.table("t"), typ, v.toString)
          sql(s"ALTER TABLE t DROP PARTITION(c=$v)")
          checkAnswer(spark.table("t"), Nil)
        }
        assertLengthCheckFailure(s"INSERT OVERWRITE t VALUES ('1', 100000)")
        assertLengthCheckFailure("ALTER TABLE t DROP PARTITION(c=100000)")
      }
    }
  }

  test("SPARK-42611: check char/varchar length in reordered nested structs") {
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable("t") {
        sql(s"CREATE TABLE t(s STRUCT<n_c: $typ, n_i: INT>) USING $format")
        val inputDF = sql("SELECT named_struct('n_i', 1, 'n_c', '123456') AS s")
        assertLengthCheckFailure(() => inputDF.writeTo("t").append())
      }
    }
  }

  test("SPARK-42611: check char/varchar length in reordered structs within arrays") {
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable("t") {
        sql(s"CREATE TABLE t(a ARRAY<STRUCT<n_c: $typ, n_i: INT>>) USING $format")
        val inputDF = sql("SELECT array(named_struct('n_i', 1, 'n_c', '123456')) AS a")
        assertLengthCheckFailure(() => inputDF.writeTo("t").append())
      }
    }
  }

  test("SPARK-42611: check char/varchar length in reordered structs within map keys") {
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable("t") {
        sql(s"CREATE TABLE t(m MAP<STRUCT<n_c: $typ, n_i: INT>, INT>) USING $format")
        val inputDF = sql("SELECT map(named_struct('n_i', 1, 'n_c', '123456'), 1) AS m")
        assertLengthCheckFailure(() => inputDF.writeTo("t").append())
      }
    }
  }

  test("SPARK-42611: check char/varchar length in reordered structs within map values") {
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable("t") {
        sql(s"CREATE TABLE t(m MAP<INT, STRUCT<n_c: $typ, n_i: INT>>) USING $format")
        val inputDF = sql("SELECT map(1, named_struct('n_i', 1, 'n_c', '123456')) AS m")
        assertLengthCheckFailure(() => inputDF.writeTo("t").append())
      }
    }
  }

  // Whether the scan normalizes the CHAR/VARCHAR values it returns, see
  // DSV2CharVarcharScanTestSuite.
  protected def readSideInScan: Boolean = false

  private def withPrunedV2CharRelation(body: (DataFrame, DataSourceV2Relation) => Unit): Unit = {
    // A scan that normalizes the values keeps the raw types of the relation, which it normalizes
    // by, instead of cleaning them for a projection above it.
    assume(!readSideInScan, "the relation keeps its raw types for the scan that normalizes")
    withTable("std_v2_prune") {
      sql(s"CREATE TABLE std_v2_prune (c CHAR(5), extra INT) USING $format")
      sql("INSERT INTO std_v2_prune VALUES ('ab', 1)")
      val df = sql("SELECT c FROM std_v2_prune")
      val rel = df.queryExecution.analyzed.collect {
        case r: DataSourceV2Relation => r
      }.head
      body(df, rel)
    }
  }

  private def attrsFromCharReadSchema(rel: DataSourceV2Relation) =
    PushDownUtils.toOutputAttrs(new StructType().add("c", CharType(5)), rel)

  private def assertPrunedScanCharMarker(df: DataFrame, expectMarker: Boolean): Unit = {
    val scans = df.queryExecution.optimizedPlan.collect {
      case s: DataSourceV2ScanRelation => s
    }
    assert(scans.nonEmpty)
    scans.foreach { s =>
      s.output.filter(_.name == "c").foreach { a =>
        val raw = CharVarcharUtils.getRawType(a.metadata)
        if (expectMarker) {
          assert(raw.isDefined, s"pruned scan ${a.name} dropped the CHAR breadcrumb")
        } else {
          assert(raw.isEmpty, s"pruned scan ${a.name} re-stamped the CHAR breadcrumb")
        }
      }
    }
  }

  test("SPARK-59016: V2 column prune does not re-stamp CHAR padding breadcrumb") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withPrunedV2CharRelation { (df, rel) =>
        val cAttr = rel.output.find(_.name == "c").get
        assert(CharVarcharUtils.getRawType(cAttr.metadata).isEmpty,
          "ApplyCharTypePadding should have cleaned the relation breadcrumb")
        assert(CharVarcharUtils.getRawType(attrsFromCharReadSchema(rel).head.metadata).isEmpty,
          "toOutputAttrs must not re-stamp CHAR metadata on a padded relation")
        assertPrunedScanCharMarker(df, expectMarker = false)
        checkAnswer(df, Row("ab   "))
      }
    }
  }

  test("SPARK-59016: standard-semantics V2 prune still pads with read-side padding off") {
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
      withPrunedV2CharRelation { (df, rel) =>
        val cAttr = rel.output.find(_.name == "c").get
        assert(CharVarcharUtils.getRawType(cAttr.metadata).isEmpty,
          "standard semantics should still pad and clean when read-side padding is off")
        assert(CharVarcharUtils.getRawType(attrsFromCharReadSchema(rel).head.metadata).isEmpty,
          "toOutputAttrs must drop the marker on a cleaned standard-semantics relation")
        assertPrunedScanCharMarker(df, expectMarker = false)
        checkAnswer(df, Row("ab   "))
      }
    }
  }

  test("SPARK-59016: default-mode padded V2 prune does not re-stamp CHAR breadcrumb") {
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withPrunedV2CharRelation { (df, rel) =>
        val cAttr = rel.output.find(_.name == "c").get
        assert(CharVarcharUtils.getRawType(cAttr.metadata).isEmpty,
          "default read-side padding should have cleaned the relation breadcrumb")
        assert(CharVarcharUtils.getRawType(attrsFromCharReadSchema(rel).head.metadata).isEmpty,
          "toOutputAttrs must drop the marker on a padded default-mode relation")
        assertPrunedScanCharMarker(df, expectMarker = false)
        checkAnswer(df, Row("ab   "))
      }
    }
  }

  test("SPARK-59016: unpadded default-mode V2 prune keeps CHAR breadcrumb") {
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
      withPrunedV2CharRelation { (df, rel) =>
        val cAttr = rel.output.find(_.name == "c").get
        assert(CharVarcharUtils.getRawType(cAttr.metadata).isDefined,
          "disabled read-side padding should leave the relation stamped")
        assert(CharVarcharUtils.getRawType(attrsFromCharReadSchema(rel).head.metadata).isDefined,
          "toOutputAttrs must keep the marker on a still-stamped relation")
        assertPrunedScanCharMarker(df, expectMarker = true)
      }
    }
  }
}

/**
 * Runs the DSv2 tests with the scan that normalizes the CHAR and VARCHAR values it returns, see
 * spark.sql.charVarchar.readSideInScan.enabled.
 */
@DataSourceV2Test
class DSV2CharVarcharScanTestSuite extends DSV2CharVarcharTestSuite {
  override protected def readSideInScan: Boolean = true

  protected override def sparkConf = {
    super.sparkConf.set(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key, "true")
  }

  test("V2 read-side padding exposes the same nested schema as its projection") {
    val nested = StructType(Seq(
      StructField("c", CharType(2), nullable = false).withComment("stored CHAR"),
      StructField("i", IntegerType, nullable = false).withComment("stored integer")))
    val schema = new StructType().add("s", nested).add("a", ArrayType(nested))
      .add("m", MapType(nested, nested)).add("c", CharType(2), nullable = false)
    val table = new InMemoryTable("t", schema, Array.empty, java.util.Collections.emptyMap())
    for ((standard, preserve) <- Seq((false, false), (false, true), (true, false))) {
      withSQLConf(
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> preserve.toString,
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        def analyze(inScan: Boolean): LogicalPlan = {
          withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString) {
            val relation = DataSourceV2Relation.create(table, None, None)
            Dataset.ofRows(spark, relation).queryExecution.analyzed
          }
        }
        val padded = analyze(inScan = false)
        val read = analyze(inScan = true)
        assert(read.schema == padded.schema)
        // The padded CHAR field keeps the NOT NULL it is stored with, but not its comment.
        val field = read.schema("s").dataType.asInstanceOf[StructType]("c")
        assert(!field.nullable && field.getComment().isEmpty)

        val source = read.collectFirst { case r: DataSourceV2Relation => r }.get
        val stored = source.schema("s").dataType.asInstanceOf[StructType]("c")
        assert(!stored.nullable && stored.getComment().contains("stored CHAR"))
      }
    }
  }

  test("SPARK-61579: a V2 read keeps the nested NOT NULL it was analyzed with") {
    val ignoreNestedNotNull = SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL.key
    def charField(schema: StructType): StructField =
      schema("s").dataType.asInstanceOf[StructType]("c")
    def isScanOwned(df: Dataset[Row]): Boolean = df.queryExecution.analyzed.collectFirst {
      case r: DataSourceV2Relation => r.charVarcharReadMode.isDefined
    }.get
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable("t") {
        sql(s"CREATE TABLE t(s STRUCT<c: CHAR(3) NOT NULL>) USING $format")
        sql("INSERT INTO t SELECT named_struct('c', 'a')")
        val reads = withSQLConf(ignoreNestedNotNull -> "false") {
          Seq(spark.table("t"), spark.table("t").where("length(s.c) > 0"))
        }
        reads.foreach { df =>
          assert(isScanOwned(df))
          assert(!charField(df.schema).nullable)
        }
        withSQLConf(ignoreNestedNotNull -> "true") {
          reads.foreach { df =>
            assert(!charField(df.queryExecution.optimizedPlan.schema).nullable)
            assert(!charField(df.queryExecution.executedPlan.schema).nullable)
            checkAnswer(df, Row(Row("a  ")))
          }
          // A new read follows the current setting and keeps its padding projection.
          val legacy = spark.table("t")
          assert(!isScanOwned(legacy))
          assert(charField(legacy.schema).nullable)
          checkAnswer(legacy, Row(Row("a  ")))
        }
        assert(!charField(spark.table("t").schema).nullable)
      }
    }
  }

  test("V2 read-side padding preserves the tagged relation's plan ID") {
    val schema = new StructType().add("c", CharType(2))
    val table = new InMemoryTable("t", schema, Array.empty, java.util.Collections.emptyMap())
    for (inScan <- Seq(false, true)) {
      withSQLConf(
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        val relation = DataSourceV2Relation.create(table, None, None)
        relation.setTagValue(LogicalPlan.PLAN_ID_TAG, 17L)
        val read = ApplyCharTypePadding(relation)
        assert(read.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(17L))
        val raw = ApplyCharTypePadding.stripV2TablePadding(read).asInstanceOf[DataSourceV2Relation]
        if (inScan) {
          assert(read eq raw)
          assert(raw.withReadModeAsProjection.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(17L))
        } else {
          assert(read.isInstanceOf[Project])
        }
        val refreshed = ApplyCharTypePadding.refreshedTableRead(raw, table)
        assert(refreshed.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(17L))
      }
    }
  }
}

/**
 * A DSv2 source that accepts the schema its catalog stores and reports it as the columns of its
 * table, which holds the rows (1, "ab   ") and (2, "abcde") in an INT and a string column.
 */
class CatalogSchemaSource extends TableProvider {
  override def supportsExternalMetadata(): Boolean = true

  override def inferSchema(options: CaseInsensitiveStringMap): StructType =
    throw new IllegalArgumentException("requires a user-supplied schema")

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: java.util.Map[String, String]): Table = {
    val tableSchema = schema
    new SimpleBatchTable {
      override def schema(): StructType = tableSchema

      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new SimpleScanBuilder {
          override def readSchema(): StructType = tableSchema

          override def planInputPartitions(): Array[InputPartition] =
            Array(RangeInputPartition(0, 2))

          override def createReaderFactory(): PartitionReaderFactory = CatalogSchemaReaderFactory
        }
    }
  }
}

object CatalogSchemaReaderFactory extends PartitionReaderFactory {
  private val rows = Seq(1 -> "ab   ", 2 -> "abcde")

  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val RangeInputPartition(start, end) = partition
    new PartitionReader[InternalRow] {
      private var current = start - 1

      override def next(): Boolean = {
        current += 1
        current < end
      }

      override def get(): InternalRow = {
        val (id, c) = rows(current)
        InternalRow(id, UTF8String.fromString(c))
      }

      override def close(): Unit = {}
    }
  }
}

/**
 * CHAR/VARCHAR reads of V1 tables with a time-to-live of the session catalog's cached relations.
 */
class FileSourceCharVarcharCacheTTLSuite extends QueryTest with SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.USE_V1_SOURCE_LIST, "parquet")
    .set(StaticSQLConf.METADATA_CACHE_TTL_SECONDS.key, "1")

  test("SPARK-62940: reads that alternate between CHAR/VARCHAR typings do not keep a V1 table's " +
    "cached relation past its time-to-live") {
    val charAsString = Seq(
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false")
    val preserveCharType = Seq(
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false")
    withTable("t") {
      withSQLConf(charAsString: _*) {
        sql("CREATE TABLE t(id INT, c CHAR(5)) USING parquet")
        sql("INSERT INTO t VALUES (1, 'ab')")
        // Caches the relation, which lists the table's files.
        sql("SELECT * FROM t").collect()
      }
      // A file added outside Spark is listed only once the cached relation has expired.
      val location = new File(
        spark.sessionState.catalog.getTableMetadata(TableIdentifier("t")).location)
      withTempPath { dir =>
        spark.range(1).selectExpr("2 AS id", "'zz' AS c").write.parquet(dir.toString)
        dir.listFiles().filter(_.getName.endsWith(".parquet")).foreach { f =>
          Files.copy(f.toPath, new File(location, s"external-${f.getName}").toPath)
        }
      }
      // Reads under both typings, more often than the time-to-live, for three times its length.
      val deadline = System.nanoTime() + 3L * 1000 * 1000 * 1000
      var i = 0
      while (System.nanoTime() < deadline) {
        withSQLConf((if (i % 2 == 0) preserveCharType else charAsString): _*) {
          sql("SELECT * FROM t").collect()
        }
        Thread.sleep(200)
        i += 1
      }
      withSQLConf(charAsString: _*) {
        checkAnswer(sql("SELECT id FROM t"), Seq(Row(1), Row(2)))
      }
    }
  }
}

/** A V1 source whose relation compares by its schema and key, and keeps its rows by key. */
class KeyedInsertSource extends SchemaRelationProvider {
  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      schema: StructType): BaseRelation = {
    KeyedInsertRelation(schema, parameters("key"))(sqlContext.sparkSession)
  }
}

object KeyedInsertRelation {
  val rows = new java.util.concurrent.ConcurrentHashMap[String, Seq[Row]]()
}

case class KeyedInsertRelation(userSpecifiedSchema: StructType, key: String)(
    @transient val sparkSession: SparkSession)
  extends BaseRelation with TableScan with InsertableRelation {

  override def sqlContext: SQLContext = sparkSession.sqlContext

  override def schema: StructType = userSpecifiedSchema

  override def buildScan(): RDD[Row] =
    sparkSession.sparkContext.parallelize(KeyedInsertRelation.rows.getOrDefault(key, Nil))

  override def insert(data: DataFrame, overwrite: Boolean): Unit = {
    val inserted = data.collect().toSeq
    KeyedInsertRelation.rows.merge(
      key, inserted, (old, rows) => if (overwrite) rows else old ++ rows)
  }
}
