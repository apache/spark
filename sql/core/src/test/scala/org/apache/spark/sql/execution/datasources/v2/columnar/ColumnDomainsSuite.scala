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
package org.apache.spark.sql.execution.datasources.v2.columnar

import java.sql.Date

import scala.jdk.CollectionConverters._
import scala.util.Random

import org.scalatest.concurrent.TimeLimits
import org.scalatest.time.SpanSugar._

import org.apache.spark.sql.{Column, QueryTest, Row}
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.expressions.{Literal, PredicateHelper}
import org.apache.spark.sql.catalyst.optimizer.UnwrapCastInBinaryComparison
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, FieldReference, LiteralValue}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Strategy
import org.apache.spark.sql.functions.{col, expr, not}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

/** Tests how [[ColumnDomains]] derives the domains of columns from the predicates of a query. */
@DataSourceV2Test
class ColumnDomainsSuite extends QueryTest with SharedSparkSession with PredicateHelper
  with TimeLimits {

  private val schema = StructType.fromDDL("id BIGINT, i INT, d DOUBLE, f FLOAT, s STRING, " +
    "b BINARY, flag BOOLEAN, dt DATE, ts TIMESTAMP, dec DECIMAL(10, 2), " +
    "st STRUCT<x: INT, y: STRING>, arr ARRAY<INT>, c STRING COLLATE UTF8_LCASE, " +
    "t TINYINT, sm SMALLINT, ntz TIMESTAMP_NTZ")

  private def char(codePoint: Int): String = new String(Character.toChars(codePoint))

  /**
   * The predicates that Data Source V2 pushes for the filter, as in the analyzed plan with the
   * constants folded: the optimizer would rewrite some of them, such as NOT (x > 1).
   */
  private def predicates(filter: String, schema: StructType): Seq[Predicate] = {
    predicates(expr(filter), schema)
  }

  private def predicates(filter: Column, schema: StructType): Seq[Predicate] = {
    val df = spark.createDataFrame(Seq.empty[Row].asJava, schema)
    val condition = df.where(filter).queryExecution.analyzed.collectFirst {
      case Filter(condition, _) => condition
    }.get
    splitConjunctivePredicates(condition.transformUp {
      case e if e.foldable && !e.isInstanceOf[Literal] => Literal.create(e.eval(), e.dataType)
    }).flatMap(DataSourceV2Strategy.translateFilterV2)
  }

  private def domains(filter: String): Seq[String] = domains(expr(filter))

  private def domains(filter: Column): Seq[String] = {
    ColumnDomains.derive(predicates(filter, schema), schema).domains.map(_.toString)
  }

  test("comparisons, IN and null checks") {
    assert(domains("id > 5") == Seq("id: (5L, +inf)"))
    assert(domains("5 < id") == Seq("id: (5L, +inf)"))
    assert(domains("id >= 5 AND id < 10") == Seq("id: [5L, 10L)"))
    assert(domains("id <= 5") == Seq("id: (-inf, 5L]"))
    assert(domains("id = 5") == Seq("id: 5L"))
    assert(domains("id <> 5") == Seq("id: (-inf, 5L), (5L, +inf)"))
    assert(domains("id <=> 5") == Seq("id: 5L"))
    // x <=> v is false, not null, when x is null, so NOT (x <=> v) is true for null.
    assert(domains("NOT (id <=> 5)") == Seq("id: NULL, (-inf, 5L), (5L, +inf)"))
    assert(domains("id <=> NULL") == Seq("id: NULL"))
    assert(domains("NOT (id <=> NULL)") == Seq("id: ANY"))
    assert(domains("id IS NULL") == Seq("id: NULL"))
    // Data Source V2 translates TRUE and FALSE to AlwaysTrue and AlwaysFalse, which a nullable
    // flag keeps in IS TRUE and IS FALSE, as flag <=> TRUE and flag <=> FALSE.
    assert(domains("flag IS TRUE") == Seq("flag: true"))
    assert(domains("flag IS FALSE") == Seq("flag: false"))
    assert(domains("flag = TRUE") == Seq("flag: true"))
    assert(domains("flag IN (FALSE)") == Seq("flag: false"))
    assert(domains("id IS NOT NULL") == Seq("id: ANY"))
    assert(domains("id IN (3, 1, 2, 3)") == Seq("id: 1L, 2L, 3L"))
    assert(domains("id NOT IN (1, 3)") == Seq("id: (-inf, 1L), (1L, 3L), (3L, +inf)"))
    // Comparisons with null are null, and NOT (x IN (..., NULL)) is false or null: never true.
    assert(domains("id = NULL") == Seq("id: NONE"))
    assert(domains("NOT (id = NULL)") == Seq("id: NONE"))
    assert(domains("id IN (1, NULL)") == Seq("id: 1L"))
    assert(domains("NOT (id IN (1, NULL))") == Seq("id: NONE"))
    // x IN (), which only the DataFrame API builds, is never true: it is false, and null for null
    // with spark.sql.legacy.nullInEmptyListBehavior. So NOT (x IN ()) constrains no column.
    assert(domains(col("id").isin()) == Seq("id: NONE"))
    assert(domains(not(col("id").isin())).isEmpty)
    assert(domains(not(col("id").isInCollection(Nil)) && col("id") > 5) == Seq("id: (5L, +inf)"))
    assert(domains("id = 1 AND id = 2") == Seq("id: NONE"))
    // The domains of all the predicates, which are combined with AND, at most one per column.
    assert(domains("id > 5 AND i = 1 AND id < 8") == Seq("id: (5L, 8L)", "i: 1"))
    assert(domains("true").isEmpty)
    assert(ColumnDomains.derive(predicates("false", schema), schema).domains.isEmpty)
  }

  test("AND, OR and NOT") {
    assert(domains("id > 5 OR id < 0") == Seq("id: (-inf, 0L), (5L, +inf)"))
    assert(domains("id > 5 OR id > 3") == Seq("id: (3L, +inf)"))
    assert(domains("id >= 3 OR id = 3 OR id < 1") == Seq("id: (-inf, 1L), [3L, +inf)"))
    // [1, 2) and [2, 3] touch, and so do (-inf, 5) and [5, +inf), which then constrain id to not
    // be null only.
    assert(domains("(id >= 1 AND id < 2) OR (id >= 2 AND id <= 3)") == Seq("id: [1L, 3L]"))
    assert(domains("id < 5 OR id >= 5") == Seq("id: ANY"))
    assert(domains("id < 5 OR id >= 5 OR id IS NULL").isEmpty)
    // A column that only one side of OR constrains can have any value in the rows of the other.
    assert(domains("id > 5 OR i > 5").isEmpty)
    assert(domains("id > 5 AND (i > 1 OR id < 3)") == Seq("id: (5L, +inf)"))
    assert(domains("(id > 5 AND i = 1) OR (id < 0 AND i = 2)") ==
      Seq("id: (-inf, 0L), (5L, +inf)", "i: 1, 2"))
    // A side that matches no row does not widen the other.
    assert(domains("id = NULL OR i > 5") == Seq("i: (5, +inf)"))
    assert(domains("NOT (id > 5 OR i IS NULL)") == Seq("id: (-inf, 5L]", "i: ANY"))
    assert(domains("NOT (id > 5 AND i < 2)").isEmpty)
    assert(domains("NOT NOT (id > 5)") == Seq("id: (5L, +inf)"))
    // Predicates on other expressions constrain no column.
    assert(domains("id + 1 > 5").isEmpty)
    assert(domains("id = i").isEmpty)
    assert(domains("id + 1 > 5 AND id < 3") == Seq("id: (-inf, 3L)"))
    assert(domains("NOT (id + 1 > 5) AND id < 3") == Seq("id: (-inf, 3L)"))
  }

  test("NaN and -0.0") {
    // NaN is equal to NaN and greater than any other value, including positive infinity.
    assert(domains("d > 1.0") == Seq("d: NaN, (1.0D, +inf)"))
    assert(domains("d < 1.0") == Seq("d: (-inf, 1.0D)"))
    assert(domains("d <> 1.0") == Seq("d: NaN, (-inf, 1.0D), (1.0D, +inf)"))
    assert(domains("NOT (d < 1.0)") == Seq("d: NaN, [1.0D, +inf)"))
    assert(domains("d > CAST('Infinity' AS DOUBLE)") ==
      Seq("d: NaN, (CAST('Infinity' AS DOUBLE), +inf)"))
    assert(domains("d = CAST('NaN' AS DOUBLE)") == Seq("d: NaN"))
    assert(domains("d <> CAST('NaN' AS DOUBLE)") == Seq("d: ANY"))
    assert(domains("d > CAST('NaN' AS DOUBLE)") == Seq("d: NONE"))
    assert(domains("d >= CAST('NaN' AS DOUBLE)") == Seq("d: NaN"))
    assert(domains("d < CAST('NaN' AS DOUBLE)") == Seq("d: ANY"))
    assert(domains("d <= CAST('NaN' AS DOUBLE)") == Seq("d: NaN, ANY"))
    assert(domains("d IN (1.0, CAST('NaN' AS DOUBLE))") == Seq("d: NaN, 1.0D"))
    assert(domains("d NOT IN (1.0)") == Seq("d: NaN, (-inf, 1.0D), (1.0D, +inf)"))
    assert(domains("d IS NOT NULL") == Seq("d: NaN, ANY"))
    // -0.0 is equal to 0.0, which a data source may order after -0.0. The SQL literal -0.0 is a
    // decimal without a sign, so these are a double literal and a cast from a string, which keep
    // the sign of the zero.
    assert(domains("d = -0.0D") == Seq("d: 0.0D"))
    assert(domains("f > CAST('-0.0' AS FLOAT)") == Seq("f: NaN, (CAST('0.0' AS FLOAT), +inf)"))
    assert(domains("f = CAST('NaN' AS FLOAT)") == Seq("f: NaN"))
  }

  test("strings and binary values") {
    assert(domains("s > 'a'") == Seq("s: ('a', +inf)"))
    assert(domains("s IN ('b', 'a')") == Seq("s: 'a', 'b'"))
    assert(domains("startswith(s, 'ab')") == Seq("s: ['ab', 'ac')"))
    assert(domains("startswith(s, '')") == Seq("s: ANY"))
    // The strings that do not start with a prefix are not a range.
    assert(domains("NOT startswith(s, 'ab')") == Seq("s: ANY"))
    assert(domains("endswith(s, 'x') OR contains(s, 'x')").isEmpty)
    // A data source compares strings by their bytes: not those of a non-binary collation.
    assert(domains("c = 'a'").isEmpty)
    assert(domains("c IS NULL").isEmpty)
    // A string that is not valid UTF-8 cannot be a bound. The cast only produces such a string
    // when it does not validate its input (SPARK-54586).
    withSQLConf(SQLConf.LEGACY_CAST_BINARY_TO_STRING_ALLOW_INVALID_UTF8.key -> "true") {
      assert(domains("s = CAST(X'FF' AS STRING)").isEmpty)
    }
    assert(domains("b > X'7F'") == Seq("b: (X'7F', +inf)"))
    assert(domains("b IN (X'', X'0102')") == Seq("b: X'', X'0102'"))
  }

  test("the next prefix of the strings that start with a prefix") {
    def next(prefix: String): Option[String] =
      ColumnDomains.nextPrefix(UTF8String.fromString(prefix)).map(_.toString)
    assert(next("ab").contains("ac"))
    assert(next("a" + char(0x7F)).contains("a" + char(0x80)))
    // After the last code point before the surrogates comes the first one after them.
    assert(next("a" + char(0xD7FF)).contains("a" + char(0xE000)))
    assert(next("a" + char(0xFFFF)).contains("a" + char(0x10000)))
    // U+10FFFF is the largest code point.
    assert(next("a" + char(0x10FFFF) + char(0x10FFFF)).contains("b"))
    assert(next(char(0x10FFFF)).isEmpty)
    assert(domains(s"startswith(s, '${char(0x10FFFF)}')") == Seq(s"s: ['${char(0x10FFFF)}', +inf)"))
  }

  test("other types, and fields of structs") {
    assert(domains("flag") == Seq("flag: true"))
    assert(domains("dt >= DATE '2020-01-01'") == Seq("dt: [DATE '2020-01-01', +inf)"))
    assert(domains("ts < TIMESTAMP '2020-01-01 00:00:00'") ==
      Seq("ts: (-inf, TIMESTAMP '2020-01-01 00:00:00')"))
    assert(domains("dec = 1.5") == Seq("dec: 1.50BD"))
    assert(ColumnDomains.derive(predicates("st.x > 1", schema), schema).domains.map(_.path) ==
      Seq(Seq(10, 0)))
    // A field of a struct is null where the struct is null, which the statistics of its Arrow
    // child array may not count as nulls, so it only gets a domain without null.
    assert(domains("st.x > 1 AND st.y IS NULL") == Seq("st.x: (1, +inf)"))
    assert(domains("NOT (st.x <=> 1)").isEmpty)
    assert(domains("st.y IS NULL OR st.y = 'a'").isEmpty)
    assert(domains("st.y IS NULL AND st.y = 'a'") == Seq("st.y: NONE"))
    val nullable = predicates("st.y IS NULL", schema) ++ predicates("id > 1", schema)
    assert(ColumnDomains.derive(nullable, schema).pushedPredicates(Seq(true)).toSeq ==
      nullable.drop(1))
    // Arrays, maps and structs have other rules, such as nulls equal to each other inside them.
    assert(domains("arr IS NULL").isEmpty)
    assert(domains("st IS NOT NULL").isEmpty)
    assert(domains("size(arr) > 1").isEmpty)
    // The narrow integers and the timestamps without a time zone have domains of their own type.
    assert(domains("t = CAST(1 AS TINYINT)") == Seq("t: 1Y"))
    assert(domains("sm < CAST(10 AS SMALLINT)") == Seq("sm: (-inf, 10S)"))
    assert(domains("ntz >= TIMESTAMP_NTZ '2020-01-01 00:00:00'") ==
      Seq("ntz: [TIMESTAMP_NTZ '2020-01-01 00:00:00', +inf)"))
  }

  test("the narrow integers that the optimizer compares without a cast have domains") {
    // The analyzed plan compares CAST(t AS INT) = 1, which UnwrapCastInBinaryComparison rewrites
    // to t = 1Y, the predicate that Data Source V2 pushes for the optimized plan.
    val df = spark.createDataFrame(Seq.empty[Row].asJava, schema).where("t = 1 AND sm < 10")
    val condition = UnwrapCastInBinaryComparison(df.queryExecution.analyzed).collectFirst {
      case Filter(condition, _) => condition
    }.get
    val optimized =
      splitConjunctivePredicates(condition).flatMap(DataSourceV2Strategy.translateFilterV2)
    assert(ColumnDomains.derive(optimized, schema).domains.map(_.toString) ==
      Seq("t: 1Y", "sm: (-inf, 10S)"))
  }

  test("the pushed predicates are those whose domains are used") {
    val pushed = predicates("id > 5", schema) ++ predicates("i < 3", schema) ++
      predicates("id + 1 > 0", schema) ++ predicates("id < 9 OR i = 1", schema)
    val derived = ColumnDomains.derive(pushed, schema)
    assert(derived.domains.map(_.toString) == Seq("id: (5L, +inf)", "i: (-inf, 3)"))
    assert(derived.pushedPredicates(Seq(true, false)).toSeq == pushed.take(1))
    assert(derived.pushedPredicates(Seq(true, true)).toSeq == pushed.take(2))
  }

  test("an AND or an OR whose children are not two predicates constrains no column") {
    // Spark never translates such a predicate, but the public API can build one, which then gets
    // no domain, rather than a StackOverflowError.
    val id = FieldReference("id")
    val above = new Predicate(">", Array[V2Expression](id, LiteralValue(5L, LongType)))
    Seq("AND", "OR").foreach { name =>
      val malformed = new Predicate(name, Array[V2Expression](id, FieldReference("i")))
      val negated = new Predicate("NOT", Array[V2Expression](malformed))
      val single = new Predicate(name, Array[V2Expression](above))
      Seq(malformed, negated, single).foreach { predicate =>
        assert(ColumnDomains.derive(Seq(predicate), schema).domains.isEmpty, predicate)
      }
      // The other predicates of a chain keep their domains.
      val and = new Predicate("AND", Array[V2Expression](above, negated))
      assert(ColumnDomains.derive(Seq(and), schema).domains.map(_.toString) ==
        Seq("id: (5L, +inf)"))
      val or = new Predicate("OR", Array[V2Expression](above, malformed))
      assert(ColumnDomains.derive(Seq(or), schema).domains.isEmpty)
    }
  }

  /**
   * Checks that the domains have the values of all the rows for which Spark finds the filters
   * true: these filters, and random combinations of comparisons with AND, OR and NOT.
   */
  test("the domains have the values of the matching rows") {
    val testSchema = StructType.fromDDL("id INT, i INT, d DOUBLE, s STRING, f FLOAT, b BINARY, " +
      "dec DECIMAL(5, 2), dt DATE, st STRUCT<x: INT>")
    val (emoji, eAcute, replacement, max) = (char(0x1F600), char(0xE9), char(0xFFFD),
      char(0x10FFFF))
    def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray
    def decimal(value: String): java.math.BigDecimal = new java.math.BigDecimal(value)
    val rows = Seq(
      Row(0, 1, 0.0, "a", 0.1f, bytes(0x00), decimal("1.00"), Date.valueOf("2020-01-01"),
        Row(1)),
      Row(1, 2, -0.0, "", 1.5f, bytes(0x7F), decimal("-1.50"), Date.valueOf("1970-01-01"),
        null),
      Row(2, null, Double.NaN, eAcute, null, bytes(0x80), null, null, Row(null)),
      Row(3, 3, Double.PositiveInfinity, emoji, 0.1f, bytes(0xFF), decimal("999.99"),
        Date.valueOf("2020-01-02"), Row(3)),
      Row(4, 1, Double.NegativeInfinity, null, 0.5f, bytes(0x7F, 0x00), decimal("0.00"),
        Date.valueOf("1969-12-31"), Row(-1)),
      Row(5, null, 1.5, "ab", 2.0f, bytes(), decimal("-999.99"), Date.valueOf("2020-01-01"),
        null),
      Row(6, 2, null, "b" + eAcute, Float.NaN, null, decimal("1.01"), Date.valueOf("2000-02-29"),
        Row(0)),
      Row(7, 4, 2.5, replacement, 3.0f, bytes(0x01, 0x02), decimal("2.50"),
        Date.valueOf("2020-01-01"), Row(1)),
      Row(8, Int.MinValue, -1.0, "a" + max, -0.0f, bytes(0x61), decimal("0.01"),
        Date.valueOf("2021-06-15"), Row(Int.MinValue)),
      Row(9, Int.MaxValue, 0.5, "abc", Float.PositiveInfinity, bytes(0x61, 0x62),
        decimal("10.00"), Date.valueOf("1999-12-31"), Row(Int.MaxValue)))

    val fixed = Seq(
      "d = 0.0D", "d = -0.0D", "d < 0.0D", "d > 1.0D", "d >= 2.5D", "d <> 0.0D", "d <=> 0.0D",
      "d IN (0.0D, 1.5D)", "NOT (d > 1.0D)", "NOT (d < 1.0D)", "d IS NULL", "d IS NOT NULL",
      "d > CAST('Infinity' AS DOUBLE)", "d >= CAST('NaN' AS DOUBLE)", "f = CAST(0.1 AS FLOAT)",
      "f > CAST(0.1 AS FLOAT)", "f = CAST(-0.0 AS FLOAT)", "f < CAST('NaN' AS FLOAT)",
      "i = 1", "i = NULL", "i <=> NULL", "NOT (i <=> NULL)", "i IN (1, NULL)",
      "NOT (i IN (1, NULL))", "NOT (i IN (1, 3))", "i IS NULL OR d > 1.0D",
      "i > 1 AND d IS NOT NULL", "i < -2147483647 OR i > 2147483646",
      s"s = '$emoji'", s"s > '$replacement'", "s < 'b'", "startswith(s, 'a')",
      s"startswith(s, 'a$max')", "NOT startswith(s, 'ab')", s"s IN ('', '$eAcute')",
      "b > X'7F'", "b < X'80'", "b IN (X'', X'7F00')", "dec > 0", "dec <= -1.5",
      "dt < DATE '2000-01-01'", "dt IN (DATE '2020-01-01', NULL)", "(id > 3) = (id < 3)",
      "st.x = 1", "st.x IS NULL", "NOT (st.x <=> 1)", "st.x > 0 OR st.x < 0", "st IS NULL")

    // Random combinations of comparisons, with the values of the rows and edge values.
    val random = new Random(42)
    def pick[T](values: Seq[T]): T = values(random.nextInt(values.length))
    def sqlString(value: String): String = {
      "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    }
    val literals = Map(
      "id" -> Seq("-1", "0", "3", "5", "9", "10", "NULL"),
      "i" -> Seq("-1", "0", "1", "2", "3", "NULL", "2147483647", "-2147483648"),
      "d" -> Seq("0.0D", "-0.0D", "1.0D", "1.5D", "-1.0D", "CAST('NaN' AS DOUBLE)",
        "CAST('Infinity' AS DOUBLE)", "CAST('-Infinity' AS DOUBLE)", "NULL"),
      "f" -> Seq("CAST(0.1 AS FLOAT)", "CAST(-0.0 AS FLOAT)", "CAST(1.5 AS FLOAT)",
        "CAST('NaN' AS FLOAT)", "CAST('Infinity' AS FLOAT)", "NULL"),
      "s" -> (Seq("", "a", "ab", "abc", "b", eAcute, emoji, replacement, "a" + max)
        .map(sqlString) :+ "NULL"),
      "b" -> Seq("X''", "X'00'", "X'7F'", "X'80'", "X'FF'", "X'7F00'", "X'61'", "NULL"),
      "dec" -> Seq("CAST(0 AS DECIMAL(5, 2))", "CAST(1.5 AS DECIMAL(5, 2))",
        "CAST(-999.99 AS DECIMAL(5, 2))", "CAST(1.01 AS DECIMAL(5, 2))", "NULL"),
      "dt" -> Seq("DATE '2020-01-01'", "DATE '1970-01-01'", "DATE '2021-06-15'", "NULL"),
      "st.x" -> Seq("-1", "0", "1", "2147483647", "NULL"))
    val ops = Seq("=", "<>", "<=>", "<", "<=", ">", ">=")
    def leaf(): String = {
      val column = pick(literals.keys.toSeq.sorted)
      def value(): String = pick(literals(column))
      random.nextInt(8) match {
        case 0 => s"$column IS NULL"
        case 1 => s"$column IS NOT NULL"
        case 2 => s"$column IN (${Seq.fill(1 + random.nextInt(3))(value()).mkString(", ")})"
        case 3 if column == "s" => s"startswith(s, ${pick(literals("s").init)})"
        case 4 if column == "s" => s"endswith(s, ${pick(literals("s").init)})"
        case 5 => s"${value()} ${pick(ops)} $column"
        case _ => s"$column ${pick(ops)} ${value()}"
      }
    }
    def filter(depth: Int): String = {
      if (depth == 0 || random.nextInt(3) == 0) {
        leaf()
      } else {
        random.nextInt(3) match {
          case 0 => s"(${filter(depth - 1)}) AND (${filter(depth - 1)})"
          case 1 => s"(${filter(depth - 1)}) OR (${filter(depth - 1)})"
          case _ => s"NOT (${filter(depth - 1)})"
        }
      }
    }
    // x IN (), which only the DataFrame API builds.
    val emptyLists = Seq(col("i").isin(), not(col("i").isin()), not(col("st.x").isin()),
      not(col("d").isin()) && col("id") > 3, col("i").isin() || col("i").isNull)
    val filters = (fixed ++ Seq.fill(400)(filter(3))).map(expr) ++ emptyLists

    // The value of a column, or of a field of a struct, which is null where a struct on its path
    // is null.
    def valueAt(row: InternalRow, path: Seq[Int], schema: StructType): Any = {
      val dataType = schema.fields(path.head).dataType
      if (row.isNullAt(path.head)) {
        null
      } else if (path.length == 1) {
        row.get(path.head, dataType)
      } else {
        val struct = dataType.asInstanceOf[StructType]
        valueAt(row.getStruct(path.head, struct.length), path.tail, struct)
      }
    }
    val toInternal = CatalystTypeConverters.createToCatalystConverter(testSchema)
    val internalRows = rows.map(toInternal(_).asInstanceOf[InternalRow])
    // Evaluates all the filters in one job, with the semantics of Spark SQL, and returns how many
    // of them constrain a column.
    def check(filters: Seq[Column]): Int = {
      val df = spark.createDataFrame(rows.asJava, testSchema)
      val results = df.select(filters.zipWithIndex.map { case (f, i) => f.as(s"f$i") }: _*)
        .collect()
      filters.zipWithIndex.count { case (filter, i) =>
        val domains = ColumnDomains.derive(predicates(filter, testSchema), testSchema).domains
        rows.zip(internalRows).zip(results).foreach { case ((row, internalRow), result) =>
          if (!result.isNullAt(i) && result.getBoolean(i)) {
            domains.foreach { domain =>
              assert(domain.contains(valueAt(internalRow, domain.path, testSchema)),
                s"The row $row matches $filter, but $domain does not have its value.")
            }
          }
        }
        domains.nonEmpty
      }
    }
    val constrained = check(filters)
    // Most filters constrain a column.
    assert(constrained > filters.length / 2, s"$constrained of ${filters.length} filters")
    // x IN () is null for null with the legacy behavior.
    withSQLConf(SQLConf.LEGACY_NULL_IN_EMPTY_LIST_BEHAVIOR.key -> "true") {
      check(emptyLists)
    }
  }

  test("the domains of long chains of ORs, and of IN lists with other columns") {
    // The DataFrame API builds a left-deep chain of ORs with reduce(_ || _), whose disjuncts are
    // merged at once: it takes a fraction of a second here, and far longer when each OR merges the
    // ranges of the ones before it.
    val id = FieldReference("id")
    val values = (0L until 20000L).map(LiteralValue(_, LongType))
    val chain = values.map { value =>
      new Predicate("=", Array[V2Expression](id, value))
    }.reduce[Predicate]((left, right) => new Predicate("OR", Array[V2Expression](left, right)))
    val in = new Predicate("IN", (id +: values).toArray[V2Expression])
    failAfter(20.seconds) {
      assert(ColumnDomains.derive(Seq(chain), schema).domains ==
        ColumnDomains.derive(Seq(in), schema).domains)
    }
    // NOT of a chain of ANDs is a chain of ORs too.
    val negatedAnds = new Predicate("NOT", Array[V2Expression](values.take(3).map { value =>
      new Predicate("<>", Array[V2Expression](id, value))
    }.reduce[Predicate]((left, right) => new Predicate("AND", Array[V2Expression](left, right)))))
    assert(ColumnDomains.derive(Seq(negatedAnds), schema).domains.map(_.toString) ==
      Seq("id: 0L, 1L, 2L"))
    // Combining the domain of an IN list with those of five other columns takes time proportional
    // to the number of values.
    val others = Seq("i", "d", "f", "dt", "dec").map { name =>
      new Predicate("IS_NOT_NULL", Array[V2Expression](FieldReference(name)))
    }
    failAfter(20.seconds) {
      assert(ColumnDomains.derive(in +: others, schema).domains.length == 6)
    }
  }

  test("the domains of long chains of ANDs") {
    // Data Source V2 pushes one predicate for each conjunct of x <> v, which the DataFrame API
    // builds with reduce(_ && _), and one chain for those under an OR, or under NOT as a chain of
    // ORs. Their gaps are intersected as a balanced tree: it takes a fraction of a second here,
    // and far longer when each conjunct is intersected with the ranges of the ones before it.
    val id = FieldReference("id")
    val values = (0L until 50000L).map(LiteralValue(_, LongType))
    val conjuncts = values.map(value => new Predicate("<>", Array[V2Expression](id, value)))
    val chain = conjuncts.reduce[Predicate] { (left, right) =>
      new Predicate("AND", Array[V2Expression](left, right))
    }
    val notOrs = new Predicate("NOT", Array[V2Expression](values.map { value =>
      new Predicate("=", Array[V2Expression](id, value))
    }.reduce[Predicate]((left, right) => new Predicate("OR", Array[V2Expression](left, right)))))
    val notIn = new Predicate("NOT",
      Array[V2Expression](new Predicate("IN", (id +: values).toArray[V2Expression])))
    failAfter(20.seconds) {
      val gaps = ColumnDomains.derive(Seq(notIn), schema).domains
      assert(gaps.map(_.ranges.get.length) == Seq(50001))
      assert(ColumnDomains.derive(conjuncts, schema).domains == gaps)
      assert(ColumnDomains.derive(Seq(chain), schema).domains == gaps)
      assert(ColumnDomains.derive(Seq(notOrs), schema).domains == gaps)
      // A chain of ANDs under an OR is combined the same way.
      val other = new Predicate("=", Array[V2Expression](id, LiteralValue(-1L, LongType)))
      val or = new Predicate("OR", Array[V2Expression](chain, other))
      assert(ColumnDomains.derive(Seq(or), schema).domains.map(_.ranges.get.length) ==
        Seq(50001))
    }
  }

  test("the domains of long IN lists") {
    // OptimizeIn turns a long IN list into an InSet, which Data Source V2 pushes as an IN. The
    // ranges of IN, and those of NOT IN, are intersected with the range of the other predicate in
    // a linear sweep: it takes a fraction of a second here, and more than a minute when it walks
    // lists of ranges by index.
    val id = FieldReference("id")
    val values = (0L until 200000L by 2).map(LiteralValue(_, LongType))
    val in = new Predicate("IN", (id +: values).toArray[V2Expression])
    val notIn = new Predicate("NOT", Array[V2Expression](in))
    val above = new Predicate(">", Array[V2Expression](id, LiteralValue(100L, LongType)))
    failAfter(20.seconds) {
      val points = ColumnDomains.derive(Seq(in, above), schema).domains.map(_.ranges.get)
      assert(points.map(_.length) == Seq(99949))
      assert(points.head.head == ValueRange(Some(102L), lowInclusive = true, Some(102L),
        highInclusive = true))
      val gaps = ColumnDomains.derive(Seq(above, notIn), schema).domains.map(_.ranges.get)
      assert(gaps.map(_.length) == Seq(99950))
      assert(gaps.head.head == ValueRange(Some(100L), lowInclusive = false, Some(102L),
        highInclusive = false))
      assert(gaps.head.last == ValueRange(Some(199998L), lowInclusive = false, None,
        highInclusive = false))
    }
  }
}
