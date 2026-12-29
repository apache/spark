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

import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

/**
 * Tests for the common type of OBJECT values in conditional expressions, inline tables, IN and
 * functions (SPARK-62177). The plans are validated after each rule, which is the default in tests.
 */
class SqlObjectCommonTypeSuite extends QueryTest with SharedSparkSession {

  private val fixedPoint = Seq(
    SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false")
  private val singlePass = Seq(
    SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true")

  private def withObjectConf(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = Seq(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.PLAN_CHANGE_VALIDATION.key -> "true")
    withSQLConf(conf ++ pairs: _*)(f)
  }

  /** Runs `f` with both analyzers and both type coercions. */
  private def withEachAnalyzer(f: => Unit): Unit = {
    for (analyzer <- Seq(fixedPoint, singlePass); ansi <- Seq("true", "false")) {
      withClue(s"$analyzer, ANSI $ansi: ") {
        withObjectConf(analyzer :+ (SQLConf.ANSI_ENABLED.key -> ansi): _*)(f)
      }
    }
  }

  private def a(dataType: DataType, nullable: Boolean = true): SqlObjectType =
    SqlObjectType(Array(StructField("a", dataType, nullable)))

  private def checkQuery(query: String, dataType: DataType, expected: Any*): Unit =
    withClue(s"$query: ") {
      val df = sql(query)
      assert(df.schema.head.dataType === dataType)
      // `df` is analyzed. `checkAnswer` adds operators that the single-pass analyzer rejects.
      withSQLConf(fixedPoint: _*)(checkAnswer(df, expected.map(Row(_))))
    }

  private def checkFails(query: String, condition: String): Unit = {
    val e = intercept[AnalysisException](sql(query).collect())
    assert(e.getCondition === condition, query)
  }

  // `x` and `y` are nullable, but `x` is not after the filter `x IS NOT NULL`.
  private val t = "VALUES (1L, 2L), (NULL, 3L), (4L, NULL) AS t(x, y)"

  test("SPARK-62177: each attribute is widened on its own") {
    val (left, right) = ("object('a', 1, 'b', 2L)", "object('A', 3L, 'b', CAST(NULL AS INT))")
    val common = SqlObjectType(
      Array(StructField("a", LongType, nullable = false), StructField("b", LongType)))
    val (l, r) = (Row(1L, 2L), Row(3L, null))
    withEachAnalyzer {
      checkQuery(s"SELECT IF(id = 0, $left, $right) FROM range(2)", common, l, r)
      checkQuery(s"SELECT CASE id WHEN 0 THEN $left WHEN 1 THEN $right END FROM range(3)",
        common, l, r, null)
      checkQuery(s"SELECT coalesce(NULL, $left, $right)", common, l)
      checkQuery(s"SELECT nvl($left, $right)", common, l)
      checkQuery(s"SELECT nvl2(NULL, $left, $right)", common, r)
      checkQuery(s"SELECT decode(id, 0, $left, $right) FROM range(2)", common, l, r)
      checkQuery(s"SELECT * FROM VALUES ($left), ($right), (NULL) AS v(o)", common, l, r, null)
      checkQuery(s"SELECT greatest($left, $right)", common, r)
      checkQuery(s"SELECT least($left, $right)", common, l)
      checkQuery(s"SELECT array($left, $right)", ArrayType(common, false), Seq(l, r))
      checkQuery(s"SELECT map(1, $left, 2, $right)",
        MapType(IntegerType, common, false), Map(1 -> l, 2 -> r))
      checkQuery(s"SELECT map($left, 1, $right, 2)",
        MapType(common, IntegerType, false), Map(l -> 1, r -> 2))
      checkQuery(s"SELECT concat(array($left), array($right))",
        ArrayType(common, false), Seq(l, r))
      checkQuery(s"SELECT map_concat(map(1, $left), map(2, $right))",
        MapType(IntegerType, common, false), Map(1 -> l, 2 -> r))
      // The names are the ones of the first value.
      checkQuery(s"SELECT coalesce($right, $left)",
        SqlObjectType(common.fields.updated(0, common.fields.head.copy(name = "A"))), r)
    }
  }

  test("SPARK-62177: a STRING attribute widens as in a STRUCT") {
    val query = "SELECT coalesce(object('a', '1'), object('a', 2))"
    withObjectConf()(checkQuery(query, a(LongType), Row(1L)))
    withObjectConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkQuery(query, a(StringType, nullable = false), Row("1"))
    }
  }

  test("SPARK-62177: OBJECT values nested in other types") {
    val expected = a(LongType)
    def struct(dataType: DataType): Array[StructField] =
      Array(StructField("n", dataType, nullable = false))
    val cases = Seq[(String => String, DataType, Any => Any)](
      (v => s"array($v)", ArrayType(expected, containsNull = false), Seq(_)),
      (v => s"map('k', $v)", MapType(StringType, expected, valueContainsNull = false),
        v => Map("k" -> v)),
      (v => s"named_struct('n', $v)", StructType(struct(expected)), Row(_)),
      (v => s"object('n', $v)", SqlObjectType(struct(expected)), Row(_)),
      (v => s"object('n', array(named_struct('n', $v)))",
        SqlObjectType(struct(ArrayType(StructType(struct(expected)), containsNull = false))),
        v => Row(Seq(Row(v)))))
    withEachAnalyzer {
      cases.foreach { case (wrap, dataType, value) =>
        val (l, r) = (wrap("object('a', 1)"), wrap("object('a', CAST(NULL AS BIGINT))"))
        val (one, nul) = (value(Row(1L)), value(Row(null)))
        checkQuery(s"SELECT IF(id = 0, $l, $r) FROM range(2)", dataType, one, nul)
        checkQuery(s"SELECT coalesce($r, $l)", dataType, nul)
        checkQuery(s"SELECT array($l, $r)", ArrayType(dataType, false), Seq(one, nul))
        checkQuery(s"SELECT o FROM VALUES ($l, 1), ($r, 1) AS v(o, i)", dataType, one, nul)
      }
    }
  }

  test("SPARK-62177: a filter makes the attribute of one value NOT NULL") {
    val (l, r) = ("object('a', x)", "object('a', y)")
    val array = ArrayType(a(LongType), containsNull = false)
    withObjectConf() {
      Seq("true", "false").foreach { codegen =>
        withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
          def check(e: String, dataType: DataType, expected: Any*): Unit = {
            checkQuery(s"SELECT $e FROM $t WHERE x IS NOT NULL", dataType, expected: _*)
          }
          check(s"coalesce($l, $r)", a(LongType), Row(1L), Row(4L))
          check(s"IF(x = 4, $r, $l)", a(LongType), Row(1L), Row(null))
          check(s"CASE WHEN x = 1 THEN $l ELSE $r END", a(LongType), Row(1L), Row(null))
          check(s"greatest($l, $r)", a(LongType), Row(2L), Row(4L))
          check(s"array($l, $r)", array, Seq(Row(1L), Row(2L)), Seq(Row(4L), Row(null)))
          check(s"map(1, $l, 2, $r)", MapType(IntegerType, a(LongType), false),
            Map(1 -> Row(1L), 2 -> Row(2L)), Map(1 -> Row(4L), 2 -> Row(null)))
          check(s"concat(array($l), array($r))", array,
            Seq(Row(1L), Row(2L)), Seq(Row(4L), Row(null)))
          check(s"array_union(array($l), array($r))", array,
            Seq(Row(1L), Row(2L)), Seq(Row(4L), Row(null)))
          check(s"array_insert(array($l), 1, $r)", ArrayType(a(LongType)),
            Seq(Row(2L), Row(1L)), Seq(Row(null), Row(4L)))
          check(s"array_except(array($l), array($r))", array, Seq(Row(1L)), Seq(Row(4L)))
          check(s"$l IN ($r, object('a', 1L))", BooleanType, true, false)
          check(s"lag($l, 1, $r) OVER (ORDER BY x)", a(LongType), Row(2L), Row(1L))
          check("coalesce(object('s', struct(x)), object('s', struct(y AS x)))",
            SqlObjectType(Array(StructField(
              "s", new StructType().add("x", LongType), nullable = false))),
            Row(Row(1L)), Row(Row(4L)))
        }
      }
    }
  }

  test("SPARK-62177: a filter over a view and an outer join") {
    withTempView("v") {
      withObjectConf() {
        sql(s"CREATE TEMPORARY VIEW v AS SELECT object('a', x) AS o, x, y FROM $t")
        checkQuery("SELECT coalesce(o, object('a', y)) FROM v WHERE x IS NOT NULL",
          a(LongType), Row(1L), Row(4L))
        checkQuery("SELECT o FROM v WHERE o.a > 1", a(LongType), Row(4L))
        checkQuery("SELECT IF(id = 0, object('a', id), o) FROM range(2) LEFT JOIN v ON id = x " +
          "WHERE id = 0 OR o.a IS NOT NULL", a(LongType), Row(0L), Row(1L))
        // The filter turns the outer join into an inner join.
        checkQuery("SELECT coalesce(object('a', r.id), object('a', l.id)) FROM range(3) l " +
          "LEFT JOIN range(1, 3) r ON l.id = r.id WHERE r.id >= 0",
          a(LongType), Row(1L), Row(2L))
      }
    }
  }

  test("SPARK-62177: count(DISTINCT) of an expression over OBJECT values") {
    withEachAnalyzer {
      val expressions = Seq(
        "IF(id > 1, object('a', id), object('a', 1L))" -> 3L,
        "array(object('a', id), object('a', 1L))" -> 4L,
        "coalesce(object('a', id), object('a', 1L))" -> 4L)
      expressions.foreach { case (e, count) =>
        checkQuery(s"SELECT count(DISTINCT $e) FROM range(4)", LongType, count)
      }
      // More than one DISTINCT uses RewriteDistinctAggregates.
      checkQuery(expressions.map(e => s"count(DISTINCT ${e._1})")
        .mkString("SELECT array(", ", ", ", count(DISTINCT id % 2)) FROM range(4)"),
        ArrayType(LongType, containsNull = false), Seq(3L, 4L, 4L, 2L))
    }
  }

  test("SPARK-62177: the optimizer makes an attribute or a nested field NOT NULL") {
    def nested(dataType: DataType, nullable: Boolean = false): SqlObjectType =
      SqlObjectType(Array(StructField("s", dataType, nullable)))
    val struct = new StructType().add("x", LongType)
    withEachAnalyzer {
      checkQuery("SELECT object('a', nullif(id, NULL)) FROM range(2)",
        a(LongType), Row(0L), Row(1L))
      // SimplifyCasts removes a cast that only makes a field nullable.
      checkQuery("SELECT object('s', CAST(named_struct('x', id) AS STRUCT<x: BIGINT>)) " +
        "FROM range(2)", nested(struct), Row(Row(0L)), Row(Row(1L)))
      checkQuery("SELECT object('s', CAST(array(id) AS ARRAY<BIGINT>)) FROM range(1)",
        nested(ArrayType(LongType)), Row(Seq(0L)))
      checkQuery("SELECT coalesce(object('s', CAST(named_struct('x', id) AS STRUCT<x: BIGINT>)), " +
        "object('s', named_struct('x', nullif(id, 0)))) FROM range(1)",
        nested(struct), Row(Row(0L)))
    }
  }

  test("SPARK-62177: optimizer rules that rewrite conditional expressions") {
    withEachAnalyzer {
      // SimplifyConditionals
      checkQuery("SELECT IF(true, object('a', id), object('a', NULL)) FROM range(1)",
        a(LongType), Row(0L))
      checkQuery("SELECT CASE WHEN false THEN object('a', NULL) WHEN id = 0 THEN object('a', id) " +
        "WHEN true THEN object('a', 5) ELSE object('a', NULL) END FROM range(2)",
        a(LongType), Row(0L), Row(5L))
      // PushFoldableIntoBranches
      checkQuery("SELECT IF(id = 0, object('a', 1), object('a', NULL)) = object('a', 1L) " +
        "FROM range(2)", BooleanType, true, false)
      checkQuery("SELECT IF(id = 0, object('a', 1), object('a', NULL)).a + 1 FROM range(2)",
        IntegerType, 2, null)
      // ReplaceNullWithFalseInPredicate
      checkQuery("SELECT id FROM range(3) WHERE IF(object('a', id) = object('a', 1), true, NULL)",
        LongType, 1L)
      checkQuery("SELECT id FROM range(3) WHERE " +
        "IF(id > 1, object('a', id), object('a', NULL)) = object('a', 2)", LongType, 2L)
    }
  }

  test("SPARK-62177: PIVOT, UNPIVOT and transpose") {
    // The single-pass analyzer does not support these.
    withObjectConf() {
      checkAnswer(
        sql("SELECT * FROM (SELECT IF(id > 1, object('a', id), object('a', NULL)) AS o, " +
          "id % 2 AS k FROM range(4)) PIVOT (max(o) AS m, count(o) AS c FOR k IN (0, 1))"),
        Row(Row(2L), 2L, Row(3L), 2L))
      checkAnswer(
        sql("SELECT o, typeof(o) FROM (SELECT object('a', 1) AS x, object('a', 2L) AS y, " +
          "object('a', nullif(3, 3)) AS z) UNPIVOT (o FOR k IN (x, y, z))"),
        Seq(Row(1L), Row(2L), Row(null)).map(Row(_, "object<a:bigint>")))
      checkAnswer(
        sql("SELECT 'k' AS i, object('a', 1) AS x, object('a', nullif(2L, 2L)) AS y").transpose(),
        Seq(Row("x", Row(1L)), Row("y", Row(null))))
    }
  }

  test("SPARK-62177: IN with a list and a subquery") {
    withEachAnalyzer {
      checkQuery("SELECT object('a', id) IN (object('a', 1), object('a', NULL)) FROM range(2)",
        BooleanType, false, true)
      // OptimizeIn turns a long list of literals into a set.
      checkQuery((0 to 20).map(i => s"object('a', $i)")
        .mkString("SELECT object('a', id) IN (", ", ", ", object('a', NULL)) FROM range(20, 22)"),
        BooleanType, true, false)
      checkQuery("SELECT object('a', id) IN (SELECT object('A', CAST(id AS INT)) FROM range(1)) " +
        "FROM range(2)", BooleanType, true, false)
      checkQuery(s"SELECT id FROM range(5) WHERE object('a', id) IN " +
        s"(SELECT object('a', x) FROM $t)", LongType, 1L, 4L)
    }
  }

  test("SPARK-62177: array and map functions with an argument of the element or key type") {
    val nullableElements = ArrayType(a(LongType))
    withEachAnalyzer {
      Seq("object('a', 1L)", "object('A', nullif(1L, 0L))").foreach { v =>
        checkQuery(s"SELECT array_contains(array(object('a', 1)), $v)", BooleanType, true)
        checkQuery(s"SELECT array_position(array(object('a', 1)), $v)", LongType, 1L)
        checkQuery(s"SELECT arrays_overlap(array(object('a', 1)), array($v))", BooleanType, true)
        checkQuery(s"SELECT map_contains_key(map($v, 1), object('a', 1))", BooleanType, true)
        checkQuery(s"SELECT element_at(map($v, 1), object('a', 1))", IntegerType, 1)
        checkQuery(s"SELECT map($v, 1)[object('a', 1)]", IntegerType, 1)
        checkQuery(s"SELECT size(array_intersect(array(object('a', 1)), array($v)))",
          IntegerType, 1)
        checkQuery(s"SELECT map_zip_with(map(object('a', 1), 1), map($v, 2), (k, x, y) -> x + y)" +
          "[object('a', 1)]", IntegerType, 3)
      }
      // The result can hold the NULL of the element.
      val nul = "object('a', CAST(NULL AS BIGINT))"
      checkQuery(s"SELECT array_append(array(object('a', 1)), $nul)",
        nullableElements, Seq(Row(1L), Row(null)))
      checkQuery(s"SELECT array_prepend(array(object('a', 1)), $nul)",
        nullableElements, Seq(Row(null), Row(1L)))
      checkQuery(s"SELECT array_insert(array(object('a', 1)), 1, $nul)",
        nullableElements, Seq(Row(null), Row(1L)))
      checkQuery(s"SELECT array_union(array(object('a', 1)), array($nul))",
        ArrayType(a(LongType), containsNull = false), Seq(Row(1L), Row(null)))
    }
  }

  test("SPARK-62177: the default of lag and lead") {
    // The single-pass analyzer does not support these functions with an OVER clause.
    Seq("true", "false").foreach { ansi =>
      withObjectConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        def check(value: String, default: String, dataType: DataType, expected: Any*): Unit = {
          Seq("lag" -> "id", "lead" -> "id DESC").foreach { case (f, order) =>
            checkQuery(s"SELECT $f($value, 1, $default) OVER (ORDER BY $order) FROM range(2)",
              dataType, expected: _*)
          }
        }
        check("object('a', id)", "object('a', NULL)", a(LongType), Row(null), Row(0L))
        check("object('a', id)", "object('a', nullif(1L, 1L))", a(LongType), Row(null), Row(0L))
        check("object('a', CAST(id AS INT))", "object('A', 7L)", a(LongType, nullable = false),
          Row(7L), Row(0L))
        check("object('a', id)", "NULL", a(LongType, nullable = false), null, Row(0L))
        checkFails(
          "SELECT lag(object('a', id), 1, object('b', id)) OVER (ORDER BY id) FROM range(2)",
          "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
      }
    }
  }

  test("SPARK-62177: results of SQL functions that differ in nullability") {
    withObjectConf() {
      withUserDefinedFunction("not_null" -> true, "nullable" -> true) {
        sql("CREATE TEMPORARY FUNCTION not_null(i BIGINT) RETURNS OBJECT<a BIGINT NOT NULL> " +
          "RETURN object('a', coalesce(i, 0L))")
        sql("CREATE TEMPORARY FUNCTION nullable(i BIGINT) RETURNS OBJECT<a BIGINT> " +
          "RETURN object('a', i)")
        val (l, r) = ("not_null(id)", "nullable(nullif(id, 1L))")
        checkQuery(s"SELECT IF(id = 0, $l, $r) FROM range(2)", a(LongType), Row(0L), Row(null))
        checkQuery(s"SELECT CASE WHEN id = 1 THEN $l ELSE $r END FROM range(2)",
          a(LongType), Row(0L), Row(1L))
        checkQuery(s"SELECT coalesce($r, $l) FROM range(2)", a(LongType), Row(0L), Row(null))
        checkQuery(s"SELECT array($l, $r) FROM range(1, 2)",
          ArrayType(a(LongType), containsNull = false), Seq(Row(1L), Row(null)))
        checkQuery(s"SELECT $l FROM range(1) UNION ALL SELECT $r FROM range(1, 2)",
          a(LongType), Row(0L), Row(null))
        // An inline table cannot call a SQL function, but it can have the same types.
        checkQuery("SELECT * FROM VALUES (CAST(object('a', 1) AS OBJECT<a BIGINT NOT NULL>)), " +
          "(CAST(object('a', NULL) AS OBJECT<a BIGINT>)) AS v(o)",
          a(LongType), Row(1L), Row(null))
      }
    }
  }

  test("SPARK-62177: names, order and number of the attributes must match") {
    val diffTypes = "DATATYPE_MISMATCH.DATA_DIFF_TYPES"
    val inlineTable = "INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE"
    def checkAllFail(left: String, right: String): Unit = {
      Seq(left -> right, right -> left).foreach { case (l, r) =>
        checkFails(s"SELECT IF(true, $l, $r)", diffTypes)
        checkFails(s"SELECT CASE WHEN true THEN $l ELSE $r END", diffTypes)
        checkFails(s"SELECT coalesce($l, $r)", diffTypes)
        checkFails(s"SELECT array($l, $r)", diffTypes)
        checkFails(s"SELECT greatest($l, $r)", diffTypes)
        checkFails(s"SELECT $l IN ($r)", diffTypes)
        checkFails(s"SELECT map(1, $l, 2, $r)", "DATATYPE_MISMATCH.CREATE_MAP_VALUE_DIFF_TYPES")
        checkFails(s"SELECT array_append(array($l), $r)",
          "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES")
        checkFails(s"SELECT * FROM VALUES ($l), ($r) AS v(o)", inlineTable)
      }
    }
    withEachAnalyzer {
      checkAllFail("object('a', 1)", "object('b', 1)")
      checkAllFail("object('a', 1, 'b', 1)", "object('b', 1, 'a', 1)")
      checkAllFail("object('a', 1, 'b', 1)", "object('a', 1)")
      checkAllFail("object('a', 1)", "named_struct('a', 1)")
      checkAllFail("object('a', 1)", "object('a', DATE'2020-01-01')")
      checkAllFail("array(object('a', 1))", "array(object('b', 1))")
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        checkAllFail("object('a', 1)", "object('A', 1)")
      }
    }
  }

  test("SPARK-62177: a view stays valid when the case sensitivity changes") {
    withTempView("v") {
      withObjectConf() {
        sql("CREATE TEMPORARY VIEW v AS SELECT coalesce(object('a', 1), object('A', 2L)) AS o, " +
          "array(object('a', 1), object('A', 2)) AS l")
      }
      withObjectConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        checkAnswer(sql("SELECT o.a, l[1].a FROM v"), Row(1L, 2))
      }
    }
  }

  test("SPARK-62177: an ASOF JOIN still needs OBJECT operands of the same type") {
    withObjectConf(SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true") {
      def query(l: String, r: String): String =
        s"SELECT l.id FROM range(2) l ASOF JOIN range(2) r MATCH_CONDITION ($l >= $r)"
      val (l, r) = ("object('a', l.id)", "object('a', CAST(r.id AS INT))")
      checkQuery(query(l, "object('a', r.id)"), LongType, 0L, 1L)
      checkFails(query(l, r), "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE")
      checkFails(query(s"array($l)", s"array($r)"), "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE")
    }
  }
}
