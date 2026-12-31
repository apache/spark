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

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.resolver.ResolverRunner
import org.apache.spark.sql.connector.catalog.{Identifier, InMemoryCatalog}
import org.apache.spark.sql.connector.catalog.functions.{AggregateFunction, BoundFunction, ScalarFunction, UnboundFunction}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

/**
 * Tests for the common type of OBJECT values in conditional expressions, inline tables, IN and
 * functions (SPARK-62177). The plans are validated after each rule, which is the default in tests.
 */
class SqlObjectCommonTypeSuite extends QueryTest with SharedSparkSession {

  // In tests, the default is a tentative run of the single-pass analyzer.
  private def analyzer(singlePass: Boolean): Seq[(String, String)] = Seq(
    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
    SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString)

  /** Runs `f` with the fixed-point analyzer, unless `pairs` selects the other one. */
  private def withObjectConf(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = Seq(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.PLAN_CHANGE_VALIDATION.key -> "true") ++ analyzer(singlePass = false)
    withSQLConf(conf ++ pairs: _*)(f)
  }

  /** Runs `f` with both analyzers and both type coercions. */
  private def withEachAnalyzer(f: => Unit): Unit = {
    for (singlePass <- Seq(true, false); ansi <- Seq("true", "false")) {
      withClue(s"single-pass $singlePass, ANSI $ansi: ") {
        withObjectConf(analyzer(singlePass) :+ (SQLConf.ANSI_ENABLED.key -> ansi): _*) {
          val usedSinglePass = sql("SELECT coalesce(object('a', 1), object('a', 1L))")
            .queryExecution.analyzed.getTagValue(ResolverRunner.SINGLE_PASS_ANALYSIS_MARKER)
          assert(usedSinglePass.contains(true) === singlePass)
          f
        }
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
      withSQLConf(analyzer(singlePass = false): _*)(checkAnswer(df, expected.map(Row(_))))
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
    withEachAnalyzer {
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
          check(s"map($l, 7)[$r]", IntegerType, null, null)
          check(s"element_at(map($l, 7), $r)", IntegerType, null, null)
          check(s"map_zip_with(map($l, 1), map($r, 2), (k, v, w) -> v)[$l]", IntegerType, 1, 1)
          check(s"aggregate(array(y), $l, (acc, e) -> object('a', e))", a(LongType),
            Row(2L), Row(null))
          if (!SQLConf.get.getConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED)) {
            // The single-pass analyzer does not support this.
            check(s"lag($l, 1, $r) OVER (ORDER BY x)", a(LongType), Row(2L), Row(1L))
          }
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
      // The optimizer makes the attribute of the value NOT NULL.
      checkQuery(s"SELECT id FROM range(5) WHERE object('a', nullif(id, NULL)) IN " +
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
        checkQuery(s"SELECT map(object('a', 1), 1)[$v]", IntegerType, 1)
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

  test("SPARK-62177: array and map functions with attributes that differ only in nullability") {
    // The attribute of `l` is NOT NULL. The one of `r` is NULL in the first row, where `l` has 0.
    val (l, r) = ("object('a', id)", "object('a', nullif(id, 0L))")
    val (notNull, nullable) = (a(LongType, nullable = false), a(LongType))
    def check(expr: String, dataType: DataType, expected: Any*): Unit =
      checkQuery(s"SELECT $expr FROM range(2)", dataType, expected: _*)
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { mode =>
      withEachAnalyzer {
        withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString) {
          Seq(l -> r, r -> l).foreach { case (x, y) =>
            check(s"array_contains(array($x), $y)", BooleanType, false, true)
            check(s"array_position(array($x), $y)", LongType, 0L, 1L)
            check(s"arrays_overlap(array($x), array($y))", BooleanType, false, true)
            check(s"size(array_intersect(array($x), array($y)))", IntegerType, 0, 1)
            check(s"map_contains_key(map($x, 'v'), $y)", BooleanType, false, true)
            check(s"element_at(map($x, 'v'), $y)", StringType, null, "v")
            check(s"map($x, 'v')[$y]", StringType, null, "v")
          }
          // These return only elements of the first array.
          val rest = ArrayType(notNull, containsNull = false)
          check(s"array_remove(array($l), $r)", rest, Seq(Row(0L)), Seq())
          check(s"array_except(array($l), array($r))", rest, Seq(Row(0L)), Seq())
          // The results of these can hold the NULL.
          check(s"array_append(array($l), $r)", ArrayType(nullable),
            Seq(Row(0L), Row(null)), Seq(Row(1L), Row(1L)))
          check(s"array_prepend(array($l), $r)", ArrayType(nullable),
            Seq(Row(null), Row(0L)), Seq(Row(1L), Row(1L)))
          check(s"array_insert(array($l), 1, $r)", ArrayType(nullable),
            Seq(Row(null), Row(0L)), Seq(Row(1L), Row(1L)))
          check(s"array_union(array($l), array($r))", ArrayType(nullable, containsNull = false),
            Seq(Row(0L), Row(null)), Seq(Row(1L)))
        }
      }
    }
  }

  test("SPARK-62177: array and map functions with an integral attribute and a FLOAT one") {
    withEachAnalyzer {
      // The type of the result is nullable, as an insert after the end of the array adds NULLs.
      val floats = ArrayType(a(FloatType))
      Seq("TINYINT", "SMALLINT", "INT", "BIGINT").foreach { dt =>
        val i = s"object('a', CAST(1 AS $dt))"
        def f(value: String): String = s"object('a', CAST($value AS FLOAT))"
        Seq("1.0" -> true, "1.5" -> false).foreach { case (value, equal) =>
          Seq(i -> f(value), f(value) -> i).foreach { case (l, r) =>
            checkQuery(s"SELECT array_contains(array($l), $r)", BooleanType, equal)
            checkQuery(s"SELECT array_position(array($l), $r)", LongType, if (equal) 1L else 0L)
            checkQuery(s"SELECT size(array_remove(array($l), $r))",
              IntegerType, if (equal) 0 else 1)
            checkQuery(s"SELECT arrays_overlap(array($l), array($r))", BooleanType, equal)
            checkQuery(s"SELECT size(array_union(array($l), array($r)))",
              IntegerType, if (equal) 1 else 2)
            checkQuery(s"SELECT map_contains_key(map($l, 'x'), $r)", BooleanType, equal)
            checkQuery(s"SELECT element_at(map($l, 'x'), $r)",
              StringType, if (equal) "x" else null)
            checkQuery(s"SELECT map($l, 'x')[$r]", StringType, if (equal) "x" else null)
          }
        }
        checkQuery(s"SELECT array_append(array($i), ${f("1.5")})",
          floats, Seq(Row(1.0f), Row(1.5f)))
        checkQuery(s"SELECT array_insert(array(${f("1.5")}), 1, $i)",
          floats, Seq(Row(1.0f), Row(1.5f)))
        checkQuery(s"SELECT array_contains(array(object('o', $i)), object('o', ${f("1.0")}))",
          BooleanType, true)
      }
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
        // The default is cast to the type of the value, as for other types.
        check("object('a', CAST(id AS INT))", "object('A', 7L)", a(IntegerType, nullable = false),
          Row(7), Row(0))
        check("object('a', CAST(id AS INT))", "object('a', nullif(1L, 1L))", a(IntegerType),
          Row(null), Row(0))
        check("object('a', id)", "object('a', 7)", a(LongType, nullable = false), Row(7L), Row(0L))
        check("object('a', CAST(id AS STRING))", "object('a', 7)", a(StringType, nullable = false),
          Row("7"), Row("0"))
        check("array(object('a', CAST(id AS INT)))", "array(object('a', 7L), object('a', NULL))",
          ArrayType(a(IntegerType), containsNull = false), Seq(Row(7), Row(null)), Seq(Row(0)))
        check("object('a', id)", "NULL", a(LongType, nullable = false), null, Row(0L))
        // The case of STRUCT field names around an OBJECT does not matter.
        check("named_struct('s', object('a', nullif(id, 0L)))",
          "named_struct('S', object('a', 5L))",
          new StructType().add("s", a(LongType), nullable = false), Row(Row(5L)), Row(Row(null)))
        // In ANSI mode, a STRUCT with other field names is cast, also if only the default has a
        // nullable field.
        val (struct, default) = ("named_struct('s', id)", "named_struct('t', nullif(1L, 1L))")
        if (ansi == "true") {
          check(struct, default, new StructType().add("s", LongType), Row(null), Row(0L))
        } else {
          checkFails(s"SELECT lag($struct, 1, $default) OVER (ORDER BY id) FROM range(2)",
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
        }
        def query(value: String, default: String): String =
          s"SELECT lag(object('a', $value), 1, $default) OVER (ORDER BY id) FROM range(2)"
        val tooLarge = query("CAST(id AS INT)", "object('a', 3000000000L)")
        if (ansi == "true") {
          val e = intercept[SparkArithmeticException](sql(tooLarge).collect())
          assert(e.getCondition === "CAST_OVERFLOW")
        } else {
          checkQuery(tooLarge, a(IntegerType, nullable = false), Row(-1294967296), Row(0))
        }
        Seq(
          "id" -> "object('b', id)",
          "id" -> "object('a', id, 'b', id)",
          "id" -> "object('a', 'x')",
          "id" -> "named_struct('a', id)",
          "named_struct('x', id)" -> "object('a', named_struct('y', id))",
          "DATE'2020-01-01'" -> "object('a', TIME'10:11:12')",
          "TIME'10:11:12'" -> "object('a', DATE'2020-01-01')"
        ).foreach { case (value, default) =>
          checkFails(query(value, default), "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
        }
        // A timestamp with nanoseconds does not lose digits or its time of day.
        withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
          val nanos = "TIMESTAMP_NTZ'2020-05-05 10:11:12.123456789'"
          Seq("DATE'2020-01-01'", "TIME'10:11:12'", "TIMESTAMP_NTZ'2020-01-01 00:00:00'")
            .foreach { value =>
              checkFails(query(value, s"object('a', $nanos)"),
                "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
            }
        }
      }
    }
  }

  test("SPARK-62177: STRING attributes follow the collation rules of STRING") {
    // Each query runs with STRINGs and with OBJECTs that contain them.
    val wraps = Seq[(String => String, DataType => DataType, Any => Any)](
      (identity, identity, identity),
      (v => s"object('a', $v)", a(_, nullable = false), Row(_)))
    val (lcase, unicode) = (StringType("UTF8_LCASE"), StringType("UNICODE"))
    val (explicitLcase, explicitUnicode) = ("'x' COLLATE UTF8_LCASE", "'X' COLLATE UNICODE")
    val collations = Seq(
      ("l", "'X'", lcase),
      ("l", "u", IndeterminateStringType),
      ("l", explicitUnicode, unicode),
      (explicitLcase, "u", lcase))

    def checkAll(functions: Seq[((String, String) => String, String)]): Unit = {
      for ((wrap, wrapType, wrapValue) <- wraps; (function, result) <- functions) {
        def query(l: String, r: String): String =
          s"SELECT ${function(wrap(l), wrap(r))} AS r FROM strings"
        collations.foreach { case (l, r, collation) =>
          checkQuery(query(l, r), wrapType(collation), wrapValue(result))
        }
        checkFails(query(explicitLcase, explicitUnicode), "COLLATION_MISMATCH.EXPLICIT")
      }
    }

    withTempView("strings") {
      sql("CREATE TEMPORARY VIEW strings AS SELECT 'x' COLLATE UTF8_LCASE AS l, " +
        "'X' COLLATE UNICODE AS u, 1 AS id")
      withEachAnalyzer {
        checkAll(Seq(
          ((l, r) => s"coalesce($l, $r)", "x"),
          ((l, r) => s"IF(id = 2, $l, $r)", "X"),
          ((l, r) => s"CASE WHEN id = 1 THEN $l ELSE $r END", "x"),
          ((l, r) => s"array($l, $r)[1]", "X"),
          ((l, r) => s"map(1, $l, 2, $r)[2]", "X"),
          ((l, r) => s"concat(array($l), array($r))[1]", "X")))
        wraps.foreach { case (wrap, _, _) =>
          def query(l: String, op: String, r: String): String =
            s"SELECT ${wrap(l)} $op (${wrap(r)}) FROM strings"
          Seq("=", "<=>", "IN").foreach { op =>
            checkQuery(query("l", op, "'X'"), BooleanType, true)
            checkQuery(query("l", op, explicitUnicode), BooleanType, false)
            checkFails(query("l", op, "u"), "INDETERMINATE_COLLATION_IN_EXPRESSION")
            checkFails(query(explicitLcase, op, explicitUnicode), "COLLATION_MISMATCH.EXPLICIT")
          }
          checkFails(s"SELECT ${wrap("l")} FROM strings UNION ALL SELECT ${wrap("u")} FROM strings",
            "INCOMPATIBLE_COLUMN_TYPE")
        }
      }
      // The single-pass analyzer does not support these functions with an OVER clause.
      Seq("true", "false").foreach { ansi =>
        withObjectConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          checkAll(Seq("lag", "lead").map { f =>
            ((l: String, r: String) => s"$f($l, 1, $r) OVER (ORDER BY id)", "X")
          })
        }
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

  test("SPARK-62177: attribute names that differ only in case at another position") {
    withTempView("t") {
      withObjectConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        // The single-pass analyzer does not support a view whose query calls `object`.
        def objectType(names: String*): SqlObjectType =
          SqlObjectType(names.map(StructField(_, IntegerType)).toArray)
        spark.createDataFrame(java.util.List.of(Row(Row(1, 2), Row(1, 2))), StructType(Array(
          StructField("l", objectType("A", "a")), StructField("r", objectType("a", "A")))))
          .createTempView("t")
      }
      withEachAnalyzer {
        for (caseSensitive <- Seq("true", "false"); (l, r) <- Seq("l" -> "r", "r" -> "l")) {
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
            Seq(
              s"IF(true, $l, $r)", s"CASE WHEN true THEN $l ELSE $r END", s"coalesce($l, $r)",
              s"array($l, $r)", s"greatest($l, $r)", s"map(1, $l, 2, $r)", s"$l IN ($r)",
              s"$l = $r", s"$l < $r", s"array($l) = array($r)", s"nullif($l, $r)",
              s"array_contains(array($l), $r)", s"array_append(array($l), $r)",
              s"array_union(array($l), array($r))", s"map($l, 1)[$r]",
              s"element_at(map($l, 1), $r)", s"coalesce(array($l), array($r))",
              s"coalesce(object('n', $l), object('n', $r))",
              s"lag($l, 1, $r) OVER (ORDER BY 1)").foreach { e =>
              val error = intercept[AnalysisException](sql(s"SELECT $e FROM t").collect())
              // The single-pass analyzer does not support `lag`.
              assert(error.getCondition.startsWith("DATATYPE_MISMATCH.") || e.startsWith("lag"), e)
            }
          }
        }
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
      checkFails(query(s"named_struct('o', $l)", s"named_struct('o', $r)"),
        "ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE")
    }
  }

  test("SPARK-62177: VALUES with expressions that are evaluated when the query runs") {
    // The single-pass analyzer does not support these.
    Seq("true", "false").foreach { ansi =>
      withObjectConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        checkQuery("SELECT object('a', o.a >= 0) FROM VALUES " +
          "(object('a', rand())), (object('a', 1)) AS v(o)",
          a(BooleanType, nullable = false), Row(true), Row(true))
        checkQuery("SELECT * FROM VALUES (object('a', (SELECT max(id) FROM range(3)))), " +
          "(object('a', 1)), (object('A', 1.5)) AS v(o)",
          a(DecimalType(21, 1)), Seq("2.0", "1.0", "1.5").map(v => Row(BigDecimal(v))): _*)
      }
    }
  }

  test("SPARK-62177: the casts to the common type stay valid on the executors") {
    withObjectConf() {
      withUserDefinedFunction("widened" -> true) {
        sql("CREATE TEMPORARY FUNCTION widened(i INT) RETURNS OBJECT<a BIGINT> " +
          "RETURN IF(i = 1, object('a', i), object('a', 5L))")
        val (int, long) = ("object('a', CAST(id AS INT))", "object('a', 5L)")
        val widened = Seq[(String, Seq[Any])](
          s"IF(id = 1, $int, $long)" -> Seq(Row(5L), Row(1L), Row(5L)),
          s"CASE WHEN id = 1 THEN $int ELSE $long END" -> Seq(Row(5L), Row(1L), Row(5L)),
          s"coalesce($int, $long)" -> Seq(Row(0L), Row(1L), Row(2L)),
          s"array($int, $long)" -> (0L to 2L).map(i => Seq(Row(i), Row(5L))),
          "widened(CAST(id AS INT))" -> Seq(Row(5L), Row(1L), Row(5L)))
        for ((e, values) <- widened;
             wholeStage <- Seq("true", "false");
             mode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")) {
          withSQLConf(
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
              SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
            withClue(s"$e, $wholeStage, $mode: ") {
              val o = s"object('o', $e, 'p', id)"
              val expected = values.zipWithIndex.map { case (v, i) => Row(v, i.toLong) }
              checkAnswer(sql(s"SELECT $o FROM range(3)"), expected.map(Row(_)))
              checkAnswer(
                sql(s"SELECT array_sort(collect_list($o), (x, y) -> int(x.p - y.p)) FROM range(3)"),
                Row(expected))
              checkAnswer(sql(s"SELECT max($o) FROM range(3) GROUP BY id"), expected.map(Row(_)))
              checkAnswer(sql(s"SELECT DISTINCT $o FROM range(3)"), expected.map(Row(_)))
              checkAnswer(sql(s"SELECT $o AS o, count(*) FROM range(3) GROUP BY o"),
                expected.map(Row(_, 1L)))
            }
          }
        }
      }
    }
  }

  private def unbound(function: BoundFunction): UnboundFunction = new UnboundFunction {
    override def bind(inputType: StructType): BoundFunction = function
    override def description(): String = name()
    override def name(): String = function.name()
  }

  test("SPARK-62177: user-defined functions do not get NULL in a NOT NULL attribute") {
    // The functions read the attribute without a check for NULL.
    class Scalar(dataType: DataType) extends ScalarFunction[Long] {
      override def inputTypes(): Array[DataType] = Array(dataType)
      override def resultType(): DataType = LongType
      override def name(): String = "scalar"
      override def produceResult(input: InternalRow): Long = input.getStruct(0, 1).getLong(0)
    }
    class Aggregate(dataType: DataType) extends AggregateFunction[java.lang.Long, Long] {
      override def inputTypes(): Array[DataType] = Array(dataType)
      override def resultType(): DataType = LongType
      override def name(): String = "agg"
      override def newAggregationState(): java.lang.Long = 0L
      override def update(state: java.lang.Long, input: InternalRow): java.lang.Long =
        state + input.getStruct(0, 1).getLong(0)
      override def merge(l: java.lang.Long, r: java.lang.Long): java.lang.Long = l + r
      override def produceResult(state: java.lang.Long): Long = state
    }
    withObjectConf("spark.sql.catalog.testcat" -> classOf[InMemoryCatalog].getName) {
      val catalog = spark.sessionState.catalogManager.catalog("testcat")
        .asInstanceOf[InMemoryCatalog]
      Seq(true, false).foreach { nullable =>
        Seq(new Scalar(a(LongType, nullable)), new Aggregate(a(LongType, nullable))).foreach { f =>
          catalog.createFunction(Identifier.of(Array("ns"), s"${f.name()}_$nullable"), unbound(f))
        }
      }
      Seq("scalar", "agg").foreach { f =>
        // The second attribute is nullable in the analyzed plan, but not in the optimized one.
        Seq("object('a', id)", "object('a', nullif(id, NULL))").foreach { o =>
          checkQuery(s"SELECT testcat.ns.${f}_true($o) FROM range(5, 6)", LongType, 5L)
        }
        checkQuery(s"SELECT testcat.ns.${f}_false(object('a', id)) FROM range(5, 6)", LongType, 5L)
        checkFails(s"SELECT testcat.ns.${f}_false(object('a', nullif(id, 5L))) FROM range(5, 6)",
          "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
      }
    }
  }

  test("SPARK-62177: a user-defined function with a FLOAT attribute takes an integral one") {
    class FloatFunction(dataType: DataType, override val name: String)
      extends ScalarFunction[Float] {
      override def inputTypes(): Array[DataType] = Array(dataType)
      override def resultType(): DataType = FloatType
      override def produceResult(input: InternalRow): Float = input.getStruct(0, 1).getFloat(0)
    }
    Seq("true", "false").foreach { ansi =>
      withObjectConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          "spark.sql.catalog.testcat" -> classOf[InMemoryCatalog].getName) {
        val catalog = spark.sessionState.catalogManager.catalog("testcat")
          .asInstanceOf[InMemoryCatalog]
        Seq(FloatType, IntegerType).foreach { dataType =>
          val function = new FloatFunction(a(dataType), s"f_${dataType.typeName}")
          catalog.createFunction(Identifier.of(Array("ns"), function.name), unbound(function))
        }
        checkQuery("SELECT testcat.ns.f_float(object('a', CAST(id AS INT))) FROM range(5, 6)",
          FloatType, 5.0f)
        // A FLOAT is not narrowed.
        checkFails("SELECT testcat.ns.f_integer(object('a', CAST(id AS FLOAT))) FROM range(5, 6)",
          "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
      }
    }
  }
}
