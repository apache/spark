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

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.analysis.resolver.ResolverRunner
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{OutputMode, StreamTest}
import org.apache.spark.sql.types._

/** Tests for UNION, INTERSECT and EXCEPT on OBJECT columns (SPARK-62176). */
class SqlObjectSetOperationSuite extends StreamTest {
  import testImplicits._

  // Dual run fails if both analyzers accept a query, but return different plans. In tests, the
  // default is a tentative run of the single-pass analyzer, which comes before a dual run.
  private val analyzers: Seq[(String, Seq[(String, String)])] = Seq(
    "fixed-point" -> Seq(
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false"),
    "single-pass" -> Seq(
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true"),
    "dual run" -> Seq(
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false"))

  private val noTentativeRun =
    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false"

  private def withObjectConf(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = Seq(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true")
    withSQLConf(conf ++ pairs: _*)(f)
  }

  private def withEachAnalyzer(f: => Unit): Unit = analyzers.foreach { case (name, conf) =>
    withClue(s"$name: ")(withObjectConf(noTentativeRun +: conf: _*) {
      val usedSinglePass = sql("SELECT object('a', 1) UNION ALL SELECT object('a', 1L)")
        .queryExecution.analyzed.getTagValue(ResolverRunner.SINGLE_PASS_ANALYSIS_MARKER)
      assert(usedSinglePass.contains(true) === (name == "single-pass"))
      f
    })
  }

  private def objectType(fields: StructField*): SqlObjectType = SqlObjectType(fields.toArray)

  private def a(dataType: DataType, nullable: Boolean = true): SqlObjectType =
    objectType(StructField("a", dataType, nullable))

  private def checkQuery(query: String, dataType: DataType, expected: Seq[Row]): Unit =
    withClue(s"$query: ")(checkDataFrame(sql(query), dataType, expected))

  private def checkDataFrame(df: DataFrame, dataType: DataType, expected: Seq[Row]): Unit = {
    assert(df.schema.head.dataType === dataType)
    // `df` is analyzed. `checkAnswer` adds operators that the single-pass analyzer rejects.
    withSQLConf(noTentativeRun +: analyzers.head._2: _*)(checkAnswer(df, expected))
  }

  private def checkFails(query: String, condition: String = "INCOMPATIBLE_COLUMN_TYPE"): Unit = {
    val e = intercept[AnalysisException](sql(query).collect())
    assert(e.getCondition === condition, query)
  }

  // `id` is NOT NULL, and `v` is nullable.
  private val notNull = "SELECT object('a', id) AS o FROM range(2)"
  private val nullable = "SELECT object('a', v) AS o FROM VALUES (1L), (NULL) AS t(v)"
  // The attribute is nullable in the analyzed plan, but not in the optimized one.
  private val becomesNotNull = "SELECT object('a', nullif(id, NULL)) AS o FROM range(2)"

  test("SPARK-62176: only the nullability of the attributes differs") {
    withEachAnalyzer {
      Seq(notNull, becomesNotNull).foreach { query =>
        Seq(query -> nullable, nullable -> query).foreach { case (left, right) =>
          checkQuery(s"$left UNION ALL $right", a(LongType),
            Seq(Row(Row(0)), Row(Row(1)), Row(Row(1)), Row(Row(null))))
          checkQuery(s"$left UNION $right", a(LongType),
            Seq(Row(Row(0)), Row(Row(1)), Row(Row(null))))
          checkQuery(s"$left INTERSECT $right", a(LongType), Seq(Row(Row(1))))
          checkQuery(s"$left INTERSECT ALL $right", a(LongType), Seq(Row(Row(1))))
        }
        checkQuery(s"$query EXCEPT $nullable", a(LongType), Seq(Row(Row(0))))
        checkQuery(s"$query EXCEPT ALL $nullable", a(LongType), Seq(Row(Row(0))))
        checkQuery(s"$nullable EXCEPT $query", a(LongType), Seq(Row(Row(null))))
        checkQuery(s"$nullable EXCEPT ALL $query", a(LongType), Seq(Row(Row(null))))
      }
      checkQuery(
        s"$notNull UNION ALL $notNull", a(LongType, nullable = false),
        Seq(Row(Row(0)), Row(Row(0)), Row(Row(1)), Row(Row(1))))
    }
  }

  test("SPARK-62176: each attribute is widened on its own") {
    val left = "SELECT object('a', 1, 'b', 2L, 'c', CAST(1.5 AS DECIMAL(2, 1))) AS o"
    val right = "SELECT object('A', 1L, 'b', 2, 'c', CAST(1.5 AS DECIMAL(4, 2))) AS o"
    def expected(name: String): SqlObjectType = objectType(
      StructField(name, LongType, nullable = false), StructField("b", LongType, nullable = false),
      StructField("c", DecimalType(4, 2), nullable = false))
    val row = Row(Row(1L, 2L, new java.math.BigDecimal("1.50")))
    withEachAnalyzer {
      // The names are the ones of the first query.
      checkQuery(s"$left UNION ALL $right", expected("a"), Seq(row, row))
      checkQuery(s"$right UNION ALL $left", expected("A"), Seq(row, row))
      checkQuery(s"$left UNION $right", expected("a"), Seq(row))
      checkQuery(s"$left INTERSECT $right", expected("a"), Seq(row))
      checkQuery(s"$left EXCEPT $right", expected("a"), Nil)
      checkQuery(
        "SELECT object('a', 1) UNION ALL SELECT object('a', NULL) UNION ALL SELECT object('a', 2L)",
        a(LongType), Seq(Row(Row(1)), Row(Row(null)), Row(Row(2))))
      checkQuery("SELECT NULL UNION ALL SELECT object('a', 1)", a(IntegerType, nullable = false),
        Seq(Row(null), Row(Row(1))))
      // Another column needs a cast, but the OBJECT does not.
      checkQuery("SELECT object('a', 1), 1 UNION ALL SELECT object('a', 1), 1L",
        a(IntegerType, nullable = false), Seq(Row(Row(1), 1), Row(Row(1), 1)))
    }
  }

  test("SPARK-62176: a STRING attribute widens as in a STRUCT") {
    val query = "SELECT object('a', '1') UNION ALL SELECT object('a', 2)"
    withObjectConf() {
      checkQuery(query, a(LongType), Seq(Row(Row(1)), Row(Row(2))))
    }
    withObjectConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkQuery(query, a(StringType, nullable = false), Seq(Row(Row("1")), Row(Row("2"))))
    }
  }

  test("SPARK-62176: OBJECT values nested in other types") {
    val (left, right) = ("object('a', 1)", "object('a', CAST(NULL AS BIGINT))")
    val expected = a(LongType)
    def struct(dataType: DataType): StructType =
      StructType(Array(StructField("x", dataType, nullable = false)))
    val cases = Seq[(String => String, DataType, Any => Any)](
      (v => s"array($v)", ArrayType(expected, containsNull = false), Seq(_)),
      (v => s"map('k', $v)", MapType(StringType, expected, valueContainsNull = false),
        v => Map("k" -> v)),
      (v => s"struct($v AS x)", struct(expected), Row(_)),
      (v => s"object('x', $v)", SqlObjectType(struct(expected).fields), Row(_)),
      (v => s"object('x', array(struct($v AS x)))",
        SqlObjectType(struct(ArrayType(struct(expected), containsNull = false)).fields),
        v => Row(Seq(Row(v)))))
    withEachAnalyzer {
      cases.foreach { case (wrap, dataType, value) =>
        val rows = Seq(Row(value(Row(1L))), Row(value(Row(null))))
        checkQuery(s"SELECT ${wrap(left)} UNION ALL SELECT ${wrap(right)}", dataType, rows)
        checkQuery(s"SELECT ${wrap(right)} UNION ALL SELECT ${wrap(left)}", dataType, rows)
      }
      checkQuery(
        "SELECT map(object('a', 1), 1) UNION ALL SELECT map(object('a', 2L), 2)",
        MapType(a(LongType, nullable = false), IntegerType, valueContainsNull = false),
        Seq(Row(Map(Row(1L) -> 1)), Row(Map(Row(2L) -> 2))))
      checkQuery(
        s"SELECT array($left) INTERSECT SELECT array(object('a', nullif(1L, 0L)))",
        ArrayType(expected, containsNull = false), Seq(Row(Seq(Row(1L)))))
    }
  }

  test("SPARK-62176: a cast that only changes nullability keeps the column metadata") {
    val comment = new MetadataBuilder().putString("comment", "c").build()
    withTempView("t") {
      withObjectConf() {
        val dataType = a(LongType, nullable = false)
        spark.createDataFrame(java.util.List.of(Row(Row(1L))),
          StructType(Array(StructField("o", dataType, nullable = true, comment))))
          .createTempView("t")
      }
      withEachAnalyzer {
        Seq(
          s"SELECT o FROM t UNION ALL $nullable",
          "WITH RECURSIVE r AS (SELECT o FROM t UNION ALL SELECT o FROM r WHERE o.a > 5) " +
            "SELECT o FROM r").foreach { query =>
          val field = sql(query).schema.head
          assert(field.dataType === a(LongType))
          assert(field.metadata === comment)
        }
      }
    }
  }

  test("SPARK-62176: names, order and number of the attributes must match") {
    val ops = Seq("UNION ALL", "UNION", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL")
    withEachAnalyzer {
      ops.foreach { op =>
        checkFails(s"SELECT object('a', 1) $op SELECT object('b', 1)")
        checkFails(s"SELECT object('a', 1, 'b', 1) $op SELECT object('b', 1, 'a', 1)")
        checkFails(s"SELECT object('a', 1, 'b', 1) $op SELECT object('a', 1)")
        checkFails(s"SELECT array(object('a', 1)) $op SELECT array(object('b', 1))")
        checkFails(s"SELECT object('a', 1) $op SELECT named_struct('a', 1)")
        checkFails(s"SELECT object('a', 1) $op SELECT object('a', DATE'2020-01-01')")
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          checkFails(s"SELECT object('a', 1) $op SELECT object('A', 1)")
        }
      }
    }
  }

  test("SPARK-62176: unionByName matches columns by name, but not attributes") {
    // The single-pass analyzer does not support unionByName.
    withObjectConf() {
      checkDataFrame(
        sql("SELECT object('a', 1) AS o, 1 AS x")
          .unionByName(sql("SELECT 2 AS x, object('a', CAST(NULL AS BIGINT)) AS o")),
        a(LongType), Seq(Row(Row(1), 1), Row(Row(null), 2)))
      checkDataFrame(
        sql(nullable).unionByName(sql("SELECT 1 AS x"), allowMissingColumns = true),
        a(LongType), Seq(Row(Row(1), null), Row(Row(null), null), Row(null, 1)))
      Seq(true, false).foreach { allowMissingColumns =>
        val e = intercept[AnalysisException] {
          sql("SELECT object('a', 1, 'b', 2) AS o")
            .unionByName(sql("SELECT object('b', 1, 'a', 2) AS o"), allowMissingColumns)
        }
        assert(e.getCondition === "INCOMPATIBLE_COLUMN_TYPE")
      }
    }
  }

  test("SPARK-62176: expressions that the optimizer moves into the children of a UNION") {
    withEachAnalyzer {
      // A coalesce of OBJECTs is only valid if all of them have the same type.
      Seq(notNull -> nullable, nullable -> notNull).foreach { case (left, right) =>
        val union = s"(SELECT IF(o.a = 0, NULL, o) AS o FROM ($left UNION ALL $right))"
        checkQuery(
          s"SELECT coalesce(o, object('a', CAST(NULL AS BIGINT))) FROM $union",
          a(LongType), Seq(Row(Row(1)), Row(Row(1)), Row(Row(null)), Row(Row(null))))
        checkQuery(s"SELECT o.a FROM $union WHERE o = object('a', 1)",
          LongType, Seq(Row(1), Row(1)))
        checkQuery(s"SELECT o.a, count(*) FROM $union WHERE o IS NOT NULL GROUP BY o",
          LongType, Seq(Row(1, 2), Row(null, 1)))
      }
    }
  }

  test("SPARK-62176: the attributes of a recursive CTE can become nullable") {
    def query(anchor: String, recursion: String): String =
      s"""WITH RECURSIVE r(o, n) AS (
         |  SELECT $anchor, 1 UNION ALL SELECT $recursion, n + 1 FROM r WHERE n < 4)
         |SELECT o FROM r""".stripMargin
    withEachAnalyzer {
      // The recursion must see the NULL of the previous iteration.
      val alternating = Seq(Row(Row(1)), Row(Row(null)), Row(Row(7)), Row(Row(null)))
      checkQuery(query("object('a', 1)", "object('a', IF(o.a IS NULL, 7, NULL))"),
        a(IntegerType), alternating)
      checkQuery(query("object('a', nullif(1, NULL))", "object('a', IF(o.a IS NULL, 7, NULL))"),
        a(IntegerType), alternating)
      checkQuery(
        query("array(object('a', 1))", "array(object('a', IF(o[0].a IS NULL, 7, NULL)))"),
        ArrayType(a(IntegerType), containsNull = false),
        alternating.map(o => Row(Seq(o.getStruct(0)))))
      checkQuery(query("object('a', CAST(NULL AS INT))", "object('a', n)"),
        a(IntegerType), Seq(Row(Row(null)), Row(Row(1)), Row(Row(2)), Row(Row(3))))
      // The type of the recursion is widened, but not the one of the anchor.
      checkQuery(query("object('a', 1L)", "object('A', nullif(n, 2))"),
        a(LongType), Seq(Row(Row(1)), Row(Row(1)), Row(Row(null)), Row(Row(3))))
      Seq("object('a', 1L)", "object('b', 1)").foreach { recursion =>
        val e = intercept[Exception with SparkThrowable] {
          sql(query("object('a', 1)", recursion))
        }
        assert(Set("CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE", "INCOMPATIBLE_COLUMN_TYPE")
          .contains(e.getCondition), recursion)
      }
    }
  }

  test("SPARK-62176: columns next to an OBJECT in a recursive CTE do not change") {
    def query(anchor: String, recursion: String): String =
      s"""WITH RECURSIVE r(c, o, n) AS (
         |  SELECT $anchor, 1 UNION ALL SELECT $recursion, n + 1 FROM r WHERE n < 3)
         |SELECT c, o.a FROM r""".stripMargin
    withEachAnalyzer {
      // The attribute is nullable in the reference to the CTE, so the OBJECT needs a cast.
      checkQuery(query("array(1), object('a', 1)", "array_append(c, n + 1), o"),
        ArrayType(IntegerType), Seq(Row(Seq(1), 1), Row(Seq(1, 2), 1), Row(Seq(1, 2, 3), 1)))
      checkQuery(query("array(1), object('a', 1)", "array(nullif(n, 2)), o"),
        ArrayType(IntegerType), Seq(Row(Seq(1), 1), Row(Seq(1), 1), Row(Seq(null), 1)))
      checkQuery(query("map('k', 1), object('a', 1)", "map('k', nullif(n, 2)), o"),
        MapType(StringType, IntegerType),
        Seq(Row(Map("k" -> 1), 1), Row(Map("k" -> 1), 1), Row(Map("k" -> null), 1)))
      val struct = StructType(Array(StructField("x", IntegerType)))
      Seq("x", "y").foreach { name =>
        checkQuery(
          query("struct(1 AS x), object('a', 1)", s"named_struct('$name', nullif(n, 2)), o"),
          struct, Seq(Row(Row(1), 1), Row(Row(1), 1), Row(Row(null), 1)))
      }
      // A STRUCT around the OBJECT can also have other field names.
      checkQuery(
        s"""WITH RECURSIVE r(s, n) AS (SELECT struct(object('a', 1) AS x), 1 UNION ALL
           |  SELECT struct(object('a', nullif(n, 2)) AS y), n + 1 FROM r WHERE n < 3)
           |SELECT s FROM r""".stripMargin,
        StructType(Array(StructField("x", a(IntegerType), nullable = false))),
        Seq(Row(Row(Row(1))), Row(Row(Row(1))), Row(Row(Row(null)))))
      // If another column needs a cast to a wider type, all columns are checked, as without OBJECT.
      Seq("object('a', 1)" -> "o", "1" -> "o").foreach { case (anchor, recursion) =>
        val e = intercept[Exception with SparkThrowable](sql(
          s"""WITH RECURSIVE r(c, o, n) AS (SELECT array(1), $anchor, 1L UNION ALL
             |  SELECT array(nullif(1, 1)), $recursion, 2 FROM r WHERE n < 2)
             |SELECT * FROM r""".stripMargin))
        assert(e.getCondition === "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE")
      }
    }
  }

  test("SPARK-62176: a UNION of STRUCTs with different field names around an OBJECT") {
    val left = "SELECT struct(id, object('a', id) AS o) AS s FROM range(2)"
    val right = "SELECT struct(v, object('a', v) AS p) AS s FROM VALUES (1L), (NULL) AS t(v)"
    val nullObject = "object('a', CAST(NULL AS BIGINT))"
    val values = Seq[Any](0L, 1L, 1L, null)
    withEachAnalyzer {
      Seq((left, right, "id", "o"), (right, left, "v", "p")).foreach { case (l, r, id, o) =>
        val union = s"($l UNION ALL $r)"
        val struct = StructType(Array(
          StructField(id, LongType), StructField(o, a(LongType), nullable = false)))
        checkQuery(s"SELECT s FROM $union", struct, values.map(v => Row(Row(v, Row(v)))))
        checkQuery(s"SELECT coalesce(s.$o, $nullObject) FROM $union",
          a(LongType), values.map(v => Row(Row(v))))
        checkQuery(s"SELECT CASE WHEN s.$id = 0 THEN $nullObject ELSE s.$o END FROM $union",
          a(LongType), Seq(null, 1L, 1L, null).map(v => Row(Row(v))))
        checkQuery(s"SELECT array(s.$o, $nullObject) FROM $union",
          ArrayType(a(LongType), containsNull = false),
          values.map(v => Row(Seq(Row(v), Row(null)))))
        checkQuery(
          s"SELECT array(s, named_struct('$id', CAST(NULL AS BIGINT), '$o', $nullObject)) " +
            s"FROM $union",
          ArrayType(struct, containsNull = false),
          values.map(v => Row(Seq(Row(v, Row(v)), Row(null, Row(null))))))
      }
      // A STRUCT without an OBJECT in another column has no cast, as always.
      val otherColumn = sql("SELECT struct(1 AS x) AS s, object('a', 1) AS o UNION ALL " +
        "SELECT struct(nullif(1, 1) AS y), object('a', nullif(1, 1))")
      checkDataFrame(otherColumn, new StructType().add("x", IntegerType),
        Seq(Row(Row(1), Row(1)), Row(Row(null), Row(null))))
      Seq("INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL").foreach { op =>
        checkFails(s"$left $op $right")
        checkFails(s"$right $op $left")
      }
      // The attribute names must match there, too, and so must the fields inside an OBJECT.
      checkFails(
        "SELECT struct(object('a', 1) AS x) UNION ALL SELECT struct(object('b', 1) AS y)")
      checkFails("SELECT object('a', struct(1 AS x)) UNION ALL SELECT object('a', struct(1 AS y))")
    }
  }

  test("SPARK-62176: attribute names that differ only in case at another position") {
    withTempView("l", "r") {
      withObjectConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        // The single-pass analyzer does not support a view whose query calls `object`.
        def createView(name: String, first: String, second: String): Unit = {
          val dataType =
            objectType(StructField(first, IntegerType), StructField(second, IntegerType))
          spark.createDataFrame(java.util.List.of(Row(Row(1, 2))),
            StructType(Array(StructField("o", dataType)))).createTempView(name)
        }
        createView("l", "A", "a")
        createView("r", "a", "A")
      }
      withEachAnalyzer {
        Seq("UNION ALL", "UNION", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL").foreach {
          op => Seq("true", "false").foreach { caseSensitive =>
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
              checkFails(s"SELECT o FROM l $op SELECT o FROM r")
              checkFails(s"SELECT o FROM r $op SELECT o FROM l")
              checkFails(s"SELECT array(o) FROM l $op SELECT array(o) FROM r")
            }
          }
        }
        checkQuery("SELECT o FROM l UNION SELECT o FROM l",
          objectType(StructField("A", IntegerType), StructField("a", IntegerType)),
          Seq(Row(Row(1, 2))))
      }
    }
  }

  test("SPARK-62176: a view stays valid when the case sensitivity changes") {
    withTempView("v") {
      withObjectConf() {
        sql("CREATE TEMPORARY VIEW v AS " +
          "SELECT object('a', 1) AS o UNION ALL SELECT object('A', 2L)")
      }
      withObjectConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        checkAnswer(sql("SELECT o.a FROM v"), Seq(Row(1), Row(2)))
      }
    }
  }

  test("SPARK-62176: union of streams") {
    withObjectConf() {
      Seq(false, true).foreach { aggregate =>
        val (left, right) = (MemoryStream[Int], MemoryStream[Option[Long]])
        val union = left.toDF().selectExpr("object('a', value) AS o")
          .union(right.toDF().selectExpr("object('a', value) AS o"))
        assert(union.schema.head.dataType === a(LongType))
        if (aggregate) {
          testStream(union.groupBy("o").count(), OutputMode.Complete)(
            AddData(left, 1, 2),
            CheckLastBatch(Row(Row(1L), 1), Row(Row(2L), 1)),
            AddData(right, Some(2L), None),
            CheckLastBatch(Row(Row(1L), 1), Row(Row(2L), 2), Row(Row(null), 1)))
        } else {
          testStream(union)(
            AddData(left, 1),
            AddData(right, Some(2L), None),
            CheckAnswer(Row(Row(1L)), Row(Row(2L)), Row(Row(null))))
        }
      }
    }
  }
}
