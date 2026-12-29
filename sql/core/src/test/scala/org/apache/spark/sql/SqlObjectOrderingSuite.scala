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

import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.joins.BaseJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/** Tests for the operators and functions that order OBJECT values. */
class SqlObjectOrderingSuite
  extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {

  private def withObjectConf(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = Seq(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "3")
    withSQLConf(conf ++ pairs: _*)(f)
  }

  private def withAndWithoutCodegen(f: => Unit): Unit = {
    Seq("true" -> CodegenObjectFactoryMode.CODEGEN_ONLY,
        "false" -> CodegenObjectFactoryMode.NO_CODEGEN).foreach { case (wholeStage, mode) =>
      withClue(s"$mode: ")(withObjectConf(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
        SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString)(f))
    }
  }

  /** Creates the view `t` with the columns `id` and `o` from the values of `o`, in this order. */
  private def withObjects(values: String*)(f: => Unit): Unit = {
    withTempView("t") {
      withObjectConf() {
        sql(values.zipWithIndex.map { case (v, i) => s"($i, $v)" }
          .mkString("SELECT /*+ REPARTITION(2) */ * FROM VALUES ", ", ", " AS v(id, o)"))
          .createOrReplaceTempView("t")
      }
      f
    }
  }

  /**
   * Creates the view `t` with the columns `id` and `o` from the attribute values of `o`, in this
   * order. The attributes are nullable, and `None` is a NULL value of the whole OBJECT.
   */
  private def withAttributes(names: String*)(values: Option[String]*)(f: => Unit): Unit = {
    withTempView("t") {
      withObjectConf() {
        val nulls = names.map(_ => "NULL").mkString(", ")
        val rows = (values :+ None).zipWithIndex.map { case (v, i) =>
          s"($i, ${v.isEmpty}, ${v.getOrElse(nulls)})"
        }
        val attributes = names.map(n => s"'$n', $n").mkString(", ")
        sql(s"SELECT /*+ REPARTITION(2) */ id, IF(n, NULL, object($attributes)) AS o " +
          s"FROM VALUES ${rows.mkString(", ")} AS v(id, n, ${names.mkString(", ")}) " +
          s"WHERE id < ${values.length}").createOrReplaceTempView("t")
      }
      f
    }
  }

  private def ids(query: String): Seq[Int] = sql(query).collect().map(_.getInt(0)).toSeq

  test("SPARK-62161: ORDER BY compares the attributes of OBJECT values in order") {
    withAttributes("a", "b")(Some("2, 'a'"), None, Some("1, 'y'"), Some("NULL, 'z'"),
        Some("1, NULL"), Some("1, 'x'")) {
      withAndWithoutCodegen {
        Seq("true", "false").foreach { radix =>
          withSQLConf(SQLConf.RADIX_SORT_ENABLED.key -> radix) {
            assert(ids("SELECT id FROM t ORDER BY o") === Seq(1, 3, 4, 5, 2, 0))
            // NULLS LAST is about NULL values of the whole OBJECT, not of its attributes.
            assert(ids("SELECT id FROM t ORDER BY o NULLS LAST") === Seq(3, 4, 5, 2, 0, 1))
            assert(ids("SELECT id FROM t ORDER BY o DESC") === Seq(0, 2, 5, 4, 3, 1))
            assert(ids("SELECT id FROM t ORDER BY o DESC NULLS FIRST") === Seq(1, 0, 2, 5, 4, 3))
            assert(ids("SELECT id FROM t ORDER BY o LIMIT 3") === Seq(1, 3, 4))
            assert(ids("SELECT id FROM t ORDER BY array(o) DESC") === Seq(0, 2, 5, 4, 3, 1))
            assert(ids("SELECT id FROM t ORDER BY struct(o) DESC") === Seq(0, 2, 5, 4, 3, 1))
          }
        }
        checkAnswer(
          sql("SELECT id, rank() OVER (ORDER BY o) FROM t"),
          Seq(Row(1, 1), Row(3, 2), Row(4, 3), Row(5, 4), Row(2, 5), Row(0, 6)))
      }
    }
  }

  test("SPARK-62161: ordering follows the rules of the attribute types") {
    withAndWithoutCodegen {
      withAttributes("d")(Some("double('NaN')"), Some("0.0D"), Some("-1.0D"), Some("-0.0D"),
          Some("double('Infinity')")) {
        // 0.0 and -0.0 are equal, so the id decides.
        assert(ids("SELECT id FROM t ORDER BY o, id") === Seq(2, 1, 3, 4, 0))
        assert(ids("SELECT id FROM t WHERE o > object('d', 0.0D) ORDER BY id") === Seq(0, 4))
      }
      withAttributes("s")(Seq("b", "B", "a", "C").map(v => Some(s"'$v' COLLATE UTF8_LCASE")): _*) {
        assert(ids("SELECT id FROM t ORDER BY o, id") === Seq(2, 0, 1, 3))
        assert(ids("SELECT a.id FROM t a, t b WHERE b.id = 1 AND a.o < b.o") === Seq(2))
      }
    }
  }

  test("SPARK-62161: comparisons of OBJECT columns") {
    withAttributes("a")(Some("1"), Some("2"), Some("NULL"), None, Some("3")) {
      withAndWithoutCodegen {
        // The attribute has another case, type and nullability on the other side.
        assert(ids("SELECT id FROM t WHERE o < object('A', 2L) ORDER BY id") === Seq(0, 2))
        assert(ids("SELECT id FROM t WHERE object('A', 2L) <= o ORDER BY id") === Seq(1, 4))
        assert(ids("SELECT id FROM t WHERE NOT (o < object('a', 2)) ORDER BY id") === Seq(1, 4))
        assert(ids("SELECT id FROM t WHERE o BETWEEN object('a', 2) AND object('a', 3L) " +
          "ORDER BY id") === Seq(1, 4))
        assert(ids("SELECT id FROM t WHERE array(o) >= array(object('a', 2)) ORDER BY id") ===
          Seq(1, 4))
        assert(ids("SELECT id FROM t WHERE struct(o) < struct(object('a', 2)) ORDER BY id") ===
          Seq(0, 2, 3))
        assert(sql("SELECT o < object('a', 2) FROM t WHERE id = 3").head().isNullAt(0))
        // Nested attributes may have another case and type as well.
        assert(ids("SELECT id FROM t WHERE array(o) = array(object('A', 2L))") === Seq(1))
        assert(ids("SELECT id FROM t WHERE struct(1 AS i, o) > " +
          "struct(1L AS i, object('A', 2L) AS o)") === Seq(4))
        assert(ids("SELECT id FROM t WHERE object('l', array(o), 'i', 1) <=> " +
          "object('L', array(object('A', 2L)), 'i', 1L)") === Seq(1))
      }
      withObjectConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        val e = intercept[AnalysisException](sql("SELECT o < object('A', 2) FROM t"))
        assert(e.getCondition === "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES")
      }
    }
  }

  test("SPARK-62161: IN with OBJECT values") {
    withObjects((0 until 20).map(i => s"object('a', $i)") :+ "NULL": _*) {
      withAndWithoutCodegen {
        // More values than `spark.sql.optimizer.inSetConversionThreshold`.
        val many = (5 until 17).map(i => s"object('a', $i)").mkString(", ")
        assert(ids(s"SELECT id FROM t WHERE o IN ($many) ORDER BY id") === (5 until 17))
        assert(ids("SELECT id FROM t WHERE o IN (object('a', 3), object('a', 99))") === Seq(3))
        assert(ids("SELECT id FROM t WHERE o IN (SELECT o FROM t WHERE id >= 18)" +
          " ORDER BY id") === Seq(18, 19))
        assert(ids("SELECT id FROM t WHERE o NOT IN (SELECT o FROM t WHERE id BETWEEN 1 AND 19)")
          === Seq(0))
      }
    }
  }

  test("SPARK-62161: array functions that order OBJECT values") {
    withAndWithoutCodegen {
      withTempView("l") {
        // `nullif` makes the attributes nullable, so that all the elements have the same type.
        sql("""SELECT array(object('a', nullif(x, 9)), object('a', nullif(1, 9)), NULL,
            |  object('a', nullif(1, 1))) AS l
            |FROM VALUES (2), (0) AS v(x)""".stripMargin).createOrReplaceTempView("l")
        checkAnswer(sql("SELECT sort_array(l), sort_array(l, false), array_sort(l) FROM l"), Seq(
          Row(Seq(null, Row(null), Row(1), Row(2)), Seq(Row(2), Row(1), Row(null), null),
            Seq(Row(null), Row(1), Row(2), null)),
          Row(Seq(null, Row(null), Row(0), Row(1)), Seq(Row(1), Row(0), Row(null), null),
            Seq(Row(null), Row(0), Row(1), null))))
        checkAnswer(sql("SELECT array_min(l), array_max(l) FROM l"),
          Seq(Row(Row(null), Row(2)), Row(Row(null), Row(1))))
        checkAnswer(sql("SELECT greatest(l[0], l[1]), least(l[0], l[1]) FROM l"),
          Seq(Row(Row(2), Row(1)), Row(Row(1), Row(0))))
        checkAnswer(sql("SELECT array_contains(l, l[0]), array_position(l, l[1]), " +
          "array_remove(l, l[0]) FROM l"),
          Seq.fill(2)(Row(true, 2L, Seq(Row(1), null, Row(null)))))
      }
    }
  }

  test("SPARK-62161: set functions and map lookups with OBJECT values") {
    withAndWithoutCodegen {
      withTempView("s") {
        // OBJECT values are equal if their attributes are, so 0.0 equals -0.0.
        val o = (d: String) => s"object('d', CAST($d AS DOUBLE))"
        sql(s"""SELECT array(${o("d")}, ${o("'-0.0'")}, ${o("'NaN'")}, NULL, ${o("'NaN'")}) AS l,
            |  array(${o("'0.0'")}, ${o("'2.0'")}) AS r, map(${o("d")}, 'x') AS m
            |FROM VALUES ('0.0'), ('1.0') AS v(d)""".stripMargin).createOrReplaceTempView("s")
        val (nan, two) = (Row(Double.NaN), Row(2.0))
        checkAnswer(
          sql("SELECT size(array_distinct(l)), size(array_union(l, r)), " +
            "array_except(r, l), array_except(l, r), size(array_intersect(l, r)), " +
            "arrays_overlap(l, r), arrays_overlap(array(r[1]), l) FROM s"),
          Seq(Row(3, 4, Seq(two), Seq(nan, null), 1, true, null),
            Row(4, 5, Seq(two), Seq(Row(1.0), nan, null), 1, true, null)))
        checkAnswer(
          sql(s"SELECT m[r[0]], element_at(m, l[1]), map_contains_key(m, l[0]) FROM s"),
          Seq(Row("x", "x", true), Row(null, null, true)))
      }
    }
  }

  test("SPARK-62161: aggregate functions that order OBJECT values") {
    withAttributes("a", "b")(Some("2, 'x'"), Some("1, 'z'"), None, Some("2, 'y'"),
        Some("NULL, 'y'")) {
      withAndWithoutCodegen {
        checkAnswer(
          sql("SELECT min(o), max(o), min_by(id, o), max_by(id, o) FROM t"),
          Row(Row(null, "y"), Row(2, "y"), 4, 3))
        checkAnswer(
          sql("SELECT id % 2, min(o), max(o) FROM t GROUP BY id % 2"),
          Seq(Row(0, Row(null, "y"), Row(2, "x")), Row(1, Row(1, "z"), Row(2, "y"))))
      }
    }
  }

  test("SPARK-62161: ASOF JOIN on OBJECT values") {
    withAttributes("a")(Some("1"), Some("3"), Some("5"), None) {
      withAndWithoutCodegen {
        withSQLConf(SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true") {
          checkAnswer(
            sql("""SELECT l.id, r.id FROM t l ASOF JOIN (SELECT * FROM t WHERE id <> 1) r
                |MATCH_CONDITION (l.o >= r.o)""".stripMargin),
            Seq(Row(0, 0), Row(1, 0), Row(2, 2)))
        }
      }
    }
  }

  test("SPARK-62161: PIVOT on OBJECT values") {
    withObjects("object('a', 2)", "object('a', 1)", "object('a', 2)", "NULL") {
      withAndWithoutCodegen {
        // The values of the PIVOT have exactly the type of the column.
        checkAnswer(
          sql("SELECT * FROM t PIVOT (count(id) FOR o IN (object('a', 1), object('a', 2) AS two))"),
          Row(1, 2))
      }
    }
    // The attribute of the column is nullable, the attributes of the listed values are not.
    withAttributes("a")(Some("2"), Some("1"), Some("2"), Some("NULL")) {
      withAndWithoutCodegen {
        checkAnswer(
          sql("SELECT * FROM t PIVOT (count(id) FOR o IN (object('a', 1), object('a', 2) AS two))"),
          Row(1, 2))
      }
    }
  }

  test("SPARK-62161: CLUSTER BY on OBJECT values") {
    val values = (0 until 20).map(i => s"object('a', ${i % 10})") ++ Seq("NULL", "NULL")
    withObjects(values: _*) {
      withAndWithoutCodegen {
        // Adaptive execution would merge the small partitions into one.
        withSQLConf(SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
          val rows = sql("SELECT spark_partition_id(), o FROM (SELECT o FROM t CLUSTER BY o)")
            .collect().toSeq.map(r => (r.getInt(0), Option(r.getStruct(1)).map(_.getInt(0))))
          assert(rows.map(_._2).sorted === (Seq(None, None) ++ (0 until 20).map(i => Some(i / 2))))
          assert(rows.map(_._1).distinct.length > 1)
          rows.groupBy(_._2).foreach { case (key, equal) =>
            assert(equal.map(_._1).distinct.length === 1, key)
          }
          rows.groupBy(_._1).values.foreach { partition =>
            assert(partition.map(_._2) === partition.map(_._2).sorted)
          }
        }
      }
    }
  }

  test("SPARK-62161: range partitioning by OBJECT values") {
    withTempView("r") {
      withObjectConf() {
        spark.range(0, 100, 1, 4).selectExpr("object('a', id % 10, 'b', 100 - id) AS o")
          .createOrReplaceTempView("r")
        val ranges = spark.table("r").repartitionByRange(4, functions.col("o"))
          .selectExpr("spark_partition_id() AS p", "o.a * 1000 + o.b AS k")
          .groupBy("p").agg(functions.min("k"), functions.max("k")).orderBy("p").collect()
        assert(ranges.length > 1)
        ranges.sliding(2).foreach { case Array(a, b) => assert(a.getLong(2) < b.getLong(1)) }
      }
    }
  }

  test("SPARK-62161: joins that compare OBJECT values do not use them as keys") {
    withObjects("object('a', 1)", "object('a', 2)", "NULL") {
      withAndWithoutCodegen {
        Seq("a.o < b.o" -> Seq(Row(0, 1)),
            "array(a.o) = array(b.o)" -> Seq(Row(0, 0), Row(1, 1), Row(2, 2)),
            "struct(a.o) <=> struct(b.o)" -> Seq(Row(0, 0), Row(1, 1), Row(2, 2)))
            .foreach { case (condition, expected) =>
          val df = sql(s"SELECT a.id, b.id FROM t a JOIN t b ON $condition")
          checkAnswer(df, expected)
          val joins = collect(df.queryExecution.executedPlan) { case j: BaseJoinExec => j }
          assert(joins.nonEmpty && joins.forall(_.leftKeys.isEmpty), df.queryExecution)
        }
      }
    }
  }

  test("SPARK-62161: both analyzers order OBJECT values alike") {
    Seq("false", "true").foreach { singlePass =>
      withObjectConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass) {
        // `checkAnswer` needs a deserializer, which the single-pass analyzer does not support.
        assert(sql("""SELECT object('a', 1, 'b', 2) < object('a', 1L, 'B', 3),
            |  object('a', 1) >= object('a', 2),
            |  array(object('a', 1)) = array(object('a', 1)),
            |  array(object('a', DATE'2020-01-01')) =
            |    array(object('A', TIMESTAMP'2020-01-01 00:00:00'))""".stripMargin).collect() ===
          Array(Row(true, false, true, true)))
        assert(sql("SELECT o FROM VALUES (object('a', 2)), (object('a', 1)) AS t(o) " +
          "ORDER BY o LIMIT 1").collect() === Array(Row(Row(1))))
      }
    }
  }
}
