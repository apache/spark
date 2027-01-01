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

import org.apache.spark.{SparkException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{InMemoryCatalog, InMemoryRelationCatalog}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.{SharedSparkSession, SQLTestUtils}
import org.apache.spark.sql.types.CharType

/** Tests for permanent views with OBJECT columns. */
trait SqlObjectViewSuiteBase extends QueryTest with SQLTestUtils {

  private def withObjectType[T](enabled: Boolean = true)(f: => T): Unit =
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled.toString)(f)

  private def columns(name: String): Seq[(String, String)] =
    sql(s"DESCRIBE TABLE $name").collect().map(r => r.getString(0) -> r.getString(1)).toSeq

  protected def withBothAnalyzers(f: => Unit): Unit = Seq("true", "false").foreach { singlePass =>
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false")(f)
  }

  test("SPARK-63484: create, replace and alter a view with OBJECT columns") {
    withObjectType() {
      withTable("t", "copy") {
        withView("v", "w", "renamed") {
          sql("CREATE TABLE t (id INT, o OBJECT<a INT, B STRING>) USING parquet")
          sql("INSERT INTO t VALUES (1, object('a', 1, 'B', 'x')), (2, NULL)")
          sql("CREATE VIEW v (i COMMENT 'c1', p COMMENT 'c2') AS SELECT id, o FROM t")
          checkAnswer(sql("DESCRIBE TABLE v"),
            Seq(Row("i", "int", "c1"), Row("p", "object<a:int,B:string>", "c2")))
          checkAnswer(sql("SELECT p, p.b FROM v"), Seq(Row(Row(1, "x"), "x"), Row(null, null)))

          sql("ALTER VIEW v SET TBLPROPERTIES ('k' = 'v')")
          sql("ALTER VIEW v RENAME TO renamed")
          assert(columns("renamed") === Seq("i" -> "int", "p" -> "object<a:int,B:string>"))
          sql("ALTER VIEW renamed RENAME TO v")

          sql("ALTER VIEW v AS SELECT object('z', id, 'y', o) AS q FROM t")
          assert(columns("v") === Seq("q" -> "object<z:int,y:object<a:int,B:string>>"))
          checkAnswer(sql("SELECT q.y.a, q.z FROM v"), Seq(Row(1, 1), Row(null, 2)))

          sql("""CREATE OR REPLACE VIEW v AS SELECT array(o) AS l, map('k', o) AS m,
                |  named_struct('o', o) AS s FROM t WHERE id = 1""".stripMargin)
          sql("CREATE VIEW w AS SELECT m['k'].B AS b, l, m, s FROM v")
          val types = Seq("b" -> "string", "l" -> "array<object<a:int,B:string>>",
            "m" -> "map<string,object<a:int,B:string>>",
            "s" -> "struct<o:object<a:int,B:string>>")
          val row = Row("x", Seq(Row(1, "x")), Map("k" -> Row(1, "x")), Row(Row(1, "x")))
          assert(columns("w") === types)
          checkAnswer(sql("SELECT * FROM w"), row)
          sql("CREATE TABLE copy USING parquet AS SELECT * FROM w")
          assert(columns("copy") === types)
          checkAnswer(sql("SELECT * FROM copy"), row)
        }
      }
    }
  }

  test("SPARK-63484: a view follows the OBJECT type flag") {
    withTable("t") {
      withView("stored", "created") {
        withObjectType() {
          sql("CREATE TABLE t (id INT, o OBJECT<a INT>) USING parquet")
          sql("INSERT INTO t VALUES (1, object('a', 1))")
          sql("CREATE VIEW created AS SELECT object('a', id) AS o FROM t")
          withBothAnalyzers(assert(sql("SELECT o FROM created").collect() === Array(Row(Row(1)))))
        }
        withObjectType(enabled = false) {
          // A view that only reads stored values does not need the flag.
          sql("CREATE VIEW stored AS SELECT o FROM t")
          sql("ALTER VIEW stored AS SELECT o, array(o) AS l FROM t")
          assert(columns("stored") === Seq("o" -> "object<a:int>", "l" -> "array<object<a:int>>"))
          withBothAnalyzers {
            assert(sql("SELECT o, l, o.a FROM stored").collect() ===
              Array(Row(Row(1), Seq(Row(1)), 1)))
          }
          val e = intercept[SparkException](sql("SELECT * FROM created"))
          assert(e.getCondition === "FEATURE_NOT_ENABLED")
          // Its description does not analyze the query.
          assert(columns("created") === Seq("o" -> "object<a:int>"))
        }
        // Only a value that the session sets takes precedence over the one that the view stores.
        spark.conf.unset(SQLConf.OBJECT_TYPE_ENABLED.key)
        withBothAnalyzers(assert(sql("SELECT o FROM created").collect() === Array(Row(Row(1)))))
        val e = intercept[SparkException](sql("SELECT object('a', 1)"))
        assert(e.getCondition === "FEATURE_NOT_ENABLED")
      }
    }
  }

  private val rejectedByBinding = "CANNOT_UP_CAST_DATATYPE"
  private val rejectedByCast = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION"
  private val original = "object<a:int,b:string>" -> Row(1, "2")

  // The new type of the column and its value, and for a view of the type OBJECT<a INT, b STRING>
  // the result with SCHEMA BINDING and with SCHEMA COMPENSATION: the error, or None if the view
  // still returns the original value. With SCHEMA [TYPE] EVOLUTION, it returns the new value.
  private val changes = Seq(
    ("object<a:int,b:string>", Row(1, "2"), None, None),
    // An up-cast, a cast that is not one, and one that can fail.
    ("object<a:smallint,b:string>", Row(1, "2"), None, None),
    ("object<a:bigint,b:string>", Row(1L, "2"), Some(rejectedByBinding), None),
    ("object<a:string,b:int>", Row("1", 2), Some(rejectedByBinding), None),
    // The names ignore the case, as the view was created without spark.sql.caseSensitive.
    ("object<A:int,b:string>", Row(1, "2"), None, None),
    ("object<b:string,a:int>", Row("2", 1), Some(rejectedByBinding), None),
    ("object<a:int,c:string>", Row(1, "2"), Some(rejectedByBinding), Some(rejectedByCast)),
    ("object<a:int>", Row(1), Some(rejectedByBinding), Some(rejectedByCast)),
    ("object<a:int,b:string,c:int>", Row(1, "2", 3),
      Some(rejectedByBinding), Some(rejectedByCast)),
    // Only SCHEMA COMPENSATION converts between STRUCT and OBJECT, like an explicit CAST.
    ("struct<a:int,b:string>", Row(1, "2"), Some(rejectedByBinding), None),
    ("struct<x:int,y:string>", Row(1, "2"), Some(rejectedByBinding), Some(rejectedByCast)))

  Seq("BINDING", "COMPENSATION", "TYPE EVOLUTION", "EVOLUTION").foreach { mode =>
    test(s"SPARK-63484: a view WITH SCHEMA $mode over a changed OBJECT") {
      changes.foreach { case (newType, newValue, binding, compensation) =>
        withClue(newType) {
          withObjectType() {
            withTable("t") {
              withView("v") {
                sql(s"CREATE TABLE t (o ${original._1}) USING parquet")
                sql(s"CREATE VIEW v WITH SCHEMA $mode AS SELECT o, array(o) AS l FROM t")
                sql("DROP TABLE t")
                sql(s"CREATE TABLE t (o $newType) USING parquet")
                val fields = newType.dropWhile(_ != '<').drop(1).dropRight(1).split(",")
                  .map(_.takeWhile(_ != ':')).zip(newValue.toSeq)
                  .map { case (name, value) => s"'$name', '$value'" }
                sql(s"""INSERT INTO t
                       |  SELECT CAST(named_struct(${fields.mkString(", ")}) AS $newType)
                       |""".stripMargin)

                val error = mode match {
                  case "BINDING" => binding
                  case "COMPENSATION" => compensation
                  case _ => None
                }
                val evolves = mode.contains("EVOLUTION")
                val (viewType, value) = if (evolves) newType -> newValue else original
                withBothAnalyzers {
                  error match {
                    case Some(condition) =>
                      val e = intercept[AnalysisException](sql("SELECT * FROM v"))
                      assert(e.getCondition === condition)
                    case None =>
                      val df = sql("SELECT * FROM v")
                      assert(df.schema.map(_.dataType.simpleString) ===
                        Seq(viewType, s"array<$viewType>"))
                      assert(df.collect() === Array(Row(value, Seq(value))))
                  }
                }
                // Reading a view that evolves stores the new types.
                assert(columns("v") === Seq("o" -> viewType, "l" -> s"array<$viewType>"))
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-63484: the cast of an OBJECT column of a view stays valid on the executors") {
    withObjectType() {
      // The schema mode of the view, the type of the column, its new type, its new value, and the
      // value that the view returns.
      Seq(
        ("COMPENSATION", "OBJECT<a INT, b STRING>", "OBJECT<b STRING, a INT>",
          "object('b', '2', 'a', 1)", Row(1, "2")),
        ("BINDING", "OBJECT<a INT>", "OBJECT<a SMALLINT>", "object('a', 1S)", Row(1))
      ).foreach { case (mode, oldType, newType, newValue, expected) =>
        withTable("t") {
          withView("v") {
            sql(s"CREATE TABLE t (o $oldType) USING parquet")
            sql(s"CREATE VIEW v WITH SCHEMA $mode AS SELECT o FROM t")
            sql("DROP TABLE t")
            sql(s"CREATE TABLE t (o $newType) USING parquet")
            sql(s"INSERT INTO t VALUES ($newValue)")
            for {
              wholeStage <- Seq("true", "false")
              factoryMode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")
            } withClue(s"$mode, $wholeStage, $factoryMode: ") {
              withSQLConf(
                  SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
                  SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode) {
                withBothAnalyzers {
                  // The attribute of the new OBJECT is NULL if the cast in it is not valid.
                  val rows = sql("SELECT object('x', o) FROM v").collect()
                  assert(rows === Array(Row(Row(expected))))
                }
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-63484: a view with a STRUCT over a column that is an OBJECT now") {
    withObjectType() {
      withTable("t") {
        withView("compensation", "binding") {
          sql("CREATE TABLE t (s STRUCT<a: INT, b: INT>) USING parquet")
          sql("CREATE VIEW compensation AS SELECT s FROM t")
          sql("CREATE VIEW binding WITH SCHEMA BINDING AS SELECT s FROM t")
          Seq("OBJECT<b: INT, a: INT>" -> "object", "STRUCT<b: INT, a: INT>" -> "named_struct")
            .foreach { case (newType, function) =>
              sql("DROP TABLE t")
              sql(s"CREATE TABLE t (s $newType) USING parquet")
              sql(s"INSERT INTO t VALUES ($function('b', 2, 'a', 1))")
              withBothAnalyzers {
                // By position, like an explicit CAST to a STRUCT.
                val df = sql("SELECT s FROM compensation")
                assert(df.schema("s").dataType.simpleString === "struct<a:int,b:int>")
                assert(df.collect() === Array(Row(Row(2, 1))), newType)
                if (function == "object") {
                  val e = intercept[AnalysisException](sql("SELECT s FROM binding"))
                  assert(e.getCondition === rejectedByBinding)
                } else {
                  assert(sql("SELECT s FROM binding").collect() === Array(Row(Row(2, 1))))
                }
              }
            }
        }
      }
    }
  }

  test("SPARK-63484: the OBJECT dimension of a metric view accepts an up-cast") {
    withObjectType() {
      withTable("t") {
        withView("mv") {
          sql("CREATE TABLE t (o OBJECT<a: INT>) USING parquet")
          sql("""CREATE VIEW mv WITH METRICS LANGUAGE YAML AS $$
                |version: 0.1
                |source: t
                |dimensions:
                |  - name: o
                |    expr: o
                |measures:
                |  - name: c
                |    expr: count(1)
                |$$""".stripMargin)
          sql("DROP TABLE t")
          sql("CREATE TABLE t (o OBJECT<a: SMALLINT>) USING parquet")
          sql("INSERT INTO t VALUES (object('a', 1S))")
          val df = sql("SELECT o, measure(c) FROM mv GROUP BY o")
          assert(df.schema("o").dataType.simpleString === "object<a:int>")
          checkAnswer(df, Row(Row(1), 1))
        }
      }
    }
  }

  test("SPARK-63484: a view matches OBJECT attributes with the case sensitivity it stores") {
    withObjectType() {
      for (caseSensitive <- Seq(true, false); mode <- Seq("BINDING", "COMPENSATION")) {
        withTable("t") {
          withView("v") {
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
              sql("CREATE TABLE t (o OBJECT<a INT>) USING parquet")
              sql(s"CREATE VIEW v WITH SCHEMA $mode AS SELECT o FROM t")
            }
            sql("DROP TABLE t")
            sql("CREATE TABLE t (o OBJECT<A SMALLINT>) USING parquet")
            sql("INSERT INTO t VALUES (object('A', 1S))")
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> (!caseSensitive).toString) {
              if (caseSensitive) {
                val e = intercept[AnalysisException](sql("SELECT * FROM v"))
                assert(e.getCondition ===
                  (if (mode == "BINDING") rejectedByBinding else rejectedByCast))
              } else {
                checkAnswer(sql("SELECT o.a FROM v"), Row(1))
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-63484: a view casts CHAR attributes of an OBJECT as those of a STRUCT") {
    withObjectType() {
      Seq("STRUCT" -> "named_struct", "OBJECT" -> "object").foreach { case (kind, function) =>
        withTable("t") {
          withView("v") {
            sql(s"CREATE TABLE t (o $kind<a: CHAR(3), n: INT>) USING parquet")
            sql("CREATE VIEW v AS SELECT o FROM t")
            sql("DROP TABLE t")
            sql(s"CREATE TABLE t (o $kind<a: CHAR(5), n: BIGINT>) USING parquet")
            sql(s"INSERT INTO t VALUES ($function('a', 'abcd', 'n', 1L))")
            withBothAnalyzers {
              assert(sql("SELECT o FROM v").collect() === Array(Row(Row("abcd ", 1))), kind)
            }
          }
        }
      }
    }
  }
}

class SqlObjectViewSuite extends SqlObjectViewSuiteBase with SharedSparkSession {

  test("SPARK-63484: a v2 view casts CHAR attributes of an OBJECT as those of a STRUCT") {
    val catalog = "test_view_catalog"
    withSQLConf(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      s"spark.sql.catalog.$catalog" -> classOf[InMemoryRelationCatalog].getName) {
      // The new types of the attributes a and n, the value of a, and the results of the two views
      // in each schema mode: the values, or the condition of the error.
      val changes = Seq(
        ("CHAR(3)", "INT", "ab", Right("ab "), Right("ab ")),
        ("CHAR(3)", "SMALLINT", "ab", Right("ab "), Right("ab ")),
        ("CHAR(5)", "INT", "ab", Right("ab "), Right("ab ")),
        ("CHAR(5)", "INT", "abcd", Left("EXCEED_LIMIT_LENGTH"), Left("EXCEED_LIMIT_LENGTH")),
        ("INT", "INT", "12", Left("CANNOT_UP_CAST_DATATYPE"), Right("12 ")))
      for {
        (kind, function) <- Seq("STRUCT" -> "named_struct", "OBJECT" -> "object")
        (mode, isBinding) <- Seq("BINDING" -> true, "COMPENSATION" -> false)
        (typeA, typeN, value, binding, compensation) <- changes
      } withClue(s"$kind, $mode, $typeA, $typeN, $value: ") {
        withTable("t") {
          def createTable(typeA: String, typeN: String): Unit =
            sql(s"CREATE TABLE t (o $kind<a: $typeA, n: $typeN>, a $typeA, n $typeN) USING parquet")
          // One view reads the column, and the other one builds the value from two columns.
          val queries = Seq("SELECT o FROM t", s"SELECT $function('a', a, 'n', n) AS o FROM t")
          val views = queries.indices.map(i => s"$catalog.ns.v$i")
          try {
            createTable("CHAR(3)", "INT")
            views.zip(queries).foreach { case (view, query) =>
              sql(s"CREATE VIEW $view WITH SCHEMA $mode AS $query")
            }
            sql("DROP TABLE t")
            createTable(typeA, typeN)
            val typed = if (typeA == "INT") value else s"'$value'"
            sql(s"INSERT INTO t VALUES ($function('a', $typed, 'n', 1Y), $typed, 1Y)")
            views.foreach { view =>
              withBothAnalyzers {
                val result = try {
                  Right(sql(s"SELECT o FROM $view").collect().toSeq)
                } catch {
                  case e: SparkThrowable => Left(e.getCondition)
                }
                val expected = if (isBinding) binding else compensation
                assert(result === expected.map(a => Seq(Row(Row(a, 1)))), view)
              }
            }
          } finally {
            views.foreach(view => sql(s"DROP VIEW IF EXISTS $view"))
          }
        }
      }
    }
  }

  /** Checks that reading the view `name` does not cast a value, except for its nullability. */
  private def checkNoCast(name: String, filter: String, expected: Seq[Row]): Unit = {
    val df = sql(s"SELECT o FROM $name WHERE $filter")
    assert(df.collect().toSeq === expected)
    val casts = df.queryExecution.analyzed.flatMap(_.expressions).flatMap(_.collect {
      case c: Cast if !DataTypeUtils.equalsIgnoreAllNullability(c.child.dataType, c.dataType) =>
        c.sql
    })
    assert(casts === Nil)
  }

  test("SPARK-63484: a v2 view does not cast an unchanged OBJECT with CHAR attributes") {
    val view = "test_view_catalog.ns.v"
    val v2Table = "test_table_catalog.ns.t"
    val v2TableWithChar = "test_table_catalog.ns.c"
    withSQLConf(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      "spark.sql.catalog.test_view_catalog" -> classOf[InMemoryRelationCatalog].getName,
      "spark.sql.catalog.test_table_catalog" -> classOf[InMemoryCatalog].getName) {
      Seq("STRUCT" -> "named_struct", "OBJECT" -> "object").foreach { case (kind, function) =>
        withClue(s"$kind: ") {
          withTempPath { path =>
            withTable("t", v2Table, v2TableWithChar) {
              // The value is longer than the type of the table allows. A read does not check this.
              sql("SELECT 'toolong' AS c, 1 AS n").write.parquet(path.getCanonicalPath)
              sql(s"CREATE TABLE t (c CHAR(3), n INT) USING parquet LOCATION '${path.toURI}'")
              // The scan of this table keeps the NOT NULL, which the type string does not have.
              sql(s"CREATE TABLE $v2Table (o $kind<a: CHAR(3), n: INT NOT NULL>)")
              sql(s"INSERT INTO $v2Table VALUES ($function('a', 'ab', 'n', 1))")
              // A read pads only the column c, and passes o through.
              sql(s"CREATE TABLE $v2TableWithChar " +
                s"(c CHAR(3), o $kind<a: VARCHAR(5), n: INT NOT NULL>)")
              sql(s"INSERT INTO $v2TableWithChar VALUES ('x', $function('a', 'ab', 'n', 1))")
              val row = Row(Row("toolong", 1))
              val queries = Seq(
                (s"SELECT $function('a', c, 'n', n) AS o FROM t", "o.a = 'toolong'", Seq(row)),
                // The attribute n is NOT NULL in only one of the branches.
                (s"SELECT $function('a', c, 'n', 1) AS o FROM t UNION ALL " +
                  s"SELECT $function('a', c, 'n', n) AS o FROM t",
                  "o.a = 'toolong'", Seq(row, row)),
                (s"SELECT $function('a', c, 'n', n) AS o FROM t UNION ALL " +
                  s"SELECT $function('a', c, 'n', 1) AS o FROM t",
                  "o.a = 'toolong'", Seq(row, row)),
                (s"SELECT o FROM $v2Table", "o.n = 1", Seq(Row(Row("ab ", 1)))),
                (s"WITH w AS (SELECT o FROM $v2Table) SELECT o FROM w UNION ALL SELECT o FROM w",
                  "o.n = 1", Seq.fill(2)(Row(Row("ab ", 1)))),
                (s"SELECT o FROM $v2TableWithChar", "o.n = 1", Seq(Row(Row("ab", 1)))))
              for {
                (query, filter, expected) <- queries
                padding <- Seq("true", "false")
              } withClue(s"$query, $padding: ") {
                // The view stores the setting.
                withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> padding) {
                  try {
                    sql(s"CREATE VIEW $view AS $query")
                    if (query.contains("test_table_catalog")) {
                      // The single-pass analyzer does not support tables of a v2 catalog.
                      checkNoCast(view, filter, expected)
                    } else {
                      withBothAnalyzers(checkNoCast(view, filter, expected))
                    }
                  } finally {
                    sql(s"DROP VIEW IF EXISTS $view")
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-63484: a set operation keeps the CHAR length of an attribute at any depth") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (c CHAR(3), n INT) USING parquet")
        for {
          operator <- Seq("UNION ALL", "INTERSECT", "EXCEPT")
          (prefix, suffix) <- Seq(
            "array(" -> ")",
            "map('k', " -> ")",
            "named_struct('s', " -> ")",
            "object('s', " -> ")")
          // INTERSECT and EXCEPT cannot compare a MAP.
          if operator == "UNION ALL" || !prefix.startsWith("map")
        } withClue(s"$operator, $prefix: ") {
          // The attribute n is NOT NULL in only the first branch.
          val Seq(left, right) = Seq("1", "n").map { n =>
            s"SELECT ${prefix}object('a', c, 'n', $n)$suffix AS v FROM t"
          }
          withBothAnalyzers {
            val output = sql(s"$left $operator $right").queryExecution.analyzed.output.head
            val restored =
              CharVarcharUtils.restoreCharVarcharTypes(output.dataType, output.metadata)
            assert(restored.existsRecursively(_ == CharType(3)), restored.catalogString)
          }
        }
      }
    }
  }

  test("SPARK-63484: a v2 view over a set operation keeps the CHAR length of an attribute") {
    val view = "test_view_catalog.ns.v"
    withSQLConf(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      "spark.sql.catalog.test_view_catalog" -> classOf[InMemoryRelationCatalog].getName) {
      for {
        function <- Seq("named_struct", "object")
        operator <- Seq("UNION ALL", "INTERSECT", "EXCEPT")
        // The attribute n is NOT NULL in only one of the branches.
        (left, right) <- Seq("n" -> "2", "2" -> "n")
      } withClue(s"$function, $operator, $left, $right: ") {
        withTable("t") {
          sql("CREATE TABLE t (c CHAR(3), n INT) USING parquet")
          val filter = if (operator == "EXCEPT") "WHERE c = 'none'" else ""
          try {
            sql(s"CREATE VIEW $view AS SELECT $function('a', c, 'n', $left) AS o FROM t " +
              s"$operator SELECT $function('a', c, 'n', $right) AS o FROM t $filter")
            sql("DROP TABLE t")
            sql("CREATE TABLE t (c CHAR(5), n INT) USING parquet")
            sql("INSERT INTO t VALUES ('abcd', 2)")
            withBothAnalyzers {
              checkError(
                exception = intercept[SparkRuntimeException] {
                  sql(s"SELECT o FROM $view").collect()
                },
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "3"))
            }
          } finally {
            sql(s"DROP VIEW IF EXISTS $view")
          }
        }
      }
    }
  }
}
