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

import java.util.Locale

import org.apache.spark.SparkException
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.{SharedSparkSession, SQLTestUtils}

/** Tests for permanent views with OBJECT columns. */
trait SqlObjectViewSuiteBase extends QueryTest with SQLTestUtils {

  private def withObjectType[T](enabled: Boolean = true)(f: => T): Unit =
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled.toString)(f)

  private def columns(name: String): Seq[(String, String)] =
    sql(s"DESCRIBE TABLE $name").collect().map(r => r.getString(0) -> r.getString(1)).toSeq

  private def withBothAnalyzers(f: => Unit): Unit = Seq("true", "false").foreach { singlePass =>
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
    // Only an explicit CAST converts between STRUCT and OBJECT.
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
                // Reading a view that evolves stores the new types. It ignores the case of names.
                if (newType.toLowerCase(Locale.ROOT) == newType) {
                  assert(columns("v") === Seq("o" -> viewType, "l" -> s"array<$viewType>"))
                }
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-63484: a view matches OBJECT attributes with the case sensitivity it stores") {
    withObjectType() {
      Seq(true, false).foreach { caseSensitive =>
        withTable("t") {
          withView("v") {
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
              sql("CREATE TABLE t (o OBJECT<a INT>) USING parquet")
              sql("CREATE VIEW v AS SELECT o FROM t")
            }
            sql("DROP TABLE t")
            sql("CREATE TABLE t (o OBJECT<A BIGINT>) USING parquet")
            sql("INSERT INTO t VALUES (object('A', 1L))")
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> (!caseSensitive).toString) {
              if (caseSensitive) {
                val e = intercept[AnalysisException](sql("SELECT * FROM v"))
                assert(e.getCondition === rejectedByCast)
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

class SqlObjectViewSuite extends SqlObjectViewSuiteBase with SharedSparkSession
