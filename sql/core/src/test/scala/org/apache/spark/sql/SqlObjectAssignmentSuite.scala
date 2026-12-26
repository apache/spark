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

import org.apache.spark.{SparkConf, SparkRuntimeException}
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTableCatalog
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class SqlObjectAssignmentSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)
    .set("spark.sql.catalog.rowcat", classOf[InMemoryRowLevelOperationTableCatalog].getName)

  private def withObjectAssignmentConf(caseSensitive: Boolean = false)(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString,
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> "ANSI")(f)
  }

  test("SPARK-62167: INSERT assigns OBJECT attributes positionally by name") {
    withObjectAssignmentConf() {
      withTable("testcat.t") {
        sql("CREATE TABLE testcat.t (o OBJECT<a BIGINT NOT NULL, b STRING NOT NULL>)")
        sql("INSERT INTO testcat.t SELECT object('a', 1L, 'b', 'exact')")
        sql("INSERT INTO testcat.t SELECT object('a', 2, 'b', 'widened')")
        checkAnswer(
          spark.table("testcat.t"),
          Seq(Row(Row(1L, "exact")), Row(Row(2L, "widened"))))
      }
    }
  }

  test("SPARK-62167: INSERT rejects incompatible OBJECT assignments") {
    withObjectAssignmentConf() {
      withTable("testcat.objects", "testcat.structs") {
        sql("CREATE TABLE testcat.objects " +
          "(o OBJECT<a BIGINT NOT NULL, b STRING NOT NULL>)")
        sql("CREATE TABLE testcat.structs (s STRUCT<a: BIGINT, b: STRING>)")

        Seq(
          "object('b', 1, 'a', 'x')",
          "object('renamed', 1, 'b', 'x')",
          "object('a', 1)",
          "object('a', array(1), 'b', 'x')",
          "object('a', CAST(NULL AS BIGINT), 'b', 'x')",
          "named_struct('a', 1L, 'b', 'x')").foreach { value =>
          intercept[AnalysisException] {
            sql(s"INSERT INTO testcat.objects SELECT $value")
          }
        }

        intercept[AnalysisException] {
          sql("INSERT INTO testcat.structs SELECT object('a', 1L, 'b', 'x')")
        }
      }
    }
  }

  test("SPARK-62167: OBJECT assignment uses the active resolver") {
    withTable("testcat.case_insensitive", "testcat.case_sensitive") {
      withObjectAssignmentConf(caseSensitive = false) {
        sql("CREATE TABLE testcat.case_insensitive (o OBJECT<A BIGINT NOT NULL>)")
        sql("INSERT INTO testcat.case_insensitive SELECT object('a', 1)")
        checkAnswer(spark.table("testcat.case_insensitive"), Row(Row(1L)))
      }

      withObjectAssignmentConf(caseSensitive = true) {
        sql("CREATE TABLE testcat.case_sensitive (o OBJECT<A BIGINT NOT NULL>)")
        intercept[AnalysisException] {
          sql("INSERT INTO testcat.case_sensitive SELECT object('a', 1)")
        }
      }
    }
  }

  test("SPARK-62167: INSERT assigns nested OBJECT values") {
    withObjectAssignmentConf() {
      Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN)
          .foreach { codegenMode =>
        withClue(s"codegenMode=$codegenMode: ") {
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode.toString) {
            withTable("testcat.nested") {
              sql(
                """CREATE TABLE testcat.nested (
                  |  a ARRAY<OBJECT<v BIGINT NOT NULL>>,
                  |  m MAP<STRING, OBJECT<v BIGINT NOT NULL>>,
                  |  s STRUCT<o: OBJECT<v BIGINT NOT NULL> NOT NULL>)
                  |""".stripMargin)
              sql(
                """INSERT INTO testcat.nested
                  |SELECT
                  |  array(object('v', CAST(id AS INT))),
                  |  map('k', object('v', CAST(id + 10 AS INT))),
                  |  named_struct('o', object('v', CAST(id + 20 AS INT)))
                  |FROM range(2)
                  |""".stripMargin)
              checkAnswer(
                spark.table("testcat.nested"),
                Seq(
                  Row(Seq(Row(0L)), Map("k" -> Row(10L)), Row(Row(20L))),
                  Row(Seq(Row(1L)), Map("k" -> Row(11L)), Row(Row(21L)))))
            }
          }
        }
      }

      withTable("testcat.nested_array", "testcat.nested_map", "testcat.nested_struct") {
        sql("CREATE TABLE testcat.nested_array (v ARRAY<OBJECT<a BIGINT NOT NULL>>)")
        sql("CREATE TABLE testcat.nested_map (v MAP<STRING, OBJECT<a BIGINT NOT NULL>>)")
        sql("CREATE TABLE testcat.nested_struct " +
          "(v STRUCT<o: OBJECT<a BIGINT NOT NULL> NOT NULL>)")

        Seq(
          "INSERT INTO testcat.nested_array SELECT array(object('renamed', 1))",
          "INSERT INTO testcat.nested_map SELECT map('k', object('a', array(1)))",
          "INSERT INTO testcat.nested_struct SELECT " +
            "named_struct('o', object('a', CAST(NULL AS INT)))").foreach { statement =>
          intercept[AnalysisException](sql(statement))
        }
      }
    }
  }

  test("SPARK-62167: OBJECT attributes convert as STRUCT fields do") {
    withObjectAssignmentConf() {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
        Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN)
            .foreach { codegenMode =>
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode.toString) {
            withClue(s"codegenMode=$codegenMode: ") {
              withTable("testcat.objects", "testcat.structs") {
                val source = "SELECT %s('n', NULL, 'd', CAST(id + 0.5 AS DOUBLE), " +
                  "'ts', TIMESTAMP_NTZ'2020-01-01 00:00:00') FROM range(2)"
                sql("CREATE TABLE testcat.objects (v OBJECT<n INT, d INT NOT NULL, ts TIMESTAMP>)")
                sql("CREATE TABLE testcat.structs (v STRUCT<n INT, d INT NOT NULL, ts TIMESTAMP>)")
                sql("INSERT INTO testcat.objects " + source.format("object"))
                sql("INSERT INTO testcat.structs " + source.format("named_struct"))
                checkAnswer(
                  spark.table("testcat.objects"), spark.table("testcat.structs").collect().toSeq)
                checkAnswer(
                  spark.table("testcat.objects"),
                  Seq(0, 1).map(d =>
                    Row(Row(null, d, java.sql.Timestamp.from(
                      java.time.Instant.parse("2020-01-01T08:00:00Z"))))))
                sql("INSERT INTO testcat.objects VALUES (NULL)")
                assert(spark.table("testcat.objects").where("v IS NULL").count() === 1)
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-62167: implicit conversions rejected for a STRUCT field are rejected in OBJECT") {
    withObjectAssignmentConf() {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        withTable("testcat.u", "testcat.n") {
          val uuid = "'00000000-0000-0000-0000-000000000001'"
          sql("CREATE TABLE testcat.u (o OBJECT<u UUID, i BIGINT>)")
          intercept[AnalysisException] {
            sql(s"INSERT INTO testcat.u SELECT object('u', $uuid, 'i', 1L)")
          }
          sql(s"INSERT INTO testcat.u SELECT object('u', CAST($uuid AS UUID), 'i', 1)")
          assert(spark.table("testcat.u").count() === 1)

          // BY NAME does not match a STRUCT in an OBJECT by position.
          sql("CREATE TABLE testcat.n (o OBJECT<s STRUCT<x INT, y INT>>)")
          intercept[AnalysisException] {
            sql("INSERT INTO testcat.n BY NAME " +
              "SELECT object('s', named_struct('y', 1, 'x', 2)) AS o")
          }
        }
      }
    }
  }

  test("SPARK-62167: assignment applies the length of a CHAR or VARCHAR attribute") {
    withObjectAssignmentConf() {
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        withTable("testcat.c") {
          sql("CREATE TABLE testcat.c (o OBJECT<c CHAR(3), v VARCHAR(3)>)")
          sql("INSERT INTO testcat.c SELECT object('c', 'a', 'v', 'b')")
          checkAnswer(spark.table("testcat.c"), Row(Row("a  ", "b")))
          Seq("object('c', 'abcd', 'v', 'b')", "object('c', 'a', 'v', 'abcd')").foreach { value =>
            intercept[SparkRuntimeException] {
              sql(s"INSERT INTO testcat.c SELECT $value")
            }
          }
        }
      }
    }
  }

  test("SPARK-62167: STRICT store assignment checks the attribute names and types") {
    withObjectAssignmentConf() {
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> "STRICT") {
        withTable("testcat.p") {
          sql("CREATE TABLE testcat.p (o OBJECT<a BIGINT, b STRING>)")
          sql("INSERT INTO testcat.p SELECT object('a', 1, 'b', 'x')")
          checkAnswer(spark.table("testcat.p"), Row(Row(1L, "x")))
          Seq(
            "object('b', 1, 'a', 'x')",
            "object('a', 1.5D, 'b', 'x')",
            "named_struct('a', 1, 'b', 'x')").foreach { value =>
            intercept[AnalysisException](sql(s"INSERT INTO testcat.p SELECT $value"))
          }
        }
      }
    }
  }

  test("SPARK-62167: UPDATE and MERGE assign OBJECT values") {
    withObjectAssignmentConf() {
      withTable("rowcat.t") {
        sql(
          """CREATE TABLE rowcat.t (
            |  id INT NOT NULL,
            |  o OBJECT<a BIGINT NOT NULL>,
            |  s STRUCT<o: OBJECT<a BIGINT NOT NULL> NOT NULL>,
            |  a ARRAY<OBJECT<a BIGINT NOT NULL>>,
            |  m MAP<STRING, OBJECT<a BIGINT NOT NULL>>)
            |""".stripMargin)

        def merge(clause: String): Unit = sql(
          s"""MERGE INTO rowcat.t target
             |USING (SELECT 1 AS id) source
             |ON target.id = source.id
             |$clause
             |""".stripMargin)

        merge(
          """WHEN NOT MATCHED THEN INSERT (id, o, s, a, m) VALUES (
            |  source.id,
            |  object('a', 1),
            |  named_struct('o', object('a', 2)),
            |  array(object('a', 3)),
            |  map('k', object('a', 4)))
            |""".stripMargin)
        checkAnswer(
          spark.table("rowcat.t"),
          Row(1, Row(1L), Row(Row(2L)), Seq(Row(3L)), Map("k" -> Row(4L))))

        val template = Seq(
          "o" -> "%s",
          "s" -> "named_struct('o', %s)",
          "a" -> "array(%s)",
          "m" -> "map('k', %s)")
        def assignments(value: String): Seq[String] =
          template.map { case (column, expr) => s"$column = ${expr.format(value)}" }

        sql(s"UPDATE rowcat.t SET ${assignments("object('A', 5)").mkString(", ")}")
        checkAnswer(
          spark.table("rowcat.t"),
          Row(1, Row(5L), Row(Row(5L)), Seq(Row(5L)), Map("k" -> Row(5L))))
        merge(s"WHEN MATCHED THEN UPDATE SET ${assignments("object('a', 6)").mkString(", ")}")
        checkAnswer(
          spark.table("rowcat.t"),
          Row(1, Row(6L), Row(Row(6L)), Seq(Row(6L)), Map("k" -> Row(6L))))

        Seq("object('b', 1)", "named_struct('a', 1)", "object('a', CAST(NULL AS INT))")
            .flatMap(assignments).foreach { assignment =>
          withClue(s"$assignment: ") {
            intercept[AnalysisException](sql(s"UPDATE rowcat.t SET $assignment"))
            intercept[AnalysisException](merge(s"WHEN MATCHED THEN UPDATE SET $assignment"))
          }
        }
      }
    }
  }
}
