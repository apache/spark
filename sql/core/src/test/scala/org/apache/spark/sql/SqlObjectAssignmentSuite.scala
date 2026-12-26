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

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkRuntimeException}
import org.apache.spark.sql.catalyst.encoders.{ExamplePoint, ExamplePointUDT}
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTableCatalog
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.SimpleInsertSource
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, SqlObjectType, StructField, StructType}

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

  private def assertCondition(condition: String)(f: => Unit): Unit = {
    val e = intercept[AnalysisException](f)
    assert(e.getCondition === condition, e.getMessage)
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
          "object('b', 1, 'a', 'x')" -> "UNEXPECTED_COLUMN_NAME",
          "object('renamed', 1, 'b', 'x')" -> "UNEXPECTED_COLUMN_NAME",
          "object('a', 1)" -> "STRUCT_MISSING_FIELDS",
          "object('a', array(1), 'b', 'x')" -> "CANNOT_SAFELY_CAST",
          "object('a', CAST(NULL AS BIGINT), 'b', 'x')" -> "NULLABLE_COLUMN",
          "named_struct('a', 1L, 'b', 'x')" -> "CANNOT_SAFELY_CAST"
        ).foreach { case (value, error) =>
          assertCondition(s"INCOMPATIBLE_DATA_FOR_TABLE.$error") {
            sql(s"INSERT INTO testcat.objects SELECT $value")
          }
        }

        assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST") {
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
        assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME") {
          sql("INSERT INTO testcat.case_sensitive SELECT object('a', 1)")
        }
        assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION") {
          sql("DECLARE OR REPLACE VARIABLE object_var OBJECT<A BIGINT> DEFAULT object('a', 1)")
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
          "nested_array SELECT array(object('renamed', 1))" -> "UNEXPECTED_COLUMN_NAME",
          "nested_map SELECT map('k', object('a', array(1)))" -> "CANNOT_SAFELY_CAST",
          "nested_struct SELECT named_struct('o', object('a', CAST(NULL AS INT)))" ->
            "NULLABLE_COLUMN").foreach { case (insert, error) =>
          assertCondition(s"INCOMPATIBLE_DATA_FOR_TABLE.$error") {
            sql(s"INSERT INTO testcat.$insert")
          }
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
                val source = "SELECT %s('n', NULL, 'd', id + 0.5D, " +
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
          assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST") {
            sql(s"INSERT INTO testcat.u SELECT object('u', $uuid, 'i', 1L)")
          }
          sql(s"INSERT INTO testcat.u SELECT object('u', CAST($uuid AS UUID), 'i', 1)")
          assert(spark.table("testcat.u").count() === 1)

          // BY NAME does not match a STRUCT in an OBJECT by position.
          sql("CREATE TABLE testcat.n (o OBJECT<s STRUCT<x INT, y INT>>)")
          assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME") {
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
            "object('b', 1, 'a', 'x')" -> "UNEXPECTED_COLUMN_NAME",
            "object('a', 1.5D, 'b', 'x')" -> "CANNOT_SAFELY_CAST",
            "named_struct('a', 1, 'b', 'x')" -> "CANNOT_SAFELY_CAST"
          ).foreach { case (value, error) =>
            assertCondition(s"INCOMPATIBLE_DATA_FOR_TABLE.$error") {
              sql(s"INSERT INTO testcat.p SELECT $value")
            }
          }
        }
      }
    }
  }

  test("SPARK-62167: schema evolution keeps the attributes of an OBJECT") {
    withObjectAssignmentConf() {
      withTable("rowcat.e") {
        sql("CREATE TABLE rowcat.e (id INT, o OBJECT<a BIGINT>) " +
          "TBLPROPERTIES ('auto-schema-evolution' = 'true')")
        sql("INSERT WITH SCHEMA EVOLUTION INTO rowcat.e SELECT 1, object('a', 1L)")
        sql("INSERT WITH SCHEMA EVOLUTION INTO rowcat.e SELECT 2, object('a', 2)")
        sql(
          """MERGE WITH SCHEMA EVOLUTION INTO rowcat.e t
            |USING (SELECT 1 AS id, object('a', 3) AS o) s ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET *
            |""".stripMargin)
        checkAnswer(spark.table("rowcat.e"), Seq(Row(1, Row(3L)), Row(2, Row(2L))))
        assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_STRUCT_FIELDS") {
          sql("INSERT WITH SCHEMA EVOLUTION INTO rowcat.e SELECT 3, object('a', 1L, 'b', 2)")
        }
      }
    }
  }

  test("SPARK-62167: an overflow in an OBJECT attribute reports the column") {
    withObjectAssignmentConf() {
      withTable("testcat.o") {
        sql("CREATE TABLE testcat.o (o OBJECT<a INT>, l ARRAY<OBJECT<a INT>>)")
        Seq("o" -> "object('a', 3000000000L), NULL", "l" -> "NULL, array(object('a', 3000000000L))")
            .foreach { case (column, values) =>
          val e = intercept[SparkArithmeticException] {
            sql(s"INSERT INTO testcat.o SELECT $values").collect()
          }
          assert(e.getCondition === "CAST_OVERFLOW_IN_TABLE_INSERT")
          assert(e.getMessageParameters.get("columnName").contains(s"`$column`"))
        }
      }
    }
  }

  test("SPARK-62167: assignment unwraps a UDT attribute") {
    withObjectAssignmentConf() {
      withTable("testcat.p") {
        val point = new ExamplePointUDT
        val objectType = SqlObjectType(
          Array(StructField("p", point), StructField("i", IntegerType)))
        val source = spark.createDataFrame(
          java.util.Arrays.asList(Row(Row(new ExamplePoint(1.0, 2.0), 3)), Row(null)),
          new StructType().add("o", objectType))
        sql("CREATE TABLE testcat.p (o OBJECT<p ARRAY<DOUBLE>, i BIGINT>)")
        source.writeTo("testcat.p").append()
        checkAnswer(spark.table("testcat.p"), Seq(Row(Row(Seq(1.0, 2.0), 3L)), Row(null)))
      }
    }
  }

  test("SPARK-62167: a stored assignment stays valid under another case sensitivity") {
    withObjectAssignmentConf() {
      withUserDefinedFunction("object_arg" -> false) {
        withView("object_view") {
          sql("CREATE FUNCTION object_arg(o OBJECT<A BIGINT> DEFAULT object('a', 1)) " +
            "RETURNS OBJECT<a BIGINT> RETURN o")
          sql("CREATE VIEW object_view AS " +
            "SELECT CAST(object_arg(object('a', CAST(id AS INT))) AS STRING) AS s FROM range(2)")
          Seq("true", "false").foreach { caseSensitive =>
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
              checkAnswer(sql("SELECT s FROM object_view"), Seq(Row("{0}"), Row("{1}")))
              checkAnswer(sql("SELECT CAST(object_arg() AS STRING)"), Row("{1}"))
            }
          }
        }
      }
    }
  }

  test("SPARK-62167: FETCH assigns OBJECT values as SET does") {
    def fetch(variableType: String, value: String): DataFrame = sql(
      s"""BEGIN
         |  DECLARE v $variableType;
         |  DECLARE c CURSOR FOR SELECT $value AS o;
         |  OPEN c;
         |  FETCH c INTO v;
         |  SELECT CAST(v AS STRING);
         |END
         |""".stripMargin)
    def withCursors(caseSensitive: Boolean)(f: => Unit): Unit =
      withObjectAssignmentConf(caseSensitive) {
        withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true")(f)
      }

    withCursors(caseSensitive = false) {
      checkAnswer(fetch("OBJECT<a BIGINT, B BIGINT>", "object('A', 1, 'b', 2)"), Row("{1, 2}"))
      checkAnswer(fetch("ARRAY<OBJECT<a BIGINT>>", "array(object('a', 1))"), Row("[{1}]"))
      Seq(
        "OBJECT<a BIGINT, b BIGINT>" -> "object('b', 1, 'a', 2)",
        "OBJECT<a BIGINT>" -> "object('zz', 1)",
        "OBJECT<a BIGINT NOT NULL>" -> "object('a', CAST(NULL AS INT))",
        "OBJECT<a BIGINT, b BIGINT>" -> "object('a', 1)",
        "OBJECT<a BIGINT>" -> "named_struct('a', 1)",
        "STRUCT<a BIGINT>" -> "object('a', 1)").foreach { case (variableType, value) =>
        withClue(s"$value to $variableType: ") {
          assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")(fetch(variableType, value))
        }
      }
    }
    withCursors(caseSensitive = true) {
      assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION") {
        fetch("OBJECT<a BIGINT>", "object('A', 1)")
      }
    }
  }

  test("SPARK-62167: LEGACY store assignment compares the attribute names") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "LEGACY") {
      withTable("legacy_objects") {
        sql("CREATE TABLE legacy_objects (o OBJECT<a BIGINT>) " +
          s"USING ${classOf[SimpleInsertSource].getName}")
        sql("INSERT INTO legacy_objects SELECT object('A', 1)")
        def assertRejected(value: String): Unit =
          assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION") {
            sql(s"INSERT INTO legacy_objects SELECT $value")
          }
        assertRejected("object('b', 1)")
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true")(assertRejected("object('A', 1)"))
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

        Seq(
          "object('b', 1)" -> "UNEXPECTED_COLUMN_NAME",
          "named_struct('a', 1)" -> "CANNOT_SAFELY_CAST",
          "object('a', CAST(NULL AS INT))" -> "NULLABLE_COLUMN").foreach { case (value, error) =>
          assignments(value).foreach { assignment =>
            withClue(s"$assignment: ") {
              assertCondition(s"INCOMPATIBLE_DATA_FOR_TABLE.$error") {
                sql(s"UPDATE rowcat.t SET $assignment")
              }
              assertCondition(s"INCOMPATIBLE_DATA_FOR_TABLE.$error") {
                merge(s"WHEN MATCHED THEN UPDATE SET $assignment")
              }
            }
          }
        }
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME") {
            sql("UPDATE rowcat.t SET o = object('A', 7)")
          }
          // A table that Spark does not rewrite.
          withTable("testcat.r") {
            sql("CREATE TABLE testcat.r (id INT, o OBJECT<a BIGINT>)")
            assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION") {
              sql("UPDATE testcat.r SET o = object('A', 7)")
            }
            assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION") {
              sql("MERGE INTO testcat.r t USING (SELECT 1 AS id) s ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET o = object('A', 7)")
            }
          }
        }
      }
    }
  }
}
