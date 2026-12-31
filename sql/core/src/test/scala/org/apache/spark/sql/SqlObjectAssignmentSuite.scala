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

import org.apache.spark.{SparkArithmeticException, SparkConf, SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.catalyst.encoders.{ExamplePoint, ExamplePointUDT}
import org.apache.spark.sql.catalyst.expressions.{ArrayTransform, CodegenObjectFactoryMode, CreateObjectValue, Expression, UnwrapUDT}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNestedNotNull
import org.apache.spark.sql.catalyst.plans.logical.V2WriteCommand
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, DefaultValue, Identifier, InMemoryCatalog, InMemoryRowLevelOperationTableCatalog, TableCatalog, TableInfo}
import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{BaseRelation, InsertableRelation, SchemaRelationProvider, SimpleInsertSource}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, DataType, DoubleType, IntegerType, LongType, MapType, SqlObjectType, StringType, StructField, StructType}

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

  /** Asserts that `f` fails at run time for a NULL in the NOT NULL attribute or field at `path`. */
  private def assertNullRejected(path: String*)(f: => Unit): Unit = {
    val e = Iterator.iterate[Throwable](intercept[Exception](f))(_.getCause)
      .takeWhile(_ != null).toSeq
    checkError(
      exception = e.collectFirst { case e: SparkRuntimeException => e }.getOrElse(throw e.head),
      condition = "NOT_NULL_ASSERT_VIOLATION",
      parameters = Map("walkedTypePath" -> path.mkString("\n", "\n", "\n")))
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

  test("SPARK-62184: INSERT assigns OBJECT values that differ only in field metadata") {
    withObjectAssignmentConf() {
      withTable("testcat.src", "testcat.plain", "testcat.commented") {
        sql("CREATE TABLE testcat.src (id INT COMMENT 'c', n INT)")
        sql("INSERT INTO testcat.src VALUES (1, 2)")
        def columns(o: String): String =
          s"o $o, l ARRAY<$o>, m MAP<STRING, $o>, s STRUCT<o: $o>"
        def values(id: String): String = s"object('a', $id) AS o, array(object('a', $id)) AS l, " +
          s"map('k', object('a', $id)) AS m, named_struct('o', object('a', $id)) AS s"
        def row(i: Int): Row = Row(Row(i), Seq(Row(i)), Map("k" -> Row(i)), Row(Row(i)))
        Seq("testcat.plain" -> "OBJECT<a: INT>",
            "testcat.commented" -> "OBJECT<a: INT COMMENT 'x'>").foreach { case (table, o) =>
          sql(s"CREATE TABLE $table (${columns(o)})")
          sql(s"INSERT INTO $table SELECT ${values("id")} FROM testcat.src")
          sql(s"INSERT INTO $table SELECT ${values("n")} FROM testcat.src")
          sql(s"INSERT INTO $table BY NAME SELECT ${values("id")} FROM testcat.src")
          sql(s"SELECT ${values("id")} FROM testcat.src").writeTo(table).append()
          checkAnswer(spark.table(table), Seq(row(1), row(2), row(1), row(1)))
          sql(s"INSERT OVERWRITE $table SELECT ${values("id")} FROM testcat.src")
          checkAnswer(spark.table(table), row(1))
        }
      }
    }
  }

  test("SPARK-62184: INSERT assigns a CHAR value to a CHAR attribute") {
    Seq(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key,
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key).foreach { conf =>
      withObjectAssignmentConf() {
        withSQLConf(conf -> "true") {
          withTable("testcat.src", "testcat.t") {
            sql("CREATE TABLE testcat.src (c CHAR(5) COMMENT 'c')")
            sql("INSERT INTO testcat.src VALUES ('ab')")
            sql("CREATE TABLE testcat.t (o OBJECT<c CHAR(5)>)")
            sql("INSERT INTO testcat.t SELECT object('c', c) FROM testcat.src")
            checkAnswer(spark.table("testcat.t"), Row(Row("ab   ")))
          }
        }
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
          "named_struct('a', 1L, 'b', 'x')" -> "CANNOT_SAFELY_CAST"
        ).foreach { case (value, error) =>
          assertCondition(s"INCOMPATIBLE_DATA_FOR_TABLE.$error") {
            sql(s"INSERT INTO testcat.objects SELECT $value")
          }
        }
        assertNullRejected("o", "a") {
          sql("INSERT INTO testcat.objects SELECT object('a', CAST(NULL AS BIGINT), 'b', 'x')")
        }

        assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST") {
          sql("INSERT INTO testcat.structs SELECT object('a', 1L, 'b', 'x')")
        }
      }
    }
  }

  test("SPARK-62183: a generated OBJECT column accepts an attribute that is NOT NULL") {
    withObjectAssignmentConf() {
      withTable("testcat.g") {
        sql("CREATE TABLE testcat.g (id INT, " +
          "o OBJECT<a INT> GENERATED ALWAYS AS (object('a', coalesce(id, 0))))")
        sql("INSERT INTO testcat.g(id) VALUES (1), (NULL)")
        checkAnswer(spark.table("testcat.g"), Seq(Row(1, Row(1)), Row(null, Row(0))))
      }
      Seq("object('a', 1L)", "object('A', 1)", "named_struct('a', 1)").foreach { expr =>
        assertCondition("UNSUPPORTED_EXPRESSION_GENERATED_COLUMN") {
          sql(s"CREATE TABLE testcat.g (id INT, o OBJECT<a INT> GENERATED ALWAYS AS ($expr))")
        }
      }
    }
  }

  test("SPARK-62183: a write stays valid when the optimizer makes an attribute NOT NULL") {
    withObjectAssignmentConf() {
      // `nullif(id, NULL)` is nullable in the analyzed plan, and `id` in the optimized one.
      val values = "object('a', nullif(id, NULL)) AS o, array(object('a', nullif(id, NULL))) AS l"
      val columns = "(id BIGINT, o OBJECT<a: BIGINT>, l ARRAY<OBJECT<a: BIGINT>>)"
      def row(id: Long, a: Long): Row = Row(id, Row(a), Seq(Row(a)))

      withTable("testcat.t") {
        sql(s"CREATE TABLE testcat.t $columns")
        sql(s"INSERT INTO testcat.t SELECT id, $values FROM range(2)")
        sql(s"INSERT INTO testcat.t BY NAME SELECT $values, id FROM range(2, 3)")
        checkAnswer(spark.table("testcat.t"), Seq(row(0, 0), row(1, 1), row(2, 2)))
        sql(s"INSERT OVERWRITE testcat.t SELECT id, $values FROM range(3, 4)")
        checkAnswer(spark.table("testcat.t"), row(3, 3))
      }

      withTable("rowcat.ns.t") {
        sql(s"CREATE TABLE rowcat.ns.t $columns")
        sql("INSERT INTO rowcat.ns.t " +
          "SELECT id, object('a', id), array(object('a', id)) FROM range(2)")
        sql("UPDATE rowcat.ns.t SET o = object('a', nullif(coalesce(id, 0L) + 5L, NULL))")
        checkAnswer(
          spark.table("rowcat.ns.t"),
          Seq(Row(0L, Row(5L), Seq(Row(0L))), Row(1L, Row(6L), Seq(Row(1L)))))
        sql(
          s"""MERGE INTO rowcat.ns.t t
             |USING (SELECT id, $values FROM range(1, 3)) s
             |ON t.id = s.id
             |WHEN MATCHED THEN UPDATE SET o = s.o
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin)
        checkAnswer(
          spark.table("rowcat.ns.t"),
          Seq(Row(0L, Row(5L), Seq(Row(0L))), row(1, 1), row(2, 2)))
        // With a WHERE, the old and the new value are the branches of an IF (SPARK-62177).
        sql("UPDATE rowcat.ns.t SET o = object('a', 7L), l = array(object('a', 8L)) WHERE id = 1")
        sql("UPDATE rowcat.ns.t SET o = object('a', nullif(coalesce(id, 0L) + 9L, NULL)) " +
          "WHERE id = 0")
        checkAnswer(
          spark.table("rowcat.ns.t"),
          Seq(Row(0L, Row(9L), Seq(Row(0L))), Row(1L, Row(7L), Seq(Row(8L))), row(2, 2)))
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
          "nested_map SELECT map('k', object('a', array(1)))" -> "CANNOT_SAFELY_CAST"
        ).foreach { case (insert, error) =>
          assertCondition(s"INCOMPATIBLE_DATA_FOR_TABLE.$error") {
            sql(s"INSERT INTO testcat.$insert")
          }
        }
        assertNullRejected("v", "o", "a") {
          sql("INSERT INTO testcat.nested_struct " +
            "SELECT named_struct('o', object('a', CAST(NULL AS INT)))")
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

  test("SPARK-63364: the attributes of a variable whose type is inferred can be NULL") {
    withObjectAssignmentConf() {
      sql("DECLARE OR REPLACE VARIABLE object_var = object('a', 1, 'o', object('b', array(1)))")
      sql("SET VAR object_var = " +
        "object('a', CAST(NULL AS INT), 'o', object('b', array(CAST(NULL AS INT))))")
      checkAnswer(
        sql("SELECT object_var.a, coalesce(object_var.a, -1), " +
          "exists(object_var.o.b, x -> x IS NULL)"),
        Row(null, -1, true))
      sql("SET VAR object_var = DEFAULT")
      checkAnswer(sql("SELECT object_var.a"), Row(1))
      sql("DROP TEMPORARY VARIABLE object_var")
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
        // The error suggests an explicit CAST where one works.
        ("OBJECT<a BIGINT, b BIGINT>", "object('b', 1, 'a', 2)", "CAST_WITH_FUNC_SUGGESTION"),
        ("OBJECT<a BIGINT>", "object('zz', 1)", "CAST_WITHOUT_SUGGESTION"),
        ("OBJECT<a BIGINT, b BIGINT>", "object('a', 1)", "CAST_WITHOUT_SUGGESTION"),
        ("OBJECT<a BIGINT>", "named_struct('a', 1)", "CAST_WITH_FUNC_SUGGESTION"),
        ("STRUCT<a BIGINT>", "object('a', 1)", "CAST_WITH_FUNC_SUGGESTION")
      ).foreach { case (variableType, value, error) =>
        withClue(s"$value to $variableType: ") {
          assertCondition(s"DATATYPE_MISMATCH.$error")(fetch(variableType, value))
        }
      }
      assertNullRejected("v", "a") {
        fetch("OBJECT<a BIGINT NOT NULL>", "object('a', CAST(NULL AS INT))")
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
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "LEGACY", SQLConf.CASE_SENSITIVE.key -> "false") {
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

  test("SPARK-62167: LEGACY store assignment by name matches a STRUCT in an OBJECT by name") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "LEGACY", SQLConf.CASE_SENSITIVE.key -> "false") {
      withTable("legacy_t") {
        sql("CREATE TABLE legacy_t (o OBJECT<s STRUCT<x INT, y INT>>, " +
          "l ARRAY<OBJECT<m MAP<STRING, STRUCT<x INT, y INT>>>>) " +
          s"USING ${classOf[RecordingInsertSource].getName}")
        val nullArray = "CAST(NULL AS ARRAY<OBJECT<m MAP<STRING, STRUCT<x INT, y INT>>>>) AS l"
        def byName(o: String, l: String = nullArray): Seq[String] = Seq(
          s"INSERT INTO legacy_t BY NAME SELECT $l, $o AS o",
          s"INSERT INTO legacy_t (o, l) SELECT $o AS o, $l")
        def assertInserted(insert: String, expected: Row): Unit = withClue(s"$insert: ") {
          RecordingInsertSource.rows = Nil
          sql(insert)
          assert(RecordingInsertSource.rows === Seq(expected))
        }

        val swapped = "named_struct('y', 1, 'x', 2)"
        (byName(s"object('s', $swapped)") ++
          byName("CAST(NULL AS OBJECT<s STRUCT<x INT, y INT>>)",
            s"array(object('m', map('k', $swapped))) AS l")).foreach { insert =>
          withClue(s"$insert: ") {
            assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME")(sql(insert))
          }
        }
        // Generated names match by position, and types convert as LEGACY allows.
        Seq("named_struct('X', 1, 'y', 2)", "struct(1, 2)", "named_struct('x', '1', 'y', 2L)")
            .foreach { struct =>
          byName(s"object('s', $struct)").foreach(assertInserted(_, Row(Row(Row(1, 2)), null)))
        }
        // An insert by position does not compare the names.
        assertInserted(
          s"INSERT INTO legacy_t SELECT object('s', $swapped), $nullArray",
          Row(Row(Row(1, 2)), null))
        byName("object('renamed', named_struct('x', 1, 'y', 2))").foreach { insert =>
          assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")(sql(insert))
        }
      }
      withTable("legacy_keys") {
        sql("CREATE TABLE legacy_keys (o OBJECT<m MAP<STRUCT<x INT, y INT>, INT>>) " +
          s"USING ${classOf[SimpleInsertSource].getName}")
        Seq("BY NAME", "(o)").foreach { byName =>
          def insert(key: String): Unit =
            sql(s"INSERT INTO legacy_keys $byName SELECT object('m', map($key, 1)) AS o")
          withClue(s"$byName: ") {
            insert("named_struct('X', 1, 'y', 2)")
            assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME") {
              insert("named_struct('y', 1, 'x', 2)")
            }
          }
        }
      }
    }
  }

  test("SPARK-62167: assignment compares the attribute names of a nested OBJECT") {
    val nested = Seq(
      "ARRAY<OBJECT<a BIGINT>>" -> "array(object('%s', 1))",
      "MAP<STRING, OBJECT<a BIGINT>>" -> "map('k', object('%s', 1))",
      "MAP<OBJECT<a BIGINT>, STRING>" -> "map(object('%s', 1), 'x')",
      "STRUCT<o: OBJECT<a BIGINT>>" -> "named_struct('o', object('%s', 1))")
    // None of these paths uses `DataTypeUtils.canWrite`, which rejects the names on its own.
    def functionArgument(dataType: String, value: String): Unit =
      withUserDefinedFunction("nested_arg" -> true) {
        sql(s"CREATE TEMPORARY FUNCTION nested_arg(v $dataType) RETURNS STRING " +
          "RETURN CAST(v AS STRING)")
        sql(s"SELECT nested_arg($value)").collect()
      }
    def fetch(dataType: String, value: String): Unit =
      withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
        sql(
          s"""BEGIN
             |  DECLARE v $dataType;
             |  DECLARE c CURSOR FOR SELECT $value AS o;
             |  OPEN c;
             |  FETCH c INTO v;
             |  SELECT CAST(v AS STRING);
             |END
             |""".stripMargin).collect()
      }
    def legacyInsert(dataType: String, value: String): Unit =
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> "LEGACY") {
        withTable("legacy_nested") {
          sql(s"CREATE TABLE legacy_nested (v $dataType) " +
            s"USING ${classOf[SimpleInsertSource].getName}")
          sql(s"INSERT INTO legacy_nested SELECT $value")
        }
      }
    withObjectAssignmentConf() {
      for {
        (path, assign) <- Seq[(String, (String, String) => Unit)](
          "function argument" -> functionArgument,
          "FETCH" -> fetch,
          "LEGACY insert" -> legacyInsert)
        (dataType, value) <- nested
      } withClue(s"$path of $dataType: ") {
        assign(dataType, value.format("A"))
        assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION") {
          assign(dataType, value.format("renamed"))
        }
      }
    }
  }

  test("SPARK-62167: a DECLARE default assigns OBJECT values") {
    withObjectAssignmentConf() {
      sql("DECLARE OR REPLACE VARIABLE object_var OBJECT<a BIGINT> DEFAULT object('A', 1)")
      try {
        val df = sql("SELECT object_var")
        checkAnswer(df, Row(Row(1L)))
        assert(df.schema.head.dataType === SqlObjectType(Array(StructField("a", LongType))))
      } finally {
        sql("DROP TEMPORARY VARIABLE object_var")
      }
    }
  }

  test("SPARK-62167: DECLARE in a SQL script compares names by the setting when it runs") {
    Seq(
      "DECLARE v OBJECT<a INT> DEFAULT object('A', 1)",
      "DECLARE v OBJECT<a INT>; SET v = object('A', 1)"
    ).foreach { assignment =>
      Seq(true, false).foreach { caseSensitive =>
        withClue(s"$assignment, caseSensitive=$caseSensitive: ") {
          withObjectAssignmentConf(caseSensitive = !caseSensitive) {
            def result: DataFrame = sql(
              s"""BEGIN
                 |  EXECUTE IMMEDIATE 'SET ${SQLConf.CASE_SENSITIVE.key} = $caseSensitive';
                 |  BEGIN
                 |    $assignment;
                 |    SELECT CAST(v AS STRING);
                 |  END;
                 |END""".stripMargin)
            if (caseSensitive) {
              assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")(result.collect())
            } else {
              checkAnswer(result, Row("{1}"))
            }
          }
        }
      }
    }
  }

  test("SPARK-62167: SET VARIABLE assigns OBJECT values") {
    Seq("false", "true").foreach { singlePass =>
      def withVariable(dataType: String)(f: => Unit): Unit = {
        sql(s"DECLARE OR REPLACE VARIABLE object_var $dataType")
        try f finally sql("DROP TEMPORARY VARIABLE object_var")
      }
      // The single-pass analyzer resolves SET VARIABLE, but not DECLARE.
      def set(value: String): Unit =
        withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass) {
          sql(s"SET VARIABLE object_var = $value")
        }
      def assertRejected(value: String, error: String = "CAST_WITHOUT_SUGGESTION"): Unit =
        withClue(s"$value: ")(assertCondition(s"DATATYPE_MISMATCH.$error")(set(value)))
      withClue(s"singlePass=$singlePass: ") {
        withObjectAssignmentConf(caseSensitive = false) {
          withVariable("OBJECT<a BIGINT>") {
            set("object('A', 1)")
            val df = sql("SELECT object_var")
            checkAnswer(df, Row(Row(1L)))
            assert(df.schema.head.dataType === SqlObjectType(Array(StructField("a", LongType))))
          }
          withVariable("OBJECT<a BIGINT, b BIGINT>") {
            assertRejected("object('b', 1, 'a', 2)", "CAST_WITH_FUNC_SUGGESTION")
          }
        }
        withObjectAssignmentConf(caseSensitive = true) {
          withVariable("OBJECT<a BIGINT>") {
            assertRejected("object('A', 1)")
            set("object('a', 1)")
            checkAnswer(sql("SELECT object_var"), Row(Row(1L)))
          }
          withVariable("OBJECT<a INT, A INT>") {
            assertRejected("object('A', 1, 'a', 2)", "CAST_WITH_FUNC_SUGGESTION")
          }
          withVariable("OBJECT<a BIGINT, b BIGINT>") {
            assertRejected("object('b', 1, 'a', 2)", "CAST_WITH_FUNC_SUGGESTION")
          }
        }
      }
    }
  }

  test("SPARK-62167: SET VARIABLE and SQL functions do not convert a STRING attribute to UUID") {
    withObjectAssignmentConf() {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        withUserDefinedFunction("object_uuid" -> false) {
          val text = "'00000000-0000-0000-0000-000000000001'"
          val uuid = s"CAST($text AS UUID)"
          sql("CREATE FUNCTION object_uuid(o OBJECT<u UUID>) RETURNS STRING RETURN o.u::STRING")
          sql("DECLARE OR REPLACE VARIABLE object_var OBJECT<u UUID>")
          try {
            assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION") {
              sql(s"SET VARIABLE object_var = object('u', $text)")
            }
            assertCondition("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION") {
              sql(s"SELECT object_uuid(object('u', $text))")
            }
            sql(s"SET VARIABLE object_var = object('u', $uuid)")
            checkAnswer(sql(s"SELECT object_var = object('u', $uuid)"), Row(true))
            checkAnswer(
              sql(s"SELECT object_uuid(object('u', $uuid)) = $text"), Row(true))
          } finally {
            sql("DROP TEMPORARY VARIABLE object_var")
          }
        }
      }
    }
  }

  test("SPARK-62167: OBJECT column defaults of a DSv2 table") {
    def defaults(table: String): Map[String, DefaultValue] =
      spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[TableCatalog]
        .loadTable(Identifier.of(Array.empty, table)).columns()
        .map(c => c.name -> c.defaultValue).toMap
    def ts(s: String): java.sql.Timestamp = java.sql.Timestamp.from(java.time.Instant.parse(s))
    withObjectAssignmentConf() {
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
        withTable("testcat.d", "testcat.n") {
          // The conversion to TIMESTAMP depends on the time zone, so it does not fold.
          sql("""CREATE TABLE testcat.d (
                |  id INT,
                |  o OBJECT<d TIMESTAMP> DEFAULT object('d', DATE'2020-01-01'),
                |  l OBJECT<l ARRAY<TIMESTAMP>> DEFAULT object('l', array(DATE'2020-01-01')),
                |  a OBJECT<a BIGINT> DEFAULT object('A', 1),
                |  s STRUCT<d: TIMESTAMP> DEFAULT named_struct('d', DATE'2020-01-01'))
                |""".stripMargin)
          val columns = defaults("d")
          Seq("o", "l").foreach(c => assert(columns(c).getExpression == null, c))
          assert(columns("o").getSql === "object('d', DATE'2020-01-01')")
          Seq("a", "s").foreach(c => assert(columns(c).getExpression != null, c))
          sql("INSERT INTO testcat.d (id) VALUES (1)")
          sql("INSERT INTO testcat.d VALUES (2, DEFAULT, DEFAULT, DEFAULT, DEFAULT)")
          val t = ts("2020-01-01T08:00:00Z")
          checkAnswer(
            spark.table("testcat.d"),
            Seq(1, 2).map(id => Row(id, Row(t), Row(Seq(t)), Row(1L), Row(t))))

          withSQLConf("spark.sql.optimizer.datasourceV2ExprFolding" -> "false") {
            sql("CREATE TABLE testcat.n " +
              "(id INT, o OBJECT<a BIGINT> DEFAULT CAST(NULL AS OBJECT<a INT>))")
            sql("INSERT INTO testcat.n VALUES (1, DEFAULT)")
            checkAnswer(spark.table("testcat.n"), Row(1, null))
          }
        }
        withTable("rowcat.d") {
          // ALTER TABLE, UPDATE and MERGE.
          sql("CREATE TABLE rowcat.d (id INT NOT NULL, o OBJECT<d TIMESTAMP>)")
          sql("ALTER TABLE rowcat.d ALTER COLUMN o SET DEFAULT object('d', DATE'2020-01-01')")
          sql("INSERT INTO rowcat.d VALUES (1, NULL)")
          sql("UPDATE rowcat.d SET o = DEFAULT WHERE id = 1")
          sql("MERGE INTO rowcat.d t USING (SELECT 2 AS id) s ON t.id = s.id " +
            "WHEN NOT MATCHED THEN INSERT (id, o) VALUES (s.id, DEFAULT)")
          val t = ts("2020-01-01T08:00:00Z")
          checkAnswer(spark.table("rowcat.d"), Seq(Row(1, Row(t)), Row(2, Row(t))))
        }
      }
    }
  }

  test("SPARK-62167: named and positional calls bind an OBJECT default alike") {
    withObjectAssignmentConf() {
      withUserDefinedFunction("object_scalar" -> false, "object_table" -> false) {
        val params = "x INT, o OBJECT<A BIGINT> DEFAULT object('a', 1)"
        sql(s"CREATE FUNCTION object_scalar($params) RETURNS STRING RETURN CAST(o AS STRING)")
        sql(s"CREATE FUNCTION object_table($params) RETURNS TABLE (s STRING) " +
          "RETURN SELECT CAST(o AS STRING)")
        for {
          caseSensitive <- Seq("true", "false")
          args <- Seq("1", "x => 1", "x => 1, o => object('a', 1)")
        } withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
          withClue(s"caseSensitive=$caseSensitive, args=$args: ") {
            checkAnswer(sql(s"SELECT object_scalar($args)"), Row("{1}"))
            checkAnswer(sql(s"SELECT * FROM object_table($args)"), Row("{1}"))
          }
        }
      }
    }
  }

  test("SPARK-62167: assignment keeps a UDT attribute of a UDT column") {
    withObjectAssignmentConf() {
      withTable("testcat.p") {
        val point = new ExamplePointUDT
        def objectType(i: DataType): SqlObjectType = SqlObjectType(Array(
          StructField("p", point),
          StructField("s", new StructType().add("q", point).add("x", IntegerType, false)),
          StructField("i", i)))
        def points(i: Any): Row =
          Row(Row(new ExamplePoint(1.0, 2.0), Row(new ExamplePoint(3.0, 4.0), 5), i))
        def nullStruct(i: Any): Row = Row(Row(new ExamplePoint(1.0, 2.0), null, i))
        val source = spark.createDataFrame(
          java.util.Arrays.asList(points(3), nullStruct(4), Row(null)),
          new StructType().add("o", objectType(IntegerType)))
        // SQL has no syntax for a UDT column, and `writeTo(...).create()` drops NOT NULL.
        val columns =
          CatalogV2Util.structTypeToV2Columns(new StructType().add("o", objectType(LongType)))
        spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[TableCatalog]
          .createTable(
            Identifier.of(Array.empty, "p"),
            new TableInfo.Builder().withColumns(columns).build())
        source.writeTo("testcat.p").append()
        checkAnswer(spark.table("testcat.p"), Seq(points(3L), nullStruct(4L), Row(null)))
      }
    }
  }

  test("SPARK-62167: assignment unwraps a UDT in a STRUCT attribute") {
    withObjectAssignmentConf() {
      val structType = new StructType().add("q", new ExamplePointUDT).add("x", IntegerType, false)
      val objectType =
        SqlObjectType(Array(StructField("s", structType), StructField("i", IntegerType)))
      val source = spark.createDataFrame(
        java.util.Arrays.asList(
          Row(Row(Row(new ExamplePoint(1.0, 2.0), 5), 3)), Row(Row(null, 4)), Row(null)),
        new StructType().add("o", objectType))
      Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN)
          .foreach { codegenMode =>
        withClue(s"codegenMode=$codegenMode: ") {
          withSQLConf(
              SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode.toString,
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key ->
                (codegenMode == CodegenObjectFactoryMode.CODEGEN_ONLY).toString) {
            withTable("testcat.s") {
              sql("CREATE TABLE testcat.s " +
                "(o OBJECT<s STRUCT<q ARRAY<DOUBLE>, x BIGINT NOT NULL>, i BIGINT>)")
              source.writeTo("testcat.s").append()
              checkAnswer(
                spark.table("testcat.s"),
                Seq(Row(Row(Row(Seq(1.0, 2.0), 5L), 3L)), Row(Row(null, 4L)), Row(null)))
            }
          }
        }
      }
    }
  }

  test("SPARK-62167: assignment rebuilds only the attributes with a UDT to unwrap") {
    withObjectAssignmentConf() {
      withTable("testcat.kept", "testcat.mixed") {
        val udt = new ExamplePointUDT
        def objectType(q: DataType, n: DataType): SqlObjectType = SqlObjectType(Array(
          StructField("p", udt),
          StructField("tags", ArrayType(StringType)),
          StructField("q", q),
          StructField("n", n)))
        val (p, q) = (new ExamplePoint(1.0, 2.0), new ExamplePoint(3.0, 4.0))
        val source = spark.createDataFrame(
          java.util.Arrays.asList(Row(Row(p, Seq("x", null), q, 5)), Row(null)),
          new StructType().add("o", objectType(udt, IntegerType)))
        def append(table: String, column: SqlObjectType): Seq[Expression] = {
          // SQL has no syntax for a UDT column.
          spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[TableCatalog]
            .createTable(
              Identifier.of(Array.empty, table),
              new TableInfo.Builder().withColumns(CatalogV2Util.structTypeToV2Columns(
                new StructType().add("o", column))).build())
          val executions = QueryTest.withQueryExecutionsCaptured(spark) {
            source.writeTo(s"testcat.$table").append()
          }
          executions.flatMap(_.analyzed.collect { case w: V2WriteCommand => w.query })
            .flatMap(_.flatMap(_.expressions)).flatMap(_.collect {
              case e @ (_: ArrayTransform | _: CreateObjectValue | _: UnwrapUDT) => e
            })
        }

        assert(append("kept", objectType(udt, LongType)).isEmpty)
        checkAnswer(
          spark.table("testcat.kept"), Seq(Row(Row(p, Seq("x", null), q, 5L)), Row(null)))

        val rebuilt = append("mixed", objectType(ArrayType(DoubleType), LongType))
        assert(rebuilt.map(_.getClass.getSimpleName).sorted ===
          Seq("CreateObjectValue", "UnwrapUDT"))
        checkAnswer(
          spark.table("testcat.mixed"),
          Seq(Row(Row(p, Seq("x", null), Seq(3.0, 4.0), 5L)), Row(null)))
      }
    }
  }

  test("SPARK-62167: assignment of UDT values in an ARRAY or MAP attribute") {
    withObjectAssignmentConf() {
      withTable("testcat.points", "testcat.arrays") {
        val udt = new ExamplePointUDT
        def objectType(i: DataType): SqlObjectType = SqlObjectType(Array(
          StructField("l", ArrayType(udt)),
          StructField("v", MapType(StringType, udt)),
          StructField("k", MapType(udt, StringType)),
          StructField("i", i)))
        val (p, q, r) =
          (new ExamplePoint(1.0, 2.0), new ExamplePoint(3.0, 4.0), new ExamplePoint(5.0, 6.0))
        val source = spark.createDataFrame(
          java.util.Arrays.asList(
            Row(Row(Seq(p, null), Map("x" -> q), Map(r -> "y"), 7)), Row(null)),
          new StructType().add("o", objectType(IntegerType)))

        // The column declares the UDT at the same places, so the points are kept.
        spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[TableCatalog]
          .createTable(
            Identifier.of(Array.empty, "points"),
            new TableInfo.Builder().withColumns(CatalogV2Util.structTypeToV2Columns(
              new StructType().add("o", objectType(LongType)))).build())
        source.writeTo("testcat.points").append()
        assert(spark.table("testcat.points").schema.head.dataType === objectType(LongType))
        checkAnswer(
          spark.table("testcat.points"),
          Seq(Row(Row(Seq(p, null), Map("x" -> q), Map(r -> "y"), 7L)), Row(null)))

        // The column declares arrays there, so the points are unwrapped.
        sql("CREATE TABLE testcat.arrays (o OBJECT<l ARRAY<ARRAY<DOUBLE>>, " +
          "v MAP<STRING, ARRAY<DOUBLE>>, k MAP<ARRAY<DOUBLE>, STRING>, i BIGINT>)")
        source.writeTo("testcat.arrays").append()
        checkAnswer(
          spark.table("testcat.arrays"),
          Seq(
            Row(Row(Seq(Seq(1.0, 2.0), null), Map("x" -> Seq(3.0, 4.0)),
              Map(Seq(5.0, 6.0) -> "y"), 7L)),
            Row(null)))
      }
    }
  }

  test("SPARK-62167: UPDATE and MERGE assign OBJECT values with a UDT attribute") {
    withObjectAssignmentConf() {
      val udt = new ExamplePointUDT
      def objectType(i: DataType): SqlObjectType = SqlObjectType(Array(
        StructField("p", udt), StructField("l", ArrayType(udt)), StructField("i", i)))
      def point(x: Double): ExamplePoint = new ExamplePoint(x, x + 1)
      def points(x: Double, i: Any): Row = Row(point(x), Seq(point(x + 2), null), i)
      def arrays(x: Double, i: Long): Row = Row(Seq(x, x + 1), Seq(Seq(x + 2, x + 3), null), i)
      def withSource(rows: Row*)(f: => Unit): Unit = withTempView("source") {
        spark.createDataFrame(java.util.Arrays.asList(rows: _*),
          new StructType().add("id", IntegerType).add("o", objectType(IntegerType)))
          .createOrReplaceTempView("source")
        f
      }
      def merge(table: String): Unit = sql(
        s"""MERGE INTO rowcat.$table t USING source s ON t.id = s.id
           |WHEN MATCHED THEN UPDATE SET o = s.o
           |WHEN NOT MATCHED THEN INSERT (id, o) VALUES (s.id, s.o)
           |""".stripMargin)

      withTable("rowcat.arrays", "rowcat.points") {
        // SQL has no syntax for a UDT column.
        def createTable(name: String, schema: StructType): Unit =
          spark.sessionState.catalogManager.catalog("rowcat").asInstanceOf[TableCatalog]
            .createTable(
              Identifier.of(Array.empty, name),
              new TableInfo.Builder()
                .withColumns(CatalogV2Util.structTypeToV2Columns(schema)).build())
        val arrayType = SqlObjectType(Array(
          StructField("p", ArrayType(DoubleType)),
          StructField("l", ArrayType(ArrayType(DoubleType))),
          StructField("i", LongType)))
        createTable("arrays", new StructType()
          .add("id", IntegerType).add("o", arrayType).add("u", objectType(IntegerType)))
        createTable("points", new StructType()
          .add("id", IntegerType).add("o", objectType(LongType)))

        withSource(Row(1, points(1.0, 3)), Row(2, null), Row(3, points(5.0, 4))) {
          Seq("arrays", "points").foreach(merge)
          checkAnswer(
            sql("SELECT id, o FROM rowcat.arrays"),
            Seq(Row(1, arrays(1.0, 3L)), Row(2, null), Row(3, arrays(5.0, 4L))))
          checkAnswer(
            spark.table("rowcat.points"),
            Seq(Row(1, points(1.0, 3L)), Row(2, null), Row(3, points(5.0, 4L))))
        }
        withSource(Row(1, points(11.0, 13)), Row(2, points(21.0, 23)), Row(3, null)) {
          Seq("arrays", "points").foreach(merge)
          checkAnswer(
            sql("SELECT id, o FROM rowcat.arrays"),
            Seq(Row(1, arrays(11.0, 13L)), Row(2, arrays(21.0, 23L)), Row(3, null)))
          checkAnswer(
            spark.table("rowcat.points"),
            Seq(Row(1, points(11.0, 13L)), Row(2, points(21.0, 23L)), Row(3, null)))
        }

        spark.createDataFrame(
          java.util.Arrays.asList(Row(4, null, points(31.0, 33)), Row(5, null, null)),
          spark.table("rowcat.arrays").schema).writeTo("rowcat.arrays").append()
        sql("UPDATE rowcat.arrays SET o = u WHERE id >= 4")
        checkAnswer(
          sql("SELECT id, o FROM rowcat.arrays WHERE id >= 4"),
          Seq(Row(4, arrays(31.0, 33L)), Row(5, null)))
      }
    }
  }

  test("SPARK-62167: UPDATE and MERGE evaluate a nondeterministic OBJECT value once") {
    val udt = new ExamplePointUDT
    val array = ArrayType(DoubleType)
    def point(id: Int): ExamplePoint = new ExamplePoint(id, id + 1)
    def coordinates(id: Int): Seq[Double] = Seq(id, id + 1)
    def flat(p: DataType, i: DataType, nullable: Boolean): SqlObjectType =
      SqlObjectType(Array(StructField("p", p), StructField("i", i, nullable)))
    def nested(q: DataType, x: DataType): SqlObjectType = SqlObjectType(Array(
      StructField("s", new StructType().add("q", q).add("x", x, nullable = false)),
      StructField("i", x)))
    // The source type, the column type, and the values of both for a row.
    val cases = Seq[(SqlObjectType, SqlObjectType, Int => Row, Int => Row)](
      (flat(udt, IntegerType, true), flat(array, LongType, true),
        id => Row(point(id), id), id => Row(coordinates(id), id.toLong)),
      (flat(udt, IntegerType, false), flat(array, LongType, false),
        id => Row(point(id), id), id => Row(coordinates(id), id.toLong)),
      (nested(udt, IntegerType), nested(array, LongType),
        id => Row(Row(point(id), id), id), id => Row(Row(coordinates(id), id.toLong), id.toLong)))

    def createTable(name: String, schema: StructType): Unit =
      // SQL has no syntax for a UDT column.
      spark.sessionState.catalogManager.catalog("rowcat").asInstanceOf[TableCatalog]
        .createTable(
          Identifier.of(Array.empty, name),
          new TableInfo.Builder().withColumns(CatalogV2Util.structTypeToV2Columns(schema)).build())

    // Returns false on the first call in a task and alternates after that, so that a value is NULL
    // in one evaluation and not NULL in the next one.
    var last = true
    val alternate = udf { () => last = !last; last }.asNondeterministic()
    withObjectAssignmentConf() {
      withUserDefinedFunction("alternate" -> true) {
        spark.udf.register("alternate", alternate)
        for {
          codegenMode <-
            Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN)
          (sourceType, columnType, source, stored) <- cases
        } withClue(s"codegenMode=$codegenMode, column=${columnType.sql}: ") {
          withSQLConf(
              SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode.toString,
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key ->
                (codegenMode == CodegenObjectFactoryMode.CODEGEN_ONLY).toString) {
            withTable("rowcat.t", "rowcat.inserted") {
              val schema = new StructType()
                .add("id", IntegerType).add("o", columnType).add("u", sourceType)
              createTable("t", schema)
              createTable("inserted", schema)
              spark.createDataFrame(
                spark.sparkContext.parallelize((1 to 4).map(id => Row(id, null, source(id))), 1),
                schema).writeTo("rowcat.t").append()

              def checkStored(statement: String, table: String, ids: Range): Unit =
                withClue(s"$statement: ") {
                  sql(statement)
                  val rows = sql(s"SELECT id, o FROM rowcat.$table").collect()
                    .filter(row => ids.contains(row.getInt(0)))
                  assert(rows.length === ids.length)
                  val (nulls, values) = rows.partition(_.isNullAt(1))
                  assert(nulls.nonEmpty && values.nonEmpty)
                  values.foreach(row => assert(row.getStruct(1) === stored(row.getInt(0))))
                }
              val update = "UPDATE rowcat.t SET o = CASE WHEN alternate() THEN NULL ELSE u END"
              checkStored(s"$update WHERE id > 1", "t", 2 to 4)
              checkStored(update, "t", 1 to 4)
              checkStored(
                """MERGE INTO rowcat.inserted t USING rowcat.t s ON t.id = s.id
                  |WHEN NOT MATCHED THEN INSERT (id, o)
                  |  VALUES (s.id, CASE WHEN alternate() THEN NULL ELSE s.u END)
                  |""".stripMargin, "inserted", 1 to 4)

              sql("UPDATE rowcat.t SET o = u")
              checkAnswer(
                sql("SELECT id, o FROM rowcat.t"), (1 to 4).map(id => Row(id, stored(id))))
            }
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

        Seq(
          "object('b', 1)" -> "UNEXPECTED_COLUMN_NAME",
          "named_struct('a', 1)" -> "CANNOT_SAFELY_CAST").foreach { case (value, error) =>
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
        assignments("object('a', CAST(NULL AS INT))")
          .zip(Seq(Seq("o", "a"), Seq("s", "o", "a"), Seq("a", "element", "a"),
            Seq("m", "value", "a")))
          .foreach { case (assignment, path) =>
            withClue(s"$assignment: ") {
              assertNullRejected(path: _*)(sql(s"UPDATE rowcat.t SET $assignment"))
              assertNullRejected(path: _*)(merge(s"WHEN MATCHED THEN UPDATE SET $assignment"))
            }
          }
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          assertCondition("INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME") {
            sql("UPDATE rowcat.t SET o = object('A', 7)")
          }
          // A table that Spark does not rewrite.
          withTable("testcat.r") {
            sql("CREATE TABLE testcat.r " +
              "(id INT, o OBJECT<a BIGINT NOT NULL>, s STRUCT<o: OBJECT<a BIGINT NOT NULL>>)")
            // The analyzer accepts a value that can be NULL, and adds the check for the source
            // that runs the statement.
            Seq(
              "UPDATE testcat.r SET o = object('a', nullif(id, 1))" -> Seq("o"),
              "UPDATE testcat.r SET s.o = object('a', nullif(id, 1))" -> Seq("s", "o"),
              "MERGE INTO testcat.r t USING (SELECT 1 AS id) s ON t.id = s.id " +
                "WHEN MATCHED THEN UPDATE SET o = object('a', nullif(s.id, 1))" -> Seq("o")
            ).foreach { case (statement, path) =>
              val parsed = spark.sessionState.sqlParser.parsePlan(statement)
              val checks = spark.sessionState.executePlan(parsed).analyzed
                .flatMap(_.expressions).flatMap(_.collect { case a: AssertNestedNotNull => a })
              assert(checks.map(_.path) === Seq(path), statement)
              assert(checks.head.target ===
                SqlObjectType(Array(StructField("a", LongType, nullable = false))))
              val e = intercept[SparkUnsupportedOperationException](sql(statement))
              assert(e.getCondition === "UNSUPPORTED_FEATURE.TABLE_OPERATION")
            }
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

  test("SPARK-62181: an assignment rejects only an actual NULL in a NOT NULL attribute") {
    val notNull = "OBJECT<a BIGINT NOT NULL>"
    // The type, a value of it, the path of the attribute in it, and the value as a STRING.
    val types = Seq(
      (notNull, "object('a', %s)", Seq("a"), "{1}"),
      (s"OBJECT<o $notNull NOT NULL, l ARRAY<$notNull>>",
        "object('o', object('a', 1), 'l', array(object('a', %s)))", Seq("l", "element", "a"),
        "{{1}, [{1}]}"),
      ("OBJECT<s STRUCT<a: BIGINT NOT NULL>>", "object('s', named_struct('a', %s))",
        Seq("s", "a"), "{{1}}"),
      (s"ARRAY<$notNull>", "array(object('a', %s))", Seq("element", "a"), "[{1}]"),
      (s"MAP<$notNull, STRING>", "map(object('a', %s), 'x')", Seq("key", "a"), "{{1} -> x}"),
      (s"STRUCT<m: MAP<STRING, $notNull>>", "named_struct('m', map('k', object('a', %s)))",
        Seq("m", "value", "a"), "{{k -> {1}}}"))

    def variable(assign: String => String)(dataType: String, value: String): DataFrame = {
      sql(s"DECLARE OR REPLACE VARIABLE v $dataType")
      sql(assign(value))
      sql("SELECT CAST(v AS STRING)")
    }
    def table(write: String => String)(dataType: String, value: String): DataFrame = {
      sql(s"CREATE OR REPLACE TABLE rowcat.t (id INT, v $dataType)")
      sql("INSERT INTO rowcat.t VALUES (1, NULL)")
      sql(write(value))
      sql("SELECT CAST(v AS STRING) FROM rowcat.t WHERE v IS NOT NULL")
    }
    // How to assign a value, and the name of the assigned value in the error.
    val assignments = Seq[(String, Option[String], (String, String) => DataFrame)](
      ("DECLARE", None, (dataType, value) => {
        sql(s"DECLARE OR REPLACE VARIABLE v $dataType DEFAULT $value")
        sql("SELECT CAST(v AS STRING)")
      }),
      ("SET", Some("v"), variable(value => s"SET VARIABLE v = $value")),
      ("SET from a query", Some("v"),
        variable(value => s"SET VARIABLE (v) = (SELECT $value FROM range(1))")),
      ("EXECUTE IMMEDIATE", Some("v"),
        variable(value => s"""EXECUTE IMMEDIATE "SELECT $value" INTO v""")),
      ("FETCH", Some("v"), (dataType, value) => sql(
        s"""BEGIN
           |  DECLARE v $dataType;
           |  DECLARE c CURSOR FOR SELECT $value FROM range(1);
           |  OPEN c;
           |  FETCH c INTO v;
           |  SELECT CAST(v AS STRING);
           |END
           |""".stripMargin)),
      ("function argument", Some("v"), (dataType, value) => {
        sql(s"CREATE OR REPLACE TEMPORARY FUNCTION f(v $dataType) RETURNS STRING " +
          "RETURN CAST(v AS STRING)")
        sql(s"SELECT f($value) FROM range(1)")
      }),
      ("function result", Some("f"), (dataType, value) => {
        sql(s"CREATE OR REPLACE TEMPORARY FUNCTION f() RETURNS $dataType RETURN $value")
        sql("SELECT CAST(f() AS STRING) FROM range(1)")
      }),
      ("table function result", Some("v"), (dataType, value) => {
        sql("CREATE OR REPLACE TEMPORARY FUNCTION f() " +
          s"RETURNS TABLE (v $dataType) RETURN SELECT $value FROM range(1)")
        sql("SELECT CAST(v AS STRING) FROM f()")
      }),
      ("INSERT", Some("v"), table(value => s"INSERT INTO rowcat.t SELECT 2, $value FROM range(1)")),
      ("INSERT BY NAME", Some("v"),
        table(value => s"INSERT INTO rowcat.t BY NAME SELECT $value AS v, 2 AS id FROM range(1)")),
      ("UPDATE", Some("v"), table(value => s"UPDATE rowcat.t SET v = $value")),
      ("UPDATE with a condition", Some("v"),
        table(value => s"UPDATE rowcat.t SET v = $value WHERE id = 1")),
      ("MERGE with UPDATE", Some("v"),
        table(value => "MERGE INTO rowcat.t USING (SELECT id FROM range(1, 2)) s ON t.id = s.id " +
          s"WHEN MATCHED THEN UPDATE SET v = ${value.replace("rand()", "s.id")}")),
      ("MERGE with INSERT", Some("v"), table(value =>
        "MERGE INTO rowcat.t USING (SELECT id FROM range(2, 3)) s ON t.id = s.id " +
          "WHEN NOT MATCHED THEN INSERT (id, v) " +
          s"VALUES (s.id, ${value.replace("rand()", "s.id")})")))

    withObjectAssignmentConf() {
      withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
        withUserDefinedFunction("f" -> true) {
          withTable("rowcat.t") {
            for {
              // The optimizer evaluates the first pair of attributes, but not the second one.
              (valid, invalid, codegen) <- Seq(
                ("nullif(1, 2)", "nullif(1, 1)", true),
                ("IF(rand() < 5, 1, NULL)", "IF(rand() < 5, NULL, 1)", true),
                ("IF(rand() < 5, 1, NULL)", "IF(rand() < 5, NULL, 1)", false))
              (name, root, assign) <- assignments
              (dataType, value, path, expected) <- types
            } withClue(s"$name of $dataType, valid=$valid, codegen=$codegen: ") {
              val mode = if (codegen) {
                CodegenObjectFactoryMode.CODEGEN_ONLY
              } else {
                CodegenObjectFactoryMode.NO_CODEGEN
              }
              withSQLConf(
                  SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString,
                  SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
                checkAnswer(assign(dataType, value.format(valid)), Row(expected))
                assertNullRejected(root.toSeq ++ path: _*) {
                  assign(dataType, value.format(invalid)).collect()
                }
              }
            }
          }
        }
        sql("DROP TEMPORARY VARIABLE v")
      }
    }
  }

  test("SPARK-62181: a conversion that returns NULL for a NOT NULL attribute is rejected") {
    withObjectAssignmentConf() {
      withUserDefinedFunction("f" -> true) {
        withTable("rowcat.t") {
          for {
            ansi <- Seq("true", "false")
            (dataType, value, inTable) <- Seq(
              ("INTERVAL", "'bad'", false),
              ("DECIMAL(5, 2)", "CAST('NaN' AS DOUBLE)", true))
          } withClue(s"ansi=$ansi, $value to $dataType: ") {
            withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
              val objectType = s"OBJECT<a $dataType NOT NULL>"
              val objectValue = s"object('a', $value)"
              assertNullRejected("a") {
                sql(s"DECLARE OR REPLACE VARIABLE v $objectType DEFAULT $objectValue")
              }
              sql(s"DECLARE OR REPLACE VARIABLE v $objectType")
              assertNullRejected("v", "a")(sql(s"SET VARIABLE v = $objectValue"))
              sql(s"CREATE OR REPLACE TEMPORARY FUNCTION f(o $objectType) RETURNS STRING " +
                "RETURN CAST(o AS STRING)")
              assertNullRejected("o", "a")(sql(s"SELECT f($objectValue)").collect())
              if (inTable) {
                sql(s"CREATE OR REPLACE TABLE rowcat.t (id INT, o $objectType NOT NULL)")
                assertNullRejected("o", "a")(sql(s"INSERT INTO rowcat.t VALUES (1, $objectValue)"))
                sql("INSERT INTO rowcat.t VALUES (1, object('a', 1))")
                assertNullRejected("o", "a")(sql(s"UPDATE rowcat.t SET o = $objectValue"))
              }
            }
          }
          // A user CAST matches the attributes by name. Only by position, no conversion returns
          // NULL.
          sql("CREATE OR REPLACE TEMPORARY FUNCTION f(" +
            "o OBJECT<b DOUBLE NOT NULL, a DECIMAL(10, 0) NOT NULL>) RETURNS STRING " +
            "RETURN CAST(o AS STRING)")
          def call(a: String): DataFrame =
            sql(s"SELECT f(CAST(object('a', IF(id = 0, $a, 0D), 'b', 1) " +
              "AS OBJECT<b DOUBLE, a DECIMAL(10, 0)>)) FROM range(1)")
          assertNullRejected("o", "a")(call("double('NaN')").collect())
          checkAnswer(call("2D"), Row("{1.0, 2}"))
        }
      }
      sql("DROP TEMPORARY VARIABLE v")
    }
  }

  test("SPARK-62173: a CAST with RENAME FIELDS that returns NULL for a NOT NULL attribute") {
    withObjectAssignmentConf() {
      withUserDefinedFunction("f" -> true) {
        withTable("rowcat.t") {
          // The names are only reordered. By name, no conversion returns NULL, but the cast
          // converts `a` to `b`.
          def value(a: String, objectType: String): String =
            s"CAST(object('a', IF(id = 0, $a, 0D), 'b', 1) AS OBJECT<$objectType> RENAME FIELDS)"
          val nan = value("double('NaN')", "b DECIMAL(10, 0), a DOUBLE")
          val two = value("2D", "b DECIMAL(10, 0), a DOUBLE")
          val objectType = "OBJECT<b DECIMAL(10, 0) NOT NULL, a DOUBLE NOT NULL>"
          sql(s"CREATE TEMPORARY FUNCTION f(o $objectType) RETURNS STRING RETURN CAST(o AS STRING)")
          sql(s"DECLARE OR REPLACE VARIABLE v $objectType")
          sql(s"CREATE TABLE rowcat.t (o $objectType)")
          Seq("true", "false").foreach { ansi =>
            withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
              withClue(s"ansi=$ansi: ") {
                assertNullRejected("o", "b")(sql(s"SELECT f($nan) FROM range(1)").collect())
                checkAnswer(sql(s"SELECT f($two) FROM range(1)"), Row("{2, 1.0}"))
                assertNullRejected("v", "b")(sql(s"SET VARIABLE v = (SELECT $nan FROM range(1))"))
                sql(s"SET VARIABLE v = (SELECT $two FROM range(1))")
                checkAnswer(sql("SELECT v.b, v.a"), Row(BigDecimal(2), 1.0))
                assertNullRejected("o", "b")(
                  sql(s"INSERT INTO rowcat.t SELECT $nan FROM range(1)"))
                checkAnswer(sql("SELECT * FROM rowcat.t"), Nil)
                sql(s"INSERT INTO rowcat.t SELECT $two FROM range(1)")
                checkAnswer(sql("SELECT o.b, o.a FROM rowcat.t"), Row(BigDecimal(2), 1.0))
                sql("DELETE FROM rowcat.t")
              }
            }
          }
          // The other way round: only by name, a conversion returns NULL.
          sql("CREATE OR REPLACE TEMPORARY FUNCTION f(" +
            "o OBJECT<b DOUBLE NOT NULL, a DECIMAL(10, 0) NOT NULL>) RETURNS STRING " +
            "RETURN CAST(o AS STRING)")
          val renamed = value("double('NaN')", "b DOUBLE, a DECIMAL(10, 0)")
          checkAnswer(sql(s"SELECT f($renamed) FROM range(1)"), Row("{NaN, 1}"))
        }
      }
      sql("DROP TEMPORARY VARIABLE v")
    }
  }

  test("SPARK-62173: INSERT of a CAST with RENAME FIELDS over a UNION of STRUCTs") {
    withObjectAssignmentConf() {
      withTable("rowcat.t") {
        sql("CREATE TABLE rowcat.t (" +
          "o OBJECT<b OBJECT<x BIGINT NOT NULL, y BIGINT NOT NULL> NOT NULL, a INT NOT NULL>)")
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          sql(
            """INSERT INTO rowcat.t SELECT CAST(object('a', s, 'b', 1)
              |  AS OBJECT<b OBJECT<x BIGINT, y BIGINT>, a INT> RENAME FIELDS)
              |FROM (SELECT named_struct('x', id, 'y', id + 1) AS s FROM range(1)
              |  UNION ALL SELECT named_struct('y', id + 10, 'x', id + 20) FROM range(1))
              |""".stripMargin)
        }
        checkAnswer(
          sql("SELECT o FROM rowcat.t"), Seq(Row(Row(Row(0, 1), 1)), Row(Row(Row(10, 20), 1))))
      }
    }
  }

  test("SPARK-62181: an INSERT into a v1 table rejects a NULL in a NOT NULL attribute") {
    Seq("ANSI", "STRICT", "LEGACY").foreach { policy =>
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.STORE_ASSIGNMENT_POLICY.key -> policy) {
        withTable("v1_t") {
          sql("CREATE TABLE v1_t (o OBJECT<a BIGINT NOT NULL>, l ARRAY<OBJECT<a INT NOT NULL>>) " +
            s"USING ${classOf[RecordingInsertSource].getName}")
          def insert(o: String, l: String): Unit = {
            RecordingInsertSource.rows = Nil
            sql(s"INSERT INTO v1_t SELECT object('a', $o), array(object('a', $l))")
          }
          withClue(s"policy=$policy: ") {
            insert("nullif(1, 2)", "nullif(2, 1)")
            assert(RecordingInsertSource.rows === Seq(Row(Row(1L), Seq(Row(2)))))
            assertNullRejected("o", "a")(insert("nullif(1, 1)", "2"))
            assertNullRejected("l", "element", "a")(insert("1", "nullif(1, 1)"))
            if (policy == "LEGACY") {
              // The cast returns NULL.
              assertNullRejected("l", "element", "a")(insert("1", "'x'"))
            }
            assert(RecordingInsertSource.rows === Nil)
          }
        }
      }
    }
  }

  test("SPARK-62181: an assignment rejects a NULL that the type of the value rules out") {
    // A cast of STRING to INTERVAL and a UDF can return NULL for a field declared as NOT NULL.
    // `b` is only nullable in the type of the value, so that the assignment needs a check.
    def lie(fieldA: StructField, a: Any): Unit = {
      val schema = new StructType().add(fieldA).add("b", IntegerType)
      val function: UDF1[Int, Row] = b => Row(a, b)
      spark.udf.register("lie", function, schema)
    }
    val structType = "STRUCT<a: %s NOT NULL, b: INT%s>"
    val objectType = "STRUCT<o: OBJECT<a %s NOT NULL>, b: INT%s>"
    val attribute = StructField("a", IntegerType, nullable = false)
    // Whether OBJECT is enabled, the declared type, its UDF, and the path of the NULL.
    val cases = Seq[(Boolean, String, String, () => Unit, Seq[String])](
      (false, structType, "named_struct('a', 'bad', 'b', nullif(1, %s))",
        () => lie(attribute, null), Seq("a")),
      (true, objectType, "named_struct('o', object('a', 'bad'), 'b', nullif(1, %s))",
        () => lie(StructField("o", SqlObjectType(Array(attribute))), Row(null)), Seq("o", "a")))
    val source = "FROM VALUES (7) AS t(id)"
    def setVariable(statement: String => String)(dataType: String, value: String): Unit = {
      sql(s"DECLARE OR REPLACE VARIABLE v $dataType")
      sql(statement(value.format("id")))
    }
    // How to assign a value, and the name of the assigned value in the error.
    val assignments = Seq[(String, Seq[String], (String, String) => Unit)](
      ("DECLARE", Nil, (dataType, value) =>
        sql(s"DECLARE OR REPLACE VARIABLE v $dataType DEFAULT ${value.format("7")}")),
      ("SET", Seq("v"), setVariable(value => s"SET VAR (v) = (SELECT $value $source)")),
      ("EXECUTE IMMEDIATE", Seq("v"),
        setVariable(value => s"""EXECUTE IMMEDIATE "SELECT $value $source" INTO v""")),
      ("function argument", Seq("v"), (dataType, value) => {
        sql(s"CREATE OR REPLACE TEMPORARY FUNCTION f(v $dataType) RETURNS STRING " +
          "RETURN CAST(v AS STRING)")
        sql(s"SELECT f(${value.format("id")}) $source").collect()
      }),
      ("function result", Seq("f"), (dataType, value) => {
        sql(s"CREATE OR REPLACE TEMPORARY FUNCTION f(id INT) RETURNS $dataType " +
          s"RETURN ${value.format("id")}")
        sql(s"SELECT CAST(f(id) AS STRING) $source").collect()
      }))

    withUserDefinedFunction("f" -> true, "lie" -> true) {
      for {
        (objectEnabled, declared, value, registerUdf, path) <- cases
        (name, root, assign) <- assignments
      } withClue(s"$name of $declared: ") {
        withSQLConf(
            SQLConf.OBJECT_TYPE_ENABLED.key -> objectEnabled.toString,
            SQLConf.ANSI_ENABLED.key -> "true") {
          registerUdf()
          val cast = s"CAST($value AS ${declared.format("INTERVAL", "")})"
          assertNullRejected(root ++ path: _*) {
            assign(declared.format("INTERVAL", " NOT NULL"), cast)
          }
          assertNullRejected(root ++ path: _*) {
            assign(declared.format("INT", " NOT NULL"), "lie(%s)")
          }
          if (name == "SET") {
            // This assigns the result of a scalar subquery.
            assertNullRejected(root ++ path: _*) {
              setVariable(value => s"SET VAR v = (SELECT $value $source)")(
                declared.format("INTERVAL", " NOT NULL"), cast)
            }
          }
        }
      }
      sql("DROP TEMPORARY VARIABLE v")
    }
  }

  test("SPARK-62181: a LEGACY INSERT of a VARIANT checks the NOT NULL attributes of an OBJECT") {
    val notNull = "OBJECT<a INT NOT NULL>"
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.STORE_ASSIGNMENT_POLICY.key -> "LEGACY") {
      def insert(dataType: String, json: String): Row = {
        RecordingInsertSource.rows = Nil
        withTable("v1_t") {
          sql(s"CREATE TABLE v1_t (v $dataType) USING ${classOf[RecordingInsertSource].getName}")
          sql(s"INSERT INTO v1_t SELECT parse_json('$json')")
        }
        RecordingInsertSource.rows.head
      }
      Seq(true, false).foreach { allowed =>
        withClue(s"allowed=$allowed: ") {
          withSQLConf(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key ->
              allowed.toString) {
            Seq[(String, String, Any, Seq[String])](
              (notNull, "{\"a\":%s}", Row(1), Seq("a")),
              (s"ARRAY<$notNull>", "[{\"a\":%s}]", Seq(Row(1)), Seq("element", "a")),
              (s"MAP<STRING, $notNull>", "{\"k\":{\"a\":%s}}", Map("k" -> Row(1)),
                Seq("value", "a")),
              (s"STRUCT<o: $notNull>", "{\"o\":{\"a\":%s}}", Row(Row(1)), Seq("o", "a"))
            ).foreach { case (dataType, json, expected, path) =>
              withClue(s"$dataType: ") {
                assert(insert(dataType, json.format("1")) === Row(expected))
                assertNullRejected("v" +: path: _*)(insert(dataType, json.format("null")))
              }
            }
            // The fields of a STRUCT are not checked, with and without an OBJECT next to them.
            val plain = "STRUCT<p: INT NOT NULL>"
            val mixed = s"STRUCT<p: INT NOT NULL, o: $notNull>"
            if (allowed) {
              assert(insert(mixed, "{\"p\":1,\"o\":{\"a\":2}}") === Row(Row(1, Row(2))))
              assertNullRejected("v", "o", "a")(insert(mixed, "{\"p\":1,\"o\":{}}"))
              // What a NULL in such a field is stored as is undefined.
              insert(plain, "{}")
              assert(insert(mixed, "{\"o\":{\"a\":2}}").getStruct(0).getStruct(1) === Row(2))
            } else {
              Seq(plain, mixed).foreach { dataType =>
                assertCondition("DATATYPE_MISMATCH.CAST_VARIANT_TO_NON_NULLABLE_TARGET") {
                  insert(dataType, "{\"p\":1,\"o\":{\"a\":2}}")
                }
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-62181: other writes check the NOT NULL attributes of an OBJECT") {
    withObjectAssignmentConf() {
      val (valid, invalid) = ("object('a', nullif(1, 2))", "object('a', nullif(1, 1))")
      withTable("testcat.t", "rowcat.e") {
        // A constraint and a generated column read the attribute.
        sql("CREATE TABLE testcat.t (id INT, o OBJECT<a BIGINT NOT NULL>, " +
          "g BIGINT GENERATED ALWAYS AS (o.a + 1), CONSTRAINT c CHECK (o.a < 10))")
        sql(s"INSERT INTO testcat.t (id, o) VALUES (1, $valid)")
        assertNullRejected("o", "a")(sql(s"INSERT INTO testcat.t (id, o) VALUES (1, $invalid)"))
        val e = intercept[SparkRuntimeException] {
          sql("INSERT INTO testcat.t (id, o) VALUES (1, object('a', 10))")
        }
        assert(e.getCondition === "CHECK_CONSTRAINT_VIOLATION")
        checkAnswer(spark.table("testcat.t"), Row(1, Row(1L), 2L))

        sql("CREATE TABLE rowcat.e (id INT, o OBJECT<a BIGINT NOT NULL>) " +
          "TBLPROPERTIES ('auto-schema-evolution' = 'true')")
        def df(o: String): DataFrame = sql(s"SELECT 1 AS id, $o AS o")
        Seq[String => Unit](
          df(_).writeTo("rowcat.e").append(),
          df(_).write.insertInto("rowcat.e"),
          o => sql(s"INSERT WITH SCHEMA EVOLUTION INTO rowcat.e SELECT 1 AS id, $o AS o, 2 AS x"),
          o => sql(
            s"""MERGE WITH SCHEMA EVOLUTION INTO rowcat.e t
               |USING (SELECT 1 AS id, $o AS o, 2 AS x, 3 AS y) s ON t.id = s.id
               |WHEN MATCHED THEN UPDATE SET *
               |WHEN NOT MATCHED THEN INSERT *
               |""".stripMargin)
        ).foreach { write =>
          sql("DELETE FROM rowcat.e")
          write(valid)
          assertNullRejected("o", "a")(write(invalid))
          checkAnswer(sql("SELECT id, o FROM rowcat.e"), Row(1, Row(1L)))
        }
        assert(spark.table("rowcat.e").columns === Array("id", "o", "x", "y"))
      }
    }
  }

  test("SPARK-62181: NOT NULL attributes of type CHAR and VARCHAR") {
    withObjectAssignmentConf() {
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        withTable("testcat.c") {
          val dataType = "OBJECT<c CHAR(3) NOT NULL, v VARCHAR(3) NOT NULL>"
          sql(s"CREATE TABLE testcat.c (o $dataType)")
          sql(s"DECLARE OR REPLACE VARIABLE o $dataType")
          Seq("INSERT INTO testcat.c SELECT ", "SET VARIABLE o = ").foreach { assign =>
            sql(assign + "object('c', nullif('a', 'b'), 'v', 'b')")
            assertNullRejected("o", "c")(sql(assign + "object('c', nullif('a', 'a'), 'v', 'b')"))
            assertNullRejected("o", "v")(sql(assign + "object('c', 'a', 'v', nullif('b', 'b'))"))
            val e = intercept[SparkRuntimeException](sql(assign + "object('c', 'a', 'v', 'abcd')"))
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
          }
          checkAnswer(spark.table("testcat.c"), Row(Row("a  ", "b")))
          checkAnswer(sql("SELECT o"), Row(Row("a  ", "b")))
          sql("DROP TEMPORARY VARIABLE o")
        }
      }
    }
  }

  test("SPARK-62181: a declared type stays as written, an inferred type is nullable") {
    def variableType: DataType = sql("SELECT object_var").schema.head.dataType
    def field(name: String, dataType: DataType, nullable: Boolean = false): StructField =
      StructField(name, dataType, nullable)
    withObjectAssignmentConf() {
      val declared = SqlObjectType(Array(
        field("a", IntegerType),
        field("o", SqlObjectType(Array(field("b", LongType, nullable = true))), nullable = true)))
      sql("DECLARE OR REPLACE VARIABLE object_var OBJECT<a INT NOT NULL, o OBJECT<b BIGINT>> " +
        "DEFAULT object('a', 1, 'o', object('b', 2))")
      assert(variableType === declared)
      sql("SET VARIABLE object_var = object('a', nullif(1, 2), 'o', NULL)")
      assert(variableType === declared)
      checkAnswer(sql("SELECT object_var"), Row(Row(1, null)))

      val default = "object('a', 1, 'l', array(object('b', named_struct('c', 2))))"
      val inferred = SqlObjectType(Array(
        field("a", IntegerType),
        field("l", ArrayType(
          SqlObjectType(Array(field("b", new StructType().add("c", IntegerType, false)))),
          containsNull = false))))
      Seq(true, false).foreach { legacy =>
        withSQLConf(SQLConf.LEGACY_KEEP_NESTED_NOT_NULL_IN_INFERRED_VARIABLE_TYPE.key ->
            legacy.toString) {
          sql(s"DECLARE OR REPLACE VARIABLE object_var = $default")
          assert(variableType === (if (legacy) inferred else inferred.asNullable))
          def set(): Unit = sql("SET VARIABLE object_var = " +
            "object('a', 1, 'l', array(object('b', named_struct('c', CAST(NULL AS INT)))))")
          if (legacy) {
            assertNullRejected("object_var", "l", "element", "b", "c")(set())
          } else {
            set()
            checkAnswer(sql("SELECT object_var.l[0].b.c IS NULL"), Row(true))
          }
          sql("SET VARIABLE object_var = DEFAULT")
          checkAnswer(sql("SELECT object_var"), Row(Row(1, Seq(Row(Row(2))))))
        }
      }
      // An existing variable is still usable when OBJECT types cannot be introduced.
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
        sql("DECLARE OR REPLACE VARIABLE object_copy = object_var")
        checkAnswer(sql("SELECT object_copy.a"), Row(1))
      }
      sql("DROP TEMPORARY VARIABLE object_copy")
      sql("DROP TEMPORARY VARIABLE object_var")
    }
  }

  test("SPARK-62181: SET VARIABLE restores a DEFAULT that can be NULL in a NOT NULL attribute") {
    withObjectAssignmentConf() {
      withSessionVariable("object_var") {
        // The type of the CAST is nullable also after constant folding, unlike that of
        // object('a', nullif(1, 2)).
        sql("DECLARE VARIABLE object_var OBJECT<a BIGINT NOT NULL> " +
          "DEFAULT CAST(object('a', 1) AS OBJECT<a INT>)")
        Seq(
          "SET VARIABLE object_var = DEFAULT",
          "SET VARIABLE (object_var) = (SELECT DEFAULT FROM VALUES (1) AS t(c))").foreach { set =>
          sql("SET VARIABLE object_var = object('a', 5)")
          checkAnswer(sql("SELECT object_var.a"), Row(5L))
          sql(set)
          checkAnswer(sql("SELECT object_var.a"), Row(1L))
        }
      }
    }
  }

  test("SPARK-62181: local OBJECT variables of a SQL script") {
    withObjectAssignmentConf() {
      checkAnswer(
        sql(
          """BEGIN
            |  DECLARE o OBJECT<a BIGINT NOT NULL, b STRING> DEFAULT object('a', 1, 'b', 'x');
            |  DECLARE l ARRAY<OBJECT<a BIGINT>>;
            |  DECLARE m MAP<STRING, OBJECT<v VARIANT>>;
            |  DECLARE total = object('n', 0);
            |  SET (o, m) = (SELECT object('A', max(id), 'B', 'q'),
            |    map('k', object('v', parse_json('{"x":7}'))) FROM range(3));
            |  FOR SELECT object('a', id) AS r FROM range(1, 4) DO
            |    SET r = object('a', nullif(r.a, 2));
            |    SET total = object('n', total.n + coalesce(r.a, 100));
            |  END FOR;
            |  FOR SELECT array(object('a', id), NULL) AS r FROM range(1) DO
            |    SET l = r;
            |  END FOR;
            |  EXECUTE IMMEDIATE 'SELECT object(''a'', ? + 1, ''b'', NULL)' INTO o USING o.a;
            |  SELECT o, l, m['k'].v:x::INT, total.n;
            |END
            |""".stripMargin),
        Row(Row(3L, null), Seq(Row(0L), null), 7, 104))
      assertNullRejected("o", "a") {
        sql("BEGIN DECLARE o OBJECT<a INT NOT NULL>; SET o = object('a', nullif(1, 1)); END")
      }
    }
  }

  test("SPARK-62181: FOR variables keep the values of all types in an OBJECT") {
    withObjectAssignmentConf() {
      val point = new ExamplePoint(1.0, 2.0)
      val udtType = SqlObjectType(Array(
        StructField("p", new ExamplePointUDT), StructField("l", ArrayType(new ExamplePointUDT))))
      withTempView("source") {
        spark.createDataFrame(
          java.util.Arrays.asList(Row(Row(point, Seq(point, null)))),
          new StructType().add("o", udtType)).createOrReplaceTempView("source")
        checkAnswer(
          sql("BEGIN FOR SELECT o FROM source DO SELECT o; END FOR; END"),
          Row(Row(point, Seq(point, null))))
      }
      val query = "SELECT object('d', DATE'2020-01-02', 't', TIMESTAMP'2020-01-02 03:04:05', " +
        "'n', 1.50BD, 'b', X'0102', 'l', array(object('x', 1), NULL), " +
        "'m', map('k', object('x', NULL)), 's', named_struct('i', INTERVAL '1' DAY)) AS o"
      Seq("true", "false").foreach { java8Api =>
        withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8Api) {
          // Compare as STRING, which does not depend on the Java classes.
          val expected = sql(s"SELECT CAST(o AS STRING) FROM ($query)").collect().toSeq
          checkAnswer(
            sql(s"BEGIN DECLARE r STRING; FOR $query DO SET r = CAST(o AS STRING); END FOR; " +
              "SELECT r; END"),
            expected)
        }
      }
    }
  }

  test("SPARK-62181: the result of a function keeps its OBJECT type in the optimizer") {
    withObjectAssignmentConf() {
      withUserDefinedFunction("f" -> true) {
        sql("CREATE TEMPORARY FUNCTION f(o OBJECT<a BIGINT NOT NULL>) " +
          "RETURNS OBJECT<a BIGINT NOT NULL> RETURN o")
        // `nullif(id, NULL)` is nullable in the analyzed plan, and `id` in the optimized one.
        Seq("nullif(id, NULL)", "nullif(1L, 2L)").foreach { attribute =>
          checkAnswer(
            sql(s"SELECT CASE WHEN id > 0 THEN f(object('a', $attribute)) " +
              "ELSE f(object('a', nullif(id, 7))) END FROM range(2)"),
            Seq(Row(Row(0L)), Row(Row(1L))))
        }
        // The check runs although the query only needs the type of the attribute.
        assertNullRejected("o", "a") {
          sql("SELECT coalesce(f(object('a', nullif(id, 0))), f(object('a', nullif(id, 1)))).a " +
            "IS NULL FROM range(1)").collect()
        }
      }
    }
  }
}

/** A v1 source that keeps the rows of the last insert, so that a test can check them. */
class RecordingInsertSource extends SchemaRelationProvider {
  override def createRelation(
      context: SQLContext,
      parameters: Map[String, String],
      userSchema: StructType): BaseRelation = new BaseRelation with InsertableRelation {
    override def sqlContext: SQLContext = context
    override def schema: StructType = userSchema
    override def insert(data: DataFrame, overwrite: Boolean): Unit =
      RecordingInsertSource.rows = data.collect().toSeq
  }
}

object RecordingInsertSource {
  @volatile var rows: Seq[Row] = Nil
}
