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
import org.apache.spark.sql.catalyst.expressions.{ArrayTransform, CodegenObjectFactoryMode, CreateObjectValue, Expression, UnwrapUDT}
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

      // These never failed, unlike an UPDATE with a WHERE, which puts the old and the new value
      // into an IF and still fails for OBJECT types that differ in nullability (SPARK-62176).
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
        ("OBJECT<a BIGINT NOT NULL>", "object('a', CAST(NULL AS INT))", "CAST_WITHOUT_SUGGESTION"),
        ("OBJECT<a BIGINT, b BIGINT>", "object('a', 1)", "CAST_WITHOUT_SUGGESTION"),
        ("OBJECT<a BIGINT>", "named_struct('a', 1)", "CAST_WITH_FUNC_SUGGESTION"),
        ("STRUCT<a BIGINT>", "object('a', 1)", "CAST_WITH_FUNC_SUGGESTION")
      ).foreach { case (variableType, value, error) =>
        withClue(s"$value to $variableType: ") {
          assertCondition(s"DATATYPE_MISMATCH.$error")(fetch(variableType, value))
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
