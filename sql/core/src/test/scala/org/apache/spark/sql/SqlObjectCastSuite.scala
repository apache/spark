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

import org.apache.spark.{SparkConf, SparkNumberFormatException, SparkRuntimeException}
import org.apache.spark.sql.connector.catalog.{InMemoryCatalog, InMemoryRowLevelOperationTableCatalog}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, IntegerType, LongType, SqlObjectType, StringType, StructField}

class SqlObjectCastSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.OBJECT_TYPE_ENABLED.key, "true")
    .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)

  private def assertCastFails(query: String): Unit = {
    val e = intercept[AnalysisException](sql(query).collect())
    assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", query)
  }

  test("SPARK-62168: CAST converts OBJECT values with the same names in the same order") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false", SQLConf.ANSI_ENABLED.key -> "true") {
      val source = "(SELECT id, IF(id = 1, NULL, object('a', id, 'B', string(id))) AS o " +
        "FROM range(3))"
      val target = "OBJECT<a STRING, b INT>"
      val expected = Seq(Row(Row("0", 0)), Row(null), Row(Row("2", 2)))
      val df = sql(s"SELECT CAST(o AS $target) AS o FROM $source")
      assert(df.schema.head.dataType === SqlObjectType(Array(
        StructField("a", StringType), StructField("b", IntegerType))))
      checkAnswer(df, expected)
      checkAnswer(sql(s"SELECT o :: $target FROM $source"), expected)
      checkAnswer(sql(s"SELECT * FROM $source").select(col("o").cast(target)), expected)
      checkAnswer(
        sql(s"SELECT CAST(o AS $target).b FROM $source"), Seq(Row(0), Row(null), Row(2)))

      checkAnswer(
        sql(s"SELECT CAST(array(o) AS ARRAY<$target>), CAST(map('k', o) AS MAP<STRING, $target>)," +
          s" CAST(named_struct('x', o) AS STRUCT<y: $target>) FROM $source WHERE id = 2"),
        Row(Seq(Row("2", 2)), Map("k" -> Row("2", 2)), Row(Row("2", 2))))
    }
  }

  test("SPARK-62168: CAST between OBJECT types only relaxes nullability") {
    checkAnswer(sql("SELECT CAST(object('a', 1) AS OBJECT<a INT>)"), Row(Row(1)))
    checkAnswer(
      sql("SELECT CAST(object('a', 1) AS OBJECT<a BIGINT NOT NULL>)"), Row(Row(1L)))
    assertCastFails(
      "SELECT CAST(object('a', nullif(id, 0)) AS OBJECT<a INT NOT NULL>) FROM range(2)")
  }

  test("SPARK-62168: CAST between OBJECT types reports a failed attribute by the ANSI mode") {
    val query = "SELECT CAST(object('a', IF(id = 0, 'x', '1')) AS OBJECT<a INT>) FROM range(2)"
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val e = intercept[SparkNumberFormatException](sql(query).collect())
      assert(e.getCondition === "CAST_INVALID_INPUT")
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkAnswer(sql(query), Seq(Row(Row(null)), Row(Row(1))))
    }
  }

  test("SPARK-62168: a CAST of OBJECT map keys applies the policy for duplicate keys") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      def query(target: String, key: String => String): String =
        s"SELECT map_entries(CAST(map(${key("id + 0.2D")}, 1, ${key("id + 0.7D")}, 2) " +
          s"AS MAP<$target, INT>)) FROM range(1)"
      val queries = Seq(
        query("OBJECT<a INT>", v => s"object('a', $v)") -> Row(0),
        query("OBJECT<o OBJECT<a INT>>", v => s"object('o', object('a', $v))") -> Row(Row(0)),
        query("STRUCT<o: OBJECT<a INT>>", v => s"named_struct('o', object('a', $v))") ->
          Row(Row(0)),
        query("ARRAY<OBJECT<a INT>>", v => s"array(object('a', $v))") -> Seq(Row(0)),
        // SPARK-62169: matched by position, these casts could not make keys equal.
        query("OBJECT<b DOUBLE, a INT>", v => s"object('a', $v, 'b', 1)") -> Row(1.0, 0))
      queries.foreach { case (query, key) =>
        withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
          val e = intercept[SparkRuntimeException](sql(query).collect())
          assert(e.getCondition === "DUPLICATED_MAP_KEY", query)
        }
        withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
          checkAnswer(sql(query), Row(Seq(Row(key, 2))))
        }
      }
    }
  }

  test("SPARK-62168: a CAST between OBJECT types stays valid when type coercion rebuilds it") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      // The collation of `s` rebuilds the first CAST with another type.
      checkAnswer(
        sql(
          """SELECT coalesce(
            |  CAST(named_struct('o', object('A', id), 's', 'x')
            |    AS STRUCT<o: OBJECT<a INT>, s: STRING>),
            |  named_struct('o', CAST(object('A', id) AS OBJECT<a INT>),
            |    's', 'X' COLLATE UTF8_LCASE))
            |FROM range(1)""".stripMargin),
        Row(Row(Row(0), "x")))
    }
  }

  test("SPARK-62168: DISTINCT aggregates over casts between OBJECT types") {
    val cast = "CAST(object('a', id % 2) AS OBJECT<a STRING>)"
    Seq("true", "false").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        checkAnswer(sql(s"SELECT count(DISTINCT $cast.a) FROM range(4)"), Row(2))
        checkAnswer(sql(s"SELECT count(DISTINCT $cast) FROM range(4)"), Row(2))
        checkAnswer(
          sql(s"SELECT count(DISTINCT $cast), sum(DISTINCT id % 2), count(id) FROM range(4)"),
          Row(2, 1, 4))
        // The analyzer adds a cast between OBJECT types to compare them.
        checkAnswer(
          sql("SELECT count(DISTINCT object('a', id % 2) = object('a', 1)) FROM range(4)"),
          Row(2))
        // The canonicalized `id` is nullable, also where the type of the cast is NOT NULL.
        Seq("CAST(object('a', id & 1) AS OBJECT<a STRING NOT NULL>)",
            "CAST(named_struct('a', id & 1) AS STRUCT<a: STRING NOT NULL>)",
            "CAST(array(named_struct('a', id & 1)) AS ARRAY<STRUCT<a: STRING NOT NULL>>)"
        ).foreach { notNull =>
          checkAnswer(sql(s"SELECT count(DISTINCT $notNull) FROM range(4)"), Row(2))
        }
        // The types of the two casts must stay the same.
        def notNull(value: String): String =
          s"CAST(object('a', $value) AS OBJECT<a STRING NOT NULL>)"
        Seq(s"array(${notNull("id & 1")}, ${notNull("1")})",
            s"IF(id > 1, ${notNull("id & 1")}, ${notNull("1")})").foreach { value =>
          checkAnswer(sql(s"SELECT count(DISTINCT $value) FROM range(4)"), Row(2))
        }
      }
    }
  }

  test("SPARK-62168: casts to types that differ in nested nullability stay different") {
    // The cast fails for every value. TRY_CAST then returns NULL for a nullable field, and for the
    // whole STRUCT if the field is NOT NULL.
    val value = "named_struct('a', date_add(DATE'2020-01-01', CAST(id AS INT) + 2000000000))"
    val notNull = s"TRY_CAST($value AS STRUCT<a: TIMESTAMP NOT NULL>)"
    val nullable = s"TRY_CAST($value AS STRUCT<a: TIMESTAMP>)"
    checkAnswer(sql(s"SELECT max($notNull), max($nullable) FROM range(3)"), Row(null, Row(null)))
    checkAnswer(sql(s"SELECT max($nullable), max($notNull) FROM range(3)"), Row(Row(null), null))
    checkAnswer(
      sql(s"SELECT count(DISTINCT $notNull), count(DISTINCT $nullable) FROM range(3)"), Row(0, 1))
    checkAnswer(sql(s"SELECT $notNull, $nullable FROM range(3) GROUP BY ALL"),
      Row(null, Row(null)))

    val e = intercept[AnalysisException](sql(
      """SELECT CAST(object('a', id & 1) AS OBJECT<a STRING>), count(1) FROM range(4)
        |GROUP BY CAST(object('a', id & 1) AS OBJECT<a STRING NOT NULL>)""".stripMargin))
    assert(e.getCondition === "MISSING_AGGREGATION")
  }

  test("SPARK-62168: other casts of OBJECT values stay rejected") {
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        Seq(
          "CAST(object('a', 1) AS OBJECT<b INT>)",
          "CAST(object('a', 1, 'b', 2) AS OBJECT<b INT, c INT>)",
          "CAST(object('a', 1) AS OBJECT<a INT, b INT>)",
          "CAST(object('o', object('a', 1)) AS OBJECT<o OBJECT<b INT>>)",
          "CAST(array(object('a', 1)) AS ARRAY<OBJECT<b INT>>)",
          "CAST(object('a', 1) AS STRUCT<a: INT>)",
          "CAST(named_struct('a', 1) AS OBJECT<a INT>)",
          "CAST(object('o', named_struct('a', 1)) AS OBJECT<o OBJECT<a INT>>)",
          "TRY_CAST(object('a', 1) AS OBJECT<a BIGINT>)").foreach { cast =>
          assertCastFails(s"SELECT $cast")
        }
      }
    }
  }

  test("SPARK-62169: CAST reorders the attributes of an OBJECT by name") {
    // Each query with its result.
    val queries = Seq(
      "CAST(o AS OBJECT<b INT, a STRING>)" -> Row(2, "1"),
      // Only the order changes, so the values have other types if they are not reordered.
      "CAST(o AS OBJECT<b STRING, a BIGINT>)" -> Row("2", 1L),
      "CAST(o AS OBJECT<b STRING, a BIGINT>).a" -> 1L,
      "CAST(array(o) AS ARRAY<OBJECT<B INT, A INT>>)" -> Seq(Row(2, 1)),
      "CAST(map('k', o) AS MAP<STRING, OBJECT<b INT, a INT>>)" -> Map("k" -> Row(2, 1)),
      "map_entries(CAST(map(o, 'v') AS MAP<OBJECT<b INT, a INT>, STRING>))" ->
        Seq(Row(Row(2, 1), "v")),
      "CAST(named_struct('x', o) AS STRUCT<y: OBJECT<b INT, a INT>>)" -> Row(Row(2, 1)),
      "CAST(object('p', o, 'q', id) AS OBJECT<q INT, p OBJECT<b INT, a INT>>)" ->
        Row(1, Row(2, 1)),
      "CAST(object('a', id, 'b', nullif(id, 1), 'c', 'x') AS OBJECT<c STRING, a INT, b INT>)" ->
        Row("x", 1, null),
      "CAST(IF(id = 1, NULL, o) AS OBJECT<b INT, a INT>)" -> null,
      // Values of the same type, where only the names tell the attributes apart.
      "CAST(object('a', 'x', 'b', 'y') AS OBJECT<b STRING, a STRING>)" -> Row("y", "x"),
      "CAST(object('a', id, 'b', id + 1) AS OBJECT<b BIGINT, a BIGINT>)" -> Row(2L, 1L),
      "CAST(object('t', TIMESTAMP'2026-01-02 03:04:05', 'd', id) AS OBJECT<d INT, t STRING>)" ->
        Row(1, "2026-01-02 03:04:05"))
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      for {
        ansi <- Seq("true", "false")
        (codegen, wholeStage) <- Seq("CODEGEN_ONLY" -> "true", "NO_CODEGEN" -> "false")
      } withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.CODEGEN_FACTORY_MODE.key -> codegen,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
        queries.foreach { case (value, expected) =>
          val query = s"SELECT $value FROM " +
            "(SELECT id, object('a', id, 'b', string(id + 1)) AS o FROM range(1, 2))"
          checkAnswer(sql(query), Row(expected))
        }
      }
    }
  }

  test("SPARK-62169: only names in another order make an OBJECT cast read other attributes") {
    // The optimizer must not treat such casts as equal to the value or to each other.
    val o = "object('a', id, 'b', id + 1)"
    checkAnswer(
      sql(s"SELECT o.a, CAST(o AS OBJECT<a BIGINT, b BIGINT>).a, " +
        s"CAST(o AS OBJECT<b BIGINT, a BIGINT>).a, " +
        s"to_json(CAST(o AS OBJECT<b BIGINT, a BIGINT>)) FROM (SELECT $o AS o FROM range(1, 2))"),
      Row(1L, 1L, 1L, """{"b":2,"a":1}"""))
    checkAnswer(
      sql(s"SELECT CAST(CAST(o AS OBJECT<b BIGINT, a BIGINT>) AS OBJECT<a BIGINT, b BIGINT>) = o " +
        s"FROM (SELECT $o AS o FROM range(2))"),
      Seq(Row(true), Row(true)))
    checkAnswer(
      sql(s"SELECT o, count(*) FROM (SELECT CAST($o AS OBJECT<b BIGINT, a INT>) AS o " +
        "FROM (SELECT id % 2 AS id FROM range(4))) GROUP BY o"),
      Seq(Row(Row(1L, 0), 2L), Row(Row(2L, 1), 2L)))
  }

  test("SPARK-62169: a NOT NULL attribute is checked by its name") {
    val o = "object('a', id, 'b', nullif(id, 0))"
    checkAnswer(
      sql(s"SELECT CAST($o AS OBJECT<b BIGINT, a BIGINT NOT NULL>) FROM range(2)"),
      Seq(Row(Row(null, 0L)), Row(Row(1L, 1L))))
    assertCastFails(s"SELECT CAST($o AS OBJECT<b BIGINT NOT NULL, a BIGINT>) FROM range(2)")
  }

  test("SPARK-62169: names that differ only in case") {
    withTempView("v") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        sql("CREATE TEMPORARY VIEW v AS SELECT object('a', 1, 'A', 2, 'b', 3) AS o")
        checkAnswer(sql("SELECT CAST(o AS OBJECT<A INT, b INT, a INT>) FROM v"), Row(Row(2, 3, 1)))
        assertCastFails("SELECT CAST(o AS OBJECT<A INT, B INT, a INT>) FROM v")
        sql("CREATE TEMPORARY VIEW w AS SELECT CAST(o AS OBJECT<A INT, b INT, a INT>) AS o FROM v")
        sql("CREATE TEMPORARY VIEW u AS SELECT object('A', 2L, 'a', 1L, 'b', 3L) AS o")
      }
      withTempView("w", "u") {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          // The result of the view is the same under the other setting.
          checkAnswer(spark.table("w"), Row(Row(2, 3, 1)))
          // There is no attribute with the name of the last one.
          assertCastFails("SELECT CAST(o AS OBJECT<a INT, b INT, c INT>) FROM v")
          // A comparison needs the same order, also of names that differ only in case.
          val e = intercept[AnalysisException](
            sql("SELECT v.o = u.o FROM v, u"))
          assert(e.getCondition === "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES")
        }
      }
    }
  }

  test("SPARK-62169: only a user CAST reorders the attributes of an OBJECT") {
    val o = "object('a', 1, 'b', 2)"
    val target = "OBJECT<b INT, a INT>"
    def assertFails(query: String): Unit = {
      withClue(query)(intercept[AnalysisException](sql(query).collect()))
    }
    withSessionVariable("x") {
      assertFails(s"DECLARE x $target = $o")
      sql(s"DECLARE x $target")
      assertFails(s"SET VAR x = $o")
      sql(s"SET VAR x = CAST($o AS $target)")
      checkAnswer(sql("SELECT x"), Row(Row(2, 1)))
      assertFails(s"SELECT x = $o")
      checkAnswer(sql(s"SELECT x = CAST($o AS $target)"), Row(true))
    }
    withUserDefinedFunction("f" -> false) {
      sql(s"CREATE FUNCTION f(o $target) RETURNS INT RETURN o.a")
      assertFails(s"SELECT f($o)")
      checkAnswer(sql(s"SELECT f(CAST($o AS $target))"), Row(1))
    }
    def fetch(value: String): String =
      s"""BEGIN
         |  DECLARE v $target;
         |  DECLARE c CURSOR FOR SELECT $value AS o;
         |  OPEN c;
         |  FETCH c INTO v;
         |  SELECT v;
         |END""".stripMargin
    withSQLConf(SQLConf.SQL_SCRIPTING_CURSOR_ENABLED.key -> "true") {
      assertFails(fetch(o))
      checkAnswer(sql(fetch(s"CAST($o AS $target)")), Row(Row(2, 1)))
    }
    withTable("testcat.t") {
      sql(s"CREATE TABLE testcat.t (o $target) USING foo")
      assertFails(s"INSERT INTO testcat.t SELECT $o")
      sql(s"INSERT INTO testcat.t SELECT CAST($o AS $target)")
      checkAnswer(spark.table("testcat.t"), Row(Row(2, 1)))
    }
    assertFails(s"SELECT $o UNION ALL SELECT object('b', 2, 'a', 1)")
    withSQLConf(
        "spark.sql.catalog.rowcat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      withTable("rowcat.t") {
        def update(value: String): String = s"UPDATE rowcat.t SET o = $value WHERE id = 1"
        def merge(value: String): String =
          s"""MERGE INTO rowcat.t USING (SELECT 1 AS id) s ON t.id = s.id
             |WHEN MATCHED THEN UPDATE SET o = $value""".stripMargin
        sql(s"CREATE TABLE rowcat.t (id INT, o $target) USING foo")
        Seq(update _, merge _).foreach { statement =>
          sql("DELETE FROM rowcat.t")
          sql("INSERT INTO rowcat.t VALUES (1, NULL)")
          assertFails(statement(o))
          sql(statement(s"CAST($o AS $target)"))
          checkAnswer(sql("SELECT o FROM rowcat.t"), Row(Row(2, 1)))
        }
      }
    }
  }

  test("SPARK-62169: CAST reorders an OBJECT whose generated code is split") {
    val names = (0 until 150).map(i => s"c$i")
    val value = names.zipWithIndex.map { case (n, i) =>
      s"'$n', ${if (i % 3 == 0) s"nullif(id + $i, $i)" else s"id + $i"}"
    }.mkString("object(", ", ", ")")
    val target = names.reverse.map(n => s"$n STRING").mkString("OBJECT<", ", ", ">")
    def expected(id: Int): Row = Row(Row.fromSeq(
      names.indices.reverse.map(i => if (i % 3 == 0 && id == 0) null else (id + i).toString)))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { mode =>
      withSQLConf(
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
          SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "1000",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString) {
        checkAnswer(
          sql(s"SELECT CAST($value AS $target) FROM range(2)"), Seq(expected(0), expected(1)))
      }
    }
  }

  test("SPARK-62169: the single-pass analyzer reorders the attributes of an OBJECT") {
    def analyze(query: String): DataFrame =
      withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true")(sql(query))
    // `checkAnswer` does not work with the single-pass analyzer, so it only analyzes the query.
    checkAnswer(
      analyze("SELECT CAST(object('a', 1, 'b', 2) AS OBJECT<b BIGINT, a INT>) AS o"),
      Row(Row(2L, 1)))
    val e = intercept[AnalysisException](
      analyze("SELECT object('a', 1, 'b', 2) = object('b', 2, 'a', 1) AS o"))
    assert(e.getCondition === "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES")
  }

  test("SPARK-62169: constraints, generated columns and defaults reorder an OBJECT") {
    withTable("testcat.t") {
      sql(
        """CREATE TABLE testcat.t (
          |  id INT,
          |  o OBJECT<a INT, b INT>,
          |  g OBJECT<b INT, a INT> GENERATED ALWAYS AS (CAST(o AS OBJECT<b INT, a INT>)),
          |  d OBJECT<b INT, a INT> DEFAULT CAST(object('a', 3, 'b', 4) AS OBJECT<b INT, a INT>),
          |  CONSTRAINT c CHECK (CAST(o AS OBJECT<b INT, a INT>) = object('b', id + 1, 'a', id)))
          |""".stripMargin)
      sql("INSERT INTO testcat.t (id, o) VALUES (1, object('a', 1, 'b', 2))")
      checkAnswer(spark.table("testcat.t"), Row(1, Row(1, 2), Row(2, 1), Row(4, 3)))
      val e = intercept[SparkRuntimeException](
        sql("INSERT INTO testcat.t (id, o) SELECT 1, object('a', 2, 'b', 1)").collect())
      assert(e.getCondition === "CHECK_CONSTRAINT_VIOLATION")
    }
  }

  test("SPARK-62168: CAST between OBJECT types compares names by the case sensitivity setting") {
    def cast(name: String): String = s"CAST(object('$name', 1) AS OBJECT<a INT>)"
    val queries = Seq("SELECT %s AS o", "SELECT * FROM VALUES (%s) AS t(o)")
    for (query <- queries; caseSensitive <- Seq(true, false); singlePass <- Seq(true, false)) {
      // `checkAnswer` does not work with the single-pass analyzer, so it only analyzes the query.
      def analyze(name: String): DataFrame =
        withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString) {
          sql(query.format(cast(name)))
        }
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        checkAnswer(analyze("a"), Row(Row(1)))
        if (caseSensitive) {
          val e = intercept[AnalysisException](analyze("A"))
          assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", query)
        } else {
          checkAnswer(analyze("A"), Row(Row(1)))
        }
      }
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val e = intercept[AnalysisException](
        sql("SELECT object('A', id) AS o FROM range(1)").select(col("o").cast("OBJECT<a INT>")))
      assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
    }
  }

  test("SPARK-62168: a CAST in a SQL function call uses the setting of the code it is in") {
    val cast = "CAST(object('A', 1) AS OBJECT<a INT>)"
    Seq(true, false).foreach { functionSetting =>
      withUserDefinedFunction("f" -> false, "g" -> false) {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> functionSetting.toString) {
          sql("CREATE FUNCTION f(o OBJECT<a INT>) RETURNS INT RETURN o.a")
          if (!functionSetting) {
            sql(s"CREATE FUNCTION g(i INT, o OBJECT<a INT> DEFAULT $cast) RETURNS INT RETURN o.a")
          }
        }
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> (!functionSetting).toString) {
          Seq(s"SELECT f($cast)", s"SELECT f($cast) AS r").foreach { query =>
            if (functionSetting) checkAnswer(sql(query), Row(1)) else assertCastFails(query)
          }
          if (!functionSetting) {
            Seq("g(1)", "g(i => 1)").foreach(call => checkAnswer(sql(s"SELECT $call"), Row(1)))
          }
        }
      }
    }
  }

  test("SPARK-62168: stored CASTs between OBJECT types keep their case sensitivity") {
    // Each CAST with an attribute of the result, and the expected OBJECTs and attributes.
    Seq(
      ("CAST(object('A', id) AS OBJECT<a INT>)", "a", Seq(Row(0), Row(1)), Seq(0, 1)),
      // SPARK-62169: the evaluation matches the names by ignoring the case, too.
      ("CAST(object('a', id, 'b', id + 1) AS OBJECT<B BIGINT, A BIGINT>)", "B",
        Seq(Row(1, 0), Row(2, 1)), Seq(1, 2))
    ).foreach { case (cast, attribute, objects, values) =>
      withView("v") {
        withTempView("tv") {
          withUserDefinedFunction("f" -> false) {
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
              sql(s"CREATE VIEW v AS SELECT $cast AS o FROM range(2)")
              sql(s"CREATE TEMPORARY VIEW tv AS SELECT $cast AS o FROM range(2)")
              sql(s"CREATE FUNCTION f(id BIGINT) RETURNS INT RETURN $cast.$attribute")
            }
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
              Seq("v", "tv").foreach { view =>
                checkAnswer(spark.table(view), objects.map(Row(_)))
              }
              checkAnswer(sql("SELECT f(id) FROM range(2)"), values.map(Row(_)))
            }
          }
        }
      }
    }
  }

  test("SPARK-62168: a CAST in a SQL script compares names by the setting when it runs") {
    Seq(true, false).foreach { start =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> start.toString) {
        val script =
          s"""BEGIN
             |  EXECUTE IMMEDIATE 'SET ${SQLConf.CASE_SENSITIVE.key}=${!start}';
             |  SELECT CAST(object('A', 1) AS OBJECT<a INT>).a;
             |END""".stripMargin
        if (start) {
          checkAnswer(sql(script), Row(1))
        } else {
          val e = intercept[AnalysisException](sql(script).collect())
          assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", script)
        }
      }
    }
  }

  test("SPARK-62168: constraints, generated columns and defaults cast between OBJECT types") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("testcat.t") {
        sql(
          """CREATE TABLE testcat.t (
            |  id INT,
            |  o OBJECT<a INT>,
            |  g OBJECT<a BIGINT> GENERATED ALWAYS AS (CAST(o AS OBJECT<a BIGINT>)),
            |  d OBJECT<a TIMESTAMP>
            |    DEFAULT CAST(object('a', '2020-01-01 00:00:00') AS OBJECT<a TIMESTAMP>),
            |  CONSTRAINT c1 CHECK (CAST(o AS OBJECT<a BIGINT>) IS NOT NULL),
            |  CONSTRAINT c2 CHECK (o <=> object('a', 1L)))""".stripMargin)
        sql("INSERT INTO testcat.t (id, o) VALUES (1, object('a', 1))")
        checkAnswer(
          sql("SELECT id, o, g, d.a = TIMESTAMP'2020-01-01 00:00:00' FROM testcat.t"),
          Row(1, Row(1), Row(1L), true))
        Seq("c1" -> "CAST(NULL AS OBJECT<a INT>)", "c2" -> "object('a', 2)").foreach {
          case (constraint, value) =>
            val e = intercept[SparkRuntimeException](
              sql(s"INSERT INTO testcat.t (id, o) SELECT 2, $value").collect())
            assert(e.getCondition === "CHECK_CONSTRAINT_VIOLATION")
            assert(e.getMessage.contains(constraint), e.getMessage)
        }
      }
    }
  }

  test("SPARK-62168: a column default that casts an OBJECT to STRING works like for a STRUCT") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("testcat.t") {
        // The conversion to STRING depends on the time zone, so it does not fold.
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          sql(
            """CREATE TABLE testcat.t (
              |  id INT,
              |  o STRING DEFAULT CAST(object('a', TIMESTAMP'2020-01-01 00:00:00') AS STRING),
              |  s STRING DEFAULT CAST(named_struct('a', TIMESTAMP'2020-01-01 00:00:00') AS STRING))
              |""".stripMargin)
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          sql("INSERT INTO testcat.t (id) VALUES (1)")
        }
        val expected = "{2020-01-01 08:00:00}"
        checkAnswer(spark.table("testcat.t"), Row(1, expected, expected))
      }
    }
  }

  test("SPARK-62168: type coercion only converts between OBJECT types with the same names") {
    val objectType: DataType => SqlObjectType = dt => SqlObjectType(Array(StructField("a", dt)))
    val df = sql("SELECT object('a', nullif(id, 0)) AS o FROM range(2)")
    assert(df.schema.head.dataType === objectType(LongType))
    Seq("coalesce", "array").foreach { f =>
      sql(s"SELECT $f(object('a', 1), object('a', 1L))").collect()
      Seq("object('b', 1L)", "object('a', 1, 'b', 1)", "named_struct('a', 1)").foreach { other =>
        val query = s"SELECT $f(object('a', 1), $other)"
        val e = intercept[AnalysisException](sql(query).collect())
        assert(e.getCondition === "DATATYPE_MISMATCH.DATA_DIFF_TYPES", query)
      }
    }
  }

  test("SPARK-62168: casts in the attributes of an OBJECT stay valid on the executors") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withUserDefinedFunction("widen" -> true) {
        sql("CREATE TEMPORARY FUNCTION widen(x INT) RETURNS OBJECT<a BIGINT> " +
          "RETURN object('a', x)")
        val o = "object('o', CAST(object('a', CAST(id AS INT)) AS OBJECT<a BIGINT>), 'p', 7)"
        val expected = (0 to 2).map(i => Row(Row(i.toLong), 7))
        for (wholeStage <- Seq("true", "false");
             mode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")) {
          withSQLConf(
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
              SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
            withClue(s"$wholeStage, $mode: ") {
              checkAnswer(sql(s"SELECT $o FROM range(3)"), expected.map(Row(_)))
              checkAnswer(sql(s"SELECT sort_array(collect_list($o)) FROM range(3)"), Row(expected))
              checkAnswer(sql(s"SELECT max($o) FROM range(3) GROUP BY id"), expected.map(Row(_)))
              checkAnswer(sql(s"SELECT DISTINCT $o FROM range(3)"), expected.map(Row(_)))
              checkAnswer(
                sql(s"SELECT $o AS o, count(*) FROM range(3) GROUP BY o"),
                expected.map(Row(_, 1L)))
              // The cast of an operand of a comparison.
              checkAnswer(
                sql("SELECT object('r', object('a', id) = object('a', CAST(id AS INT))) " +
                  "FROM range(3)"),
                Seq.fill(3)(Row(Row(true))))
              // The cast to the declared type of the result of a SQL function.
              checkAnswer(
                sql("SELECT object('o', widen(CAST(id AS INT))) FROM range(3)"),
                (0 to 2).map(i => Row(Row(Row(i.toLong)))))
            }
          }
        }
      }
    }
  }

  test("SPARK-62168: casts in the attributes of an OBJECT stay valid on the executors") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withUserDefinedFunction("widen" -> true) {
        sql("CREATE TEMPORARY FUNCTION widen(x INT) RETURNS OBJECT<a BIGINT> " +
          "RETURN object('a', x)")
        val o = "object('o', CAST(object('a', CAST(id AS INT)) AS OBJECT<a BIGINT>), 'p', 7)"
        val expected = (0 to 2).map(i => Row(Row(i.toLong), 7))
        for (wholeStage <- Seq("true", "false");
             mode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")) {
          withSQLConf(
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
              SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
            withClue(s"$wholeStage, $mode: ") {
              checkAnswer(sql(s"SELECT $o FROM range(3)"), expected.map(Row(_)))
              checkAnswer(sql(s"SELECT sort_array(collect_list($o)) FROM range(3)"), Row(expected))
              checkAnswer(sql(s"SELECT max($o) FROM range(3) GROUP BY id"), expected.map(Row(_)))
              checkAnswer(sql(s"SELECT DISTINCT $o FROM range(3)"), expected.map(Row(_)))
              checkAnswer(
                sql(s"SELECT $o AS o, count(*) FROM range(3) GROUP BY o"),
                expected.map(Row(_, 1L)))
              // The cast of an operand of a comparison.
              checkAnswer(
                sql("SELECT object('r', object('a', id) = object('a', CAST(id AS INT))) " +
                  "FROM range(3)"),
                Seq.fill(3)(Row(Row(true))))
              // The cast to the declared type of the result of a SQL function.
              checkAnswer(
                sql("SELECT object('o', widen(CAST(id AS INT))) FROM range(3)"),
                (0 to 2).map(i => Row(Row(Row(i.toLong)))))
            }
          }
        }
      }
    }
  }
}
