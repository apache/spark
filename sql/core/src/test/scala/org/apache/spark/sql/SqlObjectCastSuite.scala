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

import org.apache.spark.{SparkConf, SparkException, SparkNumberFormatException, SparkRuntimeException}
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.catalyst.optimizer.{PropagateEmptyRelation, PushProjectionThroughUnion}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.{InMemoryCatalog, InMemoryRowLevelOperationTableCatalog}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.SimpleInsertSource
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
          "CAST(array(object('a', 1)) AS ARRAY<OBJECT<b INT>>)").foreach { cast =>
          assertCastFails(s"SELECT $cast")
          assertCastFails(s"SELECT TRY_$cast")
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
    checkInAllModes(
      queries, "(SELECT id, object('a', id, 'b', string(id + 1)) AS o FROM range(1, 2))")
  }

  /** Checks each value with ANSI mode on and off, interpreted and with generated code. */
  private def checkInAllModes(values: Seq[(String, Any)], source: String): Unit = {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      for {
        ansi <- Seq("true", "false")
        (codegen, wholeStage) <- Seq("CODEGEN_ONLY" -> "true", "NO_CODEGEN" -> "false")
      } withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.CODEGEN_FACTORY_MODE.key -> codegen,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
        values.foreach { case (value, expected) =>
          checkAnswer(sql(s"SELECT $value FROM $source"), Row(expected))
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
    checkNeedsUserCast("object('a', 1, 'b', 2)", "OBJECT<b INT, a INT>", Row(2, 1))
  }

  /** Checks that only a user CAST converts the value `o` to `target`, with the given result. */
  private def checkNeedsUserCast(
      o: String, target: String, result: Row, modifier: String = ""): Unit = {
    val cast = s"CAST($o AS $target$modifier)"
    def assertFails(query: String): Unit = {
      withClue(query)(intercept[AnalysisException](sql(query).collect()))
    }
    withSessionVariable("x") {
      assertFails(s"DECLARE x $target = $o")
      sql(s"DECLARE x $target")
      assertFails(s"SET VAR x = $o")
      sql(s"SET VAR x = $cast")
      checkAnswer(sql("SELECT x"), Row(result))
      assertFails(s"SELECT x = $o")
      checkAnswer(sql(s"SELECT x = $cast"), Row(true))
    }
    withUserDefinedFunction("f" -> false) {
      sql(s"CREATE FUNCTION f(o $target) RETURNS $target RETURN o")
      assertFails(s"SELECT f($o)")
      checkAnswer(sql(s"SELECT f($cast)"), Row(result))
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
      checkAnswer(sql(fetch(s"$cast")), Row(result))
    }
    withTable("testcat.t") {
      sql(s"CREATE TABLE testcat.t (o $target) USING foo")
      assertFails(s"INSERT INTO testcat.t SELECT $o")
      sql(s"INSERT INTO testcat.t SELECT $cast")
      checkAnswer(spark.table("testcat.t"), Row(result))
    }
    Seq("UNION ALL", "INTERSECT", "EXCEPT").foreach { setOperation =>
      assertFails(s"SELECT $o $setOperation SELECT $cast")
    }
    assertFails(s"SELECT coalesce($o, $cast)")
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
          sql(statement(s"$cast"))
          checkAnswer(sql("SELECT o FROM rowcat.t"), Row(result))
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

  test("SPARK-62170: CAST converts between STRUCT and OBJECT") {
    // Each value with its result. The attributes of an OBJECT are matched by name.
    val toObject = Seq(
      "CAST(s AS OBJECT<a BIGINT, b STRING>)" -> Row(1L, "2"),
      "CAST(s AS OBJECT<B INT, a STRING>)" -> Row(2, "1"),
      "s :: OBJECT<b STRING, a BIGINT>" -> Row("2", 1L),
      "CAST(s AS OBJECT<b STRING, a BIGINT>).a" -> 1L,
      "CAST(array(s) AS ARRAY<OBJECT<b INT, a INT>>)" -> Seq(Row(2, 1)),
      "CAST(map('k', s) AS MAP<STRING, OBJECT<b INT, a INT>>)" -> Map("k" -> Row(2, 1)),
      "map_entries(CAST(map(s, 'v') AS MAP<OBJECT<b INT, a INT>, STRING>))" ->
        Seq(Row(Row(2, 1), "v")),
      "CAST(named_struct('x', s) AS STRUCT<y: OBJECT<b INT, a INT>>)" -> Row(Row(2, 1)),
      "CAST(object('p', s, 'q', id) AS OBJECT<q INT, p OBJECT<b INT, a INT>>)" ->
        Row(1, Row(2, 1)),
      "CAST(IF(id = 1, NULL, s) AS OBJECT<b INT, a INT>)" -> null,
      "CAST(named_struct('a', nullif(id, 1), 'b', id) AS OBJECT<b INT, a INT>)" -> Row(1, null),
      "CAST(named_struct('a', 'x', 'b', 'y') AS OBJECT<b STRING, a STRING>)" -> Row("y", "x"),
      "CAST(named_struct('t', TIMESTAMP'2026-01-02 03:04:05', 'd', id) " +
        "AS OBJECT<d INT, t STRING>)" -> Row(1, "2026-01-02 03:04:05"))
    // The fields of a STRUCT are matched by position.
    val toStruct = Seq(
      "CAST(o AS STRUCT<a: BIGINT, b: STRING>)" -> Row(1L, "2"),
      "CAST(o AS STRUCT<b: STRING, a: INT>)" -> Row("1", 2),
      "o :: STRUCT<x: BIGINT, x: INT>" -> Row(1L, 2),
      "CAST(o AS STRUCT<b: STRING, a: INT>).a" -> 2,
      "CAST(array(o) AS ARRAY<STRUCT<x: INT, y: INT>>)" -> Seq(Row(1, 2)),
      "CAST(map('k', o) AS MAP<STRING, STRUCT<x: INT, y: INT>>)" -> Map("k" -> Row(1, 2)),
      "map_entries(CAST(map(o, 'v') AS MAP<STRUCT<x: INT, y: INT>, STRING>))" ->
        Seq(Row(Row(1, 2), "v")),
      "CAST(named_struct('x', o) AS STRUCT<y: STRUCT<x: INT, y: INT>>)" -> Row(Row(1, 2)),
      "CAST(object('p', o, 'q', id) AS OBJECT<q INT, p STRUCT<x: INT, y: INT>>)" ->
        Row(1, Row(1, 2)),
      "CAST(IF(id = 1, NULL, o) AS STRUCT<x: INT, y: INT>)" -> null,
      "CAST(object('t', TIMESTAMP'2026-01-02 03:04:05', 'd', id) AS STRUCT<x: STRING, y: INT>)" ->
        Row("2026-01-02 03:04:05", 1))
    val both = Seq(
      "CAST(object('x', s, 'y', o) AS OBJECT<y STRUCT<p: INT, q: INT>, x OBJECT<b INT, a INT>>)" ->
        Row(Row(1, 2), Row(2, 1)),
      "CAST(CAST(s AS OBJECT<b INT, a INT>) AS STRUCT<a: STRING, b: STRING>)" -> Row("2", "1"))
    checkInAllModes(toObject ++ toStruct ++ both,
      "(SELECT id, named_struct('a', id, 'b', string(id + 1)) AS s, " +
        "object('a', id, 'b', string(id + 1)) AS o FROM range(1, 2))")
    checkInAllModes(
      Seq("CAST(object() AS STRUCT<>)" -> Row(), "CAST(struct() AS OBJECT<>)" -> Row()), "range(1)")

    val df = sql("SELECT named_struct('a', 1, 'b', 2) AS s, object('a', 1, 'b', 2) AS o")
    checkAnswer(
      df.select(col("s").cast("OBJECT<b INT, a INT>"), col("o").cast("STRUCT<b: INT, a: INT>")),
      Row(Row(2, 1), Row(1, 2)))
  }

  test("SPARK-62170: CAST of a STRUCT to an OBJECT needs the same field names") {
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi, SQLConf.CASE_SENSITIVE.key -> "false") {
        Seq(
          "CAST(named_struct('a', 1, 'b', 2) AS OBJECT<a INT, c INT>)",
          "CAST(named_struct('a', 1) AS OBJECT<a INT, b INT>)",
          "CAST(named_struct('a', 1, 'b', 2) AS OBJECT<a INT>)",
          "CAST(struct(1, 2) AS OBJECT<a INT, b INT>)",
          "CAST(named_struct('a', array(1)) AS OBJECT<a INT>)",
          // A STRUCT can repeat a name, and an OBJECT cannot.
          "CAST(named_struct('a', 1, 'a', 2) AS OBJECT<a INT, b INT>)",
          "CAST(named_struct('a', 1, 'a', 2) AS OBJECT<a INT>)",
          "CAST(named_struct('a', 1, 'A', 2) AS OBJECT<a INT, b INT>)",
          "CAST(array(named_struct('a', 1, 'a', 2)) AS ARRAY<OBJECT<a INT, b INT>>)",
          "CAST(object('a', 1, 'b', 2) AS STRUCT<a: INT>)",
          "CAST(object('a', 1) AS STRUCT<a: INT, b: INT>)",
          "CAST(object('a', array(1)) AS STRUCT<a: INT>)",
          // As between OBJECT types, a value that can be NULL does not fill a NOT NULL attribute.
          "CAST(named_struct('a', nullif(1, 2)) AS OBJECT<a INT NOT NULL>)",
          "CAST(object('a', nullif(1, 2)) AS STRUCT<a: INT NOT NULL>)").foreach { cast =>
          assertCastFails(s"SELECT $cast")
          assertCastFails(s"SELECT TRY_$cast")
        }
      }
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val value = "named_struct('a', 1, 'A', 2)"
      checkAnswer(sql(s"SELECT CAST($value AS OBJECT<A INT, a INT>)"), Row(Row(2, 1)))
      assertCastFails(s"SELECT CAST($value AS OBJECT<a INT, B INT>)")
    }
  }

  test("SPARK-62170: only a user CAST converts between STRUCT and OBJECT") {
    val struct = "named_struct('a', 1, 'b', 2)"
    val obj = "object('a', 1, 'b', 2)"
    checkNeedsUserCast(struct, "OBJECT<b INT, a INT>", Row(2, 1))
    checkNeedsUserCast(obj, "STRUCT<b: INT, a: INT>", Row(1, 2))
    // Also if the fields are the same.
    checkNeedsUserCast(struct, "OBJECT<a INT, b INT>", Row(1, 2))
    checkNeedsUserCast(obj, "STRUCT<a: INT, b: INT>", Row(1, 2))
  }

  test("SPARK-62170: CAST to an OBJECT reads a UNION of STRUCTs with other field names") {
    // The first branch gives the names, so in the second one `a` is 10 and `b` is 20.
    def union(firstFilter: String): String =
      s"(SELECT named_struct('a', id, 'b', id + 1) AS s FROM range(1) WHERE $firstFilter " +
        "UNION ALL SELECT named_struct('b', id + 10, 'a', id + 20) AS s FROM range(1))"
    val cast = "CAST(s AS OBJECT<b BIGINT, a BIGINT>)"
    checkAnswer(sql(s"SELECT $cast FROM ${union("true")}"), Seq(Row(Row(1, 0)), Row(Row(20, 10))))
    checkAnswer(sql(s"SELECT $cast FROM ${union("false")}"), Row(Row(20, 10)))
    checkAnswer(sql(s"SELECT s.b FROM ${union("true")} WHERE $cast.a = 10"), Row(20))
    checkAnswer(
      sql(s"SELECT s.b FROM ${union("true")} WHERE $cast.a IN (SELECT id + 10 FROM range(1))"),
      Row(20))
    checkAnswer(
      sql("SELECT CAST(s AS OBJECT<b INT, a INT>) FROM (SELECT named_struct('a', 1, 'b', 2) AS s " +
        "UNION ALL SELECT struct(3, 4))"),
      Seq(Row(Row(2, 1)), Row(Row(4, 3))))
    checkAnswer(
      sql("SELECT transform(arr, x -> CAST(x AS OBJECT<b BIGINT, a BIGINT>)) " +
        s"FROM (SELECT array(s) AS arr FROM ${union("true")})"),
      Seq(Row(Seq(Row(1, 0))), Row(Seq(Row(20, 10)))))
    // The STRUCT is nested in the child of the cast.
    Seq(
      "CAST(array(s) AS ARRAY<OBJECT<b BIGINT, a BIGINT>>)" -> ((r: Row) => Row(Seq(r))),
      "CAST(map(1, s) AS MAP<INT, OBJECT<b BIGINT, a BIGINT>>)" -> ((r: Row) => Row(Map(1 -> r))),
      "map_entries(CAST(map(s, 'v') AS MAP<OBJECT<b BIGINT, a BIGINT>, STRING>))" ->
        ((r: Row) => Row(Seq(Row(r, "v")))),
      "CAST(struct(s) AS STRUCT<x: OBJECT<b BIGINT, a BIGINT>>)" -> ((r: Row) => Row(Row(r))),
      // It can be inside of an OBJECT that is built above the UNION.
      "CAST(object('p', s) AS OBJECT<p OBJECT<b BIGINT, a BIGINT>>)" ->
        ((r: Row) => Row(Row(r))),
      "CAST(object('p', s) AS STRUCT<p: OBJECT<b BIGINT, a BIGINT>>)" ->
        ((r: Row) => Row(Row(r))),
      "CAST(struct(object('p', s)) AS STRUCT<x: OBJECT<p OBJECT<b BIGINT, a BIGINT>>>)" ->
        ((r: Row) => Row(Row(Row(r)))),
      "CAST(array(object('p', s)) AS ARRAY<OBJECT<p OBJECT<b BIGINT, a BIGINT>>>)" ->
        ((r: Row) => Row(Seq(Row(r)))),
      "CAST(map(1, object('p', s)) AS MAP<INT, OBJECT<p OBJECT<b BIGINT, a BIGINT>>>)" ->
        ((r: Row) => Row(Map(1 -> Row(r)))),
      "CAST(object('p', array(s)) AS OBJECT<p ARRAY<OBJECT<b BIGINT, a BIGINT>>>)" ->
        ((r: Row) => Row(Row(Seq(r))))
    ).foreach { case (nested, expected) =>
      checkAnswer(
        sql(s"SELECT $nested FROM ${union("true")}"), Seq(Row(1, 0), Row(20, 10)).map(expected))
      checkAnswer(
        sql(s"SELECT $nested FROM ${union("false")}"), Seq(Row(20, 10)).map(expected))
    }
    // The second branch casts a STRUCT that has the names of the first one.
    Seq("true", "false").foreach { firstFilter =>
      checkAnswer(
        sql(s"SELECT $cast FROM (SELECT named_struct('a', id, 'b', id + 1) AS s FROM range(1) " +
          s"WHERE $firstFilter UNION ALL SELECT CAST(t AS STRUCT<b: BIGINT, a: BIGINT>) FROM " +
          "(SELECT named_struct('a', id + 10, 'b', id + 20) AS t FROM range(1)))"),
        (if (firstFilter == "true") Seq(Row(Row(1, 0))) else Nil) :+ Row(Row(20, 10)))
    }
    // The optimizer makes `k` NOT NULL before it moves the CAST into the branches.
    Seq("1" -> "3", "id + 1" -> "id + 3").foreach { case (k1, k3) =>
      checkAnswer(
        sql("SELECT CAST(s AS OBJECT<b OBJECT<k BIGINT, j BIGINT>, a OBJECT<k BIGINT, j BIGINT>>)" +
          s" FROM (SELECT named_struct('a', object('k', IF(1 = 2, NULL, $k1), 'j', id), " +
          "'b', object('k', 2, 'j', id)) AS s FROM range(1) UNION ALL " +
          s"SELECT named_struct('b', object('k', IF(1 = 2, NULL, $k3), 'j', id), " +
          "'a', object('k', 4, 'j', id)) AS s FROM range(1)) WHERE s.b IS NOT NULL"),
        Seq(Row(Row(Row(2, 0), Row(1, 0))), Row(Row(Row(4, 0), Row(3, 0)))))
    }
    // The optimizer changes the names in the result of a subquery. In tests, the validation of the
    // plans reports this as a change of the schema of the subquery.
    withSQLConf(SQLConf.PLAN_CHANGE_VALIDATION.key -> "false") {
      val subquery = s"(SELECT s FROM ${union("false")})"
      checkAnswer(sql(s"SELECT CAST($subquery AS OBJECT<b BIGINT, a BIGINT>)"), Row(Row(20, 10)))
      checkAnswer(sql(s"SELECT CAST(array($subquery) AS ARRAY<OBJECT<b BIGINT, a BIGINT>>)"),
        Row(Seq(Row(20, 10))))
      val correlated = "(SELECT s FROM (SELECT named_struct('a', id, 'b', id + 1) AS s FROM " +
        "range(1) WHERE false UNION ALL SELECT named_struct('b', id + 10, 'a', id + 20) AS s " +
        "FROM range(1)) WHERE s.a = o.id + 10)"
      checkAnswer(
        sql(s"SELECT CAST($correlated AS OBJECT<b BIGINT, a BIGINT>) FROM range(1) AS o"),
        Row(Row(20, 10)))
      // Nothing is added if the names stay the same.
      val sameNames = sql("SELECT CAST((SELECT named_struct('a', id, 'b', id + 1) FROM range(1)) " +
        "AS OBJECT<b BIGINT, a BIGINT>) FROM range(1)")
      checkAnswer(sameNames, Row(Row(1, 0)))
      assert(sameNames.queryExecution.optimizedPlan.expressions.flatMap(_.collect {
        case c: Cast => c
      }).length === 1)
    }
    // A NOT NULL field of type VARIANT.
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        val variants = "(SELECT named_struct('a', 1, 'b', CAST(1 AS VARIANT)) AS s UNION ALL " +
          "SELECT named_struct('x', 2, 'y', CAST(2 AS VARIANT)) AS s)"
        checkAnswer(
          sql("SELECT o.a, CAST(o.b AS INT) FROM " +
            s"(SELECT CAST(s AS OBJECT<b VARIANT, a INT>) AS o FROM $variants)"),
          Seq(Row(1, 1), Row(2, 2)))
        checkAnswer(
          sql("SELECT o[0].a, CAST(o[0].b AS INT) FROM " +
            s"(SELECT CAST(array(s) AS ARRAY<OBJECT<b VARIANT, a INT>>) AS o FROM $variants)"),
          Seq(Row(1, 1), Row(2, 2)))
      }
    }
    // Only adaptive execution finds that the first branch is empty.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      checkAnswer(
        sql(s"SELECT $cast FROM (SELECT named_struct('a', id % 5, 'b', count(*)) AS s " +
          "FROM range(10) GROUP BY id % 5 HAVING count(*) > 2 " +
          "UNION ALL SELECT named_struct('b', id + 10, 'a', id + 20) FROM range(1))"),
        Row(Row(20, 10)))
    }
  }

  test("SPARK-62170: a cached CAST to an OBJECT does not fail the queries of other sessions") {
    val u = "(SELECT CAST('123e4567-e89b-12d3-a456-426614174000' AS UUID) AS u)"
    Seq(
      "CAST(IF(CAST(u AS STRING) = 'x', object('a', 1), object('a', 2)) AS OBJECT<a INT>)",
      "CAST(named_struct('u', CAST(u AS STRING)) AS OBJECT<u STRING>)").foreach { cast =>
      withClue(s"$cast: ") {
        spark.catalog.clearCache()
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
          // An attribute with another ID, so that the canonicalization changes the plan.
          sql(s"SELECT u FROM $u").queryExecution.analyzed
          val df = sql(s"SELECT $cast AS o FROM $u")
          val same = sql(s"SELECT $cast AS o FROM $u").queryExecution.analyzed
          df.cache()
          try {
            withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
              checkAnswer(spark.range(1).toDF(), Row(0))
              val other = spark.newSession()
              other.conf.set(SQLConf.UUID_TYPE_ENABLED.key, "false")
              assert(other.range(1).collect().toSeq === Seq(0L))
              assert(same.sameResult(df.queryExecution.analyzed))
            }
          } finally {
            df.unpersist(blocking = true)
          }
        }
      }
    }
  }

  test("SPARK-62170: canonicalization adds no cast to a CAST of a subquery to an OBJECT") {
    def plan(): LogicalPlan = {
      sql("SELECT CAST((SELECT named_struct('a', max(i.id), 'b', min(i.id)) FROM range(3) AS i " +
        "WHERE i.id = o.id) AS OBJECT<b BIGINT, a BIGINT>) AS c FROM range(2) AS o")
        .queryExecution.analyzed
    }
    def casts(plan: LogicalPlan): Int =
      plan.expressions.flatMap(_.collect { case c: Cast => c }).length
    assert(plan().sameResult(plan()))
    assert(casts(plan()) === 1)
    assert(casts(plan().canonicalized) === 1)
  }

  test("SPARK-62170: CAST between STRUCT and OBJECT whose generated code is split") {
    val names = (0 until 150).map(i => s"c$i")
    val fields = names.zipWithIndex.map { case (n, i) =>
      s"'$n', ${if (i % 3 == 0) s"nullif(id + $i, $i)" else s"id + $i"}"
    }.mkString("(", ", ", ")")
    val reversed = names.reverse.map(n => s"$n: STRING").mkString("<", ", ", ">")
    def value(id: Int, i: Int): String = if (i % 3 == 0 && id == 0) null else (id + i).toString
    def expected(id: Int): Row = {
      val values = names.indices.map(value(id, _))
      Row(Row.fromSeq(values.reverse), Row.fromSeq(values))
    }
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { mode =>
      withSQLConf(
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
          SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "1000",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString) {
        checkAnswer(
          sql(s"SELECT CAST(named_struct$fields AS OBJECT$reversed), " +
            s"CAST(object$fields AS STRUCT$reversed) FROM range(2)"),
          Seq(expected(0), expected(1)))
      }
    }
  }

  test("SPARK-62170: CAST of a STRUCT to an OBJECT keeps its case sensitivity") {
    val cast = "CAST(named_struct('A', id, 'b', id + 1) AS OBJECT<b INT, a INT>)"
    Seq(true, false).foreach { singlePass =>
      // `checkAnswer` does not work with the single-pass analyzer, so it only analyzes the query.
      def analyze(caseSensitive: Boolean): DataFrame = withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
          SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
        sql(s"SELECT $cast AS o FROM range(1)")
      }
      checkAnswer(analyze(caseSensitive = false), Row(Row(1, 0)))
      val e = intercept[AnalysisException](analyze(caseSensitive = true))
      assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
    }
    withView("v") {
      withTempView("tv") {
        withUserDefinedFunction("f" -> false, "g" -> false) {
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
            sql("CREATE FUNCTION g(o OBJECT<b INT, a INT>) RETURNS INT RETURN o.a")
            checkAnswer(sql(s"SELECT g($cast) FROM range(1)"), Row(0))
            sql(s"CREATE VIEW v AS SELECT $cast AS o FROM range(1)")
            sql(s"CREATE TEMPORARY VIEW tv AS SELECT $cast AS o FROM range(1)")
            sql(s"CREATE FUNCTION f(id BIGINT) RETURNS INT RETURN $cast.a")
          }
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
            Seq("v", "tv").foreach(view => checkAnswer(spark.table(view), Row(Row(1, 0))))
            checkAnswer(sql("SELECT f(id) FROM range(1)"), Row(0))
            assertCastFails(s"SELECT $cast FROM range(1)")
            // The CAST uses the setting of the caller, not the one of the function.
            assertCastFails(s"SELECT g($cast) FROM range(1)")
          }
        }
      }
    }
  }

  test("SPARK-62170: constraints, generated columns and defaults cast STRUCT and OBJECT") {
    withTable("testcat.t") {
      sql(
        """CREATE TABLE testcat.t (
          |  id INT,
          |  s STRUCT<a: INT, b: INT>,
          |  o OBJECT<b INT, a INT> GENERATED ALWAYS AS (CAST(s AS OBJECT<b INT, a INT>)),
          |  p OBJECT<a INT, b INT>,
          |  q STRUCT<x: BIGINT, y: INT> GENERATED ALWAYS AS (CAST(p AS STRUCT<x: BIGINT, y: INT>)),
          |  d OBJECT<b INT, a INT>
          |    DEFAULT CAST(named_struct('a', 3, 'b', 4) AS OBJECT<b INT, a INT>),
          |  e STRUCT<x: INT, y: INT>
          |    DEFAULT CAST(object('a', 5, 'b', 6) AS STRUCT<x: INT, y: INT>),
          |  CONSTRAINT c1 CHECK (CAST(s AS OBJECT<b INT, a INT>) = object('b', id + 1, 'a', id)),
          |  CONSTRAINT c2 CHECK (CAST(p AS STRUCT<x: INT, y: INT>).x = id))
          |""".stripMargin)
      def insert(a: Int, x: Int): DataFrame = sql(
        s"INSERT INTO testcat.t (id, s, p) SELECT 1, named_struct('a', $a, 'b', 2), " +
          s"object('a', $x, 'b', 7)")
      insert(1, 1)
      checkAnswer(
        spark.table("testcat.t"),
        Row(1, Row(1, 2), Row(2, 1), Row(1, 7), Row(1L, 7), Row(4, 3), Row(5, 6)))
      Seq("c1" -> (2, 1), "c2" -> (1, 2)).foreach { case (constraint, (a, x)) =>
        val e = intercept[SparkRuntimeException](insert(a, x).collect())
        assert(e.getCondition === "CHECK_CONSTRAINT_VIOLATION")
        assert(e.getMessage.contains(constraint), e.getMessage)
      }
    }
  }

  test("SPARK-62170: collations and CHAR/VARCHAR in a CAST between STRUCT and OBJECT") {
    checkAnswer(
      sql(
        """SELECT o.s = 'X', typeof(o), t.y = 'X', typeof(t) FROM (SELECT
          |  CAST(named_struct('n', id, 's', 'x')
          |    AS OBJECT<s STRING COLLATE UTF8_LCASE, n INT>) AS o,
          |  CAST(object('n', id, 's', 'x') AS STRUCT<x: INT, y: STRING COLLATE UTF8_LCASE>) AS t
          |  FROM range(1))""".stripMargin),
      Row(true, "object<s:string collate UTF8_LCASE,n:int>",
        true, "struct<x:int,y:string collate UTF8_LCASE>"))
    // As in the other casts of a STRUCT or OBJECT, a nested CHAR or VARCHAR is a STRING.
    Seq("CHAR(2)", "VARCHAR(2)").foreach { dt =>
      checkAnswer(
        sql(s"SELECT CAST(named_struct('c', concat('abc', id)) AS OBJECT<c $dt>), " +
          s"CAST(object('c', concat('abc', id)) AS STRUCT<c: $dt>), " +
          s"CAST(object('c', concat('abc', id)) AS OBJECT<c $dt>) FROM range(1)"),
        Row(Row("abc0"), Row("abc0"), Row("abc0")))
    }
    withView("v") {
      sql(
        """CREATE VIEW v DEFAULT COLLATION UTF8_LCASE AS SELECT
          |  CAST(named_struct('a', 1, 'b', 'x') AS OBJECT<b STRING, a INT>) AS o,
          |  CAST(object('a', 'x') AS STRUCT<b: STRING>) AS s""".stripMargin)
      checkAnswer(sql("SELECT o.b = 'X', s.b = 'X' FROM v"), Row(true, true))
    }
    // The collation of the last operand rebuilds the CAST to a STRUCT with another type.
    checkAnswer(
      sql("SELECT coalesce(CAST(object('a', 'x') AS STRUCT<s: STRING>), " +
        "named_struct('s', 'X' COLLATE UTF8_LCASE))"),
      Row(Row("x")))
  }

  test("SPARK-62170: CAST between STRUCT and OBJECT needs the OBJECT type to be enabled") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val e = intercept[SparkException](
        sql("SELECT CAST(named_struct('a', 1) AS OBJECT<a INT>)"))
      assert(e.getCondition === "FEATURE_NOT_ENABLED")
    }
  }

  /**
   * The casts that `template` stands for: `%v` is `named_struct` or `object`, and `%t` is `STRUCT`
   * or `OBJECT`. The first one casts a STRUCT to a STRUCT.
   */
  private def castsOfBothKinds(template: String): Seq[String] =
    for (value <- Seq("named_struct", "object"); target <- Seq("STRUCT", "OBJECT")) yield {
      template.replace("%v", value).replace("%t", target)
    }

  test("SPARK-62171: TRY_CAST of an OBJECT gives NULL where the one of a STRUCT does") {
    val templates = Seq(
      "TRY_CAST(%v('a', 'x', 'b', id) AS %t<a INT, b STRING>)" -> Row(null, "1"),
      "TRY_CAST(%v('a', 'x', 'b', 'y') AS %t<a INT, b INT>)" -> Row(null, null),
      "TRY_CAST(%v('a', 'x', 'b', id) AS %t<a INT, b STRING>).b" -> "1",
      "TRY_CAST(%v('a', id + 1000) AS %t<a TINYINT>)" -> Row(null),
      "TRY_CAST(%v('a', '2026-13-01') AS %t<a DATE>)" -> Row(null),
      "hex(TRY_CAST(%v('a', CAST(id AS INT)) AS %t<a BINARY>).a)" -> "00000001",
      "TRY_CAST(IF(id = 1, NULL, %v('a', 'x')) AS %t<a INT>)" -> null,
      "TRY_CAST(array(%v('a', 'x'), %v('a', '2')) AS ARRAY<%t<a INT>>)" -> Seq(Row(null), Row(2)),
      "TRY_CAST(map('k', %v('a', 'x')) AS MAP<STRING, %t<a INT>>)" -> Map("k" -> Row(null)),
      "map_entries(TRY_CAST(map(%v('a', 'x'), id) AS MAP<%t<a INT>, INT>))" ->
        Seq(Row(Row(null), 1)),
      "TRY_CAST(%v('o', %v('a', 'x', 'b', '2'), 'c', 'y') AS %t<o %t<a INT, b INT>, c INT>)" ->
        Row(Row(null, 2), null),
      // A NOT NULL attribute never is NULL: the nearest enclosing value that can be NULL is.
      "TRY_CAST(%v('a', id + 1000) AS %t<a TINYINT NOT NULL>)" -> null,
      "TRY_CAST(%v('a', id) AS %t<a TINYINT NOT NULL>)" -> Row(1.toByte),
      "TRY_CAST(%v('a', id + 1000) AS %t<a TINYINT NOT NULL>).a" -> null,
      "TRY_CAST(%v('o', %v('a', id + 1000), 'b', id) AS %t<o %t<a TINYINT NOT NULL>, b INT>)" ->
        Row(null, 1),
      "TRY_CAST(array(%v('a', id + 1000)) AS ARRAY<%t<a TINYINT NOT NULL>>)" -> Seq(null))
    checkInAllModes(
      templates.flatMap { case (template, expected) =>
        castsOfBothKinds(template).map(_ -> expected)
      },
      "range(1, 2)")

    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        // A conversion that can return NULL does not fill a NOT NULL attribute, and no cast
        // converts BIGINT to DATE.
        Seq(
          "TRY_CAST(%v('a', '1') AS %t<a INT NOT NULL>)",
          "TRY_CAST(%v('o', %v('a', '1')) AS %t<o %t<a INT NOT NULL>>)",
          "TRY_CAST(%v('a', id) AS %t<a DATE>)").flatMap(castsOfBothKinds).foreach { cast =>
          assertCastFails(s"SELECT $cast FROM range(1)")
        }
        // The result can be NULL for the same types.
        Seq(
          "TRY_CAST(%v('a', id) AS %t<a STRING NOT NULL>)" -> false,
          "TRY_CAST(%v('a', id) AS %t<a TINYINT NOT NULL>)" -> true,
          "TRY_CAST(%v('a', '1') AS %t<a INT>)" -> true).foreach { case (template, nullable) =>
          castsOfBothKinds(template).foreach { cast =>
            assert(sql(s"SELECT $cast FROM range(1)").schema.head.nullable === nullable, cast)
          }
        }
      }
    }
  }

  test("SPARK-62171: TRY_CAST matches the attributes of an OBJECT by name") {
    checkInAllModes(
      Seq(
        "TRY_CAST(o AS OBJECT<b INT, a INT>)" -> Row(1, null),
        "TRY_CAST(s AS OBJECT<b INT, a INT>)" -> Row(1, null),
        "TRY_CAST(o AS STRUCT<b: INT, a: INT>)" -> Row(null, 1),
        "TRY_CAST(o AS OBJECT<B INT, A STRING>)" -> Row(1, "x"),
        "TRY_CAST(array(s) AS ARRAY<OBJECT<b INT, a INT>>)" -> Seq(Row(1, null)),
        "TRY_CAST(object('p', s, 'q', 'y') AS OBJECT<q INT, p OBJECT<b INT, a INT>>)" ->
          Row(null, Row(1, null)),
        "TRY_CAST(object('a', id, 'b', id + 1000) AS OBJECT<b TINYINT, a TINYINT NOT NULL>)" ->
          Row(null, 1.toByte),
        "TRY_CAST(object('a', id + 1000, 'b', id) AS OBJECT<b TINYINT, a TINYINT NOT NULL>)" ->
          null),
      "(SELECT id, named_struct('a', 'x', 'b', id) AS s, object('a', 'x', 'b', id) AS o " +
        "FROM range(1, 2))")

    // The optimizer reads the second branch, whose fields have other names.
    checkAnswer(
      sql("SELECT TRY_CAST(s AS OBJECT<b INT, a INT>) FROM (" +
        "SELECT named_struct('a', 'x', 'b', string(id)) AS s FROM range(1) UNION ALL " +
        "SELECT named_struct('b', 'y', 'a', string(id + 1)) AS s FROM range(1))"),
      Seq(Row(Row(0, null)), Row(Row(1, null))))

    val df = sql("SELECT named_struct('a', 'x', 'b', '2') AS s, object('a', 'x', 'b', '2') AS o")
    checkAnswer(
      df.select(
        col("s").try_cast("OBJECT<b INT, a INT>"),
        col("o").try_cast("OBJECT<b INT, a INT>"),
        col("o").try_cast("STRUCT<b: INT, a: INT>")),
      Row(Row(2, null), Row(2, null), Row(null, 2)))
  }

  test("SPARK-62171: TRY_CAST of OBJECT values in aggregates") {
    Seq("object", "named_struct").foreach { value =>
      val cast = s"TRY_CAST($value('a', IF(id < 2, 'x', '1'), 'b', id % 2) " +
        "AS OBJECT<b INT, a INT>)"
      checkAnswer(
        sql(s"SELECT $cast, count(*) FROM range(4) GROUP BY $cast"),
        Seq(Row(Row(0, null), 1), Row(Row(1, null), 1), Row(Row(0, 1), 1), Row(Row(1, 1), 1)))
      val notNull = s"TRY_CAST($value('a', id * 1000) AS OBJECT<a TINYINT NOT NULL>)"
      val nullable = s"TRY_CAST($value('a', id * 1000) AS OBJECT<a TINYINT>)"
      checkAnswer(
        sql(s"SELECT count(DISTINCT $notNull), count(DISTINCT $nullable) FROM range(4)"),
        Row(1, 2))
    }
  }

  test("SPARK-62171: TRY_CAST keeps its case sensitivity in both analyzers and in stored code") {
    val casts = Seq("object", "named_struct").map(value =>
      s"TRY_CAST($value('A', 'x', 'b', string(id)) AS OBJECT<b INT, a INT>)")
    casts.foreach { cast =>
      Seq(true, false).foreach { singlePass =>
        // `checkAnswer` does not work with the single-pass analyzer, so it only analyzes the query.
        def analyze(caseSensitive: Boolean): DataFrame = withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
            SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
          sql(s"SELECT $cast AS o FROM range(1)")
        }
        checkAnswer(analyze(caseSensitive = false), Row(Row(0, null)))
        val e = intercept[AnalysisException](analyze(caseSensitive = true))
        assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
      }
      withView("v") {
        withTempView("tv") {
          withUserDefinedFunction("f" -> false) {
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
              sql(s"CREATE VIEW v AS SELECT $cast AS o FROM range(1)")
              sql(s"CREATE TEMPORARY VIEW tv AS SELECT $cast AS o FROM range(1)")
              sql(s"CREATE FUNCTION f(id BIGINT) RETURNS INT RETURN $cast.b")
            }
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
              Seq("v", "tv").foreach(view => checkAnswer(spark.table(view), Row(Row(0, null))))
              checkAnswer(sql("SELECT f(id) FROM range(1)"), Row(0))
            }
          }
        }
      }
    }
  }

  test("SPARK-62171: constraints, generated columns and defaults with TRY_CAST") {
    withTable("testcat.t") {
      sql(
        """CREATE TABLE testcat.t (
          |  o OBJECT<a STRING, b STRING>,
          |  g OBJECT<b INT, a INT> GENERATED ALWAYS AS (TRY_CAST(o AS OBJECT<b INT, a INT>)),
          |  h STRUCT<x: INT, y: INT> GENERATED ALWAYS AS (TRY_CAST(o AS STRUCT<x: INT, y: INT>)),
          |  d OBJECT<b INT, a INT>
          |    DEFAULT TRY_CAST(named_struct('a', 'x', 'b', '4') AS OBJECT<b INT, a INT>),
          |  CONSTRAINT c CHECK (TRY_CAST(o AS OBJECT<b INT, a INT>).b IS NOT NULL))
          |""".stripMargin)
      sql("INSERT INTO testcat.t (o) VALUES (object('a', 'x', 'b', '2'))")
      checkAnswer(
        spark.table("testcat.t"), Row(Row("x", "2"), Row(2, null), Row(null, 2), Row(4, null)))
      val e = intercept[SparkRuntimeException](
        sql("INSERT INTO testcat.t (o) SELECT object('a', '1', 'b', 'x')").collect())
      assert(e.getCondition === "CHECK_CONSTRAINT_VIOLATION")
    }
  }

  test("SPARK-62171: TRY_CAST to an OBJECT needs the OBJECT type to be enabled") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val e = intercept[SparkException](
        sql("SELECT TRY_CAST(named_struct('a', 1) AS OBJECT<a INT>)"))
      assert(e.getCondition === "FEATURE_NOT_ENABLED")
    }
  }

  test("SPARK-62171: errors suggest a cast that works") {
    def assertSuggests(function: Option[String], query: String): Unit = withClue(s"$query: ") {
      val e = intercept[AnalysisException](sql(query).collect())
      val condition =
        if (function.isDefined) "CAST_WITH_FUNC_SUGGESTION" else "CAST_WITHOUT_SUGGESTION"
      assert(e.getCondition === s"DATATYPE_MISMATCH.$condition")
      assert(e.getMessageParameters.get("functionNames") === function.map(f => s"`$f`").orNull)
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      // Only ANSI mode rejects INT to BINARY, and TRY_CAST accepts it in a STRUCT or OBJECT.
      castsOfBothKinds("CAST(%v('a', 1) AS %t<a BINARY>)").foreach { cast =>
        assertSuggests(Some("try_cast"), s"SELECT $cast")
        sql(s"SELECT TRY_$cast").collect()
      }
      assertSuggests(None, "SELECT CAST(object('a', 1) AS OBJECT<b BINARY>)")
      withSessionVariable("x") {
        sql("DECLARE x OBJECT<b INT, a INT>")
        // An explicit CAST reorders the attributes and converts a STRUCT.
        assertSuggests(Some("cast"), "SET VAR x = object('a', 1, 'b', 2)")
        assertSuggests(Some("cast"), "SET VAR x = named_struct('b', 1, 'a', 2)")
        // It does not help with other names or types.
        assertSuggests(None, "SET VAR x = object('b', 1, 'c', 2)")
        assertSuggests(None, "SET VAR x = object('a', 1, 'b', array(2))")
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          assertSuggests(None, "SET VAR x = object('A', 1, 'b', 2)")
        }
      }
    }

    // The suggestion for an assignment depends on the CAST that is valid in the current mode.
    def suggestion(dataType: String, value: String, ansi: Boolean): Option[String] =
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        // An assignment checks NOT NULL for each value, so the error has the type without it.
        val nullableType = dataType.replace(" NOT NULL", "")
        def isValid(cast: String): Boolean =
          try {
            sql(s"SELECT $cast($value AS $nullableType)").collect()
            true
          } catch {
            case _: AnalysisException => false
          }
        val function = Seq("cast", "try_cast").find(isValid)
        withClue(s"ANSI $ansi, variable: ") {
          withSessionVariable("x") {
            sql(s"DECLARE x $dataType")
            assertSuggests(function, s"SET VAR x = $value")
            function.foreach(f => sql(s"SET VAR x = $f($value AS $nullableType)"))
          }
        }
        withClue(s"ANSI $ansi, result of a SQL function: ") {
          assertSuggests(function,
            s"CREATE OR REPLACE TEMPORARY FUNCTION f() RETURNS $dataType RETURN $value")
        }
        withClue(s"ANSI $ansi, LEGACY insert: ") {
          withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> "LEGACY") {
            withTable("legacy_t") {
              sql(s"CREATE TABLE legacy_t (o $dataType) " +
                s"USING ${classOf[SimpleInsertSource].getName}")
              assertSuggests(function, s"INSERT INTO legacy_t SELECT $value")
            }
          }
        }
        function
      }
    Seq(
      ("OBJECT<b INT, a INT>", "object('a', 1, 'b', 2)", Some("cast"), Some("cast")),
      ("OBJECT<a INT NOT NULL, b INT NOT NULL>", "object('b', '1', 'a', '2')",
        Some("cast"), Some("cast")),
      ("OBJECT<a BOOLEAN>", "named_struct('a', DATE'2020-01-01')",
        Some("try_cast"), Some("cast")),
      ("OBJECT<b BINARY, a INT>", "object('a', 1, 'b', 2)", Some("try_cast"), Some("cast"))
    ).foreach { case (dataType, value, withAnsi, withoutAnsi) =>
      assert(suggestion(dataType, value, ansi = true) === withAnsi, s"$value to $dataType")
      assert(suggestion(dataType, value, ansi = false) === withoutAnsi, s"$value to $dataType")
    }
  }

  test("SPARK-62172: ADD FIELDS adds attributes that are NULL to an OBJECT") {
    // Each value with its result, for a STRUCT and an OBJECT `v`.
    val values = Seq(
      "CAST(v AS OBJECT<x INT, b INT, y STRING, a BIGINT> ADD FIELDS)" -> Row(null, 2, null, 1L),
      "TRY_CAST(v AS OBJECT<x INT, b INT, y STRING, a BIGINT> ADD FIELDS)" ->
        Row(null, 2, null, 1L),
      "CAST(v AS OBJECT<B INT, A INT> ADD FIELDS)" -> Row(2, 1),
      "CAST(v AS OBJECT<a INT, b INT, x INT> ADD FIELDS).b" -> 2,
      "CAST(v AS OBJECT<a INT, b INT, x INT> ADD FIELDS).x" -> null,
      "CAST(IF(id = 1, NULL, v) AS OBJECT<a INT, b INT, x INT> ADD FIELDS)" -> null,
      "CAST(NULL AS OBJECT<a INT> ADD FIELDS)" -> null,
      "CAST(object() AS OBJECT<a INT, b STRUCT<c: INT>> ADD FIELDS)" -> Row(null, null),
      // The new attributes themselves have no values that could violate NOT NULL.
      "CAST(v AS OBJECT<o OBJECT<c INT NOT NULL>, a INT NOT NULL, b STRING> ADD FIELDS)" ->
        Row(null, 1, "2"),
      // Every OBJECT in the target can get new attributes.
      "CAST(object('v', v) AS OBJECT<v OBJECT<x INT, b INT, a INT>, y INT> ADD FIELDS)" ->
        Row(Row(null, 2, 1), null),
      "CAST(object('l', array(v, NULL)) AS OBJECT<l ARRAY<OBJECT<b INT, x INT, a INT>>> " +
        "ADD FIELDS)" -> Row(Seq(Row(2, null, 1), null)),
      "CAST(object('m', map('k', v)) AS OBJECT<m MAP<STRING, OBJECT<b INT, x INT, a INT>>> " +
        "ADD FIELDS)" -> Row(Map("k" -> Row(2, null, 1))),
      "map_entries(CAST(object('m', map(v, 1)) " +
        "AS OBJECT<m MAP<OBJECT<b INT, x INT, a INT>, INT>> ADD FIELDS).m)" ->
        Seq(Row(Row(2, null, 1), 1)),
      "CAST(object('s', named_struct('f', v)) " +
        "AS OBJECT<s STRUCT<g: OBJECT<b INT, x INT, a INT>>> ADD FIELDS)" ->
        Row(Row(Row(2, null, 1))),
      "CAST(CAST(v AS OBJECT<a INT, b INT, x INT> ADD FIELDS) " +
        "AS OBJECT<x INT, y INT, a INT, b INT> ADD FIELDS)" -> Row(null, null, 1, 2))
    Seq("named_struct", "object").foreach { value =>
      checkInAllModes(
        values, s"(SELECT id, $value('a', CAST(id AS INT), 'b', string(id + 1)) AS v " +
          "FROM range(1, 2))")
    }
    checkInAllModes(
      Seq(
        "TRY_CAST(object('a', 'x', 'b', '2') AS OBJECT<c INT, b INT, a INT> ADD FIELDS)" ->
          Row(null, 2, null),
        "TRY_CAST(object('a', id + 1000) AS OBJECT<b INT, a TINYINT NOT NULL> ADD FIELDS)" -> null),
      "range(1)")
    // The TRY_CAST can only be NULL if the conversion of `a` can fail.
    Seq("BIGINT" -> false, "TINYINT" -> true).foreach { case (dt, nullable) =>
      val df = sql(s"SELECT TRY_CAST(object('a', id) AS OBJECT<b INT, a $dt NOT NULL> " +
        "ADD FIELDS) FROM range(1)")
      assert(df.schema.head.nullable === nullable, dt)
    }
  }

  test("SPARK-62172: ADD FIELDS keeps every attribute and needs nullable new ones") {
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi, SQLConf.CASE_SENSITIVE.key -> "false") {
        Seq(
          "CAST(object('a', 1, 'b', 2) AS OBJECT<a INT> ADD FIELDS)",
          "CAST(object('a', 1, 'b', 2) AS OBJECT<a INT, c INT> ADD FIELDS)",
          "CAST(object('a', 1, 'b', 2) AS OBJECT<a INT, c INT, d INT> ADD FIELDS)",
          "CAST(named_struct('a', 1, 'b', 2) AS OBJECT<a INT, c INT, d INT> ADD FIELDS)",
          "CAST(struct(1, 2) AS OBJECT<a INT, b INT, c INT> ADD FIELDS)",
          "CAST(named_struct('a', 1, 'a', 2) AS OBJECT<a INT, b INT, c INT> ADD FIELDS)",
          "CAST(named_struct('a', 1, 'A', 2) AS OBJECT<a INT, b INT, c INT> ADD FIELDS)",
          "CAST(object('a', 1, 'b', 2) AS OBJECT<a INT, c INT NOT NULL> ADD FIELDS)",
          "CAST(object('a', nullif(1, 2)) AS OBJECT<a INT NOT NULL, b INT> ADD FIELDS)",
          // Without the modifier, the cast fails because the source has no attribute `b`,
          // not because `b` is NOT NULL.
          "CAST(object('a', 1) AS OBJECT<a INT, b INT NOT NULL>)",
          "CAST(object('a', array(1)) AS OBJECT<a INT, b INT> ADD FIELDS)",
          "CAST(object('s', named_struct('a', 1)) AS OBJECT<s STRUCT<a: INT, b: INT>> ADD FIELDS)",
          "CAST(parse_json('{}') AS OBJECT<a INT> ADD FIELDS)",
          "CAST(1 AS OBJECT<a INT> ADD FIELDS)").foreach { cast =>
          assertCastFails(s"SELECT $cast")
          assertCastFails(s"SELECT TRY_$cast")
        }
      }
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      // As without the modifier, the error suggests a TRY_CAST if that works.
      val cast = "CAST(object('a', 1) AS OBJECT<a BINARY, b INT> ADD FIELDS)"
      val e = intercept[AnalysisException](sql(s"SELECT $cast"))
      assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION")
      assert(e.getMessageParameters.get("functionNames") === "`try_cast`")
      sql(s"SELECT TRY_$cast").collect()
    }
  }

  test("SPARK-62172: the error for a new attribute that is NOT NULL names it") {
    val target = "OBJECT<a INT, b INT NOT NULL>"
    val casts = Seq(
      s"CAST(object('a', 1) AS $target ADD FIELDS)" -> "`b`",
      s"CAST(named_struct('a', 1) AS $target ADD FIELDS)" -> "`b`",
      s"CAST(object('n', object('a', 1)) AS OBJECT<n $target> ADD FIELDS)" -> "`n`.`b`",
      s"CAST(object('l', array(object('a', 1))) AS OBJECT<l ARRAY<$target>> ADD FIELDS)" ->
        "`l`.`element`.`b`",
      s"CAST(object('m', map(1, object('a', 1))) AS OBJECT<m MAP<INT, $target>> ADD FIELDS)" ->
        "`m`.`value`.`b`")
    for {
      (cast, attribute) <- casts
      prefix <- Seq("", "TRY_")
      ansi <- Seq("true", "false")
      singlePass <- Seq("true", "false")
    } withSQLConf(
        SQLConf.ANSI_ENABLED.key -> ansi,
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass) {
      val e = intercept[AnalysisException](sql(s"SELECT $prefix$cast"))
      assert(e.getCondition === "DATATYPE_MISMATCH.OBJECT_ADD_FIELD_NOT_NULLABLE", cast)
      assert(e.getMessageParameters.get("attributeName") === attribute, cast)
      assert(e.getMessage.contains(s"Remove NOT NULL from $attribute."), cast)
    }
  }

  test("SPARK-62172: only a user CAST with ADD FIELDS adds attributes") {
    checkNeedsUserCast(
      "object('a', 1)", "OBJECT<b INT, a INT>", Row(null, 1), modifier = " ADD FIELDS")
    checkNeedsUserCast(
      "named_struct('a', 1)", "OBJECT<b INT, a INT>", Row(null, 1), modifier = " ADD FIELDS")
  }

  test("SPARK-62172: a CAST with ADD FIELDS is not equal to other casts") {
    val o = "object('a', id % 2)"
    val adding = s"CAST($o AS OBJECT<b INT, a BIGINT> ADD FIELDS)"
    checkAnswer(
      sql(s"SELECT $adding, count(*) FROM range(4) GROUP BY $adding"),
      Seq(Row(Row(null, 0L), 2L), Row(Row(null, 1L), 2L)))
    checkAnswer(sql(s"SELECT count(DISTINCT $adding), sum(DISTINCT id) FROM range(4)"), Row(2, 6))
    val e = intercept[AnalysisException](sql(
      s"""SELECT CAST($o AS OBJECT<a INT>), count(*) FROM range(4)
         |GROUP BY CAST($o AS OBJECT<a INT> ADD FIELDS)""".stripMargin))
    assert(e.getCondition === "MISSING_AGGREGATION")
    val name = "CAST(object(a, id) AS OBJECT<b: INT, a: INT> ADD FIELDS)"
    assert(sql("SELECT CAST(object('a', id) AS OBJECT<b INT, a INT> ADD FIELDS) FROM range(1)")
      .columns === Array(name))
  }

  test("SPARK-62172: ADD FIELDS reads a UNION of STRUCTs with other field names") {
    def query(filter: String): DataFrame = sql(
      s"""SELECT CAST(s AS OBJECT<b BIGINT, x INT, a BIGINT> ADD FIELDS) FROM (
         |  SELECT named_struct('a', id, 'b', id + 1) AS s FROM range(1) WHERE $filter
         |  UNION ALL SELECT named_struct('b', id + 10, 'x', id + 20) FROM range(1))
         |""".stripMargin)
    checkAnswer(query("true"), Seq(Row(Row(1, null, 0)), Row(Row(20, null, 10))))
    checkAnswer(query("false"), Row(Row(20, null, 10)))
  }

  test("SPARK-62172: ADD FIELDS to an OBJECT whose generated code is split") {
    val names = (0 until 150).map(i => s"c$i")
    // Every third attribute is new.
    val value = names.zipWithIndex.collect { case (n, i) if i % 3 != 0 => s"'$n', id + $i" }
      .mkString("object(", ", ", ")")
    val target = names.reverse.map(n => s"$n STRING").mkString("OBJECT<", ", ", ">")
    def expected(id: Int): Row = Row(Row.fromSeq(
      names.indices.reverse.map(i => if (i % 3 == 0) null else (id + i).toString)))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { mode =>
      withSQLConf(
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
          SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "1000",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString) {
        checkAnswer(
          sql(s"SELECT CAST($value AS $target ADD FIELDS) FROM range(2)"),
          Seq(expected(0), expected(1)))
      }
    }
  }

  test("SPARK-62172: ADD FIELDS keeps its case sensitivity in both analyzers and in stored code") {
    val casts = for (value <- Seq("object", "named_struct"); prefix <- Seq("", "TRY_")) yield {
      s"${prefix}CAST($value('A', id) AS OBJECT<b INT, a INT> ADD FIELDS)"
    }
    casts.foreach { cast =>
      Seq(true, false).foreach { singlePass =>
        // `checkAnswer` does not work with the single-pass analyzer, so it only analyzes the query.
        def analyze(caseSensitive: Boolean): DataFrame = withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
            SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
          sql(s"SELECT $cast AS o FROM range(1)")
        }
        checkAnswer(analyze(caseSensitive = false), Row(Row(null, 0)))
        val e = intercept[AnalysisException](analyze(caseSensitive = true))
        assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
      }
      withView("v") {
        withTempView("tv") {
          withUserDefinedFunction("f" -> false) {
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
              sql(s"CREATE VIEW v AS SELECT $cast AS o FROM range(1)")
              sql(s"CREATE TEMPORARY VIEW tv AS SELECT $cast AS o FROM range(1)")
              sql(s"CREATE FUNCTION f(id BIGINT) RETURNS OBJECT<b INT, a INT> RETURN $cast")
            }
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
              Seq("v", "tv").foreach(view => checkAnswer(spark.table(view), Row(Row(null, 0))))
              checkAnswer(sql("SELECT f(id) FROM range(1)"), Row(Row(null, 0)))
            }
          }
        }
      }
    }
    // `a` is a new attribute next to `A`, also if the view is read under the other setting.
    withTempView("tv") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        sql("CREATE TEMPORARY VIEW tv AS " +
          "SELECT CAST(object('A', id) AS OBJECT<a INT, A INT> ADD FIELDS) AS o FROM range(1)")
      }
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        checkAnswer(spark.table("tv"), Row(Row(null, 0)))
      }
    }
  }

  test("SPARK-62172: constraints, generated columns and defaults with ADD FIELDS") {
    withTable("testcat.t") {
      sql(
        """CREATE TABLE testcat.t (
          |  o OBJECT<a INT>,
          |  g OBJECT<b INT, a INT>
          |    GENERATED ALWAYS AS (CAST(o AS OBJECT<b INT, a INT> ADD FIELDS)),
          |  d OBJECT<b INT, a INT>
          |    DEFAULT TRY_CAST(named_struct('a', '4') AS OBJECT<b INT, a INT> ADD FIELDS),
          |  CONSTRAINT c CHECK (
          |    to_json(CAST(o AS OBJECT<b INT, a INT> ADD FIELDS)) = '{"a":1}'))
          |""".stripMargin)
      sql("INSERT INTO testcat.t (o) VALUES (object('a', 1))")
      checkAnswer(spark.table("testcat.t"), Row(Row(1), Row(null, 1), Row(null, 4)))
      val e = intercept[SparkRuntimeException](
        sql("INSERT INTO testcat.t (o) SELECT object('a', 2)").collect())
      assert(e.getCondition === "CHECK_CONSTRAINT_VIOLATION")
    }
  }

  test("SPARK-62172: collations in a CAST with ADD FIELDS") {
    withView("v") {
      // The default collation rebuilds the CAST with another type.
      sql(
        """CREATE VIEW v DEFAULT COLLATION UTF8_LCASE AS SELECT
          |  CAST(named_struct('a', 1, 'b', 'x') AS OBJECT<c STRING, b STRING, a INT> ADD FIELDS)
          |  AS o""".stripMargin)
      checkAnswer(
        sql("SELECT o.b = 'X', o.c, typeof(o) FROM v"),
        Row(true, null,
          "object<c:string collate UTF8_LCASE,b:string collate UTF8_LCASE,a:int>"))
    }
  }

  test("SPARK-62172: ADD FIELDS needs an OBJECT type, which must be enabled") {
    Seq("STRUCT<a: INT, b: INT>", "ARRAY<OBJECT<a INT, b INT>>", "STRING").foreach { target =>
      val e = intercept[ParseException](sql(s"SELECT CAST(object('a', 1) AS $target ADD FIELDS)"))
      assert(e.getCondition === "INVALID_SQL_SYNTAX.CAST_MODIFIER_WITHOUT_OBJECT")
    }
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val e = intercept[SparkException](
        sql("SELECT CAST(named_struct('a', 1) AS OBJECT<a INT, b INT> ADD FIELDS)"))
      assert(e.getCondition === "FEATURE_NOT_ENABLED")
    }
  }

  test("SPARK-62173: RENAME FIELDS matches the attributes of an OBJECT by position") {
    // Each value with its result, for a STRUCT and an OBJECT `v`.
    val values = Seq(
      "CAST(v AS OBJECT<x STRING, y INT> RENAME FIELDS)" -> Row("1", 2),
      "CAST(v AS OBJECT<b STRING, a INT> RENAME FIELDS)" -> Row("1", 2),
      "TRY_CAST(v AS OBJECT<b STRING, a INT> RENAME FIELDS)" -> Row("1", 2),
      "CAST(v AS OBJECT<b BIGINT, a INT> RENAME FIELDS).b" -> 1L,
      "CAST(v AS OBJECT<b BIGINT, a INT> RENAME FIELDS).a" -> 2,
      "typeof(CAST(v AS OBJECT<b BIGINT, x INT> RENAME FIELDS))" -> "object<b:bigint,x:int>",
      "CAST(IF(id = 1, NULL, v) AS OBJECT<b INT, a INT> RENAME FIELDS)" -> null,
      "CAST(NULL AS OBJECT<a INT> RENAME FIELDS)" -> null,
      "CAST(object() AS OBJECT<> RENAME FIELDS)" -> Row(),
      // Only the attribute that gets the value must be able to hold a NULL.
      "CAST(object('a', id, 'b', nullif(id, 1)) AS OBJECT<b INT NOT NULL, a INT> RENAME FIELDS)" ->
        Row(1, null),
      // The attributes are matched by position at each level.
      "CAST(object('v', v) AS OBJECT<w OBJECT<b INT, c INT>> RENAME FIELDS)" -> Row(Row(1, 2)),
      "CAST(object('v', v) AS OBJECT<w OBJECT<a INT, b INT>> RENAME FIELDS)" -> Row(Row(1, 2)),
      "CAST(object('v', v) AS OBJECT<w STRUCT<b: INT, a: INT>> RENAME FIELDS)" -> Row(Row(1, 2)),
      "CAST(object('v', v) AS OBJECT<w STRUCT<c: INT, c: INT>> RENAME FIELDS)" -> Row(Row(1, 2)),
      "CAST(object('l', array(v, NULL)) AS OBJECT<k ARRAY<OBJECT<b INT, c INT>>> RENAME FIELDS)" ->
        Row(Seq(Row(1, 2), null)),
      "CAST(object('m', map('k', v)) AS OBJECT<n MAP<STRING, OBJECT<b INT, c INT>>> " +
        "RENAME FIELDS)" -> Row(Map("k" -> Row(1, 2))),
      "map_entries(CAST(object('m', map(v, 1)) " +
        "AS OBJECT<n MAP<OBJECT<b INT, c INT>, INT>> RENAME FIELDS).n)" -> Seq(Row(Row(1, 2), 1)),
      "CAST(object('s', named_struct('f', v)) " +
        "AS OBJECT<t STRUCT<g: OBJECT<b INT, c INT>>> RENAME FIELDS)" -> Row(Row(Row(1, 2))),
      // One modifier after the other renames and adds attributes.
      "CAST(CAST(v AS OBJECT<b INT, a INT> RENAME FIELDS) AS OBJECT<a INT, x INT, b INT> " +
        "ADD FIELDS)" -> Row(2, null, 1))
    Seq("named_struct", "object").foreach { value =>
      checkInAllModes(
        values, s"(SELECT id, $value('a', CAST(id AS INT), 'b', string(id + 1)) AS v " +
          "FROM range(1, 2))")
    }
    // The names in a STRUCT can also repeat.
    checkInAllModes(
      Seq(
        "CAST(struct(id, 'x') AS OBJECT<a INT, b STRING> RENAME FIELDS)" -> Row(0, "x"),
        "CAST(named_struct('a', id, 'a', 'x') AS OBJECT<b INT, a STRING> RENAME FIELDS)" ->
          Row(0, "x"),
        "TRY_CAST(object('a', 'x', 'b', '2') AS OBJECT<b INT, a INT> RENAME FIELDS)" ->
          Row(null, 2),
        "TRY_CAST(object('a', id + 1000, 'b', 1) AS OBJECT<b TINYINT NOT NULL, a INT> " +
          "RENAME FIELDS)" -> null),
      "range(1)")
  }

  test("SPARK-62173: RENAME FIELDS reports a failed attribute by the ANSI mode") {
    val query = "SELECT CAST(object('a', IF(id = 0, 'x', '1'), 'b', 'y') " +
      "AS OBJECT<b INT, a STRING> RENAME FIELDS) FROM range(2)"
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val e = intercept[SparkNumberFormatException](sql(query).collect())
      assert(e.getCondition === "CAST_INVALID_INPUT")
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkAnswer(sql(query), Seq(Row(Row(null, "y")), Row(Row(1, "y"))))
    }
  }

  test("SPARK-62173: RENAME FIELDS needs the same number of attributes and valid conversions") {
    def quoted(text: String): String = "\"" + text + "\""
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        Seq(
          ("CAST(object('a', 1, 'b', 2) AS OBJECT<x: INT> RENAME FIELDS)",
            "OBJECT<a: INT NOT NULL, b: INT NOT NULL>", "OBJECT<x: INT>", 2, 1),
          ("CAST(named_struct('a', 1) AS OBJECT<a: INT, b: INT> RENAME FIELDS)",
            "STRUCT<a: INT NOT NULL>", "OBJECT<a: INT, b: INT>", 1, 2),
          ("CAST(object('l', array(object('a', 1))) AS OBJECT<l: ARRAY<OBJECT<a: INT, b: INT>>> " +
            "RENAME FIELDS)", "OBJECT<a: INT NOT NULL>", "OBJECT<a: INT, b: INT>", 1, 2)
        ).foreach { case (cast, from, to, fromNum, toNum) =>
          Seq(cast, s"TRY_$cast").foreach { text =>
            checkError(
              exception = intercept[AnalysisException](sql(s"SELECT $text")),
              condition = "DATATYPE_MISMATCH.OBJECT_RENAME_DEGREE_MISMATCH",
              parameters = Map(
                "sqlExpr" -> quoted(text.replaceAll("'(\\w)'", "$1")),
                "srcType" -> quoted(from),
                "targetType" -> quoted(to),
                "srcNum" -> fromNum.toString,
                "targetNum" -> toNum.toString),
              context = ExpectedContext(text, 7, 6 + text.length))
          }
        }
        Seq(
          "CAST(object('a', array(1)) AS OBJECT<b INT> RENAME FIELDS)",
          "CAST(object('a', nullif(1, 2)) AS OBJECT<b INT NOT NULL> RENAME FIELDS)",
          "CAST(object('s', named_struct('a', 1)) AS OBJECT<s STRUCT<a: INT, b: INT>> " +
            "RENAME FIELDS)",
          "CAST(parse_json('{}') AS OBJECT<a INT> RENAME FIELDS)",
          "CAST(1 AS OBJECT<a INT> RENAME FIELDS)").foreach { cast =>
          assertCastFails(s"SELECT $cast")
          assertCastFails(s"SELECT TRY_$cast")
        }
      }
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      // As without the modifier, the error suggests a TRY_CAST if that works.
      val cast = "CAST(object('a', 1, 'b', 2) AS OBJECT<b BINARY, x INT> RENAME FIELDS)"
      val e = intercept[AnalysisException](sql(s"SELECT $cast"))
      assert(e.getCondition === "DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION")
      assert(e.getMessageParameters.get("functionNames") === "`try_cast`")
      sql(s"SELECT TRY_$cast").collect()
    }
  }

  test("SPARK-62173: RENAME FIELDS rejects a nested OBJECT with the names in another order") {
    // The source, the target with a nested type, the path of this type, and the result if the
    // nested attributes are renamed in their order and then reordered by name.
    val casts = Seq(
      ("object('k', 7, 'l', array(%s))", "OBJECT<key INT, l ARRAY<%s>>", "`l`.`element`",
        Row(7, Seq(Row(2.5D, 1.5D)))),
      ("named_struct('k', 7, 'o', %s)", "OBJECT<key INT, p %s>", "`p`", Row(7, Row(2.5D, 1.5D))),
      ("object('m', map('x', %s))", "OBJECT<n MAP<STRING, %s>>", "`n`.`value`",
        Row(Map("x" -> Row(2.5D, 1.5D)))),
      ("object('m', map(%s, 1))", "OBJECT<n MAP<%s, INT>>", "`n`.`key`",
        Row(Map(Row(2.5D, 1.5D) -> 1))),
      ("object('s', named_struct('o', %s))", "OBJECT<t STRUCT<p: %s>>", "`t`.`p`",
        Row(Row(Row(2.5D, 1.5D)))),
      ("object('s', object('o', %s))", "OBJECT<t OBJECT<p %s>>", "`t`.`p`",
        Row(Row(Row(2.5D, 1.5D)))))
    for {
      (source, target, path, result) <- casts
      value <- Seq("object", "named_struct")
      cast <- Seq("CAST", "TRY_CAST")
      ansi <- Seq("true", "false")
      singlePass <- Seq(true, false)
    } withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
      val from = source.format(s"$value('lat', 1.5D, 'lon', 2.5D)")
      val reordered = target.format("OBJECT<lon DOUBLE, lat DOUBLE>")
      val query = s"SELECT $cast($from AS $reordered RENAME FIELDS)"
      val e = intercept[AnalysisException](analyze(query, singlePass))
      assert(e.getCondition === "DATATYPE_MISMATCH.OBJECT_RENAME_NESTED_REORDER", query)
      assert(e.getMessageParameters.get("objectPath") === path, query)
      val kind = if (value == "object") "OBJECT" else "STRUCT"
      assert(e.getMessageParameters.get("srcType") ===
        "\"" + kind + "<lat: DOUBLE NOT NULL, lon: DOUBLE NOT NULL>\"")
      assert(e.getMessageParameters.get("targetType") === "\"OBJECT<lon: DOUBLE, lat: DOUBLE>\"")

      // The error suggests this.
      val sameOrder = target.format("OBJECT<lat DOUBLE, lon DOUBLE>")
      checkAnswer(
        analyze(s"SELECT $cast($cast($from AS $sameOrder RENAME FIELDS) AS $reordered)",
          singlePass),
        Row(result))
    }
  }

  test("SPARK-62173: the case sensitivity decides if the names of a nested OBJECT are the same") {
    val query = "SELECT CAST(object('o', object('a', id, 'b', id + 1)) " +
      "AS OBJECT<o OBJECT<B INT, A INT>> RENAME FIELDS) AS o FROM range(1)"
    val expected = Row(Row(Row(0, 1)))
    Seq(true, false).foreach { singlePass =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        checkAnswer(analyze(query, singlePass), expected)
      }
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        val e = intercept[AnalysisException](analyze(query, singlePass))
        assert(e.getCondition === "DATATYPE_MISMATCH.OBJECT_RENAME_NESTED_REORDER")
      }
    }
    // A stored cast keeps the setting under which it was created.
    withTempView("tv") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        sql(s"CREATE TEMPORARY VIEW tv AS $query")
      }
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        checkAnswer(spark.table("tv"), expected)
      }
    }
  }

  test("SPARK-62173: only a user CAST with RENAME FIELDS renames attributes") {
    Seq("object", "named_struct").foreach { value =>
      checkNeedsUserCast(
        s"$value('a', 1, 'b', 2)", "OBJECT<b INT, c INT>", Row(1, 2), modifier = " RENAME FIELDS")
    }
  }

  test("SPARK-62173: a CAST with RENAME FIELDS is not equal to other casts") {
    val target = "OBJECT<b BIGINT, a BIGINT>"
    // Both casts are valid, and only the modifier tells them apart.
    checkAnswer(
      sql(s"SELECT CAST(o AS $target), CAST(o AS $target RENAME FIELDS), CAST(o AS $target), " +
        s"CAST(o AS $target) = CAST(o AS $target RENAME FIELDS) " +
        "FROM (SELECT object('a', id, 'b', id + 1) AS o FROM range(1))"),
      Row(Row(1L, 0L), Row(0L, 1L), Row(1L, 0L), false))
    val o = "object('a', id % 2, 'b', 5L)"
    val renaming = s"CAST($o AS $target RENAME FIELDS)"
    checkAnswer(
      sql(s"SELECT $renaming, count(*) FROM range(4) GROUP BY $renaming"),
      Seq(Row(Row(0L, 5L), 2L), Row(Row(1L, 5L), 2L)))
    val e = intercept[AnalysisException](
      sql(s"SELECT CAST($o AS $target), count(*) FROM range(4) GROUP BY $renaming"))
    assert(e.getCondition === "MISSING_AGGREGATION")
    assert(sql("SELECT CAST(object('a', id) AS OBJECT<b INT> RENAME FIELDS) FROM range(1)")
      .columns === Array("CAST(object(a, id) AS OBJECT<b: INT> RENAME FIELDS)"))
    withTempView("t") {
      sql(s"CREATE TEMPORARY VIEW t AS SELECT $o AS o FROM range(1)")
      val byName = s"SELECT CAST(o AS $target) FROM t"
      sql(byName).cache()
      try {
        checkAnswer(sql(s"SELECT CAST(o AS $target RENAME FIELDS) FROM t"), Row(Row(0L, 5L)))
        checkAnswer(sql(byName), Row(Row(5L, 0L)))
      } finally {
        sql(byName).unpersist(blocking = true)
      }
    }
  }

  test("SPARK-62173: the optimizer keeps RENAME FIELDS") {
    val target = "OBJECT<b STRING, a BIGINT>"
    val rules = Seq(
      "ConstantFolding", "SimplifyCasts", "PushFoldableIntoBranches", "NullPropagation",
      "FoldablePropagation", "ConvertToLocalRelation", "CollapseProject", "PushDownPredicates",
      "PushProjectionThroughUnion", "InferFiltersFromConstraints", "SimplifyConditionals",
      "OptimizeIn", "UnwrapCastInBinaryComparison", "SimplifyExtractValueOps",
      "RemoveNoopOperators").map("org.apache.spark.sql.catalyst.optimizer." + _).mkString(",")
    Seq(
      s"SELECT CAST(object('a', 1, 'b', '2') AS $target RENAME FIELDS) AS o" ->
        Seq(Row(Row("1", 2L))),
      s"SELECT CAST(IF(id = 0, object('a', 1, 'b', '2'), object('a', 3, 'b', '4')) " +
        s"AS $target RENAME FIELDS) FROM range(2)" -> Seq(Row(Row("1", 2L)), Row(Row("3", 4L))),
      s"SELECT o.b FROM (SELECT CAST(object('a', id, 'b', string(id + 1)) " +
        s"AS $target RENAME FIELDS) AS o FROM range(3)) WHERE o.a = 2" -> Seq(Row("1")),
      s"SELECT CAST(o AS $target RENAME FIELDS) FROM (SELECT object('a', id, 'b', '5') AS o " +
        "FROM range(1) UNION ALL SELECT object('a', id + 1, 'b', '6') FROM range(1))" ->
        Seq(Row(Row("0", 5L)), Row(Row("1", 6L))),
      // The same names in the same order, so only the other casts change the value.
      "SELECT CAST(CAST(CAST(o AS OBJECT<a BIGINT, b BIGINT> RENAME FIELDS) " +
        "AS OBJECT<b BIGINT, a BIGINT> RENAME FIELDS) AS OBJECT<a BIGINT, b BIGINT>) " +
        "FROM (SELECT object('a', id, 'b', id + 1) AS o FROM range(1))" -> Seq(Row(Row(1L, 0L))),
      s"SELECT l.id FROM range(3) l JOIN range(3) r ON l.id = r.id AND " +
        s"CAST(object('a', l.id, 'b', '7') AS $target RENAME FIELDS) = object('b', '2', 'a', 7L)" ->
        Seq(Row(2L)),
      s"SELECT id FROM range(3) WHERE CAST(object('a', id, 'b', '7') AS $target RENAME FIELDS).b " +
        "IN ('1', '2')" -> Seq(Row(1L), Row(2L))
    ).foreach { case (query, expected) =>
      checkAnswer(sql(query), expected)
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> rules) {
        checkAnswer(sql(query), expected)
      }
    }
  }

  test("SPARK-62173: RENAME FIELDS decides on the time zone and on duplicate map keys") {
    // By name, neither cast converts a value.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { mode =>
        withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
          // The view keeps the time zone of its creation.
          withTempView("v") {
            withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
              sql(
                """CREATE TEMPORARY VIEW v AS SELECT unix_seconds(CAST(
                  |  object('a', '1970-01-01 00:00:00', 'b', timestamp_seconds(id))
                  |  AS OBJECT<b TIMESTAMP, a STRING> RENAME FIELDS).b) AS s
                  |FROM range(1)""".stripMargin)
            }
            withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
              checkAnswer(spark.table("v"), Row(28800L))
            }
          }
          def query(modifier: String): String =
            s"""SELECT map_entries(CAST(
               |  object('m', map(id + 0.2D, 1, id + 0.7D, 2), 'n', map(1, 3))
               |  AS OBJECT<n MAP<INT, INT>, m MAP<DOUBLE, INT>>$modifier).n)
               |FROM range(1)""".stripMargin
          withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
            checkAnswer(sql(query("")), Row(Seq(Row(1, 3))))
            val e = intercept[SparkRuntimeException](sql(query(" RENAME FIELDS")).collect())
            assert(e.getCondition === "DUPLICATED_MAP_KEY")
          }
          withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
            checkAnswer(sql(query(" RENAME FIELDS")), Row(Seq(Row(0, 2))))
          }
        }
      }
    }
  }

  test("SPARK-62173: RENAME FIELDS reads a UNION of STRUCTs with other field names") {
    def query(filter: String): DataFrame = sql(
      s"""SELECT CAST(s AS OBJECT<b BIGINT, a INT> RENAME FIELDS) FROM (
         |  SELECT named_struct('a', id, 'b', id + 1) AS s FROM range(1) WHERE $filter
         |  UNION ALL SELECT named_struct('b', id + 10, 'x', id + 20) FROM range(1))
         |""".stripMargin)
    checkAnswer(query("true"), Seq(Row(Row(0, 1)), Row(Row(10, 20))))
    checkAnswer(query("false"), Row(Row(10, 20)))
    // The names of the first branch count, also if those of the other one are in another order.
    def nestedQuery(filter: String): DataFrame = sql(
      s"""SELECT CAST(s AS OBJECT<x STRUCT<o: OBJECT<a BIGINT, b INT>>> RENAME FIELDS) FROM (
         |  SELECT struct(struct(named_struct('a', id, 'b', id + 1))) AS s
         |  FROM range(1) WHERE $filter
         |  UNION ALL SELECT struct(struct(named_struct('b', id + 10, 'a', id + 20))) FROM range(1))
         |""".stripMargin)
    checkAnswer(nestedQuery("true"), Seq(Row(Row(Row(Row(0, 1)))), Row(Row(Row(Row(10, 20))))))
    checkAnswer(nestedQuery("false"), Row(Row(Row(Row(10, 20)))))
    // The STRUCT is in an OBJECT whose names are only reordered. By name, it is paired with the
    // INT.
    val rules = Seq(PushProjectionThroughUnion, PropagateEmptyRelation).map(_.ruleName)
    for {
      excludedRules <- Seq("", rules.head, rules.mkString(","))
      (source, target, result) <- Seq[(String, String, Row => Any)](
        ("s", "OBJECT<x BIGINT, y BIGINT>", identity),
        ("array(s)", "ARRAY<OBJECT<x BIGINT, y BIGINT>>", Seq(_)),
        ("map('k', s)", "MAP<STRING, OBJECT<x BIGINT, y BIGINT>>", r => Map("k" -> r)))
    } withClue(s"excludedRules=$excludedRules, target=$target: ") {
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> excludedRules) {
        def objectQuery(filter: String): DataFrame = sql(
          s"""SELECT CAST(object('a', $source, 'b', 1) AS OBJECT<b $target, a INT> RENAME FIELDS)
             |FROM (
             |  SELECT named_struct('x', id, 'y', id + 1) AS s FROM range(1) WHERE $filter
             |  UNION ALL SELECT named_struct('y', id + 10, 'x', id + 20) FROM range(1))
             |""".stripMargin)
        val second = Row(Row(result(Row(10, 20)), 1))
        checkAnswer(objectQuery("true"), Seq(Row(Row(result(Row(0, 1)), 1)), second))
        checkAnswer(objectQuery("false"), second)
      }
    }
  }

  test("SPARK-62173: RENAME FIELDS to an OBJECT whose generated code is split") {
    val names = (0 until 150).map(i => s"c$i")
    val value = names.zipWithIndex.map { case (n, i) => s"'$n', id + $i" }
      .mkString("object(", ", ", ")")
    val target = names.reverse.map(n => s"$n STRING").mkString("OBJECT<", ", ", ">")
    def expected(id: Int): Row = Row(Row.fromSeq(names.indices.map(i => (id + i).toString)))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { mode =>
      withSQLConf(
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
          SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "1000",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString) {
        checkAnswer(
          sql(s"SELECT CAST($value AS $target RENAME FIELDS) FROM range(2)"),
          Seq(expected(0), expected(1)))
      }
    }
  }

  /**
   * Analyzes the query with the given analyzer. `checkAnswer` itself does not work with the
   * single-pass one. In tests, that one also runs by default, if it supports the query.
   */
  private def analyze(query: String, singlePass: Boolean): DataFrame = withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
    sql(query)
  }

  test("SPARK-62173: RENAME FIELDS in both analyzers and in stored code") {
    val casts = for (value <- Seq("object", "named_struct"); prefix <- Seq("", "TRY_")) yield {
      s"${prefix}CAST($value('a', id, 'b', id + 1) AS OBJECT<b INT, a INT> RENAME FIELDS)"
    }
    val expected = Row(Row(0, 1))
    casts.foreach { cast =>
      for (singlePass <- Seq(true, false); caseSensitive <- Seq(true, false)) {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString) {
          checkAnswer(analyze(s"SELECT $cast AS o FROM range(1)", singlePass), expected)
        }
      }
      Seq(true, false).foreach { storeAnalyzedPlan =>
        withSQLConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW.key -> storeAnalyzedPlan.toString) {
          withTempView("tv") {
            sql(s"CREATE TEMPORARY VIEW tv AS SELECT $cast AS o FROM range(1)")
            checkAnswer(spark.table("tv"), expected)
          }
        }
      }
      withView("v") {
        withUserDefinedFunction("f" -> false) {
          sql(s"CREATE VIEW v AS SELECT $cast AS o FROM range(1)")
          checkAnswer(spark.table("v"), expected)
          sql(s"CREATE FUNCTION f(id BIGINT) RETURNS OBJECT<b INT, a INT> RETURN $cast")
          checkAnswer(sql("SELECT f(id) FROM range(1)"), expected)
        }
      }
      withSessionVariable("x") {
        sql(s"DECLARE x OBJECT<b INT, a INT> DEFAULT ${cast.replace("id", "0")}")
        checkAnswer(sql("SELECT x"), expected)
        sql("SET VAR x = NULL")
        sql("SET VAR x = DEFAULT")
        checkAnswer(sql("SELECT x"), expected)
      }
    }
    // The names of the target can differ only in case, also if the view is read under the other
    // setting.
    val target = "OBJECT<A INT, a INT>"
    val query = s"SELECT CAST(object('a', id, 'b', id + 1) AS $target RENAME FIELDS) AS o " +
      "FROM range(1)"
    withTempView("tv") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        sql(s"CREATE TEMPORARY VIEW tv AS $query")
        checkAnswer(spark.table("tv"), expected)
      }
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        checkAnswer(spark.table("tv"), expected)
        val e = intercept[AnalysisException](sql(query))
        assert(e.getCondition === "OBJECT_DUPLICATE_ATTRIBUTE")
      }
    }
  }

  test("SPARK-62173: constraints, generated columns and defaults with RENAME FIELDS") {
    withTable("testcat.t") {
      sql(
        """CREATE TABLE testcat.t (
          |  o OBJECT<a INT, b INT>,
          |  g OBJECT<b INT, a INT>
          |    GENERATED ALWAYS AS (CAST(o AS OBJECT<b INT, a INT> RENAME FIELDS)),
          |  d OBJECT<b INT, a INT>
          |    DEFAULT TRY_CAST(named_struct('a', '4', 'b', 5)
          |      AS OBJECT<b INT, a INT> RENAME FIELDS),
          |  CONSTRAINT c CHECK (
          |    to_json(CAST(o AS OBJECT<b INT, a INT> RENAME FIELDS)) = '{"b":1,"a":2}'))
          |""".stripMargin)
      sql("INSERT INTO testcat.t (o) VALUES (object('a', 1, 'b', 2))")
      checkAnswer(spark.table("testcat.t"), Row(Row(1, 2), Row(1, 2), Row(4, 5)))
      val e = intercept[SparkRuntimeException](
        sql("INSERT INTO testcat.t (o) SELECT object('a', 2, 'b', 1)").collect())
      assert(e.getCondition === "CHECK_CONSTRAINT_VIOLATION")
    }
  }

  test("SPARK-62173: collations in a CAST with RENAME FIELDS") {
    withView("v") {
      // The default collation rebuilds the CAST with another type.
      sql(
        """CREATE VIEW v DEFAULT COLLATION UTF8_LCASE AS SELECT
          |  CAST(named_struct('a', 'x', 'b', 'y') AS OBJECT<b STRING, a STRING> RENAME FIELDS)
          |  AS o""".stripMargin)
      Seq(true, false).foreach { singlePass =>
        checkAnswer(
          analyze("SELECT o.b = 'X', o.a = 'Y', typeof(o) FROM v", singlePass),
          Row(true, true, "object<b:string collate UTF8_LCASE,a:string collate UTF8_LCASE>"))
      }
    }
  }

  test("SPARK-62173: RENAME FIELDS needs an OBJECT type, and excludes ADD FIELDS") {
    Seq("STRUCT<a: INT>", "ARRAY<OBJECT<a INT>>", "STRING").foreach { target =>
      val e = intercept[ParseException](
        sql(s"SELECT CAST(object('a', 1) AS $target RENAME FIELDS)"))
      assert(e.getCondition === "INVALID_SQL_SYNTAX.CAST_MODIFIER_WITHOUT_OBJECT")
    }
    Seq("ADD FIELDS RENAME FIELDS", "RENAME FIELDS ADD FIELDS").foreach { modifiers =>
      val e = intercept[ParseException](
        sql(s"SELECT CAST(object('a', 1) AS OBJECT<b INT> $modifiers)"))
      assert(e.getCondition === "PARSE_SYNTAX_ERROR")
    }
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val e = intercept[SparkException](
        sql("SELECT CAST(named_struct('a', 1) AS OBJECT<b INT> RENAME FIELDS)"))
      assert(e.getCondition === "FEATURE_NOT_ENABLED")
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
}
