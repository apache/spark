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
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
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
        query("ARRAY<OBJECT<a INT>>", v => s"array(object('a', $v))") -> Seq(Row(0)))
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
          "CAST(object('a', 1, 'b', 2) AS OBJECT<b INT, a INT>)",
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

  test("SPARK-62168: CAST between OBJECT types compares names by the case sensitivity setting") {
    def cast(name: String): String = s"CAST(object('$name', 1) AS OBJECT<a INT>)"
    val queries = Seq("SELECT %s AS o", "SELECT * FROM VALUES (%s) AS t(o)")
    for (query <- queries; caseSensitive <- Seq(true, false); singlePass <- Seq(true, false)) {
      // `checkAnswer` does not work with the single-pass analyzer, so it only analyzes the query.
      def analyze(name: String): DataFrame =
        withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString) {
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
    withView("v") {
      withTempView("tv") {
        withUserDefinedFunction("f" -> false) {
          val cast = "CAST(object('A', id) AS OBJECT<a INT>)"
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
            sql(s"CREATE VIEW v AS SELECT $cast AS o FROM range(2)")
            sql(s"CREATE TEMPORARY VIEW tv AS SELECT $cast AS o FROM range(2)")
            sql(s"CREATE FUNCTION f(id BIGINT) RETURNS INT RETURN $cast.a")
          }
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
            Seq("v", "tv").foreach { view =>
              checkAnswer(spark.table(view), Seq(Row(Row(0)), Row(Row(1))))
            }
            checkAnswer(sql("SELECT f(id) FROM range(2)"), Seq(Row(0), Row(1)))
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

  test("SPARK-62168: type coercion does not convert between OBJECT types") {
    val implicitErrors = Set("DATATYPE_MISMATCH.DATA_DIFF_TYPES", "INCOMPATIBLE_COLUMN_TYPE")
    val objectType: DataType => SqlObjectType = dt => SqlObjectType(Array(StructField("a", dt)))
    val df = sql("SELECT object('a', nullif(id, 0)) AS o FROM range(2)")
    assert(df.schema.head.dataType === objectType(LongType))
    Seq(
      "SELECT coalesce(object('a', 1), object('a', 1L))",
      "SELECT array(object('a', 1), object('a', 1L))",
      "SELECT object('a', 1) UNION ALL SELECT object('a', 1L)").foreach { query =>
      val e = intercept[AnalysisException](sql(query).collect())
      assert(implicitErrors.contains(e.getCondition), query)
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
