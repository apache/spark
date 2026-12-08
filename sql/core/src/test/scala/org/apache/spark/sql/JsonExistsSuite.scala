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

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.catalyst.expressions.{JsonExists, JsonExistsBehavior, Literal}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.BooleanType

/**
 * End-to-end tests for the SQL:2016 `JSON_EXISTS` predicate.
 */
class JsonExistsSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  private val doc =
    """{"id":7,"addr":{"city":"NYC"},"score":null,"tags":["x","y"]}"""

  test("plain call goes through routine resolution and can be shadowed via SET PATH") {
    // `json_exists` is now a registered built-in, so `withUserDefinedFunction`'s cleanup assertion
    // does not fit; drop the temporary routine explicitly instead.
    withSQLConf(
      SQLConf.PATH_ENABLED.key -> "true",
      SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second") {
      try {
        sql("CREATE TEMPORARY FUNCTION json_exists(a STRING, b STRING) RETURNS BOOLEAN " +
          "RETURN false")
        sql("SET PATH = system.session, system.builtin")
        // A plain call is an ordinary function call, so the temporary routine (returning false)
        // shadows the built-in predicate, which would return true for a present path.
        checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr.city')"), Row(false))
        checkAnswer(sql(s"SELECT json_exists(*, '$$.addr.city') FROM VALUES ('$doc') AS t(j)"),
          Row(false))
        // The clause-bearing form is not a function call, so it stays the built-in predicate.
        checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr.city' TRUE ON ERROR)"), Row(true))
        assert(sql(s"SELECT json_exists('$doc', '$$.addr.city' TRUE ON ERROR)")
          .queryExecution.analyzed.expressions.exists(_.exists(_.isInstanceOf[JsonExists])))
        // A constructor source is still a clause-free outer call, so the temporary routine shadows
        // it instead of letting the built-in predicate run.
        checkAnswer(sql(s"SELECT json_exists(json_array(1, 2, 3), '$$[0]')"), Row(false))
      } finally {
        sql("SET PATH = DEFAULT_PATH")
        sql("DROP TEMPORARY FUNCTION IF EXISTS json_exists")
      }
    }
  }

  test("SPARK-59685: default-clause JSON_EXISTS canonical SQL reparses to the built-in under a " +
      "shadowing PATH") {
    withSQLConf(
      SQLConf.PATH_ENABLED.key -> "true",
      SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second") {
      try {
        sql("CREATE TEMPORARY FUNCTION json_exists(a STRING, b STRING) RETURNS BOOLEAN " +
          "RETURN false")
        sql("SET PATH = system.session, system.builtin")
        // A built-in JSON_EXISTS whose only clause is the default FALSE ON ERROR: the clause makes
        // it the built-in even under the shadow, but its canonical `sql` would drop the default.
        val jsonExists = sql(s"SELECT json_exists('$doc', '$$.addr.city' FALSE ON ERROR)")
          .queryExecution.analyzed.expressions
          .flatMap(_.collect { case je: JsonExists => je }).head
        // The rendering must reparse back to the built-in, not the same-named routine on the PATH.
        val reparsed = sql(s"SELECT ${jsonExists.sql}")
        assert(reparsed.queryExecution.analyzed.expressions
          .exists(_.exists(_.isInstanceOf[JsonExists])),
          s"canonical SQL bound the shadow instead of the built-in: ${jsonExists.sql}")
        // Valid input returns true under every ON ERROR mode, so also assert the emitted clause is
        // the default FALSE ON ERROR -- otherwise a renderer that changed the default would still
        // bind to the built-in and pass this round-trip.
        assert(jsonExists.sql.contains("FALSE ON ERROR"),
          s"canonical SQL changed the default ON ERROR mode: ${jsonExists.sql}")
        checkAnswer(reparsed, Row(true))
      } finally {
        sql("SET PATH = DEFAULT_PATH")
        sql("DROP TEMPORARY FUNCTION IF EXISTS json_exists")
      }
    }
  }

  test("SPARK-59685: explicit-clause JSON_EXISTS canonical SQL keeps its clause and appends no " +
      "default ON ERROR") {
    // The ownership clause (FALSE ON ERROR) is appended only to an otherwise clause-free render, so
    // an explicit ON ERROR must suppress it. Malformed input makes the mode observable: were the
    // explicit TRUE ON ERROR dropped or replaced by the default, the round-trip result would flip
    // from true to false.
    val jsonExists = sql(s"SELECT json_exists('not json', '$$.a' TRUE ON ERROR)")
      .queryExecution.analyzed.expressions
      .flatMap(_.collect { case je: JsonExists => je }).head
    val rendered = jsonExists.sql
    assert(!rendered.contains("FALSE ON ERROR"),
      s"canonical SQL appended a duplicate default clause: $rendered")
    val reparsed = sql(s"SELECT $rendered")
    assert(reparsed.queryExecution.analyzed.expressions
      .exists(_.exists(_.isInstanceOf[JsonExists])),
      s"canonical SQL did not reparse to the built-in: $rendered")
    checkAnswer(reparsed, Row(true))
  }

  test("SPARK-59685: a default JSON_EXISTS keeps a clean auto-generated column name") {
    val name = sql(s"SELECT json_exists('$doc', '$$.addr.city')").schema.head.name
    assert(!name.contains("ON ERROR"), s"column name leaked the ownership clause: $name")
  }

  test("SPARK-59685: a nested SQL/JSON source keeps a clean auto-generated column name") {
    // The JSON source is itself a routed built-in constructor; it is rendered in place, so its
    // clause-free display form must not leak the round-trip RETURNING clause into the name.
    val name = sql("SELECT json_exists(json_array(1), '$[0]')").schema.head.name
    assert(!name.contains("RETURNING"), s"nested source leaked the ownership clause: $name")
    assert(name.contains("JSON_ARRAY(1)"), s"unexpected name: $name")
  }

  test("returns BOOLEAN") {
    assert(sql(s"SELECT json_exists('$doc', '$$.id')").schema.head.dataType === BooleanType)
  }

  test("qualified plain JSON_EXISTS resolves to the built-in predicate") {
    checkAnswer(sql(s"SELECT builtin.json_exists('$doc', '$$.addr.city')"), Row(true))
    checkAnswer(sql(s"SELECT system.builtin.json_exists('$doc', '$$.addr.city')"), Row(true))
  }

  test("path present -> true, absent -> false") {
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr.city')"), Row(true))
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr.zip')"), Row(false))
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.missing')"), Row(false))
  }

  test("present but JSON null -> true (distinguishes present-null from absent)") {
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.score')"), Row(true))
  }

  test("a matched object or array -> true") {
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr')"), Row(true))
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.tags')"), Row(true))
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.tags[1]')"), Row(true))
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.tags[5]')"), Row(false))
  }

  test("NULL input yields NULL (Unknown), not the ON ERROR path") {
    checkAnswer(
      sql("SELECT json_exists(CAST(NULL AS STRING), '$.a' ERROR ON ERROR)"), Row(null))
  }

  test("malformed input: FALSE ON ERROR by default, and each ON ERROR behavior") {
    checkAnswer(sql("SELECT json_exists('not json', '$.a')"), Row(false))
    checkAnswer(sql("SELECT json_exists('not json', '$.a' FALSE ON ERROR)"), Row(false))
    checkAnswer(sql("SELECT json_exists('not json', '$.a' TRUE ON ERROR)"), Row(true))
    checkAnswer(sql("SELECT json_exists('not json', '$.a' UNKNOWN ON ERROR)"), Row(null))
    val e = intercept[SparkRuntimeException] {
      sql("SELECT json_exists('not json', '$.a' ERROR ON ERROR)").collect()
    }
    assert(e.getCondition == "JSON_EXISTS_ON_ERROR")
  }

  test("empty or whitespace-only input is malformed -> ON ERROR") {
    checkAnswer(sql("SELECT json_exists('', '$.a')"), Row(false))
    checkAnswer(sql("SELECT json_exists('', '$.a' TRUE ON ERROR)"), Row(true))
    checkAnswer(sql("SELECT json_exists('   ', '$.a')"), Row(false))
    checkAnswer(sql("SELECT json_exists('   ', '$.a' TRUE ON ERROR)"), Row(true))
  }

  test("a partial/prefix-garbage input is malformed -> ON ERROR") {
    // A valid prefix followed by trailing garbage is not a single well-formed value. This holds
    // whether the path matches (drainToRootEnd runs after the match) or is absent (drainToRootEnd
    // runs after the miss) -- both surface the trailing content as malformed input.
    checkAnswer(sql("""SELECT json_exists('{"a":1} trailing', '$.a')"""), Row(false))
    checkAnswer(sql("""SELECT json_exists('{"a":1} trailing', '$.a' TRUE ON ERROR)"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"a":1} trailing', '$.missing')"""), Row(false))
    checkAnswer(
      sql("""SELECT json_exists('{"a":1} trailing', '$.missing' TRUE ON ERROR)"""), Row(true))
    // A second well-formed root value (not just garbage) is also more than one value -> malformed;
    // drainToRootEnd must reject the trailing root, even though the path matched in the first one.
    checkAnswer(sql("""SELECT json_exists('{"a":1} {"b":2}', '$.a')"""), Row(false))
    checkAnswer(sql("""SELECT json_exists('{"a":1} {"b":2}', '$.a' TRUE ON ERROR)"""), Row(true))
  }

  test("works over a column of JSON documents") {
    withTempView("docs") {
      Seq(
        (1, """{"a":1}"""),
        (2, """{"b":2}"""),      // absent -> false
        (3, """{"a":null}"""),   // present null -> true
        (4, "not json"))         // malformed -> false (default)
        .toDF("k", "j").createOrReplaceTempView("docs")
      checkAnswer(
        sql("SELECT k, json_exists(j, '$.a') AS e FROM docs ORDER BY k"),
        Seq(Row(1, true), Row(2, false), Row(3, true), Row(4, false)))
    }
  }

  test("bracket and nested path syntax") {
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$[\\'addr\\'][\\'city\\']')"), Row(true))
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr.city')"), Row(true))
  }

  test("SPARK-62749: quoted member name in the path") {
    checkAnswer(sql("""SELECT json_exists('{"a b":5}', '$."a b"')"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"a b":5}', '$."a c"')"""), Row(false))
    checkAnswer(
      sql("""SELECT json_exists('{"x y":[{"z w":1},{"q":2}]}', '$."x y"[*]."z w"')"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"a b":{"c":1}}', '$."a b".*')"""), Row(true))
    // A quoted `*` names the member `*`; it is not a wildcard.
    checkAnswer(sql("""SELECT json_exists('{"*":1}', '$."*"')"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"b":1}', '$."*"')"""), Row(false))
    val e = intercept[AnalysisException] {
      sql("""SELECT json_exists('{}', '$."a')""").collect()
    }
    assert(e.getCondition == "DATATYPE_MISMATCH.INVALID_JSON_PATH")
  }

  test("sql escapes a quoted path literal so the rendering re-parses") {
    // A bracket-quoted path contains single quotes; the `sql` rendering must escape them, otherwise
    // it would emit invalid SQL such as JSON_EXISTS('{}', '$['a']['b']'). The plain rendering has
    // no clause, so it routes through function resolution; analyze it to recover the built-in and
    // confirm the path survived escaping.
    val e = JsonExists(Literal("{}"), "$['a']['b']", JsonExistsBehavior.False)
    val jsonExists = sql(s"SELECT ${e.sql}").queryExecution.analyzed.expressions
      .flatMap(_.collect { case j: JsonExists => j })
    assert(jsonExists.length == 1)
    assert(jsonExists.head.path === "$['a']['b']")
  }

  test("lax wildcard [*]: true iff the array has elements; auto-wraps a non-array") {
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.tags[*]')"), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"tags":[]}', '$.tags[*]')"""), Row(false))
    checkAnswer(sql("""SELECT json_exists('{"a":[1,2]}', '$.a[*]')"""), Row(true))
    // lax auto-wrap: a non-array value (scalar or object) is a single-element array.
    checkAnswer(sql("""SELECT json_exists('{"a":5}', '$.a[*]')"""), Row(true))
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr[*]')"), Row(true))
    // lax auto-wrap for an explicit index: over a non-array, [0] matches the wrapped value and
    // any [i>0] does not.
    checkAnswer(sql("""SELECT json_exists('{"a":5}', '$.a[0]')"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"a":5}', '$.a[1]')"""), Row(false))
  }

  test("lax embedded wildcard $.a[*].b matches when any element has the field") {
    checkAnswer(sql("""SELECT json_exists('{"a":[{"b":1},{"c":2}]}', '$.a[*].b')"""), Row(true))
    // Match only in a later element (guards the short-circuit loop).
    checkAnswer(sql("""SELECT json_exists('{"a":[{"c":1},{"b":2}]}', '$.a[*].b')"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"a":[{"c":1}]}', '$.a[*].b')"""), Row(false))
  }

  test("lax member wildcard .* and ['*'] match any member") {
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr.*')"), Row(true))
    checkAnswer(sql("""SELECT json_exists('{}', '$.*')"""), Row(false))
    // ['*'] is the bracket-quoted spelling of the same member wildcard.
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$[\\'*\\']')"), Row(true))
    checkAnswer(sql(s"SELECT json_exists('$doc', '$$.addr[\\'*\\']')"), Row(true))
    checkAnswer(sql("SELECT json_exists('{}', '$[\\'*\\']')"), Row(false))
    // lax auto-unwrap: a member wildcard over an array applies to each element, matching iff some
    // element has a member.
    checkAnswer(sql("""SELECT json_exists('[{"a":1}]', '$.*')"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('[1]', '$.*')"""), Row(false))
  }

  test("index step over a non-array member is skipped without corrupting the traversal") {
    // $.*[1] visits each member; [1] over the object member `a` must be fully consumed (return
    // false) so the traversal advances to member `b`, where b[1] matches.
    checkAnswer(sql("""SELECT json_exists('{"a":{"x":1},"b":[0,1]}', '$.*[1]')"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"a":{"x":1}}', '$.*[1]')"""), Row(false))
  }

  test("lax auto-unwrap: a member step over an array applies to each element") {
    checkAnswer(sql("""SELECT json_exists('{"a":[{"b":1},{"b":2}]}', '$.a.b')"""), Row(true))
    checkAnswer(sql("""SELECT json_exists('{"a":[{"c":1}]}', '$.a.b')"""), Row(false))
  }

  test("duplicate object keys: first-match, consistent with JSON_VALUE / JSON_TABLE") {
    // A named-key step follows only the first member with that name; a later duplicate is ignored.
    checkAnswer(sql("""SELECT json_exists('{"a":{},"a":{"b":1}}', '$.a.b')"""), Row(false))
    checkAnswer(sql("""SELECT json_exists('{"a":{"b":1},"a":{}}', '$.a.b')"""), Row(true))
    // The duplicate key itself still exists, so a path that stops at it matches.
    checkAnswer(sql("""SELECT json_exists('{"a":{},"a":{"b":1}}', '$.a')"""), Row(true))
  }

  test("invalid: an unparseable path is rejected at analysis") {
    val e = intercept[AnalysisException] {
      sql(s"SELECT json_exists('$doc', '$$[')").collect()
    }
    assert(e.getCondition == "DATATYPE_MISMATCH.INVALID_JSON_PATH")
  }

  test("usable in a WHERE predicate") {
    withTempView("docs") {
      Seq((1, """{"a":1}"""), (2, """{"b":2}""")).toDF("k", "j").createOrReplaceTempView("docs")
      checkAnswer(
        sql("SELECT k FROM docs WHERE json_exists(j, '$.a')"), Seq(Row(1)))
    }
  }
}
