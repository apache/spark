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

import org.apache.spark.sql.functions.{col, struct}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

/** Tests for the star expansion of OBJECT values, with and without EXCEPT. */
class SqlObjectStarSuite extends QueryTest with SharedSparkSession {

  private def comment(text: String): Metadata =
    new MetadataBuilder().putString("comment", text).build()

  private val nestedType = SqlObjectType(Array(
    StructField("x", IntegerType, nullable = true, comment("x of n")),
    StructField("y", StringType, nullable = false, comment("y of n"))))

  private val objectType = SqlObjectType(Array(
    StructField("b", IntegerType, nullable = false, comment("the b")),
    StructField("n", nestedType, nullable = true, comment("the n")),
    StructField("a", StringType, nullable = true, comment("the a"))))

  // A nullable and a NOT NULL OBJECT, whose attributes have metadata.
  private def input: DataFrame = {
    val rows = Seq(
      Row(1, Row(10, Row(100, "p"), "u"), Row(11, null, null)),
      Row(2, null, Row(21, Row(null, "q"), "v")))
    val schema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("o", objectType, nullable = true, comment("the o"))
      .add("r", objectType, nullable = false)
    spark.createDataFrame(java.util.Arrays.asList(rows: _*), schema)
  }

  /**
   * Analyzes `query` over the view `v` of [[input]] with each analyzer. The result is checked with
   * the default analyzer, as the single-pass analyzer cannot resolve the deserializer of the rows.
   */
  private def onEachAnalyzer(query: String, conf: (String, String)*)(
      check: DataFrame => Unit): Unit = {
    withTempView("v") {
      input.createOrReplaceTempView("v")
      Seq("false", "true").foreach { singlePass =>
        withClue(s"single-pass analyzer $singlePass: ") {
          val allConf = Seq(
            SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
            SQLConf.CASE_SENSITIVE.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") ++ conf
          check(withSQLConf(allConf: _*)(sql(query)))
        }
      }
    }
  }

  test("SPARK-63480: o.* returns the attributes with their types, nullability and metadata") {
    onEachAnalyzer("SELECT o.* FROM v") { df =>
      assert(df.schema === StructType(objectType.fields.map(_.copy(nullable = true))))
      checkAnswer(df, Seq(Row(10, Row(100, "p"), "u"), Row(null, null, null)))
    }
    onEachAnalyzer("SELECT v.r.* FROM v") { df =>
      assert(df.schema === StructType(objectType.fields))
      checkAnswer(df, Seq(Row(11, null, null), Row(21, Row(null, "q"), "v")))
    }
    onEachAnalyzer("SELECT r.n.*, id FROM v") { df =>
      checkAnswer(df, Seq(Row(null, null, 1), Row(null, "q", 2)))
    }
  }

  test("SPARK-63480: the DataFrame API expands an OBJECT, as a field access also when disabled") {
    Seq("true", "false").foreach { enabled =>
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled) {
        checkAnswer(input.select("o.a"), Seq(Row("u"), Row(null)))
        checkAnswer(input.select("o.*"), Seq(Row(10, Row(100, "p"), "u"), Row(null, null, null)))
        checkAnswer(
          input.select(struct(col("r.n.*")).as("s")),
          Seq(Row(Row(null, null)), Row(Row(null, "q"))))
      }
    }
  }

  test("SPARK-63480: attributes whose names differ only in case are all returned") {
    val caseSensitive = SQLConf.CASE_SENSITIVE.key -> "true"
    val source = "(SELECT object('A', 1, 'a', 2) AS o)"
    onEachAnalyzer(s"SELECT o.* FROM $source", caseSensitive) { df =>
      assert(df.columns === Array("A", "a"))
      checkAnswer(df, Row(1, 2))
    }
    onEachAnalyzer(s"SELECT * EXCEPT (o.a) FROM $source", caseSensitive) { df =>
      assert(attributes(df.schema("o")).map(_.name) === Seq("A"))
      checkAnswer(df, Row(Row(1)))
    }
  }

  private def attributes(field: StructField): Seq[StructField] = field.dataType match {
    case SqlObjectType(fields) => fields.toSeq
    case other => fail(s"${field.name} is not an OBJECT: $other")
  }

  test("SPARK-63480: * EXCEPT keeps an OBJECT with the metadata of the other attributes") {
    Seq(
      "o" -> Seq(Row(Row(10, Row("p"))), Row(null)),
      "r" -> Seq(Row(Row(11, null)), Row(Row(21, Row("q"))))).foreach { case (name, expected) =>
      val other = if (name == "o") "r" else "o"
      onEachAnalyzer(s"SELECT * EXCEPT ($name.a, $name.n.x, id, $other) FROM v") { df =>
        checkAnswer(df, expected)
        val Seq(b, n) = attributes(df.schema(name))
        assert(b === StructField("b", IntegerType, nullable = false, comment("the b")))
        assert((n.name, n.nullable, n.metadata) === ("n", true, comment("the n")))
        val Seq(y) = attributes(n)
        assert(y === StructField("y", StringType, nullable = false, comment("y of n")))
      }
    }
  }

  test("SPARK-63480: the generated name of an expression over * EXCEPT") {
    onEachAnalyzer("SELECT struct(* EXCEPT (id, o, r.a, r.n.x)) FROM v") { df =>
      assert(df.columns === Array(
        "struct(CASE WHEN (r IS NOT NULL) THEN named_struct(b, r.b AS b, n, CASE WHEN " +
          "(r.n AS n IS NOT NULL) THEN named_struct(y, r.n AS n.y AS y) END AS n) END AS r)"))
      checkAnswer(df, Seq(Row(Row(Row(11, null))), Row(Row(Row(21, Row("q"))))))
    }
  }

  test("SPARK-63480: a NULL OBJECT stays NULL when EXCEPT removes every attribute") {
    onEachAnalyzer("SELECT * EXCEPT (o.a, o.b, o.n, r) FROM v") { df =>
      assert(attributes(df.schema("o")).isEmpty)
      checkAnswer(df, Seq(Row(1, Row()), Row(2, null)))
    }
  }

  test("SPARK-63480: * EXCEPT gives a NULL OBJECT for the total of a ROLLUP") {
    onEachAnalyzer("SELECT * EXCEPT (r.a, r.n) FROM (SELECT r FROM v) GROUP BY ROLLUP (r)") { df =>
      checkAnswer(df, Seq(Row(Row(11)), Row(Row(21)), Row(null)))
    }
  }

  test("SPARK-63480: o.* EXCEPT gives a NULL attribute for the total of a ROLLUP") {
    // `o` and `n` are NOT NULL. Only `n` is rebuilt, so the guard must be on `n`.
    val source = "(SELECT object('n', object('x', id, 'y', id + 1)) AS o FROM range(1))"
    onEachAnalyzer(s"SELECT o.* EXCEPT (n.x) FROM $source GROUP BY ROLLUP (o)") { df =>
      checkAnswer(df, Seq(Row(Row(1)), Row(null)))
    }
  }
}
