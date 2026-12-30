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

import org.apache.spark.{SparkConf, SparkException, SparkThrowable}
import org.apache.spark.sql.catalyst.analysis.resolver.ResolverRunner
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{OutputMode, StreamTest}
import org.apache.spark.sql.types._

/** Tests for UNION, INTERSECT and EXCEPT on OBJECT columns (SPARK-62176). */
class SqlObjectSetOperationSuite extends StreamTest {
  import testImplicits._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)

  // Dual run fails if both analyzers accept a query, but return different plans. In tests, the
  // default is a tentative run of the single-pass analyzer, which comes before a dual run.
  private val analyzers: Seq[(String, Seq[(String, String)])] = Seq(
    "fixed-point" -> Seq(
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false"),
    "single-pass" -> Seq(
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true"),
    "dual run" -> Seq(
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false"))

  private val noTentativeRun =
    SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false"

  private def withObjectConf(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = Seq(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true")
    withSQLConf(conf ++ pairs: _*)(f)
  }

  private def withEachAnalyzer(f: => Unit): Unit = analyzers.foreach { case (name, conf) =>
    withClue(s"$name: ")(withObjectConf(noTentativeRun +: conf: _*) {
      val usedSinglePass = sql("SELECT object('a', 1) UNION ALL SELECT object('a', 1L)")
        .queryExecution.analyzed.getTagValue(ResolverRunner.SINGLE_PASS_ANALYSIS_MARKER)
      assert(usedSinglePass.contains(true) === (name == "single-pass"))
      f
    })
  }

  private def objectType(fields: StructField*): SqlObjectType = SqlObjectType(fields.toArray)

  private def a(dataType: DataType, nullable: Boolean = true): SqlObjectType =
    objectType(StructField("a", dataType, nullable))

  private def checkQuery(query: String, dataType: DataType, expected: Seq[Row]): Unit =
    withClue(s"$query: ")(checkDataFrame(sql(query), dataType, expected))

  private def checkDataFrame(df: DataFrame, dataType: DataType, expected: Seq[Row]): Unit = {
    assert(df.schema.head.dataType === dataType)
    // `df` is analyzed. `checkAnswer` adds operators that the single-pass analyzer rejects.
    withSQLConf(noTentativeRun +: analyzers.head._2: _*)(checkAnswer(df, expected))
  }

  private def checkFails(query: String, condition: String = "INCOMPATIBLE_COLUMN_TYPE"): Unit = {
    val e = intercept[AnalysisException](sql(query).collect())
    assert(e.getCondition === condition, query)
  }

  // `id` is NOT NULL, and `v` is nullable.
  private val notNull = "SELECT object('a', id) AS o FROM range(2)"
  private val nullable = "SELECT object('a', v) AS o FROM VALUES (1L), (NULL) AS t(v)"
  // The attribute is nullable in the analyzed plan, but not in the optimized one.
  private val becomesNotNull = "SELECT object('a', nullif(id, NULL)) AS o FROM range(2)"

  test("SPARK-62176: only the nullability of the attributes differs") {
    withEachAnalyzer {
      Seq(notNull, becomesNotNull).foreach { query =>
        Seq(query -> nullable, nullable -> query).foreach { case (left, right) =>
          checkQuery(s"$left UNION ALL $right", a(LongType),
            Seq(Row(Row(0)), Row(Row(1)), Row(Row(1)), Row(Row(null))))
          checkQuery(s"$left UNION $right", a(LongType),
            Seq(Row(Row(0)), Row(Row(1)), Row(Row(null))))
          checkQuery(s"$left INTERSECT $right", a(LongType), Seq(Row(Row(1))))
          checkQuery(s"$left INTERSECT ALL $right", a(LongType), Seq(Row(Row(1))))
        }
        checkQuery(s"$query EXCEPT $nullable", a(LongType), Seq(Row(Row(0))))
        checkQuery(s"$query EXCEPT ALL $nullable", a(LongType), Seq(Row(Row(0))))
        checkQuery(s"$nullable EXCEPT $query", a(LongType), Seq(Row(Row(null))))
        checkQuery(s"$nullable EXCEPT ALL $query", a(LongType), Seq(Row(Row(null))))
      }
      checkQuery(
        s"$notNull UNION ALL $notNull", a(LongType, nullable = false),
        Seq(Row(Row(0)), Row(Row(0)), Row(Row(1)), Row(Row(1))))
    }
  }

  test("SPARK-62176: each attribute is widened on its own") {
    val left = "SELECT object('a', 1, 'b', 2L, 'c', CAST(1.5 AS DECIMAL(2, 1))) AS o"
    val right = "SELECT object('A', 1L, 'b', 2, 'c', CAST(1.5 AS DECIMAL(4, 2))) AS o"
    def expected(name: String): SqlObjectType = objectType(
      StructField(name, LongType, nullable = false), StructField("b", LongType, nullable = false),
      StructField("c", DecimalType(4, 2), nullable = false))
    val row = Row(Row(1L, 2L, new java.math.BigDecimal("1.50")))
    withEachAnalyzer {
      // The names are the ones of the first query.
      checkQuery(s"$left UNION ALL $right", expected("a"), Seq(row, row))
      checkQuery(s"$right UNION ALL $left", expected("A"), Seq(row, row))
      checkQuery(s"$left UNION $right", expected("a"), Seq(row))
      checkQuery(s"$left INTERSECT $right", expected("a"), Seq(row))
      checkQuery(s"$left EXCEPT $right", expected("a"), Nil)
      checkQuery(
        "SELECT object('a', 1) UNION ALL SELECT object('a', NULL) UNION ALL SELECT object('a', 2L)",
        a(LongType), Seq(Row(Row(1)), Row(Row(null)), Row(Row(2))))
      checkQuery("SELECT NULL UNION ALL SELECT object('a', 1)", a(IntegerType, nullable = false),
        Seq(Row(null), Row(Row(1))))
      // Another column needs a cast, but the OBJECT does not.
      checkQuery("SELECT object('a', 1), 1 UNION ALL SELECT object('a', 1), 1L",
        a(IntegerType, nullable = false), Seq(Row(Row(1), 1), Row(Row(1), 1)))
    }
  }

  test("SPARK-62176: a STRING attribute widens as in a STRUCT") {
    val query = "SELECT object('a', '1') UNION ALL SELECT object('a', 2)"
    withObjectConf() {
      checkQuery(query, a(LongType), Seq(Row(Row(1)), Row(Row(2))))
    }
    withObjectConf(SQLConf.ANSI_ENABLED.key -> "false") {
      checkQuery(query, a(StringType, nullable = false), Seq(Row(Row("1")), Row(Row("2"))))
    }
  }

  test("SPARK-62176: OBJECT values nested in other types") {
    val (left, right) = ("object('a', 1)", "object('a', CAST(NULL AS BIGINT))")
    val expected = a(LongType)
    def struct(dataType: DataType): StructType =
      StructType(Array(StructField("x", dataType, nullable = false)))
    val cases = Seq[(String => String, DataType, Any => Any)](
      (v => s"array($v)", ArrayType(expected, containsNull = false), Seq(_)),
      (v => s"map('k', $v)", MapType(StringType, expected, valueContainsNull = false),
        v => Map("k" -> v)),
      (v => s"struct($v AS x)", struct(expected), Row(_)),
      (v => s"object('x', $v)", SqlObjectType(struct(expected).fields), Row(_)),
      (v => s"object('x', array(struct($v AS x)))",
        SqlObjectType(struct(ArrayType(struct(expected), containsNull = false)).fields),
        v => Row(Seq(Row(v)))))
    withEachAnalyzer {
      cases.foreach { case (wrap, dataType, value) =>
        val rows = Seq(Row(value(Row(1L))), Row(value(Row(null))))
        checkQuery(s"SELECT ${wrap(left)} UNION ALL SELECT ${wrap(right)}", dataType, rows)
        checkQuery(s"SELECT ${wrap(right)} UNION ALL SELECT ${wrap(left)}", dataType, rows)
      }
      checkQuery(
        "SELECT map(object('a', 1), 1) UNION ALL SELECT map(object('a', 2L), 2)",
        MapType(a(LongType, nullable = false), IntegerType, valueContainsNull = false),
        Seq(Row(Map(Row(1L) -> 1)), Row(Map(Row(2L) -> 2))))
      checkQuery(
        s"SELECT array($left) INTERSECT SELECT array(object('a', nullif(1L, 0L)))",
        ArrayType(expected, containsNull = false), Seq(Row(Seq(Row(1L)))))
    }
  }

  test("SPARK-62176: a cast that only changes nullability keeps the column metadata") {
    val comment = new MetadataBuilder().putString("comment", "c").build()
    withTempView("t") {
      withObjectConf() {
        val dataType = a(LongType, nullable = false)
        spark.createDataFrame(java.util.List.of(Row(Row(1L))),
          StructType(Array(StructField("o", dataType, nullable = true, comment))))
          .createTempView("t")
      }
      withEachAnalyzer {
        Seq(
          s"SELECT o FROM t UNION ALL $nullable",
          s"SELECT o FROM t EXCEPT $nullable",
          s"SELECT o FROM t INTERSECT $nullable",
          "WITH RECURSIVE r AS (SELECT o FROM t UNION ALL SELECT o FROM r WHERE o.a > 5) " +
            "SELECT o FROM r").foreach { query =>
          val field = sql(query).schema.head
          assert(field.dataType === a(LongType))
          assert(field.metadata === comment)
        }
      }
    }
  }

  test("SPARK-62176: declared VARCHAR types and comments are kept as for a STRUCT") {
    val tables = Seq(
      ("n5", "INT NOT NULL", 5), ("y7", "INT", 7), ("y10", "INT", 10), ("n10", "INT NOT NULL", 10),
      ("y5", "BIGINT", 5))
    val kinds = Seq("OBJECT", "STRUCT")
    val names = kinds.flatMap(kind => tables.map(t => s"${kind}_${t._1}"))
    withTempView(names: _*)(withTable(names.map("testcat." + _): _*) {
      withObjectConf() {
        for (kind <- kinds; (name, attribute, length) <- tables) {
          sql(s"CREATE TABLE testcat.${kind}_$name (c STRUCT<v: VARCHAR($length), " +
            s"o: $kind<a: $attribute, b: INT NOT NULL>> COMMENT '$name', i INT, l BIGINT)")
          // The single-pass analyzer does not support V2 tables.
          spark.createDataFrame(
            java.util.List.of[Row](), spark.table(s"testcat.${kind}_$name").schema)
            .createOrReplaceTempView(s"${kind}_$name")
        }
      }
      def schema(query: String, kind: String): StructType =
        sql(query.replaceAll("\\b([ny]\\d+)\\b", s"${kind}_$$1")).schema
      def declared(schema: StructType): Option[String] =
        CharVarcharUtils.getRawTypeString(schema.head.metadata)
      def withoutComment(schema: StructType): Metadata =
        new MetadataBuilder().withMetadata(schema.head.metadata).remove("comment").build()
      val (u, r) = ("UNION ALL SELECT c FROM", "WITH RECURSIVE r(c, n) AS (SELECT c, 1 FROM")
      withEachAnalyzer {
        Seq(
          s"SELECT c FROM n5 $u y10" -> 10,
          s"SELECT c FROM y10 $u n5" -> 10,
          s"SELECT c FROM n5 $u n10" -> 10,
          s"SELECT c FROM n5 $u y10 $u y7" -> 10,
          s"SELECT c FROM n5 UNION ALL (SELECT c FROM y7 $u n10)" -> 10,
          // A union with a NULL or STRING column keeps the first declared type.
          s"SELECT c FROM n5 $u y10 UNION ALL SELECT NULL" -> 5,
          s"SELECT c FROM n5 UNION ALL SELECT NULL $u y10" -> 5,
          s"$r n5 UNION ALL SELECT y10.c, n + 1 FROM y10 JOIN r ON n < 2) SELECT c FROM r" -> 10,
          "SELECT c FROM n5 UNION SELECT c FROM y10" -> 10,
          "SELECT c FROM n5 EXCEPT SELECT c FROM y10" -> 5,
          "SELECT c FROM y10 EXCEPT ALL SELECT c FROM n5" -> 10,
          "SELECT c FROM n5 INTERSECT SELECT c FROM y10" -> 5).foreach { case (query, length) =>
          withClue(s"$query: ") {
            val objectSchema = schema(query, "OBJECT")
            assert(declared(objectSchema).exists(_.contains(s"varchar($length)")))
            assert(objectSchema.head.getComment().isDefined)
            // The metadata has the declared type with the word `object` or `struct`.
            assert(objectSchema.head.metadata.json.replace("object<", "struct<") ===
              schema(query, "STRUCT").head.metadata.json)
          }
        }
        // A cast that also widens an attribute keeps only what the one of a STRUCT keeps.
        Seq("UNION ALL", "UNION", "INTERSECT", "EXCEPT").foreach { op =>
          Seq(s"SELECT c FROM n5 $op SELECT c FROM y5", s"SELECT c FROM y5 $op SELECT c FROM n5",
            s"SELECT c, i FROM n5 $op SELECT c, l FROM y5").foreach { query =>
            withClue(s"$query: ") {
              val (objectSchema, structSchema) = (schema(query, "OBJECT"), schema(query, "STRUCT"))
              assert(objectSchema.head.dataType.sql.contains("BIGINT"))
              assert(objectSchema.head.getComment() === structSchema.head.getComment())
              assert(objectSchema.head.metadata.json.replace("object<", "struct<") ===
                structSchema.head.metadata.json)
            }
          }
          assert(schema(s"SELECT c FROM n5 $op SELECT c FROM y5", "OBJECT").head.metadata ===
            Metadata.empty)
        }
        // Another column needs a wider type. A STRUCT then loses its comment.
        Seq(s"SELECT c, i FROM n5 UNION ALL SELECT c, l FROM y10",
          s"SELECT c, i FROM n5 UNION ALL SELECT c, l FROM y10 UNION ALL SELECT c, i FROM y7"
        ).foreach { query =>
          val objectSchema = schema(query, "OBJECT")
          assert(objectSchema.head.getComment() === Some("n5"))
          assert(withoutComment(objectSchema).json.replace("object<", "struct<") ===
            withoutComment(schema(query, "STRUCT")).json)
        }
      }
      withObjectConf() {
        withTable("testcat.ctas") {
          sql("CREATE TABLE testcat.ctas AS " +
            "SELECT c FROM testcat.OBJECT_n5 UNION ALL SELECT c FROM testcat.OBJECT_y10")
          val row = sql("DESCRIBE testcat.ctas").filter("col_name = 'c'").head()
          assert(row.getString(1) === "struct<v:varchar(10),o:object<a:int,b:int>>")
          assert(row.getString(2) === "n5")
        }
      }
    })
  }

  test("SPARK-62176: an OBJECT column that appears twice") {
    val ops = Seq("UNION ALL", "UNION", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL")
    def query(op: String, left: String, right: String, columns: String = "*"): String =
      s"SELECT $columns FROM (SELECT $left FROM (SELECT *, array(id) AS l, int(id) AS n FROM " +
        s"(SELECT id, object('a', id) AS o FROM range(2))) $op " +
        s"SELECT $right FROM (SELECT *, array(id) AS l, id AS n, o AS p FROM " +
        "(SELECT v AS id, object('a', v) AS o FROM VALUES (1L), (NULL) AS t(v))))"
    withEachAnalyzer {
      ops.foreach { op =>
        // The casts come first and give the two columns different IDs, as for INT and BIGINT.
        Seq("o, o" -> "o, o", "o, o" -> "o, p", "o, o, l" -> "o, o, l", "o, o, id, id" ->
          "o, o, id, id", "o, o, 1" -> "o, o, 1L", "n, n" -> "n, n").foreach {
          case (left, right) =>
            val name = left.take(left.indexOf(","))
            checkFails(query(op, left, right, name), "AMBIGUOUS_REFERENCE")
            assert(sql(query(op, left, right)).schema.length === left.split(",").length)
        }
        // A column that needs no cast is only one column.
        assert(sql(query(op, "o, id, id", "o, id, id", "id")).schema.length === 1)
        checkFails(query(op, "o, o", "object('b', 1), object('b', 1)"))
      }
      checkQuery(query("UNION ALL", "o, o", "o, o"), a(LongType),
        Seq[Any](0L, 1L, 1L, null).map(v => Row(Row(v), Row(v))))
      checkQuery(query("EXCEPT", "o, o", "o, o"), a(LongType), Seq(Row(Row(0L), Row(0L))))
      checkQuery(query("INTERSECT", "o, o", "o, o"), a(LongType), Seq(Row(Row(1L), Row(1L))))
      // `p`, because these do not run yet for any type if the second query has a duplicate column.
      checkQuery(query("EXCEPT ALL", "o, o", "o, p"), a(LongType), Seq(Row(Row(0L), Row(0L))))
      checkQuery(query("INTERSECT ALL", "o, o", "o, p"), a(LongType), Seq(Row(Row(1L), Row(1L))))

      // Only one of the two columns needs a cast.
      ops.foreach { op =>
        def oneCast(columns: String): String =
          s"SELECT $columns FROM (SELECT o, o FROM ($notNull) $op " +
            "SELECT object('a', v), object('a', id) FROM VALUES (1L, 1L), (NULL, 0L) AS t(v, id))"
        checkFails(oneCast("o"), "AMBIGUOUS_REFERENCE")
        assert(sql(oneCast("*")).schema.map(_.dataType) ===
          Seq(a(LongType), a(LongType, nullable = false)))
      }
    }
    // With the legacy settings, only a UNION with an OBJECT waits for the casts and for different
    // IDs of duplicate columns.
    Seq("true", "false").foreach { coercionFirst =>
      withObjectConf(noTentativeRun,
        SQLConf.ENFORCE_TYPE_COERCION_BEFORE_UNION_DEDUPLICATION.key -> coercionFirst,
        SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED.key -> "false") {
        checkFails(query("UNION ALL", "o, o", "o, o", "o"), "AMBIGUOUS_REFERENCE")
        checkQuery(query("UNION ALL", "o, o", "o, o"), a(LongType),
          Seq[Any](0L, 1L, 1L, null).map(v => Row(Row(v), Row(v))))

        // The second child has other values at the position of the duplicate column.
        def checkUnion(left: String, right: String, types: Seq[DataType], expected: Row*): Unit = {
          val union = s"SELECT $left FROM (SELECT id AS i, object('a', id) AS o FROM range(2)) " +
            s"UNION ALL SELECT $right AS t(v, w)"
          val names = types.indices.map(i => s"c$i").mkString(", ")
          Seq(s"SELECT * FROM ($union)", s"WITH c AS ($union) SELECT * FROM c",
            s"SELECT * FROM ($union) AS s($names)", s"WITH c($names) AS ($union) SELECT * FROM c",
            s"SELECT $names FROM ($union) AS s($names)").foreach { q =>
            withClue(s"$q: ") {
              val df = sql(q)
              assert(df.schema.map(_.dataType) === types)
              checkAnswer(df, expected)
            }
          }
        }
        // One column needs a cast: the first in the first case, the third (OBJECT o) in the next.
        checkUnion("o, o", "object('a', v), object('a', w) FROM VALUES (1L, 1L), (NULL, 0L)",
          Seq(a(LongType), a(LongType, nullable = false)),
          Row(Row(0L), Row(0L)), Row(Row(1L), Row(1L)), Row(Row(1L), Row(1L)),
          Row(Row(null), Row(0L)))
        checkUnion("i, i, o", "v, w, object('a', v) FROM VALUES (1L, 5L), (NULL, 6L)",
          Seq(LongType, LongType, a(LongType)),
          Row(0L, 0L, Row(0L)), Row(1L, 1L, Row(1L)), Row(1L, 5L, Row(1L)),
          Row(null, 6L, Row(null)))
        // No column needs a cast.
        checkUnion("i, i, o", "v, abs(w), object('a', w) FROM VALUES (1L, 5L), (2L, 6L)",
          Seq(LongType, LongType, a(LongType, nullable = false)),
          Row(0L, 0L, Row(0L)), Row(1L, 1L, Row(1L)), Row(1L, 5L, Row(5L)), Row(2L, 6L, Row(6L)))
        // The first child is resolved in the same iteration as the second one, or after it.
        withTempView("t1", "t2") {
          sql("CREATE TEMPORARY VIEW t1 AS SELECT object('a', id) AS o FROM range(1)")
          sql("CREATE TEMPORARY VIEW t2 AS SELECT id AS i, object('a', id) AS o FROM range(1)")
          val union1 = "SELECT o, o FROM t1 UNION ALL SELECT object('a', v), object('a', w) " +
            "FROM VALUES (1L, 1L), (NULL, 0L) AS t(v, w)"
          val union2 = "SELECT i, i, o FROM t2 UNION ALL SELECT v, w, object('a', v) " +
            "FROM VALUES (1L, 5L), (NULL, 6L) AS t(v, w)"
          Seq(s"SELECT * FROM ($union1)", s"SELECT * FROM ($union1) AS s(x, y)",
            s"WITH c(x, y) AS ($union1) SELECT * FROM c").foreach { q =>
            checkQuery(q, a(LongType),
              Seq(Row(Row(0L), Row(0L)), Row(Row(1L), Row(1L)), Row(Row(null), Row(0L))))
          }
          Seq(s"SELECT * FROM ($union2)", s"SELECT * FROM ($union2) AS s(x, y, z)",
            s"WITH c(x, y, z) AS ($union2) SELECT * FROM c").foreach { q =>
            checkQuery(q, LongType,
              Seq(Row(0L, 0L, Row(0L)), Row(1L, 5L, Row(1L)), Row(null, 6L, Row(null))))
          }
        }
        // The optimizer must not give a child of the union a duplicate column again.
        checkQuery(s"SELECT o, o FROM ($nullable UNION ALL $becomesNotNull)", a(LongType),
          Seq[Any](0L, 1L, 1L, null).map(v => Row(Row(v), Row(v))))
        checkQuery("SELECT object('a', id), id, id FROM (SELECT id FROM range(1) UNION ALL " +
          "SELECT id FROM range(1))", a(LongType, nullable = false),
          Seq.fill(2)(Row(Row(0L), 0L, 0L)))
      }
    }
  }

  test("SPARK-62176: only one side of a duplicate OBJECT column becomes NOT NULL") {
    // The types are equal in the analyzed plan, so there are no casts.
    val values = "FROM VALUES (1L), (NULL) AS t(v)"
    val emptyBranch = s"SELECT v $values WHERE v > 5 UNION ALL SELECT id FROM range(2)"
    val dates = "FROM VALUES (DATE'1970-01-01'), (NULL) AS t(v)"
    val date = "object('a', CAST('epoch' AS DATE))"
    val epoch = java.sql.Date.valueOf("1970-01-01")
    // Tests exclude ConvertToLocalRelation, which empties the branch for the optimizer to remove.
    withObjectConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "") {
      def query(op: String): String = s"SELECT o, o FROM (SELECT object('a', v) AS o $values) " +
        s"$op SELECT object('a', v), object('a', v) FROM ($emptyBranch)"
      checkQuery(query("INTERSECT"), a(LongType), Seq(Row(Row(1L), Row(1L))))
      checkQuery(query("EXCEPT"), a(LongType), Seq(Row(Row(null), Row(null))))
    }
    // The optimizer replaces the string with a date in its Finish Analysis batch, after analysis.
    // Without ANSI mode, the cast is nullable.
    withObjectConf(SQLConf.ANSI_ENABLED.key -> "false") {
      def query(op: String): String =
        s"SELECT o, o FROM (SELECT object('a', v) AS o $dates) $op SELECT $date, $date"
      checkQuery(query("INTERSECT"), a(DateType),
        Seq(Row(Row(epoch), Row(epoch))))
      checkQuery(query("EXCEPT"), a(DateType), Seq(Row(Row(null), Row(null))))
    }
  }

  test("SPARK-62176: names, order and number of the attributes must match") {
    val ops = Seq("UNION ALL", "UNION", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL")
    withEachAnalyzer {
      ops.foreach { op =>
        checkFails(s"SELECT object('a', 1) $op SELECT object('b', 1)")
        checkFails(s"SELECT object('a', 1, 'b', 1) $op SELECT object('b', 1, 'a', 1)")
        checkFails(s"SELECT object('a', 1, 'b', 1) $op SELECT object('a', 1)")
        checkFails(s"SELECT array(object('a', 1)) $op SELECT array(object('b', 1))")
        checkFails(s"SELECT object('a', 1) $op SELECT named_struct('a', 1)")
        checkFails(s"SELECT object('a', 1) $op SELECT object('a', DATE'2020-01-01')")
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          checkFails(s"SELECT object('a', 1) $op SELECT object('A', 1)")
        }
      }
    }
  }

  test("SPARK-62176: unionByName matches columns by name, but not attributes") {
    // The single-pass analyzer does not support unionByName.
    withObjectConf() {
      checkDataFrame(
        sql("SELECT object('a', 1) AS o, 1 AS x")
          .unionByName(sql("SELECT 2 AS x, object('a', CAST(NULL AS BIGINT)) AS o")),
        a(LongType), Seq(Row(Row(1), 1), Row(Row(null), 2)))
      checkDataFrame(
        sql(nullable).unionByName(sql("SELECT 1 AS x"), allowMissingColumns = true),
        a(LongType), Seq(Row(Row(1), null), Row(Row(null), null), Row(null, 1)))
      Seq(true, false).foreach { allowMissingColumns =>
        val e = intercept[AnalysisException] {
          sql("SELECT object('a', 1, 'b', 2) AS o")
            .unionByName(sql("SELECT object('b', 1, 'a', 2) AS o"), allowMissingColumns)
        }
        assert(e.getCondition === "INCOMPATIBLE_COLUMN_TYPE")
      }
    }
  }

  test("SPARK-62176: expressions that the optimizer moves into the children of a UNION") {
    withEachAnalyzer {
      // A coalesce of OBJECTs is only valid if all of them have the same type.
      Seq(notNull -> nullable, nullable -> notNull).foreach { case (left, right) =>
        val union = s"(SELECT IF(o.a = 0, NULL, o) AS o FROM ($left UNION ALL $right))"
        checkQuery(
          s"SELECT coalesce(o, object('a', CAST(NULL AS BIGINT))) FROM $union",
          a(LongType), Seq(Row(Row(1)), Row(Row(1)), Row(Row(null)), Row(Row(null))))
        checkQuery(s"SELECT o.a FROM $union WHERE o = object('a', 1)",
          LongType, Seq(Row(1), Row(1)))
        checkQuery(s"SELECT o.a, count(*) FROM $union WHERE o IS NOT NULL GROUP BY o",
          LongType, Seq(Row(1, 2), Row(null, 1)))
      }
    }
  }

  test("SPARK-62176: the attributes of a recursive CTE can become nullable") {
    def query(anchor: String, recursion: String): String =
      s"""WITH RECURSIVE r(o, n) AS (
         |  SELECT $anchor, 1 UNION ALL SELECT $recursion, n + 1 FROM r WHERE n < 4)
         |SELECT o FROM r""".stripMargin
    withEachAnalyzer {
      // The recursion must see the NULL of the previous iteration.
      val alternating = Seq(Row(Row(1)), Row(Row(null)), Row(Row(7)), Row(Row(null)))
      checkQuery(query("object('a', 1)", "object('a', IF(o.a IS NULL, 7, NULL))"),
        a(IntegerType), alternating)
      checkQuery(query("object('a', nullif(1, NULL))", "object('a', IF(o.a IS NULL, 7, NULL))"),
        a(IntegerType), alternating)
      checkQuery(
        query("array(object('a', 1))", "array(object('a', IF(o[0].a IS NULL, 7, NULL)))"),
        ArrayType(a(IntegerType), containsNull = false),
        alternating.map(o => Row(Seq(o.getStruct(0)))))
      checkQuery(query("object('a', CAST(NULL AS INT))", "object('a', n)"),
        a(IntegerType), Seq(Row(Row(null)), Row(Row(1)), Row(Row(2)), Row(Row(3))))
      // The type of the recursion is widened, but not the one of the anchor.
      checkQuery(query("object('a', 1L)", "object('A', nullif(n, 2))"),
        a(LongType), Seq(Row(Row(1)), Row(Row(1)), Row(Row(null)), Row(Row(3))))
      Seq("object('a', 1L)", "object('b', 1)").foreach { recursion =>
        val e = intercept[Exception with SparkThrowable] {
          sql(query("object('a', 1)", recursion))
        }
        assert(Set("CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE", "INCOMPATIBLE_COLUMN_TYPE")
          .contains(e.getCondition), recursion)
      }
    }
  }

  test("SPARK-62176: a recursive CTE that is never converted to a local relation") {
    def query(recursion: String, condition: String = "true"): String =
      s"""WITH RECURSIVE r(o, n) AS (
         |  SELECT object('a', 1), 1 UNION ALL
         |  SELECT $recursion, n + 1 FROM r WHERE n < 3 AND $condition)
         |SELECT o.a, n FROM r""".stripMargin
    val coalesce = "coalesce(o, object('a', CAST(NULL AS INT))).a"
    withEachAnalyzer {
      Seq("0", "100").foreach { limit =>
        withSQLConf(
          SQLConf.CTE_RECURSION_ANCHOR_ROWS_LIMIT_TO_CONVERT_TO_LOCAL_RELATION.key -> limit) {
          // The iterations are narrower than the reference to the CTE: `a` is NOT NULL.
          checkQuery(query("object('a', 2)", s"$coalesce IS NOT NULL"), IntegerType,
            Seq(Row(1, 1), Row(2, 2), Row(2, 3)))
          checkQuery(query(s"object('a', $coalesce + 1)"), IntegerType,
            Seq(Row(1, 1), Row(2, 2), Row(3, 3)))
          checkQuery(query(s"object('a', 2 + $coalesce - $coalesce)"), IntegerType,
            Seq(Row(1, 1), Row(2, 2), Row(2, 3)))
          checkQuery(query("o"), IntegerType, Seq(Row(1, 1), Row(1, 2), Row(1, 3)))
        }
      }
    }
  }

  test("SPARK-62176: columns next to an OBJECT in a recursive CTE do not change") {
    def query(anchor: String, recursion: String): String =
      s"""WITH RECURSIVE r(c, o, n) AS (
         |  SELECT $anchor, 1 UNION ALL SELECT $recursion, n + 1 FROM r WHERE n < 3)
         |SELECT c, o.a FROM r""".stripMargin
    withEachAnalyzer {
      // The attribute is nullable in the reference to the CTE, so the OBJECT needs a cast.
      checkQuery(query("array(1), object('a', 1)", "array_append(c, n + 1), o"),
        ArrayType(IntegerType), Seq(Row(Seq(1), 1), Row(Seq(1, 2), 1), Row(Seq(1, 2, 3), 1)))
      checkQuery(query("array(1), object('a', 1)", "array(nullif(n, 2)), o"),
        ArrayType(IntegerType), Seq(Row(Seq(1), 1), Row(Seq(1), 1), Row(Seq(null), 1)))
      checkQuery(query("map('k', 1), object('a', 1)", "map('k', nullif(n, 2)), o"),
        MapType(StringType, IntegerType),
        Seq(Row(Map("k" -> 1), 1), Row(Map("k" -> 1), 1), Row(Map("k" -> null), 1)))
      val struct = StructType(Array(StructField("x", IntegerType)))
      Seq("x", "y").foreach { name =>
        checkQuery(
          query("struct(1 AS x), object('a', 1)", s"named_struct('$name', nullif(n, 2)), o"),
          struct, Seq(Row(Row(1), 1), Row(Row(1), 1), Row(Row(null), 1)))
      }
      // A STRUCT around the OBJECT can also have other field names.
      checkQuery(
        s"""WITH RECURSIVE r(s, n) AS (SELECT struct(object('a', 1) AS x), 1 UNION ALL
           |  SELECT struct(object('a', nullif(n, 2)) AS y), n + 1 FROM r WHERE n < 3)
           |SELECT s FROM r""".stripMargin,
        StructType(Array(StructField("x", a(IntegerType), nullable = false))),
        Seq(Row(Row(Row(1))), Row(Row(Row(1))), Row(Row(Row(null)))))
      // If another column needs a cast to a wider type, all columns are checked, as without OBJECT.
      Seq("object('a', 1)" -> "o", "1" -> "o").foreach { case (anchor, recursion) =>
        val e = intercept[Exception with SparkThrowable](sql(
          s"""WITH RECURSIVE r(c, o, n) AS (SELECT array(1), $anchor, 1L UNION ALL
             |  SELECT array(nullif(1, 1)), $recursion, 2 FROM r WHERE n < 2)
             |SELECT * FROM r""".stripMargin))
        assert(e.getCondition === "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE")
      }
    }
  }

  test("SPARK-62176: a recursive CTE without an OBJECT does not change") {
    Seq("X", "y").foreach { name =>
      val query =
        s"""WITH RECURSIVE r(c, n) AS (SELECT struct(1 AS x), 1L UNION ALL
           |  SELECT struct(1 AS $name), 2 FROM r WHERE n < 2) SELECT * FROM r""".stripMargin
      withObjectConf(noTentativeRun) {
        val e = intercept[SparkException](sql(query))
        assert(e.getCondition === "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE")
      }
      // The single-pass analyzer always accepted this.
      withObjectConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
        assert(sql(query).schema.head.dataType ===
          new StructType().add("x", IntegerType, nullable = false))
      }
    }
  }

  test("SPARK-62176: a UNION of STRUCTs with different field names around an OBJECT") {
    val left = "SELECT struct(id, object('a', id) AS o) AS s FROM range(2)"
    val right = "SELECT struct(v, object('a', v) AS p) AS s FROM VALUES (1L), (NULL) AS t(v)"
    val nullObject = "object('a', CAST(NULL AS BIGINT))"
    val values = Seq[Any](0L, 1L, 1L, null)
    withEachAnalyzer {
      Seq((left, right, "id", "o"), (right, left, "v", "p")).foreach { case (l, r, id, o) =>
        val union = s"($l UNION ALL $r)"
        val struct = StructType(Array(
          StructField(id, LongType), StructField(o, a(LongType), nullable = false)))
        checkQuery(s"SELECT s FROM $union", struct, values.map(v => Row(Row(v, Row(v)))))
        checkQuery(s"SELECT coalesce(s.$o, $nullObject) FROM $union",
          a(LongType), values.map(v => Row(Row(v))))
        checkQuery(s"SELECT CASE WHEN s.$id = 0 THEN $nullObject ELSE s.$o END FROM $union",
          a(LongType), Seq(null, 1L, 1L, null).map(v => Row(Row(v))))
        checkQuery(s"SELECT array(s.$o, $nullObject) FROM $union",
          ArrayType(a(LongType), containsNull = false),
          values.map(v => Row(Seq(Row(v), Row(null)))))
        checkQuery(
          s"SELECT array(s, named_struct('$id', CAST(NULL AS BIGINT), '$o', $nullObject)) " +
            s"FROM $union",
          ArrayType(struct, containsNull = false),
          values.map(v => Row(Seq(Row(v, Row(v)), Row(null, Row(null))))))
      }
      // A STRUCT without an OBJECT in another column has no cast, as always.
      val otherColumn = sql("SELECT struct(1 AS x) AS s, object('a', 1) AS o UNION ALL " +
        "SELECT struct(nullif(1, 1) AS y), object('a', nullif(1, 1))")
      checkDataFrame(otherColumn, new StructType().add("x", IntegerType),
        Seq(Row(Row(1), Row(1)), Row(Row(null), Row(null))))
      Seq("INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL").foreach { op =>
        checkFails(s"$left $op $right")
        checkFails(s"$right $op $left")
      }
      // The attribute names must match there, too, and so must the fields inside an OBJECT.
      checkFails(
        "SELECT struct(object('a', 1) AS x) UNION ALL SELECT struct(object('b', 1) AS y)")
      checkFails("SELECT object('a', struct(1 AS x)) UNION ALL SELECT object('a', struct(1 AS y))")
    }
  }

  test("SPARK-62176: attribute names that differ only in case at another position") {
    withTempView("l", "r") {
      withObjectConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        // The single-pass analyzer does not support a view whose query calls `object`.
        def createView(name: String, first: String, second: String): Unit = {
          val dataType =
            objectType(StructField(first, IntegerType), StructField(second, IntegerType))
          spark.createDataFrame(java.util.List.of(Row(Row(1, 2))),
            StructType(Array(StructField("o", dataType)))).createTempView(name)
        }
        createView("l", "A", "a")
        createView("r", "a", "A")
      }
      withEachAnalyzer {
        Seq("UNION ALL", "UNION", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL").foreach {
          op => Seq("true", "false").foreach { caseSensitive =>
            withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
              checkFails(s"SELECT o FROM l $op SELECT o FROM r")
              checkFails(s"SELECT o FROM r $op SELECT o FROM l")
              checkFails(s"SELECT array(o) FROM l $op SELECT array(o) FROM r")
            }
          }
        }
        checkQuery("SELECT o FROM l UNION SELECT o FROM l",
          objectType(StructField("A", IntegerType), StructField("a", IntegerType)),
          Seq(Row(Row(1, 2))))
      }
    }
  }

  test("SPARK-62176: a view stays valid when the case sensitivity changes") {
    withTempView("v") {
      withObjectConf() {
        sql("CREATE TEMPORARY VIEW v AS " +
          "SELECT object('a', 1) AS o UNION ALL SELECT object('A', 2L)")
      }
      withObjectConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        checkAnswer(sql("SELECT o.a FROM v"), Seq(Row(1), Row(2)))
      }
    }
  }

  test("SPARK-62176: union of streams") {
    withObjectConf() {
      Seq(false, true).foreach { aggregate =>
        val (left, right) = (MemoryStream[Int], MemoryStream[Option[Long]])
        val union = left.toDF().selectExpr("object('a', value) AS o")
          .union(right.toDF().selectExpr("object('a', value) AS o"))
        assert(union.schema.head.dataType === a(LongType))
        if (aggregate) {
          testStream(union.groupBy("o").count(), OutputMode.Complete)(
            AddData(left, 1, 2),
            CheckLastBatch(Row(Row(1L), 1), Row(Row(2L), 1)),
            AddData(right, Some(2L), None),
            CheckLastBatch(Row(Row(1L), 1), Row(Row(2L), 2), Row(Row(null), 1)))
        } else {
          testStream(union)(
            AddData(left, 1),
            AddData(right, Some(2L), None),
            CheckAnswer(Row(Row(1L)), Row(Row(2L)), Row(Row(null))))
        }
      }
    }
  }
}
