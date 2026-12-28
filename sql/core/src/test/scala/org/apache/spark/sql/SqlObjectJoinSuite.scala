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

import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain, CodegenObjectFactoryMode}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec, ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/** Tests for joins with OBJECT values as keys. */
class SqlObjectJoinSuite extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {

  private val joins: Seq[(String, Class[_ <: BaseJoinExec])] = Seq(
    "BROADCAST" -> classOf[BroadcastHashJoinExec],
    "SHUFFLE_HASH" -> classOf[ShuffledHashJoinExec],
    "MERGE" -> classOf[SortMergeJoinExec])

  private def withObjectConf(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = Seq(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.OPTIMIZE_NULL_AWARE_ANTI_JOIN.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "3")
    withSQLConf(conf ++ pairs: _*)(f)
  }

  private def withAndWithoutCodegen(f: => Unit): Unit = {
    Seq("true" -> CodegenObjectFactoryMode.CODEGEN_ONLY,
        "false" -> CodegenObjectFactoryMode.NO_CODEGEN).foreach { case (wholeStage, mode) =>
      withClue(s"$mode: ")(withObjectConf(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
        SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString)(f))
    }
  }

  /** Creates the views `t` and `u` with the columns `id` and `o` from queries that return them. */
  private def withViews(t: String, u: String)(f: => Unit): Unit = {
    withTempView("t", "u") {
      withObjectConf() {
        sql(t).repartition(2).createOrReplaceTempView("t")
        sql(u).repartition(2).createOrReplaceTempView("u")
      }
      f
    }
  }

  /** Checks `query` with every kind of join, where it contains `HINT` for the hint of the join. */
  private def checkJoin(query: String, expected: Seq[Row]): Unit = withAndWithoutCodegen {
    joins.foreach { case (hint, joinClass) =>
      withClue(s"$hint, $query: ") {
        val df = sql(query.replace("HINT", s"/*+ $hint(r) */"))
        checkAnswer(df, expected)
        val found = collect(df.queryExecution.executedPlan) { case j: BaseJoinExec => j }
        assert(found.map(_.getClass) === Seq(joinClass), df.queryExecution)
        assert(found.head.leftKeys.nonEmpty && found.head.condition.isEmpty, df.queryExecution)
      }
    }
  }

  private def checkEqualities(equal: Seq[(Int, Int)], bothNull: (Int, Int)): Unit = {
    val rows = equal.map { case (l, r) => Row(l, r) }
    checkJoin("SELECT HINT l.id, r.id FROM t l JOIN u r ON l.o = r.o", rows)
    checkJoin("SELECT HINT l.id, r.id FROM t l JOIN u r ON l.o <=> r.o",
      rows :+ Row(bothNull._1, bothNull._2))
  }

  test("SPARK-62163: keys with FLOAT and DOUBLE attributes and NULL values") {
    // The second NaN has other bits than the first one.
    val nan = java.lang.Double.longBitsToDouble(0x7ff8000000000001L)
    withTempView("v") {
      import testImplicits._
      Seq((0, Some(-0.0D)), (1, Some(0.0D)), (2, Some(Double.NaN)), (3, Some(nan)),
        (4, Some(2.0D)), (5, None), (6, Some(1.0D))).toDF("id", "d").createOrReplaceTempView("v")
      val query = "SELECT id, IF(id = 6, NULL, object('n', object('d', d, 'f', float(d)))) AS o " +
        "FROM v"
      withViews(query, query) {
        checkEqualities(
          Seq((0, 0), (0, 1), (1, 0), (1, 1), (2, 2), (2, 3), (3, 2), (3, 3), (4, 4), (5, 5)),
          bothNull = (6, 6))
      }
    }
  }

  test("SPARK-62163: keys whose attributes differ in name case, type and nullability") {
    withViews(
        """SELECT id, IF(id = 3, NULL, object('a', id, 'b', 'x')) AS o
          |FROM VALUES (1), (2), (3) v(id)""".stripMargin,
        """SELECT id, IF(id = 3, NULL, object('A', IF(id = 2, NULL, bigint(id)), 'B', 'x')) AS o
          |FROM VALUES (1), (2), (3) v(id)""".stripMargin) {
      checkEqualities(Seq((1, 1)), bothNull = (3, 3))
    }
  }

  test("SPARK-62163: keys whose nullability changes on one side in the optimizer") {
    val query = "SELECT id, CAST(id AS INT) AS o FROM range(1, 4)"
    withViews(query, query) {
      // The first IF is simplified to a value that is NOT NULL.
      val left = "object('a', IF(1 = 1, l.id, NULL))"
      val right = "object('a', IF(r.id = 1, NULL, r.id))"
      Seq(s"$left = $right", s"$right = $left", s"array($left) = array($right)",
          s"$left <=> $right").foreach { condition =>
        checkJoin(s"SELECT HINT l.id, r.id FROM t l JOIN u r ON $condition",
          Seq(Row(2, 2), Row(3, 3)))
      }
    }
  }

  test("SPARK-62163: keys with collated attributes") {
    // Only the strings `c` need a collation key, at two levels of the OBJECT.
    def query(value: String, number: String): String =
      s"""SELECT id, IF(id = 4, NULL, object('i', $number, 's', 'x', 'n', object(
         |  'c', IF(id = 3, NULL, '$value') COLLATE UTF8_LCASE,
         |  'l', array(named_struct('c', '$value' COLLATE UTF8_LCASE))))) AS o
         |FROM VALUES (1), (2), (3), (4) v(id)""".stripMargin
    // A sort-merge join does not support that the code of a key is split into several methods,
    // which an assertion checks in tests. This is also so for a STRUCT.
    withSQLConf(SQLConf.CODEGEN_METHOD_SPLIT_THRESHOLD.key -> "1000000") {
      // In the second case, one side is cast to the common type.
      Seq("id", "IF(id = 9, NULL, bigint(id))").foreach { number =>
        withViews(query("a", "id"), query("A", number)) {
          checkEqualities(Seq((1, 1), (2, 2), (3, 3)), bothNull = (4, 4))
        }
      }
    }
  }

  test("SPARK-62163: keys without attributes, and OBJECT values nested in other types") {
    val empty = "SELECT id, IF(id = 2, NULL, object()) AS o FROM VALUES (1), (2) v(id)"
    withViews(empty, empty)(checkEqualities(Seq((1, 1)), bothNull = (2, 2)))

    val query = "SELECT id, IF(id = 3, NULL, object('a', id)) AS o FROM VALUES (1), (2), (3) v(id)"
    withViews(query, query) {
      Seq("array(l.o) = array(r.o)", "struct(l.o) = struct(r.o)", "array(l.o) <=> array(r.o)",
          "struct(l.o) <=> struct(r.o)").foreach { condition =>
        checkJoin(s"SELECT HINT l.id, r.id FROM t l JOIN u r ON $condition",
          Seq(Row(1, 1), Row(2, 2), Row(3, 3)))
      }
    }
  }

  test("SPARK-62163: join types") {
    def query(ids: String): String =
      s"SELECT id, IF(id = 9, NULL, object('a', id)) AS o FROM VALUES $ids v(id)"
    withViews(query("(1), (2), (9)"), query("(2), (3), (9)")) {
      Seq(
        "LEFT JOIN" -> Seq(Row(1, null), Row(2, 2), Row(9, null)),
        "RIGHT JOIN" -> Seq(Row(2, 2), Row(null, 3), Row(null, 9)),
        "FULL JOIN" -> Seq(Row(1, null), Row(2, 2), Row(9, null), Row(null, 3), Row(null, 9))
      ).foreach { case (join, expected) =>
        val select = s"l.id, r.id FROM t l $join u r ON l.o = r.o"
        // A side whose rows are all returned can't be broadcast.
        if (join == "LEFT JOIN") checkJoin(s"SELECT HINT $select", expected)
        withAndWithoutCodegen(checkAnswer(sql(s"SELECT $select"), expected))
      }
      checkJoin("SELECT HINT l.id FROM t l LEFT SEMI JOIN u r ON l.o = r.o", Seq(Row(2)))
      checkJoin("SELECT HINT l.id FROM t l LEFT ANTI JOIN u r ON l.o = r.o",
        Seq(Row(1), Row(9)))
      checkJoin("SELECT HINT o FROM t l JOIN u r USING (o)", Seq(Row(Row(2))))
    }
  }

  test("SPARK-62163: IN, NOT IN and EXISTS subqueries") {
    def query(ids: String): String =
      s"SELECT id, IF(id = 9, NULL, object('a', id * -0.0D, 'b', id)) AS o FROM VALUES $ids v(id)"
    withViews(query("(1), (2), (9)"), query("(2), (3), (9)")) {
      withAndWithoutCodegen {
        checkAnswer(sql("SELECT id FROM t WHERE o IN (SELECT o FROM u)"), Row(2))
        checkAnswer(sql("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.o = t.o)"), Row(2))
        checkAnswer(sql("SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.o = t.o)"),
          Seq(Row(1), Row(9)))
        // A NULL in the subquery gives NULL for every value that is not in it.
        checkAnswer(sql("SELECT id FROM t WHERE o NOT IN (SELECT o FROM u)"), Nil)
        val notIn = sql("SELECT id FROM t WHERE o NOT IN (SELECT o FROM u WHERE id <> 9)")
        checkAnswer(notIn, Row(1))
        assert(collect(notIn.queryExecution.executedPlan) {
          case j: BroadcastHashJoinExec if j.isNullAwareAntiJoin => j
        }.size === 1, notIn.queryExecution)
      }
    }
  }

  test("SPARK-62163: a runtime filter on a key keeps the matching rows") {
    withTable("fact", "dim") {
      withObjectConf(
          SQLConf.RUNTIME_BLOOM_FILTER_ENABLED.key -> "true",
          SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "0",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        spark.range(100).selectExpr("id", "IF(id = 0, -0.0D, double(id)) AS d")
          .write.saveAsTable("fact")
        spark.range(10).selectExpr("id", "double(id) AS d", "id % 2 AS p").write.saveAsTable("dim")
        val df = sql(
          """SELECT f.id, m.id FROM (SELECT id, object('d', d) AS o FROM fact) f
            |JOIN (SELECT id, object('d', d) AS o FROM dim WHERE p = 0) m ON f.o = m.o
            |""".stripMargin)
        checkAnswer(df, Seq(0L, 2L, 4L, 6L, 8L).map(id => Row(id, id)))
        assert(df.queryExecution.optimizedPlan.exists(_.expressions.exists(
          _.exists(_.isInstanceOf[BloomFilterMightContain]))), df.queryExecution)
      }
    }
  }

  test("SPARK-62163: a MAP attribute cannot be compared in a join") {
    withViews("SELECT 1 AS id, object('m', map('k', 1)) AS o",
        "SELECT 1 AS id, object('m', map('k', 1)) AS o") {
      withObjectConf() {
        Seq("=", "<=>").foreach { op =>
          val e = intercept[AnalysisException](sql(s"SELECT * FROM t l JOIN u r ON l.o $op r.o"))
          assert(e.getCondition === "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE")
        }
      }
    }
  }
}
