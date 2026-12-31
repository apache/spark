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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.window.{WindowExec, WindowGroupLimitExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

/** Tests for the operators and functions that compare OBJECT values by hashing them. */
class SqlObjectGroupingSuite extends QueryTest with SharedSparkSession
  with AdaptiveSparkPlanHelper {

  // The aggregate implementations and evaluation modes that a grouping key can go through.
  private val aggregatePaths: Seq[(String, Seq[(String, String)])] = Seq(
    "hash aggregate with codegen" -> Seq(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString),
    "hash aggregate without codegen" -> Seq(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString),
    "hash aggregate with sort fallback" -> Seq(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      "spark.sql.TungstenAggregate.testFallbackStartsAt" -> "0, 1"),
    "object hash aggregate" -> Seq("spark.sql.test.forceApplyObjectHashAggregate" -> "true"),
    "sort aggregate" -> Seq(
      SQLConf.USE_HASH_AGG.key -> "false", SQLConf.USE_OBJECT_HASH_AGG.key -> "false"))

  private def withObjectConf(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = Seq(
      SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "3")
    withSQLConf(conf ++ pairs: _*)(f)
  }

  private def onEachPath(f: => Unit): Unit = aggregatePaths.foreach { case (name, conf) =>
    withClue(s"$name: ")(withObjectConf(conf: _*)(f))
  }

  // The codegen modes that a window query runs in.
  private val windowPaths: Seq[(String, Seq[(String, String)])] = Seq(
    "whole-stage and expression codegen" -> Seq(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString),
    "no whole-stage or expression codegen" -> Seq(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString))

  private def onEachWindowPath(f: => Unit): Unit = {
    for ((name, conf) <- windowPaths; adaptive <- Seq("true", "false")) {
      withClue(s"$name, adaptive execution $adaptive: ") {
        withObjectConf(conf :+ (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive): _*)(f)
      }
    }
  }

  /** Creates a view with the columns `id` and `o`, where `o` is `expr` over `id`. */
  private def withObjects(numRows: Int, expr: String)(f: => Unit): Unit = {
    withTempView("t") {
      withObjectConf() {
        spark.range(0, numRows, 1, 2).selectExpr("CAST(id AS INT) AS id")
          .selectExpr("id", s"$expr AS o").createOrReplaceTempView("t")
      }
      f
    }
  }

  test("SPARK-62162: GROUP BY and DISTINCT compare OBJECT values by their attributes") {
    withObjects(6,
        "IF(id = 5, NULL, object('a', id % 2, 's', IF(id % 2 = 0, NULL, 'x')))") {
      onEachPath {
        val grouped = sql("SELECT o, count(*), sum(id) FROM t GROUP BY o")
        checkAnswer(grouped, Seq(Row(Row(0, null), 3, 6), Row(Row(1, "x"), 2, 4), Row(null, 1, 5)))
        assert(grouped.schema.head.dataType === SqlObjectType(Array(
          StructField("a", IntegerType, nullable = false), StructField("s", StringType))))
        checkAnswer(sql("SELECT DISTINCT o FROM t"),
          Seq(Row(Row(0, null)), Row(Row(1, "x")), Row(null)))
        checkAnswer(spark.table("t").select("o").dropDuplicates("o"),
          Seq(Row(Row(0, null)), Row(Row(1, "x")), Row(null)))
        checkAnswer(sql("SELECT count(DISTINCT o) FROM t"), Row(2))
        checkAnswer(
          sql("SELECT count(DISTINCT o), count(DISTINCT id % 3), sum(id) FROM t"), Row(2, 3, 15))
        checkAnswer(
          sql("SELECT o.a, count(*) FROM t GROUP BY o HAVING o.s = 'x'"), Row(1, 2))
        checkAnswer(
          sql("SELECT o, grouping(o), count(*) FROM t GROUP BY ROLLUP (o)"),
          Seq(Row(Row(0, null), 0, 3), Row(Row(1, "x"), 0, 2), Row(null, 0, 1), Row(null, 1, 6)))
      }
    }
  }

  test("SPARK-62162: GROUP BY compares nested and empty OBJECT values") {
    Seq(
      "object('n', object('a', id % 2))" -> Seq(Row(Row(0)), Row(Row(1))),
      "array(object('a', id % 2), NULL)" -> Seq(Seq(Row(0), null), Seq(Row(1), null)),
      "named_struct('o', object('a', id % 2))" -> Seq(Row(Row(0)), Row(Row(1)))
    ).foreach { case (expr, keys) =>
      withObjects(4, expr) {
        onEachPath {
          checkAnswer(sql("SELECT o, count(*) FROM t GROUP BY o"), keys.map(Row(_, 2)))
        }
      }
    }
    withObjects(4, "object()") {
      onEachPath {
        checkAnswer(sql("SELECT o, count(*) FROM t GROUP BY o"), Row(Row(), 4))
      }
    }
  }

  test("SPARK-62164: PARTITION BY has the same groups as GROUP BY") {
    val nan1 = java.lang.Double.longBitsToDouble(0x7ff8000000000000L)
    val nan2 = java.lang.Double.longBitsToDouble(0x7ff8000000000001L)
    val rows = Seq[(Long, Option[Int], Double, String)](
      (0, Some(0), 0.0, "a"), (1, Some(0), -0.0, "A"), (2, Some(0), 0.0, "a"),
      (3, Some(1), nan1, "b"), (4, Some(1), nan2, "B"),
      (5, None, 1.0, null), (6, None, 1.0, null),
      (7, Some(9), 9.0, "null"), (8, Some(9), 8.0, "null"))
    // The first row of the partition of each row
    val first = Seq(0L, 0L, 0L, 3L, 3L, 5L, 5L, 7L, 7L)
    val attributes = "'a', a, 'n', object('d', d), 'l', array(s COLLATE UTF8_LCASE), 'e', object()"
    Seq(
      s"object($attributes)",
      s"array(object($attributes))",
      s"named_struct('o', object($attributes))").foreach { expr =>
      withTempView("t") {
        withObjectConf() {
          spark.createDataFrame(spark.sparkContext.parallelize(rows, 4)).toDF("id", "a", "d", "s")
            .selectExpr("id", s"IF(s = 'null', NULL, $expr) AS o").createOrReplaceTempView("t")
        }
        onEachWindowPath {
          withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
              SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
            val ids = rows.map(_._1)
            checkAnswer(
              sql("SELECT id, min(id) OVER (PARTITION BY o), " +
                "row_number() OVER (PARTITION BY o ORDER BY id), " +
                "count(*) OVER (PARTITION BY o, id % 2), count(*) OVER (PARTITION BY object()) " +
                "FROM t"),
              ids.map { id =>
                val group = ids.filter(other => first(other.toInt) == first(id.toInt))
                Row(id, group.min, group.indexOf(id) + 1, group.count(_ % 2 == id % 2), 9)
              })
            // The rows of a partition are limited before the shuffle.
            val top = sql("SELECT id FROM (SELECT id, " +
              "row_number() OVER (PARTITION BY o ORDER BY id) AS rn FROM t) WHERE rn = 1")
            checkAnswer(top, first.distinct.map(Row(_)))
            assert(collect(top.queryExecution.executedPlan) {
              case limit: WindowGroupLimitExec => limit
            }.nonEmpty)
          }
        }
      }
    }
  }

  test("SPARK-62164: aggregates over a window with an OBJECT as key and as value") {
    withObjects(6, "object('a', id % 2, 'b', object('c', id))") {
      onEachWindowPath {
        checkAnswer(
          sql("SELECT id, min(o) OVER w, max(o) OVER w FROM t " +
            "WINDOW w AS (PARTITION BY object('a', o.a) ORDER BY o " +
            "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"),
          (0 until 6).map { id =>
            val start = if (id < 2) id else id - 2
            Row(id, Row(id % 2, Row(start)), Row(id % 2, Row(id)))
          })
      }
    }
  }

  test("SPARK-62164: the first row of a partition without a window") {
    // An IF over 0.0D and -0.0D would not do: the optimizer replaces it with one of the two.
    withObjects(6, "object('d', -(id % 2) * 0.0D, 's', CAST(id DIV 4 AS STRING))") {
      onEachWindowPath {
        checkAnswer(
          sql("SELECT id FROM t WHERE CAST(o.d AS STRING) = '-0.0'"), Seq(Row(1), Row(3), Row(5)))
        val first = sql("SELECT id FROM (SELECT id, " +
          "row_number() OVER (PARTITION BY o ORDER BY id) AS rn FROM t) WHERE rn = 1")
        checkAnswer(first, Seq(Row(0), Row(4)))
        // WindowGroupLimitExec alone gives the result, so it must not split a partition.
        val plan = first.queryExecution.executedPlan
        assert(collect(plan) { case limit: WindowGroupLimitExec => limit }.nonEmpty)
        assert(collect(plan) { case window: WindowExec => window }.isEmpty)
      }
    }
  }

  test("SPARK-62164: a condition on an OBJECT key does not split a partition") {
    withTempView("t", "u") {
      withObjectConf() {
        spark.range(4).selectExpr("id", "-(id % 2) * 0.0D AS d", "IF(id % 2 = 0, 'a', 'A') AS s")
          .selectExpr("id", "object('d', d) AS d", "object('s', s COLLATE UTF8_LCASE) AS s")
          .createOrReplaceTempView("t")
        spark.range(1).selectExpr("'-0.0' AS d2", "65 AS s2").createOrReplaceTempView("u")
      }
      onEachWindowPath {
        Seq("d" -> "CAST(d.d AS STRING)", "s" -> "ascii(s.s)").foreach { case (key, value) =>
          val window = s"(SELECT id, $key, count(*) OVER (PARTITION BY $key) AS c FROM t)"
          val literal = if (key == "d") "'-0.0'" else "65"
          Seq(
            s"WHERE $value = $literal" -> Seq(1, 3),
            s"WHERE $value IN (SELECT ${key}2 FROM u)" -> Seq(1, 3),
            s"WHERE $value NOT IN (SELECT ${key}2 FROM u)" -> Seq(0, 2),
            // Unlike the joins that the subqueries become, these are moved by the optimizer.
            s"LEFT SEMI JOIN u ON $value = ${key}2" -> Seq(1, 3),
            s"LEFT ANTI JOIN u ON $value = ${key}2" -> Seq(0, 2)).foreach { case (clause, ids) =>
            withClue(s"$clause: ") {
              checkAnswer(sql(s"SELECT id, c FROM $window $clause"), ids.map(Row(_, 4)))
            }
          }
        }
      }
    }
  }

  test("SPARK-62164: PARTITION BY a user-defined type that is stored as an OBJECT") {
    val udt = new ExampleObjectUDT
    val schema = new StructType()
      .add("id", IntegerType).add("u", udt).add("l", ArrayType(udt)).add("s", ExampleStructUDT)
    withTempView("t") {
      withObjectConf() {
        val rows = spark.sparkContext.parallelize(Seq(0.0, -0.0, 1.0), 3).zipWithIndex().map {
          case (d, id) =>
            val value = InternalRow(1, d)
            InternalRow(id.toInt, value, new GenericArrayData(Array[Any](value)), value)
        }
        spark.internalCreateDataFrame(rows, schema).createOrReplaceTempView("t")
      }
      onEachWindowPath {
        // Without generated code, an array of a user-defined type cannot be sorted.
        val withCodegen = SQLConf.get.getConf(SQLConf.CODEGEN_FACTORY_MODE) !=
          CodegenObjectFactoryMode.NO_CODEGEN
        (Seq("u", "s") ++ Option.when(withCodegen)("l")).foreach { key =>
          withClue(s"$key: ") {
            checkAnswer(sql(s"SELECT id, count(*) OVER (PARTITION BY $key) FROM t"),
              Seq(Row(0, 2), Row(1, 2), Row(2, 1)))
            // The window is still there: WindowGroupLimitExec compares the bytes of the keys.
            val first = sql("SELECT id FROM (SELECT id, " +
              s"row_number() OVER (PARTITION BY $key ORDER BY id) AS rn FROM t) WHERE rn = 1")
            checkAnswer(first, Seq(Row(0), Row(2)))
            assert(collect(first.queryExecution.executedPlan) {
              case window: WindowExec => window
            }.nonEmpty)
          }
        }
      }
    }
  }

  test("SPARK-62162: grouping normalizes FLOAT and DOUBLE attributes") {
    Seq(
      "object('d', d, 'f', CAST(d AS FLOAT))",
      "object('n', object('d', array(d)))",
      "array(object('d', d))").foreach { expr =>
      withTempView("t") {
        withObjectConf() {
          // An IF over 0.0 and -0.0 would not do: the optimizer replaces it with one of the two.
          sql(s"SELECT $expr AS o FROM VALUES (0.0D), (-0.0D), (0.0D) AS v(d)")
            .createOrReplaceTempView("t")
        }
        onEachPath {
          Seq("SELECT count(*) FROM (SELECT o FROM t GROUP BY o)",
              "SELECT count(DISTINCT o) FROM t",
              "SELECT size(collect_set(o)) FROM t",
              "SELECT size(collect_union(array(o))) FROM t").foreach { query =>
            withClue(s"$expr, $query: ")(checkAnswer(sql(query), Row(1)))
          }
        }
      }
    }
  }

  test("SPARK-62162: normalizing FLOAT and DOUBLE attributes keeps the type of an OBJECT") {
    withTempView("k") {
      withObjectConf() {
        // `s` is nullable and its field is not. Normalizing `s` makes the field nullable.
        spark.range(3).selectExpr("id", "IF(id = 9, NULL, named_struct('d', id * 0.0D)) AS s")
          .createOrReplaceTempView("k")
      }
      onEachPath {
        checkAnswer(sql("SELECT count(DISTINCT IF(id = 2, NULL, object('s', s))) FROM k"), Row(1))
        checkAnswer(sql("SELECT count(DISTINCT array(object('s', s), NULL)) FROM k"), Row(1))
        checkAnswer(
          sql("""SELECT count(*) FROM k a JOIN k b
              |ON IF(a.id = 1, NULL, object('s', a.s)) = object('s', b.s)""".stripMargin),
          Row(6))
      }
    }
  }

  test("SPARK-62162: grouping compares MAP attributes regardless of the entry order") {
    val entries = "IF(id = 0, map('a', 1, 'b', 2), map('b', 2, 'a', 1))"
    Seq(s"object('m', $entries)", s"array(object('m', $entries))",
        s"IF(id = 2, NULL, object('n', object('m', $entries)))").foreach { expr =>
      withObjects(3, expr) {
        onEachPath {
          val groups = if (expr.contains("NULL")) 2 else 1
          checkAnswer(sql("SELECT count(*) FROM (SELECT o FROM t GROUP BY o)"), Row(groups))
          checkAnswer(sql("SELECT count(DISTINCT o) FROM t"), Row(1))
        }
      }
    }
  }

  test("SPARK-62162: sorting the entries of a MAP keeps the type of an OBJECT") {
    withTempView("k") {
      withObjectConf() {
        // `s` is nullable and its field is not.
        sql("""SELECT id, IF(id = 9, NULL, named_struct('m', m)) AS s
            |FROM VALUES (0, map('a', 1, 'b', 2)), (1, map('b', 2, 'a', 1)) AS v(id, m)
            |""".stripMargin).createOrReplaceTempView("k")
      }
      onEachPath {
        Seq("s", "array(s)").foreach { key =>
          withClue(s"$key: ")(checkAnswer(
            sql(s"SELECT IF(count(*) > 5, NULL, object('w', $key)) IS NULL FROM k GROUP BY $key"),
            Row(false)))
        }
      }
    }
  }

  test("SPARK-62162: grouping compares STRING attributes under their collation") {
    val lcase = "CAST(IF(id = 0, 'A', 'a') AS STRING COLLATE UTF8_LCASE)"
    Seq(s"object('s', $lcase)", s"object('n', array(object('s', $lcase)))").foreach { expr =>
      withObjects(3, expr) {
        onEachPath {
          Seq("SELECT count(*) FROM (SELECT o FROM t GROUP BY o)",
              "SELECT count(DISTINCT o) FROM t",
              "SELECT size(collect_set(o)) FROM t",
              "SELECT approx_count_distinct(o) FROM t").foreach { query =>
            withClue(s"$expr, $query: ")(checkAnswer(sql(query), Row(1)))
          }
        }
      }
    }
    // 'b' is the most frequent value only when 'b' and 'B' count as one; otherwise 'a' is.
    withObjects(7, "object('s', CAST(substr('aaabBbB', id + 1, 1) AS STRING COLLATE UTF8_LCASE))") {
      onEachPath {
        checkAnswer(sql("SELECT lower(mode(o).s) FROM t"), Row("b"))
      }
    }
  }

  test("SPARK-62162: aggregate functions that deduplicate OBJECT values") {
    withObjects(5, "IF(id = 4, NULL, object('a', id % 2, 'b', object('c', 'x')))") {
      onEachPath {
        checkAnswer(sql("SELECT size(collect_set(o)), approx_count_distinct(o) FROM t"), Row(2, 2))
        checkAnswer(sql("SELECT mode(o) FROM t WHERE id <> 1"), Row(Row(0, Row("x"))))
        checkAnswer(sql("SELECT size(collect_union(array(o, o))) FROM t"), Row(2))
      }
    }
  }

  test("SPARK-62162: aggregate functions compare VARIANT attributes by value") {
    val variant = "parse_json(IF(id = 0, '1.0', '1'))"
    withObjects(3, s"IF(id = 2, NULL, object('v', $variant, 'n', id * 0))") {
      onEachPath {
        checkAnswer(sql("SELECT size(collect_set(o)) FROM t"), Row(1))
        checkAnswer(sql("SELECT size(collect_union(array(o))) FROM t"), Row(1))
        checkAnswer(sql("SELECT to_json(mode(o).v) FROM t"), Row("1"))
        Seq("SELECT count(*) FROM t GROUP BY o" -> "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE",
            "SELECT DISTINCT o FROM t" -> "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE")
            .foreach { case (query, condition) =>
          assert(intercept[AnalysisException](sql(query)).getCondition === condition)
        }
      }
    }
  }

  test("SPARK-62162: set operations and repartitioning on OBJECT values") {
    withObjects(6, "IF(id = 5, NULL, object('a', id % 3))") {
      onEachPath {
        checkAnswer(sql("SELECT o FROM t UNION SELECT o FROM t"),
          Seq(Row(Row(0)), Row(Row(1)), Row(Row(2)), Row(null)))
        checkAnswer(sql("SELECT o FROM t INTERSECT SELECT o FROM t WHERE id >= 4"),
          Seq(Row(Row(1)), Row(null)))
        checkAnswer(sql("SELECT o FROM t EXCEPT SELECT o FROM t WHERE id >= 4"),
          Seq(Row(Row(0)), Row(Row(2))))
        // Equal values are in the same partition. Adaptive execution would merge the small
        // partitions into one.
        withSQLConf(SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
          val partitions =
            "SELECT o, spark_partition_id() AS p FROM (SELECT o FROM t DISTRIBUTE BY o)"
          assert(sql(s"SELECT DISTINCT p FROM ($partitions)").count() > 1)
          checkAnswer(
            sql(s"SELECT o, count(DISTINCT p) FROM ($partitions) GROUP BY o"),
            Seq(Row(Row(0), 1), Row(Row(1), 1), Row(Row(2), 1), Row(null, 1)))
        }
      }
    }
  }
}

/** A user-defined type whose values are stored as STRUCT values with a DOUBLE. */
private object ExampleStructUDT extends UserDefinedType[InternalRow] {
  override def sqlType: DataType = new StructType().add("x", IntegerType).add("d", DoubleType)
  override def serialize(obj: InternalRow): InternalRow = obj
  override def deserialize(datum: Any): InternalRow = datum.asInstanceOf[InternalRow]
  override def userClass: Class[InternalRow] = classOf[InternalRow]
}
