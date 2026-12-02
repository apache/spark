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

package org.apache.spark.graph.lib

import org.apache.spark.SparkRuntimeException
import org.apache.spark.graph.{GraphFrame, GraphFrameTestBase}
import org.apache.spark.graph.lib.AggregateMessages.{dst, edge, msg, src}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.plans.logical.Join
import org.apache.spark.sql.functions.{array_sort, avg, col, collect_list, count, first, lit, raise_error, struct, sum, to_json, when}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DoubleType, IntegerType, LongType, StructType}
import org.apache.spark.storage.StorageLevel

class AggregateMessagesSuite extends QueryTest with GraphFrameTestBase {

  import testImplicits._

  // "d" is isolated, so it receives no messages.
  private lazy val friends = GraphFrame(
    Seq(("a", 30), ("b", 40), ("c", 50), ("d", 60)).toDF("id", "age"),
    Seq(("a", "b", "friend"), ("b", "c", "follow"), ("c", "a", "friend"), ("c", "b", "friend"))
      .toDF("src", "dst", "relationship"))

  // For each vertex: the ages of its neighbors, plus 1 for every "friend" edge that it is the
  // source of.
  private val summedAges = Seq(Row("a", 91L), Row("b", 130L), Row("c", 112L))

  private lazy val numbers = GraphFrame(
    Seq((1, 30), (2, 40), (3, 50), (4, 60)).toDF("id", "att1"),
    Seq((1, 2, 4), (2, 3, 5), (1, 4, 6)).toDF("src", "dst", "att2"))

  /** Runs `agg` and `check` on its result, and checks that neither persists anything. */
  private def withResult(agg: => DataFrame)(check: DataFrame => Unit): Unit = {
    assertNoPersistedDataLeak {
      val result = agg
      assert(result.storageLevel == StorageLevel.NONE)
      check(result)
    }
  }

  private def numJoins(df: DataFrame): Int =
    df.queryExecution.analyzed.collect { case j: Join => j }.size

  test("messages to both endpoints with vertex and edge properties") {
    withResult {
      friends.aggregateMessages
        .sendToSrc(dst("age") + when(edge("relationship") === "friend", 1).otherwise(0))
        .sendToDst(src("age"))
        .agg(sum(msg).as("summedAges"))
    } { result =>
      assert(result.columns.toSeq == Seq("id", "summedAges"))
      checkAnswer(result, summedAges)
    }
    withResult {
      friends.aggregateMessages
        .sendToSrc("dst['age'] + CASE WHEN edge['relationship'] = 'friend' THEN 1 ELSE 0 END")
        .sendToDst("src['age']")
        .agg("sum(MSG) AS summedAges")
    } { result =>
      checkAnswer(result, summedAges)
    }
  }

  test("multiple message and aggregation columns") {
    val expected = Seq(Row(1, 100L, 5.0), Row(2, 80L, 4.5), Row(3, 40L, 5.0), Row(4, 30L, 6.0))
    val withAliases = () =>
      numbers.aggregateMessages
        .sendToDst(src("att1").as("att1"), edge("att2").as("att2"))
        .sendToSrc(dst("att1").as("att1"), edge("att2").as("att2"))
        .agg(sum(msg("att1")).as("sum_att1"), avg(msg("att2")).as("avg_att2"))
    val withoutAliases = () =>
      numbers.aggregateMessages
        .sendToDst(src("att1"), edge("att2"))
        .sendToSrc(dst("att1"), edge("att2"))
        .agg(sum(msg("att1")).as("sum_att1"), avg(msg("att2")).as("avg_att2"))
    val withStrings = () =>
      numbers.aggregateMessages
        .sendToDst("src['att1'] AS att1", "edge['att2'] AS att2")
        .sendToSrc("dst['att1'] AS att1", "edge['att2'] AS att2")
        .agg("sum(MSG['att1']) AS sum_att1", "avg(MSG['att2']) AS avg_att2")

    Seq(withAliases, withoutAliases, withStrings).foreach { agg =>
      withResult(agg()) { result =>
        assert(result.columns.toSeq == Seq("id", "sum_att1", "avg_att2"))
        checkColumnType(result.schema, "id", IntegerType)
        checkColumnType(result.schema, "sum_att1", LongType)
        checkColumnType(result.schema, "avg_att2", DoubleType)
        checkAnswer(result, expected)
      }
    }
  }

  test("messages to one endpoint only") {
    withResult {
      friends.aggregateMessages.sendToSrc(lit(1)).agg(count(msg).cast(IntegerType).as("outDegree"))
    } { result =>
      checkAnswer(result, friends.outDegrees)
    }
    withResult {
      friends.aggregateMessages.sendToDst(lit(1)).agg(count(msg).cast(IntegerType).as("inDegree"))
    } { result =>
      checkAnswer(result, friends.inDegrees)
    }
  }

  test("a repeated send replaces the messages") {
    withResult {
      friends.aggregateMessages
        .sendToDst(lit(100), lit(200))
        .sendToDst(lit(1))
        .agg(sum(msg).cast(IntegerType).as("inDegree"))
    } { result =>
      checkAnswer(result, friends.inDegrees)
    }
    withResult {
      friends.aggregateMessages
        .sendToSrc(lit(100), lit(200))
        .sendToSrc(lit(1))
        .agg(sum(msg).cast(IntegerType).as("outDegree"))
    } { result =>
      checkAnswer(result, friends.outDegrees)
    }
  }

  test("vertices are joined only to endpoints whose properties are referenced") {
    def joins(messages: AggregateMessages => AggregateMessages): Int = {
      var n = 0
      withResult(messages(friends.aggregateMessages).agg(count(msg))) { result =>
        n = numJoins(result)
      }
      n
    }
    assert(joins(_.sendToDst(lit(1))) == 0)
    assert(joins(_.sendToDst(edge("relationship"))) == 0)
    assert(joins(_.sendToDst(src("id")).sendToSrc(dst("id"))) == 0)
    assert(joins(_.sendToDst(src("age"))) == 1)
    assert(joins(_.sendToSrc(dst("age"))) == 1)
    assert(joins(_.sendToSrc(dst("age") + src("age"))) == 2)
    // Each direction joins only the vertices that its own messages need.
    assert(joins(_.sendToSrc(dst("age")).sendToDst(src("age"))) == 2)
    assert(joins(_.sendToSrc(dst("age")).sendToDst(lit(1))) == 1)
  }

  test("skipped joins do not change the results") {
    withResult {
      friends.aggregateMessages
        .sendToSrc(dst("id"))
        .sendToDst(src("id"))
        .agg(array_sort(collect_list(msg)).as("neighbors"))
    } { result =>
      assert(numJoins(result) == 0)
      checkAnswer(
        result,
        Seq(
          Row("a", Seq("b", "c")),
          Row("b", Seq("a", "c", "c")),
          Row("c", Seq("a", "b", "b"))))
    }
  }

  test("struct messages of the two directions are matched by field name") {
    withResult {
      numbers.aggregateMessages
        .sendToDst(src("att1").as("att1"), edge("att2").as("att2"))
        .sendToSrc(edge("att2").as("att2"), dst("att1").as("att1"))
        .agg(sum(msg("att1")).as("sum_att1"), sum(msg("att2")).as("sum_att2"))
    } { result =>
      checkAnswer(
        result,
        Seq(Row(1, 100L, 10L), Row(2, 80L, 9L), Row(3, 40L, 5L), Row(4, 30L, 6L)))
    }
    // Different names, a field missing in the messages to dst, and an extra field in them.
    val errors = Seq(
      (Seq(src("att1").as("att1")), Seq(dst("att1").as("other"))),
      (Seq(src("att1").as("att1")), Seq(dst("att1").as("att1"), edge("att2").as("att2"))),
      (Seq(src("att1").as("att1"), edge("att2").as("att2")), Seq(dst("att1").as("att1"))))
      .map { case (toDst, toSrc) =>
        val am = numbers.aggregateMessages
          .sendToDst(struct(toDst: _*))
          .sendToSrc(struct(toSrc: _*))
        intercept[AnalysisException](am.agg(count(msg))).getCondition
      }
    assert(errors == Seq("FIELD_NOT_FOUND", "FIELD_NOT_FOUND", "INCOMPATIBLE_COLUMN_TYPE"))
  }

  test("a star in a message expands to the triplet columns only") {
    withResult {
      numbers.aggregateMessages.sendToDst(struct(col("*"))).agg(first(msg).as("m"))
    } { result =>
      val fields = result.schema("m").dataType.asInstanceOf[StructType].fieldNames.toSeq
      assert(fields == Seq("src", "edge", "dst"))
      checkAnswer(
        result.select(col("id"), col("m.src.id"), col("m.edge.att2")),
        Seq(Row(2, 1, 4), Row(3, 2, 5), Row(4, 1, 6)))
    }
  }

  test("references follow the analyzer rules") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      withResult {
        friends.aggregateMessages.sendToDst(col("SRC.Age")).agg(sum(msg).as("s"))
      } { result =>
        assert(numJoins(result) == 1)
        checkAnswer(result, Seq(Row("a", 50L), Row("b", 80L), Row("c", 40L)))
      }
    }
    withResult {
      friends.aggregateMessages
        .sendToDst(to_json(src), col("src.*"))
        .agg(sum(msg("age")).as("s"))
    } { result =>
      assert(numJoins(result) == 1)
      checkAnswer(result, Seq(Row("a", 50L), Row("b", 80L), Row("c", 40L)))
    }
  }

  test("no messages") {
    checkError(
      exception = intercept[SparkRuntimeException] {
        friends.aggregateMessages.agg(sum(msg))
      },
      condition = "GRAPH_NO_MESSAGES",
      parameters = Map(
        "operation" -> "aggregateMessages",
        "methods" -> "`sendToSrc`, `sendToDst`"))
  }

  test("agg is lazy") {
    withResult {
      friends.aggregateMessages
        .sendToDst(raise_error(lit("message failed")))
        .agg(count(msg))
    } { result =>
      // The failing message is evaluated only by an action on the result.
      val e = intercept[SparkRuntimeException](result.collect())
      assert(e.getMessage.contains("message failed"))
    }
  }
}
