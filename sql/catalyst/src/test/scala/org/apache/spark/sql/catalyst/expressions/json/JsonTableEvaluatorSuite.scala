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

package org.apache.spark.sql.catalyst.expressions.json

import com.fasterxml.jackson.core.StreamReadConstraints
import com.fasterxml.jackson.core.exc.StreamConstraintsException

import org.apache.spark.{SparkFunSuite, TaskContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, JsonTable, JsonTableColumn, JsonTableColumnKind, JsonTableErrorMode}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, DataType, IntegerType, LongType, StringType}
import org.apache.spark.unsafe.types.UTF8String

class JsonTableEvaluatorSuite extends SparkFunSuite with SQLHelper {

  test("SPARK-62413: streamRows closes its parser when the rows run out or the task ends") {
    val evaluator = JsonTableEvaluator(Nil, explodeRoot = true)
    // One value column reading each element (`$`).
    val trie = evaluator.buildPathTrie(
      Array[Seq[PathInstruction]](Nil), include = Array(true), needsValue = Array(true))
    val json = UTF8String.fromString("[1,2,3]")

    assert(evaluator.streamRows(json, trie, numColumns = 1).get.size == 3)
    assert(!evaluator.hasOpenRowParser)

    // A consumer that stops early leaves the parser open until the task completes.
    val context = TaskContext.empty()
    TaskContext.setTaskContext(context)
    try {
      val rows = evaluator.streamRows(json, trie, numColumns = 1).get
      assert(rows.next().toSeq == Seq(JsonPathResult.Found(UTF8String.fromString("1"))))
      assert(evaluator.hasOpenRowParser)
      context.markTaskCompleted(None)
      assert(!evaluator.hasOpenRowParser)
    } finally {
      TaskContext.unset()
    }
  }

  test("SPARK-62413: spark.sql.json.jsonTable.streamRows selects how JSON_TABLE reads the rows") {
    val columns = Seq(JsonTableColumn("v", IntegerType, Some("$"), JsonTableColumnKind.Value))
    // A document over the single-pass limit is read one row at a time whatever the setting is.
    val large = "[1,2,3" + " " * JsonTableEvaluator.SinglePassMaxBytes + "]"
    for {
      streamRows <- Seq(true, false)
      json <- Seq("[1,2,3]", large)
    } {
      withSQLConf(SQLConf.JSON_TABLE_STREAM_ROWS.key -> streamRows.toString) {
        val jsonTable = JsonTable(BoundReference(0, StringType, nullable = true), "$[*]", columns,
          JsonTableErrorMode.NullOnError, Some("UTC"))
        val rows = jsonTable.eval(InternalRow(UTF8String.fromString(json))).iterator
        assert(rows.next().getInt(0) == 1)
        // Only reading the rows one at a time keeps the document's parser open after a row.
        val oneRowAtATime = streamRows || json.length > JsonTableEvaluator.SinglePassMaxBytes
        assert(jsonTable.rowEvaluator.hasOpenRowParser == oneRowAtATime,
          s"streamRows=$streamRows, ${json.length} bytes")
      }
    }
  }

  test("SPARK-62413: both settings return the rows before a value that fails only when read") {
    // Skipping either value does not fail, so each document passes the well-formedness check, and
    // only reading the second row's value fails. The exponent's document is small enough for the
    // single pass, which then hands it over to streamRows.
    val longString = "x" * (StreamReadConstraints.DEFAULT_MAX_STRING_LEN + 1)
    val documents = Seq(
      (s"""[{"v":"a"},{"v":"$longString"}]""", classOf[StreamConstraintsException]),
      ("""[{"v":"a"},{"v":1e9999999999}]""", classOf[NumberFormatException]))
    val columns = Seq(JsonTableColumn("v", StringType, Some("$.v"), JsonTableColumnKind.Value))
    for {
      (json, failure) <- documents
      streamRows <- Seq(true, false)
      errorMode <- Seq(JsonTableErrorMode.NullOnError, JsonTableErrorMode.ErrorOnError)
    } {
      withSQLConf(SQLConf.JSON_TABLE_STREAM_ROWS.key -> streamRows.toString) {
        val jsonTable = JsonTable(BoundReference(0, StringType, nullable = true), "$[*]", columns,
          errorMode, Some("UTC"))
        val clue = s"${failure.getSimpleName}, streamRows=$streamRows, $errorMode"
        val rows = jsonTable.eval(InternalRow(UTF8String.fromString(json))).iterator
        // A consumer that stops after the first row, such as a LIMIT 1, gets it.
        assert(rows.next().getUTF8String(0).toString == "a", clue)
        val e = intercept[Exception](rows.next())
        assert(failure.isInstance(e), s"$clue: got $e")
      }
    }
  }

  test("SPARK-62413: values that no column reads are skipped, even ones that fail when read") {
    val big = "x" * (StreamReadConstraints.DEFAULT_MAX_STRING_LEN + 1)
    def value(name: String, path: String, dataType: DataType = StringType): JsonTableColumn =
      JsonTableColumn(name, dataType, Some(path), JsonTableColumnKind.Value)
    def exists(name: String, path: String): JsonTableColumn =
      JsonTableColumn(name, BooleanType, Some(path), JsonTableColumnKind.Exists)
    val ordinality = JsonTableColumn("o", LongType, None, JsonTableColumnKind.Ordinality)
    val items = s"""[{"v":"a","big":"$big"},{"v":"b","n":1e9999999999}]"""
    val cases = Seq(
      (items, "$[*]", Seq(value("v", "$.v")), Seq(Seq("a"), Seq("b"))),
      // Only an EXISTS column ends at the over-limit string.
      (items, "$[*]", Seq(exists("e", "$.big")), Seq(Seq(true), Seq(false))),
      // Only an EXISTS column ends at an object that a value column reads below.
      (s"""[{"a":{"v":"x","big":"$big"}}]""", "$[*]",
        Seq(exists("ae", "$.a"), value("v", "$.a.v")), Seq(Seq(true, "x"))),
      // Only an EXISTS column ends at a scalar that a value column extends.
      (s"""[{"a":"$big"},{"a":1e9999999999}]""", "$[*]",
        Seq(exists("ae", "$.a"), value("b", "$.a.b", IntegerType)),
        Seq(Seq(true, null), Seq(true, null))),
      // Only an ordinality column: no row is read.
      (s"""[1e9999999999,"$big"]""", "$[*]", Seq(ordinality), Seq(Seq(1L), Seq(2L))),
      (s"""{"big":"$big","n":1e9999999999}""", "$", Seq(ordinality), Seq(Seq(1L))),
      (s"""{"big":"$big","id":1}""", "$", Seq(value("id", "$.id", IntegerType)), Seq(Seq(1))))
    // An over-limit string's document is too large for the single pass, so repeat each `[*]` case
    // with an oversized exponent, whose document the single pass reads.
    val exponentCases = cases.collect {
      case (json, "$[*]", columns, expected) if json.contains(big) =>
        (json.replace("\"" + big + "\"", "1e9999999999"), "$[*]", columns, expected)
    }
    for {
      (json, rowPath, columns, expected) <- cases ++ exponentCases
      streamRows <- Seq(true, false)
      errorMode <- Seq(JsonTableErrorMode.NullOnError, JsonTableErrorMode.ErrorOnError)
    } {
      withSQLConf(SQLConf.JSON_TABLE_STREAM_ROWS.key -> streamRows.toString) {
        val jsonTable = JsonTable(BoundReference(0, StringType, nullable = true), rowPath, columns,
          errorMode, Some("UTC"))
        val rows = jsonTable.eval(InternalRow(UTF8String.fromString(json))).iterator.map { row =>
          row.toSeq(columns.map(_.dataType)).map {
            case s: UTF8String => s.toString
            case v => v
          }
        }.toList
        assert(rows == expected,
          s"$rowPath ${columns.map(_.name)}, streamRows=$streamRows, $errorMode")
      }
    }
  }
}
