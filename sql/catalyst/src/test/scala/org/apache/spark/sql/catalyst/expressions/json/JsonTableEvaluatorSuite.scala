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

import org.apache.spark.{SparkFunSuite, TaskContext}
import org.apache.spark.unsafe.types.UTF8String

class JsonTableEvaluatorSuite extends SparkFunSuite {

  test("streamRows closes its parser when the rows run out or the task ends") {
    val evaluator = JsonTableEvaluator(Nil, explodeRoot = true)
    // One value column reading each element (`$`).
    val trie = evaluator.buildPathTrie(
      Array[Seq[PathInstruction]](Nil), include = Array(true), needsValue = Array(true),
      nestedPaths = Array.empty)
    val level = new JsonTableLevel(trie, columns = Array(0), nested = Array.empty)
    val json = UTF8String.fromString("[1,2,3]")

    assert(evaluator.streamRows(json, level).get.size == 3)
    assert(!evaluator.hasOpenRowParser)

    // A consumer that stops early leaves the parser open until the task completes.
    val context = TaskContext.empty()
    TaskContext.setTaskContext(context)
    try {
      val rows = evaluator.streamRows(json, level).get
      assert(rows.next().values.toSeq == Seq(JsonPathResult.Found(UTF8String.fromString("1"))))
      assert(evaluator.hasOpenRowParser)
      context.markTaskCompleted(None)
      assert(!evaluator.hasOpenRowParser)
    } finally {
      TaskContext.unset()
    }
  }
}
