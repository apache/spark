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

package org.apache.spark.sql.catalyst.analysis

import java.util

import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, Literal, ScalarSubquery}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, DeleteAction, DeleteFromTable, InsertAction, InsertOnlyMerge, LocalRelation, LogicalPlan, MergeIntoTable, ReplaceData, Union, UpdateTable, WriteDelta}
import org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTable
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class RewriteRowLevelCommandSuite extends AnalysisTest {

  private def relation(supportsDeltas: Boolean): DataSourceV2Relation = {
    val properties = new util.HashMap[String, String]
    if (supportsDeltas) {
      properties.put("supports-deltas", "true")
    }
    val table = new InMemoryRowLevelOperationTable(
      "table",
      StructType(Seq(
        StructField("pk", IntegerType, nullable = false),
        StructField("value", IntegerType))),
      Array.empty,
      properties)
    DataSourceV2Relation.create(table, None, None, CaseInsensitiveStringMap.empty())
  }

  private val source = LocalRelation(
    AttributeReference("source_pk", IntegerType)(),
    AttributeReference("source_value", IntegerType)())

  private def commands(table: DataSourceV2Relation): Seq[(String, LogicalPlan)] = {
    Seq(
      "DELETE" -> DeleteFromTable(table, EqualTo(table.output.head, Literal(1))),
      "UPDATE" -> UpdateTable(table, table.output.map(attr => Assignment(attr, attr)), None),
      "MERGE" -> MergeIntoTable(
        table,
        source,
        EqualTo(table.output.head, source.output.head),
        Seq(DeleteAction(None)),
        Seq.empty,
        Seq.empty,
        false))
  }

  for (rewrittenPlanClass <- Seq(classOf[ReplaceData], classOf[WriteDelta])) {
    Seq("DELETE", "UPDATE", "MERGE").foreach { commandName =>
      test(s"$commandName preserves output attributes when rewritten as " +
          rewrittenPlanClass.getSimpleName) {
        val commandsByName = commands(relation(rewrittenPlanClass == classOf[WriteDelta])).toMap
        val original = commandsByName(commandName)
        val rewritten = original.analyze

        assert(rewrittenPlanClass.isInstance(rewritten))
        assert(rewritten.output === original.output)
      }
    }
  }

  test("group-based UPDATE with a subquery preserves output attributes") {
    withSQLConf(SQLConf.LEGACY_EMPTY_V2_WRITE_COMMAND_OUTPUT.key -> "false") {
      val table = relation(supportsDeltas = false)
      val subquery = LocalRelation(AttributeReference("id", IntegerType)())
      val original = UpdateTable(
        table,
        table.output.map(attr => Assignment(attr, attr)),
        Some(EqualTo(table.output.head, ScalarSubquery(subquery))))
      val rewritten = original.analyze

      assert(rewritten.isInstanceOf[ReplaceData])
      assert(rewritten.asInstanceOf[ReplaceData].query.isInstanceOf[Union])
      assert(rewritten.output.nonEmpty)
      assert(rewritten.output === original.output)
    }
  }

  test("insert-only MERGE preserves output attributes when rewritten as InsertOnlyMerge") {
    val table = relation(supportsDeltas = false)
    val insert = InsertAction(
      condition = None,
      assignments = table.output.zip(source.output).map { case (key, value) =>
        Assignment(key, value)
      })
    val conditionalInsert = insert.copy(condition = Some(EqualTo(source.output.head, Literal(1))))
    // One NOT MATCHED action and several take different rewrite paths.
    Seq(Seq(insert), Seq(conditionalInsert, insert)).foreach { notMatchedActions =>
      val original = MergeIntoTable(
        table,
        source,
        EqualTo(table.output.head, source.output.head),
        matchedActions = Seq.empty,
        notMatchedActions = notMatchedActions,
        notMatchedBySourceActions = Seq.empty,
        withSchemaEvolution = false)
      val rewritten = original.analyze

      assert(rewritten.isInstanceOf[InsertOnlyMerge], notMatchedActions)
      assert(rewritten.output === original.output, notMatchedActions)
    }
  }
}
