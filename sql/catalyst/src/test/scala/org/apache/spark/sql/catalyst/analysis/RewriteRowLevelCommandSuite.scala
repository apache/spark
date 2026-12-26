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

import org.apache.spark.sql.catalyst.ProjectingInternalRow
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, EqualTo, Literal, ScalarSubquery}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, DeleteAction, DeleteFromTable, Expand, InsertAction, InsertOnlyMerge, LocalRelation, LogicalPlan, MergeIntoTable, ReplaceData, Union, UpdateTable, WriteDelta}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.RowDeltaUtils.{INSERT_OPERATION, OPERATION_COLUMN, UPDATE_OPERATION}
import org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTable
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class RewriteRowLevelCommandSuite extends AnalysisTest {

  private def relation(
      supportsDeltas: Boolean,
      schema: StructType = StructType(Seq(
        StructField("pk", IntegerType, nullable = false),
        StructField("value", IntegerType))),
      extraProperties: Map[String, String] = Map.empty): DataSourceV2Relation = {
    val properties = new util.HashMap[String, String]
    if (supportsDeltas) {
      properties.put("supports-deltas", "true")
    }
    extraProperties.foreach { case (key, value) => properties.put(key, value) }
    val table = new InMemoryRowLevelOperationTable("table", schema, Array.empty, properties)
    DataSourceV2Relation.create(table, None, None, CaseInsensitiveStringMap.empty())
  }

  // a delta table without data columns, whose row ID is the metadata column `_partition`, as it
  // has no data column to be one; the column-update split fixture accepts such a row ID for any
  // command
  private def deltaRelationWithoutColumns: DataSourceV2Relation = relation(
    supportsDeltas = true,
    schema = StructType(Nil),
    extraProperties = Map("column-update-split-row-id" -> "_partition"))

  // the name and nullability of each field of a projection, if any
  private type Layout = Option[Seq[(String, Boolean)]]

  private object ProjectionBuilder extends RewriteRowLevelCommand {
    override def apply(plan: LogicalPlan): LogicalPlan = plan

    // the row, column update and updated row layouts of the ReplaceData and WriteDelta
    // projections of a plan
    def layouts(
        plan: LogicalPlan,
        rowAttrs: Seq[Attribute],
        columnUpdateAttrs: Option[Seq[Attribute]]): Seq[(Layout, Layout, Layout)] = {
      def layout(projection: Option[ProjectingInternalRow]): Layout =
        projection.map(_.schema.fields.toSeq.map(field => field.name -> field.nullable))
      val replace = buildReplaceDataProjections(plan, rowAttrs, Nil, columnUpdateAttrs)
      val rowIdAttrs = rowAttrs.take(1)
      val delta =
        buildWriteDeltaProjections(plan, Some(rowAttrs), rowIdAttrs, Nil, columnUpdateAttrs)
      Seq(replace, delta).map { p =>
        (layout(p.rowProjection), layout(p.columnUpdateProjection), layout(p.updatedRowProjection))
      }
    }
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

  test("SPARK-63100: DELETE and delete-only MERGE resolve on a table without data columns, where " +
    "every write but a delta DELETE needs a row projection") {
    def deleteOnlyCommands(table: DataSourceV2Relation): Seq[LogicalPlan] = Seq(
      DeleteFromTable(table, EqualTo(Literal(1), Literal(0))),
      MergeIntoTable(
        table,
        source,
        EqualTo(Literal(1), Literal(1)),
        Seq(DeleteAction(None)),
        Seq.empty,
        Seq.empty,
        false))
    // copied rows are written through the row projection, even without data columns
    val groupTable = relation(supportsDeltas = false, schema = StructType(Nil))
    deleteOnlyCommands(groupTable).foreach { original =>
      original.analyze match {
        case write: ReplaceData =>
          assert(write.projections.rowProjection.isDefined, original)
          val withoutRows = write.projections.copy(rowProjection = None)
          assert(!write.copy(projections = withoutRows).outputResolved, original)
        case other =>
          fail(s"expected ReplaceData: $other")
      }
    }
    val Seq(delete, merge) = deleteOnlyCommands(deltaRelationWithoutColumns).map(_.analyze)
    assert(delete.isInstanceOf[WriteDelta], delete)
    merge match {
      case write: WriteDelta =>
        // the rewrite gives every delta MERGE a row projection, even a delete-only one
        assert(write.projections.rowProjection.isDefined)
        val withoutRows = write.projections.copy(rowProjection = None)
        assert(!write.copy(projections = withoutRows).outputResolved)
      case other =>
        fail(s"expected WriteDelta: $other")
    }
  }

  test("SPARK-63100: only a column update limits the row projection to inserted rows") {
    val pk = AttributeReference("pk", IntegerType, nullable = false)()
    val salary = AttributeReference("salary", IntegerType)()
    val dep = AttributeReference("dep", StringType)()
    val read = LocalRelation(pk, salary, dep)
    val output = AttributeReference(OPERATION_COLUMN, IntegerType, nullable = false)() +:
      read.output.map(_.newInstance())
    // `pk` is null only in the inserted row and `salary` only in the updated row, so the
    // nullability of each projection shows which rows it reads
    val update = Seq(Literal(UPDATE_OPERATION), pk, Literal(null, IntegerType), dep)
    val insert = Seq(Literal(INSERT_OPERATION), Literal(null, IntegerType), Literal(7), dep)
    val inserted = Some(Seq("pk" -> true, "salary" -> false, "dep" -> true))
    val updated = Some(Seq("pk" -> false, "salary" -> true))
    val allRows = Some(Seq("pk" -> true, "salary" -> true, "dep" -> true))

    val withInsert = Expand(Seq(update, insert), output, read)
    assert(ProjectionBuilder.layouts(withInsert, read.output, Some(Seq(pk, salary))) ==
      Seq.fill(2)((inserted, updated, updated)))
    val updateOnly = Expand(Seq(update), output, read)
    assert(ProjectionBuilder.layouts(updateOnly, read.output, Some(Seq(pk, salary))) ==
      Seq.fill(2)((None, updated, updated)))
    assert(ProjectionBuilder.layouts(withInsert, read.output, None) ==
      Seq.fill(2)((allRows, None, allRows)))
  }

  test("SPARK-63100: a delta DELETE with a data projection is unresolved") {
    Seq(relation(supportsDeltas = true), deltaRelationWithoutColumns).foreach { table =>
      val delete = DeleteFromTable(table, EqualTo(Literal(1), Literal(1))).analyze
        .asInstanceOf[WriteDelta]
      // projections whose schema matches every table column or none, so that on a table without
      // data columns only the command can reject them
      val output = delete.table.output
      val fullRow = ProjectingInternalRow(DataTypeUtils.fromAttributes(output), output.indices)
      val emptyRow = ProjectingInternalRow(StructType(Nil), IndexedSeq.empty)

      assert(delete.outputResolved, table)
      Seq(
        Some(fullRow) -> None,
        Some(emptyRow) -> None,
        None -> Some(fullRow)
      ).foreach { case (row, update) =>
        val projections =
          delete.projections.copy(rowProjection = row, columnUpdateProjection = update)
        assert(!delete.copy(projections = projections).outputResolved, projections)
      }
    }
  }
}
