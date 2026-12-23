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

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, AttributeSet, EqualNullSafe, Expression, If, Literal, MetadataAttribute, Not, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, Expand, Filter, LogicalPlan, Project, ReplaceData, Union, UpdateTable, WriteDelta}
import org.apache.spark.sql.catalyst.trees.TreePattern.UPDATE_TABLE
import org.apache.spark.sql.catalyst.util.RowDeltaUtils._
import org.apache.spark.sql.connector.catalog.SupportsRowLevelOperations
import org.apache.spark.sql.connector.write.{RowLevelOperation, RowLevelOperationTable, SupportsColumnUpdates, SupportsDelta}
import org.apache.spark.sql.connector.write.RowLevelOperation.Command.UPDATE
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, ExtractV2Table}
import org.apache.spark.sql.types.IntegerType

/**
 * A rule that rewrites UPDATE operations using plans that operate on individual or groups of rows.
 *
 * This rule assumes the commands have been fully resolved and all assignments have been aligned.
 */
object RewriteUpdateTable extends RewriteRowLevelCommand {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsWithPruning(
    _.containsPattern(UPDATE_TABLE)) {
    case u @ UpdateTable(aliasedTable, assignments, cond, _)
        if u.resolved && u.rewritable && u.aligned =>

      EliminateSubqueryAliases(aliasedTable) match {
        case r @ ExtractV2Table(tbl: SupportsRowLevelOperations) =>
          val dataAssignments = removeMetadataAssignments(assignments, isSelfAssignment)
          val updatedAttrs = updatedDataAttrs(r, dataAssignments)
          val table = buildOperationTable(tbl, UPDATE, r.options, updatedAttrs)
          val updateCond = cond.getOrElse(TrueLiteral)
          val writeAttrs = resolveWriteAttrs(r, table.operation, updatedAttrs)
          table.operation match {
            case _: SupportsDelta =>
              buildWriteDeltaPlan(r, table, dataAssignments, updateCond, writeAttrs, u.output)
            case _ if SubqueryExpression.hasSubquery(updateCond) =>
              buildReplaceDataWithUnionPlan(
                r, table, dataAssignments, updateCond, writeAttrs, u.output)
            case _ =>
              buildReplaceDataPlan(r, table, dataAssignments, updateCond, writeAttrs, u.output)
          }

        case _ =>
          u
      }
  }

  // build a rewrite plan for sources that support replacing groups of data (e.g. files, partitions)
  // if the condition does NOT contain a subquery
  private def buildReplaceDataPlan(
      relation: DataSourceV2Relation,
      operationTable: RowLevelOperationTable,
      assignments: Seq[Assignment],
      cond: Expression,
      writeAttrs: Seq[AttributeReference],
      output: Seq[Attribute]): ReplaceData = {

    // resolve all required metadata attrs that may be used for grouping data on write
    val metadataAttrs = resolveRequiredMetadataAttrs(relation, operationTable.operation)

    // construct a read relation and include all required metadata columns
    // as well as metadata columns referenced in the condition or assignments
    val referencedMetadataAttrs = resolveReferencedMetadataAttrs(relation, cond +: assignments)
    val readRelation = buildRelationWithAttrs(
      relation, operationTable, metadataAttrs ++ referencedMetadataAttrs)

    // build a plan with updated and copied over records
    val query = buildReplaceDataUpdateProjection(readRelation, assignments, cond)

    // build a plan to replace read groups in the table
    val writeRelation = relation.copy(table = operationTable, output = writeAttrs)
    val projections = buildReplaceDataProjections(query, dataAttrs(writeRelation), metadataAttrs)
    val groupFilterCond = if (groupFilterEnabled) Some(cond) else None
    ReplaceData(writeRelation, cond, query, relation, projections, output, groupFilterCond)
  }

  // build a rewrite plan for sources that support replacing groups of data (e.g. files, partitions)
  // if the condition contains a subquery
  private def buildReplaceDataWithUnionPlan(
      relation: DataSourceV2Relation,
      operationTable: RowLevelOperationTable,
      assignments: Seq[Assignment],
      cond: Expression,
      writeAttrs: Seq[AttributeReference],
      output: Seq[Attribute]): ReplaceData = {

    // resolve all required metadata attrs that may be used for grouping data on write
    val metadataAttrs = resolveRequiredMetadataAttrs(relation, operationTable.operation)

    // construct a read relation and include all required metadata columns
    // as well as metadata columns referenced in the condition or assignments
    // the same read relation will be used to read records that must be updated and copied over
    // the analyzer will take care of duplicated attr IDs
    val referencedMetadataAttrs = resolveReferencedMetadataAttrs(relation, cond +: assignments)
    val readRelation = buildRelationWithAttrs(
      relation, operationTable, metadataAttrs ++ referencedMetadataAttrs)

    // build a plan for updated records that match the condition
    val matchedRowsPlan = Filter(cond, readRelation)
    val updatedRowsPlan = buildReplaceDataUpdateProjection(matchedRowsPlan, assignments)

    // build a plan that contains unmatched rows in matched groups that must be copied over
    val remainingRowFilter = Not(EqualNullSafe(cond, Literal.TrueLiteral))
    val remainingRowsPlan = addOperationColumn(COPY_OPERATION,
      Filter(remainingRowFilter, readRelation))

    // the new state is a union of updated and copied over records
    val query = Union(updatedRowsPlan, remainingRowsPlan)

    // build a plan to replace read groups in the table
    val writeRelation = relation.copy(table = operationTable, output = writeAttrs)
    val projections = buildReplaceDataProjections(query, dataAttrs(writeRelation), metadataAttrs)
    val groupFilterCond = if (groupFilterEnabled) Some(cond) else None
    ReplaceData(writeRelation, cond, query, relation, projections, output, groupFilterCond)
  }

  // this method assumes the assignments have been already aligned before
  private def buildReplaceDataUpdateProjection(
      plan: LogicalPlan,
      assignments: Seq[Assignment],
      cond: Expression = TrueLiteral): LogicalPlan = {

    // the plan output may include metadata columns at the end
    // that's why the number of assignments may not match the number of plan output columns
    val (projectedPlan, projectedAssignments) = projectAssignmentValues(plan, assignments, cond)
    val assignedValues = projectedAssignments.map(_.value).toIndexedSeq
    val updatedValues = plan.output.zipWithIndex.map { case (attr, index) =>
      if (index < assignedValues.size) {
        val assignedExpr = assignedValues(index)
        val updatedValue = If(cond, assignedExpr, attr)
        Alias(updatedValue, attr.name)()
      } else {
        assert(MetadataAttribute.isValid(attr.metadata))
        if (MetadataAttribute.isPreservedOnUpdate(attr)) {
          attr
        } else {
          val updatedValue = If(cond, Literal(null, attr.dataType), attr)
          Alias(updatedValue, attr.name)(explicitMetadata = Some(attr.metadata))
        }
      }
    }

    val writeOp = If(cond, Literal(UPDATE_OPERATION), Literal(COPY_OPERATION))
    val operationCol = Alias(writeOp, OPERATION_COLUMN)()
    Project(operationCol +: updatedValues, projectedPlan)
  }

  // build a rewrite plan for sources that support row deltas
  private def buildWriteDeltaPlan(
      relation: DataSourceV2Relation,
      operationTable: RowLevelOperationTable,
      assignments: Seq[Assignment],
      cond: Expression,
      writeAttrs: Seq[AttributeReference],
      output: Seq[Attribute]): WriteDelta = {

    val operation = operationTable.operation.asInstanceOf[SupportsDelta]

    // resolve all needed attrs (e.g. row ID and any required metadata attrs)
    val rowIdAttrs = resolveRowIdAttrs(relation, operation)
    val metadataAttrs = resolveRequiredMetadataAttrs(relation, operation)

    // construct a read relation and include all required metadata columns
    // as well as metadata columns referenced in the condition or assignments
    val referencedMetadataAttrs = resolveReferencedMetadataAttrs(relation, cond +: assignments)
    val readRelation = buildRelationWithAttrs(
      relation, operationTable, metadataAttrs ++ referencedMetadataAttrs, rowIdAttrs)

    // build a plan for updated records that match the condition
    val matchedRowsPlan = Filter(cond, readRelation)
    val rowDeltaPlan = if (operation.representUpdateAsDeleteAndInsert) {
      buildDeletesAndInserts(matchedRowsPlan, assignments, rowIdAttrs)
    } else {
      buildWriteDeltaUpdateProjection(matchedRowsPlan, assignments, rowIdAttrs)
    }

    // build a plan to write the row delta to the table
    val writeRelation = relation.copy(table = operationTable, output = writeAttrs)
    val projections = buildWriteDeltaProjections(
      rowDeltaPlan, dataAttrs(writeRelation), rowIdAttrs, metadataAttrs)
    val groupFilterCond = if (groupFilterEnabled) Some(cond) else None
    WriteDelta(writeRelation, cond, rowDeltaPlan, relation, projections, output, groupFilterCond)
  }

  // this method assumes the assignments have been already aligned before
  private def buildWriteDeltaUpdateProjection(
      plan: LogicalPlan,
      assignments: Seq[Assignment],
      rowIdAttrs: Seq[Attribute]): LogicalPlan = {

    // the plan output may include immutable metadata columns at the end
    // that's why the number of assignments may not match the number of plan output columns
    val (projectedPlan, projectedAssignments) = projectAssignmentValues(plan, assignments)
    val assignedValues = projectedAssignments.map(_.value).toIndexedSeq
    val updatedValues = plan.output.zipWithIndex.map { case (attr, index) =>
      if (index < assignedValues.size) {
        val assignedExpr = assignedValues(index)
        Alias(assignedExpr, attr.name)()
      } else {
        assert(MetadataAttribute.isValid(attr.metadata))
        if (MetadataAttribute.isPreservedOnUpdate(attr)) {
          attr
        } else {
          Alias(Literal(null, attr.dataType), attr.name)(explicitMetadata = Some(attr.metadata))
        }
      }
    }

    // original row ID values must be preserved and passed back to the table to encode updates
    // if there are any assignments to row ID attributes, add extra columns for the original values
    val originalRowIdValues = buildOriginalRowIdValues(rowIdAttrs, assignments)

    val operationType = Alias(Literal(UPDATE_OPERATION), OPERATION_COLUMN)()

    Project(Seq(operationType) ++ updatedValues ++ originalRowIdValues, projectedPlan)
  }

  private def buildDeletesAndInserts(
      matchedRowsPlan: LogicalPlan,
      assignments: Seq[Assignment],
      rowIdAttrs: Seq[Attribute]): Expand = {

    val (metadataAttrs, rowAttrs) = matchedRowsPlan.output.partition { attr =>
      MetadataAttribute.isValid(attr.metadata)
    }
    val deleteOutput = deltaDeleteOutput(rowAttrs, rowIdAttrs, metadataAttrs)
    val (projectedPlan, projectedAssignments) =
      projectAssignmentValues(matchedRowsPlan, assignments)
    val insertOutput = deltaReinsertOutput(projectedAssignments, metadataAttrs)
    val outputs = Seq(deleteOutput, insertOutput)
    val operationTypeAttr = AttributeReference(OPERATION_COLUMN, IntegerType, nullable = false)()
    val attrs = operationTypeAttr +: matchedRowsPlan.output
    val expandOutput = generateExpandOutput(attrs, outputs)
    Expand(outputs, expandOutput, projectedPlan)
  }

  /**
   * Returns the data columns of the relation whose assignment sets a new value. The assignments
   * must be aligned with the data columns, one per column in order. A column is the relation's
   * attribute, so it keeps the table's spelling when the SET clause spells it differently.
   */
  private def updatedDataAttrs(
      relation: DataSourceV2Relation,
      dataAssignments: Seq[Assignment]): Seq[AttributeReference] = {
    dataAttrs(relation).zip(dataAssignments).collect {
      case (attr, Assignment(key: Attribute, value)) if !isIdentityAssignment(key, value) => attr
    }
  }

  /**
   * Returns the output of the write relation, whose data columns are the layout of the data rows
   * the connector receives: the connector's `requiredDataAttributes()` if the operation opts into
   * column updates and declares at least one column, and the relation's output otherwise. A
   * mixed-in operation's declaration must cover every updated column, even an empty one.
   */
  private def resolveWriteAttrs(
      relation: DataSourceV2Relation,
      operation: RowLevelOperation,
      updatedAttrs: Seq[AttributeReference]): Seq[AttributeReference] = operation match {
    case op: SupportsColumnUpdates =>
      val attrs = RewriteRowLevelCommand.resolveRequiredDataAttrs(relation, op)
      validateUpdatedColumnsSubset(op, updatedAttrs, AttributeSet(attrs))
      if (attrs.isEmpty) relation.output else attrs
    case _ =>
      relation.output
  }

  /**
   * Enforces that every updated column is present in the connector-declared
   * `requiredDataAttributes()`. Comparison is at root-column granularity.
   */
  private def validateUpdatedColumnsSubset(
      operation: RowLevelOperation,
      updatedAttrs: Seq[AttributeReference],
      declared: AttributeSet): Unit = {
    val missing = updatedAttrs.filterNot(declared.contains).map(a => Seq(a.name))
    if (missing.nonEmpty) {
      throw QueryCompilationErrors.requiredDataAttributesMissingUpdatedColumnsError(
        operation.getClass.getName, missing)
    }
  }
}
