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

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.ProjectingInternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, AttributeSet, Expression, ExprId, If, Literal, MetadataAttribute, NamedExpression, V2ExpressionUtils}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, Expand, LogicalPlan, MergeRows, Project, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.{GeneratedColumn, ReplaceDataProjections,
  WriteDeltaProjections}
import org.apache.spark.sql.catalyst.util.RowDeltaUtils._
import org.apache.spark.sql.connector.catalog.SupportsRowLevelOperations
import org.apache.spark.sql.connector.expressions.FieldReference
import org.apache.spark.sql.connector.write.{RowLevelOperation, RowLevelOperationInfoImpl, RowLevelOperationTable, SupportsColumnUpdates, SupportsDelta}
import org.apache.spark.sql.connector.write.RowLevelOperation.Command
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.ArrayImplicits._

trait RewriteRowLevelCommand extends Rule[LogicalPlan] {

  private final val OPERATIONS_WITH_COLUMN_UPDATE =
    Set(UPDATE_OPERATION, REINSERT_OPERATION, COPY_OPERATION)
  private final val OPERATIONS_WITH_ROW = OPERATIONS_WITH_COLUMN_UPDATE + INSERT_OPERATION
  private final val OPERATIONS_WITH_METADATA =
    Set(DELETE_OPERATION, UPDATE_OPERATION, REINSERT_OPERATION, COPY_OPERATION)
  private final val OPERATIONS_WITH_ROW_ID =
    Set(DELETE_OPERATION, UPDATE_OPERATION)

  protected def groupFilterEnabled: Boolean = conf.runtimeRowLevelOperationGroupFilterEnabled

  /**
   * Throws if the catalog supports auto-filling generated columns on write and the table
   * has generated columns. MERGE and UPDATE with generated columns are not yet supported.
   *
   * This is intentionally coarse-grained: the whole statement is rejected whenever the target
   * has any generated column, even if the operation does not assign to a generated column. This
   * is because Spark cannot yet recompute generated column values for the rewritten rows, so it
   * fails fast rather than risk writing stale values. It can be relaxed once recomputation is
   * implemented for these operations.
   */
  protected def checkNoGeneratedColumns(
      relation: DataSourceV2Relation,
      command: Command): Unit = {
    if (GeneratedColumn.supportsGeneratedColumnsOnWrite(
        relation.table, relation.table.columns())) {
      throw QueryCompilationErrors.unsupportedTableOperationError(
        relation.catalog.get, relation.identifier.get,
        s"${command.toString} with generated columns")
    }
  }

  // AddMetadataColumns may add the metadata columns to the target table of an UPDATE or a MERGE on
  // a table that accepts any schema, so its aligned assignments may include one for each metadata
  // column. However, only data columns are written, and the metadata values passed to the writer
  // are defined by MetadataColumn (e.g. PRESERVE_ON_UPDATE). So an assignment that the alignment
  // adds for a metadata column is removed, and any other assignment to a metadata column is
  // rejected unless the legacy behavior is enabled, as ResolveRowLevelCommandAssignments does for
  // other tables.
  protected def removeMetadataAssignments(
      assignments: Seq[Assignment],
      isAddedByAlignment: Assignment => Boolean): Seq[Assignment] = {
    val (metadataAssignments, dataAssignments) = assignments.partition {
      case Assignment(MetadataAttribute(_), _) => true
      case _ => false
    }
    val invalidAssignments = metadataAssignments.filterNot(isAddedByAlignment)
    if (invalidAssignments.nonEmpty &&
        !conf.getConf(SQLConf.LEGACY_IGNORE_METADATA_COLUMN_ASSIGNMENTS)) {
      val errors = RowLevelAssignmentResolution.metadataColumnAssignmentErrors(invalidAssignments)
      throw QueryCompilationErrors.invalidRowLevelOperationAssignments(assignments, errors)
    }
    dataAssignments
  }

  // aligning UPDATE assignments assigns each column that is not updated to itself
  protected def isSelfAssignment(assignment: Assignment): Boolean = {
    assignment.key.semanticEquals(assignment.value)
  }

  // unlike isSelfAssignment, also matches a self-assignment written in the SET clause, such as
  // `SET a = a`, whose value the alignment wraps in an Alias
  protected def isIdentityAssignment(key: Attribute, value: Expression): Boolean = {
    val valueWithoutAlias = value match {
      case Alias(child, _) => child
      case other => other
    }
    key.semanticEquals(valueWithoutAlias)
  }

  // the output of the target table may include metadata columns (see removeMetadataAssignments)
  protected def findDataAttrs(relation: DataSourceV2Relation): Seq[AttributeReference] = {
    relation.output.filterNot(attr => MetadataAttribute.isValid(attr.metadata))
  }

  protected def buildOperationTable(
      table: SupportsRowLevelOperations,
      command: Command,
      options: CaseInsensitiveStringMap,
      updatedAttrs: Seq[AttributeReference] = Nil): RowLevelOperationTable = {
    val updatedColumns = updatedAttrs.map(attr => FieldReference.column(attr.name))
    val info = RowLevelOperationInfoImpl(command, options, updatedColumns)
    val operation = table.newRowLevelOperationBuilder(info).build()
    RowLevelOperationTable(table, operation)
  }

  protected def buildRelationWithAttrs(
      relation: DataSourceV2Relation,
      table: RowLevelOperationTable,
      metadataAttrs: Seq[AttributeReference],
      rowIdAttrs: Seq[AttributeReference] = Nil): DataSourceV2Relation = {

    val attrs = dedupAttrs(relation.output ++ rowIdAttrs ++ metadataAttrs)
    relation.copy(table = table, output = attrs)
  }

  protected def dedupAttrs(attrs: Seq[AttributeReference]): Seq[AttributeReference] = {
    val exprIds = mutable.Set.empty[ExprId]
    attrs.flatMap { attr =>
      if (exprIds.contains(attr.exprId)) {
        None
      } else {
        exprIds += attr.exprId
        Some(attr)
      }
    }
  }

  protected def resolveRequiredMetadataAttrs(
      relation: DataSourceV2Relation,
      operation: RowLevelOperation): Seq[AttributeReference] = {

    V2ExpressionUtils.resolveRefs[AttributeReference](
      operation.requiredMetadataAttributes.toImmutableArraySeq,
      relation)
  }

  // metadata attrs referenced in the command (e.g. in the condition) must be read even if they are
  // not required by the operation as the row-level operation table exposes no metadata columns
  // such attrs are only read, the write projections include only required metadata attrs
  protected def resolveReferencedMetadataAttrs(
      relation: DataSourceV2Relation,
      exprs: Seq[Expression]): Seq[AttributeReference] = {

    val references = AttributeSet(exprs.flatMap(_.references)) -- relation.outputSet
    relation.metadataOutput.filter(references.contains)
  }

  protected def resolveRowIdAttrs(
      relation: DataSourceV2Relation,
      operation: SupportsDelta): Seq[AttributeReference] = {

    val rowIdAttrs = V2ExpressionUtils.resolveRefs[AttributeReference](
      operation.rowId.toImmutableArraySeq,
      relation)

    val nullableRowIdAttrs = rowIdAttrs.filter(_.nullable)
    if (nullableRowIdAttrs.nonEmpty) {
      throw QueryCompilationErrors.nullableRowIdError(nullableRowIdAttrs)
    }

    rowIdAttrs
  }

  protected def resolveAttrRef(name: String, plan: LogicalPlan): AttributeReference = {
    V2ExpressionUtils.resolveRef[AttributeReference](FieldReference(name), plan)
  }

  protected def deltaDeleteOutput(
      rowAttrs: Seq[Attribute],
      rowIdAttrs: Seq[Attribute],
      metadataAttrs: Seq[Attribute],
      originalRowIdValues: Seq[Expression] = Seq.empty): Seq[Expression] = {
    val rowValues = buildDeltaDeleteRowValues(rowAttrs, rowIdAttrs)
    val metadataValues = nullifyMetadataOnDelete(metadataAttrs)
    Seq(Literal(DELETE_OPERATION)) ++ rowValues ++ metadataValues ++ originalRowIdValues
  }

  protected def nullifyMetadataOnDelete(attrs: Seq[Attribute]): Seq[NamedExpression] = {
    nullifyMetadata(attrs, MetadataAttribute.isPreservedOnDelete)
  }

  protected def nullifyMetadataOnUpdate(attrs: Seq[Attribute]): Seq[NamedExpression] = {
    nullifyMetadata(attrs, MetadataAttribute.isPreservedOnUpdate)
  }

  private def nullifyMetadataOnReinsert(attrs: Seq[Attribute]): Seq[NamedExpression] = {
    nullifyMetadata(attrs, MetadataAttribute.isPreservedOnReinsert)
  }

  private def nullifyMetadata(
      attrs: Seq[Attribute],
      shouldPreserve: Attribute => Boolean): Seq[NamedExpression] = {
    attrs.map {
      case MetadataAttribute(attr) if !shouldPreserve(attr) =>
        Alias(Literal(null, attr.dataType), attr.name)(explicitMetadata = Some(attr.metadata))
      case attr =>
        attr
    }
  }

  private def buildDeltaDeleteRowValues(
      rowAttrs: Seq[Attribute],
      rowIdAttrs: Seq[Attribute]): Seq[Expression] = {

    // nullify all row attrs that don't belong to row ID
    val rowIdAttSet = AttributeSet(rowIdAttrs)
    rowAttrs.map {
      case attr if rowIdAttSet.contains(attr) => attr
      case attr => Literal(null, attr.dataType)
    }
  }

  protected def deltaInsertOutput(
      assignments: Seq[Assignment],
      metadataAttrs: Seq[Attribute],
      originalRowIdValues: Seq[Expression] = Seq.empty): Seq[Expression] = {
    val rowValues = assignments.map(_.value)
    val extraNullValues = (metadataAttrs ++ originalRowIdValues).map(e => Literal(null, e.dataType))
    Seq(Literal(INSERT_OPERATION)) ++ rowValues ++ extraNullValues
  }

  protected def deltaUpdateOutput(
      assignments: Seq[Assignment],
      metadataAttrs: Seq[Attribute],
      originalRowIdValues: Seq[Expression]): Seq[Expression] = {
    val rowValues = assignments.map(_.value)
    val metadataValues = nullifyMetadataOnUpdate(metadataAttrs)
    Seq(Literal(UPDATE_OPERATION)) ++ rowValues ++ metadataValues ++ originalRowIdValues
  }

  protected def deltaReinsertOutput(
      assignments: Seq[Assignment],
      metadataAttrs: Seq[Attribute],
      originalRowIdValues: Seq[Expression] = Seq.empty): Seq[Expression] = {
    val rowValues = assignments.map(_.value)
    val metadataValues = nullifyMetadataOnReinsert(metadataAttrs)
    val extraNullValues = originalRowIdValues.map(e => Literal(null, e.dataType))
    Seq(Literal(REINSERT_OPERATION)) ++ rowValues ++ metadataValues ++ extraNullValues
  }

  protected def addOperationColumn(operation: Int, plan: LogicalPlan): LogicalPlan = {
    val operationType = Alias(Literal(operation, IntegerType), OPERATION_COLUMN)()
    Project(operationType +: plan.output, plan)
  }

  protected def buildReplaceDataProjections(
      plan: LogicalPlan,
      rowAttrs: Seq[Attribute],
      metadataAttrs: Seq[Attribute],
      columnUpdateAttrs: Option[Seq[Attribute]]): ReplaceDataProjections = {
    val outputs = extractOutputs(plan)
    val findColOrdinal = colOrdinalFinder(plan)

    // without a column update, copied rows are written through the row projection, even for a
    // table without columns
    val (rowProjection, columnUpdateProjection) =
      newDataProjections(findColOrdinal, outputs, Some(rowAttrs), columnUpdateAttrs)

    val metadataProjection = if (metadataAttrs.nonEmpty) {
      val outputsWithMetadata = filterOutputs(outputs, OPERATIONS_WITH_METADATA)
      Some(newLazyProjection(findColOrdinal, outputsWithMetadata, metadataAttrs))
    } else {
      None
    }

    ReplaceDataProjections(rowProjection, columnUpdateProjection, metadataProjection)
  }

  protected def buildWriteDeltaProjections(
      plan: LogicalPlan,
      rowAttrs: Seq[Attribute],
      rowIdAttrs: Seq[Attribute],
      metadataAttrs: Seq[Attribute],
      columnUpdateAttrs: Option[Seq[Attribute]]): WriteDeltaProjections = {
    val outputs = extractOutputs(plan)
    val findColOrdinal = colOrdinalFinder(plan)

    val (rowProjection, columnUpdateProjection) = newDataProjections(
      findColOrdinal, outputs, Option.when(rowAttrs.nonEmpty)(rowAttrs), columnUpdateAttrs)

    val outputsWithRowId = filterOutputs(outputs, OPERATIONS_WITH_ROW_ID)
    val rowIdProjection = newLazyRowIdProjection(findColOrdinal, outputsWithRowId, rowIdAttrs)

    val metadataProjection = if (metadataAttrs.nonEmpty) {
      val outputsWithMetadata = filterOutputs(outputs, OPERATIONS_WITH_METADATA)
      Some(newLazyProjection(findColOrdinal, outputsWithMetadata, metadataAttrs))
    } else {
      None
    }

    WriteDeltaProjections(
      rowProjection, columnUpdateProjection, rowIdProjection, metadataProjection)
  }

  // With column update attrs, updated, copied, and reinserted rows are projected to them and
  // inserted rows to the row attrs. The row projection is then built only if the plan inserts
  // rows, so that `LogicalWriteInfo.schema()` is empty when the command inserts none. Without
  // column update attrs, every row with data is projected to the row attrs.
  private def newDataProjections(
      findColOrdinal: String => Int,
      outputs: Seq[Seq[Expression]],
      rowAttrs: Option[Seq[Attribute]],
      columnUpdateAttrs: Option[Seq[Attribute]])
      : (Option[ProjectingInternalRow], Option[ProjectingInternalRow]) = {
    def projection(operations: Set[Int], attrs: Seq[Attribute]): ProjectingInternalRow = {
      newLazyProjection(findColOrdinal, filterOutputs(outputs, operations), attrs)
    }

    columnUpdateAttrs match {
      case Some(attrs) =>
        val insertOutputs = filterOutputs(outputs, Set(INSERT_OPERATION))
        val rowProjection = if (insertOutputs.nonEmpty) {
          rowAttrs.map(newLazyProjection(findColOrdinal, insertOutputs, _))
        } else {
          None
        }
        (rowProjection, Some(projection(OPERATIONS_WITH_COLUMN_UPDATE, attrs)))
      case None =>
        (rowAttrs.map(projection(OPERATIONS_WITH_ROW, _)), None)
    }
  }

  private def extractOutputs(plan: LogicalPlan): Seq[Seq[Expression]] = {
    plan match {
      case p: Project => Seq(p.projectList)
      case e: Expand => e.projections
      case m: MergeRows => m.outputs
      case u: Union => u.children.flatMap(extractOutputs)
      case _ => throw SparkException.internalError("Can't extract outputs from plan: " + plan)
    }
  }

  private def filterOutputs(
      outputs: Seq[Seq[Expression]],
      operations: Set[Int]): Seq[Seq[Expression]] = {
    def matches(expr: Expression): Boolean = expr match {
      case Literal(operation: Integer, _) => operations.contains(operation)
      case Alias(child, _) => matches(child)
      case If(_, trueValue, falseValue) => matches(trueValue) && matches(falseValue)
      case other => throw SparkException.internalError("Can't determine operation: " + other)
    }
    outputs.filter(output => matches(output.head))
  }

  private def newLazyProjection(
      findColOrdinal: String => Int,
      outputs: Seq[Seq[Expression]],
      attrs: Seq[Attribute]): ProjectingInternalRow = {
    val colOrdinals = attrs.map(attr => findColOrdinal(attr.name))
    createProjectingInternalRow(outputs, colOrdinals, attrs)
  }

  // if there are assignment to row ID attributes, original values are projected as special columns
  // this method honors such special columns if present
  private def newLazyRowIdProjection(
      findColOrdinal: String => Int,
      outputs: Seq[Seq[Expression]],
      rowIdAttrs: Seq[Attribute]): ProjectingInternalRow = {
    val colOrdinals = rowIdAttrs.map { attr =>
      val originalValueIndex = findColOrdinal(ORIGINAL_ROW_ID_VALUE_PREFIX + attr.name)
      if (originalValueIndex != -1) originalValueIndex else findColOrdinal(attr.name)
    }
    createProjectingInternalRow(outputs, colOrdinals, rowIdAttrs)
  }

  private def createProjectingInternalRow(
      outputs: Seq[Seq[Expression]],
      colOrdinals: Seq[Int],
      attrs: Seq[Attribute]): ProjectingInternalRow = {
    val indexedOutputs = outputs.map(_.toIndexedSeq)
    val schema = StructType(attrs.zip(colOrdinals).map { case (attr, colOrdinal) =>
      val nullable = indexedOutputs.exists(output => output(colOrdinal).nullable)
      StructField(attr.name, attr.dataType, nullable, attr.metadata)
    })
    ProjectingInternalRow(schema, colOrdinals)
  }

  // prefer the exact name as the plan may have columns whose names differ only by case
  // fall back to the resolver as connectors may refer to columns using a different case
  // the output is computed once as plans like Project create new attributes on every call
  private def colOrdinalFinder(plan: LogicalPlan): String => Int = {
    val output = plan.output.toIndexedSeq
    val exactOrdinals = mutable.HashMap.empty[String, Int]
    output.zipWithIndex.foreach { case (attr, ordinal) =>
      // keep the first ordinal of each name like indexWhere
      exactOrdinals.getOrElseUpdate(attr.name, ordinal)
    }
    name => exactOrdinals.getOrElse(name, output.indexWhere(a => conf.resolver(a.name, name)))
  }

  protected def buildOriginalRowIdValues(
      rowIdAttrs: Seq[Attribute],
      assignments: Seq[Assignment]): Seq[Alias] = {
    val rowIdAttrSet = AttributeSet(rowIdAttrs)
    assignments.flatMap { assignment =>
      val key = assignment.key.asInstanceOf[Attribute]
      val value = assignment.value
      if (rowIdAttrSet.contains(key) && !isIdentityAssignment(key, value)) {
        Some(Alias(key, ORIGINAL_ROW_ID_VALUE_PREFIX + key.name)())
      } else {
        None
      }
    }
  }

  // generates output attributes with fresh expr IDs and correct nullability for nodes like Expand
  // and MergeRows where there are multiple outputs for each input row
  protected def generateExpandOutput(
      attrs: Seq[Attribute],
      outputs: Seq[Seq[Expression]]): Seq[Attribute] = {

    // an attribute is nullable if at least one output may produce null
    val indexedOutputs = outputs.map(_.toIndexedSeq)
    attrs.zipWithIndex.map { case (attr, index) =>
      val nullable = indexedOutputs.exists(output => output(index).nullable)
      AttributeReference(attr.name, attr.dataType, nullable, attr.metadata)()
    }
  }
}

object RewriteRowLevelCommand {

  /**
   * Returns the columns of updated, copied, and reinserted rows in a column update by the given
   * operation: its resolved `requiredDataAttributes()` if it mixes in `SupportsColumnUpdates` and
   * declares at least one column, and None otherwise, in which case every row carries every data
   * column. It does not look at the command; Spark builds a column update only for UPDATE, which
   * callers ensure.
   */
  private[sql] def resolveColumnUpdateAttrs(
      relation: LogicalPlan,
      operation: RowLevelOperation): Option[Seq[AttributeReference]] = operation match {
    case op: SupportsColumnUpdates =>
      val attrs = resolveRequiredDataAttrs(relation, op)
      Option.when(attrs.nonEmpty)(attrs)
    case _ =>
      None
  }

  /**
   * Resolves the connector-declared required data attributes for column-update writes against
   * the given relation, in declared order and with the relation's spelling. A name matches the
   * column with the same spelling, or else the one column that the session's resolver matches.
   * Nested fields, duplicate columns, names that no column has and that the resolver matches to no
   * column or to several (including a reference with no name parts) and metadata columns are
   * rejected with an `AnalysisException`.
   */
  private[sql] def resolveRequiredDataAttrs(
      relation: LogicalPlan,
      operation: SupportsColumnUpdates): Seq[AttributeReference] = {
    val names = operation.requiredDataAttributes.toImmutableArraySeq
      .map(_.fieldNames.toImmutableArraySeq)
    val nameless = names.filter(_.isEmpty)
    if (nameless.nonEmpty) {
      throw QueryCompilationErrors.unknownRequiredDataAttributeError(
        operation.getClass.getName, nameless)
    }
    val nested = names.filter(_.length > 1)
    if (nested.nonEmpty) {
      throw QueryCompilationErrors.nestedRequiredDataAttributeError(
        operation.getClass.getName, nested)
    }
    // metadataOutput repeats the metadata columns that a rule already added to the output
    val attrs = (relation.output ++ relation.metadataOutput).distinctBy(_.exprId)
    val resolvedOpts = names.map { name =>
      attrs.find(_.name == name.head).orElse {
        attrs.filter(attr => SQLConf.get.resolver(attr.name, name.head)) match {
          case Seq(attr) => Some(attr)
          case _ => None
        }
      }
    }
    val unknown = names.zip(resolvedOpts).collect {
      case (name, None) => name
    }
    if (unknown.nonEmpty) {
      throw QueryCompilationErrors.unknownRequiredDataAttributeError(
        operation.getClass.getName, unknown)
    }
    val resolved = resolvedOpts.flatten
    val counts = resolved.groupBy(_.exprId).view.mapValues(_.size).toMap
    val duplicates = names.zip(resolved)
      .filter { case (_, attr) => counts(attr.exprId) > 1 }
      .distinctBy(_._2.exprId)
      .map(_._1)
    if (duplicates.nonEmpty) {
      throw QueryCompilationErrors.duplicateRequiredDataAttributeError(
        operation.getClass.getName, duplicates)
    }
    val metadata = names.zip(resolved).collect {
      case (name, attr) if MetadataAttribute.isValid(attr.metadata) => name
    }
    if (metadata.nonEmpty) {
      throw QueryCompilationErrors.metadataRequiredDataAttributeError(
        operation.getClass.getName, metadata)
    }
    resolved.map(_.asInstanceOf[AttributeReference])
  }
}
