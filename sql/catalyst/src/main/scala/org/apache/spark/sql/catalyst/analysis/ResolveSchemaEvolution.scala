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

import scala.util.control.NonFatal

import org.apache.spark.SparkThrowable
import org.apache.spark.internal.LogKeys.{DATA_SOURCE, TABLE_NAME}
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, MetadataAttributeWithLogicalName}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.COMMAND
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, TypeUtils}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Identifier, SupportsSchemaEvolution, Table, TableCatalog, TableChange}
import org.apache.spark.sql.connector.catalog.TableChange.ColumnChange
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, ExtractV2CatalogAndIdentifier, ExtractV2Table}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, AtomicType, DataType, MapType, NullType, SqlObjectType, StructField, StructType}
import org.apache.spark.util.ArrayImplicits.SparkArrayOps


/**
 * A rule that resolves schema evolution for V2 write commands (INSERT, MERGE INTO).
 *
 * This rule will call the DSV2 Catalog to update the schema of the target table.
 */
object ResolveSchemaEvolution extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsWithPruning(
    _.containsPattern(COMMAND)) {
    // This rule should run only if all assignments are resolved, except those
    // that will be satisfied by schema evolution
    case write: WriteWithSchemaEvolution if write.pendingSchemaChanges.nonEmpty =>
      write.table match {
        case relation @ ExtractV2CatalogAndIdentifier(catalog, ident) =>
          // A table cannot store a FILE without a qualifier, so schema evolution cannot add one.
          // This is checked before the catalog changes the table.
          TypeUtils.checkNoUnknownFileTypeWrite(write.pendingSchemaChanges.collect {
            case add: TableChange.AddColumn =>
              add.fieldNames.toImmutableArraySeq -> add.dataType
            case update: TableChange.UpdateColumnType =>
              update.fieldNames.toImmutableArraySeq -> update.newDataType
          })
          if (relation.skipSchemaResolution && relation.autoSchemaEvolution) {
            val dataSource = relation.table.properties().getOrDefault(
              TableCatalog.PROP_PROVIDER, relation.table.getClass.getName)
            logWarning(log"Applying schema evolution to ${MDC(DATA_SOURCE, dataSource)} table " +
              log"${MDC(TABLE_NAME, relation.name)}, which reports both " +
              log"AUTOMATIC_SCHEMA_EVOLUTION and ACCEPT_ANY_SCHEMA capabilities. While " +
              log"AUTOMATIC_SCHEMA_EVOLUTION natively resolves and evolves the schema on a write " +
              log"schema evolution request, ACCEPT_ANY_SCHEMA skips native write schema " +
              log"resolution and alignment. This may cause the write to fail after the table " +
              log"schema has been updated. Consider disabling ACCEPT_ANY_SCHEMA.")
          }
          evolveSchema(catalog, ident, relation.schema, write.pendingSchemaChanges)
          val newTable = CatalogV2Util.loadTableForV2Write(
            catalog, ident, write.writePrivileges, relation.options)
          val writeWithNewTarget = replaceWriteTarget(write, relation, newTable)

          val remainingChanges = writeWithNewTarget.pendingSchemaChanges
          if (remainingChanges.nonEmpty) {
            throw QueryCompilationErrors.unsupportedAutoSchemaEvolutionChangesError(
              catalog, ident, remainingChanges)
          }

          writeWithNewTarget
        case _ =>
          throw QueryCompilationErrors.unsupportedAutoSchemaEvolutionError(write.table)
      }
  }

  private def evolveSchema(
      catalog: TableCatalog,
      ident: Identifier,
      schema: StructType,
      changes: Seq[TableChange]): Unit = {
    CatalogV2Util.checkObjectTypeInChanges("schema evolution", catalog, ident, schema, changes)
    try {
      catalog.alterTable(ident, changes: _*)
    } catch {
      case e: IllegalArgumentException if !e.isInstanceOf[SparkThrowable] =>
        throw QueryExecutionErrors.unsupportedTableChangeError(e)
      case NonFatal(e) =>
        throw QueryCompilationErrors.failedAutoSchemaEvolutionError(catalog, ident, e)
    }
  }

  private def replaceWriteTarget(
      write: WriteWithSchemaEvolution,
      relation: DataSourceV2Relation,
      newTable: Table): WriteWithSchemaEvolution = {
    val oldOutput = write.table.output
    val newOutput = DataTypeUtils.toAttributes(newTable.columns)
    val newRelation = relation.copy(table = newTable, output = newOutput)
    val writeWithNewTargetTable = write.withNewTable(newRelation)
    val writeWithNewMetadataAttrs =
      rewriteMetadataAttrs(writeWithNewTargetTable, relation, newRelation)
    rewriteAttrs(writeWithNewMetadataAttrs, oldOutput, newOutput)
  }

  private def rewriteAttrs[T <: LogicalPlan](
      plan: T,
      oldOutput: Seq[Attribute],
      newOutput: Seq[Attribute]): T = {
    val attrMap = AttributeMap(oldOutput.zip(newOutput))
    plan.rewriteAttrs(attrMap).asInstanceOf[T]
  }

  /**
   * Rewrites references to the metadata columns of the old relation (e.g. in MERGE conditions)
   * to the metadata columns of the new relation, which exposes them with new expression IDs.
   * Metadata columns are matched by their logical name, which stays the same even if a data column
   * of the new table renames a conflicting metadata column. References to metadata columns that
   * the new relation does not expose are left unchanged.
   */
  private def rewriteMetadataAttrs[T <: LogicalPlan](
      plan: T,
      oldRelation: DataSourceV2Relation,
      newRelation: DataSourceV2Relation): T = {
    val newMetadataAttrs: Map[String, Attribute] = newRelation.metadataOutput.collect {
      case MetadataAttributeWithLogicalName(attr, name) => name -> attr
    }.toMap
    val attrMap = AttributeMap(oldRelation.metadataOutput.collect {
      case MetadataAttributeWithLogicalName(attr, name) if newMetadataAttrs.contains(name) =>
        attr -> newMetadataAttrs(name)
    })
    plan.rewriteAttrs(attrMap).asInstanceOf[T]
  }

  /**
   * Computes the set of table changes needed to evolve `targetTable`'s schema
   * to accommodate the `originalSource` schema. Only returns schema changes that are supported by
   * `targetTable`. When `isByName` is true, fields are matched by name. When false, fields are
   * matched by position.
   */
  def computeSupportedSchemaChanges(
      targetTable: LogicalPlan,
      sourceSchema: StructType,
      isByName: Boolean): Seq[TableChange] = {
    val candidateChanges = computeSchemaChanges(
      targetTable.schema,
      sourceSchema,
      isByName)
    filterSupportedChanges(targetTable, candidateChanges)
  }

  /**
   * Computes schema changes between two types, throwing an error with the provided
   * target and source schemas if the types are incompatible.
   */
  private[catalyst] def computeSchemaChanges(
      targetType: StructType,
      sourceType: StructType,
      isByName: Boolean): Seq[TableChange] = {
    computeSchemaChanges(
      targetType,
      sourceType,
      fieldPath = Nil,
      isByName,
      throwError =
        throw QueryExecutionErrors.failedToMergeIncompatibleSchemasError(targetType, sourceType))
  }

  def filterSupportedChanges(
      targetTable: LogicalPlan,
      candidateChanges: Seq[TableChange]): Seq[TableChange] = {
    targetTable match {
      case ExtractV2Table(t: SupportsSchemaEvolution) =>
        candidateChanges.filter {
          case change: ColumnChange => t.supportsColumnChange(change)
          // Reject other table changes.
          case _ => false
        }
      case r: DataSourceV2Relation if r.autoSchemaEvolution =>
        // If a table reports capability [[TableCapability.AUTOMATIC_SCHEMA_EVOLUTION]] but
        // doesn't implement [[SupportsSchemaEvolution]], attempt to apply all changes.
        candidateChanges
      case _ =>
        Seq.empty
    }
  }

  private[catalyst] def computeSchemaChanges(
      currentType: DataType,
      newType: DataType,
      fieldPath: Seq[String],
      isByName: Boolean,
      throwError: => Nothing): Seq[TableChange] = {
    (currentType, newType) match {
      case (StructType(currentFields), StructType(newFields)) =>
        if (isByName) {
          computeSchemaChangesByName(
            currentFields.toImmutableArraySeq,
            newFields.toImmutableArraySeq,
            fieldPath,
            throwError)
        } else {
          computeSchemaChangesByPosition(
            currentFields.toImmutableArraySeq,
            newFields.toImmutableArraySeq,
            fieldPath,
            throwError)
        }

      case (_: SqlObjectType, _: SqlObjectType) =>
        // The attributes of an OBJECT do not evolve. Resolving the write checks that they match.
        Seq.empty

      case (ArrayType(currentElementType, _), ArrayType(newElementType, _)) =>
        computeSchemaChanges(
          currentElementType,
          newElementType,
          fieldPath :+ "element",
          isByName,
          throwError)

      case (MapType(currentKeyType, currentValueType, _),
            MapType(newKeyType, newValueType, _)) =>
        val keyChanges = computeSchemaChanges(
          currentKeyType,
          newKeyType,
          fieldPath :+ "key",
          isByName,
          throwError)
        val valueChanges = computeSchemaChanges(
          currentValueType,
          newValueType,
          fieldPath :+ "value",
          isByName,
          throwError)
        keyChanges ++ valueChanges

      case (currentType: AtomicType, newType: AtomicType) if currentType != newType =>
        Seq(TableChange.updateColumnType(fieldPath.toArray, newType))

      case (currentType, newType) if currentType == newType =>
        // No change needed
        Seq.empty

      case (_, NullType) =>
        // Don't try to change to NullType.
        Seq.empty

      case (_: AtomicType | NullType, newType: AtomicType) =>
        Seq(TableChange.updateColumnType(fieldPath.toArray, newType))

      case _ =>
        // Do not support change between atomic and complex types for now
        throwError
    }
  }

  /**
   * Match fields by name: look up each target field in the source by name to collect schema
   * differences. Nested struct fields are also matched by name.
   */
  private def computeSchemaChangesByName(
      currentFields: Seq[StructField],
      newFields: Seq[StructField],
      fieldPath: Seq[String],
      throwError: => Nothing): Seq[TableChange] = {
    val currentFieldMap = toFieldMap(currentFields)
    val newFieldMap = toFieldMap(newFields)

    // Collect field updates
    val updates = currentFields
      .filter(f => newFieldMap.contains(f.name))
      .flatMap { f =>
        computeSchemaChanges(
          f.dataType,
          newFieldMap(f.name).dataType,
          fieldPath :+ f.name,
          isByName = true,
          throwError)
      }

    // Collect newly added fields
    val adds = newFields
      .filterNot(f => currentFieldMap.contains(f.name))
      .map { f =>
        // Make the type nullable, since existing rows in the table will have NULLs for this column.
        TableChange.addColumn((fieldPath :+ f.name).toArray, f.dataType.asNullable)
      }

    updates ++ adds
  }

  /**
   * Match fields by position: pair target and source fields in order to collect schema
   * differences. Nested struct fields are also matched by position.
   */
  private def computeSchemaChangesByPosition(
      currentFields: Seq[StructField],
      newFields: Seq[StructField],
      fieldPath: Seq[String],
      throwError: => Nothing): Seq[TableChange] = {
    // Update existing field types by pairing fields at the same position.
    val updates = currentFields.zip(newFields).flatMap { case (currentField, newField) =>
      computeSchemaChanges(
        currentField.dataType,
        newField.dataType,
        fieldPath :+ currentField.name,
        isByName = false,
        throwError)
    }

    // Extra source fields beyond the target's field count are new additions.
    val adds = newFields.drop(currentFields.length)
      .map { f =>
        // Make the type nullable, since existing rows in the table will have NULLs for this column.
        TableChange.addColumn((fieldPath :+ f.name).toArray, f.dataType.asNullable)
      }

    updates ++ adds
  }

  private def toFieldMap(fields: Seq[StructField]): Map[String, StructField] = {
    val fieldMap = fields.map(field => field.name -> field).toMap
    if (SQLConf.get.caseSensitiveAnalysis) {
      fieldMap
    } else {
      CaseInsensitiveMap(fieldMap)
    }
  }
}
