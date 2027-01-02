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

import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis.TableOutputResolver.DefaultValueFillMode.{FILL, NONE, RECURSE}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.{AssertNestedNotNull, AssertNotNull}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, GeneratedColumn, StoredSqlText}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.getDefaultValueExprOrNullLit
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLId
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.StoreAssignmentPolicy
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig.AnsiStoreAssignmentCastCheck
import org.apache.spark.sql.types.{ArrayType, DataType, DecimalType, IntegralType, MapType, NullType, SqlObjectType, StructLike, StructType, UserDefinedType}

object TableOutputResolver extends SQLConfHelper with Logging {

  /**
   * Modes for filling in default or null values for missing columns.
   * If FILL, fill missing top-level columns with their default values (by-name reorder path).
   * If RECURSE, fill missing top-level columns (including trailing non-generated columns on the
   * by-position path for INSERT with schema evolution when enabled) and recurse into nested
   * structs, arrays, and maps to fill missing struct fields with null or defaults.
   * If NONE, do not fill any missing columns.
   */
  object DefaultValueFillMode extends Enumeration {
    val FILL, RECURSE, NONE = Value
  }

  def resolveVariableOutputColumns(
      expected: Seq[Expression],
      query: LogicalPlan,
      conf: SQLConf): LogicalPlan =
    resolveVariableOutputColumns(
      expected = expected,
      query = query,
      conf = conf,
      outputColumns = query.output,
      newAlias = (child, name) => Alias(child, name)())

  /**
   * Resolves variable output against explicitly supplied attributes, avoiding recursive
   * [[LogicalPlan.output]] access.
   *
   * @param expected The assignment targets, which are variables or parts of variables.
   * @param outputColumns The resolved output attributes of `query`, in output order.
   * @param newAlias Factory for aliases wrapping assignment casts.
   */
  def resolveVariableOutputColumns(
      expected: Seq[Expression],
      query: LogicalPlan,
      conf: SQLConf,
      outputColumns: Seq[Attribute],
      newAlias: (Expression, String) => Alias): LogicalPlan = {
    if (expected.size != outputColumns.size) {
      throw new AnalysisException(
        errorClass = "ASSIGNMENT_ARITY_MISMATCH",
        messageParameters = Map(
          "numTarget" -> expected.size.toString,
          "numExpr" -> outputColumns.size.toString))
    }

    val resolved: Seq[NamedExpression] = {
      outputColumns.zip(expected).map { case (inputColumn, expectedTarget) =>
        val target = expectedTarget.dataType
        val sameType = DataTypeUtils.sameType(inputColumn.dataType, target)
        if (sameType && DataType.equalsIgnoreNameAndCompatibleNullability(
            inputColumn.dataType, target)) {
          inputColumn
        } else {
          val path = AssignmentTargetResolution.variableAndFieldNames(expectedTarget)
          val value = AssertNestedNotNull.assign(target, path) { nullableTarget =>
            if (sameType) {
              // Only the check for NULL is needed.
              inputColumn
            } else {
              // SET VAR always uses the ANSI store assignment policy
              val cast = Cast(
                inputColumn,
                nullableTarget,
                Option(conf.sessionLocalTimeZone),
                ansiEnabled = true)
              Cast.tagAssignment(cast, Cast.BY_VARIABLE_ASSIGNMENT, conf)
            }
          }
          newAlias(value, path.last)
        }
      }
    }

    if (resolved == outputColumns) {
      query
    } else {
      Project(resolved, query)
    }
  }

  def resolveOutputColumns(
      tableName: String,
      expected: Seq[Attribute],
      query: LogicalPlan,
      byName: Boolean,
      conf: SQLConf,
      defaultValueFillMode: DefaultValueFillMode.Value = NONE,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck =
        AnsiStoreAssignmentCastCheck.DEFAULT): LogicalPlan = {
    resolveOutputColumnsInternal(
      tableName, expected, query, byName, conf, defaultValueFillMode,
      ansiStoreAssignmentCastCheck, readGenerationExpression)._1
  }

  /**
   * @param readGenerationExpr returns a deferred reader for a target column's generation expression
   *                           if present, so presence checks do not parse or convert the expression
   * @return a tuple of:
   *   - the resolved write plan (same as [[resolveOutputColumns]]); and
   *   - the names of the generated columns that were auto-filled, i.e. computed from their
   *     generation expression because the user did not provide a value for them.
   */
  def resolveOutputColumnsWithGeneratedInfo(
      tableName: String,
      expected: Seq[Attribute],
      query: LogicalPlan,
      byName: Boolean,
      conf: SQLConf,
      defaultValueFillMode: DefaultValueFillMode.Value = NONE,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck,
      readGenerationExpr: Attribute => Option[() => Expression]
  ): (LogicalPlan, Set[String]) = {
    resolveOutputColumnsInternal(
      tableName, expected, query, byName, conf, defaultValueFillMode,
      ansiStoreAssignmentCastCheck, readGenerationExpr)
  }

  private def resolveOutputColumnsInternal(
      tableName: String,
      expected: Seq[Attribute],
      query: LogicalPlan,
      byName: Boolean,
      conf: SQLConf,
      defaultValueFillMode: DefaultValueFillMode.Value,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck,
      readGenerationExpr: Attribute => Option[() => Expression]
  ): (LogicalPlan, Set[String]) = {

    if (expected.size < query.output.size) {
      throw QueryCompilationErrors.cannotWriteTooManyColumnsToTableError(
        tableName, expected.map(_.name), query.output)
    }

    // In RECURSE mode, allow fewer source columns than target by filling trailing columns
    // with defaults. In other modes, a column count mismatch in by-position resolution is
    // an error.
    val fillDefaultValue = defaultValueFillMode == RECURSE
    val errors = new mutable.ArrayBuffer[String]()
    // The resolver also reports which generated columns it auto-filled (not provided by the user).
    val (resolved, autoFilledGenCols) = if (byName) {
      // By-name resolution: the defaultValueFillMode is passed through to control whether
      // missing top-level columns are filled (FILL/RECURSE) and whether missing nested
      // struct fields are also filled (RECURSE only).
      reorderColumnsByName(
        tableName,
        query.output,
        expected,
        conf,
        errors += _,
        Nil,
        defaultValueFillMode,
        enforceFullOutput = true,
        ansiStoreAssignmentCastCheck,
        readGenerationExpr)
    } else {
      if (expected.size > query.output.size && !fillDefaultValue) {
        throw QueryCompilationErrors.cannotWriteNotEnoughColumnsToTableError(
          tableName, expected.map(_.name), query.output)
      }
      resolveColumnsByPosition(
        tableName, query.output, expected, conf, errors += _,
        fillDefaultValue = fillDefaultValue,
        ansiStoreAssignmentCastCheck = ansiStoreAssignmentCastCheck,
        readGenerationExpr = readGenerationExpr)
    }

    if (errors.nonEmpty) {
      throw QueryCompilationErrors.incompatibleDataToTableCannotFindDataError(
        tableName, expected.map(col => toSQLId(Seq(col.name))).mkString(", "))
    }

    val plan = if (autoFilledGenCols.nonEmpty) {
      // The analyzer resolves the generation expressions of the auto-filled generated columns
      // against a projection of the stored columns, after any store assignment cast. Each stored
      // value is computed once per row, also when a lambda function reads it.
      val stored = Project(resolved.filterNot(col => autoFilledGenCols.contains(col.name)), query)
      Project(resolved.map { col =>
        if (autoFilledGenCols.contains(col.name)) col else col.toAttribute
      }, stored)
    } else if (resolved == query.output) {
      query
    } else {
      Project(resolved, query)
    }
    (plan, autoFilledGenCols)
  }

  def resolveUpdate(
      tableName: String,
      value: Expression,
      col: Attribute,
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String],
      defaultValueFillMode: DefaultValueFillMode.Value,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck): Expression = {

    val fillChildDefaultValue = defaultValueFillMode == RECURSE
    (value.dataType, col.dataType) match {
      // no need to reorder inner fields or cast if types are already compatible
      case (valueType, colType) if DataType.equalsIgnoreCompatibleNullability(valueType, colType) =>
        val canWriteExpr = canWrite(
          tableName, valueType, colType, byName = true, conf, addError, colPath,
          ansiStoreAssignmentCastCheck)
        if (canWriteExpr) {
          val nullsHandled = checkNullability(value, col, conf, colPath)
          applyColumnMetadata(nullsHandled, col)
        } else {
          value
        }
      case (valueType: StructType, colType: StructType) =>
        val resolvedValue = resolveStructType(
          tableName, value, valueType, col, colType, byName = true, conf, addError, colPath,
          fillChildDefaultValue, enforceFullOutput = false, ansiStoreAssignmentCastCheck)
        resolvedValue.getOrElse(value)
      case (valueType: ArrayType, colType: ArrayType) =>
        val resolvedValue = resolveArrayType(
          tableName, value, valueType, col, colType, byName = true, conf, addError, colPath,
          fillChildDefaultValue, enforceFullOutput = false, ansiStoreAssignmentCastCheck)
        resolvedValue.getOrElse(value)
      case (valueType: MapType, colType: MapType) =>
        val resolvedValue = resolveMapType(
          tableName, value, valueType, col, colType, byName = true, conf, addError, colPath,
          fillChildDefaultValue, enforceFullOutput = false, ansiStoreAssignmentCastCheck)
        resolvedValue.getOrElse(value)
      case _ =>
        checkUpdate(
          tableName, value, col, conf, addError, colPath, ansiStoreAssignmentCastCheck)
    }
  }

  private def checkUpdate(
      tableName: String,
      value: Expression,
      attr: Attribute,
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String],
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck): Expression = {

    val attrTypeHasCharVarchar = CharVarcharUtils.hasCharVarchar(attr.dataType)
    val attrTypeWithoutCharVarchar = if (attrTypeHasCharVarchar) {
      CharVarcharUtils.replaceCharVarcharWithString(attr.dataType)
    } else {
      attr.dataType
    }

    val canWriteValue = canWrite(
      tableName, value.dataType, withNullableAttributes(attrTypeWithoutCharVarchar),
      byName = true, conf, addError, colPath, ansiStoreAssignmentCastCheck)

    if (canWriteValue) {
      val nullCheckedValue = checkNullability(value, attr, conf, colPath)
      // The other nested types are resolved field by field in `checkField`, which unwraps UDTs. An
      // OBJECT is converted as one value, so its UDTs are unwrapped here.
      val unwrapped = value.dataType match {
        case _: SqlObjectType => unwrapUDT(nullCheckedValue, attrTypeWithoutCharVarchar)
        case _ => nullCheckedValue
      }
      val casted = castNullChecked(unwrapped, attrTypeWithoutCharVarchar, conf, colPath)
      val exprWithStrLenCheck = if (!attrTypeHasCharVarchar ||
          !CharVarcharUtils.shouldApplyWriteSideLengthCheck(conf)) {
        casted
      } else {
        CharVarcharUtils.stringLengthCheck(casted, attr.dataType)
      }
      applyColumnMetadata(exprWithStrLenCheck, attr)
    } else {
      value
    }
  }


  /**
   * Add an [[Alias]] with the name and metadata from the given target table attribute.
   *
   * The metadata may be used by writers to get certain table properties.
   * For example [[org.apache.spark.sql.catalyst.json.JacksonGenerator]]
   * looks for default value metadata to control some behavior.
   * This is not the best design, but it is the way at this time.
   * We should change all the writers to pick up table configuration
   * from the table directly. However, there are many third-party
   * connectors that may rely on this behavior.
   *
   * We also must remove any [[CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY]]
   * metadata from flowing out the top of the query.
   * If we don't do this, the write operation will remain unresolved, or worse
   * it may flip from resolved to unresolved.  We assume that the read-side
   * handling is performed lower in the query.
   *
   * Moreover, we cannot propagate other source metadata, like source table
   * default value definitions without confusing writers with reader metadata.
   * So we need to be sure we block the source metadata from propagating.
   *
   * See SPARK-52772 for a discussion on rewrites that caused trouble with
   * going from resolved to unresolved.
   */
  private def applyColumnMetadata(expr: Expression, column: Attribute): NamedExpression = {
    // We have dealt with the required write-side char/varchar processing.
    // We do not want to transfer that information to the read-side.
    // If we do, the write operation will fail to resolve.
    val requiredMetadata = CharVarcharUtils.cleanMetadata(column.metadata)

    // Make sure that the result has the requiredMetadata and only that.
    //
    // If the expr is a NamedLambdaVariable, it must be from our handling of structured
    // array or map fields; the Alias will be added on the outer structured value.
    //
    // Even an Attribute with the proper name and metadata is not enough to prevent
    // source query metadata leaking to the Write after rewrites, ie:
    //   case a: Attribute if a.name == column.name && a.metadata == requiredMetadata => a
    //
    // The problem is that an Attribute can be replaced by what it refers to, for example:
    //    Project AttrRef(metadata={}, exprId=2)
    //      Project Alias(
    //         cast(AttrRef(metadata={source_field_default_value}, exprId=1) as same_type),
    //         exprId=2,
    //         explicitMetadata=None) -- metadata.isEmpty
    // gets rewritten to:
    //      Project Alias(
    //         AttrRef(metadata={source_field_default_value}, exprId=1),
    //         exprId=2,
    //         explicitMetadata=None) -- metadata.nonEmpty !!
    //
    // So we always add an Alias(expr, name, explicitMetadata = Some(requiredMetadata))
    // to prevent expr from leaking the source query metadata into the Write.
    expr match {
      case v: NamedLambdaVariable if v.name == column.name && v.metadata == requiredMetadata =>
        v
      case _ =>
        // We cannot keep an Alias with the correct name and metadata because the
        // metadata might be derived, and derived metadata is not stable upon rewrites.
        // eg:
        //   Alias(cast(attr, attr.dataType), n).metadata is empty =>
        //   Alias(attr, n).metadata == attr.metadata.
        val stripAlias = expr match {
          case a: Alias => a.child
          case _ => expr
        }
        Alias(stripAlias, column.name)(explicitMetadata = Some(requiredMetadata))
    }
  }

  /**
   * Builds the [[NamedExpression]] for a missing column filled with its default value, applying a
   * write-side CHAR/VARCHAR length check so that non-foldable defaults (e.g. `current_user()`)
   * that exceed the column length are caught at runtime. Uses `getRawType` so it works for both
   * V1 and V2 tables. Shared by the by-name and by-position default-fill paths.
   *
   * We unwrap the default's outer alias before the length check so the check wraps the
   * default value itself, not the alias; `applyColumnMetadata` then re-adds the required
   * alias and metadata afterward.
   */
  private def applyDefaultWithLengthCheck(
      defaultExpr: Expression,
      expectedCol: Attribute,
      conf: SQLConf): NamedExpression = {
    val rawType = CharVarcharUtils.getRawType(expectedCol.dataType, expectedCol.metadata)
      .getOrElse(expectedCol.dataType)
    val checked = if (CharVarcharUtils.hasCharVarchar(rawType) &&
        CharVarcharUtils.shouldApplyWriteSideLengthCheck(conf)) {
      val value = defaultExpr match {
        case a: Alias => a.child
        case other => other
      }
      CharVarcharUtils.stringLengthCheck(value, rawType)
    } else {
      defaultExpr
    }
    applyColumnMetadata(checked, expectedCol)
  }

  private def canWrite(
      tableName: String,
      valueType: DataType,
      expectedType: DataType,
      byName: Boolean,
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String],
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck): Boolean = {
    conf.storeAssignmentPolicy match {
      case StoreAssignmentPolicy.STRICT | StoreAssignmentPolicy.ANSI =>
        DataTypeUtils.canWrite(
          tableName, valueType, expectedType, byName, conf.resolver, colPath.quoted,
          conf.storeAssignmentPolicy, addError, ansiStoreAssignmentCastCheck)
      case _ =>
        if (byName) {
          DataTypeUtils.checkStructNamesInObjects(
            tableName, valueType, expectedType, conf.resolver, colPath.quoted)
        }
        true
    }
  }

  private def reorderColumnsByName(
      tableName: String,
      inputCols: Seq[NamedExpression],
      expectedCols: Seq[Attribute],
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String] = Nil,
      defaultValueFillMode: DefaultValueFillMode.Value,
      enforceFullOutput: Boolean = false,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck,
      readGenerationExpr: Attribute => Option[() => Expression] = readGenerationExpression
  ): (Seq[NamedExpression], Set[String]) = {
    // Names of generated columns that were auto-filled (not provided by the user). Only populated
    // for top-level columns, since generated columns cannot be nested.
    val autoFilledGenCols = mutable.Set.empty[String]
    val matchedCols = mutable.HashSet.empty[String]
    val reordered = expectedCols.flatMap { expectedCol =>
      val matched = inputCols.filter(col => conf.resolver(col.name, expectedCol.name))
      val newColPath = colPath :+ expectedCol.name
      if (matched.isEmpty) {
        // Check for generated column expression first, before falling back to defaults,
        // since getDefaultValueExprOrNullLit may return null for nullable columns.
        readGenerationExpr(expectedCol) match {
          case Some(readExpr) =>
            autoFilledGenCols += expectedCol.name
            // The references are left unresolved here. `resolveOutputColumnsInternal` resolves them
            // against the stored columns, so the generated value is computed from the values as
            // they will be written. References to other generated columns are not allowed.
            Some(applyColumnMetadata(readExpr(), expectedCol))
          case None =>
            val useNullAsDefault =
              useNullAsDefaultForMissingColumn(expectedCols, conf, readGenerationExpr)
            val defaultExpr = if (Set(FILL, RECURSE).contains(defaultValueFillMode)) {
              getDefaultValueExprOrNullLit(expectedCol, useNullAsDefault)
            } else {
              None
            }
            if (defaultExpr.isDefined) {
              Some(applyDefaultWithLengthCheck(defaultExpr.get, expectedCol, conf))
            } else {
              throw QueryCompilationErrors.incompatibleDataToTableCannotFindDataError(
                tableName, newColPath.quoted
              )
            }
        }
      } else if (matched.length > 1) {
        throw QueryCompilationErrors.incompatibleDataToTableAmbiguousColumnNameError(
          tableName, newColPath.quoted
        )
      } else {
        matchedCols += matched.head.name
        val matchedCol = matched.head
        val actualExpectedCol = expectedCol.withDataType {
          CharVarcharUtils.getRawTypeWithNullability(expectedCol).getOrElse(expectedCol.dataType)
        }
        val childFillDefaultValue = defaultValueFillMode == RECURSE
        (matchedCol.dataType, actualExpectedCol.dataType) match {
          case (matchedType: StructType, expectedType: StructType) =>
            resolveStructType(
              tableName, matchedCol, matchedType, actualExpectedCol, expectedType,
              byName = true, conf, addError, newColPath, childFillDefaultValue, enforceFullOutput,
              ansiStoreAssignmentCastCheck)
          case (matchedType: ArrayType, expectedType: ArrayType) =>
            resolveArrayType(
              tableName, matchedCol, matchedType, actualExpectedCol, expectedType,
              byName = true, conf, addError, newColPath, childFillDefaultValue, enforceFullOutput,
              ansiStoreAssignmentCastCheck)
          case (matchedType: MapType, expectedType: MapType) =>
            resolveMapType(
              tableName, matchedCol, matchedType, actualExpectedCol, expectedType,
              byName = true, conf, addError, newColPath, childFillDefaultValue, enforceFullOutput,
              ansiStoreAssignmentCastCheck)
          case _ =>
            checkField(
              tableName, actualExpectedCol, matchedCol, byName = true, conf, addError, newColPath,
              ansiStoreAssignmentCastCheck)
        }
      }
    }

    val output = if (reordered.length == expectedCols.length) {
      if (matchedCols.size < inputCols.length) {
        val extraCols = inputCols.filterNot(col => matchedCols.contains(col.name))
          .map(col => toSQLId(Seq(col.name))).mkString(", ")
        if (colPath.isEmpty) {
          throw QueryCompilationErrors.incompatibleDataToTableExtraColumnsError(tableName,
            extraCols)
        } else {
          throw QueryCompilationErrors.incompatibleDataToTableExtraStructFieldsError(
            tableName, colPath.quoted, extraCols)
        }
      } else {
        reordered
      }
    } else if (enforceFullOutput) {
      val colName =
        if (colPath.nonEmpty) colPath.quoted
        else expectedCols.map(col => toSQLId(Seq(col.name))).mkString(", ")
      throw QueryCompilationErrors.incompatibleDataToTableCannotFindDataError(tableName, colName)
    } else {
      Nil
    }
    (output, autoFilledGenCols.toSet)
  }

  private def resolveColumnsByPosition(
      tableName: String,
      inputCols: Seq[NamedExpression],
      expectedCols: Seq[Attribute],
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String] = Nil,
      fillDefaultValue: Boolean = false,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck,
      readGenerationExpr: Attribute => Option[() => Expression] = readGenerationExpression
  ): (Seq[NamedExpression], Set[String]) = {
    // Names of generated columns that were auto-filled (not provided by the user). Only populated
    // for top-level columns, since generated columns cannot be nested.
    val autoFilledGenCols = mutable.Set.empty[String]
    val actualExpectedCols = expectedCols.map { attr =>
      attr.withDataType {
        CharVarcharUtils.getRawTypeWithNullability(attr).getOrElse(attr.dataType)
      }
    }
    if (inputCols.size > actualExpectedCols.size) {
      val extraColsStr = inputCols.takeRight(inputCols.size - actualExpectedCols.size)
        .map(col => toSQLId(Seq(col.name)))
        .mkString(", ")
      if (colPath.isEmpty) {
        throw QueryCompilationErrors.cannotWriteTooManyColumnsToTableError(tableName,
          actualExpectedCols.map(_.name), inputCols.map(_.toAttribute))
      } else {
        throw QueryCompilationErrors.incompatibleDataToTableExtraStructFieldsError(
          tableName, colPath.quoted, extraColsStr
        )
      }
    } else if (inputCols.size < actualExpectedCols.size && !fillDefaultValue) {
      val missingCols = actualExpectedCols.drop(inputCols.size)
      val missingColsStr = missingCols
        .map(col => toSQLId(Seq(col.name)))
        .mkString(", ")
      if (colPath.isEmpty) {
        throw QueryCompilationErrors.cannotWriteNotEnoughColumnsToTableError(tableName,
          actualExpectedCols.map(_.name), inputCols.map(_.toAttribute))
      } else {
        throw QueryCompilationErrors.incompatibleDataToTableStructMissingFieldsError(
          tableName, colPath.quoted, missingColsStr
        )
      }
    }

    val matched = inputCols.zip(actualExpectedCols).flatMap { case (inputCol, expectedCol) =>
      val newColPath = colPath :+ expectedCol.name
      (inputCol.dataType, expectedCol.dataType) match {
        case (inputType: StructType, expectedType: StructType) =>
          resolveStructType(
            tableName, inputCol, inputType, expectedCol, expectedType,
            byName = false, conf, addError, newColPath, fillDefaultValue, enforceFullOutput = true,
            ansiStoreAssignmentCastCheck)
        case (inputType: ArrayType, expectedType: ArrayType) =>
          resolveArrayType(
            tableName, inputCol, inputType, expectedCol, expectedType,
            byName = false, conf, addError, newColPath, fillDefaultValue, enforceFullOutput = true,
            ansiStoreAssignmentCastCheck)
        case (inputType: MapType, expectedType: MapType) =>
          resolveMapType(
            tableName, inputCol, inputType, expectedCol, expectedType,
            byName = false, conf, addError, newColPath, fillDefaultValue, enforceFullOutput = true,
            ansiStoreAssignmentCastCheck)
        case _ =>
          checkField(tableName, expectedCol, inputCol, byName = false, conf, addError, newColPath,
            ansiStoreAssignmentCastCheck)
      }
    }

    val trailingCols = actualExpectedCols.drop(inputCols.size)
    if (colPath.isEmpty &&
        trailingCols.exists(col => readGenerationExpr(col).isDefined)) {
      throw QueryCompilationErrors.cannotWriteNotEnoughColumnsToTableError(
        tableName, actualExpectedCols.map(_.name), inputCols.map(_.toAttribute))
    }

    val defaults = if (fillDefaultValue || trailingCols.nonEmpty) {
      trailingCols.map { expectedCol =>
        // Check for generated column expression first, before falling back to defaults.
        readGenerationExpr(expectedCol) match {
          case Some(readExpr) =>
            autoFilledGenCols += expectedCol.name
            // The references are resolved as in the by-name path. The stored columns have the
            // names of the table columns, even when the query uses different names.
            applyColumnMetadata(readExpr(), expectedCol)
          case None =>
            val useNullAsDefault =
              useNullAsDefaultForMissingColumn(actualExpectedCols, conf, readGenerationExpr)
            val defaultExpr = if (fillDefaultValue) {
              getDefaultValueExprOrNullLit(
                expectedCol, useNullAsDefault)
            } else {
              None
            }
            if (defaultExpr.isDefined) {
              applyDefaultWithLengthCheck(defaultExpr.get, expectedCol, conf)
            } else {
              throw QueryCompilationErrors.incompatibleDataToTableCannotFindDataError(
                tableName, (colPath :+ expectedCol.name).quoted)
            }
        }
      }
    } else {
      Nil
    }

    val result = matched ++ defaults
    if (result.length != actualExpectedCols.size) {
      val colName =
        if (colPath.nonEmpty) colPath.quoted
        else actualExpectedCols.map(col => toSQLId(Seq(col.name))).mkString(", ")
      throw QueryCompilationErrors.incompatibleDataToTableCannotFindDataError(tableName, colName)
    }
    (result, autoFilledGenCols.toSet)
  }

  private[sql] def checkNullability(
      input: Expression,
      expected: Attribute,
      conf: SQLConf,
      colPath: Seq[String]): Expression = {
    if (requiresNullChecks(input, expected, conf)) {
      AssertNotNull(input, colPath)
    } else {
      input
    }
  }

  private def requiresNullChecks(
      input: Expression,
      attr: Attribute,
      conf: SQLConf): Boolean = {
    input.nullable && !attr.nullable && conf.storeAssignmentPolicy != StoreAssignmentPolicy.LEGACY
  }

  // scalastyle:off argcount
  private def resolveStructType(
      tableName: String,
      input: Expression,
      inputType: StructType,
      expected: Attribute,
      expectedType: StructType,
      byName: Boolean,
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String],
      fillDefaultValue: Boolean,
      enforceFullOutput: Boolean,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck): Option[NamedExpression] = {
    val nullCheckedInput = checkNullability(input, expected, conf, colPath)
    // Under LEGACY store assignment policy, `requiresNullChecks` skips `AssertNotNull`, which
    // would otherwise downgrade a NOT NULL field inside a nullable struct to nullable via
    // `GetStructField`. Since `struct` is only evaluated in the non-null branch of
    // `If(IsNull(nullCheckedInput), ...)`, wrap `nullCheckedInput` in `KnownNotNull` there.
    val structInput =
      if (conf.storeAssignmentPolicy == StoreAssignmentPolicy.LEGACY &&
          nullCheckedInput.nullable && inputType.fields.exists(!_.nullable)) {
        KnownNotNull(nullCheckedInput)
      } else {
        nullCheckedInput
      }
    val fields = inputType.zipWithIndex.map { case (f, i) =>
      Alias(GetStructField(structInput, i, Some(f.name)), f.name)()
    }
    val defaultValueMode = if (fillDefaultValue) RECURSE else NONE
    // Generated columns cannot be nested, so the auto-filled set is always empty here.
    val (resolved, _) = if (byName) {
      reorderColumnsByName(tableName, fields, toAttributes(expectedType), conf, addError, colPath,
        defaultValueMode, enforceFullOutput, ansiStoreAssignmentCastCheck)
    } else {
      resolveColumnsByPosition(
        tableName, fields, toAttributes(expectedType), conf, addError, colPath, fillDefaultValue,
        ansiStoreAssignmentCastCheck)
    }
    if (resolved.length == expectedType.length) {
      val struct = CreateStruct(resolved)
      val res = if (nullCheckedInput.nullable) {
        If(IsNull(nullCheckedInput), Literal(null, struct.dataType), struct)
      } else {
        struct
      }
      Some(applyColumnMetadata(res, expected))
    } else if (enforceFullOutput) {
      val colName =
        if (colPath.nonEmpty) colPath.quoted
        else expectedType.fields.map(_.name).map(toSQLId).mkString(", ")
      throw QueryCompilationErrors.incompatibleDataToTableCannotFindDataError(tableName, colName)
    } else {
      None
    }
  }

  private def resolveArrayType(
      tableName: String,
      input: Expression,
      inputType: ArrayType,
      expected: Attribute,
      expectedType: ArrayType,
      byName: Boolean,
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String],
      fillDefaultValue: Boolean,
      enforceFullOutput: Boolean,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck): Option[NamedExpression] = {
    val nullCheckedInput = checkNullability(input, expected, conf, colPath)
    val param = NamedLambdaVariable("element", inputType.elementType, inputType.containsNull)
    val fakeAttr =
      AttributeReference("element", expectedType.elementType, expectedType.containsNull)()
    // Generated columns cannot be nested, so the auto-filled set is always empty here.
    val (res, _) = if (byName) {
      val defaultValueMode = if (fillDefaultValue) RECURSE else NONE
      reorderColumnsByName(tableName, Seq(param), Seq(fakeAttr), conf, addError, colPath,
        defaultValueMode, enforceFullOutput, ansiStoreAssignmentCastCheck)
    } else {
      resolveColumnsByPosition(
        tableName, Seq(param), Seq(fakeAttr), conf, addError, colPath, fillDefaultValue,
        ansiStoreAssignmentCastCheck)
    }
    if (res.length == 1) {
      val castedArray =
        if (res.head == param) {
          // If the element type is the same, we can reuse the input array directly.
          nullCheckedInput
        } else {
          val func = LambdaFunction(res.head, Seq(param))
          ArrayTransform(nullCheckedInput, func)
        }
      Some(applyColumnMetadata(castedArray, expected))
    } else if (enforceFullOutput) {
      val colName = if (colPath.nonEmpty) colPath.quoted else toSQLId(expected.name)
      throw QueryCompilationErrors.incompatibleDataToTableCannotFindDataError(tableName, colName)
    } else {
      None
    }
  }

  private def resolveMapType(
      tableName: String,
      input: Expression,
      inputType: MapType,
      expected: Attribute,
      expectedType: MapType,
      byName: Boolean,
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String],
      fillDefaultValue: Boolean,
      enforceFullOutput: Boolean,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck): Option[NamedExpression] = {
    val nullCheckedInput = checkNullability(input, expected, conf, colPath)

    val keyParam = NamedLambdaVariable("key", inputType.keyType, nullable = false)
    val fakeKeyAttr = AttributeReference("key", expectedType.keyType, nullable = false)()
    val defaultValueFillMode = if (fillDefaultValue) RECURSE else NONE
    // Generated columns cannot be nested, so the auto-filled set is always empty here.
    val (resKey, _) = if (byName) {
      reorderColumnsByName(tableName, Seq(keyParam), Seq(fakeKeyAttr), conf, addError, colPath,
        defaultValueFillMode, enforceFullOutput, ansiStoreAssignmentCastCheck)
    } else {
      resolveColumnsByPosition(
        tableName, Seq(keyParam), Seq(fakeKeyAttr), conf, addError, colPath, fillDefaultValue,
        ansiStoreAssignmentCastCheck)
    }

    val valueParam =
      NamedLambdaVariable("value", inputType.valueType, inputType.valueContainsNull)
    val fakeValueAttr =
      AttributeReference("value", expectedType.valueType, expectedType.valueContainsNull)()
    // Generated columns cannot be nested, so the auto-filled set is always empty here.
    val (resValue, _) = if (byName) {
      reorderColumnsByName(tableName, Seq(valueParam), Seq(fakeValueAttr), conf, addError, colPath,
        defaultValueFillMode, enforceFullOutput, ansiStoreAssignmentCastCheck)
    } else {
      resolveColumnsByPosition(
        tableName, Seq(valueParam), Seq(fakeValueAttr), conf, addError, colPath, fillDefaultValue,
        ansiStoreAssignmentCastCheck)
    }

    if (resKey.length == 1 && resValue.length == 1) {
      // If the key and value expressions have not changed, we just check original map field.
      // Otherwise, we construct a new map by adding transformations to the keys and values.
      val casted =
        if (resKey.head == keyParam && resValue.head == valueParam) {
          nullCheckedInput
        } else {
          val newKeys = if (resKey.head != keyParam) {
            val keyFunc = LambdaFunction(resKey.head, Seq(keyParam))
            ArrayTransform(MapKeys(nullCheckedInput), keyFunc)
          } else {
            MapKeys(nullCheckedInput)
          }
          val newValues = if (resValue.head != valueParam) {
            val valueFunc = LambdaFunction(resValue.head, Seq(valueParam))
            ArrayTransform(MapValues(nullCheckedInput), valueFunc)
          } else {
            MapValues(nullCheckedInput)
          }
          MapFromArrays(newKeys, newValues)
        }
      Some(applyColumnMetadata(casted, expected))
    } else if (enforceFullOutput) {
      val colName = if (colPath.nonEmpty) colPath.quoted else toSQLId(expected.name)
      throw QueryCompilationErrors.incompatibleDataToTableCannotFindDataError(tableName, colName)
    } else {
      None
    }
  }
  // scalastyle:on argcount

  private def useNullAsDefaultForMissingColumn(
      expectedCols: Seq[Attribute],
      conf: SQLConf,
      readGenerationExpr: Attribute => Option[() => Expression]): Boolean = {
    conf.useNullsForMissingDefaultColumnValues &&
      (conf.generatedColumnAllowNullableIngest ||
        !expectedCols.exists(c => readGenerationExpr(c).isDefined))
  }

  private def readGenerationExpression(attr: Attribute): Option[() => Expression] = {
    GeneratedColumn.getGenerationExpression(attr.metadata)
      .map(sql => () => StoredSqlText.withStoredText(CatalystSqlParser.parseExpression(sql)))
  }

  // For table insertions, capture the overflow errors and show proper message.
  // Without this method, the overflow errors of castings will show hints for turning off ANSI SQL
  // mode, which are not helpful since the behavior is controlled by the store assignment policy.
  def checkCastOverflowInTableInsert(cast: Cast, columnName: String): Expression = {
    if (canCauseCastOverflow(cast)) {
      CheckOverflowInTableInsert(cast, columnName)
    } else {
      cast
    }
  }

  def suitableForByNameCheck(
      byName: Boolean,
      expected: Seq[Attribute],
      queryOutput: Seq[Attribute]): Unit = {
    if (!byName && expected.size == queryOutput.size &&
      expected.forall(e => queryOutput.exists(p => conf.resolver(p.name, e.name))) &&
      expected.zip(queryOutput).exists(e => !conf.resolver(e._1.name, e._2.name))) {
      logWarning("The query columns and the table columns have same names but different " +
        "orders. You can use INSERT [INTO | OVERWRITE] BY NAME to reorder the query columns to " +
        "align with the table columns.")
    }
  }

  private def containsIntegralOrDecimalType(dt: DataType): Boolean = dt match {
    case _: IntegralType | _: DecimalType => true
    case a: ArrayType => containsIntegralOrDecimalType(a.elementType)
    case m: MapType =>
      containsIntegralOrDecimalType(m.keyType) || containsIntegralOrDecimalType(m.valueType)
    case StructLike(fields) =>
      fields.exists(f => containsIntegralOrDecimalType(f.dataType))
    case _ => false
  }

  private def canCauseCastOverflow(cast: Cast): Boolean = {
    containsIntegralOrDecimalType(cast.dataType) &&
      !Cast.canUpCast(cast.child.dataType, cast.dataType)
  }

  private def checkField(
      tableName: String,
      tableAttr: Attribute,
      queryExpr: NamedExpression,
      byName: Boolean,
      conf: SQLConf,
      addError: String => Unit,
      colPath: Seq[String],
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck): Option[NamedExpression] = {

    val attrTypeHasCharVarchar = CharVarcharUtils.hasCharVarchar(tableAttr.dataType)
    val attrTypeWithoutCharVarchar = if (attrTypeHasCharVarchar) {
      CharVarcharUtils.replaceCharVarcharWithString(tableAttr.dataType)
    } else {
      tableAttr.dataType
    }

    val canWriteExpr = canWrite(
      tableName, queryExpr.dataType, withNullableAttributes(attrTypeWithoutCharVarchar),
      byName, conf, addError, colPath, ansiStoreAssignmentCastCheck)

    if (canWriteExpr) {
      val prepared =
        if (DataTypeUtils.sameType(tableAttr.dataType, queryExpr.dataType)) {
          // If the types are an exact match, we can leave UDTs alone,
          // we obviously do not need a cast, and the constraints of the target
          // table char/varchar types must be met.
          queryExpr
        } else {
          val udtUnwrapped = unwrapUDT(queryExpr, attrTypeWithoutCharVarchar)
          val casted = castNullChecked(udtUnwrapped, attrTypeWithoutCharVarchar, conf, colPath)
          if (!attrTypeHasCharVarchar ||
              !CharVarcharUtils.shouldApplyWriteSideLengthCheck(conf)) {
            casted
          } else {
            CharVarcharUtils.stringLengthCheck(casted, tableAttr.dataType)
          }
        }
      val nullChecked = checkNullability(prepared, tableAttr, conf, colPath)
      Some(applyColumnMetadata(nullChecked, tableAttr))
    } else {
      None
    }
  }

  /**
   * Replaces the UDT values in `expr` with their SQL values. Inside an OBJECT, which is converted
   * as one value, a UDT is kept where `expected`, the type of the column, also has a UDT, and a
   * value without a UDT to replace is used as it is.
   */
  private def unwrapUDT(
      expr: Expression,
      expected: DataType,
      inObject: Boolean = false): Expression = expr.dataType match {
    case dt if inObject && !hasUDTToUnwrap(dt, expected) => expr

    case ArrayType(et, containsNull) =>
      val param = NamedLambdaVariable("element", et, containsNull)
      val expectedElement = expected match {
        case ArrayType(elementType, _) => elementType
        case _ => NullType
      }
      val func = LambdaFunction(unwrapUDT(param, expectedElement, inObject), Seq(param))
      ArrayTransform(expr, func)

    case MapType(kt, vt, valueContainsNull) =>
      val keyParam = NamedLambdaVariable("key", kt, nullable = false)
      val valueParam = NamedLambdaVariable("value", vt, valueContainsNull)
      val (expectedKey, expectedValue) = expected match {
        case MapType(keyType, valueType, _) => (keyType, valueType)
        case _ => (NullType, NullType)
      }
      val keyFunc = LambdaFunction(unwrapUDT(keyParam, expectedKey, inObject), Seq(keyParam))
      val valueFunc =
        LambdaFunction(unwrapUDT(valueParam, expectedValue, inObject), Seq(valueParam))
      val newKeys = ArrayTransform(MapKeys(expr), keyFunc)
      val newValues = ArrayTransform(MapValues(expr), valueFunc)
      MapFromArrays(newKeys, newValues)

    case st: StructType =>
      // Inside an OBJECT, the cast checks the nullability of the fields, so keep it here.
      val nonNull = if (inObject) KnownNotNull(expr) else expr
      val newFieldExprs = st.indices.map { i =>
        unwrapUDT(GetStructField(nonNull, i), fieldType(expected, i), inObject)
      }
      val struct = CreateNamedStruct(st.zip(newFieldExprs).flatMap {
        case (field, newExpr) => Seq(Literal(field.name), newExpr)
      })
      if (expr.nullable) {
        If(IsNull(expr), Literal(null, struct.dataType), struct)
      } else {
        struct
      }

    case o: SqlObjectType if !expr.deterministic && hasUDTToUnwrap(o, expected) =>
      // The null check and each attribute below read the value, so evaluate it only once.
      With(expr) { case Seq(value) => unwrapUDT(value, expected, inObject) }

    case o: SqlObjectType if hasUDTToUnwrap(o, expected) =>
      val newFields = o.fields.toSeq.zipWithIndex.map { case (field, i) =>
        field -> unwrapUDT(
          GetStructField(KnownNotNull(expr), i), fieldType(expected, i), inObject = true)
      }
      val struct = CreateNamedStruct(newFields.flatMap {
        case (field, newExpr) => Seq(Literal(field.name), newExpr)
      })
      val nullChecked = if (expr.nullable) {
        If(IsNull(expr), Literal(null, struct.dataType), struct)
      } else {
        struct
      }
      CreateObjectValue(nullChecked, SqlObjectType(newFields.map { case (field, newExpr) =>
        field.copy(dataType = newExpr.dataType)
      }.toArray))

    case _: UserDefinedType[_] => UnwrapUDT(expr)

    case _ => expr
  }

  /** Whether `dataType`, inside an OBJECT, has a UDT where `expected` does not. */
  private def hasUDTToUnwrap(dataType: DataType, expected: DataType): Boolean =
    (dataType, expected) match {
      case (_: UserDefinedType[_], _) => !expected.isInstanceOf[UserDefinedType[_]]
      case (ArrayType(et, _), ArrayType(expectedElement, _)) =>
        hasUDTToUnwrap(et, expectedElement)
      case (MapType(kt, vt, _), MapType(expectedKey, expectedValue, _)) =>
        hasUDTToUnwrap(kt, expectedKey) || hasUDTToUnwrap(vt, expectedValue)
      case (StructLike(fields), _) =>
        fields.zipWithIndex.exists { case (field, i) =>
          hasUDTToUnwrap(field.dataType, fieldType(expected, i))
        }
      case _ => dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])
    }

  private def fieldType(dataType: DataType, ordinal: Int): DataType = dataType match {
    case StructLike(fields) if ordinal < fields.length => fields(ordinal).dataType
    case _ => NullType
  }

  /**
   * The type to compare a value with: only an actual NULL in a NOT NULL attribute of an OBJECT
   * fails, see `castNullChecked`. What is outside of an OBJECT keeps its nullability.
   */
  private def withNullableAttributes(dataType: DataType): DataType =
    dataType.transformRecursively { case o: SqlObjectType => o.asNullable }

  /**
   * Casts a value to the type of its column. An OBJECT is cast as one value, and so is a VARIANT
   * to a type that contains an OBJECT. So this also checks for a NULL in a NOT NULL attribute,
   * under every store assignment policy, unless the types rule out such a NULL. What is outside of
   * an OBJECT is not checked here.
   */
  private def castNullChecked(
      expr: Expression,
      expectedType: DataType,
      conf: SQLConf,
      colPath: Seq[String]): Expression = {
    val direct = cast(expr, expectedType, conf, colPath.quoted)
    val nullableType = withNullableAttributes(expectedType)
    if (nullableType == expectedType ||
        (direct.resolved && Cast.neverAddsNestedNull(expr.dataType, expectedType))) {
      direct
    } else {
      val target = AssertNestedNotNull.withNullableFields(expectedType)
      AssertNestedNotNull(cast(expr, nullableType, conf, colPath.quoted), target, colPath)
    }
  }

  private def cast(
      expr: Expression,
      expectedType: DataType,
      conf: SQLConf,
      colName: String): Expression = {

    conf.storeAssignmentPolicy match {
      case StoreAssignmentPolicy.ANSI =>
        val cast = Cast(expr, expectedType, Option(conf.sessionLocalTimeZone), ansiEnabled = true)
        Cast.tagAssignment(cast, Cast.BY_TABLE_INSERTION, conf)
        checkCastOverflowInTableInsert(cast, colName)

      case StoreAssignmentPolicy.LEGACY =>
        val cast =
          Cast(expr, expectedType, Option(conf.sessionLocalTimeZone), ansiEnabled = false)
        Cast.tagAssignment(cast, Cast.BY_TABLE_INSERTION, conf)
        cast

      case _ =>
        val cast = Cast(expr, expectedType, Option(conf.sessionLocalTimeZone))
        Cast.tagAssignment(cast, Cast.BY_TABLE_INSERTION, conf)
        cast
    }
  }
}
