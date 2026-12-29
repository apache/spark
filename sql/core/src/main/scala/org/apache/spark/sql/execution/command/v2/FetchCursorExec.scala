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

package org.apache.spark.sql.execution.command.v2

import java.util.Locale

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{InternalRow, SqlScriptingContextManager}
import org.apache.spark.sql.catalyst.analysis.{AnalysisErrorAt, FakeLocalCatalog, FakeSystemCatalog}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, CursorReference, Expression, GenericInternalRow, Literal, VariableReference}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNestedNotNull
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.errors.DataTypeErrorsBase
import org.apache.spark.sql.errors.QueryCompilationErrors.unresolvedVariableError
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.v2.LeafV2CommandExec
import org.apache.spark.sql.scripting.{CursorFetching, CursorOpened}
import org.apache.spark.sql.types.{DataType, SqlObjectType}

/**
 * Physical plan node for fetching from cursors.
 *
 * Fetches the next row from the result iterator that was created at OPEN time.
 * On first fetch, transitions from Opened to Fetching state.
 *
 * Assigns fetched values to target variables with ANSI store assignment rules.
 *
 * @param cursor CursorReference resolved during analysis phase
 * @param targetVariables Variables to fetch into
 */
case class FetchCursorExec(
    cursor: Expression,
    targetVariables: Seq[VariableReference]) extends LeafV2CommandExec with DataTypeErrorsBase {

  override protected def run(): Seq[InternalRow] = {
    // Extract CursorReference from the resolved cursor expression
    val cursorRef = cursor.asInstanceOf[CursorReference]

    val scriptingContext = CursorCommandUtils.getScriptingContext(cursorRef.definition.name)

    // Get current cursor state
    val currentState = scriptingContext.getCursorState(cursorRef).getOrElse(
      throw new AnalysisException(
        errorClass = "CURSOR_NOT_FOUND",
        messageParameters = Map("cursorName" -> toSQLId(cursorRef.definition.name))))

    // Get iterator based on current state
    val (iterator, outputSchema) = currentState match {
      case CursorOpened(iter, schema) =>
        // First fetch - transition to Fetching state
        // Iterator was already created at OPEN time
        scriptingContext.updateCursorState(
          cursorRef.normalizedName,
          cursorRef.scopeLabel,
          CursorFetching(iter, schema))
        (iter, schema)

      case CursorFetching(iter, schema) =>
        // Subsequent fetch - use existing iterator
        (iter, schema)

      case _ =>
        throw new AnalysisException(
          errorClass = "CURSOR_NOT_OPEN",
          messageParameters = Map("cursorName" -> toSQLId(cursorRef.definition.name)))
    }

    // Get next row from iterator
    if (!iterator.hasNext) {
      throw new AnalysisException(
        errorClass = "CURSOR_NO_MORE_ROWS",
        messageParameters = Map("cursorName" -> toSQLId(cursorRef.definition.name)))
    }

    // Get InternalRow directly - no conversion needed
    val currentRow = iterator.next()

    // Resolve every target against its live declaration, which may have been replaced since the
    // plan was analyzed, and prepare every assignment before changing any variable.
    val tempVariables = session.sessionState.catalogManager.tempVariableManager
    tempVariables.synchronized {
      val assignments =
        // SQL Standard special case: FETCH multiple columns INTO single STRUCT variable
        if (shouldFetchIntoStruct(targetVariables, currentRow)) {
          Seq(fetchIntoStruct(
            targetVariables.head,
            targetVariables.head.dataType.asInstanceOf[org.apache.spark.sql.types.StructType],
            currentRow,
            outputSchema))
        } else {
          // Regular case: one-to-one column-to-variable assignment
          fetchIntoVariables(targetVariables, currentRow, outputSchema)
        }
      assignments.foreach(_.apply())
    }

    Nil
  }

  /**
   * Determines if the fetch should use the struct special case.
   * Returns true if there's exactly one target variable, it's a struct type,
   * and there are multiple cursor columns.
   */
  private def shouldFetchIntoStruct(
      targetVariables: Seq[VariableReference],
      currentRow: InternalRow): Boolean = {
    targetVariables.length == 1 &&
      currentRow.numFields > 1 &&
      targetVariables.head.dataType.isInstanceOf[org.apache.spark.sql.types.StructType]
  }

  /**
   * Prepares the regular one-to-one assignment of cursor columns to variables.
   * Applies ANSI store assignment rules with type casting.
   */
  private def fetchIntoVariables(
      targetVariables: Seq[VariableReference],
      currentRow: InternalRow,
      outputSchema: Seq[Attribute]): Seq[() => Unit] = {
    // Validate arity
    if (targetVariables.length != currentRow.numFields) {
      throw new AnalysisException(
        errorClass = "ASSIGNMENT_ARITY_MISMATCH",
        messageParameters = Map(
          "numTarget" -> targetVariables.length.toString,
          "numExpr" -> currentRow.numFields.toString))
    }

    // Prepare the assignment of each column to its corresponding variable
    targetVariables.zipWithIndex.map { case (varRef, idx) =>
      val sourceValue = currentRow.get(idx, outputSchema(idx).dataType)
      val castedValue = applyCastIfNeeded(
        sourceValue, outputSchema(idx), varRef.dataType, Seq(varRef.identifier.name))

      prepareAssignment(varRef, castedValue)
    }
  }

  /**
   * Converts a fetched value to `targetType` with the ANSI store assignment cast. Fails for a UUID
   * conversion, for a conversion whose source or target type contains an OBJECT and whose cast
   * fails its type check, and with NOT_NULL_ASSERT_VIOLATION if the value is NULL in a nested
   * struct field, array element, map key or map value that `targetType` declares as NOT NULL.
   * `path` names the value in that error. Other conversions are evaluated without a type check.
   * Returns the value unchanged if its type equals `targetType` apart from the case of field names,
   * under case-insensitive analysis, and `targetType` allowing more NULLs.
   */
  private def applyCastIfNeeded(
      sourceValue: Any,
      source: Attribute,
      targetType: DataType,
      path: Seq[String]): Any = {
    if (DataTypeUtils.sameType(source.dataType, targetType) &&
        DataType.equalsIgnoreNameAndCompatibleNullability(source.dataType, targetType)) {
      sourceValue
    } else {
      val cast = Cast(
        Literal(sourceValue, source.dataType),
        AssertNestedNotNull.withNullableFields(targetType),
        Option(session.sessionState.conf.sessionLocalTimeZone),
        ansiEnabled = true)
      // FETCH evaluates casts directly, bypassing the analyzer's assignment checks.
      if (Cast.convertsUuid(source.dataType, targetType)) {
        source.dataTypeMismatch(source, cast.castWithoutSuggestion)
      }
      if (Seq(source.dataType, targetType).exists(
          _.existsRecursively(_.isInstanceOf[SqlObjectType]))) {
        Cast.tagAssignment(cast, Cast.BY_VARIABLE_ASSIGNMENT, session.sessionState.conf)
        cast.checkInputDataTypes() match {
          case mismatch: DataTypeMismatch => source.dataTypeMismatch(source, mismatch)
          case _ =>
        }
      }
      val value = AssertNestedNotNull.assign(targetType, path)(_ => cast) match {
        case a: AssertNestedNotNull => a.withoutRedundantCheck
        case other => other
      }
      value.eval(InternalRow.empty)
    }
  }

  /**
   * Prepares the assignment of a value to a variable, handling case sensitivity properly. The
   * target is resolved against its live declaration, so the returned action must run in the same
   * critical section.
   */
  private def prepareAssignment(
      varRef: VariableReference,
      value: Any): () => Unit = {
    val namePartsCaseAdjusted = if (session.sessionState.conf.caseSensitiveAnalysis) {
      varRef.originalNameParts
    } else {
      varRef.originalNameParts.map(_.toLowerCase(Locale.ROOT))
    }

    // Select the appropriate variable manager based on the catalog
    // This logic matches SetVariableExec.prepareVariable()
    val tempVariableManager = session.sessionState.catalogManager.tempVariableManager
    val scriptingVariableManager = SqlScriptingContextManager.get().flatMap(_.getVariableManager)

    val variableManager = varRef.catalog match {
      case FakeLocalCatalog if scriptingVariableManager.isEmpty =>
        throw SparkException.internalError("FetchCursorExec: Variable has FakeLocalCatalog, " +
          "but ScriptingVariableManager is None.")

      case FakeLocalCatalog if scriptingVariableManager.get.get(namePartsCaseAdjusted).isEmpty =>
        throw SparkException.internalError("Local variable should be present in FetchCursorExec " +
          "because ResolveFetchCursor has already determined it exists.")

      case FakeLocalCatalog => scriptingVariableManager.get

      case FakeSystemCatalog if tempVariableManager.get(namePartsCaseAdjusted).isEmpty =>
        throw unresolvedVariableError(
          namePartsCaseAdjusted, Seq(Seq("SYSTEM", "SESSION")), varRef.origin)

      case FakeSystemCatalog => tempVariableManager

      case c => throw SparkException.internalError("Unexpected catalog in FetchCursorExec: " + c)
    }

    // A variable replaced with the same type keeps being assigned through its current definition.
    val current = variableManager.get(namePartsCaseAdjusted).get
    if (current.currentValue.dataType != varRef.dataType) {
      throw new SparkException(
        errorClass = "VARIABLE_TYPE_CHANGED",
        messageParameters = Map(
          "variableName" -> toSQLId(namePartsCaseAdjusted),
          "resolvedType" -> toSQLType(varRef.dataType),
          "currentType" -> toSQLType(current.currentValue.dataType)),
        cause = null)
    }
    val varDef = current.withNewValue(varRef.identifier, Literal(value, varRef.dataType))
    () => variableManager.set(namePartsCaseAdjusted, varDef, varRef.origin)
  }

  /**
   * Prepares the assignment of multiple cursor columns to a single STRUCT variable.
   * This is a SQL Standard special case that allows:
   *   FETCH cursor_with_multiple_columns INTO single_struct_variable
   *
   * Each cursor column is cast to the corresponding struct field type using
   * ANSI store assignment rules. The target is resolved against its live declaration, so the
   * caller must apply the returned action in the same critical section, as `run` does.
   */
  private def fetchIntoStruct(
      targetVar: VariableReference,
      structType: org.apache.spark.sql.types.StructType,
      currentRow: InternalRow,
      outputSchema: Seq[Attribute]): () => Unit = {
    // Validate struct field count matches cursor column count
    if (structType.length != currentRow.numFields) {
      throw new AnalysisException(
        errorClass = "ASSIGNMENT_ARITY_MISMATCH",
        messageParameters = Map(
          "numTarget" -> structType.length.toString,
          "numExpr" -> currentRow.numFields.toString))
    }

    val fields = structType.fields.zipWithIndex.map { case (field, idx) =>
      val sourceValue = currentRow.get(idx, outputSchema(idx).dataType)
      val path = Seq(targetVar.identifier.name, field.name)
      val castedValue = applyCastIfNeeded(sourceValue, outputSchema(idx), field.dataType, path)
      if (castedValue == null && !field.nullable) {
        throw QueryExecutionErrors.notNullAssertViolation(path.mkString("\n", "\n", "\n"))
      }
      castedValue
    }
    prepareAssignment(targetVar, new GenericInternalRow(fields))
  }

  override def output: Seq[Attribute] = Nil
}
