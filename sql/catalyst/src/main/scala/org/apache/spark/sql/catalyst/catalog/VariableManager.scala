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

package org.apache.spark.sql.catalyst.catalog

import javax.annotation.concurrent.GuardedBy

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.{FakeSystemCatalog, ResolvedIdentifier}
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.connector.catalog.{CatalogManager, Identifier}
import org.apache.spark.sql.connector.catalog.CatalogManager.{SESSION_NAMESPACE, SYSTEM_CATALOG_NAME}
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter.Mode
import org.apache.spark.sql.errors.DataTypeErrorsBase
import org.apache.spark.sql.errors.QueryCompilationErrors.unresolvedVariableError

/**
 * Trait which provides an interface for variable managers. Methods are case sensitive regarding
 * the variable name/nameParts/identifier, callers are responsible to
 * format them w.r.t. case-sensitive config.
 */
trait VariableManager {
  /**
   * Create a variable.
   * @param nameParts NameParts of the variable.
   * @param varDef The definition of the variable: a VariableDefinition, or a
   *               SQLStoredProcedureVariableDefinition for a stored procedure parameter, which
   *               carries the parameter's mode. Implementations store it as given.
   * @param overrideIfExists If true, the new variable will replace an existing one
   *                         with the same identifier, if it exists.
   */
  def create(
      nameParts: Seq[String],
      varDef: VariableDefinitionBase,
      overrideIfExists: Boolean): Unit

  /**
   * Set an existing variable to a new value.
 *
   * @param nameParts Name parts of the variable.
   * @param varDef The new definition of the variable: a VariableDefinition, or a
   *               SQLStoredProcedureVariableDefinition for a stored procedure parameter, which
   *               carries the parameter's mode. Implementations replace the current definition
   *               with it as given, so a parameter keeps its mode.
   * @param origin Origin of the SET reference, used in
   *               [[org.apache.spark.sql.errors.QueryCompilationErrors.unresolvedVariableError]]
   *               if the variable is unexpectedly absent at execution time.
   */
  def set(nameParts: Seq[String], varDef: VariableDefinitionBase, origin: Origin): Unit

/**
 * Get an existing variable.
 *
 * @param nameParts Name parts of the variable.
 */
  def get(nameParts: Seq[String]): Option[VariableDefinitionBase]

  /**
   * Delete an existing variable.
   *
   * @param nameParts Name parts of the variable.
   */
  def remove(nameParts: Seq[String]): Boolean

  /**
   * Create an identifier for the provided variable name. Could be context dependent.
   * @param name Name for which an identifier is created.
   */
  def qualify(name: String): ResolvedIdentifier

  /**
   * Delete all variables.
   */
  def clear(): Unit

  /**
   * @return true if at least one variable exists, false otherwise.
   */
  def isEmpty: Boolean

  /**
   *
   * @param variableName Name of the variable
   * @return variable name formatting for the error
   */
  def getVariableNameForError(variableName: String): String

  /**
   * @param label A label, normalized like the labels of the manager.
   * @return true if a variable of the manager can be qualified with `label`, as `label.name`,
   *         because `label` is the label of an active scope.
   */
  def isScopeLabel(label: String): Boolean = false
}

/**
 * @param identifier Identifier of the variable.
 * @param defaultValueSQL SQL text of the variable's DEFAULT expression.
 * @param currentValue Current value of the variable.
 */
abstract class VariableDefinitionBase(
    val identifier: Identifier,
    val defaultValueSQL: String,
    val currentValue: Literal) {
  def withNewValue(identifier: Identifier, value: Literal): VariableDefinitionBase
}

case class VariableDefinition(
    override val identifier: Identifier,
    override val defaultValueSQL: String,
    override val currentValue: Literal)
  extends VariableDefinitionBase(identifier, defaultValueSQL, currentValue) {
  override def withNewValue(identifier: Identifier, value: Literal): VariableDefinition =
    copy(identifier = identifier, currentValue = value)
}

/** A procedure parameter retains its mode when assigned a new value. */
case class SQLStoredProcedureVariableDefinition(
    override val identifier: Identifier,
    override val defaultValueSQL: String,
    override val currentValue: Literal,
    paramType: Mode,
    nullable: Boolean = true)
  extends VariableDefinitionBase(identifier, defaultValueSQL, currentValue) {
  if (paramType != Mode.OUT) validateValue(currentValue)

  def validateCurrentValue(): Unit = validateValue(currentValue)

  private def validateValue(value: Literal): Unit = {
    if (!nullable && value.value == null) {
      throw new SparkException(
        errorClass = "SQL_PROCEDURE_PARAMETER_NOT_NULL",
        messageParameters = Map(
          "procedureName" -> identifier.namespace().last,
          "parameterName" -> identifier.name()),
        cause = null)
    }
  }

  override def withNewValue(
      identifier: Identifier,
      value: Literal): SQLStoredProcedureVariableDefinition = {
    validateValue(value)
    copy(identifier = identifier, currentValue = value)
  }
}

/**
 * A thread-safe manager for temporary SQL variables (that live in the schema `SYSTEM.SESSION`),
 * providing atomic operations to manage them, e.g. create, get, remove, etc.
 *
 * Note that, the variable name is always case-sensitive here, callers are responsible to format the
 * variable name w.r.t. case-sensitive config.
 */
class TempVariableManager extends VariableManager with DataTypeErrorsBase {

  @GuardedBy("this")
  private val variables = new mutable.HashMap[String, VariableDefinitionBase]

  override def getVariableNameForError(variableName: String): String =
    toSQLId(Seq(SYSTEM_CATALOG_NAME, SESSION_NAMESPACE, variableName))

  override def create(
      nameParts: Seq[String],
      varDef: VariableDefinitionBase,
      overrideIfExists: Boolean): Unit = synchronized {
    val name = nameParts.last
    if (!overrideIfExists && variables.contains(name)) {
      throw new AnalysisException(
        errorClass = "VARIABLE_ALREADY_EXISTS",
        messageParameters = Map(
          "variableName" -> getVariableNameForError(name)))
    }
    variables.put(name, varDef)
  }

  override def set(
      nameParts: Seq[String],
      varDef: VariableDefinitionBase,
      origin: Origin): Unit = synchronized {
    val name = nameParts.last
    // Sanity check as this is already checked in ResolveSetVariable.
    if (!variables.contains(name)) {
      throw unresolvedVariableError(nameParts, Seq(Seq("SYSTEM", "SESSION")), origin)
    }
    variables.put(name, varDef)
  }

  override def get(nameParts: Seq[String]): Option[VariableDefinitionBase] = synchronized {
    variables.get(nameParts.last)
  }

  override def remove(nameParts: Seq[String]): Boolean = synchronized {
    variables.remove(nameParts.last).isDefined
  }

  override def qualify(name: String): ResolvedIdentifier =
    ResolvedIdentifier(
      FakeSystemCatalog,
      Identifier.of(Array(CatalogManager.SESSION_NAMESPACE), name)
    )

  override def clear(): Unit = synchronized {
    variables.clear()
  }

  override def isEmpty: Boolean = synchronized {
    variables.isEmpty
  }
}
