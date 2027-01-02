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

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{Limit, LogicalPlan, OneRowRelation, Project, SetVariable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.COMMAND
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.QueryCompilationErrors.{unresolvedVariableError, unsupportedAssignmentTargetError}
import org.apache.spark.sql.types.IntegerType

/**
 * Resolves the target SQL variables that we want to set in SetVariable, and add cast if necessary
 * to make the assignment valid.
 */
class ResolveSetVariable(val catalogManager: CatalogManager) extends Rule[LogicalPlan]
  with ColumnResolutionHelper {
  private val variableResolution =
    new VariableResolution(catalogManager.tempVariableManager, catalogManager)

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsWithPruning(
    _.containsPattern(COMMAND), ruleId) {
    // Resolve the left hand side of the SET VAR command
    case setVariable: SetVariable if !setVariable.targetVariables.forall(_.resolved) &&
        AssignmentTargetResolution.enabled =>
      val targets = setVariable.targetVariables.map(
        AssignmentTargetResolution.resolveVariableTarget(_, variableResolution) { subscript =>
          resolveExpressionByPlanChildren(
            subscript, Project(Nil, OneRowRelation()), includeLastResort = true)
        })
      setVariable.copy(targetVariables = targets)

    case setVariable: SetVariable if !setVariable.targetVariables.forall(_.resolved) =>
      val resolvedVars = setVariable.targetVariables.map {
        case u: UnresolvedAttribute =>
          variableResolution.lookupVariable(
            nameParts = u.nameParts
          ) match {
            case Some(variable) => variable.copy(canFold = false)
            case _ =>
              throw unresolvedVariableError(
                u.nameParts,
                variableResolution.searchPathEntriesForError,
                u.origin)
          }

        case target: UnresolvedAssignmentTarget =>
          throw unsupportedAssignmentTargetError(target.sql, target.origin)

        case other => throw SparkException.internalError(
          "Unexpected target variable expression in SetVariable: " + other)
      }

      setVariable.copy(targetVariables = resolvedVars)

    // Add the casts to the types of the targets, and then assign to whole variables only. The next
    // case checks the NOT NULL fields of these variables. If a cast is not valid, the source stays
    // unresolved and `CheckAnalysis` reports it.
    case setVariable: SetVariable
        if setVariable.targetVariables.exists(AssignmentTargetResolution.isPart) &&
          setVariable.targetVariables.forall(_.resolved) && setVariable.sourceQuery.resolved =>
      val targets = setVariable.targetVariables
      val paths = AssignmentTargetResolution.resolveVariablePaths(targets)
      val withCasts = TableOutputResolver.resolveVariableOutputColumns(
        expected = targets,
        query = setVariable.sourceQuery,
        conf = conf)
      if (withCasts.resolved) {
        val (variables, source, _) = AssignmentTargetResolution.rewritePartsToVariables(
          paths = paths,
          source = withCasts,
          columns = withCasts.output,
          newAlias = (child, name) => Alias(child, name)())
        setVariable.copy(targetVariables = variables, sourceQuery = source)
      } else {
        setVariable.copy(sourceQuery = withCasts)
      }

    case setVariable: SetVariable
        if setVariable.targetVariables.forall(_.isInstanceOf[VariableReference]) &&
          setVariable.sourceQuery.resolved =>
      val targetVariables = setVariable.targetVariables.map(_.asInstanceOf[VariableReference])

      // Check for duplicate variable names - this handles both regular SET VAR (after resolution)
      // and EXECUTE IMMEDIATE ... INTO (which comes pre-resolved)
      VariableAssignmentUtils.checkForDuplicateVariables(targetVariables)

      val withCasts = TableOutputResolver.resolveVariableOutputColumns(
        expected = targetVariables,
        query = setVariable.sourceQuery,
        conf = conf)
      val withLimit = if (withCasts.maxRows.exists(_ <= 2)) {
        withCasts
      } else {
        Limit(Literal(2, IntegerType), withCasts)
      }
      setVariable.copy(sourceQuery = withLimit)
  }
}
