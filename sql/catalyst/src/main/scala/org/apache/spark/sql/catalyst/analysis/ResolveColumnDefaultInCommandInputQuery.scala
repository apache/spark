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

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.catalyst.trees.TreePattern.UNRESOLVED_ATTRIBUTE
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.{containsExplicitDefaultColumn, getDefaultValueExprOrNullLit, isExplicitDefaultColumn}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructField

/**
 * A virtual rule to resolve column "DEFAULT" in [[Project]] and [[UnresolvedInlineTable]] under
 * [[InsertIntoStatement]] and [[SetVariable]]. It's only used by the real rule `ResolveReferences`.
 *
 * This virtual rule is triggered if:
 * 1. The column "DEFAULT" can't be resolved normally by `ResolveReferences`. This is guaranteed as
 *    `ResolveReferences` resolves the query plan bottom up. This means that when we reach here to
 *    resolve the command, its child plans have already been resolved by `ResolveReferences`.
 * 2. The plan nodes between [[Project]] and command are all unary nodes that inherit the
 *    output columns from its child.
 * 3. The plan nodes between [[UnresolvedInlineTable]] and command are either
 *    [[Project]], or [[Aggregate]], or [[SubqueryAlias]].
 */
class ResolveColumnDefaultInCommandInputQuery(val catalogManager: CatalogManager)
  extends SQLConfHelper with ColumnResolutionHelper {

  def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case s: SetVariable if s.targetVariables.forall(isVariableOrPart) =>
      val (targets, source) =
        AssignmentTargetResolution.resolveAssignedKeywords(s.targetVariables, s.sourceQuery)
      val newSet = if (source eq s.sourceQuery) {
        s
      } else {
        s.copy(targetVariables = targets, sourceQuery = source)
      }
      if (source.containsPattern(UNRESOLVED_ATTRIBUTE)) resolveDefaultsInSet(newSet) else newSet

    case i: InsertIntoStatement if conf.enableDefaultColumns && i.table.resolved &&
        i.query.containsPattern(UNRESOLVED_ATTRIBUTE) =>
      val staticPartCols = i.partitionSpec.filter(_._2.isDefined).keySet.map(normalizeFieldName)
      // For INSERT with static partitions, such as `INSERT INTO t PARTITION(c=1) SELECT ...`, the
      // input query schema should match the table schema excluding columns with static
      // partition values.
      val expectedQuerySchema = i.table.schema.filter { field =>
        !staticPartCols.contains(normalizeFieldName(field.name))
      }
      // Normally, we should match the query schema with the table schema by position. If the n-th
      // column of the query is the DEFAULT column, we should get the default value expression
      // defined for the n-th column of the table. However, if the INSERT has a column list, such as
      // `INSERT INTO t(b, c, a)`, the matching should be by name. For example, the first column of
      // the query should match the column 'b' of the table.
      // To simplify the implementation, `resolveColumnDefault` always does by-position match. If
      // the INSERT has a column list, we reorder the table schema w.r.t. the column list and pass
      // the reordered schema as the expected schema to `resolveColumnDefault`.
      if (i.userSpecifiedCols.isEmpty) {
        i.withNewChildren(Seq(resolveColumnDefault(i.query, defaultValues(expectedQuerySchema))))
      } else {
        val colNamesToFields: Map[String, StructField] = expectedQuerySchema.map { field =>
          normalizeFieldName(field.name) -> field
        }.toMap
        val reorder = i.userSpecifiedCols.map { col =>
          colNamesToFields.get(normalizeFieldName(col))
        }
        if (reorder.forall(_.isDefined)) {
          i.withNewChildren(Seq(resolveColumnDefault(i.query, defaultValues(reorder.flatten))))
        } else {
          i
        }
      }

    case _ => plan
  }

  private def resolveDefaultsInSet(s: SetVariable): LogicalPlan = {
    val defaultValues = s.targetVariables.map {
      case v: VariableReference =>
        // The assignment to the variable checks the nested NOT NULL fields.
        val field = StructField(v.identifier.name, v.dataType.asNullable, v.nullable)
          .withCurrentDefaultValue(v.varDef.defaultValueSQL)
        (_: Origin) => getDefaultValueExprOrNullLit(field)
      case part =>
        (origin: Origin) => throw QueryCompilationErrors.invalidDefaultAssignmentTargetError(
          AssignmentTargetResolution.writtenVariable(part), origin)
    }
    // We match the query schema with the SET variable schema by position. If the n-th
    // column of the query is the DEFAULT column, we should get the default value expression
    // defined for the n-th variable of the SET.
    s.withNewChildren(Seq(resolveColumnDefault(s.sourceQuery, defaultValues)))
  }

  private def isVariableOrPart(target: Expression): Boolean =
    target.isInstanceOf[VariableReference] || AssignmentTargetResolution.isPart(target)

  private def defaultValues(schema: Seq[StructField]): Seq[Origin => Expression] =
    schema.map(field => (_: Origin) => getDefaultValueExprOrNullLit(field))

  /**
   * Resolves the column "DEFAULT" in [[Project]] and [[UnresolvedInlineTable]]. A column is a
   * "DEFAULT" column if all the following conditions are met:
   * 1. The expression inside project list or inline table expressions is a single
   *    [[UnresolvedAttribute]] with name "DEFAULT". This means `SELECT DEFAULT, ...` is valid but
   *    `SELECT DEFAULT + 1, ...` is not.
   * 2. The project list or inline table expressions have less elements than the expected schema.
   *    To find the default value definition, we need to find the matching column for expressions
   *    inside project list or inline table expressions. This matching is by position and it
   *    doesn't make sense if we have more expressions than the columns of expected schema.
   * 3. The plan nodes between [[Project]] and [[InsertIntoStatement]] are
   *    all unary nodes that inherit the output columns from its child.
   * 4. The plan nodes between [[UnresolvedInlineTable]] and [[InsertIntoStatement]] are either
   *    [[Project]], or [[Aggregate]], or [[SubqueryAlias]].
   *
   * @param defaultValues the default value of each expected column. It is computed only for a
   *                      "DEFAULT" column, from its position in the query for error messages,
   *                      and fails if the target has no default value.
   */
  private def resolveColumnDefault(
      plan: LogicalPlan,
      defaultValues: Seq[Origin => Expression],
      acceptProject: Boolean = true,
      acceptInlineTable: Boolean = true): LogicalPlan = {
    plan match {
      case _: SubqueryAlias =>
        plan.mapChildren(
          resolveColumnDefault(_, defaultValues, acceptProject, acceptInlineTable))

      case _: GlobalLimit | _: LocalLimit | _: Offset | _: Sort if acceptProject =>
        plan.mapChildren(
          resolveColumnDefault(_, defaultValues, acceptInlineTable = false))

      case p: Project if acceptProject && p.child.resolved &&
          p.containsPattern(UNRESOLVED_ATTRIBUTE) &&
          p.projectList.length <= defaultValues.length =>
        val newProjectList = p.projectList.zipWithIndex.map {
          case (u: UnresolvedAttribute, i) if isExplicitDefaultColumn(u) =>
            val alias = Alias(defaultValues(i)(u.origin), u.name)()
            if (AssignmentTargetResolution.isAssignedValue(u)) {
              AssignmentTargetResolution.markAssignedValue(alias)
            }
            alias
          case (other, _) if containsExplicitDefaultColumn(other) =>
            throw QueryCompilationErrors
              .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
          case (other, _) => other
        }
        val newChild = resolveColumnDefault(p.child, defaultValues, acceptProject = false)
        val newProj = p.copy(projectList = newProjectList, child = newChild)
        newProj.copyTagsFrom(p)
        newProj

      case _: Project | _: Aggregate if acceptInlineTable =>
        plan.mapChildren(resolveColumnDefault(_, defaultValues, acceptProject = false))

      case inlineTable: UnresolvedInlineTable if acceptInlineTable &&
          inlineTable.containsPattern(UNRESOLVED_ATTRIBUTE) &&
          inlineTable.rows.forall(exprs => exprs.length <= defaultValues.length) =>
        val newRows = inlineTable.rows.map { exprs =>
          exprs.zipWithIndex.map {
            case (u: UnresolvedAttribute, i) if isExplicitDefaultColumn(u) =>
              defaultValues(i)(u.origin)
            case (other, _) if containsExplicitDefaultColumn(other) =>
              throw QueryCompilationErrors
                .defaultReferencesNotAllowedInComplexExpressionsInInsertValuesList()
            case (other, _) => other
          }
        }
        val newInlineTable = inlineTable.copy(rows = newRows)
        newInlineTable.copyTagsFrom(inlineTable)
        newInlineTable

      case other => other
    }
  }

  /**
   * Normalizes a schema field name suitable for use in looking up into maps keyed by schema field
   * names.
   * @param str the field name to normalize
   * @return the normalized result
   */
  private def normalizeFieldName(str: String): String = {
    if (SQLConf.get.caseSensitiveAnalysis) {
      str
    } else {
      str.toLowerCase()
    }
  }
}
