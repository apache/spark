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

package org.apache.spark.sql.catalyst.analysis.resolver

import java.util.IdentityHashMap

import org.apache.spark.sql.catalyst.analysis.{UnresolvedAttribute, UnresolvedInlineTable}
import org.apache.spark.sql.catalyst.expressions.{Expression, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  GlobalLimit,
  LocalLimit,
  LogicalPlan,
  Offset,
  Project,
  Sort,
  SubqueryAlias
}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.isExplicitDefaultColumn

/**
 * The `DEFAULT` references of an unresolved SET VARIABLE source that can take the default of a
 * target variable. The n-th column of the source assigns the n-th target, so a `DEFAULT` that is
 * a whole column of the source takes the default of the target it assigns, if no column or
 * variable has that name. The columns are those of:
 *  - the top [[Project]] of the source, below any [[SubqueryAlias]], [[GlobalLimit]],
 *    [[LocalLimit]], [[Offset]] and [[Sort]];
 *  - the rows of an [[UnresolvedInlineTable]] below any [[Project]], [[Aggregate]] and
 *    [[SubqueryAlias]] of the source, but not below [[GlobalLimit]], [[LocalLimit]], [[Offset]]
 *    or [[Sort]].
 * Such an operator only has these columns if it has at most as many as there are targets, once
 * the stars of a [[Project]] are expanded. Any other `DEFAULT` of its columns is part of a larger
 * expression, which is an error.
 *
 * For `SET VAR (a, b) = (SELECT DEFAULT, DEFAULT FROM VALUES (DEFAULT, 1) AS t(c1, c2))`, the
 * `DEFAULT`s of the [[Project]] take the defaults of `a` and `b`, and the one of the VALUES row
 * takes the default of `a`.
 *
 * The references and operators are those of the unresolved source, so they are found by
 * identity. Only the operators named above are visited, and only the top expressions of their
 * columns. The columns of a [[Project]] are only known once its stars are expanded, so the
 * resolver adds them with [[addProjectColumns]] before it resolves them.
 */
class SetVariableDefaults(source: LogicalPlan, targets: Seq[VariableReference]) {
  private val targetsOfReferences = new IdentityHashMap[UnresolvedAttribute, VariableReference]
  private val operatorsWithDefaultColumns = new IdentityHashMap[LogicalPlan, Unit]
  private val projectsThatCanHaveDefaultColumns = new IdentityHashMap[LogicalPlan, Unit]

  findDefaultColumns(source, acceptsProject = true, acceptsInlineTable = true)

  /**
   * The target variable whose default the unresolved `reference` takes, if `reference` is a
   * whole column of the source.
   */
  def targetOf(reference: UnresolvedAttribute): Option[VariableReference] =
    Option(targetsOfReferences.get(reference))

  /**
   * Adds the columns of the unresolved `project`, with its stars expanded, if they can take the
   * defaults of the targets.
   */
  def addProjectColumns(project: LogicalPlan, columns: Seq[Expression]): Unit = {
    if (projectsThatCanHaveDefaultColumns.containsKey(project) &&
        columns.length <= targets.length) {
      addDefaultColumns(project, columns)
    }
  }

  /** Whether the columns of the unresolved `operator` can take the defaults of the targets. */
  def hasDefaultColumns(operator: LogicalPlan): Boolean =
    operatorsWithDefaultColumns.containsKey(operator)

  private def findDefaultColumns(
      plan: LogicalPlan,
      acceptsProject: Boolean,
      acceptsInlineTable: Boolean): Unit = plan match {
    case subqueryAlias: SubqueryAlias =>
      findDefaultColumns(subqueryAlias.child, acceptsProject, acceptsInlineTable)
    case _: GlobalLimit | _: LocalLimit | _: Offset | _: Sort if acceptsProject =>
      plan.children.foreach(findDefaultColumns(_, acceptsProject, acceptsInlineTable = false))
    case project: Project if acceptsProject =>
      projectsThatCanHaveDefaultColumns.put(project, ())
      findDefaultColumns(project.child, acceptsProject = false, acceptsInlineTable)
    case _: Project | _: Aggregate if acceptsInlineTable =>
      plan.children.foreach(findDefaultColumns(_, acceptsProject = false, acceptsInlineTable))
    case inlineTable: UnresolvedInlineTable
        if acceptsInlineTable && inlineTable.rows.forall(_.length <= targets.length) =>
      inlineTable.rows.foreach(addDefaultColumns(inlineTable, _))
    case _ =>
  }

  private def addDefaultColumns(operator: LogicalPlan, columns: Seq[Expression]): Unit = {
    operatorsWithDefaultColumns.put(operator, ())
    columns.zip(targets).foreach {
      case (reference: UnresolvedAttribute, target) if isExplicitDefaultColumn(reference) =>
        targetsOfReferences.put(reference, target)
      case _ =>
    }
  }
}
