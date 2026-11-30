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

import java.util.{HashMap, HashSet}

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, ExprId, NamedExpression}
import org.apache.spark.sql.catalyst.plans.logical.{
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  UnaryNode,
  WithCTE
}
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.util._

trait RetainsOriginalJoinOutput {

  /**
   * This method adds a [[Project]] node on top of a [[Join]], if [[Join]]'s output has been
   * changed when metadata columns are added to [[Project]] nodes below the [[Join]]. This is
   * necessary in order to stay compatible with fixed-point analyzer. For an intermediate
   * [[Join]], this must be done after resolving the parent because the parent determines whether
   * the metadata column is part of its output. A top-level [[Join]] whose condition references
   * hidden output is wrapped by [[JoinResolver]] itself (see
   * `JoinResolver.retainTopLevelJoinOutput`), and other boundaries where no parent can consume
   * the hidden output use `retainOriginalJoinOutputAtBoundary`. For example consider the
   * following query:
   *
   * {{{
   * -- tables: nt1(k, v1), nt2(k, v2), nt3(k, v3)
   * SELECT * FROM nt1 NATURAL JOIN nt2 JOIN nt3 ON nt2.k = nt3.k;
   * }}}
   *
   * Unresolved plan will be:
   *
   * 'Project [*]
   * +- 'Join Inner, ('nt2.k = 'nt3.k)
   * :- 'Join NaturalJoin(Inner)
   * :  :- 'UnresolvedRelation [nt1], [], false
   * :  +- 'UnresolvedRelation [nt2], [], false
   * +- 'UnresolvedRelation [nt3], [], false
   *
   * After resolving the inner natural join, the plan becomes:
   *
   * 'Project [*]
   * +- 'Join Inner, ('nt2.k = 'nt3.k)
   *    :- Project [k#15, v1#16, v2#28, k#27]
   *    :  +- Join Inner, (k#15 = k#27)
   *    :  :  +- SubqueryAlias nt1
   *    :  :     +- LocalRelation [k#15, v1#16]
   *    :  +- SubqueryAlias nt2
   *    :     +- LocalRelation [k#27, v2#28]
   *    +- 'UnresolvedRelation [nt3], [], false
   *
   * Because we are resolving a natural join, we have placed a [[Project]] node on top of it with
   * the inner join's output. Additionally, in single-pass, we add all metadata columns as we
   * resolve up and then prune away unnecessary columns later (more in [[PruneMetadataColumns]]).
   * This is necessary in order to stay compatible with fixed-point's [[AddMetadataColumns]] rule,
   * because [[AddMetadata]] columns will recognize k#27 as missing attribute needed for [[Join]]
   * condition and will therefore add it in the below [[Project]] node. Because of this we are also
   * adding k#27 as a metadata column to this [[Project]]. This addition of a metadata column
   * changes the original output of the outer join (because one of the inputs has changed) and in
   * order to stay compatible with fixed-point, we need to place another [[Project]] on top of the
   * outer join with its original output. Now, the final plan looks like this:
   *
   * Project [k#15, v1#16, v2#28, k#31, v3#32]
   * +- Project [k#15, v1#16, v2#28, k#31, v3#32]
   *    +- Join Inner, (k#27 = k#31)
   *    :- Project [k#15, v1#16, v2#28, k#27]
   *    :  +- Join Inner, (k#15 = k#27)
   *    :     :- SubqueryAlias nt1
   *    :     :  +- LocalRelation [k#15, v1#16]
   *    :     +- SubqueryAlias nt2
   *    :        +- LocalRelation [k#27, v2#28]
   *    +- SubqueryAlias nt3
   *        +- LocalRelation [k#31, v3#32]
   *
   * As can be seen, the [[Project]] node immediately on top of [[Join]] doesn't contain the
   * metadata column k#27 that we have added. Because of this, k#27 will be pruned away later.
   *
   * Now consider the following query for the same input:
   *
   * {{{ SELECT *, nt2.k FROM nt1 NATURAL JOIN nt2 JOIN nt3 ON nt2.k = nt3.k; }}}
   *
   * The plan will be:
   *
   * Project [k#15, v1#16, v2#28, k#31, v3#32, k#27]
   * +- Join Inner, (k#27 = k#31)
   * :- Project [k#15, v1#16, v2#28, k#27]
   * :  +- Join Inner, (k#15 = k#27)
   * :     :- SubqueryAlias nt1
   * :     :  +- LocalRelation [k#15, v1#16]
   * :     +- SubqueryAlias nt2
   * :        +- LocalRelation [k#27, v2#28]
   * +- SubqueryAlias nt3
   *    +- LocalRelation [k#31, v3#32]
   *
   * In fixed-point, because we are referencing k#27 from [[Project]] node, [[AddMetadataColumns]]
   * (which is transforming the tree top-down) will see that [[Project]] has a missing metadata
   * column and will therefore place k#27 in the [[Project]] node below outer [[Join]]. This is
   * important, because by [[AddMetadataColumns]] logic, we don't check whether the output of the
   * outer [[Join]] has changed, and we only check the output change for top-most [[Project]].
   * Because we need to stay fully compatible with fixed-point, in this case w don't place a
   * [[Project]] on top of the outer [[Join]] even though its output has changed.
   *
   * The above example also holds true for cases when there is a [[Project]], [[Aggregate]] or
   * [[Filter]] node on top of a [[Join]].
   */
  def retainOriginalJoinOutput(
      plan: LogicalPlan,
      outputExpressions: Seq[NamedExpression],
      scopes: NameScopeStack,
      childReferencedAttributes: HashMap[ExprId, Attribute]): LogicalPlan = {
    plan match {
      case join: Join
          if childHasMissingAttributesNotInOutput(
            scopes = scopes,
            outputExpressions = outputExpressions,
            referencedAttributes = childReferencedAttributes
          ) =>
        Project(scopes.current.output, join)
      case other => other
    }
  }

  /**
   * Restores the visible output of a [[Join]] at a boundary that discards hidden output. Descend
   * through operators that preserve their child's output and reference only columns of the
   * boundary output, so the [[Project]] is placed directly on top of the [[Join]], matching
   * fixed-point analysis. At an operator that references other columns the descent stops and the
   * plan is returned unchanged, because moving the [[Project]] below it would remove columns that
   * it reads. A [[SubqueryAlias]] is already a boundary and restores its child while it is being
   * resolved. An existing [[Project]] is trimmed at the boundary instead of descending through it
   * because operators below may still reference its hidden attributes.
   */
  def retainOriginalJoinOutputAtBoundary(
      plan: LogicalPlan,
      outputExpressions: Seq[NamedExpression]): LogicalPlan = plan match {
    case join: Join =>
      val project = Project(outputExpressions, join)
      if (project.sameOutput(join)) {
        join
      } else {
        // Columns appended below the join may still be pruned later, which can leave this
        // Project redundant. PruneMetadataColumns then removes it, as fixed-point never adds it.
        project.setTagValue(ResolverTag.PROJECT_FOR_JOIN_OUTPUT_AT_BOUNDARY, ())
        project
      }
    case withCte: WithCTE =>
      val newPlan = retainOriginalJoinOutputAtBoundary(withCte.plan, outputExpressions)
      if (newPlan eq withCte.plan) {
        withCte
      } else {
        withCte.withNewPlan(newPlan)
      }
    case _: SubqueryAlias =>
      plan
    case project: Project =>
      // Entries can share an expression ID under different names, as in `SELECT col1, COL1`, so
      // each output expression takes the next unused entry with its ID.
      val unusedProjectListByExpressionId = project.projectList.groupBy(_.exprId).map {
        case (exprId, entries) => exprId -> entries.iterator
      }
      val newProjectList = outputExpressions.map { outputExpression =>
        unusedProjectListByExpressionId.get(outputExpression.exprId) match {
          case Some(unusedEntries) if unusedEntries.hasNext => unusedEntries.next()
          case _ => outputExpression
        }
      }
      if (newProjectList == project.projectList) {
        project
      } else {
        val newProject = CurrentOrigin.withOrigin(project.origin) {
          project.copy(projectList = newProjectList)
        }
        newProject.copyTagsFrom(project)
        newProject
      }
    case unaryNode: UnaryNode
        if unaryNode.sameOutput(unaryNode.child) && unaryNode.references.subsetOf(
          AttributeSet(outputExpressions.map(_.toAttribute))
        ) =>
      val newChild = retainOriginalJoinOutputAtBoundary(unaryNode.child, outputExpressions)
      if (newChild eq unaryNode.child) {
        unaryNode
      } else {
        unaryNode.withNewChildren(Seq(newChild))
      }
    case _ =>
      plan
  }

  /**
   * Returns true if a node has missing attributes that can be resolved from
   * [[NameScope.hiddenOutput]] and those attributes are not present in the output.
   */
  private def childHasMissingAttributesNotInOutput(
      scopes: NameScopeStack,
      outputExpressions: Seq[NamedExpression],
      referencedAttributes: HashMap[ExprId, Attribute]): Boolean = {
    val expressionIdsFromOutput = new HashSet[ExprId](outputExpressions.map(_.exprId).asJava)
    val missingAttributes = new HashMap[ExprId, Attribute]
    referencedAttributes.asScala
      .foreach {
        case (exprId, attribute) =>
          if (!expressionIdsFromOutput.contains(exprId) && attribute.isMetadataCol) {
            missingAttributes.put(exprId, attribute)
          }
      }
    val missingAttributeResolvedByHiddenOutput =
      scopes.current.resolveMissingAttributesByHiddenOutput(missingAttributes)

    missingAttributeResolvedByHiddenOutput.nonEmpty
  }
}
