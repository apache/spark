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
import org.apache.spark.sql.catalyst.expressions.AttributeSet
import org.apache.spark.sql.catalyst.plans.logical.{AsOfJoin, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.AS_OF_JOIN
import org.apache.spark.sql.catalyst.util._

/**
 * Resolves SQL `MATCH_CONDITION` operands and DataFrame keys into [[MaterializedMatchCondition]].
 * Validates DataFrame tolerance and selects its execution strategy during analysis.
 * Expands `USING` column lists into equi-join predicates.
 */
object ResolveAsOfJoin extends Rule[LogicalPlan] with SQLConfHelper {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUpWithPruning(
    _.containsPattern(AS_OF_JOIN), ruleId) {
    // Safety wait: skip the join while its sides share column IDs, or the USING key would be
    // compared with itself. Two references to one CTE start that way. The wait for the ASOF keys
    // below also holds such joins back; this one does not depend on it.
    case j: AsOfJoin
        if j.left.resolved && j.right.resolved && j.condition.forall(_.resolved) &&
          j.duplicateResolved =>
      val left = j.left
      val right = j.right
      val condition = j.condition
      val (matchLeft, matchOp, matchRight) =
        (j.matchLeftOperand, j.matchOperator, j.matchRightOperand)
      val (joinBase, usingProjection) = j.usingColumns match {
        case Some(cols) =>
          val (projectList, hiddenList, usingCondition) =
            NaturalAndUsingJoinResolution.computeJoinOutputsAndNewCondition(
              left = left,
              leftOutput = left.output,
              right = right,
              rightOutput = right.output,
              joinType = j.joinType,
              joinNames = cols,
              condition = None,
              resolveName = conf.resolver
            )
          // A condition here is the USING condition of an earlier pass, which can hold a cast.
          (j.copy(condition = condition.orElse(usingCondition), usingColumns = None),
            Some((projectList, hiddenList)))
        case None => (j, None)
      }
      val resolvedJoin = (matchLeft, matchOp, matchRight) match {
        case (Some(leftExpr), Some(operator), Some(rightExpr)) =>
          // SQL operands match only the output and the hidden join columns. The single-pass
          // resolver accepts the same columns, so both analyzers agree.
          AsOfJoinMatchConditionResolution.materialize(
            join = joinBase,
            leftSet = AttributeSet(
              left.output ++ left.metadataOutput.filter(_.qualifiedAccessOnly)),
            rightSet = AttributeSet(
              right.output ++ right.metadataOutput.filter(_.qualifiedAccessOnly)),
            leftOperand = leftExpr,
            operator = operator,
            rightOperand = rightExpr
          ) match {
            case Some(materialized) =>
              materialized.toJoin(joinBase)
            case None => joinBase
          }
        case (Some(leftExpr), None, Some(rightExpr)) =>
          // A DataFrame key can use a metadata column, such as a `_metadata` field, that its
          // input does not output yet. AddMetadataColumns adds it once the join is resolved.
          AsOfJoinMatchConditionResolution.materializeDataFrame(
            join = joinBase,
            leftSet = AttributeSet(left.output ++ left.metadataOutput),
            rightSet = AttributeSet(right.output ++ right.metadataOutput),
            leftOperand = leftExpr,
            rightOperand = rightExpr
          ).map(_.toJoin(joinBase)).getOrElse(joinBase)
        case (None, None, None) => joinBase
        case _ => joinBase
      }
      usingProjection match {
        // Either side can get new IDs a pass later, and a Project above an unresolved join keeps
        // the old ones. So build it once the join resolves, keeping the USING list until then.
        case Some(_) if resolvedJoin.matchLeftOperand.isDefined => j
        case Some(_) if !resolvedJoin.resolved => resolvedJoin.copy(usingColumns = j.usingColumns)
        case Some((projectList, hiddenList)) =>
          NaturalAndUsingJoinResolution.buildUsingJoinProject(
            projectList = projectList,
            hiddenList = hiddenList,
            join = resolvedJoin,
            joinHiddenOutput = resolvedJoin.metadataOutput
          )
        case None => resolvedJoin
      }
  }
}
