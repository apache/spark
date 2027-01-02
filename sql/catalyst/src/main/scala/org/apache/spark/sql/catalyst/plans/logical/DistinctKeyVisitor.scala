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

package org.apache.spark.sql.catalyst.plans.logical

import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, ExpressionSet, Literal, NamedExpression}
import org.apache.spark.sql.catalyst.planning.ExtractAllEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, LeftSemiOrAnti, RightOuter}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.types.StringType

/**
 * A visitor pattern for traversing a [[LogicalPlan]] tree and propagate the distinct attributes.
 */
object DistinctKeyVisitor extends LogicalPlanVisitor[Set[ExpressionSet]] {

  /**
   * The join keys that a side's distinct keys are compared with to decide whether the side is
   * unique on them. A key cast to a STRING of its own collation, as a comparison of a CHAR or
   * VARCHAR column with a STRING adds, is unique where the column is.
   */
  def joinKeySet(keys: Seq[Expression]): ExpressionSet =
    ExpressionSet(keys.map(CharVarcharUtils.stripCastToPlainString))

  private def projectDistinctKeys(
      keys: Set[ExpressionSet], projectList: Seq[NamedExpression]): Set[ExpressionSet] = {
    val outputSet = ExpressionSet(projectList.map(_.toAttribute))
    val deterministicAliases = projectList.collect {
      case alias: Alias if alias.child.deterministic => alias
    }
    // TODO: Expand distinctKeys for redundant aliases on the same expression
    val aliases = deterministicAliases.map(alias => alias.child.canonicalized -> alias).toMap

    // An alias of a cast to a STRING of the same collation is distinct where the cast child is.
    // The keys are mapped once with the aliases above and once with these taking precedence.
    val castAliases = deterministicAliases.flatMap { alias =>
      val child = CharVarcharUtils.stripCastToPlainString(alias.child)
      if (child eq alias.child) None else Some(child.canonicalized -> alias)
    }.toMap
    if (aliases.isEmpty) {
      keys.filter(_.subsetOf(outputSet))
    } else {
      def aliasedDistinctKeys(map: Map[Expression, Alias]): Set[ExpressionSet] =
        keys.map(_.map(_.transform {
          case expr: Expression =>
            map.get(expr.canonicalized).map(_.toAttribute).getOrElse(expr)
        }))
      val mappings = if (castAliases.isEmpty) Seq(aliases) else Seq(aliases, aliases ++ castAliases)
      mappings.flatMap(aliasedDistinctKeys).collect {
        case es: ExpressionSet if es.subsetOf(outputSet) => ExpressionSet(es)
      }.toSet ++ keys.filter(_.subsetOf(outputSet))
    }
  }

  /**
   * Add a new ExpressionSet S into distinctKeys D.
   * To minimize the size of D:
   * 1. If there is a subset of S in D, return D.
   * 2. Otherwise, remove all the ExpressionSet containing S from D, and add the new one.
   */
  private def addDistinctKey(
      keys: Set[ExpressionSet],
      newExpressionSet: ExpressionSet): Set[ExpressionSet] = {
    if (keys.exists(_.subsetOf(newExpressionSet))) {
      keys
    } else {
      keys.filterNot(s => newExpressionSet.subsetOf(s)) + newExpressionSet
    }
  }

  override def default(p: LogicalPlan): Set[ExpressionSet] = Set.empty[ExpressionSet]

  override def visitAggregate(p: Aggregate): Set[ExpressionSet] = {
    // handle group by a, a and global aggregate
    val groupingExps = ExpressionSet(p.groupingExpressions)
    projectDistinctKeys(addDistinctKey(p.child.distinctKeys, groupingExps), p.aggregateExpressions)
  }

  override def visitDistinct(p: Distinct): Set[ExpressionSet] = Set(ExpressionSet(p.output))

  override def visitExcept(p: Except): Set[ExpressionSet] =
    if (!p.isAll) Set(ExpressionSet(p.output)) else default(p)

  override def visitExpand(p: Expand): Set[ExpressionSet] = default(p)

  override def visitFilter(p: Filter): Set[ExpressionSet] = p.child.distinctKeys

  override def visitGenerate(p: Generate): Set[ExpressionSet] = default(p)

  override def visitGlobalLimit(p: GlobalLimit): Set[ExpressionSet] = {
    p.maxRows match {
      case Some(value) if value <= 1 => p.output.map(attr => ExpressionSet(Seq(attr))).toSet
      case _ => p.child.distinctKeys
    }
  }

  override def visitOffset(p: Offset): Set[ExpressionSet] = {
    p.maxRows match {
      case Some(value) if value <= 1 => p.output.map(attr => ExpressionSet(Seq(attr))).toSet
      case _ => p.child.distinctKeys
    }
  }

  override def visitIntersect(p: Intersect): Set[ExpressionSet] = {
    if (!p.isAll) Set(ExpressionSet(p.output)) else default(p)
  }

  override def visitJoin(p: Join): Set[ExpressionSet] = {
    p match {
      case Join(_, _, LeftSemiOrAnti(_), _, _) =>
        p.left.distinctKeys
      case ExtractAllEquiJoinKeys(joinType, leftKeys, rightKeys, _, _, left, right, _)
          if left.distinctKeys.nonEmpty || right.distinctKeys.nonEmpty =>
        val rightJoinKeySet = joinKeySet(rightKeys)
        val leftJoinKeySet = joinKeySet(leftKeys)
        joinType match {
          case Inner if left.distinctKeys.exists(_.subsetOf(leftJoinKeySet)) &&
            right.distinctKeys.exists(_.subsetOf(rightJoinKeySet)) =>
            left.distinctKeys ++ right.distinctKeys
          case Inner | LeftOuter if right.distinctKeys.exists(_.subsetOf(rightJoinKeySet)) =>
            p.left.distinctKeys
          case Inner | RightOuter if left.distinctKeys.exists(_.subsetOf(leftJoinKeySet)) =>
            p.right.distinctKeys
          case _ =>
            default(p)
        }
      case _ => default(p)
    }
  }

  override def visitLocalLimit(p: LocalLimit): Set[ExpressionSet] = p.child.distinctKeys

  override def visitPivot(p: Pivot): Set[ExpressionSet] = default(p)

  override def visitProject(p: Project): Set[ExpressionSet] = {
    if (p.child.distinctKeys.nonEmpty) {
      projectDistinctKeys(p.child.distinctKeys, p.projectList)
    } else {
      default(p)
    }
  }

  override def visitRepartition(p: Repartition): Set[ExpressionSet] = p.child.distinctKeys

  override def visitRepartitionByExpr(p: RepartitionByExpression): Set[ExpressionSet] =
    p.child.distinctKeys

  override def visitSample(p: Sample): Set[ExpressionSet] = {
    if (!p.withReplacement) p.child.distinctKeys else default(p)
  }

  override def visitScriptTransform(p: ScriptTransformation): Set[ExpressionSet] = default(p)

  override def visitUnion(p: Union): Set[ExpressionSet] = {
    if (p.resolved && !p.isStreaming && p.children.forall(_.distinctKeys.nonEmpty) &&
        haveDisjointOutputs(p.children)) {
      Set(ExpressionSet(p.output))
    } else {
      default(p)
    }
  }

  private def haveDisjointOutputs(children: Seq[LogicalPlan]): Boolean = {
    // UNION matches columns by position. A different literal at the same position in every
    // child makes their rows disjoint. The children need not have the same distinct key.
    val literals = children.map(stringLiteralsByPosition)
    literals.head.keys.exists(pos => literals.flatMap(_.get(pos)).distinct.size == children.size)
  }

  private def stringLiteralsByPosition(plan: LogicalPlan): Map[Int, Literal] = {
    val expressions = plan match {
      case Project(projectList, _) => projectList
      case agg: Aggregate => agg.aggregateExpressions
      case Distinct(child) => return stringLiteralsByPosition(child)
      case _ => return Map.empty
    }
    // Restrict tags to plain UTF8_BINARY strings so literal equality agrees with SQL equality.
    expressions.iterator.zipWithIndex.collect {
      case (Alias(lit @ Literal(value, StringType), _), pos) if value != null => pos -> lit
    }.toMap
  }

  override def visitWindow(p: Window): Set[ExpressionSet] = p.child.distinctKeys

  override def visitTail(p: Tail): Set[ExpressionSet] = p.child.distinctKeys

  override def visitSort(p: Sort): Set[ExpressionSet] = p.child.distinctKeys

  override def visitRebalancePartitions(p: RebalancePartitions): Set[ExpressionSet] =
    p.child.distinctKeys

  override def visitWithCTE(p: WithCTE): Set[ExpressionSet] = p.plan.distinctKeys
}
