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

package org.apache.spark.sql.catalyst.expressions

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.trees.TreePattern.{COMMON_EXPR_REF, LAMBDA_VARIABLE, PLAN_EXPRESSION}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/**
 * This class is used to compute equality of (sub)expression trees. Expressions can be added
 * to this class and they subsequently query for expression equality. Expression trees are
 * considered equal if for the same input(s), the same result is produced.
 */
class EquivalentExpressions(
    skipForShortcutEnable: Boolean = SQLConf.get.subexpressionEliminationSkipForShotcutExpr) {

  // For each expression, the set of equivalent expressions.
  private val equivalenceMap = mutable.HashMap.empty[ExpressionEquals, ExpressionStats]

  /**
   * Adds each expression to this data structure, grouping them with existing equivalent
   * expressions. Non-recursive.
   * Returns true if there was already a matching expression.
   */
  def addExpr(expr: Expression): Boolean = {
    if (supportedExpression(expr)) {
      updateExprInMap(expr, equivalenceMap)
    } else {
      false
    }
  }

  /**
   * Adds or removes an expression to/from the map and updates `useCount`.
   * Returns true
   * - if there was a matching expression in the map before add or
   * - if there remained a matching expression in the map after remove (`useCount` remained > 0)
   * to indicate there is no need to recurse in `updateExprTree`.
   */
  private def updateExprInMap(
      expr: Expression,
      map: mutable.HashMap[ExpressionEquals, ExpressionStats],
      useCount: Int = 1): Boolean = {
    if (expr.deterministic && supportedExpression(expr)) {
      val wrapper = ExpressionEquals(expr)
      map.get(wrapper) match {
        case Some(stats) =>
          stats.useCount += useCount
          if (stats.useCount > 0) {
            true
          } else if (stats.useCount == 0) {
            map -= wrapper
            false
          } else {
            // Should not happen
            throw SparkException.internalError(
              s"Cannot update expression: $expr in map: $map with use count: $useCount")
          }
        case _ =>
          if (useCount > 0) {
            map.put(wrapper, ExpressionStats(expr)(useCount))
          }
          false
      }
    } else {
      false
    }
  }

  /**
   * Adds or removes only expressions which are common in each of given expressions, in a recursive
   * way.
   * For example, given two expressions `(a + (b + (c + 1)))` and `(d + (e + (c + 1)))`, the common
   * expression `(c + 1)` will be added into `equivalenceMap`.
   *
   * Note that as we don't know in advance if any child node of an expression will be common across
   * all given expressions, we compute local equivalence maps for all given expressions and filter
   * only the common nodes.
   * Those common nodes are then removed from the local map and added to the final map of
   * expressions.
   */
  private def updateCommonExprs(
      exprs: Seq[Expression],
      map: mutable.HashMap[ExpressionEquals, ExpressionStats],
      useCount: Int): Unit = {
    assert(exprs.length > 1)
    var localEquivalenceMap = mutable.HashMap.empty[ExpressionEquals, ExpressionStats]
    updateExprTree(exprs.head, localEquivalenceMap)

    exprs.tail.foreach { expr =>
      val otherLocalEquivalenceMap = mutable.HashMap.empty[ExpressionEquals, ExpressionStats]
      updateExprTree(expr, otherLocalEquivalenceMap)
      localEquivalenceMap = localEquivalenceMap.filter { case (key, _) =>
        otherLocalEquivalenceMap.contains(key)
      }
    }

    // Start with the highest expression, remove it from `localEquivalenceMap` and add it to `map`.
    // The remaining highest expression in `localEquivalenceMap` is also common expression so loop
    // until `localEquivalenceMap` is not empty.
    var statsOption = Some(localEquivalenceMap).filter(_.nonEmpty).map(_.maxBy(_._1.height)._2)
    while (statsOption.nonEmpty) {
      val stats = statsOption.get
      updateExprTree(stats.expr, localEquivalenceMap, -stats.useCount)
      updateExprTree(stats.expr, map, useCount)

      statsOption = Some(localEquivalenceMap).filter(_.nonEmpty).map(_.maxBy(_._1.height)._2)
    }
  }

  private def skipForShortcut(expr: Expression): Expression = {
    if (skipForShortcutEnable) {
      // The subexpression may not need to eval even if it appears more than once.
      // e.g., `if(or(a, and(b, b)))`, the expression `b` would be skipped if `a` is true.
      // `And`/`Or` short-circuit, so only the left operand is guaranteed to be evaluated.
      // A chained predicate `a AND b AND c` is left-deep, i.e. `And(And(a, b), c)`, so we must
      // keep peeling left operands until we reach the single always-evaluated leaf. Peeling only
      // one level would leave operands past the first (which are conditionally evaluated) to be
      // treated as always-evaluated, so a subexpression they share could be hoisted and eagerly
      // evaluated, breaking short-circuit semantics (e.g. a spurious NPE or divide-by-zero).
      // `In` short-circuits the same way: it evaluates `value`, then the list elements until one
      // of them matches, so only `value` is guaranteed to be evaluated. An element past the first
      // match is conditional, and so is the whole list when `value` is NULL, which makes `value`
      // the operand to peel down to.
      expr match {
        case and: And => skipForShortcut(and.left)
        case or: Or => skipForShortcut(or.left)
        case in: In if in.list.nonEmpty => skipForShortcut(in.value)
        case other => other
      }
    } else {
      expr
    }
  }

  // There are some special expressions that we should not recurse into all of its children.
  //   1. CodegenFallback: it's children will not be used to generate code (call eval() instead)
  //   2. ConditionalExpression: use its children that will always be evaluated.
  //   3. HigherOrderFunction: lambda functions operate in the context of local lambdas and can't
  //        be called outside of that scope, only always-evaluated arguments can be evaluated
  //        ahead of time.
  //   4. BinaryExpression, TernaryExpression and the like: see `nullShortCircuitChildren`.
  // The caller has already applied `skipForShortcut`, so these cases are asked about the operand
  // that the peel lands on rather than about the `And`/`Or`/`In` above it.
  private def childrenToRecurse(expr: Expression): Seq[Expression] = expr match {
    case _: CodegenFallback => Nil
    case t: TransformExpression if t.fallsBackToEval => Nil
    // Definitions stay lazy unless the body always reaches their references;
    // supportedExpression excludes candidates whose references would escape their binding scope.
    case withExpr: With =>
      if (withExpr.refUnderCodegenFallback) Nil
      else withExpr.child +: alwaysEvaluatedDefinitions(withExpr)
    // Peeling here is redundant for safety: `updateExprTree` peels before it descends, so this
    // method sees the peeled node either way. It stays because dropping it would pass
    // `updateExprTree` the input itself rather than the operand its peel lands on.
    case c: ConditionalExpression => c.alwaysEvaluatedInputs.map(skipForShortcut)
    case h: HigherOrderFunction => h.alwaysEvaluatedArguments
    case other => nullShortCircuitChildren(other)
  }

  // The default `eval` and `nullSafeCodeGen` of `BinaryExpression`, `TernaryExpression`,
  // `QuaternaryExpression`, `QuinaryExpression` and `SeptenaryExpression` evaluate the children in
  // order and stop at the first one that is NULL, so a child after a nullable one is conditional:
  // `m[k]` evaluates `k` only when `m` is not NULL. A common subexpression found in such a child
  // would be evaluated ahead of the expression, also on the rows where the expression skips it,
  // and raise an error there, e.g. `CAST(s AS INT)` in `m[CAST(s AS INT)], m2[CAST(s AS INT)]`
  // when `m` and `m2` are NULL. Such a child is left out unless
  // `ExprUtils.canEvaluateUnconditionally` accepts it, as evaluating it on more rows then only
  // costs time: `k + 1` in `m[k + 1]` stays a candidate when the addition can not overflow. A
  // child equal to one that is always evaluated is kept too, since it is evaluated on those rows
  // anyway: `x` in `x * x`. A subclass that evaluates all its children anyway loses nothing but
  // those candidates.
  // `nullSafeCodeGen` only skips when the expression is nullable. `And` and `Or` evaluate their
  // right operand also when the left one is NULL; `skipForShortcut` covers their short-circuit.
  private def nullShortCircuitChildren(expr: Expression): Seq[Expression] = expr match {
    case _: And | _: Or => expr.children
    case _: BinaryExpression | _: TernaryExpression | _: QuaternaryExpression |
         _: QuinaryExpression | _: SeptenaryExpression if expr.nullable =>
      val children = expr.children
      val firstNullable = children.indexWhere(_.nullable)
      if (firstNullable < 0) {
        children
      } else {
        val (always, conditional) = children.splitAt(firstNullable + 1)
        always ++ conditional.filter { child =>
          ExprUtils.canEvaluateUnconditionally(child) || always.exists(_.semanticEquals(child))
        }
      }
    case _ => expr.children
  }

  private def alwaysEvaluatedDefinitions(withExpr: With): Seq[Expression] = {
    val definitions = withExpr.defs.map(definition => definition.id -> definition).toMap
    val required = mutable.HashSet.empty[CommonExpressionId]
    def collectReference(ref: CommonExpressionRef): Unit = {
      definitions.get(ref.id).foreach { definition =>
        if (required.add(ref.id)) collect(definition.child, collectReference)
      }
    }
    def collect(expression: Expression, resolve: CommonExpressionRef => Unit): Unit = {
      val alwaysEvaluated = skipForShortcut(expression)
      if (alwaysEvaluated.containsPattern(COMMON_EXPR_REF)) {
        alwaysEvaluated match {
          case ref: CommonExpressionRef => resolve(ref)
          case nested: With =>
            if (!nested.refUnderCodegenFallback) {
              val innerDefs = nested.defs.map(definition => definition.id -> definition).toMap
              val visited = mutable.HashSet.empty[CommonExpressionId]
              def collectInnerReference(ref: CommonExpressionRef): Unit = {
                innerDefs.get(ref.id) match {
                  case Some(definition) =>
                    if (visited.add(ref.id)) collect(definition.child, resolve)
                  case None => resolve(ref)
                }
              }
              collect(nested.child, collectInnerReference)
            }
          case other =>
            childrenToRecurse(other).foreach(collect(_, resolve))
        }
      }
    }
    collect(withExpr.child, collectReference)
    withExpr.defs.filter(definition => required.contains(definition.id)).map(_.child)
  }

  // For some special expressions we cannot just recurse into all of its children, but we can
  // recursively add the common expressions shared between all of its children. As with
  // `childrenToRecurse`, the caller has already applied `skipForShortcut`.
  private def commonChildrenToRecurse(expr: Expression): Seq[Seq[Expression]] = expr match {
    case _: CodegenFallback => Nil
    case c: ConditionalExpression => c.branchGroups
    case _ => Nil
  }

  private def supportedExpression(e: Expression): Boolean = {
    // `LambdaVariable` is usually used as a loop variable, which can't be evaluated ahead of the
    // loop. So we can't evaluate sub-expressions containing `LambdaVariable` at the beginning.
    !(e.containsPattern(LAMBDA_VARIABLE) ||
      e.isInstanceOf[CommonExpressionDef] ||
      hasUnboundCommonExpressionRef(e) ||
      // `PlanExpression` wraps query plan. To compare query plans of `PlanExpression` on executor,
      // can cause error like NPE.
      (e.containsPattern(PLAN_EXPRESSION) && Utils.isInRunningSparkTask))
  }

  private def hasUnboundCommonExpressionRef(
      expression: Expression,
      boundIds: Set[CommonExpressionId] = Set.empty): Boolean = {
    if (!expression.containsPattern(COMMON_EXPR_REF)) {
      false
    } else {
      expression match {
        case ref: CommonExpressionRef => !boundIds.contains(ref.id)
        case withExpr: With =>
          val innerIds = boundIds ++ withExpr.defs.map(_.id)
          withExpr.children.exists(hasUnboundCommonExpressionRef(_, innerIds))
        case other => other.children.exists(hasUnboundCommonExpressionRef(_, boundIds))
      }
    }
  }

  /**
   * Adds the expression to this data structure recursively. Stops if a matching expression
   * is found. That is, if `expr` has already been added, its children are not added.
   */
  def addExprTree(
      expr: Expression,
      map: mutable.HashMap[ExpressionEquals, ExpressionStats] = equivalenceMap): Unit = {
    if (supportedExpression(expr)) {
      updateExprTree(expr, map)
    }
  }

  private def updateExprTree(
      expr: Expression,
      map: mutable.HashMap[ExpressionEquals, ExpressionStats] = equivalenceMap,
      useCount: Int = 1): Unit = {
    val skip = useCount == 0 || expr.isInstanceOf[LeafExpression]

    if (!skip && !updateExprInMap(expr, map, useCount)) {
      val uc = useCount.sign
      // Peel first: which children may be recursed into is a question about the operand that is
      // always evaluated, and `And`/`Or`/`In` are not `ConditionalExpression`s. Asking
      // `childrenToRecurse` about the chain above that operand walks past its guards; asking
      // `commonChildrenToRecurse` about the chain reaches no branch group at all.
      // The operand the peel lands on is added itself, not only its children: it is always
      // evaluated, so it is a candidate like any other always-evaluated expression. The peel
      // cannot go further from it, so the call below takes the `else` branch for it.
      val alwaysEvaluated = skipForShortcut(expr)
      if (alwaysEvaluated ne expr) {
        updateExprTree(alwaysEvaluated, map, uc)
      } else {
        childrenToRecurse(expr).foreach(updateExprTree(_, map, uc))
        commonChildrenToRecurse(expr).filter(_.nonEmpty).foreach(updateCommonExprs(_, map, uc))
      }
    }
  }

  /**
   * Returns the state of the given expression in the `equivalenceMap`. Returns None if there is no
   * equivalent expressions.
   */
  def getExprState(e: Expression): Option[ExpressionStats] = {
    if (supportedExpression(e)) {
      equivalenceMap.get(ExpressionEquals(e))
    } else {
      None
    }
  }

  // Exposed for testing.
  private[sql] def getAllExprStates(count: Int = 0): Seq[ExpressionStats] = {
    equivalenceMap.filter(_._2.useCount > count).toSeq.sortBy(_._1.height).map(_._2)
  }

  /**
   * Returns a sequence of expressions that more than one equivalent expressions.
   */
  def getCommonSubexpressions: Seq[Expression] = {
    getAllExprStates(1).map(_.expr)
  }

  /**
   * Returns the state of the data structure as a string. If `all` is false, skips sets of
   * equivalent expressions with cardinality 1.
   */
  def debugString(all: Boolean = false): String = {
    val sb = new java.lang.StringBuilder()
    sb.append("Equivalent expressions:\n")
    equivalenceMap.values.filter(stats => all || stats.useCount > 1).foreach { stats =>
      sb.append("  ").append(s"${stats.expr}: useCount = ${stats.useCount}").append('\n')
    }
    sb.toString()
  }
}

/**
 * Wrapper around an Expression that provides semantic equality.
 */
case class ExpressionEquals(e: Expression) {
  // This is used to do a fast pre-check for child-parent relationship. For example, expr1 can
  // only be a parent of expr2 if expr1.height is larger than expr2.height.
  def height: Int = e.height

  override def equals(o: Any): Boolean = o match {
    // Equality needs both checks (semantically equal exprs can still differ in `height`); test
    // the cheap `height` first so it short-circuits the recursive `semanticEquals`.
    case other: ExpressionEquals => height == other.height && e.semanticEquals(other.e)
    case _ => false
  }

  override def hashCode: Int = {
    // Allocation-free equivalent of Objects.hash(e.semanticHash(), height).
    val prime = 31
    var result = 1
    result = prime * result + e.semanticHash()
    result = prime * result + height
    result
  }
}

/**
 * A wrapper in place of using Seq[Expression] to record a group of equivalent expressions.
 *
 * This saves a lot of memory when there are a lot of expressions in a same equivalence group.
 * Instead of appending to a mutable list/buffer of Expressions, just update the "flattened"
 * useCount in this wrapper in-place.
 */
case class ExpressionStats(expr: Expression)(var useCount: Int)
