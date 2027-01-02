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

package org.apache.spark.sql.catalyst.plans

import scala.collection.mutable

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet, Empty2Null, Expression, If, KnownFloatingPointNormalized, Literal, NamedExpression, RaiseError, SortOrder, TransformExpression}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNotNull
import org.apache.spark.sql.catalyst.optimizer.NormalizeNaNAndZero
import org.apache.spark.sql.internal.SQLConf

/**
 * A trait that provides functionality to handle aliases in the `outputExpressions`.
 */
trait AliasAwareOutputExpression extends SQLConfHelper {
  protected val aliasCandidateLimit = conf.getConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT)
  protected def outputExpressions: Seq[NamedExpression]
  /**
   * This method can be used to strip expression which does not affect the result, for example:
   * strip the expression which is ordering agnostic for output ordering.
   */
  protected def strip(expr: Expression): Expression = expr

  // Build an `Expression` -> `Attribute` alias map.
  // There can be multiple alias defined for the same expressions but it doesn't make sense to store
  // more than `aliasCandidateLimit` attributes for an expression. In those cases the old logic
  // handled only the last alias so we need to make sure that we give precedence to that.
  // If the `outputExpressions` contain simple attributes we need to add those too to the map.
  @transient
  private lazy val aliasMap = {
    val aliases = mutable.Map[Expression, mutable.ArrayBuffer[Attribute]]()
    outputExpressions.reverse.foreach {
      case a @ Alias(child, _) =>
        val buffer = aliases.getOrElseUpdate(strip(child).canonicalized, mutable.ArrayBuffer.empty)
        if (buffer.size < aliasCandidateLimit) {
          buffer += a.toAttribute
        }
      case _ =>
    }
    outputExpressions.foreach {
      case a: Attribute if aliases.contains(a.canonicalized) =>
        val buffer = aliases(a.canonicalized)
        if (buffer.size < aliasCandidateLimit) {
          buffer += a
        }
      case _ =>
    }
    aliases
  }

  protected def hasAlias: Boolean = aliasMap.nonEmpty

  private def isFoldableLeaf(expr: Expression): Boolean =
    expr.foldable && expr.children.isEmpty

  @transient
  protected lazy val hasFoldableAlias = aliasMap.keys.exists(isFoldableLeaf)

  protected def keepsFoldable(expr: Expression): Boolean = hasFoldableAlias && {
    lazy val params = transformParameters(expr)
    expr.exists(e =>
      isFoldableLeaf(e) && aliasMap.contains(e.canonicalized) && !isTransformParameter(e, params))
  }

  /**
   * The literal parameters of the transforms in `expr`, by identity. A transform's literal
   * parameters say what it computes, so they are not aliasable values, e.g. `2 AS w` would
   * otherwise turn `truncate(data, 2)` into `truncate(d, w)`, and they have no constant spelling to
   * keep either, since they stay as they are. Any other literal maps to its alias, as a cached
   * `repartition(a, lit(0))` projected through `0 AS z` needs. Kept by identity, since
   * `multiTransformDown` also rewrites the children of what an arm returns, so a check on the
   * node's type alone would still reach the parameter one level down.
   */
  private def transformParameters(expr: Expression): java.util.Set[Expression] = {
    val transforms = expr.collect { case t: TransformExpression => t }
    if (transforms.isEmpty) {
      java.util.Set.of[Expression]()
    } else {
      val params = java.util.Collections.newSetFromMap(
        new java.util.IdentityHashMap[Expression, java.lang.Boolean])
      transforms.foreach(_.literalParameters.foreach(params.add))
      params
    }
  }

  /**
   * Whether `e` is one of `params`, the literal parameters of `transformParameters`. They are
   * all `Literal`s, so `params`, passed by name, is built only for a `Literal` that an alias maps.
   */
  private def isTransformParameter(e: Expression, params: => java.util.Set[Expression]): Boolean =
    e.isInstanceOf[Literal] && params.contains(e)

  /**
   * Return a stream of expressions in which the original expression is projected with `aliasMap`.
   * When an alias child is a foldable leaf, also return the spelling that keeps the literal: a
   * requirement can keep that spelling where FoldablePropagation does not rewrite it (for example
   * across CollectMetrics or a checkpoint). Projecting twice adds at most one constant spelling
   * per candidate, instead of forking every occurrence of a literal into 2^k candidates.
   */
  protected def projectExpression(expr: Expression): LazyList[Expression] = {
    val (aliasExprs, constantExprs) = projectExpressions(Seq(expr))
    aliasExprs #::: constantExprs
  }

  /**
   * Projects `exprs` into two deduplicated streams: `(aliasExprs, constantExprs)`.
   * `aliasExprs` holds the standard alias-projected spellings (`keepFoldable = false`);
   * `constantExprs` holds the constant spellings for inputs keeping a matched foldable leaf
   * (`keepFoldable = true`), which are disjoint from `aliasExprs`.
   */
  protected def projectExpressions(
      exprs: Iterable[Expression]): (LazyList[Expression], LazyList[Expression]) = {
    val lazyExprs = exprs.to(LazyList)
    val outputSet = AttributeSet(outputExpressions.map(_.toAttribute))
    val aliasSeen = mutable.Set.empty[Expression]
    val aliasExprs = lazyExprs
      .flatMap(projectExpression(_, outputSet, keepFoldable = false))
      .filter(e => aliasSeen.add(e.canonicalized))
    val constantExprs = if (hasFoldableAlias) {
      val constantSeen = mutable.Set.empty[Expression]
      lazyExprs.filter(keepsFoldable)
        .flatMap(projectExpression(_, outputSet, keepFoldable = true))
        .filter(e => keepsFoldable(e) && constantSeen.add(e.canonicalized))
    } else {
      LazyList.empty
    }
    (aliasExprs, constantExprs)
  }

  private def projectExpression(
      expr: Expression,
      outputSet: AttributeSet,
      keepFoldable: Boolean): LazyList[Expression] = {
    lazy val params = transformParameters(expr)
    expr.multiTransformDown {
      // The second pass leaves a matched foldable leaf in place: the constant spelling.
      case e: Expression
          if keepFoldable && isFoldableLeaf(e) && aliasMap.contains(e.canonicalized) =>
        Seq(e)

      // Mapping with aliases, but not a transform's literal parameter.
      case e: Expression
          if aliasMap.contains(e.canonicalized) && !isTransformParameter(e, params) =>
        aliasMap(e.canonicalized).toSeq ++ (if (e.containsChild.nonEmpty) Seq(e) else Seq.empty)

      // Prune if we encounter an attribute that we can't map and it is not in output set.
      // This prune will go up to the closest `multiTransformDown()` call and returns `Stream.empty`
      // there.
      case a: Attribute if !outputSet.contains(a) => Seq.empty
    }
  }
}

/**
 * A trait that handles aliases in the `orderingExpressions` to produce `outputOrdering` that
 * satisfies ordering requirements.
 */
trait AliasAwareQueryOutputOrdering[T <: QueryPlan[T]]
  extends AliasAwareOutputExpression { self: QueryPlan[T] =>
  protected def orderingExpressions: Seq[SortOrder]

  override protected def strip(expr: Expression): Expression = expr match {
    case e: Empty2Null => strip(e.child)
    case KnownFloatingPointNormalized(NormalizeNaNAndZero(child)) => strip(child)
    case AssertNotNull(If(_, _: RaiseError, e), _) => strip(e)
    case a: AssertNotNull => strip(a.child)
    case _ => expr
  }

  override final def outputOrdering: Seq[SortOrder] = {
    val newOrdering: Iterator[Option[SortOrder]] = if (hasAlias) {
      // Take the first `SortOrder`s only until they can be projected.
      // E.g. we have child ordering `Seq(SortOrder(a), SortOrder(b))` then
      // if only `a AS x` can be projected then we can return Seq(SortOrder(x))`
      // but if only `b AS y` can be projected we can't return `Seq(SortOrder(y))`.
      orderingExpressions.iterator.map { sortOrder =>
        val (aliasOrderings, constantOrderings) = projectExpressions(sortOrder.children)
        val sameOrderings = (aliasOrderings #::: constantOrderings)
          .take(aliasCandidateLimit)
          // Materialize the bounded result into a strict collection. The `LazyList` above is only
          // needed so `take` can short-circuit candidate generation; storing `sameOrderExpressions`
          // as an unforced `LazyList` lets each plan node re-wrap the child ordering's lazy list,
          // and across a deep projection chain that nesting overflows the stack when the ordering
          // is later serialized or deeply traversed.
          .toList
        if (sameOrderings.nonEmpty) {
          Some(sortOrder.copy(child = sameOrderings.head,
            sameOrderExpressions = sameOrderings.tail))
        } else {
          None
        }
      }
    } else {
      // Make sure the returned ordering are valid (only reference output attributes of the current
      // plan node). Same as above (the if branch), we take the first ordering expressions that are
      // all valid.
      val outputSet = AttributeSet(outputExpressions.map(_.toAttribute))
      orderingExpressions.iterator.map { order =>
        val validChildren = order.children.filter(_.references.subsetOf(outputSet))
        if (validChildren.nonEmpty) {
          Some(order.copy(child = validChildren.head, sameOrderExpressions = validChildren.tail))
        } else {
          None
        }
      }
    }
    newOrdering.takeWhile(_.isDefined).flatten.toSeq
  }
}
