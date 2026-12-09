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

package org.apache.spark.sql.catalyst.optimizer

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.analysis.DeduplicateRelations
import org.apache.spark.sql.catalyst.expressions.{Alias, Exists, OuterReference, OuterScopeReference, ScalarSubquery, SubExprUtils, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, GlobalLimit, LocalLimit, LogicalPlan, Offset, Project, Sort, Subquery, SubqueryAlias, Tail, UnionLoop, WithCTE}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{CTE, PLAN_EXPRESSION}

/**
 * Inlines CTE definitions into corresponding references if either of the conditions satisfies:
 * 1. The CTE definition contains attribute references to an outer query, or it is deterministic
 *    and has no LIMIT, OFFSET or TAIL that picks rows. Each inlined copy can pick different rows
 *    at such an operator, even after a sort if rows tie at the cutoff. These operators do not
 *    count:
 *    - one that only caps a subquery whose result depends only on its row count, such as EXISTS;
 *    - one in a nested CTE that stays shared;
 *    - any of them, if the definition has a recursive loop, outside its subqueries, with no LIMIT
 *      of the definition above it. Such a loop may need the limits of the references, or
 *      `LIMIT ALL`, to stop, and those reach the loop only in an inlined copy.
 *    A deterministic definition is also inlined when its WITH is on a correlated path, because
 *    the decorrelator cannot see through a correlated WithCTE.
 * 2. The CTE definition is only referenced once throughout the main query and all the subqueries.
 *
 * A user-specified `MATERIALIZED` or `NOT MATERIALIZED` option on a CTE definition overrides the
 * conditions above: a `MATERIALIZED` CTE is never inlined, and a `NOT MATERIALIZED` CTE is always
 * inlined, regardless of determinism or reference count. A CTE that is not inlined still gets
 * predicates and column pruning pushed into its definition from its references, see
 * [[PushdownPredicatesAndPruneColumnsForCTEDef]].
 *
 * CTE definitions that appear in subqueries and are not inlined will be pulled up to the main
 * query level.
 *
 * @param alwaysInline if true, inline all CTEs in the query plan.
 * @param keepDanglingRelations if true, dangling CTE relations will be kept in the original
 *                              `WithCTE` node.
 * @param isAnalysis if true, this rule runs during analysis (e.g. from `CheckAnalysis`), where
 *                   the plan may be a subplan that references `CTERelationDef`s owned by a
 *                   surrounding scope; such out-of-scope references are tolerated and left for
 *                   the owning scope to resolve. Defaults to false: every other caller (the
 *                   optimizer, `ProgressReporter`) operates on a complete plan, so a
 *                   `CTERelationRef` with no definition in the plan indicates corruption and
 *                   raises an error rather than being silently dropped. Only the scoped
 *                   `CheckAnalysis` call opts into the tolerant behavior.
 */
case class InlineCTE(
    alwaysInline: Boolean = false,
    keepDanglingRelations: Boolean = false,
    isAnalysis: Boolean = false) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.isInstanceOf[Subquery] && plan.containsPattern(CTE)) {
      val cteMap = mutable.SortedMap.empty[Long, CTEReferenceInfo]
      buildCTEMap(plan, cteMap)
      cleanCTEMap(cteMap)
      val inlined = inlineCTE(plan, cteMap)
      // A CTE that opts out of inlining must be self-contained: it cannot carry an outer
      // reference across its boundary, because after the CTE is materialized there is no
      // surrounding operator to resolve that reference against. A MATERIALIZED definition is
      // checked by the optimizer only: during analysis `MaterializedCTECheck` reports the outer
      // reference as an analysis error, which this internal error would otherwise preempt.
      inlined.foreachWithSubqueries {
        case cteDef: CTERelationDef
            if cteDef.forceSkipInline || (!isAnalysis && cteDef.materialized.contains(true)) =>
          validateNoOuterReferencesAcrossCTEBoundary(cteDef)
        case _ =>
      }
      inlined
    } else {
      plan
    }
  }

  private def shouldInline(
      cteDef: CTERelationDef,
      refCount: Int,
      isCorrelated: => Boolean): Boolean = {
    val kept = InlineCTE.keepsDefinition(cteDef, alwaysInline)
    !kept && (alwaysInline || (cteDef.materialized match {
      // The user-specified MATERIALIZED / NOT MATERIALIZED option overrides the default decision.
      case Some(materialized) => !materialized
      case None =>
        // We do not need to check enclosed `CTERelationRef`s for `deterministic` or
        // `OuterReference`, because:
        // 1) It is fine to inline a CTE if it references another CTE that is non-deterministic;
        // 2) Any `CTERelationRef` that contains `OuterReference` would have been inlined first.
        refCount == 1 ||
          (cteDef.deterministic && canInlineWithLimit(cteDef.child, isCorrelated)) ||
          cteDef.child.exists(_.expressions.exists(_.isInstanceOf[OuterReference]))
    }))
  }

  private def canInlineWithLimit(plan: LogicalPlan, isCorrelated: => Boolean): Boolean = {
    // The decorrelator cannot see through a correlated WithCTE.
    !hasRowSelectingLimit(plan) || !limitsCapRecursion(plan) || isCorrelated
  }

  /**
   * Whether `plan` has a LIMIT, OFFSET or TAIL at which each copy of `plan` can pick different
   * rows. It skips one that only caps a subquery whose result depends only on its row count, such
   * as EXISTS, and one in a nested CTE that stays shared, because all copies of that CTE read one
   * reused shuffle.
   */
  private def hasRowSelectingLimit(plan: LogicalPlan): Boolean = plan match {
    case _: GlobalLimit | _: LocalLimit | _: Offset | _: Tail => true
    case w: WithCTE => hasRowSelectingLimit(w.plan)
    case _ =>
      plan.children.exists(hasRowSelectingLimit) ||
        plan.expressions.exists(_.exists {
          case e: Exists => hasRowSelectingLimit(stripRowCount(e.plan))
          // `RewriteNonCorrelatedExists` has already turned an uncorrelated EXISTS into a scalar
          // subquery that returns a literal.
          case s: ScalarSubquery if returnsConstantRows(s.plan) =>
            hasRowSelectingLimit(stripRowCount(s.plan))
          case s: SubqueryExpression => hasRowSelectingLimit(s.plan)
          case _ => false
        })
  }

  /**
   * Whether every recursive loop that a reference's limit could reach has a LIMIT of `plan` above
   * it. A reference's limit can reach the loop only through that LIMIT, and that LIMIT reaches the
   * loop in a shared CTE too. A loop without one may need the references' limits, or `LIMIT ALL`
   * (SPARK-62604), to stop before `spark.sql.cteRecursionRowLimit`, and only an inlined copy gets
   * them.
   */
  private def limitsCapRecursion(plan: LogicalPlan, belowLimit: Boolean = false): Boolean =
    plan match {
      case _: UnionLoop => belowLimit
      case _: GlobalLimit | _: LocalLimit => plan.children.forall(limitsCapRecursion(_, true))
      // A nested WithCTE keeps its definitions shared, so only its main plan matters.
      case w: WithCTE => limitsCapRecursion(w.plan, belowLimit)
      case _ => plan.children.forall(limitsCapRecursion(_, belowLimit))
    }

  /**
   * Removes the operators at the top of `plan` whose row count does not depend on which rows they
   * read, such as LIMIT, Project and Sort.
   */
  private def stripRowCount(plan: LogicalPlan): LogicalPlan = plan match {
    case _: GlobalLimit | _: LocalLimit | _: Offset | _: Tail | _: Project | _: Sort |
         _: SubqueryAlias =>
      stripRowCount(plan.children.head)
    case _ => plan
  }

  /** Whether every row of `plan` holds the same constants, so only the number of rows matters. */
  private def returnsConstantRows(plan: LogicalPlan): Boolean = plan match {
    case _: GlobalLimit | _: LocalLimit | _: Offset | _: Tail | _: Sort | _: SubqueryAlias =>
      returnsConstantRows(plan.children.head)
    case p: Project => p.projectList.forall {
      case Alias(child, _) => child.foldable
      case e => e.foldable
    }
    case _ => false
  }

  private def validateNoOuterReferencesAcrossCTEBoundary(cteDef: CTERelationDef): Unit = {
    val outerRefs = cteDef.child.flatMap(
      _.expressions.flatMap(_.collect { case o: OuterReference => o }))
    if (outerRefs.nonEmpty) {
      throw SparkException.internalError(
        "A force-materialized CTE cannot carry an outer reference across its boundary, but " +
          s"found outer reference '${outerRefs.head.name}' in the CTE definition " +
          s"(cteId=${cteDef.id}).")
    }

    val outerScopeSubqueries = cteDef.child.flatMap(
      _.expressions.flatMap(_.collect {
        case s: SubqueryExpression if s.outerScopeAttrs.nonEmpty => s
      }))
    if (outerScopeSubqueries.nonEmpty) {
      // `outerScopeAttrs` are expressions that contain an `OuterScopeReference` and may be
      // compound (e.g. `Add(OuterScopeReference(a), Literal(1))`), so collect the reference node
      // rather than assuming the attribute itself is one.
      val outerScopeRef = outerScopeSubqueries.head.outerScopeAttrs
        .flatMap(_.collect { case r: OuterScopeReference => r }).head
      throw SparkException.internalError(
        "A force-materialized CTE cannot carry an outer reference across its boundary, but " +
          "found a subquery with outer-scope reference " +
          s"'${outerScopeRef.name}' in the CTE definition " +
          s"(cteId=${cteDef.id}).")
    }
  }

  /**
   * Accumulates all the CTEs from a plan into a special map.
   *
   * @param plan The plan to collect the CTEs from
   * @param cteMap A mutable map that accumulates the CTEs and their reference information by CTE
   *               ids.
   * @param outerCTEId While collecting the map we use this optional CTE id to identify the
   *                   current outer CTE.
   */
  private def buildCTEMap(
      plan: LogicalPlan,
      cteMap: mutable.Map[Long, CTEReferenceInfo],
      outerCTEId: Option[Long] = None): Unit = {
    plan match {
      case WithCTE(child, cteDefs) =>
        val isDuplicated = cteDefs.forall(cteDef => cteMap.contains(cteDef.id))
        if (isDuplicated) {
          // If we have seen this `WithCTE` node then it must be self-contained so we can clear
          // the references from containers to the definitions, and we don't need to process it
          // again

          cteDefs.foreach { cteDef =>
            cteMap(cteDef.id).container.foreach(c => cteMap(c).outgoingRefs -= cteDef.id)
          }
        } else {
          cteDefs.foreach { cteDef =>
            cteMap(cteDef.id) = CTEReferenceInfo(
              cteDef = cteDef,
              refCount = 0,
              outgoingRefs = mutable.Map.empty.withDefaultValue(0),
              shouldInline = true,
              container = outerCTEId
            )
          }

          cteDefs.foreach { cteDef =>
            buildCTEMap(cteDef, cteMap, Some(cteDef.id))
          }
          buildCTEMap(child, cteMap, outerCTEId)
        }

      case ref: CTERelationRef => cteMap.get(ref.cteId) match {
        case Some(refInfo) =>
          cteMap(ref.cteId) = refInfo.withRefCountIncreased(1)

          // The `outerCTEId` CTE definition can either reference `cteId` definition if `cteId` is
          // in the same or in an outer `WithCTE` node, or `outerCTEId` can contain `cteId`
          // definition if `cteId` is an inner `WithCTE` node inside `outerCTEId`.
          // In both cases we can track the relations in `outgoingRefs` when we see a definition the
          // first time. But if we encounter a conflicting duplicated contains relation later, then
          // we will remove the references of the first contains relation.
          outerCTEId.foreach { cteId =>
            cteMap(cteId).increaseOutgoingRefCount(ref.cteId, 1)
          }

        case None =>
          // The referenced CTE definition is not present in this plan. During analysis
          // (`isAnalysis` = true) this legitimately happens when a check runs on a subplan that
          // contains the reference but not its enclosing `WithCTE` -- e.g.
          // `ResolveSQLTableFunctions` calls `checkAnalysis` (which runs `InlineCTE`) on a resolved
          // SQL table function whose argument is a scalar subquery referencing an outer CTE. The
          // reference is resolved by the scope that owns the definition, so there is nothing to
          // count here. Otherwise (`isAnalysis` = false) the plan is complete, so a missing
          // definition indicates corruption -- fail loudly rather than silently dropping the
          // reference.
          if (!isAnalysis) {
            throw SparkException.internalError(
              "No CTERelationDef found for CTERelationRef with id " +
                s"${ref.cteId} while building the CTE map.")
          }
      }

      case _ =>
        if (plan.containsPattern(CTE)) {
          plan.children.foreach { child =>
            buildCTEMap(child, cteMap, outerCTEId)
          }

          plan.expressions.foreach { expr =>
            if (expr.containsAllPatterns(PLAN_EXPRESSION, CTE)) {
              expr.foreach {
                case e: SubqueryExpression => buildCTEMap(e.plan, cteMap, outerCTEId)
                case _ =>
              }
            }
          }
        }
    }
  }

  /**
   * Cleans the CTE map by removing those CTEs that are not referenced at all and corrects those
   * CTE's reference counts where the removed CTE referred to.
   *
   * @param cteMap A mutable map that accumulates the CTEs and their reference information by CTE
   *               ids. Needs to be sorted to speed up cleaning.
   */
  private def cleanCTEMap(cteMap: mutable.SortedMap[Long, CTEReferenceInfo]): Unit = {
    cteMap.keys.toSeq.reverse.foreach { currentCTEId =>
      val refInfo = cteMap(currentCTEId)
      if (refInfo.refCount == 0) {
        refInfo.outgoingRefs.foreach { case (referencedCTEId, uselessRefCount) =>
          cteMap(referencedCTEId) = cteMap(referencedCTEId).withRefCountDecreased(uselessRefCount)
        }
      }
    }
  }

  private def inlineCTE(
      plan: LogicalPlan,
      cteMap: mutable.Map[Long, CTEReferenceInfo]): LogicalPlan = {
    plan match {
      case withCTE @ WithCTE(child, cteDefs) =>
        lazy val isCorrelated = SubExprUtils.hasOuterReferences(withCTE)
        val notInlined = cteDefs.flatMap { cteDef =>
          val refInfo = cteMap(cteDef.id)
          if (refInfo.refCount > 0) {
            val newDef = refInfo.cteDef.copy(child = inlineCTE(refInfo.cteDef.child, cteMap))
            val inlineDecision = shouldInline(newDef, refInfo.refCount, isCorrelated)
            cteMap(cteDef.id) = cteMap(cteDef.id).copy(
              cteDef = newDef, shouldInline = inlineDecision
            )
            if (!inlineDecision) {
              Seq(newDef)
            } else {
              Nil
            }
          } else if (keepDanglingRelations) {
            Seq(refInfo.cteDef)
          } else {
            Nil
          }
        }
        val inlined = inlineCTE(child, cteMap)
        if (notInlined.isEmpty) {
          inlined
        } else {
          // Retain the not-inlined CTE relations in place.
          WithCTE(inlined, notInlined)
        }

      case ref: CTERelationRef => cteMap.get(ref.cteId) match {
        case None =>
          // Out-of-scope reference whose definition is not in this plan (mirrors the guard in
          // `buildCTEMap`). During analysis it is left unchanged for the scope that owns the
          // definition; otherwise a missing definition is corruption.
          if (!isAnalysis) {
            throw SparkException.internalError(
              "No CTERelationDef found for CTERelationRef with id " +
                s"${ref.cteId} while inlining CTEs.")
          }
          ref

        case Some(refInfo) =>
          val cteBody = if (ref.isUnlimitedRecursion) {
            setUnlimitedRecursion(refInfo.cteDef.child, ref.cteId)
          } else {
            refInfo.cteDef.child
          }
          if (refInfo.shouldInline) {
            InlineCTE.inlineReference(ref, refInfo.cteDef, cteBody)
          } else {
            ref
          }
      }

      case _ if plan.containsPattern(CTE) =>
        plan
          .withNewChildren(plan.children.map(child => inlineCTE(child, cteMap)))
          .transformExpressionsWithPruning(_.containsAllPatterns(PLAN_EXPRESSION, CTE)) {
            case e: SubqueryExpression =>
              e.withNewPlan(inlineCTE(e.plan, cteMap))
          }

      case _ => plan
    }
  }

  // Helper function to set unlimited recursion.
  private def setUnlimitedRecursion(plan: LogicalPlan, id: Long): LogicalPlan = {
    plan match {
      case ul: UnionLoop if ul.id == id =>
        // Since there is exactly one UnionLoop node with this id in the CTE body, we can stop the
        // recursion here.
        ul.copy(limit = Some(-1))
      case other =>
        other.withNewChildren(plan.children.map(child => setUnlimitedRecursion(child, id)))
    }
  }
}

object InlineCTE {
  /**
   * Whether InlineCTE keeps `cteDef` whatever its references. A CTE definition that requests to
   * skip inlining is never inlined, even in `alwaysInline` mode, so that a producer can guarantee
   * the CTE is materialized rather than duplicated. A `MATERIALIZED` CTE is not inlined either,
   * except in `alwaysInline` mode.
   */
  private[sql] def keepsDefinition(
      cteDef: CTERelationDef,
      alwaysInline: Boolean = false): Boolean =
    cteDef.forceSkipInline || !alwaysInline && cteDef.materialized.contains(true)

  /**
   * The plan that replaces `ref` when its CTE definition, whose plan is `cteBody`, is inlined.
   * When attribute de-duplication gave the reference other attributes than the definition, the
   * plan is a copy of `cteBody` under a projection to the reference's attributes.
   */
  private[sql] def inlineReference(
      ref: CTERelationRef,
      cteDef: CTERelationDef,
      cteBody: LogicalPlan): LogicalPlan = {
    if (ref.outputSet == cteDef.outputSet) {
      cteBody
    } else {
      val ctePlan = DeduplicateRelations.deduplicateRight(cteBody, cteBody)
      val projectList = ref.output.zip(ctePlan.output).map { case (tgtAttr, srcAttr) =>
        if (srcAttr.semanticEquals(tgtAttr)) {
          tgtAttr
        } else {
          Alias(srcAttr, tgtAttr.name)(exprId = tgtAttr.exprId)
        }
      }
      Project(projectList, ctePlan)
    }
  }
}

/**
 * The bookkeeping information for tracking CTE relation references.
 *
 * @param cteDef The CTE relation definition
 * @param refCount The number of incoming references to this CTE relation. This includes references
 *                 from other CTE relations and regular places.
 * @param outgoingRefs A mutable map that tracks outgoing reference counts to other CTE relations.
 * @param shouldInline If true, this CTE relation should be inlined in the places that reference it.
 * @param container The container of a CTE definition is another CTE definition in which the
 *                  `WithCTE` node of the definition resides.
 */
case class CTEReferenceInfo(
    cteDef: CTERelationDef,
    refCount: Int,
    outgoingRefs: mutable.Map[Long, Int],
    shouldInline: Boolean,
    container: Option[Long]) {

  def withRefCountIncreased(count: Int): CTEReferenceInfo = {
    copy(refCount = refCount + count)
  }

  def withRefCountDecreased(count: Int): CTEReferenceInfo = {
    copy(refCount = refCount - count)
  }

  def increaseOutgoingRefCount(cteDefId: Long, count: Int): Unit = {
    outgoingRefs(cteDefId) += count
  }
}
