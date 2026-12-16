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

import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeMap, AttributeSet}
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal, Or, SubqueryExpression}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.CTE
import org.apache.spark.sql.internal.SQLConf

/**
 * Infer predicates and column pruning for [[CTERelationDef]] from its reference points, and push
 * the disjunctive predicates as well as the union of attributes down the CTE plan.
 */
object PushdownPredicatesAndPruneColumnsForCTEDef extends Rule[LogicalPlan] {

  // Maps each CTE ID to its first registered definition and the state shared by copies with
  // matching output attribute IDs: (definition, precedence, predicates, attributes_to_prune).
  private type CTEMap = mutable.HashMap[Long, (CTERelationDef, Int, Seq[Expression], AttributeSet)]

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.isInstanceOf[Subquery] && plan.containsPattern(CTE)) {
      val cteMap = new CTEMap
      val duplicated = mutable.Set.empty[Long]
      gatherPredicatesAndAttributes(plan, cteMap, duplicated)
      pushdownPredicatesAndAttributes(plan, cteMap, duplicated)
    } else {
      plan
    }
  }

  private def restoreCTEDefAttrs(
      input: Seq[Expression],
      mapping: Map[Attribute, Expression]): Seq[Expression] = {
    input.map(e => e.transform {
      case a: Attribute => mapping.getOrElse(a, a)
    })
  }

  /**
   * Gather all the predicates and referenced attributes on different points of CTE references
   * using pattern `PhysicalOperation` and combine those predicates and attributes that belong
   * to the same CTE definition. `PhysicalOperation` still returns a single filter even when it
   * is non-deterministic, so such predicates are excluded below.
   * For the same CTE definition, if any of its references does not have pushable predicates, the
   * combined predicate will be a TRUE literal, which means there will be no predicate push-down
   * for that definition at all, including for its other references.
   * `duplicated` records IDs whose definitions have different output attribute IDs; pushdown and
   * pruning are skipped for those IDs.
   */
  private def gatherPredicatesAndAttributes(
      plan: LogicalPlan, cteMap: CTEMap, duplicated: mutable.Set[Long]): Unit = {
    plan match {
      case WithCTE(child, cteDefs) =>
        cteDefs.foreach { cteDef =>
          gatherPredicatesAndAttributes(cteDef.child, cteMap, duplicated)
          // Distinct copies can share state only when their attributes match. Retaining the
          // first registration also preserves its precedence across repeated traversal.
          cteMap.get(cteDef.id) match {
            case Some((seen, _, _, _)) =>
              if (seen.output.map(_.exprId) != cteDef.output.map(_.exprId)) {
                duplicated += cteDef.id
              }
            case None =>
              // Seed retained attributes with the forced-partitioning keys (if any) so column
              // pruning never drops a partition key the pinned repartition depends on, even when
              // no reference projects it. Only a pin that `ReplaceCTERefWithRepartition` honors,
              // on a `forceSkipInline` definition with CTE reuse enabled, keeps its keys: an
              // ignored pin must leave the plan as it is without the pin.
              val forcedAttrs = cteDef.forcePartitioning match {
                case Some(h: HashPartitioning) if cteDef.forceSkipInline &&
                    conf.getConf(SQLConf.REPLACE_CTE_REF_WITH_CTE_REUSE) =>
                  AttributeSet(h.expressions.flatMap(_.references))
                case _ => AttributeSet.empty
              }

              // The precedence is the visiting order across all scopes, not the index within
              // this WithCTE: a definition visited later is either a later sibling (a real
              // forward reference) or lives in a nested scope, and an earlier definition
              // cannot see either. (A definition nested in an earlier sibling sorts lower
              // yet is also invisible, but no reference site can see both it and the
              // current definition, so that case never reaches the guard.)
              cteMap.put(cteDef.id, (cteDef, cteMap.size, Seq.empty, forcedAttrs))
          }
        }
        gatherPredicatesAndAttributes(child, cteMap, duplicated)

      case PhysicalOperation(projects, predicates, ref: CTERelationRef) =>
        val (cteDef, precedence, preds, attrs) = cteMap(ref.cteId)
        val attrMapping = AttributeMap(ref.output.zip(cteDef.output))
        val newPredicates = if (isTruePredicate(preds)) {
          preds
        } else {
          // Only push down deterministic predicates whose CTE references are visible at the
          // definition. A reference keeps its own predicates, so a non-deterministic one pushed
          // into the shared definition as well would be evaluated a second time.
          val deterministicPredicates = predicates.filter(_.deterministic)
          val filteredPredicates = restoreCTEDefAttrs(deterministicPredicates.filter(_.find {
            case s: SubqueryExpression =>
              // Definitions local to the subquery are not exempt: copying them into a definition
              // too would multiply nested WithCTE plans while the reference keeps its predicate.
              // Derive locality from the subquery because another copy may have already
              // registered the same ID.
              val localIds = s.plan.collectWithSubqueries {
                case d: CTERelationDef => d.id
              }.toSet
              s.plan.collectFirstWithSubqueries {
                case r: CTERelationRef if localIds.contains(r.cteId) ||
                    !cteMap.contains(r.cteId) || cteMap(r.cteId)._2 >= precedence => r
              }.nonEmpty
            case _ => false
          }.isEmpty), attrMapping).filter(_.references.forall(cteDef.outputSet.contains))
          if (filteredPredicates.isEmpty) {
            Seq(Literal.TrueLiteral)
          } else {
            val newPred = filteredPredicates.reduce(And)
            // Distinct references can contribute the same predicate after attribute restoration.
            if (preds.exists(_.semanticEquals(newPred))) {
              preds
            } else {
              preds :+ newPred
            }
          }
        }
        val newAttributes = attrs ++
          AttributeSet(restoreCTEDefAttrs(projects.flatMap(_.references), attrMapping)) ++
          AttributeSet(restoreCTEDefAttrs(predicates.flatMap(_.references), attrMapping))

        cteMap.update(ref.cteId, (cteDef, precedence, newPredicates, newAttributes))
        gatherSubqueriesInOperation(plan, cteMap, duplicated)

      case _ =>
        plan.children.foreach(c => gatherPredicatesAndAttributes(c, cteMap, duplicated))
        plan.subqueries.foreach(s => gatherPredicatesAndAttributes(s, cteMap, duplicated))
    }
  }

  /**
   * Gather subqueries from operators collapsed by [[PhysicalOperation]] without processing the
   * CTE reference at the bottom of the operation again. Recursive gathering handles subqueries
   * nested in each immediate subquery, so every subquery occurrence is visited exactly once.
   */
  private def gatherSubqueriesInOperation(
      plan: LogicalPlan, cteMap: CTEMap, duplicated: mutable.Set[Long]): Unit = {
    plan match {
      case _: CTERelationRef =>
      case _ =>
        plan.subqueries.foreach(s => gatherPredicatesAndAttributes(s, cteMap, duplicated))
        plan.children.foreach(c => gatherSubqueriesInOperation(c, cteMap, duplicated))
    }
  }

  /**
   * Push down the combined predicate and attribute references to each CTE definition plan.
   *
   * In order to guarantee idempotency, we keep the predicates (if any) being pushed down by the
   * last iteration of this rule in a temporary field of `CTERelationDef`, so that on the current
   * iteration, we only push down predicates for a CTE def if there exists any new predicate that
   * has not been pushed before. Also, since part of a new predicate might overlap with some
   * existing predicate and it can be hard to extract only the non-overlapping part, we also keep
   * the original CTE definition plan without any predicate push-down in that temporary field so
   * that when we do a new predicate push-down, we can construct a new plan with all latest
   * predicates over the original plan without having to figure out the exact predicate difference.
   */
  private def pushdownPredicatesAndAttributes(
      plan: LogicalPlan,
      cteMap: CTEMap,
      duplicated: mutable.Set[Long]): LogicalPlan = plan.transformWithSubqueries {
    case cteDef @ CTERelationDef(child, id, originalPlanWithPredicates, _, _, _, _, _)
        if !duplicated.contains(id) =>
      val (_, _, newPreds, newAttrSet) = cteMap(id)
      val originalPlan = originalPlanWithPredicates.map(_._1).getOrElse(child)
      val preds = originalPlanWithPredicates.map(_._2).getOrElse(Seq.empty)
      if (!isTruePredicate(newPreds) &&
          newPreds.exists(newPred => !preds.exists(_.semanticEquals(newPred)))) {
        val newCombinedPred = newPreds.reduce(Or)
        val newChild = if (needsPruning(originalPlan, newAttrSet)) {
          Project(newAttrSet.toSeq, originalPlan)
        } else {
          originalPlan
        }
        cteDef.copy(child = Filter(newCombinedPred, newChild),
          originalPlanWithPredicates = Some((originalPlan, newPreds)))
      } else if (needsPruning(cteDef.child, newAttrSet)) {
        cteDef.copy(child = Project(newAttrSet.toSeq, cteDef.child),
          originalPlanWithPredicates = Some((originalPlan, preds)))
      } else {
        cteDef
      }

    case cteRef @ CTERelationRef(cteId, _, output, _, _, _, _, _)
        if !duplicated.contains(cteId) =>
      val (cteDef, _, _, newAttrSet) = cteMap(cteId)
      if (needsPruning(cteDef.child, newAttrSet)) {
        val indices = newAttrSet.toSeq.map(cteDef.output.indexOf)
        val newOutput = indices.map(output)
        cteRef.copy(output = newOutput)
      } else {
        // Do not change the order of output columns if no column is pruned, in which case there
        // might be no Project and the order is important.
        cteRef
      }
  }

  private def isTruePredicate(predicates: Seq[Expression]): Boolean = {
    predicates.length == 1 && predicates.head == Literal.TrueLiteral
  }

  private def needsPruning(sourcePlan: LogicalPlan, attributeSet: AttributeSet): Boolean = {
    attributeSet.size < sourcePlan.outputSet.size && attributeSet.subsetOf(sourcePlan.outputSet)
  }
}

/**
 * Clean up temporary info from [[CTERelationDef]] nodes. This rule should be called after all
 * iterations of [[PushdownPredicatesAndPruneColumnsForCTEDef]] are done.
 */
object CleanUpTempCTEInfo extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan =
    plan.transformWithPruning(_.containsPattern(CTE)) {
      case cteDef @ CTERelationDef(_, _, Some(_), _, _, _, _, _) =>
        cteDef.copy(originalPlanWithPredicates = None)
    }
}
