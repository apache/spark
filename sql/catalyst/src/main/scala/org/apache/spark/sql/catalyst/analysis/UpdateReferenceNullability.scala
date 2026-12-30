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

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, NamedExpression, OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{CTE, OUTER_REFERENCE}
import org.apache.spark.sql.types.StructType

/**
 * Widens the nullability of CTE references and of outer references in subqueries to the one of the
 * attributes they refer to, also for nested values. Such a reference copies the type when it is
 * resolved, and the attribute can become nullable afterwards, e.g. when
 * [[Analyzer.ResolveSQLFunctions]] replaces a call with the body of the function.
 *
 * [[UpdateAttributeNullability]] only looks at the children of an operator, so it does not update
 * these references. It has to run after this rule to update the operators that use them.
 */
object UpdateReferenceNullability extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (plan.containsAnyPattern(CTE, OUTER_REFERENCE)) {
      val cteOutputs = mutable.HashMap.empty[Long, Seq[Attribute]]
      if (plan.containsPattern(CTE)) {
        plan.foreachWithSubqueries {
          case d: CTERelationDef if d.resolved => cteOutputs.put(d.id, d.output)
          case _ =>
        }
      }
      update(plan, cteOutputs, AttributeMap.empty)
    } else {
      plan
    }
  }

  /**
   * @param cteOutputs the output of each CTE definition
   * @param outerAttrs the attributes of the enclosing queries, if `plan` is the one of a subquery
   */
  private def update(
      plan: LogicalPlan,
      cteOutputs: mutable.HashMap[Long, Seq[Attribute]],
      outerAttrs: AttributeMap[Attribute]): LogicalPlan = {
    plan.resolveOperatorsUpWithPruning(_.containsAnyPattern(CTE, OUTER_REFERENCE)) {
      case ref: CTERelationRef if ref.resolved =>
        cteOutputs.get(ref.cteId).filter(_.length == ref.output.length).map { cteOutput =>
          val newOutput = ref.output.zip(cteOutput).map { case (attr, source) =>
            widen(attr, source)
          }
          if (newOutput == ref.output) ref else ref.copy(output = newOutput)
        }.getOrElse(ref)
      case p if p.childrenResolved =>
        lazy val attrsInSubquery =
          outerAttrs ++ AttributeMap(p.children.flatMap(_.output).map(a => a -> a))
        p.transformExpressionsWithPruning(_.containsAnyPattern(CTE, OUTER_REFERENCE)) {
          case s: SubqueryExpression =>
            val newPlan = update(s.plan, cteOutputs, attrsInSubquery)
            // `UpdateAttributeNullability` does not descend into subqueries.
            if (newPlan eq s.plan) s else s.withNewPlan(UpdateAttributeNullability(newPlan))
          case o: OuterReference => widenOuterReference(o, outerAttrs)
        }
    }
  }

  private def widenOuterReference(
      expr: NamedExpression,
      outerAttrs: AttributeMap[Attribute]): NamedExpression = expr match {
    case o @ OuterReference(e) =>
      val newExpr = widenOuterReference(e, outerAttrs)
      if (newExpr == e) o else o.copy(e = newExpr)
    case a: Attribute => outerAttrs.get(a).map(widen(a, _)).getOrElse(a)
    case other => other
  }

  private def widen(attr: Attribute, source: Attribute): Attribute = {
    val newAttr = attr.withNullability(attr.nullable || source.nullable)
    if (attr.dataType != source.dataType &&
        attr.dataType.asNullable == source.dataType.asNullable) {
      newAttr.withDataType(StructType.unionLikeMerge(attr.dataType, source.dataType))
    } else {
      newAttr
    }
  }
}
