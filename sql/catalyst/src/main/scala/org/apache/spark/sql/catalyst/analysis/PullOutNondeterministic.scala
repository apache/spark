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

import java.util.LinkedHashMap

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.ExprUtils.toSQLExpr
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule

/**
 * Pulls out nondeterministic expressions from LogicalPlan which is not Project or Filter,
 * put them into an inner Project and finally project them away at the outer Project.
 */
object PullOutNondeterministic extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperatorsUp applyLocally

  val applyLocally: PartialFunction[LogicalPlan, LogicalPlan] = {
    case p if !p.resolved => p // Skip unresolved nodes.
    case p: Project => p
    case f: Filter => f
    // A CALL must keep its procedure as its child, which `Call.bound` and `checkArgTypes` read.
    case c: Call => c

    // CheckAnalysis fails an aggregate function in a grouping expression with GROUP_BY_AGGREGATE,
    // so leave such a plan to it. Replacing a nondeterministic aggregate function with an
    // attribute would break the AggregateExpression around it. Deterministic aggregate functions
    // with outer references are not counted: UpdateOuterReferences can replace them later, so
    // CheckAnalysis may not see them.
    case a: Aggregate if a.groupingExpressions.exists(!_.deterministic) &&
        a.groupingExpressions.exists(_.exists {
          case ae: AggregateExpression => !ae.deterministic || !SubExprUtils.containsOuter(ae)
          case _ => false
        }) => a

    case a: Aggregate if a.groupingExpressions.exists(!_.deterministic) =>
      val leafToAttr =
        NondeterministicExpressionCollection.getNondeterministicToAttributes(a.groupingExpressions)
      val leafPulledOut = if (leafToAttr.isEmpty) a else pullOut(a, leafToAttr)
      // Collect the subqueries after the leaves are replaced, so that the subqueries read the
      // pulled-out leaves from the Project below.
      val subqueryToAttr = NondeterministicExpressionCollection
        .getNondeterministicSubqueriesToAttributes(leafPulledOut.groupingExpressions)
      val deterministicAggregate =
        if (subqueryToAttr.isEmpty) leafPulledOut else pullOut(leafPulledOut, subqueryToAttr)

      deterministicAggregate.groupingExpressions.foreach(expr => if (!expr.deterministic) {
        throw SparkException.internalError(
          msg = s"Non-deterministic expression '${toSQLExpr(expr)}' should not appear in " +
            "grouping expression.",
          context = expr.origin.getQueryContext,
          summary = expr.origin.context.summary)
      })

      deterministicAggregate

    // Don't touch collect metrics. Top-level metrics are not supported (check analysis will fail)
    // and we want to retain them inside the aggregate functions.
    case m: CollectMetrics => m

    // Skip PythonUDTF as it will be planned as its own dedicated logical and physical node.
    case g @ Generate(_: PythonUDTF, _, _, _, _, _) => g

    // todo: It's hard to write a general rule to pull out nondeterministic expressions
    // from LogicalPlan, currently we only do it for UnaryNode which has same output
    // schema with its child.
    case p: UnaryNode if p.output == p.child.output && p.expressions.exists(!_.deterministic) =>
      val nondeterToAttr =
        NondeterministicExpressionCollection.getNondeterministicToAttributes(p.expressions)
      val newPlan = p.transformExpressions { case e =>
        Option(nondeterToAttr.get(e.canonicalized)).map(_.toAttribute).getOrElse(e)
      }
      val newChild = Project(p.child.output ++ nondeterToAttr.values.asScala.toSeq, p.child)
      Project(p.output, newPlan.withNewChildren(newChild :: Nil))
  }

  /**
   * Puts the values of `nondeterToAttr` into a Project below `a`, and replaces their keys in the
   * expressions of `a` with the attributes.
   */
  private def pullOut(
      a: Aggregate,
      nondeterToAttr: LinkedHashMap[Expression, NamedExpression]): Aggregate = {
    val newChild = Project(a.child.output ++ nondeterToAttr.values.asScala.toSeq, a.child)
    a.transformExpressions { case e =>
      Option(nondeterToAttr.get(e.canonicalized)).map(_.toAttribute).getOrElse(e)
    }.copy(child = newChild)
  }
}
