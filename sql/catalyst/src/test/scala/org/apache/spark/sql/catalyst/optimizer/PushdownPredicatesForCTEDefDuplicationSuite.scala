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

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference}
import org.apache.spark.sql.catalyst.expressions.{GreaterThan, Literal, ScalarSubquery}
import org.apache.spark.sql.catalyst.expressions.aggregate.Min
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, CTERelationDef, CTERelationRef}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.plans.logical.{Union, WithCTE}
import org.apache.spark.sql.types.LongType

/**
 * Tests for distinct CTE definitions that share an ID after plan copying. Attribute
 * deduplication can give the copies different expression IDs, whose pushdown and pruning state
 * must remain independent. Copies with matching attributes share state and must retain the
 * first registration's precedence.
 */
class PushdownPredicatesForCTEDefDuplicationSuite extends PlanTest {

  test("SPARK-61957: duplicated CTE definitions do not share predicates") {
    // Both copies accept this plain predicate, so only the duplicate-definition guard can
    // prevent one copy's gathered state from being applied to the other.
    val id = AttributeReference("id", LongType, nullable = false)()
    val plan = duplicatedDefsPlan(Seq(id)) { ref =>
      Project(ref.output, Filter(GreaterThan(ref.output.head, Literal(1L)), ref))
    }

    comparePlans(plan, PushdownPredicatesAndPruneColumnsForCTEDef.apply(plan))
  }

  test("SPARK-61957: duplicated CTE definitions do not share pruning attributes") {
    // Each reference projects only d. Since the two definitions have different attributes, the
    // pruning state gathered for one cannot be used to rewrite the other. The rule must leave
    // both copies unchanged.
    val id = AttributeReference("id", LongType, nullable = false)()
    val k = AttributeReference("k", LongType, nullable = false)()
    val d = AttributeReference("d", LongType, nullable = false)()
    val plan = duplicatedDefsPlan(Seq(id, k, d)) { ref =>
      Project(Seq(ref.output(2)), ref)
    }

    comparePlans(plan, PushdownPredicatesAndPruneColumnsForCTEDef.apply(plan))
  }

  test("SPARK-61957: same-attribute copies keep sibling precedence") {
    // Each definition must retain its first-visit precedence across the copied WithCTE. Otherwise
    // the second copy's c2 rejects its predicate over its earlier sibling c1.
    val a = AttributeReference("a", LongType, nullable = false)()
    val b = AttributeReference("b", LongType, nullable = false)()
    val c1 = CTERelationDef(LocalRelation(a), 1L, materialized = Some(true))
    val c2 = CTERelationDef(LocalRelation(b), 2L, materialized = Some(true))
    val c1Ref = CTERelationRef(1L, true, Seq(a.newInstance()), false)
    val minC1 = Aggregate(Nil,
      Seq(Alias(Min(c1Ref.output.head).toAggregateExpression(), "m")()), c1Ref)
    val c2Ref = CTERelationRef(2L, true, Seq(b.newInstance()), false)
    val copy = WithCTE(
      Filter(GreaterThan(c2Ref.output.head, ScalarSubquery(minC1)), c2Ref), Seq(c1, c2))

    val optimized = PushdownPredicatesAndPruneColumnsForCTEDef.apply(Union(copy, copy))

    val c2Defs = optimized.collect { case w: WithCTE => w.cteDefs.filter(_.id == 2L) }.flatten
    assert(c2Defs.length == 2)
    assert(c2Defs.forall(_.child.isInstanceOf[Filter]),
      s"Both c2 copies should accept the sibling predicate: $optimized")
  }

  /**
   * Builds the post-InlineCTE shape with two materialized definitions sharing `cteId` but owning
   * different attributes. Each reference in turn has fresh attributes, as after self-join
   * deduplication. The callback builds the query above each reference.
   */
  private def duplicatedDefsPlan(
      output: Seq[Attribute])(query: CTERelationRef => LogicalPlan): LogicalPlan = {
    val cteId = 1L
    val branches = Seq(output.map(_.newInstance()), output.map(_.newInstance())).map { defOutput =>
      val cteDef = CTERelationDef(LocalRelation(defOutput), cteId, materialized = Some(true))
      val ref = CTERelationRef(cteId, true, defOutput.map(_.newInstance()), false)
      WithCTE(query(ref), Seq(cteDef))
    }
    Union(branches)
  }
}
