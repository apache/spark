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

import org.scalatest.time.SpanSugar._

import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, GreaterThan, Literal}
import org.apache.spark.sql.catalyst.expressions.ScalarSubquery
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, Filter}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project, WithCTE}
import org.apache.spark.sql.types.LongType

/** Tests that CTE predicate gathering traverses nested subqueries once and completely. */
class PushdownPredicatesForCTEDefTraversalSuite extends PlanTest {

  test("SPARK-61957: nested subquery gathering stays linear") {
    val id = AttributeReference("id", LongType, nullable = false)()
    val cteId = 0L
    val cteDef = CTERelationDef(LocalRelation(id), cteId, materialized = Some(true))

    def nestedReference(depth: Int): LogicalPlan = {
      val ref = CTERelationRef(cteId, true, Seq(id.newInstance()), false)
      val rhs = if (depth == 0) {
        Literal(0L)
      } else {
        ScalarSubquery(nestedReference(depth - 1))
      }
      Filter(GreaterThan(ref.output.head, rhs), ref)
    }

    // Each reference returns the complete nested closure with subqueriesAll and then recursively
    // gathers every plan in that closure. Without the single-occurrence traversal, a chain of
    // only 26 subqueries already requires exponential work.
    val plan = WithCTE(nestedReference(26), Seq(cteDef))
    val optimized = failAfter(10.seconds) {
      PushdownPredicatesAndPruneColumnsForCTEDef.apply(plan)
    }
    comparePlans(plan, optimized)
  }

  test("SPARK-61957: gather subqueries below collapsed projects") {
    val outerId = AttributeReference("outer_id", LongType, nullable = false)()
    val innerId = AttributeReference("inner_id", LongType, nullable = false)()
    val outerDef = CTERelationDef(LocalRelation(outerId), 0L, materialized = Some(true))
    val innerDef = CTERelationDef(LocalRelation(innerId), 1L, materialized = Some(true))
    val innerRef = CTERelationRef(1L, true, Seq(innerId.newInstance()), false)
    val innerQuery = WithCTE(
      Filter(GreaterThan(innerRef.output.head, Literal(0L)), innerRef),
      Seq(innerDef))

    // PhysicalOperation collapses this filter and project to the outer reference. The scalar
    // subquery belongs to the child project rather than the top-level filter.
    val outerRef = CTERelationRef(0L, true, Seq(outerId.newInstance()), false)
    val project = Project(
      Seq(outerRef.output.head, Alias(ScalarSubquery(innerQuery), "scalar")()),
      outerRef)
    val plan = WithCTE(Filter(GreaterThan(outerRef.output.head, Literal(0L)), project),
      Seq(outerDef))

    val optimized = PushdownPredicatesAndPruneColumnsForCTEDef.apply(plan)
    val optimizedInnerDef = optimized.collectWithSubqueries {
      case d: CTERelationDef if d.id == 1L => d
    }.head
    assert(optimizedInnerDef.child match {
      case Filter(condition, _) => condition.semanticEquals(GreaterThan(innerId, Literal(0L)))
      case _ => false
    }, s"Missing predicate pushed into the inner CTE: $optimizedInnerDef")
  }
}
