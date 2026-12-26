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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, AttributeReference, Literal}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types.IntegerType

/**
 * SPARK-62903: which Unions a streaming query tags as the Unions of the user's plan, and the
 * rules that build a new Union in place of a tagged one.
 */
class UserStreamingUnionTagSuite extends PlanTest {

  private val tag = PushDownLeftSemiAntiJoin.USER_STREAMING_UNION

  private def streaming(name: String): LocalRelation =
    LocalRelation(Seq(AttributeReference(s"${name}k", IntegerType)()), Nil, isStreaming = true)

  // A relation with rows, so that a limit over it is pushed into it.
  private def streamingRows(name: String): LocalRelation =
    LocalRelation(Seq(AttributeReference(s"${name}k", IntegerType)()),
      Seq(InternalRow(1), InternalRow(2), InternalRow(3)), isStreaming = true)

  private def tagged(p: LogicalPlan): LogicalPlan = { p.setTagValue(tag, true); p }

  private def renamed(p: LogicalPlan): LogicalPlan = Project(Seq(Alias(p.output.head, "ak")()), p)

  private def unions(plan: LogicalPlan): Seq[Union] = plan.collect { case u: Union => u }

  private def semi(left: LogicalPlan, right: LogicalPlan): Join =
    Join(left, right, LeftSemi, Some(left.output.head === right.output.head), JoinHint.NONE)

  test("tagUnionsToSplit tags the Unions in the left input of a stream-stream left semi join") {
    val (a, b, c, d) = (streaming("a"), streaming("b"), streaming("c"), streaming("d"))
    val (e, f, r) = (streaming("e"), streaming("f"), streaming("r"))
    val leftUnion = Union(renamed(a), renamed(b))
    // A Union below a projection and a nested Union are in the left input too.
    val nested = Project(Seq(Alias(leftUnion.output.head, "uk")()),
      Union(leftUnion, renamed(c)))
    val rightUnion = Union(renamed(d), renamed(e))
    val elsewhere = Union(renamed(f), renamed(f))
    val plan = Union(Seq(
      renamed(semi(nested, rightUnion)),
      elsewhere))
    PushDownLeftSemiAntiJoin.tagUnionsToSplit(plan)
    assert(nested.collect { case u: Union => u.getTagValue(tag) }.forall(_.contains(true)))
    assert(rightUnion.getTagValue(tag).isEmpty)
    assert(elsewhere.getTagValue(tag).isEmpty)
    assert(plan.getTagValue(tag).isEmpty)
    // Nothing is tagged for a join that is not a stream-stream left semi join.
    val inner = Join(Union(renamed(a), renamed(b)), r, Inner, None, JoinHint.NONE)
    val staticSemi = semi(Union(renamed(c), renamed(d)), LocalRelation($"x".int))
    PushDownLeftSemiAntiJoin.tagUnionsToSplit(Union(inner, staticSemi))
    assert((unions(inner) ++ unions(staticSemi)).forall(_.getTagValue(tag).isEmpty))
  }

  test("tagUnionsToSplit follows a CTE reference into its definition") {
    val (a, b, r) = (streaming("a"), streaming("b"), streaming("r"))
    val definition = CTERelationDef(Union(renamed(a), renamed(b)))
    def reference: LogicalPlan = CTERelationRef(definition.id, _resolved = true, definition.output,
      isStreaming = true)
    val plan = WithCTE(
      Union(semi(reference, r), semi(reference, r)),
      Seq(definition))
    PushDownLeftSemiAntiJoin.tagUnionsToSplit(plan)
    assert(definition.child.getTagValue(tag).contains(true))
  }

  test("CombineUnions keeps the tag of a Union that it rebuilds") {
    val (a, b, c, d) = (streaming("a"), streaming("b"), streaming("c"), streaming("d"))
    // The user's Union has a nested user Union to flatten, and a source's Union below it.
    def top(): Union = {
      val inner = tagged(Union(renamed(b), renamed(c))).asInstanceOf[Union]
      tagged(Union(Seq(a, inner, Union(renamed(d), renamed(d))))).asInstanceOf[Union]
    }
    Seq[(String, Union => LogicalPlan)](
      "Distinct" -> (u => Distinct(u)),
      "Deduplicate" -> (u => Deduplicate(u.output, u)),
      "DeduplicateWithinWatermark" -> (u => DeduplicateWithinWatermark(u.output, u))
    ).foreach { case (name, wrap) =>
      val combined = CombineUnions(wrap(top()))
      val union = unions(combined).head
      assert(union.getTagValue(tag).contains(true), name)
      assert(union.children.size == 4, name)
    }
    // The top arm flattens the Union that the transform visits, and copies its tags.
    val flat = CombineUnions(top())
    assert(unions(flat).head.getTagValue(tag).contains(true))
    // An untagged Union stays untagged.
    val plain = CombineUnions(Distinct(Union(Seq(a, Union(renamed(b), renamed(c))))))
    assert(unions(plain).head.getTagValue(tag).isEmpty)
  }

  test("RemoveNoopUnion and LimitPushDown keep the tag of a Union that they rebuild") {
    val (a, b) = (streaming("a"), streaming("b"))
    val plus1 = Project(Seq(Alias(Add(b.output.head, Literal(1)), "ak")()), b)
    // A Distinct over a tagged Union with a duplicate child.
    val noop = RemoveNoopUnion(Distinct(tagged(Union(Seq(a, a, plus1)))))
    val noopUnion = unions(noop).head
    assert(noopUnion.children.size == 2)
    assert(noopUnion.getTagValue(tag).contains(true))
    // A LocalLimit over a tagged Union is pushed into its children, which builds a new Union.
    val (c, d) = (streamingRows("c"), streamingRows("d"))
    val limited = LimitPushDown(LocalLimit(Literal(1), tagged(Union(c, renamed(d)))))
    val limitedUnion = unions(limited).head
    assert(limitedUnion.children.forall(_.isInstanceOf[LocalLimit]), limited)
    assert(limitedUnion.getTagValue(tag).contains(true))
    // Without a tag, none is added.
    val untagged = LimitPushDown(LocalLimit(Literal(1), Union(c, renamed(d))))
    assert(unions(untagged).head.children.forall(_.isInstanceOf[LocalLimit]), untagged)
    assert(unions(untagged).head.getTagValue(tag).isEmpty)
  }
}
