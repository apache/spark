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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum
import org.apache.spark.sql.catalyst.expressions.variant.CanonicalizeVariant
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types._

class InsertVariantCanonicalizationInKeysSuite extends VariantCanonicalizationTestBase {
  import InsertVariantCanonicalization.isCanonicalized

  private val metadata = new MetadataBuilder().putString("source", "key").build()
  private val keyType = StructType(Seq(
    StructField("variants", ArrayType(VariantType, containsNull = true),
      nullable = true, metadata = metadata)))
  private val key = AttributeReference("key", keyType, nullable = true, metadata = metadata)()
  private val payload = AttributeReference("payload", VariantType)()
  private val number = AttributeReference("number", IntegerType)()
  private val input = LocalRelation(Seq(key, payload, number))
  private val stream = input.copy(isStreaming = true)

  /** Applies the rule and checks what has to hold for every rewrite. */
  private def rewrite(plan: LogicalPlan): LogicalPlan = {
    val rewritten = InsertVariantCanonicalizationInKeys(plan)
    assert(rewritten.output == plan.output)
    assertReferencesResolved(rewritten)
    // The analyzer still rejects Variant keys in these operators until SPARK-60339.
    comparePlans(InsertVariantCanonicalizationInKeys(rewritten), rewritten, checkAnalysis = false)
    rewritten
  }

  private def assertCanonicalKey(attribute: Attribute, child: LogicalPlan): Unit = {
    assert(attribute.dataType == key.dataType)
    assert(attribute.nullable == key.nullable)
    assert(attribute.metadata == key.metadata)
    val alias = child.asInstanceOf[Project].projectList.collectFirst {
      case a: Alias if a.exprId == attribute.exprId => a
    }.get
    assert(canonicalizations(alias.child).nonEmpty)
    assert(alias.child.references == AttributeSet(Seq(key)))
  }

  test("canonicalize repartition keys in place and keep the partition options") {
    val array = AttributeReference("arr", ArrayType(VariantType))()
    val relation = LocalRelation(Seq(payload, number, array))
    val plan = RepartitionByExpression(
      Seq(payload, number, array), relation, optNumPartitions = Some(7))
    val rewritten = rewrite(plan).asInstanceOf[RepartitionByExpression]

    assert(rewritten.child eq relation)
    assert(rewritten.optNumPartitions == Some(7))
    assert(rewritten.optAdvisoryPartitionSize.isEmpty)
    rewritten.partitionExpressions match {
      case Seq(CanonicalizeVariant(`payload`), `number`, arrayKey) =>
        assert(isCanonicalized(arrayKey))
        assert(arrayKey.dataType == array.dataType)
        assert(arrayKey.references == AttributeSet(Seq(array)))
      case other =>
        fail(s"Unexpected partition expressions:\n${other.mkString("\n")}")
    }
  }

  test("canonicalize the child of range partitioning sort orders") {
    val plan = RepartitionByExpression(
      Seq(SortOrder(payload, Ascending), SortOrder(number, Ascending)),
      input,
      optNumPartitions = None,
      optAdvisoryPartitionSize = Some(64L))
    val rewritten = rewrite(plan).asInstanceOf[RepartitionByExpression]

    assert(rewritten.partitionExpressions == Seq(
      SortOrder(CanonicalizeVariant(payload), Ascending), SortOrder(number, Ascending)))
    assert(rewritten.optNumPartitions.isEmpty)
    assert(rewritten.optAdvisoryPartitionSize == Some(64L))
  }

  test("canonicalize rebalance keys in place and keep the partition options") {
    val plan = RebalancePartitions(Seq(key, number), input, Some(7), None)
    val rewritten = rewrite(plan).asInstanceOf[RebalancePartitions]

    assert(rewritten.child eq input)
    assert(rewritten.optNumPartitions == plan.optNumPartitions)
    assert(rewritten.optAdvisoryPartitionSize == plan.optAdvisoryPartitionSize)
    assert(isCanonicalized(rewritten.partitionExpressions.head))
    assert(rewritten.partitionExpressions.last == number)
  }

  test("canonicalize streaming deduplication keys below the operator and keep the rows") {
    val watermark = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 1000L).build()
    val eventTime = AttributeReference("eventTime", TimestampType, metadata = watermark)()
    val events = LocalRelation(input.output :+ eventTime, isStreaming = true)
    val plans = Seq(
      Deduplicate(Seq(key, number), events),
      DeduplicateWithinWatermark(Seq(key, number), events))
    plans.foreach { plan =>
      val rewritten = rewrite(plan).asInstanceOf[Project]
      val (keys, child) = rewritten.child match {
        case d: Deduplicate => (d.keys, d.child)
        case d: DeduplicateWithinWatermark => (d.keys, d.child)
      }
      assertCanonicalKey(keys.head, child)
      assert(keys.last == number)
      // The operator still sees every original column, including the event time, and the
      // projection above it restores the original output.
      assert(child.output.take(events.output.length) == events.output)
      assert(rewritten.projectList == plan.output)
    }
  }

  test("leave batch deduplication to the Aggregate rule") {
    val plan = Deduplicate(Seq(key), input)
    assert(InsertVariantCanonicalizationInKeys(plan) eq plan)
  }

  test("leave window operators alone") {
    // A window sorts by its partition keys and Variant has no ordering, so windows are out of
    // scope. In particular the spec of a window expression may differ from the spec of its
    // operator, as CollapseWindow leaves it, and has to stay as it is.
    val whole = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
    val order = Seq(SortOrder(number, Ascending))
    val sum = Alias(WindowExpression(
      Sum(number).toAggregateExpression(), WindowSpecDefinition(Seq(payload), Nil, whole)), "s")()
    val rank = Alias(WindowExpression(Rank(Seq(number)), WindowSpecDefinition(Seq(payload), order,
      SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow))), "r")()
    val plan = Window(Seq(rank, sum), Seq(payload), order, input)

    assert(InsertVariantCanonicalizationInKeys(plan) eq plan)
  }

  test("leave operators without Variant keys unchanged") {
    val plans = Seq(
      RepartitionByExpression(Seq(number), input, None),
      RebalancePartitions(Seq(number), input),
      Deduplicate(Seq(number), stream),
      DeduplicateWithinWatermark(Seq(number), stream))
    plans.foreach { plan =>
      assert(InsertVariantCanonicalizationInKeys(plan) eq plan)
    }
  }

  test("leave every operator unchanged when the feature is disabled") {
    val plans = Seq(
      RepartitionByExpression(Seq(payload), input, Some(3)),
      RebalancePartitions(Seq(key), input),
      Deduplicate(Seq(key), stream),
      DeduplicateWithinWatermark(Seq(key), stream))
    withSQLConf(enabledKey -> "false") {
      plans.foreach { plan =>
        assert(InsertVariantCanonicalizationInKeys(plan) eq plan)
      }
    }
  }
}
