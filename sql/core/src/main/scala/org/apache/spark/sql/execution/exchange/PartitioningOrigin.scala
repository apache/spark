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

package org.apache.spark.sql.execution.exchange

import org.apache.spark.sql.catalyst.plans.physical.{CoalescedHashPartitioning, HashPartitioning, Partitioning, PartitioningCollection}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.SparkPlan

/**
 * Records the hash layout and shuffle origin of a user repartition removed by EnsureRequirements.
 * The retained plan node carries this requirement as a tag, outside its canonical form, so a
 * physical rewrite can preserve it when rebuilding or replacing the node and validate it later.
 * Each node retains the outermost elided repartition; requirements at different nodes stay local.
 *
 * Validation accepts a matching hash layout or a matching member of a partitioning collection.
 * Coalesced layouts preserve the keys in order, and REPARTITION_BY_NUM also requires the explicit
 * output partition count. A node without an origin imposes no additional requirement.
 * Push-down validates these records on its proposals; recording them does not constrain other
 * adaptive rules automatically.
 */
private[execution] case class PartitioningOrigin(
    partitioning: HashPartitioning,
    shuffleOrigin: ShuffleOrigin)

private[execution] object PartitioningOrigin {
  private val ORIGIN = TreeNodeTag[PartitioningOrigin]("outputPartitioningOrigin")

  // Shuffle reads must respect elided repartitions even when union push-down is disabled.
  private val SHUFFLE_READ_ORIGIN = TreeNodeTag[PartitioningOrigin]("shuffleReadOrigin")

  def recordForShuffleReads(
      plan: SparkPlan,
      partitioning: HashPartitioning,
      shuffleOrigin: ShuffleOrigin): Unit = {
    plan.setTagValue(SHUFFLE_READ_ORIGIN, PartitioningOrigin(partitioning, shuffleOrigin))
  }

  // Roll back only the subtree whose layout was lost. Other branches of the same stage
  // can still use local or coalesced reads.
  def preserveForShuffleReads(original: SparkPlan, rewritten: SparkPlan): SparkPlan = {
    if ((original ne rewritten) &&
        !original.getTagValue(SHUFFLE_READ_ORIGIN).forall(matchesOrigin(rewritten, _))) {
      original
    } else {
      rewritten
    }
  }

  /**
   * Record the user layout that justified removing an exchange. EnsureRequirements visits
   * bottom-up, so an outer repartition replaces the origin already recorded at this node.
   */
  def record(
      plan: SparkPlan,
      partitioning: HashPartitioning,
      shuffleOrigin: ShuffleOrigin): Unit = {
    plan.setTagValue(ORIGIN, PartitioningOrigin(partitioning, shuffleOrigin))
  }

  def inherit(original: SparkPlan, rebuilt: SparkPlan): SparkPlan = {
    if (original ne rebuilt) {
      original.getTagValue(ORIGIN).foreach(rebuilt.setTagValue(ORIGIN, _))
    }
    rebuilt
  }

  /**
   * Whether `partitioning` is the hash layout `expected`, either directly or as a member of a
   * collection. `EnsureRequirements` records an origin under this condition and validation checks
   * it here, so recording and validation cannot drift.
   */
  def matchesHashLayout(partitioning: Partitioning, expected: HashPartitioning): Boolean =
    partitioning match {
      case hash: HashPartitioning => expected.semanticEquals(hash)
      case collection: PartitioningCollection =>
        collection.partitionings.exists(matchesHashLayout(_, expected))
      case _ => false
    }

  /**
   * Preserve the hash layout that justified elision. Coalesced layouts retain the same keys
   * in order without requiring the original reducer count; explicit output counts still hold.
   */
  def validateNode(plan: SparkPlan): Boolean = {
    plan.getTagValue(ORIGIN).forall(matchesOrigin(plan, _))
  }

  private def matchesOrigin(plan: SparkPlan, origin: PartitioningOrigin): Boolean = {
    PartitioningCollection.flatten(plan.outputPartitioning).exists {
      case hash: HashPartitioning => matchesHashLayout(hash, origin.partitioning)
      case hash: CoalescedHashPartitioning =>
        hash.expressions.length == origin.partitioning.expressions.length &&
          hash.expressions.zip(origin.partitioning.expressions).forall {
            case (actual, required) => actual.semanticEquals(required)
          } && (origin.shuffleOrigin != REPARTITION_BY_NUM ||
            hash.numPartitions == origin.partitioning.numPartitions)
      case _ => false
    }
  }
}
