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
package org.apache.spark.sql.execution

import org.apache.spark.sql.catalyst.expressions.{AttributeSet, Expression, ExpressionSet}
import org.apache.spark.sql.catalyst.plans.{AliasAwareOutputExpression, AliasAwareQueryOutputOrdering}
import org.apache.spark.sql.catalyst.plans.physical.{KeyedPartitioning, Partitioning, PartitioningCollection, UnknownPartitioning}
import org.apache.spark.sql.catalyst.trees.MultiTransform
import org.apache.spark.sql.internal.SQLConf

/**
 * Reads the alias candidate limit from the preparation's [[PreparationConfSnapshot]], so that a
 * copy rebuilt after the conf changed, such as one AQE makes when it creates query stages, projects
 * the same partitioning and ordering as the node its parents were planned against.
 */
trait AliasAwareExecNode extends PreparationConfAware with AliasAwareOutputExpression {
  override protected lazy val aliasCandidateLimit: Int =
    preparationConf.map(_.aliasCandidateLimit)
      .getOrElse(conf.getConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT))
}

/**
 * A trait that handles aliases in the `outputExpressions` to produce `outputPartitioning` that
 * satisfies distribution requirements.
 */
trait PartitioningPreservingUnaryExecNode extends UnaryExecNode
  with AliasAwareExecNode {
  // A `lazy val` because the planner asks a node for its partitioning many times, and this body
  // projects every partitioning expression through the output aliases, and for a
  // `KeyedPartitioning` child also builds an `ExpressionSet` per key position and cross-products
  // the per-position alternatives. Read no live config here, or memoizing would freeze it.
  @transient final override lazy val outputPartitioning: Partitioning = {
    val childPartitioning = child.outputPartitioning
    val (keyedPartitionings, otherPartitionings) =
      PartitioningCollection.flatten(childPartitioning)
        .partition(_.isInstanceOf[KeyedPartitioning])

    val (aliasKPs, constantKPs) =
      projectKeyedPartitionings(keyedPartitionings.map(_.asInstanceOf[KeyedPartitioning]))
    val (aliasOthers, constantOthers) = projectOtherPartitionings(otherPartitionings)

    // Materialize into a strict collection. The projected partitionings are lazy `LazyList`s
    // (needed so `take` can short-circuit); storing an unforced `LazyList` in the returned
    // `PartitioningCollection` lets each plan node re-wrap the child's lazy list, and across a
    // deep projection chain that nesting overflows the stack when the partitioning is later
    // serialized or deeply traversed. Emit all alias spellings across both keyed and non-keyed
    // partitionings before any constant spelling so later members are not crowded out.
    (aliasKPs #::: aliasOthers #::: constantKPs #::: constantOthers)
      .take(aliasCandidateLimit).toList match {
      case Seq() => UnknownPartitioning(childPartitioning.numPartitions)
      case Seq(p) => p
      case ps => PartitioningCollection.fromPartitionings(ps)
    }
  }

  /**
   * Projects non-[[KeyedPartitioning]] partitionings through the current node's output expressions.
   *
   * With aliases, each partitioning expression is substituted with all possible alias combinations
   * first, followed by constant-preserving spellings for expressions that keep a foldable leaf;
   * without aliases, partitionings whose expressions reference attributes outside the output are
   * dropped.
   */
  private def projectOtherPartitionings(
      partitionings: Seq[Partitioning]): (LazyList[Partitioning], LazyList[Partitioning]) = {
    if (hasAlias) {
      val projected = partitionings.to(LazyList).map {
        case e: Expression =>
          // We need unique partitionings but if the input partitioning is
          // `HashPartitioning(Seq(id + id))` and we have `id -> a` and `id -> b` aliases then after
          // the projection we have 4 partitionings:
          // `HashPartitioning(Seq(a + a))`, `HashPartitioning(Seq(a + b))`,
          // `HashPartitioning(Seq(b + a))`, `HashPartitioning(Seq(b + b))`, but
          // `HashPartitioning(Seq(a + b))` is the same as `HashPartitioning(Seq(b + a))`.
          projectExpressions(Seq(e))
        case o => (LazyList(o), LazyList.empty)
      }
      (projected.flatMap(_._1).asInstanceOf[LazyList[Partitioning]],
        projected.flatMap(_._2).asInstanceOf[LazyList[Partitioning]])
    } else {
      // Filter valid partitionings (only reference output attributes of the current plan node)
      val outputSet = AttributeSet(outputExpressions.map(_.toAttribute))
      val valid = partitionings.to(LazyList).filter {
        case e: Expression => e.references.subsetOf(outputSet)
        case _ => true
      }
      (valid, LazyList.empty)
    }
  }

  /**
   * Projects all input [[KeyedPartitioning]]s through the current node's output expressions.
   *
   * For each expression position (0..N-1), collects the unique expressions at that position across
   * all input KPs, projects each through the output aliases, and unions the alternatives.
   * Positions with at least one alternative are projectable; their count determines the maximum
   * achievable granularity. Positions that cannot be expressed in the output are dropped.
   *
   * The resulting [[KeyedPartitioning]]s are returned as `(aliasKPs, constantKPs)`. All share the
   * same `KeyLayout` object (projected to the same subset of positions), preserving the invariant
   * required by [[PartitioningCollection]].
   */
  private def projectKeyedPartitionings(
      kps: Seq[KeyedPartitioning]): (LazyList[KeyedPartitioning], LazyList[KeyedPartitioning]) = {
    if (kps.isEmpty) return (LazyList.empty, LazyList.empty)
    // All input KPs have matching arity by the [[PartitioningCollection]] invariant (the only
    // producer of multi-KP inputs here).
    val numPositions = kps.head.expressions.length

    val (alternativesPerPosition, constantAlternatives) =
      if (hasAlias) {
        // For each position, gather unique expressions across all KPs (ExpressionSet deduplicates
        // semantically equal expressions, e.g. the same join-key column shared by both KP sides)
        // and project each through the output aliases.
        val projectedPerPos = (0 until numPositions).map { i =>
          val exprs = ExpressionSet(kps.map(_.expressions(i))).to(LazyList)
          (exprs, projectExpressions(exprs))
        }
        val aliasAlts = projectedPerPos.map(_._2._1)
        val constAlts = if (hasFoldableAlias) {
          projectedPerPos.map { case (exprsAtPos, (_, constants)) =>
            if (constants.isEmpty) {
              LazyList.empty
            } else {
              constants #::: projectExpressions(exprsAtPos.filterNot(keepsFoldable))._1
            }
          }
        } else {
          IndexedSeq.empty
        }
        (aliasAlts, constAlts)
      } else {
        // No aliases: filter out non-projectable expressions first, then deduplicate.
        val outputSet = AttributeSet(outputExpressions.map(_.toAttribute))
        val validAlts = (0 until numPositions).map { i =>
          ExpressionSet(kps.collect {
            case kp if kp.expressions(i).references.subsetOf(outputSet) => kp.expressions(i)
          }).to(LazyList)
        }
        (validAlts, IndexedSeq.empty)
      }

    // Non-empty positions define the maximum achievable granularity.
    val projectablePositions =
      (0 until numPositions).filter(i => alternativesPerPosition(i).nonEmpty)

    if (projectablePositions.isEmpty) return (LazyList.empty, LazyList.empty)

    // Dropping a key position coarsens the declared set, which an unknown-keyed claim cannot
    // survive. The members share one layout, so the head answers for the marker.
    if (projectablePositions.length < numPositions && kps.head.mayContainUnknownPartitionKeys) {
      return (LazyList.empty, LazyList.empty)
    }

    // All input KPs share one layout by invariant, so the first one projects it for every
    // combination below. Only the expressions differ, and the marker rides the copies unchanged:
    // the guard above turned away the one shape that could not, a narrowing projection of a marked
    // collection.
    val projected = kps.head.project(projectablePositions)

    // Cross-product the per-position alternatives to produce all concrete KPs. Keep master's
    // alias-projected combinations first. In the constant pass, positions with matched foldable
    // leaves emit their constant spellings before non-foldable alternatives from other members,
    // and only combinations keeping at least one foldable leaf are kept so the two passes stay
    // disjoint.
    val aliasSpelling = projectablePositions.map(alternativesPerPosition)
    val aliasKPs = MultiTransform.generateCartesianProduct(aliasSpelling.map(a => () => a))
      .map(projectedExprs => projected.copy(expressions = projectedExprs))
    val constantKPs = if (constantAlternatives.nonEmpty) {
      val activeConstants = projectablePositions.map(constantAlternatives)
      if (activeConstants.exists(_.nonEmpty)) {
        val constantInputs = aliasSpelling.zip(activeConstants).map {
          case (alias, constant) => if (constant.isEmpty) alias else constant
        }
        MultiTransform.generateCartesianProduct(constantInputs.map(a => () => a))
          .filter(_.exists(keepsFoldable))
          .map(projectedExprs => projected.copy(expressions = projectedExprs))
      } else {
        LazyList.empty
      }
    } else {
      LazyList.empty
    }
    (aliasKPs, constantKPs)
  }
}

trait OrderPreservingUnaryExecNode
  extends UnaryExecNode with AliasAwareQueryOutputOrdering[SparkPlan] with AliasAwareExecNode
