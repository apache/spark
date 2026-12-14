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

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{Project, Sort}
import org.apache.spark.sql.catalyst.plans.physical.{PartitioningCollection, RangePartitioning,
  SinglePartition}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.python.{EvalPythonExec, EvalPythonUDTFExec}
import org.apache.spark.sql.internal.SQLConf

/**
 * When LIMIT/OFFSET is the root node, Spark plans it as CollectLimitExec which preserves the data
 * ordering. However, when OFFSET/LIMIT is not the root node, Spark uses GlobalLimitExec which
 * shuffles all the data into one partition and then gets a slice of it. Unfortunately, the shuffle
 * reader fetches shuffle blocks in a random order and can not preserve the data ordering, which
 * violates the requirement of LIMIT/OFFSET.
 *
 * This rule inserts an extra local sort before LIMIT/OFFSET to preserve the data ordering.
 * TODO: add a order preserving mode in the shuffle reader.
 */
object InsertSortForLimitAndOffset extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.getConf(SQLConf.ORDERING_AWARE_LIMIT_OFFSET)) return plan

    plan transform {
      case l @ GlobalLimitExec(
          _,
          // Should not match AQE shuffle stage because we only target un-submitted stages which
          // we can still rewrite the query plan.
          s @ ShuffleExchangeExec(SinglePartition, child, _, _, _),
          _) if child.logicalLink.isDefined =>
        extractOrderingAndPropagateOrderingColumns(child) match {
          case Some((ordering, newChild)) =>
            val newShuffle = s.withNewChildren(Seq(newChild))
            val sorted = SortExec(ordering, global = false, child = newShuffle)
            // We must set the logical plan link to avoid losing the added SortExec and ProjectExec
            // during AQE re-optimization, where we turn physical plan back to logical plan.
            val logicalSort = Sort(ordering, global = false, child = s.child.logicalLink.get)
            sorted.setLogicalLink(logicalSort)
            val projected = if (sorted.output == s.output) {
              sorted
            } else {
              val p = ProjectExec(s.output, sorted)
              p.setLogicalLink(Project(s.output, logicalSort))
              p
            }
            l.withNewChildren(Seq(projected))
          case _ => l
        }
    }
  }

  // Note: this is not implementing a generalized notion of "global order preservation", but just
  // a best effort to catch the common query patterns that the data ordering should be preserved.
  private def extractOrderingAndPropagateOrderingColumns(
      plan: SparkPlan): Option[(Seq[SortOrder], SparkPlan)] = plan match {
    case p: SortExec if p.global => Some(p.sortOrder, p)
    case p @ GloballySorted(ordering) => Some(ordering, p)
    case s: InMemoryTableScanExec =>
      // The scan of a cached global sort. Make it read the ordering columns, which the sort after
      // the shuffle needs, also when the query does not select them.
      cachedGlobalOrdering(s).map { ordering =>
        val orderingCols = ordering.flatMap(_.references)
        if (orderingCols.forall(s.outputSet.contains)) {
          (ordering, s)
        } else {
          val newScan = s.copy(attributes = s.relation.output.filter(a =>
            s.outputSet.contains(a) || orderingCols.contains(a)))
          newScan.copyTagsFrom(s)
          // The scan no longer computes the projection it was planned from, but a subset of the
          // columns of the cache, so link it to the cache. AQE replaces the logical node a query
          // stage links to, and the new scan does not output what the projection outputs.
          newScan.setLogicalLink(s.relation)
          (ordering, newScan)
        }
      }
    case p: UnaryExecNode if
        p.isInstanceOf[LocalLimitExec] ||
          p.isInstanceOf[WholeStageCodegenExec] ||
          p.isInstanceOf[FilterExec] =>
      extractOrderingAndPropagateOrderingColumns(p.child) match {
        case Some((ordering, newChild)) => Some((ordering, p.withNewChildren(Seq(newChild))))
        case _ => None
      }
    case p: EvalPythonExec =>
      extractOrderingAndPropagateOrderingColumns(p.child) match {
        case Some((ordering, newChild)) =>
          // The evaluation passes through only the columns of its child that its parent uses, so
          // we must also pass through the ordering columns that it does not.
          val newEval = p.withNewChildren(Seq(newChild)).asInstanceOf[EvalPythonExec]
          val missingCols = ordering.flatMap(_.references).distinct
            .filterNot(newEval.outputSet.contains)
          if (missingCols.isEmpty) {
            Some((ordering, newEval))
          } else {
            val newEvalWithCols =
              newEval.withRequiredChildOutput(newEval.requiredChildOutput ++ missingCols)
            newEvalWithCols.copyTagsFrom(p)
            Some((ordering, newEvalWithCols))
          }
        case _ => None
      }
    case p: ProjectExec =>
      extractOrderingAndPropagateOrderingColumns(p.child) match {
        case Some((ordering, newChild)) =>
          val orderingCols = ordering.flatMap(_.references)
          if (orderingCols.forall(p.outputSet.contains)) {
            Some((ordering, p.withNewChildren(Seq(newChild))))
          } else {
            // In order to do the sort after shuffle, we must propagate the ordering columns in the
            // pre-shuffle ProjectExec.
            val missingCols = orderingCols.filterNot(p.outputSet.contains)
            val newProj = p.copy(projectList = p.projectList ++ missingCols, child = newChild)
            newProj.copyTagsFrom(p)
            Some((ordering, newProj))
          }
        case _ => None
      }
    case g: GenerateExec =>
      extractOrderingAndPropagateOrderingColumns(g.child) match {
        case Some((ordering, newChild)) =>
          if (conf.getConf(SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_GENERATE)) {
            None
          } else if (g.requiredChildOutput.isEmpty && g.generator.mayProduceRowsOnTerminate) {
            // A GenerateExec that passes no input column through runs the branch that emits
            // generator rows without pairing them with an input row. Widening requiredChildOutput
            // would move it onto the joined branch, which pairs each terminate() row with the last
            // input row; on an empty partition that row is null, so a generator whose
            // terminate() emits rows (a Hive UDTF) would throw a NullPointerException. Keep the
            // base plan for it.
            // TODO: preserve ordering for these too, which needs nullable pass-through columns on
            // GenerateExec's joined branch so terminate() rows survive an empty partition.
            None
          } else {
            // GenerateExec streams its input rows in order. Like ProjectExec, it must keep the
            // ordering columns in its output so that the sort after the shuffle can use them.
            val missingCols = ordering.flatMap(_.references).distinct
              .filterNot(g.outputSet.contains)
            val newGen = g.copy(
              requiredChildOutput = g.requiredChildOutput ++ missingCols, child = newChild)
            newGen.copyTagsFrom(g)
            Some((ordering, newGen))
          }
        case _ => None
      }
    case p: EvalPythonUDTFExec =>
      extractOrderingAndPropagateOrderingColumns(p.child) match {
        case Some((ordering, newChild)) =>
          if (conf.getConf(SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_GENERATE)) {
            None
          } else {
            // A Python UDTF in LATERAL position joins each result row with its input row in input
            // order. Like EvalPythonExec, it must keep the ordering columns in its output. Unlike
            // GenerateExec it always joins through the same branch, so widening it is safe.
            val missingCols = ordering.flatMap(_.references).distinct
              .filterNot(p.outputSet.contains)
            val newEval = p.withNewChildren(Seq(newChild)).asInstanceOf[EvalPythonUDTFExec]
              .withRequiredChildOutput(p.requiredChildOutput ++ missingCols)
            newEval.copyTagsFrom(p)
            Some((ordering, newEval))
          }
        case _ => None
      }
    case _ => None
  }

  /**
   * Matches a plan that is globally sorted without a global [[SortExec]] in it, such as the scan
   * of a cached global sort: it is range partitioned over several partitions by an ordering, and
   * sorted within each partition by the same ordering. The ordering columns must be in its output
   * and deterministic, as the sort after the shuffle evaluates them again.
   */
  private object GloballySorted {
    def unapply(plan: SparkPlan): Option[Seq[SortOrder]] =
      PartitioningCollection.flatten(plan.outputPartitioning).collectFirst {
        case RangePartitioning(ordering, numPartitions) if numPartitions > 1 &&
            ordering.forall(o => o.deterministic && o.references.subsetOf(plan.outputSet)) &&
            SortOrder.orderingSatisfies(plan.outputOrdering, ordering) =>
          ordering
      }
  }

  /**
   * The ordering of a cached global sort, over the columns of the cache. For an adaptive cached
   * plan, the scan of the cache reports its ordering only once the cache is built, so take it from
   * the current plan of the cache, which has the exchanges already before it is built.
   */
  private def cachedGlobalOrdering(scan: InMemoryTableScanExec): Option[Seq[SortOrder]] = {
    val cachedPlan = scan.relation.cachedPlan match {
      case adaptive: AdaptiveSparkPlanExec => adaptive.executedPlan
      case other => other
    }
    val attrMap = AttributeMap(cachedPlan.output.zip(scan.relation.output))
    GloballySorted.unapply(cachedPlan).map(_.map(_.transform {
      case a: Attribute => attrMap.getOrElse(a, a)
    }.asInstanceOf[SortOrder]))
  }
}
