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

import org.apache.spark.sql.catalyst.expressions.{Alias, Ascending, MonotonicallyIncreasingID,
  SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{Project, Sort}
import org.apache.spark.sql.catalyst.plans.physical.{PartitioningCollection, RangePartitioning,
  SinglePartition}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, ResultQueryStageExec,
  TableCacheQueryStageExec}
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
    case s: InMemoryTableScanExec if isCachedGlobalSort(s) => Some(withRowPosition(s))
    case s @ TableCacheQueryStageExec(_, scan: InMemoryTableScanExec) if isCachedGlobalSort(scan) =>
      Some(withRowPosition(s))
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
    case p if isGloballySorted(p) => Some(withRowPosition(p))
    case _ => None
  }

  /**
   * Whether the rows of a plan are in a total order when read partition by partition, without a
   * global [[SortExec]] in it: it is range partitioned over several partitions by an ordering, and
   * sorted within each partition by an ordering that starts with it. For example the scan of a
   * cached global sort, which keeps reporting the partitioning and ordering of the sort.
   */
  private def isGloballySorted(plan: SparkPlan): Boolean =
    PartitioningCollection.flatten(plan.outputPartitioning).exists {
      case RangePartitioning(ordering, numPartitions) =>
        numPartitions > 1 && SortOrder.orderingSatisfies(plan.outputOrdering, ordering)
      case _ => false
    }

  /**
   * Whether a scan reads a cached global sort, also one whose query drops the ordering columns,
   * such as `SELECT b FROM t ORDER BY a`. For an adaptive cached plan, check its current plan,
   * which has the exchanges also before the cache is built.
   */
  private def isCachedGlobalSort(scan: InMemoryTableScanExec): Boolean = {
    def readsGlobalSort(plan: SparkPlan): Boolean = plan match {
      case s: SortExec if s.global => true
      case p if isGloballySorted(p) => true
      // These keep the rows of each partition in order, and the partitions.
      case p @ (_: ProjectExec | _: FilterExec | _: WholeStageCodegenExec | _: InputAdapter |
          _: ColumnarToRowExec) => readsGlobalSort(p.children.head)
      case r: ResultQueryStageExec => readsGlobalSort(r.plan)
      case _ => false
    }
    readsGlobalSort(scan.relation.cachedPlan match {
      case adaptive: AdaptiveSparkPlanExec => adaptive.executedPlan
      case other => other
    })
  }

  /**
   * Adds to a globally sorted plan the position of each row in its total order, and returns the
   * ordering by it. Reading the plan partition by partition gives the total order, so the position
   * is the partition index and the row index in the partition, as `MonotonicallyIncreasingID`
   * computes it. Sorting by the ordering columns of the plan instead would need them in its output,
   * and could reorder the rows tied on the columns that are.
   */
  private def withRowPosition(plan: SparkPlan): (Seq[SortOrder], SparkPlan) = {
    val position = Alias(MonotonicallyIncreasingID(), "row_position")()
    (Seq(SortOrder(position.toAttribute, Ascending)), ProjectExec(plan.output :+ position, plan))
  }
}
