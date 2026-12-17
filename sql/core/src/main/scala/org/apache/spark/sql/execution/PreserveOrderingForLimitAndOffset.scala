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

import org.apache.spark.sql.catalyst.plans.physical.{MapIndexPartitioning, SinglePartition}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.exchange.{ORDERED_LIMIT, ShuffleExchangeExec}
import org.apache.spark.sql.execution.python.{EvalPythonExec, EvalPythonUDTFExec}
import org.apache.spark.sql.internal.SQLConf

/**
 * When LIMIT/OFFSET is the root node, Spark plans it as CollectLimitExec which preserves the data
 * ordering. However, when OFFSET/LIMIT is not the root node, Spark uses GlobalLimitExec which
 * shuffles all the data into one partition and then gets a slice of it. The shuffle reader of a
 * single-partition shuffle fetches its blocks in arrival order and can not preserve the data
 * ordering, which violates the requirement of LIMIT/OFFSET.
 *
 * This rule turns that shuffle into a map-index shuffle when the data below it is globally sorted
 * ([[MapIndexPartitioning]], origin [[ORDERED_LIMIT]]): map partition `i` is written whole to
 * reducer `i`, and the shuffle is read as one partition that concatenates the reducers in index
 * order, so the limit sees the sorted rows in order. No extra sort is needed, and no sort column
 * has to be carried through the operators between the sort and the limit.
 */
object PreserveOrderingForLimitAndOffset extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.getConf(SQLConf.ORDERING_AWARE_LIMIT_OFFSET)) return plan

    plan transform {
      // Does not match an AQE shuffle stage: only an exchange that is not yet a stage can still be
      // changed, and a stage made from a map-index shuffle is already read in order.
      case l @ GlobalLimitExec(_, s @ ShuffleExchangeExec(SinglePartition, child, _, _, _), _)
          if isGloballySorted(child) =>
        l.withNewChildren(Seq(s.copy(
          outputPartitioning = MapIndexPartitioning, shuffleOrigin = ORDERED_LIMIT)))
    }
  }

  // Note: this is not implementing a generalized notion of "global order preservation", but just
  // a best effort to catch the common query patterns that the data ordering should be preserved:
  // a global sort under operators that keep the rows of each partition in order.
  private def isGloballySorted(plan: SparkPlan): Boolean = plan match {
    case s: SortExec => s.global
    case _: LocalLimitExec | _: WholeStageCodegenExec | _: FilterExec | _: ProjectExec |
        _: EvalPythonExec =>
      isGloballySorted(plan.children.head)
    case _: GenerateExec | _: EvalPythonUDTFExec =>
      // A generator streams its input rows in order. The legacy flag restores the behavior of
      // Spark 4.0, which did not keep the order through a generator.
      !conf.getConf(SQLConf.LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_GENERATE) &&
        isGloballySorted(plan.children.head)
    case _ => false
  }
}
