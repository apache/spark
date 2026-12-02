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

import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnresolvedGapFill}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.UNRESOLVED_GAP_FILL
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf

/**
 * Resolves [[UnresolvedGapFill]] with [[GapFillResolution]], into a Project over a Generate with
 * GapFillRows over a Window with GapFillNeighbors.
 *
 * When `spark.sql.gapFillRelationOperator.enabled` is off, it fails with
 * UNSUPPORTED_FEATURE.GAP_FILL without waiting for the child, so a missing table also gets that
 * error. When it is on, it waits until the child and
 * the clause expressions are resolved. If the child resolves only in a later batch, the final
 * analysis check rejects this node after it checks the child, so the child's own errors come
 * first.
 */
object ResolveGapFill extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsWithPruning(
      _.containsPattern(UNRESOLVED_GAP_FILL), ruleId) {
    case _: UnresolvedGapFill if !conf.getConf(SQLConf.GAP_FILL_ENABLED) =>
      throw QueryCompilationErrors.gapFillNotSupportedError()
    case g: UnresolvedGapFill if g.childrenResolved && g.expressions.forall(_.resolved) =>
      withPosition(g) {
        GapFillResolution.resolve(g)
      }
  }
}
