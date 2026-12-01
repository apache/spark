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

import org.apache.spark.sql.catalyst.expressions.{Alias, WindowExpression}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.WINDOW_EXPRESSION
import org.apache.spark.sql.catalyst.util.AUTO_GENERATED_ALIAS
import org.apache.spark.sql.types.MetadataBuilder

/**
 * Checks and resolves the calls of the INTERPOLATE window functions with
 * [[InterpolateResolution]]. It runs after ResolveWindowFrame, which rejects a window frame on
 * these functions and leaves their frame unspecified.
 */
object ResolveInterpolateFunctions extends Rule[LogicalPlan] {
  import InterpolateResolution.{canResolve, columnName, resolve}

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsWithPruning(
      _.containsPattern(WINDOW_EXPRESSION), ruleId) {
    case operator =>
      // The window reads the input of the operator that holds the call.
      val streaming = operator.children.exists(_.isStreaming)
      operator.transformExpressionsWithPruning(_.containsPattern(WINDOW_EXPRESSION)) {
        // Name the column after the call, without the frame that the analyzer adds. Like
        // ResolveAliases, mark a name that the query did not give, so that a permanent view needs
        // an explicit alias.
        case UnresolvedAlias(w: WindowExpression, aliasFunc) if canResolve(w) =>
          val metadata = if (aliasFunc.isEmpty) {
            Some(new MetadataBuilder().putString(AUTO_GENERATED_ALIAS, "true").build())
          } else {
            None
          }
          Alias(resolve(w, streaming), columnName(w))(explicitMetadata = metadata)
        case w: WindowExpression if canResolve(w) =>
          resolve(w, streaming)
      }
  }
}
