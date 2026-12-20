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

package org.apache.spark.sql.internal.connector

import org.apache.spark.sql.catalyst.expressions.{Expression, NoThrow, Predicate, TaggingExpression}
import org.apache.spark.sql.catalyst.trees.TreePattern.{INFERRED_FILTER, TreePattern}

/**
 * A source-guaranteed predicate implied by the conjunction of `originalFilters`.
 *
 * Each instance records one sufficient set of originals. Instances with the same child and
 * different originals describe independent implications; either set is sufficient on its own.
 * A conjunctive child is equivalent to one instance per conjunct with the same originals.
 *
 * The predicate participates in ordinary expression rewrites. The originals are provenance
 * metadata for statistics estimation. Removal from executable predicates is best effort;
 * propagated instances may still be evaluated by Spark.
 */
case class InferredFilter(child: Expression, originalFilters: Seq[Expression])
  extends TaggingExpression with Predicate with NoThrow {

  override def foldable: Boolean = false

  override protected def stringArgs: Iterator[Any] = Iterator(child)

  override val nodePatterns: Seq[TreePattern] = Seq(INFERRED_FILTER)

  // Provenance does not change the predicate's result and can refer to pruned input columns.
  override lazy val canonicalized: Expression =
    copy(child = child.canonicalized, originalFilters = Nil)

  override protected def withNewChildInternal(newChild: Expression): InferredFilter =
    copy(child = newChild)
}
