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

package org.apache.spark.sql.catalyst.analysis.resolver

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{
  BinaryExpression,
  Expression,
  QuaternaryExpression,
  TernaryExpression,
  UnaryExpression
}
import org.apache.spark.sql.catalyst.trees.TreePattern.DATASET_COLUMN_REFERENCE

trait ResolvesExpressionChildren {
  import ResolvesExpressionChildren.withNewChildrenKeepingRuntimeMetadata

  /**
   * Resolves [[UnaryExpression]] children and returns its copy with children resolved.
   */
  protected def withResolvedChildren(
      unresolvedExpression: UnaryExpression,
      resolveChild: Expression => Expression): Expression = {
    val newChildren = Seq(resolveChild(unresolvedExpression.child))
    withNewChildrenKeepingRuntimeMetadata(unresolvedExpression, newChildren)
  }

  /**
   * Resolves [[BinaryExpression]] children and returns its copy with children resolved.
   */
  protected def withResolvedChildren(
      unresolvedExpression: BinaryExpression,
      resolveChild: Expression => Expression): Expression = {
    val newChildren =
      Seq(resolveChild(unresolvedExpression.left), resolveChild(unresolvedExpression.right))
    withNewChildrenKeepingRuntimeMetadata(unresolvedExpression, newChildren)
  }

  /**
   * Resolves [[TernaryExpression]] children and returns its copy with children resolved.
   */
  protected def withResolvedChildren(
      unresolvedExpression: TernaryExpression,
      resolveChild: Expression => Expression): Expression = {
    val newChildren = Seq(
      resolveChild(unresolvedExpression.first),
      resolveChild(unresolvedExpression.second),
      resolveChild(unresolvedExpression.third)
    )
    withNewChildrenKeepingRuntimeMetadata(unresolvedExpression, newChildren)
  }

  /**
   * Resolves [[QuaternaryExpression]] children and returns its copy with children resolved.
   */
  protected def withResolvedChildren(
      unresolvedExpression: QuaternaryExpression,
      resolveChild: Expression => Expression): Expression = {
    val newChildren = Seq(
      resolveChild(unresolvedExpression.first),
      resolveChild(unresolvedExpression.second),
      resolveChild(unresolvedExpression.third),
      resolveChild(unresolvedExpression.fourth)
    )
    withNewChildrenKeepingRuntimeMetadata(unresolvedExpression, newChildren)
  }

  /**
   * Resolves generic [[Expression]] children and returns its copy with children resolved.
   *
   * We avoid extra method calls here, because `resolveChild` usually recurses deeply into
   * resolution, and expression trees may be quite deep.
   */
  protected def withResolvedChildren(
      unresolvedExpression: Expression,
      resolveChild: Expression => Expression): Expression = unresolvedExpression match {
    case unaryExpression: UnaryExpression =>
      withResolvedChildren(unaryExpression, resolveChild)
    case binaryExpression: BinaryExpression =>
      withResolvedChildren(binaryExpression, resolveChild)
    case ternaryExpression: TernaryExpression =>
      withResolvedChildren(ternaryExpression, resolveChild)
    case quaternaryExpression: QuaternaryExpression =>
      withResolvedChildren(quaternaryExpression, resolveChild)
    case _ =>
      val newChildren = new mutable.ArrayBuffer[Expression](unresolvedExpression.children.size)

      val childrenIterator = unresolvedExpression.children.iterator
      while (childrenIterator.hasNext) {
        newChildren += resolveChild(childrenIterator.next())
      }

      withNewChildrenKeepingRuntimeMetadata(unresolvedExpression, newChildren.toSeq)
  }
}

object ResolvesExpressionChildren {

  /**
   * Replaces the children of `expression`. A resolved child can differ from the original only in
   * runtime metadata that equality ignores, like the CHAR read policy of a Dataset Column rebound
   * to its union input, so such children are compared by reference. Others use
   * `withNewChildren`, which keeps `expression` when its new children are equal.
   */
  def withNewChildrenKeepingRuntimeMetadata(
      expression: Expression,
      newChildren: Seq[Expression]): Expression = {
    if (expression.containsPattern(DATASET_COLUMN_REFERENCE)) {
      val newChildrenIterator = newChildren.iterator
      expression.mapChildrenWithReferenceEquality(_ => newChildrenIterator.next())
    } else {
      expression.withNewChildren(newChildren)
    }
  }
}
