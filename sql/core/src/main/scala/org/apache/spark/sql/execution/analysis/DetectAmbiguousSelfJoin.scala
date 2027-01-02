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

package org.apache.spark.sql.execution.analysis

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, Cast, Equality, Expression, ExprId}
import org.apache.spark.sql.catalyst.plans.logical.{AsOfJoin, Join, LateralJoin, LogicalPlan, NearestByJoin}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.MetadataBuilder

/**
 * Detects ambiguous self-joins, so that we can fail the query instead of returning confusing
 * results.
 *
 * Dataset column reference is simply an [[AttributeReference]] that is returned by `Dataset#col`.
 * Most of time we don't need to do anything special, as [[AttributeReference]] can point to
 * the column precisely. However, in case of self-join, the analyzer generates
 * [[AttributeReference]] with new expr IDs for the right side plan of the join. If the Dataset
 * column reference points to a column in the right side plan of a self-join, users will get
 * unexpected result because the column reference can't match the newly generated
 * [[AttributeReference]].
 *
 * Note that, this rule removes all the Dataset id related metadata from `AttributeReference`, so
 * that they don't exist after analyzer.
 */
object DetectAmbiguousSelfJoin extends Rule[LogicalPlan] {

  // Dataset column reference is an `AttributeReference` with 2 special metadata.
  private def isColumnReference(a: AttributeReference): Boolean = {
    a.metadata.contains(Dataset.DATASET_ID_KEY) && a.metadata.contains(Dataset.COL_POS_KEY)
  }

  private case class ColumnReference(datasetId: Long, colPos: Int, exprId: ExprId)

  private def toColumnReference(a: AttributeReference): ColumnReference = {
    ColumnReference(
      a.metadata.getLong(Dataset.DATASET_ID_KEY),
      a.metadata.getLong(Dataset.COL_POS_KEY).toInt,
      a.exprId)
  }

  object LogicalPlanWithDatasetId {
    def unapply(p: LogicalPlan): Option[(LogicalPlan, mutable.HashSet[Long])] = {
      p.getTagValue(Dataset.DATASET_ID_TAG).map(ids => p -> ids)
    }
  }

  object AttrWithCast {
    @scala.annotation.tailrec
    def unapply(expr: Expression): Option[AttributeReference] = expr match {
      case Cast(child, _, _, _) => unapply(child)
      case a: AttributeReference => Some(a)
      case _ => None
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.getConf(SQLConf.FAIL_AMBIGUOUS_SELF_JOIN_ENABLED)) return plan

    val ambiguousAttrs = findAmbiguousAttrs(plan)
    if (ambiguousAttrs.nonEmpty) {
      throw QueryCompilationErrors.ambiguousAttributesInSelfJoinError(ambiguousAttrs)
    }
    stripColumnReferenceMetadataInPlan(plan)
  }

  /** Returns the Dataset column references in `plan` that are ambiguous, one for each column. */
  private def findAmbiguousAttrs(plan: LogicalPlan): Seq[AttributeReference] = {
    if (!plan.exists(_.isInstanceOf[Join])) return Nil

    val transformation = lastTransformation(plan)
    val colRefAttrs = transformation.colRefAttrs
    val colRefs = colRefAttrs.map(toColumnReference).distinct
    val dsIdSet = colRefs.map(_.datasetId).toSet

    val ambiguousColRefs = plan.collect {
      case LogicalPlanWithDatasetId(p, ids) if dsIdSet.intersect(ids).nonEmpty =>
        colRefs.filter { ref =>
          ids.contains(ref.datasetId) && isRegenerated(ref, p, transformation.inputAttrs)
        }
    }.flatten.toSet

    def isAmbiguous(a: AttributeReference): Boolean =
      isColumnReference(a) && ambiguousColRefs.contains(toColumnReference(a))

    plan match {
      case Join(
          LogicalPlanWithDatasetId(_, leftId),
          LogicalPlanWithDatasetId(_, rightId),
          _, condition, _) =>
        // If we are dealing with root join node, we need to take care of SPARK-6231:
        //  1. We can de-ambiguous `df("col") === df("col")` in the join condition.
        //  2. There is no ambiguity in direct self join like
        //     `df.join(df, df("col") === 1)`, because it doesn't matter which side the
        //     column comes from.
        def getAmbiguousAttrs(expr: Expression): Seq[AttributeReference] = expr match {
          case Equality(AttrWithCast(a), AttrWithCast(b)) if a.sameRef(b) =>
            Nil
          case Equality(AttrWithCast(a), b) if leftId == rightId && b.foldable =>
            Nil
          case Equality(a, AttrWithCast(b)) if leftId == rightId && a.foldable =>
            Nil
          case a: AttributeReference => if (isAmbiguous(a)) Seq(a) else Nil
          case _ => expr.children.flatMap(getAmbiguousAttrs)
        }
        condition.toSeq.flatMap(getAmbiguousAttrs)

      case _ => colRefAttrs.filter(isAmbiguous).distinctBy(toColumnReference)
    }
  }

  /**
   * Returns true if the column that `ref` stands for has another expression ID in `datasetPlan`,
   * which is a plan of its Dataset, and is one of `inputAttrs`.
   */
  private def isRegenerated(
      ref: ColumnReference,
      datasetPlan: LogicalPlan,
      inputAttrs: AttributeSet): Boolean = {
    if (ref.colPos < 0 || ref.colPos >= datasetPlan.output.length) {
      throw SparkException.internalError(
        "Hit an invalid Dataset column reference: " +
        s"$ref. Please open a JIRA ticket to report it.")
    }
    // When self-join happens, the analyzer asks the right side plan to generate
    // attributes with new exprIds. If a plan of a Dataset outputs an attribute which
    // is referred by a column reference, and this attribute has different exprId than
    // the attribute of column reference, then the column reference is ambiguous, as it
    // refers to a column that gets regenerated by self-join.
    val actualAttr = datasetPlan.output(ref.colPos).asInstanceOf[AttributeReference]
    // We should only count ambiguous column references if the attribute is available as
    // the input attributes of the new nodes. For example:
    //   Join(b#1 = 3)
    //     TableScan(t, [a#0, b#1])
    //     Project(a#2)
    //       TableScan(t, [a#2, b#3])
    // This query is a self-join. The column 'b' in the join condition is not ambiguous,
    // as it can't come from the right side, which only has column 'a'.
    actualAttr.exprId != ref.exprId && inputAttrs.contains(actualAttr)
  }

  private def hasDatasetId(plan: LogicalPlan): Boolean =
    plan.getTagValue(Dataset.DATASET_ID_TAG).isDefined

  /**
   * The nodes that the last Dataset transformation, like `Dataset#select`, has added to the plan,
   * starting with the root node, and the plans of the Datasets below them.
   *
   * We always remove the special metadata from `AttributeReference` at the end of this rule, so
   * Dataset column reference only exists in `newNodes`.
   */
  private case class Transformation(newNodes: Seq[LogicalPlan], inputs: Seq[LogicalPlan]) {
    lazy val inputAttrs: AttributeSet = AttributeSet(inputs.flatMap(_.output))

    def colRefAttrs: Seq[AttributeReference] = {
      // The analyzer can copy the metadata of a column reference to an attribute that it creates,
      // such as the grouping attributes of `Expand`. That is not a reference to a Dataset column.
      val createdAttrs = AttributeSet(
        newNodes.filter(_.resolved).flatMap(n => n.outputSet -- n.inputSet -- n.references))
      newNodes.flatMap { node =>
        node.expressions.flatMap(_.collect {
          case a: AttributeReference if isColumnReference(a) && !createdAttrs.contains(a) => a
        }).filter { a =>
          // A metadata column is not in the output of its Dataset and has no position, so we
          // cannot check it. Only the root node reports it as invalid, in `isRegenerated`.
          (node eq newNodes.head) || toColumnReference(a).colPos >= 0
        }
      }
    }
  }

  /**
   * The transformation can add more than the root node, as the analyzer moves window functions,
   * generators and pivots to nodes of their own below the root.
   */
  private def lastTransformation(plan: LogicalPlan): Transformation = {
    val (inputs, newChildren) = plan.children.partition(c => hasDatasetId(c) || c.children.isEmpty)
    val below = newChildren.map(lastTransformation)
    Transformation(plan +: below.flatMap(_.newNodes), inputs ++ below.flatMap(_.inputs))
  }

  /**
   * Returns the output column of `plan` that the Dataset column reference `a` stands for, or None
   * if `plan` does not output that column any more. Returns `a` itself if `plan` cannot tell: `a`
   * is not a reference to an output column of a Dataset, or `plan` does not contain that Dataset,
   * or `plan` is not analyzed yet because it refers to an outer query.
   *
   * The expression ID of `a` is not enough to find the column. In `df.join(df2).drop(df2("id"))`,
   * where `df2` is made from `df`, the analyzer gives new IDs to the columns of `df2`, and the old
   * ID of `df2("id")` is that of the column of `df`.
   *
   * @throws org.apache.spark.sql.AnalysisException if several columns match, none has the
   *                                                expression ID of `a`, and `plan` outputs one.
   */
  private[sql] def resolveColumnReference(
      a: AttributeReference,
      plan: LogicalPlan): Option[Attribute] = {
    // The position is -1 for a column that is not in the output, such as a metadata column.
    if (!plan.resolved || !isColumnReference(a) || toColumnReference(a).colPos < 0) return Some(a)

    val ref = toColumnReference(a)
    val found = findColumns(ref, plan)
    val columns = found.flatten
    // A column that `plan` does not output any more still counts as a match. Otherwise, dropping a
    // column twice would drop another one.
    columns match {
      case _ if found.isEmpty => Some(a)
      // For example `df.join(df).drop(df("id"))`, which refers to the left side.
      case _ if columns.exists(_.exprId == a.exprId) => Some(a)
      case Seq(column) => Some(column).filter(plan.outputSet.contains)
      case _ if !columns.exists(plan.outputSet.contains) => None
      case _ => throw QueryCompilationErrors.ambiguousAttributesInSelfJoinError(Seq(a))
    }
  }

  /**
   * Returns the column that `ref` stands for in each node of `plan` that is the plan of its
   * Dataset, or None for a node below an input that has no column in the output, such as the right
   * side of a semi join. If an input that `plan` outputs is that Dataset, the other inputs are left
   * out, as they can only be made from it.
   */
  private def findColumns(ref: ColumnReference, plan: LogicalPlan): Seq[Option[Attribute]] = {
    def isDataset(p: LogicalPlan): Boolean =
      p.getTagValue(Dataset.DATASET_ID_TAG).exists(_.contains(ref.datasetId))

    def joinSides(p: LogicalPlan): Seq[LogicalPlan] = p match {
      case _: Join | _: AsOfJoin | _: NearestByJoin => p.children
      // The right side is a subquery and not a child.
      case j: LateralJoin => Seq(j.left, j.right.plan)
      case _ => Nil
    }

    // The sides of `p` and of the joins directly below it, such as 3 for `a.join(b).join(c)`.
    def joinInputs(p: LogicalPlan): Seq[LogicalPlan] = joinSides(p) match {
      case sides if sides.nonEmpty && !isDataset(p) => sides.flatMap(joinInputs)
      case _ => Seq(p)
    }

    // False for the right side of a semi join, and for all but the first input of a union.
    def isOutput(input: LogicalPlan): Boolean = input.outputSet.exists(plan.outputSet.contains)

    if (isDataset(plan)) {
      Seq(plan.output.lift(ref.colPos))
    } else {
      val inputs = if (joinSides(plan).nonEmpty) {
        joinInputs(plan)
      } else if (plan.children.length > 1) {
        plan.children.filter(isOutput)
      } else {
        plan.children
      }
      val exact = inputs.filter(p => isDataset(p) && isOutput(p))
      (if (exact.nonEmpty) exact else inputs).flatMap { input =>
        val columns = findColumns(ref, input)
        if (isOutput(input)) columns else columns.map(_ => None)
      }
    }
  }

  private def stripColumnReferenceMetadataInPlan(plan: LogicalPlan): LogicalPlan = {
    val newPlan = plan.mapChildren { child =>
      if (hasDatasetId(child)) child else stripColumnReferenceMetadataInPlan(child)
    }
    newPlan.transformExpressions {
      case a: AttributeReference if isColumnReference(a) =>
        // Remove the special metadata from this `AttributeReference`, as the detection is done.
        stripColumnReferenceMetadata(a)
    }
  }

  private[sql] def stripColumnReferenceMetadata(a: AttributeReference): AttributeReference = {
    val metadataWithoutId = new MetadataBuilder()
      .withMetadata(a.metadata)
      .remove(Dataset.DATASET_ID_KEY)
      .remove(Dataset.COL_POS_KEY)
      .build()
    a.withMetadata(metadataWithoutId)
  }
}
