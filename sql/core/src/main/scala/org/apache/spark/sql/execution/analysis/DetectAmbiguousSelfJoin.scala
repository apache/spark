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
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, AttributeSet, Cast, Equality, Expression, ExprId, HigherOrderFunction, StructFieldsOperation, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan, PlanHelper}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, MetadataBuilder, StructType}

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
 *
 * When `spark.sql.analyzer.rebindRenewedSelfJoinColumnReferences` is true, a root join that would
 * fail can be accepted only if every ambiguous reference in its condition is a right-side Dataset
 * column that `DeduplicateRelations` left bound to the left side, and rebinding those
 * references, without making any of them nullable, removes every ambiguous reference and leaves
 * the join resolved. `rebindRenewedRightSideReferences` lists the other requirements. Plans that
 * do not fail are never changed.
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
    if (ambiguousAttrs.isEmpty) return stripColumnReferenceMetadataInPlan(plan)

    // `DeduplicateRelations` keeps a right-side reference bound to the left side when its old
    // expr ID still exists there. Restore the right-side binding only if that removes every
    // ambiguous reference; otherwise fail with the original ambiguous references. Rebound
    // references carry no Dataset metadata, so this rechecks the references that are not rebound.
    val repaired = if (conf.getConf(SQLConf.REBIND_RENEWED_SELF_JOIN_COLUMN_REFERENCES)) {
      rebindRenewedRightSideReferences(plan, ambiguousAttrs).filter { rebound =>
        val remaining = findAmbiguousAttrs(rebound)
        logDebug(s"Ambiguous self-join references ${ambiguousAttrs.mkString(", ")} were " +
          (if (remaining.isEmpty) "rebound to the right side" else {
            s"not rebound: ${remaining.mkString(", ")} would stay ambiguous"
          }))
        remaining.isEmpty
      }
    } else {
      None
    }
    repaired match {
      case Some(rebound) => stripColumnReferenceMetadataInPlan(rebound)
      case None => throw QueryCompilationErrors.ambiguousAttributesInSelfJoinError(ambiguousAttrs)
    }
  }

  private def findAmbiguousAttrs(plan: LogicalPlan): Seq[AttributeReference] = {
    // We always remove the special metadata from `AttributeReference` at the end of this rule, so
    // Dataset column reference only exists in the root node via Dataset transformations like
    // `Dataset#select`.
    if (!plan.exists(_.isInstanceOf[Join])) return Nil

    val colRefAttrs = plan.expressions.flatMap(_.collect {
      case a: AttributeReference if isColumnReference(a) => a
    })

    if (colRefAttrs.isEmpty) {
      Nil
    } else {
      val colRefs = colRefAttrs.map(toColumnReference).distinct
      val ambiguousColRefs = mutable.HashSet.empty[ColumnReference]
      val dsIdSet = colRefs.map(_.datasetId).toSet
      val inputAttrs = AttributeSet(plan.children.flatMap(_.output))

      plan.foreach {
        case LogicalPlanWithDatasetId(p, ids) if dsIdSet.intersect(ids).nonEmpty =>
          colRefs.foreach { ref =>
            if (ids.contains(ref.datasetId)) {
              if (ref.colPos < 0 || ref.colPos >= p.output.length) {
                throw SparkException.internalError(
                  "Hit an invalid Dataset column reference: " +
                  s"$ref. Please open a JIRA ticket to report it.")
              } else {
                // When self-join happens, the analyzer asks the right side plan to generate
                // attributes with new exprIds. If a plan of a Dataset outputs an attribute which
                // is referred by a column reference, and this attribute has different exprId than
                // the attribute of column reference, then the column reference is ambiguous, as it
                // refers to a column that gets regenerated by self-join.
                val actualAttr = p.output(ref.colPos).asInstanceOf[AttributeReference]
                // We should only count ambiguous column references if the attribute is available as
                // the input attributes of the root node. For example:
                //   Join(b#1 = 3)
                //     TableScan(t, [a#0, b#1])
                //     Project(a#2)
                //       TableScan(t, [a#2, b#3])
                // This query is a self-join. The column 'b' in the join condition is not ambiguous,
                // as it can't come from the right side, which only has column 'a'.
                if (actualAttr.exprId != ref.exprId && inputAttrs.contains(actualAttr)) {
                  ambiguousColRefs += ref
                }
              }
            }
          }

        case _ =>
      }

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
            case e if isExemptEquality(e, leftId == rightId) =>
              Nil
            case a: AttributeReference =>
              if (isColumnReference(a)) {
                val colRef = toColumnReference(a)
                if (ambiguousColRefs.contains(colRef)) Seq(a) else Nil
              } else {
                Nil
              }
            case _ => expr.children.flatMap(getAmbiguousAttrs)
          }
          condition.toSeq.flatMap(getAmbiguousAttrs)

        case _ => ambiguousColRefs.toSeq.map { ref =>
          colRefAttrs.find(attr => toColumnReference(attr) == ref).get
        }
      }
    }
  }

  // SPARK-6231: equalities in the condition of a root join of two Datasets that are exempt from
  // the ambiguity check, although they may still compare a column with itself.
  private def isExemptEquality(expr: Expression, sameDatasets: => Boolean): Boolean =
    expr match {
      case Equality(AttrWithCast(a), AttrWithCast(b)) if a.sameRef(b) => true
      case Equality(AttrWithCast(_), b) if sameDatasets && b.foldable => true
      case Equality(a, AttrWithCast(_)) if sameDatasets && a.foldable => true
      case _ => false
    }

  private def isNestedType(dataType: DataType): Boolean = dataType match {
    case _: ArrayType | _: MapType | _: StructType => true
    case _ => false
  }

  /**
   * Rebinds the ambiguous Dataset column references in the condition of a root [[Join]] that
   * `DeduplicateRelations` left bound to the left side, although their Dataset is on the right
   * side, whose columns got new expr IDs. This happens when
   * `spark.sql.analyzer.dontDeduplicateExpressionIfExprIdInOutput` keeps an old expr ID that still
   * exists in the left output, for example for chained lookup joins of several filters of one
   * Dataset. Returns `None`, so that the join fails as before, unless every ambiguous reference:
   *  - has an expr ID of the left output that is not in the right output;
   *  - has a Dataset that identifies no column of the left output and exactly one column of the
   *    right output, found in the right side plan through plans that all output that column;
   *  - has the data type of that column, and is nullable if that column is.
   * Every reference in the condition, rebound or not, must also be a Dataset column reference
   * whose Dataset column is visible, through plans that all output it, on exactly the side it is
   * bound to, with the same expr ID and data type, and be nullable if that column is when it is in
   * an expression of a nested type. Otherwise it can be a column of another Dataset that shares
   * its expr ID, for example a renewed right column or a column that the Dataset plan no longer
   * outputs. It also returns `None` if the join is not resolved before or after
   * rebinding, or if the condition contains a subquery, whose plan can refer to an old expr ID, a
   * higher-order function, whose lambda variables are already bound to the nullability of the old
   * input, an alias, which analysis removes after this rule, a nondeterministic, aggregate,
   * window or generator expression, which later analysis rejects in a join, an equality that is
   * not checked (SPARK-6231) before or after rebinding, a join input column with Dataset column
   * metadata, which is not attached by `Dataset.col` and may not identify its Dataset, or another
   * reference that is not rebound and has the old expr ID of a rebound reference. The caller must
   * check that the references that are not rebound are not ambiguous.
   */
  private def rebindRenewedRightSideReferences(
      plan: LogicalPlan,
      ambiguousAttrs: Seq[AttributeReference]): Option[LogicalPlan] = {
    def decline(reason: => String): Option[LogicalPlan] = {
      logDebug(s"Ambiguous self-join references ${ambiguousAttrs.mkString(", ")} were not " +
        s"rebound: $reason")
      None
    }
    plan match {
      case join @ Join(left, right, _, Some(condition), _) =>
        // `Dataset.join` rewrites an equality of a column with itself to compare the left and the
        // right column (SPARK-6231) even if a join root has no Dataset id.
        val sameDatasets = join match {
          case Join(LogicalPlanWithDatasetId(_, leftId), LogicalPlanWithDatasetId(_, rightId),
              _, _, _) =>
            leftId == rightId
          case _ => false
        }
        val isExempt: Expression => Boolean = isExemptEquality(_, sameDatasets)
        if (!join.resolved) {
          return decline("the join is not resolved")
        }
        if (SubqueryExpression.hasSubquery(condition)) {
          return decline("the join condition has a subquery")
        }
        if (condition.exists(e => e.isInstanceOf[HigherOrderFunction] || e.isInstanceOf[Alias])) {
          return decline("the join condition has a higher-order function or an alias")
        }
        if (!condition.deterministic ||
            PlanHelper.specialExpressionsInUnsupportedOperator(join).nonEmpty) {
          return decline("the join condition has a nondeterministic, aggregate, window or " +
            "generator expression")
        }
        if (condition.exists(isExempt)) {
          return decline("the join condition has an equality that is not checked")
        }
        val conditionAttrs = condition.collect { case a: AttributeReference => a }
        conditionAttrs.find(a => !isColumnReference(a)) match {
          case Some(a) => return decline(s"$a has no Dataset id, so its side cannot be checked")
          case None =>
        }
        (left.output ++ right.output).collectFirst {
          case a: AttributeReference if isColumnReference(a) => a
        } match {
          case Some(a) => return decline(s"the join input column $a has Dataset column metadata")
          case None =>
        }

        // Collects the expr IDs of the columns of the given Datasets in a side plan, following
        // only plans that output the column, so that a sibling plan does not expose a column that
        // its Dataset plan does not output.
        def columnIds(side: LogicalPlan, refs: Set[(Long, Int)]): Map[(Long, Int), Set[ExprId]] = {
          val datasetIds = refs.map(_._1)
          val found = mutable.HashMap.empty[(Long, Int), mutable.HashSet[ExprId]]
          // `ancestors` are the cached output sets of the plans above `p`, which are only checked
          // for the columns of the given Datasets.
          def visit(p: LogicalPlan, ancestors: List[AttributeSet]): Unit = {
            p.getTagValue(Dataset.DATASET_ID_TAG).filter(_.exists(datasetIds.contains)).foreach {
              ids =>
                val output = p.output
                refs.foreach { case key @ (datasetId, colPos) =>
                  if (ids.contains(datasetId) && colPos >= 0 && colPos < output.length &&
                      ancestors.forall(_.contains(output(colPos)))) {
                    found.getOrElseUpdate(key, mutable.HashSet.empty) += output(colPos).exprId
                  }
                }
            }
            val childAncestors = p.outputSet :: ancestors
            p.children.foreach(visit(_, childAncestors))
          }
          visit(side, Nil)
          found.map { case (key, ids) => key -> ids.toSet }.toMap
        }

        val refs = ambiguousAttrs.map(toColumnReference).distinct
        val keys = conditionAttrs.map(a => toColumnReference(a))
          .map(ref => ref.datasetId -> ref.colPos).toSet
        val leftIds = columnIds(left, keys)
        val rightIds = columnIds(right, keys)
        // An expr ID that an output has more than once with different data types or nullability
        // does not identify one column, so it maps to `None`.
        def outputById(output: Seq[Attribute]): Map[ExprId, Option[Attribute]] =
          output.groupBy(_.exprId).map { case (exprId, attrs) =>
            exprId -> Some(attrs.head).filter(a =>
              attrs.forall(o => o.dataType == a.dataType && o.nullable == a.nullable))
          }
        val leftOutputById = outputById(left.output)
        val rightOutputById = outputById(right.output)
        val targets = refs.map { ref =>
          val key = ref.datasetId -> ref.colPos
          val target = if (leftOutputById.contains(ref.exprId) &&
              !rightOutputById.contains(ref.exprId) && !leftIds.contains(key)) {
            rightIds.get(key).filter(_.size == 1)
              .flatMap(ids => rightOutputById.get(ids.head).flatten)
          } else {
            None
          }
          ref -> target
        }.toMap
        targets.collectFirst { case (ref, None) => ref } match {
          case Some(ref) => return decline(s"no unique right-side column for $ref")
          case None =>
        }

        val oldExprIds = refs.map(_.exprId).toSet
        // Reasons are only formatted when they are logged.
        var invalid: Option[() => String] = None
        val newCondition = condition.transform {
          case a: AttributeReference if isColumnReference(a) &&
              targets.contains(toColumnReference(a)) =>
            val target = targets(toColumnReference(a)).get
            if (a.dataType != target.dataType) {
              invalid = invalid.orElse(Some(() => s"$a does not have the data type of $target"))
            } else if (target.nullable && !a.nullable) {
              // Expressions such as `GetArrayStructFields` keep the nullability they were
              // resolved with, so they could drop rows or fail later analysis.
              invalid = invalid.orElse(Some(() => s"$a would become nullable as $target"))
            }
            target
          case a: AttributeReference if oldExprIds.contains(a.exprId) =>
            invalid = invalid.orElse(Some(() => s"$a refers to a renewed expr ID"))
            a
        }
        // Every reference, rebound or not, must be bound to the only side where its Dataset
        // column is visible, with that column's data type. A reference in an expression of a
        // nested type must also be nullable if that column is: the nested type keeps the
        // nullability it was resolved with, which `UpdateAttributeNullability` does not update.
        lazy val nestedNonNullableRefs: Seq[AttributeReference] = {
          def collect(e: Expression, nested: Boolean): Seq[AttributeReference] = e match {
            case a: AttributeReference => if (nested && !a.nullable) Seq(a) else Nil
            // A struct field operation of `UpdateFields` has no data type.
            case _: StructFieldsOperation => e.children.flatMap(collect(_, nested))
            case _ => e.children.flatMap(collect(_, nested || isNestedType(e.dataType)))
          }
          collect(condition, nested = false)
        }
        if (invalid.isEmpty) {
          invalid = conditionAttrs.view.map { a =>
            val ref = toColumnReference(a)
            val key = ref.datasetId -> ref.colPos
            val exprId = targets.get(ref).flatten.map(_.exprId).getOrElse(a.exprId)
            val bound = (leftOutputById.get(exprId), rightOutputById.get(exprId)) match {
              case (Some(Some(out)), None) => Some((out, leftIds, rightIds))
              case (None, Some(Some(out))) => Some((out, rightIds, leftIds))
              case _ => None
            }
            bound match {
              case Some((out, sideIds, otherIds))
                  if sideIds.get(key).contains(Set(exprId)) && !otherIds.contains(key) =>
                if (out.dataType != a.dataType) {
                  Some(() => s"$a does not have the data type of $out")
                } else if (out.nullable && nestedNonNullableRefs.exists(_ eq a)) {
                  Some(() => s"$a is in a nested type that would not become nullable as $out")
                } else {
                  None
                }
              case _ =>
                Some(() => s"$a is not bound to the only side where its Dataset column is visible")
            }
          }.collectFirst { case Some(reason) => reason }
        }
        invalid match {
          case Some(reason) => decline(reason())
          case None if newCondition.exists(isExempt) =>
            decline("rebinding creates an equality that is not checked")
          case None =>
            val newJoin = join.copy(condition = Some(newCondition))
            newJoin.copyTagsFrom(join)
            if (newJoin.resolved) Some(newJoin) else decline("the rebound join is not resolved")
        }

      case _ => decline("the plan is not a join with a condition")
    }
  }

  private def stripColumnReferenceMetadataInPlan(plan: LogicalPlan): LogicalPlan = {
    plan.transformExpressions {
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
