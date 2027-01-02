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

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{AssignPaths, Attribute, Cast, CommonExpressionRef, EvalHelper, Expression, GetArrayItem, GetMapValue, GetStructField, Literal, VariableReference, With}
import org.apache.spark.sql.catalyst.expressions.AssignPaths.{FieldStep, IndexStep, KeyStep, Step}
import org.apache.spark.sql.catalyst.expressions.Cast.{ordinalNumber, toSQLExpr, toSQLType}
import org.apache.spark.sql.catalyst.trees.TreePattern.{COMMON_EXPR_REF, CURRENT_LIKE, WITH_EXPRESSION}
import org.apache.spark.sql.catalyst.util.{ArrayData, TypeUtils}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.types._

/**
 * The target of an assignment after its subscripts are checked and cast.
 *
 * @param root the column or variable.
 * @param steps the steps from `root` to the assigned part. Constant subscripts are literals.
 * @param isRemoved whether the target is a map key that is removed.
 * @param written the target as the user wrote it.
 */
case class AssignedPath(
    root: Expression,
    steps: Seq[Step],
    isRemoved: Boolean,
    written: String)

object AssignedPath extends SQLConfHelper with EvalHelper {

  /**
   * Checks the subscripts of all targets of a statement, and that the targets do not overlap. All
   * targets and values must be resolved. The errors are raised in this order: a subscript that is
   * not allowed, for the first such target; two targets that overlap; the value of a constant
   * subscript.
   *
   * @param targets the resolved targets, and how the user wrote them.
   * @param castKey casts a subscript to the key type of a map. The last argument is the path of the
   *                map, for error messages.
   */
  def resolve(targets: Seq[(Expression, String)])(
      castKey: (Expression, DataType, Seq[String]) => Expression): Seq[AssignedPath] = {
    targets.foreach { case (target, written) => checkSubscripts(target, written) }
    val paths = targets.map { case (target, written) =>
      val (root, parts) = split(target)
      val steps = parts.map {
        case field: GetStructField => FieldStep(field.ordinal)
        case value: AssignedMapValue =>
          val MapType(keyType, _, _) = value.child.dataType: @unchecked
          KeyStep(foldSubscript(
            value.subscript, castKey(value.subscript, keyType, names(value.child))))
        case element: AssignedArrayElement =>
          val index = Cast(element.subscript, LongType, ansiEnabled = true)
          IndexStep(foldSubscript(element.subscript, index), element.container)
      }
      AssignedPath(root, steps, isRemoved(target), written)
    }
    checkOverlaps(paths)
    paths.foreach(checkConstantSubscripts)
    paths
  }

  /** Splits a resolved target into the column or variable and the parts below it, outside in. */
  private def split(target: Expression): (Expression, List[Expression]) = {
    @scala.annotation.tailrec
    def loop(target: Expression, parts: List[Expression]): (Expression, List[Expression]) =
      target match {
        case field: GetStructField => loop(field.child, field :: parts)
        case part: AssignedSubscript => loop(part.child, part :: parts)
        case root => (root, parts)
      }
    loop(target, Nil)
  }

  def root(target: Expression): Expression = split(target)._1

  def hasSubscript(target: Expression): Boolean =
    split(target)._2.exists(_.isInstanceOf[AssignedSubscript])

  private def isRemoved(target: Expression): Boolean = target match {
    case value: AssignedMapValue => value.isRemoved
    case _ => false
  }

  /** Applies `f` to the column or variable of a target, and not to its subscripts. */
  def mapRoot(target: Expression)(f: Expression => Expression): Expression = target match {
    case field: GetStructField => field.copy(child = mapRoot(field.child)(f))
    case part: AssignedSubscript =>
      part.withNewChildren(Seq(mapRoot(part.child)(f), part.subscript))
    case root => f(root)
  }

  /** Applies `f` to the subscripts of a target. */
  def mapSubscripts(target: Expression)(f: Expression => Expression): Expression = {
    val newTarget = target match {
      case field: GetStructField => field.copy(child = mapSubscripts(field.child)(f))
      case value: AssignedMapValue =>
        value.copy(child = mapSubscripts(value.child)(f), subscript = f(value.subscript))
      case element: AssignedArrayElement =>
        element.copy(child = mapSubscripts(element.child)(f), subscript = f(element.subscript))
      case root => root
    }
    if (newTarget ne target) newTarget.copyTagsFrom(target)
    newTarget
  }

  /** The names of a target and of the values that contain it, for error messages. */
  def names(target: Expression): Seq[String] = target match {
    case field: GetStructField => names(field.child) :+ field.childSchema(field.ordinal).name
    case value: AssignedMapValue => names(value.child) :+ "value"
    case element: AssignedArrayElement => names(element.child) :+ "element"
    case variable: VariableReference => Seq(variable.identifier.name)
    case column: Attribute => Seq(column.name)
    case other => Seq(other.sql)
  }

  private def checkSubscripts(target: Expression, written: String): Unit = {
    val (root, parts) = split(target)
    val subscripts = parts.collect { case part: AssignedSubscript => part }
    subscripts.foreach {
      case element: AssignedArrayElement =>
        element.subscript.dataType match {
          case ByteType | ShortType | IntegerType | LongType | NullType =>
          case other =>
            element.subscript.dataTypeMismatch(element, DataTypeMismatch(
              errorSubClass = "UNEXPECTED_INPUT_TYPE",
              messageParameters = Map(
                "paramIndex" -> ordinalNumber(1),
                "requiredType" -> toSQLType(IntegralType),
                "inputSql" -> toSQLExpr(element.subscript),
                "inputType" -> toSQLType(other))))
        }
      case value: AssignedMapValue =>
        val MapType(keyType, _, _) = value.child.dataType: @unchecked
        TypeUtils.checkForOrderingExpr(keyType, "assignment") match {
          case mismatch: DataTypeMismatch => value.dataTypeMismatch(value, mismatch)
          case _ =>
        }
    }
    subscripts.foreach { part =>
      val subscript = part.subscript
      if (!subscript.deterministic || subscript.containsPattern(CURRENT_LIKE)) {
        throw QueryCompilationErrors.nonDeterministicAssignmentSubscriptError(
          part.text, subscript.origin)
      }
    }
    if (root.isInstanceOf[VariableReference]) {
      subscripts.find(part => !isConstant(part.subscript)).foreach { part =>
        throw QueryCompilationErrors.assignmentSubscriptNotConstantError(
          part.text, written, part.subscript.origin)
      }
    }
  }

  // Functions such as `nvl` and `nullif` are only foldable after they are replaced.
  private def isConstant(subscript: Expression): Boolean = replaceFunctions(subscript).foldable

  private def foldSubscript(subscript: Expression, cast: Expression): Expression = {
    if (isConstant(subscript)) Literal(replaceFunctions(cast).eval(), cast.dataType) else cast
  }

  // Common expressions are not foldable. A subscript is deterministic, so they can be repeated.
  private def replaceFunctions(subscript: Expression): Expression = {
    prepareForEval(subscript).transformUpWithPruning(_.containsPattern(WITH_EXPRESSION)) {
      case With(child, defs) =>
        val values = defs.map(definition => definition.id -> definition.child).toMap
        child.transformWithPruning(_.containsPattern(COMMON_EXPR_REF)) {
          case ref: CommonExpressionRef if values.contains(ref.id) => values(ref.id)
        }
    }
  }

  /**
   * Reports the first pair of targets (i, j), i < j, of which one is, or contains, the other. Two
   * subscripts of one container can be equal if one of them is not constant.
   */
  private def checkOverlaps(paths: Seq[AssignedPath]): Unit = {
    val entries = paths.zipWithIndex.map { case (path, position) =>
      val rootId = path.root match {
        case a: Attribute => a.exprId
        // The names in an identifier are normalized.
        case v: VariableReference => v.identifier
        case other => other.canonicalized
      }
      (rootId, path, position)
    }
    val entriesByRoot = entries.groupBy(_._1)
    entries.foreach { case (rootId, path1, position1) =>
      entriesByRoot(rootId).foreach { case (_, path2, position2) =>
        if (position1 < position2) checkOverlap(path1, path2)
      }
    }
  }

  private def checkOverlap(path1: AssignedPath, path2: AssignedPath): Unit = {
    def overlapping: Throwable =
      QueryCompilationErrors.overlappingAssignmentsError(path1.written, path2.written)

    @scala.annotation.tailrec
    def check(steps1: Seq[Step], steps2: Seq[Step]): Unit = {
      if (steps1.isEmpty && steps2.isEmpty) {
        throw QueryCompilationErrors.duplicateAssignmentsError(
          s"${path1.written}, ${path2.written}")
      } else if (steps1.isEmpty || steps2.isEmpty) {
        throw overlapping
      } else {
        isSameStep(steps1.head, steps2.head) match {
          case Some(true) => check(steps1.tail, steps2.tail)
          case Some(false) =>
          case None => throw overlapping
        }
      }
    }
    check(path1.steps, path2.steps)
  }

  /** Compares two steps from one container. Returns None if this depends on the row. */
  private def isSameStep(step1: Step, step2: Step): Option[Boolean] = {
    def isSameValue(subscript1: Expression, subscript2: Expression): Option[Boolean] =
      (subscript1, subscript2) match {
        case (Literal(null, _), Literal(null, _)) => Some(true)
        case (Literal(null, _), _: Literal) | (_: Literal, Literal(null, _)) => Some(false)
        case (Literal(value1, dataType), Literal(value2, _)) =>
          Some(TypeUtils.getInterpretedOrdering(dataType).equiv(value1, value2))
        case _ => None
      }
    (step1, step2) match {
      case (FieldStep(ordinal1), FieldStep(ordinal2)) => Some(ordinal1 == ordinal2)
      case (KeyStep(key1), KeyStep(key2)) => isSameValue(key1, key2)
      case (IndexStep(index1, _), IndexStep(index2, _)) => isSameValue(index1, index2)
      case _ => Some(false)
    }
  }

  /** Raises the errors of constant subscripts, which do not depend on the rows of a table. */
  private def checkConstantSubscripts(path: AssignedPath): Unit = {
    path.steps.zipWithIndex.foreach {
      case (KeyStep(Literal(null, _)), _) =>
        throw QueryExecutionErrors.nullAsMapKeyNotAllowedError()
      case (IndexStep(Literal(index: Long, _), _), i) if index < 0 =>
        throw path.root match {
          case variable: VariableReference =>
            val size = arraySize(variable, path.steps.take(i))
            QueryExecutionErrors.invalidArrayIndexError(index, size, context = null)
          case _ => QueryExecutionErrors.invalidArrayIndexOfUnknownSizeError(index)
        }
      case (IndexStep(Literal(index, _), array), _) =>
        // The size is only used for negative indexes.
        AssignPaths.checkIndex(index, arraySize = 0, array, assignsValue = !path.isRemoved)
      case _ =>
    }
  }

  private def arraySize(variable: VariableReference, steps: Seq[Step]): Int = {
    val array = steps.foldLeft[Expression](variable.copy(canFold = true)) {
      case (struct, FieldStep(ordinal)) => GetStructField(struct, ordinal)
      case (map, KeyStep(key)) => GetMapValue(map, key)
      // `GetArrayItem` only uses the lower 32 bits of an index.
      case (array, IndexStep(Literal(index: Long, _), _)) if index > Int.MaxValue =>
        Literal(null, array.dataType.asInstanceOf[ArrayType].elementType)
      case (array, IndexStep(index, _)) => GetArrayItem(array, index, failOnError = false)
    }.eval()
    if (array == null) 0 else array.asInstanceOf[ArrayData].numElements()
  }
}
