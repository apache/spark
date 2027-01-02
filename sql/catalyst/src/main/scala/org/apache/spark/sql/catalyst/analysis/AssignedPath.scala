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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{AssignPaths, Attribute, Cast, EvalHelper, Expression, GetStructField, Literal, VariableReference}
import org.apache.spark.sql.catalyst.expressions.AssignPaths.{FieldStep, IndexStep, KeyStep, Step}
import org.apache.spark.sql.catalyst.expressions.Cast.{ordinalNumber, toSQLExpr, toSQLType}
import org.apache.spark.sql.catalyst.trees.TreePattern.CURRENT_LIKE
import org.apache.spark.sql.catalyst.util.{ArrayData, MapData, TypeUtils}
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
          IndexStep(foldSubscript(element.subscript, index), element.array)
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
      case _ =>
    }
    subscripts.foreach { part =>
      val subscript = part.subscript
      if (!subscript.deterministic || subscript.containsPattern(CURRENT_LIKE)) {
        throw QueryCompilationErrors.nonDeterministicAssignmentSubscriptError(
          part.text, subscript.origin)
      }
    }
    if (root.isInstanceOf[VariableReference]) {
      subscripts.find(!_.subscript.foldable).foreach { part =>
        throw QueryCompilationErrors.assignmentSubscriptNotConstantError(
          part.text, written, part.subscript.origin)
      }
    }
  }

  private def foldSubscript(subscript: Expression, cast: Expression): Expression = {
    if (subscript.foldable) Literal(prepareForEval(cast).eval(), cast.dataType) else cast
  }

  /**
   * Reports the first pair of targets (i, j), i < j, of which one is, or contains, the other. Two
   * subscripts of one container can be equal if one of them is not constant.
   */
  def checkOverlaps(paths: Seq[AssignedPath]): Unit = {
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
    // The value of the container if it is known, which can be NULL. Only variables have one.
    var current: Option[Any] = path.root match {
      case v: VariableReference if path.steps.exists(_.isInstanceOf[IndexStep]) =>
        Some(v.copy(canFold = true).eval())
      case _ => None
    }
    var dataType = path.root.dataType

    def moveTo(partType: DataType)(read: Any => Any): Unit = {
      current = current.map(container => if (container == null) null else read(container))
      dataType = partType
    }

    path.steps.foreach { step =>
      (step, dataType) match {
        case (FieldStep(ordinal), StructType(fields)) =>
          val fieldType = fields(ordinal).dataType
          moveTo(fieldType) { struct =>
            InternalRow.getAccessor(fieldType)(struct.asInstanceOf[InternalRow], ordinal)
          }
        case (KeyStep(key), MapType(keyType, valueType, _)) =>
          key match {
            case Literal(null, _) => throw QueryExecutionErrors.nullAsMapKeyNotAllowedError()
            case Literal(value, _) =>
              val ordering = TypeUtils.getInterpretedOrdering(keyType)
              moveTo(valueType) { container =>
                val map = container.asInstanceOf[MapData]
                val keys = map.keyArray()
                val getKey = InternalRow.getAccessor(keyType)
                (0 until map.numElements()).find(i => ordering.equiv(getKey(keys, i), value))
                  .map(i => InternalRow.getAccessor(valueType)(map.valueArray(), i)).orNull
              }
            case _ =>
              current = None
              dataType = valueType
          }
        case (IndexStep(index, array), ArrayType(elementType, _)) =>
          index match {
            case Literal(value, _) =>
              if (current.isEmpty && value != null && value.asInstanceOf[Long] < 0) {
                throw QueryExecutionErrors.invalidArrayIndexOfUnknownSizeError(
                  value.asInstanceOf[Long])
              }
              val size = current.filter(_ != null)
                .map(_.asInstanceOf[ArrayData].numElements()).getOrElse(0)
              val i = AssignPaths.checkIndex(value, size, array, assignsValue = !path.isRemoved)
              moveTo(elementType) { container =>
                if (i < size) {
                  InternalRow.getAccessor(elementType)(container.asInstanceOf[ArrayData], i.toInt)
                } else {
                  null
                }
              }
            case _ =>
              current = None
              dataType = elementType
          }
        case _ =>
      }
    }
  }
}
