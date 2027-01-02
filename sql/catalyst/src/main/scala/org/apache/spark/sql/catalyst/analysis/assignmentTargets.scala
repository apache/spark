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

import org.apache.spark.sql.catalyst.expressions.{BinaryExpression, Expression, LeafExpression, UnaryExpression, Unevaluable}
import org.apache.spark.sql.catalyst.util.{quoteIdentifier, quoteNameParts}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType}

/**
 * The target of an assignment in `SET VARIABLE`, `UPDATE` or `MERGE` that can name a part of a
 * column or variable, such as `t.s.arr[0].f` or `m['k']`.
 *
 * The parser does not know where the name of the column or variable ends, so `nameParts` can also
 * hold struct fields and map keys: it has all identifiers before the first subscript. A target
 * without subscripts stays an [[UnresolvedAttribute]], unless the assigned value is
 * [[UnsetAssignmentValue]].
 *
 * @param nameParts the identifiers before the first subscript.
 * @param steps the first subscript and everything after it.
 */
case class UnresolvedAssignmentTarget(
    nameParts: Seq[String],
    steps: Seq[AssignmentPathStep])
  extends Expression with Unevaluable {

  override def children: Seq[Expression] = steps
  override lazy val resolved: Boolean = false
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")

  /** The target as the user wrote it, with quoted identifiers, for error messages. */
  override def sql: String = quoteNameParts(nameParts) + steps.map(_.sql).mkString
  override def toString: String = s"'$sql"

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UnresolvedAssignmentTarget =
    copy(steps = newChildren.map(_.asInstanceOf[AssignmentPathStep]))
}

/**
 * One step from a value to a part of it in an [[UnresolvedAssignmentTarget]]. The steps `.x` and
 * `['x']` are kept apart because they differ for a map whose keys are not strings: `['x']` is cast
 * to the key type, and `.x` is an error.
 */
sealed trait AssignmentPathStep extends Expression with Unevaluable {
  override lazy val resolved: Boolean = false
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
}

/** The step `.name`: a struct field, or a key of a map with `STRING` keys. */
case class AssignmentNameStep(name: String) extends LeafExpression with AssignmentPathStep {
  override def sql: String = s".${quoteIdentifier(name)}"
  override def toString: String = sql
}

/**
 * The step `[subscript]`: an array index, a map key, or the name of a struct field.
 *
 * @param text the subscript as the user wrote it.
 */
case class AssignmentSubscriptStep(child: Expression, text: String)
  extends UnaryExpression with AssignmentPathStep {
  override def sql: String = s"[$text]"
  override def toString: String = s"[$child]"
  override protected def withNewChildInternal(newChild: Expression): AssignmentSubscriptStep =
    copy(child = newChild)
}

/**
 * The keyword `UNSET` as the whole value of an assignment. It removes the map key that the target
 * names.
 */
case class UnsetAssignmentValue() extends LeafExpression with Unevaluable {
  override lazy val resolved: Boolean = false
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def sql: String = "UNSET"
  override def toString: String = sql
}

/**
 * The step to a map value or an array element in a resolved target. Unlike in the expressions that
 * read these parts, the subscript is assigned to the key or index type, and not coerced to it.
 */
sealed trait AssignedSubscript extends BinaryExpression with Unevaluable {
  def child: Expression
  def subscript: Expression

  /** The subscript as the user wrote it. */
  def text: String

  /** The map or array as the user wrote it. */
  def container: String

  override def left: Expression = child
  override def right: Expression = subscript
  override def nullable: Boolean = true
  override def sql: String = s"$container[$text]"
  override def toString: String = s"$child[$subscript]"
}

/** @param isRemoved whether the key is removed with `UNSET`. */
case class AssignedMapValue(
    child: Expression,
    subscript: Expression,
    text: String,
    container: String,
    isRemoved: Boolean = false) extends AssignedSubscript {
  override def dataType: DataType = child.dataType.asInstanceOf[MapType].valueType
  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): AssignedMapValue =
    copy(child = newLeft, subscript = newRight)
}

case class AssignedArrayElement(
    child: Expression,
    subscript: Expression,
    text: String,
    container: String) extends AssignedSubscript {
  override def dataType: DataType = child.dataType.asInstanceOf[ArrayType].elementType
  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): AssignedArrayElement =
    copy(child = newLeft, subscript = newRight)
}
