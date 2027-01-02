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

package org.apache.spark.sql.catalyst.expressions

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodeGenerator, ExprCode, FalseLiteral}
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.util.{quoteIdentifier, ArrayBasedMapBuilder, ArrayBasedMapData, ArrayData, GenericArrayData, MapData, TypeUtils}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.array.ByteArrayMethods

/**
 * Returns `container`, which is a struct, map or array, with new values for some of its parts. This
 * is the new value of a column or variable in `UPDATE t SET s.a = 1, s.m['k'] = 2, s.arr[i] = 3`.
 *
 * The type of the result is the type of `container`. All children are evaluated once, in the order
 * of the statement, and then each map, array or struct on a path is copied once.
 *
 *  - A missing map key is added. A key that exists keeps its spelling.
 *  - An array is padded with NULL if the index is past its end.
 *  - A NULL container is created if a value is assigned below it, but not to remove a map key.
 *  - NULL in a position that is declared as NOT NULL is an error.
 *
 * @param container the current value.
 * @param operands the subscripts that are not constant, and the assigned values.
 * @param root the parts that are assigned. It refers to `operands` by position.
 * @param path the name of the column or variable, for error messages.
 */
case class AssignPaths(
    container: Expression,
    operands: Seq[Expression],
    root: AssignPaths.Node,
    path: Seq[String]) extends Expression {
  import AssignPaths._

  override def children: Seq[Expression] = container +: operands
  override def dataType: DataType = container.dataType
  override def nullable: Boolean = !root.assignsValue && container.nullable
  override def foldable: Boolean = children.forall(_.foldable)
  override def prettyName: String = "assign_paths"

  @transient private lazy val assigner = new Assigner(dataType, root, path)

  override def eval(input: InternalRow): Any = {
    val current = container.eval(input)
    val values = new Array[Any](operands.length)
    var i = 0
    while (i < values.length) {
      values(i) = operands(i).eval(input)
      i += 1
    }
    assigner.assign(current, values)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val assignerRef = ctx.addReferenceObj("assigner", assigner)
    val current = container.genCode(ctx)
    val values = ctx.freshName("values")
    val evalValues = ctx.splitExpressionsWithCurrentInputs(
      expressions = operands.zipWithIndex.map { case (operand, i) =>
        val value = operand.genCode(ctx)
        s"""
           |${value.code}
           |$values[$i] = ${boxed(value)};
         """.stripMargin
      },
      funcName = "evalOperands",
      extraArguments = ("Object[]", values) :: Nil)
    val javaType = CodeGenerator.javaType(dataType)
    val isNull = if (nullable) {
      code"boolean ${ev.isNull} = ${ev.value} == null;"
    } else {
      code""
    }
    ev.copy(
      code = code"""
        ${current.code}
        Object[] $values = new Object[${operands.length}];
        $evalValues
        $javaType ${ev.value} = ($javaType) $assignerRef.assign(${boxed(current)}, $values);
        $isNull""",
      isNull = if (nullable) ev.isNull else FalseLiteral)
  }

  // The value is in parentheses because Java parses `(Object) -1` as a subtraction.
  private def boxed(value: ExprCode): String =
    s"(${value.isNull} ? null : (Object) (${value.value}))"

  override def sql: String = render(_.sql)

  override def toString: String = render(_.toString)

  private def render(show: Expression => String): String = {
    def showSubscript(subscript: Subscript): String = subscript match {
      case ConstantSubscript(literal) => show(literal)
      case OperandSubscript(i) => show(operands(i))
    }
    def assignments(node: Node, dataType: DataType, path: String): Seq[String] =
      (node, dataType) match {
        case (AssignedValue(i), _) => Seq(s"$path := ${show(operands(i))}")
        case (RemovedKey, _) => Seq(s"$path := UNSET")
        case (AssignedFields(fields), StructType(types)) =>
          fields.flatMap { case (i, child) =>
            assignments(child, types(i).dataType, s"$path.${quoteIdentifier(types(i).name)}")
          }
        case (AssignedEntries(entries), MapType(_, valueType, _)) =>
          entries.flatMap { case (key, child) =>
            assignments(child, valueType, s"$path[${showSubscript(key)}]")
          }
        case (AssignedElements(elements, _), ArrayType(elementType, _)) =>
          elements.flatMap { case (index, child) =>
            assignments(child, elementType, s"$path[${showSubscript(index)}]")
          }
        case _ => throw unexpectedNode(node, dataType)
      }
    (show(container) +: assignments(root, dataType, "")).mkString(s"$prettyName(", ", ", ")")
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(container = newChildren.head, operands = newChildren.tail)
}

object AssignPaths {

  /** A step from a container to a part of it. */
  sealed trait Step
  case class FieldStep(ordinal: Int) extends Step
  /** @param key has the key type of the map. */
  case class KeyStep(key: Expression) extends Step
  /**
   * @param index has the type BIGINT.
   * @param array the array as the user wrote it, for error messages.
   */
  case class IndexStep(index: Expression, array: String) extends Step

  /** The parts of a container that are assigned, or what is assigned. */
  sealed trait Node {
    /** False if map keys are removed and nothing else is done, so that no container is created. */
    def assignsValue: Boolean
  }
  case class AssignedValue(operand: Int) extends Node {
    override def assignsValue: Boolean = true
  }
  case object RemovedKey extends Node {
    override def assignsValue: Boolean = false
  }
  case class AssignedFields(fields: Seq[(Int, Node)]) extends Node {
    override lazy val assignsValue: Boolean = fields.exists(_._2.assignsValue)
  }
  case class AssignedEntries(entries: Seq[(Subscript, Node)]) extends Node {
    override lazy val assignsValue: Boolean = entries.exists(_._2.assignsValue)
  }
  case class AssignedElements(elements: Seq[(Subscript, Node)], array: String) extends Node {
    override lazy val assignsValue: Boolean = elements.exists(_._2.assignsValue)
  }

  sealed trait Subscript
  case class ConstantSubscript(literal: Literal) extends Subscript
  case class OperandSubscript(operand: Int) extends Subscript

  /**
   * @param targets the path of each target, which has at least one step, and its new value, or None
   *                to remove the map key that the path names. No target contains another one. If a
   *                subscript is not a literal, no other target has a subscript of this container.
   */
  def apply(
      container: Expression,
      targets: Seq[(Seq[Step], Option[Expression])],
      path: Seq[String]): AssignPaths = {
    val operands = mutable.ArrayBuffer.empty[Expression]
    def addOperand(operand: Expression): Int = {
      operands += operand
      operands.length - 1
    }
    def subscript(e: Expression): Subscript = e match {
      case literal: Literal => ConstantSubscript(literal)
      case other => OperandSubscript(addOperand(other))
    }

    // The first component identifies the part.
    type BoundStep = (Any, Step)
    def toNode(targets: Seq[(List[BoundStep], Node)]): Node = targets match {
      case Seq((Nil, leaf)) => leaf
      case _ =>
        val firstStep = targets.head._1.head._2
        val partId = firstStep match {
          case KeyStep(key) => firstEqualKey(key.dataType)
          case _ => identity[Any] _
        }
        val parts = mutable.LinkedHashMap
          .empty[Any, mutable.ArrayBuffer[(List[BoundStep], Node)]]
        targets.foreach { case (steps, leaf) =>
          parts.getOrElseUpdate(
            partId(steps.head._1), mutable.ArrayBuffer.empty) += steps.tail -> leaf
        }
        val nodes = parts.toSeq.map { case (id, below) => id -> toNode(below.toSeq) }
        firstStep match {
          case _: FieldStep =>
            AssignedFields(nodes.map { case (id, node) => id.asInstanceOf[Int] -> node })
          case _: KeyStep =>
            AssignedEntries(nodes.map { case (id, node) => id.asInstanceOf[Subscript] -> node })
          case IndexStep(_, array) =>
            AssignedElements(
              nodes.map { case (id, node) => id.asInstanceOf[Subscript] -> node }, array)
        }
    }

    val root = toNode(targets.map { case (steps, value) =>
      val boundSteps: List[BoundStep] = steps.toList.map {
        case step: FieldStep => step.ordinal -> step
        case step: KeyStep => subscript(step.key) -> step
        case step: IndexStep => subscript(step.index) -> step
      }
      boundSteps -> value.map(v => AssignedValue(addOperand(v))).getOrElse(RemovedKey)
    })
    AssignPaths(container, operands.toSeq, root, path)
  }

  /**
   * Returns a function that maps a constant key to the first equal one of the calls before. Equal
   * keys can have different values, for example 'a' and 'A' with a collation.
   */
  private def firstEqualKey(keyType: DataType): Any => Any = {
    val keys = mutable.TreeMap.empty[Any, Any](TypeUtils.getInterpretedOrdering(keyType))

    {
      case key @ ConstantSubscript(Literal(value, _)) if value != null =>
        keys.getOrElseUpdate(value, key)
      case other => other
    }
  }

  private def unexpectedNode(node: Node, dataType: DataType): Throwable =
    SparkException.internalError(s"Unexpected assignment $node to a value of type $dataType")

  /** Checks the index of an array element. The element can be past the end of the array. */
  def checkIndex(index: Any, arraySize: Int, array: String, assignsValue: Boolean): Long = {
    if (index == null) {
      throw QueryExecutionErrors.nullArrayIndexError(array)
    }
    val i = index.asInstanceOf[Long]
    if (i < 0) {
      throw QueryExecutionErrors.invalidArrayIndexError(i, arraySize, context = null)
    }
    if (assignsValue && i >= ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH) {
      throw QueryExecutionErrors.assignmentExceedsArraySizeLimitError(i)
    }
    i
  }

  /** Evaluates an [[AssignPaths]]. It has no mutable state, so threads can share it. */
  class Assigner(dataType: DataType, root: Node, path: Seq[String]) extends Serializable {
    // Gets the current value of a part, or null if there is none, and returns the new one.
    private type Assign = (Any, Array[Any]) => Any

    @transient private lazy val assignRoot = compile(dataType, root, path)

    def assign(current: Any, operands: Array[Any]): Any = assignRoot(current, operands)

    private def compile(dataType: DataType, node: Node, path: Seq[String]): Assign =
      (node, dataType) match {
        case (AssignedValue(i), _) =>
          (_, operands) => operands(i)
        case (AssignedFields(fields), StructType(types)) =>
          assignFields(types, fields, node.assignsValue, path)
        case (AssignedEntries(entries), mapType: MapType) =>
          assignEntries(mapType, entries, node.assignsValue, path)
        case (AssignedElements(elements, array), arrayType: ArrayType) =>
          assignElements(arrayType, elements, array, node.assignsValue, path)
        case _ => throw unexpectedNode(node, dataType)
      }

    private def evalSubscript(subscript: Subscript): Array[Any] => Any = subscript match {
      case ConstantSubscript(literal) => _ => literal.value
      case OperandSubscript(i) => operands => operands(i)
    }

    private def checkNotNull(value: Any, nullable: Boolean, path: Seq[String]): Unit = {
      if (value == null && !nullable) {
        throw QueryExecutionErrors.notNullAssertViolation(path.mkString("\n", "\n", "\n"))
      }
    }

    private def assignFields(
        types: Array[StructField],
        fields: Seq[(Int, Node)],
        assignsValue: Boolean,
        path: Seq[String]): Assign = {
      val getters = types.map(field => InternalRow.getAccessor(field.dataType))
      val paths = types.map(field => path :+ field.name)
      val assigns = new Array[Assign](types.length)
      fields.foreach { case (i, child) => assigns(i) = compile(types(i).dataType, child, paths(i)) }

      (current, operands) => {
        val row = current.asInstanceOf[InternalRow]
        val isMissing = row == null && !assignsValue
        val newRow = new Array[Any](types.length)
        var i = 0
        while (i < types.length) {
          val value = if (row == null) null else getters(i)(row, i)
          newRow(i) = if (assigns(i) == null) value else assigns(i)(value, operands)
          if (!isMissing) checkNotNull(newRow(i), types(i).nullable, paths(i))
          i += 1
        }
        if (isMissing) null else new GenericInternalRow(newRow)
      }
    }

    private def assignEntries(
        mapType: MapType,
        entries: Seq[(Subscript, Node)],
        assignsValue: Boolean,
        path: Seq[String]): Assign = {
      val MapType(keyType, valueType, valueContainsNull) = mapType
      val valuePath = path :+ "value"
      val getKey = InternalRow.getAccessor(keyType)
      val getValue = InternalRow.getAccessor(valueType)
      val ordering = TypeUtils.getInterpretedOrdering(keyType)
      val normalizeKey =
        ArrayBasedMapBuilder.keyNormalizerOpt(keyType).getOrElse[Any => Any](identity)
      val evalKeys = entries.map { case (key, _) => evalSubscript(key) }.toArray
      val nodes = entries.map(_._2).toArray
      val assigns = nodes.map {
        case RemovedKey => null
        case child => compile(valueType, child, valuePath)
      }

      (current, operands) => {
        val map = current.asInstanceOf[MapData]
        val size = if (map == null) 0 else map.numElements()
        val keys = new mutable.ArrayBuffer[Any](size + nodes.length)
        val values = new mutable.ArrayBuffer[Any](size + nodes.length)
        if (map != null) {
          val keyArray = map.keyArray()
          val valueArray = map.valueArray()
          var i = 0
          while (i < size) {
            keys += getKey(keyArray, i)
            values += getValue(valueArray, i)
            i += 1
          }
        }

        var entry = 0
        while (entry < nodes.length) {
          val key = evalKeys(entry)(operands)
          if (key == null) {
            throw QueryExecutionErrors.nullAsMapKeyNotAllowedError()
          }
          var i = 0
          if (assigns(entry) == null) {
            // A map from a data source can have equal keys.
            var kept = 0
            while (i < keys.length) {
              if (!ordering.equiv(keys(i), key)) {
                keys(kept) = keys(i)
                values(kept) = values(i)
                kept += 1
              }
              i += 1
            }
            keys.takeInPlace(kept)
            values.takeInPlace(kept)
          } else {
            while (i < keys.length && !ordering.equiv(keys(i), key)) {
              i += 1
            }
            val isMissing = i == keys.length
            val value = assigns(entry)(if (isMissing) null else values(i), operands)
            if (!isMissing || nodes(entry).assignsValue) {
              checkNotNull(value, valueContainsNull, valuePath)
              if (isMissing) {
                keys += normalizeKey(key)
                values += value
              } else {
                values(i) = value
              }
            }
          }
          entry += 1
        }

        if (map == null && !assignsValue) {
          null
        } else if (keys.length > ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH) {
          throw QueryExecutionErrors.exceedMapSizeLimitError(keys.length)
        } else {
          new ArrayBasedMapData(
            new GenericArrayData(keys.toArray[Any]), new GenericArrayData(values.toArray[Any]))
        }
      }
    }

    private def assignElements(
        arrayType: ArrayType,
        elements: Seq[(Subscript, Node)],
        arrayName: String,
        assignsValue: Boolean,
        path: Seq[String]): Assign = {
      val ArrayType(elementType, containsNull) = arrayType
      val elementPath = path :+ "element"
      val getElement = InternalRow.getAccessor(elementType)
      val evalIndexes = elements.map { case (index, _) => evalSubscript(index) }.toArray
      val nodes = elements.map(_._2).toArray
      val assigns = nodes.map(child => compile(elementType, child, elementPath))

      (current, operands) => {
        val array = current.asInstanceOf[ArrayData]
        val size = if (array == null) 0 else array.numElements()
        // Check all indexes before the new array is allocated.
        val indexes = new Array[Long](nodes.length)
        var newSize = size
        var entry = 0
        while (entry < nodes.length) {
          indexes(entry) = checkIndex(
            evalIndexes(entry)(operands), size, arrayName, nodes(entry).assignsValue)
          if (nodes(entry).assignsValue) {
            newSize = math.max(newSize, indexes(entry).toInt + 1)
          }
          entry += 1
        }

        val newArray = new Array[Any](newSize)
        var i = 0
        while (i < size) {
          newArray(i) = getElement(array, i)
          i += 1
        }
        entry = 0
        while (entry < nodes.length) {
          val index = indexes(entry)
          val value = assigns(entry)(if (index < size) newArray(index.toInt) else null, operands)
          if (index < newSize) {
            newArray(index.toInt) = value
          }
          entry += 1
        }

        if (array == null && !assignsValue) {
          null
        } else {
          if (!containsNull) newArray.foreach(checkNotNull(_, nullable = false, elementPath))
          new GenericArrayData(newArray)
        }
      }
    }
  }
}
