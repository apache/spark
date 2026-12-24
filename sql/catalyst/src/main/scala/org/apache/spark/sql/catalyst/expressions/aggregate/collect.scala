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

package org.apache.spark.sql.catalyst.expressions.aggregate

import scala.collection.mutable
import scala.collection.mutable.{ArrayBuffer, Growable}
import scala.util.{Left, Right}

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.catalyst.trees.UnaryLike
import org.apache.spark.sql.catalyst.util.{ArrayData, GenericArrayData, TypeUtils, UnsafeRowUtils}
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLExpr
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryErrorsBase}
import org.apache.spark.sql.errors.DataTypeErrors.{toSQLId, toSQLType}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.StringTypeWithCollation
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.{ByteArray, UTF8String}
import org.apache.spark.util.BoundedPriorityQueue

/**
 * A base class for collect_list and collect_set aggregate functions.
 *
 * We have to store all the collected elements in memory, and so notice that too many elements
 * can cause GC paused and eventually OutOfMemory Errors.
 */
abstract class Collect[T <: Growable[Any] with Iterable[Any]] extends TypedImperativeAggregate[T] {

  val child: Expression

  override def nullable: Boolean = false

  // Subclasses can override bufferContainsNull to indicate if the result array contains nulls
  override def dataType: DataType = ArrayType(child.dataType, bufferContainsNull)

  override def defaultResult: Option[Literal] = Option(Literal.create(Array(), dataType))

  protected def convertToBufferElement(value: Any): Any

  // Subclasses can override this to allow nulls in buffer
  // (e.g., CollectList with ignoreNulls=false)
  protected def bufferContainsNull: Boolean = false

  override def update(buffer: T, input: InternalRow): T = {
    val value = child.eval(input)

    // Do not allow null values. We follow the semantics of Hive's collect_list/collect_set here.
    // See: org.apache.hadoop.hive.ql.udf.generic.GenericUDAFMkCollectionEvaluator
    if (value != null) {
      buffer += convertToBufferElement(value)
    }
    buffer
  }

  override def merge(buffer: T, other: T): T = {
    buffer ++= other
  }

  protected val bufferElementType: DataType

  protected lazy val projection = UnsafeProjection.create(
    Array[DataType](ArrayType(elementType = bufferElementType, containsNull = bufferContainsNull)))
  protected lazy val row = new UnsafeRow(1)

  override def serialize(obj: T): Array[Byte] = {
    val array = new GenericArrayData(obj.toArray)
    projection.apply(InternalRow.apply(array)).getBytes()
  }

  override def deserialize(bytes: Array[Byte]): T = {
    val buffer = createAggregationBuffer()
    row.pointTo(bytes, bytes.length)
    row.getArray(0).foreach(bufferElementType, (_, x: Any) => buffer += x)
    buffer
  }
}

/**
 * A [[Collect]] function whose input values can be ordered with WITHIN GROUP (ORDER BY ...).
 *
 * Without an ordering, or if the only order expression is [[child]] itself, the buffer holds the
 * collected values. Otherwise each buffer element is a struct of the collected value followed by
 * the values of the order expressions, and [[sortedValues]] drops the order values after sorting.
 */
trait CollectWithOrdering
  extends Collect[mutable.ArrayBuffer[Any]]
  with SupportsOrderingWithinGroup
  with AliasHelper {

  def orderExpressions: Seq[SortOrder]

  override def orderingFilled: Boolean = orderExpressions.nonEmpty

  override def isOrderingMandatory: Boolean = false

  override def isDistinctSupported: Boolean = true

  override protected lazy val bufferElementType: DataType = {
    if (!needSaveOrderValue) {
      child.dataType
    } else {
      StructType(
        StructField("value", child.dataType)
        +: orderValuesField
      )
    }
  }

  /** True if the buffer keeps the order values next to each collected value. */
  lazy val needSaveOrderValue: Boolean = !isOrderCompatible(orderExpressions)

  /**
   * Returns true if the order value may be ambiguous after DISTINCT deduplication, that is, if
   * one distinct value of [[child]] may have more than one order value.
   *
   * @see [[throwDistinctOrderError]] to throw the appropriate error when this returns true
   */
  def hasDistinctOrderAmbiguity: Boolean = needSaveOrderValue

  def throwDistinctOrderError(): Nothing = {
    throw QueryCompilationErrors.functionAndOrderExpressionMismatchError(
      prettyName, child, orderExpressions)
  }

  /**
   * @param value the collected value, already converted with `convertToBufferElement`
   * @return the buffer element for `value`, with the order values of `input` if
   *         [[needSaveOrderValue]]
   */
  protected def toOrderedBufferElement(value: Any, input: InternalRow): Any = {
    if (!needSaveOrderValue) {
      value
    } else {
      val values = new Array[Any](orderKeys.length + 1)
      values(0) = value
      var i = 0
      while (i < orderKeys.length) {
        values(i + 1) = convertToBufferElement(orderKeys(i).eval(input))
        i += 1
      }
      new GenericInternalRow(values)
    }
  }

  @transient private[this] lazy val orderKeys: Array[Expression] =
    orderExpressions.map(_.child).toArray

  /**
   * @return the collected values in a new array, sorted by [[orderExpressions]] if there are any
   */
  protected def sortedValues(buffer: mutable.ArrayBuffer[Any]): Array[Any] = {
    val values = buffer.toArray
    if (orderingFilled) {
      // A stable sort in place, as `sorted` does.
      val objects = values.asInstanceOf[Array[AnyRef]]
      if (!needSaveOrderValue) {
        val ordering = valueOrdering(orderExpressions.head)
        java.util.Arrays.sort(objects, ordering.asInstanceOf[Ordering[AnyRef]])
      } else {
        // Each element is [childValue, orderValue0, orderValue1, ...]: sort by the order values,
        // then keep the child values.
        java.util.Arrays.sort(objects, bufferOrdering.asInstanceOf[Ordering[AnyRef]])
        var i = 0
        while (i < values.length) {
          values(i) = values(i).asInstanceOf[InternalRow].get(0, child.dataType)
          i += 1
        }
      }
    }
    values
  }

  /**
   * @return Ordering of the collected values by `sortOrder`, which handles NULLs only for
   *         RESPECT NULLS. A user-defined type is ordered by its SQL type.
   */
  private[this] def valueOrdering(sortOrder: SortOrder): Ordering[Any] = {
    val ascendingOrdering = TypeUtils.getInterpretedOrdering(sortOrder.dataType)
    val ordering =
      if (sortOrder.direction == Ascending) ascendingOrdering else ascendingOrdering.reverse
    if (!bufferContainsNull) {
      ordering
    } else {
      val nullsFirst = sortOrder.nullOrdering == NullsFirst
      new Ordering[Any] {
        override def compare(x: Any, y: Any): Int = {
          if (x == null) {
            if (y == null) 0 else if (nullsFirst) -1 else 1
          } else if (y == null) {
            if (nullsFirst) 1 else -1
          } else {
            ordering.compare(x, y)
          }
        }
      }
    }
  }

  /**
   * @return Ordering by (orderValue0, orderValue1, ...)
   *         for InternalRow with format [childValue, orderValue0, orderValue1, ...]
   */
  private[this] def bufferOrdering: Ordering[InternalRow] = {
    val bufferSortOrder = orderExpressions.zipWithIndex.map {
      case (originalOrder, i) =>
        originalOrder.copy(
          // first value is the evaluated child so add +1 for order's values
          child = BoundReference(i + 1, originalOrder.dataType, originalOrder.child.nullable)
        )
    }
    new InterpretedOrdering(bufferSortOrder)
  }

  /**
   * Returns true if `someOrder` is empty or orders only by [[child]] itself, so that the buffer
   * can keep the values of [[child]] without their order values.
   *
   * @see [[QueryCompilationErrors.functionAndOrderExpressionMismatchError]]
   * @see [[needSaveOrderValue]]
   */
  private[this] def isOrderCompatible(someOrder: Seq[SortOrder]): Boolean = {
    if (someOrder.isEmpty) {
      return true
    }
    if (someOrder.size == 1 &&
        trimAliases(someOrder.head.child).semanticEquals(trimAliases(child))) {
      return true
    }
    false
  }

  private[this] def orderValuesField: Seq[StructField] = {
    orderExpressions.zipWithIndex.map {
      case (order, i) => StructField(s"sortOrderValue[$i]", order.dataType)
    }
  }

  /** @return the WITHIN GROUP clause for [[sql]], or an empty string if there is no ordering */
  protected def withinGroupSql: String = {
    if (orderingFilled) {
      s" WITHIN GROUP (ORDER BY ${orderExpressions.map(_.sql).mkString(", ")})"
    } else {
      ""
    }
  }
}

/**
 * Collect a list of elements.
 *
 * @param ignoreNulls when true (IGNORE NULLS), null values are excluded from the result array.
 *                    When false (RESPECT NULLS), null values are included in the result array.
 * @param orderExpressions the WITHIN GROUP (ORDER BY ...) ordering of the result array, if any.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(expr)[ WITHIN GROUP (ORDER BY key [ASC | DESC] [NULLS FIRST | NULLS LAST] [,...])] - Collects
    and returns a list of non-unique elements, ordered by key.

    _FUNC_(expr ORDER BY key [ASC | DESC] [NULLS FIRST | NULLS LAST] [,...]) - The same as
    _FUNC_(expr) WITHIN GROUP (ORDER BY key ...).
  """,
  arguments = """
    Arguments:
      * expr - An expression of any type whose values are collected into a list.
      * key - an optional expression for ordering the collected values. Multiple keys can be specified.
        If none are specified, the order of the elements in the result is non-deterministic.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(col) FROM VALUES (1), (2), (1) AS tab(col);
       [1,2,1]
      > SELECT _FUNC_(col) WITHIN GROUP (ORDER BY col DESC) FROM VALUES (1), (2), (1) AS tab(col);
       [2,1,1]
      > SELECT _FUNC_(name) WITHIN GROUP (ORDER BY ts) FROM VALUES ('b', 2), ('c', 3), ('a', 1) AS tab(name, ts);
       ["a","b","c"]
      > SELECT _FUNC_(name ORDER BY ts DESC) FROM VALUES ('b', 2), ('c', 3), ('a', 1) AS tab(name, ts);
       ["c","b","a"]
  """,
  note = """
    * If the order is not specified, the function is non-deterministic because the order of
    collected results depends on the order of the rows which may be non-deterministic after a
    shuffle.
    * If DISTINCT is specified, then expr and key must be the same expression.
  """,
  group = "agg_funcs",
  since = "2.0.0")
// scalastyle:on line.size.limit
case class CollectList(
    child: Expression,
    mutableAggBufferOffset: Int = 0,
    inputAggBufferOffset: Int = 0,
    ignoreNulls: Boolean = true,
    orderExpressions: Seq[SortOrder] = Nil) extends CollectWithOrdering
  with BufferSizeAccountedAggregate {

  def this(child: Expression) = this(child, 0, 0, true)

  override def withOrderingWithinGroup(orderingWithinGroup: Seq[SortOrder]): AggregateFunction =
    copy(orderExpressions = orderingWithinGroup)

  // Buffer can contain nulls when ignoreNulls is false (RESPECT NULLS)
  override protected def bufferContainsNull: Boolean = !ignoreNulls

  override def convertToBufferElement(value: Any): Any = InternalRow.copyValue(value)

  override def update(
      buffer: mutable.ArrayBuffer[Any],
      input: InternalRow): mutable.ArrayBuffer[Any] = {
    // Without an ordering, toOrderedBufferElement only checks a cached flag, as in ListAgg.update.
    val value = child.eval(input)
    if (value != null) {
      val element = toOrderedBufferElement(convertToBufferElement(value), input)
      buffer += element
      if (bufferSizer != null) accountAppended(element, buffer.size)
    } else if (!ignoreNulls) {
      // RESPECT NULLS: preserve null values in result
      val element = toOrderedBufferElement(null, input)
      buffer += element
      if (bufferSizer != null) accountAppended(element, buffer.size)
    }
    buffer
  }

  // Out of line, so that `update` stays as small as without accounting.
  private def accountAppended(element: Any, newSize: Int): Unit =
    addAccountedBufferBytes(bufferSizer.listAppendedBytes(element, newSize))

  override protected def accountedValueType: DataType = bufferElementType

  override protected def accountedValuesMayBeShared: Boolean =
    BufferValueSharing.mayShareValues(child)

  // With needSaveOrderValue, each element is a row of the child value and the order values.
  override protected def accountedFieldsMayBeShared: Array[Boolean] =
    if (!needSaveOrderValue) {
      null
    } else {
      (child +: orderExpressions.map(_.child)).map(BufferValueSharing.mayShareValues).toArray
    }

  override def merge(
      buffer: mutable.ArrayBuffer[Any],
      other: mutable.ArrayBuffer[Any]): mutable.ArrayBuffer[Any] = {
    val sizer = bufferSizer
    if (sizer != null) {
      // In Final mode `other` is a deserialized partial: its values are views into the partial's
      // bytes, which the sizer counts once.
      addAccountedBufferBytes(sizer.listElementsBytes(other, buffer.size))
    }
    super.merge(buffer, other)
  }

  override def withNewMutableAggBufferOffset(newMutableAggBufferOffset: Int): ImperativeAggregate =
    copy(mutableAggBufferOffset = newMutableAggBufferOffset)

  override def withNewInputAggBufferOffset(newInputAggBufferOffset: Int): ImperativeAggregate =
    copy(inputAggBufferOffset = newInputAggBufferOffset)

  override def createAggregationBuffer(): mutable.ArrayBuffer[Any] = mutable.ArrayBuffer.empty

  override def prettyName: String = "collect_list"

  override def eval(buffer: mutable.ArrayBuffer[Any]): Any = {
    new GenericArrayData(sortedValues(buffer))
  }

  override def toString: String = {
    val withinGroupStr = if (orderingFilled) {
      s" within group (order by ${orderExpressions.mkString(", ")})"
    } else {
      ""
    }
    val ignoreNullsStr = if (ignoreNulls) "" else " respect nulls"
    s"$prettyName($child)$withinGroupStr$ignoreNullsStr"
  }

  override def sql(isDistinct: Boolean): String = {
    val distinct = if (isDistinct) "DISTINCT " else ""
    val nullsStr = if (ignoreNulls) "" else " RESPECT NULLS"
    s"$prettyName($distinct${child.sql})$withinGroupSql$nullsStr"
  }

  @transient override lazy val children: Seq[Expression] = child +: orderExpressions

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): CollectList =
    copy(
      child = newChildren.head,
      orderExpressions = newChildren.tail.map(_.asInstanceOf[SortOrder]))
}

/**
 * Collect a set of unique elements.
 *
 * @param ignoreNulls when true (IGNORE NULLS), null values are excluded from the result array.
 *                    When false (RESPECT NULLS), null values are included in the result array.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr) - Collects and returns a set of unique elements.",
  arguments = """
    Arguments:
      * expr - An expression of any type whose values are collected into a set.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(col) FROM VALUES (1), (2), (1) AS tab(col);
       [1,2]
  """,
  note = """
    The function is non-deterministic because the order of collected results depends
    on the order of the rows which may be non-deterministic after a shuffle.
  """,
  group = "agg_funcs",
  since = "2.0.0")
case class CollectSet(
    child: Expression,
    mutableAggBufferOffset: Int = 0,
    inputAggBufferOffset: Int = 0,
    ignoreNulls: Boolean = true)
  extends Collect[mutable.HashSet[Any]] with QueryErrorsBase with UnaryLike[Expression]
  with BufferSizeAccountedAggregate {

  def this(child: Expression) = this(child, 0, 0, true)

  // Buffer can contain nulls when ignoreNulls is false (RESPECT NULLS)
  override protected def bufferContainsNull: Boolean = !ignoreNulls

  override lazy val bufferElementType = child.dataType match {
    case BinaryType | UuidType => ArrayType(ByteType)
    // Float/double are keyed by their bit pattern (see convertToBufferElement), so the
    // buffer holds the integral bits; eval() converts them back to float/double.
    case DoubleType => LongType
    case FloatType => IntegerType
    case other => other
  }

  override def update(
      buffer: mutable.HashSet[Any],
      input: InternalRow): mutable.HashSet[Any] = {
    val value = child.eval(input)
    if (value != null) {
      val sizer = bufferSizer
      val element = convertToBufferElement(value)
      val sizeBefore = if (sizer != null) buffer.size else 0
      buffer += element
      if (sizer != null && buffer.size > sizeBefore) {
        addAccountedBufferBytes(sizer.setAddedBytes(element, buffer.size))
      }
    } else if (!ignoreNulls) {
      // RESPECT NULLS: preserve null value in result
      val sizer = bufferSizer
      if (sizer == null) {
        buffer += null
      } else if (buffer.add(null)) {
        addAccountedBufferBytes(sizer.setAddedBytes(null, buffer.size))
      }
    }
    buffer
  }

  // With collation keys, the buffer keeps CollationKeyedElement wrappers.
  override protected def accountedValueType: DataType =
    if (needsCollationKey) null else bufferElementType

  // A double or float is kept as a new box of its bits (convertToBufferElement), whatever its
  // input shares.
  override protected def accountedValuesMayBeShared: Boolean = child.dataType match {
    case DoubleType | FloatType => false
    case _ => BufferValueSharing.mayShareValues(child)
  }

  override def merge(
      buffer: mutable.HashSet[Any],
      other: mutable.HashSet[Any]): mutable.HashSet[Any] = {
    val sizer = bufferSizer
    if (sizer == null) super.merge(buffer, other) else accountedMerge(buffer, other, sizer)
  }

  // Out of line, so that `merge` stays as small as without accounting. Into an empty buffer (a
  // group's first partial) every value of `other` is new: `++=` adds them all, reusing the hash
  // codes `other` keeps, and one pass counts them in the order the loop below would. Into a
  // non-empty buffer, element by element, so that each value the set adds is counted: the same
  // lookups and inserts as `++=`, which on Scala 2.13 reuses `other`'s hash codes (`add` computes
  // them again) but doesn't grow the table as it adds, so its chains grow instead.
  private def accountedMerge(
      buffer: mutable.HashSet[Any],
      other: mutable.HashSet[Any],
      sizer: BufferElementSizer): mutable.HashSet[Any] = {
    val values = other.iterator
    if (buffer.isEmpty) {
      buffer ++= other
      var newSize = 0
      while (values.hasNext) {
        newSize += 1
        addAccountedBufferBytes(sizer.setMergedBytes(values.next(), newSize))
      }
    } else {
      while (values.hasNext) {
        val value = values.next()
        if (buffer.add(value)) {
          addAccountedBufferBytes(sizer.setMergedBytes(value, buffer.size))
        }
      }
    }
    buffer
  }

  // Non-binary collated inputs (a collated string, or one nested in a struct/array) cannot dedup
  // on the raw value's binary form: e.g. 'foo' and 'FOO' are equal under UTF8_LCASE but binary
  // distinct. For those we store a wrapper in the HashSet keyed on a collation-aware key while
  // keeping the original first-seen value for output. Binary-stable inputs stay on the fast path.
  @transient private lazy val needsCollationKey: Boolean =
    !UnsafeRowUtils.isBinaryStable(child.dataType)

  // Projects a value to its collation- and float-normalized dedup key bytes. injectCollationKey
  // handles collated strings nested at any depth; NormalizeFloatingNumbers folds them in too.
  // Each key gets an array of its own: the projection reuses its buffer, which getBytes returns
  // as it is when the key fills it, and a later key would then overwrite a stored wrapper's key.
  @transient private lazy val collationKeyBytes: Any => Array[Byte] = {
    val ref = BoundReference(0, child.dataType, nullable = true)
    val proj = UnsafeProjection.create(
      Seq(CollationKey.injectCollationKey(NormalizeFloatingNumbers.normalize(ref))))
    (value: Any) => {
      val row = proj(InternalRow(value))
      val key = new Array[Byte](row.getSizeInBytes)
      row.writeToMemory(key, Platform.BYTE_ARRAY_OFFSET)
      key
    }
  }

  @transient private lazy val complexNormalizer: Any => Any = {
    val ref = BoundReference(0, child.dataType, nullable = true)
    val proj = UnsafeProjection.create(NormalizeFloatingNumbers.normalize(ref))
    (value: Any) => InternalRow.copyValue(proj(InternalRow(value)).get(0, child.dataType))
  }

  override def convertToBufferElement(value: Any): Any = if (needsCollationKey) {
    // Store the float-normalized value (not the raw one) so the emitted representative is
    // canonical, matching the complex path below (e.g. -0.0 surfaces as 0.0). normalize is a
    // no-op for pure collated strings, so this only affects nested floats. The dedup key already
    // folds in the same normalization.
    new CollationKeyedElement(collationKeyBytes(value), complexNormalizer(value))
  } else child.dataType match {
    /*
     * collect_set() of binary-backed types should not return duplicate elements,
     * Java byte arrays use referential equality and identity hash codes
     * so we need to use a different catalyst value for arrays
     */
    case BinaryType | UuidType =>
      UnsafeArrayData.fromPrimitiveArray(value.asInstanceOf[Array[Byte]])
    // mutable.HashSet[Any] compares boxed Double/Float with IEEE equality, where NaN != NaN,
    // so normalizing the value alone wouldn't collapse NaNs - keying on doubleToLongBits/
    // floatToIntBits does (and the NORMALIZER step keeps -0.0/0.0 deduped). Complex types
    // instead dedup on a normalized UnsafeRow's binary form.
    case DoubleType =>
      java.lang.Double.doubleToLongBits(
        NormalizeFloatingNumbers.DOUBLE_NORMALIZER(value).asInstanceOf[Double])
    case FloatType =>
      java.lang.Float.floatToIntBits(
        NormalizeFloatingNumbers.FLOAT_NORMALIZER(value).asInstanceOf[Float])
    case dt if NormalizeFloatingNumbers.needNormalize(dt) => complexNormalizer(value)
    case _ => InternalRow.copyValue(value)
  }

  override def eval(buffer: mutable.HashSet[Any]): Any = {
    val array = child.dataType match {
      case BinaryType | UuidType =>
        buffer.iterator.map {
          case null => null
          case v => v.asInstanceOf[ArrayData].toByteArray()
        }.toArray[Any]
      case DoubleType =>
        buffer.iterator.map {
          case null => null
          case v => java.lang.Double.longBitsToDouble(v.asInstanceOf[Long])
        }.toArray[Any]
      case FloatType =>
        buffer.iterator.map {
          case null => null
          case v => java.lang.Float.intBitsToFloat(v.asInstanceOf[Int])
        }.toArray[Any]
      case _ if needsCollationKey =>
        buffer.iterator.map {
          case null => null
          case v => v.asInstanceOf[CollationKeyedElement].value
        }.toArray[Any]
      case _ => buffer.toArray
    }
    new GenericArrayData(array)
  }

  // For the collation-key case the buffer holds wrappers, so serialize the original values (typed
  // as bufferElementType) and re-wrap on deserialize. Recomputing the key on deserialize keeps
  // post-merge dedup collation-aware. Binary-stable inputs use the base implementations unchanged.
  override def serialize(obj: mutable.HashSet[Any]): Array[Byte] = if (!needsCollationKey) {
    super.serialize(obj)
  } else {
    val values = obj.iterator.map {
      case null => null
      case v => v.asInstanceOf[CollationKeyedElement].value
    }
    val array = new GenericArrayData(values.toArray)
    projection.apply(InternalRow.apply(array)).getBytes()
  }

  override def deserialize(bytes: Array[Byte]): mutable.HashSet[Any] = if (!needsCollationKey) {
    super.deserialize(bytes)
  } else {
    val buffer = createAggregationBuffer()
    row.pointTo(bytes, bytes.length)
    row.getArray(0).foreach(bufferElementType, (_, x: Any) =>
      buffer += (if (x == null) null else convertToBufferElement(x)))
    buffer
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    if (FileTypeDeduplicatingAggregates.rejects(child.dataType)) {
      FileTypeDeduplicatingAggregates.mismatch(prettyName, child.dataType)
    } else if (!child.dataType.existsRecursively(_.isInstanceOf[MapType])) {
      TypeCheckResult.TypeCheckSuccess
    } else {
      DataTypeMismatch(
        errorSubClass = "UNSUPPORTED_INPUT_TYPE",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> toSQLType(MapType)
        )
      )
    }
  }

  override def withNewMutableAggBufferOffset(newMutableAggBufferOffset: Int): ImperativeAggregate =
    copy(mutableAggBufferOffset = newMutableAggBufferOffset)

  override def withNewInputAggBufferOffset(newInputAggBufferOffset: Int): ImperativeAggregate =
    copy(inputAggBufferOffset = newInputAggBufferOffset)

  override def prettyName: String = "collect_set"

  override def createAggregationBuffer(): mutable.HashSet[Any] = mutable.HashSet.empty

  override def toString: String = {
    val ignoreNullsStr = if (ignoreNulls) "" else " respect nulls"
    s"$prettyName($child)$ignoreNullsStr"
  }

  override def sql(isDistinct: Boolean): String = {
    val distinct = if (isDistinct) "DISTINCT " else ""
    val nullsStr = if (ignoreNulls) "" else " RESPECT NULLS"
    s"$prettyName($distinct${child.sql})$nullsStr"
  }

  override protected def withNewChildInternal(newChild: Expression): CollectSet =
    copy(child = newChild)
}

/**
 * A collect_set buffer element for non-binary collated inputs. Equality and hashing use the
 * collation-aware key bytes, so collation-equal values (e.g. 'foo' and 'FOO' under UTF8_LCASE)
 * dedup to a single entry, while [[value]] retains the original first-seen value for output.
 */
private[aggregate] class CollationKeyedElement(val key: Array[Byte], val value: Any) {
  override def hashCode(): Int = java.util.Arrays.hashCode(key)

  override def equals(other: Any): Boolean = other match {
    case that: CollationKeyedElement => java.util.Arrays.equals(key, that.key)
    case _ => false
  }
}

/**
 * Collect the distinct union of the elements of an array-typed input across rows.
 *
 * Unlike collect_set, whose input is a scalar and whose output is the set of those scalars,
 * collect_union's input is itself an array and its output is the set of the array's
 * *elements* unioned across all rows. The aggregation buffer holds only the distinct
 * elements (a set), so its size is bounded by the element universe rather than by the
 * number of input rows.
 *
 * Null handling mirrors collect_set: by default (IGNORE NULLS) null elements are dropped.
 * With RESPECT NULLS, one null element is kept, in which case collect_union is equivalent to
 * `array_distinct(flatten(collect_list(arr)))`.
 *
 * @param ignoreNulls when true (IGNORE NULLS, the default), null elements are excluded from
 *                    the result array. When false (RESPECT NULLS), a single null element is
 *                    kept.
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage =
    "_FUNC_(expr) - Collects and returns the distinct union of the elements of array `expr`.",
  arguments = """
    Arguments:
      * expr - An array expression whose elements are collected into a set across rows.
  """,
  examples = """
    Examples:
      > SELECT sort_array(_FUNC_(col)) FROM VALUES (array(1, 2)), (array(2, 3)), (array(1)) AS tab(col);
       [1,2,3]
      > SELECT k, o, sort_array(_FUNC_(col) OVER (PARTITION BY k ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) FROM VALUES (1, 1, array(1, 2)), (1, 2, array(2, 3)), (1, 3, array(1)), (2, 1, array(4)) AS tab(k, o, col) ORDER BY k, o;
       1	1	[1,2]
       1	2	[1,2,3]
       1	3	[1,2,3]
       2	1	[4]
  """,
  note = """
    The function is non-deterministic because the order of collected results depends
    on the order of the rows which may be non-deterministic after a shuffle.

    collect_union can also be used as a window function, e.g.
    `collect_union(expr) OVER (PARTITION BY ...)`. Like collect_set and collect_list, it cannot
    remove rows from its aggregation buffer, so when the lower bound of the window frame moves
    (for example `ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING`), the set is rebuilt from all rows
    in the frame for every output row. Frames that start at UNBOUNDED PRECEDING are updated
    incrementally.
  """,
  group = "agg_funcs",
  since = "4.3.0")
// scalastyle:on line.size.limit line.contains.tab
case class CollectUnion(
    child: Expression,
    mutableAggBufferOffset: Int = 0,
    inputAggBufferOffset: Int = 0,
    ignoreNulls: Boolean = true)
  extends Collect[mutable.HashSet[Any]] with QueryErrorsBase with UnaryLike[Expression] {

  def this(child: Expression) = this(child, 0, 0, true)

  // The input is guarded by checkInputDataTypes to be an ArrayType; this is its element type.
  private lazy val elementType: DataType = child.dataType match {
    case ArrayType(et, _) => et
    case other => other
  }

  // The result array contains a null only when null elements are respected (RESPECT NULLS).
  override protected def bufferContainsNull: Boolean = !ignoreNulls

  // Result is array<elementType>; containsNull is true iff null elements are kept.
  override def dataType: DataType = ArrayType(elementType, containsNull = bufferContainsNull)

  // The buffer stores distinct elements. Mirror CollectSet's keying so equality is correct
  // for float/double (bit pattern) and binary (byte array) element types.
  override lazy val bufferElementType: DataType = elementType match {
    case BinaryType | UuidType => ArrayType(ByteType)
    case DoubleType => LongType
    case FloatType => IntegerType
    case other => other
  }

  @transient private lazy val complexNormalizer: Any => Any = {
    val ref = BoundReference(0, elementType, nullable = true)
    val proj = UnsafeProjection.create(NormalizeFloatingNumbers.normalize(ref))
    (value: Any) => InternalRow.copyValue(proj(InternalRow(value)).get(0, elementType))
  }

  override def convertToBufferElement(value: Any): Any = elementType match {
    // See CollectSet.convertToBufferElement for why binary/float/double are keyed specially.
    case BinaryType | UuidType =>
      UnsafeArrayData.fromPrimitiveArray(value.asInstanceOf[Array[Byte]])
    case DoubleType =>
      java.lang.Double.doubleToLongBits(
        NormalizeFloatingNumbers.DOUBLE_NORMALIZER(value).asInstanceOf[Double])
    case FloatType =>
      java.lang.Float.floatToIntBits(
        NormalizeFloatingNumbers.FLOAT_NORMALIZER(value).asInstanceOf[Float])
    case dt if NormalizeFloatingNumbers.needNormalize(dt) => complexNormalizer(value)
    case _ => InternalRow.copyValue(value)
  }

  // Iterate the input array and add each element to the set. NULL input arrays are skipped;
  // a NULL element is dropped when ignoreNulls (IGNORE NULLS) and kept otherwise (RESPECT
  // NULLS), where the HashSet naturally dedups it to a single null.
  override def update(
      buffer: mutable.HashSet[Any],
      input: InternalRow): mutable.HashSet[Any] = {
    val arr = child.eval(input)
    if (arr != null) {
      arr.asInstanceOf[ArrayData].foreach(elementType, (_, element: Any) =>
        if (element != null) {
          buffer += convertToBufferElement(element)
        } else if (!ignoreNulls) {
          buffer += null
        })
    }
    buffer
  }

  override def eval(buffer: mutable.HashSet[Any]): Any = {
    val array = elementType match {
      case BinaryType | UuidType =>
        buffer.iterator.map {
          case null => null
          case v => v.asInstanceOf[ArrayData].toByteArray()
        }.toArray[Any]
      case DoubleType =>
        buffer.iterator.map {
          case null => null
          case v => java.lang.Double.longBitsToDouble(v.asInstanceOf[Long])
        }.toArray[Any]
      case FloatType =>
        buffer.iterator.map {
          case null => null
          case v => java.lang.Float.intBitsToFloat(v.asInstanceOf[Int])
        }.toArray[Any]
      case _ => buffer.toArray
    }
    new GenericArrayData(array)
  }

  override def checkInputDataTypes(): TypeCheckResult = child.dataType match {
    case ArrayType(et, _) if FileTypeDeduplicatingAggregates.rejects(et) =>
      FileTypeDeduplicatingAggregates.mismatch(prettyName, child.dataType)
    case ArrayType(et, _)
        if !et.existsRecursively(_.isInstanceOf[MapType]) && UnsafeRowUtils.isBinaryStable(et) =>
      TypeCheckResult.TypeCheckSuccess
    case ArrayType(_, _) =>
      DataTypeMismatch(
        errorSubClass = "UNSUPPORTED_INPUT_TYPE",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> (s"${toSQLType(MapType)} " + "or \"COLLATED STRING\"")
        )
      )
    case _ =>
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(ArrayType),
          "inputSql" -> toSQLExpr(child),
          "inputType" -> toSQLType(child.dataType)
        )
      )
  }

  override def withNewMutableAggBufferOffset(newMutableAggBufferOffset: Int): ImperativeAggregate =
    copy(mutableAggBufferOffset = newMutableAggBufferOffset)

  override def withNewInputAggBufferOffset(newInputAggBufferOffset: Int): ImperativeAggregate =
    copy(inputAggBufferOffset = newInputAggBufferOffset)

  override def prettyName: String = "collect_union"

  override def createAggregationBuffer(): mutable.HashSet[Any] = mutable.HashSet.empty

  override def toString: String = {
    val ignoreNullsStr = if (ignoreNulls) "" else " respect nulls"
    s"$prettyName($child)$ignoreNullsStr"
  }

  override def sql(isDistinct: Boolean): String = {
    val distinct = if (isDistinct) "DISTINCT " else ""
    val nullsStr = if (ignoreNulls) "" else " RESPECT NULLS"
    s"$prettyName($distinct${child.sql})$nullsStr"
  }

  override protected def withNewChildInternal(newChild: Expression): CollectUnion =
    copy(child = newChild)
}

/**
 * Collect the top-k elements. This expression is dedicated only for Spark-ML.
 * @param reverse when true, returns the smallest k elements.
 */
case class CollectTopK(
    child: Expression,
    num: Int,
    reverse: Boolean = false,
    mutableAggBufferOffset: Int = 0,
    inputAggBufferOffset: Int = 0) extends Collect[BoundedPriorityQueue[Any]]
  with UnaryLike[Expression] {
  assert(num > 0)

  def this(child: Expression, num: Int) = this(child, num, false, 0, 0)
  def this(child: Expression, num: Int, reverse: Boolean) = this(child, num, reverse, 0, 0)

  def this(child: Expression, num: Expression, reverse: Expression) =
    this(child, CollectTopK.expressionToNum(num), CollectTopK.expressionToReverse(reverse))

  override protected lazy val bufferElementType: DataType = child.dataType
  override protected def convertToBufferElement(value: Any): Any = InternalRow.copyValue(value)

  private def ordering: Ordering[Any] = if (reverse) {
    TypeUtils.getInterpretedOrdering(child.dataType).reverse
  } else {
    TypeUtils.getInterpretedOrdering(child.dataType)
  }

  override def createAggregationBuffer(): BoundedPriorityQueue[Any] =
    new BoundedPriorityQueue[Any](num)(ordering)

  override def eval(buffer: BoundedPriorityQueue[Any]): Any =
    new GenericArrayData(buffer.toArray.sorted(ordering.reverse))

  override def prettyName: String = "collect_top_k"

  override protected def withNewChildInternal(newChild: Expression): CollectTopK =
    copy(child = newChild)

  override def withNewMutableAggBufferOffset(newMutableAggBufferOffset: Int): CollectTopK =
    copy(mutableAggBufferOffset = newMutableAggBufferOffset)

  override def withNewInputAggBufferOffset(newInputAggBufferOffset: Int): CollectTopK =
    copy(inputAggBufferOffset = newInputAggBufferOffset)
}

private[aggregate] object CollectTopK {
  def expressionToReverse(e: Expression): Boolean = e.eval() match {
    case b: Boolean => b
    case _ => throw QueryCompilationErrors.invalidReverseParameter(e)
  }

  def expressionToNum(e: Expression): Int = e.eval() match {
    case l: Long => l.toInt
    case i: Int => i
    case s: Short => s.toInt
    case b: Byte => b.toInt
    case _ => throw QueryCompilationErrors.invalidNumParameter(e)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(expr[, delimiter])[ WITHIN GROUP (ORDER BY key [ASC | DESC] [,...])] - Returns
    the concatenation of non-NULL input values, separated by the delimiter ordered by key.
    If all values are NULL, NULL is returned.

    _FUNC_(expr[, delimiter] ORDER BY key [ASC | DESC] [,...]) - The same as
    _FUNC_(expr[, delimiter]) WITHIN GROUP (ORDER BY key ...).
    """,
  arguments = """
    Arguments:
      * expr - a string or binary expression to be concatenated.
        An expression that evaluates to a string or binary.
      * delimiter - an optional string or binary foldable expression used to separate the input values.
        If NULL, the concatenation will be performed without a delimiter. Default is NULL.
        An expression that evaluates to a string, binary, or null. Must be a constant.
      * key - an optional expression for ordering the input values. Multiple keys can be specified.
        If none are specified, the order of the rows in the result is non-deterministic.
        An expression of any type.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(col) FROM VALUES ('a'), ('b'), ('c') AS tab(col);
       abc
      > SELECT _FUNC_(col) WITHIN GROUP (ORDER BY col DESC) FROM VALUES ('a'), ('b'), ('c') AS tab(col);
       cba
      > SELECT _FUNC_(col, ', ' ORDER BY col DESC) FROM VALUES ('a'), ('b'), ('c') AS tab(col);
       c, b, a
      > SELECT _FUNC_(col) FROM VALUES ('a'), (NULL), ('b') AS tab(col);
       ab
      > SELECT _FUNC_(col) FROM VALUES ('a'), ('a') AS tab(col);
       aa
      > SELECT _FUNC_(DISTINCT col) FROM VALUES ('a'), ('a'), ('b') AS tab(col);
       ab
      > SELECT _FUNC_(col, ', ') FROM VALUES ('a'), ('b'), ('c') AS tab(col);
       a, b, c
      > SELECT _FUNC_(col) FROM VALUES (NULL), (NULL) AS tab(col);
       NULL
  """,
  note = """
    * If the order is not specified, the function is non-deterministic because
    the order of the rows may be non-deterministic after a shuffle.
    * If DISTINCT is specified, then expr and key must be the same expression.
  """,
  group = "agg_funcs",
  since = "4.0.0"
)
// scalastyle:on line.size.limit
case class ListAgg(
    child: Expression,
    delimiter: Expression = Literal(null),
    orderExpressions: Seq[SortOrder] = Nil,
    mutableAggBufferOffset: Int = 0,
    inputAggBufferOffset: Int = 0)
  extends CollectWithOrdering
  with ImplicitCastInputTypes {

  override def withOrderingWithinGroup(orderingWithinGroup: Seq[SortOrder]): AggregateFunction =
    copy(orderExpressions = orderingWithinGroup)

  def this(child: Expression) =
    this(child, Literal(null), Nil, 0, 0)

  def this(child: Expression, delimiter: Expression) =
    this(child, delimiter, Nil, 0, 0)

  override def nullable: Boolean = true

  override def createAggregationBuffer(): mutable.ArrayBuffer[Any] = mutable.ArrayBuffer.empty

  override def withNewMutableAggBufferOffset(newMutableAggBufferOffset: Int): ImperativeAggregate =
    copy(mutableAggBufferOffset = newMutableAggBufferOffset)

  override def withNewInputAggBufferOffset(newInputAggBufferOffset: Int): ImperativeAggregate =
    copy(inputAggBufferOffset = newInputAggBufferOffset)

  override def defaultResult: Option[Literal] = Option(Literal.create(null, dataType))

  override def sql(isDistinct: Boolean): String = {
    val distinct = if (isDistinct) "DISTINCT " else ""
    s"$prettyName($distinct${child.sql}, ${delimiter.sql})$withinGroupSql"
  }

  override def inputTypes: Seq[AbstractDataType] =
    TypeCollection(
      StringTypeWithCollation(supportsTrimCollation = true),
      BinaryType
    ) +:
    TypeCollection(
      StringTypeWithCollation(supportsTrimCollation = true),
      BinaryType,
      NullType
    ) +:
    orderExpressions.map(_ => AnyDataType)

  override def checkInputDataTypes(): TypeCheckResult = {
    val matchInputTypes = super.checkInputDataTypes()
    if (matchInputTypes.isFailure) {
      matchInputTypes
    } else if (!delimiter.foldable) {
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("delimiter"),
          "inputType" -> toSQLType(delimiter.dataType),
          "inputExpr" -> toSQLExpr(delimiter)
        )
      )
    } else if (delimiter.dataType == NullType) {
      // Null is the default empty delimiter so type is not important
      TypeCheckSuccess
    } else {
      TypeUtils.checkForSameTypeInputExpr(child.dataType :: delimiter.dataType :: Nil, prettyName)
    }
  }

  override def eval(buffer: mutable.ArrayBuffer[Any]): Any = {
    if (buffer.nonEmpty) {
      concatSkippingNulls(
        if (orderingFilled) mutable.ArraySeq.make(sortedValues(buffer)) else buffer)
    } else {
      null
    }
  }

  private[this] def concatSkippingNulls(buffer: collection.Seq[Any]): Any = {
    getDelimiterValue match {
      case Right(delimiterValue: Array[Byte]) =>
        val inputs = buffer.filter(_ != null).map(_.asInstanceOf[Array[Byte]])
        ByteArray.concatWS(delimiterValue, inputs.toSeq: _*)
      case Left(delimiterValue: UTF8String) =>
        val inputs = buffer.filter(_ != null).map(_.asInstanceOf[UTF8String])
        UTF8String.concatWs(delimiterValue, inputs.toSeq: _*)
    }
  }

  /**
   * @return Delimiter value or default empty value if delimiter is null. Type respects [[dataType]]
   */
  private[this] def getDelimiterValue: Either[UTF8String, Array[Byte]] = {
    val delimiterValue = delimiter.eval()
    dataType match {
      case _: StringType =>
        Left(
          if (delimiterValue == null) UTF8String.fromString("")
          else delimiterValue.asInstanceOf[UTF8String]
        )
      case _: BinaryType =>
        Right(
          if (delimiterValue == null) ByteArray.EMPTY_BYTE
          else delimiterValue.asInstanceOf[Array[Byte]]
        )
    }
  }

  override def dataType: DataType = child.dataType

  override def update(buffer: ArrayBuffer[Any], input: InternalRow): ArrayBuffer[Any] = {
    val value = child.eval(input)
    if (value != null) {
      buffer += toOrderedBufferElement(convertToBufferElement(value), input)
    }
    buffer
  }

  override protected def convertToBufferElement(value: Any): Any = InternalRow.copyValue(value)

  override def children: Seq[Expression] = child +: delimiter +: orderExpressions

  /**
   * Returns true if the order value may be ambiguous after DISTINCT deduplication.
   *
   * For LISTAGG(DISTINCT child) WITHIN GROUP (ORDER BY order_expr), correctness requires
   * a functional dependency (child -> order_expr, where equality is defined by GROUP BY
   * semantics): each distinct child value must map to exactly one order value. Otherwise,
   * after deduplication on child, the order value is ambiguous.
   *
   * When child = Cast(order_expr, T) where T is STRING or BINARY (LISTAGG's accepted input
   * types), the functional dependency (child -> order_expr) is satisfied since casting to
   * string/binary is injective for the types we allow. However, the cast must also be
   * equality-preserving (order_expr -> child): GROUP BY-equal order values must produce
   * GROUP BY-equal child values. Otherwise, the DISTINCT rewrite (which groups by child) may
   * split values that should be in the same group, causing over-counting.
   * For example, Float/Double violate this because -0.0 and 0.0 are GROUP BY-equal but cast
   * to different strings. This is checked by [[isCastEqualityPreserving]] and
   * [[isCastTargetEqualityPreserving]].
   *
   * Currently only detects these conditions for Cast.
   * TODO(SPARK-55718): extend to detect other functional dependencies.
   *
   * Returns false when the order expression matches the child (i.e., [[needSaveOrderValue]]
   * is false). Otherwise, the behavior depends on the
   * [[SQLConf.LISTAGG_ALLOW_DISTINCT_CAST_WITH_ORDER]] config:
   *  - If enabled, delegates to [[checkOrderValueDeterminism]] to determine whether the
   *    order value is uniquely determined by the child.
   *  - If disabled, any mismatch is considered ambiguous.
   *
   * @return true if ambiguity exists, false if the order value is deterministic
   * @see [[throwDistinctOrderError]] to throw the appropriate error when this returns true
   */
  override def hasDistinctOrderAmbiguity: Boolean = {
    needSaveOrderValue && {
      if (SQLConf.get.listaggAllowDistinctCastWithOrder) {
        checkOrderValueDeterminism match {
          case OrderDeterminismResult.Deterministic => false
          case _ => true
        }
      } else {
        true
      }
    }
  }

  override def throwDistinctOrderError(): Nothing = {
    if (SQLConf.get.listaggAllowDistinctCastWithOrder) {
      checkOrderValueDeterminism match {
        case OrderDeterminismResult.NonDeterministicMismatch =>
          throwFunctionAndOrderExpressionMismatchError()
        case OrderDeterminismResult.NonDeterministicCast(inputType, castType) =>
          throwFunctionAndOrderExpressionUnsafeCastError(inputType, castType)
        case OrderDeterminismResult.Deterministic =>
          throw SparkException.internalError(
            "ListAgg.throwDistinctOrderError should not be called when the cast is safe")
      }
    } else {
      throwFunctionAndOrderExpressionMismatchError()
    }
  }

  private def throwFunctionAndOrderExpressionMismatchError() = {
    throw QueryCompilationErrors.functionAndOrderExpressionMismatchError(
      prettyName, child, orderExpressions)
  }

  private def throwFunctionAndOrderExpressionUnsafeCastError(
      inputType: DataType, castType: DataType) = {
    throw QueryCompilationErrors.functionAndOrderExpressionUnsafeCastError(
      prettyName, inputType, castType)
  }

  /**
   * Checks whether the order value is uniquely determined by the child value.
   *
   * Currently only handles the case where child = Cast(order_expr, T). If the cast is
   * equality-preserving, the order value is deterministic (each child string maps back to
   * exactly one original value). Otherwise, returns
   * [[OrderDeterminismResult.NonDeterministicMismatch]].
   *
   * @see [[hasDistinctOrderAmbiguity]]
   */
  private def checkOrderValueDeterminism: OrderDeterminismResult = {
    if (orderExpressions.size != 1) return OrderDeterminismResult.NonDeterministicMismatch
    child match {
      case Cast(castChild, castType, _, _)
        if trimAliases(orderExpressions.head.child).semanticEquals(trimAliases(castChild)) =>
          if (isCastEqualityPreserving(castChild.dataType) &&
              isCastTargetEqualityPreserving(castType)) {
            OrderDeterminismResult.Deterministic
          } else {
            OrderDeterminismResult.NonDeterministicCast(castChild.dataType, castType)
          }
      case _ => OrderDeterminismResult.NonDeterministicMismatch
    }
  }

  /**
   * Returns true if casting `dt` to string/binary preserves equality semantics: values that
   * are GROUP BY-equal must cast to equal results, and different results must imply different
   * original values. Types like Float/Double are unsafe because IEEE 754 negative zero (-0.0)
   * and positive zero (0.0) are equal but produce different string representations.
   *
   * @see [[checkOrderValueDeterminism]]
   */
  private def isCastEqualityPreserving(dt: DataType): Boolean = dt match {
    case _: IntegerType | LongType | ShortType | ByteType => true
    case _: DecimalType => true
    case _: DateType | TimestampNTZType | _: TimestampNTZNanosType => true
    case _: TimeType => true
    case _: CalendarIntervalType => true
    case _: YearMonthIntervalType => true
    case _: DayTimeIntervalType => true
    case BooleanType => true
    case BinaryType => true
    case st: StringType => st.isUTF8BinaryCollation
    case _: DoubleType | FloatType => false
    // During DST fall-back, two distinct UTC epochs can format to the same local time string
    // because the default format omits the timezone offset. NTZ types are safe (use UTC).
    case _: TimestampType | _: TimestampLTZNanosType => false
    case _ => false
  }

  /**
   * Returns true if the cast target type preserves equality semantics for DISTINCT
   * deduplication. A non-binary-equality collation on the target [[StringType]] can cause
   * different source values to become equal after casting (e.g., "ABC" and "abc" are different
   * under UTF8_BINARY but equal under UTF8_LCASE).
   *
   * @see [[checkOrderValueDeterminism]]
   */
  private def isCastTargetEqualityPreserving(dt: DataType): Boolean = dt match {
    case st: StringType => st.isUTF8BinaryCollation
    case BinaryType => true
    case _ => false
  }

  /**
   * Result of checking whether the order value is uniquely determined by the child value
   * after DISTINCT deduplication. Currently only handles Cast.
   */
  private sealed trait OrderDeterminismResult

  private object OrderDeterminismResult {
    /** The order value is uniquely determined by the child value. */
    case object Deterministic extends OrderDeterminismResult

    /** Non-deterministic: cannot establish a child -> order functional dependency. */
    case object NonDeterministicMismatch extends OrderDeterminismResult

    /** Non-deterministic: the cast does not preserve equality semantics. */
    case class NonDeterministicCast(
        inputType: DataType,
        castType: DataType) extends OrderDeterminismResult
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(
      child = newChildren.head,
      delimiter = newChildren(1),
      orderExpressions = newChildren
        .drop(2)
        .map(_.asInstanceOf[SortOrder])
    )
}

/**
 * FILE defines no equality, so the aggregates that deduplicate their input by value (collect_set,
 * collect_union, mode, pandas_mode, the aggregate behind `df.stat.freqItems` and any DISTINCT
 * aggregate) and the ones that hash it (approx_count_distinct) reject it. Deduplicating a FILE by
 * value would compare its whole physical row (uri, offset, size, content_type, checksum and
 * inline), so two references to the same file could count as different values. Hashing a non-null
 * FILE already fails at run time with UNSUPPORTED_DATATYPE, so where the plan hashes the value, as
 * approx_count_distinct does and a DISTINCT aggregate does when it shuffles by the value, the
 * check moves that failure to analysis and also rejects all-null input, over which these
 * aggregates used to run (approx_count_distinct returned 0).
 */
private[sql] object FileTypeDeduplicatingAggregates {
  def rejects(inputType: DataType): Boolean =
    inputType.existsRecursively(_.isInstanceOf[FileType])

  /** The error these aggregates raise for a FILE input. */
  def mismatch(prettyName: String, inputType: DataType): DataTypeMismatch =
    DataTypeMismatch(
      errorSubClass = "UNSUPPORTED_INPUT_TYPE",
      messageParameters = Map(
        "functionName" -> toSQLId(prettyName),
        "dataType" -> toSQLType(inputType)))

  /**
   * Matches a DISTINCT aggregate with an input that holds a FILE and returns its error. Both the
   * fixed-point (CheckAnalysis) and the single-pass (AggregateExpressionResolver) analyzer reject
   * the aggregate with it.
   */
  object RejectedDistinct {
    def unapply(expression: Expression): Option[DataTypeMismatch] = expression match {
      case aggregate: AggregateExpression if aggregate.isDistinct =>
        aggregate.aggregateFunction.children.find(child => rejects(child.dataType)).map {
          fileInput => mismatch(aggregate.aggregateFunction.prettyName, fileInput.dataType)
        }
      case _ => None
    }
  }
}
