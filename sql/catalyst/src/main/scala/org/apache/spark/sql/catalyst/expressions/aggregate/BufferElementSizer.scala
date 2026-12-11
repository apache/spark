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

import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeArrayData, UnsafeMapData, UnsafeRow}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{BinaryView, CalendarInterval, TimestampNanosVal, UTF8String, VariantVal}
import org.apache.spark.util.{SizeEstimator, Utils}

/**
 * Sizes the elements kept in a collect_list or collect_set buffer, as a lower bound on the heap
 * bytes they retain.
 *  - An element counts its own object and the array that backs it (a UTF8String's, BinaryView's
 *    (GEOMETRY, GEOGRAPHY), UnsafeRow's, UnsafeArrayData's or UnsafeMapData's base). A backing
 *    array shared with the previous element is counted once: the elements of one deserialized
 *    partial buffer are views into that partial's bytes.
 *  - A VARIANT counts its object and its value and metadata arrays. A decimal counts its object
 *    and, when it keeps a BigDecimal (as those of more than 18 digits do), the BigDecimal's
 *    objects and the BigInteger it keeps. An interval (CalendarInterval) or a nanosecond
 *    timestamp counts its object.
 *  - A copied GenericInternalRow, GenericArrayData or ArrayBasedMapData (a struct, array or map
 *    built by an expression) counts its object, its value array and the values it owns.
 *  - Count 0: boxed values the JVM caches (small integers, up to the Integer cache's top for ints,
 *    and booleans), values of classes not listed in `shellBytes`, and generic rows, arrays and
 *    maps nested `MaxDepth` or more levels deep, with everything they hold: an ArrayBasedMapData
 *    takes two levels (itself, then its key and value arrays) and a CollationKeyedElement one. A
 *    value in the unsafe format counts its whole backing array at any depth. With
 *    `sharedUpdateValues`, values added by `update` also count 0 for the objects the aggregate
 *    doesn't copy (boxed numbers, decimals, binary, variants, intervals, nanosecond timestamps),
 *    at any depth: other rows may reference the same objects (see [[BufferValueSharing]]).
 *    `sharedUpdateFields`, when set, takes the place of `sharedUpdateValues` for the rows that
 *    `update` adds, field by field: an ordered collect_list keeps rows of its collected value and
 *    its order values, which expressions with different sharing produce.
 *  - Containers: an ArrayBuffer's slot for each value beyond its first 16 (its spare capacity is
 *    not counted), and a hash set's node for each value it adds (Scala 2.13's mutable.HashSet has
 *    one per value) and, for each value it adds beyond its first 14 (see `setAddedBytes`), 4/3
 *    table slots, the least table per value that adding with `+=` or `add` leaves. While
 *    accounting, collect_set merges into a non-empty buffer with `add`, so that it counts each
 *    value the set adds: Scala 2.13's `++=` of a mutable.HashSet sizes the table for the added set
 *    alone and doesn't grow it as it adds. Into an empty buffer, where every value is new, it
 *    merges with `++=`, which sizes the table for all of them (at least 4/3 slots per value), and
 *    counts each value in one pass. The empty buffer itself is not counted.
 *  - It fails open: once sizing a value throws, that value and every later one count 0, and the
 *    aggregation goes on unaffected. A collect_list merge sizes the partial buffer in one call, so
 *    there the whole partial counts 0, its slots and the values before the failing one included.
 */
private[sql] final class BufferElementSizer(
    valueType: DataType,
    sharedUpdateValues: Boolean = false,
    sharedUpdateFields: Array[Boolean] = null) {
  import BufferElementSizer._

  // The backing array counted last; consecutive elements of one partial share it.
  private[this] var lastBase: AnyRef = _

  // Set once a value fails to size.
  private[this] var failed = false

  // How the values of `valueType` are sized: a value of a boxed primitive type doesn't reference
  // a backing array, and one of a fixed-size type that the JVM never caches has a constant size.
  private[this] val sizing: Int = valueType match {
    case LongType | TimestampType | TimestampNTZType | _: DayTimeIntervalType => BoxedLong
    case IntegerType | DateType | _: YearMonthIntervalType => BoxedInt
    case DoubleType | FloatType => BoxedUncached
    case _ => Generic
  }
  private[this] val uncachedBytes: Long = valueType match {
    case DoubleType => boxedDouble
    case FloatType => boxedFloat
    case _ => 0L
  }

  /**
   * The bytes a value appended with `+=` to an ArrayBuffer, which now holds `newSize` values,
   * adds: the value and, beyond the empty buffer's 16 slots, its slot.
   */
  def listAppendedBytes(value: Any, newSize: Int): Long = if (failed) 0L else try {
    (if (newSize > 16) pointerSize else 0L) + updatedValueBytes(value)
  } catch {
    case NonFatal(e) => failedToSize(e)
  }

  /**
   * The bytes the values merged with `++=` into an ArrayBuffer that held `oldSize` values add: the
   * values, and their slots beyond the first 16 (the empty buffer's).
   */
  def listElementsBytes(values: mutable.ArrayBuffer[Any], oldSize: Int): Long =
    if (failed) 0L else try {
      elementsBytes(values, oldSize)
    } catch {
      case NonFatal(e) => failedToSize(e)
    }

  /**
   * The bytes a value added to a mutable.HashSet with `+=`, which now holds `newSize` values,
   * adds: its node, the value, and its share of the table's growth. `+=` keeps more than 4/3 table
   * slots per value. The empty set's table holds 12 values in Scala 2.13 and 14 in 2.12, so the
   * table share counts from the 15th value.
   */
  def setAddedBytes(value: Any, newSize: Int): Long = if (failed) 0L else try {
    setNodeBytes(newSize) + updatedValueBytes(value)
  } catch {
    case NonFatal(e) => failedToSize(e)
  }

  /**
   * The bytes a value of a deserialized partial buffer, which a merge added to a mutable.HashSet
   * that now holds `newSize` values, adds: as `setAddedBytes`, for a value that `update` didn't
   * make (a partial's values are new, so `sharedUpdateValues` doesn't apply).
   */
  def setMergedBytes(value: Any, newSize: Int): Long = if (failed) 0L else try {
    setNodeBytes(newSize) + valueBytes(value)
  } catch {
    case NonFatal(e) => failedToSize(e)
  }

  private def failedToSize(e: Throwable): Long = {
    failed = true
    logSizingFailure(e)
    0L
  }

  private def setNodeBytes(newSize: Int): Long =
    setNodeSize + (if (newSize > 14) setTableShare else 0L)

  private def elementsBytes(values: mutable.ArrayBuffer[Any], oldSize: Int): Long = {
    val n = values.length
    val slots = math.max(0L, oldSize.toLong + n - 16) - math.max(0L, oldSize.toLong - 16)
    if (sizing == BoxedLong || sizing == BoxedInt || sizing == BoxedUncached) {
      // Count the boxes the JVM doesn't share, without dispatching on each value. A null value
      // (RESPECT NULLS) takes only its slot.
      var boxes = 0
      var i = 0
      if (sizing == BoxedUncached) {
        while (i < n) {
          if (values(i) != null) boxes += 1
          i += 1
        }
        slots * pointerSize + boxes * uncachedBytes
      } else if (sizing == BoxedLong) {
        while (i < n) {
          val value = values(i)
          if (value != null) {
            val l = value.asInstanceOf[java.lang.Long].longValue
            if (l < BoxCacheLow || l > FixedBoxCacheHigh) boxes += 1
          }
          i += 1
        }
        slots * pointerSize + boxes * boxed8
      } else {
        val cacheHigh = integerCacheHigh
        while (i < n) {
          val value = values(i)
          if (value != null) {
            val v = value.asInstanceOf[java.lang.Integer].intValue
            if (v < BoxCacheLow || v > cacheHigh) boxes += 1
          }
          i += 1
        }
        slots * pointerSize + boxes * boxed4
      }
    } else {
      var bytes = slots * pointerSize
      var i = 0
      while (i < n) {
        bytes += valueBytes(values(i))
        i += 1
      }
      bytes
    }
  }

  private def valueBytes(value: Any): Long = sizing match {
    case BoxedLong =>
      if (value == null) 0L else boxedLongBytes(value.asInstanceOf[java.lang.Long].longValue)
    case BoxedInt =>
      if (value == null) 0L else boxedIntBytes(value.asInstanceOf[java.lang.Integer].intValue)
    case BoxedUncached => if (value == null) 0L else uncachedBytes
    case _ => genericValueBytes(value)
  }

  // A value added by `update`: copied, except for the objects that `sharedUpdateValues` covers,
  // or, in a row whose fields `sharedUpdateFields` covers, those that its field's setting covers.
  private def updatedValueBytes(value: Any): Long = value match {
    case row: GenericInternalRow if sharedUpdateFields != null => updatedRowBytes(row)
    case _ if !sharedUpdateValues => valueBytes(value)
    case _ if sizing == Generic => genericValueBytes(value, countUncopied = false)
    case _ => 0L
  }

  // As shellBytes sizes a generic row (which has no backing array), each field counting the
  // uncopied objects unless its setting in `sharedUpdateFields` says other rows may share them.
  private def updatedRowBytes(row: GenericInternalRow): Long = {
    var bytes = genericRowShell + referenceArrayBytes(row.numFields)
    var i = 0
    while (i < row.numFields) {
      bytes += ownedBytes(row.values(i), 1, countUncopied = !sharedUpdateFields(i))
      i += 1
    }
    bytes
  }

  private def genericValueBytes(value: Any, countUncopied: Boolean = true): Long = {
    val base = baseOf(value)
    val baseBytes = if (base != null && (base ne lastBase)) {
      lastBase = base
      arrayBytes(base)
    } else {
      0L
    }
    shellBytes(value, 0, countUncopied) + baseBytes
  }
}

private[sql] object BufferElementSizer extends Logging {
  private val Generic = 0
  private val BoxedLong = 1
  private val BoxedInt = 2
  private val BoxedUncached = 3

  // JVM layout, read once per JVM from the JVM's own field and array offsets (SizeEstimator's
  // layout helpers): exact with compressed oops on or off and with compact object headers.
  private lazy val pointerSize: Long = SizeEstimator.referenceSize
  private def shellOf(cls: Class[_]): Long = SizeEstimator.shallowSize(cls)
  private lazy val byteArrays = SizeEstimator.arrayLayout(classOf[Array[Byte]])
  private lazy val intArrays = SizeEstimator.arrayLayout(classOf[Array[Int]])
  private lazy val longArrays = SizeEstimator.arrayLayout(classOf[Array[Long]])
  private lazy val referenceArrays = SizeEstimator.arrayLayout(classOf[Array[AnyRef]])

  private lazy val utf8StringShell: Long = shellOf(classOf[UTF8String])
  private lazy val unsafeRowShell: Long = shellOf(classOf[UnsafeRow])
  private lazy val unsafeArrayShell: Long = shellOf(classOf[UnsafeArrayData])
  // An UnsafeMapData allocates its key and value arrays' objects.
  private lazy val unsafeMapShell: Long = shellOf(classOf[UnsafeMapData]) + 2 * unsafeArrayShell
  private lazy val decimalShell: Long = shellOf(classOf[Decimal])
  private lazy val scalaBigDecimalShell: Long = shellOf(classOf[BigDecimal])
  private lazy val javaBigDecimalShell: Long = shellOf(classOf[java.math.BigDecimal])
  private lazy val bigIntegerShell: Long = shellOf(classOf[java.math.BigInteger])
  private lazy val variantShell: Long = shellOf(classOf[VariantVal])
  private lazy val binaryViewShell: Long = shellOf(classOf[BinaryView])
  private lazy val calendarIntervalShell: Long = shellOf(classOf[CalendarInterval])
  private lazy val timestampNanosShell: Long = shellOf(classOf[TimestampNanosVal])
  private lazy val boxed8: Long = shellOf(classOf[java.lang.Long])
  private lazy val boxed4: Long = shellOf(classOf[java.lang.Integer])
  private lazy val boxed2: Long = shellOf(classOf[java.lang.Short])
  private lazy val boxedDouble: Long = shellOf(classOf[java.lang.Double])
  private lazy val boxedFloat: Long = shellOf(classOf[java.lang.Float])
  private lazy val genericRowShell: Long = shellOf(classOf[GenericInternalRow])
  private lazy val genericArrayShell: Long = shellOf(classOf[GenericArrayData])
  private lazy val mapDataShell: Long = shellOf(classOf[ArrayBasedMapData])
  private lazy val collationKeyedShell: Long = shellOf(classOf[CollationKeyedElement])
  // The per-element node of Scala 2.13's mutable.HashSet; Scala 2.12's has none.
  private lazy val setNodeSize: Long =
    Try(Utils.classForName[AnyRef]("scala.collection.mutable.HashSet$Node", initialize = false))
      .map(shellOf).getOrElse(0L)

  // A table slot per 3/4 value: the highest density (fewest slots per value) a mutable.HashSet
  // grown by `+=` has (load factor 0.75 in Scala 2.13, 0.45 in 2.12), rounded down.
  private lazy val setTableShare: Long = pointerSize * 4 / 3

  // The bounds of the boxes that Long.valueOf, Short.valueOf and Integer.valueOf share. The Long
  // and Short caches are fixed. The Integer cache ends at FixedBoxCacheHigh unless
  // -XX:AutoBoxCacheMax (or java.lang.Integer.IntegerCache.high) raises its top, so the top is
  // found as the largest value whose box valueOf returns twice.
  private final val BoxCacheLow = -128
  private final val FixedBoxCacheHigh = 127
  private lazy val integerCacheHigh: Int = {
    var low = FixedBoxCacheHigh
    var high = Int.MaxValue
    while (low < high) {
      val mid = low + (high - low + 1) / 2
      if (Integer.valueOf(mid) eq Integer.valueOf(mid)) low = mid else high = mid - 1
    }
    low
  }

  /**
   * Reads the JVM layout, once per JVM and before the first accounted row, and tells whether it
   * could: without it no buffer is accounted, and the operator keeps only its entry-count
   * threshold.
   */
  def loadJvmLayout(): Boolean = jvmLayoutLoaded

  private lazy val jvmLayoutLoaded: Boolean = try {
    readJvmLayout()
    true
  } catch {
    case e @ (NonFatal(_) | _: LinkageError) =>
      logWarning(log"Can't read the JVM layout that buffer size accounting needs, so " +
        log"${MDC(LogKeys.CONFIG, SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD.key)} " +
        log"has no effect in this JVM", e)
      false
  }

  private def readJvmLayout(): Long = pointerSize + byteArrays.size(0) + intArrays.size(0) +
    longArrays.size(0) + referenceArrays.size(0) + utf8StringShell + unsafeRowShell +
    unsafeArrayShell + unsafeMapShell + decimalShell + scalaBigDecimalShell +
    javaBigDecimalShell + bigIntegerShell + variantShell + binaryViewShell +
    calendarIntervalShell + timestampNanosShell + boxed8 + boxed4 + boxed2 + boxedDouble +
    boxedFloat + genericRowShell + genericArrayShell + mapDataShell + collationKeyedShell +
    setNodeSize + setTableShare + integerCacheHigh

  // Every task that fails to size the same kind of value would log the same.
  private val sizingFailureLogged = new AtomicBoolean(false)

  private[aggregate] def logSizingFailure(e: Throwable): Unit = {
    if (sizingFailureLogged.compareAndSet(false, true)) {
      logWarning(log"Buffer size accounting failed to size a value: the value (or, in a " +
        log"collect_list merge, its whole partial buffer) and the later values of its " +
        log"aggregate in the task count 0. Logged once per JVM.", e)
    }
  }

  private def boxedLongBytes(l: Long): Long =
    if (l >= BoxCacheLow && l <= FixedBoxCacheHigh) 0L else boxed8
  private def boxedIntBytes(i: Int): Long =
    if (i >= BoxCacheLow && i <= integerCacheHigh) 0L else boxed4

  // Nesting deeper than this counts 0, which keeps the cost of sizing a value proportional to the
  // copy the aggregate made of it.
  private val MaxDepth = 16

  private def referenceArrayBytes(length: Int): Long = referenceArrays.size(length)

  /**
   * Whether a decimal keeps a BigDecimal, rather than being compact (a long). One that keeps it
   * returns it from `toJavaBigDecimal` and `toBigDecimal`, and a compact one makes a new one each
   * time: always from `toBigDecimal`, and from `toJavaBigDecimal` apart from the JVM's constants
   * (0, and 1 to 10 at scale 0). So two reads of each that return one object show that it keeps
   * it. `toJavaBigDecimal` goes first because a compact decimal's is a single object.
   */
  private def keepsBigDecimal(d: Decimal): Boolean =
    (d.toJavaBigDecimal eq d.toJavaBigDecimal) && (d.toBigDecimal eq d.toBigDecimal)

  /**
   * A decimal's bytes: its object and, when it keeps a BigDecimal (not compact), the scala and
   * java BigDecimal objects and the BigInteger the java one keeps, if it keeps one. The decimals
   * that UnsafeRow and UnsafeArrayData getters return for more than 18 digits keep a new
   * BigDecimal of a new BigInteger (`UnsafeRow.getDecimal`), whatever the value. A BigDecimal
   * returns the BigInteger it keeps from `unscaledValue`, and makes a new one each time when it
   * keeps a long instead, so two reads that return one object show that it keeps it; a BigInteger
   * of up to 5 bits can be a JVM-wide constant, and counts 0. Its int array holds at least its
   * bit length.
   */
  private def decimalBytes(d: Decimal): Long = {
    if (!keepsBigDecimal(d)) {
      decimalShell
    } else {
      val javaDecimal = d.toJavaBigDecimal
      val unscaled = javaDecimal.unscaledValue
      val bits = unscaled.bitLength
      val bigInteger = if (bits > 5 && (unscaled eq javaDecimal.unscaledValue)) {
        bigIntegerShell + intArrays.size((bits + 31) / 32)
      } else {
        0L
      }
      decimalShell + scalaBigDecimalShell + javaBigDecimalShell + bigInteger
    }
  }

  private def arrayBytes(base: AnyRef): Long = base match {
    case bytes: Array[Byte] => byteArrays.size(bytes.length)
    case longs: Array[Long] => longArrays.size(longs.length)
    case _ => 0L
  }

  private def baseOf(value: Any): AnyRef = value match {
    case s: UTF8String => s.getBaseObject
    case r: UnsafeRow => r.getBaseObject
    case a: UnsafeArrayData => a.getBaseObject
    case m: UnsafeMapData => m.getBaseObject
    case v: BinaryView => v.getBaseObject
    case _ => null
  }

  // The bytes of a value that a copied generic container owns: itself and its backing array.
  private def ownedBytes(value: Any, depth: Int, countUncopied: Boolean): Long = {
    val base = baseOf(value)
    shellBytes(value, depth, countUncopied) + (if (base != null) arrayBytes(base) else 0L)
  }

  // With `countUncopied` false, the objects that copying a value doesn't copy (`isUncopied`)
  // count 0. The classes that InternalRow.copyValue copies match first.
  private def shellBytes(value: Any, depth: Int, countUncopied: Boolean): Long = value match {
    case null => 0L
    case _: UTF8String => utf8StringShell
    case _: UnsafeRow => unsafeRowShell
    case _: UnsafeArrayData => unsafeArrayShell
    case _: UnsafeMapData => unsafeMapShell
    case _: BinaryView => binaryViewShell
    case _ if !countUncopied && isUncopied(value) => 0L
    case bytes: Array[Byte] => arrayBytes(bytes)
    case l: java.lang.Long => boxedLongBytes(l)
    case i: java.lang.Integer => boxedIntBytes(i)
    case s: java.lang.Short => if (s >= BoxCacheLow && s <= FixedBoxCacheHigh) 0L else boxed2
    case _: java.lang.Double => boxedDouble
    case _: java.lang.Float => boxedFloat
    case d: Decimal => decimalBytes(d)
    // UnsafeRow.getVariant and UnsafeArrayData.getVariant copy both arrays.
    case v: VariantVal => variantShell + arrayBytes(v.getValue) + arrayBytes(v.getMetadata)
    case _: CalendarInterval => calendarIntervalShell
    case _: TimestampNanosVal => timestampNanosShell
    case e: CollationKeyedElement =>
      // CollectSet.convertToBufferElement makes the wrapper and its key (collationKeyBytes), and
      // complexNormalizer copies the value.
      collationKeyedShell + arrayBytes(e.key) + ownedBytes(e.value, depth + 1, countUncopied)
    case _ if depth >= MaxDepth => 0L
    case r: GenericInternalRow =>
      var bytes = genericRowShell + referenceArrayBytes(r.numFields)
      var i = 0
      while (i < r.numFields) {
        bytes += ownedBytes(r.values(i), depth + 1, countUncopied)
        i += 1
      }
      bytes
    case a: GenericArrayData =>
      var bytes = genericArrayShell + referenceArrayBytes(a.array.length)
      var i = 0
      while (i < a.array.length) {
        bytes += ownedBytes(a.array(i), depth + 1, countUncopied)
        i += 1
      }
      bytes
    case m: ArrayBasedMapData =>
      mapDataShell + ownedBytes(m.keyArray, depth + 1, countUncopied) +
        ownedBytes(m.valueArray, depth + 1, countUncopied)
    case _ => 0L
  }

  /**
   * Whether `value` is one of the objects InternalRow.copyValue keeps as it is (its `case _`)
   * and the sizer sizes: they are the ones that a value's input may share.
   */
  private[sql] def isUncopied(value: Any): Boolean = value match {
    case _: Array[Byte] | _: java.lang.Number | _: Decimal | _: VariantVal | _: CalendarInterval |
        _: TimestampNanosVal => true
    case _ => false
  }

  /** The bytes of a copy of `row` (a hash map's grouping key): its object and its bytes. */
  def copiedUnsafeRowBytes(row: UnsafeRow): Long =
    unsafeRowShell + byteArrays.size(row.getSizeInBytes)
}
