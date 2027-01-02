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

package org.apache.spark.sql.catalyst.util

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.OrderUtils
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.array.ByteArrayMethods

/**
 * A builder of [[ArrayBasedMapData]], which fails if a null map key is detected, and removes
 * duplicated map keys w.r.t. the last wins policy.
 */
class ArrayBasedMapBuilder(keyType: DataType, valueType: DataType) extends Serializable {
  assert(!keyType.existsRecursively(_.isInstanceOf[MapType]), "key of map cannot be/contain map")

  private val hashesKeys = ArrayBasedMapBuilder.hashesKeys(keyType)

  // The values are boxed, so that `putIfAbsent` returns null for an absent key, see `put`.
  private lazy val keyToIndex: java.util.Map[Any, java.lang.Integer] = if (hashesKeys) {
    new java.util.HashMap[Any, java.lang.Integer]()
  } else {
    new java.util.TreeMap[Any, java.lang.Integer](TypeUtils.getInterpretedOrdering(keyType))
  }

  // TODO: specialize it
  private lazy val keys = mutable.ArrayBuffer.empty[Any]
  private lazy val values = mutable.ArrayBuffer.empty[Any]

  // The most keys the builder has held, see `reset`.
  private var largestSize = 0

  private lazy val keyGetter = InternalRow.getAccessor(keyType)
  private lazy val valueGetter = InternalRow.getAccessor(valueType)

  private val mapKeyDedupPolicy = SQLConf.get.getConf(SQLConf.MAP_KEY_DEDUP_POLICY)

  private lazy val keyNormalizer: Any => Any =
    ArrayBasedMapBuilder.keyNormalizerOpt(keyType).getOrElse[Any => Any](identity)

  // Whether `keyNormalizer` changed a key, such as -0.0 to 0.0. It compares the bits, since
  // -0.0 == 0.0.
  private lazy val isChangedByNormalizer: (Any, Any) => Boolean = keyType match {
    case FloatType => (key, normalized) =>
      java.lang.Float.floatToRawIntBits(key.asInstanceOf[Float]) !=
        java.lang.Float.floatToRawIntBits(normalized.asInstanceOf[Float])
    case DoubleType => (key, normalized) =>
      java.lang.Double.doubleToRawLongBits(key.asInstanceOf[Double]) !=
        java.lang.Double.doubleToRawLongBits(normalized.asInstanceOf[Double])
    case _ => (_, _) => false
  }

  // Whether `put` has changed a key by normalizing it since the last reset.
  private var hasNormalizedKey = false

  def put(key: Any, value: Any): Unit = {
    if (key == null) {
      throw QueryExecutionErrors.nullAsMapKeyNotAllowedError()
    }

    val keyNormalized = keyNormalizer(key)
    hasNormalizedKey ||= isChangedByNormalizer(key, keyNormalized)
    // A new key past the size limit must not enter the index, so only a full builder looks the key
    // up before inserting it.
    if (size >= ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH &&
        !keyToIndex.containsKey(keyNormalized)) {
      throw QueryExecutionErrors.exceedMapSizeLimitError(size)
    }
    // One lookup finds the key or inserts it.
    val index = keyToIndex.putIfAbsent(keyNormalized, values.length)
    if (index == null) {
      keys.append(keyNormalized)
      values.append(value)
    } else {
      if (mapKeyDedupPolicy == SQLConf.MapKeyDedupPolicy.EXCEPTION) {
        throw QueryExecutionErrors.duplicateMapKeyFoundError(key)
      } else if (mapKeyDedupPolicy == SQLConf.MapKeyDedupPolicy.LAST_WIN) {
        // Overwrite the previous value, as the policy is last wins.
        values(index.intValue()) = value
      } else {
        throw SparkException.internalError("Unknown map key dedup policy: " + mapKeyDedupPolicy)
      }
    }
  }

  // write a 2-field row, the first field is key and the second field is value.
  def put(entry: InternalRow): Unit = {
    if (entry.isNullAt(0)) {
      throw QueryExecutionErrors.nullAsMapKeyNotAllowedError()
    }
    put(keyGetter(entry, 0), valueGetter(entry, 1))
  }

  def putAll(keyArray: ArrayData, valueArray: ArrayData): Unit = {
    if (keyArray.numElements() != valueArray.numElements()) {
      throw QueryExecutionErrors.mapDataKeyArrayLengthDiffersFromValueArrayLengthError()
    }

    var i = 0
    while (i < keyArray.numElements()) {
      put(keyGetter(keyArray, i), valueGetter(valueArray, i))
      i += 1
    }
  }

  // Clearing a hash map walks its whole table, which never shrinks, so a builder reused across
  // maps would pay for the largest map it built on every later one. So when the map just built
  // holds less than a twentieth of the most keys the builder has held, this removes only that
  // map's keys, which `keys` lists, from the hash index instead of clearing it. Each removal looks
  // its key up once more, in place of the lookup that `put` saves by inserting with
  // `putIfAbsent`, so such a map costs less than looking each key up twice and clearing the
  // index. The index and the buffers keep the size they grew to, so a large map after a small one
  // does not grow them again.
  private def reset(): Unit = {
    val mapSize = keys.size
    if (hashesKeys && mapSize < largestSize / 20) {
      var i = 0
      while (i < mapSize) {
        keyToIndex.remove(keys(i))
        i += 1
      }
      if (!keyToIndex.isEmpty) {
        keyToIndex.clear()
      }
    } else {
      keyToIndex.clear()
    }
    keys.clear()
    values.clear()
    hasNormalizedKey = false
    largestSize = math.max(largestSize, mapSize)
  }

  /**
   * Builds the result [[ArrayBasedMapData]] and reset this builder to free up the resources. The
   * builder becomes fresh afterward and is ready to take input and build another map.
   */
  def build(): ArrayBasedMapData = {
    val map = new ArrayBasedMapData(
      new GenericArrayData(keys.toArray), new GenericArrayData(values.toArray))
    reset()
    map
  }

  /**
   * Builds a [[ArrayBasedMapData]] from the given key and value array and reset this builder. The
   * builder becomes fresh afterward and is ready to take input and build another map, also when
   * this fails, e.g. on a duplicate key, so a caller that catches the error can reuse it.
   */
  def from(keyArray: ArrayData, valueArray: ArrayData): ArrayBasedMapData = {
    assert(keyToIndex.isEmpty, "'from' can only be called with a fresh ArrayBasedMapBuilder.")
    try {
      putAll(keyArray, valueArray)
    } catch {
      case NonFatal(e) =>
        reset()
        throw e
    }
    if (keyToIndex.size == keyArray.numElements() && !hasNormalizedKey) {
      // If no map key is duplicated or changed by normalization, creates the MapData with the
      // input key and value arrays, as they might already be in unsafe format and are more
      // efficient. A changed key must not be kept: -0.0 would make maps that are equal as maps
      // differ in their bytes, which GROUP BY compares.
      reset()
      new ArrayBasedMapData(keyArray, valueArray)
    } else {
      build()
    }
  }

  /**
   * Returns the current size of the map which is going to be produced by the current builder.
   */
  def size: Int = keys.size
}

object ArrayBasedMapBuilder {
  private def keyNormalizerOpt(keyType: DataType): Option[Any => Any] =
    (SQLConf.get.getConf(SQLConf.DISABLE_MAP_KEY_NORMALIZATION), keyType) match {
      case (false, FloatType) => Some(NormalizeFloatingNumbers.FLOAT_NORMALIZER)
      case (false, DoubleType) => Some(NormalizeFloatingNumbers.DOUBLE_NORMALIZER)
      case _ => None
    }

  /**
   * Returns a shared key array for distinct, non-null literal keys, or `None` if the key type is
   * not hashed, float or double keys need normalization, `numKeys` exceeds the map size limit, or
   * a key is null or duplicated. Constructing an ordering can fail, so keys that need ordering
   * are left to the builder, which defers the failure until the map is evaluated. Callers must
   * not modify the returned array, which may be shared across rows.
   */
  private[catalyst] def tryBuildKeyArray(
      keyType: DataType,
      numKeys: Int,
      literalKeys: Iterator[Any]): Option[ArrayData] = {
    if (!hashesKeys(keyType) || keyNormalizerOpt(keyType).isDefined ||
        numKeys > ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH) {
      return None
    }
    val seen = new java.util.HashSet[Any]()
    val keyValues = new Array[Any](numKeys)
    var i = 0
    while (i < numKeys) {
      val key = literalKeys.next()
      if (key == null || !seen.add(key)) {
        return None
      }
      keyValues(i) = key
      i += 1
    }
    Some(new GenericArrayData(keyValues))
  }

  // Whether the builder finds duplicate keys of `keyType` by hashing; otherwise it orders them.
  private def hashesKeys(keyType: DataType): Boolean = keyType match {
    // StringType binary equality support implies hashing support
    case s: StringType => s.supportsBinaryEquality
    // Binary-backed values use byte arrays, which have reference-based equality.
    case _: BinaryType | _: UuidType => false
    case _: AtomicType | _: CalendarIntervalType | _: NullType => true
    // for complex types, use interpreted ordering to be able to compare unsafe data with safe
    // data, e.g. UnsafeRow vs GenericInternalRow.
    case _ => false
  }

  /**
   * Whether the builder can compare keys of `keyType`. It orders the keys it does not hash, which
   * fails for keys that are not orderable, e.g. a struct with a CALENDAR INTERVAL.
   */
  private[sql] def supportsKeyType(keyType: DataType): Boolean =
    hashesKeys(keyType) || OrderUtils.isOrderable(keyType)
}
