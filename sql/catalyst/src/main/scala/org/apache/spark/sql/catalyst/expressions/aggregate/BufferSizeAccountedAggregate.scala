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

import scala.util.control.NonFatal

import org.apache.spark.sql.types.DataType

/**
 * The accounted size of one ObjectHashAggregateExec hash map in one task: a lower bound on the
 * heap bytes its grouping keys and the buffers of its [[BufferSizeAccountedAggregate]]s take.
 */
private[sql] final class AccountedSize {
  var bytes: Long = 0L
}

/**
 * A [[TypedImperativeAggregate]] that can count the JVM heap bytes its aggregation buffers grow
 * by, as a lower bound: the bytes of every kept element it can size, and nothing it can't.
 * ObjectHashAggregateExec adds them to the size of its hash map, to fall back to sort-based
 * aggregation on that size (`SQLConf.OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD`).
 *
 * Accounting is off by default. Its cost then is a null check or two per update or merge, and a
 * null check per input row and per new group in ObjectAggregationIterator's hash phase; and
 * ObjectHashAggregateExec registers its two size-fallback metrics, which then read 0, as its
 * spill size and sort fallback metrics do for most tasks. The hooks stay in place rather than
 * being installed only when the threshold is set, which would take other collect_list and
 * collect_set expressions chosen at planning, to save these checks; and the metrics stay
 * registered so that every ObjectHashAggregateExec shows the same ones.
 *
 * Only the ObjectAggregationIterator starts accounting, on its own instances (each iterator gets
 * fresh copies of the aggregate functions), for its hash phase, and stops it when the hash phase
 * ends or falls back, so the sort-based phase, other operators and other aggregates never pay for
 * it. The count only grows: it is valid while no buffer is released, which holds during the hash
 * phase.
 *
 * Accounting never fails a query: a value it fails to size counts 0, as does every later value of
 * the instance, and a collect_list merge that meets such a value counts its whole partial buffer
 * as 0 (see [[BufferElementSizer]]).
 */
private[sql] trait BufferSizeAccountedAggregate {
  // Both are task-local: set on the executor's own copy of the aggregate, never serialized.
  @transient private[this] var sizer: BufferElementSizer = _
  @transient private[this] var size: AccountedSize = _

  /**
   * The type of the values the buffers keep, which picks a sizer specialized for it, or null when
   * they are not values of a Catalyst type (e.g. wrappers).
   */
  protected def accountedValueType: DataType

  /**
   * Whether `update` may keep values that other rows, groups or slots share: values it doesn't
   * copy (boxed numbers, decimals, binary values, variants, intervals and nanosecond timestamps,
   * other than the binary, double and float values collect_set keeps directly, which it copies
   * or boxes as their bits; bits in the JVM's box cache, such as 0.0's, share a cached box and
   * count 0) that its input can return as one object more than once, such as a literal's.
   * `update` then counts 0 for such values.
   */
  protected def accountedValuesMayBeShared: Boolean

  /**
   * For buffers whose values are rows that `update` builds from the values of several
   * expressions, the setting of [[accountedValuesMayBeShared]] for each of the row's fields, which
   * `update` then applies in place of it; null when one setting holds for the whole value.
   */
  protected def accountedFieldsMayBeShared: Array[Boolean] = null

  /** Starts adding the bytes the buffers grow by to `size`. */
  final def startBufferAccounting(size: AccountedSize): Unit = {
    try {
      sizer = new BufferElementSizer(
        accountedValueType, accountedValuesMayBeShared, accountedFieldsMayBeShared)
      this.size = size
    } catch {
      case NonFatal(e) => BufferElementSizer.logSizingFailure(e)
    }
  }

  /** Stops adding to the size. */
  final def stopBufferAccounting(): Unit = {
    sizer = null
    size = null
  }

  /** The sizer while accounting is on, else null. */
  protected final def bufferSizer: BufferElementSizer = sizer

  protected final def addAccountedBufferBytes(bytes: Long): Unit = {
    size.bytes += bytes
  }
}
