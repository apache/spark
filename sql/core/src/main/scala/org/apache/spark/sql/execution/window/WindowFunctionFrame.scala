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

package org.apache.spark.sql.execution.window

import java.io.Closeable
import java.util

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.BindReferences.bindReferences
import org.apache.spark.sql.catalyst.expressions.aggregate.NoOp
import org.apache.spark.sql.catalyst.util.LinearInterpolation
import org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray
import org.apache.spark.sql.types.DateType
import org.apache.spark.util.ArrayImplicits._


/**
 * A window function calculates the results of a number of window functions for a window frame.
 * Before use a frame must be prepared by passing it all the rows in the current partition. After
 * preparation the update method can be called to fill the output rows.
 *
 * Note: `WindowFunctionFrame` instances are reused during window execution. The `prepare` method
 * will be called before processing the next partition, and must reset the states.
 */
abstract class WindowFunctionFrame {
  /**
   * Prepare the frame for calculating the results for a partition.
   *
   * @param rows to calculate the frame results for.
   */
  def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit

  /**
   * Write the current results to the target row.
   */
  def write(index: Int, current: InternalRow): Unit

  /**
   * The current lower window bound in the row array (inclusive).
   *
   * This should be called after the current row is updated via `write`.
   */
  def currentLowerBound(): Int

  /**
   * The current row index of the upper window bound in the row array (exclusive)
   *
   * This should be called after the current row is updated via `write`.
   */
  def currentUpperBound(): Int

  /**
   * Whether this frame produces correct results for a partition with more than `Int.MaxValue`
   * rows. The window driver rejects such a partition unless every frame returns `true` (see
   * `WindowEvaluatorFactoryBase.checkPartitionSizeLimit`).
   *
   * A frame may return `true` only if it does not read the `index` passed to `write` or the
   * window bounds, which are `Int`s, and tracks any position within the partition as a `Long`.
   * Defaults to `false`, so a new frame is rejected for such partitions until shown to be safe.
   */
  def supportsLargePartition: Boolean = false
}

object WindowFunctionFrame {
  def getNextOrNull(iterator: Iterator[UnsafeRow]): UnsafeRow = {
    if (iterator.hasNext) iterator.next() else null
  }

  // A frame may stop before exhausting its spill readers. Clearing the partition buffer
  // invalidates the iterator but does not close those readers.
  private[window] def closeIterator(iterator: Iterator[UnsafeRow]): Unit = iterator match {
    case closeable: Closeable => closeable.close()
    case _ => // First partition or an in-memory iterator.
  }
}

/**
 * The offset window frame calculates frames containing LEAD/LAG statements.
 *
 * @param target to write results to.
 * @param ordinal the ordinal is the starting offset at which the results of the window frame get
 *                written into the (shared) target row. The result of the frame expression with
 *                index 'i' will be written to the 'ordinal' + 'i' position in the target row.
 * @param expressions to shift a number of rows.
 * @param inputSchema required for creating a projection.
 * @param newMutableProjection function used to create the projection.
 * @param offset by which rows get moved within a partition.
 */
abstract class OffsetWindowFunctionFrameBase(
    target: InternalRow,
    ordinal: Int,
    expressions: Array[OffsetWindowFunction],
    inputSchema: Seq[Attribute],
    newMutableProjection: (Seq[Expression], Seq[Attribute]) => MutableProjection,
    offset: Int,
    ignoreNulls: Boolean)
  extends WindowFunctionFrame {

  /** Rows of the partition currently being processed. */
  protected var input: ExternalAppendOnlyUnsafeRowArray = null

  /**
   * An iterator over the [[input]]
   */
  protected var inputIterator: Iterator[UnsafeRow] = _

  /**
   * Index of the input row currently used for output. This is a `Long` so that the frames that
   * support partitions with more than `Int.MaxValue` rows do not overflow it.
   */
  protected var inputIndex: Long = 0

  /** Attributes of the input row currently used for output. */
  protected val inputAttrs = inputSchema.map(_.withNullability(true))

  /**
   * Create the projection used when the offset row exists.
   * Please note that this project always respect null input values (like PostgreSQL).
   */
  protected val projection = {
    // Collect the expressions and bind them.
    val boundExpressions = Seq.fill(ordinal)(NoOp) ++ bindReferences(
      expressions.toImmutableArraySeq.map(_.input), inputAttrs)

    // Create the projection.
    newMutableProjection(boundExpressions, Nil).target(target)
  }

  /** Create the projection used when the offset row DOES NOT exists. */
  protected val fillDefaultValue = {
    // Collect the expressions and bind them.
    val boundExpressions = Seq.fill(ordinal)(NoOp) ++ expressions.toImmutableArraySeq.map { e =>
      if (e.default == null) {
        // The default value is null.
        Literal.create(null, e.dataType)
      } else if (e.default.foldable) {
        // The default value is foldable.
        Literal.create(e.default.eval(), e.dataType)
      } else {
        // The default value is an expression.
        BindReferences.bindReference(e.default, inputAttrs)
      }
    }

    // Create the projection.
    newMutableProjection(boundExpressions, Nil).target(target)
  }

  /** Holder the UnsafeRow where the input operator by function is not null. */
  protected var nextSelectedRow = EmptyRow

  // The number of rows skipped to get the next UnsafeRow where the input operator by function
  // is not null.
  protected var skippedNonNullCount = 0

  protected val absOffset = Math.abs(offset)

  // Reset the states by the data of the new partition.
  protected def resetStates(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    WindowFunctionFrame.closeIterator(inputIterator)
    input = rows
    inputIterator = input.generateIterator()
    inputIndex = 0
    skippedNonNullCount = 0
    nextSelectedRow = EmptyRow
  }

  /** Create the projection to determine whether input is null. */
  protected val project = UnsafeProjection.create(Seq(IsNull(expressions.head.input)), inputSchema)

  /** Check if the output value of the first index is null. */
  protected def nullCheck(row: InternalRow): Boolean = project(row).getBoolean(0)

  /** find the offset row whose input is not null */
  protected def findNextRowWithNonNullInput(): Unit = {
    // In order to find the offset row whose input is not-null,
    // offset < = input.length must be guaranteed.
    assert(offset <= input.length)
    while (skippedNonNullCount < offset && inputIndex < input.length) {
      val r = WindowFunctionFrame.getNextOrNull(inputIterator)
      if (!nullCheck(r)) {
        nextSelectedRow = r
        skippedNonNullCount += 1
      }
      inputIndex += 1
    }
    if (skippedNonNullCount < offset && inputIndex == input.length) {
      // The size of non-null input is less than offset, cannot find the offset row whose input
      // is not null. Therefore, reset `nextSelectedRow` with empty row.
      nextSelectedRow = EmptyRow
    }
  }

  /** Indicates whether the default values are Literal. */
  protected lazy val onlyLiterals = expressions.forall { e =>
    e.default == null || e.default.foldable
  }

  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    resetStates(rows)
    if (absOffset > rows.length) {
      // Avoid evaluating non-literal defaults with EmptyRow,
      // which causes NullPointerException.
      // Check whether defaults are Literal.
      if (onlyLiterals) {
        fillDefaultValue(EmptyRow)
      }
      // Handle non-literal defaults in write().
    } else {
      if (ignoreNulls) {
        prepareForIgnoreNulls()
      } else {
        prepareForRespectNulls()
      }
    }
  }

  protected def prepareForIgnoreNulls(): Unit = findNextRowWithNonNullInput()

  protected def prepareForRespectNulls(): Unit = {
    // drain the first few rows if offset is larger than one
    while (inputIndex < offset) {
      nextSelectedRow = WindowFunctionFrame.getNextOrNull(inputIterator)
      inputIndex += 1
    }
    // `inputIndex` starts as 0, but the `offset` can be negative and we may not enter the
    // while loop at all. We need to make sure `inputIndex` ends up as `offset` to meet the
    // assumption of the write path.
    inputIndex = offset
  }

  override def currentLowerBound(): Int = throw SparkUnsupportedOperationException()

  override def currentUpperBound(): Int = throw SparkUnsupportedOperationException()
}

/**
 * The frameless offset window frame is an internal window frame just used to optimize the
 * performance for the window function that returns the value of the input column offset
 * by a number of rows according to the current row. The internal window frame is not a popular
 * window frame cannot be specified and used directly by the users. This window frame
 * calculates frames containing LEAD/LAG statements.
 */
class FrameLessOffsetWindowFunctionFrame(
    target: InternalRow,
    ordinal: Int,
    expressions: Array[OffsetWindowFunction],
    inputSchema: Seq[Attribute],
    newMutableProjection: (Seq[Expression], Seq[Attribute]) => MutableProjection,
    offset: Int,
    ignoreNulls: Boolean = false)
  extends OffsetWindowFunctionFrameBase(
    target, ordinal, expressions, inputSchema, newMutableProjection, offset, ignoreNulls) {

  private val doWrite = if (ignoreNulls && offset > 0) {
    // For illustration, here is one example: the input data contains nine rows,
    // and the input values of each row are: null, x, null, null, y, null, z, v, null.
    // We use lead(input, 2) with IGNORE NULLS and the process is as follows:
    // 1. current row -> null, next selected row -> y, output: y;
    // 2. current row -> x, next selected row -> z, output: z;
    // 3. current row -> null, next selected row -> z, output: z;
    // 4. current row -> null, next selected row -> z, output: z;
    // 5. current row -> y, next selected row -> v, output: v;
    // 6. current row -> null, next selected row -> v, output: v;
    // 7. current row -> z, next selected row -> empty, output: null;
    // ... next selected row is empty, all following return null.
    (current: InternalRow) =>
      if (nextSelectedRow == EmptyRow) {
        // Use default values since the offset row whose input value is not null does not exist.
        fillDefaultValue(current)
      } else {
        if (nullCheck(current)) {
          projection(nextSelectedRow)
        } else {
          skippedNonNullCount -= 1
          findNextRowWithNonNullInput()
          if (skippedNonNullCount == offset) {
            projection(nextSelectedRow)
          } else {
            // Use default values since the offset row whose input value is not null does not exist.
            fillDefaultValue(current)
            nextSelectedRow = EmptyRow
          }
        }
      }
  } else if (ignoreNulls && offset < 0) {
    // For illustration, here is one example: the input data contains nine rows,
    // and the input values of each row are: null, x, null, null, y, null, z, v, null.
    // We use lag(input, 1) with IGNORE NULLS and the process is as follows:
    // 1. current row -> null, next selected row -> empty, output: null;
    // 2. current row -> x, next selected row -> empty, output: null;
    // 3. current row -> null, next selected row -> x, output: x;
    // 4. current row -> null, next selected row -> x, output: x;
    // 5. current row -> y, next selected row -> x, output: x;
    // 6. current row -> null, next selected row -> y, output: y;
    // 7. current row -> z, next selected row -> y, output: y;
    // 8. current row -> v, next selected row -> z, output: z;
    // 9. current row -> null, next selected row -> v, output: v;
    (current: InternalRow) =>
      if (skippedNonNullCount == absOffset) {
        nextSelectedRow = EmptyRow
        skippedNonNullCount -= 1
        while (nextSelectedRow == EmptyRow && inputIndex < input.length) {
          val r = WindowFunctionFrame.getNextOrNull(inputIterator)
          if (!nullCheck(r)) {
            nextSelectedRow = r
          }
          inputIndex += 1
        }
      }
      if (nextSelectedRow == EmptyRow) {
        // Use default values since the offset row whose input value is not null does not exist.
        fillDefaultValue(current)
      } else {
        projection(nextSelectedRow)
      }
      if (!nullCheck(current)) {
        skippedNonNullCount += 1
      }
  } else {
    (current: InternalRow) =>
      if (inputIndex >= 0 && inputIndex < input.length) {
        val r = WindowFunctionFrame.getNextOrNull(inputIterator)
        projection(r)
      } else {
        // Use default values since the offset row does not exist.
        fillDefaultValue(current)
      }
      inputIndex += 1
  }

  // `write` ignores the driver row index and the cursor is a `Long`, so partitions with more
  // than `Int.MaxValue` rows are supported.
  override def supportsLargePartition: Boolean = true

  override def write(index: Int, current: InternalRow): Unit = {
    if (absOffset > input.length) {
      if (!onlyLiterals) {
        // Handle non-literal defaults, e.g., column references
        // Use default values since the offset row does not exist.
        fillDefaultValue(current)
      }
      // Literal default values were already evaluated in prepare().
    } else {
      doWrite(current)
    }
  }
}

/**
 * The unbounded offset window frame is an internal window frame just used to optimize the
 * performance for the window function that returns the value of the input column offset
 * by a number of rows within the frame and has specified ROWS BETWEEN UNBOUNDED PRECEDING
 * AND UNBOUNDED FOLLOWING. The internal window frame is not a popular window frame cannot be
 * specified and used directly by the users.
 * The unbounded offset window frame calculates frames containing NTH_VALUE statements.
 * The unbounded offset window frame return the same value for all rows in the window partition.
 */
class UnboundedOffsetWindowFunctionFrame(
    target: InternalRow,
    ordinal: Int,
    expressions: Array[OffsetWindowFunction],
    inputSchema: Seq[Attribute],
    newMutableProjection: (Seq[Expression], Seq[Attribute]) => MutableProjection,
    offset: Int,
    ignoreNulls: Boolean = false)
  extends OffsetWindowFunctionFrameBase(
    target, ordinal, expressions, inputSchema, newMutableProjection, offset, ignoreNulls) {
  assert(offset > 0)

  override def prepareForIgnoreNulls(): Unit = {
    super.prepareForIgnoreNulls()
    if (nextSelectedRow == EmptyRow) {
      // Use default values since the offset row whose input value is not null does not exist.
      fillDefaultValue(EmptyRow)
    } else {
      projection(nextSelectedRow)
    }
  }

  override def prepareForRespectNulls(): Unit = {
    super.prepareForRespectNulls()
    projection(nextSelectedRow)
  }

  // The result is computed once in `prepare`, whose cursor is a `Long`, and `write` ignores the
  // driver row index, so partitions with more than `Int.MaxValue` rows are supported.
  override def supportsLargePartition: Boolean = true

  override def write(index: Int, current: InternalRow): Unit = {
    // The results are the same for each row in the partition, and have been evaluated in prepare.
    // Don't need to recalculate here.
  }
}

/**
 * The unbounded preceding offset window frame is an internal window frame just used to optimize
 * the performance for the window function that returns the value of the input column offset
 * by a number of rows within the frame and has specified ROWS BETWEEN UNBOUNDED PRECEDING
 * AND CURRENT ROW. The internal window frame is not a popular window frame cannot be specified
 * and used directly by the users.
 * The unbounded preceding offset window frame calculates frames containing NTH_VALUE statements.
 * The unbounded preceding offset window frame return the same value for rows which index
 * (starting from 1) equal to or greater than offset in the window partition.
 */
class UnboundedPrecedingOffsetWindowFunctionFrame(
    target: InternalRow,
    ordinal: Int,
    expressions: Array[OffsetWindowFunction],
    inputSchema: Seq[Attribute],
    newMutableProjection: (Seq[Expression], Seq[Attribute]) => MutableProjection,
    offset: Int,
    ignoreNulls: Boolean = false)
  extends OffsetWindowFunctionFrameBase(
    target, ordinal, expressions, inputSchema, newMutableProjection, offset, ignoreNulls) {
  assert(offset > 0)

  override def write(index: Int, current: InternalRow): Unit = {
    if (absOffset > input.length) {
      // Already use default values in prepare.
    } else if (index >= inputIndex - 1 && nextSelectedRow != null) {
      projection(nextSelectedRow)
    } else {
      fillDefaultValue(EmptyRow)
    }
  }
}

/**
 * The sliding window frame calculates frames with the following SQL form:
 * ... BETWEEN 1 PRECEDING AND 1 FOLLOWING
 *
 * @param target to write results to.
 * @param processor to calculate the row values with.
 * @param lbound comparator used to identify the lower bound of an output row.
 * @param ubound comparator used to identify the upper bound of an output row.
 */
final class SlidingWindowFunctionFrame(
    target: InternalRow,
    processor: AggregateProcessor,
    lbound: BoundOrdering,
    ubound: BoundOrdering)
  extends WindowFunctionFrame with AutoCloseable {

  /** Rows of the partition currently being processed. */
  private[this] var input: ExternalAppendOnlyUnsafeRowArray = null

  /**
   * An iterator over the [[input]]
   */
  private[this] var inputIterator: Iterator[UnsafeRow] = _

  /** The next row from `input`. */
  private[this] var nextRow: InternalRow = null

  /** The rows within current sliding window. */
  private[this] val buffer = new util.ArrayDeque[InternalRow]()

  /**
   * Index of the first input row with a value equal to or greater than the lower bound of the
   * current output row.
   */
  private[this] var lowerBound = 0

  /**
   * Index of the first input row with a value greater than the upper bound of the current
   * output row.
   */
  private[this] var upperBound = 0

  override def close(): Unit = {
    WindowFunctionFrame.closeIterator(inputIterator)
    inputIterator = null
  }

  /** Prepare the frame for calculating a new partition. Reset all variables. */
  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    close()
    input = rows
    inputIterator = input.generateIterator()
    nextRow = WindowFunctionFrame.getNextOrNull(inputIterator)
    lowerBound = 0
    upperBound = 0
    buffer.clear()
  }

  /** Write the frame columns for the current row to the given target row. */
  override def write(index: Int, current: InternalRow): Unit = {
    var bufferUpdated = index == 0

    // Drop all rows from the buffer for which the input row value is smaller than
    // the output row lower bound.
    while (!buffer.isEmpty && lbound.compare(buffer.peek(), lowerBound, current, index) < 0) {
      buffer.remove()
      lowerBound += 1
      bufferUpdated = true
    }

    // Add all rows to the buffer for which the input row value is equal to or less than
    // the output row upper bound.
    while (nextRow != null && ubound.compare(nextRow, upperBound, current, index) <= 0) {
      if (lbound.compare(nextRow, lowerBound, current, index) < 0) {
        lowerBound += 1
      } else {
        buffer.add(nextRow.copy())
        bufferUpdated = true
      }
      nextRow = WindowFunctionFrame.getNextOrNull(inputIterator)
      upperBound += 1
    }

    // Only recalculate and update when the buffer changes.
    if (processor != null && bufferUpdated) {
      // The window driver rejects partitions larger than Int.MaxValue rows before any frame runs
      // (see WindowEvaluatorFactoryBase.checkPartitionSizeLimit); toIntExact is a defensive
      // backstop that fails loudly rather than silently truncating if that guard is bypassed.
      processor.initialize(Math.toIntExact(input.length))
      val iter = buffer.iterator()
      while (iter.hasNext) {
        processor.update(iter.next())
      }
      processor.evaluate(target)
    }
  }

  override def currentLowerBound(): Int = lowerBound

  override def currentUpperBound(): Int = upperBound
}

/**
 * The unbounded window frame calculates frames with the following SQL forms:
 * ... (No Frame Definition)
 * ... BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
 *
 * Its results are the same for each and every row in the partition. This class can be seen as a
 * special case of a sliding window, but is optimized for the unbound case.
 *
 * @param target to write results to.
 * @param processor to calculate the row values with.
 */
final class UnboundedWindowFunctionFrame(
    target: InternalRow,
    processor: AggregateProcessor)
  extends WindowFunctionFrame {

  val lowerBound: Int = 0
  var upperBound: Int = 0

  /** Prepare the frame for calculating a new partition. Process all rows eagerly. */
  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    // The window driver rejects partitions larger than Int.MaxValue rows before any frame runs
    // (see WindowEvaluatorFactoryBase.checkPartitionSizeLimit); toIntExact is a defensive
    // backstop that fails loudly rather than silently truncating if that guard is bypassed.
    val numRows = Math.toIntExact(rows.length)
    if (processor != null) {
      processor.initialize(numRows)
      val iterator = rows.generateIterator()
      while (iterator.hasNext) {
        processor.update(iterator.next())
      }

      processor.evaluate(target)
    }

    upperBound = numRows
  }

  /** Write the frame columns for the current row to the given target row. */
  override def write(index: Int, current: InternalRow): Unit = {
    // The results are the same for each row in the partition, and have been evaluated in prepare.
    // Don't need to recalculate here.
  }

  override def currentLowerBound(): Int = lowerBound

  override def currentUpperBound(): Int = upperBound
}

/**
 * The UnboundPreceding window frame calculates frames with the following SQL form:
 * ... BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
 *
 * There is only an upper bound. Very common use cases are for instance running sums or counts
 * (row_number). Technically this is a special case of a sliding window. However a sliding window
 * has to maintain a buffer, and it must do a full evaluation everytime the buffer changes. This
 * is not the case when there is no lower bound, given the additive nature of most aggregates
 * streaming updates and partial evaluation suffice and no buffering is needed.
 *
 * @param target to write results to.
 * @param processor to calculate the row values with.
 * @param ubound comparator used to identify the upper bound of an output row.
 */
final class UnboundedPrecedingWindowFunctionFrame(
    target: InternalRow,
    processor: AggregateProcessor,
    ubound: BoundOrdering)
  extends WindowFunctionFrame {

  /** Rows of the partition currently being processed. */
  private[this] var input: ExternalAppendOnlyUnsafeRowArray = null

  /**
   * An iterator over the [[input]]
   */
  private[this] var inputIterator: Iterator[UnsafeRow] = _

  /** The next row from `input`. */
  private[this] var nextRow: InternalRow = null

  /**
   * Index of the first input row with a value greater than the upper bound of the current
   * output row.
   */
  private[this] var inputIndex = 0

  /** Prepare the frame for calculating a new partition. */
  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    WindowFunctionFrame.closeIterator(inputIterator)
    input = rows
    inputIndex = 0
    inputIterator = input.generateIterator()
    if (inputIterator.hasNext) {
      nextRow = inputIterator.next()
    }

    if (processor != null) {
      // The window driver rejects partitions larger than Int.MaxValue rows before any frame runs
      // (see WindowEvaluatorFactoryBase.checkPartitionSizeLimit); toIntExact is a defensive
      // backstop that fails loudly rather than silently truncating if that guard is bypassed.
      processor.initialize(Math.toIntExact(input.length))
    }
  }

  /** Write the frame columns for the current row to the given target row. */
  override def write(index: Int, current: InternalRow): Unit = {
    var bufferUpdated = index == 0

    // Add all rows to the aggregates for which the input row value is equal to or less than
    // the output row upper bound.
    while (nextRow != null && ubound.compare(nextRow, inputIndex, current, index) <= 0) {
      if (processor != null) {
        processor.update(nextRow)
      }
      nextRow = WindowFunctionFrame.getNextOrNull(inputIterator)
      inputIndex += 1
      bufferUpdated = true
    }

    // Only recalculate and update when the buffer changes.
    if (processor != null && bufferUpdated) {
      processor.evaluate(target)
    }
  }

  override def currentLowerBound(): Int = 0

  override def currentUpperBound(): Int = inputIndex
}

/**
 * The UnboundFollowing window frame calculates frames with the following SQL form:
 * ... BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
 *
 * There is only an upper bound. This is a slightly modified version of the sliding window. The
 * sliding window operator has to check if both upper and the lower bound change when a new row
 * gets processed, where as the unbounded following only has to check the lower bound.
 *
 * This is a very expensive operator to use, O(n * (n - 1) /2), because we need to maintain a
 * buffer and must do full recalculation after each row. Reverse iteration would be possible, if
 * the commutativity of the used window functions can be guaranteed.
 *
 * @param target to write results to.
 * @param processor to calculate the row values with.
 * @param lbound comparator used to identify the lower bound of an output row.
 */
final class UnboundedFollowingWindowFunctionFrame(
    target: InternalRow,
    processor: AggregateProcessor,
    lbound: BoundOrdering)
  extends WindowFunctionFrame {

  /** Rows of the partition currently being processed. */
  private[this] var input: ExternalAppendOnlyUnsafeRowArray = null

  /**
   * Index of the first input row with a value equal to or greater than the lower bound of the
   * current output row.
   */
  private[this] var inputIndex = 0

  /** Prepare the frame for calculating a new partition. */
  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    input = rows
    inputIndex = 0
  }

  /** Write the frame columns for the current row to the given target row. */
  override def write(index: Int, current: InternalRow): Unit = {
    var bufferUpdated = index == 0

    // Ignore all the rows from the buffer for which the input row value is smaller than
    // the output row lower bound.
    val iterator = input.generateIterator(startIndex = inputIndex)

    try {
      var nextRow = WindowFunctionFrame.getNextOrNull(iterator)
      while (nextRow != null && lbound.compare(nextRow, inputIndex, current, index) < 0) {
        inputIndex += 1
        bufferUpdated = true
        nextRow = WindowFunctionFrame.getNextOrNull(iterator)
      }

      // Only recalculate and update when the buffer changes.
      if (processor != null && bufferUpdated) {
        // The window driver rejects partitions larger than Int.MaxValue rows before any frame runs
        // (see WindowEvaluatorFactoryBase.checkPartitionSizeLimit); toIntExact is a defensive
        // backstop that fails loudly rather than silently truncating if that guard is bypassed.
        processor.initialize(Math.toIntExact(input.length))
        if (nextRow != null) {
          processor.update(nextRow)
        }
        while (iterator.hasNext) {
          processor.update(iterator.next())
        }
        processor.evaluate(target)
      }
    } finally {
      WindowFunctionFrame.closeIterator(iterator)
    }
  }

  override def currentLowerBound(): Int = inputIndex

  override def currentUpperBound(): Int = Math.toIntExact(input.length)
}

/**
 * The frame of the INTERPOLATE window functions. It fills the NULL values of every INTERPOLATE
 * function of a window, in the window order. The window operator reads each partition once and
 * calls the frame for each row, and each INTERPOLATE_BFILL or INTERPOLATE_LINEAR function reads
 * the partition once more with its own forward iterator, so a window with k BFILL or LINEAR
 * functions reads each partition at most 1 + k times.
 *
 * A source is a row with a value and a non-NULL ORDER BY value. A NULL value gets the value of
 * the nearest source before it in the window order for INTERPOLATE_FFILL, the value of the
 * nearest source after it for INTERPOLATE_BFILL, and the value on the line between both for
 * INTERPOLATE_LINEAR, see [[LinearInterpolation]]. It gets NULL when a source it needs does not
 * exist. A row with a NULL ORDER BY value keeps its value. Each BFILL or LINEAR function has an
 * iterator that only moves forward and finds the next source, so each row is read a fixed number
 * of times, also when the buffer has spilled.
 *
 * @param target to write results to.
 * @param ordinal the position in `target` of the result of the first function.
 * @param functions the INTERPOLATE functions, with their ORDER BY expression.
 * @param inputSchema required for creating a projection.
 * @param newMutableProjection function used to create the projections.
 */
final class InterpolateWindowFunctionFrame(
    target: InternalRow,
    ordinal: Int,
    functions: Array[InterpolateFunction],
    inputSchema: Seq[Attribute],
    newMutableProjection: (Seq[Expression], Seq[Attribute]) => MutableProjection)
  extends WindowFunctionFrame {

  private[this] val numFunctions = functions.length
  private[this] val isBfill = functions.map(_.isInstanceOf[InterpolateBFill])
  private[this] val isLinear = functions.map(_.isInstanceOf[InterpolateLinear])
  private[this] val timeIsDate = functions.map(_.order.head.dataType == DateType)

  // For each function, the value and whether the ORDER BY value is NULL. A LINEAR function also
  // has the ORDER BY value.
  private[this] def inputsOf(function: InterpolateFunction): Seq[Expression] = {
    val fields = Seq(function.child, IsNull(function.order.head))
    if (function.isInstanceOf[InterpolateLinear]) fields :+ function.order.head else fields
  }
  // The first field of each function in the row projection. An ahead projection holds one
  // function, whose fields start at 0.
  private[this] val rowStart = functions.map(inputsOf(_).length).scanLeft(0)(_ + _).init
  /** The field that holds the value of the function whose fields start at `start`. */
  private[this] def valueField(start: Int): Int = start
  /** The field that says whether the ORDER BY value of that function is NULL. */
  private[this] def orderIsNullField(start: Int): Int = start + 1
  /** The field that holds the ORDER BY value of that function, for LINEAR only. */
  private[this] def timeField(start: Int): Int = start + 2
  private[this] def projection(fs: Seq[InterpolateFunction]): MutableProjection =
    newMutableProjection(fs.flatMap(inputsOf), inputSchema)
  private[this] val rowInputs = projection(functions.toImmutableArraySeq)
  // Only BFILL and LINEAR functions read rows ahead, so only they get an ahead projection.
  private[this] val aheadInputs = functions.map { function =>
    if (function.isInstanceOf[InterpolateBFill] || function.isInstanceOf[InterpolateLinear]) {
      projection(Seq(function))
    } else {
      null
    }
  }

  /** Whether the row is a source of the function whose fields start at `start` in `row`. */
  private[this] def isSource(row: InternalRow, start: Int): Boolean =
    !row.isNullAt(valueField(start)) && !row.getBoolean(orderIsNullField(start))

  /**
   * The ORDER BY value of LINEAR function `i`, whose fields start at `start` in `row`, in days or
   * microseconds.
   */
  private[this] def time(row: InternalRow, i: Int, start: Int): Long =
    if (timeIsDate(i)) row.getInt(timeField(start)) else row.getLong(timeField(start))

  /** Rows of the partition currently being processed. */
  private[this] var input: ExternalAppendOnlyUnsafeRowArray = null

  // For each FFILL or LINEAR function, the value and the time of the last source so far.
  private[this] val previous = new Array[Any](numFunctions)
  private[this] val previousTime = new Array[Long](numFunctions)

  // For each BFILL or LINEAR function, the value and the time of the first source after the
  // current row, the index of its row, and the iterator that found it.
  private[this] val next = new Array[Any](numFunctions)
  private[this] val nextTime = new Array[Long](numFunctions)
  private[this] val nextSource = new Array[Int](numFunctions)
  private[this] val aheadIterators = new Array[Iterator[UnsafeRow]](numFunctions)
  private[this] val aheadIndex = new Array[Int](numFunctions)

  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    input = rows
    var i = 0
    while (i < numFunctions) {
      previous(i) = null
      next(i) = null
      nextSource(i) = -1
      aheadIndex(i) = 0
      i += 1
    }
    // The last row of the previous partition closed its ahead iterators, unless the partition was
    // left before its last row was written.
    closeAheadIterators()
  }

  /**
   * Closes the ahead iterators. An ahead iterator often stops before the end of its partition.
   * When the partition has spilled, closing it releases its spill readers.
   */
  private[this] def closeAheadIterators(): Unit = {
    var i = 0
    while (i < numFunctions) {
      aheadIterators(i) match {
        case c: Closeable => c.close()
        case _ =>
      }
      aheadIterators(i) = null
      i += 1
    }
  }

  /** Finds the first source of function `i` after the row at `index`, if not found yet. */
  private[this] def findNext(i: Int, index: Int): Unit = {
    if (nextSource(i) <= index) {
      if (aheadIterators(i) == null) {
        // No row up to the current one can be the next source, so the iterator starts after it.
        aheadIterators(i) = input.generateIterator(startIndex = index + 1)
        aheadIndex(i) = index + 1
      }
      val iterator = aheadIterators(i)
      while (aheadIndex(i) <= index && iterator.hasNext) {
        iterator.next()
        aheadIndex(i) += 1
      }
      next(i) = null
      nextSource(i) = Int.MaxValue
      while (next(i) == null && iterator.hasNext) {
        val inputs = aheadInputs(i)(iterator.next())
        aheadIndex(i) += 1
        if (isSource(inputs, 0)) {
          next(i) = InternalRow.copyValue(inputs.get(valueField(0), functions(i).dataType))
          if (isLinear(i)) {
            nextTime(i) = time(inputs, i, 0)
          }
          nextSource(i) = aheadIndex(i) - 1
        }
      }
    }
  }

  /** The LINEAR value of function `i` at `time`, or NULL when a side has no source. */
  private[this] def line(i: Int, index: Int, time: Long): Any = {
    if (previous(i) == null) {
      null
    } else {
      findNext(i, index)
      if (next(i) == null) {
        null
      } else {
        // The helper orders the two sources by time, so a DESC window gets the same line.
        LinearInterpolation.interpolate(functions(i).dataType, previous(i), previousTime(i),
          next(i), nextTime(i), time)
      }
    }
  }

  override def write(index: Int, current: InternalRow): Unit = {
    val inputs = rowInputs(current)
    var i = 0
    while (i < numFunctions) {
      val start = rowStart(i)
      val result = if (!inputs.isNullAt(valueField(start)) ||
          inputs.getBoolean(orderIsNullField(start))) {
        // A row with a value or with a NULL ORDER BY value keeps its value.
        val value = inputs.get(valueField(start), functions(i).dataType)
        if (!isBfill(i) && isSource(inputs, start)) {
          previous(i) = InternalRow.copyValue(value)
          if (isLinear(i)) {
            previousTime(i) = time(inputs, i, start)
          }
        }
        value
      } else if (isBfill(i)) {
        findNext(i, index)
        next(i)
      } else if (isLinear(i)) {
        line(i, index, time(inputs, i, start))
      } else {
        previous(i)
      }
      target.update(ordinal + i, result)
      i += 1
    }
    // After the last row of the partition, no ahead iterator is needed. Closing them here
    // releases their spill readers before the window operator buffers the next partition.
    if (index + 1L == input.length) {
      closeAheadIterators()
    }
  }

  override def currentLowerBound(): Int = throw SparkUnsupportedOperationException()

  override def currentUpperBound(): Int = throw SparkUnsupportedOperationException()
}

/**
 * The frame of [[GapFillNeighbors]], the window function of GAP FILL. It computes the struct of
 * each row of a partition in one pass in the window order, where the rows without a time come
 * first. It computes `next_time`, `first` and the `last_k` field of each FFILL column, which is
 * all that FFILL reads. It computes no other field, because the planner rejects BFILL and LINEAR.
 * An iterator one row ahead gives the time of the next row, so each row is read a fixed number of
 * times, also when the buffer has spilled. Only rows with a time give values. The value fields of
 * a row with a time hold the last non-NULL value of each column up to and including that row, and
 * those of a row without a time are NULL. [[GapFillRows]] decides which rows it adds, and reads
 * them only for the rows it adds after the row.
 *
 * @param target to write results to.
 * @param ordinal the position in `target` of the result of the first function.
 * @param functions the calls of this frame, which are all the same call.
 * @param inputSchema required for creating a projection.
 * @param newMutableProjection function used to create the projections.
 */
final class GapFillNeighborsWindowFunctionFrame(
    target: InternalRow,
    ordinal: Int,
    functions: Array[GapFillNeighbors],
    inputSchema: Seq[Attribute],
    newMutableProjection: (Seq[Expression], Seq[Attribute]) => MutableProjection)
  extends WindowFunctionFrame {

  private[this] val function = functions.head
  private[this] val timeType = function.timeColumn.dataType
  private[this] val numColumns = function.valueColumns.length
  private[this] val types = function.valueColumns.map(_.dataType).toArray
  private[this] val result = new GenericInternalRow(function.dataType.length)
  // The first field of each value column in the result struct.
  private[this] val resultFields = GapFillNeighbors.firstValueFields(function.fillMethods)

  // The time and the value of each column of this frame, with the time first: the time at
  // GapFillRows.TIME_FIELD and value column `column` at GapFillRows.valueField(column). These are
  // the positions of a row that GapFillRows makes, but this frame has only the columns that the
  // struct reads, so a value is not at the position of its column in that row. The time of the
  // row ahead is also at GapFillRows.TIME_FIELD.
  private[this] val rowInputs =
    newMutableProjection(function.timeColumn +: function.valueColumns, inputSchema)
  private[this] val aheadTime = newMutableProjection(Seq(function.timeColumn), inputSchema)

  private[this] var ahead: Iterator[UnsafeRow] = _
  private[this] var previousTimeIsNull = true
  // The last non-NULL value of each column so far.
  private[this] val last = new Array[Any](numColumns)

  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    // After the last row of a partition, the iterator one row ahead has read every row, so it holds
    // no spill reader. A partition left before its last row still has one, so it is closed here.
    ahead match {
      case closeable: Closeable => closeable.close()
      case _ =>
    }
    ahead = rows.generateIterator()
    if (ahead.hasNext) {
      ahead.next()
    }
    previousTimeIsNull = true
    var column = 0
    while (column < numColumns) {
      last(column) = null
      column += 1
    }
  }

  override def write(index: Int, current: InternalRow): Unit = {
    val inputs = rowInputs(current)
    val nextTime = if (ahead.hasNext) aheadTime(ahead.next()) else null
    val isLast = nextTime == null || nextTime.isNullAt(GapFillRows.TIME_FIELD)
    if (isLast) {
      result.setNullAt(GapFillNeighbors.NEXT_TIME_FIELD)
    } else {
      result.update(
        GapFillNeighbors.NEXT_TIME_FIELD, nextTime.get(GapFillRows.TIME_FIELD, timeType))
    }
    result.setBoolean(GapFillNeighbors.FIRST_FIELD, previousTimeIsNull)
    val hasTime = !inputs.isNullAt(GapFillRows.TIME_FIELD)
    previousTimeIsNull = !hasTime
    // TODO(SPARK-62458): compute the fields of BFILL and LINEAR. This loop writes the last value
    // into the first field of each column, which is right only for FFILL.
    var column = 0
    while (column < numColumns) {
      if (hasTime) {
        val field = GapFillRows.valueField(column)
        if (!inputs.isNullAt(field)) {
          last(column) = InternalRow.copyValue(inputs.get(field, types(column)))
        }
        result.update(resultFields(column), last(column))
      } else {
        result.setNullAt(resultFields(column))
      }
      column += 1
    }
    var i = 0
    while (i < functions.length) {
      target.update(ordinal + i, result)
      i += 1
    }
  }

  override def currentLowerBound(): Int = throw SparkUnsupportedOperationException()

  override def currentUpperBound(): Int = throw SparkUnsupportedOperationException()
}
