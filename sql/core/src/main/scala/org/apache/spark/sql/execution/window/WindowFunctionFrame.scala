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

import org.apache.spark.{SparkException, SparkUnsupportedOperationException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.BindReferences.bindReferences
import org.apache.spark.sql.catalyst.expressions.aggregate.NoOp
import org.apache.spark.sql.catalyst.plans.logical.GapFillMethod
import org.apache.spark.sql.catalyst.util.LinearInterpolation
import org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray
import org.apache.spark.sql.types.{DataType, DateType}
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
    lbound.prepare()
    ubound.prepare()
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
      // `nextRow` sits at `upperBound` but is passed as the row at `lowerBound`. The two
      // coincide whenever this branch is taken: an admitted row is only below the lower bound
      // when the buffer is empty, and then `lowerBound == upperBound`. This matters for
      // `GroupBoundOrdering`, which unlike the other bounds reads both the row and the index.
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
    ubound.prepare()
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
    lbound.prepare()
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
 * A scan of a window partition for an INTERPOLATE function or a GAP FILL column that reads rows
 * ahead. It finds the first source after a row, a row whose projected fields `isSource` accepts,
 * and keeps the value and the time of that source. It only moves forward and keeps its own
 * position, so its caller may skip rows, and it reads each row at most once, also when the buffer
 * has spilled.
 *
 * @param projection gives the fields of a row that the scan reads.
 * @param isSource whether the projected fields of a row make it a source. A source has a value.
 * @param valueField the field of the value, of type `valueType`.
 * @param timeField the field of the time, or -1 when the caller needs no time. A DATE time is a
 *                  number of days.
 */
private[window] final class ForwardSourceScan(
    projection: MutableProjection,
    isSource: InternalRow => Boolean,
    valueField: Int,
    valueType: DataType,
    timeField: Int,
    timeIsDate: Boolean) {
  private[this] var input: ExternalAppendOnlyUnsafeRowArray = _
  private[this] var iterator: Iterator[UnsafeRow] = _
  // The index of the row that the iterator reads next.
  private[this] var position = 0L
  // The index of the source found last, -1 before the first search, and Long.MaxValue when no
  // source is left.
  private[this] var sourceIndex = -1L
  /** The value of the source found last, or null when there is none. */
  var value: Any = _
  /** The time of the source found last. */
  var time = 0L

  /** Starts the scan of a partition. */
  def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    close()
    input = rows
    sourceIndex = -1L
    value = null
  }

  /**
   * Finds the first source after the row at `index`, unless the source found last is after it.
   * Then `value` is null when there is no such source.
   */
  def findAfter(index: Long): Unit = {
    if (sourceIndex <= index) {
      if (iterator == null) {
        // No row up to `index` can be the source, so the iterator starts after it.
        val start = index + 1
        if (start <= Int.MaxValue) {
          iterator = input.generateIterator(startIndex = start.toInt)
          position = start
        } else {
          iterator = input.generateIterator()
          position = 0L
        }
      }
      while (position <= index && iterator.hasNext) {
        iterator.next()
        position += 1
      }
      value = null
      sourceIndex = Long.MaxValue
      while (value == null && iterator.hasNext) {
        val row = projection(iterator.next())
        position += 1
        if (isSource(row)) {
          value = InternalRow.copyValue(row.get(valueField, valueType))
          if (timeField >= 0) {
            time = if (timeIsDate) row.getInt(timeField) else row.getLong(timeField)
          }
          sourceIndex = position - 1
        }
      }
    }
  }

  /** Closes the iterator. When the partition has spilled, this releases its spill reader. */
  def close(): Unit = {
    iterator match {
      case closeable: Closeable => closeable.close()
      case _ =>
    }
    iterator = null
  }
}

/**
 * The frame of the INTERPOLATE_BFILL and INTERPOLATE_LINEAR window functions. It fills their NULL
 * values in the window order. The window operator calls the frame for each row, and each function
 * reads the partition at most once more with its own `ForwardSourceScan`, so a frame with k
 * functions adds at most k reads of each partition.
 *
 * A source is a row with a value and a non-NULL ORDER BY value. A NULL value gets the value of
 * the nearest source after it in the window order for INTERPOLATE_BFILL, and the value on the
 * line between the nearest sources before and after it for INTERPOLATE_LINEAR, see
 * [[LinearInterpolation]]. It gets NULL when a source it needs does not exist. A row with a NULL
 * ORDER BY value keeps its value. A scan only moves forward, so each row is read a fixed number
 * of times, also when the buffer has spilled.
 *
 * @param target to write results to.
 * @param ordinal the position in `target` of the result of the first function.
 * @param functions the INTERPOLATE_BFILL and INTERPOLATE_LINEAR functions, with their ORDER BY
 *                  expression.
 * @param inputSchema required for creating a projection.
 * @param newMutableProjection function used to create the projections.
 */
final class InterpolateWindowFunctionFrame(
    target: InternalRow,
    ordinal: Int,
    functions: Array[InterpolateWholePartitionFunction],
    inputSchema: Seq[Attribute],
    newMutableProjection: (Seq[Expression], Seq[Attribute]) => MutableProjection)
  extends WindowFunctionFrame {

  private[this] val numFunctions = functions.length
  // Whether each function is LINEAR. Otherwise it is BFILL.
  private[this] val isLinear = functions.map(isLinearFunction)
  private[this] val timeIsDate = functions.map(_.order.head.dataType == DateType)

  // For each function, the value and whether the ORDER BY value is NULL. A LINEAR function also
  // has the ORDER BY value.
  private[this] def inputsOf(function: InterpolateWholePartitionFunction): Seq[Expression] = {
    val fields = Seq(function.child, IsNull(function.order.head))
    if (isLinearFunction(function)) fields :+ function.order.head else fields
  }
  /** The match names every kind of function, so the compiler warns when a kind is added. */
  private[this] def isLinearFunction(function: InterpolateWholePartitionFunction): Boolean =
    function match {
      case _: InterpolateBFill => false
      case _: InterpolateLinear => true
    }
  // The first field of each function in the row projection. The projection of each
  // `ForwardSourceScan` holds one function, whose fields start at 0.
  private[this] val rowStart = functions.map(inputsOf(_).length).scanLeft(0)(_ + _).init
  /** The field that holds the value of the function whose fields start at `start`. */
  private[this] def valueField(start: Int): Int = start
  /** The field that says whether the ORDER BY value of that function is NULL. */
  private[this] def orderIsNullField(start: Int): Int = start + 1
  /** The field that holds the ORDER BY value of that function, for LINEAR only. */
  private[this] def timeField(start: Int): Int = start + 2
  private[this] def projection(fs: Seq[InterpolateWholePartitionFunction]): MutableProjection =
    newMutableProjection(fs.flatMap(inputsOf), inputSchema)
  private[this] val rowInputs = projection(functions.toImmutableArraySeq)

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

  // For each LINEAR function, the value and the time of the last source so far.
  private[this] val previous = new Array[Any](numFunctions)
  private[this] val previousTime = new Array[Long](numFunctions)

  // For each function, the scan that finds the first source after the current row. Its
  // projection holds that one function, whose fields start at 0.
  private[this] val scans = functions.indices.map { i =>
    new ForwardSourceScan(projection(Seq(functions(i))), isSource(_, 0), valueField(0),
      functions(i).dataType, if (isLinear(i)) timeField(0) else -1, timeIsDate(i))
  }.toArray

  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    input = rows
    var i = 0
    while (i < numFunctions) {
      previous(i) = null
      // The last row of the previous partition closed the scans, unless the partition was left
      // before its last row was written. Preparing a scan closes it first.
      scans(i).prepare(rows)
      i += 1
    }
  }

  /**
   * Closes the scans. A scan often stops before the end of its partition. When the partition has
   * spilled, closing it releases its spill readers.
   */
  private[this] def closeScans(): Unit = {
    var i = 0
    while (i < numFunctions) {
      scans(i).close()
      i += 1
    }
  }

  /** The LINEAR value of function `i` at `time`, or NULL when a side has no source. */
  private[this] def line(i: Int, index: Int, time: Long): Any = {
    if (previous(i) == null) {
      null
    } else {
      val scan = scans(i)
      scan.findAfter(index)
      if (scan.value == null) {
        null
      } else {
        // The helper orders the two sources by time, so a DESC window gets the same line.
        LinearInterpolation.interpolate(functions(i).dataType, previous(i), previousTime(i),
          scan.value, scan.time, time)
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
        if (isLinear(i) && isSource(inputs, start)) {
          previous(i) = InternalRow.copyValue(value)
          previousTime(i) = time(inputs, i, start)
        }
        value
      } else if (!isLinear(i)) {
        scans(i).findAfter(index)
        scans(i).value
      } else {
        line(i, index, time(inputs, i, start))
      }
      target.update(ordinal + i, result)
      i += 1
    }
    // After the last row of the partition, no scan is needed. Closing them here releases their
    // spill readers before the window operator buffers the next partition.
    if (index + 1L == input.length) {
      closeScans()
    }
  }

  override def currentLowerBound(): Int = throw SparkUnsupportedOperationException()

  override def currentUpperBound(): Int = throw SparkUnsupportedOperationException()
}

/**
 * The frame of [[GapFillNeighbors]], the window function of GAP FILL. It computes the struct of
 * each row of a partition in one pass in the window order, where the rows without a time come
 * first. It computes `next_time`, `first` and every value field of each FFILL, BFILL and LINEAR
 * column, in the layout of [[GapFillNeighbors]]. An iterator one row ahead gives the time of the
 * next row, and each BFILL or LINEAR column has an iterator that only moves forward and finds the
 * next non-NULL value. So each row is read a fixed number of times, also when the buffer has
 * spilled. Only rows with a time give values. The value fields of a row with a time hold the
 * values around that row, and those of a row without a time are NULL. [[GapFillRows]] decides
 * which rows it adds, and reads them only for the rows it adds next to the row.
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
  private[this] val methods = function.fillMethods.toArray
  private[this] val numColumns = methods.length
  // A DATE time is a number of days.
  private[this] val timeIsDate = timeType == DateType
  private[this] val types = function.valueColumns.map(_.dataType).toArray
  private[this] val result = new GenericInternalRow(function.dataType.length)
  // The first field of each value column in the result struct.
  private[this] val resultFields = GapFillNeighbors.firstValueFields(function.fillMethods)

  // The projections of this frame put the time first. `rowInputs` gives the time and a field for
  // every value column of a row, so value column `column` is at `inputValueField(column)`. The
  // field of a BFILL column is NULL, since its value is read only through its scan. `aheadTime`
  // gives the time of the row ahead. An ahead projection of one column gives the time and that
  // column's value, so the value is at `aheadValueField`.
  private[this] val timeField = 0
  private[this] def inputValueField(column: Int): Int = column + 1
  private[this] val aheadValueField = 1
  private[this] val rowInputs = newMutableProjection(
    function.timeColumn +: function.valueColumns.zip(methods).map {
      // A BFILL value is read only through its scan.
      case (value, GapFillMethod.BackwardFill) => Literal(null, value.dataType)
      case (value, _) => value
    }, inputSchema)
  private[this] val aheadTime = newMutableProjection(Seq(function.timeColumn), inputSchema)
  // Only BFILL and LINEAR columns read rows ahead, so only they get a scan, which finds the first
  // non-NULL value after the current row and its time. Each such column has its own scan, so
  // when the partition has spilled, each scan reads the spilled rows again and holds its own
  // spill reader open. One scan for all columns would have to keep the values found for each
  // column until the current row reaches them, so each column keeps its own scan. SPARK-63180
  // will cut the memory of these spill readers.
  private[this] val scans = function.valueColumns.zip(methods).zipWithIndex.map {
    case ((value, GapFillMethod.BackwardFill | GapFillMethod.Linear), column) =>
      new ForwardSourceScan(newMutableProjection(Seq(function.timeColumn, value), inputSchema),
        inputs => !inputs.isNullAt(timeField) && !inputs.isNullAt(aheadValueField),
        aheadValueField, types(column), timeField, timeIsDate)
    case ((_, GapFillMethod.ForwardFill), _) => null
    // A NULL or CONSTANT column reads no value around its row, so it is not in the frame.
    case ((_, method @ (GapFillMethod.Null | _: GapFillMethod.Constant)), _) =>
      throw SparkException.internalError(s"The GAP FILL frame has no $method column.")
  }.toArray

  private[this] var ahead: Iterator[UnsafeRow] = _
  private[this] var previousTimeIsNull = true
  // The index of the row that `write` gets next. The frame counts the rows itself.
  private[this] var rowIndex = 0L

  // For each FFILL or LINEAR column, the last non-NULL value so far, and for LINEAR its time.
  private[this] val last = new Array[Any](numColumns)
  private[this] val lastTime = new Array[Long](numColumns)

  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    // The last row of the previous partition closed the iterator one row ahead, unless the
    // partition was left before its last row was written.
    closeAhead()
    ahead = rows.generateIterator()
    if (ahead.hasNext) {
      ahead.next()
    }
    previousTimeIsNull = true
    rowIndex = 0L
    var column = 0
    while (column < numColumns) {
      last(column) = null
      // The last row of the previous partition closed the scans, unless the partition was left
      // before its last row was written. Preparing a scan closes it first.
      if (scans(column) != null) scans(column).prepare(rows)
      column += 1
    }
  }

  /** Closes the iterator one row ahead. When the partition has spilled, this releases a reader. */
  private[this] def closeAhead(): Unit = {
    ahead match {
      case closeable: Closeable => closeable.close()
      case _ =>
    }
    ahead = null
  }

  /**
   * Closes the BFILL and LINEAR scans. When the partition has spilled, closing them releases their
   * spill readers.
   */
  private[this] def closeScans(): Unit = {
    var column = 0
    while (column < numColumns) {
      if (scans(column) != null) scans(column).close()
      column += 1
    }
  }

  private[this] def time(row: InternalRow, at: Int): Long =
    if (timeIsDate) row.getInt(at) else row.getLong(at)

  private[this] def setTime(field: Int, value: Long): Unit =
    if (timeIsDate) result.setInt(field, value.toInt) else result.setLong(field, value)

  override def write(index: Int, current: InternalRow): Unit = {
    val inputs = rowInputs(current)
    val nextRow = if (ahead.hasNext) aheadTime(ahead.next()) else null
    val isLast = nextRow == null || nextRow.isNullAt(timeField)
    if (isLast) {
      result.setNullAt(GapFillNeighbors.NEXT_TIME_FIELD)
    } else {
      setTime(GapFillNeighbors.NEXT_TIME_FIELD, time(nextRow, timeField))
    }
    result.setBoolean(GapFillNeighbors.FIRST_FIELD, previousTimeIsNull)
    val hasTime = !inputs.isNullAt(timeField)
    previousTimeIsNull = !hasTime
    val rowTime = if (hasTime) time(inputs, timeField) else 0L
    if (!hasTime) {
      // A row without a time has no values around it, so every value field is NULL. A frame with
      // no value column has no such field.
      var ordinal = GapFillNeighbors.FIRST_VALUE_FIELD
      while (ordinal < result.numFields) {
        result.setNullAt(ordinal)
        ordinal += 1
      }
    } else {
      // Every row with a time gets its next BFILL and LINEAR values, also a row next to which
      // GAP FILL adds no row. Skipping such rows needs the first bin start after each row, which
      // for bins of a day or more in a time zone with clock changes is a calendar search. In a
      // benchmark, skipping made GAP FILL up to 41% slower with 1-day bins, and saved at most 24%
      // on 15-minute or 1-hour bins.
      var column = 0
      while (column < numColumns) {
        val firstField = resultFields(column)
        val field = inputValueField(column)
        methods(column) match {
          case GapFillMethod.ForwardFill =>
            if (!inputs.isNullAt(field)) {
              last(column) = InternalRow.copyValue(inputs.get(field, types(column)))
            }
            result.update(firstField, last(column))
          case GapFillMethod.BackwardFill =>
            scans(column).findAfter(rowIndex)
            result.update(firstField, scans(column).value)
          case GapFillMethod.Linear =>
            if (!inputs.isNullAt(field)) {
              last(column) = InternalRow.copyValue(inputs.get(field, types(column)))
              lastTime(column) = rowTime
            }
            val scan = scans(column)
            scan.findAfter(rowIndex)
            result.update(firstField, last(column))
            if (last(column) == null) {
              result.setNullAt(firstField + GapFillNeighbors.LAST_TIME_OFFSET)
            } else {
              setTime(firstField + GapFillNeighbors.LAST_TIME_OFFSET, lastTime(column))
            }
            result.update(firstField + GapFillNeighbors.NEXT_OFFSET, scan.value)
            if (scan.value == null) {
              result.setNullAt(firstField + GapFillNeighbors.NEXT_TIME_OFFSET)
            } else {
              setTime(firstField + GapFillNeighbors.NEXT_TIME_OFFSET, scan.time)
            }
          // A NULL or CONSTANT column reads no value around its row, so it is not in the frame.
          case GapFillMethod.Null | _: GapFillMethod.Constant =>
            throw SparkException.internalError(
              s"The GAP FILL frame has no ${methods(column)} column.")
        }
        column += 1
      }
    }
    var i = 0
    while (i < functions.length) {
      target.update(ordinal + i, result)
      i += 1
    }
    rowIndex += 1
    // After the last row of the partition, no iterator is needed. Closing them here releases their
    // spill readers before the window operator buffers the next partition.
    if (nextRow == null) {
      closeScans()
      closeAhead()
    }
  }

  override def currentLowerBound(): Int = throw SparkUnsupportedOperationException()

  override def currentUpperBound(): Int = throw SparkUnsupportedOperationException()
}
