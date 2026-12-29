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

import java.io.{Closeable, File}
import java.nio.file.Files
import java.time.Duration

import scala.collection.mutable.ArrayBuffer
import scala.util.Try

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkException, SparkFunSuite}
import org.apache.spark.internal.config.UNSAFE_SORTER_SPILL_READ_AHEAD_ENABLED
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression, GapFillNeighbors, GenericInternalRow, InterpolateBFill, InterpolateFFill, InterpolateFunction, InterpolateLinear, Lag, Literal, MutableProjection, NamedExpression, NthValue, OffsetWindowFunction, SortOrder, SpecificInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.logical.GapFillMethod
import org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{DataType, DateType, IntegerType, TimestampNTZType}

/**
 * Tests for the window partition-size guard. Most frames track the per-row index and window
 * bounds in 32-bit `Int`s, so a partition larger than `Int.MaxValue` rows is rejected with a clear
 * error instead of silently producing wrong results, unless every frame declares
 * `supportsLargePartition` (LEAD/LAG and unbounded NTH_VALUE). See
 * `WindowEvaluatorFactoryBase.checkPartitionSizeLimit`.
 *
 * All frames here are real frames, so the tests read each frame's actual
 * `supportsLargePartition` rather than a value a stub was told to return.
 */
class WindowFunctionFrameSuite extends SparkFunSuite with LocalSparkContext {
  import WindowFunctionFrameSuite._

  /** Minimal factory exposing the protected partition-size guard for testing. */
  private class TestFactory extends WindowEvaluatorFactoryBase {
    override def windowExpression: Seq[NamedExpression] = Nil
    override def partitionSpec: Seq[Expression] = Nil
    override def orderSpec: Seq[SortOrder] = Nil
    override def childOutput: Seq[Attribute] = Nil
    override def spillSize: SQLMetric = null

    def check(numRows: Long, frames: WindowFunctionFrame*): Unit =
      checkPartitionSizeLimit(numRows, frames.toArray)
  }

  private val maxRows = Int.MaxValue.toLong
  private val attr = AttributeReference("v", IntegerType, nullable = true)()
  private val newProjection =
    (expressions: Seq[Expression], schema: Seq[Attribute]) =>
      MutableProjection.create(expressions, schema)

  private def target = new SpecificInternalRow(Seq(IntegerType))

  /** LAG(v, 1): a frameless offset frame. */
  private def lagFrame: WindowFunctionFrame =
    new FrameLessOffsetWindowFunctionFrame(
      target,
      ordinal = 0,
      Array[OffsetWindowFunction](Lag(attr, Literal(1), Literal(null, IntegerType), false)),
      Seq[Attribute](attr),
      newProjection,
      offset = -1)

  /** NTH_VALUE(v, 1) over the whole partition. */
  private def unboundedNthValueFrame: WindowFunctionFrame =
    new UnboundedOffsetWindowFunctionFrame(
      target,
      ordinal = 0,
      Array[OffsetWindowFunction](NthValue(attr, Literal(1), ignoreNulls = false)),
      Seq[Attribute](attr),
      newProjection,
      offset = 1)

  /** NTH_VALUE(v, 1) over UNBOUNDED PRECEDING AND CURRENT ROW; its `write` reads the row index. */
  private def unboundedPrecedingNthValueFrame: WindowFunctionFrame =
    new UnboundedPrecedingOffsetWindowFunctionFrame(
      target,
      ordinal = 0,
      Array[OffsetWindowFunction](NthValue(attr, Literal(1), ignoreNulls = false)),
      Seq[Attribute](attr),
      newProjection,
      offset = 1)

  /** An aggregate over the whole partition; inherits the default `supportsLargePartition`. */
  private def unboundedAggregateFrame: WindowFunctionFrame =
    new UnboundedWindowFunctionFrame(target, processor = null)

  test("frames declare whether they support partitions larger than Int.MaxValue rows") {
    assert(lagFrame.supportsLargePartition)
    assert(unboundedNthValueFrame.supportsLargePartition)
    assert(!unboundedPrecedingNthValueFrame.supportsLargePartition)
    // Fails if the `WindowFunctionFrame` default ever becomes `true`.
    assert(!unboundedAggregateFrame.supportsLargePartition)
  }

  test("partitions up to Int.MaxValue rows are allowed for every frame") {
    val factory = new TestFactory
    factory.check(0L, unboundedAggregateFrame)
    factory.check(maxRows, unboundedAggregateFrame, unboundedPrecedingNthValueFrame)
  }

  test("larger partitions are allowed when every frame supports them") {
    val factory = new TestFactory
    factory.check(maxRows + 1, lagFrame)
    factory.check(Long.MaxValue, lagFrame, unboundedNthValueFrame)
  }

  test("larger partitions are rejected with a clear error if any frame does not support them") {
    val factory = new TestFactory
    val e = intercept[SparkException] {
      factory.check(maxRows + 1, unboundedAggregateFrame)
    }
    assert(e.getCondition == "WINDOW_FUNCTION_PARTITION_SIZE_EXCEEDS_LIMIT")
    assert(e.getMessageParameters.get("numRows") == (maxRows + 1).toString)

    // A single unsupported frame alongside supported ones is enough to reject.
    intercept[SparkException] {
      factory.check(maxRows + 1, lagFrame, unboundedPrecedingNthValueFrame)
    }
  }

  /** A LAG(v, 1) frame whose cursor a test can move, to reach positions it cannot iterate to. */
  private class SeekableLagFrame(result: SpecificInternalRow)
    extends FrameLessOffsetWindowFunctionFrame(
      result,
      ordinal = 0,
      Array[OffsetWindowFunction](Lag(attr, Literal(1), Literal(null, IntegerType), false)),
      Seq[Attribute](attr),
      newProjection,
      offset = -1) {

    def startCursorAt(index: Int): Unit = {
      inputIndex = index
    }
  }

  test("LAG keeps returning real rows when its cursor crosses Int.MaxValue") {
    // `OffsetWindowFunctionFrameBase.inputIndex` is a `Long`. As an `Int` it would wrap negative
    // after Int.MaxValue rows, `inputIndex >= 0` would turn false, and every later row would
    // silently get the default value (NULL) instead of the lagged value. A partition that large
    // cannot be built in a unit test, so use a small array that reports a length above
    // Int.MaxValue and start the cursor just below the boundary.
    val values = Seq(10, 20, 30, 40, 50)
    val toUnsafeRow = UnsafeProjection.create(Array[DataType](IntegerType))
    val rows = new ExternalAppendOnlyUnsafeRowArray(
      null, null, null, null, 1024, 1L, 100, Long.MaxValue, 100, Long.MaxValue) {
      override def length: Long = maxRows + 10
    }
    values.foreach(v => rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](v)))))

    val result = target
    val frame = new SeekableLagFrame(result)
    frame.prepare(rows)
    frame.startCursorAt(Int.MaxValue - 1)

    // The cursor is at Int.MaxValue - 1, Int.MaxValue, Int.MaxValue + 1 and Int.MaxValue + 2 for
    // these four writes; the last two are past the boundary.
    values.take(4).zipWithIndex.foreach { case (expected, i) =>
      frame.write(i, InternalRow.empty)
      assert(!result.isNullAt(0), s"write $i returned the default value")
      assert(result.getInt(0) == expected, s"write $i")
    }
  }

  test("an INTERPOLATE frame writes its results from its position in the result row") {
    val v = AttributeReference("v", IntegerType)()
    val t = AttributeReference("t", IntegerType)()
    val rows = new ExternalAppendOnlyUnsafeRowArray(
      null, null, null, null, 1024, 1L, 100, Long.MaxValue, 100, Long.MaxValue)
    val toUnsafeRow = UnsafeProjection.create(Array[DataType](IntegerType, IntegerType))
    val values = Seq[Integer](null, 10, null, 30, null)
    values.zipWithIndex.foreach { case (value, i) =>
      rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](value, i))))
    }
    // The first position belongs to another frame of the same window.
    val result = new SpecificInternalRow(Seq(IntegerType, IntegerType, IntegerType))
    val frame = new InterpolateWindowFunctionFrame(result, 1,
      Array[InterpolateFunction](InterpolateFFill(v, Seq(t)), InterpolateBFill(v, Seq(t))),
      Seq(v, t), newProjection)
    frame.prepare(rows)
    val fills = (0 until rows.length.toInt).map { i =>
      result.setInt(0, -1)
      frame.write(i, toUnsafeRow(new GenericInternalRow(Array[Any](values(i), i))))
      assert(result.getInt(0) == -1, s"row $i")
      (Option(result.get(1, IntegerType)), Option(result.get(2, IntegerType)))
    }
    assert(fills == Seq((None, Some(10)), (Some(10), Some(10)), (Some(10), Some(30)),
      (Some(30), Some(30)), (Some(30), None)))
  }

  test("an INTERPOLATE frame keeps the fill state of each function apart") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val t = AttributeReference("t", IntegerType)()
    val rows = new ExternalAppendOnlyUnsafeRowArray(
      null, null, null, null, 1024, 1L, 100, Long.MaxValue, 100, Long.MaxValue)
    val toUnsafeRow =
      UnsafeProjection.create(Array[DataType](IntegerType, IntegerType, IntegerType))
    // a and b have their NULL values on different rows, and their next values on other rows.
    val values = Seq[(Integer, Integer)](
      (null, 2), (1, null), (null, 3), (null, null), (5, null), (null, 6))
    values.zipWithIndex.foreach { case ((x, y), i) =>
      rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](x, y, i))))
    }
    val result = new SpecificInternalRow(Seq.fill(4)(IntegerType))
    val frame = new InterpolateWindowFunctionFrame(result, 0, Array[InterpolateFunction](
      InterpolateFFill(a, Seq(t)), InterpolateBFill(a, Seq(t)),
      InterpolateFFill(b, Seq(t)), InterpolateBFill(b, Seq(t))), Seq(a, b, t), newProjection)
    frame.prepare(rows)
    val iterator = rows.generateIterator()
    val fills = values.indices.map { i =>
      frame.write(i, iterator.next())
      (0 until 4).map(f => Option(result.get(f, IntegerType)))
    }
    // FFILL and BFILL of a, then FFILL and BFILL of b.
    assert(fills == Seq(
      Seq(None, Some(1), Some(2), Some(2)),
      Seq(Some(1), Some(1), Some(2), Some(3)),
      Seq(Some(1), Some(5), Some(3), Some(3)),
      Seq(Some(1), Some(5), Some(3), Some(6)),
      Seq(Some(5), Some(5), Some(3), Some(6)),
      Seq(Some(5), None, Some(6), Some(6))))
  }

  test("a LINEAR fill between two sources that share its ORDER BY value takes one of them") {
    val v = AttributeReference("v", IntegerType)()
    val day = AttributeReference("day", DateType)()
    val rows = new ExternalAppendOnlyUnsafeRowArray(
      null, null, null, null, 1024, 1L, 100, Long.MaxValue, 100, Long.MaxValue)
    val toUnsafeRow = UnsafeProjection.create(Array[DataType](IntegerType, DateType))
    // A SQL query cannot fix the order of rows that share an ORDER BY value, so the rows come in
    // this order here. The NULL value on day 5 sits between the sources 20 and 40 of day 5.
    val input = Seq[(Integer, Int)]((10, 0), (20, 5), (null, 5), (40, 5), (null, 9))
    input.foreach { case (value, days) =>
      rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](value, days))))
    }
    val result = new SpecificInternalRow(Seq(IntegerType))
    val frame = new InterpolateWindowFunctionFrame(result, 0,
      Array[InterpolateFunction](InterpolateLinear(v, Seq(day))), Seq(v, day), newProjection)
    frame.prepare(rows)
    val iterator = rows.generateIterator()
    val fills = input.indices.map { i =>
      frame.write(i, iterator.next())
      Option(result.get(0, IntegerType))
    }
    assert(fills.take(2) == Seq(Some(10), Some(20)), fills)
    assert(Set[Option[Any]](Some(20), Some(40)).contains(fills(2)), fills)
    // The last NULL value has no source after it.
    assert(fills.drop(3) == Seq(Some(40), None), fills)
  }

  test("an INTERPOLATE frame closes its spill readers when the last row is written") {
    assume(openSpillFileCount().isDefined, "needs /proc/self/fd to list the open files")
    // Without read-ahead, each spill reader holds one open file and no extra thread.
    sc = new SparkContext("local", "WindowFunctionFrameSuite",
      new SparkConf(false).set(UNSAFE_SORTER_SPILL_READ_AHEAD_ENABLED, false))
    // One task, since a task closes the spill readers that are still open only when it ends.
    val (openedWhileScanning, openedFiles) = sc.parallelize(Seq(0), 1)
      .mapPartitions(_ => Iterator.single(bfillWithoutNextPartition()))
      .collect().head
    // The partition spills into 19 files. An iterator opens the spill file that holds its start
    // row when it is created, and later files only when it reaches them, so each BFILL scan, which
    // starts and stops in the first file, holds one open file. The count sees them while the scans
    // are open.
    assert(openedWhileScanning >= bfillFunctions, s"only $openedWhileScanning spill files open")
    // The frame must release the readers of all its functions after the last row, before any next
    // partition is prepared, so a close that skips any of the 10 functions fails too.
    assert(openedFiles <= 0, s"the frame left $openedFiles more spill files open")
  }

  test("an INTERPOLATE frame closes the spill readers of a partition it leaves early") {
    assume(openSpillFileCount().isDefined, "needs /proc/self/fd to list the open files")
    // Without read-ahead, each spill reader holds one open file and no extra thread.
    sc = new SparkContext("local", "WindowFunctionFrameSuite",
      new SparkConf(false).set(UNSAFE_SORTER_SPILL_READ_AHEAD_ENABLED, false))
    // One task, since a task closes the spill readers that are still open only when it ends.
    val (fills, openedWhileLeaving, openedFiles) = sc.parallelize(Seq(0), 1)
      .mapPartitions(_ => Iterator.single(spilledBFill()))
      .collect().head
    // The only NULL value of each partition, in its first row, gets the value of the second row.
    // The frame leaves each partition before its last row. The diff shows which partition differs.
    val expected = 1 +: (1 until spilledRows - 1)
    assert(fills === Seq.fill(spilledPartitions)(expected))
    // Each partition spills into several files, and the BFILL scan holds the first one open. The
    // count sees it when the frame leaves the first partition.
    assert(openedWhileLeaving >= 1, s"only $openedWhileLeaving spill files open")
    // Since no last row is written, only the next partition can close the scan's reader. Readers
    // left open would keep one spill file of every partition open until the task ended.
    assert(openedFiles <= 0, s"the frame left $openedFiles more spill files open")
  }

  test("a GAP FILL frame closes the spill readers of a partition it leaves early") {
    assume(openSpillFileCount().isDefined, "needs /proc/self/fd to list the open files")
    // Without read-ahead, each spill reader holds one open file and no extra thread.
    sc = new SparkContext("local", "WindowFunctionFrameSuite",
      new SparkConf(false).set(UNSAFE_SORTER_SPILL_READ_AHEAD_ENABLED, false))
    // Row i has the value i + 1 when i is even and NULL when it is odd. For FFILL and as the last
    // LINEAR value, an even row keeps its own value and an odd row gets the value of the row
    // before, i. For BFILL, a row gets the first value after it: i + 3 for an even row and i + 2
    // for an odd row. `next_time` is the time of the next row, which is 10 + i minutes.
    Seq(GapFillMethod.ForwardFill -> 0, GapFillMethod.BackwardFill -> 2,
        GapFillMethod.Linear -> 0).foreach {
      case (method, offset) =>
        // One task, since a task closes the spill readers that are still open only when it ends.
        val (fills, openedFiles) = sc.parallelize(Seq(0), 1)
          .mapPartitions(_ => Iterator.single(spilledGapFill(method)))
          .collect().head
        // A NULL field reads as None, so a frame that writes NULL in any row fails, and the diff
        // shows which partition differs.
        val expected = (0 until spilledRows / 2).map { i =>
          (Some(if (i % 2 == 0) i + 1 + offset else i + offset), Some((10L + i) * minute))
        }
        assert(fills === Seq.fill(spilledPartitions)(expected), method)
        // Each partition spills into several files. The frame leaves each partition in its
        // middle, where its iterator one row ahead, and for BFILL or LINEAR the scan of the
        // column, still hold a spill file open, so only the next partition can close them.
        // Readers left open would keep spill files of every partition open until the task ended.
        assert(openedFiles <= 0, s"$method: the frame left $openedFiles more spill files open")
    }
  }

  test("a GAP FILL frame writes the BFILL and LINEAR fields of every row with one scan each") {
    sc = new SparkContext("local", "WindowFunctionFrameSuite", new SparkConf(false))
    val (fills, starts) = sc.parallelize(Seq(0), 1)
      .mapPartitions(_ => Iterator.single(gapFillLateGap()))
      .collect().head
    // Both columns are NULL in rows 151 to 154, so rows 150 to 154 get row 155 as the next value.
    // The fields are the BFILL value, then the last value and time and the next value and time of
    // LINEAR. Every row with a time gets its fields, also a row after which GAP FILL adds no row.
    assert(fills(150) == Seq(155, 150, 150 * minute, 155, 164 * minute))
    assert(fills(152) == Seq(155, 150, 150 * minute, 155, 164 * minute))
    assert(fills(10) == Seq(11, 10, 10 * minute, 11, 11 * minute))
    // The last row has no row after it.
    assert(fills(199) == Seq(null, 199, 208 * minute, null, null))
    // Each scan starts after the first row and only moves forward, so each column reads the
    // partition once more.
    assert(starts == Seq(1, 1))
  }

  test("a GAP FILL frame closes its iterators after the last row of a partition") {
    sc = new SparkContext("local", "WindowFunctionFrameSuite", new SparkConf(false))
    val (opened, closed) = sc.parallelize(Seq(0), 1)
      .mapPartitions(_ => Iterator.single(gapFillIterators()))
      .collect().head
    // The iterator one row ahead and the scans of the BFILL and the LINEAR column are closed
    // after the last row is written, before any next partition is prepared.
    assert(opened == 3)
    assert(closed == 3)
  }

  test("a scan finds the next source after the row it is asked for, also after skipped rows") {
    sc = new SparkContext("local", "WindowFunctionFrameSuite", new SparkConf(false))
    val found = sc.parallelize(Seq(0), 1)
      .mapPartitions(_ => Iterator.single(scanSkippingRows()))
      .collect().head
    // Rows 2, 4 and 8 have a value. After row 0, the next source is row 2. Rows 1 to 5 are
    // skipped, so after row 6 the next source is row 8, not row 4. After row 8 there is none.
    assert(found == Seq(Some(2), Some(8), None))
  }
}

object WindowFunctionFrameSuite {
  val spilledPartitions = 20
  val spilledRows = 50
  val bfillFunctions = 10
  val minute: Long = Duration.ofMinutes(1).toNanos / 1000

  /**
   * The number of spill files (temp_local_ blocks) this JVM has open, if it can list its open
   * files. Only spill files count, since other threads open files too.
   */
  def openSpillFileCount(): Option[Int] =
    Option(new File("/proc/self/fd").listFiles()).map(_.count { fd =>
      // A file closed after the listing has no link left to read.
      Try(Files.readSymbolicLink(fd.toPath).toString).toOption.exists(_.contains("temp_local_"))
    })

  /**
   * Computes the GAP FILL window function of `spilledPartitions` partitions of `spilledRows` rows
   * with one value column that `method` fills, in one buffer that spills every 10 rows. The first
   * row of each partition is followed by a gap. The frame leaves each partition in its middle, so
   * only the next `prepare` can release the spill readers of the frame: its iterator one row ahead,
   * and the scan of a BFILL or LINEAR column. The rows are read with an
   * iterator that is closed before the next partition, so only the readers of the frame count.
   * The value of row `i` of a partition is `i + 1` when `i` is even and NULL when it is odd, so
   * FFILL and LINEAR carry a value over each odd row, and no value is 0, which `getInt` returns
   * for a NULL field. Returns the value field and the `next_time` field of each row that the frame
   * writes, which are the first `spilledRows / 2` rows of each partition, with None for a NULL
   * field. It also returns how many more spill files the JVM has open after the frame moved past
   * the last partition than before the first one, while the task still runs.
   */
  def spilledGapFill(method: GapFillMethod): (Seq[Seq[(Option[Int], Option[Long])]], Int) = {
    val t = AttributeReference("t", TimestampNTZType)()
    val v = AttributeReference("v", IntegerType)()
    val function = GapFillNeighbors(t, Seq(v), Seq(method),
      binWidth = Literal(Duration.ofMinutes(1)), alignTo = Literal(0L, TimestampNTZType),
      rangeStart = None, rangeEnd = None, maxGap = None, timeZoneId = None)
    val result = new SpecificInternalRow(Seq(function.dataType))
    val frame = new GapFillNeighborsWindowFunctionFrame(result, 0, Array(function), Seq(t, v),
      (expressions, schema) => MutableProjection.create(expressions, schema))
    val rows = new ExternalAppendOnlyUnsafeRowArray(1, Long.MaxValue, 10, Long.MaxValue)
    val toUnsafeRow = UnsafeProjection.create(Array[DataType](TimestampNTZType, IntegerType))
    val valueField = GapFillNeighbors.firstValueFields(function.fillMethods).head
    val before = openSpillFileCount().get
    try {
      val fills = (0 until spilledPartitions).map { _ =>
        rows.clear()
        val spilledBefore = rows.spillSize
        (0 until spilledRows).foreach { i =>
          // A gap of 10 minutes after the first row, then one row each minute.
          val time = if (i == 0) 0L else (9 + i) * minute
          val value = if (i % 2 == 1) null else i + 1
          rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](time, value))))
        }
        // The test needs spill readers, so every partition must write to disk.
        assert(rows.spillSize > spilledBefore, "a partition did not spill")
        frame.prepare(rows)
        val iterator = rows.generateIterator()
        try {
          (0 until spilledRows / 2).map { i =>
            frame.write(i, iterator.next())
            val struct = result.getStruct(0, function.dataType.length)
            val nextTimeField = GapFillNeighbors.NEXT_TIME_FIELD
            (if (struct.isNullAt(valueField)) None else Some(struct.getInt(valueField)),
              if (struct.isNullAt(nextTimeField)) None else Some(struct.getLong(nextTimeField)))
          }
        } finally {
          iterator match {
            case closeable: Closeable => closeable.close()
            case _ =>
          }
        }
      }
      // Move the frame past the last partition, as the window operator does for the next one.
      rows.clear()
      frame.prepare(rows)
      (fills, openSpillFileCount().get - before)
    } finally {
      rows.clear()
    }
  }

  /**
   * Computes the GAP FILL window function of one partition of 50 rows with one BFILL and one LINEAR
   * column, in a buffer that spills every 10 rows. Returns how many iterators the frame opened on
   * the buffer and how many of them it closed when the last row was written.
   */
  def gapFillIterators(): (Int, Int) = {
    val t = AttributeReference("t", TimestampNTZType)()
    val v = AttributeReference("v", IntegerType)()
    val w = AttributeReference("w", IntegerType)()
    val function = GapFillNeighbors(t, Seq(v, w),
      Seq(GapFillMethod.BackwardFill, GapFillMethod.Linear),
      binWidth = Literal(Duration.ofMinutes(1)), alignTo = Literal(0L, TimestampNTZType),
      rangeStart = None, rangeEnd = None, maxGap = None, timeZoneId = None)
    val result = new SpecificInternalRow(Seq(function.dataType))
    val frame = new GapFillNeighborsWindowFunctionFrame(result, 0, Array(function), Seq(t, v, w),
      (expressions, schema) => MutableProjection.create(expressions, schema))
    var opened = 0
    var closed = 0
    // A real buffer whose iterators also count their closes, which the result does not show.
    val rows = new ExternalAppendOnlyUnsafeRowArray(1, Long.MaxValue, 10, Long.MaxValue) {
      override def generateIterator(startIndex: Int): Iterator[UnsafeRow] = {
        val inner = super.generateIterator(startIndex)
        opened += 1
        new Iterator[UnsafeRow] with Closeable {
          override def hasNext: Boolean = inner.hasNext
          override def next(): UnsafeRow = inner.next()
          override def close(): Unit = {
            closed += 1
            inner match {
              case closeable: Closeable => closeable.close()
              case _ =>
            }
          }
        }
      }
    }
    val toUnsafeRow =
      UnsafeProjection.create(Array[DataType](TimestampNTZType, IntegerType, IntegerType))
    val numRows = 50
    try {
      (0 until numRows).foreach { i =>
        // One row every two minutes, and a value in every seventh row.
        val value = if (i % 7 == 0) Integer.valueOf(i) else null
        rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](i * 2 * minute, value, value))))
      }
      assert(rows.spillSize > 0, "the partition did not spill")
      // The iterator that reads the rows is opened before the counts start, so that only the
      // iterators of the frame count.
      val iterator = rows.generateIterator()
      opened = 0
      closed = 0
      frame.prepare(rows)
      (0 until numRows).foreach(i => frame.write(i, iterator.next()))
      val counts = (opened, closed)
      iterator match {
        case closeable: Closeable => closeable.close()
        case _ =>
      }
      counts
    } finally {
      rows.clear()
    }
  }

  /**
   * Scans 10 rows in which only rows 2, 4 and 8 have a value, for the next source after row 0,
   * then row 6, then row 8, and returns what each search found.
   */
  def scanSkippingRows(): Seq[Option[Int]] = {
    val v = AttributeReference("v", IntegerType)()
    val scan = new ForwardSourceScan(MutableProjection.create(Seq(v), Seq(v)), !_.isNullAt(0),
      valueField = 0, valueType = IntegerType, timeField = -1, timeIsDate = false)
    val rows = new ExternalAppendOnlyUnsafeRowArray(100, Long.MaxValue, 100, Long.MaxValue)
    val toUnsafeRow = UnsafeProjection.create(Array[DataType](IntegerType))
    try {
      (0 until 10).foreach { i =>
        val value = if (i == 2 || i == 4 || i == 8) Integer.valueOf(i) else null
        rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](value))))
      }
      scan.prepare(rows)
      Seq(0L, 6L, 8L).map { index =>
        scan.findAfter(index)
        Option(scan.value).map(_.asInstanceOf[Int])
      }
    } finally {
      scan.close()
      rows.clear()
    }
  }

  /**
   * Fills `spilledPartitions` partitions of `spilledRows` rows with an INTERPOLATE_BFILL frame,
   * in one buffer that spills every 10 rows. Only the first row of each partition has a NULL
   * value. The frame leaves each partition before its last row, so only the close in `prepare`
   * can release the readers. The window operators write every row of a partition before they
   * prepare the next one, so that close guards a caller that leaves a partition early. The rows
   * are read with an iterator that is closed before the next partition, so only the readers of
   * the frame count. Returns the result of each partition, how many more spill files the JVM has
   * open when the frame leaves the first partition, and how many after the frame moved past the
   * last partition, each compared with before the first one, while the task still runs.
   */
  def spilledBFill(): (Seq[Seq[Int]], Int, Int) = {
    val v = AttributeReference("v", IntegerType)()
    val t = AttributeReference("t", IntegerType)()
    val result = new SpecificInternalRow(Seq(IntegerType))
    val frame = new InterpolateWindowFunctionFrame(result, 0,
      Array[InterpolateFunction](InterpolateBFill(v, Seq(t))), Seq(v, t),
      (expressions, schema) => MutableProjection.create(expressions, schema))
    val rows = new ExternalAppendOnlyUnsafeRowArray(1, Long.MaxValue, 10, Long.MaxValue)
    val toUnsafeRow = UnsafeProjection.create(Array[DataType](IntegerType, IntegerType))
    val before = openSpillFileCount().get
    var openedWhileLeaving = -1
    try {
      val fills = (0 until spilledPartitions).map { _ =>
        rows.clear()
        val spilledBefore = rows.spillSize
        (0 until spilledRows).foreach { i =>
          val value = if (i == 0) null else Integer.valueOf(i)
          rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](value, i))))
        }
        // The test needs spill readers, so every partition must write to disk.
        assert(rows.spillSize > spilledBefore, "a partition did not spill")
        frame.prepare(rows)
        val iterator = rows.generateIterator()
        val partitionFills = try {
          (0 until spilledRows - 1).map { i =>
            frame.write(i, iterator.next())
            result.getInt(0)
          }
        } finally {
          iterator match {
            case closeable: Closeable => closeable.close()
            case _ =>
          }
        }
        if (openedWhileLeaving < 0) openedWhileLeaving = openSpillFileCount().get - before
        partitionFills
      }
      // Move the frame past the last partition, as the window operator does for the next one.
      rows.clear()
      frame.prepare(rows)
      (fills, openedWhileLeaving, openSpillFileCount().get - before)
    } finally {
      rows.clear()
    }
  }

  /**
   * Fills one partition of 200 rows with a frame of `bfillFunctions` INTERPOLATE_BFILL functions,
   * in a buffer that spills every 10 rows. Only the first row has a NULL value, so each function
   * starts its own scan there. Returns how many more spill files the JVM has open after the first
   * row is written, while the scans are open, and after the last row is written, each compared
   * with before the partition was buffered, while the task still runs and before any next
   * partition is prepared.
   */
  def bfillWithoutNextPartition(): (Int, Int) = {
    val v = AttributeReference("v", IntegerType)()
    val t = AttributeReference("t", IntegerType)()
    val result = new SpecificInternalRow(Seq.fill(bfillFunctions)(IntegerType))
    val frame = new InterpolateWindowFunctionFrame(result, 0,
      Array.fill[InterpolateFunction](bfillFunctions)(InterpolateBFill(v, Seq(t))), Seq(v, t),
      (expressions, schema) => MutableProjection.create(expressions, schema))
    val rows = new ExternalAppendOnlyUnsafeRowArray(1, Long.MaxValue, 10, Long.MaxValue)
    val toUnsafeRow = UnsafeProjection.create(Array[DataType](IntegerType, IntegerType))
    val numRows = 200
    val before = openSpillFileCount().get
    try {
      (0 until numRows).foreach { i =>
        val value = if (i == 0) null else Integer.valueOf(i)
        rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](value, i))))
      }
      assert(rows.spillSize > 0, "the partition did not spill")
      frame.prepare(rows)
      val iterator = rows.generateIterator()
      var openedWhileScanning = -1
      (0 until numRows).foreach { i =>
        frame.write(i, iterator.next())
        (0 until bfillFunctions).foreach { f =>
          assert(result.getInt(f) == (if (i == 0) 1 else i), s"row $i, function $f")
        }
        if (i == 0) openedWhileScanning = openSpillFileCount().get - before
      }
      (openedWhileScanning, openSpillFileCount().get - before)
    } finally {
      rows.clear()
    }
  }

  /**
   * Computes the GAP FILL window function of one partition of 200 rows with one BFILL and one
   * LINEAR column, in a buffer that spills every 10 rows. Only row 150 is followed by a gap, and
   * both columns are NULL in rows 151 to 154. Returns the BFILL and LINEAR fields of each row, and
   * the start row of each iterator that the frame creates after it is prepared.
   */
  def gapFillLateGap(): (Seq[Seq[Any]], Seq[Int]) = {
    val t = AttributeReference("t", TimestampNTZType)()
    val v = AttributeReference("v", IntegerType)()
    val w = AttributeReference("w", IntegerType)()
    val function = GapFillNeighbors(t, Seq(v, w),
      Seq(GapFillMethod.BackwardFill, GapFillMethod.Linear),
      binWidth = Literal(Duration.ofMinutes(1)), alignTo = Literal(0L, TimestampNTZType),
      rangeStart = None, rangeEnd = None, maxGap = None, timeZoneId = None)
    val result = new SpecificInternalRow(Seq(function.dataType))
    val frame = new GapFillNeighborsWindowFunctionFrame(result, 0, Array(function), Seq(t, v, w),
      (expressions, schema) => MutableProjection.create(expressions, schema))
    val starts = ArrayBuffer[Int]()
    // A real buffer that also records the start row of each iterator, which the result alone does
    // not show.
    val rows = new ExternalAppendOnlyUnsafeRowArray(1, Long.MaxValue, 10, Long.MaxValue) {
      override def generateIterator(startIndex: Int): Iterator[UnsafeRow] = {
        starts += startIndex
        super.generateIterator(startIndex)
      }
    }
    val toUnsafeRow =
      UnsafeProjection.create(Array[DataType](TimestampNTZType, IntegerType, IntegerType))
    val numRows = 200
    try {
      (0 until numRows).foreach { i =>
        // One row each minute, with a gap of 10 minutes after row 150.
        val time = (if (i <= 150) i else i + 9) * minute
        val value = if (i > 150 && i < 155) null else Integer.valueOf(i)
        rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](time, value, value))))
      }
      assert(rows.spillSize > 0, "the partition did not spill")
      val iterator = rows.generateIterator()
      frame.prepare(rows)
      starts.clear()
      // The struct starts with the time of the next row and whether the row is the first one, and
      // the value fields of both columns follow up to the end of the struct.
      val firstValueField = GapFillNeighbors.firstValueFields(function.fillMethods).head
      val fills = (0 until numRows).map { i =>
        frame.write(i, iterator.next())
        val struct = result.getStruct(0, function.dataType.length)
        (firstValueField until function.dataType.length).map { field =>
          if (struct.isNullAt(field)) null else struct.get(field, function.dataType(field).dataType)
        }
      }
      (fills, starts.toSeq)
    } finally {
      rows.clear()
    }
  }
}
