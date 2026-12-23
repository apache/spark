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

import scala.util.Try

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkException, SparkFunSuite}
import org.apache.spark.internal.config.UNSAFE_SORTER_SPILL_READ_AHEAD_ENABLED
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression, GapFillNeighbors, GenericInternalRow, InterpolateBFill, InterpolateFFill, InterpolateFunction, InterpolateLinear, Lag, Literal, MutableProjection, NamedExpression, NthValue, OffsetWindowFunction, SortOrder, SpecificInternalRow, UnsafeProjection}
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
    // The frame leaves each partition before its last row.
    assert(fills.forall(_ == (1 +: (1 until spilledRows - 1))))
    // Each partition spills into several files, and the BFILL scan holds the first one open. The
    // count sees it when the frame leaves the first partition.
    assert(openedWhileLeaving >= 1, s"only $openedWhileLeaving spill files open")
    // Since no last row is written, only the next partition can close the scan's reader. Readers
    // left open would keep one spill file of every partition open until the task ended.
    assert(openedFiles <= 0, s"the frame left $openedFiles more spill files open")
  }

  test("a GAP FILL frame closes the spill reader of a partition it leaves early") {
    assume(openSpillFileCount().isDefined, "needs /proc/self/fd to list the open files")
    // Without read-ahead, each spill reader holds one open file and no extra thread.
    sc = new SparkContext("local", "WindowFunctionFrameSuite",
      new SparkConf(false).set(UNSAFE_SORTER_SPILL_READ_AHEAD_ENABLED, false))
    // One task, since a task closes the spill readers that are still open only when it ends.
    val (fills, openedFiles) = sc.parallelize(Seq(0), 1)
      .mapPartitions(_ => Iterator.single(spilledGapFill(GapFillMethod.ForwardFill)))
      .collect().head
    // The first row of each partition keeps its own value.
    assert(fills.forall(_ == 0))
    // Each partition spills into several files. The frame leaves each partition in its middle,
    // where its iterator one row ahead still holds a spill file open, so only the next partition
    // can close it. Readers left open would keep one spill file of every partition open until
    // the task ended.
    assert(openedFiles <= 0, s"the frame left $openedFiles more spill files open")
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
   * only the next `prepare` can release the spill readers of the frame. The rows are read with an
   * iterator that is closed before the next partition, so only the readers of the frame count.
   * Returns the value field of the first row of each partition, and how many more spill files the
   * JVM has open after the frame moved past the last partition than before the first one, while
   * the task still runs.
   */
  def spilledGapFill(method: GapFillMethod): (Seq[Int], Int) = {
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
          rows.add(toUnsafeRow(new GenericInternalRow(Array[Any](time, i))))
        }
        // The test needs spill readers, so every partition must write to disk.
        assert(rows.spillSize > spilledBefore, "a partition did not spill")
        frame.prepare(rows)
        val iterator = rows.generateIterator()
        try {
          (0 until spilledRows / 2).map { i =>
            frame.write(i, iterator.next())
            result.getStruct(0, function.dataType.length).getInt(valueField)
          }.head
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
}
