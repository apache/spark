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

import org.apache.spark.TaskContext
import org.apache.spark.memory.TaskMemoryManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, FrameType, GroupFrame, MutableProjection, RangeFrame, RowFrame, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.aggregate.DeclarativeAggregate
import org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf

/**
 * Window function frame backed by [[WindowSegmentTree]]. Handles two frame
 * shapes:
 *  - **Sliding** (`ubound = Some(...)`): both edges move; mirrors
 *    [[SlidingWindowFunctionFrame]]. O(N log W) total.
 *  - **Shrinking** (`ubound = None`): upper edge pinned to partition end
 *    (`BETWEEN <lower> AND UNBOUNDED FOLLOWING`); replaces
 *    [[UnboundedFollowingWindowFunctionFrame]]'s O(N^2) full recompute with
 *    O(N log N).
 *
 * Eligibility, build, spill, and memory accounting are identical for both
 * shapes; only the per-row cursor logic differs (admit+drop for sliding,
 * drop-only for shrinking).
 *
 * For partitions below `spark.sql.window.segmentTree.minPartitionRows`,
 * delegates to a frame produced by `fallbackFactory`.
 *
 * @note Not thread-safe.
 */
private[window] final class SegmentTreeWindowFunctionFrame(
    target: InternalRow,
    processor: AggregateProcessor,
    functions: Array[DeclarativeAggregate],
    inputSchema: Seq[Attribute],
    frameType: FrameType,
    lbound: BoundOrdering,
    ubound: Option[BoundOrdering],
    fallbackFactory: () => WindowFunctionFrame,
    newMutableProjection: (Seq[Expression], Seq[Attribute]) => MutableProjection,
    conf: SQLConf,
    maxCachedBlocks: Option[Int],
    taskMemoryManager: TaskMemoryManager,
    numSegmentTreeFrames: Option[SQLMetric] = None,
    numSegmentTreeFallbackFrames: Option[SQLMetric] = None)
  extends WindowFunctionFrame with AutoCloseable {

  require(frameType == RowFrame || frameType == RangeFrame || frameType == GroupFrame,
    s"SegmentTreeWindowFunctionFrame supports RowFrame, RangeFrame or GroupFrame, got $frameType")

  // True when this is a shrinking-frame (UnboundedFollowing) instance.
  // Shorthand to avoid repeated `ubound.isEmpty` reads in hot loops.
  private[this] val shrinking: Boolean = ubound.isEmpty

  private[this] var fallback: WindowFunctionFrame = _
  private[this] var tree: WindowSegmentTree = _

  /**
   * Allocate a fresh fallback frame via `fallbackFactory`. Called lazily
   * from `prepare()` on the small-partition path.
   */
  private[window] def newFallback(): WindowFunctionFrame = fallbackFactory()

  /** Test hook: whether the fallback frame has been lazily allocated. */
  private[window] def fallbackAllocated: Boolean = fallback != null

  // ---- RowFrame-only driver state ----
  // `boundIter` advances `upperBound` one row at a time; the lower bound is
  // pure index arithmetic under RowFrame.
  private[this] var boundIter: Iterator[UnsafeRow] = _
  private[this] var nextRow: UnsafeRow = _

  // ---- Value/group-bound driver state ----
  // Two cursors over `rowArray`; `lowerRow` / `upperRow` hold the buffered
  // head of each cursor, pre-fetched in `prepare` so the bound's `compare`
  // is never called with a null row on round 0.
  //
  // Spill-safety invariant: when `rowArray` spills, its iterator reuses a
  // single `UnsafeRow` whose pointer is rebound on each `next()`. Tolerated
  // here because the cursor is **read-before-advance**: each `writeOrdered`
  // iteration reads `lowerRow` / `upperRow` for comparison before calling
  // `getNextOrNull(...)`. DO NOT cache a historical row into a separate
  // field without an explicit `.copy()`; the shared reusable UnsafeRow
  // would silently mutate. `PeerGroupCursor` retains a copy of the current
  // peer group's projected ordering key.
  private[this] var lowerIter: Iterator[UnsafeRow] = _
  private[this] var upperIter: Iterator[UnsafeRow] = _
  private[this] var lowerRow: UnsafeRow = _
  private[this] var upperRow: UnsafeRow = _

  // Shared endpoints: monotone across `write()` calls within a partition.
  private[this] var lowerBound: Int = 0
  private[this] var upperBound: Int = 0

  /**
   * Runtime dispatch flag: when `true`, `write()`, `currentLowerBound()`, and
   * `currentUpperBound()` delegate to the wrapped fallback frame produced by
   * `fallbackFactory` (small-partition path). The fallback type is shape-
   * dependent: [[SlidingWindowFunctionFrame]] for moving frames and
   * [[UnboundedFollowingWindowFunctionFrame]] for shrinking frames. Set by
   * `prepare()` based on partition size vs.
   * `spark.sql.window.segmentTree.minPartitionRows`.
   */
  private[window] var fallbackUsed: Boolean = false

  // Register close() once per frame instance so the tree's block cache and
  // any open row-array iterators are released when the task completes.
  // Registering here (vs. inside the factory closure) avoids duplicate
  // listeners when the factory is invoked multiple times per task.
  {
    val tc = TaskContext.get()
    if (tc != null) {
      tc.addTaskCompletionListener[Unit](_ => close())
    }
  }

  override def prepare(rows: ExternalAppendOnlyUnsafeRowArray): Unit = {
    // INVARIANT: sole call site is `WindowPartitionEvaluator.fetchNextPartition`;
    // `prepare` is called exactly once per (partition, frame). No mid-partition
    // retry is supported.
    //
    // Ordering (matches `OffsetWindowFunctionFrameBase.prepare`): commit to a
    // path first (allocate+prepare the fallback, or build the tree), and only
    // then reset the opposite path's cached state. If the committing action
    // throws, the frame stays in its previous (possibly stale but
    // self-consistent) state; a thrown `prepare` is fatal for the task.
    if (rows.length < conf.windowSegmentTreeMinPartitionRows) {
      if (fallback == null) fallback = newFallback()
      fallback.prepare(rows)  // may throw -- frame unchanged on failure
      // Commit fallback path only after `prepare` succeeded.
      resetSegtreeState()
      fallbackUsed = true
      numSegmentTreeFallbackFrames.foreach(_ += 1)
      return
    }
    // A discarded sliding fallback will not get another prepare() to close its cursor.
    closeFallback()
    resetSegtreeState()
    fallbackUsed = false
    tree = new WindowSegmentTree(
      functions,
      inputSchema,
      newMutableProjection,
      fanout = conf.windowSegmentTreeFanout,
      blockSize = conf.windowSegmentTreeBlockSize,
      maxCachedBlocks = maxCachedBlocks,
      taskMemoryManager = taskMemoryManager)
    // Tree holds a reference to `rows` (caller-owned); no extra copy.
    tree.build(rows)
    // Count only on the successful segtree path: if `tree.build` throws,
    // the counter is not bumped.
    numSegmentTreeFrames.foreach(_ += 1)
    lbound.prepare()
    ubound.foreach(_.prepare())
    if (shrinking) {
      // Upper bound pinned to partition end; never moves.
      upperBound = tree.size
      frameType match {
        case RowFrame =>
          // RowFrame lower-bound advance is pure index arithmetic; no iterator.
        case RangeFrame | GroupFrame =>
          lowerIter = rows.generateIterator()
          lowerRow = WindowFunctionFrame.getNextOrNull(lowerIter)
      }
    } else {
      frameType match {
        case RowFrame =>
          boundIter = rows.generateIterator()
          nextRow = WindowFunctionFrame.getNextOrNull(boundIter)
        case RangeFrame | GroupFrame =>
          lowerIter = rows.generateIterator()
          upperIter = rows.generateIterator()
          // Pre-seed cursor heads so the bound's `compare` never dereferences
          // null on round 0. Either may be null if `rows` is empty; the advance
          // loops' `!= null` / `< upperBound` guards handle that.
          lowerRow = WindowFunctionFrame.getNextOrNull(lowerIter)
          upperRow = WindowFunctionFrame.getNextOrNull(upperIter)
      }
    }
  }

  /** Release prior segtree-path cached state (tree + row-cursors + bounds). */
  private def resetSegtreeState(): Unit = {
    if (tree != null) {
      tree.close()
      tree = null
    }
    closeIters()
    nextRow = null
    lowerRow = null
    upperRow = null
    lowerBound = 0
    upperBound = 0
  }

  override def write(index: Int, current: InternalRow): Unit = {
    if (fallbackUsed) {
      fallback.write(index, current)
      return
    }
    frameType match {
      case RowFrame => writeRow(index, current)
      case RangeFrame | GroupFrame => writeOrdered(index, current)
    }
  }

  // `writeRow`/`writeOrdered` maintain the `(lowerBound, upperBound)` monotone
  // cursor invariant for both sliding and shrinking frame shapes:
  //
  //   - Sliding (`ubound.isDefined`, mirrors `SlidingWindowFunctionFrame.write`):
  //     run admit-then-drop (no buffer to maintain) instead of drop-then-admit.
  //     The admit loop below (`if (!shrinking)`) extends `upperBound`; the drop
  //     loop advances `lowerBound`. Any future fix to Sliding's boundary
  //     semantics must be mirrored here; equivalence is guarded by
  //     `SegmentTreeWindowFunctionSuite` flag-on/off tests
  //     (`checkSqlEquivalence`, `feature flag off ...`, fallback tests)
  //     against the Sliding baseline.
  //
  //   - Shrinking (`ubound.isEmpty`, upper is `tree.size`): drop-only. The admit
  //     loop is skipped; only `lowerBound` advances each step. Equivalence is
  //     guarded by `UnboundedFollowingSegmentTreeSuite` against the
  //     `UnboundedFollowingWindowFunctionFrame` baseline.
  //
  // In both shapes, the segtree's `query(lowerBound, upperBound, ...)` is
  // re-issued only when `boundsChanged` is true.
  private def writeRow(index: Int, current: InternalRow): Unit = {
    var boundsChanged = index == 0

    if (!shrinking) {
      val ub = ubound.get
      // admit loop: extend upperBound; if a candidate is already below the
      // lower bound, advance lowerBound in lock-step to preserve invariant
      // (0 <= lowerBound <= upperBound <= tree.size).
      while (nextRow != null &&
          ub.compare(nextRow, upperBound, current, index) <= 0) {
        if (lbound.compare(nextRow, lowerBound, current, index) < 0) {
          lowerBound += 1
        }
        nextRow = WindowFunctionFrame.getNextOrNull(boundIter)
        upperBound += 1
        boundsChanged = true
      }
    }
    // drop loop: advance lowerBound to the frame's left edge. RowFrame's
    // `lbound.compare` is pure index arithmetic so the input row is unread;
    // `lowerBound < upperBound` is the second defense.
    while (lowerBound < upperBound &&
        lbound.compare(null, lowerBound, current, index) < 0) {
      lowerBound += 1
      boundsChanged = true
    }

    if (boundsChanged) {
      tree.queryInto(lowerBound, upperBound, processor, target)
    }
  }

  private def writeOrdered(index: Int, current: InternalRow): Unit = {
    var boundsChanged = index == 0

    if (!shrinking) {
      val ub = ubound.get
      // admit loop (upper edge). `RangeBoundOrdering.compare` ignores its index
      // arguments; `GroupBoundOrdering` uses them to place the row in a peer group.
      while (upperRow != null &&
          ub.compare(upperRow, upperBound, current, index) <= 0) {
        upperBound += 1
        upperRow = WindowFunctionFrame.getNextOrNull(upperIter)
        boundsChanged = true
      }
    }

    // drop loop (lower edge): strict `< 0`, guarded by
    // `lowerBound < upperBound` so drop never overruns admit -- this also
    // ensures `lowerRow` is non-null when reached (if the iterator
    // exhausts, `lowerBound` has already caught up to `numRows >=
    // upperBound`, so the guard stops the loop first).
    while (lowerBound < upperBound &&
        lbound.compare(lowerRow, lowerBound, current, index) < 0) {
      lowerBound += 1
      lowerRow = WindowFunctionFrame.getNextOrNull(lowerIter)
      boundsChanged = true
    }

    if (boundsChanged) {
      // Empty frame is handled inside `queryInto`, which initializes the
      // processor and emits the aggregate's zero/identity value -- same as
      // `SlidingWindowFunctionFrame` with an empty buffer.
      tree.queryInto(lowerBound, upperBound, processor, target)
    }
  }

  override def currentLowerBound(): Int =
    if (fallbackUsed) fallback.currentLowerBound() else lowerBound

  override def currentUpperBound(): Int =
    if (fallbackUsed) fallback.currentUpperBound() else upperBound

  /**
   * Close and drop references to open rowArray iterators. Idempotent.
   *
   * `SpillableArrayIterator` implements `Closeable`, so spill readers are
   * released at partition boundary rather than deferred to task completion.
   */
  private def closeIters(): Unit = {
    closeIterator(boundIter)
    closeIterator(lowerIter)
    closeIterator(upperIter)
    boundIter = null
    lowerIter = null
    upperIter = null
  }

  private def closeIterator(it: Iterator[UnsafeRow]): Unit = it match {
    case c: java.io.Closeable => c.close()
    case _ => // in-memory iterator: no-op
  }

  private def closeFallback(): Unit = {
    fallback match {
      case frame: AutoCloseable => frame.close()
      case _ =>
    }
    fallback = null
  }

  override def close(): Unit = {
    closeFallback()
    if (tree != null) {
      tree.close()
      tree = null
    }
    closeIters()
  }
}
