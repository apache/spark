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

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, AggregateWindowFunction, Ascending, Attribute, BoundReference, Cast, CurrentRow, DateAddYMInterval, DecimalAddNoOverflowCheck, Descending, Expression, ExtractANSIIntervalDays, FrameLessOffsetWindowFunction, FrameType, GapFillNeighbors, GroupFrame, IdentityProjection, IntegerLiteral, InterpolateWholePartitionFunction, InterpretedOrdering, MutableProjection, NamedExpression, OffsetWindowFunction, PythonFuncExpression, RangeFrame, RowFrame, RowOrdering, SortOrder, SpecifiedWindowFrame, TimestampAddInterval, TimestampAddYMInterval, UnaryMinus, UnboundedFollowing, UnboundedPreceding, UnixDate, UnsafeProjection, UnsafeRow, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, DeclarativeAggregate, Max, Min}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CalendarIntervalType, DataType, DateType, DayTimeIntervalType, DecimalType, IntegerType, LongType, TimestampNTZType, TimestampType, UserDefinedType, YearMonthIntervalType}
import org.apache.spark.sql.types.DayTimeIntervalType.DAY
import org.apache.spark.util.collection.Utils

trait WindowEvaluatorFactoryBase {
  def windowExpression: Seq[NamedExpression]
  def partitionSpec: Seq[Expression]
  def orderSpec: Seq[SortOrder]
  def childOutput: Seq[Attribute]
  def spillSize: SQLMetric
  /**
   * Counters for [[SegmentTreeWindowFunctionFrame]] observability. Default
   * `None` means the subclass does not integrate with the segment-tree frame
   * path (e.g. [[org.apache.spark.sql.execution.python.ArrowWindowPythonEvaluatorFactory]]);
   * only [[WindowEvaluatorFactory]] wires them.
   */
  def numSegmentTreeFrames: Option[SQLMetric] = None
  def numSegmentTreeFallbackFrames: Option[SQLMetric] = None

  /**
   * Fail fast if the buffered partition has more rows than its frames can handle.
   *
   * Most frames track the row index within a partition and the window bounds in 32-bit `Int`s
   * (including the row index the driver passes to [[WindowFunctionFrame.write]]). A partition
   * with more than `Int.MaxValue` rows would overflow those counters and silently produce wrong
   * results, so throw a clear user-facing error instead, unless every frame declares
   * [[WindowFunctionFrame.supportsLargePartition]] (e.g. LEAD/LAG).
   */
  protected def checkPartitionSizeLimit(
      numRows: Long, frames: Array[WindowFunctionFrame]): Unit = {
    if (numRows > Int.MaxValue && frames.exists(!_.supportsLargePartition)) {
      throw QueryExecutionErrors.windowFunctionPartitionSizeExceedsLimitError(numRows)
    }
  }

  /**
   * Create the comparison of two partition keys, i.e. of two results of the projection to
   * `partitionSpec`. Equal keys with different bytes, e.g. of a string with the collation
   * UTF8_LCASE, belong to the same partition.
   */
  protected def createPartitionKeyEquality(): (UnsafeRow, UnsafeRow) => Boolean = {
    if (partitionSpec.forall(e => UnsafeRowUtils.isBinaryStableWindowKey(e.dataType))) {
      (key1, key2) => key1.equals(key2)
    } else {
      // The ordering of an array does not look through a user-defined type of its elements.
      def storageType(dataType: DataType): DataType = dataType.transformRecursively {
        case udt: UserDefinedType[_] => storageType(udt.sqlType)
      }
      val ordering = InterpretedOrdering.forSchema(partitionSpec.map(e => storageType(e.dataType)))
      // Keys with the same bytes hold the same values, so only others need the slower ordering.
      (key1, key2) => key1.equals(key2) || ordering.compare(key1, key2) == 0
    }
  }

  /**
   * Counter for [[SlidingWindowMinMaxFunctionFrame]] observability. Incremented each time a
   * monotonic deque frame is prepared. Default `None` means the subclass does not integrate with
   * the deque path.
   */
  def numMonotonicDequeFrames: Option[SQLMetric] = None

  /**
   * Create the resulting projection.
   *
   * This method uses Code Generation. It can only be used on the executor side.
   *
   * @param expressions unbound ordered function expressions.
   * @return the final resulting projection.
   */
  protected def createResultProjection(expressions: Seq[Expression]): UnsafeProjection = {
    val references = expressions.zipWithIndex.map { case (e, i) =>
      // Results of window expressions will be on the right side of child's output
      BoundReference(childOutput.size + i, e.dataType, e.nullable)
    }
    val unboundToRefMap = Utils.toMap(expressions, references)
    val patchedWindowExpression = windowExpression.map(_.transform(unboundToRefMap))
    UnsafeProjection.create(
      childOutput ++ patchedWindowExpression,
      childOutput)
  }

  /**
   * Create a bound ordering object for a given frame type and offset. A bound ordering object is
   * used to determine which input row lies within the frame boundaries of an output row.
   *
   * This method uses Code Generation. It can only be used on the executor side.
   *
   * GROUPS bounds go through [[createSoleBoundOrdering]] or [[createBoundOrderingPair]], which
   * decide whether the bound owns or shares its output cursor.
   *
   * @param frame to evaluate. This can either be a Row or Range frame.
   * @param bound with respect to the row.
   * @param timeZone the session local timezone for time related calculations.
   * @return a bound ordering object.
   */
  private def createBoundOrdering(
      frame: FrameType, bound: Expression, timeZone: String): BoundOrdering = {
    (frame, bound) match {
      case (RowFrame, CurrentRow) =>
        RowBoundOrdering(0)

      case (RowFrame, IntegerLiteral(offset)) =>
        RowBoundOrdering(offset)

      case (RowFrame, _) =>
        throw SparkException.internalError(s"Unhandled bound in windows expressions: $bound")

      case (RangeFrame, CurrentRow) =>
        val ordering = RowOrdering.create(orderSpec, childOutput)
        RangeBoundOrdering(ordering, IdentityProjection, IdentityProjection)

      case (RangeFrame, offset: Expression) if orderSpec.size == 1 &&
          orderSpec.head.dataType == DateType &&
          (offset.dataType == IntegerType || offset.dataType == DayTimeIntervalType(DAY, DAY)) =>
        // Compare the dates and the bound as numbers of days since the epoch in a BIGINT, where
        // the bound cannot overflow. A DATE bound would not fit past the ends of the DATE range,
        // where the frame still has a meaning: `2147483647 FOLLOWING` reaches all the following
        // rows, and `1 FOLLOWING AND 2 FOLLOWING` is empty for the maximum DATE.
        val sortExpr = orderSpec.head
        val days = Cast(UnixDate(sortExpr.child), LongType)
        val offsetDays = offset.dataType match {
          case IntegerType => Cast(offset, LongType)
          case _ => Cast(ExtractANSIIntervalDays(offset), LongType)
        }
        val boundOffset = sortExpr.direction match {
          case Descending => UnaryMinus(offsetDays)
          case Ascending => offsetDays
        }
        val current = MutableProjection.create(days :: Nil, childOutput)
        val bound = MutableProjection.create(Add(days, boundOffset) :: Nil, childOutput)
        val boundSortExprs =
          sortExpr.copy(BoundReference(0, LongType, sortExpr.child.nullable)) :: Nil
        RangeBoundOrdering(RowOrdering.create(boundSortExprs, Nil), current, bound)

      case (RangeFrame, offset: Expression) if orderSpec.size == 1 =>
        // Use only the first order expression when the offset is non-null.
        val sortExpr = orderSpec.head
        val expr = sortExpr.child

        // Create the projection which returns the current 'value'.
        val current = MutableProjection.create(expr :: Nil, childOutput)

        // Flip the sign of the offset when processing the order is descending
        val boundOffset = sortExpr.direction match {
          case Descending => UnaryMinus(offset)
          case Ascending => offset
        }

        // Create the projection which returns the current 'value' modified by adding the offset.
        val boundExpr = (expr.dataType, boundOffset.dataType) match {
          case (DateType, _: YearMonthIntervalType) => DateAddYMInterval(expr, boundOffset)
          case (TimestampType | TimestampNTZType, CalendarIntervalType) =>
            TimestampAddInterval(expr, boundOffset, Some(timeZone))
          case (TimestampType | TimestampNTZType, _: YearMonthIntervalType) =>
            TimestampAddYMInterval(expr, boundOffset, Some(timeZone))
          case (TimestampType | TimestampNTZType, _: DayTimeIntervalType) =>
            TimestampAddInterval(expr, boundOffset, Some(timeZone))
          case (d: DecimalType, _: DecimalType) => DecimalAddNoOverflowCheck(expr, boundOffset, d)
          case (a, b) if a == b => Add(expr, boundOffset)
        }
        val bound = MutableProjection.create(boundExpr :: Nil, childOutput)

        // Construct the ordering. This is used to compare the result of current value projection
        // to the result of bound value projection. This is done manually because we want to use
        // Code Generation (if it is enabled).
        val boundSortExprs = sortExpr.copy(BoundReference(0, expr.dataType, expr.nullable)) :: Nil
        val ordering = RowOrdering.create(boundSortExprs, Nil)
        RangeBoundOrdering(ordering, current, bound)

      case (RangeFrame, _) =>
        throw SparkException.internalError("Non-Zero range offsets are not supported for windows " +
          "with multiple order expressions.")

      case (GroupFrame, _) =>
        // Unreachable; guards a future caller against giving a paired bound its own cursor.
        throw SparkException.internalError("GROUPS bound orderings must be created by " +
          "createSoleBoundOrdering or createBoundOrderingPair")
    }
  }

  /** The peer-group offset of an analyzed GROUPS bound; CURRENT ROW is offset zero. */
  private def groupsOffset(bound: Expression): Int = bound match {
    case CurrentRow => 0
    case IntegerLiteral(offset) => offset
    case _ => throw SparkException.internalError(s"Unhandled GROUPS window frame bound: $bound")
  }

  /** Creates the projected ordering keys and an ordering over their positions. */
  private def createGroupOrdering(): (Ordering[InternalRow], UnsafeProjection) = {
    val projection = UnsafeProjection.create(orderSpec.map(_.child), childOutput)
    val ordering = orderSpec.zipWithIndex.map { case (sort, ordinal) =>
      SortOrder(BoundReference(ordinal, sort.child.dataType, sort.child.nullable),
        sort.direction, sort.nullOrdering, Seq.empty)
    }
    (RowOrdering.create(ordering, Nil), projection)
  }

  /**
   * Creates the single bound ordering of a one-sided frame, whose other edge is unbounded. A
   * GROUPS bound owns its output cursor here because, being the only bound, it is consulted on
   * every output row; two-sided frames must use [[createBoundOrderingPair]].
   */
  private def createSoleBoundOrdering(
      frameType: FrameType, bound: Expression, timeZone: String): BoundOrdering = {
    frameType match {
      case GroupFrame =>
        val (ordering, projection) = createGroupOrdering()
        GroupBoundOrdering(ordering, projection, groupsOffset(bound))
      case _ => createBoundOrdering(frameType, bound, timeZone)
    }
  }

  /**
   * Creates both bound orderings of a two-sided frame. GROUPS bounds are built as a pair
   * because [[GroupBoundOrdering]] requires them to share an output cursor.
   */
  private def createBoundOrderingPair(
      frameType: FrameType,
      lower: Expression,
      upper: Expression,
      timeZone: String): (BoundOrdering, BoundOrdering) = {
    frameType match {
      case GroupFrame =>
        val (ordering, projection) = createGroupOrdering()
        GroupBoundOrdering.paired(ordering, projection, groupsOffset(lower), groupsOffset(upper))

      case _ =>
        (createBoundOrdering(frameType, lower, timeZone),
          createBoundOrdering(frameType, upper, timeZone))
    }
  }

  /**
   * Collection containing an entry for each window frame to process. Each entry contains a frame's
   * [[WindowExpression]]s and factory function for the [[WindowFunctionFrame]].
   */
  protected lazy val windowFrameExpressionFactoryPairs = {
    type FrameKey = (String, FrameType, Expression, Expression, Seq[Expression])
    type ExpressionBuffer = mutable.Buffer[Expression]
    val framedFunctions = mutable.Map.empty[FrameKey, (ExpressionBuffer, ExpressionBuffer)]

    // Add a function and its function to the map for a given frame.
    def collect(tpe: String, fr: SpecifiedWindowFrame, e: Expression, fn: Expression): Unit = {
      val key = fn match {
        // This branch is used for Lead/Lag to support ignoring null and optimize the performance
        // for NthValue ignoring null.
        // All window frames move in rows. If there are multiple Leads, Lags or NthValues acting on
        // a row and operating on different input expressions, they should not be moved uniformly
        // by row. Therefore, we put these functions in different window frames.
        case f: OffsetWindowFunction if f.ignoreNulls =>
          (tpe, fr.frameType, fr.lower, fr.upper, f.children.map(_.canonicalized))
        // GAP FILL calls that are not equal get their own frames, and equal calls share one.
        case f: GapFillNeighbors => (tpe, fr.frameType, fr.lower, fr.upper, Seq(f.canonicalized))
        case _ => (tpe, fr.frameType, fr.lower, fr.upper, Nil)
      }
      val (es, fns) = framedFunctions.getOrElseUpdate(
        key, (ArrayBuffer.empty[Expression], ArrayBuffer.empty[Expression]))
      es += e
      fns += fn
    }

    // Collect all valid window functions and group them by their frame.
    windowExpression.foreach { x =>
      x.foreach {
        case e@WindowExpression(function, spec) =>
          val frame = spec.frameSpecification.asInstanceOf[SpecifiedWindowFrame]
          function match {
            case AggregateExpression(f, _, _, _, _) => collect("AGGREGATE", frame, e, f)
            case f: FrameLessOffsetWindowFunction =>
              collect("FRAME_LESS_OFFSET", f.fakeFrame, e, f)
            case f: OffsetWindowFunction if frame.frameType == RowFrame &&
              frame.lower == UnboundedPreceding =>
              frame.upper match {
                case UnboundedFollowing => collect("UNBOUNDED_OFFSET", f.fakeFrame, e, f)
                case CurrentRow => collect("UNBOUNDED_PRECEDING_OFFSET", f.fakeFrame, e, f)
                case _ => collect("AGGREGATE", frame, e, f)
              }
            case f: AggregateWindowFunction => collect("AGGREGATE", frame, e, f)
            case f: GapFillNeighbors => collect("GAP_FILL", frame, e, f)
            case f: InterpolateWholePartitionFunction => collect("INTERPOLATE", frame, e, f)
            case f => throw SparkException.internalError(s"Unsupported window function: $f")
          }
        case _ =>
      }
    }

    // Map the groups to a (unbound) expression and frame factory pair.
    var numExpressions = 0
    val timeZone = SQLConf.get.sessionLocalTimeZone
    framedFunctions.toSeq.map {
      case (key, (expressions, functionSeq)) =>
        val ordinal = numExpressions
        val functions = functionSeq.toArray

        // Construct an aggregate processor if we need one.
        // Currently we don't allow mixing of Pandas UDF and SQL aggregation functions
        // in a single Window physical node. Therefore, we can assume no SQL aggregation
        // functions if Pandas UDF exists. In the future, we might mix Pandas UDF and SQL
        // aggregation function in a single physical node.
        val aggFilters: Array[Option[Expression]] = expressions.map {
          case WindowExpression(ae: AggregateExpression, _) => ae.filter
          case _ => None
        }.toArray
        // Keep as `def` (lazy / per-call): the FRAME_LESS_OFFSET /
        // UNBOUNDED_OFFSET / UNBOUNDED_PRECEDING_OFFSET branches do not read
        // `processor`. Eager `val` construction would invoke
        // `AggregateProcessor.apply` on Lag / Lead / NthValue and throw
        // `INTERNAL_ERROR: Unsupported aggregate function`.
        def processor = if (functions.exists(_.isInstanceOf[PythonFuncExpression])) {
          null
        } else {
          AggregateProcessor(
            functions,
            ordinal,
            childOutput,
            (expressions, schema) =>
              MutableProjection.create(expressions, schema),
            aggFilters)
        }
        val conf = SQLConf.get
        val blockSize = conf.windowSegmentTreeBlockSize

        // Create the factory to produce WindowFunctionFrame.
        val factory = key match {
          // Frameless offset Frame
          case ("FRAME_LESS_OFFSET", _, IntegerLiteral(offset), _, expr) =>
            target: InternalRow =>
              new FrameLessOffsetWindowFunctionFrame(
                target,
                ordinal,
                // OFFSET frame functions are guaranteed be OffsetWindowFunction.
                functions.map(_.asInstanceOf[OffsetWindowFunction]),
                childOutput,
                (expressions, schema) =>
                  MutableProjection.create(expressions, schema),
                offset,
                expr.nonEmpty)
          case ("UNBOUNDED_OFFSET", _, IntegerLiteral(offset), _, expr) =>
            target: InternalRow => {
              new UnboundedOffsetWindowFunctionFrame(
                target,
                ordinal,
                // OFFSET frame functions are guaranteed be OffsetWindowFunction.
                functions.map(_.asInstanceOf[OffsetWindowFunction]),
                childOutput,
                (expressions, schema) =>
                  MutableProjection.create(expressions, schema),
                offset,
                expr.nonEmpty)
            }
          case ("UNBOUNDED_PRECEDING_OFFSET", _, IntegerLiteral(offset), _, expr) =>
            target: InternalRow => {
              new UnboundedPrecedingOffsetWindowFunctionFrame(
                target,
                ordinal,
                // OFFSET frame functions are guaranteed be OffsetWindowFunction.
                functions.map(_.asInstanceOf[OffsetWindowFunction]),
                childOutput,
                (expressions, schema) =>
                  MutableProjection.create(expressions, schema),
                offset,
                expr.nonEmpty)
            }

          // One frame for the INTERPOLATE functions of the window that read the whole partition.
          case ("INTERPOLATE", _, _, _, _) =>
            target: InternalRow =>
              new InterpolateWindowFunctionFrame(
                target,
                ordinal,
                functions.map(_.asInstanceOf[InterpolateWholePartitionFunction]),
                childOutput,
                (expressions, schema) =>
                  MutableProjection.create(expressions, schema))

          // One frame for the equal GAP FILL calls of the window, which makes one pass over each
          // partition.
          case ("GAP_FILL", _, _, _, _) =>
            target: InternalRow =>
              new GapFillNeighborsWindowFunctionFrame(
                target,
                ordinal,
                functions.map(_.asInstanceOf[GapFillNeighbors]),
                childOutput,
                (expressions, schema) =>
                  MutableProjection.create(expressions, schema))

          // Entire Partition Frame.
          case ("AGGREGATE", _, UnboundedPreceding, UnboundedFollowing, _) =>
            target: InternalRow => {
              new UnboundedWindowFunctionFrame(target, processor)
            }

          // Growing Frame.
          case ("AGGREGATE", frameType, UnboundedPreceding, upper, _) =>
            target: InternalRow => {
              new UnboundedPrecedingWindowFunctionFrame(
                target,
                processor,
                createSoleBoundOrdering(frameType, upper, timeZone))
            }

          // Shrinking Frame.
          case ("AGGREGATE", frameType, lower, UnboundedFollowing, _) =>
            if (eligibleForSegTree(functions, aggFilters, frameType, conf)) {
              val segFns = functions.map(_.asInstanceOf[DeclarativeAggregate])
              // Shrinking-frame queries `[lower, n)` on `WindowSegmentTree` touch the LRU
              // for exactly two blocks per query: (1) the lower-edge partial block, and
              // (2) the partition's last block (the right-partial `mergeBlockRange(bhi, 0,
              // ...)` calls `ensureBlockLevels(bhi)` on every multi-block query). Middle
              // blocks of `[lower, n)` are answered directly from `blockAggregates` and
              // never go through the LRU. The lower-edge block advances monotonically with
              // the output row, so once the cursor crosses a boundary the previous block
              // is never revisited; the last block stays hot because every query touches
              // it. Hint = 2 keeps both resident; routing through `estimateMaxCachedBlocks`
              // would produce 8 by default (no `IntegerLiteral` upper match) -- correct
              // numerically but misleading about what the shrinking path actually needs.
              // Note: tuning this down to 1 would thrash, evicting the last block on every
              // query and forcing it to be rebuilt.
              val cacheHint = Some(2)
              target: InternalRow => {
                val tc = TaskContext.get()
                if (tc == null) {
                  throw SparkException.internalError(
                    "WindowEvaluatorFactoryBase.shrinkingSegTreeFrameFactory requires " +
                      "an active TaskContext")
                }
                val tmm = tc.taskMemoryManager()
                val lb = createSoleBoundOrdering(frameType, lower, timeZone)
                new SegmentTreeWindowFunctionFrame(
                  target,
                  processor,
                  segFns,
                  childOutput,
                  frameType,
                  lb,
                  ubound = None,
                  fallbackFactory = () =>
                    new UnboundedFollowingWindowFunctionFrame(target, processor, lb),
                  (e, s) => MutableProjection.create(e, s),
                  conf,
                  cacheHint,
                  tmm,
                  numSegmentTreeFrames,
                  numSegmentTreeFallbackFrames)
              }
            } else {
              target: InternalRow => {
                new UnboundedFollowingWindowFunctionFrame(
                  target,
                  processor,
                  createSoleBoundOrdering(frameType, lower, timeZone))
              }
            }

          // Moving Frame.
          case ("AGGREGATE", frameType, lower, upper, _) =>
            val isMinMaxOnly = functions.nonEmpty && functions.forall {
              case _: Min => true
              case _: Max => true
              case _ => false
            } && aggFilters.forall(_.isEmpty) &&
              conf.getConf(SQLConf.WINDOW_MONOTONIC_DEQUE_ENABLED)
            if (isMinMaxOnly) {
              target: InternalRow => {
                val (lb, ub) = createBoundOrderingPair(frameType, lower, upper, timeZone)
                new SlidingWindowMinMaxFunctionFrame(
                  target,
                  processor,
                  lb,
                  ub,
                  functions,
                  childOutput,
                  numMonotonicDequeFrames)
              }
            } else if (eligibleForSegTree(functions, aggFilters, frameType, conf)) {
              val segFns = functions.map(_.asInstanceOf[DeclarativeAggregate])
              val cacheHint = estimateMaxCachedBlocks(lower, upper, frameType, blockSize)
              target: InternalRow => {
                // Task-completion listener registration lives inside the frame
                // constructor (one per frame instance) to avoid duplicates when
                // this closure fires multiple times per task. `TaskContext.get()`
                // is only called at task-execution time, never at driver planning.
                val tc = TaskContext.get()
                if (tc == null) {
                  throw SparkException.internalError(
                    "WindowEvaluatorFactoryBase.segTreeFrameFactory requires " +
                      "an active TaskContext")
                }
                val tmm = tc.taskMemoryManager()
                val (lb, ub) = createBoundOrderingPair(frameType, lower, upper, timeZone)
                new SegmentTreeWindowFunctionFrame(
                  target,
                  processor,
                  segFns,
                  childOutput,
                  frameType,
                  lb,
                  ubound = Some(ub),
                  fallbackFactory = () =>
                    new SlidingWindowFunctionFrame(target, processor, lb, ub),
                  (e, s) => MutableProjection.create(e, s),
                  conf,
                  cacheHint,
                  tmm,
                  numSegmentTreeFrames,
                  numSegmentTreeFallbackFrames)
              }
            } else {
              target: InternalRow => {
                val (lb, ub) = createBoundOrderingPair(frameType, lower, upper, timeZone)
                new SlidingWindowFunctionFrame(target, processor, lb, ub)
              }
            }

          case _ =>
            throw SparkException.internalError(s"Unsupported factory: $key")
        }

        // Keep track of the number of expressions. This is a side-effect in a map...
        numExpressions += expressions.size

        // Create the Window Expression - Frame Factory pair.
        (expressions, factory)
    }
  }

  /**
   * Segment-tree path eligibility. The tree relies on
   * `DeclarativeAggregate.mergeExpressions`, which [[AggregateWindowFunction]]s
   * (NthValue, NTile, Rank, RowNumber, NullIndex) refuse via
   * `mergeUnsupportedByWindowFunctionError`: they extend DeclarativeAggregate
   * but are NOT merge-capable. Normal aggregate window expressions reach this
   * code as the inner DeclarativeAggregate unwrapped from
   * [[AggregateExpression]] (see `windowFrameExpressionFactoryPairs.collect`).
   *
   * DISTINCT aggregate window expressions are already rejected earlier in
   * analysis by `WindowResolution.checkWindowFunction`
   * (error class `DISTINCT_WINDOW_FUNCTION_UNSUPPORTED`), so no explicit
   * `isDistinct` gate is needed here.
   */
  private def eligibleForSegTree(
      functions: Array[Expression],
      filters: Array[Option[Expression]],
      frameType: FrameType,
      conf: SQLConf): Boolean = {
    // RANGE accepted only for single-column order specs. Multi-column RANGE
    // with non-zero offset is already rejected by `createBoundOrdering`, so
    // gating here on `orderSpec.size == 1` matches the Sliding-path invariant.
    //
    // GROUPS supports peer equality over multiple order expressions.
    val frameTypeOk = frameType match {
      case RowFrame | GroupFrame => true
      case RangeFrame => orderSpec.size == 1
    }
    conf.windowSegmentTreeEnabled &&
      frameTypeOk &&
      filters.forall(_.isEmpty) &&
      functions.forall(WindowSegmentTree.isEligible)
  }

  private def estimateMaxCachedBlocks(
      lower: Expression,
      upper: Expression,
      frameType: FrameType,
      blockSize: Int): Option[Int] = {
    // Reached via the moving-frame branch after `eligibleForSegTree`. Under
    // RANGE the frame width is data-dependent (defined by order-key distance,
    // not row count), so no static width inference is possible; fall back to
    // a default budget and rely on the runtime LRU + TMM spiller.
    assert(frameType == RowFrame || frameType == RangeFrame || frameType == GroupFrame,
      s"estimateMaxCachedBlocks expects RowFrame, RangeFrame or GroupFrame, got $frameType")
    // GROUPS frame width is also data-dependent.
    if (frameType == RangeFrame || frameType == GroupFrame) {
      return Some(8)
    }
    val w: Option[Int] = (lower, upper) match {
      case (CurrentRow, CurrentRow) => Some(1)
      case (IntegerLiteral(lo), IntegerLiteral(hi)) => Some(math.abs(hi - lo) + 1)
      case (CurrentRow, IntegerLiteral(hi)) => Some(math.abs(hi) + 1)
      case (IntegerLiteral(lo), CurrentRow) => Some(math.abs(lo) + 1)
      case _ => None
    }
    // `ceil(W / blockSize)` is the minimum number of blocks a single frame can
    // straddle; `+ 2` adds one block of slack at each end to cover the case
    // where the frame's [lower, upper) interval is offset within its leftmost
    // block (so the cursor temporarily holds the previous block as well) and
    // the symmetric case at the right edge -- without this slack the LRU
    // would thrash on the boundary blocks every time the cursor advances.
    w.map(ww => math.ceil(ww.toDouble / blockSize).toInt + 2).orElse(Some(8))
  }

}
