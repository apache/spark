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

package org.apache.spark.sql.execution.joins

import java.io.File
import java.nio.file.Files
import java.time.{Duration, Period}
import java.util.concurrent.atomic.AtomicInteger

import scala.util.Try

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkException,
  SparkFunSuite}
import org.apache.spark.internal.config.UNSAFE_SORTER_SPILL_READ_AHEAD_ENABLED
import org.apache.spark.sql.YearUDT
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodegenFallback, ExprCode}
import org.apache.spark.sql.catalyst.plans.{AsOfJoinDirection, Backward, Forward, Inner, LeftOuter,
  Nearest}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class SortMergeAsOfJoinScannerSuite extends SparkFunSuite with LocalSparkContext {
  import SortMergeAsOfJoinScannerSuite._

  private val factoryModes =
    Seq(CodegenObjectFactoryMode.CODEGEN_ONLY, CodegenObjectFactoryMode.NO_CODEGEN)

  test("only backward and forward joins have a scan strategy") {
    assert(AsOfScanStrategy.of(Backward).contains(AsOfScanStrategy.LastMatch))
    assert(AsOfScanStrategy.of(Forward).contains(AsOfScanStrategy.FirstMatch))
    assert(AsOfScanStrategy.of(Nearest).isEmpty)
    assert(AsOfScanStrategy(Backward) == AsOfScanStrategy.LastMatch)
    assert(AsOfScanStrategy(Forward) == AsOfScanStrategy.FirstMatch)
    checkError(
      exception = intercept[SparkException](AsOfScanStrategy(Nearest)),
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> "The Nearest AS-OF join has no ordered scan"))
  }

  test("a nearest cursor scan built by hand needs the TRUE as-of condition and no residual one") {
    sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    val leftKey = AttributeReference("leftKey", IntegerType)()
    val rightKey = AttributeReference("rightKey", IntegerType)()
    // The nearest cursor checks no condition, so a scanner built by hand with one must fail, not
    // skip it. It fails when it is built, so also with no rows, where it would check no row.
    for {
      (asOfCondition, residualCondition) <- Seq(
        (Not(EqualTo(leftKey, rightKey)), None),
        (Literal.TrueLiteral, Some(GreaterThan(leftKey, rightKey))),
        (And(Literal.TrueLiteral, Literal.TrueLiteral), None))
      (leftValues, rightValues) <- Seq((Seq(5), Seq(1, 9)), (Seq.empty[Int], Seq.empty[Int]))
    } {
      withClue(s"$asOfCondition, residual $residualCondition, left $leftValues: ") {
        val error = intercept[SparkException] {
          sc.parallelize(Seq(0), 1).mapPartitions { _ =>
            Iterator.single(matchedRightKeys(newScanner(leftKey, rightKey, leftValues,
              rightValues, asOfCondition, residualCondition, direction = Nearest,
              useCursorScan = true)))
          }.collect()
        }
        checkError(
          exception = error.getCause.asInstanceOf[SparkException],
          condition = "INTERNAL_ERROR",
          parameters = Map("message" -> ("The nearest AS-OF join cursor scan needs the TRUE " +
            "as-of condition and no residual one")))
      }
    }
  }

  test("nearest scan stops at the first eligible row after the left key") {
    sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    val (matchedKeys, evaluations) = sc.parallelize(Seq(0), 1)
      .mapPartitions { _ =>
        val leftKey = AttributeReference("leftKey", IntegerType)()
        val rightKey = AttributeReference("rightKey", IntegerType)()
        val count = new AtomicInteger()
        val scanner = newScanner(leftKey, rightKey, Seq(98), 0 to 200 by 10,
          asOfCondition = CountedEvaluation(Literal.TrueLiteral, count), direction = Nearest)
        Iterator.single((matchedRightKeys(scanner), count.get()))
      }.collect().head

    // The scan reads the right rows 0 to 100 and stops at 100, the first row after 98.
    assert(matchedKeys == List(100))
    assert(evaluations == 11, s"evaluated the as-of condition $evaluations times")
  }

  gridTest("residual condition skips a repeated part behind a FALSE guard")(factoryModes) { mode =>
    sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    val (matchedKeys, evaluations) = sc.parallelize(Seq(0), 1)
      .mapPartitions { _ =>
        val leftKey = AttributeReference("leftKey", IntegerType)()
        val rightKey = AttributeReference("rightKey", IntegerType)()
        val count = new AtomicInteger()
        val residual = falseGuardBeforeRepeatedPart(leftKey, CountedEvaluation(rightKey, count))
        withFactoryMode(mode) {
          val scanner = newScanner(leftKey, rightKey, Seq(10), 0 until 10,
            asOfCondition = GreaterThanOrEqual(leftKey, rightKey),
            residualCondition = Some(residual))
          Iterator.single((matchedRightKeys(scanner), count.get()))
        }
      }.collect().head

    // All 10 right rows pass the as-of condition and then fail the guard.
    assert(matchedKeys.isEmpty)
    assert(evaluations == 0, s"evaluated the repeated part $evaluations times")
  }

  gridTest("as-of condition skips a repeated part behind a FALSE guard")(factoryModes) { mode =>
    sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    val (matchedKeys, evaluations) = sc.parallelize(Seq(0), 1)
      .mapPartitions { _ =>
        val leftKey = AttributeReference("leftKey", IntegerType)()
        val rightKey = AttributeReference("rightKey", IntegerType)()
        val count = new AtomicInteger()
        val guard = falseGuardBeforeRepeatedPart(leftKey, CountedEvaluation(rightKey, count))
        withFactoryMode(mode) {
          val scanner = newScanner(leftKey, rightKey, Seq(10), 0 until 10,
            asOfCondition = GreaterThanOrEqual(If(guard, Literal(-1), leftKey), rightKey))
          Iterator.single((matchedRightKeys(scanner), count.get()))
        }
      }.collect().head

    // The guard is FALSE, so the IF compares the left key 10, and the closest right row is 9.
    assert(matchedKeys == List(9))
    assert(evaluations == 0, s"evaluated the repeated part $evaluations times")
  }

  test("buffered scan closes the spill readers of a group it leaves early") {
    assume(openSpillFileCount().isDefined, "needs /proc/self/fd to list the open files")
    // Without read-ahead, each spill reader holds one open file and no extra thread.
    sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite",
      new SparkConf(false).set(UNSAFE_SORTER_SPILL_READ_AHEAD_ENABLED, false))
    // One task per direction, since a task keeps each spill reader's buffer until it ends.
    Seq(Backward, Forward, Nearest).foreach { direction =>
      withClue(s"$direction: ") {
        val (matchedKeys, openedFiles) = sc.parallelize(Seq(0), 1)
          .mapPartitions(_ => Iterator.single(spilledScan(direction)))
          .collect().head
        // Each left key k matches the right key k.
        assert(matchedKeys == spilledScanLeftKeys.toList)
        // Every left row leaves the scan early, with the later spill files of the group still
        // unread. Readers left open would keep those files open until the task ended.
        assert(openedFiles <= 0, s"the scan left $openedFiles more spill files open")
      }
    }
  }

  test("conditions are built only when a scan checks a right row") {
    sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    val compiled = sc.parallelize(Seq(0), 1)
      .mapPartitions { _ =>
        val leftKey = AttributeReference("leftKey", IntegerType)()
        val rightKey = AttributeReference("rightKey", IntegerType)()
        val failing = GreaterThanOrEqual(FailsToCompile(leftKey), rightKey)
        // Whether the scan compiled `failing`, as its as-of or as its residual condition.
        def compiles(left: Seq[Int], right: Seq[Int], asOf: Expression,
            residual: Option[Expression]): Boolean = {
          try {
            matchedRightKeys(newScanner(leftKey, rightKey, left, right, asOf, residual))
            false
          } catch {
            case _: FailsToCompileException => true
          }
        }
        val sides = Seq((Seq.empty[Int], Seq(1)), (Seq(1), Seq.empty[Int]), (Seq(1), Seq(1)))
        withFactoryMode(CodegenObjectFactoryMode.CODEGEN_ONLY) {
          Iterator.single(sides.map { case (left, right) =>
            (compiles(left, right, failing, None),
              compiles(left, right, Literal.TrueLiteral, Some(failing)))
          })
        }
      }.collect().head

    // An empty left or right side checks no right row, so neither condition is compiled.
    assert(compiled == Seq((false, false), (false, false), (true, true)))
  }

  test("cursor scan evaluates the right as-of key twice per left row") {
    val leftKey = AttributeReference("leftKey", IntegerType)()
    val rightKey = AttributeReference("rightKey", IntegerType)()
    val leftValues = 5 to 95 by 10
    val rightValues = 0 to 100 by 10
    Seq(
      (Backward, GreaterThanOrEqual(leftKey, rightKey), (0 to 90 by 10).toList),
      (Forward, LessThanOrEqual(leftKey, rightKey), (10 to 100 by 10).toList)
    ).foreach { case (direction, condition, expected) =>
      withClue(s"$direction: ") {
        val (bufferedKeys, _, bufferedTasks) = runScan(
          leftValues, rightValues, leftKey, rightKey, condition, direction, useCursorScan = false)
        assert(bufferedKeys == expected)
        assert(bufferedTasks == 0)

        // Each left row passes one new right row and fails one, so 10 left rows need 20
        // evaluations. A scan that restarts at the first right row needs 65.
        val (cursorKeys, evaluations, cursorTasks) = runScan(
          leftValues, rightValues, leftKey, rightKey, condition, direction, useCursorScan = true)
        assert(cursorKeys == expected)
        assert(evaluations == 20, s"evaluated the right as-of key $evaluations times")
        assert(cursorTasks == 1)
      }
    }
  }

  test("cursor scan evaluates the tolerance limit once per left row") {
    sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    for {
      direction <- Seq(Backward, Forward)
      // Each left row is 5 from its closest right row: inside a tolerance of 5, outside one of 2.
      (tolerance, inside) <- Seq(5 -> true, 2 -> false)
      // A DataFrame tolerance puts the bound in the as-of condition, and SQL puts it in ON.
      boundInResidual <- Seq(false, true)
      useCursorScan <- Seq(false, true)
    } {
      withClue(s"$direction, tolerance $tolerance, bound in the residual $boundInResidual, " +
          s"cursor scan $useCursorScan: ") {
        val (matchedKeys, evaluations) = sc.parallelize(Seq(0), 1)
          .mapPartitions { _ =>
            val leftKey = AttributeReference("leftKey", IntegerType)()
            val rightKey = AttributeReference("rightKey", IntegerType)()
            val count = new AtomicInteger()
            val (comparison, bound) = direction match {
              case Backward => (GreaterThanOrEqual(leftKey, rightKey), GreaterThanOrEqual(
                rightKey, CountedEvaluation(Subtract(leftKey, Literal(tolerance)), count)))
              case _ => (LessThanOrEqual(leftKey, rightKey), LessThanOrEqual(
                rightKey, CountedEvaluation(Add(leftKey, Literal(tolerance)), count)))
            }
            val (condition, residual) =
              if (boundInResidual) (comparison, Some(bound)) else (And(comparison, bound), None)
            val scanner = newScanner(leftKey, rightKey, 5 to 95 by 10, 0 to 100 by 10,
              condition, residual, direction = direction, useCursorScan = useCursorScan)
            Iterator.single((matchedRightKeys(scanner), count.get()))
          }.collect().head

        val closest = if (direction == Backward) 0 to 90 by 10 else 10 to 100 by 10
        assert(matchedKeys == (if (inside) closest.toList else Nil))
        // The buffered scan checks the bound on the right rows that pass the comparison, until
        // one also passes the bound. For these 10 left rows that takes 55 checks, or 10 when the
        // first such row of a forward scan passes. The cursor scan checks only the closest row.
        val expected = if (useCursorScan || (direction == Forward && inside)) 10 else 55
        assert(evaluations == expected, s"evaluated the limit $evaluations times")
      }
    }
  }

  test("cursor scan keeps its best right row while it reads the next right rows") {
    // Tags grow and shrink, so the reused best-row buffer has to resize and drop older bytes.
    val longTag = "a tag that is longer than the tags around it"
    val rightRows = Seq(10 -> "a", 20 -> longTag, 30 -> "bb", 40 -> null, 50 -> "c" * 30)
    val leftValues = Seq(5, 15, 15, 25, 35, 45, 55)
    Seq(
      // Backward keeps its best row while it reads the first failing row after it.
      (Backward, Seq(None, Some(10 -> "a"), Some(10 -> "a"), Some(20 -> longTag),
        Some(30 -> "bb"), Some(40 -> null), Some(50 -> "c" * 30))),
      // Forward reads past its best row, then reuses it for the second left row 15.
      (Forward, Seq(Some(10 -> "a"), Some(20 -> longTag), Some(20 -> longTag), Some(30 -> "bb"),
        Some(40 -> null), Some(50 -> "c" * 30), None))
    ).foreach { case (direction, expected) =>
      Seq(false, true).foreach { useCursorScan =>
        withClue(s"$direction, cursor scan $useCursorScan: ") {
          assert(runTagScan(leftValues, rightRows, direction, useCursorScan) == expected)
        }
      }
    }
  }

  test("nearest cursor scan reads each right key it passes once, and one stop key per left row") {
    val leftKey = AttributeReference("leftKey", IntegerType)()
    val rightKey = AttributeReference("rightKey", IntegerType)()
    val rightValues = 0 to 100 by 10
    Seq(
      // Each left key is halfway between two right keys, so the row before wins.
      (5 to 95 by 10, (0 to 90 by 10).toList),
      // Each left key is nearer to the right key after it.
      (6 to 96 by 10, (10 to 100 by 10).toList)
    ).foreach { case (leftValues, expected) =>
      withClue(s"left keys ${leftValues.head} to ${leftValues.last}: ") {
        // The buffered scan reads the right keys from the first one to the first one above the
        // left key: 2 to 11 keys for these 10 left rows, so 65.
        val (bufferedKeys, bufferedEvaluations, bufferedTasks) = runScan(
          leftValues, rightValues, leftKey, rightKey, Literal.TrueLiteral, Nearest,
          useCursorScan = false)
        assert(bufferedKeys == expected)
        assert(bufferedEvaluations == 65,
          s"evaluated the right as-of key $bufferedEvaluations times")
        assert(bufferedTasks == 0)

        // It reads in right keys 0 to 90 once each, and each left row also reads the key it
        // stops at (10 to 100), so 10 + 10 = 20.
        val (cursorKeys, evaluations, cursorTasks) = runScan(
          leftValues, rightValues, leftKey, rightKey, Literal.TrueLiteral, Nearest,
          useCursorScan = true)
        assert(cursorKeys == expected)
        assert(evaluations == 20, s"evaluated the right as-of key $evaluations times")
        assert(cursorTasks == 1)
      }
    }
  }

  test("nearest cursor scan keeps the first row of its best key while it reads the next rows") {
    // Tags grow and shrink, so the reused best-row buffer has to resize and drop older bytes. The
    // right input reuses one row object, so a kept row that is not a copy would change.
    val longTag = "a tag that is longer than the tags around it"
    val rightRows = Seq(10 -> "a", 20 -> longTag, 20 -> "the second 20", 30 -> "bb", 40 -> null,
      50 -> "c" * 30)
    val leftValues = Seq(5, 15, 21, 25, 26, 30, 34, 45, 55, 60)
    // 15, 25 and 45 are halfway between two right keys, so the row before wins. 21 and 25 keep
    // the first row at 20 while the cursor reads the second one and 30.
    val expected = Seq(Some(10 -> "a"), Some(10 -> "a"), Some(20 -> longTag), Some(20 -> longTag),
      Some(30 -> "bb"), Some(30 -> "bb"), Some(30 -> "bb"), Some(40 -> null), Some(50 -> "c" * 30),
      Some(50 -> "c" * 30))
    Seq(false, true).foreach { useCursorScan =>
      withClue(s"cursor scan $useCursorScan: ") {
        assert(runTagScan(leftValues, rightRows, Nearest, useCursorScan) == expected)
      }
    }
  }

  test("nearest cursor scan reads the ON key of a waiting right row only when the cursor moves") {
    sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    // Rows are (ON key, as-of key). ON key 1 has one right row, above all its left rows. ON key 2
    // has no right rows, and the next right row has ON key 3.
    val rightRows = Seq(1 -> 100, 3 -> 0)
    for (leftRowsPerKey <- Seq(1, 4); useCursorScan <- Seq(false, true)) {
      withClue(s"$leftRowsPerKey left rows per ON key, cursor scan $useCursorScan: ") {
        val leftRows = Seq(1, 2).flatMap(on => (0 until leftRowsPerKey).map(on -> _)) :+ (3 -> 5)
        val (matches, evaluations) = sc.parallelize(Seq(0), 1)
          .mapPartitions { _ =>
            val leftOn = AttributeReference("leftOn", IntegerType)()
            val leftAsOf = AttributeReference("leftAsOf", IntegerType)()
            val rightOn = AttributeReference("rightOn", IntegerType)()
            val rightAsOf = AttributeReference("rightAsOf", IntegerType)()
            val count = new AtomicInteger()
            val scanner = new SortMergeAsOfJoinScanner(
              leftIter = leftRows.iterator.map { case (on, asOf) => InternalRow(on, asOf) },
              rightIter = rightRows.iterator.map { case (on, asOf) => InternalRow(on, asOf) },
              leftOutput = Seq(leftOn, leftAsOf),
              rightOutput = Seq(rightOn, rightAsOf),
              leftKeys = Seq(leftOn),
              rightKeys = Seq(CountedEvaluation(rightOn, count)),
              leftSortExprs = Seq(leftAsOf),
              rightSortExprs = Seq(rightAsOf),
              asOfCondition = Literal.TrueLiteral,
              joinType = LeftOuter,
              residualCondition = None,
              numOutputRows = new SQLMetric("sum"),
              spillSize = new SQLMetric("sum"),
              direction = Nearest,
              inMemoryThreshold = 256,
              sizeInBytesSpillThreshold = Long.MaxValue,
              spillThreshold = 256,
              useCursorScan = useCursorScan,
              numAsOfCursorTasks = new SQLMetric("sum"))
            try {
              val matched = scanner.iterator.map { row =>
                if (row.isNullAt(3)) None else Some(row.getInt(3))
              }.toList
              Iterator.single((matched, count.get()))
            } finally {
              scanner.close()
            }
          }.collect().head

        val expected =
          Seq.fill(leftRowsPerKey)(Some(100)) ++ Seq.fill(leftRowsPerKey)(None) :+ Some(0)
        assert(matches == expected)
        if (useCursorScan) {
          // A group start reads the ON key of each right row it skips once, and of the row it
          // stops at twice: 2 for ON key 1, 3 for ON key 2 and 2 for ON key 3. Then the cursor
          // moves once, to the input end, which has no ON key. So 7, whatever the left row count.
          assert(evaluations == 7, s"evaluated the right ON key $evaluations times")
        }
      }
    }
  }

  test("cursor scan accepts each comparison of the sort keys in the join direction, left " +
      "side first") {
    val l = AttributeReference("l", IntegerType)()
    val r = AttributeReference("r", IntegerType)()
    Seq(
      Backward -> GreaterThanOrEqual(l, r),
      Backward -> GreaterThan(l, r),
      Forward -> LessThanOrEqual(l, r),
      Forward -> LessThan(l, r)
    ).foreach { case (direction, condition) =>
      assert(supportsCursorScan(direction, condition, None, Seq(l), Seq(r)),
        s"$direction $condition")
    }

    // An operand may be any expression, as long as the side sorts on that same expression.
    val longL = Cast(l, LongType)
    val longR = AttributeReference("r", LongType)()
    assert(supportsCursorScan(
      Backward, GreaterThanOrEqual(longL, longR), None, Seq(longL), Seq(longR)))
  }

  test("cursor scan accepts a tolerance bound on the right key after the comparison, " +
      "strict or not") {
    val l = AttributeReference("l", IntegerType)()
    val r = AttributeReference("r", IntegerType)()
    val lower = Subtract(l, Literal(3))
    val upper = Add(l, Literal(3))
    Seq(
      Backward -> And(GreaterThanOrEqual(l, r), GreaterThanOrEqual(r, lower)),
      Backward -> And(GreaterThanOrEqual(l, r), GreaterThan(r, lower)),
      Backward -> And(GreaterThan(l, r), GreaterThanOrEqual(r, lower)),
      Backward -> And(GreaterThan(l, r), GreaterThan(r, lower)),
      Forward -> And(LessThanOrEqual(l, r), LessThanOrEqual(r, upper)),
      Forward -> And(LessThanOrEqual(l, r), LessThan(r, upper)),
      Forward -> And(LessThan(l, r), LessThanOrEqual(r, upper)),
      Forward -> And(LessThan(l, r), LessThan(r, upper)),
      // The optimizer folds a forward tolerance of 0, `l + 0`, to `l`.
      Forward -> And(LessThanOrEqual(l, r), LessThanOrEqual(r, l))
    ).foreach { case (direction, condition) =>
      assert(supportsCursorScan(direction, condition, None, Seq(l), Seq(r)),
        s"$direction $condition")
    }

    // The limits that a DATE or TIMESTAMP key gets from an interval tolerance, or that a DATE
    // key gets from a whole number of days.
    Seq(
      DateType -> ((key: Expression) => DateAdd(key, Literal(-2))),
      DateType -> ((key: Expression) => DateSub(key, Literal(2))),
      DateType -> ((key: Expression) => DateAddYMInterval(key, Literal(Period.ofMonths(-2)))),
      TimestampType -> ((key: Expression) =>
        TimestampAddInterval(key, Literal(Duration.ofDays(-2)), Some("UTC"))),
      TimestampType -> ((key: Expression) =>
        TimestampAddYMInterval(key, Literal(Period.ofMonths(-2)), Some("UTC")))
    ).foreach { case (dataType, limitOf) =>
      val dl = AttributeReference("l", dataType)()
      val dr = AttributeReference("r", dataType)()
      val condition = And(GreaterThanOrEqual(dl, dr), GreaterThanOrEqual(dr, limitOf(dl)))
      assert(supportsCursorScan(Backward, condition, None, Seq(dl), Seq(dr)), condition)
    }
  }

  test("cursor scan accepts a tolerance bound on the right key as the whole residual " +
      "condition, strict or not") {
    val l = AttributeReference("l", IntegerType)()
    val r = AttributeReference("r", IntegerType)()
    val lower = Subtract(l, Literal(3))
    val upper = Add(l, Literal(3))
    for {
      (direction, comparisons, bounds) <- Seq(
        (Backward, Seq(GreaterThanOrEqual(l, r), GreaterThan(l, r)),
          Seq(GreaterThanOrEqual(r, lower), GreaterThan(r, lower), GreaterThanOrEqual(r, l))),
        (Forward, Seq(LessThanOrEqual(l, r), LessThan(l, r)),
          Seq(LessThanOrEqual(r, upper), LessThan(r, upper), LessThanOrEqual(r, l))))
      comparison <- comparisons
      bound <- bounds
    } {
      assert(supportsCursorScan(direction, comparison, Some(bound), Seq(l), Seq(r)),
        s"$direction $comparison ON $bound")
    }

    // A SQL `t.ts - INTERVAL 5 SECONDS` folds to this limit.
    val tl = AttributeReference("l", TimestampType)()
    val tr = AttributeReference("r", TimestampType)()
    val timestampBound =
      GreaterThanOrEqual(tr, TimestampAddInterval(tl, Literal(Duration.ofSeconds(-5)), Some("UTC")))
    assert(supportsCursorScan(
      Backward, GreaterThanOrEqual(tl, tr), Some(timestampBound), Seq(tl), Seq(tr)))
  }

  test("cursor conditions take the bound after the comparison, or else the residual condition") {
    val l = AttributeReference("l", IntegerType)()
    val r = AttributeReference("r", IntegerType)()
    val comparison = GreaterThanOrEqual(l, r)
    val bound = GreaterThanOrEqual(r, Subtract(l, Literal(3)))
    val strategy = AsOfScanStrategy.LastMatch
    assert(strategy.cursorConditions(And(comparison, bound), None) ==
      ((comparison, Some(bound))))
    assert(strategy.cursorConditions(comparison, None) == ((comparison, None)))
    assert(strategy.cursorConditions(comparison, Some(bound)) == ((comparison, Some(bound))))
    // Each of these stays whole, so supportsCursorScan sees one condition and rejects it.
    Seq(
      And(IsNotNull(l), bound),
      And(comparison, IsNotNull(r)),
      And(comparison, LessThanOrEqual(r, Add(l, Literal(3))))
    ).foreach { condition =>
      assert(strategy.cursorConditions(condition, None) == ((condition, None)), condition)
    }
    // With a bound in both, the as-of condition stays whole, so supportsCursorScan rejects it.
    assert(strategy.cursorConditions(And(comparison, bound), Some(bound)) ==
      ((And(comparison, bound), Some(bound))))
  }

  test("cursor scan accepts scalar sort keys except TIME, nanosecond timestamps and " +
      "user-defined types") {
    def supportsType(dataType: DataType): Boolean = {
      val l = AttributeReference("l", dataType)()
      val r = AttributeReference("r", dataType)()
      supportsCursorScan(Backward, GreaterThanOrEqual(l, r), None, Seq(l), Seq(r))
    }
    Seq(
      BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType,
      DecimalType(38, 18), StringType, StringType("UTF8_LCASE"), BinaryType, NullType, DateType,
      TimestampType, TimestampNTZType, YearMonthIntervalType(), DayTimeIntervalType()
    ).foreach(dataType => assert(supportsType(dataType), dataType))
    Seq(
      StructType(Seq(StructField("a", IntegerType))), ArrayType(IntegerType), TimeType(),
      TimestampLTZNanosType(9), TimestampNTZNanosType(9), new YearUDT
    ).foreach(dataType => assert(!supportsType(dataType), dataType))
  }

  test("cursor scan accepts a nearest join with the TRUE as-of condition and no residual one, " +
      "on nearest key types except nanosecond timestamps") {
    def supportsNearest(leftType: DataType, rightType: DataType): Boolean = {
      val l = AttributeReference("l", leftType)()
      val r = AttributeReference("r", rightType)()
      supportsCursorScan(Nearest, Literal.TrueLiteral, None, Seq(l), Seq(r))
    }
    Seq(
      ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType(38, 18),
      DateType, TimestampType, TimestampNTZType, YearMonthIntervalType(), DayTimeIntervalType()
    ).foreach(dataType => assert(supportsNearest(dataType, dataType), dataType))
    // The cursor compares decimal values exactly, whatever their scales.
    assert(supportsNearest(DecimalType(10, 2), DecimalType(20, 4)))
    // Not key pairs of different types or that nearest joins reject, and not nanosecond
    // timestamps, which the cursor scan has no tests for yet.
    Seq(
      IntegerType -> LongType, TimestampType -> TimestampNTZType, StringType -> StringType,
      TimestampLTZNanosType(9) -> TimestampLTZNanosType(9),
      TimestampNTZNanosType(9) -> TimestampNTZNanosType(9)
    ).foreach { case (leftType, rightType) =>
      assert(!supportsNearest(leftType, rightType), s"$leftType, $rightType")
    }
  }

  test("cursor scan rejects conditions that need the buffered scan") {
    val l = AttributeReference("l", IntegerType)()
    val r = AttributeReference("r", IntegerType)()
    val l2 = AttributeReference("l2", IntegerType)()
    val r2 = AttributeReference("r2", IntegerType)()
    val longR = AttributeReference("r", LongType)()
    val lcaseL = AttributeReference("l", StringType("UTF8_LCASE"))()
    val stringR = AttributeReference("r", StringType)()
    val backward = GreaterThanOrEqual(l, r)
    val lower = Subtract(l, Literal(1))
    val accepted = Seq(
      "a residual condition that is not a tolerance bound" ->
        supportsCursorScan(Backward, backward, Some(LessThan(l2, r2)), Seq(l), Seq(r)),
      // The closest row can fail a bound that keeps rows far enough away, while a farther row
      // passes it.
      "a residual bound from the wrong side" ->
        supportsCursorScan(Backward, backward, Some(LessThanOrEqual(r, lower)), Seq(l), Seq(r)),
      // The closest row within the bound can fail the other part, while a farther one passes.
      "a residual tolerance bound and another condition" ->
        supportsCursorScan(Backward, backward,
          Some(And(GreaterThanOrEqual(r, lower), LessThan(l2, r2))), Seq(l), Seq(r)),
      "a residual tolerance bound on another right column" ->
        supportsCursorScan(Backward, backward, Some(GreaterThanOrEqual(r2, lower)), Seq(l), Seq(r)),
      "a residual tolerance limit on another left column" ->
        supportsCursorScan(Backward, backward,
          Some(GreaterThanOrEqual(r, Subtract(l2, Literal(3)))), Seq(l), Seq(r)),
      // The limit must have one value per left row, so it must not read the right row.
      "a residual tolerance limit that reads a right column" ->
        supportsCursorScan(Backward, backward, Some(GreaterThanOrEqual(r, Subtract(l, r2))),
          Seq(l), Seq(r)),
      "a residual tolerance bound with the limit first" ->
        supportsCursorScan(Backward, backward, Some(LessThanOrEqual(lower, r)), Seq(l), Seq(r)),
      "a residual tolerance bound as a distance" ->
        supportsCursorScan(Backward, backward,
          Some(LessThanOrEqual(Subtract(l, r), Literal(1))), Seq(l), Seq(r)),
      "a tolerance bound in both the as-of and the residual condition" ->
        supportsCursorScan(Backward, And(backward, GreaterThanOrEqual(r, lower)),
          Some(GreaterThanOrEqual(r, lower)), Seq(l), Seq(r)),
      // The nearest cursor checks no condition, so it takes only the TRUE as-of condition and
      // no residual condition.
      "a nearest join with exact matches off" ->
        supportsCursorScan(Nearest, Not(EqualTo(l, r)), None, Seq(l), Seq(r)),
      "a nearest join with a tolerance" ->
        supportsCursorScan(Nearest,
          And(GreaterThanOrEqual(r, lower), LessThanOrEqual(r, Add(l, Literal(1)))), None,
          Seq(l), Seq(r)),
      "a nearest join with a residual condition" ->
        supportsCursorScan(Nearest, Literal.TrueLiteral, Some(LessThan(l2, r2)), Seq(l), Seq(r)),
      "a nearest join with a residual tolerance bound" ->
        supportsCursorScan(Nearest, Literal.TrueLiteral, Some(GreaterThanOrEqual(r, lower)),
          Seq(l), Seq(r)),
      "a nearest join with an as-of condition that is always TRUE but not the TRUE literal" ->
        supportsCursorScan(Nearest, And(Literal.TrueLiteral, Literal.TrueLiteral), None,
          Seq(l), Seq(r)),
      "a nearest join whose as-of condition compares the keys" ->
        supportsCursorScan(Nearest, backward, None, Seq(l), Seq(r)),
      "a nearest join with two sort keys per side" ->
        supportsCursorScan(Nearest, Literal.TrueLiteral, None, Seq(l, l2), Seq(r, r2)),
      "a backward join with a forward comparison" ->
        supportsCursorScan(Backward, LessThanOrEqual(l, r), None, Seq(l), Seq(r)),
      "a forward join with a backward comparison" ->
        supportsCursorScan(Forward, GreaterThanOrEqual(l, r), None, Seq(l), Seq(r)),
      "swapped as-of columns" ->
        supportsCursorScan(Backward, GreaterThanOrEqual(r, l), None, Seq(l), Seq(r)),
      // A NULL right key would end these before the left key, which the cursor evaluates first.
      "a backward condition with the right side first" ->
        supportsCursorScan(Backward, LessThanOrEqual(r, l), None, Seq(l), Seq(r)),
      "a strict backward condition with the right side first" ->
        supportsCursorScan(Backward, LessThan(r, l), None, Seq(l), Seq(r)),
      "a forward condition with the right side first" ->
        supportsCursorScan(Forward, GreaterThanOrEqual(r, l), None, Seq(l), Seq(r)),
      "a strict forward condition with the right side first" ->
        supportsCursorScan(Forward, GreaterThan(r, l), None, Seq(l), Seq(r)),
      // With the bound first, the buffered scan evaluates the limit on right rows that fail the
      // comparison.
      "a tolerance bound before the comparison" ->
        supportsCursorScan(Backward, And(GreaterThanOrEqual(r, lower), backward), None,
          Seq(l), Seq(r)),
      // With the limit first, the buffered scan evaluates it on right rows with a NULL key.
      "a tolerance bound with the limit first" ->
        supportsCursorScan(Backward, And(backward, LessThanOrEqual(lower, r)), None,
          Seq(l), Seq(r)),
      // The closest row can fail such a bound while a farther row passes it.
      "a tolerance bound from the wrong side" ->
        supportsCursorScan(Backward, And(backward, LessThanOrEqual(r, Add(l, Literal(1)))),
          None, Seq(l), Seq(r)),
      "a tolerance bound on another right column" ->
        supportsCursorScan(Backward, And(backward, GreaterThanOrEqual(r2, lower)), None,
          Seq(l), Seq(r)),
      // The buffered scan evaluates these limits for a NULL left key, which the cursor skips.
      "a tolerance limit on another left column" ->
        supportsCursorScan(Backward,
          And(backward, GreaterThanOrEqual(r, Subtract(l2, Literal(1)))), None, Seq(l), Seq(r)),
      "a tolerance limit that is not NULL for a NULL left key" ->
        supportsCursorScan(Backward,
          And(backward, GreaterThanOrEqual(r, If(IsNull(l), Literal(0), lower))), None,
          Seq(l), Seq(r)),
      // A DataFrame tolerance only adds a constant to the left key.
      "a tolerance limit that does not add to the left key" ->
        supportsCursorScan(Backward,
          And(backward, GreaterThanOrEqual(r, Multiply(l, Literal(2)))), None, Seq(l), Seq(r)),
      // For a NULL left key, the buffered scan still reads the right key in the bound.
      "a tolerance bound on a computed right key" ->
        supportsCursorScan(Backward, And(GreaterThanOrEqual(l, Multiply(r, Literal(10))),
          GreaterThanOrEqual(Multiply(r, Literal(10)), lower)), None, Seq(l),
          Seq(Multiply(r, Literal(10)))),
      "a tolerance limit that is not constant" ->
        supportsCursorScan(Backward, And(backward, GreaterThanOrEqual(r, Subtract(l, l2))),
          None, Seq(l), Seq(r)),
      "a constant operand" ->
        supportsCursorScan(Backward, GreaterThanOrEqual(l, Literal(1)), None, Seq(l), Seq(r)),
      // The left side sorts on l, but -l falls as l grows, so a cursor would walk the wrong way.
      "an operand that its side does not sort on" ->
        supportsCursorScan(Backward, GreaterThanOrEqual(UnaryMinus(l), r), None, Seq(l), Seq(r)),
      "two sort keys per side" ->
        supportsCursorScan(Backward, backward, None, Seq(l, l2), Seq(r, r2)),
      "sort keys of different types" ->
        supportsCursorScan(Backward, GreaterThanOrEqual(l, longR), None, Seq(l), Seq(longR)),
      "sort keys of different collations" ->
        supportsCursorScan(Backward, GreaterThanOrEqual(lcaseL, stringR), None,
          Seq(lcaseL), Seq(stringR))
    ).collect { case (name, true) => name }
    assert(accepted.isEmpty, s"accepted: ${accepted.mkString(", ")}")
  }

  private def supportsCursorScan(
      direction: AsOfJoinDirection,
      asOfCondition: Expression,
      residualCondition: Option[Expression],
      leftSortExprs: Seq[Expression],
      rightSortExprs: Seq[Expression]): Boolean =
    SortMergeAsOfJoinScanner.supportsCursorScan(
      direction, asOfCondition, residualCondition, leftSortExprs, rightSortExprs)

  /**
   * Runs one scan with no equi-keys in a task. Returns the right key that each left row matched,
   * how many times the scan evaluated the right as-of key, and the cursor scan task count.
   */
  private def runScan(
      leftValues: Seq[Int],
      rightValues: Seq[Int],
      leftKey: AttributeReference,
      rightKey: AttributeReference,
      asOfCondition: Expression,
      direction: AsOfJoinDirection,
      useCursorScan: Boolean): (List[Int], Int, Long) = {
    if (sc == null) {
      sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    }
    sc.parallelize(Seq(0), 1)
      .mapPartitions { _ =>
        val count = new AtomicInteger()
        // The sort key and the condition both read the counted right key.
        val countedRightKey = CountedEvaluation(rightKey, count)
        val numAsOfCursorTasks = new SQLMetric("sum")
        val scanner = new SortMergeAsOfJoinScanner(
          leftIter = leftValues.iterator.map(value => InternalRow(value)),
          rightIter = rightValues.iterator.map(value => InternalRow(value)),
          leftOutput = Seq(leftKey),
          rightOutput = Seq(rightKey),
          leftKeys = Nil,
          rightKeys = Nil,
          leftSortExprs = Seq(leftKey),
          rightSortExprs = Seq(countedRightKey),
          asOfCondition = asOfCondition.transformUp { case `rightKey` => countedRightKey },
          joinType = Inner,
          residualCondition = None,
          numOutputRows = new SQLMetric("sum"),
          spillSize = new SQLMetric("sum"),
          direction = direction,
          inMemoryThreshold = 256,
          sizeInBytesSpillThreshold = Long.MaxValue,
          spillThreshold = 256,
          useCursorScan = useCursorScan,
          numAsOfCursorTasks = numAsOfCursorTasks)
        try {
          val matchedKeys = scanner.iterator.map(_.getInt(1)).toList
          Iterator.single((matchedKeys, count.get(), numAsOfCursorTasks.value))
        } finally {
          scanner.close()
        }
      }.collect().head
  }

  /**
   * Runs a LEFT OUTER scan of INT left keys against right rows of (INT key, STRING tag), and
   * returns the matched right row of each left row. The right input reuses one row object, as
   * many operators do, so the scan has to copy each row it keeps.
   */
  private def runTagScan(
      leftValues: Seq[Int],
      rightRows: Seq[(Int, String)],
      direction: AsOfJoinDirection,
      useCursorScan: Boolean): Seq[Option[(Int, String)]] = {
    if (sc == null) {
      sc = new SparkContext("local", "SortMergeAsOfJoinScannerSuite", new SparkConf(false))
    }
    sc.parallelize(Seq(0), 1)
      .mapPartitions { _ =>
        val leftKey = AttributeReference("leftKey", IntegerType)()
        val rightKey = AttributeReference("rightKey", IntegerType)()
        val tag = AttributeReference("tag", StringType)()
        val reusedRow = new GenericInternalRow(2)
        val scanner = new SortMergeAsOfJoinScanner(
          leftIter = leftValues.iterator.map(value => InternalRow(value)),
          rightIter = rightRows.iterator.map { case (key, value) =>
            reusedRow.update(0, key)
            reusedRow.update(1, UTF8String.fromString(value))
            reusedRow
          },
          leftOutput = Seq(leftKey),
          rightOutput = Seq(rightKey, tag),
          leftKeys = Nil,
          rightKeys = Nil,
          leftSortExprs = Seq(leftKey),
          rightSortExprs = Seq(rightKey),
          asOfCondition = direction match {
            case Backward => GreaterThanOrEqual(leftKey, rightKey)
            case Forward => LessThanOrEqual(leftKey, rightKey)
            case Nearest => Literal.TrueLiteral
          },
          joinType = LeftOuter,
          residualCondition = None,
          numOutputRows = new SQLMetric("sum"),
          spillSize = new SQLMetric("sum"),
          direction = direction,
          inMemoryThreshold = 256,
          sizeInBytesSpillThreshold = Long.MaxValue,
          spillThreshold = 256,
          useCursorScan = useCursorScan,
          numAsOfCursorTasks = new SQLMetric("sum"))
        try {
          val matches = scanner.iterator.map { row =>
            val tagValue = if (row.isNullAt(2)) null else row.getString(2)
            if (row.isNullAt(1)) None else Some(row.getInt(1) -> tagValue)
          }.toList
          Iterator.single(matches)
        } finally {
          scanner.close()
        }
      }.collect().head
  }
}

private object SortMergeAsOfJoinScannerSuite {

  /** A scanner over one INT column per side, with no equi-keys. */
  def newScanner(
      leftKey: Attribute,
      rightKey: Attribute,
      leftKeys: Seq[Int],
      rightKeys: Seq[Int],
      asOfCondition: Expression,
      residualCondition: Option[Expression] = None,
      direction: AsOfJoinDirection = Backward,
      inMemoryThreshold: Int = 256,
      spillThreshold: Int = 256,
      useCursorScan: Boolean = false): SortMergeAsOfJoinScanner = {
    new SortMergeAsOfJoinScanner(
      leftIter = leftKeys.iterator.map(k => InternalRow(k)),
      rightIter = rightKeys.iterator.map(k => InternalRow(k)),
      leftOutput = Seq(leftKey),
      rightOutput = Seq(rightKey),
      leftKeys = Nil,
      rightKeys = Nil,
      leftSortExprs = Seq(leftKey),
      rightSortExprs = Seq(rightKey),
      asOfCondition = asOfCondition,
      joinType = Inner,
      residualCondition = residualCondition,
      numOutputRows = new SQLMetric("sum"),
      spillSize = new SQLMetric("sum"),
      direction = direction,
      inMemoryThreshold = inMemoryThreshold,
      sizeInBytesSpillThreshold = Long.MaxValue,
      spillThreshold = spillThreshold,
      useCursorScan = useCursorScan,
      numAsOfCursorTasks = new SQLMetric("sum"))
  }

  /** Left keys of `spilledScan`: each one is near the start of the right keys. */
  val spilledScanLeftKeys: Seq[Int] = 1 to 16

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
   * Runs a buffered scan in `direction` over a right group of 50 rows that spills every 10 rows.
   * Returns the right key of each output row, and how many more spill files the JVM has open
   * after the scan than before it, while the task still runs.
   */
  def spilledScan(direction: AsOfJoinDirection): (List[Int], Int) = {
    val leftKey = AttributeReference("leftKey", IntegerType)()
    val rightKey = AttributeReference("rightKey", IntegerType)()
    val asOfCondition = direction match {
      case Backward => GreaterThanOrEqual(leftKey, rightKey)
      case Forward => LessThanOrEqual(leftKey, rightKey)
      case _ => Literal.TrueLiteral
    }
    val scanner = newScanner(leftKey, rightKey, spilledScanLeftKeys, 0 until 50, asOfCondition,
      direction = direction, inMemoryThreshold = 1, spillThreshold = 10)
    val before = openSpillFileCount().get
    try {
      val matchedKeys = scanner.iterator.map(_.getInt(1)).toList
      (matchedKeys, openSpillFileCount().get - before)
    } finally {
      scanner.close()
    }
  }

  /** Runs the scan to the end and returns the right key of each output row. */
  def matchedRightKeys(scanner: SortMergeAsOfJoinScanner): List[Int] = {
    try {
      scanner.iterator.map(_.getInt(1)).toList
    } finally {
      scanner.close()
    }
  }

  /** `leftKey < 0 AND part > 0 AND part < 100`: the guard is FALSE for the left keys used here. */
  def falseGuardBeforeRepeatedPart(leftKey: Expression, part: Expression): Expression =
    And(And(LessThan(leftKey, Literal(0)), GreaterThan(part, Literal(0))),
      LessThan(part, Literal(100)))

  /** Runs `f` with subexpression elimination on and the given codegen factory mode. */
  def withFactoryMode[T](mode: CodegenObjectFactoryMode.Value)(f: => T): T = {
    val conf = new SQLConf
    conf.setConfString(SQLConf.CODEGEN_FACTORY_MODE.key, mode.toString)
    conf.setConfString(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key, "true")
    SQLConf.withExistingConf(conf)(f)
  }
}

private[joins] case class CountedEvaluation(child: Expression, counter: AtomicInteger)
    extends UnaryExpression with CodegenFallback {
  override def nullable: Boolean = child.nullable
  override def dataType: DataType = child.dataType
  override lazy val resolved: Boolean = child.resolved

  override def eval(input: InternalRow): Any = {
    counter.incrementAndGet()
    child.eval(input)
  }

  override protected def withNewChildInternal(newChild: Expression): CountedEvaluation =
    copy(child = newChild)
}

private[joins] class FailsToCompileException extends RuntimeException("compiled")

/** Evaluates its child, but throws when compiled, so a test can see when a condition is built. */
private[joins] case class FailsToCompile(child: Expression) extends UnaryExpression {
  override def dataType: DataType = child.dataType
  override protected def nullSafeEval(input: Any): Any = input

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw new FailsToCompileException

  override protected def withNewChildInternal(newChild: Expression): FailsToCompile =
    copy(child = newChild)
}
