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

package org.apache.spark.sql.catalyst.expressions

import java.time.{Duration, LocalDate, LocalDateTime, LocalTime, Period, ZoneOffset}

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.CalendarInterval

class TryEvalSuite extends SparkFunSuite with ExpressionEvalHelper {
  test("try_add") {
    Seq(
      (1, 1, 2),
      (Int.MaxValue, 1, null),
      (Int.MinValue, -1, null)
    ).foreach { case (a, b, expected) =>
      val left = Literal(a)
      val right = Literal(b)
      val input = Add(left, right, EvalMode.TRY)
      checkEvaluation(input, expected)
    }
  }

  test("try_divide") {
    Seq(
      (3.0, 2.0, 1.5),
      (1.0, 0.0, null),
      (-1.0, 0.0, null)
    ).foreach { case (a, b, expected) =>
      val left = Literal(a)
      val right = Literal(b)
      val input = Divide(left, right, EvalMode.TRY)
      checkEvaluation(input, expected)
    }
  }

  test("try_mod") {
    Seq(
      (3.0, 2.0, 1.0),
      (1.0, 0.0, null),
      (-1.0, 0.0, null)
    ).foreach { case (a, b, expected) =>
      val left = Literal(a)
      val right = Literal(b)
      val input = Remainder(left, right, EvalMode.TRY)
      checkEvaluation(input, expected)
    }
  }

  test("try_subtract") {
    Seq(
      (1, 1, 0),
      (Int.MaxValue, -1, null),
      (Int.MinValue, 1, null)
    ).foreach { case (a, b, expected) =>
      val left = Literal(a)
      val right = Literal(b)
      val input = Subtract(left, right, EvalMode.TRY)
      checkEvaluation(input, expected)
    }
  }

  test("try_multiply") {
    Seq(
      (2, 3, 6),
      (Int.MaxValue, -10, null),
      (Int.MinValue, 10, null)
    ).foreach { case (a, b, expected) =>
      val left = Literal(a)
      val right = Literal(b)
      val input = Multiply(left, right, EvalMode.TRY)
      checkEvaluation(input, expected)
    }
  }

  test("SPARK-62149: try_abs and try_negative over integral values and ANSI intervals") {
    // (minimum, maximum) of each type, with their literals.
    Seq[(Any, Any, Any => Literal)](
      (Byte.MinValue, Byte.MaxValue, v => Literal(v.asInstanceOf[Byte])),
      (Short.MinValue, Short.MaxValue, v => Literal(v.asInstanceOf[Short])),
      (Int.MinValue, Int.MaxValue, v => Literal(v.asInstanceOf[Int])),
      (Long.MinValue, Long.MaxValue, v => Literal(v.asInstanceOf[Long])),
      (Int.MinValue, Int.MaxValue, v => Literal.create(v, YearMonthIntervalType())),
      (Long.MinValue, Long.MaxValue, v => Literal.create(v, DayTimeIntervalType()))
    ).foreach { case (min, max, lit) =>
      val dataType = lit(min).dataType
      def value(v: Long): Any = dataType match {
        case _: YearMonthIntervalType => v.toInt
        case _: DayTimeIntervalType => v
        case _ => Cast(Literal(v), dataType).eval()
      }
      val minPlusOne = value(min.asInstanceOf[Number].longValue + 1)
      Seq(
        (min, null, null),
        (minPlusOne, max, max),
        (max, max, value(-max.asInstanceOf[Number].longValue)),
        (value(-1), value(1), value(1)),
        (value(0), value(0), value(0)),
        (value(1), value(1), value(-1))
      ).foreach { case (input, abs, negated) =>
        checkEvaluation(AbsOrNull(lit(input)), abs)
        checkEvaluation(NegateOrNull(lit(input)), negated)
      }
      checkEvaluation(AbsOrNull(Literal.create(null, dataType)), null)
      checkEvaluation(NegateOrNull(Literal.create(null, dataType)), null)
      assert(AbsOrNull(lit(max)).nullable)
      assert(NegateOrNull(lit(max)).nullable)

      // The functions return NULL on overflow whatever the ANSI mode is, as try_add does.
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          checkEvaluation(new TryAbs(lit(min)).replacement, null)
          checkEvaluation(new TryNegative(lit(min)).replacement, null)
          checkEvaluation(new TryAbs(lit(minPlusOne)).replacement, max)
        }
      }
    }
  }

  test("SPARK-62149: try_negative over calendar intervals") {
    Seq(
      (new CalendarInterval(1, -2, 3L), new CalendarInterval(-1, 2, -3L)),
      (new CalendarInterval(Int.MinValue, 0, 0L), null),
      (new CalendarInterval(0, Int.MinValue, 0L), null),
      (new CalendarInterval(0, 0, Long.MinValue), null)
    ).foreach { case (input, expected) =>
      checkEvaluation(NegateOrNull(Literal(input)), expected)
      checkEvaluation(new TryNegative(Literal(input)).replacement, expected)
    }
    checkEvaluation(NegateOrNull(Literal.create(null, CalendarIntervalType)), null)
  }

  test("SPARK-62149: try_abs and try_negative over types that cannot overflow") {
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        Seq(
          (Literal(-1.5d), 1.5d, 1.5d),
          (Literal(-1.5f), 1.5f, 1.5f),
          (Literal(Decimal("-12.34")), Decimal("12.34"), Decimal("12.34")),
          (Literal.create(null, DoubleType), null, null)
        ).foreach { case (input, abs, negated) =>
          assert(!new TryAbs(input).replacement.isInstanceOf[UnaryArithmeticOrNull])
          assert(!new TryNegative(input).replacement.isInstanceOf[UnaryArithmeticOrNull])
          checkEvaluation(new TryAbs(input).replacement, abs)
          checkEvaluation(new TryNegative(input).replacement, negated)
        }
      }
    }
  }

  test("SPARK-62149: try_abs and try_negative over strings") {
    // A string that is not a number gives NULL in both modes, as for try_add, through a TRY cast
    // to DOUBLE, while an error of the argument itself still surfaces.
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        checkEvaluation(new TryAbs(Literal("-1.5")).replacement, 1.5d)
        checkEvaluation(new TryNegative(Literal("1.5")).replacement, -1.5d)
        checkEvaluation(new TryAbs(Literal("abc")).replacement, null)
        checkEvaluation(new TryNegative(Literal("abc")).replacement, null)
        val failing = Cast(Add(Literal(Int.MaxValue), Literal(1), EvalMode.ANSI), StringType)
        Seq(new TryAbs(failing).replacement, new TryNegative(failing).replacement).foreach {
          e => checkExceptionInExpression[ArithmeticException](e, "ARITHMETIC_OVERFLOW")
        }
      }
    }
  }

  test("SPARK-62149: the null-on-overflow expressions accept only the types that overflow") {
    Seq(AbsOrNull(Literal(1.5d)), AbsOrNull(Literal(new CalendarInterval(1, 2, 3L))),
        NegateOrNull(Literal(Decimal("1.5")))).foreach { e =>
      assert(e.checkInputDataTypes().isFailure, e)
    }
    Seq(AbsOrNull(Literal(1)), NegateOrNull(Literal(new CalendarInterval(1, 2, 3L)))).foreach {
      e => assert(e.checkInputDataTypes().isSuccess, e)
    }
  }

  test("Throw exceptions from children") {
    val failingChild = Divide(Literal(1.0), Literal(0.0), EvalMode.ANSI)
    Seq(
      Add(failingChild, Literal(1.0), EvalMode.TRY),
      Add(Literal(1.0), failingChild, EvalMode.TRY),
      Subtract(failingChild, Literal(1.0), EvalMode.TRY),
      Subtract(Literal(1.0), failingChild, EvalMode.TRY),
      Multiply(failingChild, Literal(1.0), EvalMode.TRY),
      Multiply(Literal(1.0), failingChild, EvalMode.TRY),
      Divide(failingChild, Literal(1.0), EvalMode.TRY),
      Divide(Literal(1.0), failingChild, EvalMode.TRY)
    ).foreach { expr =>
      checkExceptionInExpression[ArithmeticException](expr, "DIVIDE_BY_ZERO")
    }
    // An error of the argument of try_abs and try_negative is not caught.
    val failingIntegral = Add(Literal(Int.MaxValue), Literal(1), EvalMode.ANSI)
    Seq(AbsOrNull(failingIntegral), NegateOrNull(failingIntegral)).foreach {
      expr => checkExceptionInExpression[ArithmeticException](expr, "ARITHMETIC_OVERFLOW")
    }
  }

  // A child of the given type that raises an error when it is evaluated.
  private def failingChild(dataType: DataType): Expression =
    ElementAt(CreateArray(Seq(Literal.create(null, dataType))), Literal(5), failOnError = true)

  private val failingChildError = "INVALID_ARRAY_INDEX_IN_ELEMENT_AT"

  test("The datetime and interval arithmetic in the TRY mode raises only for its children") {
    val utc = Some(ZoneOffset.UTC.getId)
    val date = Literal(LocalDate.of(2024, 1, 10))
    val timestamp = Literal.create(
      DateTimeUtils.localDateTimeToMicros(LocalDateTime.of(2024, 1, 10, 0, 0)), TimestampType)
    val maxYearMonth = Literal(Period.ofMonths(Int.MaxValue))
    val maxDayTime = Literal(Duration.ofDays(106751991))
    val calendarInterval = Literal(new CalendarInterval(Int.MaxValue, 0, 0))
    // Each builds the expression in the TRY mode over a left and a right child that cannot fail,
    // where the expression itself overflows or divides by zero.
    val cases: Seq[(Expression, Expression, (Expression, Expression) => Expression)] = Seq(
      (date, Literal(Int.MaxValue), DateAdd(_, _, nullOnError = true)),
      (date, Literal(Int.MinValue), DateSub(_, _, nullOnError = true)),
      (timestamp, maxDayTime, TimestampAddInterval(_, _, utc, nullOnError = true)),
      (timestamp, calendarInterval, TimestampAddInterval(_, _, utc, nullOnError = true)),
      (date, maxYearMonth, DateAddYMInterval(_, _, nullOnError = true)),
      (timestamp, maxYearMonth, TimestampAddYMInterval(_, _, utc, nullOnError = true)),
      (date, calendarInterval, DateAddInterval(_, _, utc, ansiEnabled = true, nullOnError = true)),
      (Literal.create(Int.MaxValue, DateType), Literal.create(Int.MinValue, DateType),
        SubtractDates(_, _, legacyInterval = false, nullOnError = true)),
      (maxYearMonth, Literal(2), MultiplyYMInterval(_, _, nullOnError = true)),
      (maxDayTime, Literal(200L), MultiplyDTInterval(_, _, nullOnError = true)),
      (maxYearMonth, Literal(0), DivideYMInterval(_, _, nullOnError = true)),
      (maxDayTime, Literal(0.0d), DivideDTInterval(_, _, nullOnError = true)),
      (calendarInterval, Literal(2.0d),
        MultiplyInterval(_, _, failOnError = true, nullOnError = true)),
      (calendarInterval, Literal(0.0d),
        DivideInterval(_, _, failOnError = true, nullOnError = true)),
      (Literal(LocalTime.of(23, 0)), Literal(Duration.ofHours(2)),
        TimeAddInterval(_, _, nullOnError = true)))
    cases.foreach { case (left, right, f) =>
      checkEvaluation(f(left, right), null)
      Seq(f(failingChild(left.dataType), right), f(left, failingChild(right.dataType))).foreach {
        e => checkExceptionInExpression[Exception](e, failingChildError)
      }
    }
    // Without the TRY mode, the expression raises its own error.
    checkExceptionInExpression[Exception](
      DateAdd(date, Literal(Int.MaxValue)), "DATETIME_OVERFLOW")
    checkExceptionInExpression[Exception](
      DivideYMInterval(maxYearMonth, Literal(0)), "INTERVAL_DIVIDED_BY_ZERO")
    // The TRY mode does not change a result that does not fail.
    checkEvaluation(DateAdd(date, Literal(1), nullOnError = true), LocalDate.of(2024, 1, 11))
    checkEvaluation(DivideYMInterval(Literal(Period.ofMonths(4)), Literal(2), nullOnError = true),
      Period.ofMonths(2))
  }

  test("try_to_binary raises only for its arguments") {
    Seq("hex" -> "GG", "base64" -> "a!").foreach { case (format, invalid) =>
      val tryToBinary = (e: Expression) => new TryToBinary(e, Literal(format))
      checkEvaluation(tryToBinary(Literal(invalid)), null)
      checkExceptionInExpression[Exception](tryToBinary(failingChild(StringType)),
        failingChildError)
    }
    checkEvaluation(new TryToBinary(Literal("YWJj"), Literal("base64")), "abc".getBytes)
    checkEvaluation(new TryToBinary(Literal("abc"), Literal("invalidFormat")), null)
  }

  test("try_aes_decrypt raises only for its arguments") {
    val input = Literal(Hex.unhex(
      "6E7CA17BBB468D3084B5744BCA729FB7B2B7BCB8E4472847D02670489D95FA97DBBA7D3210".getBytes))
    val tryAesDecrypt = (input: Expression, key: Expression) =>
      new TryAesDecrypt(input, key, Literal("GCM"), Literal("DEFAULT"), Literal(Array[Byte]()))
    checkEvaluation(tryAesDecrypt(input, Literal("0000111122223333".getBytes)),
      "Spark SQL".getBytes)
    Seq("0000111122223334", "00001111").foreach { key =>
      checkEvaluation(tryAesDecrypt(input, Literal(key.getBytes)), null)
    }
    Seq(tryAesDecrypt(failingChild(BinaryType), Literal("0000111122223333".getBytes)),
        tryAesDecrypt(input, failingChild(BinaryType))).foreach { e =>
      checkExceptionInExpression[Exception](e, failingChildError)
    }
  }

  test("try_to_time raises only for its arguments") {
    val tryToTime = (args: Seq[Expression]) =>
      TryToTimeExpressionBuilder.build("try_to_time", args)
    checkEvaluation(tryToTime(Seq(Literal("10:11:12"))), LocalTime.of(10, 11, 12))
    checkEvaluation(tryToTime(Seq(Literal("foo"))), null)
    checkEvaluation(tryToTime(Seq(Literal("10:11"), Literal("HH-mm"))), null)
    Seq(Seq(failingChild(StringType)), Seq(Literal("10:11"), failingChild(StringType))).foreach {
      args => checkExceptionInExpression[Exception](tryToTime(args), failingChildError)
    }
  }

  test("try_make_timestamp_ntz of a date and a time raises only for its arguments") {
    val tryMakeTimestampNTZ = (args: Seq[Expression]) =>
      TryMakeTimestampNTZExpressionBuilder.build("try_make_timestamp_ntz", args)
    val date = Literal(LocalDate.of(2024, 1, 10))
    val time = Literal(LocalTime.of(10, 11, 12))
    checkEvaluation(tryMakeTimestampNTZ(Seq(date, time)), LocalDateTime.of(2024, 1, 10, 10, 11, 12))
    // A date far from the epoch overflows the microseconds of the timestamp.
    checkEvaluation(tryMakeTimestampNTZ(Seq(Literal.create(Int.MaxValue, DateType), time)), null)
    Seq(Seq(failingChild(DateType), time), Seq(date, failingChild(TimeType()))).foreach {
      args => checkExceptionInExpression[Exception](tryMakeTimestampNTZ(args), failingChildError)
    }
  }
}
