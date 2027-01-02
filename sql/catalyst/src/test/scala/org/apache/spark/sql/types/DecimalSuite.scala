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

package org.apache.spark.sql.types

import scala.util.{Failure, Success, Try}

import org.scalatest.PrivateMethodTester

import org.apache.spark.{SparkArithmeticException, SparkException, SparkFunSuite, SparkNumberFormatException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.Decimal._
import org.apache.spark.unsafe.types.UTF8String

class DecimalSuite extends SparkFunSuite with PrivateMethodTester with SQLHelper {

  val allSupportedRoundModes =
    Seq(ROUND_HALF_UP, ROUND_HALF_EVEN, ROUND_CEILING, ROUND_FLOOR, ROUND_DOWN)

  /** Check that a Decimal has the given string representation, precision and scale */
  private def checkDecimal(d: Decimal, string: String, precision: Int, scale: Int): Unit = {
    assert(d.toString === string)
    assert(d.precision === precision)
    assert(d.scale === scale)
  }

  test("creating decimals") {
    checkDecimal(new Decimal(), "0", 1, 0)
    checkDecimal(Decimal(BigDecimal("0.09")), "0.09", 2, 2)
    checkDecimal(Decimal(BigDecimal("0.9")), "0.9", 1, 1)
    checkDecimal(Decimal(BigDecimal("0.90")), "0.90", 2, 2)
    checkDecimal(Decimal(BigDecimal("0.0")), "0.0", 1, 1)
    checkDecimal(Decimal(BigDecimal("0")), "0", 1, 0)
    checkDecimal(Decimal(BigDecimal("1.0")), "1.0", 2, 1)
    checkDecimal(Decimal(BigDecimal("-0.09")), "-0.09", 2, 2)
    checkDecimal(Decimal(BigDecimal("-0.9")), "-0.9", 1, 1)
    checkDecimal(Decimal(BigDecimal("-0.90")), "-0.90", 2, 2)
    checkDecimal(Decimal(BigDecimal("-1.0")), "-1.0", 2, 1)
    checkDecimal(Decimal(BigDecimal("10.030")), "10.030", 5, 3)
    checkDecimal(Decimal(BigDecimal("10.030"), 4, 1), "10.0", 4, 1)
    checkDecimal(Decimal(BigDecimal("-9.95"), 4, 1), "-10.0", 4, 1)
    checkDecimal(Decimal("10.030"), "10.030", 5, 3)
    checkDecimal(Decimal(10.03), "10.03", 4, 2)
    checkDecimal(Decimal(17L), "17", 20, 0)
    checkDecimal(Decimal(17), "17", 10, 0)
    checkDecimal(Decimal(17L, 2, 1), "1.7", 2, 1)
    checkDecimal(Decimal(170L, 4, 2), "1.70", 4, 2)
    checkDecimal(Decimal(17L, 24, 1), "1.7", 24, 1)
    checkDecimal(Decimal(1e17.toLong, 18, 0), 1e17.toLong.toString, 18, 0)
    checkDecimal(Decimal(1000000000000000000L, 20, 2), "10000000000000000.00", 20, 2)
    checkDecimal(Decimal(Long.MaxValue), Long.MaxValue.toString, 20, 0)
    checkDecimal(Decimal(Long.MinValue), Long.MinValue.toString, 20, 0)

    checkError(
      exception = intercept[SparkArithmeticException](Decimal(170L, 2, 1)),
      condition = "NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT",
      parameters = Map(
        "value" -> "0",
        "precision" -> "2",
        "scale" -> "1"))
    checkError(
      exception = intercept[SparkArithmeticException](Decimal(170L, 2, 0)),
      condition = "NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT",
      parameters = Map(
        "value" -> "0",
        "precision" -> "2",
        "scale" -> "0"))
    checkError(
      exception = intercept[SparkArithmeticException](Decimal(BigDecimal("10.030"), 2, 1)),
      condition = "NUMERIC_VALUE_OUT_OF_RANGE.WITH_ROUND_ATTEMPT",
      parameters = Map(
        "roundedValue" -> "10.0",
        "originalValue" -> "10.030",
        "precision" -> "2",
        "scale" -> "1"))
    checkError(
      exception = intercept[SparkArithmeticException](Decimal(BigDecimal("-9.95"), 2, 1)),
      condition = "NUMERIC_VALUE_OUT_OF_RANGE.WITH_ROUND_ATTEMPT",
      parameters = Map(
        "roundedValue" -> "-10.0",
        "originalValue" -> "-9.95",
        "precision" -> "2",
        "scale" -> "1"))
    checkError(
      exception = intercept[SparkArithmeticException](Decimal(1e17.toLong, 17, 0)),
      condition = "NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT",
      parameters = Map(
        "value" -> "0",
        "precision" -> "17",
        "scale" -> "0"))
    checkError(
      exception = intercept[AnalysisException](Decimal(BigDecimal("10"), 2, -5)),
      condition = "NEGATIVE_SCALE_DISALLOWED",
      parameters = Map(
        "scale" -> "-5",
        "sqlConf" -> "\"spark.sql.legacy.allowNegativeScaleOfDecimal\""
      ))
  }

  test("creating decimals with negative scale under legacy mode") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      checkDecimal(Decimal(BigDecimal("98765"), 5, -3), "9.9E+4", 5, -3)
      checkDecimal(Decimal(BigDecimal("314.159"), 6, -2), "3E+2", 6, -2)
      checkDecimal(Decimal(BigDecimal(1.579e12), 4, -9), "1.579E+12", 4, -9)
      checkDecimal(Decimal(BigDecimal(1.579e12), 4, -10), "1.58E+12", 4, -10)
      checkDecimal(Decimal(103050709L, 9, -10), "1.03050709E+18", 9, -10)
      checkDecimal(Decimal(1e8.toLong, 10, -10), "1.00000000E+18", 10, -10)
    }
  }

  /** Check that a compact Decimal converts to integral types as a BigDecimal-backed one does */
  private def checkIntegralConversions(compact: Decimal): Unit = {
    assert(compact.toDebugString.startsWith("Decimal(compact"))
    val expanded = Decimal(compact.toBigDecimal, compact.precision, compact.scale)
    assert(expanded.toDebugString.startsWith("Decimal(expanded"))
    assert(compact.toLong === expanded.toLong)
    assert(compact.toInt === expanded.toInt)
    assert(compact.toShort === expanded.toShort)
    assert(compact.toByte === expanded.toByte)
    assert(compact.toScalaBigInt === expanded.toScalaBigInt)
    assert(compact.toJavaBigInteger === expanded.toJavaBigInteger)
    Seq[Decimal => Any](_.roundToLong(), _.roundToInt(), _.roundToShort(), _.roundToByte())
      .foreach { f =>
        (Try(f(compact)), Try(f(expanded))) match {
          case (Success(got), Success(want)) =>
            assert(got === want, s"$compact")
          case (Failure(got: SparkArithmeticException), Failure(want: SparkArithmeticException)) =>
            assert(got.getCondition === "CAST_OVERFLOW", s"$compact")
            assert(got.getCondition === want.getCondition, s"$compact")
            assert(got.getMessageParameters === want.getMessageParameters, s"$compact")
          case (got, want) =>
            fail(s"$compact: compact returned $got but expanded returned $want")
        }
      }
  }

  test("SPARK-62122: integral conversions of compact decimals with negative scale") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      Seq(
        (12L, 2, -1),
        (123L, 5, -2),
        (-123L, 5, -2),
        (103050709L, 9, -10),
        (999999999L, 9, -11),
        (0L, 1, -30),
        // 19 digits, above Long.MaxValue.
        (95L, 2, -17)).foreach {
        case (unscaled, precision, scale) =>
          checkIntegralConversions(Decimal(unscaled, precision, scale))
      }
      assert(Decimal(123L, 5, -2).toLong === 12300L)
      checkError(
        exception = intercept[SparkArithmeticException](Decimal(95L, 2, -17).roundToLong()),
        condition = "CAST_OVERFLOW",
        parameters = Map(
          "value" -> "9.5E+18BD",
          "sourceType" -> "\"DECIMAL(2,-17)\"",
          "targetType" -> "\"BIGINT\"",
          "ansiConfig" -> "\"spark.sql.ansi.enabled\""))
    }
  }

  test("SPARK-62122: integral conversions of compact decimals with scale above 18") {
    for (scale <- Seq(19, 20, 36); unscaled <- Seq(0L, 5L, -5L)) {
      val compact = Decimal(unscaled, 38, scale - 17)
      assert(compact.changePrecision(38, scale))
      checkIntegralConversions(compact)
      assert(compact.toLong === 0L)
      assert(compact.roundToLong() === 0L)
      assert(compact.roundToInt() === 0)
      assert(compact.roundToShort() === 0)
      assert(compact.roundToByte() === 0)
    }
  }

  test("SPARK-30252, SPARK-51084: Negative scale is not allowed by default") {
    def checkNegativeScaleDecimal(d: => Decimal): Unit = {
      checkError(
        exception = intercept[AnalysisException](d),
        condition = "NEGATIVE_SCALE_DISALLOWED",
        parameters = Map(
          "scale" -> "-3",
          "sqlConf" -> "\"spark.sql.legacy.allowNegativeScaleOfDecimal\""
        ))
    }
    checkNegativeScaleDecimal(Decimal(BigDecimal("98765"), 5, -3))
    checkNegativeScaleDecimal(Decimal(BigDecimal("98765").underlying(), 5, -3))
    checkNegativeScaleDecimal(Decimal(98765L, 5, -3))
    checkNegativeScaleDecimal(Decimal.createUnsafe(98765L, 5, -3))
  }

  test("double and long values") {
    /** Check that a Decimal converts to the given double and long values */
    def checkValues(d: Decimal, doubleValue: Double, longValue: Long): Unit = {
      assert(d.toDouble === doubleValue)
      assert(d.toLong === longValue)
    }

    checkValues(new Decimal(), 0.0, 0L)
    checkValues(Decimal(BigDecimal("10.030")), 10.03, 10L)
    checkValues(Decimal(BigDecimal("10.030"), 4, 1), 10.0, 10L)
    checkValues(Decimal(BigDecimal("-9.95"), 4, 1), -10.0, -10L)
    checkValues(Decimal(10.03), 10.03, 10L)
    checkValues(Decimal(17L), 17.0, 17L)
    checkValues(Decimal(17), 17.0, 17L)
    checkValues(Decimal(17L, 2, 1), 1.7, 1L)
    checkValues(Decimal(170L, 4, 2), 1.7, 1L)
    checkValues(Decimal(1e16.toLong), 1e16, 1e16.toLong)
    checkValues(Decimal(1e17.toLong), 1e17, 1e17.toLong)
    checkValues(Decimal(1e18.toLong), 1e18, 1e18.toLong)
    checkValues(Decimal(2e18.toLong), 2e18, 2e18.toLong)
    checkValues(Decimal(Long.MaxValue), Long.MaxValue.toDouble, Long.MaxValue)
    checkValues(Decimal(Long.MinValue), Long.MinValue.toDouble, Long.MinValue)
    checkValues(Decimal(Double.MaxValue), Double.MaxValue, 0L)
    checkValues(Decimal(Double.MinValue), Double.MinValue, 0L)
  }

  // Accessor for the BigDecimal value of a Decimal, which will be null if it's using Longs
  private val decimalVal = PrivateMethod[BigDecimal](Symbol("decimalVal"))

  /** Check whether a decimal is represented compactly (passing whether we expect it to be) */
  private def checkCompact(d: Decimal, expected: Boolean): Unit = {
    val isCompact = d.invokePrivate(decimalVal()).eq(null)
    assert(isCompact == expected, s"$d ${if (expected) "was not" else "was"} compact")
  }

  test("small decimals represented as unscaled long") {
    checkCompact(new Decimal(), true)
    checkCompact(Decimal(BigDecimal("10.03")), false)
    checkCompact(Decimal(BigDecimal("100000000000000000000")), false)
    checkCompact(Decimal(17L), true)
    checkCompact(Decimal(17), true)
    checkCompact(Decimal(17L, 2, 1), true)
    checkCompact(Decimal(170L, 4, 2), true)
    checkCompact(Decimal(17L, 24, 1), true)
    checkCompact(Decimal(1e16.toLong), true)
    checkCompact(Decimal(1e17.toLong), true)
    checkCompact(Decimal(1e18.toLong - 1), true)
    checkCompact(Decimal(- 1e18.toLong + 1), true)
    checkCompact(Decimal(1e18.toLong - 1, 30, 10), true)
    checkCompact(Decimal(- 1e18.toLong + 1, 30, 10), true)
    checkCompact(Decimal(1e18.toLong), false)
    checkCompact(Decimal(-1e18.toLong), false)
    checkCompact(Decimal(1e18.toLong, 30, 10), false)
    checkCompact(Decimal(-1e18.toLong, 30, 10), false)
    checkCompact(Decimal(Long.MaxValue), false)
    checkCompact(Decimal(Long.MinValue), false)
  }

  test("hash code") {
    assert(Decimal(123).hashCode() === (123).##)
    assert(Decimal(-123).hashCode() === (-123).##)
    assert(Decimal(Int.MaxValue).hashCode() === Int.MaxValue.##)
    assert(Decimal(Long.MaxValue).hashCode() === Long.MaxValue.##)
    assert(Decimal(BigDecimal(123)).hashCode() === (123).##)

    val reallyBig = BigDecimal("123182312312313232112312312123.1231231231")
    assert(Decimal(reallyBig).hashCode() === reallyBig.hashCode)
  }

  test("equals") {
    // The decimals on the left are stored compactly, while the ones on the right aren't
    checkCompact(Decimal(123), true)
    checkCompact(Decimal(BigDecimal(123)), false)
    checkCompact(Decimal("123"), false)
    assert(Decimal(123) === Decimal(BigDecimal(123)))
    assert(Decimal(123) === Decimal(BigDecimal("123.00")))
    assert(Decimal(-123) === Decimal(BigDecimal(-123)))
    assert(Decimal(-123) === Decimal(BigDecimal("-123.00")))
  }

  test("SPARK-62352: compare and equals across compact and expanded decimals") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      val operands = Seq("0", "0.00", "1.5", "1.50", "-1.5", "-15", "100.0", "1E+2", "-1E+2",
        "999999999999999998", "999999999999999999", "-999999999999999999",
        "99999999999999999.9").flatMap { s =>
        val value = new java.math.BigDecimal(s)
        val compact = Decimal(value.unscaledValue.longValueExact, 38, value.scale)
        val expanded = Decimal(value, 38, value.scale)
        checkCompact(compact, true)
        checkCompact(expanded, false)
        Seq(value -> compact, value -> expanded)
      }
      for ((x, a) <- operands; (y, b) <- operands) {
        val expected = x.compareTo(y)
        val clue = s"${a.toDebugString} and ${b.toDebugString}"
        assert(math.signum(a.compare(b)) === expected, clue)
        assert((a == b) === (expected == 0), clue)
      }
    }
  }

  test("isZero") {
    assert(Decimal(0).isZero)
    assert(Decimal(0, 4, 2).isZero)
    assert(Decimal("0").isZero)
    assert(Decimal("0.000").isZero)
    assert(!Decimal(1).isZero)
    assert(!Decimal(1, 4, 2).isZero)
    assert(!Decimal("1").isZero)
    assert(!Decimal("0.001").isZero)
  }

  test("arithmetic") {
    assert(Decimal(100) + Decimal(-100) === Decimal(0))
    assert(Decimal(100) + Decimal(-100) === Decimal(0))
    assert(Decimal(100) * Decimal(-100) === Decimal(-10000))
    assert(Decimal(1e13) * Decimal(1e13) === Decimal(1e26))
    assert(Decimal(100) / Decimal(-100) === Decimal(-1))
    assert(Decimal(100) / Decimal(0) === null)
    assert(Decimal(100) % Decimal(-100) === Decimal(0))
    assert(Decimal(100) % Decimal(3) === Decimal(1))
    assert(Decimal(-100) % Decimal(3) === Decimal(-1))
    assert(Decimal(100) % Decimal(0) === null)
  }

  Seq(
    ("10000000000000000000000000000000000000", "0.0007", "0.0005"),
    ("99999999999999999999999999999999999999", "0.0007", "0.0004"),
    ("99999999999999999999999999999999999999", "7E-38", "2E-38"),
    ("99999999999999999999999999999999999999", "1E-38", "0")
  ).foreach { case (dividend, divisor, expected) =>
    test(s"decimal remainder with a large integral quotient: $dividend % $divisor") {
      val left = Decimal(dividend)
      val right = Decimal(divisor)
      val remainder = Decimal(expected)
      assert(left % right == remainder)
      assert(left % -right == remainder)
      assert(-left % right == -remainder)
      assert(-left % -right == -remainder)
      assert((left % right).scale == remainder.scale)
      assert(left % Decimal(0) == null)
    }
  }

  Seq(
    (38, "99999999999999999999999999999999999999", "7", "1", 38),
    (39, "99999999999999999999999999999999999999", "0.7", "0.3", 39),
    (40, "99999999999999999999999999999999999999", "0.07", "0.02", 40),
    (40, "10000000000000000000000000000000000000", "0.07", "0.06", 39)
  ).foreach { case (bound, dividend, divisor, expected, quotientDigits) =>
    test(s"decimal remainder with quotient bound $bound and $quotientDigits actual digits") {
      val left = Decimal(dividend)
      val right = Decimal(divisor)
      val quotient = left.toJavaBigDecimal.divideToIntegralValue(right.toJavaBigDecimal)
      assert(quotient.toBigInteger.toString.length == quotientDigits)
      for (leftSign <- Seq(1, -1); rightSign <- Seq(1, -1)) {
        val signedLeft = if (leftSign < 0) -left else left
        val signedRight = if (rightSign < 0) -right else right
        val remainder = if (leftSign < 0) -Decimal(expected) else Decimal(expected)
        assert((signedLeft % signedRight).toJavaBigDecimal == remainder.toJavaBigDecimal)
      }
    }
  }

  test("decimal remainder preserves zero quotients, trailing zeros and compact operands") {
    Seq(
      (Decimal("0.00"), Decimal("0.7"), Decimal("0.00")),
      (Decimal("1.00"), Decimal("7.0"), Decimal("1.00")),
      (Decimal(120000L, 6, 2), Decimal(70L, 2, 1), Decimal("3.00")),
      // The 39-digit context represents this 40-digit quotient because it has trailing zeros.
      (Decimal("10000000000000000000000000000000000000"), Decimal("0.01"), Decimal("0"))
    ).foreach { case (left, right, expected) =>
      assert((left % right).toJavaBigDecimal == expected.toJavaBigDecimal)
      assert((-left % right).toJavaBigDecimal == (-expected).toJavaBigDecimal)
      assert((left % -right).toJavaBigDecimal == expected.toJavaBigDecimal)
      assert(left % Decimal(0) == null)
    }
  }

  test("decimal remainder preserves negative and extreme scales") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      Seq(
        (Decimal("123E+4"), Decimal("7E+2"), Decimal("1E+2")),
        (Decimal("9E+39"), Decimal("7"), Decimal("5")),
        (Decimal(3L, 1, Int.MinValue), Decimal(2L, 1, Int.MinValue),
          Decimal(1L, 1, Int.MinValue)),
        (Decimal(3L, 1, Int.MaxValue), Decimal(2L, 1, Int.MaxValue),
          Decimal(1L, 1, Int.MaxValue)),
        (Decimal(3L, 1, Int.MinValue), Decimal(2L, 1, Int.MinValue + 1),
          Decimal(0L, 1, Int.MinValue + 1)),
        (Decimal(3L, 1, Int.MaxValue), Decimal(2L, 1, Int.MaxValue - 1),
          Decimal(3L, 1, Int.MaxValue)),
        // These scale differences exceed Int's range, but their remainders are representable.
        (Decimal(0L, 1, Int.MinValue), Decimal(2L, 1, Int.MaxValue), Decimal(0L, 1, -1)),
        (Decimal(0L, 1, Int.MaxValue), Decimal(2L, 1, Int.MinValue),
          Decimal(0L, 1, Int.MaxValue)),
        (Decimal(1L, 1, Int.MaxValue), Decimal(2L, 1, Int.MinValue),
          Decimal(1L, 1, Int.MaxValue))
      ).foreach { case (left, right, expected) =>
        assert((left % right).toJavaBigDecimal == expected.toJavaBigDecimal)
        assert((-left % right).toJavaBigDecimal == (-expected).toJavaBigDecimal)
        assert((left % -right).toJavaBigDecimal == expected.toJavaBigDecimal)
      }
    }
  }

  test("decimal remainder preserves huge trailing-zero quotients at extreme negative scales") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      for {
        scale <- Seq(Int.MinValue, Int.MinValue + 1, Int.MinValue + 2)
        leftSign <- Seq(1L, -1L)
        rightSign <- Seq(1L, -1L)
      } {
        val left = Decimal(leftSign, 1, scale)
        val right = Decimal(rightSign)
        val result = left % right
        assert(result.isZero)
        assert(result.scale == scale)
      }
    }
  }

  test("decimal remainder retries beyond SQL precision bounds") {
    val left = Decimal(1L)
    val right = Decimal("3E-100")
    val expected = Decimal("1E-100")
    // Direct Decimal values can have scale gaps beyond SQL's maximum decimal precision.
    for (leftSign <- Seq(1, -1); rightSign <- Seq(1, -1)) {
      val signedLeft = if (leftSign < 0) -left else left
      val signedRight = if (rightSign < 0) -right else right
      val remainder = if (leftSign < 0) -expected else expected
      assert((signedLeft % signedRight).toJavaBigDecimal == remainder.toJavaBigDecimal)
    }
  }

  test("decimal remainder retries legacy negative scales") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      for (scale <- Seq(-75, -76, -100)) {
        val dividend = Decimal(1L, 1, scale)
        assert(dividend % Decimal(3L) == Decimal(1L))
        assert(-dividend % Decimal(3L) == Decimal(-1L))
        assert(dividend % Decimal(-3L) == Decimal(1L))
        assert(-dividend % Decimal(-3L) == Decimal(-1L))
      }
    }
  }

  test("longVal arithmetic") {
    assert(Decimal(10, 2, 0) + Decimal(10, 2, 0) === Decimal(20, 3, 0))
    assert(Decimal(10, 2, 0) + Decimal(90, 2, 0) === Decimal(100, 3, 0))
    assert(Decimal(10, 2, 0) - Decimal(-10, 2, 0) === Decimal(20, 3, 0))
    assert(Decimal(10, 2, 0) - Decimal(-90, 2, 0) === Decimal(100, 3, 0))
  }

  test("compact long multiply fast path matches the BigDecimal path") {
    // `Decimal(bigDecimal)` is always expanded (decimalVal != null), so `*` on the expanded
    // copies takes the BigDecimal reference path, while `*` on the compact operands takes the
    // long fast path; both must agree on value, scale AND precision. These inputs take the
    // BigDecimal path: an operand that is not long-backed, an exact product of more than 18
    // digits, and a result scale below 0 or above 18.
    def expanded(d: Decimal): Decimal = Decimal(d.toJavaBigDecimal)
    def isLongBacked(d: Decimal): Boolean = d.toDebugString.startsWith("Decimal(compact")
    def checkMul(a: Decimal, b: Decimal, refA: Decimal, refB: Decimal): Unit = {
      val ref = refA * refB
      val fast = a * b
      assert(
        fast.toJavaBigDecimal.compareTo(ref.toJavaBigDecimal) === 0 && fast.scale === ref.scale &&
          fast.precision === ref.precision,
        s"$a * $b -> fast=${fast.toJavaBigDecimal} (precision ${fast.precision}, " +
          s"scale ${fast.scale}), ref=${ref.toJavaBigDecimal} (precision ${ref.precision}, " +
          s"scale ${ref.scale})")
    }

    val unscaleds = Seq(0L, 1L, -1L, 7L, -7L, 12345L, -98765L, 999999999L, -999999999L,
      1000000000L, 123456789012345L, 999999999999999999L, -999999999999999999L)
    val scales = Seq(0, 1, 2, 5, 9, 18)
    val maxLong = BigInt(10).pow(Decimal.MAX_LONG_DIGITS)
    for (ua <- unscaleds; sa <- scales; ub <- unscaleds; sb <- scales) {
      val a = Decimal(ua, DecimalType.MAX_PRECISION, sa)
      val b = Decimal(ub, DecimalType.MAX_PRECISION, sb)
      checkMul(a, b, expanded(a), expanded(b))
      // The product is long-backed exactly when it fits in 18 digits at a scale of at most 18.
      val fits = (BigInt(ua) * BigInt(ub)).abs < maxLong && sa + sb <= Decimal.MAX_LONG_DIGITS
      assert(isLongBacked(a * b) === fits, s"$a * $b")
    }
    assert(isLongBacked(Decimal(5L, 38, 9) * Decimal(7L, 38, 9)))
    assert(!isLongBacked(Decimal(5L, 38, 9) * Decimal(7L, 38, 10)))

    // One operand is not long-backed.
    checkMul(Decimal(3L), Decimal(BigDecimal(2)), expanded(Decimal(3L)), Decimal(BigDecimal(2)))
    checkMul(Decimal(BigDecimal(2)), Decimal(3L), Decimal(BigDecimal(2)), expanded(Decimal(3L)))
    assert((Decimal(3L) * Decimal(BigDecimal(2))).toJavaBigDecimal.intValueExact() === 6)

    // The product overflows a long, and its low 64 bits are 0.
    assert((Decimal(4294967296L) * Decimal(4294967296L)).toJavaBigDecimal ===
      new java.math.BigDecimal("18446744073709551616"))

    // The product is exactly -10^18, one past the long-backed range.
    for (sa <- 0 to 9; sb <- 0 to 9) {
      val a = Decimal(-1000000000L, DecimalType.MAX_PRECISION, sa)
      val b = Decimal(1000000000L, DecimalType.MAX_PRECISION, sb)
      checkMul(a, b, expanded(a), expanded(b))
      assert((a * b).toJavaBigDecimal.unscaledValue() === (-maxLong).bigInteger)
    }

    // The sum of the scales does not fit in an Int.
    val huge = Decimal(5L, 1, 1200000000)
    intercept[ArithmeticException](huge * huge)

    // The precision is that of the product, so it does not grow with every multiplication.
    assert((Decimal(2L) * Decimal(3L)).precision === 1)
    assert((Decimal(2L) * Decimal(3L) * Decimal(3L) * Decimal(3L)).precision === 2)

    val allowNegativeScale = SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true"
    val negativeScales = Seq(-20, -3, -1, 0, 2)
    val small = Seq(0L, 5L, -15L, 12345L)
    withSQLConf(allowNegativeScale) {
      for (ua <- small; sa <- negativeScales; ub <- small; sb <- negativeScales) {
        val a = Decimal(ua, DecimalType.MAX_PRECISION, sa)
        val b = Decimal(ub, DecimalType.MAX_PRECISION, sb)
        checkMul(a, b, expanded(a), expanded(b))
      }
      // The sum of the scales does not fit in an Int.
      val tiny = Decimal(5L, 1, -1200000000)
      intercept[ArithmeticException](tiny * tiny)
    }

    // Operands with a negative scale, multiplied with negative scales disallowed.
    val operands = withSQLConf(allowNegativeScale) {
      for (ua <- small; sa <- negativeScales; ub <- small; sb <- negativeScales) yield {
        val a = Decimal(ua, DecimalType.MAX_PRECISION, sa)
        val b = Decimal(ub, DecimalType.MAX_PRECISION, sb)
        (a, b, expanded(a), expanded(b))
      }
    }
    operands.foreach { case (a, b, refA, refB) => checkMul(a, b, refA, refB) }
    val product = withSQLConf(allowNegativeScale) {
      (Decimal(15L, 2, -1), Decimal(1L, 1, -2))
    }
    assert((product._1 * product._2).toJavaBigDecimal === new java.math.BigDecimal("15000"))
    assert((product._1 * product._2).scale === 0)
  }

  test("SPARK-59802: integral conversions of a long-backed decimal with a scale above 18") {
    def isLongBacked(d: Decimal): Boolean = d.toDebugString.startsWith("Decimal(compact")
    def checkZero(d: Decimal): Unit = {
      assert(d.toLong === 0L, d.toDebugString)
      assert(d.toInt === 0, d.toDebugString)
      assert(d.toShort === 0, d.toDebugString)
      assert(d.toByte === 0, d.toDebugString)
      assert(d.roundToLong() === 0L, d.toDebugString)
      assert(d.roundToInt() === 0, d.toDebugString)
      assert(d.toJavaBigInteger === java.math.BigInteger.ZERO, d.toDebugString)
      assert(d.toScalaBigInt === BigInt(0), d.toDebugString)
    }

    // Products whose scales sum above 18.
    checkZero(Decimal(1000L, 10, 10) * Decimal(1000L, 10, 10))
    checkZero(Decimal(0L, 10, 10) * Decimal(0L, 10, 10))
    checkZero(Decimal(5L, 9, 9) * Decimal(7L, 10, 10))

    // Long-backed products whose scale is raised above 18 afterwards.
    Seq(Decimal(1L, 7, 2) * Decimal(1L, 7, 2), Decimal(0L, 7, 2) * Decimal(100L, 7, 2)).foreach {
      p =>
        assert(isLongBacked(p))
        assert(p.changePrecision(38, 20))
        assert(isLongBacked(p))
        checkZero(p)
    }

    // The same without a multiplication.
    val d = Decimal(5L, 10, 2)
    assert(d.changePrecision(38, 19))
    assert(isLongBacked(d))
    checkZero(d)

    // A product at the largest scale is not long-backed, so adding to it does not overflow the
    // precision.
    val p = Decimal(0L, 1, Int.MaxValue - 1) * Decimal(0L, 1, 1)
    val sum = p + p
    assert(sum.isZero && sum.scale === Int.MaxValue)
  }

  test("quot") {
    assert(Decimal(100).quot(Decimal(100)) === Decimal(BigDecimal("1")))
    assert(Decimal(100).quot(Decimal(33)) === Decimal(BigDecimal("3")))
    assert(Decimal(100).quot(Decimal(-100)) === Decimal(BigDecimal("-1")))
    assert(Decimal(100).quot(Decimal(-33)) === Decimal(BigDecimal("-3")))
  }

  test("SPARK-61050: % and quot with negative scales") {
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      // `MATH_CONTEXT` holds this exact quotient, so no context of 10^9 digits is used.
      val big = Decimal(BigDecimal("1E+999999999"))
      assert(big % Decimal(1) === Decimal(0))
      assert(big.quot(Decimal(1)) === big)
      // The integral part of the quotient would need more digits than an Int can count.
      intercept[ArithmeticException] {
        Decimal(BigDecimal("1E+2147483636")) % Decimal(BigDecimal("3E-38"))
      }
    }
  }

  test("SPARK-57937: div with target scale") {
    // `div(that, scale)` must return the same result as `/` (which divides at
    // `DecimalType.MAX_SCALE + 1` with ROUND_DOWN) followed by rounding to the same scale.
    def checkDiv(a: Decimal, b: Decimal, scale: Int): Unit = {
      val expected = (a / b).toPrecision(DecimalType.MAX_PRECISION, scale)
      val actual = a.div(b, scale)
      assert(actual.toJavaBigDecimal.compareTo(expected.toJavaBigDecimal) === 0,
        s"$a.div($b, $scale)")
    }
    assert(Decimal(100).div(Decimal(0), 10) === null)
    // Half-way cases, both signs.
    checkDiv(Decimal("1.00"), Decimal("8.00"), 2)
    checkDiv(Decimal("-1.00"), Decimal("8.00"), 2)
    checkDiv(Decimal("1.05"), Decimal("-2.00"), 3)
    // Non-terminating expansions.
    checkDiv(Decimal("1.00"), Decimal("3.00"), 10)
    checkDiv(Decimal("-2.00"), Decimal("7.00"), 38)
    val rnd = new scala.util.Random(42)
    for (_ <- 1 to 1000) {
      // decimal(7, 2) operands, rounded to the scale of the decimal(17, 10) result type.
      val a = Decimal(rnd.nextInt(19999999) - 9999999, 7, 2)
      val b = Decimal(rnd.nextInt(9999998) + 1, 7, 2)
      checkDiv(a, b, 10)
      checkDiv(a, -b, 10)
    }
  }

  test("negate & abs") {
    assert(-Decimal(100) === Decimal(BigDecimal("-100")))
    assert(-Decimal(-100) === Decimal(BigDecimal("100")))
    assert(Decimal(100).abs === Decimal(BigDecimal("100")))
    assert(Decimal(-100).abs === Decimal(BigDecimal("100")))
  }

  test("SPARK-45438: negate and abs keep every digit of a 38-digit value") {
    Seq(
      "12345678901234567890123456789012345.67",
      "-12345678901234567890123456789012345.67",
      "99999999999999999999999999999999999999",
      "-99999999999999999999999999999999999999",
      "-89999999999999999999999999999999999999",
      "1234567890123456789012345678901234567.8").foreach { s =>
      // A java.math.BigDecimal, not Decimal(String): the latter carries a 38-digit context,
      // which would hide the rounding of the default 34-digit one.
      val value = new java.math.BigDecimal(s)
      val d = Decimal(value, 38, value.scale)
      val negated = -d
      assert(negated.toJavaBigDecimal === value.negate(), s)
      assert(d.abs.toJavaBigDecimal === value.abs(), s)
      assert(negated.precision === 38 && negated.scale === value.scale, s)
    }
  }

  test("floor & ceil") {
    assert(Decimal("10.03").floor === Decimal(BigDecimal("10")))
    assert(Decimal("10.03").ceil === Decimal(BigDecimal("11")))
    assert(Decimal("-10.03").floor === Decimal(BigDecimal("-11")))
    assert(Decimal("-10.03").ceil === Decimal(BigDecimal("-10")))
  }

  // regression test for SPARK-8359
  test("accurate precision after multiplication") {
    val decimal = (Decimal(Long.MaxValue, 38, 0) * Decimal(Long.MaxValue, 38, 0)).toJavaBigDecimal
    assert(decimal.unscaledValue.toString === "85070591730234615847396907784232501249")
  }

  // regression test for SPARK-8677
  test("fix non-terminating decimal expansion problem") {
    val decimal = Decimal(1.0, 10, 3) / Decimal(3.0, 10, 3)
    // The difference between decimal should not be more than 0.001.
    assert(decimal.toDouble - 0.333 < 0.001)
  }

  // regression test for SPARK-8800
  test("fix loss of precision/scale when doing division operation") {
    val a = Decimal(2) / Decimal(3)
    assert(a.toDouble < 1.0 && a.toDouble > 0.6)
    val b = Decimal(1) / Decimal(8)
    assert(b.toDouble === 0.125)
  }

  test("set/setOrNull") {
    assert(new Decimal().set(10L, 10, 0).toUnscaledLong === 10L)
    assert(new Decimal().set(100L, 10, 0).toUnscaledLong === 100L)
    assert(Decimal(Long.MaxValue, 100, 0).toUnscaledLong === Long.MaxValue)
  }

  test("changePrecision/toPrecision on compact decimal should respect rounding mode") {
    allSupportedRoundModes.foreach { mode =>
      Seq("0.4", "0.5", "0.6", "1.0", "1.1", "1.6", "2.5", "5.5").foreach { n =>
        Seq("", "-").foreach { sign =>
          val bd = BigDecimal(sign + n)
          val unscaled = (bd * 10).toLongExact
          val d = Decimal(unscaled, 8, 1)
          assert(d.changePrecision(10, 0, mode))
          assert(d.toString === bd.setScale(0, mode).toString(), s"num: $sign$n, mode: $mode")

          val copy = d.toPrecision(10, 0, mode)
          assert(copy !== null)
          assert(d.ne(copy))
          assert(d === copy)
          assert(copy.toString === bd.setScale(0, mode).toString(), s"num: $sign$n, mode: $mode")
        }
      }
    }
  }

  test("Not supported rounding mode: HALF_DOWN") {
    val d = Decimal(10000L, 100, 80)
    checkError(
      exception = intercept[SparkException] {
        d.toPrecision(5, 50, BigDecimal.RoundingMode.HALF_DOWN)
      },
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> "Not supported rounding mode: HALF_DOWN.")
    )
  }

  test("SPARK-20341: support BigInt's value does not fit in long value range") {
    val bigInt = scala.math.BigInt("9223372036854775808")
    val decimal = Decimal.apply(bigInt)
    assert(decimal.toJavaBigDecimal.unscaledValue.toString === "9223372036854775808")
  }

  test("SPARK-26038: toScalaBigInt/toJavaBigInteger") {
    // not fitting long
    val decimal = Decimal("1234568790123456789012348790.1234879012345678901234568790")
    assert(decimal.toScalaBigInt == scala.math.BigInt("1234568790123456789012348790"))
    assert(decimal.toJavaBigInteger == new java.math.BigInteger("1234568790123456789012348790"))
    // fitting long
    val decimalLong = Decimal(123456789123456789L, 18, 9)
    assert(decimalLong.toScalaBigInt == scala.math.BigInt("123456789"))
    assert(decimalLong.toJavaBigInteger == new java.math.BigInteger("123456789"))
  }

  test("UTF8String to Decimal") {
    def checkFromString(string: String): Unit = {
      assert(Decimal.fromString(UTF8String.fromString(string)) === Decimal(string))
      assert(Decimal.fromStringANSI(UTF8String.fromString(string)) === Decimal(string))
    }

    def checkOutOfRangeFromString(string: String): Unit = {
      assert(Decimal.fromString(UTF8String.fromString(string)) === null)
      checkError(
        exception = intercept[SparkArithmeticException](
          Decimal.fromStringANSI(UTF8String.fromString(string))),
        condition = "NUMERIC_OUT_OF_SUPPORTED_RANGE",
        parameters = Map("value" -> string))
    }

    checkFromString("12345678901234567890123456789012345678")
    checkOutOfRangeFromString("123456789012345678901234567890123456789")

    checkFromString("0.00000000000000000000000000000000000001")
    checkFromString("0.000000000000000000000000000000000000000000000001")

    checkFromString("6E-640")

    checkFromString("6E+37")
    checkOutOfRangeFromString("6E+38")
    checkOutOfRangeFromString("6.0790316E+25569151")

    assert(Decimal.fromString(UTF8String.fromString("str")) === null)
    checkError(
      exception = intercept[SparkNumberFormatException](
        Decimal.fromStringANSI(UTF8String.fromString("str"))),
      condition = "CAST_INVALID_INPUT",
      parameters = Map(
        "expression" -> "'str'",
        "sourceType" -> "\"STRING\"",
        "targetType" -> "\"DECIMAL(10,0)\"",
        "ansiConfig" -> "\"spark.sql.ansi.enabled\""))
  }

  test("SPARK-35841: Casting string to decimal type doesn't work " +
    "if the sum of the digits is greater than 38") {
    val values = Array(
      "28.9259999999999983799625624669715762138",
      "28.925999999999998379962562466971576213",
      "2.9259999999999983799625624669715762138"
    )
    for (string <- values) {
      assert(Decimal.fromString(UTF8String.fromString(string)) === Decimal(string))
      assert(Decimal.fromStringANSI(UTF8String.fromString(string)) === Decimal(string))
    }
  }

  test("SPARK-37451: Performance improvement regressed String to Decimal cast") {
    val values = Array("7.836725755512218E38")
    for (string <- values) {
      assert(Decimal.fromString(UTF8String.fromString(string)) === null)
      checkError(
        exception = intercept[SparkArithmeticException](
          Decimal.fromStringANSI(UTF8String.fromString(string))),
        condition = "NUMERIC_OUT_OF_SUPPORTED_RANGE",
        parameters = Map("value" -> string))
    }

    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      for (string <- values) {
        assert(Decimal.fromString(UTF8String.fromString(string)) === Decimal(string))
        assert(Decimal.fromStringANSI(UTF8String.fromString(string)) === Decimal(string))
      }
    }
  }

  test("SPARK-60118: UTF8String to Decimal with exponent near Int.MaxValue") {
    // The number of integral digits (precision - scale) of these values overflows Int.
    Seq("1e2147483647", "-1E+2147483647", "12e2147483647",
      "1.5e2147483647").foreach { string =>
      assert(Decimal.fromString(UTF8String.fromString(string)) === null)
      checkError(
        exception = intercept[SparkArithmeticException](
          Decimal.fromStringANSI(UTF8String.fromString(string))),
        condition = "NUMERIC_OUT_OF_SUPPORTED_RANGE",
        parameters = Map("value" -> string))
    }
    // Zero fits any decimal type whatever its exponent. "0e38" is the smallest exponent that
    // used to be rejected, and "0e37" used to get precision 38.
    Seq("0e37", "0e38", "0e39", "-0E+100", "0e2147483647").foreach { string =>
      Seq(Decimal.fromString(UTF8String.fromString(string)),
        Decimal.fromStringANSI(UTF8String.fromString(string))).foreach { d =>
        assert(d === Decimal(0))
        assert(d.precision === 1)
        assert(d.scale === 0)
      }
    }
    Seq(Decimal.fromString(UTF8String.fromString("0.00")),
      Decimal.fromStringANSI(UTF8String.fromString("0.00"))).foreach { d =>
      assert(d.precision === 2)
      assert(d.scale === 2)
    }
    // With negative scales allowed, zero keeps its negative scale.
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      Seq(Decimal.fromString(UTF8String.fromString("0e39")),
        Decimal.fromStringANSI(UTF8String.fromString("0e39"))).foreach { d =>
        assert(d === Decimal(0))
        assert(d.precision === 1)
        assert(d.scale === -39)
      }
    }
  }

  // 18 is a max number of digits in Decimal's compact long
  test("SPARK-41554: decrease/increase scale by 18 and more on compact decimal") {
    val unscaledNums = Seq(
      0L, 1L, 10L, 51L, 123L, 523L,
      // 18 digits
      912345678901234567L,
      112345678901234567L,
      512345678901234567L
    )
    val precision = 38
    // generate some (from, to) scale pairs, e.g. (38, 18), (-20, -2), etc
    val scalePairs = for {
      scale <- Seq(38, 20, 19, 18)
      delta <- Seq(38, 20, 19, 18)
      a = scale
      b = scale - delta
    } yield {
      Seq((a, b), (-a, -b), (b, a), (-b, -a))
    }

    for {
      unscaled <- unscaledNums
      mode <- allSupportedRoundModes
      (scaleFrom, scaleTo) <- scalePairs.flatten
      sign <- Seq(1L, -1L)
    } {
      val unscaledWithSign = unscaled * sign
      if (scaleFrom < 0 || scaleTo < 0) {
        withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
          checkScaleChange(unscaledWithSign, scaleFrom, scaleTo, mode)
        }
      } else {
        checkScaleChange(unscaledWithSign, scaleFrom, scaleTo, mode)
      }
    }

    def checkScaleChange(unscaled: Long, scaleFrom: Int, scaleTo: Int,
                         roundMode: BigDecimal.RoundingMode.Value): Unit = {
      val decimal = Decimal(unscaled, precision, scaleFrom)
      checkCompact(decimal, true)
      decimal.changePrecision(precision, scaleTo, roundMode)
      val bd = BigDecimal(unscaled, scaleFrom).setScale(scaleTo, roundMode)
      assert(decimal.toBigDecimal === bd,
        s"unscaled: $unscaled, scaleFrom: $scaleFrom, scaleTo: $scaleTo, mode: $roundMode")
    }
  }

  test("SPARK-60119: changePrecision with a source scale far from the target scale") {
    // A value below 0.01 ulp of the target scale rounds to 0 or +/-1 ulp depending only on its
    // sign and the rounding mode, so it must round like a small value of the same sign.
    Seq("1e-2147483647", "-1e-2147483647", "9.99e-100000000", "-1e-100000000",
      "0e-2147483647").foreach { str =>
      val bd = new java.math.BigDecimal(str)
      allSupportedRoundModes.foreach { mode =>
        val expected = BigDecimal(bd.signum, 50).setScale(2, mode)
        val d = Decimal(bd)
        assert(d.changePrecision(10, 2, mode), s"$str, $mode")
        assert(d.toString === expected.toString, s"$str, $mode")
      }
    }

    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      Seq("1e2147483647", "-1e2147483646", "12e2147483647", "1e100000000").foreach { str =>
        allSupportedRoundModes.foreach { mode =>
          val d = Decimal(new java.math.BigDecimal(str))
          assert(d.toPrecision(10, 2, mode) === null, s"$str, $mode")
        }
      }
      val zero = Decimal(new java.math.BigDecimal("0e2147483647"))
      assert(zero.changePrecision(10, 2))
      assert(zero.toString === "0.00")

      // A compact (long) input takes the Long branch first, where the scale change can exceed
      // the Int range. These switch to the BigDecimal branch, so check their results directly.
      Seq(
        (1L, 1, -40, 10, 2, null),
        (0L, 1, -2147483647, 10, 2, "0.00"),
        (1L, 1, Int.MinValue, 38, 20, null)).foreach { case (unscaled, p, s, toP, toS, expected) =>
        allSupportedRoundModes.foreach { mode =>
          val compact = Decimal.createUnsafe(unscaled, p, s)
          checkCompact(compact, true)
          assert(Option(compact.toPrecision(toP, toS, mode)).map(_.toString).orNull === expected,
            s"$unscaled, ($p, $s) -> ($toP, $toS), $mode")
        }
      }
      // These stay in the Long branch, so compare with the same value in BigDecimal form.
      Seq(100L, -100L).foreach { unscaled =>
        allSupportedRoundModes.foreach { mode =>
          val compact = Decimal.createUnsafe(unscaled, 3, 2)
          checkCompact(compact, true)
          val expanded = Decimal(java.math.BigDecimal.valueOf(unscaled, 2))
          checkCompact(expanded, false)
          assert(
            Option(compact.toPrecision(1, -2147483647, mode)).map(_.toString) ===
              Option(expanded.toPrecision(1, -2147483647, mode)).map(_.toString),
            s"$unscaled, $mode")
        }
      }
    }

    // Values around the bounds of the shortcuts must round as BigDecimal.setScale does.
    Seq(false, true).foreach { allowNegativeScale =>
      withSQLConf(
        SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> allowNegativeScale.toString) {
        val targets =
          Seq((10, 2), (3, 3), (5, 0)) ++ (if (allowNegativeScale) Seq((5, -3)) else Nil)
        for {
          // The long mantissas make the scale change large enough to take the shortcuts.
          mantissa <- Seq("1", "4.9", "5", "5.1", "9.99", "9.995",
            "1." + "0" * 79 + "1", "4." + "9" * 80, "5." + "0" * 80, "5." + "0" * 79 + "1",
            "9." + "9" * 80)
          exponent <- -8 to 12
          sign <- Seq("", "-")
          mode <- allSupportedRoundModes
          (precision, scale) <- targets
        } {
          val bd = new java.math.BigDecimal(s"$sign${mantissa}e$exponent")
          val rounded = BigDecimal(bd).setScale(scale, mode)
          val expected = if (rounded.precision > precision) null else rounded.toString
          val d = Decimal(bd).toPrecision(precision, scale, mode)
          assert(Option(d).map(_.toString).orNull === expected,
            s"$bd, $mode, ($precision, $scale)")
        }
      }
    }
  }

  test("SPARK-60843: roundToInt/Short/Byte truncate exactly for decimals not backed by a long") {
    // Each value is so close to the next integer that it rounds up to it as a Double. The old
    // Double path returned that next integer for any such value, near a bound or not, and for
    // values that truncate to the type's max/min the rounded value also overflowed.
    val inRange = Seq(
      ("2147483647.99999999", 20, 8, (d: Decimal) => d.roundToInt().toLong, Int.MaxValue.toLong),
      ("-2147483648.99999999", 20, 8, (d: Decimal) => d.roundToInt().toLong, Int.MinValue.toLong),
      ("32767.9999999999999", 20, 13, (d: Decimal) => d.roundToShort().toLong,
        Short.MaxValue.toLong),
      ("-32768.9999999999999", 20, 13, (d: Decimal) => d.roundToShort().toLong,
        Short.MinValue.toLong),
      ("127.999999999999999", 20, 15, (d: Decimal) => d.roundToByte().toLong,
        Byte.MaxValue.toLong),
      ("-128.999999999999999", 20, 15, (d: Decimal) => d.roundToByte().toLong,
        Byte.MinValue.toLong),
      ("2147483646.99999999", 20, 8, (d: Decimal) => d.roundToInt().toLong, 2147483646L),
      ("-2147483647.99999999", 20, 8, (d: Decimal) => d.roundToInt().toLong, -2147483647L),
      ("32766.9999999999999", 20, 13, (d: Decimal) => d.roundToShort().toLong, 32766L),
      ("126.999999999999999", 20, 15, (d: Decimal) => d.roundToByte().toLong, 126L),
      ("0.999999999999999999", 20, 18, (d: Decimal) => d.roundToInt().toLong, 0L),
      ("-0.999999999999999999", 20, 18, (d: Decimal) => d.roundToInt().toLong, 0L),
      ("100000000.999999999", 20, 9, (d: Decimal) => d.roundToInt().toLong, 100000000L),
      ("12345.9999999999999", 20, 13, (d: Decimal) => d.roundToShort().toLong, 12345L),
      ("99.9999999999999999", 20, 16, (d: Decimal) => d.roundToByte().toLong, 99L))
    inRange.foreach { case (str, precision, scale, round, expected) =>
      val expanded = Decimal(BigDecimal(str), precision, scale)
      checkCompact(expanded, false)
      assert(round(expanded) === expected, str)
      // The same value held as an unscaled long must give the same answer.
      val compact = Decimal(BigDecimal(str).underlying.unscaledValue.longValueExact,
        precision, scale)
      checkCompact(compact, true)
      assert(round(compact) === expected, str)
    }

    val outOfRange = Seq(
      ("2147483648.00000001", "INT", (d: Decimal) => d.roundToInt()),
      ("-2147483649.00000001", "INT", (d: Decimal) => d.roundToInt()),
      ("32768.00000001", "SMALLINT", (d: Decimal) => d.roundToShort()),
      ("-32769.00000001", "SMALLINT", (d: Decimal) => d.roundToShort()),
      ("128.00000001", "TINYINT", (d: Decimal) => d.roundToByte()),
      ("-129.00000001", "TINYINT", (d: Decimal) => d.roundToByte()),
      ("99999999999999999999999999999.99999999", "INT", (d: Decimal) => d.roundToInt()))
    outOfRange.foreach { case (str, targetType, round) =>
      val expanded = Decimal(BigDecimal(str), 38, 8)
      checkCompact(expanded, false)
      checkError(
        exception = intercept[SparkArithmeticException](round(expanded)),
        condition = "CAST_OVERFLOW",
        parameters = Map(
          "value" -> s"${str}BD",
          "sourceType" -> "\"DECIMAL(38,8)\"",
          "targetType" -> s"\"${targetType}\"",
          "ansiConfig" -> "\"spark.sql.ansi.enabled\""))
    }
  }

  test("SPARK-60843: roundTo* bound the integral digits before expanding a decimal") {
    val roundings = Seq(
      ("TINYINT", (d: Decimal) => d.roundToByte().toLong),
      ("SMALLINT", (d: Decimal) => d.roundToShort().toLong),
      ("INT", (d: Decimal) => d.roundToInt().toLong),
      ("BIGINT", (d: Decimal) => d.roundToLong()))
    withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
      // 1 - (-2147483647) integral digits overflows Int.
      Seq(
        ("1E+2147483647", "DECIMAL(1,-2147483647)"),
        ("-1E+2147483647", "DECIMAL(1,-2147483647)")).foreach { case (str, sourceType) =>
        val d = Decimal(BigDecimal(str))
        checkCompact(d, false)
        roundings.foreach { case (targetType, round) =>
          checkError(
            exception = intercept[SparkArithmeticException](round(d)),
            condition = "CAST_OVERFLOW",
            parameters = Map(
              "value" -> s"${str}BD",
              "sourceType" -> s"\"${sourceType}\"",
              "targetType" -> s"\"${targetType}\"",
              "ansiConfig" -> "\"spark.sql.ansi.enabled\""))
        }
      }
      // Zero has no integral digits whatever its scale.
      val zero = Decimal(BigDecimal("0E+100"))
      checkCompact(zero, false)
      assert(zero.scale === -100)
      roundings.foreach { case (targetType, round) =>
        assert(round(zero) === 0L, targetType)
      }
      // 19 integral digits still fit in a Long.
      Seq(("9.22E+18", 9220000000000000000L), ("-9.22E+18", -9220000000000000000L))
        .foreach { case (str, expected) =>
          val d = Decimal(BigDecimal(str))
          checkCompact(d, false)
          assert(d.roundToLong() === expected, str)
        }
    }
    Seq(("9223372036854775807.9", Long.MaxValue), ("-9223372036854775808.9", Long.MinValue))
      .foreach { case (str, expected) =>
        val d = Decimal(BigDecimal(str))
        checkCompact(d, false)
        assert(d.roundToLong() === expected, str)
      }
  }
}
