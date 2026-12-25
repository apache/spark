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

package org.apache.spark.sql.catalyst.util

import java.time.LocalDateTime

import org.apache.spark.{SparkException, SparkFunSuite}
import org.apache.spark.sql.catalyst.util.LinearInterpolation.interpolate
import org.apache.spark.sql.types._

class LinearInterpolationSuite extends SparkFunSuite {

  test("a type that LINEAR cannot fill is an internal error") {
    checkError(
      exception = intercept[SparkException](interpolate(StringType, null, 0L, null, 2L, 1L)),
      condition = "INTERNAL_ERROR",
      sqlState = Some("XX000"),
      parameters = Map("message" -> "LINEAR cannot fill a value of type STRING"))
  }

  test("integers are exact and round once, half away from zero") {
    // 1000000 / 2000001 = 0.49999975, so 0. Rounding the quotient to 6 digits first gives 1.
    assert(interpolate(IntegerType, 0, 0L, 1, 2000001L, 1000000L) == 0)
    assert(interpolate(IntegerType, 0, 0L, 1, 2L, 1L) == 1)
    assert(interpolate(IntegerType, 0, 0L, -1, 2L, 1L) == -1)
    // The whole value is rounded. -0.5 gives -1, while rounding the step 1.5 to 2 would give 0.
    assert(interpolate(IntegerType, -2, 0L, 1, 2L, 1L) == -1)
    // Falling values round half away from zero too, 12.5 gives 13.
    assert(interpolate(IntegerType, 15, 0L, 10, 30L, 15L) == 13)
    assert(interpolate(ByteType, (-128).toByte, 0L, 127.toByte, 3L, 1L) == (-43).toByte)
    assert(interpolate(ShortType, 1.toShort, 0L, 2.toShort, 2L, 1L) == 2.toShort)
    assert(interpolate(IntegerType, 7, 5L, 9, 5L, 5L) == 7)
    // The times may go down.
    assert(interpolate(IntegerType, 15, 30L, 10, 0L, 15L) == 13)
    assert(interpolate(IntegerType, -15, 30L, -10, 0L, 15L) == -13)
    // Fills that are not a half go to the nearest integer, on a falling line above zero, a rising
    // line below zero and a falling line below zero.
    assert(interpolate(IntegerType, 15, 0L, 10, 30L, 10L) == 13)
    assert(interpolate(IntegerType, 15, 0L, 10, 30L, 25L) == 11)
    assert(interpolate(IntegerType, -10, 0L, -5, 30L, 10L) == -8)
    assert(interpolate(IntegerType, -10, 0L, -5, 30L, 25L) == -6)
    assert(interpolate(IntegerType, -5, 0L, -10, 30L, 10L) == -7)
    assert(interpolate(IntegerType, -5, 0L, -10, 30L, 25L) == -9)
    // The ends are the two values, also when the times go down.
    assert(interpolate(IntegerType, 3, 0L, 9, 30L, 0L) == 3)
    assert(interpolate(IntegerType, 3, 0L, 9, 30L, 30L) == 9)
    assert(interpolate(IntegerType, 3, 30L, 9, 0L, 30L) == 3)
    assert(interpolate(IntegerType, 3, 30L, 9, 0L, 0L) == 9)
  }

  test("BIGINT edge values and DECIMAL(38, 0)") {
    assert(interpolate(LongType, Long.MinValue, 0L, Long.MaxValue, 2L, 1L) == -1L)
    // The value difference fits in 64 bits, but its product with the half day in microseconds
    // does not.
    assert(interpolate(LongType, 0L, 0L, 1000000000L, 86400000000L, 43200000000L) == 500000000L)
    assert(interpolate(LongType, 0L, 0L, 1000000001L, 86400000000L, 43200000000L) == 500000001L)
    assert(interpolate(LongType, 0L, Long.MinValue, Long.MaxValue, Long.MaxValue, 0L) ==
      Long.MaxValue / 2 + 1)
    // From the smallest to the largest BIGINT over the widest TIMESTAMP range, at 1970-01-01.
    val first = DateTimeUtils.localDateTimeToMicros(LocalDateTime.of(1, 1, 1, 0, 0))
    val last = DateTimeUtils.localDateTimeToMicros(
      LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000))
    assert(interpolate(LongType, Long.MinValue, first, Long.MaxValue, last, 0L) ==
      -5590846559709661613L)
    assert(interpolate(DecimalType(38, 0), Decimal(BigDecimal("-" + "9" * 38)), 0L,
      Decimal(BigDecimal("9" * 38)), 3L, 1L) == Decimal(BigDecimal("-" + "3" * 38)))
    assert(interpolate(LongType, Long.MaxValue, 0L, -Long.MaxValue, 30L, 10L) ==
      3074457345618258602L)
    assert(interpolate(DecimalType(38, 0), Decimal(BigDecimal(Long.MaxValue)), 0L,
      Decimal(BigDecimal(-Long.MaxValue)), 30L, 10L) == Decimal(BigDecimal(3074457345618258602L)))
    assert(interpolate(DecimalType(10, 2), Decimal(BigDecimal("1.00"), 10, 2), 0L,
      Decimal(BigDecimal("2.00"), 10, 2), 30L, 10L) == Decimal(BigDecimal("1.33"), 10, 2))
    // A DECIMAL with more than 18 digits keeps its scale.
    def decimal(value: String, precision: Int, scale: Int): Decimal =
      Decimal(BigDecimal(value), precision, scale)
    assert(interpolate(DecimalType(38, 10), decimal("1.0000000000", 38, 10), 0L,
      decimal("2.0000000000", 38, 10), 2L, 1L).asInstanceOf[Decimal].toJavaBigDecimal ==
      new java.math.BigDecimal("1.5000000000"))
    // The same values give the same fill on both sides of the 18 digit switch. The middle is a
    // half, which goes away from zero.
    Seq(18, 19).foreach { precision =>
      val dataType = DecimalType(precision, 2)
      assert(interpolate(dataType, decimal("1.00", precision, 2), 0L,
        decimal("1.01", precision, 2), 2L, 1L).asInstanceOf[Decimal].toJavaBigDecimal ==
        new java.math.BigDecimal("1.01"), dataType)
      assert(interpolate(dataType, decimal("-1.00", precision, 2), 0L,
        decimal("-1.01", precision, 2), 2L, 1L).asInstanceOf[Decimal].toJavaBigDecimal ==
        new java.math.BigDecimal("-1.01"), dataType)
    }
    // The ends of a DECIMAL(38, 0) line, which is computed with no 64 bit limit.
    val smallest = Decimal(BigDecimal("-" + "9" * 38))
    val largest = Decimal(BigDecimal("9" * 38))
    assert(interpolate(DecimalType(38, 0), smallest, 0L, largest, 3L, 0L) == smallest)
    assert(interpolate(DecimalType(38, 0), smallest, 0L, largest, 3L, 3L) == largest)
    assert(interpolate(DecimalType(38, 0), smallest, 3L, largest, 0L, 3L) == smallest)
  }

  test("FLOAT and DOUBLE are computed in DOUBLE") {
    assert(interpolate(DoubleType, 10.0, 0L, 15.0, 30L, 15L) == 12.5)
    assert(interpolate(DoubleType, 10.0, 0L, 15.0, 30L, 10L) == 10.0 + 5.0 * (10.0 / 30.0))
    assert(interpolate(FloatType, 1.0f, 0L, 2.0f, 3L, 1L) == (1.0 + 1.0 / 3.0).toFloat)
    // Math in FLOAT would round at every step and give 0.39999998f.
    assert(interpolate(FloatType, 0.1f, 0L, 0.7f, 2L, 1L) == 0.4f)
    // Between two equal infinite values the result is that value, as FFILL and BFILL give.
    assert(interpolate(DoubleType, Double.PositiveInfinity, 0L, Double.PositiveInfinity, 2L, 1L) ==
      Double.PositiveInfinity)
    assert(interpolate(DoubleType, Double.NegativeInfinity, 0L, Double.NegativeInfinity, 2L, 1L) ==
      Double.NegativeInfinity)
    assert(interpolate(FloatType, Float.PositiveInfinity, 0L, Float.PositiveInfinity, 2L, 1L) ==
      Float.PositiveInfinity)
    // -0.0 + 0.0 is 0.0.
    assert(java.lang.Double.compare(
      interpolate(DoubleType, -0.0, 0L, -0.0, 2L, 1L).asInstanceOf[Double], 0.0) == 0)
    // The time difference does not fit in 64 bits and does not wrap around.
    assert(interpolate(DoubleType, 0.0, Long.MinValue, 1.0, Long.MaxValue, 0L) ==
      (BigDecimal(0) - BigDecimal(Long.MinValue)).toDouble /
        (BigDecimal(Long.MaxValue) - BigDecimal(Long.MinValue)).toDouble)
    assert(interpolate(DoubleType, 7.0, 5L, 8.0, 5L, 5L) == 7.0)
    // The ends are exact. The formula would give 0 at time 10 for the values 1e20 and 1, and NaN at
    // time 0 when the other value is infinite.
    assert(interpolate(DoubleType, 1e20, 0L, 1.0, 10L, 10L) == 1.0)
    assert(interpolate(FloatType, 1e20f, 0L, 1.0f, 10L, 10L) == 1.0f)
    assert(interpolate(DoubleType, 1.0, 0L, Double.PositiveInfinity, 10L, 0L) == 1.0)
    // The times may go down, with the same exact ends.
    assert(interpolate(DoubleType, 15.0, 30L, 10.0, 0L, 10L) == 10.0 + 5.0 * (10.0 / 30.0))
    assert(interpolate(DoubleType, 1.0, 10L, 1e20, 0L, 10L) == 1.0)
    assert(interpolate(FloatType, 1.0f, 10L, 1e20f, 0L, 10L) == 1.0f)
    assert(interpolate(DoubleType, Double.PositiveInfinity, 10L, 1.0, 0L, 0L) == 1.0)
    // Above 2^53 microseconds, the exact time differences round once to DOUBLE. Rounding each time
    // to DOUBLE first would make the step 0.
    val start = DateTimeUtils.localDateTimeToMicros(
      LocalDateTime.of(9999, 12, 31, 23, 59, 56, 999999000))
    assert(interpolate(DoubleType, 0.0, start, 1.0, start + 3000000L, start + 1L) ==
      1.0 / 3000000.0)
  }

  test("DOUBLE ends whose difference overflows give a finite line") {
    // -1e308 and 1e308 differ by more than the largest DOUBLE.
    assert(interpolate(DoubleType, -1e308, 0L, 1e308, 2L, 1L) == 0.0)
    val fill = interpolate(DoubleType, -1e308, 0L, 1e308, 10L, 1L).asInstanceOf[Double]
    assert(fill == (1 - 1.0 / 10.0) * -1e308 + (1.0 / 10.0) * 1e308)
    assert(fill > -1e308 && fill < 1e308)
  }

  private def doubleAt(first: Double, firstTime: Long, second: Double, secondTime: Long,
      rowTime: Long): Double =
    interpolate(DoubleType, first, firstTime, second, secondTime, rowTime).asInstanceOf[Double]

  test("one infinite end gives that infinity in both time orders") {
    // Strictly between the ends, the value does not depend on which end is the earlier one.
    Seq(Double.PositiveInfinity, Double.NegativeInfinity).foreach { infinity =>
      Seq(5.0, -0.0, -1e308, 1e308).foreach { other =>
        assert(doubleAt(infinity, 0L, other, 4L, 1L) == infinity, (infinity, other))
        assert(doubleAt(other, 0L, infinity, 4L, 3L) == infinity, (infinity, other))
        // Falling times give the same value as rising ones.
        assert(doubleAt(other, 4L, infinity, 0L, 1L) == infinity, (infinity, other))
      }
    }
    Seq(Float.PositiveInfinity, Float.NegativeInfinity).foreach { infinity =>
      Seq(5.0f, -0.0f, -3e38f, 3e38f).foreach { other =>
        assert(interpolate(FloatType, infinity, 0L, other, 4L, 1L) == infinity, (infinity, other))
        assert(interpolate(FloatType, other, 0L, infinity, 4L, 3L) == infinity, (infinity, other))
      }
    }
    // Two opposite infinite ends give NaN in both orders, and so does a NaN end.
    assert(doubleAt(Double.PositiveInfinity, 0L, Double.NegativeInfinity, 2L, 1L).isNaN)
    assert(doubleAt(Double.NegativeInfinity, 0L, Double.PositiveInfinity, 2L, 1L).isNaN)
    Seq(5.0, Double.PositiveInfinity, Double.NegativeInfinity).foreach { other =>
      assert(doubleAt(Double.NaN, 0L, other, 2L, 1L).isNaN, other)
      assert(doubleAt(other, 0L, Double.NaN, 2L, 1L).isNaN, other)
    }
    def floatAt(first: Float, second: Float): Float =
      interpolate(FloatType, first, 0L, second, 2L, 1L).asInstanceOf[Float]
    assert(floatAt(Float.PositiveInfinity, Float.NegativeInfinity).isNaN)
    assert(floatAt(Float.NegativeInfinity, Float.PositiveInfinity).isNaN)
    Seq(5.0f, Float.PositiveInfinity).foreach { other =>
      assert(floatAt(Float.NaN, other).isNaN, other)
      assert(floatAt(other, Float.NaN).isNaN, other)
    }
    // At the time of an end, the result is still the value of that end.
    assert(doubleAt(Double.PositiveInfinity, 0L, 5.0, 2L, 2L) == 5.0)
  }

  test("a fill stays between its ends when the fraction rounds to 1.0") {
    // 0001-01-01 and 9999-12-31 are more than 2^53 microseconds apart, so one microsecond before
    // the later end the fraction rounds to 1.0, and from 1e20 to 1 the formula gives
    // 1e20 - 1e20 = 0, below both ends.
    val firstDay = DateTimeUtils.localDateTimeToMicros(LocalDateTime.of(1, 1, 1, 0, 0))
    val lastDay = DateTimeUtils.localDateTimeToMicros(LocalDateTime.of(9999, 12, 31, 0, 0))
    assert(doubleAt(1e20, firstDay, 1.0, lastDay, lastDay - 1) == 1.0)
    assert(doubleAt(1.0, lastDay, 1e20, firstDay, lastDay - 1) == 1.0)
    assert(doubleAt(-1e20, firstDay, -1.0, lastDay, lastDay - 1) == -1.0)
    assert(interpolate(FloatType, 1e20f, firstDay, 1.0f, lastDay, lastDay - 1) == 1.0f)
    // A fill between its ends is not changed, also when the fraction is 1.0: from 1.0 to 2^53 + 2
    // the line gives 2^53 and from 2^53 + 2 to 1.0 it gives 2.0, neither of which is replaced by
    // the later end, and 0.0 between two -0.0 ends stays 0.0.
    assert(doubleAt(1.0, firstDay, 9007199254740994.0, lastDay, lastDay - 1) ==
      9007199254740992.0)
    assert(doubleAt(9007199254740994.0, firstDay, 1.0, lastDay, lastDay - 1) == 2.0)
    assert(
      java.lang.Double.compare(doubleAt(-0.0, firstDay, -0.0, lastDay, lastDay - 1), 0.0) == 0)
  }

  test("a fill of two finite ends is between its ends") {
    val random = new scala.util.Random(20261219)
    // Magnitudes up to 2^1020, so no difference of two ends overflows.
    def value(): Double = {
      val magnitude = java.lang.Math.scalb(0.5 + random.nextDouble() / 2, random.nextInt(1051) - 30)
      if (random.nextBoolean()) -magnitude else magnitude
    }
    (1 to 100000).foreach { _ =>
      val first = value()
      val second = value()
      val times = Seq(random.nextLong(), random.nextLong()).sorted
      val firstTime = times.head
      val secondTime = times.last
      // Half of the rows are 1 to 64 microseconds before `secondTime`. When the times are more
      // than 2^53 microseconds apart, the fraction can round to 1.0 there, and the formula can
      // give a value past an end. The other rows are anywhere from `firstTime` to `secondTime`,
      // which may be more than 2^63 apart.
      val rowTime = if (random.nextBoolean()) {
        firstTime.max(secondTime - 1 - random.nextInt(64))
      } else {
        (BigDecimal(firstTime) +
          (BigDecimal(secondTime) - BigDecimal(firstTime)) * random.nextDouble()).toLong
      }
      val fill = doubleAt(first, firstTime, second, secondTime, rowTime)
      assert(fill >= first.min(second) && fill <= first.max(second),
        (first, firstTime, second, secondTime, rowTime, fill))
    }
  }

  test("a fill of two finite ends at most 2^52 microseconds apart is the plain line") {
    // The fraction does not round to 1.0 strictly between such ends, so the result stays exactly
    // `earlierValue + (laterValue - earlierValue) * fraction` in DOUBLE, rounded once to FLOAT for
    // FLOAT values, with no value moved to an end. 10,000 fills of each type.
    val random = new scala.util.Random(20261220)
    def value(): Double = {
      val magnitude = java.lang.Math.scalb(0.5 + random.nextDouble() / 2, random.nextInt(201) - 100)
      if (random.nextBoolean()) -magnitude else magnitude
    }
    // A time offset from 0 to `bound` - 1.
    def below(bound: Long): Long = java.lang.Math.floorMod(random.nextLong(), bound)
    Seq(DoubleType, FloatType).foreach { dataType =>
      (1 to 10000).foreach { _ =>
        // A FLOAT value is rounded to FLOAT first, and both formulas widen it to DOUBLE.
        def end(): Double = if (dataType == FloatType) value().toFloat.toDouble else value()
        val earlierValue = end()
        val laterValue = end()
        val span = 2L + below((1L << 52) - 1L)
        val earlierTime = below(1L << 60) - (1L << 59)
        val laterTime = earlierTime + span
        val rowTime = earlierTime + 1L + below(span - 1L)
        val fraction = (rowTime - earlierTime).toDouble / span.toDouble
        val line = earlierValue + (laterValue - earlierValue) * fraction
        val inputs = (earlierValue, earlierTime, laterValue, laterTime, rowTime)
        if (dataType == FloatType) {
          val fill = interpolate(FloatType, earlierValue.toFloat, earlierTime, laterValue.toFloat,
            laterTime, rowTime).asInstanceOf[Float]
          assert(java.lang.Float.compare(fill, line.toFloat) == 0, (inputs, fill, line.toFloat))
        } else {
          val fill = doubleAt(earlierValue, earlierTime, laterValue, laterTime, rowTime)
          assert(java.lang.Double.compare(fill, line) == 0, (inputs, fill, line))
        }
      }
    }
  }
}
