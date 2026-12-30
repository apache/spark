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

import java.math.{BigDecimal => JBigDecimal, BigInteger, RoundingMode}

import org.apache.spark.SparkException
import org.apache.spark.sql.types._

/**
 * The math of INTERPOLATE_LINEAR: the value at time `rowTime` on the line through two rows, with
 * `rowTime` between their times. The two rows may come in either order: the helper first puts
 * them in time order, into the earlier row (`earlierTime`, `earlierValue`) and the later row
 * (`laterTime`, `laterValue`). When the two times are equal the result is the value passed first.
 *
 * For integer and DECIMAL values the result is the exact value, rounded once, half away from
 * zero. It is between the two values, so it fits their type. For FLOAT and DOUBLE values it is
 * `earlierValue + (laterValue - earlierValue) * fraction` in DOUBLE, with
 * `fraction = (double)(rowTime - earlierTime) / (double)(laterTime - earlierTime)`, or
 * `(1 - fraction) * earlierValue + fraction * laterValue` when the difference of two finite values
 * overflows, and a FLOAT rounds once back. The result stays between the two values: one that
 * rounds past a value is moved to that value. At the time of a row the result is the value of that
 * row. Strictly between the two times, a NaN value gives NaN, one infinite value gives that
 * infinity whichever row is the earlier one, two equal infinite values give that infinity, and
 * two opposite infinite values give NaN.
 */
object LinearInterpolation {

  /**
   * The value at time `rowTime` on the line through (`firstTime`, `firstValue`) and
   * (`secondTime`, `secondValue`). The values are in the internal form of `dataType`. The times
   * are days or microseconds. Each time difference is computed without overflow, also when it
   * does not fit in 64 bits: exactly for integer and DECIMAL values, and exactly and then rounded
   * once to DOUBLE for FLOAT and DOUBLE values.
   */
  def interpolate(
      dataType: DataType,
      firstValue: Any,
      firstTime: Long,
      secondValue: Any,
      secondTime: Long,
      rowTime: Long): Any = {
    if (secondTime < firstTime) {
      // The earlier row first, so the math below gets the rows in time order.
      interpolate(dataType, secondValue, secondTime, firstValue, firstTime, rowTime)
    } else if (firstTime == secondTime) {
      firstValue
    } else {
      // Here the first row is the earlier one.
      dataType match {
        case ByteType =>
          integral(firstValue.asInstanceOf[Byte], firstTime, secondValue.asInstanceOf[Byte],
            secondTime, rowTime).toByte
        case ShortType =>
          integral(firstValue.asInstanceOf[Short], firstTime, secondValue.asInstanceOf[Short],
            secondTime, rowTime).toShort
        case IntegerType =>
          integral(firstValue.asInstanceOf[Int], firstTime, secondValue.asInstanceOf[Int],
            secondTime, rowTime).toInt
        case LongType =>
          integral(firstValue.asInstanceOf[Long], firstTime, secondValue.asInstanceOf[Long],
            secondTime, rowTime)
        case decimalType: DecimalType =>
          decimal(firstValue.asInstanceOf[Decimal], firstTime, secondValue.asInstanceOf[Decimal],
            secondTime, rowTime, decimalType)
        case FloatType =>
          floating(firstValue.asInstanceOf[Float].toDouble, firstTime,
            secondValue.asInstanceOf[Float].toDouble, secondTime, rowTime).toFloat
        case DoubleType =>
          floating(firstValue.asInstanceOf[Double], firstTime, secondValue.asInstanceOf[Double],
            secondTime, rowTime)
        case other =>
          throw SparkException.internalError(s"LINEAR cannot fill a value of type ${other.sql}")
      }
    }
  }

  /**
   * The value on the line, exact, rounded once, half away from zero. The whole value is rounded,
   * not the step from `earlierValue`. From -2 to 1 the middle is -0.5, so -1, while
   * -2 + round(1.5) would give 0.
   */
  private def integral(
      earlierValue: Long,
      earlierTime: Long,
      laterValue: Long,
      laterTime: Long,
      rowTime: Long): Long = {
    // A step that does not fit in 64 bits goes to the exact math without an exception, so a long
    // run of such fills does not pay for one exception per row.
    val difference = laterValue - earlierValue
    if (((laterValue ^ earlierValue) & (laterValue ^ difference)) < 0) {
      // `laterValue - earlierValue` does not fit in 64 bits.
      exactLong(earlierValue, earlierTime, laterValue, laterTime, rowTime)
    } else {
      try {
        val elapsed = Math.subtractExact(rowTime, earlierTime)
        val product = difference * elapsed
        if (Math.multiplyHigh(difference, elapsed) != (product >> 63)) {
          // The product does not fit in 64 bits.
          exactLong(earlierValue, earlierTime, laterValue, laterTime, rowTime)
        } else {
          val span = Math.subtractExact(laterTime, earlierTime)
          // The value is whole + remainder / span, with |remainder| < span.
          val whole = Math.addExact(earlierValue, product / span)
          val remainder = product % span
          if (remainder > 0) {
            // The value is above `whole`. A half goes up only when the value is positive.
            val up = if (whole >= 0) remainder >= span - remainder else remainder > span - remainder
            if (up) whole + 1 else whole
          } else if (remainder < 0) {
            // The value is below `whole`. A half goes down only when the value is negative.
            val down =
              if (whole <= 0) -remainder >= span + remainder else -remainder > span + remainder
            if (down) whole - 1 else whole
          } else {
            whole
          }
        }
      } catch {
        // A time difference that does not fit in 64 bits.
        case _: ArithmeticException =>
          exactLong(earlierValue, earlierTime, laterValue, laterTime, rowTime)
      }
    }
  }

  private def exactLong(
      earlierValue: Long,
      earlierTime: Long,
      laterValue: Long,
      laterTime: Long,
      rowTime: Long): Long =
    exact(BigInteger.valueOf(earlierValue), earlierTime, BigInteger.valueOf(laterValue), laterTime,
      rowTime).longValueExact()

  // The same value with no overflow, (earlierValue * span + (laterValue - earlierValue) * step) /
  // span, where span is `laterTime - earlierTime` and step is `rowTime - earlierTime`.
  private def exact(
      earlierValue: BigInteger,
      earlierTime: Long,
      laterValue: BigInteger,
      laterTime: Long,
      rowTime: Long): BigInteger = {
    val span = BigInteger.valueOf(laterTime).subtract(BigInteger.valueOf(earlierTime))
    val step = BigInteger.valueOf(rowTime).subtract(BigInteger.valueOf(earlierTime))
    val numerator =
      earlierValue.multiply(span).add(laterValue.subtract(earlierValue).multiply(step))
    new JBigDecimal(numerator).divide(new JBigDecimal(span), 0, RoundingMode.HALF_UP)
      .toBigIntegerExact
  }

  private def decimal(
      earlierValue: Decimal,
      earlierTime: Long,
      laterValue: Decimal,
      laterTime: Long,
      rowTime: Long,
      dataType: DecimalType): Decimal = {
    // On the unscaled values the exact rounding is the same as for integers.
    if (dataType.precision <= Decimal.MAX_LONG_DIGITS) {
      val unscaled = integral(earlierValue.toUnscaledLong, earlierTime, laterValue.toUnscaledLong,
        laterTime, rowTime)
      Decimal(unscaled, dataType.precision, dataType.scale)
    } else {
      def unscaledOf(value: Decimal): BigInteger =
        value.toJavaBigDecimal.setScale(dataType.scale).unscaledValue()
      val unscaled =
        exact(unscaledOf(earlierValue), earlierTime, unscaledOf(laterValue), laterTime, rowTime)
      Decimal(new JBigDecimal(unscaled, dataType.scale), dataType.precision, dataType.scale)
    }
  }

  // Returns the ends exactly. At `laterTime` the formula gives
  // `earlierValue + (laterValue - earlierValue)`, which is 0, not 1, for the values 1e20 and 1.
  // At `earlierTime` it gives NaN when `laterValue` is infinite. Between the ends, when the
  // difference of two finite values overflows, `(1 - fraction) * earlierValue + fraction *
  // laterValue` is used, whose terms cannot overflow.
  private def floating(
      earlierValue: Double,
      earlierTime: Long,
      laterValue: Double,
      laterTime: Long,
      rowTime: Long): Double = {
    if (rowTime == earlierTime) {
      earlierValue
    } else if (rowTime == laterTime) {
      laterValue
    } else if (!java.lang.Double.isFinite(earlierValue) ||
        !java.lang.Double.isFinite(laterValue)) {
      // Follows the NaN and infinity rules of the doc comment of this object, because the formula
      // would give a result that depends on which value is infinite.
      betweenNonFiniteValues(earlierValue, laterValue)
    } else {
      val fraction = diffAsDouble(rowTime, earlierTime) / diffAsDouble(laterTime, earlierTime)
      val difference = laterValue - earlierValue
      // When `difference` overflows the values are finite and of opposite sign, so the two terms
      // cannot overflow.
      val line = if (difference.isInfinite) {
        (1 - fraction) * earlierValue + fraction * laterValue
      } else {
        earlierValue + difference * fraction
      }
      // Keeps the result between the two values, as the doc comment of this object says, for
      // times more than 2^53 microseconds apart, where `fraction` can round to 1.0 before
      // `laterTime`. Below 1.0 the line is already between the values: `difference * fraction`
      // is no larger in size than `difference` minus the rounding error of `difference`, and the
      // two terms of the overflow formula have opposite signs, each no larger than its value. So
      // only a fraction of 1.0 is checked. Comparisons, not `Math.min` and `Math.max`, keep 0.0
      // between two -0.0 values.
      if (fraction == 1.0) {
        val lowest = if (laterValue < earlierValue) laterValue else earlierValue
        val highest = if (earlierValue < laterValue) laterValue else earlierValue
        if (line < lowest) lowest else if (highest < line) highest else line
      } else {
        line
      }
    }
  }

  // The value at a time strictly between the times of two rows, at least one of whose values is
  // NaN or infinite, by the rules of the doc comment of this object.
  private def betweenNonFiniteValues(earlierValue: Double, laterValue: Double): Double = {
    if (earlierValue.isNaN || laterValue.isNaN) {
      Double.NaN
    } else if (earlierValue.isInfinite && laterValue.isInfinite) {
      if (earlierValue == laterValue) earlierValue else Double.NaN
    } else if (earlierValue.isInfinite) {
      earlierValue
    } else {
      laterValue
    }
  }

  // The difference of two times is exact, then rounded once to DOUBLE, also when it does not fit
  // in 64 bits.
  private def diffAsDouble(later: Long, earlier: Long): Double = {
    val difference = later - earlier
    if (((later ^ earlier) & (later ^ difference)) < 0) {
      new JBigDecimal(BigInteger.valueOf(later).subtract(BigInteger.valueOf(earlier)))
        .doubleValue()
    } else {
      difference.toDouble
    }
  }
}
