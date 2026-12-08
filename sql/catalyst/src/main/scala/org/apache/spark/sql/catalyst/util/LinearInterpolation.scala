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
 * The math of INTERPOLATE_LINEAR: the value at time `rowTime` on the line through (`t1`, `v1`)
 * and (`t2`, `v2`), with `rowTime` between `t1` and `t2`. The two rows may come in either order:
 * the helper first puts them in time order, so from here on (`t1`, `v1`) is the earlier row and
 * (`t2`, `v2`) the later one. When the two times are equal the result is the value passed first.
 *
 * For integer and DECIMAL values the result is the exact value, rounded once, half away from
 * zero. It is between `v1` and `v2`, so it fits the type of the values. For FLOAT and DOUBLE
 * values it is `v1 + (v2 - v1) * f` in DOUBLE, with
 * `f = (double)(rowTime - t1) / (double)(t2 - t1)`, or `(1 - f) * v1 + f * v2` when `v1` and `v2`
 * are finite and `v2 - v1` overflows, and a FLOAT rounds once back. When `v1` and `v2` are the
 * same infinity the result is that value. At `t1` and `t2` the result is `v1` and `v2`. Strictly
 * between the ends, the result is NaN when the earlier value is infinite and the later one is not
 * the same infinity, and the later value when the earlier value is finite and the later one
 * infinite.
 */
object LinearInterpolation {

  /**
   * The value at time `rowTime` on the line through (`t1`, `v1`) and (`t2`, `v2`). The values are
   * in the internal form of `dataType`. The times are days or microseconds. Each time difference
   * is computed without overflow, also when it does not fit in 64 bits: exactly for integer and
   * DECIMAL values, and exactly and then rounded once to DOUBLE for FLOAT and DOUBLE values.
   */
  def interpolate(
      dataType: DataType,
      v1: Any,
      t1: Long,
      v2: Any,
      t2: Long,
      rowTime: Long): Any = {
    if (t2 < t1) {
      // The earlier row first, so the math below has `t1` < `t2`.
      interpolate(dataType, v2, t2, v1, t1, rowTime)
    } else if (t1 == t2) {
      v1
    } else {
      dataType match {
        case ByteType =>
          integral(v1.asInstanceOf[Byte], t1, v2.asInstanceOf[Byte], t2, rowTime).toByte
        case ShortType =>
          integral(v1.asInstanceOf[Short], t1, v2.asInstanceOf[Short], t2, rowTime).toShort
        case IntegerType =>
          integral(v1.asInstanceOf[Int], t1, v2.asInstanceOf[Int], t2, rowTime).toInt
        case LongType =>
          integral(v1.asInstanceOf[Long], t1, v2.asInstanceOf[Long], t2, rowTime)
        case decimalType: DecimalType =>
          decimal(v1.asInstanceOf[Decimal], t1, v2.asInstanceOf[Decimal], t2, rowTime, decimalType)
        case FloatType =>
          val (from, to) = (v1.asInstanceOf[Float].toDouble, v2.asInstanceOf[Float].toDouble)
          floating(from, t1, to, t2, rowTime).toFloat
        case DoubleType =>
          floating(v1.asInstanceOf[Double], t1, v2.asInstanceOf[Double], t2, rowTime)
        case other =>
          throw SparkException.internalError(s"LINEAR cannot fill a value of type ${other.sql}")
      }
    }
  }

  /**
   * `v1 + (v2 - v1) * (rowTime - t1) / (t2 - t1)`, exact, rounded once, half away from zero. The
   * whole value is rounded, not the step from `v1`. From -2 to 1 the middle is -0.5, so -1, while
   * -2 + round(1.5) would give 0.
   */
  private def integral(v1: Long, t1: Long, v2: Long, t2: Long, rowTime: Long): Long = {
    // A step that does not fit in 64 bits goes to the exact math without an exception, so a long
    // run of such fills does not pay for one exception per row.
    val difference = v2 - v1
    if (((v2 ^ v1) & (v2 ^ difference)) < 0) {
      // `v2 - v1` does not fit in 64 bits.
      exactLong(v1, t1, v2, t2, rowTime)
    } else {
      try {
        val elapsed = Math.subtractExact(rowTime, t1)
        val product = difference * elapsed
        if (Math.multiplyHigh(difference, elapsed) != (product >> 63)) {
          // The product does not fit in 64 bits.
          exactLong(v1, t1, v2, t2, rowTime)
        } else {
          val span = Math.subtractExact(t2, t1)
          // The value is whole + remainder / span, with |remainder| < span.
          val whole = Math.addExact(v1, product / span)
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
        case _: ArithmeticException => exactLong(v1, t1, v2, t2, rowTime)
      }
    }
  }

  private def exactLong(v1: Long, t1: Long, v2: Long, t2: Long, rowTime: Long): Long =
    exact(BigInteger.valueOf(v1), t1, BigInteger.valueOf(v2), t2, rowTime).longValueExact()

  // The same value with no overflow, (v1 * (t2 - t1) + (v2 - v1) * (rowTime - t1)) / (t2 - t1).
  private def exact(
      v1: BigInteger,
      t1: Long,
      v2: BigInteger,
      t2: Long,
      rowTime: Long): BigInteger = {
    val span = BigInteger.valueOf(t2).subtract(BigInteger.valueOf(t1))
    val step = BigInteger.valueOf(rowTime).subtract(BigInteger.valueOf(t1))
    val numerator = v1.multiply(span).add(v2.subtract(v1).multiply(step))
    new JBigDecimal(numerator).divide(new JBigDecimal(span), 0, RoundingMode.HALF_UP)
      .toBigIntegerExact
  }

  private def decimal(
      v1: Decimal,
      t1: Long,
      v2: Decimal,
      t2: Long,
      rowTime: Long,
      dataType: DecimalType): Decimal = {
    // On the unscaled values the exact rounding is the same as for integers.
    if (dataType.precision <= Decimal.MAX_LONG_DIGITS) {
      val unscaled = integral(v1.toUnscaledLong, t1, v2.toUnscaledLong, t2, rowTime)
      Decimal(unscaled, dataType.precision, dataType.scale)
    } else {
      def unscaledOf(value: Decimal): BigInteger =
        value.toJavaBigDecimal.setScale(dataType.scale).unscaledValue()
      val unscaled = exact(unscaledOf(v1), t1, unscaledOf(v2), t2, rowTime)
      Decimal(new JBigDecimal(unscaled, dataType.scale), dataType.precision, dataType.scale)
    }
  }

  // Returns the ends exactly. At `t2` the formula gives `v1 + (v2 - v1)`, which is 0, not 1, for
  // the values 1e20 and 1. At `t1` it gives NaN when `v2` is infinite. Between the ends, when
  // `v2 - v1` overflows for two finite values, `(1 - f) * v1 + f * v2` is used, whose terms cannot
  // overflow. Between two equal infinite values it returns that value, where the formula gives NaN.
  private def floating(v1: Double, t1: Long, v2: Double, t2: Long, rowTime: Long): Double = {
    if (rowTime == t1) {
      v1
    } else if (rowTime == t2) {
      v2
    } else if (v1.isInfinite && v1 == v2) {
      v1
    } else {
      val fraction = diffAsDouble(rowTime, t1) / diffAsDouble(t2, t1)
      val difference = v2 - v1
      if (difference.isInfinite && java.lang.Double.isFinite(v1) && java.lang.Double.isFinite(v2)) {
        // Finite values of opposite sign, so the two terms cannot overflow either.
        (1 - fraction) * v1 + fraction * v2
      } else {
        v1 + difference * fraction
      }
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
