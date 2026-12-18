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
package org.apache.spark.sql.connector.catalog.functions

import java.time.{Instant, LocalDate, ZoneId}
import java.time.temporal.ChronoUnit

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

object UnboundYearsFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.size == 1 && isValidType(inputType.head.dataType)) YearsFunction
    else throw new UnsupportedOperationException(
      "'years' only take date or timestamp as input type")
  }

  private def isValidType(dt: DataType): Boolean = dt match {
    case DateType | TimestampType => true
    case _ => false
  }

  override def description(): String = name()
  override def name(): String = "years"
}

object YearsFunction extends ScalarFunction[Long] {
  override def inputTypes(): Array[DataType] = Array(TimestampType)
  override def resultType(): DataType = LongType
  override def name(): String = "years"
  override def canonicalName(): String = name()

  val UTC: ZoneId = ZoneId.of("UTC")
  val EPOCH_LOCAL_DATE: LocalDate = Instant.EPOCH.atZone(UTC).toLocalDate

  def invoke(ts: Long): Long = {
    val localDate = DateTimeUtils.microsToInstant(ts).atZone(UTC).toLocalDate
    ChronoUnit.YEARS.between(EPOCH_LOCAL_DATE, localDate)
  }
}

object DaysFunction extends BoundFunction {
  override def inputTypes(): Array[DataType] = Array(TimestampType)
  override def resultType(): DataType = LongType
  override def name(): String = "days"
  override def canonicalName(): String = name()
}

object UnboundDaysFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.size == 1 && isValidType(inputType.head.dataType)) DaysFunction
    else throw new UnsupportedOperationException(
      "'days' only take date or timestamp as input type")
  }

  private def isValidType(dt: DataType): Boolean = dt match {
    case DateType | TimestampType => true
    case _ => false
  }

  override def description(): String = name()
  override def name(): String = "days"
}

object UnboundBucketFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = BucketFunction
  override def description(): String = name()
  override def name(): String = "bucket"
}

// the result should be consistent with BucketTransform defined at InMemoryBaseTable.scala
object BucketFunction extends ScalarFunction[Int] with ReducibleFunction[Int, Int] {
  override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bucket"
  override def canonicalName(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): Int = {
    Math.floorMod(input.getLong(1), input.getInt(0))
  }

  override def reducer(
      thisNumBuckets: Int,
      otherFunc: ReducibleFunction[_, _],
      otherNumBuckets: Int): Reducer[Int, Int] = {

    if (otherFunc == BucketFunction) {
      val gcd = this.gcd(thisNumBuckets, otherNumBuckets)
      if (gcd > 1 && gcd != thisNumBuckets) {
        return BucketReducer(gcd)
      }
    }
    null
  }

  private def gcd(a: Int, b: Int): Int = BigInt(a).gcd(BigInt(b)).toInt
}

case class BucketReducer(divisor: Int) extends Reducer[Int, Int] {
  override def reduce(bucket: Int): Int = bucket % divisor
}

/**
 * A bucket function that reduces from the finer side, by the greatest common divisor of the two
 * bucket counts as `BucketFunction` does, and implements no reducer from the coarser side. A gcd
 * reducer is two-sided when neither count divides the other: `bucket(12)` and `bucket(8)` meet
 * only on `bucket(4)`, so the `bucket(8)` side needs a reducer too, which this function lacks.
 */
object UnimplementedDirectionBucketFunction extends ScalarFunction[Int]
    with ReducibleFunction[Int, Int] {
  override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bucket"
  override def canonicalName(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): Int = BucketFunction.produceResult(input)
  override def reducer(
      thisNumBuckets: Int,
      otherFunc: ReducibleFunction[_, _],
      otherNumBuckets: Int): Reducer[Int, Int] = {
    if (thisNumBuckets < otherNumBuckets) {
      throw new UnsupportedOperationException("no reducer from the coarser side")
    }
    if (otherFunc == UnimplementedDirectionBucketFunction) {
      BucketFunction.reducer(thisNumBuckets, BucketFunction, otherNumBuckets)
    } else {
      null
    }
  }
}

object UnboundUnimplementedDirectionBucketFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = UnimplementedDirectionBucketFunction
  override def description(): String = name()
  override def name(): String = "bucket"
}

object UnboundStringSelfFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = StringSelfFunction
  override def description(): String = name()
  override def name(): String = "string_self"
}

object StringSelfFunction extends ScalarFunction[UTF8String] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = StringType
  override def name(): String = "string_self"
  override def canonicalName(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): UTF8String = {
    input.getUTF8String(0)
  }
}

object UnboundSignedZerosFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.size == 1 && inputType.head.dataType == LongType) SignedZerosFunction
    else throw new UnsupportedOperationException("'signed_zeros' only takes a long as input type")
  }
  override def description(): String = name()
  override def name(): String = "signed_zeros"
}

// A transform whose result type (DoubleType) differs from its input type (LongType), mapping
// 1 to -0.0 and 2 to 0.0 so that two distinct inputs produce partition keys that are equal
// under SQL semantics but distinct bitwise. The result should be consistent with the
// "signed_zeros" NamedTransform defined at InMemoryBaseTable.scala.
object SignedZerosFunction extends ScalarFunction[Double] {
  override def inputTypes(): Array[DataType] = Array(LongType)
  override def resultType(): DataType = DoubleType
  override def name(): String = "signed_zeros"
  override def canonicalName(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): Double = input.getLong(0) match {
    case 1L => -0.0d
    case 2L => 0.0d
    case v => v.toDouble
  }
}

object UnboundTruncateFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = TruncateFunction
  override def description(): String = name()
  override def name(): String = "truncate"
}

object TruncateFunction extends ScalarFunction[UTF8String] {
  override def inputTypes(): Array[DataType] = Array(StringType, IntegerType)
  override def resultType(): DataType = StringType
  override def name(): String = "truncate"
  override def canonicalName(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): UTF8String = {
    val str = input.getUTF8String(0)
    val length = input.getInt(1)
    str.substring(0, length)
  }
}

// Reducible `hours`, `days` and `years`, matching the in-memory table's transforms of those
// names. Hours reduce onto days with h / 24, and days onto years. Unlike bucket's x % n,
// neither reducer is idempotent, so applying one twice gives a wrong value.
object ReducibleHoursFunction extends ScalarFunction[Long] with ReducibleFunction[Long, Long] {
  override def inputTypes(): Array[DataType] = Array(TimestampType)
  override def resultType(): DataType = LongType
  override def name(): String = "hours"
  override def canonicalName(): String = name()
  override def produceResult(input: InternalRow): Long =
    ChronoUnit.HOURS.between(Instant.EPOCH, DateTimeUtils.microsToInstant(input.getLong(0)))
  override def reducer(other: ReducibleFunction[_, _]): Reducer[Long, Long] =
    if (other eq ReducibleDaysFunction) HoursToDaysReducer else null
}

object ReducibleDaysFunction extends ScalarFunction[Long] with ReducibleFunction[Long, Long] {
  override def inputTypes(): Array[DataType] = Array(TimestampType)
  override def resultType(): DataType = LongType
  override def name(): String = "days"
  override def canonicalName(): String = name()
  override def produceResult(input: InternalRow): Long =
    ChronoUnit.DAYS.between(Instant.EPOCH, DateTimeUtils.microsToInstant(input.getLong(0)))
  override def reducer(other: ReducibleFunction[_, _]): Reducer[Long, Long] =
    if (other eq ReducibleYearsFunction) DaysToYearsReducer else null
}

object ReducibleYearsFunction extends ScalarFunction[Long] with ReducibleFunction[Long, Long] {
  override def inputTypes(): Array[DataType] = Array(TimestampType)
  override def resultType(): DataType = LongType
  override def name(): String = "years"
  override def canonicalName(): String = name()
  override def produceResult(input: InternalRow): Long =
    YearsFunction.invoke(input.getLong(0))
  override def reducer(other: ReducibleFunction[_, _]): Reducer[Long, Long] = null
}

case object HoursToDaysReducer extends Reducer[Long, Long] {
  override def reduce(hours: Long): Long = hours / 24
}

case object DaysToYearsReducer extends Reducer[Long, Long] {
  override def reduce(days: Long): Long =
    ChronoUnit.YEARS.between(YearsFunction.EPOCH_LOCAL_DATE, LocalDate.ofEpochDay(days))
}

class UnboundReducibleFunction(fn: BoundFunction) extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = fn
  override def description(): String = name()
  override def name(): String = fn.name()
}
