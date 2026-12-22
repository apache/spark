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

abstract class UnboundYearsFunctionBase extends UnboundFunction {
  protected def isValidType(dt: DataType): Boolean = dt match {
    case DateType | TimestampType => true
    case _ => false
  }

  override def description(): String = name()
  override def name(): String = "years"
}

object UnboundYearsFunction extends UnboundYearsFunctionBase {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.size == 1 && isValidType(inputType.head.dataType)) YearsFunction
    else throw new UnsupportedOperationException(
      "'years' only take date or timestamp as input type")
  }
}

object UnboundYearsFunctionWithToYearsReducerWithLongResult extends UnboundYearsFunctionBase {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.size == 1 && isValidType(inputType.head.dataType)) {
      YearsFunctionWithToYearsReducerWithLongResult
    } else throw new UnsupportedOperationException(
      "'years' only take date or timestamp as input type")
  }
}

abstract class YearsFunctionBase[O] extends ScalarFunction[Int] with ReducibleFunction[Int, O] {
  override def inputTypes(): Array[DataType] = Array(TimestampType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "years"
  override def canonicalName(): String = name()

  val UTC: ZoneId = ZoneId.of("UTC")
  val EPOCH_LOCAL_DATE: LocalDate = Instant.EPOCH.atZone(UTC).toLocalDate

  protected def doInvoke(ts: Long): Long = {
    val localDate = DateTimeUtils.microsToInstant(ts).atZone(UTC).toLocalDate
    ChronoUnit.YEARS.between(EPOCH_LOCAL_DATE, localDate)
  }
}

// This `years` function reduces `IntegerType` partition keys to `IntegerType` partition keys when
// partitions are reduced to partitions of a `days` function, which produces `DateType` keys.
object YearsFunction extends YearsFunctionBase[Int]  {
  def invoke(ts: Long): Int = doInvoke(ts).toInt
  override def reducer(otherFunction: ReducibleFunction[_, _]): Reducer[Int, Int] = null
}

// This `years` function reduces `IntegerType` partition keys to `LongType` partition keys when
// partitions are reduced to partitions of a `days` function, which produces `DateType` keys.
object YearsFunctionWithToYearsReducerWithLongResult extends YearsFunctionBase[Long] {
  def invoke(ts: Long): Int = doInvoke(ts).toInt
  override def reducer(otherFunction: ReducibleFunction[_, _]): Reducer[Int, Long] = {
    if (otherFunction == DaysFunctionWithToYearsReducerWithLongResult) {
      YearsToYearsReducerWithLongResult()
    } else {
      null
    }
  }
}

case class YearsToYearsReducerWithLongResult() extends Reducer[Int, Long] {
  override def resultType(): DataType = LongType
  override def reduce(days: Int): Long = days.toLong
}

abstract class UnboundDaysFunctionBase extends UnboundFunction {
  protected def isValidType(dt: DataType): Boolean = dt match {
    case DateType | TimestampType => true
    case _ => false
  }

  override def description(): String = name()
  override def name(): String = "days"
}

object UnboundDaysFunction extends UnboundDaysFunctionBase {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.size == 1 && isValidType(inputType.head.dataType)) DaysFunction
    else throw new UnsupportedOperationException(
      "'days' only take date or timestamp as input type")
  }
}

object UnboundDaysFunctionWithToYearsReducerWithDateResult extends UnboundDaysFunctionBase {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.size == 1 && isValidType(inputType.head.dataType)) {
      DaysFunctionWithToYearsReducerWithDateResult
    } else throw new UnsupportedOperationException(
      "'days' only take date or timestamp as input type")
  }
}

object UnboundDaysFunctionWithToYearsReducerWithLongResult extends UnboundDaysFunctionBase {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.size == 1 && isValidType(inputType.head.dataType)) {
      DaysFunctionWithToYearsReducerWithLongResult
    } else throw new UnsupportedOperationException(
      "'days' only take date or timestamp as input type")
  }
}

abstract class DaysFunctionBase[O] extends ScalarFunction[Int] with ReducibleFunction[Int, O] {
  override def inputTypes(): Array[DataType] = Array(TimestampType)
  override def resultType(): DataType = DateType
  override def name(): String = "days"
  override def canonicalName(): String = name()
}

// This `days` function reduces `DateType` partition keys to `IntegerType` partition keys when
// partitions are reduced to partitions of a `years` function, which produces `IntegerType` keys.
object DaysFunction extends DaysFunctionBase[Int] {
  override def reducer(otherFunc: ReducibleFunction[_, _]): Reducer[Int, Int] = {
    if (otherFunc == YearsFunction) {
      DaysToYearsReducer()
    } else {
      null
    }
  }
}

// This `days` function reduces `DateType` partition keys to `DateType` partition keys when
// partitions are reduced to partitions of a `years` function, which produces `IntegerType` keys.
object DaysFunctionWithToYearsReducerWithDateResult extends DaysFunctionBase[Int] {
  override def reducer(otherFunc: ReducibleFunction[_, _]): Reducer[Int, Int] = {
    if (otherFunc == YearsFunction) {
      DaysToYearsReducerWithDateResult()
    } else {
      null
    }
  }
}

// This `days` function reduces `DateType` partition keys to `LongType` partition keys when
// partitions are reduced to partitions of a `years` function, which produces `IntegerType` keys.
object DaysFunctionWithToYearsReducerWithLongResult extends DaysFunctionBase[Long] {
  override def reducer(otherFunc: ReducibleFunction[_, _]): Reducer[Int, Long] = {
    if (otherFunc == YearsFunctionWithToYearsReducerWithLongResult) {
      DaysToYearsReducerWithLongResult()
    } else {
      null
    }
  }
}

abstract class DaysToYearsReducerBase[O] extends Reducer[Int, O] {
  val UTC: ZoneId = ZoneId.of("UTC")
  val EPOCH_LOCAL_DATE: LocalDate = Instant.EPOCH.atZone(UTC).toLocalDate

  protected def doReduce(days: Int): Long = {
    val localDate = EPOCH_LOCAL_DATE.plusDays(days)
    ChronoUnit.YEARS.between(EPOCH_LOCAL_DATE, localDate)
  }
}

case class DaysToYearsReducer() extends DaysToYearsReducerBase[Int] {
  override def resultType(): DataType = IntegerType
  override def reduce(days: Int): Int = doReduce(days).toInt
}

case class DaysToYearsReducerWithDateResult() extends DaysToYearsReducerBase[Int] {
  override def resultType(): DataType = DateType
  override def reduce(days: Int): Int = doReduce(days).toInt
}

case class DaysToYearsReducerWithLongResult() extends DaysToYearsReducerBase[Long] {
  override def resultType(): DataType = LongType
  override def reduce(days: Int): Long = doReduce(days)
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
  override def resultType(): DataType = IntegerType
  override def displayName(): String = toString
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

object UnboundNonScalarBucketFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = NonScalarBucketFunction
  override def description(): String = name()
  override def name(): String = "bucket"
}

object UnboundInheritedBucketFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = InheritedBucketFunction
  override def description(): String = name()
  override def name(): String = "bucket"
}

abstract class BucketFunctionBase extends ScalarFunction[Int] {
  override def produceResult(input: InternalRow): Int = {
    Math.floorMod(input.getLong(1), input.getInt(0))
  }
}

// A `bucket` ScalarFunction that inherits `produceResult`, which Spark does not find when it
// resolves the function, so Spark cannot evaluate it either.
object InheritedBucketFunction extends BucketFunctionBase {
  override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bucket"
  override def canonicalName(): String = name()
  override def toString: String = name()
}

object UnboundIntBucketFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = IntBucketFunction
  override def description(): String = name()
  override def name(): String = "bucket"
}

// A `bucket` that declares `INT` for the value whatever it is bound to, with a magic `invoke`, as
// Apache Iceberg's does for a `TINYINT`, `SMALLINT` or `INT` column. Consistent with
// BucketTransform in InMemoryBaseTable.scala.
object IntBucketFunction extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bucket"
  override def canonicalName(): String = name()
  override def toString: String = name()
  def invoke(numBuckets: Int, value: Int): Int = Math.floorMod(value, numBuckets)
}

object UnboundDoubleBucketFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = DoubleBucketFunction
  override def description(): String = name()
  override def name(): String = "bucket"
}

// A `bucket` that declares `DOUBLE` for the value whatever it is bound to, with a magic `invoke`
// that Java widens an `INT` into. Consistent with BucketTransform in InMemoryBaseTable.scala.
object DoubleBucketFunction extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(IntegerType, DoubleType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bucket"
  override def canonicalName(): String = name()
  override def toString: String = name()
  def invoke(numBuckets: Int, value: Double): Int =
    Math.floorMod(value.toLong, numBuckets.toLong).toInt
}

case class UnboundDecimalBucketFunction(declared: DecimalType) extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = DecimalBucketFunction(declared)
  override def description(): String = name()
  override def name(): String = "bucket"
}

// A `bucket` that declares `declared` for the value whatever it is bound to, and hashes the
// unscaled digits it reads. Consistent with BucketTransform in InMemoryBaseTable.scala.
case class DecimalBucketFunction(declared: DecimalType) extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(IntegerType, declared)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bucket"
  override def canonicalName(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): Int = Math.floorMod(
    input.getDecimal(1, declared.precision, declared.scale).toJavaBigDecimal.unscaledValue
      .hashCode.toLong, input.getInt(0).toLong).toInt
}

object UnboundStringBucketFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = StringBucketFunction
  override def description(): String = name()
  override def name(): String = "bucket"
}

// A `bucket` that declares a plain `STRING` for the value whatever it is bound to. Consistent with
// BucketTransform in InMemoryBaseTable.scala, which hashes any string type.
object StringBucketFunction extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(IntegerType, StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bucket"
  override def canonicalName(): String = name()
  override def toString: String = name()
  override def produceResult(input: InternalRow): Int =
    Math.floorMod(input.getUTF8String(1).hashCode.toLong, input.getInt(0).toLong).toInt
}

class UnboundPhysicalDaysFunction(bound: BoundFunction) extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = bound
  override def description(): String = name()
  override def name(): String = "days"
}

// `days` that declares `INT` for a `DATE` column, which is held as the days since the epoch.
// Consistent with DaysTransform in InMemoryBaseTable.scala.
object IntDaysFunction extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(IntegerType)
  override def resultType(): DataType = DateType
  override def name(): String = "days"
  override def canonicalName(): String = name()
  override def toString: String = name()
  def invoke(days: Int): Int = days
}

// `days` that declares `BIGINT` for a `TIMESTAMP` column, which is held as the micros since the
// epoch. Computes the days as DaysTransform in InMemoryBaseTable.scala does, before 1970 too.
object LongDaysFunction extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(LongType)
  override def resultType(): DataType = DateType
  override def name(): String = "days"
  override def canonicalName(): String = name()
  override def toString: String = name()
  def invoke(micros: Long): Int =
    ChronoUnit.DAYS.between(Instant.EPOCH, DateTimeUtils.microsToInstant(micros)).toInt
}

object UnboundDateYearsFunction extends UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = DateYearsFunction
  override def description(): String = name()
  override def name(): String = "years"
}

// A `years` that declares `DATE`, with a magic `invoke` over the days since the epoch, as Apache
// Iceberg's does for a `DATE` column. Consistent with YearsTransform in InMemoryBaseTable.scala.
object DateYearsFunction extends ScalarFunction[Int] {
  private val epoch = LocalDate.of(1970, 1, 1)
  override def inputTypes(): Array[DataType] = Array(DateType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "years"
  override def canonicalName(): String = name()
  override def toString: String = name()
  def invoke(days: Int): Int =
    ChronoUnit.YEARS.between(epoch, DateTimeUtils.daysToLocalDate(days)).toInt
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
