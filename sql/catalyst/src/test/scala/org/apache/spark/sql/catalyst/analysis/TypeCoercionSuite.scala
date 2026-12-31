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

package org.apache.spark.sql.catalyst.analysis

import java.sql.Timestamp
import java.time.{Duration, LocalDateTime, LocalTime, Period}

import org.apache.spark.internal.config.Tests.IS_TESTING
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.TypeCoercion._
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{ApproximatePercentile, Median,
  Percentile, PercentileCont, PercentileDisc}
import org.apache.spark.sql.catalyst.plans.ReferenceAllColumns
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.{Rule, RuleExecutor}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.CalendarInterval
import org.apache.spark.util.Utils

abstract class TypeCoercionSuiteBase extends AnalysisTest {
  import TypeCoercionSuite._

  // When Utils.isTesting is true, RuleIdCollection adds individual type coercion rules. Otherwise,
  // RuleIdCollection doesn't add them because they are called in a train inside
  // CombinedTypeCoercionRule.
  assert(Utils.isTesting, s"${IS_TESTING.key} is not set to true")

  protected def implicitCast(e: Expression, expectedType: AbstractDataType): Option[Expression]

  protected def implicitTypeCastsRule: TypeCoercionRule

  protected def dateTimeOperationsRule: TypeCoercionRule

  protected def typeCoercion: TypeCoercionBase

  protected def shouldCast(from: DataType, to: AbstractDataType, expected: DataType): Unit = {
    // Check default value
    val castDefault = implicitCast(default(from), to)
    assert(DataType.equalsIgnoreCompatibleNullability(
      castDefault.map(_.dataType).orNull, expected),
      s"Failed to cast $from to $to")

    // Check null value
    val castNull = implicitCast(createNull(from), to)
    assert(DataTypeUtils.equalsIgnoreCaseAndNullability(
      castNull.map(_.dataType).orNull, expected),
      s"Failed to cast $from to $to")
  }

  protected def shouldNotCast(from: DataType, to: AbstractDataType): Unit = {
    // Check default value
    val castDefault = implicitCast(default(from), to)
    assert(castDefault.isEmpty, s"Should not be able to cast $from to $to, but got $castDefault")

    // Check null value
    val castNull = implicitCast(createNull(from), to)
    assert(castNull.isEmpty, s"Should not be able to cast $from to $to, but got $castNull")
  }

  protected def default(dataType: DataType): Expression = dataType match {
    case ArrayType(internalType: DataType, _) =>
      CreateArray(Seq(Literal.default(internalType)))
    case MapType(keyDataType: DataType, valueDataType: DataType, _) =>
      CreateMap(Seq(Literal.default(keyDataType), Literal.default(valueDataType)))
    case _ => Literal.default(dataType)
  }

  protected def createNull(dataType: DataType): Expression = dataType match {
    case ArrayType(internalType: DataType, _) =>
      CreateArray(Seq(Literal.create(null, internalType)))
    case MapType(keyDataType: DataType, valueDataType: DataType, _) =>
      CreateMap(Seq(Literal.create(null, keyDataType), Literal.create(null, valueDataType)))
    case _ => Literal.create(null, dataType)
  }

  // Check whether the type `checkedType` can be cast to all the types in `castableTypes`,
  // but cannot be cast to the other types in `allTypes`.
  protected def checkTypeCasting(checkedType: DataType, castableTypes: Seq[DataType]): Unit = {
    val nonCastableTypes = allTypes.filterNot(castableTypes.contains)

    castableTypes.foreach { tpe =>
      shouldCast(checkedType, tpe, tpe)
    }
    nonCastableTypes.foreach { tpe =>
      shouldNotCast(checkedType, tpe)
    }
  }

  protected def ruleTest(rule: Rule[LogicalPlan],
      initial: Expression, transformed: Expression): Unit = {
    ruleTest(Seq(rule), initial, transformed)
  }

  protected def ruleTest(
      rules: Seq[Rule[LogicalPlan]],
      initial: Expression,
      transformed: Expression): Unit = {
    val testRelation = LocalRelation(AttributeReference("a", IntegerType)())
    val analyzer = new RuleExecutor[LogicalPlan] {
      override val batches = Seq(Batch("Resolution", FixedPoint(3), rules: _*))
    }

    comparePlans(
      analyzer.execute(Project(Seq(Alias(initial, "a")()), testRelation)),
      Project(Seq(Alias(transformed, "a")()), testRelation))
  }

  test("implicit type cast - ByteType") {
    val checkedType = ByteType
    checkTypeCasting(checkedType, castableTypes = numericTypes ++ Seq(StringType))
    shouldCast(checkedType, DecimalType, DecimalType.ByteDecimal)
    shouldCast(checkedType, NumericType, checkedType)
    shouldCast(checkedType, IntegralType, checkedType)
  }

  test("implicit type cast - ShortType") {
    val checkedType = ShortType
    checkTypeCasting(checkedType, castableTypes = numericTypes ++ Seq(StringType))
    shouldCast(checkedType, DecimalType, DecimalType.ShortDecimal)
    shouldCast(checkedType, NumericType, checkedType)
    shouldCast(checkedType, IntegralType, checkedType)
  }

  test("implicit type cast - IntegerType") {
    val checkedType = IntegerType
    checkTypeCasting(checkedType, castableTypes = numericTypes ++ Seq(StringType))
    shouldCast(IntegerType, DecimalType, DecimalType.IntDecimal)
    shouldCast(checkedType, NumericType, checkedType)
    shouldCast(checkedType, IntegralType, checkedType)
  }

  test("implicit type cast - LongType") {
    val checkedType = LongType
    checkTypeCasting(checkedType, castableTypes = numericTypes ++ Seq(StringType))
    shouldCast(checkedType, DecimalType, DecimalType.LongDecimal)
    shouldCast(checkedType, NumericType, checkedType)
    shouldCast(checkedType, IntegralType, checkedType)
  }

  test("implicit type cast - FloatType") {
    val checkedType = FloatType
    checkTypeCasting(checkedType, castableTypes = numericTypes ++ Seq(StringType))
    shouldCast(checkedType, DecimalType, DecimalType.FloatDecimal)
    shouldCast(checkedType, NumericType, checkedType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - DoubleType") {
    val checkedType = DoubleType
    checkTypeCasting(checkedType, castableTypes = numericTypes ++ Seq(StringType))
    shouldCast(checkedType, DecimalType, DecimalType.DoubleDecimal)
    shouldCast(checkedType, NumericType, checkedType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - DecimalType(10, 2)") {
    val checkedType = DecimalType(10, 2)
    checkTypeCasting(checkedType, castableTypes = numericTypes ++ Seq(StringType))
    shouldCast(checkedType, DecimalType, checkedType)
    shouldCast(checkedType, NumericType, checkedType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - BinaryType") {
    val checkedType = BinaryType
    checkTypeCasting(checkedType, castableTypes = Seq(checkedType, StringType))
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - BooleanType") {
    val checkedType = BooleanType
    checkTypeCasting(checkedType, castableTypes = Seq(checkedType, StringType))
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - DateType") {
    val checkedType = DateType
    checkTypeCasting(checkedType, castableTypes = Seq(checkedType, StringType) ++ datetimeTypes)
    shouldCast(checkedType, AnyTimestampType, AnyTimestampType.defaultConcreteType)
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - TimestampType") {
    val checkedType = TimestampType
    checkTypeCasting(checkedType, castableTypes = Seq(checkedType, StringType) ++ datetimeTypes)
    shouldCast(checkedType, AnyTimestampType, checkedType)
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - TimestampNTZType") {
    val checkedType = TimestampNTZType
    checkTypeCasting(checkedType, castableTypes = Seq(checkedType, StringType) ++ datetimeTypes)
    shouldCast(checkedType, AnyTimestampType, checkedType)
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("time_bucket implicitly casts date and string timestamp arguments") {
    val bucketSize = Literal(Duration.ofMinutes(15))
    val date = Literal(0, DateType)
    val string = Literal("2024-01-01 00:00:00")

    ruleTest(
      rule = implicitTypeCastsRule,
      initial = TimeBucket(bucketSize = bucketSize, ts = date, originTs = string),
      transformed = TimeBucket(
        bucketSize = bucketSize,
        ts = Cast(date, TimestampType),
        originTs = Cast(string, TimestampType)))
  }

  test("time_bucket does not implicitly cast time arguments to timestamp") {
    val bucketSize = Literal(Duration.ofMinutes(15))
    val time = Literal(LocalTime.of(10, 23, 0))
    val timeBucket = TimeBucket(bucketSize = bucketSize, ts = time, originTs = time)

    ruleTest(
      rule = implicitTypeCastsRule,
      initial = timeBucket,
      transformed = timeBucket)
  }

  test("time_bucket does not implicitly cast string bucket size") {
    val bucketSize = Literal("0 00:15:00")
    val timestamp = Literal(Timestamp.valueOf("2024-01-01 00:00:00"))
    val timeBucket = TimeBucket(
      bucketSize = bucketSize,
      ts = timestamp,
      originTs = timestamp)

    ruleTest(
      rule = implicitTypeCastsRule,
      initial = timeBucket,
      transformed = timeBucket)
  }

  test("time_bucket implicitly casts null bucket size to day-time interval") {
    val bucketSize = Literal(null)
    val timestamp = Literal(Timestamp.valueOf("2024-01-01 00:00:00"))

    ruleTest(
      rule = implicitTypeCastsRule,
      initial = TimeBucket(bucketSize = bucketSize, ts = timestamp, originTs = timestamp),
      transformed = TimeBucket(
        bucketSize = Cast(bucketSize, DayTimeIntervalType()),
        ts = timestamp,
        originTs = timestamp))
  }

  test("SPARK-56152: implicit type cast - TimeType") {
    val checkedType = TimeType()
    checkTypeCasting(checkedType, castableTypes = Seq(checkedType, StringType) ++ datetimeTypes)
    shouldCast(checkedType, AnyTimeType, AnyTimeType.defaultConcreteType)
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast between two Map types") {
    val sourceType = MapType(IntegerType, IntegerType, true)
    val castableTypes = numericTypes ++ Seq(StringType).filter(!Cast.forceNullable(IntegerType, _))
    val targetTypes = numericTypes.filter(!Cast.forceNullable(IntegerType, _)).map { t =>
      MapType(t, sourceType.valueType, valueContainsNull = true)
    }
    val nonCastableTargetTypes = allTypes.filterNot(castableTypes.contains(_)).map {t =>
      MapType(t, sourceType.valueType, valueContainsNull = true)
    }

    // Tests that its possible to setup implicit casts between two map types when
    // source map's key type is integer and the target map's key type are either Byte, Short,
    // Long, Double, Float, Decimal(38, 18) or String.
    targetTypes.foreach { targetType =>
      shouldCast(sourceType, targetType, targetType)
    }

    // Tests that its not possible to setup implicit casts between two map types when
    // source map's key type is integer and the target map's key type are either Binary,
    // Boolean, Date, Timestamp, Array, Struct, CalendarIntervalType or NullType
    nonCastableTargetTypes.foreach { targetType =>
      shouldNotCast(sourceType, targetType)
    }

    // Tests that its not possible to cast from nullable map type to not nullable map type.
    val targetNotNullableTypes = allTypes.filterNot(_ == IntegerType).map { t =>
      MapType(t, sourceType.valueType, valueContainsNull = false)
    }
    val sourceMapExprWithValueNull =
      CreateMap(Seq(Literal.default(sourceType.keyType),
        Literal.create(null, sourceType.valueType)))
    targetNotNullableTypes.foreach { targetType =>
      val castDefault =
        TypeCoercion.implicitCast(sourceMapExprWithValueNull, targetType)
      assert(castDefault.isEmpty,
        s"Should not be able to cast $sourceType to $targetType, but got $castDefault")
    }
  }

  test("eligible implicit type cast - TypeCollection") {
    shouldCast(NullType, TypeCollection(StringType, BinaryType), StringType)

    shouldCast(StringType, TypeCollection(StringType, BinaryType), StringType)
    shouldCast(BinaryType, TypeCollection(StringType, BinaryType), BinaryType)
    shouldCast(StringType, TypeCollection(BinaryType, StringType), StringType)

    shouldCast(IntegerType, TypeCollection(IntegerType, BinaryType), IntegerType)
    shouldCast(IntegerType, TypeCollection(BinaryType, IntegerType), IntegerType)
    shouldCast(BinaryType, TypeCollection(BinaryType, IntegerType), BinaryType)
    shouldCast(BinaryType, TypeCollection(IntegerType, BinaryType), BinaryType)

    shouldCast(IntegerType, TypeCollection(StringType, BinaryType), StringType)
    shouldCast(IntegerType, TypeCollection(BinaryType, StringType), StringType)

    shouldCast(DecimalType.SYSTEM_DEFAULT,
      TypeCollection(IntegerType, DecimalType), DecimalType.SYSTEM_DEFAULT)
    shouldCast(DecimalType(10, 2), TypeCollection(IntegerType, DecimalType), DecimalType(10, 2))
    shouldCast(DecimalType(10, 2), TypeCollection(DecimalType, IntegerType), DecimalType(10, 2))
    shouldCast(IntegerType, TypeCollection(DecimalType(10, 2), StringType), DecimalType(10, 2))

    shouldCast(
      ArrayType(StringType, false),
      TypeCollection(ArrayType(StringType), StringType),
      ArrayType(StringType, false))

    shouldCast(
      ArrayType(StringType, true),
      TypeCollection(ArrayType(StringType), StringType),
      ArrayType(StringType, true))
  }

  test("ineligible implicit type cast - TypeCollection") {
    shouldNotCast(IntegerType, TypeCollection(DateType, TimestampType))
  }

  test("implicit type cast - nanosecond-precision timestamps are not narrowed") {
    Seq(
      TimestampNTZNanosType(7),
      TimestampNTZNanosType(9),
      TimestampLTZNanosType(8),
      TimestampLTZNanosType(9)).foreach { nanos =>
      // Dropping sub-microsecond digits or the date needs an explicit CAST.
      Seq(TimestampType, TimestampNTZType, AnyTimestampType, TimeType(), AnyTimeType).foreach {
        shouldNotCast(nanos, _)
      }
      // DATE stays a direct target for date-valued functions.
      shouldCast(nanos, DateType, DateType)
      shouldCast(nanos, StringType, StringType)
      // A TypeCollection fallback picks neither DATE nor TIME.
      shouldNotCast(nanos, TypeCollection(NumericType, DateType, TimestampType, TimestampNTZType))
      shouldNotCast(nanos, TypeCollection(NumericType, AnyTimeType))
      shouldCast(nanos, TypeCollection(DateType, StringType), StringType)
      shouldCast(nanos, TypeCollection(AnyTimestampType, AnyTimestampNanoType), nanos)
    }

    // Widening to a higher precision or the other family is kept.
    shouldCast(TimestampType, TimestampLTZNanosType(9), TimestampLTZNanosType(9))
    shouldCast(TimestampNTZNanosType(7), TimestampNTZNanosType(9), TimestampNTZNanosType(9))
    shouldCast(TimestampNTZNanosType(9), TimestampLTZNanosType(9), TimestampLTZNanosType(9))
    shouldCast(
      TimestampLTZNanosType(8),
      TypeCollection(DateType, TimestampLTZNanosType(9)),
      TimestampLTZNanosType(9))
    shouldNotCast(TimestampNTZNanosType(9), TimestampNTZNanosType(7))
    shouldNotCast(TimestampLTZNanosType(9), TimestampNTZNanosType(8))

    // The same holds inside arrays, maps and structs.
    val ntz9 = TimestampNTZNanosType(9)
    Seq(
      ArrayType(TimeType()),
      ArrayType(TimestampNTZType),
      TypeCollection(ArrayType(DateType), ArrayType(TimeType()))).foreach {
      shouldNotCast(ArrayType(ntz9), _)
    }
    shouldNotCast(MapType(StringType, ntz9), MapType(StringType, TimeType()))
    shouldNotCast(MapType(ntz9, StringType), MapType(TimeType(), StringType))
    shouldNotCast(new StructType().add("a", ntz9), new StructType().add("a", TimeType()))
    shouldCast(ArrayType(ntz9), ArrayType(DateType), ArrayType(DateType))
    shouldCast(
      ArrayType(ntz9),
      TypeCollection(ArrayType(DateType), ArrayType(StringType)),
      ArrayType(StringType))
    shouldCast(
      MapType(ntz9, StringType),
      TypeCollection(MapType(DateType, StringType), MapType(StringType, StringType)),
      MapType(StringType, StringType))
    shouldCast(ArrayType(TimestampNTZNanosType(7)), ArrayType(ntz9), ArrayType(ntz9))

    // Micro timestamps are unchanged, including the DATE fallback.
    shouldCast(TimestampType, AnyTimestampType, TimestampType)
    shouldCast(TimestampNTZType, TypeCollection(NumericType, DateType), DateType)
  }

  test("implicit type cast - nanos arguments of functions without nanos support") {
    val nanos = Literal.default(TimestampNTZNanosType(9))
    Seq(
      MonthsBetween(nanos, nanos, Literal(true)),
      TimeTrunc(Literal("HOUR"), nanos),
      new ApproximatePercentile(nanos, Literal(0.5))).foreach { e =>
      ruleTest(implicitTypeCastsRule, e, e)
    }
    // A date-valued function still takes the nanos input as DATE.
    ruleTest(implicitTypeCastsRule, LastDay(nanos), LastDay(Cast(nanos, DateType)))
  }

  test("SPARK-60542: implicit type cast - percentile family over nanos and micro timestamps") {
    val nanos = Literal.default(TimestampNTZNanosType(9))
    Seq(
      new Percentile(nanos, Literal(0.5)),
      Median(nanos),
      PercentileCont(nanos, Literal(0.5)),
      PercentileDisc(nanos, Literal(0.5))).foreach { e =>
      ruleTest(implicitTypeCastsRule, e, e)
    }
    // The nanos member is last in the input TypeCollection, so a micro timestamp keeps its
    // implicit cast and is never widened to nanos.
    val inputType = new Percentile(nanos, Literal(0.5)).inputTypes.head
    Seq(TimestampType, TimestampNTZType).foreach { micro =>
      assert(!implicitCast(Literal.default(micro), inputType)
        .exists(_.dataType.isInstanceOf[AnyTimestampNanoType]))
    }
  }

  test("type coercion for Concat") {
    val rule = TypeCoercion.ConcatCoercion

    ruleTest(rule,
      Concat(Seq(Literal("ab"), Literal("cde"))),
      Concat(Seq(Literal("ab"), Literal("cde"))))
    ruleTest(rule,
      Concat(Seq(Literal(null), Literal("abc"))),
      Concat(Seq(Cast(Literal(null), StringType), Literal("abc"))))
    ruleTest(rule,
      Concat(Seq(Literal(1), Literal("234"))),
      Concat(Seq(Cast(Literal(1), StringType), Literal("234"))))
    ruleTest(rule,
      Concat(Seq(Literal("1"), Literal("234".getBytes()))),
      Concat(Seq(Literal("1"), Cast(Literal("234".getBytes()), StringType))))
    ruleTest(rule,
      Concat(Seq(Literal(1L), Literal(2.toByte), Literal(0.1))),
      Concat(Seq(Cast(Literal(1L), StringType), Cast(Literal(2.toByte), StringType),
        Cast(Literal(0.1), StringType))))
    ruleTest(rule,
      Concat(Seq(Literal(true), Literal(0.1f), Literal(3.toShort))),
      Concat(Seq(Cast(Literal(true), StringType), Cast(Literal(0.1f), StringType),
        Cast(Literal(3.toShort), StringType))))
    ruleTest(rule,
      Concat(Seq(Literal(1L), Literal(0.1))),
      Concat(Seq(Cast(Literal(1L), StringType), Cast(Literal(0.1), StringType))))
    ruleTest(rule,
      Concat(Seq(Literal(Decimal(10)))),
      Concat(Seq(Cast(Literal(Decimal(10)), StringType))))
    ruleTest(rule,
      Concat(Seq(Literal(BigDecimal.valueOf(10)))),
      Concat(Seq(Cast(Literal(BigDecimal.valueOf(10)), StringType))))
    ruleTest(rule,
      Concat(Seq(Literal(java.math.BigDecimal.valueOf(10)))),
      Concat(Seq(Cast(Literal(java.math.BigDecimal.valueOf(10)), StringType))))
    ruleTest(rule,
      Concat(Seq(Literal(new java.sql.Date(0)), Literal(new Timestamp(0)))),
      Concat(Seq(Cast(Literal(new java.sql.Date(0)), StringType),
        Cast(Literal(new Timestamp(0)), StringType))))

    withSQLConf(SQLConf.CONCAT_BINARY_AS_STRING.key -> "true") {
      ruleTest(rule,
        Concat(Seq(Literal("123".getBytes), Literal("456".getBytes))),
        Concat(Seq(Cast(Literal("123".getBytes), StringType),
          Cast(Literal("456".getBytes), StringType))))
    }

    withSQLConf(SQLConf.CONCAT_BINARY_AS_STRING.key -> "false") {
      ruleTest(rule,
        Concat(Seq(Literal("123".getBytes), Literal("456".getBytes))),
        Concat(Seq(Literal("123".getBytes), Literal("456".getBytes))))
    }

    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val charLit = Literal.create("ab", CharType(2))
      val collatedChar = Literal.create("ab", CharType(2, "UTF8_LCASE"))
      val collatedString = StringType("UTF8_LCASE")
      Seq(TypeCoercion.ConcatCoercion, AnsiTypeCoercion.ConcatCoercion).foreach { r =>
        ruleTest(r,
          Concat(Seq(charLit, charLit)),
          Concat(Seq(Cast(charLit, StringType), Cast(charLit, StringType))))
        ruleTest(r,
          Concat(Seq(collatedChar, collatedChar)),
          Concat(Seq(
            Cast(collatedChar, collatedString),
            Cast(collatedChar, collatedString))))
      }
    }
  }

  test("type coercion for Elt") {
    val rule = TypeCoercion.EltCoercion

    ruleTest(rule,
      Elt(Seq(Literal(1), Literal("ab"), Literal("cde"))),
      Elt(Seq(Literal(1), Literal("ab"), Literal("cde"))))
    ruleTest(rule,
      Elt(Seq(Literal(1.toShort), Literal("ab"), Literal("cde"))),
      Elt(Seq(Cast(Literal(1.toShort), IntegerType), Literal("ab"), Literal("cde"))))
    ruleTest(rule,
      Elt(Seq(Literal(2), Literal(null), Literal("abc"))),
      Elt(Seq(Literal(2), Cast(Literal(null), StringType), Literal("abc"))))
    ruleTest(rule,
      Elt(Seq(Literal(2), Literal(1), Literal("234"))),
      Elt(Seq(Literal(2), Cast(Literal(1), StringType), Literal("234"))))
    ruleTest(rule,
      Elt(Seq(Literal(3), Literal(1L), Literal(2.toByte), Literal(0.1))),
      Elt(Seq(Literal(3), Cast(Literal(1L), StringType), Cast(Literal(2.toByte), StringType),
        Cast(Literal(0.1), StringType))))
    ruleTest(rule,
      Elt(Seq(Literal(2), Literal(true), Literal(0.1f), Literal(3.toShort))),
      Elt(Seq(Literal(2), Cast(Literal(true), StringType), Cast(Literal(0.1f), StringType),
        Cast(Literal(3.toShort), StringType))))
    ruleTest(rule,
      Elt(Seq(Literal(1), Literal(1L), Literal(0.1))),
      Elt(Seq(Literal(1), Cast(Literal(1L), StringType), Cast(Literal(0.1), StringType))))
    ruleTest(rule,
      Elt(Seq(Literal(1), Literal(Decimal(10)))),
      Elt(Seq(Literal(1), Cast(Literal(Decimal(10)), StringType))))
    ruleTest(rule,
      Elt(Seq(Literal(1), Literal(BigDecimal.valueOf(10)))),
      Elt(Seq(Literal(1), Cast(Literal(BigDecimal.valueOf(10)), StringType))))
    ruleTest(rule,
      Elt(Seq(Literal(1), Literal(java.math.BigDecimal.valueOf(10)))),
      Elt(Seq(Literal(1), Cast(Literal(java.math.BigDecimal.valueOf(10)), StringType))))
    ruleTest(rule,
      Elt(Seq(Literal(2), Literal(new java.sql.Date(0)), Literal(new Timestamp(0)))),
      Elt(Seq(Literal(2), Cast(Literal(new java.sql.Date(0)), StringType),
        Cast(Literal(new Timestamp(0)), StringType))))

    withSQLConf(SQLConf.ELT_OUTPUT_AS_STRING.key -> "true") {
      ruleTest(rule,
        Elt(Seq(Literal(1), Literal("123".getBytes), Literal("456".getBytes))),
        Elt(Seq(Literal(1), Cast(Literal("123".getBytes), StringType),
          Cast(Literal("456".getBytes), StringType))))
    }

    withSQLConf(SQLConf.ELT_OUTPUT_AS_STRING.key -> "false") {
      ruleTest(rule,
        Elt(Seq(Literal(1), Literal("123".getBytes), Literal("456".getBytes))),
        Elt(Seq(Literal(1), Literal("123".getBytes), Literal("456".getBytes))))
    }

    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val charLit = Literal.create("ab", CharType(5))
      val collatedChar = Literal.create("ab", CharType(5, "UTF8_LCASE"))
      val collatedString = StringType("UTF8_LCASE")
      Seq(TypeCoercion.EltCoercion, AnsiTypeCoercion.EltCoercion).foreach { r =>
        ruleTest(r,
          Elt(Seq(Literal(1), charLit, charLit)),
          Elt(Seq(Literal(1), Cast(charLit, StringType), Cast(charLit, StringType))))
        ruleTest(r,
          Elt(Seq(Literal(1), collatedChar, collatedChar)),
          Elt(Seq(
            Literal(1),
            Cast(collatedChar, collatedString),
            Cast(collatedChar, collatedString))))
      }
    }
  }

  test("Datetime operations") {
    val rule = dateTimeOperationsRule
    val dateLiteral = Literal(java.sql.Date.valueOf("2021-01-01"))
    val timestampLiteral = Literal(Timestamp.valueOf("2021-01-01 00:00:00"))
    val timestampNTZLiteral = Literal(LocalDateTime.parse("2021-01-01T00:00:00"))
    val intLiteral = Literal(3)
    Seq(timestampLiteral, timestampNTZLiteral).foreach { tsLiteral =>
      ruleTest(rule,
        DateAdd(tsLiteral, intLiteral),
        DateAdd(Cast(tsLiteral, DateType), intLiteral))
      ruleTest(rule,
        DateSub(tsLiteral, intLiteral),
        DateSub(Cast(tsLiteral, DateType), intLiteral))
      ruleTest(rule,
        SubtractTimestamps(tsLiteral, dateLiteral),
        SubtractTimestamps(tsLiteral, Cast(dateLiteral, tsLiteral.dataType)))
      ruleTest(rule,
        SubtractTimestamps(dateLiteral, tsLiteral),
        SubtractTimestamps(Cast(dateLiteral, tsLiteral.dataType), tsLiteral))
    }

    ruleTest(rule,
      SubtractTimestamps(timestampLiteral, timestampNTZLiteral),
      SubtractTimestamps(Cast(timestampLiteral, TimestampNTZType), timestampNTZLiteral))
    ruleTest(rule,
      SubtractTimestamps(timestampNTZLiteral, timestampLiteral),
      SubtractTimestamps(timestampNTZLiteral, Cast(timestampLiteral, TimestampNTZType)))

    // SPARK-57832: subtraction accepts nanosecond-precision timestamps. A DATE operand takes the
    // nanos type of the other side; a timestamp pair that differs only in precision or family is
    // widened to a common type before being handed to SubtractTimestamps.
    val ntzNanos9 = Literal.create(
      DateTimeUtils.localDateTimeToTimestampNanos(
        LocalDateTime.parse("2021-01-01T00:00:00"), precision = 9),
      TimestampNTZNanosType(9))
    val ltzNanos9 = Literal.create(
      DateTimeUtils.instantToTimestampNanos(
        java.time.Instant.parse("2021-01-01T00:00:00Z"), precision = 9),
      TimestampLTZNanosType(9))
    val ntzNanos7 = Literal.create(
      DateTimeUtils.localDateTimeToTimestampNanos(
        LocalDateTime.parse("2021-01-01T00:00:00"), precision = 7),
      TimestampNTZNanosType(7))

    // DATE - nanos and nanos - DATE cast the DATE side to the nanos type. Both the NTZ-nanos and
    // the LTZ-nanos side are covered so the DATE-adopts-the-other-family arm is exercised in both
    // time-zone families and both operand orders.
    ruleTest(rule,
      SubtractTimestamps(dateLiteral, ntzNanos9),
      SubtractTimestamps(Cast(dateLiteral, TimestampNTZNanosType(9)), ntzNanos9))
    ruleTest(rule,
      SubtractTimestamps(ntzNanos9, dateLiteral),
      SubtractTimestamps(ntzNanos9, Cast(dateLiteral, TimestampNTZNanosType(9))))
    ruleTest(rule,
      SubtractTimestamps(dateLiteral, ltzNanos9),
      SubtractTimestamps(Cast(dateLiteral, TimestampLTZNanosType(9)), ltzNanos9))
    ruleTest(rule,
      SubtractTimestamps(ltzNanos9, dateLiteral),
      SubtractTimestamps(ltzNanos9, Cast(dateLiteral, TimestampLTZNanosType(9))))
    // Same-precision same-family pair is already the same type -> left untouched.
    ruleTest(rule,
      SubtractTimestamps(ntzNanos9, ntzNanos9),
      SubtractTimestamps(ntzNanos9, ntzNanos9))
    // Cross-family nanos pair (LTZ vs NTZ) unifies in the NTZ family at the max precision.
    ruleTest(rule,
      SubtractTimestamps(ltzNanos9, ntzNanos7),
      SubtractTimestamps(
        Cast(ltzNanos9, TimestampNTZNanosType(9)), Cast(ntzNanos7, TimestampNTZNanosType(9))))
    // Micro NTZ vs nanos NTZ: same family, widen precision to the nanos type.
    ruleTest(rule,
      SubtractTimestamps(timestampNTZLiteral, ntzNanos9),
      SubtractTimestamps(Cast(timestampNTZLiteral, TimestampNTZNanosType(9)), ntzNanos9))
    // Micro LTZ (TIMESTAMP) vs nanos LTZ: same LTZ family, widen precision to the nanos LTZ type
    // so the subtraction still runs in the session time zone.
    ruleTest(rule,
      SubtractTimestamps(timestampLiteral, ltzNanos9),
      SubtractTimestamps(Cast(timestampLiteral, TimestampLTZNanosType(9)), ltzNanos9))
    // Cross-family micro/nanos pairs: a micro operand on one side and a nanos operand of the other
    // family on the other. Both unify in the NTZ family at the nanos precision (the cross-family
    // rule prefers NTZ), so the micro operand widens across both axes at once.
    ruleTest(rule,
      SubtractTimestamps(timestampLiteral, ntzNanos9),
      SubtractTimestamps(Cast(timestampLiteral, TimestampNTZNanosType(9)), ntzNanos9))
    ruleTest(rule,
      SubtractTimestamps(timestampNTZLiteral, ltzNanos9),
      SubtractTimestamps(
        Cast(timestampNTZLiteral, TimestampNTZNanosType(9)),
        Cast(ltzNanos9, TimestampNTZNanosType(9))))

    // SPARK-60543: date_add/date_sub cast a nanos start to DATE, like the micro types.
    Seq(ntzNanos9, ltzNanos9, ntzNanos7).foreach { nanosLiteral =>
      ruleTest(rule,
        DateAdd(nanosLiteral, intLiteral),
        DateAdd(Cast(nanosLiteral, DateType), intLiteral))
      ruleTest(rule,
        DateSub(nanosLiteral, intLiteral),
        DateSub(Cast(nanosLiteral, DateType), intLiteral))
    }
  }

  test("datetime comparison") {
    val rule = ImplicitTypeCasts
    val dateLiteral = Literal(java.sql.Date.valueOf("2021-01-01"))
    val timestampNTZLiteral = Literal(LocalDateTime.parse("2021-01-01T00:00:00"))
    val timestampLiteral = Literal(Timestamp.valueOf("2021-01-01 00:00:00"))
    Seq(
      EqualTo,
      EqualNullSafe,
      GreaterThan,
      GreaterThanOrEqual,
      LessThan,
      LessThanOrEqual).foreach { op =>
      ruleTest(rule,
        op(dateLiteral, timestampNTZLiteral),
        op(Cast(dateLiteral, TimestampNTZType), timestampNTZLiteral))
      ruleTest(rule,
        op(timestampNTZLiteral, dateLiteral),
        op(timestampNTZLiteral, Cast(dateLiteral, TimestampNTZType)))
      ruleTest(rule,
        op(dateLiteral, timestampLiteral),
        op(Cast(dateLiteral, TimestampType), timestampLiteral))
      ruleTest(rule,
        op(timestampLiteral, dateLiteral),
        op(timestampLiteral, Cast(dateLiteral, TimestampType)))
      ruleTest(rule,
        op(timestampNTZLiteral, timestampLiteral),
        op(Cast(timestampNTZLiteral, TimestampType), timestampLiteral))
      ruleTest(rule,
        op(timestampLiteral, timestampNTZLiteral),
        op(timestampLiteral, Cast(timestampNTZLiteral, TimestampType)))
    }
  }

  test("SPARK-62160: nested OBJECT equality coercion") {
    def obj(fields: StructField*): SqlObjectType = SqlObjectType(fields.toArray)
    val innerInt = obj(StructField("x", IntegerType, nullable = false))
    val innerLong = obj(StructField("X", LongType, nullable = true))
    val outerInt = obj(StructField("n", innerInt, nullable = false))
    val outerLong = obj(StructField("n", innerLong, nullable = false))
    val common = obj(StructField("n", obj(StructField("x", LongType)), nullable = false))
    val left = Literal.create(Row(Row(1)), outerInt)
    val right = Literal.create(Row(Row(1L)), outerLong)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      ruleTest(implicitTypeCastsRule, EqualTo(left, right),
        EqualTo(Cast(left, common), Cast(right, common)))
      val nullable = obj(StructField("n", obj(StructField("x", IntegerType)), nullable = false))
      val nullableLiteral = Literal.create(Row(Row(1)), nullable)
      ruleTest(implicitTypeCastsRule, EqualTo(left, nullableLiteral),
        EqualTo(Cast(left, nullable), nullableLiteral))
      val renamed = obj(StructField("n", obj(StructField("y", LongType))))
      val renamedLiteral = Literal.create(Row(Row(1L)), renamed)
      val mismatch = EqualTo(left, renamedLiteral)
      ruleTest(implicitTypeCastsRule, mismatch, mismatch)
      assert(mismatch.checkInputDataTypes().isFailure)
      val ordered = obj(StructField("n", obj(StructField("x", IntegerType),
        StructField("y", IntegerType))))
      val reordered = obj(StructField("n", obj(StructField("y", IntegerType),
        StructField("x", IntegerType))))
      val orderMismatch = EqualTo(Literal.create(Row(Row(1, 2)), ordered),
        Literal.create(Row(Row(2, 1)), reordered))
      ruleTest(implicitTypeCastsRule, orderMismatch, orderMismatch)
      assert(orderMismatch.checkInputDataTypes().isFailure)
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val mismatch = EqualTo(left, right)
      ruleTest(implicitTypeCastsRule, mismatch, mismatch)
      assert(mismatch.checkInputDataTypes().isFailure)
    }
  }

  test("SPARK-62177: OBJECT values get a common type") {
    def obj(name: String, dataType: DataType, nullable: Boolean = false): SqlObjectType =
      SqlObjectType(Array(StructField(name, dataType, nullable)))
    def lit(dataType: DataType): Expression = Literal.create(null, dataType)

    val functions = typeCoercion.FunctionArgumentConversion
    // Each expression with the common type of its two arguments.
    val expressions =
      Seq[(TypeCoercionRule, (Expression, Expression) => Expression, Expression => DataType)](
        (functions, (l, r) => Coalesce(Seq(l, r)), _.dataType),
        (functions, (l, r) => CreateArray(Seq(l, r)),
          _.dataType.asInstanceOf[ArrayType].elementType),
        (functions, (l, r) => CreateMap(Seq(Literal(1), l, Literal(2), r)),
          _.dataType.asInstanceOf[MapType].valueType),
        (functions, (l, r) => Concat(Seq(CreateArray(Seq(l)), CreateArray(Seq(r)))),
          _.dataType.asInstanceOf[ArrayType].elementType),
        (functions, (l, r) => Greatest(Seq(l, r)), _.dataType),
        (functions, (l, r) => Least(Seq(l, r)), _.dataType),
        (typeCoercion.CaseWhenCoercion,
          (l, r) => CaseWhen(Seq(Literal(true) -> l), Some(r)), _.dataType),
        (typeCoercion.IfCoercion, (l, r) => If(Literal(true), l, r), _.dataType))

    def coerce(rule: TypeCoercionRule, e: Expression): Expression = {
      val relation = LocalRelation(AttributeReference("a", IntegerType)())
      rule(Project(Seq(Alias(e, "a")()), relation)).expressions.head.children.head
    }

    def checkCommonType(left: DataType, right: DataType, expected: DataType): Unit = {
      expressions.foreach { case (rule, build, commonType) =>
        val coerced = coerce(rule, build(lit(left), lit(right)))
        withClue(s"$coerced: ") {
          assert(commonType(coerced) === expected)
          assert(coerced.children.forall(_.resolved))
          // Nothing is cast if only the nullability differs.
          assert(coerced.exists(_.isInstanceOf[Cast]) ===
            !DataTypeUtils.sameTypeAsNullable(left, right))
          assert(coerce(rule, coerced) == coerced)
        }
      }
    }

    def checkNoCommonType(left: DataType, right: DataType): Unit = {
      expressions.foreach { case (rule, build, _) =>
        val e = build(lit(left), lit(right))
        assert(coerce(rule, e) == e)
        assert(e.checkInputDataTypes().isFailure)
      }
    }

    val int = obj("a", IntegerType)
    val nullableInt = obj("a", IntegerType, nullable = true)
    val nullableLong = obj("a", LongType, nullable = true)
    val wrappers = Seq[DataType => DataType](
      identity,
      obj("n", _),
      ArrayType(_, containsNull = false),
      MapType(StringType, _, valueContainsNull = false),
      MapType(_, StringType, valueContainsNull = false),
      dt => StructType(Array(StructField("n", dt, nullable = false))),
      dt => obj("n", ArrayType(StructType(Array(StructField("n", dt, nullable = false))))))
    wrappers.foreach { wrap =>
      checkCommonType(wrap(int), wrap(nullableInt), wrap(nullableInt))
      checkCommonType(wrap(nullableInt), wrap(int), wrap(nullableInt))
      checkCommonType(wrap(int), wrap(nullableLong), wrap(nullableLong))
      checkCommonType(wrap(nullableLong), wrap(int), wrap(nullableLong))
      checkCommonType(wrap(int), wrap(obj("a", LongType)), wrap(obj("a", LongType)))
      checkNoCommonType(wrap(int), wrap(obj("b", IntegerType)))
      checkNoCommonType(wrap(int), wrap(obj("a", DateType)))
      checkNoCommonType(wrap(int), wrap(StructType(int.fields)))
    }

    val ab = SqlObjectType(Array(StructField("a", IntegerType), StructField("b", IntegerType)))
    checkNoCommonType(ab, SqlObjectType(ab.fields.reverse))
    checkNoCommonType(ab, int)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkCommonType(obj("A", IntegerType), obj("a", LongType), obj("A", LongType))
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkNoCommonType(obj("A", IntegerType), obj("a", LongType))
    }
    // The names match by position if the case is ignored, but they are in another order.
    val upperLower =
      SqlObjectType(Array(StructField("A", IntegerType), StructField("a", IntegerType)))
    val lowerUpper = SqlObjectType(upperLower.fields.reverse)
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        wrappers.foreach(wrap => checkNoCommonType(wrap(upperLower), wrap(lowerUpper)))
        Seq[Expression](
          In(lit(upperLower), Seq(lit(lowerUpper))),
          EqualTo(lit(upperLower), lit(lowerUpper)),
          LessThan(lit(ArrayType(upperLower)), lit(ArrayType(lowerUpper))),
          ArrayContains(lit(ArrayType(upperLower)), lit(lowerUpper)),
          GetMapValue(lit(MapType(upperLower, IntegerType)), lit(lowerUpper)),
          Lag(lit(upperLower), Literal(1), lit(lowerUpper), ignoreNulls = false)
        ).foreach { e =>
          Seq(typeCoercion.InConversion, functions, implicitTypeCastsRule).foreach { rule =>
            assert(coerce(rule, e) == e)
          }
          assert(e.checkInputDataTypes().isFailure, e)
        }
      }
    }
  }

  test("SPARK-62177: type checks ignore the nullability of OBJECT attributes") {
    def obj(dataType: DataType, nullable: Boolean): SqlObjectType =
      SqlObjectType(Array(StructField("a", dataType, nullable)))
    def lit(dataType: DataType): Expression = Literal.create(null, dataType)
    def array(dataType: DataType): Expression = lit(ArrayType(dataType, containsNull = false))
    def map(keyType: DataType): Expression = lit(MapType(keyType, IntegerType))
    def lambda(dataType: DataType): Expression = LambdaFunction(lit(dataType), Nil)

    val expressions = Seq[(DataType, DataType) => Expression](
      (l, r) => ArraysOverlap(array(l), array(r)),
      (l, r) => MapContainsKey(map(l), lit(r)),
      (l, r) => ArrayContains(array(l), lit(r)),
      (l, r) => ArrayBinarySearch(array(l), lit(r)),
      (l, r) => ArrayAppend(array(l), lit(r)),
      (l, r) => ArrayPosition(array(l), lit(r)),
      (l, r) => ElementAt(map(l), lit(r)),
      (l, r) => ArrayRemove(array(l), lit(r)),
      (l, r) => ArrayInsert(array(l), Literal(1), lit(r), legacyNegativeIndex = false),
      (l, r) => MapZipWith(map(l), map(r), lambda(IntegerType)),
      (l, r) => ArrayAggregate(array(IntegerType), lit(l), lambda(r), LambdaFunction.identity),
      (l, r) => GetMapValue(map(l), lit(r)),
      (l, r) => Lag(lit(l), Literal(1), lit(r), ignoreNulls = false),
      (l, r) => In(lit(l), Seq(lit(r))),
      (l, r) => InSubquery(
        Seq(lit(l)), ListQuery(LocalRelation(AttributeReference("o", r)()), numCols = 1)))
    val (notNull, nullable) = (obj(IntegerType, false), obj(IntegerType, true))
    val rejected = expressions.flatMap(e => Seq(e(notNull, nullable), e(nullable, notNull)))
      .filter(_.checkInputDataTypes().isFailure)
    assert(rejected.isEmpty)
    val accepted = expressions.map(_(notNull, obj(LongType, false)))
      .filter(_.checkInputDataTypes().isSuccess)
    assert(accepted.isEmpty)
  }

  test("SPARK-62177: the key in a map lookup and the map get a common OBJECT type") {
    def obj(dataType: DataType, nullable: Boolean = false): SqlObjectType =
      SqlObjectType(Array(StructField("a", dataType, nullable)))
    def lit(dataType: DataType): Expression = Literal.create(null, dataType)
    def map(keyType: DataType): MapType = MapType(keyType, IntegerType)
    val (int, long) = (obj(IntegerType), obj(LongType))
    ruleTest(implicitTypeCastsRule,
      GetMapValue(lit(map(int)), lit(long)), GetMapValue(Cast(lit(map(int)), map(long)), lit(long)))
    ruleTest(implicitTypeCastsRule,
      GetMapValue(lit(map(long)), lit(int)), GetMapValue(lit(map(long)), Cast(lit(int), long)))
    // A difference only in nullability needs no cast.
    val nullable = obj(IntegerType, nullable = true)
    Seq(int -> nullable, nullable -> int).foreach { case (mapKey, key) =>
      val lookup = GetMapValue(lit(map(mapKey)), lit(key))
      ruleTest(implicitTypeCastsRule, lookup, lookup)
      assert(lookup.checkInputDataTypes().isSuccess)
    }
    // As for the array functions, the common type of INT and FLOAT is FLOAT in ANSI mode, too.
    val float = obj(FloatType)
    ruleTest(implicitTypeCastsRule, GetMapValue(lit(map(int)), lit(float)),
      GetMapValue(Cast(lit(map(int)), map(float)), lit(float)))
    ruleTest(implicitTypeCastsRule, GetMapValue(lit(map(float)), lit(int)),
      GetMapValue(lit(map(float)), Cast(lit(int), float)))
  }

  test("SPARK-62177: IN and array functions with OBJECT values") {
    def obj(dataType: DataType, nullable: Boolean = false): SqlObjectType =
      SqlObjectType(Array(StructField("a", dataType, nullable)))
    def lit(dataType: DataType): Expression = Literal.create(null, dataType)
    def array(dataType: DataType): Expression = lit(ArrayType(dataType, containsNull = false))
    val (int, long) = (obj(IntegerType), obj(LongType))
    val float = obj(FloatType)
    val nullableInt = obj(IntegerType, nullable = true)

    val in = typeCoercion.InConversion
    ruleTest(in, In(lit(int), Seq(lit(long))), In(Cast(lit(int), long), Seq(lit(long))))
    ruleTest(in, In(lit(int), Seq(lit(nullableInt))), In(lit(int), Seq(lit(nullableInt))))
    assert(In(lit(int), Seq(lit(nullableInt))).checkInputDataTypes().isSuccess)
    assert(In(lit(int), Seq(lit(long))).checkInputDataTypes().isFailure)

    Seq[(Expression, Expression) => Expression](
      ArrayContains(_, _), ArrayPosition(_, _), ArrayRemove(_, _), ArrayAppend(_, _),
      ArrayPrepend(_, _), ArrayInsert(_, Literal(1), _, legacyNegativeIndex = false)
    ).foreach { f =>
      ruleTest(implicitTypeCastsRule,
        f(array(int), lit(long)), f(Cast(array(int), ArrayType(long, false)), lit(long)))
      ruleTest(implicitTypeCastsRule,
        f(array(long), lit(int)), f(array(long), Cast(lit(int), long)))
      // These functions widen an integral type and FLOAT to FLOAT, also in ANSI mode.
      Seq(ByteType, ShortType, IntegerType, LongType).map(obj(_)).foreach { integral =>
        ruleTest(implicitTypeCastsRule, f(array(integral), lit(float)),
          f(Cast(array(integral), ArrayType(float, false)), lit(float)))
        ruleTest(implicitTypeCastsRule,
          f(array(float), lit(integral)), f(array(float), Cast(lit(integral), float)))
      }
      // A difference only in nullability needs no cast, which would copy the array for each row.
      Seq(int -> nullableInt, nullableInt -> int).foreach { case (element, value) =>
        val differs = f(array(element), lit(value))
        ruleTest(implicitTypeCastsRule, differs, differs)
        assert(differs.checkInputDataTypes().isSuccess)
      }
      val mismatch = f(array(int), lit(StructType(int.fields)))
      ruleTest(implicitTypeCastsRule, mismatch, mismatch)
      assert(mismatch.checkInputDataTypes().isFailure)
    }
  }
}

class TypeCoercionSuite extends TypeCoercionSuiteBase {
  import TypeCoercionSuite._

  // scalastyle:off line.size.limit
  // The following table shows all implicit data type conversions that are not visible to the user.
  // +----------------------+----------+-----------+-------------+----------+------------+-----------+------------+------------+-------------+------------+----------+---------------+------------+----------+-------------+----------+----------------------+---------------------+-------------+--------------+
  // | Source Type\CAST TO  | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | BinaryType | BooleanType | StringType | DateType | TimestampType | ArrayType  | MapType  | StructType  | NullType | CalendarIntervalType |     DecimalType     | NumericType | IntegralType |
  // +----------------------+----------+-----------+-------------+----------+------------+-----------+------------+------------+-------------+------------+----------+---------------+------------+----------+-------------+----------+----------------------+---------------------+-------------+--------------+
  // | ByteType             | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | X          | X           | StringType | X        | X             | X          | X        | X           | X        | X                    | DecimalType(3, 0)   | ByteType    | ByteType     |
  // | ShortType            | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | X          | X           | StringType | X        | X             | X          | X        | X           | X        | X                    | DecimalType(5, 0)   | ShortType   | ShortType    |
  // | IntegerType          | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | X          | X           | StringType | X        | X             | X          | X        | X           | X        | X                    | DecimalType(10, 0)  | IntegerType | IntegerType  |
  // | LongType             | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | X          | X           | StringType | X        | X             | X          | X        | X           | X        | X                    | DecimalType(20, 0)  | LongType    | LongType     |
  // | DoubleType           | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | X          | X           | StringType | X        | X             | X          | X        | X           | X        | X                    | DecimalType(30, 15) | DoubleType  | IntegerType  |
  // | FloatType            | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | X          | X           | StringType | X        | X             | X          | X        | X           | X        | X                    | DecimalType(14, 7)  | FloatType   | IntegerType  |
  // | Dec(10, 2)           | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | X          | X           | StringType | X        | X             | X          | X        | X           | X        | X                    | DecimalType(10, 2)  | Dec(10, 2)  | IntegerType  |
  // | BinaryType           | X        | X         | X           | X        | X          | X         | X          | BinaryType | X           | StringType | X        | X             | X          | X        | X           | X        | X                    | X                   | X           | X            |
  // | BooleanType          | X        | X         | X           | X        | X          | X         | X          | X          | BooleanType | StringType | X        | X             | X          | X        | X           | X        | X                    | X                   | X           | X            |
  // | StringType           | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | BinaryType | X           | StringType | DateType | TimestampType | X          | X        | X           | X        | X                    | DecimalType(38, 18) | DoubleType  | X            |
  // | DateType             | X        | X         | X           | X        | X          | X         | X          | X          | X           | StringType | DateType | TimestampType | X          | X        | X           | X        | X                    | X                   | X           | X            |
  // | TimestampType        | X        | X         | X           | X        | X          | X         | X          | X          | X           | StringType | DateType | TimestampType | X          | X        | X           | X        | X                    | X                   | X           | X            |
  // | ArrayType            | X        | X         | X           | X        | X          | X         | X          | X          | X           | X          | X        | X             | ArrayType* | X        | X           | X        | X                    | X                   | X           | X            |
  // | MapType              | X        | X         | X           | X        | X          | X         | X          | X          | X           | X          | X        | X             | X          | MapType* | X           | X        | X                    | X                   | X           | X            |
  // | StructType           | X        | X         | X           | X        | X          | X         | X          | X          | X           | X          | X        | X             | X          | X        | StructType* | X        | X                    | X                   | X           | X            |
  // | NullType             | ByteType | ShortType | IntegerType | LongType | DoubleType | FloatType | Dec(10, 2) | BinaryType | BooleanType | StringType | DateType | TimestampType | ArrayType  | MapType  | StructType  | NullType | CalendarIntervalType | DecimalType(38, 18) | DoubleType  | IntegerType  |
  // | CalendarIntervalType | X        | X         | X           | X        | X          | X         | X          | X          | X           | X          | X        | X             | X          | X        | X           | X        | CalendarIntervalType | X                   | X           | X            |
  // +----------------------+----------+-----------+-------------+----------+------------+-----------+------------+------------+-------------+------------+----------+---------------+------------+----------+-------------+----------+----------------------+---------------------+-------------+--------------+
  // Note: StructType* is castable when all the internal child types are castable according to the table.
  // Note: ArrayType* is castable when the element type is castable according to the table.
  // Note: MapType* is castable when both the key type and the value type are castable according to the table.
  // scalastyle:on line.size.limit
  override def implicitCast(e: Expression, expectedType: AbstractDataType): Option[Expression] =
    TypeCoercion.implicitCast(e, expectedType)

  override protected def implicitTypeCastsRule: TypeCoercionRule =
    TypeCoercion.ImplicitTypeCasts

  override def dateTimeOperationsRule: TypeCoercionRule = TypeCoercion.DateTimeOperations

  override protected def typeCoercion: TypeCoercionBase = TypeCoercion

  private def checkWidenType(
      widenFunc: (DataType, DataType) => Option[DataType],
      t1: DataType,
      t2: DataType,
      expected: Option[DataType],
      isSymmetric: Boolean = true): Unit = {
    var found = widenFunc(t1, t2)
    assert(found == expected,
      s"Expected $expected as wider common type for $t1 and $t2, found $found")
    // Test both directions to make sure the widening is symmetric.
    if (isSymmetric) {
      found = widenFunc(t2, t1)
      assert(found == expected,
        s"Expected $expected as wider common type for $t2 and $t1, found $found")
    }
  }

  test("implicit type cast - StringType") {
    val checkedType = StringType
    val nonCastableTypes =
      intervalTypes ++ complexTypes ++ Seq(BooleanType, NullType)
    checkTypeCasting(checkedType, castableTypes = allTypes.filterNot(nonCastableTypes.contains))
    shouldCast(checkedType, DecimalType, DecimalType.SYSTEM_DEFAULT)
    shouldCast(checkedType, NumericType, NumericType.defaultConcreteType)
    shouldCast(checkedType, AnyTimestampType, AnyTimestampType.defaultConcreteType)
    shouldCast(checkedType, AnyTimeType, AnyTimeType.defaultConcreteType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - ArrayType(StringType)") {
    val checkedType = ArrayType(StringType)
    val nonCastableTypes =
      intervalTypes ++ complexTypes ++ Seq(BooleanType, NullType)
    checkTypeCasting(checkedType,
      castableTypes = allTypes.filterNot(nonCastableTypes.contains).map(ArrayType(_)))
    nonCastableTypes.map(ArrayType(_)).foreach(shouldNotCast(checkedType, _))
    shouldNotCast(ArrayType(DoubleType, containsNull = false),
      ArrayType(LongType, containsNull = false))
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - StructType().add(\"a1\", StringType)") {
    val checkedType = new StructType().add("a1", StringType)
    checkTypeCasting(checkedType, castableTypes = Seq(checkedType))
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("implicit type cast - NullType") {
    val checkedType = NullType
    checkTypeCasting(checkedType, castableTypes = allTypes)
    shouldCast(checkedType, DecimalType, DecimalType.SYSTEM_DEFAULT)
    shouldCast(checkedType, NumericType, NumericType.defaultConcreteType)
    shouldCast(checkedType, IntegralType, IntegralType.defaultConcreteType)
  }

  test("implicit type cast - CalendarIntervalType") {
    val checkedType = CalendarIntervalType
    checkTypeCasting(checkedType, castableTypes = Seq(checkedType))
    shouldNotCast(checkedType, DecimalType)
    shouldNotCast(checkedType, NumericType)
    shouldNotCast(checkedType, IntegralType)
  }

  test("eligible implicit type cast - TypeCollection II") {
    shouldCast(StringType, TypeCollection(NumericType, BinaryType), DoubleType)
  }

  test("tightest common bound for types") {
    def widenTest(t1: DataType, t2: DataType, expected: Option[DataType]): Unit =
      checkWidenType(TypeCoercion.findTightestCommonType, t1, t2, expected)

    // Null
    widenTest(NullType, NullType, Some(NullType))

    // Boolean
    widenTest(NullType, BooleanType, Some(BooleanType))
    widenTest(BooleanType, BooleanType, Some(BooleanType))
    widenTest(IntegerType, BooleanType, None)
    widenTest(LongType, BooleanType, None)

    // Integral
    widenTest(NullType, ByteType, Some(ByteType))
    widenTest(NullType, IntegerType, Some(IntegerType))
    widenTest(NullType, LongType, Some(LongType))
    widenTest(ShortType, IntegerType, Some(IntegerType))
    widenTest(ShortType, LongType, Some(LongType))
    widenTest(IntegerType, LongType, Some(LongType))
    widenTest(LongType, LongType, Some(LongType))

    // Floating point
    widenTest(NullType, FloatType, Some(FloatType))
    widenTest(NullType, DoubleType, Some(DoubleType))
    widenTest(FloatType, DoubleType, Some(DoubleType))
    widenTest(FloatType, FloatType, Some(FloatType))
    widenTest(DoubleType, DoubleType, Some(DoubleType))

    // Geography with same fixed SRIDs.
    widenTest(GeographyType(4326), GeographyType(4326), Some(GeographyType(4326)))
    // Geography with mixed SRIDs.
    widenTest(GeographyType("ANY"), GeographyType("ANY"), Some(GeographyType("ANY")))
    widenTest(GeographyType("ANY"), GeographyType(4326), Some(GeographyType("ANY")))
    widenTest(GeographyType(4326), GeographyType("ANY"), Some(GeographyType("ANY")))
    // Geometry with same fixed SRIDs.
    widenTest(GeometryType(0), GeometryType(0), Some(GeometryType(0)))
    widenTest(GeometryType(3857), GeometryType(3857), Some(GeometryType(3857)))
    widenTest(GeometryType(4326), GeometryType(4326), Some(GeometryType(4326)))
    // Geometry with different fixed SRIDs.
    widenTest(GeometryType(0), GeometryType(3857), Some(GeometryType("ANY")))
    widenTest(GeometryType(3857), GeometryType(4326), Some(GeometryType("ANY")))
    widenTest(GeometryType(4326), GeometryType(0), Some(GeometryType("ANY")))
    // Geometry with mixed SRIDs.
    widenTest(GeometryType("ANY"), GeometryType("ANY"), Some(GeometryType("ANY")))
    widenTest(GeometryType("ANY"), GeometryType(4326), Some(GeometryType("ANY")))
    widenTest(GeometryType(4326), GeometryType("ANY"), Some(GeometryType("ANY")))

    // Integral mixed with floating point.
    widenTest(IntegerType, FloatType, Some(FloatType))
    widenTest(IntegerType, DoubleType, Some(DoubleType))
    widenTest(IntegerType, DoubleType, Some(DoubleType))
    widenTest(LongType, FloatType, Some(FloatType))
    widenTest(LongType, DoubleType, Some(DoubleType))

    // No up-casting for fixed-precision decimal (this is handled by arithmetic rules)
    widenTest(DecimalType(2, 1), DecimalType(3, 2), None)
    widenTest(DecimalType(2, 1), DoubleType, None)
    widenTest(DecimalType(2, 1), IntegerType, None)
    widenTest(DoubleType, DecimalType(2, 1), None)

    // StringType
    widenTest(NullType, StringType, Some(StringType))
    widenTest(StringType, StringType, Some(StringType))
    widenTest(IntegerType, StringType, None)
    widenTest(LongType, StringType, None)

    // TimestampType
    widenTest(NullType, TimestampType, Some(TimestampType))
    widenTest(TimestampType, TimestampType, Some(TimestampType))
    widenTest(DateType, TimestampType, Some(TimestampType))
    widenTest(IntegerType, TimestampType, None)
    widenTest(StringType, TimestampType, None)

    // Nanosecond-precision timestamp types (SPARK-57454).
    // nanos(p1) <-> nanos(p2) within the same family widen to the max precision.
    widenTest(TimestampLTZNanosType(7), TimestampLTZNanosType(9), Some(TimestampLTZNanosType(9)))
    widenTest(TimestampLTZNanosType(8), TimestampLTZNanosType(8), Some(TimestampLTZNanosType(8)))
    widenTest(TimestampNTZNanosType(7), TimestampNTZNanosType(9), Some(TimestampNTZNanosType(9)))
    // micro <-> nanos within the same family widen to the nanos type.
    widenTest(TimestampType, TimestampLTZNanosType(7), Some(TimestampLTZNanosType(7)))
    widenTest(TimestampNTZType, TimestampNTZNanosType(8), Some(TimestampNTZNanosType(8)))
    // Mixed time-zone families widen to the LTZ family (mirrors TIMESTAMP + TIMESTAMP_NTZ).
    widenTest(TimestampLTZNanosType(7), TimestampNTZNanosType(9), Some(TimestampLTZNanosType(9)))
    widenTest(TimestampLTZNanosType(7), TimestampNTZType, Some(TimestampLTZNanosType(7)))
    widenTest(TimestampType, TimestampNTZNanosType(9), Some(TimestampLTZNanosType(9)))
    // nanos <-> date widen to the nanos type of the same family.
    widenTest(DateType, TimestampLTZNanosType(8), Some(TimestampLTZNanosType(8)))
    widenTest(DateType, TimestampNTZNanosType(7), Some(TimestampNTZNanosType(7)))
    // nanos <-> TIME has no common datetime type.
    widenTest(TimestampLTZNanosType(9), TimeType(6), None)
    widenTest(TimestampNTZNanosType(9), TimeType(6), None)

    // TIME(p) types (SPARK-57585).
    // Two TIME operands widen to the larger fractional-seconds precision.
    widenTest(TimeType(3), TimeType(6), Some(TimeType(6)))
    widenTest(TimeType(6), TimeType(3), Some(TimeType(6)))
    widenTest(TimeType(0), TimeType(9), Some(TimeType(9)))
    widenTest(TimeType(6), TimeType(6), Some(TimeType(6)))
    // TIME has no common datetime type with DATE or the TIMESTAMP families.
    widenTest(TimeType(6), DateType, None)
    widenTest(TimeType(6), TimestampType, None)
    widenTest(TimeType(6), TimestampNTZType, None)
    // No common type with non-datetime types.
    widenTest(IntegerType, TimestampLTZNanosType(9), None)
    widenTest(StringType, TimestampNTZNanosType(9), None)

    // ComplexType
    widenTest(NullType,
      MapType(IntegerType, StringType, false),
      Some(MapType(IntegerType, StringType, false)))
    widenTest(NullType, StructType(Seq()), Some(StructType(Seq())))
    widenTest(StringType, MapType(IntegerType, StringType, true), None)
    widenTest(ArrayType(IntegerType), StructType(Seq()), None)

    widenTest(
      StructType(Seq(StructField("a", IntegerType))),
      StructType(Seq(StructField("b", IntegerType))),
      None)
    widenTest(
      StructType(Seq(StructField("a", IntegerType, nullable = false))),
      StructType(Seq(StructField("a", DoubleType, nullable = false))),
      Some(StructType(Seq(StructField("a", DoubleType, nullable = false)))))

    widenTest(
      StructType(Seq(StructField("a", IntegerType, nullable = false))),
      StructType(Seq(StructField("a", IntegerType, nullable = false))),
      Some(StructType(Seq(StructField("a", IntegerType, nullable = false)))))
    widenTest(
      StructType(Seq(StructField("a", IntegerType, nullable = false))),
      StructType(Seq(StructField("a", IntegerType, nullable = true))),
      Some(StructType(Seq(StructField("a", IntegerType, nullable = true)))))
    widenTest(
      StructType(Seq(StructField("a", IntegerType, nullable = true))),
      StructType(Seq(StructField("a", IntegerType, nullable = false))),
      Some(StructType(Seq(StructField("a", IntegerType, nullable = true)))))
    widenTest(
      StructType(Seq(StructField("a", IntegerType, nullable = true))),
      StructType(Seq(StructField("a", IntegerType, nullable = true))),
      Some(StructType(Seq(StructField("a", IntegerType, nullable = true)))))

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      widenTest(
        StructType(Seq(StructField("a", IntegerType))),
        StructType(Seq(StructField("A", IntegerType))),
        None)
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkWidenType(
        TypeCoercion.findTightestCommonType,
        StructType(Seq(StructField("a", IntegerType), StructField("B", IntegerType))),
        StructType(Seq(StructField("A", IntegerType), StructField("b", IntegerType))),
        Some(StructType(Seq(StructField("a", IntegerType), StructField("B", IntegerType)))),
        isSymmetric = false)
    }

    widenTest(
      ArrayType(IntegerType, containsNull = true),
      ArrayType(IntegerType, containsNull = false),
      Some(ArrayType(IntegerType, containsNull = true)))

    widenTest(
      ArrayType(NullType, containsNull = true),
      ArrayType(IntegerType, containsNull = false),
      Some(ArrayType(IntegerType, containsNull = true)))

    widenTest(
      MapType(IntegerType, StringType, valueContainsNull = true),
      MapType(IntegerType, StringType, valueContainsNull = false),
      Some(MapType(IntegerType, StringType, valueContainsNull = true)))

    widenTest(
      MapType(NullType, NullType, true),
      MapType(IntegerType, StringType, false),
      Some(MapType(IntegerType, StringType, true)))

    widenTest(
      new StructType()
        .add("arr", ArrayType(IntegerType, containsNull = true), nullable = false),
      new StructType()
        .add("arr", ArrayType(IntegerType, containsNull = false), nullable = true),
      Some(new StructType()
        .add("arr", ArrayType(IntegerType, containsNull = true), nullable = true)))

    widenTest(
      new StructType()
        .add("null", NullType, nullable = true),
      new StructType()
        .add("null", IntegerType, nullable = false),
      Some(new StructType()
        .add("null", IntegerType, nullable = true)))

    widenTest(
      ArrayType(NullType, containsNull = false),
      ArrayType(IntegerType, containsNull = false),
      Some(ArrayType(IntegerType, containsNull = false)))

    widenTest(MapType(NullType, NullType, false),
      MapType(IntegerType, StringType, false),
      Some(MapType(IntegerType, StringType, false)))

    widenTest(
      new StructType()
        .add("null", NullType, nullable = false),
      new StructType()
        .add("null", IntegerType, nullable = false),
      Some(new StructType()
        .add("null", IntegerType, nullable = false)))
  }

  test("wider common type for decimal and array") {
    def widenTestWithStringPromotion(
        t1: DataType,
        t2: DataType,
        expected: Option[DataType],
        isSymmetric: Boolean = true): Unit = {
      checkWidenType(TypeCoercion.findWiderTypeForTwo, t1, t2, expected, isSymmetric)
    }

    def widenTestWithoutStringPromotion(
        t1: DataType,
        t2: DataType,
        expected: Option[DataType],
        isSymmetric: Boolean = true): Unit = {
      checkWidenType(
        TypeCoercion.findWiderTypeWithoutStringPromotionForTwo, t1, t2, expected, isSymmetric)
    }

    // Decimal
    widenTestWithStringPromotion(
      DecimalType(2, 1), DecimalType(3, 2), Some(DecimalType(3, 2)))
    widenTestWithStringPromotion(
      DecimalType(2, 1), DoubleType, Some(DoubleType))
    widenTestWithStringPromotion(
      DecimalType(2, 1), IntegerType, Some(DecimalType(11, 1)))
    widenTestWithStringPromotion(
      DecimalType(2, 1), LongType, Some(DecimalType(21, 1)))

    // ArrayType
    widenTestWithStringPromotion(
      ArrayType(ShortType, containsNull = true),
      ArrayType(DoubleType, containsNull = false),
      Some(ArrayType(DoubleType, containsNull = true)))
    widenTestWithStringPromotion(
      ArrayType(TimestampType, containsNull = false),
      ArrayType(StringType, containsNull = true),
      Some(ArrayType(StringType, containsNull = true)))
    widenTestWithStringPromotion(
      ArrayType(ArrayType(IntegerType), containsNull = false),
      ArrayType(ArrayType(LongType), containsNull = false),
      Some(ArrayType(ArrayType(LongType), containsNull = false)))
    widenTestWithStringPromotion(
      ArrayType(MapType(IntegerType, FloatType), containsNull = false),
      ArrayType(MapType(LongType, DoubleType), containsNull = false),
      Some(ArrayType(MapType(LongType, DoubleType), containsNull = false)))
    widenTestWithStringPromotion(
      ArrayType(new StructType().add("num", ShortType), containsNull = false),
      ArrayType(new StructType().add("num", LongType), containsNull = false),
      Some(ArrayType(new StructType().add("num", LongType), containsNull = false)))
    widenTestWithStringPromotion(
      ArrayType(IntegerType, containsNull = false),
      ArrayType(DecimalType.IntDecimal, containsNull = false),
      Some(ArrayType(DecimalType.IntDecimal, containsNull = false)))
    widenTestWithStringPromotion(
      ArrayType(DecimalType(36, 0), containsNull = false),
      ArrayType(DecimalType(36, 35), containsNull = false),
      Some(ArrayType(DecimalType(38, 2), containsNull = false)))

    // MapType
    widenTestWithStringPromotion(
      MapType(ShortType, TimestampType, valueContainsNull = true),
      MapType(DoubleType, StringType, valueContainsNull = false),
      Some(MapType(DoubleType, StringType, valueContainsNull = true)))
    widenTestWithStringPromotion(
      MapType(IntegerType, ArrayType(TimestampType), valueContainsNull = false),
      MapType(LongType, ArrayType(StringType), valueContainsNull = true),
      Some(MapType(LongType, ArrayType(StringType), valueContainsNull = true)))
    widenTestWithStringPromotion(
      MapType(IntegerType, MapType(ShortType, TimestampType), valueContainsNull = false),
      MapType(LongType, MapType(DoubleType, StringType), valueContainsNull = false),
      Some(MapType(LongType, MapType(DoubleType, StringType), valueContainsNull = false)))
    widenTestWithStringPromotion(
      MapType(IntegerType, new StructType().add("num", ShortType), valueContainsNull = false),
      MapType(LongType, new StructType().add("num", LongType), valueContainsNull = false),
      Some(MapType(LongType, new StructType().add("num", LongType), valueContainsNull = false)))
    widenTestWithStringPromotion(
      MapType(StringType, IntegerType, valueContainsNull = false),
      MapType(StringType, DecimalType.IntDecimal, valueContainsNull = false),
      Some(MapType(StringType, DecimalType.IntDecimal, valueContainsNull = false)))
    widenTestWithStringPromotion(
      MapType(StringType, DecimalType(36, 0), valueContainsNull = false),
      MapType(StringType, DecimalType(36, 35), valueContainsNull = false),
      Some(MapType(StringType, DecimalType(38, 2), valueContainsNull = false)))
    widenTestWithStringPromotion(
      MapType(IntegerType, StringType, valueContainsNull = false),
      MapType(DecimalType.IntDecimal, StringType, valueContainsNull = false),
      Some(MapType(DecimalType.IntDecimal, StringType, valueContainsNull = false)))
    widenTestWithStringPromotion(
      MapType(DecimalType(36, 0), StringType, valueContainsNull = false),
      MapType(DecimalType(36, 35), StringType, valueContainsNull = false),
      Some(MapType(DecimalType(38, 2), StringType, valueContainsNull = false)))

    // StructType
    widenTestWithStringPromotion(
      new StructType()
        .add("num", ShortType, nullable = true).add("ts", StringType, nullable = false),
      new StructType()
        .add("num", DoubleType, nullable = false).add("ts", TimestampType, nullable = true),
      Some(new StructType()
        .add("num", DoubleType, nullable = true).add("ts", StringType, nullable = true)))
    widenTestWithStringPromotion(
      new StructType()
        .add("arr", ArrayType(ShortType, containsNull = false), nullable = false),
      new StructType()
        .add("arr", ArrayType(DoubleType, containsNull = true), nullable = false),
      Some(new StructType()
        .add("arr", ArrayType(DoubleType, containsNull = true), nullable = false)))
    widenTestWithStringPromotion(
      new StructType()
        .add("map", MapType(ShortType, TimestampType, valueContainsNull = true), nullable = false),
      new StructType()
        .add("map", MapType(DoubleType, StringType, valueContainsNull = false), nullable = false),
      Some(new StructType()
        .add("map", MapType(DoubleType, StringType, valueContainsNull = true), nullable = false)))
    widenTestWithStringPromotion(
      new StructType().add("num", IntegerType, nullable = false),
      new StructType().add("num", DecimalType.IntDecimal, nullable = false),
      Some(new StructType().add("num", DecimalType.IntDecimal, nullable = false)))
    widenTestWithStringPromotion(
      new StructType().add("num", DecimalType(36, 0), nullable = false),
      new StructType().add("num", DecimalType(36, 35), nullable = false),
      Some(new StructType().add("num", DecimalType(38, 2), nullable = false)))

    widenTestWithStringPromotion(
      new StructType().add("num", IntegerType),
      new StructType().add("num", LongType).add("str", StringType),
      None)
    widenTestWithoutStringPromotion(
      new StructType().add("num", IntegerType),
      new StructType().add("num", LongType).add("str", StringType),
      None)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      widenTestWithStringPromotion(
        new StructType().add("a", IntegerType),
        new StructType().add("A", LongType),
        None)
      widenTestWithoutStringPromotion(
        new StructType().add("a", IntegerType),
        new StructType().add("A", LongType),
        None)
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      widenTestWithStringPromotion(
        new StructType().add("a", IntegerType),
        new StructType().add("A", LongType),
        Some(new StructType().add("a", LongType)),
        isSymmetric = false)
      widenTestWithoutStringPromotion(
        new StructType().add("a", IntegerType),
        new StructType().add("A", LongType),
        Some(new StructType().add("a", LongType)),
        isSymmetric = false)
    }

    // Without string promotion
    widenTestWithoutStringPromotion(IntegerType, StringType, None)
    widenTestWithoutStringPromotion(StringType, TimestampType, None)
    widenTestWithoutStringPromotion(ArrayType(LongType), ArrayType(StringType), None)
    widenTestWithoutStringPromotion(ArrayType(StringType), ArrayType(TimestampType), None)
    widenTestWithoutStringPromotion(
      MapType(LongType, IntegerType), MapType(StringType, IntegerType), None)
    widenTestWithoutStringPromotion(
      MapType(IntegerType, LongType), MapType(IntegerType, StringType), None)
    widenTestWithoutStringPromotion(
      MapType(StringType, IntegerType), MapType(TimestampType, IntegerType), None)
    widenTestWithoutStringPromotion(
      MapType(IntegerType, StringType), MapType(IntegerType, TimestampType), None)
    widenTestWithoutStringPromotion(
      new StructType().add("a", IntegerType),
      new StructType().add("a", StringType),
      None)
    widenTestWithoutStringPromotion(
      new StructType().add("a", StringType),
      new StructType().add("a", IntegerType),
      None)

    // String promotion
    widenTestWithStringPromotion(IntegerType, StringType, Some(StringType))
    widenTestWithStringPromotion(StringType, TimestampType, Some(StringType))
    widenTestWithStringPromotion(
      ArrayType(LongType), ArrayType(StringType), Some(ArrayType(StringType)))
    widenTestWithStringPromotion(
      ArrayType(StringType), ArrayType(TimestampType), Some(ArrayType(StringType)))
    widenTestWithStringPromotion(
      MapType(LongType, IntegerType),
      MapType(StringType, IntegerType),
      Some(MapType(StringType, IntegerType)))
    widenTestWithStringPromotion(
      MapType(IntegerType, LongType),
      MapType(IntegerType, StringType),
      Some(MapType(IntegerType, StringType)))
    widenTestWithStringPromotion(
      MapType(StringType, IntegerType),
      MapType(TimestampType, IntegerType),
      Some(MapType(StringType, IntegerType)))
    widenTestWithStringPromotion(
      MapType(IntegerType, StringType),
      MapType(IntegerType, TimestampType),
      Some(MapType(IntegerType, StringType)))
    widenTestWithStringPromotion(
      new StructType().add("a", IntegerType),
      new StructType().add("a", StringType),
      Some(new StructType().add("a", StringType)))
    widenTestWithStringPromotion(
      new StructType().add("a", StringType),
      new StructType().add("a", IntegerType),
      Some(new StructType().add("a", StringType)))

    // Nanosecond-precision timestamp types (SPARK-57454).
    widenTestWithStringPromotion(
      TimestampType, TimestampLTZNanosType(9), Some(TimestampLTZNanosType(9)))
    widenTestWithStringPromotion(
      TimestampLTZNanosType(7), TimestampNTZNanosType(9), Some(TimestampLTZNanosType(9)))
    widenTestWithStringPromotion(
      DateType, TimestampNTZNanosType(7), Some(TimestampNTZNanosType(7)))
    widenTestWithoutStringPromotion(
      TimestampType, TimestampLTZNanosType(9), Some(TimestampLTZNanosType(9)))
    widenTestWithoutStringPromotion(
      ArrayType(TimestampType), ArrayType(TimestampNTZNanosType(8)),
      Some(ArrayType(TimestampLTZNanosType(8))))
    // nanos <-> string promotes to string with promotion, no common type without it.
    widenTestWithStringPromotion(StringType, TimestampLTZNanosType(9), Some(StringType))
    widenTestWithoutStringPromotion(StringType, TimestampNTZNanosType(9), None)
  }

  test("cast NullType for expressions that implement ExpectsInputTypes") {
    ruleTest(TypeCoercion.ImplicitTypeCasts,
      AnyTypeUnaryExpression(Literal.create(null, NullType)),
      AnyTypeUnaryExpression(Literal.create(null, NullType)))

    ruleTest(TypeCoercion.ImplicitTypeCasts,
      NumericTypeUnaryExpression(Literal.create(null, NullType)),
      NumericTypeUnaryExpression(Literal.create(null, DoubleType)))

    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val charLit = Literal.create("ab", CharType(2))
      ruleTest(TypeCoercion.ImplicitTypeCasts,
        Upper(charLit),
        Upper(Cast(charLit, StringType)))
    }
  }

  test("coerce JsonTuple children without the NullType rewrite") {
    val json = Literal("""{"a":1}""")
    val nullField = Literal.create(null, NullType)
    val intField = Literal(1)

    // JsonTuple keeps its own NON_STRING_TYPE check, so these stay for checkInputDataTypes.
    ruleTest(TypeCoercion.ImplicitTypeCasts,
      JsonTuple(Seq(json, nullField)),
      JsonTuple(Seq(json, nullField)))
    ruleTest(TypeCoercion.ImplicitTypeCasts,
      JsonTuple(Seq(json, intField)),
      JsonTuple(Seq(json, intField)))

    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val charLit = Literal.create("ab", CharType(2))
      ruleTest(TypeCoercion.ImplicitTypeCasts,
        JsonTuple(Seq(charLit, charLit)),
        JsonTuple(Seq(Cast(charLit, StringType), Cast(charLit, StringType))))
    }
  }

  test("cast NullType for binary operators") {
    ruleTest(TypeCoercion.ImplicitTypeCasts,
      AnyTypeBinaryOperator(Literal.create(null, NullType), Literal.create(null, NullType)),
      AnyTypeBinaryOperator(Literal.create(null, NullType), Literal.create(null, NullType)))

    ruleTest(TypeCoercion.ImplicitTypeCasts,
      NumericTypeBinaryOperator(Literal.create(null, NullType), Literal.create(null, NullType)),
      NumericTypeBinaryOperator(Literal.create(null, DoubleType), Literal.create(null, DoubleType)))
  }

  test("SPARK-62160: OBJECT equality coerces matching attributes field-wise") {
    def objectType(fields: StructField*): SqlObjectType = SqlObjectType(fields.toArray)
    val objectInt = objectType(StructField("a", IntegerType, nullable = false))
    val objectLong = objectType(StructField("a", LongType, nullable = false))
    val objectNullableInt = objectType(StructField("a", IntegerType, nullable = true))
    val objectTwo = objectType(
      StructField("a", IntegerType, nullable = false),
      StructField("b", StringType, nullable = true))
    val objectCased = objectType(StructField("A", IntegerType, nullable = false))
    val objectRenamed = objectType(
      StructField("a", IntegerType, nullable = false),
      StructField("c", StringType, nullable = true))
    val objectReordered = objectType(
      StructField("b", StringType, nullable = true),
      StructField("a", IntegerType, nullable = false))
    val structInt = new StructType().add("a", IntegerType, nullable = false)
    def lit(dt: SqlObjectType, value: Row): Literal = Literal.create(value, dt)

    // Matching attribute names unify corresponding attribute types like STRUCT fields do.
    ruleTest(implicitTypeCastsRule,
      EqualTo(lit(objectInt, Row(1)), lit(objectLong, Row(1L))),
      EqualTo(Cast(lit(objectInt, Row(1)), objectLong), lit(objectLong, Row(1L))))
    ruleTest(implicitTypeCastsRule,
      EqualNullSafe(lit(objectInt, Row(1)), lit(objectLong, Row(1L))),
      EqualNullSafe(Cast(lit(objectInt, Row(1)), objectLong), lit(objectLong, Row(1L))))

    // Attribute names match under the case-insensitive resolver.
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      ruleTest(implicitTypeCastsRule,
        EqualTo(lit(objectInt, Row(1)), lit(objectCased, Row(1))),
        EqualTo(lit(objectInt, Row(1)), Cast(lit(objectCased, Row(1)), objectInt)))
    }

    // Nullability-only differences unify on the nullable OBJECT.
    ruleTest(implicitTypeCastsRule,
      EqualTo(lit(objectInt, Row(1)), Literal.create(null, objectNullableInt)),
      EqualTo(Cast(lit(objectInt, Row(1)), objectNullableInt),
        Literal.create(null, objectNullableInt)))

    // A name or attribute-order mismatch is left unchanged for the type check to reject.
    ruleTest(implicitTypeCastsRule,
      EqualTo(lit(objectTwo, Row(1, "x")), lit(objectRenamed, Row(1, "x"))),
      EqualTo(lit(objectTwo, Row(1, "x")), lit(objectRenamed, Row(1, "x"))))
    ruleTest(implicitTypeCastsRule,
      EqualTo(lit(objectTwo, Row(1, "x")), lit(objectReordered, Row("x", 1))),
      EqualTo(lit(objectTwo, Row(1, "x")), lit(objectReordered, Row("x", 1))))

    // Ordering comparisons coerce their operands in the same way (SPARK-62161).
    Seq[(Expression, Expression) => Expression](
      LessThan(_, _), LessThanOrEqual(_, _), GreaterThan(_, _), GreaterThanOrEqual(_, _)
    ).foreach { comparison =>
      ruleTest(implicitTypeCastsRule,
        comparison(lit(objectInt, Row(1)), lit(objectLong, Row(1L))),
        comparison(Cast(lit(objectInt, Row(1)), objectLong), lit(objectLong, Row(1L))))
      ruleTest(implicitTypeCastsRule,
        comparison(lit(objectTwo, Row(1, "x")), lit(objectReordered, Row("x", 1))),
        comparison(lit(objectTwo, Row(1, "x")), lit(objectReordered, Row("x", 1))))
    }

    // OBJECTs nested in an ARRAY or STRUCT follow the same rules.
    Seq[DataType => DataType](
      ArrayType(_, containsNull = false), new StructType().add("o", _, nullable = false)
    ).foreach { nest =>
      def value(dt: DataType): Expression = Literal.create(null, nest(dt))
      Seq(objectLong -> objectLong, objectNullableInt -> objectNullableInt,
          objectCased -> objectInt).foreach { case (right, common) =>
        def cast(dt: DataType): Expression =
          if (dt == common) value(dt) else Cast(value(dt), nest(common))
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          Seq[(Expression, Expression) => Expression](EqualTo(_, _), LessThan(_, _)).foreach { c =>
            ruleTest(implicitTypeCastsRule, c(value(objectInt), value(right)),
              c(cast(objectInt), cast(right)))
          }
        }
      }
      ruleTest(implicitTypeCastsRule,
        EqualTo(value(objectTwo), value(objectReordered)),
        EqualTo(value(objectTwo), value(objectReordered)))
    }

    // OBJECT and STRUCT remain incompatible types.
    ruleTest(implicitTypeCastsRule,
      EqualTo(lit(objectInt, Row(1)), Literal.create(Row(1), structInt)),
      EqualTo(lit(objectInt, Row(1)), Literal.create(Row(1), structInt)))
  }

  test("coalesce casts") {
    val rule = TypeCoercion.FunctionArgumentConversion

    val intLit = Literal(1)
    val longLit = Literal.create(1L)
    val doubleLit = Literal(1.0)
    val stringLit = Literal.create("c", StringType)
    val nullLit = Literal.create(null, NullType)
    val floatNullLit = Literal.create(null, FloatType)
    val floatLit = Literal.create(1.0f, FloatType)
    val timestampLit = Literal.create(Timestamp.valueOf("2017-04-12 00:00:00"), TimestampType)
    val decimalLit = Literal(new java.math.BigDecimal("1000000000000000000000"))
    val tsArrayLit = Literal(Array(new Timestamp(System.currentTimeMillis())))
    val strArrayLit = Literal(Array("c"))
    val intArrayLit = Literal(Array(1))

    ruleTest(rule,
      Coalesce(Seq(doubleLit, intLit, floatLit)),
      Coalesce(Seq(doubleLit, Cast(intLit, DoubleType), Cast(floatLit, DoubleType))))

    ruleTest(rule,
      Coalesce(Seq(longLit, intLit, decimalLit)),
      Coalesce(Seq(Cast(longLit, DecimalType(22, 0)),
        Cast(intLit, DecimalType(22, 0)), decimalLit)))

    ruleTest(rule,
      Coalesce(Seq(nullLit, intLit)),
      Coalesce(Seq(Cast(nullLit, IntegerType), intLit)))

    ruleTest(rule,
      Coalesce(Seq(timestampLit, stringLit)),
      Coalesce(Seq(Cast(timestampLit, StringType), stringLit)))

    ruleTest(rule,
      Coalesce(Seq(nullLit, floatNullLit, intLit)),
      Coalesce(Seq(Cast(nullLit, FloatType), floatNullLit, Cast(intLit, FloatType))))

    ruleTest(rule,
      Coalesce(Seq(nullLit, intLit, decimalLit, doubleLit)),
      Coalesce(Seq(Cast(nullLit, DoubleType), Cast(intLit, DoubleType),
        Cast(decimalLit, DoubleType), doubleLit)))

    ruleTest(rule,
      Coalesce(Seq(nullLit, floatNullLit, doubleLit, stringLit)),
      Coalesce(Seq(Cast(nullLit, StringType), Cast(floatNullLit, StringType),
        Cast(doubleLit, StringType), stringLit)))

    ruleTest(rule,
      Coalesce(Seq(timestampLit, intLit, stringLit)),
      Coalesce(Seq(Cast(timestampLit, StringType), Cast(intLit, StringType), stringLit)))

    ruleTest(rule,
      Coalesce(Seq(tsArrayLit, intArrayLit, strArrayLit)),
      Coalesce(Seq(Cast(tsArrayLit, ArrayType(StringType)),
        Cast(intArrayLit, ArrayType(StringType)), strArrayLit)))
  }

  test("CreateArray casts") {
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateArray(Literal(1.0)
        :: Literal(1)
        :: Literal.create(1.0f, FloatType)
        :: Nil),
      CreateArray(Literal(1.0)
        :: Cast(Literal(1), DoubleType)
        :: Cast(Literal.create(1.0f, FloatType), DoubleType)
        :: Nil))

    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateArray(Literal(1.0)
        :: Literal(1)
        :: Literal("a")
        :: Nil),
      CreateArray(Cast(Literal(1.0), StringType)
        :: Cast(Literal(1), StringType)
        :: Literal("a")
        :: Nil))

    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateArray(Literal.create(null, DecimalType(5, 3))
        :: Literal(1)
        :: Nil),
      CreateArray(Literal.create(null, DecimalType(5, 3)).cast(DecimalType(13, 3))
        :: Literal(1).cast(DecimalType(13, 3))
        :: Nil))

    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateArray(Literal.create(null, DecimalType(5, 3))
        :: Literal.create(null, DecimalType(22, 10))
        :: Literal.create(null, DecimalType(38, 38))
        :: Nil),
      CreateArray(Literal.create(null, DecimalType(5, 3)).cast(DecimalType(38, 26))
        :: Literal.create(null, DecimalType(22, 10)).cast(DecimalType(38, 26))
        :: Literal.create(null, DecimalType(38, 38)).cast(DecimalType(38, 26))
        :: Nil))
  }

  test("CreateMap casts") {
    // type coercion for map keys
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateMap(Literal(1)
        :: Literal("a")
        :: Literal.create(2.0f, FloatType)
        :: Literal("b")
        :: Nil),
      CreateMap(Cast(Literal(1), FloatType)
        :: Literal("a")
        :: Literal.create(2.0f, FloatType)
        :: Literal("b")
        :: Nil))
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateMap(Literal.create(null, DecimalType(5, 3))
        :: Literal("a")
        :: Literal.create(2.0f, FloatType)
        :: Literal("b")
        :: Nil),
      CreateMap(Literal.create(null, DecimalType(5, 3)).cast(DoubleType)
        :: Literal("a")
        :: Literal.create(2.0f, FloatType).cast(DoubleType)
        :: Literal("b")
        :: Nil))
    // type coercion for map values
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateMap(Literal(1)
        :: Literal("a")
        :: Literal(2)
        :: Literal(3.0)
        :: Nil),
      CreateMap(Literal(1)
        :: Literal("a")
        :: Literal(2)
        :: Cast(Literal(3.0), StringType)
        :: Nil))
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateMap(Literal(1)
        :: Literal.create(null, DecimalType(38, 0))
        :: Literal(2)
        :: Literal.create(null, DecimalType(38, 38))
        :: Nil),
      CreateMap(Literal(1)
        :: Literal.create(null, DecimalType(38, 0))
        :: Literal(2)
        :: Literal.create(null, DecimalType(38, 38)).cast(DecimalType(38, 0))
        :: Nil))
    // type coercion for both map keys and values
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      CreateMap(Literal(1)
        :: Literal("a")
        :: Literal(2.0)
        :: Literal(3.0)
        :: Nil),
      CreateMap(Cast(Literal(1), DoubleType)
        :: Literal("a")
        :: Literal(2.0)
        :: Cast(Literal(3.0), StringType)
        :: Nil))
  }

  test("greatest/least cast") {
    for (operator <- Seq[(Seq[Expression] => Expression)](Greatest, Least)) {
      ruleTest(TypeCoercion.FunctionArgumentConversion,
        operator(Literal(1.0)
          :: Literal(1)
          :: Literal.create(1.0f, FloatType)
          :: Nil),
        operator(Literal(1.0)
          :: Cast(Literal(1), DoubleType)
          :: Cast(Literal.create(1.0f, FloatType), DoubleType)
          :: Nil))
      ruleTest(TypeCoercion.FunctionArgumentConversion,
        operator(Literal(1L)
          :: Literal(1)
          :: Literal(new java.math.BigDecimal("1000000000000000000000"))
          :: Nil),
        operator(Cast(Literal(1L), DecimalType(22, 0))
          :: Cast(Literal(1), DecimalType(22, 0))
          :: Literal(new java.math.BigDecimal("1000000000000000000000"))
          :: Nil))
      ruleTest(TypeCoercion.FunctionArgumentConversion,
        operator(Literal(1.0)
          :: Literal.create(null, DecimalType(10, 5))
          :: Literal(1)
          :: Nil),
        operator(Literal(1.0)
          :: Literal.create(null, DecimalType(10, 5)).cast(DoubleType)
          :: Literal(1).cast(DoubleType)
          :: Nil))
      ruleTest(TypeCoercion.FunctionArgumentConversion,
        operator(Literal.create(null, DecimalType(15, 0))
          :: Literal.create(null, DecimalType(10, 5))
          :: Literal(1)
          :: Nil),
        operator(Literal.create(null, DecimalType(15, 0)).cast(DecimalType(20, 5))
          :: Literal.create(null, DecimalType(10, 5)).cast(DecimalType(20, 5))
          :: Literal(1).cast(DecimalType(20, 5))
          :: Nil))
      ruleTest(TypeCoercion.FunctionArgumentConversion,
        operator(Literal.create(2L, LongType)
          :: Literal(1)
          :: Literal.create(null, DecimalType(10, 5))
          :: Nil),
        operator(Literal.create(2L, LongType).cast(DecimalType(25, 5))
          :: Literal(1).cast(DecimalType(25, 5))
          :: Literal.create(null, DecimalType(10, 5)).cast(DecimalType(25, 5))
          :: Nil))
    }
  }

  test("nanvl casts") {
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      NaNvl(Literal.create(1.0f, FloatType), Literal.create(1.0, DoubleType)),
      NaNvl(Cast(Literal.create(1.0f, FloatType), DoubleType), Literal.create(1.0, DoubleType)))
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      NaNvl(Literal.create(1.0, DoubleType), Literal.create(1.0f, FloatType)),
      NaNvl(Literal.create(1.0, DoubleType), Cast(Literal.create(1.0f, FloatType), DoubleType)))
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      NaNvl(Literal.create(1.0, DoubleType), Literal.create(1.0, DoubleType)),
      NaNvl(Literal.create(1.0, DoubleType), Literal.create(1.0, DoubleType)))
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      NaNvl(Literal.create(1.0f, FloatType), Literal.create(null, NullType)),
      NaNvl(Literal.create(1.0f, FloatType), Cast(Literal.create(null, NullType), FloatType)))
    ruleTest(TypeCoercion.FunctionArgumentConversion,
      NaNvl(Literal.create(1.0, DoubleType), Literal.create(null, NullType)),
      NaNvl(Literal.create(1.0, DoubleType), Cast(Literal.create(null, NullType), DoubleType)))
  }

  test("type coercion for If") {
    val rule = TypeCoercion.IfCoercion
    val intLit = Literal(1)
    val doubleLit = Literal(1.0)
    val trueLit = Literal.create(true, BooleanType)
    val falseLit = Literal.create(false, BooleanType)
    val stringLit = Literal.create("c", StringType)
    val floatLit = Literal.create(1.0f, FloatType)
    val timestampLit = Literal.create(Timestamp.valueOf("2017-04-12 00:00:00"), TimestampType)
    val decimalLit = Literal(new java.math.BigDecimal("1000000000000000000000"))

    ruleTest(rule,
      If(Literal(true), Literal(1), Literal(1L)),
      If(Literal(true), Cast(Literal(1), LongType), Literal(1L)))

    ruleTest(rule,
      If(Literal.create(null, NullType), Literal(1), Literal(1)),
      If(Literal.create(null, BooleanType), Literal(1), Literal(1)))

    ruleTest(rule,
      If(AssertTrue(trueLit), Literal(1), Literal(2)),
      If(Cast(AssertTrue(trueLit), BooleanType), Literal(1), Literal(2)))

    ruleTest(rule,
      If(AssertTrue(falseLit), Literal(1), Literal(2)),
      If(Cast(AssertTrue(falseLit), BooleanType), Literal(1), Literal(2)))

    ruleTest(rule,
      If(trueLit, intLit, doubleLit),
      If(trueLit, Cast(intLit, DoubleType), doubleLit))

    ruleTest(rule,
      If(trueLit, floatLit, doubleLit),
      If(trueLit, Cast(floatLit, DoubleType), doubleLit))

    ruleTest(rule,
      If(trueLit, floatLit, decimalLit),
      If(trueLit, Cast(floatLit, DoubleType), Cast(decimalLit, DoubleType)))

    ruleTest(rule,
      If(falseLit, stringLit, doubleLit),
      If(falseLit, stringLit, Cast(doubleLit, StringType)))

    ruleTest(rule,
      If(trueLit, timestampLit, stringLit),
      If(trueLit, Cast(timestampLit, StringType), stringLit))
  }

  test("type coercion for CaseKeyWhen") {
    ruleTest(TypeCoercion.ImplicitTypeCasts,
      CaseKeyWhen(Literal(1.toShort), Seq(Literal(1), Literal("a"))),
      CaseKeyWhen(Cast(Literal(1.toShort), IntegerType), Seq(Literal(1), Literal("a")))
    )
    ruleTest(TypeCoercion.CaseWhenCoercion,
      CaseKeyWhen(Literal(true), Seq(Literal(1), Literal("a"))),
      CaseKeyWhen(Literal(true), Seq(Literal(1), Literal("a")))
    )
    ruleTest(TypeCoercion.CaseWhenCoercion,
      CaseWhen(Seq((Literal(true), Literal(1.2))),
        Literal.create(BigDecimal.valueOf(1), DecimalType(7, 2))),
      CaseWhen(Seq((Literal(true), Literal(1.2))),
        Cast(Literal.create(BigDecimal.valueOf(1), DecimalType(7, 2)), DoubleType))
    )
    ruleTest(TypeCoercion.CaseWhenCoercion,
      CaseWhen(Seq((Literal(true), Literal(100L))),
        Literal.create(BigDecimal.valueOf(1), DecimalType(7, 2))),
      CaseWhen(Seq((Literal(true), Cast(Literal(100L), DecimalType(22, 2)))),
        Cast(Literal.create(BigDecimal.valueOf(1), DecimalType(7, 2)), DecimalType(22, 2)))
    )
  }

  test("type coercion for Stack") {
    val rule = TypeCoercion.StackCoercion

    ruleTest(rule,
      Stack(Seq(Literal(3), Literal(1), Literal(2), Literal(null))),
      Stack(Seq(Literal(3), Literal(1), Literal(2), Literal.create(null, IntegerType))))
    ruleTest(rule,
      Stack(Seq(Literal(3), Literal(1.0), Literal(null), Literal(3.0))),
      Stack(Seq(Literal(3), Literal(1.0), Literal.create(null, DoubleType), Literal(3.0))))
    ruleTest(rule,
      Stack(Seq(Literal(3), Literal(null), Literal("2"), Literal("3"))),
      Stack(Seq(Literal(3), Literal.create(null, StringType), Literal("2"), Literal("3"))))
    ruleTest(rule,
      Stack(Seq(Literal(3), Literal(null), Literal(null), Literal(null))),
      Stack(Seq(Literal(3), Literal(null), Literal(null), Literal(null))))

    ruleTest(rule,
      Stack(Seq(Literal(2),
        Literal(1), Literal("2"),
        Literal(null), Literal(null))),
      Stack(Seq(Literal(2),
        Literal(1), Literal("2"),
        Literal.create(null, IntegerType), Literal.create(null, StringType))))

    ruleTest(rule,
      Stack(Seq(Literal(2),
        Literal(1), Literal(null),
        Literal(null), Literal("2"))),
      Stack(Seq(Literal(2),
        Literal(1), Literal.create(null, StringType),
        Literal.create(null, IntegerType), Literal("2"))))

    ruleTest(rule,
      Stack(Seq(Literal(2),
        Literal(null), Literal(1),
        Literal("2"), Literal(null))),
      Stack(Seq(Literal(2),
        Literal.create(null, StringType), Literal(1),
        Literal("2"), Literal.create(null, IntegerType))))

    ruleTest(rule,
      Stack(Seq(Literal(2),
        Literal(null), Literal(null),
        Literal(1), Literal("2"))),
      Stack(Seq(Literal(2),
        Literal.create(null, IntegerType), Literal.create(null, StringType),
        Literal(1), Literal("2"))))

    ruleTest(rule,
      Stack(Seq(Subtract(Literal(3), Literal(1)),
        Literal(1), Literal("2"),
        Literal(null), Literal(null))),
      Stack(Seq(Subtract(Literal(3), Literal(1)),
        Literal(1), Literal("2"),
        Literal.create(null, IntegerType), Literal.create(null, StringType))))
  }

  test("BooleanEquality type cast") {
    val be = TypeCoercion.BooleanEquality
    // Use something more than a literal to avoid triggering the simplification rules.
    val one = Add(Literal(Decimal(1)), Literal(Decimal(0)))

    ruleTest(be,
      EqualTo(Literal(true), one),
      EqualTo(Cast(Literal(true), one.dataType), one)
    )

    ruleTest(be,
      EqualTo(one, Literal(true)),
      EqualTo(one, Cast(Literal(true), one.dataType))
    )

    ruleTest(be,
      EqualNullSafe(Literal(true), one),
      EqualNullSafe(Cast(Literal(true), one.dataType), one)
    )

    ruleTest(be,
      EqualNullSafe(one, Literal(true)),
      EqualNullSafe(one, Cast(Literal(true), one.dataType))
    )
  }

  test("BooleanEquality simplification") {
    val be = TypeCoercion.BooleanEquality

    ruleTest(be,
      EqualTo(Literal(true), Literal(1)),
      Literal(true)
    )
    ruleTest(be,
      EqualTo(Literal(true), Literal(0)),
      Not(Literal(true))
    )
    ruleTest(be,
      EqualNullSafe(Literal(true), Literal(1)),
      And(IsNotNull(Literal(true)), Literal(true))
    )
    ruleTest(be,
      EqualNullSafe(Literal(true), Literal(0)),
      And(IsNotNull(Literal(true)), Not(Literal(true)))
    )

    ruleTest(be,
      EqualTo(Literal(true), Literal(1L)),
      Literal(true)
    )
    ruleTest(be,
      EqualTo(Literal(new java.math.BigDecimal(1)), Literal(true)),
      Literal(true)
    )
    ruleTest(be,
      EqualTo(Literal(BigDecimal(0)), Literal(true)),
      Not(Literal(true))
    )
    ruleTest(be,
      EqualTo(Literal(Decimal(1)), Literal(true)),
      Literal(true)
    )
    ruleTest(be,
      EqualTo(Literal.create(Decimal(1), DecimalType(8, 0)), Literal(true)),
      Literal(true)
    )
  }

  private def checkOutput(logical: LogicalPlan, expectTypes: Seq[DataType]): Unit = {
    logical.output.zip(expectTypes).foreach { case (attr, dt) =>
      assert(attr.dataType === dt)
    }
  }

  private val timeZoneResolver = ResolveTimeZone

  private def widenSetOperationTypes(plan: LogicalPlan): LogicalPlan = {
    timeZoneResolver(TypeCoercion.WidenSetOperationTypes(plan))
  }

  test("WidenSetOperationTypes for except and intersect") {
    val firstTable = LocalRelation(
      AttributeReference("i", IntegerType)(),
      AttributeReference("u", DecimalType.SYSTEM_DEFAULT)(),
      AttributeReference("b", ByteType)(),
      AttributeReference("d", DoubleType)())
    val secondTable = LocalRelation(
      AttributeReference("s", StringType)(),
      AttributeReference("d", DecimalType(2, 1))(),
      AttributeReference("f", FloatType)(),
      AttributeReference("l", LongType)())

    val expectedTypes = Seq(StringType, DecimalType.SYSTEM_DEFAULT, FloatType, DoubleType)

    val r1 = widenSetOperationTypes(
      Except(firstTable, secondTable, isAll = false)).asInstanceOf[Except]
    val r2 = widenSetOperationTypes(
      Intersect(firstTable, secondTable, isAll = false)).asInstanceOf[Intersect]
    checkOutput(r1.left, expectedTypes)
    checkOutput(r1.right, expectedTypes)
    checkOutput(r2.left, expectedTypes)
    checkOutput(r2.right, expectedTypes)

    // Check if a Project is added
    assert(r1.left.isInstanceOf[Project])
    assert(r1.right.isInstanceOf[Project])
    assert(r2.left.isInstanceOf[Project])
    assert(r2.right.isInstanceOf[Project])
  }

  test("WidenSetOperationTypes for union") {
    val firstTable = LocalRelation(
      AttributeReference("i", IntegerType)(),
      AttributeReference("u", DecimalType.SYSTEM_DEFAULT)(),
      AttributeReference("b", ByteType)(),
      AttributeReference("d", DoubleType)())
    val secondTable = LocalRelation(
      AttributeReference("s", StringType)(),
      AttributeReference("d", DecimalType(2, 1))(),
      AttributeReference("f", FloatType)(),
      AttributeReference("l", LongType)())
    val thirdTable = LocalRelation(
      AttributeReference("m", StringType)(),
      AttributeReference("n", DecimalType.SYSTEM_DEFAULT)(),
      AttributeReference("p", FloatType)(),
      AttributeReference("q", DoubleType)())
    val forthTable = LocalRelation(
      AttributeReference("m", StringType)(),
      AttributeReference("n", DecimalType.SYSTEM_DEFAULT)(),
      AttributeReference("p", ByteType)(),
      AttributeReference("q", DoubleType)())

    val expectedTypes = Seq(StringType, DecimalType.SYSTEM_DEFAULT, FloatType, DoubleType)

    val unionRelation = widenSetOperationTypes(
      Union(firstTable :: secondTable :: thirdTable :: forthTable :: Nil)).asInstanceOf[Union]
    assert(unionRelation.children.length == 4)
    checkOutput(unionRelation.children.head, expectedTypes)
    checkOutput(unionRelation.children(1), expectedTypes)
    checkOutput(unionRelation.children(2), expectedTypes)
    checkOutput(unionRelation.children(3), expectedTypes)

    assert(unionRelation.children.head.isInstanceOf[Project])
    assert(unionRelation.children(1).isInstanceOf[Project])
    // thirdTable has same datatypes as expected ones, so no need to add extra Project.
    assert(unionRelation.children(2).isInstanceOf[LocalRelation])
    assert(unionRelation.children(3).isInstanceOf[Project])
  }

  test("SPARK-62176: WidenSetOperationTypes for OBJECT") {
    def obj(name: String, dataType: DataType, nullable: Boolean = false): SqlObjectType =
      SqlObjectType(Array(StructField(name, dataType, nullable)))
    def relation(dataType: DataType): LocalRelation =
      LocalRelation(AttributeReference("o", dataType)())
    def operators(types: DataType*): Seq[LogicalPlan] = {
      val children = types.map(relation)
      Union(children) +: (if (types.length > 2) Nil else Seq(
        Intersect(children.head, children.last, isAll = false),
        Except(children.head, children.last, isAll = false)))
    }

    def checkWidened(expected: DataType)(types: DataType*): Unit = {
      operators(types: _*).foreach { plan =>
        val widened = widenSetOperationTypes(plan)
        assert(widened.resolved)
        assert(widened.output.head.dataType === expected)
        widened.children.zip(types).foreach { case (child, original) =>
          assert(child.output.head.dataType === expected)
          assert(child.isInstanceOf[Project] === (original != expected))
        }
        comparePlans(widenSetOperationTypes(widened), widened)
      }
    }

    def checkNotWidened(left: DataType, right: DataType): Unit = {
      operators(left, right).foreach { plan =>
        val widened = widenSetOperationTypes(plan)
        assert(!widened.resolved)
        assert(widened.children.map(_.output.head.dataType) === Seq(left, right))
      }
    }

    val int = obj("a", IntegerType)
    val nullableInt = obj("a", IntegerType, nullable = true)
    val nullableLong = obj("a", LongType, nullable = true)
    val wrappers = Seq[DataType => DataType](
      identity,
      obj("n", _),
      ArrayType(_, containsNull = false),
      MapType(StringType, _, valueContainsNull = false),
      MapType(_, StringType, valueContainsNull = false),
      dt => StructType(Array(StructField("n", dt, nullable = false))),
      dt => obj("n", ArrayType(StructType(Array(StructField("n", dt, nullable = false))))))
    wrappers.foreach { wrap =>
      checkWidened(wrap(nullableInt))(wrap(int), wrap(nullableInt))
      checkWidened(wrap(nullableInt))(wrap(nullableInt), wrap(int))
      checkWidened(wrap(nullableLong))(wrap(int), wrap(nullableLong))
      checkWidened(wrap(nullableLong))(wrap(nullableLong), wrap(int))
      checkWidened(wrap(nullableLong))(wrap(int), wrap(nullableInt), wrap(obj("a", LongType)))
      checkWidened(wrap(int))(NullType, wrap(int))
      checkNotWidened(wrap(int), wrap(obj("b", IntegerType)))
      checkNotWidened(wrap(int), wrap(obj("a", DateType)))
      checkNotWidened(wrap(int), wrap(StructType(int.fields)))
    }

    val ab = SqlObjectType(Array(StructField("a", IntegerType), StructField("b", IntegerType)))
    checkNotWidened(ab, SqlObjectType(ab.fields.reverse))
    checkNotWidened(ab, int)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      checkWidened(obj("A", LongType))(obj("A", IntegerType), obj("a", LongType))
    }
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      checkNotWidened(obj("A", IntegerType), obj("a", LongType))
    }
    val upperLower =
      SqlObjectType(Array(StructField("A", IntegerType), StructField("a", IntegerType)))
    Seq("true", "false").foreach { caseSensitive =>
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> caseSensitive) {
        checkNotWidened(upperLower, SqlObjectType(upperLower.fields.reverse))
      }
    }

    // Field metadata, e.g. a comment, does not need a cast.
    val comment = new MetadataBuilder().putString("comment", "c").build()
    val withComment = SqlObjectType(int.fields.map(_.copy(metadata = comment)))
    val withInt = Union(
      LocalRelation(AttributeReference("o", withComment)(), AttributeReference("i", IntegerType)()),
      LocalRelation(AttributeReference("o", int)(), AttributeReference("i", LongType)()))
    val widened = widenSetOperationTypes(withInt)
    assert(widened.resolved)
    assert(widened.expressions.isEmpty && widened.children.last == withInt.children.last)
    assert(widened.children.head.output.head.dataType === withComment)
  }

  test("SPARK-62176: WidenSetOperationTypes for STRUCTs with different names around an OBJECT") {
    def relation(name: String, nullable: Boolean, objectName: String = "a"): LocalRelation = {
      val objectType = SqlObjectType(Array(StructField(objectName, IntegerType, nullable)))
      LocalRelation(AttributeReference("s", new StructType().add(name, objectType))())
    }
    Seq(true, false).foreach { nullable =>
      val (left, right) = (relation("x", nullable), relation("y", !nullable))
      val union = widenSetOperationTypes(Union(left, right))
      assert(union.resolved)
      union.children.foreach { child =>
        assert(child.output.head.dataType === relation("x", true).output.head.dataType)
      }
      comparePlans(widenSetOperationTypes(union), union)
      assert(!widenSetOperationTypes(Intersect(left, right, isAll = false)).resolved)
      assert(!widenSetOperationTypes(Except(left, right, isAll = false)).resolved)
      assert(!widenSetOperationTypes(Union(left, relation("y", nullable, "b"))).resolved)
    }
    // Without an OBJECT there is no cast.
    val structs = Union(
      LocalRelation(AttributeReference("s", new StructType().add("x", IntegerType, false))()),
      LocalRelation(AttributeReference("s", new StructType().add("y", IntegerType))()))
    assert(widenSetOperationTypes(structs) eq structs)
  }

  test("SPARK-62176: a recursive CTE only casts the OBJECT if its nullability differs") {
    def objectType(nullable: Boolean): DataType =
      SqlObjectType(Array(StructField("a", IntegerType, nullable)))
    def loop(anchor: Seq[DataType], recursion: Seq[DataType]): UnionLoop = {
      def relation(types: Seq[DataType]): LocalRelation =
        LocalRelation(types.map(AttributeReference("c", _)()))
      val outputIds = anchor.map(_ => NamedExpression.newExprId)
      UnionLoop(1, relation(anchor), relation(recursion), outputIds)
    }
    Seq(
      ArrayType(IntegerType, false) -> ArrayType(IntegerType),
      ArrayType(IntegerType) -> ArrayType(IntegerType, false),
      new StructType().add("x", IntegerType, false) -> new StructType().add("y", IntegerType)
    ).foreach { case (anchorType, recursionType) =>
      val original = loop(
        Seq(anchorType, objectType(false)), Seq(recursionType, objectType(true)))
      val widened = widenSetOperationTypes(original).asInstanceOf[UnionLoop]
      assert(widened.resolved)
      assert(widened.anchor.output.map(_.dataType) === Seq(anchorType, objectType(true)))
      assert(widened.anchor.output.head == original.anchor.output.head)
      assert(widened.recursion === original.recursion)
    }
  }

  test("SPARK-62176: the types of a resolved union without an OBJECT are not compared again") {
    var comparisons = 0
    class TestType extends DataType {
      override def defaultSize: Int = 1
      override private[spark] def asNullable: DataType = this
      override def equals(other: Any): Boolean = {
        comparisons += 1
        other.isInstanceOf[TestType]
      }
      override def hashCode(): Int = 1
    }
    def relation: LocalRelation = LocalRelation(AttributeReference("t", new TestType)())
    val union = Union(relation, relation)
    assert(union.resolved && comparisons === 1)
    assert(TypeCoercion.WidenSetOperationTypes(union) eq union)
    assert(comparisons === 1)
  }

  test("SPARK-62176: compatible types of set operations are not made nullable to compare them") {
    case object TestType extends DataType {
      override def defaultSize: Int = 1
      override private[spark] def asNullable: DataType = throw new UnsupportedOperationException
    }
    def relation(nullable: Boolean): LocalRelation =
      LocalRelation(AttributeReference("s", new StructType().add("x", TestType, nullable))())
    val (left, right) = (relation(true), relation(false))
    assert(Union(left, right).resolved)
    assert(Intersect(left, right, isAll = false).resolved)
    assert(Except(left, right, isAll = false).resolved)
  }

  test("SPARK-62176: set operations stay valid if the optimizer makes an attribute NOT NULL") {
    def relation(wrap: DataType => DataType, nullable: Boolean): LocalRelation = {
      val objectType = SqlObjectType(Array(StructField("a", IntegerType, nullable)))
      LocalRelation(AttributeReference("o", wrap(objectType))())
    }
    Seq[DataType => DataType](identity, ArrayType(_), dt => SqlObjectType(Array(
      StructField("n", dt)))).foreach { wrap =>
      Seq(true, false).foreach { nullable =>
        val (left, right) = (relation(wrap, nullable), relation(wrap, !nullable))
        val union = Union(left, right)
        assert(union.resolved)
        assert(union.output.head.dataType === relation(wrap, nullable = true).output.head.dataType)
        assert(Intersect(left, right, isAll = false).resolved)
        assert(Except(left, right, isAll = false).resolved)
      }
    }
  }

  test("Transform Decimal precision/scale for union except and intersect") {
    def checkOutput(logical: LogicalPlan, expectTypes: Seq[DataType]): Unit = {
      logical.output.zip(expectTypes).foreach { case (attr, dt) =>
        assert(attr.dataType === dt)
      }
    }

    val left1 = LocalRelation(
      AttributeReference("l", DecimalType(10, 8))())
    val right1 = LocalRelation(
      AttributeReference("r", DecimalType(5, 5))())
    val expectedType1 = Seq(DecimalType(10, 8))

    val r1 = widenSetOperationTypes(Union(left1, right1)).asInstanceOf[Union]
    val r2 = widenSetOperationTypes(
      Except(left1, right1, isAll = false)).asInstanceOf[Except]
    val r3 = widenSetOperationTypes(
      Intersect(left1, right1, isAll = false)).asInstanceOf[Intersect]

    checkOutput(r1.children.head, expectedType1)
    checkOutput(r1.children.last, expectedType1)
    checkOutput(r2.left, expectedType1)
    checkOutput(r2.right, expectedType1)
    checkOutput(r3.left, expectedType1)
    checkOutput(r3.right, expectedType1)

    val plan1 = LocalRelation(AttributeReference("l", DecimalType(10, 5))())

    val rightTypes = Seq(ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType)
    val expectedTypes = Seq(DecimalType(10, 5), DecimalType(10, 5), DecimalType(15, 5),
      DecimalType(25, 5), DoubleType, DoubleType)

    rightTypes.zip(expectedTypes).foreach { case (rType, expectedType) =>
      val plan2 = LocalRelation(
        AttributeReference("r", rType)())

      val r1 = widenSetOperationTypes(Union(plan1, plan2)).asInstanceOf[Union]
      val r2 = widenSetOperationTypes(
        Except(plan1, plan2, isAll = false)).asInstanceOf[Except]
      val r3 = widenSetOperationTypes(
        Intersect(plan1, plan2, isAll = false)).asInstanceOf[Intersect]

      checkOutput(r1.children.last, Seq(expectedType))
      checkOutput(r2.right, Seq(expectedType))
      checkOutput(r3.right, Seq(expectedType))

      val r4 = widenSetOperationTypes(Union(plan2, plan1)).asInstanceOf[Union]
      val r5 = widenSetOperationTypes(
        Except(plan2, plan1, isAll = false)).asInstanceOf[Except]
      val r6 = widenSetOperationTypes(
        Intersect(plan2, plan1, isAll = false)).asInstanceOf[Intersect]

      checkOutput(r4.children.last, Seq(expectedType))
      checkOutput(r5.left, Seq(expectedType))
      checkOutput(r6.left, Seq(expectedType))
    }
  }

  test("SPARK-32638: corrects references when adding aliases in WidenSetOperationTypes") {
    val t1 = LocalRelation(AttributeReference("v", DecimalType(10, 0))())
    val t2 = LocalRelation(AttributeReference("v", DecimalType(11, 0))())
    val p1 = t1.select(t1.output.head).as("p1")
    val p2 = t2.select(t2.output.head).as("p2")
    val union = p1.union(p2)
    val wp1 = widenSetOperationTypes(union.select(p1.output.head, $"p2.v"))
    assert(wp1.isInstanceOf[Project])
    // The attribute `p1.output.head` should be replaced in the root `Project`.
    assert(wp1.expressions.forall(!_.exists(_ == p1.output.head)))
    val wp2 = widenSetOperationTypes(Aggregate(Nil, sum(p1.output.head).as("v") :: Nil, union))
    assert(wp2.isInstanceOf[Aggregate])
    assert(wp2.missingInput.isEmpty)
  }

  /**
   * There are rules that need to not fire before child expressions get resolved.
   * We use this test to make sure those rules do not fire early.
   */
  test("make sure rules do not fire early") {
    // InConversion
    val inConversion = TypeCoercion.InConversion
    ruleTest(inConversion,
      In(UnresolvedAttribute("a"), Seq(Literal(1))),
      In(UnresolvedAttribute("a"), Seq(Literal(1)))
    )
    ruleTest(inConversion,
      In(Literal("test"), Seq(UnresolvedAttribute("a"), Literal(1))),
      In(Literal("test"), Seq(UnresolvedAttribute("a"), Literal(1)))
    )
    // Only the children that are not already of the common type are cast.
    ruleTest(inConversion,
      In(Literal("a"), Seq(Literal(1), Literal("b"))),
      In(Literal("a"), Seq(Cast(Literal(1), StringType), Literal("b")))
    )
  }

  test("SPARK-15776 Divide expression's dataType should be casted to Double or Decimal " +
    "in aggregation function like sum") {
    val rules = Seq(FunctionArgumentConversion, Division)
    // Casts Integer to Double
    ruleTest(rules, sum(Divide(4, 3)), sum(Divide(Cast(4, DoubleType), Cast(3, DoubleType))))
    // Left expression is Double, right expression is Int. Another rule ImplicitTypeCasts will
    // cast the right expression to Double.
    ruleTest(rules, sum(Divide(4.0, 3)), sum(Divide(4.0, 3)))
    // Left expression is Int, right expression is Double
    ruleTest(rules, sum(Divide(4, 3.0)), sum(Divide(Cast(4, DoubleType), Cast(3.0, DoubleType))))
    // Casts Float to Double
    ruleTest(
      rules,
      sum(Divide(4.0f, 3)),
      sum(Divide(Cast(4.0f, DoubleType), Cast(3, DoubleType))))
    // Left expression is Decimal, right expression is Int. Another rule DecimalPrecision will cast
    // the right expression to Decimal.
    ruleTest(rules, sum(Divide(Decimal(4.0), 3)), sum(Divide(Decimal(4.0), 3)))
  }

  test("SPARK-17117 null type coercion in divide") {
    val rules = Seq(FunctionArgumentConversion, Division, ImplicitTypeCasts)
    val nullLit = Literal.create(null, NullType)
    ruleTest(rules, Divide(1L, nullLit), Divide(Cast(1L, DoubleType), Cast(nullLit, DoubleType)))
    ruleTest(rules, Divide(nullLit, 1L), Divide(Cast(nullLit, DoubleType), Cast(1L, DoubleType)))
  }

  test("date arithmetic preserves foldable NULL string day counts") {
    val date = Literal(0, DateType)
    val nullString = Literal.create(null, StringType)
    for (days <- Seq(
        nullString,
        If(Literal(true), nullString, Literal("2")),
        Cast(Literal.create(null, IntegerType), StringType))) {
      for (expression <- Seq(DateAdd(date, days), DateSub(date, days))) {
        val coerced = StringLiteralTypeCoercion(expression)
        assert(coerced.children(1) == Literal.create(null, IntegerType))
        assert(coerced.eval() == null)
      }
    }
    assert(StringLiteralTypeCoercion(DateAdd(date, Literal("2"))).eval() == 2)
    assert(StringLiteralTypeCoercion(DateSub(date, Literal("2"))).eval() == -2)
  }

  test("Do not promote strings in binary arithmetic with intervals") {
    val rule = TypeCoercion.PromoteStrings
    // Verify String literal is not promoted in binary arithmetic operations with
    // CalendarIntervalType, DayTimeIntervalType and YearMonthIntervalType
    Seq(
      Literal(Duration.ofHours(1)),
      Literal(Period.ofDays(1)),
      Literal(new CalendarInterval(1, 1, 1))).foreach { interval =>
      val l = Literal("a")
      Seq(Add(l, interval), Subtract(l, interval), Multiply(l, interval), Divide(l, interval))
        .foreach { expr =>
          ruleTest(rule, expr, expr)
        }
    }
  }

  test("binary comparison with string promotion") {
    val rule = TypeCoercion.PromoteStrings
    ruleTest(rule,
      GreaterThan(Literal("123"), Literal(1)),
      GreaterThan(Cast(Literal("123"), IntegerType), Literal(1)))
    ruleTest(rule,
      LessThan(Literal(true), Literal("123")),
      LessThan(Literal(true), Cast(Literal("123"), BooleanType)))
    ruleTest(rule,
      EqualTo(Literal(Array(1, 2)), Literal("123")),
      EqualTo(Literal(Array(1, 2)), Literal("123")))
    ruleTest(rule,
      GreaterThan(Literal("1.5"), Literal(BigDecimal("0.5"))),
      GreaterThan(Cast(Literal("1.5"), DoubleType), Cast(Literal(BigDecimal("0.5")),
        DoubleType)))
    ruleTest(rule,
      GreaterThan(Literal("1.0"), Literal(BigDecimal("1"))),
      GreaterThan(Cast(Literal("1.0"), DecimalType(1, 0)), Literal(BigDecimal("1"))))
    // Checks that dates/timestamps are not promoted to strings
    val date0301 = Literal(java.sql.Date.valueOf("2017-03-01"))
    val timestamp0301000000 = Literal(Timestamp.valueOf("2017-03-01 00:00:00"))
    val timestamp0301000001 = Literal(Timestamp.valueOf("2017-03-01 00:00:01"))
    // `Date` should be treated as timestamp at 00:00:00 See SPARK-23549
    ruleTest(rule, EqualTo(date0301, timestamp0301000000),
      EqualTo(Cast(date0301, TimestampType), timestamp0301000000))
    ruleTest(rule, LessThan(date0301, timestamp0301000001),
      LessThan(Cast(date0301, TimestampType), timestamp0301000001))

    // SPARK-57811: a string operand is coerced to the nanosecond timestamp type in comparisons
    // and predicates, mirroring the microsecond timestamp handling above. The concrete operand
    // type (family + precision) is preserved, so the string is cast to that exact nanos type.
    Seq(7, 8, 9).foreach { p =>
      Seq(TimestampLTZNanosType(p), TimestampNTZNanosType(p)).foreach { nt =>
        val tsn = AttributeReference("tsn", nt)()
        val strLit = Literal("2020-01-02 03:04:05.123456789")
        // Equality path: the string is cast to the nanos operand's own type so subsecond rounding
        // does not affect the comparison. LTZ takes the explicit StringPromotionTypeCoercion
        // Equality arm; NTZ has no arm and reaches the same cast via the general BinaryComparison
        // fall-through (findCommonTypeForBinaryComparison returns the config-blind nanos type),
        // mirroring how micros TimestampType (arm) vs TimestampNTZType (fall-through) are handled.
        // The `Equality` extractor matches both 3VL `EqualTo` and null-safe `EqualNullSafe`, so
        // both are covered.
        ruleTest(rule, EqualTo(tsn, strLit), EqualTo(tsn, Cast(strLit, nt)))
        ruleTest(rule, EqualTo(strLit, tsn), EqualTo(Cast(strLit, nt), tsn))
        ruleTest(rule, EqualNullSafe(tsn, strLit), EqualNullSafe(tsn, Cast(strLit, nt)))
        ruleTest(rule, EqualNullSafe(strLit, tsn), EqualNullSafe(Cast(strLit, nt), tsn))
        // Range path (findCommonTypeForBinaryComparison).
        ruleTest(rule, LessThan(tsn, strLit), LessThan(tsn, Cast(strLit, nt)))
        ruleTest(rule, GreaterThanOrEqual(strLit, tsn),
          GreaterThanOrEqual(Cast(strLit, nt), tsn))
      }
    }

    // SPARK-57811: under legacy `castDatetimeToString`, the two nanos families mirror their micros
    // counterparts. LTZ has a range arm in findCommonTypeForBinaryComparison, so its range
    // comparisons promote both operands to string (like micros TimestampType); NTZ has no arm and
    // stays config-blind (like micros TimestampNTZType), casting the string to the nanos type. In
    // both families equality still casts the string to nanos, because the Equality arm fires before
    // the range arm and reads no config. This block is the assertion that distinguishes the new
    // production arms: in the default config the generic string-promotion fall-through already
    // yields the nanos common type, so only the legacy branch separates the LTZ arm's effect.
    withSQLConf(SQLConf.LEGACY_CAST_DATETIME_TO_STRING.key -> "true") {
      val ltzType = TimestampLTZNanosType(9)
      val ltz = AttributeReference("ltz", ltzType)()
      val ntzType = TimestampNTZNanosType(9)
      val ntz = AttributeReference("ntz", ntzType)()
      val strLit = Literal("2020-01-02 03:04:05.123456789")
      // LTZ range: both operands become strings (matches micros TimestampType).
      ruleTest(rule, LessThan(ltz, strLit), LessThan(Cast(ltz, StringType), strLit))
      ruleTest(rule, GreaterThanOrEqual(strLit, ltz),
        GreaterThanOrEqual(strLit, Cast(ltz, StringType)))
      // NTZ range: config-blind, the string is cast to the nanos type (matches micros
      // TimestampNTZType, which has no arm and falls through to canPromoteAsInBinaryComparison).
      ruleTest(rule, LessThan(ntz, strLit), LessThan(ntz, Cast(strLit, ntzType)))
      ruleTest(rule, GreaterThanOrEqual(strLit, ntz),
        GreaterThanOrEqual(Cast(strLit, ntzType), ntz))
      // Equality: for both families the string is still cast to nanos so subseconds are compared
      // exactly -- LTZ via the explicit Equality arm (which fires before the range arm), NTZ via
      // the config-blind BinaryComparison fall-through. Holds for both 3VL `EqualTo` and null-safe
      // `EqualNullSafe`.
      Seq(ltzType -> ltz, ntzType -> ntz).foreach { case (nt, tsn) =>
        ruleTest(rule, EqualTo(tsn, strLit), EqualTo(tsn, Cast(strLit, nt)))
        ruleTest(rule, EqualTo(strLit, tsn), EqualTo(Cast(strLit, nt), tsn))
        ruleTest(rule, EqualNullSafe(tsn, strLit), EqualNullSafe(tsn, Cast(strLit, nt)))
        ruleTest(rule, EqualNullSafe(strLit, tsn), EqualNullSafe(Cast(strLit, nt), tsn))
      }
    }
  }

  test("cast WindowFrame boundaries to the type they operate upon") {
    // Can cast frame boundaries to order dataType.
    ruleTest(WindowFrameCoercion,
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1L), Ascending)),
        SpecifiedWindowFrame(RangeFrame, Literal(3), Literal(2147483648L))),
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1L), Ascending)),
        SpecifiedWindowFrame(
          RangeFrame,
          Cast(3, LongType).withTimeZone(conf.sessionLocalTimeZone),
          Literal(2147483648L)
        )
      )
    )
    // Cannot cast frame boundaries to order dataType.
    ruleTest(WindowFrameCoercion,
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal.default(DateType), Ascending)),
        SpecifiedWindowFrame(RangeFrame, Literal(10.0), Literal(2147483648L))),
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal.default(DateType), Ascending)),
        SpecifiedWindowFrame(RangeFrame, Literal(10.0), Literal(2147483648L)))
    )
    // Should not cast SpecialFrameBoundary.
    ruleTest(WindowFrameCoercion,
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1L), Ascending)),
        SpecifiedWindowFrame(RangeFrame, CurrentRow, UnboundedFollowing)),
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1L), Ascending)),
        SpecifiedWindowFrame(RangeFrame, CurrentRow, UnboundedFollowing))
    )
  }

  test("SPARK-61009: do not narrow integral range frame boundaries to an integral order type") {
    // An integral boundary that is wider than the integral order type keeps its type.
    ruleTest(WindowFrameCoercion,
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1.toByte), Ascending)),
        SpecifiedWindowFrame(RangeFrame, Literal(-200), Literal(1))),
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1.toByte), Ascending)),
        SpecifiedWindowFrame(RangeFrame, Literal(-200), Literal(1)))
    )
    // Both boundaries take the widest of the integral types.
    ruleTest(WindowFrameCoercion,
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1), Ascending)),
        SpecifiedWindowFrame(RangeFrame, Literal(-3000000000L), Literal(1.toShort))),
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1), Ascending)),
        SpecifiedWindowFrame(
          RangeFrame,
          Literal(-3000000000L),
          Cast(Literal(1.toShort), LongType).withTimeZone(conf.sessionLocalTimeZone)
        )
      )
    )
    // A frame with a boundary that is not integral is coerced as before: both boundaries are
    // cast to the order type.
    ruleTest(WindowFrameCoercion,
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1.toByte), Ascending)),
        SpecifiedWindowFrame(RangeFrame, Literal(BigDecimal("1.5")), Literal(1))),
      windowSpec(
        Seq(UnresolvedAttribute("a")),
        Seq(SortOrder(Literal(1.toByte), Ascending)),
        SpecifiedWindowFrame(
          RangeFrame,
          Cast(Literal(BigDecimal("1.5")), ByteType).withTimeZone(conf.sessionLocalTimeZone),
          Cast(Literal(1), ByteType).withTimeZone(conf.sessionLocalTimeZone)
        )
      )
    )
  }

  test("SPARK-29000: skip to handle decimals in ImplicitTypeCasts") {
    ruleTest(TypeCoercion.ImplicitTypeCasts,
      Multiply(CaseWhen(Seq((EqualTo(1, 2), Cast(1, DecimalType(34, 24)))),
        Cast(100, DecimalType(34, 24))), Literal(1)),
      Multiply(CaseWhen(Seq((EqualTo(1, 2), Cast(1, DecimalType(34, 24)))),
        Cast(100, DecimalType(34, 24))), Literal(1)))

    ruleTest(TypeCoercion.ImplicitTypeCasts,
      Multiply(CaseWhen(Seq((EqualTo(1, 2), Cast(1, DecimalType(34, 24)))),
        Cast(100, DecimalType(34, 24))), Cast(1, IntegerType)),
      Multiply(CaseWhen(Seq((EqualTo(1, 2), Cast(1, DecimalType(34, 24)))),
        Cast(100, DecimalType(34, 24))), Cast(1, IntegerType)))
  }

  test("SPARK-31468: null types should be casted to decimal types in ImplicitTypeCasts") {
    Seq(AnyTypeBinaryOperator(_, _), NumericTypeBinaryOperator(_, _)).foreach { binaryOp =>
      // binaryOp(decimal, null) case
      ruleTest(TypeCoercion.ImplicitTypeCasts,
        binaryOp(Literal.create(null, DecimalType.SYSTEM_DEFAULT),
          Literal.create(null, NullType)),
        binaryOp(Literal.create(null, DecimalType.SYSTEM_DEFAULT),
          Cast(Literal.create(null, NullType), DecimalType.SYSTEM_DEFAULT)))

      // binaryOp(null, decimal) case
      ruleTest(TypeCoercion.ImplicitTypeCasts,
        binaryOp(Literal.create(null, NullType),
          Literal.create(null, DecimalType.SYSTEM_DEFAULT)),
        binaryOp(Cast(Literal.create(null, NullType), DecimalType.SYSTEM_DEFAULT),
          Literal.create(null, DecimalType.SYSTEM_DEFAULT)))
    }
  }

  test("SPARK-31761: byte, short and int should be cast to long for IntegralDivide's datatype") {
    val rules = Seq(FunctionArgumentConversion, Division, ImplicitTypeCasts)
    // Casts Byte to Long
    ruleTest(TypeCoercion.IntegralDivision, IntegralDivide(2.toByte, 1.toByte),
      IntegralDivide(Cast(2.toByte, LongType), Cast(1.toByte, LongType)))
    // Casts Short to Long
    ruleTest(TypeCoercion.IntegralDivision, IntegralDivide(2.toShort, 1.toShort),
      IntegralDivide(Cast(2.toShort, LongType), Cast(1.toShort, LongType)))
    // Casts Integer to Long
    ruleTest(TypeCoercion.IntegralDivision, IntegralDivide(2, 1),
      IntegralDivide(Cast(2, LongType), Cast(1, LongType)))
    // should not be any change for Long data types
    ruleTest(TypeCoercion.IntegralDivision, IntegralDivide(2L, 1L), IntegralDivide(2L, 1L))
    // one of the operand is byte
    ruleTest(TypeCoercion.IntegralDivision, IntegralDivide(2L, 1.toByte),
      IntegralDivide(2L, Cast(1.toByte, LongType)))
    // one of the operand is short
    ruleTest(TypeCoercion.IntegralDivision, IntegralDivide(2.toShort, 1L),
      IntegralDivide(Cast(2.toShort, LongType), 1L))
    // one of the operand is int
    ruleTest(TypeCoercion.IntegralDivision, IntegralDivide(2, 1L),
      IntegralDivide(Cast(2, LongType), 1L))
  }

  test("SPARK-36431: Support TypeCoercion of ANSI intervals with different fields") {
    DataTypeTestUtils.yearMonthIntervalTypes.foreach { ym1 =>
      DataTypeTestUtils.yearMonthIntervalTypes.foreach { ym2 =>
        val literal1 = Literal.create(Period.ofMonths(12), ym1)
        val literal2 = Literal.create(Period.ofMonths(12), ym2)
        val commonType = YearMonthIntervalType(
          ym1.startField.min(ym2.startField), ym1.endField.max(ym2.endField))
        if (commonType == ym1 && commonType == ym2) {
          ruleTest(TypeCoercion.ImplicitTypeCasts, EqualTo(literal1, literal2),
            EqualTo(literal1, literal2))
        } else if (commonType == ym1) {
          ruleTest(TypeCoercion.ImplicitTypeCasts, EqualTo(literal1, literal2),
            EqualTo(literal1, Cast(literal2, commonType)))
        } else if (commonType == ym2) {
          ruleTest(TypeCoercion.ImplicitTypeCasts, EqualTo(literal1, literal2),
            EqualTo(Cast(literal1, commonType), literal2))
        } else {
          ruleTest(TypeCoercion.ImplicitTypeCasts, EqualTo(literal1, literal2),
            EqualTo(Cast(literal1, commonType), Cast(literal2, commonType)))
        }
      }
    }

    DataTypeTestUtils.dayTimeIntervalTypes.foreach { dt1 =>
      DataTypeTestUtils.dayTimeIntervalTypes.foreach { dt2 =>
        val literal1 = Literal.create(Duration.ofSeconds(1111), dt1)
        val literal2 = Literal.create(Duration.ofSeconds(1111), dt2)
        val commonType = DayTimeIntervalType(
          dt1.startField.min(dt2.startField), dt1.endField.max(dt2.endField))
        if (commonType == dt1 && commonType == dt2) {
          ruleTest(TypeCoercion.ImplicitTypeCasts, EqualTo(literal1, literal2),
            EqualTo(literal1, literal2))
        } else if (commonType == dt1) {
          ruleTest(TypeCoercion.ImplicitTypeCasts, EqualTo(literal1, literal2),
            EqualTo(literal1, Cast(literal2, commonType)))
        } else if (commonType == dt2) {
          ruleTest(TypeCoercion.ImplicitTypeCasts, EqualTo(literal1, literal2),
            EqualTo(Cast(literal1, commonType), literal2))
        } else {
          ruleTest(TypeCoercion.ImplicitTypeCasts, EqualTo(literal1, literal2),
            EqualTo(Cast(literal1, commonType), Cast(literal2, commonType)))
        }
      }
    }
  }

  test("SPARK-32638: Add ReferenceAllColumns to skip rewriting attributes") {
    val t1 = LocalRelation(AttributeReference("c", DecimalType(1, 0))())
    val t2 = LocalRelation(AttributeReference("c", DecimalType(2, 0))())
    val unresolved = t1.union(t2).select(UnresolvedStar(None))
    val referenceAllColumns = FakeReferenceAllColumns(unresolved)
    val wp1 = widenSetOperationTypes(referenceAllColumns.select(t1.output.head))
    assert(wp1.isInstanceOf[Project])
    assert(wp1.expressions.forall(!_.exists(_ == t1.output.head)))
  }
}


object TypeCoercionSuite {

  val integralTypes: Seq[DataType] =
    Seq(ByteType, ShortType, IntegerType, LongType)
  val fractionalTypes: Seq[DataType] =
    Seq(DoubleType, FloatType, DecimalType.SYSTEM_DEFAULT, DecimalType(10, 2))
  val numericTypes: Seq[DataType] = integralTypes ++ fractionalTypes
  val datetimeTypes: Seq[DataType] = Seq(DateType, TimestampType, TimestampNTZType)
  val intervalTypes: Seq[DataType] = Seq(CalendarIntervalType,
    DayTimeIntervalType.defaultConcreteType, YearMonthIntervalType.defaultConcreteType)
  val atomicTypes: Seq[DataType] =
    numericTypes ++ datetimeTypes ++ Seq(BinaryType, BooleanType, StringType)
  val complexTypes: Seq[DataType] =
    Seq(ArrayType(IntegerType),
      ArrayType(StringType),
      MapType(StringType, StringType),
      new StructType().add("a1", StringType),
      new StructType().add("a1", StringType).add("a2", IntegerType))
  val allTypes: Seq[DataType] =
    atomicTypes ++ intervalTypes ++ complexTypes ++ Seq(NullType)

  case class AnyTypeUnaryExpression(child: Expression)
    extends UnaryExpression with ExpectsInputTypes with Unevaluable {
    override def inputTypes: Seq[AbstractDataType] = Seq(AnyDataType)
    override def dataType: DataType = NullType
    override protected def withNewChildInternal(newChild: Expression): AnyTypeUnaryExpression =
      copy(child = newChild)
  }

  case class NumericTypeUnaryExpression(child: Expression)
    extends UnaryExpression with ExpectsInputTypes with Unevaluable {
    override def inputTypes: Seq[AbstractDataType] = Seq(NumericType)
    override def dataType: DataType = NullType
    override protected def withNewChildInternal(newChild: Expression): NumericTypeUnaryExpression =
      copy(child = newChild)
  }

  case class AnyTypeBinaryOperator(left: Expression, right: Expression)
    extends BinaryOperator with Unevaluable {
    override def dataType: DataType = NullType
    override def inputType: AbstractDataType = AnyDataType
    override def symbol: String = "anytype"
    override protected def withNewChildrenInternal(
        newLeft: Expression, newRight: Expression): AnyTypeBinaryOperator =
      copy(left = newLeft, right = newRight)
  }

  case class NumericTypeBinaryOperator(left: Expression, right: Expression)
    extends BinaryOperator with Unevaluable {
    override def dataType: DataType = NullType
    override def inputType: AbstractDataType = NumericType
    override def symbol: String = "numerictype"
    override protected def withNewChildrenInternal(
        newLeft: Expression, newRight: Expression): NumericTypeBinaryOperator =
      copy(left = newLeft, right = newRight)
  }
}

case class FakeReferenceAllColumns(child: LogicalPlan)
  extends UnaryNode with ReferenceAllColumns[LogicalPlan] {
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}
