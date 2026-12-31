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

import java.time.LocalDate

import scala.reflect.ClassTag

import org.apache.spark.{SparkFunSuite, SparkThrowable}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, DateTimeUtils, GenericArrayData}
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.UTC_OPT
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

// A test suite to check analysis behaviors of `TryCast`.
class TryCastSuite extends CastWithAnsiOnSuite {

  override def evalMode: EvalMode.Value = EvalMode.TRY

  override def cast(v: Any, targetType: DataType, timeZoneId: Option[String] = None): Cast = {
    v match {
      case lit: Expression => Cast(lit, targetType, timeZoneId, EvalMode.TRY)
      case _ => Cast(Literal(v), targetType, timeZoneId, EvalMode.TRY)
    }
  }

  override def checkExceptionInExpression[T <: Throwable : ClassTag](
      expression: => Expression,
      inputRow: InternalRow,
      expectedErrMsg: String): Unit = {
    checkEvaluation(expression, null, inputRow)
  }

  override def checkErrorInExpression[T <: SparkThrowable : ClassTag](
      expression: => Expression,
      inputRow: InternalRow,
      condition: String,
      parameters: Map[String, String]): Unit = {
    checkEvaluation(expression, null, inputRow)
  }

  override def checkCastToBooleanError(l: Literal, to: DataType, tryCastResult: Any): Unit = {
    checkEvaluation(cast(l, to), tryCastResult, InternalRow(l.value))
  }

  override def checkCastToNumericError(l: Literal, to: DataType,
      expectedDataTypeInErrorMsg: DataType, tryCastResult: Any): Unit = {
    checkEvaluation(cast(l, to), tryCastResult, InternalRow(l.value))
  }

  override protected def checkInvalidCastFromNumericTypeToBinaryType(): Unit = {
    // All numeric types: `CAST_WITHOUT_SUGGESTION`
    Seq(1.toByte, 1.toShort, 1, 1L, 1.0.toFloat, 1.0).foreach { testValue =>
      val expectedError =
        createCastMismatch(Literal(testValue).dataType, BinaryType, "CAST_WITHOUT_SUGGESTION")
      assert(cast(testValue, BinaryType).checkInputDataTypes() == expectedError)
    }
  }

  test("nullability of map casts that can fail on a duplicate map key") {
    val longKeys = Literal.create(Map(1L -> 1), MapType(LongType, IntegerType, false))
    assert(!longKeys.nullable)
    // BIGINT to DOUBLE is an up-cast, but it can merge keys, so the cast can return NULL.
    assert(cast(longKeys, MapType(DoubleType, IntegerType, false)).nullable)
    // A nested map that fails becomes NULL in its own nullable slot, not the enclosing value.
    val arrayOfLongKeys =
      Literal.create(Seq(Map(1L -> 1)), ArrayType(MapType(LongType, IntegerType), false))
    assert(!cast(arrayOfLongKeys, ArrayType(MapType(DoubleType, IntegerType), true)).nullable)
    // One-to-one key casts and value-only casts can not fail.
    assert(!cast(longKeys, MapType(LongType, LongType, false)).nullable)
    assert(!cast(Literal.create(Map(1 -> 1), MapType(IntegerType, IntegerType, false)),
      MapType(LongType, IntegerType, false)).nullable)
    // A failing map becomes NULL in the nearest enclosing element, field or map value that can hold
    // NULL, or the result, so every such cast resolves, and its result is nullable only when no
    // slot from the map up to the result can hold NULL.
    val mapOfLongKeys = MapType(LongType, IntegerType, false)
    val mapOfDoubleKeys = MapType(DoubleType, IntegerType, false)
    def assertReachesResult(from: DataType, to: DataType): Unit = {
      assert(Cast.canTryCast(from, to), s"${from.sql} to ${to.sql}")
      assert(Cast.tryCastMapFailureReachesResult(from, to), s"${from.sql} to ${to.sql}")
    }
    def assertStaysInSlot(from: DataType, to: DataType): Unit = {
      assert(Cast.canTryCast(from, to), s"${from.sql} to ${to.sql}")
      assert(!Cast.tryCastMapFailureReachesResult(from, to), s"${from.sql} to ${to.sql}")
    }
    assertReachesResult(ArrayType(mapOfLongKeys, false), ArrayType(mapOfDoubleKeys, false))
    assertStaysInSlot(ArrayType(mapOfLongKeys, false), ArrayType(mapOfDoubleKeys, true))
    assertStaysInSlot(
      new StructType().add("s", new StructType().add("m", mapOfLongKeys, nullable = false),
        nullable = false),
      new StructType().add("s", new StructType().add("m", mapOfDoubleKeys), nullable = false))
    assertStaysInSlot(
      ArrayType(ArrayType(mapOfLongKeys, false), false),
      ArrayType(ArrayType(mapOfDoubleKeys, true), false))
    assertReachesResult(
      new StructType().add("m", mapOfLongKeys, nullable = false),
      new StructType().add("m", mapOfDoubleKeys, nullable = false))
    assertReachesResult(
      MapType(IntegerType, mapOfLongKeys, false), MapType(IntegerType, mapOfDoubleKeys, false))
    assertStaysInSlot(
      ArrayType(MapType(IntegerType, IntegerType, false), false),
      ArrayType(MapType(LongType, IntegerType, false), false))
    // Also below the outermost slot, unless an enclosing slot can hold NULL.
    assertReachesResult(
      ArrayType(ArrayType(mapOfLongKeys, false), false),
      ArrayType(ArrayType(mapOfDoubleKeys, false), false))
    assertReachesResult(
      new StructType().add("a", ArrayType(mapOfLongKeys, false), nullable = false),
      new StructType().add("a", ArrayType(mapOfDoubleKeys, false), nullable = false))
    assertReachesResult(
      MapType(IntegerType, MapType(IntegerType, mapOfLongKeys, false), false),
      MapType(IntegerType, MapType(IntegerType, mapOfDoubleKeys, false), false))
    assertStaysInSlot(
      ArrayType(ArrayType(mapOfLongKeys, false), false),
      ArrayType(ArrayType(mapOfDoubleKeys, false), true))
    assertStaysInSlot(
      new StructType().add("a", ArrayType(mapOfLongKeys, false)),
      new StructType().add("a", ArrayType(mapOfDoubleKeys, false)))
    assertStaysInSlot(
      MapType(IntegerType, MapType(IntegerType, mapOfLongKeys, false), false),
      MapType(IntegerType, MapType(IntegerType, mapOfDoubleKeys, false), true))
    // Keys that are not orderable are kept as they are, so the cast can not fail.
    val structKeys = MapType(
      new StructType().add("x", LongType).add("i", CalendarIntervalType), IntegerType, false)
    val castStructKeys = MapType(
      new StructType().add("x", DoubleType).add("i", CalendarIntervalType), IntegerType, false)
    assertStaysInSlot(ArrayType(structKeys, false), ArrayType(castStructKeys, false))
  }

  test("TRY_CAST typing of map casts does not depend on the map configs") {
    // Both configs are read when the cast runs, after nullability is fixed at analysis, so the
    // typing of a map cast that can fail on a duplicate map key, with each cast built under the
    // setting, gives the answers of the defaults.
    val longKeys = Literal.create(Map(1L -> 1), MapType(LongType, IntegerType, false))
    assert(!longKeys.nullable)
    val mapOfLongKeys = MapType(LongType, IntegerType, false)
    val mapOfDoubleKeys = MapType(DoubleType, IntegerType, false)
    val from = new StructType().add("m", mapOfLongKeys, nullable = false)
    val structOfLongKeys = Literal.create(Row(Map(1L -> 1)), from)
    assert(!structOfLongKeys.nullable)
    Seq(
      ("false", "EXCEPTION"),
      ("true", "EXCEPTION"),
      ("false", "LAST_WIN")).foreach { case (allowDuplicates, policy) =>
      withSQLConf(
          SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> allowDuplicates,
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> policy) {
        val setting = s"allowDuplicates=$allowDuplicates policy=$policy"
        assert(cast(longKeys, mapOfDoubleKeys).nullable, setting)
        assert(
          cast(structOfLongKeys, new StructType().add("m", mapOfDoubleKeys, nullable = false))
            .nullable, setting)
        assert(!cast(structOfLongKeys, new StructType().add("m", mapOfDoubleKeys)).nullable,
          setting)
      }
    }
  }

  test("TRY_CAST of nested maps that fail on a duplicate map key") {
    val mapOfLongKeys = MapType(LongType, IntegerType, false)
    val mapOfDoubleKeys = MapType(DoubleType, IntegerType, false)
    // BIGINT to DOUBLE rounds 2^53 + 1 to 2^53.
    val input = Literal.create(
      Seq(Seq(Map((1L << 53) -> 1, ((1L << 53) + 1) -> 2))),
      ArrayType(ArrayType(mapOfLongKeys, false), false))
    // Every slot from the map up to the result is NOT NULL, so the result takes the NULL.
    val allNotNull = cast(input, ArrayType(ArrayType(mapOfDoubleKeys, false), false))
    assert(allNotNull.resolved && allNotNull.nullable)
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkEvaluation(allNotNull, null)
    }
    // The failing map fills a NOT NULL inner element, so the inner array that holds it becomes
    // NULL in the outer array's nullable element.
    val outerNullable = cast(input, ArrayType(ArrayType(mapOfDoubleKeys, false), true))
    assert(outerNullable.resolved && !outerNullable.nullable)
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkEvaluation(outerNullable, Seq(null))
    }
    val toType = ArrayType(ArrayType(mapOfDoubleKeys, true), true)
    val tryCast = cast(input, toType)
    // The failing map becomes NULL in its nullable inner slot, so the arrays stay non-null.
    assert(tryCast.resolved && !tryCast.nullable)
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      // TRY_CAST returns NULL for the map that fails, also below the outermost slot.
      checkEvaluation(tryCast, Seq(Seq(null)))
    }
  }

  test("TRY_CAST of maps whose key cast can not merge keys") {
    // BOOLEAN to INT and the NULL keys of an empty map are one-to-one, so the cast can not fail.
    val booleanKeys =
      Literal.create(Map(true -> 1, false -> 2), MapType(BooleanType, IntegerType, false))
    val emptyMap = CreateMap(Nil)
    assert(emptyMap.dataType.keyType == NullType && !emptyMap.nullable)
    // An empty map's NULL keys up-cast to INT, so the cast stays not nullable.
    assert(!cast(emptyMap, MapType(IntegerType, IntegerType)).nullable)
    Seq(booleanKeys, emptyMap).foreach { input =>
      val fromType = input.dataType.asInstanceOf[MapType]
      val toType = MapType(IntegerType, IntegerType)
      assert(Cast.canTryCast(
        new StructType().add("m", fromType, nullable = false),
        new StructType().add("m", toType, nullable = false)), fromType.sql)
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkEvaluation(cast(booleanKeys, MapType(IntegerType, IntegerType)), Map(1 -> 1, 0 -> 2))
    }
  }

  test("TRY_CAST of a map whose DATE key fields overflow TIMESTAMP_NTZ") {
    // DATE to TIMESTAMP_NTZ overflows for dates more than about 292,000 years from 1970, and
    // TRY_CAST makes each such struct field NULL, so both keys become {d: NULL}.
    def date(s: String): Int = DateTimeUtils.stringToDate(UTF8String.fromString(s)).get
    val input = Literal(
      ArrayBasedMapData(
        Array(InternalRow(date("1000000-01-01")), InternalRow(date("1000001-01-01"))),
        Array(1, 2)),
      MapType(new StructType().add("d", DateType), IntegerType, valueContainsNull = false))
    val tryCast =
      cast(input, MapType(new StructType().add("d", TimestampNTZType), IntegerType), UTC_OPT)
    assert(tryCast.resolved)
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkEvaluation(tryCast, null)
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      checkEvaluation(tryCast, Map(Row(null) -> 2))
    }
  }

  test("TRY_CAST of a map with a key whose own cast fails") {
    // 3000000000 does not fit an INT, and a map key can not be NULL, so the whole map is NULL,
    // also when the cast keeps duplicate keys.
    val input = Literal.create(Map(3000000000L -> 1, 1L -> 2), MapType(LongType, IntegerType))
    val toType = MapType(IntegerType, IntegerType)
    Seq("false", "true").foreach { allowDuplicates =>
      withSQLConf(SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS.key -> allowDuplicates) {
        checkEvaluation(cast(input, toType), null)
      }
    }
  }

  test("TRY_CAST of several maps whose key casts merge keys") {
    // BIGINT to DOUBLE rounds 2^53 + 1 to 2^53. The cast of each map runs on the same builder in
    // generated code, so a failing map must not leave entries for the next one.
    val merged = Map((1L << 53) -> 1, ((1L << 53) + 1) -> 2)
    val distinct = Map(1L -> 1, 2L -> 2)
    val input = Literal.create(Seq(merged, distinct, merged, distinct),
      ArrayType(MapType(LongType, IntegerType, false), false))
    val toType = ArrayType(MapType(DoubleType, IntegerType, false), true)
    val castDistinct = Map(1.0D -> 1, 2.0D -> 2)
    val castMerged = Map((1L << 53).toDouble -> 2)
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkEvaluation(cast(input, toType), Seq(null, castDistinct, null, castDistinct))
      // Also after a map with a NULL key, as 3000000000 does not fit an INT.
      checkEvaluation(
        cast(Literal.create(Seq(Map(3000000000L -> 1), Map(1L -> 2)),
          ArrayType(MapType(LongType, IntegerType, false), false)),
          ArrayType(MapType(IntegerType, IntegerType, false), true)),
        Seq(null, Map(1 -> 2)))
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      checkEvaluation(cast(input, toType), Seq(castMerged, castDistinct, castMerged, castDistinct))
    }
  }

  test("TRY_CAST of small maps whose key casts merge keys after a much larger map") {
    // In generated code, the casts of all the maps run on one builder, whose key index the large
    // map grows and from which each smaller map removes only its own keys.
    val largeKeys = 0 until 5000
    val large = create_map(largeKeys.map(_.toLong), largeKeys)
    val merged = create_map(Seq(1L << 53, (1L << 53) + 1), Seq(1, 2))
    val distinct = create_map(Seq(1L, 2L), Seq(1, 2))
    val input = Literal(new GenericArrayData(Array[Any](large, merged, distinct, merged, distinct)),
      ArrayType(MapType(LongType, IntegerType, false), false))
    val toType = ArrayType(MapType(DoubleType, IntegerType, false), true)
    val castDistinct = create_map(Seq(1.0D, 2.0D), Seq(1, 2))
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkEvaluation(cast(input, toType),
        Seq(create_map(largeKeys.map(_.toDouble), largeKeys), null, castDistinct, null,
          castDistinct))
    }
  }

  test("print string") {
    assert(cast(Literal("1"), IntegerType).toString == "try_cast(1 as int)")
    assert(cast(Literal("1"), IntegerType).sql == "TRY_CAST('1' AS INT)")
  }

  test("nullability") {
    assert(!cast("abcdef", StringType).nullable)
    assert(!cast("abcdef", BinaryType).nullable)
  }

  test("only require timezone for datetime types") {
    assert(cast("abc", IntegerType).resolved)
    assert(!cast("abc", TimestampType).resolved)
    assert(cast("abc", TimestampType, UTC_OPT).resolved)
  }

  test("element type nullability") {
    val array = Literal.create(Seq("123", "true"),
      ArrayType(StringType, containsNull = false))
    // array element can be null after try_cast which violates the target type.
    val c1 = cast(array, ArrayType(BooleanType, containsNull = false))
    assert(!c1.resolved)

    val map = Literal.create(Map("a" -> "123", "b" -> "true"),
      MapType(StringType, StringType, valueContainsNull = false))
    // key can be null after try_cast which violates the map key requirement.
    val c2 = cast(map, MapType(IntegerType, StringType, valueContainsNull = true))
    assert(!c2.resolved)
    // map value can be null after try_cast which violates the target type.
    val c3 = cast(map, MapType(StringType, IntegerType, valueContainsNull = false))
    assert(!c3.resolved)

    val struct = Literal.create(
      InternalRow(
        UTF8String.fromString("123"),
        UTF8String.fromString("true")),
      new StructType()
        .add("a", StringType, nullable = true)
        .add("b", StringType, nullable = true))
    // struct field `b` can be null after try_cast which violates the target type.
    val c4 = cast(struct, new StructType()
      .add("a", BooleanType, nullable = true)
      .add("b", BooleanType, nullable = false))
    assert(!c4.resolved)
  }

  test("SPARK-62171: TRY_CAST from and to an OBJECT works like for a STRUCT") {
    val kinds = Seq[Array[StructField] => DataType](StructType(_), SqlObjectType(_))
    def field(dt: DataType, nullable: Boolean = true): Array[StructField] =
      Array(StructField("a", dt, nullable))
    val far = Row(LocalDate.ofEpochDay(Int.MaxValue))
    // The type of the source and target field, the value, and the result, if the cast is valid.
    val casts = Seq[(Array[StructField], Array[StructField], Row, Option[Any])](
      (field(StringType), field(IntegerType), Row("x"), Some(Row(null))),
      (field(StringType), field(IntegerType), Row("1"), Some(Row(1))),
      (field(IntegerType), field(LongType), Row(1), Some(Row(1L))),
      (field(IntegerType, false), field(LongType, false), Row(1), Some(Row(1L))),
      (field(IntegerType), field(ByteType), Row(1000), Some(Row(null))),
      (field(IntegerType), field(BinaryType), Row(1), Some(Row(Array[Byte](0, 0, 0, 1)))),
      (field(DateType), field(TimestampType), far, Some(Row(null))),
      // A nullable field, or a conversion that can return NULL, does not fill a NOT NULL field.
      (field(StringType, false), field(IntegerType, false), Row("1"), None),
      (field(IntegerType), field(LongType, false), Row(1), None),
      // A conversion that can only fail makes the enclosing value NULL.
      (field(IntegerType, false), field(ByteType, false), Row(1), Some(Row(1.toByte))),
      (field(IntegerType, false), field(ByteType, false), Row(1000), Some(null)),
      (field(DateType, false), field(TimestampType, false), far, Some(null)),
      (field(MapType(LongType, IntegerType), false), field(MapType(DoubleType, IntegerType), false),
        Row(Map(1L -> 1)), Some(Row(Map(1.0 -> 1)))),
      // No cast converts BOOLEAN to DATE, so the cast is rejected for both kinds.
      (field(BooleanType), field(DateType), Row(true), None))
    casts.foreach { case (fromField, toField, value, expected) =>
      val results = for (source <- kinds; target <- kinds) yield {
        val (from, to) = (source(fromField), target(toField))
        withClue(s"$from -> $to: ") {
          def withTimeZone(c: Cast): Cast = {
            val result = c.withTimeZone("UTC").asInstanceOf[Cast]
            result.copyTagsFrom(c)
            result
          }
          val tryCast = withTimeZone(userCast(value, from, to))
          assert(tryCast.resolved === expected.isDefined)
          expected.foreach { result =>
            checkEvaluation(tryCast, result)
            // The failure stays in the nearest enclosing value that can be NULL.
            checkEvaluation(
              withTimeZone(userCast(Seq(value), ArrayType(from), ArrayType(to))), Seq(result))
            checkEvaluation(
              withTimeZone(userCast(Row(value), source(Array(StructField("n", from))),
                target(Array(StructField("n", to))))),
              Row(result))
          }
          tryCast.nullable
        }
      }
      if (expected.isDefined) {
        // The first cast is the one between two STRUCTs.
        assert(results.distinct.length === 1, s"$fromField -> $toField: $results")
        if (expected.get == null) assert(results.head)
      }
    }
  }

  test("SPARK-62171: TRY_CAST to an OBJECT can be NULL if an attribute by name can fail") {
    def notNull(fields: (String, DataType)*): Array[StructField] =
      fields.map { case (name, dt) => StructField(name, dt, nullable = false) }.toArray
    val from = notNull("a" -> ByteType, "b" -> IntegerType)
    Seq(StructType(from), SqlObjectType(from)).foreach { source =>
      // By position, no attribute could overflow.
      val overflows = SqlObjectType(notNull("b" -> ByteType, "a" -> IntegerType))
      Seq(Row(1.toByte, 1000) -> null, Row(1.toByte, 2) -> Row(2.toByte, 1)).foreach {
        case (value, expected) =>
          val tryCast = userCast(value, source, overflows)
          assert(tryCast.checkInputDataTypes().isSuccess)
          assert(tryCast.nullable)
          checkEvaluation(tryCast, expected)
      }
      // By position, the second attribute could overflow.
      val upCast = userCast(
        Row(1.toByte, 1000), source, SqlObjectType(notNull("b" -> IntegerType, "a" -> ByteType)))
      assert(upCast.checkInputDataTypes().isSuccess)
      assert(!upCast.nullable)
      checkEvaluation(upCast, Row(1000, 1.toByte))
    }
  }

  test("SPARK-62171: TRY_CAST to an OBJECT gives NULL for the attribute with the failing name") {
    val from = Seq("a" -> StringType, "b" -> StringType, "c" -> LongType)
    val to = objectType("c" -> StringType, "b" -> IntegerType, "a" -> IntegerType)
    Seq(structType(from: _*), objectType(from: _*)).foreach { source =>
      checkEvaluation(userCast(Row("x", "2", 3L), source, to), Row("3", 2, null))
      checkEvaluation(userCast(Row("1", "x", 3L), source, to), Row("3", null, 1))
      checkEvaluation(userCast(Row("x", "x", null), source, to), Row(null, null, null))
      checkEvaluation(userCast(null, source, to), null)
    }
  }
}

class TryCastThrowExceptionSuite extends SparkFunSuite with ExpressionEvalHelper {
  // The method checkExceptionInExpression is overridden in TryCastSuite, so here we have a
  // new test suite for testing exceptions from the child of `try_cast()`.
  test("TryCast should not catch the exception from it's child") {
    val child = Divide(Literal(1.0), Literal(0.0), EvalMode.ANSI)
    checkExceptionInExpression[Exception](
      Cast(child, StringType, None, EvalMode.TRY),
      "Division by zero")
  }
}
