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

import scala.reflect.ClassTag

import org.apache.spark.{SparkFunSuite, SparkThrowable}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, ArrayData, DateTimeUtils}
import org.apache.spark.sql.catalyst.util.{GenericArrayData, MapData}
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

  test("SPARK-54586: try_cast invalid UTF-8 binary to string should return null") {
    // In TRY mode, invalid UTF-8 returns null instead of throwing
    checkEvaluation(cast(invalidUtf8Literal, StringType), null)

    // Valid UTF-8 should work
    checkEvaluation(cast(validUtf8Literal, StringType), UTF8String.fromString("Hello"))

    // Empty binary should work
    checkEvaluation(cast(emptyBinaryLiteral, StringType), UTF8String.fromString(""))
  }

  test("SPARK-54586: try_cast invalid UTF-8 with validation disabled (old behavior)") {
    withSQLConf(SQLConf.LEGACY_CAST_BINARY_TO_STRING_ALLOW_INVALID_UTF8.key -> "true") {
      // With validation disabled, invalid UTF-8 passes through (old behavior)
      val result = cast(invalidUtf8Literal, StringType).eval()
      assert(result != null, "Should not return null when validation is disabled")
      assert(!result.asInstanceOf[UTF8String].isValid(),
        "Result should contain invalid UTF-8")

      // Valid UTF-8 should still work
      checkEvaluation(cast(validUtf8Literal, StringType), UTF8String.fromString("Hello"))

      // Empty binary should work
      checkEvaluation(cast(emptyBinaryLiteral, StringType), UTF8String.fromString(""))
    }
  }

  test("SPARK-54586: try_cast binary to CHAR/VARCHAR with length constraints") {
    // Valid UTF-8 within length limit
    val shortBinary = Literal.create(Array[Byte](72, 105), BinaryType)  // "Hi"
    // CHAR pads with spaces to fixed length, VARCHAR doesn't
    checkEvaluation(cast(shortBinary, CharType(10)), "Hi".padTo(10, ' '))
    checkEvaluation(cast(shortBinary, VarcharType(10)), "Hi")

    // Valid UTF-8 exceeding length limit - try_cast returns NULL (can't truncate safely)
    val longBinary = Literal.create("Hello World".getBytes("UTF-8"), BinaryType)
    checkEvaluation(cast(longBinary, CharType(5)), null)
    checkEvaluation(cast(longBinary, VarcharType(5)), null)

    // Verify nullable for try_cast with length constraints
    assert(cast(longBinary, CharType(5)).nullable,
      "try_cast to CHAR with insufficient length should be nullable")
    assert(cast(longBinary, VarcharType(5)).nullable,
      "try_cast to VARCHAR with insufficient length should be nullable")

    // Verify nullable for plain StringType with validation
    withSQLConf(SQLConf.LEGACY_CAST_BINARY_TO_STRING_ALLOW_INVALID_UTF8.key -> "false") {
      assert(cast(invalidUtf8Literal, StringType).nullable,
        "try_cast binary to string should be nullable when validation enabled")
    }
  }

  test("SPARK-54586: try_cast array with invalid UTF-8 returns array with nulls") {
    val arrayLiteral = Literal.create(
      Seq(validUtf8Bytes, invalidUtf8Bytes),
      ArrayType(BinaryType, containsNull = false))

    val result = cast(arrayLiteral, ArrayType(StringType, containsNull = true)).eval()
    val resultArray = result.asInstanceOf[ArrayData]

    assert(resultArray.getUTF8String(0) == UTF8String.fromString("Hello"))
    assert(resultArray.isNullAt(1)) // Invalid UTF-8 becomes null
  }

  test("SPARK-54586: try_cast map with invalid UTF-8 value returns map with null value") {
    val mapLiteral = Literal.create(
      Map("key" -> invalidUtf8Bytes),
      MapType(StringType, BinaryType, valueContainsNull = false))

    val result = cast(mapLiteral,
      MapType(StringType, StringType, valueContainsNull = true)).eval()
    val resultMap = result.asInstanceOf[MapData]

    // Map should have the key, but value should be null
    val values = resultMap.valueArray()
    assert(values.isNullAt(0))
  }

  test("SPARK-54586: try_cast struct with invalid UTF-8 field returns struct with null field") {
    val structLiteral = Literal.create(
      InternalRow(invalidUtf8Bytes),
      StructType(Seq(StructField("field", BinaryType, nullable = false))))

    val result = cast(structLiteral,
      StructType(Seq(StructField("field", StringType, nullable = true)))).eval()
    val resultRow = result.asInstanceOf[InternalRow]

    // Field should be null
    assert(resultRow.isNullAt(0))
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
