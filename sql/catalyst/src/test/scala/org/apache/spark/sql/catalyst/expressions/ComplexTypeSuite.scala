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

import org.apache.spark.{SparkArrayIndexOutOfBoundsException, SparkFunSuite, SparkIllegalArgumentException, SparkRuntimeException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{caseInsensitiveResolution, caseSensitiveResolution, Resolver, TypeCheckResult, UnresolvedExtractValue}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, GenerateUnsafeProjection}
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.TypeUtils.ordinalNumber
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String, VariantVal}

class ComplexTypeSuite extends SparkFunSuite with ExpressionEvalHelper {

  /**
   * Runs through the testFunc for all integral data types.
   *
   * @param testFunc a test function that accepts a conversion function to convert an integer
   *                 into another data type.
   */
  private def testIntegralDataTypes(testFunc: (Int => Any) => Unit): Unit = {
    testFunc(_.toByte)
    testFunc(_.toShort)
    testFunc(identity)
    testFunc(_.toLong)
  }

  test("GetArrayItem") {
    val typeA = ArrayType(StringType)
    val array = Literal.create(Seq("a", "b"), typeA)
    testIntegralDataTypes { convert =>
      checkEvaluation(GetArrayItem(array, Literal(convert(1))), "b")
    }
    val nullArray = Literal.create(null, typeA)
    val nullInt = Literal.create(null, IntegerType)
    checkEvaluation(GetArrayItem(nullArray, Literal(1)), null)
    checkEvaluation(GetArrayItem(array, nullInt), null)
    checkEvaluation(GetArrayItem(nullArray, nullInt), null)

    val nonNullArray = Literal.create(Seq(1), ArrayType(IntegerType, false))
    checkEvaluation(GetArrayItem(nonNullArray, Literal(0)), 1)

    val nestedArray = Literal.create(Seq(Seq(1)), ArrayType(ArrayType(IntegerType)))
    checkEvaluation(GetArrayItem(nestedArray, Literal(0)), Seq(1))
  }

  test("SPARK-33386: GetArrayItem ArrayIndexOutOfBoundsException") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        val array = Literal.create(Seq("a", "b"), ArrayType(StringType))

        if (ansiEnabled) {
          checkExceptionInExpression[Exception](
            GetArrayItem(array, Literal(5)),
            "The index 5 is out of bounds. The array has 2 elements."
          )

          checkExceptionInExpression[Exception](
            GetArrayItem(array, Literal(-1)),
            "The index -1 is out of bounds. The array has 2 elements."
          )
        } else {
          checkEvaluation(GetArrayItem(array, Literal(5)), null)
          checkEvaluation(GetArrayItem(array, Literal(-1)), null)
        }
      }
    }
  }

  test("GetArrayItem with a BIGINT index outside the INT range with ANSI mode on") {
    def outOfBounds(index: Long): String =
      s"[INVALID_ARRAY_INDEX] The index $index is out of bounds. The array has 3 elements."

    val array = Literal.create(Seq("a", "b", "c"), ArrayType(StringType))
    val inputIndex = BoundReference(0, LongType, nullable = false)
    // Narrowed to an INT, these indexes would be 0, 1, 2, Int.MinValue, Int.MaxValue, 0 and -1.
    val indexes = Seq(
      4294967296L, 4294967297L, -4294967294L, 2147483648L, -2147483649L, Long.MinValue,
      Long.MaxValue)
    indexes.foreach { index =>
      // The index is a constant, or comes from the input row.
      Seq(Literal(index), inputIndex).foreach { ordinal =>
        checkExceptionInExpression[SparkArrayIndexOutOfBoundsException](
          GetArrayItem(array, ordinal, failOnError = true), create_row(index), outOfBounds(index))
      }
    }

    // The same holds for `array(...)[constant]`, whose nullability depends on the elements.
    val elements = CreateArray(Seq(Literal(10), Literal.create(null, IntegerType), Literal(30)))
    Seq(4294967296L, 4294967297L).foreach { index =>
      checkExceptionInExpression[SparkArrayIndexOutOfBoundsException](
        GetArrayItem(elements, Literal(index), failOnError = true), outOfBounds(index))
    }

    // A BIGINT index inside the INT range behaves as before.
    checkEvaluation(GetArrayItem(array, Literal(1L), failOnError = true), "b")
    checkExceptionInExpression[SparkArrayIndexOutOfBoundsException](
      GetArrayItem(array, Literal(5L), failOnError = true), outOfBounds(5))
  }

  test("GetArrayItem with a BIGINT index outside the INT range with ANSI mode off") {
    // With ANSI mode off, the index is narrowed to an INT before the bounds check, as
    // `CAST(index AS INT)` narrows it.
    val array = Literal.create(Seq("a", "b", "c"), ArrayType(StringType))
    val inputIndex = BoundReference(0, LongType, nullable = false)
    Seq(
      4294967296L -> "a",
      4294967297L -> "b",
      -4294967294L -> "c",
      2147483648L -> null,
      -2147483649L -> null,
      Long.MinValue -> "a",
      Long.MaxValue -> null).foreach { case (index, expected) =>
      // The index is a constant, or comes from the input row.
      Seq(Literal(index), inputIndex).foreach { ordinal =>
        checkEvaluation(
          GetArrayItem(array, ordinal, failOnError = false), expected, create_row(index))
      }
    }

    // The nullability of `array(...)[constant]` also follows the narrowed index.
    val elements = CreateArray(Seq(Literal(10), Literal.create(null, IntegerType), Literal(30)))
    Seq(4294967296L -> 10, 4294967297L -> null, -4294967294L -> 30, Long.MaxValue -> null)
      .foreach { case (index, expected) =>
        val item = GetArrayItem(elements, Literal(index), failOnError = false)
        assert(item.nullable == (expected == null))
        checkEvaluation(item, expected)
      }

    // A BIGINT index inside the INT range behaves as an INT index.
    checkEvaluation(GetArrayItem(array, Literal(1L), failOnError = false), "b")
    checkEvaluation(GetArrayItem(array, Literal(5L), failOnError = false), null)
  }

  test("GetArrayItem with an integral index from the input row with ANSI mode on") {
    // Interpreted evaluation and generated code must agree for an index of each integral type.
    val array = Literal.create(Seq("a", "b", "c"), ArrayType(StringType))
    Seq[(DataType, Long => Any)](
      (ByteType, (i: Long) => i.toByte),
      (ShortType, (i: Long) => i.toShort),
      (IntegerType, (i: Long) => i.toInt),
      (LongType, (i: Long) => i)).foreach { case (indexType, convert) =>
      val item = GetArrayItem(
        array, BoundReference(0, indexType, nullable = false), failOnError = true)
      checkEvaluation(item, "b", create_row(convert(1)))
      Seq(-1L, 3L).foreach { index =>
        checkExceptionInExpression[SparkArrayIndexOutOfBoundsException](
          item, create_row(convert(index)),
          s"[INVALID_ARRAY_INDEX] The index $index is out of bounds. The array has 3 elements.")
      }
    }
  }

  test("SPARK-40066: GetMapValue returns null on invalid map value access") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        val map = Literal.create(Map(1 -> "a", 2 -> "b"), MapType(IntegerType, StringType))
        checkEvaluation(GetMapValue(map, Literal(5)), null)
      }
    }
  }

  test("SPARK-26637 handles GetArrayItem nullability correctly when input array size is constant") {
    // CreateArray case
    val a = AttributeReference("a", IntegerType, nullable = false)()
    val b = AttributeReference("b", IntegerType, nullable = true)()
    val array = CreateArray(a :: b :: Nil)
    assert(!GetArrayItem(array, Literal(0)).nullable)
    assert(GetArrayItem(array, Literal(1)).nullable)
    assert(!GetArrayItem(array, Subtract(Literal(2), Literal(2))).nullable)
    assert(GetArrayItem(array, AttributeReference("ordinal", IntegerType)()).nullable)
    // A null ordinal returns null even when neither the array nor its elements can be null.
    val nonNullArray = CreateArray(a :: Nil)
    val nullableOrdinal = AttributeReference("ordinal", IntegerType)()
    val nonNullOrdinal = AttributeReference("ordinal", IntegerType, nullable = false)()
    Seq(true, false).foreach { failOnError =>
      assert(GetArrayItem(nonNullArray, nullableOrdinal, failOnError).nullable)
      assert(GetArrayItem(nonNullArray, nonNullOrdinal, failOnError).nullable == !failOnError)
    }

    // GetArrayStructFields case
    val f1 = StructField("a", IntegerType, nullable = false)
    val f2 = StructField("b", IntegerType, nullable = true)
    val structType = StructType(f1 :: f2 :: Nil)
    val c = AttributeReference("c", structType, nullable = false)()
    val inputArray1 = CreateArray(c :: Nil)
    val inputArray1ContainsNull = c.nullable
    val stArray1 = GetArrayStructFields(inputArray1, f1, 0, 2, inputArray1ContainsNull)
    assert(!GetArrayItem(stArray1, Literal(0)).nullable)
    val stArray2 = GetArrayStructFields(inputArray1, f2, 1, 2, inputArray1ContainsNull)
    assert(GetArrayItem(stArray2, Literal(0)).nullable)

    val d = AttributeReference("d", structType, nullable = true)()
    val inputArray2 = CreateArray(c :: d :: Nil)
    val inputArray2ContainsNull = c.nullable || d.nullable
    val stArray3 = GetArrayStructFields(inputArray2, f1, 0, 2, inputArray2ContainsNull)
    assert(!GetArrayItem(stArray3, Literal(0)).nullable)
    assert(GetArrayItem(stArray3, Literal(1)).nullable)
    val stArray4 = GetArrayStructFields(inputArray2, f2, 1, 2, inputArray2ContainsNull)
    assert(GetArrayItem(stArray4, Literal(0)).nullable)
    assert(GetArrayItem(stArray4, Literal(1)).nullable)
  }

  test("SPARK-60755: GetArrayItem on CreateArray generates code when the result is not nullable") {
    val a = BoundReference(0, StringType, nullable = false)
    val b = BoundReference(1, StringType, nullable = true)
    val input = create_row("x", null)
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        // The array can contain NULL, but the selected element cannot.
        checkEvaluation(GetArrayItem(CreateArray(Seq(a, b)), Literal(0)), "x", input)
        // No element can be NULL.
        checkEvaluation(GetArrayItem(CreateArray(Seq(a)), Literal(0)), "x", input)
        // The index is invalid in every row.
        if (ansiEnabled) {
          checkExceptionInExpression[Exception](
            GetArrayItem(CreateArray(Seq(b)), Literal(5)), input, "out of bounds")
        } else {
          checkEvaluation(GetArrayItem(CreateArray(Seq(b)), Literal(5)), null, input)
        }
      }
    }
  }

  Seq((Int.MaxValue, "Linear Lookup"), (0, "Hash Lookup")).foreach { case (threshold, name) =>
    test(s"GetMapValue - $name") {
      withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> threshold.toString) {
        val typeM = MapType(StringType, StringType)
        val map = Literal.create(Map("a" -> "b"), typeM)
        val nullMap = Literal.create(null, typeM)
        val nullString = Literal.create(null, StringType)

        // 1. Basic lookup (String keys)
        checkEvaluation(GetMapValue(map, Literal("a")), "b")
        checkEvaluation(GetMapValue(map, nullString), null)
        checkEvaluation(GetMapValue(nullMap, nullString), null)
        checkEvaluation(GetMapValue(map, nullString), null)

        val nonNullMap = Literal.create(Map("a" -> 1), MapType(StringType, IntegerType, false))
        checkEvaluation(GetMapValue(nonNullMap, Literal("a")), 1)

        // 2. Nested map
        val nestedMap = Literal.create(Map("a" -> Map("b" -> "c")), MapType(StringType, typeM))
        checkEvaluation(GetMapValue(nestedMap, Literal("a")), Map("b" -> "c"))

        // 3. Basic lookup (Int keys)
        val intMap = Literal.create(Map(1 -> 10, 2 -> 20, 3 -> 30),
          MapType(IntegerType, IntegerType))
        checkEvaluation(GetMapValue(intMap, Literal(1)), 10)
        checkEvaluation(GetMapValue(intMap, Literal(2)), 20)
        checkEvaluation(GetMapValue(intMap, Literal(3)), 30)
        checkEvaluation(GetMapValue(intMap, Literal(4)), null)

        val emptyMap = Literal.create(Map.empty[Int, Int], MapType(IntegerType, IntegerType))
        checkEvaluation(GetMapValue(emptyMap, Literal(1)), null)

        // 4. Special data
        // Duplicate keys: Spark MapType doesn't enforce uniqueness in the underlying
        // data structure (ArrayBasedMapData)
        // We construct it manually to simulate duplicates.
        val keys = new GenericArrayData(Array(1, 2, 1))
        val values = new GenericArrayData(Array(10, 20, 30))
        val dupMapData = new ArrayBasedMapData(keys, values)
        val dupMap = Literal.create(dupMapData, MapType(IntegerType, IntegerType))
        // Should return the first match
        checkEvaluation(GetMapValue(dupMap, Literal(1)), 10)
        checkEvaluation(GetMapValue(dupMap, Literal(2)), 20)

        // Null values
        val nullValueMap = Literal.create(Map(1 -> null), MapType(IntegerType, StringType))
        checkEvaluation(GetMapValue(nullValueMap, Literal(1)), null)

        // NaN keys
        val nan = Double.NaN
        val floatNan = Float.NaN
        val doubleMap = Literal.create(Map(1.0 -> 10, nan -> 20), MapType(DoubleType, IntegerType))
        checkEvaluation(GetMapValue(doubleMap, Literal(1.0)), 10)
        checkEvaluation(GetMapValue(doubleMap, Literal(nan)), 20)

        val floatMap = Literal.create(Map(1.0f -> 10, floatNan -> 20),
          MapType(FloatType, IntegerType))
        checkEvaluation(GetMapValue(floatMap, Literal(1.0f)), 10)
        checkEvaluation(GetMapValue(floatMap, Literal(floatNan)), 20)

        // 5. Key types
        // Long
        val longMap = Literal.create(Map(1L -> 10, 2L -> 20), MapType(LongType, IntegerType))
        checkEvaluation(GetMapValue(longMap, Literal(1L)), 10)
        checkEvaluation(GetMapValue(longMap, Literal(3L)), null)

        // String
        val stringMap = Literal.create(Map("a" -> "A", "b" -> "B"), MapType(StringType, StringType))
        checkEvaluation(GetMapValue(stringMap, Literal("a")), "A")
        checkEvaluation(GetMapValue(stringMap, Literal("c")), null)

        // Decimal
        val decType = DecimalType(10, 2)
        val d1 = Decimal("1.00")
        val d2 = Decimal("2.50")
        val d3 = Decimal("3.75")
        val decimalMap = Literal.create(
          Map(d1 -> 10, d2 -> 20, d3 -> 30),
          MapType(decType, IntegerType))
        checkEvaluation(GetMapValue(decimalMap, Literal(d1, decType)), 10)
        checkEvaluation(GetMapValue(decimalMap, Literal(d2, decType)), 20)
        checkEvaluation(GetMapValue(decimalMap, Literal(d3, decType)), 30)
        checkEvaluation(GetMapValue(decimalMap, Literal(Decimal("9.99"), decType)), null)

        // Decimal with different precision/scale
        val decType2 = DecimalType(38, 18)
        val d4 = Decimal("12345678901234567890.123456789012345678")
        val d5 = Decimal("99999999999999999999.999999999999999999")
        val bigDecimalMap = Literal.create(
          Map(d4 -> 100, d5 -> 200),
          MapType(decType2, IntegerType))
        checkEvaluation(GetMapValue(bigDecimalMap, Literal(d4, decType2)), 100)
        checkEvaluation(GetMapValue(bigDecimalMap, Literal(d5, decType2)), 200)
        checkEvaluation(GetMapValue(bigDecimalMap,
          Literal(Decimal("0.000000000000000001"), decType2)), null)

        // Decimal zero key
        val zeroDecMap = Literal.create(
          Map(Decimal("0.00") -> 99, d1 -> 10),
          MapType(decType, IntegerType))
        checkEvaluation(GetMapValue(zeroDecMap, Literal(Decimal("0.00"), decType)), 99)
        checkEvaluation(GetMapValue(zeroDecMap, Literal(d1, decType)), 10)

        // Decimal negative keys
        val negDecMap = Literal.create(
          Map(Decimal("-1.50") -> 10, Decimal("-99.99") -> 20, d1 -> 30),
          MapType(decType, IntegerType))
        checkEvaluation(GetMapValue(negDecMap, Literal(Decimal("-1.50"), decType)), 10)
        checkEvaluation(GetMapValue(negDecMap, Literal(Decimal("-99.99"), decType)), 20)
        checkEvaluation(GetMapValue(negDecMap, Literal(d1, decType)), 30)
        checkEvaluation(GetMapValue(negDecMap, Literal(Decimal("1.50"), decType)), null)

        // Decimal key with null value
        val decNullValMap = Literal.create(
          Map(d1 -> null, d2 -> 20),
          MapType(decType, IntegerType))
        checkEvaluation(GetMapValue(decNullValMap, Literal(d1, decType)), null)
        checkEvaluation(GetMapValue(decNullValMap, Literal(d2, decType)), 20)

        // Decimal at compact/BigDecimal boundary (precision=18)
        val decType18 = DecimalType(18, 0)
        val boundary1 = Decimal(999999999999999999L)
        val boundary2 = Decimal(-999999999999999999L)
        val boundaryMap = Literal.create(
          Map(boundary1 -> 100, boundary2 -> 200),
          MapType(decType18, IntegerType))
        checkEvaluation(GetMapValue(boundaryMap, Literal(boundary1, decType18)), 100)
        checkEvaluation(GetMapValue(boundaryMap, Literal(boundary2, decType18)), 200)
        checkEvaluation(GetMapValue(boundaryMap, Literal(Decimal(0L), decType18)), null)

        // Decimal duplicate keys
        val decKeys = new GenericArrayData(Array(d1, d2, d1))
        val decValues = new GenericArrayData(Array(10, 20, 30))
        val dupDecMapData = new ArrayBasedMapData(decKeys, decValues)
        val dupDecMap = Literal.create(dupDecMapData, MapType(decType, IntegerType))
        checkEvaluation(GetMapValue(dupDecMap, Literal(d1, decType)), 10)
        checkEvaluation(GetMapValue(dupDecMap, Literal(d2, decType)), 20)

        // Time keys
        val timeType = TimeType()
        val t1 = DateTimeTestUtils.localTime(10, 30, 0)
        val t2 = DateTimeTestUtils.localTime(14, 0, 30)
        val t3 = DateTimeTestUtils.localTime(23, 59, 59, 999999)
        val timeMap = Literal.create(Map(t1 -> 10, t2 -> 20, t3 -> 30),
          MapType(timeType, IntegerType))
        checkEvaluation(GetMapValue(timeMap, Literal(t1, timeType)), 10)
        checkEvaluation(GetMapValue(timeMap, Literal(t2, timeType)), 20)
        checkEvaluation(GetMapValue(timeMap, Literal(t3, timeType)), 30)
        checkEvaluation(GetMapValue(timeMap,
          Literal(DateTimeTestUtils.localTime(0, 0, 0), timeType)), null)

        // Time zero (midnight)
        val t0 = DateTimeTestUtils.localTime()
        val timeZeroMap = Literal.create(Map(t0 -> 99, t1 -> 10),
          MapType(timeType, IntegerType))
        checkEvaluation(GetMapValue(timeZeroMap, Literal(t0, timeType)), 99)

        // Time duplicate keys
        val timeKeys = new GenericArrayData(Array(t1, t2, t1))
        val timeValues = new GenericArrayData(Array(10, 20, 30))
        val dupTimeMapData = new ArrayBasedMapData(timeKeys, timeValues)
        val dupTimeMap = Literal.create(dupTimeMapData, MapType(timeType, IntegerType))
        checkEvaluation(GetMapValue(dupTimeMap, Literal(t1, timeType)), 10)
        checkEvaluation(GetMapValue(dupTimeMap, Literal(t2, timeType)), 20)

        // Nanosecond timestamp keys (SPARK-57841). Physically TimestampNanosVal objects, so they
        // use the hashCode()/equals() fall-through arm of genHash / hashKeyOnDriver / genEqual --
        // NOT the primitive-long arm that lists only microsecond timestamps. Keys share epochMicros
        // and differ only in nanosWithinMicro, so a correct lookup must consult the full
        // sub-microsecond value on both the hash (threshold 0) and linear (threshold Int.MaxValue)
        // paths. Built from internal TimestampNanosVal via ArrayBasedMapData because Literal.create
        // of a Scala Map with a nanos type routes through the schema-aware converter, which accepts
        // only LocalDateTime / Instant keys (see the Decimal / Time duplicate-key cases above).
        val ntz9 = TimestampNTZNanosType(9)
        val micros = 1577836800000000L // 2020-01-01T00:00:00Z
        val n1 = TimestampNanosTestUtils.nanosVal(micros, 1)
        val n2 = TimestampNanosTestUtils.nanosVal(micros, 999) // same micro as n1, must not alias
        val n3 = TimestampNanosTestUtils.nanosVal(micros + 1, 0)
        val ntzNanosMap = Literal.create(
          new ArrayBasedMapData(
            new GenericArrayData(Array[Any](n1, n2, n3)),
            new GenericArrayData(Array[Any](10, 20, 30))),
          MapType(ntz9, IntegerType))
        checkEvaluation(GetMapValue(ntzNanosMap, Literal(n1, ntz9)), 10)
        checkEvaluation(GetMapValue(ntzNanosMap, Literal(n2, ntz9)), 20)
        checkEvaluation(GetMapValue(ntzNanosMap, Literal(n3, ntz9)), 30)
        checkEvaluation(GetMapValue(ntzNanosMap,
          Literal(TimestampNanosTestUtils.nanosVal(micros, 500), ntz9)), null)

        // LTZ family behaves the same; also cover a null map value.
        val ltz9 = TimestampLTZNanosType(9)
        val l1 = TimestampNanosTestUtils.nanosVal(micros, 100)
        val l2 = TimestampNanosTestUtils.nanosVal(micros, 900)
        val ltzNanosMap = Literal.create(
          new ArrayBasedMapData(
            new GenericArrayData(Array[Any](l1, l2)),
            new GenericArrayData(Array[Any](10, null))),
          MapType(ltz9, IntegerType))
        checkEvaluation(GetMapValue(ltzNanosMap, Literal(l1, ltz9)), 10)
        checkEvaluation(GetMapValue(ltzNanosMap, Literal(l2, ltz9)), null) // present, null value
        checkEvaluation(GetMapValue(ltzNanosMap,
          Literal(TimestampNanosTestUtils.nanosVal(micros, 500), ltz9)), null) // absent

        // Nanosecond duplicate keys: first match wins (ArrayBasedMapData first-wins semantics).
        val dupNanosMap = Literal.create(
          new ArrayBasedMapData(
            new GenericArrayData(Array[Any](n1, n2, n1)),
            new GenericArrayData(Array[Any](10, 20, 30))),
          MapType(ntz9, IntegerType))
        checkEvaluation(GetMapValue(dupNanosMap, Literal(n1, ntz9)), 10)
        checkEvaluation(GetMapValue(dupNanosMap, Literal(n2, ntz9)), 20)

        // 6. Binary Keys
        val binaryMap = Literal.create(Map(Array(1.toByte) -> 10, Array(2.toByte) -> 20),
          MapType(BinaryType, IntegerType))
        checkEvaluation(GetMapValue(binaryMap, Literal(Array(1.toByte))), 10)
        checkEvaluation(GetMapValue(binaryMap, Literal(Array(3.toByte))), null)

        // 7. Array Keys
        val arrayType = ArrayType(IntegerType)
        val arrayMap = Literal.create(
          Map(Array(1, 2) -> 10, Array(3, 4) -> 20),
          MapType(arrayType, IntegerType))
        checkEvaluation(GetMapValue(arrayMap, Literal.create(Array(1, 2), arrayType)), 10)
        checkEvaluation(GetMapValue(arrayMap, Literal.create(Array(3, 4), arrayType)), 20)
        checkEvaluation(GetMapValue(arrayMap, Literal.create(Array(5, 6), arrayType)), null)

        // 8. Struct Keys
        val structType = new StructType().add("a", "int").add("b", "int")
        val structMap = Literal.create(
          Map(create_row(1, 1) -> 10, create_row(2, 2) -> 20),
          MapType(structType, IntegerType))
        checkEvaluation(GetMapValue(structMap, Literal.create(create_row(1, 1), structType)), 10)
        checkEvaluation(GetMapValue(structMap, Literal.create(create_row(2, 2), structType)), 20)
        checkEvaluation(GetMapValue(structMap, Literal.create(create_row(3, 3), structType)), null)
      }
    }
  }

  for (keyType <- Seq(FloatType, DoubleType);
       zeros <- Seq(Seq(-0.0d), Seq(0.0d), Seq(-0.0d, 0.0d), Seq(0.0d, -0.0d))) {
    test(s"map lookup uses SQL signed-zero equality: $keyType, $zeros") {
      def key(value: Double): Any =
        if (keyType == FloatType) (value.toFloat: Any) else value
      val keys = (zeros ++ Seq(1.0d, Double.NaN)).map(key).toArray
      val values = keys.indices.map(_ + 10).toArray
      val map = Literal.create(new ArrayBasedMapData(
        new GenericArrayData(keys), new GenericArrayData(values)),
        MapType(keyType, IntegerType, valueContainsNull = false))
      for (threshold <- Seq(0, Int.MaxValue)) {
        withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> threshold.toString) {
          val lookup = BoundReference(0, keyType, nullable = true)
          val get = GetMapValue(map, lookup)
          assert(get.usesFoldableHashLookup == (threshold == 0))
          for (expression <- Seq(get, ElementAt(map, lookup, failOnError = false))) {
            checkEvaluation(expression, 10, InternalRow(key(-0.0d)))
            checkEvaluation(expression, 10, InternalRow(key(0.0d)))
            checkEvaluation(expression, zeros.size + 10, InternalRow(key(1.0d)))
            checkEvaluation(expression, zeros.size + 11, InternalRow(key(Double.NaN)))
            checkEvaluation(expression, null, InternalRow(key(42.0d)))
            checkEvaluation(expression, null, InternalRow(null))
          }
        }
      }
    }
  }

  test("GetMapValue - non-foldable map always uses linear scan") {
    // With threshold=0, a foldable map would take the hash path. A non-foldable map (backed by
    // a row column) must still fall back to linear scan, because its hash index cannot be
    // reused across rows (building it per row is a perf regression vs. linear).
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "0") {
      val mapType = MapType(IntegerType, IntegerType)
      val mapData = ArrayBasedMapData(Map(1 -> 10, 2 -> 20, 3 -> 30))
      val row = create_row(mapData)
      val mapRef = BoundReference(0, mapType, nullable = true)
      assert(!mapRef.foldable)

      // Behavior still correct.
      checkEvaluation(GetMapValue(mapRef, Literal(1)), 10, row)
      checkEvaluation(GetMapValue(mapRef, Literal(2)), 20, row)
      checkEvaluation(GetMapValue(mapRef, Literal(4)), null, row)

      checkEvaluation(ElementAt(mapRef, Literal(3)), 30, row)
      checkEvaluation(ElementAt(mapRef, Literal(99)), null, row)

      // A null map from a non-foldable reference must still return null.
      val nullRow = create_row(null)
      checkEvaluation(GetMapValue(mapRef, Literal(1)), null, nullRow)

      // Strategy choice: non-foldable input never takes the hash path, independent of
      // threshold. This guards against future refactors that accidentally route every map
      // through the hash executor (a regression that behavior-only tests wouldn't catch).
      assert(!GetMapValue(mapRef, Literal(1)).usesFoldableHashLookup)
      assert(!ElementAt(mapRef, Literal(1)).usesFoldableHashLookup)
    }
  }

  test("SPARK-59598: map lookup must not match a null key") {
    // A map whose key array contains a null. `ArrayBasedMapBuilder` rejects null keys, but the
    // file-format readers build `ArrayBasedMapData` directly and do not: see the "the parquet
    // map may contains null or duplicated map keys" note in `ParquetRowConverter`. A lookup
    // must never match such a key, whichever executor and code path is used.
    def mapWithNullKey(keys: Array[Any], values: Array[Any]): ArrayBasedMapData =
      new ArrayBasedMapData(new GenericArrayData(keys), new GenericArrayData(values))

    // Primitive keys are the dangerous case: a null slot read with a primitive getter (codegen)
    // or unboxed by the natural ordering (interpreted) yields 0, so `m[0]` used to return the
    // null key's value instead of null.
    val intKeyMap = mapWithNullKey(Array(null, 1), Array(10, 20))
    val intMapType = MapType(IntegerType, IntegerType)

    // Non-foldable input -> LinearExecutor, regardless of threshold.
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "0") {
      val mapRef = BoundReference(0, intMapType, nullable = true)
      val row = create_row(intKeyMap)
      assert(!GetMapValue(mapRef, Literal(0)).usesFoldableHashLookup)

      checkEvaluation(GetMapValue(mapRef, Literal(0)), null, row)
      checkEvaluation(ElementAt(mapRef, Literal(0)), null, row)
      // Non-null keys in the same map still resolve, i.e. the scan skips the null slot rather
      // than stopping at it.
      checkEvaluation(GetMapValue(mapRef, Literal(1)), 20, row)
      checkEvaluation(ElementAt(mapRef, Literal(1)), 20, row)
    }

    // Foldable input above the threshold -> PrebuiltHashExecutor. The generated probe reads a
    // candidate key with a primitive getter, so a bucket built for a null key would also match
    // a lookup of 0.
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "0") {
      val foldable = Literal.create(intKeyMap, intMapType)
      assert(GetMapValue(foldable, Literal(0)).usesFoldableHashLookup)

      checkEvaluation(GetMapValue(foldable, Literal(0)), null)
      checkEvaluation(ElementAt(foldable, Literal(0)), null)
      checkEvaluation(GetMapValue(foldable, Literal(1)), 20)
      checkEvaluation(ElementAt(foldable, Literal(1)), 20)
    }

    // The sharpest case: the map also holds a real entry for 0. Matching the null key does not
    // merely invent a value, it returns one belonging to a different entry -- 10 instead of 99.
    val zeroAlsoPresent = mapWithNullKey(Array(null, 0), Array(10, 99))
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "0") {
      val mapRef = BoundReference(0, intMapType, nullable = true)
      val row = create_row(zeroAlsoPresent)
      checkEvaluation(GetMapValue(mapRef, Literal(0)), 99, row)
      checkEvaluation(ElementAt(mapRef, Literal(0)), 99, row)

      val foldable = Literal.create(zeroAlsoPresent, intMapType)
      checkEvaluation(GetMapValue(foldable, Literal(0)), 99)
      checkEvaluation(ElementAt(foldable, Literal(0)), 99)
    }

    // A primitive key type wider than Int, to cover a different java getter and default value.
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "0") {
      val longKeyMap = mapWithNullKey(Array(null, 1L), Array(10L, 20L))
      val mapRef = BoundReference(0, MapType(LongType, LongType), nullable = true)
      val row = create_row(longKeyMap)
      checkEvaluation(GetMapValue(mapRef, Literal(0L)), null, row)
      checkEvaluation(GetMapValue(mapRef, Literal(1L)), 20L, row)
    }

    // Non-primitive keys: the interpreted ordering would compare against null and the generated
    // code would call `equals` on a value read from a null slot.
    val stringKeyMap = mapWithNullKey(
      Array(null, UTF8String.fromString("a")),
      Array(UTF8String.fromString("x"), UTF8String.fromString("y")))
    val stringMapType = MapType(StringType, StringType)
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "0") {
      val mapRef = BoundReference(0, stringMapType, nullable = true)
      val row = create_row(stringKeyMap)
      checkEvaluation(GetMapValue(mapRef, Literal("a")), "y", row)
      checkEvaluation(GetMapValue(mapRef, Literal("missing")), null, row)
      checkEvaluation(ElementAt(mapRef, Literal("a")), "y", row)
      checkEvaluation(ElementAt(mapRef, Literal("missing")), null, row)

      // Foldable object keys go through the hash executor, whose driver-side bucket build
      // calls hashCode on each key and would fail outright on a null.
      val foldable = Literal.create(stringKeyMap, stringMapType)
      checkEvaluation(GetMapValue(foldable, Literal("a")), "y")
      checkEvaluation(GetMapValue(foldable, Literal("missing")), null)
    }
  }

  test("GetMapValue - strategy choice for foldable maps") {
    // Build a foldable map literal large enough to clear the default threshold. The
    // strategy assertions here pair with the non-foldable test above: together they lock in
    // that foldability, not size alone, gates the hash path.
    val entries = (0 until 2000).map(i => i -> i.toString).toMap
    val foldableLit = Literal.create(entries, MapType(IntegerType, StringType))
    val smallLit = Literal.create(Map(1 -> "a"), MapType(IntegerType, StringType))
    val binaryKeyLit = Literal.create(
      Map(Array[Byte](1) -> 10), MapType(BinaryType, IntegerType))

    // Foldable + above threshold + hashable key type --> PrebuiltHashExecutor.
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "1000") {
      assert(GetMapValue(foldableLit, Literal(1)).usesFoldableHashLookup)
      assert(ElementAt(foldableLit, Literal(1)).usesFoldableHashLookup)
    }

    // A nanosecond-timestamp key type is a hashable AtomicType, so a foldable nanos-keyed map above
    // the threshold takes the hash path too (SPARK-57841). Keys are internal TimestampNanosVal.
    val ntz9 = TimestampNTZNanosType(9)
    val nanosEntries = (0 until 2000).map { i =>
      TimestampNanosTestUtils.nanosVal(1577836800000000L + i, i % 1000) -> i
    }
    val nanosFoldableLit = Literal.create(
      new ArrayBasedMapData(
        new GenericArrayData(nanosEntries.map(_._1.asInstanceOf[Any]).toArray),
        new GenericArrayData(nanosEntries.map(_._2.asInstanceOf[Any]).toArray)),
      MapType(ntz9, IntegerType))
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "1000") {
      assert(GetMapValue(nanosFoldableLit,
        Literal(TimestampNanosTestUtils.nanosVal(1577836800000000L, 0), ntz9))
        .usesFoldableHashLookup)
    }

    // Foldable but below threshold --> LinearExecutor.
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "10000") {
      assert(!GetMapValue(foldableLit, Literal(1)).usesFoldableHashLookup)
    }

    // Foldable, size=1, threshold=0 --> still LinearExecutor (threshold is >=, len < threshold
    // is false here but we want to also confirm small maps don't regress with threshold=0).
    withSQLConf(SQLConf.MAP_LOOKUP_HASH_THRESHOLD.key -> "0") {
      assert(GetMapValue(smallLit, Literal(1)).usesFoldableHashLookup)

      // Unsupported key type (BinaryType fails typeWithProperEquals) --> LinearExecutor even
      // when foldable and threshold=0.
      assert(!GetMapValue(binaryKeyLit, Literal(Array[Byte](1))).usesFoldableHashLookup)
    }
  }

  test("GetStructField") {
    val typeS = StructType(StructField("a", IntegerType) :: Nil)
    val struct = Literal.create(create_row(1), typeS)
    val nullStruct = Literal.create(null, typeS)

    def getStructField(expr: Expression, fieldName: String): GetStructField = {
      expr.dataType match {
        case StructType(fields) =>
          val index = fields.indexWhere(_.name == fieldName)
          GetStructField(expr, index)
      }
    }

    checkEvaluation(getStructField(struct, "a"), 1)
    checkEvaluation(getStructField(nullStruct, "a"), null)

    val nestedStruct = Literal.create(create_row(create_row(1)),
      StructType(StructField("a", typeS) :: Nil))
    checkEvaluation(getStructField(nestedStruct, "a"), create_row(1))

    val typeS_fieldNotNullable = StructType(StructField("a", IntegerType, false) :: Nil)
    val struct_fieldNotNullable = Literal.create(create_row(1), typeS_fieldNotNullable)
    val nullStruct_fieldNotNullable = Literal.create(null, typeS_fieldNotNullable)

    assert(getStructField(struct_fieldNotNullable, "a").nullable === false)
    assert(getStructField(struct, "a").nullable)
    assert(getStructField(nullStruct_fieldNotNullable, "a").nullable)
    assert(getStructField(nullStruct, "a").nullable)
  }

  test("GetStructField checkInputDataTypes should fail when child is not StructType") {
    // Simulate a plan transformation that changes the child's type from StructType to
    // StringType after the GetStructField was created.
    val stringAttr = AttributeReference("c2", StringType)()
    val getField = GetStructField(stringAttr, 0, Some("f1"))

    assert(getField.checkInputDataTypes().isFailure)
    val result = getField.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(result.errorSubClass == "UNEXPECTED_INPUT_TYPE")
  }

  test("GetStructField toPrettySQL should not crash when child is not StructType") {
    val stringAttr = AttributeReference("c2", StringType)()
    val getField = GetStructField(stringAttr, 0, Some("f1"))

    // This should not throw ClassCastException
    val prettySQL = toPrettySQL(getField)
    assert(prettySQL.contains("c2"))
    assert(prettySQL.contains("f1"))
  }

  test("GetStructField over FileType: childSchema, dataType, canonicalization") {
    // A FILE is physically a struct of FileType.FIELDS, which childSchema unwraps. The name hint
    // is dropped on canonicalization, so `f.uri` and `f.URI` are the same expression.
    val fileAttr = AttributeReference("f", FileType.external)()
    val accessWithHint = GetStructField(fileAttr, FileType.URI_INDEX, Some("uri"))
    val accessWithoutHint = GetStructField(fileAttr, FileType.URI_INDEX)
    assert(accessWithHint.childSchema == FileType.asStruct)
    assert(accessWithHint.dataType == StringType)
    assert(accessWithHint.checkInputDataTypes().isSuccess)
    assert(accessWithHint.canonicalized == accessWithoutHint.canonicalized)
  }

  test("SPARK-63310: GetStructField over OBJECT") {
    val objectType = SqlObjectType(Array(
      StructField("a", IntegerType, nullable = false),
      StructField("b", StringType, nullable = true)))
    val objectAttr = AttributeReference("o", objectType)()
    val access = GetStructField(objectAttr, 0, Some("a"))
    assert(access.childSchema == StructType(objectType.fields))
    assert(access.dataType == IntegerType)
    assert(access.checkInputDataTypes().isSuccess)

    val value = CreateObjectValue(
      CreateNamedStruct(Seq(
        Literal("a"), Literal(7),
        Literal("b"), Literal.create(null, StringType))),
      objectType)
    assert(value.dataType == objectType)
    assert(!value.nullable)
    checkEvaluation(GetStructField(value, 0, Some("a")), 7)
    checkEvaluation(GetStructField(value, 1, Some("b")), null)
  }

  test("SPARK-62158: ExtractValue over OBJECT reads fields as STRUCT fields") {
    val innerType = SqlObjectType(Array(StructField("x", IntegerType, nullable = false)))
    val objectType = SqlObjectType(Array(
      StructField("a", IntegerType, nullable = false),
      StructField("b", StringType, nullable = true),
      StructField("inner", innerType, nullable = true)))
    val obj = Literal.create(Row(7, null, Row(3)), objectType)
    def extract(
        child: Expression,
        name: String,
        resolver: Resolver = SQLConf.get.resolver): Expression =
      ExtractValue(child, Literal(name), resolver)

    val a = extract(obj, "a")
    assert(a == GetStructField(obj, 0, Some("a")))
    assert(a.dataType == IntegerType)
    checkEvaluation(a, 7)
    checkEvaluation(extract(obj, "A", caseInsensitiveResolution), 7)
    checkEvaluation(extract(obj, "b"), null)
    checkEvaluation(extract(extract(obj, "inner"), "x"), 3)
    // A NULL OBJECT yields NULL fields.
    checkEvaluation(extract(Literal.create(null, objectType), "a"), null)

    checkError(
      exception = intercept[AnalysisException](extract(obj, "A", caseSensitiveResolution)),
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`A`", "fields" -> "`a`, `b`, `inner`"))
    checkError(
      exception = intercept[AnalysisException](extract(obj, "missing")),
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`missing`", "fields" -> "`a`, `b`, `inner`"))
    checkError(
      exception = intercept[AnalysisException](ExtractValue(obj, Literal(1), _ == _)),
      condition = "INVALID_EXTRACT_FIELD_TYPE",
      parameters = Map("extraction" -> "\"1\""))

    // Fields that differ only by case stay ambiguous under a case-insensitive resolver.
    val casedType = withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      SqlObjectType(Array(
        StructField("A", IntegerType, nullable = false),
        StructField("a", IntegerType, nullable = false)))
    }
    val cased = Literal.create(Row(1, 2), casedType)
    checkEvaluation(extract(cased, "A", caseSensitiveResolution), 1)
    checkEvaluation(extract(cased, "a", caseSensitiveResolution), 2)
    checkError(
      exception = intercept[AnalysisException](extract(cased, "a", caseInsensitiveResolution)),
      condition = "AMBIGUOUS_REFERENCE_TO_FIELDS",
      parameters = Map("field" -> "`a`", "count" -> "2"))
  }

  test("ExtractValue over FileType: the public fields by name") {
    val file = Literal.create(
      InternalRow(UTF8String.fromString("s3://bucket/a.pdf"), 10L, null,
        UTF8String.fromString("application/pdf"), null, Array[Byte](1, 2)),
      FileType())
    def extract(name: String, resolver: Resolver = SQLConf.get.resolver): Expression =
      ExtractValue(file, Literal(name), resolver)

    checkEvaluation(extract("uri"), "s3://bucket/a.pdf")
    checkEvaluation(extract("offset"), 10L)
    checkEvaluation(extract("size"), null)
    checkEvaluation(extract("content_type"), "application/pdf")
    checkEvaluation(extract("checksum"), null)
    checkEvaluation(extract("URI"), "s3://bucket/a.pdf")
    assert(extract("offset").dataType == LongType)
    assert(FileType.PUBLIC_FIELDS.forall(f => extract(f.name).nullable))

    // The internal inline field cannot be accessed by name.
    checkError(
      exception = intercept[AnalysisException](extract("inline")),
      condition = "FIELD_NOT_FOUND",
      sqlState = Some("42704"),
      parameters = Map(
        "fieldName" -> "`inline`",
        "fields" -> "`uri`, `offset`, `size`, `content_type`, `checksum`"))
    // Field names are case-sensitive under a case-sensitive resolver.
    checkError(
      exception = intercept[AnalysisException](
        extract("URI", caseSensitiveResolution)),
      condition = "FIELD_NOT_FOUND",
      sqlState = Some("42704"),
      parameters = Map(
        "fieldName" -> "`URI`",
        "fields" -> "`uri`, `offset`, `size`, `content_type`, `checksum`"))
  }

  test("GetArrayStructFields") {
    // test 4 types: struct field nullability X array element nullability
    val type1 = ArrayType(StructType(StructField("a", IntegerType) :: Nil))
    val type2 = ArrayType(StructType(StructField("a", IntegerType, nullable = false) :: Nil))
    val type3 = ArrayType(StructType(StructField("a", IntegerType) :: Nil), containsNull = false)
    val type4 = ArrayType(
      StructType(StructField("a", IntegerType, nullable = false) :: Nil), containsNull = false)

    val input1 = Literal.create(Seq(create_row(1)), type4)
    val input2 = Literal.create(Seq(create_row(null)), type3)
    val input3 = Literal.create(Seq(null), type2)
    val input4 = Literal.create(null, type1)

    def getArrayStructFields(expr: Expression, fieldName: String): Expression = {
      ExtractValue.apply(expr, Literal.create(fieldName, StringType), _ == _)
    }

    checkEvaluation(getArrayStructFields(input1, "a"), Seq(1))
    checkEvaluation(getArrayStructFields(input2, "a"), Seq(null))
    checkEvaluation(getArrayStructFields(input3, "a"), Seq(null))
    checkEvaluation(getArrayStructFields(input4, "a"), null)
  }

  test("SPARK-32167: nullability of GetArrayStructFields") {
    val resolver = SQLConf.get.resolver

    val array1 = ArrayType(
      new StructType().add("a", "int", nullable = true),
      containsNull = false)
    val data1 = Literal.create(Seq(Row(null)), array1)
    val get1 = ExtractValue(data1, Literal("a"), resolver).asInstanceOf[GetArrayStructFields]
    assert(get1.containsNull)

    val array2 = ArrayType(
      new StructType().add("a", "int", nullable = false),
      containsNull = true)
    val data2 = Literal.create(Seq(null), array2)
    val get2 = ExtractValue(data2, Literal("a"), resolver).asInstanceOf[GetArrayStructFields]
    assert(get2.containsNull)

    val array3 = ArrayType(
      new StructType().add("a", "int", nullable = false),
      containsNull = false)
    val data3 = Literal.create(Seq(Row(1)), array3)
    val get3 = ExtractValue(data3, Literal("a"), resolver).asInstanceOf[GetArrayStructFields]
    assert(!get3.containsNull)
  }

  test("CreateArray") {
    val intSeq = Seq(5, 10, 15, 20, 25)
    val longSeq = intSeq.map(_.toLong)
    val byteSeq = intSeq.map(_.toByte)
    val strSeq = intSeq.map(_.toString)
    checkEvaluation(CreateArray(intSeq.map(Literal(_))), intSeq, EmptyRow)
    checkEvaluation(CreateArray(longSeq.map(Literal(_))), longSeq, EmptyRow)
    checkEvaluation(CreateArray(byteSeq.map(Literal(_))), byteSeq, EmptyRow)
    checkEvaluation(CreateArray(strSeq.map(Literal(_))), strSeq, EmptyRow)

    val intWithNull = intSeq.map(Literal(_)) :+ Literal.create(null, IntegerType)
    val longWithNull = longSeq.map(Literal(_)) :+ Literal.create(null, LongType)
    val byteWithNull = byteSeq.map(Literal(_)) :+ Literal.create(null, ByteType)
    val strWithNull = strSeq.map(Literal(_)) :+ Literal.create(null, StringType)
    checkEvaluation(CreateArray(intWithNull), intSeq :+ null, EmptyRow)
    checkEvaluation(CreateArray(longWithNull), longSeq :+ null, EmptyRow)
    checkEvaluation(CreateArray(byteWithNull), byteSeq :+ null, EmptyRow)
    checkEvaluation(CreateArray(strWithNull), strSeq :+ null, EmptyRow)
    checkEvaluation(CreateArray(Literal.create(null, IntegerType) :: Nil), null :: Nil)

    val array = CreateArray(Seq(
      Literal.create(intSeq, ArrayType(IntegerType, containsNull = false)),
      Literal.create(intSeq :+ null, ArrayType(IntegerType, containsNull = true))))
    assert(array.dataType ===
      ArrayType(ArrayType(IntegerType, containsNull = true), containsNull = false))
    checkEvaluation(array, Seq(intSeq, intSeq :+ null))
  }

  test("SPARK-63148: CreateMap reuses string literal keys and evaluates values per row") {
    val value = BoundReference(0, IntegerType, nullable = true)
    val map = CreateMap(Seq(Literal("b"), value, Literal("a"), Literal(2)))
    val first = map.eval(InternalRow(1)).asInstanceOf[MapData]
    val second = map.eval(InternalRow(null)).asInstanceOf[MapData]
    assert(first.keyArray() eq second.keyArray())
    assert(first.valueArray().getInt(0) == 1)
    assert(second.valueArray().isNullAt(0))

    val ctx = new CodegenContext
    map.genCode(ctx)
    assert(!ctx.references.exists(_.isInstanceOf[ArrayBasedMapBuilder]))
    assert(ctx.references.exists(_.isInstanceOf[GenericArrayData]))
    checkEvaluation(MapKeys(map), Seq("b", "a"), InternalRow(1))
    checkEvaluation(map, create_map("b" -> null, "a" -> 2), InternalRow(null))
  }

  test("SPARK-63148: CreateMap preserves primitive key arrays in generated code") {
    val pairs = Seq(
      (Literal(true), Literal(false)),
      (Literal(1.toByte), Literal(2.toByte)),
      (Literal(1.toShort), Literal(2.toShort)),
      (Literal(1), Literal(2)),
      (Literal(1L), Literal(2L)),
      (Literal(1.5f), Literal(2.5f)),
      (Literal(1.5d), Literal(2.5d)))
    withSQLConf(SQLConf.DISABLE_MAP_KEY_NORMALIZATION.key -> "true") {
      for ((left, right) <- pairs) {
        val map = CreateMap(Seq(left, BoundReference(0, IntegerType, false), right, Literal(3)))
        val ctx = new CodegenContext
        map.genCode(ctx)
        val keys = ctx.references.collectFirst { case a: UnsafeArrayData => a }.get
        assert(keys.toObjectArray(left.dataType).toSeq == Seq(left.value, right.value))
        val input = InternalRow(2)
        val interpreted = map.eval(input).asInstanceOf[MapData].keyArray()
        assert(interpreted.isInstanceOf[GenericArrayData])
        assert(interpreted eq map.eval(InternalRow(4)).asInstanceOf[MapData].keyArray())
        checkEvaluation(GetMapValue(map, left), 2, input)
        checkEvaluation(GetMapValue(map, right), 3, input)
      }
    }
  }

  test("SPARK-63148: CreateMap reuses literal keys only for hash-based equality") {
    val ci = StringType("UTF8_LCASE")
    val value = BoundReference(0, IntegerType, nullable = false)
    val hashKeys = Seq(
      (Literal(1), Literal(2)),
      (Literal(true), Literal(false)),
      (Literal(new CalendarInterval(1, 0, 0L)), Literal(new CalendarInterval(2, 0, 0L))))
    val orderedKeys = Seq(
      (Literal.create("A", ci), Literal.create("b", ci)),
      (Literal(Array[Byte](1)), Literal(Array[Byte](2))),
      (Literal.create(Seq(1), ArrayType(IntegerType)),
        Literal.create(Seq(2), ArrayType(IntegerType))))
    for ((pairs, needsBuilder) <- Seq(hashKeys -> false, orderedKeys -> true);
        (left, right) <- pairs) {
      val map = CreateMap(Seq(left, value, right, Literal(3)))
      val ctx = new CodegenContext
      map.genCode(ctx)
      assert(ctx.references.exists(_.isInstanceOf[ArrayBasedMapBuilder]) == needsBuilder)
      checkEvaluation(MapValues(map), Seq(2, 3), InternalRow(2))
      checkEvaluation(MapKeys(map), new GenericArrayData(Array(left.value, right.value)),
        InternalRow(2))
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      val map = CreateMap(Seq(Literal(Array[Byte](1)), Literal(1),
        Literal(Array[Byte](1)), value))
      checkEvaluation(MapValues(map), Seq(2), InternalRow(2))
    }
  }

  private def checkZeroKey(
      keys: ArrayData,
      index: Int,
      keyType: DataType,
      negative: Boolean): Unit = {
    if (keyType == FloatType) {
      val expected = if (negative) { Int.MinValue } else { 0 }
      assert(java.lang.Float.floatToRawIntBits(keys.getFloat(index)) == expected)
    } else {
      val expected = if (negative) { Long.MinValue } else { 0L }
      assert(java.lang.Double.doubleToRawLongBits(keys.getDouble(index)) == expected)
    }
  }

  test("SPARK-63148: CreateMap reuses floating-point keys only with normalization disabled") {
    for (disabled <- Seq(false, true)) {
      withSQLConf(
          SQLConf.DISABLE_MAP_KEY_NORMALIZATION.key -> disabled.toString,
          SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY") {
        for (key <- Seq(Literal(-0.0f), Literal(-0.0d))) {
          val map = CreateMap(Seq(key, BoundReference(0, IntegerType, nullable = false)))
          val ctx = new CodegenContext
          map.genCode(ctx)
          assert(ctx.references.exists(_.isInstanceOf[ArrayBasedMapBuilder]) == !disabled)
          val first = map.eval(InternalRow(1)).asInstanceOf[MapData]
          val second = map.eval(InternalRow(2)).asInstanceOf[MapData]
          assert((first.keyArray() eq second.keyArray()) == disabled)
          checkZeroKey(first.keyArray(), 0, key.dataType, negative = disabled)
          if (disabled) {
            val keys = evaluateWithMutableProjection(MapKeys(map), InternalRow(2))
            checkZeroKey(keys.asInstanceOf[ArrayData], 0, key.dataType, negative = true)
          }
          checkEvaluation(MapValues(map), Seq(2), InternalRow(2))
        }
      }
    }
  }

  test("SPARK-63148: CreateMap respects normalization and deduplication for signed zero keys") {
    val input = InternalRow(2)
    for ((negative, positive) <- Seq(
        (Literal(-0.0f), Literal(0.0f)), (Literal(-0.0d), Literal(0.0d)))) {
      def map: CreateMap = CreateMap(Seq(negative, Literal(1), positive,
        BoundReference(0, IntegerType, nullable = false)))

      withSQLConf(
          SQLConf.DISABLE_MAP_KEY_NORMALIZATION.key -> "false",
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
        checkErrorInExpression[SparkRuntimeException](
          map, input, "DUPLICATED_MAP_KEY",
          Map("key" -> "0.0", "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\""))
      }
      withSQLConf(
          SQLConf.DISABLE_MAP_KEY_NORMALIZATION.key -> "false",
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
        checkEvaluation(MapValues(map), Seq(2), input)
      }
      withSQLConf(
          SQLConf.DISABLE_MAP_KEY_NORMALIZATION.key -> "true",
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION",
          SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY") {
        checkEvaluation(MapValues(map), Seq(1, 2), input)
        val interpreted = evaluateWithoutCodegen(MapKeys(map), input)
        val generated = evaluateWithMutableProjection(MapKeys(map), input)
        for (result <- Seq(interpreted, generated)) {
          val keys = result.asInstanceOf[ArrayData]
          assert(keys.numElements() == 2)
          checkZeroKey(keys, 0, negative.dataType, negative = true)
          checkZeroKey(keys, 1, negative.dataType, negative = false)
        }
      }
    }
  }

  test("SPARK-63148: CreateMap evaluates nondeterministic keys for every row") {
    def map: CreateMap = CreateMap(Seq(MonotonicallyIncreasingID(), Literal(1)))
    val ctx = new CodegenContext
    map.genCode(ctx)
    assert(ctx.references.exists(_.isInstanceOf[ArrayBasedMapBuilder]))
    for (mode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")) {
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
        val projection = MutableProjection.create(Seq(map))
        projection.initialize(0)
        for (i <- 0L to 1L) {
          val result = projection(EmptyRow).getMap(0)
          assert(result.keyArray().getLong(0) == i)
          assert(result.valueArray().getInt(0) == 1)
        }
      }
    }
  }

  test("SPARK-63148: CreateMap evaluates lambda variable keys for every element") {
    val x = NamedLambdaVariable("x", IntegerType, nullable = false)
    val lambda = LambdaFunction(CreateMap(Seq(x, Literal(1))), Seq(x))
    val transform = ArrayTransform(CreateArray(Seq(Literal(1), Literal(2))), lambda)
    checkEvaluation(transform, Seq(Map(1 -> 1), Map(2 -> 1)))
  }

  test("SPARK-63148: CreateMap defers literal key ordering errors until the map is evaluated") {
    val key = Literal.create(Seq(new CalendarInterval(12, 0, 0L)),
      ArrayType(CalendarIntervalType, containsNull = false))
    val id = BoundReference(0, LongType, nullable = false)
    val size = Size(CreateMap(Seq(key, id)), legacySizeOfNull = false)
    val expr = If(LessThan(id, Literal(0L)), size, Literal(0))
    checkEvaluation(expr, 0, InternalRow(0L))
    checkErrorInExpression[SparkIllegalArgumentException](
      expr, InternalRow(-1L), "DATATYPE_CANNOT_ORDER",
      Map("dataType" -> "PhysicalCalendarIntervalType"))
  }

  test("SPARK-63148: CreateMap preserves duplicate key handling for literal and dynamic keys") {
    val value = BoundReference(0, IntegerType, nullable = false)
    def duplicate: CreateMap = CreateMap(Seq(Literal("a"), Literal(1), Literal("a"), value))
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      checkErrorInExpression[SparkRuntimeException](
        duplicate, InternalRow(2), "DUPLICATED_MAP_KEY",
        Map("key" -> "a", "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\""))
      checkEvaluation(If(GreaterThan(value, Literal(0)), duplicate,
        CreateMap(Seq(Literal("a"), value))), create_map("a" -> 0), InternalRow(0))
    }
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      checkEvaluation(duplicate, create_map("a" -> 2), InternalRow(2))
      val key = BoundReference(1, StringType, nullable = false)
      checkEvaluation(CreateMap(Seq(Literal("a"), Literal(1), key, value)),
        create_map("a" -> 2), InternalRow(2, UTF8String.fromString("a")))
      val ci = StringType("UTF8_LCASE")
      checkEvaluation(CreateMap(Seq(Literal.create("A", ci), Literal(1),
        Literal.create("a", ci), value)), create_map("A" -> 2), InternalRow(2))
    }
  }

  test("CreateMap") {
    def interlace(keys: Seq[Literal], values: Seq[Literal]): Seq[Literal] = {
      keys.zip(values).flatMap { case (k, v) => Seq(k, v) }
    }

    val intSeq = Seq(5, 10, 15, 20, 25)
    val longSeq = intSeq.map(_.toLong)
    val strSeq = intSeq.map(_.toString)

    checkEvaluation(CreateMap(Nil), Map.empty)
    checkEvaluation(
      CreateMap(interlace(intSeq.map(Literal(_)), longSeq.map(Literal(_)))),
      create_map(intSeq, longSeq))
    checkEvaluation(
      CreateMap(interlace(strSeq.map(Literal(_)), longSeq.map(Literal(_)))),
      create_map(strSeq, longSeq))
    checkEvaluation(
      CreateMap(interlace(longSeq.map(Literal(_)), strSeq.map(Literal(_)))),
      create_map(longSeq, strSeq))

    val strWithNull = strSeq.drop(1).map(Literal(_)) :+ Literal.create(null, StringType)
    checkEvaluation(
      CreateMap(interlace(intSeq.map(Literal(_)), strWithNull)),
      create_map(intSeq, strWithNull.map(_.value)))

    // Map key can't be null
    checkErrorInExpression[SparkRuntimeException](
      CreateMap(interlace(strWithNull, intSeq.map(Literal(_)))),
      "NULL_MAP_KEY")

    checkErrorInExpression[SparkRuntimeException](
      CreateMap(Seq(Literal(1), Literal(2), Literal(1), Literal(3))),
      condition = "DUPLICATED_MAP_KEY",
      parameters = Map(
        "key" -> "1",
        "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\"")
    )
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      // Duplicated map keys will be removed w.r.t. the last wins policy.
      checkEvaluation(
        CreateMap(Seq(Literal(1), Literal(2), Literal(1), Literal(3))),
        create_map(1 -> 3))
    }

    // ArrayType map key and value
    val map = CreateMap(Seq(
      Literal.create(intSeq, ArrayType(IntegerType, containsNull = false)),
      Literal.create(strSeq, ArrayType(StringType, containsNull = false)),
      Literal.create(intSeq :+ null, ArrayType(IntegerType, containsNull = true)),
      Literal.create(strSeq :+ null, ArrayType(StringType, containsNull = true))))
    assert(map.dataType ===
      MapType(
        ArrayType(IntegerType, containsNull = true),
        ArrayType(StringType, containsNull = true),
        valueContainsNull = false))
    checkEvaluation(map, create_map(intSeq -> strSeq, (intSeq :+ null) -> (strSeq :+ null)))

    // map key can't be map
    val map2 = CreateMap(Seq(
      Literal.create(create_map(1 -> 1), MapType(IntegerType, IntegerType)),
      Literal(1)
    ))
    map2.checkInputDataTypes() match {
      case TypeCheckResult.TypeCheckSuccess => fail("should not allow map as map key")
      case TypeCheckResult.DataTypeMismatch(errorSubClass, messageParameters) =>
        assert(errorSubClass == "INVALID_MAP_KEY_TYPE")
        assert(messageParameters === Map("keyType" -> "\"MAP<INT, INT>\""))
    }

    // expects a positive even number of arguments
    val map3 = CreateMap(Seq(Literal(1), Literal(2), Literal(3)))
    checkError(
      exception = intercept[AnalysisException] {
        map3.checkInputDataTypes()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`map`",
        "expectedNum" -> "2n (n > 0)",
        "actualNum" -> "3",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    // The given keys of function map should all be the same type
    val map4 = CreateMap(Seq(Literal(1), Literal(2), Literal('a'), Literal(3)))
    assert(map4.checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "CREATE_MAP_KEY_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> "`map`",
          "dataType" -> "[\"INT\", \"STRING\"]")
      )
    )

    // The given values of function map should all be the same type
    val map5 = CreateMap(Seq(Literal(1), Literal(2), Literal(3), Literal('a')))
    assert(map5.checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "CREATE_MAP_VALUE_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> "`map`",
          "dataType" -> "[\"INT\", \"STRING\"]")
      )
    )
  }

  // map key can't be variant
  val map6 = CreateMap(Seq(
    Literal.create(new VariantVal(Array[Byte](), Array[Byte]())),
    Literal.create(1)
  ))
  map6.checkInputDataTypes() match {
    case TypeCheckResult.TypeCheckSuccess => fail("should not allow variant as a part of map key")
    case TypeCheckResult.DataTypeMismatch(errorSubClass, messageParameters) =>
      assert(errorSubClass == "INVALID_MAP_KEY_TYPE")
      assert(messageParameters === Map("keyType" -> "\"VARIANT\""))
  }

  // map key can't contain variant
  val map7 = CreateMap(
    Seq(
      CreateStruct(
        Seq(Literal.create(1), Literal.create(new VariantVal(Array[Byte](), Array[Byte]())))
      ),
      Literal.create(1)
    )
  )
  map7.checkInputDataTypes() match {
    case TypeCheckResult.TypeCheckSuccess => fail("should not allow variant as a part of map key")
    case TypeCheckResult.DataTypeMismatch(errorSubClass, messageParameters) =>
      assert(errorSubClass == "INVALID_MAP_KEY_TYPE")
      assert(
        messageParameters === Map(
          "keyType" -> "\"STRUCT<col1: INT NOT NULL, col2: VARIANT NOT NULL>\""
        )
      )
  }

  test("MapFromArrays") {
    val intSeq = Seq(5, 10, 15, 20, 25)
    val longSeq = intSeq.map(_.toLong)
    val strSeq = intSeq.map(_.toString)
    val integerSeq = Seq[java.lang.Integer](5, 10, 15, 20, 25)
    val intWithNullSeq = Seq[java.lang.Integer](5, 10, null, 20, 25)
    val longWithNullSeq = intSeq.map(java.lang.Long.valueOf(_))

    val intArray = Literal.create(intSeq, ArrayType(IntegerType, false))
    val longArray = Literal.create(longSeq, ArrayType(LongType, false))
    val strArray = Literal.create(strSeq, ArrayType(StringType, false))

    val integerArray = Literal.create(integerSeq, ArrayType(IntegerType, true))
    val intWithNullArray = Literal.create(intWithNullSeq, ArrayType(IntegerType, true))
    val longWithNullArray = Literal.create(longWithNullSeq, ArrayType(LongType, true))

    val nullArray = Literal.create(null, ArrayType(StringType, false))

    checkEvaluation(MapFromArrays(intArray, longArray), create_map(intSeq, longSeq))
    checkEvaluation(MapFromArrays(intArray, strArray), create_map(intSeq, strSeq))
    checkEvaluation(MapFromArrays(integerArray, strArray), create_map(integerSeq, strSeq))

    checkEvaluation(
      MapFromArrays(strArray, intWithNullArray), create_map(strSeq, intWithNullSeq))
    checkEvaluation(
      MapFromArrays(strArray, longWithNullArray), create_map(strSeq, longWithNullSeq))
    checkEvaluation(
      MapFromArrays(strArray, longWithNullArray), create_map(strSeq, longWithNullSeq))
    checkEvaluation(MapFromArrays(nullArray, nullArray), null)

    // Map key can't be null
    checkErrorInExpression[SparkRuntimeException](
      MapFromArrays(intWithNullArray, strArray),
      "NULL_MAP_KEY")

    checkErrorInExpression[SparkRuntimeException](
      MapFromArrays(
        Literal.create(Seq(1, 1), ArrayType(IntegerType)),
        Literal.create(Seq(2, 3), ArrayType(IntegerType))),
      condition = "DUPLICATED_MAP_KEY",
      parameters = Map(
        "key" -> "1",
        "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\"")
    )
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      // Duplicated map keys will be removed w.r.t. the last wins policy.
      checkEvaluation(
        MapFromArrays(
          Literal.create(Seq(1, 1), ArrayType(IntegerType)),
          Literal.create(Seq(2, 3), ArrayType(IntegerType))),
        create_map(1 -> 3))
    }

    // map key can't be map
    val arrayOfMap = Seq(create_map(1 -> "a", 2 -> "b"))
    val map = MapFromArrays(
      Literal.create(arrayOfMap, ArrayType(MapType(IntegerType, StringType))),
      Literal.create(Seq(1), ArrayType(IntegerType)))
    map.checkInputDataTypes() match {
      case TypeCheckResult.TypeCheckSuccess => fail("should not allow map as map key")
      case TypeCheckResult.DataTypeMismatch(errorSubClass, messageParameters) =>
        assert(errorSubClass == "INVALID_MAP_KEY_TYPE")
        assert(messageParameters === Map("keyType" -> "\"MAP<INT, STRING>\""))
    }
  }

  test("CreateStruct") {
    val row = create_row(1, 2, 3)
    val c1 = $"a".int.at(0)
    val c3 = $"c".int.at(2)
    checkEvaluation(CreateStruct(Seq(c1, c3)), create_row(1, 3), row)
    checkEvaluation(CreateStruct(Literal.create(null, LongType) :: Nil), create_row(null))
  }

  test("CreateNamedStruct") {
    val row = create_row(1, 2, 3)
    val c1 = $"a".int.at(0)
    val c3 = $"c".int.at(2)
    checkEvaluation(CreateNamedStruct(Seq("a", c1, "b", c3)), create_row(1, 3), row)
    checkEvaluation(CreateNamedStruct(Seq("a", c1, "b", "y")),
      create_row(1, UTF8String.fromString("y")), row)
    checkEvaluation(CreateNamedStruct(Seq("a", "x", "b", 2.0)),
      create_row(UTF8String.fromString("x"), 2.0))
    checkEvaluation(CreateNamedStruct(Seq("a", Literal.create(null, IntegerType))),
      create_row(null))

    // expects a positive even number of arguments
    val namedStruct1 = CreateNamedStruct(Seq(Literal(1), Literal(2), Literal(3)))
    checkError(
      exception = intercept[AnalysisException] {
        namedStruct1.checkInputDataTypes()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`named_struct`",
        "expectedNum" -> "2n (n > 0)",
        "actualNum" -> "3",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )
  }

  test("SPARK-62184: OBJECT types that differ only in the metadata of their values match") {
    val metadata = new MetadataBuilder().putString("comment", "c").build()
    def objects(value: Expression): Seq[Expression] = Seq(
      CreateSqlObject(Seq(Literal("a"), value)),
      CreateSqlObject(Seq(Literal("o"), CreateSqlObject(Seq(Literal("a"), value)))),
      CreateSqlObject(Seq(Literal("s"), CreateNamedStruct(Seq(Literal("a"), value)))),
      CreateSqlObject(Seq(Literal("l"),
        CreateArray(Seq(CreateNamedStruct(Seq(Literal("a"), value)))))))
    val withMetadata = objects(AttributeReference("v", IntegerType, nullable = true, metadata)())
    val without = objects(AttributeReference("v", IntegerType)())
    // An attribute keeps the metadata of its value, as a field of a STRUCT does.
    assert(withMetadata.head.dataType ==
      SqlObjectType(Array(StructField("a", IntegerType, nullable = true, metadata))))
    withMetadata.zip(without).foreach { case (l, r) =>
      assert(l.dataType != r.dataType)
      Seq(l -> r, r -> l).foreach { case (first, second) =>
        val conditional = If(Literal(true), first, second)
        assert(conditional.checkInputDataTypes().isSuccess)
        assert(conditional.dataType == r.dataType)
        val array = CreateArray(Seq(first, second))
        assert(array.checkInputDataTypes().isSuccess)
        assert(array.dataType == ArrayType(r.dataType, containsNull = false))
      }
    }
  }

  test("SPARK-62157: OBJECT construction uses struct layout and preserves field types") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val row = create_row(12, null)
      val value = BoundReference(0, IntegerType, nullable = false)
      val nullableValue = BoundReference(1, StringType, nullable = true)
      val obj = CreateSqlObject(Seq(Literal("Count"), value, Literal("label"), nullableValue))
      assert(obj.dataType.fields.toSeq == Seq(
        StructField("Count", IntegerType, nullable = false),
        StructField("label", StringType, nullable = true)))
      assert(!obj.nullable)
      assert(GenerateUnsafeProjection.canSupport(obj.dataType))
      checkEvaluation(obj, create_row(12, null), row)
      val nested = CreateSqlObject(Seq(
        Literal("o"), CreateSqlObject(Seq(Literal("x"), value)),
        Literal("a"), CreateArray(Seq(value, Literal(3))),
        Literal("s"), CreateNamedStruct(Seq(Literal("x"), value))))
      assert(GenerateUnsafeProjection.canSupport(nested.dataType))
      checkEvaluation(nested, create_row(create_row(12), Seq(12, 3), create_row(12)), row)
      checkEvaluation(CreateSqlObject(Nil), create_row())

      checkError(
        exception = intercept[AnalysisException] {
          CreateSqlObject(Seq(Literal("a"))).checkInputDataTypes()
        },
        condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
        sqlState = "42605",
        parameters = Map(
          "functionName" -> "`object`",
          "expectedNum" -> "2n (n >= 0)",
          "actualNum" -> "1",
          "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot))
      assert(CreateSqlObject(Seq(Literal(1), Literal(2))).checkInputDataTypes().isFailure)
      assert(CreateSqlObject(Seq(Literal.create(null, StringType), Literal(2)))
        .checkInputDataTypes().isFailure)
      val mixedCase = Seq(Literal("A"), Literal(1), Literal("a"), Literal(2))
      Seq(
        CreateSqlObject(mixedCase) -> "OBJECT_DUPLICATE_ATTRIBUTE",
        CreateSqlObject(Seq(Literal("a"), Literal(1), Literal("a"), Literal(2)),
          caseSensitive = true) -> "OBJECT_DUPLICATE_ATTRIBUTE",
        CreateSqlObject(Seq(Literal(""), Literal(1))) -> "OBJECT_EMPTY_ATTRIBUTE_NAME"
      ).foreach { case (expr, condition) =>
        assert(intercept[AnalysisException](expr.checkInputDataTypes()).getCondition == condition)
        expr.dataType // Does not throw.
      }
      // Copies keep the case sensitivity that the expression was built with.
      val caseSensitive = CreateSqlObject(mixedCase, caseSensitive = true)
      val copied = caseSensitive.withNewChildren(
        Seq(Literal("A"), Literal(3), Literal("a"), Literal(4)))
      assert(copied.resolved)
      assert(copied.toString == "object(A, 3, a, 4)")
      val args = Seq(Literal("a"), Literal(1))
      assert(CreateSqlObject(args, caseSensitive = true)
        .semanticEquals(CreateSqlObject(args, caseSensitive = false)))
      val displayed = CreateSqlObject(Seq(Literal("a"), Literal(1), Literal("b"),
        Literal.create(null, IntegerType), Literal("o"), CreateSqlObject(args)))
      checkEvaluation(Cast(displayed, StringType), "{1, null, {1}}")
      checkEvaluation(ToPrettyString(displayed), "{1, NULL, {1}}")
      checkEvaluation(Cast(CreateSqlObject(Nil), StringType), "{}")
      // The SQL text of a folded constructor builds the same value again.
      val folded = Literal.create(InternalRow(1, UTF8String.fromString("x")), SqlObjectType(Array(
        StructField("it's", IntegerType), StructField("b", StringType))))
      assert(folded.sql == "OBJECT('it\\'s', 1, 'b', 'x')")
    }
  }

  test("SPARK-62160: OBJECT equality compares matching attributes positionally") {
    def objectType(fields: StructField*): SqlObjectType = SqlObjectType(fields.toArray)
    val objectInt = objectType(StructField("a", IntegerType, nullable = false))
    val objectNullable = objectType(StructField("a", IntegerType, nullable = true))
    val objectRenamed = objectType(StructField("b", IntegerType, nullable = false))
    val objectTwo = objectType(
      StructField("a", IntegerType, nullable = false),
      StructField("b", StringType, nullable = true))
    val objectReordered = objectType(
      StructField("b", StringType, nullable = true),
      StructField("a", IntegerType, nullable = false))
    val nested = objectType(StructField("o", objectInt, nullable = true))
    val empty = objectType()
    def lit(dt: SqlObjectType, value: Any): Literal = Literal.create(value, dt)

    // Interpreted and codegen evaluation of matching OBJECT values with SQL null semantics.
    checkEvaluation(EqualTo(lit(objectInt, Row(1)), lit(objectInt, Row(1))), true)
    checkEvaluation(EqualTo(lit(objectInt, Row(1)), lit(objectInt, Row(2))), false)
    checkEvaluation(EqualTo(lit(objectInt, Row(1)), lit(objectInt, null)), null)
    checkEvaluation(EqualNullSafe(lit(objectInt, Row(1)), lit(objectInt, null)), false)
    checkEvaluation(EqualNullSafe(lit(objectInt, null), lit(objectInt, null)), true)
    // IS DISTINCT FROM / IS NOT DISTINCT FROM are Not(EqualNullSafe) and EqualNullSafe.
    checkEvaluation(Not(EqualNullSafe(lit(objectInt, Row(1)), lit(objectInt, null))), true)
    checkEvaluation(Not(EqualNullSafe(lit(objectInt, Row(1)), lit(objectInt, Row(1)))), false)

    // NULL attributes compare like STRUCT fields: equal nulls, distinct from non-null values.
    checkEvaluation(EqualTo(lit(objectNullable, Row(null)), lit(objectNullable, Row(null))), true)
    checkEvaluation(EqualNullSafe(
      lit(objectNullable, Row(null)), lit(objectNullable, Row(null))), true)
    checkEvaluation(Not(EqualNullSafe(
      lit(objectNullable, Row(null)), lit(objectNullable, Row(1)))), true)

    // Empty OBJECT values compare.
    checkEvaluation(EqualTo(lit(empty, Row()), lit(empty, Row())), true)

    // Nested OBJECT values compare recursively.
    checkEvaluation(EqualTo(lit(nested, Row(Row(1))), lit(nested, Row(Row(1)))), true)
    checkEvaluation(EqualTo(lit(nested, Row(Row(1))), lit(nested, Row(Row(2)))), false)
    checkEvaluation(EqualTo(lit(nested, Row(null)), lit(nested, Row(Row(1)))), false)

    // A name or attribute-order mismatch fails the type check.
    assert(EqualTo(lit(objectInt, Row(1)), lit(objectRenamed, Row(1)))
      .checkInputDataTypes().isFailure)
    assert(EqualTo(lit(objectTwo, Row(1, null)), lit(objectReordered, Row(null, 1)))
      .checkInputDataTypes().isFailure)

    // A non-orderable attribute rejects equality, exactly like STRUCT fields.
    val objectMap =
      objectType(StructField("m", MapType(StringType, StringType), nullable = true))
    assert(EqualTo(lit(objectMap, Row(null)), lit(objectMap, Row(null)))
      .checkInputDataTypes().asInstanceOf[DataTypeMismatch].errorSubClass ==
      "INVALID_ORDERING_TYPE")

    // Without a tag, a cast between OBJECT types keeps the attribute names, so OBJECT<a INT> does
    // not cast to OBJECT<b INT>.
    assert(Cast(lit(objectInt, Row(1)), objectRenamed).checkInputDataTypes().isFailure)

    // Regression: STRUCT equality stays positional and name-insensitive.
    val structX = new StructType().add("x", IntegerType, nullable = false)
    val structY = new StructType().add("y", IntegerType, nullable = false)
    checkEvaluation(EqualTo(Literal.create(Row(1), structX), Literal.create(Row(1), structY)), true)
  }

  test("SPARK-62161: OBJECT ordering compares the attributes in order") {
    def objectType(fields: (String, DataType)*): SqlObjectType =
      SqlObjectType(fields.map { case (name, dt) => StructField(name, dt) }.toArray)
    def check(dt: DataType, left: Any, right: Any, expected: Int): Unit = {
      val (l, r) = (Literal.create(left, dt), Literal.create(right, dt))
      Seq((l, r, expected), (r, l, -expected)).foreach { case (a, b, result) =>
        checkEvaluation(LessThan(a, b), result < 0)
        checkEvaluation(LessThanOrEqual(a, b), result <= 0)
        checkEvaluation(GreaterThan(a, b), result > 0)
        checkEvaluation(GreaterThanOrEqual(a, b), result >= 0)
      }
    }
    val ab = objectType("a" -> IntegerType, "b" -> StringType)
    check(ab, Row(1, "x"), Row(1, "x"), 0)
    check(ab, Row(1, "z"), Row(2, "a"), -1)
    check(ab, Row(1, "x"), Row(1, "y"), -1)
    // A NULL attribute is less than any value, and equal to another NULL.
    check(ab, Row(null, "z"), Row(1, "a"), -1)
    check(ab, Row(1, null), Row(1, "a"), -1)
    check(ab, Row(null, null), Row(null, null), 0)
    check(objectType(), Row(), Row(), 0)
    check(objectType("o" -> ab, "i" -> IntegerType), Row(Row(1, "y"), 0), Row(Row(1, "x"), 9), 1)
    check(objectType("o" -> ab), Row(null), Row(Row(null, null)), -1)
    check(ArrayType(ab), Seq(Row(1, "x")), Seq(Row(1, "x"), null), -1)
    check(new StructType().add("o", ab), Row(Row(1, "x")), Row(Row(1, "y")), -1)
    val double = objectType("d" -> DoubleType)
    check(double, Row(0.0d), Row(-0.0d), 0)
    check(double, Row(Double.PositiveInfinity), Row(Double.NaN), -1)
    check(objectType("s" -> StringType("UTF8_LCASE")), Row("A"), Row("a"), 0)
    checkEvaluation(LessThan(Literal.create(Row(1, "x"), ab), Literal.create(null, ab)), null)

    // The operands have the same rules as in equality, also when an OBJECT is nested.
    val a = objectType("a" -> IntegerType)
    val aNotNull = SqlObjectType(Array(StructField("a", IntegerType, nullable = false)))
    val b = objectType("b" -> IntegerType)
    Seq[DataType => DataType](identity, ArrayType(_), new StructType().add("o", _)).foreach { f =>
      def comparisons(left: DataType, right: DataType): Seq[BinaryComparison] = {
        val (l, r) = (Literal.create(null, f(left)), Literal.create(null, f(right)))
        Seq(EqualTo(l, r), EqualNullSafe(l, r), LessThan(l, r), LessThanOrEqual(l, r),
          GreaterThan(l, r), GreaterThanOrEqual(l, r))
      }
      comparisons(a, aNotNull).foreach(c => assert(c.checkInputDataTypes().isSuccess, c))
      comparisons(a, b).foreach(c => assert(c.checkInputDataTypes().isFailure, c))
      Seq(MapType(StringType, StringType), VariantType).foreach { dt =>
        val notOrderable = objectType("a" -> dt)
        comparisons(notOrderable, notOrderable).foreach { c =>
          assert(c.checkInputDataTypes().asInstanceOf[DataTypeMismatch].errorSubClass ==
            "INVALID_ORDERING_TYPE", c)
        }
      }
    }
  }

  test("SPARK-62160: tagged nested OBJECT cast runs in interpreted and codegen paths") {
    val fromInner = SqlObjectType(Array(StructField("x", IntegerType, nullable = false)))
    val toInner = SqlObjectType(Array(StructField("x", LongType, nullable = false)))
    val from = SqlObjectType(Array(StructField("n", fromInner, nullable = false)))
    val to = SqlObjectType(Array(StructField("n", toInner, nullable = false)))
    val input = BoundReference(0, from, nullable = false)
    assert(Cast(input, to).checkInputDataTypes().isFailure)
    val cast = Cast(input, to)
    cast.setTagValue(Cast.OBJECT_COMPARISON, ())
    assert(cast.checkInputDataTypes().isSuccess)
    checkEvaluation(cast, Row(Row(1L)), InternalRow(InternalRow(InternalRow(1))))
  }

  test("SPARK-62160: an OBJECT cast that changes no value returns its input") {
    def objectOf(fields: StructField*): SqlObjectType = SqlObjectType(fields.toArray)
    def tagged(from: DataType, to: DataType): Cast = {
      val cast = Cast(BoundReference(0, from, nullable = true), to)
      cast.setTagValue(Cast.OBJECT_COMPARISON, ())
      assert(cast.checkInputDataTypes().isSuccess)
      cast
    }
    val upper = objectOf(StructField("A", IntegerType, nullable = false))
    val lower = objectOf(StructField("a", IntegerType, nullable = false))
    val nullable = objectOf(StructField("a", IntegerType))
    Seq(
      upper -> lower,
      lower -> nullable,
      objectOf(StructField("n", upper)) -> objectOf(StructField("N", nullable))
    ).foreach { case (from, to) =>
      val cast = tagged(from, to)
      val value = InternalRow(1)
      assert(cast.eval(InternalRow(value)).asInstanceOf[AnyRef] eq value, s"$from to $to")
      assert(cast.generatesChildCode, s"$from to $to")
    }

    // Only the attribute that changes its type is converted.
    val cast = tagged(
      objectOf(StructField("n", upper), StructField("w", IntegerType)),
      objectOf(StructField("n", lower), StructField("w", LongType)))
    assert(!cast.generatesChildCode)
    checkEvaluation(cast, Row(Row(1), 2L), InternalRow(InternalRow(InternalRow(1), 2)))
    checkEvaluation(cast, Row(null, null), InternalRow(InternalRow(null, null)))
    checkEvaluation(cast, null, InternalRow(null))
  }

  test("SPARK-62160: OBJECT casts report time zone dependence") {
    val from = SqlObjectType(Array(StructField("d", DateType)))
    val to = SqlObjectType(Array(StructField("d", TimestampType)))
    assert(Cast.needsTimeZone(from, to))
    assert(!Cast.needsTimeZone(from, from))
    val child = Literal.create(null, from)
    val utc = Cast(child, to, Some("UTC"))
    val pacific = Cast(child, to, Some("America/Los_Angeles"))
    utc.setTagValue(Cast.OBJECT_COMPARISON, ())
    pacific.setTagValue(Cast.OBJECT_COMPARISON, ())
    assert(!utc.contextIndependentFoldable)
    assert(utc.canonicalized != pacific.canonicalized)
  }

  test("SPARK-57736: CreateNamedStruct.dataType is null-safe when a field name is null") {
    // Accessing `dataType` must not throw an NPE even though a null field name is invalid input.
    val struct = CreateNamedStruct(Seq(Literal.create(null, StringType), Literal(1)))
    val dt = struct.dataType
    assert(dt.length == 1)
    assert(dt.head.name == null)
    // The null field name is still reported as invalid by input type checking.
    assert(struct.checkInputDataTypes().isFailure)
    val result = struct.checkInputDataTypes().asInstanceOf[DataTypeMismatch]
    assert(result.errorSubClass == "UNEXPECTED_NULL")

    // A null field name mixed with valid named fields is null-safe and still flagged.
    val mixed = CreateNamedStruct(Seq(
      Literal("a"), Literal(1),
      Literal.create(null, StringType), Literal(2)))
    val mixedDt = mixed.dataType
    assert(mixedDt.length == 2)
    assert(mixedDt.head.name == "a")
    assert(mixedDt(1).name == null)
    assert(mixed.checkInputDataTypes().asInstanceOf[DataTypeMismatch].errorSubClass ==
      "UNEXPECTED_NULL")
  }

  test("test dsl for complex type") {
    def quickResolve(u: UnresolvedExtractValue): Expression = {
      ExtractValue(u.child, u.extraction, _ == _)
    }

    checkEvaluation(quickResolve(Symbol("c")
      .map(MapType(StringType, StringType)).at(0).getItem("a")),
      "b", create_row(Map("a" -> "b")))
    checkEvaluation(quickResolve($"c".array(StringType).at(0).getItem(1)),
      "b", create_row(Seq("a", "b")))
    checkEvaluation(quickResolve($"c".struct($"a".int).at(0).getField("a")),
      1, create_row(create_row(1)))
  }

  test("ensure to preserve metadata") {
    val metadata = new MetadataBuilder()
      .putString("key", "value")
      .build()

    def checkMetadata(expr: Expression): Unit = {
      assert(expr.dataType.asInstanceOf[StructType]("a").metadata === metadata)
      assert(expr.dataType.asInstanceOf[StructType]("b").metadata === Metadata.empty)
    }

    val a = AttributeReference("a", IntegerType, metadata = metadata)()
    val b = AttributeReference("b", IntegerType)()
    checkMetadata(CreateStruct(Seq(a, b)))
    checkMetadata(CreateNamedStruct(Seq("a", a, "b", b)))
  }

  test("SPARK-61579: a field known not to be NULL keeps the metadata of the field it reads") {
    val metadata = new MetadataBuilder().putString("comment", "zip").build()
    val s = AttributeReference("s", new StructType().add("z", StringType, false, metadata))()
    val struct = CreateNamedStruct(Seq(Literal("z"), KnownNotNull(GetStructField(s, 0))))
    assert(struct.dataType === new StructType().add("z", StringType, false, metadata))
  }

  test("StringToMap") {
    val expectedDataType = MapType(StringType, StringType, valueContainsNull = true)
    assert(new StringToMap("").dataType === expectedDataType)

    val s0 = Literal("a:1,b:2,c:3")
    val m0 = Map("a" -> "1", "b" -> "2", "c" -> "3")
    checkEvaluation(new StringToMap(s0), m0)

    val s1 = Literal("a: ,b:2")
    val m1 = Map("a" -> " ", "b" -> "2")
    checkEvaluation(new StringToMap(s1), m1)

    val s2 = Literal("a=1,b=2,c=3")
    val m2 = Map("a" -> "1", "b" -> "2", "c" -> "3")
    checkEvaluation(StringToMap(s2, Literal(","), Literal("=")), m2)

    val s3 = Literal("")
    val m3 = Map[String, String]("" -> null)
    checkEvaluation(StringToMap(s3, Literal(","), Literal("=")), m3)

    val s4 = Literal("a:1_b:2_c:3")
    val m4 = Map("a" -> "1", "b" -> "2", "c" -> "3")
    checkEvaluation(new StringToMap(s4, Literal("_")), m4)

    val s5 = Literal("a")
    val m5 = Map("a" -> null)
    checkEvaluation(new StringToMap(s5), m5)

    val s6 = Literal("a=1&b=2&c=3")
    val m6 = Map("a" -> "1", "b" -> "2", "c" -> "3")
    checkEvaluation(StringToMap(s6, NonFoldableLiteral("&"), NonFoldableLiteral("=")), m6)

    checkErrorInExpression[SparkRuntimeException](
      new StringToMap(Literal("a:1,b:2,a:3")),
      condition = "DUPLICATED_MAP_KEY",
      parameters = Map(
        "key" -> "a",
        "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\"")
    )
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      // Duplicated map keys will be removed w.r.t. the last wins policy.
      checkEvaluation(
        new StringToMap(Literal("a:1,b:2,a:3")),
        create_map("a" -> "3", "b" -> "2"))
    }

    // arguments checking
    assert(new StringToMap(Literal("a:1,b:2,c:3")).checkInputDataTypes().isSuccess)
    assert(new StringToMap(Literal(null)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "\"STRING\"",
          "inputSql" -> "\"NULL\"",
          "inputType" -> "\"VOID\""
        )
      )
    )
    assert(new StringToMap(Literal("a:1,b:2,c:3"), Literal(null)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"STRING\"",
          "inputSql" -> "\"NULL\"",
          "inputType" -> "\"VOID\""
        )
      )
    )
    assert(StringToMap(Literal("a:1,b:2,c:3"), Literal(null),
      Literal(null)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"STRING\"",
          "inputSql" -> "\"NULL\"",
          "inputType" -> "\"VOID\""
        )
      )
    )
    assert(new StringToMap(Literal(null), Literal(null)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "\"STRING\"",
          "inputSql" -> "\"NULL\"",
          "inputType" -> "\"VOID\""
        )
      )
    )
  }

  test("str_to_map keeps invalid UTF-8 bytes in the keys and values") {
    def fromHex(hex: String): UTF8String =
      UTF8String.fromBytes(hex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray)
    // The pair and key-value delimiters split the input as the split function does.
    checkEvaluation(
      new StringToMap($"s".string.at(0)),
      Map(fromHex("6BE9") -> fromHex("76"), fromHex("6B") -> fromHex("E8")),
      create_row(fromHex("6BE93A762C6B3AE8")))
  }

  test("SPARK-22693: CreateNamedStruct should not use global variables") {
    val ctx = new CodegenContext
    CreateNamedStruct(Seq("a", "x", "b", 2.0)).genCode(ctx)
    assert(ctx.inlinedMutableStates.isEmpty)
  }

  test("SPARK-33338: semanticEquals should handle static GetMapValue correctly") {
    val keys = new Array[UTF8String](1)
    val values = new Array[UTF8String](1)
    keys(0) = UTF8String.fromString("key")
    values(0) = UTF8String.fromString("value")

    val d1 = new ArrayBasedMapData(new GenericArrayData(keys), new GenericArrayData(values))
    val d2 = new ArrayBasedMapData(new GenericArrayData(keys), new GenericArrayData(values))
    val m1 = GetMapValue(Literal.create(d1, MapType(StringType, StringType)), Literal("a"))
    val m2 = GetMapValue(Literal.create(d2, MapType(StringType, StringType)), Literal("a"))

    assert(m1.semanticEquals(m2))
  }

  test("SPARK-40315: Literals of ArrayBasedMapData should have deterministic hashCode.") {
    val keys = new Array[UTF8String](1)
    val values1 = new Array[UTF8String](1)
    val values2 = new Array[UTF8String](1)

    keys(0) = UTF8String.fromString("key")
    values1(0) = UTF8String.fromString("value1")
    values2(0) = UTF8String.fromString("value2")

    val d1 = new ArrayBasedMapData(new GenericArrayData(keys), new GenericArrayData(values1))
    val d2 = new ArrayBasedMapData(new GenericArrayData(keys), new GenericArrayData(values1))
    val d3 = new ArrayBasedMapData(new GenericArrayData(keys), new GenericArrayData(values2))
    val m1 = Literal.create(d1, MapType(StringType, StringType))
    val m2 = Literal.create(d2, MapType(StringType, StringType))
    val m3 = Literal.create(d3, MapType(StringType, StringType))

    // If two Literals of ArrayBasedMapData have the same elements, we expect them to be equal and
    // to have the same hashCode().
    assert(m1 == m2)
    assert(m1.hashCode() == m2.hashCode())
    // If two Literals of ArrayBasedMapData have different elements, we expect them not to be equal
    // and to have different hashCode().
    assert(m1 != m3)
    assert(m1.hashCode() != m3.hashCode())
  }

  test("SPARK-62174: OBJECT casts to STRING with STRUCT rendering") {
    def objectType(fields: StructField*): SqlObjectType = SqlObjectType(fields.toArray)

    val nestedObject = objectType(StructField("x", IntegerType))
    val objectSchema = objectType(
      StructField("a", IntegerType),
      StructField("n", nestedObject),
      StructField("b", StringType))
    val structSchema = StructType(objectSchema.fields)
    val value = InternalRow(1, InternalRow(2), null)

    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      checkEvaluation(
        Cast(Literal.create(value, objectSchema), StringType),
        Cast(Literal.create(value, structSchema), StringType).eval())
      checkEvaluation(
        Cast(Literal.create(InternalRow.empty, objectType()), StringType),
        Cast(Literal.create(InternalRow.empty, StructType(Nil)), StringType).eval())
      checkEvaluation(Cast(Literal.create(null, objectSchema), StringType), null)

      assert(Cast.canCast(objectSchema, StringType))
      assert(Cast.canAnsiCast(objectSchema, StringType))
      assert(!Cast.canCast(StringType, objectSchema))
      assert(!Cast.canAnsiCast(StringType, objectSchema))
    }
  }

  test("SPARK-62178: OBJECT_PICK preserves selected OBJECT fields and NULL input") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val metadata = new MetadataBuilder().putString("source", "a").build()
      val nestedType = SqlObjectType(Array(
        StructField("x", IntegerType, nullable = false)))
      val objectType = SqlObjectType(Array(
        StructField("a", IntegerType, nullable = false, metadata),
        StructField("B", StringType, nullable = true),
        StructField("nested", nestedType, nullable = false)))
      val input = BoundReference(0, objectType, nullable = true)
      val pick = ObjectPickExpressionBuilder.build(
        "object_pick", Seq(input, Literal("b"), Literal("a"), Literal("nested")))
      val expectedType = SqlObjectType(Array(
        objectType.fields(1), objectType.fields(0), objectType.fields(2)))

      assert(pick.dataType == expectedType)
      assert(pick.nullable)
      assert(pick.dataType.asInstanceOf[SqlObjectType].fields(1).metadata == metadata)
      assert(GenerateUnsafeProjection.canSupport(pick.dataType))
      checkEvaluation(
        pick,
        create_row(null, 7, create_row(3)),
        create_row(create_row(7, null, create_row(3))))
      checkEvaluation(pick, null, create_row(null))
    }
  }

  test("SPARK-62178: the type of StructToObject follows its child") {
    val metadata = new MetadataBuilder().putString("source", "s").build()
    val collated = StringType(CollationFactory.UTF8_LCASE_COLLATION_ID)
    val s = AttributeReference("s", StringType, nullable = false)()
    val n = AttributeReference("n", ArrayType(LongType, containsNull = false), nullable = false)()
    def fields(string: DataType, containsNull: Boolean, nullable: Boolean): SqlObjectType =
      SqlObjectType(Array(
        StructField("a", string, nullable = false, metadata),
        StructField("b", ArrayType(LongType, containsNull), nullable)))
    val value = StructToObject(
      CreateNamedStruct(Seq(Literal("a"), s, Literal("b"), n)), Seq(metadata, Metadata.empty))
    assert(value.dataType == fields(StringType, containsNull = false, nullable = false))
    val changed = value.transform {
      case `s` => s.withDataType(collated)
      case `n` => n.withDataType(ArrayType(LongType, containsNull = true)).withNullability(true)
    }
    assert(changed.dataType == fields(collated, containsNull = true, nullable = true))
  }

  test("SPARK-62178: OBJECT_PICK reports the requested key when it matches two attributes") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      // Attribute names that differ only in case, which a case-sensitive session allows, both
      // match a key when matching is case-insensitive.
      val objectType = SqlObjectType(Array(
        StructField("A", IntegerType, nullable = true),
        StructField("a", IntegerType, nullable = true)))
      val input = BoundReference(0, objectType, nullable = true)
      val e = intercept[AnalysisException] {
        ObjectPickExpressionBuilder.build("object_pick", Seq(input, Literal("a")))
      }
      checkError(
        exception = e,
        condition = "AMBIGUOUS_REFERENCE_TO_FIELDS",
        parameters = Map("field" -> "`a`", "count" -> "2"))
    }
  }

  test("SPARK-62179: OBJECT_DELETE keeps the other OBJECT fields and NULL input") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val metadata = new MetadataBuilder().putString("source", "c").build()
      // Attributes that differ only in case, which a case-sensitive session allows, stay.
      val objectType = SqlObjectType(Array(
        StructField("a", IntegerType, nullable = false),
        StructField("B", StringType, nullable = true),
        StructField("c", ArrayType(IntegerType, containsNull = false), nullable = false, metadata),
        StructField("C", LongType, nullable = true)))
      val row = create_row(7, null, Seq(1, 2), 3L)

      Seq(true, false).foreach { nullable =>
        val input = BoundReference(0, objectType, nullable)
        def delete(keys: String*): Expression =
          ObjectDeleteExpressionBuilder.build("object_delete", input +: keys.map(Literal(_)))

        val one = delete("b")
        assert(one.dataType == SqlObjectType(objectType.fields.patch(1, Nil, 1)))
        checkEvaluation(one, create_row(7, Seq(1, 2), 3L), create_row(row))
        val two = delete("b", "A")
        assert(two.dataType == SqlObjectType(objectType.fields.drop(2)))
        checkEvaluation(two, create_row(Seq(1, 2), 3L), create_row(row))
        if (nullable) {
          checkEvaluation(one, null, create_row(null))
        }
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          val all = delete("C", "a", "c", "B")
          assert(all.dataType == SqlObjectType(Array.empty))
          checkEvaluation(all, create_row(), create_row(row))
          if (nullable) {
            checkEvaluation(all, null, create_row(null))
          }
        }
        checkError(
          exception = intercept[AnalysisException](delete("a", "A")),
          condition = "DUPLICATE_KEY",
          parameters = Map("keyColumn" -> "`A`"))
        checkError(
          exception = intercept[AnalysisException](delete("c")),
          condition = "AMBIGUOUS_REFERENCE_TO_FIELDS",
          parameters = Map("field" -> "`c`", "count" -> "2"))
      }

      // A key is one name, whatever characters it has.
      val input = CreateSqlObject(Seq(Literal("a`b.c"), Literal(1), Literal("d"), Literal(2)))
      checkError(
        exception = intercept[AnalysisException](ObjectDeleteExpressionBuilder.build(
          "object_delete", Seq(input, Literal("a`b.c"), Literal("a`b.c")))),
        condition = "DUPLICATE_KEY",
        parameters = Map("keyColumn" -> "`a``b.c`"))
    }
  }

  test("SPARK-62180: OBJECT_APPEND preserves OBJECT fields and evaluates typed updates") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val metadata = new MetadataBuilder().putString("source", "a").build()
      val nestedType = SqlObjectType(Array(
        StructField("x", IntegerType, nullable = false)))
      val objectType = SqlObjectType(Array(
        StructField("a", IntegerType, nullable = false, metadata),
        StructField("B", StringType, nullable = true),
        StructField("nested", nestedType, nullable = false)))
      val input = BoundReference(0, objectType, nullable = true)
      val append = ObjectAppendExpressionBuilder.build(
        "object_append", Seq(input, Literal("tail"), Literal(3L)))
      val appendFields = append.dataType.asInstanceOf[SqlObjectType].fields

      assert(appendFields.take(3).sameElements(objectType.fields))
      assert(appendFields.last == StructField("tail", LongType, nullable = false))
      assert(append.nullable)
      assert(GenerateUnsafeProjection.canSupport(append.dataType))
      checkEvaluation(
        append,
        create_row(7, null, create_row(3), 3L),
        create_row(create_row(7, null, create_row(3))))
      checkEvaluation(append, null, create_row(null))

      val update = ObjectAppendExpressionBuilder.build(
        "object_append", Seq(input, Literal("A"), Literal(9L), Literal(true)))
      val updateFields = update.dataType.asInstanceOf[SqlObjectType].fields
      assert(updateFields(0) == objectType.fields(0))
      assert(updateFields(1) == objectType.fields(1))
      assert(updateFields(2) == objectType.fields(2))
      assert(updateFields(0).metadata == metadata)
      checkEvaluation(
        update,
        create_row(9, null, create_row(3)),
        create_row(create_row(7, null, create_row(3))))

      val nullableUpdate = ObjectAppendExpressionBuilder.build(
        "object_append",
        Seq(input, Literal("a"),
          BoundReference(1, IntegerType, nullable = true), Literal(true)))
      val nullableFields = nullableUpdate.dataType.asInstanceOf[SqlObjectType].fields
      assert(nullableFields(0) == objectType.fields(0).copy(nullable = true))
      assert(nullableFields(0).metadata == metadata)
      assert(nullableFields(1) == objectType.fields(1))
      assert(nullableFields(2) == objectType.fields(2))
      checkEvaluation(
        nullableUpdate,
        create_row(null, null, create_row(3)),
        create_row(create_row(7, null, create_row(3)), null))

      intercept[AnalysisException] {
        ObjectAppendExpressionBuilder.build(
          "object_append", Seq(input, Literal("a"), Literal(9)))
      }
    }
  }

  test("SPARK-62180: an OBJECT_APPEND update keeps the ANSI mode it is resolved with") {
    val input = BoundReference(0,
      SqlObjectType(Array(StructField("a", IntegerType))), nullable = true)
    val s = AttributeReference("s", StringType)()
    def update(ansi: Boolean): Expression =
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.ANSI_ENABLED.key -> ansi.toString) {
        val e = ObjectAppendExpressionBuilder.build(
          "object_append", Seq(input, Literal("a"), s, Literal(true)))
        assert(e.resolved)
        e
      }
    val legacy = update(ansi = false)
    val ansi = update(ansi = true)
    Seq("true", "false").foreach { active =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> active) {
        def modes(e: Expression): Seq[EvalMode.Value] = e.collect { case c: Cast => c.evalMode }
        assert(modes(legacy.canonicalized) === Seq(EvalMode.LEGACY))
        assert(modes(ansi.canonicalized) === Seq(EvalMode.ANSI))
        assert(!legacy.semanticEquals(ansi))
      }
    }
  }

  test("SPARK-62180: an OBJECT_APPEND update keeps the VARIANT cast setting it is resolved with") {
    val setting = SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key
    val input = BoundReference(0, SqlObjectType(Array(
      StructField("n", ArrayType(IntegerType, containsNull = false)))), nullable = true)
    val v = AttributeReference("v", VariantType)()
    Seq(true, false).foreach { allowed =>
      val update = withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          setting -> allowed.toString) {
        val e = ObjectAppendExpressionBuilder.build(
          "object_append", Seq(input, Literal("n"), v, Literal(true)))
        assert(e.resolved)
        e
      }
      withSQLConf(setting -> (!allowed).toString) {
        val targets = update.canonicalized.collect { case c: Cast => c.dataType }
        assert(targets === Seq(ArrayType(IntegerType, containsNull = !allowed)))
      }
    }
  }

  test("SPARK-62180: OBJECT_APPEND reports ambiguous key when two attributes differ only in case") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      val objectType = SqlObjectType(Array(
        StructField("A", IntegerType, nullable = true),
        StructField("a", IntegerType, nullable = true)))
      val input = BoundReference(0, objectType, nullable = true)
      val e = intercept[AnalysisException] {
        ObjectAppendExpressionBuilder.build(
          "object_append", Seq(input, Literal("a"), Literal(3), Literal(true)))
      }
      checkError(
        exception = e,
        condition = "AMBIGUOUS_REFERENCE_TO_FIELDS",
        parameters = Map("field" -> "`a`", "count" -> "2"))
    }
  }

  test("SPARK-62175: OBJECT and VARIANT castability follows STRUCT") {
    val objectType = SqlObjectType(Array(StructField("a", IntegerType)))
    val structType = StructType(objectType.fields)
    val mapType = MapType(StringType, IntegerType)

    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      Seq(Cast.canCast _, Cast.canAnsiCast _, Cast.canTryCast _).foreach { canCast =>
        assert(canCast(VariantType, structType))
        assert(canCast(VariantType, objectType))
        assert(!canCast(structType, VariantType))
        assert(!canCast(objectType, VariantType))
        assert(!canCast(objectType, mapType))
        assert(!canCast(mapType, objectType))
        assert(!canCast(ArrayType(objectType), ArrayType(mapType)))
        assert(!canCast(ArrayType(mapType), ArrayType(objectType)))
      }

      val nullableObjectCast = Cast(Literal.create(null, VariantType), objectType)
      assert(nullableObjectCast.checkInputDataTypes().isSuccess)
      assert(nullableObjectCast.dataType === objectType)

      val nonNullableObject =
        SqlObjectType(Array(StructField("a", IntegerType, nullable = false)))
      assert(
        Cast(Literal.create(null, VariantType), nonNullableObject)
          .checkInputDataTypes()
          .isFailure)
    }
  }
}
