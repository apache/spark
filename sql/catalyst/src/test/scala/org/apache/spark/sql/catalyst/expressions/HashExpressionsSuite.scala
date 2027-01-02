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

import java.nio.charset.StandardCharsets
import java.time.{Duration, LocalTime, Period, ZoneId, ZoneOffset}

import scala.collection.mutable.ArrayBuffer
import scala.language.implicitConversions

import org.scalatest.exceptions.TestFailedException

import org.apache.spark.{SparkFunSuite, SparkUnsupportedOperationException}
import org.apache.spark.sql.{RandomDataGenerator, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.encoders.{ExamplePointUDT, ExpressionEncoder}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateMutableProjection
import org.apache.spark.sql.catalyst.expressions.variant.VariantExpressionEvalUtils
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, CollationFactory, DateTimeUtils, GenericArrayData, IntervalUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, StructType, _}
import org.apache.spark.unsafe.hash.Murmur3_x86_32
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String}
import org.apache.spark.util.ArrayImplicits._

class HashExpressionsSuite extends SparkFunSuite with ExpressionEvalHelper {
  val random = new scala.util.Random
  implicit def stringToUTF8Str(str: String): UTF8String = UTF8String.fromString(str)

  test("md5") {
    checkEvaluation(Md5(Literal("ABC".getBytes(StandardCharsets.UTF_8))),
      "902fbdd2b1df0c4f70b4a5d23525e932")
    checkEvaluation(Md5(Literal.create(Array[Byte](1, 2, 3, 4, 5, 6), BinaryType)),
      "6ac1e56bc78f031059be7be854522c4c")
    checkEvaluation(Md5(Literal.create(null, BinaryType)), null)
    checkConsistencyBetweenInterpretedAndCodegen(Md5, BinaryType)
  }

  test("sha1") {
    checkEvaluation(Sha1(Literal("ABC".getBytes(StandardCharsets.UTF_8))),
      "3c01bdbb26f358bab27f267924aa2c9a03fcfdb8")
    checkEvaluation(Sha1(Literal.create(Array[Byte](1, 2, 3, 4, 5, 6), BinaryType)),
      "5d211bad8f4ee70e16c7d343a838fc344a1ed961")
    checkEvaluation(Sha1(Literal.create(null, BinaryType)), null)
    checkEvaluation(Sha1(Literal("".getBytes(StandardCharsets.UTF_8))),
      "da39a3ee5e6b4b0d3255bfef95601890afd80709")
    checkConsistencyBetweenInterpretedAndCodegen(Sha1, BinaryType)
  }

  test("sha2") {
    checkEvaluation(Sha2(Literal("ABC".getBytes(StandardCharsets.UTF_8)), Literal(224)),
      "107c5072b799c4771f328304cfe1ebb375eb6ea7f35a3aa753836fad")
    checkEvaluation(Sha2(Literal("ABC".getBytes(StandardCharsets.UTF_8)), Literal(0)),
      "b5d4045c3f466fa91fe2cc6abe79232a1a57cdf104f7a26e716e0a1e2789df78")
    checkEvaluation(Sha2(Literal("ABC".getBytes(StandardCharsets.UTF_8)), Literal(256)),
      "b5d4045c3f466fa91fe2cc6abe79232a1a57cdf104f7a26e716e0a1e2789df78")
    checkEvaluation(Sha2(Literal.create(Array[Byte](1, 2, 3, 4, 5, 6), BinaryType), Literal(384)),
      "557cfe660c753b830efa61528fc350ef384a7a4b9d3467c6230049bc59548eb8" +
        "a404874baff89cb0f9bd18400829fdc2")
    checkEvaluation(Sha2(Literal("ABC".getBytes(StandardCharsets.UTF_8)), Literal(512)),
      "397118fdac8d83ad98813c50759c85b8c47565d8268bf10da483153b747a7474" +
        "3a58a90e85aa9f705ce6984ffc128db567489817e4092d050d8a1cc596ddc119")
    // unsupported bit length
    checkEvaluation(Sha2(Literal.create(null, BinaryType), Literal(1024)), null)
    // null input and valid bit length
    checkEvaluation(Sha2(Literal.create(null, BinaryType), Literal(512)), null)
    // valid input and null bit length
    checkEvaluation(Sha2(Literal("ABC".getBytes(StandardCharsets.UTF_8)),
      Literal.create(null, IntegerType)), null)
    checkEvaluation(Sha2(Literal.create(null, BinaryType), Literal.create(null, IntegerType)), null)
  }

  test("crc32") {
    checkEvaluation(Crc32(Literal("ABC".getBytes(StandardCharsets.UTF_8))), 2743272264L)
    checkEvaluation(Crc32(Literal.create(Array[Byte](1, 2, 3, 4, 5, 6), BinaryType)),
      2180413220L)
    checkEvaluation(Crc32(Literal.create(null, BinaryType)), null)
    checkConsistencyBetweenInterpretedAndCodegen(Crc32, BinaryType)
  }

  test("xxh3_64 and xxh3_128") {
    // Concrete values match the reference implementation; XXH3Suite covers the full vector set.
    checkEvaluation(Xxh364(Literal("Spark".getBytes(StandardCharsets.UTF_8))), 80997306238743657L)
    checkEvaluation(Xxh3128(Literal("Spark".getBytes(StandardCharsets.UTF_8))),
      "7d57dd84c60c86ca1f4e82ab91a12b5e")
    checkEvaluation(Xxh364(Literal.create(null, BinaryType)), null)
    checkEvaluation(Xxh3128(Literal.create(null, BinaryType)), null)
    checkConsistencyBetweenInterpretedAndCodegen(Xxh364, BinaryType)
    checkConsistencyBetweenInterpretedAndCodegen(Xxh3128, BinaryType)
  }

  test("SPARK-61770: farm_fingerprint") {
    def fp(s: String): Expression = FarmFingerprint(Literal(s.getBytes(StandardCharsets.UTF_8)))
    // Published BigQuery FARM_FINGERPRINT outputs, which pin cross-system compatibility.
    checkEvaluation(fp("1footrue"), -1541654101129638711L)
    checkEvaluation(fp("2applefalse"), 2794438866806483259L)
    checkEvaluation(fp("3true"), -4880158226897771312L)
    // Fingerprint64 length branches: 0, 1-3, 4-7, 8-16 (vectors above), 17-32, 33-64, > 64 bytes.
    checkEvaluation(fp(""), -7286425919675154353L)
    checkEvaluation(fp("a"), -5528939962900187677L)
    checkEvaluation(fp("ab"), -6157143815960550114L)
    checkEvaluation(fp("abc"), 2640714258260161385L)
    checkEvaluation(fp("Spark"), -2743780590904673122L)
    checkEvaluation(fp("abcdefghijklmnopqrstu"), -7134631463417682838L)
    checkEvaluation(fp("abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJ"), -194909966897934073L)
    checkEvaluation(
      fp("The quick brown fox jumps over the lazy dog. " +
        "The quick brown fox jumps over the lazy dog."),
      8965812338493689749L)
    // Exact boundaries between the length branches, and two full 64-byte blocks.
    Seq(
      16 -> 1080060857502750420L, 17 -> -4920561954712641764L,
      32 -> 1917831512995979081L, 33 -> -1696327906013916594L,
      64 -> -755192159902184373L, 65 -> -4133415862504178242L,
      128 -> 2037963038260878803L
    ).foreach { case (len, expected) =>
      checkEvaluation(FarmFingerprint(Literal(Array.tabulate[Byte](len)(_.toByte))), expected)
    }
    // Multi-byte UTF-8 input: the encoding of the two-character CJK string U+6570 U+636E.
    checkEvaluation(
      FarmFingerprint(Literal(Array[Byte](-26, -107, -80, -26, -115, -82))),
      -7555523796863189993L)
    checkEvaluation(FarmFingerprint(Literal(Array[Byte](1, 2, 3, 4, 5, 6))), 8673355959317488908L)
    checkEvaluation(FarmFingerprint(Literal.create(null, BinaryType)), null)
    checkConsistencyBetweenInterpretedAndCodegen(FarmFingerprint, BinaryType)
  }

  def checkHiveHash(input: Any, dataType: DataType, expected: Long): Unit = {
    // Note : All expected hashes need to be computed using Hive 1.2.1
    val actual = HiveHashFunction.hash(
      input,
      dataType,
      seed = 0,
      isCollationAware = true,
      // legacyCollationAwareHashing only matters when isCollationAware is false.
      legacyCollationAwareHashing = false
    )

    withClue(s"hash mismatch for input = `$input` of type `$dataType`.") {
      assert(actual == expected)
    }
  }

  def checkHiveHashForIntegralType(dataType: DataType): Unit = {
    // corner cases
    checkHiveHash(null, dataType, 0)
    checkHiveHash(1, dataType, 1)
    checkHiveHash(0, dataType, 0)
    checkHiveHash(-1, dataType, -1)
    checkHiveHash(Int.MaxValue, dataType, Int.MaxValue)
    checkHiveHash(Int.MinValue, dataType, Int.MinValue)

    // random values
    for (_ <- 0 until 10) {
      val input = random.nextInt()
      checkHiveHash(input, dataType, input)
    }
  }

  test("hive-hash for null") {
    checkHiveHash(null, NullType, 0)
  }

  test("hive-hash for boolean") {
    checkHiveHash(true, BooleanType, 1)
    checkHiveHash(false, BooleanType, 0)
  }

  test("hive-hash for byte") {
    checkHiveHashForIntegralType(ByteType)
  }

  test("hive-hash for short") {
    checkHiveHashForIntegralType(ShortType)
  }

  test("hive-hash for int") {
    checkHiveHashForIntegralType(IntegerType)
  }

  test("hive-hash for long") {
    checkHiveHash(1L, LongType, 1L)
    checkHiveHash(0L, LongType, 0L)
    checkHiveHash(-1L, LongType, 0L)
    checkHiveHash(Long.MaxValue, LongType, -2147483648)
    // Hive's fails to parse this.. but the hashing function itself can handle this input
    checkHiveHash(Long.MinValue, LongType, -2147483648)

    for (_ <- 0 until 10) {
      val input = random.nextLong()
      checkHiveHash(input, LongType, ((input >>> 32) ^ input).toInt)
    }
  }

  test("hive-hash for float") {
    checkHiveHash(0F, FloatType, 0)
    checkHiveHash(0.0F, FloatType, 0)
    checkHiveHash(1.1F, FloatType, 1066192077L)
    checkHiveHash(-1.1F, FloatType, -1081291571)
    checkHiveHash(99999999.99999999999F, FloatType, 1287568416L)
    checkHiveHash(Float.MaxValue, FloatType, 2139095039)
    checkHiveHash(Float.MinValue, FloatType, -8388609)
  }

  test("hive-hash for double") {
    checkHiveHash(0, DoubleType, 0)
    checkHiveHash(0.0, DoubleType, 0)
    checkHiveHash(1.1, DoubleType, -1503133693)
    checkHiveHash(-1.1, DoubleType, 644349955)
    checkHiveHash(1000000000.000001, DoubleType, 1104006509)
    checkHiveHash(1000000000.0000000000000000000000001, DoubleType, 1104006501)
    checkHiveHash(9999999999999999999.9999999999999999999, DoubleType, 594568676)
    checkHiveHash(Double.MaxValue, DoubleType, -2146435072)
    checkHiveHash(Double.MinValue, DoubleType, 1048576)
  }

  test("hive-hash for string") {
    checkHiveHash(UTF8String.fromString("apache spark"), StringType, 1142704523L)
    checkHiveHash(UTF8String.fromString("!@#$%^&*()_+=-"), StringType, -613724358L)
    checkHiveHash(UTF8String.fromString("abcdefghijklmnopqrstuvwxyz"), StringType, 958031277L)
    checkHiveHash(UTF8String.fromString("AbCdEfGhIjKlMnOpQrStUvWxYz012"), StringType, -648013852L)
    // scalastyle:off nonascii
    checkHiveHash(UTF8String.fromString("数据砖头"), StringType, -898686242L)
    checkHiveHash(UTF8String.fromString("नमस्ते"), StringType, 2006045948L)
    // scalastyle:on nonascii
  }

  test("hive-hash for date type") {
    def checkHiveHashForDateType(dateString: String, expected: Long): Unit = {
      checkHiveHash(
        DateTimeUtils.stringToDate(UTF8String.fromString(dateString)).get,
        DateType,
        expected)
    }

    // basic case
    checkHiveHashForDateType("2017-01-01", 17167)

    // boundary cases
    checkHiveHashForDateType("0000-01-01", -719528)
    checkHiveHashForDateType("9999-12-31", 2932896)

    // epoch
    checkHiveHashForDateType("1970-01-01", 0)

    // before epoch
    checkHiveHashForDateType("1800-01-01", -62091)

    // negative year
    checkHiveHashForDateType("-1212-01-01", -1162202)

    // Invalid input: bad date string. Hive returns 0 for such cases
    intercept[NoSuchElementException](checkHiveHashForDateType("0-0-0", 0))
    intercept[NoSuchElementException](checkHiveHashForDateType("2016-99-99", 0))

    // Invalid input: Empty string. Hive returns 0 for this case
    intercept[NoSuchElementException](checkHiveHashForDateType("", 0))

    // Invalid input: February 30th for a leap year. Hive supports this but Spark doesn't
    intercept[NoSuchElementException](checkHiveHashForDateType("2016-02-30", 16861))
  }

  test("hive-hash for timestamp type") {
    def checkHiveHashForTimestampType(
        timestamp: String,
        expected: Long,
        zoneId: ZoneId = ZoneOffset.UTC): Unit = {
      checkHiveHash(
        DateTimeUtils.stringToTimestamp(UTF8String.fromString(timestamp), zoneId).get,
        TimestampType,
        expected)
    }

    // basic case
    checkHiveHashForTimestampType("2017-02-24 10:56:29", 1445725271)

    // with higher precision
    checkHiveHashForTimestampType("2017-02-24 10:56:29.111111", 1353936655)

    // with different timezone
    checkHiveHashForTimestampType("2017-02-24 10:56:29", 1445732471,
      DateTimeUtils.getZoneId("US/Pacific"))

    // boundary cases
    checkHiveHashForTimestampType("0001-01-01 00:00:00", 1645969984)
    checkHiveHashForTimestampType("9999-01-01 00:00:00", -1081818240)

    // epoch
    checkHiveHashForTimestampType("1970-01-01 00:00:00", 0)

    // before epoch
    checkHiveHashForTimestampType("1800-01-01 03:12:45", -267420885)

    // Invalid input: bad timestamp string. Hive returns 0 for such cases
    intercept[NoSuchElementException](checkHiveHashForTimestampType("0-0-0 0:0:0", 0))
    intercept[NoSuchElementException](checkHiveHashForTimestampType("-99-99-99 99:99:45", 0))
    intercept[NoSuchElementException](checkHiveHashForTimestampType("555555-55555-5555", 0))

    // Invalid input: Empty string. Hive returns 0 for this case
    intercept[NoSuchElementException](checkHiveHashForTimestampType("", 0))

    // Invalid input: February 30th is a leap year. Hive supports this but Spark doesn't
    intercept[NoSuchElementException](checkHiveHashForTimestampType("2016-02-30 00:00:00", 0))

    // Invalid input: Hive accepts upto 9 decimal place precision but Spark uses upto 6
    intercept[TestFailedException](checkHiveHashForTimestampType("2017-02-24 10:56:29.11111111", 0))
  }

  test("hive-hash for CalendarInterval type") {
    def checkHiveHashForIntervalType(interval: String, expected: Long): Unit = {
      checkHiveHash(IntervalUtils.stringToInterval(UTF8String.fromString(interval)),
        CalendarIntervalType, expected)
    }

    // ----- MICROSEC -----

    // basic case
    checkHiveHashForIntervalType("interval 1 microsecond", 24273)

    // negative
    checkHiveHashForIntervalType("interval -1 microsecond", 22273)

    // edge / boundary cases
    checkHiveHashForIntervalType("interval 0 microsecond", 23273)
    checkHiveHashForIntervalType("interval 999 microsecond", 1022273)
    checkHiveHashForIntervalType("interval -999 microsecond", -975727)

    // ----- MILLISEC -----

    // basic case
    checkHiveHashForIntervalType("interval 1 millisecond", 1023273)

    // negative
    checkHiveHashForIntervalType("interval -1 millisecond", -976727)

    // edge / boundary cases
    checkHiveHashForIntervalType("interval 0 millisecond", 23273)
    checkHiveHashForIntervalType("interval 999 millisecond", 999023273)
    checkHiveHashForIntervalType("interval -999 millisecond", -998976727)

    // ----- SECOND -----

    // basic case
    checkHiveHashForIntervalType("interval 1 second", 23310)

    // negative
    checkHiveHashForIntervalType("interval -1 second", 23273)

    // edge / boundary cases
    checkHiveHashForIntervalType("interval 0 second", 23273)
    checkHiveHashForIntervalType("interval 2147483647 second", -2147460412)
    checkHiveHashForIntervalType("interval -2147483648 second", -2147460412)

    // Out of range for both Hive and Spark
    // Hive throws an exception. Spark overflows and returns wrong output
    // checkHiveHashForIntervalType("interval 9999999999 second", 0)

    // ----- MINUTE -----

    // basic cases
    checkHiveHashForIntervalType("interval 1 minute", 25493)

    // negative
    checkHiveHashForIntervalType("interval -1 minute", 25456)

    // edge / boundary cases
    checkHiveHashForIntervalType("interval 0 minute", 23273)
    checkHiveHashForIntervalType("interval 2147483647 minute", 21830)
    checkHiveHashForIntervalType("interval -2147483648 minute", 22163)

    // Out of range for both Hive and Spark
    // Hive throws an exception. Spark overflows and returns wrong output
    // checkHiveHashForIntervalType("interval 9999999999 minute", 0)

    // ----- HOUR -----

    // basic case
    checkHiveHashForIntervalType("interval 1 hour", 156473)

    // negative
    checkHiveHashForIntervalType("interval -1 hour", 156436)

    // edge / boundary cases
    checkHiveHashForIntervalType("interval 0 hour", 23273)
    checkHiveHashForIntervalType("interval 2147483647 hour", -62308)
    checkHiveHashForIntervalType("interval -2147483648 hour", -43327)

    // Out of range for both Hive and Spark
    // Hive throws an exception. Spark overflows and returns wrong output
    // checkHiveHashForIntervalType("interval 9999999999 hour", 0)

    // ----- DAY -----

    // basic cases
    checkHiveHashForIntervalType("interval 1 day", 3220073)

    // negative
    checkHiveHashForIntervalType("interval -1 day", 3220036)

    // edge / boundary cases
    checkHiveHashForIntervalType("interval 0 day", 23273)
    checkHiveHashForIntervalType("interval 106751991 day", -451506760)
    checkHiveHashForIntervalType("interval -106751991 day", -451514123)

    // Hive supports `day` for a longer range but Spark's range is smaller
    // The check for range is done at the parser level so this does not fail in Spark
    // checkHiveHashForIntervalType("interval -2147483648 day", -1575127)
    // checkHiveHashForIntervalType("interval 2147483647 day", -4767228)

    // Out of range for both Hive and Spark
    // Hive throws an exception. Spark overflows and returns wrong output
    // checkHiveHashForIntervalType("interval 9999999999 day", 0)

    // ----- MIX -----

    checkHiveHashForIntervalType("interval 0 day 0 hour", 23273)
    checkHiveHashForIntervalType("interval 0 day 0 hour 0 minute", 23273)
    checkHiveHashForIntervalType("interval 0 day 0 hour 0 minute 0 second", 23273)
    checkHiveHashForIntervalType("interval 0 day 0 hour 0 minute 0 second 0 millisecond", 23273)
    checkHiveHashForIntervalType(
      "interval 0 day 0 hour 0 minute 0 second 0 millisecond 0 microsecond", 23273)

    checkHiveHashForIntervalType("interval 6 day 15 hour", 21202073)
    checkHiveHashForIntervalType("interval 5 day 4 hour 8 minute", 16557833)
    checkHiveHashForIntervalType("interval -23 day 56 hour -1111113 minute 9898989 second",
      -2128468593)
    checkHiveHashForIntervalType("interval 66 day 12 hour 39 minute 23 second 987 millisecond",
      1199697904)
    checkHiveHashForIntervalType(
      "interval 66 day 12 hour 39 minute 23 second 987 millisecond 123 microsecond", 1199820904)
  }

  test("hive-hash for array") {
    // empty array
    checkHiveHash(
      input = new GenericArrayData(Array[Int]()),
      dataType = ArrayType(IntegerType, containsNull = false),
      expected = 0)

    // basic case
    checkHiveHash(
      input = new GenericArrayData(Array(1, 10000, Int.MaxValue)),
      dataType = ArrayType(IntegerType, containsNull = false),
      expected = -2147172688L)

    // with negative values
    checkHiveHash(
      input = new GenericArrayData(Array(-1L, 0L, 999L, Int.MinValue.toLong)),
      dataType = ArrayType(LongType, containsNull = false),
      expected = -2147452680L)

    // with nulls only
    val arrayTypeWithNull = ArrayType(IntegerType, containsNull = true)
    checkHiveHash(
      input = new GenericArrayData(Array(null, null)),
      dataType = arrayTypeWithNull,
      expected = 0)

    // mix with null
    checkHiveHash(
      input = new GenericArrayData(Array(-12221, 89, null, 767)),
      dataType = arrayTypeWithNull,
      expected = -363989515)

    // nested with array
    checkHiveHash(
      input = new GenericArrayData(
        Array(
          new GenericArrayData(Array(1234L, -9L, 67L)),
          new GenericArrayData(Array(null, null)),
          new GenericArrayData(Array(55L, -100L, -2147452680L))
        )),
      dataType = ArrayType(ArrayType(LongType)),
      expected = -1007531064)

    // nested with map
    checkHiveHash(
      input = new GenericArrayData(
        Array(
          new ArrayBasedMapData(
            new GenericArrayData(Array(-99, 1234)),
            new GenericArrayData(Array(UTF8String.fromString("sql"), null))),
          new ArrayBasedMapData(
            new GenericArrayData(Array(67)),
            new GenericArrayData(Array(UTF8String.fromString("apache spark"))))
        )),
      dataType = ArrayType(MapType(IntegerType, StringType)),
      expected = 1139205955)
  }

  test("hive-hash for map") {
    val mapType = MapType(IntegerType, StringType)

    // empty map
    checkHiveHash(
      input = new ArrayBasedMapData(new GenericArrayData(Array()), new GenericArrayData(Array())),
      dataType = mapType,
      expected = 0)

    // basic case
    checkHiveHash(
      input = new ArrayBasedMapData(
        new GenericArrayData(Array(1, 2)),
        new GenericArrayData(Array(UTF8String.fromString("foo"), UTF8String.fromString("bar")))),
      dataType = mapType,
      expected = 198872)

    // with null value
    checkHiveHash(
      input = new ArrayBasedMapData(
        new GenericArrayData(Array(55, -99)),
        new GenericArrayData(Array(UTF8String.fromString("apache spark"), null))),
      dataType = mapType,
      expected = 1142704473)

    // nesting (only values can be nested as keys have to be primitive datatype)
    val nestedMapType = MapType(IntegerType, MapType(IntegerType, StringType))
    checkHiveHash(
      input = new ArrayBasedMapData(
        new GenericArrayData(Array(1, -100)),
        new GenericArrayData(
          Array(
            new ArrayBasedMapData(
              new GenericArrayData(Array(-99, 1234)),
              new GenericArrayData(Array(UTF8String.fromString("sql"), null))),
            new ArrayBasedMapData(
              new GenericArrayData(Array(67)),
              new GenericArrayData(Array(UTF8String.fromString("apache spark"))))
          ))),
      dataType = nestedMapType,
      expected = -1142817416)
  }

  test("hive-hash for struct") {
    // basic
    val row = new GenericInternalRow(Array[Any](1, 2, 3))
    checkHiveHash(
      input = row,
      dataType =
        new StructType()
          .add("col1", IntegerType)
          .add("col2", IntegerType)
          .add("col3", IntegerType),
      expected = 1026)

    // mix of several datatypes
    val structType = new StructType()
      .add("null", NullType)
      .add("boolean", BooleanType)
      .add("byte", ByteType)
      .add("short", ShortType)
      .add("int", IntegerType)
      .add("long", LongType)
      .add("arrayOfString", arrayOfString)
      .add("mapOfString", mapOfString)

    val rowValues = new ArrayBuffer[Any]()
    rowValues += null
    rowValues += true
    rowValues += 1
    rowValues += 2
    rowValues += Int.MaxValue
    rowValues += Long.MinValue
    rowValues += new GenericArrayData(Array(
      UTF8String.fromString("apache spark"),
      UTF8String.fromString("hello world")
    ))
    rowValues += new ArrayBasedMapData(
      new GenericArrayData(Array(UTF8String.fromString("project"), UTF8String.fromString("meta"))),
      new GenericArrayData(Array(UTF8String.fromString("apache spark"), null))
    )

    val row2 = new GenericInternalRow(rowValues.toArray)
    checkHiveHash(
      input = row2,
      dataType = structType,
      expected = -2119012447)
  }

  private val structOfString = new StructType().add("str", StringType)
  private val structOfUDT = new StructType().add("udt", new ExamplePointUDT, false)
  private val arrayOfString = ArrayType(StringType)
  private val arrayOfNull = ArrayType(NullType)
  private val mapOfString = MapType(StringType, StringType)
  private val arrayOfUDT = ArrayType(new ExamplePointUDT, false)

  testHash(
    new StructType()
      .add("null", NullType)
      .add("boolean", BooleanType)
      .add("byte", ByteType)
      .add("short", ShortType)
      .add("int", IntegerType)
      .add("long", LongType)
      .add("float", FloatType)
      .add("double", DoubleType)
      .add("bigDecimal", DecimalType.SYSTEM_DEFAULT)
      .add("smallDecimal", DecimalType.USER_DEFAULT)
      .add("string", StringType)
      .add("binary", BinaryType)
      .add("date", DateType)
      .add("timestamp", TimestampType)
      .add("udt", new ExamplePointUDT))

  testHash(
    new StructType()
      .add("arrayOfNull", arrayOfNull)
      .add("arrayOfString", arrayOfString)
      .add("arrayOfArrayOfString", ArrayType(arrayOfString))
      .add("arrayOfArrayOfInt", ArrayType(ArrayType(IntegerType)))
      .add("arrayOfStruct", ArrayType(structOfString))
      .add("arrayOfUDT", arrayOfUDT))

  testHash(
    new StructType()
      .add("structOfString", structOfString)
      .add("structOfStructOfString", new StructType().add("struct", structOfString))
      .add("structOfArray", new StructType().add("array", arrayOfString))
      .add("structOfUDT", structOfUDT))

  test("hive-hash for decimal") {
    def checkHiveHashForDecimal(
        input: String,
        precision: Int,
        scale: Int,
        expected: Long): Unit = {
      val decimalType = DataTypes.createDecimalType(precision, scale)
      val decimal = {
        val value = Decimal.apply(new java.math.BigDecimal(input))
        if (value.changePrecision(precision, scale)) value else null
      }

      checkHiveHash(decimal, decimalType, expected)
    }

    checkHiveHashForDecimal("18", 38, 0, 558)
    checkHiveHashForDecimal("-18", 38, 0, -558)
    checkHiveHashForDecimal("-18", 38, 12, -558)
    checkHiveHashForDecimal("18446744073709001000", 38, 19, 0)
    checkHiveHashForDecimal("-18446744073709001000", 38, 22, 0)
    checkHiveHashForDecimal("-18446744073709001000", 38, 3, 17070057)
    checkHiveHashForDecimal("18446744073709001000", 38, 4, -17070057)
    checkHiveHashForDecimal("9223372036854775807", 38, 4, 2147482656)
    checkHiveHashForDecimal("-9223372036854775807", 38, 5, -2147482656)
    checkHiveHashForDecimal("00000.00000000000", 38, 34, 0)
    checkHiveHashForDecimal("-00000.00000000000", 38, 11, 0)
    checkHiveHashForDecimal("123456.1234567890", 38, 2, 382713974)
    checkHiveHashForDecimal("123456.1234567890", 38, 20, 1871500252)
    checkHiveHashForDecimal("123456.1234567890", 38, 10, 1871500252)
    checkHiveHashForDecimal("-123456.1234567890", 38, 10, -1871500234)
    checkHiveHashForDecimal("123456.1234567890", 38, 0, 3827136)
    checkHiveHashForDecimal("-123456.1234567890", 38, 0, -3827136)
    checkHiveHashForDecimal("123456.1234567890", 38, 20, 1871500252)
    checkHiveHashForDecimal("-123456.1234567890", 38, 20, -1871500234)
    checkHiveHashForDecimal("123456.123456789012345678901234567890", 38, 0, 3827136)
    checkHiveHashForDecimal("-123456.123456789012345678901234567890", 38, 0, -3827136)
    checkHiveHashForDecimal("123456.123456789012345678901234567890", 38, 10, 1871500252)
    checkHiveHashForDecimal("-123456.123456789012345678901234567890", 38, 10, -1871500234)
    checkHiveHashForDecimal("123456.123456789012345678901234567890", 38, 20, 236317582)
    checkHiveHashForDecimal("-123456.123456789012345678901234567890", 38, 20, -236317544)
    checkHiveHashForDecimal("123456.123456789012345678901234567890", 38, 30, 1728235666)
    checkHiveHashForDecimal("-123456.123456789012345678901234567890", 38, 30, -1728235608)
    checkHiveHashForDecimal("123456.123456789012345678901234567890", 38, 31, 1728235666)
  }

  for (collation <- Seq("UTF8_LCASE", "UNICODE_CI", "UTF8_BINARY")) {
    test(s"hash check for collated $collation strings - collation aware") {
      val s1 = "aaa"
      val s2 = "AAA"

      val murmur3Hash1 = CollationAwareMurmur3Hash(
        Seq(Collate(Literal(s1), ResolvedCollation(collation))),
        42
      )
      val murmur3Hash2 = CollationAwareMurmur3Hash(
        Seq(Collate(Literal(s2), ResolvedCollation(collation))),
        42
      )

      // Interpreted hash values for s1 and s2
      val interpretedHash1 = murmur3Hash1.eval()
      val interpretedHash2 = murmur3Hash2.eval()

      // Check that interpreted and codegen hashes are equal
      checkEvaluation(murmur3Hash1, interpretedHash1)
      checkEvaluation(murmur3Hash2, interpretedHash2)

      if (CollationFactory.fetchCollation(collation).isUtf8BinaryType) {
        assert(interpretedHash1 != interpretedHash2)
      } else {
        assert(interpretedHash1 == interpretedHash2)
      }
    }
  }

  for (collation <- Seq("UTF8_LCASE", "UNICODE_CI", "UTF8_BINARY")) {
    test(s"hash check for collated $collation strings - collation agnostic") {
      val s1 = "aaa"
      val s2 = "AAA"

      val murmur3Hash1 = Murmur3Hash(Seq(Collate(Literal(s1), ResolvedCollation(collation))), 42)
      val murmur3Hash2 = Murmur3Hash(Seq(Collate(Literal(s2), ResolvedCollation(collation))), 42)

      // Interpreted hash values for s1 and s2
      val interpretedHash1 = murmur3Hash1.eval()
      val interpretedHash2 = murmur3Hash2.eval()

      // Check that interpreted and codegen hashes are equal
      checkEvaluation(murmur3Hash1, interpretedHash1)
      checkEvaluation(murmur3Hash2, interpretedHash2)

      assert(interpretedHash1 != interpretedHash2)

      // Check that the hash computed is the same as the UTF8_BINARY version of it.
      if (!CollationFactory.fetchCollation(collation).isUtf8BinaryType) {
        Seq[String](s1, s2).foreach { s =>
          val utf8BinaryStringExpr = Collate(Literal(s), ResolvedCollation("UTF8_BINARY"))
          val murmur3HashBinary = Murmur3Hash(Seq(utf8BinaryStringExpr), 42)
          val hashBinary = murmur3HashBinary.eval()
          val murmur3Hash = Murmur3Hash(Seq(Collate(Literal(s), ResolvedCollation(collation))), 42)
          val interpretedHash = murmur3Hash.eval()
          assert(interpretedHash == hashBinary)
        }
      }
    }
  }

  // Below we test the `Murmur3Hash` and `XxHash64` expressions for the old behavior before the fix.
  // The expected values have been computed using the old implementation of the expression.
  test("SPARK-52828: always collation aware hash expression") {
    withSQLConf(SQLConf.COLLATION_AWARE_HASHING_ENABLED.key -> "true") {
      val testCases = Seq[(String, String, Int, Long)](
        // UTF8_BINARY
        ("AAA", "UTF8_BINARY", 22125783, 3965631622972380050L),
        ("AAA  ", "UTF8_BINARY", 399014599, 196039582279068044L),
        ("aaa", "UTF8_BINARY", -1689629761, 2465751751477118478L),
        ("aaa   ", "UTF8_BINARY", -1721438718, -2249763606958050730L),
        // UTF8_BINARY_RTRIM
        ("AAA", "UTF8_BINARY_RTRIM", -1493064582, 982928955165138586L),
        ("AAA  ", "UTF8_BINARY_RTRIM", -1493064582, 982928955165138586L),
        ("aaa", "UTF8_BINARY_RTRIM", 2132077201, -4940759280126763524L),
        ("aaa   ", "UTF8_BINARY_RTRIM", 2132077201, -4940759280126763524L),
        // UTF8_LCASE
        ("AAA", "UTF8_LCASE", 2132077201, -4940759280126763524L),
        ("AAA  ", "UTF8_LCASE", -619073595, -1146641051608991690L),
        ("aaa", "UTF8_LCASE", 2132077201, -4940759280126763524L),
        ("aaa   ", "UTF8_LCASE", -1498994355, -739345240752106297L),
        // UTF8_LCASE_RTRIM
        ("AAA", "UTF8_LCASE_RTRIM", 2132077201, -4940759280126763524L),
        ("AAA  ", "UTF8_LCASE_RTRIM", 2132077201, -4940759280126763524L),
        ("aaa", "UTF8_LCASE_RTRIM", 2132077201, -4940759280126763524L),
        ("aaa   ", "UTF8_LCASE_RTRIM", 2132077201, -4940759280126763524L),
        // UNICODE
        ("AAA", "UNICODE", 128537619, 49663227161197117L),
        ("AAA  ", "UNICODE", 82814175, 3618364417906061797L),
        ("aaa", "UNICODE", -1822783942, 290910714161494507L),
        ("aaa   ", "UNICODE", -896289340, 1025563887784400925L),
        // UNICODE_RTRIM
        ("AAA", "UNICODE_RTRIM", 128537619, 49663227161197117L),
        ("AAA  ", "UNICODE_RTRIM", 128537619, 49663227161197117L),
        ("aaa", "UNICODE_RTRIM", -1822783942, 290910714161494507L),
        ("aaa   ", "UNICODE_RTRIM", -1822783942, 290910714161494507L),
        // UNICODE_CI
        ("AAA", "UNICODE_CI", -443043098, -6629915645815515868L),
        ("AAA  ", "UNICODE_CI", 667473856, -3263604567598338200L),
        ("aaa", "UNICODE_CI", -443043098, -6629915645815515868L),
        ("aaa   ", "UNICODE_CI", -390983808, -5159733933636691741L),
        // UNICODE_CI_RTRIM
        ("AAA", "UNICODE_CI_RTRIM", -443043098, -6629915645815515868L),
        ("AAA  ", "UNICODE_CI_RTRIM", -443043098, -6629915645815515868L),
        ("aaa", "UNICODE_CI_RTRIM", -443043098, -6629915645815515868L),
        ("aaa   ", "UNICODE_CI_RTRIM", -443043098, -6629915645815515868L)
      )
      testCases.foreach { case (str, collationName, expectedMurmur3, expectedXxHash64) =>
        val stringExpr = Collate(Literal(str), ResolvedCollation(collationName))
        val murmur3Expr = Murmur3Hash(Seq(stringExpr), 42)
        checkEvaluation(murmur3Expr, expectedMurmur3)
        val xxHash64Expr = XxHash64(Seq(stringExpr), 42L)
        checkEvaluation(xxHash64Expr, expectedXxHash64)
      }
    }
  }

  test("SPARK-52828: backward-compatible hash API should reject UTF8_LCASE collation") {
    // This test verifies that the legacy hash API throws an exception when used with
    // collation-aware strings such as UTF8_LCASE. The assertion ensures we catch unsupported
    // usage early via the internal assertion (SchemaUtils.hasNonUTF8BinaryCollation).
    val expr_lcase = Collate(Literal("AAA"), ResolvedCollation("UTF8_LCASE"))
    intercept[IllegalArgumentException] {
      Murmur3HashFunction.hash(expr_lcase.eval(null), expr_lcase.dataType, 42)
    }
    intercept[IllegalArgumentException] {
      XxHash64Function.hash(expr_lcase.eval(null), expr_lcase.dataType, 42)
    }
    intercept[IllegalArgumentException] {
      HiveHashFunction.hash(expr_lcase.eval(null), expr_lcase.dataType, 42)
    }

    val expr_utf8bin = Collate(Literal("AAA"), ResolvedCollation("UTF8_BINARY"))
    Murmur3HashFunction.hash(expr_utf8bin.eval(null), expr_utf8bin.dataType, 42)
    XxHash64Function.hash(expr_utf8bin.eval(null), expr_utf8bin.dataType, 42)
    HiveHashFunction.hash(expr_utf8bin.eval(null), expr_utf8bin.dataType, 42)
  }

  test("SPARK-18207: Compute hash for a lot of expressions") {
    def checkResult(schema: StructType, input: InternalRow): Unit = {
      val exprs = schema.fields.zipWithIndex.map { case (f, i) =>
        BoundReference(i, f.dataType, true)
      }.toImmutableArraySeq
      val murmur3HashExpr = Murmur3Hash(exprs, 42)
      val murmur3HashPlan = GenerateMutableProjection.generate(Seq(murmur3HashExpr))
      val murmursHashEval = Murmur3Hash(exprs, 42).eval(input)
      assert(murmur3HashPlan(input).getInt(0) == murmursHashEval)

      val xxHash64Expr = XxHash64(exprs, 42)
      val xxHash64Plan = GenerateMutableProjection.generate(Seq(xxHash64Expr))
      val xxHash64Eval = XxHash64(exprs, 42).eval(input)
      assert(xxHash64Plan(input).getLong(0) == xxHash64Eval)

      val hiveHashExpr = HiveHash(exprs)
      val hiveHashPlan = GenerateMutableProjection.generate(Seq(hiveHashExpr))
      val hiveHashEval = HiveHash(exprs).eval(input)
      assert(hiveHashPlan(input).getInt(0) == hiveHashEval)
    }

    val N = 1000
    val wideRow = new GenericInternalRow(
      Seq.tabulate(N)(i => UTF8String.fromString(i.toString)).toArray[Any])
    val schema = StructType((1 to N).map(i => StructField(i.toString, StringType)))
    checkResult(schema, wideRow)

    val nestedRow = InternalRow(wideRow)
    val nestedSchema = new StructType().add("nested", schema)
    checkResult(nestedSchema, nestedRow)
  }

  test("SPARK-22284: Compute hash for nested structs") {
    val M = 80
    val N = 10
    val L = M * N
    val O = 50
    val seed = 42

    val wideRow = new GenericInternalRow(Seq.tabulate(O)(k =>
      new GenericInternalRow(Seq.tabulate(M)(j =>
        new GenericInternalRow(Seq.tabulate(N)(i =>
          new GenericInternalRow(Array[Any](
            UTF8String.fromString((k * L + j * N + i).toString))))
          .toArray[Any])).toArray[Any])).toArray[Any])
    val inner = new StructType(
      (0 until N).map(_ => StructField("structOfString", structOfString)).toArray)
    val outer = new StructType(
      (0 until M).map(_ => StructField("structOfStructOfString", inner)).toArray)
    val schema = new StructType(
      (0 until O).map(_ => StructField("structOfStructOfStructOfString", outer)).toArray)
    val exprs = schema.fields.zipWithIndex.map { case (f, i) =>
      BoundReference(i, f.dataType, true)
    }.toImmutableArraySeq
    val murmur3HashExpr = Murmur3Hash(exprs, 42)
    val murmur3HashPlan = GenerateMutableProjection.generate(Seq(murmur3HashExpr))

    val murmursHashEval = Murmur3Hash(exprs, 42).eval(wideRow)
    assert(murmur3HashPlan(wideRow).getInt(0) == murmursHashEval)
  }

  test("SPARK-30633: xxHash with different type seeds") {
    val literal = Literal.create(42L, LongType)

    val longSeeds = Seq(
      Long.MinValue,
      Integer.MIN_VALUE.toLong - 1L,
      0L,
      Integer.MAX_VALUE.toLong + 1L,
      Long.MaxValue
    )
    for (seed <- longSeeds) {
      checkEvaluation(XxHash64(Seq(literal), seed), XxHash64(Seq(literal), seed).eval())
    }

    val intSeeds = Seq(
      Integer.MIN_VALUE,
      0,
      Integer.MAX_VALUE
    )
    for (seed <- intSeeds) {
      checkEvaluation(XxHash64(Seq(literal), seed), XxHash64(Seq(literal), seed).eval())
    }

    checkEvaluation(XxHash64(Seq(literal), 100), XxHash64(Seq(literal), 100L).eval())
    checkEvaluation(XxHash64(Seq(literal), 100L), XxHash64(Seq(literal), 100).eval())
  }

  test("SPARK-35113: HashExpression support DayTimeIntervalType/YearMonthIntervalType") {
    val dayTime = Literal.create(Duration.ofSeconds(1237123123), DayTimeIntervalType())
    val yearMonth = Literal.create(Period.ofMonths(1234), YearMonthIntervalType())
    checkEvaluation(Murmur3Hash(Seq(dayTime), 10), -428664612)
    checkEvaluation(Murmur3Hash(Seq(yearMonth), 10), -686520021)
    checkEvaluation(XxHash64(Seq(dayTime), 10), 8228802290839366895L)
    checkEvaluation(XxHash64(Seq(yearMonth), 10), -1774215319882784110L)
    checkEvaluation(HiveHash(Seq(dayTime)), 743331816)
    checkEvaluation(HiveHash(Seq(yearMonth)), 1234)
  }

  test("SPARK-35207: Compute hash consistent between -0.0 and 0.0") {
    def checkResult(exprs1: Expression, exprs2: Expression): Unit = {
      checkEvaluation(Murmur3Hash(Seq(exprs1), 42), Murmur3Hash(Seq(exprs2), 42).eval())
      checkEvaluation(XxHash64(Seq(exprs1), 42), XxHash64(Seq(exprs2), 42).eval())
      checkEvaluation(HiveHash(Seq(exprs1)), HiveHash(Seq(exprs2)).eval())
    }

    checkResult(Literal.create(-0D, DoubleType), Literal.create(0D, DoubleType))
    checkResult(Literal.create(-0F, FloatType), Literal.create(0F, FloatType))
  }

  test("SPARK-62162: an OBJECT hashes as a STRUCT with the same values") {
    val inner = Array(StructField("x", DoubleType), StructField("y", StringType))
    val values = Seq(
      InternalRow(1, InternalRow(-0.0d, UTF8String.fromString("v"))),
      InternalRow(null, InternalRow(1.5d, null)),
      InternalRow(2, null),
      null)
    def literals(dataType: Array[StructField] => DataType): Seq[Literal] = {
      val outer = dataType(Array(StructField("a", IntegerType), StructField("n", dataType(inner))))
      values.map(Literal.create(_, outer)) :+
        Literal.create(new GenericArrayData(values.toArray[Any]), ArrayType(outer))
    }
    literals(SqlObjectType(_)).zip(literals(StructType(_))).foreach { case (obj, struct) =>
      checkEvaluation(Murmur3Hash(Seq(obj), 42), Murmur3Hash(Seq(struct), 42).eval())
      checkEvaluation(XxHash64(Seq(obj), 42), XxHash64(Seq(struct), 42).eval())
      checkEvaluation(HiveHash(Seq(obj)), HiveHash(Seq(struct)).eval())
    }
  }

  test("SPARK-62164: a UDT that is stored as an OBJECT hashes as the OBJECT") {
    val udt = new ExampleObjectUDT
    val value = InternalRow(1, 2.5d)
    val udtLiteral = Literal(value, udt)
    val obj = Literal(value, udt.sqlType)
    checkEvaluation(Murmur3Hash(Seq(udtLiteral), 42), Murmur3Hash(Seq(obj), 42).eval())
    checkEvaluation(XxHash64(Seq(udtLiteral), 42), XxHash64(Seq(obj), 42).eval())
    checkEvaluation(HiveHash(Seq(udtLiteral)), HiveHash(Seq(obj)).eval())
  }

  test("Support TimeType") {
    val time = Literal.create(LocalTime.of(23, 50, 59, 123456000), TimeType())
    checkEvaluation(Murmur3Hash(Seq(time), 10), 545499634)
    checkEvaluation(XxHash64(Seq(time), 10), -3550518982366774761L)
    checkEvaluation(HiveHash(Seq(time)), -1567775210)
  }

  test("HashExpression supports nanosecond timestamp types") {
    // (epochMicros, nanosWithinMicro) pairs covering zero/mid/max nanos, negative micros, and
    // the Long epoch-micro boundaries.
    val values = Seq(
      TimestampNanosVal.fromParts(0L, 0.toShort),
      TimestampNanosVal.fromParts(1L, 1.toShort),
      TimestampNanosVal.fromParts(1234567890L, 999.toShort),
      TimestampNanosVal.fromParts(-1L, 500.toShort),
      TimestampNanosVal.fromParts(Long.MinValue, 0.toShort),
      TimestampNanosVal.fromParts(Long.MaxValue, 999.toShort))

    Seq(TimestampNTZNanosType(9), TimestampLTZNanosType(9),
        TimestampNTZNanosType(7), TimestampLTZNanosType(7)).foreach { dt =>
      (values :+ null).foreach { v =>
        // 1) Literal child: the value is embedded as a constant, so this asserts that the
        // interpreted and codegen paths agree. (The unsafe projection here only round-trips the
        // scalar hash result, not the nanos input -- that path is covered below.)
        val lit = Literal.create(v, dt)
        checkEvaluation(Murmur3Hash(Seq(lit), 42), Murmur3Hash(Seq(lit), 42).eval())
        checkEvaluation(XxHash64(Seq(lit), 42L), XxHash64(Seq(lit), 42L).eval())
        checkEvaluation(HiveHash(Seq(lit)), HiveHash(Seq(lit)).eval())

        // 2) BoundReference over a row: drives the ordinal row-read (getTimestampNTZNanos /
        // getTimestampLTZNanos) and the UnsafeRow round-trip of the nanos value itself -- the
        // real GROUP BY / shuffle / join input path that the literal case above skips.
        val row = InternalRow(v)
        val ref = BoundReference(0, dt, nullable = true)
        checkEvaluation(Murmur3Hash(Seq(ref), 42), Murmur3Hash(Seq(ref), 42).eval(row), row)
        checkEvaluation(XxHash64(Seq(ref), 42L), XxHash64(Seq(ref), 42L).eval(row), row)
        checkEvaluation(HiveHash(Seq(ref)), HiveHash(Seq(ref)).eval(row), row)
      }
    }
  }

  test("nanosecond timestamp hash is consistent with equality") {
    val dt = TimestampNTZNanosType(9)
    def lit(micros: Long, nanos: Short): Literal =
      Literal.create(TimestampNanosVal.fromParts(micros, nanos), dt)

    val a = lit(1234567890L, 123)
    val aCopy = lit(1234567890L, 123)
    val diffNanos = lit(1234567890L, 124) // same micros, different sub-micro nanos
    val diffMicros = lit(1234567891L, 123) // different micros, same nanos

    Seq[Expression => Any](
      e => Murmur3Hash(Seq(e), 42).eval(),
      e => XxHash64(Seq(e), 42L).eval(),
      e => HiveHash(Seq(e)).eval()).foreach { hash =>
      // Equal values hash equally.
      assert(hash(a) === hash(aCopy))
      // Both fields contribute to the hash (guards against a dropped epochMicros/nanos field).
      assert(hash(a) !== hash(diffNanos))
      assert(hash(a) !== hash(diffMicros))
    }
  }

  test("SPARK-58236: CalendarInterval hash folds all fields and agrees across codegen") {
    def lit(months: Int, days: Int, micros: Long): Literal =
      Literal.create(new CalendarInterval(months, days, micros), CalendarIntervalType)

    // Murmur3Hash and XxHash64 treat months, days and microseconds as independent fields, so
    // changing any one of them changes the hash. HiveHash mirrors Hive's day-time interval
    // instead, dropping months and folding days into microseconds, so it joins only the
    // interpreted-vs-codegen check below.
    val base = lit(1, 5, 7L)
    Seq[Expression => Any](
      e => Murmur3Hash(Seq(e), 42).eval(),
      e => XxHash64(Seq(e), 42L).eval()).foreach { hash =>
      assert(hash(base) === hash(lit(1, 5, 7L)))
      assert(hash(base) !== hash(lit(2, 5, 7L))) // months
      assert(hash(base) !== hash(lit(1, 6, 7L))) // days
      assert(hash(base) !== hash(lit(1, 5, 8L))) // microseconds
    }

    // The interpreted and codegen paths must agree, above all when days is the only non-zero
    // field. checkEvaluation runs both and asserts they match, catching a codegen path that
    // omits days.
    Seq(lit(0, 5, 0L), lit(0, -5, 0L), lit(3, 5, 0L), lit(1, 5, 7L)).foreach { interval =>
      checkEvaluation(Murmur3Hash(Seq(interval), 42), Murmur3Hash(Seq(interval), 42).eval())
      checkEvaluation(XxHash64(Seq(interval), 42L), XxHash64(Seq(interval), 42L).eval())
      checkEvaluation(HiveHash(Seq(interval)), HiveHash(Seq(interval)).eval())
    }
  }

  test("nanosecond timestamp hash matches expected golden values") {
    // The expected values are composed independently of the expression under test -- directly
    // from the primitive hashers (and the separate hashTimestamp for Hive) with an explicit
    // epochMicros-then-nanosWithinMicro folding order. So a wrong seed/constant or a swapped
    // field order in the dispatch is caught, rather than masked by comparing the expression
    // against itself.
    val micros = 1234567890L
    val nanos: Short = 789
    val v = TimestampNanosVal.fromParts(micros, nanos)
    val seed = 42
    Seq(TimestampNTZNanosType(9), TimestampLTZNanosType(9)).foreach { dt =>
      val lit = Literal.create(v, dt)
      checkEvaluation(
        Murmur3Hash(Seq(lit), seed),
        Murmur3_x86_32.hashInt(nanos, Murmur3_x86_32.hashLong(micros, seed)))
      checkEvaluation(
        XxHash64(Seq(lit), seed.toLong),
        XXH64.hashInt(nanos, XXH64.hashLong(micros, seed.toLong)))
      checkEvaluation(
        HiveHash(Seq(lit)),
        ((HiveHashFunction.hashTimestamp(micros) * 37) + nanos).toInt)
    }
  }

  test("Variant hash folds the value bytes before the metadata bytes") {
    val seed = 17
    val inputs = Seq("1", "null", """{"a":1}""", """{"b":1}""", """{"a":2}""", """{"a":[1,2]}""")
    inputs.foreach { json =>
      val v = VariantExpressionEvalUtils.parseJson(json)
      val bytes = Seq(Literal(v.getValue), Literal(v.getMetadata))
      val expectedMurmur3 = Murmur3Hash(bytes, seed).eval()
      val expectedXxHash64 = XxHash64(bytes, seed.toLong).eval()
      val exprs = Seq(Literal(v))
      assert(Murmur3Hash(exprs, seed).eval() === expectedMurmur3)
      assert(CollationAwareMurmur3Hash(exprs, seed).eval() === expectedMurmur3)
      assert(XxHash64(exprs, seed.toLong).eval() === expectedXxHash64)
      assert(CollationAwareXxHash64(exprs, seed.toLong).eval() === expectedXxHash64)
    }

    val sqlNull = Seq(Literal.create(null, VariantType))
    assert(Murmur3Hash(sqlNull, seed).eval() === seed)
    assert(XxHash64(sqlNull, seed.toLong).eval() === seed.toLong)
  }

  test("Variant hash agrees across interpreted and generated projections") {
    def checkResult(dt: DataType, value: Any): Unit = {
      val ref = BoundReference(0, dt, nullable = true)
      val hashes = Seq[Expression](
        Murmur3Hash(Seq(ref), 42),
        CollationAwareMurmur3Hash(Seq(ref), 42),
        XxHash64(Seq(ref), 42L),
        CollationAwareXxHash64(Seq(ref), 42L))
      val projection = GenerateMutableProjection.generate(hashes)
      val input = InternalRow(value)
      val result = projection(input)
      hashes.zipWithIndex.foreach { case (hash, i) =>
        assert(result.get(i, hash.dataType) === hash.eval(input))
      }
    }

    val v = VariantExpressionEvalUtils.parseJson("""{"a":1}""")
    checkResult(VariantType, v)
    checkResult(VariantType, null)
    checkResult(ArrayType(VariantType), new GenericArrayData(Array(v, null, v)))
    checkResult(new StructType().add("v", VariantType), InternalRow(v))
  }

  test("HiveHash rejects Variant in interpreted and generated projections") {
    def checkUnsupported(dt: DataType, value: Any): Unit = {
      val hash = HiveHash(Seq(BoundReference(0, dt, nullable = true)))
      checkError(
        exception = intercept[SparkUnsupportedOperationException](hash.eval(InternalRow(value))),
        condition = "UNSUPPORTED_DATATYPE",
        parameters = Map("typeName" -> "\"VARIANT\""))
      checkError(
        exception = intercept[SparkUnsupportedOperationException](
          GenerateMutableProjection.generate(Seq(hash))),
        condition = "UNSUPPORTED_DATATYPE",
        parameters = Map("typeName" -> "\"VARIANT\""))
    }

    val v = VariantExpressionEvalUtils.parseJson("""{"a":1}""")
    checkUnsupported(VariantType, v)
    checkUnsupported(ArrayType(VariantType), new GenericArrayData(Array(v, null, v)))
    checkUnsupported(new StructType().add("v", VariantType), InternalRow(v))
  }

  private def testHash(inputSchema: StructType): Unit = {
    val inputGenerator = RandomDataGenerator.forType(inputSchema, nullable = false).get
    val toRow = ExpressionEncoder(inputSchema).createSerializer()
    val seed = scala.util.Random.nextInt()
    test(s"murmur3/xxHash64/hive hash: ${inputSchema.simpleString}") {
      for (_ <- 1 to 10) {
        val input = toRow(inputGenerator.apply().asInstanceOf[Row]).asInstanceOf[UnsafeRow]
        val literals = input.toSeq(inputSchema).zip(inputSchema.map(_.dataType)).map {
          case (value, dt) => Literal.create(value, dt)
        }
        // Only test the interpreted version has same result with codegen version.
        checkEvaluation(Murmur3Hash(literals, seed), Murmur3Hash(literals, seed).eval())
        checkEvaluation(XxHash64(literals, seed), XxHash64(literals, seed).eval())
        checkEvaluation(HiveHash(literals), HiveHash(literals).eval())
      }
    }

    val longSeed = Math.abs(seed).toLong + Integer.MAX_VALUE.toLong
    test(s"SPARK-30633: xxHash64 with long seed: ${inputSchema.simpleString}") {
      for (_ <- 1 to 10) {
        val input = toRow(inputGenerator.apply().asInstanceOf[Row]).asInstanceOf[UnsafeRow]
        val literals = input.toSeq(inputSchema).zip(inputSchema.map(_.dataType)).map {
          case (value, dt) => Literal.create(value, dt)
        }
        // Only test the interpreted version has same result with codegen version.
        checkEvaluation(XxHash64(literals, longSeed), XxHash64(literals, longSeed).eval())
      }
    }
  }
}
