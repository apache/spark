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

package org.apache.spark.types.variant

import java.math.{BigDecimal => JBigDecimal}
import java.nio.charset.StandardCharsets
import java.util.{Arrays, UUID}

import scala.util.Random

import org.scalatest.funsuite.AnyFunSuite // scalastyle:ignore funsuite

import org.apache.spark.SparkRuntimeException

class VariantCompareSuite extends AnyFunSuite { // scalastyle:ignore funsuite
  private def json(input: String): Variant = VariantBuilder.parseJson(input, false)

  private def build(append: VariantBuilder => Unit): Variant = {
    val builder = new VariantBuilder(false)
    append(builder)
    builder.result()
  }

  private def checkComparison(left: Variant, right: Variant, expected: Int): Unit = {
    val result = Variant.compare(left, right)
    assert(Integer.signum(result) == expected)

    val a = VariantBuilder.canonicalize(left)
    val b = VariantBuilder.canonicalize(right)
    val sameBytes = a.getValue.sameElements(b.getValue) &&
      a.getMetadata.sameElements(b.getMetadata)
    assert((result == 0) == sameBytes)
  }

  private def checkOrder(values: Variant*): Unit = {
    for (i <- values.indices; j <- values.indices) {
      withClue(s"Comparing values at indices $i and $j: ") {
        checkComparison(values(i), values(j), Integer.compare(i, j))
      }
    }
  }

  private def fuzz(check: Random => Unit): Unit = {
    val seed = Random.nextLong()
    val rand = new Random(seed)
    for (i <- 0 until 300) {
      withClue(s"seed=$seed iteration=$i: ") {
        check(rand)
      }
    }
  }

  test("order by logical type and then by value") {
    checkOrder(
      json("null"), json("false"), json("true"), json("-1"),
      build(_.appendDate(-1)), build(_.appendDate(1)),
      build(_.appendTimestampNtz(-1)), build(_.appendTimestampNtz(1)),
      build(_.appendTimestamp(-1)), build(_.appendTimestamp(1)),
      build(_.appendUuid(new UUID(Long.MaxValue, 0))),
      build(_.appendUuid(new UUID(Long.MinValue, 0))),
      build(_.appendBinary(Array[Byte](127))), build(_.appendBinary(Array[Byte](-128))),
      build(_.appendString("")), json("[]"), json("{}"))
  }

  test("compare numeric values exactly before breaking ties by type") {
    checkOrder(
      build(_.appendFloat(Float.NegativeInfinity)),
      build(_.appendDouble(Double.NegativeInfinity)),
      json("0"), build(_.appendFloat(-0.0f)), build(_.appendDouble(-0.0)),
      json("1.1"), build(_.appendDouble(1.1)),
      build(_.appendDouble(1.2)), json("1.2"),
      json("1.5"), build(_.appendFloat(1.5f)), build(_.appendDouble(1.5)),
      build(_.appendDouble(9007199254740992d)), json("9007199254740993"),
      build(_.appendFloat(Float.PositiveInfinity)),
      build(_.appendDouble(Double.PositiveInfinity)),
      build(_.appendFloat(Float.NaN)), build(_.appendDouble(Double.NaN)))

    checkComparison(json("1"), json("1.00"), 0)
    checkComparison(build(_.appendFloat(-0.0f)), build(_.appendFloat(0.0f)), 0)
    checkComparison(build(_.appendDouble(-0.0)), build(_.appendDouble(0.0)), 0)
  }

  test("compare numbers at the limits of long and decimal precision") {
    checkOrder(
      json("-" + "9" * 38),
      build(_.appendLong(Long.MinValue)),
      build(_.appendDouble(Long.MinValue.toDouble)),
      build(_.appendLong(Long.MinValue + 1)),
      json("-1.2"), build(_.appendDouble(-1.2)),
      build(_.appendDouble(-1.1)), json("-1.1"),
      build(_.appendLong(Long.MaxValue)),
      json("9223372036854775808"),
      build(_.appendDouble(Long.MaxValue.toDouble)),
      json("9" * 37 + "8"), json("9" * 38))
  }

  test("fuzz: compare mixed numeric types against their exact decimal values") {
    fuzz { rand =>
      val n = rand.nextLong()
      val decimal = JBigDecimal.valueOf(n, rand.nextInt(VariantUtil.MAX_DECIMAL16_PRECISION + 1))
      val f = decimal.floatValue()
      val d = decimal.doubleValue()
      // Keep the rounded values close to the original so comparisons exercise rounding ties.
      val values = Seq(
        (build(_.appendLong(n)), JBigDecimal.valueOf(n), 0),
        (build(_.appendDecimal(decimal)), decimal, 0),
        (build(_.appendFloat(f)), new JBigDecimal(f.toDouble), 1),
        (build(_.appendDouble(d)), new JBigDecimal(d), 2))
      for ((left, x, xRank) <- values; (right, y, yRank) <- values) {
        val cmp = x.compareTo(y)
        val expected = if (cmp == 0) Integer.compare(xRank, yRank) else cmp
        withClue(s"${left.getType}($x) vs ${right.getType}($y): ") {
          checkComparison(left, right, expected)
        }
      }
    }
  }

  test("fuzz: compare numbers nested in arrays and objects") {
    fuzz { rand =>
      val x = rand.nextInt()
      val y = if (rand.nextBoolean()) x else rand.nextInt()
      var left = x.toString
      var right = s"$y.0"
      val depth = 2 + rand.nextInt(4)
      for (_ <- 0 until depth) {
        if (rand.nextBoolean()) {
          left = s"[0,$left]"
          right = s"[0.0,$right]"
        } else {
          left = s"""{"a":0,"b":$left}"""
          right = s"""{"b":$right,"a":0.0}"""
        }
      }
      withClue(s"$left vs $right: ") {
        checkComparison(json(left), json(right), Integer.compare(x, y))
      }
    }
  }

  test("fuzz: compare strings, binary values and UUIDs by unsigned bytes") {
    def compareBytes(x: Array[Byte], y: Array[Byte]): Int =
      Integer.signum(Arrays.compareUnsigned(x, y))

    fuzz { rand =>
      val prefix = rand.nextString(rand.nextInt(32))
      val x = prefix + rand.nextString(rand.nextInt(16))
      val y = prefix + rand.nextString(rand.nextInt(16))
      checkComparison(build(_.appendString(x)), build(_.appendString(y)),
        compareBytes(x.getBytes(StandardCharsets.UTF_8), y.getBytes(StandardCharsets.UTF_8)))

      val bytes = rand.nextBytes(rand.nextInt(32))
      val a = bytes ++ rand.nextBytes(rand.nextInt(16))
      val b = bytes ++ rand.nextBytes(rand.nextInt(16))
      checkComparison(build(_.appendBinary(a)), build(_.appendBinary(b)), compareBytes(a, b))

      val left = new UUID(rand.nextLong(), rand.nextLong())
      val high = if (rand.nextBoolean()) left.getMostSignificantBits else rand.nextLong()
      val right = new UUID(high, rand.nextLong())
      checkComparison(build(_.appendUuid(left)), build(_.appendUuid(right)),
        Integer.signum(left.toString.compareTo(right.toString)))
    }
  }

  test("different physical encodings of the same value compare as equal") {
    val one = json("1")
    val int8 = Array[Byte](VariantUtil.primitiveHeader(VariantUtil.INT8), 1, 0, 0, 0, 0, 0, 0, 0)
    checkComparison(one, new Variant(int8, one.getMetadata), 0)

    val shortString = build(_.appendString("a"))
    val longString = Array[Byte](
      VariantUtil.primitiveHeader(VariantUtil.LONG_STR), 1, 0, 0, 0, 'a'.toByte)
    checkComparison(shortString, new Variant(longString, shortString.getMetadata), 0)
  }

  test("a binary prefix sorts before a longer value") {
    def binary(bytes: Byte*): Variant = build(_.appendBinary(bytes.toArray))
    checkOrder(binary(), binary(1), binary(1, 0), binary(2))
  }

  test("compare strings by UTF-8 bytes across short and long encodings") {
    def string(s: String): Variant = build(_.appendString(s))
    // scalastyle:off nonascii
    checkOrder(string("a" * 63), string("a" * 64), string("b"),
      string("\uE000"), string("\uD800\uDC00"))
    // scalastyle:on nonascii
  }

  test("compare arrays by element and objects by key then value") {
    checkOrder(json("[]"), json("[1]"), json("[1, 2]"), json("[2]"))
    checkOrder(
      json("""{"a":[1]}"""),
      json("""{"a":[1],"b":0}"""),
      json("""{"a":[2]}"""),
      json("""{"b":0}"""))
    checkComparison(json("""{"a":1,"b":2}"""), json("""{"b":2,"a":1.0}"""), 0)
    checkOrder(
      json("""[{"a":1,"b":2},9]"""),
      json("""[{"a":1.0,"b":3},0]"""),
      json("""[{"a":1,"b":3},1]"""))
  }

  test("reject truncated payloads when comparing variants") {
    val values = Seq(
      json("1"), build(_.appendString("a")), build(_.appendString("a" * 64)),
      build(_.appendBinary(Array[Byte](1))), build(_.appendUuid(new UUID(0, 0))))
    values.foreach { value =>
      val truncated = new Variant(value.getValue.dropRight(1), value.getMetadata)
      val error = intercept[SparkRuntimeException] {
        Variant.compare(value, truncated)
      }
      assert(error.getCondition == "MALFORMED_VARIANT")
    }
  }

  test("reject an invalid object field count before allocating the fields") {
    val empty = json("{}")
    val bytes = new Array[Byte](1 + VariantUtil.U32_SIZE)
    bytes(0) = VariantUtil.objectHeader(true, 1, 1)
    VariantUtil.writeLong(bytes, 1, Int.MaxValue, VariantUtil.U32_SIZE)
    val error = intercept[SparkRuntimeException] {
      Variant.compare(new Variant(bytes, empty.getMetadata), empty)
    }
    assert(error.getCondition == "MALFORMED_VARIANT")
  }

  test("compare objects in UTF-8 key order even when stored in UTF-16 order") {
    def encodings(current: Variant): Seq[Variant] = {
      // Older Spark versions stored U+10000 before U+E000 and U+E001. Swap the last two
      // key IDs and offsets and keep the three one-byte values in place.
      val header = Array[Byte](VariantUtil.objectHeader(false, 1, 1), 3, 0, 2, 1, 0, 2, 1, 3)
      val legacy = new Variant(header ++ current.getValue.takeRight(3), current.getMetadata)
      checkComparison(legacy, current, 0)
      Seq(current, legacy)
    }

    // scalastyle:off nonascii
    val last = "\uD800\uDC00"
    val lower = encodings(json(s"""{"a":null,"\uE000":false,"$last":true}"""))
    val higherValue = encodings(json(s"""{"a":null,"\uE000":true,"$last":false}"""))
    val higherKey = encodings(json(s"""{"a":null,"\uE001":false,"$last":true}"""))
    // scalastyle:on nonascii
    for (x <- lower; y <- higherValue; z <- higherKey) {
      checkOrder(x, y, z)
    }
  }
}
