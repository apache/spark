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
import java.time.ZoneOffset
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
    def show(v: Variant): String = s"${v.getType}(${v.toJson(ZoneOffset.UTC)})"

    withClue(s"${show(left)} vs ${show(right)}: ") {
      val result = Variant.compare(left, right)
      assert(Integer.signum(result) == expected)

      val a = VariantBuilder.canonicalize(left)
      val b = VariantBuilder.canonicalize(right)
      val sameBytes = a.getValue.sameElements(b.getValue) &&
        a.getMetadata.sameElements(b.getMetadata)
      assert((result == 0) == sameBytes)
    }
  }

  private def checkOrder(values: Variant*): Unit = {
    for (i <- values.indices; j <- values.indices) {
      withClue(s"Comparing values at indices $i and $j: ") {
        checkComparison(values(i), values(j), Integer.compare(i, j))
      }
    }
  }

  private def compareBytes(x: Array[Byte], y: Array[Byte]): Int =
    Integer.signum(Arrays.compareUnsigned(x, y))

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

  test("compare mixed numeric types against their exact decimal values") {
    val rand = new Random()
    for (_ <- 0 until 300) {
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
        checkComparison(left, right, expected)
      }
    }
  }

  test("compare nested numbers after equivalent random variants") {
    import VariantCompareSuite.{generate, render}
    val rand = new Random()
    for (_ <- 0 until 300) {
      val tree = generate(rand, 2 + rand.nextInt(4))
      val left = render(tree, rand)
      val right = render(tree, rand)
      checkComparison(json(left), json(right), 0)

      val x = rand.nextInt()
      val y = if (rand.nextBoolean()) x else rand.nextInt()
      checkComparison(
        json(s"""[{"a":$left,"b":$x}]"""),
        json(s"""[{"b":$y.0,"a":$right}]"""),
        Integer.compare(x, y))
    }
  }

  test("compare strings with a shared prefix by unsigned UTF-8 bytes") {
    val rand = new Random()
    for (_ <- 0 until 300) {
      val prefix = rand.nextString(rand.nextInt(32))
      val x = prefix + rand.nextString(rand.nextInt(16))
      val y = prefix + rand.nextString(rand.nextInt(16))
      checkComparison(build(_.appendString(x)), build(_.appendString(y)),
        compareBytes(x.getBytes(StandardCharsets.UTF_8), y.getBytes(StandardCharsets.UTF_8)))
    }
  }

  test("compare binary values with a shared prefix by unsigned bytes") {
    val rand = new Random()
    for (_ <- 0 until 300) {
      val prefix = rand.nextBytes(rand.nextInt(32))
      val x = prefix ++ rand.nextBytes(rand.nextInt(16))
      val y = prefix ++ rand.nextBytes(rand.nextInt(16))
      checkComparison(build(_.appendBinary(x)), build(_.appendBinary(y)), compareBytes(x, y))
    }
  }

  test("compare UUIDs in the same order as their hexadecimal strings") {
    val rand = new Random()
    for (_ <- 0 until 300) {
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

object VariantCompareSuite {
  private sealed trait FuzzValue
  private case class FuzzObject(fields: Seq[(String, FuzzValue)]) extends FuzzValue
  private case class FuzzArray(elements: Seq[FuzzValue]) extends FuzzValue
  private case class FuzzScalar(spellings: Seq[String]) extends FuzzValue

  // scalastyle:off nonascii
  private val fuzzKeys = Seq("", "a", "b", "z", "key", "\u00e9", "\ue000", "\ud800\udc00")
  private val fuzzStrings =
    Seq("", "x", "hello", "y" * 70, "\u00e9t\u00e9", "\ud800\udc00" * 20)
  // scalastyle:on nonascii

  private def generate(rand: Random, depth: Int): FuzzValue = {
    if (depth <= 0) {
      generateScalar(rand)
    } else {
      rand.nextInt(6) match {
        case 0 => generateScalar(rand)
        case 1 | 2 => FuzzArray(Seq.fill(1 + rand.nextInt(3))(generate(rand, depth - 1)))
        case _ => FuzzObject(rand.shuffle(fuzzKeys).take(1 + rand.nextInt(3))
          .map(key => key -> generate(rand, depth - 1)))
      }
    }
  }

  private def generateScalar(rand: Random): FuzzValue = rand.nextInt(10) match {
    case 0 => FuzzScalar(Seq(rand.nextBoolean().toString))
    case 1 => FuzzScalar(Seq("null"))
    case 2 => FuzzScalar(Seq("\"" + fuzzStrings(rand.nextInt(fuzzStrings.size)) + "\""))
    case 3 =>
      val n = rand.nextInt(200) - 100
      FuzzScalar(Seq(s"$n", s"$n.0", s"$n.00"))
    case 4 =>
      val n = (rand.nextInt(200) - 100) * 100003
      FuzzScalar(Seq(s"$n", s"$n.0", s"$n.000"))
    case 5 =>
      val n = rand.nextInt(99) + 1
      FuzzScalar(Seq(s"$n.5", s"$n.50", s"$n.500"))
    case 6 => FuzzScalar(Seq("100000000000000000000", "100000000000000000000.0"))
    case 7 =>
      val doubles = Seq(Seq("1.5e0", "15e-1"), Seq("-0e0", "0e0"), Seq("2.5e2", "250e0"))
      FuzzScalar(doubles(rand.nextInt(doubles.size)))
    case 8 => FuzzObject(Seq.empty)
    case _ => FuzzArray(Seq.empty)
  }

  private def render(value: FuzzValue, rand: Random): String = value match {
    case FuzzObject(fields) =>
      rand.shuffle(fields).map { case (key, field) => "\"" + key + "\":" + render(field, rand) }
        .mkString("{", ",", "}")
    case FuzzArray(elements) => elements.map(render(_, rand)).mkString("[", ",", "]")
    case FuzzScalar(spellings) => spellings(rand.nextInt(spellings.size))
  }
}
