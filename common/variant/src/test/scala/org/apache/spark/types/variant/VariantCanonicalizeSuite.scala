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

import java.nio.charset.StandardCharsets

import scala.util.Random

import org.scalatest.funsuite.AnyFunSuite // scalastyle:ignore funsuite

import org.apache.spark.SparkRuntimeException
import org.apache.spark.types.variant.VariantUtil._

/**
 * Function-level tests of `VariantBuilder.canonicalize`: the `isCanonical` fast path, the
 * unconditional rebuild, malformed input and fuzzing. The canonical bytes that each encoding rule
 * produces are pinned at the expression level in `VariantExpressionSuite`.
 */
class VariantCanonicalizeSuite extends AnyFunSuite { // scalastyle:ignore funsuite
  private val emptyMetadata = Array[Byte](VERSION, 0, 0)
  private val nullValue = Array(primitiveHeader(NULL))

  private def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  private def utf8(value: String): Array[Byte] = value.getBytes(StandardCharsets.UTF_8)

  private def littleEndian(value: BigInt, width: Int): Array[Byte] =
    Array.tabulate(width)(index => ((value >> (8 * index)) & 0xff).toByte)

  private def concatenate(parts: Seq[Array[Byte]]): Array[Byte] =
    parts.iterator.flatMap(_.iterator).toArray

  private def integer(value: Long, typeInfo: Int = INT1, width: Int = 1): Array[Byte] =
    Array(primitiveHeader(typeInfo)) ++ littleEndian(BigInt(value), width)

  private def decimal(
      unscaled: String,
      scale: Int,
      typeInfo: Int,
      width: Int): Array[Byte] = {
    Array(primitiveHeader(typeInfo), scale.toByte) ++ littleEndian(BigInt(unscaled), width)
  }

  private def string(value: Array[Byte], longEncoding: Boolean = false): Array[Byte] = {
    if (longEncoding) {
      Array(primitiveHeader(LONG_STR)) ++ littleEndian(BigInt(value.length), 4) ++ value
    } else {
      Array(shortStrHeader(value.length)) ++ value
    }
  }

  // Metadata binary: header, key count, `keys.size + 1` offsets, then the key bytes.
  private def metadata(
      keys: Seq[Array[Byte]],
      offsetSize: Int = 1,
      flags: Int = 0): Array[Byte] = {
    val offsets = keys.scanLeft(0)((offset, key) => offset + key.length)
    bytes(metadataHeader(offsetSize) | flags) ++ littleEndian(BigInt(keys.size), offsetSize) ++
      concatenate(offsets.map(offset => littleEndian(BigInt(offset), offsetSize))) ++
      concatenate(keys)
  }

  private def dictionary(names: String*): Array[Byte] = metadata(names.map(utf8))

  // Array value: header, element count, `elements.size + 1` offsets, then the elements.
  private def array(
      elements: Seq[Array[Byte]],
      offsetSize: Int = 1,
      largeSize: Boolean = false): Array[Byte] = {
    val offsets = elements.scanLeft(0)((offset, element) => offset + element.length)
    Array(arrayHeader(largeSize, offsetSize)) ++
      littleEndian(BigInt(elements.size), if (largeSize) 4 else 1) ++
      concatenate(offsets.map(offset => littleEndian(BigInt(offset), offsetSize))) ++
      concatenate(elements)
  }

  // Object value from (key id, value bytes) pairs in field order. `physicalOrder` stores the values
  // in another order than the field list, which the spec allows.
  private def obj(
      fields: Seq[(Int, Array[Byte])],
      idSize: Int = 1,
      offsetSize: Int = 1,
      largeSize: Boolean = false,
      physicalOrder: Seq[Int] = Seq.empty): Array[Byte] = {
    val order = if (physicalOrder.isEmpty) fields.indices else physicalOrder
    val offsets = new Array[Int](fields.size)
    var dataSize = 0
    order.foreach { fieldIndex =>
      offsets(fieldIndex) = dataSize
      dataSize += fields(fieldIndex)._2.length
    }
    Array(objectHeader(largeSize, idSize, offsetSize)) ++
      littleEndian(BigInt(fields.size), if (largeSize) 4 else 1) ++
      concatenate(fields.map { case (keyId, _) => littleEndian(BigInt(keyId), idSize) }) ++
      concatenate((offsets.toSeq :+ dataSize).map(offset =>
        littleEndian(BigInt(offset), offsetSize))) ++
      concatenate(order.map(fieldIndex => fields(fieldIndex)._2))
  }

  private def assertBytes(actual: Array[Byte], expected: Array[Byte], label: String): Unit = {
    assert(actual.sameElements(expected),
      s"$label: expected ${expected.length} bytes, got ${actual.length} bytes; " +
        s"expected prefix ${expected.take(32).mkString(",")}, " +
        s"actual prefix ${actual.take(32).mkString(",")}")
  }

  // Canonicalize `input` and compare with the expected bytes. The input is canonical exactly when
  // it already has those bytes. The input bytes must not change.
  private def check(
      input: Variant,
      expectedValue: Array[Byte],
      expectedMetadata: Array[Byte] = emptyMetadata): Variant = {
    val canonicalInput = input.pos == 0 && input.value.sameElements(expectedValue) &&
      input.metadata.sameElements(expectedMetadata)
    val originalValue = input.value.clone()
    val originalMetadata = input.metadata.clone()
    assert(VariantBuilder.isCanonical(input) == canonicalInput)
    val actual = VariantBuilder.canonicalize(input)
    assert((actual eq input) == canonicalInput)
    assert(actual.pos == 0)
    assertBytes(actual.value, expectedValue, "canonical value")
    assertBytes(actual.metadata, expectedMetadata, "canonical metadata")
    assert(VariantBuilder.isCanonical(actual))
    assert(VariantBuilder.canonicalize(actual) eq actual)
    Seq(input, actual).foreach { source =>
      val rebuilt = VariantBuilder.doCanonicalize(source)
      assertBytes(rebuilt.value, expectedValue, "unconditional rebuild value")
      assertBytes(rebuilt.metadata, expectedMetadata, "unconditional rebuild metadata")
    }
    assertBytes(input.value, originalValue, "unchanged input value")
    assertBytes(input.metadata, originalMetadata, "unchanged input metadata")
    actual
  }

  private def checkError(condition: String)(body: => Any): Unit = {
    assert(intercept[SparkRuntimeException](body).getCondition == condition)
  }

  test("metadata helpers read every offset width and reject an overflowing dictionary size") {
    Seq((1, 0x01), (2, 0x41), (3, 0x81), (4, 0xc1)).foreach {
      case (width, header) =>
        // Keys "a" and "b" with a `width`-byte key count and offsets.
        val input = bytes(header) ++ littleEndian(BigInt(2), width) ++
          concatenate(Seq(0, 1, 2).map(offset => littleEndian(BigInt(offset), width))) ++
          bytes(97, 98)
        assert(metadataHeader(width) == header.toByte)
        assert(getMetadataOffsetSize(input) == width)
        assert(getMetadataNumKeys(input, width) == 2)
        assert(getMetadataStringStart(input, 2, width) == 1 + 4 * width)
        assert(getMetadataKey(input, 0) == "a")
        assert(getMetadataKey(input, 1) == "b")
    }
    // A key count near Int.MaxValue used to overflow the string start and return a wrong key.
    val forged = Array(metadataHeader(4)) ++ littleEndian(BigInt(Int.MaxValue - 1), 4) ++
      littleEndian(BigInt(0), 4) ++ littleEndian(BigInt(1), 4) ++ utf8("a")
    checkError("MALFORMED_VARIANT") { getMetadataKey(forged, 0) }
  }

  test("isCanonical rejects decreasing or out-of-bounds dictionary offsets") {
    val value = obj(Seq(0 -> integer(1), 1 -> integer(2), 2 -> integer(3)))
    assert(VariantBuilder.isCanonical(new Variant(value, dictionary("a", "b", "c"))))

    // Offsets [0, 2, 1, 3] decrease and [0, 4, 2, 3] exceed the last offset. [0, 4, 4, 3] would
    // reach the key comparison with an out-of-range slice if the bound were not checked.
    val decreasingOffsets = bytes(VERSION, 3, 0, 2, 1, 3) ++ utf8("abc")
    val outOfBoundsOffset = bytes(VERSION, 3, 0, 4, 2, 3) ++ utf8("abc")
    val outOfBoundsBeforeCompare = bytes(VERSION, 3, 0, 4, 4, 3) ++ utf8("abc")
    Seq(decreasingOffsets, outOfBoundsOffset, outOfBoundsBeforeCompare).foreach { invalidMetadata =>
      val variant = new Variant(value, invalidMetadata)
      assert(!VariantBuilder.isCanonical(variant))
      checkError("MALFORMED_VARIANT") { VariantBuilder.canonicalize(variant) }
    }
  }

  test("aliased nested values fail with the size limit") {
    // Robustness coverage for malformed input: stored bytes reach canonicalize without validation,
    // and 60 nested two-element arrays whose offsets both point at the same child reach 2^60
    // values from a few hundred bytes. Collecting the keys counts the values it reaches and gives
    // up at SIZE_LIMIT, so canonicalize fails instead of walking all of them.
    val nested = (0 until 60).foldLeft(integer(1)) { (child, _) =>
      Array(arrayHeader(false, 4)) ++ bytes(2) ++ littleEndian(BigInt(0), 4) ++
        littleEndian(BigInt(0), 4) ++ littleEndian(BigInt(child.length), 4) ++ child
    }
    val input = new Variant(nested, emptyMetadata)
    assert(!VariantBuilder.isCanonical(input))
    intercept[VariantSizeLimitException] { VariantBuilder.canonicalize(input) }
  }

  test("malformed structures fail with the documented error classes") {
    val malformed = Seq(
      // Scalars shorter than their header announces.
      new Variant(bytes(primitiveHeader(INT8), 0), emptyMetadata),
      new Variant(bytes(shortStrHeader(2), 97), emptyMetadata),
      new Variant(bytes(primitiveHeader(LONG_STR), 2, 0, 0, 0, 97),
        metadata(Seq.empty, 2)),
      new Variant(bytes(primitiveHeader(DECIMAL16), 0), emptyMetadata),
      // Decimal scale 39, and ten digits in a DECIMAL4.
      new Variant(decimal("1", 39, DECIMAL16, 16), emptyMetadata),
      new Variant(decimal("1000000000", 0, DECIMAL4, 4), emptyMetadata),
      // Containers whose child is truncated, uses a key the dictionary lacks, or lies outside the
      // value.
      new Variant(array(Seq(bytes(primitiveHeader(INT8), 0))), emptyMetadata),
      new Variant(obj(Seq(0 -> nullValue)), emptyMetadata),
      new Variant(bytes(arrayHeader(false, 1), 1, 5, 6, 0), emptyMetadata),
      // Metadata that is truncated, declares more key bytes than it has, has decreasing offsets,
      // or declares a dictionary larger than itself.
      new Variant(integer(1), bytes(1)),
      new Variant(obj(Seq(0 -> nullValue)), bytes(1, 1, 0)),
      new Variant(obj(Seq(0 -> nullValue)), bytes(1, 1, 0, 2, 97)),
      new Variant(obj(Seq(0 -> nullValue, 1 -> nullValue)), bytes(1, 2, 0, 2, 1, 97, 98)),
      new Variant(integer(1), bytes(0x41, 0, 4)),
      new Variant(integer(1), bytes(0xc1, 0xff, 0xff, 0xff, 0xff)))
    malformed.zipWithIndex.foreach { case (input, index) =>
      withClue(s"malformed case $index: ") {
        checkError("MALFORMED_VARIANT") { VariantBuilder.canonicalize(input) }
        checkError("MALFORMED_VARIANT") { VariantBuilder.doCanonicalize(input) }
      }
    }
    // isCanonical returns false when what it has read already rules the input out, and throws
    // when it has to decode malformed bytes.
    val truncated = new Variant(bytes(primitiveHeader(INT8), 0), emptyMetadata)
    assert(!VariantBuilder.isCanonical(truncated))
    checkError("MALFORMED_VARIANT") {
      VariantBuilder.isCanonical(new Variant(integer(1), bytes(1)))
    }
  }

  test("unsupported primitive types fail at the root and in containers") {
    // Both 17 and the largest primitive type ID are unsupported.
    for (typeInfo <- Seq(17, TYPE_INFO_MASK); offsetSize <- Seq(1, 2)) {
      val unknown = bytes(primitiveHeader(typeInfo))
      val inputs = Seq(
        "root" -> new Variant(unknown, metadata(Seq.empty, offsetSize)),
        "array" -> new Variant(array(Seq(integer(1), unknown)),
          metadata(Seq.empty, offsetSize)),
        "object" -> new Variant(obj(Seq(0 -> integer(1), 1 -> unknown)),
          metadata(Seq(utf8("a"), utf8("b")), offsetSize)))
      inputs.foreach { case (name, input) =>
        withClue(s"$name, typeInfo=$typeInfo, offsetSize=$offsetSize: ") {
          if (offsetSize == 1) {
            checkError("UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT") {
              VariantBuilder.isCanonical(input)
            }
          } else {
            // Non-minimal metadata widths force a rebuild before the unknown type is read.
            assert(!VariantBuilder.isCanonical(input))
          }
          checkError("UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT") { VariantBuilder.canonicalize(input) }
          checkError("UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT") { VariantBuilder.doCanonicalize(input) }
        }
      }
    }
  }

  private def assertSameVariant(actual: Variant, expected: Variant, label: String): Unit = {
    assertBytes(actual.value, expected.value, s"$label value")
    assertBytes(actual.metadata, expected.metadata, s"$label metadata")
  }

  // Re-encode `input` with the same meaning and random choices wherever the spec allows them: a
  // shuffled dictionary with unused keys, random count, id and offset widths, a shuffled physical
  // field order, wider integers and long-string headers. Other scalars are copied.
  private def randomizeBinaryEncoding(input: Variant, rand: Random): Variant = {
    def randomWidth(maxValue: Int): Int = {
      val minimumWidth = (1 to 4).find(width => maxValue.toLong < (1L << (8 * width))).get
      minimumWidth + rand.nextInt(5 - minimumWidth)
    }

    val numKeys = getMetadataNumKeys(input.metadata, getMetadataOffsetSize(input.metadata))
    val sourceKeys = (0 until numKeys).map(index => getMetadataKey(input.metadata, index))
    val unusedKeys = Seq.tabulate(rand.nextInt(4))(index => s"unused_$index")
    val keys = rand.shuffle((sourceKeys ++ unusedKeys).distinct)
    val keyIds = keys.zipWithIndex.toMap

    def encode(current: Variant): Array[Byte] = current.getType match {
      case Type.OBJECT =>
        val fields = (0 until current.objectSize()).map { index =>
          val field = current.getFieldAtIndex(index)
          keyIds(field.key) -> encode(field.value)
        }
        obj(fields,
          idSize = randomWidth(fields.map(_._1).maxOption.getOrElse(0)),
          offsetSize = randomWidth(fields.map(_._2.length).sum),
          largeSize = fields.size > U8_MAX || rand.nextBoolean(),
          physicalOrder = rand.shuffle(fields.indices.toVector))
      case Type.ARRAY =>
        val elements = (0 until current.arraySize()).map { index =>
          encode(current.getElementAtIndex(index))
        }
        array(elements, randomWidth(elements.map(_.length).sum),
          largeSize = elements.size > U8_MAX || rand.nextBoolean())
      case Type.LONG =>
        val number = current.getLong
        val encodings = Seq(INT1 -> 1, INT2 -> 2, INT4 -> 4, INT8 -> 8).filter {
          case (_, width) => BigInt(number).bitLength < 8 * width
        }
        val (typeInfo, width) = encodings(rand.nextInt(encodings.size))
        integer(number, typeInfo, width)
      case Type.STRING =>
        val payload = utf8(current.getString)
        string(payload, longEncoding = payload.length > MAX_SHORT_STR_SIZE || rand.nextBoolean())
      case _ => current.getValue
    }

    val value = encode(input)
    val keyBytes = keys.map(utf8)
    val offsetSize = randomWidth(math.max(keys.size, keyBytes.map(_.length).sum))
    new Variant(value, metadata(keyBytes, offsetSize))
  }

  test("fuzz: equivalent random encodings canonicalize to the same bytes") {
    // Two parses of the same random value, rendered with shuffled fields and different number
    // spellings, must canonicalize to the same bytes, as must a plain appendVariant copy.
    import VariantCanonicalizeSuite.{generate, render}
    (0 until 300).foreach { iteration =>
      val seed = 0xC0FFEEL + iteration
      val rand = new Random(seed)
      val tree = generate(rand, 2 + rand.nextInt(4))
      val first = VariantBuilder.parseJson(render(tree, rand), false)
      val second = VariantBuilder.parseJson(render(tree, rand), false)
      withClue(s"seed=$seed: ") {
        val canonical = VariantBuilder.canonicalize(first)
        assertSameVariant(VariantBuilder.canonicalize(second), canonical, "second encoding")
        assert(VariantBuilder.isCanonical(canonical))
        assertSameVariant(VariantBuilder.doCanonicalize(canonical), canonical, "rebuild")
        if (VariantBuilder.isCanonical(first)) {
          assertSameVariant(VariantBuilder.doCanonicalize(first), first, "canonical input")
        }
        val builder = new VariantBuilder(false)
        builder.appendVariant(first)
        val copy = builder.result()
        assert(isValidVariant(copy.value, copy.metadata))
        assertSameVariant(VariantBuilder.canonicalize(copy), canonical, "appendVariant copy")
      }
    }
  }

  test("fuzz: binary widths dictionaries and value layouts canonicalize to the same bytes") {
    // Random re-encodings of one value must canonicalize to the canonical bytes of that value.
    import VariantCanonicalizeSuite.{generate, render}
    (0 until 300).foreach { iteration =>
      val seed = 0xB1A4EEL + iteration
      val rand = new Random(seed)
      val tree = generate(rand, 2 + rand.nextInt(4))
      val source = VariantBuilder.parseJson(render(tree, rand), false)
      val canonical = VariantBuilder.canonicalize(source)
      (0 until 3).foreach { encodingIndex =>
        withClue(s"seed=$seed encoding=$encodingIndex: ") {
          val input = randomizeBinaryEncoding(source, rand)
          assert(isValidVariant(input.value, input.metadata))
          check(input, canonical.value, canonical.metadata)
        }
      }
    }
  }
}

// Random values for the fuzz test. Each value is rendered to JSON twice, with object fields
// shuffled and numbers spelled differently, so the two parses differ in bytes but not in meaning.
object VariantCanonicalizeSuite {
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
