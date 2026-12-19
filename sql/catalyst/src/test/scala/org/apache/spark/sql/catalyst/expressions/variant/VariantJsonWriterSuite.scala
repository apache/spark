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

package org.apache.spark.sql.catalyst.expressions.variant

import java.io.{CharArrayWriter, StringWriter}
import java.lang.management.ManagementFactory
import java.math.BigDecimal
import java.nio.charset.StandardCharsets.UTF_8
import java.time.{ZoneId, ZoneOffset}
import java.util.{ArrayList, Arrays, UUID}
import java.util.concurrent.{ConcurrentLinkedQueue, FutureTask}
import java.util.concurrent.atomic.AtomicReference

import scala.jdk.CollectionConverters._
import scala.util.{Random, Try}

import com.sun.management.ThreadMXBean

import org.apache.spark.{SparkFunSuite, SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.catalyst.expressions.json.{BoundedCharArrayWriter, JsonObjectEvaluator, StructsToJsonEvaluator}
import org.apache.spark.sql.catalyst.json.{JacksonGenerator, JSONOptions}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.types.variant.{ChunkedUtf8Writer, Variant, VariantBuilder, VariantJsonWriter, VariantUtil}
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}
import org.apache.spark.util.SizeEstimator

// The tests check text with chars outside ASCII, written as Unicode escapes.
// scalastyle:off nonascii
/**
 * `VariantJsonWriter` and `ChunkedUtf8Writer` produce the same text and errors as
 * `Variant.toJson`, and `to_json` and casts of variants return the same values with
 * `spark.sql.variant.incrementalJsonWriter.enabled` on and off.
 */
class VariantJsonWriterSuite extends SparkFunSuite with ExpressionEvalHelper {
  private val flag = SQLConf.VARIANT_INCREMENTAL_JSON_WRITER_ENABLED.key
  private val zones = Seq(ZoneOffset.UTC, ZoneId.of("America/Los_Angeles"),
    ZoneId.of("Asia/Kolkata"), ZoneId.of("Pacific/Chatham"))
  private val reusedWriter = new VariantJsonWriter()
  // Text up to this many chars stays in ChunkedUtf8Writer's char buffer; longer text streams.
  private val shortChars = ChunkedUtf8Writer.SHORT_TEXT_CHARS
  private val pastShort = shortChars + 904

  private def assertSameJson(v: Variant, clue: => String): Unit = zones.foreach { zone =>
    val expected = v.toJson(zone)
    val bytes = reusedWriter.toJsonUtf8(v, zone)
    if (!Arrays.equals(bytes, expected.getBytes(UTF_8))) {
      fail(s"toJsonUtf8 differs for $clue in $zone: ${new String(bytes, UTF_8)} vs $expected")
    }
    val out = new StringWriter()
    reusedWriter.write(v, zone, out)
    if (out.toString != expected) {
      fail(s"write differs for $clue in $zone: $out vs $expected")
    }
  }

  private def scalar(append: VariantBuilder => Unit): Variant = {
    val builder = new VariantBuilder(false)
    append(builder)
    builder.result()
  }

  private def objectWithKey(key: String): Variant = {
    val builder = new VariantBuilder(false)
    val start = builder.getWritePos
    val fields = new ArrayList[VariantBuilder.FieldEntry]()
    fields.add(new VariantBuilder.FieldEntry(key, builder.addKey(key), builder.getWritePos - start))
    builder.appendLong(1)
    builder.finishWritingObject(start, fields)
    builder.result()
  }

  private def parse(json: String): Variant = VariantBuilder.parseJson(json, false)

  // An array of `rows` objects with escaped, numeric, nested and (optionally) non-Latin-1 values.
  private def document(rows: Int, nonLatin1: Boolean): String = {
    val suffix = if (nonLatin1) " \u20ac" else " e"
    (0 until rows).map { i =>
      s"""{"id":$i,"name":"customer ${i % 977}$suffix","attributes":{"active":true,""" +
        s""""score":${i * 0.25},"labels":["a","b"]},"note":"line\\n\\"quoted\\"\\ttab"}"""
    }.mkString("""{"rows":[""", ",", "]}")
  }

  private def allocatedBytes(f: => Any): Long = {
    val bean = ManagementFactory.getThreadMXBean.asInstanceOf[ThreadMXBean]
    if (!bean.isThreadAllocatedMemoryEnabled) bean.setThreadAllocatedMemoryEnabled(true)
    val threadId = Thread.currentThread().threadId
    val before = bean.getThreadAllocatedBytes(threadId)
    f
    bean.getThreadAllocatedBytes(threadId) - before
  }

  private def castArgs(enabled: Boolean, zone: ZoneId = ZoneOffset.UTC): VariantCastArgs =
    VariantCastArgs(failOnError = true, zoneStr = None, zoneId = zone, incrementalJson = enabled)

  private def jsonArray(e: Expression): Expression =
    JsonArray(Seq(e), Seq(false), Seq(false), JsonConstructorNullBehavior.Null, StringType)

  private def jsonObject(members: (String, Expression)*): Expression = JsonObjectExpr(
    members.map { case (k, v) => (Literal(k): Expression, v) }, members.map(_ => false),
    members.map(_ => false))

  // {"a": <100000 chars>, "b": 1} whose second key id is out of the dictionary: writing it fails
  // after the first field, which is far longer than the generators' buffers, so part of it has
  // reached the writer by then.
  private lazy val (goodObject, badObject) = {
    val good = parse(s"""{"a":"${"x" * 100000}","b":1}""")
    val bad = good.getValue.clone()
    bad(3) = 5
    (good, new Variant(bad, good.getMetadata))
  }

  test("VariantJsonWriter writes documents, and a variant inside its value, as toJson does") {
    val docs = Seq("{}", "[]", "[[[]]]",
      """{"a":{"b":[1,2,{"c":null}]},"d":""" + "\"\\u0000\\u001f\"}",
      document(50, nonLatin1 = true), document(3000, nonLatin1 = false))
    docs.foreach(d => assertSameJson(parse(d), s"document of ${d.length} chars"))
    assertSameJson(parse(docs(3)).getFieldByKey("a"), "nested object")
  }

  test("VariantJsonWriter escapes every BMP char in strings and keys as toJson does") {
    (0 to 0xFFFF).foreach { c =>
      val s = "a" + c.toChar + "b"
      assertSameJson(scalar(_.appendString(s)), s"string U+${Integer.toHexString(c)}")
      assertSameJson(objectWithKey(s), s"key U+${Integer.toHexString(c)}")
    }
  }

  test("VariantJsonWriter matches toJson for supplementary chars and long strings") {
    Seq(0x10000, 0x1F600, 0x10FFFF).foreach { cp =>
      val s = new String(Character.toChars(cp))
      assertSameJson(scalar(_.appendString(s + "x" + s)), s"code point $cp")
      assertSameJson(objectWithKey(s), s"key code point $cp")
    }
    Seq(0, 1, 63, 64, 65, 255, 256, 257, 2047, 2048, 2049, 4096, 70000).foreach { n =>
      val s = (0 until n).map { i =>
        if (i % 97 == 0) '\n' else if (i % 89 == 0) '\u00e9' else if (i % 83 == 0) '"'
        else ('a' + i % 26).toChar
      }.mkString
      assertSameJson(scalar(_.appendString(s)), s"string of $n chars")
      assertSameJson(scalar(_.appendString(s.replace('\u00e9', 'e'))), s"ASCII string of $n")
    }
    val emoji = new String(Character.toChars(0x1F600))
    Seq(2044, 2045, 2046, 2047, 4093).foreach { n =>
      assertSameJson(scalar(_.appendString("x" * n + emoji + "y")), s"emoji after $n chars")
    }
  }

  test("VariantJsonWriter matches toJson for every scalar type in several time zones") {
    Seq(0.0, -0.0, 0.1, 1e-7, 1e21, Double.MinPositiveValue, Double.MaxValue, Double.NaN,
      Double.PositiveInfinity, Double.NegativeInfinity).foreach { d =>
      assertSameJson(scalar(_.appendDouble(d)), s"double $d")
    }
    Seq(0f, -0f, 0.1f, 1e-7f, 3.4e38f, Float.NaN, Float.NegativeInfinity).foreach { f =>
      assertSameJson(scalar(_.appendFloat(f)), s"float $f")
    }
    Seq("0", "-1.50", "100000000000000000000", "0.000000000001", "12345678901234567890.123")
      .foreach { d =>
        assertSameJson(scalar(_.appendDecimal(new BigDecimal(d))), s"decimal $d")
      }
    Seq(0L, -1L, Long.MinValue, Long.MaxValue, 127L, 128L, 40000L).foreach { l =>
      assertSameJson(scalar(_.appendLong(l)), s"long $l")
    }
    Seq(0, -1, 19000, -719528, 2932896).foreach { d =>
      assertSameJson(scalar(_.appendDate(d)), s"date $d")
    }
    val random = new Random(42)
    (0 until 500).foreach { _ =>
      val micros = random.nextLong() % 253402300799999999L
      assertSameJson(scalar(_.appendTimestamp(micros)), s"timestamp $micros")
      assertSameJson(scalar(_.appendTimestampNtz(micros)), s"timestamp_ntz $micros")
    }
    assertSameJson(scalar(_.appendBinary(Array[Byte](0, 1, 2, -1))), "binary")
    assertSameJson(scalar(_.appendUuid(UUID.fromString("123e4567-e89b-12d3-a456-426614174000"))),
      "uuid")
    assertSameJson(scalar(_.appendNull()), "null")
    assertSameJson(scalar(_.appendBoolean(true)), "true")
    assertSameJson(scalar(_.appendBoolean(false)), "false")
  }

  test("VariantJsonWriter matches toJson for variants nested deeper than Jackson's limits") {
    // parse_json cannot build these (Jackson's read limit is 1000 levels), but other writers of
    // variant data can, and toJson has no depth limit of its own. On a 1 MiB stack both toJson and
    // the writer reach only about 1000-1100 levels before the JIT compiles them (3000-4000 after),
    // so this runs on a thread with a large stack to test the generator's limit alone.
    def nested(builder: VariantBuilder, depth: Int): Unit = {
      val start = builder.getWritePos
      if (depth == 0) {
        builder.appendLong(1)
      } else if (depth % 2 == 0) {
        val offsets = new ArrayList[Integer]()
        offsets.add(0)
        nested(builder, depth - 1)
        builder.finishWritingArray(start, offsets)
      } else {
        val fields = new ArrayList[VariantBuilder.FieldEntry]()
        fields.add(new VariantBuilder.FieldEntry("k", builder.addKey("k"), 0))
        nested(builder, depth - 1)
        builder.finishWritingObject(start, fields)
      }
    }
    var failure: Option[Throwable] = None
    val thread = new Thread(null, () => {
      try {
        val builder = new VariantBuilder(false)
        nested(builder, 1100)
        assertSameJson(builder.result(), "1100 levels")
      } catch {
        case e: Throwable => failure = Some(e)
      }
    }, "deep-variant", 64L << 20)
    thread.start()
    thread.join()
    failure.foreach(throw _)
  }

  private def typeSamples: Seq[Variant] = {
    Seq(parse("{}"), parse("[]"), scalar(_.appendNull()),
      scalar(_.appendBoolean(true)), scalar(_.appendLong(1)), scalar(_.appendString("s")),
      scalar(_.appendDouble(1.5)), scalar(_.appendDecimal(new BigDecimal("1.5"))),
      scalar(_.appendDate(1)), scalar(_.appendTimestamp(1)), scalar(_.appendTimestampNtz(1)),
      scalar(_.appendFloat(1.5f)), scalar(_.appendBinary(Array[Byte](1))),
      scalar(_.appendUuid(UUID.fromString("123e4567-e89b-12d3-a456-426614174000"))))
  }

  test("every variant type has a case, so a type added later fails here first") {
    val samples = typeSamples
    assert(samples.map(_.getType).toSet == VariantUtil.Type.values().toSet)
    samples.foreach(v => assertSameJson(v, v.getType.toString))
  }

  test("a malformed variant fails with the same error as toJson") {
    def outcome(f: => String): String = try {
      "OK " + f
    } catch {
      case e: SparkRuntimeException =>
        s"ERROR ${e.getCondition} ${e.getSqlState} ${e.getMessageParameters}"
      case e: Exception => s"ERROR ${e.getClass.getName}: ${e.getMessage}"
    }
    val random = new Random(7)
    var failures = 0
    // The last document's empty objects and arrays, once mutated, reach the casts' check for an
    // empty container with malformed headers and counts.
    Seq(document(5, nonLatin1 = true), document(5, nonLatin1 = false),
      """{"a":{"b":[1,2,{"c":null}]},"d":"x"}""", """{"e":{},"f":[],"g":[{},[[]]]}""")
      .foreach { json =>
      val base = parse(json)
      (0 until 20000).foreach { _ =>
        val value = base.getValue.clone()
        val metadata = base.getMetadata.clone()
        (0 to random.nextInt(3)).foreach { _ =>
          if (random.nextBoolean()) {
            value(random.nextInt(value.length)) = random.nextInt(256).toByte
          } else {
            metadata(random.nextInt(metadata.length)) = random.nextInt(256).toByte
          }
        }
        // Mutations the Variant constructor itself rejects never reach either writer.
        Try(new Variant(value, metadata)).foreach { v =>
          val expected = outcome(v.toJson(ZoneOffset.UTC))
          if (expected.startsWith("ERROR")) failures += 1
          assert(outcome(new String(reusedWriter.toJsonUtf8(v, ZoneOffset.UTC), UTF_8)) ==
            expected)
          assert(outcome {
            val out = new StringWriter()
            reusedWriter.write(v, ZoneOffset.UTC, out)
            out.toString
          } == expected)
          // So do the casts' helpers, which choose between toJson and the thread's writer.
          Seq(true, false).foreach { enabled =>
            assert(outcome(
              VariantGet.toJsonUTF8String(v, ZoneOffset.UTC, enabled).toString) == expected)
            assert(outcome(VariantGet.toJsonString(
              new VariantVal(value, metadata), ZoneOffset.UTC, enabled)) == expected)
          }
        }
      }
    }
    assert(failures > 1000, "the fuzz should produce malformed variants")
  }

  test("ChunkedUtf8Writer matches String.getBytes for text written in pieces") {
    val random = new Random(11)
    val writer = new ChunkedUtf8Writer()
    (0 until 20000).foreach { iteration =>
      val length = iteration % 1000 match {
        case 0 => 1 << 20
        case k if k % 50 == 0 => shortChars - 100 + random.nextInt(200)
        case _ => random.nextInt(300)
      }
      val chars = Array.fill(length) {
        random.nextInt(10) match {
          case k if k < 5 => random.nextInt(0x80).toChar
          case k if k < 7 => (0x80 + random.nextInt(0x780)).toChar
          case 7 => (0xD800 + random.nextInt(0x800)).toChar
          case _ => random.nextInt(0x10000).toChar
        }
      }
      val text = new String(chars)
      var i = 0
      while (i < length) {
        val end = math.min(length, i + 1 + random.nextInt(length / 3 + 1))
        random.nextInt(3) match {
          case 0 => writer.write(chars, i, end - i)
          case 1 => writer.write(text, i, end - i)
          case _ => (i until end).foreach(j => writer.write(chars(j)))
        }
        i = end
      }
      assert(Arrays.equals(writer.toByteArrayAndReset(), text.getBytes(UTF_8)))
    }
  }

  test("ChunkedUtf8Writer.reset drops the text and a pending high surrogate") {
    val writer = new ChunkedUtf8Writer()
    // Short text stays in chars. Longer text starts streaming: the writer has encoded its first
    // `shortChars` chars, and the final high surrogate waits in its short-text buffer for a char to
    // pair with. Either way a low surrogate written after reset() must not pair with it.
    Seq(8, pastShort).foreach { n =>
      Seq(" kept", "y" * pastShort).foreach { tail =>
        writer.write("x" * n + 0xD83D.toChar)
        writer.reset()
        writer.write(s"${0xDE00.toChar}$tail")
        assert(new String(writer.toByteArrayAndReset(), UTF_8) == "?" + tail,
          s"$n chars before reset, ${tail.length} after")
      }
    }
  }

  test("ChunkedUtf8Writer ends each text before reusing its encoder and output buffers") {
    val writer = new ChunkedUtf8Writer()
    val high = 0xD83D.toChar
    val low = 0xDE00.toChar
    for (asString <- Seq(false, true); iteration <- 0 until 3) {
      val texts = Seq("x" * pastShort + high, s"$low${"y" * pastShort}", "short",
        "z" * (2 * shortChars))
      texts.foreach { text =>
        writer.write(text)
        if (asString) {
          assert(writer.toStringAndReset() == new String(text.getBytes(UTF_8), UTF_8))
        } else {
          val bytes = writer.toByteArrayAndReset()
          writer.write("another row" * 4000)
          writer.toByteArrayAndReset()
          assert(Arrays.equals(bytes, text.getBytes(UTF_8)), s"iteration $iteration")
        }
      }
    }
  }

  test("ChunkedUtf8Writer fails text over its byte limit without an OutOfMemoryError") {
    val writer = new ChunkedUtf8Writer(5000)
    // Short text kept as chars, text past the limit at the end, and text past it while writing.
    Seq("\u20ac" * 2000, "a" * 5500, "a" * (shortChars + 20000)).foreach { text =>
      val e = intercept[SparkUnsupportedOperationException] {
        writer.write(text)
        writer.toByteArrayAndReset()
      }
      checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.UTF8_BYTES", sqlState = "54000",
        parameters = Map("sizeLimit" -> "5000"))
      writer.reset()
      writer.write("a" * 4999)
      assert(writer.toByteArrayAndReset().length == 4999, s"after ${text.length} chars")
    }
  }

  test("ChunkedUtf8Writer returns streamed text at its byte limit and fails one byte past it") {
    // Limits above the short-text bound, so the text streams through the encoder into byte chunks,
    // where the limit is checked: ASCII, 2-byte chars across several chunks, and a limit that the
    // chunks of a new writer fill exactly. The second round reuses the writer after its failures,
    // starting with the byte chunk it kept.
    for ((limit, unit) <- Seq(40000 -> "a", 80000 -> "\u00e9", 65536 -> "b")) {
      val text = unit * (limit / unit.getBytes(UTF_8).length)
      assert(text.length > shortChars && text.getBytes(UTF_8).length == limit, s"limit $limit")
      val writer = new ChunkedUtf8Writer(limit)
      (0 until 2).foreach { round =>
        val clue = s"limit $limit, round $round"
        writer.write(text)
        assert(Arrays.equals(writer.toByteArrayAndReset(), text.getBytes(UTF_8)), clue)
        writer.write(text)
        assert(writer.toStringAndReset() == text, clue)
        Seq[ChunkedUtf8Writer => Any](_.toByteArrayAndReset(), _.toStringAndReset()).foreach {
          take =>
            val e = intercept[SparkUnsupportedOperationException] {
              writer.write(text + "x")
              take(writer)
            }
            checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.UTF8_BYTES",
              sqlState = "54000", parameters = Map("sizeLimit" -> limit.toString))
            writer.reset()
            writer.write("ok")
            assert(writer.toStringAndReset() == "ok", clue)
        }
      }
    }
  }

  test("ChunkedUtf8Writer keeps bounded reusable scratch after complete and aborted texts") {
    val writer = new ChunkedUtf8Writer()
    val initial = writer.retainedBytes()
    // 64 KiB of chars, 4 KiB of encoder output and at most 64 KiB for the next byte chunk.
    val maxRetained = 2 * shortChars + (4 << 10) + ChunkedUtf8Writer.MAX_RETAINED_CHUNK_BYTES
    assert(maxRetained <= (132 << 10))
    writer.write("x" * (4 << 20))
    assert(writer.toByteArrayAndReset().length == (4 << 20))
    assert(writer.retainedBytes() <= maxRetained)
    // A chunk within the bound, for a text past the short-text buffer, is kept for the next text.
    val medium = shortChars + 8000
    writer.write("y" * medium)
    assert(writer.toByteArrayAndReset().length == medium)
    val mediumRetained = writer.retainedBytes()
    assert(mediumRetained > initial && mediumRetained <= maxRetained)
    writer.write("y" * medium)
    writer.toByteArrayAndReset()
    assert(writer.retainedBytes() == mediumRetained)
    // The entire bounded short-text buffer is reusable, including more than 2048 chars.
    val small = new ChunkedUtf8Writer()
    small.write("s" * 1500)
    assert(small.toByteArrayAndReset().length == 1500)
    assert(small.retainedBytes() == initial - 2 * 256 + 2 * 1500)
    small.write("s" * 3000)
    assert(small.toByteArrayAndReset().length == 3000)
    assert(small.retainedBytes() == initial - 2 * 256 + 2 * 3000)
    // 30000 chars still fit the short-text buffer, without streaming, and it keeps them.
    small.write("s" * 30000)
    assert(small.toByteArrayAndReset().length == 30000)
    assert(small.retainedBytes() == initial - 2 * 256 + 2 * 30000)
    // 40000 ASCII chars stream, and their byte chunk is kept for the next text of that size.
    small.write("t" * 40000)
    assert(small.toByteArrayAndReset().length == 40000)
    val retained40000 = small.retainedBytes()
    assert(retained40000 >= 2 * 32768 + 40000, s"$retained40000 bytes kept")
    small.write("t" * 40000)
    assert(small.toByteArrayAndReset().length == 40000)
    assert(small.retainedBytes() == retained40000)
    writer.write("z" * 300000)
    writer.reset()
    assert(writer.retainedBytes() <= maxRetained)
  }

  test("ChunkedUtf8Writer grows its short-text buffer, so a writer for small text stays small") {
    // Text across each growth step of the buffer, written in pieces to fresh writers through
    // each write method.
    val random = new Random(5)
    val ns = Seq(1, 255, 256, 257, 511, 513, 1025, 2049, 4095, 4096, 4097, 16385, shortChars - 1,
      shortChars, shortChars + 1)
    for (n <- ns; mode <- 0 until 3) {
      val text = (0 until n).map(i => if (i % 7 == 0) '\u20ac' else ('a' + i % 26).toChar).mkString
      val chars = text.toCharArray
      val writer = new ChunkedUtf8Writer()
      var i = 0
      while (i < n) {
        val end = math.min(n, i + 1 + random.nextInt(300))
        mode match {
          case 0 => writer.write(text, i, end - i)
          case 1 => writer.write(chars, i, end - i)
          case _ => (i until end).foreach(j => writer.write(chars(j)))
        }
        i = end
      }
      assert(Arrays.equals(writer.toByteArrayAndReset(), text.getBytes(UTF_8)), s"$n chars, $mode")
    }
    def writeSmall(): Unit = (0 until 1000).foreach { _ =>
      val writer = new ChunkedUtf8Writer()
      writer.write("""{"a":1}""")
      writer.toByteArrayAndReset()
    }
    writeSmall()
    val perWriter = allocatedBytes(writeSmall()) / 1000
    assert(perWriter < 2048, s"$perWriter bytes per writer")
  }

  test("ChunkedUtf8Writer.toStringAndReset returns the text written, with the same byte limit") {
    // Around the short-text limit and long text, each ending in a surrogate pair split between
    // two writes; a reused writer starts clean after each text.
    val emoji = new String(Character.toChars(0x1F600))
    val writer = new ChunkedUtf8Writer()
    for (n <- Seq(0, 1, shortChars - 2, shortChars - 1, shortChars, shortChars + 1,
        shortChars + 9000, 1 << 20)) {
      val text = ("a\u00e9\u20ac" * (n / 3 + 1)).take(n) + emoji
      writer.write(text, 0, n + 1)
      writer.write(text, n + 1, 1)
      assert(writer.toStringAndReset() == text, s"$n chars")
      writer.write("next")
      assert(writer.toStringAndReset() == "next", s"after $n chars")
    }
    val limited = new ChunkedUtf8Writer(5000)
    // Short text over the limit (6000 bytes in 2000 chars), long text over it, and text at it.
    Seq("\u20ac" * 2000, "a" * (shortChars + 1)).foreach { text =>
      val e = intercept[SparkUnsupportedOperationException] {
        limited.write(text)
        limited.toStringAndReset()
      }
      checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.UTF8_BYTES", sqlState = "54000",
        parameters = Map("sizeLimit" -> "5000"))
      limited.reset()
      limited.write("ok")
      assert(limited.toStringAndReset() == "ok")
    }
    Seq("\u20ac" * 1666, "a" * 4999).foreach { text =>
      limited.write(text)
      assert(limited.toStringAndReset() == text)
    }
  }

  test("ChunkedUtf8Writer matches String.getBytes around its short-text bound") {
    // Text that ends in a surrogate pair or a lone high surrogate, just under, at and over the
    // short-text bound, written at once and in two pieces.
    val writer = new ChunkedUtf8Writer()
    val tails = Seq(new String(Character.toChars(0x1F600)), 0xD83D.toChar.toString)
    for (n <- Seq(shortChars - 1, shortChars, shortChars + 1); tail <- tails;
        split <- Seq(0, n / 2)) {
      val text = ("a\u00e9" * n).take(n - tail.length) + tail
      writer.write(text, 0, split)
      writer.write(text, split, n - split)
      assert(Arrays.equals(writer.toByteArrayAndReset(), text.getBytes(UTF_8)),
        s"$n chars ending in ${tail.length} surrogates, split at $split")
    }
  }

  test("VariantGet.toJsonUTF8String gives toJson's text, and costs no more for small values") {
    // Longer than ChunkedUtf8Writer's short text, with chars above U+00FF and a supplementary char.
    val longString = scalar(_.appendString("x\u00e9\u20ac" * 30000 +
      new String(Character.toChars(0x1F600))))
    val samples = Seq(parse("{}"), parse("[1,2,3]"), parse("""{"a":1,"b":"x"}"""),
      scalar(_.appendNull()), scalar(_.appendBoolean(true)), scalar(_.appendLong(1)),
      scalar(_.appendString("s")), longString, scalar(_.appendDouble(1.5)),
      scalar(_.appendDecimal(new BigDecimal("1.5"))), scalar(_.appendDate(1)),
      scalar(_.appendTimestamp(1)), scalar(_.appendTimestampNtz(1)), scalar(_.appendFloat(1.5f)),
      scalar(_.appendBinary(Array[Byte](1, -1))),
      scalar(_.appendUuid(UUID.fromString("123e4567-e89b-12d3-a456-426614174000"))))
    assert(samples.map(_.getType).toSet == VariantUtil.Type.values().toSet)
    for (v <- samples; zone <- zones) {
      assert(VariantGet.toJsonUTF8String(v, castArgs(enabled = true, zone)) ==
        UTF8String.fromString(v.toJson(zone)), v.getType)
    }
    // Strings, binary, objects and arrays can be long, so they go through the writer; other
    // scalars are written by toJson.
    val written = Set(VariantUtil.Type.OBJECT, VariantUtil.Type.ARRAY, VariantUtil.Type.STRING,
      VariantUtil.Type.BINARY)
    samples.foreach { v =>
      assert(VariantJsonWriter.isShortScalar(v) == !written(v.getType), v.getType)
    }
    // A scalar with an unknown type id fails as with the flag off.
    val unknown = new Variant(Array[Byte]((63 << 2).toByte), scalar(_.appendNull()).getMetadata)
    assert(VariantJsonWriter.isShortScalar(unknown))
    def error(f: => Any): String = {
      val e = intercept[SparkRuntimeException](f)
      s"${e.getCondition} ${e.getSqlState} ${e.getMessageParameters}"
    }
    assert(error(VariantGet.toJsonUTF8String(unknown, castArgs(enabled = true))) ==
      error(VariantGet.toJsonUTF8String(unknown, castArgs(enabled = false))))
    // A value that fails part-way leaves this thread's writer ready for the next one.
    intercept[SparkRuntimeException] {
      VariantGet.toJsonUTF8String(badObject, castArgs(enabled = true))
    }
    assert(VariantGet.toJsonUTF8String(goodObject, castArgs(enabled = true)) ==
      UTF8String.fromString(goodObject.toJson(ZoneOffset.UTC)))
    // Writing a scalar or a small object or array allocates no more with the flag on than off:
    // the thread's writer is reused, where a fresh writer per value would add about 1.2 KB.
    val on = castArgs(enabled = true)
    val off = castArgs(enabled = false)
    Seq(scalar(_.appendLong(42)), parse("{}"), parse("[1,2,3]"), parse("""{"a":1}"""),
        parse((0 until 12).mkString("[", ",", "]"))).foreach { v =>
      def render(args: VariantCastArgs): Unit =
        (0 until 10000).foreach(_ => VariantGet.toJsonUTF8String(v, args))
      render(on)
      render(off)
      val perValueOn = allocatedBytes(render(on)) / 10000
      val perValueOff = allocatedBytes(render(off)) / 10000
      assert(perValueOn <= perValueOff + 32,
        s"${v.toJson(ZoneOffset.UTC)}: $perValueOn vs $perValueOff bytes per value")
    }
  }

  test("casts of empty variant objects and arrays are written by toJson, not the thread's writer") {
    val metadata = parse("{}").getMetadata
    // An empty object and an empty array whose element count takes 4 bytes (the large-size bit).
    val largeObject = new Variant(
      Array[Byte](((0x10 << 2) | VariantUtil.OBJECT).toByte, 0, 0, 0, 0, 0), metadata)
    val largeArray = new Variant(
      Array[Byte](((0x4 << 2) | VariantUtil.ARRAY).toByte, 0, 0, 0, 0, 0), metadata)
    val nested = parse("""{"a":{},"b":[],"c":[{}]}""")
    val empties = Seq(parse("{}"), parse("[]"), largeObject, largeArray,
      nested.getFieldByKey("a"), nested.getFieldByKey("b"),
      nested.getFieldByKey("c").getElementAtIndex(0))
    empties.zipWithIndex.foreach { case (v, i) =>
      assert(VariantJsonWriter.isEmptyContainer(v), s"empty container $i")
    }
    // A header whose element count lies past the end of the value is not empty, without an error.
    val truncated = new Variant(Array(parse("{}").getValue.head), metadata)
    val truncatedLarge = new Variant(largeArray.getValue.take(3), metadata)
    val others = Seq(parse("[1]"), parse("""{"a":1}"""), parse("""{"a":{}}"""), parse("[[]]"),
      scalar(_.appendLong(0)), scalar(_.appendString("")), truncated, truncatedLarge)
    others.zipWithIndex.foreach { case (v, i) =>
      assert(!VariantJsonWriter.isEmptyContainer(v), s"other value $i")
    }
    for (v <- empties; enabled <- Seq(true, false); zone <- zones) {
      val expected = v.toJson(zone)
      assert(VariantGet.toJsonUTF8String(v, zone, enabled) == UTF8String.fromString(expected))
      assert(VariantGet.toJsonString(new VariantVal(v.getValue, v.getMetadata), zone, enabled) ==
        expected)
    }
    // The thread's writer creates its generator and UTF-8 writer on its first value, so on a new
    // thread they stay unset while it casts only empty containers, and are set once it casts
    // [1]. Its private fields are read by reflection, because the writer exposes neither.
    def writerState(): Seq[AnyRef] = Seq("gen", "utf8").map { name =>
      val field = classOf[VariantJsonWriter].getDeclaredField(name)
      field.setAccessible(true)
      field.get(VariantJsonWriter.forCurrentThread())
    }
    val states = new AtomicReference[Try[(Seq[AnyRef], Seq[AnyRef])]]()
    val thread = new Thread(() => states.set(Try {
      empties.foreach { v =>
        VariantGet.toJsonUTF8String(v, ZoneOffset.UTC, true)
        VariantGet.toJsonString(new VariantVal(v.getValue, v.getMetadata), ZoneOffset.UTC, true)
      }
      val afterEmpties = writerState()
      VariantGet.toJsonUTF8String(parse("[1]"), ZoneOffset.UTC, true)
      (afterEmpties, writerState())
    }))
    thread.start()
    thread.join()
    val (afterEmpties, afterArray) = states.get.get
    assert(afterEmpties.forall(_ == null), "empty containers went through the thread's writer")
    assert(afterArray.forall(_ != null), "[1] did not go through the thread's writer")
  }

  test("the thread writer releases large values and keys after casts and Hive formatting") {
    // Measure the writer itself on a fresh thread. Expressions do not own the thread-local
    // writer, and a large last key can be retained by Jackson even when the output is released.
    val task = new FutureTask[Unit](() => {
      val zone = ZoneOffset.UTC
      VariantGet.toJsonUTF8String(parse("""{"x":1}"""), zone, incremental = true)
      val writer = VariantJsonWriter.forCurrentThread()
      val before = SizeEstimator.estimate(writer)
      def checkRetained(): Unit = {
        val growth = SizeEstimator.estimate(writer) - before
        assert(growth <= (136L << 10), s"thread writer grew by $growth bytes")
      }
      val text = "x" * 400000
      Seq(scalar(_.appendString(text)), objectWithKey(text)).foreach { v =>
        val expected = v.toJson(zone)
        assert(VariantGet.toJsonUTF8String(v, zone, incremental = true) ==
          UTF8String.fromString(expected))
        checkRetained()
        val value = new VariantVal(v.getValue, v.getMetadata)
        assert(VariantGet.toJsonString(value, zone, incremental = true) == expected)
        checkRetained()
      }
    })
    new Thread(task).start()
    task.get()
  }

  test("a cast fails a variant past the thread writer's byte limit, and then casts the next") {
    val large = parse(s"""{"a":"${"x" * 200}"}""")
    val small = parse("""{"b":[1,2]}""")
    assert(large.toJson(ZoneOffset.UTC).length > 100)
    // The thread's writer builds its UTF-8 writer with the JVM's array limit and exposes no way to
    // lower it, so a 100-byte ChunkedUtf8Writer is set into its private field by reflection to
    // stand in for that limit, as the test above reads the writer's private fields.
    val field = classOf[VariantJsonWriter].getDeclaredField("utf8")
    field.setAccessible(true)
    val results = new AtomicReference[Try[(Throwable, UTF8String, Boolean)]]()
    val thread = new Thread(() => results.set(Try {
      val limited = new ChunkedUtf8Writer(100)
      field.set(VariantJsonWriter.forCurrentThread(), limited)
      val e = Try(VariantGet.toJsonUTF8String(large, ZoneOffset.UTC, true)).failed.toOption.orNull
      val next = VariantGet.toJsonUTF8String(small, ZoneOffset.UTC, true)
      // The cast went through the limited writer rather than one of its own.
      (e, next, field.get(VariantJsonWriter.forCurrentThread()) eq limited)
    }))
    thread.start()
    thread.join()
    val (e, next, usedLimited) = results.get.get
    assert(usedLimited, "the cast did not use the thread writer's UTF-8 writer")
    e match {
      case limit: SparkUnsupportedOperationException =>
        checkError(limit, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.UTF8_BYTES",
          sqlState = "54000", parameters = Map("sizeLimit" -> "100"))
      case other => fail(s"expected JSON_TEXT_SIZE_LIMIT_EXCEEDED, got $other", other)
    }
    assert(next == UTF8String.fromString(small.toJson(ZoneOffset.UTC)))
  }

  private def variants: Seq[VariantVal] = {
    val fromJson = Seq(
      "{\"a\":1,\"b\":\"x\u00e9\\\"\\n\",\"c\":[1,2,{\"d\":null}],\"e\":1.5e10," +
        "\"k\u20ac\":\"\u2028\"}",
      "[]", "\"plain\"", "[{\"x\":[[1],[2]]},{\"y\":{}}]", document(20, nonLatin1 = true))
      .map(parse)
    val timestamp = scalar(_.appendTimestamp(1726000000123456L))
    val emojiAtBufferEnd =
      scalar(_.appendString("x" * 2045 + new String(Character.toChars(0x1F600)) + "y"))
    // Its JSON, with quotes, is exactly as long as the writers' retained buffers.
    val atRetainedBound = scalar(_.appendString("x\u00e9" * (shortChars / 2 - 1)))
    (fromJson :+ timestamp :+ emojiAtBufferEnd :+ atRetainedBound)
      .map(v => new VariantVal(v.getValue, v.getMetadata))
  }

  private def expressions(v: VariantVal): Seq[Expression] = {
    val lit = Literal(v, VariantType)
    val toJsonOptions = Seq(Map.empty[String, String], Map("pretty" -> "true"),
      Map("writeNonAsciiCharacterAsCodePoint" -> "true"))
    toJsonOptions.flatMap { options =>
      Seq(
        StructsToJson(options, lit),
        StructsToJson(options, CreateArray(Seq(lit, lit))),
        StructsToJson(options, CreateNamedStruct(Seq(Literal("v"), lit,
          Literal("s"), Literal("t\u00e9xt"), Literal("a"), CreateArray(Seq(lit))))),
        StructsToJson(options, CreateMap(Seq(Literal("k"), lit))),
        StructsToJson(options, CreateNamedStruct(Seq(Literal("n"), Literal(null, VariantType),
          Literal("v"), lit))))
    } ++ Seq(
      Cast(lit, StringType),
      Cast(lit, StringType, evalMode = EvalMode.TRY),
      Cast(lit, StringType("UTF8_LCASE")),
      Cast(CreateArray(Seq(lit)), ArrayType(StringType)),
      Cast(lit, ArrayType(StringType), evalMode = EvalMode.TRY),
      VariantGet(lit, Literal("$"), StringType, failOnError = true),
      VariantGet(lit, Literal("$.c"), StringType, failOnError = false),
      // Casts of arrays, structs and maps that hold a variant, and Dataset.show.
      Cast(CreateArray(Seq(lit, lit)), StringType),
      Cast(CreateNamedStruct(Seq(Literal("v"), lit, Literal("n"), Literal(null, VariantType))),
        StringType),
      Cast(CreateMap(Seq(Literal("k"), lit)), StringType),
      ToPrettyString(lit),
      ToPrettyString(CreateArray(Seq(lit))),
      // JSON_ARRAY of the variant, and of a struct whose text past 32768 chars lies outside it.
      jsonArray(lit),
      jsonArray(CreateNamedStruct(Seq(Literal("s"), Literal(longText), Literal("v"), lit))),
      // JSON_OBJECT of the variant, and with text past 32768 chars outside it.
      jsonObject("k" -> lit),
      jsonObject("s" -> Literal(longText), "v" -> lit, "a" -> CreateArray(Seq(lit))))
  }

  private val longText = "x\u00e9\u20ac" * 11000 + new String(Character.toChars(0x1F600))

  test("to_json and casts of variants give the same values with the flag on and off") {
    Seq("UTC", "Asia/Kolkata").foreach { timeZone =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timeZone) {
        variants.foreach { v =>
          val expected = withSQLConf(flag -> "false") {
            expressions(v).map(e => evaluateWithoutCodegen(prepareEvaluation(e)))
          }
          Seq("true", "false").foreach { enabled =>
            withSQLConf(flag -> enabled) {
              expressions(v).zip(expected).foreach { case (e, value) => checkEvaluation(e, value) }
            }
          }
        }
      }
    }
  }

  test("casts write the right JSON when threads share the cast arguments") {
    val v = parse(document(200, nonLatin1 = true))
    val expected = v.toJson(ZoneOffset.UTC)
    val args = castArgs(enabled = true)
    val failures = new ConcurrentLinkedQueue[String]()
    val threads = (0 until 4).map { _ =>
      new Thread(() => (0 until 200).foreach { _ =>
        try {
          val json = VariantGet.toJsonUTF8String(v, args).toString
          if (json != expected) failures.add(s"wrong JSON of ${json.length} chars")
        } catch {
          case e: Throwable => failures.add(e.toString)
        }
      })
    }
    threads.foreach(_.start())
    threads.foreach(_.join())
    assert(failures.isEmpty, failures.asScala.take(3).mkString("; "))
  }

  test("to_json drops the text of a row that failed part-way") {
    // {"a": <100000 chars>, "b": 1} whose second key id is out of the dictionary: writing fails
    // after the first field, which is far longer than the generators' buffers, so part of it has
    // reached the reused writer by then.
    val good = parse(s"""{"a":"${"x" * 100000}","b":1}""")
    val bad = good.getValue.clone()
    bad(3) = 5
    Seq("true", "false").foreach { enabled =>
      withSQLConf(flag -> enabled) {
        val toJson = prepareEvaluation(
          StructsToJson(Map.empty, BoundReference(0, VariantType, nullable = true)))
        val e = intercept[SparkRuntimeException] {
          toJson.eval(InternalRow(new VariantVal(bad, good.getMetadata)))
        }
        checkError(e, condition = "MALFORMED_VARIANT", sqlState = "22023",
          parameters = Map.empty[String, String])
        val next = parse("""{"c":2}""")
        assert(toJson.eval(InternalRow(new VariantVal(next.getValue, next.getMetadata))) ==
          UTF8String.fromString("""{"c":2}"""))
      }
    }
  }

  test("StructsToJsonEvaluator.evaluateString drops the text of a value that failed part-way") {
    // The same malformed variant as above, through `evaluateString` (which JSON_ARRAY uses): its
    // own reset, not `evaluate`'s, must drop the failed value's text.
    val good = parse(s"""{"a":"${"x" * 100000}","b":1}""")
    val bad = good.getValue.clone()
    bad(3) = 5
    for (enabled <- Seq("true", "false"); stringResults <- Seq(false, true)) {
      withSQLConf(flag -> enabled) {
        val evaluator =
          StructsToJsonEvaluator(Map.empty, VariantType, Some("UTC"), stringResults)
        val e = intercept[SparkRuntimeException] {
          evaluator.evaluateString(new VariantVal(bad, good.getMetadata))
        }
        checkError(e, condition = "MALFORMED_VARIANT", sqlState = "22023",
          parameters = Map.empty[String, String])
        val next = parse("""{"c":2}""")
        assert(evaluator.evaluateString(new VariantVal(next.getValue, next.getMetadata)) ==
          """{"c":2}""", s"flag $enabled, string results $stringResults")
      }
    }
  }

  test("to_json, JSON_ARRAY and JSON_OBJECT start a new generator after a variant fails") {
    // A variant that fails part-way inside an array, struct, map or JSON_OBJECT leaves the
    // generator inside that container. The next row must not start there: without a new
    // generator, an array's next row would start with a comma, and an object's would fail. With
    // the flag off the generator is kept as before.
    val next = parse("""{"c":2}""")
    val ref = BoundReference(0, VariantType, nullable = true)
    val cases = Seq(
      StructsToJson(Map.empty, CreateArray(Seq(ref))) -> """[{"c":2}]""",
      StructsToJson(Map.empty, CreateNamedStruct(Seq(Literal("v"), ref))) -> """{"v":{"c":2}}""",
      StructsToJson(Map.empty, CreateMap(Seq(Literal("k"), ref))) -> """{"k":{"c":2}}""",
      jsonArray(ref) -> """[{"c":2}]""",
      jsonObject("k" -> ref) -> """{"k":{"c":2}}""")
    withSQLConf(flag -> "true") {
      cases.foreach { case (e, expected) =>
        val expr = prepareEvaluation(e)
        val error = intercept[SparkRuntimeException] {
          expr.eval(InternalRow(new VariantVal(badObject.getValue, badObject.getMetadata)))
        }
        checkError(error, condition = "MALFORMED_VARIANT", sqlState = "22023",
          parameters = Map.empty[String, String])
        (0 until 2).foreach { _ =>
          assert(expr.eval(InternalRow(new VariantVal(next.getValue, next.getMetadata))) ==
            UTF8String.fromString(expected), e)
        }
      }
    }
  }

  test("BoundedCharArrayWriter keeps a large buffer only while large texts follow, and fails " +
      "past its limit") {
    val retained = BoundedCharArrayWriter.RetainedChars
    assert(retained == 32768)
    val writer = new BoundedCharArrayWriter(maxChars = 100000)
    // A buffer within the bound, here one that held 30000 chars, is kept for the next text.
    writer.write("y" * 30000)
    writer.reset()
    val kept = writer.capacity
    assert(kept >= 30000 && kept <= retained, s"$kept chars kept")
    writer.write("y" * 30000)
    writer.reset()
    assert(writer.capacity == kept)
    // A larger one is kept through its reset and a reset with nothing written, so the next large
    // text writes into it without growing a new buffer.
    val large = "x" * 90000
    writer.write(large)
    assert(writer.toString.length == 90000)
    val grown = writer.capacity
    assert(grown >= 90000, s"$grown chars")
    writer.reset()
    assert(writer.capacity == grown)
    writer.reset()
    assert(writer.capacity == grown)
    val allocated = allocatedBytes(writer.write(large))
    assert(allocated < 1024, s"writing the second large text allocated $allocated bytes")
    assert(writer.capacity == grown)
    writer.reset()
    assert(writer.capacity == grown)
    // A text that fits within the bound releases it.
    writer.write("y" * 100)
    writer.reset()
    assert(writer.capacity == retained)
    // Exactly at the limit through each write method, and one char past it after that.
    Seq[(BoundedCharArrayWriter, Int) => Unit](
      (w, n) => w.write("z" * n),
      (w, n) => w.write(("z" * n).toCharArray),
      (w, n) => (0 until n).foreach(_ => w.write('z')),
      (w, n) => { w.append("[" + "z" * n, 1, n + 1); () }).foreach { write =>
      write(writer, 100000)
      assert(writer.toString == "z" * 100000)
      val e = intercept[SparkUnsupportedOperationException](write(writer, 1))
      checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
        parameters = Map("sizeLimit" -> "100000"))
      writer.reset()
    }
    // Past the limit through each write method, without growing the buffer to hold it.
    Seq[BoundedCharArrayWriter => Unit](
      _.write("z" * 100001),
      w => w.write(("z" * 100001).toCharArray),
      w => (0 until 100001).foreach(_ => w.write('z')),
      w => { w.append("[" + "z" * 100001, 1, 100002); () }).foreach { write =>
      val e = intercept[SparkUnsupportedOperationException](write(writer))
      checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
        parameters = Map("sizeLimit" -> "100000"))
      writer.reset()
      writer.write("ok")
      assert(writer.toString == "ok")
      writer.reset()
    }
  }

  test("BoundedCharArrayWriter grows geometrically without overflowing or exceeding its limit") {
    val max = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH
    val capacity = 1 << 30
    assert(BoundedCharArrayWriter.nextCapacity(capacity, capacity + 4000, max) == max)
    assert(BoundedCharArrayWriter.nextCapacity(capacity, max, max) == max)

    val chars = "axb".toCharArray
    Seq[BoundedCharArrayWriter => Unit](
      _.write('x'), _.write(chars, 1, 1), _.write("axb", 1, 1)).foreach { write =>
      val writer = new BoundedCharArrayWriter(maxChars = 1000)
      (0 until 1000).foreach(_ => write(writer))
      assert(writer.capacity == 1000)
      assert(writer.toString == "x" * 1000)
      val e = intercept[SparkUnsupportedOperationException](write(writer))
      checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
        parameters = Map("sizeLimit" -> "1000"))
    }
  }

  test("BoundedCharArrayWriter fails text that its String or UTF-8 form could not hold") {
    // Small limits stand in for the JVM's array limit: text under the char limit can still need
    // more UTF-8 bytes, or a longer UTF-16 String, than the limit allows.
    val cjk = "\u4e2d"
    val emoji = new String(Character.toChars(0x1F600))
    val utf8 = new BoundedCharArrayWriter(maxChars = 10000, maxUtf8Bytes = 3000)
    utf8.write(cjk * 1001)
    val e = intercept[SparkUnsupportedOperationException](utf8.toCheckedUTF8String())
    checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.UTF8_BYTES", sqlState = "54000",
      parameters = Map("sizeLimit" -> "3000"))
    utf8.reset()
    // Text at the byte limit: up to `maxUtf8Bytes / 3` chars through a String, and longer text
    // encoded from its chars, with a surrogate pair and a lone high surrogate.
    Seq(cjk * 1000, cjk * 999 + "abc", "a" * 3000, cjk * 990 + emoji + "a" * 26,
        "a" * 2999 + 0xD83D.toChar).foreach { text =>
      utf8.write(text)
      assert(utf8.toCheckedUTF8String() == UTF8String.fromString(text), s"${text.length} chars")
      utf8.reset()
    }
    val utf16 = new BoundedCharArrayWriter(maxChars = 10000, maxUtf16Chars = 2000)
    // Latin-1 text over the String limit fits, as a String holds it in 1 byte per char.
    utf16.write("a" * 2000 + "\u00e9")
    assert(utf16.toCheckedString() == "a" * 2000 + "\u00e9")
    utf16.reset()
    utf16.write("a" * 2000 + "\u0100")
    val e2 = intercept[SparkUnsupportedOperationException](utf16.toCheckedString())
    checkError(e2, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
      parameters = Map("sizeLimit" -> "2000"))
    utf16.reset()
    utf16.write(cjk * 2000)
    assert(utf16.toCheckedString() == cjk * 2000)
  }

  test("JSON_ARRAY fails a result past its size limit, and then evaluates the next row") {
    // Each element is under the limit, but together they are over it.
    val big = parse(s"""{"a":"${"x" * 60}"}""")
    val small = parse("""{"c":2}""")
    def variant(v: Variant): VariantVal = new VariantVal(v.getValue, v.getMetadata)
    val refs = Seq(0, 1).map(BoundReference(_, VariantType, nullable = true))
    def limited(): JsonArray = {
      val expr = prepareEvaluation(JsonArray(refs, Seq(false, false), Seq(false, false),
        JsonConstructorNullBehavior.Null, StringType)).asInstanceOf[JsonArray]
      expr.maxResultSize = 100
      expr
    }
    val expected = s"[${big.toJson(ZoneOffset.UTC)},${big.toJson(ZoneOffset.UTC)}]"
    assert(expected.length > 100)
    withSQLConf(flag -> "true") {
      val expr = limited()
      val e = intercept[SparkUnsupportedOperationException] {
        expr.eval(InternalRow(variant(big), variant(big)))
      }
      checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
        parameters = Map("sizeLimit" -> "100"))
      (0 until 2).foreach { _ =>
        assert(expr.eval(InternalRow(variant(small), null)) ==
          UTF8String.fromString("""[{"c":2},null]"""))
      }
      // A result under the char limit whose UTF-8 form is over the byte limit fails when it is
      // converted, and the next row still evaluates.
      val nonAscii = parse("\"" + "\u00e9" * 60 + "\"")
      val one = prepareEvaluation(jsonArray(BoundReference(0, VariantType, nullable = true)))
        .asInstanceOf[JsonArray]
      one.maxResultSize = 100
      val e2 = intercept[SparkUnsupportedOperationException] {
        one.eval(InternalRow(variant(nonAscii)))
      }
      checkError(e2, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.UTF8_BYTES", sqlState = "54000",
        parameters = Map("sizeLimit" -> "100"))
      assert(one.eval(InternalRow(variant(small))) == UTF8String.fromString("""[{"c":2}]"""))
    }
    // With the flag off the result is built as before, without a limit of its own.
    withSQLConf(flag -> "false") {
      assert(limited().eval(InternalRow(variant(big), variant(big))) ==
        UTF8String.fromString(expected))
    }
  }

  test("to_json and JSON_OBJECT fail a value past their size limit, and then evaluate the next") {
    // A variant whose JSON passes a small test limit, then a small one. to_json's UTF-8 writer
    // counts bytes; the char writer of JSON_ARRAY's elements and JSON_OBJECT counts chars.
    val big = parse(s"""{"a":"${"x" * 200}"}""")
    val small = parse("""{"c":2}""")
    def variant(v: Variant): VariantVal = new VariantVal(v.getValue, v.getMetadata)
    def sizeError(condition: String)(f: => Any): Unit = {
      val e = intercept[SparkUnsupportedOperationException](f)
      checkError(e, condition = s"JSON_TEXT_SIZE_LIMIT_EXCEEDED.$condition", sqlState = "54000",
        parameters = Map("sizeLimit" -> "100"))
    }
    withSQLConf(flag -> "true") {
      Seq(false -> "UTF8_BYTES", true -> "CHARACTERS").foreach { case (stringResults, condition) =>
        val evaluator = StructsToJsonEvaluator(Map.empty, VariantType, Some("UTC"), stringResults)
        evaluator.maxTextSize = 100
        sizeError(condition)(evaluator.evaluate(variant(big)))
        assert(evaluator.evaluate(variant(small)) == UTF8String.fromString("""{"c":2}"""))
        sizeError(condition)(evaluator.evaluateString(variant(big)))
        assert(evaluator.evaluateString(variant(small)) == """{"c":2}""")
      }
      val obj = JsonObjectEvaluator(Seq(VariantType), Seq(false), Seq(false), Seq(false),
        keepNullMembers = true, "UTC", "json_object")
      obj.maxTextSize = 100
      def member(v: Variant): InternalRow = InternalRow(UTF8String.fromString("k"), variant(v))
      sizeError("CHARACTERS")(obj.evaluate(member(big)))
      (0 until 2).foreach { _ =>
        assert(obj.evaluate(member(small)) == UTF8String.fromString("""{"k":{"c":2}}"""))
      }
      // Text under the char limit whose UTF-8 form is over the byte limit fails when it is
      // converted, and the next row still evaluates.
      val nonAscii = parse("\"" + "\u00e9" * 60 + "\"")
      assert(nonAscii.toJson(ZoneOffset.UTC).length < 100)
      sizeError("UTF8_BYTES")(obj.evaluate(member(nonAscii)))
      assert(obj.evaluate(member(small)) == UTF8String.fromString("""{"k":{"c":2}}"""))
    }
    // Without a test limit, both use the JVM's array limits, so the same value fits.
    withSQLConf(flag -> "true") {
      assert(StructsToJsonEvaluator(Map.empty, VariantType, Some("UTC")).evaluate(variant(big)) ==
        UTF8String.fromString(big.toJson(ZoneOffset.UTC)))
    }
  }

  // Measured on JDK 25: 8.9-9.5 bytes per JSON byte with the flag on, mostly a short-lived String
  // per key and string, and 45-56 with it off. The bound on the flag-on path holds with room to
  // spare; the ratio fails if the flag-off setting took the flag-on path, without pinning how much
  // the flag-off path allocates.
  test("with the flag on, to_json and cast allocate far less than with it off") {
    val v = parse(document(20000, nonLatin1 = true))
    val lit = Literal(new VariantVal(v.getValue, v.getMetadata), VariantType)
    val jsonBytes = v.toJson(ZoneOffset.UTC).getBytes(UTF_8).length
    val exprs = Seq(StructsToJson(Map.empty, lit), StructsToJson(Map.empty, CreateArray(Seq(lit))),
      Cast(lit, StringType), VariantGet(lit, Literal("$"), StringType, failOnError = true),
      // A nested string target: VariantGet.cast renders each object element through the writer.
      VariantGet(lit, Literal("$.rows"), ArrayType(StringType), failOnError = true),
      // ToStringBase's variant case: a cast of an array that holds a variant, and Dataset.show.
      Cast(CreateArray(Seq(lit)), StringType), ToPrettyString(lit))
    for (e <- exprs; codegen <- Seq(false, true)) {
      def bytesPerJsonByte(enabled: Boolean): Double = withSQLConf(flag -> enabled.toString) {
        val expr = prepareEvaluation(e)
        val eval: () => Any = if (codegen) {
          val projection = GenerateUnsafeProjection.generate(Seq(expr))
          () => projection(EmptyRow)
        } else {
          () => expr.eval()
        }
        eval()
        allocatedBytes(eval()).toDouble / jsonBytes
      }
      val on = bytesPerJsonByte(enabled = true)
      val off = bytesPerJsonByte(enabled = false)
      val clue = s"$e${if (codegen) " in generated code" else ""}"
      assert(on < 20, s"$clue allocated $on bytes per JSON byte with the flag on")
      assert(off > 2 * on, s"$clue allocated $off bytes per JSON byte with the flag off, $on on")
    }
  }

  test("to_json, JSON_ARRAY and JSON_OBJECT reuse medium ASCII buffers beside a null variant") {
    // Text of up to the writers' retained 32768 chars reuses their buffers between rows, as the
    // flag-off writers do, instead of regrowing them or streaming through the encoder.
    val schema = new StructType().add("s", StringType).add("v", VariantType)
    val ref = BoundReference(0, schema, nullable = false)
    val exprs = Seq(StructsToJson(Map("ignoreNullFields" -> "true"), ref), jsonArray(ref),
      jsonObject("k" -> ref))
    val sizes = Seq(2048, 2049, 4095, 4096, 4097, 4500, 8192, 16384, 30000, 32700)
    for (e <- exprs; size <- sizes) {
      val text = "x" * (size - 8)
      val input = InternalRow(InternalRow(UTF8String.fromString(text), null))
      def perRow(enabled: Boolean): (Long, Any) = withSQLConf(flag -> enabled.toString) {
        val expr = prepareEvaluation(e)
        (0 until 1000).foreach(_ => expr.eval(input))
        val result = expr.eval(input)
        (allocatedBytes((0 until 1000).foreach(_ => expr.eval(input))) / 1000, result)
      }
      val (off, expected) = perRow(enabled = false)
      val (on, result) = perRow(enabled = true)
      assert(result == expected, s"${e.prettyName} of $size chars")
      assert(result.toString.length <= BoundedCharArrayWriter.RetainedChars)
      // Allow small expression overhead, but fail on regrowing char arrays or encoder buffers.
      assert(on <= off + 512,
        s"${e.prettyName} of $size chars allocated $on bytes per row with the flag on, $off off")
    }
  }

  private val largeRowSchema = new StructType().add("s", StringType).add("v", VariantType)

  private def largeRow(chars: Int, v: VariantVal = null): InternalRow =
    InternalRow(InternalRow(UTF8String.fromString("x" * chars), v))

  // JSON_ARRAY of the struct, and JSON_OBJECT with it as the member "k".
  private def largeRowExpressions(): Seq[Expression] = {
    val ref = BoundReference(0, largeRowSchema, nullable = false)
    Seq(jsonArray(ref), jsonObject("k" -> ref))
  }

  // Lower the limit on the prepared expression itself so a flag-off writer fails this check.
  private def assertBoundedWriter(e: Expression): Unit = withSQLConf(flag -> "true") {
    val expr = prepareEvaluation(e)
    expr match {
      case array: JsonArray => array.maxResultSize = 100
      case obj: JsonObjectExpr => obj.objectEvaluator.maxTextSize = 100
      case other => fail(s"Unexpected expression: $other")
    }
    val error = intercept[SparkUnsupportedOperationException](expr.eval(largeRow(200)))
    checkError(error, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
      parameters = Map("sizeLimit" -> "100"))
  }

  test("JSON_ARRAY releases its large result buffer after success and failure") {
    withSQLConf(flag -> "true") {
      val refs = Seq(0, 1).map(BoundReference(_, largeRowSchema, nullable = false))
      val array = JsonArray(refs, Seq(false, false), Seq(false, false),
        JsonConstructorNullBehavior.Null, StringType, Some("UTC"))
      array.maxResultSize = 150000
      val large = largeRow(100000).getStruct(0, 2)
      val small = largeRow(10).getStruct(0, 2)
      def checkReleased(): Unit = {
        assert(array.resultWriter.capacity <= BoundedCharArrayWriter.RetainedChars)
      }
      val first = array.eval(InternalRow(large, small))
      assert(first.toString.length > 100000)
      checkReleased()
      assert(array.eval(InternalRow(large, small)) == first)
      checkReleased()
      // The second element fails during append, before converting the result to UTF-8.
      val e = intercept[SparkUnsupportedOperationException](array.eval(InternalRow(large, large)))
      checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
        parameters = Map("sizeLimit" -> "150000"))
      checkReleased()
      assert(array.eval(InternalRow(large, small)) == first)
    }
  }

  test("JSON_ARRAY elements and JSON_OBJECT reuse their buffers on consecutive large rows") {
    // Each row holds 100000 ASCII chars outside a null variant. Element and object writers
    // should reuse their buffers. Allow for JSON_ARRAY rebuilding its result in a char array
    // where the flag-off path uses a StringBuilder with one byte per ASCII character.
    val chars = 100000
    val input = largeRow(chars)
    largeRowExpressions().foreach { e =>
      assertBoundedWriter(e)
      def perRow(enabled: Boolean): Long = withSQLConf(flag -> enabled.toString) {
        val expr = prepareEvaluation(e)
        expr.eval(input)
        allocatedBytes((0 until 10).foreach(_ => expr.eval(input))) / 10
      }
      val off = perRow(enabled = false)
      val on = perRow(enabled = true)
      assert(on <= off + chars,
        s"${e.prettyName} allocated $on bytes per large row with the flag on, $off off")
    }
  }

  test("JSON_ARRAY and JSON_OBJECT give the same text across large and small rows") {
    val variant = parse("""{"c":2}""")
    val rows = Seq(100000, 90000, 10, 70000, 40000).map { chars =>
      largeRow(chars, new VariantVal(variant.getValue, variant.getMetadata))
    }
    val failing = largeRow(100000, new VariantVal(badObject.getValue, badObject.getMetadata))
    largeRowExpressions().foreach { e =>
      val expected = withSQLConf(flag -> "false") {
        val expr = prepareEvaluation(e)
        rows.map(expr.eval)
      }
      withSQLConf(flag -> "true") {
        assertBoundedWriter(e)
        val expr = prepareEvaluation(e)
        assert(rows.map(expr.eval) == expected, e.prettyName)
        // A row that fails part-way, after the writer has taken more than 32768 chars of its text,
        // leaves no text behind for the large and small rows after it.
        val error = intercept[SparkRuntimeException](expr.eval(failing))
        checkError(error, condition = "MALFORMED_VARIANT", sqlState = "22023",
          parameters = Map.empty[String, String])
        assert(rows.map(expr.eval) == expected, s"${e.prettyName} after a failed row")
      }
    }
  }

  test("JacksonGenerator writes variants the same with the flag on and off") {
    val schema = new StructType()
      .add("v", VariantType)
      .add("a", ArrayType(VariantType))
      .add("m", MapType(StringType, VariantType))
      .add("s", StringType)
    val scalars = typeSamples ++ Seq(scalar(_.appendDouble(Double.NaN)),
      scalar(_.appendFloat(Float.NegativeInfinity)), scalar(_.appendLong(Long.MinValue)),
      scalar(_.appendDecimal(new BigDecimal("0.00000000001"))))
    val rows = (variants ++ scalars.map(v => new VariantVal(v.getValue, v.getMetadata))).map { v =>
      InternalRow(v, new GenericArrayData(Array[Any](v, null, v)),
        ArrayBasedMapData(Array[Any](UTF8String.fromString("k")), Array[Any](v)),
        UTF8String.fromString("\u00e9\u2028\u0001"))
    }
    Seq(Map.empty[String, String], Map("pretty" -> "true"),
      Map("writeNonAsciiCharacterAsCodePoint" -> "true")).foreach { options =>
      def generate(enabled: Boolean): String = withSQLConf(flag -> enabled.toString) {
        val out = new CharArrayWriter()
        val gen = new JacksonGenerator(schema, out, new JSONOptions(options, "UTC"))
        rows.foreach { row =>
          gen.write(row)
          gen.writeLineEnding()
        }
        gen.flush()
        out.toString
      }
      assert(generate(enabled = true) == generate(enabled = false), s"options $options")
    }
  }

  test("JacksonGenerator preserves errors for malformed and oversized scalar variants") {
    val unknown = new VariantVal(Array[Byte]((63 << 2).toByte), parse("null").getMetadata)
    def generator(): JacksonGenerator =
      new JacksonGenerator(VariantType, new CharArrayWriter(), new JSONOptions(Map.empty, "UTC"))
    Seq(false, true).foreach { enabled =>
      withSQLConf(flag -> enabled.toString) {
        val e = intercept[SparkRuntimeException](generator().write(unknown))
        checkError(e, condition = "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT", sqlState = "22023",
          parameters = Map("id" -> "63"))
      }
    }
    withSQLConf(flag -> "true") {
      Seq("42", "{}", "[]").foreach { json =>
        val gen = generator()
        gen.maxVariantJsonChars = 1
        val v = parse(json)
        val e = intercept[SparkUnsupportedOperationException] {
          gen.write(new VariantVal(v.getValue, v.getMetadata))
        }
        checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
          parameters = Map("sizeLimit" -> "1"))
      }
    }
  }

  test("JacksonGenerator stops a variant whose JSON outgrows a String, without an OOM") {
    // A malformed but readable variant: each array's two elements share one offset, so
    // `depth` levels of 5 bytes each expand to about 7 * 2^depth chars of JSON.
    def doubling(depth: Int): VariantVal = {
      var value = Array[Byte](0) // null
      (0 until depth).foreach { _ =>
        value = Array[Byte](3, 2, 0, 0, value.length.toByte) ++ value
      }
      new VariantVal(value, scalar(_.appendNull()).getMetadata)
    }
    // Counts the JSON it is given and keeps none of it.
    class CountingWriter extends java.io.Writer {
      var chars = 0L
      override def write(cbuf: Array[Char], off: Int, len: Int): Unit = chars += len
      override def flush(): Unit = {}
      override def close(): Unit = {}
    }
    val limit = 1000000
    withSQLConf(flag -> "true") {
      def generator(out: CountingWriter): JacksonGenerator = {
        val gen = new JacksonGenerator(VariantType, out, new JSONOptions(Map.empty, "UTC"))
        gen.maxVariantJsonChars = limit
        gen
      }
      val small = doubling(10)
      val out = new CountingWriter()
      val gen = generator(out)
      gen.write(small)
      gen.flush()
      assert(out.chars == new Variant(small.getValue, small.getMetadata).toJson(ZoneOffset.UTC)
        .length)

      // The limit is per variant: two variants under it pass through one generator, even when
      // together they exceed it.
      val half = doubling(16) // about 460K chars each, 920K together
      def writeTwice(enabled: Boolean): String = withSQLConf(flag -> enabled.toString) {
        val text = new StringWriter()
        val gen = new JacksonGenerator(VariantType, text, new JSONOptions(Map.empty, "UTC"))
        gen.maxVariantJsonChars = 600000
        gen.write(half)
        gen.write(half)
        gen.flush()
        text.toString
      }
      assert(writeTwice(enabled = true) == writeTwice(enabled = false))

      val huge = new CountingWriter()
      val e = intercept[SparkUnsupportedOperationException] {
        val hugeGen = generator(huge)
        hugeGen.write(doubling(30)) // about 7.5 billion chars
        hugeGen.flush()
      }
      checkError(e, condition = "JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS", sqlState = "54000",
        parameters = Map("sizeLimit" -> limit.toString))
      assert(huge.chars <= limit, s"${huge.chars} chars reached the output")
    }
  }

  test("casts keep no JSON buffer between rows and to_json keeps far less than a row") {
    // Many variant columns: evaluate `n` expressions once each on a ~100 KB row, and measure what
    // they hold afterwards. The difference between 100 and 50 expressions cancels what all of them
    // share (the literal, the conf, Jackson's factory).
    val v = parse(document(700, nonLatin1 = true))
    val lit = Literal(new VariantVal(v.getValue, v.getMetadata), VariantType)
    assert(v.toJson(ZoneOffset.UTC).length > 80000)
    def perExpression(
        make: () => Expression,
        enabled: Boolean,
        run: Expression => Unit = _.eval()): Long =
      withSQLConf(flag -> enabled.toString) {
        def grown(n: Int): Long = {
          val exprs = (0 until n).map(_ => make())
          val before = SizeEstimator.estimate(exprs)
          exprs.foreach(run)
          SizeEstimator.estimate(exprs) - before
        }
        (grown(100) - grown(50)) / 50
      }
    val casts = Seq[() => Expression](() => Cast(lit, StringType, Some("UTC")),
      () => VariantGet(lit, Literal("$"), StringType, failOnError = true, Some("UTC")))
    casts.foreach { make =>
      val on = perExpression(make, enabled = true)
      assert(on < 2048, s"${make()} keeps $on bytes per expression with the flag on")
    }
    // Flag off keeps the CharArrayWriter that held the row: over 80000 chars, so 2 bytes for each
    // of at least 131072 chars, as it grows by doubling. Flag on keeps bounded writers, at most
    // 64 KiB of chars each (plus up to a 64 KiB byte chunk and 4 KiB of encoder output for
    // to_json's ChunkedUtf8Writer), and Jackson's generator buffers, which both share.
    val generatorBytes = 40000
    val toJson = () => StructsToJson(Map.empty, lit, Some("UTC"))
    val on = perExpression(toJson, enabled = true)
    val off = perExpression(toJson, enabled = false)
    assert(off > 200000, s"to_json keeps $off bytes per expression with the flag off")
    assert(on < (132 << 10) + generatorBytes,
      s"to_json keeps $on bytes per expression with the flag on")
    // A small value releases the large buffers of JSON_ARRAY elements and JSON_OBJECT.
    // JSON_ARRAY's result buffer is released after each large row.
    val ref = BoundReference(0, VariantType, nullable = true)
    val small = parse("""{"c":2}""")
    val largeThenSmall: Expression => Unit = { e =>
      e.eval(InternalRow(lit.value))
      e.eval(InternalRow(new VariantVal(small.getValue, small.getMetadata)))
    }
    // JSON_ARRAY keeps an element writer and a result writer.
    val array = () => JsonArray(Seq(ref), Seq(false), Seq(false),
      JsonConstructorNullBehavior.Null, StringType, Some("UTC"))
    val arrayOn = perExpression(array, enabled = true, largeThenSmall)
    val arrayOff = perExpression(array, enabled = false, largeThenSmall)
    assert(arrayOff > 200000, s"JSON_ARRAY keeps $arrayOff bytes per expression with the flag off")
    assert(arrayOn < (128 << 10) + generatorBytes,
      s"JSON_ARRAY keeps $arrayOn bytes per expression with the flag on")
    val obj = () => JsonObjectExpr(Seq((Literal("k"), ref)), Seq(false), Seq(false),
      timeZoneId = Some("UTC"))
    val objectOn = perExpression(obj, enabled = true, largeThenSmall)
    val objectOff = perExpression(obj, enabled = false, largeThenSmall)
    assert(objectOff > 200000,
      s"JSON_OBJECT keeps $objectOff bytes per expression with the flag off")
    assert(objectOn < (64 << 10) + generatorBytes,
      s"JSON_OBJECT keeps $objectOn bytes per expression with the flag on")
  }
}
// scalastyle:on nonascii
