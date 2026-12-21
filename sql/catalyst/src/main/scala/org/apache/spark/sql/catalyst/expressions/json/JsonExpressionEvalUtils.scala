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
package org.apache.spark.sql.catalyst.expressions.json

import java.io.{ByteArrayOutputStream, CharArrayWriter, StringWriter, Writer}

import scala.collection.mutable
import scala.util.parsing.combinator.RegexParsers

import com.fasterxml.jackson.core._
import com.fasterxml.jackson.core.json.JsonReadFeature

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{ExprUtils, GenericInternalRow, GetJsonObject, SpecializedGetters}
import org.apache.spark.sql.catalyst.json.{CreateJacksonParser, JacksonGenerator, JacksonParser, JsonInferSchema, JSONOptions}
import org.apache.spark.sql.catalyst.util.{ArrayData, FailFastMode, FailureSafeParser, MapData, PermissiveMode}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StringType, StructField, StructType, VariantType}
import org.apache.spark.types.variant.ChunkedUtf8Writer
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}
import org.apache.spark.util.Utils

sealed trait PathInstruction
object PathInstruction {
  private[expressions] case object Subscript extends PathInstruction
  private[expressions] case object Wildcard extends PathInstruction
  private[expressions] case object Key extends PathInstruction
  private[expressions] case class Index(index: Long) extends PathInstruction
  case class Named(name: String) extends PathInstruction
}

private[this] sealed trait WriteStyle
private[this] object WriteStyle {
  private[expressions] case object RawStyle extends WriteStyle
  private[expressions] case object QuotedStyle extends WriteStyle
  private[expressions] case object FlattenStyle extends WriteStyle
}

object JsonPathParser extends RegexParsers {
  import PathInstruction._

  def root: Parser[Char] = '$'

  // Guard the conversion so an oversized index (e.g. `[999999999999999999999999]`) makes the path
  // fail to parse rather than throwing NumberFormatException out of the parser.
  def long: Parser[Long] = "\\d+".r ^? { case x if x.toLongOption.isDefined => x.toLong }

  // parse `[*]` and `[123]` subscripts
  def subscript: Parser[List[PathInstruction]] =
    for {
      operand <- '[' ~> ('*' ^^^ Wildcard | long ^^ Index) <~ ']'
    } yield {
      Subscript :: operand :: Nil
    }

  // parse `.name` or `['name']` child expressions
  def named: Parser[List[PathInstruction]] =
    for {
      name <- '.' ~> "[^\\.\\[]+".r | "['" ~> "[^\\']+".r <~ "']"
    } yield {
      Key :: Named(name) :: Nil
    }

  // child wildcards: `..`, `.*` or `['*']`
  def wildcard: Parser[List[PathInstruction]] =
    (".*" | "['*']") ^^^ List(Wildcard)

  def node: Parser[List[PathInstruction]] =
    wildcard |
      named |
      subscript

  val expression: Parser[List[PathInstruction]] = {
    phrase(root ~> rep(node) ^^ (x => x.flatten))
  }

  def parse(str: String): Option[List[PathInstruction]] = {
    this.parseAll(expression, str) match {
      case Success(result, _) =>
        Some(result)

      case _ =>
        None
    }
  }

  /**
   * Returns `Some(true)` if the path parses and contains a wildcard, `Some(false)` if it parses
   * without a wildcard, and `None` if it does not parse. Used by `JSON_TABLE` to validate that
   * column and (container) row paths are simple, wildcard-free paths.
   */
  def hasWildcard(str: String): Option[Boolean] = parse(str).map(_.contains(Wildcard))
}

private[this] object SharedFactory {
  val jsonFactory: JsonFactory = new JsonFactoryBuilder()
    // The two options below enabled for Hive compatibility
    .enable(JsonReadFeature.ALLOW_UNESCAPED_CONTROL_CHARS)
    .enable(JsonReadFeature.ALLOW_SINGLE_QUOTES)
    .build()
}

case class JsonToStructsEvaluator(
    options: Map[String, String],
    nullableSchema: DataType,
    nameOfCorruptRecord: String,
    timeZoneId: Option[String],
    variantAllowDuplicateKeys: Boolean,
    charVarcharStandardSemantics: Boolean) {

  // This converts parsed rows to the desired output by the given schema.
  @transient
  private lazy val converter = nullableSchema match {
    case _: StructType =>
      (rows: Iterator[InternalRow]) => if (rows.hasNext) rows.next() else null
    case _: ArrayType =>
      (rows: Iterator[InternalRow]) => if (rows.hasNext) rows.next().getArray(0) else null
    case _: MapType =>
      (rows: Iterator[InternalRow]) => if (rows.hasNext) rows.next().getMap(0) else null
    case _: VariantType =>
      (rows: Iterator[InternalRow]) => if (rows.hasNext) rows.next().getVariant(0) else null
  }

  @transient
  private lazy val parser = {
    val parsedOptions = new JSONOptions(options, timeZoneId.get, nameOfCorruptRecord)
    val mode = parsedOptions.parseMode
    if (mode != PermissiveMode && mode != FailFastMode) {
      throw QueryCompilationErrors.parseModeUnsupportedError("from_json", mode)
    }
    val (parserSchema, actualSchema) = nullableSchema match {
      case s: StructType =>
        ExprUtils.verifyColumnNameOfCorruptRecord(s, parsedOptions.columnNameOfCorruptRecord)
        (s, StructType(s.filterNot(_.name == parsedOptions.columnNameOfCorruptRecord)))
      case other =>
        (StructType(Array(StructField("value", other))), other)
    }

    val rawParser = new JacksonParser(actualSchema, parsedOptions, allowArrayAsStructs = false,
      charVarcharStandardSemanticsOverride = Some(charVarcharStandardSemantics))
    val createParser = CreateJacksonParser.utf8String _

    new FailureSafeParser[UTF8String](
      input => rawParser.parse(input, createParser, identity[UTF8String]),
      mode,
      parserSchema,
      parsedOptions.columnNameOfCorruptRecord)
  }

  final def evaluate(json: UTF8String): Any = {
    if (json == null) return null
    converter(parser.parse(json))
  }
}

/**
 * A task-local, unsynchronized writer. Only one thread may use an instance. With `releaseLarge`,
 * reset restores the small buffer after every oversized result. Otherwise large buffers are
 * reused until a non-empty text fits in 32768 chars. The writer fails with
 * `JSON_TEXT_SIZE_LIMIT_EXCEEDED` instead of an `OutOfMemoryError` (or, on some JDKs, a
 * `NegativeArraySizeException`) when its text would not fit where it goes: past `maxChars` chars
 * while writing (by default the largest array the JVM allocates), past `maxUtf16Chars` chars when
 * `toCheckedString` returns text with a char above U+00FF, or past `maxUtf8Bytes` bytes of UTF-8
 * in `toCheckedUTF8String`. Tests pass small limits.
 */
private[sql] class BoundedCharArrayWriter(
    maxChars: Int = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH,
    maxUtf8Bytes: Int = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH,
    maxUtf16Chars: Int = BoundedCharArrayWriter.MaxUtf16Chars,
    releaseLarge: Boolean = false)
  extends CharArrayWriter(math.min(maxChars, BoundedCharArrayWriter.InitialChars)) {
  import BoundedCharArrayWriter.RetainedChars

  // Keep the last small buffer so reset does not allocate after each large result.
  private var smallBuffer: Array[Char] = _

  private def ensureRoom(len: Int): Unit = {
    if (len > maxChars - count) {
      throw QueryExecutionErrors.jsonTextCharacterLimitExceededError(maxChars)
    }
    if (count + len > buf.length) {
      val cap = BoundedCharArrayWriter.nextCapacity(buf.length, count + len, maxChars)
      if (releaseLarge && cap > RetainedChars && buf.length <= RetainedChars) {
        smallBuffer = buf
      }
      buf = java.util.Arrays.copyOf(buf, cap)
    }
  }

  override def write(c: Int): Unit = {
    ensureRoom(1)
    buf(count) = c.toChar
    count += 1
  }

  override def write(cbuf: Array[Char], off: Int, len: Int): Unit = {
    java.util.Objects.checkFromIndexSize(off, len, cbuf.length)
    ensureRoom(len)
    System.arraycopy(cbuf, off, buf, count, len)
    count += len
  }

  override def write(str: String, off: Int, len: Int): Unit = {
    java.util.Objects.checkFromIndexSize(off, len, str.length)
    ensureRoom(len)
    str.getChars(off, off + len, buf, count)
    count += len
  }

  // `CharArrayWriter.append(csq, start, end)` copies the range into a new String before writing.
  override def append(csq: CharSequence, start: Int, end: Int): CharArrayWriter = csq match {
    case str: String =>
      write(str, start, end - start)
      this
    case _ => super.append(csq, start, end)
  }

  // Element and object writers reuse large buffers. The result writer restores its small one.
  override def reset(): Unit = {
    val dropped = count
    count = 0
    if (smallBuffer != null) {
      buf = smallBuffer
      smallBuffer = null
    } else if (buf.length > RetainedChars && dropped > 0 && dropped <= RetainedChars) {
      buf = new Array[Char](RetainedChars)
    }
  }

  override def toString: String = new String(buf, 0, count)

  /**
   * The text as a `String`. A `String` that holds a char above U+00FF takes 2 bytes per char, so
   * text of more than `maxUtf16Chars` chars is scanned once and fails with
   * `JSON_TEXT_SIZE_LIMIT_EXCEEDED.CHARACTERS` when it holds such a char.
   */
  def toCheckedString(): String = {
    if (count > maxUtf16Chars) {
      var i = 0
      while (i < count) {
        if (buf(i) > 0xFF) {
          throw QueryExecutionErrors.jsonTextCharacterLimitExceededError(maxUtf16Chars)
        }
        i += 1
      }
    }
    toString
  }

  /**
   * The text as UTF-8. Text of up to `maxUtf8Bytes / 3` chars fits, as a char takes at most 3
   * bytes, and goes through a `String`. Longer text is encoded straight from its chars, not with
   * `String.getBytes`, which can allocate 3 bytes per char, and fails with
   * `JSON_TEXT_SIZE_LIMIT_EXCEEDED.UTF8_BYTES` past `maxUtf8Bytes` bytes.
   */
  def toCheckedUTF8String(): UTF8String = {
    if (count <= maxUtf8Bytes / 3) {
      UTF8String.fromString(toString)
    } else {
      val utf8 = new ChunkedUtf8Writer(maxUtf8Bytes)
      utf8.write(buf, 0, count)
      UTF8String.fromBytes(utf8.toByteArrayAndReset())
    }
  }

  /** The chars of buffer this writer holds. */
  def capacity: Int = buf.length
}

private[sql] object BoundedCharArrayWriter {
  val InitialChars: Int = 256
  val RetainedChars: Int = 32768
  // The most chars of a String that holds a char above U+00FF, at 2 bytes per char.
  val MaxUtf16Chars: Int = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH / 2

  // Doubling in Int overflows at 2^30, making every subsequent write copy the entire buffer.
  // Keep small texts in reusable storage. For a large fragment leave room for a closing bracket.
  def nextCapacity(current: Int, needed: Int, limit: Int): Int = {
    val upper = if (needed <= RetainedChars) math.min(RetainedChars, limit) else limit
    math.min(upper.toLong, math.max(needed.toLong + 1, 2L * current)).toInt
  }
}

/**
 * Writes values as JSON text for `to_json`, and for JSON_ARRAY's elements when `stringResults`.
 *
 * With `spark.sql.variant.incrementalJsonWriter.enabled` on and a variant in `inputSchema`, it
 * does not keep a buffer as large as the largest value for the rest of the task. Without
 * `stringResults` it writes into a `ChunkedUtf8Writer`, which returns UTF-8 bytes and keeps at
 * most about 132 KiB of buffer between values, so text of more than 32768 chars that lies mostly
 * outside variants takes somewhat longer than with a buffer kept at the largest value's size.
 * With `stringResults` it writes into a `BoundedCharArrayWriter`, because encoding text to UTF-8
 * and decoding it back for a String would cost more than it saves; that writer keeps a buffer over
 * 32768 chars only while consecutive values need it. Otherwise it writes into a `CharArrayWriter`
 * it keeps, as before.
 */
case class StructsToJsonEvaluator(
    options: Map[String, String],
    inputSchema: DataType,
    timeZoneId: Option[String],
    stringResults: Boolean = false) {

  @transient
  private lazy val incremental: Boolean =
    inputSchema.existsRecursively(_.isInstanceOf[VariantType]) &&
      SQLConf.get.getConf(SQLConf.VARIANT_INCREMENTAL_JSON_WRITER_ENABLED)

  // The most chars, and bytes of UTF-8, of the text of a value with `incremental`. Tests lower it
  // before the first value.
  private[sql] var maxTextSize: Int = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH

  @transient
  private lazy val writer: Writer =
    if (!incremental) {
      new CharArrayWriter()
    } else if (stringResults) {
      new BoundedCharArrayWriter(maxChars = maxTextSize, maxUtf8Bytes = maxTextSize)
    } else {
      new ChunkedUtf8Writer(maxTextSize)
    }

  @transient
  private var generator: JacksonGenerator = _

  // Whether a value is being written. It is still set when the next value starts if writing the
  // previous one failed.
  @transient
  private var writing = false

  private def gen: JacksonGenerator = {
    if (generator == null) {
      generator = new JacksonGenerator(
        inputSchema, writer, new JSONOptions(options, timeZoneId.get))
    }
    generator
  }

  // Writes `value` into `gen` according to the given schema; `takeUtf8String` / `takeString`
  // then return the JSON output and reset the buffer.
  @transient
  private lazy val writeValue: Any => Unit = inputSchema match {
    case _: StructType => (row: Any) => gen.write(row.asInstanceOf[InternalRow])
    case _: ArrayType => (arr: Any) => gen.write(arr.asInstanceOf[ArrayData])
    case _: MapType => (map: Any) => gen.write(map.asInstanceOf[MapData])
    case _: VariantType => (v: Any) => gen.write(v.asInstanceOf[VariantVal])
  }

  // A value that failed part-way, such as a malformed variant or one past the size limit, leaves
  // part of its text in the generator and the writer, and the generator inside the array, struct
  // or map it was writing. With the incremental writers, the next value starts on a new generator:
  // dropping the old one without closing it, which would write the closing brackets of its open
  // containers, discards both. Otherwise the writers are kept as before.
  private def startValue(): Unit = {
    if (writing && incremental) {
      generator = null
      writer match {
        case utf8: ChunkedUtf8Writer => utf8.reset()
        case chars: CharArrayWriter => chars.reset()
      }
    }
    writing = true
  }

  private def takeUtf8String(): UTF8String = {
    gen.flush()
    val json = writer match {
      case utf8: ChunkedUtf8Writer => UTF8String.fromBytes(utf8.toByteArrayAndReset())
      case bounded: BoundedCharArrayWriter =>
        try bounded.toCheckedUTF8String() finally bounded.reset()
      case chars: CharArrayWriter =>
        val text = chars.toString
        chars.reset()
        UTF8String.fromString(text)
    }
    writing = false
    json
  }

  private def takeString(): String = {
    gen.flush()
    val json = writer match {
      case utf8: ChunkedUtf8Writer => utf8.toStringAndReset()
      case bounded: BoundedCharArrayWriter =>
        try bounded.toCheckedString() finally bounded.reset()
      case chars: CharArrayWriter =>
        val text = chars.toString
        chars.reset()
        text
    }
    writing = false
    json
  }

  final def evaluate(value: Any): Any = {
    startValue()
    writeValue(value)
    takeUtf8String()
  }

  // Serializes `value` to its JSON text as a Java String, letting callers that need a String skip
  // the `UTF8String` round trip that `evaluate` performs.
  final def evaluateString(value: Any): String = {
    startValue()
    writeValue(value)
    takeString()
  }
}

/**
 * Renders a JSON_OBJECT value by writing every member into one [[JacksonGenerator]] lifecycle,
 * rather than serializing each member separately and splicing the fragments. Shared by the
 * interpreted and codegen paths of `JsonObjectExpr`.
 *
 * `evaluate` takes a carrier row of the already-evaluated members flattened as
 * `[key0, value0, key1, value1, ...]`. Keys are non-null strings: the caller guards them so a null
 * key raises JSON_OBJECT_NULL_KEY before its value is evaluated. Per member it writes the field
 * name then the value -- a raw (`FORMAT JSON`) value spliced verbatim (validated first when it is
 * arbitrary user text), a null written as JSON `null` or dropped under ABSENT ON NULL, any other
 * value rendered through the shared generator's type writer.
 *
 * With `spark.sql.variant.incrementalJsonWriter.enabled` on and a variant in a member's value
 * type, it writes into a `BoundedCharArrayWriter`, which keeps a buffer over 32768 chars only while
 * consecutive rows need it and goes back to 32768 chars after a row that fits, and a row after one
 * that failed part-way starts on a new generator. Otherwise it writes into a `CharArrayWriter` it
 * keeps, through one generator, as before.
 */
case class JsonObjectEvaluator(
    valueTypes: Seq[DataType],
    rawJson: Seq[Boolean],
    needsValidation: Seq[Boolean],
    valueFoldable: Seq[Boolean],
    keepNullMembers: Boolean,
    timeZoneId: String,
    funcName: String) {

  @transient private lazy val incremental: Boolean =
    valueTypes.exists(_.existsRecursively(_.isInstanceOf[VariantType])) &&
      SQLConf.get.getConf(SQLConf.VARIANT_INCREMENTAL_JSON_WRITER_ENABLED)

  // The most chars, and bytes of UTF-8, of a row's text with `incremental`. Tests lower it before
  // the first row.
  private[sql] var maxTextSize: Int = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH

  @transient private lazy val writer: CharArrayWriter = if (incremental) {
    new BoundedCharArrayWriter(maxChars = maxTextSize, maxUtf8Bytes = maxTextSize)
  } else {
    new CharArrayWriter()
  }

  // Schema the generator is initialized with: alternating non-null string keys and the members'
  // value types. Only the per-type value writers and the member-write primitives are used; the
  // whole-row `write` path is never taken.
  @transient private lazy val carrierSchema: StructType = {
    val fields = Array.newBuilder[StructField]
    var i = 0
    while (i < valueTypes.length) {
      fields += StructField(s"k$i", StringType)
      fields += StructField(s"v$i", valueTypes(i))
      i += 1
    }
    StructType(fields.result())
  }

  @transient private var generator: JacksonGenerator = _

  // Built from `generator`, whose output each of them writes to, so rebuilt with it.
  @transient private var valueWriters: Array[(SpecializedGetters, Int) => Unit] = _

  // Whether a row is being written. It is still set when the next row starts if writing the
  // previous one failed.
  @transient private var writing = false

  private def gen: JacksonGenerator = {
    if (generator == null) {
      generator =
        new JacksonGenerator(carrierSchema, writer, new JSONOptions(Map.empty, timeZoneId))
      valueWriters = valueTypes.map(generator.makeValueWriter).toArray
    }
    generator
  }

  // A row that failed part-way, such as on a malformed variant or one past the size limit, leaves
  // part of its text in the generator and the writer, and the generator inside the object it was
  // writing. With `incremental`, the next row starts on a new generator: dropping the old one
  // without closing it, which would write the closing brackets of its open object, discards both.
  // Otherwise the writer and generator are kept as before.
  private def startRow(): Unit = {
    if (writing && incremental) {
      generator = null
      writer.reset()
    }
    writing = true
  }

  @transient private lazy val numMembers: Int = valueTypes.length

  // Flags are indexed per member on every row, so back them with arrays: the caller may pass
  // `List`s (from `visitJsonObject` / the builder), whose per-index lookup is linear.
  @transient private lazy val rawJsonArr: Array[Boolean] = rawJson.toArray
  @transient private lazy val needsValidationArr: Array[Boolean] = needsValidation.toArray
  @transient private lazy val valueFoldableArr: Array[Boolean] = valueFoldable.toArray

  @transient private lazy val formatJsonFactory = new JsonFactory()

  @transient private lazy val cachedValidatedTexts: Array[String] =
    new Array[String](numMembers)

  // Resolved raw text per member, filled by the pre-validation pass in `evaluate` and consumed by
  // the write pass. Reused across rows (one evaluator per task, single-threaded).
  @transient private lazy val rawTexts: Array[String] =
    new Array[String](numMembers)

  // Raw text to splice for member `idx`: a trusted nested constructor as-is; an explicit
  // `FORMAT JSON` string validated once (cached) when foldable, else per row.
  private def rawText(idx: Int, value: UTF8String): String = {
    if (!needsValidationArr(idx)) {
      value.toString
    } else if (valueFoldableArr(idx)) {
      val cached = cachedValidatedTexts(idx)
      if (cached != null) {
        cached
      } else {
        val text = value.toString
        validate(idx, text)
        cachedValidatedTexts(idx) = text
        text
      }
    } else {
      val text = value.toString
      validate(idx, text)
      text
    }
  }

  // A spliced value must be exactly one well-formed JSON value: parse one, reject trailing text.
  private def validate(idx: Int, text: String): Unit = {
    val valid =
      try {
        Utils.tryWithResource(formatJsonFactory.createParser(text)) { parser =>
          if (parser.nextToken() == null) {
            false
          } else {
            parser.skipChildren()
            parser.nextToken() == null
          }
        }
      } catch {
        case _: JsonProcessingException => false
      }
    if (!valid) {
      // Flattened 1-based value-arg position (member `idx` is arg `2*idx+2`).
      throw QueryExecutionErrors.invalidJsonFormatJsonValueError(funcName, idx * 2 + 2, text)
    }
  }

  final def evaluate(row: InternalRow): Any = {
    // Resolve and validate every FORMAT JSON value before touching the generator: a malformed
    // value must raise before any member is written. Otherwise a caught error (e.g. a `try_*`
    // wrapper) would leave the generator mid-object and corrupt the next row that reuses it.
    var i = 0
    while (i < numMembers) {
      val valOrd = i * 2 + 1
      if (rawJsonArr(i) && !row.isNullAt(valOrd)) {
        rawTexts(i) = rawText(i, row.getUTF8String(valOrd))
      }
      i += 1
    }
    startRow()
    val g = gen
    g.writeStartObject()
    i = 0
    while (i < numMembers) {
      val valOrd = i * 2 + 1
      val isNull = row.isNullAt(valOrd)
      if (!isNull || keepNullMembers) {
        g.writeFieldName(row.getUTF8String(i * 2).toString)
        if (isNull) {
          g.writeNull()
        } else if (rawJsonArr(i)) {
          g.writeRawValue(rawTexts(i))
        } else {
          valueWriters(i).apply(row, valOrd)
        }
      }
      i += 1
    }
    g.writeEndObject()
    g.flush()
    val json = writer match {
      case bounded: BoundedCharArrayWriter =>
        try bounded.toCheckedUTF8String() finally bounded.reset()
      case _ =>
        val text = writer.toString
        writer.reset()
        UTF8String.fromString(text)
    }
    writing = false
    json
  }
}

case class SchemaOfJsonEvaluator(options: Map[String, String]) {
  @transient
  private lazy val jsonOptions = new JSONOptions(options, "UTC")

  @transient
  private lazy val jsonFactory = jsonOptions.buildJsonFactory()

  @transient
  private lazy val jsonInferSchema = new JsonInferSchema(jsonOptions)

  final def evaluate(json: UTF8String): Any = {
    val dt = Utils.tryWithResource(CreateJacksonParser.utf8String(jsonFactory, json)) { parser =>
      parser.nextToken()
      // To match with schema inference from JSON datasource.
      jsonInferSchema.inferField(parser) match {
        case st: StructType =>
          jsonInferSchema.canonicalizeType(st, jsonOptions).getOrElse(StructType(Nil))
        case at: ArrayType if at.elementType.isInstanceOf[StructType] =>
          jsonInferSchema
            .canonicalizeType(at.elementType, jsonOptions)
            .map(ArrayType(_, containsNull = at.containsNull))
            .getOrElse(ArrayType(StructType(Nil), containsNull = at.containsNull))
        case other: DataType =>
          jsonInferSchema.canonicalizeType(other, jsonOptions).getOrElse(
            StringType)
      }
    }

    UTF8String.fromString(dt.sql)
  }
}

/**
 * The expression `JsonTuple` will utilize it to support codegen.
 */
case class JsonTupleEvaluator(foldableFieldNames: Array[Option[String]]) {

  import SharedFactory._

  // If processing fails this shared value will be returned.
  @transient private lazy val nullRow: Seq[InternalRow] =
    new GenericInternalRow(Array.ofDim[Any](foldableFieldNames.length)) :: Nil

  // And count the number of foldable fields, we'll use this later to optimize evaluation.
  @transient private lazy val constantFields: Int = foldableFieldNames.count(_ != null)

  private def getFieldNameStrings(fields: Array[UTF8String]): Array[String] = {
    // Evaluate the field names as String rather than UTF8String to
    // optimize lookups from the json token, which is also a String.
    if (constantFields == fields.length) {
      // Typically the user will provide the field names as foldable expressions
      // so we can use the cached copy.
      foldableFieldNames.map(_.orNull)
    } else if (constantFields == 0) {
      // None are foldable so all field names need to be evaluated from the input row.
      fields.map { f => if (f != null) f.toString else null }
    } else {
      // If there is a mix of constant and non-constant expressions
      // prefer the cached copy when available.
      foldableFieldNames.zip(fields).map {
        case (null, f) => if (f != null) f.toString else null
        case (fieldName, _) => fieldName.orNull
      }
    }
  }

  private def parseRow(parser: JsonParser, fieldNames: Array[String]): Seq[InternalRow] = {
    // Only objects are supported.
    if (parser.nextToken() != JsonToken.START_OBJECT) return nullRow

    val row = Array.ofDim[Any](fieldNames.length)

    // Start reading through the token stream, looking for any requested field names.
    while (parser.nextToken() != JsonToken.END_OBJECT) {
      if (parser.getCurrentToken == JsonToken.FIELD_NAME) {
        // Check to see if this field is desired in the output.
        val jsonField = parser.currentName
        var idx = fieldNames.indexOf(jsonField)
        if (idx >= 0) {
          // It is, copy the child tree to the correct location in the output row.
          val output = new ByteArrayOutputStream()

          // Write the output directly to UTF8 encoded byte array.
          if (parser.nextToken() != JsonToken.VALUE_NULL) {
            Utils.tryWithResource(jsonFactory.createGenerator(output, JsonEncoding.UTF8)) {
              generator => copyCurrentStructure(generator, parser)
            }

            val jsonValue = UTF8String.fromBytes(output.toByteArray)

            // SPARK-21804: json_tuple returns null values within repeated columns
            // except the first one; so that we need to check the remaining fields.
            do {
              row(idx) = jsonValue
              idx = fieldNames.indexOf(jsonField, idx + 1)
            } while (idx >= 0)
          }
        }
      }

      // Always skip children, it's cheap enough to do even if copyCurrentStructure was called.
      parser.skipChildren()
    }
    new GenericInternalRow(row) :: Nil
  }

  private def copyCurrentStructure(generator: JsonGenerator, parser: JsonParser): Unit = {
    parser.getCurrentToken match {
      // If the user requests a string field it needs to be returned without enclosing
      // quotes which is accomplished via JsonGenerator.writeRaw instead of JsonGenerator.write.
      case JsonToken.VALUE_STRING if parser.hasTextCharacters =>
        // Slight optimization to avoid allocating a String instance, though the characters
        // still have to be decoded... Jackson doesn't have a way to access the raw bytes.
        generator.writeRaw(parser.getTextCharacters, parser.getTextOffset, parser.getTextLength)

      case JsonToken.VALUE_STRING =>
        // The normal String case, pass it through to the output without enclosing quotes.
        generator.writeRaw(parser.getText)

      case JsonToken.VALUE_NULL =>
        // A special case that needs to be handled outside of this method.
        // If a requested field is null, the result must be null. The easiest
        // way to achieve this is just by ignoring null tokens entirely.
        throw SparkException.internalError("Do not attempt to copy a null field.")

      case _ =>
        // Handle other types including objects, arrays, booleans and numbers.
        generator.copyCurrentStructure(parser)
    }
  }

  final def evaluate(json: UTF8String, fieldNames: Array[UTF8String]): IterableOnce[InternalRow] = {
    if (json == null) return nullRow
    try {
      /* We know the bytes are UTF-8 encoded. Pass a Reader to avoid having Jackson
      detect character encoding which could fail for some malformed strings. */
      Utils.tryWithResource(CreateJacksonParser.utf8String(jsonFactory, json)) { parser =>
        parseRow(parser, getFieldNameStrings(fieldNames))
      }
    } catch {
      case _: JsonProcessingException => nullRow
    }
  }
}

/**
 * The three-state result of navigating a JSON path for `JSON_TABLE`. `get_json_object` collapses
 * "the path is absent" and "the value is JSON null" into a single `null`, which is wrong for
 * `JSON_TABLE`: `EXISTS` must treat a present-but-null value as existing, and a value column must
 * distinguish SQL `NULL` from the literal string `"null"`. This ADT keeps the two cases distinct.
 */
sealed trait JsonPathResult
object JsonPathResult {
  /** The path did not match (the key/index is absent). */
  case object Missing extends JsonPathResult
  /** The path matched a JSON `null` literal. */
  case object NullValue extends JsonPathResult
  /**
   * The path matched a value. `text` is what a value column casts (see
   * [[JsonTableEvaluator.valueText]]), or empty ([[Present]]) when only `EXISTS` columns end at
   * the path.
   */
  case class Found(text: UTF8String) extends JsonPathResult
  /** A match whose value is not read, because only `EXISTS` columns end at the path. */
  val Present: Found = Found(UTF8String.EMPTY_UTF8)
}

/**
 * The result of a single-value [[JsonTableEvaluator.lookup]] for `JSON_VALUE`. A `Scalar` holds
 * the value's cast-ready text (a string's unquoted/unescaped content, a number's or boolean's
 * source text); an object/array match is reported as `NonScalar` without being serialized at all,
 * since `JSON_VALUE` routes non-scalars to ON ERROR.
 */
sealed trait JsonValueLookup
object JsonValueLookup {
  /** The path did not match (routes to ON EMPTY). */
  case object Missing extends JsonValueLookup
  /** The path matched a JSON `null` literal (yields SQL NULL). */
  case object NullValue extends JsonValueLookup
  /** The path matched an object or array, i.e. not a scalar (routes to ON ERROR). */
  case object NonScalar extends JsonValueLookup
  /** The path matched a scalar; `text` is its cast-ready value (strings already unquoted). */
  case class Scalar(text: UTF8String) extends JsonValueLookup
}

/**
 * The result of a single-value [[JsonTableEvaluator.queryLookup]] for `JSON_QUERY`. Unlike
 * [[JsonValueLookup]] -- which reports an object/array match as `NonScalar` without serializing it,
 * since `JSON_VALUE` never returns a non-scalar -- `Found` here always carries the matched value's
 * serialized JSON text (`JSON_QUERY` returns objects, arrays, and scalars alike). `structural`
 * distinguishes an object/array match from a scalar match, which the caller needs for the array
 * wrapper (`WITH CONDITIONAL`) and quotes (`OMIT QUOTES`) behaviors. A JSON `null` literal is a
 * scalar match whose text is `null`, not a distinct case.
 */
sealed trait JsonQueryLookup
object JsonQueryLookup {
  /** The path did not match (routes to ON EMPTY). */
  case object Missing extends JsonQueryLookup
  /**
   * The path matched a value; `raw` is its serialized JSON text (a string is still quoted) and
   * `structural` is true iff the value is an object or array. `unquoted` is the `OMIT QUOTES`
   * form -- a matched JSON string's decoded content (read straight from the parser), and `raw`
   * itself for every other value (objects, arrays, numbers, booleans, and JSON `null`, for which
   * `OMIT QUOTES` is a no-op). Carrying it here lets the caller apply `OMIT QUOTES` without
   * re-parsing the serialized fragment. It differs from `raw` only for a matched string, and only
   * when [[JsonTableEvaluator.queryLookup]] is called with `omitQuotes = true`; the default
   * `KEEP QUOTES` path discards `unquoted` and leaves it equal to `raw`, so the string decode is
   * not paid for. As an optimization, a matched string under `OMIT QUOTES` -- whose `raw` the
   * caller would discard, since `OMIT QUOTES` cannot be combined with a wrapper -- skips
   * serialization entirely, so `raw` then also holds the decoded content.
   */
  case class Found(raw: UTF8String, structural: Boolean, unquoted: UTF8String)
    extends JsonQueryLookup
}

/**
 * A prefix trie over the (wildcard-free) column paths of a single `JSON_TABLE` invocation, built
 * once via [[JsonTableEvaluator.buildPathTrie]] and reused for every row. It lets
 * [[JsonTableEvaluator.navigateAll]] resolve all columns in a single traversal of a row item
 * instead of re-parsing the item once per column.
 *
 * Each node groups the paths that share a common prefix: `named`/`indexed` hold the object-key and
 * array-index steps to child nodes, and `terminals` lists the result-slot indices of the columns
 * whose path ends exactly at this node.
 */
private[expressions] final class JsonTablePathTrie {
  // Result-slot indices of columns whose path terminates at this node.
  var terminals: List[Int] = Nil
  // Whether a value column (not just EXISTS columns) ends here, so the matched value is read.
  var needsValue: Boolean = false
  // Object-key children, keyed by field name.
  val named: mutable.HashMap[String, JsonTablePathTrie] = mutable.HashMap.empty
  // Array-index children, keyed by index.
  val indexed: mutable.HashMap[Long, JsonTablePathTrie] = mutable.HashMap.empty

  def hasChildren: Boolean = named.nonEmpty || indexed.nonEmpty

  /** True if no column path was inserted (e.g. an ordinality-only table): nothing to resolve. */
  def isEmpty: Boolean = terminals.isEmpty && !hasChildren
}

/**
 * The result of positioning a parser at a JSON path for the `JSON_TABLE` row source (see
 * `positionAt`). Like [[JsonPathResult]] it distinguishes a missing path from a JSON `null`, but
 * `AtValue` leaves the parser on the matched value's first token (rather than serializing it) so
 * the caller can read the value from the same parser.
 */
sealed trait PositionResult
object PositionResult {
  /** The path did not match. */
  case object Missing extends PositionResult
  /** The path matched a JSON `null` literal. */
  case object NullValue extends PositionResult
  /** The path matched a value; the parser is positioned at its first token. */
  case object AtValue extends PositionResult
}

/**
 * Token-aware navigation of a `containerPath` shared by the SQL/JSON functions. Three entry
 * points, each with its own path constraints -- so `containerPath` is NOT wildcard-free in general:
 *
 *   - [[streamRows]] -- `JSON_TABLE` rows: given the input, a wildcard-free container path,
 *     whether the row path ended in `[*]`, and the trie of the column paths, checks that the input
 *     is well-formed and then resolves the columns of each row that the
 *     [[org.apache.spark.sql.catalyst.expressions.JsonTable]] generator produces. `$.items[*]`
 *     (containerPath `$.items`, `explodeRoot` = true) explodes an array into rows, which are
 *     resolved one at a time as they are pulled; `$` or `$.x` (`explodeRoot` = false) yields at
 *     most one row, which is resolved before `streamRows` returns.
 *   - [[lookup]] -- `JSON_VALUE` single-scalar extraction, over a wildcard-free path
 *     (`explodeRoot` = false).
 *   - [[pathExists]] -- `JSON_EXISTS` existence test. Here `containerPath` MAY contain wildcards
 *     (`[*]`, `.*`, `['*']`) and is evaluated in SQL/JSON *lax* mode (auto-wrap/unwrap, see
 *     [[anyMatch]]); `explodeRoot` is unused, so construct with `explodeRoot` = false.
 *
 * Unlike `get_json_object`, navigation here is token-aware and distinguishes missing keys from
 * JSON `null` values (see [[JsonPathResult]] / [[PositionResult]]).
 *
 * Every entry point requires the input to be exactly one well-formed JSON value (no trailing
 * garbage, not empty); anything else is treated as malformed, so the caller applies the ON ERROR
 * behavior consistently in both modes.
 */
case class JsonTableEvaluator(containerPath: Seq[PathInstruction], explodeRoot: Boolean) {
  import PathInstruction._
  import SharedFactory._

  /**
   * Resolves the columns of each row selected by the row path, returning the per-column results of
   * each row (see [[navigateAll]]), or `None` if the JSON is null or malformed, or if `[*]` was
   * applied to a non-array (the caller maps `None` to the configured ON ERROR behavior). A
   * well-formed input whose row path matches nothing returns no rows. The slots of columns that
   * are not in `trie` (ordinality columns) stay `Missing`.
   *
   * The input is first checked to be a single well-formed JSON value, so no value of a malformed
   * input is read. The rows of a `[*]` row source are then resolved one at a time as they are
   * pulled, so only one row is held at once, and a consumer that stops early, such as a LIMIT,
   * does not resolve the rest.
   *
   * The check skips values without reading them, so a value that fails only when it is read is
   * found only when its row is resolved. A row path without `[*]` resolves its one row here: a
   * failure Jackson reports as a `JsonProcessingException`, such as a string over its length
   * limit, yields `None`. A `[*]` row source throws the failure while the rows are pulled.
   */
  final def streamRows(
      json: UTF8String,
      trie: JsonTablePathTrie,
      numColumns: Int): Option[Iterator[Array[JsonPathResult]]] = {
    if (json == null || !isSingleWellFormedValue(json)) return None
    // Ownership of `parser` transfers to the row iterator, which closes it; in every other branch
    // it is closed before returning.
    val parser = CreateJacksonParser.utf8String(jsonFactory, json)
    var transferred = false
    try {
      parser.nextToken()
      positionAt(parser, containerPath) match {
        case PositionResult.Missing =>
          Some(Iterator.empty)
        case PositionResult.NullValue =>
          // `[*]` over a non-array is an error; otherwise one row.
          if (explodeRoot) None else Some(Iterator.single(resolveRow(parser, trie, numColumns)))
        case PositionResult.AtValue if !explodeRoot =>
          Some(Iterator.single(resolveRow(parser, trie, numColumns)))
        case PositionResult.AtValue =>
          if (parser.currentToken != JsonToken.START_ARRAY) {
            None
          } else {
            val rows = rowIterator(parser, trie, numColumns)
            transferred = true
            Some(rows)
          }
      }
    } catch {
      case _: JsonProcessingException => None
    } finally {
      if (!transferred) parser.close()
    }
  }

  /** Resolves the columns of the row at the parser's current token, consuming the row. */
  private def resolveRow(
      parser: JsonParser,
      trie: JsonTablePathTrie,
      numColumns: Int): Array[JsonPathResult] = {
    val out = Array.fill[JsonPathResult](numColumns)(JsonPathResult.Missing)
    // No path columns (e.g. an ordinality-only table): nothing to resolve within the row.
    if (trie.isEmpty) skipRest(parser) else navigateAll(parser, trie, out)
    out
  }

  // The parser owned by an outstanding `rowIterator`, or null. `GenerateExec` drains the rows of an
  // input row before it evaluates the next one, so at most one is open per task at a time.
  @transient private var openRowParser: JsonParser = _
  @transient private var completionListenerRegistered = false

  /** Whether a row iterator still holds an open parser (for tests). */
  private[expressions] def hasOpenRowParser: Boolean =
    openRowParser != null && !openRowParser.isClosed

  /**
   * Resolves the rows of the array the `parser` is positioned at (`START_ARRAY`) one at a time. The
   * iterator owns `parser` and closes it once exhausted. The `Generator` API has no close hook, so
   * to also close it when the consumer stops early (e.g. a LIMIT, or a failed cast), one
   * task-completion listener per evaluator, i.e. per task, closes whichever parser is still open,
   * rather than one listener per input row.
   */
  private def rowIterator(
      parser: JsonParser,
      trie: JsonTablePathTrie,
      numColumns: Int): Iterator[Array[JsonPathResult]] = {
    openRowParser = parser
    if (!completionListenerRegistered) {
      Option(TaskContext.get()).foreach { tc =>
        tc.addTaskCompletionListener[Unit] { _ =>
          val p = openRowParser
          if (p != null && !p.isClosed) p.close()
        }
        completionListenerRegistered = true
      }
    }
    new Iterator[Array[JsonPathResult]] {
      private var token = parser.nextToken()

      override def hasNext: Boolean = {
        val more = token != null && token != JsonToken.END_ARRAY
        if (!more) close()
        more
      }

      override def next(): Array[JsonPathResult] = {
        val row = resolveRow(parser, trie, numColumns)
        token = parser.nextToken()
        row
      }

      private def close(): Unit = {
        if (!parser.isClosed) parser.close()
        if (openRowParser eq parser) openRowParser = null
      }
    }
  }

  /**
   * Returns true if the input is exactly one well-formed JSON value with no trailing content, so a
   * valid prefix followed by garbage, or an empty document, is malformed.
   */
  private def isSingleWellFormedValue(json: UTF8String): Boolean = {
    try {
      Utils.tryWithResource(CreateJacksonParser.utf8String(jsonFactory, json)) { parser =>
        parser.nextToken() != null && { parser.skipChildren(); parser.nextToken() == null }
      }
    } catch {
      case _: JsonProcessingException => false
    }
  }

  /**
   * Resolves `containerPath` against a single JSON value for `JSON_VALUE`, preserving the missing /
   * JSON-null / found distinction. Returns:
   *
   *   - `None` if the input is not a single well-formed JSON value (malformed / trailing garbage /
   *     empty);
   *   - `Some(Missing)` if the path matches nothing;
   *   - `Some(NullValue)` if the path matches an explicit JSON `null`;
   *   - `Some(NonScalar)` if the path matches an object or array;
   *   - `Some(Scalar(text))` if the path matches a scalar, where `text` is its cast-ready value --
   *     a string's unquoted/unescaped content, a number's or boolean's source text (see
   *     [[scalarAt]]).
   *
   * A `null` input is the caller's responsibility. `explodeRoot` is ignored: this is a single-value
   * lookup, so construct the evaluator with `explodeRoot = false`.
   *
   * A single parser both navigates the path and validates well-formedness: after the matched value
   * is captured (or the path is found missing), [[drainToRootEnd]] consumes the rest of the root
   * value and rejects any trailing content, so a valid prefix followed by garbage (or a second
   * root value) is rejected exactly as a fully malformed document is. This avoids the extra
   * O(document size) pass that a separate validation scan would add per row.
   */
  final def lookup(json: UTF8String): Option[JsonValueLookup] = {
    Utils.tryWithResource(CreateJacksonParser.utf8String(jsonFactory, json)) { parser =>
      try {
        if (parser.nextToken() == null) {
          None // empty or whitespace-only
        } else {
          val result = positionAt(parser, containerPath) match {
            case PositionResult.Missing => JsonValueLookup.Missing
            case PositionResult.NullValue => JsonValueLookup.NullValue
            case PositionResult.AtValue => scalarAt(parser)
          }
          // Reject a valid prefix trailed by extra content, keeping malformed-input semantics
          // identical to the array row source (which validates the whole document up front).
          if (drainToRootEnd(parser)) Some(result) else None
        }
      } catch {
        case _: JsonProcessingException => None
      }
    }
  }

  /**
   * Resolves `containerPath` against a single JSON value for `JSON_QUERY`, serializing the matched
   * value to JSON text. Returns:
   *
   *   - `None` if the input is not a single well-formed JSON value (malformed / trailing garbage /
   *     empty), which the caller maps to ON ERROR;
   *   - `Some(Missing)` if the path matches nothing (ON EMPTY);
   *   - `Some(Found(raw, structural, unquoted))` if the path matches, where `raw` is the value's
   *     serialized JSON text, `structural` is true for an object or array (as opposed to a scalar,
   *     including a JSON `null`, whose text is `null`), and `unquoted` is the `OMIT QUOTES` form
   *     (a matched JSON string's decoded content; `raw` for every other value).
   *
   * `omitQuotes` mirrors the caller's `OMIT QUOTES` clause: only a matched JSON string's `unquoted`
   * form differs from `raw`, and only `OMIT QUOTES` consumes it, so the decode-and-allocate is done
   * for a string only when `omitQuotes` is true -- the default `KEEP QUOTES` path leaves `unquoted`
   * equal to `raw` and skips the work.
   *
   * A `null` input is the caller's responsibility. Like [[lookup]] this navigates and validates
   * with a single parser: after the matched value is serialized (which consumes it),
   * [[drainToRootEnd]]
   * walks out of the enclosing containers and rejects any trailing content, so a valid prefix
   * followed by garbage is rejected exactly as a fully malformed document is.
   */
  final def queryLookup(json: UTF8String, omitQuotes: Boolean): Option[JsonQueryLookup] = {
    Utils.tryWithResource(CreateJacksonParser.utf8String(jsonFactory, json)) { parser =>
      try {
        if (parser.nextToken() == null) {
          None // empty or whitespace-only
        } else {
          val result = positionAt(parser, containerPath) match {
            case PositionResult.Missing => JsonQueryLookup.Missing
            // A JSON `null` literal is a scalar value for JSON_QUERY: serialize it to the text
            // `null` rather than reporting it specially. The parser is positioned on the token.
            case PositionResult.NullValue =>
              val raw = serializeCurrentValue(parser)
              JsonQueryLookup.Found(raw, structural = false, unquoted = raw)
            case PositionResult.AtValue =>
              parser.currentToken match {
                case JsonToken.START_OBJECT | JsonToken.START_ARRAY =>
                  val raw = serializeCurrentValue(parser)
                  JsonQueryLookup.Found(raw, structural = true, unquoted = raw)
                case JsonToken.VALUE_STRING if omitQuotes =>
                  // `OMIT QUOTES` returns the string's decoded content and cannot be combined with
                  // an array wrapper (rejected at analysis time), so the serialized (re-quoted)
                  // `raw` form would be discarded on this branch. Decode straight from the parser
                  // and carry it as both fields, skipping the wasted `serializeCurrentValue`. Only
                  // `OMIT QUOTES` reaches here; a `KEEP QUOTES` string falls through below.
                  val unquoted = UTF8String.fromString(parser.getText)
                  JsonQueryLookup.Found(unquoted, structural = false, unquoted)
                case _ =>
                  // A non-string scalar (number/boolean), for which `OMIT QUOTES` is a no-op, or a
                  // string under the default `KEEP QUOTES` (its decoded form is never used): the
                  // `unquoted` form is just `raw`, so no separate decode is needed.
                  val raw = serializeCurrentValue(parser)
                  JsonQueryLookup.Found(raw, structural = false, unquoted = raw)
              }
          }
          if (drainToRootEnd(parser)) Some(result) else None
        }
      } catch {
        case _: JsonProcessingException => None
      }
    }
  }

  /**
   * Classifies the value the parser is positioned at (the `AtValue` case of [[positionAt]]) for a
   * `JSON_VALUE` [[lookup]], avoiding the round trip of serializing the value with
   * [[serializeCurrentValue]] and parsing it again to remove a string's quotes:
   *
   *   - an object or array is consumed with `skipChildren` -- so [[drainToRootEnd]] can still walk
   *     back out and validate the document -- and reported as `NonScalar`, never serialized, since
   *     `JSON_VALUE` routes non-scalars to ON ERROR and so never needs the value;
   *   - a scalar's cast-ready text is read straight from the parser via `getText`, which returns a
   *     string's unquoted, unescaped content and a number's or boolean's verbatim source characters
   *     (so a high-precision fraction reaches a DECIMAL/STRING cast intact, as with
   *     `copyCurrentStructureExact`).
   *
   * A JSON `null` never reaches here -- [[positionAt]] reports it as `NullValue`.
   */
  private def scalarAt(parser: JsonParser): JsonValueLookup = parser.currentToken match {
    case JsonToken.START_OBJECT | JsonToken.START_ARRAY =>
      parser.skipChildren()
      JsonValueLookup.NonScalar
    case _ =>
      JsonValueLookup.Scalar(UTF8String.fromString(parser.getText))
  }

  /**
   * Finishes consuming the root JSON value the `parser` is partway through and verifies nothing
   * follows it, returning false if the input is truncated or has trailing content. Callers navigate
   * to (and serialize) a matched value with the same parser, which can leave it positioned inside
   * the enclosing containers; this walks back out to the root and confirms the document held
   * exactly one well-formed value.
   */
  private def drainToRootEnd(parser: JsonParser): Boolean = {
    // Walk out of any still-open containers, consuming the remainder of the root value.
    while (!parser.getParsingContext.inRoot) {
      if (parser.nextToken() == null) return false // truncated mid-value
    }
    // At the root now: exactly one value was present iff nothing remains.
    parser.nextToken() == null
  }

  /**
   * Tests whether `containerPath` matches at least one item in a single JSON document, evaluated in
   * SQL/JSON *lax* mode (see [[anyMatch]]): wildcards are supported and a structural mismatch is a
   * non-match rather than an error. Returns `Some(true)` if the path matches (including a match
   * whose value is an explicit JSON `null`), `Some(false)` if it matches nothing, and `None` if the
   * input is not a single well-formed JSON value (malformed / trailing garbage / empty). Does not
   * serialize the matched value. A `null` input is the caller's responsibility; `explodeRoot` is
   * ignored (construct the evaluator with `explodeRoot = false`).
   *
   * A single parser both navigates the path and validates well-formedness: after the match
   * decision, [[drainToRootEnd]] consumes the rest of the root value and rejects any trailing
   * content, so a valid prefix followed by garbage (or a second root value) is malformed exactly as
   * a fully bad document is. This avoids the extra O(document size) pass that a
   * separate validation scan would add per row.
   */
  final def pathExists(json: UTF8String): Option[Boolean] = {
    Utils.tryWithResource(CreateJacksonParser.utf8String(jsonFactory, json)) { parser =>
      try {
        if (parser.nextToken() == null) {
          None // empty or whitespace-only
        } else {
          val exists = anyMatch(parser, containerPath)
          if (drainToRootEnd(parser)) Some(exists) else None
        }
      } catch {
        case _: JsonProcessingException => None
      }
    }
  }

  /**
   * Returns whether `path` matches at least one item within the JSON value at the parser's current
   * token, evaluated in SQL/JSON *lax* mode (the `JSON_EXISTS` default, matching Oracle and
   * PostgreSQL):
   *   - wildcards are supported: `[*]` (any array element) and `.*` / `['*']` (any object member);
   *   - arrays are auto-unwrapped, i.e. a member/index/wildcard step applied to an array is applied
   *     to each element (so `$.a.b` matches when `a` is an array of objects each having `b`);
   *   - a non-array is auto-wrapped as a single-element array, so `[*]` / `[0]` match the value;
   *   - a structural mismatch (e.g. a member step on a scalar) is a non-match, never an error.
   *
   * Invariant: the parser enters positioned on the first token of the current value and leaves
   * positioned on that value's last token -- the value is always fully consumed, even after a match
   * is found -- so wildcard branches compose and [[drainToRootEnd]] can validate trailing content.
   */
  private def anyMatch(parser: JsonParser, path: Seq[PathInstruction]): Boolean = {
    path match {
      case Nil =>
        // End of path: the current value is present (including a JSON null) -> a match. Consume it.
        parser.skipChildren()
        true

      case Key :: Named(name) :: rest =>
        parser.currentToken match {
          case JsonToken.START_OBJECT =>
            // First-match semantics for a named key: only the first member with this name is
            // followed, so a duplicate key later in the object is ignored. This matches the
            // first-match `positionAt` / `navigateAll` used by `JSON_VALUE` / `JSON_TABLE`, so a
            // path resolves consistently across the JSON functions. The whole object is still
            // drained (subsequent members skipped) to keep the parser-position invariant.
            var found = false
            var matched = false
            var token = parser.nextToken()
            while (token != null && token != JsonToken.END_OBJECT) {
              val matches = !matched && parser.currentName == name
              parser.nextToken() // move onto the value; each branch consumes it
              if (matches) {
                matched = true
                if (anyMatch(parser, rest)) found = true
              } else {
                parser.skipChildren()
              }
              token = parser.nextToken()
            }
            found
          case JsonToken.START_ARRAY =>
            forEachElement(parser)(anyMatch(parser, path)) // lax auto-unwrap: apply to each element
          case _ =>
            false // member accessor on a scalar: no match (the scalar is already fully consumed)
        }

      case Subscript :: Index(index) :: rest =>
        parser.currentToken match {
          case JsonToken.START_ARRAY =>
            var found = false
            var i = 0L
            var token = parser.nextToken()
            while (token != null && token != JsonToken.END_ARRAY) {
              if (i == index) {
                if (anyMatch(parser, rest)) found = true
              } else {
                parser.skipChildren()
              }
              i += 1
              token = parser.nextToken()
            }
            found
          case _ =>
            // lax auto-wrap: a non-array is a single-element array; [0] matches, [i>0] does not.
            if (index == 0) {
              anyMatch(parser, rest)
            } else {
              parser.skipChildren() // consume the wrapped value to keep the invariant
              false
            }
        }

      case Subscript :: Wildcard :: rest =>
        parser.currentToken match {
          case JsonToken.START_ARRAY =>
            forEachElement(parser)(anyMatch(parser, rest))
          case _ =>
            anyMatch(parser, rest) // lax auto-wrap: a non-array is a single-element array
        }

      case Wildcard :: rest =>
        parser.currentToken match {
          case JsonToken.START_OBJECT =>
            var found = false
            var token = parser.nextToken()
            while (token != null && token != JsonToken.END_OBJECT) {
              parser.nextToken() // move onto the member value
              if (found) parser.skipChildren() else if (anyMatch(parser, rest)) found = true
              token = parser.nextToken()
            }
            found
          case JsonToken.START_ARRAY =>
            forEachElement(parser)(anyMatch(parser, path)) // lax auto-unwrap: apply to each element
          case _ =>
            false // member wildcard on a scalar: no members
        }

      case _ =>
        // Unreachable: JsonPathParser only produces the instruction pairs handled above.
        parser.skipChildren()
        false
    }
  }

  /**
   * Iterates the array the parser is positioned on (its current token is `START_ARRAY`), evaluating
   * `matchElement` once per element with the parser positioned on that element's first token; each
   * call must fully consume its element. Returns whether any element matched, and always drains the
   * whole array, leaving the parser on the closing `END_ARRAY`. Once a match is found the remaining
   * elements are skipped, not matched (existence short-circuits, but the array is still drained).
   */
  private def forEachElement(parser: JsonParser)(matchElement: => Boolean): Boolean = {
    var found = false
    var token = parser.nextToken()
    while (token != null && token != JsonToken.END_ARRAY) {
      if (found) parser.skipChildren() else if (matchElement) found = true
      token = parser.nextToken()
    }
    found
  }

  /**
   * Navigates `path` and leaves the parser positioned at the first token of the matched value
   * (returning `AtValue`), or returns `Missing`/`NullValue`. Unlike the column projection traversal
   * ([[navigateAll]]), this does not read the value or finish consuming the enclosing containers --
   * the caller reads the row or rows, or the single matched value, from the current position.
   */
  private def positionAt(parser: JsonParser, path: Seq[PathInstruction]): PositionResult = {
    path match {
      case Nil =>
        if (parser.currentToken == JsonToken.VALUE_NULL) PositionResult.NullValue
        else PositionResult.AtValue

      case Key :: Named(name) :: rest =>
        if (parser.currentToken != JsonToken.START_OBJECT) {
          skipRest(parser)
          PositionResult.Missing
        } else {
          var token = parser.nextToken()
          while (token != null && token != JsonToken.END_OBJECT) {
            if (parser.currentName == name) {
              parser.nextToken() // move onto the value; stop here (first match wins)
              return positionAt(parser, rest)
            }
            parser.nextToken()
            parser.skipChildren()
            token = parser.nextToken()
          }
          PositionResult.Missing
        }

      case Subscript :: Index(index) :: rest =>
        if (parser.currentToken != JsonToken.START_ARRAY) {
          skipRest(parser)
          PositionResult.Missing
        } else {
          var i = 0L
          var token = parser.nextToken()
          while (token != null && token != JsonToken.END_ARRAY) {
            if (i == index) {
              return positionAt(parser, rest)
            }
            parser.skipChildren()
            i += 1
            token = parser.nextToken()
          }
          PositionResult.Missing
        }

      case _ =>
        // Should not happen: JSON_TABLE paths are validated to be simple and wildcard-free.
        skipRest(parser)
        PositionResult.Missing
    }
  }

  /**
   * Resolves every column of `trie` against the value at the parser's current token in a single
   * traversal, writing each matched terminal's [[JsonPathResult]] into `out` at its slot index, and
   * consumes the value. Only the simple wildcard-free instruction set produced for `JSON_TABLE`
   * paths is modeled by the trie (`Key`/`Named` object steps and `Subscript`/`Index` array steps).
   *
   * Slots left untouched keep their initial `Missing`. A matched value is stored as the text that a
   * value column casts (see [[valueText]]), or as [[JsonPathResult.Present]] when only `EXISTS`
   * columns end at the path.
   */
  private def navigateAll(
      parser: JsonParser,
      trie: JsonTablePathTrie,
      out: Array[JsonPathResult]): Unit = {
    val isNull = parser.currentToken == JsonToken.VALUE_NULL

    if (!trie.hasChildren) {
      // Leaf node: every column terminates here, so just record the current value (or null) and
      // consume it. This is the common case for disjoint column paths.
      if (trie.terminals.nonEmpty) {
        val result = if (isNull) {
          JsonPathResult.NullValue
        } else if (trie.needsValue) {
          JsonPathResult.Found(valueText(parser))
        } else {
          skipRest(parser)
          JsonPathResult.Present
        }
        trie.terminals.foreach(out(_) = result)
      } else {
        skipRest(parser)
      }
    } else if (trie.terminals.nonEmpty && !isNull) {
      // A column path both ends here and extends deeper (e.g. `$.a` alongside `$.a.b`).
      parser.currentToken match {
        case JsonToken.START_OBJECT | JsonToken.START_ARRAY if trie.needsValue =>
          // Serialize the value once for the terminals, then parse that fragment to resolve the
          // deeper columns -- this rare prefix overlap is the only place within a single traversal
          // that a value is parsed more than once, and even then the deeper columns are resolved
          // in a single sub-traversal.
          val result = JsonPathResult.Found(serializeCurrentValue(parser))
          trie.terminals.foreach(out(_) = result)
          Utils.tryWithResource(CreateJacksonParser.utf8String(jsonFactory, result.text)) { sub =>
            sub.nextToken()
            descendInto(sub, trie, out)
          }
        case JsonToken.START_OBJECT | JsonToken.START_ARRAY =>
          // Only EXISTS columns end here, so the value is not needed: descend directly.
          trie.terminals.foreach(out(_) = JsonPathResult.Present)
          descendInto(parser, trie, out)
        case _ =>
          // A scalar has no children, so the deeper columns stay Missing.
          val result =
            if (trie.needsValue) JsonPathResult.Found(valueText(parser)) else JsonPathResult.Present
          trie.terminals.foreach(out(_) = result)
      }
    } else {
      // Descend for the deeper columns. Any terminal ending at this node resolves to `NullValue`:
      // the earlier `!isNull` branch already handled non-null terminals, so a terminal reaching
      // here means the value is a JSON null. Descendant-only slots that do not match stay `Missing`
      // (a null has no children, so `descendInto` skips it and leaves them untouched).
      if (trie.terminals.nonEmpty) trie.terminals.foreach(out(_) = JsonPathResult.NullValue)
      descendInto(parser, trie, out)
    }
  }

  /**
   * Returns the text that a value column casts for the non-null value at the parser's current
   * token, and consumes the value: a string's unescaped content, `true`/`false`, an object's or
   * array's JSON text, or a number as [[serializeCurrentValue]] writes it (`BigDecimal.toString`
   * for a fraction or exponent, so precision is kept, or the source text for an exponent beyond
   * `BigDecimal`'s range), without creating a generator for scalars.
   */
  private def valueText(parser: JsonParser): UTF8String = parser.currentToken match {
    case JsonToken.START_OBJECT | JsonToken.START_ARRAY =>
      serializeCurrentValue(parser)
    case JsonToken.VALUE_NUMBER_INT | JsonToken.VALUE_NUMBER_FLOAT =>
      try {
        UTF8String.fromString(parser.getNumberValueExact.toString)
      } catch {
        case _: NumberFormatException if parser.currentToken == JsonToken.VALUE_NUMBER_FLOAT =>
          UTF8String.fromString(parser.getText)
      }
    case _ =>
      UTF8String.fromString(parser.getText)
  }

  /**
   * Descends into the object or array at the parser's current token, dispatching each matching
   * field/element to the corresponding child trie node via [[navigateAll]] and skipping the rest.
   * A scalar (or JSON null) has no children, so the whole value is skipped and the deeper columns
   * are left as `Missing`.
   */
  private def descendInto(
      parser: JsonParser,
      trie: JsonTablePathTrie,
      out: Array[JsonPathResult]): Unit = {
    parser.currentToken match {
      case JsonToken.START_OBJECT if trie.named.isEmpty =>
        // No object-key columns descend here (only array-index paths): skip the whole object.
        skipRest(parser)

      case JsonToken.START_OBJECT =>
        // First match wins for duplicate keys: once a trie key has been dispatched, later fields
        // with the same name are skipped.
        val consumed = mutable.HashSet.empty[String]
        var token = parser.nextToken()
        while (token != null && token != JsonToken.END_OBJECT) {
          val name = parser.currentName
          val child = trie.named.get(name)
          parser.nextToken() // move onto the field value
          if (child.isDefined && consumed.add(name)) {
            navigateAll(parser, child.get, out)
          } else {
            parser.skipChildren()
          }
          token = parser.nextToken()
        }

      case JsonToken.START_ARRAY if trie.indexed.isEmpty =>
        // No array-index columns descend here (only object-key paths): skip the whole array.
        skipRest(parser)

      case JsonToken.START_ARRAY =>
        var i = 0L
        var token = parser.nextToken()
        while (token != null && token != JsonToken.END_ARRAY) {
          val child = trie.indexed.get(i)
          if (child.isDefined) {
            navigateAll(parser, child.get, out)
          } else {
            parser.skipChildren()
          }
          i += 1
          token = parser.nextToken()
        }

      case _ =>
        // A scalar where some columns expected to descend: those stay Missing.
        skipRest(parser)
    }
  }

  /** Skips the remainder of the value at the parser's current token. */
  private def skipRest(parser: JsonParser): Unit = parser.skipChildren()

  /**
   * Serializes the value at the parser's current token to its raw JSON text. Strings keep their
   * enclosing quotes, so the result is always a re-parseable JSON fragment (this matters because a
   * matched value may be parsed again to resolve deeper `JSON_TABLE` columns).
   */
  private def serializeCurrentValue(parser: JsonParser): UTF8String = {
    val output = new ByteArrayOutputStream()
    Utils.tryWithResource(jsonFactory.createGenerator(output, JsonEncoding.UTF8)) {
      generator => copyCurrentValueExact(generator, parser)
    }
    UTF8String.fromBytes(output.toByteArray)
  }

  /**
   * Copies the value at the parser's current token with Jackson's `copyCurrentStructureExact`,
   * leaving the parser on the value's last token. The exact copy writes a floating-point number
   * through `BigDecimal`, so a high-precision fraction keeps all its digits instead of being
   * rounded to a double. For a number whose exponent `BigDecimal` cannot hold (e.g.
   * `1e9999999999`), Jackson throws `NumberFormatException` with the parser still on that number
   * and nothing written for it. The number is then written as its source text, and the containers
   * still open around it are finished here, copying each remaining member the same way.
   */
  private def copyCurrentValueExact(generator: JsonGenerator, parser: JsonParser): Unit = {
    val token = parser.currentToken
    val depth = parser.getParsingContext.getNestingDepth
    try {
      generator.copyCurrentStructureExact(parser)
    } catch {
      case _: NumberFormatException if parser.currentToken == JsonToken.VALUE_NUMBER_FLOAT =>
        generator.writeNumber(parser.getText)
        // The depth of the context around the value. On its first token, a container is already
        // in its own context.
        val outerDepth = if (token.isStructStart) depth - 1 else depth
        while (parser.getParsingContext.getNestingDepth > outerDepth) {
          parser.nextToken() match {
            case JsonToken.END_OBJECT => generator.writeEndObject()
            case JsonToken.END_ARRAY => generator.writeEndArray()
            case JsonToken.FIELD_NAME => generator.writeFieldName(parser.currentName)
            case _ => copyCurrentValueExact(generator, parser)
          }
        }
    }
  }

  /**
   * Builds the prefix trie that lets [[streamRows]] resolve every column path in one pass. The
   * `paths` are indexed by result slot; a slot whose `include` is false (an ordinality column,
   * which has no JSON path) contributes nothing to the trie -- note this is distinct from a root
   * path `$`, which is an *empty but included* path that must resolve to the whole item. A slot
   * whose `needsValue` is false (an EXISTS column) only needs to know whether its path matches.
   * Call once per `JSON_TABLE` invocation and reuse the result for every row.
   */
  def buildPathTrie(
      paths: Array[Seq[PathInstruction]],
      include: Array[Boolean],
      needsValue: Array[Boolean]): JsonTablePathTrie = {
    val root = new JsonTablePathTrie
    var slot = 0
    while (slot < paths.length) {
      if (include(slot)) insertPath(root, paths(slot), slot, needsValue(slot))
      slot += 1
    }
    root
  }

  private def insertPath(
      root: JsonTablePathTrie,
      path: Seq[PathInstruction],
      slot: Int,
      needsValue: Boolean): Unit = {
    var node = root
    var rest = path
    var valid = true
    while (rest.nonEmpty && valid) {
      rest match {
        case Key :: Named(name) :: tail =>
          node = node.named.getOrElseUpdate(name, new JsonTablePathTrie)
          rest = tail
        case Subscript :: Index(index) :: tail =>
          node = node.indexed.getOrElseUpdate(index, new JsonTablePathTrie)
          rest = tail
        case _ =>
          // Should not happen: JSON_TABLE column paths are validated to be simple and
          // wildcard-free. Drop the slot rather than mis-resolve it (it will read as Missing).
          valid = false
      }
    }
    if (valid) {
      node.terminals ::= slot
      node.needsValue ||= needsValue
    }
  }
}

/**
 * The expression `GetJsonObject` will utilize it to support codegen.
 */
case class GetJsonObjectEvaluator(cachedPath: UTF8String) {
  import com.fasterxml.jackson.core.JsonToken._
  import PathInstruction._
  import SharedFactory._
  import WriteStyle._

  def this() = this(null)

  @transient
  private lazy val parsedPath: Option[List[PathInstruction]] = parsePath(cachedPath)

  @transient
  private var jsonStr: UTF8String = _

  @transient
  private var pathStr: UTF8String = _

  @transient
  private lazy val outputBuffer = new ByteArrayOutputStream()

  def setJson(arg: UTF8String): Unit = {
    jsonStr = arg
  }

  def setPath(arg: UTF8String): Unit = {
    pathStr = arg
  }

  def evaluate(): Any = {
    if (jsonStr == null) return null

    val parsed = if (cachedPath != null) {
      parsedPath
    } else {
      parsePath(pathStr)
    }

    if (parsed.isDefined) {
      try {
        /* We know the bytes are UTF-8 encoded. Pass a Reader to avoid having Jackson
          detect character encoding which could fail for some malformed strings */
        Utils.tryWithResource(CreateJacksonParser.utf8String(jsonFactory, jsonStr)) { parser =>
          outputBuffer.reset()
          val matched = Utils.tryWithResource(
            jsonFactory.createGenerator(outputBuffer, JsonEncoding.UTF8)) { generator =>
            parser.nextToken()
            evaluatePath(parser, generator, RawStyle, parsed.get)
          }
          if (matched) {
            UTF8String.fromBytes(outputBuffer.toByteArray)
          } else {
            null
          }
        }
      } catch {
        case _: JsonProcessingException => null
      }
    } else {
      null
    }
  }

  private def parsePath(path: UTF8String): Option[List[PathInstruction]] = {
    if (path != null) {
      JsonPathParser.parse(path.toString)
    } else {
      None
    }
  }

  // advance to the desired array index, assumes to start at the START_ARRAY token
  private def arrayIndex(p: JsonParser, f: () => Boolean): Long => Boolean = {
    case _ if p.getCurrentToken == END_ARRAY =>
      // terminate, nothing has been written
      false

    case 0 =>
      // we've reached the desired index
      val dirty = f()

      while (p.nextToken() != END_ARRAY) {
        // advance the token stream to the end of the array
        p.skipChildren()
      }

      dirty

    case i if i > 0 =>
      // skip this token and evaluate the next
      p.skipChildren()
      p.nextToken()
      arrayIndex(p, f)(i - 1)
  }

  /**
   * Evaluate a list of JsonPath instructions, returning a bool that indicates if any leaf nodes
   * have been written to the generator
   */
  private def evaluatePath(
      p: JsonParser,
      g: JsonGenerator,
      style: WriteStyle,
      path: List[PathInstruction]): Boolean = {
    (p.getCurrentToken, path) match {
      case (VALUE_STRING, Nil) if style == RawStyle =>
        // there is no array wildcard or slice parent, emit this string without quotes
        if (p.hasTextCharacters) {
          g.writeRaw(p.getTextCharacters, p.getTextOffset, p.getTextLength)
        } else {
          g.writeRaw(p.getText)
        }
        true

      case (START_ARRAY, Nil) if style == FlattenStyle =>
        // flatten this array into the parent
        var dirty = false
        while (p.nextToken() != END_ARRAY) {
          dirty |= evaluatePath(p, g, style, Nil)
        }
        dirty

      case (_, Nil) =>
        // general case: just copy the child tree verbatim
        g.copyCurrentStructure(p)
        true

      case (START_OBJECT, Key :: xs) =>
        var dirty = false
        while (p.nextToken() != END_OBJECT) {
          if (dirty) {
            // once a match has been found we can skip other fields
            p.skipChildren()
          } else {
            dirty = evaluatePath(p, g, style, xs)
          }
        }
        dirty

      case (START_ARRAY, Subscript :: Wildcard :: Subscript :: Wildcard :: xs) =>
        // special handling for the non-structure preserving double wildcard behavior in Hive
        var dirty = false
        g.writeStartArray()
        while (p.nextToken() != END_ARRAY) {
          dirty |= evaluatePath(p, g, FlattenStyle, xs)
        }
        g.writeEndArray()
        dirty

      case (START_ARRAY, Subscript :: Wildcard :: xs) if style != QuotedStyle =>
        // retain Flatten, otherwise use Quoted... cannot use Raw within an array
        val nextStyle = style match {
          case RawStyle => QuotedStyle
          case FlattenStyle => FlattenStyle
          case QuotedStyle => throw SparkException.internalError("Unexpected the quoted style.")
        }

        // temporarily buffer child matches, the emitted json will need to be
        // modified slightly if there is only a single element written
        val buffer = new StringWriter()

        var dirty = 0
        Utils.tryWithResource(jsonFactory.createGenerator(buffer)) { flattenGenerator =>
          flattenGenerator.writeStartArray()

          while (p.nextToken() != END_ARRAY) {
            // track the number of array elements and only emit an outer array if
            // we've written more than one element, this matches Hive's behavior
            dirty += (if (evaluatePath(p, flattenGenerator, nextStyle, xs)) 1 else 0)
          }
          flattenGenerator.writeEndArray()
        }

        val buf = buffer.getBuffer
        if (dirty > 1) {
          g.writeRawValue(buf.toString)
        } else if (dirty == 1) {
          // remove outer array tokens
          g.writeRawValue(buf.substring(1, buf.length() - 1))
        } // else do not write anything

        dirty > 0

      case (START_ARRAY, Subscript :: Wildcard :: xs) =>
        var dirty = false
        g.writeStartArray()
        while (p.nextToken() != END_ARRAY) {
          // wildcards can have multiple matches, continually update the dirty count
          dirty |= evaluatePath(p, g, QuotedStyle, xs)
        }
        g.writeEndArray()

        dirty

      case (START_ARRAY, Subscript :: Index(idx) :: (xs@Subscript :: Wildcard :: _)) =>
        p.nextToken()
        // we're going to have 1 or more results, switch to QuotedStyle
        arrayIndex(p, () => evaluatePath(p, g, QuotedStyle, xs))(idx)

      case (START_ARRAY, Subscript :: Index(idx) :: xs) =>
        p.nextToken()
        arrayIndex(p, () => evaluatePath(p, g, style, xs))(idx)

      case (FIELD_NAME, Named(name) :: xs) if p.currentName == name =>
        // exact field match
        if (p.nextToken() != JsonToken.VALUE_NULL) {
          evaluatePath(p, g, style, xs)
        } else {
          false
        }

      case (FIELD_NAME, Wildcard :: xs) =>
        // wildcard field match
        p.nextToken()
        evaluatePath(p, g, style, xs)

      case _ =>
        p.skipChildren()
        false
    }
  }
}

/**
 * Evaluates multiple simple object-key and array-index JSON paths in one parse.
 */
case class MultiGetJsonObjectEvaluator(
    fallbackPaths: Seq[UTF8String],
    simplePaths: Seq[Seq[GetJsonObject.SimpleJsonPathSegment]]) {
  import SharedFactory._

  require(fallbackPaths.nonEmpty && simplePaths.length == fallbackPaths.length)

  @transient
  private lazy val useTopLevelFastPath: Boolean =
    simplePaths.forall {
      case Seq(_: GetJsonObject.NamedPathSegment) => true
      case _ => false
    } && simplePaths.distinct.length == simplePaths.length

  @transient
  private lazy val topLevelFieldToOrdinal: Map[String, Int] =
    simplePaths.zipWithIndex.map { case (path, ordinal) =>
      path.head.asInstanceOf[GetJsonObject.NamedPathSegment].name -> ordinal
    }.toMap

  @transient
  private lazy val pathTrie: MultiGetJsonObjectEvaluator.PathTrieNode =
    MultiGetJsonObjectEvaluator.buildPathTrie(simplePaths)

  @transient
  private lazy val nullRow: InternalRow =
    new GenericInternalRow(Array.ofDim[Any](fallbackPaths.length))

  @transient
  private lazy val fallbackEvaluators: Seq[GetJsonObjectEvaluator] =
    fallbackPaths.map(new GetJsonObjectEvaluator(_))

  @transient
  private lazy val outputBuffer = new ByteArrayOutputStream()

  private def fallback(json: UTF8String): InternalRow = {
    new GenericInternalRow(fallbackEvaluators.map { evaluator =>
      evaluator.setJson(json)
      evaluator.evaluate()
    }.toArray)
  }

  def evaluate(json: UTF8String): InternalRow = {
    if (json == null) return null

    val values = Array.ofDim[Any](fallbackPaths.length)
    val matched = Array.ofDim[Boolean](fallbackPaths.length)

    try {
      val validRoot = Utils.tryWithResource(
        CreateJacksonParser.utf8String(jsonFactory, json)) { parser =>
        parser.nextToken() match {
          case JsonToken.START_OBJECT if pathTrie.namedChildren.isEmpty =>
            false
          case JsonToken.START_OBJECT if useTopLevelFastPath =>
            extractTopLevelObject(parser, values, matched)
          case JsonToken.START_OBJECT =>
            extractObject(parser, pathTrie, values, matched)
          case JsonToken.START_ARRAY if pathTrie.indexedChildren.isEmpty =>
            false
          case JsonToken.START_ARRAY =>
            extractArray(parser, pathTrie, values, matched)
          case _ =>
            false
        }
      }
      if (validRoot) {
        new GenericInternalRow(values)
      } else {
        nullRow
      }
    } catch {
      // Every eligible legacy extraction scans through its root container's closing token, so a
      // syntax failure makes every sibling null without needing per-path reparsing.
      case _: JsonParseException => nullRow
      // A parser-side rendering failure, such as a string-length constraint violation, can leave
      // the shared token stream unusable. Reparse each path with the legacy evaluator so one bad
      // selected value cannot erase independent sibling results.
      case _: JsonProcessingException => fallback(json)
    }
  }

  private def extractTopLevelObject(
      parser: JsonParser,
      values: Array[Any],
      matched: Array[Boolean]): Boolean = {
    var token = parser.nextToken()
    while (token != null && token != JsonToken.END_OBJECT) {
      if (token == JsonToken.FIELD_NAME) {
        val ordinal = topLevelFieldToOrdinal.get(parser.currentName).filter(!matched(_))
        val valueToken = parser.nextToken()
        if (ordinal.nonEmpty && valueToken != JsonToken.VALUE_NULL) {
          val index = ordinal.get
          matched(index) = true
          copyCurrentStructure(parser).foreach(value => values(index) = value)
        } else {
          parser.skipChildren()
        }
      } else {
        parser.skipChildren()
      }
      token = parser.nextToken()
    }
    token == JsonToken.END_OBJECT
  }

  private def extractObject(
      parser: JsonParser,
      node: MultiGetJsonObjectEvaluator.PathTrieNode,
      values: Array[Any],
      matched: Array[Boolean]): Boolean = {
    var valid = true
    var token = parser.nextToken()
    while (valid && token != null && token != JsonToken.END_OBJECT) {
      if (token == JsonToken.FIELD_NAME) {
        val child = node.namedChildren.get(parser.currentName).filter(_.hasUnmatched(matched))
        val valueToken = parser.nextToken()
        if (child.nonEmpty && valueToken != JsonToken.VALUE_NULL) {
          valid = extractValue(parser, child.get, values, matched)
        } else {
          parser.skipChildren()
        }
      } else {
        parser.skipChildren()
      }
      if (valid) {
        token = parser.nextToken()
      }
    }
    valid && token == JsonToken.END_OBJECT
  }

  private def extractArray(
      parser: JsonParser,
      node: MultiGetJsonObjectEvaluator.PathTrieNode,
      values: Array[Any],
      matched: Array[Boolean]): Boolean = {
    var valid = true
    var index = 0L
    var token = parser.nextToken()
    while (valid && token != null && token != JsonToken.END_ARRAY) {
      val child = node.indexedChildren.get(index).filter(_.hasUnmatched(matched))
      if (child.nonEmpty) {
        valid = extractValue(parser, child.get, values, matched)
      } else {
        parser.skipChildren()
      }
      if (valid) {
        token = parser.nextToken()
        index += 1
      }
    }
    valid && token == JsonToken.END_ARRAY
  }

  private def extractValue(
      parser: JsonParser,
      node: MultiGetJsonObjectEvaluator.PathTrieNode,
      values: Array[Any],
      matched: Array[Boolean]): Boolean = {
    // Optimizer-generated paths are deduplicated. Multiple ordinals defensively support
    // directly constructed internal expressions with duplicate paths.
    if (node.terminalOrdinals.nonEmpty) {
      node.terminalOrdinals.foreach { ordinal => matched(ordinal) = true }
      val value = copyCurrentStructure(parser)
      value.foreach { result =>
        node.terminalOrdinals.foreach { ordinal => values(ordinal) = result }
      }
      true
    } else if (parser.currentToken == JsonToken.START_OBJECT) {
      extractObject(parser, node, values, matched)
    } else if (parser.currentToken == JsonToken.START_ARRAY) {
      extractArray(parser, node, values, matched)
    } else {
      parser.skipChildren()
      true
    }
  }

  private def copyCurrentStructure(parser: JsonParser): Option[UTF8String] = {
    outputBuffer.reset()
    var renderingFailed = false

    def render(write: => Unit): Unit = {
      if (!renderingFailed) {
        try {
          write
        } catch {
          // A generator-side failure does not invalidate the parser's token stream. Keep
          // consuming that value so other requested fields remain independent.
          case _: JsonGenerationException => renderingFailed = true
        }
      }
    }

    def copyValue(generator: JsonGenerator, rawString: Boolean): Unit = {
      if (parser.currentToken == JsonToken.VALUE_STRING && rawString) {
        render {
          if (parser.hasTextCharacters) {
            generator.writeRaw(
              parser.getTextCharacters,
              parser.getTextOffset,
              parser.getTextLength)
          } else {
            generator.writeRaw(parser.getText)
          }
        }
      } else {
        // Keep this traversal iterative so a value near the configured nesting limit does not
        // consume one JVM frame per level.
        var depth = 0
        var done = false
        while (!done && parser.currentToken != null) {
          parser.currentToken match {
            case JsonToken.START_OBJECT =>
              render(generator.writeStartObject())
              depth += 1
            case JsonToken.START_ARRAY =>
              render(generator.writeStartArray())
              depth += 1
            case JsonToken.END_OBJECT =>
              render(generator.writeEndObject())
              depth -= 1
            case JsonToken.END_ARRAY =>
              render(generator.writeEndArray())
              depth -= 1
            case _ =>
              render(generator.copyCurrentEvent(parser))
          }
          done = depth == 0
          if (!done) {
            parser.nextToken()
          }
        }
      }
    }

    try {
      Utils.tryWithResource(
        jsonFactory.createGenerator(outputBuffer, JsonEncoding.UTF8)) { generator =>
        copyValue(generator, rawString = true)
      }
    } catch {
      case _: JsonGenerationException => renderingFailed = true
    }

    if (renderingFailed) None else Some(UTF8String.fromBytes(outputBuffer.toByteArray))
  }
}

object MultiGetJsonObjectEvaluator {
  private final class MutablePathTrieNode {
    val terminalOrdinals: mutable.ArrayBuffer[Int] = mutable.ArrayBuffer.empty
    val namedChildren: mutable.LinkedHashMap[String, MutablePathTrieNode] =
      mutable.LinkedHashMap.empty
    val indexedChildren: mutable.LinkedHashMap[Long, MutablePathTrieNode] =
      mutable.LinkedHashMap.empty

    def freeze(): PathTrieNode = {
      require(
        terminalOrdinals.isEmpty || (namedChildren.isEmpty && indexedChildren.isEmpty),
        "Shared JSON paths must not be prefixes of one another")
      val frozenNamedChildren = namedChildren.iterator.map { case (name, child) =>
        name -> child.freeze()
      }.toMap
      val frozenIndexedChildren = indexedChildren.iterator.map { case (index, child) =>
        index -> child.freeze()
      }.toMap
      val ordinals = (terminalOrdinals.iterator ++
        frozenNamedChildren.valuesIterator.flatMap(_.descendantOrdinals.iterator) ++
        frozenIndexedChildren.valuesIterator.flatMap(_.descendantOrdinals.iterator)).toArray
      PathTrieNode(
        terminalOrdinals.toArray, frozenNamedChildren, frozenIndexedChildren, ordinals)
    }
  }

  private case class PathTrieNode(
      terminalOrdinals: Array[Int],
      namedChildren: Map[String, PathTrieNode],
      indexedChildren: Map[Long, PathTrieNode],
      descendantOrdinals: Array[Int]) {
    def hasUnmatched(matched: Array[Boolean]): Boolean = {
      descendantOrdinals.exists(index => !matched(index))
    }
  }

  private def buildPathTrie(
      paths: Seq[Seq[GetJsonObject.SimpleJsonPathSegment]]): PathTrieNode = {
    val root = new MutablePathTrieNode
    paths.zipWithIndex.foreach { case (path, ordinal) =>
      var node = root
      path.foreach {
        case GetJsonObject.NamedPathSegment(fieldName) =>
          node = node.namedChildren.getOrElseUpdate(fieldName, new MutablePathTrieNode)
        case GetJsonObject.IndexedPathSegment(index) =>
          node = node.indexedChildren.getOrElseUpdate(index, new MutablePathTrieNode)
      }
      node.terminalOrdinals += ordinal
    }
    root.freeze()
  }
}
