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

package org.apache.spark.sql.catalyst.json

import java.io.{ByteArrayOutputStream, CharConversionException}
import java.nio.charset.MalformedInputException
import java.util.concurrent.atomic.AtomicReference

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import com.fasterxml.jackson.core._
import org.apache.hadoop.fs.PositionedReadable

import org.apache.spark.SparkUpgradeException
import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.{InternalRow, NoopFilters, StructFilters}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.LegacyDateFormats.FAST_DATE_FORMAT
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns._
import org.apache.spark.sql.errors.{ExecutionErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types._
import org.apache.spark.types.variant._
import org.apache.spark.unsafe.types.{CalendarInterval, TimestampNanosVal, UTF8String, VariantVal}
import org.apache.spark.util.Utils

/**
 * Constructs a parser for a given schema that translates a json string to an [[InternalRow]].
 */
class JacksonParser(
    schema: DataType,
    val options: JSONOptions,
    allowArrayAsStructs: Boolean,
    filters: Seq[Filter] = Seq.empty,
    // `spark.sql.charVarchar.standardSemantics.enabled` has PERSISTED binding, so for `from_json`
    // it must be captured when the expression is analyzed (see `JsonToStructs`) rather than read
    // live here, otherwise a view created under the flag would skip the CHAR/VARCHAR map-key check
    // when queried from a session with the flag off. `None` falls back to the live conf: JSON
    // file scans build the parser with `None`, so the key check follows the executing session's
    // flag like other scan-time options (a scan under a persisted view resolves it the same way).
    charVarcharStandardSemanticsOverride: Option[Boolean] = None) extends Logging {

  import JacksonUtils._
  import com.fasterxml.jackson.core.JsonToken._

  // A `ValueConverter` is responsible for converting a value from `JsonParser`
  // to a value in a field for `InternalRow`.
  private type ValueConverter = JsonParser => AnyRef

  // CHAR/VARCHAR JSON map keys are length-checked without pad or trim under this flag. Lazy so
  // its value is independent of field declaration order: `makeMapKeyChecker` reads it while the
  // converters below are built, and an eager val read before its own initializer would silently
  // see `false` and disable the check.
  private lazy val charVarcharStandardSemantics =
    charVarcharStandardSemanticsOverride.getOrElse(SQLConf.get.charVarcharStandardSemantics)

  // `ValueConverter`s for the root schema for all fields in the schema
  private val rootConverter = makeRootConverter(schema)

  // Lazy: a schema that is not a struct never reaches either top-level-array path.
  private lazy val arrayElementConverter = makeConverter(schema)

  private val factory = options.buildJsonFactory()

  private lazy val timestampFormatter = TimestampFormatter(
    options.timestampFormatInRead,
    options.zoneId,
    options.locale,
    legacyFormat = FAST_DATE_FORMAT,
    isParsing = true)
  private lazy val timestampNTZFormatter = TimestampFormatter(
    options.timestampNTZFormatInRead,
    options.zoneId,
    legacyFormat = FAST_DATE_FORMAT,
    isParsing = true,
    forTimestampNTZ = true)
  private lazy val dateFormatter = DateFormatter(
    options.dateFormatInRead,
    options.locale,
    legacyFormat = FAST_DATE_FORMAT,
    isParsing = true)
  private lazy val timeFormatter = TimeFormatter(options.timeFormatInRead, isParsing = true)

  // Flags to signal if we need to fall back to the backward compatible behavior of parsing
  // dates and timestamps.
  // For more information, see comments for "enableDateTimeParsingFallback" option in JSONOptions.
  private val enableParsingFallbackForTimestampType =
    options.enableDateTimeParsingFallback
      .orElse(SQLConf.get.jsonEnableDateTimeParsingFallback)
      .getOrElse {
        SQLConf.get.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY ||
          options.timestampFormatInRead.isEmpty
      }
  private val enableParsingFallbackForDateType =
    options.enableDateTimeParsingFallback
      .orElse(SQLConf.get.jsonEnableDateTimeParsingFallback)
      .getOrElse {
        SQLConf.get.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY ||
          options.dateFormatInRead.isEmpty
      }

  private val enablePartialResults = SQLConf.get.jsonEnablePartialResults

  /**
   * Create a converter which converts the JSON documents held by the `JsonParser`
   * to a value according to a desired schema. This is a wrapper for the method
   * `makeConverter()` to handle a row wrapped with an array.
   */
  private def makeRootConverter(dt: DataType): JsonParser => Iterable[InternalRow] = {
    dt match {
      case _: VariantType => (parser: JsonParser) => {
        Some(InternalRow(parseVariant(parser)))
      }
      case _: StructType if options.singleVariantColumn.isDefined => (parser: JsonParser) => {
        Some(InternalRow(parseVariant(parser)))
      }
      // Each embedded array element is parsed into a single variant column, like
      // `singleVariantColumn`. The elements have already been split out by the data source.
      case _: StructType if options.explodeEmbeddedArray.isDefined => (parser: JsonParser) => {
        Some(InternalRow(parseVariant(parser)))
      }
      case st: StructType => makeStructRootConverter(st)
      case mt: MapType => makeMapRootConverter(mt)
      case at: ArrayType => makeArrayRootConverter(at)
    }
  }

  private val variantAllowDuplicateKeys = SQLConf.get.getConf(SQLConf.VARIANT_ALLOW_DUPLICATE_KEYS)
  private val variantValidateUnicodeInJsonParsing =
    SQLConf.get.getConf(SQLConf.VARIANT_VALIDATE_UNICODE_IN_JSON_PARSING)

  protected final def parseVariant(parser: JsonParser): VariantVal = {
    // Skips `FIELD_NAME` at the beginning. This check is adapted from `parseJsonToken`, but we
    // cannot directly use the function here because it also handles the `VALUE_NULL` token and
    // returns null (representing a SQL NULL). Instead, we want to return a variant null.
    if (parser.getCurrentToken == FIELD_NAME) {
      parser.nextToken()
    }
    try {
      val v = VariantBuilder.parseJson(
        parser,
        variantAllowDuplicateKeys,
        variantValidateUnicodeInJsonParsing,
        options.variantPrimitivesAsString)
      new VariantVal(v.getValue, v.getMetadata)
    } catch {
      case _: VariantSizeLimitException =>
        throw QueryExecutionErrors.variantSizeLimitError(VariantUtil.SIZE_LIMIT, "JacksonParser")
    }
  }

  private def makeStructRootConverter(st: StructType): JsonParser => Iterable[InternalRow] = {
    val fieldConverters = st.map(_.dataType).map(makeConverter).toArray
    lazy val existenceDefaultValues = ResolveDefaultColumns.existenceDefaultValues(st)
    val jsonFilters = if (SQLConf.get.jsonFilterPushDown) {
      new JsonFilters(filters, st)
    } else {
      new NoopFilters
    }
    (parser: JsonParser) => parseJsonToken[Iterable[InternalRow]](parser, st) {
      case START_OBJECT => convertObject(
        parser, st, fieldConverters, existenceDefaultValues, jsonFilters, isRoot = true)
        // SPARK-3308: support reading top level JSON arrays and take every element
        // in such an array as a row
        //
        // For example, we support, the JSON data as below:
        //
        // [{"a":"str_a_1"}]
        // [{"a":"str_a_2"}, {"b":"str_b_3"}]
        //
        // resulting in:
        //
        // List([str_a_1,null])
        // List([str_a_2,null], [null,str_b_3])
        //
      case START_ARRAY if allowArrayAsStructs =>
        val array =
          convertArray(parser, arrayElementConverter, isRoot = true, arrayAsStructs = true)
        // Here, as we support reading top level JSON arrays and take every element
        // in such an array as a row, this case is possible.
        if (array.numElements() == 0) {
          Array.empty[InternalRow]
        } else {
          array.toArray[InternalRow](schema)
        }
      case START_ARRAY =>
        throw JsonArraysAsStructsException()
    }
  }

  private def makeMapRootConverter(mt: MapType): JsonParser => Iterable[InternalRow] = {
    val fieldConverter = makeConverter(mt.valueType)
    val keyChecker = makeMapKeyChecker(mt.keyType)
    (parser: JsonParser) => parseJsonToken[Iterable[InternalRow]](parser, mt) {
      case START_OBJECT => Some(InternalRow(convertMap(parser, fieldConverter, keyChecker)))
    }
  }

  private def makeArrayRootConverter(at: ArrayType): JsonParser => Iterable[InternalRow] = {
    val elemConverter = makeConverter(at.elementType)
    (parser: JsonParser) => parseJsonToken[Iterable[InternalRow]](parser, at) {
      case START_ARRAY => Some(InternalRow(convertArray(parser, elemConverter)))
      case START_OBJECT if at.elementType.isInstanceOf[StructType] =>
        // This handles the case when an input JSON object is a structure but
        // the specified schema is an array of structures. In that case, the input JSON is
        // considered as an array of only one element of struct type.
        // This behavior was introduced by changes for SPARK-19595.
        //
        // For example, if the specified schema is ArrayType(new StructType().add("i", IntegerType))
        // and JSON input as below:
        //
        // [{"i": 1}, {"i": 2}]
        // [{"i": 3}]
        // {"i": 4}
        //
        // The last row is considered as an array with one element, and result of conversion:
        //
        // Seq(Row(1), Row(2))
        // Seq(Row(3))
        // Seq(Row(4))
        //
        val st = at.elementType.asInstanceOf[StructType]
        val fieldConverters = st.map(_.dataType).map(makeConverter).toArray

        val res = try {
          convertObject(
            parser, st, fieldConverters, ResolveDefaultColumns.existenceDefaultValues(st))
        } catch {
          case err: PartialResultException =>
            throw PartialArrayDataResultException(
              new GenericArrayData(Seq(err.partialResult)),
              err.cause
            )
        }

        Some(InternalRow(new GenericArrayData(res.toArray[Any])))
    }
  }

  private val decimalParser = ExprUtils.getDecimalParser(options.locale)

  /**
   * Create a converter which converts the JSON documents held by the `JsonParser`
   * to a value according to a desired schema.
   */
  def makeConverter(dataType: DataType): ValueConverter = dataType match {
    case BooleanType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Boolean](parser, dataType) {
        case VALUE_TRUE => true
        case VALUE_FALSE => false
      }

    case ByteType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Byte](parser, dataType) {
        case VALUE_NUMBER_INT => parser.getByteValue
      }

    case ShortType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Short](parser, dataType) {
        case VALUE_NUMBER_INT => parser.getShortValue
      }

    case IntegerType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Integer](parser, dataType) {
        case VALUE_NUMBER_INT => parser.getIntValue
      }

    case LongType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Long](parser, dataType) {
        case VALUE_NUMBER_INT => parser.getLongValue
      }

    case FloatType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Float](parser, dataType) {
        case VALUE_NUMBER_INT | VALUE_NUMBER_FLOAT =>
          parser.getFloatValue

        case VALUE_STRING if parser.getTextLength >= 1 =>
          // Special case handling for NaN and Infinity.
          parser.getText match {
            case "NaN" if options.allowNonNumericNumbers =>
              Float.NaN
            case "+INF" | "+Infinity" | "Infinity" if options.allowNonNumericNumbers =>
              Float.PositiveInfinity
            case "-INF" | "-Infinity" if options.allowNonNumericNumbers =>
              Float.NegativeInfinity
            case _ => throw StringAsDataTypeException(parser.currentName, parser.getText,
              FloatType)
          }
      }

    case DoubleType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Double](parser, dataType) {
        case VALUE_NUMBER_INT | VALUE_NUMBER_FLOAT =>
          parser.getDoubleValue

        case VALUE_STRING if parser.getTextLength >= 1 =>
          // Special case handling for NaN and Infinity.
          parser.getText match {
            case "NaN" if options.allowNonNumericNumbers =>
              Double.NaN
            case "+INF" | "+Infinity" | "Infinity" if options.allowNonNumericNumbers =>
              Double.PositiveInfinity
            case "-INF" | "-Infinity" if options.allowNonNumericNumbers =>
              Double.NegativeInfinity
            case _ => throw StringAsDataTypeException(parser.currentName, parser.getText,
              DoubleType)
          }
      }

    case dt: StringType => (parser: JsonParser) => {
      // This must be enabled if we will retrieve the bytes directly from the raw content:
      val oldFeature = parser.getFeatureMask
      val featureToAdd = JsonParser.Feature.INCLUDE_SOURCE_IN_LOCATION.getMask
      parser.overrideStdFeatures(oldFeature | featureToAdd, featureToAdd)
      val result = parseJsonToken[UTF8String](parser, dataType) {
        case VALUE_STRING =>
          UTF8String.fromString(parser.getText)

        case other =>
          // Note that it always tries to convert the data as string without the case of failure.
          val startLocation = parser.currentTokenLocation()
          def skipAhead(): Unit = {
            other match {
              case START_OBJECT =>
                parser.skipChildren()
              case START_ARRAY =>
                parser.skipChildren()
              case _ =>
              // Do nothing in this case; we've already read the token
            }
          }

          // PositionedReadable
          startLocation.contentReference().getRawContent match {
            case byteArray: Array[Byte] if exactStringParsing =>
              skipAhead()
              val endLocation = parser.currentLocation.getByteOffset

              UTF8String.fromBytes(
                byteArray,
                startLocation.getByteOffset.toInt,
                endLocation.toInt - (startLocation.getByteOffset.toInt))
            case positionedReadable: PositionedReadable if exactStringParsing =>
              skipAhead()
              val endLocation = parser.currentLocation.getByteOffset

              val size = endLocation.toInt - (startLocation.getByteOffset.toInt)
              val buffer = new Array[Byte](size)
              positionedReadable.read(startLocation.getByteOffset, buffer, 0, size)
              UTF8String.fromBytes(buffer, 0, size)
            case _ =>
              val writer = new ByteArrayOutputStream()
              Utils.tryWithResource(factory.createGenerator(writer, JsonEncoding.UTF8)) {
                generator => generator.copyCurrentStructure(parser)
              }
              UTF8String.fromBytes(writer.toByteArray)
          }
        }
      // Reset back to the original configuration using `~0` as the mask,
      // which is a bitmask with all bits set, effectively allowing all features
      // to be reset. This ensures that every feature is restored to its previous
      // state as defined by `oldFeature`.
      parser.overrideStdFeatures(oldFeature, ~0)
      CharVarcharUtils.applyTextParseSemantics(result, dt)
    }

    case TimestampType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Long](parser, dataType) {
        case VALUE_STRING if parser.getTextLength >= 1 =>
          try {
            timestampFormatter.parse(parser.getText)
          } catch {
            case NonFatal(e) =>
              // If fails to parse, then tries the way used in 2.0 and 1.x for backwards
              // compatibility if enabled.
              if (!enableParsingFallbackForTimestampType) {
                throw e
              }
              val str = DateTimeUtils.cleanLegacyTimestampStr(UTF8String.fromString(parser.getText))
              DateTimeUtils.stringToTimestamp(str, options.zoneId).getOrElse(throw e)
          }

        case VALUE_NUMBER_INT =>
          parser.getLongValue * 1000000L
      }

    case TimestampNTZType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Long](parser, dataType) {
        case VALUE_STRING if parser.getTextLength >= 1 =>
          timestampNTZFormatter.parseWithoutTimeZone(parser.getText, false)
      }

    case t: TimestampLTZNanosType =>
      (parser: JsonParser) => parseJsonToken[TimestampNanosVal](parser, dataType) {
        // Unlike the microsecond TimestampType, the nanosecond types accept only string input.
        // The numeric-epoch shorthand (a JSON integer read as epoch seconds) is legacy
        // TimestampType behavior and is intentionally not carried over to the nanos types.
        case VALUE_STRING if parser.getTextLength >= 1 =>
          timestampFormatter.parseNanos(parser.getText, t.precision)
      }

    case t: TimestampNTZNanosType =>
      (parser: JsonParser) => parseJsonToken[TimestampNanosVal](parser, dataType) {
        case VALUE_STRING if parser.getTextLength >= 1 =>
          timestampNTZFormatter.parseWithoutTimeZoneNanos(parser.getText, t.precision, false)
      }

    case DateType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Integer](parser, dataType) {
        case VALUE_STRING if parser.getTextLength >= 1 =>
          try {
            dateFormatter.parse(parser.getText)
          } catch {
            case NonFatal(e) =>
              // If fails to parse, then tries the way used in 2.0 and 1.x for backwards
              // compatibility if enabled.
              if (!enableParsingFallbackForDateType) {
                throw e
              }
              val str = DateTimeUtils.cleanLegacyTimestampStr(UTF8String.fromString(parser.getText))
              DateTimeUtils.stringToDate(str).getOrElse {
                // In Spark 1.5.0, we store the data as number of days since epoch in string.
                // So, we just convert it to Int.
                try {
                  RebaseDateTime.rebaseJulianToGregorianDays(parser.getText.toInt)
                } catch {
                  case _: NumberFormatException => throw e
                }
              }.asInstanceOf[Integer]
          }
      }

    case BinaryType =>
      (parser: JsonParser) => parseJsonToken[Array[Byte]](parser, dataType) {
        case VALUE_STRING => parser.getBinaryValue
      }

    case dt: DecimalType =>
      (parser: JsonParser) => parseJsonToken[Decimal](parser, dataType) {
        case (VALUE_NUMBER_INT | VALUE_NUMBER_FLOAT) =>
          Decimal(parser.getDecimalValue, dt.precision, dt.scale)
        case VALUE_STRING if parser.getTextLength >= 1 =>
          val bigDecimal = decimalParser(parser.getText)
          Decimal(bigDecimal, dt.precision, dt.scale)
      }

    case CalendarIntervalType => (parser: JsonParser) =>
      parseJsonToken[CalendarInterval](parser, dataType) {
        case VALUE_STRING =>
          IntervalUtils.safeStringToInterval(UTF8String.fromString(parser.getText))
      }

    case ym: YearMonthIntervalType => (parser: JsonParser) =>
      parseJsonToken[Integer](parser, dataType) {
        case VALUE_STRING =>
          val expr = Cast(Literal(parser.getText), ym)
          Integer.valueOf(expr.eval(EmptyRow).asInstanceOf[Int])
      }

    case dt: DayTimeIntervalType => (parser: JsonParser) =>
      parseJsonToken[java.lang.Long](parser, dataType) {
        case VALUE_STRING =>
          val expr = Cast(Literal(parser.getText), dt)
          java.lang.Long.valueOf(expr.eval(EmptyRow).asInstanceOf[Long])
      }

    case _: TimeType => (parser: JsonParser) =>
      parseJsonToken[java.lang.Long](parser, dataType) {
        case VALUE_STRING if parser.getTextLength >= 1 =>
          timeFormatter.parse(parser.getText)
      }

    case st: StructType =>
      val fieldConverters = st.map(_.dataType).map(makeConverter).toArray
      lazy val existenceDefaultValues = ResolveDefaultColumns.existenceDefaultValues(st)
      (parser: JsonParser) => parseJsonToken[InternalRow](parser, dataType) {
        case START_OBJECT =>
          convertObject(parser, st, fieldConverters, existenceDefaultValues).get
      }

    case at: ArrayType =>
      val elementConverter = makeConverter(at.elementType)
      (parser: JsonParser) => parseJsonToken[ArrayData](parser, dataType) {
        case START_ARRAY => convertArray(parser, elementConverter)
      }

    case mt: MapType =>
      val valueConverter = makeConverter(mt.valueType)
      val keyChecker = makeMapKeyChecker(mt.keyType)
      (parser: JsonParser) => parseJsonToken[MapData](parser, dataType) {
        case START_OBJECT => convertMap(parser, valueConverter, keyChecker)
      }

    case udt: UserDefinedType[_] =>
      makeConverter(udt.sqlType)

    case _: NullType =>
      (parser: JsonParser) => parseJsonToken[java.lang.Long](parser, dataType) {
        case _ => null
      }

    case _: VariantType => parseVariant

    // We don't actually hit this exception though, we keep it for understandability
    case _ => throw ExecutionErrors.unsupportedDataTypeError(dataType)
  }

  /**
   * This method skips `FIELD_NAME`s at the beginning, and handles nulls ahead before trying
   * to parse the JSON token using given function `f`. If the `f` failed to parse and convert the
   * token, call `failedConversion` to handle the token.
   */
  @scala.annotation.tailrec
  private def parseJsonToken[R >: Null](
      parser: JsonParser,
      dataType: DataType)(f: PartialFunction[JsonToken, R]): R = {
    parser.getCurrentToken match {
      case FIELD_NAME =>
        // There are useless FIELD_NAMEs between START_OBJECT and END_OBJECT tokens
        parser.nextToken()
        parseJsonToken[R](parser, dataType)(f)

      case null | VALUE_NULL => null

      case other => f.applyOrElse(other, failedConversion(parser, dataType))
    }
  }

  private val allowEmptyString = SQLConf.get.getConf(SQLConf.LEGACY_ALLOW_EMPTY_STRING_IN_JSON)

  private val exactStringParsing = SQLConf.get.getConf(SQLConf.JSON_EXACT_STRING_PARSING)

  /**
   * This function throws an exception for failed conversion. For empty string on data types
   * except for string and binary types, this also throws an exception.
   */
  private def failedConversion[R >: Null](
      parser: JsonParser,
      dataType: DataType): PartialFunction[JsonToken, R] = {

    // SPARK-25040: Disallows empty strings for data types except for string and binary types.
    // But treats empty strings as null for certain types if the legacy config is enabled.
    case VALUE_STRING if parser.getTextLength < 1 && allowEmptyString =>
      dataType match {
        case FloatType | DoubleType | TimestampType | DateType =>
          throw EmptyJsonFieldValueException(dataType)
        case _ => null
      }

    case VALUE_STRING if parser.getTextLength < 1 =>
      throw EmptyJsonFieldValueException(dataType)

    case token =>
      // We cannot parse this token based on the given data type. So, we throw a
      // RuntimeException and this exception will be caught by `parse` method.
      throw CannotParseJSONFieldException(parser.currentName, parser.getText, token, dataType)
  }

  private val useUnsafeRow = options.useUnsafeRow
  private val cachedUnsafeProjection = mutable.HashMap.empty[StructType, UnsafeProjection]

  protected final def convertRow(row: InternalRow, schema: StructType): InternalRow = {
    if (useUnsafeRow) {
      val p = cachedUnsafeProjection.getOrElseUpdate(schema, UnsafeProjection.create(schema))
      // The copy is necessary: each time `UnsafeProjection` produces a row, it updates an
      // internal `UnsafeRow` object and returns the reference. We need to avoid overwriting
      // previously returned results.
      p(row).copy()
    } else {
      row
    }
  }

  /**
   * Parse an object from the token stream into a new Row representing the schema.
   * Fields in the json that are not defined in the requested schema will be dropped.
   * `existenceDefaultValues` is `ResolveDefaultColumns.existenceDefaultValues(schema)`, which the
   * caller computes once per converter instead of once per object.
   */
  private def convertObject(
      parser: JsonParser,
      schema: StructType,
      fieldConverters: Array[ValueConverter],
      existenceDefaultValues: Array[Any],
      structFilters: StructFilters = new NoopFilters(),
      isRoot: Boolean = false): Option[InternalRow] = {
    val containerDepth = parser.getParsingContext.getNestingDepth
    val row = new GenericInternalRow(schema.length)
    var badRecordException: Option[Throwable] = None
    var skipRow = false

    structFilters.reset()
    lazy val bitmask = ResolveDefaultColumns.existenceDefaultsBitmask(schema)
    resetExistenceDefaultsBitmask(existenceDefaultValues, bitmask)
    while (!skipRow && nextUntil(parser, JsonToken.END_OBJECT)) {
      schema.getFieldIndex(parser.currentName) match {
        case Some(index) =>
          try {
            row.update(index, fieldConverters(index).apply(parser))
            skipRow = structFilters.skipRow(row, index)
            bitmask(index) = false
          } catch {
            case e: SparkUpgradeException => throw e
            case err: PartialValueException if enablePartialResults =>
              badRecordException = badRecordException.orElse(Some(err.cause))
              row.update(index, err.partialResult)
              skipRow = structFilters.skipRow(row, index)
              bitmask(index) = false
            case NonFatal(e) if isRoot || enablePartialResults =>
              badRecordException = badRecordException.orElse(Some(e))
              parser.skipChildren()
            case NonFatal(e) =>
              // Nested non-partial: drain before rethrow so parent fields stay aligned.
              skipRestAndRethrow(parser, JsonToken.END_OBJECT, containerDepth, e)
          }
        case None =>
          parser.skipChildren()
      }
    }
    if (skipRow) {
      None
    } else if (badRecordException.isEmpty) {
      applyExistenceDefaultValuesToRow(existenceDefaultValues, row, bitmask)
      Some(convertRow(row, schema))
    } else {
      throw PartialResultException(row, badRecordException.get)
    }
  }

  /**
   * Parse an object as a Map.
   *
   * JSON object names used as CHAR/VARCHAR keys are length-checked without rewriting (see
   * `makeMapKeyChecker`): CHAR keys must already be exactly n characters, and VARCHAR keys
   * must already be at most n characters. Padding, trimming, and `mapKeyDedupPolicy` are not
   * applied, and duplicate names are kept, exactly as for STRING keys. CHAR/VARCHAR keys thus
   * handle duplicates the same way STRING keys do in each format: JSON keeps every pair, while
   * XML (SPARK-60103) keeps the last.
   *
   * A rejected key is treated like a failed value, regardless of `enablePartialResults`: the
   * cause is recorded and the parser steps past the value so the loop still consumes the map's
   * END_OBJECT, leaving the key unpaired. The check must not surface its result while the parser
   * is still on the FIELD_NAME, or an enclosing struct would misread the map's remaining entries
   * as its own sibling fields (SPARK-60108). STRING keys have no checker and take the fast path.
   */
  private def convertMap(
      parser: JsonParser,
      fieldConverter: ValueConverter,
      keyChecker: Option[UTF8String => Option[Throwable]]): MapData = {
    val containerDepth = parser.getParsingContext.getNestingDepth
    val keys = ArrayBuffer.empty[UTF8String]
    val values = ArrayBuffer.empty[Any]
    var badRecordException: Option[Throwable] = None

    while (nextUntil(parser, JsonToken.END_OBJECT)) {
      val key = UTF8String.fromString(parser.currentName)
      keys += key
      // Avoid allocating a closure per entry on the common no-checker path. Only run the check
      // while the parser is on a FIELD_NAME: if a nested value failed and escaped non-partially,
      // the loop can resume mid-value on a non-field token whose `currentName` is null, which
      // would otherwise NPE in the check.
      val keyRejection = keyChecker match {
        case Some(check) if parser.currentToken == JsonToken.FIELD_NAME => check(key)
        case _ => None
      }
      keyRejection match {
        case Some(e) =>
          badRecordException = badRecordException.orElse(Some(e))
          parser.nextToken() // step from FIELD_NAME onto the value
          parser.skipChildren()
        case None =>
          try {
            values += fieldConverter.apply(parser)
          } catch {
            case err: PartialValueException if enablePartialResults =>
              badRecordException = badRecordException.orElse(Some(err.cause))
              values += err.partialResult
            case NonFatal(e) if enablePartialResults =>
              badRecordException = badRecordException.orElse(Some(e))
              parser.skipChildren()
            case NonFatal(e) =>
              // Nested non-partial: drain before rethrow so parent fields stay aligned.
              skipRestAndRethrow(parser, JsonToken.END_OBJECT, containerDepth, e)
          }
      }
    }

    // A rejected key or a failed value leaves the key recorded without a value. Rethrow the
    // real cause instead of building an unbalanced ArrayBasedMapData, whose cardinality
    // `require` would otherwise mask it, and let the enclosing converter decide containment: a
    // struct nulls just this field, while an array, a map, or the root propagates it. Balanced
    // partial results from nested struct, array, or map values still flow through
    // PartialMapDataResultException below.
    if (keys.length != values.length) {
      throw badRecordException.get
    }

    // The JSON map keeps every parsed pair, including exact duplicate names.
    val mapData = ArrayBasedMapData(keys.toArray, values.toArray)

    if (badRecordException.isEmpty) {
      mapData
    } else {
      throw PartialMapDataResultException(mapData, badRecordException.get)
    }
  }

  /**
   * Builds the length check applied to this map's CHAR/VARCHAR keys, or `None` when the keys
   * need no check (STRING keys, or standard semantics are off). Built once per map converter so
   * the per-entry loop in `convertMap` does not re-inspect the key type. The check never pads or
   * trims; it returns the rejection cause (with the actual key type, collation included, so the
   * message is accurate) rather than throwing, so `convertMap` keeps full control of the parser
   * position when a key is rejected.
   */
  private def makeMapKeyChecker(keyType: DataType): Option[UTF8String => Option[Throwable]] = {
    if (!charVarcharStandardSemantics) {
      None
    } else {
      keyType match {
        case c: CharType => Some(checkCharJsonMapKey(_, c))
        case v: VarcharType => Some(checkVarcharJsonMapKey(_, v))
        case _ => None
      }
    }
  }

  // A CHAR(n) JSON object name is never padded: it must already be exactly n characters.
  private def checkCharJsonMapKey(key: UTF8String, keyType: CharType): Option[Throwable] = {
    if (key.numChars() != keyType.length) {
      Some(QueryExecutionErrors.unsupportedJsonCharVarcharMapKey(key, keyType))
    } else {
      None
    }
  }

  // A VARCHAR(n) JSON object name is never trimmed: it must already be at most n characters.
  private def checkVarcharJsonMapKey(key: UTF8String, keyType: VarcharType): Option[Throwable] = {
    if (key.numChars() > keyType.length) {
      Some(QueryExecutionErrors.unsupportedJsonCharVarcharMapKey(key, keyType))
    } else {
      None
    }
  }

  /**
   * Parse an object as a Array.
   */
  private def convertArray(
      parser: JsonParser,
      fieldConverter: ValueConverter,
      isRoot: Boolean = false,
      arrayAsStructs: Boolean = false): ArrayData = {
    val containerDepth = parser.getParsingContext.getNestingDepth
    val values = ArrayBuffer.empty[Any]
    var badRecordException: Option[Throwable] = None

    while (nextUntil(parser, JsonToken.END_ARRAY)) {
      try {
        val v = fieldConverter.apply(parser)
        if (isRoot && v == null) throw QueryExecutionErrors.rootConverterReturnNullError()
        values += v
      } catch {
        case err: PartialValueException if enablePartialResults =>
          badRecordException = badRecordException.orElse(Some(err.cause))
          values += err.partialResult
        case NonFatal(e) if !isRoot && !enablePartialResults =>
          // Nested non-partial: drain before rethrow so parent fields stay aligned.
          skipRestAndRethrow(parser, JsonToken.END_ARRAY, containerDepth, e)
      }
    }

    val arrayData = new GenericArrayData(values.toArray)

    if (badRecordException.isEmpty) {
      arrayData
    } else if (arrayAsStructs) {
      throw PartialResultArrayException(arrayData.toArray[InternalRow](schema),
        badRecordException.get)
    } else {
      throw PartialArrayDataResultException(arrayData, badRecordException.get)
    }
  }

  /**
   * Drain this object or array through its own END token and rethrow `cause`. A child can fail
   * below this container (VARIANT_DUPLICATE_KEY at an inner END_OBJECT), so stopping at the
   * first matching END would leave remaining siblings unconsumed. Unwind to `containerDepth`
   * captured at this container's START, then skip remaining siblings. Compare nesting depth,
   * not context identity: Jackson recycles child context objects. Skip failures are suppressed
   * on `cause` so the original error is preserved.
   */
  private def skipRestAndRethrow(
      parser: JsonParser,
      stopOn: JsonToken,
      containerDepth: Int,
      cause: Throwable): Nothing = {
    try {
      var eof = false
      while (!eof && {
        val ctx = parser.getParsingContext
        ctx != null && ctx.getNestingDepth > containerDepth
      }) {
        parser.skipChildren()
        eof = parser.nextToken() == null
      }
      // An inner END token pops to this container, so the current token can already be
      // END_OBJECT/END_ARRAY of a child. Only skip remaining siblings when we are still
      // inside this container; our own END pops to the parent (depth < containerDepth).
      if (!eof) {
        val ctx = parser.getParsingContext
        if (ctx != null && ctx.getNestingDepth == containerDepth) {
          parser.skipChildren()
          while (nextUntil(parser, stopOn)) {
            parser.skipChildren()
          }
        }
      }
    } catch {
      case NonFatal(skipErr) =>
        cause.addSuppressed(skipErr)
    }
    throw cause
  }

  /**
   * Converts the non-stacktrace exceptions to user-friendly QueryExecutionErrors.
   */
  private def convertCauseForPartialResult(err: Throwable): Throwable = err match {
    case CannotParseJSONFieldException(fieldName, fieldValue, jsonType, dataType) =>
      QueryExecutionErrors.cannotParseJSONFieldError(fieldName, fieldValue, jsonType, dataType)
    case EmptyJsonFieldValueException(dataType) =>
      QueryExecutionErrors.emptyJsonFieldValueError(dataType)
    case _ => err
  }

  private def badRecord(error: Throwable, recordLiteral: () => UTF8String): BadRecordException =
    error match {
      case e: SparkUpgradeException => throw e
      case e: CharConversionException if options.encoding.isEmpty =>
        val msg =
          """JSON parser cannot handle a character in its input.
            |Specifying encoding as an input option explicitly might help to resolve the issue.
            |""".stripMargin + e.getMessage
        val wrappedCharException = new CharConversionException(msg)
        wrappedCharException.initCause(e)
        BadRecordException(recordLiteral, () => Array.empty, wrappedCharException)
      case PartialResultException(row, cause) =>
        BadRecordException(recordLiteral, () => Array(row), convertCauseForPartialResult(cause))
      case PartialResultArrayException(rows, cause) =>
        BadRecordException(recordLiteral, () => rows, cause)
      case PartialArrayDataResultException(arrayData, cause) =>
        BadRecordException(
          recordLiteral,
          () => Array(InternalRow(arrayData)),
          convertCauseForPartialResult(cause))
      case PartialMapDataResultException(mapData, cause) =>
        BadRecordException(
          recordLiteral,
          () => Array(InternalRow(mapData)),
          convertCauseForPartialResult(cause))
      case e => BadRecordException(recordLiteral, () => Array.empty, e)
    }

  /**
   * Parse the JSON input to the set of [[InternalRow]]s.
   *
   * @param recordLiteral an optional function that will be used to generate
   *   the corrupt record text instead of record.toString
   */
  def parse[T](
      record: T,
      createParser: (JsonFactory, T) => JsonParser,
      recordLiteral: T => UTF8String): Iterable[InternalRow] = {
    try {
      Utils.tryWithResource(createParser(factory, record)) { parser =>
        // a null first token is equivalent to testing for input.trim.isEmpty
        // but it works on any token stream and not just strings
        parser.nextToken() match {
          case null => None
          case _ => rootConverter.apply(parser) match {
            case null => throw QueryExecutionErrors.rootConverterReturnNullError()
            case rows => rows.toSeq
          }
        }
      }
    } catch {
      case e: SparkUpgradeException => throw e
      case e: CharConversionException if options.encoding.isEmpty =>
        throw badRecord(e, () => recordLiteral(record))
      case e @ (_: RuntimeException | _: JsonProcessingException | _: MalformedInputException |
          _: PartialResultException | _: PartialResultArrayException |
          _: PartialArrayDataResultException | _: PartialMapDataResultException) =>
        throw badRecord(e, () => recordLiteral(record))
    }
  }

  private[sql] def parseIterator[T](
      record: T,
      createParser: (JsonFactory, T) => JsonParser,
      recordLiteral: T => UTF8String,
      closeOnTaskCompletion: Boolean = true): Iterator[InternalRow] = {
    val streamArray = allowArrayAsStructs && schema.isInstanceOf[StructType] &&
      options.singleVariantColumn.isEmpty && options.explodeEmbeddedArray.isEmpty
    val jsonParser = try {
      createParser(factory, record)
    } catch {
      case e: SparkUpgradeException => throw e
      case e: CharConversionException if options.encoding.isEmpty =>
        throw badRecord(e, () => recordLiteral(record))
      case e @ (_: RuntimeException | _: JsonProcessingException | _: MalformedInputException |
          _: PartialResultException | _: PartialResultArrayException |
          _: PartialArrayDataResultException | _: PartialMapDataResultException) =>
        throw badRecord(e, () => recordLiteral(record))
    }
    // A task can read many files, one parser each, so a closed parser left reachable from the
    // completion listener keeps it and its input alive for the rest of the task. Every close path
    // takes the parser out of this cell first, so exactly one of them closes it and the listener
    // stops retaining it as soon as one does.
    val openParser = new AtomicReference(jsonParser)
    def takeParser(): Option[JsonParser] = Option(openParser.getAndSet(null))
    // Cleanup must not fail a read that already emitted rows, nor a task whose iterator was
    // abandoned, so the paths that can still succeed close the way `tryWithResource` does: quietly.
    def closeParser(): Unit = takeParser().foreach(parser => Utils.closeQuietly(parser))
    def fail(
        error: Throwable,
        literal: () => UTF8String = () => recordLiteral(record)): Nothing = {
      try takeParser().foreach(_.close()) catch {
        case NonFatal(closeError) => error.addSuppressed(closeError)
      }
      throw badRecord(error, literal)
    }
    // Resuming is only safe where the failed element left the parser back in the top-level array.
    // A syntax error inside a nested object ends `convertObject` at that object's END_OBJECT, not
    // the element's, so a `PartialResultException` alone does not prove the element was consumed.
    def consumedElementEnd(error: Throwable, elementStart: Option[JsonToken]): Option[Long] = {
      val context = jsonParser.getParsingContext
      val consumed = context.inArray && context.getParent.inRoot &&
        (elementStart match {
          case Some(START_OBJECT) | Some(START_ARRAY) => error.isInstanceOf[PartialResultException]
          case Some(_) => error.isInstanceOf[RuntimeException]
          case None => false
        })
      if (consumed) {
        try {
          // Jackson reads a string's text lazily; until it is read, the position is inside it.
          jsonParser.finishToken()
          Some(jsonParser.currentLocation().getByteOffset)
        } catch {
          case NonFatal(_) => None
        }
      } else {
        None
      }
    }
    // A char-based parser, used for an explicit `encoding` and for UTF-16 or UTF-32 input, reports
    // no byte offsets, so its elements keep the whole document.
    def elementLiteral(start: Long, end: Long): () => UTF8String = () => {
      val document = recordLiteral(record)
      if (start >= 0 && start < end && end <= document.numBytes) {
        document.copyUTF8String(start.toInt, end.toInt - 1)
      } else {
        document
      }
    }
    def handleFailure[R](elementStart: Option[JsonToken], startOffset: Long = -1L)(
        operation: => R): R = {
      try operation catch {
        case e: SparkUpgradeException => fail(e)
        case e: CharConversionException if options.encoding.isEmpty => fail(e)
        case e @ (_: RuntimeException | _: JsonProcessingException | _: MalformedInputException |
            _: PartialResultException | _: PartialResultArrayException |
            _: PartialArrayDataResultException | _: PartialMapDataResultException) =>
          consumedElementEnd(e, elementStart) match {
            case Some(end) if options.parseMode != FailFastMode =>
              throw badRecord(e, elementLiteral(startOffset, end)).copy(recoverable = true)
            case Some(end) => fail(e, elementLiteral(startOffset, end))
            case None => fail(e)
          }
        // Anything else, such as a raw `IOException` off the underlying stream, is not a malformed
        // record and so propagates unwrapped -- but it still has to close what the eager path's
        // `tryWithResource` would have, rather than leaving it to task completion.
        case other: Throwable =>
          closeParser()
          throw other
      }
    }

    handleFailure(elementStart = None)(jsonParser.nextToken()) match {
      case null =>
        closeParser()
        Iterator.empty
      case START_ARRAY if streamArray =>
        // Abandoning the iterator before END_ARRAY (e.g. a LIMIT) reaches no eager close.
        if (closeOnTaskCompletion) {
          Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => closeParser()))
        }
        new Iterator[InternalRow] {
          private var nextRow: InternalRow = _
          private var prepared = false
          private var finished = false

          override def hasNext: Boolean = {
            prepare()
            !finished
          }

          override def next(): InternalRow = {
            prepare()
            if (finished) throw new NoSuchElementException("next on empty iterator")
            prepared = false
            nextRow
          }

          private def prepare(): Unit = {
            if (prepared || finished) return
            handleFailure(elementStart = None)(jsonParser.nextToken()) match {
              case END_ARRAY => finish()
              // Unreachable today: jackson-core signals end of input inside an open array by
              // throwing JsonEOFException, which handleFailure turns into a malformed record.
              // Kept so a backend that returns null cannot fall through with no current token.
              case null =>
                fail(new JsonParseException(jsonParser, "Unexpected end of top-level array"))
              case elementStart =>
                val startOffset = jsonParser.currentTokenLocation().getByteOffset
                nextRow = handleFailure(Some(elementStart), startOffset) {
                  val row = arrayElementConverter(jsonParser).asInstanceOf[InternalRow]
                  if (row == null) throw QueryExecutionErrors.rootConverterReturnNullError()
                  row
                }
                prepared = true
            }
          }

          private def finish(): Unit = {
            finished = true
            closeParser()
          }
        }
      case _ =>
        val rows = handleFailure(elementStart = None)(rootConverter(jsonParser))
        if (rows == null) fail(QueryExecutionErrors.rootConverterReturnNullError())
        closeParser()
        rows.iterator
    }
  }
}
