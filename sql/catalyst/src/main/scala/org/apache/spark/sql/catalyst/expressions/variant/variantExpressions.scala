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

import java.time.ZoneId
import java.util.ArrayDeque
import java.util.concurrent.ConcurrentHashMap

import scala.util.control.NonFatal
import scala.util.matching.Regex
import scala.util.parsing.combinator.RegexParsers

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, GeneratorBuilder, TypeCheckResult}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{ImperativeAggregate, TypedImperativeAggregate}
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.json.JsonInferSchema
import org.apache.spark.sql.catalyst.plans.logical.{FunctionSignature, InputParameter}
import org.apache.spark.sql.catalyst.trees.{BinaryLike, UnaryLike}
import org.apache.spark.sql.catalyst.trees.TreePattern.{TreePattern, VARIANT_GET}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapBuilder, ArrayBasedMapData, ArrayData, GenericArrayData, QuotingUtils}
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryErrorsBase, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.StringTypeWithCollation
import org.apache.spark.sql.types._
import org.apache.spark.types.variant._
import org.apache.spark.types.variant.VariantUtil.Type
import org.apache.spark.unsafe.types._


/**
 * The implementation for `parse_json` and `try_parse_json` expressions. Parse a JSON string as a
 * Variant value.
 * @param child The string value to parse as a variant.
 * @param failOnError Controls whether the expression should throw an exception or return null if
 *                    the string does not represent a valid JSON value.
 */
case class ParseJson(child: Expression, failOnError: Boolean = true)
  extends UnaryExpression with ExpectsInputTypes with RuntimeReplaceable {

  override lazy val replacement: Expression = StaticInvoke(
    VariantExpressionEvalUtils.getClass,
    VariantType,
    "parseJson",
    Seq(
      child,
      Literal(SQLConf.get.getConf(SQLConf.VARIANT_ALLOW_DUPLICATE_KEYS), BooleanType),
      Literal(failOnError, BooleanType),
      Literal(SQLConf.get.getConf(SQLConf.VARIANT_VALIDATE_UNICODE_IN_JSON_PARSING), BooleanType)),
    inputTypes :+ BooleanType :+ BooleanType :+ BooleanType,
    returnNullable = !failOnError)

  override def inputTypes: Seq[AbstractDataType] =
    StringTypeWithCollation(supportsTrimCollation = true) :: Nil

  override def dataType: DataType = VariantType

  override def prettyName: String = if (failOnError) "parse_json" else "try_parse_json"

  override protected def withNewChildInternal(newChild: Expression): ParseJson =
    copy(child = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr) - Check if a variant value is a variant null. Returns true if and only if the input is a variant null and false otherwise (including in the case of SQL NULL).",
  arguments = """
    Arguments:
      * expr - A variant value to check.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('null'));
       true
      > SELECT _FUNC_(parse_json('"null"'));
       false
      > SELECT _FUNC_(parse_json('13'));
       false
      > SELECT _FUNC_(parse_json(null));
       false
      > SELECT _FUNC_(variant_get(parse_json('{"a":null, "b":"spark"}'), "$.c"));
       false
      > SELECT _FUNC_(variant_get(parse_json('{"a":null, "b":"spark"}'), "$.a"));
       true
  """,
  since = "4.0.0",
  group = "variant_funcs")
// scalastyle:on line.size.limit
case class IsVariantNull(child: Expression) extends UnaryExpression
  with Predicate with ExpectsInputTypes with RuntimeReplaceable {

  override lazy val replacement: Expression = StaticInvoke(
    VariantExpressionEvalUtils.getClass,
    BooleanType,
    "isVariantNull",
    Seq(child),
    inputTypes,
    propagateNull = false,
    returnNullable = false)

  override def inputTypes: Seq[AbstractDataType] = Seq(VariantType)

  override def prettyName: String = "is_variant_null"

  override protected def withNewChildInternal(newChild: Expression): IsVariantNull =
    copy(child = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr) - Convert a nested input (array/map/struct) into a variant where maps and structs are converted to variant objects which are unordered unlike SQL structs. Input maps can only have string keys.",
  arguments = """
    Arguments:
      * expr - A nested value of array, map, or struct type. Maps must have string keys. Nested
          values of any type are allowed.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(named_struct('a', 1, 'b', 2));
       {"a":1,"b":2}
      > SELECT _FUNC_(array(1, 2, 3));
       [1,2,3]
      > SELECT _FUNC_(array(named_struct('a', 1)));
       [{"a":1}]
      > SELECT _FUNC_(array(map("a", 2)));
       [{"a":2}]
  """,
  since = "4.0.0",
  group = "variant_funcs")
// scalastyle:on line.size.limit
case class ToVariantObject(child: Expression)
    extends UnaryExpression
    with QueryErrorsBase {
  override def nullIntolerant: Boolean = true
  override val dataType: DataType = VariantType

  // Only accept nested types at the root but any types can be nested inside.
  override def checkInputDataTypes(): TypeCheckResult = {
    val checkResult: Boolean = child.dataType match {
      case _: StructType | _: ArrayType | _: MapType =>
        VariantGet.checkDataType(child.dataType, allowStructsAndMaps = true)
      case _ => false
    }
    if (!checkResult) {
      DataTypeMismatch(
        errorSubClass = "CAST_WITHOUT_SUGGESTION",
        messageParameters =
          Map("srcType" -> toSQLType(child.dataType), "targetType" -> toSQLType(VariantType)))
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  override def prettyName: String = "to_variant_object"

  override protected def withNewChildInternal(newChild: Expression): ToVariantObject =
    copy(child = newChild)

  protected override def nullSafeEval(input: Any): Any =
    VariantExpressionEvalUtils.castToVariant(input, child.dataType)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val childCode = child.genCode(ctx)
    val cls = variant.VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
    val fromArg = ctx.addReferenceObj("from", child.dataType)
    val javaType = JavaCode.javaType(VariantType)
    val code =
      code"""
        ${childCode.code}
        boolean ${ev.isNull} = ${childCode.isNull};
        $javaType ${ev.value} = ${CodeGenerator.defaultValue(VariantType)};
        if (!${childCode.isNull}) {
          ${ev.value} = $cls.castToVariant(${childCode.value}, $fromArg);
        }
      """
    ev.copy(code = code)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(keys, values) - Creates a variant object from the given arrays of keys and values. The keys must be non-null strings and the two arrays must have the same length.",
  arguments = """
    Arguments:
      * keys - An array of non-null strings used as the object keys.
      * values - An array of values, with the same length as the keys array.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array('a', 'b'), array(1, 2));
       {"a":1,"b":2}
  """,
  since = "4.4.0",
  group = "variant_funcs")
// scalastyle:on line.size.limit
case class VariantFromArrays(left: Expression, right: Expression)
    extends BinaryExpression
    with ExpectsInputTypes
    with QueryErrorsBase {
  override def nullIntolerant: Boolean = true
  override def inputTypes: Seq[AbstractDataType] = Seq(ArrayType, ArrayType)
  override def dataType: DataType = VariantType

  private lazy val valueType: DataType = right.dataType.asInstanceOf[ArrayType].elementType

  override def checkInputDataTypes(): TypeCheckResult = {
    val defaultCheck = super.checkInputDataTypes()
    if (defaultCheck.isFailure) {
      defaultCheck
    } else {
      left.dataType.asInstanceOf[ArrayType].elementType match {
        case _: StringType if VariantGet.checkDataType(valueType, allowStructsAndMaps = true) =>
          TypeCheckResult.TypeCheckSuccess
        case _: StringType =>
          DataTypeMismatch(
            errorSubClass = "CAST_WITHOUT_SUGGESTION",
            messageParameters =
              Map("srcType" -> toSQLType(valueType), "targetType" -> toSQLType(VariantType)))
        case _ =>
          DataTypeMismatch(
            errorSubClass = "UNEXPECTED_INPUT_TYPE",
            messageParameters = Map(
              "paramIndex" -> ordinalNumber(0),
              "requiredType" -> toSQLType(ArrayType(StringType)),
              "inputSql" -> toSQLExpr(left),
              "inputType" -> toSQLType(left.dataType)))
      }
    }
  }

  override def prettyName: String = "variant_from_arrays"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): VariantFromArrays =
    copy(left = newLeft, right = newRight)

  override protected def nullSafeEval(keyArray: Any, valueArray: Any): Any =
    VariantExpressionEvalUtils.variantFromArrays(
      keyArray.asInstanceOf[ArrayData], valueArray.asInstanceOf[ArrayData], valueType)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, (keyArray, valueArray) => {
      val cls = variant.VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
      val valueTypeArg = ctx.addReferenceObj("valueType", valueType)
      s"${ev.value} = $cls.variantFromArrays($keyArray, $valueArray, $valueTypeArg);"
    })
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(entries) - Creates a variant object from an array of key/value struct entries. The keys must be non-null strings.",
  arguments = """
    Arguments:
      * entries - An array of key/value structs, where the first field is a non-null string key.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(struct('a', 1), struct('b', 2)));
       {"a":1,"b":2}
  """,
  since = "4.4.0",
  group = "variant_funcs")
// scalastyle:on line.size.limit
case class VariantFromEntries(child: Expression)
    extends UnaryExpression
    with QueryErrorsBase {
  override def nullIntolerant: Boolean = true

  @transient
  private lazy val dataTypeDetails: Option[(DataType, Boolean)] = child.dataType match {
    case ArrayType(
        StructType(Array(StructField(_, _, _, _), StructField(_, valueType, _, _))),
        containsNull) =>
      Some((valueType, containsNull))
    case _ => None
  }

  @transient private lazy val valueType: DataType = dataTypeDetails.get._1
  @transient private lazy val nullEntries: Boolean = dataTypeDetails.get._2

  override def nullable: Boolean = child.nullable || nullEntries
  override def dataType: DataType = VariantType

  override def checkInputDataTypes(): TypeCheckResult = child.dataType match {
    case ArrayType(
        StructType(Array(StructField(_, _: StringType, _, _), StructField(_, vt, _, _))), _) =>
      if (VariantGet.checkDataType(vt, allowStructsAndMaps = true)) {
        TypeCheckResult.TypeCheckSuccess
      } else {
        DataTypeMismatch(
          errorSubClass = "CAST_WITHOUT_SUGGESTION",
          messageParameters =
            Map("srcType" -> toSQLType(vt), "targetType" -> toSQLType(VariantType)))
      }
    case _ =>
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> s"${toSQLType(ArrayType)} of pair ${toSQLType(StructType)}",
          "inputSql" -> toSQLExpr(child),
          "inputType" -> toSQLType(child.dataType)))
  }

  override def prettyName: String = "variant_from_entries"

  override protected def withNewChildInternal(newChild: Expression): VariantFromEntries =
    copy(child = newChild)

  override protected def nullSafeEval(input: Any): Any = {
    val entries = input.asInstanceOf[ArrayData]
    VariantExpressionEvalUtils.variantFromEntries(entries, valueType)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, c => {
      val cls = variant.VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
      val valueTypeArg = ctx.addReferenceObj("valueType", valueType)
      // nullSafeCodeGen only declares `ev.isNull` as a local when this expression is
      // nullable; when it isn't, entries can never contain a null and the helper can never
      // return null, so the reassignment must be skipped rather than referencing an
      // undeclared variable.
      val markNull = if (nullable) s"${ev.isNull} = ${ev.value} == null;" else ""
      s"""
         |${ev.value} = $cls.variantFromEntries($c, $valueTypeArg);
         |$markNull
       """.stripMargin
    })
  }
}

// A path segment in the `VariantGet` expression represents an object key access, an array index
// access, or an access to every element of an array.
sealed abstract class VariantPathSegment extends Serializable

case class ObjectExtraction(key: String) extends VariantPathSegment

case class ArrayExtraction(index: Int) extends VariantPathSegment

case object ArrayWildcardExtraction extends VariantPathSegment

object VariantPathParser extends RegexParsers {
  private def root: Parser[Char] = '$'

  // Parse index segment like `[123]`.
  private def index: Parser[VariantPathSegment] =
    for {
      index <- '[' ~> "\\d+".r <~ ']'
    } yield {
      ArrayExtraction(index.toInt)
    }

  // Parse wildcard segment `[*]`.
  private def wildcard: Parser[VariantPathSegment] = "[*]" ^^^ ArrayWildcardExtraction

  override def skipWhitespace: Boolean = false

  // Parse key segment like `.name`, `['name']`, or `["name"]`.
  private def literalBackslashKey: Parser[VariantPathSegment] =
    for {
      key <- '.' ~> "[^\\.\\[]+".r | "['" ~> "[^']*".r <~ "']" |
        "[\"" ~> """[^"]*""".r <~ "\"]"
    } yield {
      ObjectExtraction(key)
    }

  // Only bracket keys decode escapes.
  private val escapedKey: Parser[VariantPathSegment] =
    '.' ~> "[^\\.\\[]+".r ^^ ObjectExtraction |
      "['" ~> """[^'\\]*+(?:\\[\s\S][^'\\]*+)*+""".r <~ "']" ^^ { k =>
        ObjectExtraction(unescapeQuotedKey(k, '\''))
      } |
      "[\"" ~> """[^"\\]*+(?:\\[\s\S][^"\\]*+)*+""".r <~ "\"]" ^^ { k =>
        ObjectExtraction(unescapeQuotedKey(k, '"'))
      }

  // Match a surrogate pair, `\uXXXX`, or a backslash followed by one character.
  private val escapeSeq =
    ("""\\(u[dD][89abAB][0-9a-fA-F]{2}\\u[dD][c-fC-F][0-9a-fA-F]{2}|""" +
      """u[0-9a-fA-F]{4}|[\s\S])""").r

  // Unrecognized escapes remain literal.
  private def unescapeQuotedKey(raw: String, quote: Char): String =
    if (raw.indexOf('\\') < 0) raw
    else escapeSeq.replaceAllIn(raw, m =>
      Regex.quoteReplacement(decodeEscape(m.group(1), quote)))

  private def decodeEscape(esc: String, quote: Char): String = esc match {
    case "b" => "\b"
    case "f" => "\f"
    case "n" => "\n"
    case "r" => "\r"
    case "t" => "\t"
    case "/" => "/"
    case "\\" => "\\"
    case "'" if quote == '\'' => "'"
    case "\"" if quote == '"' => "\""
    case escape if escape.length == 11 =>
      val high = Integer.parseInt(escape.substring(1, 5), 16).toChar
      val low = Integer.parseInt(escape.substring(7), 16).toChar
      s"$high$low"
    case escape if escape.length == 5 =>
      val decoded = Integer.parseInt(escape.substring(1), 16).toChar
      if (Character.isSurrogate(decoded)) "\\" + escape else decoded.toString
    case other => "\\" + other
  }

  // Escape and quote a key using bracket notation.
  private[variant] def quoteKey(key: String, quote: Char): String = {
    val result = new java.lang.StringBuilder(key.length + 4).append('[').append(quote)
    var i = 0
    while (i < key.length) {
      key.charAt(i) match {
        case '\\' => result.append("\\\\")
        case c if c == quote => result.append('\\').append(c)
        case '\b' => result.append("\\b")
        case '\f' => result.append("\\f")
        case '\n' => result.append("\\n")
        case '\r' => result.append("\\r")
        case '\t' => result.append("\\t")
        case c if c < 0x20 => result.append("\\u%04x".format(c.toInt))
        case c => result.append(c)
      }
      i += 1
    }
    result.append(quote).append(']').toString
  }

  private val escapedParser = phrase(root ~> rep(escapedKey | index))
  private val literalBackslashParser = phrase(root ~> rep(literalBackslashKey | index))
  // Used only for a path that contains `[*]`, so that parsing other paths costs what it did
  // without the wildcard.
  private val escapedWildcardParser = phrase(root ~> rep(escapedKey | index | wildcard))
  private val literalBackslashWildcardParser =
    phrase(root ~> rep(literalBackslashKey | index | wildcard))

  // A path with a `[*]` segment does not parse if `allowWildcard` is false.
  def parse(
      str: String,
      legacyPathBackslashAsLiteral: Boolean,
      allowWildcard: Boolean = true): Option[Array[VariantPathSegment]] = {
    val hasWildcard = allowWildcard && str.contains("[*]")
    val parser = if (legacyPathBackslashAsLiteral) {
      if (hasWildcard) literalBackslashWildcardParser else literalBackslashParser
    } else {
      if (hasWildcard) escapedWildcardParser else escapedParser
    }
    try {
      this.parseAll(parser, str) match {
        case Success(result, _) => Some(result.toArray)
        case _ => None
      }
    } catch {
      case _: NumberFormatException => None
    }
  }
}

sealed trait VariantPathArg

case class FoldableVariantPath(segments: Array[VariantPathSegment], pathStr: String)
    extends VariantPathArg {
  // Retain the original path for insert/set/append error messages. `VariantBuilder.PathSegment`
  // is not `Serializable`, so the Java form is `@transient` and re-derived once per executor task
  // after deserialization.
  @transient lazy val javaSegments: Array[VariantBuilder.PathSegment] =
    VariantExpressionEvalUtils.toJavaSegments(segments)
}

case class DynamicVariantPath(expr: Expression) extends VariantPathArg

object VariantPathArg {
  private def parseFoldableExpression(
      child: Expression,
      functionName: String,
      legacyPathBackslashAsLiteral: Boolean,
      allowRoot: Boolean): Option[FoldableVariantPath] = {
    val value = child.eval()
    if (value == null) {
      None
    } else {
      val pathStr = value.asInstanceOf[UTF8String].toString
      Some(FoldableVariantPath(
        VariantExpressionEvalUtils.parseVariantPath(
          pathStr, functionName, legacyPathBackslashAsLiteral, allowRoot), pathStr))
    }
  }

  def fromExpression(
      child: Expression,
      functionName: String,
      legacyPathBackslashAsLiteral: Boolean,
      allowRoot: Boolean = false): Option[VariantPathArg] = {
    if (child.foldable) {
      parseFoldableExpression(child, functionName, legacyPathBackslashAsLiteral, allowRoot)
    } else {
      Some(DynamicVariantPath(child))
    }
  }

  def foldableFromExpression(
      child: Expression,
      functionName: String,
      legacyPathBackslashAsLiteral: Boolean,
      allowRoot: Boolean = false): Option[FoldableVariantPath] = {
    if (child.foldable) {
      parseFoldableExpression(child, functionName, legacyPathBackslashAsLiteral, allowRoot)
    } else {
      None
    }
  }
}

object VariantManipulationExpressionUtils extends QueryErrorsBase {
  // Callers cache this result and force parsing before their NULL short-circuit.
  // A dynamic path or constant NULL has no cached parsed path.
  def foldablePath(
      path: Expression,
      functionName: String,
      legacyPathBackslashAsLiteral: Boolean,
      allowRoot: Boolean = false): Option[FoldableVariantPath] =
    VariantPathArg.foldableFromExpression(
      path, functionName, legacyPathBackslashAsLiteral, allowRoot)

  def checkValueType(dataType: DataType): TypeCheckResult = {
    if (dataType == NullType || VariantGet.checkDataType(dataType, allowStructsAndMaps = false)) {
      TypeCheckResult.TypeCheckSuccess
    } else {
      DataTypeMismatch(
        errorSubClass = "CAST_WITHOUT_SUGGESTION",
        messageParameters =
          Map("srcType" -> toSQLType(dataType), "targetType" -> toSQLType(VariantType)))
    }
  }

  def assignVariantResult(ev: ExprCode, call: String, nullable: Boolean): String = {
    if (nullable) {
      s"""
         |${ev.value} = $call;
         |${ev.isNull} = ${ev.value} == null;
       """.stripMargin
    } else {
      s"${ev.value} = $call;"
    }
  }
}

/**
 * The implementation for `variant_get` and `try_variant_get` expressions. Extracts a sub-variant
 * value according to a path and cast it into a concrete data type.
 * @param child The source variant value to extract from.
 * @param path A literal path expression. It has the same format as the JSON path.
 * @param targetType The target data type to cast into. Any non-nullable annotations are ignored.
 * @param failOnError Controls whether the expression should throw an exception or return null if
 *                    the cast fails.
 * @param timeZoneId A string identifier of a time zone. It is required by timestamp-related casts.
 */
case class VariantGet(
    child: Expression,
    path: Expression,
    targetType: DataType,
    failOnError: Boolean,
    timeZoneId: Option[String] = None,
    legacyPathBackslashAsLiteral: Boolean =
      SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL))
    extends BinaryExpression
    with TimeZoneAwareExpression
    with ExpectsInputTypes
    with QueryErrorsBase {
  override def checkInputDataTypes(): TypeCheckResult = {
    val check = super.checkInputDataTypes()
    if (check.isFailure) {
      check
    } else if (!VariantGet.checkDataType(targetType, allowFileType = true)) {
      DataTypeMismatch(
        errorSubClass = "CAST_WITHOUT_SUGGESTION",
        messageParameters =
          Map("srcType" -> toSQLType(VariantType), "targetType" -> toSQLType(targetType)))
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  override lazy val dataType: DataType = targetType.asNullable

  @transient private lazy val parsedPath: Option[Array[VariantPathSegment]] = {
    if (path.foldable) {
      val pathValue = path.eval().toString
      Some(VariantGet.getParsedPath(pathValue, prettyName, legacyPathBackslashAsLiteral))
    } else {
      None
    }
  }

  // The number of `[*]` segments in the parsed `path`, if it is a constant; a quoted key named
  // `[*]`, as in `$['[*]']`, does not count. Also 0 for a constant path that fails to evaluate:
  // callers then treat it as a path without `[*]`, and whichever code evaluates it next raises its
  // error.
  @transient private lazy val wildcardCount: Int = if (path.foldable) {
    try {
      val p = path.eval()
      if (p != null && p.toString.contains("[*]")) {
        VariantPathParser.parse(p.toString, legacyPathBackslashAsLiteral)
          .map(_.count(_ == ArrayWildcardExtraction)).getOrElse(0)
      } else {
        0
      }
    } catch {
      case NonFatal(_) => 0
    }
  } else {
    0
  }

  def hasWildcardPath: Boolean = wildcardCount > 0

  // Whether `path` has several `[*]`. Their matches are flattened into one array, which can be
  // larger than the variant that they come from, so that collecting them can fail with
  // VARIANT_SIZE_LIMIT. The matches of one `[*]` are values of one array, and their array is not
  // larger than that array.
  def hasSeveralWildcards: Boolean = wildcardCount > 1

  final override def nodePatternsInternal(): Seq[TreePattern] = Seq(VARIANT_GET)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(VariantType, StringTypeWithCollation(supportsTrimCollation = true))

  override def prettyName: String = if (failOnError) "variant_get" else "try_variant_get"

  override def nullable: Boolean = true
  override def nullIntolerant: Boolean = true

  private lazy val castArgs = VariantCastArgs(
    failOnError,
    timeZoneId,
    zoneId,
    SQLConf.get.getConf(SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS))

  override def eval(input: InternalRow): Any = {
    val _ = parsedPath
    super.eval(input)
  }

  protected override def nullSafeEval(input: Any, path: Any): Any = parsedPath match {
    case Some(pp) =>
      VariantGet.variantGet(input.asInstanceOf[VariantVal], pp, dataType, castArgs)
    case _ =>
      VariantGet.variantGet(input.asInstanceOf[VariantVal], path.asInstanceOf[UTF8String], dataType,
        castArgs, prettyName, legacyPathBackslashAsLiteral)
  }

  protected override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val tmp = ctx.freshVariable("tmp", classOf[Object])
    val childCode = child.genCode(ctx)
    val dataTypeArg = ctx.addReferenceObj("dataType", dataType)
    val castArgsArg = ctx.addReferenceObj("castArgs", castArgs)
    val (pathCode, parsedPathArg) = if (parsedPath.isEmpty) {
      val pathCode = path.genCode(ctx)
      (pathCode, pathCode.value)
    } else {
      (
        new ExprCode(EmptyBlock, FalseLiteral, TrueLiteral),
        ctx.addReferenceObj("parsedPath", parsedPath.get)
      )
    }
    val code = code"""
      ${childCode.code}
      ${pathCode.code}
      boolean ${ev.isNull} = ${childCode.isNull} || ${pathCode.isNull};
      ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
      if (!${ev.isNull}) {
        Object $tmp = org.apache.spark.sql.catalyst.expressions.variant.VariantGet.variantGet(
          ${childCode.value}, $parsedPathArg, $dataTypeArg,
          $castArgsArg${if (parsedPath.isEmpty) {
            s""", "$prettyName", $legacyPathBackslashAsLiteral"""
          } else ""});
        if ($tmp == null) {
          ${ev.isNull} = true;
        } else {
          ${ev.value} = (${CodeGenerator.boxedType(dataType)})$tmp;
        }
      }
    """
    ev.copy(code = code)
  }

  override def left: Expression = child

  override def right: Expression = path

  override protected def withNewChildrenInternal(
      newChild: Expression,
      newPath: Expression): VariantGet = copy(child = newChild, path = newPath)

  override def withTimeZone(timeZoneId: String): VariantGet = copy(timeZoneId = Option(timeZoneId))
}

// Several parameters used by `VariantGet.cast`. Packed together to simplify parameter passing.
// `allowDuplicateMapKeys` is the value of `spark.sql.legacy.castMapAllowDuplicateKeys`, see
// `VariantGet.buildMap`.
case class VariantCastArgs(
    failOnError: Boolean,
    zoneStr: Option[String],
    zoneId: ZoneId,
    allowDuplicateMapKeys: Boolean) {
  // Building a `Cast` is costly, so each scalar cast is built once and reused for every value.
  @transient private lazy val scalarCasts =
    new ConcurrentHashMap[(DataType, DataType), Option[Cast]]()

  /**
   * Returns a TRY cast from `from` to `to` that reads its input from ordinal 0, or None if the
   * types cannot be cast.
   */
  def scalarCast(from: DataType, to: DataType): Option[Cast] =
    scalarCasts.computeIfAbsent((from, to), _ =>
      if (Cast.canAnsiCast(from, to)) {
        Some(Cast(BoundReference(0, from, nullable = false), to, zoneStr, EvalMode.TRY))
      } else {
        None
      })
}

case object VariantGet {
  /**
   * Returns whether a data type can be cast into/from variant. For scalar types, we allow a subset
   * of them. For nested types, we reject map types with a non-string key type.
   *
   * With `allowFileType`, for a cast from a variant, a FILE of unknown mode is accepted as well,
   * also nested. A FILE cannot be cast to a variant yet.
   */
  def checkDataType(
      dataType: DataType,
      allowStructsAndMaps: Boolean = true,
      allowFileType: Boolean = false): Boolean =
    dataType match {
    case _: CharType | _: VarcharType => false
    case _: NumericType | BooleanType | _: StringType | BinaryType | _: DatetimeType |
        VariantType =>
      true
    case ArrayType(elementType, _) =>
      checkDataType(elementType, allowStructsAndMaps, allowFileType)
    case MapType(_: CharType | _: VarcharType, _, _) => false
    case MapType(_: StringType, valueType, _) if allowStructsAndMaps =>
        checkDataType(valueType, allowStructsAndMaps, allowFileType)
    case StructType(fields) if allowStructsAndMaps =>
        fields.forall(f => checkDataType(f.dataType, allowStructsAndMaps, allowFileType))
    case FileType(FileTypeMode.UNKNOWN) => allowFileType && allowStructsAndMaps
    case _ => false
  }

  /**
   * Get parsed Array[VariantPathSegment] from string representing path
   */
  def getParsedPath(
      pathValue: String,
      prettyName: String,
      legacyPathBackslashAsLiteral: Boolean): Array[VariantPathSegment] = {
    VariantPathParser.parse(pathValue, legacyPathBackslashAsLiteral).getOrElse {
      throw QueryExecutionErrors.invalidVariantGetPath(pathValue, prettyName)
    }
  }

  /** The actual implementation of the `VariantGet` expression. */
  def variantGet(
      input: VariantVal,
      parsedPath: Array[VariantPathSegment],
      dataType: DataType,
      castArgs: VariantCastArgs): Any =
    variantGet(new Variant(input.getValue, input.getMetadata), parsedPath, 0, dataType, castArgs)

  /** Extracts from `input` the part of `parsedPath` that starts at the index `start`. */
  def variantGet(
      input: Variant,
      parsedPath: Array[VariantPathSegment],
      start: Int,
      dataType: DataType,
      castArgs: VariantCastArgs): Any = {
    var v = input
    var i = start
    while (i < parsedPath.length) {
      v = parsedPath(i) match {
        case ObjectExtraction(key) if v.getType == Type.OBJECT => v.getFieldByKey(key)
        case ArrayExtraction(index) if v.getType == Type.ARRAY => v.getElementAtIndex(index)
        case ArrayWildcardExtraction if v.getType == Type.ARRAY =>
          return wildcardMatches(v, parsedPath, i, dataType, castArgs)
        case _ => null
      }
      if (v == null) return null
      i += 1
    }
    VariantGet.cast(v, dataType, castArgs)
  }

  // A separate method, so that the closure does not capture the loop variables of `variantGet`.
  private def wildcardMatches(
      v: Variant,
      parsedPath: Array[VariantPathSegment],
      start: Int,
      dataType: DataType,
      castArgs: VariantCastArgs): Any =
    wildcardResult(dataType, castArgs)(_.collect(v, parsedPath, start))

  /**
   * Collects the values that a path with `[*]` matches into a variant array. A caller that reads
   * a match from another source calls `startMatch` and then appends the match to `builder`.
   */
  final class WildcardMatches private[VariantGet] () {
    val builder = new VariantBuilder(false)
    private[this] val arrayStart = builder.getWritePos
    private[this] val offsets = new java.util.ArrayList[Integer]()

    def startMatch(): Unit = offsets.add(builder.getWritePos - arrayStart)

    /**
     * Adds every value in `v` that `parsedPath` matches from the index `i`. Values with no match
     * are skipped.
     */
    def collect(v: Variant, parsedPath: Array[VariantPathSegment], i: Int): Unit = {
      if (i == parsedPath.length) {
        startMatch()
        builder.appendVariant(v)
      } else {
        parsedPath(i) match {
          case ObjectExtraction(key) if v.getType == Type.OBJECT =>
            val field = v.getFieldByKey(key)
            if (field != null) collect(field, parsedPath, i + 1)
          case ArrayExtraction(index) if v.getType == Type.ARRAY =>
            val element = v.getElementAtIndex(index)
            if (element != null) collect(element, parsedPath, i + 1)
          case ArrayWildcardExtraction if v.getType == Type.ARRAY =>
            for (j <- 0 until v.arraySize()) collect(v.getElementAtIndex(j), parsedPath, i + 1)
          case _ =>
        }
      }
    }

    private[VariantGet] def result(): Variant = {
      builder.finishWritingArray(arrayStart, offsets)
      builder.result()
    }
  }

  /**
   * Returns the result of a path with `[*]`, the variant array of the values that `collect` adds,
   * as `dataType`.
   */
  def wildcardResult(dataType: DataType, castArgs: VariantCastArgs)(
      collect: WildcardMatches => Unit): Any = {
    val matches = try {
      val matches = new WildcardMatches
      collect(matches)
      matches.result()
    } catch {
      case _: VariantSizeLimitException =>
        throw QueryExecutionErrors.variantSizeLimitError(
          VariantUtil.SIZE_LIMIT, if (castArgs.failOnError) "variant_get" else "try_variant_get")
    }
    // The array is already built with only the metadata it needs.
    if (dataType == VariantType) {
      new VariantVal(matches.getValue, matches.getMetadata)
    } else {
      VariantGet.cast(matches, dataType, castArgs)
    }
  }

  /**
   * Implementation of the `VariantGet` expression where the path is provided as a UTF8String
   */
  def variantGet(
      input: VariantVal,
      path: UTF8String,
      dataType: DataType,
      castArgs: VariantCastArgs,
      prettyName: String,
      legacyPathBackslashAsLiteral: Boolean): Any = {
    val pathValue = path.toString
    val parsedPath = VariantGet.getParsedPath(pathValue, prettyName, legacyPathBackslashAsLiteral)
    variantGet(input, parsedPath, dataType, castArgs)
  }

  /**
   * A simple wrapper of the `cast` function that takes `Variant` rather than `VariantVal`. The
   * `Cast` expression uses it and makes the implementation simpler.
   */
  def cast(input: VariantVal, dataType: DataType, castArgs: VariantCastArgs): Any = {
    val v = new Variant(input.getValue, input.getMetadata)
    VariantGet.cast(v, dataType, castArgs)
  }

  /**
   * Cast a variant `v` into a target data type `dataType`. If the variant represents a variant
   * null, the result is always a SQL NULL. The cast may fail due to an illegal type combination
   * (e.g., cast a variant int to binary), or an invalid input valid (e.g, cast a variant string
   * "hello" to int). If the cast fails, throw an exception when `failOnError` is true, or return a
   * SQL NULL when it is false.
   */
  def cast(v: Variant, dataType: DataType, castArgs: VariantCastArgs): Any = {
    def invalidCast(): Any = {
      if (castArgs.failOnError) {
        throw QueryExecutionErrors.invalidVariantCast(v.toJson(castArgs.zoneId), dataType)
      } else {
        null
      }
    }

    if (dataType == VariantType) {
      // Build a new variant, in order to strip off any unnecessary metadata.
      val builder = new VariantBuilder(false)
      builder.appendVariant(v)
      val result = builder.result()
      return new VariantVal(result.getValue, result.getMetadata)
    }
    val variantType = v.getType
    if (variantType == Type.NULL) return null
    if (variantType == Type.UUID) {
      // A VARIANT UUID can only be cast to the default STRING type.
      if (dataType == StringType) {
        return UTF8String.fromString(v.getUuid.toString)
      } else {
        return invalidCast()
      }
    }
    dataType match {
      case _: AtomicType =>
        val (value, valueType): (Any, DataType) = variantType match {
          case Type.OBJECT | Type.ARRAY =>
            dataType match {
              case st: StringType if !StringHelper.isPlainString(st) =>
                (UTF8String.fromString(v.toJson(castArgs.zoneId)), StringType)
              case _: StringType =>
                return UTF8String.fromString(v.toJson(castArgs.zoneId))
              case _ =>
                return invalidCast()
            }
          case Type.BOOLEAN => (v.getBoolean, BooleanType)
          case Type.LONG => (v.getLong, LongType)
          case Type.STRING => (UTF8String.fromString(v.getString), StringType)
          case Type.DOUBLE => (v.getDouble, DoubleType)
          case Type.DECIMAL =>
            val d = Decimal(v.getDecimal)
            (d, DecimalType(d.precision, d.scale))
          case Type.DATE => (v.getLong.toInt, DateType)
          case Type.TIMESTAMP => (v.getLong, TimestampType)
          case Type.TIMESTAMP_NTZ => (v.getLong, TimestampNTZType)
          case Type.FLOAT => (v.getFloat, FloatType)
          case Type.BINARY => (v.getBinary, BinaryType)
          // We have handled other cases and should never reach here. This case is only intended
          // to by pass the compiler exhaustiveness check.
          case _ => throw new SparkRuntimeException(
            errorClass = "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT",
            messageParameters = Map("id" -> v.getTypeInfo.toString)
          )
        }
        valueType match {
          case LongType if dataType == TimestampType =>
            try castLongToTimestamp(value.asInstanceOf[Long])
            catch {
              case _: ArithmeticException => invalidCast()
            }
          case _: DecimalType if dataType == TimestampType =>
            try castDecimalToTimestamp(value.asInstanceOf[Decimal])
            catch {
              case _: ArithmeticException => invalidCast()
            }
          // `Cast` returns the value as is when the types match.
          case _ if valueType == dataType => value
          case _ =>
            castArgs.scalarCast(valueType, dataType) match {
              case Some(cast) =>
                val result = cast.eval(new GenericInternalRow(Array[Any](value)))
                if (result == null) invalidCast() else result
              case None => invalidCast()
            }
        }
      case ArrayType(elementType, _) =>
        if (variantType == Type.ARRAY) {
          val size = v.arraySize()
          val array = new Array[Any](size)
          for (i <- 0 until size) {
            array(i) = cast(v.getElementAtIndex(i), elementType, castArgs)
          }
          new GenericArrayData(array)
        } else {
          invalidCast()
        }
      case mt @ MapType(kt: StringType, valueType, _) if StringHelper.isPlainString(kt) =>
        if (variantType == Type.OBJECT) {
          val size = v.objectSize()
          val keyArray = new Array[Any](size)
          val valueArray = new Array[Any](size)
          for (i <- 0 until size) {
            val field = v.getFieldAtIndex(i)
            keyArray(i) = UTF8String.fromString(field.key)
            valueArray(i) = cast(field.value, valueType, castArgs)
          }
          buildMap(keyArray, valueArray, mt, castArgs)
        } else {
          invalidCast()
        }
      case st @ StructType(fields) =>
        if (variantType == Type.OBJECT) {
          val row = new GenericInternalRow(fields.length)
          for (i <- 0 until v.objectSize()) {
            val field = v.getFieldAtIndex(i)
            st.getFieldIndex(field.key) match {
              case Some(idx) =>
                row.update(idx, cast(field.value, fields(idx).dataType, castArgs))
              case _ =>
            }
          }
          row
        } else {
          invalidCast()
        }
      // An object casts to a FILE by the names of its public fields, matched case-insensitively.
      // A missing field is NULL, and other keys, including `inline`, are ignored: a string in a
      // variant does not hold the bytes of `inline`, and the internal field cannot be set this
      // way. A field given twice is an error, and so is a value that is not a valid FILE; both
      // are NULL when `failOnError` is false, like any other failed cast.
      case _: FileType =>
        if (variantType == Type.OBJECT) {
          val row = new GenericInternalRow(FileType.FIELDS.length)
          val seen = new Array[Boolean](FileType.PUBLIC_FIELDS.length)
          var i = 0
          while (i < v.objectSize()) {
            val field = v.getFieldAtIndex(i)
            val idx = FileType.PUBLIC_FIELDS.indexWhere(_.name.equalsIgnoreCase(field.key))
            if (idx >= 0) {
              if (seen(idx)) {
                if (!castArgs.failOnError) return null
                throw QueryExecutionErrors.castToFileTypeDuplicateFieldError(
                  VariantType, FileType.PUBLIC_FIELDS(idx).name)
              }
              seen(idx) = true
              row.update(idx, cast(field.value, FileType.PUBLIC_FIELDS(idx).dataType, castArgs))
            }
            i += 1
          }
          if (castArgs.failOnError) {
            FileTypeCastUtils.validateFileTypeRow(row, VariantType)
          } else if (FileTypeCastUtils.isValidFileTypeRow(row)) {
            row
          } else {
            null
          }
        } else {
          invalidCast()
        }
    }
  }

  /**
   * Whether a cast from a variant object to `mapType` applies `spark.sql.mapKeyDedupPolicy` to its
   * result, see `buildMap`. `allowDuplicateMapKeys` is the value of
   * `spark.sql.legacy.castMapAllowDuplicateKeys`.
   */
  def deduplicatesMapKeys(mapType: MapType, allowDuplicateMapKeys: Boolean): Boolean =
    !allowDuplicateMapKeys && (mapType.keyType match {
      case s: StringType => !s.supportsBinaryEquality
      case _ => false
    })

  /**
   * Builds the map that a cast from a variant object to `mapType` returns, from the object's field
   * names and cast values. The field names of an object are distinct, but a key collation without
   * binary equality, such as UTF8_LCASE, can make two of them equal. So such a map applies
   * `spark.sql.mapKeyDedupPolicy`, as a map-to-map cast does, unless
   * `spark.sql.legacy.castMapAllowDuplicateKeys` is true: under EXCEPTION, a duplicate key fails
   * the cast when `castArgs.failOnError` is true and makes it return NULL otherwise.
   */
  def buildMap(
      keys: Array[_],
      values: Array[_],
      mapType: MapType,
      castArgs: VariantCastArgs): Any = {
    if (deduplicatesMapKeys(mapType, castArgs.allowDuplicateMapKeys)) {
      buildMap(keys, values, new ArrayBasedMapBuilder(mapType.keyType, mapType.valueType),
        castArgs)
    } else {
      ArrayBasedMapData(keys, values)
    }
  }

  /**
   * Builds the map of `buildMap` for a map type whose keys `deduplicatesMapKeys`, with `builder`,
   * a fresh builder of its key and value types. `from` leaves the builder fresh also when it fails,
   * so a caller can reuse one builder for every map.
   */
  def buildMap(
      keys: Array[_],
      values: Array[_],
      builder: ArrayBasedMapBuilder,
      castArgs: VariantCastArgs): Any = {
    try {
      builder.from(new GenericArrayData(keys), new GenericArrayData(values))
    } catch {
      case e: SparkRuntimeException
          if !castArgs.failOnError && e.getCondition == "DUPLICATED_MAP_KEY" =>
        null
    }
  }

  // We mostly use the `Cast` expression to implement the cast, but we need some custom logic for
  // certain type combinations.
  //
  // `castLongToTimestamp/castDecimalToTimestamp`: `Cast` silently ignores the overflow in the
  // long/decimal -> timestamp cast, and we want to enforce strict overflow checks. They both throw
  // an `ArithmeticException` when overflow happens.
  def castLongToTimestamp(input: Long): Long =
    Math.multiplyExact(input, MICROS_PER_SECOND)

  def castDecimalToTimestamp(input: Decimal): Long = {
    val multiplier = new java.math.BigDecimal(MICROS_PER_SECOND)
    input.toJavaBigDecimal.multiply(multiplier).toBigInteger.longValueExact()
  }

  // Cast decimal to string, but strip any trailing zeros. We don't have to call it if the decimal
  // is returned by `Variant.getDecimal`, which already strips any trailing zeros. But we need it
  // if the decimal is produced by Spark internally, e.g., on a shredded decimal produced by the
  // Spark Parquet reader.
  def castDecimalToString(input: Decimal): UTF8String =
    UTF8String.fromString(input.toJavaBigDecimal.stripTrailingZeros.toPlainString)
}

abstract class ParseJsonExpressionBuilderBase(failOnError: Boolean) extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 1) {
      ParseJson(expressions.head, failOnError)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(1), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(jsonStr) - Parse a JSON string as a Variant value. Throw an exception when the string is not valid JSON value.",
  arguments = """
    Arguments:
      * jsonStr - The JSON string to parse as a Variant value.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"a":1,"b":0.8}');
       {"a":1,"b":0.8}
  """,
  since = "4.0.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object ParseJsonExpressionBuilder extends ParseJsonExpressionBuilderBase(true)

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(jsonStr) - Parse a JSON string as a Variant value. Return NULL when the string is not valid JSON value.",
  arguments = """
    Arguments:
      * jsonStr - The JSON string to parse as a Variant value.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"a":1,"b":0.8}');
       {"a":1,"b":0.8}
      > SELECT _FUNC_('{"a":1,');
       NULL
  """,
  since = "4.0.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object TryParseJsonExpressionBuilder extends ParseJsonExpressionBuilderBase(false)

abstract class VariantGetExpressionBuilderBase(failOnError: Boolean) extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 2) {
      VariantGet(expressions(0), expressions(1), VariantType, failOnError)
    } else if (numArgs == 3) {
      VariantGet(
        expressions(0),
        expressions(1),
        ExprUtils.evalTypeExpr(expressions(2)),
        failOnError)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(2, 3), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path[, type]) - Extracts a sub-variant from `v` according to `path`, and then cast the sub-variant to `type`. When `type` is omitted, it is default to `variant`. Returns null if the path does not exist. A `[*]` in `path` matches every element of an array, and the sub-variant is then an array of all the values `path` matches, which is empty if no value matches. `type` applies to that whole array, so use an array type such as `array<int>` to cast its values. Returns null if there is no array at the first `[*]`. Throws an exception if the cast fails.",
  arguments = """
    Arguments:
      * v - A variant value to extract from.
      * path - A string expression in JSONPath format that identifies the sub-variant to extract.
      * type - An optional string literal naming the SQL type to cast the extracted sub-variant to.
          When omitted, it defaults to `variant`.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', 'int');
       1
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.b', 'int');
       NULL
      > SELECT _FUNC_(parse_json('[1, "2"]'), '$[1]', 'string');
       2
      > SELECT _FUNC_(parse_json('[1, "2"]'), '$[2]', 'string');
       NULL
      > SELECT _FUNC_(parse_json('[1, "hello"]'), '$[1]');
       "hello"
      > SELECT _FUNC_(parse_json('{"a": [{"b": 1}, {"c": 2}, {"b": 3}]}'), '$.a[*].b');
       [1,3]
      > SELECT _FUNC_(parse_json('{"a": [{"b": 1}, {"c": 2}, {"b": 3}]}'), '$.a[*].b', 'array<int>');
       [1,3]
  """,
  since = "4.0.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object VariantGetExpressionBuilder extends VariantGetExpressionBuilderBase(true)

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path[, type]) - Extracts a sub-variant from `v` according to `path`, and then cast the sub-variant to `type`. When `type` is omitted, it is default to `variant`. Returns null if the path does not exist or the cast fails. A `[*]` in `path` matches every element of an array, and the sub-variant is then an array of all the values `path` matches, which is empty if no value matches. `type` applies to that whole array, so use an array type such as `array<int>` to cast its values. Returns null if there is no array at the first `[*]`.",
  arguments = """
    Arguments:
      * v - A variant value to extract from.
      * path - A string expression in JSONPath format that identifies the sub-variant to extract.
      * type - An optional string literal naming the SQL type to cast the extracted sub-variant to.
          When omitted, it defaults to `variant`.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', 'int');
       1
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.b', 'int');
       NULL
      > SELECT _FUNC_(parse_json('[1, "2"]'), '$[1]', 'string');
       2
      > SELECT _FUNC_(parse_json('[1, "2"]'), '$[2]', 'string');
       NULL
      > SELECT _FUNC_(parse_json('[1, "hello"]'), '$[1]');
       "hello"
      > SELECT _FUNC_(parse_json('[1, "hello"]'), '$[1]', 'int');
       NULL
      > SELECT _FUNC_(parse_json('{"a": [{"b": 1}, {"c": 2}, {"b": 3}]}'), '$.a[*].b');
       [1,3]
      > SELECT _FUNC_(parse_json('{"a": [{"b": 1}, {"c": 2}, {"b": 3}]}'), '$.a[*].b', 'array<int>');
       [1,3]
      > SELECT _FUNC_(parse_json('{"a": [{"b": 1}, {"c": 2}, {"b": 3}]}'), '$.a[*].b', 'int');
       NULL
  """,
  since = "4.0.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object TryVariantGetExpressionBuilder extends VariantGetExpressionBuilderBase(false)

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path1[, path2, ...]) - Removes fields or array elements from a variant at " +
    "the given JSONPath locations. Multiple paths are applied left to right. Returns NULL if " +
    "`v` is NULL; NULL paths are skipped.",
  arguments = """
    Arguments:
      * v - A variant value to mutate.
      * path1, path2, ... - One or more string expressions, each evaluating to a JSONPath
          identifying a deletion target. A valid path should start with `$` and is followed by
          one or more segments like `[123]`, `.name`, `['name']`, or `["name"]`. The root path
          `$` is not allowed.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1, "b": 2, "c": 3, "items": [1, 2, 3]}'), NULL, '$.a', '$.c');
       {"b":2,"items":[1,2,3]}
      > SELECT _FUNC_(parse_json('{"a": 1, "b": 2, "c": 3, "items": [1, 2, 3]}'), '$.missing');
       {"a":1,"b":2,"c":3,"items":[1,2,3]}
      > SELECT _FUNC_(parse_json('{"a": 1, "b": 2, "c": 3, "items": [1, 2, 3]}'), '$.items[0]', '$.items[0]');
       {"a":1,"b":2,"c":3,"items":[3]}
      > SELECT _FUNC_(NULL, '$.a');
       NULL
  """,
  since = "4.3.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
case class VariantDelete(
    children: Seq[Expression],
    legacyPathBackslashAsLiteral: Boolean =
      SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL))
    extends Expression
    with ExpectsInputTypes {

  def this(children: Seq[Expression]) =
    this(children, SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL))

  override def dataType: DataType = VariantType

  override def nullable: Boolean = children.headOption.forall(_.nullable)

  override def inputTypes: Seq[AbstractDataType] = {
    // First argument is the variant; subsequent arguments are JSONPath strings.
    VariantType +: Seq.fill(math.max(children.length - 1, 0))(
      StringTypeWithCollation(supportsTrimCollation = true))
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.length < 2) {
      // `wrongNumArgsError` already quotes the function name via `toSQLId`, so pass the raw name.
      throw QueryCompilationErrors.wrongNumArgsError(
        prettyName, Seq("> 1"), children.length)
    }
    super.checkInputDataTypes()
  }

  private def variantChild: Expression = children.head
  private def pathChildren: Seq[Expression] = children.tail

  @transient private lazy val pathArgs: Seq[VariantPathArg] =
    pathChildren.flatMap(
      VariantPathArg.fromExpression(_, prettyName, legacyPathBackslashAsLiteral))

  override def eval(input: InternalRow): Any = {
    val inputVariant = variantChild.eval(input).asInstanceOf[VariantVal]
    if (inputVariant == null) return null
    var current = inputVariant
    val args = pathArgs
    var i = 0
    while (i < args.length) {
      args(i) match {
        case parsed: FoldableVariantPath =>
          current = VariantExpressionEvalUtils.deleteAtPath(current, parsed.javaSegments)
        case DynamicVariantPath(expr) =>
          val pathVal = expr.eval(input).asInstanceOf[UTF8String]
          if (pathVal != null) {
            current = VariantExpressionEvalUtils.deleteAtPath(
              current, pathVal, legacyPathBackslashAsLiteral)
          }
      }
      i += 1
    }
    current
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val cls = VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
    val variantValType = CodeGenerator.javaType(VariantType)
    val childCode = variantChild.genCode(ctx)
    val current = ctx.freshName("vdCurrent")

    val perPath = pathArgs.map {
      case parsed: FoldableVariantPath =>
        val parsedArg = ctx.addReferenceObj("vdParsed", parsed)
        s"$current = $cls.deleteAtPath($current, $parsedArg.javaSegments());"
      case DynamicVariantPath(expr) =>
        val pCode = expr.genCode(ctx)
        s"""
           |${pCode.code}
           |if (!${pCode.isNull}) {
           |  $current = $cls.deleteAtPath(
           |    $current, ${pCode.value}, $legacyPathBackslashAsLiteral);
           |}
         """.stripMargin
    }.mkString("\n")

    val code = code"""
      ${childCode.code}
      boolean ${ev.isNull} = ${childCode.isNull};
      $variantValType ${ev.value} = ${CodeGenerator.defaultValue(VariantType)};
      if (!${ev.isNull}) {
        $variantValType $current = ${childCode.value};
        $perPath
        ${ev.value} = $current;
      }
    """
    ev.copy(code = code)
  }

  override def prettyName: String = "variant_delete"

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): VariantDelete = copy(children = newChildren)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path1[, path2, ...]) - Keeps only the fields or array elements of a variant " +
    "at the given JSONPath locations, preserving their enclosing structure; kept array elements " +
    "are compacted into a new array in their original order. If no path matches, an object or " +
    "array input yields an empty object or array, while a scalar or variant-null input is " +
    "unchanged. Returns NULL if `v` is NULL; NULL paths are skipped.",
  arguments = """
    Arguments:
      * v - A variant value to project.
      * path1, path2, ... - One or more string expressions, each evaluating to a JSONPath
          identifying a substructure to keep. A valid path should start with `$` and is followed by
          zero or more segments like `[123]`, `.name`, `['name']`, or `["name"]`.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1, "b": 2, "c": 3}'), '$.a', '$.c');
       {"a":1,"c":3}
      > SELECT _FUNC_(parse_json('{"a": {"b": 1, "c": 2}, "d": 3}'), '$.a.b');
       {"a":{"b":1}}
      > SELECT _FUNC_(parse_json('[10, 20, 30, 40]'), '$[0]', '$[2]');
       [10,30]
      > SELECT _FUNC_(parse_json('{"a": 1, "b": 2}'), NULL, '$.a', '$.missing');
       {"a":1}
      > SELECT _FUNC_(parse_json('{"a": {"b": 1}}'), '$.a.x');
       {}
      > SELECT _FUNC_(parse_json('42'), '$.a');
       42
      > SELECT _FUNC_(NULL, '$.a');
       NULL
  """,
  since = "4.4.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
case class VariantPick(
    children: Seq[Expression],
    legacyPathBackslashAsLiteral: Boolean =
      SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL))
    extends Expression
    with ExpectsInputTypes {

  def this(children: Seq[Expression]) =
    this(children, SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL))

  override def dataType: DataType = VariantType

  override def nullable: Boolean = children.headOption.forall(_.nullable)

  override def inputTypes: Seq[AbstractDataType] = {
    // First argument is the variant; subsequent arguments are JSONPath strings.
    VariantType +: Seq.fill(math.max(children.length - 1, 0))(
      StringTypeWithCollation(supportsTrimCollation = true))
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.length < 2) {
      throw QueryCompilationErrors.wrongNumArgsError(
        prettyName, Seq("> 1"), children.length)
    }
    super.checkInputDataTypes()
  }

  private def variantChild: Expression = children.head
  private def pathChildren: Seq[Expression] = children.tail

  @transient private lazy val pathArgs: Seq[VariantPathArg] =
    pathChildren.flatMap(VariantPathArg.fromExpression(
      _, prettyName, legacyPathBackslashAsLiteral, allowRoot = true))

  // When every path is constant, the keep-tree is the same for all rows, so build it once here and
  // reuse it rather than rebuilding it per row. `None` means at least one path is dynamic.
  @transient private lazy val foldableTree: Option[VariantBuilder.PickNode] = {
    if (pathArgs.forall(_.isInstanceOf[FoldableVariantPath])) {
      val paths = new java.util.ArrayList[Array[VariantBuilder.PathSegment]](pathArgs.length)
      pathArgs.foreach {
        case parsed: FoldableVariantPath => paths.add(parsed.javaSegments)
        case _ =>
      }
      Some(VariantBuilder.buildPickTree(paths))
    } else {
      None
    }
  }

  // Collect the java path segments of all non-NULL paths.
  private def collectPaths(
      input: InternalRow): java.util.List[Array[VariantBuilder.PathSegment]] = {
    val paths = new java.util.ArrayList[Array[VariantBuilder.PathSegment]](pathArgs.length)
    var i = 0
    while (i < pathArgs.length) {
      pathArgs(i) match {
        case parsed: FoldableVariantPath =>
          paths.add(parsed.javaSegments)
        case DynamicVariantPath(expr) =>
          val pathVal = expr.eval(input).asInstanceOf[UTF8String]
          if (pathVal != null) {
            paths.add(VariantExpressionEvalUtils.parsePickPath(
              pathVal, legacyPathBackslashAsLiteral))
          }
      }
      i += 1
    }
    paths
  }

  override def eval(input: InternalRow): Any = {
    // Force constant-path parsing before the NULL short-circuit so a malformed constant path fails
    // identically in interpreted and codegen modes, even when the input variant is NULL (codegen
    // parses constant paths at code-generation time).
    val tree = foldableTree
    val inputVariant = variantChild.eval(input).asInstanceOf[VariantVal]
    if (inputVariant == null) return null
    tree match {
      case Some(t) => VariantExpressionEvalUtils.pickAtPaths(inputVariant, t)
      case None => VariantExpressionEvalUtils.pickAtPaths(inputVariant, collectPaths(input))
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val cls = VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
    val variantValType = CodeGenerator.javaType(VariantType)
    val childCode = variantChild.genCode(ctx)

    val project = foldableTree match {
      case Some(tree) =>
        // Constant paths: use the keep-tree built once and shipped as a reference.
        val treeArg = ctx.addReferenceObj("vpTree", tree, classOf[VariantBuilder.PickNode].getName)
        s"${ev.value} = $cls.pickAtPaths(${childCode.value}, $treeArg);"
      case None =>
        // At least one dynamic path: gather the paths per row, then project.
        val paths = ctx.freshName("vpPaths")
        val addPaths = pathArgs.map {
          case parsed: FoldableVariantPath =>
            val parsedArg = ctx.addReferenceObj("vpParsed", parsed)
            s"$paths.add($parsedArg.javaSegments());"
          case DynamicVariantPath(expr) =>
            val pCode = expr.genCode(ctx)
            s"""
               |${pCode.code}
               |if (!${pCode.isNull}) {
               |  $paths.add($cls.parsePickPath(${pCode.value}, $legacyPathBackslashAsLiteral));
               |}
             """.stripMargin
        }.mkString("\n")
        s"""
           |java.util.ArrayList $paths = new java.util.ArrayList();
           |$addPaths
           |${ev.value} = $cls.pickAtPaths(${childCode.value}, $paths);
         """.stripMargin
    }

    val code = code"""
      ${childCode.code}
      boolean ${ev.isNull} = ${childCode.isNull};
      $variantValType ${ev.value} = ${CodeGenerator.defaultValue(VariantType)};
      if (!${ev.isNull}) {
        $project
      }
    """
    ev.copy(code = code)
  }

  override def prettyName: String = "variant_pick"

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): VariantPick = copy(children = newChildren)
}

case class VariantInsert(
    input: Expression,
    path: Expression,
    value: Expression,
    failOnError: Boolean = true,
    legacyPathBackslashAsLiteral: Boolean =
      SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL))
    extends TernaryExpression
    with ExpectsInputTypes {

  override def first: Expression = input
  override def second: Expression = path
  override def third: Expression = value

  override def nullIntolerant: Boolean = true
  override def nullable: Boolean = !failOnError || children.exists(_.nullable)

  override def dataType: DataType = VariantType
  override def inputTypes: Seq[AbstractDataType] =
    Seq(VariantType, StringTypeWithCollation(supportsTrimCollation = true), AnyDataType)

  override def checkInputDataTypes(): TypeCheckResult = {
    val result = super.checkInputDataTypes()
    if (result.isFailure) {
      result
    } else {
      VariantManipulationExpressionUtils.checkValueType(value.dataType)
    }
  }

  @transient private lazy val foldablePath: Option[FoldableVariantPath] =
    VariantManipulationExpressionUtils.foldablePath(path, prettyName, legacyPathBackslashAsLiteral)

  override def eval(input: InternalRow): Any = {
    val _ = foldablePath
    super.eval(input)
  }

  override protected def nullSafeEval(v: Any, p: Any, valValue: Any): Any = {
    val inputVariant = v.asInstanceOf[VariantVal]
    foldablePath match {
      case Some(parsed) =>
        VariantExpressionEvalUtils.insertAtPath(
          inputVariant, parsed.javaSegments, parsed.pathStr, valValue, value.dataType, prettyName,
          failOnError, legacyPathBackslashAsLiteral)
      case None =>
        VariantExpressionEvalUtils.insertAtPath(
          inputVariant, p.asInstanceOf[UTF8String], valValue, value.dataType, prettyName,
          failOnError, legacyPathBackslashAsLiteral)
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val cls = VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
    val fromArg = ctx.addReferenceObj("from", value.dataType)
    def call(vVal: String, pVal: String, valVal: String): String = foldablePath match {
      case Some(parsed) =>
        val parsedArg = ctx.addReferenceObj("insertPath", parsed)
        s"""$cls.insertAtPath(
           |  $vVal, $parsedArg.javaSegments(), $parsedArg.pathStr(), $valVal, $fromArg,
           |  "$prettyName", $failOnError, $legacyPathBackslashAsLiteral)""".stripMargin
      case None =>
        s"""$cls.insertAtPath(
           |  $vVal, $pVal, $valVal, $fromArg, "$prettyName", $failOnError,
           |  $legacyPathBackslashAsLiteral)""".stripMargin
    }
    nullSafeCodeGen(ctx, ev, (vVal, pVal, valVal) =>
      VariantManipulationExpressionUtils.assignVariantResult(
        ev, call(vVal, pVal, valVal), nullable))
  }

  override def prettyName: String = if (failOnError) "variant_insert" else "try_variant_insert"

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): VariantInsert =
    copy(input = newFirst, path = newSecond, value = newThird)
}

abstract class VariantInsertExpressionBuilderBase(failOnError: Boolean) extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 3) {
      VariantInsert(expressions(0), expressions(1), expressions(2), failOnError)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(3), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path, val) - Inserts a value into a variant at the given JSONPath " +
    "location. An object path adds a new field (error if it already exists); an array path " +
    "inserts at the index, shifting later elements right. Missing intermediate keys are created. " +
    "Throws an error if a path segment hits a value of an incompatible type. Returns NULL if any " +
    "argument is NULL.",
  arguments = """
    Arguments:
      * v - A variant value to mutate.
      * path - A string expression evaluating to a JSONPath identifying the insertion target. A
          valid path should start with `$` and is followed by one or more segments like `[123]`,
          `.name`, `['name']`, or `["name"]`. The root path `$` is not allowed.
      * val - Any expression castable to variant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.b', 2);
       {"a":1,"b":2}
      > SELECT _FUNC_(parse_json('{}'), '$.a.b', 1);
       {"a":{"b":1}}
      > SELECT _FUNC_(parse_json('["a","b","c"]'), '$[1]', 'z');
       ["a","z","b","c"]
      > SELECT _FUNC_(parse_json('["a","b"]'), '$[5]', 'z');
       ["a","b",null,null,null,"z"]
      > SELECT _FUNC_(parse_json('{}'), '$.a', parse_json('{"x":1}'));
       {"a":{"x":1}}
      > SELECT _FUNC_(parse_json('{}'), '$.a', parse_json('null'));
       {"a":null}
      > SELECT _FUNC_(parse_json('{}'), '$.a', null);
       NULL
  """,
  since = "4.3.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object VariantInsertExpressionBuilder extends VariantInsertExpressionBuilderBase(true)

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path, val) - Inserts a value into a variant at the given JSONPath " +
    "location. An object path adds a new field; an array path inserts at the index, shifting " +
    "later elements right. Missing intermediate keys are created. Returns NULL if the field " +
    "already exists or a path segment hits a value of an incompatible type, or if any argument is " +
    "NULL.",
  arguments = """
    Arguments:
      * v - A variant value to mutate.
      * path - A string expression evaluating to a JSONPath identifying the insertion target. A
          valid path should start with `$` and is followed by one or more segments like `[123]`,
          `.name`, `['name']`, or `["name"]`. The root path `$` is not allowed.
      * val - Any expression castable to variant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.b', 2);
       {"a":1,"b":2}
      > SELECT _FUNC_(parse_json('{}'), '$.a.b', 1);
       {"a":{"b":1}}
      > SELECT _FUNC_(parse_json('["a","b","c"]'), '$[1]', 'z');
       ["a","z","b","c"]
      > SELECT _FUNC_(parse_json('["a","b"]'), '$[5]', 'z');
       ["a","b",null,null,null,"z"]
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', 2);
       NULL
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a.b', 2);
       NULL
      > SELECT _FUNC_(parse_json('{}'), '$.a', null);
       NULL
  """,
  since = "4.3.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object TryVariantInsertExpressionBuilder extends VariantInsertExpressionBuilderBase(false)

case class VariantSet(
    input: Expression,
    path: Expression,
    value: Expression,
    createIfMissing: Expression,
    failOnError: Boolean = true,
    legacyPathBackslashAsLiteral: Boolean =
      SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL))
    extends QuaternaryExpression
    with ExpectsInputTypes
    with QueryErrorsBase {

  override def first: Expression = input
  override def second: Expression = path
  override def third: Expression = value
  override def fourth: Expression = createIfMissing

  override def nullIntolerant: Boolean = true
  override def nullable: Boolean = !failOnError || children.exists(_.nullable)

  override def dataType: DataType = VariantType
  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      VariantType,
      StringTypeWithCollation(supportsTrimCollation = true),
      AnyDataType,
      BooleanType)

  override def checkInputDataTypes(): TypeCheckResult = {
    val result = super.checkInputDataTypes()
    if (result.isFailure) {
      result
    } else if (!createIfMissing.foldable) {
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("create_if_missing"),
          "inputType" -> toSQLType(createIfMissing.dataType),
          "inputExpr" -> toSQLExpr(createIfMissing)))
    } else {
      VariantManipulationExpressionUtils.checkValueType(value.dataType)
    }
  }

  @transient private lazy val foldablePath: Option[FoldableVariantPath] =
    VariantManipulationExpressionUtils.foldablePath(path, prettyName, legacyPathBackslashAsLiteral)

  override def eval(input: InternalRow): Any = {
    val _ = foldablePath
    super.eval(input)
  }

  override protected def nullSafeEval(v: Any, p: Any, valValue: Any, create: Any): Any = {
    val inputVariant = v.asInstanceOf[VariantVal]
    val createIfMissingValue = create.asInstanceOf[Boolean]
    foldablePath match {
      case Some(parsed) =>
        VariantExpressionEvalUtils.setAtPath(
          inputVariant, parsed.javaSegments, parsed.pathStr, valValue, value.dataType,
          createIfMissingValue, prettyName, failOnError, legacyPathBackslashAsLiteral)
      case None =>
        VariantExpressionEvalUtils.setAtPath(
          inputVariant, p.asInstanceOf[UTF8String], valValue, value.dataType,
          createIfMissingValue, prettyName, failOnError, legacyPathBackslashAsLiteral)
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val cls = VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
    val fromArg = ctx.addReferenceObj("from", value.dataType)
    def call(vVal: String, pVal: String, valVal: String, createVal: String): String =
      foldablePath match {
        case Some(parsed) =>
          val parsedArg = ctx.addReferenceObj("setPath", parsed)
          s"""$cls.setAtPath(
             |  $vVal, $parsedArg.javaSegments(), $parsedArg.pathStr(), $valVal, $fromArg,
             |  $createVal, "$prettyName", $failOnError,
             |  $legacyPathBackslashAsLiteral)""".stripMargin
        case None =>
          s"""$cls.setAtPath(
             |  $vVal, $pVal, $valVal, $fromArg, $createVal, "$prettyName", $failOnError,
             |  $legacyPathBackslashAsLiteral)"""
            .stripMargin
    }
    nullSafeCodeGen(ctx, ev, (vVal, pVal, valVal, createVal) =>
      VariantManipulationExpressionUtils.assignVariantResult(
        ev, call(vVal, pVal, valVal, createVal), nullable))
  }

  override def prettyName: String = if (failOnError) "variant_set" else "try_variant_set"

  override protected def withNewChildrenInternal(
      newFirst: Expression,
      newSecond: Expression,
      newThird: Expression,
      newFourth: Expression): VariantSet =
    copy(input = newFirst, path = newSecond, value = newThird, createIfMissing = newFourth)
}

abstract class VariantSetExpressionBuilderBase(failOnError: Boolean) extends ExpressionBuilder {
  override def functionSignature: Option[FunctionSignature] = {
    val vArg = InputParameter("v")
    val pathArg = InputParameter("path")
    val valArg = InputParameter("val")
    val createIfMissingArg =
      InputParameter("create_if_missing", Some(Literal.create(true, BooleanType)))
    Some(FunctionSignature(Seq(vArg, pathArg, valArg, createIfMissingArg)))
  }

  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    assert(expressions.size == 4)
    VariantSet(expressions(0), expressions(1), expressions(2), expressions(3), failOnError)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path, val[, create_if_missing]) - Sets or upserts a value in a variant at " +
    "the given JSONPath location. An existing object field or array element at the target is " +
    "replaced. A missing field, array index, or intermediate path is created, unless " +
    "`create_if_missing` is false, in which case the variant is left unchanged. Throws an error " +
    "if a path segment hits a value of an incompatible type. Returns NULL if any argument is " +
    "NULL.",
  arguments = """
    Arguments:
      * v - A variant value to mutate.
      * path - A string expression evaluating to a JSONPath identifying the set target. A valid
          path should start with `$` and is followed by one or more segments like `[123]`,
          `.name`, `['name']`, or `["name"]`. The root path `$` is not allowed.
      * val - Any expression castable to variant.
      * create_if_missing - An optional boolean (default true). Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', 2);
       {"a":2}
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.b', 3);
       {"a":1,"b":3}
      > SELECT _FUNC_(parse_json('{"a": {"b": 1}}'), '$.a.c.d', 2);
       {"a":{"b":1,"c":{"d":2}}}
      > SELECT _FUNC_(parse_json('["a","b","c"]'), '$[1]', 'z');
       ["a","z","c"]
      > SELECT _FUNC_(parse_json('["a","b","c"]'), '$[5]', 'z');
       ["a","b","c",null,null,"z"]
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.b', 2, false);
       {"a":1}
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', parse_json('null'));
       {"a":null}
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', null);
       NULL
  """,
  since = "4.3.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object VariantSetExpressionBuilder extends VariantSetExpressionBuilderBase(true)

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path, val[, create_if_missing]) - Sets or upserts a value in a variant at " +
    "the given JSONPath location. An existing object field or array element at the target is " +
    "replaced. A missing field, array index, or intermediate path is created, unless " +
    "`create_if_missing` is false, in which case the variant is left unchanged. Returns NULL if " +
    "a path segment hits a value of an incompatible type, or if any argument is NULL.",
  arguments = """
    Arguments:
      * v - A variant value to mutate.
      * path - A string expression evaluating to a JSONPath identifying the set target. A valid
          path should start with `$` and is followed by one or more segments like `[123]`,
          `.name`, `['name']`, or `["name"]`. The root path `$` is not allowed.
      * val - Any expression castable to variant.
      * create_if_missing - An optional boolean (default true). Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', 2);
       {"a":2}
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.b', 3);
       {"a":1,"b":3}
      > SELECT _FUNC_(parse_json('{"a": {"b": 1}}'), '$.a.c.d', 2);
       {"a":{"b":1,"c":{"d":2}}}
      > SELECT _FUNC_(parse_json('["a","b","c"]'), '$[1]', 'z');
       ["a","z","c"]
      > SELECT _FUNC_(parse_json('["a","b","c"]'), '$[5]', 'z');
       ["a","b","c",null,null,"z"]
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.b', 2, false);
       {"a":1}
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a.b', 2);
       NULL
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', null);
       NULL
  """,
  since = "4.3.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object TryVariantSetExpressionBuilder extends VariantSetExpressionBuilderBase(false)

case class VariantArrayAppend(
    input: Expression,
    path: Expression,
    value: Expression,
    failOnError: Boolean = true,
    legacyPathBackslashAsLiteral: Boolean =
      SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL))
    extends TernaryExpression
    with ExpectsInputTypes {

  override def first: Expression = input
  override def second: Expression = path
  override def third: Expression = value

  override def nullIntolerant: Boolean = true
  override def nullable: Boolean = !failOnError || children.exists(_.nullable)

  override def dataType: DataType = VariantType
  override def inputTypes: Seq[AbstractDataType] =
    Seq(VariantType, StringTypeWithCollation(supportsTrimCollation = true), AnyDataType)

  override def checkInputDataTypes(): TypeCheckResult = {
    val result = super.checkInputDataTypes()
    if (result.isFailure) {
      result
    } else {
      VariantManipulationExpressionUtils.checkValueType(value.dataType)
    }
  }

  @transient private lazy val foldablePath: Option[FoldableVariantPath] =
    VariantManipulationExpressionUtils.foldablePath(
      path, prettyName, legacyPathBackslashAsLiteral, allowRoot = true)

  override def eval(input: InternalRow): Any = {
    val _ = foldablePath
    super.eval(input)
  }

  override protected def nullSafeEval(v: Any, p: Any, valValue: Any): Any = {
    val inputVariant = v.asInstanceOf[VariantVal]
    foldablePath match {
      case Some(parsed) =>
        VariantExpressionEvalUtils.arrayAppendAtPath(
          inputVariant, parsed.javaSegments, parsed.pathStr, valValue, value.dataType, prettyName,
          failOnError, legacyPathBackslashAsLiteral)
      case None =>
        VariantExpressionEvalUtils.arrayAppendAtPath(
          inputVariant, p.asInstanceOf[UTF8String], valValue, value.dataType, prettyName,
          failOnError, legacyPathBackslashAsLiteral)
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val cls = VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
    val fromArg = ctx.addReferenceObj("from", value.dataType)
    def call(vVal: String, pVal: String, valVal: String): String = foldablePath match {
      case Some(parsed) =>
        val parsedArg = ctx.addReferenceObj("appendPath", parsed)
        s"""$cls.arrayAppendAtPath(
           |  $vVal, $parsedArg.javaSegments(), $parsedArg.pathStr(), $valVal, $fromArg,
           |  "$prettyName", $failOnError, $legacyPathBackslashAsLiteral)""".stripMargin
      case None =>
        s"""$cls.arrayAppendAtPath(
           |  $vVal, $pVal, $valVal, $fromArg, "$prettyName", $failOnError,
           |  $legacyPathBackslashAsLiteral)""".stripMargin
    }
    nullSafeCodeGen(ctx, ev, (vVal, pVal, valVal) =>
      VariantManipulationExpressionUtils.assignVariantResult(
        ev, call(vVal, pVal, valVal), nullable))
  }

  override def prettyName: String =
    if (failOnError) "variant_array_append" else "try_variant_array_append"

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): VariantArrayAppend =
    copy(input = newFirst, path = newSecond, value = newThird)
}

abstract class VariantArrayAppendExpressionBuilderBase(failOnError: Boolean)
    extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 3) {
      VariantArrayAppend(expressions(0), expressions(1), expressions(2), failOnError)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(3), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path, val) - Appends a value to the array in a variant at the given JSONPath " +
    "location. Returns the variant unchanged if a path key or index is absent. Throws an error " +
    "if a path segment hits a value of an incompatible type or the target is not an array. " +
    "Returns NULL if any argument is NULL.",
  arguments = """
    Arguments:
      * v - A variant value to mutate.
      * path - A string expression evaluating to a JSONPath identifying the target array. A valid
          path should start with `$` and is followed by zero or more segments like `[123]`, `.name`,
          `['name']`, or `["name"]`.
      * val - Any expression castable to variant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('[1, 2, 3]'), '$', 4);
       [1,2,3,4]
      > SELECT _FUNC_(parse_json('{"a": [1, 2]}'), '$.a', 3);
       {"a":[1,2,3]}
      > SELECT _FUNC_(parse_json('[1]'), '$', parse_json('[2, 3]'));
       [1,[2,3]]
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.missing', 2);
       {"a":1}
      > SELECT _FUNC_(parse_json('[1, 2]'), '$', parse_json('null'));
       [1,2,null]
      > SELECT _FUNC_(parse_json('[1, 2]'), '$', null);
       NULL
  """,
  since = "4.3.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object VariantArrayAppendExpressionBuilder extends VariantArrayAppendExpressionBuilderBase(true)

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v, path, val) - Appends a value to the array in a variant at the given JSONPath " +
    "location. Returns the variant unchanged if a path key or index is absent. Returns NULL if a " +
    "path segment hits a value of an incompatible type, the target is not an array, or if any " +
    "argument is NULL.",
  arguments = """
    Arguments:
      * v - A variant value to mutate.
      * path - A string expression evaluating to a JSONPath identifying the target array. A valid
          path should start with `$` and is followed by zero or more segments like `[123]`, `.name`,
          `['name']`, or `["name"]`.
      * val - Any expression castable to variant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('[1, 2, 3]'), '$', 4);
       [1,2,3,4]
      > SELECT _FUNC_(parse_json('{"a": [1, 2]}'), '$.a', 3);
       {"a":[1,2,3]}
      > SELECT _FUNC_(parse_json('[1]'), '$', parse_json('[2, 3]'));
       [1,[2,3]]
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.missing', 2);
       {"a":1}
      > SELECT _FUNC_(parse_json('{"a": 1}'), '$.a', 2);
       NULL
      > SELECT _FUNC_(parse_json('[1, 2]'), '$', null);
       NULL
  """,
  since = "4.3.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object TryVariantArrayAppendExpressionBuilder
extends VariantArrayAppendExpressionBuilderBase(false)

case class VariantStripNulls(child: Expression, includeArrays: Expression)
    extends RuntimeReplaceable
    with ExpectsInputTypes
    with BinaryLike[Expression]
    with QueryErrorsBase {

  override def left: Expression = child
  override def right: Expression = includeArrays

  override def inputTypes: Seq[AbstractDataType] = Seq(VariantType, BooleanType)

  override def checkInputDataTypes(): TypeCheckResult = {
    val result = super.checkInputDataTypes()
    if (result.isFailure) {
      result
    } else if (!includeArrays.foldable) {
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("include_arrays"),
          "inputType" -> toSQLType(includeArrays.dataType),
          "inputExpr" -> toSQLExpr(includeArrays)))
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  override lazy val replacement: Expression = StaticInvoke(
    VariantExpressionEvalUtils.getClass,
    VariantType,
    "stripNulls",
    Seq(child, includeArrays),
    inputTypes,
    returnNullable = false)

  override def prettyName: String = "variant_strip_nulls"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): VariantStripNulls =
    copy(child = newLeft, includeArrays = newRight)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v[, include_arrays]) - Recursively removes object fields and array elements " +
    "whose value is a variant null, unless `include_arrays` is false, in which case null array " +
    "elements are kept. Returns NULL if any argument is NULL.",
  arguments = """
    Arguments:
      * v - The variant value to strip.
      * include_arrays - An optional boolean (default true). Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('{"a": 1, "b": null, "c": 3}'));
       {"a":1,"c":3}
      > SELECT _FUNC_(parse_json('[1, null, 3]'));
       [1,3]
      > SELECT _FUNC_(parse_json('{"a": {"b": null, "c": [1, null]}}'));
       {"a":{"c":[1]}}
      > SELECT _FUNC_(parse_json('{"a": [1, null], "b": null}'), false);
       {"a":[1,null]}
      > SELECT _FUNC_(parse_json('{"a": null}'));
       {}
      > SELECT _FUNC_(parse_json('null'));
       null
      > SELECT _FUNC_(NULL);
       NULL
  """,
  since = "4.3.0",
  group = "variant_funcs"
)
// scalastyle:on line.size.limit
object VariantStripNullsExpressionBuilder extends ExpressionBuilder {
  override def functionSignature: Option[FunctionSignature] = {
    val vArg = InputParameter("v")
    val includeArraysArg =
      InputParameter("include_arrays", Some(Literal.create(true, BooleanType)))
    Some(FunctionSignature(Seq(vArg, includeArraysArg)))
  }

  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    assert(expressions.size == 2)
    VariantStripNulls(expressions(0), expressions(1))
  }
}

case class VariantExplode(child: Expression, recursive: Expression)
  extends BinaryExpression with Generator
  with ExpectsInputTypes
  with QueryErrorsBase {
  override def left: Expression = child
  override def right: Expression = recursive

  override def inputTypes: Seq[AbstractDataType] = Seq(VariantType, BooleanType)

  override def checkInputDataTypes(): TypeCheckResult = {
    val check = super.checkInputDataTypes()
    if (check.isFailure) {
      check
    } else if (!recursive.foldable) {
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("recursive"),
          "inputType" -> toSQLType(recursive.dataType),
          "inputExpr" -> toSQLExpr(recursive)))
    } else if (recursive.eval() == null) {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_NULL",
        messageParameters = Map("exprName" -> "recursive"))
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  private lazy val isRecursive = recursive.foldable && (recursive.eval() match {
    case value: Boolean => value
    case _ => false
  })

  override def prettyName: String = "variant_explode"

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): VariantExplode =
    copy(child = newLeft, recursive = newRight)

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    val inputVariant = child.eval(input).asInstanceOf[VariantVal]
    if (isRecursive) {
      VariantExplode.variantExplodeRecursive(inputVariant, inputVariant == null)
    } else {
      VariantExplode.variantExplode(inputVariant, inputVariant == null)
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val childCode = child.genCode(ctx)
    val cls = classOf[VariantExplode].getName
    val method = if (isRecursive) "variantExplodeRecursive" else "variantExplode"
    val code = code"""
      ${childCode.code}
      scala.collection.IterableOnce<InternalRow> ${ev.value} = $cls.$method(
          ${childCode.value}, ${childCode.isNull});
    """
    ev.copy(code = code, isNull = FalseLiteral)
  }

  override def elementSchema: StructType = {
    val schema = new StructType()
    val schemaWithPath = if (isRecursive) {
      schema.add("path", StringType, nullable = false)
    } else {
      schema
    }
    schemaWithPath
      .add("pos", IntegerType, nullable = false)
      .add("key", StringType, nullable = true)
      .add("value", VariantType, nullable = false)
  }
}

trait VariantExplodeGeneratorBuilderBase extends GeneratorBuilder {
  override def functionSignature: Option[FunctionSignature] = Some(FunctionSignature(Seq(
    InputParameter("input"),
    InputParameter("recursive", Some(Literal.create(false, BooleanType))))))

  override def buildGenerator(funcName: String, expressions: Seq[Expression]): Generator = {
    assert(expressions.size == 2)
    VariantExplode(expressions(0), expressions(1))
  }
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(expr[, recursive]) - It separates a variant object/array into multiple rows containing its fields/elements. Its result schema is `struct<pos int, key string, value variant>`. When `recursive` is true, it also emits all nested descendants and adds a leading `path string` column containing each field/element's JSONPath. `pos` is the position of the field/element in its parent object/array, and `value` is the field/element value. `key` is the field name when exploding a variant object, or is NULL when exploding a variant array. It ignores any input that is not a variant array/object, including SQL NULL, variant null, and any other variant values.",
  examples = """
    Examples:
      > SELECT * from _FUNC_(parse_json('["hello", "world"]'));
       0	NULL	"hello"
       1	NULL	"world"
      > SELECT * from _FUNC_(input => parse_json('{"a": true, "b": 3.14}'));
       0	a	true
       1	b	3.14
      > SELECT * from _FUNC_(parse_json('{"a": [1, 2]}'), true);
       $.a	0	a	[1,2]
       $.a[0]	0	NULL	1
       $.a[1]	1	NULL	2
  """,
  since = "4.0.0",
  group = "variant_funcs")
// scalastyle:on line.size.limit line.contains.tab
object VariantExplodeGeneratorBuilder extends VariantExplodeGeneratorBuilderBase {
  override def isOuter: Boolean = false
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(expr[, recursive]) - It separates a variant object/array into multiple rows containing its fields/elements. Its result schema is `struct<pos int, key string, value variant>`. When `recursive` is true, it also emits all nested descendants and adds a leading `path string` column containing each field/element's JSONPath. `pos` is the position of the field/element in its parent object/array, and `value` is the field/element value. `key` is the field name when exploding a variant object, or is NULL when exploding a variant array. Unlike variant_explode, if the given variant is not a variant array/object, including SQL NULL, variant null, and any other variant values, then a single NULL row is produced.",
  examples = """
    Examples:
      > SELECT * from _FUNC_(parse_json('["hello", "world"]'));
       0	NULL	"hello"
       1	NULL	"world"
      > SELECT * from _FUNC_(input => parse_json('{"a": true, "b": 3.14}'));
       0	a	true
       1	b	3.14
      > SELECT * from _FUNC_(parse_json('{"a": [1, 2]}'), true);
       $.a	0	a	[1,2]
       $.a[0]	0	NULL	1
       $.a[1]	1	NULL	2
  """,
  since = "4.0.0",
  group = "variant_funcs")
// scalastyle:on line.size.limit line.contains.tab
object VariantExplodeOuterGeneratorBuilder extends VariantExplodeGeneratorBuilderBase {
  override def isOuter: Boolean = true
}

object VariantExplode {
  /**
   * The actual implementation of the `VariantExplode` expression. We check `isNull` separately
   * rather than `input == null` because the documentation of `ExprCode` says that the value is not
   * valid if `isNull` is set to `true`.
   */
  def variantExplode(input: VariantVal, isNull: Boolean): scala.collection.Seq[InternalRow] = {
    if (isNull) {
      return Nil
    }
    val v = new Variant(input.getValue, input.getMetadata)
    v.getType match {
      case Type.OBJECT =>
        val size = v.objectSize()
        val result = new Array[InternalRow](size)
        for (i <- 0 until size) {
          val field = v.getFieldAtIndex(i)
          result(i) = InternalRow(i, UTF8String.fromString(field.key),
            new VariantVal(field.value.getValue, field.value.getMetadata))
        }
        result
      case Type.ARRAY =>
        val size = v.arraySize()
        val result = new Array[InternalRow](size)
        for (i <- 0 until size) {
          val elem = v.getElementAtIndex(i)
          result(i) = InternalRow(i, null, new VariantVal(elem.getValue, elem.getMetadata))
        }
        result
      case _ => Nil
    }
  }

  private case class ExplodeEntry(path: String, pos: Int, key: UTF8String, value: Variant)

  def variantExplodeRecursive(
      input: VariantVal,
      isNull: Boolean): Iterator[InternalRow] = {
    if (isNull) {
      return Iterator.empty
    }

    val stack = new ArrayDeque[ExplodeEntry]()
    pushChildren(new Variant(input.getValue, input.getMetadata), "$", stack)
    new Iterator[InternalRow] {
      override def hasNext: Boolean = !stack.isEmpty

      override def next(): InternalRow = {
        val entry = stack.pop()
        pushChildren(entry.value, entry.path, stack)
        InternalRow(
          UTF8String.fromString(entry.path),
          entry.pos,
          entry.key,
          new VariantVal(entry.value.getValue, entry.value.getMetadata))
      }
    }
  }

  private def pushChildren(
      v: Variant,
      parentPath: String,
      stack: ArrayDeque[ExplodeEntry]): Unit = {
    v.getType match {
      case Type.OBJECT =>
        for (i <- v.objectSize() - 1 to 0 by -1) {
          val field = v.getFieldAtIndex(i)
          stack.push(ExplodeEntry(
            appendObjectPath(parentPath, field.key),
            i,
            UTF8String.fromString(field.key),
            field.value))
        }
      case Type.ARRAY =>
        for (i <- v.arraySize() - 1 to 0 by -1) {
          stack.push(ExplodeEntry(
            s"$parentPath[$i]",
            i,
            null,
            v.getElementAtIndex(i)))
        }
      case _ =>
    }
  }

  // Use dot notation for dot-safe keys and single-quoted bracket notation for other keys.
  // Emitted paths target the default escaped-path parser, regardless of the legacy parser setting.
  private def appendObjectPath(parentPath: String, key: String): String = {
    if (isDotSafeKey(key)) {
      s"$parentPath.$key"
    } else {
      s"$parentPath${VariantPathParser.quoteKey(key, '\'')}"
    }
  }

  // Dot-safe keys are non-empty and identifier-like: an ASCII letter, `_`, or non-ASCII character
  // first, then those or ASCII digits. All other keys use bracket notation.
  private def isDotSafeKey(key: String): Boolean = {
    def isStart(c: Char): Boolean =
      (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c >= 0x80
    def isPart(c: Char): Boolean = isStart(c) || (c >= '0' && c <= '9')
    key.nonEmpty && isStart(key.charAt(0)) &&
      (1 until key.length).forall(i => isPart(key.charAt(i)))
  }
}

@ExpressionDescription(
  usage = "_FUNC_(v) - Returns schema in the SQL format of a variant.",
  arguments = """
    Arguments:
      * v - A variant value whose schema is returned.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('null'));
       VOID
      > SELECT _FUNC_(parse_json('[{"b":true,"a":0}]'));
       ARRAY<OBJECT<a: BIGINT, b: BOOLEAN>>
  """,
  since = "4.0.0",
  group = "variant_funcs"
)
case class SchemaOfVariant(child: Expression)
  extends UnaryExpression
    with RuntimeReplaceable
    with DefaultStringProducingExpression
    with ExpectsInputTypes {
  override lazy val replacement: Expression = StaticInvoke(
    SchemaOfVariant.getClass,
    dataType,
    "schemaOfVariant",
    Seq(child),
    inputTypes,
    returnNullable = false)

  override def inputTypes: Seq[AbstractDataType] = Seq(VariantType)

  override def prettyName: String = "schema_of_variant"

  override protected def withNewChildInternal(newChild: Expression): SchemaOfVariant =
    copy(child = newChild)
}

object SchemaOfVariant {
  /** The actual implementation of the `SchemaOfVariant` expression. */
  def schemaOfVariant(input: VariantVal): UTF8String = {
    val v = new Variant(input.getValue, input.getMetadata)
    UTF8String.fromString(printSchema(schemaOf(v)))
  }

  /**
   * Similar to `dataType.sql`. The only difference is that `StructType` is shown as
   * `OBJECT<...>` rather than `STRUCT<...>`.
   * SchemaOfVariant expressions use the Struct DataType to denote the Object type in the variant
   * spec. However, the Object type is not equivalent to the struct type as an Object represents an
   * unordered bag of key-value pairs while the Struct type is ordered.
   */
  def printSchema(dataType: DataType): String = dataType match {
    case StructType(fields) =>
      def printField(f: StructField): String =
        s"${QuotingUtils.quoteIfNeeded(f.name)}: ${printSchema(f.dataType)}"

      s"OBJECT<${fields.map(printField).mkString(", ")}>"
    case ArrayType(elementType, _) => s"ARRAY<${printSchema(elementType)}>"
    case _ => dataType.sql
  }

  /**
   * Return the schema of a variant. Struct fields are guaranteed to be sorted alphabetically.
   */
  def schemaOf(v: Variant): DataType = v.getType match {
    case Type.OBJECT =>
      val size = v.objectSize()
      val fields = new Array[StructField](size)
      for (i <- 0 until size) {
        val field = v.getFieldAtIndex(i)
        fields(i) = StructField(field.key, schemaOf(field.value))
      }
      var utf8Sorted = true
      var utf16Sorted = true
      var previousKey = if (size > 0) fields(0).name else null
      var previousKeyBytes = if (size > 0) VariantUtil.encodeKey(previousKey) else null
      for (i <- 1 until size) {
        val currentKey = fields(i).name
        val currentKeyBytes = VariantUtil.encodeKey(currentKey)
        utf8Sorted &&= VariantUtil.compareKeys(previousKeyBytes, currentKeyBytes) < 0
        utf16Sorted &&= previousKey.compareTo(currentKey) < 0
        previousKey = currentKey
        previousKeyBytes = currentKeyBytes
      }
      if (!utf8Sorted && !utf16Sorted) {
        throw new SparkRuntimeException("MALFORMED_VARIANT", Map.empty)
      }
      // `mergeSchema` expects StructType fields in Java String order. Older Spark values already
      // use that order, while spec-compliant values need to be reordered after validation.
      java.util.Arrays.sort(fields, JsonInferSchema.structFieldComparator)
      StructType(fields)
    case Type.ARRAY =>
      var elementType: DataType = NullType
      for (i <- 0 until v.arraySize()) {
        elementType = mergeSchema(elementType, schemaOf(v.getElementAtIndex(i)))
      }
      ArrayType(elementType)
    case Type.NULL => NullType
    case Type.BOOLEAN => BooleanType
    case Type.LONG => LongType
    case Type.STRING => StringType
    case Type.DOUBLE => DoubleType
    case Type.DECIMAL =>
      val d = Decimal(v.getDecimal)
      DecimalType(d.precision, d.scale)
    case Type.DATE => DateType
    case Type.TIMESTAMP => TimestampType
    case Type.TIMESTAMP_NTZ => TimestampNTZType
    case Type.FLOAT => FloatType
    case Type.BINARY => BinaryType
    case Type.UUID => UuidType
  }

  /**
   * Returns the tightest common type for two given data types. Input struct fields are assumed to
   * be sorted alphabetically.
   */
  def mergeSchema(t1: DataType, t2: DataType): DataType =
    JsonInferSchema.compatibleType(t1, t2, VariantType)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(v) - Returns the merged schema in the SQL format of a variant column.",
  arguments = """
    Arguments:
      * v - A variant column whose per-row schemas are merged into a single schema.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json(j)) FROM VALUES ('1'), ('2'), ('3') AS tab(j);
       BIGINT
      > SELECT _FUNC_(parse_json(j)) FROM VALUES ('{"a": 1}'), ('{"b": true}'), ('{"c": 1.23}') AS tab(j);
       OBJECT<a: BIGINT, b: BOOLEAN, c: DECIMAL(3,2)>
  """,
  since = "4.0.0",
  group = "variant_funcs")
// scalastyle:on line.size.limit
case class SchemaOfVariantAgg(
    child: Expression,
    override val mutableAggBufferOffset: Int,
    override val inputAggBufferOffset: Int)
    extends TypedImperativeAggregate[DataType]
    with ExpectsInputTypes
    with QueryErrorsBase
    with DefaultStringProducingExpression
    with UnaryLike[Expression] {
  def this(child: Expression) = this(child, 0, 0)

  override def inputTypes: Seq[AbstractDataType] = Seq(VariantType)

  override def nullable: Boolean = false

  override def defaultResult: Option[Literal] =
    Option(Literal.create(eval(createAggregationBuffer()), dataType))

  override def createAggregationBuffer(): DataType = NullType

  override def update(buffer: DataType, input: InternalRow): DataType = {
    val inputVariant = child.eval(input).asInstanceOf[VariantVal]
    if (inputVariant != null) {
      val v = new Variant(inputVariant.getValue, inputVariant.getMetadata)
      SchemaOfVariant.mergeSchema(buffer, SchemaOfVariant.schemaOf(v))
    } else {
      buffer
    }
  }

  override def merge(buffer: DataType, input: DataType): DataType =
    SchemaOfVariant.mergeSchema(buffer, input)

  override def eval(buffer: DataType): Any =
    UTF8String.fromString(SchemaOfVariant.printSchema(buffer))

  override def serialize(buffer: DataType): Array[Byte] = buffer.json.getBytes("UTF-8")

  override def deserialize(storageFormat: Array[Byte]): DataType =
    DataType.fromJson(new String(storageFormat, "UTF-8"))

  override def prettyName: String = "schema_of_variant_agg"

  override def withNewMutableAggBufferOffset(
      newMutableAggBufferOffset: Int): ImperativeAggregate =
    copy(mutableAggBufferOffset = newMutableAggBufferOffset)

  override def withNewInputAggBufferOffset(newInputAggBufferOffset: Int): ImperativeAggregate =
    copy(inputAggBufferOffset = newInputAggBufferOffset)

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(v) - Returns true if the variant is valid, false if it is malformed, " +
    "NULL if `v` is NULL.",
  arguments = """
    Arguments:
      * v - A variant value to validate.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(parse_json('null'));
       true
      > SELECT _FUNC_(parse_json('[{"b":true,"a":0}]'));
       true
  """,
  since = "4.2.0",
  group = "variant_funcs"
)
case class IsValidVariant(child: Expression) extends UnaryExpression
  with Predicate with ExpectsInputTypes with RuntimeReplaceable {

  override lazy val replacement: Expression = StaticInvoke(
    VariantExpressionEvalUtils.getClass,
    BooleanType,
    "isValidVariant",
    Seq(child),
    inputTypes,
    returnNullable = false)

  override def inputTypes: Seq[AbstractDataType] = Seq(VariantType)

  override def prettyName: String = "is_valid_variant"

  override protected def withNewChildInternal(newChild: Expression): IsValidVariant =
    copy(child = newChild)
}

/**
 * Internal expression. It returns the canonical encoding of a variant, so that values which are
 * equal under the variant equality rules have identical bytes. It is not registered as a SQL
 * function; it is meant to be inserted before operators that compare variants bytewise, such as
 * GROUP BY and DISTINCT. Already canonical inputs are returned unchanged. The rebuild can exceed
 * the variant size limit for an input that itself fits, for example when container offsets share
 * one payload, and then fails with `VARIANT_CONSTRUCTOR_SIZE_LIMIT`.
 */
case class CanonicalizeVariant(child: Expression)
    extends UnaryExpression with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[AbstractDataType] = Seq(VariantType)

  override def dataType: DataType = VariantType

  override def prettyName: String = "canonicalize_variant"

  override protected def nullSafeEval(input: Any): Any =
    VariantExpressionEvalUtils.canonicalizeVariant(input.asInstanceOf[VariantVal])

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val helperClass = VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
    defineCodeGen(ctx, ev, input => s"$helperClass.canonicalizeVariant($input)")
  }

  override protected def withNewChildInternal(newChild: Expression): CanonicalizeVariant =
    copy(child = newChild)
}

/**
 * Internal expression. It surfaces a deferred cast error produced by `PushVariantIntoScan` for a
 * strict variant cast. Semantically equivalent to
 *
 *   if(castError IS NOT NULL, raise_error('INVALID_VARIANT_CAST', ...), value)
 *
 * but kept as a single named expression so downstream consumers can easily recognize it.
 */
case class UnwrapVariantCastError(castError: Expression, value: Expression)
    extends BinaryExpression
    with ExpectsInputTypes
    with QueryErrorsBase {
  override def left: Expression = castError
  override def right: Expression = value

  override def inputTypes: Seq[AbstractDataType] = Seq(StringType, AnyDataType)

  override def dataType: DataType = value.dataType

  override def nullable: Boolean = true

  override def eval(input: InternalRow): Any = {
    val err = castError.eval(input)
    if (err != null) {
      throw QueryExecutionErrors.invalidVariantCast(err.asInstanceOf[UTF8String].toString, dataType)
    }
    value.eval(input)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val dataTypeRef = ctx.addReferenceObj("dataType", dataType, classOf[DataType].getName)
    val cls = UnwrapVariantCastError.getClass.getName.stripSuffix("$")
    val errEval = castError.genCode(ctx)
    val valEval = value.genCode(ctx)
    val javaType = CodeGenerator.javaType(dataType)
    val code = code"""
      ${errEval.code}
      if (!${errEval.isNull}) {
        $cls.throwInvalidVariantCast(${errEval.value}, $dataTypeRef);
      }
      ${valEval.code}
      boolean ${ev.isNull} = ${valEval.isNull};
      $javaType ${ev.value} = ${valEval.value};
    """
    ev.copy(code = code)
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): UnwrapVariantCastError =
    copy(castError = newLeft, value = newRight)
}

object UnwrapVariantCastError {
  // Indirection so codegen can throw via a method call; a literal `throw` of a `Throwable`-typed
  // expression trips Java's checked-exception check.
  def throwInvalidVariantCast(error: UTF8String, dataType: DataType): Unit = {
    throw QueryExecutionErrors.invalidVariantCast(error.toString, dataType)
  }
}
