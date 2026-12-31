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
package org.apache.spark.sql.catalyst.parser

import java.util.Locale

import scala.jdk.CollectionConverters._

import org.antlr.v4.runtime.{ParserRuleContext, Token}
import org.antlr.v4.runtime.tree.ParseTree

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.parser.SqlBaseParser._
import org.apache.spark.sql.catalyst.util.{CollationFactory, StoredSqlText}
import org.apache.spark.sql.catalyst.util.SparkParserUtils.{command, string, withOrigin}
import org.apache.spark.sql.connector.catalog.IdentityColumnSpec
import org.apache.spark.sql.errors.{DataTypeErrors, DataTypeErrorsBase, QueryParsingErrors}
import org.apache.spark.sql.internal.SqlApiConf
import org.apache.spark.sql.types.{ArrayType, BinaryType, BooleanType, ByteType, CalendarIntervalType, CharType, DataType, DateType, DayTimeIntervalType, DecimalType, DoubleType, FileType, FloatType, GeographyType, GeometryType, IntegerType, LongType, MapType, MetadataBuilder, NullType, ShortType, SqlObjectType, StringType, StructField, StructType, TimestampLTZNanosType, TimestampNTZNanosType, TimestampNTZType, TimestampType, TimeType, UuidType, VarcharType, VariantType, VectorDataType, YearMonthIntervalType}

/**
 * AST builder for parsing data type definitions and table schemas.
 *
 * This is a client-side parser designed specifically for parsing data type strings (e.g., "INT",
 * "STRUCT<name:STRING, age:INT>") and table schemas. It assumes that the input does not contain
 * parameter markers (`:name` or `?`), as parameter substitution should occur before data types
 * are parsed.
 *
 * Key characteristics:
 *   - **Client-side parser**: Used for parsing data type strings provided by users or stored in
 *     catalogs, not for parsing full SQL statements.
 *   - **No parameter markers**: This parser explicitly rejects parameter markers in data type
 *     contexts by throwing `UNEXPECTED_USE_OF_PARAMETER_MARKER` errors.
 *   - **No string literal coalescing**: This base class does not coalesce consecutive string
 *     literals. Coalescing is handled by AstBuilder where SQL configuration is available to
 *     determine the correct escape processing mode.
 *
 * Examples of valid inputs:
 *   - Simple types: `INT`, `STRING`, `DOUBLE`
 *   - Parameterized types: `DECIMAL(10,2)`, `VARCHAR(100)`, `CHAR(5)`
 *   - Complex types: `ARRAY<INT>`, `MAP<STRING, INT>`, `STRUCT<name:STRING, age:INT>`
 *   - Table schemas: `id INT, name STRING, created_at TIMESTAMP`
 *
 * This class extends `SqlBaseParserBaseVisitor` and provides visitor methods for the grammar
 * rules related to data types.
 *
 * @see
 *   [[org.apache.spark.sql.catalyst.parser.AstBuilder]] for the full SQL statement parser
 *
 * ==CRITICAL: Extracting Identifier Names==
 *
 * When extracting identifier names from parser contexts, you MUST use the helper methods provided
 * by this class instead of calling ctx.getText() directly:
 *
 *   - '''getIdentifierText(ctx)''': For single identifiers (column names, aliases, window names)
 *   - '''getIdentifierParts(ctx)''': For qualified identifiers (table names, schema.table)
 *
 * '''DO NOT use ctx.getText() or ctx.identifier.getText()''' directly! These methods do not
 * handle the IDENTIFIER('literal') syntax and will cause incorrect behavior.
 *
 * The IDENTIFIER('literal') syntax allows string literals to be used as identifiers at parse time
 * (e.g., IDENTIFIER('my_col') resolves to the identifier my_col). If you use getText(), you'll
 * get the raw text "IDENTIFIER('my_col')" instead of "my_col", breaking the feature.
 *
 * Example:
 * {{{
 *   // WRONG - does not handle IDENTIFIER('literal'):
 *   val name = ctx.identifier.getText
 *   SubqueryAlias(ctx.name.getText, plan)
 *
 *   // CORRECT - handles both regular identifiers and IDENTIFIER('literal'):
 *   val name = getIdentifierText(ctx.identifier)
 *   SubqueryAlias(getIdentifierText(ctx.name), plan)
 * }}}
 */
class DataTypeAstBuilder extends SqlBaseParserBaseVisitor[AnyRef] with DataTypeErrorsBase {
  protected def typedVisit[T](ctx: ParseTree): T = {
    ctx.accept(this).asInstanceOf[T]
  }

  /**
   * Public helper to extract identifier parts from a context. This is exposed as public to allow
   * utility classes like ParserUtils to reuse the identifier resolution logic without duplicating
   * code.
   *
   * @param ctx
   *   The parser context containing the identifier.
   * @return
   *   Sequence of identifier parts.
   */
  def extractIdentifierParts(ctx: ParserRuleContext): Seq[String] = {
    getIdentifierParts(ctx)
  }

  override def visitSingleDataType(ctx: SingleDataTypeContext): DataType = withOrigin(ctx) {
    typedVisit[DataType](ctx.dataType)
  }

  override def visitSingleTableSchema(ctx: SingleTableSchemaContext): StructType = {
    withOrigin(ctx)(StructType(visitColTypeList(ctx.colTypeList)))
  }

  /**
   * Visits a stringLit context and returns all singleStringLit tokens as an array.
   *
   * Note: This base implementation returns all tokens without coalescing. The caller is
   * responsible for processing and concatenating them. In AstBuilder, coalescing is handled with
   * SQL configuration-aware escape processing.
   */
  override def visitStringLit(ctx: StringLitContext): Array[Token] = {
    if (ctx == null) {
      return null
    }

    import scala.jdk.CollectionConverters._

    // Return all tokens. The caller will process and concatenate them.
    ctx
      .singleStringLit()
      .asScala
      .map { child =>
        visit(child).asInstanceOf[Token]
      }
      .toArray
  }

  /**
   * Visits singleStringLitWithoutMarker alternatives and returns the token. Always returns
   * exactly one token without coalescing.
   */
  override def visitSingleStringLiteralValue(ctx: SingleStringLiteralValueContext): Token = {
    Option(ctx).map(_.STRING_LITERAL.getSymbol).orNull
  }

  override def visitSingleDoubleQuotedStringLiteralValue(
      ctx: SingleDoubleQuotedStringLiteralValueContext): Token = {
    Option(ctx).map(_.DOUBLEQUOTED_STRING.getSymbol).orNull
  }

  /**
   * Visits an integerVal alternative and returns the INTEGER_VALUE token.
   *
   * @param ctx
   *   The integerVal context to process.
   * @return
   *   The INTEGER_VALUE token, or null if context is null.
   */
  override def visitIntegerVal(ctx: IntegerValContext): Token =
    Option(ctx).map(_.INTEGER_VALUE.getSymbol).orNull

  override def visitNamedParameterMarkerRule(ctx: NamedParameterMarkerRuleContext): Token = {
    // Parameter markers are not allowed in data type definitions.
    QueryParsingErrors.unexpectedUseOfParameterMarker(ctx)
  }

  override def visitPositionalParameterMarkerRule(
      ctx: PositionalParameterMarkerRuleContext): Token = {
    // Parameter markers are not allowed in data type definitions.
    QueryParsingErrors.unexpectedUseOfParameterMarker(ctx)
  }

  override def visitNamedParameterLiteral(ctx: NamedParameterLiteralContext): AnyRef = {
    // Parameter markers are not allowed in data type definitions.
    QueryParsingErrors.unexpectedUseOfParameterMarker(ctx)
  }

  override def visitPosParameterLiteral(ctx: PosParameterLiteralContext): AnyRef = {
    // Parameter markers are not allowed in data type definitions.
    QueryParsingErrors.unexpectedUseOfParameterMarker(ctx)
  }

  /**
   * Gets the integer value from an IntegerValueContext after parameter replacement. Asserts that
   * parameter markers have been substituted before reaching DataTypeAstBuilder.
   *
   * @param ctx
   *   The IntegerValueContext to extract the integer from
   * @return
   *   The integer value
   */
  protected def getIntegerValue(ctx: IntegerValueContext): Int = {
    assert(
      !ctx.isInstanceOf[ParameterIntegerValueContext],
      "Parameter markers should be substituted before DataTypeAstBuilder processes the " +
        s"parse tree. Found unsubstituted parameter: ${ctx.getText}")
    val text = ctx.getText
    text.toIntOption.getOrElse {
      throw QueryParsingErrors.invalidNumericLiteralRangeError(
        text,
        Int.MinValue,
        Int.MaxValue,
        IntegerType.simpleString,
        ctx)
    }
  }

  /**
   * Parse a string into a multi-part identifier. Subclasses should override this method to
   * provide proper multi-part identifier parsing with access to a full SQL parser.
   *
   * For example, in AstBuilder, this would parse "`catalog`.`schema`.`table`" into Seq("catalog",
   * "schema", "table").
   *
   * This method is only called when parsing IDENTIFIER('literal') where the literal contains a
   * qualified identifier (e.g., IDENTIFIER('schema.table')). Since DataTypeAstBuilder only parses
   * data types (not full SQL with qualified table names), this should never be called in
   * practice. The base implementation throws an error to catch unexpected usage.
   *
   * @param identifier
   *   The identifier string to parse, potentially containing dots and backticks.
   * @return
   *   Sequence of identifier parts.
   */
  protected def parseMultipartIdentifier(identifier: String): Seq[String] = {
    throw SparkException.internalError(
      "parseMultipartIdentifier must be overridden by subclasses. " +
        s"Attempted to parse: $identifier")
  }

  /**
   * Get the identifier parts from a context, handling both regular identifiers and
   * IDENTIFIER('literal'). This method is used to support identifier-lite syntax where
   * IDENTIFIER('string') is folded at parse time. For qualified identifiers like
   * IDENTIFIER('`catalog`.`schema`'), this will parse the string and return multiple parts.
   *
   * Subclasses should override this method to provide actual parsing logic.
   */
  protected def getIdentifierParts(ctx: ParserRuleContext): Seq[String] = {
    ctx match {
      case idCtx: IdentifierContext =>
        // identifier can be either strictIdentifier or strictNonReserved.
        // Recursively process the strictIdentifier.
        Option(idCtx.strictIdentifier()).map(getIdentifierParts).getOrElse(Seq(ctx.getText))

      case idLitCtx: IdentifierLiteralContext =>
        // For IDENTIFIER('literal') in strictIdentifier.
        val literalValue = string(visitStringLit(idLitCtx.stringLit()))
        // Parse the string to handle qualified identifiers like "`cat`.`schema`".
        parseMultipartIdentifier(literalValue)

      case errCapture: ErrorCapturingIdentifierContext =>
        // Regular identifier with errorCapturingIdentifierExtra.
        // Need to recursively handle identifier which might itself be IDENTIFIER('literal').
        Option(errCapture.identifier())
          .flatMap(id => Option(id.strictIdentifier()).map(getIdentifierParts))
          .getOrElse(Seq(ctx.getText))

      case _ =>
        // For regular identifiers, just return the text as a single part.
        Seq(ctx.getText)
    }
  }

  /**
   * Get the text of a SINGLE identifier, handling both regular identifiers and
   * IDENTIFIER('literal'). This method REQUIRES that the identifier be unqualified (single part
   * only). If IDENTIFIER('qualified.name') is used where a single identifier is required, this
   * will error.
   */
  protected def getIdentifierText(ctx: ParserRuleContext): String = {
    val parts = getIdentifierParts(ctx)
    if (parts.size > 1) {
      throw new ParseException(
        errorClass = "IDENTIFIER_TOO_MANY_NAME_PARTS",
        messageParameters = Map("identifier" -> toSQLId(parts), "limit" -> "1"),
        ctx)
    }
    parts.head
  }

  /**
   * Create a multi-part identifier. Handles identifier-lite with qualified identifiers like
   * IDENTIFIER('`cat`.`schema`').table
   */
  override def visitMultipartIdentifier(ctx: MultipartIdentifierContext): Seq[String] =
    withOrigin(ctx) {
      // Each part is an errorCapturingIdentifier (which wraps identifier).
      // getIdentifierParts recursively handles IDENTIFIER('literal') syntax through
      // identifier -> strictIdentifier -> identifierLiteral.
      ctx.parts.asScala.flatMap(getIdentifierParts).toSeq
    }

  /**
   * Resolve/create a primitive type.
   */
  override def visitPrimitiveDataType(ctx: PrimitiveDataTypeContext): DataType = withOrigin(ctx) {
    val typeCtx = ctx.primitiveType
    if (typeCtx.nonTrivialPrimitiveType != null) {
      // This is a primitive type with parameters, e.g. VARCHAR(10), DECIMAL(10, 2), etc.
      val currentCtx = typeCtx.nonTrivialPrimitiveType
      currentCtx.start.getType match {
        case STRING =>
          currentCtx.children.asScala.toSeq match {
            case Seq(_) => StringType
            case Seq(_, ctx: CollateClauseContext) =>
              val collationId =
                CollationFactory.fullyQualifiedNameToId(visitCollateClause(ctx).toArray)
              StringType(collationId)
          }
        case CHARACTER | CHAR =>
          (Option(currentCtx.length), Option(currentCtx.collateClause)) match {
            case (None, _) =>
              throw QueryParsingErrors.charVarcharTypeMissingLengthError(
                currentCtx.start.getText,
                ctx)

            case (Some(length), None) =>
              CharType(parseIntTypeParameter(length.getText, "length", "CHAR"))

            case (Some(length), Some(collate)) =>
              val collationId =
                CollationFactory.fullyQualifiedNameToId(visitCollateClause(collate).toArray)
              CharType(parseIntTypeParameter(length.getText, "length", "CHAR"), collationId)
          }
        case VARCHAR =>
          (Option(currentCtx.length), Option(currentCtx.collateClause)) match {
            case (None, _) =>
              throw QueryParsingErrors.charVarcharTypeMissingLengthError(
                currentCtx.start.getText,
                ctx)

            case (Some(length), None) =>
              VarcharType(parseIntTypeParameter(length.getText, "length", "VARCHAR"))

            case (Some(length), Some(collate)) =>
              val collationId =
                CollationFactory.fullyQualifiedNameToId(visitCollateClause(collate).toArray)
              VarcharType(parseIntTypeParameter(length.getText, "length", "VARCHAR"), collationId)
          }
        case DECIMAL | DEC | NUMERIC =>
          if (currentCtx.precision == null) {
            DecimalType.USER_DEFAULT
          } else if (currentCtx.scale == null) {
            DecimalType(parseDecimalPrecision(currentCtx.precision.getText), 0)
          } else {
            DecimalType(
              parseDecimalPrecision(currentCtx.precision.getText),
              parseIntTypeParameter(currentCtx.scale.getText, "scale", "DECIMAL"))
          }
        case INTERVAL =>
          if (currentCtx.fromDayTime != null) {
            visitDayTimeIntervalDataType(currentCtx)
          } else if (currentCtx.fromYearMonth != null) {
            visitYearMonthIntervalDataType(currentCtx)
          } else {
            CalendarIntervalType
          }
        case TIMESTAMP if currentCtx.withLocalTimeZone() != null =>
          if (currentCtx.precision == null) {
            TimestampType
          } else {
            parseTimestampLtzNanosPrecision(currentCtx.precision.getText)
          }
        case TIMESTAMP if currentCtx.withoutTimeZone() != null =>
          if (currentCtx.precision == null) {
            TimestampNTZType
          } else {
            parseTimestampNtzNanosPrecision(currentCtx.precision.getText)
          }
        case TIMESTAMP =>
          if (currentCtx.precision == null) {
            SqlApiConf.get.timestampType
          } else {
            SqlApiConf.get.timestampType match {
              case TimestampType =>
                parseTimestampLtzNanosPrecision(currentCtx.precision.getText)
              case TimestampNTZType =>
                parseTimestampNtzNanosPrecision(currentCtx.precision.getText)
              case other =>
                throw SparkException.internalError(s"Unexpected default timestamp type: $other")
            }
          }
        case TIMESTAMP_LTZ =>
          if (currentCtx.precision == null) {
            TimestampType
          } else {
            parseTimestampLtzNanosPrecision(currentCtx.precision.getText)
          }
        case TIMESTAMP_NTZ =>
          if (currentCtx.precision == null) {
            TimestampNTZType
          } else {
            parseTimestampNtzNanosPrecision(currentCtx.precision.getText)
          }
        case TIME =>
          val precision = if (currentCtx.precision == null) {
            TimeType.DEFAULT_PRECISION
          } else {
            parseTimePrecision(currentCtx.precision.getText)
          }
          TimeType(precision)
        case GEOGRAPHY =>
          // Unparameterized geography type isn't supported and will be caught by the default
          // branch. Here, we only handle the parameterized GEOGRAPHY type syntax, which comes in
          // two forms:
          if (currentCtx.any != null) {
            // The special parameterized GEOGRAPHY type syntax uses a single "ANY" string value.
            // This implies a mixed GEOGRAPHY type, with potentially different SRIDs across rows.
            GeographyType("ANY")
          } else {
            // The explicitly parameterzied GEOGRAPHY syntax uses a specified integer SRID value.
            // This implies a fixed GEOGRAPHY type, with a single fixed SRID value across all rows.
            GeographyType(parseSrid(currentCtx.srid.getText))
          }
        case GEOMETRY =>
          // Unparameterized geometry type isn't supported and will be caught by the default branch.
          // Here, we only handle the parameterized GEOMETRY type syntax, which comes in two forms:
          if (currentCtx.any != null) {
            // The special parameterized GEOMETRY type syntax uses a single "ANY" string value.
            // This implies a mixed GEOMETRY type, with potentially different SRIDs across rows.
            GeometryType("ANY")
          } else {
            // The explicitly parameterzied GEOMETRY type syntax has a single integer SRID value.
            // This implies a fixed GEOMETRY type, with a single fixed SRID value across all rows.
            GeometryType(parseSrid(currentCtx.srid.getText))
          }
        case FILE =>
          Option(currentCtx.fileTypeMode).map(_.getType) match {
            case Some(EXTERNAL) => FileType.external
            case _ => FileType()
          }
      }
    } else if (typeCtx.trivialPrimitiveType != null) {
      // This is a primitive type without parameters, e.g. BOOLEAN, TINYINT, etc.
      typeCtx.trivialPrimitiveType.start.getType match {
        case BOOLEAN => BooleanType
        case TINYINT | BYTE => ByteType
        case SMALLINT | SHORT => ShortType
        case INT | INTEGER => IntegerType
        case BIGINT | LONG => LongType
        case FLOAT | REAL => FloatType
        case DOUBLE => DoubleType
        case DATE => DateType
        case BINARY => BinaryType
        case VOID => NullType
        case VARIANT => VariantType
        case UUID =>
          if (!SqlApiConf.get.isUuidTypeEnabled) {
            throw QueryParsingErrors.unsupportedUuidTypeError(ctx)
          }
          UuidType
      }
    } else {
      val badType = typeCtx.unsupportedType.getText
      // Render the raw token text for the error message rather than routing through
      // `getIntegerValue` (which parses to `Int`): the type is unsupported regardless, and a huge
      // parameter such as `FOO(9999999999)` must not leak a raw `NumberFormatException` here.
      val params = typeCtx
        .integerValue()
        .asScala
        .map(_.getText)
        .toList
      val dtStr =
        if (params.nonEmpty) s"$badType(${params.mkString(",")})"
        else badType
      throw QueryParsingErrors.dataTypeUnsupportedError(dtStr, ctx)
    }
  }

  private def visitYearMonthIntervalDataType(ctx: NonTrivialPrimitiveTypeContext): DataType = {
    val startStr = ctx.fromYearMonth.getText.toLowerCase(Locale.ROOT)
    val start = YearMonthIntervalType.stringToField(startStr)
    if (ctx.to != null) {
      val endStr = ctx.to.getText.toLowerCase(Locale.ROOT)
      val end = YearMonthIntervalType.stringToField(endStr)
      if (end <= start) {
        throw QueryParsingErrors.fromToIntervalUnsupportedError(startStr, endStr, ctx)
      }
      YearMonthIntervalType(start, end)
    } else {
      YearMonthIntervalType(start)
    }
  }

  private def visitDayTimeIntervalDataType(ctx: NonTrivialPrimitiveTypeContext): DataType = {
    val startStr = ctx.fromDayTime.getText.toLowerCase(Locale.ROOT)
    val start = DayTimeIntervalType.stringToField(startStr)
    if (ctx.to != null) {
      val endStr = ctx.to.getText.toLowerCase(Locale.ROOT)
      val end = DayTimeIntervalType.stringToField(endStr)
      if (end <= start) {
        throw QueryParsingErrors.fromToIntervalUnsupportedError(startStr, endStr, ctx)
      }
      DayTimeIntervalType(start, end)
    } else {
      DayTimeIntervalType(start)
    }
  }

  // Parses an integer data-type parameter (CHAR/VARCHAR length or DECIMAL scale). The grammar
  // backs these with `INTEGER_VALUE : DIGIT+` (an unbounded digit run), so a value outside the
  // 32-bit integer range surfaces a proper Spark error instead of a raw `NumberFormatException`.
  private def parseIntTypeParameter(text: String, parameter: String, typeName: String): Int = {
    try text.toInt
    catch {
      case _: NumberFormatException =>
        throw DataTypeErrors.datatypeParameterValueOutOfRangeError(parameter, text, typeName)
    }
  }

  // Parses a DECIMAL precision, reusing DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION: a value outside
  // the 32-bit integer range is, a fortiori, beyond the maximum decimal precision.
  private def parseDecimalPrecision(text: String): Int = {
    try text.toInt
    catch {
      case _: NumberFormatException =>
        throw DataTypeErrors.decimalPrecisionExceedsMaxPrecisionError(
          text,
          DecimalType.MAX_PRECISION)
    }
  }

  // Parses a TIME precision, reusing UNSUPPORTED_TIME_PRECISION: a value outside the 32-bit
  // integer range is out of the supported precision range.
  private def parseTimePrecision(text: String): Int = {
    try text.toInt
    catch {
      case _: NumberFormatException =>
        throw DataTypeErrors.unsupportedTimePrecisionError(text)
    }
  }

  // Parses a GEOMETRY/GEOGRAPHY SRID, reusing ST_INVALID_SRID_VALUE: a value outside the 32-bit
  // integer range is an unsupported SRID, matching the error an in-range but unsupported SRID
  // already produces.
  private def parseSrid(text: String): Int = {
    try text.toInt
    catch {
      case _: NumberFormatException =>
        throw DataTypeErrors.stInvalidSridValueError(text)
    }
  }

  private def parseTimestampLtzNanosPrecision(precision: String): DataType = {
    val p =
      try precision.toInt
      catch {
        case _: NumberFormatException =>
          throw DataTypeErrors.invalidTimestampPrecisionError(precision, "TIMESTAMP_LTZ")
      }
    // Precision 6 (microseconds) maps to the GA type and is accepted regardless of the
    // nanos timestamp types preview flag.
    if (p == 6) return TimestampType
    // Reject out-of-range precisions before the feature-flag check so the error is always
    // INVALID_TIMESTAMP_PRECISION, not FEATURE_NOT_ENABLED.
    if (p < TimestampLTZNanosType.MIN_PRECISION || p > TimestampLTZNanosType.MAX_PRECISION) {
      throw DataTypeErrors.invalidTimestampPrecisionError(precision, "TIMESTAMP_LTZ")
    }
    DataTypeErrors.checkTimestampNanosTypesEnabled()
    TimestampLTZNanosType(p)
  }

  private def parseTimestampNtzNanosPrecision(precision: String): DataType = {
    val p =
      try precision.toInt
      catch {
        case _: NumberFormatException =>
          throw DataTypeErrors.invalidTimestampPrecisionError(precision, "TIMESTAMP_NTZ")
      }
    // Precision 6 (microseconds) maps to the GA type and is accepted regardless of the
    // nanos timestamp types preview flag.
    if (p == 6) return TimestampNTZType
    // Reject out-of-range precisions before the feature-flag check so the error is always
    // INVALID_TIMESTAMP_PRECISION, not FEATURE_NOT_ENABLED.
    if (p < TimestampNTZNanosType.MIN_PRECISION || p > TimestampNTZNanosType.MAX_PRECISION) {
      throw DataTypeErrors.invalidTimestampPrecisionError(precision, "TIMESTAMP_NTZ")
    }
    DataTypeErrors.checkTimestampNanosTypesEnabled()
    TimestampNTZNanosType(p)
  }

  /**
   * Create a complex DataType. Arrays, Maps, Structures and Objects are supported.
   */
  override def visitComplexDataType(ctx: ComplexDataTypeContext): DataType = withOrigin(ctx) {
    if (ctx.LT() == null && ctx.NEQ() == null) {
      throw QueryParsingErrors.nestedTypeMissingElementTypeError(ctx.getText, ctx)
    }
    ctx.complex.getType match {
      case SqlBaseParser.ARRAY =>
        ArrayType(typedVisit(ctx.dataType(0)))
      case SqlBaseParser.MAP =>
        MapType(typedVisit(ctx.dataType(0)), typedVisit(ctx.dataType(1)))
      case SqlBaseParser.STRUCT =>
        StructType(Option(ctx.complexColTypeList).toArray.flatMap(visitComplexColTypeList))
      case SqlBaseParser.OBJECT =>
        if (!StoredSqlText.isParsingColumnType) DataTypeErrors.checkObjectTypeEnabled()
        val fields = Option(ctx.complexColTypeList).toArray.flatMap(visitComplexColTypeList)
        val caseSensitive =
          StoredSqlText.isParsingStoredText || SqlApiConf.get.caseSensitiveAnalysis
        try {
          val objectType = SqlObjectType(fields)
          objectType.checkAttributeNames(caseSensitive)
          objectType
        } catch {
          case _: AnalysisException =>
            withOrigin(ctx, Some(command(ctx))) {
              val objectType = SqlObjectType(fields)
              objectType.checkAttributeNames(caseSensitive)
              objectType
            }
        }
    }
  }

  override def visitVectorDataType(ctx: VectorDataTypeContext): DataType = withOrigin(ctx) {
    def rejectDimension(value: String): Nothing = withOrigin(ctx, Some(command(ctx))) {
      throw DataTypeErrors.invalidVectorDimensionError(value)
    }

    val dimension =
      try ctx.dimension.getText.toInt
      catch {
        case _: NumberFormatException => rejectDimension(ctx.dimension.getText)
      }
    val elementType = typedVisit[DataType](ctx.elementType)
    if (!VectorDataType.isValidDimension(dimension)) rejectDimension(dimension.toString)
    VectorDataType(elementType, dimension)
  }

  /**
   * Create top level table schema.
   */
  protected def createSchema(ctx: ColTypeListContext): StructType = {
    StructType(Option(ctx).toArray.flatMap(visitColTypeList))
  }

  /**
   * Create a [[StructType]] from a number of column definitions.
   */
  override def visitColTypeList(ctx: ColTypeListContext): Seq[StructField] = withOrigin(ctx) {
    ctx.colType().asScala.map(visitColType).toSeq
  }

  /**
   * Create a top level [[StructField]] from a column definition.
   */
  override def visitColType(ctx: ColTypeContext): StructField = withOrigin(ctx) {
    import ctx._

    val builder = new MetadataBuilder
    // Add comment to metadata
    Option(commentSpec()).map(visitCommentSpec).foreach {
      builder.putString("comment", _)
    }

    StructField(
      name = getIdentifierText(colName),
      dataType = typedVisit[DataType](ctx.dataType),
      nullable = NULL == null,
      metadata = builder.build())
  }

  /**
   * Create a [[StructType]] from a sequence of [[StructField]]s.
   */
  protected def createStructType(ctx: ComplexColTypeListContext): StructType = {
    StructType(Option(ctx).toArray.flatMap(visitComplexColTypeList))
  }

  /**
   * Create a [[StructType]] from a number of column definitions.
   */
  override def visitComplexColTypeList(ctx: ComplexColTypeListContext): Seq[StructField] = {
    withOrigin(ctx) {
      ctx.complexColType().asScala.map(visitComplexColType).toSeq
    }
  }

  /**
   * Create a [[StructField]] from a column definition.
   */
  override def visitComplexColType(ctx: ComplexColTypeContext): StructField = withOrigin(ctx) {
    import ctx._
    val structField = StructField(
      name = getIdentifierText(errorCapturingIdentifier),
      dataType = typedVisit(dataType()),
      nullable = NULL == null)
    Option(commentSpec).map(visitCommentSpec).map(structField.withComment).getOrElse(structField)
  }

  /**
   * Create a comment string.
   */
  override def visitCommentSpec(ctx: CommentSpecContext): String = withOrigin(ctx) {
    string(visitStringLit(ctx.stringLit))
  }

  /**
   * Returns a collation name.
   */
  override def visitCollateClause(ctx: CollateClauseContext): Seq[String] = withOrigin(ctx) {
    visitMultipartIdentifier(ctx.collationName)
  }

  /**
   * Parse and verify IDENTITY column definition.
   *
   * @param ctx
   *   The parser context.
   * @param dataType
   *   The data type of column defined as IDENTITY column. Used for verification.
   * @return
   *   IdentityColumnSpec containing start, step and allowExplicitInsert.
   */
  protected def visitIdentityColumn(
      ctx: IdentityColumnContext,
      dataType: DataType): IdentityColumnSpec = {
    if (dataType != LongType && dataType != IntegerType) {
      throw QueryParsingErrors.identityColumnUnsupportedDataType(ctx, dataType.toString)
    }
    // We support two flavors of syntax:
    // (1) GENERATED ALWAYS AS IDENTITY (...)
    // (2) GENERATED BY DEFAULT AS IDENTITY (...)
    // (1) forbids explicit inserts, while (2) allows.
    val allowExplicitInsert = ctx.BY() != null && ctx.DEFAULT() != null
    val (start, step) = visitIdentityColSpec(ctx.identityColSpec())

    new IdentityColumnSpec(start, step, allowExplicitInsert)
  }

  override def visitIdentityColSpec(ctx: IdentityColSpecContext): (Long, Long) = {
    val defaultStart = 1
    val defaultStep = 1
    if (ctx == null) {
      return (defaultStart, defaultStep)
    }
    var (start, step): (Option[Long], Option[Long]) = (None, None)
    ctx.sequenceGeneratorOption().asScala.foreach { option =>
      if (option.start != null) {
        if (start.isDefined) {
          throw QueryParsingErrors.identityColumnDuplicatedSequenceGeneratorOption(ctx, "START")
        }
        start = Some(option.start.getText.toLong)
      } else if (option.step != null) {
        if (step.isDefined) {
          throw QueryParsingErrors.identityColumnDuplicatedSequenceGeneratorOption(ctx, "STEP")
        }
        step = Some(option.step.getText.toLong)
        if (step.get == 0L) {
          throw QueryParsingErrors.identityColumnIllegalStep(ctx)
        }
      } else {
        throw SparkException
          .internalError(s"Invalid identity column sequence generator option: ${option.getText}")
      }
    }
    (start.getOrElse(defaultStart), step.getOrElse(defaultStep))
  }
}
