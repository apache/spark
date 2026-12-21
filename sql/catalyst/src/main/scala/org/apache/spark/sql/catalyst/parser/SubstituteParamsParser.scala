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

import scala.collection.mutable

import org.antlr.v4.runtime.{CharStreams, CommonTokenStream, Token}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.trees.SQLQueryContext
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf

/**
 * Parameter expectation types.
 */
object ParameterExpectation extends Enumeration {
  val Named, Positional, Unknown = Value
}

/**
 * The result of a parameter substitution.
 *
 * @param sqlText The SQL text with the values of the parameter markers.
 * @param consumedPositionalParams The number of positional values that were substituted.
 * @param positionMapper Maps the positions in `sqlText` back to the original SQL text.
 */
case class ParameterSubstitution(
    sqlText: String,
    consumedPositionalParams: Int,
    positionMapper: PositionMapper)

/**
 * A parameter substitution parser that replaces parameter markers in SQL text with their values.
 * This parser finds parameter markers and substitutes them with provided values to produce
 * a modified SQL string ready for execution.
 */
class SubstituteParamsParser private[parser](deferredPositions: Set[Int]) extends Logging {

  def this() = this(Set.empty[Int])

  /**
   * Substitute parameter markers in SQL text with provided values.
   * Always uses compoundOrSingleStatement parsing which can handle all SQL constructs.
   *
   * @param sqlText          The original SQL text containing parameter markers
   * @param namedParams      Map of named parameter values (paramName -> value)
   * @param positionalParams List of positional parameter values in order
   * @return The SQL text with the parameters substituted, the number of consumed positional
   *   parameters, and the position mapper, see [[ParameterSubstitution]]
   */
  def substitute(
      sqlText: String,
      namedParams: Map[String, String] = Map.empty,
      positionalParams: List[String] = List.empty,
      expectationType: ParameterExpectation.Value = ParameterExpectation.Unknown,
      allParametersAreNamed: Boolean = true,
      originalArgs: Seq[Any] = Seq.empty,
      originalParamNames: Seq[String] = Seq.empty): ParameterSubstitution = {

    // Quick pre-check: if there are no parameter markers in the text, skip parsing entirely
    if (!sqlText.contains("?") && !sqlText.contains(":")) {
      return ParameterSubstitution(sqlText, 0, PositionMapper.identity(sqlText))
    }
    // The characters can also be in literals, comments, quoted identifiers, `::` casts and URIs,
    // so check the tokens before the more costly parse.
    if (!SubstituteParamsParser.hasParameterMarkerTokens(sqlText)) {
      return ParameterSubstitution(sqlText, 0, PositionMapper.identity(sqlText))
    }

    // The parse errors of `sqlText` must not be mapped through the position mapper of another
    // statement, whose origin this call may run under.
    AbstractParser.withOriginOfText(sqlText) {
      substituteMarkers(sqlText, namedParams, positionalParams, expectationType,
        allParametersAreNamed, originalArgs, originalParamNames)
    }
  }

  private def substituteMarkers(
      sqlText: String,
      namedParams: Map[String, String],
      positionalParams: List[String],
      expectationType: ParameterExpectation.Value,
      allParametersAreNamed: Boolean,
      originalArgs: Seq[Any],
      originalParamNames: Seq[String]): ParameterSubstitution = {
    val lexer = new SqlBaseLexer(new UpperCaseCharStream(CharStreams.fromString(sqlText)))
    lexer.removeErrorListeners()
    lexer.addErrorListener(ParseErrorListener)

    val tokenStream = new CommonTokenStream(lexer)
    val parser = new SqlBaseParser(tokenStream)

    // Use shared parser configuration to ensure consistency with main parser.
    AbstractParser.configureParser(parser, sqlText, tokenStream, SQLConf.get)

    // Use shared two-stage parsing strategy for consistent error handling.
    val ctx = AbstractParser.executeWithTwoStageStrategy(parser, tokenStream,
      _.compoundOrSingleStatement())
    val parameterLocations = resolveConditionalNamedParameters(
      new SubstituteParmsAstBuilder().extractParameterLocations(ctx), namedParams, positionalParams)
    // In a statement with optional references, a `?` directly after a name is an optional
    // reference where the syntax allows a reference. The markers must not take the values that
    // were meant for such a `?` silently, so a value without a marker is an error. With
    // named markers, every value binds by name instead: EXECUTE IMMEDIATE passes its named USING
    // values as positional values too, and a value or a marker that cannot bind is an error below.
    val numPositionalMarkers = parameterLocations.positionalParameterLocations.length
    if (parameterLocations.hasOptionalReferences &&
        parameterLocations.namedParameterLocations.isEmpty &&
        positionalParams.length > numPositionalMarkers) {
      throw QueryCompilationErrors.unusedSqlParameterValuesError(
        numPositionalMarkers, positionalParams.length)
    }
    // Optional named parameter markers are substituted before the AstBuilder sees them.
    if (parameterLocations.namedParameterLocations.values.exists(_.exists(_.optional))) {
      OptionalReferenceValidation.validateNamedParameterMarkers(ctx, sqlText)
    }

    // Simple mixed parameter detection based on expectation type
    val hasNamed = parameterLocations.namedParameterLocations.nonEmpty
    val hasPositional = parameterLocations.positionalParameterLocations.nonEmpty

    // Check for mixed parameters based on expectation
    if (expectationType == ParameterExpectation.Positional && hasNamed) {
      throw QueryCompilationErrors.invalidQueryMixedQueryParameters()
    }
    if (expectationType == ParameterExpectation.Named && hasPositional) {
      throw QueryCompilationErrors.invalidQueryMixedQueryParameters()
    }
    if (expectationType == ParameterExpectation.Unknown && hasNamed && hasPositional) {
      throw QueryCompilationErrors.invalidQueryMixedQueryParameters()
    }

    // If SQL uses named parameters but not all USING params are named, validate
    if (hasNamed && !hasPositional && !allParametersAreNamed && originalArgs.nonEmpty) {
      val unnamedExprs = originalParamNames.zip(originalArgs).collect {
        case ("", arg) => Literal(arg) // Empty strings are unnamed.
      }.toList
      if (unnamedExprs.nonEmpty) {
        throw QueryCompilationErrors.invalidQueryAllParametersMustBeNamed(unnamedExprs)
      }
    }

    // An analysis-only argument has no SQL value to substitute. Keep its original markers for
    // the analyzer, including their spelling for aliases derived from the query's tokens.
    val deferred = if (deferredPositions.isEmpty) {
      Set.empty[ParameterLocation]
    } else if (hasNamed) {
      originalParamNames.iterator.zipWithIndex.collect {
        case (name, i) if deferredPositions(i) =>
          parameterLocations.namedParameterLocations.getOrElse(name, Nil)
      }.flatten.toSet
    } else {
      parameterLocations.positionalParameterLocations.iterator.zipWithIndex.collect {
        case (location, i) if deferredPositions(i) => location
      }.toSet
    }
    val (substitutedSql, appliedSubstitutions) = substituteAtLocations(sqlText, parameterLocations,
      namedParams, positionalParams, deferred)
    val consumedPositionalParams = parameterLocations.positionalParameterLocations.length

    // Create position mapper for error context translation.
    val positionMapper = PositionMapper(sqlText, substitutedSql, appliedSubstitutions)

    ParameterSubstitution(substitutedSql, consumedPositionalParams, positionMapper)
  }

  private def resolveConditionalNamedParameters(
      locations: ParameterLocationInfo,
      namedParams: Map[String, String],
      positionalParams: List[String]): ParameterLocationInfo = {
    if (locations.conditionalNamedParameterLocations.isEmpty) {
      return locations
    }

    val replacementsByEnd = mutable.Map[Int, String]()
    locations.namedParameterLocations.foreach { case (name, parameterLocations) =>
      namedParams.get(name).foreach { replacement =>
        parameterLocations.foreach(location => replacementsByEnd += location.end -> replacement)
      }
    }
    locations.positionalParameterLocations.zip(positionalParams).foreach {
      case (location, replacement) => replacementsByEnd += location.end -> replacement
    }

    val resolvedNamedLocations =
      mutable.Map[String, mutable.ListBuffer[ParameterLocation]]()
    locations.namedParameterLocations.foreach { case (name, parameterLocations) =>
      resolvedNamedLocations += name -> mutable.ListBuffer(parameterLocations: _*)
    }
    locations.conditionalNamedParameterLocations.sortBy(_.location.start).foreach { candidate =>
      if (replacementsByEnd.get(candidate.precedingParameterEnd).exists(isPlainStringLiteral)) {
        resolvedNamedLocations
          .getOrElseUpdate(candidate.name, mutable.ListBuffer()) += candidate.location
        namedParams.get(candidate.name).foreach { replacement =>
          replacementsByEnd += candidate.location.end -> replacement
        }
      }
    }

    locations.copy(
      namedParameterLocations =
        resolvedNamedLocations.view.mapValues(_.toList).toMap,
      conditionalNamedParameterLocations = Nil)
  }

  // Typed literals have prefixes; collated strings have suffixes or casts.
  private def isPlainStringLiteral(sql: String): Boolean =
    sql.length >= 2 && sql.head == '\'' && sql.last == '\''

  /**
   * Apply substitutions to the original SQL text at specified locations.
   * Returns both the substituted text and the list of substitutions applied.
   */
  private def substituteAtLocations(
      sqlText: String,
      locations: ParameterLocationInfo,
      namedParams: Map[String, String],
      positionalParams: List[String],
      deferred: Set[ParameterLocation]): (String, List[Substitution]) = {

    val substitutions = scala.collection.mutable.ListBuffer[Substitution]()

    // Handle named parameters
    locations.namedParameterLocations.foreach { case (name, locationList) =>
      namedParams.get(name) match {
        case Some(value) =>
          // Substitute all occurrences of this parameter
          locationList.foreach { location =>
            substitutions += Substitution(location, namedReplacement(sqlText, location, value))
          }
        case None if locationList.forall(_.optional) =>
          // An optional named parameter marker (`:name?`) without a value stays in the text, so
          // that the analysis resolves it to the NULL of a missing reference, as it does without
          // parameter values. A text `NULL` would be a NULL value: a VARIANT path of it would fail,
          // and the DML check could not reject it in a source that is analyzed before a MERGE.
        case None =>
          // Use the first location that is not optional for error reporting
          val location = locationList.find(!_.optional).getOrElse(locationList.head)
          val queryContext = SQLQueryContext(
            line = None,
            startPosition = None,
            originStartIndex = Some(location.start),
            originStopIndex = Some(location.end - 1), // end is exclusive, so subtract 1
            sqlText = Some(sqlText),
            originObjectType = None,
            originObjectName = None)
          throw new AnalysisException(
            errorClass = "UNBOUND_SQL_PARAMETER",
            messageParameters = Map("name" -> name),
            context = Array(queryContext),
            cause = None)
      }
    }

    // Handle positional parameters
    if (locations.positionalParameterLocations.length > positionalParams.length) {
      // Find the first unbound positional parameter
      val unboundIndex = positionalParams.length
      val unboundLocation = locations.positionalParameterLocations(unboundIndex)
      val queryContext = SQLQueryContext(
        line = None,
        startPosition = None,
        originStartIndex = Some(unboundLocation.start),
        originStopIndex = Some(unboundLocation.end - 1),
        sqlText = Some(sqlText),
        originObjectType = None,
        originObjectName = None)
      throw new AnalysisException(
        errorClass = "UNBOUND_SQL_PARAMETER",
        messageParameters = Map("name" -> s"_${unboundLocation.start}"),
        context = Array(queryContext),
        cause = None)
    }

    locations.positionalParameterLocations.zip(positionalParams).foreach {
      case (location, value) =>
        substitutions += Substitution(location, value)
    }

    val replacements = substitutions.toList
    applySubstitutions(sqlText,
      if (deferred.isEmpty) replacements else replacements.filterNot(s => deferred(s.location)))
  }

  /**
   * Returns the text that replaces the named parameter marker at `location` with `value`. Unlike
   * a parameter name, the `?` of an optional marker can be directly followed by a keyword or an
   * identifier, as in `:x?AND`, which must not become a part of the value.
   */
  private def namedReplacement(
      sqlText: String,
      location: ParameterLocation,
      value: String): String = {
    val isFollowedByWord = location.optional && {
      val nextIndex = sqlText.offsetByCodePoints(0, location.end)
      nextIndex < sqlText.length && {
        val nextCodePoint = sqlText.codePointAt(nextIndex)
        Character.isLetterOrDigit(nextCodePoint) || nextCodePoint == '_'
      }
    }
    if (isFollowedByWord) s"$value " else value
  }

  /**
   * Apply a list of substitutions to the SQL text.
   * Inserts space separators around quote-adjacent parameters and between consecutive parameters
   * so replacement tokens retain their intended boundaries.
   *
   * ANTLR's CodePointCharStream reports token positions in Unicode code points, but
   * Java/Scala String indices are in UTF-16 code units. Supplementary characters
   * (e.g. emojis) occupy 1 code point but 2 code units, so we must convert.
   *
   * When a separator space is inserted, the returned [[Substitution]] list records the emitted
   * replacement (including that space) so [[PositionMapper]] offsets match the substituted text.
   */
  private def applySubstitutions(
      sqlText: String,
      substitutions: List[Substitution]): (String, List[Substitution]) = {
    val sortedSubstitutions = substitutions.sortBy(-_.start)
    val parameterEnds = substitutions.iterator.map(_.end).toSet

    var result = sqlText
    val appliedSubstitutions = sortedSubstitutions.map { substitution =>
      val startCU = result.offsetByCodePoints(0, substitution.start)
      val endCU = result.offsetByCodePoints(0, substitution.end)
      val prefix = result.substring(0, startCU)
      val replacement = substitution.replacement
      val suffix = result.substring(endCU)

      val needsLeadingSpace = replacement.nonEmpty && !replacement.charAt(0).isWhitespace &&
        (parameterEnds.contains(substitution.start) ||
          (startCU > 0 &&
            (result.charAt(startCU - 1) == '\'' || result.charAt(startCU - 1) == '"')))
      val needsTrailingSpace = replacement.nonEmpty &&
        !replacement.charAt(replacement.length - 1).isWhitespace && suffix.nonEmpty &&
        (suffix.charAt(0) == '\'' || suffix.charAt(0) == '"')

      val emittedReplacement =
        (if (needsLeadingSpace) " " else "") + replacement +
          (if (needsTrailingSpace) " " else "")
      result = s"$prefix$emittedReplacement$suffix"
      substitution.copy(replacement = emittedReplacement)
    }
    (result, appliedSubstitutions)
  }
}

object SubstituteParamsParser {
  /** Singleton instance for convenience */
  private val instance = new SubstituteParamsParser()

  /**
   * Returns false only if `sqlText` has no parameter marker, which skips parsing it. Every
   * parameter marker starts with a `:`, `?` or QUESTION_WITH_OPTIONAL_REFERENCES token, so a `:`
   * or `?` in a string literal, a comment, a backquoted identifier, a `::` cast or a URI is not a
   * marker. The statement is parsed again after the substitution, which reports its syntax errors
   * as this parse would. An unclosed bracketed comment is reported by the full path as before.
   *
   * Lexes with its own lexer and stops at the first such token. The parse must not read these
   * tokens: the lexer has parser-driven state (`complex_type_level_counter`, which decides whether
   * `>>` is one token), so lexing ahead of the parse can split a token the parse would read whole.
   * That state never changes how `:` or `?` are lexed, so the check itself is not affected.
   */
  private def hasParameterMarkerTokens(sqlText: String): Boolean = {
    val lexer = new SqlBaseLexer(new UpperCaseCharStream(CharStreams.fromString(sqlText)))
    AbstractParser.configureLexer(lexer, SQLConf.get)
    lexer.removeErrorListeners()
    lexer.addErrorListener(ParseErrorListener)
    var tokenType = lexer.nextToken().getType
    while (tokenType != Token.EOF) {
      if (tokenType == SqlBaseLexer.COLON || tokenType == SqlBaseLexer.QUESTION ||
          tokenType == SqlBaseLexer.QUESTION_WITH_OPTIONAL_REFERENCES) {
        return true
      }
      tokenType = lexer.nextToken().getType
    }
    lexer.has_unclosed_bracketed_comment
  }

  def substitute(
      sqlText: String,
      namedParams: Map[String, String] = Map.empty,
      positionalParams: List[String] = List.empty): ParameterSubstitution =
    instance.substitute(sqlText, namedParams, positionalParams)
}
