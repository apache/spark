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

import java.util.concurrent.atomic.AtomicReference

import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

import org.antlr.v4.runtime._
import org.antlr.v4.runtime.atn.{ATN, ParserATNSimulator, PredictionContextCache, PredictionMode}
import org.antlr.v4.runtime.dfa.DFA
import org.antlr.v4.runtime.misc.{Interval, ParseCancellationException}
import org.antlr.v4.runtime.tree.TerminalNodeImpl

import org.apache.spark.{QueryContext, SparkException, SparkThrowable, SparkThrowableHelper}
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin, SQLQueryContext, WithOrigin}
import org.apache.spark.sql.catalyst.util.SparkParserUtils
import org.apache.spark.sql.errors.QueryParsingErrors
import org.apache.spark.sql.internal.SqlApiConf
import org.apache.spark.sql.types.{DataType, StructType}

/**
 * Base SQL parsing infrastructure.
 */
abstract class AbstractParser extends DataTypeParserInterface with Logging {

  /** Creates/Resolves DataType for a given SQL string. */
  override def parseDataType(sqlText: String): DataType = parse(sqlText) { parser =>
    astBuilder.visitSingleDataType(parser.singleDataType())
  }

  /**
   * Creates StructType for a given SQL string, which is a comma separated list of field
   * definitions which will preserve the correct Hive metadata.
   */
  override def parseTableSchema(sqlText: String): StructType = parse(sqlText) { parser =>
    astBuilder.visitSingleTableSchema(parser.singleTableSchema())
  }

  /** Get the builder (visitor) which converts a ParseTree into an AST. */
  protected def astBuilder: DataTypeAstBuilder

  protected def parse[T](command: String)(toResult: SqlBaseParser => T): T =
    parse(command, withOptionalReferences = false)(toResult)

  /**
   * Parses `command` like [[parse]], with optional references (`x?`) from the start if
   * `withOptionalReferences`, i.e. if `command` is the text that a parameter substitution
   * returned for a statement that it parsed with optional references, see
   * `ParameterSubstitution.parsedWithOptionalReferences`.
   */
  protected def parse[T](command: String, withOptionalReferences: Boolean)(
      toResult: SqlBaseParser => T): T = {
    AbstractParser.withOriginOfText(command) {
      parseCommand(command, withOptionalReferences)(toResult)
    }
  }

  private def parseCommand[T](command: String, withOptionalReferences: Boolean)(
      toResult: SqlBaseParser => T): T = {
    logDebug(s"Parsing command: $command")

    val lexer = new SqlBaseLexer(new UpperCaseCharStream(CharStreams.fromString(command)))
    lexer.removeErrorListeners()
    lexer.addErrorListener(ParseErrorListener)

    val tokenStream = new CommonTokenStream(lexer)
    val parser = new SqlBaseParser(tokenStream)

    // Use shared parser configuration to ensure consistency.
    AbstractParser.configureParser(parser, command, tokenStream, conf)
    if (withOptionalReferences) {
      AbstractParser.restartWithOptionalReferences(parser, tokenStream)
    }

    // Error positions are reported in original SQL coordinates when parameters were substituted,
    // so show the original text as the command to keep the "== SQL ==" arrow on the right line.
    val reportedCommand = CurrentOrigin.get.positionMapper match {
      case Some(mapper) if mapper.substitutedText == command => mapper.originalText
      case _ => command
    }

    try {
      AbstractParser.executeWithTwoStageStrategy(parser, tokenStream, toResult)
    } catch {
      case e: ParseException if e.command.isDefined =>
        if (e.command.contains(command) && reportedCommand != command) {
          throw e.withCommand(reportedCommand)
        }
        throw e
      case e: ParseException =>
        throw e.withCommand(reportedCommand)
      case e: SparkThrowable with WithOrigin =>
        throw new ParseException(
          command = Option(reportedCommand),
          start = e.origin,
          errorClass = e.getCondition,
          messageParameters = e.getMessageParameters.asScala.toMap,
          queryContext = e.getQueryContext)
    } finally {
      // Antlr4 uses caches to make parsing faster but its caches are unbounded and never purged,
      // which can cause OOMs when parsing a huge number of SQL queries. Clearing these caches too
      // often will slow down parsing and cause performance regressions, but will prevent OOMs
      // caused by the parser cache. We use a heuristic and clear the cache if the number of states
      // in the DFA cache has exceeded the threshold
      // configured by `spark.sql.parser.parserDfaCacheFlushThreshold`. These states generally
      // represent the bulk of the memory consumed by the parser, and the size of a single state
      // is approximately `BYTES_PER_DFA_STATE` bytes.
      //
      // Negative values mean we should never clear the cache
      AbstractParser.maybeClearParserCaches(parser, conf)
    }
  }

  private def conf: SqlApiConf = SqlApiConf.get
}

/**
 * This string stream provides the lexer with upper case characters only. This greatly simplifies
 * lexing the stream, while we can maintain the original command.
 *
 * This is based on Hive's org.apache.hadoop.hive.ql.parse.ParseDriver.ANTLRNoCaseStringStream
 *
 * The comment below (taken from the original class) describes the rationale for doing this:
 *
 * This class provides and implementation for a case insensitive token checker for the lexical
 * analysis part of antlr. By converting the token stream into upper case at the time when lexical
 * rules are checked, this class ensures that the lexical rules need to just match the token with
 * upper case letters as opposed to combination of upper case and lower case characters. This is
 * purely used for matching lexical rules. The actual token text is stored in the same way as the
 * user input without actually converting it into an upper case. The token values are generated by
 * the consume() function of the super class ANTLRStringStream. The LA() function is the lookahead
 * function and is purely used for matching lexical rules. This also means that the grammar will
 * only accept capitalized tokens in case it is run from other tools like antlrworks which do not
 * have the UpperCaseCharStream implementation.
 */

private[parser] class UpperCaseCharStream(wrapped: CodePointCharStream) extends CharStream {
  override def consume(): Unit = wrapped.consume
  override def getSourceName(): String = wrapped.getSourceName
  override def index(): Int = wrapped.index
  override def mark(): Int = wrapped.mark
  override def release(marker: Int): Unit = wrapped.release(marker)
  override def seek(where: Int): Unit = wrapped.seek(where)
  override def size(): Int = wrapped.size

  override def getText(interval: Interval): String = wrapped.getText(interval)

  override def LA(i: Int): Int = {
    val la = wrapped.LA(i)
    if (la == 0 || la == IntStream.EOF) la
    else Character.toUpperCase(la)
  }
}

/**
 * The ParseErrorListener converts parse errors into ParseExceptions.
 */
case object ParseErrorListener extends BaseErrorListener {
  override def syntaxError(
      recognizer: Recognizer[_, _],
      offendingSymbol: scala.Any,
      line: Int,
      charPositionInLine: Int,
      msg: String,
      e: RecognitionException): Unit = {
    val start = offendingSymbol match {
      case token: CommonToken =>
        SparkParserUtils.position(token)
      case _ =>
        SparkParserUtils.position(line, charPositionInLine)
    }
    val queryContext = offendingSymbol match {
      case token: Token =>
        originalTokenContext(token, start).getOrElse(ParseException.getQueryContext())
      case _ => ParseException.getQueryContext()
    }
    e match {
      case sre: SparkRecognitionException if sre.errorClass.isDefined =>
        throw new ParseException(
          None,
          start,
          sre.errorClass.get,
          sre.messageParameters,
          queryContext)
      case _ =>
        throw new ParseException(
          command = None,
          start = start,
          errorClass = "PARSE_SYNTAX_ERROR",
          messageParameters = Map("error" -> msg, "hint" -> ""),
          queryContext = queryContext)
    }
  }

  /**
   * When the statement was parsed after a parameter substitution, build a query context that
   * covers the offending token in the original SQL text. A token inside a substituted value maps
   * to the whole parameter marker. Returns None when no value was substituted, so that a
   * statement that was parsed as written keeps the query context of the current origin, or when
   * the mapped range is not a valid range of the original text.
   */
  private def originalTokenContext(token: Token, start: Origin): Option[Array[QueryContext]] = {
    val currentOrigin = CurrentOrigin.get
    currentOrigin.positionMapper.filter(_.hasSubstitutions).flatMap { mapper =>
      val originalStart = mapper.mapToOriginal(token.getStartIndex)
      val originalStop = math.max(originalStart, mapper.mapStopToOriginal(token.getStopIndex))
      val context = SQLQueryContext(
        start.line,
        start.startPosition,
        Some(originalStart),
        Some(originalStop),
        Some(mapper.originalText),
        currentOrigin.objectType,
        currentOrigin.objectName)
      Some(context).filter(_.isValid).map(c => Array[QueryContext](c))
    }
  }
}

/**
 * A [[ParseException]] is an [[SparkException]] that is thrown during the parse process. It
 * contains fields and an extended error message that make reporting and diagnosing errors easier.
 */
class ParseException private (
    val command: Option[String],
    message: String,
    val start: Origin,
    errorClass: Option[String] = None,
    messageParameters: Map[String, String] = Map.empty,
    queryContext: Array[QueryContext] = ParseException.getQueryContext(),
    sqlState: Option[String] = None,
    isMessageRendered: Boolean = false)
    extends AnalysisException(
      message,
      start.line,
      start.startPosition,
      None,
      errorClass,
      messageParameters,
      queryContext,
      sqlState) {

  def this(errorClass: String, messageParameters: Map[String, String], ctx: ParserRuleContext) =
    this(
      Option(SparkParserUtils.command(ctx)),
      SparkThrowableHelper.getMessage(errorClass, messageParameters),
      SparkParserUtils.position(ctx.getStart),
      Some(errorClass),
      messageParameters)

  def this(errorClass: String, ctx: ParserRuleContext) =
    this(errorClass = errorClass, messageParameters = Map.empty, ctx = ctx)

  /** Compose the message through SparkThrowableHelper given errorClass and messageParameters. */
  def this(
      command: Option[String],
      start: Origin,
      errorClass: String,
      messageParameters: Map[String, String]) =
    this(
      command,
      SparkThrowableHelper.getMessage(errorClass, messageParameters),
      start,
      Some(errorClass),
      messageParameters,
      queryContext = ParseException.getQueryContext())

  def this(
      command: Option[String],
      start: Origin,
      errorClass: String,
      messageParameters: Map[String, String],
      queryContext: Array[QueryContext]) =
    this(
      command,
      SparkThrowableHelper.getMessage(errorClass, messageParameters),
      start,
      Some(errorClass),
      messageParameters,
      queryContext)

  override def getMessage: String = if (isMessageRendered) message else composeMessage()

  private def composeMessage(): String = {
    val builder = new StringBuilder
    builder ++= "\n" ++= message
    if (queryContext.nonEmpty) {
      builder ++= "\n"
      queryContext.foreach { ctx =>
        builder ++= ctx.summary()
      }
    } else {
      start match {
        case Origin(Some(l), Some(p), _, _, _, _, _, _, _, _) =>
          builder ++= s" (line $l, pos $p)\n"
          command.foreach { cmd =>
            val (above, below) = cmd.split("\n").splitAt(l)
            builder ++= "\n== SQL ==\n"
            above.foreach(builder ++= _ += '\n')
            builder ++= (0 until p).map(_ => "-").mkString("") ++= "^^^\n"
            below.foreach(builder ++= _ += '\n')
          }
        case _ =>
          command.foreach { cmd =>
            builder ++= "\n== SQL ==\n" ++= cmd
          }
      }
    }
    builder.toString
  }

  def withCommand(cmd: String): ParseException = {
    val cl = getCondition
    val (newCl, params) = if (cl == "PARSE_SYNTAX_ERROR" && cmd.trim().isEmpty) {
      // PARSE_EMPTY_STATEMENT error class overrides the PARSE_SYNTAX_ERROR when cmd is empty
      ("PARSE_EMPTY_STATEMENT", Map.empty[String, String])
    } else {
      (cl, messageParameters)
    }
    new ParseException(Option(cmd), start, newCl, params, queryContext)
  }

  override def getQueryContext: Array[QueryContext] = queryContext

  override def getCondition: String = errorClass.getOrElse {
    throw SparkException.internalError("ParseException shall have an error class.")
  }
}

object ParseException {
  def getQueryContext(): Array[QueryContext] = {
    Some(CurrentOrigin.get.context).collect { case b: SQLQueryContext if b.isValid => b }.toArray
  }

  /**
   * Creates a [[ParseException]] whose `getMessage` returns `renderedMessage` unchanged. The
   * Spark Connect client uses it for a server error that its own definitions cannot render, for
   * example because they lack the condition or the template uses a parameter the server did not
   * send.
   */
  private[sql] def withRenderedMessage(
      renderedMessage: String,
      errorClass: String,
      messageParameters: Map[String, String],
      queryContext: Array[QueryContext],
      sqlState: Option[String]): ParseException =
    new ParseException(
      command = None,
      message = renderedMessage,
      start = Origin(),
      errorClass = Some(errorClass),
      messageParameters = messageParameters,
      queryContext = queryContext,
      sqlState = sqlState,
      isMessageRendered = true)
}

/**
 * The post-processor validates & cleans-up the parse tree during the parse process.
 */
case object PostProcessor extends SqlBaseParserBaseListener {

  /** Throws error message when exiting a explicitly captured wrong identifier rule */
  override def exitErrorIdent(ctx: SqlBaseParser.ErrorIdentContext): Unit = {
    val ident = ctx.getParent.getText

    throw QueryParsingErrors.invalidIdentifierError(ident, ctx)
  }

  /**
   * Throws error message when unquoted identifier contains characters outside a-z, A-Z, 0-9, _
   */
  override def exitUnquotedIdentifier(ctx: SqlBaseParser.UnquotedIdentifierContext): Unit = {
    val ident = ctx.getText
    if (ident.exists(c =>
        !(c >= 'a' && c <= 'z') &&
          !(c >= 'A' && c <= 'Z') &&
          !(c >= '0' && c <= '9') &&
          c != '_')) {
      throw QueryParsingErrors.invalidIdentifierError(ident, ctx)
    }
  }

  /** Remove the back ticks from an Identifier. */
  override def exitQuotedIdentifier(ctx: SqlBaseParser.QuotedIdentifierContext): Unit = {
    if (ctx.BACKQUOTED_IDENTIFIER() != null) {
      replaceTokenByIdentifier(ctx, 1) { token =>
        // Remove the double back ticks in the string.
        token.setText(token.getText.replace("``", "`"))
        token
      }
    } else if (ctx.DOUBLEQUOTED_STRING() != null) {
      replaceTokenByIdentifier(ctx, 1) { token =>
        // Remove the double quotes in the string.
        token.setText(token.getText.replace("\"\"", "\""))
        token
      }
    }
  }

  /** Remove the back ticks from an Identifier. */
  override def exitBackQuotedIdentifier(ctx: SqlBaseParser.BackQuotedIdentifierContext): Unit = {
    replaceTokenByIdentifier(ctx, 1) { token =>
      // Remove the double back ticks in the string.
      token.setText(token.getText.replace("``", "`"))
      token
    }
  }

  /** Treat non-reserved keywords as Identifiers. */
  override def exitNonReserved(ctx: SqlBaseParser.NonReservedContext): Unit = {
    replaceTokenByIdentifier(ctx, 0)(identity)
  }

  private def replaceTokenByIdentifier(ctx: ParserRuleContext, stripMargins: Int)(
      f: CommonToken => CommonToken = identity): Unit = {
    // ANTLR's generated rule methods call `exitRule` from a `finally` block, so this listener also
    // runs while an error such as a StackOverflowError unwinds the parser, and then it can meet
    // two states no normal exit produces. If the error struck between `enterRule` attaching `ctx`
    // to its parent and `consume` attaching its token, `ctx` is attached and childless. If it
    // struck inside this very method, after `removeLastChild` detached `ctx` and before `addChild`
    // attached the replacement token, the parser's current context still points at `ctx`, so the
    // next enclosing rule's `finally` exits `ctx` a second time (and each later one exits an
    // ancestor early, which is harmless while the error propagates). Rewrite only when `ctx` holds
    // its token and the parent still holds `ctx` as its last child, which is the state every
    // normal exit is in; otherwise leave the tree alone and let the original error propagate.
    val parent = ctx.getParent
    val stillAttached = parent != null && parent.getChild(parent.getChildCount - 1) == ctx
    if (ctx.getChildCount > 0 && stillAttached) {
      parent.removeLastChild()
      val token = ctx.getChild(0).getPayload.asInstanceOf[Token]
      val newToken = new CommonToken(
        new org.antlr.v4.runtime.misc.Pair(token.getTokenSource, token.getInputStream),
        SqlBaseParser.IDENTIFIER,
        token.getChannel,
        token.getStartIndex + stripMargins,
        token.getStopIndex - stripMargins)
      parent.addChild(new TerminalNodeImpl(f(newToken)))
    }
  }
}

/**
 * The post-processor checks the unclosed bracketed comment. As the listener that every parse
 * registers, it also counts the `?` tokens that the parse uses as positional parameter markers,
 * see [[positionalParameterMarkerCount]], instead of a listener of its own for that, which would
 * add a listener class to the dispatch of every parse event.
 */
case class UnclosedCommentProcessor(command: String, tokenStream: CommonTokenStream)
    extends SqlBaseParserBaseListener {

  /**
   * The number of `?` tokens that the parse used as positional parameter markers. A parse that
   * uses a `?` in another way, e.g. as the free text of a `SET` command, uses fewer of them than
   * the statement has. A parse can also use every `?` as a marker and still fail, as
   * `SELECT ? FROM t WHERE` does. See [[AbstractParser.executeWithTwoStageStrategy]].
   */
  var positionalParameterMarkerCount: Int = 0

  override def enterEveryRule(ctx: ParserRuleContext): Unit = {
    // The parser enters a rule without a parent when it starts to parse the statement, which it
    // does once in each attempt of a parsing strategy.
    if (ctx.getParent == null) {
      positionalParameterMarkerCount = 0
    }
  }

  override def exitPosParameterLiteral(ctx: SqlBaseParser.PosParameterLiteralContext): Unit = {
    positionalParameterMarkerCount += 1
  }

  override def exitPositionalParameterMarkerRule(
      ctx: SqlBaseParser.PositionalParameterMarkerRuleContext): Unit = {
    positionalParameterMarkerCount += 1
  }

  override def exitSingleDataType(ctx: SqlBaseParser.SingleDataTypeContext): Unit = {
    checkUnclosedComment(tokenStream, command)
  }

  override def exitSingleExpression(ctx: SqlBaseParser.SingleExpressionContext): Unit = {
    checkUnclosedComment(tokenStream, command)
  }

  override def exitSingleTableIdentifier(
      ctx: SqlBaseParser.SingleTableIdentifierContext): Unit = {
    checkUnclosedComment(tokenStream, command)
  }

  override def exitSingleFunctionIdentifier(
      ctx: SqlBaseParser.SingleFunctionIdentifierContext): Unit = {
    checkUnclosedComment(tokenStream, command)
  }

  override def exitSingleMultipartIdentifier(
      ctx: SqlBaseParser.SingleMultipartIdentifierContext): Unit = {
    checkUnclosedComment(tokenStream, command)
  }

  override def exitSingleTableSchema(ctx: SqlBaseParser.SingleTableSchemaContext): Unit = {
    checkUnclosedComment(tokenStream, command)
  }

  override def exitQuery(ctx: SqlBaseParser.QueryContext): Unit = {
    checkUnclosedComment(tokenStream, command)
  }

  override def exitSingleStatement(ctx: SqlBaseParser.SingleStatementContext): Unit = {
    // SET command uses a wildcard to match anything, and we shouldn't parse the comments, e.g.
    // `SET myPath =/a/*`.
    if (!ctx.setResetStatement().isInstanceOf[SqlBaseParser.SetConfigurationContext]) {
      checkUnclosedComment(tokenStream, command)
    }
  }

  override def exitCompoundOrSingleStatement(
      ctx: SqlBaseParser.CompoundOrSingleStatementContext): Unit = {
    // Same as in exitSingleStatement, we shouldn't parse the comments in SET command.
    if (Option(ctx.singleStatement()).forall(
        !_.setResetStatement().isInstanceOf[SqlBaseParser.SetConfigurationContext])) {
      checkUnclosedComment(tokenStream, command)
    }
  }

  override def exitSingleCompoundStatement(
      ctx: SqlBaseParser.SingleCompoundStatementContext): Unit = {
    checkUnclosedComment(tokenStream, command)
  }

  /** check `has_unclosed_bracketed_comment` to find out the unclosed bracketed comment. */
  private def checkUnclosedComment(tokenStream: CommonTokenStream, command: String) = {
    assert(tokenStream.getTokenSource.isInstanceOf[SqlBaseLexer])
    val lexer = tokenStream.getTokenSource.asInstanceOf[SqlBaseLexer]
    if (lexer.has_unclosed_bracketed_comment) {
      // The last token is 'EOF' and the penultimate is unclosed bracketed comment
      val failedToken = tokenStream.get(tokenStream.size() - 2)
      assert(failedToken.getType() == SqlBaseParser.BRACKETED_COMMENT)
      val position =
        Origin(Option(failedToken.getLine), Option(failedToken.getCharPositionInLine))
      throw QueryParsingErrors.unclosedBracketedCommentError(
        command = command,
        start = Origin(Option(failedToken.getStartIndex)),
        stop = Origin(Option(failedToken.getStopIndex)))
    }
  }
}

object DataTypeParser extends AbstractParser {
  override protected def astBuilder: DataTypeAstBuilder = new DataTypeAstBuilder {
    // DataTypeParser only parses data types, not full SQL.
    // Multi-part identifiers should not appear in IDENTIFIER() within type definitions.
    override protected def parseMultipartIdentifier(identifier: String): Seq[String] = {
      throw SparkException.internalError(
        "DataTypeParser does not support multi-part identifiers in IDENTIFIER(). " +
          s"Attempted to parse: $identifier")
    }
  }
}

object AbstractParser extends Logging {
  // Approximation based on experiments. Used to estimate the size of the DFA cache for the
  // `parserDfaCacheFlushRatio` threshold.
  final val BYTES_PER_DFA_STATE = 9700

  private val DRIVER_MEMORY = Runtime.getRuntime.maxMemory()

  /**
   * Runs `body`, which parses `text`, under an origin whose position mapper, if any, belongs to
   * `text`.
   *
   * A parse that runs under the origin of another statement, such as the nested parse of an
   * `IDENTIFIER` string or a `spark.sql` call made by code that runs while a parameterized
   * statement is being processed, must not map its own positions through that statement's mapper.
   * If the current origin carries a mapper whose substituted text is a different string, `body`
   * runs under the current origin in original SQL coordinates, without the mapper: start through
   * `mapToOriginal`, the inclusive stop through `mapStopToOriginal`, and the original text.
   * Errors then refer to the enclosing node of the original SQL, as for any nested parse.
   * Otherwise `body` runs unchanged, in particular the parse of the mapper's own substituted
   * text.
   */
  private[sql] def withOriginOfText[T](text: String)(body: => T): T = {
    val currentOrigin = CurrentOrigin.get
    currentOrigin.positionMapper match {
      case Some(mapper) if mapper.substitutedText != text =>
        val originalOrigin = currentOrigin.copy(
          startIndex = currentOrigin.startIndex.map(mapper.mapToOriginal),
          stopIndex = currentOrigin.stopIndex.map(mapper.mapStopToOriginal),
          sqlText = Some(mapper.originalText),
          positionMapper = None)
        CurrentOrigin.withOrigin(originalOrigin)(body)
      case _ => body
    }
  }

  /**
   * Configures an ANTLR SqlBaseParser with the standard Spark SQL settings. This ensures all
   * parsers (main parser, identifier parser, parameter substitution parser) use identical ANTLR
   * configuration to prevent drift and inconsistencies.
   *
   * @param parser
   *   The SqlBaseParser to configure
   * @param command
   *   The SQL command being parsed (for error listeners)
   * @param tokenStream
   *   The token stream (for unclosed comment detection)
   * @param conf
   *   The configuration to use for parser settings
   */
  def configureParser(
      parser: SqlBaseParser,
      command: String,
      tokenStream: CommonTokenStream,
      conf: SqlApiConf): Unit = {
    // Install managed caches if enabled.
    if (conf.manageParserCaches) installCaches(parser)

    // Configure parse listeners.
    parser.addParseListener(PostProcessor)
    parser.addParseListener(UnclosedCommentProcessor(command, tokenStream))

    // Configure error listeners.
    parser.removeErrorListeners()
    parser.addErrorListener(ParseErrorListener)

    // Configure parser behavior settings.
    parser.legacy_setops_precedence_enabled = conf.setOpsPrecedenceEnforced
    parser.legacy_exponent_literal_as_decimal_enabled = conf.exponentLiteralAsDecimalEnabled
    parser.SQL_standard_keyword_behavior = conf.enforceReservedKeywords
    parser.double_quoted_identifiers = conf.doubleQuotedIdentifiers
    parser.parameter_substitution_enabled = !conf.legacyParameterSubstitutionConstantsOnly
    parser.legacy_identifier_clause_only = conf.legacyIdentifierClauseOnly
    parser.single_character_pipe_operator_enabled = conf.singleCharacterPipeOperatorEnabled
    parser.file_type_enabled = conf.isFileTypeEnabled
    parser.optional_references_enabled = conf.optionalReferencesEnabled
  }

  /**
   * Executes a parsing operation using the standard two-stage parsing strategy. This ensures
   * consistent error handling and performance optimization across all parsers.
   *
   * If optional references (`x?`) are enabled, the operation is executed again with optional
   * references if it fails without using every `?` as a positional parameter marker, or if it
   * succeeds but stops before a `?` it did not parse, see [[restartWithOptionalReferences]].
   *
   * @param parser
   *   The configured SqlBaseParser to use
   * @param tokenStream
   *   The token stream (for rewinding on retry)
   * @param parseOperation
   *   The parsing operation to execute
   * @return
   *   The result of the parsing operation
   */
  def executeWithTwoStageStrategy[T](
      parser: SqlBaseParser,
      tokenStream: CommonTokenStream,
      parseOperation: SqlBaseParser => T): T = {
    if (!parser.optional_references_enabled) {
      executeWithSllThenLl(parser, tokenStream, parseOperation)
    } else {
      val result = Try(executeWithSllThenLl(parser, tokenStream, parseOperation))
      val hasOtherQuestion = result match {
        case Success(_) =>
          // A rule that does not end at the end of the statement stops before a `?` that it
          // cannot parse, see `spark.sql.legacy.parseQueryWithoutEof`. A `?` that a successful
          // operation does parse stays what it is, including in the free text of commands such
          // as `SET key=a?b`.
          tokenStream.LA(1) != Token.EOF &&
          questions(tokenStream).exists(_.getTokenIndex >= tokenStream.index())
        case Failure(_) =>
          // The statement has a syntax error at a `?`, or before it, or a rule that accepts any
          // tokens such as `SET .*?` parsed the `?` of a statement that is then not valid.
          positionalParameterMarkerCount(parser) < questions(tokenStream).length
      }
      if (hasOtherQuestion && restartWithOptionalReferences(parser, tokenStream)) {
        executeWithSllThenLl(parser, tokenStream, parseOperation)
      } else {
        result.get
      }
    }
  }

  /** The number of positional parameter markers that the last parse of `parser` used. */
  private[parser] def positionalParameterMarkerCount(parser: SqlBaseParser): Int = {
    parser.getParseListeners.asScala
      .collectFirst { case processor: UnclosedCommentProcessor =>
        processor.positionalParameterMarkerCount
      }
      .getOrElse {
        throw SparkException.internalError("The parser has no UnclosedCommentProcessor.")
      }
  }

  /**
   * Prepares `parser` to parse the statement of `tokenStream` again with optional references
   * (`x?`), where a `?` after a name part of a reference marks that name part as optional.
   * Returns false if optional references are disabled or the statement has no `?`. The parser is
   * then not prepared to parse the statement again.
   *
   * A statement is parsed without optional references first, where a `?` is a positional
   * parameter marker. It is parsed with them only if that fails, or does not reach a `?`, so a
   * statement that is valid without optional references keeps its meaning. For example, the `?`
   * of `c IN (SELECT ?)` stays a parameter marker. With optional references, `select?` could also
   * be a reference to a column named `select`.
   */
  private[parser] def restartWithOptionalReferences(
      parser: SqlBaseParser,
      tokenStream: CommonTokenStream): Boolean = {
    val questionTokens = if (parser.optional_references_enabled) questions(tokenStream) else Nil
    questionTokens.foreach {
      _.asInstanceOf[WritableToken].setType(SqlBaseParser.QUESTION_WITH_OPTIONAL_REFERENCES)
    }
    if (questionTokens.nonEmpty) {
      tokenStream.seek(0)
      parser.reset()
    }
    questionTokens.nonEmpty
  }

  /**
   * Returns true if [[restartWithOptionalReferences]] prepared the statement of `tokenStream` for
   * optional references.
   */
  private[parser] def parsedWithOptionalReferences(tokenStream: CommonTokenStream): Boolean = {
    tokenStream.fill()
    tokenStream.getTokens.asScala.exists(
      _.getType == SqlBaseParser.QUESTION_WITH_OPTIONAL_REFERENCES)
  }

  /**
   * Returns the `?` tokens of the statement of `tokenStream` that were not prepared for optional
   * references by [[restartWithOptionalReferences]].
   */
  private[parser] def questions(tokenStream: CommonTokenStream): Seq[Token] = {
    tokenStream.fill()
    tokenStream.getTokens.asScala.filter(_.getType == SqlBaseParser.QUESTION).toSeq
  }

  private def executeWithSllThenLl[T](
      parser: SqlBaseParser,
      tokenStream: CommonTokenStream,
      parseOperation: SqlBaseParser => T): T = {
    try {
      // First attempt: SLL mode with bail error strategy.
      parser.setErrorHandler(new SparkParserBailErrorStrategy())
      parser.getInterpreter.setPredictionMode(PredictionMode.SLL)
      parseOperation(parser)
    } catch {
      case e: ParseCancellationException =>
        // Second attempt: LL mode with full error strategy.
        tokenStream.seek(0) // rewind input stream
        parser.reset()
        parser.setErrorHandler(new SparkParserErrorStrategy())
        parser.getInterpreter.setPredictionMode(PredictionMode.LL)
        parseOperation(parser)
    }
  }

  private case class AntlrCaches(atn: ATN) {
    private[parser] val predictionContextCache: PredictionContextCache =
      new PredictionContextCache
    private[parser] val decisionToDFACache: Array[DFA] = AntlrCaches.makeDecisionToDFACache(atn)

    def installManagedParserCaches(parser: SqlBaseParser): Unit = {
      parser.setInterpreter(
        new ParserATNSimulator(parser, atn, decisionToDFACache, predictionContextCache))
    }
  }

  private object AntlrCaches {
    private def makeDecisionToDFACache(atn: ATN): Array[DFA] = {
      val decisionToDFA = new Array[DFA](atn.getNumberOfDecisions)
      for (i <- 0 until atn.getNumberOfDecisions) {
        decisionToDFA(i) = new DFA(atn.getDecisionState(i), i)
      }
      decisionToDFA
    }
  }

  private val parserCaches = new AtomicReference[AntlrCaches](AntlrCaches(SqlBaseParser._ATN))

  private var numDFACacheStates: Long = 0
  def getDFACacheNumStates: Long = numDFACacheStates

  /**
   * Returns the number of DFA states in the DFA cache.
   *
   * DFA states empirically consume about `BYTES_PER_DFA_STATE` bytes of memory each.
   */
  private def computeDFACacheNumStates: Long = {
    parserCaches.get().decisionToDFACache.map(_.states.size).sum
  }

  /**
   * Install the managed parser caches into the given parser. Configuring the parser to use the
   * managed `AntlrCaches` enables us to manage the size of the cache and clear it when required
   * as the parser caches are unbounded by default.
   *
   * This method should be called before parsing any input.
   */
  private[parser] def installCaches(parser: SqlBaseParser): Unit = {
    parserCaches.get().installManagedParserCaches(parser)
  }

  /**
   * Drop the existing parser caches and create a new one.
   *
   * ANTLR retains caches in its parser that are never released. This speeds up parsing of future
   * input, but it can consume a lot of memory depending on the input seen so far.
   *
   * This method provides a mechanism to free the retained caches, which can be useful after
   * parsing very large SQL inputs, especially if those large inputs are unlikely to be similar to
   * future inputs seen by the driver.
   */
  private[parser] def clearParserCaches(parser: SqlBaseParser): Unit = {
    parserCaches.set(AntlrCaches(SqlBaseParser._ATN))
    logInfo(log"ANTLR parser caches cleared")
    numDFACacheStates = 0
    installCaches(parser)
  }

  /**
   * Check cache size and config values to determine if we should clear the parser caches. Also
   * logs the current cache size and the delta since the last check. This method should be called
   * after parsing each input.
   */
  private[parser] def maybeClearParserCaches(parser: SqlBaseParser, conf: SqlApiConf): Unit = {
    if (!conf.manageParserCaches) {
      return
    }

    val numDFACacheStatesCurrent: Long = computeDFACacheNumStates
    val numDFACacheStatesDelta = numDFACacheStatesCurrent - numDFACacheStates
    numDFACacheStates = numDFACacheStatesCurrent
    logInfo(
      log"EXPERIMENTAL: Query cached " +
        log"${MDC(LogKeys.ANTLR_DFA_CACHE_DELTA, numDFACacheStatesDelta)} " +
        log"DFA states in the parser. Total cached DFA states: " +
        log"${MDC(LogKeys.ANTLR_DFA_CACHE_SIZE, numDFACacheStatesCurrent)}." +
        log"Driver memory: ${MDC(LogKeys.DRIVER_JVM_MEMORY, DRIVER_MEMORY)}.")

    val staticThresholdExceeded = 0 <= conf.parserDfaCacheFlushThreshold &&
      conf.parserDfaCacheFlushThreshold <= numDFACacheStatesCurrent

    val estCacheBytes: Long = numDFACacheStatesCurrent * BYTES_PER_DFA_STATE
    if (estCacheBytes < 0) {
      logWarning(log"Estimated cache size is negative, likely due to an integer overflow.")
    }
    val dynamicThresholdExceeded = 0 <= conf.parserDfaCacheFlushRatio &&
      conf.parserDfaCacheFlushRatio * DRIVER_MEMORY / 100 <= estCacheBytes

    if (staticThresholdExceeded || dynamicThresholdExceeded) {
      AbstractParser.clearParserCaches(parser)
    }
  }
}
