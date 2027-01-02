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

package org.apache.spark.sql.catalyst.expressions

import java.lang.{StringBuilder => JStringBuilder}
import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.regex.{Matcher, Pattern, PatternSyntaxException}

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.commons.text.StringEscapeUtils

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.trees.BinaryLike
import org.apache.spark.sql.catalyst.trees.TreePattern.{LIKE_FAMLIY, REGEXP_EXTRACT_FAMILY, REGEXP_REPLACE, RLIKE, TreePattern}
import org.apache.spark.sql.catalyst.util.{CollationSupport, GenericArrayData, StringUtils}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.{StringTypeBinaryLcase, StringTypeWithCollation}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.{Platform, UTF8StringBuilder}
import org.apache.spark.unsafe.types.UTF8String

abstract class StringRegexExpression extends BinaryExpression
  with ImplicitCastInputTypes with Predicate {
  override def nullIntolerant: Boolean = true
  def escape(v: String): String
  def matches(regex: Pattern, str: String): Boolean

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeBinaryLcase, StringTypeWithCollation)

  final lazy val collationId: Int = left.dataType.asInstanceOf[StringType].collationId
  final lazy val collationRegexFlags: Int = CollationSupport.collationAwareRegexFlags(collationId)

  // try cache foldable pattern
  private lazy val cache: Pattern = right match {
    case p: Expression if p.foldable =>
      compile(p.eval().asInstanceOf[UTF8String].toString)
    case _ => null
  }

  protected def compile(str: String): Pattern = if (str == null) {
    null
  } else {
    // Let it raise exception if couldn't compile the regex string
    try {
      Pattern.compile(escape(str), collationRegexFlags)
    } catch {
      case e: PatternSyntaxException =>
        throw QueryExecutionErrors.invalidPatternError(prettyName, e.getPattern, e)
    }
  }

  protected def pattern(str: String) = if (cache == null) compile(str) else cache

  protected override def nullSafeEval(input1: Any, input2: Any): Any = {
    val regex = pattern(input2.asInstanceOf[UTF8String].toString)
    if (regex == null) {
      null
    } else {
      matches(regex, input1.asInstanceOf[UTF8String].toString)
    }
  }

  override def expensive: Boolean = hasExpensiveChild || _expensivePattern

  // Heuristic, not designed to be perfect. A pattern that is not foldable is compiled for every
  // row; a foldable one is left to `isExpensivePattern`. Like `ConstantFolding`, evaluate a fresh
  // copy so that a stateful pattern keeps its state.
  private lazy val _expensivePattern = !right.foldable || {
    try {
      val str = right.freshCopyIfContainsStatefulExpression().eval()
      str != null && isExpensivePattern(str.toString)
    } catch {
      // E.g. a pattern that `ConstantFolding` left in a conditional branch because it throws.
      case NonFatal(_) => true
    }
  }

  /** Whether matching against the constant pattern `str` is likely to be expensive. */
  protected def isExpensivePattern(str: String): Boolean = true
}

private[catalyst] object StringRegexExpression {
  /**
   * Whether matching `regex` is likely to be expensive. A failed match tries every combination of
   * the lengths that its repeating quantifiers take, so each one costs a factor of the input
   * length. `find` also tries every start position, which costs one more factor unless the regex
   * is anchored at the start. So two quantifiers are expensive, and three when the regex is
   * anchored or must match the whole input, as the one a LIKE pattern becomes. Repeating a group
   * that holds a quantifier or an alternation multiplies the factors, so it is always expensive.
   *
   * @param matchesWhole whether `regex` must match the whole input rather than be found in it.
   */
  def isExpensiveRegex(regex: String, matchesWhole: Boolean): Boolean = {
    val (quantifiers, topLevelAlternation) = scanQuantifiers(regex)
    val anchored = matchesWhole || (!topLevelAlternation && startsWithAnchor(regex))
    quantifiers >= (if (anchored) 3 else 2)
  }

  // Leading inline flags, e.g. `(?i)` or `(?s-m)`.
  private val leadingFlags = """(?:\(\?[a-zA-Z]*(?:-[a-zA-Z]*)?\))*""".r

  // `^` or `\A`, unless a quantifier may make it optional.
  private val leadingAnchor = """(?:\^|\\A)(?![?*{])""".r

  // Whether `regex` starts with `^` or `\A`. A leading flag that mentions MULTILINE, under which
  // `^` also matches after every line terminator, makes it not anchored.
  private def startsWithAnchor(regex: String): Boolean = {
    val flags = leadingFlags.findPrefixOf(regex).getOrElse("")
    val rest = regex.substring(flags.length)
    !flags.contains('m') && leadingAnchor.findPrefixOf(rest).isDefined
  }

  // An inline flag, e.g. `(?x)` or `(?ix:`, that turns on COMMENTS mode, which lets whitespace
  // and comments separate a group from its quantifier.
  private val commentsFlag = Pattern.compile("""\(\?[a-zA-Z]*x""")

  // The product of the choices of the uncounted ranges that makes them count as one quantifier.
  private val smallRangesLimit = 32

  /**
   * Counts the repeating quantifiers (`*`, `+`, `?` and `{n,m}`) in a regex that can backtrack,
   * and tells whether the regex has a `|` outside any group. Escaped characters, quoted text,
   * character classes and the braces of `\p{..}`, `\x{..}` and `\N{..}` are skipped. The
   * alternatives of a `|` outside any group are tried one after another, so each is counted on its
   * own and the largest count is returned. These quantifiers are not counted:
   *  - a possessive one, which never backtracks;
   *  - one that ends the regex or an alternative of it, possibly inside groups that end there too,
   *    which a failed match never backtracks into;
   *  - `?` and a `{n,m}` that spans fewer than 10, which add a small factor. The choices of such
   *    quantifiers, and of groups that hold a `|`, multiply, so they count as one quantifier each
   *    time their product reaches 32.
   * A repetition of at least 100, which adds its length to every attempt even when it cannot
   * backtrack, and a backreference, which compares as many characters as its group holds, count
   * as one quantifier each, unless they end the regex or an alternative of it.
   * The count is `Int.MaxValue` for a repeated group that holds a quantifier that can backtrack or
   * a `|`, for a regex in COMMENTS mode, and for a `[` that is never closed, since the scan cannot
   * follow them.
   *
   * A streaming query pins `SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION` in its checkpoint, since
   * a pattern that turns cheap can move a filter below a stateful operator. So a change that makes
   * any pattern cheaper needs a new version of the estimate, and the old one has to be kept.
   */
  private def scanQuantifiers(regex: String): (Int, Boolean) = {
    // The largest count of the alternatives before the current one.
    var maxCount = 0
    var count = 0
    var smallRanges = 1
    var classDepth = 0
    var topLevelAlternation = false
    // Whether each open group holds a choice that a repetition of it would multiply, innermost
    // first.
    var groups = List.empty[Boolean]
    var i = 0
    def markGroup(): Unit = groups = groups match {
      case _ :: outer => true :: outer
      case Nil => Nil
    }
    // Whether nothing but the closing `)` of open groups comes between `j` and the end of the
    // regex or a `|` outside any group.
    def endsAlternative(j: Int): Boolean = {
      var end = j
      var open = groups
      while (end < regex.length && open.nonEmpty && regex.charAt(end) == ')') {
        end += 1
        open = open.tail
      }
      end == regex.length || (open.isEmpty && regex.charAt(end) == '|')
    }
    // Adds a choice among `n` to the product, which counts as one quantifier when it gets large.
    def addChoices(n: Int): Unit = {
      smallRanges *= n
      if (smallRanges >= smallRangesLimit) {
        count += 1
        smallRanges = 1
      }
    }
    // Handles the quantifier that ends at `i`, which repeats its operand `min` to `max` times,
    // and moves `i` past its modifier.
    def quantifier(min: Int, max: Int): Unit = {
      val possessive = regex.startsWith("+", i + 1)
      if (possessive || regex.startsWith("?", i + 1)) i += 1
      if (!endsAlternative(i + 1)) {
        if (!possessive && max - min >= 10) {
          markGroup()
          count += 1
        } else {
          if (!possessive && max > min) {
            markGroup()
            addChoices(max - min + 1)
          }
          if (min >= 100) count += 1
        }
      }
    }
    while (i < regex.length) {
      regex.charAt(i) match {
        case '\\' if i + 1 < regex.length =>
          i += 1
          regex.charAt(i) match {
            case 'Q' =>
              val end = regex.indexOf("\\E", i)
              i = if (end < 0) regex.length else end + 1
            // `\cX` is a control character, and `X` may be `[`.
            case 'c' => i += 1
            case c if ((c >= '1' && c <= '9') || c == 'k') && classDepth == 0 &&
                !endsAlternative(i + 1) =>
              count += 1
            case c if "pPxN".indexOf(c) >= 0 &&
                i + 1 < regex.length && regex.charAt(i + 1) == '{' =>
              val end = regex.indexOf('}', i)
              i = if (end < 0) regex.length else end
            case _ =>
          }
        case '[' =>
          classDepth += 1
          // A `]` right after `[` or `[^` is a literal.
          if (i + 1 < regex.length && regex.charAt(i + 1) == '^') i += 1
          if (i + 1 < regex.length && regex.charAt(i + 1) == ']') i += 1
        case ']' if classDepth > 0 => classDepth -= 1
        case _ if classDepth > 0 =>
        case '(' =>
          if (regex.startsWith("(?", i)) {
            if (matcherAt(commentsFlag, regex, i).lookingAt()) {
              return (Int.MaxValue, topLevelAlternation)
            }
            // The `?` of `(?:`, `(?=`, `(?<name>` or `(?i)` is not a quantifier.
            i += 1
          }
          groups = false :: groups
        case ')' if groups.nonEmpty =>
          val holdsChoice = groups.head
          groups = groups.tail
          if (holdsChoice) {
            if (repeats(regex, i + 1)) return (Int.MaxValue, topLevelAlternation)
            markGroup()
          }
        case '|' if groups.isEmpty =>
          topLevelAlternation = true
          maxCount = math.max(maxCount, count)
          count = 0
          smallRanges = 1
        case '|' =>
          // A group adds one factor, however many alternatives it has.
          if (!groups.head) addChoices(2)
          markGroup()
        case '*' => quantifier(0, Int.MaxValue)
        case '+' => quantifier(1, Int.MaxValue)
        case '?' => quantifier(0, 1)
        case '{' =>
          bounds(regex, i).foreach { case (end, min, max) =>
            i = end
            quantifier(min, max)
          }
        case _ =>
      }
      i += 1
    }
    (if (classDepth > 0) Int.MaxValue else math.max(maxCount, count), topLevelAlternation)
  }

  // Whether a quantifier that can repeat its operand more than once starts at `i`.
  private def repeats(regex: String, i: Int): Boolean = i < regex.length && {
    regex.charAt(i) match {
      case '*' | '+' => true
      case '{' => bounds(regex, i).exists(_._3 >= 2)
      // `Pattern` removes an empty quote before it parses the regex.
      case '\\' if regex.startsWith("\\Q\\E", i) => repeats(regex, i + 4)
      case _ => false
    }
  }

  // A matcher of `p` over `regex` from `start`, which does not copy the rest of `regex`.
  private def matcherAt(p: Pattern, regex: String, start: Int): Matcher =
    p.matcher(regex).region(start, regex.length)

  private val repetition = Pattern.compile("""\{(\d+)(?:,(\d*))?\}""")

  // Parses the `{n}`, `{n,}` or `{n,m}` at `start` into its closing index and its bounds, with
  // `Int.MaxValue` as the upper bound of `{n,}`.
  private def bounds(regex: String, start: Int): Option[(Int, Int, Int)] = {
    val m = matcherAt(repetition, regex, start)
    Option.when(m.lookingAt()) {
      def toInt(s: String): Int = s.toIntOption.getOrElse(Int.MaxValue)
      val min = toInt(m.group(1))
      val max = Option(m.group(2)).map(s => if (s.isEmpty) Int.MaxValue else toInt(s))
      (m.end - 1, min, max.getOrElse(min))
    }
  }

  def expressionToEscapeChar(e: Expression): Char = e match {
    case StringLiteral(v) if v.length == 1 => v.charAt(0)
    case _ => throw QueryCompilationErrors.invalidEscapeChar(e)
  }
}

// scalastyle:off line.contains.tab line.size.limit
/**
 * Simple RegEx pattern matching function
 */
@ExpressionDescription(
  usage = "str _FUNC_ pattern[ ESCAPE escape] - Returns true if str matches `pattern` with " +
    "`escape`, null if any arguments are null, false otherwise.",
  arguments = """
    Arguments:
      * str - a string expression
        An expression that evaluates to a string.
      * pattern - a string expression. The pattern is a string which is matched literally, with
          exception to the following special symbols:<br><br>
          _ matches any one character in the input (similar to . in posix regular expressions)\
          % matches zero or more characters in the input (similar to .* in posix regular
          expressions)<br><br>
          Since Spark 2.0, string literals are unescaped in our SQL parser, see the unescaping
          rules at <a href="https://spark.apache.org/docs/latest/sql-ref-literals.html#string-literal">String Literal</a>.
          For example, in order to match "\abc", the pattern should be "\\abc".<br><br>
          When SQL config 'spark.sql.parser.escapedStringLiterals' is enabled, it falls back
          to Spark 1.6 behavior regarding string literal parsing. For example, if the config is
          enabled, the pattern to match "\abc" should be "\abc".<br><br>
          It's recommended to use a raw string literal (with the `r` prefix) to avoid escaping
          special characters in the pattern string if exists.
        An expression that evaluates to a string.
      * escape - an character added since Spark 3.0. The default escape character is the '\'.
          If an escape character precedes a special symbol or another escape character, the
          following character is matched literally. It is invalid to escape any other character.
        An expression that evaluates to a string. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('Spark', '_park');
      true
      > SELECT '\\abc' AS S, S _FUNC_ r'\\abc', S _FUNC_ '\\\\abc';
      \abc	true	true
      > SET spark.sql.parser.escapedStringLiterals=true;
      spark.sql.parser.escapedStringLiterals	true
      > SELECT '%SystemDrive%\Users\John' _FUNC_ '\%SystemDrive\%\\Users%';
      true
      > SET spark.sql.parser.escapedStringLiterals=false;
      spark.sql.parser.escapedStringLiterals	false
      > SELECT '%SystemDrive%\\Users\\John' _FUNC_ r'%SystemDrive%\\Users%';
      true
      > SELECT '%SystemDrive%/Users/John' _FUNC_ '/%SystemDrive/%//Users%' ESCAPE '/';
      true
  """,
  note = """
    Use RLIKE to match with standard regular expressions.
  """,
  since = "1.0.0",
  group = "predicate_funcs")
// scalastyle:on line.contains.tab line.size.limit
case class Like(left: Expression, right: Expression, escapeChar: Char)
  extends StringRegexExpression {

  def this(left: Expression, right: Expression) = this(left, right, '\\')

  def this(left: Expression, right: Expression, escapeChar: Expression) =
    this(left, right, StringRegexExpression.expressionToEscapeChar(escapeChar))

  override def escape(v: String): String = StringUtils.escapeLikeRegex(v, escapeChar)

  override def matches(regex: Pattern, str: String): Boolean = regex.matcher(str).matches()

  // Each `%` becomes a `.*`. `LikeSimplification` rewrites most patterns with fewer than three.
  override protected def isExpensivePattern(str: String): Boolean =
    StringRegexExpression.isExpensiveRegex(escape(str), matchesWhole = true)

  // The (min, max) number of UTF-8 bytes of a string that a foldable pattern can match. A string
  // outside of it is rejected without decoding it and running the regex.
  private lazy val byteLengthBounds: (Int, Int) = ExprUtils.tryEvalFoldable(right) match {
    case Some(p: UTF8String) => likeByteLengthBounds(p.toString)
    case _ => (0, Int.MaxValue)
  }

  /**
   * Returns the (min, max) number of UTF-8 bytes of a string that matches `pattern`, with
   * `Int.MaxValue` as max when there is no upper bound. Each `_` and each literal character
   * matches one code point. Under UTF8_BINARY a literal matches its own encoding, except that
   * U+FFFD also matches the 1 to 3 invalid bytes that `UTF8String.toString` decodes to it. Under
   * UTF8_LCASE a literal may match a code point of another width, e.g. `k` matches the 3-byte
   * Kelvin sign, so it is taken as 1 to 4 bytes. There are no bounds for other collations or for
   * an invalid escape, which is left to `escape` to report.
   */
  private def likeByteLengthBounds(pattern: String): (Int, Int) = {
    val stringType = left.dataType.asInstanceOf[StringType]
    val binary = stringType.isUTF8BinaryCollation
    if (!binary && !stringType.isUTF8LcaseCollation) return (0, Int.MaxValue)
    var min = 0L
    var max = 0L
    var hasPercent = false
    def addLiteral(c: Int): Unit = {
      if (!binary) {
        min += 1
        max += 4
      } else if (c == 0xFFFD) {
        min += 1
        max += 3
      } else {
        val width = if (c < 0x80) 1 else if (c < 0x800) 2 else if (c < 0x10000) 3 else 4
        min += width
        max += width
      }
    }
    // Follows the escape handling of `StringUtils.escapeLikeRegex`.
    val in = pattern.codePoints().iterator()
    while (in.hasNext) {
      in.nextInt() match {
        case e if e == escapeChar =>
          if (!in.hasNext) return (0, Int.MaxValue)
          val c = in.nextInt()
          if (c != '_' && c != '%' && c != escapeChar) return (0, Int.MaxValue)
          addLiteral(c)
        case '_' =>
          min += 1
          max += 4
        case '%' => hasPercent = true
        case c => addLiteral(c)
      }
    }
    (math.min(min, Int.MaxValue).toInt,
      if (hasPercent || max > Int.MaxValue) Int.MaxValue else max.toInt)
  }

  protected override def nullSafeEval(input1: Any, input2: Any): Any = {
    val numBytes = input1.asInstanceOf[UTF8String].numBytes()
    if (numBytes < byteLengthBounds._1 || numBytes > byteLengthBounds._2) {
      false
    } else {
      super.nullSafeEval(input1, input2)
    }
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(LIKE_FAMLIY)

  override def toString: String = {
    val escapeSuffix = if (escapeChar == '\\') "" else s" ESCAPE '$escapeChar'"
    s"$left ${prettyName.toUpperCase(Locale.ROOT)} $right" + escapeSuffix
  }

  override def sql: String = {
    val escapeSuffix = if (escapeChar == '\\') "" else s" ESCAPE ${Literal(escapeChar).sql}"
    s"${left.sql} ${prettyName.toUpperCase(Locale.ROOT)} ${right.sql}" + escapeSuffix
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val patternClass = classOf[Pattern].getName
    val escapeFunc = StringUtils.getClass.getName.stripSuffix("$") + ".escapeLikeRegex"

    val foldablePattern = ExprUtils.tryEvalFoldable(right)
    if (foldablePattern.isDefined) {
      val rVal = foldablePattern.get
      if (rVal != null) {
        val regexStr =
          StringEscapeUtils.escapeJava(escape(rVal.asInstanceOf[UTF8String].toString()))
        val pattern = ctx.addMutableState(patternClass, "patternLike",
          v =>
            s"""$v = $patternClass.compile("$regexStr", $collationRegexFlags);""".stripMargin)

        // We don't use nullSafeCodeGen here because we don't want to re-evaluate right again.
        val eval = left.genCode(ctx)
        val (minBytes, maxBytes) = byteLengthBounds
        val matches = (Option.when(minBytes > 0)(s"${eval.value}.numBytes() >= $minBytes") ++
          Option.when(maxBytes < Int.MaxValue)(s"${eval.value}.numBytes() <= $maxBytes") ++
          Seq(s"$pattern.matcher(${eval.value}.toString()).matches()")).mkString(" && ")
        ev.copy(code = code"""
          ${eval.code}
          boolean ${ev.isNull} = ${eval.isNull};
          ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
          if (!${ev.isNull}) {
            ${ev.value} = $matches;
          }
        """)
      } else {
        ev.copy(code = code"""
          boolean ${ev.isNull} = true;
          ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        """)
      }
    } else {
      val pattern = ctx.freshName("pattern")
      val rightStr = ctx.freshName("rightStr")
      // We need to escape the escapeChar to make sure the generated code is valid.
      // Otherwise we'll hit org.codehaus.commons.compiler.CompileException.
      val escapedEscapeChar = StringEscapeUtils.escapeJava(escapeChar.toString)
      nullSafeCodeGen(ctx, ev, (eval1, eval2) => {
        s"""
          String $rightStr = $eval2.toString();
          $patternClass $pattern = $patternClass.compile(
            $escapeFunc($rightStr, '$escapedEscapeChar'), $collationRegexFlags);
          ${ev.value} = $pattern.matcher($eval1.toString()).matches();
        """
      })
    }
  }

  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Like =
    copy(left = newLeft, right = newRight)
}

// scalastyle:off line.contains.tab line.size.limit
/**
 * Simple RegEx case-insensitive pattern matching function
 */
@ExpressionDescription(
  usage = "str _FUNC_ pattern[ ESCAPE escape] - Returns true if str matches `pattern` with " +
    "`escape` case-insensitively, null if any arguments are null, false otherwise.",
  arguments = """
    Arguments:
      * str - a string expression
        An expression that evaluates to a string.
      * pattern - a string expression. The pattern is a string which is matched literally and
          case-insensitively, with exception to the following special symbols:<br><br>
          _ matches any one character in the input (similar to . in posix regular expressions)<br><br>
          % matches zero or more characters in the input (similar to .* in posix regular
          expressions)<br><br>
          Since Spark 2.0, string literals are unescaped in our SQL parser, see the unescaping
          rules at <a href="https://spark.apache.org/docs/latest/sql-ref-literals.html#string-literal">String Literal</a>.
          For example, in order to match "\abc", the pattern should be "\\abc".<br><br>
          When SQL config 'spark.sql.parser.escapedStringLiterals' is enabled, it falls back
          to Spark 1.6 behavior regarding string literal parsing. For example, if the config is
          enabled, the pattern to match "\abc" should be "\abc".<br><br>
          It's recommended to use a raw string literal (with the `r` prefix) to avoid escaping
          special characters in the pattern string if exists.
        An expression that evaluates to a string.
      * escape - an character added since Spark 3.0. The default escape character is the '\'.
          If an escape character precedes a special symbol or another escape character, the
          following character is matched literally. It is invalid to escape any other character.
        An expression that evaluates to a string. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('Spark', '_Park');
      true
      > SELECT '\\abc' AS S, S _FUNC_ r'\\abc', S _FUNC_ '\\\\abc';
      \abc	true	true
      > SET spark.sql.parser.escapedStringLiterals=true;
      spark.sql.parser.escapedStringLiterals	true
      > SELECT '%SystemDrive%\Users\John' _FUNC_ '\%SystemDrive\%\\users%';
      true
      > SET spark.sql.parser.escapedStringLiterals=false;
      spark.sql.parser.escapedStringLiterals	false
      > SELECT '%SystemDrive%\\USERS\\John' _FUNC_ r'%SystemDrive%\\Users%';
      true
      > SELECT '%SystemDrive%/Users/John' _FUNC_ '/%SYSTEMDrive/%//Users%' ESCAPE '/';
      true
  """,
  note = """
    Use RLIKE to match with standard regular expressions.
  """,
  since = "3.3.0",
  group = "predicate_funcs")
// scalastyle:on line.contains.tab line.size.limit
case class ILike(
    left: Expression,
    right: Expression,
    escapeChar: Char) extends RuntimeReplaceable
  with ImplicitCastInputTypes with BinaryLike[Expression] {

  def this(left: Expression, right: Expression, escapeChar: Expression) =
    this(left, right, StringRegexExpression.expressionToEscapeChar(escapeChar))

  override lazy val replacement: Expression = Like(Lower(left), Lower(right), escapeChar)

  def this(left: Expression, right: Expression) =
    this(left, right, '\\')

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeBinaryLcase, StringTypeWithCollation)

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): Expression = {
    copy(left = newLeft, right = newRight)
  }
}

sealed abstract class MultiLikeBase
  extends UnaryExpression with ImplicitCastInputTypes with Predicate {
  override def nullIntolerant: Boolean = true

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  protected def patterns: Seq[UTF8String]

  protected def isNotSpecified: Boolean

  override def inputTypes: Seq[AbstractDataType] = StringTypeBinaryLcase :: Nil
  final lazy val collationId: Int = child.dataType.asInstanceOf[StringType].collationId
  final lazy val collationRegexFlags: Int = CollationSupport.collationAwareRegexFlags(collationId)

  override def nullable: Boolean = true

  final override val nodePatterns: Seq[TreePattern] = Seq(LIKE_FAMLIY)

  protected lazy val hasNull: Boolean = patterns.contains(null)

  protected lazy val cache = patterns.filterNot(_ == null).map(s =>
    Pattern.compile(StringUtils.escapeLikeRegex(s.toString, '\\'), collationRegexFlags))

  protected lazy val matchFunc = if (isNotSpecified) {
    (p: Pattern, inputValue: String) => !p.matcher(inputValue).matches()
  } else {
    (p: Pattern, inputValue: String) => p.matcher(inputValue).matches()
  }

  protected def matches(exprValue: String): Any

  override def eval(input: InternalRow): Any = {
    val exprValue = child.eval(input)
    if (exprValue == null) {
      null
    } else {
      matches(exprValue.toString)
    }
  }
}

/**
 * Optimized version of LIKE ALL, when all pattern values are literal.
 */
sealed abstract class LikeAllBase extends MultiLikeBase {

  override def matches(exprValue: String): Any = {
    if (cache.forall(matchFunc(_, exprValue))) {
      if (hasNull) null else true
    } else {
      false
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval = child.genCode(ctx)
    val patternClass = classOf[Pattern].getName
    val javaDataType = CodeGenerator.javaType(child.dataType)
    val pattern = ctx.freshName("pattern")
    val valueArg = ctx.freshName("valueArg")
    // Cast to a parameterized List so the generated for-each binds elements to Pattern
    // (javac rejects iterating a raw collection into a typed loop var; Janino allows it),
    // and so the cast targets the public List interface rather than the non-public
    // Scala collection wrapper's runtime class.
    val patternCache = ctx.addReferenceObj(
      "patternCache", cache.asJava, "java.util.List<java.util.regex.Pattern>")

    val checkNotMatchCode = if (isNotSpecified) {
      s"$pattern.matcher($valueArg.toString()).matches()"
    } else {
      s"!$pattern.matcher($valueArg.toString()).matches()"
    }

    ev.copy(code =
      code"""
            |${eval.code}
            |boolean ${ev.isNull} = false;
            |boolean ${ev.value} = true;
            |if (${eval.isNull}) {
            |  ${ev.isNull} = true;
            |} else {
            |  $javaDataType $valueArg = ${eval.value};
            |  for ($patternClass $pattern: $patternCache) {
            |    if ($checkNotMatchCode) {
            |      ${ev.value} = false;
            |      break;
            |    }
            |  }
            |  if (${ev.value} && $hasNull) ${ev.isNull} = true;
            |}
      """.stripMargin)
  }
}

case class LikeAll(child: Expression, patterns: Seq[UTF8String]) extends LikeAllBase {
  override def isNotSpecified: Boolean = false
  override protected def withNewChildInternal(newChild: Expression): LikeAll =
    copy(child = newChild)
}

case class NotLikeAll(child: Expression, patterns: Seq[UTF8String]) extends LikeAllBase {
  override def isNotSpecified: Boolean = true
  override protected def withNewChildInternal(newChild: Expression): NotLikeAll =
    copy(child = newChild)
}

/**
 * Optimized version of LIKE ANY, when all pattern values are literal.
 */
sealed abstract class LikeAnyBase extends MultiLikeBase {

  override def matches(exprValue: String): Any = {
    if (cache.exists(matchFunc(_, exprValue))) {
      true
    } else {
      if (hasNull) null else false
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval = child.genCode(ctx)
    val patternClass = classOf[Pattern].getName
    val javaDataType = CodeGenerator.javaType(child.dataType)
    val pattern = ctx.freshName("pattern")
    val valueArg = ctx.freshName("valueArg")
    // Cast to a parameterized List so the generated for-each binds elements to Pattern
    // (javac rejects iterating a raw collection into a typed loop var; Janino allows it),
    // and so the cast targets the public List interface rather than the non-public
    // Scala collection wrapper's runtime class.
    val patternCache = ctx.addReferenceObj(
      "patternCache", cache.asJava, "java.util.List<java.util.regex.Pattern>")

    val checkMatchCode = if (isNotSpecified) {
      s"!$pattern.matcher($valueArg.toString()).matches()"
    } else {
      s"$pattern.matcher($valueArg.toString()).matches()"
    }

    ev.copy(code =
      code"""
            |${eval.code}
            |boolean ${ev.isNull} = false;
            |boolean ${ev.value} = false;
            |if (${eval.isNull}) {
            |  ${ev.isNull} = true;
            |} else {
            |  $javaDataType $valueArg = ${eval.value};
            |  for ($patternClass $pattern: $patternCache) {
            |    if ($checkMatchCode) {
            |      ${ev.value} = true;
            |      break;
            |    }
            |  }
            |  if (!${ev.value} && $hasNull) ${ev.isNull} = true;
            |}
      """.stripMargin)
  }
}

case class LikeAny(child: Expression, patterns: Seq[UTF8String]) extends LikeAnyBase {
  override def isNotSpecified: Boolean = false
  override protected def withNewChildInternal(newChild: Expression): LikeAny =
    copy(child = newChild)
}

case class NotLikeAny(child: Expression, patterns: Seq[UTF8String]) extends LikeAnyBase {
  override def isNotSpecified: Boolean = true
  override protected def withNewChildInternal(newChild: Expression): NotLikeAny =
    copy(child = newChild)
}

// scalastyle:off line.contains.tab line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(str, regexp) - Returns true if `str` matches `regexp`, or false otherwise.",
  arguments = """
    Arguments:
      * str - a string expression
        An expression that evaluates to a string.
      * regexp - a string expression. The regex string should be a Java regular expression.
        An expression that evaluates to a string.

          Since Spark 2.0, string literals (including regex patterns) are unescaped in our SQL
          parser, see the unescaping rules at <a href="https://spark.apache.org/docs/latest/sql-ref-literals.html#string-literal">String Literal</a>.
          For example, to match "\abc", a regular expression for `regexp` can be "^\\abc$".

          There is a SQL config 'spark.sql.parser.escapedStringLiterals' that can be used to
          fallback to the Spark 1.6 behavior regarding string literal parsing. For example,
          if the config is enabled, the `regexp` that can match "\abc" is "^\abc$".<br><br>
          It's recommended to use a raw string literal (with the `r` prefix) to avoid escaping
          special characters in the pattern string if exists.
  """,
  examples = """
    Examples:
      > SET spark.sql.parser.escapedStringLiterals=true;
      spark.sql.parser.escapedStringLiterals	true
      > SELECT _FUNC_('%SystemDrive%\Users\John', '%SystemDrive%\\Users.*');
      true
      > SET spark.sql.parser.escapedStringLiterals=false;
      spark.sql.parser.escapedStringLiterals	false
      > SELECT _FUNC_('%SystemDrive%\\Users\\John', '%SystemDrive%\\\\Users.*');
      true
      > SELECT _FUNC_('%SystemDrive%\\Users\\John', r'%SystemDrive%\\Users.*');
      true
  """,
  note = """
    Use LIKE to match with simple string pattern.
  """,
  since = "1.0.0",
  group = "predicate_funcs")
// scalastyle:on line.contains.tab line.size.limit
case class RLike(left: Expression, right: Expression) extends StringRegexExpression {

  override def escape(v: String): String = v
  override def matches(regex: Pattern, str: String): Boolean = regex.matcher(str).find(0)
  override protected def isExpensivePattern(str: String): Boolean =
    StringRegexExpression.isExpensiveRegex(str, matchesWhole = false)
  final override val nodePatterns: Seq[TreePattern] = Seq(RLIKE)
  override def toString: String = s"RLIKE($left, $right)"
  override def sql: String = s"${prettyName.toUpperCase(Locale.ROOT)}(${left.sql}, ${right.sql})"

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val patternClass = classOf[Pattern].getName

    val foldablePattern = ExprUtils.tryEvalFoldable(right)
    if (foldablePattern.isDefined) {
      val rVal = foldablePattern.get
      if (rVal != null) {
        val regexStr =
          StringEscapeUtils.escapeJava(rVal.asInstanceOf[UTF8String].toString())
        val pattern = ctx.addMutableState(patternClass, "patternRLike",
          v => s"""$v = $patternClass.compile("$regexStr", $collationRegexFlags);""".stripMargin)

        // We don't use nullSafeCodeGen here because we don't want to re-evaluate right again.
        val eval = left.genCode(ctx)
        ev.copy(code = code"""
          ${eval.code}
          boolean ${ev.isNull} = ${eval.isNull};
          ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
          if (!${ev.isNull}) {
            ${ev.value} = $pattern.matcher(${eval.value}.toString()).find(0);
          }
        """)
      } else {
        ev.copy(code = code"""
          boolean ${ev.isNull} = true;
          ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        """)
      }
    } else {
      val rightStr = ctx.freshName("rightStr")
      val pattern = ctx.freshName("pattern")
      nullSafeCodeGen(ctx, ev, (eval1, eval2) => {
        s"""
          String $rightStr = $eval2.toString();
          $patternClass $pattern = $patternClass.compile($rightStr, $collationRegexFlags);
          ${ev.value} = $pattern.matcher($eval1.toString()).find(0);
        """
      })
    }
  }

  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): RLike =
    copy(left = newLeft, right = newRight)
}


/**
 * Splits str around matches of the given regex.
 */
@ExpressionDescription(
  usage = "_FUNC_(str, regex, limit) - Splits `str` around occurrences that match `regex`" +
    " and returns an array with a length of at most `limit`",
  arguments = """
    Arguments:
      * str - a string expression to split.
        An expression that evaluates to a string.
      * regex - a string representing a regular expression. The regex string should be a
        Java regular expression.
        An expression that evaluates to a string.
      * limit - an integer expression which controls the number of times the regex is applied.
          * limit > 0: The resulting array's length will not be more than `limit`,
            and the resulting array's last entry will contain all input
            beyond the last matched regex.
          * limit <= 0: `regex` will be applied as many times as possible, and
            the resulting array can be of any size.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('oneAtwoBthreeC', '[ABC]');
       ["one","two","three",""]
      > SELECT _FUNC_('oneAtwoBthreeC', '[ABC]', -1);
       ["one","two","three",""]
      > SELECT _FUNC_('oneAtwoBthreeC', '[ABC]', 2);
       ["one","twoBthreeC"]
  """,
  since = "1.5.0",
  group = "string_funcs")
case class StringSplit(str: Expression, regex: Expression, limit: Expression)
  extends TernaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true
  override def dataType: DataType =
    ArrayType(str.dataType, containsNull = false)
  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeBinaryLcase, StringTypeWithCollation, IntegerType)
  override def first: Expression = str
  override def second: Expression = regex
  override def third: Expression = limit

  final lazy val collationId: Int = str.dataType.asInstanceOf[StringType].collationId

  private lazy val legacySplitTruncate =
    SQLConf.get.getConf(SQLConf.LEGACY_TRUNCATE_FOR_EMPTY_REGEX_SPLIT)

  def this(exp: Expression, regex: Expression) = this(exp, regex, Literal(-1))

  override def nullSafeEval(string: Any, regex: Any, limit: Any): Any = {
    val pattern = CollationSupport.collationAwareRegex(
      regex.asInstanceOf[UTF8String], collationId, legacySplitTruncate)
    val strings = if (legacySplitTruncate) {
      string.asInstanceOf[UTF8String].splitLegacyTruncate(pattern, limit.asInstanceOf[Int])
    } else {
      string.asInstanceOf[UTF8String].split(pattern, limit.asInstanceOf[Int])
    }
    new GenericArrayData(strings.asInstanceOf[Array[Any]])
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val arrayClass = classOf[GenericArrayData].getName
    val pattern = ctx.freshName("pattern")
    nullSafeCodeGen(ctx, ev, (str, regex, limit) => {
      // Array in java is covariant, so we don't need to cast UTF8String[] to Object[].
      s"""
         |UTF8String $pattern =
         |  CollationSupport.collationAwareRegex($regex, $collationId, $legacySplitTruncate);
         |${ev.value} = new $arrayClass($legacySplitTruncate ?
         |  $str.splitLegacyTruncate($pattern, $limit) : $str.split($pattern, $limit));
         |""".stripMargin
    })
  }

  override def prettyName: String = "split"

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): StringSplit =
    copy(str = newFirst, regex = newSecond, limit = newThird)
}


/**
 * Replace all substrings of str that match regexp with rep.
 *
 * NOTE: this expression is not THREAD-SAFE, as it has some internal mutable status.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(str, regexp, rep[, position]) - Replaces all substrings of `str` that match `regexp` with `rep`.",
  arguments = """
    Arguments:
      * str - a string expression to search for a regular expression pattern match.
        An expression that evaluates to a string.
      * regexp - a string representing a regular expression. The regex string should be a
          Java regular expression.<br><br>
          Since Spark 2.0, string literals (including regex patterns) are unescaped in our SQL
          parser, see the unescaping rules at <a href="https://spark.apache.org/docs/latest/sql-ref-literals.html#string-literal">String Literal</a>.
          For example, to match "\abc", a regular expression for `regexp` can be "^\\abc$".<br><br>
          There is a SQL config 'spark.sql.parser.escapedStringLiterals' that can be used to
          fallback to the Spark 1.6 behavior regarding string literal parsing. For example,
          if the config is enabled, the `regexp` that can match "\abc" is "^\abc$".<br><br>
          It's recommended to use a raw string literal (with the `r` prefix) to avoid escaping
          special characters in the pattern string if exists.
        An expression that evaluates to a string.
      * rep - a string expression to replace matched substrings.
        An expression that evaluates to a string.
      * position - a positive integer literal that indicates the position within `str` to begin searching.
          The default is 1. If position is greater than the number of characters in `str`, the result is `str`.
        An expression that evaluates to an integer. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('100-200', '(\\d+)', 'num');
       num-num
      > SELECT _FUNC_('100-200', r'(\d+)', 'num');
       num-num
  """,
  since = "1.5.0",
  group = "string_funcs")
// scalastyle:on line.size.limit
case class RegExpReplace(subject: Expression, regexp: Expression, rep: Expression, pos: Expression)
  extends QuaternaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  def this(subject: Expression, regexp: Expression, rep: Expression) =
    this(subject, regexp, rep, Literal(1))

  override def checkInputDataTypes(): TypeCheckResult = {
    val defaultCheck = super.checkInputDataTypes()
    if (defaultCheck.isFailure) {
      return defaultCheck
    }
    if (!pos.foldable) {
      return DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("position"),
          "inputType" -> toSQLType(pos.dataType),
          "inputExpr" -> toSQLExpr(pos)
        )
      )
    }

    val posEval = pos.eval()
    if (posEval == null || posEval.asInstanceOf[Int] > 0) {
      TypeCheckSuccess
    } else {
      DataTypeMismatch(
        errorSubClass = "VALUE_OUT_OF_RANGE",
        messageParameters = Map(
          "exprName" -> "position",
          "valueRange" -> s"(0, ${Int.MaxValue}]",
          "currentValue" -> toSQLValue(posEval, pos.dataType)
        )
      )
    }
  }

  // last regex in string, we will update the pattern iff regexp value changed.
  @transient private var lastRegex: UTF8String = _
  // last regex pattern, we cache it for performance concern
  @transient private var pattern: Pattern = _
  // last replacement string, we don't want to convert a UTF8String => java.langString every time.
  @transient private var lastReplacement: String = _
  @transient private var lastReplacementInUTF8: UTF8String = _
  override def stateful: Boolean = true
  final override val nodePatterns: Seq[TreePattern] = Seq(REGEXP_REPLACE)

  override def nullSafeEval(s: Any, p: Any, r: Any, i: Any): Any = {
    if (!p.equals(lastRegex)) {
      val patternAndRegex = RegExpUtils.getPatternAndLastRegex(p, prettyName, collationId)
      pattern = patternAndRegex._1
      lastRegex = patternAndRegex._2
    }
    if (!r.equals(lastReplacementInUTF8)) {
      // replacement string changed
      lastReplacementInUTF8 = r.asInstanceOf[UTF8String].clone()
      lastReplacement = lastReplacementInUTF8.toString
    }
    RegExpUtils.replace(pattern, s.asInstanceOf[UTF8String], lastReplacement, i.asInstanceOf[Int])
  }

  override def dataType: DataType =
    subject.dataType
  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeBinaryLcase,
      StringTypeWithCollation, StringTypeBinaryLcase, IntegerType)
  final lazy val collationId: Int = subject.dataType.asInstanceOf[StringType].collationId
  override def prettyName: String = "regexp_replace"

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val termLastReplacement = ctx.addMutableState("String", "lastReplacement")
    val termLastReplacementInUTF8 = ctx.addMutableState("UTF8String", "lastReplacementInUTF8")

    val setEvNotNull = if (nullable) {
      s"${ev.isNull} = false;"
    } else {
      ""
    }
    val regExpUtils = RegExpUtils.getClass.getName.stripSuffix("$")

    nullSafeCodeGen(ctx, ev, (subject, regexp, rep, pos) => {
      val (patternCode, termPattern) =
        RegExpUtils.initLastPatternCode(ctx, regexp, prettyName, collationId)
      s"""
        $patternCode
        if (!$rep.equals($termLastReplacementInUTF8)) {
          // replacement string changed
          $termLastReplacementInUTF8 = $rep.clone();
          $termLastReplacement = $termLastReplacementInUTF8.toString();
        }
        ${ev.value} = $regExpUtils.replace(
          $termPattern, $subject, $termLastReplacement, $pos);
        $setEvNotNull
      """
    })
  }

  override def first: Expression = subject
  override def second: Expression = regexp
  override def third: Expression = rep
  override def fourth: Expression = pos

  override protected def withNewChildrenInternal(
      first: Expression, second: Expression, third: Expression, fourth: Expression): RegExpReplace =
    copy(subject = first, regexp = second, rep = third, pos = fourth)
}

object RegExpReplace {
  def apply(subject: Expression, regexp: Expression, rep: Expression): RegExpReplace =
    new RegExpReplace(subject, regexp, rep)
}

object RegExpExtractBase {
  def checkGroupIndex(prettyName: String, groupCount: Int, groupIndex: Int): Unit = {
    if (groupIndex < 0 || groupCount < groupIndex) {
      throw QueryExecutionErrors.invalidRegexGroupIndexError(
        prettyName, groupCount, groupIndex)
    }
  }

  // Extracts group `idx` of the first match of `pattern` in `subject`, shared by RegExpExtract's
  // eval and codegen so the generated Java is a single call rather than an inline match/group
  // block.
  def extract(
      pattern: Pattern,
      subject: UTF8String,
      idx: Int,
      prettyName: String): UTF8String = {
    // The bytes of `subject`, which `new String` decodes as `subject.toString` does, and which a
    // group with ill-formed input is copied from.
    val bytes = subject.getBytes
    val decoded = new String(bytes, StandardCharsets.UTF_8)
    val matcher = pattern.matcher(decoded)
    if (matcher.find()) {
      checkGroupIndex(prettyName, matcher.groupCount, idx)
      val group = matcher.group(idx)
      // Pattern matched, but it's an optional group
      if (group == null) {
        UTF8String.EMPTY_UTF8
      } else if (hasNoIllFormedInput(group, subject)) {
        UTF8String.fromString(group)
      } else {
        // Only the offsets up to the end of the group are read.
        val byteOffsets = UTF8String.decodedCharByteOffsets(decoded, bytes, matcher.end(idx))
        UTF8String.fromDecodedRange(
          decoded, bytes, byteOffsets, matcher.start(idx), matcher.end(idx))
      }
    } else {
      UTF8String.EMPTY_UTF8
    }
  }

  // Extracts group `idx` of every match of `pattern` in `subject`, shared by RegExpExtractAll's
  // eval and codegen.
  def extractAll(
      pattern: Pattern,
      subject: UTF8String,
      idx: Int,
      prettyName: String): GenericArrayData = {
    // The bytes of `subject`, which `new String` decodes as `subject.toString` does, and which a
    // group with ill-formed input is copied from.
    val bytes = subject.getBytes
    val decoded = new String(bytes, StandardCharsets.UTF_8)
    val matcher = pattern.matcher(decoded)
    val matchResults = new ArrayBuffer[UTF8String]()
    // The char-to-byte offsets of `decoded`, mapped for the first group with ill-formed input.
    var byteOffsets: Array[Int] = null
    while (matcher.find()) {
      checkGroupIndex(prettyName, matcher.groupCount, idx)
      val group = matcher.group(idx)
      // Pattern matched, but it's an optional group
      if (group == null) {
        matchResults += UTF8String.EMPTY_UTF8
      } else if (hasNoIllFormedInput(group, subject)) {
        matchResults += UTF8String.fromString(group)
      } else {
        if (byteOffsets == null) {
          byteOffsets = UTF8String.decodedCharByteOffsets(decoded, bytes)
        }
        matchResults += UTF8String.fromDecodedRange(
          decoded, bytes, byteOffsets, matcher.start(idx), matcher.end(idx))
      }
    }
    new GenericArrayData(matchResults.toArray.asInstanceOf[Array[Any]])
  }

  // Whether `text`, a part of `subject` decoded as UTF-8, certainly holds no ill-formed input of
  // `subject`: true when `text` has no U+FFFD, because the decoder writes one for each
  // ill-formed subsequence, or when `subject` is valid UTF-8, so that every U+FFFD in it is
  // encoded in the input. Then encoding `text` gives the bytes that fromDecodedRange would copy
  // for it, including '?' for a char of a surrogate pair that the range splits. A false result
  // does not mean that `text` holds ill-formed input.
  private def hasNoIllFormedInput(text: String, subject: UTF8String): Boolean =
    text.indexOf(0xFFFD) < 0 || subject.isValid
}

abstract class RegExpExtractBase
  extends TernaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true
  def subject: Expression
  def regexp: Expression
  def idx: Expression

  // last regex in string, we will update the pattern iff regexp value changed.
  @transient private var lastRegex: UTF8String = _
  // last regex pattern, we cache it for performance concern
  @transient private var pattern: Pattern = _
  override def stateful: Boolean = true

  final override val nodePatterns: Seq[TreePattern] = Seq(REGEXP_EXTRACT_FAMILY)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeBinaryLcase, StringTypeWithCollation, IntegerType)
  override def first: Expression = subject
  override def second: Expression = regexp
  override def third: Expression = idx

  final lazy val collationId: Int = subject.dataType.asInstanceOf[StringType].collationId

  protected def getLastPattern(p: Any): Pattern = {
    if (p != lastRegex) {
      // regex value changed
      val patternAndRegex = RegExpUtils.getPatternAndLastRegex(p, prettyName, collationId)
      pattern = patternAndRegex._1
      lastRegex = patternAndRegex._2
    }
    pattern
  }

  protected def getLastMatcher(s: Any, p: Any): Matcher = getLastPattern(p).matcher(s.toString)
}

/**
 * Extract a specific(idx) group identified by a Java regex.
 *
 * NOTE: this expression is not THREAD-SAFE, as it has some internal mutable status.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(str, regexp[, idx]) - Extract the first string in the `str` that match the `regexp`
    expression and corresponding to the regex group index.
  """,
  arguments = """
    Arguments:
      * str - a string expression.
        An expression that evaluates to a string.
      * regexp - a string representing a regular expression. The regex string should be a
          Java regular expression.<br><br>
          Since Spark 2.0, string literals (including regex patterns) are unescaped in our SQL
          parser, see the unescaping rules at <a href="https://spark.apache.org/docs/latest/sql-ref-literals.html#string-literal">String Literal</a>.
          For example, to match "\abc", a regular expression for `regexp` can be "^\\abc$".<br><br>
          There is a SQL config 'spark.sql.parser.escapedStringLiterals' that can be used to
          fallback to the Spark 1.6 behavior regarding string literal parsing. For example,
          if the config is enabled, the `regexp` that can match "\abc" is "^\abc$".<br><br>
          It's recommended to use a raw string literal (with the `r` prefix) to avoid escaping
          special characters in the pattern string if exists.
        An expression that evaluates to a string.
      * idx - an integer expression that representing the group index. The regex maybe contains
          multiple groups. `idx` indicates which regex group to extract. The group index should
          be non-negative. The minimum value of `idx` is 0, which means matching the entire
          regular expression. If `idx` is not specified, the default group index value is 1. The
          `idx` parameter is the Java regex Matcher group() method index.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('100-200', '(\\d+)-(\\d+)', 1);
       100
      > SELECT _FUNC_('100-200', r'(\d+)-(\d+)', 1);
       100
  """,
  since = "1.5.0",
  group = "string_funcs")
// scalastyle:on line.size.limit
case class RegExpExtract(subject: Expression, regexp: Expression, idx: Expression)
  extends RegExpExtractBase {
  def this(s: Expression, r: Expression) = this(s, r, Literal(1))

  override def nullSafeEval(s: Any, p: Any, r: Any): Any = {
    RegExpExtractBase.extract(
      getLastPattern(p), s.asInstanceOf[UTF8String], r.asInstanceOf[Int], prettyName)
  }

  override def dataType: DataType =
    subject.dataType
  override def prettyName: String = "regexp_extract"

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val classNameRegExpExtractBase = classOf[RegExpExtractBase].getCanonicalName
    val setEvNotNull = if (nullable) {
      s"${ev.isNull} = false;"
    } else {
      ""
    }

    nullSafeCodeGen(ctx, ev, (subject, regexp, idx) => {
      val (patternCode, termPattern) =
        RegExpUtils.initLastPatternCode(ctx, regexp, prettyName, collationId)
      s"""
      $patternCode
      ${ev.value} =
        $classNameRegExpExtractBase.extract($termPattern, $subject, $idx, "$prettyName");
      $setEvNotNull"""
    })
  }

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): RegExpExtract =
    copy(subject = newFirst, regexp = newSecond, idx = newThird)
}

/**
 * Extract all specific(idx) groups identified by a Java regex.
 *
 * NOTE: this expression is not THREAD-SAFE, as it has some internal mutable status.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(str, regexp[, idx]) - Extract all strings in the `str` that match the `regexp`
    expression and corresponding to the regex group index.
  """,
  arguments = """
    Arguments:
      * str - a string expression.
        An expression that evaluates to a string.
      * regexp - a string representing a regular expression. The regex string should be a
          Java regular expression.<br><br>
          Since Spark 2.0, string literals (including regex patterns) are unescaped in our SQL
          parser, see the unescaping rules at <a href="https://spark.apache.org/docs/latest/sql-ref-literals.html#string-literal">String Literal</a>.
          For example, to match "\abc", a regular expression for `regexp` can be "^\\abc$".<br><br>
          There is a SQL config 'spark.sql.parser.escapedStringLiterals' that can be used to
          fallback to the Spark 1.6 behavior regarding string literal parsing. For example,
          if the config is enabled, the `regexp` that can match "\abc" is "^\abc$".<br><br>
          It's recommended to use a raw string literal (with the `r` prefix) to avoid escaping
          special characters in the pattern string if exists.
        An expression that evaluates to a string.
      * idx - an integer expression that representing the group index. The regex may contains
          multiple groups. `idx` indicates which regex group to extract. The group index should
          be non-negative. The minimum value of `idx` is 0, which means matching the entire
          regular expression. If `idx` is not specified, the default group index value is 1. The
          `idx` parameter is the Java regex Matcher group() method index.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('100-200, 300-400', '(\\d+)-(\\d+)', 1);
       ["100","300"]
      > SELECT _FUNC_('100-200, 300-400', r'(\d+)-(\d+)', 1);
       ["100","300"]
  """,
  since = "3.1.0",
  group = "string_funcs")
// scalastyle:on line.size.limit
case class RegExpExtractAll(subject: Expression, regexp: Expression, idx: Expression)
  extends RegExpExtractBase {
  def this(s: Expression, r: Expression) = this(s, r, Literal(1))

  override def nullSafeEval(s: Any, p: Any, r: Any): Any = {
    RegExpExtractBase.extractAll(
      getLastPattern(p), s.asInstanceOf[UTF8String], r.asInstanceOf[Int], prettyName)
  }

  override def dataType: DataType =
    ArrayType(subject.dataType)
  override def prettyName: String = "regexp_extract_all"

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val classNameRegExpExtractBase = classOf[RegExpExtractBase].getCanonicalName
    val setEvNotNull = if (nullable) {
      s"${ev.isNull} = false;"
    } else {
      ""
    }
    nullSafeCodeGen(ctx, ev, (subject, regexp, idx) => {
      val (patternCode, termPattern) =
        RegExpUtils.initLastPatternCode(ctx, regexp, prettyName, collationId)
      s"""
         | $patternCode
         | ${ev.value} =
         |   $classNameRegExpExtractBase.extractAll($termPattern, $subject, $idx, "$prettyName");
         | $setEvNotNull
         """
    })
  }

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): RegExpExtractAll =
    copy(subject = newFirst, regexp = newSecond, idx = newThird)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(str, regexp) - Returns a count of the number of times that the regular expression pattern `regexp` is matched in the string `str`.
  """,
  arguments = """
    Arguments:
      * str - a string expression.
        An expression that evaluates to a string.
      * regexp - a string representing a regular expression. The regex string should be a
          Java regular expression.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en');
       2
      > SELECT _FUNC_('abcdefghijklmnopqrstuvwxyz', '[a-z]{3}');
       8
  """,
  since = "3.4.0",
  group = "string_funcs")
// scalastyle:on line.size.limit
case class RegExpCount(left: Expression, right: Expression)
  extends RuntimeReplaceable with ImplicitCastInputTypes {

  override lazy val replacement: Expression =
    Size(RegExpExtractAll(left, right, Literal(0)), legacySizeOfNull = false)

  override def prettyName: String = "regexp_count"

  override def children: Seq[Expression] = Seq(left, right)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeBinaryLcase, StringTypeWithCollation)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): RegExpCount =
    copy(left = newChildren(0), right = newChildren(1))
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(str, regexp) - Returns the substring that matches the regular expression `regexp` within the string `str`. If the regular expression is not found, the result is null.
  """,
  arguments = """
    Arguments:
      * str - a string expression.
        An expression that evaluates to a string.
      * regexp - a string representing a regular expression. The regex string should be a Java regular expression.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en');
       Steven
      > SELECT _FUNC_('Steven Jones and Stephen Smith are the best players', 'Jeck');
       NULL
  """,
  since = "3.4.0",
  group = "string_funcs")
// scalastyle:on line.size.limit
case class RegExpSubStr(left: Expression, right: Expression)
  extends RuntimeReplaceable with ImplicitCastInputTypes {

  override lazy val replacement: Expression =
    new NullIf(
      RegExpExtract(subject = left, regexp = right, idx = Literal(0)),
      Literal.create("", left.dataType))

  override def prettyName: String = "regexp_substr"

  override def children: Seq[Expression] = Seq(left, right)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeBinaryLcase, StringTypeWithCollation)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): RegExpSubStr =
    copy(left = newChildren(0), right = newChildren(1))
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(str, regexp) - Searches a string for a regular expression and returns an integer that indicates the beginning position of the matched substring. Positions are 1-based, not 0-based. If no match is found, returns 0.
  """,
  arguments = """
    Arguments:
      * str - a string expression.
        An expression that evaluates to a string.
      * regexp - a string representing a regular expression. The regex string should be a
          Java regular expression.<br><br>
          Since Spark 2.0, string literals (including regex patterns) are unescaped in our SQL
          parser, see the unescaping rules at <a href="https://spark.apache.org/docs/latest/sql-ref-literals.html#string-literal">String Literal</a>.
          For example, to match "\abc", a regular expression for `regexp` can be "^\\abc$".<br><br>
          There is a SQL config 'spark.sql.parser.escapedStringLiterals' that can be used to
          fallback to the Spark 1.6 behavior regarding string literal parsing. For example,
          if the config is enabled, the `regexp` that can match "\abc" is "^\abc$".<br><br>
          It's recommended to use a raw string literal (with the `r` prefix) to avoid escaping
          special characters in the pattern string if exists.
        An expression that evaluates to a string.
      * idx - the group index of the regular expression to search for. The default value is 0
          if not specified.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(r"\abc", r"^\\abc$");
       1
      > SELECT _FUNC_('user@spark.apache.org', '@[^.]*');
       5
  """,
  since = "3.4.0",
  group = "string_funcs")
// scalastyle:on line.size.limit
case class RegExpInStr(subject: Expression, regexp: Expression, idx: Expression)
  extends RegExpExtractBase {
  def this(s: Expression, r: Expression) = this(s, r, Literal(0))

  override def nullSafeEval(s: Any, r: Any, i: Any): Any = {
    try {
      val source = s.toString
      val m = getLastMatcher(source, r)
      if (m.find) {
        source.codePointCount(0, m.start()) + 1
      } else {
        0
      }
    } catch {
      case _: IllegalStateException => 0
    }
  }

  override def dataType: DataType = IntegerType
  override def prettyName: String = "regexp_instr"

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val matcher = ctx.freshName("matcher")
    val source = ctx.freshName("source")
    val setEvNotNull = if (nullable) {
      s"${ev.isNull} = false;"
    } else {
      ""
    }

    nullSafeCodeGen(ctx, ev, (subject, regexp, _) => {
      s"""
         |try {
         |  $setEvNotNull
         |  ${RegExpUtils.initLastMatcherCode(ctx, subject, regexp, matcher, prettyName,
        collationId)}
         |  if ($matcher.find()) {
         |    String $source = $subject.toString();
         |    ${ev.value} = $source.codePointCount(0, $matcher.start()) + 1;
         |  } else {
         |    ${ev.value} = 0;
         |  }
         |} catch (IllegalStateException e) {
         |  ${ev.value} = 0;
         |}
         |""".stripMargin
    })
  }

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): RegExpInStr =
    copy(subject = newFirst, regexp = newSecond, idx = newThird)
}

object RegExpUtils {
  // Emits the regex-pattern caching block (recompile only when the regexp value changes) and
  // returns (code, patternTermName). The caller can build a Matcher from the returned term, or
  // pass it to `replace`.
  def initLastPatternCode(
      ctx: CodegenContext,
      regexp: String,
      prettyName: String,
      collationId: Int): (String, String) = {
    val classNamePattern = classOf[Pattern].getCanonicalName
    val termLastRegex = ctx.addMutableState("UTF8String", "lastRegex")
    val termPattern = ctx.addMutableState(classNamePattern, "pattern")
    val collationRegexFlags = CollationSupport.collationAwareRegexFlags(collationId)
    val utils = classOf[ExpressionImplUtils].getName

    val code =
      s"""
         |if (!$regexp.equals($termLastRegex)) {
         |  // regex value changed
         |  UTF8String r = $regexp.clone();
         |  $termPattern =
         |    $utils.compileRegexPattern(r.toString(), $collationRegexFlags, "$prettyName");
         |  $termLastRegex = r;
         |}
         |""".stripMargin
    (code, termPattern)
  }

  def initLastMatcherCode(
      ctx: CodegenContext,
      subject: String,
      regexp: String,
      matcher: String,
      prettyName: String,
      collationId: Int): String = {
    val (patternCode, termPattern) = initLastPatternCode(ctx, regexp, prettyName, collationId)
    s"""
       |$patternCode
       |java.util.regex.Matcher $matcher = $termPattern.matcher($subject.toString());
       |""".stripMargin
  }

  def getPatternAndLastRegex(p: Any, prettyName: String, collationId: Int): (Pattern, UTF8String) =
  {
    val r = p.asInstanceOf[UTF8String].clone()
    val pattern = ExpressionImplUtils.compileRegexPattern(
      r.toString, CollationSupport.collationAwareRegexFlags(collationId), prettyName)
    (pattern, r)
  }

  /**
   * Runs the regexp_replace loop shared by RegExpReplace's eval and codegen, so the generated
   * Java is a single call rather than an inline matcher build + match/replace loop + error
   * construction. The matcher is built here from `pattern`. `source` is returned unchanged when
   * the start position is out of range or nothing matches; `pos` and `pattern.pattern()` (the
   * original regex string) are only used to build the error message on a failed replacement.
   *
   * Matching runs on `source` decoded as UTF-8, where each ill-formed subsequence of bytes is
   * one U+FFFD. If `source` is not valid UTF-8, the result is built from the bytes of `source`
   * rather than by re-encoding the decoded string, so that the text outside the matches and the
   * text of the groups referenced in the replacement keep their original bytes, like the SQL
   * `replace` function (`UTF8String.replace`). The exception is a supplementary character that
   * a match boundary splits: as for valid input, its two chars rejoin only when they end up next
   * to each other, in order, in the result, and otherwise each of them becomes '?'.
   */
  def replace(
      pattern: Pattern,
      source: UTF8String,
      replacement: String,
      pos: Int): UTF8String = {
    // The bytes of `source`, which `new String` decodes as `source.toString` does, and which the
    // path for input that is not valid UTF-8 copies the result from.
    val bytes = source.getBytes
    val sourceString = new String(bytes, StandardCharsets.UTF_8)
    val position = pos - 1
    if (position == 0 || position < sourceString.codePointCount(0, sourceString.length)) {
      val matcher = pattern.matcher(sourceString)
      matcher.region(sourceString.offsetByCodePoints(0, position), sourceString.length)
      if (!matcher.find()) {
        source
      } else if (sourceString.indexOf(0xFFFD) < 0 || source.isValid) {
        // The UTF-8 decoder writes U+FFFD for each ill-formed subsequence, so a decoded string
        // without it comes from valid UTF-8; isValid is only needed to tell an encoded U+FFFD
        // from ill-formed input.
        val result = new JStringBuilder
        do {
          appendReplacement(matcher, result, sourceString, replacement, pos)
        } while (matcher.find())
        matcher.appendTail(result)
        UTF8String.fromString(result.toString)
      } else {
        replaceKeepingSourceBytes(matcher, bytes, sourceString, replacement, pos)
      }
    } else {
      source
    }
  }

  private def appendReplacement(
      matcher: Matcher,
      result: JStringBuilder,
      sourceString: String,
      replacement: String,
      pos: Int): Unit = {
    try {
      matcher.appendReplacement(result, replacement)
    } catch {
      case NonFatal(e) =>
        // matcher.pattern().pattern() is the original regexp string: the pattern is compiled
        // from the raw regexp without escaping (see ExpressionImplUtils.compileRegexPattern), so
        // it round-trips exactly into the error message.
        throw QueryExecutionErrors.invalidRegexpReplaceError(
          sourceString, matcher.pattern().pattern(), replacement, pos, e)
    }
  }

  /**
   * The replace loop for a source that is not valid UTF-8, given its `bytes` and `sourceString`
   * decoded from them, once `matcher` has found the first match: copies the unmatched spans and
   * the referenced groups as bytes of the source.
   */
  private def replaceKeepingSourceBytes(
      matcher: Matcher,
      bytes: Array[Byte],
      sourceString: String,
      replacement: String,
      pos: Int): UTF8String = {
    val byteOffsets = UTF8String.decodedCharByteOffsets(sourceString, bytes)
    val result = new UTF8StringBuilder(bytes.length)
    // The text that is not copied as bytes of the source: the replacement text, and each char of a
    // surrogate pair that a match boundary splits (the matcher moves on by char, not by code
    // point, e.g. after an empty match). As in the valid UTF-8 path, this text is encoded as a
    // whole, so a lone surrogate becomes '?'.
    val text = new JStringBuilder
    def flushText(): Unit = {
      if (text.length > 0) {
        result.append(text.toString)
        text.setLength(0)
      }
    }
    def isInsideSurrogatePair(index: Int): Boolean = {
      index > 0 && index < sourceString.length &&
        Character.isHighSurrogate(sourceString.charAt(index - 1)) &&
        Character.isLowSurrogate(sourceString.charAt(index))
    }
    def appendSource(startChar: Int, endChar: Int): Unit = {
      var start = startChar
      var end = endChar
      if (start < end && isInsideSurrogatePair(start)) {
        text.append(sourceString.charAt(start))
        start += 1
      }
      val endsInsideSurrogatePair = start < end && isInsideSurrogatePair(end)
      if (endsInsideSurrogatePair) {
        end -= 1
      }
      if (start < end) {
        flushText()
        result.appendBytes(
          bytes,
          Platform.BYTE_ARRAY_OFFSET + byteOffsets(start),
          byteOffsets(end) - byteOffsets(start))
      }
      if (endsInsideSurrogatePair) {
        text.append(sourceString.charAt(end))
      }
    }
    // Matcher.appendReplacement runs once, for the first match, so that an invalid replacement
    // fails with the same error; whether it accepts the replacement does not depend on the match.
    // The text it builds is not used.
    appendReplacement(matcher, new JStringBuilder, sourceString, replacement, pos)
    var appendPosition = 0
    do {
      appendSource(appendPosition, matcher.start())
      appendExpandedReplacement(matcher, replacement, text, appendSource)
      appendPosition = matcher.end()
    } while (matcher.find())
    appendSource(appendPosition, sourceString.length)
    flushText()
    result.build()
  }

  /**
   * Writes the replacement for the current match of `matcher`, with the syntax of
   * `Matcher.appendReplacement`: `$n` and `${name}` reference a group, and a backslash escapes
   * the next character. The literal text goes to `literal`, and each group is written by
   * `appendGroup`, given its char range. `Matcher.appendReplacement` must already have accepted
   * `replacement` for a match of `matcher`.
   */
  private def appendExpandedReplacement(
      matcher: Matcher,
      replacement: String,
      literal: JStringBuilder,
      appendGroup: (Int, Int) => Unit): Unit = {
    def isDigit(c: Char): Boolean = c >= '0' && c <= '9'
    var cursor = 0
    while (cursor < replacement.length) {
      val c = replacement.charAt(cursor)
      if (c == '\\') {
        literal.append(replacement.charAt(cursor + 1))
        cursor += 2
      } else if (c == '$') {
        val (groupStart, groupEnd) = if (replacement.charAt(cursor + 1) == '{') {
          val nameEnd = replacement.indexOf('}', cursor)
          val name = replacement.substring(cursor + 2, nameEnd)
          cursor = nameEnd + 1
          (matcher.start(name), matcher.end(name))
        } else {
          // The first digit is always part of the group number, and each next digit is too as
          // long as the number stays a valid group.
          var group = replacement.charAt(cursor + 1) - '0'
          cursor += 2
          while (cursor < replacement.length && isDigit(replacement.charAt(cursor)) &&
              group * 10 + (replacement.charAt(cursor) - '0') <= matcher.groupCount()) {
            group = group * 10 + (replacement.charAt(cursor) - '0')
            cursor += 1
          }
          (matcher.start(group), matcher.end(group))
        }
        if (groupStart != -1) {
          appendGroup(groupStart, groupEnd)
        }
      } else {
        literal.append(c)
        cursor += 1
      }
    }
  }
}
