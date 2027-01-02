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

package org.apache.spark.sql.catalyst.analysis

import java.util.Locale
import javax.annotation.concurrent.GuardedBy

import scala.collection.mutable
import scala.reflect.ClassTag

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.FUNCTION_NAME
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.fileref.{CopyFileExpressionBuilder, CreateFileExpressionBuilder, ToFile, TryCopyFileExpressionBuilder, TryToFile}
import org.apache.spark.sql.catalyst.expressions.ml._
import org.apache.spark.sql.catalyst.expressions.st._
import org.apache.spark.sql.catalyst.expressions.variant._
import org.apache.spark.sql.catalyst.expressions.xml._
import org.apache.spark.sql.catalyst.plans.logical.{FunctionBuilderBase, Generate, LogicalPlan, OneRowRelation, PythonWorkerLogs, Range}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.types.ops.UuidTypeOps
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.ArrayImplicits._

/**
 * A catalog for looking up user defined functions, used by an [[Analyzer]].
 *
 * Note:
 *   1) The implementation should be thread-safe to allow concurrent access.
 *   2) the database name is always case-sensitive here, callers are responsible to
 *      format the database name w.r.t. case-sensitive config.
 */
trait FunctionRegistryBase[T] {

  type FunctionBuilder = Seq[Expression] => T

  final def registerFunction(
      name: FunctionIdentifier, builder: FunctionBuilder, source: String): Unit = {
    val info = new ExpressionInfo(
      // SPARK-43099: getCanonicalName would return null on JDK15+
      Option(builder.getClass.getCanonicalName).getOrElse(builder.getClass.getName),
      name.database.orNull,
      name.funcName,
      null,
      "",
      "",
      "",
      "",
      "",
      "",
      source)
    registerFunction(name, info, builder)
  }

  def registerFunction(
    name: FunctionIdentifier,
    info: ExpressionInfo,
    builder: FunctionBuilder): Unit

  /* Create or replace a temporary function. */
  final def createOrReplaceTempFunction(
      name: String, builder: FunctionBuilder, source: String): Unit = {
    // Regular temporary functions are qualified with CatalogManager.SESSION_NAMESPACE
    // to enable coexistence with builtin functions of the same name
    val identifier = FunctionIdentifier(
      name,
      Some(CatalogManager.SESSION_NAMESPACE),
      Some(CatalogManager.SYSTEM_CATALOG_NAME))
    registerFunction(identifier, builder, source)
  }

  @throws[AnalysisException]("If function does not exist")
  def lookupFunction(name: FunctionIdentifier, children: Seq[Expression]): T

  /* List all of the registered function names. */
  def listFunction(): Seq[FunctionIdentifier]

  /* Get both ExpressionInfo and FunctionBuilder in a single lookup. */
  def lookupFunctionEntry(name: FunctionIdentifier): Option[(ExpressionInfo, FunctionBuilder)]

  /* Get the ExpressionInfo of the registered function by specified name. */
  def lookupFunction(name: FunctionIdentifier): Option[ExpressionInfo] =
    lookupFunctionEntry(name).map(_._1)

  /* Get the builder of the registered function by specified name. */
  def lookupFunctionBuilder(name: FunctionIdentifier): Option[FunctionBuilder] =
    lookupFunctionEntry(name).map(_._2)

  /** Drop a function and return whether the function existed. */
  def dropFunction(name: FunctionIdentifier): Boolean

  /**
   * Remove all cached function entries matching the given namespace.
   * The namespace is a FunctionIdentifier with empty funcName used as a filter:
   * matches on database (case-insensitive) and catalog. The catalog must be specified
   * (e.g. when dropping a database, the database belongs to a catalog).
   */
  def dropFunctionsInDatabase(namespace: FunctionIdentifier): Unit

  /** Checks if a function with a given name exists. */
  def functionExists(name: FunctionIdentifier): Boolean = lookupFunction(name).isDefined

  /** Clear all registered functions. */
  def clear(): Unit
}

object FunctionRegistryBase {

  /**
   * Return an expression info and a function builder for the function as defined by
   * T using the given name.
   */
  def build[T : ClassTag](
      name: String,
      since: Option[String]): (ExpressionInfo, Seq[Expression] => T) = {
    val runtimeClass = scala.reflect.classTag[T].runtimeClass
    // For `InheritAnalysisRules`, skip the constructor with most arguments, which is the main
    // constructor and contains non-parameter `replacement` and should not be used as
    // function builder.
    val isRuntime = classOf[InheritAnalysisRules].isAssignableFrom(runtimeClass)
    val constructors = if (isRuntime) {
      val all = runtimeClass.getConstructors
      val maxNumArgs = all.map(_.getParameterCount).max
      all.filterNot(_.getParameterCount == maxNumArgs)
    } else {
      runtimeClass.getConstructors
    }
    // See if we can find a constructor that accepts Seq[Expression]
    val varargCtor =
      constructors.find(_.getParameterTypes.toImmutableArraySeq == Seq(classOf[Seq[_]]))
    val builder = (expressions: Seq[Expression]) => {
      if (varargCtor.isDefined) {
        // If there is an apply method that accepts Seq[Expression], use that one.
        try {
          varargCtor.get.newInstance(expressions).asInstanceOf[T]
        } catch {
          // the exception is an invocation exception. To get a meaningful message, we need the
          // cause.
          case e: Exception => throw QueryCompilationErrors.funcBuildError(name, e)
        }
      } else {
        // Otherwise, find a constructor method that matches the number of arguments, and use that.
        val params = Seq.fill(expressions.size)(classOf[Expression])
        val f = constructors.find(_.getParameterTypes.toImmutableArraySeq == params).getOrElse {
          val validParametersCount = constructors
            .filter(_.getParameterTypes.forall(_ == classOf[Expression]))
            .map(_.getParameterCount).distinct.sorted
          throw QueryCompilationErrors.wrongNumArgsError(
            name, validParametersCount.toImmutableArraySeq, params.length)
        }
        try {
          f.newInstance(expressions : _*).asInstanceOf[T]
        } catch {
          // the exception is an invocation exception. To get a meaningful message, we need the
          // cause.
          case e: Exception => throw QueryCompilationErrors.funcBuildError(name, e)
        }
      }
    }

    (expressionInfo(name, since), builder)
  }

  /**
   * Creates an [[ExpressionInfo]] for the function as defined by T using the given name.
   */
  def expressionInfo[T : ClassTag](name: String, since: Option[String]): ExpressionInfo = {
    val clazz = scala.reflect.classTag[T].runtimeClass
    val df = clazz.getAnnotation(classOf[ExpressionDescription])
    if (df != null) {
      if (df.extended().isEmpty) {
        new ExpressionInfo(
          clazz.getCanonicalName.stripSuffix("$"),
          null,
          name,
          df.usage(),
          df.arguments(),
          df.examples(),
          df.note(),
          df.group(),
          since.getOrElse(df.since()),
          df.deprecated(),
          df.source())
      } else {
        // This exists for the backward compatibility with old `ExpressionDescription`s defining
        // the extended description in `extended()`.
        new ExpressionInfo(
          clazz.getCanonicalName.stripSuffix("$"), null, name, df.usage(), df.extended())
      }
    } else {
      new ExpressionInfo(clazz.getCanonicalName.stripSuffix("$"), name)
    }
  }
}

trait SimpleFunctionRegistryBase[T] extends FunctionRegistryBase[T] with Logging {

  @GuardedBy("this")
  protected val functionBuilders =
    new mutable.HashMap[FunctionIdentifier, (ExpressionInfo, FunctionBuilder)]

  // All function identifiers must be fully qualified (3-part: catalog.database.funcName).
  // Normalization lowercases all parts for case-insensitive lookup.
  protected def normalizeFuncName(name: FunctionIdentifier): FunctionIdentifier = {
    assert(name.database.isDefined && name.catalog.isDefined,
      s"Function identifier must be fully qualified (3-part): $name")
    new FunctionIdentifier(
      name.funcName.toLowerCase(Locale.ROOT),
      name.database.map(_.toLowerCase(Locale.ROOT)),
      name.catalog.map(_.toLowerCase(Locale.ROOT)))
  }

  override def registerFunction(
      name: FunctionIdentifier,
      info: ExpressionInfo,
      builder: FunctionBuilder): Unit = {
    val normalizedName = normalizeFuncName(name)
    internalRegisterFunction(normalizedName, info, builder)
  }

  /**
   * Perform function registry without any preprocessing.
   * This is used when registering built-in functions and doing `FunctionRegistry.clone()`
   */
  def internalRegisterFunction(
      name: FunctionIdentifier,
      info: ExpressionInfo,
      builder: FunctionBuilder): Unit = synchronized {
    val newFunction = (info, builder)
    functionBuilders.put(name, newFunction) match {
      case Some(previousFunction) if previousFunction != newFunction =>
        logWarning(log"The function ${MDC(FUNCTION_NAME, name)} replaced a " +
          log"previously registered function.")
      case _ =>
    }
  }

  override def lookupFunction(name: FunctionIdentifier, children: Seq[Expression]): T = {
    val func = synchronized {
      functionBuilders.get(normalizeFuncName(name)).map(_._2).getOrElse {
        throw QueryCompilationErrors.unresolvedRoutineError(name, Seq("system.builtin"))
      }
    }
    func(children)
  }

  override def listFunction(): Seq[FunctionIdentifier] = synchronized {
    functionBuilders.iterator.map(_._1).toList
  }

  override def lookupFunctionEntry(
      name: FunctionIdentifier): Option[(ExpressionInfo, FunctionBuilder)] = synchronized {
    functionBuilders.get(normalizeFuncName(name))
  }

  override def dropFunction(name: FunctionIdentifier): Boolean = synchronized {
    functionBuilders.remove(normalizeFuncName(name)).isDefined
  }

  override def dropFunctionsInDatabase(namespace: FunctionIdentifier): Unit = synchronized {
    val toRemove = listFunction().filter { f =>
      f.copy(funcName = "") == namespace
    }
    toRemove.foreach(n => functionBuilders.remove(n))
  }

  override def clear(): Unit = synchronized {
    functionBuilders.clear()
  }
}

/**
 * A trivial catalog that returns an error when a function is requested. Used for testing when all
 * functions are already filled in and the analyzer needs only to resolve attribute references.
 */
trait EmptyFunctionRegistryBase[T] extends FunctionRegistryBase[T] {
  override def registerFunction(
      name: FunctionIdentifier, info: ExpressionInfo, builder: FunctionBuilder): Unit = {
    throw SparkUnsupportedOperationException()
  }

  override def lookupFunction(name: FunctionIdentifier, children: Seq[Expression]): T = {
    throw SparkUnsupportedOperationException()
  }

  override def listFunction(): Seq[FunctionIdentifier] = {
    throw SparkUnsupportedOperationException()
  }

  override def lookupFunctionEntry(
      name: FunctionIdentifier): Option[(ExpressionInfo, FunctionBuilder)] = {
    throw SparkUnsupportedOperationException()
  }

  override def dropFunction(name: FunctionIdentifier): Boolean = {
    throw SparkUnsupportedOperationException()
  }

  override def dropFunctionsInDatabase(namespace: FunctionIdentifier): Unit = {}

  override def clear(): Unit = {
    throw SparkUnsupportedOperationException()
  }
}

trait FunctionRegistry extends FunctionRegistryBase[Expression] {

  /** Create a copy of this registry with identical functions as this registry. */
  override def clone(): FunctionRegistry = throw new CloneNotSupportedException()
}

class SimpleFunctionRegistry
    extends SimpleFunctionRegistryBase[Expression]
    with FunctionRegistry {

  override def clone(): SimpleFunctionRegistry = synchronized {
    val registry = new SimpleFunctionRegistry
    functionBuilders.iterator.foreach { case (name, (info, builder)) =>
      registry.internalRegisterFunction(name, info, builder)
    }
    registry
  }
}

/**
 * A mixin for builtin-only registries that accepts any identifier and normalizes
 * it to the builtin 3-part key (system.builtin.funcName). This allows callers to
 * look up builtins by simple name without constructing a fully qualified identifier.
 */
trait BuiltinRegistryMixin[T] extends SimpleFunctionRegistryBase[T] {
  override protected def normalizeFuncName(name: FunctionIdentifier): FunctionIdentifier =
    super.normalizeFuncName(FunctionRegistry.builtinFunctionIdentifier(name.funcName))
}

object EmptyFunctionRegistry
    extends EmptyFunctionRegistryBase[Expression]
    with FunctionRegistry {

  override def clone(): FunctionRegistry = this
}

object FunctionRegistry {

  type FunctionBuilder = Seq[Expression] => Expression

  /** Returns the 3-part identifier for a builtin function: system.builtin.funcName. */
  private[sql] def builtinFunctionIdentifier(name: String): FunctionIdentifier =
    new FunctionIdentifier(
      name.toLowerCase(Locale.ROOT),
      Some(CatalogManager.BUILTIN_NAMESPACE),
      Some(CatalogManager.SYSTEM_CATALOG_NAME))

  /** True if `name` is that of a builtin that needs `spark.sql.objectType.enabled`. */
  private[sql] def isObjectFunction(name: String): Boolean =
    objectFunctions.contains(name.toLowerCase(Locale.ROOT))

  private val objectFunctions = Set("object", "object_append", "object_delete", "object_pick")

  /** True if `name` is that of a builtin that needs `spark.sql.fileType.enabled`. */
  private[sql] def isFileFunction(name: String): Boolean =
    fileFunctions.contains(name.toLowerCase(Locale.ROOT))

  private val fileFunctions =
    Set("to_file", "try_to_file", "create_file", "copy_file", "try_copy_file")

  val FUNC_ALIAS = TreeNodeTag[String]("functionAliasName")

  // ==============================================================================================
  //                          The guideline for adding SQL functions
  // ==============================================================================================
  // To add a SQL function, we usually need to create a new `Expression` for the function, and
  // implement the function logic in both the interpretation code path and codegen code path of the
  // `Expression`. We also need to define the type coercion behavior for the function inputs, by
  // extending `ImplicitCastInputTypes` or updating type coercion rules directly.
  //
  // It's much simpler if the SQL function can be implemented with existing expression(s). There are
  // a few cases:
  //   - The function is simply an alias of another function. We can just register the same
  //     expression with a different function name, e.g. `expression[Rand]("random", true)`.
  //   - The function is mostly the same with another function, but has a different parameter list.
  //     We can use `RuntimeReplaceable` to create a new expression, which can customize the
  //     parameter list and analysis behavior (type coercion). The `RuntimeReplaceable` expression
  //     will be replaced by the actual expression at the end of analysis. See `Left` as an example.
  //   - The function can be implemented by combining some existing expressions. We can use
  //     `RuntimeReplaceable` to define the combination. See `ParseToDate` as an example.
  //     To inherit the analysis behavior from the replacement expression
  //     mix-in `InheritAnalysisRules` with `RuntimeReplaceable`. See `TryAdd` as an example.
  //   - For `AggregateFunction`, `RuntimeReplaceableAggregate` should be mixed-in. See
  //     `CountIf` as an example.
  //
  // Sometimes, multiple functions share the same/similar expression replacement logic and it's
  // tedious to create many similar `RuntimeReplaceable` expressions. We can use `ExpressionBuilder`
  // to share the replacement logic. See `ParseToTimestampLTZExpressionBuilder` as an example.
  //
  // With these tools, we can even implement a new SQL function with a Java (static) method, and
  // then create a `RuntimeReplaceable` expression to call the Java method with `Invoke` or
  // `StaticInvoke` expression. By doing so we don't need to implement codegen for new functions
  // anymore. See `AesEncrypt`/`AesDecrypt` as an example.
  private type FunctionRegistryEntry = (String, (ExpressionInfo, FunctionBuilder))

  private def conditionalExpressions: Seq[FunctionRegistryEntry] = Seq(
    // conditional functions
    expression[Coalesce]("coalesce"),
    expression[If]("if"),
    expression[Nvl]("ifnull", setAlias = true),
    expression[NaNvl]("nanvl"),
    expression[NullIf]("nullif"),
    expression[NullIfZero]("nullifzero"),
    expression[Nvl]("nvl"),
    expression[Nvl2]("nvl2"),
    expression[ZeroIfNull]("zeroifnull"),
    CaseWhen.registryEntry,
    expression[Between]("between")
  )

  private def predicateExpressions: Seq[FunctionRegistryEntry] = Seq(
    // predicate functions
    expression[IsNaN]("isnan"),
    expression[IsNull]("isnull"),
    expression[IsNotNull]("isnotnull"),
    expression[Like]("like"),
    expression[ILike]("ilike"),
    expression[RLike]("rlike"),
    expression[RLike]("regexp_like", true, Some("3.2.0")),
    expression[RLike]("regexp", true, Some("3.2.0")),
    expression[EqualNull]("equal_null"),
    expression[And]("and"),
    expression[In]("in"),
    expression[Not]("not"),
    expression[Or]("or"),
    expression[EqualNullSafe]("<=>"),
    expression[EqualTo]("="),
    expression[EqualTo]("=="),
    expression[GreaterThan](">"),
    expression[GreaterThanOrEqual](">="),
    expression[LessThan]("<"),
    expression[LessThanOrEqual]("<="),
    expression[Not]("!")
  )

  private def mathExpressions: Seq[FunctionRegistryEntry] = Seq(
    // math functions
    expression[Abs]("abs"),
    expression[Greatest]("greatest"),
    expression[Least]("least"),
    expression[Rand]("rand"),
    expression[Rand]("random", true, Some("3.0.0")),
    expression[Randn]("randn"),
    expression[Uniform]("uniform"),
    expression[Acos]("acos"),
    expression[Acosh]("acosh"),
    expression[Asin]("asin"),
    expression[Asinh]("asinh"),
    expression[Atan]("atan"),
    expression[Atan2]("atan2"),
    expression[Atanh]("atanh"),
    expression[Bin]("bin"),
    expression[BRound]("bround"),
    expression[Cbrt]("cbrt"),
    expressionBuilder("ceil", CeilExpressionBuilder),
    expressionBuilder("ceiling", CeilExpressionBuilder, true),
    expression[Cos]("cos"),
    expression[Sec]("sec"),
    expression[Cosh]("cosh"),
    expression[Conv]("conv"),
    expression[ToDegrees]("degrees"),
    expression[EulerNumber]("e"),
    expression[Exp]("exp"),
    expression[Expm1]("expm1"),
    expressionBuilder("floor", FloorExpressionBuilder),
    expression[Factorial]("factorial"),
    expression[Gcd]("gcd"),
    expression[Hex]("hex"),
    expression[Hypot]("hypot"),
    expression[Lcm]("lcm"),
    expression[Logarithm]("log"),
    expression[Log10]("log10"),
    expression[Log1p]("log1p"),
    expression[Log2]("log2"),
    expression[Log]("ln"),
    expression[Remainder]("mod", true, Some("2.3.0")),
    expression[UnaryMinus]("negative", true),
    expression[Pi]("pi"),
    expression[Pmod]("pmod"),
    expression[UnaryPositive]("positive"),
    expression[Pow]("pow", true),
    expression[Pow]("power"),
    expression[ToRadians]("radians"),
    expression[Rint]("rint"),
    expression[Round]("round"),
    expression[Truncate]("truncate"),
    expression[Signum]("sign", true),
    expression[Signum]("signum"),
    expression[Sin]("sin"),
    expression[Csc]("csc"),
    expression[Sinh]("sinh"),
    expression[Sqrt]("sqrt"),
    expression[Tan]("tan"),
    expression[Cot]("cot"),
    expression[Tanh]("tanh"),
    expression[WidthBucket]("width_bucket"),
    expression[Add]("+"),
    expression[Subtract]("-"),
    expression[Multiply]("*"),
    expression[Divide]("/"),
    expression[IntegralDivide]("div"),
    expression[Remainder]("%"),
    expression[TryAdd]("try_add"),
    expression[TryDivide]("try_divide"),
    expression[TryMod]("try_mod"),
    expression[TrySubtract]("try_subtract"),
    expression[TryMultiply]("try_multiply"),
    expression[TryAbs]("try_abs"),
    expression[TryNegative]("try_negative"),
    expression[Unhex]("unhex")
  )

  private def stringExpressions: Seq[FunctionRegistryEntry] = Seq(
    // string functions
    expression[RandStr]("randstr"),
    expression[TryToBinary]("try_to_binary"),
    expression[Ascii]("ascii"),
    expression[Chr]("char", true),
    expression[Chr]("chr"),
    expressionBuilder("collate", CollateExpressionBuilder),
    expression[Collation]("collation"),
    expressionBuilder("contains", ContainsExpressionBuilder),
    expressionBuilder("startswith", StartsWithExpressionBuilder),
    expressionBuilder("endswith", EndsWithExpressionBuilder),
    expression[Base64]("base64"),
    expression[Base32]("to_base32"),
    expression[BitLength]("bit_length"),
    expression[Length]("char_length", true, Some("2.3.0")),
    expression[Length]("character_length", true, Some("2.3.0")),
    expression[ConcatWs]("concat_ws"),
    expression[Decode]("decode"),
    expression[Elt]("elt"),
    expression[Encode]("encode"),
    expression[FindInSet]("find_in_set"),
    expression[FormatNumber]("format_number"),
    expression[FormatString]("format_string"),
    expression[ToNumber]("to_number"),
    expression[TryToNumber]("try_to_number"),
    expressionBuilder("to_char", ToCharacterBuilder),
    expressionBuilder("to_varchar", ToCharacterBuilder, setAlias = true, Some("3.5.0")),
    expression[InitCap]("initcap"),
    expressionBuilder("instr", StringInstrExpressionBuilder),
    expression[Lower]("lcase", true),
    expression[Length]("length"),
    expression[Length]("len", setAlias = true, Some("3.4.0")),
    expression[Levenshtein]("levenshtein"),
    expression[JaroWinkler]("jaro_winkler_similarity"),
    expression[Luhncheck]("luhn_check"),
    expression[Lower]("lower"),
    expression[OctetLength]("octet_length"),
    expression[StringLocate]("locate"),
    expressionBuilder("lpad", LPadExpressionBuilder),
    expression[StringTrimLeft]("ltrim"),
    expression[StringLocate]("position", true, Some("2.3.0")),
    expression[FormatString]("printf", true),
    expression[RegExpExtract]("regexp_extract"),
    expression[RegExpExtractAll]("regexp_extract_all"),
    expression[RegExpReplace]("regexp_replace"),
    expression[StringRepeat]("repeat"),
    expression[StringReplace]("replace"),
    expression[Overlay]("overlay"),
    expressionBuilder("rpad", RPadExpressionBuilder),
    expression[StringTrimRight]("rtrim"),
    expression[Sentences]("sentences"),
    expression[SoundEx]("soundex"),
    expression[StringSpace]("space"),
    expression[StringSplit]("split"),
    expression[SplitPart]("split_part"),
    expression[Substring]("substr", true),
    expression[Substring]("substring"),
    expression[Left]("left"),
    expression[Right]("right"),
    expression[SubstringIndex]("substring_index"),
    expression[StringTranslate]("translate"),
    expression[StringTrim]("trim"),
    expression[StringTrimBoth]("btrim"),
    expression[Upper]("ucase", true),
    expression[UnBase64]("unbase64"),
    expression[UnBase32]("from_base32"),
    expression[Upper]("upper"),
    expression[RegExpCount]("regexp_count"),
    expression[RegExpSubStr]("regexp_substr"),
    expression[RegExpInStr]("regexp_instr"),
    expression[IsValidUTF8]("is_valid_utf8"),
    expression[MakeValidUTF8]("make_valid_utf8"),
    expression[ValidateUTF8]("validate_utf8"),
    expression[TryValidateUTF8]("try_validate_utf8"),
    expression[Quote]("quote"),
    expression[Normalize]("normalize"),
    expression[ToBinary]("to_binary"),
    expressionBuilder("mask", MaskExpressionBuilder)
  )

  private def bitwiseExpressions: Seq[FunctionRegistryEntry] = Seq(
    // bitwise functions
    expression[ShiftLeft]("shiftleft"),
    expression[ShiftRight]("shiftright"),
    expression[ShiftRightUnsigned]("shiftrightunsigned"),
    expression[BitwiseAnd]("&"),
    expression[BitwiseNot]("~"),
    expression[BitwiseOr]("|"),
    expression[BitwiseXor]("^"),
    expression[ShiftLeft]("<<", true, Some("4.0.0")),
    expression[ShiftRight](">>", true, Some("4.0.0")),
    expression[ShiftRightUnsigned](">>>", true, Some("4.0.0")),
    expression[BitwiseCount]("bit_count"),
    expression[BitwiseGet]("bit_get"),
    expression[BitwiseGet]("getbit", true)
  )

  private def datetimeExpressions: Seq[FunctionRegistryEntry] = Seq(
    // datetime functions
    expressionBuilder("try_to_timestamp", TryToTimestampExpressionBuilder, setAlias = true),
    expressionBuilder("try_to_date", TryToDateExpressionBuilder, setAlias = true),
    expressionBuilder("try_to_time", TryToTimeExpressionBuilder, setAlias = true),
    expression[TryMakeInterval]("try_make_interval"),
    expression[AddMonths]("add_months"),
    expression[CurrentDate]("current_date"),
    expressionBuilder("curdate", CurDateExpressionBuilder, setAlias = true),
    expressionBuilder("current_timestamp", CurrentTimestampExpressionBuilder),
    expression[CurrentTime]("current_time"),
    expression[CurrentTime]("localtime", since = Some("4.3.0")),
    expression[CurrentTimeZone]("current_timezone"),
    expressionBuilder("localtimestamp", LocalTimestampExpressionBuilder),
    expression[DateDiff]("datediff"),
    expression[DateDiff]("date_diff", setAlias = true, Some("3.4.0")),
    expression[DateAdd]("date_add"),
    expression[DateAdd]("dateadd", setAlias = true, Some("3.4.0")),
    expression[DateFormatClass]("date_format"),
    expression[DateSub]("date_sub"),
    expression[DayOfMonth]("day", true),
    expression[DayOfYear]("dayofyear"),
    expression[DayOfMonth]("dayofmonth"),
    expression[FromUnixTime]("from_unixtime"),
    expression[FromUTCTimestamp]("from_utc_timestamp"),
    expressionBuilder("hour", HourExpressionBuilder),
    expression[LastDay]("last_day"),
    expressionBuilder("minute", MinuteExpressionBuilder),
    expression[Month]("month"),
    expression[MonthsBetween]("months_between"),
    expression[NextDay]("next_day"),
    expressionBuilder("now", NowExpressionBuilder),
    expression[Quarter]("quarter"),
    expressionBuilder("second", SecondExpressionBuilder),
    expressionBuilder("to_timestamp", ParseToTimestampExpressionBuilder),
    expression[ParseToDate]("to_date"),
    expression[TimeDiff]("time_diff"),
    expression[ToTime]("to_time"),
    expression[ToUnixTimestamp]("to_unix_timestamp"),
    expression[ToUTCTimestamp]("to_utc_timestamp"),
    // We keep the 2 expression builders below to have different function docs.
    expressionBuilder("to_timestamp_ntz", ParseToTimestampNTZExpressionBuilder, setAlias = true),
    expressionBuilder("to_timestamp_ltz", ParseToTimestampLTZExpressionBuilder, setAlias = true),
    expression[TruncDate]("trunc"),
    expression[TruncTimestamp]("date_trunc"),
    expression[UnixTimestamp]("unix_timestamp"),
    expression[DayOfWeek]("dayofweek"),
    expression[WeekDay]("weekday"),
    expression[DayName]("dayname"),
    expression[WeekOfYear]("weekofyear"),
    expression[Year]("year"),
    expression[TimeWindow]("window"),
    expression[SessionWindow]("session_window"),
    expression[WindowTime]("window_time"),
    expression[MakeDate]("make_date"),
    expression[MakeTime]("make_time"),
    expression[TimeTrunc]("time_trunc"),
    expression[TimeFromSeconds]("time_from_seconds"),
    expression[TimeFromMillis]("time_from_millis"),
    expression[TimeFromMicros]("time_from_micros"),
    expression[TimeToSeconds]("time_to_seconds"),
    expression[TimeToMillis]("time_to_millis"),
    expression[TimeToMicros]("time_to_micros"),
    expressionBuilder("make_timestamp", MakeTimestampExpressionBuilder),
    expressionBuilder("try_make_timestamp", TryMakeTimestampExpressionBuilder),
    expression[MonthName]("monthname"),
    // We keep the 2 expression builders below to have different function docs.
    expressionBuilder("make_timestamp_ntz", MakeTimestampNTZExpressionBuilder, setAlias = true),
    expressionBuilder("make_timestamp_ltz", MakeTimestampLTZExpressionBuilder, setAlias = true),
    expressionBuilder(
      "try_make_timestamp_ntz", TryMakeTimestampNTZExpressionBuilder, setAlias = true),
    expressionBuilder(
      "try_make_timestamp_ltz", TryMakeTimestampLTZExpressionBuilder, setAlias = true),
    expression[MakeInterval]("make_interval"),
    expression[MakeDTInterval]("make_dt_interval"),
    expression[MakeYMInterval]("make_ym_interval"),
    expression[Extract]("extract"),
    // We keep the `DatePartExpressionBuilder` to have different function docs.
    expressionBuilder("date_part", DatePartExpressionBuilder, setAlias = true),
    expressionBuilder("datepart", DatePartExpressionBuilder, setAlias = true, Some("3.4.0")),
    expression[DateFromUnixDate]("date_from_unix_date"),
    expression[UnixDate]("unix_date"),
    expression[SecondsToTimestamp]("timestamp_seconds"),
    expression[MillisToTimestamp]("timestamp_millis"),
    expression[MicrosToTimestamp]("timestamp_micros"),
    expression[NanosToTimestamp]("timestamp_nanos"),
    expression[UnixSeconds]("unix_seconds"),
    expression[UnixMillis]("unix_millis"),
    expression[UnixMicros]("unix_micros"),
    expression[UnixNanos]("unix_nanos"),
    expression[ConvertTimezone]("convert_timezone"),
    expressionBuilder("time_bucket", TimeBucketExpressionBuilder)
  )

  private def hashExpressions: Seq[FunctionRegistryEntry] = Seq(
    // hash functions
    expression[Crc32]("crc32"),
    expression[Md5]("md5"),
    expression[Murmur3Hash]("hash"),
    expression[XxHash64]("xxhash64"),
    expression[Xxh364]("xxh3_64"),
    expression[Xxh3128]("xxh3_128"),
    expression[FarmFingerprint]("farm_fingerprint"),
    expression[Sha1]("sha", true),
    expression[Sha1]("sha1"),
    expression[Sha2]("sha2")
  )

  private def collectionExpressions: Seq[FunctionRegistryEntry] = Seq(
    // collection functions
    expression[TryElementAt]("try_element_at"),
    expression[ElementAt]("element_at"),
    expression[Size]("size"),
    expression[Size]("cardinality", true, Some("2.4.0")),
    expression[Reverse]("reverse"),
    expression[Concat]("concat")
  )

  private def lambdaExpressions: Seq[FunctionRegistryEntry] = Seq(
    // lambda functions
    expression[ArraySort]("array_sort"),
    expression[ArrayTransform]("transform"),
    expression[MapFilter]("map_filter"),
    expression[ArrayFilter]("filter"),
    expression[ArrayExists]("exists"),
    expression[ArrayForAll]("forall"),
    expression[ArrayAggregate]("aggregate"),
    expression[ArrayAggregate]("reduce", setAlias = true, Some("3.4.0")),
    expression[TransformValues]("transform_values"),
    expression[TransformKeys]("transform_keys"),
    expression[MapZipWith]("map_zip_with"),
    expression[ZipWith]("zip_with")
  )

  private def arrayExpressions: Seq[FunctionRegistryEntry] = Seq(
    // array functions
    expression[CreateArray]("array"),
    expression[ArrayContains]("array_contains"),
    expression[ArraysOverlap]("arrays_overlap"),
    expression[ArrayInsert]("array_insert"),
    expression[ArrayIntersect]("array_intersect"),
    expression[ArrayJoin]("array_join"),
    expression[ArrayPosition]("array_position"),
    expression[ArraySize]("array_size"),
    expression[ArrayExcept]("array_except"),
    expression[ArrayUnion]("array_union"),
    expression[ArrayCompact]("array_compact"),
    expression[Slice]("slice"),
    expression[TrimArray]("trim_array"),
    expression[ArraysZip]("arrays_zip"),
    expression[SortArray]("sort_array"),
    expression[Shuffle]("shuffle"),
    expression[ArrayMin]("array_min"),
    expression[ArrayMax]("array_max"),
    expression[ArrayAppend]("array_append"),
    expression[Flatten]("flatten"),
    expression[Sequence]("sequence"),
    expression[ArrayRepeat]("array_repeat"),
    expression[ArrayRemove]("array_remove"),
    expression[ArrayPrepend]("array_prepend"),
    expression[ArrayDistinct]("array_distinct"),
    expression[Get]("get")
  )

  private def structExpressions: Seq[FunctionRegistryEntry] = Seq(
    // struct functions
    expression[CreateNamedStruct]("named_struct"),
    expressionBuilder("object", CreateSqlObjectExpressionBuilder),
    expressionBuilder("object_append", ObjectAppendExpressionBuilder),
    expressionBuilder("object_delete", ObjectDeleteExpressionBuilder),
    expressionBuilder("object_pick", ObjectPickExpressionBuilder),
    CreateStruct.registryEntry
  )

  private def mapExpressions: Seq[FunctionRegistryEntry] = Seq(
    // map functions
    expression[StringToMap]("str_to_map"),
    expression[CreateMap]("map"),
    expression[MapContainsKey]("map_contains_key"),
    expression[MapFromArrays]("map_from_arrays"),
    expression[MapKeys]("map_keys"),
    expression[MapValues]("map_values"),
    expression[MapEntries]("map_entries"),
    expression[MapFromEntries]("map_from_entries"),
    expression[MapConcat]("map_concat")
  )

  private def aggregateExpressions: Seq[FunctionRegistryEntry] = Seq(
    // aggregate functions
    expressionBuilder("try_avg", TryAverageExpressionBuilder, setAlias = true),
    expressionBuilder("try_sum", TrySumExpressionBuilder, setAlias = true),
    expression[HyperLogLogPlusPlus]("approx_count_distinct"),
    expression[Average]("avg"),
    expression[Corr]("corr"),
    expression[Count]("count"),
    expression[CountIf]("count_if"),
    expression[CovPopulation]("covar_pop"),
    expression[CovSample]("covar_samp"),
    expression[First]("first"),
    expression[First]("first_value", true),
    expression[AnyValue]("any_value"),
    expression[Kurtosis]("kurtosis"),
    expression[Last]("last"),
    expression[Last]("last_value", true),
    expression[Max]("max"),
    expressionBuilder("max_by", MaxByBuilder),
    expression[Average]("mean", true),
    expression[Min]("min"),
    expressionBuilder("min_by", MinByBuilder),
    expression[Percentile]("percentile"),
    expressionBuilder("percentile_cont", PercentileContBuilder),
    expressionBuilder("percentile_disc", PercentileDiscBuilder),
    expression[Median]("median"),
    expression[Skewness]("skewness"),
    expression[ApproximatePercentile]("percentile_approx"),
    expression[ApproximatePercentile]("approx_percentile", true),
    expression[HistogramNumeric]("histogram_numeric"),
    expression[StddevSamp]("std", true),
    expression[StddevSamp]("stddev", true),
    expression[StddevPop]("stddev_pop"),
    expression[StddevSamp]("stddev_samp"),
    expression[Sum]("sum"),
    expression[VarianceSamp]("variance", true),
    expression[VariancePop]("var_pop"),
    expression[VarianceSamp]("var_samp"),
    expression[CollectList]("collect_list"),
    expression[CollectList]("array_agg", true, Some("3.3.0")),
    expression[CollectSet]("collect_set"),
    expression[CollectUnion]("collect_union"),
    expression[ListAgg]("listagg"),
    expression[ListAgg]("string_agg", setAlias = true),
    expressionBuilder("count_min_sketch", CountMinSketchAggExpressionBuilder),
    expression[BoolAnd]("every", true),
    expression[BoolAnd]("bool_and"),
    expression[BoolOr]("any", true),
    expression[BoolOr]("some", true),
    expression[BoolOr]("bool_or"),
    expression[RegrCount]("regr_count"),
    expression[RegrAvgX]("regr_avgx"),
    expression[RegrAvgY]("regr_avgy"),
    expression[RegrR2]("regr_r2"),
    expression[RegrSXX]("regr_sxx"),
    expression[RegrSXY]("regr_sxy"),
    expression[RegrSYY]("regr_syy"),
    expression[RegrSlope]("regr_slope"),
    expression[RegrIntercept]("regr_intercept"),
    expressionBuilder("mode", ModeBuilder),
    expression[HllSketchAgg]("hll_sketch_agg"),
    expression[HllUnionAgg]("hll_union_agg"),
    expression[ApproxTopK]("approx_top_k"),
    expression[ThetaSketchAgg]("theta_sketch_agg"),
    expression[ThetaUnionAgg]("theta_union_agg"),
    expression[ThetaIntersectionAgg]("theta_intersection_agg"),
    expression[ApproxTopKAccumulate]("approx_top_k_accumulate"),
    expression[ApproxTopKCombine]("approx_top_k_combine"),
    expression[KllSketchAggBigint]("kll_sketch_agg_bigint"),
    expression[KllSketchAggFloat]("kll_sketch_agg_float"),
    expression[KllSketchAggDouble]("kll_sketch_agg_double"),
    expression[KllMergeAggBigint]("kll_merge_agg_bigint"),
    expression[KllMergeAggFloat]("kll_merge_agg_float"),
    expression[KllMergeAggDouble]("kll_merge_agg_double"),
    expression[TupleIntersectionAggDouble]("tuple_intersection_agg_double"),
    expression[TupleIntersectionAggInteger]("tuple_intersection_agg_integer"),
    expressionBuilder("tuple_sketch_agg_double", TupleSketchAggDoubleExpressionBuilder),
    expressionBuilder("tuple_sketch_agg_integer", TupleSketchAggIntegerExpressionBuilder),
    expressionBuilder("tuple_union_agg_double", TupleUnionAggDoubleExpressionBuilder),
    expressionBuilder("tuple_union_agg_integer", TupleUnionAggIntegerExpressionBuilder),
    expression[Measure]("measure"),
    expression[Grouping]("grouping"),
    expression[GroupingID]("grouping_id"),
    expression[BitAndAgg]("bit_and"),
    expression[BitOrAgg]("bit_or"),
    expression[BitXorAgg]("bit_xor"),
    expression[BitmapConstructAgg]("bitmap_construct_agg"),
    expression[BitmapOrAgg]("bitmap_or_agg"),
    expression[BitmapAndAgg]("bitmap_and_agg"),
    expression[BitmapXorAgg]("bitmap_xor_agg")
  )

  private def windowExpressions: Seq[FunctionRegistryEntry] = Seq(
    // window functions
    expression[Lead]("lead"),
    expression[Lag]("lag"),
    expression[RowNumber]("row_number"),
    expression[CumeDist]("cume_dist"),
    expression[NthValue]("nth_value"),
    expression[NTile]("ntile"),
    expression[Rank]("rank"),
    expression[DenseRank]("dense_rank"),
    expression[PercentRank]("percent_rank"),
    expressionBuilder("counter_diff", CounterDiffExpressionBuilder),
    expressionBuilder("interpolate_ffill", InterpolateFFillExpressionBuilder),
    expressionBuilder("interpolate_bfill", InterpolateBFillExpressionBuilder),
    expressionBuilder("interpolate_linear", InterpolateLinearExpressionBuilder)
  )

  private def generatorExpressions: Seq[FunctionRegistryEntry] = Seq(
    // generator functions
    expressionBuilder("explode", ExplodeExpressionBuilder),
    expressionGeneratorBuilderOuter("explode_outer", ExplodeExpressionBuilder),
    expressionBuilder("inline", InlineExpressionBuilder),
    expressionGeneratorBuilderOuter("inline_outer", InlineExpressionBuilder),
    expressionBuilder("posexplode", PosExplodeExpressionBuilder),
    expressionGeneratorBuilderOuter("posexplode_outer", PosExplodeExpressionBuilder),
    expression[Stack]("stack")
  )

  private def conversionExpressions: Seq[FunctionRegistryEntry] = Seq(
    // conversion functions
    expression[Cast]("cast"),
    // Cast aliases (SPARK-16730)
    castAlias("boolean", BooleanType),
    castAlias("tinyint", ByteType),
    castAlias("smallint", ShortType),
    castAlias("int", IntegerType),
    castAlias("bigint", LongType),
    castAlias("float", FloatType),
    castAlias("double", DoubleType),
    castAlias("decimal", DecimalType.USER_DEFAULT),
    castAlias("date", DateType),
    castAlias("timestamp", TimestampType),
    castAlias("time", TimeType()),
    castAlias("binary", BinaryType),
    castAlias("string", StringType),
    // FILE values from paths
    expression[ToFile]("to_file"),
    expression[TryToFile]("try_to_file")
  )

  private def csvExpressions: Seq[FunctionRegistryEntry] = Seq(
    // CSV functions
    expression[CsvToStructs]("from_csv"),
    expression[SchemaOfCsv]("schema_of_csv"),
    expression[StructsToCsv]("to_csv")
  )

  // Built-in forms of the SQL:2016 JSON constructor and path functions. `AstBuilder` routes
  // clause-free calls here so a same-named routine can shadow them; a call with a nested JSON
  // producer argument routes as a `RoutedJsonConstructor`. Calls with a clause or explicit
  // FORMAT JSON always mean the built-in.
  private val routedSqlJsonFunctionEntries: Seq[FunctionRegistryEntry] = Seq(
    expressionBuilder("json_value", JsonValueExpressionBuilder),
    expressionBuilder("json_query", JsonQueryExpressionBuilder),
    expressionBuilder("json_exists", JsonExistsExpressionBuilder),
    expressionBuilder("json_array", JsonArrayExpressionBuilder),
    expressionBuilder("json_object", JsonObjectExpressionBuilder)
  )

  private def jsonExpressions: Seq[FunctionRegistryEntry] = Seq(
    // JSON functions
    expression[GetJsonObject]("get_json_object"),
    expression[JsonTuple]("json_tuple"),
    expression[StructsToJson]("to_json"),
    expression[JsonToStructs]("from_json"),
    expression[SchemaOfJson]("schema_of_json"),
    expression[LengthOfJsonArray]("json_array_length"),
    expression[JsonObjectKeys]("json_object_keys"),
    expression[JsonTypeof]("json_typeof")
  ) ++ routedSqlJsonFunctionEntries

  /**
   * Names of the clause-free SQL/JSON functions that `AstBuilder` routes through
   * function resolution. This is the shared list backing the star owner check in
   * [[FunctionResolution.selectRoutedSqlJsonDirectStarOwner]], which derives its set from here
   * so a newly routed function is covered automatically, and adds the OBJECT constructor.
   * It is NOT a single source of truth for the whole feature: two sibling lists still need a
   * matching manual entry when a function is added or removed --
   *   1. the routed grammar branches in `AstBuilder`, and
   *   2. the `ResolverGuard.isGenerallySupportedExpression` allowlist (keyed on the concrete
   *      expression classes), so the single-pass resolver accepts the routed expression.
   */
  val routedSqlJsonFunctionNames: Set[String] =
    routedSqlJsonFunctionEntries.map(_._1).toSet

  private def variantExpressions: Seq[FunctionRegistryEntry] = Seq(
    // variant functions
    expressionBuilder("parse_json", ParseJsonExpressionBuilder),
    expressionBuilder("try_parse_json", TryParseJsonExpressionBuilder),
    expression[IsVariantNull]("is_variant_null"),
    expressionBuilder("variant_get", VariantGetExpressionBuilder),
    expressionBuilder("try_variant_get", TryVariantGetExpressionBuilder),
    expression[SchemaOfVariant]("schema_of_variant"),
    expression[SchemaOfVariantAgg]("schema_of_variant_agg"),
    expression[ToVariantObject]("to_variant_object"),
    expression[VariantFromArrays]("variant_from_arrays"),
    expression[VariantFromEntries]("variant_from_entries"),
    expression[IsValidVariant]("is_valid_variant"),
    expression[VariantDelete]("variant_delete"),
    expressionBuilder("variant_insert", VariantInsertExpressionBuilder),
    expressionBuilder("try_variant_insert", TryVariantInsertExpressionBuilder),
    expressionBuilder("variant_set", VariantSetExpressionBuilder),
    expressionBuilder("try_variant_set", TryVariantSetExpressionBuilder),
    expressionBuilder("variant_array_append", VariantArrayAppendExpressionBuilder),
    expressionBuilder("try_variant_array_append", TryVariantArrayAppendExpressionBuilder),
    expressionBuilder("variant_strip_nulls", VariantStripNullsExpressionBuilder),
    expression[VariantPick]("variant_pick")
  )

  private def xmlExpressions: Seq[FunctionRegistryEntry] = Seq(
    // XML functions
    expression[XPathList]("xpath"),
    expression[XPathBoolean]("xpath_boolean"),
    expression[XPathDouble]("xpath_double"),
    expression[XPathDouble]("xpath_number", true),
    expression[XPathFloat]("xpath_float"),
    expression[XPathInt]("xpath_int"),
    expression[XPathLong]("xpath_long"),
    expression[XPathShort]("xpath_short"),
    expression[XPathString]("xpath_string"),
    expression[XmlToStructs]("from_xml"),
    expression[SchemaOfXml]("schema_of_xml"),
    expression[StructsToXml]("to_xml")
  )

  private def urlExpressions: Seq[FunctionRegistryEntry] = Seq(
    // URL functions
    expression[TryUrlDecode]("try_url_decode"),
    expression[UrlEncode]("url_encode"),
    expression[UrlDecode]("url_decode"),
    expression[ParseUrl]("parse_url"),
    expression[TryParseUrl]("try_parse_url")
  )

  private def miscExpressions: Seq[FunctionRegistryEntry] = Seq(
    // misc functions
    expressionBuilder("create_file", CreateFileExpressionBuilder),
    expressionBuilder("copy_file", CopyFileExpressionBuilder),
    expressionBuilder("try_copy_file", TryCopyFileExpressionBuilder),
    expression[TryAesDecrypt]("try_aes_decrypt"),
    expression[TryReflect]("try_reflect"),
    expression[AssertTrue]("assert_true"),
    expressionBuilder("raise_error", RaiseErrorExpressionBuilder),
    expression[Uuid]("uuid"),
    uuidExpression[UuidV4]("uuidv4"),
    uuidExpression[UuidV7]("uuidv7"),
    uuidExpression[UuidExtractVersion]("uuid_extract_version"),
    uuidExpression[UuidExtractTimestamp]("uuid_extract_timestamp"),
    expression[AesEncrypt]("aes_encrypt"),
    expression[AesDecrypt]("aes_decrypt"),
    expression[Hmac]("hmac"),
    expression[SparkPartitionID]("spark_partition_id"),
    expression[InputFileName]("input_file_name"),
    expression[InputFileBlockStart]("input_file_block_start"),
    expression[InputFileBlockLength]("input_file_block_length"),
    expression[MonotonicallyIncreasingID]("monotonically_increasing_id"),
    expression[CurrentDatabase]("current_database"),
    expression[CurrentDatabase]("current_schema", true, Some("3.4.0")),
    expression[CurrentCatalog]("current_catalog"),
    expression[CurrentPath]("current_path", true, Some("4.2.0")),
    expression[CurrentUser]("current_user"),
    expression[CurrentUser]("user", true, Some("3.4.0")),
    expression[CurrentUser]("session_user", true, Some("4.0.0")),
    expression[CallMethodViaReflection]("reflect"),
    expression[CallMethodViaReflection]("java_method", true),
    expression[SparkVersion]("version"),
    expression[TypeOf]("typeof"),
    expression[BitmapBucketNumber]("bitmap_bucket_number"),
    expression[BitmapBitPosition]("bitmap_bit_position"),
    expression[BitmapCount]("bitmap_count"),
    expression[BitmapAnd]("bitmap_and"),
    expression[BitmapOr]("bitmap_or"),
    expression[BitmapAndNot]("bitmap_andnot"),
    expression[BitmapXor]("bitmap_xor"),
    expression[InetAton]("inet_aton"),
    expression[InetNtoa]("inet_ntoa"),
    expression[TryInetAton]("try_inet_aton"),
    expression[TryInetNtoa]("try_inet_ntoa")
  )

  private def dataSketchExpressions: Seq[FunctionRegistryEntry] = Seq(
    // Datasketch functions
    expression[HllSketchEstimate]("hll_sketch_estimate"),
    expression[HllUnion]("hll_union"),
    expression[ThetaSketchEstimate]("theta_sketch_estimate"),
    expression[ThetaUnion]("theta_union"),
    expression[ThetaDifference]("theta_difference"),
    expression[ThetaIntersection]("theta_intersection"),
    expression[ApproxTopKEstimate]("approx_top_k_estimate"),
    expression[TupleDifferenceDouble]("tuple_difference_double"),
    expression[TupleDifferenceInteger]("tuple_difference_integer"),
    expression[TupleDifferenceThetaDouble]("tuple_difference_theta_double"),
    expression[TupleDifferenceThetaInteger]("tuple_difference_theta_integer"),
    expression[TupleIntersectionDouble]("tuple_intersection_double"),
    expression[TupleIntersectionInteger]("tuple_intersection_integer"),
    expression[TupleIntersectionThetaDouble]("tuple_intersection_theta_double"),
    expression[TupleIntersectionThetaInteger]("tuple_intersection_theta_integer"),
    expression[TupleSketchEstimateDouble]("tuple_sketch_estimate_double"),
    expression[TupleSketchEstimateInteger]("tuple_sketch_estimate_integer"),
    expression[TupleSketchSummaryDouble]("tuple_sketch_summary_double"),
    expression[TupleSketchSummaryInteger]("tuple_sketch_summary_integer"),
    expression[TupleSketchThetaDouble]("tuple_sketch_theta_double"),
    expression[TupleSketchThetaInteger]("tuple_sketch_theta_integer"),
    expressionBuilder("tuple_union_double", TupleUnionDoubleExpressionBuilder),
    expressionBuilder("tuple_union_integer", TupleUnionIntegerExpressionBuilder),
    expressionBuilder("tuple_union_theta_double", TupleUnionThetaDoubleExpressionBuilder),
    expressionBuilder("tuple_union_theta_integer", TupleUnionThetaIntegerExpressionBuilder),
    expression[KllSketchToStringBigint]("kll_sketch_to_string_bigint"),
    expression[KllSketchToStringFloat]("kll_sketch_to_string_float"),
    expression[KllSketchToStringDouble]("kll_sketch_to_string_double"),
    expression[KllSketchGetNBigint]("kll_sketch_get_n_bigint"),
    expression[KllSketchGetNFloat]("kll_sketch_get_n_float"),
    expression[KllSketchGetNDouble]("kll_sketch_get_n_double"),
    expression[KllSketchMergeBigint]("kll_sketch_merge_bigint"),
    expression[KllSketchMergeFloat]("kll_sketch_merge_float"),
    expression[KllSketchMergeDouble]("kll_sketch_merge_double"),
    expression[KllSketchGetQuantileBigint]("kll_sketch_get_quantile_bigint"),
    expression[KllSketchGetQuantileFloat]("kll_sketch_get_quantile_float"),
    expression[KllSketchGetQuantileDouble]("kll_sketch_get_quantile_double"),
    expression[KllSketchGetRankBigint]("kll_sketch_get_rank_bigint"),
    expression[KllSketchGetRankFloat]("kll_sketch_get_rank_float"),
    expression[KllSketchGetRankDouble]("kll_sketch_get_rank_double")
  )

  private def avroExpressions: Seq[FunctionRegistryEntry] = Seq(
    // Avro functions
    expression[FromAvro]("from_avro"),
    expression[ToAvro]("to_avro"),
    expression[SchemaOfAvro]("schema_of_avro")
  )

  private def protobufExpressions: Seq[FunctionRegistryEntry] = Seq(
    // Protobuf functions
    expression[FromProtobuf]("from_protobuf"),
    expression[ToProtobuf]("to_protobuf")
  )

  private def spatialExpressions: Seq[FunctionRegistryEntry] = Seq(
    // ST geospatial functions
    expression[ST_AsBinary]("st_asbinary"),
    expression[ST_GeogFromWKB]("st_geogfromwkb"),
    expression[ST_GeomFromWKB]("st_geomfromwkb"),
    expression[ST_Srid]("st_srid"),
    expression[ST_SetSrid]("st_setsrid")
  )

  private def vectorExpressions: Seq[FunctionRegistryEntry] = Seq(
    // vector functions
    expression[VectorCosineSimilarity]("vector_cosine_similarity"),
    expression[VectorInnerProduct]("vector_inner_product"),
    expression[VectorL2Distance]("vector_l2_distance"),
    expression[VectorNorm]("vector_norm"),
    expression[VectorNormalize]("vector_normalize"),
    expression[VectorAvg]("vector_avg"),
    expression[VectorSum]("vector_sum")
  )

  // Keep registry entries aligned with their ExpressionInfo groups. Public APIs and documentation
  // use the corresponding taxonomy where applicable. Separate methods also limit the bytecode size
  // of the static initializer and leave enough headroom for coverage instrumentation.
  val expressions: Map[String, (ExpressionInfo, FunctionBuilder)] = Seq(
    conditionalExpressions,
    predicateExpressions,
    mathExpressions,
    stringExpressions,
    bitwiseExpressions,
    datetimeExpressions,
    hashExpressions,
    collectionExpressions,
    lambdaExpressions,
    arrayExpressions,
    structExpressions,
    mapExpressions,
    aggregateExpressions,
    windowExpressions,
    generatorExpressions,
    conversionExpressions,
    csvExpressions,
    jsonExpressions,
    variantExpressions,
    xmlExpressions,
    urlExpressions,
    miscExpressions,
    dataSketchExpressions,
    avroExpressions,
    protobufExpressions,
    spatialExpressions,
    vectorExpressions
  ).flatten.toMap

  // BuiltinRegistryMixin normalizes any name to the builtin 3-part key (system.builtin.name).
  val builtin: SimpleFunctionRegistry = {
    val fr = new SimpleFunctionRegistry with BuiltinRegistryMixin[Expression]
    expressions.foreach {
      case (name, (info, builder)) =>
        fr.registerFunction(FunctionIdentifier(name), info, builder)
    }
    fr
  }

  /**
   * Builtin function identifiers known to SHOW FUNCTIONS / SessionCatalog.
   * Starts as the catalyst [[builtin]] set; sql/core-only builtins (e.g. parse_sql)
   * are added later via [[registerExtraBuiltin]].
   */
  @volatile private var _functionSet: Set[FunctionIdentifier] = builtin.listFunction().toSet

  def functionSet: Set[FunctionIdentifier] = _functionSet

  /**
   * Registers a builtin that cannot live in catalyst (e.g. depends on SparkSqlParser
   * in sql/core). Updates both [[builtin]] (so session clones / catalog reset see it)
   * and [[functionSet]] (so SHOW FUNCTIONS classifies it as SYSTEM, not USER).
   */
  private[sql] def registerExtraBuiltin(
      name: String,
      info: ExpressionInfo,
      builder: FunctionBuilder): Unit = synchronized {
    val id = builtinFunctionIdentifier(name)
    builtin.registerFunction(id, info, builder)
    _functionSet = _functionSet + id
  }

  /** Registry for internal functions used by Connect and the Column API. */
  private[sql] val internal: SimpleFunctionRegistry =
    new SimpleFunctionRegistry with BuiltinRegistryMixin[Expression]

  private[spark] def registerInternalExpression[T <: Expression : ClassTag](
      name: String,
      setAlias: Boolean = false): Unit = {
    val (info, builder) = FunctionRegistryBase.build[T](name, None)
    val newBuilder = if (setAlias) {
      (expressions: Seq[Expression]) => {
        val expr = builder(expressions)
        expr.setTagValue(FUNC_ALIAS, name)
        expr
      }
    } else {
      builder
    }
    // BuiltinRegistryMixin normalizes to the builtin 3-part key (system.builtin.name).
    internal.registerFunction(FunctionIdentifier(name), info, newBuilder)
  }

  private def registerInternalExpressions(): Unit = {
    registerInternalExpression[Product]("product")
    // `DataFrameStatFunctions.bloomFilter` gets the bloom filter of the size it asks for. The max
    // numbers of items and bits of runtime bloom filters do not cap it.
    val (bloomFilterInfo, bloomFilterBuilder) =
      FunctionRegistryBase.build[BloomFilterAggregate]("bloom_filter_agg", None)
    internal.registerFunction(FunctionIdentifier("bloom_filter_agg"), bloomFilterInfo,
      bloomFilterBuilder.andThen(_.copy(capped = false)))
    registerInternalExpression[CollectTopK]("collect_top_k")
    registerInternalExpression[TimestampAdd]("timestampadd")
    registerInternalExpression[TimestampDiff]("timestampdiff")
    registerInternalExpression[Bucket]("bucket")
    registerInternalExpression[Years]("years")
    registerInternalExpression[Months]("months")
    registerInternalExpression[Days]("days")
    registerInternalExpression[Hours]("hours")
    registerInternalExpression[UnwrapUDT]("unwrap_udt")
    registerInternalExpression[WrapUDT]("wrap_udt")
    registerInternalExpression[MonotonicallyIncreasingID]("distributed_id", setAlias = true)
    registerInternalExpression[DistributedSequenceID]("distributed_sequence_id")
    registerInternalExpression[PandasProduct]("pandas_product")
    registerInternalExpression[PandasMod]("pandas_mod")
    registerInternalExpression[PandasStddev]("pandas_stddev")
    registerInternalExpression[PandasVariance]("pandas_var")
    registerInternalExpression[PandasSkewness]("pandas_skew")
    registerInternalExpression[PandasKurtosis]("pandas_kurt")
    registerInternalExpression[PandasCovar]("pandas_covar")
    registerInternalExpression[PandasMode]("pandas_mode")
    registerInternalExpression[EWM]("ewm")
    registerInternalExpression[NullIndex]("null_index")
    registerInternalExpression[CastTimestampNTZToLong]("timestamp_ntz_to_long")
    registerInternalExpression[ArrayBinarySearch]("array_binary_search")
    registerInternalExpression[VectorScaleShift]("ml_vector_scale_shift")
    registerInternalExpression[VectorDotProduct]("ml_vector_dot_product")
    registerInternalExpression[VectorPosExplode]("ml_vector_posexplode")
    registerInternalExpression[VectorToArray]("vector_to_array")
    registerRowValueComparisons()
  }

  /**
   * The parser compares and null-tests row value constructors with these, e.g. `(a, b) < (x, y)`
   * is `row_value_lt(a, b, x, y)`, `(a, b) = (x, y)` is `row_value_eq(a, b, x, y)`,
   * `(a, b) IS NULL` is `row_value_fields_is_null(a, b)`, and `(t.*, c) = (x, y, z)` is
   * `row_values_compare('=', (t.*, c), (x, y, z))` once the star is expanded.
   */
  private def registerRowValueComparisons(): Unit = {
    def register(name: String, builder: Seq[Expression] => Expression): Unit = {
      internal.registerFunction(
        FunctionIdentifier(name),
        new ExpressionInfo(classOf[RowValueComparison].getCanonicalName, name),
        builder)
    }
    import RowValueComparison._
    comparisonFunctionNames.foreach { case (symbol, name) =>
      register(name, fields => fromFunctionArguments(symbol, fields))
    }
    Seq(fieldsIsNullFunctionName -> true, fieldsIsNotNullFunctionName -> false).foreach {
      case (name, isNull) => register(name, fields => fromNullTestArguments(isNull, fields))
    }
    register(compareRowsFunctionName, {
      case Seq(Literal(symbol, _: StringType), left, right)
          if symbol != null && symbols.contains(symbol.toString) =>
        compareRows(symbol.toString, left, right)
      case arguments =>
        throw QueryCompilationErrors.wrongNumArgsError(
          compareRowsFunctionName, Seq(3), arguments.length)
    })
    Seq(isNullFunctionName -> true, isNotNullFunctionName -> false).foreach {
      case (name, isNull) =>
        register(name, {
          case Seq(row) => nullTest(isNull, row)
          case arguments => throw QueryCompilationErrors.wrongNumArgsError(
            name, Seq(1), arguments.length)
        })
    }
  }

  registerInternalExpressions()

  private def makeExprInfoForVirtualOperator(name: String, usage: String): ExpressionInfo = {
    new ExpressionInfo(
      null,
      null,
      name,
      usage,
      "",
      "",
      "",
      "",
      "",
      "",
      "built-in")
  }

  val builtinOperators: Map[String, ExpressionInfo] = Map(
    "<>" -> makeExprInfoForVirtualOperator("<>",
      "expr1 <> expr2 - Returns true if `expr1` is not equal to `expr2`."),
    "!=" -> makeExprInfoForVirtualOperator("!=",
      "expr1 != expr2 - Returns true if `expr1` is not equal to `expr2`."),
    "case" -> makeExprInfoForVirtualOperator("case",
      "CASE expr1 WHEN expr2 THEN expr3 [WHEN expr4 THEN expr5]* [ELSE expr6] END " +
        "- When `expr1` = `expr2`, returns `expr3`; when `expr1` = `expr4`, return `expr5`; " +
        "else return `expr6`."),
    "||" -> makeExprInfoForVirtualOperator("||",
      "expr1 || expr2 - Returns the concatenation of `expr1` and `expr2`.")
  )

  // Check at lookup, not when initializing the shared registry. The extractors do not
  // return UUID, so checking just the result type would miss them.
  private def uuidExpression[T <: Expression : ClassTag](name: String): FunctionRegistryEntry = {
    val (_, (info, builder)) = expression[T](name)
    val checked: FunctionBuilder = args => {
      UuidTypeOps.checkEnabled()
      builder(args)
    }
    (name, (info, checked))
  }

  /**
   * Create a SQL function builder and corresponding `ExpressionInfo`.
   * @param name The function name.
   * @param setAlias The alias name used in SQL representation string.
   * @param since The Spark version since the function is added.
   * @tparam T The actual expression class.
   * @return (function name, (expression information, function builder))
   */
  private def expression[T <: Expression : ClassTag](
      name: String,
      setAlias: Boolean = false,
      since: Option[String] = None): (String, (ExpressionInfo, FunctionBuilder)) = {
    val (expressionInfo, builder) = FunctionRegistryBase.build[T](name, since)
    val newBuilder = (expressions: Seq[Expression]) => {
      if (expressions.exists(_.isInstanceOf[NamedArgumentExpression])) {
        throw QueryCompilationErrors.namedArgumentsNotSupported(name)
      }
      val expr = builder(expressions)
      if (setAlias) expr.setTagValue(FUNC_ALIAS, name)
      expr
    }
    (name, (expressionInfo, newBuilder))
  }

  /**
   * This method will be used to rearrange the arguments provided in function invocation
   * in the order defined by the function signature given in the builder instance.
   *
   * @param name The name of the function
   * @param builder The builder of the function expression
   * @param expressions The argument list passed in function invocation
   * @tparam T The class of the builder
   * @return An argument list in positional order defined by the builder
   */
  def rearrangeExpressions[T <: FunctionBuilderBase[_]](
      name: String,
      builder: T,
      expressions: Seq[Expression]) : Seq[Expression] = {
    val rearrangedExpressions = if (builder.functionSignature.isDefined) {
      val functionSignature = builder.functionSignature.get
      builder.rearrange(functionSignature, expressions, name, SQLConf.get.resolver)
    } else {
      expressions
    }
    if (rearrangedExpressions.exists(_.isInstanceOf[NamedArgumentExpression])) {
      throw QueryCompilationErrors.namedArgumentsNotSupported(name)
    }
    rearrangedExpressions
  }

  private def expressionBuilder[T <: ExpressionBuilder : ClassTag](
      name: String,
      builder: T,
      setAlias: Boolean = false,
      since: Option[String] = None): (String, (ExpressionInfo, FunctionBuilder)) = {
    val info = FunctionRegistryBase.expressionInfo[T](name, since)
    val funcBuilder = (expressions: Seq[Expression]) => {
      val (lambdas, others) = expressions.partition(_.isInstanceOf[LambdaFunction])
      if (lambdas.nonEmpty && !builder.supportsLambda) {
        throw new AnalysisException(
          errorClass = "INVALID_LAMBDA_FUNCTION_CALL.NON_HIGHER_ORDER_FUNCTION",
          messageParameters = Map(
            "class" -> builder.getClass.getCanonicalName))
      }
      assert(others.forall(_.resolved), "function arguments must be resolved.")
      val rearrangedExpressions = rearrangeExpressions(name, builder, expressions)
      val expr = builder.build(name, rearrangedExpressions)
      if (setAlias) expr.setTagValue(FUNC_ALIAS, name)
      expr
    }
    (name, (info, funcBuilder))
  }

  /**
   * Creates a function registry lookup entry for cast aliases (SPARK-16730).
   * For example, if name is "int", and dataType is IntegerType, this means int(x) would become
   * an alias for cast(x as IntegerType).
   * See usage above.
   */
  private def castAlias(
      name: String,
      dataType: DataType): (String, (ExpressionInfo, FunctionBuilder)) = {
    val builder = (args: Seq[Expression]) => {
      val argSize = args.size
      if (argSize != 1) {
        throw QueryCompilationErrors.wrongNumArgsError(name, Seq(1), argSize)
      }
      val cast = Cast(args.head, dataType)
      cast.setTagValue(Cast.FUNCTION_CAST, ())
      cast
    }
    val clazz = scala.reflect.classTag[Cast].runtimeClass
    val usage = "_FUNC_(expr) - Casts the value `expr` to the target data type `_FUNC_`."
    val expressionInfo =
      new ExpressionInfo(clazz.getCanonicalName, null, name, usage, "", "", "",
        "conversion_funcs", "2.0.1", "", "built-in")
    (name, (expressionInfo, builder))
  }

  private def expressionGeneratorOuter[T <: Generator : ClassTag](name: String)
    : (String, (ExpressionInfo, FunctionBuilder)) = {
    val (_, (info, builder)) = expression[T](name)
    val outerBuilder = (args: Seq[Expression]) => {
      GeneratorOuter(builder(args).asInstanceOf[Generator])
    }
    (name, (info, outerBuilder))
  }

  private def expressionGeneratorBuilderOuter[T <: ExpressionBuilder : ClassTag]
    (name: String, builder: T) : (String, (ExpressionInfo, FunctionBuilder)) = {
    val info = FunctionRegistryBase.expressionInfo[T](name, since = None)
    val outerBuilder = (args: Seq[Expression]) => {
      val rearrangedArgs =
        FunctionRegistry.rearrangeExpressions(name, builder, args)
      val generator = builder.build(name, rearrangedArgs)
      assert(generator.isInstanceOf[Generator])
      GeneratorOuter(generator.asInstanceOf[Generator])
    }
    (name, (info, outerBuilder))
  }
}

/**
 * A catalog for looking up table functions.
 */
trait TableFunctionRegistry extends FunctionRegistryBase[LogicalPlan] {

  /** Create a copy of this registry with identical functions as this registry. */
  override def clone(): TableFunctionRegistry = throw new CloneNotSupportedException()
}

class SimpleTableFunctionRegistry extends SimpleFunctionRegistryBase[LogicalPlan]
    with TableFunctionRegistry {

  override def clone(): SimpleTableFunctionRegistry = synchronized {
    val registry = new SimpleTableFunctionRegistry
    functionBuilders.iterator.foreach { case (name, (info, builder)) =>
      registry.internalRegisterFunction(name, info, builder)
    }
    registry
  }
}

object EmptyTableFunctionRegistry extends EmptyFunctionRegistryBase[LogicalPlan]
    with TableFunctionRegistry {

  override def clone(): TableFunctionRegistry = this
}

object TableFunctionRegistry {

  type TableFunctionBuilder = Seq[Expression] => LogicalPlan

  private def logicalPlan[T <: LogicalPlan : ClassTag](name: String)
      : (String, (ExpressionInfo, TableFunctionBuilder)) = {
    val (info, builder) = FunctionRegistryBase.build[T](name, since = None)
    (name, (info, (expressions: Seq[Expression]) => builder(expressions)))
  }

  /**
   * A function used for table-valued functions to return a builder that
   * when given input arguments, will return a function expression representing
   * the table-valued functions.
   *
   * @param name Name of the function
   * @param builder Object which will build the expression given input arguments
   * @param since Time of implementation
   * @tparam T Type of the builder
   * @return A tuple of the function name, expression info, and function builder
   */
  def generatorBuilder[T <: GeneratorBuilder : ClassTag](
      name: String,
      builder: T,
      since: Option[String] = None): (String, (ExpressionInfo, TableFunctionBuilder)) = {
    val info = FunctionRegistryBase.expressionInfo[T](name, since)
    val funcBuilder = (expressions: Seq[Expression]) => {
      assert(expressions.forall(_.resolved), "function arguments must be resolved.")
      val rearrangedExpressions = FunctionRegistry.rearrangeExpressions(name, builder, expressions)
      builder.build(name, rearrangedExpressions)
    }
    (name, (info, funcBuilder))
  }

  def generator[T <: Generator : ClassTag](name: String, outer: Boolean = false)
      : (String, (ExpressionInfo, TableFunctionBuilder)) = {
    val (info, builder) = FunctionRegistryBase.build[T](name, since = None)
    val newBuilder = (expressions: Seq[Expression]) => {
      val generator = builder(expressions)
      assert(generator.isInstanceOf[Generator])
      Generate(
        generator,
        unrequiredChildIndex = Nil,
        outer = outer,
        qualifier = None,
        generatorOutput = Nil,
        child = OneRowRelation())
    }
    (name, (info, newBuilder))
  }

  val logicalPlans: Map[String, (ExpressionInfo, TableFunctionBuilder)] = Map(
    logicalPlan[Range]("range"),
    generatorBuilder("explode", ExplodeGeneratorBuilder),
    generatorBuilder("explode_outer", ExplodeOuterGeneratorBuilder),
    generatorBuilder("inline", InlineGeneratorBuilder),
    generatorBuilder("inline_outer", InlineOuterGeneratorBuilder),
    generator[JsonTuple]("json_tuple"),
    generatorBuilder("posexplode", PosExplodeGeneratorBuilder),
    generatorBuilder("posexplode_outer", PosExplodeOuterGeneratorBuilder),
    generator[Stack]("stack"),
    generator[Collations]("collations"),
    generator[SQLKeywords]("sql_keywords"),
    generatorBuilder("variant_explode", VariantExplodeGeneratorBuilder),
    generatorBuilder("variant_explode_outer", VariantExplodeOuterGeneratorBuilder),
    PythonWorkerLogs.functionBuilder
  )

  // BuiltinRegistryMixin normalizes any name to the builtin 3-part key (system.builtin.name).
  val builtin: SimpleTableFunctionRegistry = {
    val fr = new SimpleTableFunctionRegistry with BuiltinRegistryMixin[LogicalPlan]
    logicalPlans.foreach {
      case (name, (info, builder)) =>
        fr.registerFunction(FunctionIdentifier(name), info, builder)
    }
    fr
  }

  val functionSet: Set[FunctionIdentifier] = builtin.listFunction().toSet
}

/**
 * This is a trait used for scalar valued functions that defines how their expression
 * representations are constructed in [[FunctionRegistry]].
 */
trait ExpressionBuilder extends FunctionBuilderBase[Expression]

/**
 * This is a trait used for table valued functions that defines how their expression
 * representations are constructed in [[TableFunctionRegistry]].
 */
trait GeneratorBuilder extends FunctionBuilderBase[LogicalPlan] {
  override final def build(funcName: String, expressions: Seq[Expression]) : LogicalPlan = {
    Generate(
      buildGenerator(funcName, expressions),
      unrequiredChildIndex = Nil,
      outer = isOuter,
      qualifier = None,
      generatorOutput = Nil,
      child = OneRowRelation())
  }

  def isOuter: Boolean

  def buildGenerator(funcName: String, expressions: Seq[Expression]) : Generator
}
