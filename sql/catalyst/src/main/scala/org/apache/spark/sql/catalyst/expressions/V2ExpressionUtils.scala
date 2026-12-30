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

import java.lang.reflect.{Method, Modifier}

import scala.collection.immutable.BitSet
import scala.util.Try

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{FUNCTION_NAME, FUNCTION_PARAM}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow, SQLConfHelper}
import org.apache.spark.sql.catalyst.analysis.{NoSuchFunctionException, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.encoders.EncoderUtils
import org.apache.spark.sql.catalyst.expressions.aggregate.V2Aggregator
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, SampleMethod}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.fromAttributes
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.connector.catalog.{FunctionCatalog, Identifier}
import org.apache.spark.sql.connector.catalog.functions._
import org.apache.spark.sql.connector.catalog.functions.ScalarFunction.MAGIC_METHOD_NAME
import org.apache.spark.sql.connector.expressions.{BucketTransform, Cast => V2Cast, Expression => V2Expression, GeneralScalarExpression, IdentityTransform, Literal => V2Literal, LogicalExpressions, NamedReference, NamedTransform, NullOrdering => V2NullOrdering, SortDirection => V2SortDirection, SortOrder => V2SortOrder, SortValue, Transform}
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, AlwaysTrue}
import org.apache.spark.sql.connector.read.{SampleMethod => V2SampleMethod}
import org.apache.spark.sql.errors.DataTypeErrors.toSQLId
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.connector.PartitionPredicateImpl
import org.apache.spark.sql.types._
import org.apache.spark.util.ArrayImplicits._

/**
 * A utility class that converts public connector expressions into Catalyst expressions.
 */
object V2ExpressionUtils extends SQLConfHelper with Logging {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.MultipartIdentifierHelper

  /**
   * Variant of `resolveRef` that returns `None` if no attribute matches the reference. It still
   * throws for a nested-field extraction error, such as a missing nested field, or an ambiguous
   * reference.
   */
  private[sql] def resolveRefOpt(
      ref: NamedReference, plan: LogicalPlan): Option[NamedExpression] = {
    plan.resolve(ref.fieldNames.toImmutableArraySeq, conf.resolver)
  }

  def resolveRef[T <: NamedExpression](ref: NamedReference, plan: LogicalPlan): T = {
    resolveRefOpt(ref, plan).getOrElse {
      throw QueryCompilationErrors.unresolvedColumnError(
        ref.fieldNames.toImmutableArraySeq, plan.output.map(_.name).toArray)
    }.asInstanceOf[T]
  }

  def resolveRefs[T <: NamedExpression](refs: Seq[NamedReference], plan: LogicalPlan): Seq[T] = {
    refs.map(ref => resolveRef[T](ref, plan))
  }

  /**
   * Returns the names of the columns referenced by the given expressions that cannot be resolved
   * against the plan, at any depth, including inside transform arguments.
   */
  private[sql] def unresolvableColumns(
      exprs: Seq[V2Expression],
      relation: LogicalPlan): Seq[String] = {
    unresolvableReferences(exprs, relation).map {
      case (Seq(), _) => "<empty>"
      case (parts, None) => parts.quoted
      case (parts, Some(condition)) => s"${parts.quoted} ($condition)"
    }
  }

  /**
   * Returns the name parts of the column references in the given expressions that cannot be
   * resolved against the plan, at any depth, each with the error condition when resolving it
   * throws.
   */
  private[sql] def unresolvableReferences(
      exprs: Seq[V2Expression],
      relation: LogicalPlan): Seq[(Seq[String], Option[String])] = {
    // Walk the accessors the conversion reads, `Transform.arguments()` and
    // `SortOrder.expression()`, instead of `V2Expression.references()` or `children()`: a connector
    // can override those to disagree with the conversion, and `ApplyTransform.references()` returns
    // only its top-level arguments, which would miss `f(g(missing))`. Other expressions, such as
    // `GeneralScalarExpression`, which the conversion rejects, go through `children()`.
    def collectReferences(expr: V2Expression): Seq[NamedReference] = expr match {
      case ref: NamedReference => Seq(ref)
      case t: Transform => t.arguments().toImmutableArraySeq.flatMap(collectReferences)
      case s: V2SortOrder => collectReferences(s.expression())
      case other => other.children().toImmutableArraySeq.flatMap(collectReferences)
    }
    exprs.flatMap(collectReferences).flatMap { ref =>
      val parts = ref.fieldNames.toImmutableArraySeq
      if (parts.isEmpty) {
        // Resolving an empty name throws, so it is reported unresolved without trying.
        Some(parts -> None)
      } else {
        try {
          Option.when(resolveRefOpt(ref, relation).isEmpty)(parts -> None)
        } catch {
          // A nested-field extraction error or an ambiguous reference throws instead of returning
          // None.
          case e: AnalysisException => Some(parts -> Some(e.getCondition))
        }
      }
    }.distinct
  }

  /**
   * Resolves [[NamedReference]]s against the given output and returns them as an [[AttributeSet]].
   */
  def resolveAttributeRefs(
      refs: Array[NamedReference],
      output: Seq[Attribute]): AttributeSet = {
    val plan = LocalRelation(output)
    AttributeSet(resolveRefs[NamedExpression](refs.toImmutableArraySeq, plan))
  }

  /**
   * Resolves data source runtime-filter attributes and wraps resolution failures with connector
   * context.
   */
  private[sql] def resolveDataSourceRuntimeFilterRefs(
      refs: Array[NamedReference],
      output: Seq[Attribute],
      method: String,
      scanClass: String): AttributeSet = {
    if (refs.isEmpty) return AttributeSet.empty

    val plan = LocalRelation(output)
    val resolvedAttrs = refs.map { ref =>
      try {
        resolveRef[NamedExpression](ref, plan)
      } catch {
        case e: AnalysisException =>
          throw QueryCompilationErrors.cannotResolveDataSourceRuntimeFilterAttributeError(
            attribute = ref.fieldNames,
            method = method,
            scanClass = scanClass,
            relationOutput = fromAttributes(output),
            cause = e)
      }
    }
    AttributeSet(resolvedAttrs)
  }

  /**
   * Converts the array of input V2 [[V2SortOrder]] into their counterparts in catalyst.
   */
  def toCatalystOrdering(
      ordering: Array[V2SortOrder],
      query: LogicalPlan,
      funCatalogOpt: Option[FunctionCatalog] = None): Seq[SortOrder] = {
    ordering.map(toCatalyst(_, query, funCatalogOpt).asInstanceOf[SortOrder]).toImmutableArraySeq
  }

  def toCatalyst(
      expr: V2Expression,
      query: LogicalPlan,
      funCatalogOpt: Option[FunctionCatalog] = None): Expression =
    toCatalystOpt(expr, query, funCatalogOpt)
        .getOrElse(throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3054", messageParameters = Map("expr" -> expr.toString)))

  def toCatalystOpt(
      expr: V2Expression,
      query: LogicalPlan,
      funCatalogOpt: Option[FunctionCatalog] = None): Option[Expression] = {
    expr match {
      case l: V2Literal[_] =>
        Some(Literal.create(l.value, l.dataType))
      case t: Transform =>
        toCatalystTransformOpt(t, query, funCatalogOpt)
      case SortValue(child, direction, nullOrdering) =>
        toCatalystOpt(child, query, funCatalogOpt).map { catalystChild =>
          SortOrder(catalystChild, toCatalyst(direction), toCatalyst(nullOrdering), Seq.empty)
        }
      // Any NamedReference, not only FieldReference: resolveRef reads only fieldNames.
      case ref: NamedReference =>
        Some(resolveRef[NamedExpression](ref, query))
      case _ =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3054",
          messageParameters = Map("expr" -> expr.toString))
    }
  }

  def toCatalystTransformOpt(
      trans: Transform,
      query: LogicalPlan,
      funCatalogOpt: Option[FunctionCatalog] = None): Option[Expression] = trans match {
    case IdentityTransform(ref) =>
      Some(resolveRef[NamedExpression](ref, query))
    // A sorted bucket with no sort columns is a bucket, so it resolves as
    // `bucket(numBuckets, col)`. With sort columns it stays `sorted_bucket`.
    case SortFreeBucket(bucket) =>
      toCatalystTransformOpt(bucket, query, funCatalogOpt)
    // Bucket resolves here too, so its count is a Literal child like any other parameter.
    case NamedTransform(name, args) =>
      val catalystArgs = args.map(toCatalyst(_, query, funCatalogOpt))
      funCatalogOpt.flatMap { catalog =>
        loadV2FunctionOpt(catalog, name, catalystArgs).map { bound =>
          TransformExpression(bound, catalystArgs, parameterPositions(args),
            fromBucketTransform = isBucketTransform(trans))
        }
      }
  }

  /**
   * The positions of a transform's arguments that are its parameters: those the connector gave as
   * literals. Recorded here, once, so that a rewrite that puts a literal key in a column's place
   * does not turn that column into a parameter. See `TransformExpression.parameterPositions`.
   */
  private def parameterPositions(args: Seq[V2Expression]): BitSet =
    BitSet(args.zipWithIndex.collect { case (_: V2Literal[_], i) => i }: _*)

  /**
   * Whether `trans` is a V2 `bucket(numBuckets, col)`: an integer count, then one column. See
   * `TransformExpression.fromBucketTransform`.
   */
  private def isBucketTransform(trans: Transform): Boolean = trans match {
    case NamedTransform("bucket", Seq(count: V2Literal[_], _: NamedReference)) =>
      count.dataType == IntegerType
    case _ => false
  }

  /**
   * A `sorted_bucket` with no sort columns, as the `bucket(numBuckets, col)` it is. The name is
   * checked first: `BucketTransform` casts the arguments of any `bucket` to column references, so
   * reading a `bucket` over a nested transform through it would throw.
   */
  private object SortFreeBucket {
    def unapply(trans: Transform): Option[Transform] =
      if (trans.name != "sorted_bucket") {
        None
      } else {
        trans match {
          case BucketTransform(numBuckets, Seq(ref), Seq()) =>
            Some(LogicalExpressions.bucket(numBuckets, Array(ref)))
          case _ => None
        }
      }
  }

  private def loadV2FunctionOpt(
      catalog: FunctionCatalog,
      name: String,
      args: Seq[Expression]): Option[BoundFunction] = {
    val inputType = StructType(args.zipWithIndex.map {
      case (exp, pos) => StructField(s"_$pos", exp.dataType, exp.nullable)
    })
    try {
      val unbound = catalog.loadFunction(Identifier.of(Array.empty, name))
      Some(unbound.bind(inputType))
    } catch {
      case _: NoSuchFunctionException =>
        val parameterString = args.map(_.dataType.typeName).mkString("(", ", ", ")")
        logWarning(log"V2 function ${MDC(FUNCTION_NAME, name)} " +
          log"with parameter types ${MDC(FUNCTION_PARAM, parameterString)} is used in " +
          log"partition transforms, but its definition couldn't be found in the function catalog " +
          log"provided")
        None
      case _: UnsupportedOperationException =>
        None
    }
  }

  private def toCatalyst(direction: V2SortDirection): SortDirection = direction match {
    case V2SortDirection.ASCENDING => Ascending
    case V2SortDirection.DESCENDING => Descending
  }

  private def toCatalyst(nullOrdering: V2NullOrdering): NullOrdering = nullOrdering match {
    case V2NullOrdering.NULLS_FIRST => NullsFirst
    case V2NullOrdering.NULLS_LAST => NullsLast
  }

  def toCatalyst(sampleMethod: V2SampleMethod): SampleMethod = sampleMethod match {
    case V2SampleMethod.BERNOULLI => SampleMethod.Bernoulli
    case V2SampleMethod.SYSTEM => SampleMethod.System
  }

  /**
   * Binds a V2 [[UnboundFunction]] to the given arguments and turns the resulting
   * [[BoundFunction]] into a Catalyst expression. The optional display name preserves identifier
   * parts in diagnostics.
   *
   * An aggregate function is returned as a bare [[V2Aggregator]] so that callers can wrap it into
   * an `AggregateExpression` carrying DISTINCT / FILTER, which is not known here.
   */
  def bindFunction(
      unbound: UnboundFunction,
      arguments: Seq[Expression],
      displayName: Option[FunctionIdentifier] = None): Expression = {
    val inputType = StructType(arguments.zipWithIndex.map {
      case (exp, pos) => StructField(s"_$pos", exp.dataType, exp.nullable)
    })
    val bound = try {
      unbound.bind(inputType)
    } catch {
      case unsupported: UnsupportedOperationException =>
        throw QueryCompilationErrors.functionCannotProcessInputError(
          displayName.map(_.unquotedString).getOrElse(unbound.name()), arguments, unsupported)
    }

    val inputTypesLength = bound.inputTypes().length
    if (inputTypesLength != arguments.length) {
      throw QueryCompilationErrors.v2FunctionInvalidInputTypeLengthError(
        displayName.map(_.unquotedString).getOrElse(bound.name()),
        arguments.length,
        inputTypesLength)
    }

    // The return type is checked here, so that it covers a scalar function whichever way it is
    // invoked, such as through a magic method, and an aggregate function.
    if (conf.isFileTypeEnabled) {
      val resultType = bound.resultType()
      val routineName = displayName.map(_.quotedString).getOrElse(toSQLId(Seq(bound.name())))
      TypeUtils.checkNoQualifierInRoutineSignature(Seq(resultType), routineName)
      TypeUtils.checkNoFileTypeMapKeyInReturnType(resultType, routineName)
    }

    bound match {
      case scalarFunc: ScalarFunction[_] =>
        resolveScalarFunction(scalarFunc, arguments, displayName)
      case aggFunc: AggregateFunction[_, _] =>
        V2Aggregator(aggFunc, arguments)
      case _ =>
        throw new AnalysisException(
          errorClass = "INVALID_UDF_IMPLEMENTATION",
          messageParameters = Map(
            "funcName" -> displayName.map(_.quotedString).getOrElse(toSQLId(bound.name()))))
    }
  }

  def resolveScalarFunction(
      scalarFunc: ScalarFunction[_],
      arguments: Seq[Expression],
      displayName: Option[FunctionIdentifier] = None): Expression = {
    val declaredInputTypes = scalarFunc.inputTypes().toImmutableArraySeq
    val argClasses = declaredInputTypes.map(EncoderUtils.dataTypeJavaClass)
    findImplementation(scalarFunc, argClasses) match {
      case Some(m) if m.getName == MAGIC_METHOD_NAME && Modifier.isStatic(m.getModifiers) =>
        // The class that declares the method, which for an inherited one is a superclass: a Scala
        // object's mirror class has no forwarder for a static method of a Java superclass.
        StaticInvoke(m.getDeclaringClass, scalarFunc.resultType(),
          MAGIC_METHOD_NAME, arguments, inputTypes = declaredInputTypes,
          propagateNull = false, returnNullable = scalarFunc.isResultNullable,
          isDeterministic = scalarFunc.isDeterministic, scalarFunction = Some(scalarFunc))
      case Some(m) if m.getName == MAGIC_METHOD_NAME =>
        // Typed as the class that declares the method, which is public where it is a superclass,
        // so that generated code can call it on a function whose own class is not public.
        val caller = Literal.create(scalarFunc, ObjectType(m.getDeclaringClass))
        Invoke(caller, MAGIC_METHOD_NAME, scalarFunc.resultType(),
          arguments, methodInputTypes = declaredInputTypes, propagateNull = false,
          returnNullable = scalarFunc.isResultNullable,
          isDeterministic = scalarFunc.isDeterministic)
      case Some(_) =>
        ApplyFunctionExpression(scalarFunc, arguments)
      case None =>
        throw new AnalysisException(
          errorClass = "SCALAR_FUNCTION_NOT_FULLY_IMPLEMENTED",
          messageParameters = Map(
            "scalarFunc" -> displayName.map(_.quotedString).getOrElse(
              toSQLId(scalarFunc.name()))))
    }
  }

  /**
   * The method Spark calls for `fn`: the magic method taking `argClasses`, or `produceResult`.
   * The most derived class that declares either decides, and within one class the magic method
   * comes first. So a function whose own class declares one resolves as it did before superclasses
   * were searched, and a magic method inherited from a superclass does not take over from a
   * `produceResult` that a class below it declares. Interfaces are not searched, so the default
   * `produceResult` of `ScalarFunction` does not count.
   *
   * Spark calls a magic method on, or through, the class that declares it, so one a superclass
   * declares counts only if both it and the superclass are public. An instance method is called
   * virtually, so where the most derived one is in a class Spark cannot call through, Spark calls
   * the nearest public one above it, and the call runs the most derived one. A static method hides
   * those above it, so where Spark cannot call the most derived one, it calls none. javac adds a
   * public class a bridge for a public instance method of a non-public superclass, but none for a
   * final or static one.
   *
   * Spark calls `produceResult` through `ScalarFunction`, so the class that declares it need not be
   * public. A Scala class that extends `ScalarFunction` itself gets a forwarder to the default
   * `produceResult`, which returns `Object` and which Java reflection cannot tell from an override.
   * So in a superclass a `produceResult` counts only if one of that signature returns another
   * type, as an override for a `ScalarFunction[Int]` does next to its bridge. An override there
   * that returns `Object`, or a type parameter, is not found, as before superclasses were searched.
   * In the function's own class any counts, so a Scala function that implements neither method but
   * extends `ScalarFunction` itself resolves to the forwarder, and fails with
   * `SCALAR_FUNCTION_NOT_COMPATIBLE` when it is evaluated.
   */
  private def findImplementation(
      fn: BoundFunction,
      argClasses: Seq[Class[_]]): Option[Method] = {
    val cls = fn.getClass
    val classes = Iterator.iterate[Class[_]](cls)(_.getSuperclass).takeWhile(_ != null).toSeq
    def declared(c: Class[_], name: String, parameters: Seq[Class[_]]): Option[Method] = {
      try {
        Some(c.getDeclaredMethod(name, parameters: _*))
      } catch {
        case _: NoSuchMethodException =>
          None
      }
    }
    def magicOf(c: Class[_]): Option[Method] = declared(c, MAGIC_METHOD_NAME, argClasses)
    def callable(c: Class[_], m: Method): Boolean =
      c == cls || (Modifier.isPublic(m.getModifiers) && Modifier.isPublic(c.getModifiers))
    // All of them: between an override returning `int` and its bridge, neither return type is
    // more specific, and `getDeclaredMethod` returns the one declared first.
    def producesResult(c: Class[_]): Boolean = c.getDeclaredMethods.exists { m =>
      m.getName == "produceResult" &&
        m.getParameterTypes.sameElements(Seq(classOf[InternalRow])) &&
        (c == cls || m.getReturnType != classOf[Object])
    }
    val magicAt = classes.indexWhere(magicOf(_).isDefined)
    val magic = if (magicAt < 0) {
      None
    } else {
      val m = magicOf(classes(magicAt)).get
      if (callable(classes(magicAt), m)) {
        Some(m)
      } else if (Modifier.isStatic(m.getModifiers)) {
        None
      } else {
        classes.drop(magicAt + 1).iterator.flatMap { c =>
          magicOf(c).filter(above => !Modifier.isStatic(above.getModifiers) && callable(c, above))
        }.nextOption()
      }
    }
    val produceAt = classes.indexWhere(producesResult)
    if (magic.isDefined && (produceAt < 0 || magicAt <= produceAt)) {
      magic
    } else if (produceAt >= 0) {
      declared(classes(produceAt), "produceResult", Seq(classOf[InternalRow]))
    } else {
      None
    }
  }

  def toCatalyst(expr: V2Expression): Option[Expression] = expr match {
    case _: AlwaysTrue => Some(Literal.TrueLiteral)
    case _: AlwaysFalse => Some(Literal.FalseLiteral)
    case l: V2Literal[_] => Try(Literal.create(l.value, l.dataType)).toOption
    case r: NamedReference => Some(UnresolvedAttribute(r.fieldNames.toImmutableArraySeq))
    case c: V2Cast => toCatalyst(c.expression).map(Cast(_, c.dataType, ansiEnabled = true))
    case p: PartitionPredicateImpl => Some(p.expression)
    case e: GeneralScalarExpression => convertScalarExpr(e)
    case _ => None
  }

  private def convertScalarExpr(expr: GeneralScalarExpression): Option[Expression] = {
    convertPredicate(expr)
      .orElse(convertConditionalFunc(expr))
      .orElse(convertMathFunc(expr))
      .orElse(convertBitwiseFunc(expr))
      .orElse(convertTrigonometricFunc(expr))
  }

  private def convertPredicate(expr: GeneralScalarExpression): Option[Expression] = {
    expr.name match {
      case "IS_NULL" => convertUnaryExpr(expr, IsNull)
      case "IS_NOT_NULL" => convertUnaryExpr(expr, IsNotNull)
      case "NOT" => convertUnaryExpr(expr, Not)
      case "=" => convertBinaryExpr(expr, EqualTo)
      case "<=>" => convertBinaryExpr(expr, EqualNullSafe)
      case ">" => convertBinaryExpr(expr, GreaterThan)
      case ">=" => convertBinaryExpr(expr, GreaterThanOrEqual)
      case "<" => convertBinaryExpr(expr, LessThan)
      case "<=" => convertBinaryExpr(expr, LessThanOrEqual)
      case "<>" => convertBinaryExpr(expr, (left, right) => Not(EqualTo(left, right)))
      case "AND" => convertBinaryExpr(expr, And)
      case "OR" => convertBinaryExpr(expr, Or)
      case "STARTS_WITH" => convertBinaryExpr(expr, StartsWith)
      case "ENDS_WITH" => convertBinaryExpr(expr, EndsWith)
      case "CONTAINS" => convertBinaryExpr(expr, Contains)
      case "IN" if expr.children.nonEmpty =>
        convertExpr(expr, children => In(children.head, children.tail))
      case "BOOLEAN_EXPRESSION" => convertUnaryExpr(expr, identity)
      case _ => None
    }
  }

  private def convertConditionalFunc(expr: GeneralScalarExpression): Option[Expression] = {
    expr.name match {
      case "CASE_WHEN" if expr.children.length >= 2 =>
        convertExpr(expr, children =>
          if (children.length % 2 == 0) {
            val branches = children.grouped(2).map { case Seq(c, v) => (c, v) }.toSeq
            CaseWhen(branches, None)
          } else {
            val (pairs, last) = children.splitAt(children.length - 1)
            val branches = pairs.grouped(2).map { case Seq(c, v) => (c, v) }.toSeq
            CaseWhen(branches, Some(last.head))
          })
      case _ => None
    }
  }

  private def convertMathFunc(expr: GeneralScalarExpression): Option[Expression] = {
    expr.name match {
      case "+" => convertBinaryExpr(expr, Add(_, _, evalMode = EvalMode.ANSI))
      case "-" =>
        if (expr.children.length == 1) {
          convertUnaryExpr(expr, UnaryMinus(_, failOnError = true))
        } else if (expr.children.length == 2) {
          convertBinaryExpr(expr, Subtract(_, _, evalMode = EvalMode.ANSI))
        } else {
          None
        }
      case "*" => convertBinaryExpr(expr, Multiply(_, _, evalMode = EvalMode.ANSI))
      case "/" => convertBinaryExpr(expr, Divide(_, _, evalMode = EvalMode.ANSI))
      case "%" => convertBinaryExpr(expr, Remainder(_, _, evalMode = EvalMode.ANSI))
      case "ABS" => convertUnaryExpr(expr, Abs(_, failOnError = true))
      case "COALESCE" if expr.children.nonEmpty => convertExpr(expr, Coalesce)
      case "GREATEST" if expr.children.length >= 2 => convertExpr(expr, Greatest)
      case "LEAST" if expr.children.length >= 2 => convertExpr(expr, Least)
      case "RAND" =>
        if (expr.children.isEmpty) {
          Some(new Rand())
        } else if (expr.children.length == 1) {
          convertUnaryExpr(expr, new Rand(_))
        } else {
          None
        }
      case "LOG" => convertBinaryExpr(expr, Logarithm)
      case "LOG10" => convertUnaryExpr(expr, Log10)
      case "LOG2" => convertUnaryExpr(expr, Log2)
      case "LN" => convertUnaryExpr(expr, Log)
      case "EXP" => convertUnaryExpr(expr, Exp)
      case "POWER" => convertBinaryExpr(expr, Pow)
      case "SQRT" => convertUnaryExpr(expr, Sqrt)
      case "FLOOR" => convertUnaryExpr(expr, Floor(_))
      case "CEIL" => convertUnaryExpr(expr, Ceil(_))
      case "ROUND" => convertBinaryExpr(expr, Round(_, _, ansiEnabled = true))
      case "CBRT" => convertUnaryExpr(expr, Cbrt)
      case "DEGREES" => convertUnaryExpr(expr, ToDegrees)
      case "RADIANS" => convertUnaryExpr(expr, ToRadians)
      case "SIGN" => convertUnaryExpr(expr, Signum)
      case "WIDTH_BUCKET" if expr.children.length == 4 =>
        convertExpr(
          expr,
          children => WidthBucket(children(0), children(1), children(2), children(3)))
      case _ => None
    }
  }

  private def convertTrigonometricFunc(expr: GeneralScalarExpression): Option[Expression] = {
    expr.name match {
      case "SIN" => convertUnaryExpr(expr, Sin)
      case "SINH" => convertUnaryExpr(expr, Sinh)
      case "COS" => convertUnaryExpr(expr, Cos)
      case "COSH" => convertUnaryExpr(expr, Cosh)
      case "TAN" => convertUnaryExpr(expr, Tan)
      case "TANH" => convertUnaryExpr(expr, Tanh)
      case "COT" => convertUnaryExpr(expr, Cot)
      case "ASIN" => convertUnaryExpr(expr, Asin)
      case "ASINH" => convertUnaryExpr(expr, Asinh)
      case "ACOS" => convertUnaryExpr(expr, Acos)
      case "ACOSH" => convertUnaryExpr(expr, Acosh)
      case "ATAN" => convertUnaryExpr(expr, Atan)
      case "ATANH" => convertUnaryExpr(expr, Atanh)
      case "ATAN2" => convertBinaryExpr(expr, Atan2)
      case _ => None
    }
  }

  private def convertBitwiseFunc(expr: GeneralScalarExpression): Option[Expression] = {
    expr.name match {
      case "~" => convertUnaryExpr(expr, BitwiseNot)
      case "&" => convertBinaryExpr(expr, BitwiseAnd)
      case "|" => convertBinaryExpr(expr, BitwiseOr)
      case "^" => convertBinaryExpr(expr, BitwiseXor)
      case _ => None
    }
  }

  private def convertUnaryExpr(
      expr: GeneralScalarExpression,
      catalystExprBuilder: Expression => Expression): Option[Expression] = {
    expr.children match {
      case Array(child) => toCatalyst(child).map(catalystExprBuilder)
      case _ => None
    }
  }

  private def convertBinaryExpr(
     expr: GeneralScalarExpression,
     catalystExprBuilder: (Expression, Expression) => Expression): Option[Expression] = {
    expr.children match {
      case Array(left, right) =>
        for {
          catalystLeft <- toCatalyst(left)
          catalystRight <- toCatalyst(right)
        } yield catalystExprBuilder(catalystLeft, catalystRight)
      case _ => None
    }
  }

  private def convertExpr(
      expr: GeneralScalarExpression,
      catalystExprBuilder: Seq[Expression] => Expression): Option[Expression] = {
    val catalystChildren = expr.children.flatMap(toCatalyst).toImmutableArraySeq
    if (expr.children.length == catalystChildren.length) {
      Some(catalystExprBuilder(catalystChildren))
    } else {
      None
    }
  }
}
