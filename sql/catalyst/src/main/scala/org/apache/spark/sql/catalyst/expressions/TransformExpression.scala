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

import java.util.concurrent.ConcurrentHashMap

import scala.collection.immutable.BitSet
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

import org.apache.spark.{SparkException, SparkThrowable, SparkThrowableHelper}
import org.apache.spark.internal.{Logging, MessageWithContext}
import org.apache.spark.internal.LogKeys.{ARGS, CLASS_NAME, ERROR, FUNCTION_NAME, FUNCTION_PARAM, LEFT_EXPR, RIGHT_EXPR}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodegenFallback, ExprCode}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.types.{PhysicalDataType, UninitializedPhysicalType}
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, Reducer, ReducibleFunction, ScalarFunction}
import org.apache.spark.sql.connector.expressions.{Literal => V2Literal, LiteralValue}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.{AnsiIntervalType, ArrayType, DataType, DatetimeType, DayTimeIntervalType, DecimalType, DoubleType, FloatType, IntegerType, MapType, StructType, TimestampFamily, TimeType, UpCastRule, UserDefinedType, YearMonthIntervalType}

/**
 * Stands for a `FLOAT` or `DOUBLE` literal in an expression shape
 * (`TransformExpression.expressionShape`), so that shapes compare the literal by its bits. A shape
 * is only compared, never evaluated.
 */
private[sql] case class FloatingPointLiteralBits(bits: Long, dataType: DataType)
  extends LeafExpression with Unevaluable {
  override def nullable: Boolean = false
}

/**
 * The identity of a partition transform: what [[TransformExpression.isSameFunction]] compares, and
 * what [[TransformExpression.reducedWith]] stores to name the key space a reduce produced. Both
 * questions are answered by this one value, so "same function" and "same reduced key space" cannot
 * disagree about which transforms are the same.
 *
 * It carries no exprIds (a column argument is [[TransformFunctionId.ArgumentShape.ColumnRef]], not
 * the attribute, and an expression argument is normalized), so an expression can hold one in a
 * plain field and expression equality still answers the same after canonicalization.
 *
 * @param canonicalName the transform function's canonical name
 * @param argumentShapes one entry per argument, in order. Positions are part of the identity, so
 *                       `truncate(id, 2)` and `truncate(2, store_id)` are different transforms, and
 *                       a nested transform is compared recursively, so `bucket(4, years(c))` and
 *                       `bucket(4, days(c))` are too.
 */
case class TransformFunctionId(
    canonicalName: String,
    argumentShapes: Seq[TransformFunctionId.ArgumentShape])

object TransformFunctionId {
  /** The shape of one argument of a partition transform, as its identity sees it. */
  sealed trait ArgumentShape

  object ArgumentShape {
    /**
     * A literal parameter, e.g. the bucket count of `bucket` or the width of `truncate`, compared
     * with `Literal` equality. So only a literal of a type that equality compares exactly is one,
     * see [[TransformExpression.functionId]].
     */
    case class Param(value: Literal) extends ArgumentShape

    /** A nested transform, compared by its own identity, recursively. */
    case class Nested(id: TransformFunctionId) extends ArgumentShape

    /**
     * A bare column, an [[Attribute]]. Which column is not part of the identity -- the two sides
     * of a join reference different columns by construction, and `KeyedShuffleSpec.keyPositions`
     * reconciles them separately.
     */
    case object ColumnRef extends ArgumentShape

    /**
     * Any other argument over one column, such as `c + 1` or a struct field `s.a`, with that column
     * replaced by a placeholder. Two such arguments match when they are the same function of their
     * columns, which is the shape `KeyedShuffleSpec` pairs on.
     */
    case class Expr(normalized: Expression) extends ArgumentShape
  }
}

/**
 * Represents a partition transform expression, for instance, `bucket`, `days`, `years`, etc.
 *
 * @param function the transform function itself. Spark will use it to decide whether two
 *                 partition transform expressions are compatible.
 * @param parameterPositions the positions of `children` that are parameters, e.g. the bucket count
 *                           or the truncate width: those the connector gave as literals, recorded
 *                           by `V2ExpressionUtils` and kept by every rewrite. Every other child is
 *                           a column argument, whatever a rewrite puts there, a `Literal`
 *                           included. Each position holds a `Literal`.
 * @param reducedWith the transform this one's partition keys were reduced together with, if they
 *                    were. A storage-partitioned join can reduce both sides' keys onto a common
 *                    key space, and when both sides reduce that space is a third one that neither
 *                    transform describes. The keys become `r1(f1(x))` = `r2(f2(x))`, so this
 *                    expression computes neither their values nor their data type. Set, it says
 *                    exactly that, and names the other half of the pairing that produced the space,
 *                    which is the only thing that tells two such key spaces apart. See
 *                    `KeyedShuffleSpec.reducersBothWays`, which is the only producer.
 * @param fromBucketTransform whether this was resolved from a V2 `bucket(numBuckets, col)`
 *                            transform. Only a pair of such transforms is offered the deprecated
 *                            `ReducibleFunction.reducer(int, ReducibleFunction, int)`, which is
 *                            documented for the bucket function. Nothing else tells a bucket
 *                            apart: a `truncate(width, col)` has the same layout, and the bound
 *                            function may report any name. Not part of the transform's identity
 *                            (`functionId`), nor of its plan string, but part of case-class
 *                            equality, since a marked and an unmarked transform are offered
 *                            different reducers. It also gives [[numBucketsOpt]], which the
 *                            per-partition runtime bloom filter reads to refuse a bucket side
 *                            with too few partition keys. Every production transform is resolved
 *                            by `V2ExpressionUtils`, which sets it, and rebuilt with `copy`, which
 *                            keeps it.
 * @param storedKey whether this transform was rebuilt over a cogroup's key of another type than
 *                  the layout's column, stored as it is (`TransformExpression.keysStoredAlike`), by
 *                  `KeyedShuffleSpec.createPartitioning`. The cogroup pairs its groups by those
 *                  bytes, so such a key goes to the function by storage, as the keyed side's
 *                  column of the same bytes does, even where a datetime value of its type would
 *                  be read differently (`datetimeCastKeepsValue`). Kept on the expression so that
 *                  an executor resolves the call as the driver did.
 */
case class TransformExpression(
    function: BoundFunction,
    children: Seq[Expression],
    parameterPositions: BitSet,
    reducedWith: Option[TransformFunctionId] = None,
    fromBucketTransform: Boolean = false,
    storedKey: Boolean = false) extends Expression {

  // Catches a rebuild that loses or moves a parameter, e.g. `copy(children = Seq(key))`.
  require(parameterPositions.forall(i => i < children.length && children(i).isInstanceOf[Literal]),
    s"The parameter positions $parameterPositions must hold literals in $children")

  override def nullable: Boolean = true

  /**
   * The function and the children, then `reducedWith` and `storedKey` only when they are set, so
   * the ordinary form is unchanged, while a reduced key space and a key that goes to the function
   * by storage show in the plan. `parameterPositions` is not printed, so a literal in a column's
   * place, as in a transform rebuilt over a literal join key, prints like a parameter.
   * `fromBucketTransform` is not printed: it decides which reducer overload Spark asks and gives
   * [[numBucketsOpt]], neither of which the plan string shows.
   */
  override protected def stringArgs: Iterator[Any] =
    Iterator(function, children) ++ Iterator(reducedWith).filter(_.isDefined) ++
      Iterator("storedKey").filter(_ => storedKey)

  /**
   * The literal parameters, the children at [[parameterPositions]], in order: e.g. the bucket
   * count in `bucket(n, col)` or the width in `truncate(col, width)`. A literal that a rewrite put
   * in a column's place is not one. Positions are dropped, so this is for handing parameters to a
   * connector reducer, naming them in a message, or checking their types
   * ([[literalsCompareExactly]]), NOT for comparing two transforms -- see [[functionId]] and
   * [[TransformFunctionId.argumentShapes]].
   */
  private[sql] lazy val literalParameters: Seq[Literal] =
    parameterPositions.toSeq.map(children(_).asInstanceOf[Literal])

  /**
   * Whether every literal parameter has a type that `Literal` equality compares exactly. The one
   * rule for floating point parameters: [[functionId]] is None without it, and a scan asks it
   * directly (`KeyedPartitioning.supportsExpressions`), without calling the connector's
   * `canonicalName()`.
   */
  private[sql] lazy val literalsCompareExactly: Boolean =
    literalParameters.forall(l => TransformExpression.comparesExactly(l.dataType))

  /**
   * The bucket count of a transform resolved from a V2 `bucket(numBuckets, col)`
   * ([[fromBucketTransform]]); `None` for any other transform. Such a transform's count is always
   * its first child, since `V2ExpressionUtils` marks only that shape and a rebuild replaces only
   * the column argument.
   */
  def numBucketsOpt: Option[Int] =
    if (fromBucketTransform) {
      children.headOption.collect { case Literal(n: Int, IntegerType) => n }
    } else {
      None
    }

  /**
   * Rewrites this transform's column arguments with `rewriteColumn`, leaving its literal parameters
   * untouched.
   *
   * Since literal parameters (the bucket count, the truncate width) live in `children` rather than
   * in a field of their own, any path that rewrites a transform's children has to skip them. A
   * parameter is not an aliasable value: substituting it changes what the transform computes, and
   * gives the transform a second reference, so `KeyedShuffleSpec.keyPositions` maps it to no
   * cluster key and SPJ is silently lost.
   *
   * Use it for any retargeting of a transform over another argument, e.g. a transform rebuilt over
   * the other side's key, a reduced expression rebuilt over each member's argument, or a scan's
   * transform rebuilt over a join key for a runtime filter. It goes through `withNewChildren`, so a
   * reduced transform's partner follows the new argument's shape, as for any other rewrite.
   */
  def rewriteColumnSlots(rewriteColumn: Expression => Expression): TransformExpression =
    withNewChildren(children.zipWithIndex.map {
      case (parameter, i) if parameterPositions(i) => parameter
      case (column, _) => rewriteColumn(column)
    }).asInstanceOf[TransformExpression]

  /** The arguments at positions other than [[parameterPositions]]. */
  lazy val columnSlots: Seq[Expression] =
    children.indices.filterNot(parameterPositions).map(children)

  /**
   * This transform's identity, or None if some column argument has none: a nested transform with
   * no identity, or another expression that does not reference exactly one column (e.g. `b + c`,
   * or a literal or a scalar subquery that a join key put in its place) or is not deterministic.
   * A nested transform's identity is its own, whatever columns it reads, e.g. the `pair(a, b)` of
   * `bucket(4, pair(a, b))` has one. It is None too if a literal parameter has a type that
   * `Literal` equality does not compare exactly: a `FLOAT` or `DOUBLE`, alone or nested, since it
   * equates every NaN with every other, and a top-level `0.0` with `-0.0`, which a function can
   * tell apart. Such a transform is not the same as any other, and a scan partitioned by it reports
   * no partitioning (`KeyedPartitioning.supportsExpressions`).
   */
  lazy val functionId: Option[TransformFunctionId] = if (!literalsCompareExactly) None else {
    import TransformFunctionId.ArgumentShape
    val shapes = children.zipWithIndex.map {
      case (l: Literal, i) if parameterPositions(i) => Some(ArgumentShape.Param(l))
      case (t: TransformExpression, _) => t.functionId.map(ArgumentShape.Nested(_))
      case (e, _) => TransformExpression.columnShape(e)
    }
    if (shapes.forall(_.isDefined)) {
      Some(TransformFunctionId(function.canonicalName(), shapes.flatten))
    } else {
      None
    }
  }

  /**
   * Whether this [[TransformExpression]] has the same semantics as `other`. For instance,
   * `bucket(32, c)` is equal to `bucket(32, d)`, but not to `bucket(16, d)` or `year(c)`.
   * Similarly, `truncate(c, 2)` is equal to `truncate(d, 2)`, but not to `truncate(c, 4)`.
   *
   * This will be used, for instance, by Spark to determine whether storage-partitioned join can
   * be triggered, by comparing partition transforms from both sides of the join and checking
   * whether they are compatible.
   *
   * It compares the transforms only. A caller that compares partition keys has to consult
   * `reducedWith` as well, since a reduced key space is not the one its transform names.
   *
   * Two transforms are the same when they have the same function name, the same arity, and each
   * pair of corresponding children matches:
   *   - literal arguments must be equal (e.g. numBuckets for bucket, width for truncate), so that
   *     `bucket(32, c)` is not the same as `bucket(16, c)`;
   *   - nested transform arguments must recursively be the same function, so that
   *     `bucket(4, years(c))` is not the same as `bucket(4, days(c))`;
   *   - a bare column must face a bare column. Which column is intentionally ignored (it is
   *     reconciled separately, via `keyPositions`);
   *   - any other argument must be the same expression of its one column, so that
   *     `bucket(4, c + 1)` is the same as `bucket(4, d + 1)` but not as `bucket(4, c + 2)` or
   *     `bucket(4, c)`. An argument over several columns, or a non-deterministic one, leaves a
   *     transform with no identity, so it is not the same as anything.
   *
   * The comparison is of [[functionId]], which is per position rather than a set of literal
   * values. Comparing only the values would make `truncate(id, 2)` and `truncate(2, store_id)` the
   * same function; `isCompatible` short-circuits on this method, so `sameArgumentLayout` -- which
   * guards exactly that, but only inside `reducerOutcome` -- would never run, and the pair would be
   * paired as-is with no reduce. `hasSameReducedKeys` compares the same identity, so the two never
   * disagree about which transforms are the same.
   *
   * @param other the transform expression to compare to
   * @return true if this and `other` has the same semantics w.r.t to transform, false otherwise.
   */
  def isSameFunction(other: TransformExpression): Boolean =
    functionId.isDefined && functionId == other.functionId

  /**
   * Whether this [[TransformExpression]]'s function is compatible with the `other`
   * [[TransformExpression]]'s function.
   *
   * This is true if the pair is read as it stands ([[readsAsItStands]]), which asks the connector
   * nothing, here or in `KeyedShuffleSpec.reducersBothWays`. Otherwise it is true if
   * [[pairReducers]] finds a reducer in either direction: both are instances of
   * [[ReducibleFunction]], their arguments line up (or they are a `bucket` and a transform with no
   * parameter over columns that do, see `isBucketWithParameterless`), both sides have an identity,
   * no literal parameter is null or of a complex type, and a reducer in one direction comes with an
   * answer from the other. So it is false for a pair the connector could reduce but Spark does not
   * trust.
   * That includes the same function with result types that differ, which cannot be read as it
   * stands, since its two sides' keys differ in type. An exception from a reducer overload other
   * than `UnsupportedOperationException` fails the query.
   *
   * @param other the transform expression to compare to
   * @return true if compatible, false if not
   */
  def isCompatible(other: TransformExpression): Boolean =
    readsAsItStands(other) || {
      val (r1, r2) = pairReducers(other)
      r1.isDefined || r2.isDefined
    }

  /**
   * Whether this transform and `other` are read as they stand, with no reduce: the same function
   * ([[isSameFunction]]) with result types that compare alike as partition key types. Both sides'
   * keys are then in one key space, unless an earlier join reduced both of its sides' keys
   * ([[TransformExpression.hasReducedKeys]]), which `KeyedShuffleSpec`'s two callers rule out
   * before asking. `isCompatible`, and both arms of
   * `KeyedShuffleSpec.isTransformExpressionCompatible` and `reducersBothWays`, ask this one
   * method, so the check that admits such a pair and the reduce that runs for it cannot disagree.
   */
  private[sql] def readsAsItStands(other: TransformExpression): Boolean =
    isSameFunction(other) && hasComparableResultType(other)

  /**
   * Whether this transform's result type and `other`'s compare alike as partition key types, i.e.
   * after `InternalRowComparableWrapper.comparableTypes`, which drops nullability and naming.
   */
  private def hasComparableResultType(other: TransformExpression): Boolean =
    InternalRowComparableWrapper.comparableTypes(Seq(dataType)) ==
      InternalRowComparableWrapper.comparableTypes(Seq(other.dataType))

  /**
   * Extract all literal parameters of this transform as V2 [[V2Literal]]s, preserving each value's
   * internal representation and its `DataType`, with no coercion. The generalized reducer is asked
   * only when they match the declared input types ([[literalParamsMatchInputTypes]]); the
   * deprecated one reads a single `IntegerType` parameter as an `Int`. Memoized.
   *
   * Examples:
   *   bucket(4, col)        => [Literal(4, IntegerType)]
   *   truncate(col, 3)      => [Literal(3, IntegerType)]
   *   days(col)             => []  (no literals)
   */
  private lazy val extractParameters: Array[V2Literal[_]] =
    literalParameters.map(l => LiteralValue(l.value, l.dataType): V2Literal[_]).toArray

  /**
   * Whether every literal parameter has the type the bound function declares at its position in
   * `inputTypes()`. Asked before the generalized reducer, which gets the literals' values without
   * Analyzer type coercion: a literal of another type (a legal implicit cast under
   * [[BoundFunction]]) would be handed to a connector that reads it as the declared type. Then the
   * generalized overload counts as not implemented, and the other overloads, which read no literal
   * by type, may still be asked. A literal past the declared arity has no declared type to compare
   * against, e.g. for an arity-flexible function. Column arguments are not checked, since they are
   * not passed to the connector; where Spark evaluates a transform, [[evaluableFunction]] checks
   * every argument. A transform with no literal parameter has nothing to check, so the connector's
   * `inputTypes()` is not called for it.
   */
  lazy val literalParamsMatchInputTypes: Boolean = literalParameters.isEmpty || {
    // Connector code: if it throws or returns null, the literals cannot be checked, so the
    // generalized reducer is not asked, as when a literal's type differs.
    val declaredTypes = TransformExpression.orElse(function.inputTypes(), null)
    declaredTypes != null && parameterPositions.forall { i =>
      i >= declaredTypes.length || children(i).dataType == declaredTypes(i)
    }
  }

  /**
   * Whether each position holds a parameter on both sides, a bare column on both sides, the same
   * nested transform on both sides, or the same expression of one column on both sides (e.g.
   * `b + 1` and `c + 1`, or `s.a` and `t.a`). These are the shapes [[functionId]] tells apart, and
   * a nested transform is compared as it does, by identity, so two instances of one function bound
   * for two scans line up. Positions past the shorter side's arity are not compared, so a pair
   * this admits differs at most in parameter values and arity, which the connector reducer
   * decides.
   */
  private def sameArgumentLayout(other: TransformExpression): Boolean =
    children.zip(other.children).zipWithIndex.forall { case ((c1, c2), i) =>
      (parameterPositions(i), other.parameterPositions(i)) match {
        case (true, true) => true
        case (false, false) => sameColumnLayout(c1, c2)
        case _ => false
      }
    }

  /** Whether two column arguments have one of the shapes [[sameArgumentLayout]] lines up. */
  private def sameColumnLayout(c1: Expression, c2: Expression): Boolean = (c1, c2) match {
    case (_: Attribute, _: Attribute) => true
    case (t1: TransformExpression, t2: TransformExpression) => t1.isSameFunction(t2)
    case _ => TransformExpression.sameShape(c1, c2)
  }

  /**
   * Whether one side is a `bucket(n, col)` and the other a transform with no parameter, over
   * columns that line up. Their arguments do not line up position by position, as the bucket's
   * count comes first, so the generalized overload, which is asked only of arguments that do
   * ([[sameArgumentLayout]]), is not asked. Each side is offered `reducer(ReducibleFunction)`,
   * which takes no parameter: a bucket that returns `null` from it keeps the other side's reducer.
   */
  private def isBucketWithParameterless(other: TransformExpression): Boolean = {
    def lineUp(bucket: TransformExpression, transform: TransformExpression): Boolean =
      bucket.numBucketsOpt.isDefined && transform.literalParameters.isEmpty &&
        bucket.columnSlots.length == transform.columnSlots.length &&
        bucket.columnSlots.zip(transform.columnSlots).forall { case (c1, c2) =>
          sameColumnLayout(c1, c2)
        }
    lineUp(this, other) || lineUp(other, this)
  }

  /**
   * Whether no literal parameter is null or has an array, map, struct or UDT type; those are not
   * passed to a connector reducer. Other scalars, such as intervals, are.
   */
  private[sql] def literalParamsPassable: Boolean =
    literalParameters.forall(l => l.value != null && (l.dataType match {
      case _: ArrayType | _: MapType | _: StructType | _: UserDefinedType[_] => false
      case _ => true
    }))

  /**
   * Return a [[Reducer]] that maps this transform's partition keys onto `other`'s, or None if there
   * is none: when either function is not a [[ReducibleFunction]], when the argument layouts or
   * literal parameters rule a reducer out, or when the connector reports it is not reducible.
   * Handles both parameterized (bucket, truncate) and non-parameterized (days, hours) functions.
   *
   * This answers one direction only, so it must not decide a pair: a reducer here reads as a
   * one-side reduce only if the other direction answered. Use [[pairReducers]].
   */
  private[sql] def reducers(other: TransformExpression): Option[Reducer[_, _]] =
    TransformExpression.reducerOf(reducerOutcome(other))

  /**
   * Both directions' reducers, `reducers(other)` and `other.reducers(this)`. A reducer in one
   * direction counts only if the other direction answered, by returning a reducer or `null`: a
   * one-side reduce is right only for a reducer that satisfies `r(f1(x)) = f2(x)`, and a two-sided
   * one such as a gcd of bucket counts, read as one-sided, would pair keys from two different
   * spaces. A direction that implements no reducer, or was not asked because a literal's type on
   * either side differs, says nothing about whether the other is one-sided, so the pair is
   * `(None, None)`.
   *
   * Also `(None, None)` when either side has no identity, since a reduce could be neither recorded
   * (`reducedTogetherWith`) nor reported for it; [[reducerOutcome]] refuses such a pair before
   * asking the connector, so `isCompatible`, `reducersBothWays` and [[reducers]] agree on it.
   *
   * The planner asks for a pair more than once, so a connector must answer it the same way each
   * time. An exception from a reducer overload other than `UnsupportedOperationException` fails
   * the query; one from `inputTypes()` counts as a literal type that differs. This does not check
   * [[readsAsItStands]] itself, which its callers ask first.
   */
  private[sql] def pairReducers(other: TransformExpression)
      : (Option[Reducer[_, _]], Option[Reducer[_, _]]) = {
    import TransformExpression._
    (reducerOutcome(other), other.reducerOutcome(this)) match {
      // A direction that was not asked the generalized overload, since a literal's type on either
      // side differs, gets the literal-types warning (`reducerOutcome`), so only a direction that
      // implements none gets the line that says it does.
      case (Reducible(_), back @ (Unimplemented | LiteralTypesDiffer)) =>
        if (back == Unimplemented) logOneDirection(this, other)
        (None, None)
      case (forth @ (Unimplemented | LiteralTypesDiffer), Reducible(_)) =>
        if (forth == Unimplemented) logOneDirection(other, this)
        (None, None)
      case (o1, o2) => (reducerOf(o1), reducerOf(o2))
    }
  }

  /** What probing the connector for a reducer onto `other` gave, logged when it failed. */
  private def reducerOutcome(other: TransformExpression): TransformExpression.Outcome = {
    import TransformExpression._
    val thisFunction: ReducibleFunction[_, _] = function match {
      case f: ReducibleFunction[_, _] => f
      case _ => return NotReducible
    }
    val otherFunction: ReducibleFunction[_, _] = other.function match {
      case o: ReducibleFunction[_, _] => o
      case _ => return NotReducible
    }
    // A side with no identity, e.g. a transform with a floating point parameter, is told apart
    // from no other, so it is never reduced.
    val bucketWithParameterless = isBucketWithParameterless(other)
    if (functionId.isEmpty || other.functionId.isEmpty ||
        !(bucketWithParameterless || sameArgumentLayout(other)) ||
        !literalParamsPassable || !other.literalParamsPassable) {
      return NotReducible
    }

    val thisParams = extractParameters
    val otherParams = other.extractParameters

    // Probe one reducer overload into an Outcome. Pure -- logging is decided once, below. An
    // `UnsupportedOperationException` means the overload is not implemented; any other exception
    // fails the query.
    def probe(call: => Reducer[_, _]): Outcome =
      try Option(call).fold[Outcome](NotReducible)(Reducible(_)) catch {
        case _: UnsupportedOperationException => Unimplemented
      }

    // A bucket against a transform with no parameter is offered only the parameterless overload,
    // see `isBucketWithParameterless`. Otherwise prefer the generalized overload. It reads its
    // literal parameters by type, so it is asked only when they have their declared types;
    // otherwise it counts as not implemented. Use another overload only if the generalized one is
    // not implemented; any other outcome is final.
    val outcome =
      (if (bucketWithParameterless) {
        probe(thisFunction.reducer(otherFunction))
      } else if (literalParamsMatchInputTypes && other.literalParamsMatchInputTypes) {
        // A copy of the memoized arrays per call, so a connector cannot change them.
        probe(thisFunction.reducer(thisParams.clone(), otherFunction, otherParams.clone()))
      } else {
        LiteralTypesDiffer
      }) match {
        // A parameterless pair falls back to the parameterless overload.
        case Unimplemented if thisParams.isEmpty && otherParams.isEmpty =>
          probe(thisFunction.reducer(otherFunction))
        // The deprecated overload is documented for bucket against bucket, and is offered a pair
        // resolved from two V2 `bucket` transforms, see `fromBucketTransform`. If that finds
        // nothing either, the outcome stays why the generalized one was not asked.
        case skipped @ (Unimplemented | LiteralTypesDiffer)
            if numBucketsOpt.isDefined && other.numBucketsOpt.isDefined =>
          val deprecated = probe(
            thisFunction.reducer(numBucketsOpt.get, otherFunction, other.numBucketsOpt.get))
          if (deprecated == Unimplemented) skipped else deprecated
        case outcome => outcome
      }

    // A pair read as it stands needs no reducer, so nothing its probe reports is logged. A bucket
    // against a transform with no parameter logs a missing reducer at DEBUG only: the warning asks
    // for the generalized overload, which is never asked of such a pair.
    outcome match {
      case Unimplemented if !readsAsItStands(other) =>
        if (bucketWithParameterless) logNoParameterlessReducer(this, other)
        else logNoReducer(function)
      case LiteralTypesDiffer if !readsAsItStands(other) =>
        // Name the side whose literal parameters do not have its declared types. That is this
        // side unless its own check passed; the other side's check ran only if it did.
        logLiteralTypesDiffer(if (literalParamsMatchInputTypes) other.function else function)
      case _ =>
    }
    outcome
  }

  /**
   * The unordered pair of transforms whose reduce produced this expression's keys, which is what
   * identifies the key space they landed in. Reducing is symmetric, so the two sides of one reduce
   * carry the same pair.
   */
  private def reducedKeySpace: Option[Set[TransformFunctionId]] =
    for (self <- functionId; partner <- reducedWith) yield Set(self, partner)

  /**
   * Whether this and `other` describe the same reduced key space, i.e. whether the same pair of
   * transforms was reduced together to produce both.
   *
   * Two reduces that happen to land on the same space through different pairings are not
   * recognised as one. For instance `bucket(12)` with `bucket(8)` and `bucket(12)` with
   * `bucket(20)` both reduce onto `id % 4`. The [[Reducer]] API does not name the space it reduces
   * onto, so the pairing is all there is to compare.
   */
  def hasSameReducedKeys(other: TransformExpression): Boolean =
    reducedKeySpace.isDefined && reducedKeySpace == other.reducedKeySpace

  /**
   * Records that this expression's keys were reduced together with `other`'s. Both need an
   * identity; this fails rather than leave reduced keys looking raw. Unreachable, since
   * `pairReducers` returns no reducer for a pair where either side has none. A planner-built
   * transform can lack one, e.g. `bucket(4, b + c)` from `createPartitioning` or a broadcast
   * join's expansion, so that guard, and `KeyedShuffleSpec.reducersBothWays` recording the pair it
   * asked (over a placeholder column where the pair compared only over the shared key), not
   * the scan's `supportsExpressions`, is what keeps this from failing.
   */
  def reducedTogetherWith(other: TransformExpression): TransformExpression =
    (functionId, other.functionId) match {
      case (Some(_), Some(partner)) => copy(reducedWith = Some(partner))
      case _ =>
        throw SparkException.internalError(
          s"Cannot record a reduce of $this with $other: a transform without an identity " +
            "cannot be reduced, and pairReducers returns no reducer for one.")
    }

  override def dataType: DataType = function.resultType()

  /**
   * The same transform over `newChildren`. A reduced transform also carries its partner's
   * argument shape in `reducedWith`, which has to follow its own, or the two sides of one reduce
   * stop sharing a key space: a broadcast join's key expansion turns `bucket(12, id)` into
   * `bucket(12, x + 1)`, and its partner must become an expression over one column too. The
   * partner that pairs with this one on the other side has the same argument shape, since
   * `argumentShape` admits no other.
   */
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression = {
    val rebuilt = copy(children = newChildren)
    rebuilt.columnSlots match {
      case Seq(slot) if reducedWith.isDefined =>
        rebuilt.copy(reducedWith = reducedWith.map(TransformExpression.withColumnShape(_, slot)))
      case _ => rebuilt
    }
  }

  /**
   * The bound function, when Spark could call it for this transform: a [[ScalarFunction]], over
   * keys no join reduced. See [[resolvedFunction]].
   */
  private def scalarFunction: Option[ScalarFunction[_]] = function match {
    case scalarFunc: ScalarFunction[_] if reducedWith.isEmpty => Some(scalarFunc)
    case _ => None
  }

  /**
   * The scalar function call this transform stands for, over its arguments as they are, the
   * literal parameters included. `None` when the bound function is not a [[ScalarFunction]], and
   * also when a join reduced this expression's keys, since then the call no longer computes them.
   * Evaluating it to place a row would send the row to a partition it does not belong to. That
   * second arm is a local gate. No caller reaches it today, because every consumer of a reduced
   * partitioning refuses it first, and the write path never sees one. The write path
   * (`DistributionAndOrderingUtils`) casts the arguments to the function's input types itself.
   * `eval` and `doGenCode` use [[evaluableFunction]] instead.
   */
  lazy val resolvedFunction: Option[Expression] =
    scalarFunction.map(V2ExpressionUtils.resolveScalarFunction(_, children))

  /**
   * The call `eval` runs: [[resolvedFunction]], with each argument at the type the function
   * declares for it in `inputTypes()`, see `atDeclaredType` for which arguments suit. `None` when
   * an argument does not, when there is another number of arguments, when the call fails to
   * resolve, and wherever `resolvedFunction` is `None`. `eval` rethrows a failure to resolve. A
   * storage-partitioned join shuffles instead of evaluating such a transform, so each case but
   * reduced keys is logged once, see `logNotScalar`, `logArgumentsMismatch` and
   * `logCannotResolve`.
   */
  def evaluableFunction: Option[Expression] = evaluableFunctionAttempt match {
    case Success(call) => call
    case _ => None
  }

  /**
   * The call, or why it failed to resolve, e.g. a Java `ScalarFunction` that implements neither a
   * magic method nor `produceResult`, connector code that throws, or a `LinkageError` for a
   * connector class whose dependency is missing, which the planner would otherwise hit for a
   * layout it does not pick.
   * Computed and logged once, since a `lazy val` whose initializer throws runs it again on each
   * access. Not serialized, so an executor resolves it again rather than receiving the call (or
   * the failure) the driver resolved while planning.
   */
  @transient private lazy val evaluableFunctionAttempt: Try[Option[Expression]] =
    try Success(resolveEvaluableFunction(quiet = false)) catch {
      case e @ (NonFatal(_) | _: LinkageError) =>
        TransformExpression.logCannotResolve(function, e)
        Failure(e)
    }

  /**
   * Whether [[evaluableFunction]] is defined, without logging why not, or what resolving its call
   * threw. For `KeyedShuffleSpec.createPartitioning`, which fails on a transform it cannot
   * evaluate rather than shuffle otherwise, so that no line claims a join does not evaluate it,
   * and which makes what was thrown the cause of its error.
   */
  private[sql] def isEvaluableQuietly: Try[Boolean] =
    try Success(resolveEvaluableFunction(quiet = true).isDefined) catch {
      case e @ (NonFatal(_) | _: LinkageError) => Failure(e)
    }

  private def resolveEvaluableFunction(quiet: Boolean): Option[Expression] = scalarFunction match {
    case None =>
      // Reduced keys are the planner's own doing, so only a function Spark cannot call is logged.
      if (!quiet && !function.isInstanceOf[ScalarFunction[_]]) {
        TransformExpression.logNotScalar(function)
      }
      None
    case Some(scalarFunc) =>
      val arguments = children
      val declaredTypes = scalarFunc.inputTypes().toSeq
      val typed = arguments.zip(declaredTypes).map { case (argument, declaredType) =>
        TransformExpression.atDeclaredType(argument, declaredType, storedKey)
      }
      if (arguments.length == declaredTypes.length && typed.forall(_.isDefined)) {
        val call = V2ExpressionUtils.resolveScalarFunction(scalarFunc, typed.flatten)
        TransformExpression.methodLookupFailure(call) match {
          case None => Some(call)
          case failure =>
            // The types the call was resolved over, i.e. after the casts of narrower arguments.
            if (!quiet) {
              TransformExpression.logArgumentsMismatch(scalarFunc, typed.flatten.map(_.dataType),
                declaredTypes, failure)
            }
            None
        }
      } else {
        if (!quiet) {
          TransformExpression.logArgumentsMismatch(scalarFunc, arguments.map(_.dataType),
            declaredTypes, None)
        }
        None
      }
  }

  /**
   * Whether the code of [[evaluableFunction]] falls back to `eval` on the input row, as the call of
   * a function with only `produceResult` does. This transform is not a [[CodegenFallback]], so the
   * places that keep such code apart name it (see `CodegenFallback.generate`).
   */
  lazy val fallsBackToEval: Boolean =
    evaluableFunction.exists(_.exists(_.isInstanceOf[CodegenFallback]))

  override def eval(input: InternalRow): Any = evaluableFunctionAttempt match {
    case Success(Some(call)) => call.eval(input)
    case Failure(e) => throw e
    case _ => throw QueryExecutionErrors.cannotEvaluateExpressionError(this)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    evaluableFunctionAttempt match {
      case Success(Some(call)) => call.genCode(ctx)
      case Failure(e) => throw e
      case _ => throw QueryExecutionErrors.cannotGenerateCodeForExpressionError(this)
    }
}

object TransformExpression extends Logging {
  /**
   * What was logged once, keyed by its kind: `notScalar:functionClass`,
   * `mismatch:functionClass:argumentTypes:declaredTypes` and its `unreachable:` counterpart for a
   * method that cannot be invoked, since one class can declare other input types per instance,
   * e.g. one per column type, and `failure:functionClass:failureClass`, so that a function class
   * that fails in another way is warned about again. The reducer dispatch adds
   * `literalTypes:functionClass`, `noReducer:functionClass` and
   * `onedirection:transform:transform`, each transform by name, literal parameters and class.
   */
  private val loggedOnce: java.util.Set[String] = ConcurrentHashMap.newKeySet[String]()

  /**
   * Runs `line` the first time `key` is seen while its level is `enabled`. A line its level drops
   * does not take the key, so it is logged once the level is on.
   */
  private def logOnce(key: String, enabled: Boolean)(line: => Unit): Unit =
    if (enabled && loggedOnce.add(key)) line

  /**
   * `value`, or `fallback` when it throws. `name()`, `inputTypes()` and a failure's message are
   * connector code, which can throw as the call did, e.g. a `NoClassDefFoundError` for a missing
   * dependency. A log line or an error message must not fail planning, nor must reading the
   * declared types to decide which reducer overload to ask.
   */
  private[sql] def orElse[T](value: => T, fallback: => T): T =
    try value catch { case NonFatal(_) | _: LinkageError => fallback }

  /**
   * `dataType` for a log line, a user-defined type by its class, since its `catalogString` is its
   * `sqlType`'s.
   */
  private def typeName(dataType: DataType): String = dataType match {
    case udt: UserDefinedType[_] => s"${udt.getClass.getName}(${udt.sqlType.catalogString})"
    case other => other.catalogString
  }

  private def typeList(types: Seq[DataType]): String = types.map(typeName).mkString("(", ", ", ")")

  /** `function` for a log line: "partition transform NAME (CLASS)". */
  private def transformLabel(function: BoundFunction): MessageWithContext = {
    val functionClass = function.getClass.getName
    log"partition transform ${MDC(FUNCTION_NAME, orElse(function.name(), functionClass))} " +
      log"(${MDC(CLASS_NAME, functionClass)})"
  }

  /**
   * What `e`, a failure to look up the method a call invokes, says about the lookup, for the
   * info line: a `SparkThrowable`'s message template filled in, without the condition and SQL
   * state that its message carries, and that read as a Spark bug for the `INTERNAL_ERROR` of
   * `methodNotFoundError`. Anything else by `toString`, so with its class. The failure's class
   * alone when that text throws, is null or is empty. The debug line has the whole failure.
   */
  private[expressions] def failureText(e: Throwable): String = {
    val text = orElse(e match {
      case t: SparkThrowable if t.getCondition != null =>
        SparkThrowableHelper.errorReader.getErrorMessage(t.getCondition,
          t.getMessageParameters.asScala.toMap)
      case _ => e.toString
    }, null)
    Option(text).map(_.trim).filter(_.nonEmpty).getOrElse(e.getClass.getName)
  }

  /**
   * The line `logArgumentsMismatch` logs, for the argument and declared type lists. With
   * `lookupFailure`, the arguments suit the input types, cast where they are narrower, but the
   * method the call resolves to cannot be invoked with them, and the line ends with what the
   * lookup says. Without it, there is no `ERROR` in its context.
   */
  private[expressions] def argumentsMismatchMessage(
      function: BoundFunction,
      arguments: String,
      declared: String,
      lookupFailure: Option[Throwable]): MessageWithContext = {
    val head = log"The " + transformLabel(function) + log" declares the input types " +
      log"${MDC(FUNCTION_PARAM, declared)}, "
    lookupFailure match {
      case None =>
        head + log"which do not take arguments of types ${MDC(ARGS, arguments)}, so a " +
          log"storage-partitioned join does not evaluate it"
      case Some(e) =>
        head + log"but the method its call resolves to cannot be invoked with arguments of " +
          log"types ${MDC(ARGS, arguments)}, since it or its class is not public or it does not " +
          log"take their Java classes, so a storage-partitioned join does not evaluate it: " +
          log"${MDC(ERROR, failureText(e))}"
    }
  }

  /**
   * Logs that `function`'s input types do not take `argumentTypes`, or, with `lookupFailure`, that
   * the method its call resolves to cannot be invoked with them, see `evaluableFunction` and
   * `argumentsMismatchMessage`. A lookup failure is logged with its stack trace at debug level.
   */
  private def logArgumentsMismatch(
      function: BoundFunction,
      argumentTypes: Seq[DataType],
      declaredTypes: Seq[DataType],
      lookupFailure: Option[Throwable]): Unit = {
    val arguments = typeList(argumentTypes)
    val declared = typeList(declaredTypes)
    val kind = if (lookupFailure.isDefined) "unreachable" else "mismatch"
    logOnce(s"$kind:${function.getClass.getName}:$arguments:$declared", log.isInfoEnabled) {
      logInfo(argumentsMismatchMessage(function, arguments, declared, lookupFailure))
    }
    lookupFailure.foreach { e =>
      logDebug(log"Cannot invoke the method a call of the " + transformLabel(function) +
        log" resolves to", e)
    }
  }

  /** Logs that `function` is not a `ScalarFunction`, so Spark cannot call it. */
  private def logNotScalar(function: BoundFunction): Unit = {
    logOnce(s"notScalar:${function.getClass.getName}", log.isInfoEnabled) {
      logInfo(log"The " + transformLabel(function) + log" is not a ScalarFunction, so Spark " +
        log"does not evaluate it")
    }
  }

  /** Logs that a call of `function` failed to resolve, see `evaluableFunction`. */
  private def logCannotResolve(function: BoundFunction, e: Throwable): Unit = {
    logOnce(s"failure:${function.getClass.getName}:${e.getClass.getName}", log.isWarnEnabled) {
      logWarning(log"Cannot resolve a call of the " + transformLabel(function) +
        log", so a storage-partitioned join does not evaluate it: " +
        log"${MDC(ERROR, orElse(e.toString, e.getClass.getName))}")
    }
    logDebug(log"Cannot resolve a call of the " + transformLabel(function), e)
  }

  /**
   * Logs that `function` declares other types for its literal parameters than the transform's
   * literals have, so Spark does not ask its generalized reducer: at WARN once per function class,
   * and at DEBUG.
   */
  private def logLiteralTypesDiffer(function: BoundFunction): Unit = {
    def line: MessageWithContext = log"The " + transformLabel(function) + log" declares other " +
      log"input types than the transform's literal parameters have, or its input types cannot " +
      log"be read, so Spark does not offer them " +
      log"to reducer(Literal[], ReducibleFunction, Literal[]); treating as not reducible."
    logOnce(s"literalTypes:${function.getClass.getName}", log.isWarnEnabled)(logWarning(line))
    logDebug(line)
  }

  /** Logs that `function` implements no reducer: at WARN once per function class, and at DEBUG. */
  private def logNoReducer(function: BoundFunction): Unit = {
    def line: MessageWithContext = log"The " + transformLabel(function) + log" implements no " +
      log"reducer; treating as not reducible. Override " +
      log"reducer(Literal[], ReducibleFunction, Literal[]) to enable SPJ."
    logOnce(s"noReducer:${function.getClass.getName}", log.isWarnEnabled)(logWarning(line))
    logDebug(line)
  }

  /**
   * Logs at DEBUG, once per pair of function classes, that the function of `t` implements no
   * reducer onto that of `other`, for a pair that is offered only `reducer(ReducibleFunction)`.
   */
  private def logNoParameterlessReducer(
      t: TransformExpression,
      other: TransformExpression): Unit = {
    val key = s"noParameterlessReducer:${t.function.getClass.getName}:" +
      other.function.getClass.getName
    logOnce(key, log.isDebugEnabled) {
      logDebug(log"No reducer between the partition transforms " +
        log"${MDC(LEFT_EXPR, transformText(t))} and ${MDC(RIGHT_EXPR, transformText(other))}")
    }
  }

  /**
   * Logs that `reducing` has a reducer onto `other` that Spark does not use, because `other`
   * implements no reducer back, once per pair of transforms as the line names them, by name,
   * literal parameters and class (`transformText`). So one class bound under several names, or
   * with several bucket counts, is logged per pair. The key holds no canonical name:
   * `canonicalName()` defaults to a fresh random name per call, which would make every query's
   * transforms a new key. See `pairReducers`.
   */
  private def logOneDirection(reducing: TransformExpression, other: TransformExpression): Unit = {
    val key = s"onedirection:${transformText(reducing)}:${transformText(other)}"
    logOnce(key, log.isInfoEnabled) {
      logInfo(log"A storage-partitioned join does not use the reducer of the partition transform " +
        log"${MDC(LEFT_EXPR, transformText(reducing))} onto the partition transform " +
        log"${MDC(RIGHT_EXPR, transformText(other))}: the second implements no reducer back, so " +
        log"Spark cannot tell whether the reducer is one-sided. If the second function has a " +
        log"reducer onto the first for this pair, as when both reduce onto a common key space, " +
        log"returning it restores the reduce. If it has none, returning null instead of leaving " +
        log"it unimplemented says that the first one's reducer is one-sided.")
    }
  }

  /**
   * `t` for a log line by its function's name, literal parameters and class, e.g.
   * `bucket(12) (com.example.BucketFunction)` or `truncate(3) (com.example.TruncateFunction)`. It
   * uses `name()`, as `transformLabel` does, since a default `canonicalName()` is a random name.
   * One value per transform, so that the two sides of a pair do not repeat a key of the line's
   * context, as two `transformLabel`s would. The literal parameters come from the table's
   * partitioning, so the values stay bounded.
   */
  private def transformText(t: TransformExpression): String = {
    val functionClass = t.function.getClass.getName
    val params = if (t.literalParameters.isEmpty) "" else {
      t.literalParameters.map(_.sql).mkString("(", ", ", ")")
    }
    orElse(t.function.name(), functionClass) + params + s" ($functionClass)"
  }

  /**
   * `e` with its one column replaced by a placeholder, so that `x + 1` and `y + 1` compare equal;
   * None when `e` is unresolved, references other than one column, or is not deterministic. A
   * `FLOAT` or `DOUBLE` literal stands as its bits ([[FloatingPointLiteralBits]]), since `Literal`
   * equality equates `0.0` with `-0.0`, and every NaN with every other (SPARK-62196), which the
   * expression can tell apart, e.g. `CAST(0.0D / a AS STRING)` and `CAST(-0.0D / a AS STRING)`.
   */
  private[sql] def expressionShape(e: Expression): Option[Expression] =
    if (e.resolved && e.deterministic && e.references.size == 1) {
      Some(QueryPlan.normalizeExpressions(e, e.references.toSeq).transform {
        case Literal(d: Double, DoubleType) =>
          FloatingPointLiteralBits(java.lang.Double.doubleToRawLongBits(d), DoubleType)
        case Literal(f: Float, FloatType) =>
          FloatingPointLiteralBits(java.lang.Float.floatToRawIntBits(f), FloatType)
      })
    } else {
      None
    }

  /**
   * The shape an identity gives a column argument: `ColumnRef` for a bare column, otherwise its
   * [[expressionShape]], or `None` when it has none. `withColumnShape` uses it for every column
   * argument, and `functionId` for every one but a nested transform, which it records by that
   * transform's own identity (`Nested`), not by its expression shape. No scan or template puts a
   * transform in a column slot, so a rebuilt member's identity and its partner's stay comparable.
   */
  private[sql] def columnShape(e: Expression): Option[TransformFunctionId.ArgumentShape] =
    e match {
      case _: Attribute => Some(TransformFunctionId.ArgumentShape.ColumnRef)
      case _ => expressionShape(e).map(TransformFunctionId.ArgumentShape.Expr(_))
    }

  /**
   * `id` with each column argument's shape replaced by `argument`'s, see [[columnShape]].
   * Unchanged when `argument` has no shape.
   */
  private[sql] def withColumnShape(id: TransformFunctionId, argument: Expression)
      : TransformFunctionId = {
    import TransformFunctionId.ArgumentShape
    columnShape(argument).fold(id) { s =>
      id.copy(argumentShapes = id.argumentShapes.map {
        case ArgumentShape.ColumnRef | ArgumentShape.Expr(_) => s
        case other => other
      })
    }
  }

  /**
   * Whether `Literal` equality tells apart every two values of `dataType`, so that a parameter of
   * the type can be part of a transform's identity. Not for a `FLOAT` or `DOUBLE`, alone or nested,
   * a UDT's underlying type included: `Literal` equates every NaN with every other, and a
   * top-level `0.0` with `-0.0`.
   */
  private def comparesExactly(dataType: DataType): Boolean = !dataType.existsRecursively {
    case FloatType | DoubleType => true
    case udt: UserDefinedType[_] => !comparesExactly(udt.sqlType)
    case _ => false
  }

  /** Whether `a` and `b` are the same expression of one column each, see [[expressionShape]]. */
  private[sql] def sameShape(a: Expression, b: Expression): Boolean =
    expressionShape(a).exists(expressionShape(b).contains)

  /**
   * Whether `e` is a partition expression whose keys a join reduced onto a key space that no
   * transform describes, so that `e` no longer computes them. False after a one-side reduce, where
   * the expression reported is the target transform and describes the reduced keys exactly. False
   * for anything that is not a [[TransformExpression]], an attribute in particular, since a reduce
   * always leaves a transform behind.
   */
  def hasReducedKeys(e: Expression): Boolean = e match {
    case t: TransformExpression => t.reducedWith.isDefined
    case _ => false
  }

  /** The result of probing one reducer overload, for the dispatch in [[TransformExpression]]. */
  private sealed trait Outcome
  private case class Reducible(reducer: Reducer[_, _]) extends Outcome
  private case object NotReducible extends Outcome
  private case object Unimplemented extends Outcome
  /** The generalized overload was not asked, since a literal parameter's type is not declared. */
  private case object LiteralTypesDiffer extends Outcome

  /** The reducer an [[Outcome]] found, if it found one. */
  private def reducerOf(o: Outcome): Option[Reducer[_, _]] = o match {
    case Reducible(r) => Some(r)
    case _ => None
  }

  /**
   * `argument` at `declaredType`, or `None` when the function could not take it. See
   * [[TransformExpression.evaluableFunction]].
   *
   * An argument goes as it is when it is stored the way the declared type is (`storedAlike`),
   * which is how a function read it before this check, apart from two datetime or interval types,
   * which go as they are only as `datetimeCastKeepsValue` says, or by their physical type alone
   * with `datetimeByStorage`, for a transform rebuilt over a cogroup's key (`storedKey`). A
   * numeric argument narrower than declared (`UpCastRule.legalNumericPrecedence`), e.g. a
   * `SMALLINT` against an `INT` or an `INT` against a `DOUBLE`, is held as another JVM type, so it
   * is cast. That gives the value a magic `invoke` got from Java's widening before this check,
   * which can lose digits for a `BIGINT` against a `DOUBLE` as it did there, and needs no time
   * zone. Anything else is refused, a `DATE` against a `TIMESTAMP` in particular, whose cast takes
   * the session time zone. A call whose arguments all suit is still refused when the method it
   * invokes cannot take them, see `methodLookupFailure`.
   */
  private def atDeclaredType(
      argument: Expression,
      declaredType: DataType,
      datetimeByStorage: Boolean): Option[Expression] =
    (argument.dataType, declaredType) match {
      case (argumentType, _) if storedAlike(argumentType, declaredType, nested = false,
          datetimeByStorage = datetimeByStorage) =>
        Some(argument)
      case (argumentType, _) if UpCastRule.legalNumericPrecedence(argumentType, declaredType) =>
        Some(Cast(argument, declaredType))
      case _ =>
        None
    }

  /**
   * Why the method `call` invokes does not take its arguments, or `None` when it does. `Invoke`
   * and `StaticInvoke` look it up again from the arguments' classes, a user-defined type's being
   * `Object`, and only among public methods, so a magic `invoke` the declared types found may not
   * be reachable. Looked up here, so that such a call is refused as the argument mismatch it is,
   * rather than failing in `eval`.
   */
  private def methodLookupFailure(call: Expression): Option[Throwable] =
    try {
      call match {
        case i: objects.Invoke => i.method
        case s: objects.StaticInvoke => s.method
        case _ =>
      }
      None
    } catch {
      case NonFatal(e) => Some(e)
    }

  /**
   * Whether a key of type `from` and one of type `to` holding one value are stored as the same
   * bytes in an unsafe row, and order alike read as either type. A cogroup pairs the groups of its
   * two sides by comparing their key rows, ordered by its left side's key types, so keys of other
   * types pair their groups wrongly, or fail, see `KeyedShuffleSpec.createPartitioning`. As
   * `storedAlike` for a nested value, apart from decimals and from two datetime or interval types.
   * Two decimals of one scale are stored
   * alike, whatever their precision, when both are stored as a `long`, up to
   * `Decimal.MAX_LONG_DIGITS` digits, or both as bytes. A row, the key itself or a struct field,
   * reads a `long` at a smaller precision than its value has as it is. An array element, or a
   * map's key or value, is read with a check that fails for a value of more digits than that
   * precision, as one stored as bytes is anywhere. So a cogroup over such keys can fail, but never
   * pairs its groups wrongly. Two datetime or interval types are compared by their physical type,
   * e.g. a `TIME` key and a `TIMESTAMP` column, which the hash shuffle hashes alike. Nanosecond
   * timestamps with and without a time zone, though stored and hashed alike, have physical types
   * of their own, so they are not taken for each other. A key taken here goes to the layout's
   * function by storage too, see `TransformExpression.storedKey`, unless the function cannot take
   * it even so, e.g. a nested decimal of more precision than declared.
   */
  private[sql] def keysStoredAlike(from: DataType, to: DataType): Boolean =
    storedAlike(from, to, nested = true, anyNestedPrecision = true, datetimeByStorage = true)

  /**
   * Whether a value of type `from` is stored the way one of type `to` is, so that a function
   * declaring `to` reads it as it is:
   *  - two types with one physical type, e.g. a `VARCHAR` and a string of the same collation, a
   *    `DATE` and an `INT`, or a `TIMESTAMP` and a `BIGINT`. A user-defined type is stored as its
   *    `sqlType`. A function reads one datetime or interval type as another only as
   *    `datetimeCastKeepsValue` says;
   *  - two structs, arrays or maps whose fields, elements, keys and values are stored alike, by
   *    position. Field names and nullability do not change how a value is stored. A function
   *    declaring a non-nullable field gets the values a nullable one holds;
   *  - two decimals of one scale, so that the unscaled digits a function reads are the same. At the
   *    top level the function gets the `Decimal` itself, whatever precision it declares, e.g. a
   *    `DECIMAL(12,2)` key of a cogroup that does not coerce its keys against a function declaring
   *    `DECIMAL(10,2)`, see `KeyedShuffleSpec.createPartitioning`. Nested in an unsafe row, a
   *    decimal is read at the declared precision: it is stored as a `long` up to
   *    `Decimal.MAX_LONG_DIGITS` digits and as bytes above, so there `to` needs no less precision,
   *    and both on one side of that.
   * With `anyNestedPrecision`, a nested decimal of any precision on one side of that. With
   * `datetimeByStorage`, two datetime or interval types by their physical type alone, whatever
   * they hold, e.g. a `TIME` and a `TIMESTAMP`. `keysStoredAlike` asks both; a transform rebuilt
   * over a cogroup's key stored alike (`storedKey`) asks only the latter, so that a nested decimal
   * of more precision than declared still fails while planning.
   */
  private def storedAlike(
      from: DataType,
      to: DataType,
      nested: Boolean,
      anyNestedPrecision: Boolean = false,
      datetimeByStorage: Boolean = false): Boolean = {
    def alike(f: DataType, t: DataType, nested: Boolean): Boolean =
      storedAlike(f, t, nested, anyNestedPrecision, datetimeByStorage)
    (from, to) match {
      case _ if from == to => true
      case (udt: UserDefinedType[_], _) => alike(udt.sqlType, to, nested)
      case (_, udt: UserDefinedType[_]) => alike(from, udt.sqlType, nested)
      case (f: StructType, t: StructType) =>
        f.length == t.length && f.fields.zip(t.fields).forall { case (ff, tf) =>
          alike(ff.dataType, tf.dataType, nested = true)
        }
      case (f: ArrayType, t: ArrayType) => alike(f.elementType, t.elementType, nested = true)
      case (f: MapType, t: MapType) =>
        alike(f.keyType, t.keyType, nested = true) && alike(f.valueType, t.valueType, nested = true)
      case (f: DecimalType, t: DecimalType) =>
        f.scale == t.scale && (!nested || ((anyNestedPrecision || f.precision <= t.precision) &&
          DecimalType.isByteArrayDecimalType(f) == DecimalType.isByteArrayDecimalType(t)))
      case (_: DatetimeType | _: AnsiIntervalType, _: DatetimeType | _: AnsiIntervalType)
          if !datetimeByStorage && !datetimeCastKeepsValue(from, to) => false
      case _ =>
        val physical = PhysicalDataType(from)
        physical != UninitializedPhysicalType && physical == PhysicalDataType(to)
    }
  }

  /**
   * Whether Spark's cast from the datetime or interval type `from` to another one, `to`, leaves
   * every value unchanged, which `storedAlike` asks besides one physical type, so that a function
   * declaring `to` gets one value however it reaches it, as it is or cast by the write path, whose
   * implicit cast depends on `spark.sql.ansi.enabled`. That holds for a type of the same class at
   * no finer a precision or end field, e.g. a `TIME(3)` against a `TIME(6)`,
   * or a `DAY TO HOUR` interval against a `DAY TO SECOND` one. A timestamp goes by its family,
   * local or not, and its fractional precision (`TimestampFamily`), e.g. a `TIMESTAMP_NTZ(7)`
   * against a `TIMESTAMP_NTZ(9)`. Not one of a finer precision or end field, which the cast
   * truncates. Not one of another class, though both can share a physical type: a `TIME` holds
   * nanoseconds of the day where a `TIMESTAMP` holds microseconds since the epoch, a `YEAR TO
   * MONTH` interval holds months where a `DATE` holds days, a `DAY TO SECOND` interval holds a
   * duration where a `TIMESTAMP` holds an instant, and a `TIMESTAMP_NTZ` holds a local time where
   * a `TIMESTAMP` holds an instant, which the cast converts with the session time zone. Where the
   * write path passes such a value as it is, e.g. an interval, which it never casts, refusing it
   * costs a join only its storage-partitioned plan. A cogroup's key stored as the layout's column
   * is goes to the function by storage, see `storedKey`.
   */
  private def datetimeCastKeepsValue(from: DataType, to: DataType): Boolean =
    (TimestampFamily.fractionalPrecision(from), TimestampFamily.fractionalPrecision(to)) match {
      case (Some(f), Some(t)) => TimestampFamily.isLtz(from) == TimestampFamily.isLtz(to) && f <= t
      case _ => (from, to) match {
        case (f: TimeType, t: TimeType) => f.precision <= t.precision
        case (f: DayTimeIntervalType, t: DayTimeIntervalType) => f.endField <= t.endField
        case (f: YearMonthIntervalType, t: YearMonthIntervalType) => f.endField <= t.endField
        // `storedAlike` takes two equal types first, so these are of other classes.
        case _ => false
      }
    }
}
