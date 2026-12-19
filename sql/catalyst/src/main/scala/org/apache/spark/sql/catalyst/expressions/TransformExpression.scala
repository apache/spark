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

import org.apache.spark.internal.{Logging, MDC}
import org.apache.spark.internal.LogKeys.{LEFT_EXPR, RIGHT_EXPR}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, Reducer, ReducibleFunction, ScalarFunction}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.DataType

/**
 * Represents a partition transform expression, for instance, `bucket`, `days`, `years`, etc.
 *
 * @param function the transform function itself. Spark will use it to decide whether two
 *                 partition transform expressions are compatible.
 * @param numBucketsOpt the number of buckets if the transform is `bucket`. Unset otherwise.
 */
case class TransformExpression(
    function: BoundFunction,
    children: Seq[Expression],
    numBucketsOpt: Option[Int] = None) extends Expression {

  override def nullable: Boolean = true

  /**
   * Whether this [[TransformExpression]] has the same semantics as `other`.
   * For instance, `bucket(32, c)` is equal to `bucket(32, d)`, but not to `bucket(16, d)` or
   * `year(c)`.
   *
   * This will be used, for instance, by Spark to determine whether storage-partitioned join can
   * be triggered, by comparing partition transforms from both sides of the join and checking
   * whether they are compatible.
   *
   * @param other the transform expression to compare to
   * @return true if this and `other` has the same semantics w.r.t to transform, false otherwise.
   */
  def isSameFunction(other: TransformExpression): Boolean = other match {
    case TransformExpression(otherFunction, _, otherNumBucketsOpt) =>
      function.canonicalName() == otherFunction.canonicalName() &&
        numBucketsOpt == otherNumBucketsOpt
    case _ =>
      false
  }

  /**
   * Whether this [[TransformExpression]]'s function is compatible with the `other`
   * [[TransformExpression]]'s function.
   *
   * This is true if the pair is read as it stands ([[readsAsItStands]]), which asks the connector
   * nothing, here or in `KeyGroupedShuffleSpec.reducers`. Otherwise it is true if both are
   * instances of [[ReducibleFunction]] and there exists a [[Reducer]] r(x) such that
   * r(t1(x)) = t2(x), or r(t2(x)) = t1(x), for all input x, or reducers r1(x) and r2(x) such that
   * r1(t1(x)) = r2(t2(x)). It asks [[pairReducers]], so a reducer from one direction does not count
   * when the other direction implements none. That includes the same function with result types
   * that differ, which cannot be read as it stands, since its two sides' keys differ in type.
   *
   * @param other the transform expression to compare to
   * @return true if compatible, false if not
   */
  def isCompatible(other: TransformExpression): Boolean =
    readsAsItStands(other) || {
      val (thisReducer, otherReducer) = pairReducers(other)
      thisReducer.isDefined || otherReducer.isDefined
    }

  /**
   * Whether this transform and `other` are read as they stand, with no reduce: the same function
   * ([[isSameFunction]]) with result types that compare alike as partition key types. Both sides'
   * keys are then in one key space. `isCompatible`, `KeyGroupedShuffleSpec.isExpressionCompatible`
   * and `KeyGroupedShuffleSpec.reducers` ask this one method, so the check that admits such a pair
   * and the reduce that runs for it cannot disagree.
   */
  private[catalyst] def readsAsItStands(other: TransformExpression): Boolean =
    isSameFunction(other) && hasComparableResultType(other)

  /**
   * Whether this transform's result type and `other`'s compare alike as partition key types, i.e.
   * after `InternalRowComparableWrapper.comparableTypes`, which drops nullability and naming.
   */
  private def hasComparableResultType(other: TransformExpression): Boolean =
    InternalRowComparableWrapper.comparableTypes(Seq(dataType)) ==
      InternalRowComparableWrapper.comparableTypes(Seq(other.dataType))

  /**
   * The reducers of both directions: this transform's onto `other`, and `other`'s onto this one.
   *
   * A reducer in one direction alone is read as a one-side reduce, `r(f1(x)) = f2(x)`, and
   * `KeyGroupedShuffleSpec.reducers` pairs the reduced keys with the other side's keys as they
   * are. Only the other direction's `null` says the reducer is alone. A direction that throws
   * `UnsupportedOperationException` implements no reducer, which says nothing about whether the
   * reducer is one-sided or needs one from the other side too, as a gcd of bucket counts does, and
   * read as one-sided that would pair keys from two different key spaces. So a reducer counts only
   * if the other direction answered, and otherwise the pair has no reducer in either direction.
   */
  private[catalyst] def pairReducers(other: TransformExpression)
      : (Option[Reducer[_, _]], Option[Reducer[_, _]]) = {
    import TransformExpression.{Reducible, Unimplemented}
    (reducerAnswer(other), other.reducerAnswer(this)) match {
      case (Reducible(_), Unimplemented) =>
        TransformExpression.logOneDirection(this, other)
        (None, None)
      case (Unimplemented, Reducible(_)) =>
        TransformExpression.logOneDirection(other, this)
        (None, None)
      case (a, b) => (a.reducer, b.reducer)
    }
  }

  /**
   * Return a [[Reducer]] for this transform expression on another
   * on the transform expression.
   * <p>
   * A [[Reducer]] exists for a transform expression function if it is
   * 'reducible' on the other expression function.
   * <p>
   * This answers one direction only, so it does not decide a pair: use [[pairReducers]].
   *
   * @return reducer function or None if not reducible on the other transform expression
   */
  private[catalyst] def reducers(other: TransformExpression): Option[Reducer[_, _]] =
    reducerAnswer(other).reducer

  /** What the connector answers when asked for a reducer from this transform onto `other`. */
  private def reducerAnswer(other: TransformExpression): TransformExpression.ReducerAnswer = {
    import TransformExpression._
    (function, other.function) match {
      case (thisFunction: ReducibleFunction[_, _], otherFunction: ReducibleFunction[_, _]) =>
        try {
          Option((numBucketsOpt, other.numBucketsOpt) match {
            case (Some(numBuckets), Some(otherNumBuckets)) =>
              thisFunction.reducer(numBuckets, otherFunction, otherNumBuckets)
            case _ => thisFunction.reducer(otherFunction)
          }).fold[ReducerAnswer](NotReducible)(Reducible(_))
        } catch {
          // Both `reducer` overloads throw this by default, meaning no reducer is implemented.
          case _: UnsupportedOperationException =>
            logNoReducer(thisFunction, otherFunction)
            Unimplemented
        }
      case _ => NotReducible
    }
  }

  override def dataType: DataType = function.resultType()

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(children = newChildren)

  private lazy val resolvedFunction: Option[Expression] = this match {
    case TransformExpression(scalarFunc: ScalarFunction[_], arguments, Some(numBuckets)) =>
      Some(V2ExpressionUtils.resolveScalarFunction(scalarFunc,
        Seq(Literal(numBuckets)) ++ arguments))
    case TransformExpression(scalarFunc: ScalarFunction[_], arguments, None) =>
      Some(V2ExpressionUtils.resolveScalarFunction(scalarFunc, arguments))
    case _ => None
  }

  override def eval(input: InternalRow): Any = {
    resolvedFunction match {
      case Some(fn) => fn.eval(input)
      case None => throw QueryExecutionErrors.cannotEvaluateExpressionError(this)
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw QueryExecutionErrors.cannotGenerateCodeForExpressionError(this)
}

object TransformExpression extends Logging {
  private val loggedNoReducer: java.util.Set[String] = ConcurrentHashMap.newKeySet[String]()

  /** Logs that no reducer pairs two functions, once per pair of function classes. */
  private def logNoReducer(
      thisFunction: ReducibleFunction[_, _],
      otherFunction: ReducibleFunction[_, _]): Unit = {
    if (log.isDebugEnabled) {
      val key = s"noreducer:${thisFunction.getClass.getName}:${otherFunction.getClass.getName}"
      if (loggedNoReducer.add(key)) {
        logDebug(s"No reducer between ${thisFunction.getClass.getName} and " +
          s"${otherFunction.getClass.getName}")
      }
    }
  }

  private val loggedOneDirection: java.util.Set[String] =
    ConcurrentHashMap.newKeySet[String]()

  /**
   * Logs that `reducing` has a reducer onto `other` that Spark does not use, because `other`
   * implements no reducer back, once per pair of transforms as the line names them, by name, bucket
   * count and class (`transformText`). So one class bound under several names, or with several
   * bucket counts, is logged per pair. The key holds no canonical name: `canonicalName()` defaults
   * to a fresh random name per call, which would make every query's transforms a new key. See
   * `pairReducers`.
   */
  private def logOneDirection(reducing: TransformExpression, other: TransformExpression): Unit = {
    if (log.isInfoEnabled) {
      val key = s"onedirection:${transformText(reducing)}:${transformText(other)}"
      if (loggedOneDirection.add(key)) {
        logInfo(log"A storage-partitioned join does not use the reducer of the partition " +
          log"transform ${MDC(LEFT_EXPR, transformText(reducing))} onto the partition transform " +
          log"${MDC(RIGHT_EXPR, transformText(other))}: the second implements no reducer back, " +
          log"so Spark cannot tell whether the reducer is one-sided. If the second function has " +
          log"a reducer onto the first for this pair, as when both reduce onto a common key " +
          log"space, returning it restores the reduce. If it has none, returning null instead of " +
          log"leaving it unimplemented says that the first one's reducer is one-sided.")
      }
    }
  }

  /**
   * `t` for a log line by its function's name, bucket count and class, e.g.
   * `bucket(12) (com.example.BucketFunction)`. It uses `name()` since a default `canonicalName()`
   * is a random name.
   */
  private def transformText(t: TransformExpression): String = {
    val functionClass = t.function.getClass.getName
    t.function.name() + t.numBucketsOpt.fold("")(n => s"($n)") + s" ($functionClass)"
  }

  /** What a connector answers when asked for a reducer in one direction, see `pairReducers`. */
  private sealed trait ReducerAnswer {
    def reducer: Option[Reducer[_, _]] = this match {
      case Reducible(r) => Some(r)
      case _ => None
    }
  }
  /** The connector returned a reducer. */
  private case class Reducible(r: Reducer[_, _]) extends ReducerAnswer
  /**
   * No reducer in this direction: the connector returned `null`, or one of the two functions is
   * not a [[ReducibleFunction]], so no connector was asked.
   */
  private case object NotReducible extends ReducerAnswer
  /** The connector threw `UnsupportedOperationException`: it implements no reducer here. */
  private case object Unimplemented extends ReducerAnswer
}
