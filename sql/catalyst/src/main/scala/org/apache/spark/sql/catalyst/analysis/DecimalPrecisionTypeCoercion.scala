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

import java.math.RoundingMode

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{Abs, Alias, And, ArrayContains, ArrayFilter, ArrayTransform, AtLeastNNonNulls, BinaryComparison, BinaryOperator, Cast, DecimalLiteral, EqualNullSafe, EqualTo, ExactDecimalComparison, Expression, GreaterThan, GreaterThanOrEqual, If, In, InSubquery, IsNull, LambdaFunction, LessThan, LessThanOrEqual, ListQuery, Literal, MapKeys, NamedLambdaVariable, Or, PredicateHelper, RoundCeil, RoundFloor, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.Literal.{FalseLiteral, TrueLiteral}
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BooleanType, DataType, Decimal, DecimalExpression, DecimalType, DoubleType, FloatType, IntegralType, IntegralTypeExpression, MapType, NullType}

/**
 * Type coercion helper that matches against [[BinaryComparison]] and [[BinaryOperator]]
 * expression in order to type coerce children to common precision.
 */
object DecimalPrecisionTypeCoercion extends SQLConfHelper with PredicateHelper {
  import scala.math.max

  private val identity: Expression => Expression = expression => expression

  /**
   * Strength reduction for comparing integral expressions with decimal literals.
   * 1. int_col > decimal_literal => int_col > floor(decimal_literal)
   * 2. int_col >= decimal_literal => int_col >= ceil(decimal_literal)
   * 3. int_col < decimal_literal => int_col < ceil(decimal_literal)
   * 4. int_col <= decimal_literal => int_col <= floor(decimal_literal)
   * 5. decimal_literal > int_col => ceil(decimal_literal) > int_col
   * 6. decimal_literal >= int_col => floor(decimal_literal) >= int_col
   * 7. decimal_literal < int_col => floor(decimal_literal) < int_col
   * 8. decimal_literal <= int_col => ceil(decimal_literal) <= int_col
   *
   * Note that technically this is an "optimization" and should go into the optimizer. However,
   * by the time the optimizer runs, these comparison expressions would be pretty hard to pattern
   * match because there are multiple (at least 2) levels of casts involved.
   *
   * There are a lot more possible rules we can implement, but we don't do them
   * because we are not sure how common they are.
   */
  private val integralAndDecimalLiteral: PartialFunction[Expression, Expression] = {

    case GreaterThan(i @ IntegralTypeExpression(), DecimalLiteral(value)) =>
      if (DecimalLiteral.smallerThanSmallestLong(value)) {
        TrueLiteral
      } else if (DecimalLiteral.largerThanLargestLong(value)) {
        FalseLiteral
      } else {
        GreaterThan(i, Literal(value.floor.toLong))
      }

    case GreaterThanOrEqual(i @ IntegralTypeExpression(), DecimalLiteral(value)) =>
      if (DecimalLiteral.smallerThanSmallestLong(value)) {
        TrueLiteral
      } else if (DecimalLiteral.largerThanLargestLong(value)) {
        FalseLiteral
      } else {
        GreaterThanOrEqual(i, Literal(value.ceil.toLong))
      }

    case LessThan(i @ IntegralTypeExpression(), DecimalLiteral(value)) =>
      if (DecimalLiteral.smallerThanSmallestLong(value)) {
        FalseLiteral
      } else if (DecimalLiteral.largerThanLargestLong(value)) {
        TrueLiteral
      } else {
        LessThan(i, Literal(value.ceil.toLong))
      }

    case LessThanOrEqual(i @ IntegralTypeExpression(), DecimalLiteral(value)) =>
      if (DecimalLiteral.smallerThanSmallestLong(value)) {
        FalseLiteral
      } else if (DecimalLiteral.largerThanLargestLong(value)) {
        TrueLiteral
      } else {
        LessThanOrEqual(i, Literal(value.floor.toLong))
      }

    case GreaterThan(DecimalLiteral(value), i @ IntegralTypeExpression()) =>
      if (DecimalLiteral.smallerThanSmallestLong(value)) {
        FalseLiteral
      } else if (DecimalLiteral.largerThanLargestLong(value)) {
        TrueLiteral
      } else {
        GreaterThan(Literal(value.ceil.toLong), i)
      }

    case GreaterThanOrEqual(DecimalLiteral(value), i @ IntegralTypeExpression()) =>
      if (DecimalLiteral.smallerThanSmallestLong(value)) {
        FalseLiteral
      } else if (DecimalLiteral.largerThanLargestLong(value)) {
        TrueLiteral
      } else {
        GreaterThanOrEqual(Literal(value.floor.toLong), i)
      }

    case LessThan(DecimalLiteral(value), i @ IntegralTypeExpression()) =>
      if (DecimalLiteral.smallerThanSmallestLong(value)) {
        TrueLiteral
      } else if (DecimalLiteral.largerThanLargestLong(value)) {
        FalseLiteral
      } else {
        LessThan(Literal(value.floor.toLong), i)
      }

    case LessThanOrEqual(DecimalLiteral(value), i @ IntegralTypeExpression()) =>
      if (DecimalLiteral.smallerThanSmallestLong(value)) {
        TrueLiteral
      } else if (DecimalLiteral.largerThanLargestLong(value)) {
        FalseLiteral
      } else {
        LessThanOrEqual(Literal(value.ceil.toLong), i)
      }
  }

  def apply(expression: Expression): Expression = {
    val transform = if (conf.literalPickMinimumPrecision) {
      withLiteralMinimumPrecision
    } else {
      withoutLiteralMinimumPrecision
    }
    transform.applyOrElse(expression, identity)
  }

  private def isFloat(t: DataType): Boolean = t == FloatType || t == DoubleType

  /** Decimal precision promotion for  binary comparison. */
  private val decimalAndDecimal: PartialFunction[Expression, Expression] = {
    case b @ BinaryComparison(e1 @ DecimalExpression(p1, s1), e2 @ DecimalExpression(p2, s2))
        if p1 != p2 || s1 != s2 =>
      val resultType = widerDecimalType(p1, s1, p2, s2)
      if (roundsOperand(b.children.map(_.dataType), resultType) &&
          canCompareExactly(b.children, readsOperandsTwice = isEquality(b))) {
        exactDecimalComparison(b, exactComparison(b, resultType))
      } else {
        b.withNewChildren(b.children.map(castIfNeeded(_, resultType)))
      }
  }

  /**
   * The common type of decimals keeps their integral digits first, so when it would need more
   * than [[DecimalType.MAX_PRECISION]] digits it drops fraction digits of the operand with the
   * most of them: the common type of DECIMAL(38, 6) and DECIMAL(38, 3) is DECIMAL(38, 3). Casting
   * that operand to it rounds the operand, which suits the result type of UNION or COALESCE but
   * makes comparisons wrong, e.g. 1.0005 = 1.001. Only the operand with the most fraction digits
   * loses digits, and the others are exactly representable in the common type, so a comparison
   * rounds that operand with FLOOR or CEILING, whichever keeps the answer:
   *  - `a < b` and `a >= b` compare `floor(a, s)`, `a > b` and `a <= b` compare `ceil(a, s)`.
   *  - `a = b` becomes `floor(a, s) = b AND ceil(a, s) = b`, and likewise for `<=>`.
   * where `a` is the operand that the common type DECIMAL(p, s) rounds.
   */
  private def exactComparison(b: BinaryComparison, commonType: DecimalType): Expression = {
    val leftIsRounded = roundsOperand(Seq(b.left.dataType), commonType)
    val scale = Literal(commonType.scale)
    def compareRounded(round: (Expression, Expression) => Expression): Expression = {
      val children = if (leftIsRounded) {
        Seq(round(b.left, scale), b.right)
      } else {
        Seq(b.left, round(b.right, scale))
      }
      b.withNewChildren(children.map(castIfNeeded(_, commonType)))
    }
    def floor = compareRounded(RoundFloor)
    def ceil = compareRounded(RoundCeil)
    b match {
      case _: EqualTo | _: EqualNullSafe => And(floor, ceil)
      case _: LessThan | _: GreaterThanOrEqual => if (leftIsRounded) floor else ceil
      case _ => if (leftIsRounded) ceil else floor
    }
  }

  /**
   * Rewrites `v IN (e1, e2, ...)` to compare exactly if the common type DECIMAL(p, s) of the IN
   * would round an operand, keeping the NULL semantics of IN:
   *  - If it rounds only `v`: `IF(floor(v, s) <=> ceil(v, s), floor(v, s) IN (e1, e2, ...), x)`,
   *    where `x` is NULL if an item is NULL and false otherwise, as `v` then has more than `s`
   *    fraction digits and equals no item.
   *  - If it rounds only literal items: `v IN (...)` of the other items and of the literals with
   *    at most `s` fraction digits, which are the only ones that `v` can equal.
   *  - Otherwise: `v = e1 OR v = e2 OR ...`, with each equality compared exactly.
   * The first two keep the IN, which the optimizer can turn into a hash set lookup.
   */
  object ExactIn {
    def unapply(expression: Expression): Option[Expression] = expression match {
      case in: In =>
        exactCommonType(in.children).map { commonType =>
          val value = asDecimal(in.value, commonType)
          val list = in.list.map(asDecimal(_, commonType))
          val (roundedItems, otherItems) = list.partition { item =>
            roundsOperand(Seq(item.dataType), commonType)
          }
          val exact = if (roundedItems.isEmpty) {
            val scale = Literal(commonType.scale)
            val Seq(floor, ceil) =
              Seq(RoundFloor(value, scale), RoundCeil(value, scale)).map(Cast(_, commonType))
            val items = list.map(castIfNeeded(_, commonType))
            val noMatch = If(AtLeastNNonNulls(items.length, items), FalseLiteral,
              Literal(null, BooleanType))
            If(EqualNullSafe(floor, ceil), In(floor, items), noMatch)
          } else if (!roundsOperand(Seq(value.dataType), commonType) &&
              roundedItems.forall(_.isInstanceOf[Literal])) {
            val exactItems = roundedItems.flatMap {
              case Literal(d: Decimal, _) =>
                val exactValue = d.toJavaBigDecimal.setScale(commonType.scale, RoundingMode.FLOOR)
                if (exactValue.compareTo(d.toJavaBigDecimal) == 0) {
                  Some(Literal(Decimal(exactValue, commonType.precision, commonType.scale),
                    commonType))
                } else {
                  None
                }
              case _ => Some(Literal(null, commonType))
            }
            val items = otherItems.map(castIfNeeded(_, commonType)) ++ exactItems
            val castValue = castIfNeeded(value, commonType)
            if (items.isEmpty) {
              If(IsNull(castValue), Literal(null, BooleanType), FalseLiteral)
            } else {
              In(castValue, items)
            }
          } else {
            val equalities = list.map { item =>
              decimalAndDecimal.applyOrElse(EqualTo(value, item), identity) match {
                case ExactDecimalComparison(_, exact) => exact
                case coerced => coerced
              }
            }
            buildBalancedPredicate(equalities, Or)
          }
          exactDecimalComparison(in, exact)
        }
      case _ => None
    }
  }

  /**
   * Rewrites `v IN (SELECT c ...)` to `(floor(v, s), ceil(v, s)) IN (SELECT c, c ...)`, or to
   * `(v, v) IN (SELECT floor(c, s), ceil(c, s) ...)` when the common type DECIMAL(p, s) rounds `c`,
   * if that type would round an operand. The IN subquery keeps its NULL semantics.
   */
  object ExactInSubquery {
    def unapply(expression: Expression): Option[Expression] = expression match {
      case in @ InSubquery(Seq(value), query: ListQuery)
          if !in.resolved && query.plan.output.length == 1 =>
        val column = query.plan.output.head
        exactCommonType(Seq(value, column)).map { commonType =>
          val scale = Literal(commonType.scale)
          def bounds(e: Expression): Seq[Expression] = {
            val decimal = asDecimal(e, commonType)
            val rounded = if (roundsOperand(Seq(decimal.dataType), commonType)) {
              Seq(RoundFloor(decimal, scale), RoundCeil(decimal, scale))
            } else {
              Seq(decimal, decimal)
            }
            rounded.map(castIfNeeded(_, commonType))
          }
          val projectList = bounds(column).map(b => Alias(resolveTimeZones(b), column.name)())
          val newQuery = query.copy(plan = Project(projectList, query.plan), numCols = 2)
          exactDecimalComparison(in, InSubquery(bounds(value), newQuery))
        }
      case _ => None
    }
  }

  /**
   * `map_contains_key(map, key)` compared exactly if the common type of the map's key type and
   * the type of `key` would round one of them. Instead of casting both to the common type, the map
   * keys that can equal `key` are cast exactly to the type that `key` is compared in, and the
   * others are dropped: if the common type DECIMAL(p, s) rounds the map keys, the keys with more
   * than `s` fraction digits; if it rounds `key`, the keys whose integral digits do not fit in the
   * type of `key`.
   */
  def exactMapContainsKey(map: Expression, key: Expression): Option[Expression] = {
    map.dataType match {
      case MapType(keyType, _, _) if Seq(map, key).forall(_.deterministic) =>
        roundingCommonType(Seq(keyType, key.dataType)).map { commonType =>
          val keys = asDecimal(MapKeys(map), commonType)
          val keyDecimalType = keys.dataType.asInstanceOf[ArrayType].elementType
            .asInstanceOf[DecimalType]
          val value = asDecimal(key, commonType)
          val valueType = value.dataType.asInstanceOf[DecimalType]
          val element = NamedLambdaVariable("key", keyDecimalType, nullable = false)
          val (canEqual, targetType) = if (roundsOperand(Seq(keyDecimalType), commonType)) {
            val scale = Literal(commonType.scale)
            (EqualTo(RoundFloor(element, scale), RoundCeil(element, scale)), commonType)
          } else {
            // The keys that fit in the integral digits of `key` are those below 10^digits. A
            // key type with a negative scale holds only multiples of 10^-scale, and cannot hold
            // a smaller power of ten, which would round to zero. Below 10^-scale, only 0 fits
            // anyway, so the cutoff is the larger of the two powers, exact in the key type: the
            // keys have more integral digits than `key`.
            val digits = math.max(valueType.precision - valueType.scale, -keyDecimalType.scale)
            val bound = Decimal(BigDecimal(10).pow(digits), keyDecimalType.precision,
              keyDecimalType.scale)
            (LessThan(Abs(element), Literal(bound, keyDecimalType)), valueType)
          }
          val matching = ArrayFilter(keys, LambdaFunction(canEqual, Seq(element)))
          val castElement = NamedLambdaVariable("key", keyDecimalType, nullable = false)
          val cast = ArrayTransform(
            matching, LambdaFunction(Cast(castElement, targetType), Seq(castElement)))
          ArrayContains(cast, castIfNeeded(value, targetType))
        }
      case _ => None
    }
  }

  private def exactDecimalComparison(original: Expression, exact: Expression): Expression =
    ExactDecimalComparison(original, resolveTimeZones(exact))

  /**
   * Resolves the time zone of the casts that a rewrite adds below its top expression, which the
   * single-pass resolver does not visit.
   */
  private def resolveTimeZones(expression: Expression): Expression = expression.transform {
    case c: Cast if c.timeZoneId.isEmpty => c.withTimeZone(conf.sessionLocalTimeZone)
  }

  /** Whether casting operands of these types to `commonType` rounds one of them. */
  private def roundsOperand(types: Seq[DataType], commonType: DecimalType): Boolean =
    types.exists {
      case t: DecimalType => t.scale > commonType.scale
      case _ => false
    }

  /**
   * The common decimal type of decimal, integral and NULL types if casting to it rounds one of
   * them. The legacy common type, which keeps fraction digits first, never does.
   */
  private def roundingCommonType(types: Seq[DataType]): Option[DecimalType] = {
    val nonNullTypes = types.filter(_ != NullType)
    val decimalTypes = nonNullTypes.collect {
      case t: DecimalType => t
      case t: IntegralType => DecimalType.forType(t)
    }
    if (nonNullTypes.exists(_.isInstanceOf[DecimalType]) &&
        decimalTypes.length == nonNullTypes.length) {
      Some(decimalTypes.reduce(widerDecimalType(_, _)))
        .filter(roundsOperand(nonNullTypes, _))
    } else {
      None
    }
  }

  /**
   * The common type of `operands` if it would round one of them and the operands can be compared
   * exactly, which reads them more than once.
   */
  private def exactCommonType(operands: Seq[Expression]): Option[DecimalType] =
    roundingCommonType(operands.map(_.dataType))
      .filter(_ => canCompareExactly(operands, readsOperandsTwice = true))

  /**
   * Whether a comparison of `operands` can be rewritten to compare exactly. A nondeterministic
   * operand keeps the rounding cast (a known limitation): an equality would read it twice, and an
   * inequality keeps the cast too, so that all comparisons of such an operand behave alike. An
   * operand that holds a subquery keeps it when the rewrite reads the operand twice, so that the
   * subquery does not run twice. A `CommonExpressionRef`, as in BETWEEN and NULLIF, is
   * deterministic, and its `With` evaluates a nondeterministic definition once.
   */
  private def canCompareExactly(operands: Seq[Expression], readsOperandsTwice: Boolean): Boolean =
    operands.forall(_.deterministic) &&
      !(readsOperandsTwice && operands.exists(SubqueryExpression.hasSubquery))

  private def isEquality(b: BinaryComparison): Boolean = b match {
    case _: EqualTo | _: EqualNullSafe => true
    case _ => false
  }

  private def castIfNeeded(expression: Expression, dataType: DataType): Expression =
    if (expression.dataType == dataType) expression else Cast(expression, dataType)

  /** Casts an integral or NULL operand to a decimal, as the casts to the common type would. */
  private def asDecimal(expression: Expression, commonType: DecimalType): Expression =
    expression.dataType match {
      case t: IntegralType => Cast(expression, DecimalType.forType(t))
      case ArrayType(t: IntegralType, containsNull) =>
        Cast(expression, ArrayType(DecimalType.forType(t), containsNull))
      case NullType => Cast(expression, commonType)
      case _ => expression
    }

  /**
   * Type coercion for BinaryOperator in which one side is a non-decimal numeric, and the other
   * side is a decimal.
   */
  private def nondecimalAndDecimal(
      literalPickMinimumPrecision: Boolean): PartialFunction[Expression, Expression] = {
    // Promote integers inside a binary expression with fixed-precision decimals to decimals,
    // and fixed-precision decimals in an expression with floats / doubles to doubles
    case b @ BinaryOperator(left, right) if left.dataType != right.dataType =>
      (left, right) match {
        // Promote literal integers inside a binary expression with fixed-precision decimals to
        // decimals. The precision and scale are the ones strictly needed by the integer value.
        // Requiring more precision than necessary may lead to a useless loss of precision.
        // Consider the following example: multiplying a column which is DECIMAL(38, 18) by 2.
        // If we use the default precision and scale for the integer type, 2 is considered a
        // DECIMAL(10, 0). According to the rules, the result would be DECIMAL(38 + 10 + 1, 18),
        // which is out of range and therefore it will become DECIMAL(38, 7), leading to
        // potentially loosing 11 digits of the fractional part. Using only the precision needed
        // by the Literal, instead, the result would be DECIMAL(38 + 1 + 1, 18), which would
        // become DECIMAL(38, 16), safely having a much lower precision loss.
        case (l: Literal, r)
            if r.dataType.isInstanceOf[DecimalType] &&
            l.dataType.isInstanceOf[IntegralType] &&
            literalPickMinimumPrecision =>
          b.withNewChildren(Seq(Cast(l, DataTypeUtils.fromLiteral(l)), r))
        case (l, r: Literal)
            if l.dataType.isInstanceOf[DecimalType] &&
            r.dataType.isInstanceOf[IntegralType] &&
            literalPickMinimumPrecision =>
          b.withNewChildren(Seq(l, Cast(r, DataTypeUtils.fromLiteral(r))))
        // Promote integers inside a binary expression with fixed-precision decimals to decimals,
        // and fixed-precision decimals in an expression with floats / doubles to doubles
        case (l @ IntegralTypeExpression(), r @ DecimalExpression(_, _)) =>
          b.withNewChildren(Seq(Cast(l, DecimalType.forType(l.dataType)), r))
        case (l @ DecimalExpression(_, _), r @ IntegralTypeExpression()) =>
          b.withNewChildren(Seq(l, Cast(r, DecimalType.forType(r.dataType))))
        case (l, r @ DecimalExpression(_, _)) if isFloat(l.dataType) =>
          b.withNewChildren(Seq(l, Cast(r, DoubleType)))
        case (l @ DecimalExpression(_, _), r) if isFloat(r.dataType) =>
          b.withNewChildren(Seq(Cast(l, DoubleType), r))
        case _ => b
      }
  }

  private val withLiteralMinimumPrecision = decimalAndDecimal
    .orElse(integralAndDecimalLiteral)
    .orElse(nondecimalAndDecimal(literalPickMinimumPrecision = true))

  private val withoutLiteralMinimumPrecision = decimalAndDecimal
    .orElse(integralAndDecimalLiteral)
    .orElse(nondecimalAndDecimal(literalPickMinimumPrecision = false))

  // Returns the wider decimal type that's wider than both of them
  def widerDecimalType(d1: DecimalType, d2: DecimalType): DecimalType = {
    widerDecimalType(d1.precision, d1.scale, d2.precision, d2.scale)
  }
  // max(s1, s2) + max(p1-s1, p2-s2), max(s1, s2)
  def widerDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    val scale = max(s1, s2)
    val range = max(p1 - s1, p2 - s2)
    bounded(scale + range, scale)
  }

  def bounded(precision: Int, scale: Int): DecimalType = {
    if (conf.getConf(SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST)) {
      DecimalType.bounded(precision, scale)
    } else {
      DecimalType.boundedPreferIntegralDigits(precision, scale)
    }
  }
}
