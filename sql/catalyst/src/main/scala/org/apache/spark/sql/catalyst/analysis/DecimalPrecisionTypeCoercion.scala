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
import org.apache.spark.sql.catalyst.expressions.{Abs, Alias, And, ArrayContains, BinaryComparison, BinaryOperator, Cast, Coalesce, DecimalLiteral, EqualNullSafe, EqualTo, ExactDecimalBound, ExactDecimalComparison, Expression, GreaterThan, GreaterThanOrEqual, If, In, InSubquery, IsNull, LessThan, LessThanOrEqual, ListQuery, Literal, MapContainsKey, MapKeys, Or, PredicateHelper, RoundCeil, RoundFloor, Size, SubExprUtils, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.Literal.{FalseLiteral, TrueLiteral}
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ByteType, DataType, Decimal, DecimalExpression, DecimalType, DoubleType, FloatType, IntegerType, IntegralType, IntegralTypeExpression, LongType, MapType, NullType, ShortType}

/**
 * Type coercion helper that matches against [[BinaryComparison]] and [[BinaryOperator]]
 * expressions in order to type coerce children to common precision. When the common decimal type
 * of the operands would round one of them, it rewrites comparisons, IN lists, single-column IN
 * subqueries and map_contains_key to compare the original values exactly, apart from the cases
 * the rewrites below leave on the rounding comparison, such as nondeterministic operands.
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

  /** Decimal precision promotion for binary comparison and map_contains_key. */
  private val decimalAndDecimal: PartialFunction[Expression, Expression] = {
    case ExactMapContainsKey(exact) => exact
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
   * makes comparisons wrong, e.g. 1.0005 = 1.001. Only the operand `a` with the most fraction
   * digits loses digits, and the other operand `b` is exactly representable in the common type
   * DECIMAL(p, s), so a comparison bounds `a` with its FLOOR and CEILING:
   *  - `a < b` and `a >= b` compare `floor(a, s)`, `a > b` and `a <= b` compare `ceil(a, s)`.
   *  - `a = b` holds when `floor(a, s) >= b AND ceil(a, s) <= b`, as the floor is never above the
   *    ceiling, and `a <=> b` holds when those bounds hold or both operands are NULL.
   * The rounding cast comparison `CAST(a AS DECIMAL(p, s)) op b` is kept beside the bounds, with
   * `<` relaxed to `<=` and `>` to `>=`. Whenever the exact comparison holds, so does the cast one,
   * as `a` rounds to a neighboring value with `s` fraction digits, so the result does not change.
   * It keeps the plans of the rounding comparison: one equi-join key for an equality, the
   * constraints inferred across it, and the predicates pushed down to data source scans. A DELETE
   * on a table that deletes only by filter, or an overwrite by a condition, must translate every
   * conjunct for the source, so it fails when the rounded operand is not a constant, as the
   * bounds have no V2 form. An inequality puts its exact bound first, so that a broadcast range
   * join takes the bound as its range key.
   * These forms do not keep the cast comparison:
   *  - an equality with an outer reference compares both bounds with its own operator, such as
   *    `floor(a, s) = b AND ceil(a, s) = b`, so that a correlated subquery can pull it up over an
   *    aggregate;
   *  - an inequality whose operand holds a subquery compares only the bound, so that the subquery
   *    is read once;
   *  - an inequality whose rounded operand is a constant compares only the bound, which is then a
   *    comparison with a constant that data sources and constraint inference already take;
   *  - an equality of an IN list's OR chain, when `keepCastComparison` is false, as the cast IN
   *    beside the chain carries it.
   * The cast cannot overflow, as `a` has fewer integral digits than the common type.
   */
  private def exactComparison(
      b: BinaryComparison,
      commonType: DecimalType,
      keepCastComparison: Boolean = true): Expression = {
    val leftIsRounded = roundsOperand(Seq(b.left.dataType), commonType)
    val (rounded, other) = if (leftIsRounded) (b.left, b.right) else (b.right, b.left)
    val scale = Literal(commonType.scale)
    def bound(ceiling: Boolean): Expression =
      castIfNeeded(ExactDecimalBound(rounded, scale, ceiling), commonType)
    val castOther = castIfNeeded(other, commonType)
    def compareBound(ceiling: Boolean): Expression = b.withNewChildren(
      if (leftIsRounded) Seq(bound(ceiling), castOther) else Seq(castOther, bound(ceiling)))
    // The equality's bound checks compare both operands, so that they stay in a join condition:
    // a stream-stream join applies its condition to the rows it stored before a restart.
    def equalBounds: Expression =
      And(GreaterThanOrEqual(bound(ceiling = false), castOther),
        LessThanOrEqual(bound(ceiling = true), castOther))
    // A correlated subquery can pull up an equality of an outer reference, e.g. over an
    // aggregate, but not the inequalities of the bound checks, and is planned as a join of its
    // own, so such an equality compares both bounds by equality instead.
    val correlatedEquality = isEquality(b) && b.children.exists(SubExprUtils.containsOuter)
    val exact = b match {
      case _ if correlatedEquality =>
        And(compareBound(ceiling = false), compareBound(ceiling = true))
      // TODO: In a batch equi-join, the bound checks are its residual condition, so they round
      // the streamed operand again for every matched pair. Beside the cast equality they hold
      // exactly when `floor(a, s) <=> ceil(a, s)`, which a rule could compute once per row below
      // a join that is not a stream-stream join, as its stored rows need the two-sided checks.
      case _: EqualTo => equalBounds
      case _: EqualNullSafe =>
        Coalesce(Seq(equalBounds, And(IsNull(rounded), IsNull(other))))
      case _: LessThan | _: GreaterThanOrEqual => compareBound(ceiling = !leftIsRounded)
      case _ => compareBound(ceiling = leftIsRounded)
    }
    if (!keepCastComparison || correlatedEquality ||
        b.children.exists(SubqueryExpression.hasSubquery) ||
        (!isEquality(b) && rounded.foldable)) {
      exact
    } else {
      val Seq(castLeft, castRight) = b.children.map(castIfNeeded(_, commonType))
      b match {
        case _: EqualTo | _: EqualNullSafe =>
          And(b.withNewChildren(Seq(castLeft, castRight)), exact)
        case _: LessThan | _: LessThanOrEqual => And(exact, LessThanOrEqual(castLeft, castRight))
        case _ => And(exact, GreaterThanOrEqual(castLeft, castRight))
      }
    }
  }

  /**
   * Rewrites `v IN (e1, e2, ...)` to compare exactly if the common type DECIMAL(p, s) of the IN
   * would round an operand, keeping the NULL semantics of IN:
   *  - If it rounds only `v` and the items are foldable: `CAST(v AS DECIMAL(p, s)) IN (e1, e2,
   *    ...) AND (floor(v, s) <=> ceil(v, s) OR x)`, where `x` is NULL if an item is NULL and false
   *    otherwise. When the floor and the ceiling are equal, `v` is NULL or exact in the common
   *    type, so the cast IN is the exact answer; otherwise `v` has more than `s` fraction digits
   *    and equals no item. The items must be foldable because the optimizer folds `x` to false for
   *    NOT NULL items, leaving a check of `v` alone: in a stream-stream join whose condition holds
   *    an IN between its sides, that check would become a filter of one side, which the join
   *    does not apply to the rows it stored before a restart.
   *  - If it rounds only literal items: `v IN (...)` of the other items and of the literals with
   *    at most `s` fraction digits, which are the only ones that `v` can equal. The IN is ORed
   *    with a no-match term for each literal it drops, which keeps the NULL semantics if
   *    analysis later replaces that literal with a nullable column.
   *  - Otherwise: `v = e1 OR v = e2 OR ...` of exact equalities: an item whose common type with
   *    `v` rounds one of them is compared by its bound checks, without the cast equality, and any
   *    other item by an exact equality, cast to that common type where needed.
   * The first two keep the IN, which the optimizer can turn into a hash set lookup. The last is
   * ANDed with the rounding `CAST(v AS DECIMAL(p, s)) IN (...)` too, which holds whenever `v`
   * equals an item and is NULL or true when the exact IN is NULL, so the result does not change.
   * The cast IN keeps the predicate that data source scans can evaluate.
   */
  object ExactIn {
    def unapply(expression: Expression): Option[Expression] = expression match {
      case in: In if mixesDecimalTypes(in.children) =>
        exactCommonType(in.children).map { commonType =>
          val value = asDecimal(in.value, commonType)
          val list = in.list.map(asDecimal(_, commonType))
          val roundedItems = list.filter(item => roundsOperand(Seq(item.dataType), commonType))
          val exact = if (roundedItems.isEmpty && list.forall(_.foldable)) {
            val scale = Literal(commonType.scale)
            val floor = ExactDecimalBound(value, scale, ceiling = false)
            val ceil = ExactDecimalBound(value, scale, ceiling = true)
            val items = in.list.map(castIfNeeded(_, commonType))
            // Only a NULL item makes an IN that matches no item NULL. The common type holds each
            // item exactly, so an item is NULL exactly when its cast is.
            val noMatch = buildBalancedPredicate(in.list.map(noMatchUnlessNull), Or)
            And(In(Cast(value, commonType), items), Or(EqualNullSafe(floor, ceil), noMatch))
          } else if (roundedItems.nonEmpty && !roundsOperand(Seq(value.dataType), commonType) &&
              roundedItems.forall(_.isInstanceOf[Literal])) {
            // The cast of a literal with at most `s` fraction digits is exact.
            val (keptItems, droppedItems) = in.list.partition {
              case Literal(d: Decimal, t: DecimalType) if t.scale > commonType.scale =>
                val exactValue = d.toJavaBigDecimal.setScale(commonType.scale, RoundingMode.FLOOR)
                exactValue.compareTo(d.toJavaBigDecimal) == 0
              case _ => true
            }
            val items = keptItems.map(castIfNeeded(_, commonType))
            val castValue = castIfNeeded(in.value, commonType)
            // A dropped literal cannot equal `v`, but analysis can still replace it with a
            // nullable column, e.g. when grouping by it with ROLLUP.
            val lookup = if (items.isEmpty) noMatchUnlessNull(castValue) else In(castValue, items)
            buildBalancedPredicate(lookup +: droppedItems.map(noMatchUnlessNull), Or)
          } else {
            // TODO: The OR chain runs on every row that the rounding IN matches. An IN of the
            // items that need no exact equality, ORed with exact equalities for the other items,
            // would compare fewer.
            // An item whose pair type rounds an operand is compared by its bound checks alone, as
            // the cast IN in front carries the cast equality, which in a one-item list would be
            // another equi-join key; any other item compares by an exact equality, cast to its
            // pair type where needed.
            val equalities = list.map { item =>
              val equality = EqualTo(value, item)
              (value.dataType, item.dataType) match {
                case (DecimalType.Fixed(p1, s1), DecimalType.Fixed(p2, s2)) =>
                  val pairType = widerDecimalType(p1, s1, p2, s2)
                  if (roundsOperand(equality.children.map(_.dataType), pairType)) {
                    exactComparison(equality, pairType, keepCastComparison = false)
                  } else {
                    equality.withNewChildren(equality.children.map(castIfNeeded(_, pairType)))
                  }
                case _ => equality
              }
            }
            And(In(castIfNeeded(in.value, commonType), in.list.map(castIfNeeded(_, commonType))),
              buildBalancedPredicate(equalities, Or))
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
      // TODO: A multi-column IN subquery still compares rounded values. The two columns of the
      // single-column rewrite also make NOT IN lose the null-aware anti join; one key per side,
      // e.g. a struct of the floor and the ceiling, would keep it.
      case in @ InSubquery(Seq(value), query: ListQuery)
          if !in.resolved && query.plan.output.length == 1 =>
        val column = query.plan.output.head
        exactCommonType(Seq(value, column)).map { commonType =>
          val scale = Literal(commonType.scale)
          // Only a decimal can be rounded, and the cast of any other operand is exact.
          def bounds(e: Expression): Seq[Expression] =
            if (roundsOperand(Seq(e.dataType), commonType)) {
              Seq(ExactDecimalBound(e, scale, ceiling = false),
                ExactDecimalBound(e, scale, ceiling = true)).map(castIfNeeded(_, commonType))
            } else {
              Seq.fill(2)(castIfNeeded(e, commonType))
            }
          val projectList = bounds(column).map(b => Alias(resolveTimeZones(b), column.name)())
          val newQuery = query.copy(plan = Project(projectList, query.plan), numCols = 2)
          exactDecimalComparison(in, InSubquery(bounds(value), newQuery))
        }
      case _ => None
    }
  }

  /**
   * Rewrites `map_contains_key(map, key)` to compare exactly if the common type of the map's key
   * type and the type of `key` would round one of them, and `map` and `key` are deterministic and
   * hold no subquery.
   * Instead of casting the map's keys to the common type, `key` is cast to the map's key type, but
   * only when that cast is exact; otherwise `key` equals no map key:
   * `IF(key IS NULL OR fits, array_contains(map_keys(map), CAST(key AS keyType)), noMatch)`, where
   * `noMatch` is NULL for a NULL map and false otherwise. The decision is made here, once, so that
   * every copy of the analyzed expression keeps the lookup that analysis chose.
   */
  object ExactMapContainsKey {
    def unapply(expression: Expression): Option[Expression] = expression match {
      // TODO: A nondeterministic map or key, or one that holds a subquery, still compares
      // rounded values, as the lookup reads them more than once.
      case m @ MapContainsKey(map, key) =>
        map.dataType match {
          case MapType(keyType, _, _) =>
            roundingCommonType(Seq(keyType, key.dataType))
              .filter(_ => canCompareExactly(Seq(map, key), readsOperandsTwice = true))
              .map { commonType =>
                exactDecimalComparison(m, exactMapContainsKey(map, key, keyType, commonType))
              }
          case _ => None
        }
      case _ => None
    }
  }

  private def exactMapContainsKey(
      map: Expression,
      key: Expression,
      keyType: DataType,
      commonType: DecimalType): Expression = {
    val keyDecimalType = keyType match {
      case t: IntegralType => DecimalType.forType(t)
      case t: DecimalType => t
    }
    val value = asDecimal(key, commonType)
    val valueType = value.dataType.asInstanceOf[DecimalType]
    def literal(v: BigDecimal): Literal =
      Literal(Decimal(v, valueType.precision, valueType.scale), valueType)
    val fits = if (roundsOperand(Seq(keyDecimalType), commonType)) {
      // The map keys have more fraction digits than `key`, so `key` fits in the key type if its
      // integral digits do, i.e. if |key| < 10^digits. A `key` type with a negative scale holds
      // only multiples of 10^-scale, so if that power of ten is the larger, only 0 fits.
      val digits = keyDecimalType.precision - keyDecimalType.scale
      if (digits >= -valueType.scale) {
        LessThan(Abs(value), literal(BigDecimal(10).pow(digits)))
      } else {
        EqualTo(value, literal(BigDecimal(0)))
      }
    } else {
      // `key` has more fraction digits than the map keys, so it fits in the key type if it has
      // at most as many fraction digits, and, for an integral key type, lies in its range: a
      // DECIMAL(38, 19) value can exceed the range of BIGINT.
      val scale = Literal(keyDecimalType.scale)
      val exact = EqualTo(RoundFloor(value, scale), RoundCeil(value, scale))
      val range = keyType match {
        case ByteType => Some((BigDecimal(Byte.MinValue), BigDecimal(Byte.MaxValue)))
        case ShortType => Some((BigDecimal(Short.MinValue), BigDecimal(Short.MaxValue)))
        case IntegerType => Some((BigDecimal(Int.MinValue), BigDecimal(Int.MaxValue)))
        case LongType => Some((BigDecimal(Long.MinValue), BigDecimal(Long.MaxValue)))
        case _ => None
      }
      val maxIntegralValue = BigDecimal(10).pow(valueType.precision - valueType.scale) - 1
      range.filter { case (_, max) => maxIntegralValue > max }.map { case (min, max) =>
        val inRange =
          And(GreaterThanOrEqual(value, literal(min)), LessThanOrEqual(value, literal(max)))
        And(exact, inRange)
      }.getOrElse(exact)
    }
    val lookup = ArrayContains(MapKeys(map), castIfNeeded(value, keyType))
    // NULL for a NULL map and false otherwise.
    val noMatch = LessThan(Size(map, legacySizeOfNull = false), Literal(0))
    If(Or(IsNull(value), fits), lookup, noMatch)
  }

  /**
   * False for a non-NULL `expression` and NULL for a NULL one, and as nullable as `expression`.
   * The rewrites build their no-match results with it instead of from the nullability of their
   * operands during coercion, as later analysis, such as ROLLUP or an outer join of a Dataset,
   * can still make an operand nullable. The optimizer folds it to false for a non-NULL constant
   * or NOT NULL `expression`, and to NULL for a NULL constant.
   */
  private def noMatchUnlessNull(expression: Expression): Expression =
    LessThan(expression, expression)

  /** Whether these expressions hold a decimal and do not all have the same type. */
  private def mixesDecimalTypes(expressions: Seq[Expression]): Boolean = {
    val firstType = expressions.head.dataType
    expressions.exists(_.dataType != firstType) &&
      expressions.exists(_.dataType.isInstanceOf[DecimalType])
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

  /**
   * Whether casting operands of these types to `commonType` rounds one of them.
   * TODO: Only top-level decimal and integral types are checked, so decimals nested in structs,
   * arrays or maps still compare rounded values.
   */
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

  /**
   * Casts an integral or NULL operand to a decimal, as the casts to the common type would, for the
   * rewrites that compare it with [[exactComparison]] or a cast to its pair type, round it, or
   * check its range.
   */
  private def asDecimal(expression: Expression, commonType: DecimalType): Expression =
    expression.dataType match {
      case t: IntegralType => Cast(expression, DecimalType.forType(t))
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
