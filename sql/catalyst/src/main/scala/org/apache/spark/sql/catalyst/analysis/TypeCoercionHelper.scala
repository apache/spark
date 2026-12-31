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

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.analysis.TypeCoercion.PromoteStrings.conf
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  ArrayJoin,
  BinaryComparison,
  BinaryOperator,
  CaseWhen,
  Cast,
  Coalesce,
  Concat,
  CreateArray,
  CreateMap,
  DateAdd,
  DateSub,
  Elt,
  EvalMode,
  ExpectsInputTypes,
  Expression,
  FrameLessOffsetWindowFunction,
  GetMapValue,
  Greatest,
  If,
  ImplicitCastInputTypes,
  In,
  InSubquery,
  JsonTuple,
  Least,
  ListQuery,
  Literal,
  MapConcat,
  MapZipWith,
  NaNvl,
  RandStr,
  RangeFrame,
  ScalaUDF,
  Sequence,
  SpecialFrameBoundary,
  SpecifiedWindowFrame,
  SubtractTimestamps,
  TimeBucket,
  TimestampAddInterval,
  WindowSpecDefinition
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Average, Sum}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.{
  AbstractArrayType,
  AbstractStringType,
  StringTypeWithCollation
}
import org.apache.spark.sql.types.{
  AbstractDataType,
  AnyDataType,
  AnyTimestampNanoType,
  AnyTimestampNanoTypeExpression,
  AnyTimestampTypeExpression,
  ArrayType,
  BinaryType,
  BooleanType,
  DataType,
  DatetimeType,
  DateType,
  DateTypeExpression,
  DecimalType,
  DoubleType,
  FloatType,
  FractionalType,
  IntegerType,
  IntegralType,
  MapType,
  NullType,
  SqlObjectType,
  StringHelper,
  StringType,
  StringTypeExpression,
  StructField,
  StructType,
  TimestampFamily,
  TimestampLTZNanosType,
  TimestampNTZNanosType,
  TimestampNTZType,
  TimestampType,
  TimestampTypeExpression,
  TimeType,
  TypeCollection,
  UpCastRule
}

abstract class TypeCoercionHelper {

  /**
   * A collection of [[Rule]] that can be used to coerce differing types that participate in
   * operations into compatible ones.
   */
  def typeCoercionRules: List[Rule[LogicalPlan]]

  /**
   * Find the tightest common type of two types that might be used in a binary expression.
   * This handles all numeric types except fixed-precision decimals interacting with each other or
   * with primitive types, because in that case the precision and scale of the result depends on
   * the operation. Those rules are implemented in [[DecimalPrecision]].
   */
  val findTightestCommonType: (DataType, DataType) => Option[DataType]

  /**
   * Looking for a widened data type of two given data types with some acceptable loss of precision.
   * E.g. there is no common type for double and decimal because double's range
   * is larger than decimal, and yet decimal is more precise than double, but in
   * union we would cast the decimal into double.
   */
  def findWiderTypeForTwo(t1: DataType, t2: DataType): Option[DataType]

  /**
   * Looking for a widened data type of a given sequence of data types with some acceptable loss
   * of precision.
   * E.g. there is no common type for double and decimal because double's range
   * is larger than decimal, and yet decimal is more precise than double, but in
   * union we would cast the decimal into double.
   */
  def findWiderCommonType(types: Seq[DataType]): Option[DataType]

  /**
   * Given an expected data type, try to cast the expression and return the cast expression.
   *
   * If the expression already fits the input type, we simply return the expression itself.
   * If the expression has an incompatible type that cannot be implicitly cast, return None.
   */
  def implicitCast(e: Expression, expectedType: AbstractDataType): Option[Expression]

  /**
   * Where a plain string is expected, promote CHAR(n)/VARCHAR(n) to unbounded STRING the same way
   * SHORT promotes to INT, and return the promoted type.
   *
   * CharType and VarcharType extend StringType, so an expectation such as
   * `StringTypeWithCollation` accepts them as-is and the implicit cast rules leave the length
   * constraint in place. Expressions that then require all their string inputs to share a single
   * type (`overlay`, `string_agg`, ...) cannot unify CHAR(n) with STRING, and RuntimeReplaceable
   * ones (`right`) build literals from the constrained type that no longer match their other
   * branches.
   *
   * The expectation must actually mention a string type (or an array of strings). Promoting at an
   * `AnyDataType` site would strip the length from pass-through expressions such as `max`, `lag`,
   * and `element_at`, which are required to preserve CHAR/VARCHAR.
   */
  protected def charVarcharToPlainString(
      inType: DataType,
      expectedType: AbstractDataType): Option[DataType] = {
    if (!conf.charVarcharStandardSemantics) {
      return None
    }
    inType match {
      case st: StringType if !StringHelper.isPlainString(st) =>
        val plain = StringHelper.plainStringType(st)
        if (expectsStringType(expectedType) && expectedType.acceptsType(plain)) {
          Some(plain)
        } else {
          None
        }
      case ArrayType(et, containsNull) =>
        arrayElementExpectation(expectedType).flatMap { elemExpected =>
          charVarcharToPlainString(et, elemExpected).map(ArrayType(_, containsNull))
        }
      case _ => None
    }
  }

  private def expectsStringType(expectedType: AbstractDataType): Boolean = expectedType match {
    case _: StringType => true
    case _: AbstractStringType => true
    case TypeCollection(types) => types.exists(expectsStringType)
    case _ => false
  }

  private def arrayElementExpectation(expectedType: AbstractDataType): Option[AbstractDataType] =
    expectedType match {
      case AbstractArrayType(elem) => Some(elem)
      case ArrayType(elem, _) => Some(elem)
      case TypeCollection(types) => types.view.flatMap(arrayElementExpectation).headOption
      case _ => None
    }

  /**
   * Concat/Elt stringify non-binary inputs. CHAR/VARCHAR go through
   * [[charVarcharToPlainString]] so a collated constrained type promotes to unbounded STRING
   * with the same collation. Non-strings still target the default UTF8_BINARY StringType.
   */
  protected def implicitCastToString(e: Expression): Expression = {
    charVarcharToPlainString(e.dataType, StringTypeWithCollation(supportsTrimCollation = true))
      .map(dt => if (dt == e.dataType) e else Cast(e, dt))
      .getOrElse(implicitCast(e, StringType).getOrElse(e))
  }

  /**
   * Whether an implicit cast of `from` to `to` narrows a nanosecond-precision timestamp, also
   * inside an array, map or struct: a lower-precision timestamp drops sub-microsecond digits and
   * TIME drops the date part.
   */
  protected def isNanosNarrowing(from: DataType, to: DataType): Boolean =
    existsNanosPair(from, to) { (nanos, t) =>
      t.isInstanceOf[TimeType] || TimestampFamily.fractionalPrecision(nanos).exists(fp =>
        TimestampFamily.fractionalPrecision(t).exists(_ < fp))
    }

  /**
   * Picks the implicit cast target for a [[TypeCollection]] from the castable member types, in
   * member order. A nanosecond-precision timestamp, also nested, skips DATE, which drops the time
   * of day.
   */
  protected def pickTypeCollectionCast(
      inType: DataType,
      castable: Seq[DataType]): Option[DataType] = {
    castable.find(dt => !existsNanosPair(inType, dt)((_, t) => t == DateType))
  }

  /** Whether `p` holds for some nanos timestamp in `from` and its counterpart in `to`. */
  private def existsNanosPair(from: DataType, to: DataType)(
      p: (DataType, DataType) => Boolean): Boolean = (from, to) match {
    case (_: AnyTimestampNanoType, _) => p(from, to)
    case (ArrayType(f, _), ArrayType(t, _)) => existsNanosPair(f, t)(p)
    case (MapType(fk, fv, _), MapType(tk, tv, _)) =>
      existsNanosPair(fk, tk)(p) || existsNanosPair(fv, tv)(p)
    case (StructType(ff), StructType(tf)) =>
      ff.zip(tf).exists { case (f, t) => existsNanosPair(f.dataType, t.dataType)(p) }
    case _ => false
  }

  /**
   * Whether casting `from` as `to` is valid.
   */
  def canCast(from: DataType, to: DataType): Boolean

  protected def findTypeForComplex(
      t1: DataType,
      t2: DataType,
      findTypeFunc: (DataType, DataType) => Option[DataType]): Option[DataType] = (t1, t2) match {
    case (ArrayType(et1, containsNull1), ArrayType(et2, containsNull2)) =>
      findTypeFunc(et1, et2).map { et =>
        ArrayType(
          et,
          containsNull1 || containsNull2 ||
          Cast.forceNullable(et1, et) || Cast.forceNullable(et2, et)
        )
      }
    case (MapType(kt1, vt1, valueContainsNull1), MapType(kt2, vt2, valueContainsNull2)) =>
      findTypeFunc(kt1, kt2)
        .filter { kt =>
          !Cast.forceNullable(kt1, kt) && !Cast.forceNullable(kt2, kt)
        }
        .flatMap { kt =>
          findTypeFunc(vt1, vt2).map { vt =>
            MapType(
              kt,
              vt,
              valueContainsNull1 || valueContainsNull2 ||
              Cast.forceNullable(vt1, vt) || Cast.forceNullable(vt2, vt)
            )
          }
        }
    case (StructType(fields1), StructType(fields2)) if fields1.length == fields2.length =>
      val resolver = SQLConf.get.resolver
      fields1.zip(fields2).foldLeft(Option(new StructType())) {
        case (Some(struct), (field1, field2)) if resolver(field1.name, field2.name) =>
          findTypeFunc(field1.dataType, field2.dataType).map { dt =>
            struct.add(
              field1.name,
              dt,
              field1.nullable || field2.nullable ||
              Cast.forceNullable(field1.dataType, dt) || Cast.forceNullable(field2.dataType, dt)
            )
          }
        case _ => None
      }
    // Like for a STRUCT, the result has no field metadata. Names that only match by ignoring the
    // case can belong to attributes at other positions.
    case (SqlObjectType(fields1), SqlObjectType(fields2))
        if Cast.haveSameNamesInOrder(fields1, fields2, SQLConf.get.caseSensitiveAnalysis) =>
      findTypeForComplex(StructType(fields1), StructType(fields2), findTypeFunc).collect {
        case StructType(fields) => SqlObjectType(fields)
      }
    case _ => None
  }

  /**
   * Finds a wider type when one or both types are decimals. If the wider decimal type exceeds
   * system limitation, this rule will truncate the decimal type. If a decimal and other fractional
   * types are compared, returns a double type.
   */
  protected def findWiderTypeForDecimal(dt1: DataType, dt2: DataType): Option[DataType] = {
    (dt1, dt2) match {
      case (t1: DecimalType, t2: DecimalType) =>
        Some(DecimalPrecisionTypeCoercion.widerDecimalType(t1, t2))
      case (t: IntegralType, d: DecimalType) =>
        Some(DecimalPrecisionTypeCoercion.widerDecimalType(DecimalType.forType(t), d))
      case (d: DecimalType, t: IntegralType) =>
        Some(DecimalPrecisionTypeCoercion.widerDecimalType(DecimalType.forType(t), d))
      case (_: FractionalType, _: DecimalType) | (_: DecimalType, _: FractionalType) =>
        Some(DoubleType)
      case _ => None
    }
  }

  /**
   * Similar to [[findWiderTypeForTwo]] that can handle decimal types, but can't promote to
   * string. If the wider decimal type exceeds system limitation, this rule will truncate
   * the decimal type before return it.
   */
  private[catalyst] def findWiderTypeWithoutStringPromotionForTwo(
      t1: DataType,
      t2: DataType): Option[DataType] = {
    findTightestCommonType(t1, t2)
      .orElse(findWiderTypeForDecimal(t1, t2))
      .orElse(findTypeForComplex(t1, t2, findWiderTypeWithoutStringPromotionForTwo))
  }

  def findWiderTypeWithoutStringPromotion(types: Seq[DataType]): Option[DataType] = {
    types.foldLeft[Option[DataType]](Some(NullType))(
      (r, c) =>
        r match {
          case Some(d) => findWiderTypeWithoutStringPromotionForTwo(d, c)
          case None => None
        }
    )
  }

  /**
   * Check whether the given types are equal ignoring nullable, containsNull and valueContainsNull.
   */
  def haveSameType(types: Seq[DataType]): Boolean = {
    if (types.size <= 1) {
      true
    } else {
      val head = types.head
      types.tail.forall(e => DataTypeUtils.sameTypeAsNullable(e, head))
    }
  }

  protected def castIfNotSameType(expr: Expression, dt: DataType): Expression = {
    if (!DataTypeUtils.sameTypeAsNullable(expr.dataType, dt)) {
      Cast.toCommonType(expr, dt)
    } else {
      expr
    }
  }

  /**
   * The type to which `lag` and `lead` cast a default of type `default`. It is the type of the
   * input, but nested values are also nullable if they are nullable in the default. The names of
   * OBJECT attributes and STRUCT fields must match in order, and their types as in a store
   * assignment. As for other types, a nanosecond-precision timestamp must not lose precision or
   * its time of day.
   */
  private def findTypeOfDefault(input: DataType, default: DataType): Option[DataType] =
    (input, default) match {
      case _ if input == default => Some(input)
      case (_: ArrayType, _: ArrayType) | (_: MapType, _: MapType) |
          (_: StructType, _: StructType) | (_: SqlObjectType, _: SqlObjectType) =>
        findTypeForComplex(input, default, findTypeOfDefault)
      case _ =>
        Option.when(
          Cast.canANSIStoreAssign(default, input) && canCast(default, input) &&
            !isNanosNarrowing(default, input) &&
            pickTypeCollectionCast(default, Seq(input)).isDefined)(input)
    }

  private[analysis] def hasObject(dataType: DataType): Boolean =
    dataType.existsRecursively(_.isInstanceOf[SqlObjectType])

  // Fractional-seconds precision of the microsecond timestamp family. DATE has no time component
  // and is treated as this precision when widening (so DATE <-> micro widens to a micro type and
  // DATE <-> nanos to a nanos type). The nanos types carry their own precision in [7, 9].
  private final val MicrosPrecision = 6

  protected def findWiderDateTimeType(d1: DatetimeType, d2: DatetimeType): Option[DatetimeType] =
    (d1, d2) match {
      // Two TIME operands of differing fractional-seconds precision widen to the larger precision
      // (ANSI SQL result type for a set of comparable datetime types). Widening from a smaller to a
      // larger precision is a lossless up-cast via truncateTimeToPrecision. Cross-family pairs
      // (TIME vs DATE / TIMESTAMP) remain incomparable and fall through to the None arms below.
      case (t1: TimeType, t2: TimeType) =>
        Some(TimeType(math.max(t1.precision, t2.precision)))
      case (_, _: TimeType) => None
      case (_: TimeType, _) => None

      // The remaining datetime types (DATE and the micro/nanos TIMESTAMP_LTZ / TIMESTAMP_NTZ
      // families) widen along two independent axes:
      //   - time-zone family: the result is LTZ if either input is LTZ-family, otherwise NTZ. This
      //     mirrors the microsecond precedent where TIMESTAMP + TIMESTAMP_NTZ widens to TIMESTAMP.
      //     DATE is family-neutral and adopts the family of the other side.
      //   - precision: the maximum of the two precisions, where the micro types and DATE count as 6
      //     and the nanos types contribute their own precision p in [7, 9].
      // The (family, precision) pair then maps back to a concrete type: precision 6 yields the
      // micro type, precision in [7, 9] yields the nanos type.
      //
      // Note: common-type resolution here is symmetric and widens to the maximum precision, while
      // Cast.canUpCast / Cast.canANSIStoreAssign are directional (they block lossy narrowing). Both
      // now agree on admissibility across the timestamp family -- including the cross-family
      // LTZ <-> NTZ pairs and DATE <-> nanos (SPARK-57303) -- mirroring the microsecond precedent
      // so that UNION / CASE / coalesce / IN / comparison resolve a common type the same way they
      // do for the micro families.
      case _ =>
        // Fractional-seconds precision of the timestamp family (micros: 6, nanos: 7-9). DATE has no
        // time component and is treated as the micro precision (getOrElse) so that DATE <-> micro
        // widens to the micro type and DATE <-> nanos to the nanos type.
        def isLtz(d: DatetimeType): Boolean = TimestampFamily.isLtz(d)
        def isNtz(d: DatetimeType): Boolean = TimestampFamily.isNtz(d)
        def precisionOf(d: DatetimeType): Int =
          TimestampFamily.fractionalPrecision(d).getOrElse(MicrosPrecision)
        // Beyond TimeType (handled above), the only datetime types are DATE and the micro/nanos
        // timestamp families. Guard so that a future DatetimeType subtype fails fast here instead
        // of being silently mis-widened (treated as a family-neutral precision-6 type and folded
        // into DATE) when it should be wired in explicitly.
        def isWidenable(d: DatetimeType): Boolean =
          isLtz(d) || isNtz(d) || d.isInstanceOf[DateType]
        if (!isWidenable(d1) || !isWidenable(d2)) {
          throw SparkException.internalError(
            s"Unexpected datetime types in findWiderDateTimeType: $d1, $d2")
        } else if (!isLtz(d1) && !isNtz(d1) && !isLtz(d2) && !isNtz(d2)) {
          // Both sides are DATE; callers short-circuit equal types, so this is just defensive.
          Some(DateType)
        } else {
          val p = math.max(precisionOf(d1), precisionOf(d2))
          if (isLtz(d1) || isLtz(d2)) {
            Some(if (p <= MicrosPrecision) TimestampType else TimestampLTZNanosType(p))
          } else {
            Some(if (p <= MicrosPrecision) TimestampNTZType else TimestampNTZNanosType(p))
          }
        }
    }

  /** Whether `dt` is on the LTZ/NTZ timestamp fractional-precision axis (a micro or nanos type). */
  private def isTimestampFamily(dt: DataType): Boolean =
    TimestampFamily.fractionalPrecision(dt).isDefined

  /**
   * Common operand type for [[SubtractTimestamps]] over two differing timestamp-family operands.
   * The operands are widened to the larger of the two fractional-second precisions (the micro types
   * count as 6, the nanos types carry their own precision `p` in [7, 9]) and unified in one
   * time-zone family:
   *   - a cross-family pair unifies in the no-time-zone (NTZ) family, mirroring the microsecond
   *     precedent where TIMESTAMP - TIMESTAMP_NTZ coerces both operands to TIMESTAMP_NTZ;
   *   - a same-family pair keeps that family, so a TIMESTAMP - TIMESTAMP_LTZ(p) style pair still
   *     subtracts in the session time zone (DST-aware) exactly as a pure LTZ pair does.
   * The subtraction reads only each operand's epochMicros and always reports the difference on the
   * microsecond grid (a DayTimeIntervalType in the default mode, a CalendarIntervalType when
   * spark.sql.legacy.interval.enabled is set), so widening the precision never changes the numeric
   * result -- it only keeps the two operands the same concrete type. For a pure-micro cross-family
   * pair this returns TimestampNTZType, identical to the pre-nanos behavior. A nanos operand only
   * survives analysis in the as-of join distance; [[NanosTimestampSubtractionCheck]] rejects it
   * anywhere else.
   */
  private def subtractTimestampsCommonType(dt1: DataType, dt2: DataType): DataType = {
    val p = math.max(
      TimestampFamily.fractionalPrecision(dt1).getOrElse(MicrosPrecision),
      TimestampFamily.fractionalPrecision(dt2).getOrElse(MicrosPrecision))
    if (TimestampFamily.isLtz(dt1) && TimestampFamily.isLtz(dt2)) {
      if (p <= MicrosPrecision) TimestampType else TimestampLTZNanosType(p)
    } else {
      if (p <= MicrosPrecision) TimestampNTZType else TimestampNTZNanosType(p)
    }
  }

  /**
   * Type coercion helper that matches agaist [[In]] and [[InSubquery]] expressions in order to
   * type coerce LHS and RHS to expected types.
   */
  object InTypeCoercion {
    def apply(expression: Expression): Expression = expression match {
      // Compare decimals exactly when their common type would round one of them.
      case DecimalPrecisionTypeCoercion.ExactInSubquery(exact) => exact
      case DecimalPrecisionTypeCoercion.ExactIn(exact) => exact

      // Handle type casting required between value expression and subquery output
      // in IN subquery.
      case i @ InSubquery(lhs, l: ListQuery) if !i.resolved && lhs.length == l.plan.output.length =>
        // LHS is the value expressions of IN subquery.
        // RHS is the subquery output.
        val rhs = l.plan.output

        val commonTypes = lhs.zip(rhs).flatMap {
          case (l, r) =>
            findWiderTypeForTwo(l.dataType, r.dataType)
        }

        // The number of columns/expressions must match between LHS and RHS of an
        // IN subquery expression.
        if (commonTypes.length == lhs.length) {
          val castedRhs = rhs.zip(commonTypes).map {
            case (e, dt) if e.dataType != dt =>
              Alias(Cast.toCommonType(e, dt, Some(conf.sessionLocalTimeZone)), e.name)()
            case (e, _) => e
          }
          val newLhs = lhs.zip(commonTypes).map {
            case (e, dt) if e.dataType != dt =>
              Cast.toCommonType(e, dt, Some(conf.sessionLocalTimeZone))
            case (e, _) => e
          }

          if (newLhs != lhs || castedRhs != rhs) {
            InSubquery(newLhs, l.withNewPlan(Project(castedRhs, l.plan)))
          } else {
            i
          }
        } else {
          i
        }

      case i @ In(_, _) if !haveSameType(i.children.map(_.dataType)) =>
        findWiderCommonType(i.children.map(_.dataType)) match {
          // Only cast the children that are not already of the common type. A redundant Cast
          // would hide an attribute from rules that match on it, such as the CHAR type padding
          // in ApplyCharTypePadding.
          case Some(finalDataType) =>
            i.withNewChildren(i.children.map(castIfNotSameType(_, finalDataType)))
          case None => i
        }

      case other => other
    }
  }

  /**
   * Type coercion helper that matches against function expression in order to type coerce function
   * argument types to expected types.
   */
  object FunctionArgumentTypeCoercion {
    def apply(expression: Expression): Expression = expression match {
      case a @ CreateArray(children, _) if !haveSameType(children.map(_.dataType)) =>
        val types = children.map(_.dataType)
        findWiderCommonType(types) match {
          case Some(finalDataType) => a.copy(children.map(castIfNotSameType(_, finalDataType)))
          case None => a
        }

      case c @ Concat(children)
          if children.forall(c => ArrayType.acceptsType(c.dataType)) &&
          !haveSameType(c.inputTypesForMerging) =>
        val types = children.map(_.dataType)
        findWiderCommonType(types) match {
          case Some(finalDataType) => Concat(children.map(castIfNotSameType(_, finalDataType)))
          case None => c
        }

      case aj @ ArrayJoin(arr, d, nr)
          if !AbstractArrayType(StringTypeWithCollation(supportsTrimCollation = true)).
            acceptsType(arr.dataType) &&
          ArrayType.acceptsType(arr.dataType) =>
        val containsNull = arr.dataType.asInstanceOf[ArrayType].containsNull
        implicitCast(arr, ArrayType(StringType, containsNull)) match {
          case Some(castedArr) => ArrayJoin(castedArr, d, nr)
          case None => aj
        }

      case s @ Sequence(_, _, _, timeZoneId)
          if !haveSameType(s.coercibleChildren.map(_.dataType)) =>
        val types = s.coercibleChildren.map(_.dataType)
        findWiderCommonType(types) match {
          case Some(widerDataType) => s.castChildrenTo(widerDataType)
          case None => s
        }

      case m @ MapConcat(children)
          if children.forall(c => MapType.acceptsType(c.dataType)) &&
          !haveSameType(m.inputTypesForMerging) =>
        val types = children.map(_.dataType)
        findWiderCommonType(types) match {
          case Some(finalDataType) => MapConcat(children.map(castIfNotSameType(_, finalDataType)))
          case None => m
        }

      case m @ CreateMap(children, _)
          if m.keys.length == m.values.length &&
          (!haveSameType(m.keys.map(_.dataType)) || !haveSameType(m.values.map(_.dataType))) =>
        val keyTypes = m.keys.map(_.dataType)
        val newKeys = findWiderCommonType(keyTypes) match {
          case Some(finalDataType) => m.keys.map(castIfNotSameType(_, finalDataType))
          case None => m.keys
        }

        val valueTypes = m.values.map(_.dataType)
        val newValues = findWiderCommonType(valueTypes) match {
          case Some(finalDataType) => m.values.map(castIfNotSameType(_, finalDataType))
          case None => m.values
        }

        m.copy(newKeys.zip(newValues).flatMap { case (k, v) => Seq(k, v) })

      // Hive lets you do aggregation of timestamps... for some reason
      case Sum(e @ TimestampTypeExpression(), _) => Sum(Cast(e, DoubleType))
      case Average(e @ TimestampTypeExpression(), _) => Average(Cast(e, DoubleType))

      // Coalesce should return the first non-null value, which could be any column
      // from the list. So we need to make sure the return type is deterministic and
      // compatible with every child column.
      case c @ Coalesce(es) if !haveSameType(c.inputTypesForMerging) =>
        val types = es.map(_.dataType)
        findWiderCommonType(types) match {
          case Some(finalDataType) =>
            Coalesce(es.map(castIfNotSameType(_, finalDataType)))
          case None =>
            c
        }

      // When finding wider type for `Greatest` and `Least`, we should handle decimal types even if
      // we need to truncate, but we should not promote one side to string if the other side is
      // string.g
      case g @ Greatest(children) if !haveSameType(g.inputTypesForMerging) =>
        val types = children.map(_.dataType)
        findWiderTypeWithoutStringPromotion(types) match {
          case Some(finalDataType) => Greatest(children.map(castIfNotSameType(_, finalDataType)))
          case None => g
        }

      case l @ Least(children) if !haveSameType(l.inputTypesForMerging) =>
        val types = children.map(_.dataType)
        findWiderTypeWithoutStringPromotion(types) match {
          case Some(finalDataType) => Least(children.map(castIfNotSameType(_, finalDataType)))
          case None => l
        }

      // Like other defaults, an OBJECT is cast to the type of the input. The implicit cast of an
      // argument does not do this, because the attributes have to match by name.
      case w: FrameLessOffsetWindowFunction
          if hasObject(w.input.dataType) && hasObject(w.default.dataType) &&
          !haveSameType(Seq(w.input.dataType, w.default.dataType)) =>
        findTypeOfDefault(w.input.dataType, w.default.dataType)
          .map { dt =>
            w.mapChildren(e => if (e eq w.default) castIfNotSameType(e, dt) else e)
          }
          .getOrElse(w)

      case NaNvl(l, r) if l.dataType == DoubleType && r.dataType == FloatType =>
        NaNvl(l, Cast(r, DoubleType))
      case NaNvl(l, r) if l.dataType == FloatType && r.dataType == DoubleType =>
        NaNvl(Cast(l, DoubleType), r)
      case NaNvl(l, r) if r.dataType == NullType => NaNvl(l, Cast(r, l.dataType))

      case r: RandStr if r.length.dataType != IntegerType =>
        implicitCast(r.length, IntegerType).map { casted =>
          r.copy(length = casted)
        }.getOrElse(r)

      case other => other
    }
  }

  /**
   * Type coercion helper that matches against [[Concat]] expressions in order to type coerce
   * expression's children to expected types.
   */
  object ConcatTypeCoercion {
    def apply(expression: Expression): Expression = expression match {
      // Skip nodes if unresolved or empty children
      case c @ Concat(children) if children.isEmpty => c
      case c @ Concat(children)
          if conf.concatBinaryAsString ||
          !children.map(_.dataType).forall(_ == BinaryType) =>
        val newChildren = c.children.map(implicitCastToString)
        c.copy(children = newChildren)
      case other => other
    }
  }

  /**
   * Type coercion helper that matches against [[MapZipWith]] expressions in order to type coerce
   * key types of input maps to a common type.
   */
  object MapZipWithTypeCoercion {
    def apply(expression: Expression): Expression = expression match {
      // Lambda function isn't resolved when the rule is executed.
      case m @ MapZipWith(left, right, function)
          if m.arguments.forall(a => MapType.acceptsType(a.dataType)) &&
          !DataTypeUtils.sameType(m.leftKeyType, m.rightKeyType) =>
        findWiderTypeForTwo(m.leftKeyType, m.rightKeyType) match {
          case Some(finalKeyType)
              if !Cast.forceNullable(m.leftKeyType, finalKeyType) &&
              !Cast.forceNullable(m.rightKeyType, finalKeyType) =>
            val newLeft = castIfNotSameType(
              left,
              MapType(finalKeyType, m.leftValueType, m.leftValueContainsNull)
            )
            val newRight = castIfNotSameType(
              right,
              MapType(finalKeyType, m.rightValueType, m.rightValueContainsNull)
            )
            MapZipWith(newLeft, newRight, function)
          case _ => m
        }
      case other => other
    }
  }

  /**
   * Type coercion helper that matches against [[Elt]] expression in order to type coerce
   * expression's children to expected types.
   */
  object EltTypeCoercion {
    def apply(expression: Expression): Expression = expression match {
      case c @ Elt(children, _) if children.size < 2 => c
      case c @ Elt(children, _) =>
        val index = children.head
        val newIndex = implicitCast(index, IntegerType).getOrElse(index)
        val newInputs =
          if (conf.eltOutputAsString ||
            !children.tail.map(_.dataType).forall(_ == BinaryType)) {
            children.tail.map(implicitCastToString)
          } else {
            children.tail
          }
        c.copy(children = newIndex +: newInputs)
      case other => other
    }
  }

  /**
   * Type coercion helper that matches against a [[CaseWhen]] expression in order to type coerce
   * different branches to a common type.
   */
  object CaseWhenTypeCoercion {
    def apply(expression: Expression): Expression = expression match {
      case c: CaseWhen if !haveSameType(c.inputTypesForMerging) =>
        val maybeCommonType = findWiderCommonType(c.inputTypesForMerging)
        maybeCommonType
          .map { commonType =>
            val newBranches = c.branches.map {
              case (condition, value) =>
                (condition, castIfNotSameType(value, commonType))
            }
            val newElseValue = c.elseValue.map(castIfNotSameType(_, commonType))
            CaseWhen(newBranches, newElseValue)
          }
          .getOrElse(c)

      case other => other
    }
  }

  /**
   * Type coercion helper that matches against an [[If]] expression in order to type coerce
   * different branches to a common type.
   */
  object IfTypeCoercion {
    def apply(expression: Expression): Expression = expression match {
      // Find tightest common type for If, if the true value and false value have different types.
      case i @ If(pred, left, right) if !haveSameType(i.inputTypesForMerging) =>
        findWiderTypeForTwo(left.dataType, right.dataType)
          .map { widestType =>
            val newLeft = castIfNotSameType(left, widestType)
            val newRight = castIfNotSameType(right, widestType)
            If(pred, newLeft, newRight)
          }
          .getOrElse(i) // If there is no applicable conversion, leave expression unchanged.
      case If(Literal(null, NullType), left, right) =>
        If(Literal.create(null, BooleanType), left, right)
      case If(pred, left, right) if pred.dataType == NullType =>
        If(Cast(pred, BooleanType), left, right)
      case other => other
    }
  }

  /**
   * Type coercion helper that matches against expression in order to type coerce expression's
   * input types to expected types.
   */
  object ImplicitTypeCoercion {
    def apply(expression: Expression): Expression =
      TryModeCasts(expression, implicitlyCast(expression))

    private def implicitlyCast(expression: Expression): Expression = expression match {
      case b: BinaryOperator if canHandleTypeCoercion(b.left.dataType, b.right.dataType) =>
        objectComparisonCasts(b).getOrElse {
          findTightestCommonType(b.left.dataType, b.right.dataType) match {
            case Some(commonType) if b.inputType.acceptsType(commonType) =>
              // If the expression accepts the tightest common type, cast to that.
              val newLeft = if (b.left.dataType == commonType) b.left else Cast(b.left, commonType)
              val newRight =
                if (b.right.dataType == commonType) b.right else Cast(b.right, commonType)
              b.withNewChildren(Seq(newLeft, newRight))
            case _ =>
              // If there is no applicable conversion, leave the expression unchanged.
              b
          }
        }

      case t: TimeBucket =>
        val children = t.children.zip(t.inputTypes).zipWithIndex.map {
          case ((in, _), index) if index > 0 && in.dataType.isInstanceOf[TimeType] =>
            // TIME-to-timestamp depends on CURRENT_DATE, so require an explicit cast.
            in
          case ((in, expected), _) =>
            implicitCast(in, expected).getOrElse(in)
        }
        t.withNewChildren(children)

      // An integral key of a wider type than the integral key type of the map, such as an INT
      // key of a MAP<TINYINT, ...>, is cast with TRY. A key out of the range of the map key type
      // is not in the map, so it must look up NULL instead of overflowing to another key (or
      // failing with ANSI mode on).
      case g @ GetMapValue(map, key) if mayOverflowMapKey(map.dataType, key.dataType) =>
        g.withNewChildren(Seq(map, Cast(key, g.keyType, evalMode = EvalMode.TRY)))

      case e: ImplicitCastInputTypes if e.inputTypes.nonEmpty =>
        val children: Seq[Expression] = e.children.zip(e.inputTypes).map {
          case (in, expected) =>
            // If we cannot do the implicit cast, just use the original input.
            castToExpectedObject(in, expected).orElse(implicitCast(in, expected)).getOrElse(in)
        }
        e.withNewChildren(children)

      // JsonTuple validates its own input types and rejects non-string children with
      // NON_STRING_TYPE, so it only takes the CHAR/VARCHAR promotion here. Do not fold this into
      // the ExpectsInputTypes arm below: that would also apply the NullType rewrite and turn
      // json_tuple(json, null) from an analysis error into a typed STRING null.
      case j: JsonTuple =>
        val expected = StringTypeWithCollation(supportsTrimCollation = true)
        val children = j.children.map { child =>
          charVarcharToPlainString(child.dataType, expected)
            .map(dt => if (dt == child.dataType) child else Cast(child, dt))
            .getOrElse(child)
        }
        j.withNewChildren(children)

      case e: ExpectsInputTypes if e.inputTypes.nonEmpty =>
        // Convert NullType into some specific target type for ExpectsInputTypes that don't do
        // general implicit casting. Also promote CHAR/VARCHAR to STRING here because these
        // expressions skip ImplicitCastInputTypes.
        val children: Seq[Expression] = e.children.zip(e.inputTypes).map {
          case (in, expected) =>
            val promotedType = charVarcharToPlainString(in.dataType, expected)
            promotedType
              .map(dt => if (dt == in.dataType) in else Cast(in, dt))
              .getOrElse {
                if (in.dataType == NullType && !expected.acceptsType(NullType)) {
                  Literal.create(null, expected.defaultConcreteType)
                } else {
                  in
                }
              }
        }
        e.withNewChildren(children)

      case udf: ScalaUDF if udf.inputTypes.nonEmpty =>
        val children = udf.children.zip(udf.inputTypes).map {
          case (in, expected) =>
            // Currently Scala UDF will only expect `AnyDataType` at top level, so this trick works.
            // In the future we should create types like `AbstractArrayType`, so that Scala UDF can
            // accept inputs of array type of arbitrary element type.
            if (expected == AnyDataType) {
              in
            } else {
              implicitCast(
                in,
                udfInputToCastType(in.dataType, expected.asInstanceOf[DataType])
              ).getOrElse(in)
            }

        }
        udf.copy(children = children)

      case other => other
    }

    /**
     * Casts an argument with an OBJECT to the expected type if that is the common type of both.
     * Functions such as `array_contains` expect the common type of their arguments. It is the one
     * that [[TypeCoercion]] finds, also in ANSI mode, because these functions compute it that way.
     * For an integral type and FLOAT, it is FLOAT, and not DOUBLE as in [[AnsiTypeCoercion]].
     *
     * As for a STRUCT, there is no cast if the argument only lacks NULLs that the expected type
     * allows, because it would copy a whole array or map for each row. These functions compare
     * OBJECT values null-safely, and the types of their results allow the NULLs of the other
     * argument if the result can contain them.
     */
    private def castToExpectedObject(
        e: Expression,
        expected: AbstractDataType): Option[Expression] = expected match {
      case dt: DataType if hasObject(dt) && !UpCastRule.onlyWidensNullability(e.dataType, dt) &&
          TypeCoercion.findWiderTypeWithoutStringPromotionForTwo(dt, e.dataType)
            .exists(DataType.equalsIgnoreFieldMetadata(_, dt)) =>
        Some(Cast.toCommonType(e, dt))
      case _ => None
    }

    /**
     * OBJECT compatibility in comparisons: `=`, `<=>`, `<`, `<=`, `>` and `>=` compare two OBJECT
     * values only when their attribute names match in order, after unifying corresponding
     * attribute types field-wise like STRUCT. The same holds for OBJECTs nested in the ARRAYs and
     * STRUCTs that are compared. Returns the comparison with both operands cast to the common type,
     * or None to leave the comparison unchanged (the type check then rejects a name/order
     * mismatch). The inserted casts carry the [[Cast.OBJECT_COMPARISON]] tag so only this path
     * validates them.
     */
    private def objectComparisonCasts(b: BinaryOperator): Option[Expression] = b match {
      case _: BinaryComparison if hasObject(b.left.dataType) && hasObject(b.right.dataType) =>
        objectComparisonType(b.left.dataType, b.right.dataType).map { t =>
          def cast(e: Expression): Expression = e.dataType match {
            case `t` => e
            case _ =>
              val c = Cast(e, t)
              c.setTagValue(Cast.OBJECT_COMPARISON, ())
              c
          }
          b.withNewChildren(Seq(cast(b.left), cast(b.right)))
        }
      case _ => None
    }

    /** The common type of two operands with OBJECTs, which may be nested in ARRAYs and STRUCTs. */
    private def objectComparisonType(left: DataType, right: DataType): Option[DataType] = {
      def nullable(from: DataType, to: DataType, isNullable: Boolean): Boolean =
        isNullable || Cast.forceNullable(from, to)
      def commonFields(
          left: Array[StructField], right: Array[StructField]): Option[Array[StructField]] = {
        val resolver = SQLConf.get.resolver
        if (left.length != right.length ||
            !left.zip(right).forall { case (l, r) => resolver(l.name, r.name) }) {
          None
        } else {
          val fields = left.zip(right).flatMap { case (l, r) =>
            objectComparisonType(l.dataType, r.dataType).map { dt =>
              l.copy(dataType = dt, nullable =
                nullable(l.dataType, dt, l.nullable) || nullable(r.dataType, dt, r.nullable))
            }
          }
          Option.when(fields.length == left.length)(fields)
        }
      }
      (left, right) match {
        case (SqlObjectType(l), SqlObjectType(r)) =>
          // Names that only match by ignoring the case can belong to attributes at other positions.
          if (Cast.haveSameNamesInOrder(l, r, SQLConf.get.caseSensitiveAnalysis)) {
            commonFields(l, r).map(SqlObjectType(_))
          } else {
            None
          }
        case (StructType(l), StructType(r)) if hasObject(left) && hasObject(right) =>
          commonFields(l, r).map(StructType(_))
        case (ArrayType(l, lNull), ArrayType(r, rNull)) if hasObject(l) && hasObject(r) =>
          objectComparisonType(l, r).map { dt =>
            ArrayType(dt, nullable(l, dt, lNull) || nullable(r, dt, rNull))
          }
        case _ => findTightestCommonType(left, right)
      }
    }

    /**
     * Whether a key of type `keyType` is integral and may overflow when it is cast to the integral
     * key type of a map of type `mapType`.
     */
    private def mayOverflowMapKey(mapType: DataType, keyType: DataType): Boolean = {
      (mapType, keyType) match {
        case (MapType(mapKeyType: IntegralType, _, _), _: IntegralType) =>
          !Cast.canUpCast(keyType, mapKeyType)
        case _ => false
      }
    }

    private def canHandleTypeCoercion(leftType: DataType, rightType: DataType): Boolean = {
      (leftType, rightType) match {
        case (_: DecimalType, NullType) => true
        case (NullType, _: DecimalType) => true
        case _ =>
          // If DecimalType operands are involved except for the two cases above,
          // DecimalPrecision will handle it.
          !leftType.isInstanceOf[DecimalType] && !rightType.isInstanceOf[DecimalType] &&
          leftType != rightType
      }
    }

    private def udfInputToCastType(input: DataType, expectedType: DataType): DataType = {
      (input, expectedType) match {
        // SPARK-26308: avoid casting to an arbitrary precision and scale for decimals. Please note
        // that precision and scale cannot be inferred properly for a ScalaUDF because, when it is
        // created, it is not bound to any column. So here the precision and scale of the input
        // column is used.
        case (in: DecimalType, _: DecimalType) => in
        case (ArrayType(dtIn, _), ArrayType(dtExp, nullableExp)) =>
          ArrayType(udfInputToCastType(dtIn, dtExp), nullableExp)
        case (MapType(keyDtIn, valueDtIn, _), MapType(keyDtExp, valueDtExp, nullableExp)) =>
          MapType(
            udfInputToCastType(keyDtIn, keyDtExp),
            udfInputToCastType(valueDtIn, valueDtExp),
            nullableExp
          )
        case (StructType(fieldsIn), StructType(fieldsExp)) =>
          val fieldTypes =
            fieldsIn.map(_.dataType).zip(fieldsExp.map(_.dataType)).map {
              case (dtIn, dtExp) =>
                udfInputToCastType(dtIn, dtExp)
            }
          StructType(fieldsExp.zip(fieldTypes).map {
            case (field, newDt) =>
              field.copy(dataType = newDt)
          })
        case (_, other) => other
      }
    }
  }

  /**
   * Type coercion helper that matches against [[WindowFrameTypeCoercion]] expression in order to
   * type coerce window boundaries to the type they operate upon.
   */
  object WindowFrameTypeCoercion {
    def apply(expression: Expression): Expression = expression match {
      case s @ WindowSpecDefinition(
            _,
            Seq(order),
            SpecifiedWindowFrame(RangeFrame, lower, upper)
          ) =>
        s.copy(
          frameSpecification = SpecifiedWindowFrame(
            RangeFrame,
            createBoundaryCast(lower, order.dataType),
            createBoundaryCast(upper, order.dataType)
          )
        )

      case other => other
    }

    private def createBoundaryCast(boundary: Expression, dt: DataType): Expression = {
      (boundary, dt) match {
        case (e: SpecialFrameBoundary, _) => e
        case (e, _: DateType) => e
        case (e, _: TimestampType) => e
        case (e: Expression, t) if e.dataType != t && canCast(e.dataType, t) =>
          Cast(child = e, dataType = t).withTimeZone(conf.sessionLocalTimeZone)
        case _ => boundary
      }
    }
  }

  /**
   * Type coercion helper that matches against date-time expressions in order to type coerce
   * children to expected types.
   */
  object DateTimeOperationsTypeCoercion {
    def apply(expression: Expression): Expression =
      TryModeCasts(expression, coerceDateTimeOperands(expression))

    private def coerceDateTimeOperands(expression: Expression): Expression = expression match {
      case d @ DateAdd(AnyTimestampTypeExpression() | AnyTimestampNanoTypeExpression(), _, _) =>
        d.copy(startDate = Cast(d.startDate, DateType))
      case d @ DateAdd(StringTypeExpression(), _, _) =>
        d.copy(startDate = Cast(d.startDate, DateType))
      case d @ DateSub(AnyTimestampTypeExpression() | AnyTimestampNanoTypeExpression(), _, _) =>
        d.copy(startDate = Cast(d.startDate, DateType))
      case d @ DateSub(StringTypeExpression(), _, _) =>
        d.copy(startDate = Cast(d.startDate, DateType))

      case s @ SubtractTimestamps(DateTypeExpression(), r, _, _, _)
          if isTimestampFamily(r.dataType) =>
        s.copy(left = Cast(s.left, s.right.dataType))
      case s @ SubtractTimestamps(l, DateTypeExpression(), _, _, _)
          if isTimestampFamily(l.dataType) =>
        s.copy(right = Cast(s.right, s.left.dataType))
      case s @ SubtractTimestamps(l, r, _, _, _)
          if isTimestampFamily(l.dataType) && isTimestampFamily(r.dataType) &&
            l.dataType != r.dataType =>
        val commonType = subtractTimestampsCommonType(l.dataType, r.dataType)
        val newLeft = castIfNotSameType(s.left, commonType)
        val newRight = castIfNotSameType(s.right, commonType)
        s.copy(left = newLeft, right = newRight)

      case t @ TimestampAddInterval(StringTypeExpression(), _, _, _) =>
        t.copy(start = Cast(t.start, TimestampType))

      case other => other
    }
  }

  /**
   * ANSI type coercion helper that matches against date-time expressions in order to type coerce
   * children to expected types.
   */
  object AnsiDateTimeOperationsTypeCoercion {
    def apply(expression: Expression): Expression =
      TryModeCasts(expression, coerceDateTimeOperands(expression))

    private def coerceDateTimeOperands(expression: Expression): Expression = expression match {
      case d @ DateAdd(AnyTimestampTypeExpression() | AnyTimestampNanoTypeExpression(), _, _) =>
        d.copy(startDate = Cast(d.startDate, DateType))
      case d @ DateSub(AnyTimestampTypeExpression() | AnyTimestampNanoTypeExpression(), _, _) =>
        d.copy(startDate = Cast(d.startDate, DateType))

      case s @ SubtractTimestamps(DateTypeExpression(), r, _, _, _)
          if isTimestampFamily(r.dataType) =>
        s.copy(left = Cast(s.left, s.right.dataType))
      case s @ SubtractTimestamps(l, DateTypeExpression(), _, _, _)
          if isTimestampFamily(l.dataType) =>
        s.copy(right = Cast(s.right, s.left.dataType))
      case s @ SubtractTimestamps(l, r, _, _, _)
          if isTimestampFamily(l.dataType) && isTimestampFamily(r.dataType) &&
            l.dataType != r.dataType =>
        val commonType = subtractTimestampsCommonType(l.dataType, r.dataType)
        val newLeft = castIfNotSameType(s.left, commonType)
        val newRight = castIfNotSameType(s.right, commonType)
        s.copy(left = newLeft, right = newRight)

      case other => other
    }
  }
}
