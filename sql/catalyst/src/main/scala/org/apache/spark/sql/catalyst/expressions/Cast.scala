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

import java.io.{ObjectInputStream, ObjectOutputStream}
import java.time.{ZoneId, ZoneOffset}
import java.util.{Locale, TreeMap => JTreeMap}
import java.util.concurrent.TimeUnit._

import org.apache.spark.{QueryContext, SparkArithmeticException, SparkException, SparkIllegalArgumentException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.expressions.st.STExpressionUtils.isGeoSpatialType
import org.apache.spark.sql.catalyst.optimizer.SpecialDatetimeValues
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.types.{PhysicalFractionalType, PhysicalIntegralType, PhysicalNumericType}
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.catalyst.util.DateTimeUtils._
import org.apache.spark.sql.catalyst.util.IntervalUtils.{dayTimeIntervalToByte, dayTimeIntervalToDecimal, dayTimeIntervalToInt, dayTimeIntervalToLong, dayTimeIntervalToShort, yearMonthIntervalToByte, yearMonthIntervalToInt, yearMonthIntervalToShort}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryErrorsBase, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{BinaryView, TimestampNanosVal, UTF8String, VariantVal}
import org.apache.spark.unsafe.types.UTF8String.{IntWrapper, LongWrapper}
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

/** The modifiers of a user CAST to an OBJECT type, which change how it matches the attributes. */
object CastModifier extends Enumeration {
  /** The attributes that the source does not have are NULL. */
  val ADD_FIELDS = Value("ADD FIELDS")
  /**
   * The attributes are matched by position, whatever the names of the source are. A nested OBJECT
   * must not have the same names in another order.
   */
  val RENAME_FIELDS = Value("RENAME FIELDS")
}

object Cast extends QueryErrorsBase {
  /**
   * As per section 6.13 "cast specification" in "Information technology — Database languages " +
   * "- SQL — Part 2: Foundation (SQL/Foundation)":
   * If the <cast operand> is a <value expression>, then the valid combinations of TD and SD
   * in a <cast specification> are given by the following table. "Y" indicates that the
   * combination is syntactically valid without restriction; "M" indicates that the combination
   * is valid subject to other Syntax Rules in this Sub- clause being satisfied; and "N" indicates
   * that the combination is not valid:
   * SD                   TD
   *     EN AN C D T TS YM DT BO UDT B RT CT RW
   * EN  Y  Y  Y N N  N  M  M  N   M N  M  N N
   * AN  Y  Y  Y N N  N  N  N  N   M N  M  N N
   * C   Y  Y  Y Y Y  Y  Y  Y  Y   M N  M  N N
   * D   N  N  Y Y N  Y  N  N  N   M N  M  N N
   * T   N  N  Y N Y  Y  N  N  N   M N  M  N N
   * TS  N  N  Y Y Y  Y  N  N  N   M N  M  N N
   * YM  M  N  Y N N  N  Y  N  N   M N  M  N N
   * DT  M  N  Y N N  N  N  Y  N   M N  M  N N
   * BO  N  N  Y N N  N  N  N  Y   M N  M  N N
   * UDT M  M  M M M  M  M  M  M   M M  M  M N
   * B   N  N  N N N  N  N  N  N   M Y  M  N N
   * RT  M  M  M M M  M  M  M  M   M M  M  N N
   * CT  N  N  N N N  N  N  N  N   M N  N  M N
   * RW  N  N  N N N  N  N  N  N   N N  N  N M
   *
   * Where:
   *   EN  = Exact Numeric
   *   AN  = Approximate Numeric
   *   C   = Character (Fixed- or Variable-Length, or Character Large Object)
   *   D   = Date
   *   T   = Time
   *   TS  = Timestamp
   *   YM  = Year-Month Interval
   *   DT  = Day-Time Interval
   *   BO  = Boolean
   *   UDT  = User-Defined Type
   *   B   = Binary (Fixed- or Variable-Length or Binary Large Object)
   *   RT  = Reference type
   *   CT  = Collection type
   *   RW  = Row type
   *
   * Spark's ANSI mode follows the syntax rules, except it specially allow the following
   * straightforward type conversions which are disallowed as per the SQL standard:
   *   - Numeric <=> Boolean
   *   - String <=> Binary
   */
  def canAnsiCast(from: DataType, to: DataType): Boolean = (from, to) match {
    case (fromType, toType) if fromType == toType => true

    case (NullType, _) => true

    case (UuidType, _: StringType) | (_: StringType, UuidType) => true
    case (UuidType, VariantType) | (VariantType, UuidType) =>
      variant.VariantGet.checkDataType(UuidType)
    case (UuidType, _) | (_, UuidType) => false

    // Geospatial types cannot be cast to/from other data types.
    case (fromType, toType) if isGeoSpatialType(fromType) != isGeoSpatialType(toType) => false

    // A cast of a FILE to STRING or BINARY reads its bytes, so `Cast` does not accept it: only a
    // cast that the user wrote reads, and FileCastCoercion rewrites it to a cast of the bytes. This
    // keeps implicit coercion and store assignment from reading files.
    case (fromType, _: StringType) if fromType.existsRecursively(_.isInstanceOf[FileType]) =>
      false
    case (_, _: StringType) => true

    case (_: StringType, _: BinaryType) => true

    case (_: StringType, BooleanType) => true
    case (_: NumericType, BooleanType) => true

    case (_: StringType, TimestampType) => true
    case (DateType, TimestampType) => true
    case (TimestampNTZType, TimestampType) => true
    case (_: NumericType, TimestampType) => true

    case (_: StringType, TimestampNTZType) => true
    case (DateType, TimestampNTZType) => true
    case (TimestampType, TimestampNTZType) => true

    case (_: StringType, _: AnyTimestampNanoType) => true

    // Casts between timestamp types where at least one side is a nanosecond type are allowed for
    // every micro/nanos and nanos/nanos combination, across both time-zone families. Precision 6 is
    // the micro family member (TIMESTAMP_LTZ(6) = TIMESTAMP, TIMESTAMP_NTZ(6) = TIMESTAMP_NTZ),
    // matched here via AnyTimestampType; the all-micro TIMESTAMP <-> TIMESTAMP_NTZ pair is above.
    case (_: AnyTimestampNanoType, _: AnyTimestampNanoType) => true
    case (t, _: AnyTimestampNanoType) if AnyTimestampType.acceptsType(t) => true
    case (_: AnyTimestampNanoType, t) if AnyTimestampType.acceptsType(t) => true

    case (DateType, _: TimestampLTZNanosType) => true
    case (_: TimestampLTZNanosType, DateType) => true
    case (DateType, _: TimestampNTZNanosType) => true
    case (_: TimestampNTZNanosType, DateType) => true

    case (_: StringType, _: CalendarIntervalType) => true
    case (_: StringType, _: AnsiIntervalType) => true

    case (_: AnsiIntervalType, _: IntegralType | _: DecimalType) => true
    case (_: IntegralType | _: DecimalType, _: AnsiIntervalType) => true

    case (_: TimeType, _: DecimalType) => true

    case (_: DayTimeIntervalType, _: DayTimeIntervalType) => true
    case (_: YearMonthIntervalType, _: YearMonthIntervalType) => true

    case (_: StringType, DateType) => true
    case (_: StringType, _: TimeType) => true
    case (TimestampType, DateType) => true
    case (TimestampNTZType, DateType) => true

    case (_: NumericType, _: NumericType) => true
    case (_: StringType, _: NumericType) => true
    case (BooleanType, _: NumericType) => true
    case (TimestampType, _: NumericType) => true

    case (VariantType, _) =>
      !variantFileInNotNullSlot(to) && variant.VariantGet.checkDataType(to, allowFileType = true) &&
        !variantCastTargetRejected(to)
    // Structs and Maps can't be cast to Variants since the Variant spec does not yet contain
    // lossless equivalents for these types. The `to_variant_object` expression can be used instead
    // to convert data of these types to Variant Objects.
    case (_, VariantType) => variant.VariantGet.checkDataType(from, allowStructsAndMaps = false)

    case (_: TimeType, _: TimeType) => true
    case (_: TimeType, _: IntegralType) => true

    // TIME(p) <-> TIMESTAMP_NTZ(q) / TIMESTAMP_LTZ(q), q in [6, 9] (precision 6 is the micro
    // TimestampNTZType / TimestampType, [7, 9] is TimestampNTZNanosType / TimestampLTZNanosType).
    case (_: TimeType, TimestampNTZType) => true
    case (TimestampNTZType, _: TimeType) => true
    case (_: TimeType, _: TimestampNTZNanosType) => true
    case (_: TimestampNTZNanosType, _: TimeType) => true
    case (_: TimeType, TimestampType) => true
    case (TimestampType, _: TimeType) => true
    case (_: TimeType, _: TimestampLTZNanosType) => true
    case (_: TimestampLTZNanosType, _: TimeType) => true

    // non-null variants can generate nulls even in ANSI mode
    case (ArrayType(fromType, fn), ArrayType(toType, tn)) =>
      canAnsiCast(fromType, toType) && resolvableNullability(fn || (fromType == VariantType), tn)

    // non-null variants can generate nulls even in ANSI mode
    case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
      !castsToFile(fromKey, toKey) &&
        canAnsiCast(fromKey, toKey) && canAnsiCast(fromValue, toValue) &&
        resolvableNullability(fn || (fromValue == VariantType), tn)

    // non-null variants can generate nulls even in ANSI mode
    case (StructType(fromFields), StructType(toFields)) =>
      fromFields.length == toFields.length &&
        fromFields.zip(toFields).forall {
          case (fromField, toField) =>
            canAnsiCast(fromField.dataType, toField.dataType) &&
              resolvableNullability(fromField.nullable || (fromField.dataType == VariantType),
                toField.nullable)
        }

    // Other casts from or to OBJECT types need a tag, see `canCastMatchingObjects`.
    case (from: SqlObjectType, to: SqlObjectType) => UpCastRule.canUpCastObject(from, to)

    case (udt1: UserDefinedType[_], udt2: UserDefinedType[_]) if udt2.acceptsType(udt1) => true
    // A FILE casts to a FILE of unknown mode: the value does not change.
    case (_: FileType, FileType(FileTypeMode.UNKNOWN)) => true
    // A struct of the FILE fields casts to a FILE of unknown mode.
    case (s: StructType, FileType(FileTypeMode.UNKNOWN)) => canCastToFileType(s, canAnsiCast)

    // Casts from concrete GEOGRAPHY(srid) to mixed GEOGRAPHY(ANY) is allowed.
    case (gt1: GeographyType, gt2: GeographyType) if !gt1.isMixedSrid && gt2.isMixedSrid =>
      true
    // Casting from GEOGRAPHY to GEOMETRY with the same SRID is allowed.
    case (geog: GeographyType, geom: GeometryType) if geog.srid == geom.srid =>
      true
    // Casts from concrete GEOMETRY(srid) to mixed GEOMETRY(ANY) is allowed.
    case (gt1: GeometryType, gt2: GeometryType) if !gt1.isMixedSrid && gt2.isMixedSrid =>
      true
    // Casting from GEOMETRY to GEOGRAPHY with the same SRID is allowed.
    case (geom: GeometryType, geog: GeographyType) if geom.srid == geog.srid =>
      true

    case _ => false
  }

  // If the target data type is a complex type which can't have Null values, we should guarantee
  // that the casting between the element types won't produce Null results.
  def canTryCast(from: DataType, to: DataType): Boolean =
    !tryCastPutsNullInNotNullSlot(from, to, nullable = true) && canTryCastInternal(from, to)

  // A missing FILE uri or a UUID that doesn't fit its target throws in ordinary casts, so
  // forceNullable must not count it. Only TRY can put NULL into a nested slot in these cases.
  private def tryCastPutsNullInNotNullSlot(
      from: DataType,
      to: DataType,
      nullable: Boolean): Boolean = {
    (from, to) match {
      case (_: StructType, _: FileType) => !nullable
      case (UuidType, c: CharType) => !nullable && c.length < 36
      case (UuidType, v: VarcharType) => !nullable && v.length < 36
      case (ArrayType(fromType, _), ArrayType(toType, toNull)) =>
        tryCastPutsNullInNotNullSlot(fromType, toType, toNull)
      case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, toNull)) =>
        tryCastPutsNullInNotNullSlot(fromKey, toKey, nullable = false) ||
          tryCastPutsNullInNotNullSlot(fromValue, toValue, toNull)
      case (StructType(fromFields), StructType(toFields)) if fromFields.length == toFields.length =>
        fromFields.zip(toFields).exists { case (fromField, toField) =>
          tryCastPutsNullInNotNullSlot(fromField.dataType, toField.dataType, toField.nullable)
        }
      case _ => false
    }
  }

  // Whether a TRY_CAST holds, in an array element, map value or struct field, a map cast that can
  // fail on a duplicate map key (see `mayFailOnDuplicateMapKey`) with every slot from it up to the
  // result declared NOT NULL. Under TRY, the failure is caught only where the slot it fills can
  // hold NULL, and otherwise reaches the nearest enclosing value that can, as the comment above
  // `cast` says. So such a chain makes the result NULL, and the TRY_CAST's `nullable` counts it,
  // as it does for `tryUpCastCanOverflow`. A map key cannot hold a map.
  private[sql] def tryCastMapFailureReachesResult(from: DataType, to: DataType): Boolean = {
    def failureReachesSlot(from: DataType, to: DataType): Boolean =
      mayFailOnDuplicateMapKey(from, to) || tryCastMapFailureReachesResult(from, to)
    (from, to) match {
      case (ArrayType(fromType, _), ArrayType(toType, false)) =>
        failureReachesSlot(fromType, toType)
      case (MapType(_, fromValue, _), MapType(_, toValue, false)) =>
        failureReachesSlot(fromValue, toValue)
      case (StructType(fromFields), StructType(toFields)) if fromFields.length == toFields.length =>
        fromFields.zip(toFields).exists { case (fromField, toField) =>
          !toField.nullable && failureReachesSlot(fromField.dataType, toField.dataType)
        }
      case _ => false
    }
  }

  // A cast from a VARIANT leaves a missing key as NULL in every mode, and under TRY also an
  // invalid FILE object, so it cannot fill a FILE slot that is not nullable, at any depth.
  private def variantFileInNotNullSlot(to: DataType): Boolean = to match {
    case ArrayType(elementType, containsNull) =>
      (!containsNull && elementType.isInstanceOf[FileType]) ||
        variantFileInNotNullSlot(elementType)
    case MapType(keyType, valueType, valueContainsNull) =>
      (!valueContainsNull && valueType.isInstanceOf[FileType]) ||
        variantFileInNotNullSlot(keyType) || variantFileInNotNullSlot(valueType)
    case StructLike(fields) =>
      fields.exists { field =>
        (!field.nullable && field.dataType.isInstanceOf[FileType]) ||
          variantFileInNotNullSlot(field.dataType)
      }
    case _ => false
  }

  // Whether the cast turns a value that is not a FILE into a FILE, at any depth. A map key cannot
  // be a FILE, so a cast does not build a map with such keys, as the map constructors do not; a
  // map that already has FILE keys still casts.
  private def castsToFile(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: FileType, _) => false
    case (_, _: FileType) => true
    case (ArrayType(fromType, _), ArrayType(toType, _)) => castsToFile(fromType, toType)
    case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
      castsToFile(fromKey, toKey) || castsToFile(fromValue, toValue)
    case CastFields(fields) =>
      fields.exists { case (fromField, toField) =>
        castsToFile(fromField.dataType, toField.dataType)
      }
    case _ => to.existsRecursively(_.isInstanceOf[FileType])
  }

  private def canTryCastInternal(from: DataType, to: DataType): Boolean = (from, to) match {
    case (ArrayType(fromType, fn), ArrayType(toType, tn)) =>
      canCast(fromType, toType) &&
        resolvableNullability(fn || forceNullable(fromType, toType), tn)

    case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
      !castsToFile(fromKey, toKey) &&
        canCast(fromKey, toKey) &&
        (!forceNullable(fromKey, toKey)) &&
        canCast(fromValue, toValue) &&
        resolvableNullability(fn || forceNullable(fromValue, toValue), tn)

    case (StructType(fromFields), StructType(toFields)) =>
      fromFields.length == toFields.length &&
        fromFields.zip(toFields).forall {
          case (fromField, toField) =>
            canCast(fromField.dataType, toField.dataType) &&
              resolvableNullability(
                fromField.nullable || forceNullable(fromField.dataType, toField.dataType),
                toField.nullable)
        }

    case _ =>
      Cast.canAnsiCast(from, to)
  }

  /**
   * Whether a TRY cast of a value that is not NULL can return NULL although `to` is an up-cast of
   * `from`. A DATE far from the epoch overflows the microseconds of a timestamp, and the
   * conversion between the TIMESTAMP and TIMESTAMP_NTZ families shifts the value by the time
   * zone's offset, which overflows near an end of the range. Such a conversion in an array
   * element, map key or value, or struct field that `to` declares NOT NULL fails the enclosing
   * value instead of leaving NULL in the slot, so it counts too when every slot enclosing it is
   * NOT NULL as well.
   */
  private def tryUpCastCanOverflow(from: DataType, to: DataType): Boolean = (from, to) match {
    case (DateType, TimestampType | TimestampNTZType | _: AnyTimestampNanoType) => true
    case _ if TimestampFamily.isLtz(from) && TimestampFamily.isNtz(to) ||
        TimestampFamily.isNtz(from) && TimestampFamily.isLtz(to) => true
    case (ArrayType(fromType, _), ArrayType(toType, false)) =>
      tryUpCastCanOverflow(fromType, toType)
    case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, valueContainsNull)) =>
      tryUpCastCanOverflow(fromKey, toKey) ||
        (!valueContainsNull && tryUpCastCanOverflow(fromValue, toValue))
    case (StructType(fromFields), StructType(toFields)) if fromFields.length == toFields.length =>
      fromFields.zip(toFields).exists { case (fromField, toField) =>
        !toField.nullable && tryUpCastCanOverflow(fromField.dataType, toField.dataType)
      }
    case _ => false
  }

  /**
   * A tag to identify if a CAST added by the table insertion resolver.
   */
  val BY_TABLE_INSERTION = TreeNodeTag[Unit]("by_table_insertion")

  /**
   * Marks DECLARE, SET and SQL function bindings, without table-specific FILE semantics. FETCH
   * carries it only for casts whose source or target type contains an OBJECT.
   */
  private[sql] val BY_VARIABLE_ASSIGNMENT = TreeNodeTag[Unit]("by_variable_assignment")

  /**
   * Marks the cast of a query's column to the type stored for the column of a view, which adapts
   * the view to a changed query. For a view that accepts only up-casts, such as one WITH SCHEMA
   * BINDING or a metric-view dimension, `canUpCastForView` checks the cast: the attributes of each
   * OBJECT need the same names in the same order, and it does not convert between STRUCT and
   * OBJECT. Otherwise the cast converts from and to an OBJECT as a user CAST does. It is not tagged
   * as one, because a user CAST also truncates to the length of a CHAR or VARCHAR and takes the
   * default collation.
   */
  private[sql] val BY_VIEW_SCHEMA = TreeNodeTag[Unit]("by_view_schema")

  /**
   * Whether an assignment, a user CAST or a view compares the attribute names of an OBJECT
   * case-sensitively. It records the setting that the cast was analyzed under: a plan that
   * contains the cast, e.g. the body of a view, must stay valid when the cast is checked again
   * under another setting.
   */
  private val OBJECT_CASE_SENSITIVE = TreeNodeTag[Boolean]("object_case_sensitive")

  /** The tags that decide whether a cast from or to an OBJECT is valid. */
  private def objectCastTags: Seq[TreeNodeTag[_]] = Seq(
    BY_TABLE_INSERTION, BY_VARIABLE_ASSIGNMENT, BY_VIEW_SCHEMA, USER_SPECIFIED_CAST,
    OBJECT_COMPARISON, OBJECT_CASE_SENSITIVE)

  /** Marks `cast` as an assignment, by `BY_TABLE_INSERTION` or `BY_VARIABLE_ASSIGNMENT`. */
  private[sql] def tagAssignment(cast: Cast, tag: TreeNodeTag[Unit], conf: SQLConf): Cast = {
    cast.setTagValue(tag, ())
    cast.setTagValue(OBJECT_CASE_SENSITIVE, conf.caseSensitiveAnalysis)
    cast
  }

  /**
   * Records the case sensitivity for a user CAST, a DECLARE default or the column of a view. Both
   * analyzers call this when they give the cast its time zone, and a cast between types with an
   * OBJECT is not resolved before. The parser is too early: it parses a whole SQL script before the
   * statements in it can change the setting.
   */
  private[sql] def recordCaseSensitivity(expr: Expression, conf: SQLConf): Unit = expr match {
    case cast: Cast if lacksCaseSensitivity(cast) =>
      cast.setTagValue(OBJECT_CASE_SENSITIVE, conf.caseSensitiveAnalysis)
    case _ =>
  }

  private def lacksCaseSensitivity(cast: Cast): Boolean =
    !cast.containsTag(OBJECT_CASE_SENSITIVE) &&
      (cast.containsTag(USER_SPECIFIED_CAST) || cast.containsTag(BY_VARIABLE_ASSIGNMENT) ||
        cast.containsTag(BY_VIEW_SCHEMA)) &&
      cast.dataType.existsRecursively(_.isInstanceOf[SqlObjectType])

  /** Marks `to`, a rebuilt copy of `from`, as written by the user if `from` is. */
  private[sql] def copyUserCastTags(from: Cast, to: Cast): Cast = {
    if (from.containsTag(USER_SPECIFIED_CAST)) {
      to.setTagValue(USER_SPECIFIED_CAST, ())
      from.getTagValue(OBJECT_CASE_SENSITIVE).foreach(to.setTagValue(OBJECT_CASE_SENSITIVE, _))
    }
    to
  }

  /**
   * Whether a cast converts a UUID to another type, parses character data as a UUID, or
   * extracts a UUID from a VARIANT, including inside arrays, maps and structs. NULL to UUID
   * is allowed. Every implicit conversion to a declared type (table insertion, DECLARE, SET,
   * FETCH INTO and SQL function binding) must reject the casts this method reports.
   */
  private[sql] def convertsUuid(from: DataType, to: DataType): Boolean = (from, to) match {
    case (UuidType, t) => t != UuidType
    case (_: StringType, UuidType) => true
    case (VariantType, t) => t.existsRecursively(_ == UuidType)
    case (ArrayType(s, _), ArrayType(t, _)) => convertsUuid(s, t)
    case (MapType(sk, sv, _), MapType(tk, tv, _)) =>
      convertsUuid(sk, tk) || convertsUuid(sv, tv)
    case (StructLike(s), StructLike(t)) =>
      s.zip(t).exists { case (sf, tf) => convertsUuid(sf.dataType, tf.dataType) }
    case (s, _) => s.existsRecursively(_ == UuidType)
  }

  /**
   * A tag to identify an internal OBJECT comparison coercion (SPARK-62160, SPARK-62161): a cast
   * the analyzer adds, for the operands of a comparison, the columns of a set operation
   * (SPARK-62176) and other values that need a common type (SPARK-62177), between OBJECTs with
   * matching attribute names, in order, or between ARRAYs, MAPs and STRUCTs that contain such
   * OBJECTs. Unlike [[BY_TABLE_INSERTION]] it validates through `canCastForObjectComparison`.
   */
  val OBJECT_COMPARISON = TreeNodeTag[Unit]("object_comparison")

  /** A cast that type coercion adds to give `child` the common type `dataType`. */
  private[sql] def toCommonType(
      child: Expression,
      dataType: DataType,
      timeZoneId: Option[String] = None): Cast = {
    val cast = Cast(child, dataType, timeZoneId)
    if (dataType.existsRecursively(_.isInstanceOf[SqlObjectType])) {
      cast.setTagValue(OBJECT_COMPARISON, ())
    }
    cast
  }

  /**
   * Validation for the internal OBJECT comparison coercion (SPARK-62160). Accepts only a cast
   * between OBJECTs whose attribute names match in order, with castable corresponding attribute
   * types, also when they are nested in ARRAYs, MAPs and STRUCTs. Names are compared ignoring case
   * whatever `spark.sql.caseSensitive` is set to: the coercion already matched them with
   * `haveSameNamesInOrder` under the session's setting, and a plan analyzed under one setting, such
   * as a view body, must stay valid when this check runs again under the other.
   * This is not part of `canCast`, which implicit casts also use and which only accepts OBJECT
   * types that differ in field metadata, in values that become nullable, and in CHAR or VARCHAR
   * attributes that become STRING, also nested ones (`UpCastRule.canUpCastObject`).
   */
  private def canCastForObjectComparison(from: DataType, to: DataType): Boolean = {
    def canCastValue(
        from: DataType, fromNullable: Boolean, to: DataType, toNullable: Boolean): Boolean =
      canCastForObjectComparison(from, to) &&
        resolvableNullability(fromNullable || forceNullable(from, to), toNullable)
    def canCastFields(from: Array[StructField], to: Array[StructField]): Boolean =
      from.length == to.length && from.zip(to).forall { case (f, t) =>
        canCastValue(f.dataType, f.nullable, t.dataType, t.nullable)
      }
    (from, to) match {
      case (SqlObjectType(f), SqlObjectType(t)) =>
        canCastFields(f, t) && haveSameNamesInOrder(f, t, caseSensitive = false)
      case (StructType(f), StructType(t)) => canCastFields(f, t)
      case (ArrayType(f, fn), ArrayType(t, tn)) => canCastValue(f, fn, t, tn)
      case (MapType(fk, fv, fn), MapType(tk, tv, tn)) =>
        canCastValue(fk, false, tk, false) && canCastValue(fv, fn, tv, tn)
      case _ => canCast(from, to)
    }
  }

  /**
   * For each attribute of the OBJECT type `to`, the position of the attribute or STRUCT field of
   * `from` with the same name, if both types have the same names in any order. With `addFields`,
   * `to` can have more names, and their position is -1. An exact match wins over one that differs
   * in case, and a name must not match several attributes only by ignoring the case. So a name that
   * matches case-sensitively matches the same attribute when the case is ignored, and the result of
   * a valid cast only depends on its types, not on `spark.sql.caseSensitive`. A STRUCT that repeats
   * a name never matches, as the names of an OBJECT are unique.
   */
  private def attributeOrdinals(
      from: Array[StructField],
      to: Array[StructField],
      caseSensitive: Boolean,
      addFields: Boolean = false): Option[Array[Int]] = {
    if (from.length > to.length || (!addFields && from.length < to.length)) return None
    // The names of an OBJECT differ, so the same names in the same order pair by position. This is
    // the common case, and it needs no maps.
    if (from.length == to.length && from.indices.forall(i => from(i).name == to(i).name)) {
      return Some(from.indices.toArray)
    }
    val exactOrdinals = from.map(_.name).zipWithIndex.toMap
    // The order treats two names as equal exactly when `caseInsensitiveResolution` does. The
    // position is -1 if several source names are equal.
    lazy val ordinalsIgnoringCase = {
      val ordinals = new JTreeMap[String, Int](String.CASE_INSENSITIVE_ORDER)
      from.indices.foreach(i => ordinals.merge(from(i).name, i, (_, _) => -1))
      ordinals
    }
    lazy val toNames = to.map(_.name).toSet
    val ordinals = to.map { t =>
      exactOrdinals.getOrElse(t.name, {
        val i = if (caseSensitive) -1 else ordinalsIgnoringCase.getOrDefault(t.name, -1)
        // An attribute that also has an exact match belongs to that one.
        if (i >= 0 && toNames.contains(from(i).name)) -1 else i
      })
    }
    val found = ordinals.filter(_ >= 0)
    Option.when(found.length == from.length && found.distinct.length == from.length)(ordinals)
  }

  /** Whether the attributes of two OBJECT types have the same names in the same order. */
  private[sql] def haveSameNamesInOrder(
      from: Array[StructField],
      to: Array[StructField],
      caseSensitive: Boolean): Boolean =
    attributeOrdinals(from, to, caseSensitive).exists(inSameOrder)

  /**
   * For each field of `to`, the position of the field of `from` that a valid cast reads, or -1 if
   * ADD FIELDS adds the field. No other valid cast has such a field, so the types are enough to
   * tell. A cast to an OBJECT matches the attributes by name. A cast to a STRUCT uses the fields in
   * order, and so does an assignment or comparison of OBJECTs, which is only valid if the order is
   * the same.
   */
  private def sourceOrdinals(from: DataType, to: DataType): Array[Int] = (from, to) match {
    case (StructLike(fromFields), SqlObjectType(toFields)) =>
      attributeOrdinals(fromFields, toFields, caseSensitive = false, addFields = true)
        .getOrElse(fromFields.indices.toArray)
    case (StructLike(fromFields), _) => fromFields.indices.toArray
  }

  /**
   * Matches two STRUCTs or OBJECTs that `sourceOrdinals` can match, and returns the pairs of source
   * and target fields of a cast between them, in the order of the target. The source of a field
   * that ADD FIELDS adds is a NULL.
   */
  private object CastFields {
    def unapply(types: (DataType, DataType)): Option[Array[(StructField, StructField)]] =
      types match {
        case (from @ StructLike(fromFields), to @ StructLike(toFields)) =>
          val ordinals = sourceOrdinals(from, to)
          Option.when(ordinals.length == toFields.length) {
            ordinals.zip(toFields).map { case (i, t) =>
              (if (i < 0) StructField(t.name, NullType) else fromFields(i), t)
            }
          }
        case _ => None
      }
  }

  private def inSameOrder(ordinals: Array[Int]): Boolean =
    ordinals.indices.forall(i => ordinals(i) == i)

  /** The STRUCT type with the fields of a STRUCT or OBJECT type, whose values are the same rows. */
  private def toStructType(dataType: DataType): StructType = dataType match {
    case s: StructType => s
    case SqlObjectType(fields) => StructType(fields)
  }

  /**
   * Whether a valid cast of `from` to `to` returns its input: the types have the same structure,
   * or one is an OBJECT and the other an OBJECT or STRUCT, and the cast does not reorder or convert
   * the values. They can differ in names, in metadata, and in attributes that become nullable.
   */
  private def returnsInput(from: DataType, to: DataType): Boolean = (from, to) match {
    case (StructType(_), StructType(_)) => equalsExceptFieldNames(from, to)
    case (StructLike(fromFields), StructLike(toFields)) =>
      fromFields.length == toFields.length && inSameOrder(sourceOrdinals(from, to)) &&
        fromFields.zip(toFields).forall { case (f, t) =>
          resolvableNullability(f.nullable, t.nullable) && returnsInput(f.dataType, t.dataType)
        }
    case _ => equalsExceptFieldNames(from, to)
  }

  /** Like `equalsStructurally`, but also ignores the names of STRUCT fields inside of an OBJECT. */
  private def equalsExceptFieldNames(from: DataType, to: DataType): Boolean =
    DataType.equalsStructurally(from, to) ||
      DataType.equalsIgnoreFieldMetadata(withFieldNames(from, to), to)

  /**
   * Whether a cast that stores a value of type `from` in a table column of type `to` is valid.
   * Such a cast also turns a FILE of any mode into the FILE EXTERNAL of the column, which an
   * explicit cast does not: the value does not change, and the file becomes external to the
   * table that stores it.
   *
   * Table resolvers must tag inserted casts with BY_TABLE_INSERTION. `checkInputDataTypes`
   * uses that tag to reject implicit UUID conversions before calling this method, even in
   * LEGACY mode.
   */
  private def canCastForTableInsertion(
      from: DataType,
      to: DataType,
      canCast: (DataType, DataType) => Boolean): Boolean = {
    canCast(from, to) ||
      (to.existsRecursively(_.isInstanceOf[FileType]) &&
        canCast(from, to.transformRecursively { case _: FileType => FileType() }))
  }

  /**
   * The types `from` and `to` of a cast with a STRUCT for each OBJECT, and with the source fields
   * in the order of the target. If `canCastMatchingObjects` matches the attributes, the cast is
   * valid if one between these types is, and a TRY_CAST can return NULL if one between them can.
   * An assignment matches the attributes of an OBJECT only with another OBJECT that has the same
   * names in the same order.
   */
  private def objectsToStructs(from: DataType, to: DataType): (DataType, DataType) =
    (from, to) match {
      case CastFields(fields) =>
        val (fromFields, toFields) = fields.map { case (f, t) =>
          val (fromType, toType) = objectsToStructs(f.dataType, t.dataType)
          (f.copy(dataType = fromType), t.copy(dataType = toType))
        }.unzip
        (StructType(fromFields), StructType(toFields))
      case (ArrayType(fromType, fn), ArrayType(toType, tn)) =>
        val (fromElement, toElement) = objectsToStructs(fromType, toType)
        (ArrayType(fromElement, fn), ArrayType(toElement, tn))
      case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
        val (fromKeyType, toKeyType) = objectsToStructs(fromKey, toKey)
        val (fromValueType, toValueType) = objectsToStructs(fromValue, toValue)
        (MapType(fromKeyType, fromValueType, fn), MapType(toKeyType, toValueType, tn))
      case _ => (from, to)
    }

  /** The path of the first attribute in `to` that ADD FIELDS adds although it is NOT NULL. */
  private def findNotNullAddedField(
      from: DataType,
      to: DataType,
      caseSensitive: Boolean): Option[Seq[String]] = {
    def find(from: DataType, to: DataType, name: String): Option[Seq[String]] =
      findNotNullAddedField(from, to, caseSensitive).map(name +: _)
    (from, to) match {
      case (StructLike(fromFields), SqlObjectType(toFields)) =>
        attributeOrdinals(fromFields, toFields, caseSensitive, addFields = true).flatMap {
          _.zip(toFields).flatMap {
            case (i, t) if i < 0 => Option.when(!t.nullable)(Seq(t.name))
            case (i, t) => find(fromFields(i).dataType, t.dataType, t.name)
          }.headOption
        }
      case (StructLike(fromFields), StructType(toFields)) if fromFields.length == toFields.length =>
        fromFields.zip(toFields).flatMap { case (f, t) =>
          find(f.dataType, t.dataType, t.name)
        }.headOption
      case (ArrayType(fromType, _), ArrayType(toType, _)) => find(fromType, toType, "element")
      case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
        find(fromKey, toKey, "key").orElse(find(fromValue, toValue, "value"))
      case _ => None
    }
  }

  /**
   * The source type of a cast from `from` to `to` with RENAME FIELDS: each STRUCT or OBJECT has the
   * kind and the field names of its target, so a user CAST by name matches the fields by position.
   * The values are the same rows. A value that only gets other names then has the type of its
   * target, so the cast does not copy it. If the numbers of fields differ, the type stays, and the
   * cast is not valid.
   */
  private def renameFields(from: DataType, to: DataType): DataType = (from, to) match {
    case (StructLike(fromFields), StructLike(toFields)) if fromFields.length == toFields.length =>
      val fields = fromFields.zip(toFields).map { case (f, t) =>
        f.copy(name = t.name, dataType = renameFields(f.dataType, t.dataType))
      }
      if (to.isInstanceOf[SqlObjectType]) SqlObjectType(fields) else StructType(fields)
    case (ArrayType(fromType, containsNull), ArrayType(toType, _)) =>
      ArrayType(renameFields(fromType, toType), containsNull)
    case (MapType(fromKey, fromValue, containsNull), MapType(toKey, toValue, _)) =>
      MapType(renameFields(fromKey, toKey), renameFields(fromValue, toValue), containsNull)
    case _ => from
  }

  /**
   * The first OBJECT in `to` for which `p` is true, as its path, the type of its source, and its
   * own type. As for RENAME FIELDS, the source is found by position. The arguments of `p` are the
   * path, which is empty for `to` itself, and the fields of the source and of the OBJECT.
   */
  private def findRenamedObject(from: DataType, to: DataType, path: Seq[String] = Nil)(
      p: (Seq[String], Array[StructField], Array[StructField]) => Boolean)
    : Option[(Seq[String], DataType, DataType)] = {
    def find(from: DataType, to: DataType, name: String) =
      findRenamedObject(from, to, path :+ name)(p)
    (from, to) match {
      case (StructLike(fromFields), SqlObjectType(toFields)) if p(path, fromFields, toFields) =>
        Some((path, from, to))
      case (StructLike(fromFields), StructLike(toFields)) =>
        fromFields.zip(toFields).flatMap { case (f, t) =>
          find(f.dataType, t.dataType, t.name)
        }.headOption
      case (ArrayType(fromType, _), ArrayType(toType, _)) => find(fromType, toType, "element")
      case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
        find(fromKey, toKey, "key").orElse(find(fromValue, toValue, "value"))
      case _ => None
    }
  }

  /**
   * Whether an assignment to a declared type `to`, or a user CAST to it, accepts a value of type
   * `from`. Both convert an OBJECT to another OBJECT whose attributes have the same names, if a
   * STRUCT with these fields could be cast. An assignment needs them in the same order, too. Only a
   * user CAST, for which `byUser` is true, reorders the attributes by name, converts a STRUCT to an
   * OBJECT in the same way, and converts an OBJECT to a STRUCT by position, whatever the names are.
   * The cast of a column to the type stored for a view ([[BY_VIEW_SCHEMA]]) counts as a user CAST,
   * except the up-cast of a view that accepts only up-casts, such as one WITH SCHEMA BINDING or a
   * metric-view dimension: `canUpCastForView` checks it with `byUser` false, so it needs the same
   * attribute names in the same order and does not convert between STRUCT and OBJECT.
   * With `addFields`, each OBJECT in `to` can have attributes that `from` does not have, if they
   * are nullable.
   */
  private def canCastMatchingObjects(
      from: DataType,
      to: DataType,
      caseSensitive: Boolean,
      byUser: Boolean,
      canCast: (DataType, DataType) => Boolean,
      addFields: Boolean = false): Boolean = {
    def objectsMatch(from: DataType, to: DataType): Boolean = (from, to) match {
      case (StructLike(fromFields), SqlObjectType(toFields))
          if byUser || from.isInstanceOf[SqlObjectType] =>
        attributeOrdinals(fromFields, toFields, caseSensitive, addFields).exists { ordinals =>
          (byUser || inSameOrder(ordinals)) && ordinals.zip(toFields).forall { case (i, t) =>
            i < 0 || objectsMatch(fromFields(i).dataType, t.dataType)
          }
        }
      case (StructLike(fromFields), StructType(toFields))
          if byUser || from.isInstanceOf[StructType] =>
        fromFields.length == toFields.length && fromFields.zip(toFields).forall { case (f, t) =>
          objectsMatch(f.dataType, t.dataType)
        }
      case (ArrayType(fromType, _), ArrayType(toType, _)) => objectsMatch(fromType, toType)
      case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
        objectsMatch(fromKey, toKey) && objectsMatch(fromValue, toValue)
      // Only a user CAST converts between STRUCT and OBJECT.
      case (StructLike(_), StructLike(_)) => false
      // `canCastAsStructs` checks the other types. TRY_CAST has other rules for them inside of a
      // STRUCT, e.g. for INT to BINARY, so they cannot be checked on their own.
      case _ => true
    }

    def canCastAsStructs: Boolean = {
      val (fromType, toType) = objectsToStructs(from, to)
      canCast(fromType, toType)
    }

    canCast(from, to) ||
      (containsObject(from, to) && objectsMatch(from, to) && canCastAsStructs)
  }

  /**
   * Whether a view that only accepts up-casts can read a column of type `from` as `to`: the
   * attributes of each OBJECT have the same names in the same order, and up-casts convert their
   * values.
   */
  private[sql] def canUpCastForView(
      from: DataType,
      to: DataType,
      caseSensitive: Boolean): Boolean =
    canCastMatchingObjects(from, to, caseSensitive, byUser = false, canUpCast)

  private def containsObject(from: DataType, to: DataType): Boolean =
    Seq(from, to).exists(_.existsRecursively(_.isInstanceOf[SqlObjectType]))

  /**
   * Returns `newChild`, which replaces the child of `cast`, with the STRUCT field names of the old
   * child if the cast matches these names, as only a user CAST or the cast of a view's column from
   * a STRUCT to an OBJECT does, also a nested one. With RENAME FIELDS, the STRUCTs that count are
   * those which the cast pairs by position with an OBJECT, as it checks that a nested one is not
   * reordered. The branches of a UNION can have STRUCTs with other field names, as only the names
   * of the first branch count. The optimizer replaces a column of the UNION by the one of a branch,
   * and the cast must not see its names. This includes STRUCTs inside of an OBJECT, which can be
   * built above the UNION.
   *
   * The names are kept by a cast to the type of the new child with other STRUCT field names, so it
   * returns its input. It has the tags of a user CAST, as a cast without a tag only converts
   * between OBJECT types whose field names are all the same, also inside of them, while the type
   * check of a user CAST pairs the attributes of an OBJECT by name and the fields of a STRUCT by
   * position. The names of the OBJECT attributes are the same, so they are compared exactly. It
   * uses the LEGACY mode, which is valid for any such type. An ANSI cast is not if a VARIANT field
   * is NOT NULL.
   */
  private def keepFieldNames(cast: Cast, newChild: Expression): Expression = {
    lazy val dataType = withFieldNames(newChild.dataType, cast.child.dataType)
    if (cast.dataType.existsRecursively(_.isInstanceOf[SqlObjectType]) &&
        // This comes first, as a canonicalized plan must not compute the rest.
        !haveSameShape(cast.child, newChild) &&
        cast.child.resolved && newChild.resolved &&
        readsFieldNames(cast.child.dataType, cast.dataType, cast.renamesFields) &&
        // The types differ in STRUCT field names, and in nothing else but nullability and metadata.
        dataType != newChild.dataType &&
        DataType.equalsIgnoreFieldMetadata(dataType.asNullable, cast.child.dataType.asNullable) &&
        cast.resolved) {
      val withNames = Cast(newChild, dataType, cast.timeZoneId, EvalMode.LEGACY)
      withNames.setTagValue(USER_SPECIFIED_CAST, ())
      withNames.setTagValue(OBJECT_CASE_SENSITIVE, true)
      withNames
    } else {
      newChild
    }
  }

  /**
   * Whether two expressions are the same except for attributes and lambda variables, which only
   * need the same type. This is so if the canonicalization of a plan only changes the IDs of
   * attributes. It compares all constructor arguments, so also those that are not children, such as
   * the plan of a subquery, the ordinal of a GetStructField or the schema of a JsonToStructs.
   *
   * This must not compute `resolved` or a type that depends on it: the type check depends on the
   * session and can throw, and a lookup in the cache canonicalizes the cached plans of all
   * sessions.
   */
  private def haveSameShape(left: Any, right: Any): Boolean = (left, right) match {
    case (l: AnyRef, r: AnyRef) if l eq r => true
    case (_: ExprId, _: ExprId) => true
    case (l: AttributeReference, r: AttributeReference) => l.dataType == r.dataType
    case (l: NamedLambdaVariable, r: NamedLambdaVariable) => l.dataType == r.dataType
    case (_: Literal, _: Literal) | (_: DataType, _: DataType) => left == right
    case (l: Iterable[_], r: Iterable[_]) =>
      l.size == r.size && l.zip(r).forall { case (a, b) => haveSameShape(a, b) }
    case (l: Product, r: Product) =>
      l.getClass == r.getClass && haveSameShape(l.productIterator.toSeq, r.productIterator.toSeq)
    case _ => left == right
  }

  /**
   * Whether a valid cast of `from` to `to` matches the field names of a STRUCT in `from` with those
   * of an OBJECT. RENAME FIELDS, for which `byPosition` is true, pairs the attributes of every
   * OBJECT by position, and reads the names of a nested STRUCT to reject a reordered one.
   */
  private def readsFieldNames(from: DataType, to: DataType, byPosition: Boolean): Boolean = {
    def reads(from: DataType, to: DataType): Boolean = (from, to) match {
      case (_: StructType, _: SqlObjectType) => true
      case (StructLike(fromFields), StructLike(toFields)) if byPosition =>
        fromFields.zip(toFields).exists { case (f, t) => reads(f.dataType, t.dataType) }
      case CastFields(fields) =>
        fields.exists { case (f, t) => reads(f.dataType, t.dataType) }
      case (ArrayType(fromType, _), ArrayType(toType, _)) => reads(fromType, toType)
      case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
        reads(fromKey, toKey) || reads(fromValue, toValue)
      case _ => false
    }
    reads(from, to)
  }

  /**
   * Returns `dataType` with the STRUCT field names of `names`, also inside of an OBJECT, where the
   * types have the same structure. The names of OBJECT attributes and the nullability stay.
   */
  private def withFieldNames(dataType: DataType, names: DataType): DataType =
    (dataType, names) match {
      case (StructType(fields), StructType(namedFields)) if fields.length == namedFields.length =>
        StructType(fields.zip(namedFields).map { case (f, n) =>
          f.copy(name = n.name, dataType = withFieldNames(f.dataType, n.dataType))
        })
      case (SqlObjectType(fields), SqlObjectType(namedFields))
          if fields.length == namedFields.length =>
        SqlObjectType(fields.zip(namedFields).map { case (f, n) =>
          f.copy(dataType = withFieldNames(f.dataType, n.dataType))
        })
      case (ArrayType(element, containsNull), ArrayType(namedElement, _)) =>
        ArrayType(withFieldNames(element, namedElement), containsNull)
      case (MapType(key, value, containsNull), MapType(namedKey, namedValue, _)) =>
        MapType(withFieldNames(key, namedKey), withFieldNames(value, namedValue), containsNull)
      case _ => dataType
    }

  /**
   * A tag to decide if a CAST is specified by user.
   */
  val USER_SPECIFIED_CAST = new TreeNodeTag[Unit]("user_specified_cast")

  /**
   * Set on the canonicalized form of a cast to a type with NOT NULL nested values: the cast it
   * comes from, which decides whether it is resolved. A canonicalized attribute is nullable, and
   * that can make a nested value of the child nullable where the type of the cast is NOT NULL.
   * Making this type nullable instead would be wrong: the nullability of a field decides whether
   * TRY_CAST returns NULL for the field or for the whole value.
   *
   * Canonicalization must not compute `resolved` itself. The type check depends on the session
   * and can throw, and a lookup in the cache canonicalizes the cached plans of all sessions.
   */
  private val CANONICALIZED_FROM = TreeNodeTag[Cast]("canonicalized_from")

  /**
   * Marks a user CAST that `ApplyDefaultCollation` rebuilt without [[USER_SPECIFIED_CAST]], so it
   * is still told apart from a cast the analyzer added.
   */
  val RECOLORED_USER_CAST = new TreeNodeTag[Unit]("recolored_user_cast")

  /**
   * Marks a cast built by a type-name function, without changing its naming or collation.
   * FileCastCoercion uses this tag to recognize explicit function casts of FILE values.
   */
  val FUNCTION_CAST = new TreeNodeTag[Unit]("function_cast")

  /**
   * Returns true iff we can cast `from` type to `to` type.
   */
  def canCast(from: DataType, to: DataType): Boolean = (from, to) match {
    case (fromType, toType) if fromType == toType => true

    case (NullType, _) => true

    case (UuidType, _: StringType) | (_: StringType, UuidType) => true
    case (UuidType, VariantType) | (VariantType, UuidType) =>
      variant.VariantGet.checkDataType(UuidType)
    case (UuidType, _) | (_, UuidType) => false

    // Geospatial types cannot be cast to/from other data types.
    case (fromType, toType) if isGeoSpatialType(fromType) != isGeoSpatialType(toType) => false

    // A cast of a FILE to STRING or BINARY reads its bytes, so `Cast` does not accept it: only a
    // cast that the user wrote reads, and FileCastCoercion rewrites it to a cast of the bytes. This
    // keeps implicit coercion and store assignment from reading files.
    case (fromType, _: StringType) if fromType.existsRecursively(_.isInstanceOf[FileType]) =>
      false
    case (_, _: StringType) => true

    case (_: StringType, BinaryType) => true
    case (_: IntegralType, BinaryType) => true

    case (_: StringType, BooleanType) => true
    case (DateType, BooleanType) => true
    case (TimestampType, BooleanType) => true
    case (_: NumericType, BooleanType) => true

    case (_: StringType, TimestampType) => true
    case (BooleanType, TimestampType) => true
    case (DateType, TimestampType) => true
    case (_: NumericType, TimestampType) => true
    case (TimestampNTZType, TimestampType) => true

    case (_: StringType, TimestampNTZType) => true
    case (DateType, TimestampNTZType) => true
    case (TimestampType, TimestampNTZType) => true

    case (_: StringType, _: AnyTimestampNanoType) => true

    // Casts between timestamp types where at least one side is a nanosecond type are allowed for
    // every micro/nanos and nanos/nanos combination, across both time-zone families. Precision 6 is
    // the micro family member (TIMESTAMP_LTZ(6) = TIMESTAMP, TIMESTAMP_NTZ(6) = TIMESTAMP_NTZ),
    // matched here via AnyTimestampType; the all-micro TIMESTAMP <-> TIMESTAMP_NTZ pair is above.
    case (_: AnyTimestampNanoType, _: AnyTimestampNanoType) => true
    case (t, _: AnyTimestampNanoType) if AnyTimestampType.acceptsType(t) => true
    case (_: AnyTimestampNanoType, t) if AnyTimestampType.acceptsType(t) => true

    case (DateType, _: TimestampLTZNanosType) => true
    case (_: TimestampLTZNanosType, DateType) => true
    case (DateType, _: TimestampNTZNanosType) => true
    case (_: TimestampNTZNanosType, DateType) => true

    case (_: StringType, DateType) => true
    case (_: StringType, _: TimeType) => true
    case (TimestampType, DateType) => true
    case (TimestampNTZType, DateType) => true

    case (_: TimeType, _: DecimalType) => true

    case (_: StringType, CalendarIntervalType) => true
    case (_: StringType, _: DayTimeIntervalType) => true
    case (_: StringType, _: YearMonthIntervalType) => true
    case (_: IntegralType, DayTimeIntervalType(s, e)) if s == e => true
    case (_: IntegralType, YearMonthIntervalType(s, e)) if s == e => true

    case (_: DayTimeIntervalType, _: DayTimeIntervalType) => true
    case (_: YearMonthIntervalType, _: YearMonthIntervalType) => true
    case (_: AnsiIntervalType, _: IntegralType | _: DecimalType) => true
    case (_: IntegralType | _: DecimalType, _: AnsiIntervalType) => true

    case (_: StringType, _: NumericType) => true
    case (BooleanType, _: NumericType) => true
    case (DateType, _: NumericType) => true
    case (TimestampType, _: NumericType) => true
    case (_: NumericType, _: NumericType) => true

    case (VariantType, _) =>
      !variantFileInNotNullSlot(to) && variant.VariantGet.checkDataType(to, allowFileType = true) &&
        !variantCastTargetRejected(to)
    // Structs and Maps can't be cast to Variants since the Variant spec does not yet contain
    // lossless equivalents for these types. The `to_variant_object` expression can be used instead
    // to convert data of these types to Variant Objects.
    case (_, VariantType) => variant.VariantGet.checkDataType(from, allowStructsAndMaps = false)

    case (_: TimeType, _: TimeType) => true
    case (_: TimeType, _: IntegralType) => true

    // TIME(p) <-> TIMESTAMP_NTZ(q) / TIMESTAMP_LTZ(q), q in [6, 9] (precision 6 is the micro
    // TimestampNTZType / TimestampType, [7, 9] is TimestampNTZNanosType / TimestampLTZNanosType).
    case (_: TimeType, TimestampNTZType) => true
    case (TimestampNTZType, _: TimeType) => true
    case (_: TimeType, _: TimestampNTZNanosType) => true
    case (_: TimestampNTZNanosType, _: TimeType) => true
    case (_: TimeType, TimestampType) => true
    case (TimestampType, _: TimeType) => true
    case (_: TimeType, _: TimestampLTZNanosType) => true
    case (_: TimestampLTZNanosType, _: TimeType) => true

    case (ArrayType(fromType, fn), ArrayType(toType, tn)) =>
      canCast(fromType, toType) &&
        resolvableNullability(fn || forceNullable(fromType, toType), tn)

    case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
      !castsToFile(fromKey, toKey) &&
        canCast(fromKey, toKey) &&
        (!forceNullable(fromKey, toKey)) &&
        canCast(fromValue, toValue) &&
        resolvableNullability(fn || forceNullable(fromValue, toValue), tn)

    case (StructType(fromFields), StructType(toFields)) =>
      fromFields.length == toFields.length &&
        fromFields.zip(toFields).forall {
          case (fromField, toField) =>
            canCast(fromField.dataType, toField.dataType) &&
              resolvableNullability(
                fromField.nullable || forceNullable(fromField.dataType, toField.dataType),
                toField.nullable)
        }

    // Other casts from or to OBJECT types need a tag, see `canCastMatchingObjects`.
    case (from: SqlObjectType, to: SqlObjectType) => UpCastRule.canUpCastObject(from, to)

    case (udt1: UserDefinedType[_], udt2: UserDefinedType[_]) if udt2.acceptsType(udt1) => true
    // A FILE casts to a FILE of unknown mode: the value does not change.
    case (_: FileType, FileType(FileTypeMode.UNKNOWN)) => true
    // A struct of the FILE fields casts to a FILE of unknown mode.
    case (s: StructType, FileType(FileTypeMode.UNKNOWN)) => canCastToFileType(s, canCast)

    // Casts from concrete GEOGRAPHY(srid) to mixed GEOGRAPHY(ANY) is allowed.
    case (gt1: GeographyType, gt2: GeographyType) if !gt1.isMixedSrid && gt2.isMixedSrid =>
      true
    // Casting from GEOGRAPHY to GEOMETRY with the same SRID is allowed.
    case (geog: GeographyType, geom: GeometryType) if geog.srid == geom.srid =>
      true
    // Casts from concrete GEOMETRY(srid) to mixed GEOMETRY(ANY) is allowed.
    case (gt1: GeometryType, gt2: GeometryType) if !gt1.isMixedSrid && gt2.isMixedSrid =>
      true
    // Casting from GEOMETRY to GEOGRAPHY with the same SRID is allowed.
    case (geom: GeometryType, geog: GeographyType) if geom.srid == geog.srid =>
      true

    case _ => false
  }

  /**
   * Whether a struct casts to a FILE. It must have the fields of [[FileType.PUBLIC_FIELDS]], in
   * that order, with names matched by the resolver and types that `canCastField` casts to the
   * types of the FILE fields. The internal `inline` field cannot be set this way.
   */
  private def canCastToFileType(
      from: StructType,
      canCastField: (DataType, DataType) => Boolean): Boolean = {
    val resolver = SQLConf.get.resolver
    from.fields.length == FileType.PUBLIC_FIELDS.length &&
      from.fields.zip(FileType.PUBLIC_FIELDS).forall { case (fromField, fileField) =>
        resolver(fromField.name, fileField.name) &&
          canCastField(fromField.dataType, fileField.dataType)
      }
  }

  /**
   * Return true if we need to use the `timeZone` information casting `from` type to `to` type.
   * The patterns matched reflect the current implementation in the Cast node and must stay in sync
   * with it: a conversion needs the session time zone exactly when its `castTo*` / `castTo*Code`
   * path reads `zoneId`. This is principally the string/date casts of the LTZ timestamp families
   * (TIMESTAMP and TIMESTAMP_LTZ(p)), the cross-family TIMESTAMP_LTZ <-> TIMESTAMP_NTZ conversions
   * (micro and nanosecond), TIME -> TIMESTAMP_NTZ (whose date fields come from CURRENT_DATE), and
   * both directions of TIME <-> TIMESTAMP_LTZ (the LTZ value is an absolute instant, so extracting
   * its time-of-day and attaching CURRENT_DATE to a TIME both depend on the session time zone).
   * A cast to STRING is zone-dependent whenever one of those timestamps, or a VARIANT, appears
   * anywhere in the source type, including under ARRAY/MAP/STRUCT.
   */
  def needsTimeZone(from: DataType, to: DataType): Boolean = (from, to) match {
    case (VariantType, _) => true
    case (_: StringType, TimestampType) => true
    case (TimestampType, _: StringType) => true
    case (DateType, TimestampType) => true
    case (TimestampType, DateType) => true
    case (TimestampType, TimestampNTZType) => true
    case (TimestampNTZType, TimestampType) => true
    // Cross-family nanosecond casts convert between an absolute instant (LTZ) and a wall-clock
    // local date-time (NTZ), so they depend on the session time zone, mirroring the micro
    // TIMESTAMP <-> TIMESTAMP_NTZ pair above. This includes the mixed micro/nanos cases where one
    // side is the precision-6 micro family member (TIMESTAMP / TIMESTAMP_NTZ).
    case (_: TimestampLTZNanosType, _: TimestampNTZNanosType) => true
    case (_: TimestampNTZNanosType, _: TimestampLTZNanosType) => true
    case (TimestampType, _: TimestampNTZNanosType) => true
    case (_: TimestampNTZNanosType, TimestampType) => true
    case (TimestampNTZType, _: TimestampLTZNanosType) => true
    case (_: TimestampLTZNanosType, TimestampNTZType) => true
    // NTZ string is zone-independent (mirroring micro TIMESTAMP_NTZ, which is not listed); only
    // the LTZ string parse/render depends on the session time zone.
    case (_: StringType, _: TimestampLTZNanosType) => true
    case (_: TimestampLTZNanosType, _: StringType) => true
    // Only the LTZ directions are zone-sensitive; the NTZ DATE casts use a fixed UTC grid,
    // mirroring micro TIMESTAMP_NTZ<->DATE which is intentionally absent here.
    case (DateType, _: TimestampLTZNanosType) => true
    case (_: TimestampLTZNanosType, DateType) => true
    // TIME -> TIMESTAMP_NTZ fills the date fields from CURRENT_DATE, which is resolved in the
    // session time zone. The reverse (TIMESTAMP_NTZ -> TIME) extracts the UTC wall-clock
    // time-of-day and is intentionally zone-independent, so it is absent here.
    case (_: TimeType, TimestampNTZType) => true
    case (_: TimeType, _: TimestampNTZNanosType) => true
    // TIME <-> TIMESTAMP_LTZ depends on the session time zone in both directions: the LTZ value is
    // an absolute instant, so its time-of-day is the local wall clock observed in the session zone,
    // and TIME -> TIMESTAMP_LTZ attaches CURRENT_DATE (resolved in the session zone) and converts
    // the resulting local date-time to an instant in that zone.
    case (_: TimeType, TimestampType) => true
    case (TimestampType, _: TimeType) => true
    case (_: TimeType, _: TimestampLTZNanosType) => true
    case (_: TimestampLTZNanosType, _: TimeType) => true
    case (ArrayType(fromType, _), ArrayType(toType, _)) => needsTimeZone(fromType, toType)
    case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
      needsTimeZone(fromKey, toKey) || needsTimeZone(fromValue, toValue)
    case CastFields(fields) =>
      fields.exists { case (fromField, toField) =>
        needsTimeZone(fromField.dataType, toField.dataType)
      }
    // A struct casts to a FILE field by field, as to a struct of the public FILE fields.
    case (s: StructType, _: FileType) => needsTimeZone(s, StructType(FileType.PUBLIC_FIELDS))
    // `castToString` recurses into ARRAY/MAP/STRUCT and formats each LTZ or VARIANT leaf with
    // `zoneId`, while the complex-to-complex cases above only match a target of the same shape.
    case (from, _: StringType) => from.existsRecursively(needsTimeZoneToString)
    case _ => false
  }

  /**
   * Whether this type node reads the session time zone when rendered as a string.
   * ARRAY/MAP/STRUCT nodes return false; the caller uses `existsRecursively` to inspect
   * nested types, while Python UDTs recursively check their `sqlType`.
   *
   * Only the LTZ families and VARIANT (which can hold a TIMESTAMP) carry an absolute instant that
   * has to be localized; TIMESTAMP_NTZ, DATE and TIME render on a fixed grid.
   */
  private def needsTimeZoneToString(dt: DataType): Boolean = dt match {
    case TimestampType | _: TimestampLTZNanosType | VariantType => true
    // A Python UDT renders through its `sqlType`; a Scala UDT through its `stringifyValue`.
    case pudt: PythonUserDefinedType => pudt.sqlType.existsRecursively(needsTimeZoneToString)
    case _ => false
  }

  /**
   * Returns true for a cast from `TIME(p)` to `TIMESTAMP_NTZ(q)` (q in [6, 9]). Such casts derive
   * their date fields from `CURRENT_DATE`, so they are stabilized within a query by
   * [[org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime]], which scans `CAST` nodes and
   * uses this predicate on the resolved plan.
   */
  def isTimeToTimestampNTZ(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: TimeType, _: TimestampNTZType) => true
    case (_: TimeType, _: TimestampNTZNanosType) => true
    case _ => false
  }

  /**
   * Returns true for a cast from `TIME(p)` to `TIMESTAMP_LTZ(q)` (q in [6, 9]; q=6 is the micro
   * `TimestampType`, [7, 9] is `TimestampLTZNanosType`). Like the NTZ counterpart, such casts
   * derive their date fields from `CURRENT_DATE`, so they are stabilized within a query by
   * [[org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime]], which scans `CAST` nodes and
   * uses this predicate on the resolved plan.
   */
  def isTimeToTimestampLTZ(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: TimeType, TimestampType) => true
    case (_: TimeType, _: TimestampLTZNanosType) => true
    case _ => false
  }

  /**
   * Returns true iff we can safely up-cast the `from` type to `to` type without any truncating or
   * precision lose or possible runtime failures. For example, long -> int, string -> int are not
   * up-cast. Some up-casts can still fail at runtime, also inside an array, map or struct: a DATE
   * far from the epoch cast to a timestamp type, a conversion between the TIMESTAMP and
   * TIMESTAMP_NTZ families, at any fractional-second precision, near an end of their range, see
   * `tryUpCastCanOverflow`, and a map up-cast whose key cast can merge distinct keys, e.g.
   * MAP<BIGINT, INT> to MAP<DOUBLE, INT>, on a duplicate map key under
   * `spark.sql.mapKeyDedupPolicy`, see `containsMapCastThatMayFailOnDuplicateKey`.
   */
  def canUpCast(from: DataType, to: DataType): Boolean = UpCastRule.canUpCast(from, to)

  /**
   * Returns true iff it is safe to provide a default value of `from` type typically defined in the
   * data source metadata to the `to` type typically in the read schema of a query.
   */
  def canAssignDefaultValue(from: DataType, to: DataType): Boolean = {
    def isVariantStruct(st: StructType): Boolean = {
      st.fields.length > 0 && st.fields.forall(_.metadata.contains("__VARIANT_METADATA_KEY"))
    }
    (from, to) match {
      case (s1: StructType, s2: StructType) =>
        s1.length == s2.length && s1.fields.zip(s2.fields).forall {
          case (f1, f2) => resolvableNullability(f1.nullable, f2.nullable) &&
            canAssignDefaultValue(f1.dataType, f2.dataType)
        }
      case (o1: SqlObjectType, o2: SqlObjectType) =>
        val resolver = SQLConf.get.resolver
        o1.fields.length == o2.fields.length && o1.fields.zip(o2.fields).forall {
          case (f1, f2) => resolver(f1.name, f2.name) &&
            resolvableNullability(f1.nullable, f2.nullable) &&
            canAssignDefaultValue(f1.dataType, f2.dataType)
        }
      case (ArrayType(fromType, fn), ArrayType(toType, tn)) =>
        resolvableNullability(fn, tn) && canAssignDefaultValue(fromType, toType)
      case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
        resolvableNullability(fn, tn) && canAssignDefaultValue(fromKey, toKey) &&
          canAssignDefaultValue(fromValue, toValue)
      // A VARIANT field can be read as StructType due to shredding.
      case (VariantType, s: StructType) => isVariantStruct(s)
      case _ => canUpCast(from, to)
    }
  }

  /**
   * Returns true iff we can cast the `from` type to `to` type as per the ANSI SQL.
   * In practice, the behavior is mostly the same as PostgreSQL. It disallows certain unreasonable
   * type conversions such as converting `string` to `int` or `double` to `boolean`.
   */
  def canANSIStoreAssign(from: DataType, to: DataType): Boolean = (from, to) match {
    case _ if from == to => true
    case (NullType, _) => true
    case (UuidType, _) | (_, UuidType) => false
    case (_: NumericType, _: NumericType) => true
    case (_: AtomicType, _: StringType) => true
    case (_: CalendarIntervalType, _: StringType) => true
    // SPARK-57303: block lossy narrowing across the whole timestamp family (LTZ/NTZ, micros and
    // nanos, including the cross-family LTZ <-> NTZ pairs) so store assignment never silently drops
    // sub-microsecond digits. Lossless widening, equal precision, and DATE <-> timestamp (DATE has
    // no fractional precision, so it never matches here) all fall through to the
    // CalendarDatetimeType arm below, mirroring the micro TIMESTAMP <-> TIMESTAMP_NTZ behavior.
    case (f, t) if TimestampFamily.fractionalPrecision(f)
        .exists(fp => TimestampFamily.fractionalPrecision(t).exists(fp > _)) => false
    // SPARK-57585: widening a TIME(p) to a larger precision is lossless and allowed as a silent
    // store assignment, while narrowing (e.g. TIME(6) -> TIME(3)) drops fractional-seconds digits
    // and stays explicit-CAST-only. Equal precision is handled by the `from == to` short-circuit.
    case (f: TimeType, t: TimeType) => f.precision <= t.precision
    // Only date-bearing datetime types (DATE and timestamps) store-assign across types; TIME has
    // no calendar date and requires an explicit CAST to or from timestamps.
    case (_: CalendarDatetimeType, _: CalendarDatetimeType) => true

    case (ArrayType(fromType, fn), ArrayType(toType, tn)) =>
      resolvableNullability(fn, tn) && canANSIStoreAssign(fromType, toType)

    case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
      resolvableNullability(fn, tn) && canANSIStoreAssign(fromKey, toKey) &&
        canANSIStoreAssign(fromValue, toValue)

    case (StructType(fromFields), StructType(toFields)) =>
      fromFields.length == toFields.length &&
        fromFields.zip(toFields).forall {
          case (f1, f2) =>
            resolvableNullability(f1.nullable, f2.nullable) &&
              canANSIStoreAssign(f1.dataType, f2.dataType)
        }

    case _ => false
  }

  def canNullSafeCastToDecimal(from: DataType, to: DecimalType): Boolean = from match {
    case from: BooleanType if to.isWiderThan(DecimalType.BooleanDecimal) => true
    case from: NumericType if to.isWiderThan(from) => true
    case from: DecimalType =>
      // truncating or precision lose
      (to.precision - to.scale) > (from.precision - from.scale)
    case _ => false  // overflow
  }

  /**
   * Returns `true` if casting non-nullable values from `from` type to `to` type
   * may return null. Note that the caller side should take care of input nullability
   * first and only call this method if the input is not nullable.
   */
  def forceNullable(from: DataType, to: DataType): Boolean = (from, to) match {
    case (NullType, _) => false // empty array or map case
    case (_, _) if from == to => false
    case (VariantType, _) => true

    case (_: StringType, BinaryType | _: StringType) => false
    case (_: StringType, _) => true
    case (_, _: StringType) => false

    case (TimestampType, ByteType | ShortType | IntegerType) => true
    case (_: TimeType, ByteType | ShortType) => true
    case (FloatType | DoubleType, TimestampType) => true
    case (TimestampType, DateType) => false
    case (_: TimestampLTZNanosType, DateType) => false
    case (_: TimestampNTZNanosType, DateType) => false
    case (_, DateType) => true
    case (DateType, TimestampType) => false
    case (DateType, _: TimestampLTZNanosType) => false
    case (DateType, _: TimestampNTZNanosType) => false
    case (DateType, _) => true
    case (_, CalendarIntervalType) => true

    case (_, to: DecimalType) if !canNullSafeCastToDecimal(from, to) => true
    case (_: FractionalType, _: IntegralType) => true  // NaN, infinity
    case _ => false
  }

  /**
   * Returns true if a LEGACY cast from `from` type to `to` type never fails at runtime. Among
   * numeric, boolean and string types, except to CHAR/VARCHAR, it wraps around or saturates on
   * overflow, or returns null, instead of failing. Returns false for other LEGACY casts, some of
   * which can fail, for example from an interval to a number, from a string to an interval, and
   * to CHAR/VARCHAR. The patterns matched reflect the current implementation in the Cast node and
   * must stay in sync with it.
   */
  def isNoThrowLegacyCast(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: NumericType | BooleanType | _: StringType, _: NumericType | BooleanType) => true
    case _ => isToPlainString(from, to)
  }

  /**
   * Returns true if a cast from `from` type to `to` type in `evalMode` is total, as
   * [[Expression.isTotal]] defines it: it never fails at runtime, and it gives equal results for
   * equal values. The patterns matched reflect the current implementation in the Cast node and
   * must stay in sync with it.
   *
   * A cast of a value with a FLOAT or DOUBLE in it to a type with a STRING or a VARIANT in it is
   * left out whether or not it can fail, as it tells -0.0 from 0.0, which are equal. So is every
   * cast from or to a type with a UDT in it, which renders its value with its own
   * `stringifyValue`, or a Python UDT as its `sqlType`, which can tell apart values that are
   * equal, and the checks here do not look inside it. The target is checked too, defensively,
   * although only a UDT or a NULL can be cast to one.
   *
   * Among the other casts, the result is the union of the ones that can not fail in any eval mode
   * and of the ones that can not fail in `evalMode`, so it does not depend on the order of the
   * checks.
   */
  def isTotalCast(from: DataType, to: DataType, evalMode: EvalMode.Value): Boolean = {
    // Whether a decimal of a negative scale (`spark.sql.legacy.allowNegativeScaleOfDecimal`) is
    // cast from or to.
    val negativeScale = TypeUtils.hasNegativeScale(from) || TypeUtils.hasNegativeScale(to)
    !tellsSignedZeros(from, to) && !hasUserDefinedType(from) && !hasUserDefinedType(to) &&
      (cannotFailInAnyMode(from, to, negativeScale) ||
        cannotFailInMode(from, to, evalMode, negativeScale))
  }

  // Whether the source type has a FLOAT or DOUBLE and the target type a STRING or VARIANT in it,
  // so that the cast may keep the sign of a zero, e.g. -0.0 as '-0.0'. A FILE counts as holding a
  // STRING, as its uri, content_type and checksum are. This is conservative: it does not match
  // the fields of the types.
  private def tellsSignedZeros(from: DataType, to: DataType): Boolean =
    from.existsRecursively(t => t == FloatType || t == DoubleType) &&
      to.existsRecursively(t =>
        t.isInstanceOf[StringType] || t == VariantType || t.isInstanceOf[FileType])

  // `existsRecursively` does not look inside a UDT, so neither does this.
  private def hasUserDefinedType(dt: DataType): Boolean =
    dt.existsRecursively(_.isInstanceOf[UserDefinedType[_]])

  // The casts that can not fail in any eval mode, also in ANSI mode.
  private def cannotFailInAnyMode(
      from: DataType, to: DataType, negativeScale: Boolean): Boolean =
    // A numeric up-cast holds also from or to a decimal of a negative scale, as a widening between
    // decimals never calls `Decimal.toLong`; a change to a negative scale only checks that
    // `spark.sql.legacy.allowNegativeScaleOfDecimal` is on. So does a decimal to a FLOAT or a
    // DOUBLE. The other ones are left out conservatively for a decimal of a negative scale.
    isNumericUpCast(from, to) || isDecimalToFloatOrDouble(from, to) ||
      (!negativeScale && (isTimestampToDate(from, to) || isToPlainString(from, to)))

  // The casts that can not fail in the given eval mode but can in another one: outside ANSI mode,
  // the casts that return NULL, wrap or clamp for a value they can not convert.
  private def cannotFailInMode(
      from: DataType,
      to: DataType,
      evalMode: EvalMode.Value,
      negativeScale: Boolean): Boolean = evalMode match {
    // TRY mode catches the errors of the cast, but not from a string, which runs the LEGACY cast;
    // that one is left out conservatively for a decimal of a negative scale.
    case EvalMode.TRY => !negativeScale || !from.isInstanceOf[StringType]
    // A cast of a date to a timestamp is left out also in LEGACY mode, as converting a date far
    // from the epoch to microseconds overflows there.
    case EvalMode.LEGACY =>
      !negativeScale && (isStringToDatetime(from, to) || isNoThrowLegacyCast(from, to))
    case EvalMode.ANSI => false
  }

  // Only the numeric pairs are taken from `canUpCast`, which also covers e.g. DATE to TIMESTAMP,
  // which can overflow, and casts between complex types. Among the numeric ones, it only takes a
  // decimal to an integral type whose values all fit.
  private def isNumericUpCast(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: NumericType, _: NumericType) => canUpCast(from, to)
    case _ => false
  }

  // `Decimal.toDouble` and `Decimal.toFloat` round through a `BigDecimal`, also for a negative
  // scale, and do not check the range in ANSI mode.
  private def isDecimalToFloatOrDouble(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: DecimalType, FloatType | DoubleType) => true
    case _ => false
  }

  private def isTimestampToDate(from: DataType, to: DataType): Boolean = (from, to) match {
    case (TimestampType | TimestampNTZType, DateType) => true
    case _ => false
  }

  // A CHAR or VARCHAR target checks the length of the string. A string to a STRING of another
  // collation, as `CollationTypeCoercion` adds for an explicit `COLLATE`, keeps the value.
  private def isToPlainString(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: NumericType | BooleanType | _: StringType, s: StringType) =>
      StringHelper.isPlainString(s)
    case _ => false
  }

  // A string to a date or a timestamp does not raise in LEGACY mode: the parsers catch the errors
  // and return None, which becomes NULL. `isNoThrowLegacyCast` does not cover it.
  private def isStringToDatetime(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: StringType, DateType | TimestampType | TimestampNTZType) => true
    case _ => false
  }

  def resolvableNullability(from: Boolean, to: Boolean): Boolean = !from || to

  /**
   * Whether a cast to `to`, which can have nested NOT NULL fields, never returns a NULL in such a
   * field in LEGACY and ANSI mode. `canAnsiCast` is not enough: also in ANSI mode, a cast of STRING
   * to INTERVAL returns NULL for a string that is not an interval, and a cast of DOUBLE to DECIMAL
   * returns NULL for NaN. The cast can still be invalid, in ANSI mode or because the attribute
   * names of an OBJECT, which this does not compare, do not match.
   *
   * The attributes of an OBJECT are paired by name if they can be. RENAME FIELDS pairs them by
   * position, so to decide this for an existing cast, use the method of the cast, which passes the
   * type of its child as the cast pairs the attributes.
   */
  private[catalyst] def neverAddsNestedNull(from: DataType, to: DataType): Boolean = {
    val (fromType, toType) = objectsToStructs(from, to)
    canCast(fromType, toType) &&
      !(from.existsRecursively(_ == VariantType) &&
      SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET))
  }

  /**
   * Returns whether casting map keys from `from` to `to` can turn distinct keys into equal ones,
   * e.g. DOUBLE to INT turns 1.2 and 1.7 into 1, so the cast map has to apply
   * `spark.sql.mapKeyDedupPolicy`. Conservative: returns false only for casts known to be
   * one-to-one. For keys that [[ArrayBasedMapBuilder]] can compare, a false positive costs the
   * duplicate-key check on every map the cast builds while
   * `spark.sql.legacy.castMapAllowDuplicateKeys` is false, keeps a cast holding the map cast out of
   * DSv2 translation, and, through `mayFailOnDuplicateMapKey`, makes a TRY_CAST nullable whose
   * result is the map, or holds it in an array element, map value or struct field declared NOT
   * NULL with every slot around it up to the result declared NOT NULL as well.
   */
  private[sql] def mapKeyCastMayMergeKeys(from: DataType, to: DataType): Boolean =
    (from, to) match {
      case _ if from == to => false
      // Only an empty map has NULL keys, as `forceNullable` notes.
      case (NullType, _) => false
      case (ArrayType(fromElement, _), ArrayType(toElement, _)) =>
        mapKeyCastMayMergeKeys(fromElement, toElement)
      case CastFields(fields) =>
        fields.exists { case (fromField, toField) =>
          mapKeyCastMayMergeKeys(fromField.dataType, toField.dataType)
        }
      // A collation without binary equality makes distinct strings equal, and CHAR/VARCHAR
      // constraints pad or truncate.
      case (_, s: StringType) if !s.supportsBinaryEquality || s.constraint != NoConstraint => true
      // A BINARY value casts to the same bytes.
      case (_: StringType | BooleanType | _: IntegralType | BinaryType, _: StringType) => false
      case (fromType: IntegralType, toType: IntegralType) =>
        fromType.defaultSize > toType.defaultSize
      case (ByteType | ShortType, FloatType | DoubleType) => false
      case (IntegerType | FloatType, DoubleType) => false
      case (fromType @ (_: IntegralType | _: DecimalType), toType: DecimalType) =>
        !toType.isWiderThan(fromType)
      case (BooleanType, _: IntegralType | FloatType | DoubleType) => false
      // A day-time interval ending in SECOND keeps the microseconds as they are.
      case (_: DayTimeIntervalType, to: DayTimeIntervalType)
          if to.endField == DayTimeIntervalType.SECOND => false
      // A year-month interval ending in MONTH keeps the months as they are.
      case (_: YearMonthIntervalType, to: YearMonthIntervalType)
          if to.endField == YearMonthIntervalType.MONTH => false
      // A double has 15 significant decimal digits, so decimals of at most 15 digits convert to
      // distinct doubles. A negative scale, which `spark.sql.legacy.allowNegativeScaleOfDecimal`
      // allows, can exceed the DOUBLE range, where distinct decimals become Infinity.
      case (d: DecimalType, DoubleType) => d.precision > 15 || d.scale < 0
      // E.g. DATE to TIMESTAMP stays here although it looks one-to-one: it takes each date's start
      // of day in the session time zone, and in a zone that skipped a day, DATE'2011-12-30' and
      // DATE'2011-12-31' start at the same instant in Pacific/Apia. DATE to TIMESTAMP_NTZ also
      // stays here: it overflows for dates more than about 292,000 years from 1970, which TRY_CAST
      // turns into NULL in a struct field or array element of a key.
      case _ => true
    }

  /**
   * Returns whether the key types of a map cast, from `fromKey` to `toKey`, require rebuilding the
   * map to apply `spark.sql.mapKeyDedupPolicy`: the key cast can merge distinct keys, and
   * [[ArrayBasedMapBuilder]] can compare the keys. It cannot compare keys that are not orderable,
   * e.g. a struct with a CALENDAR INTERVAL, which also fail `map` and `map_from_arrays`, so the
   * cast keeps such keys as they are, as before. This decides from the key types alone: the cast
   * also keeps every entry when `spark.sql.legacy.castMapAllowDuplicateKeys` is true.
   */
  private[sql] def mapKeyCastNeedsDeduplication(fromKey: DataType, toKey: DataType): Boolean =
    mapKeyCastMayMergeKeys(fromKey, toKey) && ArrayBasedMapBuilder.supportsKeyType(toKey)

  /**
   * Returns whether a cast of `from` to `to` is itself a map cast that can fail on a duplicate map
   * key, as its keys need deduplication, see `mapKeyCastNeedsDeduplication`. TRY_CAST returns NULL
   * for such a failure, also when the cast is otherwise an up-cast, e.g. MAP<BIGINT, INT> to
   * MAP<DOUBLE, INT>. A nested map that fails makes NULL the nearest enclosing array element, map
   * value or struct field that can hold NULL, or the result, which `tryCastMapFailureReachesResult`
   * covers, so this does not look inside `from`. This does not read the configs
   * that make the cast keep duplicate keys or the last entry, as they are read when the cast runs,
   * after nullability is fixed at analysis.
   */
  private[sql] def mayFailOnDuplicateMapKey(from: DataType, to: DataType): Boolean =
    (from, to) match {
      case (MapType(fromKey, _, _), MapType(toKey, _, _)) =>
        mapKeyCastNeedsDeduplication(fromKey, toKey)
      case _ => false
    }

  /**
   * Returns whether a cast of `from` to `to` holds, itself or in an array element, map value or
   * struct field at any depth, a map cast that can fail on a duplicate map key, see
   * `mayFailOnDuplicateMapKey`. Such a cast can fail at runtime also when it is an up-cast.
   */
  private[sql] def containsMapCastThatMayFailOnDuplicateKey(from: DataType, to: DataType): Boolean =
    mayFailOnDuplicateMapKey(from, to) || ((from, to) match {
      case (ArrayType(fromType, _), ArrayType(toType, _)) =>
        containsMapCastThatMayFailOnDuplicateKey(fromType, toType)
      // A map key cannot hold a map.
      case (MapType(_, fromValue, _), MapType(_, toValue, _)) =>
        containsMapCastThatMayFailOnDuplicateKey(fromValue, toValue)
      case CastFields(fields) =>
        fields.exists { case (fromField, toField) =>
          containsMapCastThatMayFailOnDuplicateKey(fromField.dataType, toField.dataType)
        }
      case _ => false
    })

  /**
   * Returns whether a cast of `from` to `to` can apply `spark.sql.mapKeyDedupPolicy` to a map it
   * returns, in any eval mode: it holds a map cast that can fail on a duplicate map key, see
   * `containsMapCastThatMayFailOnDuplicateKey`, or it casts a VARIANT, itself or in an array
   * element, map value or struct field at any depth, to a type holding a map whose keys
   * `VariantGet.deduplicatesMapKeys`. Like `mayFailOnDuplicateMapKey`, this decides from the types
   * alone and does not read `spark.sql.legacy.castMapAllowDuplicateKeys`.
   */
  private[sql] def mayApplyMapKeyDedupPolicy(from: DataType, to: DataType): Boolean =
    containsMapCastThatMayFailOnDuplicateKey(from, to) || castsVariantToDedupMap(from, to)

  private def castsVariantToDedupMap(from: DataType, to: DataType): Boolean = (from, to) match {
    case (VariantType, _) => to.existsRecursively {
      case m: MapType => variant.VariantGet.deduplicatesMapKeys(m, allowDuplicateMapKeys = false)
      case _ => false
    }
    case (ArrayType(fromType, _), ArrayType(toType, _)) => castsVariantToDedupMap(fromType, toType)
    // A map key cannot hold a VARIANT.
    case (MapType(_, fromValue, _), MapType(_, toValue, _)) =>
      castsVariantToDedupMap(fromValue, toValue)
    case CastFields(fields) =>
      fields.exists { case (fromField, toField) =>
        castsVariantToDedupMap(fromField.dataType, toField.dataType)
      }
    case _ => false
  }

  // A cast from VARIANT returns NULL for a struct field whose key is missing, and for an array
  // element or map value whose JSON value is null, unless that element or value is itself a
  // VARIANT, which holds a variant null instead. So, as `resolvableNullability` does for a
  // nullable source slot, reject a target with a non-nullable slot the cast can fill with NULL.
  private def variantCastTargetRejected(to: DataType): Boolean =
    hasNonNullableSlotCastCanFillWithNull(to) &&
      !SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET)

  private def hasNonNullableSlotCastCanFillWithNull(dt: DataType): Boolean = dt match {
    case StructLike(fields) =>
      fields.exists(f => !f.nullable || hasNonNullableSlotCastCanFillWithNull(f.dataType))
    case ArrayType(elementType, containsNull) =>
      (!containsNull && elementType != VariantType) ||
        hasNonNullableSlotCastCanFillWithNull(elementType)
    case MapType(_, valueType, valueContainsNull) =>
      (!valueContainsNull && valueType != VariantType) ||
        hasNonNullableSlotCastCanFillWithNull(valueType)
    case _ => false
  }

  /**
   * We process literals such as 'Infinity', 'Inf', '-Infinity' and 'NaN' etc in case
   * insensitive manner to be compatible with other database systems such as PostgreSQL and DB2.
   */
  def processFloatingPointSpecialLiterals(v: String, isFloat: Boolean): Any = {
    v.trim.toLowerCase(Locale.ROOT) match {
      case "inf" | "+inf" | "infinity" | "+infinity" =>
        if (isFloat) Float.PositiveInfinity else Double.PositiveInfinity
      case "-inf" | "-infinity" =>
        if (isFloat) Float.NegativeInfinity else Double.NegativeInfinity
      case "nan" =>
        if (isFloat) Float.NaN else Double.NaN
      case _ => null
    }
  }

  private def suggestFunctions(from: DataType, to: DataType, names: String*): DataTypeMismatch =
    DataTypeMismatch(
      errorSubClass = "CAST_WITH_FUNC_SUGGESTION",
      messageParameters = Map(
        "srcType" -> toSQLType(from),
        "targetType" -> toSQLType(to),
        "functionNames" -> names.map(toSQLId).mkString("/")))

  def typeCheckFailureMessage(
      from: DataType,
      to: DataType,
      fallbackConf: Option[(String, String)]): DataTypeMismatch = {
    def withFunSuggest(names: String*): DataTypeMismatch = suggestFunctions(from, to, names: _*)
    (from, to) match {
      case (_: NumericType, TimestampType) =>
        withFunSuggest("TIMESTAMP_SECONDS", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS")

      case (TimestampType, _: NumericType) =>
        withFunSuggest("UNIX_SECONDS", "UNIX_MILLIS", "UNIX_MICROS")

      case (_: NumericType, DateType) =>
        withFunSuggest("DATE_FROM_UNIX_DATE")

      case (DateType, _: NumericType) =>
        withFunSuggest("UNIX_DATE")

      case _ if fallbackConf.isDefined && Cast.canCast(from, to) =>
        DataTypeMismatch(
          errorSubClass = "CAST_WITH_CONF_SUGGESTION",
          messageParameters = Map(
            "srcType" -> toSQLType(from),
            "targetType" -> toSQLType(to),
            "config" -> toSQLConf(fallbackConf.get._1),
            "configVal" -> toSQLValue(fallbackConf.get._2, StringType)))

      case _ if fallbackConf.isEmpty && Cast.canTryCast(from, to) =>
        // Suggest try_cast for valid casts that fail in ANSI mode
        withFunSuggest("try_cast")

      case _ =>
        DataTypeMismatch(
          errorSubClass = "CAST_WITHOUT_SUGGESTION",
          messageParameters = Map(
            "srcType" -> toSQLType(from),
            "targetType" -> toSQLType(to)))
    }
  }

  def apply(
      child: Expression,
      dataType: DataType,
      ansiEnabled: Boolean): Cast =
    Cast(child, dataType, None, EvalMode.fromBoolean(ansiEnabled))

  def apply(
      child: Expression,
      dataType: DataType,
      timeZoneId: Option[String],
      ansiEnabled: Boolean): Cast =
    Cast(child, dataType, timeZoneId, EvalMode.fromBoolean(ansiEnabled))

  /**
   * Leaves out the modifier, which few rules need. A rule that rebuilds a cast that it matched must
   * use `copy` to keep the modifier. Without RENAME FIELDS, a cast can be valid and return the
   * attributes in another order.
   */
  def unapply(cast: Cast): Some[(Expression, DataType, Option[String], EvalMode.Value)] =
    Some((cast.child, cast.dataType, cast.timeZoneId, cast.evalMode))
}

/**
 * Cast the child expression to the target data type.
 *
 * When cast from/to timezone related types, we need timeZoneId, which will be resolved with
 * session local timezone by an analyzer [[ResolveTimeZone]].
 */
@ExpressionDescription(
  usage = "_FUNC_(expr AS type) - Casts the value `expr` to the target data type `type`." +
          " `expr` :: `type` alternative casting syntax is also supported.",
  arguments = """
    Arguments:
      * expr - An expression whose value is converted to the target data type.
      * type - The target data type to cast the value to.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('10' as int);
       10
      > SELECT '10' :: int;
       10
  """,
  since = "1.0.0",
  group = "conversion_funcs")
case class Cast(
    child: Expression,
    dataType: DataType,
    timeZoneId: Option[String] = None,
    evalMode: EvalMode.Value = EvalMode.fromSQLConf(SQLConf.get),
    modifier: Option[CastModifier.Value] = None)
  extends UnaryExpression
  with TimeZoneAwareExpression
  with ToStringBase
  with SupportQueryContext
  with QueryErrorsBase {
  override def nullIntolerant: Boolean = true

  def this(child: Expression, dataType: DataType, timeZoneId: Option[String]) =
    this(child, dataType, timeZoneId, evalMode = EvalMode.fromSQLConf(SQLConf.get))

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  // Parser, Column.cast, and Connect set USER_SPECIFIED_CAST. Analyzer-inserted Casts do not.
  override protected def truncateCharVarcharOnCast: Boolean =
    containsTag(Cast.USER_SPECIFIED_CAST)

  override protected def withNewChildInternal(newChild: Expression): Cast =
    copy(child = Cast.keepFieldNames(this, newChild))

  override def isTotal: Boolean = Cast.isTotalCast(child.dataType, dataType, evalMode)

  // CAST_TO_TIMESTAMP must be set on a superset of the targets accepted by
  // Cast.isTimeToTimestampNTZ / isTimeToTimestampLTZ. ComputeCurrentTime relies on
  // this bit to reach TIME->TIMESTAMP rewrites; if narrowed, those casts silently
  // escape stabilization with no test catching the drift (two independent match lists).
  //
  // We key on the target `dataType` only, not `child.dataType`: node patterns are
  // computed eagerly at construction before the child is resolved, so reading
  // child.dataType can throw (the OuterReference / RETURNS TABLE case removed in
  // commit 51136ecb5e2). Narrowing by source type would reintroduce that failure.
  final override def nodePatternsInternal(): Seq[TreePattern] = dataType match {
    case _: TimestampNTZType | _: TimestampNTZNanosType |
         TimestampType | _: TimestampLTZNanosType => Seq(CAST, CAST_TO_TIMESTAMP)
    case _ => Seq(CAST)
  }

  override def contextIndependentFoldable: Boolean = {
    child.contextIndependentFoldable && !needsTimeZone && specialDatetimeValue.isEmpty
  }

  /**
   * The special value that this casts, such as 'today' or 'epoch', which `SpecialDatetimeValues`
   * replaces with its value. Evaluating the cast does not give that value.
   */
  private[sql] lazy val specialDatetimeValue: Option[UTF8String] =
    SpecialDatetimeValues.specialValueOf(this)

  def ansiEnabled: Boolean = {
    evalMode == EvalMode.ANSI || (evalMode == EvalMode.TRY && !canUseLegacyCastForTryCast)
  }

  // Whether this expression is used for `try_cast()`.
  def isTryCast: Boolean = {
    evalMode == EvalMode.TRY
  }

  private def typeCheckFailureInCast: DataTypeMismatch = {
    lazy val objectFailure = notNullAddedField
      .orElse(renameDegreeMismatch)
      .orElse(renameNestedReorder)
      .orElse(suggestedObjectCast.map(Cast.suggestFunctions(child.dataType, dataType, _)))
    evalMode match {
      case _ if child.dataType == VariantType && !Cast.variantFileInNotNullSlot(dataType) &&
          variant.VariantGet.checkDataType(dataType, allowFileType = true) &&
          Cast.variantCastTargetRejected(dataType) =>
        DataTypeMismatch(
          errorSubClass = "CAST_VARIANT_TO_NON_NULLABLE_TARGET",
          messageParameters = Map(
            "srcType" -> toSQLType(child.dataType),
            "targetType" -> toSQLType(dataType),
            "config" -> toSQLConf(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key)))
      case _ if objectFailure.isDefined => objectFailure.get
      case EvalMode.ANSI =>
        if (containsTag(Cast.BY_TABLE_INSERTION)) {
          Cast.typeCheckFailureMessage(child.dataType, dataType,
            Some(SQLConf.STORE_ASSIGNMENT_POLICY.key ->
              SQLConf.StoreAssignmentPolicy.LEGACY.toString))
        } else {
          // Check if there's a config workaround for this cast failure:
          // - If canTryCast supports this cast, pass None here and let typeCheckFailureMessage
          //   suggest try_cast (which is more user-friendly than disabling ANSI mode)
          // - If canTryCast doesn't support it BUT the cast works in non-ANSI mode,
          //   suggest disabling ANSI mode as a migration path
          // - Otherwise, pass None and let typeCheckFailureMessage decide
          val fallbackConf = if (!Cast.canTryCast(child.dataType, dataType) &&
              Cast.canCast(child.dataType, dataType)) {
            Some(SQLConf.ANSI_ENABLED.key -> "false")
          } else {
            None
          }
          Cast.typeCheckFailureMessage(child.dataType, dataType, fallbackConf)
        }
      case EvalMode.TRY =>
        Cast.typeCheckFailureMessage(child.dataType, dataType, None)
      case _ => castWithoutSuggestion
    }
  }

  // The cast to suggest for a cast from or to a type with an OBJECT that is not valid. For an
  // assignment, e.g. if only the order of the attributes differs, this is a user CAST, which
  // depends on ANSI mode. If ANSI mode rejects that, or for a user CAST, it is TRY_CAST.
  private def suggestedObjectCast: Option[String] = {
    def userCastIsValid(canCast: (DataType, DataType) => Boolean): Boolean =
      Cast.containsObject(child.dataType, dataType) && Cast.canCastMatchingObjects(
        childType, dataType, comparesCase, byUser = true, canCast, addsFields)
    def tryCast: Option[String] = Option.when(userCastIsValid(Cast.canTryCast))("try_cast")
    if (containsTag(Cast.BY_TABLE_INSERTION) || containsTag(Cast.BY_VARIABLE_ASSIGNMENT)) {
      val canUserCast: (DataType, DataType) => Boolean =
        if (SQLConf.get.ansiEnabled) Cast.canAnsiCast else Cast.canCast
      Option.when(userCastIsValid(canUserCast))("cast").orElse(tryCast)
    } else if (containsTag(Cast.USER_SPECIFIED_CAST) && evalMode == EvalMode.ANSI) {
      tryCast
    } else {
      None
    }
  }

  // Whether this cast compares the attribute names of an OBJECT case-sensitively. A cast without
  // the tag, e.g. of a column default, had its names compared before, or is a user CAST, a DECLARE
  // default or the cast of a view's column that is not resolved yet.
  private def comparesCase: Boolean =
    getTagValue(Cast.OBJECT_CASE_SENSITIVE).getOrElse(false)

  private def addsFields: Boolean = modifier.contains(CastModifier.ADD_FIELDS)

  private def notNullAddedField: Option[DataTypeMismatch] =
    Option.when(addsFields) {
      Cast.findNotNullAddedField(child.dataType, dataType, comparesCase)
    }.flatten.map { path =>
      DataTypeMismatch(
        errorSubClass = "OBJECT_ADD_FIELD_NOT_NULLABLE",
        messageParameters = Map(
          "srcType" -> toSQLType(child.dataType),
          "targetType" -> toSQLType(dataType),
          "attributeName" -> toSQLId(path)))
    }

  private def renamesFields: Boolean = modifier.contains(CastModifier.RENAME_FIELDS)

  // The type of the child, as RENAME FIELDS sees it. Everything that depends on how the attributes
  // are matched must use this type.
  private def childType: DataType =
    if (renamesFields) Cast.renameFields(child.dataType, dataType) else child.dataType

  /**
   * Whether this cast, with the type `to` instead, never returns a NULL in a nested NOT NULL field.
   * `to` must have the same attributes as the type of this cast. See `Cast.neverAddsNestedNull`.
   */
  private[catalyst] def neverAddsNestedNull(to: DataType): Boolean =
    Cast.neverAddsNestedNull(childType, to)

  private def renameDegreeMismatch: Option[DataTypeMismatch] =
    Option.when(renamesFields) {
      Cast.findRenamedObject(child.dataType, dataType) { (_, from, to) => from.length != to.length }
    }.flatten.map { case (_, from @ StructLike(fromFields), to @ StructLike(toFields)) =>
      DataTypeMismatch(
        errorSubClass = "OBJECT_RENAME_DEGREE_MISMATCH",
        messageParameters = Map(
          "srcType" -> toSQLType(from),
          "targetType" -> toSQLType(to),
          "srcNum" -> fromFields.length.toString,
          "targetNum" -> toFields.length.toString))
    }

  // The names in a nested OBJECT that are only reordered could be meant by position or by name. At
  // the top level, the modifier says that it is by position.
  private def renameNestedReorder: Option[DataTypeMismatch] =
    Option.when(renamesFields) {
      Cast.findRenamedObject(child.dataType, dataType) { (path, from, to) =>
        path.nonEmpty &&
          Cast.attributeOrdinals(from, to, comparesCase).exists(!Cast.inSameOrder(_))
      }
    }.flatten.map { case (path, from, to) =>
      DataTypeMismatch(
        errorSubClass = "OBJECT_RENAME_NESTED_REORDER",
        messageParameters = Map(
          "srcType" -> toSQLType(from),
          "targetType" -> toSQLType(to),
          "objectPath" -> toSQLId(path)))
    }

  // A modifier needs an OBJECT as the target, and an OBJECT, a STRUCT or a NULL as the source.
  private def modifierFitsTypes: Boolean = (child.dataType, dataType) match {
    case (StructLike(_) | NullType, _: SqlObjectType) => true
    case _ => false
  }

  private[sql] def castWithoutSuggestion: DataTypeMismatch =
    DataTypeMismatch(
      errorSubClass = "CAST_WITHOUT_SUGGESTION",
      messageParameters = Map(
        "srcType" -> toSQLType(child.dataType),
        "targetType" -> toSQLType(dataType)))

  override def checkInputDataTypes(): TypeCheckResult = {
    val conf = SQLConf.get
    TypeUtils.failUnsupportedDataType(dataType, conf)
    if (!conf.isUuidTypeEnabled && TypeUtils.containsUuid(child.dataType)) {
      throw QueryCompilationErrors.unsupportedUuidTypeError()
    }
    if ((containsTag(Cast.BY_TABLE_INSERTION) || containsTag(Cast.BY_VARIABLE_ASSIGNMENT)) &&
        Cast.convertsUuid(child.dataType, dataType)) {
      // Do not suggest switching to LEGACY: it also requires an explicit conversion.
      return castWithoutSuggestion
    }
    if (modifier.isDefined && !modifierFitsTypes) {
      return castWithoutSuggestion
    }
    val canCastFn: (DataType, DataType) => Boolean = evalMode match {
      case EvalMode.LEGACY => Cast.canCast
      case EvalMode.ANSI => Cast.canAnsiCast
      case EvalMode.TRY => Cast.canTryCast
      case other => throw new SparkIllegalArgumentException(
        errorClass = "_LEGACY_ERROR_TEMP_3232",
        messageParameters = Map("other" -> other.toString))
    }
    val canCast = if (containsTag(Cast.BY_TABLE_INSERTION)) {
      Cast.canCastMatchingObjects(
        child.dataType, dataType, comparesCase, byUser = false,
        Cast.canCastForTableInsertion(_, _, canCastFn))
    } else if (containsTag(Cast.BY_VARIABLE_ASSIGNMENT)) {
      Cast.canCastMatchingObjects(
        child.dataType, dataType, comparesCase, byUser = false, canCastFn)
    } else if (containsTag(Cast.USER_SPECIFIED_CAST) || containsTag(Cast.BY_VIEW_SCHEMA)) {
      renameNestedReorder.isEmpty && Cast.canCastMatchingObjects(
        childType, dataType, comparesCase, byUser = true, canCastFn, addsFields)
    } else if (containsTag(Cast.OBJECT_COMPARISON)) {
      Cast.canCastForObjectComparison(child.dataType, dataType)
    } else {
      canCastFn(child.dataType, dataType)
    }
    if (canCast) {
      TypeCheckResult.TypeCheckSuccess
    } else {
      typeCheckFailureInCast
    }
  }

  // The source and target type that decide whether a TRY_CAST can return NULL. Computed once, as
  // `nullable` is called often and this visits all nested types.
  @transient private lazy val tryCastTypes: (DataType, DataType) =
    if (Cast.containsObject(child.dataType, dataType)) {
      Cast.objectsToStructs(childType, dataType)
    } else {
      (child.dataType, dataType)
    }

  override def nullable: Boolean = if (!isTryCast) {
    child.nullable || Cast.forceNullable(child.dataType, dataType)
  } else {
    tryCastTypes match {
      case (_: StringType, BinaryType) => child.nullable
      // An up-cast that can still overflow, and the TRY cast returns NULL for it.
      case (from, to) if Cast.tryUpCastCanOverflow(from, to) => true
      case (from, to) => child.nullable || !Cast.canUpCast(from, to) ||
        Cast.mayFailOnDuplicateMapKey(from, to) ||
        Cast.tryCastMapFailureReachesResult(from, to)
    }
  }

  override def initQueryContext(): Option[QueryContext] = if (ansiEnabled) {
    Some(origin.context)
  } else {
    None
  }

  // `TreeNode` is not serializable, so its tags would be lost on the executors. There, a cast from
  // or to an OBJECT would no longer be resolved, and an `object(...)` around it would have the type
  // of an unresolved one, which has no attributes.
  private def writeObject(out: ObjectOutputStream): Unit = Utils.tryOrIOException {
    out.defaultWriteObject()
    out.writeObject(Cast.objectCastTags.flatMap(tag => getTagValue(tag).map(tag -> _)).toArray)
  }

  private def readObject(in: ObjectInputStream): Unit = Utils.tryOrIOException {
    in.defaultReadObject()
    in.readObject().asInstanceOf[Array[(TreeNodeTag[Any], Any)]].foreach {
      case (tag, value) => setTagValue(tag, value)
    }
  }

  // When this cast involves TimeZone, it's only resolved if the timeZoneId is set, and when it is
  // a user CAST, a variable assignment, such as a DECLARE default, or the cast of a view's column,
  // that can match the attributes of an OBJECT by name, only once its case sensitivity is recorded.
  // Otherwise behave like Expression.resolved.
  // A canonicalized cast to a type with NOT NULL nested values, which carries CANONICALIZED_FROM,
  // skips these checks: it is resolved when its children and the cast it comes from are resolved.
  override lazy val resolved: Boolean = childrenResolved &&
    getTagValue(Cast.CANONICALIZED_FROM).map(_.resolved).getOrElse {
      checkInputDataTypes().isSuccess &&
        (!needsTimeZone || timeZoneId.isDefined) &&
        !(Cast.lacksCaseSensitivity(this) &&
          child.dataType.existsRecursively(StructLike.unapply(_).isDefined))
    }

  override lazy val canonicalized: Expression = {
    // Not `withNewChildren`, which can check the names of the child, see `Cast.keepFieldNames`.
    val basic = if (child.canonicalized.fastEquals(child)) {
      this
    } else {
      val copied = copy(child = child.canonicalized)
      copied.copyTagsFrom(this)
      copied
    }
    val result = if (timeZoneId.isDefined && !needsTimeZone) {
      // The tags must stay, as a cast between OBJECT types is only valid with them, and
      // canonicalized plans need resolved casts.
      val withoutTimeZone = basic.withTimeZone(null)
      withoutTimeZone.copyTagsFrom(basic)
      withoutTimeZone
    } else {
      basic
    }
    if ((result ne this) && dataType != dataType.asNullable) {
      result.setTagValue(Cast.CANONICALIZED_FROM, this)
    }
    result
  }

  private lazy val castArgs = variant.VariantCastArgs(
    evalMode != EvalMode.TRY,
    timeZoneId,
    zoneId,
    allowDuplicateMapKeys)

  def needsTimeZone: Boolean = Cast.needsTimeZone(childType, dataType)

  // [[func]] assumes the input is no longer null because eval already does the null check.
  @inline protected[this] def buildCast[T](a: Any, func: T => Any): Any = func(a.asInstanceOf[T])

  private val legacyCastToStr = SQLConf.get.getConf(SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING)

  protected val (leftBracket, rightBracket) = if (legacyCastToStr) ("[", "]") else ("{", "}")

  override protected def nullString: String = if (legacyCastToStr) "" else "null"

  // In ANSI mode, Spark always use plain string representation on casting Decimal values
  // as strings. Otherwise, the casting is using `BigDecimal.toString` which may use scientific
  // notation if an exponent is needed.
  override protected def useDecimalPlainString: Boolean = ansiEnabled

  // The class name of `DateTimeUtils`
  protected def dateTimeUtilsCls: String = DateTimeUtils.getClass.getName.stripSuffix("$")

  // BinaryConverter
  private[this] def castToBinary(from: DataType): Any => Any = from match {
    case _: StringType => buildCast[UTF8String](_, _.getBytes)
    case ByteType => buildCast[Byte](_, NumberConverter.toBinary)
    case ShortType => buildCast[Short](_, NumberConverter.toBinary)
    case IntegerType => buildCast[Int](_, NumberConverter.toBinary)
    case LongType => buildCast[Long](_, NumberConverter.toBinary)
  }

  // UDFToBoolean
  private[this] def castToBoolean(from: DataType): Any => Any = from match {
    case _: StringType if ansiEnabled =>
      buildCast[UTF8String](_, s => UTF8StringUtils.toBooleanExact(s, getContextOrNull()))
    case _: StringType =>
      buildCast[UTF8String](_, s => {
        if (StringUtils.isTrueString(s)) {
          true
        } else if (StringUtils.isFalseString(s)) {
          false
        } else {
          null
        }
      })
    case TimestampType =>
      buildCast[Long](_, t => t != 0)
    case DateType =>
      // Hive would return null when cast from date to boolean
      buildCast[Int](_, d => null)
    case LongType =>
      buildCast[Long](_, _ != 0)
    case IntegerType =>
      buildCast[Int](_, _ != 0)
    case ShortType =>
      buildCast[Short](_, _ != 0)
    case ByteType =>
      buildCast[Byte](_, _ != 0)
    case DecimalType() =>
      buildCast[Decimal](_, !_.isZero)
    case DoubleType =>
      buildCast[Double](_, _ != 0)
    case FloatType =>
      buildCast[Float](_, _ != 0)
  }

  // TimestampConverter
  private[this] def castToTimestamp(from: DataType): Any => Any = from match {
    case _: StringType =>
      buildCast[UTF8String](_, utfs => {
        if (ansiEnabled) {
          DateTimeUtils.stringToTimestampAnsi(utfs, zoneId, getContextOrNull())
        } else {
          DateTimeUtils.stringToTimestamp(utfs, zoneId).orNull
        }
      })
    case BooleanType =>
      buildCast[Boolean](_, b => if (b) 1L else 0L)
    case LongType =>
      buildCast[Long](_, l => longToTimestamp(l))
    case IntegerType =>
      buildCast[Int](_, i => longToTimestamp(i.toLong))
    case ShortType =>
      buildCast[Short](_, s => longToTimestamp(s.toLong))
    case ByteType =>
      buildCast[Byte](_, b => longToTimestamp(b.toLong))
    case DateType =>
      buildCast[Int](_, d => daysToMicros(d, zoneId))
    case TimestampNTZType =>
      buildCast[Long](_, ts => convertTz(ts, zoneId, ZoneOffset.UTC))
    case _: TimestampLTZNanosType =>
      buildCast[TimestampNanosVal](_, v => v.epochMicros)
    case _: TimestampNTZNanosType =>
      buildCast[TimestampNanosVal](_, v => convertTz(v.epochMicros, zoneId, ZoneOffset.UTC))
    // TimestampWritable.decimalToTimestamp
    case DecimalType() =>
      buildCast[Decimal](_, d => decimalToTimestamp(d))
    // TimestampWritable.doubleToTimestamp
    case DoubleType =>
      if (ansiEnabled) {
        buildCast[Double](_, d => doubleToTimestampAnsi(d, getContextOrNull()))
      } else {
        buildCast[Double](_, d => doubleToTimestamp(d))
      }
    // TimestampWritable.floatToTimestamp
    case FloatType =>
      if (ansiEnabled) {
        buildCast[Float](_, f => doubleToTimestampAnsi(f.toDouble, getContextOrNull()))
      } else {
        buildCast[Float](_, f => doubleToTimestamp(f.toDouble))
      }
    case _: TimeType =>
      // Per ANSI, the date fields come from CURRENT_DATE (resolved in the session time zone), and
      // the resulting local date-time is converted to an instant in that zone. In a real query
      // plan ComputeCurrentTime rewrites this cast with a query-stable date literal; this eval
      // path is the fallback for direct expression evaluation and reads the current date in the
      // session time zone.
      buildCast[Long](_, nanos =>
        DateTimeUtils.makeTimestamp(currentDate(zoneId), nanos, zoneId))
  }

  private[this] def castToTimestampNTZ(from: DataType): Any => Any = from match {
    case _: StringType =>
      buildCast[UTF8String](_, utfs => {
        if (ansiEnabled) {
          DateTimeUtils.stringToTimestampWithoutTimeZoneAnsi(utfs, getContextOrNull())
        } else {
          DateTimeUtils.stringToTimestampWithoutTimeZone(utfs).orNull
        }
      })
    case DateType =>
      buildCast[Int](_, d => daysToMicros(d, ZoneOffset.UTC))
    case TimestampType =>
      buildCast[Long](_, ts => convertTz(ts, ZoneOffset.UTC, zoneId))
    case _: TimestampNTZNanosType =>
      buildCast[TimestampNanosVal](_, v => v.epochMicros)
    case _: TimestampLTZNanosType =>
      buildCast[TimestampNanosVal](_, v => convertTz(v.epochMicros, ZoneOffset.UTC, zoneId))
    case _: TimeType =>
      // Per ANSI, the date fields come from CURRENT_DATE (resolved in the session time zone).
      // In a real query plan ComputeCurrentTime rewrites this cast with a query-stable date
      // literal; this eval path is the fallback for direct expression evaluation and reads the
      // current date in the session time zone.
      buildCast[Long](_, nanos => DateTimeUtils.makeTimestampNTZ(currentDate(zoneId), nanos))
  }

  private[this] def castToTimestampLTZNanos(
      from: DataType,
      precision: Int): Any => Any = from match {
    case _: StringType =>
      buildCast[UTF8String](_, utfs =>
        if (ansiEnabled) {
          DateTimeUtils.stringToTimestampLTZNanosAnsi(utfs, precision, zoneId, getContextOrNull())
        } else {
          DateTimeUtils.stringToTimestampLTZNanos(utfs, precision, zoneId).orNull
        })
    case TimestampType =>
      buildCast[Long](_, m => TimestampNanosVal.fromParts(m, 0.toShort))
    case TimestampNTZType =>
      buildCast[Long](_, m =>
        TimestampNanosVal.fromParts(convertTz(m, zoneId, ZoneOffset.UTC), 0.toShort))
    case _: TimestampLTZNanosType =>
      buildCast[TimestampNanosVal](_, v =>
        DateTimeUtils.truncateTimestampNanosToPrecision(v, precision))
    case _: TimestampNTZNanosType =>
      buildCast[TimestampNanosVal](_, v =>
        DateTimeUtils.timestampNTZNanosToLTZNanos(v, zoneId, precision))
    case DateType =>
      buildCast[Int](_, d => TimestampNanosVal.fromParts(daysToMicros(d, zoneId), 0.toShort))
    case _: TimeType =>
      // See castToTimestamp: the date fields come from CURRENT_DATE in the session time zone, with
      // the query-stable rewrite handled by ComputeCurrentTime. The sub-microsecond digits of the
      // TIME value are preserved up to the target precision.
      buildCast[Long](_, nanos =>
        DateTimeUtils.makeTimestampLTZNanos(currentDate(zoneId), nanos, precision, zoneId))
  }

  private[this] def castToTimestampNTZNanos(
      from: DataType,
      precision: Int): Any => Any = from match {
    case _: StringType =>
      buildCast[UTF8String](_, utfs =>
        if (ansiEnabled) {
          DateTimeUtils.stringToTimestampNTZNanosAnsi(utfs, precision, getContextOrNull())
        } else {
          DateTimeUtils.stringToTimestampNTZNanos(utfs, precision, allowTimeZone = true).orNull
        })
    case TimestampNTZType =>
      buildCast[Long](_, m => TimestampNanosVal.fromParts(m, 0.toShort))
    case TimestampType =>
      buildCast[Long](_, m =>
        TimestampNanosVal.fromParts(convertTz(m, ZoneOffset.UTC, zoneId), 0.toShort))
    case _: TimestampNTZNanosType =>
      buildCast[TimestampNanosVal](_, v =>
        DateTimeUtils.truncateTimestampNanosToPrecision(v, precision))
    case _: TimestampLTZNanosType =>
      buildCast[TimestampNanosVal](_, v =>
        DateTimeUtils.timestampLTZNanosToNTZNanos(v, zoneId, precision))
    case DateType =>
      buildCast[Int](_, d =>
        TimestampNanosVal.fromParts(daysToMicros(d, ZoneOffset.UTC), 0.toShort))
    case _: TimeType =>
      // See castToTimestampNTZ: the date fields come from CURRENT_DATE in the session time zone,
      // with the query-stable rewrite handled by ComputeCurrentTime. The sub-microsecond digits
      // of the TIME value are preserved up to the target precision.
      buildCast[Long](_, nanos =>
        DateTimeUtils.makeTimestampNTZNanos(currentDate(zoneId), nanos, precision))
  }

  private[this] def decimalToTimestamp(d: Decimal): Long = {
    // Multiply exactly, as the generated code does: Scala's `*` rounds to the decimal's math
    // context (34 digits by default) and can shift a 35 to 38 digit value by one microsecond.
    d.toJavaBigDecimal.multiply(java.math.BigDecimal.valueOf(MICROS_PER_SECOND)).longValue
  }
  private[this] def doubleToTimestamp(d: Double): Any = {
    if (d.isNaN || d.isInfinite) null else (d * MICROS_PER_SECOND).toLong
  }

  // converting seconds to us
  private[this] def longToTimestamp(t: Long): Long = SECONDS.toMicros(t)
  // converting us to seconds
  private[this] def timestampToLong(ts: Long): Long = {
    Math.floorDiv(ts, MICROS_PER_SECOND)
  }
  // converting us to seconds in double
  private[this] def timestampToDouble(ts: Long): Double = {
    ts / MICROS_PER_SECOND.toDouble
  }
  private[this] def timeToLong(timeNanos: Long): Long = {
    Math.floorDiv(timeNanos, NANOS_PER_SECOND)
  }

  // DateConverter
  private[this] def castToDate(from: DataType): Any => Any = from match {
    case _: StringType =>
      if (ansiEnabled) {
        buildCast[UTF8String](_, s => DateTimeUtils.stringToDateAnsi(s, getContextOrNull()))
      } else {
        buildCast[UTF8String](_, s => DateTimeUtils.stringToDate(s).orNull)
      }
    case TimestampType =>
      // throw valid precision more than seconds, according to Hive.
      // Timestamp.nanos is in 0 to 999,999,999, no more than a second.
      buildCast[Long](_, t => microsToDays(t, zoneId))
    case TimestampNTZType =>
      buildCast[Long](_, t => microsToDays(t, ZoneOffset.UTC))
    case _: TimestampLTZNanosType =>
      buildCast[TimestampNanosVal](_, v => microsToDays(v.epochMicros, zoneId))
    case _: TimestampNTZNanosType =>
      buildCast[TimestampNanosVal](_, v => microsToDays(v.epochMicros, ZoneOffset.UTC))
  }

  private[this] def castToTime(from: DataType, to: TimeType): Any => Any = from match {
    case _: StringType =>
      if (ansiEnabled) {
        buildCast[UTF8String](_, s => DateTimeUtils.truncateTimeToPrecision(
          DateTimeUtils.stringToTimeAnsi(s, to.precision, getContextOrNull()), to.precision))
      } else {
        buildCast[UTF8String](_, s => DateTimeUtils.stringToTime(s)
          .map(DateTimeUtils.truncateTimeToPrecision(_, to.precision)).orNull)
      }
    case _: TimeType =>
      buildCast[Long](_, nanos => DateTimeUtils.truncateTimeToPrecision(nanos, to.precision))
    case TimestampNTZType =>
      buildCast[Long](_, micros => DateTimeUtils.truncateTimeToPrecision(
        DateTimeUtils.timestampNTZToNanosOfDay(micros), to.precision))
    case _: TimestampNTZNanosType =>
      buildCast[TimestampNanosVal](_, v => DateTimeUtils.truncateTimeToPrecision(
        DateTimeUtils.timestampNTZNanosToNanosOfDay(v), to.precision))
    case TimestampType =>
      // TIMESTAMP_LTZ is an absolute instant; its time-of-day is the local wall clock observed in
      // the session time zone.
      buildCast[Long](_, micros => DateTimeUtils.truncateTimeToPrecision(
        DateTimeUtils.timestampToNanosOfDay(micros, zoneId), to.precision))
    case _: TimestampLTZNanosType =>
      buildCast[TimestampNanosVal](_, v => DateTimeUtils.truncateTimeToPrecision(
        DateTimeUtils.timestampLTZNanosToNanosOfDay(v, zoneId), to.precision))
    // Unreachable for valid casts: `canCast(_, TimeType)` only allows the source types handled
    // above (and NullType is short-circuited in castInternal). Fail fast to keep the interpreted
    // and codegen (castToTimeCode) paths consistent if a future canCast arm is added without a
    // matching converter here.
    case _ =>
      throw SparkException.internalError(s"Cannot cast $from to ${to.typeName}.")
  }

  // IntervalConverter
  private[this] def castToInterval(from: DataType): Any => Any = from match {
    case _: StringType =>
      buildCast[UTF8String](_, s => IntervalUtils.safeStringToInterval(s))
  }

  private[this] def castToDayTimeInterval(
      from: DataType,
      it: DayTimeIntervalType): Any => Any = from match {
    case _: StringType => buildCast[UTF8String](_, s =>
      IntervalUtils.castStringToDTInterval(s, it.startField, it.endField))
    case _: DayTimeIntervalType => buildCast[Long](_, s =>
      IntervalUtils.durationToMicros(IntervalUtils.microsToDuration(s), it.endField))
    case x: IntegralType =>
      if (x == LongType) {
        b => IntervalUtils.longToDayTimeInterval(
          PhysicalIntegralType.integral(x).toLong(b), it.startField, it.endField)
      } else {
        b => IntervalUtils.intToDayTimeInterval(
          PhysicalIntegralType.integral(x).toInt(b), it.startField, it.endField)
      }
    case DecimalType.Fixed(p, s) =>
      buildCast[Decimal](_, d =>
        IntervalUtils.decimalToDayTimeInterval(d, p, s, it.startField, it.endField))
  }

  private[this] def castToYearMonthInterval(
      from: DataType,
      it: YearMonthIntervalType): Any => Any = from match {
    case _: StringType => buildCast[UTF8String](_, s =>
      IntervalUtils.castStringToYMInterval(s, it.startField, it.endField))
    case _: YearMonthIntervalType => buildCast[Int](_, s =>
      IntervalUtils.periodToMonths(IntervalUtils.monthsToPeriod(s), it.endField))
    case x: IntegralType =>
      if (x == LongType) {
        b => IntervalUtils.longToYearMonthInterval(
          PhysicalIntegralType.integral(x).toLong(b), it.startField, it.endField)
      } else {
        b => IntervalUtils.intToYearMonthInterval(
          PhysicalIntegralType.integral(x).toInt(b), it.startField, it.endField)
      }
    case DecimalType.Fixed(p, s) =>
      buildCast[Decimal](_, d =>
        IntervalUtils.decimalToYearMonthInterval(d, p, s, it.startField, it.endField))
  }

  // LongConverter
  private[this] def castToLong(from: DataType): Any => Any = from match {
    case _: StringType if ansiEnabled =>
      buildCast[UTF8String](_, v => UTF8StringUtils.toLongExact(v, getContextOrNull()))
    case _: StringType =>
      val result = new LongWrapper()
      buildCast[UTF8String](_, s => if (s.toLong(result)) result.value else null)
    case BooleanType =>
      buildCast[Boolean](_, b => if (b) 1L else 0L)
    case DateType =>
      buildCast[Int](_, d => null)
    case TimestampType =>
      buildCast[Long](_, t => timestampToLong(t))
    case _: TimeType =>
      buildCast[Long](_, t => timeToLong(t))
    case x: NumericType if ansiEnabled =>
      val exactNumeric = PhysicalNumericType.exactNumeric(x)
      b => exactNumeric.toLong(b)
    case x: NumericType =>
      val numeric = PhysicalNumericType.numeric(x)
      b => numeric.toLong(b)
    case x: DayTimeIntervalType =>
      buildCast[Long](_, i => dayTimeIntervalToLong(i, x.startField, x.endField))
    case x: YearMonthIntervalType =>
      buildCast[Int](_, i => yearMonthIntervalToInt(i, x.startField, x.endField).toLong)
  }

  private def errorOrNull(t: Any, from: DataType, to: DataType) = {
    if (ansiEnabled) {
      throw QueryExecutionErrors.castingCauseOverflowError(t, from, to)
    } else {
      null
    }
  }

  // IntConverter
  private[this] def castToInt(from: DataType): Any => Any = from match {
    case _: StringType if ansiEnabled =>
      buildCast[UTF8String](_, v => UTF8StringUtils.toIntExact(v, getContextOrNull()))
    case _: StringType =>
      val result = new IntWrapper()
      buildCast[UTF8String](_, s => if (s.toInt(result)) result.value else null)
    case BooleanType =>
      buildCast[Boolean](_, b => if (b) 1 else 0)
    case DateType =>
      buildCast[Int](_, d => null)
    case TimestampType =>
      buildCast[Long](_, t => {
        val longValue = timestampToLong(t)
        if (longValue == longValue.toInt) {
          longValue.toInt
        } else {
          errorOrNull(t, from, IntegerType)
        }
      })
    case _: TimeType =>
      buildCast[Long](_, t => timeToLong(t).toInt)
    case x: NumericType if ansiEnabled =>
      val exactNumeric = PhysicalNumericType.exactNumeric(x)
      b => exactNumeric.toInt(b)
    case x: NumericType =>
      val numeric = PhysicalNumericType.numeric(x)
      b => numeric.toInt(b)
    case x: DayTimeIntervalType =>
      buildCast[Long](_, i => dayTimeIntervalToInt(i, x.startField, x.endField))
    case x: YearMonthIntervalType =>
      buildCast[Int](_, i => yearMonthIntervalToInt(i, x.startField, x.endField))
  }

  // ShortConverter
  private[this] def castToShort(from: DataType): Any => Any = from match {
    case _: StringType if ansiEnabled =>
      buildCast[UTF8String](_, v => UTF8StringUtils.toShortExact(v, getContextOrNull()))
    case _: StringType =>
      val result = new IntWrapper()
      buildCast[UTF8String](_, s => if (s.toShort(result)) {
        result.value.toShort
      } else {
        null
      })
    case BooleanType =>
      buildCast[Boolean](_, b => if (b) 1.toShort else 0.toShort)
    case DateType =>
      buildCast[Int](_, d => null)
    case TimestampType =>
      buildCast[Long](_, t => {
        val longValue = timestampToLong(t)
        if (longValue == longValue.toShort) {
          longValue.toShort
        } else {
          errorOrNull(t, from, ShortType)
        }
      })
    case _: TimeType =>
      buildCast[Long](_, t => {
        val longValue = timeToLong(t)
        if (longValue == longValue.toShort) {
          longValue.toShort
        } else {
          errorOrNull(t, from, ShortType)
        }
      })
    case IntegerType if ansiEnabled =>
      b => CastUtils.intToShortExact(b.asInstanceOf[Int])
    case LongType if ansiEnabled =>
      b => CastUtils.longToShortExact(b.asInstanceOf[Long])
    case FloatType if ansiEnabled =>
      b => CastUtils.floatToShortExact(b.asInstanceOf[Float])
    case DoubleType if ansiEnabled =>
      b => CastUtils.doubleToShortExact(b.asInstanceOf[Double])
    case _: DecimalType if ansiEnabled =>
      b => b.asInstanceOf[Decimal].roundToShort()
    case x: NumericType if ansiEnabled =>
      val exactNumeric = PhysicalNumericType.exactNumeric(x)
      b =>
        val intValue = try {
          exactNumeric.toInt(b)
        } catch {
          case _: ArithmeticException =>
            throw QueryExecutionErrors.castingCauseOverflowError(b, from, ShortType)
        }
        if (intValue == intValue.toShort) {
          intValue.toShort
        } else {
          throw QueryExecutionErrors.castingCauseOverflowError(b, from, ShortType)
        }
    case x: NumericType =>
      val numeric = PhysicalNumericType.numeric(x)
      b => numeric.toInt(b).toShort
    case x: DayTimeIntervalType =>
      buildCast[Long](_, i => dayTimeIntervalToShort(i, x.startField, x.endField))
    case x: YearMonthIntervalType =>
      buildCast[Int](_, i => yearMonthIntervalToShort(i, x.startField, x.endField))
  }

  // ByteConverter
  private[this] def castToByte(from: DataType): Any => Any = from match {
    case _: StringType if ansiEnabled =>
      buildCast[UTF8String](_, v => UTF8StringUtils.toByteExact(v, getContextOrNull()))
    case _: StringType =>
      val result = new IntWrapper()
      buildCast[UTF8String](_, s => if (s.toByte(result)) {
        result.value.toByte
      } else {
        null
      })
    case BooleanType =>
      buildCast[Boolean](_, b => if (b) 1.toByte else 0.toByte)
    case DateType =>
      buildCast[Int](_, d => null)
    case TimestampType =>
      buildCast[Long](_, t => {
        val longValue = timestampToLong(t)
        if (longValue == longValue.toByte) {
          longValue.toByte
        } else {
          errorOrNull(t, from, ByteType)
        }
      })
    case _: TimeType =>
      buildCast[Long](_, t => {
        val longValue = timeToLong(t)
        if (longValue == longValue.toByte) {
          longValue.toByte
        } else {
          errorOrNull(t, from, ByteType)
        }
      })
    case ShortType if ansiEnabled =>
      b => CastUtils.shortToByteExact(b.asInstanceOf[Short])
    case IntegerType if ansiEnabled =>
      b => CastUtils.intToByteExact(b.asInstanceOf[Int])
    case LongType if ansiEnabled =>
      b => CastUtils.longToByteExact(b.asInstanceOf[Long])
    case FloatType if ansiEnabled =>
      b => CastUtils.floatToByteExact(b.asInstanceOf[Float])
    case DoubleType if ansiEnabled =>
      b => CastUtils.doubleToByteExact(b.asInstanceOf[Double])
    case _: DecimalType if ansiEnabled =>
      b => b.asInstanceOf[Decimal].roundToByte()
    case x: NumericType if ansiEnabled =>
      val exactNumeric = PhysicalNumericType.exactNumeric(x)
      b =>
        val intValue = try {
          exactNumeric.toInt(b)
        } catch {
          case _: ArithmeticException =>
            throw QueryExecutionErrors.castingCauseOverflowError(b, from, ByteType)
        }
        if (intValue == intValue.toByte) {
          intValue.toByte
        } else {
          throw QueryExecutionErrors.castingCauseOverflowError(b, from, ByteType)
        }
    case x: NumericType =>
      val numeric = PhysicalNumericType.numeric(x)
      b => numeric.toInt(b).toByte
    case x: DayTimeIntervalType =>
      buildCast[Long](_, i => dayTimeIntervalToByte(i, x.startField, x.endField))
    case x: YearMonthIntervalType =>
      buildCast[Int](_, i => yearMonthIntervalToByte(i, x.startField, x.endField))
  }

  /**
   * Change the precision / scale in a given decimal to those set in `decimalType` (if any),
   * modifying `value` in-place and returning it if successful. If an overflow occurs, it
   * either returns null or throws an exception according to the value set for
   * `spark.sql.ansi.enabled`.
   *
   * NOTE: this modifies `value` in-place, so don't call it on external data.
   */
  private[this] def changePrecision(value: Decimal, decimalType: DecimalType): Decimal = {
    changePrecision(value, decimalType, !ansiEnabled)
  }

  private[this] def changePrecision(
      value: Decimal,
      decimalType: DecimalType,
      nullOnOverflow: Boolean): Decimal = {
    if (nullOnOverflow) {
      CastUtils.changePrecisionOrNull(value, decimalType.precision, decimalType.scale)
    } else {
      CastUtils.changePrecisionExact(
        value, decimalType.precision, decimalType.scale, getContextOrNull())
    }
  }

  /**
   * Create new `Decimal` with precision and scale given in `decimalType` (if any).
   * If overflow occurs, if `spark.sql.ansi.enabled` is false, null is returned;
   * otherwise, an `ArithmeticException` is thrown.
   */
  private[this] def toPrecision(
      value: Decimal,
      decimalType: DecimalType,
      context: QueryContext): Decimal =
    value.toPrecision(
      decimalType.precision, decimalType.scale, Decimal.ROUND_HALF_UP, !ansiEnabled, context)


  private[this] def castToDecimal(from: DataType, target: DecimalType): Any => Any = from match {
    case _: StringType if !ansiEnabled =>
      buildCast[UTF8String](_, s => {
        val d = Decimal.fromString(s)
        if (d == null) null else changePrecision(d, target)
      })
    case _: StringType if ansiEnabled =>
      buildCast[UTF8String](_,
        s => changePrecision(Decimal.fromStringANSI(s, target, getContextOrNull()), target))
    case BooleanType =>
      buildCast[Boolean](_,
        b => toPrecision(if (b) Decimal.ONE else Decimal.ZERO, target, getContextOrNull()))
    case DateType =>
      buildCast[Int](_, d => null) // date can't cast to decimal in Hive
    case TimestampType => buildCast[Long](_, t => changePrecision(
        // 19 digits is enough to represent any TIMESTAMP value in Long.
        // 6 digits of scale is for microseconds precision of TIMESTAMP values.
        Decimal.apply(t, 19, 6), target))
    case _: TimeType => buildCast[Long](_, t => changePrecision(
      // 14 digits is enough to cover the full range of TIME value [0, 24:00) which is
      // [0, 24 * 60 * 60 * 1000 * 1000 * 1000) = [0, 86400000000000).
      // 9 digits of scale is for nanoseconds precision of TIME values.
      Decimal.apply(t, precision = 14, scale = 9), target))
    case dt: DecimalType =>
      b => toPrecision(b.asInstanceOf[Decimal], target, getContextOrNull())
    case t: IntegralType =>
      b => changePrecision(Decimal(PhysicalIntegralType.integral(t).toLong(b)), target)
    case x: FractionalType =>
      val fractional = PhysicalFractionalType.fractional(x)
      b => try {
        changePrecision(Decimal(fractional.toDouble(b)), target)
      } catch {
        case _: NumberFormatException => null
      }
    case x: DayTimeIntervalType =>
      buildCast[Long](_, dt =>
        changePrecision(
          value = dayTimeIntervalToDecimal(dt, x.endField),
          decimalType = target,
          nullOnOverflow = false))
    case x: YearMonthIntervalType =>
      buildCast[Int](_, ym =>
        changePrecision(
          value = Decimal(yearMonthIntervalToInt(ym, x.startField, x.endField)),
          decimalType = target,
          nullOnOverflow = false))
  }

  // DoubleConverter
  private[this] def castToDouble(from: DataType): Any => Any = from match {
    case _: StringType =>
      buildCast[UTF8String](_, s => {
        if (ansiEnabled) {
          CastUtils.stringToDoubleExact(s, getContextOrNull())
        } else {
          val doubleStr = s.toString
          try doubleStr.toDouble catch {
            case _: NumberFormatException =>
              Cast.processFloatingPointSpecialLiterals(doubleStr, false)
          }
        }
      })
    case BooleanType =>
      buildCast[Boolean](_, b => if (b) 1d else 0d)
    case DateType =>
      buildCast[Int](_, d => null)
    case TimestampType =>
      buildCast[Long](_, t => timestampToDouble(t))
    case x: NumericType =>
      val numeric = PhysicalNumericType.numeric(x)
      b => numeric.toDouble(b)
  }

  // FloatConverter
  private[this] def castToFloat(from: DataType): Any => Any = from match {
    case _: StringType =>
      buildCast[UTF8String](_, s => {
        if (ansiEnabled) {
          CastUtils.stringToFloatExact(s, getContextOrNull())
        } else {
          val floatStr = s.toString
          try floatStr.toFloat catch {
            case _: NumberFormatException =>
              Cast.processFloatingPointSpecialLiterals(floatStr, true)
          }
        }
      })
    case BooleanType =>
      buildCast[Boolean](_, b => if (b) 1f else 0f)
    case DateType =>
      buildCast[Int](_, d => null)
    case TimestampType =>
      buildCast[Long](_, t => timestampToDouble(t).toFloat)
    case x: NumericType =>
      val numeric = PhysicalNumericType.numeric(x)
      b => numeric.toFloat(b)
  }

  // GeographyConverter
  private[this] def castToGeography(from: DataType): Any => Any = from match {
    case _: GeographyType =>
      identity
    case _: GeometryType =>
      buildCast[BinaryView](_, STUtils.geometryToGeography)
  }

  // GeometryConverter
  private[this] def castToGeometry(from: DataType): Any => Any = from match {
    case _: GeographyType =>
      buildCast[BinaryView](_, STUtils.geographyToGeometry)
    case _: GeometryType =>
      identity
  }

  private[this] def castArray(
      fromType: DataType, toType: DataType, toContainsNull: Boolean): Any => Any = {
    val elementCast = cast(fromType, toType, toContainsNull)
    // TODO: Could be faster?
    buildCast[ArrayData](_, array => {
      val values = new Array[Any](array.numElements())
      array.foreach(fromType, (i, e) => {
        if (e == null) {
          values(i) = null
        } else {
          values(i) = elementCast(e)
        }
      })
      new GenericArrayData(values)
    })
  }

  // Read once per instance, by `castMapAppliesDedupPolicy` for a map cast whose key cast can make
  // distinct keys equal, and by `castArgs`, which every cast from VARIANT to another type uses.
  private lazy val allowDuplicateMapKeys =
    SQLConf.get.getConf(SQLConf.LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS)

  // Whether a map cast rebuilds its result to apply `spark.sql.mapKeyDedupPolicy`, as the key
  // cast can turn distinct keys into equal ones. The key types are checked first, so a map cast
  // that needs no deduplication does not read the config.
  private[this] def castMapAppliesDedupPolicy(from: MapType, to: MapType): Boolean =
    Cast.mapKeyCastNeedsDeduplication(from.keyType, to.keyType) && !allowDuplicateMapKeys

  private[this] def castMap(from: MapType, to: MapType): Any => Any = {
    // A map key cannot be NULL.
    val keyCast = castArray(from.keyType, to.keyType, toContainsNull = false)
    val valueCast = castArray(from.valueType, to.valueType, to.valueContainsNull)
    val deduplicateKeys = castMapAppliesDedupPolicy(from, to)
    buildCast[MapData](_, map => {
      val keys = keyCast(map.keyArray()).asInstanceOf[ArrayData]
      val values = valueCast(map.valueArray()).asInstanceOf[ArrayData]
      if (deduplicateKeys) {
        // A fresh builder per map, as holding one would put mutable state in Cast.
        new ArrayBasedMapBuilder(to.keyType, to.valueType).from(keys, values)
      } else {
        new ArrayBasedMapData(keys, values)
      }
    })
  }

  // The field `i` of the result is the field `ordinals(i)` of the input, or NULL if that is -1.
  private[this] def castStruct(
      from: StructType, to: StructType, ordinals: Array[Int]): Any => Any = {
    val fromTypes = ordinals.map(i => if (i < 0) NullType else from(i).dataType)
    val castFuncs: Array[(Any) => Any] = fromTypes.zip(to.fields).map {
      case (fromType, toField) => cast(fromType, toField.dataType, toField.nullable)
    }
    if (ordinals.contains(-1)) {
      // Only ADD FIELDS gets here, so that no other cast checks the ordinals for each row.
      buildCast[InternalRow](_, row => {
        val newRow = new GenericInternalRow(ordinals.length)
        var i = 0
        while (i < ordinals.length) {
          val ordinal = ordinals(i)
          newRow.update(i,
            if (ordinal < 0 || row.isNullAt(ordinal)) {
              null
            } else {
              castFuncs(i)(row.get(ordinal, fromTypes(i)))
            })
          i += 1
        }
        newRow
      })
    } else {
      // TODO: Could be faster?
      buildCast[InternalRow](_, row => {
        val newRow = new GenericInternalRow(ordinals.length)
        var i = 0
        while (i < ordinals.length) {
          val ordinal = ordinals(i)
          newRow.update(i,
            if (row.isNullAt(ordinal)) null else castFuncs(i)(row.get(ordinal, fromTypes(i))))
          i += 1
        }
        newRow
      })
    }
  }

  private def castInternal(from: DataType, to: DataType): Any => Any = {
    // If the cast does not change the structure, then we don't really need to cast anything.
    // We can return what the children return. Same thing should happen in the codegen path.
    if (Cast.returnsInput(from, to)) {
      identity
    } else if (from == NullType) {
      // According to `canCast`, NullType can be casted to any type.
      // For primitive types, we don't reach here because the guard of `nullSafeEval`.
      // But for nested types like struct, we might reach here for nested null type field.
      // We won't call the returned function actually, but returns a placeholder.
      _ => throw QueryExecutionErrors.cannotCastFromNullTypeError(to)
    } else if (from.isInstanceOf[VariantType]) {
      buildCast[VariantVal](_, v => {
        variant.VariantGet.cast(v, to, castArgs)
      })
    } else {
      to match {
        case dt if dt == from => identity[Any]
        case VariantType => input => variant.VariantExpressionEvalUtils.castToVariant(input, from)
        case s: StringType => castToString(from, s.constraint)
        case UuidType =>
          val failOnError = ansiEnabled
          val context = getContextOrNull()
          buildCast[UTF8String](_, s => UTF8StringUtils.toUuid(s, from, failOnError, context))
        case BinaryType => castToBinary(from)
        case DateType => castToDate(from)
        case it: TimeType => castToTime(from, it)
        case decimal: DecimalType => castToDecimal(from, decimal)
        case TimestampType => castToTimestamp(from)
        case TimestampNTZType => castToTimestampNTZ(from)
        case t: TimestampNTZNanosType => castToTimestampNTZNanos(from, t.precision)
        case t: TimestampLTZNanosType => castToTimestampLTZNanos(from, t.precision)
        case CalendarIntervalType => castToInterval(from)
        case it: DayTimeIntervalType => castToDayTimeInterval(from, it)
        case it: YearMonthIntervalType => castToYearMonthInterval(from, it)
        case BooleanType => castToBoolean(from)
        case ByteType => castToByte(from)
        case ShortType => castToShort(from)
        case IntegerType => castToInt(from)
        case FloatType => castToFloat(from)
        case LongType => castToLong(from)
        case DoubleType => castToDouble(from)
        case _: GeographyType => castToGeography(from)
        case _: GeometryType => castToGeometry(from)
        case array: ArrayType =>
          castArray(from.asInstanceOf[ArrayType].elementType, array.elementType,
            array.containsNull)
        case map: MapType => castMap(from.asInstanceOf[MapType], map)
        // OBJECT values are struct-shaped rows. Only a user CAST (SPARK-62168), the stored type of
        // a view (SPARK-63484), an assignment (SPARK-62167), the comparison coercion (SPARK-62160)
        // or a change of field metadata or nullability, also of nested values (SPARK-62183), casts
        // between OBJECTs, and `checkInputDataTypes` checks that the attributes match by name, and
        // that only a user CAST or a view changes their order (SPARK-62169) or casts between STRUCT
        // and OBJECT (SPARK-62170).
        case StructLike(_) =>
          castStruct(
            Cast.toStructType(from), Cast.toStructType(to), Cast.sourceOrdinals(from, to))
        case udt: UserDefinedType[_] if udt.acceptsType(from) =>
          identity[Any]
        case ft: FileType if ft.acceptsType(from) =>
          identity[Any]
        case _: FileType => castToFileType(from)
        case _: UserDefinedType[_] =>
          throw QueryExecutionErrors.cannotCastError(from, to)
      }
    }
  }

  // Casts a struct of the FILE fields to a FILE. The struct cast gives the public fields, the
  // internal `inline` field is appended as NULL, and the value is validated.
  private[this] def castToFileType(from: DataType): Any => Any = from match {
    case s: StructType =>
      castStruct(s, StructType(FileType.PUBLIC_FIELDS), s.indices.toArray).andThen { row =>
        val withInline = FileTypeCastUtils.appendInlineField(row.asInstanceOf[InternalRow])
        FileTypeCastUtils.validateFileTypeRow(withInline, s)
      }
    case _ =>
      throw QueryExecutionErrors.cannotCastError(from, FileType())
  }

  // Under TRY, a conversion that fails gives NULL in the value it fills: the result, an array
  // element, a map value or a struct field. An element, value or field that the target type
  // declares NOT NULL, or a map key, cannot hold NULL (`toNullable` is false), so its failure
  // reaches the conversion of the nearest enclosing value that can, or the result.
  private def cast(from: DataType, to: DataType, toNullable: Boolean): Any => Any = {
    if (!isTryCast || canUseLegacyCastForTryCast || !toNullable) {
      castInternal(from, to)
    } else {
      // Lazy, as this fails for types that do not convert, and the default value of a column is
      // evaluated without a type check.
      lazy val castFunc = castInternal(from, to)
      (input: Any) =>
        try {
          castFunc(input)
        } catch {
          case _: Exception =>
            null
        }
    }
  }

  // Whether Spark SQL can evaluation the try_cast as the legacy cast, so that no `try...catch`
  // is needed and the performance can be faster.
  private lazy val canUseLegacyCastForTryCast: Boolean = {
    if (!child.resolved) {
      false
    } else {
      (child.dataType, dataType) match {
        case (_: StringType, _: FractionalType) => true
        case (_: StringType, _: DatetimeType) => true
        case (_: StringType, UuidType) => true
        case _ => false
      }
    }
  }

  protected[this] lazy val cast: Any => Any = cast(childType, dataType, toNullable = true)

  protected override def nullSafeEval(input: Any): Any = cast(input)

  override def genCode(ctx: CodegenContext): ExprCode = {
    // If the cast does not change the structure, then we don't really need to cast anything.
    // We can return what the children return. Same thing should happen in the interpreted path.
    if (generatesChildCode) {
      child.genCode(ctx)
    } else {
      super.genCode(ctx)
    }
  }

  /** Whether `genCode` generates the child's code as this cast's, the cast changing nothing. */
  private[catalyst] def generatesChildCode: Boolean =
    Cast.returnsInput(childType, dataType)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval = child.genCode(ctx)
    val nullSafeCast = nullSafeCastFunction(childType, dataType, ctx)

    ev.copy(code = eval.code + castCode(ctx, eval.value, eval.isNull, ev.value, ev.isNull,
      dataType, nullSafeCast, resultNullable = true))
  }

  // The function arguments are: `input`, `result` and `resultIsNull`. We don't need `inputIsNull`
  // in parameter list, because the returned code will be put in null safe evaluation region.
  protected[this] type CastFunction = (ExprValue, ExprValue, ExprValue) => Block

  private[this] def nullSafeCastFunction(
      from: DataType,
      to: DataType,
      ctx: CodegenContext): CastFunction = to match {

    case _ if from == NullType => (c, evPrim, evNull) => code"$evNull = true;"
    case _ if to == from => (c, evPrim, evNull) => code"$evPrim = $c;"
    case _ if from.isInstanceOf[VariantType] => (c, evPrim, evNull) =>
      val tmp = ctx.freshVariable("tmp", classOf[Object])
      val dataTypeArg = ctx.addReferenceObj("dataType", to)
      val castArgsArg = ctx.addReferenceObj("castArgs", castArgs)
      val cls = classOf[variant.VariantGet].getName
      code"""
        Object $tmp = $cls.cast($c, $dataTypeArg, $castArgsArg);
        if ($tmp == null) {
          $evNull = true;
        } else {
          $evPrim = (${CodeGenerator.boxedType(to)})$tmp;
        }
      """
    case VariantType =>
      val cls = variant.VariantExpressionEvalUtils.getClass.getName.stripSuffix("$")
      val fromArg = ctx.addReferenceObj("from", from)
      (c, evPrim, evNull) => code"$evPrim = $cls.castToVariant($c, $fromArg);"
    case s: StringType =>
      (c, evPrim, _) => castToStringCode(from, ctx, s.constraint).apply(c, evPrim)
    case UuidType =>
      val stringUtils = UTF8StringUtils.getClass.getCanonicalName.stripSuffix("$")
      val sourceType = ctx.addReferenceObj("sourceType", from)
      val errorContext = getContextOrNullCode(ctx)
      (c, evPrim, evNull) =>
        code"""
          $evPrim = $stringUtils.toUuid($c, $sourceType, $ansiEnabled, $errorContext);
          $evNull = $evPrim == null;
        """
    case BinaryType => castToBinaryCode(from)
    case DateType => castToDateCode(from, ctx)
    case it: TimeType => castToTimeCode(from, it, ctx)
    case decimal: DecimalType => castToDecimalCode(from, decimal, ctx)
    case TimestampType => castToTimestampCode(from, ctx)
    case TimestampNTZType => castToTimestampNTZCode(from, ctx)
    case t: TimestampNTZNanosType => castToTimestampNTZNanosCode(from, t.precision, ctx)
    case t: TimestampLTZNanosType => castToTimestampLTZNanosCode(from, t.precision, ctx)
    case CalendarIntervalType => castToIntervalCode(from)
    case it: DayTimeIntervalType => castToDayTimeIntervalCode(from, it)
    case it: YearMonthIntervalType => castToYearMonthIntervalCode(from, it)
    case BooleanType => castToBooleanCode(from, ctx)
    case ByteType => castToByteCode(from, ctx)
    case ShortType => castToShortCode(from, ctx)
    case IntegerType => castToIntCode(from, ctx)
    case FloatType => castToFloatCode(from, ctx)
    case LongType => castToLongCode(from, ctx)
    case DoubleType => castToDoubleCode(from, ctx)
    case _: GeographyType => castToGeographyCode(from)
    case _: GeometryType => castToGeometryCode(from)

    case array: ArrayType =>
      castArrayCode(
        from.asInstanceOf[ArrayType].elementType, array.elementType, array.containsNull, ctx)
    case map: MapType => castMapCode(from.asInstanceOf[MapType], map, ctx)
    case struct: StructType if from.isInstanceOf[StructType] =>
      castStructCode(from.asInstanceOf[StructType], struct, Cast.sourceOrdinals(from, to), ctx)
    case StructLike(_) if Cast.returnsInput(from, to) =>
      (c, evPrim, evNull) => code"$evPrim = $c;"
    // See the comment in `castInternal`.
    case StructLike(_) =>
      castStructCode(
        Cast.toStructType(from), Cast.toStructType(to), Cast.sourceOrdinals(from, to), ctx)
    case udt: UserDefinedType[_] if udt.acceptsType(from) =>
      (c, evPrim, evNull) => code"$evPrim = $c;"
    case ft: FileType if ft.acceptsType(from) =>
      (c, evPrim, evNull) => code"$evPrim = $c;"
    case _: FileType => castToFileTypeCode(from, ctx)
    case _: UserDefinedType[_] =>
      throw QueryExecutionErrors.cannotCastError(from, to)
  }

  // The generated version of `castToFileType`.
  private[this] def castToFileTypeCode(from: DataType, ctx: CodegenContext): CastFunction =
    from match {
      case s: StructType =>
        val helperCls = FileTypeCastUtils.getClass.getName.stripSuffix("$")
        val sourceType = ctx.addReferenceObj("sourceType", s)
        val structCast = castStructCode(
          s, StructType(FileType.PUBLIC_FIELDS), s.indices.toArray, ctx)
        (input, result, resultIsNull) =>
          code"""
            ${structCast(input, result, resultIsNull)}
            $result = $helperCls.appendInlineField($result);
            $result = $helperCls.validateFileTypeRow($result, $sourceType);
          """
      case _ =>
        throw QueryExecutionErrors.cannotCastError(from, FileType())
    }

  // Since we need to cast input expressions recursively inside ComplexTypes, such as Map's
  // Key and Value, Struct's field, we need to name out all the variable names involved in a cast.
  // Under TRY, only a result that can be NULL (`resultNullable`) catches the failure of its
  // conversion, as in the interpreted `cast`.
  protected[this] def castCode(ctx: CodegenContext, input: ExprValue, inputIsNull: ExprValue,
    result: ExprValue, resultIsNull: ExprValue, resultType: DataType, cast: CastFunction,
    resultNullable: Boolean): Block = {
    val javaType = JavaCode.javaType(resultType)
    val catchesFailure = isTryCast && !canUseLegacyCastForTryCast && resultNullable
    val castCodeWithTryCatchIfNeeded = if (!catchesFailure) {
      s"${cast(input, result, resultIsNull)}"
    } else {
      s"""
         |try {
         |  ${cast(input, result, resultIsNull)}
         |} catch (Exception e) {
         |  $resultIsNull = true;
         |}
         |""".stripMargin
    }
    code"""
      boolean $resultIsNull = $inputIsNull;
      $javaType $result = ${CodeGenerator.defaultValue(resultType)};
      if (!$inputIsNull) {
        $castCodeWithTryCatchIfNeeded
      }
    """
  }

  private[this] def castToBinaryCode(from: DataType): CastFunction = from match {
    case _: StringType =>
      (c, evPrim, evNull) =>
        code"$evPrim = $c.getBytes();"
    case _: IntegralType =>
      (c, evPrim, evNull) =>
        code"$evPrim = ${NumberConverter.getClass.getName.stripSuffix("$")}.toBinary($c);"
  }

  // Registers the session `zoneId` as a codegen reference object and returns a handle to it.
  // Kept as a method (rather than a pre-`match` val) so the reference is only added for the arms
  // that actually need the session time zone, not for zone-independent casts.
  private[this] def zoneIdValue(ctx: CodegenContext): GlobalValue = {
    val zoneIdClass = classOf[ZoneId]
    JavaCode.global(ctx.addReferenceObj("zoneId", zoneId, zoneIdClass.getName), zoneIdClass)
  }

  private[this] def castToDateCode(
      from: DataType,
      ctx: CodegenContext): CastFunction = {
    from match {
      case _: StringType =>
        val intOpt = ctx.freshVariable("intOpt", classOf[Option[Integer]])
        (c, evPrim, evNull) =>
          if (ansiEnabled) {
            val errorContext = getContextOrNullCode(ctx)
            code"""
              $evPrim = $dateTimeUtilsCls.stringToDateAnsi($c, $errorContext);
            """
          } else {
            code"""
              scala.Option $intOpt = $dateTimeUtilsCls.stringToDate($c);
              if ($intOpt.isDefined()) {
                $evPrim = ((Integer) $intOpt.get()).intValue();
              } else {
                $evNull = true;
              }
            """
          }

      case TimestampType =>
        val zid = zoneIdValue(ctx)
        (c, evPrim, evNull) =>
          code"""$evPrim = $dateTimeUtilsCls.microsToDays($c, $zid);"""
      case TimestampNTZType =>
        (c, evPrim, evNull) =>
          code"$evPrim = $dateTimeUtilsCls.microsToDays($c, java.time.ZoneOffset.UTC);"
      case _: TimestampLTZNanosType =>
        val zid = zoneIdValue(ctx)
        (c, evPrim, evNull) =>
          code"$evPrim = $dateTimeUtilsCls.microsToDays($c.epochMicros, $zid);"
      case _: TimestampNTZNanosType =>
        (c, evPrim, evNull) =>
          code"$evPrim = $dateTimeUtilsCls.microsToDays($c.epochMicros, java.time.ZoneOffset.UTC);"
      case _ =>
        (c, evPrim, evNull) => code"$evNull = true;"
    }
  }

  private[this] def castToTimeCode(
      from: DataType,
      to: TimeType,
      ctx: CodegenContext): CastFunction = {
    from match {
      case _: StringType =>
        val longOpt = ctx.freshVariable("longOpt", classOf[Option[Long]])
        (c, evPrim, evNull) =>
          if (ansiEnabled) {
            val errorContext = getContextOrNullCode(ctx)
            code"""
              $evPrim = $dateTimeUtilsCls.truncateTimeToPrecision(
                $dateTimeUtilsCls.stringToTimeAnsi($c, ${to.precision}, $errorContext),
                ${to.precision});
            """
          } else {
            code"""
              scala.Option $longOpt = $dateTimeUtilsCls.stringToTime($c);
              if ($longOpt.isDefined()) {
                $evPrim = $dateTimeUtilsCls.truncateTimeToPrecision(
                  ((Long) $longOpt.get()).longValue(), ${to.precision});
              } else {
                $evNull = true;
              }
            """
          }
      case _: TimeType =>
        (nanos, evPrim, _) =>
          code"""
            $evPrim = $dateTimeUtilsCls.truncateTimeToPrecision($nanos, ${to.precision});
          """
      case TimestampNTZType =>
        (c, evPrim, _) =>
          code"""
            $evPrim = $dateTimeUtilsCls.truncateTimeToPrecision(
              $dateTimeUtilsCls.timestampNTZToNanosOfDay($c), ${to.precision});
          """
      case _: TimestampNTZNanosType =>
        (c, evPrim, _) =>
          code"""
            $evPrim = $dateTimeUtilsCls.truncateTimeToPrecision(
              $dateTimeUtilsCls.timestampNTZNanosToNanosOfDay($c), ${to.precision});
          """
      case TimestampType =>
        val zid = zoneIdValue(ctx)
        (c, evPrim, _) =>
          code"""
            $evPrim = $dateTimeUtilsCls.truncateTimeToPrecision(
              $dateTimeUtilsCls.timestampToNanosOfDay($c, $zid), ${to.precision});
          """
      case _: TimestampLTZNanosType =>
        val zid = zoneIdValue(ctx)
        (c, evPrim, _) =>
          code"""
            $evPrim = $dateTimeUtilsCls.truncateTimeToPrecision(
              $dateTimeUtilsCls.timestampLTZNanosToNanosOfDay($c, $zid), ${to.precision});
          """
      // Unreachable for valid casts (see castToTime). Fail fast at codegen time instead of
      // silently emitting a null, matching the interpreted path.
      case _ =>
        throw SparkException.internalError(s"Cannot cast $from to ${to.typeName}.")
    }
  }

  private[this] def changePrecision(
      d: ExprValue,
      decimalType: DecimalType,
      evPrim: ExprValue,
      evNull: ExprValue,
      canNullSafeCast: Boolean,
      ctx: CodegenContext,
      nullOnOverflow: Boolean): Block = {
    if (canNullSafeCast) {
      code"""
         |$d.changePrecision(${decimalType.precision}, ${decimalType.scale});
         |$evPrim = $d;
       """.stripMargin
    } else if (nullOnOverflow) {
      code"""
         |if ($d.changePrecision(${decimalType.precision}, ${decimalType.scale})) {
         |  $evPrim = $d;
         |} else {
         |  $evNull = true;
         |}
       """.stripMargin
    } else {
      val errorContextCode = getContextOrNullCode(ctx)
      val castUtils = classOf[CastUtils].getName
      code"""
         |$evPrim = $castUtils.changePrecisionExact(
         |  $d, ${decimalType.precision}, ${decimalType.scale}, $errorContextCode);
       """.stripMargin
    }
  }

  private[this] def changePrecision(
      d: ExprValue,
      decimalType: DecimalType,
      evPrim: ExprValue,
      evNull: ExprValue,
      canNullSafeCast: Boolean,
      ctx: CodegenContext): Block = {
    changePrecision(d, decimalType, evPrim, evNull, canNullSafeCast, ctx, !ansiEnabled)
  }

  private[this] def castToDecimalCode(
      from: DataType,
      target: DecimalType,
      ctx: CodegenContext): CastFunction = {
    val tmp = ctx.freshVariable("tmpDecimal", classOf[Decimal])
    val canNullSafeCast = Cast.canNullSafeCastToDecimal(from, target)
    from match {
      case _: StringType if !ansiEnabled =>
        (c, evPrim, evNull) =>
          code"""
              Decimal $tmp = Decimal.fromString($c);
              if ($tmp == null) {
                $evNull = true;
              } else {
                ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx)}
              }
          """
      case _: StringType if ansiEnabled =>
        val errorContext = getContextOrNullCode(ctx)
        val toType = ctx.addReferenceObj("toType", target)
        (c, evPrim, evNull) =>
          code"""
              Decimal $tmp = Decimal.fromStringANSI($c, $toType, $errorContext);
              ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx)}
          """
      case BooleanType =>
        (c, evPrim, evNull) =>
          code"""
            Decimal $tmp = $c ? Decimal.apply(1) : Decimal.apply(0);
            ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx)}
          """
      case DateType =>
        // date can't cast to decimal in Hive
        (c, evPrim, evNull) => code"$evNull = true;"
      case TimestampType =>
        (c, evPrim, evNull) =>
          code"""
            Decimal $tmp = Decimal.apply($c, 19, 6);
            ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx)}
          """
      case _: TimeType =>
        (c, evPrim, evNull) =>
          code"""
            Decimal $tmp = Decimal.apply($c, 14, 9);
            ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx)}
          """
      case DecimalType() =>
        (c, evPrim, evNull) =>
          code"""
            Decimal $tmp = $c.clone();
            ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx)}
          """
      case x: IntegralType =>
        (c, evPrim, evNull) =>
          code"""
            Decimal $tmp = Decimal.apply((long) $c);
            ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx)}
          """
      case x: FractionalType =>
        // All other numeric types can be represented precisely as Doubles
        (c, evPrim, evNull) =>
          code"""
            try {
              Decimal $tmp = Decimal.apply(scala.math.BigDecimal.valueOf((double) $c));
              ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx)}
            } catch (java.lang.NumberFormatException e) {
              $evNull = true;
            }
          """
      case x: DayTimeIntervalType =>
        (c, evPrim, evNull) =>
          val u = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
          code"""
            Decimal $tmp = $u.dayTimeIntervalToDecimal($c, (byte)${x.endField});
            ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx, false)}
          """
      case x: YearMonthIntervalType =>
        (c, evPrim, evNull) =>
          val u = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
          val tmpYm = ctx.freshVariable("tmpYm", classOf[Int])
          code"""
            int $tmpYm = $u.yearMonthIntervalToInt($c, (byte)${x.startField}, (byte)${x.endField});
            Decimal $tmp = Decimal.apply($tmpYm);
            ${changePrecision(tmp, target, evPrim, evNull, canNullSafeCast, ctx, false)}
          """
    }
  }

  private[this] def castToTimestampCode(
      from: DataType,
      ctx: CodegenContext): CastFunction = from match {
    case _: StringType =>
      val zid = zoneIdValue(ctx)
      val longOpt = ctx.freshVariable("longOpt", classOf[Option[Long]])
      (c, evPrim, evNull) =>
        if (ansiEnabled) {
          val errorContext = getContextOrNullCode(ctx)
          code"""
            $evPrim = $dateTimeUtilsCls.stringToTimestampAnsi($c, $zid, $errorContext);
           """
        } else {
          code"""
            scala.Option $longOpt = $dateTimeUtilsCls.stringToTimestamp($c, $zid);
            if ($longOpt.isDefined()) {
              $evPrim = ((Long) $longOpt.get()).longValue();
            } else {
              $evNull = true;
            }
           """
        }
    case BooleanType =>
      (c, evPrim, evNull) => code"$evPrim = $c ? 1L : 0L;"
    case _: IntegralType =>
      (c, evPrim, evNull) => code"$evPrim = ${longToTimeStampCode(c)};"
    case DateType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"""$evPrim = $dateTimeUtilsCls.daysToMicros($c, $zid);"""
    case TimestampNTZType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.convertTz($c, $zid, java.time.ZoneOffset.UTC);"
    case _: TimestampLTZNanosType =>
      (c, evPrim, evNull) => code"$evPrim = $c.epochMicros;"
    case _: TimestampNTZNanosType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.convertTz($c.epochMicros, $zid, java.time.ZoneOffset.UTC);"
    case DecimalType() =>
      (c, evPrim, evNull) => code"$evPrim = ${decimalToTimestampCode(c)};"
    case DoubleType =>
      (c, evPrim, evNull) =>
        if (ansiEnabled) {
          val errorContext = getContextOrNullCode(ctx)
          code"$evPrim = $dateTimeUtilsCls.doubleToTimestampAnsi($c, $errorContext);"
        } else {
          code"""
            if (Double.isNaN($c) || Double.isInfinite($c)) {
              $evNull = true;
            } else {
              $evPrim = (long)($c * $MICROS_PER_SECOND);
            }
          """
        }
    case FloatType =>
      (c, evPrim, evNull) =>
        if (ansiEnabled) {
          val errorContext = getContextOrNullCode(ctx)
          code"$evPrim = $dateTimeUtilsCls.doubleToTimestampAnsi((double)$c, $errorContext);"
        } else {
          code"""
            if (Float.isNaN($c) || Float.isInfinite($c)) {
              $evNull = true;
            } else {
              $evPrim = (long)((double)$c * $MICROS_PER_SECOND);
            }
          """
        }
    case _: TimeType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.makeTimestamp(" +
          code"$dateTimeUtilsCls.currentDate($zid), $c, $zid);"
  }

  private[this] def castToTimestampNTZCode(
      from: DataType,
      ctx: CodegenContext): CastFunction = from match {
    case _: StringType =>
      val longOpt = ctx.freshVariable("longOpt", classOf[Option[Long]])
      (c, evPrim, evNull) =>
        if (ansiEnabled) {
          val errorContext = getContextOrNullCode(ctx)
          code"""
            $evPrim = $dateTimeUtilsCls.stringToTimestampWithoutTimeZoneAnsi($c, $errorContext);
           """
        } else {
          code"""
            scala.Option $longOpt = $dateTimeUtilsCls.stringToTimestampWithoutTimeZone($c);
            if ($longOpt.isDefined()) {
              $evPrim = ((Long) $longOpt.get()).longValue();
            } else {
              $evNull = true;
            }
           """
        }
    case DateType =>
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.daysToMicros($c, java.time.ZoneOffset.UTC);"
    case TimestampType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.convertTz($c, java.time.ZoneOffset.UTC, $zid);"
    case _: TimestampNTZNanosType =>
      (c, evPrim, evNull) => code"$evPrim = $c.epochMicros;"
    case _: TimestampLTZNanosType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.convertTz($c.epochMicros, java.time.ZoneOffset.UTC, $zid);"
    case _: TimeType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.makeTimestampNTZ($dateTimeUtilsCls.currentDate($zid), $c);"
  }

  private[this] def castToTimestampLTZNanosCode(
      from: DataType,
      precision: Int,
      ctx: CodegenContext): CastFunction = from match {
    case _: StringType =>
      val zid = zoneIdValue(ctx)
      val tsOpt = ctx.freshVariable("tsOpt", classOf[Option[TimestampNanosVal]])
      (c, evPrim, evNull) =>
        if (ansiEnabled) {
          val errorContext = getContextOrNullCode(ctx)
          code"""
            $evPrim = $dateTimeUtilsCls.stringToTimestampLTZNanosAnsi(
              $c, $precision, $zid, $errorContext);
           """
        } else {
          code"""
            scala.Option<TimestampNanosVal> $tsOpt =
              $dateTimeUtilsCls.stringToTimestampLTZNanos($c, $precision, $zid);
            if ($tsOpt.isDefined()) {
              $evPrim = (TimestampNanosVal) $tsOpt.get();
            } else {
              $evNull = true;
            }
           """
        }
    case TimestampType =>
      (c, evPrim, evNull) =>
        code"$evPrim = TimestampNanosVal.fromParts($c, (short) 0);"
    case TimestampNTZType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = TimestampNanosVal.fromParts(" +
          code"$dateTimeUtilsCls.convertTz($c, $zid, java.time.ZoneOffset.UTC), (short) 0);"
    case _: TimestampLTZNanosType =>
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.truncateTimestampNanosToPrecision($c, $precision);"
    case _: TimestampNTZNanosType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.timestampNTZNanosToLTZNanos($c, $zid, $precision);"
    case DateType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = TimestampNanosVal.fromParts(" +
          code"$dateTimeUtilsCls.daysToMicros($c, $zid), (short) 0);"
    case _: TimeType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.makeTimestampLTZNanos(" +
          code"$dateTimeUtilsCls.currentDate($zid), $c, $precision, $zid);"
  }

  private[this] def castToTimestampNTZNanosCode(
      from: DataType,
      precision: Int,
      ctx: CodegenContext): CastFunction = from match {
    case _: StringType =>
      val tsOpt = ctx.freshVariable("tsOpt", classOf[Option[TimestampNanosVal]])
      (c, evPrim, evNull) =>
        if (ansiEnabled) {
          val errorContext = getContextOrNullCode(ctx)
          code"""
            $evPrim = $dateTimeUtilsCls.stringToTimestampNTZNanosAnsi(
              $c, $precision, $errorContext);
           """
        } else {
          code"""
            scala.Option<TimestampNanosVal> $tsOpt =
              $dateTimeUtilsCls.stringToTimestampNTZNanos($c, $precision, true);
            if ($tsOpt.isDefined()) {
              $evPrim = (TimestampNanosVal) $tsOpt.get();
            } else {
              $evNull = true;
            }
           """
        }
    case TimestampNTZType =>
      (c, evPrim, evNull) =>
        code"$evPrim = TimestampNanosVal.fromParts($c, (short) 0);"
    case TimestampType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = TimestampNanosVal.fromParts(" +
          code"$dateTimeUtilsCls.convertTz($c, java.time.ZoneOffset.UTC, $zid), (short) 0);"
    case _: TimestampNTZNanosType =>
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.truncateTimestampNanosToPrecision($c, $precision);"
    case _: TimestampLTZNanosType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.timestampLTZNanosToNTZNanos($c, $zid, $precision);"
    case DateType =>
      (c, evPrim, evNull) =>
        code"$evPrim = TimestampNanosVal.fromParts(" +
          code"$dateTimeUtilsCls.daysToMicros($c, java.time.ZoneOffset.UTC), (short) 0);"
    case _: TimeType =>
      val zid = zoneIdValue(ctx)
      (c, evPrim, evNull) =>
        code"$evPrim = $dateTimeUtilsCls.makeTimestampNTZNanos(" +
          code"$dateTimeUtilsCls.currentDate($zid), $c, $precision);"
  }

  private[this] def castToIntervalCode(from: DataType): CastFunction = from match {
    case _: StringType =>
      val util = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      (c, evPrim, evNull) =>
        code"""$evPrim = $util.safeStringToInterval($c);
           if (${evPrim} == null) {
             ${evNull} = true;
           }
         """.stripMargin

  }

  private[this] def castToDayTimeIntervalCode(
      from: DataType,
      it: DayTimeIntervalType): CastFunction = from match {
    case _: StringType =>
      val util = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      (c, evPrim, _) =>
        code"""
          $evPrim = $util.castStringToDTInterval($c, (byte)${it.startField}, (byte)${it.endField});
        """
    case _: DayTimeIntervalType =>
      val util = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      (c, evPrim, _) =>
        code"""
          $evPrim = $util.durationToMicros($util.microsToDuration($c), (byte)${it.endField});
        """
    case x: IntegralType =>
      val iu = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      if (x == LongType) {
        (c, evPrim, _) =>
          code"""
            $evPrim = $iu.longToDayTimeInterval($c, (byte)${it.startField}, (byte)${it.endField});
          """
      } else {
        (c, evPrim, _) =>
          code"""
            $evPrim = $iu.intToDayTimeInterval($c, (byte)${it.startField}, (byte)${it.endField});
          """
      }
    case DecimalType.Fixed(p, s) =>
      val iu = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      (c, evPrim, _) =>
        code"""
          $evPrim = $iu.decimalToDayTimeInterval(
            $c, $p, $s, (byte)${it.startField}, (byte)${it.endField});
        """
  }

  private[this] def castToYearMonthIntervalCode(
      from: DataType,
      it: YearMonthIntervalType): CastFunction = from match {
    case _: StringType =>
      val util = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      (c, evPrim, _) =>
        code"""
          $evPrim = $util.castStringToYMInterval($c, (byte)${it.startField}, (byte)${it.endField});
        """
    case _: YearMonthIntervalType =>
      val util = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      (c, evPrim, _) =>
        code"""
          $evPrim = $util.periodToMonths($util.monthsToPeriod($c), (byte)${it.endField});
        """
    case x: IntegralType =>
      val iu = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      if (x == LongType) {
        (c, evPrim, _) =>
          code"""
            $evPrim = $iu.longToYearMonthInterval($c, (byte)${it.startField}, (byte)${it.endField});
          """
      } else {
        (c, evPrim, _) =>
          code"""
            $evPrim = $iu.intToYearMonthInterval($c, (byte)${it.startField}, (byte)${it.endField});
          """
      }
    case DecimalType.Fixed(p, s) =>
      val iu = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      (c, evPrim, _) =>
        code"""
          $evPrim = $iu.decimalToYearMonthInterval(
            $c, $p, $s, (byte)${it.startField}, (byte)${it.endField});
        """
  }

  private[this] def decimalToTimestampCode(d: ExprValue): Block = {
    val block = inline"new java.math.BigDecimal($MICROS_PER_SECOND)"
    code"($d.toBigDecimal().bigDecimal().multiply($block)).longValue()"
  }
  private[this] def longToTimeStampCode(l: ExprValue): Block =
    code"java.util.concurrent.TimeUnit.SECONDS.toMicros($l)"
  private[this] def timestampToLongCode(ts: ExprValue): Block =
    code"java.lang.Math.floorDiv($ts, $MICROS_PER_SECOND)"
  private[this] def timestampToDoubleCode(ts: ExprValue): Block =
    code"$ts / (double)$MICROS_PER_SECOND"

  private[this] def timeToLongCode(timeValue: ExprValue): Block =
    code"Math.floorDiv($timeValue, ${NANOS_PER_SECOND}L)"

  private[this] def castToBooleanCode(
      from: DataType,
      ctx: CodegenContext): CastFunction = from match {
    case _: StringType if ansiEnabled =>
      val stringUtils = UTF8StringUtils.getClass.getCanonicalName.stripSuffix("$")
      val errorContext = getContextOrNullCode(ctx)
      (c, evPrim, _) => code"$evPrim = $stringUtils.toBooleanExact($c, $errorContext);"
    case _: StringType =>
      val stringUtils = inline"${StringUtils.getClass.getName.stripSuffix("$")}"
      (c, evPrim, evNull) =>
        code"""
          if ($stringUtils.isTrueString($c)) {
            $evPrim = true;
          } else if ($stringUtils.isFalseString($c)) {
            $evPrim = false;
          } else {
            $evNull = true;
          }
        """
    case TimestampType =>
      (c, evPrim, evNull) => code"$evPrim = $c != 0;"
    case DateType =>
      // Hive would return null when cast from date to boolean
      (c, evPrim, evNull) => code"$evNull = true;"
    case DecimalType() =>
      (c, evPrim, evNull) => code"$evPrim = !$c.isZero();"
    case n: NumericType =>
      (c, evPrim, evNull) => code"$evPrim = $c != 0;"
  }

  private[this] def castTimestampToIntegralTypeCode(
      ctx: CodegenContext,
      integralType: String,
      from: DataType,
      to: DataType): CastFunction = {

    val longValue = ctx.freshName("longValue")
    val fromDt = ctx.addReferenceObj("from", from, from.getClass.getName)
    val toDt = ctx.addReferenceObj("to", to, to.getClass.getName)

    (c, evPrim, evNull) =>
      val overflow = if (ansiEnabled) {
        code"""throw QueryExecutionErrors.castingCauseOverflowError($c, $fromDt, $toDt);"""
      } else {
        code"$evNull = true;"
      }

      code"""
          long $longValue = ${timestampToLongCode(c)};
          if ($longValue == ($integralType) $longValue) {
            $evPrim = ($integralType) $longValue;
          } else {
            $overflow
          }
        """
  }

  private[this] def castTimeToIntegralTypeCode(
      ctx: CodegenContext,
      integralType: String,
      from: DataType,
      to: DataType): CastFunction = {

    val longValue = ctx.freshName("longValue")
    val fromDt = ctx.addReferenceObj("from", from, from.getClass.getName)
    val toDt = ctx.addReferenceObj("to", to, to.getClass.getName)

    (c, evPrim, evNull) =>
      val overflow = if (ansiEnabled) {
        code"""throw QueryExecutionErrors.castingCauseOverflowError($c, $fromDt, $toDt);"""
      } else {
        code"$evNull = true;"
      }

      code"""
      long $longValue = ${timeToLongCode(c)};
      if ($longValue == ($integralType) $longValue) {
        $evPrim = ($integralType) $longValue;
      } else {
        $overflow
      }
    """
  }

  private[this] def castDayTimeIntervalToIntegralTypeCode(
      startField: Byte,
      endField: Byte,
      integralType: String): CastFunction = {
    val util = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
    (c, evPrim, _) =>
      code"""
        $evPrim = $util.dayTimeIntervalTo$integralType($c, (byte)$startField, (byte)$endField);
      """
  }

  private[this] def castYearMonthIntervalToIntegralTypeCode(
      startField: Byte,
      endField: Byte,
      integralType: String): CastFunction = {
    val util = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
    (c, evPrim, _) =>
      code"""
        $evPrim = $util.yearMonthIntervalTo$integralType($c, (byte)$startField, (byte)$endField);
      """
  }

  private[this] def castDecimalToIntegralTypeCode(integralType: String): CastFunction = {
    if (ansiEnabled) {
      (c, evPrim, _) => code"$evPrim = $c.roundTo${integralType.capitalize}();"
    } else {
      (c, evPrim, _) => code"$evPrim = $c.to${integralType.capitalize}();"
    }
  }

  private[this] def castIntegralTypeToIntegralTypeExactCode(
      ctx: CodegenContext,
      integralType: String,
      from: DataType,
      to: DataType): CastFunction = {
    assert(ansiEnabled)
    if (integralType == "int") {
      // Integral -> Int: call the existing *ExactNumeric.toInt directly. It already does the
      // bounds check and throws castingCauseOverflowError -- same as the inline body.
      // Only LongType reaches this branch today (`castToIntCode` gates on `case LongType`).
      val numericObj = (from match {
        case LongType => LongExactNumeric
        case _ => throw SparkException.internalError(
          s"Unexpected source type $from for castIntegralTypeToIntegralTypeExactCode int branch")
      }).getClass.getCanonicalName.stripSuffix("$")
      (c, evPrim, _) => code"$evPrim = $numericObj.toInt($c);"
    } else {
      // Byte / short narrowing: call the matching CastUtils helper. Existing *ExactNumeric
      // objects don't expose cross-type narrowing to byte / short (their toByte / toShort are
      // same-type identities), so a Java helper is the cleanest fit.
      val castUtils = classOf[CastUtils].getName
      val method = s"${integralPrefix(from)}To${integralType.capitalize}Exact"
      (c, evPrim, _) => code"$evPrim = $castUtils.$method($c);"
    }
  }

  private[this] def castFractionToIntegralTypeCode(
      ctx: CodegenContext,
      integralType: String,
      from: DataType,
      to: DataType): CastFunction = {
    assert(ansiEnabled)
    if (integralType == "int" || integralType == "long") {
      // Float/Double -> Int/Long: call FloatExactNumeric/DoubleExactNumeric.toInt/toLong
      // directly. Each already does the floor/ceil bounds check and throws
      // castingCauseOverflowError -- same as the inline body.
      val numericObj = (from match {
        case FloatType => FloatExactNumeric
        case DoubleType => DoubleExactNumeric
        case _ => throw SparkException.internalError(
          s"Unexpected source type $from for castFractionToIntegralTypeCode")
      }).getClass.getCanonicalName.stripSuffix("$")
      val method = s"to${integralType.capitalize}"
      (c, evPrim, _) => code"$evPrim = $numericObj.$method($c);"
    } else {
      // Float / double -> byte / short: same rationale as the integral byte / short branch
      // above -- no equivalent *ExactNumeric API, so route through CastUtils.
      val castUtils = classOf[CastUtils].getName
      val method = s"${fractionalPrefix(from)}To${integralType.capitalize}Exact"
      (c, evPrim, _) => code"$evPrim = $castUtils.$method($c);"
    }
  }

  private[this] def integralPrefix(from: DataType): String = from match {
    case ShortType => "short"
    case IntegerType => "int"
    case LongType => "long"
    case _ => throw SparkException.internalError(
      s"Unexpected source type $from for castIntegralTypeToIntegralTypeExactCode")
  }

  private[this] def fractionalPrefix(from: DataType): String = from match {
    case FloatType => "float"
    case DoubleType => "double"
    case _ => throw SparkException.internalError(
      s"Unexpected source type $from for castFractionToIntegralTypeCode")
  }

  private[this] def castToByteCode(from: DataType, ctx: CodegenContext): CastFunction = from match {
    case _: StringType if ansiEnabled =>
      val stringUtils = UTF8StringUtils.getClass.getCanonicalName.stripSuffix("$")
      val errorContext = getContextOrNullCode(ctx)
      (c, evPrim, evNull) => code"$evPrim = $stringUtils.toByteExact($c, $errorContext);"
    case _: StringType =>
      val wrapper = ctx.freshVariable("intWrapper", classOf[UTF8String.IntWrapper])
      (c, evPrim, evNull) =>
        code"""
          UTF8String.IntWrapper $wrapper = new UTF8String.IntWrapper();
          if ($c.toByte($wrapper)) {
            $evPrim = (byte) $wrapper.value;
          } else {
            $evNull = true;
          }
          $wrapper = null;
        """
    case BooleanType =>
      (c, evPrim, evNull) => code"$evPrim = $c ? (byte) 1 : (byte) 0;"
    case DateType =>
      (c, evPrim, evNull) => code"$evNull = true;"
    case TimestampType => castTimestampToIntegralTypeCode(ctx, "byte", from, ByteType)
    case _: TimeType => castTimeToIntegralTypeCode(ctx, "byte", from, ByteType)
    case DecimalType() => castDecimalToIntegralTypeCode("byte")
    case ShortType | IntegerType | LongType if ansiEnabled =>
      castIntegralTypeToIntegralTypeExactCode(ctx, "byte", from, ByteType)
    case FloatType | DoubleType if ansiEnabled =>
      castFractionToIntegralTypeCode(ctx, "byte", from, ByteType)
    case x: NumericType =>
      (c, evPrim, evNull) => code"$evPrim = (byte) $c;"
    case x: DayTimeIntervalType =>
      castDayTimeIntervalToIntegralTypeCode(x.startField, x.endField, "Byte")
    case x: YearMonthIntervalType =>
      castYearMonthIntervalToIntegralTypeCode(x.startField, x.endField, "Byte")
  }

  private[this] def castToShortCode(
      from: DataType,
      ctx: CodegenContext): CastFunction = from match {
    case _: StringType if ansiEnabled =>
      val stringUtils = UTF8StringUtils.getClass.getCanonicalName.stripSuffix("$")
      val errorContext = getContextOrNullCode(ctx)
      (c, evPrim, evNull) => code"$evPrim = $stringUtils.toShortExact($c, $errorContext);"
    case _: StringType =>
      val wrapper = ctx.freshVariable("intWrapper", classOf[UTF8String.IntWrapper])
      (c, evPrim, evNull) =>
        code"""
          UTF8String.IntWrapper $wrapper = new UTF8String.IntWrapper();
          if ($c.toShort($wrapper)) {
            $evPrim = (short) $wrapper.value;
          } else {
            $evNull = true;
          }
          $wrapper = null;
        """
    case BooleanType =>
      (c, evPrim, evNull) => code"$evPrim = $c ? (short) 1 : (short) 0;"
    case DateType =>
      (c, evPrim, evNull) => code"$evNull = true;"
    case TimestampType => castTimestampToIntegralTypeCode(ctx, "short", from, ShortType)
    case _: TimeType => castTimeToIntegralTypeCode(ctx, "short", from, ShortType)
    case DecimalType() => castDecimalToIntegralTypeCode("short")
    case IntegerType | LongType if ansiEnabled =>
      castIntegralTypeToIntegralTypeExactCode(ctx, "short", from, ShortType)
    case FloatType | DoubleType if ansiEnabled =>
      castFractionToIntegralTypeCode(ctx, "short", from, ShortType)
    case x: NumericType =>
      (c, evPrim, evNull) => code"$evPrim = (short) $c;"
    case x: DayTimeIntervalType =>
      castDayTimeIntervalToIntegralTypeCode(x.startField, x.endField, "Short")
    case x: YearMonthIntervalType =>
      castYearMonthIntervalToIntegralTypeCode(x.startField, x.endField, "Short")
  }

  private[this] def castToIntCode(from: DataType, ctx: CodegenContext): CastFunction = from match {
    case _: StringType if ansiEnabled =>
      val stringUtils = UTF8StringUtils.getClass.getCanonicalName.stripSuffix("$")
      val errorContext = getContextOrNullCode(ctx)
      (c, evPrim, evNull) => code"$evPrim = $stringUtils.toIntExact($c, $errorContext);"
    case _: StringType =>
      val wrapper = ctx.freshVariable("intWrapper", classOf[UTF8String.IntWrapper])
      (c, evPrim, evNull) =>
        code"""
          UTF8String.IntWrapper $wrapper = new UTF8String.IntWrapper();
          if ($c.toInt($wrapper)) {
            $evPrim = $wrapper.value;
          } else {
            $evNull = true;
          }
          $wrapper = null;
        """
    case BooleanType =>
      (c, evPrim, evNull) => code"$evPrim = $c ? 1 : 0;"
    case DateType =>
      (c, evPrim, evNull) => code"$evNull = true;"
    case TimestampType => castTimestampToIntegralTypeCode(ctx, "int", from, IntegerType)
    case _: TimeType =>
      (c, evPrim, _) => code"$evPrim = (int) ${timeToLongCode(c)};"
    case DecimalType() => castDecimalToIntegralTypeCode("int")
    case LongType if ansiEnabled =>
      castIntegralTypeToIntegralTypeExactCode(ctx, "int", from, IntegerType)
    case FloatType | DoubleType if ansiEnabled =>
      castFractionToIntegralTypeCode(ctx, "int", from, IntegerType)
    case x: NumericType =>
      (c, evPrim, evNull) => code"$evPrim = (int) $c;"
    case x: DayTimeIntervalType =>
      castDayTimeIntervalToIntegralTypeCode(x.startField, x.endField, "Int")
    case x: YearMonthIntervalType =>
      castYearMonthIntervalToIntegralTypeCode(x.startField, x.endField, "Int")
  }

  private[this] def castToLongCode(from: DataType, ctx: CodegenContext): CastFunction = from match {
    case _: StringType if ansiEnabled =>
      val stringUtils = UTF8StringUtils.getClass.getCanonicalName.stripSuffix("$")
      val errorContext = getContextOrNullCode(ctx)
      (c, evPrim, evNull) => code"$evPrim = $stringUtils.toLongExact($c, $errorContext);"
    case _: StringType =>
      val wrapper = ctx.freshVariable("longWrapper", classOf[UTF8String.LongWrapper])
      (c, evPrim, evNull) =>
        code"""
          UTF8String.LongWrapper $wrapper = new UTF8String.LongWrapper();
          if ($c.toLong($wrapper)) {
            $evPrim = $wrapper.value;
          } else {
            $evNull = true;
          }
          $wrapper = null;
        """
    case BooleanType =>
      (c, evPrim, evNull) => code"$evPrim = $c ? 1L : 0L;"
    case DateType =>
      (c, evPrim, evNull) => code"$evNull = true;"
    case TimestampType =>
      (c, evPrim, evNull) => code"$evPrim = (long) ${timestampToLongCode(c)};"
    case _: TimeType =>
      (c, evPrim, evNull) => code"$evPrim = (long) ${timeToLongCode(c)};"
    case DecimalType() => castDecimalToIntegralTypeCode("long")
    case FloatType | DoubleType if ansiEnabled =>
      castFractionToIntegralTypeCode(ctx, "long", from, LongType)
    case x: NumericType =>
      (c, evPrim, evNull) => code"$evPrim = (long) $c;"
    case x: DayTimeIntervalType =>
      castDayTimeIntervalToIntegralTypeCode(x.startField, x.endField, "Long")
    case x: YearMonthIntervalType =>
      castYearMonthIntervalToIntegralTypeCode(x.startField, x.endField, "Int")
  }

  private[this] def castToFloatCode(from: DataType, ctx: CodegenContext): CastFunction = {
    from match {
      case _: StringType =>
        (c, evPrim, evNull) =>
          if (ansiEnabled) {
            val castUtils = classOf[CastUtils].getName
            val errorContext = getContextOrNullCode(ctx)
            code"$evPrim = $castUtils.stringToFloatExact($c, $errorContext);"
          } else {
            val floatStr = ctx.freshVariable("floatStr", StringType)
            code"""
            final String $floatStr = $c.toString();
            try {
              $evPrim = Float.valueOf($floatStr);
            } catch (java.lang.NumberFormatException e) {
              final Float f = (Float) Cast.processFloatingPointSpecialLiterals($floatStr, true);
              if (f == null) {
                $evNull = true;
              } else {
                $evPrim = f.floatValue();
              }
            }
          """
          }
      case BooleanType =>
        (c, evPrim, evNull) => code"$evPrim = $c ? 1.0f : 0.0f;"
      case DateType =>
        (c, evPrim, evNull) => code"$evNull = true;"
      case TimestampType =>
        (c, evPrim, evNull) => code"$evPrim = (float) (${timestampToDoubleCode(c)});"
      case DecimalType() =>
        (c, evPrim, evNull) => code"$evPrim = $c.toFloat();"
      case x: NumericType =>
        (c, evPrim, evNull) => code"$evPrim = (float) $c;"
    }
  }

  private[this] def castToDoubleCode(from: DataType, ctx: CodegenContext): CastFunction = {
    from match {
      case _: StringType =>
        (c, evPrim, evNull) =>
          if (ansiEnabled) {
            val castUtils = classOf[CastUtils].getName
            val errorContext = getContextOrNullCode(ctx)
            code"$evPrim = $castUtils.stringToDoubleExact($c, $errorContext);"
          } else {
            val doubleStr = ctx.freshVariable("doubleStr", StringType)
            code"""
            final String $doubleStr = $c.toString();
            try {
              $evPrim = Double.valueOf($doubleStr);
            } catch (java.lang.NumberFormatException e) {
              final Double d = (Double) Cast.processFloatingPointSpecialLiterals($doubleStr, false);
              if (d == null) {
                $evNull = true;
              } else {
                $evPrim = d.doubleValue();
              }
            }
          """
          }
      case BooleanType =>
        (c, evPrim, evNull) => code"$evPrim = $c ? 1.0d : 0.0d;"
      case DateType =>
        (c, evPrim, evNull) => code"$evNull = true;"
      case TimestampType =>
        (c, evPrim, evNull) => code"$evPrim = ${timestampToDoubleCode(c)};"
      case DecimalType() =>
        (c, evPrim, evNull) => code"$evPrim = $c.toDouble();"
      case x: NumericType =>
        (c, evPrim, evNull) => code"$evPrim = (double) $c;"
    }
  }

  private[this] def castToGeographyCode(from: DataType): CastFunction = {
    from match {
      case _: GeographyType =>
        (c, evPrim, _) =>
          code"$evPrim = $c;"
      case _: GeometryType =>
        (c, evPrim, _) =>
          code"$evPrim = org.apache.spark.sql.catalyst.util.STUtils.geometryToGeography($c);"
    }
  }

  private[this] def castToGeometryCode(from: DataType): CastFunction = {
    from match {
      case _: GeographyType =>
        (c, evPrim, _) =>
          code"$evPrim = org.apache.spark.sql.catalyst.util.STUtils.geographyToGeometry($c);"
      case _: GeometryType =>
        (c, evPrim, _) =>
          code"$evPrim = $c;"
    }
  }

  private[this] def castArrayCode(
      fromType: DataType,
      toType: DataType,
      toContainsNull: Boolean,
      ctx: CodegenContext): CastFunction = {
    val elementCast = nullSafeCastFunction(fromType, toType, ctx)
    val arrayClass = JavaCode.javaType(classOf[GenericArrayData])
    val fromElementNull = ctx.freshVariable("feNull", BooleanType)
    val fromElementPrim = ctx.freshVariable("fePrim", fromType)
    val toElementNull = ctx.freshVariable("teNull", BooleanType)
    val toElementPrim = ctx.freshVariable("tePrim", toType)
    val size = ctx.freshVariable("n", IntegerType)
    val j = ctx.freshVariable("j", IntegerType)
    val values = ctx.freshVariable("values", classOf[Array[Object]])
    val javaType = JavaCode.javaType(fromType)

    (c, evPrim, evNull) =>
      code"""
        final int $size = $c.numElements();
        final Object[] $values = new Object[$size];
        for (int $j = 0; $j < $size; $j ++) {
          if ($c.isNullAt($j)) {
            $values[$j] = null;
          } else {
            boolean $fromElementNull = false;
            $javaType $fromElementPrim =
              ${CodeGenerator.getValue(c, fromType, j)};
            ${castCode(ctx, fromElementPrim, fromElementNull, toElementPrim, toElementNull,
              toType, elementCast, resultNullable = toContainsNull)}
            if ($toElementNull) {
              $values[$j] = null;
            } else {
              $values[$j] = $toElementPrim;
            }
          }
        }
        $evPrim = new $arrayClass($values);
      """
  }

  private[this] def castMapCode(from: MapType, to: MapType, ctx: CodegenContext): CastFunction = {
    // A map key cannot be NULL.
    val keysCast = castArrayCode(from.keyType, to.keyType, toContainsNull = false, ctx)
    val valuesCast = castArrayCode(from.valueType, to.valueType, to.valueContainsNull, ctx)

    val mapClass = JavaCode.javaType(classOf[ArrayBasedMapData])

    val keys = ctx.freshVariable("keys", ArrayType(from.keyType))
    val convertedKeys = ctx.freshVariable("convertedKeys", ArrayType(to.keyType))
    val convertedKeysNull = ctx.freshVariable("convertedKeysNull", BooleanType)

    val values = ctx.freshVariable("values", ArrayType(from.valueType))
    val convertedValues = ctx.freshVariable("convertedValues", ArrayType(to.valueType))
    val convertedValuesNull = ctx.freshVariable("convertedValuesNull", BooleanType)

    val buildMap = if (castMapAppliesDedupPolicy(from, to)) {
      val builderClass = classOf[ArrayBasedMapBuilder].getName
      val toKeyType = ctx.addReferenceObj("toKeyType", to.keyType, classOf[DataType].getName)
      val toValueType =
        ctx.addReferenceObj("toValueType", to.valueType, classOf[DataType].getName)
      // One builder per generated instance, as `from` leaves it fresh, also when it fails.
      val builder = ctx.addMutableState(builderClass, "mapBuilder",
        v => s"$v = new $builderClass($toKeyType, $toValueType);")
      s"$builder.from($convertedKeys, $convertedValues)"
    } else {
      s"new $mapClass($convertedKeys, $convertedValues)"
    }

    (c, evPrim, evNull) =>
      code"""
        final ArrayData $keys = $c.keyArray();
        final ArrayData $values = $c.valueArray();
        ${castCode(ctx, keys, FalseLiteral, convertedKeys, convertedKeysNull,
          ArrayType(to.keyType), keysCast, resultNullable = false)}
        ${castCode(ctx, values, FalseLiteral, convertedValues, convertedValuesNull,
          ArrayType(to.valueType), valuesCast, resultNullable = false)}

        $evPrim = $buildMap;
      """
  }

  // See `castStruct`.
  private[this] def castStructCode(
      from: StructType,
      to: StructType,
      ordinals: Array[Int],
      ctx: CodegenContext): CastFunction = {

    val fromTypes = ordinals.map(i => if (i < 0) NullType else from(i).dataType)
    val fieldsCasts = fromTypes.zip(to.fields).map {
      case (fromType, toField) => nullSafeCastFunction(fromType, toField.dataType, ctx)
    }
    val tmpResult = ctx.freshVariable("tmpResult", classOf[GenericInternalRow])
    val rowClass = JavaCode.javaType(classOf[GenericInternalRow])
    val tmpInput = ctx.freshVariable("tmpInput", classOf[InternalRow])

    val fieldsEvalCode = fieldsCasts.zipWithIndex.map {
      case (_, i) if ordinals(i) < 0 => code"$tmpResult.setNullAt($i);"
      case (cast, i) =>
        val fromFieldPrim = ctx.freshVariable("ffp", fromTypes(i))
        val fromFieldNull = ctx.freshVariable("ffn", BooleanType)
        val toFieldPrim = ctx.freshVariable("tfp", to.fields(i).dataType)
        val toFieldNull = ctx.freshVariable("tfn", BooleanType)
        val fromType = JavaCode.javaType(fromTypes(i))
        val setColumn = CodeGenerator.setColumn(tmpResult, to.fields(i).dataType, i, toFieldPrim)
        code"""
          boolean $fromFieldNull = $tmpInput.isNullAt(${ordinals(i)});
          if ($fromFieldNull) {
            $tmpResult.setNullAt($i);
          } else {
            $fromType $fromFieldPrim =
              ${CodeGenerator.getValue(tmpInput, fromTypes(i), ordinals(i).toString)};
            ${castCode(ctx, fromFieldPrim, fromFieldNull, toFieldPrim, toFieldNull,
              to.fields(i).dataType, cast, resultNullable = to.fields(i).nullable)}
            if ($toFieldNull) {
              $tmpResult.setNullAt($i);
            } else {
              $setColumn;
            }
          }
         """
    }
    val fieldsEvalCodes = ctx.splitExpressions(
      expressions = fieldsEvalCode.map(_.code).toImmutableArraySeq,
      funcName = "castStruct",
      arguments = ("InternalRow", tmpInput.code) :: (rowClass.code, tmpResult.code) :: Nil)

    (input, result, resultIsNull) =>
      code"""
        final $rowClass $tmpResult = new $rowClass(${fieldsCasts.length});
        final InternalRow $tmpInput = $input;
        $fieldsEvalCodes
        $result = $tmpResult;
      """
  }

  override def prettyName: String = if (!isTryCast) {
    "cast"
  } else {
    "try_cast"
  }

  private def modifierSql: String = modifier.map(m => s" $m").getOrElse("")

  override def toString: String = {
    s"$prettyName($child as ${dataType.simpleString}$modifierSql)"
  }

  override def sql: String = dataType match {
    // HiveQL doesn't allow casting to complex types. For logical plans translated from HiveQL, this
    // type of casting can only be introduced by the analyzer, and can be omitted when converting
    // back to SQL query string.
    case _: ArrayType | _: MapType | _: StructType => child.sql
    case _ =>
      s"${prettyName.toUpperCase(Locale.ROOT)}(${child.sql} AS ${dataType.sql}$modifierSql)"
  }
}

/**
 * Cast the child expression to the target data type, but will throw error if the cast might
 * truncate, e.g. long -> int, timestamp -> data.
 *
 * Note: `target` is `AbstractDataType`, so that we can put `object DecimalType`, which means
 * we accept `DecimalType` with any valid precision/scale.
 */
case class UpCast(child: Expression, target: AbstractDataType, walkedTypePath: Seq[String] = Nil)
  extends UnaryExpression with Unevaluable {
  override lazy val resolved = false

  final override val nodePatterns: Seq[TreePattern] = Seq(UP_CAST)

  def dataType: DataType = target match {
    case DecimalType => DecimalType.SYSTEM_DEFAULT
    case _ => target.asInstanceOf[DataType]
  }

  override def contextIndependentFoldable: Boolean = {
    child.contextIndependentFoldable && !Cast.needsTimeZone(child.dataType, dataType)
  }

  override protected def withNewChildInternal(newChild: Expression): UpCast = copy(child = newChild)
}

/**
 * Casting a numeric value as another numeric type in store assignment. It can capture the
 * arithmetic errors and show proper error messages to users.
 */
case class CheckOverflowInTableInsert(child: Expression, columnName: String)
    extends UnaryExpression {

  override protected def withNewChildInternal(newChild: Expression): Expression = {
    copy(child = newChild)
  }

  private def getCast: Option[Cast] = child match {
    case c: Cast =>
      Some(c)
    case ExpressionProxy(c: Cast, _, _) =>
      Some(c)
    case _ => None
  }

  override def eval(input: InternalRow): Any = try {
    child.eval(input)
  } catch {
    case e: SparkArithmeticException =>
      getCast match {
        case Some(cast) =>
          throw QueryExecutionErrors.castingCauseOverflowErrorInTableInsert(
            cast.child.dataType,
            cast.dataType,
            columnName)
        case None => throw e
      }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    getCast match {
      case Some(child) => doGenCodeWithBetterErrorMsg(ctx, ev, child)
      case None => child.genCode(ctx)
    }
  }

  def doGenCodeWithBetterErrorMsg(ctx: CodegenContext, ev: ExprCode, child: Cast): ExprCode = {
    val childGen = child.genCode(ctx)
    val exceptionClass = classOf[SparkArithmeticException].getCanonicalName
    val fromDt =
      ctx.addReferenceObj("from", child.child.dataType, child.child.dataType.getClass.getName)
    val toDt = ctx.addReferenceObj("to", child.dataType, child.dataType.getClass.getName)
    val col = ctx.addReferenceObj("colName", columnName, "java.lang.String")
    // scalastyle:off line.size.limit
    ev.copy(code = code"""
      boolean ${ev.isNull} = true;
      ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
      try {
        ${childGen.code}
        ${ev.isNull} = ${childGen.isNull};
        ${ev.value} = ${childGen.value};
      } catch ($exceptionClass e) {
        throw QueryExecutionErrors.castingCauseOverflowErrorInTableInsert($fromDt, $toDt, $col);
      }"""
    )
    // scalastyle:on line.size.limit
  }

  override def dataType: DataType = child.dataType

  override def sql: String = child.sql

  override def toString: String = child.toString
}
