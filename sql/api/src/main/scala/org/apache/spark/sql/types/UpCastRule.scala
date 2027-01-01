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
package org.apache.spark.sql.types

/**
 * Rule that defines which upcasts are allow in Spark.
 */
private[sql] object UpCastRule {
  // See https://cwiki.apache.org/confluence/display/Hive/LanguageManual+Types.
  // The conversion for integral and floating point types have a linear widening hierarchy:
  val numericPrecedence: IndexedSeq[NumericType] =
    IndexedSeq(ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType)

  /**
   * Returns true iff we can safely up-cast the `from` type to `to` type without any truncating or
   * precision lose or possible runtime failures. For example, long to int, string to int are not
   * up-casts. Some up-casts can still fail at runtime, also inside an array, map or struct: a
   * DATE far from the epoch cast to a timestamp type, a conversion between the TIMESTAMP and
   * TIMESTAMP_NTZ families, at any fractional-second precision, near an end of their range, and a
   * map up-cast whose key cast can merge distinct keys, e.g. MAP<BIGINT, INT> to MAP<DOUBLE,
   * INT>, on a duplicate map key under `spark.sql.mapKeyDedupPolicy`.
   */
  def canUpCast(from: DataType, to: DataType): Boolean = (from, to) match {
    case _ if from == to => true
    case (VariantType, _) => false
    case (from: NumericType, to: DecimalType) if to.isWiderThan(from) => true
    case (from: DecimalType, to: NumericType) if from.isTighterThan(to) => true
    case (f, t) if legalNumericPrecedence(f, t) => true
    // Widening DATE -> timestamp family (micro or nanos, LTZ or NTZ) is lossless; the reverse
    // (timestamp -> DATE) drops the time-of-day and is not matched here, so it stays a non-up-cast.
    case (DateType, t) if TimestampFamily.fractionalPrecision(t).isDefined => true
    // Lossless widening within the timestamp family: target fractional-second precision >= source.
    // Covers micros <-> nanos and the cross-family LTZ <-> NTZ pairs (mirroring how the micro
    // TimestampType <-> TimestampNTZType pair is a mutual up-cast). Same-type equal precision is
    // short-circuited by `from == to` above; cross-family equal precision (e.g. LTZ(7) <-> NTZ(7))
    // is admitted here by the `<=`. The guard keeps non-timestamp pairs falling through to the
    // cases below; lossy narrowing falls through to `case _ => false`.
    case (f, t)
        if TimestampFamily
          .fractionalPrecision(f)
          .exists(fp => TimestampFamily.fractionalPrecision(t).exists(fp <= _)) =>
      true

    case (s1: StringType, s2: StringType) => StringHelper.isMoreConstrained(s1, s2)
    case (UuidType, _) => false
    // TODO: allow upcast from int/double/decimal to char/varchar of sufficient length
    case (_: AtomicType, s: StringType) => StringHelper.isPlainString(s)
    case (_: CalendarIntervalType, s: StringType) => StringHelper.isPlainString(s)
    case (NullType, _) => true

    // Spark supports casting between long and timestamp, please see `longToTimestamp` and
    // `timestampToLong` for details.
    case (TimestampType, LongType) => true
    case (LongType, TimestampType) => true

    case (ArrayType(fromType, fn), ArrayType(toType, tn)) =>
      resolvableNullability(fn, tn) && canUpCast(fromType, toType)

    case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
      resolvableNullability(fn, tn) && canUpCast(fromKey, toKey) && canUpCast(fromValue, toValue)

    case (StructType(fromFields), StructType(toFields)) =>
      fromFields.length == toFields.length &&
      fromFields.zip(toFields).forall { case (f1, f2) =>
        resolvableNullability(f1.nullable, f2.nullable) && canUpCast(f1.dataType, f2.dataType)
      }

    case (from: SqlObjectType, to: SqlObjectType) => canUpCastObject(from, to)

    case (_: DayTimeIntervalType, _: DayTimeIntervalType) => true
    case (_: YearMonthIntervalType, _: YearMonthIntervalType) => true

    case (from: UserDefinedType[_], to: UserDefinedType[_]) if to.acceptsType(from) => true

    // A FILE up-casts to a FILE of unknown mode, as the value does not change: an encoder of
    // FileRef reads a FILE EXTERNAL column as a FILE of unknown mode.
    case (_: FileType, FileType(FileTypeMode.UNKNOWN)) => true

    case _ => false
  }

  /**
   * Whether `from` and `to` differ only in field metadata and in nested values that are nullable
   * in `to` but not in `from`, so that a cast does not change the value. A view needs this for an
   * OBJECT: its text can give an attribute that is NOT NULL where the type of the view is
   * nullable.
   *
   * `DataType.equalsIgnoreCompatibleNullability` is the same check, except that it accepts two
   * OBJECT types only if they differ in nothing but field metadata, because table writes rely on
   * that.
   */
  def onlyWidensNullability(from: DataType, to: DataType): Boolean =
    onlyWidens(from, to, charToString = false)

  /**
   * See [[onlyWidensNullability]]. With `charToString`, each CHAR or VARCHAR in `from` can also
   * be a STRING with the same collation in `to`.
   */
  private def onlyWidens(from: DataType, to: DataType, charToString: Boolean): Boolean = {
    def fieldsMatch(fromFields: Array[StructField], toFields: Array[StructField]): Boolean =
      fromFields.length == toFields.length &&
        fromFields.zip(toFields).forall { case (f1, f2) =>
          f1.name == f2.name && resolvableNullability(f1.nullable, f2.nullable) &&
          onlyWidens(f1.dataType, f2.dataType, charToString)
        }
    (from, to) match {
      case (ArrayType(fromType, fn), ArrayType(toType, tn)) =>
        resolvableNullability(fn, tn) && onlyWidens(fromType, toType, charToString)
      case (MapType(fromKey, fromValue, fn), MapType(toKey, toValue, tn)) =>
        resolvableNullability(fn, tn) && onlyWidens(fromKey, toKey, charToString) &&
        onlyWidens(fromValue, toValue, charToString)
      case (StructType(fromFields), StructType(toFields)) => fieldsMatch(fromFields, toFields)
      case (SqlObjectType(fromFields), SqlObjectType(toFields)) =>
        fieldsMatch(fromFields, toFields)
      case (_: CharType | _: VarcharType, _) if charToString =>
        from == to || DataType.replaceCharVarcharWithCollationPreservingString(from) == to
      case _ => from == to
    }
  }

  /**
   * Whether an OBJECT can be up-cast to another one, or cast to it without a tag, see
   * `Cast.canCastMatchingObjects`. The types can only differ as in `onlyWidensNullability`, or in
   * CHAR or VARCHAR types in `from`, at any depth, such as an ARRAY element, a MAP key or value
   * or a nested STRUCT field of an attribute, that are a STRING with the same collation in `to`,
   * each on its own. A view needs the latter: its text can give a CHAR where the type of the
   * view, like that of a table column, has a STRING.
   */
  def canUpCastObject(from: SqlObjectType, to: SqlObjectType): Boolean =
    onlyWidens(from, to, charToString = true)

  def legalNumericPrecedence(from: DataType, to: DataType): Boolean = {
    val fromPrecedence = numericPrecedence.indexOf(from)
    val toPrecedence = numericPrecedence.indexOf(to)
    fromPrecedence >= 0 && fromPrecedence < toPrecedence
  }

  private def resolvableNullability(from: Boolean, to: Boolean): Boolean = !from || to
}
