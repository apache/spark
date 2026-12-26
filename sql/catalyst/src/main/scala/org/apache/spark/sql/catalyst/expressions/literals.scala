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

import java.lang.{Boolean => JavaBoolean}
import java.lang.{Byte => JavaByte}
import java.lang.{Character => JavaChar}
import java.lang.{Double => JavaDouble}
import java.lang.{Float => JavaFloat}
import java.lang.{Integer => JavaInteger}
import java.lang.{Long => JavaLong}
import java.lang.{Short => JavaShort}
import java.math.{BigDecimal => JavaBigDecimal}
import java.nio.charset.StandardCharsets
import java.sql.{Date, Timestamp}
import java.time.{Duration, Instant, LocalDate, LocalDateTime, LocalTime, Period, ZoneOffset}
import java.util
import java.util.{HexFormat, Objects}

import scala.collection.{immutable, mutable}
import scala.math.{BigDecimal, BigInt}
import scala.reflect.runtime.universe.TypeTag
import scala.util.Try

import org.json4s.JsonAST._

import org.apache.spark.sql.catalyst.{CatalystTypeConverters, FunctionIdentifier, InternalRow, ScalaReflection}
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistry, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.variant.VariantExpressionEvalUtils
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.catalyst.trees.TreePattern.{LITERAL, NULL_LITERAL, TRUE_OR_FALSE_LITERAL}
import org.apache.spark.sql.catalyst.types._
import org.apache.spark.sql.catalyst.types.ops.{TypeOps, UuidTypeOps}
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.DateTimeUtils.{instantToMicros, localTimeToNanos}
import org.apache.spark.sql.catalyst.util.IntervalStringStyles.ANSI_STYLE
import org.apache.spark.sql.catalyst.util.IntervalUtils.{durationToMicros, periodToMonths, toDayTimeIntervalString, toYearMonthIntervalString}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types._
import org.apache.spark.util.Utils
import org.apache.spark.util.collection.BitSet
import org.apache.spark.util.collection.ImmutableBitSet

object Literal {
  val TrueLiteral: Literal = Literal(true, BooleanType)

  val FalseLiteral: Literal = Literal(false, BooleanType)

  def apply(v: Any): Literal = v match {
    case u: java.util.UUID =>
      UuidTypeOps.checkEnabled()
      Literal(UuidTypeOps.toCatalyst(u), UuidType)
    case i: Int => Literal(i, IntegerType)
    case l: Long => Literal(l, LongType)
    case d: Double => Literal(d, DoubleType)
    case f: Float => Literal(f, FloatType)
    case b: Byte => Literal(b, ByteType)
    case s: Short => Literal(s, ShortType)
    case s: String => Literal(UTF8String.fromString(s), StringType)
    case s: UTF8String => Literal(s, StringType)
    case c: Char => Literal(UTF8String.fromString(c.toString), StringType)
    case ac: Array[Char] => Literal(UTF8String.fromString(String.valueOf(ac)), StringType)
    case b: Boolean => Literal(b, BooleanType)
    case d: BigDecimal =>
      val decimal = Decimal(d)
      Literal(decimal, DecimalType.fromDecimal(decimal))
    case d: JavaBigDecimal =>
      val decimal = Decimal(d)
      Literal(decimal, DecimalType.fromDecimal(decimal))
    case d: Decimal => Literal(d, DecimalType(Math.max(d.precision, d.scale), d.scale))
    case i: Instant => Literal(instantToMicros(i), TimestampType)
    case t: Timestamp => Literal(DateTimeUtils.fromJavaTimestamp(t), TimestampType)
    case l: LocalDateTime => Literal(DateTimeUtils.localDateTimeToMicros(l), TimestampNTZType)
    case ld: LocalDate => Literal(ld.toEpochDay.toInt, DateType)
    case d: Date => Literal(DateTimeUtils.fromJavaDate(d), DateType)
    case lt: LocalTime => Literal(localTimeToNanos(lt), TimeType())
    case d: Duration => Literal(durationToMicros(d), DayTimeIntervalType())
    case p: Period => Literal(periodToMonths(p), YearMonthIntervalType())
    case a: Array[Byte] => Literal(a, BinaryType)
    case a: mutable.ArraySeq[_] => apply(a.array)
    case a: immutable.ArraySeq[_] => apply(a.unsafeArray)
    case a: Array[_] =>
      val elementType = componentTypeToDataType(a.getClass.getComponentType())
      val dataType = ArrayType(elementType)
      val convert = CatalystTypeConverters.createToCatalystConverter(dataType)
      Literal(convert(a), dataType)
    case i: CalendarInterval => Literal(i, CalendarIntervalType)
    case v: VariantVal => Literal(v, VariantType)
    case null => Literal(null, NullType)
    case v: Literal => v
    case _ =>
      throw QueryExecutionErrors.literalTypeUnsupportedError(v)
  }

  /**
   * Returns the Spark SQL DataType for a given class object. Since this type needs to be resolved
   * in runtime, we use match-case idioms for class objects here. However, there are similar
   * functions in other files (e.g., HiveInspectors), so these functions need to merged into one.
   */
  private[this] def componentTypeToDataType(clz: Class[_]): DataType = clz match {
    // primitive types
    case JavaShort.TYPE => ShortType
    case JavaInteger.TYPE => IntegerType
    case JavaLong.TYPE => LongType
    case JavaDouble.TYPE => DoubleType
    case JavaByte.TYPE => ByteType
    case JavaFloat.TYPE => FloatType
    case JavaBoolean.TYPE => BooleanType
    case JavaChar.TYPE => StringType

    // java classes
    case _ if clz == classOf[java.util.UUID] => UuidType
    case _ if clz == classOf[LocalDate] => DateType
    case _ if clz == classOf[Date] => DateType
    case _ if clz == classOf[LocalTime] => TimeType()
    case _ if clz == classOf[Instant] => TimestampType
    case _ if clz == classOf[Timestamp] => TimestampType
    case _ if clz == classOf[LocalDateTime] => TimestampNTZType
    case _ if clz == classOf[Duration] => DayTimeIntervalType()
    case _ if clz == classOf[Period] => YearMonthIntervalType()
    case _ if clz == classOf[JavaBigDecimal] => DecimalType.SYSTEM_DEFAULT
    case _ if clz == classOf[Array[Byte]] => BinaryType
    case _ if clz == classOf[Array[Char]] => StringType
    case _ if clz == classOf[JavaShort] => ShortType
    case _ if clz == classOf[JavaInteger] => IntegerType
    case _ if clz == classOf[JavaLong] => LongType
    case _ if clz == classOf[JavaDouble] => DoubleType
    case _ if clz == classOf[JavaByte] => ByteType
    case _ if clz == classOf[JavaFloat] => FloatType
    case _ if clz == classOf[JavaBoolean] => BooleanType

    // other scala classes
    case _ if clz == classOf[String] => StringType
    case _ if clz == classOf[BigInt] => DecimalType.SYSTEM_DEFAULT
    case _ if clz == classOf[BigDecimal] => DecimalType.SYSTEM_DEFAULT
    case _ if clz == classOf[CalendarInterval] => CalendarIntervalType
    case _ if clz == classOf[TimestampNanosVal] => TimestampNTZNanosType()
    case _ if clz == classOf[VariantVal] => VariantType

    case _ if clz.isArray => ArrayType(componentTypeToDataType(clz.getComponentType))

    case _ => throw QueryCompilationErrors.arrayComponentTypeUnsupportedError(clz)
  }

  /**
   * Constructs a [[Literal]] of [[ObjectType]], for example when you need to pass an object
   * into code generation.
   */
  def fromObject(obj: Any, objType: DataType): Literal = new Literal(obj, objType)
  def fromObject(obj: Any): Literal = new Literal(obj, ObjectType(obj.getClass))

  def create(v: Any, dataType: DataType): Literal = {
    dataType match {
      case UuidType if v.isInstanceOf[java.util.UUID] => Literal(v)
      case _: YearMonthIntervalType if v.isInstanceOf[Period] =>
        Literal(CatalystTypeConverters.createToCatalystConverter(dataType)(v), dataType)
      case _: DayTimeIntervalType if v.isInstanceOf[Duration] =>
        Literal(CatalystTypeConverters.createToCatalystConverter(dataType)(v), dataType)
      case _: ObjectType => Literal(v, dataType)
      case _: CharType | _: VarcharType if SQLConf.get.charVarcharFirstClassTypes =>
        Literal(CatalystTypeConverters.createToCatalystConverter(dataType)(v), dataType)
      case _ if requiresSchemaAwareNanosConversion(dataType, v) =>
        Literal(CatalystTypeConverters.createToCatalystConverter(dataType)(v), dataType)
      case _ => Literal(CatalystTypeConverters.convertToCatalyst(v), dataType)
    }
  }

  /**
   * The schema-less [[CatalystTypeConverters.convertToCatalyst]] keeps bare external nanosecond
   * timestamp values (`java.time.LocalDateTime` / `java.time.Instant`, and arrays/maps/structs of
   * them) on the microsecond converters by design (SPARK-57033). When the declared type contains a
   * nanosecond timestamp type anywhere, route the value through the schema-driven converter so
   * external values are converted to the internal `TimestampNanosVal` representation. Values
   * already in Catalyst internal form (`TimestampNanosVal`, `ArrayData`, `MapData`, `InternalRow`)
   * and nulls keep using the lenient schema-less path, preserving the behavior of callers such as
   * `Literal.default` that pass internal values.
   */
  private def requiresSchemaAwareNanosConversion(dataType: DataType, v: Any): Boolean = {
    v != null &&
      !v.isInstanceOf[TimestampNanosVal] &&
      !v.isInstanceOf[ArrayData] &&
      !v.isInstanceOf[MapData] &&
      !v.isInstanceOf[InternalRow] &&
      dataType.existsRecursively { t =>
        t.isInstanceOf[AnyTimestampNanoType]
      }
  }

  def create[T : TypeTag](v: T): Literal = Try {
    val ScalaReflection.Schema(dataType, _) = ScalaReflection.schemaFor[T]
    val convert = CatalystTypeConverters.createToCatalystConverter(dataType)
    Literal(convert(v), dataType)
  }.getOrElse {
    Literal(v)
  }

  /**
   * Create a literal with default value for given DataType
   */
  def default(dataType: DataType): Literal =
    TypeOps(dataType).map(_.getDefaultLiteral).getOrElse(defaultDefault(dataType))

  private def defaultDefault(dataType: DataType): Literal = dataType match {
    case NullType => create(null, NullType)
    case BooleanType => Literal(false)
    case ByteType => Literal(0.toByte)
    case ShortType => Literal(0.toShort)
    case IntegerType => Literal(0)
    case LongType => Literal(0L)
    case FloatType => Literal(0.0f)
    case DoubleType => Literal(0.0)
    case dt: DecimalType => Literal(Decimal(0, dt.precision, dt.scale))
    case DateType => create(0, DateType)
    case TimestampType => create(0L, TimestampType)
    case TimestampNTZType => create(0L, TimestampNTZType)
    case it: DayTimeIntervalType => create(0L, it)
    case it: YearMonthIntervalType => create(0, it)
    case c: CharType =>
      create(CharVarcharCodegenUtils.charTypeWriteSideCheck(UTF8String.fromString(""), c.length),
        dataType)
    case v: VarcharType =>
      create(CharVarcharCodegenUtils.varcharTypeWriteSideCheck(UTF8String.fromString(""), v.length),
        dataType)
    case st: StringType => Literal(UTF8String.fromString(""), st)
    case BinaryType => Literal("".getBytes(StandardCharsets.UTF_8))
    case CalendarIntervalType => Literal(new CalendarInterval(0, 0, 0))
    case arr: ArrayType => create(Array(), arr)
    case map: MapType => create(Map(), map)
    case struct: StructType =>
      create(new GenericInternalRow(
        struct.fields.map(f => default(f.dataType).value)), struct)
    case udt: UserDefinedType[_] => Literal(default(udt.sqlType).value, udt)
    case VariantType =>
      create(VariantExpressionEvalUtils.castToVariant(0, IntegerType), VariantType)
    case other =>
      throw QueryExecutionErrors.noDefaultForDataTypeError(dataType)
  }

  private[expressions] def validateLiteralValue(value: Any, dataType: DataType): Unit = {
    def doValidate(v: Any, dataType: DataType): Boolean = dataType match {
      case _ if v == null => true
      case ObjectType(cls) => cls.isInstance(v)
      case UuidType => v.isInstanceOf[Array[Byte]] && v.asInstanceOf[Array[Byte]].length == 16
      case udt: UserDefinedType[_] => doValidate(v, udt.sqlType)
      case dt => PhysicalDataType(dataType) match {
        case PhysicalArrayType(et, _) =>
          v.isInstanceOf[ArrayData] && {
            val ar = v.asInstanceOf[ArrayData]
            ar.numElements() == 0 || doValidate(ar.get(0, et), et)
          }
        case PhysicalBinaryType => v.isInstanceOf[Array[Byte]]
        case PhysicalBooleanType => v.isInstanceOf[Boolean]
        case PhysicalByteType => v.isInstanceOf[Byte]
        case PhysicalCalendarIntervalType => v.isInstanceOf[CalendarInterval]
        case PhysicalTimestampNTZNanosType => v.isInstanceOf[TimestampNanosVal]
        case PhysicalTimestampLTZNanosType => v.isInstanceOf[TimestampNanosVal]
        case PhysicalIntegerType => v.isInstanceOf[Int]
        case _: PhysicalDecimalType => v.isInstanceOf[Decimal]
        case PhysicalDoubleType => v.isInstanceOf[Double]
        case PhysicalFloatType => v.isInstanceOf[Float]
        case PhysicalLongType => v.isInstanceOf[Long]
        case PhysicalMapType(kt, vt, _) =>
          v.isInstanceOf[MapData] && {
            val map = v.asInstanceOf[MapData]
            doValidate(map.keyArray(), ArrayType(kt)) &&
            doValidate(map.valueArray(), ArrayType(vt))
          }
        case PhysicalNullType => true
        case PhysicalShortType => v.isInstanceOf[Short]
        case _: PhysicalStringType => v.isInstanceOf[UTF8String]
        case _: PhysicalBinaryViewType => v.isInstanceOf[BinaryView]
        case PhysicalVariantType => v.isInstanceOf[VariantVal]
        case st: PhysicalStructType =>
          v.isInstanceOf[InternalRow] && {
            val row = v.asInstanceOf[InternalRow]
            st.fields.map(_.dataType).zipWithIndex.forall {
              case (fieldDataType, i) =>
                // Do not need to validate null values.
                row.isNullAt(i) || doValidate(row.get(i, fieldDataType), fieldDataType)
            }
          }
        case _ => false
      }
    }
    require(doValidate(value, dataType),
      s"Literal must have a corresponding value to ${dataType.catalogString}, " +
      s"but class ${Utils.getSimpleName(value.getClass)} found.")
  }

  /**
   * The size in bytes of a literal `value` of the given `dataType`, or `None` when it cannot be
   * determined reliably. The result is a safe upper bound, never an under-estimate, so callers can
   * use it to bound memory:
   *   - a fixed-length type reports its `defaultSize` (exact);
   *   - a null `value` reports the type's `defaultSize`;
   *   - a variable-length type whose real payload size is known (string / binary, or an array /
   *     map / struct all of whose elements are measurable) reports that real size;
   *   - any other type (e.g. variant) returns `None`.
   */
  private[expressions] def valueSizeInBytes(value: Any, dataType: DataType): Option[Int] = {
    if (value == null || UnsafeRow.isFixedLength(dataType)) {
      return Some(dataType.defaultSize)
    }
    PhysicalDataType(dataType) match {
      case _: PhysicalCalendarIntervalType => Some(CalendarIntervalType.defaultSize)
      case _: PhysicalStringType => Some(value.asInstanceOf[UTF8String].numBytes())
      case PhysicalBinaryType => Some(value.asInstanceOf[Array[Byte]].length)
      case _: PhysicalBinaryViewType => Some(value.asInstanceOf[BinaryView].numBytes())
      case PhysicalArrayType(et, _) =>
        val array = value.asInstanceOf[ArrayData]
        var size = 0
        var i = 0
        while (i < array.numElements()) {
          valueSizeInBytes(array.get(i, et), et) match {
            case Some(elementSize) => size += elementSize
            case None => return None
          }
          i += 1
        }
        Some(size)
      case PhysicalMapType(kt, vt, _) =>
        val map = value.asInstanceOf[MapData]
        for {
          keySize <- valueSizeInBytes(map.keyArray(), ArrayType(kt))
          valueSize <- valueSizeInBytes(map.valueArray(), ArrayType(vt))
        } yield keySize + valueSize
      case st: PhysicalStructType =>
        val row = value.asInstanceOf[InternalRow]
        var size = 0
        var i = 0
        while (i < st.fields.length) {
          val fieldType = st.fields(i).dataType
          valueSizeInBytes(if (row.isNullAt(i)) null else row.get(i, fieldType), fieldType) match {
            case Some(fieldSize) => size += fieldSize
            case None => return None
          }
          i += 1
        }
        Some(size)
      case _ => None
    }
  }

  /**
   * Inverse of [[Literal.sql]]
   */
  def fromSQL(sql: String): Expression = {
    CatalystSqlParser.parseExpression(sql).transformUp {
      case u: UnresolvedFunction =>
        assert(u.nameParts.length == 1)
        assert(!u.isDistinct)
        assert(u.filter.isEmpty)
        assert(u.ignoreNulls.isEmpty)
        assert(u.orderingWithinGroup.isEmpty)
        assert(!u.isInternal)
        FunctionRegistry.builtin.lookupFunction(
          FunctionIdentifier(u.nameParts.head), u.arguments)
    }
  }

  /**
   * Pads the fraction of a formatted time or timestamp `ts` with trailing zeros to `precision`
   * digits, as the parser takes the precision of a literal from its fraction digits. A fraction
   * with more digits is returned as is.
   */
  private[catalyst] def padToNanosPrecision(ts: String, precision: Int): String = {
    val dotIdx = ts.indexOf('.')
    if (dotIdx < 0) {
      ts + "." + "0" * precision
    } else {
      val fracLen = ts.length - dotIdx - 1
      if (fracLen < precision) ts + "0" * (precision - fracLen) else ts
    }
  }
}

/**
 * An extractor that matches non-null literal values
 */
object NonNullLiteral {
  def unapply(literal: Literal): Option[(Any, DataType)] = {
    Option(literal.value).map(_ => (literal.value, literal.dataType))
  }
}

/**
 * Extractor for retrieving Boolean literals.
 */
object BooleanLiteral {
  def unapply(a: Any): Option[Boolean] = a match {
    case Literal(a: Boolean, BooleanType) => Some(a)
    case _ => None
  }
}

/**
 * Extractor for retrieving Float literals.
 */
object FloatLiteral {
  def unapply(a: Any): Option[Float] = a match {
    case Literal(a: Float, FloatType) => Some(a)
    case _ => None
  }
}

/**
 * Extractor for retrieving Double literals.
 */
object DoubleLiteral {
  def unapply(a: Any): Option[Double] = a match {
    case Literal(a: Double, DoubleType) => Some(a)
    case _ => None
  }
}

/**
 * Extractor for retrieving Int literals.
 */
object IntegerLiteral {
  def unapply(a: Any): Option[Int] = a match {
    case Literal(a: Int, IntegerType) => Some(a)
    case _ => None
  }
}

/**
 * Extractor for retrieving Short literals.
 */
object ShortLiteral {
  def unapply(a: Any): Option[Short] = a match {
    case Literal(a: Short, ShortType) => Some(a)
    case _ => None
  }
}

/**
 * Extractor for retrieving Byte literals.
 */
object ByteLiteral {
  def unapply(a: Any): Option[Byte] = a match {
    case Literal(a: Byte, ByteType) => Some(a)
    case _ => None
  }
}

/**
 * Extractor for retrieving Long literals.
 */
object LongLiteral {
  def unapply(a: Any): Option[Long] = a match {
    case Literal(a: Long, LongType) => Some(a)
    case _ => None
  }
}

/**
 * Extractor for retrieving String literals.
 */
object StringLiteral {
  def unapply(a: Any): Option[String] = a match {
    case Literal(s: UTF8String, _: StringType) => Some(s.toString)
    case _ => None
  }
}

/**
 * Extractor for and other utility methods for decimal literals.
 */
object DecimalLiteral {
  def apply(v: Long): Literal = Literal(Decimal(v))

  def apply(v: Double): Literal = Literal(Decimal(v))

  def unapply(e: Expression): Option[Decimal] = e match {
    case Literal(v, _: DecimalType) => Some(v.asInstanceOf[Decimal])
    case _ => None
  }

  def largerThanLargestLong(v: Decimal): Boolean = v > Decimal(Long.MaxValue)

  def smallerThanSmallestLong(v: Decimal): Boolean = v < Decimal(Long.MinValue)
}

object LiteralTreeBits {
  // Singleton tree pattern BitSet for all Literals that are not true, false, or null.
  val literalBits: BitSet = new ImmutableBitSet(TreePattern.maxId, LITERAL.id)

  // Singleton tree pattern BitSet for all Literals that are true or false.
  val booleanLiteralBits: BitSet = new ImmutableBitSet(
      TreePattern.maxId, LITERAL.id, TRUE_OR_FALSE_LITERAL.id)

  // Singleton tree pattern BitSet for all Literals that are nulls.
  val nullLiteralBits: BitSet = new ImmutableBitSet(TreePattern.maxId, LITERAL.id, NULL_LITERAL.id)
}

/**
 * In order to do type checking, use Literal.create() instead of constructor
 */
case class Literal (value: Any, dataType: DataType) extends LeafExpression {

  Literal.validateLiteralValue(value, dataType)

  override def foldable: Boolean = true

  override def contextIndependentFoldable: Boolean = true

  override def nullable: Boolean = value == null

  /**
   * The size in bytes of this literal's value as a safe upper bound, or `None` when it cannot be
   * determined reliably. See [[Literal.valueSizeInBytes]] for the exact contract.
   */
  lazy val valueSizeInBytes: Option[Int] = Literal.valueSizeInBytes(value, dataType)

  private def timeZoneId = DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone)

  override lazy val treePatternBits: BitSet = {
    value match {
      case null => LiteralTreeBits.nullLiteralBits
      case true | false => LiteralTreeBits.booleanLiteralBits
      case _ => LiteralTreeBits.literalBits
    }
  }

  override def toString: String = value match {
    case null => "null"
    case _ if dataType == UuidType => TypeOps(UuidType).get.format(value)
    case binary: Array[Byte] => "0x" + HexFormat.of().withUpperCase().formatHex(binary)
    case d: ArrayBasedMapData => s"map(${d.toString})"
    case other =>
      dataType match {
        case DateType =>
          DateFormatter().format(value.asInstanceOf[Int])
        case _: TimeType =>
          new FractionTimeFormatter().format(value.asInstanceOf[Long])
        case TimestampType =>
          TimestampFormatter.getFractionFormatter(timeZoneId).format(value.asInstanceOf[Long])
        case TimestampNTZType =>
          TimestampFormatter.getFractionFormatter(ZoneOffset.UTC).format(value.asInstanceOf[Long])
        case t: TimestampNTZNanosType =>
          TimestampFormatter.getFractionFormatter(ZoneOffset.UTC)
            .formatWithoutTimeZoneNanos(value.asInstanceOf[TimestampNanosVal], t.precision)
        case t: TimestampLTZNanosType =>
          TimestampFormatter.getFractionFormatter(timeZoneId)
            .formatNanos(value.asInstanceOf[TimestampNanosVal], t.precision)
        case DayTimeIntervalType(startField, endField) =>
          toDayTimeIntervalString(value.asInstanceOf[Long], ANSI_STYLE, startField, endField)
        case YearMonthIntervalType(startField, endField) =>
          toYearMonthIntervalString(value.asInstanceOf[Int], ANSI_STYLE, startField, endField)
        case _: FileType =>
          TypeOps(dataType).get.format(value)
        case _ =>
          other.toString
      }
  }

  override def hashCode(): Int = {
    val valueHashCode = value match {
      case null => 0
      case binary: Array[Byte] => util.Arrays.hashCode(binary)
      // SPARK-40315: Literals of ArrayBasedMapData should have deterministic hashCode.
      case arrayBasedMapData: ArrayBasedMapData =>
        arrayBasedMapData.keyArray.hashCode() * 37 + arrayBasedMapData.valueArray.hashCode()
      case other => other.hashCode()
    }
    31 * Objects.hashCode(dataType) + valueHashCode
  }

  override def equals(other: Any): Boolean = other match {
    case o: Literal if !dataType.equals(o.dataType) => false
    case o: Literal =>
      (value, o.value) match {
        case (null, null) => true
        case (a: Array[Byte], b: Array[Byte]) => util.Arrays.equals(a, b)
        case (a: ArrayBasedMapData, b: ArrayBasedMapData) =>
          a.keyArray == b.keyArray && a.valueArray == b.valueArray
        // Match the boxed hash codes: distinguish signed zeros and canonicalize NaNs.
        case (a: Double, b: Double) => java.lang.Double.compare(a, b) == 0
        case (a: Float, b: Float) => java.lang.Float.compare(a, b) == 0
        case (a, b) => a != null && a == b
      }
    case _ => false
  }

  override protected def jsonFields: List[JField] = {
    // Turns all kinds of literal values to string in json field, as the type info is hard to
    // retain in json format, e.g. {"a": 123} can be an int, or double, or decimal, etc.
    val jsonValue = (value, dataType) match {
      case (null, _) => JNull
      case (i: Int, DateType) => JString(toString)
      case (l: Long, TimestampType | _: TimeType) => JString(toString)
      case (_: TimestampNanosVal, _: AnyTimestampNanoType) =>
        JString(toString)
      case (other, _) => JString(other.toString)
    }
    ("value" -> jsonValue) :: ("dataType" -> dataType.jsonValue) :: Nil
  }

  override def eval(input: InternalRow): Any = value

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val javaType = CodeGenerator.javaType(dataType)
    if (value == null) {
      ExprCode.forNullValue(dataType)
    } else {
      def toExprCode(code: String): ExprCode = {
        ExprCode.forNonNullValue(JavaCode.literal(code, dataType))
      }
      dataType match {
        case BooleanType | IntegerType | DateType | _: YearMonthIntervalType =>
          toExprCode(value.toString)
        case FloatType =>
          value.asInstanceOf[Float] match {
            case v if v.isNaN =>
              toExprCode("Float.NaN")
            case Float.PositiveInfinity =>
              toExprCode("Float.POSITIVE_INFINITY")
            case Float.NegativeInfinity =>
              toExprCode("Float.NEGATIVE_INFINITY")
            case _ =>
              toExprCode(s"${value}F")
          }
        case DoubleType =>
          value.asInstanceOf[Double] match {
            case v if v.isNaN =>
              toExprCode("Double.NaN")
            case Double.PositiveInfinity =>
              toExprCode("Double.POSITIVE_INFINITY")
            case Double.NegativeInfinity =>
              toExprCode("Double.NEGATIVE_INFINITY")
            case _ =>
              toExprCode(s"${value}D")
          }
        case ByteType | ShortType =>
          ExprCode.forNonNullValue(JavaCode.expression(s"($javaType)$value", dataType))
        case TimestampType | TimestampNTZType | LongType | _: DayTimeIntervalType | _: TimeType =>
          toExprCode(s"${value}L")
        case _ =>
          val constRef = ctx.addReferenceObj("literal", value, javaType)
          ExprCode.forNonNullValue(JavaCode.global(constRef, dataType))
      }
    }
  }

  override def sql: String = (value, dataType) match {
    case (_, NullType | _: ArrayType | _: MapType | _: StructType) if value == null => "NULL"
    case _ if value == null => s"CAST(NULL AS ${dataType.sql})"
    case (v: UTF8String, st: StringType) =>
      // Only render a `collate` clause for an explicit collation (including an explicit
      // `UTF8_BINARY`). The default `StringType` (the case object) has no explicit collation, so
      // it must render without a clause and stay distinguishable from an explicitly-collated
      // string on re-parse (e.g. so that default-collation resolution does not treat an
      // explicitly-collated literal as eligible for inheriting a default collation).
      val collateClause =
        if (DataTypeUtils.isDefaultStringCharOrVarcharType(st)) {
          ""
        } else {
          s" collate ${st.collationName}"
        }
      // Escapes all backslashes and single quotes.
      "'" + v.toString.replace("\\", "\\\\").replace("'", "\\'") + "'" + collateClause
    case (v: Byte, ByteType) => s"${v}Y"
    case (v: Short, ShortType) => s"${v}S"
    case (v: Long, LongType) => s"${v}L"
    // Float type doesn't have a suffix
    case (v: Float, FloatType) =>
      val castedValue = v match {
        case _ if v.isNaN => "'NaN'"
        case Float.PositiveInfinity => "'Infinity'"
        case Float.NegativeInfinity => "'-Infinity'"
        case _ => s"'$v'"
      }
      s"CAST($castedValue AS ${FloatType.sql})"
    case (v: Double, DoubleType) =>
      v match {
        case _ if v.isNaN => s"CAST('NaN' AS ${DoubleType.sql})"
        case Double.PositiveInfinity => s"CAST('Infinity' AS ${DoubleType.sql})"
        case Double.NegativeInfinity => s"CAST('-Infinity' AS ${DoubleType.sql})"
        case _ => s"${v}D"
      }
    case (v: Decimal, t: DecimalType) => s"${v}BD"
    case (v: Int, DateType) =>
      s"DATE '$toString'"
    // The parser derives TIME(7)..TIME(9) from the number of fractional digits (6 or fewer give
    // TIME(6)), so render exactly `precision` digits: truncate the value like formatNanos does
    // for the nanosecond timestamps, and pad back the trailing zeros the formatter strips.
    case (v: Long, t: TimeType) if t.precision > TimeType.MICROS_PRECISION =>
      val truncated = DateTimeUtils.truncateTimeToPrecision(v, t.precision)
      val time = new FractionTimeFormatter().format(truncated)
      s"TIME '${Literal.padToNanosPrecision(time, t.precision)}'"
    case (_: Long, _: TimeType) =>
      s"TIME '$toString'"
    case (v: Long, TimestampType) =>
      s"TIMESTAMP '$toString'"
    case (v: Long, TimestampNTZType) =>
      s"TIMESTAMP_NTZ '$toString'"
    // toString strips trailing zeros (display-only); pad back to exactly `precision` digits
    // here so the SQL literal round-trips correctly through the parser.
    case (_: TimestampNanosVal, t: TimestampNTZNanosType) =>
      s"TIMESTAMP_NTZ '${Literal.padToNanosPrecision(toString, t.precision)}'"
    case (_: TimestampNanosVal, t: TimestampLTZNanosType) =>
      s"TIMESTAMP_LTZ '${Literal.padToNanosPrecision(toString, t.precision)}'"
    case (i: CalendarInterval, CalendarIntervalType) =>
      s"INTERVAL '${i.toString}'"
    case (v: Array[Byte], BinaryType) => s"X'${HexFormat.of().withUpperCase().formatHex(v)}'"
    case (i: Long, DayTimeIntervalType(startField, endField)) =>
      toDayTimeIntervalString(i, ANSI_STYLE, startField, endField)
    case (i: Int, YearMonthIntervalType(startField, endField)) =>
      toYearMonthIntervalString(i, ANSI_STYLE, startField, endField)
    case (data: GenericArrayData, arrayType: ArrayType) =>
      val arrayValues: Array[String] =
        data.array.map {
          Literal(_, arrayType.elementType).sql
        }
      s"ARRAY(${arrayValues.mkString(", ")})"
    case (row: GenericInternalRow, structType: StructType) =>
      val structNames: Array[String] = structType.fields.map(_.name)
      val structValues: Array[String] =
        row.values.zip(structType.fields.map(_.dataType)).map { kv =>
          Literal(kv._1, kv._2).sql
        }
      val structFields: Array[String] =
        structNames.zip(structValues).map {
          kv => s"'${kv._1}', ${kv._2}"
        }
      s"NAMED_STRUCT(${structFields.mkString(", ")})"
    case (row: GenericInternalRow, objectType: SqlObjectType) =>
      objectType.fields.zip(row.values).map { case (field, value) =>
        s"${Literal(field.name).sql}, ${Literal(value, field.dataType).sql}"
      }.mkString("OBJECT(", ", ", ")")
    case (data: ArrayBasedMapData, mapType: MapType) =>
      val keyData = data.keyArray.asInstanceOf[GenericArrayData]
      val valueData = data.valueArray.asInstanceOf[GenericArrayData]
      val keysAndValues: Array[String] =
        keyData.array.zip(valueData.array).map { kv =>
          s"${Literal(kv._1, mapType.keyType).sql}, ${Literal(kv._2, mapType.valueType).sql}"
        }
      s"MAP(${keysAndValues.mkString(", ")})"
    case (v: VariantVal, variantType: VariantType) => s"PARSE_JSON('${v.toJson(timeZoneId)}')"
    // FILE has no literal syntax; render the form of its SQL value, as for display.
    case (_, ft: FileType) => TypeOps(ft).get.toSQLValue(value)
    case (_, UuidType) => TypeOps(UuidType).get.toSQLValue(value)
    case _ => value.toString
  }
}
