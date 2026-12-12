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

package org.apache.spark.sql.catalyst.util

import scala.collection.mutable

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.connector.catalog.Column
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._

object CharVarcharUtils extends Logging with SparkCharVarcharUtils {

  // visible for testing
  private[sql] val CHAR_VARCHAR_TYPE_STRING_METADATA_KEY = "__CHAR_VARCHAR_TYPE_STRING"

  /** JVM method name used by [[addPaddingForScan]] when read-side CHAR padding is on. */
  private[sql] val READ_SIDE_PADDING = "readSidePadding"

  /** JVM method name used by [[addPaddingForScan]] under standard CHAR/VARCHAR semantics. */
  private[sql] val CHAR_TYPE_READ_SIDE_CHECK = "charTypeReadSideCheck"

  private[sql] val VARCHAR_TYPE_READ_SIDE_CHECK = "varcharTypeReadSideCheck"

  /**
   * V2 function name for CHAR read-side padding. Distinct from SQL `RPAD` so connectors that
   * already allowlist `RPAD` for explicit `rpad()` do not inherit CHAR-scan rewrite. Emitted
   * only for equality, null-safe equality, inequality, or IN against a string of the CHAR
   * length. JDBC may compile it as the column only when the remote compares CHAR
   * blank-padded (see `JdbcDialect.isSupportedFunction`) and stored values never exceed
   * that length.
   */
  private[sql] val V2_CHAR_READ_SIDE_PADDING = "CHAR_READ_SIDE_PADDING"

  /**
   * Like [[hasCharVarchar]], but also inspects [[UserDefinedType]] storage types.
   * Python/Arrow host checks must match PySpark `_has_type`, which unwraps UDTs.
   */
  def hasCharVarcharIncludingUDT(dt: DataType): Boolean = {
    dt.existsRecursively {
      case _: CharType | _: VarcharType => true
      case u: UserDefinedType[_] => hasCharVarcharIncludingUDT(u.sqlType)
      case _ => false
    }
  }

  /**
   * Creates a StringRPad expression with the pad literal inheriting the collation from the
   * str expression's data type. This is necessary because StringRPad may be created after
   * CollationTypeCasts has run, so the default pad with StringType companion object would
   * not get its collation coerced to match the str expression.
   */
  private[sql] def createStringRPad(str: Expression, len: Expression): StringRPad = {
    StringRPad(str, len, Literal.create(" ", str.dataType))
  }

  /**
   * Replaces CharType/VarcharType with StringType recursively in the given struct type. If a
   * top-level StructField's data type is CharType/VarcharType or has nested CharType/VarcharType,
   * this method will add the original type string to the StructField's metadata, so that we can
   * re-construct the original data type with CharType/VarcharType later when needed.
   */
  def replaceCharVarcharWithStringInSchema(st: StructType): StructType = {
    charVarcharSchema(st, SQLConf.get.charVarcharFirstClassTypes)
  }

  /**
   * Like [[replaceCharVarcharWithStringInSchema]], but always rewrites the physical type to
   * unbounded STRING even when first-class CHAR/VARCHAR is enabled. Hive TRANSFORM script I/O
   * is STRING-on-the-wire; callers apply [[stringLengthCheck]] in a Project when first-class
   * CHAR/VARCHAR types are enabled.
   */
  def replaceCharVarcharWithStringInSchemaAlways(st: StructType): StructType = {
    charVarcharSchema(st, firstClassTypes = false)
  }

  /** Builds annotated fields in the representation a relation was analyzed with. */
  private[sql] def charVarcharSchema(
      st: StructType,
      firstClassTypes: => Boolean,
      restoreDeclaredTypes: Boolean = false): StructType = {
    lazy val keepTypes = firstClassTypes
    StructType(st.map(charVarcharField(_, keepTypes, restoreDeclaredTypes)))
  }

  private[sql] def charVarcharField(
      field: StructField,
      firstClassTypes: => Boolean,
      restoreDeclaredTypes: Boolean = false): StructField = {
    if (hasCharVarchar(field.dataType)) {
      val metadata = new MetadataBuilder().withMetadata(field.metadata)
        .putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, field.dataType.catalogString).build()
      val dt = if (firstClassTypes) field.dataType else {
        replaceCharVarcharWithStringAlways(field.dataType)
      }
      field.copy(dataType = dt, metadata = metadata)
    } else if (restoreDeclaredTypes) {
      // Some tables (e.g. JDBC) report fields converted to STRING by the session that loaded
      // them. The declaration supplies the bounds and collation for this read.
      getRawType(field.metadata).fold(field) { declared =>
        field.copy(dataType = restoreCharVarcharType(field.dataType, declared, firstClassTypes))
      }
    } else {
      field
    }
  }

  /**
   * Restores the declared bounds and collation of CHAR/VARCHAR leaves in the reader's layout.
   * Even in the unbounded STRING representation, comparisons use the declared collation.
   * Struct fields, their metadata and nested nullability still come from the reader.
   */
  private[sql] def restoreCharVarcharType(
      dt: DataType,
      declared: DataType,
      firstClassTypes: Boolean): DataType = {
    if (firstClassTypes && dt == declared) dt else mapStringLeaves(dt, declared) { (read, target) =>
      target match {
        case _: CharType | _: VarcharType =>
          if (firstClassTypes) target else StringHelper.plainStringType(target)
        case _ if read.collationId == target.collationId => target
        case _ => read
      }
    }
  }

  /** Transforms matching string leaves without adding fields omitted by pruning. */
  private[util] def mapStringLeaves(dt: DataType, declared: DataType)(
      f: (StringType, StringType) => StringType): DataType = {
    def recur(read: DataType, target: DataType): DataType = mapStringLeaves(read, target)(f)
    (dt, declared) match {
      case (s: StringType, d: StringType) => f(s, d)
      case (StructType(fields), struct: StructType) =>
        StructType(fields.map { field =>
          struct.getFieldIndex(field.name).fold(field) { i =>
            field.copy(dataType = recur(field.dataType, struct(i).dataType))
          }
        })
      case (a: ArrayType, d: ArrayType) =>
        a.copy(elementType = recur(a.elementType, d.elementType))
      case (m: MapType, d: MapType) =>
        m.copy(keyType = recur(m.keyType, d.keyType), valueType = recur(m.valueType, d.valueType))
      case _ => dt
    }
  }

  /**
   * Replaces CharType with VarcharType recursively in the given data type.
   */
  def replaceCharWithVarchar(dt: DataType): DataType = dt match {
    case ArrayType(et, nullable) =>
      ArrayType(replaceCharWithVarchar(et), nullable)
    case MapType(kt, vt, nullable) =>
      MapType(replaceCharWithVarchar(kt), replaceCharWithVarchar(vt), nullable)
    case StructType(fields) =>
      StructType(fields.map { field =>
        field.copy(dataType = replaceCharWithVarchar(field.dataType))
      })
    case c: CharType => VarcharType(c.length, c.collation)
    case _ => dt
  }

  /**
   * Replaces CharType/VarcharType with StringType recursively in the given data type, with a
   * warning message if it has char or varchar types
   */
  def replaceCharVarcharWithStringForCast(dt: DataType): DataType = {
    // standardSemantics takes precedence over legacy charVarcharAsString.
    if (SQLConf.get.charVarcharAsString && !SQLConf.get.charVarcharStandardSemantics) {
      replaceCharVarcharWithString(dt)
    } else if (hasCharVarchar(dt) && !SQLConf.get.charVarcharFirstClassTypes) {
      logWarning(log"The Spark cast operator does not support char/varchar type and simply treats" +
        log" them as string type. Please use string type directly to avoid confusion. Otherwise," +
        log" you can set ${MDC(CONFIG, SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key)} " +
        log"to true, so that Spark treat them as string type as same as Spark 3.0 and earlier")
      replaceCharVarcharWithString(dt)
    } else {
      dt
    }
  }

  /**
   * Removes the metadata entry that contains the original type string of CharType/VarcharType from
   * the given attribute's metadata.
   */
  def cleanAttrMetadata(attr: AttributeReference): AttributeReference = {
    attr.withMetadata(cleanMetadata(attr.metadata))
  }

  /**
   * Removes the metadata entry that contains the original type string of CharType/VarcharType from
   * the given metadata.
   */
  def cleanMetadata(metadata: Metadata): Metadata = {
    new MetadataBuilder()
      .withMetadata(metadata)
      .remove(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY)
      .build()
  }

  /**
   * Adds the CHAR/VARCHAR types of the V2 `columns` to the attributes of `output` with the same
   * names. `TableOutputResolver.applyColumnMetadata` removes them from the query of a write. An
   * expression stored with the table, such as a CHECK condition or a generation expression,
   * resolved against the result pads a string literal compared with a CHAR column, as the write
   * pads the stored values. A write that treats CHAR as STRING does not pad the values, so the
   * types are removed instead, also those of a query that reads a CHAR column and already matches
   * the table: `ApplyCharTypePadding` skips such a write, but not an expression analyzed under the
   * fixed settings of `StoredExpressionText`.
   */
  def withCharVarcharTypes(output: Seq[Attribute], columns: Array[Column]): Seq[Attribute] = {
    val conf = SQLConf.get
    // standardSemantics takes precedence over legacy charVarcharAsString.
    if (conf.charVarcharAsString && !conf.charVarcharStandardSemantics) {
      output.map(a => a.withMetadata(cleanMetadata(a.metadata)))
    } else {
      val charVarcharColumns = columns.filter(c => hasCharVarchar(c.dataType()))
      output.map { a =>
        charVarcharColumns.find(c => conf.resolver(c.name(), a.name)).fold(a) { c =>
          a.withMetadata(new MetadataBuilder().withMetadata(a.metadata)
            .putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, c.dataType().catalogString)
            .build())
        }
      }
    }
  }

  def getRawTypeString(metadata: Metadata): Option[String] = {
    if (metadata.contains(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY)) {
      Some(metadata.getString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY))
    } else {
      None
    }
  }

  /**
   * Re-construct the original data type from the type string in the given metadata.
   * This is needed when dealing with char/varchar columns/fields.
   */
  def getRawType(metadata: Metadata): Option[DataType] = {
    getRawTypeString(metadata).map(CatalystSqlParser.parseDataType)
  }

  /**
   * Re-construct the original schema from the type string in the given metadata of each field.
   */
  def getRawSchema(schema: StructType): StructType = {
    val fields = schema.map { field =>
      getRawType(field.metadata).map(dt => field.copy(dataType = dt)).getOrElse(field)
    }
    StructType(fields)
  }

  def getRawSchema(schema: StructType, conf: SQLConf): StructType = {
    val fields = schema.map { field =>
      getRawType(field.metadata).map { dt =>
        if (conf.getConf(SQLConf.CHAR_AS_VARCHAR)) {
          val metadata = new MetadataBuilder().withMetadata(field.metadata)
            .remove(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY).build()
          field.copy(dataType = replaceCharWithVarchar(dt), metadata = metadata)
        } else {
          field.copy(dataType = dt)
        }
      }.getOrElse(field)
    }
    StructType(fields)
  }

  /**
   * Applies assignment semantics when parsing text into a typed schema. CHAR values are padded,
   * and excess trailing spaces are trimmed when the remaining value fits. Non-space overflow
   * raises EXCEED_LIMIT_LENGTH. Null stays null, and unbounded STRING is unchanged.
   *
   * With first-class CHAR/VARCHAR semantics enabled, for example,
   * `from_json('{"c":"ab"}', 'c CHAR(4)')` produces `"ab  "`, while parsing `{"v":"abcd"}`
   * as `v VARCHAR(3)` in FAILFAST mode raises EXCEED_LIMIT_LENGTH.
   */
  def applyTextParseSemantics(value: UTF8String, dt: DataType): UTF8String = {
    if (value == null) {
      null
    } else {
      dt match {
        case c: CharType =>
          CharVarcharCodegenUtils.charTypeWriteSideCheck(value, c.length)
        case v: VarcharType =>
          CharVarcharCodegenUtils.varcharTypeWriteSideCheck(value, v.length)
        case _ => value
      }
    }
  }

  /**
   * True if a CHAR/VARCHAR map key is not a valid identity key: CHAR(n) must be exactly n
   * characters (shorter keys fail too); VARCHAR(n) must be at most n. STRING and other
   * key types never violate. Avro map-key checks use this; JSON/XML keep local checks.
   */
  def charVarcharMapKeyViolatesLength(key: UTF8String, keyType: DataType): Boolean = {
    keyType match {
      case c: CharType => key.numChars() != c.length
      case v: VarcharType => key.numChars() > v.length
      case _ => false
    }
  }

  /**
   * Caps a map key echoed in an error so a long user-supplied name cannot blow the message.
   */
  def truncateMapKeyForError(key: UTF8String, maxChars: Int = 128): UTF8String = {
    if (key != null && key.numChars() > maxChars) {
      UTF8String.concat(key.substring(0, maxChars), UTF8String.fromString("..."))
    } else {
      key
    }
  }

  /**
   * Returns an expression to apply write-side string length check for the given expression. A
   * string value can not exceed N characters if it's written into a CHAR(N)/VARCHAR(N)
   * column/field.
   */
  def stringLengthCheck(expr: Expression, targetAttr: Attribute): Expression = {
    getRawType(targetAttr.metadata).map { rawType =>
      stringLengthCheck(expr, rawType)
    }.getOrElse(expr)
  }

  /**
   * Write-side CHAR/VARCHAR length checks apply unless the session is on the legacy
   * `charVarcharAsString` path with no first-class types. `standardSemantics` and
   * `preserveCharVarcharTypeInfo` keep first-class types even if the legacy flag is also on.
   */
  def shouldApplyWriteSideLengthCheck(conf: SQLConf): Boolean = {
    !conf.charVarcharAsString || conf.charVarcharFirstClassTypes
  }

  def stringLengthCheck(expr: Expression, dt: DataType): Expression = {
    lazy val firstClassTypes = SQLConf.get.charVarcharFirstClassTypes
    processStringForCharVarchar(
      expr,
      dt,
      charFuncName = Some("charTypeWriteSideCheck"),
      varcharFuncName = Some("varcharTypeWriteSideCheck"),
      firstClassTypes = firstClassTypes)
  }

  // `firstClassTypes` decides whether the expressions it builds, the padding and the checks
  // alike, return CHAR/VARCHAR or STRING, and the element type of the lambda variable for arrays
  // and maps. It is by-name, so that it is only evaluated where an expression is built. Callers
  // pass a lazy val, so that it is evaluated at most once.
  private def processStringForCharVarchar(
      expr: Expression,
      dt: DataType,
      charFuncName: Option[String],
      varcharFuncName: Option[String],
      firstClassTypes: => Boolean): Expression = {
    dt match {
      case c: CharType if charFuncName.isDefined =>
        StaticInvoke(
          classOf[CharVarcharCodegenUtils],
          if (firstClassTypes) {
            c
          } else {
            c.toStringType
          },
          charFuncName.get,
          expr :: Literal(c.length) :: Nil,
          returnNullable = false)

      case v: VarcharType if varcharFuncName.isDefined =>
        StaticInvoke(
          classOf[CharVarcharCodegenUtils],
          if (firstClassTypes) {
            v
          } else {
            v.toStringType
          },
          varcharFuncName.get,
          expr :: Literal(v.length) :: Nil,
          returnNullable = false)

      case StructType(fields) =>
        val struct = CreateNamedStruct(fields.zipWithIndex.flatMap { case (f, i) =>
          Seq(Literal(f.name), processStringForCharVarchar(
            GetStructField(expr, i, Some(f.name)),
            f.dataType,
            charFuncName,
            varcharFuncName,
            firstClassTypes))
        }.toImmutableArraySeq)
        if (struct.valExprs.forall(_.isInstanceOf[GetStructField])) {
          // No field needs char/varchar processing, just return the original expression.
          expr
        } else {
          nullSafeRebuiltStruct(expr, struct)
        }

      case ArrayType(et, containsNull) =>
        processStringForCharVarcharInArray(
          expr, et, containsNull, charFuncName, varcharFuncName, firstClassTypes)

      case MapType(kt, vt, valueContainsNull) =>
        val keys = MapKeys(expr)
        val newKeys = processStringForCharVarcharInArray(
          keys, kt, containsNull = false, charFuncName, varcharFuncName, firstClassTypes)
        val values = MapValues(expr)
        val newValues = processStringForCharVarcharInArray(
          values, vt, valueContainsNull, charFuncName, varcharFuncName, firstClassTypes)
        if (newKeys.fastEquals(keys) && newValues.fastEquals(values)) {
          // If map key/value does not need char/varchar processing, return the original expression.
          expr
        } else {
          MapFromArrays(newKeys, newValues)
        }

      case _ => expr
    }
  }

  /**
   * Guard a rebuilt named_struct so a NULL input stays NULL. Use CaseWhen rather than If:
   * CollationTypeCoercion rewrites If (no same-type skip) and can widen VARCHAR collations
   * inside the struct to unbounded STRING. CaseWhen skips that when the branches already match.
   */
  private def nullSafeRebuiltStruct(expr: Expression, struct: CreateNamedStruct): Expression = {
    if (expr.nullable) {
      CaseWhen(Seq((IsNull(expr), Literal(null, struct.dataType))), Some(struct))
    } else {
      struct
    }
  }

  private def processStringForCharVarcharInArray(
      arr: Expression,
      et: DataType,
      containsNull: Boolean,
      charFuncName: Option[String],
      varcharFuncName: Option[String],
      firstClassTypes: => Boolean): Expression = {
    val elementType = if (firstClassTypes) et else replaceCharVarcharWithStringAlways(et)
    val param = NamedLambdaVariable("x", elementType, containsNull)
    val funcBody =
      processStringForCharVarchar(param, et, charFuncName, varcharFuncName, firstClassTypes)
    if (funcBody.fastEquals(param)) {
      // If array element does not need char/varchar processing, return the original expression.
      arr
    } else {
      ArrayTransform(arr, LambdaFunction(funcBody, Seq(param)))
    }
  }

  def addPaddingForScan(attr: Attribute): Expression = {
    // Driven by metadata rather than attr.dataType even when Char/Varchar are first-class types.
    // The metadata is the "not yet padded" marker: ApplyCharTypePadding rebuilds the relation via
    // cleanAttrMetadata, so a second application of the rule finds no raw type and leaves the plan
    // alone. Keying off attr.dataType instead would re-pad an already-padded scan on every pass and
    // break the Once strategy's idempotence check.
    getRawType(attr.metadata).map { dt =>
      val mode = if (SQLConf.get.charVarcharStandardSemantics) {
        CharVarcharReadMode.Check
      } else {
        CharVarcharReadMode.Padding
      }
      lazy val firstClassTypes = SQLConf.get.charVarcharFirstClassTypes
      addPaddingForScan(attr, dt, mode, firstClassTypes)
    }.getOrElse(attr)
  }

  /**
   * Returns the read-side normalization of `expr`, a value of the raw type `rawType`, in the
   * given mode: the read-side CHAR padding, or the read-side CHAR/VARCHAR checks. Unlike the
   * overload for an attribute, building the expression does not read the session configs, so a
   * scan can build it when it executes. `firstClassTypes` decides whether the normalization, in
   * either mode, returns CHAR/VARCHAR or STRING, and has to agree with the type of `expr`. It is
   * by-name and only evaluated where an expression is built. Evaluating a map still reads the map
   * key dedup policy, because padding can make keys equal.
   */
  private[sql] def addPaddingForScan(
      expr: Expression,
      rawType: DataType,
      mode: CharVarcharReadMode,
      firstClassTypes: => Boolean): Expression = mode match {
    case CharVarcharReadMode.Check =>
      // Pad CHAR and enforce length limits for CHAR/VARCHAR (trim trailing blanks first).
      processStringForCharVarchar(
        expr,
        rawType,
        charFuncName = Some(CHAR_TYPE_READ_SIDE_CHECK),
        varcharFuncName = Some(VARCHAR_TYPE_READ_SIDE_CHECK),
        firstClassTypes = firstClassTypes)
    case CharVarcharReadMode.Padding =>
      processStringForCharVarchar(
        expr,
        rawType,
        charFuncName = Some(READ_SIDE_PADDING),
        varcharFuncName = None,
        firstClassTypes = firstClassTypes)
  }

  /**
   * Matches the read-side CHAR padding that [[addPaddingForScan]] wraps a column in (when
   * standard semantics are off) and extracts the padded expression and the CHAR length.
   */
  private[sql] object ReadSidePadding {
    def unapply(e: Expression): Option[(Expression, Int)] = e match {
      case s @ StaticInvoke(_, _, READ_SIDE_PADDING, Seq(child, Literal(n: Int, _)), _, _, _, _,
          None) if s.staticObject == classOf[CharVarcharCodegenUtils] =>
        Some((child, n))
      case _ => None
    }
  }

  /**
   * Matches what [[addPaddingForScan]] wraps a column in: the read-side CHAR padding, or under
   * standard CHAR/VARCHAR semantics one of the read-side checks. Extracts the wrapped expression,
   * the length, and whether shorter values are padded to that length, as the padding and the CHAR
   * check do. Unlike [[ReadSidePadding]] it also matches the checks, which trim trailing spaces and
   * fail on values still longer than the length, so it must not be used to compile padding.
   */
  private[sql] object ReadSidePaddingOrCheck {
    def unapply(e: Expression): Option[(Expression, Int, Boolean)] = e match {
      case s @ StaticInvoke(_, _, name, Seq(child, Literal(n: Int, _)), _, _, _, _, None)
          if s.staticObject == classOf[CharVarcharCodegenUtils] =>
        name match {
          case READ_SIDE_PADDING | CHAR_TYPE_READ_SIDE_CHECK => Some((child, n, true))
          case VARCHAR_TYPE_READ_SIDE_CHECK => Some((child, n, false))
          case _ => None
        }
      case _ => None
    }
  }

  /**
   * Strips a cast of a CHAR, VARCHAR or STRING value to a STRING of the same collation, such as
   * the one a comparison with a STRING adds when CHAR and VARCHAR are first-class types. Such a
   * cast returns the value unchanged, so the result is unique, or estimated, as the child is.
   */
  def stripCastToPlainString(e: Expression): Expression = e match {
    case Cast(child, to: StringType, _, _) if StringHelper.plainStringType(child.dataType) == to =>
      child
    case _ => e
  }

  /**
   * Matches the padding or widening that a comparison of CHAR or VARCHAR values, or a set
   * operation of such values of different types, adds to a value, or that a query writes
   * explicitly: rpad with spaces of a CHAR value to a length at least its own, unless writes do
   * not pad CHAR values, or a cast of a CHAR value to a CHAR or VARCHAR type at least as long, or
   * of a VARCHAR value to a VARCHAR type at least as long, of the same collation. Extracts the
   * value, the target length N, whether the target pads to N, and the declared length M of the
   * value. Values longer than N can become equal, as rpad truncates them, and so can unpadded CHAR
   * values that differ only in trailing spaces, also ones longer than M, such as 'ab   ' and the
   * padded 'ab ' of a CHAR(3) value padded to 5. So the result is not unique where the value is.
   */
  private[sql] object CharVarcharWidening {
    def unapply(e: Expression): Option[(Expression, Int, Boolean, Int)] = e match {
      // A cast of the same collation to a type that `StringHelper.isMoreConstrained` allows, the
      // condition under which type coercion casts one CHAR or VARCHAR type to another.
      case Cast(child, to: StringType, _, _) =>
        for {
          (n, padsToLength) <- lengthOf(to)
          from <- declaredType(child)
          if from.collationId == to.collationId && StringHelper.isMoreConstrained(from, to)
          (m, _) <- lengthOf(from)
        } yield (child, n, padsToLength, m)
      // `createStringRPad` gives the pad the type of the padded value, so the pad of a CHAR(N)
      // value is N spaces, which pads the same way as one space. On the legacy path that treats
      // CHAR as STRING, writes do not pad CHAR values, so the stored values can differ only in
      // trailing spaces, which rpad makes equal.
      case StringRPad(child, Literal(n: Int, IntegerType), Literal(pad: UTF8String, _))
          if pad.numBytes > 0 && pad.toString.forall(_ == ' ') &&
            shouldApplyWriteSideLengthCheck(SQLConf.get) =>
        declaredType(child).map(_.constraint).collect {
          case FixedLength(m) if m <= n => (child, n, true, m)
        }
      case _ => None
    }

    /** The length of a CHAR or VARCHAR type, and whether it pads values to that length. */
    private def lengthOf(dataType: StringType): Option[(Int, Boolean)] = dataType.constraint match {
      case FixedLength(n) => Some((n, true))
      case MaxLength(n) => Some((n, false))
      case NoConstraint => None
    }

    // The CHAR or VARCHAR type of a value, also of a column read as STRING with its declared type
    // in the metadata, and of the read-side padding of a CHAR column, which a predicate pushed
    // below the read-side Project compares.
    private def declaredType(e: Expression): Option[StringType] = e.dataType match {
      case s: StringType if !StringHelper.isPlainString(s) => Some(s)
      case s: StringType => e match {
        case a: Attribute => getRawType(a.metadata).collect {
          case t: StringType if !StringHelper.isPlainString(t) => t
        }
        case ReadSidePaddingOrCheck(_, n, true) => Some(new CharType(n, Some(s.collationId)))
        case _ => None
      }
      case _ => None
    }
  }

  /**
   * Return expressions to apply char type padding for the string comparison between the given
   * attributes. When comparing two char type columns/fields, we need to pad the shorter one to
   * the longer length.
   */
  def addPaddingInStringComparison(attrs: Seq[Attribute], alwaysPad: Boolean): Seq[Expression] = {
    val rawTypes = attrs.map(attr => getRawType(attr.metadata))
    if (rawTypes.exists(_.isEmpty)) {
      attrs
    } else if (attrs.exists(attr => !RowOrdering.isOrderable(attr.dataType))) {
      // Comparing a non-orderable type, such as a struct holding a MAP, is rejected later by
      // CheckAnalysis. Leave it alone so the error names the attribute the user wrote rather
      // than the rewritten struct.
      attrs
    } else {
      val typeWithTargetCharLength = rawTypes.map(_.get).reduce(typeWithWiderCharLength)
      attrs.zip(rawTypes.map(_.get)).map { case (attr, rawType) =>
        padCharToTargetLength(attr, rawType, typeWithTargetCharLength, alwaysPad).getOrElse(attr)
      }
    }
  }

  private def typeWithWiderCharLength(type1: DataType, type2: DataType): DataType = {
    (type1, type2) match {
      case (c1: CharType, c2: CharType) =>
        CharType(math.max(c1.length, c2.length), c1.collation)
      case (StructType(fields1), StructType(fields2)) =>
        assert(fields1.length == fields2.length)
        StructType(fields1.zip(fields2).map { case (left, right) =>
          StructField("", typeWithWiderCharLength(left.dataType, right.dataType))
        })
      case (ArrayType(et1, _), ArrayType(et2, _)) =>
        ArrayType(typeWithWiderCharLength(et1, et2))
      case _ => NullType
    }
  }

  private def padCharToTargetLength(
      expr: Expression,
      rawType: DataType,
      typeWithTargetCharLength: DataType,
      alwaysPad: Boolean): Option[Expression] = {
    (rawType, typeWithTargetCharLength) match {
      case (c: CharType, t: CharType) if alwaysPad || t.length > c.length =>
        Some(createStringRPad(expr, Literal(t.length)))

      case (StructType(fields), StructType(targets)) =>
        assert(fields.length == targets.length)
        var i = 0
        var needPadding = false
        val createStructExprs = mutable.ArrayBuffer.empty[Expression]
        while (i < fields.length) {
          val field = fields(i)
          val fieldExpr = GetStructField(expr, i, Some(field.name))
          val padded = padCharToTargetLength(
            fieldExpr, field.dataType, targets(i).dataType, alwaysPad)
          // Accumulate: any single field needing padding means the struct must be rebuilt,
          // otherwise the padding computed for earlier fields would be discarded.
          needPadding |= padded.isDefined
          createStructExprs += Literal(field.name)
          createStructExprs += padded.getOrElse(fieldExpr)
          i += 1
        }
        if (needPadding) {
          val struct = CreateNamedStruct(createStructExprs.toSeq)
          // Rebuilding the struct field by field loses the nullability of the struct itself:
          // GetStructField on a NULL struct yields NULL fields, which CreateNamedStruct would
          // turn into a non-NULL struct of NULLs. Guard it the same way the scan-side rewrite
          // in processStringForCharVarchar does.
          Some(nullSafeRebuiltStruct(expr, struct))
        } else {
          None
        }

      case (ArrayType(et, containsNull), ArrayType(target, _)) =>
        val param = NamedLambdaVariable("x", replaceCharVarcharWithString(et), containsNull)
        padCharToTargetLength(param, et, target, alwaysPad).map { padded =>
          val func = LambdaFunction(padded, Seq(param))
          ArrayTransform(expr, func)
        }

      // We don't handle MapType here as it's not comparable.

      case _ => None
    }
  }
}
