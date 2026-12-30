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

object CharVarcharUtils extends Logging with SparkCharVarcharUtils {

  // visible for testing
  private[sql] val CHAR_VARCHAR_TYPE_STRING_METADATA_KEY = "__CHAR_VARCHAR_TYPE_STRING"

  // Internal keys that `Union.mergeChildOutputs` puts on a union's output column so that its
  // declared VARCHAR type does not depend on how the union is nested. They only live in plans:
  // `getRawSchema` and `removeInternalMetadata` drop them.
  // The declared type of the union's first SELECT, set when the merge widened it.
  private[sql] val UNION_FIRST_SELECT_TYPE_METADATA_KEY = "__union_first_select_char_varchar_type"
  // Set when some SELECT of the union has no VARCHAR type that the merge can widen with the
  // others, so that an enclosing union keeps the first SELECT's declared type as well.
  private[sql] val UNION_VARCHAR_NOT_WIDENED_METADATA_KEY = "__union_varchar_not_widened"

  /** Removes the internal keys of `Union.mergeChildOutputs` from the given metadata. */
  def removeUnionMergeMetadata(metadata: Metadata): Metadata = {
    if (metadata.contains(UNION_FIRST_SELECT_TYPE_METADATA_KEY) ||
        metadata.contains(UNION_VARCHAR_NOT_WIDENED_METADATA_KEY)) {
      new MetadataBuilder().withMetadata(metadata)
        .remove(UNION_FIRST_SELECT_TYPE_METADATA_KEY)
        .remove(UNION_VARCHAR_NOT_WIDENED_METADATA_KEY)
        .build()
    } else {
      metadata
    }
  }

  /**
   * Removes the internal keys of `Union.mergeChildOutputs` from the fields of a schema, including
   * nested struct fields: a struct built from a union's column, as by `named_struct`, copies the
   * column's metadata into its field.
   */
  def removeUnionMergeMetadata(schema: StructType): StructType =
    removeUnionMergeMetadataInType(schema).asInstanceOf[StructType]

  private def removeUnionMergeMetadataInType(dt: DataType): DataType = dt match {
    case s: StructType =>
      val fields = s.fields.map { f =>
        f.copy(dataType = removeUnionMergeMetadataInType(f.dataType),
          metadata = removeUnionMergeMetadata(f.metadata))
      }
      if (fields.zip(s.fields).forall { case (n, o) =>
          (n.dataType eq o.dataType) && (n.metadata eq o.metadata) }) {
        s
      } else {
        StructType(fields)
      }
    case a: ArrayType =>
      val e = removeUnionMergeMetadataInType(a.elementType)
      if (e eq a.elementType) a else a.copy(elementType = e)
    case m: MapType =>
      val k = removeUnionMergeMetadataInType(m.keyType)
      val v = removeUnionMergeMetadataInType(m.valueType)
      if ((k eq m.keyType) && (v eq m.valueType)) m else m.copy(keyType = k, valueType = v)
    case other => other
  }

  /** JVM method name used by [[addPaddingForScan]] when read-side CHAR padding is on. */
  private[sql] val READ_SIDE_PADDING = "readSidePadding"

  /** JVM method name used by [[addPaddingForScan]] under standard CHAR/VARCHAR semantics. */
  private[sql] val CHAR_TYPE_READ_SIDE_CHECK = "charTypeReadSideCheck"

  private[sql] val VARCHAR_TYPE_READ_SIDE_CHECK = "varcharTypeReadSideCheck"

  /** JVM method name used by [[narrowCharToLength]]. */
  private[sql] val CHAR_TYPE_NARROWING = "charTypeNarrowing"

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

  /** Pads the given CHAR value to the length of `charType` as read-side padding does. */
  private[sql] def createReadSidePadding(str: Expression, charType: CharType): Expression = {
    lazy val firstClassTypes = SQLConf.get.charVarcharFirstClassTypes
    processStringForCharVarchar(
      str,
      charType,
      charFuncName = Some(READ_SIDE_PADDING),
      varcharFuncName = None,
      firstClassTypes = firstClassTypes,
      trustNestedNotNull = trustsNestedNotNull(SQLConf.get))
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
    // First-class CHAR/VARCHAR types take precedence over legacy charVarcharAsString.
    if (SQLConf.get.charVarcharFirstClassTypes || !hasCharVarchar(dt)) {
      dt
    } else {
      if (!SQLConf.get.charVarcharAsString) {
        logWarning(log"The Spark cast operator does not support char/varchar type and simply " +
          log"treats them as string type. Please use string type directly to avoid confusion. " +
          log"Otherwise, you can set ${MDC(CONFIG, SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key)} " +
          log"to true, so that Spark treat them as string type as same as Spark 3.0 and earlier")
      }
      // Unlike `replaceCharVarcharWithString`, this also replaces the attributes of an OBJECT. A
      // table column keeps them, so that a write to it still checks their length.
      DataType.replaceCharVarcharWithCollationPreservingString(dt)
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
   * This is needed when dealing with char/varchar columns/fields. Callers that hold the physical
   * [[DataType]] should prefer `getRawType(dataType, metadata)`, since this overload cannot parse
   * unquoted struct field names that need escaping.
   */
  def getRawType(metadata: Metadata): Option[DataType] = {
    getRawTypeString(metadata).map(parseRawType)
  }

  /** Parses a type string that was stored in the metadata of a column. */
  private[sql] def parseRawType(raw: String): DataType = {
    StoredSqlText.withStoredText(CatalystSqlParser.parseDataType(raw))
  }

  // `catalogString` leaves struct field names (as Hive expects) and object field names unquoted,
  // so use the physical schema to quote field names before parsing the annotation, and restore
  // physical leaf types that `parseDataType` drops or re-interprets: TimestampType (which would
  // otherwise follow `spark.sql.timestampType`) and UserDefinedType.
  private[sql] def getRawType(dataType: => DataType, metadata: Metadata): Option[DataType] = {
    getRawTypeString(metadata).map { raw =>
      val dt = dataType
      val parsed = parseRawType(quoteRawFieldNames(dt, raw))
      mergeParsedRawType(dt, parsed)
    }
  }

  private def mergeParsedRawType(physical: DataType, parsed: DataType): DataType = {
    def mergeFields(pFields: Array[StructField], rFields: Array[StructField]) =
      rFields.zip(pFields).map { case (rf, pf) =>
        if (rf.name == pf.name) rf.copy(dataType = mergeParsedRawType(pf.dataType, rf.dataType))
        else rf
      }
    (physical, parsed) match {
      case (TimestampType, TimestampNTZType) => TimestampType
      case (p: TimestampLTZNanosType, r: TimestampNTZNanosType) if p.precision == r.precision => p
      case (p: UserDefinedType[_], r)
          if DataType.equalsIgnoreNullability(p.sqlType, mergeParsedRawType(p.sqlType, r)) => p
      case (StructType(pFields), StructType(rFields)) if pFields.length == rFields.length =>
        StructType(mergeFields(pFields, rFields))
      case (SqlObjectType(pFields), SqlObjectType(rFields)) if pFields.length == rFields.length =>
        SqlObjectType(mergeFields(pFields, rFields))
      case (ArrayType(pEt, _), a @ ArrayType(rEt, _)) =>
        a.copy(elementType = mergeParsedRawType(pEt, rEt))
      case (MapType(pKt, pVt, _), m @ MapType(rKt, rVt, _)) =>
        m.copy(
          keyType = mergeParsedRawType(pKt, rKt),
          valueType = mergeParsedRawType(pVt, rVt))
      case (_, r) => r
    }
  }

  /**
   * Recover declared CHAR/VARCHAR types from either a whole-column annotation or annotations on
   * individual fields (e.g. named_struct('a', c)). Take only the length types from annotations:
   * the actual data type supplies the field names, nullability and non-CHAR/VARCHAR metadata.
   */
  private[sql] def restoreCharVarcharTypes(dataType: DataType, metadata: Metadata): DataType = {
    def restore(dt: DataType, rawType: => Option[DataType]): DataType = dt match {
      case s: StringType if StringHelper.isPlainString(s) =>
        rawType.collect {
          case c: CharType if c.toStringType == s => c
          case v: VarcharType if v.toStringType == s => v
        }.getOrElse(s)
      case StructType(fields) =>
        lazy val rawFields = rawType.collect { case StructType(fs) => fs }
        StructType(fields.zipWithIndex.map { case (field, i) =>
          val fieldType = restore(field.dataType, getRawType(field.dataType, field.metadata)
            .orElse(rawFields.flatMap(_.lift(i)).filter(_.name == field.name).map(_.dataType)))
          field.copy(dataType = fieldType,
            metadata = field.metadata.withKeyRemoved(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY))
        })
      case a: ArrayType =>
        a.copy(elementType = restore(a.elementType,
          rawType.collect { case r: ArrayType => r.elementType }))
      case m: MapType =>
        lazy val rawMap = rawType.collect { case r: MapType => r }
        m.copy(
          keyType = restore(m.keyType, rawMap.map(_.keyType)),
          valueType = restore(m.valueType, rawMap.map(_.valueType)))
      case other => other
    }
    restore(dataType, getRawType(dataType, metadata))
  }

  // Annotations record `catalogString` with unquoted struct and object field names, e.g.
  // struct<a.b:char(5)>. Only rewrite an exact catalogString-shaped declaration: the physical
  // schema supplies the field boundaries, even if a name contains special characters, backticks,
  // or SQL reserved keywords under `spark.sql.ansi.enforceReservedKeywords`. Already quoted SQL is
  // left alone.
  private def quoteRawFieldNames(dataType: => DataType, raw: String): String = {
    if (!raw.contains("struct<") && !raw.contains("object<")) return raw
    val dt = dataType
    val result = new java.lang.StringBuilder(raw.length)
    var pos = 0
    def take(token: String, spelling: String): Boolean = {
      if (!raw.startsWith(token, pos)) return false
      pos += token.length
      result.append(spelling)
      true
    }
    def copy(token: String): Boolean = take(token, token)
    def visit(t: DataType): Boolean = t match {
      case StructLike(fields) =>
        copy(t.typeName + "<") && fields.indices.forall { i =>
          val field = fields(i)
          (i == 0 || copy(",")) &&
            take(field.name + ":", QuotingUtils.quoteIdentifier(field.name) + ":") &&
            visit(field.dataType)
        } && copy(">")
      case ArrayType(et, _) => copy("array<") && visit(et) && copy(">")
      case MapType(kt, vt, _) => copy("map<") && visit(kt) && copy(",") && visit(vt) && copy(">")
      case u: UserDefinedType[_] => visit(u.sqlType)
      case _: StringType =>
        // The annotation can have CHAR(n) or VARCHAR(n) where the physical type is STRING.
        val start = pos
        while (pos < raw.length && raw(pos) != ',' && raw(pos) != '>') pos += 1
        result.append(raw, start, pos)
        pos > start
      case other => copy(other.catalogString)
    }
    if (visit(dt) && pos == raw.length) result.toString else raw
  }

  /**
   * Re-construct the original schema from the type string in the given metadata of each field.
   */
  def getRawSchema(schema: StructType): StructType = {
    val fields = removeUnionMergeMetadata(schema).map { field =>
      getRawType(field.dataType, field.metadata).map(dt => field.copy(dataType = dt))
        .getOrElse(field)
    }
    StructType(fields)
  }

  def getRawSchema(schema: StructType, conf: SQLConf): StructType = {
    val fields = removeUnionMergeMetadata(schema).map { field =>
      getRawType(field.dataType, field.metadata).map { dt =>
        if (conf.getConf(SQLConf.CHAR_AS_VARCHAR)) {
          field.copy(
            dataType = replaceCharWithVarchar(dt),
            metadata = cleanMetadata(field.metadata))
        } else {
          field.copy(dataType = dt)
        }
      }.getOrElse(field)
    }
    StructType(fields)
  }

  /**
   * Like `getRawSchema(StructType)`, but restores CHAR/VARCHAR types onto each field's physical
   * type via [[restoreCharVarcharTypes]] so nested field comments, nullability and per-field
   * annotations (such as `named_struct`) are preserved. Does not apply `spark.sql.charAsVarchar`,
   * because evolution views must store their query's exact types to avoid failing schema sync on
   * read.
   */
  private[sql] def restoreRawSchema(schema: StructType): StructType = {
    StructType(schema.map { field =>
      field.copy(dataType = restoreCharVarcharTypes(field.dataType, field.metadata))
    })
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
    getRawType(targetAttr.dataType, targetAttr.metadata).map { rawType =>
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
      firstClassTypes = firstClassTypes,
      trustNestedNotNull = trustsNestedNotNull(SQLConf.get))
  }

  /**
   * Whether the CHAR/VARCHAR processing of a struct, array or map keeps the nested NOT NULL that
   * the type of its input declares, and whether writes check it, which
   * `spark.sql.legacy.charVarcharIgnoreNestedNotNull` turns off.
   */
  private[sql] def trustsNestedNotNull(conf: SQLConf): Boolean =
    !conf.getConf(SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL)

  /**
   * The CHAR/VARCHAR type of `attr` restored from its metadata, parsed against the type of `attr`
   * as by `getRawType(dataType, metadata)`, so that struct field names that need quoting parse.
   * While [[trustsNestedNotNull]] holds for the session, it takes the nested nullability of the
   * type of `attr` where the two have the same shape; otherwise it is the metadata type, whose
   * nested fields, elements and values are all nullable. The type string in the metadata does not
   * record a nested NOT NULL, so a write resolved against it would not check one.
   */
  def getRawTypeWithNullability(attr: Attribute): Option[DataType] = {
    getRawType(attr.dataType, attr.metadata).map { rawType =>
      if (trustsNestedNotNull(SQLConf.get)) withNullabilityOf(rawType, attr.dataType) else rawType
    }
  }

  /**
   * The column `attr` of a write target without its CHAR/VARCHAR metadata, once the write output
   * is resolved against [[getRawTypeWithNullability]] of `attr`. While [[trustsNestedNotNull]]
   * does not hold, that type has no nested NOT NULL, so the column takes its nested nullability.
   * Otherwise the resolved write would be resolved again against the nested NOT NULL of the
   * column's own type, and would check it.
   */
  def cleanWriteTargetAttr(attr: AttributeReference): AttributeReference = {
    val cleaned = cleanAttrMetadata(attr)
    if (trustsNestedNotNull(SQLConf.get)) {
      cleaned
    } else {
      getRawTypeWithNullability(attr)
        .map(rawType => cleaned.withDataType(withNullabilityOf(attr.dataType, rawType)))
        .getOrElse(cleaned)
    }
  }

  // `firstClassTypes` decides whether the expressions it builds, the padding and the checks
  // alike, return CHAR/VARCHAR or STRING, and the element type of the lambda variable for arrays
  // and maps. It is by-name, so that it is only evaluated where an expression is built. Callers
  // pass a lazy val, so that it is evaluated at most once.
  //
  // `dt` is often restored from the CHAR/VARCHAR type string in the column metadata, which does
  // not record nested NOT NULL. A rebuilt struct therefore takes the nullability of its fields
  // from `expr.dataType`, unless `trustNestedNotNull` is false. `knownNotNull` says that `expr`
  // cannot be NULL where the result is evaluated, although `expr.nullable` may say otherwise: it
  // is a field that the input type declares NOT NULL, read where its parent struct is not NULL.
  private def processStringForCharVarchar(
      expr: Expression,
      dt: DataType,
      charFuncName: Option[String],
      varcharFuncName: Option[String],
      firstClassTypes: => Boolean,
      trustNestedNotNull: Boolean,
      knownNotNull: Boolean = false): Expression = {
    // The padding and the checks return NULL only for a NULL input.
    def stringArg: Expression = if (knownNotNull && expr.nullable) KnownNotNull(expr) else expr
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
          stringArg :: Literal(c.length) :: Nil,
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
          stringArg :: Literal(v.length) :: Nil,
          returnNullable = false)

      case StructType(fields) =>
        val inputFields = expr.dataType match {
          case st: StructType if trustNestedNotNull && st.length == fields.length => Some(st.fields)
          case _ => None
        }
        // The fields of the rebuilt struct are only evaluated where `expr` is not NULL, so a field
        // that the input type declares NOT NULL is not NULL there.
        val fieldKnownNotNull = fields.indices.map(i => inputFields.exists(!_(i).nullable))
        val fieldValues = fields.zipWithIndex.map { case (f, i) =>
          processStringForCharVarchar(
            GetStructField(expr, i, Some(f.name)),
            f.dataType,
            charFuncName,
            varcharFuncName,
            firstClassTypes,
            trustNestedNotNull,
            fieldKnownNotNull(i))
        }
        if (fieldValues.forall(_.isInstanceOf[GetStructField])) {
          // No field needs char/varchar processing, just return the original expression.
          expr
        } else {
          // The tag is the outermost node of a field value, so that extracts and nested schema
          // pruning still reach the field access beneath it.
          val struct = CreateNamedStruct(fields.indices.flatMap { i =>
            val value = fieldValues(i)
            Seq(
              Literal(fields(i).name),
              if (fieldKnownNotNull(i) && value.nullable) KnownNotNull(value) else value)
          })
          // A struct that is known not to be NULL here needs no NULL guard of its own, which also
          // keeps it a plain named_struct that extracts of its fields fold through.
          if (knownNotNull) struct else nullSafeRebuiltStruct(expr, struct)
        }

      case ArrayType(et, containsNull) =>
        processStringForCharVarcharInArray(
          expr, et, containsNull, charFuncName, varcharFuncName, firstClassTypes,
          trustNestedNotNull)

      case MapType(kt, vt, valueContainsNull) =>
        val keys = MapKeys(expr)
        val newKeys = processStringForCharVarcharInArray(
          keys, kt, containsNull = false, charFuncName, varcharFuncName, firstClassTypes,
          trustNestedNotNull)
        val values = MapValues(expr)
        val newValues = processStringForCharVarcharInArray(
          values, vt, valueContainsNull, charFuncName, varcharFuncName, firstClassTypes,
          trustNestedNotNull)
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
      firstClassTypes: => Boolean,
      trustNestedNotNull: Boolean): Expression = {
    val elementType = if (firstClassTypes) et else replaceCharVarcharWithStringAlways(et)
    // The lambda variable takes its nullability from the elements of `arr`, as a rebuilt struct
    // takes it from its input, rather than from `et`.
    val param = arr.dataType match {
      case ArrayType(inputType, inputContainsNull) if trustNestedNotNull =>
        NamedLambdaVariable("x", withNullabilityOf(elementType, inputType), inputContainsNull)
      case _ =>
        NamedLambdaVariable("x", elementType, containsNull)
    }
    val funcBody = processStringForCharVarchar(
      param, et, charFuncName, varcharFuncName, firstClassTypes, trustNestedNotNull)
    if (funcBody.fastEquals(param)) {
      // If array element does not need char/varchar processing, return the original expression.
      arr
    } else {
      ArrayTransform(arr, LambdaFunction(funcBody, Seq(param)))
    }
  }

  // `dt` with the nested nullability of `like`, wherever the two have the same shape.
  private def withNullabilityOf(dt: DataType, like: DataType): DataType = (dt, like) match {
    case (StructType(fields), StructType(likeFields)) if fields.length == likeFields.length =>
      StructType(fields.zip(likeFields).map { case (f, l) =>
        f.copy(dataType = withNullabilityOf(f.dataType, l.dataType), nullable = l.nullable)
      })
    case (ArrayType(et, _), ArrayType(likeEt, likeContainsNull)) =>
      ArrayType(withNullabilityOf(et, likeEt), likeContainsNull)
    case (MapType(kt, vt, _), MapType(likeKt, likeVt, likeValueContainsNull)) =>
      MapType(withNullabilityOf(kt, likeKt), withNullabilityOf(vt, likeVt), likeValueContainsNull)
    case _ => dt
  }

  def addPaddingForScan(attr: Attribute): Expression = {
    // Driven by metadata rather than attr.dataType even when Char/Varchar are first-class types.
    // The metadata is the "not yet padded" marker: ApplyCharTypePadding rebuilds the relation via
    // cleanAttrMetadata, so a second application of the rule finds no raw type and leaves the plan
    // alone. Keying off attr.dataType instead would re-pad an already-padded scan on every pass and
    // break the Once strategy's idempotence check.
    // The padding keeps the type of `attr`, which the plan above it was resolved against: under
    // first-class CHAR/VARCHAR typing, a column that the relation keeps as STRING with CHAR/VARCHAR
    // metadata, such as one whose catalog schema stores it so, is padded as STRING.
    getRawType(attr.dataType, attr.metadata).map { dt =>
      val mode = if (SQLConf.get.charVarcharStandardSemantics) {
        CharVarcharReadMode.Check
      } else {
        CharVarcharReadMode.Padding
      }
      lazy val firstClassTypes = hasCharVarchar(attr.dataType)
      addPaddingForScan(attr, dt, mode, firstClassTypes, trustsNestedNotNull(SQLConf.get))
    }.getOrElse(attr)
  }

  /**
   * Returns the read-side normalization of `expr`, a value of the raw type `rawType`, in the
   * given mode: the read-side CHAR padding, or the read-side CHAR/VARCHAR checks. Unlike the
   * overload for an attribute, building the expression does not read the session configs, so a
   * scan can build it when it executes. `firstClassTypes` decides whether the normalization, in
   * either mode, returns CHAR/VARCHAR or STRING, and has to agree with the type of `expr`. It is
   * by-name and only evaluated where an expression is built. `trustNestedNotNull` decides whether
   * the normalization keeps the nested NOT NULL that the type of `expr` declares (see
   * [[trustsNestedNotNull]]). Evaluating a map still reads the map key dedup policy, because
   * padding can make keys equal.
   */
  private[sql] def addPaddingForScan(
      expr: Expression,
      rawType: DataType,
      mode: CharVarcharReadMode,
      firstClassTypes: => Boolean,
      trustNestedNotNull: Boolean = true): Expression = mode match {
    case CharVarcharReadMode.Check =>
      // Pad CHAR and enforce length limits for CHAR/VARCHAR (trim trailing blanks first).
      processStringForCharVarchar(
        expr,
        rawType,
        charFuncName = Some(CHAR_TYPE_READ_SIDE_CHECK),
        varcharFuncName = Some(VARCHAR_TYPE_READ_SIDE_CHECK),
        firstClassTypes = firstClassTypes,
        trustNestedNotNull = trustNestedNotNull)
    case CharVarcharReadMode.Padding =>
      processStringForCharVarchar(
        expr,
        rawType,
        charFuncName = Some(READ_SIDE_PADDING),
        varcharFuncName = None,
        firstClassTypes = firstClassTypes,
        trustNestedNotNull = trustNestedNotNull)
  }

  /**
   * Matches the read-side CHAR padding that [[addPaddingForScan]] wraps a column in (when
   * standard semantics are off) and extracts the padded expression and the CHAR length. A padding
   * over another one to a length that is not longer matches as one padding of its value.
   */
  private[sql] object ReadSidePadding {
    def unapply(e: Expression): Option[(Expression, Int)] = e match {
      case s @ StaticInvoke(_, _, READ_SIDE_PADDING, Seq(child, Literal(n: Int, _)), _, _, _, _,
          None) if s.staticObject == classOf[CharVarcharCodegenUtils] =>
        child match {
          // The padding of a set operation over the padding of a scan, to a length that is at
          // least as long, is the padding of the scan to that length.
          case ReadSidePadding(grandChild, m) if m <= n => Some((grandChild, n))
          case _ => Some((child, n))
        }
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
   * Return expressions to apply char type padding for the string comparison between the given
   * attributes. When comparing two char type columns/fields, we need to pad the shorter one to
   * the longer length.
   */
  def addPaddingInStringComparison(attrs: Seq[Attribute], alwaysPad: Boolean): Seq[Expression] =
    addPaddingInStringComparison(
      attrs, attrs.map(attr => getRawType(attr.dataType, attr.metadata)), alwaysPad)

  /**
   * Like the method above, for expressions with the given raw types, such as a scalar subquery or
   * a column of an IN subquery, whose raw type is the one of their column. With `truncate = false`,
   * it pads like read-side padding, which keeps longer values instead of truncating them.
   */
  def addPaddingInStringComparison(
      exprs: Seq[Expression],
      rawTypes: Seq[Option[DataType]],
      alwaysPad: Boolean,
      truncate: Boolean = true): Seq[Expression] = {
    if (rawTypes.exists(_.isEmpty)) {
      exprs
    } else if (exprs.exists(expr => !RowOrdering.isOrderable(expr.dataType))) {
      // Comparing a non-orderable type, such as a struct holding a MAP, is rejected later by
      // CheckAnalysis. Leave it alone so the error names the attribute the user wrote rather
      // than the rewritten struct.
      exprs
    } else {
      val typeWithTargetCharLength = rawTypes.map(_.get).reduce(typeWithWiderCharLength)
      exprs.zip(rawTypes.map(_.get)).map { case (expr, rawType) =>
        padCharToTargetLength(expr, rawType, typeWithTargetCharLength, alwaysPad, truncate)
          .getOrElse(expr)
      }
    }
  }

  /**
   * The raw type of the output of a UNION at one position, given the outputs of its children
   * there, if they are CHAR types, or structs and arrays of them, with different lengths at the
   * same places: the widest lengths, as the SQL standard gives the union of CHAR(n) and CHAR(m)
   * the length max(n, m). Keeps the names of the first attribute's fields. Returns None if the
   * raw types are the same, or not all CHAR types of the same shape. `parse` parses a raw type.
   *
   * TODO: this reads only the raw type of a column, so a set operation of structs built with
   * `named_struct`, whose CHAR types are in the metadata of their fields, keeps the lengths of its
   * first child.
   */
  private def widerCharRawType(
      attrs: Seq[Attribute],
      parse: String => DataType): Option[DataType] = {
    val rawTypeStrings = attrs.map(attr => getRawTypeString(attr.metadata))
    if (rawTypeStrings.exists(_.isEmpty) || rawTypeStrings.distinct.length == 1) {
      None
    } else {
      val rawTypes = rawTypeStrings.map(s => parse(s.get))
      // Raw types can differ only in how they print, such as with the default collation given
      // explicitly or with other names of struct fields. They have the same lengths already.
      if (rawTypes.map(normalizeCharType).distinct.length == 1) {
        None
      } else {
        rawTypes.map(Option(_)).reduce {
          (left, right) => for (l <- left; r <- right; wider <- widerCharType(l, r)) yield wider
        }
      }
    }
  }

  // The type with the collation of each CHAR type given explicitly, and without field names.
  private def normalizeCharType(dt: DataType): DataType = dt match {
    case c: CharType => CharType(c.length, Some(c.collationId))
    case StructType(fields) =>
      StructType(fields.map(f => StructField("", normalizeCharType(f.dataType))))
    case ArrayType(et, _) => ArrayType(normalizeCharType(et))
    case other => other
  }

  /**
   * Pads the CHAR columns and fields of the given attribute that are shorter than those at the
   * same places of the given raw type, see [[widerCharRawType]]. Like read-side padding, it does
   * not truncate longer values. Returns the padded value and its raw type, which keeps the names
   * of the attribute's fields, or None if the attribute is already as long, unless `alwaysPad`,
   * for values that the scan does not pad.
   */
  def padCharToWiderLength(
      attr: Attribute,
      rawType: DataType,
      alwaysPad: Boolean = false): Option[(Expression, DataType)] = {
    getRawType(attr.dataType, attr.metadata).flatMap { attrRawType =>
      widerCharType(attrRawType, rawType).filter(alwaysPad || _ != attrRawType).map { wider =>
        lazy val firstClassTypes = SQLConf.get.charVarcharFirstClassTypes
        // The padded value keeps the type of `attr`, nested nullability included, so that the
        // children of a set operation keep their types.
        val padded = processStringForCharVarchar(attr, wider,
          charFuncName = Some(READ_SIDE_PADDING), varcharFuncName = None,
          firstClassTypes = firstClassTypes, trustNestedNotNull = true)
        (padded, wider)
      }
    }
  }


  /**
   * The raw type of a value with the given data type and metadata. The raw type of a column is in
   * its metadata, and the raw types of fields of a struct built from columns, such as by
   * `named_struct`, are in the metadata of the fields. None if neither has a CHAR or VARCHAR type.
   */
  def getValueRawType(dataType: DataType, metadata: Metadata): Option[DataType] = {
    def nested(dt: DataType): Option[DataType] = dt match {
      case StructType(fields) =>
        val rawFields =
          fields.map(f => getRawType(f.dataType, f.metadata).orElse(nested(f.dataType)))
        if (rawFields.forall(_.isEmpty)) {
          None
        } else {
          Some(StructType(fields.zip(rawFields).map { case (f, raw) =>
            f.copy(dataType = raw.getOrElse(f.dataType), metadata = cleanMetadata(f.metadata))
          }))
        }
      case ArrayType(et, containsNull) => nested(et).map(ArrayType(_, containsNull))
      case _ => None
    }
    getRawType(dataType, metadata).orElse(nested(dataType))
  }

  /**
   * [[widerCharRawType]] for each position of the outputs of the children of a set operation.
   * Returns None for every position if the outputs have different lengths.
   */
  def widerCharRawTypes(childOutputs: Seq[Seq[Attribute]]): Seq[Option[DataType]] = {
    val outputs = childOutputs.map(_.toIndexedSeq).toIndexedSeq
    val width = outputs.head.length
    // A position needs a raw type in every child, so none does if the first child has none.
    if (outputs.exists(_.length != width) ||
        !outputs.head.exists(attr => getRawTypeString(attr.metadata).isDefined)) {
      Seq.fill(width)(None)
    } else {
      val parsed = mutable.HashMap.empty[String, DataType]
      def parse(rawType: String): DataType =
        parsed.getOrElseUpdate(rawType, CatalystSqlParser.parseDataType(rawType))
      (0 until width).map(i => widerCharRawType(outputs.map(_(i)), parse))
    }
  }

  /**
   * Narrows the CHAR columns and fields of the given expression, whose raw type is `fromType`, that
   * are longer than those at the same places of `toType`, by removing the trailing spaces past the
   * length of `toType`. Values with other characters past that length are kept, as read-side
   * padding keeps them. A view stores the CHAR type of its columns, which can be shorter than the
   * CHAR type of the same column of its query, such as for a view of a UNION created before the
   * union had the widest length of its children. With `padShorter`, it also pads the CHAR columns
   * and fields that are shorter than those of `toType` to them, as for the values of the recursive
   * term of a recursive CTE, which have the lengths of its anchor. Returns None if no column or
   * field has another length.
   */
  def narrowCharToLength(
      expr: Expression,
      fromType: DataType,
      toType: DataType,
      padShorter: Boolean = false): Option[Expression] = {
    narrowerCharType(fromType, toType, padShorter).map { narrower =>
      lazy val firstClassTypes = SQLConf.get.charVarcharFirstClassTypes
      // The narrowed value keeps the type of `expr`, nested nullability included.
      processStringForCharVarchar(expr, narrower,
        charFuncName = Some(CHAR_TYPE_NARROWING), varcharFuncName = None,
        firstClassTypes = firstClassTypes, trustNestedNotNull = true)
    }.filterNot(_.fastEquals(expr))
  }

  // The CHAR types of toType where fromType is longer, or with `padShorter` has another length,
  // and STRING elsewhere, with the field names of toType. None if they are not both CHAR types, or
  // structs and arrays of them, of one shape. Fields of other types must be the same.
  private def narrowerCharType(
      fromType: DataType,
      toType: DataType,
      padShorter: Boolean): Option[DataType] = {
    (fromType, toType) match {
      case (c1: CharType, c2: CharType) if c1.collationId == c2.collationId =>
        Some(if (c1.length > c2.length || padShorter && c1.length < c2.length) {
          c2
        } else {
          c2.toStringType
        })
      case (StructType(fields1), StructType(fields2)) if fields1.length == fields2.length =>
        val narrowerFields = fields1.zip(fields2).map { case (from, to) =>
          narrowerCharType(from.dataType, to.dataType, padShorter).map(dt => to.copy(dataType = dt))
        }
        if (narrowerFields.forall(_.isDefined)) {
          Some(StructType(narrowerFields.map(_.get)))
        } else {
          None
        }
      // The value narrowed is of fromType, so its elements are as nullable as there.
      case (ArrayType(et1, containsNull), ArrayType(et2, _)) =>
        narrowerCharType(et1, et2, padShorter).map(ArrayType(_, containsNull))
      // other fields of a struct, such as an INT next to a CHAR
      case _ if fromType == toType && !hasChar(toType) => Some(toType)
      case _ => None
    }
  }

  /**
   * The raw type of a value of the given raw type cast to `dataType`: the CHAR and VARCHAR types
   * of the raw type where the cast keeps a string of the same collation, and the types of
   * `dataType` elsewhere, with its field names. None if the types don't have the same shape.
   */
  def rawTypeOfCast(rawType: DataType, dataType: DataType): Option[DataType] = {
    (rawType, dataType) match {
      // A CHAR or VARCHAR type of its own, under first-class CHAR and VARCHAR types, is the type.
      case (_, t: CharType) => Some(t)
      case (_, t: VarcharType) => Some(t)
      case (c: CharType, s: StringType) if c.collationId == s.collationId => Some(c)
      case (v: VarcharType, s: StringType) if v.collationId == s.collationId => Some(v)
      case (StructType(rawFields), StructType(fields)) if rawFields.length == fields.length =>
        val castFields = rawFields.zip(fields).map { case (rawField, field) =>
          rawTypeOfCast(rawField.dataType, field.dataType).map(dt => field.copy(dataType = dt))
        }
        if (castFields.forall(_.isDefined)) Some(StructType(castFields.map(_.get))) else None
      case (ArrayType(rawElementType, _), ArrayType(elementType, containsNull)) =>
        rawTypeOfCast(rawElementType, elementType).map(ArrayType(_, containsNull))
      case (MapType(rawKeyType, rawValueType, _), MapType(keyType, valueType, valueContainsNull)) =>
        for {
          k <- rawTypeOfCast(rawKeyType, keyType)
          v <- rawTypeOfCast(rawValueType, valueType)
        } yield MapType(k, v, valueContainsNull)
      case (_: StructType | _: ArrayType | _: MapType, _) => None
      case (_, other) => Some(other)
    }
  }

  /**
   * The metadata of the alias of a value with the given metadata cast to `dataType`, such as a
   * widening cast of a child of a set operation, which an alias of a cast would otherwise lose: the
   * raw type of the cast value, see [[rawTypeOfCast]]. None if the cast keeps no CHAR or VARCHAR
   * type.
   */
  def metadataOfCast(metadata: Metadata, dataType: DataType): Option[Metadata] = {
    getRawType(metadata).flatMap(rawTypeOfCast(_, dataType)).filter(hasCharVarchar)
      .map(withRawType(Metadata.empty, _))
  }

  /**
   * For each position of the outputs of the children of a set operation cast to the given types
   * (None for no cast), whether a cast keeps the CHAR and VARCHAR types of the value, see
   * [[metadataOfCast]]. Only where each child has a raw type, and the raw types after the casts are
   * the same or can be widened to one, so that the set operation pads the children to the same
   * lengths; and only if `enabled`, as the set operation pads them, see SetOperationCharPadding.
   * Elsewhere, the output would keep the raw type of the first child for values that don't have it.
   */
  def keepsCharTypesInCast(
      childOutputs: Seq[Seq[Attribute]],
      targetTypes: Seq[Option[DataType]],
      enabled: Boolean): Seq[Boolean] = {
    if (!enabled) {
      targetTypes.map(_ => false)
    } else {
      val outputs = childOutputs.map(_.toIndexedSeq).toIndexedSeq
      targetTypes.zipWithIndex.map {
        // No cast at this position.
        case (None, _) => false
        case (Some(targetType), i) =>
          val attrs = outputs.map(_(i))
          attrs.forall(attr => getRawTypeString(attr.metadata).isDefined) && {
            val castTypes = attrs.map { attr =>
              getRawType(attr.dataType, attr.metadata).flatMap(rawTypeOfCast(_, targetType))
            }
            castTypes.forall(_.isDefined) &&
              castTypes.flatten.exists(hasCharVarchar) &&
              // The same raw types need no padding; others need padding to the same lengths.
              (castTypes.flatten.map(normalizeCharType).distinct.length == 1 ||
                castTypes.flatten.map(Option(_)).reduce { (left, right) =>
                  for (l <- left; r <- right; wider <- widerCharType(l, r)) yield wider
                }.isDefined)
          }
      }
    }
  }

  /** The metadata with the given raw type, for a value padded to the CHAR lengths of that type. */
  def withRawType(metadata: Metadata, rawType: DataType): Metadata = {
    new MetadataBuilder()
      .withMetadata(metadata)
      .putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType.catalogString)
      .build()
  }

  private def hasChar(dt: DataType): Boolean = dt.existsRecursively(_.isInstanceOf[CharType])

  // Like typeWithWiderCharLength, but keeps the field names of type1, and None for types that are
  // not both CHAR types, or structs and arrays of them, with the same shape. Fields of other types
  // must be the same.
  private[sql] def widerCharType(type1: DataType, type2: DataType): Option[DataType] = {
    (type1, type2) match {
      // collation is None for the default collation, and collationId compares the effective one
      case (c1: CharType, c2: CharType) if c1.collationId == c2.collationId =>
        Some(CharType(math.max(c1.length, c2.length), c1.collation))
      case (StructType(fields1), StructType(fields2)) if fields1.length == fields2.length =>
        val widerFields = fields1.zip(fields2).map { case (left, right) =>
          widerCharType(left.dataType, right.dataType).map(dt => left.copy(dataType = dt))
        }
        if (widerFields.forall(_.isDefined)) Some(StructType(widerFields.map(_.get))) else None
      case (ArrayType(et1, containsNull1), ArrayType(et2, containsNull2)) =>
        widerCharType(et1, et2).map(ArrayType(_, containsNull1 || containsNull2))
      // other fields of a struct, such as an INT next to a CHAR
      case _ if type1 == type2 && !hasChar(type1) => Some(type1)
      case _ => None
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
      alwaysPad: Boolean,
      truncate: Boolean = true): Option[Expression] = {
    (rawType, typeWithTargetCharLength) match {
      case (c: CharType, t: CharType) if alwaysPad || t.length > c.length =>
        Some(if (truncate) {
          createStringRPad(expr, Literal(t.length))
        } else {
          createReadSidePadding(expr, CharType(t.length, c.collation))
        })

      case (StructType(fields), StructType(targets)) =>
        assert(fields.length == targets.length)
        var i = 0
        var needPadding = false
        val createStructExprs = mutable.ArrayBuffer.empty[Expression]
        while (i < fields.length) {
          val field = fields(i)
          val fieldExpr = GetStructField(expr, i, Some(field.name))
          val padded = padCharToTargetLength(
            fieldExpr, field.dataType, targets(i).dataType, alwaysPad, truncate)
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
        padCharToTargetLength(param, et, target, alwaysPad, truncate).map { padded =>
          val func = LambdaFunction(padded, Seq(param))
          ArrayTransform(expr, func)
        }

      // We don't handle MapType here as it's not comparable.

      case _ => None
    }
  }
}
