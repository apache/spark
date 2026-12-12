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
  private[sql] val CHAR_VARCHAR_TYPE_STRING_METADATA_KEY =
    StructType.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY

  /** Driver-only read policy attached to the existing raw type, never to the stored schema. */
  private[sql] object StreamingCharPadding extends Enumeration {
    val Raw, Padded, Mixed, NoCommonDeclaration = Value

    def get(metadata: Metadata): Option[Value] =
      metadata.getRuntimeValue[Value](CHAR_VARCHAR_TYPE_STRING_METADATA_KEY)

    def mark(metadata: Metadata, policy: Value): Metadata =
      new MetadataBuilder().withMetadata(metadata)
        .putRuntimeValue(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, policy).build()

    private def unmark(metadata: Metadata): Metadata = {
      if (get(metadata).isEmpty) return metadata
      // Replacing the type string clears just its runtime companion.
      val key = CHAR_VARCHAR_TYPE_STRING_METADATA_KEY
      new MetadataBuilder().withMetadata(metadata).putString(key, metadata.getString(key)).build()
    }

    // Once embedded in a struct the same field can carry values from different reads, even
    // for expressions that simply forward an input type. Do not truncate either representation.
    def embedded(md: Metadata): Metadata = get(md) match {
      case Some(Raw | Padded) => mark(md, Mixed)
      case _ => md
    }

    def merge(left: Metadata, right: Metadata): Metadata =
      mergePolicies(left, left, right, nested = false)

    private def mergePolicies(
        out: Metadata,
        left: Metadata,
        right: Metadata,
        nested: Boolean): Metadata = {
      if ((out eq left) && (left eq right)) return out
      val key = CHAR_VARCHAR_TYPE_STRING_METADATA_KEY
      if (!out.contains(key) && !left.contains(key)) return out
      val current = get(out)
      if (current.contains(NoCommonDeclaration)) return out
      val l = get(left)
      val r = get(right)
      if (!left.contains(key) || !right.contains(key) ||
          left.getString(key) != right.getString(key) ||
          l.contains(NoCommonDeclaration) || r.contains(NoCommonDeclaration)) {
        // UNION can retain the first declaration even when the alternatives disagree. Keep
        // that public metadata and its legacy semantics, but do not let a later merge mistake
        // this partial result for a homogeneous CHAR. No declaration already implies that.
        if (out.contains(key)) mark(out, NoCommonDeclaration) else out
      } else if (l.isEmpty && r.isEmpty) {
        out
      } else {
        val value = if (nested || l != r) Mixed else l.get
        if (current.contains(value)) out
        else new MetadataBuilder().withMetadata(out).putString(key, left.getString(key))
          .putRuntimeValue(key, value).build()
      }
    }

    // A schema describes values, not the read that produced them.
    def publicSchema(s: StructType): StructType = {
      if (!s.hasRuntimeMetadata) s else {
        mapFields(s, s, s)((m, _, _) => unmark(m)).asInstanceOf[StructType]
      }
    }

    // A Dataset Column can retain a union child's ExprId but not its current read policy.
    // Keep the reference's name, qualifier, nullability and all unrelated metadata.
    def bind(ref: AttributeReference, input: Attribute): AttributeReference = {
      if (ref eq input) return ref
      def fromInput(md: Metadata, actual: Metadata): Metadata = {
        if (md eq actual) return md
        val key = CHAR_VARCHAR_TYPE_STRING_METADATA_KEY
        val policy = get(actual)
        if (get(md) == policy && (policy.isEmpty || md.getString(key) == actual.getString(key))) {
          return md
        }
        if (!actual.contains(key)) return md.withKeyRemoved(key)
        val builder = new MetadataBuilder().withMetadata(md).putString(key, actual.getString(key))
        policy.foreach(builder.putRuntimeValue(key, _))
        builder.build()
      }
      val md = fromInput(ref.metadata, input.metadata)
      val old = ref.dataType
      val actual = input.dataType
      val dt = if ((old ne actual) &&
          (StructType.hasRuntimeMetadata(old) || StructType.hasRuntimeMetadata(actual))) {
        mapFields(old, actual, actual)((m, a, _) => fromInput(m, a))
      } else old
      if ((md eq ref.metadata) && (dt eq old)) ref
      else ref.copy(dataType = dt, metadata = md)(ref.exprId, ref.qualifier)
    }

    // Preserve the operator's chosen type, nullability and metadata. A like-declared CHAR
    // slot that can contain a streaming value also needs the embedded policy when the
    // chosen type came from an unmarked batch operand, or coercion dropped field metadata.
    def forAlternatives(result: DataType, left: DataType, right: DataType): DataType = {
      if (((left eq right) && (left eq result)) || (!StructType.hasCharVarcharMetadata(left) &&
          !StructType.hasCharVarcharMetadata(right))) {
        return result
      }
      mapFields(result, left, right)((md, l, r) => mergePolicies(md, l, r, nested = true))
    }

    private def mapFields(out: DataType, left: DataType, right: DataType)(
        f: (Metadata, Metadata, Metadata) => Metadata): DataType = (out, left, right) match {
      case (a: ArrayType, l: ArrayType, r: ArrayType) =>
        val t = mapFields(a.elementType, l.elementType, r.elementType)(f)
        if (t eq a.elementType) a else a.copy(elementType = t)
      case (m: MapType, l: MapType, r: MapType) =>
        val k = mapFields(m.keyType, l.keyType, r.keyType)(f)
        val v = mapFields(m.valueType, l.valueType, r.valueType)(f)
        if ((k eq m.keyType) && (v eq m.valueType)) m else m.copy(keyType = k, valueType = v)
      case (s: StructType, l: StructType, r: StructType)
          if s.length == l.length && s.length == r.length =>
        var fields = s.fields
        s.fields.indices.foreach { i =>
          val field = s(i)
          val dt = mapFields(field.dataType, l(i).dataType, r(i).dataType)(f)
          val md = f(field.metadata, l(i).metadata, r(i).metadata)
          if ((dt ne field.dataType) || (md ne field.metadata)) {
            if (fields eq s.fields) fields = fields.clone()
            fields(i) = field.copy(dataType = dt, metadata = md)
          }
        }
        if (fields eq s.fields) s else StructType(fields)
      case _ => out
    }
  }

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
   * V2 scan predicate operand under standard semantics. On valid values it is equivalent
   * to trimming trailing ASCII spaces and padding to n characters, preserving NULL.
   * Unlike the identity-eligible padding above, it may admit an invalid row, so Spark
   * still checks the length of values that pass the pushed predicate.
   */
  private[sql] val V2_CHAR_READ_SIDE_CHECK = "CHAR_READ_SIDE_CHECK"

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

  /** The top-level column and declared CHAR type of a read check, not a cast or padding. */
  private[sql] object CheckedCharColumn {
    def unapply(e: Expression): Option[(AttributeReference, CharType)] = e match {
      case s @ StaticInvoke(_, result: StringType, CHAR_TYPE_READ_SIDE_CHECK,
          Seq(a: AttributeReference, Literal(n: Int, IntegerType)), _, true, false, true, None)
          if s.staticObject == classOf[CharVarcharCodegenUtils] && n >= 0 =>
        // The raw attribute below a restored projection normally has its bound metadata cleaned.
        // The check itself retains the width. Reject a conflicting type, collation or declaration.
        def matches(dt: DataType): Boolean = dt match {
          case t: StringType => t.collationId == result.collationId &&
            (t.constraint == NoConstraint || t.constraint == FixedLength(n))
          case _ => false
        }
        val declarationMatches = getRawType(a.metadata).forall {
          case c: CharType => matches(c)
          case _ => false
        }
        Option.when(matches(a.dataType) && matches(result) && declarationMatches) {
          a -> CharType(n, result.collationId)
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
        padCharToTargetLength(attr, rawType, typeWithTargetCharLength, alwaysPad, attr.metadata)
          .getOrElse(attr)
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
      alwaysPad: Boolean,
      metadata: Metadata): Option[Expression] = {
    (rawType, typeWithTargetCharLength) match {
      case (c: CharType, t: CharType) =>
        padComparedChar(expr, c.length, t.length, alwaysPad, metadata)

      case (StructType(fields), StructType(targets)) =>
        assert(fields.length == targets.length)
        var i = 0
        var needPadding = false
        val createStructExprs = mutable.ArrayBuffer.empty[Expression]
        while (i < fields.length) {
          val field = fields(i)
          val fieldExpr = GetStructField(expr, i, Some(field.name))
          val padded = padCharToTargetLength(
            fieldExpr, field.dataType, targets(i).dataType, alwaysPad, metadata)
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
        padCharToTargetLength(param, et, target, alwaysPad, metadata).map { padded =>
          val func = LambdaFunction(padded, Seq(param))
          ArrayTransform(expr, func)
        }

      // We don't handle MapType here as it's not comparable.

      case _ => None
    }
  }

  private[sql] def padComparedChar(
      expr: Expression,
      length: Int,
      target: Int,
      padCharCol: Boolean,
      metadata: Metadata): Option[Expression] = {
    val policy = StreamingCharPadding.get(metadata)
    val pad = policy match {
      case Some(StreamingCharPadding.Padded) => false
      case Some(StreamingCharPadding.Raw | StreamingCharPadding.Mixed) =>
        !SQLConf.get.getConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_PREDICATE)
      case _ => padCharCol
    }
    if (length >= target && !pad) {
      None
    } else if (policy.contains(StreamingCharPadding.Mixed)) {
      // Some rows need padding, but rpad would truncate an already padded overlength row.
      Some(StaticInvoke(classOf[CharVarcharCodegenUtils], expr.dataType, READ_SIDE_PADDING,
        Seq(expr, Literal(target)), returnNullable = false))
    } else {
      Some(createStringRPad(expr, Literal(target)))
    }
  }
}
