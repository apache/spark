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

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.types._

/**
 * The padding state of the CHAR values in a column, and how it combines across operators.
 *
 * A stream reads CHAR values either as stored (`Raw`) or padded to the declared length
 * (`Padded`), as captured when its source was resolved. The state is a driver-only runtime value
 * attached to the declared CHAR/VARCHAR type string of a column or nested field. It never
 * appears in a stored or public schema, and it does not take part in metadata equality or
 * serialization, so it is lost whenever the metadata is rebuilt; operators that combine columns
 * merge it explicitly.
 *
 * Merge rules:
 *  - Like declarations with the same state keep it. Like declarations with different states,
 *    including one without a state, become `Mixed`: the values may or may not be padded, so
 *    neither representation may be truncated or assumed.
 *  - When either side has a state, a nested field merged by `forAlternatives` becomes `Mixed`,
 *    since one struct, array or map slot can hold values from different reads. `embedded` does
 *    the same to a `Raw` or `Padded` field.
 *  - Different declarations become `NoCommonDeclaration`, and stay so through later merges, so
 *    that a partially merged result is never mistaken for a homogeneous CHAR.
 *  - Like declarations without a state merge to a column without one. For columns without a
 *    state, `NoCommonDeclaration` behaves like no state, so batch results are unaffected.
 */
private[sql] object CharPaddingMetadata extends Enumeration {
  import CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY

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
    if (!hasRuntimeMetadata(s)) s else {
      mapFields(s, s, s)((m, _, _) => unmark(m)).asInstanceOf[StructType]
    }
  }

  // A Dataset Column can retain a union child's ExprId but not its current read policy.
  // Refresh only that policy: the reference keeps its declared type, as it does without the
  // policy, even when the union declares a wider VARCHAR.
  def bind(ref: AttributeReference, input: Attribute): AttributeReference = {
    if (ref eq input) return ref
    def fromInput(md: Metadata, actual: Metadata): Metadata = {
      if (md eq actual) return md
      val key = CHAR_VARCHAR_TYPE_STRING_METADATA_KEY
      if (!md.contains(key)) return md
      val policy = get(actual).map { p =>
        if (md.getString(key) == actual.getString(key)) p else NoCommonDeclaration
      }
      if (get(md) == policy) md
      else policy.fold(unmark(md))(mark(md, _))
    }
    val md = fromInput(ref.metadata, input.metadata)
    val old = ref.dataType
    val actual = input.dataType
    val dt = if ((old ne actual) &&
        (hasRuntimeMetadata(old) || hasRuntimeMetadata(actual))) {
      mapFields(old, actual, actual)((m, a, _) => fromInput(m, a))
    } else old
    if ((md eq ref.metadata) && (dt eq old)) ref
    else ref.copy(dataType = dt, metadata = md)(ref.exprId, ref.qualifier)
  }

  // Preserve the operator's chosen type, nullability and metadata. A like-declared CHAR
  // slot that can contain a streaming value also needs the embedded policy when the
  // chosen type came from an unmarked batch operand, or coercion dropped field metadata.
  def forAlternatives(result: DataType, left: DataType, right: DataType): DataType = {
    if (((left eq right) && (left eq result)) || (!hasCharVarcharMetadata(left) &&
        !hasCharVarcharMetadata(right))) {
      return result
    }
    mapFields(result, left, right)((md, l, r) => mergePolicies(md, l, r, nested = true))
  }

  // Checks declarations, not policies: two differently declared fields must be merged even
  // when neither carries a policy yet.
  private def hasCharVarcharMetadata(dt: DataType): Boolean =
    existsField(dt)(_.metadata.contains(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY))

  private def hasRuntimeMetadata(dt: DataType): Boolean =
    existsField(dt)(_.metadata.hasRuntimeValues)

  /** Whether a column with `metadata` and `dataType`, or one of its nested fields, has a policy. */
  private[sql] def hasPolicy(metadata: Metadata, dataType: DataType): Boolean =
    get(metadata).isDefined || existsField(dataType)(f => get(f.metadata).isDefined)

  private def existsField(dt: DataType)(p: StructField => Boolean): Boolean =
    dt.existsRecursively {
      case s: StructType => s.fields.exists(p)
      case _ => false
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
