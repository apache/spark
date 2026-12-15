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

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.{ArrayTransform, Attribute, AttributeReference, Cast, CommonExpressionDef, CommonExpressionRef, CreateNamedStruct, Expression, GetStructField, If, IsNull, KnownNotNull, LambdaFunction, Literal, MapFromArrays, MapKeys, MapValues, MetadataAttribute, NamedLambdaVariable, With}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNotNull
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, DeleteAction, InsertAction, MergeAction, UpdateAction}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig.AnsiStoreAssignmentCastCheck
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

/** Assignment validation and value conversion for UPDATE and MERGE actions. */
private[sql] object RowLevelAssignmentResolution {

  def metadataColumnAssignmentErrors(assignments: Seq[Assignment]): Seq[String] = {
    assignments.map(_.key).filter(_.resolved).flatMap(_.references)
      .filter(attr => MetadataAttribute.isValid(attr.metadata))
      .map(_.name)
      .distinct
      .map(name => s"Cannot assign to metadata column '$name'")
  }

  /**
   * Adds null, store-assignment and CHAR/VARCHAR checks to one resolved assignment, and matches
   * the fields of a struct value to the fields of the target by name, see
   * [[reorderStructFieldsByName]].
   */
  def resolveAssignment(assignment: Assignment): Assignment = {
    val value = if (assignment.key.dataType == assignment.value.dataType ||
        SQLConf.get.getConf(SQLConf.LEGACY_ROW_LEVEL_COMMAND_STRUCT_ASSIGNMENT_BY_POSITION)) {
      assignment.value
    } else {
      reorderStructFieldsByName(assignment.value, assignment.key.dataType)
        .getOrElse(assignment.value)
    }
    val nullHandled = if (!assignment.key.nullable && value.nullable) {
      AssertNotNull(value)
    } else {
      value
    }
    val casted = if (assignment.key.dataType != nullHandled.dataType) {
      val cast = Cast(nullHandled, assignment.key.dataType, ansiEnabled = true)
      cast.setTagValue(Cast.BY_TABLE_INSERTION, ())
      cast
    } else {
      nullHandled
    }
    val rawKeyType = assignment.key.transform {
      case a: AttributeReference =>
        CharVarcharUtils.getRawType(a.metadata).map(a.withDataType).getOrElse(a)
    }.dataType
    val finalValue = if (CharVarcharUtils.hasCharVarchar(rawKeyType)) {
      CharVarcharUtils.stringLengthCheck(casted, rawKeyType)
    } else {
      casted
    }
    val cleanedKey = assignment.key.transform {
      case a: AttributeReference => CharVarcharUtils.cleanAttrMetadata(a)
    }
    Assignment(cleanedKey, finalValue)
  }

  /**
   * Reorders the fields of a struct value, and of the structs nested in it, to the field order of
   * the target type, so that the cast to the target type matches the fields by name, as UPDATE
   * and MERGE do for a table that supports row-level operations. A struct is reordered only if
   * its field names are the field names of the target struct in another order. Any other struct,
   * such as `struct(1, 2)` with the generated field names `col1` and `col2`, keeps its field
   * order and is matched by position, but the structs nested in its fields are still matched
   * recursively, so a nested struct with the field names of its target in another order is
   * reordered. Returns None if no struct needs to be reordered.
   */
  private def reorderStructFieldsByName(
      value: Expression,
      targetType: DataType): Option[Expression] = (value.dataType, targetType) match {
    case (valueType: StructType, structType: StructType)
        if valueType.length == structType.length =>
      val ordinals = fieldOrdinalsByName(valueType, structType).getOrElse(valueType.indices)
      value match {
        case struct: CreateNamedStruct =>
          // The children of a struct constructor are its field values, so the new struct takes
          // them as they are instead of reading them back out of the constructor.
          rebuildStruct(valueType, structType, ordinals, struct.valExprs.toIndexedSeq)
        case _ if readsCheaply(value) =>
          rebuildStruct(valueType, structType, ordinals, readFields(value, valueType))
            .map(nullIfNull(value, _))
        case _ =>
          // Any other value is computed, so it is evaluated once and its fields are read from
          // the result, rather than evaluating it again for the null check and each field.
          val commonDef = CommonExpressionDef(value)
          val ref = new CommonExpressionRef(commonDef)
          rebuildStruct(valueType, structType, ordinals, readFields(ref, valueType))
            .map(struct => With(nullIfNull(ref, struct), Seq(commonDef)))
      }

    case (ArrayType(elementType, containsNull), ArrayType(targetElementType, _)) =>
      val element = NamedLambdaVariable("element", elementType, containsNull)
      reorderStructFieldsByName(element, targetElementType).map { reordered =>
        ArrayTransform(value, LambdaFunction(reordered, Seq(element)))
      }

    case (MapType(keyType, mapValueType, valueContainsNull),
        MapType(targetKeyType, targetValueType, _)) =>
      val key = NamedLambdaVariable("key", keyType, nullable = false)
      val mapValue = NamedLambdaVariable("value", mapValueType, valueContainsNull)
      val reorderedKey = reorderStructFieldsByName(key, targetKeyType)
      val reorderedValue = reorderStructFieldsByName(mapValue, targetValueType)
      if (reorderedKey.isEmpty && reorderedValue.isEmpty) {
        None
      } else {
        def transform(
            array: Expression,
            variable: NamedLambdaVariable,
            reordered: Option[Expression]): Expression = {
          reordered.map(f => ArrayTransform(array, LambdaFunction(f, Seq(variable))))
            .getOrElse(array)
        }
        def rebuildMap(map: Expression): Expression = MapFromArrays(
          transform(MapKeys(map), key, reorderedKey),
          transform(MapValues(map), mapValue, reorderedValue))
        if (readsCheaply(value)) {
          Some(rebuildMap(value))
        } else {
          // A computed map is evaluated once and its keys and values are read from the result,
          // rather than evaluating it again for the keys and for the values.
          val commonDef = CommonExpressionDef(value)
          Some(With(rebuildMap(new CommonExpressionRef(commonDef)), Seq(commonDef)))
        }
      }

    case _ =>
      None
  }

  /**
   * Builds the struct with the value fields at the given ordinals, in that order, where each
   * field of the value is `fields(i)` and the nested structs in it are matched recursively.
   * Returns None if the ordinals keep the field order and no nested struct needs to be reordered.
   */
  private def rebuildStruct(
      valueType: StructType,
      targetType: StructType,
      ordinals: Seq[Int],
      fields: IndexedSeq[Expression]): Option[CreateNamedStruct] = {
    val orderedFields = ordinals.map(fields)
    val reorderedFields = orderedFields.zip(targetType.fields).map { case (field, targetField) =>
      reorderStructFieldsByName(field, targetField.dataType)
    }
    if (ordinals == valueType.indices && reorderedFields.forall(_.isEmpty)) {
      None
    } else {
      Some(CreateNamedStruct(ordinals.zip(orderedFields.zip(reorderedFields)).flatMap {
        case (i, (field, reordered)) =>
          Seq(Literal(valueType(i).name), reordered.getOrElse(field))
      }))
    }
  }

  // Reads each field of a struct value. The fields of a nullable value are read from a non-null
  // view of it, as they are only read if the value is not NULL, see `nullIfNull`, so that each
  // field keeps the nullability that the value type declares for it.
  private def readFields(value: Expression, valueType: StructType): IndexedSeq[Expression] = {
    val input = if (value.nullable) KnownNotNull(value) else value
    valueType.indices.map(i => GetStructField(input, i, Some(valueType(i).name)))
  }

  // The struct, or NULL if the value it is built from is NULL.
  private def nullIfNull(value: Expression, struct: CreateNamedStruct): Expression = {
    if (value.nullable) {
      If(IsNull(value), Literal(null, struct.dataType), struct)
    } else {
      struct
    }
  }

  // Whether the value is a column, a lambda variable, a common expression reference or a field of
  // one of these, so that reading it again for each field costs no more evaluation.
  private def readsCheaply(value: Expression): Boolean = value match {
    case _: Attribute | _: NamedLambdaVariable | _: CommonExpressionRef => true
    case GetStructField(child, _, _) => readsCheaply(child)
    case KnownNotNull(child) => readsCheaply(child)
    case _ => false
  }

  // The ordinal of the value field with the name of each target field, if the field names of the
  // value are the field names of the target in some order.
  private def fieldOrdinalsByName(
      valueType: StructType,
      targetType: StructType): Option[Seq[Int]] = {
    if (valueType.length != targetType.length) {
      None
    } else {
      val ordinalsByName = valueType.indices.groupBy(i => nameKey(valueType(i).name))
      val matches = targetType.fields.toSeq.map { targetField =>
        ordinalsByName.getOrElse(nameKey(targetField.name), Seq.empty)
      }
      val ordinals = matches.flatten
      if (matches.forall(_.length == 1) && ordinals.distinct.length == ordinals.length) {
        Some(ordinals)
      } else {
        None
      }
    }
  }

  // A key under which two field names are equal if and only if the resolver of the session
  // matches them. Without case sensitivity, the resolver is `String.equalsIgnoreCase`, which
  // matches two characters if the lower cases of their upper cases are equal, so the key maps
  // each code point to the lower case of its upper case.
  private def nameKey(name: String): String = {
    if (SQLConf.get.caseSensitiveAnalysis) {
      name
    } else {
      val key = new java.lang.StringBuilder(name.length)
      name.codePoints().forEach { c =>
        key.appendCodePoint(Character.toLowerCase(Character.toUpperCase(c)))
      }
      key.toString
    }
  }

  def alignActions(
      attrs: Seq[Attribute],
      actions: Seq[MergeAction],
      coerceNestedTypes: Boolean,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck): Seq[MergeAction] = {
    actions.map {
      case u @ UpdateAction(_, assignments, fromStar) =>
        u.copy(assignments = AssignmentUtils.alignUpdateAssignments(attrs, assignments,
          fromStar, coerceNestedTypes, ansiStoreAssignmentCastCheck))
      case d: DeleteAction =>
        d
      case i @ InsertAction(_, assignments) =>
        i.copy(assignments = AssignmentUtils.alignInsertAssignments(attrs, assignments,
          coerceNestedTypes, ansiStoreAssignmentCastCheck))
      case other =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3052",
          messageParameters = Map("other" -> other.toString))
    }
  }
}
