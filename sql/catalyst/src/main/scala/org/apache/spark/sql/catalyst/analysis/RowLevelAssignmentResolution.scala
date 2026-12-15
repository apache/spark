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
import org.apache.spark.sql.catalyst.expressions.{ArrayTransform, Attribute, AttributeReference, Cast, CreateNamedStruct, Expression, GetStructField, If, IsNull, LambdaFunction, Literal, MapFromArrays, MapKeys, MapValues, MetadataAttribute, NamedLambdaVariable}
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
   * order and is matched by position. Returns None if no struct needs to be reordered.
   */
  private def reorderStructFieldsByName(
      value: Expression,
      targetType: DataType): Option[Expression] = (value.dataType, targetType) match {
    case (valueType: StructType, structType: StructType) =>
      fieldOrdinalsByName(valueType, structType).flatMap { ordinals =>
        val fields = ordinals.map(i => GetStructField(value, i, Some(valueType(i).name)))
        val reorderedFields = fields.zip(structType.fields).map { case (field, targetField) =>
          reorderStructFieldsByName(field, targetField.dataType)
        }
        if (ordinals == valueType.indices && reorderedFields.forall(_.isEmpty)) {
          None
        } else {
          val struct = CreateNamedStruct(ordinals.zip(fields.zip(reorderedFields)).flatMap {
            case (i, (field, reordered)) =>
              Seq(Literal(valueType(i).name), reordered.getOrElse(field))
          })
          if (value.nullable) {
            Some(If(IsNull(value), Literal(null, struct.dataType), struct))
          } else {
            Some(struct)
          }
        }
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
        Some(MapFromArrays(
          transform(MapKeys(value), key, reorderedKey),
          transform(MapValues(value), mapValue, reorderedValue)))
      }

    case _ =>
      None
  }

  // The ordinal of the value field with the name of each target field, if the field names of the
  // value are the field names of the target in some order.
  private def fieldOrdinalsByName(
      valueType: StructType,
      targetType: StructType): Option[Seq[Int]] = {
    val resolver = SQLConf.get.resolver
    val matches = targetType.fields.toSeq.map { targetField =>
      valueType.indices.filter(i => resolver(valueType(i).name, targetField.name))
    }
    val ordinals = matches.flatten
    if (valueType.length == targetType.length && matches.forall(_.length == 1) &&
        ordinals.distinct.length == ordinals.length) {
      Some(ordinals)
    } else {
      None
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
