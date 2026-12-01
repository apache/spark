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

package org.apache.spark.sql.pipelines.util

import java.util.Locale

import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, MetadataBuilder, StructType}

object SchemaMergingUtils {

  /**
   * Additively merges `dataSchema` into `tableSchema`, returning a schema that is the union of the
   * two (recursing into nested structs/arrays). On a field present in both, `tableSchema`'s name
   * and position win; `dataSchema` only contributes fields absent from `tableSchema`.
   *
   * @param caseSensitive whether two field names that differ only in case are considered distinct.
   *                      When `false` (mirroring a case-insensitive session), `dataSchema`'s field
   *                      is folded onto the matching `tableSchema` field rather than added as a
   *                      separate, case-differing column. Deliberately has no default: every caller
   *                      merges schemas that some pipeline will later resolve names against, so the
   *                      choice belongs to the caller and should be visible at the call site rather
   *                      than silently inherited. Callers should pass the effective
   *                      `spark.sql.caseSensitive` of the flows involved (see
   *                      [[SchemaInferenceUtils.effectiveCaseSensitivity]]).
   */
  def mergeSchemas(
      tableSchema: StructType,
      dataSchema: StructType,
      caseSensitive: Boolean): StructType = {
    // TODO (SPARK-59268): don't drop changes to comments and field metadata `desiredSchema`, or
    // loudly reject changes to such fields.
    StructType.merge(tableSchema, dataSchema, caseSensitive).asInstanceOf[StructType]
  }

  /**
   * Like [[mergeSchemas]], but a field present in both schemas (at any nesting level) takes its
   * current default value from `dataSchema`, so a default changed or dropped there is not lost.
   * Its existence default and other metadata are `tableSchema`'s, as in [[mergeSchemas]].
   */
  def mergeSchemasWithDataCurrentDefaults(
      tableSchema: StructType,
      dataSchema: StructType,
      caseSensitive: Boolean): StructType = {
    val merged = mergeSchemas(tableSchema, dataSchema, caseSensitive)
    overlayCurrentDefaults(merged, dataSchema, caseSensitive).asInstanceOf[StructType]
  }

  /**
   * Returns `target` with the current default of every struct field that also exists (by name,
   * honoring `caseSensitive`) in `source` replaced by the `source` field's, recursing into nested
   * structs, arrays, and maps.
   */
  private def overlayCurrentDefaults(
      target: DataType,
      source: DataType,
      caseSensitive: Boolean): DataType = (target, source) match {
    case (targetStruct: StructType, sourceStruct: StructType) =>
      def normalize(name: String): String =
        if (caseSensitive) name else name.toLowerCase(Locale.ROOT)
      val sourceFields = sourceStruct.fields.map(f => normalize(f.name) -> f).toMap
      StructType(targetStruct.fields.map { targetField =>
        sourceFields.get(normalize(targetField.name)) match {
          case Some(sourceField) =>
            val metadata = new MetadataBuilder()
              .withMetadata(targetField.metadata)
              .remove(CURRENT_DEFAULT_COLUMN_METADATA_KEY)
            sourceField.getCurrentDefaultValue().foreach(
              metadata.putString(CURRENT_DEFAULT_COLUMN_METADATA_KEY, _))
            targetField.copy(
              dataType = overlayCurrentDefaults(
                targetField.dataType, sourceField.dataType, caseSensitive),
              metadata = metadata.build())
          case None => targetField
        }
      })
    case (targetArray: ArrayType, sourceArray: ArrayType) =>
      targetArray.copy(elementType = overlayCurrentDefaults(
        targetArray.elementType, sourceArray.elementType, caseSensitive))
    case (targetMap: MapType, sourceMap: MapType) =>
      targetMap.copy(
        keyType = overlayCurrentDefaults(targetMap.keyType, sourceMap.keyType, caseSensitive),
        valueType = overlayCurrentDefaults(targetMap.valueType, sourceMap.valueType, caseSensitive))
    case _ => target
  }
}
