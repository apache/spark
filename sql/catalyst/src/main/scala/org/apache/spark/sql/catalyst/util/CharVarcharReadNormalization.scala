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

import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, Expression, UnsafeProjection}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, CharType, DataType, MapType, StructType}

/**
 * The read-side normalization that a scan applies to the CHAR and VARCHAR values it returns.
 */
private[sql] sealed trait CharVarcharReadMode

private[sql] object CharVarcharReadMode {

  /** The read-side CHAR padding, when standard semantics are off. Applies to CHAR only. */
  case object Padding extends CharVarcharReadMode

  /**
   * The read-side CHAR and VARCHAR checks, when standard semantics are on. They pad CHAR values
   * and fail on values that are longer than their CHAR or VARCHAR length.
   */
  case object Check extends CharVarcharReadMode

  /**
   * Returns the mode for the given configs, or None if the values are not normalized.
   *
   * It must be called where the plan is analyzed, as `ApplyCharTypePadding` does. Standard
   * semantics are persisted with a view, so only the analysis of the view body sees the value that
   * the view was created with.
   */
  def fromConf(conf: SQLConf): Option[CharVarcharReadMode] = {
    if (conf.charVarcharAsString && !conf.charVarcharStandardSemantics) {
      None
    } else if (conf.charVarcharStandardSemantics) {
      Some(Check)
    } else if (conf.readSideCharPadding) {
      Some(Padding)
    } else {
      None
    }
  }
}

/**
 * A column of a scan output whose values the scan normalizes.
 *
 * @param ordinal the position of the column in the scan output
 * @param rawType the CHAR or VARCHAR type of the column, including the CHAR and VARCHAR types of
 *                its nested fields, elements, keys and values. It has exactly the fields that the
 *                data type of the column has, so it stays valid after nested schema pruning.
 */
private[sql] case class NormalizedColumn(ordinal: Int, rawType: DataType)

/**
 * The read-side normalization of a scan output: the columns whose values the scan must normalize,
 * with their raw types, and the mode that applies to them.
 *
 * A scan derives it from its output attributes. The logical plan then keeps ordinary attributes
 * and no normalization projection, and the scan applies the normalization to the rows or the
 * columnar batches it returns. The descriptor holds no attributes, so it does not depend on the
 * attribute IDs of the scan, and the scan passes its current output where the layout of its rows
 * matters.
 *
 * @param mode the read-side normalization that applies to the columns
 * @param firstClassTypes whether the checks return CHAR/VARCHAR or STRING values. It is resolved
 *                        where the descriptor is derived, so applying the normalization does not
 *                        read the session configs.
 * @param columns the columns to normalize, in ascending order of ordinal
 */
private[sql] case class CharVarcharReadNormalization(
    mode: CharVarcharReadMode,
    firstClassTypes: Boolean,
    columns: Seq[NormalizedColumn]) {

  require(columns.map(_.ordinal).sliding(2).forall {
    case Seq(previous, next) => previous < next
    case _ => true
  }, s"The columns to normalize must be in ascending order of ordinal: $columns")

  private lazy val rawTypeByOrdinal: Map[Int, DataType] =
    columns.map(column => column.ordinal -> column.rawType).toMap

  /**
   * Returns one expression per column of `input`, the layout of the rows of the scan: the
   * normalization of the columns in the descriptor, and a reference to the other columns. A scan
   * can fold them into its own projection, or evaluate the normalization of a single column.
   */
  def normalizedExprs(input: Seq[Attribute]): Seq[Expression] = {
    input.zipWithIndex.map { case (attr, ordinal) =>
      val ref = BoundReference(ordinal, attr.dataType, attr.nullable)
      rawTypeByOrdinal.get(ordinal) match {
        case Some(rawType) =>
          CharVarcharUtils.addPaddingForScan(ref, rawType, mode, firstClassTypes)
        case None =>
          ref
      }
    }
  }

  /**
   * Returns a projection that normalizes the columns of rows laid out as `input`, and passes the
   * other columns through. The projection is not thread-safe, so each caller creates its own.
   */
  def rowProjection(input: Seq[Attribute]): UnsafeProjection = {
    UnsafeProjection.create(normalizedExprs(input))
  }
}

private[sql] object CharVarcharReadNormalization {

  /**
   * Derives the read-side normalization of a scan output under `mode`, or None if no column of the
   * output needs it. A column needs it if the normalization changes its values, so that a column
   * of only VARCHAR under the padding mode does not.
   *
   * The raw type of a column comes from its metadata, which describes the column as it was
   * declared. It is restricted to the fields that the column has in `output`, so a column with
   * pruned nested fields is normalized by the fields it still has.
   */
  def fromOutput(
      mode: CharVarcharReadMode,
      output: Seq[Attribute],
      firstClassTypes: Boolean): Option[CharVarcharReadNormalization] = {
    val columns = output.zipWithIndex.flatMap { case (attr, ordinal) =>
      CharVarcharUtils.getRawType(attr.metadata)
        .map(pruneRawType(_, attr.dataType))
        .filter(needsNormalization(_, mode))
        .map(NormalizedColumn(ordinal, _))
    }
    if (columns.isEmpty) {
      None
    } else {
      Some(CharVarcharReadNormalization(mode, firstClassTypes, columns))
    }
  }

  // The padding applies to CHAR only, and the checks to CHAR and VARCHAR, wherever they are nested
  // in structs, arrays and maps, as CharVarcharUtils.addPaddingForScan applies them.
  private def needsNormalization(rawType: DataType, mode: CharVarcharReadMode): Boolean = {
    mode match {
      case CharVarcharReadMode.Padding => rawType.existsRecursively(_.isInstanceOf[CharType])
      case CharVarcharReadMode.Check => CharVarcharUtils.hasCharVarchar(rawType)
    }
  }

  // Keeps the CHAR and VARCHAR types of `rawType` and the structure of `dataType`, so that nested
  // schema pruning, which keeps the metadata of the root field, does not leave the raw type with
  // fields that the data type no longer has.
  private def pruneRawType(rawType: DataType, dataType: DataType): DataType = {
    (rawType, dataType) match {
      case (StructType(rawFields), StructType(fields)) =>
        StructType(fields.map { field =>
          rawFields.find(_.name == field.name) match {
            case Some(rawField) =>
              field.copy(dataType = pruneRawType(rawField.dataType, field.dataType))
            case None => field
          }
        })
      case (ArrayType(rawElementType, _), ArrayType(elementType, containsNull)) =>
        ArrayType(pruneRawType(rawElementType, elementType), containsNull)
      case (MapType(rawKeyType, rawValueType, _), MapType(keyType, valueType, valueContainsNull)) =>
        MapType(
          pruneRawType(rawKeyType, keyType),
          pruneRawType(rawValueType, valueType),
          valueContainsNull)
      case _ => rawType
    }
  }
}
