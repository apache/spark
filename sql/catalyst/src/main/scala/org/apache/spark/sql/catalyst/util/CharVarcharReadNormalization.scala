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

import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, UnsafeProjection}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataType

/**
 * The read-side normalization that a scan applies to the CHAR and VARCHAR values it returns.
 */
sealed trait CharVarcharReadMode

object CharVarcharReadMode {

  /** The read-side CHAR padding, when standard semantics are off. Applies to CHAR only. */
  case object Padding extends CharVarcharReadMode

  /** The read-side CHAR and VARCHAR checks, when standard semantics are on. */
  case object Check extends CharVarcharReadMode

  /**
   * Returns the mode for the given configs, or None if the values are not normalized. This is the
   * condition under which `ApplyCharTypePadding` applies the read-side normalization today.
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
 * @param rawType the complete CHAR or VARCHAR type of the column, including the CHAR and VARCHAR
 *                types of its nested fields, elements, keys and values
 */
case class NormalizedColumn(ordinal: Int, rawType: DataType)

/**
 * The read-side normalization of a scan output: the columns whose values the scan must normalize,
 * with their raw types, and the mode that applies to them.
 *
 * A scan derives it from its output attributes when it is planned. The logical plan then keeps
 * ordinary attributes and no normalization projection, and the scan applies the normalization
 * to the rows or the columnar batches it returns.
 *
 * @param mode the read-side normalization that applies to the columns
 * @param output the attributes of the scan output, which give the layout of its rows
 * @param columns the columns to normalize, in ascending order of ordinal
 */
case class CharVarcharReadNormalization(
    mode: CharVarcharReadMode,
    output: Seq[Attribute],
    columns: Seq[NormalizedColumn]) {

  private lazy val rawTypeByOrdinal: Map[Int, DataType] =
    columns.map(column => column.ordinal -> column.rawType).toMap

  /**
   * Returns a projection that normalizes the columns of rows laid out as `output`, and passes the
   * other columns through. The projection is not thread-safe, so each caller creates its own.
   */
  def rowProjection: UnsafeProjection = {
    val standardSemantics = mode == CharVarcharReadMode.Check
    val exprs = output.zipWithIndex.map { case (attr, ordinal) =>
      val ref = BoundReference(ordinal, attr.dataType, attr.nullable)
      rawTypeByOrdinal.get(ordinal) match {
        case Some(rawType) =>
          CharVarcharUtils.addPaddingForScan(ref, rawType, standardSemantics)
        case None =>
          ref
      }
    }
    UnsafeProjection.create(exprs)
  }
}

object CharVarcharReadNormalization {

  /**
   * Derives the read-side normalization of a scan output under `mode`, or None if no column of the
   * output needs it. A column needs it if the normalization changes its values, so that a column
   * of only VARCHAR under the padding mode does not.
   */
  def fromOutput(
      mode: CharVarcharReadMode,
      output: Seq[Attribute]): Option[CharVarcharReadNormalization] = {
    val standardSemantics = mode == CharVarcharReadMode.Check
    val columns = output.zipWithIndex.flatMap { case (attr, ordinal) =>
      CharVarcharUtils.getRawType(attr.metadata).flatMap { rawType =>
        // The normalization returns the attribute itself when the type needs none.
        val expr = CharVarcharUtils.addPaddingForScan(attr, rawType, standardSemantics)
        if (expr eq attr) None else Some(NormalizedColumn(ordinal, rawType))
      }
    }
    if (columns.isEmpty) None else Some(CharVarcharReadNormalization(mode, output, columns))
  }
}
