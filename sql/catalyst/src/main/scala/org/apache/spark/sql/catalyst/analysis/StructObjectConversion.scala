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

import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, ResolveDefaultColumnsUtils}
import org.apache.spark.sql.types._

/**
 * The change of a column between STRUCT and OBJECT with ALTER COLUMN ... TYPE. The values of both
 * types are stored in the same way, so this only changes the schema of the table.
 */
private[sql] object StructObjectConversion {

  /**
   * Returns the new type of `column` if `newType` differs from its type only in having an OBJECT
   * for a STRUCT or the other way around, at any depth. The names, their order, the types and the
   * nullability of the fields must be the same. The new type keeps the comments and other
   * metadata of the fields, except where `newType` has a comment. Returns None for any other
   * change, also if the types are the same.
   */
  def convert(column: StructField, newType: DataType): Option[DataType] =
    convertField(column, newType).map(_._1)

  /**
   * Whether [[convert]] changes the type of `column`, and `column` or a nested field whose type
   * changes with it has a DEFAULT. The conversion is not supported then.
   */
  def affectsDefault(column: StructField, newType: DataType): Boolean =
    convertField(column, newType).exists(_._2)

  /** Returns the converted type, and whether a field whose type changes has a DEFAULT. */
  private def convertField(
      column: StructField, newType: DataType): Option[(DataType, Boolean)] = {
    val current = CharVarcharUtils.restoreCharVarcharTypes(column.dataType, column.metadata)
    var changed = false
    var changedDefault = hasDefault(column)

    def convertFields(
        from: Array[StructField], to: Array[StructField]): Option[Array[StructField]] = {
      if (from.length != to.length) return None
      val converted = from.zip(to).flatMap { case (f, t) =>
        if (f.name == t.name && f.nullable == t.nullable) {
          val changedBefore = changed
          changed = false
          val newFieldType = visit(f.dataType, t.dataType)
          changedDefault ||= changed && hasDefault(f)
          changed ||= changedBefore
          newFieldType.map { dt =>
            val field = f.copy(dataType = dt)
            t.getComment().map(field.withComment).getOrElse(field)
          }
        } else {
          None
        }
      }
      Option.when(converted.length == from.length)(converted)
    }

    def visit(from: DataType, to: DataType): Option[DataType] = (from, to) match {
      case (StructLike(fromFields), StructLike(toFields)) =>
        if (from.getClass != to.getClass) changed = true
        convertFields(fromFields, toFields).map { fields =>
          if (to.isInstanceOf[SqlObjectType]) SqlObjectType(fields) else StructType(fields)
        }
      case (ArrayType(fromElement, fromNull), ArrayType(toElement, toNull))
          if fromNull == toNull =>
        visit(fromElement, toElement).map(ArrayType(_, fromNull))
      case (MapType(fromKey, fromValue, fromNull), MapType(toKey, toValue, toNull))
          if fromNull == toNull =>
        for (key <- visit(fromKey, toKey); value <- visit(fromValue, toValue))
          yield MapType(key, value, fromNull)
      case _ => Option.when(from == to)(from)
    }

    visit(current, newType).filter(_ => changed).map(_ -> changedDefault)
  }

  /**
   * Whether `column` has a DEFAULT, or had one when it was added. The conversion is not supported
   * then, because the stored value has the old type.
   */
  def hasDefault(column: StructField): Boolean =
    column.metadata.contains(ResolveDefaultColumnsUtils.CURRENT_DEFAULT_COLUMN_METADATA_KEY) ||
      column.metadata.contains(ResolveDefaultColumnsUtils.EXISTS_DEFAULT_COLUMN_METADATA_KEY)
}
