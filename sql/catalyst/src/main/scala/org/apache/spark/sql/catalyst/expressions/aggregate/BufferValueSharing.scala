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


package org.apache.spark.sql.catalyst.expressions.aggregate

import org.apache.spark.sql.catalyst.expressions.{BoundReference, Cast, CreateArray, CreateMap, CreateNamedStruct, CreateSqlObject, Expression, GetStructField}
import org.apache.spark.sql.types._

/**
 * Which inputs of collect_list and collect_set make the objects the aggregate doesn't copy new
 * for each row. InternalRow.copyValue copies strings, rows, arrays and maps, but keeps boxed
 * numbers, decimals, binary values, variants, intervals and nanosecond timestamps as they are,
 * and an expression can return one such object for many rows or array slots: a literal, a
 * user-defined function, array_repeat, a lambda variable, a subquery result, or an expression
 * added later. Counting such an object for each row would count more than the heap holds, so
 * accounting counts them only when they are known to be new: when they are read from the input
 * row (always an UnsafeRow), whose getters allocate one on every call.
 */
private[sql] object BufferValueSharing {

  /**
   * Whether `child` may return, for more than one row or slot, one object that the aggregate
   * doesn't copy. It doesn't when every part of it whose type can hold such an object is an input
   * column, a field of one, a cast of one between plain types, or a struct, OBJECT, array or map
   * built from those, which evaluate each child once per row.
   */
  def mayShareValues(child: Expression): Boolean = !readFromInput(child)

  private def readFromInput(e: Expression): Boolean = !mayHoldUncopied(e.dataType) || (e match {
    case _: CreateNamedStruct | _: CreateSqlObject | _: CreateArray | _: CreateMap =>
      e.children.forall(readFromInput)
    // A cast between plain types returns the column's own new object or makes a new value. A
    // string read from a row is a view into it, so a cast to binary copies its bytes; only a
    // string that owns its whole array (a literal's) gives that array.
    case c: Cast => isPlain(c.child.dataType) && isPlain(c.dataType) && isColumn(c.child)
    case _ => isColumn(e)
  })

  private def isColumn(e: Expression): Boolean = e match {
    case _: BoundReference => true
    case g: GetStructField => isColumn(g.child)
    case _ => false
  }

  private def isPlain(dataType: DataType): Boolean = dataType match {
    case _: NumericType | _: StringType | BinaryType | BooleanType | DateType | TimestampType |
        TimestampNTZType => true
    case _ => false
  }

  // Whether a value of `dataType` can hold an object that InternalRow.copyValue doesn't copy.
  private def mayHoldUncopied(dataType: DataType): Boolean = dataType match {
    // InternalRow.copyValue copies a GEOMETRY or GEOGRAPHY value (a BinaryView).
    case _: StringType | BooleanType | ByteType | NullType | _: GeometryType | _: GeographyType =>
      false
    case ArrayType(elementType, _) => mayHoldUncopied(elementType)
    case StructLike(fields) => fields.exists(f => mayHoldUncopied(f.dataType))
    case MapType(keyType, valueType, _) => mayHoldUncopied(keyType) || mayHoldUncopied(valueType)
    case udt: UserDefinedType[_] => mayHoldUncopied(udt.sqlType)
    case _ => true
  }
}
