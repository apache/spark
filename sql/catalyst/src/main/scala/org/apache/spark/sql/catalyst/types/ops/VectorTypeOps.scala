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

package org.apache.spark.sql.catalyst.types.ops

import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.expressions.{Literal, MutableAny, MutableValue}
import org.apache.spark.sql.catalyst.types.PhysicalArrayType
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.VectorDataType

private[sql] case class VectorTypeOps(override val dataType: VectorDataType)
    extends VectorTypeApiOps(dataType) with TypeOps {

  override def getPhysicalType: PhysicalArrayType =
    PhysicalArrayType(dataType.elementType, containsNull = false)

  override def getJavaClass: Class[_] = classOf[ArrayData]

  override def getMutableValue: MutableValue = new MutableAny

  override def getRowWriter(ordinal: Int): (InternalRow, Any) => Unit =
    InternalRow.getWriter(ordinal, rowRepresentationType.get)

  override def getDefaultLiteral: Literal =
    throw QueryExecutionErrors.noDefaultForDataTypeError(dataType)

  override def getJavaLiteral(value: Any): String = {
    if (value == null) "null" else throw QueryExecutionErrors.literalTypeUnsupportedError(value)
  }

  override def toCatalystImpl(scalaValue: Any): Any =
    CatalystTypeConverters.throwInvalidExternalValue(scalaValue, dataType.sql)

  override def toScala(catalystValue: Any): Any = {
    if (catalystValue == null) null
    else throw QueryExecutionErrors.unsupportedOperationForDataTypeError(dataType)
  }

  override def toScalaImpl(row: InternalRow, column: Int): Any = toScala(row.getArray(column))
}
