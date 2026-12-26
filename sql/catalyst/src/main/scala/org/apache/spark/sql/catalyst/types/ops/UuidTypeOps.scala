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

import java.util.UUID

import org.apache.arrow.vector.{FixedSizeBinaryVector, UuidVector, ValueVector}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal, MutableAny, MutableValue}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.types.{PhysicalBinaryType, PhysicalDataType}
import org.apache.spark.sql.catalyst.util.UuidUtils
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.arrow.{ArrowFieldWriter, UuidWriter}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, DataType, ObjectType, UserDefinedType, UuidType}

private[spark] object UuidTypeOps extends UuidTypeApiOps with TypeOps {
  override def getPhysicalType: PhysicalDataType = PhysicalBinaryType
  override def getJavaClass: Class[_] = classOf[Array[Byte]]
  override def getMutableValue: MutableValue = new MutableAny
  override def getRowWriter(ordinal: Int): (InternalRow, Any) => Unit =
    (row, value) => row.update(ordinal, value)

  // Internal dispatch only: reuse binary copying and unsigned comparison, not SQL castability.
  override def rowRepresentationType: Option[DataType] = Some(BinaryType)

  override def getDefaultLiteral: Literal = Literal(new Array[Byte](16), UuidType)
  override def getJavaLiteral(value: Any): String =
    s"new byte[] {${value.asInstanceOf[Array[Byte]].mkString(", ")}}"

  // With the preview off, converter creation and Literal.apply reject UUID. Schema-less
  // convertToCatalyst checks each UUID and passes it through unchanged instead. Callers that
  // reach this method have already checked the flag.
  override def toCatalystImpl(value: Any): Any = UuidUtils.toBytes(value.asInstanceOf[UUID])

  override def toScala(value: Any): Any =
    if (value == null) null else UuidUtils.fromBytes(value.asInstanceOf[Array[Byte]])

  override def toScalaImpl(row: InternalRow, column: Int): Any =
    UuidUtils.fromBytes(row.getBinary(column))

  /**
   * Checks the preview flag when constructing UUID literals and encoder expressions, and when
   * resolving uuidv4, uuidv7, uuid_extract_version and uuid_extract_timestamp.
   */
  def checkEnabled(): Unit = {
    if (!SQLConf.get.isUuidTypeEnabled) {
      throw QueryCompilationErrors.unsupportedUuidTypeError()
    }
  }

  // Arrow schema inspection is independent of the preview. Check the entire schema when
  // importing values, before a projection can hide a disabled UUID column.
  def checkArrowInput(schema: DataType, conf: SQLConf): Unit = {
    def containsUuid(dt: DataType): Boolean = dt.existsRecursively {
      case _: UuidType => true
      case udt: UserDefinedType[_] => containsUuid(udt.sqlType)
      case _ => false
    }
    if (!conf.isUuidTypeEnabled && containsUuid(schema)) {
      throw QueryCompilationErrors.unsupportedUuidTypeError()
    }
  }

  override def createArrowFieldWriter(vector: ValueVector): Option[ArrowFieldWriter] = {
    vector match {
      case v: UuidVector => Some(new UuidWriter(v, v.getUnderlyingVector))
      case v: FixedSizeBinaryVector => Some(new UuidWriter(v, v))
      case _ => None
    }
  }

  override def createSerializer(input: Expression): Option[Expression] = {
    checkEnabled()
    Some(StaticInvoke(UuidUtils.getClass, UuidType, "toBytes",
      input :: Nil, returnNullable = false))
  }

  override def createDeserializer(path: Expression): Option[Expression] = {
    checkEnabled()
    Some(StaticInvoke(UuidUtils.getClass, ObjectType(classOf[UUID]), "fromBytes",
      path :: Nil, returnNullable = false))
  }
}
