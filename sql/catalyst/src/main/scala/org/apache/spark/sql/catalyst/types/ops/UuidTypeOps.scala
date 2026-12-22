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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal, MutableAny, MutableValue}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.types.{PhysicalBinaryType, PhysicalDataType}
import org.apache.spark.sql.catalyst.util.UuidUtils
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, DataType, ObjectType, UuidType}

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

  // Reads no configuration: CatalystTypeConverters checks the preview conf once, when it creates
  // a converter for UUID (TypeUtils.failUnsupportedDataType), as TIME and FILE do.
  override def toCatalystImpl(value: Any): Any = UuidUtils.toBytes(value.asInstanceOf[UUID])

  override def toScala(value: Any): Any =
    if (value == null) null else UuidUtils.fromBytes(value.asInstanceOf[Array[Byte]])

  override def toScalaImpl(row: InternalRow, column: Int): Any =
    UuidUtils.fromBytes(row.getBinary(column))

  /**
   * Fails with UNSUPPORTED_UUID_TYPE unless the UUID preview type is enabled. Entry points that
   * convert a java.util.UUID without creating a converter, such as Literal.apply and
   * CatalystTypeConverters.convertToCatalyst, call this before converting.
   */
  def checkEnabled(): Unit = {
    if (!SQLConf.get.isUuidTypeEnabled) {
      throw QueryCompilationErrors.unsupportedUuidTypeError()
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
