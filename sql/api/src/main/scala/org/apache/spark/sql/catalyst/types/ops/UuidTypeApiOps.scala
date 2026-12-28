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

import org.apache.arrow.vector.extension.{UuidType => ArrowUuidType}
import org.apache.arrow.vector.types.pojo.ArrowType

import org.apache.spark.sql.catalyst.encoders.AgnosticEncoder
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders.UuidEncoder
import org.apache.spark.sql.catalyst.util.UuidUtils
import org.apache.spark.sql.types.{DataType, UuidType}

private[spark] class UuidTypeApiOps extends TypeApiOps {
  override def dataType: DataType = UuidType

  override def format(value: Any): String =
    UuidUtils.fromBytes(value.asInstanceOf[Array[Byte]]).toString

  override def toSQLValue(value: Any): String = s"UUID '${format(value)}'"

  override def toArrowType(timeZoneId: String): Option[ArrowType] = Some(ArrowUuidType.INSTANCE)

  override def getEncoder: AgnosticEncoder[_] = UuidEncoder

  override def needConversionInPython: Option[Boolean] = Some(true)

  override def makeFromJava: Option[Any => Any] = Some((obj: Any) =>
    nullSafeConvert(obj) {
      case bytes: Array[Byte] if bytes.length == 16 => bytes
    })

  override def thriftTypeName: Option[String] = Some("STRING_TYPE")

  override def formatExternal(value: Any): Option[String] =
    Some(value.asInstanceOf[UUID].toString)

  override def formatExternal(value: Any, nested: Boolean): Option[String] =
    Some(if (nested) s""""${value.asInstanceOf[UUID]}"""" else value.toString)
}
