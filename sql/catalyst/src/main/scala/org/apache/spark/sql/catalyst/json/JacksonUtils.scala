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

package org.apache.spark.sql.catalyst.json

import com.fasterxml.jackson.core.{JsonParser, JsonToken}

import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.types._

object JacksonUtils extends QueryErrorsBase {
  /**
   * Advance the parser until a null or a specific token is found
   */
  def nextUntil(parser: JsonParser, stopOn: JsonToken): Boolean = {
    parser.nextToken() match {
      case null => false
      case x => x != stopOn
    }
  }

  def verifyType(name: String, dataType: DataType): TypeCheckResult = {
    dataType match {
      // The JSON writer cannot render a UUID value yet, so reject it before the other atomics.
      case _: UuidType => cannotConvertToJson(name, dataType)

      case NullType | _: AtomicType | CalendarIntervalType => TypeCheckSuccess

      case StructLike(fields) =>
        fields.foldLeft(TypeCheckSuccess: TypeCheckResult) { case (currResult, field) =>
          if (currResult.isFailure) currResult else verifyType(field.name, field.dataType)
        }

      case at: ArrayType => verifyType(name, at.elementType)

      // Map keys become JSON field names, so only the values need to be valid for JSON. Keys must
      // not contain UUID, though: a key is written by its `toString`, which for a UUID's 16-byte
      // array is the array's JVM identity.
      case mt: MapType if TypeUtils.containsUuid(mt.keyType) =>
        cannotConvertToJson(name, dataType)
      case mt: MapType => verifyType(name, mt.valueType)

      case udt: UserDefinedType[_] => verifyType(name, udt.sqlType)

      case _ => cannotConvertToJson(name, dataType)
    }
  }

  private def cannotConvertToJson(name: String, dataType: DataType): TypeCheckResult = {
    DataTypeMismatch(
      errorSubClass = "CANNOT_CONVERT_TO_JSON",
      messageParameters = Map(
        "name" -> toSQLId(name),
        "type" -> toSQLType(dataType)))
  }
}
