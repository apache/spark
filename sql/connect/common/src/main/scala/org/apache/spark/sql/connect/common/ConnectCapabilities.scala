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

package org.apache.spark.sql.connect.common

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.sql.errors.ExecutionErrors
import org.apache.spark.sql.types.{DataType, UserDefinedType, UuidType}

private[connect] object ConnectCapabilities {
  val UUID = "uuid.v1"

  // Check before sending a schema or Arrow payload. A client that only sees the underlying
  // fixed-size binary storage cannot distinguish UUID from ordinary bytes.
  def checkUuidSupport(
      dataType: DataType,
      supported: => Boolean,
      commandExecuted: Boolean = false): Unit = {
    def containsUuid(dt: DataType): Boolean = dt.existsRecursively {
      case UuidType => true
      case udt: UserDefinedType[_] => containsUuid(udt.sqlType)
      case _ => false
    }
    if (containsUuid(dataType) && !supported) {
      if (commandExecuted) {
        throw new SparkUnsupportedOperationException(
          errorClass = "CONNECT_UNSUPPORTED_SQL_RESULT",
          messageParameters = Map("typeName" -> UuidType.sql))
      }
      throw ExecutionErrors.unsupportedDataTypeError(UuidType)
    }
  }
}
