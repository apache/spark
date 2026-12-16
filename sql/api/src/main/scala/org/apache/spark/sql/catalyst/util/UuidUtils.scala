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

import java.nio.ByteBuffer
import java.util.UUID

/** Lossless conversion between JVM UUIDs and the canonical, big-endian 16-byte row value. */
private[spark] object UuidUtils {
  def toBytes(value: UUID): Array[Byte] = {
    ByteBuffer
      .allocate(16)
      .putLong(value.getMostSignificantBits)
      .putLong(value.getLeastSignificantBits)
      .array()
  }

  def fromBytes(value: Array[Byte]): UUID = {
    require(value.length == 16, "A UUID must contain exactly 16 bytes")
    val buffer = ByteBuffer.wrap(value)
    new UUID(buffer.getLong(), buffer.getLong())
  }
}
