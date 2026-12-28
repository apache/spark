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

import org.apache.spark.unsafe.types.UTF8String

/** Conversion between UUID text, JVM UUIDs and the canonical, big-endian 16-byte row value. */
private[spark] object UuidUtils {

  /**
   * Parses 32 ASCII hex digits, optionally hyphenated as 8-4-4-4-12, into a fresh byte array.
   * Ignores leading and trailing ASCII whitespace and control characters. Returns null for null
   * or malformed input. Does not check the UUID version or variant.
   */
  def parse(input: UTF8String): Array[Byte] = {
    if (input == null) null else parseExact(input.trimAll())
  }

  /** Parse a non-null field after its format has applied any whitespace options. */
  private[sql] def parseExact(text: UTF8String): Array[Byte] = {
    val length = text.numBytes()
    if (length != 32 && length != 36) return null

    val bytes = new Array[Byte](16)
    var pos = 0
    var i = 0
    while (i < bytes.length) {
      if (length == 36 && (i == 4 || i == 6 || i == 8 || i == 10)) {
        if (text.getByte(pos) != '-') return null
        pos += 1
      }
      // Signed UTF-8 bytes outside ASCII are negative, so digit rejects them.
      val high = Character.digit(text.getByte(pos).toInt, 16)
      val low = Character.digit(text.getByte(pos + 1).toInt, 16)
      if (high < 0 || low < 0) return null
      bytes(i) = ((high << 4) | low).toByte
      pos += 2
      i += 1
    }
    bytes
  }

  /** Option-based adapter for SQL typed literals. */
  def parseOptional(input: UTF8String): Option[Array[Byte]] = Option(parse(input))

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
