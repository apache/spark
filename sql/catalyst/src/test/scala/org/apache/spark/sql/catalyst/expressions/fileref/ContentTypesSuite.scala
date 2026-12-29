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
package org.apache.spark.sql.catalyst.expressions.fileref

import java.nio.charset.StandardCharsets

import org.apache.spark.SparkFunSuite

class ContentTypesSuite extends SparkFunSuite {

  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private def hex(s: String): Array[Byte] = s.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  private def infer(header: Array[Byte]): Option[String] = ContentTypes.infer(header, None)

  test("the signatures of the binary formats") {
    assert(infer(bytes("%PDF-1.7\n")) === Some("application/pdf"))
    assert(infer(hex("89504e470d0a1a0a0000000d")) === Some("image/png"))
    assert(infer(hex("ffd8ffe000104a46")) === Some("image/jpeg"))
    assert(infer(bytes("GIF87a")) === Some("image/gif"))
    assert(infer(bytes("GIF89a\u0001\u0000")) === Some("image/gif"))
    assert(infer(hex("504b0304140000")) === Some("application/zip"))
    assert(infer(hex("504b0506000000")) === Some("application/zip"))
    assert(infer(hex("1f8b0800")) === Some("application/gzip"))
    // RIFF, the size, then WEBP.
    assert(infer(bytes("RIFF") ++ hex("24000000") ++ bytes("WEBPVP8 ")) === Some("image/webp"))
  }

  test("text and JSON are told from the bytes") {
    assert(infer(bytes("hello, world\n")) === Some("text/plain"))
    assert(infer(bytes("a\tb\r\nc")) === Some("text/plain"))
    assert(infer(bytes("""{"a": 1}""")) === Some("application/json"))
    assert(infer(bytes("  [1, 2]")) === Some("application/json"))
    assert(infer(bytes("[ok]")) === Some("text/plain"))
  }

  test("bytes that are neither a known format nor text tell nothing") {
    assert(infer(hex("48000049")) === None)
    assert(infer(hex("80")) === None)
    assert(infer(Array.empty[Byte]) === None)
  }

  test("a header that ends inside a multi-byte character is still text") {
    // "h" followed by the first byte of a two-byte character.
    assert(infer(hex("68c3")) === Some("text/plain"))
    // "h" followed by the first two bytes of a three-byte character.
    assert(infer(hex("68e282")) === Some("text/plain"))
    // "h" followed by the first three bytes of a four-byte character.
    assert(infer(hex("68f09f98")) === Some("text/plain"))
    // A character that is complete.
    assert(infer(Array[Byte](0x68, 0xc3.toByte, 0xa9.toByte)) === Some("text/plain"))
  }

  test("the name tells the type when the bytes do not") {
    assert(ContentTypes.infer(Array.empty[Byte], Some("report.pdf")) === Some("application/pdf"))
    assert(ContentTypes.infer(Array.empty[Byte], Some("rows.CSV")) === Some("text/csv"))
    assert(ContentTypes.infer(Array.empty[Byte], Some("part.parquet")) ===
      Some("application/vnd.apache.parquet"))
    assert(ContentTypes.infer(hex("80"), Some("rows.csv")) === Some("text/csv"))
    assert(ContentTypes.infer(Array.empty[Byte], Some("data.unknownext")) === None)
    assert(ContentTypes.infer(Array.empty[Byte], None) === None)
  }

  test("the bytes take precedence over the name") {
    assert(ContentTypes.infer(hex("89504e470d0a1a0a"), Some("a.txt")) === Some("image/png"))
    assert(ContentTypes.infer(bytes("plain"), Some("a.pdf")) === Some("text/plain"))
  }
}
