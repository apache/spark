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

import java.io.ByteArrayInputStream
import java.net.URLConnection
import java.nio.charset.StandardCharsets
import java.util.Locale

/**
 * Infers the content type of a file from its bytes, and from its name when the bytes do not tell.
 * The inference is a heuristic: a table of signatures and extensions, the detection of the JDK,
 * and a check for JSON and text.
 */
object ContentTypes {

  /**
   * The content type of `header`, the first bytes of a file, or of `name` when the bytes do not
   * tell; None when neither does. Uses the JDK's detection (URLConnection
   * .guessContentTypeFromStream and guessContentTypeFromName) and a small table of signatures and
   * extensions (PDF, PNG, JPEG, GIF, WebP, ZIP, GZIP, JSON, CSV, Parquet, Avro, plain text).
   */
  def infer(header: Array[Byte], name: Option[String]): Option[String] =
    fromBytes(header).orElse(name.flatMap(fromName))

  // The signatures at the start of a file, which the JDK does not detect or detects differently.
  private val signatures: Seq[(Array[Byte], String)] = Seq(
    ascii("%PDF-") -> "application/pdf",
    hex("89504e470d0a1a0a") -> "image/png",
    hex("ffd8ff") -> "image/jpeg",
    ascii("GIF87a") -> "image/gif",
    ascii("GIF89a") -> "image/gif",
    hex("504b0304") -> "application/zip",
    hex("504b0506") -> "application/zip",
    hex("1f8b") -> "application/gzip"
  )

  private def ascii(s: String): Array[Byte] = s.getBytes(StandardCharsets.US_ASCII)

  private def hex(s: String): Array[Byte] = s.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

  // The content types of the extensions that the JDK does not know, or names differently.
  private val extensions: Map[String, String] = Map(
    "csv" -> "text/csv",
    "json" -> "application/json",
    "txt" -> "text/plain",
    "webp" -> "image/webp",
    "gz" -> "application/gzip",
    "parquet" -> "application/vnd.apache.parquet",
    "avro" -> "application/avro"
  )

  private def fromBytes(header: Array[Byte]): Option[String] = {
    if (header == null || header.isEmpty) {
      None
    } else {
      signatures.collectFirst {
        case (magic, contentType) if startsWith(header, magic) => contentType
      }.orElse(webp(header))
        .orElse(Option(URLConnection.guessContentTypeFromStream(
          new ByteArrayInputStream(header))))
        .orElse(text(header))
    }
  }

  private def webp(header: Array[Byte]): Option[String] = {
    if (header.length >= 12 && startsWith(header, "RIFF".getBytes(StandardCharsets.US_ASCII)) &&
        java.util.Arrays.equals(header, 8, 12, "WEBP".getBytes(StandardCharsets.US_ASCII), 0, 4)) {
      Some("image/webp")
    } else {
      None
    }
  }

  private def startsWith(header: Array[Byte], magic: Array[Byte]): Boolean =
    header.length >= magic.length &&
      java.util.Arrays.equals(header, 0, magic.length, magic, 0, magic.length)

  // Text is decoded as UTF-8 and has no control characters other than white space. A header
  // that ends inside a multi-byte character is decoded without that character. JSON starts with
  // an object or an array, followed by a character that can start a JSON value.
  private def text(header: Array[Byte]): Option[String] = {
    val decoded = decodeUtf8Prefix(header)
    if (decoded.isEmpty || !decoded.forall(isTextChar)) {
      None
    } else {
      val trimmed = decoded.dropWhile(_.isWhitespace)
      val json = trimmed.headOption.exists { first =>
        first == '{' || (first == '[' && trimmed.drop(1).dropWhile(_.isWhitespace)
          .headOption.exists(c => "{[\"]-0123456789tfn".contains(c)))
      }
      Some(if (json) "application/json" else "text/plain")
    }
  }

  private def isTextChar(c: Char): Boolean =
    c == '\t' || c == '\n' || c == '\r' || c == '\f' || (c >= ' ' && c.toInt != 0x7f)

  // The header decoded as UTF-8, without a trailing multi-byte character that is cut off.
  private def decodeUtf8Prefix(header: Array[Byte]): String = {
    var end = header.length
    // Scan back over at most three continuation bytes to the lead byte of the last character.
    var lead = header.length - 1
    while (lead >= 0 && header.length - lead <= 4 && (header(lead) & 0xC0) == 0x80) {
      lead -= 1
    }
    if (lead >= 0) {
      val b = header(lead) & 0xFF
      val expected =
        if ((b & 0x80) == 0) 1
        else if ((b & 0xE0) == 0xC0) 2
        else if ((b & 0xF0) == 0xE0) 3
        else if ((b & 0xF8) == 0xF0) 4
        else 0
      if (expected > 1 && header.length - lead < expected) end = lead
    }
    val decoder = StandardCharsets.UTF_8.newDecoder()
      .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
      .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
    try {
      decoder.decode(java.nio.ByteBuffer.wrap(header, 0, end)).toString
    } catch {
      case _: java.nio.charset.CharacterCodingException => ""
    }
  }

  private def fromName(name: String): Option[String] = {
    val lower = name.toLowerCase(Locale.ROOT)
    val dot = lower.lastIndexOf('.')
    val fromExtension = if (dot >= 0) extensions.get(lower.substring(dot + 1)) else None
    fromExtension.orElse(Option(URLConnection.guessContentTypeFromName(name)))
  }
}
