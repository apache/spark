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

import java.io.{ByteArrayInputStream, IOException}
import java.net.URLConnection
import java.nio.charset.StandardCharsets
import java.util.Locale

/** Infers the content type of a file that is written without one. */
object ContentTypes {

  /**
   * The content type of `header`, the first bytes of a file, or of `name` when the bytes do
   * not tell; None when neither does. Uses the JDK's detection
   * (URLConnection.guessContentTypeFromStream and guessContentTypeFromName) and a small table
   * of signatures and extensions (PDF, PNG, JPEG, GIF, WebP, ZIP, GZIP, JSON, plain text).
   */
  def infer(header: Array[Byte], name: Option[String]): Option[String] =
    fromHeader(header).orElse(name.flatMap(fromName))

  private def ascii(s: String): Array[Byte] = s.getBytes(StandardCharsets.US_ASCII)

  private def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  // Signatures at the start of a file.
  private val signatures: Seq[(Array[Byte], String)] = Seq(
    ascii("%PDF-") -> "application/pdf",
    bytes(0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A) -> "image/png",
    bytes(0xFF, 0xD8, 0xFF) -> "image/jpeg",
    ascii("GIF87a") -> "image/gif",
    ascii("GIF89a") -> "image/gif",
    bytes('P', 'K', 0x03, 0x04) -> "application/zip",
    bytes('P', 'K', 0x05, 0x06) -> "application/zip",
    bytes(0x1F, 0x8B) -> "application/gzip")

  private val extensions: Map[String, String] = Map(
    "pdf" -> "application/pdf",
    "png" -> "image/png",
    "jpg" -> "image/jpeg",
    "jpeg" -> "image/jpeg",
    "gif" -> "image/gif",
    "webp" -> "image/webp",
    "zip" -> "application/zip",
    "gz" -> "application/gzip",
    "json" -> "application/json",
    "txt" -> "text/plain")

  private def fromHeader(header: Array[Byte]): Option[String] = {
    signatures.collectFirst {
      case (signature, contentType) if header.startsWith(signature) => contentType
    }.orElse {
      // RIFF, then the length of the file, then WEBP.
      if (header.startsWith(ascii("RIFF")) && header.slice(8, 12).sameElements(ascii("WEBP"))) {
        Some("image/webp")
      } else {
        try Option(URLConnection.guessContentTypeFromStream(new ByteArrayInputStream(header)))
        catch { case _: IOException => None }
      }
    }
  }

  private def fromName(name: String): Option[String] = {
    val fileName = name.substring(name.lastIndexOf('/') + 1)
    val dot = fileName.lastIndexOf('.')
    val extension =
      if (dot < 0) None else Some(fileName.substring(dot + 1).toLowerCase(Locale.ROOT))
    extension.flatMap(extensions.get)
      .orElse(Option(URLConnection.guessContentTypeFromName(fileName)))
  }
}
