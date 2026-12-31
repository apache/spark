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

import java.io.{ByteArrayInputStream, InputStream, InputStreamReader, Reader}
import java.nio.channels.Channels
import java.nio.charset.{Charset, StandardCharsets}

import com.fasterxml.jackson.core.{JsonFactory, JsonParser}
import org.apache.commons.io.ByteOrderMark
import org.apache.commons.io.input.BOMInputStream
import org.apache.hadoop.io.Text

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.CharsetProvider
import org.apache.spark.unsafe.types.UTF8String

object CreateJacksonParser extends Serializable {
  def string(jsonFactory: JsonFactory, record: String): JsonParser = {
    jsonFactory.createParser(record)
  }

  def utf8String(jsonFactory: JsonFactory, record: UTF8String): JsonParser = {
    val bb = record.getByteBuffer
    assert(bb.hasArray)

    val bain = new ByteArrayInputStream(
      bb.array(), bb.arrayOffset() + bb.position(), bb.remaining())

    jsonFactory.createParser(new InputStreamReader(bain, StandardCharsets.UTF_8))
  }

  def text(jsonFactory: JsonFactory, record: Text): JsonParser = {
    jsonFactory.createParser(record.getBytes, 0, record.getLength)
  }

  // Fixed-endian Unicode charsets and UTF-8 do not strip a leading BOM in Java's CharsetDecoder
  // (unlike endian-neutral UTF-16 and UTF-32, which consume the BOM to determine byte order).
  // Decoding a leading BOM yields U+FEFF, which Jackson's ReaderBasedJsonParser rejects.
  private def bomForCharset(charset: Charset): ByteOrderMark = charset.name() match {
    case "UTF-8" => ByteOrderMark.UTF_8
    case "UTF-16BE" => ByteOrderMark.UTF_16BE
    case "UTF-16LE" => ByteOrderMark.UTF_16LE
    case "UTF-32BE" => ByteOrderMark.UTF_32BE
    case "UTF-32LE" => ByteOrderMark.UTF_32LE
    case _ => null
  }

  private def bomLength(charset: Charset, bytes: Array[Byte], length: Int): Int = {
    val bom = bomForCharset(charset)
    if (bom == null || length < bom.length()) {
      return 0
    }
    var i = 0
    while (i < bom.length()) {
      if (bytes(i) != bom.get(i).toByte) {
        return 0
      }
      i += 1
    }
    bom.length()
  }

  // Jackson parsers can be ranked according to their performance:
  // 1. Array based with actual encoding UTF-8 in the array. This is the fastest parser
  //    but it doesn't allow to set encoding explicitly. Actual encoding is detected automatically
  //    by checking leading bytes of the array.
  // 2. InputStream based with actual encoding UTF-8 in the stream. Encoding is detected
  //    automatically by analyzing first bytes of the input stream.
  // 3. Reader based parser. This is the slowest parser used here but it allows to create
  //    a reader with specific encoding.
  // The method creates a reader for an array with given encoding and sets size of internal
  // decoding buffer according to size of input array.
  private def getStreamDecoder(
      enc: String,
      in: Array[Byte],
      length: Int,
      legacyCharsets: Boolean,
      legacyErrorAction: Boolean): Reader = {
    val decoder = CharsetProvider.newDecoder(
      enc, legacyCharsets, legacyErrorAction, caller = "Jackson Parser")
    val offset = bomLength(decoder.charset(), in, length)
    val remaining = length - offset
    val bais = new ByteArrayInputStream(in, offset, remaining)
    val byteChannel = Channels.newChannel(bais)
    val decodingBufferSize = Math.min(remaining, 8192)
    Channels.newReader(byteChannel, decoder, decodingBufferSize)
  }

  def text(
      enc: String,
      legacyCharsets: Boolean,
      legacyErrorAction: Boolean,
      jsonFactory: JsonFactory,
      record: Text): JsonParser = {
    val sd = getStreamDecoder(enc, record.getBytes, record.getLength, legacyCharsets,
      legacyErrorAction)
    jsonFactory.createParser(sd)
  }

  def inputStream(jsonFactory: JsonFactory, is: InputStream): JsonParser = {
    jsonFactory.createParser(is)
  }

  def inputStream(enc: String, jsonFactory: JsonFactory, is: InputStream): JsonParser = {
    val charset = Charset.forName(enc)
    val bom = bomForCharset(charset)
    val stream = if (bom != null) {
      BOMInputStream.builder()
        .setInputStream(is)
        .setByteOrderMarks(bom)
        .setInclude(false)
        .get()
    } else {
      is
    }
    jsonFactory.createParser(new InputStreamReader(stream, charset))
  }

  def internalRow(jsonFactory: JsonFactory, row: InternalRow): JsonParser = {
    val ba = row.getBinary(0)

    jsonFactory.createParser(ba, 0, ba.length)
  }

  def internalRow(
      enc: String,
      legacyCharsets: Boolean,
      legacyErrorAction: Boolean,
      jsonFactory: JsonFactory,
      row: InternalRow): JsonParser = {
    val binary = row.getBinary(0)
    val sd = getStreamDecoder(enc, binary, binary.length, legacyCharsets, legacyErrorAction)

    jsonFactory.createParser(sd)
  }

  def bytes(jsonFactory: JsonFactory, record: Array[Byte]): JsonParser = {
    jsonFactory.createParser(record, 0, record.length)
  }

  def bytes(
      enc: String,
      legacyCharsets: Boolean,
      legacyErrorAction: Boolean,
      jsonFactory: JsonFactory,
      record: Array[Byte]): JsonParser = {
    val sd = getStreamDecoder(enc, record, record.length, legacyCharsets, legacyErrorAction)

    jsonFactory.createParser(sd)
  }
}
