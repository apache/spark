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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.types.FileType

/**
 * Where the bytes of a FILE value are. [[FileContentReader.resolve]] decides it, so that every
 * way of reading the bytes of a FILE value agrees on which bytes it gets.
 */
sealed trait FileContentSource

object FileContentSource {

  /** The bytes are stored in the value itself. */
  case class Inline(bytes: Array[Byte]) extends FileContentSource

  /**
   * The bytes are in the file at `uri`. `offset` and `size` are as in the FILE value: absent
   * fields are `None`.
   */
  case class Located(uri: String, offset: Option[Long], size: Option[Long])
    extends FileContentSource
}

/**
 * Reads the bytes of a FILE value, which is the one place that interprets the fields of a FILE.
 *
 *   - `inline` set (even empty): the value is its own content. No file is read, and the bound on
 *     the size does not apply.
 *   - otherwise a non-empty `uri`: the bytes in `[offset, offset + size)` of the file, read through
 *     a [[FileStorageInterface]], or the whole file when `offset` and `size` are absent.
 *   - otherwise the value references no data, which is an error.
 */
object FileContentReader {

  /** Decides where the bytes of the non-null FILE `row` are. */
  def resolve(row: InternalRow): FileContentSource = {
    if (!row.isNullAt(FileType.INLINE_INDEX)) {
      FileContentSource.Inline(row.getBinary(FileType.INLINE_INDEX))
    } else if (row.isNullAt(FileType.URI_INDEX) ||
        row.getUTF8String(FileType.URI_INDEX).numBytes() == 0) {
      throw QueryExecutionErrors.loadFileContentInvalidFileReferenceError()
    } else {
      FileContentSource.Located(
        row.getUTF8String(FileType.URI_INDEX).toString,
        getOptionalLong(row, FileType.OFFSET_INDEX),
        getOptionalLong(row, FileType.SIZE_INDEX))
    }
  }

  /**
   * Reads the bytes of the non-null FILE `row`. A file that has more than `maxBytes` bytes, or
   * more than the largest byte array, is an error.
   */
  def read(row: InternalRow, storage: => FileStorageInterface, maxBytes: Long): Array[Byte] = {
    resolve(row) match {
      case FileContentSource.Inline(bytes) => bytes
      case FileContentSource.Located(uri, offset, size) =>
        storage.getFileContent(uri, maxBytes, size, offset)
    }
  }

  private def getOptionalLong(row: InternalRow, ordinal: Int): Option[Long] =
    if (row.isNullAt(ordinal)) None else Some(row.getLong(ordinal))
}
