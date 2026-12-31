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
package org.apache.spark.sql.types

import java.util.Locale

import org.json4s.JsonAST.{JString, JValue}

import org.apache.spark.annotation.Unstable

/**
 * The data type representing a reference to a file, with metadata describing the file.
 *
 * In SQL the type is named `FILE`. A table column must be declared with the `EXTERNAL` keyword,
 * as in `CREATE TABLE t (f FILE EXTERNAL)`, while the signature of a function declares a bare
 * `FILE`. Its JSON representation is `"file external"` for `FileType.external` and
 * `"file unknown"` for `FileType()`, except that an external file in a struct field is the plain
 * `"file"`. A bare `"file"` is read as external inside a struct field and as unknown elsewhere.
 *
 * FileType is physically stored as a struct, but it deliberately does not extend [[StructType]].
 * The struct has the following fields (see `FileType.FIELDS`):
 *   - uri (STRING): the URI of the referenced file, which may be absolute or relative
 *   - offset (BIGINT): the start of the referenced byte range
 *   - size (BIGINT): the length of the referenced byte range
 *   - content_type (STRING): the MIME/content type of the referenced bytes
 *   - checksum (STRING): an algorithm-tagged integrity token for the referenced bytes, e.g.
 *     "MD5:{digest}", or "ETAG:{etag}" for the whole file
 *   - inline (BINARY): the referenced bytes stored inline in the value
 *
 * Its external value is [[FileRef]], which has no getter for the inline bytes.
 *
 * Parquet stores a FILE as a group of these fields, which a reader that does not know FILE reads
 * as a struct. The other file formats cannot store a FILE.
 *
 * In Arrow, which Spark Connect uses for results and local data, a FILE is a struct of the fields
 * above, in that order, each of them nullable; the struct itself is nullable exactly when the
 * column, struct field, array element or map value that holds it is. The `uri` field is tagged in
 * its Arrow metadata with `file` = `true`, which marks the struct as a FILE, and `file_mode` =
 * `external` or `unknown`, which carries the mode; a missing or unrecognized mode reads as
 * unknown. Any other Arrow struct, such as one whose fields are reordered, extended or not all
 * nullable, or one without the `file` tag, is read as a plain struct.
 *
 * FileType may be EXTERNAL (simple references, lifecycle independent of the table) or UNKNOWN
 * (mode not yet determined, such as the result of a cast, of `TO_FILE` or of a UDF). Mode is part
 * of type identity - files with different modes are distinct under `equals`.
 *
 * FileType is not comparable: it defines neither equality nor an ordering, as it is not clear
 * what equality of two files should mean. These uses of a FILE fail at analysis: a join,
 * grouping, sort or window key, `DISTINCT`, `INTERSECT`, `EXCEPT` and `UNION` without `ALL`, the
 * keys of `dropDuplicates`, a repartition or `REBALANCE` key, hash functions such as `hash` and
 * `xxhash64`, the input of `collect_set`, `collect_union`, `mode`, `approx_count_distinct`,
 * `stat.freqItems` and of any aggregate with `DISTINCT`, such as `count(DISTINCT f)`, the key of
 * a map built in a query, also by a cast, or of a map in the return type of a function, and a
 * partition, bucket, clustering or write-ordering column of a table.
 *
 * The fields other than `inline` can be accessed by name, as in `f.uri`, and an absent field is
 * NULL. A FILE casts to a FILE of unknown mode, and to BINARY and STRING, which reads the
 * referenced bytes when the user writes the cast, with `CAST`, `TRY_CAST`, `::`, `Column.cast`,
 * `string(f)` or `binary(f)`. A cast the analyzer inserts, as for implicit coercion or the
 * assignment to a column, never reads, so that `concat(f, 'x')` and `f = 'x'` still fail. The
 * bytes are the `inline` bytes when the value has them, with no read. Otherwise they are the
 * range `[offset, offset + size)` of the file that `uri` names, starting at 0 when only `size` is
 * set, or the whole file when `offset` and `size` are absent, read through the Hadoop file system
 * of the `uri` with the Hadoop configuration of the session. `size` is required whenever `offset`
 * is set, 0 included, and neither is negative. A cast fails with `LOAD_FILE_ERROR` if the read
 * fails or exceeds `spark.sql.fileType.maxBytesToRead`, whatever `spark.sql.ansi.enabled` is.
 * That limit defaults to the largest byte array, 2147483632 bytes. A `TRY_CAST` gives NULL for an
 * invalid value or range, a missing file, a short read, an oversized read, a read that the file
 * system rejects with an access-denied error, or a directory. Other I/O failures fail the task so
 * it can be retried, including an existing file that fails to open as not found, as the local
 * file system reports a file that the process may not read. The cast to STRING does not check
 * that the bytes are UTF-8, as the cast of a BINARY does not. A cast that the user writes also
 * reads a FILE at any depth in an array element, a struct field or a map value, when its place in
 * the target type is BINARY or STRING, or when an array, struct or map that holds it is cast to
 * STRING, which renders the read bytes as it renders a BINARY in the same place. Each such read
 * has its own `spark.sql.fileType.maxBytesToRead` limit, and a `TRY_CAST` that gives NULL for a
 * read makes only that element, field or value NULL. Any other target type for such a FILE is
 * accepted or rejected at analysis as for a FILE on its own. When the place of such a FILE in the
 * target type is BINARY or STRING and cannot hold NULL, such as a NOT NULL struct field, the cast
 * fails at analysis, as the result of a read is always nullable. The files are read with the
 * Hadoop configuration of the session at the time of the analysis, so a Dataset that was analyzed
 * before a setting changed keeps the old one. Plans that differ only in that configuration count
 * as the same plan for the reuse of exchanges and subqueries and for cached data, so a query that
 * combines such Datasets, or one that matches a cached Dataset, can read them all with one of
 * those configurations. A range that starts at the beginning of the file and is longer than the
 * file fails with `SHORT_READ`, and a range that starts after the beginning and ends outside the
 * file fails with `INVALID_BYTE_RANGE`. A value near the largest size can still fail when a row
 * that holds it is written, which is not a `LOAD_FILE_ERROR`. The planner estimates the result of
 * such a cast at the default size of a BINARY or STRING value, whatever the size of the file, so
 * a join can broadcast a side that projects one, collecting the bytes of its files on the driver;
 * reading the file after the join, or the SHUFFLE_MERGE join hint, avoids that. A struct of the
 * fields other than `inline`, in their order, or a variant object casts to a FILE of unknown
 * mode; the value must have a uri. The keys of a variant object name the FILE fields
 * case-insensitively, unlike a cast to a struct: the names of the FILE fields are fixed, so a key
 * such as `URI` can only mean `uri`, and the JSON of file references that other systems write
 * does not always use their case. A FILE of any mode can be written to a FILE EXTERNAL column of
 * a table, as the file is external to the table that stores it. A table that accepts any schema
 * is an exception: Spark does not match an INSERT, a DataFrameWriter or DataFrameWriterV2 write,
 * or a streaming write started with DataStreamWriter to such a table against the table's columns,
 * so the write must carry FILE EXTERNAL, and one that carries a FILE of another mode fails with
 * FILE_TYPE_UNKNOWN_WRITE.
 *
 * `TO_FILE(path)` makes a FILE from the path of a file: the `uri` is the path as it is given, and
 * the `size` and the `checksum` (`ETAG`, when the file system reports one) are looked up through
 * the Hadoop file system of the path when the expression is evaluated. It fails with
 * `TO_FILE_ERROR` or `TO_FILE_AUTHORIZATION_ERROR`, and `TRY_TO_FILE` returns NULL instead for a
 * missing file, a refused lookup, a directory or an invalid path.
 *
 * @param mode
 *   the mode for this FileType column
 * @since 4.4.0
 */
@Unstable
case class FileType(mode: FileTypeMode = FileTypeMode.UNKNOWN) extends DataType {

  override def defaultSize: Int = FileType.asStruct.defaultSize

  override def typeName: String = mode match {
    case FileTypeMode.EXTERNAL => "file external"
    case _ => "file"
  }

  // The JSON form carries the mode, as `"file external"` or `"file unknown"`. `StructField` writes
  // an external file as the plain `"file"`.
  override private[sql] def jsonValue: JValue =
    JString(s"file ${mode.name.toLowerCase(Locale.ROOT)}")

  /**
   * `acceptsType` ignores mode, so an expression that declares `inputTypes = Seq(FileType())`
   * accepts FileType(EXTERNAL) as well. `sameType` / `equals` still distinguish modes.
   */
  override private[sql] def acceptsType(other: DataType): Boolean = other.isInstanceOf[FileType]

  private[spark] override def asNullable: FileType = this
}

/**
 * @since 4.4.0
 */
@Unstable
object FileType {

  /** Creates an external FileType. */
  def external: FileType = FileType(FileTypeMode.EXTERNAL)

  /** Field index for the uri field. */
  val URI_INDEX = 0

  /** Field index for the offset field. */
  val OFFSET_INDEX = 1

  /** Field index for the size field. */
  val SIZE_INDEX = 2

  /** Field index for the content_type field. */
  val CONTENT_TYPE_INDEX = 3

  /** Field index for the checksum field. */
  val CHECKSUM_INDEX = 4

  /** Field index for the inline field. */
  val INLINE_INDEX = 5

  /**
   * The struct fields that define the physical layout of FileType. Positional consumers (the
   * `*_INDEX` constants) depend on this order; do not reorder without updating every layer.
   * `inline` is not exposed as a user-facing field: FileRef has no getter for it, but the
   * canonical JSON form of a value includes it.
   */
  val FIELDS: Array[StructField] = Array(
    StructField("uri", StringType, nullable = true),
    StructField("offset", LongType, nullable = true),
    StructField("size", LongType, nullable = true),
    StructField("content_type", StringType, nullable = true),
    StructField("checksum", StringType, nullable = true),
    StructField("inline", BinaryType, nullable = true))

  /** The user-facing subset of `FIELDS`: everything except `inline`. */
  val PUBLIC_FIELDS: Array[StructField] = FIELDS.take(INLINE_INDEX)

  /** Returns the FileType fields as a StructType, for use in expressions. */
  val asStruct: StructType = StructType(FIELDS)
}
