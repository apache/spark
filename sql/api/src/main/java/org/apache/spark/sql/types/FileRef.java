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

package org.apache.spark.sql.types;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.InputStream;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.StringJoiner;

import javax.annotation.Nullable;

import org.apache.spark.annotation.Unstable;
import org.apache.spark.sql.errors.DataTypeErrors;
import org.apache.spark.sql.internal.FileRefStorageProvider;

/**
 * The external value of the {@link FileType FILE} data type: a reference to a file, with metadata
 * describing it. This is what a FILE value is in a {@code Row}, in {@code collect()} results and
 * in the arguments and results of JVM UDFs.
 *
 * <p>Every field is nullable, as in the Parquet FILE logical type. A reference names the bytes it
 * refers to through {@link #uri}, and {@link #offset} and {@link #size} select the byte range
 * {@code [offset, offset + size)} of it. The Parquet FILE type also allows the bytes to be stored
 * inline in the value. A FileRef carries those inline bytes, so that a value converts to a FileRef
 * and back without loss, but its API has no constructor or getter for them. The canonical JSON
 * form of a value, as shown by {@code Dataset.show()}, includes them.
 *
 * <p>{@link #open()} and {@link #asLocalFile()} read the bytes of a value, and
 * {@link #fromBytes(byte[], String)} and {@link #fromLocalFile(File, String)} write a file and
 * return a reference to it, so that a UDF reads and produces files without a storage client of
 * its own. They go through the Hadoop FileSystem configured for the path. A Scala or Java UDF
 * whose arguments or result hold a FILE uses the Hadoop configuration of the session that
 * analyzed the query, while its function runs. Elsewhere on the driver they use the active
 * session's configuration; elsewhere, such as in a task that calls a UDF without FILE arguments
 * or results or a typed Dataset function, they use the Spark and SQL settings that propagate to
 * the task. They work in the JVMs that run Spark SQL, its drivers and
 * executors, and fail with {@code FILE_TYPE_STORAGE_UNAVAILABLE} elsewhere, such as in a Spark
 * Connect client, except for {@link #open()} of a value that carries its bytes inline.
 *
 * <p>A FileRef is a value: two FileRefs are equal when all their fields are equal. This is
 * unrelated to the FILE type in SQL, which defines no equality.
 *
 * @since 4.5.0
 */
@Unstable
public final class FileRef implements Serializable {
  private static final long serialVersionUID = 1L;

  @Nullable private final String uri;
  @Nullable private final Long offset;
  @Nullable private final Long size;
  @Nullable private final String contentType;
  @Nullable private final String checksum;
  @Nullable private final byte[] inline;

  /**
   * Creates a FileRef.
   *
   * @param uri the opaque URI of the referenced file, which may be absolute or relative
   * @param offset the start of the referenced byte range
   * @param size the length of the referenced byte range
   * @param contentType the MIME/content type of the referenced bytes
   * @param checksum an algorithm-tagged integrity token for the referenced bytes, such as
   *     {@code "MD5:<digest>"}
   */
  public FileRef(
      @Nullable String uri,
      @Nullable Long offset,
      @Nullable Long size,
      @Nullable String contentType,
      @Nullable String checksum) {
    this(uri, offset, size, contentType, checksum, null);
  }

  /** Creates a FileRef that also carries the referenced bytes inline. Internal to Spark. */
  FileRef(
      @Nullable String uri,
      @Nullable Long offset,
      @Nullable Long size,
      @Nullable String contentType,
      @Nullable String checksum,
      @Nullable byte[] inline) {
    this.uri = uri;
    this.offset = offset;
    this.size = size;
    this.contentType = contentType;
    this.checksum = checksum;
    this.inline = inline;
  }

  /** Returns the URI of the referenced file, or null if it is not set. */
  @Nullable
  public String uri() {
    return uri;
  }

  /** Returns the start of the referenced byte range, or null if it is not set. */
  @Nullable
  public Long offset() {
    return offset;
  }

  /** Returns the length of the referenced byte range, or null if it is not set. */
  @Nullable
  public Long size() {
    return size;
  }

  /** Returns the MIME/content type of the referenced bytes, or null if it is not set. */
  @Nullable
  public String contentType() {
    return contentType;
  }

  /**
   * Returns the algorithm-tagged integrity token of the referenced bytes, such as
   * {@code "MD5:<digest>"}, or null if it is not set.
   */
  @Nullable
  public String checksum() {
    return checksum;
  }

  /**
   * Returns a stream of the referenced bytes. The bytes are the ones a cast of the value to BINARY
   * reads: the inline bytes when the value carries them, otherwise the bytes in
   * {@code [offset, offset + size)} of the file at {@link #uri}, or the whole file when neither
   * {@code offset} nor {@code size} is set. Unlike a cast, the bytes are streamed, so the bound of
   * {@code spark.sql.fileType.maxBytesToRead} does not apply.
   *
   * <p>The caller closes the stream. An invalid value or a file that cannot be opened fails with
   * a {@code LOAD_FILE_ERROR}, as a cast does; so does a file that ends before the range, or before
   * the length it had when a whole-file stream was opened.
   */
  public InputStream open() {
    if (inline != null) {
      return new ByteArrayInputStream(inline);
    }
    return storage("open").open(this);
  }

  /**
   * Returns a local file with the referenced bytes, the ones {@link #open()} returns. The file is a
   * copy owned by Spark. Callers may read it but must not modify or delete it. The file is deleted
   * when the task that called this method completes, or, outside a task, when the JVM exits. Do not
   * use it after that.
   *
   * <p>Fails as {@link #open()} does. A failure to create or write the local copy, such as a full
   * local disk, throws an {@link java.io.UncheckedIOException}.
   */
  public File asLocalFile() {
    return storage("asLocalFile").asLocalFile(this);
  }

  /**
   * Writes {@code bytes} to a new file at {@code destinationPath} and returns a reference to it.
   * The content type is inferred from the bytes and the name of the path, and is not set when it
   * cannot be inferred.
   *
   * @param bytes the content of the file
   * @param destinationPath the path of the file to write, which must not exist
   * @see #fromBytes(byte[], String, String)
   */
  public static FileRef fromBytes(byte[] bytes, String destinationPath) {
    return fromBytes(bytes, destinationPath, null);
  }

  /**
   * Writes {@code bytes} to a new file at {@code destinationPath} and returns a reference to it.
   *
   * <p>Where the file system checks for an existing file and creates the new one in one atomic
   * step, as the Hadoop FileSystem specification expects and HDFS does, an existing file is never
   * overwritten: the call fails with {@code FILE_TYPE_WRITE_ERROR.DESTINATION_EXISTS} and leaves it
   * as it is. An object store that publishes a file only when its write completes, such as S3A,
   * can let two calls that write one destination at the same time both succeed, and the file of
   * the one that finishes later then replaces the other's. Whether such a store detects an existing
   * file at all depends on its connector and settings. The reference has
   * {@code destinationPath} as its {@code uri}, the length of the file as its {@code size}, the
   * object-store etag of the file, when the file system reports one, as its {@code checksum}, and
   * {@code contentType} as its content type.
   *
   * <p>A write is not idempotent, also when the existing file holds the same bytes. Spark can
   * evaluate a UDF that writes more than once for the same row: after a task retry, in a
   * speculative attempt, when a stage is recomputed, when a streaming micro-batch is replayed, for
   * a second action on a Dataset that is not cached, and for the sampling job of a global sort or
   * a range repartition, which runs before the stage that uses its result. A later call for a
   * destination that an earlier call wrote then fails with
   * {@code FILE_TYPE_WRITE_ERROR.DESTINATION_EXISTS} where the file system detects the existing
   * file. Callers should therefore pick a destination that is unique per evaluation, for example
   * one that includes the task attempt, or handle that error.
   *
   * @param bytes the content of the file
   * @param destinationPath the path of the file to write, which must not exist
   * @param contentType the MIME/content type of the bytes, inferred when null
   */
  public static FileRef fromBytes(
      byte[] bytes,
      String destinationPath,
      @Nullable String contentType) {
    Objects.requireNonNull(bytes, "bytes");
    return storage("fromBytes").fromBytes(bytes, destinationPath, contentType);
  }

  /**
   * Copies {@code localFile} to a new file at {@code destinationPath} and returns a reference to
   * it. The content type is inferred from the first bytes of the file and the name of the path,
   * and is not set when it cannot be inferred.
   *
   * @param localFile the local file to copy
   * @param destinationPath the path of the file to write, which must not exist
   * @see #fromLocalFile(File, String, String)
   */
  public static FileRef fromLocalFile(File localFile, String destinationPath) {
    return fromLocalFile(localFile, destinationPath, null);
  }

  /**
   * Copies {@code localFile} to a new file at {@code destinationPath} and returns a reference to
   * it, as {@link #fromBytes(byte[], String, String)} does for bytes, including that a write is
   * not idempotent: a UDF that calls it again for the same row fails with
   * {@code FILE_TYPE_WRITE_ERROR.DESTINATION_EXISTS} where the file system detects the file.
   *
   * @param localFile the local file to copy
   * @param destinationPath the path of the file to write, which must not exist
   * @param contentType the MIME/content type of the file, inferred when null
   */
  public static FileRef fromLocalFile(
      File localFile,
      String destinationPath,
      @Nullable String contentType) {
    Objects.requireNonNull(localFile, "localFile");
    return storage("fromLocalFile").fromLocalFile(localFile, destinationPath, contentType);
  }

  // The storage, or an error naming `method` when this JVM has none.
  private static FileRefStorageProvider storage(String method) {
    FileRefStorageProvider provider = StorageHolder.PROVIDER;
    if (provider == null) {
      throw DataTypeErrors.fileRefStorageUnavailableError(method);
    }
    return provider;
  }

  // Loaded once, when a method first needs it.
  private static final class StorageHolder {
    @Nullable static final FileRefStorageProvider PROVIDER = load();

    @Nullable
    private static FileRefStorageProvider load() {
      Iterator<FileRefStorageProvider> providers =
          ServiceLoader.load(FileRefStorageProvider.class, FileRef.class.getClassLoader())
              .iterator();
      return providers.hasNext() ? providers.next() : null;
    }
  }

  /** Returns the referenced bytes stored inline, or null. Internal to Spark. */
  @Nullable
  byte[] inline() {
    return inline;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof FileRef that)) return false;
    return Objects.equals(uri, that.uri)
        && Objects.equals(offset, that.offset)
        && Objects.equals(size, that.size)
        && Objects.equals(contentType, that.contentType)
        && Objects.equals(checksum, that.checksum)
        && Arrays.equals(inline, that.inline);
  }

  @Override
  public int hashCode() {
    return Objects.hash(uri, offset, size, contentType, checksum, Arrays.hashCode(inline));
  }

  /** Returns the fields that are set, without the inline bytes. */
  @Override
  public String toString() {
    StringJoiner fields = new StringJoiner(", ", "FileRef{", "}");
    if (uri != null) fields.add("uri='" + uri + "'");
    if (offset != null) fields.add("offset=" + offset);
    if (size != null) fields.add("size=" + size);
    if (contentType != null) fields.add("contentType='" + contentType + "'");
    if (checksum != null) fields.add("checksum='" + checksum + "'");
    if (inline != null) fields.add("inline=<" + inline.length + " bytes>");
    return fields.toString();
  }
}
