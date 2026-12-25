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

import java.io.{ByteArrayInputStream, File, InputStream, IOException, OutputStream, UncheckedIOException}
import java.nio.file.{AccessDeniedException, Files}

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileAlreadyExistsException
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.{SparkConf, SparkContext, SparkEnv, TaskContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.types.ops.FileTypeOps
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.{FileRefStorageProvider, SQLConf}
import org.apache.spark.sql.types.FileRef
import org.apache.spark.util.{SerializableConfiguration, Utils}

/**
 * The storage of the I/O methods of [[FileRef]], registered for `java.util.ServiceLoader`. It reads
 * the bytes of a value as [[FileContentReader]] decides, and reads and writes files through the
 * Hadoop FileSystem, with the configuration that [[FileRefStorageScope]] gives.
 */
class HadoopFileRefStorageProvider extends FileRefStorageProvider {
  import HadoopFileRefStorageProvider._

  override def open(file: FileRef): InputStream = {
    FileContentReader.resolve(FileTypeOps.fromFileRef(file)) match {
      case FileContentSource.Inline(bytes) => new ByteArrayInputStream(bytes)
      case FileContentSource.Located(uri, request) => storage().openFileContent(uri, request)
    }
  }

  override def asLocalFile(file: FileRef): File = {
    val source = FileContentReader.resolve(FileTypeOps.fromFileRef(file))
    val target = createLocalFile(file.uri)
    try {
      source match {
        case FileContentSource.Inline(bytes) =>
          try Files.write(target.toPath, bytes) catch {
            case e: IOException => throw new UncheckedIOException(e)
          }
        case FileContentSource.Located(uri, request) =>
          Utils.tryWithResource(storage().openFileContent(uri, request)) { in =>
            copyToLocal(in, uri, target)
          }
      }
      target
    } catch {
      case e: Throwable =>
        target.delete()
        throw e
    }
  }

  override def fromBytes(
      bytes: Array[Byte],
      destinationPath: String,
      contentType: String): FileRef = {
    write(destinationPath, contentType, () => bytes.take(HEADER_SIZE))(_.write(bytes))
  }

  override def fromLocalFile(
      localFile: File,
      destinationPath: String,
      contentType: String): FileRef = {
    checkDestinationPath(destinationPath)
    if (!localFile.isFile) {
      throw QueryExecutionErrors.fileRefInvalidLocalFileError(destinationPath, localFile.getPath)
    }
    val header = readHeader(localFile, destinationPath)
    write(destinationPath, contentType, () => header) { out =>
      Files.copy(localFile.toPath, out)
    }
  }

  // Writes a new file put-if-absent, as FileStorageInterface.writeFile describes, and infers the
  // content type of it from `header`, its first bytes, and the name of the path when `contentType`
  // is null.
  private def write(
      path: String,
      contentType: String,
      header: () => Array[Byte])(body: OutputStream => Unit): FileRef = {
    checkDestinationPath(path)
    val metadata = try storage().writeFile(path, overwrite = false)(body) catch {
      case e @ (_: FileAlreadyExistsException | _: java.nio.file.FileAlreadyExistsException) =>
        throw QueryExecutionErrors.fileRefDestinationExistsError(path, e)
      case e @ (_: AccessDeniedException | _: AccessControlException) =>
        throw QueryExecutionErrors.fileRefWriteUnauthorizedError(path, e)
      case e: IllegalArgumentException =>
        throw QueryExecutionErrors.fileRefInvalidDestinationPathError(path, e.getMessage)
      case NonFatal(e) =>
        throw QueryExecutionErrors.fileRefFailedToWriteError(path, e)
    }
    val resolvedType = Option(contentType).orElse(ContentTypes.infer(header(), Some(path)))
    new FileRef(
      path,
      null,
      java.lang.Long.valueOf(metadata.size),
      resolvedType.orNull,
      metadata.checksum.orNull)
  }

  private def storage(): FileStorageInterface =
    FileStorageInterface.get(SQLConf.get, FileRefStorageScope.hadoopConf())
}

private object HadoopFileRefStorageProvider {

  // The number of bytes at the start of a file that the content type is inferred from.
  private val HEADER_SIZE = 512

  // The size of the chunks that a local copy of a stored file is written in.
  private val COPY_CHUNK_SIZE = 8192

  // Copies `in` to `target`. A failure to read `in` is a failed read of `uri`, which keeps the
  // error condition of the read. A failure to write the local copy is an UncheckedIOException, as
  // for inline bytes, so that a full local disk is not reported as a failure of the source.
  private def copyToLocal(in: InputStream, uri: String, target: File): Unit = {
    val chunk = new Array[Byte](COPY_CHUNK_SIZE)
    try {
      Utils.tryWithResource(Files.newOutputStream(target.toPath)) { out =>
        var count = readChunk(in, chunk, uri)
        while (count >= 0) {
          out.write(chunk, 0, count)
          count = readChunk(in, chunk, uri)
        }
      }
    } catch {
      case e: IOException => throw new UncheckedIOException(e)
    }
  }

  private def readChunk(in: InputStream, chunk: Array[Byte], uri: String): Int = {
    try in.read(chunk) catch {
      case e: IOException => throw QueryExecutionErrors.loadFileContentFailedToReadError(uri, e)
    }
  }

  private def checkDestinationPath(path: String): Unit = {
    if (path == null || path.isEmpty) {
      throw QueryExecutionErrors.fileRefInvalidDestinationPathError(
        String.valueOf(path), "The path is empty")
    }
  }

  private def readHeader(file: File, destinationPath: String): Array[Byte] = {
    try {
      Utils.tryWithResource(Files.newInputStream(file.toPath))(_.readNBytes(HEADER_SIZE))
    } catch {
      case e: IOException =>
        throw QueryExecutionErrors.fileRefInvalidLocalFileError(
          destinationPath, file.getPath, e)
    }
  }

  // The directory of the local files of this JVM, deleted when it exits. It is under a local
  // directory of Spark, which on an executor is one of the directories of the application.
  // Visible to the tests, which make it read-only to fail the creation of a local file.
  private[fileref] lazy val localDir: File = {
    val conf = Option(SparkEnv.get).map(_.conf).getOrElse(new SparkConf(false))
    Utils.createTempDir(Utils.getLocalDir(conf), "fileref")
  }

  // A new empty local file, which is deleted when the task completes, or with `localDir` outside a
  // task. It keeps the extension of the file that `uri` names, for a reader that goes by it.
  private def createLocalFile(uri: String): File = {
    val name = Option(uri).map(u => u.substring(u.lastIndexOf('/') + 1)).getOrElse("")
    val extension = name.substring(name.lastIndexOf('.') + 1)
    val suffix = if (name.contains('.') && extension.matches("[A-Za-z0-9]{1,16}")) {
      "." + extension
    } else {
      ""
    }
    try {
      Files.createDirectories(localDir.toPath)
      val file = File.createTempFile("fileref-", suffix, localDir)
      Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit](_ => file.delete()))
      file
    } catch {
      case e: IOException => throw new UncheckedIOException(e)
    }
  }
}

/**
 * The Hadoop configuration that the I/O methods of a [[FileRef]] use, which is the one of the
 * session:
 *   - in a UDF whose arguments or result hold a FILE, the one that the analyzer gave the UDF, see
 *     the rule `BindFileTypeHadoopConf`. The UDF makes it the configuration of the thread while it
 *     calls the function.
 *   - otherwise on the driver, the one of the active session.
 *   - otherwise in a task, as in a UDF without a FILE, the one that is made from the Spark and SQL
 *     settings that propagate to the task, whose keys begin with `spark`.
 */
object FileRefStorageScope {

  private val bound = new ThreadLocal[Configuration]

  /**
   * Makes `conf` the configuration of the calling thread, and returns the previous one, or null,
   * for [[exit]]. Called by the generated code of a UDF.
   */
  def enter(conf: Broadcast[SerializableConfiguration]): Configuration = {
    val previous = bound.get()
    bound.set(conf.value.value)
    previous
  }

  /** Restores the configuration that [[enter]] returned. */
  def exit(previous: Configuration): Unit = {
    if (previous == null) bound.remove() else bound.set(previous)
  }

  def withHadoopConf[T](conf: Broadcast[SerializableConfiguration])(body: => T): T = {
    val previous = enter(conf)
    try body finally exit(previous)
  }

  /** The configuration for an I/O method of a FileRef called by this thread. */
  def hadoopConf(): Configuration = {
    Option(bound.get()).getOrElse {
      SparkContext.getActive match {
        case Some(sc) if TaskContext.get() == null =>
          // As the session state makes it.
          val conf = new Configuration(sc.hadoopConfiguration)
          SQLConf.get.getAllConfs.foreach { case (k, v) => if (v ne null) conf.set(k, v) }
          conf
        case _ => LoadFileContent.fallbackHadoopConf()
      }
    }
  }
}
