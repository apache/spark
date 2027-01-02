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

package org.apache.spark.sql.execution.datasources.parquet

import java.lang.reflect.Field

import scala.util.Try
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, FilterFileSystem, FSDataOutputStream, Path, StreamCapabilities}
import org.apache.hadoop.mapreduce._
import org.apache.parquet.crypto.EncryptionPropertiesFactory
import org.apache.parquet.crypto.keytools.PropertiesDrivenCryptoFactory
import org.apache.parquet.hadoop.{ParquetFileWriter, ParquetOutputFormat, ParquetRecordWriter}
import org.apache.parquet.hadoop.util.HadoopPositionOutputStream
import org.apache.parquet.io.PositionOutputStream

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.datasources.OutputWriter
import org.apache.spark.util.Utils

// NOTE: This class is instantiated and used on executor side only, no need to be serializable.
class ParquetOutputWriter(val path: String, context: TaskAttemptContext)
  extends OutputWriter {

  private val recordWriter: RecordWriter[Void, InternalRow] = {
    val file = new ParquetOutputWriter.OutputTrackingPath(path)
    try {
      new ParquetOutputFormat[InternalRow]() {
        override def getDefaultWorkFile(context: TaskAttemptContext, extension: String): Path = {
          if (ParquetOutputWriter.usesCustomCryptoFactory(context)) new Path(path) else file
        }
      }.getRecordWriter(context)
    } catch {
      case t: Throwable => Utils.tryWithSafeFinally(throw t)(file.releaseOutput())
    }
  }

  override def write(row: InternalRow): Unit = recordWriter.write(null, row)

  override def close(): Unit = Utils.tryWithSafeFinally(recordWriter.close(context)) {
    ParquetOutputWriter.closeAbortedOutputStream(recordWriter)
  }
}

private object ParquetOutputWriter extends Logging {
  private def accessible(field: Field): Field = {
    field.setAccessible(true)
    field
  }

  private lazy val fields: Option[(Field, Field, Field, Field, Field)] = Try {
    val internalWriter =
      accessible(classOf[ParquetRecordWriter[_]].getDeclaredField("internalWriter"))
    (internalWriter,
      accessible(internalWriter.getType.getDeclaredField("parquetFileWriter")),
      accessible(classOf[ParquetFileWriter].getDeclaredField("aborted")),
      accessible(classOf[ParquetFileWriter].getDeclaredField("out")),
      accessible(classOf[HadoopPositionOutputStream].getDeclaredField("wrapped")))
  }.toOption

  /**
   * Since parquet-java 1.17.0, `ParquetFileWriter.close()` leaves its output stream open once the
   * writer is aborted, e.g. after a write fails. Abort the stream here instead, or close it if it
   * cannot be aborted.
   */
  def closeAbortedOutputStream(recordWriter: RecordWriter[Void, InternalRow]): Unit = {
    fields.foreach {
      case (internalWriterField, fileWriterField, abortedField, outField, wrappedField) =>
        val fileWriter = fileWriterField.get(internalWriterField.get(recordWriter))
        if (abortedField.getBoolean(fileWriter)) {
          try {
            val out = outField.get(fileWriter).asInstanceOf[PositionOutputStream]
            val wrapped = wrappedField.get(out).asInstanceOf[FSDataOutputStream]
            if (wrapped.hasCapability(StreamCapabilities.ABORTABLE_STREAM)) {
              wrapped.abort()
            } else {
              out.close()
            }
          } catch {
            case NonFatal(e) =>
              logWarning(log"Failed to close the output stream of an aborted Parquet writer", e)
          }
        }
    }
  }

  /**
   * parquet-java also gives the output path to the crypto factory, and a user-defined factory may
   * depend on the actual file system of the path.
   */
  private def usesCustomCryptoFactory(context: TaskAttemptContext): Boolean = {
    val factory =
      context.getConfiguration.get(EncryptionPropertiesFactory.CRYPTO_FACTORY_CLASS_PROPERTY_NAME)
    factory != null && factory != classOf[PropertiesDrivenCryptoFactory].getName
  }

  /**
   * A path that keeps the last output stream created through it, since parquet-java neither closes
   * nor exposes the stream when it fails to create a record writer.
   */
  private class OutputTrackingPath(path: String) extends Path(path) {
    private var out: Option[FSDataOutputStream] = None

    def releaseOutput(): Unit = out.foreach { stream =>
      if (stream.hasCapability(StreamCapabilities.ABORTABLE_STREAM)) {
        stream.abort()
      } else {
        stream.close()
      }
    }

    override def getFileSystem(conf: Configuration): FileSystem = {
      new FilterFileSystem(super.getFileSystem(conf)) {
        override def create(
            f: Path,
            overwrite: Boolean,
            bufferSize: Int,
            replication: Short,
            blockSize: Long): FSDataOutputStream = {
          // `f` may be this path, and a file system may keep its path after the stream is closed.
          val stream = fs.create(new Path(f.toUri), overwrite, bufferSize, replication, blockSize)
          out = Some(stream)
          stream
        }
      }
    }
  }
}
