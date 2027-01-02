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

package org.apache.spark.sql.s3

import java.time.Instant
import java.util

import scala.collection.immutable.SortedMap
import scala.jdk.CollectionConverters._

import org.json4s.{DefaultFormats, Formats}
import org.json4s.jackson.Serialization
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model._

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table, TableCapability, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.read.streaming.{MicroBatchStream, Offset, ReadLimit, SupportsAdmissionControl}
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.UTF8String

/**
 * Streams the parts of in-progress S3 multipart uploads, one row per part, with the GetPart API:
 * {{{
 *   spark.readStream.format("s3-multipart").load("s3://bucket/prefix")
 * }}}
 */
class S3MultipartSourceProvider extends TableProvider with DataSourceRegister {
  import S3MultipartSource.schema

  override def shortName(): String = "s3-multipart"

  override def inferSchema(options: CaseInsensitiveStringMap): StructType = schema

  override def getTable(
      tableSchema: StructType,
      partitioning: Array[Transform],
      properties: util.Map[String, String]): Table = new Table with SupportsRead {
    override def name(): String = shortName()
    override def schema(): StructType = tableSchema
    override def capabilities(): util.Set[TableCapability] =
      util.EnumSet.of(TableCapability.MICRO_BATCH_READ)
    override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = () => new Scan {
      override def readSchema(): StructType = tableSchema
      override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream = {
        options.getOrDefault("path", "") match {
          case S3MultipartSource.Location(bucket, prefix) => new S3MultipartStream(bucket, prefix)
          case path => throw new IllegalArgumentException(
            s"The s3-multipart source needs a path like s3://bucket/prefix, but got: '$path'")
        }
      }
    }
  }
}

private[s3] object S3MultipartSource {
  val schema: StructType =
    StructType.fromDDL("key STRING, uploadId STRING, partNumber INT, content BINARY")

  /** Bucket and key prefix. Not parsed as a URI, because a key can hold any character. */
  val Location = "(?s)s3a?://([^/]+)/?(.*)".r

  /** GetPart does not serve uploads initiated before this time, but S3 still lists them. */
  val GetPartEpoch: Instant = Instant.parse("2026-11-29T00:00:00Z")

  /** Replaced in tests. */
  @volatile var newClient: () => S3Client = () => S3Client.create()
  lazy val client: S3Client = newClient()
}

/** Parts 1 to `parts` of the upload have been read. */
private[s3] case class Upload(key: String, parts: Int)

/** Read progress of the uploads being followed, by upload ID. */
private[s3] case class S3MultipartOffset(uploads: SortedMap[String, Upload]) extends Offset {
  override def json(): String = Serialization.write(uploads)(DefaultFormats)
}

private[s3] case class S3Part(bucket: String, key: String, uploadId: String, partNumber: Int)
  extends InputPartition {
  def request: GetPartRequest.Builder =
    GetPartRequest.builder().bucket(bucket).key(key).uploadId(uploadId).partNumber(partNumber)
}

private[s3] class S3MultipartStream(bucket: String, prefix: String)
  extends MicroBatchStream with SupportsAdmissionControl {
  import S3MultipartSource.{client, GetPartEpoch}

  override def initialOffset(): Offset = S3MultipartOffset(SortedMap.empty)

  override def deserializeOffset(json: String): Offset = {
    implicit val formats: Formats = DefaultFormats
    S3MultipartOffset(SortedMap.from(Serialization.read[Map[String, Upload]](json)))
  }

  override def latestOffset(): Offset = throw new UnsupportedOperationException

  override def latestOffset(start: Offset, limit: ReadLimit): Offset = {
    val open = client
      .listMultipartUploadsPaginator(
        ListMultipartUploadsRequest.builder().bucket(bucket).prefix(prefix).build())
      .uploads().asScala.filterNot(_.initiated.isBefore(GetPartEpoch))
      .map(u => u.uploadId -> Upload(u.key, 0)).toMap
    val followed = open ++ start.asInstanceOf[S3MultipartOffset].uploads
    S3MultipartOffset(followed.to(SortedMap).flatMap { case (id, upload) =>
      // Only the contiguous run of parts is readable in order.
      val parts = Iterator.from(upload.parts + 1).takeWhile(readable(id, upload)).size
      // An upload that has ended and has no unread parts is dropped.
      Option.when(open.contains(id) || parts > 0)(id -> upload.copy(parts = upload.parts + parts))
    })
  }

  /** Tells which of the unread part numbers of an upload exist. */
  private def readable(id: String, upload: Upload): Int => Boolean = {
    val request = ListPartsRequest.builder()
      .bucket(bucket).key(upload.key).uploadId(id).partNumberMarker(upload.parts).build()
    try {
      client.listPartsPaginator(request).parts().asScala.map(_.partNumber.toInt).toSet
    } catch {
      // The upload has ended. GetPart still serves the parts of a completed upload.
      case _: NoSuchUploadException => partNumber =>
        try {
          client.getPartAsBytes(
            S3Part(bucket, upload.key, id, partNumber).request.range("bytes=0-0").build())
          true
        } catch {
          case _: NoSuchPartException | _: NoSuchUploadException => false
          // An empty part has no byte to return.
          case e: S3Exception if e.statusCode == 416 => true
        }
    }
  }

  override def planInputPartitions(start: Offset, end: Offset): Array[InputPartition] = {
    val read = start.asInstanceOf[S3MultipartOffset].uploads
    end.asInstanceOf[S3MultipartOffset].uploads.toArray.flatMap { case (id, upload) =>
      (read.get(id).fold(0)(_.parts) + 1 to upload.parts).map(S3Part(bucket, upload.key, id, _))
    }
  }

  override def createReaderFactory(): PartitionReaderFactory = S3PartReaderFactory

  override def commit(end: Offset): Unit = {}

  override def stop(): Unit = {}
}

private[s3] object S3PartReaderFactory extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val part = partition.asInstanceOf[S3Part]
    new PartitionReader[InternalRow] {
      // Empty if the upload was aborted after the batch was planned.
      private val rows = try {
        Iterator.single(InternalRow(
          UTF8String.fromString(part.key),
          UTF8String.fromString(part.uploadId),
          part.partNumber,
          S3MultipartSource.client.getPartAsBytes(part.request.build()).asByteArray()))
      } catch {
        case _: NoSuchUploadException => Iterator.empty
      }
      private var row: InternalRow = _

      override def next(): Boolean = rows.hasNext && { row = rows.next(); true }

      override def get(): InternalRow = row

      override def close(): Unit = {}
    }
  }
}
