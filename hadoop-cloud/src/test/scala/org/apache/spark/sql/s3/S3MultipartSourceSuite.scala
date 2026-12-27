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

import java.util.Collections

import scala.collection.concurrent.TrieMap
import scala.jdk.CollectionConverters._

import software.amazon.awssdk.core.ResponseBytes
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model._

import org.apache.spark.sql.connector.catalog.SupportsRead
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class S3MultipartSourceSuite extends StreamTest {
  import testImplicits._

  /**
   * Tests cannot reach S3, so this stands in for it: one upload, as S3 serves it, and one that is
   * too old for GetPart.
   */
  private object FakeS3 extends S3Client {
    val parts = TrieMap.empty[Int, String]
    @volatile var open = true

    override def serviceName(): String = "s3"
    override def close(): Unit = {}

    override def listMultipartUploads(
        request: ListMultipartUploadsRequest): ListMultipartUploadsResponse = {
      val upload = MultipartUpload.builder().key("key").uploadId("id")
        .initiated(S3MultipartSource.GetPartEpoch).build()
      val old = upload.toBuilder.uploadId("old")
        .initiated(S3MultipartSource.GetPartEpoch.minusSeconds(1)).build()
      ListMultipartUploadsResponse.builder()
        .uploads((old +: Option.when(open)(upload).toSeq).asJava).build()
    }

    override def listParts(request: ListPartsRequest): ListPartsResponse = {
      if (!open) throw NoSuchUploadException.builder().build()
      val listed = parts.keys.filter(_ > request.partNumberMarker).toSeq.sorted
      ListPartsResponse.builder()
        .parts(listed.map(Part.builder().partNumber(_).build()).asJava).build()
    }

    override def getPartAsBytes(request: GetPartRequest): ResponseBytes[GetPartResponse] = {
      val content = parts.getOrElse(request.partNumber, throw NoSuchPartException.builder().build())
      ResponseBytes.fromByteArray(GetPartResponse.builder().build(), content.getBytes)
    }
  }

  test("parts are read in order while the upload is in progress and after it completes") {
    S3MultipartSource.newClient = () => FakeS3
    val parts = spark.readStream.format("s3-multipart").load("s3://bucket/prefix")
      .selectExpr("partNumber", "cast(content as string)")

    def upload(added: (Int, String)*): AssertOnQuery = Execute { query =>
      FakeS3.parts ++= added
      query.processAllAvailable()
    }

    testStream(parts)(
      upload(1 -> "a", 3 -> "c"),
      CheckAnswer((1, "a")),
      upload(2 -> "b"),
      CheckAnswer((1, "a"), (2, "b"), (3, "c")),
      StopStream,
      StartStream(),
      Execute { query =>
        FakeS3.parts += 4 -> "d"
        FakeS3.open = false
        query.processAllAvailable()
      },
      CheckAnswer((1, "a"), (2, "b"), (3, "c"), (4, "d")))
  }

  test("the path is split into a bucket and a key prefix") {
    def split(path: String): Option[List[String]] = S3MultipartSource.Location.unapplySeq(path)

    assert(split("s3://my_bucket/a b/%20/") === Some(List("my_bucket", "a b/%20/")))
    assert(split("s3://bucket") === Some(List("bucket", "")))
    assert(split("/local/path") === None)

    val scan = new S3MultipartSourceProvider()
      .getTable(S3MultipartSource.schema, Array.empty, Collections.emptyMap())
      .asInstanceOf[SupportsRead].newScanBuilder(CaseInsensitiveStringMap.empty()).build()
    val error = intercept[IllegalArgumentException](scan.toMicroBatchStream("checkpoint"))
    assert(error.getMessage.contains("s3://bucket/prefix"))
  }
}
