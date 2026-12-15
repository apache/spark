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
package org.apache.spark.sql

import scala.beans.BeanProperty
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.connect.test.{QueryTest, RemoteSparkSession}
import org.apache.spark.sql.types._

case class FileRecord(id: Int, file: FileRef, files: Seq[FileRef])

class FileBean extends Serializable {
  @BeanProperty var id: Int = _
  @BeanProperty var file: FileRef = _
}

/**
 * Tests for FILE values in the Scala Spark Connect client: results collected from the server and
 * local data sent to it. It mirrors the value cases of the classic `FileTypeDatasetSuite`.
 */
class FileTypeClientE2ESuite extends QueryTest with RemoteSparkSession {

  private val f1 =
    new FileRef("s3://bucket/dir/doc.pdf", 10L, 2048L, "application/pdf", "MD5:abc")
  private val f2 = new FileRef("/data/b.txt", null, null, null, null)

  // The server process may not see Utils.isTesting, so the flag is set explicitly.
  private val fileTypeEnabled = "spark.sql.fileType.enabled"

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.set(fileTypeEnabled, "true")
  }

  private def checkFlagOff(f: => Unit): Unit = {
    withSQLConf(fileTypeEnabled -> "false") {
      checkError(
        exception = intercept[AnalysisException](f),
        condition = "UNSUPPORTED_FILE_TYPE",
        sqlState = Some("0A000"))
    }
  }

  test("a Dataset of FileRef") {
    import testImplicits._
    val ds = Seq(f1, f2, null).toDS()
    assert(ds.schema === new StructType().add("value", FileType(), nullable = true))
    assert(ds.collect().toSeq === Seq(f1, f2, null))
    assert(ds.filter($"value.uri" === f2.uri).collect().toSeq === Seq(f2))
    assert(ds.head(2).toSeq === Seq(f1, f2))
    assert(ds.limit(1).collect().toSeq === Seq(f1))
    assert(ds.toLocalIterator().asScala.toSeq === Seq(f1, f2, null))
  }

  test("a Dataset of a case class with FileRef fields") {
    import testImplicits._
    val records = Seq(FileRecord(1, f1, Seq(f2)), FileRecord(2, null, Seq(f1, null)))
    val ds = records.toDS()
    assert(ds.schema("file").dataType === FileType())
    assert(ds.collect().toSeq === records)
    assert(ds.filter($"id" === 2).collect().toSeq === records.tail)
    val rows = ds.select($"file", $"files").collect()
    assert(rows.map(_.getFile(0)).toSeq === Seq(f1, null))
    assert(rows.map(_.getSeq[FileRef](1)).toSeq === Seq(Seq(f2), Seq(f1, null)))
    assert(ds.select($"file").as[FileRef].collect().toSeq === Seq(f1, null))
  }

  test("a DataFrame with a FILE EXTERNAL column, read back as FileRef") {
    import testImplicits._
    val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
    val df = spark.createDataFrame(Seq(Row(1, f1), Row(2, f2), Row(3, null)).asJava, schema)
    assert(df.schema === schema)
    checkAnswer(df, Seq(Row(1, f1), Row(2, f2), Row(3, null)))
    assert(df.collect().map(_.getFile(1)).toSeq === Seq(f1, f2, null))
    assert(df.select($"f").as[FileRef].collect().toSeq === Seq(f1, f2, null))
  }

  test("a Dataset of a bean with a FileRef property") {
    val bean = new FileBean
    bean.setId(1)
    bean.setFile(f1)
    val ds = spark.createDataset(Seq(bean).asJava)(Encoders.bean(classOf[FileBean]))
    assert(ds.schema("file").dataType === FileType())
    val back = ds.collect().head
    assert(back.getId() === 1)
    assert(back.getFile() === f1)
  }

  test("FILE values of the server are collected with their mode and fields") {
    val struct = "named_struct('uri', 's3://bucket/dir/doc.pdf', 'offset', 10L, " +
      "'size', 2048L, 'content_type', 'application/pdf', 'checksum', 'MD5:abc')"
    val df = sql(
      s"SELECT 1 AS id, CAST($struct AS FILE) AS f UNION ALL " +
        "SELECT 2, CAST(named_struct('uri', '/data/b.txt', 'offset', CAST(NULL AS BIGINT), " +
        "'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), " +
        "'checksum', CAST(NULL AS STRING)) AS FILE) UNION ALL " +
        "SELECT 3, CAST(NULL AS FILE)")
    assert(df.schema("f").dataType === FileType())
    checkAnswer(df.orderBy("id"), Seq(Row(1, f1), Row(2, f2), Row(3, null)))
    checkAnswer(
      df.orderBy("id").selectExpr("f.uri", "f.size"),
      Seq(Row(f1.uri, 2048L), Row(f2.uri, null), Row(null, null)))
  }

  test("a FILE EXTERNAL column of a table keeps its mode") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, f FILE EXTERNAL)")
      sql(
        "INSERT INTO testcat.t SELECT 1, CAST(named_struct('uri', '/data/b.txt', " +
          "'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), " +
          "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE)")
      val df = spark.table("testcat.t")
      assert(df.schema("f").dataType === FileType.external)
      checkAnswer(df, Row(1, f2))
    }
  }

  test("FILE values nested in a struct, an array and a map") {
    val schema = new StructType()
      .add("s", new StructType().add("f", FileType.external))
      .add("a", ArrayType(FileType.external))
      .add("m", MapType(StringType, FileType()))
    val rows = Seq(
      Row(Row(f1), Seq(f2, null), Map("k" -> f1)),
      Row(null, null, null),
      Row(Row(null), Seq(), Map("k" -> null)))
    val df = spark.createDataFrame(rows.asJava, schema)
    assert(df.schema === schema)
    checkAnswer(df, rows)
  }

  test("show renders a FILE value as its canonical JSON") {
    import testImplicits._
    val df = Seq(FileRecord(1, f2, Seq(f2))).toDF()
    val out = new java.io.ByteArrayOutputStream()
    Console.withOut(out)(df.show(1, truncate = 0))
    val shown = out.toString("UTF-8")
    assert(shown.contains("""|1  |{"uri":"/data/b.txt"}|[{"uri":"/data/b.txt"}]|"""), shown)
    val row = df.head()
    assert(row.getFile(1) === f2)
    assert(row.json.contains("/data/b.txt"), row.json)
  }

  test("several Arrow batches") {
    withSQLConf("spark.sql.execution.arrow.maxRecordsPerBatch" -> "7") {
      val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
      val rows = (0 until 100).map { i =>
        Row(i, if (i % 5 == 0) null else new FileRef(s"/data/$i", i.toLong, null, null, null))
      }
      val df = spark.createDataFrame(rows.asJava, schema)
      checkAnswer(df.orderBy("id"), rows)
      assert(df.orderBy("id").toLocalIterator().asScala.toSeq === rows)
      withSQLConf("spark.sql.execution.arrow.useLargeVarTypes" -> "true") {
        checkAnswer(df.orderBy("id"), rows)
      }
    }
  }

  test("a chunked cached local relation") {
    withSQLConf(
      "spark.sql.session.localRelationCacheThreshold" -> "0",
      "spark.sql.session.localRelationChunkSizeRows" -> "3") {
      val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
      val rows =
        (0 until 20).map(i => Row(i, new FileRef(s"/data/$i", i.toLong, null, null, null)))
      val df = spark.createDataFrame(rows.asJava, schema)
      checkAnswer(df.orderBy("id"), rows)
    }
  }

  test("FILE needs the flag in results and in local data") {
    import testImplicits._
    val schema = new StructType().add("f", FileType.external)
    checkFlagOff(spark.createDataset(Seq(f1)).collect())
    checkFlagOff(spark.createDataFrame(Seq(Row(f1)).asJava, schema).collect())
    checkFlagOff(spark.createDataFrame(Seq.empty[Row].asJava, schema).collect())
    withSQLConf("spark.sql.session.localRelationCacheThreshold" -> "0") {
      checkFlagOff(spark.createDataFrame(Seq(Row(f1)).asJava, schema).collect())
    }
    // The data is accepted again with the flag.
    assert(Seq(f1).toDS().collect().toSeq === Seq(f1))

    // A FILE result needs the flag too. The query cannot use FILE syntax, as the parser rejects
    // it without the flag, so read a table whose FILE value was stored with the flag on.
    withTable("testcat.file_flag") {
      sql("CREATE TABLE testcat.file_flag (f FILE EXTERNAL)")
      sql(
        "INSERT INTO testcat.file_flag SELECT CAST(named_struct('uri', '/data/b.txt', " +
          "'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), " +
          "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE)")
      checkFlagOff(spark.table("testcat.file_flag").collect())
      assert(spark.table("testcat.file_flag").collect().map(_.getFile(0)).toSeq === Seq(f2))
    }
  }

  test("a null FILE can be observed as a metric") {
    // The server sends an observed metric back as a literal: a null FILE stays a typed null.
    val observation = Observation("file_metric")
    val df = sql("SELECT 1 AS id, CAST(NULL AS FILE) AS f")
      .observe(observation, functions.first("f").as("first_file"))
    assert(df.select("id").count() === 1L)
    val metrics = observation.get
    assert(metrics.size === 1)
    assert(metrics("first_file") == null)
  }

  test("a FILE literal is not supported") {
    intercept[UnsupportedOperationException](spark.range(1).select(functions.lit(f1)).collect())
    // The session is still usable.
    assert(spark.range(1).count() === 1L)
  }
}
