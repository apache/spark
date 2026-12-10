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

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import scala.jdk.CollectionConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, FSDataInputStream, FSDataOutputStream, Path}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.ExtendedSQLTest

/**
 * Tests that the tasks of a cluster read the files of a FILE value with the Hadoop configuration
 * of the session. A file system is found by `fs.<scheme>.impl`, which this suite sets only in the
 * Hadoop configuration of the driver, so that an executor that made its configuration itself
 * could not read the file.
 */
@ExtendedSQLTest
class FileTypeContentExecutorSuite extends QueryTest {
  import FileTypeContentExecutorSuite._

  protected var spark: SparkSession = null

  // A new SparkSession that runs in local-cluster mode.
  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder()
      .master("local-cluster[2,1,1024]")
      .appName("testing")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      spark.stop()
      spark = null
    } finally {
      super.afterAll()
    }
  }

  test("the Hadoop configuration of the session reaches the executors") {
    // The driver's Hadoop configuration, which only the session of the query copies to the tasks.
    // scalastyle:off hadoopconfiguration
    val driverHadoopConf = spark.sparkContext.hadoopConfiguration
    // scalastyle:on hadoopconfiguration
    driverHadoopConf.set(s"fs.$SCHEME.impl", classOf[ProxyFileSystem].getName)
    try {
      // The scheme is unknown to an executor that makes its own configuration.
      val unknownOnExecutors = spark.sparkContext.parallelize(1 to 2, 2).map { _ =>
        FileSystem.get(URI.create(s"$SCHEME:///"), new Configuration()).getUri.toString
      }
      intercept[SparkException](unknownOnExecutors.collect())

      withTempDir { dir =>
        val file = new File(dir, "a.txt")
        Files.write(file.toPath, "0123456789".getBytes(StandardCharsets.UTF_8))
        val uri = s"$SCHEME://${file.getAbsolutePath}"
        val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
        val rows = Seq(
          Row(1, new FileRef(uri, null, null, null, null)),
          Row(2, new FileRef(uri, 2L, 3L, null, null)))
        withTempPath { path =>
          spark.createDataFrame(rows.asJava, schema).write.parquet(path.getCanonicalPath)
          val df = spark.read.parquet(path.getCanonicalPath)
            .selectExpr("id", "CAST(f AS STRING) AS s", "TRY_CAST(f AS BINARY) AS b")
            .repartition(2)
          val loads = df.queryExecution.analyzed.flatMap(_.expressions).flatMap(_.collect {
            case l: LoadFileContent => l
          })
          assert(loads.nonEmpty && loads.forall(_.hadoopConf.isDefined))
          checkAnswer(
            df.select("id", "s"),
            Seq(Row(1, "0123456789"), Row(2, "234")))
          assert(df.select("b").collect().map(_.getAs[Array[Byte]](0).length).sorted ===
            Array(3, 10))

          // The query of a command is bound as well, and its tasks read the file.
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("refs")
          withTempPath { location =>
            spark.sql("DROP TABLE IF EXISTS ctas_proxy")
            try {
              val ctas = spark.sql(s"CREATE TABLE ctas_proxy USING parquet " +
                s"LOCATION '${location.getCanonicalPath}' " +
                "AS SELECT id, CAST(f AS STRING) AS s FROM refs")
              val ctasLoads = ctas.queryExecution.analyzed.flatMap(_.innerChildren).flatMap {
                case q: LogicalPlan =>
                  q.flatMap(_.expressions).flatMap(_.collect { case l: LoadFileContent => l })
                case _ => Nil
              }
              assert(ctasLoads.nonEmpty && ctasLoads.forall(_.hadoopConf.isDefined))
              checkAnswer(
                spark.table("ctas_proxy"),
                Seq(Row(1, "0123456789"), Row(2, "234")))
            } finally {
              spark.sql("DROP TABLE IF EXISTS ctas_proxy")
              spark.catalog.dropTempView("refs")
            }
          }
        }
      }
    } finally {
      driverHadoopConf.unset(s"fs.$SCHEME.impl")
    }
  }

  test("a setting of the session, not of the SparkContext, reaches the executors") {
    val key = s"fs.$SESSION_SCHEME.impl"
    spark.conf.set(key, classOf[SessionProxyFileSystem].getName)
    try {
      withTempDir { dir =>
        val file = new File(dir, "a.txt")
        Files.write(file.toPath, "0123456789".getBytes(StandardCharsets.UTF_8))
        val uri = s"$SESSION_SCHEME://${file.getAbsolutePath}"
        val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
        val rows = Seq(Row(1, new FileRef(uri, 3L, 4L, null, null)))
        withTempPath { path =>
          spark.createDataFrame(rows.asJava, schema).write.parquet(path.getCanonicalPath)
          val df = spark.read.parquet(path.getCanonicalPath)
            .selectExpr("id", "CAST(f AS STRING) AS s").repartition(2)
          checkAnswer(df, Seq(Row(1, "3456")))
        }
      }
    } finally {
      spark.conf.unset(key)
    }
  }
}

object FileTypeContentExecutorSuite {

  val SCHEME = "proxylocal"

  val SESSION_SCHEME = "sessionlocal"

  /** Reads the files of the local file system through the scheme `proxylocal`. */
  class ProxyFileSystem extends FileSystem {
    private lazy val local = FileSystem.getLocal(new Configuration()).getRawFileSystem

    private def toLocal(path: Path): Path = new Path(path.toUri.getPath)

    protected def scheme: String = SCHEME

    override def getUri: URI = URI.create(s"$scheme:///")

    override def getFileStatus(path: Path): FileStatus = {
      val status = local.getFileStatus(toLocal(path))
      new FileStatus(status.getLen, status.isDirectory, 1, status.getBlockSize,
        status.getModificationTime, path)
    }

    override def open(path: Path, bufferSize: Int): FSDataInputStream =
      local.open(toLocal(path), bufferSize)

    override def create(
        f: Path,
        permission: FsPermission,
        overwrite: Boolean,
        bufferSize: Int,
        replication: Short,
        blockSize: Long,
        progress: Progressable): FSDataOutputStream = throw new UnsupportedOperationException

    override def append(
        f: Path,
        bufferSize: Int,
        progress: Progressable): FSDataOutputStream = throw new UnsupportedOperationException

    override def rename(src: Path, dst: Path): Boolean = throw new UnsupportedOperationException

    override def delete(f: Path, recursive: Boolean): Boolean =
      throw new UnsupportedOperationException

    override def listStatus(f: Path): Array[FileStatus] = throw new UnsupportedOperationException

    override def setWorkingDirectory(newDir: Path): Unit = {}

    override def getWorkingDirectory: Path = new Path("/")

    override def mkdirs(f: Path, permission: FsPermission): Boolean =
      throw new UnsupportedOperationException
  }

  /** The same file system under a scheme that only the configuration of the session sets. */
  class SessionProxyFileSystem extends ProxyFileSystem {
    override protected def scheme: String = SESSION_SCHEME
  }
}
