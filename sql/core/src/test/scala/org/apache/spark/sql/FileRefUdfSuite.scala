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
import java.net.{URI, URLClassLoader}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.Locale

import scala.io.Source

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{EtagSource, FileStatus, FileSystem, FSDataInputStream, FSDataOutputStream, Path}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable
import org.scalatest.Assertions

import org.apache.spark.{SparkConf, SparkException, SparkThrowable}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, CodegenObjectFactoryMode, Literal, ScalaUDF, UnresolvedScalarSubqueryPlanId}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.catalyst.expressions.fileref.{FileRefStorageScope, HadoopFileRefStorageProvider}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project}
import org.apache.spark.sql.execution.analysis.BindFileTypeHadoopConf
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{FileRef, FileRefInternals, FileType, IntegerType, StringType}
import org.apache.spark.util.{SerializableConfiguration, Utils}

/**
 * Tests of JVM UDFs that read FILE values with the I/O methods of [[FileRef]] and produce them
 * with its constructors, and of those methods on the driver.
 */
class FileRefUdfSuite extends QueryTest with SharedSparkSession {
  import testImplicits._
  import FileRefUdfSuite._

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.FILE_TYPE_ENABLED.key, "true")

  private def text(bytes: Array[Byte]): String = new String(bytes, StandardCharsets.UTF_8)


  // Runs `f` with the UDFs compiled, in a whole-stage generated projection, and interpreted.
  private def withCodegenModes(f: String => Unit): Unit = {
    for ((mode, wholeStage) <- Seq(
        CodegenObjectFactoryMode.CODEGEN_ONLY -> "true",
        CodegenObjectFactoryMode.NO_CODEGEN -> "false")) {
      withSQLConf(
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
        f(mode.toString)
      }
    }
  }

  private def boundUdfs(df: DataFrame): Seq[ScalaUDF] =
    df.queryExecution.analyzed.flatMap(_.expressions).flatMap(_.collect { case u: ScalaUDF => u })

  // A UDF gets a null FileRef for a NULL FILE.
  private val readOpen = udf { (f: FileRef) =>
    if (f == null) null else Utils.tryWithResource(f.open())(in =>
      new String(in.readAllBytes(), StandardCharsets.UTF_8))
  }

  // The content of the local file, and its path, to check that it is deleted with the task.
  private val readLocal = udf { (f: FileRef) =>
    if (f == null) {
      null
    } else {
      val local = f.asLocalFile()
      (new String(Files.readAllBytes(local.toPath), StandardCharsets.UTF_8), local.getPath)
    }
  }

  test("a FILE UDF with an unresolved child is not bound") {
    val input = LocalRelation(AttributeReference("id", IntegerType)())
    val rule = BindFileTypeHadoopConf(spark)
    val function = (_: Int) => null
    val children = Seq(UnresolvedAttribute("id"), UnresolvedScalarSubqueryPlanId(7))
    children.foreach { child =>
      val fileUdf = ScalaUDF(function, FileType(), Seq(child))
      val plan = Project(Seq(Alias(fileUdf, "f")()), input)
      val result = rule(plan)
      val resultUdf = result.expressions.flatMap(_.collect { case u: ScalaUDF => u }).head
      assert(!resultUdf.resolved)
      assert(resultUdf.hadoopConf.isEmpty)
    }

    val fileUdf = ScalaUDF(function, FileType(), Seq(UnresolvedAttribute("id")))
    val plan = Project(Seq(Alias(fileUdf, "f")()), input)
    val analyzed = spark.sessionState.executePlan(plan).analyzed
    val resultUdf = analyzed.expressions.flatMap(_.collect { case u: ScalaUDF => u }).head
    assert(resultUdf.resolved)
    assert(resultUdf.hadoopConf.isDefined)
  }

  test("a bound FILE UDF restores the thread configuration after success and failure") {
    val key = "fileref.test.boundHadoopConf"
    val conf = new Configuration(false)
    conf.set(key, "bound")
    val broadcast = spark.sparkContext.broadcast(new SerializableConfiguration(conf))

    def boundUdf(throws: Boolean): ScalaUDF = ScalaUDF(
      (_: Any) => {
        assert(FileRefStorageScope.hadoopConf().get(key) === "bound")
        if (throws) throw new IllegalStateException("failed")
        "ok"
      },
      StringType,
      Seq(Literal.create(null, FileType())),
      hadoopConf = Some(broadcast))

    def expectFailure(body: => Any): Unit = {
      val e = intercept[SparkException](body)
      assert(e.getCause.isInstanceOf[IllegalStateException])
    }

    def evaluate(throws: Boolean, generated: Boolean): Unit = {
      val expression = boundUdf(throws)
      if (generated) {
        val projection = GenerateUnsafeProjection.generate(Seq(expression))
        projection.initialize(0)
        if (throws) {
          expectFailure(projection.apply(InternalRow.empty))
        } else {
          assert(projection.apply(InternalRow.empty).getUTF8String(0).toString === "ok")
        }
      } else if (throws) {
        expectFailure(expression.eval(InternalRow.empty))
      } else {
        assert(expression.eval(InternalRow.empty).toString === "ok")
      }
      assert(FileRefStorageScope.hadoopConf().get(key) !== "bound")
    }

    try {
      for (generated <- Seq(false, true); throws <- Seq(false, true)) {
        evaluate(throws, generated)
      }
    } finally {
      broadcast.destroy()
    }
  }

  test("a Scala UDF reads a FILE with open and asLocalFile") {
    withTempDir { dir =>
      val file = new File(dir, "digits.txt")
      Files.write(file.toPath, utf8("0123456789"))
      val uri = file.toURI.toString
      val refs = Seq(
        new FileRef(uri, null, null, null, null),
        new FileRef(uri, 2L, 3L, null, null),
        FileRefInternals.create(null, null, null, null, null, utf8("inline")),
        null).toDF("f")
      withCodegenModes { _ =>
        val df = refs.select(readOpen(col("f")).as("s"), readLocal(col("f")).as("l"))
        assert(boundUdfs(df).map(_.hadoopConf.isDefined) === Seq(true, true))
        val rows = df.collect()
        assert(rows.map(_.getString(0)).toSeq === Seq("0123456789", "234", "inline", null))
        val locals = rows.filter(!_.isNullAt(1)).map(_.getStruct(1))
        assert(locals.map(_.getString(0)).toSeq === Seq("0123456789", "234", "inline"))
        // The local files were deleted when the tasks completed.
        assert(locals.map(_.getString(1)).forall(p => !new File(p).exists()))
      }
    }
  }

  test("a read error in a UDF fails the query with the error of the read") {
    withTempDir { dir =>
      val missing = new File(dir, "missing").toURI.toString
      val refs = Seq(new FileRef(missing, null, null, null, null)).toDF("f")
      withCodegenModes { _ =>
        val e = intercept[SparkException](refs.select(readOpen(col("f"))).collect())
        checkError(
          exception = findCause(e, "LOAD_FILE_ERROR.FILE_NOT_EXISTS"),
          condition = "LOAD_FILE_ERROR.FILE_NOT_EXISTS",
          parameters = Map("path" -> missing))
      }
    }
  }

  test("a Scala UDF writes files with fromBytes and fromLocalFile") {
    withTempDir { dir =>
      withCodegenModes { mode =>
        val base = s"${dir.toURI}$mode"
        val fromBytes = udf((name: String) => FileRef.fromBytes(utf8(s"bytes of $name"),
          s"$base/$name.txt"))
        val fromLocalFile = udf { (name: String) =>
          val local = Files.createTempFile("local", ".bin").toFile
          try {
            Files.write(local.toPath, json(name))
            FileRef.fromLocalFile(local, s"$base/$name.json", null)
          } finally {
            local.delete()
          }
        }
        val df = Seq("a", "b").toDF("name")
          .select(fromBytes(col("name")).as("bytes"), fromLocalFile(col("name")).as("local"))
        assert(df.schema.map(_.dataType) === Seq(FileType(), FileType()))
        assert(boundUdfs(df).map(_.hadoopConf.isDefined) === Seq(true, true))
        // Collected once, as each run of the query writes the files again.
        assert(df.collect().toSeq === Seq("a", "b").map { name =>
          Row(
            new FileRef(s"$base/$name.txt", null, 10L, "text/plain", null),
            new FileRef(s"$base/$name.json", null, json(name).length.toLong, "application/json",
              null))
        })
        assert(text(Files.readAllBytes(new File(new URI(s"$base/b.txt")).toPath)) === "bytes of b")

        // A UDF reads what another writes.
        val chained = Seq("c").toDF("name").select(readOpen(fromBytes(col("name"))))
        assert(chained.collect().toSeq === Seq(Row("bytes of c")))
      }
    }
  }

  test("FILE UDFs over local relations are not evaluated while planning") {
    withTempDir { dir =>
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "") {
        val destination = new File(dir, "written.txt")
        val write = udf((name: String) =>
          FileRef.fromBytes(utf8(name), destination.toURI.toString))
        val writeDf = Seq("write").toDF("name").select(write(col("name")))
        writeDf.explain()
        assert(!destination.exists())
        assert(writeDf.collect().head.getAs[FileRef](0).uri === destination.toURI.toString)
        assert(destination.exists())

        val source = FileRef.fromBytes(utf8("read"), new File(dir, "source.txt").toURI.toString)
        val read = udf((file: FileRef) => file.asLocalFile().getAbsolutePath)
        val readDf = Seq(source).toDF("file").select(read(col("file")))
        readDf.explain()
        val copy = new File(readDf.collect().head.getString(0))
        assert(!copy.exists())

        // A filter over the local relation, whose condition calls a UDF that writes a file.
        val filtered = new File(dir, "filtered.txt")
        val filterWrite = udf((name: String) =>
          FileRef.fromBytes(utf8(name), filtered.toURI.toString))
        val filterDf = Seq("filter").toDF("name").filter(filterWrite(col("name")).isNotNull)
        filterDf.explain()
        assert(!filtered.exists())
        assert(filterDf.collect().toSeq === Seq(Row("filter")))
        assert(filtered.exists())
      }
    }
  }

  test("a write in a UDF never overwrites a file") {
    withTempDir { dir =>
      val path = s"${dir.toURI}a.txt"
      Files.write(new File(dir, "a.txt").toPath, utf8("old"))
      val write = udf((s: String) => FileRef.fromBytes(utf8(s), path, "text/plain"))
      withCodegenModes { _ =>
        val e = intercept[SparkException](Seq("new").toDF("s").select(write(col("s"))).collect())
        checkError(
          exception = findCause(e, "FILE_TYPE_WRITE_ERROR.DESTINATION_EXISTS"),
          condition = "FILE_TYPE_WRITE_ERROR.DESTINATION_EXISTS",
          parameters = Map("path" -> path))
        assert(text(Files.readAllBytes(new File(dir, "a.txt").toPath)) === "old")
      }
    }
  }

  test("the spark-sql classes register the FileRef storage") {
    // spark-sql registers the storage in its main resources. The test resources of spark-catalyst
    // register it too, so only the class path of spark-sql is searched here.
    val sqlLocation = classOf[BindFileTypeHadoopConf].getProtectionDomain.getCodeSource.getLocation
    val registration = "META-INF/services/org.apache.spark.sql.internal.FileRefStorageProvider"
    Utils.tryWithResource(new URLClassLoader(Array(sqlLocation), null)) { loader =>
      val url = loader.getResource(registration)
      assert(url !== null)
      val providers = Utils.tryWithResource(Source.fromURL(url))(_.getLines().toList)
        .map(_.trim).filter(line => line.nonEmpty && !line.startsWith("#"))
      assert(providers === Seq(classOf[HadoopFileRefStorageProvider].getName))
    }
  }

  test("the bound Hadoop configuration is left out of the canonical form of a UDF") {
    // Each analysis binds a broadcast of its own. The plans of two analyses of one query still
    // have to be the same plan, so that a cached query that is analyzed again matches its data.
    val refs = Seq(new FileRef("file:/unused", null, null, null, null)).toDF("f")
    val first = refs.select(readOpen(col("f")))
    val second = refs.select(readOpen(col("f")))
    val firstUdf = boundUdfs(first).head
    val secondUdf = boundUdfs(second).head
    assert(firstUdf.hadoopConf.get.id !== secondUdf.hadoopConf.get.id)
    assert(firstUdf.canonicalized === secondUdf.canonicalized)
    assert(first.queryExecution.analyzed.sameResult(second.queryExecution.analyzed))
  }

  test("a UDF reads and writes with the Hadoop configuration of the session") {
    // The scheme is known only to the configuration of the session, not to the SparkContext.
    withSQLConf(
        s"fs.$SCHEME.impl" -> classOf[EtagFileSystem].getName,
        s"fs.$SCHEME.impl.disable.cache" -> "true") {
      withTempDir { dir =>
        val path = s"$SCHEME://${dir.getAbsolutePath}"
        val write = udf((name: String) => FileRef.fromBytes(utf8(name * 3), s"$path/$name"))
        val passThrough = udf((s: String) => s.toUpperCase(Locale.ROOT) + "-copy")
        withCodegenModes { mode =>
          val df = Seq(s"$mode-a").toDF("name")
            .select(readOpen(write(col("name"))), write(passThrough(col("name"))))
          assert(boundUdfs(df).count(_.hadoopConf.isDefined) === 3)
          // A UDF that holds no FILE is not bound.
          assert(boundUdfs(df).exists(_.hadoopConf.isEmpty))
          val name = s"${mode.toUpperCase(Locale.ROOT)}-A-copy"
          // Text is inferred from the bytes even without a filename extension.
          assert(df.collect().toSeq === Seq(Row(s"$mode-a" * 3,
            new FileRef(s"$path/$name", null, 3L * name.length, "text/plain",
              s"""ETAG:"etag-${3 * name.length}""""))))
        }
      }
    }
  }

  test("the I/O methods on the driver use the configuration of the active session") {
    withSQLConf(
        s"fs.$SCHEME.impl" -> classOf[EtagFileSystem].getName,
        s"fs.$SCHEME.impl.disable.cache" -> "true") {
      withTempDir { dir =>
        val path = s"$SCHEME://${dir.getAbsolutePath}/a.txt"
        val written = FileRef.fromBytes(utf8("0123456789"), path)
        assert(written === new FileRef(path, null, 10L, "text/plain", "ETAG:\"etag-10\""))
        // A collected value is read on the driver.
        val collected = Seq(written, new FileRef(path, 3L, 4L, null, null)).toDS().collect()
        assert(collected.map(f => Utils.tryWithResource(f.open())(in => text(in.readAllBytes())))
          .toSeq === Seq("0123456789", "3456"))
        val local = collected(1).asLocalFile()
        assert(text(Files.readAllBytes(local.toPath)) === "3456")
        assert(local.getName.endsWith(".txt"))
        val copy = FileRef.fromLocalFile(local, s"$SCHEME://${dir.getAbsolutePath}/b")
        assert(copy.size === 4L && copy.checksum === "ETAG:\"etag-4\"")
      }
    }
  }

  test("the I/O methods on the driver use the Hadoop configuration of the SparkContext") {
    // The scheme is known only to the configuration of the SparkContext. The task fallback is
    // made from the SQL settings and the SparkConf, so it does not know the scheme either.
    // scalastyle:off hadoopconfiguration
    val hadoopConf = spark.sparkContext.hadoopConfiguration
    // scalastyle:on hadoopconfiguration
    hadoopConf.set(s"fs.$SCHEME.impl", classOf[EtagFileSystem].getName)
    hadoopConf.set(s"fs.$SCHEME.impl.disable.cache", "true")
    try {
      withTempDir { dir =>
        val path = s"$SCHEME://${dir.getAbsolutePath}/a.txt"
        val written = FileRef.fromBytes(utf8("0123456789"), path)
        assert(written === new FileRef(path, null, 10L, "text/plain", "ETAG:\"etag-10\""))
        assert(Utils.tryWithResource(written.open())(in => text(in.readAllBytes())) ===
          "0123456789")
        val local = written.asLocalFile()
        assert(text(Files.readAllBytes(local.toPath)) === "0123456789")
      }
    } finally {
      hadoopConf.unset(s"fs.$SCHEME.impl")
      hadoopConf.unset(s"fs.$SCHEME.impl.disable.cache")
    }
  }

  test("a UDF that returns a FILE inside a struct and an array is bound") {
    withTempDir { dir =>
      val write = udf((n: Int) =>
        Seq(Tuple1(FileRef.fromBytes(Array.fill[Byte](n)(0), s"${dir.toURI}$n"))))
      val df = Seq(1, 2).toDF("n").select(write(col("n")))
      assert(boundUdfs(df).forall(_.hadoopConf.isDefined))
      assert(df.collect().map(_.getSeq[Row](0).head.getAs[FileRef](0).size.longValue).toSeq ===
        Seq(1L, 2L))
      assert(df.schema.head.dataType.existsRecursively(_.isInstanceOf[FileType]))
    }
  }
}

object FileRefUdfSuite {

  val SCHEME = "filerefudf"

  // In the object, so that the functions of UDFs do not capture the suite.
  def utf8(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  def json(name: String): Array[Byte] = utf8(s"""{"name": "$name"}""")

  // The error with `condition` in the causes of `e`.
  def findCause(e: Throwable, condition: String): SparkThrowable = {
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).collectFirst {
      case t: SparkThrowable if t.getCondition == condition => t
    }.getOrElse(Assertions.fail(s"No cause with $condition in $e", e))
  }

  /** Status of a file with an etag. */
  class EtagStatus(status: FileStatus) extends FileStatus(status) with EtagSource {
    override def getEtag: String = s"etag-${status.getLen}"
  }

  /** The local file system under the scheme `filerefudf`, which reports etags. */
  class EtagFileSystem extends FileSystem {
    private lazy val local = FileSystem.getLocal(new Configuration()).getRawFileSystem

    private def toLocal(path: Path): Path = new Path(path.toUri.getPath)

    override def getUri: URI = URI.create(s"$SCHEME:///")

    override def getFileStatus(path: Path): FileStatus = {
      val status = local.getFileStatus(toLocal(path))
      if (status.isDirectory) status else new EtagStatus(status)
    }

    override def open(path: Path, bufferSize: Int): FSDataInputStream =
      local.open(toLocal(path), bufferSize)

    override def create(
        path: Path,
        permission: FsPermission,
        overwrite: Boolean,
        bufferSize: Int,
        replication: Short,
        blockSize: Long,
        progress: Progressable): FSDataOutputStream =
      local.create(toLocal(path), permission, overwrite, bufferSize, replication, blockSize,
        progress)

    override def append(path: Path, bufferSize: Int, progress: Progressable): FSDataOutputStream =
      throw new UnsupportedOperationException

    override def rename(src: Path, dst: Path): Boolean = throw new UnsupportedOperationException

    override def delete(path: Path, recursive: Boolean): Boolean =
      local.delete(toLocal(path), recursive)

    override def listStatus(path: Path): Array[FileStatus] = local.listStatus(toLocal(path))

    override def setWorkingDirectory(dir: Path): Unit = {}

    override def getWorkingDirectory: Path = new Path("/")

    override def mkdirs(path: Path, permission: FsPermission): Boolean =
      local.mkdirs(toLocal(path), permission)
  }
}
