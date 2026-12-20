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

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.types.ops.FileTypeOps
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanRelation}
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetScan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

/**
 * End-to-end tests for storing FILE in Parquet: a FILE is written as a group of the FILE fields
 * and read back with every Parquet reader, through the V1 and V2 data sources.
 */
class ParquetFileTypeSuite extends QueryTest with SharedSparkSession {

  private val f1 = new FileRef("s3://bucket/a.pdf", 10L, 2048L, "application/pdf", "MD5:abc")
  private val withInline =
    FileRefInternals.create("s3://bucket/b.txt", null, 5L, "text/plain", null, Array[Byte](1, 2, 3))
  private val inlineOnly = FileRefInternals.create(null, null, null, null, null, Array[Byte](9))
  private val uriOnly = new FileRef("/tmp/c.json", null, null, null, null)
  private val allNullFields = new FileRef(null, null, null, null, null)

  // One value per field that is the only one set, and one per field that is the only one unset.
  private val valuesPerField: Seq[FileRef] = {
    val full = Array[Any]("s3://bucket/d.bin", 1L, 2L, "application/octet-stream", "ETAG:e",
      Array[Byte](4, 5))
    def make(values: Array[Any]): FileRef = FileRefInternals.create(
      values(0).asInstanceOf[String],
      values(1).asInstanceOf[java.lang.Long],
      values(2).asInstanceOf[java.lang.Long],
      values(3).asInstanceOf[String],
      values(4).asInstanceOf[String],
      values(5).asInstanceOf[Array[Byte]])
    full.indices.flatMap { i =>
      Seq(
        make(full.indices.map(j => if (j == i) full(j) else null).toArray),
        make(full.indices.map(j => if (j == i) null else full(j)).toArray))
    }
  }

  private val values: Seq[FileRef] =
    Seq(f1, withInline, inlineOnly, uriOnly, allNullFields, null) ++ valuesPerField

  // The Parquet readers: the vectorized reader, the row-based reader that the vectorized reader
  // falls back to for nested columns, and the row-based reader alone.
  private val readers: Seq[(String, Seq[(String, String)])] = Seq(
    "vectorized" -> Seq(
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true"),
    "vectorized, off-heap" -> Seq(
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
      SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> "true"),
    "row-based, nested vectorization off" -> Seq(
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "false"),
    "row-based" -> Seq(
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false"))

  // V1 and V2 Parquet data sources.
  private val sources: Seq[(String, String)] = Seq("V1" -> "parquet", "V2" -> "")

  private def withSourceAndReader(f: (String, String) => Unit): Unit = {
    for ((source, v1List) <- sources; (reader, confs) <- readers) {
      withSQLConf(confs :+ (SQLConf.USE_V1_SOURCE_LIST.key -> v1List): _*) {
        f(source, reader)
      }
    }
  }

  private def roundTrip(schema: StructType, rows: Seq[Row]): Unit = {
    withSourceAndReader { (source, reader) =>
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema)
          .write.parquet(path)
        val df = spark.read.schema(schema).parquet(path)
        withClue(s"$source, $reader: ") {
          // A file source reads every column as nullable.
          assert(df.schema === schema.asNullable)
          checkAnswer(df, rows)
          // A read without a schema takes the FILE type, with its mode, from the file footer.
          val inferred = spark.read.parquet(path)
          assert(inferred.schema === schema.asNullable)
          checkAnswer(inferred, rows)
        }
      }
    }
  }

  private def isVectorized(df: org.apache.spark.sql.DataFrame): Boolean =
    df.queryExecution.executedPlan.collectFirst {
      case s: FileSourceScanExec => s.supportsColumnar
      case s: BatchScanExec => s.supportsColumnar
    }.get

  test("FILE column round trip") {
    val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
    roundTrip(schema, values.zipWithIndex.map { case (v, i) => Row(i, v) })
  }

  test("a FILE with inline bytes casts to BINARY and STRING with every Parquet reader") {
    // The uri of the value does not exist: the cast returns the inline bytes without a read.
    val text = FileRefInternals.create(
      "file:///does/not/exist.txt", null, null, null, null, "abc".getBytes("UTF-8"))
    val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
    val rows = Seq(Row(1, text), Row(2, inlineOnly), Row(3, null))
    withSourceAndReader { (source, reader) =>
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema)
          .write.parquet(path)
        withClue(s"$source, $reader: ") {
          checkAnswer(
            spark.read.parquet(path).selectExpr("id", "CAST(f AS BINARY)", "TRY_CAST(f AS STRING)"),
            Seq(
              Row(1, "abc".getBytes("UTF-8"), "abc"),
              Row(2, Array[Byte](9), "\t"),
              Row(3, null, null)))
        }
      }
    }
  }

  test("FILE column of unknown mode round trip") {
    val schema = new StructType().add("id", IntegerType).add("f", FileType())
    roundTrip(schema, Seq(Row(1, f1), Row(2, null), Row(3, withInline)))
  }

  test("FILE nested in a struct, an array and a map round trip") {
    val schema = new StructType()
      .add("id", IntegerType)
      .add("s", new StructType().add("name", StringType).add("f", FileType.external))
      .add("a", ArrayType(FileType.external))
      .add("m", MapType(StringType, FileType.external))
      .add("as", ArrayType(new StructType().add("f", FileType.external)))
    val rows = Seq(
      Row(1, Row("x", f1), Seq(f1, null, withInline), Map("k1" -> f1, "k2" -> null),
        Seq(Row(withInline), Row(null), null)),
      Row(2, Row("y", null), Seq.empty, Map.empty, Seq.empty),
      Row(3, null, null, null, null),
      Row(4, Row(null, inlineOnly), valuesPerField, Map("k" -> allNullFields),
        valuesPerField.map(Row(_))))
    roundTrip(schema, rows)
  }

  test("a non-nullable FILE array round trip with the legacy format") {
    val schema = new StructType()
      .add("a", ArrayType(FileType.external, containsNull = false))
      .add("m", MapType(StringType, FileType.external, valueContainsNull = false))
    val rows = Seq(Row(Seq(f1, withInline), Map("k" -> uriOnly)), Row(null, null))
    Seq("true", "false").foreach { legacy =>
      withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacy) {
        roundTrip(schema, rows)
      }
    }
  }

  test("the vectorized reader reads FILE columns when nested vectorization is on") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val schema = new StructType().add("f", FileType.external)
      spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row(f1)), 1), schema)
        .write.parquet(path)
      for ((_, v1List) <- sources) {
        withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> v1List) {
          withSQLConf(readers.head._2: _*) {
            assert(isVectorized(spark.read.parquet(path)))
          }
          withSQLConf(readers(2)._2: _*) {
            assert(!isVectorized(spark.read.parquet(path)))
          }
        }
      }
    }
  }

  test("a FILE is stored as a plain group of its fields") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val schema = new StructType().add("f", FileType.external)
      spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row(f1)), 1), schema)
        .write.parquet(path)
      val file = dir.listFiles().filter(_.getName.endsWith(".parquet")).head
      val reader = ParquetFileReader.open(
        HadoopInputFile.fromPath(new Path(file.getCanonicalPath), new org.apache.hadoop.conf
          .Configuration()))
      val group = try reader.getFileMetaData.getSchema.getType(0).asGroupType() finally {
        reader.close()
      }
      assert(group.getLogicalTypeAnnotation === null)
      assert(group === new SparkToParquetSchemaConverter(conf)
        .convert(new StructType().add("f", FileType.asStruct)).getType(0))
    }
  }

  test("FILE values read as a struct of the FILE fields, and a struct reads as a FILE") {
    val fileSchema = new StructType().add("id", IntegerType).add("f", FileType.external)
    val structSchema = new StructType().add("id", IntegerType).add("f", FileType.asStruct)
    val rows = Seq(Row(1, f1), Row(2, withInline), Row(3, null))
    val structRows = Seq(
      Row(1, Row(f1.uri, f1.offset, f1.size, f1.contentType, f1.checksum, null)),
      Row(2, Row(withInline.uri, null, withInline.size, withInline.contentType, null,
        Array[Byte](1, 2, 3))),
      Row(3, null))
    withSourceAndReader { (source, reader) =>
      withClue(s"$source, $reader: ") {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), fileSchema)
            .write.parquet(path)
          checkAnswer(spark.read.schema(structSchema).parquet(path), structRows)
        }
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark.createDataFrame(spark.sparkContext.parallelize(structRows, 1), structSchema)
            .write.parquet(path)
          checkAnswer(spark.read.schema(fileSchema).parquet(path), rows)
        }
      }
    }
  }

  test("a group with some of the FILE fields, or other fields, reads as a FILE") {
    // A group written by another writer may hold only some of the FILE fields, in another order,
    // or fields that FILE does not have: the missing fields read as null and the others are
    // ignored.
    val written = new StructType().add("f", new StructType()
      .add("extra", IntegerType)
      .add("size", LongType)
      .add("uri", StringType))
    val fileSchema = new StructType().add("f", FileType.external)
    withSourceAndReader { (source, reader) =>
      withClue(s"$source, $reader: ") {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark.createDataFrame(spark.sparkContext.parallelize(
            Seq(Row(Row(7, 3L, "s3://bucket/e")), Row(Row(8, null, null)), Row(null)), 1), written)
            .write.parquet(path)
          checkAnswer(spark.read.schema(fileSchema).parquet(path), Seq(
            Row(new FileRef("s3://bucket/e", null, 3L, null, null)),
            Row(allNullFields),
            Row(null)))
        }
      }
    }
  }

  test("FILE array elements and map values in another layout read by field name") {
    // Array elements and map values written by another writer as a struct of some of the FILE
    // fields, in another order, or with fields that FILE does not have, read as FILE values by
    // field name, as a FILE at the top level or in a struct does.
    val bytes = Array[Byte](7)
    val full = FileRefInternals.create("s3://bucket/g", 1L, 2L, "text/plain", "c", bytes)
    val layouts: Seq[(String, StructType, Row, FileRef)] = Seq(
      ("reordered", new StructType()
        .add("uri", StringType).add("size", LongType).add("offset", LongType)
        .add("content_type", StringType).add("checksum", StringType).add("inline", BinaryType),
        Row("s3://bucket/g", 2L, 1L, "text/plain", "c", bytes), full),
      ("some fields", new StructType().add("size", LongType).add("uri", StringType),
        Row(2L, "s3://bucket/g"), new FileRef("s3://bucket/g", null, 2L, null, null)),
      ("an extra field", FileType.asStruct.add("extra", IntegerType),
        Row("s3://bucket/g", 1L, 2L, "text/plain", "c", bytes, 5), full))
    for ((layout, struct, value, expected) <- layouts) {
      val written = new StructType()
        .add("a", ArrayType(struct))
        .add("m", MapType(StringType, struct))
        .add("aa", ArrayType(ArrayType(struct)))
      val fileSchema = new StructType()
        .add("a", ArrayType(FileType.external))
        .add("m", MapType(StringType, FileType.external))
        .add("aa", ArrayType(ArrayType(FileType.external)))
      withSourceAndReader { (source, reader) =>
        withClue(s"$layout, $source, $reader: ") {
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            spark.createDataFrame(spark.sparkContext.parallelize(Seq(
              Row(Seq(value, null), Map("k" -> value, "n" -> null), Seq(Seq(value), null))), 1),
              written).write.parquet(path)
            checkAnswer(spark.read.schema(fileSchema).parquet(path), Seq(
              Row(Seq(expected, null), Map("k" -> expected, "n" -> null),
                Seq(Seq(expected), null))))
          }
        }
      }
    }
  }

  test("Parquet tables with a FILE EXTERNAL column") {
    val rows = Seq(Row(1, f1, Row(withInline)), Row(2, null, null), Row(3, inlineOnly, Row(null)))
    val schema = new StructType()
      .add("id", IntegerType)
      .add("f", FileType.external)
      .add("s", new StructType().add("g", FileType.external))
    withTable("t", "t2") {
      sql("CREATE TABLE t (id INT, f FILE EXTERNAL, s STRUCT<g: FILE EXTERNAL>) USING parquet")
      val df = spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema)
      df.write.insertInto("t")
      readers.foreach { case (reader, confs) =>
        withSQLConf(confs: _*) {
          withClue(s"$reader: ") {
            checkAnswer(spark.table("t"), rows)
            checkAnswer(sql("SELECT f FROM t WHERE id = 1"), Row(f1))
          }
        }
      }
      df.write.format("parquet").saveAsTable("t2")
      assert(spark.table("t2").schema === schema)
      checkAnswer(spark.table("t2"), rows)
      sql("INSERT INTO t2 SELECT * FROM t")
      checkAnswer(spark.table("t2"), rows ++ rows)
    }
  }

  test("nested schema pruning keeps a FILE column whole, with its mode") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        val schema = new StructType()
          .add("id", IntegerType)
          .add("f", FileType.external)
          .add("other", new StructType().add("a", IntegerType).add("b", IntegerType))
        spark.createDataFrame(
          spark.sparkContext.parallelize(Seq(Row(1, f1, Row(10, 20))), 1), schema)
          .write.parquet(path)
        withSourceAndReader { (source, reader) =>
          withClue(s"$source, $reader: ") {
            // Pruning fires for the sibling struct column and leaves the FILE column whole.
            val df = spark.read.schema(schema).parquet(path).selectExpr("other.a", "f")
            val readSchema = df.queryExecution.executedPlan.collectFirst {
              case s: FileSourceScanExec => s.requiredSchema
              case s: BatchScanExec => s.scan.readSchema()
            }.get
            assert(readSchema === new StructType()
              .add("f", FileType.external)
              .add("other", new StructType().add("a", IntegerType)))
            checkAnswer(df, Row(10, f1))
            // A FILE column that is not read is pruned.
            val ids = spark.read.schema(schema).parquet(path).select("id")
            val idSchema = ids.queryExecution.executedPlan.collectFirst {
              case s: FileSourceScanExec => s.requiredSchema
              case s: BatchScanExec => s.scan.readSchema()
            }.get
            assert(idSchema === new StructType().add("id", IntegerType))
          }
        }
      }
    }
  }

  test("nested schema pruning reads only the FILE of an exploded struct") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        val schema = new StructType()
          .add("id", IntegerType)
          .add("docs", ArrayType(new StructType()
            .add("name", StringType)
            .add("f", FileType.external)
            .add("payload", BinaryType)))
        spark.createDataFrame(spark.sparkContext.parallelize(
          Seq(Row(1, Seq(Row("a", f1, Array[Byte](1)), Row("b", null, Array[Byte](2))))), 1),
          schema).write.parquet(path)
        withSourceAndReader { (source, reader) =>
          withClue(s"$source, $reader: ") {
            withTempView("docs_t") {
              spark.read.schema(schema).parquet(path).createOrReplaceTempView("docs_t")
              val df = sql("SELECT d.f.uri FROM docs_t LATERAL VIEW explode(docs) e AS d")
              val readSchema = df.queryExecution.executedPlan.collectFirst {
                case s: FileSourceScanExec => s.requiredSchema
                case s: BatchScanExec => s.scan.readSchema()
              }.get
              assert(readSchema === new StructType().add("docs",
                ArrayType(new StructType().add("f", FileType.external))))
              checkAnswer(df, Seq(Row(f1.uri), Row(null)))
            }
          }
        }
      }
    }
  }

  test("a cached Parquet scan of FILE values") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
      val rows = values.zipWithIndex.map { case (v, i) => Row(i, v) }
      spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema).write.parquet(path)
      readers.foreach { case (reader, confs) =>
        withSQLConf(confs: _*) {
          withClue(s"$reader: ") {
            val df = spark.read.parquet(path).cache()
            try {
              checkAnswer(df, rows)
              checkAnswer(df.filter("id < 2"), rows.take(2))
            } finally {
              df.unpersist()
            }
          }
        }
      }
    }
  }

  test("V2 aggregate pushdown over a table with a FILE column") {
    // Footer statistics hold one chunk per leaf column, while a FILE column has one per field, so
    // only COUNT(*), which needs row counts alone, is answered from them.
    withSQLConf(
        SQLConf.USE_V1_SOURCE_LIST.key -> "",
        SQLConf.PARQUET_AGGREGATE_PUSHDOWN_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.createDataFrame(spark.sparkContext.parallelize(
          Seq(Row(1, f1, 3L), Row(2, inlineOnly, 4L), Row(3, null, 5L)), 1),
          new StructType().add("id", IntegerType).add("f", FileType.external).add("x", LongType))
          .write.parquet(path)
        val df = spark.read.parquet(path)
        def pushed(agg: org.apache.spark.sql.DataFrame): Boolean =
          agg.queryExecution.optimizedPlan.collectFirst {
            case r: DataSourceV2ScanRelation => r.scan.asInstanceOf[ParquetScan]
          }.get.pushedAggregate.isDefined
        // A FILE with a null uri is a non-null value.
        val countFile = df.selectExpr("COUNT(f)")
        checkAnswer(countFile, Row(2))
        assert(!pushed(countFile))
        val afterFile = df.selectExpr("MAX(x)", "MIN(x)", "COUNT(x)")
        checkAnswer(afterFile, Row(5L, 3L, 3L))
        assert(!pushed(afterFile))
        val countStar = df.selectExpr("COUNT(*)")
        checkAnswer(countStar, Row(3))
        assert(pushed(countStar))
        // COUNT(*) next to another aggregate, in either order, is not answered from the footer.
        Seq(Seq("COUNT(*)", "MAX(x)"), Seq("MAX(x)", "COUNT(*)")).foreach { aggs =>
          val mixed = df.selectExpr(aggs: _*)
          checkAnswer(mixed, Row(aggs.map(a => if (a == "COUNT(*)") 3L else 5L): _*))
          assert(!pushed(mixed), aggs)
        }
      }
    }
  }

  test("V2 aggregate pushdown over a table with a FILE under a user-defined type") {
    withSQLConf(
        SQLConf.USE_V1_SOURCE_LIST.key -> "",
        SQLConf.PARQUET_AGGREGATE_PUSHDOWN_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        // The FILE offsets (10, unset) differ from the values of x (3, 4).
        spark.createDataFrame(spark.sparkContext.parallelize(
          Seq(Row(FileHolder(f1), 3L), Row(FileHolder(inlineOnly), 4L)), 1),
          new StructType().add("u", new FileHolderUDT).add("x", LongType))
          .write.parquet(path)
        val df = spark.read.parquet(path)
        def pushed(agg: org.apache.spark.sql.DataFrame): Boolean =
          agg.queryExecution.optimizedPlan.collectFirst {
            case r: DataSourceV2ScanRelation => r.scan.asInstanceOf[ParquetScan]
          }.get.pushedAggregate.isDefined
        val maxX = df.selectExpr("MAX(x)")
        checkAnswer(maxX, Row(4L))
        assert(!pushed(maxX))
        val countU = df.selectExpr("COUNT(u)")
        checkAnswer(countU, Row(2L))
        assert(!pushed(countU))
        val countStar = df.selectExpr("COUNT(*)")
        checkAnswer(countStar, Row(2L))
        assert(pushed(countStar))
      }
    }
  }

  test("CREATE TABLE over Parquet files with a FILE of unknown mode fails") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row(1, f1, Row(f1))), 1),
        new StructType()
          .add("id", IntegerType)
          .add("f", FileType())
          .add("s", new StructType().add("g", FileType())))
        .write.parquet(path)
      withTable("t") {
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE TABLE t USING parquet LOCATION '$path'")
          },
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`f`, `s`.`g`]"))
        assert(!spark.catalog.tableExists("t"))
        checkError(
          exception = intercept[AnalysisException] {
            spark.catalog.createTable("t", path, "parquet")
          },
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`f`, `s`.`g`]"))
        assert(!spark.catalog.tableExists("t"))
      }
    }
  }

  test("CREATE TABLE over Parquet files with a FILE EXTERNAL column keeps its type") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
      spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row(1, f1)), 1), schema)
        .write.parquet(path)
      withTable("t") {
        sql(s"CREATE TABLE t USING parquet LOCATION '$path'")
        assert(spark.table("t").schema === schema)
        checkAnswer(spark.table("t"), Row(1, f1))
      }
    }
  }

  test("Parquet does not support FILE when the FILE type is disabled") {
    val format = new ParquetFileFormat()
    assert(format.supportDataType(FileType.external))
    assert(format.supportDataType(ArrayType(new StructType().add("f", FileType.external))))
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      assert(!format.supportDataType(FileType.external))
      assert(!format.supportDataType(ArrayType(new StructType().add("f", FileType.external))))
    }
  }

  test("the V2 Parquet source rejects FILE when the FILE type is disabled") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row(1, f1)), 1),
        new StructType().add("id", IntegerType).add("f", FileType.external)).write.parquet(path)
      withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "",
          SQLConf.FILE_TYPE_ENABLED.key -> "false") {
        checkError(
          exception = intercept[AnalysisException](spark.read.parquet(path).collect()),
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`f`",
            "columnType" -> "\"FILE EXTERNAL\"",
            "format" -> "Parquet"))
      }
    }
  }
}

/** A user-defined type over FILE EXTERNAL, for the aggregate pushdown test. */
@SQLUserDefinedType(udt = classOf[FileHolderUDT])
private case class FileHolder(file: FileRef)

private class FileHolderUDT extends UserDefinedType[FileHolder] {
  override def sqlType: DataType = FileType.external
  override def serialize(obj: FileHolder): Any = FileTypeOps.fromFileRef(obj.file)
  override def deserialize(datum: Any): FileHolder =
    FileHolder(FileTypeOps.toFileRef(datum.asInstanceOf[InternalRow]))
  override def userClass: Class[FileHolder] = classOf[FileHolder]
}
