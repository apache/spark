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
import java.util.Collections

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.MessageTypeParser

import org.apache.spark.SparkException
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.parquet.ParquetReadSupport
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, Metadata, StructField, StructType}

/**
 * Tests for the OBJECT type of columns in files that are read by path or through a table created
 * over the files without columns.
 */
class SqlObjectFileSuite extends QueryTest with SharedSparkSession {

  private val columns = "id INT, o OBJECT<a: INT, `b.c`: ARRAY<OBJECT<x: STRING>>>, " +
    "m MAP<STRING, OBJECT<y: INT>>, s STRUCT<p: OBJECT<z: INT>, q: STRUCT<z: INT>>"
  private val asStructs = columns.replace("OBJECT", "STRUCT")

  private val data = """SELECT 1 AS id,
    |  object('a', 1, 'b.c', array(object('x', 'v'), NULL)) AS o, map('k', object('y', 2)) AS m,
    |  named_struct('p', object('z', 3), 'q', named_struct('z', 4)) AS s""".stripMargin
  private val row = Row(1, Row(1, Seq(Row("v"), null)), Map("k" -> Row(2)), Row(Row(3), Row(4)))

  private def withObjectType[T](enabled: Boolean = true)(f: => T): T =
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled.toString)(f)

  // The parser only accepts OBJECT if the type is enabled.
  private lazy val objectSchema = withObjectType()(StructType.fromDDL(columns))
  private lazy val structSchema = StructType.fromDDL(asStructs)

  private def withV1AndV2(f: => Unit): Unit = Seq("json,orc,parquet", "").foreach { v1Sources =>
    withClue(s"V1 sources '$v1Sources': ") {
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> v1Sources)(f)
    }
  }

  /** The schema that Spark wrote to the footer of the first Parquet file in the directory. */
  private def parquetSchema(path: String): String = {
    val file = new File(path).listFiles().filter(_.getName.endsWith(".parquet")).head
    val input = HadoopInputFile.fromPath(
      new Path(file.getCanonicalPath), spark.sessionState.newHadoopConf())
    val reader = ParquetFileReader.open(input)
    try {
      reader.getFileMetaData.getKeyValueMetaData.get(ParquetReadSupport.SPARK_METADATA_KEY)
    } finally {
      reader.close()
    }
  }

  Seq("parquet", "orc", "json").foreach { format =>
    test(s"SPARK-63485: read OBJECT columns of $format files by path") {
      withV1AndV2 {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          withObjectType()(sql(data).write.format(format).save(path))
          Seq(true, false).foreach { enabled =>
            withObjectType(enabled) {
              val df = spark.read.format(format).load(path)
              if (format != "json") {
                assert(df.schema === objectSchema)
                checkAnswer(df, row)
                checkAnswer(df.where("o.a = 1").selectExpr("o.`b.c`[0].x", "s.p.z"), Row("v", 3))
              } else {
                // JSON files have no schema.
                assert(df.schema("s").dataType.simpleString ===
                  "struct<p:struct<z:bigint>,q:struct<z:bigint>>")
              }
            }
          }
          // A schema of the user wins, also with STRUCT instead of OBJECT.
          Seq(objectSchema, structSchema).foreach { schema =>
            val df = spark.read.schema(schema).format(format).load(path)
            assert(df.schema === schema)
            checkAnswer(df, row)
          }
        }
      }
    }
  }

  Seq("parquet", "orc").foreach { format =>
    test(s"SPARK-63485: merge the schemas of $format files with OBJECT columns") {
      withObjectType() {
        withV1AndV2 {
          def read(path: String): DataFrame =
            spark.read.option("mergeSchema", "true").format(format).load(path)
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            sql("SELECT object('a', 1) AS o").write.format(format).save(s"$path/p=1")
            sql("SELECT object('a', 2) AS o, object('b', 3) AS q").write.format(format)
              .save(s"$path/p=2")
            assert(read(path).schema ===
              StructType.fromDDL("o OBJECT<a: INT>, q OBJECT<b: INT>, p INT"))
            checkAnswer(read(path), Seq(Row(Row(1), null, 1), Row(Row(2), Row(3), 2)))
          }
          // The files do not agree on the attributes, or on the type: STRUCT and OBJECT match
          // their fields in different ways.
          Seq("object('a', 2, 'b', 3)", "named_struct('a', 2)").foreach { other =>
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              sql("SELECT object('a', 1) AS o").write.format(format).save(s"$path/p=1")
              sql(s"SELECT $other AS o").write.format(format).save(s"$path/p=2")
              val e = intercept[SparkException](read(path))
              assert(e.getCondition === "CANNOT_MERGE_SCHEMAS", other)
              checkAnswer(
                spark.read.schema("o OBJECT<a: INT>").format(format).load(path).select("o"),
                Seq(Row(Row(1)), Row(Row(2))))
            }
          }
        }
      }
    }

    test(s"SPARK-63537: read attributes of arrays of OBJECT of $format files") {
      withObjectType() {
        withV1AndV2 {
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            sql("""SELECT array(object('a', 1, 'b', 'x', 'os', array(object('y', 5, 'z', 6)),
                |    't', named_struct('v', 8, 'w', 9)), NULL) AS os,
                |  named_struct('c', 3, 'os', array(object('a', 2, 'b', 'y'))) AS s,
                |  array(named_struct('d', 5, 'o', object('a', 4, 'b', 'z'))) AS so,
                |  map('k', object('a', 7, 'b', 'm')) AS m""".stripMargin)
              .write.format(format).save(path)
            val os = "os ARRAY<OBJECT<a: INT, b: STRING, os: ARRAY<OBJECT<y: INT, z: INT>>, " +
              "t: STRUCT<v: INT, w: INT>>>"
            val sOs = "s STRUCT<os: ARRAY<OBJECT<a: INT, b: STRING>>>"
            val so = "so ARRAY<STRUCT<o: OBJECT<a: INT, b: STRING>>>"
            // Only whole OBJECTs are read, but the other fields of a STRUCT around them are not.
            for {
              (exprs, expectedSchema, expected) <- Seq(
                (Seq("os.b"), os, Row(Seq("x", null))),
                (Seq("os[0].os.z"), os, Row(Seq(6))),
                (Seq("os.t.w"), os, Row(Seq(9, null))),
                (Seq("map_values(m).b"), "m MAP<STRING, OBJECT<a: INT, b: STRING>>",
                  Row(Seq("m"))),
                (Seq("s.os.b"), sOs, Row(Seq("y"))),
                (Seq("so.o.b"), so, Row(Seq("z"))),
                (Seq("os.b", "s.os.b", "so.o.b"), s"$os, $sOs, $so",
                  Row(Seq("x", null), Seq("y"), Seq("z"))),
                (Seq("transform(os, o -> o.os.z)"), os, Row(Seq(Seq(6), null))))
              pruning <- Seq("true", "false")
            } withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning) {
              val df = spark.read.format(format).load(path).selectExpr(exprs: _*)
              checkAnswer(df, expected)
              checkAnswer(
                spark.read.format(format).load(path).where("s.os.b[0] = 'y' AND os.a[0] = 1")
                  .selectExpr(exprs: _*), expected)
              if (pruning.toBoolean) {
                val readSchema = df.queryExecution.executedPlan.collectFirst {
                  case scan: FileSourceScanExec => scan.requiredSchema
                  case scan: BatchScanExec => scan.scan.readSchema()
                }.get
                assert(readSchema === StructType.fromDDL(expectedSchema), exprs)
              }
            }
          }
        }
      }
    }

    test(s"SPARK-63485: a filter on an OBJECT attribute skips data of $format files") {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.NESTED_PREDICATE_PUSHDOWN_FILE_SOURCE_LIST.key -> "parquet,orc") {
        withV1AndV2 {
          withTable("t") {
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              spark.range(5).selectExpr("object('a', id, 'b', object('c', id)) AS o").coalesce(1)
                .write.format(format).save(path)
              sql(s"CREATE TABLE t USING $format LOCATION '${dir.toURI}'")
              Seq(spark.read.format(format).load(path), spark.table("t")).foreach { df =>
                Seq("o.a = 100", "o.b.c = 100").foreach { filter =>
                  assert(stripSparkFilter(df.where(filter)).count() === 0, filter)
                }
                assert(stripSparkFilter(df.where("o.a = 1")).count() === 5)
              }
            }
          }
        }
      }
    }

    test(s"SPARK-63485: a table takes the OBJECT columns of existing $format files") {
      withTempPath { dir =>
        withObjectType()(sql(data).write.format(format).save(dir.getCanonicalPath))
        Seq(true, false).foreach { enabled =>
          withObjectType(enabled) {
            withTable("t") {
              sql(s"CREATE TABLE t USING $format LOCATION '${dir.toURI}'")
              assert(spark.table("t").schema === objectSchema)
              checkAnswer(spark.table("t"), row)
            }
          }
        }
      }
    }
  }

  test("SPARK-63485: Spark versions without the OBJECT type can parse the Parquet schema") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      withObjectType()(sql(data).write.parquet(path))
      val stored = DataType.fromJson(parquetSchema(path)).asInstanceOf[StructType]
      assert(stored.asNullable.sql === structSchema.sql)
      def field(names: String*): StructField = stored.findNestedField(names).get._2
      assert(field("o").metadata.json === """{"__OBJECTS":[""]}""")
      assert(field("o", "b.c").metadata.json === """{"__OBJECTS":["element"]}""")
      assert(field("m").metadata.json === """{"__OBJECTS":["value"]}""")
      assert(field("s", "p").metadata.json === """{"__OBJECTS":[""]}""")
      Seq(Seq("id"), Seq("s"), Seq("s", "q")).foreach { names =>
        assert(field(names: _*).metadata === Metadata.empty)
      }
    }
  }

  /** Writes a Parquet file without rows that has `schema` as the schema of Spark. */
  private def writeParquetFile(file: Path, messageType: String, schema: StructType): Unit =
    ExampleParquetWriter.builder(file)
      .withType(MessageTypeParser.parseMessageType(messageType))
      .withExtraMetaData(
        Collections.singletonMap(ParquetReadSupport.SPARK_METADATA_KEY, schema.json))
      .build().close()

  test("SPARK-63485: a Parquet file that Spark without the OBJECT type wrote from an OBJECT") {
    withTempDir { dir =>
      // Such a version reads a STRUCT from a table and keeps the metadata of the nested field.
      val file = new Path(dir.getCanonicalPath, "f.parquet")
      val x = StructField("x", StructType.fromDDL("a INT"),
        metadata = Metadata.fromJson("""{"__OBJECTS":[""]}"""))
      writeParquetFile(
        file,
        "message spark_schema { optional group s { optional group x { optional int32 a; } } }",
        StructType(Seq(StructField("s", StructType(Seq(x))))))
      withV1AndV2 {
        assert(spark.read.parquet(file.toString).schema ===
          withObjectType()(StructType.fromDDL("s STRUCT<x: OBJECT<a: INT>>")))
      }
    }
  }

  test("SPARK-63485: a wrong marker in the schema of a Parquet file is an error") {
    withTempDir { dir =>
      val file = new Path(dir.getCanonicalPath, "f.parquet")
      writeParquetFile(
        file,
        "message spark_schema { optional group s { optional int32 a; } }",
        StructType(Seq(StructField("s", StructType.fromDDL("a INT"),
          metadata = Metadata.fromJson("""{"__OBJECTS":["element"]}""")))))
      withV1AndV2 {
        // The file is not corrupt, so this does not depend on `ignoreCorruptFiles`.
        Seq("true", "false").foreach { ignoreCorruptFiles =>
          val e = intercept[SparkException] {
            spark.read.option("ignoreCorruptFiles", ignoreCorruptFiles).parquet(file.toString)
          }
          assert(e.getCondition === "FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER")
          assert(e.getCause.asInstanceOf[AnalysisException].getCondition ===
            "INVALID_OBJECT_TYPE_METADATA.UNRESOLVED_PATH")
        }
        assert(spark.read.schema("s STRUCT<a: INT>").parquet(file.toString).collect().isEmpty)
      }
    }
  }

  test("SPARK-63485: a Parquet file does not get the marker of a column without an OBJECT") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val marker = Metadata.fromJson("""{"__OBJECTS":["element"]}""")
      val df = spark.range(1).selectExpr("named_struct('a', id) AS s")
      df.select(df("s").as("s", marker)).write.parquet(path)
      assert(!parquetSchema(path).contains("__OBJECTS"))
    }
  }
}
