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
package org.apache.spark.sql.execution.benchmark

import org.apache.spark.benchmark.Benchmark
import org.apache.spark.sql.{Column, DataFrame, Encoders}
import org.apache.spark.sql.catalyst.expressions.{Expression, TaggingExpression}
import org.apache.spark.sql.classic.ExpressionUtils
import org.apache.spark.sql.functions.{expr, lit, struct}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.FileRefInternals

// The STRUCT with an inline payload is built from a case class by a Dataset map, like the FILE.
// The fields are nullable, as the fields of a FILE are.
private case class InlineStruct(
    uri: String,
    offset: java.lang.Long,
    size: java.lang.Long,
    content_type: String,
    checksum: String,
    inline: Array[Byte])

// Declares its child nullable. It is the means to give the STRUCT baselines the nullability of a
// FILE, so that both are stored with the same Parquet layout (Parquet stores a field as required
// exactly when Spark declares it NOT NULL, and all fields of a FILE are optional). It must not be
// foldable: Catalyst's KnownNullable is foldable when its child is, so ConstantFolding would
// replace the constant content_type with a NOT NULL literal and that field would stay required.
private case class AlwaysNullable(child: Expression) extends TaggingExpression {
  override def nullable: Boolean = true
  override def foldable: Boolean = false
  override protected def withNewChildInternal(newChild: Expression): AlwaysNullable =
    copy(child = newChild)
}

/**
 * Synthetic benchmark of storing the FILE type in Parquet (umbrella SPARK-59132).
 *
 * A FILE is stored as a group of its six fields (uri, offset, size, content_type, checksum and
 * inline), so the benchmark compares it with a STRUCT of the same six fields, and with a STRING
 * that holds only the uri, which is the cheapest way to keep a reference to a file. The FILE and
 * the STRUCT each come in two variants: one with the inline field null, and one with a small
 * inline payload. The STRUCT columns are declared with the nullability of a FILE (all six fields
 * nullable, as the FILE writes them), so that both are stored with the same Parquet layout.
 *
 * The STRUCT and the FILE of a variant hold identical values, but the two variants are generated
 * differently. The variants with the inline field null come from SQL expressions (a FILE is a
 * cast of a struct of the other five fields, as the cast cannot set `inline`). A FILE with a
 * payload can only be built as a `FileRef`, through a Dataset map and the FILE encoder, so the
 * STRUCT with a payload is also built through a Dataset map and encoder, from a case class of the
 * six fields. Both pay the same object creation and encoding in the write, so the write times of
 * the two payload variants are comparable with each other but not with the variants with a null
 * inline.
 *
 * The groups are:
 *   - writing the column to Parquet;
 *   - reading the whole column back with each of three reader settings: the vectorized reader
 *     with nested column support on, the vectorized reader with nested column support off, and
 *     the row-based reader. The vectorized reader reads a STRUCT or a FILE only with nested
 *     column support on, so in the "vectorized, nested off" cases of this group and of the
 *     uri-only group, the STRUCT and FILE columns fall back to the row-based reader, and only
 *     the STRING column is read by the vectorized reader;
 *   - projecting only the uri of the column (the STRING column itself). Nested schema pruning,
 *     which is on by default, narrows a STRUCT to its uri leaf, but it does not prune a FILE, so
 *     selecting `c.uri` over a FILE reads all six FILE fields, `inline` included: the FILE rows
 *     of this group show that cost.
 *
 * The FILE type is behind the preview flag `spark.sql.fileType.enabled` (default = `isTesting`).
 * `BenchmarkBase.main` sets `IS_TESTING=true`, so the flag is on during a benchmark run; this
 * benchmark also sets it explicitly.
 *
 * To run this benchmark:
 * {{{
 *   1. without sbt:
 *      bin/spark-submit --class <this class>
 *        --jars <spark core test jar>,<spark catalyst test jar> <sql core test jar>
 *   2. build/sbt "sql/Test/runMain <this class>"
 *   3. generate result:
 *      SPARK_GENERATE_BENCHMARK_FILES=1 build/sbt "sql/Test/runMain <this class>"
 *      Results will be written to "benchmarks/FileTypeBenchmark-results.txt".
 * }}}
 * The number of rows defaults to 5000000 and can be passed as the first argument, as in
 * `build/sbt "sql/Test/runMain <this class> 100000"`.
 */
object FileTypeBenchmark extends SqlBasedBenchmark {

  private val DEFAULT_ROWS = 5000000

  // The columns, as SQL expressions over `id` from spark.range. A FILE is built by a cast from a
  // STRUCT of its fields other than `inline`, and a FILE with an inline payload from a Dataset
  // of FileRef (see `fileWithInline`), as the cast cannot set `inline`.
  private val uriExpr = "concat('s3://bucket/dir/file-', cast(id as string), '.bin')"
  private val fieldExprs = Seq(
    "uri" -> uriExpr,
    "offset" -> "id",
    "size" -> "id % 100000 + 1",
    "content_type" -> "'application/octet-stream'",
    "checksum" -> "concat('MD5:', lpad(hex(id), 32, '0'))")
  private val publicFields = fieldExprs.map { case (n, e) => s"'$n', $e" }.mkString(", ")

  private def nullable(c: Column): Column = ExpressionUtils.column(
    AlwaysNullable(ExpressionUtils.expression(c)))

  // The STRUCT baseline with the inline field null: the same field expressions as the FILE, each
  // declared nullable (see AlwaysNullable) as the fields of a FILE are, with no added per-row work.
  private def structCol: Column = struct(
    fieldExprs.map { case (n, e) => nullable(expr(e)).as(n) } :+
      lit(null).cast("binary").as("inline"): _*)

  private def fileCol: String = s"cast(named_struct($publicFields) as file)"

  // The values of the fields of row `id`, shared by the two Dataset based columns so that they
  // are identical.
  private def uriOf(id: Long): String = s"s3://bucket/dir/file-$id.bin"
  private def sizeOf(id: Long): Long = id % 100000 + 1
  private def checksumOf(id: Long): String = "MD5:" + "%032x".format(id)
  private def payloadOf(id: Long): Array[Byte] = s"payload-$id".getBytes("UTF-8")

  private def fileWithInline(rows: Int): DataFrame = {
    spark.range(rows).map { id =>
      FileRefInternals.create(uriOf(id), id, sizeOf(id), "application/octet-stream",
        checksumOf(id), payloadOf(id))
    }(Encoders.FILE).toDF("c")
  }

  private def structWithInline(rows: Int): DataFrame = {
    import spark.implicits._
    spark.range(rows).map { id =>
      InlineStruct(uriOf(id), id, sizeOf(id), "application/octet-stream", checksumOf(id),
        payloadOf(id))
    }.select(
      // The column is declared nullable, as the column of a FILE is (see AlwaysNullable).
      nullable(struct($"uri", $"offset", $"size", $"content_type", $"checksum", $"inline"))
        .as("c"))
  }

  // The name of a column kind and how to generate it.
  private case class Kind(name: String, gen: Int => DataFrame, uriPath: String)

  private def kinds: Seq[Kind] = Seq(
    Kind("STRING uri", n => spark.range(n).selectExpr(s"$uriExpr as c"), "c"),
    Kind("STRUCT, inline null",
      n => spark.range(n).select(structCol.as("c")), "c.uri"),
    Kind("STRUCT, inline payload", structWithInline, "c.uri"),
    Kind("FILE, inline null", n => spark.range(n).selectExpr(s"$fileCol as c"), "c.uri"),
    Kind("FILE, inline payload", fileWithInline, "c.uri"))

  private val readers: Seq[(String, Seq[(String, String)])] = Seq(
    "vectorized" -> Seq(
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true"),
    "vectorized, nested off" -> Seq(
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "false"),
    "row-based" -> Seq(
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false"))

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    val rows = mainArgs.headOption.map(_.toInt).getOrElse(DEFAULT_ROWS)

    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      runBenchmark("Parquet write/read of FILE") {
        withTempPath { path =>
          def pathOf(k: Kind): String = s"${path.getAbsolutePath}/${k.name.replaceAll("\\W+", "_")}"

          val write = new Benchmark("Save to Parquet", rows, output = output)
          kinds.foreach { k =>
            write.addCase(k.name, 1) { _ =>
              k.gen(rows).write.mode("overwrite").parquet(pathOf(k))
            }
          }
          write.run()

          val readAll = new Benchmark("Load all fields from Parquet", rows, output = output)
          kinds.foreach { k =>
            readers.foreach { case (reader, confs) =>
              readAll.addCase(s"${k.name}, $reader", 3) { _ =>
                withSQLConf(confs: _*) {
                  spark.read.parquet(pathOf(k)).noop()
                }
              }
            }
          }
          readAll.run()

          val readUri = new Benchmark("Load only the uri from Parquet", rows, output = output)
          kinds.foreach { k =>
            readers.foreach { case (reader, confs) =>
              readUri.addCase(s"${k.name}, $reader", 3) { _ =>
                withSQLConf(confs: _*) {
                  spark.read.parquet(pathOf(k)).selectExpr(k.uriPath).noop()
                }
              }
            }
          }
          readUri.run()
        }
      }
    }
  }
}
