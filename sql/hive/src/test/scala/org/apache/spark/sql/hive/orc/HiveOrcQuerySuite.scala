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

package org.apache.spark.sql.hive.orc

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level
import org.apache.orc.{OrcConf, OrcFile}

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.execution.datasources.{DataSource, HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.orc.OrcQueryTest
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.hive.{HiveSessionCatalog, HiveUtils}
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{GeographyType, GeometryType, TimeType}
import org.apache.spark.util.Utils

class HiveOrcQuerySuite extends OrcQueryTest with TestHiveSingleton {
  import testImplicits._

  override val orcImp: String = "hive"

  test("SPARK-8501: Avoids discovery schema from empty ORC files") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath

      withTable("empty_orc") {
        withTempView("empty", "single") {
          spark.sql(
            s"""CREATE TABLE empty_orc(key INT, value STRING)
               |STORED AS ORC
               |LOCATION '${dir.toURI}'
             """.stripMargin)

          val emptyDF = Seq.empty[(Int, String)].toDF("key", "value").coalesce(1)
          emptyDF.createOrReplaceTempView("empty")

          val zeroPath = new Path(path, "zero.orc")
          zeroPath.getFileSystem(spark.sessionState.newHadoopConf()).create(zeroPath)
          checkError(
            exception = intercept[AnalysisException] {
              spark.read.orc(path)
            },
            condition = "UNABLE_TO_INFER_SCHEMA",
            parameters = Map("format" -> "ORC")
          )

          val singleRowDF = Seq((0, "foo")).toDF("key", "value").coalesce(1)
          singleRowDF.createOrReplaceTempView("single")

          spark.sql(
            s"""INSERT INTO TABLE empty_orc
               |SELECT key, value FROM single
             """.stripMargin)

          val df = spark.read.orc(path)
          assert(df.schema === singleRowDF.schema.asNullable)
          checkAnswer(df, singleRowDF)
        }
      }
    }
  }

  test("Verify the ORC conversion parameter: CONVERT_METASTORE_ORC") {
    withTempView("single") {
      val singleRowDF = Seq((0, "foo")).toDF("key", "value")
      singleRowDF.createOrReplaceTempView("single")

      Seq("true", "false").foreach { orcConversion =>
        // Single-pass does not yet apply Hive ORC metastore conversion; pin to the fixed-point
        // analyzer.
        withSQLConf(
          HiveUtils.CONVERT_METASTORE_ORC.key -> orcConversion,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
          withTable("dummy_orc") {
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              spark.sql(
                s"""
                   |CREATE TABLE dummy_orc(key INT, value STRING)
                   |STORED AS ORC
                   |LOCATION '${dir.toURI}'
                 """.stripMargin)

              spark.sql(
                s"""
                   |INSERT INTO TABLE dummy_orc
                   |SELECT key, value FROM single
                 """.stripMargin)

              val df = spark.sql("SELECT * FROM dummy_orc WHERE key=0")
              checkAnswer(df, singleRowDF)

              val queryExecution = df.queryExecution
              if (orcConversion == "true") {
                queryExecution.analyzed.collectFirst {
                  case _: LogicalRelation => ()
                }.getOrElse {
                  fail(s"Expecting the query plan to convert orc to data sources, " +
                    s"but got:\n$queryExecution")
                }
              } else {
                queryExecution.analyzed.collectFirst {
                  case _: HiveTableRelation => ()
                }.getOrElse {
                  fail(s"Expecting no conversion from orc to data sources, " +
                    s"but got:\n$queryExecution")
                }
              }
            }
          }
        }
      }
    }
  }

  test("converted ORC table supports resolving mixed case field") {
    withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> "true") {
      withTable("dummy_orc") {
        withTempPath { dir =>
          val df = spark.range(5).selectExpr("id", "id as valueField", "id as partitionValue")
          df.write
            .partitionBy("partitionValue")
            .mode("overwrite")
            .orc(dir.getAbsolutePath)

          spark.sql(s"""
            |create external table dummy_orc (id long, valueField long)
            |partitioned by (partitionValue int)
            |stored as orc
            |location "${dir.toURI}"""".stripMargin)
          spark.sql(s"msck repair table dummy_orc")
          checkAnswer(spark.sql("select * from dummy_orc"), df)
        }
      }
    }
  }

  test("SPARK-20728 Make ORCFileFormat configurable between sql/hive and sql/core") {
    Seq(
      ("native", classOf[org.apache.spark.sql.execution.datasources.orc.OrcFileFormat]),
      ("hive", classOf[org.apache.spark.sql.hive.orc.OrcFileFormat])).foreach {
      case (orcImpl, format) =>
        withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> orcImpl) {
          withTable("spark_20728") {
            sql("CREATE TABLE spark_20728(a INT) USING ORC")
            val fileFormat = sql("SELECT * FROM spark_20728").queryExecution.analyzed.collectFirst {
              case l: LogicalRelation =>
                l.relation.asInstanceOf[HadoopFsRelation].fileFormat.getClass
            }
            assert(fileFormat == Some(format))
          }
        }
    }
  }

  private val hiveOrcNames = Seq(
    "org.apache.spark.sql.hive.orc",
    "org.apache.spark.sql.hive.orc.DefaultSource",
    "org.apache.spark.sql.hive.orc.OrcFileFormat")

  private val nativeOrcNames = Seq(
    "org.apache.spark.sql.execution.datasources.orc",
    "org.apache.spark.sql.execution.datasources.orc.DefaultSource",
    "org.apache.spark.sql.execution.datasources.orc.OrcFileFormat",
    "org.apache.spark.sql.execution.datasources.v2.orc.OrcDataSourceV2")

  test("SPARK-44677: Log the deprecation of the Hive ORC data source names") {
    val deprecation = "together with the Hive ORC implementation that it selects"
    val loggerName = DataSource.getClass.getName.stripSuffix("$")
    def warnings(f: => Unit): Seq[String] = {
      DataSource.hiveOrcDataSourceDeprecationLogged.set(false)
      val logAppender = new LogAppender("Hive ORC data source deprecation")
      logAppender.setThreshold(Level.WARN)
      withLogAppender(logAppender, loggerNames = Seq(loggerName)) {
        f
      }
      logAppender.loggingEvents.map(_.getMessage.getFormattedMessage).toSeq
    }

    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).write.orc(path)
      hiveOrcNames.foreach { provider =>
        val logged = warnings {
          checkAnswer(spark.read.format(provider).load(path), Row(0L))
        }
        assert(logged.count(_.contains(deprecation)) == 1)
        assert(logged.exists(_.contains(s"The data source $provider is deprecated")))
      }
      // An invalid name in the same package does not consume the once-per-JVM warning.
      val logged = warnings {
        checkError(
          exception = intercept[AnalysisException] {
            spark.read.format("org.apache.spark.sql.hive.orc.Typo").load(path)
          },
          condition = "ORC_DATA_SOURCE_REQUIRES_HIVE_SUPPORT")
      }
      assert(!logged.exists(_.contains(deprecation)))
      assert(!DataSource.hiveOrcDataSourceDeprecationLogged.get())
      // `spark.sql.orc.impl` logs its own deprecation when it is set.
      withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
        val logged = warnings {
          checkAnswer(spark.read.format("orc").load(path), Row(0L))
        }
        assert(!logged.exists(_.contains(deprecation)))
      }
    }
  }

  test("SPARK-44677: saveAsTable appends with orc to a table of a Hive ORC data source name") {
    Seq("native", "hive").foreach { impl =>
      withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> impl) {
        for {
          tableProvider <- hiveOrcNames
          provider <- Seq("orc", "ORC") ++ nativeOrcNames
        } {
          withClue(s"impl=$impl, tableProvider=$tableProvider, provider=$provider ") {
            withTable("t") {
              sql(s"CREATE TABLE t (id BIGINT) USING $tableProvider")
              spark.range(2).write.format(provider).mode("append").saveAsTable("t")
              checkAnswer(spark.table("t"), Seq(Row(0L), Row(1L)))
              val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
              assert(table.provider.contains(tableProvider))
            }
          }
        }
      }
    }

    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "native") {
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING org.apache.spark.sql.hive.orc")
        checkError(
          exception = intercept[AnalysisException] {
            spark.range(2).write.format("parquet").mode("append").saveAsTable("t")
          },
          condition = "TABLE_FORMAT_MISMATCH",
          sqlState = "42KD7",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "specifiedFormat" -> "'parquet'",
            "existingFormat" -> "'org.apache.spark.sql.hive.orc'"))
      }
      // The other way around is still rejected.
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING orc")
        checkError(
          exception = intercept[AnalysisException] {
            spark.range(2).write.format("org.apache.spark.sql.hive.orc").mode("append")
              .saveAsTable("t")
          },
          condition = "TABLE_FORMAT_MISMATCH",
          sqlState = "42KD7",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "specifiedFormat" -> "'org.apache.spark.sql.hive.orc'",
            "existingFormat" -> "'orc'"))
      }
    }
    // A table created with `orc` under `spark.sql.orc.impl=hive` has the Hive ORC format, but only
    // a table created with a Hive ORC data source name accepts native ORC appends.
    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING orc")
        nativeOrcNames.foreach { provider =>
          checkError(
            exception = intercept[AnalysisException] {
              spark.range(2).write.format(provider).mode("append").saveAsTable("t")
            },
            condition = "TABLE_FORMAT_MISMATCH",
            sqlState = "42KD7",
            parameters = Map(
              "tableName" -> "`spark_catalog`.`default`.`t`",
              "specifiedFormat" -> s"'$provider'",
              "existingFormat" -> "'orc'"))
        }
      }
    }
  }

  test("SPARK-44677: writeStream appends to a Hive ORC table with native ORC providers") {
    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "native") {
      def writeAndCheck(provider: String, tables: String*): Unit = {
        withTempDir { checkpointDir =>
          val input = MemoryStream[Long](spark)
          input.addData(0L, 1L)
          val df = input.toDF()
          val hasString = spark.table(tables.head).columns.contains("s")
          val writer = (if (hasString) df.selectExpr("value", "'a' AS s") else df)
            .writeStream.format(provider)
          tables.foreach { table =>
            val query = writer
              .option("checkpointLocation", new File(checkpointDir, table).getCanonicalPath)
              .toTable(table)
            try {
              query.processAllAvailable()
            } finally {
              query.stop()
            }
            checkAnswer(spark.table(table).select("value"), Seq(Row(0L), Row(1L)))
          }
        }
      }

      withTable("t1", "t2") {
        sql("CREATE TABLE t1 (value BIGINT, s STRING) USING org.apache.spark.sql.hive.orc")
        sql("CREATE TABLE t2 (value BIGINT, s STRING) USING orc")
        // The writer can be reused for a table of the native ORC format.
        writeAndCheck("orc", "t1", "t2")
        // Only the native ORC writer records the Spark type of a string column.
        assert(sparkTypesOfOrcColumn("t1", "s") === Set(null))
        assert(sparkTypesOfOrcColumn("t2", "s") === Set("string"))
      }
      // Different names of the native ORC format are compatible.
      for {
        tableProvider <- Seq("ORC", nativeOrcNames.head)
        provider <- Seq("orc", nativeOrcNames.last)
      } {
        withTable("t") {
          sql(s"CREATE TABLE t (value BIGINT) USING $tableProvider")
          writeAndCheck(provider, "t")
        }
      }
      ("ORC" +: nativeOrcNames).foreach { provider =>
        withTable("t") {
          sql("CREATE TABLE t (value BIGINT) USING org.apache.spark.sql.hive.orc")
          writeAndCheck(provider, "t")
        }
      }
      // The other way around is still rejected.
      withTable("t") {
        sql("CREATE TABLE t (value BIGINT) USING orc")
        checkError(
          exception = intercept[AnalysisException] {
            MemoryStream[Long](spark).toDF().writeStream
              .format("org.apache.spark.sql.hive.orc").toTable("t")
          },
          condition = "TABLE_FORMAT_MISMATCH",
          sqlState = "42KD7",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "specifiedFormat" -> "'org.apache.spark.sql.hive.orc'",
            "existingFormat" -> "'orc'"))
      }
    }
    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
      withTable("t") {
        sql("CREATE TABLE t (value BIGINT) USING orc")
        nativeOrcNames.foreach { provider =>
          checkError(
            exception = intercept[AnalysisException] {
              MemoryStream[Long](spark).toDF().writeStream.format(provider).toTable("t")
            },
            condition = "TABLE_FORMAT_MISMATCH",
            sqlState = "42KD7",
            parameters = Map(
              "tableName" -> "`spark_catalog`.`default`.`t`",
              "specifiedFormat" -> s"'$provider'",
              "existingFormat" -> "'orc'"))
        }
      }
    }
  }

  // The values of the Spark type attribute of a column in the ORC files of a table.
  private def sparkTypesOfOrcColumn(table: String, column: String): Set[String] = {
    val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location
    val files = new File(location).listFiles().filter(_.getName.endsWith(".orc"))
    assert(files.nonEmpty)
    files.map { file =>
      val options = OrcFile.readerOptions(spark.sessionState.newHadoopConf())
      Utils.tryWithResource(OrcFile.createReader(new Path(file.getPath), options)) { reader =>
        reader.getSchema.findSubtype(column).getAttributeValue("spark.sql.catalyst.type")
      }
    }.toSet
  }

  private def checkHiveOrcMismatch(provider: String)(append: => Unit): Unit = {
    checkError(
      exception = intercept[AnalysisException](append),
      condition = "TABLE_FORMAT_MISMATCH",
      sqlState = "42KD7",
      parameters = Map(
        "tableName" -> "`spark_catalog`.`default`.`t`",
        "specifiedFormat" -> s"'$provider'",
        "existingFormat" -> "'org.apache.spark.sql.hive.orc'"))
  }

  // Appends a row to the table `t` with a stream that specifies `orc`.
  private def streamAppend(columns: String*): Unit = withTempDir { checkpointDir =>
    val input = MemoryStream[Long](spark)
    input.addData(1L)
    val query = input.toDF().selectExpr(columns: _*).writeStream.format("orc")
      .option("checkpointLocation", checkpointDir.getCanonicalPath)
      .toTable("t")
    try query.processAllAvailable() finally query.stop()
  }

  test("SPARK-44677: native ORC cannot append to a Hive ORC table with encryption") {
    def batchAppend(): Unit =
      spark.range(2).write.format("orc").mode("append").saveAsTable("t")
    def startStream(options: (String, String)*): Unit =
      MemoryStream[Long](spark).toDF().toDF("id").writeStream.format("orc")
        .options(options.toMap).toTable("t")
    // Has the same effect as `spark.hadoop.*`.
    def withHadoopConf(key: String, value: String)(f: => Unit): Unit = {
      // scalastyle:off hadoopconfiguration
      val hadoopConf = spark.sparkContext.hadoopConfiguration
      // scalastyle:on hadoopconfiguration
      hadoopConf.set(key, value)
      try f finally hadoopConf.unset(key)
    }

    val (key, value) = ("orc.encrypt", "pii:id")
    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "native") {
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING org.apache.spark.sql.hive.orc")
        checkHiveOrcMismatch("orc")(startStream(key -> value))
        withSQLConf(key -> value) {
          checkHiveOrcMismatch("orc")(batchAppend())
          checkHiveOrcMismatch("orc")(startStream())
        }
        withHadoopConf(key, value) {
          checkHiveOrcMismatch("orc")(batchAppend())
          checkHiveOrcMismatch("orc")(startStream())
        }
        batchAppend()
        checkAnswer(spark.table("t"), Seq(Row(0L), Row(1L)))
      }
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING org.apache.spark.sql.hive.orc " +
          s"OPTIONS ('$key' '$value')")
        checkHiveOrcMismatch("orc")(batchAppend())
      }
    }
    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
      withTable("t") {
        sql("CREATE TABLE t (id BIGINT) USING org.apache.spark.sql.hive.orc")
        checkHiveOrcMismatch("orc")(startStream(key -> value))
        withSQLConf(key -> value) {
          checkHiveOrcMismatch("orc")(startStream())
        }
      }
    }
  }

  test("SPARK-44677: writeStream with native ORC needs the columns of the Hive ORC table") {
    Seq("native", "hive").foreach { impl =>
      withSQLConf(
          SQLConf.ORC_IMPLEMENTATION.key -> impl,
          SQLConf.CASE_SENSITIVE.key -> "false") {
        withTable("t") {
          sql("CREATE TABLE t (id BIGINT, s STRUCT<a: INT, b: STRING>, c CHAR(3), p INT) " +
            "USING org.apache.spark.sql.hive.orc PARTITIONED BY (p)")
          val (id, s) = ("value AS id", "named_struct('a', 1, 'b', 'x') AS s")
          val (c, p) = ("'y' AS c", "2 AS p")
          Seq(
            Seq(s, id, c, p),
            Seq("CAST(value AS INT) AS id", s, c, p),
            Seq("value AS id2", s, c, p),
            Seq(id, "named_struct('b', 'x', 'a', 1) AS s", c, p),
            Seq(id, "named_struct('a', 1L, 'b', 'x') AS s", c, p),
            Seq(id, s, p),
            Seq(id, s, c, "3 AS d", p)).foreach { columns =>
            withClue(s"impl=$impl, columns=$columns ") {
              checkHiveOrcMismatch("orc")(streamAppend(columns: _*))
            }
          }
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
            checkHiveOrcMismatch("orc")(streamAppend("value AS ID", s, c, p))
          }
          // The position of the partition column, the case of names, and nullability do not matter.
          streamAppend(p, "value AS ID", "named_struct('A', 1, 'b', 'x') AS s", c)
          checkAnswer(sql("SELECT id, s.a, s.b, c, p FROM t"), Row(1L, 1, "x", "y  ", 2))
        }
        // Collations, and CHAR/VARCHAR with their lengths, do not matter either.
        withTable("t") {
          sql("CREATE TABLE t (a STRING COLLATE UTF8_LCASE, b STRING) " +
            "USING org.apache.spark.sql.hive.orc")
          streamAppend("'A' AS a", "'B' COLLATE UTF8_LCASE AS b")
          checkAnswer(spark.table("t"), Row("A", "B"))
        }
        withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
          withTable("t") {
            sql("CREATE TABLE t (a CHAR(3), b STRING) USING org.apache.spark.sql.hive.orc")
            streamAppend("'abc' AS a", "CAST('de' AS VARCHAR(5)) AS b")
            checkAnswer(spark.table("t"), Row("abc", "de"))
          }
        }
      }
    }
  }

  test("SPARK-44677: native ORC cannot append to a Hive ORC table with columns differing in case") {
    def batchAppend(provider: String, columns: String*): Unit =
      spark.range(1).selectExpr(columns: _*).write.format(provider).mode("append")
        .saveAsTable("t")

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val columns = Seq("1L AS id", "11L AS ID")
      withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "native") {
        withTable("t") {
          sql("CREATE TABLE t (id BIGINT, ID BIGINT) USING org.apache.spark.sql.hive.orc")
          checkHiveOrcMismatch("orc")(batchAppend("orc", columns: _*))
          checkHiveOrcMismatch("orc")(streamAppend(columns: _*))
          // The provider of the table is still accepted.
          batchAppend("org.apache.spark.sql.hive.orc", columns: _*)
          assert(spark.table("t").count() === 1)
        }
        // The Hive ORC reader can tell nested fields apart, and does not read partition columns
        // from the files.
        val nestedColumns = Seq("1L AS id", "named_struct('a', 2L, 'A', 12L) AS s", "11L AS ID")
        Seq[() => Unit](
          () => spark.range(1).selectExpr(nestedColumns: _*).write.format("orc").mode("append")
            .partitionBy("ID").saveAsTable("t"),
          () => streamAppend(nestedColumns: _*)).foreach { append =>
          withTable("t") {
            sql("CREATE TABLE t (id BIGINT, s STRUCT<a: BIGINT, A: BIGINT>, ID BIGINT) " +
              "USING org.apache.spark.sql.hive.orc PARTITIONED BY (ID)")
            append()
            checkAnswer(sql("SELECT id, s.a, s.A, ID FROM t"), Row(1L, 2L, 12L, 11L))
          }
        }
      }
      withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
        withTable("t") {
          sql("CREATE TABLE t (id BIGINT, ID BIGINT) USING org.apache.spark.sql.hive.orc")
          checkHiveOrcMismatch("orc")(streamAppend(columns: _*))
          // `orc` is the format of the table here, not a migration.
          batchAppend("orc", columns: _*)
          assert(spark.table("t").count() === 1)
        }
      }
    }
  }

  test("SPARK-22267 Spark SQL incorrectly reads ORC files when column order is different") {
    Seq("native", "hive").foreach { orcImpl =>
      withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> orcImpl) {
        withTempPath { f =>
          val path = f.getCanonicalPath
          Seq(1 -> 2).toDF("c1", "c2").write.orc(path)
          checkAnswer(spark.read.orc(path), Row(1, 2))

          Seq(true, false).foreach { convertMetastoreOrc =>
            withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> convertMetastoreOrc.toString) {
              withTable("t") {
                sql(s"CREATE EXTERNAL TABLE t(c2 INT, c1 INT) STORED AS ORC LOCATION '$path'")
                checkAnswer(spark.table("t"), Row(2, 1))
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-19809 NullPointerException on zero-size ORC file") {
    Seq("native", "hive").foreach { orcImpl =>
      withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> orcImpl) {
        withTempPath { dir =>
          withTable("spark_19809") {
            sql(s"CREATE TABLE spark_19809(a int) STORED AS ORC LOCATION '$dir'")
            Utils.touch(new File(s"${dir.getCanonicalPath}", "zero.orc"))

            Seq(true, false).foreach { convertMetastoreOrc =>
              withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> convertMetastoreOrc.toString) {
                checkAnswer(spark.table("spark_19809"), Seq.empty)
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-23340 Empty float/double array columns raise EOFException") {
    withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> "false") {
      withTable("spark_23340") {
        sql("CREATE TABLE spark_23340(a array<float>, b array<double>) STORED AS ORC")
        sql("INSERT INTO spark_23340 VALUES (array(), array())")
        checkAnswer(spark.table("spark_23340"), Seq(Row(Array.empty[Float], Array.empty[Double])))
      }
    }
  }

  test("SPARK-26437 Can not query decimal type when value is 0") {
    withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> "false") {
      withTable("spark_26437") {
        sql("CREATE TABLE spark_26437 STORED AS ORCFILE AS SELECT 0.00 AS c1")
        checkAnswer(spark.table("spark_26437"), Seq(Row(0.00)))
      }
    }
  }

  private def getCachedDataSourceTable(table: TableIdentifier) = {
    spark.sessionState.catalog.asInstanceOf[HiveSessionCatalog].metastoreCatalog
      .getCachedDataSourceTable(table)
  }

  test("SPARK-28573 ORC conversation could be applied for partitioned table insertion") {
    withTempView("single") {
      val singleRowDF = Seq((0, "foo")).toDF("key", "value")
      singleRowDF.createOrReplaceTempView("single")
      Seq("true", "false").foreach { conversion =>
        withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> "true",
          HiveUtils.CONVERT_INSERTING_PARTITIONED_TABLE.key -> conversion) {
          withTable("dummy_orc_partitioned") {
            spark.sql(
              s"""
                 |CREATE TABLE dummy_orc_partitioned(key INT, value STRING)
                 |PARTITIONED by (`date` STRING)
                 |STORED AS ORC
                 """.stripMargin)

            spark.sql(
              s"""
                 |INSERT INTO TABLE dummy_orc_partitioned
                 |PARTITION (`date` = '2019-04-01')
                 |SELECT key, value FROM single
                 """.stripMargin)

            val orcPartitionedTable = TableIdentifier("dummy_orc_partitioned", Some("default"))
            if (conversion == "true") {
              // if converted, we refresh the cached relation.
              assert(getCachedDataSourceTable(orcPartitionedTable) === null)
            } else {
              // otherwise, not cached.
              assert(getCachedDataSourceTable(orcPartitionedTable) === null)
            }

            val df = spark.sql("SELECT key, value FROM dummy_orc_partitioned WHERE key=0")
            checkAnswer(df, singleRowDF)
          }
        }
      }
    }
  }

  test("SPARK-47850 ORC conversation could be applied for unpartitioned table insertion") {
    withTempView("single") {
      val singleRowDF = Seq((0, "foo")).toDF("key", "value")
      singleRowDF.createOrReplaceTempView("single")
      Seq("true", "false").foreach { conversion =>
        withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> "true",
          HiveUtils.CONVERT_INSERTING_UNPARTITIONED_TABLE.key -> conversion) {
          withTable("dummy_orc_unpartitioned") {
            spark.sql(
              s"""
                 |CREATE TABLE dummy_orc_unpartitioned(key INT, value STRING)
                 |STORED AS ORC
                 """.stripMargin)

            spark.sql(
              s"""
                 |INSERT INTO TABLE dummy_orc_unpartitioned
                 |SELECT key, value FROM single
                 """.stripMargin)

            val orcUnpartitionedTable = TableIdentifier("dummy_orc_unpartitioned", Some("default"))
            if (conversion == "true") {
              // if converted, we refresh the cached relation.
              assert(getCachedDataSourceTable(orcUnpartitionedTable) === null)
            } else {
              // otherwise, not cached.
              assert(getCachedDataSourceTable(orcUnpartitionedTable) === null)
            }

            val df = spark.sql("SELECT key, value FROM dummy_orc_unpartitioned WHERE key=0")
            checkAnswer(df, singleRowDF)
          }
        }
      }
    }
  }

  test("SPARK-32234 read ORC table with column names all starting with '_col'") {
    Seq("native", "hive").foreach { orcImpl =>
      Seq("false", "true").foreach { vectorized =>
        withSQLConf(
          SQLConf.ORC_IMPLEMENTATION.key -> orcImpl,
          SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized) {
          withTable("test_hive_orc_impl") {
            spark.sql(
              s"""
                 | CREATE TABLE test_hive_orc_impl
                 | (_col1 INT, _col2 STRING, _col3 INT)
                 | STORED AS ORC
               """.stripMargin)
            spark.sql(
              s"""
                 | INSERT INTO
                 | test_hive_orc_impl
                 | VALUES(9, '12', 2020)
               """.stripMargin)

            val df = spark.sql("SELECT _col2 FROM test_hive_orc_impl")
            checkAnswer(df, Row("12"))
          }
        }
      }
    }
  }

  test("SPARK-32864: Support ORC forced positional evolution") {
    Seq("native", "hive").foreach { orcImpl =>
      Seq(true, false).foreach { forcePositionalEvolution =>
        Seq(true, false).foreach { convertMetastore =>
          withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> orcImpl,
            OrcConf.FORCE_POSITIONAL_EVOLUTION.getAttribute -> forcePositionalEvolution.toString,
            HiveUtils.CONVERT_METASTORE_ORC.key -> convertMetastore.toString) {
            withTempPath { f =>
              val path = f.getCanonicalPath
              Seq[(Integer, Integer)]((1, 2), (3, 4), (5, 6), (null, null))
                .toDF("c1", "c2").write.orc(path)
              val correctAnswer = Seq(Row(1, 2), Row(3, 4), Row(5, 6), Row(null, null))
              checkAnswer(spark.read.orc(path), correctAnswer)

              withTable("t") {
                sql(s"CREATE EXTERNAL TABLE t(c3 INT, c2 INT) STORED AS ORC LOCATION '$path'")

                val expected = if (forcePositionalEvolution) {
                  correctAnswer
                } else {
                  Seq(Row(null, 2), Row(null, 4), Row(null, 6), Row(null, null))
                }

                checkAnswer(spark.table("t"), expected)
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-32864: Support ORC forced positional evolution with partitioned table") {
    Seq("native", "hive").foreach { orcImpl =>
      Seq(true, false).foreach { forcePositionalEvolution =>
        Seq(true, false).foreach { convertMetastore =>
          withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> orcImpl,
            OrcConf.FORCE_POSITIONAL_EVOLUTION.getAttribute -> forcePositionalEvolution.toString,
            HiveUtils.CONVERT_METASTORE_ORC.key -> convertMetastore.toString) {
            withTempPath { f =>
              val path = f.getCanonicalPath
              Seq[(Integer, Integer, Integer)]((1, 2, 1), (3, 4, 2), (5, 6, 3), (null, null, 4))
                .toDF("c1", "c2", "p").write.partitionBy("p").orc(path)
              val correctAnswer = Seq(Row(1, 2, 1), Row(3, 4, 2), Row(5, 6, 3), Row(null, null, 4))
              checkAnswer(spark.read.orc(path), correctAnswer)

              withTable("t") {
                sql(
                  s"""
                     |CREATE EXTERNAL TABLE t(c3 INT, c2 INT)
                     |PARTITIONED BY (p int)
                     |STORED AS ORC
                     |LOCATION '$path'
                     |""".stripMargin)
                sql("MSCK REPAIR TABLE t")
                val expected = if (forcePositionalEvolution) {
                  correctAnswer
                } else {
                  Seq(Row(null, 2, 1), Row(null, 4, 2), Row(null, 6, 3), Row(null, null, 4))
                }

                checkAnswer(spark.table("t"), expected)
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-49094: ignoreCorruptFiles works for hive orc w/ mergeSchema off") {
    withTempDir { dir =>
      val basePath = dir.getCanonicalPath
      spark.range(0, 1).toDF("a").write.orc(new Path(basePath, "foo=1").toString)
      spark.range(0, 1).toDF("b").write.json(new Path(basePath, "foo=2").toString)

      withSQLConf(
        SQLConf.IGNORE_CORRUPT_FILES.key -> "false",
        SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
        Seq(true, false).foreach { mergeSchema =>
          checkAnswer(spark.read
            .option("mergeSchema", value = mergeSchema)
            .option("ignoreCorruptFiles", value = true)
            .orc(basePath), Row(0L, 1))
        }
      }
    }
  }

  test("SPARK-51590: unsupported the TIME data types in Hive ORC") {
    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
      withTempDir { dir =>
        val tempDir = new File(dir, "files").getCanonicalPath
        checkError(
          exception = intercept[AnalysisException] {
            sql("select time'12:01:02' as t")
              .write.format("orc").mode("overwrite").save(tempDir)
          },
          condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
          parameters = Map(
            "columnName" -> "`t`",
            "columnType" -> s"\"${TimeType().sql}\"",
            "format" -> "ORC"))
      }
    }
  }

  test("SPARK-60519: geospatial types are unsupported in Hive ORC") {
    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
      withTempDir { dir =>
        val tempDir = new File(dir, "files").getCanonicalPath
        // WKB of POINT(1 2).
        val wkb = "0101000000000000000000F03F0000000000000040"
        Seq(
          s"ST_GeomFromWKB(X'$wkb', 4326)" -> GeometryType(4326),
          s"ST_GeogFromWKB(X'$wkb')" -> GeographyType(4326)).foreach { case (expr, dt) =>
          val expectedParams = Map(
            "columnName" -> "`g`",
            "columnType" -> s"\"${dt.sql}\"",
            "format" -> "ORC")
          // write path
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"select $expr as g").write.format("orc").mode("overwrite").save(tempDir)
            },
            condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
            parameters = expectedParams)
          // read path
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"select X'$wkb' as g").write.format("orc").mode("overwrite").save(tempDir)
              spark.read.schema(s"g ${dt.sql}").format("orc").load(tempDir).collect()
            },
            condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
            parameters = expectedParams)
          // CREATE TABLE
          withTable("t") {
            checkError(
              exception = intercept[AnalysisException] {
                sql(s"CREATE TABLE t (g ${dt.sql}) USING ORC")
              },
              condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
              parameters = expectedParams)
          }
        }
      }
    }
  }
}
