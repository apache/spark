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

package org.apache.spark.sql.streaming.test

import java.io.File
import java.util

import org.apache.hadoop.fs.Path
import org.scalatest.BeforeAndAfter

import org.apache.spark.sql.{AnalysisException, DataFrame, Row, SaveMode}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.{FakeV2Provider, FakeV2ProviderWithCustomSchema, InMemoryTableSessionCatalog}
import org.apache.spark.sql.connector.catalog.{Column, Identifier, InMemoryTable, InMemoryTableCatalog, MetadataColumn, SupportsMetadataColumns, SupportsRead, Table, TableCapability, TableInfo, V2TableWithV1Fallback}
import org.apache.spark.sql.connector.expressions.{ClusterByTransform, FieldReference, Transform}
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder, SupportsPushDownRequiredColumns}
import org.apache.spark.sql.connector.read.streaming.MicroBatchStream
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, MemoryStreamScanBuilder, StreamingQueryWrapper}
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.sql.streaming.sources.FakeScanBuilder
import org.apache.spark.sql.types.{DataType, IntegerType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.util.Utils

@SlowSQLTest
class DataStreamTableAPISuite extends StreamTest with BeforeAndAfter {
  import testImplicits._
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  before {
    spark.conf.set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)
    spark.conf.set("spark.sql.catalog.teststream", classOf[InMemoryStreamTableCatalog].getName)
  }

  after {
    spark.sessionState.catalogManager.reset()
    spark.sessionState.conf.clear()
    sqlContext.streams.active.foreach(_.stop())
  }

  test("read: table API with file source") {
    Seq("parquet", "").foreach { source =>
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> source) {
        withTempDir { tempDir =>
          val tblName = "my_table"
          val dir = tempDir.getAbsolutePath
          withTable(tblName) {
            spark.range(3).write.format("parquet").option("path", dir).saveAsTable(tblName)

            testStream(spark.readStream.table(tblName))(
              ProcessAllAvailable(),
              CheckAnswer(Row(0), Row(1), Row(2))
            )
          }
        }
      }
    }
  }

  test("read: read non-exist table") {
    val e = intercept[AnalysisException] {
      spark.readStream.table("non_exist_table")
    }
    checkErrorTableNotFound(e, "`non_exist_table`")
  }

  test("read: time travel @-syntax is unsupported for streaming") {
    checkError(
      exception = intercept[AnalysisException] {
        spark.readStream.table("t@v1")
      },
      condition = "UNSUPPORTED_FEATURE.TIME_TRAVEL",
      parameters = Map("relationId" -> "`t`"))
    checkError(
      exception = intercept[AnalysisException] {
        spark.readStream.table("t@20190129003758000")
      },
      condition = "UNSUPPORTED_FEATURE.TIME_TRAVEL",
      parameters = Map("relationId" -> "`t`"))
  }

  test("read: stream table API with temp view") {
    val tblName = "my_table"
    val stream = MemoryStream[Int]
    withTable(tblName) {
      stream.toDF().createOrReplaceTempView(tblName)

      testStream(spark.readStream.table(tblName)) (
        AddData(stream, 1, 2, 3),
        CheckLastBatch(1, 2, 3),
        AddData(stream, 4, 5),
        CheckLastBatch(4, 5)
      )
    }
  }

  test("read: stream table API with non-streaming temp view") {
    val tblName = "my_table"
    withTempView(tblName) {
      spark.range(3).createOrReplaceTempView(tblName)
      checkError(
        exception = intercept[AnalysisException] {
          spark.readStream.table(tblName)
        },
        condition = "CANNOT_READ_VIEW_AS_STREAM.BATCH_TEMP_VIEW",
        sqlState = "42KDE",
        parameters = Map("viewName" -> s"`$tblName`"))
    }
  }

  test("read: stream table API with permanent view") {
    val viewName = "my_view"
    withView(viewName) {
      spark.sql(s"CREATE VIEW $viewName AS SELECT 1 AS a")
      checkError(
        exception = intercept[AnalysisException] {
          spark.readStream.table(viewName)
        },
        condition = "CANNOT_READ_VIEW_AS_STREAM.PERMANENT_VIEW",
        sqlState = "42KDE",
        parameters = Map("viewName" -> s"`spark_catalog`.`default`.`$viewName`"))
    }
  }

  test("read: read table without streaming capability support") {
    withSQLConf("spark.sql.catalog.testcat" ->
        classOf[DataStreamTableAPISuite.NonStreamingInMemoryTableCatalog].getName) {
      val tableIdentifier = "testcat.table_name"

      spark.sql(s"CREATE TABLE $tableIdentifier (id bigint, data string) USING foo")

      checkError(
        exception = intercept[AnalysisException] {
          spark.readStream.table(tableIdentifier)
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`testcat`.`table_name`",
          "operation" -> "either micro-batch or continuous scan"
        )
      )
    }
  }

  test("read: read table with custom catalog") {
    val tblName = "teststream.table_name"
    withTable(tblName) {
      spark.sql(s"CREATE TABLE $tblName (data int) USING foo")
      val stream = MemoryStream[Int]
      val testCatalog = spark.sessionState.catalogManager.catalog("teststream").asTableCatalog
      val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
      table.asInstanceOf[InMemoryStreamTable].setStream(stream)

      testStream(spark.readStream.table(tblName)) (
        AddData(stream, 1, 2, 3),
        CheckLastBatch(1, 2, 3),
        AddData(stream, 4, 5),
        CheckLastBatch(4, 5)
      )
    }
  }

  test("read: read table with custom catalog & namespace") {
    spark.sql("CREATE NAMESPACE teststream.ns")

    val tblName = "teststream.ns.table_name"
    withTable(tblName) {
      spark.sql(s"CREATE TABLE $tblName (data int) USING foo")
      val stream = MemoryStream[Int]
      val testCatalog = spark.sessionState.catalogManager.catalog("teststream").asTableCatalog
      val table = testCatalog.loadTable(Identifier.of(Array("ns"), "table_name"))
      table.asInstanceOf[InMemoryStreamTable].setStream(stream)

      testStream(spark.readStream.table(tblName)) (
        AddData(stream, 1, 2, 3),
        CheckLastBatch(1, 2, 3),
        AddData(stream, 4, 5),
        CheckLastBatch(4, 5)
      )
    }
  }

  test("read: fallback to V1 relation") {
    val tblName = DataStreamTableAPISuite.V1FallbackTestTableName
    spark.conf.set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key,
      classOf[InMemoryStreamTableCatalog].getName)
    val v2Source = classOf[FakeV2Provider].getName
    withTempDir { tempDir =>
      withTable(tblName) {
        spark.sql(s"CREATE TABLE $tblName (data int) USING $v2Source")

        // Check the StreamingRelationV2 has been replaced by StreamingRelation
        val exists = spark.readStream.option("path", tempDir.getCanonicalPath).table(tblName)
          .queryExecution.analyzed.exists(_.isInstanceOf[StreamingRelationV2])
        assert(!exists)
      }
    }
  }

  for ((scanEnabled, standard, padding) <- Seq(
      (true, true, true), (true, false, true), (true, false, false), (false, false, false))) {
    test("SPARK-62533: CHAR/VARCHAR values from a V2 stream with file fallback " +
        s"(scanEnabled=$scanEnabled, standard=$standard, padding=$padding)") {
      withTempDir { dir =>
        val input = new File(dir, "input")
        val checkpoint = new File(dir, "checkpoint")
        val schema = CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(
          StructType.fromDDL("id INT, c CHAR(3), v VARCHAR(2)"))

        // Check both ways a file batch can apply its own stricter checks: in its scan, or in a
        // projection. On restart only the new file should be read, under the same analyzed policy.
        val startInScan = if (!standard && padding) Seq(true, false) else Seq(true)
        startInScan.zipWithIndex.foreach { case (inScan, id) =>
          Seq((id, "a", "xy  ")).toDF("id", "c", "v").write.mode("append")
            .parquet(input.getCanonicalPath)
          val session = spark.newSession()
          session.conf.set("spark.sql.catalog.teststream",
            classOf[InMemoryStreamTableCatalog].getName)
          session.sessionState.catalogManager.catalog("teststream")
            .asInstanceOf[InMemoryStreamTableCatalog].registerFileFallback(input, "parquet", schema)
          session.conf.set(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key, scanEnabled)
          session.conf.set(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key, standard)
          session.conf.set(SQLConf.READ_SIDE_CHAR_PADDING.key, padding)
          session.conf.set(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, false)
          session.conf.set(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key, false)
          val df = session.readStream.table("teststream.char_fallback")
            .selectExpr("id", "hex(c)", "hex(v)")
          assert(df.queryExecution.analyzed.exists(_.isInstanceOf[StreamingRelationV2]))
          // With the switch off at analysis the V1 file reader keeps its stream-start semantics.
          val standardAtStart = !standard
          val check = if (scanEnabled) standard else standardAtStart
          testStream(df)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath, additionalConfs = Map(
              SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
              SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardAtStart.toString,
              SQLConf.READ_SIDE_CHAR_PADDING.key -> "false")),
            ProcessAllAvailable(),
            CheckAnswer(Row(id, if (check || padding) "612020" else "61",
              if (check) "7879" else "78792020")))
        }
      }
    }
  }

  test("SPARK-62533: a CSV fallback reads first-class CHAR fields with a matching schema") {
    withTempPath { input =>
      Seq("1,abc", "2,a").toDF().coalesce(1).write.text(input.getCanonicalPath)
      val schema = StructType.fromDDL("id INT, c CHAR(3)")
      spark.sessionState.catalogManager.catalog("teststream")
        .asInstanceOf[InMemoryStreamTableCatalog].registerFileFallback(input, "csv", schema)
      for (scanEnabled <- Seq(false, true)) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> scanEnabled.toString,
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
            SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
            SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
          val df = spark.readStream.table("teststream.char_fallback").selectExpr("octet_length(c)")
          // A legacy CSV reader pads CHAR while parsing. The analyzed V2 raw read must not.
          testStream(df)(ProcessAllAvailable(),
            CheckAnswer(Row(3), Row(if (scanEnabled) 1 else 3)))
        }
      }
    }
  }

  test("write: write to table with custom catalog & no namespace") {
    val tableIdentifier = "testcat.table_name"

    withTable(tableIdentifier) {
      spark.sql(s"CREATE TABLE $tableIdentifier (id bigint, data string) USING foo")
      checkAnswer(spark.table(tableIdentifier), Seq.empty)

      runTestWithStreamAppend(tableIdentifier)
    }
  }

  test("write: write to table with custom catalog & namespace") {
    spark.sql("CREATE NAMESPACE testcat.ns")
    val tableIdentifier = "testcat.ns.table_name"

    withTable(tableIdentifier) {
      spark.sql(s"CREATE TABLE $tableIdentifier (id bigint, data string) USING foo")
      checkAnswer(spark.table(tableIdentifier), Seq.empty)

      runTestWithStreamAppend(tableIdentifier)
    }
  }

  test("write: write to table with default session catalog") {
    val v2Source = classOf[FakeV2ProviderWithCustomSchema].getName
    spark.conf.set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key,
      classOf[InMemoryTableSessionCatalog].getName)

    spark.sql("CREATE NAMESPACE ns")

    val tableIdentifier = "ns.table_name"
    withTable(tableIdentifier) {
      spark.sql(s"CREATE TABLE $tableIdentifier (id bigint, data string) USING $v2Source")
      checkAnswer(spark.table(tableIdentifier), Seq.empty)

      runTestWithStreamAppend(tableIdentifier)
    }
  }

  test("write: write to non-exist table with custom catalog") {
    val tableIdentifier = "testcat.nonexistenttable"

    withTable(tableIdentifier) {
      runTestWithStreamAppend(tableIdentifier)
    }
  }

  test("write: write to temporary view isn't allowed yet") {
    val tableIdentifier = "testcat.table_name"
    val tempViewIdentifier = "temp_view"

    spark.sql(s"CREATE TABLE $tableIdentifier (id bigint, data string) USING foo")
    checkAnswer(spark.table(tableIdentifier), Seq.empty)

    spark.table(tableIdentifier).createOrReplaceTempView(tempViewIdentifier)

    withTempDir { checkpointDir =>
      checkError(
        exception = intercept[AnalysisException] {
          runStreamQueryAppendMode(tempViewIdentifier, checkpointDir, Seq.empty, Seq.empty)
        },
        condition = "VIEW_WRITE_NOT_ALLOWED",
        sqlState = "42809",
        parameters = Map("name" -> tempViewIdentifier))
    }
  }

  test("write: write to view shouldn't be allowed") {
    val tableIdentifier = "testcat.table_name"
    val viewIdentifier = "table_view"

    spark.sql(s"CREATE TABLE $tableIdentifier (id bigint, data string) USING foo")
    checkAnswer(spark.table(tableIdentifier), Seq.empty)

    spark.sql(s"CREATE VIEW $viewIdentifier AS SELECT id, data FROM $tableIdentifier")

    withTempDir { checkpointDir =>
      checkError(
        exception = intercept[AnalysisException] {
          runStreamQueryAppendMode(viewIdentifier, checkpointDir, Seq.empty, Seq.empty)
        },
        condition = "VIEW_WRITE_NOT_ALLOWED",
        sqlState = "42809",
        parameters = Map("name" -> s"`spark_catalog`.`default`.`$viewIdentifier`"))
    }
  }

  test("write: write to an external table") {
    withTempDir { dir =>
      val tableName = "stream_test"
      withTable(tableName) {
        checkForStreamTable(Some(dir), tableName)
      }
    }
  }

  test("write: write to a managed table") {
    val tableName = "stream_test"
    withTable(tableName) {
      checkForStreamTable(None, tableName)
    }
  }

  test("write: write to an external table with existing path") {
    withTempDir { dir =>
      val tableName = "stream_test"
      withTable(tableName) {
        // The file written by batch will not be seen after the table was written by a streaming
        // query. This is because we load files from the metadata log instead of listing them
        // using HDFS API.
        Seq(4, 5, 6).toDF("value").write.format("parquet")
          .option("path", dir.getCanonicalPath).saveAsTable(tableName)

        checkForStreamTable(Some(dir), tableName)
      }
    }
  }

  test("write: write to a managed table with existing path") {
    val tableName = "stream_test"
    withTable(tableName) {
      // The file written by batch will not be seen after the table was written by a streaming
      // query. This is because we load files from the metadata log instead of listing them
      // using HDFS API.
      Seq(4, 5, 6).toDF("value").write.format("parquet").saveAsTable(tableName)

      checkForStreamTable(None, tableName)
    }
  }

  test("write: write to an external path and create table") {
    withTempDir { dir =>
      val tableName = "stream_test"
      withTable(tableName) {
        // The file written by batch will not be seen after the table was written by a streaming
        // query. This is because we load files from the metadata log instead of listing them
        // using HDFS API.
        Seq(4, 5, 6).toDF("value").write
          .mode("append").format("parquet").save(dir.getCanonicalPath)

        checkForStreamTable(Some(dir), tableName)
      }
    }
  }

  test("write: write to table with different format shouldn't be allowed") {
    val tableName = "stream_test"

    spark.sql(s"CREATE TABLE $tableName (id bigint, data string) USING json")
    checkAnswer(spark.table(tableName), Seq.empty)

    withTempDir { checkpointDir =>
      checkError(
        exception = intercept[AnalysisException] {
          runStreamQueryAppendMode(tableName, checkpointDir, Seq.empty, Seq.empty)
        },
        condition = "TABLE_FORMAT_MISMATCH",
        sqlState = "42KD7",
        parameters = Map(
          "tableName" -> s"`spark_catalog`.`default`.`$tableName`",
          "specifiedFormat" -> "'parquet'",
          "existingFormat" -> "'json'"))
    }
  }

  test("write: write to a table without streaming write support") {
    val tableIdentifier = "teststream.table_name"
    withTable(tableIdentifier) {
      spark.sql(s"CREATE TABLE $tableIdentifier (id bigint, data string) USING foo")
      withTempDir { checkpointDir =>
        checkError(
          exception = intercept[AnalysisException] {
            runStreamQueryAppendMode(tableIdentifier, checkpointDir, Seq.empty, Seq.empty)
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          sqlState = "0A000",
          parameters = Map(
            "tableName" -> "`teststream`.`table_name`",
            "operation" -> "streaming write"))
      }
    }
  }

  test("SPARK-60665: write to a partitioned table with the partitioning of the table") {
    def writeAndCheck(tableName: String, partitionColumns: Option[Seq[String]]): Unit = {
      withTempDir { checkpointDir =>
        val input = MemoryStream[Int]
        val writer = input.toDF().selectExpr("value AS i", "value % 2 AS p")
          .writeStream
          .format("parquet")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
        val query = partitionColumns.map(cols => writer.partitionBy(cols: _*)).getOrElse(writer)
          .toTable(tableName)
        try {
          input.addData(1, 2)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
      }
      checkAnswer(spark.table(tableName), Seq(Row(1, 1), Row(2, 0)))
      assert(spark.table(tableName).inputFiles.map(new Path(_).getParent.getName).toSet ===
        Set("p=0", "p=1"))
    }

    val tableName = "partition_test"
    // An empty `partitionBy()` is the same as no `partitionBy`, which Spark Connect always sends.
    Seq(None, Some(Seq.empty[String]), Some(Seq("P"))).foreach { partitionColumns =>
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName (i INT, p INT) USING parquet PARTITIONED BY (p)")
        writeAndCheck(tableName, partitionColumns)
      }
    }
    withTable(tableName) {
      writeAndCheck(tableName, Some(Seq("p")))
      assert(spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
        .partitionColumnNames === Seq("p"))
    }
  }

  test("SPARK-60665: write to an existing table with mismatched partitioning") {
    val tableName = "partition_test"
    val df = MemoryStream[Int].toDF().selectExpr("value AS i", "value % 2 AS p")
    def startQuery(data: DataFrame, partitionColumns: Option[Seq[String]]): Unit = {
      withTempDir { checkpointDir =>
        val writer = data.writeStream
          .format("parquet")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
        partitionColumns.map(cols => writer.partitionBy(cols: _*)).getOrElse(writer)
          .toTable(tableName)
      }
    }

    Seq(
      "PARTITIONED BY (p)" -> Seq("i"),
      "PARTITIONED BY (p)" -> Seq("i", "p"),
      "" -> Seq("p")).foreach { case (partitionSpec, partitionColumns) =>
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName (i INT, p INT) USING parquet $partitionSpec")
        checkError(
          exception = intercept[AnalysisException] {
            startQuery(df, Some(partitionColumns))
          },
          condition = "PARTITION_COLUMNS_MISMATCH",
          sqlState = "42P10",
          parameters = Map(
            "tableName" -> s"`spark_catalog`.`default`.`$tableName`",
            "specifiedPartitionColumns" -> partitionColumns.map(c => s"`$c`").mkString(", "),
            "existingPartitionColumns" -> (if (partitionSpec.isEmpty) "" else "`p`")))
      }
    }

    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (i INT, p INT) USING parquet PARTITIONED BY (p)")
      checkError(
        exception = intercept[AnalysisException] {
          startQuery(df, Some(Seq("x")))
        },
        condition = "COLUMN_NOT_DEFINED_IN_TABLE",
        parameters = Map(
          "colType" -> "partition",
          "colName" -> "`x`",
          "tableName" -> s"`spark_catalog`.`default`.`$tableName`",
          "tableCols" -> "`i`, `p`"))
      checkError(
        exception = intercept[AnalysisException] {
          startQuery(df.select("i"), None)
        },
        condition = "COLUMN_NOT_FOUND_IN_EXISTING_COLUMNS",
        sqlState = "42703",
        parameters = Map(
          "columnType" -> "Partition",
          "columnName" -> "`p`",
          "validColumnNames" -> "`i`"))
    }
  }

  test("SPARK-60665: partitionBy of an existing table keeps the order of the partition columns") {
    val tableName = "partition_test"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (i INT, a INT, b INT) USING parquet PARTITIONED BY (a, b)")
      withTempDir { checkpointDir =>
        val input = MemoryStream[Int]
        val writer = input.toDF().selectExpr("value AS i", "value % 2 AS a", "value % 3 AS b")
          .writeStream
          .format("parquet")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
        checkError(
          exception = intercept[AnalysisException] {
            writer.partitionBy("b", "a").toTable(tableName)
          },
          condition = "PARTITION_COLUMNS_MISMATCH",
          sqlState = "42P10",
          parameters = Map(
            "tableName" -> s"`spark_catalog`.`default`.`$tableName`",
            "specifiedPartitionColumns" -> "`b`, `a`",
            "existingPartitionColumns" -> "`a`, `b`"))
        val query = writer.partitionBy("a", "b").toTable(tableName)
        try {
          input.addData(1, 2, 3)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
      }
      checkAnswer(spark.table(tableName), Seq(Row(1, 1, 1), Row(2, 0, 2), Row(3, 1, 0)))
      assert(spark.table(tableName).inputFiles.map { file =>
        val dir = new Path(file).getParent
        s"${dir.getParent.getName}/${dir.getName}"
      }.toSet === Set("a=1/b=1", "a=0/b=2", "a=1/b=0"))
    }
  }

  test("SPARK-60665: do not write to a table in a layout different from its committed files") {
    val tableName = "layout_test"
    // Writes to the location of the table with the given partitioning like `toTable` did before.
    def writeToPath(path: String, partitionColumns: Seq[String]): Unit = {
      withTempDir { checkpointDir =>
        val input = MemoryStream[Int]
        val query = input.toDF().selectExpr("value AS i", "value % 2 AS p")
          .writeStream
          .format("parquet")
          .partitionBy(partitionColumns: _*)
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .start(path)
        try {
          input.addData(1, 2)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
      }
    }

    Seq(
      ("PARTITIONED BY (p)", Seq.empty[String], "", "p"),
      ("PARTITIONED BY (p)", Seq("i"), "i", "p"),
      ("", Seq("p"), "p", "")).foreach {
      case (partitionSpec, committedColumns, recordedColumns, expectedColumns) =>
        withTempDir { location =>
          withTable(tableName) {
            sql(s"CREATE TABLE $tableName (i INT, p INT) USING parquet $partitionSpec " +
              s"LOCATION '${location.toURI}'")
            writeToPath(location.getCanonicalPath, committedColumns)
            def committedFiles: Set[String] =
              Utils.recursiveList(location).filter(_.isFile).map(_.getPath).toSet
            val filesBefore = committedFiles

            withTempDir { checkpointDir =>
              checkError(
                exception = intercept[AnalysisException] {
                  MemoryStream[Int].toDF().selectExpr("value AS i", "value % 2 AS p")
                    .writeStream
                    .format("parquet")
                    .option("checkpointLocation", checkpointDir.getCanonicalPath)
                    .toTable(tableName)
                },
                condition = "STREAMING_FILE_SINK_PARTITIONING_MISMATCH",
                parameters = Map(
                  "tableName" -> s"spark_catalog.default.$tableName",
                  "recordedPartCols" -> recordedColumns,
                  "expectedPartCols" -> expectedColumns))
            }
            assert(committedFiles === filesBefore)
            if (committedColumns.isEmpty) {
              checkAnswer(spark.table(tableName), Seq(Row(1, 1), Row(2, 0)))
            }
          }
        }
    }
  }

  test("SPARK-60665: append to a table with committed files in the layout of the table") {
    val tableName = "layout_test"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (i INT, p INT) USING parquet PARTITIONED BY (p)")
      withTempDir { checkpointDir =>
        val input = MemoryStream[Int]
        // The first run commits no files, which does not record any layout. The others restart
        // the query from the same checkpoint and append to the files committed by the former.
        Seq((None, Seq.empty[Int]), (None, Seq(1, 2)), (Some(Seq("P")), Seq(3, 4)))
          .foreach { case (partitionColumns, values) =>
            val writer = input.toDF().selectExpr("value AS i", "value % 2 AS p")
              .writeStream
              .format("parquet")
              .option("checkpointLocation", checkpointDir.getCanonicalPath)
            val query = partitionColumns.map(cols => writer.partitionBy(cols: _*))
              .getOrElse(writer)
              .toTable(tableName)
            try {
              if (values.nonEmpty) {
                input.addData(values: _*)
              }
              query.processAllAvailable()
            } finally {
              query.stop()
            }
          }
      }
      checkAnswer(spark.table(tableName), Seq(Row(1, 1), Row(2, 0), Row(3, 1), Row(4, 0)))
    }
  }

  test("write: write to new table with clusterBy") {
    val tableIdentifier = "testcat.cluster_test"

    withTable(tableIdentifier) {
      runStreamAppendWithClusterBy(tableIdentifier)

      val table = spark.sessionState.catalogManager.catalog("testcat").asTableCatalog
        .loadTable(Identifier.of(Array(), "cluster_test"))
      assert(table.partitioning === Seq(ClusterByTransform(Seq(FieldReference("id")))))
    }
  }

  test("write: write to existing table with matching clustering column using clusterBy") {
    val tableIdentifier = "testcat.cluster_test"

    withTable(tableIdentifier) {
      sql(s"CREATE TABLE $tableIdentifier (id BIGINT, data STRING) CLUSTER BY (id)")
      runStreamAppendWithClusterBy(tableIdentifier)

      val table = spark.sessionState.catalogManager.catalog("testcat").asTableCatalog
        .loadTable(Identifier.of(Array(), "cluster_test"))
      assert(table.partitioning === Seq(ClusterByTransform(Seq(FieldReference("id")))))
    }
  }

  test("explain with table on DSv1 data source") {
    val tblSourceName = "tbl_src"
    val tblTargetName = "tbl_target"
    val tblSourceQualified = s"default.$tblSourceName"
    val tblTargetQualified = s"`default`.`$tblTargetName`"

    withTable(tblSourceQualified, tblTargetQualified) {
      withTempDir { dir =>
        sql(s"CREATE TABLE $tblSourceQualified (col1 string, col2 integer) USING parquet")
        sql(s"CREATE TABLE $tblTargetQualified (col1 string, col2 integer) USING parquet")

        sql(s"INSERT INTO $tblSourceQualified VALUES ('a', 1)")
        sql(s"INSERT INTO $tblSourceQualified VALUES ('b', 2)")
        sql(s"INSERT INTO $tblSourceQualified VALUES ('c', 3)")

        val df = spark.readStream.table(tblSourceQualified)
        val sq = df.writeStream
          .format("parquet")
          .option("checkpointLocation", dir.getCanonicalPath)
          .toTable(tblTargetQualified)
          .asInstanceOf[StreamingQueryWrapper].streamingQuery

        try {
          sq.processAllAvailable()

          val explainWithoutExtended = sq.explainInternal(false)
          // `extended = false` only displays the physical plan.
          assert("FileScan".r
            .findAllMatchIn(explainWithoutExtended).size === 1)
          assert(tblSourceName.r
            .findAllMatchIn(explainWithoutExtended).size === 1)

          // We have marker node for DSv1 sink only in logical node. In physical plan, there is no
          // information for DSv1 sink.

          val explainWithExtended = sq.explainInternal(true)
          // `extended = true` displays 3 logical plans (Parsed/Analyzed/Optimized) and 1 physical
          // plan.
          assert("Relation".r
            .findAllMatchIn(explainWithExtended).size === 3)
          assert("FileScan".r
            .findAllMatchIn(explainWithExtended).size === 1)
          // we don't compare with exact number since the number is also affected by SubqueryAlias
          assert(tblSourceQualified.r
            .findAllMatchIn(explainWithExtended).size >= 4)

          assert("WriteToMicroBatchDataSourceV1".r
            .findAllMatchIn(explainWithExtended).size === 2)
          assert(tblTargetQualified.r
            .findAllMatchIn(explainWithExtended).size >= 2)
        } finally {
          sq.stop()
        }
      }
    }
  }

  test("explain with table on DSv2 data source") {
    val tblSourceName = "tbl_src"
    val tblTargetName = "tbl_target"
    val tblSourceQualified = s"teststream.ns.$tblSourceName"
    val tblTargetQualified = s"testcat.ns.$tblTargetName"

    spark.sql("CREATE NAMESPACE teststream.ns")
    spark.sql("CREATE NAMESPACE testcat.ns")

    withTable(tblSourceQualified, tblTargetQualified) {
      withTempDir { dir =>
        sql(s"CREATE TABLE $tblSourceQualified (value int) USING foo")
        sql(s"CREATE TABLE $tblTargetQualified (col1 string, col2 integer) USING foo")

        val stream = MemoryStream[Int]
        val testCatalog = spark.sessionState.catalogManager.catalog("teststream").asTableCatalog
        val table = testCatalog.loadTable(Identifier.of(Array("ns"), tblSourceName))
        table.asInstanceOf[InMemoryStreamTable].setStream(stream)

        val df = spark.readStream.table(tblSourceQualified)
          .select(lit('a'), $"value")
        val sq = df.writeStream
          .option("checkpointLocation", dir.getCanonicalPath)
          .toTable(tblTargetQualified)
          .asInstanceOf[StreamingQueryWrapper].streamingQuery

        try {
          stream.addData(1, 2, 3)

          sq.processAllAvailable()

          val explainWithoutExtended = sq.explainInternal(false)
          // `extended = false` only displays the physical plan.
          // we don't guarantee the table information is available in physical plan.
          assert("MicroBatchScan".r
            .findAllMatchIn(explainWithoutExtended).size === 1)
          assert("WriteToDataSourceV2".r
            .findAllMatchIn(explainWithoutExtended).size === 1)

          val explainWithExtended = sq.explainInternal(true)
          // `extended = true` displays 3 logical plans (Parsed/Analyzed/Optimized) and 1 physical
          // plan.
          assert("StreamingDataSourceV2ScanRelation".r
            .findAllMatchIn(explainWithExtended).size === 3)
          // WriteToMicroBatchDataSource is used for both parsed and analyzed logical plan
          assert("WriteToMicroBatchDataSource".r
            .findAllMatchIn(explainWithExtended).size === 2)
          // optimizer replaces WriteToMicroBatchDataSource to WriteToDataSourceV2
          assert("WriteToDataSourceV2".r
            .findAllMatchIn(explainWithExtended).size === 2)
          assert("MicroBatchScan".r
            .findAllMatchIn(explainWithExtended).size === 1)

          assert(tblSourceQualified.r
            .findAllMatchIn(explainWithExtended).size >= 3)
          assert(tblTargetQualified.r
            .findAllMatchIn(explainWithExtended).size >= 3)
        } finally {
          sq.stop()
        }
      }
    }
  }

  test("SPARK-39940: refresh table when streaming query writes to the catalog table via DSv1") {
    withTable("tbl1", "tbl2") {
      withTempDir { dir =>
        val baseTbls = new File(dir, "tables")
        val tbl1File = new File(baseTbls, "tbl1")
        val tbl2File = new File(baseTbls, "tbl2")
        val checkpointLocation = new File(dir, "checkpoint")

        val format = "parquet"
        Seq((1, 2)).toDF("i", "d")
          .write.format(format).option("path", tbl1File.getCanonicalPath).saveAsTable("tbl1")

        val query = spark.readStream.format(format).table("tbl1")
          .writeStream.format(format)
          .option("checkpointLocation", checkpointLocation.getCanonicalPath)
          .option("path", tbl2File.getCanonicalPath)
          .toTable("tbl2")

        try {
          query.processAllAvailable()
          checkAnswer(spark.table("tbl2").sort($"i"), Seq(Row(1, 2)))

          Seq((3, 4)).toDF("i", "d")
            .write.format(format).option("path", tbl1File.getCanonicalPath)
            .mode(SaveMode.Append).saveAsTable("tbl1")

          query.processAllAvailable()
          checkAnswer(spark.table("tbl2").sort($"i"), Seq(Row(1, 2), Row(3, 4)))

          assert(query.exception.isEmpty, "No exception should happen in streaming query: " +
            s"exception - ${query.exception}")
        } finally {
          query.stop()
        }
      }
    }
  }

  test("SPARK-41040: self-union using readStream.table should not fail") {
    withTable("self_union_table") {
      spark.range(10).write.format("parquet").saveAsTable("self_union_table")
      val df = spark.readStream.format("parquet").table("self_union_table")
      val q = df.union(df).writeStream.format("noop").start()
      try {
        q.processAllAvailable()
      } finally {
        q.stop()
      }
    }
  }

  test("SPARK-44865: Test StreamingRelationV2 with metadata column") {
    val tblName = "teststream.table_name"
    withTable(tblName) {
      spark.sql(s"CREATE TABLE $tblName (data int) USING foo")
      val stream = MemoryStream[Int]
      val testCatalog = spark.sessionState.catalogManager.catalog("teststream").asTableCatalog
      val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
      table.asInstanceOf[InMemoryStreamTable].setStream(stream)
      // It will not throw UNRESOLVED_COLUMN exception because
      // we add metadata column to StreamingRelationV2
      spark.readStream.table(tblName).select("value", "_seq")
    }
  }

  test("SPARK-56132: pruneColumns called on SupportsPushDownRequiredColumns " +
      "V2 streaming scan builder") {
    val tblName = "teststream.table_name"
    withTable(tblName) {
      spark.sql(s"CREATE TABLE $tblName (data int) USING foo")
      val stream = MemoryStream[Int]
      val testCatalog = spark.sessionState.catalogManager.catalog("teststream").asTableCatalog
      val table = testCatalog.loadTable(Identifier.of(Array(), "table_name"))
        .asInstanceOf[InMemoryStreamTable]
      table.setStream(stream)

      // Wrap the table's scan builder so we can record pruneColumns calls.
      val recorded = new PrunedSchemaRecorder
      table.scanBuilderWrapper = Some(inner => new RecordingPruneScanBuilder(inner, recorded))

      withTempDir { checkpointDir =>
        val q = spark.readStream.table(tblName)
          .select("value", "_seq")
          .writeStream.format("noop")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .start()
        try {
          // logicalPlan is initialized lazily when the query thread starts; wait for it.
          eventually(timeout(streamingTimeout)) {
            assert(recorded.called,
              "pruneColumns should have been called on the streaming scan builder")
          }
          assert(recorded.schema.fieldNames.toSet === Set("value", "_seq"),
            s"Expected pruneColumns to receive {value, _seq}, got ${recorded.schema}")
        } finally {
          q.stop()
        }
      }
    }
  }

  private def checkForStreamTable(dir: Option[File], tableName: String): Unit = {
    val memory = MemoryStream[Int]
    val dsw = memory.toDS().writeStream.format("parquet")
    dir.foreach { output =>
      dsw.option("path", output.getCanonicalPath)
    }
    val sq = dsw
      .option("checkpointLocation", Utils.createTempDir().getCanonicalPath)
      .toTable(tableName)
    memory.addData(1, 2, 3)
    sq.processAllAvailable()

    checkDataset(
      spark.table(tableName).as[Int],
      1, 2, 3)
    val catalogTable = spark.sessionState.catalog.getTableMetadata(TableIdentifier(tableName))
    val path = if (dir.nonEmpty) {
      dir.get
    } else {
      new File(catalogTable.location)
    }
    checkDataset(
      spark.read.format("parquet").load(path.getCanonicalPath).as[Int],
      1, 2, 3)
  }

  private def runTestWithStreamAppend(tableIdentifier: String) = {
    withTempDir { checkpointDir =>
      val input1 = Seq((1L, "a"), (2L, "b"), (3L, "c"))
      verifyStreamAppend(tableIdentifier, checkpointDir, Seq.empty, input1, input1)

      val input2 = Seq((4L, "d"), (5L, "e"), (6L, "f"))
      verifyStreamAppend(tableIdentifier, checkpointDir, Seq(input1), input2, input1 ++ input2)
    }
  }

  private def runStreamQueryAppendMode(
      tableIdentifier: String,
      checkpointDir: File,
      prevInputs: Seq[Seq[(Long, String)]],
      newInputs: Seq[(Long, String)]): Unit = {
    val inputData = MemoryStream[(Long, String)]
    val inputDF = inputData.toDF().toDF("id", "data")

    prevInputs.foreach { inputsPerBatch =>
      inputData.addData(inputsPerBatch: _*)
    }

    val query = inputDF
      .writeStream
      .option("checkpointLocation", checkpointDir.getAbsolutePath)
      .toTable(tableIdentifier)

    inputData.addData(newInputs: _*)

    query.processAllAvailable()
    query.stop()
  }

  private def verifyStreamAppend(
      tableIdentifier: String,
      checkpointDir: File,
      prevInputs: Seq[Seq[(Long, String)]],
      newInputs: Seq[(Long, String)],
      expectedOutputs: Seq[(Long, String)]): Unit = {
    runStreamQueryAppendMode(tableIdentifier, checkpointDir, prevInputs, newInputs)
    checkAnswer(
      spark.table(tableIdentifier),
      expectedOutputs.map { case (id, data) => Row(id, data) }
    )
  }

  private def runStreamAppendWithClusterBy(tableIdentifier: String): Unit = {
    withTempDir { ckptDir =>
      val inputData = MemoryStream[(Long, String)]
      val inputDF = inputData.toDF().toDF("id", "data")

      val query = inputDF
        .writeStream
        .clusterBy("id")
        .option("checkpointLocation", ckptDir.getAbsolutePath)
        .toTable(tableIdentifier)

      inputData.addData(Seq((1L, "a"), (2L, "b"), (3L, "c")))

      query.processAllAvailable()
      query.stop()
    }
  }
}

object DataStreamTableAPISuite {
  val V1FallbackTestTableName = "fallbackV1Test"

  class NonStreamingInMemoryTableCatalog extends InMemoryTableCatalog {
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

    override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
      if (tables.containsKey(ident)) {
        throw new TableAlreadyExistsException(ident.asMultipartIdentifier)
      }
      val tableName = s"$name.${ident.quoted}"
      val table = new InMemoryTable(tableName, tableInfo.columns(), tableInfo.partitions(),
          tableInfo.properties, tableInfo.constraints()) {
        override def baseCapabiilities: Set[TableCapability] =
          super.baseCapabiilities - TableCapability.MICRO_BATCH_READ
      }
      tables.put(ident, table)
      namespaces.putIfAbsent(ident.namespace.toList, Map())
      table
    }
  }
}

class InMemoryStreamTable(override val name: String)
  extends Table
  with SupportsRead
  with SupportsMetadataColumns {
  var stream: MemoryStream[Int] = _
  var scanBuilderWrapper: Option[MemoryStreamScanBuilder => ScanBuilder] = None

  def setStream(inputData: MemoryStream[Int]): Unit = stream = inputData

  override def schema(): StructType = stream.fullSchema()

  override def capabilities(): util.Set[TableCapability] = {
    util.EnumSet.of(TableCapability.MICRO_BATCH_READ, TableCapability.CONTINUOUS_READ)
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    val inner = new MemoryStreamScanBuilder(stream)
    scanBuilderWrapper.map(_(inner)).getOrElse(inner)
  }

  private object SeqColumn extends MetadataColumn {
    override def name: String = "_seq"
    override def dataType: DataType = IntegerType
    override def comment: String = "Seq"
  }

  override val metadataColumns: Array[MetadataColumn] = Array(SeqColumn)
}

class PrunedSchemaRecorder {
  @volatile var called = false
  @volatile var schema: StructType = new StructType()
}

class RecordingPruneScanBuilder(inner: MemoryStreamScanBuilder, recorder: PrunedSchemaRecorder)
    extends ScanBuilder
    with SupportsPushDownRequiredColumns {

  override def pruneColumns(requiredSchema: StructType): Unit = {
    recorder.called = true
    recorder.schema = requiredSchema
  }

  override def build(): Scan = {
    val innerScan = inner.build()
    val prunedSchema = recorder.schema
    // Return a scan whose readSchema() reflects the pruned schema so the streaming plan
    // and scan agree on output columns. Without the fix, pruneColumns is never called and
    // readSchema() defaults to the full table schema, causing ArrayIndexOutOfBoundsException
    // when metadata columns are in the plan output but absent from the scan output.
    new Scan {
      override def readSchema(): StructType =
        if (recorder.called) prunedSchema else innerScan.readSchema()
      override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream =
        innerScan.toMicroBatchStream(checkpointLocation)
    }
  }
}

class NonStreamV2Table(override val name: String)
    extends Table with SupportsRead with V2TableWithV1Fallback {
  override def schema(): StructType = StructType(Nil)
  override def capabilities(): util.Set[TableCapability] =
    util.EnumSet.of(TableCapability.BATCH_READ)
  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = new FakeScanBuilder

  override def v1Table: CatalogTable = {
    CatalogTable(
      identifier =
        TableIdentifier(DataStreamTableAPISuite.V1FallbackTestTableName, Some("default")),
      tableType = CatalogTableType.MANAGED,
      storage = CatalogStorageFormat.empty,
      owner = null,
      schema = StructType(Nil),
      provider = Some("parquet"))
  }
}


class InMemoryStreamTableCatalog extends InMemoryTableCatalog {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  def registerFileFallback(input: File, format: String, fileSchema: StructType): Unit = {
    val ident = Identifier.of(Array.empty, "char_fallback")
    tables.put(ident, new NonStreamV2Table(ident.name()) {
      override def schema(): StructType = fileSchema
      // A micro-batch must use the V1 file source, but analysis sees the V2 declaration.
      override def capabilities(): util.Set[TableCapability] =
        util.EnumSet.of(TableCapability.CONTINUOUS_READ)
      override def v1Table: CatalogTable = super.v1Table.copy(
        identifier = TableIdentifier(ident.name(), Some("default")),
        schema = fileSchema,
        provider = Some(format),
        storage = CatalogStorageFormat.empty.copy(locationUri = Some(input.toURI)))
    })
  }

  override def createTable(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table = {
    if (tables.containsKey(ident)) {
      throw new TableAlreadyExistsException(ident.asMultipartIdentifier)
    }

    val table = if (ident.name() == DataStreamTableAPISuite.V1FallbackTestTableName) {
      new NonStreamV2Table(s"$name.${ident.quoted}")
    } else {
      new InMemoryStreamTable(s"$name.${ident.quoted}")
    }
    tables.put(ident, table)
    namespaces.putIfAbsent(ident.namespace.toList, Map())
    table
  }

  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    createTable(ident, tableInfo.columns(), tableInfo.partitions(), tableInfo.properties)
  }
}
