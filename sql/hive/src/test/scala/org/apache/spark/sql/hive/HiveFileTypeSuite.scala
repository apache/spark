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
package org.apache.spark.sql.hive

import org.apache.logging.log4j.Level

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, FileTypeDriverAccessFileSystem, QueryTest, Row}
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.types.{ArrayType, DataType, FileRef, FileType, IntegerType, StructType}

/**
 * Tests for FILE in the Hive catalog: a data source Parquet table stores FILE, and a Hive serde
 * table rejects it, as Hive has no FILE type.
 */
class HiveFileTypeSuite extends QueryTest with TestHiveSingleton {

  private val file = new FileRef("s3://bucket/a.pdf", null, 10L, "application/pdf", null)

  private def withSource(f: => Unit): Unit = {
    val schema = new StructType()
      .add("id", IntegerType)
      .add("c", FileType.external)
      .add("s", new StructType().add("g", FileType.external))
    spark.createDataFrame(
      spark.sparkContext.parallelize(Seq(Row(1, file, Row(file)), Row(2, null, null)), 1), schema)
      .createOrReplaceTempView("src")
    try f finally spark.catalog.dropTempView("src")
  }

  private def checkRejected(columnName: String, dataType: DataType)(f: => Unit): Unit = {
    checkError(
      exception = intercept[AnalysisException](f),
      condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
      parameters = Map(
        "columnName" -> s"`$columnName`",
        "columnType" -> s""""${dataType.sql}"""",
        "format" -> "Hive"))
  }

  test("the cast of a FILE to BINARY and STRING is bound in Hive commands") {
    withTempDir { dir =>
      val path = new java.io.File(dir, "a.txt")
      java.nio.file.Files.write(path.toPath, "abc".getBytes("UTF-8"))
      val schema = new StructType().add("id", IntegerType).add("c", FileType.external)
      spark.createDataFrame(
        spark.sparkContext.parallelize(Seq(Row(1, new FileRef(path.toURI.toString, null, null,
          null, null))), 1), schema).createOrReplaceTempView("refs")
      try {
        withTable("hive_ctas", "hive_ins") {
          // The Hive commands hold the query out of reach of a rule that runs after them.
          val ctas = sql("CREATE TABLE hive_ctas STORED AS PARQUET AS " +
            "SELECT id, CAST(c AS STRING) AS s FROM refs")
          val loads = ctas.queryExecution.analyzed.flatMap(_.innerChildren).flatMap {
            case q: org.apache.spark.sql.catalyst.plans.logical.LogicalPlan =>
              q.flatMap(_.expressions).flatMap(_.collect {
                case l: org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent => l
              })
            case _ => Nil
          }
          assert(loads.nonEmpty && loads.forall(_.hadoopConf.isDefined))
          checkAnswer(spark.table("hive_ctas"), Row(1, "abc"))
          sql("CREATE TABLE hive_ins (id INT, b BINARY) STORED AS PARQUET")
          sql("INSERT INTO hive_ins SELECT id, CAST(c AS BINARY) FROM refs")
          checkAnswer(spark.table("hive_ins"), Row(1, "abc".getBytes("UTF-8")))
        }
      } finally {
        spark.catalog.dropTempView("refs")
      }
    }
  }

  test("a partition filter that reads a file is not used to prune Hive partitions") {
    withTempDir { dir =>
      val x = new java.io.File(dir, "x.txt")
      java.nio.file.Files.write(x.toPath, "x".getBytes("UTF-8"))
      val xUri = FileTypeDriverAccessFileSystem.uriOf(x)
      val missing = FileTypeDriverAccessFileSystem.uriOf(new java.io.File(dir, "missing.txt"))
      def assertNoDriverAccess(): Unit = {
        assert(FileTypeDriverAccessFileSystem.driverAccesses.isEmpty,
          FileTypeDriverAccessFileSystem.driverAccesses.mkString(", "))
      }
      def stringOf(uri: String): String =
        s"CAST(CAST(named_struct('uri', '$uri', 'offset', CAST(NULL AS BIGINT), " +
          "'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), " +
          "'checksum', CAST(NULL AS STRING)) AS FILE) AS STRING)"
      withSQLConf(FileTypeDriverAccessFileSystem.conf) {
        FileTypeDriverAccessFileSystem.clear()
        withTable("ht") {
          sql("CREATE TABLE ht (id INT) PARTITIONED BY (p STRING, q STRING) STORED AS TEXTFILE")
          sql("INSERT INTO ht PARTITION (p = 'x', q = 'a') VALUES (1)")
          sql("INSERT INTO ht PARTITION (p = 'y', q = 'a') VALUES (2)")
          sql("INSERT INTO ht PARTITION (p = 'x', q = 'b') VALUES (3)")
          // The planning does not read the file, and the tasks fail on the missing one.
          val df = sql(s"SELECT id FROM ht WHERE p = ${stringOf(missing)}")
          df.queryExecution.optimizedPlan
          df.queryExecution.executedPlan
          df.explain(true)
          // The driver does not look up or open the file while it plans, as the partition pruning
          // of the Hive scan would if it evaluated the filter.
          assertNoDriverAccess()
          val e = intercept[Throwable](df.collect())
          val conditions = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).collect {
            case t: org.apache.spark.SparkThrowable => t.getCondition
          }.toSeq
          assert(conditions.contains("LOAD_FILE_ERROR.FILE_NOT_EXISTS"), conditions)
          assertNoDriverAccess()
          // The filter that reads a file stays above the scan, so that the rows of the partitions
          // that it rejects are not returned, and the other partition filter still prunes.
          checkAnswer(
            sql(s"SELECT id FROM ht WHERE q = 'a' AND p = ${stringOf(xUri)}"),
            Row(1))
          checkAnswer(
            sql(s"SELECT id FROM ht WHERE p = ${stringOf(xUri)}"),
            Seq(Row(1), Row(3)))
          withSQLConf("spark.sql.hive.metastorePartitionPruning" -> "false") {
            checkAnswer(
              sql(s"SELECT id FROM ht WHERE q = 'a' AND p = ${stringOf(xUri)}"),
              Row(1))
          }
          assertNoDriverAccess()
        }
        FileTypeDriverAccessFileSystem.clear()
      }
    }
  }

  test("a Hive partition filter whose subquery reads a file prunes the partitions") {
    withTempDir { dir =>
      val x = new java.io.File(dir, "x.txt")
      java.nio.file.Files.write(x.toPath, "x".getBytes("UTF-8"))
      val xUri = FileTypeDriverAccessFileSystem.uriOf(x)
      withSQLConf(FileTypeDriverAccessFileSystem.conf) {
        FileTypeDriverAccessFileSystem.clear()
        withTable("ht", "refs") {
          sql("CREATE TABLE ht (id INT) PARTITIONED BY (p STRING) STORED AS TEXTFILE")
          sql("INSERT INTO ht PARTITION (p = 'x') VALUES (1)")
          sql("INSERT INTO ht PARTITION (p = 'y') VALUES (2)")
          sql("CREATE TABLE refs (id INT, uri STRING) USING parquet")
          sql(s"INSERT INTO refs VALUES (1, '$xUri')")
          // The subquery has a FROM clause, as the optimizer inlines a scalar subquery over a
          // single-row SELECT without one into the filter. It runs its own plan, so its read
          // does not keep the filter from pruning.
          val df = sql("SELECT id FROM ht WHERE p = (SELECT CAST(CAST(named_struct('uri', uri, " +
            "'offset', CAST(NULL AS BIGINT), 'size', CAST(NULL AS BIGINT), " +
            "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE) " +
            "AS STRING) FROM refs WHERE id = 1)")
          checkAnswer(df, Row(1))
          val plan = df.queryExecution.executedPlan
          val aqe = new org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper {}
          val scans = aqe.collect(plan) {
            case s: org.apache.spark.sql.hive.execution.HiveTableScanExec => s
          }
          assert(scans.size === 1, plan.toString)
          assert(scans.head.partitionPruningPred.exists(
            _.exists(_.isInstanceOf[org.apache.spark.sql.execution.ScalarSubquery])),
            plan.toString)
          assert(FileTypeDriverAccessFileSystem.driverAccesses.isEmpty,
            FileTypeDriverAccessFileSystem.driverAccesses.mkString(", "))
        }
        FileTypeDriverAccessFileSystem.clear()
      }
    }
  }

  test("a data source Parquet table in the Hive catalog stores FILE") {
    withSource {
      withTable("t") {
        val logAppender = new LogAppender("FILE is reported as Hive incompatible")
        logAppender.setThreshold(Level.WARN)
        withLogAppender(logAppender) {
          sql("CREATE TABLE t (id INT, c FILE EXTERNAL, s STRUCT<g: FILE EXTERNAL>) USING parquet")
        }
        // The table is not offered to the Hive metastore in a Hive compatible format first.
        val incompatible = Seq(FileType.external, new StructType().add("g", FileType.external))
          .map(_.simpleString).mkString(", ")
        val expectedMsg = s"Hive incompatible types found: $incompatible. " +
          s"Persisting data source table `$SESSION_CATALOG_NAME`.`default`.`t` into Hive " +
          "metastore in Spark SQL specific format, which is NOT compatible with Hive."
        assert(logAppender.loggingEvents.map(_.getMessage.getFormattedMessage)
          .contains(expectedMsg))
        sql("INSERT INTO t SELECT * FROM src")
        val expected = spark.table("src").schema
        assert(spark.table("t").schema === expected)
        assert(spark.sessionState.catalog.externalCatalog.getTable("default", "t").schema ===
          expected)
        checkAnswer(spark.table("t"), Seq(Row(1, file, Row(file)), Row(2, null, null)))
        // Hive has no FILE type, so the table is stored in the Spark SQL specific format.
        val rawTable = spark.sharedState.externalCatalog.unwrapped
          .asInstanceOf[HiveExternalCatalog].client.getTable("default", "t")
        assert(!rawTable.schema.exists(_.dataType.existsRecursively(_.isInstanceOf[FileType])))
      }
    }
  }

  test("a data source table over Parquet files with a FILE of unknown mode is rejected") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.createDataFrame(spark.sparkContext.parallelize(Seq(Row(1, file)), 1),
        new StructType().add("id", IntegerType).add("c", FileType())).write.parquet(path)
      withTable("t") {
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE TABLE t USING parquet LOCATION '$path'")
          },
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`c`]"))
        assert(!spark.catalog.tableExists("t"))
      }
    }
  }

  test("a Hive serde table rejects a FILE column") {
    withSource {
      Seq("TEXTFILE", "PARQUET", "ORC").foreach { format =>
        withTable("t") {
          withClue(s"$format: ") {
            checkRejected("c", FileType.external) {
              sql(s"CREATE TABLE t (id INT, c FILE EXTERNAL) STORED AS $format")
            }
            checkRejected("c", ArrayType(FileType.external)) {
              sql(s"CREATE TABLE t (id INT, c ARRAY<FILE EXTERNAL>) STORED AS $format")
            }
            checkRejected("c", FileType.external) {
              sql(s"CREATE TABLE t STORED AS $format AS SELECT id, c FROM src")
            }
          }
        }
      }
    }
  }

  test("a write to a Hive serde directory rejects a FILE column") {
    // Without the conversion to the Parquet and ORC data sources, the write goes through the Hive
    // serde (HiveFileFormat).
    withSQLConf(HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "false") {
      withSource {
        Seq("PARQUET", "ORC").foreach { format =>
          withTempDir { dir =>
            withClue(s"$format: ") {
              // InsertIntoHiveDirCommand wraps the failure in a SparkException.
              val e = intercept[SparkException] {
                sql(
                  s"""
                     |INSERT OVERWRITE LOCAL DIRECTORY '${dir.toURI.getPath}'
                     |STORED AS $format
                     |SELECT c FROM src
                   """.stripMargin)
              }
              checkRejected("c", FileType.external) {
                throw e.getCause
              }
            }
          }
        }
      }
    }
  }
}
