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

import _root_.test.org.apache.spark.sql.connector.catalog.functions.JavaFileTypeFunction

import org.apache.spark.SparkConf
import org.apache.spark.api.python.{PythonBroadcast, PythonEvalType, SimplePythonFunction}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.catalyst.{InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.plans.logical.{Deduplicate, DeduplicateWithinWatermark, LogicalPlan, MapInPandas}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Identifier, InMemoryCatalog, TableInfo}
import org.apache.spark.sql.connector.catalog.functions.{AggregateFunction, BoundFunction, ScalarFunction, UnboundFunction}
import org.apache.spark.sql.execution.python.{UserDefinedPythonFunction, UserDefinedPythonTableFunction}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.expressions.{MutableAggregationBuffer, UserDefinedAggregateFunction}
import org.apache.spark.sql.functions.{col, lit, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode, StatefulProcessor, TimeMode, TimerValues, TTLConfig}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, DataType, FileRef, FileType, IntegerType, LongType, MapType, StringType, StructField, StructType}

/**
 * Tests the rules on where the FILE type can be used: table columns must be FILE EXTERNAL,
 * routines declare a plain FILE, and FILE is not comparable.
 */
class FileTypeRestrictionsSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)

  // A FILE without a qualifier, at the top level and nested, with the path that an error reports
  // for a column `c` of this type and the type at that path.
  private val unqualifiedFileTypes = Seq(
    ("FILE", "`c`", "\"FILE\""),
    ("ARRAY<FILE>", "`c`", "\"ARRAY<FILE>\""),
    ("MAP<STRING, FILE>", "`c`", "\"MAP<STRING, FILE>\""),
    ("STRUCT<f1: FILE>", "`c`.`f1`", "\"FILE\""),
    ("STRUCT<f1: INT, f2: STRUCT<f3: ARRAY<FILE>>>", "`c`.`f2`.`f3`", "\"ARRAY<FILE>\""))

  private val externalFile = "SELECT CAST(NULL AS FILE EXTERNAL) AS f"

  /** Analyzes `query` without running it. */
  private def analyze(query: String): Unit = analyze(spark.sessionState.sqlParser.parsePlan(query))

  /** Analyzes `plan` without running it. */
  private def analyze(plan: LogicalPlan): Unit =
    spark.sessionState.executePlan(plan).assertAnalyzed()

  test("a table column definition requires FILE EXTERNAL") {
    Seq("testcat.t", "t").foreach { table =>
      val provider = if (table.startsWith("testcat")) "" else "USING parquet"
      unqualifiedFileTypes.foreach { case (dataType, colName, reportedType) =>
        withTable(table) {
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"CREATE TABLE $table (id INT, c $dataType) $provider")
            },
            condition = "FILE_TYPE_MISSING_QUALIFIER",
            parameters = Map("colName" -> colName, "dataType" -> reportedType))
        }
      }
    }
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, c STRUCT<f1: ARRAY<FILE EXTERNAL>>)")
    }
  }

  test("REPLACE TABLE requires FILE EXTERNAL") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT)")
      checkError(
        exception = intercept[AnalysisException] {
          sql("REPLACE TABLE testcat.t (id INT, c FILE)")
        },
        condition = "FILE_TYPE_MISSING_QUALIFIER",
        parameters = Map("colName" -> "`c`", "dataType" -> "\"FILE\""))
    }
  }

  test("ALTER TABLE ADD COLUMNS and REPLACE COLUMNS require FILE EXTERNAL") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT)")
      unqualifiedFileTypes.foreach { case (dataType, colName, reportedType) =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE testcat.t ADD COLUMN c $dataType")
          },
          condition = "FILE_TYPE_MISSING_QUALIFIER",
          parameters = Map("colName" -> colName, "dataType" -> reportedType))
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE testcat.t REPLACE COLUMNS (id INT, c $dataType)")
          },
          condition = "FILE_TYPE_MISSING_QUALIFIER",
          parameters = Map("colName" -> colName, "dataType" -> reportedType))
      }
      sql("ALTER TABLE testcat.t ADD COLUMN c FILE EXTERNAL")
    }
    // A FILE added to a struct is reported at its full path.
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, s STRUCT<x: INT>)")
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER TABLE testcat.t ADD COLUMN s.y FILE")
        },
        condition = "FILE_TYPE_MISSING_QUALIFIER",
        parameters = Map("colName" -> "`s`.`y`", "dataType" -> "\"FILE\""))
    }
  }

  test("CREATE TABLE AS SELECT cannot store a FILE without a qualifier") {
    Seq("testcat.t", "t").foreach { table =>
      val provider = if (table.startsWith("testcat")) "" else "USING parquet"
      withTable(table) {
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE TABLE $table $provider AS SELECT 1 AS id, CAST(NULL AS FILE) AS f")
          },
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`f`]"))
        // A FILE in a struct field is reported at the field.
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE TABLE $table $provider AS " +
              "SELECT 1 AS id, named_struct('a', 1, 'f', CAST(NULL AS FILE)) AS s")
          },
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`s`.`f`]"))
        // Every FILE without a qualifier is reported, in the order of the columns and fields.
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE TABLE $table $provider AS SELECT 1 AS id, " +
              "named_struct('a', CAST(NULL AS FILE), 'b', CAST(NULL AS FILE)) AS s, " +
              "CAST(NULL AS FILE) AS f")
          },
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`s`.`a`, `s`.`b`, `f`]"))
        // IF NOT EXISTS does not skip the check when the table exists.
        sql(s"CREATE TABLE $table (id INT) $provider")
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CREATE TABLE IF NOT EXISTS $table $provider AS " +
              "SELECT 1 AS id, CAST(NULL AS FILE) AS f")
          },
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`f`]"))
      }
    }
  }

  test("schema evolution cannot add a FILE without a qualifier") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, s STRUCT<a: INT>)")
      val schema = spark.table("testcat.t").schema
      Seq(
        "SELECT 1 AS id, named_struct('a', 1) AS s, CAST(NULL AS FILE) AS f" -> "[`f`]",
        "SELECT 1 AS id, named_struct('a', 1, 'f', CAST(NULL AS FILE)) AS s" -> "[`s`.`f`]",
        // A new struct column reports the path of its FILE field.
        "SELECT 1 AS id, named_struct('a', 1) AS s, named_struct('f', CAST(NULL AS FILE)) AS s2" ->
          "[`s2`.`f`]"
      ).foreach { case (query, colNames) =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"INSERT WITH SCHEMA EVOLUTION INTO testcat.t $query")
          },
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> colNames))
        // The table is not changed.
        assert(spark.table("testcat.t").schema === schema)
      }
      // A FILE EXTERNAL column can be added.
      sql("INSERT WITH SCHEMA EVOLUTION INTO testcat.t " +
        "SELECT 1 AS id, named_struct('a', 1) AS s, CAST(NULL AS FILE EXTERNAL) AS f")
      assert(spark.table("testcat.t").schema === schema.add("f", FileType.external))
    }
  }

  test("a write to a table that accepts any schema cannot carry a FILE without a qualifier") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT) TBLPROPERTIES ('accept-any-schema' = 'true')")
      Seq(
        "SELECT 1 AS id, CAST(NULL AS FILE) AS f" -> "[`f`]",
        "SELECT 1 AS id, named_struct('a', CAST(NULL AS FILE)) AS s" -> "[`s`.`a`]"
      ).foreach { case (query, colNames) =>
        val df = sql(query)
        def checkRejected(body: => Unit): Unit = {
          checkError(
            exception = intercept[AnalysisException](body),
            condition = "FILE_TYPE_UNKNOWN_WRITE",
            sqlState = Some("42K01"),
            parameters = Map("colNames" -> colNames))
        }
        checkRejected(sql(s"INSERT INTO testcat.t $query"))
        checkRejected(sql(s"INSERT OVERWRITE testcat.t $query"))
        checkRejected(sql(s"INSERT INTO testcat.t REPLACE WHERE id = 1 $query"))
        checkRejected(df.writeTo("testcat.t").append())
        checkRejected(df.writeTo("testcat.t").overwrite(col("id") === 1))
        checkRejected(df.writeTo("testcat.t").overwritePartitions())
        checkRejected(df.write.insertInto("testcat.t"))
        // The table is not changed.
        assert(spark.table("testcat.t").schema === new StructType().add("id", IntegerType))
        assert(spark.table("testcat.t").count() === 0)
      }
    }
  }

  test("a write to a table that accepts any schema checks a FILE it declares as FILE EXTERNAL") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, f FILE EXTERNAL) " +
        "TBLPROPERTIES ('accept-any-schema' = 'true')")
      val query = "SELECT 1 AS id, CAST(NULL AS FILE) AS f"
      Seq(
        () => sql(s"INSERT INTO testcat.t $query"),
        () => sql(query).writeTo("testcat.t").append()
      ).foreach { write =>
        checkError(
          exception = intercept[AnalysisException](write()),
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          sqlState = Some("42K01"),
          parameters = Map("colNames" -> "[`f`]"))
      }
      assert(spark.table("testcat.t").count() === 0)
    }
  }

  test("a write to a table that accepts any schema can carry a FILE EXTERNAL") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT) TBLPROPERTIES ('accept-any-schema' = 'true')")
      sql(s"INSERT INTO testcat.t SELECT 1 AS id, CAST(NULL AS FILE EXTERNAL) AS f")
      sql(s"INSERT INTO testcat.t SELECT 2 AS id, CAST(NULL AS FILE EXTERNAL) AS f")
      sql("SELECT 3 AS id, CAST(NULL AS FILE EXTERNAL) AS f").writeTo("testcat.t").append()
      assert(spark.table("testcat.t").count() === 3)
    }
  }

  test("a streaming write to a table that accepts any schema checks its FILE") {
    def startStream(exprs: Seq[String]): Unit = {
      withTempDir { checkpointDir =>
        val input = MemoryStream[Int]
        input.toDF().selectExpr(exprs: _*)
          .writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .toTable("testcat.t")
          .stop()
      }
    }
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT) TBLPROPERTIES ('accept-any-schema' = 'true')")
      Seq(
        Seq("value AS id", "CAST(NULL AS FILE) AS f") -> "[`f`]",
        Seq("value AS id", "named_struct('a', CAST(NULL AS FILE)) AS s") -> "[`s`.`a`]"
      ).foreach { case (exprs, colNames) =>
        checkError(
          exception = intercept[AnalysisException](startStream(exprs)),
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          sqlState = Some("42K01"),
          parameters = Map("colNames" -> colNames))
      }
      // The table is not changed.
      assert(spark.table("testcat.t").schema === new StructType().add("id", IntegerType))
      assert(spark.table("testcat.t").count() === 0)
    }
  }

  test("a streaming write to a table that accepts any schema can carry a FILE EXTERNAL") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT) TBLPROPERTIES ('accept-any-schema' = 'true')")
      withTempDir { checkpointDir =>
        val input = MemoryStream[Int]
        val query = input.toDF().selectExpr("value AS id", "CAST(NULL AS FILE EXTERNAL) AS f")
          .writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .toTable("testcat.t")
        try {
          input.addData(1, 2)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
      }
      assert(spark.table("testcat.t").count() === 2)
    }
  }

  test("a streaming write to a sink that does not accept any schema is not checked") {
    withTempDir { checkpointDir =>
      val input = MemoryStream[Int]
      val query = input.toDF().selectExpr("value AS id", "CAST(NULL AS FILE) AS f")
        .writeStream
        .format("memory")
        .queryName("file_memory_sink")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start()
      query.stop()
    }
  }

  test("a Scala transformWithState cannot group by a FILE") {
    // A FILE has no defined equality, so, as in GROUP BY, it cannot be a grouping key.
    val input = MemoryStream[Int]
    val e = intercept[AnalysisException] {
      input.toDS()
        .groupByKey(i => new FileRef(s"s3://bucket/$i", null, null, null, null))(Encoders.FILE)
        .transformWithState(new FileKeyProcessor, TimeMode.None(), OutputMode.Update())
    }
    assert(e.getCondition === "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE")
  }

  test("mapGroupsWithState and flatMapGroupsWithState cannot group by a FILE") {
    // Like transformWithState, they keep state per key, and a FILE has no defined equality.
    val toKey = (i: Int) => new FileRef(s"s3://bucket/$i", null, null, null, null)
    val countPerKey = (_: FileRef, values: Iterator[Int], state: GroupState[Int]) => {
      state.update(state.getOption.getOrElse(0) + values.size)
      state.get
    }
    val streaming = MemoryStream[Int].toDS().groupByKey(toKey)(Encoders.FILE)
    val batch = Seq(1, 2).toDS().groupByKey(toKey)(Encoders.FILE)
    Seq(
      () => streaming.mapGroupsWithState(countPerKey),
      () => streaming.flatMapGroupsWithState(OutputMode.Update(), GroupStateTimeout.NoTimeout()) {
        (k: FileRef, values: Iterator[Int], state: GroupState[Int]) =>
          Iterator(countPerKey(k, values, state))
      },
      () => batch.mapGroupsWithState(countPerKey)
    ).foreach { build =>
      val e = intercept[AnalysisException](build())
      assert(e.getCondition === "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE")
    }
  }

  test("a Scala transformWithState cannot key a map state by a FILE") {
    // A FILE has no defined equality, so it cannot key a map state either. The processor creates
    // the map state when the query starts, so the query fails before any state is written.
    withSQLConf(SQLConf.STATE_STORE_PROVIDER_CLASS.key ->
        classOf[RocksDBStateStoreProvider].getName) {
      withTempDir { checkpointDir =>
        val input = MemoryStream[Int]
        val e = intercept[Exception] {
          val query = input.toDS()
            .groupByKey(identity)
            .transformWithState(new FileMapKeyProcessor, TimeMode.None(), OutputMode.Update())
            .writeStream
            .format("memory")
            .queryName("file_map_state_key")
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .outputMode("update")
            .start()
          try {
            input.addData(1)
            query.processAllAvailable()
          } finally {
            query.stop()
          }
        }
        val causes = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toSeq
        assert(causes.exists {
          case a: AnalysisException => a.getCondition == "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE"
          case _ => false
        }, e)
      }
    }
  }

  test("CREATE TABLE LIKE cannot copy a FILE without a qualifier") {
    withTempView("v") {
      withView("pv") {
        sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS id, CAST(NULL AS FILE) AS f")
        sql("CREATE VIEW pv AS SELECT 1 AS id, CAST(NULL AS FILE) AS f")
        for (source <- Seq("v", "pv"); target <- Seq("t", "testcat.t")) {
          withTable(target) {
            checkError(
              exception = intercept[AnalysisException] {
                sql(s"CREATE TABLE $target LIKE $source")
              },
              condition = "FILE_TYPE_UNKNOWN_WRITE",
              parameters = Map("colNames" -> "[`f`]"))
            assert(!spark.catalog.tableExists(target))
            // As with CREATE TABLE AS SELECT, IF NOT EXISTS does not skip the check when the
            // table exists.
            sql(s"CREATE TABLE $target (id INT)")
            checkError(
              exception = intercept[AnalysisException] {
                sql(s"CREATE TABLE IF NOT EXISTS $target LIKE $source")
              },
              condition = "FILE_TYPE_UNKNOWN_WRITE",
              parameters = Map("colNames" -> "[`f`]"))
          }
        }
        // A V2 target is checked at analysis.
        checkError(
          exception = intercept[AnalysisException](analyze("CREATE TABLE testcat.t LIKE v")),
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`f`]"))
      }
    }
    // A table source, which only a catalog can create with a FILE without a qualifier. A target
    // in the session catalog is also checked at analysis, as the source is not.
    withTable("testcat.src") {
      spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[InMemoryCatalog]
        .createTable(
          Identifier.of(Array.empty, "src"),
          new TableInfo.Builder()
            .withColumns(CatalogV2Util.structTypeToV2Columns(
              new StructType().add("id", IntegerType).add("f", FileType())))
            .build())
      Seq("testcat.t", "t").foreach { target =>
        withTable(target) {
          checkError(
            exception = intercept[AnalysisException] {
              analyze(s"CREATE TABLE $target LIKE testcat.src")
            },
            condition = "FILE_TYPE_UNKNOWN_WRITE",
            parameters = Map("colNames" -> "[`f`]"))
        }
      }
    }
    // A FILE in a struct is reported by its path.
    withTempView("v") {
      sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS id, named_struct('f', CAST(NULL AS FILE)) AS s")
      withTable("t") {
        checkError(
          exception = intercept[AnalysisException](sql("CREATE TABLE t LIKE v")),
          condition = "FILE_TYPE_UNKNOWN_WRITE",
          parameters = Map("colNames" -> "[`s`.`f`]"))
      }
    }
    // A FILE EXTERNAL can be copied.
    withTempView("v") {
      withTable("testcat.t") {
        sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS id, CAST(NULL AS FILE EXTERNAL) AS f")
        sql("CREATE TABLE testcat.t LIKE v")
        assert(spark.table("testcat.t").schema ===
          new StructType().add("id", IntegerType, nullable = false).add("f", FileType.external))
      }
    }
  }

  test("a FILE column cannot be a write-ordering column") {
    val columns = "(id INT, f FILE EXTERNAL)"
    val query = "AS SELECT 1 AS id, CAST(NULL AS FILE EXTERNAL) AS f"
    val file = ("`f`", "\"FILE EXTERNAL\"")
    Seq(
      s"CREATE TABLE testcat.t $columns ORDERED BY f" -> file,
      s"CREATE TABLE testcat.t $columns LOCALLY ORDERED BY bucket(4, f)" -> file,
      "CREATE TABLE testcat.t (id INT, s STRUCT<f: FILE EXTERNAL>) ORDERED BY s" ->
        ("`s`", "\"STRUCT<f: FILE EXTERNAL>\""),
      // A field of a struct is reported by its full path.
      "CREATE TABLE testcat.t (id INT, s STRUCT<f: FILE EXTERNAL>) ORDERED BY s.f" ->
        ("`s`.`f`", "\"FILE EXTERNAL\""),
      s"REPLACE TABLE testcat.t $columns ORDERED BY f" -> file,
      s"CREATE TABLE testcat.t ORDERED BY f $query" -> file,
      s"REPLACE TABLE testcat.t ORDERED BY f $query" -> file
    ).foreach { case (statement, (colName, dataType)) =>
      checkError(
        exception = intercept[AnalysisException](analyze(statement)),
        condition = "FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.WRITE_ORDERING_COLUMN",
        parameters = Map("colName" -> colName, "dataType" -> dataType))
    }
    // Ordering by a column that is not a FILE passes analysis.
    analyze("CREATE TABLE testcat.t (id INT, f FILE EXTERNAL) ORDERED BY id")
  }

  test("a FILE column cannot be a partition, bucket or clustering column") {
    Seq(
      ("PARTITIONED BY (f)", "PARTITION_COLUMN"),
      ("PARTITIONED BY (bucket(4, f))", "BUCKET_COLUMN"),
      ("CLUSTERED BY (f) INTO 4 BUCKETS", "BUCKET_COLUMN"),
      ("CLUSTERED BY (f) SORTED BY (id) INTO 4 BUCKETS", "BUCKET_COLUMN"),
      ("CLUSTERED BY (id) SORTED BY (f) INTO 4 BUCKETS", "BUCKET_SORT_COLUMN"),
      ("CLUSTER BY (f)", "CLUSTERING_COLUMN")).foreach { case (clause, usage) =>
      Seq("testcat.t", "t").foreach { table =>
        val provider = if (table.startsWith("testcat")) "" else "USING parquet"
        withTable(table) {
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"CREATE TABLE $table (id INT, f FILE EXTERNAL) $provider $clause")
            },
            condition = s"FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.$usage",
            parameters = Map("colName" -> "`f`", "dataType" -> "\"FILE EXTERNAL\""))
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"CREATE TABLE $table $provider $clause AS " +
                "SELECT 1 AS id, CAST(NULL AS FILE EXTERNAL) AS f")
            },
            condition = s"FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.$usage",
            parameters = Map("colName" -> "`f`", "dataType" -> "\"FILE EXTERNAL\""))
        }
      }
    }
    Seq("testcat.t", "t").foreach { table =>
      withTable(table) {
        if (table.startsWith("testcat")) {
          sql(s"CREATE TABLE $table (id INT, f FILE EXTERNAL) CLUSTER BY (id)")
        } else {
          // No V1 data source can store a FILE yet, so the table is created in the catalog.
          spark.sessionState.catalog.createTable(CatalogTable(
            identifier = TableIdentifier(table),
            tableType = CatalogTableType.MANAGED,
            storage = CatalogStorageFormat.empty,
            schema = new StructType().add("id", IntegerType).add("f", FileType.external),
            provider = Some("parquet")), ignoreIfExists = false)
        }
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE $table CLUSTER BY (f)")
          },
          condition = "FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.CLUSTERING_COLUMN",
          parameters = Map("colName" -> "`f`", "dataType" -> "\"FILE EXTERNAL\""))
      }
    }
  }

  test("CLUSTER BY a field of an array of structs") {
    // A schema without a FILE is not changed by the FILE checks, with the flag on or off.
    Seq("true", "false").foreach { enabled =>
      withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> enabled) {
        Seq("t", "testcat.t").foreach { table =>
          val provider = if (table.startsWith("testcat")) "" else "USING parquet"
          withTable(table) {
            sql(s"CREATE TABLE $table (id INT, arr ARRAY<STRUCT<x: INT>>) $provider")
            sql(s"ALTER TABLE $table CLUSTER BY (arr.x)")
          }
        }
        withTable("t") {
          sql("CREATE TABLE t (id INT, arr ARRAY<STRUCT<x: INT>>) USING parquet CLUSTER BY (arr.x)")
        }
      }
    }
    // A FILE in a struct element of an array is found. A CTAS cannot cluster by such a field,
    // with or without a FILE.
    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          analyze("CREATE TABLE t (id INT, arr ARRAY<STRUCT<f: FILE EXTERNAL>>) USING parquet " +
            "CLUSTER BY (arr.f)")
        },
        condition = "FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.CLUSTERING_COLUMN",
        parameters = Map("colName" -> "`arr`.`f`", "dataType" -> "\"FILE EXTERNAL\""))
    }
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, arr ARRAY<STRUCT<f: FILE EXTERNAL>>)")
      checkError(
        exception = intercept[AnalysisException](sql("ALTER TABLE testcat.t CLUSTER BY (arr.f)")),
        condition = "FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.CLUSTERING_COLUMN",
        parameters = Map("colName" -> "`arr`.`f`", "dataType" -> "\"FILE EXTERNAL\""))
    }
  }

  test("CLUSTER BY a field of a struct") {
    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          analyze("CREATE TABLE t (id INT, s STRUCT<f: FILE EXTERNAL>) USING parquet " +
            "CLUSTER BY (s.f)")
        },
        condition = "FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.CLUSTERING_COLUMN",
        parameters = Map("colName" -> "`s`.`f`", "dataType" -> "\"FILE EXTERNAL\""))
    }
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, s STRUCT<f: FILE EXTERNAL>)")
      checkError(
        exception = intercept[AnalysisException](sql("ALTER TABLE testcat.t CLUSTER BY (s.f)")),
        condition = "FILE_TYPE_UNSUPPORTED_COLUMN_USAGE.CLUSTERING_COLUMN",
        parameters = Map("colName" -> "`s`.`f`", "dataType" -> "\"FILE EXTERNAL\""))
    }
  }

  test("ALTER COLUMN requires FILE EXTERNAL and cannot change the type of a FILE column") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, s STRING, f FILE EXTERNAL, v VOID)")
      Seq("s", "f", "v").foreach { column =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE testcat.t ALTER COLUMN $column TYPE FILE")
          },
          condition = "FILE_TYPE_MISSING_QUALIFIER",
          parameters = Map("colName" -> s"`$column`", "dataType" -> "\"FILE\""))
      }
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER TABLE testcat.t ALTER COLUMN s TYPE FILE EXTERNAL")
        },
        condition = "NOT_SUPPORTED_CHANGE_COLUMN",
        parameters = Map(
          "table" -> "`testcat`.`t`",
          "originName" -> "`s`",
          "originType" -> "\"STRING\"",
          "newName" -> "`s`",
          "newType" -> "\"FILE EXTERNAL\""),
        context = ExpectedContext(
          fragment = "ALTER TABLE testcat.t ALTER COLUMN s TYPE FILE EXTERNAL",
          start = 0,
          stop = 54))
      // Nor can a FILE column be altered to another type.
      Seq("STRING" -> "\"STRING\"", "BINARY" -> "\"BINARY\"").foreach {
        case (dataType, sqlType) =>
          val query = s"ALTER TABLE testcat.t ALTER COLUMN f TYPE $dataType"
          checkError(
            exception = intercept[AnalysisException](sql(query)),
            condition = "NOT_SUPPORTED_CHANGE_COLUMN",
            parameters = Map(
              "table" -> "`testcat`.`t`",
              "originName" -> "`f`",
              "originType" -> "\"FILE EXTERNAL\"",
              "newName" -> "`f`",
              "newType" -> sqlType),
            context = ExpectedContext(fragment = query, start = 0, stop = query.length - 1))
      }
    }
    // A field of a struct is reported at its full path.
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, s STRUCT<x: INT>)")
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER TABLE testcat.t ALTER COLUMN s.x TYPE FILE")
        },
        condition = "FILE_TYPE_MISSING_QUALIFIER",
        parameters = Map("colName" -> "`s`.`x`", "dataType" -> "\"FILE\""))
    }
  }

  test("a FILE cannot be a map key") {
    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT map(f, 1) FROM ($externalFile)")
      },
      condition = "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE",
      parameters = Map("sqlExpr" -> "\"map(f, 1)\"", "keyType" -> "\"FILE EXTERNAL\""),
      context = ExpectedContext(fragment = "map(f, 1)", start = 7, stop = 15))
    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT map(array(f), 1) FROM ($externalFile)")
      },
      condition = "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"map(array(f), 1)\"",
        "keyType" -> "\"ARRAY<FILE EXTERNAL>\""),
      context = ExpectedContext(fragment = "map(array(f), 1)", start = 7, stop = 22))
    sql(s"SELECT map(1, f) FROM ($externalFile)")
  }

  test("a FILE cannot be a grouping expression") {
    val query = s"SELECT count(*) FROM ($externalFile) GROUP BY f"
    checkError(
      exception = intercept[AnalysisException](sql(query)),
      condition = "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE",
      parameters = Map("sqlExpr" -> "\"f\"", "dataType" -> "\"FILE EXTERNAL\""),
      context = ExpectedContext(
        fragment = "f", start = query.length - 1, stop = query.length - 1))
    val nested = s"SELECT count(*) FROM ($externalFile) GROUP BY struct(f)"
    checkError(
      exception = intercept[AnalysisException](sql(nested)),
      condition = "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE",
      parameters = Map(
        "sqlExpr" -> "\"struct(f)\"",
        "dataType" -> "\"STRUCT<f: FILE EXTERNAL>\""),
      context = ExpectedContext(
        fragment = "struct(f)", start = nested.length - 9, stop = nested.length - 1))
  }

  test("a FILE cannot be in INTERSECT, EXCEPT or DISTINCT") {
    Seq(
      s"$externalFile INTERSECT $externalFile",
      s"$externalFile EXCEPT $externalFile",
      s"$externalFile UNION $externalFile",
      s"SELECT DISTINCT f FROM ($externalFile)").foreach { query =>
      checkError(
        exception = intercept[AnalysisException](sql(query)),
        condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_FILE_TYPE",
        parameters = Map("colName" -> "`f`", "dataType" -> "\"FILE EXTERNAL\""),
        context = ExpectedContext(fragment = query, start = 0, stop = query.length - 1))
    }
    val nested = s"SELECT DISTINCT struct(f) AS s FROM ($externalFile)"
    checkError(
      exception = intercept[AnalysisException](sql(nested)),
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_FILE_TYPE",
      parameters = Map("colName" -> "`s`", "dataType" -> "\"STRUCT<f: FILE EXTERNAL>\""),
      context = ExpectedContext(fragment = nested, start = 0, stop = nested.length - 1))
    checkError(
      exception = intercept[AnalysisException] {
        sql(externalFile).dropDuplicates("f")
      },
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_FILE_TYPE",
      parameters = Map("colName" -> "`f`", "dataType" -> "\"FILE EXTERNAL\""))
    // UNION ALL does not compare rows.
    sql(s"$externalFile UNION ALL $externalFile")
  }

  test("a FILE cannot be a repartition expression") {
    checkError(
      exception = intercept[AnalysisException] {
        sql(externalFile).repartition(5, col("f"))
      },
      condition = "UNSUPPORTED_FEATURE.PARTITION_BY_FILE",
      parameters = Map("expr" -> "\"f\"", "dataType" -> "\"FILE EXTERNAL\""))
    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT /*+ REBALANCE(f) */ * FROM ($externalFile)")
      },
      condition = "UNSUPPORTED_FEATURE.PARTITION_BY_FILE",
      parameters = Map("expr" -> "\"f\"", "dataType" -> "\"FILE EXTERNAL\""),
      context = ExpectedContext(fragment = "/*+ REBALANCE(f) */", start = 7, stop = 25))
    // Partitioning by a column that is not a FILE is accepted.
    sql("SELECT * FROM (SELECT 1 AS id, CAST(NULL AS FILE EXTERNAL) AS f) DISTRIBUTE BY id")
  }

  test("a FILE cannot be a key of dropDuplicatesWithinWatermark") {
    checkError(
      exception = intercept[AnalysisException] {
        sql(externalFile).dropDuplicatesWithinWatermark("f")
      },
      condition = "UNSUPPORTED_FEATURE.SET_OPERATION_ON_FILE_TYPE",
      parameters = Map("colName" -> "`f`", "dataType" -> "\"FILE EXTERNAL\""))
  }

  test("dropDuplicates may use keys other than a FILE column") {
    // `Dataset.dropDuplicates` needs a row encoder, which FILE does not have yet, so the plans
    // are analyzed directly.
    val child = sql("SELECT 1 AS id, CAST(NULL AS FILE EXTERNAL) AS f").queryExecution.analyzed
    val id = child.output.head
    analyze(Deduplicate(Seq(id), child))
    analyze(DeduplicateWithinWatermark(Seq(id), child))
  }

  test("a FILE cannot be hashed") {
    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT hash(f) FROM ($externalFile)")
      },
      condition = "DATATYPE_MISMATCH.HASH_FILE_TYPE",
      parameters = Map("sqlExpr" -> "\"hash(f)\"", "functionName" -> "`hash`"),
      context = ExpectedContext(fragment = "hash(f)", start = 7, stop = 13))
    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT hash(array(f)) FROM ($externalFile)")
      },
      condition = "DATATYPE_MISMATCH.HASH_FILE_TYPE",
      parameters = Map("sqlExpr" -> "\"hash(array(f))\"", "functionName" -> "`hash`"),
      context = ExpectedContext(fragment = "hash(array(f))", start = 7, stop = 20))
  }

  // Both analyzers must reject these, so each check runs with the single-pass analyzer on and off.
  private def withBothAnalyzers(body: => Unit): Unit =
    Seq("false", "true").foreach { singlePass =>
      withClue(s"single-pass analyzer $singlePass: ") {
        withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          body
        }
      }
    }

  private def checkDeduplicationRejected(
      aggregate: String,
      function: String,
      dataType: DataType,
      source: String = externalFile,
      sqlExpr: String = null): Unit = {
    checkError(
      exception = intercept[AnalysisException] {
        sql(s"SELECT $aggregate FROM ($source)")
      },
      condition = "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE",
      sqlState = "42K09",
      parameters = Map(
        "sqlExpr" -> org.apache.spark.sql.errors.DataTypeErrors.quoteByDefault(
          Option(sqlExpr).getOrElse(aggregate)),
        "functionName" -> org.apache.spark.sql.errors.DataTypeErrors.toSQLId(function),
        "dataType" -> org.apache.spark.sql.errors.DataTypeErrors.toSQLType(dataType)),
      context = ExpectedContext(fragment = aggregate, start = 7, stop = 6 + aggregate.length))
  }

  test("collect_set, collect_union, mode and approx_count_distinct reject a FILE") {
    val arrayOfFile = ArrayType(FileType.external)
    withBothAnalyzers {
      checkDeduplicationRejected("collect_set(f)", "collect_set", FileType.external)
      checkDeduplicationRejected("collect_set(array(f))", "collect_set", arrayOfFile)
      checkDeduplicationRejected("collect_union(array(f))", "collect_union", arrayOfFile)
      checkDeduplicationRejected("mode(f)", "mode", FileType.external)
      checkDeduplicationRejected(
        "approx_count_distinct(f)", "approx_count_distinct", FileType.external)
      // A FILE nested in a struct is rejected as well.
      val structOfFile = StructType(Seq(
        StructField("a", IntegerType, nullable = false), StructField("f", FileType.external)))
      val structSource = s"SELECT named_struct('a', 1, 'f', f) AS s FROM ($externalFile)"
      checkDeduplicationRejected("collect_set(s)", "collect_set", structOfFile, structSource)
      checkDeduplicationRejected("mode(s)", "mode", structOfFile, structSource)
      checkDeduplicationRejected(
        "approx_count_distinct(s)", "approx_count_distinct", structOfFile, structSource)
    }
  }

  test("the DataFrame API rejects a FILE in approx_count_distinct and countDistinct") {
    withBothAnalyzers {
      Seq(functions.approx_count_distinct(col("f")), functions.count_distinct(col("f")))
        .foreach { agg =>
          val e = intercept[AnalysisException] {
            spark.sql(externalFile).select(agg).queryExecution.assertAnalyzed()
          }
          assert(e.getCondition === "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE", e)
        }
    }
  }

  test("DataFrame stat.freqItems rejects a FILE at any depth") {
    val structOfFile = StructType(Seq(
      StructField("a", IntegerType, nullable = false), StructField("f", FileType.external)))
    withBothAnalyzers {
      Seq(
        ("f", externalFile, FileType.external),
        ("s", s"SELECT named_struct('a', 1, 'f', f) AS s FROM ($externalFile)", structOfFile)
      ).foreach { case (column, source, dataType) =>
        checkError(
          exception = intercept[AnalysisException] {
            spark.sql(source).stat.freqItems(Seq(column)).queryExecution.assertAnalyzed()
          },
          condition = "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE",
          sqlState = Some("42K09"),
          parameters = Map(
            "sqlExpr" -> s""""collect_frequent_items($column)"""",
            "functionName" -> "`collect_frequent_items`",
            "dataType" -> org.apache.spark.sql.errors.DataTypeErrors.toSQLType(dataType)),
          queryContext = Array(ExpectedContext(
            fragment = "freqItems", callSitePattern = getCurrentClassCallSitePattern)))
      }
      // A column that holds no FILE is accepted.
      spark.sql(s"SELECT f.uri AS uri FROM ($externalFile)").stat.freqItems(Seq("uri"))
        .queryExecution.assertAnalyzed()
    }
  }

  test("pandas_mode rejects a FILE") {
    withBothAnalyzers {
      checkError(
        exception = intercept[AnalysisException] {
          analyze(
            spark.sql(externalFile).select(Column.internalFn("pandas_mode", col("f"), lit(true)))
              .queryExecution.logical)
        },
        condition = "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE",
        sqlState = Some("42K09"),
        parameters = Map(
          "sqlExpr" -> "\"pandas_mode(f)\"",
          "functionName" -> "`pandas_mode`",
          "dataType" -> org.apache.spark.sql.errors.DataTypeErrors.toSQLType(FileType.external)),
        queryContext = Array(ExpectedContext(
          fragment = "internalFn", callSitePattern = getCurrentClassCallSitePattern)))
    }
  }

  test("DISTINCT aggregates reject a FILE") {
    val source = s"SELECT 1 AS id, f FROM ($externalFile)"
    withBothAnalyzers {
      checkDeduplicationRejected("count(DISTINCT f)", "count", FileType.external, source)
      checkDeduplicationRejected("count(DISTINCT id, f)", "count", FileType.external, source)
      checkDeduplicationRejected(
        "collect_list(DISTINCT array(f))", "collect_list", ArrayType(FileType.external), source)
      checkDeduplicationRejected(
        "count(DISTINCT f) FILTER (WHERE id > 0)", "count", FileType.external, source,
        sqlExpr = "count(DISTINCT f) FILTER (WHERE (id > 0))")
      checkDeduplicationRejected(
        "count(DISTINCT struct(id, f))", "count",
        StructType(Seq(
          StructField("id", IntegerType, nullable = false), StructField("f", FileType.external))),
        source)
    }
  }

  test("DISTINCT in a window over a FILE is rejected") {
    withBothAnalyzers {
      val query = s"SELECT count(DISTINCT f) OVER () FROM ($externalFile)"
      val e = intercept[AnalysisException](sql(query))
      assert(e.getCondition === "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE", e)
    }
  }

  test("aggregates that do not deduplicate or hash their input accept a FILE") {
    val source = s"SELECT 1 AS id, f FROM ($externalFile)"
    withBothAnalyzers {
      Seq(
        "count(f)",
        "collect_list(f)",
        "collect_list(array(f))",
        "first(f)",
        "last(f)",
        "any_value(f)",
        "max_by(f, id)",
        "min_by(f, id)",
        "count(f) FILTER (WHERE id > 0)",
        "count(DISTINCT f.uri)",
        "count(DISTINCT id)",
        "collect_set(f.uri)",
        "approx_count_distinct(f.uri)",
        "mode(f.uri)").foreach { aggregate =>
        withClue(aggregate) {
          analyze(s"SELECT $aggregate FROM ($source)")
        }
      }
    }
  }

  test("a FILE cannot be sorted or be a window partition") {
    val orderBy = s"SELECT f FROM ($externalFile) ORDER BY f"
    checkError(
      exception = intercept[AnalysisException](sql(orderBy)),
      condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"f ASC NULLS FIRST\"",
        "functionName" -> "`sortorder`",
        "dataType" -> "\"FILE EXTERNAL\""),
      context = ExpectedContext(
        fragment = "f", start = orderBy.length - 1, stop = orderBy.length - 1))
    val windowOrder = s"SELECT row_number() OVER (ORDER BY f) FROM ($externalFile)"
    checkError(
      exception = intercept[AnalysisException](sql(windowOrder)),
      condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"f ASC NULLS FIRST\"",
        "functionName" -> "`sortorder`",
        "dataType" -> "\"FILE EXTERNAL\""),
      context = ExpectedContext(fragment = "f", start = 35, stop = 35))
    val windowPartition = s"SELECT count(*) OVER (PARTITION BY f) FROM ($externalFile)"
    checkError(
      exception = intercept[AnalysisException](sql(windowPartition)),
      condition = "EXPRESSION_TYPE_IS_NOT_ORDERABLE",
      parameters = Map("expr" -> "\"f\"", "exprType" -> "\"FILE EXTERNAL\""),
      context = ExpectedContext(fragment = "f", start = 35, stop = 35))
  }

  test("a FILE cannot be compared, so it cannot be a join key") {
    val query = s"SELECT 1 FROM ($externalFile) l JOIN ($externalFile) r ON l.f = r.f"
    checkError(
      exception = intercept[AnalysisException](sql(query)),
      condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"(f = f)\"",
        "functionName" -> "`=`",
        "dataType" -> "\"FILE EXTERNAL\""),
      context = ExpectedContext(
        fragment = "l.f = r.f", start = query.length - 9, stop = query.length - 1))
  }

  test("a SQL function declares a plain FILE") {
    Seq(
      "(x FILE EXTERNAL) RETURNS INT RETURN 1",
      "(x INT) RETURNS FILE EXTERNAL RETURN NULL",
      "(x INT) RETURNS ARRAY<FILE EXTERNAL> RETURN NULL",
      "(x INT) RETURNS TABLE (f FILE EXTERNAL) RETURN SELECT NULL",
      // Without a RETURNS clause, or with a bare RETURNS TABLE, the return type is inferred.
      "(x INT) RETURN CAST(NULL AS FILE EXTERNAL)",
      "(x INT) RETURNS TABLE RETURN SELECT CAST(NULL AS FILE EXTERNAL) AS f").foreach { signature =>
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"CREATE TEMPORARY FUNCTION fn$signature")
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        parameters = Map("routineName" -> "`fn`"))
    }
    Seq(
      "RETURNS MAP<FILE, INT> RETURN NULL",
      "RETURN CAST(NULL AS MAP<FILE, INT>)",
      "RETURNS TABLE (s STRUCT<m: MAP<FILE, INT>>) RETURN SELECT NULL").foreach { body =>
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"CREATE TEMPORARY FUNCTION fn(x INT) $body")
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY",
        parameters = Map("routineName" -> "`fn`"))
    }
    withUserDefinedFunction("fn" -> true) {
      sql("CREATE TEMPORARY FUNCTION fn(x FILE) RETURNS FILE RETURN x")
    }
  }

  test("a UDF declares a plain FILE in its return type") {
    val fileUdf = new UDF1[Integer, AnyRef] {
      override def call(x: Integer): AnyRef = null
    }
    withUserDefinedFunction("file_udf" -> true, "file_udaf" -> true) {
      checkError(
        exception = intercept[AnalysisException] {
          spark.udf.register("file_udf", fileUdf, FileType.external)
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        parameters = Map("routineName" -> "`file_udf`"))
      checkError(
        exception = intercept[AnalysisException] {
          spark.udf.register("file_udf", fileUdf, MapType(FileType(), IntegerType))
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY",
        parameters = Map("routineName" -> "`file_udf`"))
      // A UDF that is not registered is checked when it is used in a query.
      checkError(
        exception = intercept[AnalysisException] {
          spark.range(1).select(udf(fileUdf, FileType.external).withName("inline_udf")(col("id")))
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        parameters = Map("routineName" -> "`inline_udf`"))
      checkError(
        exception = intercept[AnalysisException] {
          spark.udf.register("file_udaf", new FileTypeUDAF(FileType.external))
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        parameters = Map("routineName" -> "`file_udaf`"))
      // A FILE map key is found in an array element and in a map value.
      Seq(
        ArrayType(MapType(FileType(), IntegerType)),
        MapType(StringType, MapType(FileType(), IntegerType))).foreach { dataType =>
        checkError(
          exception = intercept[AnalysisException] {
            spark.udf.register("file_udf", fileUdf, dataType)
          },
          condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY",
          parameters = Map("routineName" -> "`file_udf`"))
      }
      spark.udf.register("file_udf", fileUdf, FileType())
      spark.udf.register("file_udaf", new FileTypeUDAF(FileType()))
    }
    // Registration is not checked when the FILE type is disabled. A query that uses the UDF then
    // fails because the type is disabled.
    withUserDefinedFunction("file_udf" -> true) {
      withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
        spark.udf.register("file_udf", fileUdf, FileType.external)
      }
    }
    // A UDAF class registered by name is checked only when it is used in a query.
    withUserDefinedFunction("class_udaf" -> true) {
      sql(s"CREATE TEMPORARY FUNCTION class_udaf AS '${classOf[ExternalFileTypeUDAF].getName}'")
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT class_udaf(id) FROM range(1)")
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        parameters = Map("routineName" -> "`class_udaf`"))
    }
  }

  private val mapKeyTypes: Seq[DataType] = Seq(
    MapType(FileType(), IntegerType),
    ArrayType(MapType(FileType(), IntegerType)))

  test("a V2 catalog function declares a plain FILE in its return type") {
    val catalog = spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[InMemoryCatalog]
    val ident = Identifier.of(Array("ns"), "file_fn")
    catalog.createFunction(ident, new FileTypeFunction(FileType.external))
    try {
      checkError(
        exception = intercept[AnalysisException] {
          analyze("SELECT testcat.ns.file_fn(id) FROM range(1)")
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        parameters = Map("routineName" -> "`file_fn`"),
        context = ExpectedContext(fragment = "testcat.ns.file_fn(id)", start = 7, stop = 28))
      mapKeyTypes.foreach { returnType =>
        catalog.createFunction(ident, new FileTypeFunction(returnType))
        checkError(
          exception = intercept[AnalysisException] {
            analyze("SELECT testcat.ns.file_fn(id) FROM range(1)")
          },
          condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY",
          sqlState = Some("42601"),
          parameters = Map("routineName" -> "`file_fn`"),
          context = ExpectedContext(fragment = "testcat.ns.file_fn(id)", start = 7, stop = 28))
      }
      catalog.createFunction(ident, new FileTypeFunction(FileType()))
      analyze("SELECT testcat.ns.file_fn(id) FROM range(1)")
    } finally {
      catalog.dropFunction(ident)
    }
  }

  test("SPARK-61303: a V2 catalog function bound through a magic method or an aggregate " +
    "declares a plain FILE in its return type") {
    val catalog = spark.sessionState.catalogManager.catalog("testcat").asInstanceOf[InMemoryCatalog]
    val ident = Identifier.of(Array("ns"), "file_fn")
    val query = "SELECT testcat.ns.file_fn(id) FROM range(1)"
    val qualified = Seq(
      FileType.external,
      ArrayType(FileType.external),
      new StructType().add("f", new StructType().add("g", FileType.external)))
    Seq(true, false).foreach { staticMagic =>
      qualified.foreach { returnType =>
        catalog.createFunction(ident, new JavaFileTypeFunction(staticMagic, returnType))
        try {
          checkError(
            exception = intercept[AnalysisException](analyze(query)),
            condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
            sqlState = Some("42601"),
            parameters = Map("routineName" -> "`file_fn`"),
            context = ExpectedContext(fragment = "testcat.ns.file_fn(id)", start = 7, stop = 28))
        } finally {
          catalog.dropFunction(ident)
        }
      }
      mapKeyTypes.foreach { returnType =>
        catalog.createFunction(ident, new JavaFileTypeFunction(staticMagic, returnType))
        try {
          checkError(
            exception = intercept[AnalysisException](analyze(query)),
            condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY",
            sqlState = Some("42601"),
            parameters = Map("routineName" -> "`file_fn`"),
            context = ExpectedContext(fragment = "testcat.ns.file_fn(id)", start = 7, stop = 28))
        } finally {
          catalog.dropFunction(ident)
        }
      }
      // A plain FILE is accepted.
      Seq(FileType(), ArrayType(FileType())).foreach { returnType =>
        catalog.createFunction(ident, new JavaFileTypeFunction(staticMagic, returnType))
        try {
          analyze(query)
        } finally {
          catalog.dropFunction(ident)
        }
      }
    }

    catalog.createFunction(ident, new FileTypeAggregateFunction(FileType.external))
    try {
      checkError(
        exception = intercept[AnalysisException] {
          analyze("SELECT testcat.ns.file_fn(id) FROM range(1)")
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        sqlState = Some("42601"),
        parameters = Map("routineName" -> "`file_fn`"),
        context = ExpectedContext(fragment = "testcat.ns.file_fn(id)", start = 7, stop = 28))
      catalog.createFunction(ident, new FileTypeAggregateFunction(
        MapType(FileType(), IntegerType)))
      checkError(
        exception = intercept[AnalysisException] {
          analyze("SELECT testcat.ns.file_fn(id) FROM range(1)")
        },
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY",
        sqlState = Some("42601"),
        parameters = Map("routineName" -> "`file_fn`"),
        context = ExpectedContext(fragment = "testcat.ns.file_fn(id)", start = 7, stop = 28))
      catalog.createFunction(ident, new FileTypeAggregateFunction(FileType()))
      analyze("SELECT testcat.ns.file_fn(id) FROM range(1)")
    } finally {
      catalog.dropFunction(ident)
    }
  }

  test("SPARK-61303: a V2 function registered under another name reports the registered name") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      Seq(
        (classOf[ExternalFileFn], "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER"),
        (classOf[MapKeyFileFn], "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY")
      ).foreach { case (clazz, condition) =>
        Seq(true, false).foreach { isTemp =>
          val create = if (isTemp) "CREATE TEMPORARY FUNCTION" else "CREATE FUNCTION"
          val routineName = if (isTemp) "`my_fn`" else "`spark_catalog`.`default`.`my_fn`"
          withUserDefinedFunction("my_fn" -> isTemp) {
            sql(s"$create my_fn AS '${clazz.getName}'")
            checkError(
              exception = intercept[AnalysisException](sql("SELECT my_fn(id) FROM range(1)")),
              condition = condition,
              sqlState = Some("42601"),
              parameters = Map("routineName" -> routineName),
              context = ExpectedContext(fragment = "my_fn(id)", start = 7, stop = 15))
          }
        }
      }
    }
  }

  test("a Python UDF and UDTF declare a plain FILE in their return type") {
    // Registering these functions and analyzing a call to the UDF do not run Python, so the
    // function body is never used.
    val func = SimplePythonFunction(
      command = Seq.empty[Byte],
      envVars = new java.util.HashMap[String, String](),
      pythonIncludes = java.util.Collections.emptyList[String](),
      pythonExec = "python3",
      pythonVer = "3",
      broadcastVars = java.util.Collections.emptyList[Broadcast[PythonBroadcast]](),
      accumulator = null)
    def pythonUdf(dataType: DataType): UserDefinedPythonFunction = UserDefinedPythonFunction(
      "py_udf", func, dataType, PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true)
    def pythonUdtf(returnType: Option[StructType]): UserDefinedPythonTableFunction =
      UserDefinedPythonTableFunction(
        "py_udtf", func, returnType, PythonEvalType.SQL_TABLE_UDF, udfDeterministic = true)

    Seq(
      (() => spark.udf.registerPython("py_udf", pythonUdf(FileType.external)), "py_udf"),
      (() => spark.udtf.registerPython("py_udtf",
        pythonUdtf(Some(new StructType().add("f", FileType.external)))), "py_udtf")
    ).foreach { case (register, name) =>
      checkError(
        exception = intercept[AnalysisException](register()),
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        parameters = Map("routineName" -> s"`$name`"))
    }
    checkError(
      exception = intercept[AnalysisException] {
        spark.udf.registerPython("py_udf", pythonUdf(MapType(FileType(), IntegerType)))
      },
      condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_MAP_KEY",
      parameters = Map("routineName" -> "`py_udf`"))

    // A Python UDF that is not registered is checked when it is used in a query.
    checkError(
      exception = intercept[AnalysisException] {
        spark.range(1).select(pythonUdf(FileType.external)(col("id")))
      },
      condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
      parameters = Map("routineName" -> "`py_udf`"))

    // A plain FILE is accepted, and a UDTF with an analyze method has no static return type.
    withUserDefinedFunction("py_udf" -> true, "py_udtf" -> true) {
      spark.udf.registerPython("py_udf", pythonUdf(FileType()))
      spark.udtf.registerPython(
        "py_udtf", pythonUdtf(Some(new StructType().add("f", FileType()))))
      spark.udtf.registerPython("py_udtf", pythonUdtf(None))
    }

    // A non-scalar Python UDF, such as the function of mapInPandas, returns rows, so its data
    // type is the schema of the rows and may hold a FILE EXTERNAL.
    val rowSchema = new StructType().add("f", FileType.external)
    val mapUdf = UserDefinedPythonFunction(
      "map_udf", func, rowSchema, PythonEvalType.SQL_MAP_PANDAS_ITER_UDF, udfDeterministic = true)
    val child = spark.range(1).queryExecution.analyzed
    analyze(MapInPandas(
      mapUdf.builder(child.output), toAttributes(rowSchema), child, isBarrier = false,
      profile = None))
  }
}

/** A processor grouped by a FILE, which analysis rejects; it is never run. */
class FileKeyProcessor extends StatefulProcessor[FileRef, Int, Int] {
  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {}

  override def handleInputRows(
      key: FileRef,
      inputRows: Iterator[Int],
      timerValues: TimerValues): Iterator[Int] = inputRows
}

/** A processor whose map state is keyed by a FILE, which the processor handle rejects. */
class FileMapKeyProcessor extends StatefulProcessor[Int, Int, Int] {
  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {
    getHandle.getMapState[FileRef, Int]("files", Encoders.FILE, Encoders.scalaInt, TTLConfig.NONE)
  }

  override def handleInputRows(
      key: Int,
      inputRows: Iterator[Int],
      timerValues: TimerValues): Iterator[Int] = inputRows
}

/** A V2 function registered by class name that returns a FILE EXTERNAL. */
class ExternalFileFn extends JavaFileTypeFunction(true, FileType.external)

/** A V2 function registered by class name that returns a map with a FILE key. */
class MapKeyFileFn extends JavaFileTypeFunction(false, MapType(FileType(), IntegerType))

/** A V2 scalar function that returns `dataType`; only its return type is used by the tests. */
private class FileTypeFunction(dataType: DataType) extends UnboundFunction {
  override def name(): String = "file_fn"
  override def description(): String = name()
  override def bind(inputType: StructType): BoundFunction = new ScalarFunction[AnyRef] {
    override def inputTypes(): Array[DataType] = Array(LongType)
    override def resultType(): DataType = dataType
    override def name(): String = "file_fn"
    override def produceResult(input: InternalRow): AnyRef = null
  }
}

/** A UDAF that returns `dataType`; only its return type is used by the tests. */
private class FileTypeUDAF(override val dataType: DataType) extends UserDefinedAggregateFunction {
  override def inputSchema: StructType = new StructType().add("x", IntegerType)
  override def bufferSchema: StructType = new StructType()
  override def deterministic: Boolean = true
  override def initialize(buffer: MutableAggregationBuffer): Unit = {}
  override def update(buffer: MutableAggregationBuffer, input: Row): Unit = {}
  override def merge(buffer1: MutableAggregationBuffer, buffer2: Row): Unit = {}
  override def evaluate(buffer: Row): Any = null
}

/** A UDAF that returns a FILE EXTERNAL, for registration by class name. */
private class ExternalFileTypeUDAF extends FileTypeUDAF(FileType.external)

/** A V2 aggregate function that returns `dataType`; only its return type is used by the tests. */
private class FileTypeAggregateFunction(dataType: DataType) extends UnboundFunction {
  override def name(): String = "file_fn"
  override def description(): String = name()
  override def bind(inputType: StructType): BoundFunction =
    new AggregateFunction[java.lang.Long, AnyRef] {
      override def inputTypes(): Array[DataType] = Array(LongType)
      override def resultType(): DataType = dataType
      override def name(): String = "file_fn"
      override def newAggregationState(): java.lang.Long = 0L
      override def update(state: java.lang.Long, input: InternalRow): java.lang.Long = state
      override def merge(left: java.lang.Long, right: java.lang.Long): java.lang.Long = left
      override def produceResult(state: java.lang.Long): AnyRef = null
    }
}
