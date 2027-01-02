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

package org.apache.spark.sql.execution.datasources

import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.{SparkConf, SparkNumberFormatException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.{Column, DataFrame, QueryTest, Row}
import org.apache.spark.sql.DataFrameFunctionsSuite.CodegenFallbackExpr
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BloomFilterMightContain, Cast, Coalesce, Divide, EqualTo, Expression, ExprUtils, IsNotNull, Literal, Or, UnaryExpression, UnsafeRow, Upper}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.catalyst.util.CharVarcharReadMode
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.execution.{ColumnarToRowExec, FileSourceScanExec, FilterExec, InputAdapter, RowDataSourceScanExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.{InMemoryRelation, InMemoryTableScanExec}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.functions.{col, expr}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.DataType
import org.apache.spark.tags.SlowSQLTest

/**
 * Checks the file source scan that normalizes the CHAR and VARCHAR values it returns, which
 * replaces the projection that ApplyCharTypePadding inserts above the scan.
 */
@SlowSQLTest
class CharVarcharScanNormalizationSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  // The read-side defaults and a DSv2 catalog are pinned, as the assertions depend on them.
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.READ_SIDE_CHAR_PADDING.key, "true")
    .set(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "false")
    .set(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key, "false")
    .set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

  // Stores raw values, as an external writer does, and reads them through a table that declares
  // CHAR and VARCHAR columns.
  private def withRawTable(f: => Unit): Unit = {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      Seq(("ab", "ab"), ("a", "abc  "), ("abcde", "x")).toDF("c", "v").write.parquet(path)
      withTable("t") {
        sql(s"CREATE TABLE t (c CHAR(5), v VARCHAR(3)) USING parquet LOCATION '$path'")
        f
      }
    }
  }

  private def scanOf(df: DataFrame): FileSourceScanExec = {
    // sparkPlan rather than executedPlan: AQE wraps the latter, hiding the scan from collectFirst.
    val plan = df.queryExecution.sparkPlan
    plan.collectFirst { case s: FileSourceScanExec => s }
      .getOrElse(fail(s"no file scan in:\n$plan"))
  }

  private def scanNormalizes(df: DataFrame): Boolean = scanOf(df).normalization.isDefined

  private val scanOn = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true"
  private val scanOff = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false"

  test("the scan pads CHAR values, and no projection is inserted above it") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable {
        val df = sql("SELECT c FROM t WHERE c = 'a'")
        checkAnswer(df, Row("a    "))
        assert(scanNormalizes(df))
        assert(!df.queryExecution.analyzed.exists(_.expressions.exists(_.exists {
          case _: StaticInvoke => true
          case _ => false
        })))
      }
    }
  }

  test("a filter on a normalized column is not pushed into the reader") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withRawTable {
        val scan = scanOf(sql("SELECT c FROM t WHERE c = 'a'"))
        assert(scan.dataFilters.isEmpty)
        assert(scan.partitionFilters.isEmpty)
        assert(scan.storageFilters.isEmpty)
      }
    }
  }

  test("a normalizing scan pushes a filter on a column that it does not normalize") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable("np", "nb") {
        sql("CREATE TABLE np (k INT, c CHAR(5)) USING parquet")
        sql("INSERT INTO np VALUES (1, 'a'), (2, 'b')")
        val df = sql("SELECT c FROM np WHERE k = 1")
        checkAnswer(df, Row("a    "))
        val scan = scanOf(df)
        assert(scan.normalization.isDefined)
        assert(scan.dataFilters.exists {
          case EqualTo(k: Attribute, Literal(1, _)) => k.name == "k"
          case _ => false
        }, scan.dataFilters)
        assert(scan.metadata("PushedFilters").contains("EqualTo(k,1)"), scan.metadata)

        sql("CREATE TABLE nb (k INT, c CHAR(5)) USING parquet CLUSTERED BY (k) INTO 4 BUCKETS")
        sql("INSERT INTO nb VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        val bucketDf = sql("SELECT c FROM nb WHERE k = 1")
        checkAnswer(bucketDf, Row("a    "))
        val bucketScan = scanOf(bucketDf)
        assert(bucketScan.normalization.isDefined)
        assert(bucketScan.optionalBucketSet.map(_.cardinality()).contains(1),
          bucketScan.optionalBucketSet)
      }
    }
  }

  test("a filter on a normalized partition column gives the reader its data part") {
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable("pd") {
        sql("CREATE TABLE pd (d INT, c CHAR(3)) USING parquet PARTITIONED BY (c)")
        sql("INSERT INTO pd VALUES (1, 'a'), (2, 'a'), (1, 'b'), (2, 'b'), (1, 'c')")
        val query = "SELECT d, c FROM pd WHERE (c = 'a' AND d = 1) OR (c = 'b' AND d = 2)"
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        assert(expected.map(_.getInt(0)).sorted === Seq(1, 2))
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            val df = sql(query)
            checkAnswer(df, expected)
            val scan = scanOf(df)
            assert(scan.normalization.isDefined === (flag == scanOn), flag)
            assert(scan.dataFilters.exists {
              case Or(EqualTo(d1: Attribute, Literal(1, _)),
                  EqualTo(d2: Attribute, Literal(2, _))) =>
                d1.name == "d" && d2.name == "d"
              case _ => false
            }, s"$flag: ${scan.dataFilters}")
            assert(scan.metadata("PushedFilters").contains("Or(EqualTo(d,1),EqualTo(d,2))"),
              s"$flag: ${scan.metadata}")
            assert(scan.selectedPartitions.partitionCount == 2, flag)
          }
        }
      }
    }
  }

  test("the scan returns the values that the projection returns, under both semantics") {
    Seq("false", "true").foreach { standardSemantics =>
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardSemantics) {
        withRawTable {
          val query = "SELECT c, v FROM t ORDER BY c"
          val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
          withSQLConf(scanOn) {
            val df = sql(query)
            assert(scanNormalizes(df), standardSemantics)
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("a scan of a path normalizes CHAR values that its file schema does not mark") {
    // The file schema has CHAR(4) without the raw-type marker that the relation output carries.
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        spark.range(1).selectExpr("cast('ab' AS CHAR(4)) AS c").write.mode("overwrite")
          .parquet(path)
        def query: DataFrame = spark.read.parquet(path).selectExpr("concat('<', c, '>')")
        val expected = withSQLConf(scanOff) { query.collect().toSeq }
        withSQLConf(scanOn) {
          assert(scanNormalizes(query))
          checkAnswer(query, expected)
        }
        assert(expected === Seq(Row("<ab  >")))
      }
    }
  }

  test("a custom file format keeps its row reader when the scan normalizes") {
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        Seq("x").toDF("c").write.parquet(path)
        withTable("custom") {
          val format = classOf[CustomBatchParquetFileFormat].getName
          sql(s"CREATE TABLE custom (c CHAR(3)) USING $format LOCATION '$path'")
          Seq(scanOff, scanOn).foreach { flag =>
            withSQLConf(flag) {
              val df = sql("SELECT c FROM custom")
              val scan = scanOf(df)
              assert(scan.relation.fileFormat.getClass == classOf[CustomBatchParquetFileFormat])
              assert(scan.supportsColumnar === (flag == scanOff), flag)
              checkAnswer(df, Row("x  "))
            }
          }
        }
      }
    }
  }

  test("the schema of a scan has the metadata of the schema of the projection") {
    withRawTable {
      val off = withSQLConf(scanOff) { spark.table("t").schema }
      val on = withSQLConf(scanOn) { spark.table("t").schema }
      assert(on === off)
    }
  }

  test("a cache built with read-side padding is not used without it") {
    withRawTable {
      val query = "SELECT c FROM t"
      withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        sql(query).cache().collect()
      }
      try {
        val got = withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
          sql(query).collect().toSeq
        }
        // Read the expected values with the cache gone, so the comparison is not a cache hit.
        spark.catalog.clearCache()
        val expected = withSQLConf(scanOff, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
          sql(query).collect().toSeq
        }
        assert(got === expected)
      } finally {
        spark.catalog.clearCache()
      }
    }
  }

  test("a bucketed scan is not used when a normalized column is a bucket column") {
    withTable("b") {
      sql("CREATE TABLE b (c CHAR(5), v INT) USING parquet CLUSTERED BY (c) INTO 2 BUCKETS")
      sql("INSERT INTO b VALUES ('ab', 1), ('abcd', 2)")
      val query = "SELECT c, v FROM b"
      withSQLConf(scanOff) {
        assert(scanOf(sql(query)).bucketedScan)
      }
      withSQLConf(scanOn) {
        assert(!scanOf(sql(query)).bucketedScan)
      }
    }
  }

  test("scans that normalize under different modes are different plans") {
    withRawTable {
      val padded = withSQLConf(scanOn, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        scanOf(sql("SELECT c FROM t"))
      }
      val checked = withSQLConf(scanOn, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
        scanOf(sql("SELECT c FROM t"))
      }
      assert(padded.normalization.isDefined && checked.normalization.isDefined)
      assert(!padded.sameResult(checked))
    }
  }

  test("the metadata-only optimization does not answer a normalized partition column") {
    withSQLConf(scanOn, SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable("p") {
        sql("CREATE TABLE p (v INT, c CHAR(5)) USING parquet PARTITIONED BY (c)")
        sql("INSERT INTO p VALUES (1, 'a'), (2, 'bc')")
        val df = sql("SELECT max(c) FROM p")
        checkAnswer(df, Row("bc   "))
        // The metadata-only rule would replace the scan with the partition metadata.
        scanOf(df)
      }
    }
  }

  test("CACHE TABLE and UNCACHE TABLE share the scan shape of the queries") {
    withRawTable {
      withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        sql("CACHE TABLE t")
        val df = sql("SELECT c FROM t")
        assert(df.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation]))
        sql("UNCACHE TABLE t")
        assert(!spark.catalog.isCached("t"))
        spark.catalog.cacheTable("t")
        sql("UNCACHE TABLE t")
        assert(!spark.catalog.isCached("t"))
      }
    }
  }

  test("REFRESH, DROP and UNCACHE TABLE reach a cache entry built under the other flag value") {
    val cacheManager = spark.sharedState.cacheManager
    for {
      // The padding mode and, under standard semantics, the check mode.
      standard <- Seq(standardOff, standardOn)
      cacheFlag <- Seq(scanOn, scanOff)
      commandFlag <- Seq(scanOff, scanOn)
    } {
      val desc = s"standard semantics ${standard._2}, cached with ${cacheFlag._2}, " +
        s"command with ${commandFlag._2}"
      spark.catalog.clearCache()
      withSQLConf(standard) {
        withTempDir { dir =>
          // The projection keeps the INT column, and in the padding mode the VARCHAR one, as
          // attributes next to the normalized ones.
          val path = new File(dir, "data").getAbsolutePath
          Seq(("ab", "x", 1)).toDF("c", "v", "i").write.parquet(path)
          withTable("rt") {
            sql(s"CREATE TABLE rt (c CHAR(5), v VARCHAR(3), i INT) USING parquet " +
              s"LOCATION '$path'")
            withSQLConf(cacheFlag) {
              sql("CACHE TABLE rt")
              checkAnswer(sql("SELECT * FROM rt"), Row("ab   ", "x", 1))
            }
            // A file that only a REFRESH TABLE makes visible to the cache entry. It is moved in
            // rather than appended, as an append by Spark re-caches the entries of its path.
            val extra = new File(dir, "extra").getAbsolutePath
            Seq(("cd", "y", 2)).toDF("c", "v", "i").coalesce(1).write.parquet(extra)
            val file = new File(extra).listFiles().filter(_.getName.endsWith(".parquet")).head
            Files.move(file.toPath, new File(path, "extra-" + file.getName).toPath)
            withSQLConf(commandFlag) {
              sql("REFRESH TABLE rt")
            }
            withSQLConf(cacheFlag) {
              val df = sql("SELECT * FROM rt")
              assert(df.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation]),
                desc)
              checkAnswer(df, Seq(Row("ab   ", "x", 1), Row("cd   ", "y", 2)))
            }
            withSQLConf(commandFlag) {
              sql("UNCACHE TABLE rt")
            }
            assert(cacheManager.isEmpty, desc)
            withSQLConf(cacheFlag) {
              sql("CACHE TABLE rt")
            }
            withSQLConf(commandFlag) {
              sql("DROP TABLE rt")
            }
            assert(cacheManager.isEmpty, desc)
          }
        }
      }
    }
  }

  test("unpersist across read modes handles a nested CHAR with a quoted field name") {
    withSQLConf(
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
      withRawFileTable(sql("SELECT named_struct('a.b', 'ab') AS s"), "s STRUCT<`a.b`: CHAR(5)>") {
        val cached = withSQLConf(scanOn) { spark.table("t").cache() }
        try {
          checkAnswer(cached, Row(Row("ab   ")))
          val cacheManager = spark.sharedState.cacheManager
          assert(cacheManager.lookupCachedData(cached).isDefined)
          withSQLConf(scanOff) {
            spark.table("t").unpersist()
          }
          assert(cacheManager.lookupCachedData(cached).isEmpty)
        } finally {
          spark.catalog.clearCache()
        }
      }
    }
  }

  test("Dataset.unpersist reaches a cache entry built under the other flag value") {
    val cacheManager = spark.sharedState.cacheManager
    withTable("ut") {
      sql("CREATE TABLE ut (c CHAR(5), i INT) USING parquet")
      sql("INSERT INTO ut VALUES ('ab', 1)")
      for ((cacheFlag, unpersistFlag) <- Seq((scanOn, scanOff), (scanOff, scanOn))) {
        val desc = s"cached with ${cacheFlag._2}, unpersisted with ${unpersistFlag._2}"
        spark.catalog.clearCache()
        try {
          val cached = withSQLConf(cacheFlag) { spark.table("ut") }
          val other = withSQLConf(unpersistFlag) { spark.table("ut") }
          // The two read the table in different shapes, which only the comparison across read
          // modes matches.
          assert(readModesOf(cached).map(_.isDefined) === Seq(cacheFlag == scanOn), desc)
          assert(readModesOf(other).map(_.isDefined) === Seq(unpersistFlag == scanOn), desc)
          withSQLConf(cacheFlag) {
            cached.cache()
          }
          assert(!cacheManager.isEmpty, desc)
          withSQLConf(unpersistFlag) {
            other.unpersist()
          }
          assert(cacheManager.isEmpty, desc)
        } finally {
          spark.catalog.clearCache()
        }
      }
    }
  }

  test("a non-cascade Dataset.unpersist across flag values re-compiles a dependent entry") {
    val cacheManager = spark.sharedState.cacheManager
    def readsCacheEntry(df: DataFrame): Boolean = cacheManager.lookupCachedData(df)
      .getOrElse(fail("no cache entry")).cachedRepresentation.cacheBuilder.cachedPlan
      .exists(_.isInstanceOf[InMemoryTableScanExec])
    // Without AQE, the cached physical plan shows the in-memory scan of the entry it reads.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withTable("dt") {
        sql("CREATE TABLE dt (c CHAR(5), i INT) USING parquet")
        sql("INSERT INTO dt VALUES ('ab', 1), ('cd', 2)")
        for ((cacheFlag, unpersistFlag) <- Seq((scanOn, scanOff), (scanOff, scanOn))) {
          val desc = s"cached with ${cacheFlag._2}, unpersisted with ${unpersistFlag._2}"
          spark.catalog.clearCache()
          try {
            // Neither entry is materialized, so the unpersist re-compiles the second.
            val (table, filtered) = withSQLConf(cacheFlag) {
              val table = spark.table("dt")
              table.cache()
              val filtered = table.filter($"i" === 1)
              filtered.cache()
              (table, filtered)
            }
            assert(readsCacheEntry(filtered), desc)
            val other = withSQLConf(unpersistFlag) { spark.table("dt") }
            assert(readModesOf(other).map(_.isDefined) === Seq(unpersistFlag == scanOn), desc)
            withSQLConf(unpersistFlag) {
              other.unpersist()
            }
            assert(cacheManager.lookupCachedData(table).isEmpty, desc)
            assert(!readsCacheEntry(filtered), desc)
            checkAnswer(filtered, Row("ab   ", 1))
          } finally {
            spark.catalog.clearCache()
          }
        }
      }
    }
  }

  // Joins a big table, whose scan is the application side of a runtime bloom filter on `k`, with a
  // small one, and runs `f` on it. `bigColumn` is the DDL of the column that the query reads from
  // the big table, and `bigValue` the SQL expression of its values.
  private def withBloomJoin(bigColumn: String, bigValue: String)(f: => Unit): Unit = {
    withTable("big") {
      sql(s"CREATE TABLE big (k INT, $bigColumn) USING parquet")
      sql(s"INSERT INTO big SELECT id, $bigValue FROM range(600)")
      withBloomBuildSide(f)
    }
  }

  private def withBloomBuildSide(f: => Unit): Unit = {
    withTable("small") {
      sql("CREATE TABLE small (k INT, v INT) USING parquet")
      sql("INSERT INTO small SELECT id, id FROM range(30)")
      withBloomConfs(f)
    }
  }

  // The configs under which a join plans a runtime bloom filter that the scan of its application
  // side is offered as a storage filter, as in ParquetStorageFilterSuite.
  private def withBloomConfs(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
        SQLConf.RUNTIME_BLOOM_FILTER_ENABLED.key -> "true",
        SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "0",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      f
    }
  }

  test("a scan that pads a top-level CHAR column keeps its storage filters") {
    // Storage filters are the runtime bloom filters of a join, so the scan of the application
    // side of a join gets one on its join key, as in ParquetStorageFilterSuite.
    val query = "SELECT big.k, big.c FROM big JOIN small ON big.k = small.k WHERE small.v = 5"
    withBloomJoin("c CHAR(5)", "CAST(id AS STRING)") {
      // Control: without the normalization the application-side scan gets the bloom.
      withSQLConf(scanOff) {
        assert(bloomJoinScan(sql(query)).storageFilters.nonEmpty)
      }
      // The scan returns batches and normalizes them, and the bloom filter still applies to the
      // key, which the scan does not normalize.
      withSQLConf(scanOn) {
        val scan = bloomJoinScan(sql(query))
        assert(scan.supportsColumnar)
        assert(scan.storageFilters.nonEmpty)
        checkAnswer(sql(query), withSQLConf(scanOff) { sql(query).collect().toSeq })
      }
    }
  }

  test("standard semantics: a scan that checks a VARCHAR column keeps its storage filters") {
    // Without constraint propagation, no IS NOT NULL on the join key leads the filter of the
    // application side, so the checking scan returns batches and keeps the bloom on its key.
    val query = "SELECT big.k, big.c FROM big JOIN small ON big.k = small.k WHERE small.v = 5"
    withBloomJoin("c VARCHAR(5)", "CAST(id AS STRING)") {
      withSQLConf(standardOn, SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        assert(expected === Seq(Row(5, "5")))
        withSQLConf(scanOn) {
          val scan = bloomJoinScan(sql(query))
          assert(scan.normalization.exists(_.mode == CharVarcharReadMode.Check), scan)
          assert(scan.supportsColumnar, scan)
          assert(scan.storageFilters.exists(_.references.exists(_.name == "k")), scan)
          checkAnswer(sql(query), expected)
        }
      }
    }
  }

  test("a scan pads the right partition column after the storage filter checked column") {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      // Both partition columns are strings on disk. A stale ordinal pads q instead of p.
      spark.range(0, 600, 1, 1).selectExpr(
        "CAST(id AS INT) AS k", "CAST(id AS INT) AS payload", "'u' AS q", "'x' AS p")
        .write.partitionBy("q", "p").parquet(path)
      withTable("big") {
        sql("CREATE TABLE big (k INT, payload INT, q STRING, p CHAR(3)) USING parquet " +
          s"PARTITIONED BY (q, p) LOCATION '$path'")
        sql("ALTER TABLE big RECOVER PARTITIONS")
        withBloomBuildSide {
          Seq(scanOff, scanOn).foreach { flag =>
            withSQLConf(flag, standardOff) {
              val df = sql("SELECT big.payload, big.q, big.p FROM big JOIN small " +
                "ON big.k = small.k WHERE small.v = 5")
              val scan = bloomJoinScan(df)
              assert(scan.normalization.isDefined === (flag == scanOn), flag)
              assert(scan.supportsColumnar && scan.storageFilters.nonEmpty, scan)
              assert(scan.output.map(_.name).takeRight(3) ===
                Seq(FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME, "q", "p"), scan.output)
              checkAnswer(df, Row(5, "u", "x  "))
            }
          }
        }
      }
    }
  }

  test("a scan that filters rows before a VARCHAR check is not offered storage filters") {
    withBloomJoin("c VARCHAR(5)", "CAST(id AS STRING)") {
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(flag, standardOn) {
          val df = sql("SELECT big.k, big.c FROM big JOIN small ON big.k = small.k " +
            "WHERE small.v = 5 AND big.k >= 0")
          val scan = bloomJoinScan(df)
          if (flag == scanOn) {
            assert(scan.normalization.exists(_.mode == CharVarcharReadMode.Check), scan)
            assert(scan.preNormalizationFilters.exists(_.references.exists(_.name == "k")), scan)
            assert(!scan.supportsColumnar && scan.storageFilters.isEmpty, scan)
            assert(!scan.output.exists(_.name == FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME))
          } else {
            assert(scan.supportsColumnar && scan.storageFilters.nonEmpty, scan)
          }
          checkAnswer(df, Row(5, "5"))
        }
      }
    }
  }

  test("a scan that pads keeps its storage filters and batches along with its row guards") {
    withBloomJoin("c CHAR(5)", "CAST(id AS STRING)") {
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(flag, standardOff) {
          val df = sql("SELECT big.k, big.c FROM big JOIN small ON big.k = small.k " +
            "WHERE small.v = 5 AND big.k >= 0")
          val scan = bloomJoinScan(df)
          if (flag == scanOn) {
            assert(scan.normalization.exists(_.mode == CharVarcharReadMode.Padding), scan)
            assert(scan.preNormalizationFilters.exists(_.references.exists(_.name == "k")), scan)
            assert(!scan.metadata.contains("PreNormalizationFilters"), scan.metadata)
          }
          assert(scan.supportsColumnar && scan.storageFilters.nonEmpty, scan)
          checkAnswer(df, Row(5, "5    "))
        }
      }
    }
  }

  test("a runtime bloom filter on a normalized key is not offered to the reader") {
    // The files store the raw values, which differ from the normalized ones that the bloom filter
    // holds, so a reader that evaluated it on the raw values would drop the matching rows.
    Seq(
      ("CHAR(5)", standardOff, "CAST(id AS STRING)"),
      ("VARCHAR(5)", standardOn, "concat(CAST(id AS STRING), '       ')")
    ).foreach { case (keyType, standard, rawValue) =>
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        spark.range(0, 600, 1, 1).selectExpr("CAST(id AS INT) AS k", s"$rawValue AS c")
          .write.parquet(path)
        withTable("big", "small") {
          withSQLConf(standard) {
            sql(s"CREATE TABLE big (k INT, c $keyType) USING parquet LOCATION '$path'")
            sql(s"CREATE TABLE small (c $keyType, v INT) USING parquet")
            sql("INSERT INTO small SELECT rpad(CAST(id AS STRING), 5, ' '), id FROM range(30)")
          }
          withBloomConfs {
            withSQLConf(standard) {
              val query = "SELECT big.k, big.c FROM big JOIN small ON big.c = small.c " +
                "WHERE small.v = 5"
              val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
              assert(expected === Seq(Row(5, "5    ")), keyType)
              withSQLConf(scanOn) {
                val df = sql(query)
                val scan = bloomJoinScan(df)
                val clue = s"$keyType: $scan"
                assert(scan.normalization.exists(_.columns.nonEmpty), clue)
                assert(scan.supportsColumnar, clue)
                val plan = df.queryExecution.sparkPlan
                assert(plan.exists {
                  case f: FilterExec => f.condition.exists {
                    case b: BloomFilterMightContain => b.references.exists(_.name == "c")
                    case _ => false
                  }
                  case _ => false
                }, s"no runtime bloom filter on c in:\n$plan")
                assert(!scan.storageFilters.exists(_.references.exists(_.name == "c")),
                  scan.storageFilters)
                checkAnswer(df, expected)
              }
            }
          }
        }
      }
    }
  }

  test("a normalizing scan of nested CHAR values returns rows and is not offered storage filters") {
    val query = "SELECT big.k, big.s.c FROM big JOIN small ON big.k = small.k WHERE small.v = 5"
    withBloomJoin("s STRUCT<c: CHAR(5)>", "named_struct('c', CAST(id AS STRING))") {
      withSQLConf(scanOff) {
        assert(bloomJoinScan(sql(query)).storageFilters.nonEmpty)
      }
      withSQLConf(scanOn) {
        val scan = bloomJoinScan(sql(query))
        assert(!scan.supportsColumnar)
        assert(scan.storageFilters.isEmpty)
        checkAnswer(sql(query), withSQLConf(scanOff) { sql(query).collect().toSeq })
      }
    }
  }

  // The scan of the application side of the query of `withBloomJoin`.
  private def bloomJoinScan(df: DataFrame): FileSourceScanExec = {
    val plan = df.queryExecution.sparkPlan
    plan.collectFirst {
      case s: FileSourceScanExec if s.tableIdentifier.exists(_.table == "big") => s
    }.getOrElse(fail(s"no scan of big in:\n$plan"))
  }

  test("a batch scan normalizes CHAR and VARCHAR values as the projection does") {
    for {
      standardSemantics <- Seq("false", "true")
      offHeap <- Seq("false", "true")
    } {
      withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standardSemantics,
          SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offHeap,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "4") {
        withTempDir { dir =>
          val path = new File(dir, "data").getAbsolutePath
          // Nulls, empty and short values, and values with trailing spaces, over several batches.
          val rows = (0 until 40).map { i =>
            val c = i % 5 match {
              case 0 => null
              case 1 => ""
              case 2 => "a"
              case 3 => "abcd"
              case _ => "ab  "
            }
            val v = i % 4 match {
              case 0 => null
              case 1 => "a"
              case 2 => "abc  "
              case _ => "ab"
            }
            (i, c, v)
          }
          rows.toDF("id", "c", "v").coalesce(1).write.parquet(path)
          withTable("t") {
            sql(s"CREATE TABLE t (id INT, c CHAR(4), v VARCHAR(3)) USING parquet LOCATION '$path'")
            val query = "SELECT id, c, v FROM t ORDER BY id"
            val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
            withSQLConf(scanOn) {
              val df = sql(query)
              val scan = scanOf(df)
              assert(scan.supportsColumnar, s"standard=$standardSemantics offHeap=$offHeap")
              assert(scan.normalization.isDefined, s"standard=$standardSemantics")
              checkAnswer(df, expected)
            }
          }
        }
      }
    }
  }

  test("LIMIT reads a wide CHAR without padding or checking the rest of the batch") {
    val numRows = 4096
    val width = 524288
    withSQLConf(standardOn,
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> numRows.toString) {
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        // One file and one row group. Padding all 4096 values would take 2 GiB. Make the
        // second row invalid so an eager implementation fails before allocating that memory.
        spark.range(0, numRows, 1, 1)
          .selectExpr(s"IF(id = 1, repeat('x', ${width + 1}), 'a') AS c")
          .write.option("parquet.block.size", 8 * 1024 * 1024).option("compression", "snappy")
          .parquet(path)
        val files = new File(path).listFiles().filter(_.getName.endsWith(".parquet"))
        assert(files.length == 1 && files.head.length() < 1024 * 1024)
        withTable("wide") {
          sql(s"CREATE TABLE wide (c CHAR($width)) USING parquet LOCATION '$path'")
          Seq(scanOff, scanOn).foreach { flag =>
            withSQLConf(flag) {
              val df = sql("SELECT length(c) FROM wide LIMIT 1")
              val scan = scanOf(df)
              assert(scan.supportsColumnar, scan)
              assert(scan.normalization.isDefined === (flag == scanOn), flag)
              assert(df.collect().toSeq === Seq(Row(width)), flag)
              // Checking is deferred, not skipped: requesting the next row must fail.
              val e = intercept[SparkRuntimeException] {
                sql("SELECT length(c) FROM wide LIMIT 2").collect()
              }
              assert(e.getCondition === "EXCEED_LIMIT_LENGTH", flag)
            }
          }
        }
      }
    }
  }

  test("a normalized sort column is not reported as the output ordering of a bucketed scan") {
    withSQLConf(SQLConf.LEGACY_BUCKETED_TABLE_SCAN_OUTPUT_ORDERING.key -> "true") {
      // The sort columns, then the output ordering without the normalization, which is the sort
      // order, and with it, which stops at the first normalized sort column.
      Seq(
        ("c", Seq("c"), Nil),
        ("c, s", Seq("c", "s"), Nil),
        ("s, c", Seq("s", "c"), Seq("s"))).foreach { case (sortColumns, withoutScan, withScan) =>
        withTable("o") {
          sql("CREATE TABLE o (k INT, c CHAR(5), s INT) USING parquet CLUSTERED BY (k) " +
            s"SORTED BY ($sortColumns) INTO 1 BUCKETS")
          // One write task, so one file per bucket: the bucketed scan reports an output ordering.
          sql("INSERT INTO o SELECT /*+ REPARTITION(1) */ * " +
            "FROM VALUES (1, 'ab', 2), (2, 'a', 1) AS v(k, c, s)")
          def ordering: Seq[String] = scanOf(sql("SELECT k, c, s FROM o")).outputOrdering
            .map(_.child).collect { case a: Attribute => a.name }
          withSQLConf(scanOff) {
            assert(ordering === withoutScan, sortColumns)
          }
          withSQLConf(scanOn) {
            assert(ordering === withScan, sortColumns)
          }
        }
      }
    }
  }

  test("a filter on a normalized partition column prunes partitions under both flags") {
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(flag) {
          withTable("pp") {
            sql("CREATE TABLE pp (v INT, c CHAR(3)) USING parquet PARTITIONED BY (c)")
            sql("INSERT INTO pp VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            val df = sql("SELECT v FROM pp WHERE c = 'a'")
            checkAnswer(df, Row(1))
            assert(scanOf(df).selectedPartitions.totalNumberOfFiles == 1, flag)
          }
        }
      }
    }
  }

  test("dynamic partition pruning on a normalized partition column prunes under both flags") {
    withSQLConf(
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(flag) {
          withTable("fact", "dim") {
            sql("CREATE TABLE fact (v INT, c CHAR(3)) USING parquet PARTITIONED BY (c)")
            sql("INSERT INTO fact VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            sql("CREATE TABLE dim (k CHAR(3), w INT) USING parquet")
            sql("INSERT INTO dim VALUES ('a', 1), ('b', 2), ('c', 3)")
            val df = sql("SELECT f.v FROM fact f JOIN dim d ON f.c = d.k WHERE d.w = 2")
            assert(df.collect().toSeq === Seq(Row(2)))
            val scan = df.queryExecution.executedPlan.collectFirst {
              case s: FileSourceScanExec if s.tableIdentifier.exists(_.table == "fact") => s
            }.getOrElse(fail(s"no scan of fact in:\n${df.queryExecution.executedPlan}"))
            assert(scan.metrics("numPartitions").value == 1, flag)
          }
        }
      }
    }
  }

  test("dynamic partition pruning on a normalized partition column runs without codegen and " +
      "under AQE") {
    withSQLConf(
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      for {
        aqe <- Seq("false", "true")
        codegen <- Seq("false", "true")
        flag <- Seq(scanOff, scanOn)
      } {
        withSQLConf(flag,
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
          withTable("fact", "dim") {
            sql("CREATE TABLE fact (v INT, c CHAR(3)) USING parquet PARTITIONED BY (c)")
            sql("INSERT INTO fact VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            sql("CREATE TABLE dim (k CHAR(3), w INT) USING parquet")
            sql("INSERT INTO dim VALUES ('a', 1), ('b', 2), ('c', 3)")
            val df = sql("SELECT f.v FROM fact f JOIN dim d ON f.c = d.k WHERE d.w = 2")
            checkAnswer(df, Row(2))
            // Under AQE the scan is in the final plan, which the wrapper exposes after the run.
            val plan = df.queryExecution.executedPlan match {
              case a: AdaptiveSparkPlanExec => a.finalPhysicalPlan
              case p => p
            }
            val scan = plan.collectFirst {
              case s: FileSourceScanExec if s.tableIdentifier.exists(_.table == "fact") => s
            }.getOrElse(fail(s"no scan of fact in:\n$plan"))
            assert(scan.metrics("numPartitions").value == 1, s"$flag, aqe=$aqe, codegen=$codegen")
          }
        }
      }
    }
  }

  test("a filter on a normalized partition column prunes unpadded partition directories") {
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTempDir { dir =>
        // The directories hold the raw values, as an external writer leaves them.
        val path = new File(dir, "data").getAbsolutePath
        Seq((1, "a"), (2, "b"), (3, "c")).toDF("v", "c").write.partitionBy("c").parquet(path)
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            withTable("pu") {
              sql(s"CREATE TABLE pu (v INT, c CHAR(3)) USING parquet PARTITIONED BY (c) " +
                s"LOCATION '$path'")
              sql("ALTER TABLE pu RECOVER PARTITIONS")
              val df = sql("SELECT v FROM pu WHERE c = 'a'")
              checkAnswer(df, Row(1))
              assert(scanOf(df).selectedPartitions.totalNumberOfFiles == 1, flag)
            }
          }
        }
      }
    }
  }

  test("standard semantics: filters on CHAR and VARCHAR partition columns prune as without " +
      "the flag") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTempDir { dir =>
        // The directories hold the raw values, as an external writer leaves them: unpadded CHAR
        // values, and a VARCHAR(3) value longer than 3 only by trailing blanks, which the check
        // trims. Under standard semantics a CHAR column is compared with a STRING as a STRING,
        // so the filters on c compare the padded values.
        val path = new File(dir, "data").getAbsolutePath
        Seq((1, "a", "abc  "), (2, "b", "abc"), (3, "a", "x")).toDF("id", "c", "v")
          .write.partitionBy("c", "v").parquet(path)
        withTable("sv") {
          sql(s"CREATE TABLE sv (id INT, c CHAR(3), v VARCHAR(3)) USING parquet " +
            s"PARTITIONED BY (c, v) LOCATION '$path'")
          sql("ALTER TABLE sv RECOVER PARTITIONS")
          Seq(
            "SELECT id, c, v FROM sv WHERE v = 'abc'" -> 2,
            "SELECT id, c, v FROM sv WHERE c = 'a  '" -> 2,
            "SELECT id, c, v FROM sv WHERE c = 'b  ' AND v = 'abc'" -> 1).foreach {
            case (query, numPartitions) =>
              val expected = withSQLConf(scanOff) {
                val df = sql(query)
                assert(scanOf(df).selectedPartitions.partitionCount == numPartitions, query)
                df.collect().toSeq
              }
              assert(expected.size == numPartitions, query)
              withSQLConf(scanOn) {
                val df = sql(query)
                assert(scanNormalizes(df), query)
                assert(scanOf(df).selectedPartitions.partitionCount == numPartitions, query)
                checkAnswer(df, expected)
              }
          }
        }
      }
    }
  }

  test("an INSERT that reads a cached table hits the cache entry under the flag") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTempDir { dir =>
        // Cache a table, then remove its files so that only a cache hit can answer the INSERT.
        val path = new File(dir, "data").getAbsolutePath
        Seq("ab", "a").toDF("c").write.parquet(path)
        withTable("t", "t2") {
          sql(s"CREATE TABLE t (c CHAR(5)) USING parquet LOCATION '$path'")
          sql("CREATE TABLE t2 (c STRING) USING parquet")
          sql("CACHE TABLE t")
          val expected = sql("SELECT c FROM t").collect().map(r => Row(r.getString(0)))
          new File(path).listFiles().filter(_.getName.endsWith(".parquet")).foreach(_.delete())
          sql("INSERT INTO t2 SELECT c FROM t")
          checkAnswer(sql("SELECT c FROM t2"), expected.toSeq)
        }
      }
    }
  }

  test("a batch ORC scan normalizes data and partition CHAR values as the projection does") {
    // ORC declares no vector types, and its partition values come as constant vectors.
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.ORC_IMPLEMENTATION.key -> "native",
        SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> "true",
        SQLConf.ORC_VECTORIZED_READER_BATCH_SIZE.key -> "4") {
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        (0 until 20).map(i => (i, Seq(null, "", "a", "abcd")(i % 4), Seq("a", "ab", "abc")(i % 3)))
          .toDF("id", "c", "p").write.partitionBy("p").orc(path)
        withTable("o") {
          sql(s"CREATE TABLE o (id INT, c CHAR(4), p CHAR(3)) USING orc PARTITIONED BY (p) " +
            s"LOCATION '$path'")
          sql("ALTER TABLE o RECOVER PARTITIONS")
          val query = "SELECT id, c, p FROM o"
          val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
          withSQLConf(scanOn) {
            val df = sql(query)
            assert(scanOf(df).supportsColumnar)
            assert(scanOf(df).normalization.isDefined)
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("a batch scan normalizes CHAR columns around metadata columns") {
    // Generated metadata columns sit between the data and the partition columns, and constant ones
    // come last, so a normalized column must be found by its position in the scan output.
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "3") {
      withTable("m") {
        sql("CREATE TABLE m (id INT, c CHAR(4), p CHAR(3)) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO m SELECT id, repeat('a', CAST(id % 4 AS INT)), " +
          "repeat('b', CAST(id % 3 AS INT)) FROM range(20)")
        val query = "SELECT id, c, p, _metadata.row_index, _metadata.file_name FROM m"
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        withSQLConf(scanOn) {
          val df = sql(query)
          assert(scanOf(df).supportsColumnar)
          assert(scanOf(df).normalization.isDefined)
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("a batch scan read from another session uses the vector types of the relation") {
    for ((offHeapA, offHeapB) <- Seq(("false", "true"), ("true", "false"))) {
      withTable("t") {
        sql("CREATE TABLE t (id INT, c CHAR(4)) USING parquet")
        sql("INSERT INTO t SELECT id, repeat('a', CAST(id % 4 AS INT)) FROM range(20)")
        withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
            SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offHeapA) {
          spark.table("t").createOrReplaceGlobalTempView("gv")
          try {
            val expected = sql("SELECT id, c FROM global_temp.gv").collect().toSeq
            val other = spark.newSession()
            other.conf.set(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key, "true")
            other.conf.set(SQLConf.READ_SIDE_CHAR_PADDING.key, "true")
            other.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, "true")
            other.conf.set(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key, "true")
            other.conf.set(SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key, offHeapB)
            val df = other.sql("SELECT id, c FROM global_temp.gv")
            assert(scanOf(df).supportsColumnar, s"$offHeapA $offHeapB")
            assert(scanOf(df).normalization.isDefined, s"$offHeapA $offHeapB")
            checkAnswer(df, expected)
          } finally {
            spark.catalog.dropGlobalTempView("gv")
          }
        }
      }
    }
  }

  test("standard semantics: a filter on another column discards a row before the scan checks it") {
    // With the projection, the optimizer pushes a filter on another column below the check, so
    // only the rows that it keeps are checked. The scan evaluates such a filter before it checks,
    // so it checks the same rows, whatever row groups the reader returns. The two rows below
    // share one row group, which the reader returns for the filter on id.
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        Seq((1, "ab"), (2, "abcdefgh")).toDF("id", "c").coalesce(1).write.parquet(path)
        withTable("s") {
          sql(s"CREATE TABLE s (id INT, c CHAR(3)) USING parquet LOCATION '$path'")
          val query = "SELECT c FROM s WHERE id = 1"
          withSQLConf(scanOff) {
            checkAnswer(sql(query), Row("ab "))
          }
          withSQLConf(scanOn) {
            val df = sql(query)
            assert(scanNormalizes(df))
            checkAnswer(df, Row("ab "))
          }
          // A filter on the CHAR column compares the checked value, so every row is checked.
          Seq(scanOff, scanOn).foreach { flag =>
            withSQLConf(flag) {
              val e = intercept[SparkRuntimeException](
                sql("SELECT c FROM s WHERE c = 'ab '").collect())
              assert(e.getCondition === "EXCEED_LIMIT_LENGTH", flag)
            }
          }
        }
      }
    }
  }

  gridTest("standard semantics: filtering one normalized column while projecting another")(
      Seq("no", "long")) { rejectedC2 =>
    withSQLConf(standardOn, SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
      withTempPath { path =>
        Seq(("a ", "ok "), ("a", null), ("b", rejectedC2)).toDF("c1", "c2")
          .coalesce(1).write.parquet(path.toString)
        withTable("s") {
          sql(s"CREATE TABLE s (c1 VARCHAR(1), c2 VARCHAR(2)) USING parquet LOCATION '$path'")
          // Project c2 as a STRING: its trimming or length error must come from the read, not
          // from a VARCHAR check when the result is decoded.
          def filtered(key: String): DataFrame =
            sql(s"SELECT c1, concat('<', c2, '>') FROM s WHERE c1 = '$key'")
          def checkC2LengthError(df: DataFrame): Unit = {
            checkError(
              exception = intercept[SparkRuntimeException](df.collect()),
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "2"))
          }

          for (flag <- Seq(scanOff, scanOn); codegen <- Seq(false, true)) {
            withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
              val df = filtered("a")
              val scan = scanOf(df)
              assert(scan.normalization.isDefined === (flag == scanOn), scan)
              assert(scan.supportsColumnar === codegen, scan)
              // With the flag off the optimizer pushes the filter below the projection. The
              // batch scan also defers c2 until c1 passes, but the row scan checks both first.
              if (rejectedC2 == "long" && flag == scanOn && !codegen) {
                checkC2LengthError(df)
              } else {
                checkAnswer(df, Seq(Row("a", "<ok>"), Row("a", null)))
              }
              if (rejectedC2 == "long") {
                checkC2LengthError(filtered("b"))
              }
              if (codegen) {
                withSQLConf(SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> "1") {
                  checkAnswer(filtered("a"), Seq(Row("a", "<ok>"), Row("a", null)))
                  if (rejectedC2 == "long") {
                    checkC2LengthError(filtered("b"))
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("a top-level scan lists its pre-normalization filters only when it returns rows") {
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false") {
      withTable("pf") {
        sql("CREATE TABLE pf (k INT, c CHAR(5)) USING parquet")
        sql("INSERT INTO pf VALUES (1, 'a'), (1, 'b'), (2, 'a')")
        for {
          standard <- Seq(standardOff, standardOn)
          vectorized <- Seq("false", "true")
          flag <- Seq(scanOff, scanOn)
        } {
          withSQLConf(standard, flag,
              SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized) {
            val df = sql("SELECT c FROM pf WHERE k = 1 AND CAST(c AS STRING) = 'a    '")
            val scan = scanOf(df)
            val clue = s"$standard $flag vectorized=$vectorized: $scan"
            assert(scan.normalization.isDefined === (flag == scanOn), clue)
            val filters = scan.preNormalizationFilters
            if (flag == scanOn) {
              // Both a check and the padding get the guard on k, and the null checks that the
              // filter evaluates before reading c. Only a check, which the guard runs before,
              // needs a row read.
              assert(filters.exists(_.exists {
                case EqualTo(k: Attribute, Literal(1, _)) => k.name == "k"
                case _ => false
              }), filters)
              assert(filters.forall {
                case IsNotNull(_: Attribute) => true
                case f => f.references.forall(_.name == "k")
              }, filters)
              val returnsRows = vectorized == "false" || standard == standardOn
              assert(scan.supportsColumnar === !returnsRows, clue)
              assert(scan.metadata.get("PreNormalizationFilters").exists(_.contains("k#")) ===
                returnsRows, scan.metadata)
            } else {
              assert(filters.isEmpty, filters)
              assert(!scan.metadata.contains("PreNormalizationFilters"), scan.metadata)
            }
            checkAnswer(df, Row("a    "))
          }
        }
      }
    }
  }

  test("a row scan that pads top-level CHAR values filters rows on raw columns first") {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      (1 to 10).map(i => (i, "c" + i)).toDF("id", "c").coalesce(1).write.parquet(path)
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, c CHAR(100)) USING parquet LOCATION '$path'")
        val query = "SELECT c FROM t WHERE id = 5"
        for (vectorized <- Seq("false", "true")) {
          withSQLConf(standardOff, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
              SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized,
              SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false") {
            val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
            assert(expected === Seq(Row("c5" + " " * 98)))
            withSQLConf(scanOn) {
              val df = sql(query)
              val scan = scanOf(df)
              val clue = s"vectorized=$vectorized: $scan"
              assert(scan.normalization.exists(_.mode == CharVarcharReadMode.Padding), clue)
              // The guards do not keep the scan from returning batches, which ignore them.
              assert(scan.supportsColumnar === vectorized.toBoolean, clue)
              val guards = scan.preNormalizationFilters
              assert(guards.nonEmpty, clue)
              assert(guards.forall(_.references.forall(_.name == "id")), guards)
              assert(scan.metadata.contains("PreNormalizationFilters") === !scan.supportsColumnar,
                scan.metadata)
              checkAnswer(df, expected)
            }
          }
        }
      }
    }
  }

  test("a raw filter does not hide an earlier ANSI cast on a normalized column") {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      // One row group so its statistics cannot discard the malformed row for k > 0.
      Seq(("bad", 0, None), ("1", 1, Some(1))).toDF("c", "k", "nk")
        .coalesce(1).write.parquet(path)
      withTable("pf") {
        sql(s"CREATE TABLE pf (c CHAR(3), k INT, nk INT) USING parquet LOCATION '$path'")
        for {
          standard <- Seq(standardOff, standardOn)
          vectorized <- Seq("false", "true")
          flag <- Seq(scanOff, scanOn)
        } {
          withSQLConf(standard, flag, SQLConf.ANSI_ENABLED.key -> "true",
              SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized,
              SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
              SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false",
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
            for (key <- Seq("k", "nk")) {
              val castFirst = sql(s"SELECT c FROM pf WHERE CAST(c AS INT) > 0 AND $key > 0")
              val scan = scanOf(castFirst)
              assert(scan.normalization.isDefined === (flag == scanOn), scan)
              if (standard == standardOff) {
                assert(scan.supportsColumnar === vectorized.toBoolean, scan)
              }
              val e = intercept[SparkNumberFormatException](castFirst.collect())
              assert(e.getCondition === "CAST_INVALID_INPUT", scan)
              checkAnswer(sql(s"SELECT c FROM pf WHERE $key > 0 AND CAST(c AS INT) > 0"),
                Row("1  "))
            }
            // On the malformed row this guard is NULL, not FALSE, so the cast must still run.
            val e = intercept[SparkNumberFormatException] {
              sql("SELECT c FROM pf WHERE k IN (1, NULL) AND CAST(c AS INT) > 0").collect()
            }
            assert(e.getCondition === "CAST_INVALID_INPUT", flag)
          }
        }
      }
    }
  }

  test("an explicit null guard stays with a potentially throwing raw predicate") {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      Seq((None, "bad", 0, "a"), (Some(1), "1", 1, "a")).toDF("k", "s", "d", "c")
        .coalesce(1).write.parquet(path)
      withTable("guarded") {
        sql("CREATE TABLE guarded (k INT, s STRING, d INT, c CHAR(3)) " +
          s"USING parquet LOCATION '$path'")
        for (flag <- Seq(scanOff, scanOn); codegen <- Seq("false", "true")) {
          withSQLConf(flag, standardOn, SQLConf.ANSI_ENABLED.key -> "true",
              SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
              SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> "true",
              SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false",
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
            for (p <- Seq("CAST(s AS INT) > 0", "10 / d > 0")) {
              // The final k > 0 implies the *explicit* null check before p.
              val df = sql(s"SELECT c FROM guarded WHERE k IS NOT NULL AND $p " +
                "AND length(c) > 0 AND k > 0")
              checkAnswer(df, Row("a  "))
              // The scan may evaluate p, which the filter evaluates first, but only after the
              // explicit null check, as the filter does.
              val guards = scanOf(df).preNormalizationFilters
              val raising = guards.indexWhere(!ExprUtils.canEvaluateUnconditionally(_))
              assert(raising == -1 || guards.take(raising).exists {
                case IsNotNull(k: Attribute) => k.name == "k"
                case _ => false
              }, guards)
            }
          }
        }
      }
    }
  }

  test("a raw filter guards nested padding that would produce duplicate map keys") {
    withSQLConf(standardOff, SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION",
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false") {
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        Seq(("0", Map("a" -> 1, "a " -> 2)), ("1", Map("z" -> 3))).toDF("k", "m")
          .coalesce(1).write.parquet(path)
        withTable("nested_map") {
          sql("CREATE TABLE nested_map (k STRING, m MAP<CHAR(2), INT>) " +
            s"USING parquet LOCATION '$path'")
          Seq(scanOff, scanOn).foreach { flag =>
            withSQLConf(flag) {
              for (guard <- Seq("k = '1'", "CAST(k AS INT) > 0")) {
                checkAnswer(sql(s"SELECT m FROM nested_map WHERE $guard"), Row(Map("z " -> 3)))
              }
              val e = intercept[SparkRuntimeException](sql("SELECT m FROM nested_map").collect())
              assert(e.getCondition === "DUPLICATED_MAP_KEY", flag)
            }
          }
        }
      }
    }
  }

  test("written and inferred null checks on a nested CHAR map column") {
    withSQLConf(standardOff, SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION",
        SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true",
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false") {
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        Seq(("0", Map("a" -> 1, "a " -> 2)), ("1", Map("z" -> 3))).toDF("k", "m")
          .coalesce(1).write.parquet(path)
        withTable("nested_map") {
          sql("CREATE TABLE nested_map (k STRING, m MAP<CHAR(2), INT>) " +
            s"USING parquet LOCATION '$path'")
          // With the flag off, the null check written in the query evaluates the padded map, which
          // fails on the first row before the cast rejects it. The null check that constraint
          // propagation infers from element_at is over the raw map, so k = '1' rejects that row
          // first.
          val written = "SELECT m FROM nested_map WHERE m IS NOT NULL AND CAST(k AS INT) > 0"
          val inferred = "SELECT m FROM nested_map WHERE k = '1' AND element_at(m, 'z ') = 3"
          val writtenAndImplied = s"$written AND element_at(m, 'z ') = 3"
          for (flag <- Seq(scanOff, scanOn); codegen <- Seq("false", "true");
              inOrder <- Seq("false", "true")) {
            withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
                SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder) {
              val clue = s"$flag codegen=$codegen inOrder=$inOrder"
              if (flag == scanOn) {
                val scan = scanOf(sql(written))
                assert(scan.normalization.exists(!_.isTopLevel), scan)
              }
              val e = intercept[SparkRuntimeException](sql(written).collect())
              assert(e.getCondition === "DUPLICATED_MAP_KEY", clue)
              checkAnswer(sql(inferred), Row(Map("z " -> 3)))
              // If element_at also implies the written check, the scan treats it as a raw guard.
              // The projection instead pads the map before the cast can discard the first row.
              if (flag == scanOn) {
                checkAnswer(sql(writtenAndImplied), Row(Map("z " -> 3)))
              } else {
                val err = intercept[SparkRuntimeException](sql(writtenAndImplied).collect())
                assert(err.getCondition === "DUPLICATED_MAP_KEY", clue)
              }
              if (flag == scanOn) {
                // The written null check ends the guards, and the inferred one does not.
                val scan = scanOf(sql(written))
                val guards = scan.preNormalizationFilters ++ scan.interpretedGuards.toSeq.flatten
                assert(!guards.exists(_.exists(_.isInstanceOf[Cast])), s"$clue: $guards")
                val inferredGuards = scanOf(sql(inferred)).preNormalizationFilters
                assert(inferredGuards.exists(g =>
                  !g.isInstanceOf[IsNotNull] && g.references.exists(_.name == "k")),
                  s"$clue: $inferredGuards")
              }
            }
          }
        }
      }
    }
  }

  // Stores the raw values of the nested CHAR field s.c and of k in one row group, so that its
  // statistics cannot discard the first row for k > 0.
  private def withNestedRawTable(rows: Seq[(String, Int)])(f: => Unit): Unit = {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      rows.toDF("c", "k").selectExpr("named_struct('c', c) AS s", "k")
        .coalesce(1).write.parquet(path)
      withTable("nested") {
        sql(s"CREATE TABLE nested (s STRUCT<c: CHAR(3)>, k INT) USING parquet LOCATION '$path'")
        f
      }
    }
  }

  test("a raw filter does not hide an earlier ANSI cast on a nested CHAR field") {
    withNestedRawTable(Seq(("bad", 0), ("1", 1))) {
      for (flag <- Seq(scanOff, scanOn); codegen <- Seq("false", "true")) {
        withSQLConf(flag, standardOff, SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
            SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
          val clue = s"$flag codegen=$codegen"
          val castFirst = sql("SELECT s FROM nested WHERE CAST(s.c AS INT) > 0 AND k > 0")
          val scan = scanOf(castFirst)
          assert(scan.normalization.exists(!_.isTopLevel) === (flag == scanOn), scan)
          val e = intercept[SparkNumberFormatException](castFirst.collect())
          assert(e.getCondition === "CAST_INVALID_INPUT", clue)
          checkAnswer(sql("SELECT s FROM nested WHERE k > 0 AND CAST(s.c AS INT) > 0"),
            Row(Row("1  ")))
          // On the malformed row this guard is NULL, not FALSE, so the cast must still run.
          val nullGuard = intercept[SparkNumberFormatException] {
            sql("SELECT s FROM nested WHERE k IN (1, NULL) AND CAST(s.c AS INT) > 0").collect()
          }
          assert(nullGuard.getCondition === "CAST_INVALID_INPUT", clue)
        }
      }
    }
  }

  test("standard semantics: a raw filter does not hide an earlier nested length error") {
    withNestedRawTable(Seq(("long", 0), ("a", 1))) {
      for (flag <- Seq(scanOff, scanOn); codegen <- Seq("false", "true")) {
        withSQLConf(flag, standardOn,
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
          val clue = s"$flag codegen=$codegen"
          val checkFirst = sql("SELECT s FROM nested WHERE s.c = 'a  ' AND k > 0")
          val scan = scanOf(checkFirst)
          assert(scan.normalization.exists(!_.isTopLevel) === (flag == scanOn), scan)
          val e = intercept[SparkRuntimeException](checkFirst.collect())
          assert(e.getCondition === "EXCEED_LIMIT_LENGTH", clue)
          val guarded = sql("SELECT s FROM nested WHERE k > 0 AND s.c = 'a  '")
          if (flag == scanOn) {
            val guards = scanOf(guarded).preNormalizationFilters
            assert(guards.exists(_.references.exists(_.name == "k")),
              s"$clue: $guards\n${guarded.queryExecution.sparkPlan}")
          }
          checkAnswer(guarded, Row(Row("a  ")))
        }
      }
    }
  }

  test("a written null check on a nested CHAR field ends the scan's raw guards") {
    withNestedRawTable(Seq(("a", 1), ("b", 0))) {
      val query = "SELECT s FROM nested WHERE s.c IS NOT NULL AND k = 1"
      for (flag <- Seq(scanOff, scanOn); codegen <- Seq("false", "true")) {
        withSQLConf(flag, standardOff, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
          val clue = s"$flag codegen=$codegen"
          if (flag == scanOn) {
            val scan = scanOf(sql(query))
            assert(scan.normalization.exists(!_.isTopLevel), scan)
            val guards = scan.preNormalizationFilters ++ scan.interpretedGuards.toSeq.flatten
            assert(!guards.exists(_.exists(_.isInstanceOf[EqualTo])), s"$clue: $guards")
          }
          checkAnswer(sql(query), Row(Row("a  ")))
        }
      }
    }
  }

  test("a null check on a top-level CHAR column stays a raw guard") {
    val query = "SELECT k FROM t WHERE c IS NOT NULL AND k = 1"
    // Each mode reads its own table.
    for (standard <- Seq(standardOff, standardOn)) {
      withRawFileTable(Seq((1, "a"), (2, "b")).toDF("k", "c"), "k INT, c CHAR(3)") {
        withSQLConf(standard, scanOn, SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
          val scan = scanOf(sql(query))
          assert(scan.normalization.exists(_.isTopLevel) && !scan.supportsColumnar, scan)
          assert(scan.preNormalizationFilters.exists(_.exists {
            case IsNotNull(a: Attribute) => a.name == "c"
            case _ => false
          }), (standard, scan.preNormalizationFilters))
          checkAnswer(sql(query), Row(1))
        }
      }
    }
  }

  test("a raw filter guards only length checks that follow it") {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      Seq(("long", 0), ("a", 1)).toDF("c", "k").coalesce(1).write.parquet(path)
      withTable("pf") {
        sql(s"CREATE TABLE pf (c CHAR(3), k INT) USING parquet LOCATION '$path'")
        for (flag <- Seq(scanOff, scanOn); vectorized <- Seq("false", "true")) {
          withSQLConf(standardOn, flag,
              SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized,
              SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false") {
            val e = intercept[SparkRuntimeException] {
              sql("SELECT c FROM pf WHERE c = 'a  ' AND k > 0").collect()
            }
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH", flag)
            checkAnswer(sql("SELECT c FROM pf WHERE k > 0 AND c = 'a  '"), Row("a  "))
            // Legacy whole-stage filters stop even at NULL, so this row is never checked.
            withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
                SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "true") {
              checkAnswer(sql("SELECT c FROM pf WHERE k IN (1, NULL) AND c = 'a  '"), Row("a  "))
            }
          }
        }
      }
    }
  }

  test("a filter on another column that can fail does not run before an earlier conjunct") {
    // Under ANSI mode, 10 / k fails for k = 0. It is written after the filter on the normalized
    // column, which discards that row, so the scan leaves it to the filter above, as the
    // optimizer keeps it after that filter above the padding projection.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true", SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable("af") {
        sql("CREATE TABLE af (k INT, c CHAR(3)) USING parquet")
        sql("INSERT INTO af VALUES (0, 'b'), (1, 'a')")
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            val df = sql("SELECT c FROM af WHERE c = 'a' AND 10 / k > 1")
            val scan = scanOf(df)
            assert(scan.normalization.isDefined === (flag == scanOn), flag)
            assert(!scan.preNormalizationFilters.exists(_.exists(_.isInstanceOf[Divide])),
              scan.preNormalizationFilters)
            checkAnswer(df, Row("a  "))
          }
        }
      }
    }
  }

  // Writes the rows of `df` to one file of `format`, in one row group for Parquet so that its
  // statistics cannot discard a row, and reads them through a table `t` with the columns `ddl`.
  private def withRawFileTable(df: => DataFrame, ddl: String, format: String = "parquet")(
      f: => Unit): Unit = {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      df.coalesce(1).write.format(format).save(path)
      withTable("t") {
        sql(s"CREATE TABLE t ($ddl) USING $format LOCATION '$path'")
        f
      }
    }
  }

  // The rows a query returns, or the condition of the error it fails with.
  private def outcomeOf(query: String): Either[String, Seq[Row]] = {
    try {
      Right(sql(query).collect().toSeq)
    } catch {
      case e: SparkThrowable if e.getCondition != null => Left(e.getCondition)
    }
  }

  test("a nested scan evaluates an explicit null check where the filter above it does") {
    // The filter evaluates the IS NOT NULL on k before the cast on s with whole-stage codegen off
    // or with the null checks in order, and otherwise defers it to k > 0, after the cast.
    withRawFileTable(
        Seq((None, "bad", "a"), (Some(1), "1", "a")).toDF("k", "s", "c")
          .selectExpr("k", "s", "named_struct('c', c) AS n"),
        "k INT, s STRING, n STRUCT<c: CHAR(3)>") {
      val query = "SELECT n FROM t WHERE k IS NOT NULL AND CAST(s AS INT) > 0 AND n.c = 'a  ' " +
        "AND k > 0"
      for (codegen <- Seq("false", "true"); inOrder <- Seq("false", "true")) {
        withSQLConf(standardOff, SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
            SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
            SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder) {
          val clue = s"codegen=$codegen inOrder=$inOrder"
          val expected = withSQLConf(scanOff) { outcomeOf(query) }
          if (codegen == "false" || inOrder == "true") {
            assert(expected === Right(Seq(Row(Row("a  ")))), clue)
          } else {
            assert(expected === Left("CAST_INVALID_INPUT"), clue)
          }
          withSQLConf(scanOn) {
            assert(scanOf(sql(query)).normalization.exists(!_.isTopLevel), clue)
            assert(outcomeOf(query) === expected, clue)
          }
        }
      }
    }
  }

  gridTest("a scan follows the filter's null check when whole-stage codegen falls back")(
      Seq(false, true)) { nested =>
    val value = if (nested) "n.c" else "c"
    val ddl = if (nested) "n STRUCT<c: CHAR(3)>" else "c CHAR(3)"
    withRawFileTable({
      val raw = Seq((None, "bad", "long"), (Some(1), "1", "a")).toDF("k", "s", "c")
      if (nested) raw.selectExpr("k", "s", "named_struct('c', c) AS n") else raw
    }, s"k INT, s STRING, $ddl") {
      val filter = s"k IS NOT NULL AND CAST(s AS INT) > 0 AND $value = 'a  ' AND k > 0"
      withSQLConf(standardOn, SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
          SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> "false") {
        // Also filter and project file metadata, which the scan reads as flat columns.
        for {
          hasName <- Seq("true", "length(_metadata.file_name) > 0")
          vectorized <- (if (nested) Seq(false) else Seq(false, true))
        } {
          val query = s"SELECT $value, $hasName FROM t WHERE $filter AND $hasName"
          for (flag <- Seq(scanOff, scanOn)) {
            val clue = (flag, hasName, vectorized)
            val reader = SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized.toString
            withSQLConf(flag, reader) {
              val scan = scanOf(sql(query))
              assert(scan.normalization.isDefined === (flag == scanOn), clue)
              assert(scan.supportsColumnar === vectorized, clue)
              assert(outcomeOf(query) === Left("CAST_INVALID_INPUT"), clue)
              withSQLConf(SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> "1") {
                assert(outcomeOf(query) === Right(Seq(Row("a  ", true))), clue)
              }
            }
          }
        }
        // Rebinding the whole struct must keep the public name of the generated row index.
        val metadataQuery = s"SELECT $value FROM t WHERE k > 0 AND " +
          "get_json_object(to_json(_metadata), '$.row_index') = '1'"
        for (flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag, SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> "1") {
            assert(outcomeOf(metadataQuery) === Right(Seq(Row("a  "))), flag)
          }
        }
      }
    }
  }

  test("standard semantics: a scan evaluates an explicit null check where the filter does") {
    withRawFileTable(Seq((None, "long"), (Some(1), "a")).toDF("k", "c"), "k INT, c CHAR(3)") {
      val query = "SELECT c FROM t WHERE k IS NOT NULL AND c = 'a  ' AND k > 0"
      for (codegen <- Seq("false", "true"); inOrder <- Seq("false", "true")) {
        withSQLConf(standardOn, SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
            SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
            SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder) {
          val clue = s"codegen=$codegen inOrder=$inOrder"
          val expected = withSQLConf(scanOff) { outcomeOf(query) }
          if (codegen == "false" || inOrder == "true") {
            assert(expected === Right(Seq(Row("a  "))), clue)
          } else {
            assert(expected === Left("EXCEED_LIMIT_LENGTH"), clue)
          }
          withSQLConf(scanOn) {
            assert(!scanOf(sql(query)).supportsColumnar, clue)
            assert(outcomeOf(query) === expected, clue)
          }
        }
      }
    }
  }

  test("standard semantics: a scan applies a leading raw filter that can fail before checking") {
    withSQLConf(standardOn, SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
      withRawFileTable(Seq((1, "-1", "toolong"), (2, "5", "abc")).toDF("k", "s", "c"),
          "k INT, s STRING, c CHAR(3)") {
        val query = "SELECT c FROM t WHERE k > 0 AND CAST(s AS INT) > 0"
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            if (flag == scanOn) {
              val guards = scanOf(sql(query)).preNormalizationFilters
              assert(guards.exists(_.exists(_.isInstanceOf[Cast])), guards)
            }
            checkAnswer(sql(query), Row("abc"))
          }
        }
      }
      withRawFileTable(Seq(("2", "toolong"), ("1", "abc")).toDF("k", "c"), "k STRING, c CHAR(3)",
          "csv") {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            checkAnswer(sql("SELECT c FROM t WHERE CAST(k AS INT) = 1"), Row("abc"))
          }
        }
      }
    }
  }

  test("a row scan that pads applies a leading raw filter that does not declare itself total") {
    withRawFileTable(Seq(("x", "a"), ("y", "b")).toDF("k", "c"), "k STRING, c CHAR(3)") {
      withSQLConf(standardOff, scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
        val df = sql("SELECT c FROM t WHERE upper(k) = 'X'")
        val scan = scanOf(df)
        assert(!scan.supportsColumnar, scan)
        assert(scan.preNormalizationFilters.exists(_.exists(_.isInstanceOf[Upper])),
          scan.preNormalizationFilters)
        assert(scan.metadata.get("PreNormalizationFilters").exists(_.contains("upper(")),
          scan.metadata)
        checkAnswer(df, Row("a  "))
      }
    }
  }

  test("standard semantics: the legacy NULL short circuit applies only to a compiled filter") {
    withRawFileTable(Seq(("long", 0), ("a", 1)).toDF("c", "k"), "c CHAR(3), k INT") {
      val query = "SELECT c FROM t WHERE k IN (1, NULL) AND c = 'a  '"
      for (codegen <- Seq("false", "true"); flag <- Seq(scanOff, scanOn)) {
        withSQLConf(standardOn, flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
            SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "true",
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false") {
          if (codegen == "true") {
            // The compiled filter drops the row at the NULL conjunct, before reading c.
            checkAnswer(sql(query), Row("a  "))
          } else {
            assert(outcomeOf(query) === Left("EXCEED_LIMIT_LENGTH"), flag)
          }
        }
      }
      // A filter with more fields than whole-stage codegen takes is not compiled either.
      withSQLConf(standardOn, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "1",
          SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "true",
          SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false") {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            assert(outcomeOf("SELECT * FROM t WHERE k IN (1, NULL) AND c = 'a  '") ===
              Left("EXCEED_LIMIT_LENGTH"), flag)
          }
        }
      }
      // Falling back after compilation must not apply the compiled filter's NULL short circuit.
      withSQLConf(standardOn, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> "1",
          SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            assert(outcomeOf(query) === Left("EXCEED_LIMIT_LENGTH"), flag)
          }
        }
      }
    }
  }

  test("under the legacy NULL short circuit, a scan stops its guards at a NULL one") {
    // The compiled filter drops the row at k IN (1, NULL) without evaluating the cast on 'bad'.
    withRawFileTable(Seq((0, "bad", "a"), (1, "1", "a")).toDF("k", "s", "c"),
        "k INT, s STRING, c CHAR(3)") {
      for (standard <- Seq(standardOff, standardOn); flag <- Seq(scanOff, scanOn)) {
        withSQLConf(standard, flag, SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "true",
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false") {
          checkAnswer(sql("SELECT c FROM t WHERE k IN (1, NULL) AND CAST(s AS INT) > 0"),
            Row("a  "))
        }
      }
    }
  }

  test("standard semantics: a scan drops a row on which its whole filter is NULL") {
    withRawFileTable(Seq((0, "long"), (1, "a")).toDF("k", "c"), "k INT, c CHAR(3)") {
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(standardOn, flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false") {
          checkAnswer(sql("SELECT c FROM t WHERE k IN (1, NULL)"), Row("a  "))
        }
      }
    }
  }

  test("standard semantics: a raw filter that can fail does not keep a scan from batches") {
    withRawFileTable(Seq(("1", "a"), ("2", "b")).toDF("k", "c"), "k STRING, c CHAR(3)") {
      withSQLConf(standardOn, scanOn, SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
        val df = sql("SELECT c FROM t WHERE CAST(k AS INT) = 1")
        val scan = scanOf(df)
        assert(scan.supportsColumnar, scan)
        // A row scan would evaluate the cast first; the batch scan ignores it.
        assert(scan.preNormalizationFilters.exists(_.exists(_.isInstanceOf[Cast])),
          scan.preNormalizationFilters)
        assert(!scan.metadata.contains("PreNormalizationFilters"), scan.metadata)
        checkAnswer(df, Row("a  "))
      }
    }
  }

  test("a nested scan's guards follow the filter under either null check order on fallback") {
    withRawFileTable(
        Seq((None, "bad", "a"), (Some(1), "1", "a")).toDF("k", "s", "c")
          .selectExpr("k", "s", "named_struct('c', c) AS n"),
        "k INT, s STRING, n STRUCT<c: CHAR(3)>") {
      val query = "SELECT n FROM t WHERE k IS NOT NULL AND CAST(s AS INT) > 0 AND n.c = 'a  ' " +
        "AND k > 0"
      for (inOrder <- Seq("false", "true")) {
        withSQLConf(standardOff, SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> "1",
            SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder) {
          // The stage falls back to the interpreted filter, which evaluates the null check first.
          val expected = withSQLConf(scanOff) { outcomeOf(query) }
          assert(expected === Right(Seq(Row(Row("a  ")))), inOrder)
          withSQLConf(scanOn) {
            assert(outcomeOf(query) === expected, inOrder)
          }
        }
      }
    }
  }

  test("a scan filtered on file metadata plans and keeps its guards on raw columns") {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      Seq((1, "a")).toDF("k", "c").write.parquet(path)
      Seq((2, "b")).toDF("k", "c").write.mode("append").parquet(path)
      withTable("t") {
        sql(s"CREATE TABLE t (k INT, c CHAR(3)) USING parquet LOCATION '$path'")
        val fileOfK = withSQLConf(scanOff) {
          sql("SELECT k, _metadata.file_name FROM t").collect()
            .map(row => row.getInt(0) -> row.getString(1)).toMap
        }
        withSQLConf(standardOff, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
          for (vectorized <- Seq("false", "true")) {
            withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized) {
              val query = s"SELECT c FROM t WHERE _metadata.file_path LIKE '%${fileOfK(1)}'"
              val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
              assert(expected === Seq(Row("a  ")), vectorized)
              withSQLConf(scanOn) {
                val df = sql(query)
                assert(scanOf(df).normalization.isDefined, vectorized)
                assert(scanOf(df).supportsColumnar === vectorized.toBoolean, vectorized)
                checkAnswer(df, expected)
              }
            }
          }
          withSQLConf(scanOn, SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
            val df = sql(s"SELECT c FROM t WHERE k = 1 AND _metadata.file_name = '${fileOfK(1)}'")
            val guards = scanOf(df).preNormalizationFilters
            assert(guards.exists(isGuardOnK1), guards)
            assert(!guards.exists(_.references.exists(_.name == FileFormat.METADATA_NAME)), guards)
            checkAnswer(df, Row("a  "))
          }
        }
      }
    }
  }

  // Whether a guard holds the conjunct k = 1.
  private def isGuardOnK1(guard: Expression): Boolean = guard.exists {
    case EqualTo(k: Attribute, Literal(1, _)) => k.name == "k"
    case _ => false
  }

  test("a row scan that pads takes raw guards past a read of a padded value") {
    withRawFileTable(Seq((1, "1", "x"), (2, "bad", "y"), (1, "bad", "y")).toDF("k", "s", "c"),
        "k INT, s STRING, c CHAR(5)") {
      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
        val query = "SELECT c FROM t WHERE c = 'x' AND k = 1"
        withSQLConf(standardOff) {
          val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
          assert(expected === Seq(Row("x    ")))
          withSQLConf(scanOn) {
            val guards = scanOf(sql(query)).preNormalizationFilters
            assert(guards.exists(isGuardOnK1), guards)
            checkAnswer(sql(query), expected)
          }
          // The filter evaluates a cast that can raise before k = 1, so the guards end before it.
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
            val castQuery = "SELECT c FROM t WHERE c = 'x' AND CAST(s AS INT) > 0 AND k = 1"
            val expectedCast = withSQLConf(scanOff) { outcomeOf(castQuery) }
            assert(expectedCast === Right(Seq(Row("x    "))))
            withSQLConf(scanOn) {
              val guards = scanOf(sql(castQuery)).preNormalizationFilters
              assert(!guards.exists(_.exists(_.isInstanceOf[Cast])), guards)
              assert(!guards.exists(isGuardOnK1), guards)
              assert(outcomeOf(castQuery) === expectedCast)
            }
          }
        }
        // Checks can fail, so their guards still end at the first read of a checked value. The
        // table is read with c as CHAR(5) here, and a comparison with CHAR(5) does not pad a
        // shorter literal, so compare c with one that fills the length.
        withSQLConf(standardOn, scanOn) {
          val standardQuery = "SELECT c FROM t WHERE c = 'x    ' AND k = 1"
          val guards = scanOf(sql(standardQuery)).preNormalizationFilters
          assert(!guards.exists(isGuardOnK1), guards)
          checkAnswer(sql(standardQuery), Row("x    "))
        }
      }
    }
    // So can nested padding.
    withRawFileTable(Seq((1, "x"), (2, "y")).toDF("k", "c")
        .selectExpr("k", "named_struct('c', c) AS n"), "k INT, n STRUCT<c: CHAR(5)>") {
      withSQLConf(standardOff, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
        // A comparison with a nested CHAR field does not pad its other side.
        val query = "SELECT n FROM t WHERE n.c = 'x    ' AND k = 1"
        assert(withSQLConf(scanOff) { sql(query).collect().toSeq } === Seq(Row(Row("x    "))))
        withSQLConf(scanOn) {
          val guards = scanOf(sql(query)).preNormalizationFilters
          assert(!guards.exists(isGuardOnK1), guards)
          checkAnswer(sql(query), Row(Row("x    ")))
        }
      }
    }
  }

  test("standard semantics: a filter that codegen does not compile gets interpreted guards") {
    withRawFileTable(Seq((0, "long"), (1, "a")).toDF("k", "c"), "k INT, c CHAR(3)") {
      // A conjunct that codegen does not generate, TRUE on both rows, keeps the filter out of
      // whole-stage codegen, and so does NO_CODEGEN.
      def interpretedOnly(): DataFrame = spark.table("t")
        .where(expr("k IN (1, NULL)") && Column(CodegenFallbackExpr(expr("k > -1").expr)) &&
          expr("c = 'a  '"))
        .select("c")
      def plain(): DataFrame = sql("SELECT c FROM t WHERE k IN (1, NULL) AND c = 'a  '")
      for ((name, query, conf) <- Seq(
          ("CodegenFallback", () => interpretedOnly(), Nil),
          ("NO_CODEGEN", () => plain(), Seq(SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")))) {
        withSQLConf(Seq(standardOn, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "true",
            SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") ++ conf: _*) {
          for (flag <- Seq(scanOff, scanOn)) {
            withSQLConf(flag) {
              // The interpreted filter evaluates the length check after the NULL conjunct.
              val e = intercept[SparkRuntimeException](query().collect())
              assert(e.getCondition === "EXCEED_LIMIT_LENGTH", (name, flag))
              if (flag == scanOn) {
                // The scan expects the interpreted filter, so it has no other guards for it.
                val scan = scanOf(query())
                assert(scan.interpretedGuards.isEmpty, (name, scan))
                assert(scan.preNormalizationFilters.exists {
                  case Coalesce(Seq(_, Literal(true, _))) => true
                  case _ => false
                }, (name, scan.preNormalizationFilters))
              }
            }
          }
        }
      }
    }
  }

  test("a padding batch scan filters rows before copying them when its stage falls back") {
    withRawFileTable(Seq((1, "a"), (2, "b")).toDF("k", "c"), "k INT, c CHAR(5)") {
      withSQLConf(standardOff, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        // The transition below the filter lets it read the batch rows before they are copied.
        withSQLConf(scanOn) {
          val plan = sql("SELECT c FROM t WHERE k = 1").queryExecution.executedPlan
          val transition = plan.collectFirst { case t: ColumnarToRowExec => t }
            .getOrElse(fail(s"no ColumnarToRowExec in:\n$plan"))
          assert(transition.hasNormalizedFileInput, plan)
        }
        for (query <- Seq("SELECT c FROM t WHERE k = 1", "SELECT k FROM t WHERE c = 'a'")) {
          withSQLConf(SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> "1") {
            val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
            withSQLConf(scanOn) {
              assert(scanOf(sql(query)).supportsColumnar, query)
              checkAnswer(sql(query), expected)
            }
          }
        }
      }
    }
  }

  test("a padding batch scan filters rows before copying them under a filter without codegen") {
    withRawFileTable((0 until 100).map(i => (i, "x" + i)).toDF("k", "c"), "k INT, c CHAR(10)") {
      // A condition without code generation keeps the filter out of whole-stage codegen, which
      // compiles the transition below it into a stage of its own. It is the only conjunct, so it
      // reads every row, as the optimizer moves such a conjunct after the others.
      def query(): DataFrame = spark.table("t")
        .where(Column(CountCopiedRows(expr("k = 5").expr)))
        .select("c")
      withSQLConf(standardOff, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val expected = withSQLConf(scanOff) { query().collect().toSeq }
        assert(expected === Seq(Row("x5        ")))
        withSQLConf(scanOn) {
          val plan = query().queryExecution.executedPlan
          assert(plan.exists {
            case FilterExec(_, WholeStageCodegenExec(t: ColumnarToRowExec)) =>
              t.hasNormalizedFileInput
            case _ => false
          }, plan)
          assert(scanOf(query()).supportsColumnar, plan)
          // With the stage below the filter compiled, and when it falls back, the filter reads
          // the row views of the batch, not the rows copied with every CHAR value padded.
          for (limit <- Seq(SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.defaultValueString, "1")) {
            withSQLConf(SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> limit) {
              CountCopiedRows.count.set(0)
              checkAnswer(query(), expected)
              assert(CountCopiedRows.count.get() === 0, s"hugeMethodLimit=$limit")
            }
          }
        }
      }
    }
  }

  test("standard semantics: a single-task row scan coalesces the input of its compiled guards") {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      // Two files, each with a row that the filter keeps.
      Seq((1, "a", 1), (2, "b", 1)).toDF("k", "c", "g").coalesce(1).write.parquet(path)
      Seq((1, "a", 2), (3, "c", 2)).toDF("k", "c", "g").coalesce(1)
        .write.mode("append").parquet(path)
      withTable("t") {
        sql(s"CREATE TABLE t (k INT, c CHAR(3), g INT) USING parquet LOCATION '$path'")
        val query = "SELECT g, count(*) FROM t WHERE k = 1 AND c = 'a  ' GROUP BY g"
        withSQLConf(standardOn, SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key -> "true",
            SQLConf.SINGLE_TASK_EXECUTION_MAX_NUM_FILES.key -> "2",
            SQLConf.SINGLE_TASK_EXECUTION_MIN_NUM_BYTES.key -> "0",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
          assert(expected.toSet === Set(Row(1, 1), Row(2, 1)))
          withSQLConf(scanOn) {
            val plan = sql(query).queryExecution.executedPlan
            val scan = plan.collectFirst { case s: FileSourceScanExec => s }
              .getOrElse(fail(s"no file scan in:\n$plan"))
            // The compiled filter reads the scan's compiled-guard input, which must coalesce the
            // two files' partitions as the scan's own input does.
            assert(scan.useSingleTaskExecution && scan.interpretedGuards.isDefined &&
              !scan.supportsColumnar, scan)
            assert(scan.inputRDD.getNumPartitions === 2, scan)
            val input = FileSourceScanExec.compiledFilterInput(InputAdapter(scan))
              .getOrElse(fail(s"no compiled filter input for $scan"))
            assert(input.getNumPartitions === 1)
            checkAnswer(sql(query), expected)
          }
        }
      }
    }
  }

  test("standard semantics: a leading file metadata filter keeps a checking scan on rows") {
    withRawFileTable(Seq((1, "a"), (2, "toolong")).toDF("k", "c"), "k INT, c CHAR(3)") {
      withSQLConf(standardOn, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
        // The metadata filter counts as a filter on a column the scan does not normalize.
        val query = "SELECT c FROM t WHERE _metadata.row_index < 1 AND c = 'a  '"
        val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
        assert(expected === Seq(Row("a  ")))
        withSQLConf(scanOn) {
          val scan = scanOf(sql(query))
          assert(!scan.supportsColumnar && scan.storageFilters.isEmpty, scan)
          checkAnswer(sql(query), expected)
        }
        // A conjunct that codegen does not generate: the metadata guard drops the overlong row.
        def uncompiled(): DataFrame = spark.table("t")
          .where(expr("_metadata.row_index < 1") &&
            Column(CodegenFallbackExpr(expr("k > -1").expr)) && expr("c = 'a  '"))
          .select("c")
        def outcome(): Either[String, Seq[Row]] = try {
          Right(uncompiled().collect().toSeq)
        } catch {
          case e: SparkThrowable if e.getCondition != null => Left(e.getCondition)
        }
        val expectedUncompiled = withSQLConf(scanOff) { outcome() }
        assert(expectedUncompiled === Right(Seq(Row("a  "))))
        withSQLConf(scanOn) {
          assert(outcome() === expectedUncompiled)
        }
      }
    }
  }

  test("standard semantics: a batch scan's filter checks a null before a checked read") {
    val kept: Either[String, Seq[Row]] = Right(Seq(Row("a  ")))
    val tooLong: Either[String, Seq[Row]] = Left("EXCEED_LIMIT_LENGTH")
    // With the null checks in order, the compiled filter evaluates the explicit IS NOT NULL on k
    // before it reads c, which the batch scan checks when it is read, as with the flag off.
    // Without them, it reads c first with the flag on or off.
    withRawFileTable(Seq((None, "long"), (Some(1), "a")).toDF("k", "c"), "k INT, c CHAR(3)") {
      checkNullBeforeCheckedRead("SELECT c FROM t WHERE k IS NOT NULL AND c = 'a  ' AND k > 0") {
        (codegen, inOrder, _) => if (codegen && !inOrder) tooLong else kept
      }
    }
    // After the cast, which can be NULL, the compiled filter without the null checks in order
    // evaluates the IS NOT NULL on k before the length check of c with the flag off, while over
    // the batch scan it reads the checked column c first. This is the plan-dependent length
    // error that the documentation of the flag describes.
    withRawFileTable(Seq((None, "5", "long"), (Some(1), "1", "a")).toDF("k", "s", "c"),
        "k INT, s STRING, c CHAR(3)") {
      checkNullBeforeCheckedRead(
          "SELECT c FROM t WHERE CAST(s AS INT) > 0 AND k IS NOT NULL AND c = 'a  '") {
        (codegen, inOrder, normalizes) => if (codegen && !inOrder && normalizes) tooLong else kept
      }
    }
  }

  // Runs the query with whole-stage codegen and the null checks in order each off and on, both
  // with scan normalization off and on, and asserts the outcome `expected` gives for each run.
  private def checkNullBeforeCheckedRead(query: String)(
      expected: (Boolean, Boolean, Boolean) => Either[String, Seq[Row]]): Unit = {
    for (codegen <- Seq(false, true); inOrder <- Seq(false, true); normalizes <- Seq(false, true)) {
      withSQLConf(standardOn, SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
          SQLConf.PARQUET_RECORD_FILTER_ENABLED.key -> "false",
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
          SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
          SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder.toString,
          if (normalizes) scanOn else scanOff) {
        val clue = s"$query codegen=$codegen inOrder=$inOrder normalizes=$normalizes"
        if (normalizes) {
          assert(scanOf(sql(query)).supportsColumnar === codegen, clue)
        }
        assert(outcomeOf(query) === expected(codegen, inOrder, normalizes), clue)
      }
    }
  }

  test("standard semantics: a scan returns rows when its filter does not compile") {
    // A conjunct that codegen does not generate, TRUE on both rows, after a cast that rejects
    // the first row. Each mode reads its own table.
    def query(): DataFrame = spark.table("t")
      .where(expr("CAST(s AS INT) > 0") && Column(CodegenFallbackExpr(expr("k > -1").expr)))
      .select("c")
    def inTable(f: => Unit): Unit = {
      withRawFileTable(Seq((1, "-1", "toolong"), (2, "5", "abc")).toDF("k", "s", "c"),
          "k INT, s STRING, c CHAR(3)") {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true")(f)
      }
    }
    // A checking scan returns rows, whose guards drop the first row before checking it.
    inTable {
      withSQLConf(standardOn) {
        val expected = withSQLConf(scanOff) { query().collect().toSeq }
        assert(expected === Seq(Row("abc")))
        withSQLConf(scanOn) {
          val scan = scanOf(query())
          assert(!scan.supportsColumnar && scan.storageFilters.isEmpty, scan)
          checkAnswer(query(), expected)
        }
      }
    }
    // A scan that pads keeps its batches, and its filter reads each batch row before the row is
    // copied.
    inTable {
      withSQLConf(standardOff) {
        val expected = withSQLConf(scanOff) { query().collect().toSeq }
        assert(expected === Seq(Row("abc")))
        withSQLConf(scanOn) {
          assert(scanOf(query()).supportsColumnar)
          checkAnswer(query(), expected)
        }
      }
    }
  }

  test("a V1 TableScan relation is normalized by its scan under the flag, not by a projection") {
    withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTempView("nf") {
        // The schema that TableScanSuite gives the source, whose rows have all these columns.
        sql(
          """
            |CREATE TEMPORARY VIEW nf (
            |`string$%Field` stRIng,
            |binaryField binary,
            |`booleanField` boolean,
            |ByteField tinyint,
            |shortField smaLlint,
            |int_Field iNt,
            |`longField_:,<>=+/~^` Bigint,
            |floatField flOat,
            |doubleField doubLE,
            |decimalField1 decimal,
            |decimalField2 decimal(9,2),
            |dateField dAte,
            |timestampField tiMestamp,
            |varcharField varchaR(12),
            |charField ChaR(18),
            |arrayFieldSimple Array<inT>,
            |arrayFieldComplex Array<Map<String, Struct<key:bigInt>>>,
            |mapFieldSimple MAP<iNt, StRing>,
            |mapFieldComplex Map<Map<stRING, fLOAT>, Struct<key:bigInt>>,
            |structFieldSimple StRuct<key:INt, Value:STrINg>,
            |structFieldComplex StRuct<key:Array<String>, Value:struct<`value_(2)`:Array<date>>>
            |)
            |USING org.apache.spark.sql.sources.AllDataTypesScanSource
            |OPTIONS (
            |  From '1',
            |  To '2',
            |  option_with_underscores 'someval',
            |  option.with.dots 'someval'
            |)
          """.stripMargin)
        val df = sql("SELECT charField FROM nf")
        val analyzed = df.queryExecution.analyzed
        val relation = analyzed.collectFirst { case r: LogicalRelation => r }
          .getOrElse(fail(s"no relation in:\n$analyzed"))
        assert(!relation.relation.isInstanceOf[HadoopFsRelation], relation)
        assert(relation.charVarcharReadMode.contains(CharVarcharReadMode.Padding), relation)
        assert(!analyzed.exists {
          case p: Project => p.projectList.exists(_.exists(_.isInstanceOf[StaticInvoke]))
          case _ => false
        }, analyzed)
        val scan = df.queryExecution.sparkPlan.collectFirst { case s: RowDataSourceScanExec => s }
          .getOrElse(fail(s"no row scan in:\n${df.queryExecution.sparkPlan}"))
        assert(scan.normalization.isDefined, scan)
        checkAnswer(df, Seq(Row("char_1".padTo(18, ' ')), Row("char_2".padTo(18, ' '))))
      }
    }
  }

  test("a scan without CHAR or VARCHAR columns is not normalized") {
    withSQLConf(scanOn) {
      withTempDir { dir =>
        val path = new File(dir, "plain").getAbsolutePath
        Seq((1, "x")).toDF("i", "s").write.parquet(path)
        withTable("plain") {
          sql(s"CREATE TABLE plain (i INT, s STRING) USING parquet LOCATION '$path'")
          assert(!scanNormalizes(sql("SELECT s FROM plain")))
        }
      }
    }
  }

  test("a scalar subquery filter on a normalized partition column prunes partitions") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(flag) {
          withTable("sf", "sd") {
            sql("CREATE TABLE sf (v INT, c CHAR(3)) USING parquet PARTITIONED BY (c)")
            sql("INSERT INTO sf VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            sql("CREATE TABLE sd (k CHAR(3)) USING parquet")
            sql("INSERT INTO sd VALUES ('b')")
            val df = sql("SELECT v FROM sf WHERE c = (SELECT max(k) FROM sd)")
            checkAnswer(df, Row(2))
            val scan = df.queryExecution.executedPlan.collectFirst {
              case s: FileSourceScanExec if s.tableIdentifier.exists(_.table == "sf") => s
            }.getOrElse(fail(s"no scan of sf in:\n${df.queryExecution.executedPlan}"))
            assert(scan.metrics("numPartitions").value == 1, flag)
          }
        }
      }
    }
  }

  test("a static filter on a normalized partition column does not stay above the scan") {
    withSQLConf(scanOn) {
      withTable("sp") {
        sql("CREATE TABLE sp (v INT, c CHAR(3)) USING parquet PARTITIONED BY (c)")
        sql("INSERT INTO sp VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        val df = sql("SELECT v FROM sp WHERE c = 'a'")
        checkAnswer(df, Row(1))
        assert(!df.queryExecution.sparkPlan.exists(_.isInstanceOf[FilterExec]))
      }
    }
  }

  test("dynamic partition pruning prunes unpadded partition directories under both flags") {
    withSQLConf(
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withTempDir { dir =>
        // The directories hold the raw values, as an external writer leaves them.
        val path = new File(dir, "data").getAbsolutePath
        Seq((1, "a"), (2, "b"), (3, "c")).toDF("v", "c").write.partitionBy("c").parquet(path)
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            withTable("fu", "du") {
              sql(s"CREATE TABLE fu (v INT, c CHAR(3)) USING parquet PARTITIONED BY (c) " +
                s"LOCATION '$path'")
              sql("ALTER TABLE fu RECOVER PARTITIONS")
              sql("CREATE TABLE du (k CHAR(3), w INT) USING parquet")
              sql("INSERT INTO du VALUES ('a', 1), ('b', 2), ('c', 3)")
              val df = sql("SELECT f.v FROM fu f JOIN du d ON f.c = d.k WHERE d.w = 2")
              checkAnswer(df, Row(2))
              val scan = df.queryExecution.executedPlan.collectFirst {
                case s: FileSourceScanExec if s.tableIdentifier.exists(_.table == "fu") => s
              }.getOrElse(fail(s"no scan of fu in:\n${df.queryExecution.executedPlan}"))
              assert(scan.metrics("numPartitions").value == 1, flag)
            }
          }
        }
      }
    }
  }

  test("a partition column that the query does not read is not normalized") {
    withTable("pe") {
      sql("CREATE TABLE pe (v INT, c CHAR(3)) USING parquet PARTITIONED BY (c)")
      sql("INSERT INTO pe VALUES (1, 'a')")
      withSQLConf(scanOn) {
        Seq("SELECT v FROM pe", "SELECT count(*) FROM pe").foreach { query =>
          val df = sql(query)
          assert(!scanNormalizes(df), query)
          checkAnswer(df, withSQLConf(scanOff) { sql(query).collect().toSeq })
        }
        val df = sql("SELECT c FROM pe")
        assert(scanNormalizes(df))
        checkAnswer(df, Row("a  "))
      }
    }
  }

  test("the metadata-only optimization answers a partition column that is not normalized") {
    withSQLConf(scanOn, SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
      withTable("mp") {
        sql("CREATE TABLE mp (c CHAR(5), p INT) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO mp VALUES ('a', 1), ('b', 2)")
        val df = sql("SELECT max(p) FROM mp")
        checkAnswer(df, Row(2))
        assert(df.queryExecution.sparkPlan.collectFirst {
          case s: FileSourceScanExec => s
        }.isEmpty)
      }
    }
  }

  test("the metadata-only optimization answers a partition column next to a normalized one") {
    withSQLConf(scanOn, SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable("mt") {
        sql("CREATE TABLE mt (v INT, c CHAR(5), y INT) USING parquet PARTITIONED BY (c, y)")
        sql("INSERT INTO mt VALUES (1, 'a', 10), (2, 'bc', 20)")
        val maxY = sql("SELECT max(y) FROM mt")
        checkAnswer(maxY, Row(20))
        assert(maxY.queryExecution.sparkPlan.collectFirst {
          case s: FileSourceScanExec => s
        }.isEmpty)
        val maxC = sql("SELECT max(c) FROM mt")
        checkAnswer(maxC, Row("bc   "))
        // The metadata-only rule would replace the scan with the partition metadata.
        scanOf(maxC)
      }
    }
  }

  test("the scan normalizes nested CHAR fields, elements and values, with schema pruning") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        sql("SELECT named_struct('a', 'x', 'b', 1) AS s, array('x', 'yy') AS arr, " +
          "map(1, 'z') AS m").write.parquet(path)
        withTable("n") {
          sql(s"CREATE TABLE n (s STRUCT<a: CHAR(3), b: INT>, arr ARRAY<CHAR(3)>, " +
            s"m MAP<INT, CHAR(3)>) USING parquet LOCATION '$path'")
          Seq("SELECT s.a FROM n", "SELECT arr FROM n", "SELECT m FROM n",
              "SELECT s, arr, m FROM n").foreach { query =>
            val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
            withSQLConf(scanOn) {
              val df = sql(query)
              assert(scanNormalizes(df), query)
              checkAnswer(df, expected)
            }
          }
          withSQLConf(scanOn) {
            checkAnswer(sql("SELECT s.a, arr[1] FROM n"), Row("x  ", "yy "))
          }
        }
      }
    }
  }

  test("a view keeps the read mode it was analyzed with") {
    withTempDir { dir =>
      val path = new File(dir, "data").getAbsolutePath
      Seq("ab").toDF("c").write.parquet(path)
      withTable("tv") {
        sql(s"CREATE TABLE tv (c CHAR(5)) USING parquet LOCATION '$path'")
        withView("vw") {
          withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
            sql("CREATE VIEW vw AS SELECT c FROM tv")
          }
          // The view is read from a session with standard semantics, where a scan that took its
          // read mode from the session would check the values instead of padding them.
          withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
            withSQLConf(scanOn) {
              val df = sql("SELECT c FROM vw")
              assert(scanOf(df).normalization.exists(_.mode == CharVarcharReadMode.Padding))
              checkAnswer(df, Row("ab   "))
            }
          }
        }
      }
    }
  }

  private def readModesOf(df: DataFrame): Seq[Option[CharVarcharReadMode]] =
    df.queryExecution.optimizedPlan.collect { case r: LogicalRelation => r.charVarcharReadMode }

  private val standardOn = SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true"
  private val standardOff = SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false"

  test("both sides of a self-join over a view keep the read mode the view was analyzed with") {
    // 'abc  ' is longer than VARCHAR(3) only by trailing blanks: the check trims it, the padding
    // keeps it, so a side read with the check would join one row less.
    withRawTable {
      withView("vw") {
        withSQLConf(standardOff) {
          sql("CREATE VIEW vw AS SELECT c, v FROM t")
        }
        val query = "SELECT a.v, b.v FROM vw a JOIN vw b ON a.v = b.v"
        withSQLConf(standardOn) {
          val expected = withSQLConf(scanOff) { sql(query).collect().toSeq }
          assert(expected.size == 3)
          withSQLConf(scanOn) {
            val df = sql(query)
            assert(readModesOf(df) === Seq.fill(2)(Some(CharVarcharReadMode.Padding)))
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("both sides of a self-join of a DataFrame keep the read mode it was analyzed with") {
    withRawTable {
      def selfJoin(df: DataFrame): DataFrame = df.alias("a").join(df.alias("b"),
        col("a.v") === col("b.v")).select(col("a.v"), col("b.v"))
      withSQLConf(scanOn) {
        val df = withSQLConf(standardOff) { spark.table("t") }
        withSQLConf(standardOn) {
          val joined = selfJoin(df)
          assert(readModesOf(joined) === Seq.fill(2)(Some(CharVarcharReadMode.Padding)))
          assert(joined.collect().length == 3)
          // A fresh query under standard semantics checks the values.
          assert(scanOf(sql("SELECT c, v FROM t")).normalization
            .exists(_.mode == CharVarcharReadMode.Check))
        }
      }
      // With the flag off, a DataFrame analyzed with it on still reads through the scan, and the
      // renewed side gets no padding projection either.
      val df = withSQLConf(scanOn) { spark.table("t") }
      withSQLConf(scanOff) {
        val joined = selfJoin(df)
        assert(!joined.queryExecution.analyzed.exists(_.expressions.exists(_.exists {
          case _: StaticInvoke => true
          case _ => false
        })))
        assert(readModesOf(joined) === Seq.fill(2)(Some(CharVarcharReadMode.Padding)))
        assert(joined.collect().length == 3)
      }
    }
  }

  test("a cache over a normalizing scan is a repeatable read") {
    // The read-side projection evaluates StaticInvoke expressions, which a cache does not trust
    // to be repeatable; the normalization inside the scan is not an expression.
    withTable("mr") {
      sql("CREATE TABLE mr (c CHAR(5)) USING parquet")
      sql("INSERT INTO mr VALUES ('ab')")
      withSQLConf(scanOn) {
        val df = sql("SELECT c FROM mr")
        df.cache()
        try {
          val relation = df.queryExecution.withCachedData.collectFirst {
            case r: InMemoryRelation => r
          }.getOrElse(fail("no cache entry"))
          relation.cacheBuilder.cachedColumnBuffers.count()
          assert(relation.cacheBuilder.isCachedPlanRepeatable)
          checkAnswer(df, Row("ab   "))
        } finally {
          spark.catalog.clearCache()
        }
      }
    }
  }

  test("the statistics of a CHAR column describe the padded values the scan returns") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      withTempDir { dir =>
        // The files hold the raw values, so statistics collected without padding see length 2.
        val path = new File(dir, "data").getAbsolutePath
        Seq("ab").toDF("c").write.parquet(path)
        withTable("st") {
          sql(s"CREATE TABLE st (c CHAR(10)) USING parquet LOCATION '$path'")
          withSQLConf(scanOff, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
            sql("ANALYZE TABLE st COMPUTE STATISTICS FOR COLUMNS c")
          }
          val sizes = Seq(scanOff, scanOn).map { flag =>
            withSQLConf(flag, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
              val plan = sql("SELECT c FROM st").queryExecution.optimizedPlan
              val stat = plan.stats.attributeStats.values.head
              assert(stat.maxLen.contains(10L), flag)
              plan.stats.sizeInBytes
            }
          }
          // The size is estimated from the padded lengths too, as for the projection.
          assert(sizes.distinct.size == 1, sizes)
        }
      }
    }
  }

  test("the padded statistics of a CHAR column keep the statistics of the other columns") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      withTempDir { dir =>
        // The files hold the raw values, so statistics collected without padding see the raw
        // lengths of the CHAR column.
        val path = new File(dir, "data").getAbsolutePath
        Seq(("ab", "x", 1), ("abc", "yz", 2)).toDF("c", "v", "i").write.parquet(path)
        withTable("sm") {
          sql(s"CREATE TABLE sm (c CHAR(10), v VARCHAR(5), i INT) USING parquet " +
            s"LOCATION '$path'")
          withSQLConf(scanOff, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
            sql("ANALYZE TABLE sm COMPUTE STATISTICS FOR COLUMNS c, v, i")
          }
          val stats = Seq(scanOff, scanOn).map { flag =>
            withSQLConf(flag, SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
              val df = sql("SELECT c, v, i FROM sm")
              assert(scanNormalizes(df) === (flag == scanOn), flag)
              val planStats = df.queryExecution.optimizedPlan.stats
              val byName = planStats.attributeStats.toSeq.map { case (attr, stat) =>
                attr.name -> stat
              }.toMap
              assert(byName.keySet === Set("c", "v", "i"), flag)
              assert(byName("c").maxLen.contains(10L), flag)
              (byName, planStats.sizeInBytes)
            }
          }
          // The statistics of each column, and the size estimated from them, are those of the
          // projection.
          assert(stats.head === stats.last)
        }
      }
    }
  }

  test("without plan statistics, a read mode does not change the statistics of a relation") {
    withSQLConf(SQLConf.CBO_ENABLED.key -> "false", SQLConf.PLAN_STATS_ENABLED.key -> "false") {
      withTable("ns") {
        sql("CREATE TABLE ns (c CHAR(10), i INT) USING parquet")
        sql("INSERT INTO ns VALUES ('ab', 1)")
        sql("ANALYZE TABLE ns COMPUTE STATISTICS FOR COLUMNS c, i")
        withSQLConf(scanOn) {
          val relation = sql("SELECT * FROM ns").queryExecution.analyzed.collectFirst {
            case r: LogicalRelation => r
          }.getOrElse(fail("no relation"))
          assert(relation.charVarcharReadMode.isDefined)
          assert(relation.computeStats() ===
            relation.copy(charVarcharReadMode = None).computeStats())
        }
      }
    }
  }

  test("EXPLAIN shows the read mode of a scan that normalizes") {
    withRawTable {
      withSQLConf(scanOn) {
        val df = sql("SELECT c FROM t")
        assert(df.queryExecution.analyzed.toString.contains("ReadMode: Padding"))
        assert(scanOf(df).metadata.get("ReadSideNormalization").contains("Padding(c)"))
      }
      withSQLConf(scanOff) {
        val df = sql("SELECT c FROM t")
        assert(!df.queryExecution.analyzed.toString.contains("ReadMode"))
        assert(!scanOf(df).metadata.contains("ReadSideNormalization"))
      }
    }
  }

  private def withDsv2Table(name: String, schema: String)(f: => Unit): Unit = {
    sql(s"CREATE TABLE testcat.$name ($schema) USING foo")
    try f finally sql(s"DROP TABLE testcat.$name")
  }

  test("a DSv2 read pads a nested CHAR with a quoted field name under both flags") {
    withSQLConf(
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
      withDsv2Table("src", "s STRUCT<`a.b`: CHAR(5)>") {
        // Store a short value so the read, not the write, has to pad it.
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
          sql("INSERT INTO testcat.src SELECT named_struct('a.b', 'ab')")
          sql("INSERT INTO testcat.src VALUES (NULL)")
        }
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            checkAnswer(sql("SELECT s.`a.b`, s IS NULL FROM testcat.src"),
              Seq(Row("ab   ", false), Row(null, true)))
          }
        }
      }
    }
  }

  test("DSv2 overwrite and delete filters handle a nested VARCHAR with a quoted field name") {
    withSQLConf(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.LEGACY_NO_CHAR_PADDING_IN_OVERWRITE_CONDITION.key -> "false") {
      val t = "testcat.quoted_delete"
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, s STRUCT<`a.b`: VARCHAR(5)>) USING foo PARTITIONED BY (s)")
        sql(s"INSERT INTO $t SELECT 1, named_struct('a.b', 'ab')")
        sql(s"INSERT INTO $t VALUES (2, NULL)")
        sql(s"INSERT INTO $t REPLACE WHERE s IS NULL VALUES (3, NULL)")
        checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, Row("ab")), Row(3, null)))
        sql(s"DELETE FROM $t WHERE s IS NULL")
        checkAnswer(sql(s"SELECT * FROM $t"), Row(1, Row("ab")))
      }
    }
  }

  test("a V1 CTAS reads a CHAR column of a DSv2 table under both flags") {
    withDsv2Table("src", "c CHAR(5)") {
      sql("INSERT INTO testcat.src VALUES ('ab')")
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(flag) {
          withTable("ctas") {
            sql("CREATE TABLE ctas USING parquet AS SELECT c FROM testcat.src")
            checkAnswer(sql("SELECT c FROM ctas"), Row("ab   "))
          }
        }
      }
    }
  }

  test("INSERT OVERWRITE DIRECTORY reads a CHAR column of a DSv2 table under both flags") {
    withDsv2Table("src", "c CHAR(5)") {
      sql("INSERT INTO testcat.src VALUES ('ab')")
      Seq(scanOff, scanOn).foreach { flag =>
        withSQLConf(flag) {
          withTempDir { dir =>
            val path = new File(dir, "out").getAbsolutePath
            sql(s"INSERT OVERWRITE DIRECTORY '$path' USING parquet SELECT c FROM testcat.src")
            checkAnswer(spark.read.parquet(path), Row("ab   "))
          }
        }
      }
    }
  }

  test("writes that read a cached table hit its cache entry under the flag") {
    withSQLConf(scanOn) {
      withTempDir { dir =>
        // Cache a table, then remove its files so that only a cache hit can answer the writes.
        val path = new File(dir, "data").getAbsolutePath
        Seq("ab", "a").toDF("c").write.parquet(path)
        withDsv2Table("dst", "c STRING") {
          withTable("t", "ctas") {
            sql(s"CREATE TABLE t (c CHAR(5)) USING parquet LOCATION '$path'")
            sql("CACHE TABLE t")
            val expected = sql("SELECT c FROM t").collect().map(r => Row(r.getString(0)))
            new File(path).listFiles().filter(_.getName.endsWith(".parquet")).foreach(_.delete())
            sql("INSERT INTO testcat.dst SELECT c FROM t")
            checkAnswer(sql("SELECT c FROM testcat.dst"), expected.toSeq)
            sql("CREATE TABLE ctas USING parquet AS SELECT c FROM t")
            checkAnswer(sql("SELECT c FROM ctas"), expected.toSeq)
          }
        }
      }
    }
  }
}

// A format derived from Parquet can return batches with a different layout or row iterator.
class CustomBatchParquetFileFormat extends ParquetFileFormat

/**
 * Evaluates its child without code generation and counts the rows it reads that are copies, as
 * `UnsafeRow`s are, rather than the row views of a batch. Tests run in one JVM, so the count of
 * the companion object sees the rows of every task.
 */
case class CountCopiedRows(child: Expression) extends UnaryExpression with CodegenFallback {
  override def nullable: Boolean = child.nullable
  override def dataType: DataType = child.dataType
  override lazy val resolved = child.resolved
  override def eval(input: InternalRow): Any = {
    if (input.isInstanceOf[UnsafeRow]) CountCopiedRows.count.incrementAndGet()
    child.eval(input)
  }
  override protected def withNewChildInternal(newChild: Expression): CountCopiedRows =
    copy(child = newChild)
}

object CountCopiedRows {
  val count = new AtomicInteger
}
