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

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Checks the file source scan that normalizes the CHAR and VARCHAR values it returns, which
 * replaces the projection that ApplyCharTypePadding inserts above the scan.
 */
class CharVarcharScanNormalizationSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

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

  test("a normalizing scan is not offered storage filters") {
    // Storage filters are the runtime bloom filters of a join, so the scan of the application
    // side of a join gets one on its join key, as in ParquetStorageFilterSuite.
    withTable("big", "small") {
      sql("CREATE TABLE big (k INT, c CHAR(5)) USING parquet")
      sql("INSERT INTO big SELECT id, CAST(id AS STRING) FROM range(600)")
      sql("CREATE TABLE small (k INT, v INT) USING parquet")
      sql("INSERT INTO small SELECT id, id FROM range(30)")
      val query = "SELECT big.k, big.c FROM big JOIN small ON big.k = small.k WHERE small.v = 5"
      withSQLConf(
          SQLConf.PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key -> "true",
          SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "1000",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "200",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        def bigScan(df: DataFrame): FileSourceScanExec = df.queryExecution.sparkPlan
          .collect { case s: FileSourceScanExec if s.tableIdentifier.exists(_.table == "big") => s }
          .head
        // Control: without the normalization the application-side scan gets the bloom.
        withSQLConf(scanOff) {
          assert(bigScan(sql(query)).storageFilters.nonEmpty)
        }
        withSQLConf(scanOn) {
          assert(bigScan(sql(query)).storageFilters.isEmpty)
        }
      }
    }
  }

  test("a normalized sort column is not reported as the output ordering of a bucketed scan") {
    withSQLConf(SQLConf.LEGACY_BUCKETED_TABLE_SCAN_OUTPUT_ORDERING.key -> "true") {
      withTable("o") {
        sql("CREATE TABLE o (k INT, c CHAR(5)) USING parquet CLUSTERED BY (k) SORTED BY (c) " +
          "INTO 1 BUCKETS")
        // One write task, so one file per bucket: the bucketed scan reports an output ordering.
        sql("INSERT INTO o SELECT /*+ REPARTITION(1) */ * " +
          "FROM VALUES (1, 'ab'), (2, 'a') AS v(k, c)")
        val query = "SELECT k, c FROM o"
        // Control: the same scan without the normalization reports the sort order.
        withSQLConf(scanOff) {
          assert(scanOf(sql(query)).outputOrdering.nonEmpty)
        }
        withSQLConf(scanOn) {
          assert(scanOf(sql(query)).outputOrdering.isEmpty)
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

  test("standard semantics: the scan checks every value it reads, even if a filter discards it") {
    // With the projection, the optimizer pushes a filter on another column below the check, so
    // only the rows that it keeps are checked. The scan checks every row that it reads.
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
            val e = intercept[SparkRuntimeException](sql(query).collect())
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
          }
        }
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
}
