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

import org.apache.spark.{SparkConf, SparkRuntimeException}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.{Attribute, EqualTo, Literal, Or}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.CharVarcharReadMode
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.execution.{FileSourceScanExec, FilterExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Checks the file source scan that normalizes the CHAR and VARCHAR values it returns, which
 * replaces the projection that ApplyCharTypePadding inserts above the scan.
 */
class CharVarcharScanNormalizationSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  // The read-side defaults and a DSv2 catalog are pinned, as the assertions depend on them.
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.READ_SIDE_CHAR_PADDING.key, "true")
    .set(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key, "false")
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
      cacheFlag <- Seq(scanOn, scanOff)
      commandFlag <- Seq(scanOff, scanOn)
    } {
      val desc = s"cached with ${cacheFlag._2}, command with ${commandFlag._2}"
      spark.catalog.clearCache()
      withTempDir { dir =>
        val path = new File(dir, "data").getAbsolutePath
        Seq("ab").toDF("c").write.parquet(path)
        withTable("rt") {
          sql(s"CREATE TABLE rt (c CHAR(5)) USING parquet LOCATION '$path'")
          withSQLConf(cacheFlag) {
            sql("CACHE TABLE rt")
            checkAnswer(sql("SELECT c FROM rt"), Row("ab   "))
          }
          // A file that only a REFRESH TABLE makes visible to the cache entry. It is moved in
          // rather than appended, as an append by Spark re-caches the entries of its path.
          val extra = new File(dir, "extra").getAbsolutePath
          Seq("cd").toDF("c").coalesce(1).write.parquet(extra)
          val file = new File(extra).listFiles().filter(_.getName.endsWith(".parquet")).head
          Files.move(file.toPath, new File(path, "extra-" + file.getName).toPath)
          withSQLConf(commandFlag) {
            sql("REFRESH TABLE rt")
          }
          withSQLConf(cacheFlag) {
            val df = sql("SELECT c FROM rt")
            assert(df.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation]),
              desc)
            checkAnswer(df, Seq(Row("ab   "), Row("cd   ")))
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

  // A DSv2 table keeps the padding projection, and the file tables of a write read like those of
  // a query, so that a write that reads a cached table hits its cache entry.
  private def withDsv2Table(name: String, schema: String)(f: => Unit): Unit = {
    sql(s"CREATE TABLE testcat.$name ($schema) USING foo")
    try f finally sql(s"DROP TABLE testcat.$name")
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
