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

import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.execution.FileSourceScanExec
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
