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

package org.apache.spark.sql.connector

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Sample, SampleMethod}
import org.apache.spark.sql.connector.catalog.{
  CatalogPlugin,
  InMemoryTableWithJoinAndSampleCatalog,
  InMemoryTableWithLegacyJoinAndSampleCatalog,
  InMemoryTableWithLegacyTableSampleCatalog,
  InMemoryTableWithTableSampleAndInferredCatalog,
  InMemoryTableWithTableSampleAndInferredFilters,
  InMemoryTableWithTableSampleCatalog}
import org.apache.spark.sql.execution.FilterExec
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{col, count}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class DataSourceV2TableSampleSuite extends DatasourceV2SQLBase
  with DataSourcePushdownTestUtils {

  private val sampleCatalog = "testsample"

  private def withSampleTable(testFunc: String => Unit): Unit = {
    registerCatalog(sampleCatalog, classOf[InMemoryTableWithTableSampleCatalog])
    val tableName = s"$sampleCatalog.ns.sample_tbl"
    sql(s"CREATE TABLE $tableName (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $tableName VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')")
      testFunc(tableName)
    } finally {
      sql(s"DROP TABLE IF EXISTS $tableName")
    }
  }

  private def scanOf(df: DataFrame): DataSourceV2ScanRelation =
    df.queryExecution.optimizedPlan.collectFirst { case r: DataSourceV2ScanRelation => r }
      .getOrElse(fail(s"no scan in:\n${df.queryExecution.optimizedPlan}"))

  test("SPARK-55978: TABLESAMPLE SYSTEM pushdown removes Sample node") {
    withSampleTable { table =>
      val df = sql(s"SELECT * FROM $table TABLESAMPLE SYSTEM (50 PERCENT)")
      checkSamplePushed(df, pushed = true)
      checkPushedInfo(df, "SYSTEM SAMPLE (50.0) false SEED(")
    }
  }

  test("SPARK-55978: TABLESAMPLE BERNOULLI pushdown removes Sample node") {
    withSampleTable { table =>
      val df = sql(s"SELECT * FROM $table TABLESAMPLE BERNOULLI (50 PERCENT)")
      checkSamplePushed(df, pushed = true)
      checkPushedInfo(df, "BERNOULLI SAMPLE (50.0) false SEED(")
    }
  }

  test("SPARK-55978: TABLESAMPLE default (no qualifier) pushdown removes Sample node") {
    withSampleTable { table =>
      val df = sql(s"SELECT * FROM $table TABLESAMPLE (50 PERCENT)")
      checkSamplePushed(df, pushed = true)
    }
  }

  test("SPARK-55978: TABLESAMPLE SYSTEM 0 PERCENT returns no rows") {
    withSampleTable { table =>
      val df = sql(s"SELECT * FROM $table TABLESAMPLE SYSTEM (0 PERCENT)")
      checkSamplePushed(df, pushed = true)
      assert(df.collect().isEmpty)
    }
  }

  test("SPARK-55978: TABLESAMPLE SYSTEM 100 PERCENT returns all rows") {
    withSampleTable { table =>
      val df = sql(s"SELECT * FROM $table TABLESAMPLE SYSTEM (100 PERCENT)")
      checkSamplePushed(df, pushed = true)
      assert(df.collect().length == 5)
    }
  }

  test("SPARK-55978: TABLESAMPLE SYSTEM composes with projection") {
    withSampleTable { table =>
      val df = sql(s"SELECT id FROM $table TABLESAMPLE SYSTEM (100 PERCENT)")
      checkSamplePushed(df, pushed = true)
      assert(df.columns.sameElements(Array("id")))
      assert(df.collect().length == 5)
    }
  }

  test("SPARK-55978: TABLESAMPLE on non-pushdown catalog falls back to Sample node") {
    val table = "testcat.ns.no_sample_tbl"
    sql(s"CREATE TABLE $table (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $table VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      val df = sql(s"SELECT * FROM $table TABLESAMPLE (50 PERCENT)")
      // testcat uses InMemoryCatalog which does NOT implement SupportsPushDownTableSample,
      // so the Sample node should remain in the plan.
      checkSamplePushed(df, pushed = false)
    } finally {
      sql(s"DROP TABLE IF EXISTS $table")
    }
  }

  test("SPARK-55978: TABLESAMPLE SYSTEM on non-pushdown catalog errors") {
    val table = "testcat.ns.no_sample_tbl"
    sql(s"CREATE TABLE $table (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $table VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      // testcat uses InMemoryCatalog whose ScanBuilder does not implement
      // SupportsPushDownTableSample, so SYSTEM sampling cannot be pushed down.
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT * FROM $table TABLESAMPLE SYSTEM (50 PERCENT)").collect()
        },
        condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM")
    } finally {
      sql(s"DROP TABLE IF EXISTS $table")
    }
  }

  test("SPARK-55978: TABLESAMPLE SYSTEM on subquery errors") {
    withSampleTable { table =>
      // SYSTEM sampling requires a direct table scan; applying it to a derived
      // query (here an aggregate) means there is no ScanBuilderHolder to push into.
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT * FROM (SELECT id, count(*) AS cnt FROM $table GROUP BY id) " +
            s"TABLESAMPLE SYSTEM (50 PERCENT)").collect()
        },
        condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
    }
  }

  test("SPARK-55978: TABLESAMPLE SYSTEM with WHERE filter errors") {
    withSampleTable { table =>
      // A WHERE clause between the Sample and the scan produces a non-empty filter list
      // in PhysicalOperation, which falls through to the catch-all error branch.
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT * FROM (SELECT * FROM $table WHERE id > 1) " +
            s"TABLESAMPLE SYSTEM (50 PERCENT)").collect()
        },
        condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
    }
  }

  test("SPARK-55978: TABLESAMPLE SYSTEM on DSv1 table errors") {
    withTable("dsv1_tbl") {
      sql("CREATE TABLE dsv1_tbl (id bigint, data string) USING parquet")
      sql("INSERT INTO dsv1_tbl VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      // DSv1 tables have no ScanBuilderHolder, so SYSTEM sampling cannot be pushed down.
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT * FROM dsv1_tbl TABLESAMPLE SYSTEM (50 PERCENT)").collect()
        },
        condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
    }
  }

  test("SPARK-56504: join pushdown includes left side pushed sample") {
    val joinSampleCatalog = "testjoinsample"
    registerCatalog(joinSampleCatalog, classOf[InMemoryTableWithJoinAndSampleCatalog])
    val t1 = s"$joinSampleCatalog.ns.t1"
    val t2 = s"$joinSampleCatalog.ns.t2"
    sql(s"CREATE TABLE $t1 (id bigint, data string) USING _")
    sql(s"CREATE TABLE $t2 (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql(s"INSERT INTO $t2 VALUES (2, 'x'), (3, 'y'), (4, 'z')")
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        // Without sample: join should be pushed down
        val dfNoSample = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.id = $t2.id")
        checkJoinPushed(dfNoSample)
        val joined = scanOf(dfNoSample)
        assert(joined.repeatableRead && !joined.onlyRowWisePushdowns)

        // The connector preserves its previously pushed sample when pushing down the join.
        val dfWithSample = sql(
          s"SELECT * FROM $t1 TABLESAMPLE SYSTEM (50 PERCENT) " +
          s"JOIN $t2 ON $t1.id = $t2.id")
        checkJoinPushed(dfWithSample)
        checkSamplePushed(dfWithSample, pushed = true)
        checkPushedInfo(dfWithSample, "LEFT SAMPLE: SYSTEM SAMPLE (50.0)")
        // A pushed sample in a side lets the source pick other rows on a second read.
        assert(!scanOf(dfWithSample).isRepeatableRead)
      }
    } finally {
      sql(s"DROP TABLE IF EXISTS $t1")
      sql(s"DROP TABLE IF EXISTS $t2")
    }
  }

  test("SPARK-56504: join pushdown includes right and both side pushed samples") {
    val joinSampleCatalog = "testjoinsampleboth"
    registerCatalog(joinSampleCatalog, classOf[InMemoryTableWithJoinAndSampleCatalog])
    val t1 = s"$joinSampleCatalog.ns.t1"
    val t2 = s"$joinSampleCatalog.ns.t2"
    sql(s"CREATE TABLE $t1 (id bigint, data string) USING _")
    sql(s"CREATE TABLE $t2 (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql(s"INSERT INTO $t2 VALUES (2, 'x'), (3, 'y'), (4, 'z')")
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        val rightSample = sql(
          s"SELECT * FROM $t1 JOIN $t2 TABLESAMPLE BERNOULLI (50 PERCENT) " +
          s"ON $t1.id = $t2.id")
        checkJoinPushed(rightSample)
        checkSamplePushed(rightSample, pushed = true)
        checkPushedInfo(rightSample, "RIGHT SAMPLE: BERNOULLI SAMPLE (50.0)")
        assert(!scanOf(rightSample).isRepeatableRead)

        val bothSamples = sql(
          s"SELECT * FROM $t1 TABLESAMPLE SYSTEM (50 PERCENT) " +
          s"JOIN $t2 TABLESAMPLE BERNOULLI (50 PERCENT) ON $t1.id = $t2.id")
        checkJoinPushed(bothSamples)
        checkSamplePushed(bothSamples, pushed = true)
        checkPushedInfo(
          bothSamples,
          "LEFT SAMPLE: SYSTEM SAMPLE (50.0)",
          "RIGHT SAMPLE: BERNOULLI SAMPLE (50.0)")
        assert(!scanOf(bothSamples).isRepeatableRead)
      }
    } finally {
      sql(s"DROP TABLE IF EXISTS $t1")
      sql(s"DROP TABLE IF EXISTS $t2")
    }
  }

  test("SPARK-55978: 100% SYSTEM sample does not block join pushdown") {
    val joinSampleCatalog = "testjoinsample100"
    registerCatalog(joinSampleCatalog, classOf[InMemoryTableWithJoinAndSampleCatalog])
    val t1 = s"$joinSampleCatalog.ns.t1"
    val t2 = s"$joinSampleCatalog.ns.t2"
    sql(s"CREATE TABLE $t1 (id bigint, data string) USING _")
    sql(s"CREATE TABLE $t2 (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql(s"INSERT INTO $t2 VALUES (2, 'x'), (3, 'y'), (4, 'z')")
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        // At fraction = 1 the sample is a no-op on the result set, so this connector
        // can safely preserve it while pushing down the join.
        val dfWithSample = sql(
          s"SELECT * FROM $t1 TABLESAMPLE SYSTEM (100 PERCENT) " +
          s"JOIN $t2 ON $t1.id = $t2.id")
        checkJoinPushed(dfWithSample)
      }
    } finally {
      sql(s"DROP TABLE IF EXISTS $t1")
      sql(s"DROP TABLE IF EXISTS $t2")
    }
  }

  test("SPARK-56504: connector rejects join pushdown when it cannot preserve pushed samples") {
    val joinSampleCatalog = "testlegjoinandsample"
    registerCatalog(joinSampleCatalog, classOf[InMemoryTableWithLegacyJoinAndSampleCatalog])
    val t1 = s"$joinSampleCatalog.ns.t1"
    val t2 = s"$joinSampleCatalog.ns.t2"
    sql(s"CREATE TABLE $t1 (id bigint, data string) USING _")
    sql(s"CREATE TABLE $t2 (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql(s"INSERT INTO $t2 VALUES (2, 'x'), (3, 'y'), (4, 'z')")
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        val noSample = sql(s"SELECT * FROM $t1 JOIN $t2 ON $t1.id = $t2.id")
        checkJoinPushed(noSample)

        val noOpSample = sql(
          s"SELECT * FROM $t1 TABLESAMPLE SYSTEM (100 PERCENT) " +
          s"JOIN $t2 ON $t1.id = $t2.id")
        checkJoinPushed(noOpSample)

        val realSample = sql(
          s"SELECT * FROM $t1 TABLESAMPLE SYSTEM (50 PERCENT) " +
          s"JOIN $t2 ON $t1.id = $t2.id")
        checkJoinNotPushed(realSample)
        checkSamplePushed(realSample, pushed = true)
      }
    } finally {
      sql(s"DROP TABLE IF EXISTS $t1")
      sql(s"DROP TABLE IF EXISTS $t2")
    }
  }

  test("SPARK-55978: with-replacement sample blocks join pushdown even at fraction 1") {
    val joinSampleCatalog = "testjoinsamplerepl"
    registerCatalog(joinSampleCatalog, classOf[InMemoryTableWithJoinAndSampleCatalog])
    val t1 = s"$joinSampleCatalog.ns.t1"
    val t2 = s"$joinSampleCatalog.ns.t2"
    sql(s"CREATE TABLE $t1 (id bigint, data string) USING _")
    sql(s"CREATE TABLE $t2 (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql(s"INSERT INTO $t2 VALUES (2, 'x'), (3, 'y'), (4, 'z')")
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        // SQL TABLESAMPLE always sets withReplacement=false, so use the
        // DataFrame API. Poisson sampling at fraction 1 still emits each
        // input row 0, 1, 2, ... times, so the sample is not a no-op and
        // join pushdown must remain blocked.
        val df = spark.table(t1).sample(withReplacement = true, fraction = 1.0)
          .join(spark.table(t2), "id")
        checkJoinNotPushed(df)
        checkSamplePushed(df, pushed = true)
      }
    } finally {
      sql(s"DROP TABLE IF EXISTS $t1")
      sql(s"DROP TABLE IF EXISTS $t2")
    }
  }

  test("SPARK-61870: a pushed join over a pushed join with a sample does not read the same rows " +
    "again") {
    val joinSampleCatalog = "testjoinsamplerepeatable"
    registerCatalog(joinSampleCatalog, classOf[InMemoryTableWithJoinAndSampleCatalog])
    val t1 = s"$joinSampleCatalog.ns.t1"
    val t2 = s"$joinSampleCatalog.ns.t2"
    sql(s"CREATE TABLE $t1 (id bigint, data string) USING _")
    sql(s"CREATE TABLE $t2 (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql(s"INSERT INTO $t2 VALUES (2, 'x'), (3, 'y'), (4, 'z')")
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        val sampled = spark.table(t1).sample(0.5, 1L).join(spark.table(t2).select("id"), "id")
        // A pushed join above it keeps the sample only with the inner join's pushed operators.
        // The sampled side keeps all its columns, so the sample sits on its scan.
        val nested = sampled.join(spark.table(t2).select("id"), "id")
        checkJoinPushed(nested)
        assert(!scanOf(nested).isRepeatableRead)
      }
    } finally {
      sql(s"DROP TABLE IF EXISTS $t1")
      sql(s"DROP TABLE IF EXISTS $t2")
    }
  }

  test("SPARK-55978: legacy connector with only 4-arg pushTableSample - BERNOULLI pushes down") {
    val legacyCatalog = "testlegacysample"
    registerCatalog(legacyCatalog, classOf[InMemoryTableWithLegacyTableSampleCatalog])
    val tableName = s"$legacyCatalog.ns.legacy_tbl"
    sql(s"CREATE TABLE $tableName (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $tableName VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      // BERNOULLI should push down via the default 5-arg method delegating to 4-arg
      val dfBernoulli = sql(s"SELECT * FROM $tableName TABLESAMPLE (50 PERCENT)")
      checkSamplePushed(dfBernoulli, pushed = true)

      // SYSTEM should fail because the default 5-arg method returns false for SYSTEM,
      // and SYSTEM requires successful pushdown.
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT * FROM $tableName TABLESAMPLE SYSTEM (50 PERCENT)").collect()
        },
        condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM")
    } finally {
      sql(s"DROP TABLE IF EXISTS $tableName")
    }
  }

  test("inferred filters do not block TABLESAMPLE pushdown") {
    registerCatalog("testsampleinferred", classOf[InMemoryTableWithTableSampleAndInferredCatalog])
    val table = "testsampleinferred.ns.sample_tbl"
    val inferred = "id > 0L"
    val prop = InMemoryTableWithTableSampleAndInferredFilters.INFERRED_FILTER_PROP
    sql(s"CREATE TABLE $table (id bigint, data string) USING _ " +
      s"TBLPROPERTIES ('$prop' = '$inferred')")
    try {
      sql(s"INSERT INTO $table VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')")
      val df = sql(s"SELECT * FROM $table TABLESAMPLE SYSTEM (100 PERCENT) WHERE id >= 3")
      checkSamplePushed(df, pushed = true)
      checkAnswer(df, Seq(Row(3L, "c"), Row(4L, "d"), Row(5L, "e")))
      assertInferredOnLogicalPlan(df, inferred)
      assertInferredNotInFilterExec(df, inferred)
    } finally {
      sql(s"DROP TABLE IF EXISTS $table")
    }
  }

  // ---------------------------------------------------------------------------------------
  // DataFrame API: Dataset.sample(fraction, sampleMethod) (SPARK-56503). The tests above
  // that use SQL TABLESAMPLE each have a DataFrame counterpart here.
  // ---------------------------------------------------------------------------------------

  private def withJoinSampleTables[T <: CatalogPlugin](catalogClass: Class[T])(
      testFunc: (String, String) => Unit): Unit = {
    val catalog = s"testdfjoin${catalogClass.getSimpleName.toLowerCase(java.util.Locale.ROOT)}"
    registerCatalog(catalog, catalogClass)
    val t1 = s"$catalog.ns.t1"
    val t2 = s"$catalog.ns.t2"
    sql(s"CREATE TABLE $t1 (id bigint, data string) USING _")
    sql(s"CREATE TABLE $t2 (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql(s"INSERT INTO $t2 VALUES (2, 'x'), (3, 'y'), (4, 'z')")
      testFunc(t1, t2)
    } finally {
      sql(s"DROP TABLE IF EXISTS $t1")
      sql(s"DROP TABLE IF EXISTS $t2")
    }
  }

  /** A table with 4 partitions (input splits) of 3 rows each, to observe block sampling. */
  private def withPartitionedSampleTable(testFunc: String => Unit): Unit = {
    registerCatalog(sampleCatalog, classOf[InMemoryTableWithTableSampleCatalog])
    val tableName = s"$sampleCatalog.ns.partitioned_sample_tbl"
    sql(s"CREATE TABLE $tableName (id bigint, part int) USING _ PARTITIONED BY (part)")
    try {
      spark.range(12).selectExpr("id", "CAST(id % 4 AS INT) AS part").writeTo(tableName).append()
      testFunc(tableName)
    } finally {
      sql(s"DROP TABLE IF EXISTS $tableName")
    }
  }

  private def sampleOf(df: DataFrame): Sample =
    df.queryExecution.analyzed.collectFirst { case s: Sample => s }
      .getOrElse(fail(s"no Sample in:\n${df.queryExecution.analyzed}"))

  /**
   * Asserts that `rows` (id, part) of the table of [[withPartitionedSampleTable]] are whole
   * partitions, each one complete or absent, without duplicates. Returns the partitions.
   */
  private def assertWholePartitions(rows: Seq[Row]): Set[Int] = {
    val ids = rows.map(_.getLong(0))
    assert(ids.distinct.length === ids.length, s"duplicate rows: $ids")
    val parts = rows.map(_.getInt(1)).toSet
    assert(ids.toSet === (0L until 12L).filter(id => parts.contains((id % 4).toInt)).toSet,
      s"partitions $parts were sampled partially: $ids")
    parts
  }

  test("SPARK-56503: DataFrame SYSTEM sample pushdown removes Sample node") {
    withSampleTable { table =>
      val df = spark.table(table).sample(0.5, "system")
      checkSamplePushed(df, pushed = true)
      checkPushedInfo(df, "SYSTEM SAMPLE (50.0) false SEED(")
    }
  }

  test("SPARK-56503: DataFrame BERNOULLI sample pushdown removes Sample node") {
    withSampleTable { table =>
      val df = spark.table(table).sample(0.5, "bernoulli")
      checkSamplePushed(df, pushed = true)
      checkPushedInfo(df, "BERNOULLI SAMPLE (50.0) false SEED(")
    }
  }

  test("SPARK-56503: DataFrame sample method names are case-insensitive") {
    withSampleTable { table =>
      Seq("system", "SYSTEM", "System", "sYsTeM").foreach { method =>
        val df = spark.table(table).sample(0.5, method)
        assert(sampleOf(df).sampleMethod === SampleMethod.System, method)
        checkPushedInfo(df, "SYSTEM SAMPLE (50.0)")
      }
      Seq("bernoulli", "BERNOULLI", "Bernoulli").foreach { method =>
        val df = spark.table(table).sample(0.5, method)
        assert(sampleOf(df).sampleMethod === SampleMethod.Bernoulli, method)
        checkPushedInfo(df, "BERNOULLI SAMPLE (50.0)")
      }
    }
  }

  test("SPARK-56503: DataFrame sample rejects unsupported sample methods when it is called") {
    // The name is checked eagerly, like the join type of Dataset.join, so even a DataFrame that
    // SYSTEM sampling cannot apply to reports the unsupported name.
    Seq("row", "block", "percent", "poisson", "", " system").foreach { method =>
      checkError(
        exception = intercept[AnalysisException](spark.range(10).sample(0.5, method)),
        condition = "UNSUPPORTED_SAMPLE_METHOD",
        sqlState = Some("0A000"),
        parameters = Map("method" -> method, "supported" -> "'bernoulli', 'system'"))
    }
    checkError(
      exception = intercept[AnalysisException](spark.range(10).sample(0.5, null)),
      condition = "UNSUPPORTED_SAMPLE_METHOD",
      parameters = Map("method" -> "null", "supported" -> "'bernoulli', 'system'"))
  }

  test("SPARK-56503: DataFrame sample rejects fractions out of range like sample(fraction)") {
    // Without replacement, the fraction must be in [0, 1] for both sample methods, and the
    // error is the same as the one of sample(fraction).
    Seq(-0.1, 1.1).foreach { fraction =>
      Seq("system", "bernoulli").foreach { method =>
        val e = intercept[IllegalArgumentException](spark.range(10).sample(fraction, method))
        assert(e.getMessage.contains("must be on interval [0, 1] without replacement"))
      }
      val e = intercept[IllegalArgumentException](spark.range(10).sample(fraction))
      assert(e.getMessage.contains("must be on interval [0, 1] without replacement"))
    }
  }

  test("SPARK-56503: DataFrame sample builds the same Sample as SQL TABLESAMPLE") {
    withSampleTable { table =>
      Seq(
        ("SYSTEM", "system", 0.5),
        ("SYSTEM", "System", 0.0),
        ("SYSTEM", "system", 1.0),
        ("BERNOULLI", "bernoulli", 0.25)).foreach { case (keyword, method, fraction) =>
        val sqlSample = sampleOf(
          sql(s"SELECT * FROM $table TABLESAMPLE $keyword (${fraction * 100} PERCENT)"))
        val dfSample = sampleOf(spark.table(table).sample(fraction, method))
        // Both leave the seed unset, so that one is generated when the query runs.
        assert(dfSample.seed.isEmpty)
        assert(dfSample.copy(child = sqlSample.child) === sqlSample)
      }
    }
  }

  test("SPARK-56503: BERNOULLI sample method keeps the plan of sample(fraction)") {
    withSampleTable { table =>
      // The existing sample API is unchanged, and the explicit BERNOULLI sample method is the
      // same as not passing one.
      val default = spark.table(table).sample(0.3)
      assert(sampleOf(default) ===
        Sample(0.0, 0.3, withReplacement = false, None, sampleOf(default).child))
      assert(sampleOf(default).sampleMethod === SampleMethod.Bernoulli)
      comparePlans(
        spark.table(table).sample(0.3, "bernoulli").queryExecution.analyzed,
        default.queryExecution.analyzed)

      val seeded = sampleOf(spark.table(table).sample(0.3, 42L))
      assert(seeded.seed === Some(42L) && seeded.sampleMethod === SampleMethod.Bernoulli)
    }
  }

  test("SPARK-56503: DataFrame BERNOULLI sample runs on any DataFrame") {
    // Unlike SYSTEM, BERNOULLI falls back to Spark's row-level sampling.
    val df = spark.range(1000).toDF().sample(0.5, "bernoulli")
    assert(sampleOf(df).sampleMethod === SampleMethod.Bernoulli)
    val n = df.count()
    assert(n > 0 && n < 1000)
    checkAnswer(spark.range(10).toDF().sample(1.0, "BERNOULLI"), spark.range(10).toDF())
    assert(spark.range(10).sample(0.0, "bernoulli").isEmpty)
  }

  test("SPARK-56503: DataFrame SYSTEM sample of 0 returns no rows") {
    withSampleTable { table =>
      val df = spark.table(table).sample(0.0, "system")
      checkSamplePushed(df, pushed = true)
      assert(df.collect().isEmpty)
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample of 1 returns all rows") {
    withSampleTable { table =>
      val df = spark.table(table).sample(1.0, "system")
      checkSamplePushed(df, pushed = true)
      checkAnswer(df, spark.table(table))
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample keeps or skips whole partitions") {
    withPartitionedSampleTable { table =>
      Seq(0.0, 0.25, 0.5, 0.75, 1.0).foreach { fraction =>
        val df = spark.table(table).sample(fraction, "system")
        checkSamplePushed(df, pushed = true)
        val rows = df.collect().toSeq
        assertWholePartitions(rows)
        // Like SQL, the seed is generated when the plan is optimized, so actions that run the
        // same plan read the same blocks.
        assert(df.collect().toSeq.sortBy(_.getLong(0)) === rows.sortBy(_.getLong(0)))
      }
      assert(spark.table(table).sample(0.0, "system").isEmpty)
      assert(spark.table(table).sample(1.0, "system").count() === 12)
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample with a given seed selects the same blocks") {
    withPartitionedSampleTable { table =>
      // The seed a client generates for a sample, here passed through the overload of PySpark.
      val selections = (0L until 20L).map { seed =>
        val df = spark.table(table).sample(0.5, seed, "system")
        assert(sampleOf(df).seed === Some(seed))
        checkPushedInfo(df, s"SYSTEM SAMPLE (50.0) false SEED($seed)")
        val parts = assertWholePartitions(df.collect().toSeq)
        // Another plan with the same seed reads the same blocks.
        val again = spark.table(table).sample(0.5, seed, "system").collect().toSeq
        assert(assertWholePartitions(again) === parts)
        parts
      }
      // The blocks are selected independently: some samples have some but not all of them.
      assert(selections.exists(parts => parts.nonEmpty && parts.size < 4), selections)
      assert(selections.distinct.size > 1, selections)
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample composes with projection") {
    withSampleTable { table =>
      // A projection below the sample.
      val below = spark.table(table).select("id").sample(1.0, "system")
      checkSamplePushed(below, pushed = true)
      checkColumnPruned(below, "id")
      checkAnswer(below, (1L to 5L).map(Row(_)))

      // A projection above the sample, as SQL `SELECT id FROM t TABLESAMPLE ...` builds.
      val above = spark.table(table).sample(1.0, "system").select("id")
      checkSamplePushed(above, pushed = true)
      checkColumnPruned(above, "id")
      checkAnswer(above, (1L to 5L).map(Row(_)))

      // Computed columns, aliases and hints below the sample do not prevent the pushdown.
      val computed = spark.table(table).as("t").hint("broadcast")
        .withColumn("id2", col("id") * 2).sample(1.0, "system")
      checkSamplePushed(computed, pushed = true)
      checkAnswer(computed.select("id2"), (1L to 5L).map(i => Row(i * 2)))
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample preserves the type of a typed Dataset") {
    withSampleTable { table =>
      import testImplicits._
      val ds: org.apache.spark.sql.Dataset[(Long, String)] =
        spark.table(table).as[(Long, String)].sample(1.0, "system")
      checkSamplePushed(ds.toDF(), pushed = true)
      assert(ds.collect().sortBy(_._1).toSeq ===
        Seq((1L, "a"), (2L, "b"), (3L, "c"), (4L, "d"), (5L, "e")))
    }
  }

  test("SPARK-56503: DataFrame sample on non-pushdown catalog") {
    val table = "testcat.ns.no_sample_tbl"
    sql(s"CREATE TABLE $table (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $table VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      // BERNOULLI falls back to the Sample node.
      checkSamplePushed(spark.table(table).sample(0.5, "bernoulli"), pushed = false)
      // SYSTEM cannot fall back, as block sampling depends on the data source.
      checkError(
        exception = intercept[AnalysisException] {
          spark.table(table).sample(0.5, "system").collect()
        },
        condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM")
    } finally {
      sql(s"DROP TABLE IF EXISTS $table")
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample of an aggregate errors") {
    withSampleTable { table =>
      checkError(
        exception = intercept[AnalysisException] {
          spark.table(table).groupBy("id").agg(count("*").as("cnt"))
            .sample(0.5, "system").collect()
        },
        condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample of a filtered DataFrame errors") {
    withSampleTable { table =>
      // A filter between the sample and the scan: sampling blocks after the filter cannot
      // skip reading them.
      Seq(
        spark.table(table).where("id > 1"),
        spark.table(table).filter(col("id") > 1).select("id")).foreach { df =>
        checkError(
          exception = intercept[AnalysisException](df.sample(0.5, "system").collect()),
          condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
      }
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample of a non-DSv2 DataFrame errors") {
    withTable("dsv1_tbl") {
      sql("CREATE TABLE dsv1_tbl (id bigint, data string) USING parquet")
      sql("INSERT INTO dsv1_tbl VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      import testImplicits._
      Seq(
        spark.table("dsv1_tbl"),
        spark.range(10).toDF(),
        Seq((1, "a"), (2, "b")).toDF("id", "data")).foreach { df =>
        checkError(
          exception = intercept[AnalysisException](df.sample(0.5, "system").collect()),
          condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
      }
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample of a file source errors") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.range(10).write.parquet(path)
      // The V1 file source has no scan builder to push the sample into.
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
        checkError(
          exception = intercept[AnalysisException] {
            spark.read.parquet(path).sample(0.5, "system").collect()
          },
          condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
      }
      // The V2 file source does not support block sampling.
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
        checkError(
          exception = intercept[AnalysisException] {
            spark.read.parquet(path).sample(0.5, "system").collect()
          },
          condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM")
        // BERNOULLI falls back to the Sample node.
        assert(spark.read.parquet(path).sample(1.0, "bernoulli").count() === 10)
      }
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample on a streaming DataFrame errors") {
    // Like other samples, SYSTEM samples are not supported on streaming DataFrames.
    import testImplicits._
    val input = MemoryStream[Int]
    Seq("system", "bernoulli").foreach { method =>
      val e = intercept[AnalysisException] {
        input.toDF().sample(0.5, method).writeStream.format("noop").start()
      }
      assert(e.getMessage.contains("Sampling is not supported on streaming"), e.getMessage)
    }
  }

  test("SPARK-56503: DataFrame sample with legacy connector with only 4-arg pushTableSample") {
    val legacyCatalog = "testdflegacysample"
    registerCatalog(legacyCatalog, classOf[InMemoryTableWithLegacyTableSampleCatalog])
    val tableName = s"$legacyCatalog.ns.legacy_tbl"
    sql(s"CREATE TABLE $tableName (id bigint, data string) USING _")
    try {
      sql(s"INSERT INTO $tableName VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      checkSamplePushed(spark.table(tableName).sample(0.5, "bernoulli"), pushed = true)
      checkError(
        exception = intercept[AnalysisException] {
          spark.table(tableName).sample(0.5, "system").collect()
        },
        condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM")
    } finally {
      sql(s"DROP TABLE IF EXISTS $tableName")
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample composes with filter, sort and limit above it") {
    withSampleTable { table =>
      val filtered = spark.table(table).sample(1.0, "system").where("id >= 3")
      checkSamplePushed(filtered, pushed = true)
      checkAnswer(filtered, Seq(Row(3L, "c"), Row(4L, "d"), Row(5L, "e")))

      val limited = spark.table(table).sample(1.0, "system").limit(2)
      checkSamplePushed(limited, pushed = true)
      assert(limited.collect().length === 2)

      val topN = spark.table(table).sample(1.0, "system").orderBy(col("id").desc).limit(2)
      checkSamplePushed(topN, pushed = true)
      checkAnswer(topN, Seq(Row(5L, "e"), Row(4L, "d")))

      val offset = spark.table(table).sample(1.0, "system").orderBy("id").offset(3)
      checkSamplePushed(offset, pushed = true)
      checkAnswer(offset, Seq(Row(4L, "d"), Row(5L, "e")))
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample composes with aggregate, distinct and union") {
    withSampleTable { table =>
      val agg = spark.table(table).sample(1.0, "system")
        .groupBy((col("id") % 2).as("odd")).agg(count("*").as("cnt"))
      checkSamplePushed(agg, pushed = true)
      checkAnswer(agg, Seq(Row(0L, 2L), Row(1L, 3L)))

      val distinct = spark.table(table).sample(1.0, "system").select("data").distinct()
      checkSamplePushed(distinct, pushed = true)
      assert(distinct.count() === 5)

      val union = spark.table(table).sample(1.0, "system")
        .union(spark.table(table).sample(0.0, "system"))
        .union(spark.table(table).sample(1.0, "bernoulli"))
      checkSamplePushed(union, pushed = true)
      assert(union.count() === 10)
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample with inferred filters") {
    registerCatalog("testdfsampleinferred",
      classOf[InMemoryTableWithTableSampleAndInferredCatalog])
    val table = "testdfsampleinferred.ns.sample_tbl"
    val inferred = "id > 0L"
    val prop = InMemoryTableWithTableSampleAndInferredFilters.INFERRED_FILTER_PROP
    sql(s"CREATE TABLE $table (id bigint, data string) USING _ " +
      s"TBLPROPERTIES ('$prop' = '$inferred')")
    try {
      sql(s"INSERT INTO $table VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')")
      val df = spark.table(table).sample(1.0, "system").where("id >= 3")
      checkSamplePushed(df, pushed = true)
      checkAnswer(df, Seq(Row(3L, "c"), Row(4L, "d"), Row(5L, "e")))
      assertInferredOnLogicalPlan(df, inferred)
      assertInferredNotInFilterExec(df, inferred)
    } finally {
      sql(s"DROP TABLE IF EXISTS $table")
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample of a sample") {
    withSampleTable { table =>
      // BERNOULLI above a pushed SYSTEM sample falls back to the Sample node.
      val bernoulliOfSystem = spark.table(table).sample(1.0, "system").sample(1.0, "bernoulli")
      val samples = bernoulliOfSystem.queryExecution.optimizedPlan.collect { case s: Sample => s }
      assert(samples.map(_.sampleMethod) === Seq(SampleMethod.Bernoulli))
      checkPushedInfo(bernoulliOfSystem, "SYSTEM SAMPLE (100.0)")
      assert(bernoulliOfSystem.count() === 5)

      // SYSTEM above another sample has no scan to push into.
      Seq("system", "bernoulli").foreach { inner =>
        checkError(
          exception = intercept[AnalysisException] {
            spark.table(table).sample(0.5, inner).sample(0.5, "system").collect()
          },
          condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
      }
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample of a temporary view") {
    withSampleTable { table =>
      withTempView("sample_view") {
        spark.table(table).createOrReplaceTempView("sample_view")
        val df = spark.table("sample_view").sample(1.0, "system")
        checkSamplePushed(df, pushed = true)
        checkPushedInfo(df, "SYSTEM SAMPLE (100.0)")
        assert(df.count() === 5)
        // The same as SQL TABLESAMPLE SYSTEM on the view.
        checkSamplePushed(
          sql("SELECT * FROM sample_view TABLESAMPLE SYSTEM (100 PERCENT)"), pushed = true)
      }
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample and caching") {
    withSampleTable { table =>
      // Caching a sampled DataFrame reads the sampled blocks once.
      val sampled = spark.table(table).sample(1.0, "system")
      sampled.cache()
      try {
        assert(sampled.count() === 5)
        assert(spark.table(table).sample(1.0, "system").queryExecution.withCachedData
          .collectFirst { case r: org.apache.spark.sql.execution.columnar.InMemoryRelation => r }
          .isDefined)
      } finally {
        sampled.unpersist()
      }

      // A cached table is read from the cache, so there is no scan to push the sample into,
      // like SQL TABLESAMPLE SYSTEM on a cached table.
      spark.table(table).cache()
      try {
        checkError(
          exception = intercept[AnalysisException] {
            spark.table(table).sample(0.5, "system").collect()
          },
          condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"SELECT * FROM $table TABLESAMPLE SYSTEM (50 PERCENT)").collect()
          },
          condition = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")
      } finally {
        spark.table(table).unpersist()
      }
    }
  }

  test("SPARK-56503: DataFrame SYSTEM sample in joins without join pushdown") {
    withJoinSampleTables(classOf[InMemoryTableWithTableSampleCatalog]) { (t1, t2) =>
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "false") {
        val left = spark.table(t1).sample(1.0, "system")
        val right = spark.table(t2).sample(1.0, "system")
        val joined = left.join(right, left("id") === right("id"))
        checkSamplePushed(joined, pushed = true)
        checkAnswer(joined.select(left("id")), Seq(Row(2L), Row(3L)))

        // A sampled side joined with a DataFrame of another source.
        import testImplicits._
        val other = Seq(1L, 3L, 5L).toDF("id")
        checkAnswer(left.join(other, "id").select("id"), Seq(Row(1L), Row(3L)))

        // A self-join of one sampled DataFrame.
        val self = left.as("a").join(left.as("b"), col("a.id") === col("b.id"))
        checkSamplePushed(self, pushed = true)
        assert(self.count() === 3)

        // An empty sample on one side.
        assert(spark.table(t1).sample(0.0, "system").join(right, "id").isEmpty)
      }
    }
  }

  test("SPARK-56503: DataFrame join pushdown includes left side pushed SYSTEM sample") {
    withJoinSampleTables(classOf[InMemoryTableWithJoinAndSampleCatalog]) { (t1, t2) =>
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        val left = spark.table(t1).sample(0.5, "system")
        val right = spark.table(t2)
        val df = left.join(right, left("id") === right("id"))
        checkJoinPushed(df)
        checkSamplePushed(df, pushed = true)
        checkPushedInfo(df, "LEFT SAMPLE: SYSTEM SAMPLE (50.0)")
        assert(!scanOf(df).isRepeatableRead)
      }
    }
  }

  test("SPARK-56503: DataFrame join pushdown includes right and both side pushed samples") {
    withJoinSampleTables(classOf[InMemoryTableWithJoinAndSampleCatalog]) { (t1, t2) =>
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        val t1Df = spark.table(t1)
        val t2Sampled = spark.table(t2).sample(0.5, "bernoulli")
        val rightSample = t1Df.join(t2Sampled, t1Df("id") === t2Sampled("id"))
        checkJoinPushed(rightSample)
        checkSamplePushed(rightSample, pushed = true)
        checkPushedInfo(rightSample, "RIGHT SAMPLE: BERNOULLI SAMPLE (50.0)")
        assert(!scanOf(rightSample).isRepeatableRead)

        val t1Sampled = spark.table(t1).sample(0.5, "system")
        val bothSamples = t1Sampled.join(t2Sampled, t1Sampled("id") === t2Sampled("id"))
        checkJoinPushed(bothSamples)
        checkSamplePushed(bothSamples, pushed = true)
        checkPushedInfo(
          bothSamples,
          "LEFT SAMPLE: SYSTEM SAMPLE (50.0)",
          "RIGHT SAMPLE: BERNOULLI SAMPLE (50.0)")
        assert(!scanOf(bothSamples).isRepeatableRead)
      }
    }
  }

  test("SPARK-56503: DataFrame 100% SYSTEM sample does not block join pushdown") {
    withJoinSampleTables(classOf[InMemoryTableWithJoinAndSampleCatalog]) { (t1, t2) =>
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        // At fraction = 1 the sample is a no-op on the result set, so this connector can
        // safely preserve it while pushing down the join. The fixture cannot run a pushed
        // join, so check the plan only, like the SQL tests.
        val left = spark.table(t1).sample(1.0, "system")
        val right = spark.table(t2)
        val df = left.join(right, left("id") === right("id"))
        checkJoinPushed(df)
        checkPushedInfo(df, "LEFT SAMPLE: SYSTEM SAMPLE (100.0)")
      }
    }
  }

  test("SPARK-56503: DataFrame join pushdown is rejected when the connector cannot preserve " +
    "the pushed SYSTEM sample") {
    withJoinSampleTables(classOf[InMemoryTableWithLegacyJoinAndSampleCatalog]) { (t1, t2) =>
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        val right = spark.table(t2)
        val noOp = spark.table(t1).sample(1.0, "system")
        checkJoinPushed(noOp.join(right, noOp("id") === right("id")))

        val real = spark.table(t1).sample(0.5, "system")
        val df = real.join(right, real("id") === right("id"))
        checkJoinNotPushed(df)
        checkSamplePushed(df, pushed = true)
      }
    }
  }

  private def assertInferredOnLogicalPlan(df: DataFrame, inferred: String): Unit = {
    val plan = df.queryExecution.optimizedPlan
    val scan = plan.collectFirst { case s: DataSourceV2ScanRelation => s }.getOrElse {
      fail(s"expected DataSourceV2ScanRelation in:\n${plan.treeString}")
    }
    assert(scan.inferredFilters.exists(containsFilter(_, inferred)),
      s"inferred filter $inferred missing on scan ${scan.inferredFilters}; " +
        s"plan:\n${plan.treeString}")
    val filters = plan.collect { case filter: Filter => filter.condition }
    assert(!filters.exists(containsFilter(_, inferred)),
      s"inferred filter $inferred should remain scan metadata:\n${plan.treeString}")
  }

  private def assertInferredNotInFilterExec(df: DataFrame, inferred: String): Unit = {
    val execFilters = df.queryExecution.executedPlan.collect {
      case filter: FilterExec => filter.condition
    }
    assert(!execFilters.exists(containsFilter(_, inferred)),
      s"inferred filter $inferred should not reach FilterExec:\n" +
        df.queryExecution.executedPlan)
  }

  private def containsFilter(condition: Expression, filter: String): Boolean = {
    val expected = CatalystSqlParser.parseExpression(filter).sql
    condition.exists(_.sql == expected)
  }
}
