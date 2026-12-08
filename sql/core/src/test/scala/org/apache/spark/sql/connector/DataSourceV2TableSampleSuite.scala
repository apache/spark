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
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.connector.catalog.{
  InMemoryTableWithJoinAndSampleCatalog,
  InMemoryTableWithLegacyJoinAndSampleCatalog,
  InMemoryTableWithLegacyTableSampleCatalog,
  InMemoryTableWithTableSampleAndInferredCatalog,
  InMemoryTableWithTableSampleAndInferredFilters,
  InMemoryTableWithTableSampleCatalog}
import org.apache.spark.sql.execution.FilterExec
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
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

  test("pushed samples preserve primary keys only without replacement") {
    registerCatalog(sampleCatalog, classOf[InMemoryTableWithTableSampleCatalog])
    val tableName = s"$sampleCatalog.ns.pk_sample_tbl"
    sql(s"CREATE TABLE $tableName (id bigint, data string, " +
      s"CONSTRAINT pk PRIMARY KEY (id) RELY) USING _")
    try {
      def scan(df: org.apache.spark.sql.DataFrame): DataSourceV2ScanRelation = {
        df.queryExecution.optimizedPlan
          .collectFirst { case relation: DataSourceV2ScanRelation => relation }.get
      }

      val table = spark.table(tableName)
      assert(scan(table).distinctKeys.nonEmpty)
      assert(scan(table.sample(withReplacement = false, fraction = 0.5)).distinctKeys.nonEmpty)
      assert(scan(table.sample(withReplacement = true, fraction = 1.0)).distinctKeys.isEmpty)
    } finally {
      sql(s"DROP TABLE IF EXISTS $tableName")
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
