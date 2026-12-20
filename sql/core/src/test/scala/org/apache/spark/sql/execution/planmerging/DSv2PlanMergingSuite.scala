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

package org.apache.spark.sql.execution.planmerging

import org.scalatest.BeforeAndAfter

import org.apache.spark.{SparkArithmeticException, SparkNumberFormatException, SparkRuntimeException}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.And
import org.apache.spark.sql.catalyst.optimizer.PushDownPredicates
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.catalyst.plans.physical.KeyedPartitioning
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.ReadSidePadding
import org.apache.spark.sql.connector.FakeV2ProviderWithCustomSchema
import org.apache.spark.sql.connector.catalog.{InMemoryScanMergingPartitionFilterCatalog, InMemoryScanMergingReportingCatalog}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.tags.DataSourceV2Test

/**
 * End-to-end test for the DSv2 scan-merge gap this change closes: a source whose (equal) filter is
 * strict only via the iterative PartitionPredicate second pass. When [[PlanMerger]] rebuilds the
 * merged scan it drives the real
 * [[org.apache.spark.sql.execution.datasources.v2.V2ScanRelationPushDown]] (Approach 2), so the
 * second pass runs and the filter comes back strict -- the merge proceeds. A hand-rolled single
 * push-predicates call would only run the first pass, see the filter come back post-scan,
 * mis-classify it as non-strict and decline the merge (leaving two scans).
 */
@DataSourceV2Test
class DSv2PlanMergingSuite extends QueryTest with SharedSparkSession
  with BeforeAndAfter with V2ScanMergingTestHelper {

  private val v2Source = classOf[FakeV2ProviderWithCustomSchema].getName
  private val tbl = "scanmerge.t"
  private val tbl2 = "scanmerge.t2"

  before {
    spark.conf.set("spark.sql.catalog.scanmerge",
      classOf[InMemoryScanMergingPartitionFilterCatalog].getName)
    spark.conf.set("spark.sql.catalog.scanmergereport",
      classOf[InMemoryScanMergingReportingCatalog].getName)
  }

  after {
    spark.sessionState.catalogManager.reset()
    spark.conf.unset("spark.sql.catalog.scanmerge")
    spark.conf.unset("spark.sql.catalog.scanmergereport")
  }

  // A successful DSv2 merge builds the scan and leaves NO bare DataSourceV2Relation in the plan.
  // A leaked deferred scan (e.g. if a future recursion arm forwarded `deferredScan` without
  // building it) would surface as an unbuilt placeholder relation the read path cannot plan --
  // cheap guard so a regression fails loudly here, not as a silently-declined merge (see
  // MergeContext).
  private def assertNoPlaceholderRelation(df: DataFrame): Unit =
    assert(
      df.queryExecution.optimizedPlan.collectWithSubqueries {
        case r: DataSourceV2Relation => r
      }.isEmpty,
      s"unbuilt placeholder DataSourceV2Relation left in plan:\n${df.queryExecution.optimizedPlan}")

  test("SPARK-40259: merge two DSv2 scans whose filter is strict only via the second pass") {
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (part_col string, c1 int, c2 int) USING $v2Source " +
        "PARTITIONED BY (part_col)")
      sql(s"INSERT INTO $tbl VALUES ('a', 1, 10), ('a', 2, 20), ('b', 3, 30)")

      // `part_col IN ('a')` is untranslatable/returned in the first pass and only accepted (strict)
      // in the iterative PartitionPredicate second pass. The two scalar subqueries differ only in
      // their projected data column, so PlanMerger fuses them into a single scan reading {c1, c2}.
      val df = sql(
        s"""
           |SELECT
           |  (SELECT max(c1) FROM $tbl WHERE part_col IN ('a')) AS m1,
           |  (SELECT max(c2) FROM $tbl WHERE part_col IN ('a')) AS m2
           |""".stripMargin)

      // Correctness: the merged scan must still enforce the partition filter. Reading all
      // partitions would give (3, 30) instead of the filtered (2, 20).
      checkAnswer(df, Row(2, 20))

      // The merged subquery is referenced once per scalar subquery, so the logical plan duplicates
      // it (physical planning reuses it). Dedupe by canonical form: a successful merge leaves a
      // single distinct scan reading the union of both columns; declining would leave two distinct
      // scans, one per column.
      val scans = v2Scans(df)
      assert(scans.nonEmpty, s"expected a DSv2 scan:\n${df.queryExecution.optimizedPlan}")
      assert(scans.map(_.canonicalized).distinct.length == 1,
        s"the two scans should be fused into one:\n${df.queryExecution.optimizedPlan}")
      val scan = scans.head
      assert(scan.output.map(_.name).toSet == Set("c1", "c2"),
        s"the merged scan should read the union of both columns; got ${scan.output}")
      // The filter must be re-enforced strictly on the merged scan (present in pushedFilters),
      // which only happens because the rebuild runs the iterative second pass.
      assert(scan.pushedFilters.exists(_.references.exists(_.name == "part_col")),
        s"the part_col filter should be re-pushed strict onto the merged scan; " +
          s"got pushedFilters=${scan.pushedFilters.mkString("[", ", ", "]")}")
      assertNoPlaceholderRelation(df)
    }
  }

  test("SPARK-62531: merged scans retain padding in strict CHAR partition predicates") {
    withTable(tbl) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"CREATE TABLE $tbl (p CHAR(5), x INT, y INT) USING $v2Source PARTITIONED BY (p)")
        sql(s"INSERT INTO $tbl VALUES ('a', 1, 10), ('b', 9, 90)")
      }
      withSQLConf(
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        // LIKE cannot be translated to a padded V2 comparison. The iterative pass evaluates
        // the expression on the raw partition key, including the spaces added by padding.
        Seq("p = 'a'", "p LIKE 'a  %'").foreach { condition =>
          val df = sql(s"SELECT (SELECT max(x) FROM $tbl WHERE $condition), " +
            s"(SELECT max(y) FROM $tbl WHERE $condition)")
          checkAnswer(df, Row(1, 10))
          val scans = v2Scans(df)
          assert(scans.map(_.canonicalized).distinct.size == 1, df.queryExecution.optimizedPlan)
          assert(scans.head.output.map(_.name).toSet == Set("x", "y"))
          assert(scans.head.pushedFilters.exists(_.references.exists(_.name == "p")))
        }
      }
    }
  }

  test("SPARK-62531: a rejected predicate with an ambiguous V2 leaf is not recorded as strict") {
    withTable(tbl) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"CREATE TABLE $tbl (c CHAR(5), i INT, j BIGINT, q INT, p INT) USING $v2Source " +
          "PARTITIONED BY (p)")
        sql(s"INSERT INTO $tbl VALUES ('a', 1, 5, 1, 0), ('b', 2, 5, 1, 0), " +
          "('b', 3, 3, 0, 101), ('a', 4, 5, 0, 0)")
      }
      withSQLConf(
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
        // The source rejects both ORs. The widening casts translate to the same V2 leaf, so
        // rebuilding the first OR from that leaf can give it the second OR's cast mode.
        val df = sql(s"SELECT i FROM $tbl WHERE (c = 'a' OR CAST(i AS BIGINT) = j) " +
          "AND (q = 1 OR TRY_CAST(i AS BIGINT) = j)")
        checkAnswer(df, Seq(Row(1), Row(3)))
        val scan = v2Scans(df).head
        assert(scan.pushedFilters.isEmpty, scan.pushedFilters)

        // The rejected casts translate alike. Neither is strict, but they must not prevent
        // the iterative pass from pruning on the independent partition key.
        val same = sql(s"SELECT i, c FROM $tbl WHERE CAST(i AS BIGINT) = j " +
          "AND TRY_CAST(i AS BIGINT) = j AND p > 100")
        checkAnswer(same, Row(3, "b    "))
        val sameScan = v2Scans(same).head
        assert(sameScan.pushedFilters.flatMap(_.references.map(_.name)).toSet == Set("p"))
      }
    }
  }

  // In the baseline the read projection separates the filter from the scan when V2 offers
  // predicates. Column pruning can still inline that projection later. With pushdown enabled,
  // move the whole AND through the projection so V2 can offer its partition conjunct alone.
  private def withReadFilterPushdown(enabled: Boolean)(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> (if (enabled) "" else PushDownPredicates.ruleName),
        SQLConf.AVOID_DOUBLE_FILTER_EVAL.key -> (!enabled).toString)(f)
  }

  private def checkResidualReadFilter(column: String, condition: String)(
      check: DataFrame => Unit): Unit = {
    for (enabled <- Seq(false, true)) {
      withReadFilterPushdown(enabled) {
        val df = sql(s"SELECT $column FROM $tbl WHERE $condition")
        val plan = df.queryExecution.optimizedPlan
        val scan = v2Scans(df).head
        assert(scan.pushedFilters.isEmpty, s"$condition: pushed ${scan.pushedFilters}\n$plan")
        // Each fixture has one good and one bad partition. Neither may be pruned.
        assert(scan.scan.toBatch.planInputPartitions().length == 2, plan)
        if (enabled) {
          assert(plan.exists {
            case Filter(cond: And, _: DataSourceV2ScanRelation) =>
              cond.exists(ReadSidePadding.unapply(_).isDefined)
            case _ => false
          }, plan)
        }
        check(df)
      }
    }
  }

  test("SPARK-62531: CHAR partition pruning does not hide duplicate padded map keys") {
    withTable(tbl) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"CREATE TABLE $tbl (k CHAR(2), m MAP<CHAR(2), INT>) USING $v2Source " +
          "PARTITIONED BY (k)")
        sql(s"INSERT INTO $tbl VALUES ('x', map('a', 1, 'a ', 2)), ('y', map('b', 3))")
      }
      for (inScan <- Seq(false, true)) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
            SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
            SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
          checkResidualReadFilter("k", "size(m) > 0 AND k = 'y'") { df =>
            val e = intercept[SparkRuntimeException](df.collect())
            assert(e.getCondition == "DUPLICATED_MAP_KEY", inScan)
          }

          // With ordinary predicate pushdown, an unread map does not inhibit strict pruning.
          val df = sql(s"SELECT k FROM $tbl WHERE k = 'y'")
          checkAnswer(df, Row("y "))
          val scan = v2Scans(df).head
          assert(scan.pushedFilters.exists(_.references.exists(_.name == "k")))
          assert(scan.scan.toBatch.planInputPartitions().length == 1)
        }
      }
    }
  }

  test("SPARK-62531: a checked cast of a CHAR partition key stays behind its guard") {
    withTable(tbl) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"CREATE TABLE $tbl (p CHAR(5), id INT) USING $v2Source PARTITIONED BY (p)")
        sql(s"INSERT INTO $tbl VALUES ('1', 1), ('bad', 2)")
      }
      withSQLConf(
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
          SQLConf.ANSI_ENABLED.key -> "true") {
        // The data-column filter cannot prune a partition. Casting the key while pruning
        // would therefore cast 'bad', even though its row cannot pass the guard.
        checkAnswer(sql(s"SELECT id FROM $tbl WHERE id = 1 AND CAST(p AS INT) > 0"), Row(1))
      }
    }
  }

  test("SPARK-62531: iterative pruning keeps a checked VARCHAR guard ahead of division") {
    withTable(tbl) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
        sql(s"CREATE TABLE $tbl (id INT, v VARCHAR(1), i INT) USING $v2Source " +
          "PARTITIONED BY (v, i)")
        sql(s"INSERT INTO $tbl VALUES (10, 'n', 0), (20, 'y ', 1), (30, 'y', 2)")
      }
      for (inScan <- Seq(false, true)) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
            SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
          // Both predicates are untranslatable but evaluable on the identity partition key.
          // Offering DIV alone would fail on ('n', 0); comparing raw v would miss ('y ', 1).
          val df = sql(s"SELECT id FROM $tbl WHERE v = 'y' AND 1 DIV i > 0")
          checkAnswer(df, Row(20))
        }
      }
    }
  }

  test("SPARK-62531: a Spark-side CHAR comparison does not hide a safe partition guard") {
    withTable(tbl) {
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
          SQLConf.AVOID_DOUBLE_FILTER_EVAL.key -> "false",
          SQLConf.ANSI_ENABLED.key -> "true") {
        sql(s"CREATE TABLE $tbl (c CHAR(3), p INT, i INT) USING $v2Source PARTITIONED BY (p)")
        sql(s"INSERT INTO $tbl VALUES ('x', NULL, 0), ('x', 1, 1)")
        val df = sql(s"SELECT i FROM $tbl WHERE (octet_length(c) <=> 3) " +
          "AND p IS NOT NULL AND 1 DIV i > 0")
        checkAnswer(df, Row(1))
        assert(v2Scans(df).head.pushedFilters.exists(_.references.exists(_.name == "p")))
      }
    }
  }

  test("SPARK-62531: an independent partition filter cannot hide an ANSI error in a CHAR read") {
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (a INT, b INT, id INT, c CHAR(5)) USING $v2Source " +
        "PARTITIONED BY (id)")
      sql(s"INSERT INTO $tbl VALUES (1, 0, 2, 'Y'), (4, 2, 3, 'Y')")
      for (inScan <- Seq(false, true)) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
            SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
            SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
            SQLConf.AVOID_DOUBLE_FILTER_EVAL.key -> "false") {
          val query = s"SELECT id FROM $tbl WHERE a / b > 1 AND id = 3"
          val df = sql(s"$query AND c = 'Y'")
          val scan = v2Scans(df).head
          assert(scan.pushedFilters.isEmpty, scan.pushedFilters)
          val e = intercept[SparkArithmeticException](df.collect())
          assert(e.getCondition == "DIVIDE_BY_ZERO")

          // Without the CHAR predicate, id = 3 prunes the partition containing the zero divisor.
          val control = sql(query)
          val pushed = v2Scans(control).head.pushedFilters
          assert(pushed.flatMap(_.references.map(_.name)) == Seq("id"), pushed)
          checkAnswer(control, Row(3))
        }
      }
    }
  }

  test("SPARK-62531: partition pruning preserves the order of CHAR guards and ANSI casts") {
    withTable(tbl) {
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        sql(s"CREATE TABLE $tbl (c CHAR(5), p STRING, k CHAR(5)) USING $v2Source " +
          "PARTITIONED BY (p, k)")
        sql(s"INSERT INTO $tbl VALUES ('1', '1', '1'), ('bad', 'bad', NULL)")
      }
      for (inScan <- Seq(false, true)) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
            SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
            SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
          // The connector rejects the data-column guard but can evaluate the raw partition cast.
          checkResidualReadFilter("p", "c = '1' AND CAST(p AS INT) > 0") { df =>
            checkAnswer(df, Row("1"))
          }
          // The connector can enforce the padded partition guard. Pushing it across the cast
          // hides the error; even when written first, a NULL guard must not short-circuit AND.
          val cast = "CAST(c AS INT) > 0"
          for (condition <- Seq(s"$cast AND k = '1'", s"k = '1' AND $cast")) {
            checkResidualReadFilter("p", condition) { df =>
              val e = intercept[SparkNumberFormatException](df.collect())
              assert(e.getCondition == "CAST_INVALID_INPUT", condition)
            }
          }

          // With a non-throwing data comparison, the same partition guard can prune.
          for (enabled <- Seq(false, true)) {
            withReadFilterPushdown(enabled) {
              val df = sql(s"SELECT p FROM $tbl WHERE c = '1' AND k = '1'")
              checkAnswer(df, Row("1"))
              val scan = v2Scans(df).head
              val pushed = scan.pushedFilters.flatMap(_.references.map(_.name)).toSet
              assert(pushed == (if (enabled) Set("k") else Set.empty), scan.pushedFilters)
              assert(scan.scan.toBatch.planInputPartitions().length == (if (enabled) 1 else 2))
            }
          }
        }
      }
    }
  }

  test("SPARK-40259: do not merge DSv2 scans with different strict partition filters") {
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (part_col string, c1 int, c2 int) USING $v2Source " +
        "PARTITIONED BY (part_col)")
      sql(s"INSERT INTO $tbl VALUES ('a', 1, 10), ('a', 2, 20), ('b', 3, 30)")

      // Same table and shape, but different (strict, fully-enforced) partition filters. The strict
      // filters are unequal, so the two scans must NOT fuse -- otherwise one side's partition would
      // be read for both, giving a wrong answer.
      val df = sql(
        s"""
           |SELECT
           |  (SELECT max(c1) FROM $tbl WHERE part_col IN ('a')) AS m1,
           |  (SELECT max(c2) FROM $tbl WHERE part_col IN ('b')) AS m2
           |""".stripMargin)

      checkAnswer(df, Row(2, 30))

      val scans = v2Scans(df)
      assert(scans.map(_.canonicalized).distinct.length == 2,
        s"scans with different partition filters must not be fused:\n" +
          df.queryExecution.optimizedPlan)
    }
  }

  test("SPARK-40259: merge two DSv2 scans with differing best-effort filters (OR-widen)") {
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (part_col string, c1 int, c2 int) USING $v2Source " +
        "PARTITIONED BY (part_col)")
      sql(s"INSERT INTO $tbl VALUES ('a', 1, 10), ('a', 2, 20), ('b', 3, 30)")

      // c1 > 1 / c2 > 1 are data-column filters this source does not enforce (best-effort,
      // post-scan), so the two scans carry no strict filter and fuse into one reading {c1, c2}.
      // The differing post-scan filters are OR-widened above the merged scan (Phase 2) and each
      // aggregate keeps its own filter. This runs the differing-filter path end to end, which the
      // plan-shape tests in MergeSubplansSuite cover only structurally. (A rand() on one side is
      // not added here: it would make the scalar subquery non-deterministic, so MergeSubplans would
      // not extract it at all; the non-deterministic pruning drop is unit-covered in
      // MergeSubplansSuite.)
      withSQLConf(
          SQLConf.MERGE_SUBPLANS_FILTER_PROPAGATION_ENABLED.key -> "true",
          SQLConf.MERGE_SUBPLANS_SYMMETRIC_FILTER_PROPAGATION_ENABLED.key -> "true") {
        val df = sql(
          s"""
             |SELECT
             |  (SELECT max(c1) FROM $tbl WHERE c1 > 1) AS m1,
             |  (SELECT max(c2) FROM $tbl WHERE c2 > 1) AS m2
             |""".stripMargin)

        // c1 > 1 -> {2, 3} -> max 3; c2 > 1 -> {10, 20, 30} -> max 30.
        checkAnswer(df, Row(3, 30))

        val scans = v2Scans(df)
        assert(scans.map(_.canonicalized).distinct.length == 1,
          s"the two scans should be fused into one:\n${df.queryExecution.optimizedPlan}")
        assert(scans.head.output.map(_.name).toSet == Set("c1", "c2"),
          s"the merged scan should read the union of both columns; got ${scans.head.output}")
        assertNoPlaceholderRelation(df)
      }
    }
  }

  test("SPARK-40259: do not merge DSv2 scans from different tables") {
    withTable(tbl, tbl2) {
      sql(s"CREATE TABLE $tbl (part_col string, c1 int) USING $v2Source " +
        "PARTITIONED BY (part_col)")
      sql(s"CREATE TABLE $tbl2 (part_col string, c2 int) USING $v2Source " +
        "PARTITIONED BY (part_col)")
      sql(s"INSERT INTO $tbl VALUES ('a', 1), ('a', 2)")
      sql(s"INSERT INTO $tbl2 VALUES ('a', 10), ('a', 30)")

      val df = sql(
        s"""
           |SELECT
           |  (SELECT max(c1) FROM $tbl WHERE part_col IN ('a')) AS m1,
           |  (SELECT max(c2) FROM $tbl2 WHERE part_col IN ('a')) AS m2
           |""".stripMargin)

      checkAnswer(df, Row(2, 30))
      val scans = v2Scans(df)
      assert(scans.map(_.canonicalized).distinct.length == 2,
        s"scans from different tables must remain separate:\n${df.queryExecution.optimizedPlan}")
    }
  }

  test("SPARK-58549: a scan merge preserves the sources' reported key-grouped partitioning") {
    val t = "scanmergereport.t2"
    withTable(t) {
      // V2_BUCKETING_ENABLED is what makes the preserved report reach the physical plan, which the
      // last assertion checks. DataSourceV2Strategy hands the scan its key-grouped partitioning
      // only when it is on. AQE is off so that `executedPlan` is the plan the assertions can walk.
      withSQLConf(
          SQLConf.V2_BUCKETING_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        sql(s"CREATE TABLE $t (c1 int, c2 int) USING $v2Source PARTITIONED BY (c1)")
        sql(s"INSERT INTO $t VALUES (1, 10), (2, 20), (3, 30)")

        // Both scalar subqueries read the partition column c1, so each scan reports
        // KeyGroupedPartitioning on c1; they differ in the extra column read, so PlanMerger fuses
        // them into one scan reading {c1, c2}. c1 survives in the union, so the merged scan
        // re-derives the same partitioning -- not a degradation, so the merge proceeds by default.
        val df = sql(
          s"""
             |SELECT
             |  (SELECT max(c1) FROM $t) AS m1,
             |  (SELECT max(c1 + c2) FROM $t) AS m2
             |""".stripMargin)
        checkAnswer(df, Row(3, 33))

        val scans = v2Scans(df)
        assert(scans.map(_.canonicalized).distinct.length == 1,
          s"the two scans should be fused into one:\n${df.queryExecution.optimizedPlan}")
        val scan = scans.head
        assert(scan.output.map(_.name).toSet == Set("c1", "c2"),
          s"the merged scan should read the union of both columns; got ${scan.output}")
        assert(scan.keyGroupedPartitioning.exists(_.nonEmpty),
          s"the merged scan should preserve the reported key-grouped partitioning; " +
            s"got ${scan.keyGroupedPartitioning}")
        assert(scan.keyGroupedPartitioning.get.flatMap(_.references).exists(_.name == "c1"),
          s"the preserved partitioning should be on c1; got ${scan.keyGroupedPartitioning}")
        assertNoPlaceholderRelation(df)

        // The preserved report is not just carried on the logical node: the merged scan still
        // reports it as its physical output partitioning, which is what lets a storage-partitioned
        // join above it skip the shuffle.
        val batchScans = df.queryExecution.executedPlan.collectWithSubqueries {
          case b: BatchScanExec => b
        }
        assert(batchScans.nonEmpty, s"expected a BatchScanExec:\n${df.queryExecution.executedPlan}")
        batchScans.foreach { b =>
          b.outputPartitioning match {
            case k: KeyedPartitioning =>
              assert(k.expressions.flatMap(_.references).exists(_.name == "c1"),
                s"the merged scan should be key-grouped on c1; got ${k.expressions}")
            case other =>
              fail(s"expected a KeyedPartitioning on the merged scan, got $other")
          }
        }
      }
    }
  }
}
