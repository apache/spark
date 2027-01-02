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

import org.apache.spark.SparkConf
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.connector.catalog.{Column, Identifier}
import org.apache.spark.sql.connector.catalog.functions._
import org.apache.spark.sql.connector.expressions.{Expressions, Transform}
import org.apache.spark.sql.connector.expressions.Expressions._
import org.apache.spark.sql.execution.{FormattedMode, SparkPlan, SpjAdvisor, SpjReason}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf._
import org.apache.spark.sql.types.{IntegerType, StringType}

/**
 * Tests for the storage-partitioned-join (SPJ) advisor: when a join is a candidate for an SPJ but
 * Spark cannot apply it and falls back to a shuffle, `EnsureRequirements` records a single
 * structured reason that is surfaced in a "Storage-partitioned join not applied" section of
 * `EXPLAIN FORMATTED`.
 *
 * Most tests run with adaptive execution off so the join node in `executedPlan` is the one
 * `EnsureRequirements` tagged. The dedicated "AQE" tests cover the shipped default (advisor on and
 * AQE on) by inspecting the final adaptive plan. Broadcast joins are disabled by default so a
 * sort-merge join is planned; tests that need broadcast or a shuffled-hash join opt in locally.
 */
class SpjAdvisorSuite extends KeyGroupedPartitioningSuiteBase {

  private val functions = Seq(
    UnboundYearsFunction,
    UnboundDaysFunction,
    UnboundBucketFunction,
    UnboundTruncateFunction)

  override def sparkConf: SparkConf = super.sparkConf
    .set(V2_BUCKETING_ENABLED, true)
    .set(AUTO_BROADCASTJOIN_THRESHOLD, -1L)
    .set(ADAPTIVE_EXECUTION_ENABLED, false)

  before {
    functions.foreach { f =>
      catalog.createFunction(Identifier.of(Array.empty, f.name()), f)
    }
  }

  after {
    catalog.clearTables()
    catalog.clearFunctions()
  }

  private val left: String = "left_tbl"
  private val right: String = "right_tbl"

  private val leftColumns: Array[Column] = Array(
    Column.create("id", IntegerType),
    Column.create("data", StringType))

  private val rightColumns: Array[Column] = Array(
    Column.create("item_id", IntegerType),
    Column.create("info", StringType))

  private def joinDf: DataFrame = sql(
    s"SELECT l.id, l.data, r.info FROM testcat.ns.$left l " +
      s"JOIN testcat.ns.$right r ON l.id = r.item_id")

  private def shuffles(plan: SparkPlan): Seq[ShuffleExchangeExec] =
    collect(plan) { case s: ShuffleExchangeExec => s }

  private def soleSmj(plan: SparkPlan): SortMergeJoinExec =
    collect(plan) { case j: SortMergeJoinExec => j }.head

  private def explainOf(df: DataFrame): String =
    df.queryExecution.explainString(FormattedMode)

  /** Runs the query and returns the final physical plan, stripping the AQE wrapper if present. */
  private def finalPlan(df: DataFrame): SparkPlan = {
    df.collect()
    df.queryExecution.executedPlan match {
      case a: AdaptiveSparkPlanExec => a.executedPlan
      case p => p
    }
  }

  /**
   * Assert the join node carries exactly the expected SPJ reason (code, side, and repair policy),
   * and that EXPLAIN FORMATTED renders it byte-for-byte as `SpjAdvisor.format` produces it.
   *
   * @param repairSubstring Some(text) asserts the repair contains `text`; None asserts there is no
   *                        repair (the advisor rendered it as "unknown").
   */
  private def checkTaggedReason(
      join: SparkPlan,
      explain: String,
      code: String,
      side: Option[String],
      repairSubstring: Option[String]): Unit = {
    val tagged = join.getTagValue(SpjAdvisor.SPJ_NOT_APPLIED_TAG)
    assert(tagged.isDefined, "expected the SPJ-not-applied tag on the join node")
    val reason = tagged.get
    assert(reason.code == code, s"expected code $code but got ${reason.code}")
    assert(reason.side == side, s"expected side $side but got ${reason.side}")
    assert(reason.explanation.nonEmpty, s"reason ${reason.code} is missing an explanation")
    repairSubstring match {
      case Some(sub) =>
        assert(reason.repair.exists(_.contains(sub)),
          s"expected repair containing '$sub' but got ${reason.repair}")
      case None =>
        assert(reason.repair.isEmpty,
          s"expected no repair for ${reason.code} but got ${reason.repair}")
    }
    assert(explain.contains("Storage-partitioned join not applied"),
      s"EXPLAIN FORMATTED did not show the advisory section:\n$explain")
    // Golden: the rendered section must match the formatter output exactly, so a regression in the
    // side suffix, explanation, or repair wording is caught (contains(code) alone would not).
    assert(explain.contains(SpjAdvisor.format(reason)),
      s"EXPLAIN FORMATTED did not contain the exact rendered reason " +
        s"'${SpjAdvisor.format(reason)}':\n$explain")
  }

  /** AQE-off convenience: the sole sort-merge join must carry the expected reason. */
  private def assertReason(
      df: DataFrame,
      code: String,
      side: Option[String],
      repairSubstring: Option[String] = None): Unit = {
    val plan = df.queryExecution.executedPlan
    assert(shuffles(plan).nonEmpty, "expected a shuffle fallback but none was inserted")
    checkTaggedReason(soleSmj(plan), explainOf(df), code, side, repairSubstring)
  }

  /** Assert no advisory anywhere: no tag on any join and no EXPLAIN section. */
  private def assertNoAdvisory(plan: SparkPlan, explain: String): Unit = {
    val tagged = collect(plan) {
      case j: SortMergeJoinExec if j.getTagValue(SpjAdvisor.SPJ_NOT_APPLIED_TAG).isDefined => j
      case j: ShuffledHashJoinExec if j.getTagValue(SpjAdvisor.SPJ_NOT_APPLIED_TAG).isDefined => j
      case j: BroadcastHashJoinExec if j.getTagValue(SpjAdvisor.SPJ_NOT_APPLIED_TAG).isDefined => j
    }
    assert(tagged.isEmpty, "expected no SPJ-not-applied tag on any join node")
    assert(!explain.contains("Storage-partitioned join not applied"),
      s"EXPLAIN FORMATTED unexpectedly showed the advisory section:\n$explain")
  }

  private def createLeft(partitions: Array[Transform]): Unit = {
    createTable(left, leftColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$left VALUES (1, 'a'), (2, 'b'), (3, 'c')")
  }

  private def createRight(partitions: Array[Transform], values: String): Unit = {
    createTable(right, rightColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$right VALUES $values")
  }

  // ---------------------------------------------------------------------------
  // Positive: each reason code fires at its gate with the right code/side/repair.
  // ---------------------------------------------------------------------------

  test("NOT_KEY_GROUPED (right): right side is not a storage-partitioned source") {
    createLeft(Array(bucket(4, "id")))
    createRight(Array.empty[Transform], "(1, 'x'), (2, 'y'), (3, 'z')")
    assertReason(joinDf, SpjAdvisor.NOT_KEY_GROUPED, Some("right"), repairSubstring = None)
  }

  test("NOT_KEY_GROUPED (left): left side is not a storage-partitioned source") {
    createTable(left, leftColumns, Array.empty[Transform])
    sql(s"INSERT INTO testcat.ns.$left VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    createRight(Array(bucket(4, "item_id")), "(1, 'x'), (2, 'y'), (3, 'z')")
    assertReason(joinDf, SpjAdvisor.NOT_KEY_GROUPED, Some("left"), repairSubstring = None)
  }

  test("NOT_KEY_GROUPED (right): right is partitioned, but not on the join key") {
    createLeft(Array(bucket(4, "id")))
    // Bucketed on `info`, which is not the join key `item_id`, so the right side advertises no
    // key-grouped layout over the join keys.
    createRight(Array(bucket(4, "info")), "(1, 'x'), (2, 'y'), (3, 'z')")
    assertReason(joinDf, SpjAdvisor.NOT_KEY_GROUPED, Some("right"), repairSubstring = None)
  }

  test("KEYS_INCOMPATIBLE: both keyed but transforms do not agree (bucket vs identity)") {
    withSQLConf(V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true") {
      createLeft(Array(bucket(4, "id")))
      createRight(Array(Expressions.identity("item_id")), "(1, 'x'), (2, 'y'), (3, 'z')")
      assertReason(joinDf, SpjAdvisor.KEYS_INCOMPATIBLE, None, repairSubstring = None)
    }
  }

  test("KEYS_INCOMPATIBLE: both bucketed but with irreconcilable bucket counts") {
    withSQLConf(V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "false") {
      createLeft(Array(bucket(8, "id")))
      createRight(Array(bucket(4, "item_id")), "(1, 'x'), (2, 'y'), (3, 'z')")
      assertReason(joinDf, SpjAdvisor.KEYS_INCOMPATIBLE, None, repairSubstring = None)
    }
  }

  test("PUSHDOWN_DISABLED: same transform, different partition values, pushdown off") {
    withSQLConf(
        V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "false",
        V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      // identity partitioning makes the partition values the raw column values, so the two sides
      // have overlapping-but-different value sets: {1,2,3} and {2,3,4}.
      createLeft(Array(Expressions.identity("id")))
      createRight(Array(Expressions.identity("item_id")), "(2, 'x'), (3, 'y'), (4, 'z')")
      assertReason(joinDf, SpjAdvisor.PUSHDOWN_DISABLED, None,
        repairSubstring = Some("pushPartValues"))
    }
  }

  // ---------------------------------------------------------------------------
  // Negative controls: no advisory where SPJ was never a candidate or did apply.
  // ---------------------------------------------------------------------------

  test("negative control: a clean SPJ emits no advisory") {
    withSQLConf(V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true") {
      createLeft(Array(Expressions.identity("id")))
      createRight(Array(Expressions.identity("item_id")), "(1, 'x'), (2, 'y'), (3, 'z')")
      val df = joinDf
      val plan = df.queryExecution.executedPlan
      assert(shuffles(plan).isEmpty, "expected storage-partitioned join with no shuffle")
      assertNoAdvisory(plan, explainOf(df))
    }
  }

  test("strict near-miss: neither side key grouped emits no advisory") {
    createTable(left, leftColumns, Array.empty[Transform])
    sql(s"INSERT INTO testcat.ns.$left VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    createRight(Array.empty[Transform], "(1, 'x'), (2, 'y'), (3, 'z')")
    val df = joinDf
    assertNoAdvisory(df.queryExecution.executedPlan, explainOf(df))
  }

  test("advisor off: no tag and no EXPLAIN section even on a near-miss") {
    withSQLConf(V2_BUCKETING_SPJ_ADVISOR_ENABLED.key -> "false") {
      createLeft(Array(bucket(4, "id")))
      createRight(Array.empty[Transform], "(1, 'x'), (2, 'y'), (3, 'z')")
      val df = joinDf
      val plan = df.queryExecution.executedPlan
      assert(shuffles(plan).nonEmpty, "expected a shuffle fallback")
      assertNoAdvisory(plan, explainOf(df))
    }
  }

  test("v2 bucketing disabled: a near-miss is not reported (strict near-miss, both non-keyed)") {
    withSQLConf(V2_BUCKETING_ENABLED.key -> "false") {
      createLeft(Array(bucket(4, "id")))
      createRight(Array(bucket(4, "item_id")), "(1, 'x'), (2, 'y'), (3, 'z')")
      val df = joinDf
      assertNoAdvisory(df.queryExecution.executedPlan, explainOf(df))
    }
  }

  test("broadcast join: the advisor never fires on a broadcast join") {
    withSQLConf(AUTO_BROADCASTJOIN_THRESHOLD.key -> "10MB") {
      createLeft(Array(bucket(4, "id")))
      createRight(Array.empty[Transform], "(1, 'x'), (2, 'y'), (3, 'z')")
      val df = joinDf
      val plan = df.queryExecution.executedPlan
      assert(collect(plan) { case b: BroadcastHashJoinExec => b }.nonEmpty,
        "expected a broadcast hash join")
      assertNoAdvisory(plan, explainOf(df))
    }
  }

  // ---------------------------------------------------------------------------
  // Join operator and join type coverage.
  // ---------------------------------------------------------------------------

  test("ShuffledHashJoin path: a near-miss is tagged and rendered on the SHJ node") {
    createLeft(Array(bucket(4, "id")))
    createRight(Array.empty[Transform], "(1, 'x'), (2, 'y'), (3, 'z')")
    val df = sql(
      s"SELECT /*+ SHUFFLE_HASH(l, r) */ l.id, l.data, r.info FROM testcat.ns.$left l " +
        s"JOIN testcat.ns.$right r ON l.id = r.item_id")
    val plan = df.queryExecution.executedPlan
    val shj = collect(plan) { case j: ShuffledHashJoinExec => j }
    assert(shj.nonEmpty, "expected a shuffled hash join from the SHUFFLE_HASH hint")
    checkTaggedReason(shj.head, explainOf(df), SpjAdvisor.NOT_KEY_GROUPED, Some("right"), None)
  }

  test("LEFT OUTER join near-miss is reported") {
    createLeft(Array(bucket(4, "id")))
    createRight(Array.empty[Transform], "(1, 'x'), (2, 'y'), (3, 'z')")
    val df = sql(
      s"SELECT l.id, l.data, r.info FROM testcat.ns.$left l " +
        s"LEFT OUTER JOIN testcat.ns.$right r ON l.id = r.item_id")
    assertReason(df, SpjAdvisor.NOT_KEY_GROUPED, Some("right"), repairSubstring = None)
  }

  // ---------------------------------------------------------------------------
  // AQE on (the shipped default is advisor on + AQE on).
  // ---------------------------------------------------------------------------

  test("AQE on: a near-miss is tagged on the final plan and rendered in EXPLAIN") {
    withSQLConf(ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      createLeft(Array(bucket(4, "id")))
      createRight(Array.empty[Transform], "(1, 'x'), (2, 'y'), (3, 'z')")
      val df = joinDf
      val plan = finalPlan(df)
      assert(shuffles(plan).nonEmpty, "expected a shuffle fallback")
      checkTaggedReason(soleSmj(plan), explainOf(df), SpjAdvisor.NOT_KEY_GROUPED, Some("right"),
        None)
    }
  }

  test("AQE on: a clean SPJ carries no stale advisory on the final plan") {
    withSQLConf(
        ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true") {
      createLeft(Array(Expressions.identity("id")))
      createRight(Array(Expressions.identity("item_id")), "(1, 'x'), (2, 'y'), (3, 'z')")
      val df = joinDf
      val plan = finalPlan(df)
      assert(shuffles(plan).isEmpty, "expected storage-partitioned join with no shuffle")
      assertNoAdvisory(plan, explainOf(df))
    }
  }

  // ---------------------------------------------------------------------------
  // Pure-function unit tests: the reason builders and the formatter are the
  // public surface, so pin them directly rather than only through plan EXPLAIN.
  // ---------------------------------------------------------------------------

  test("reason-code constants have stable literal values") {
    assert(SpjAdvisor.NOT_KEY_GROUPED == "NOT_KEY_GROUPED")
    assert(SpjAdvisor.KEYS_INCOMPATIBLE == "KEYS_INCOMPATIBLE")
    assert(SpjAdvisor.PUSHDOWN_DISABLED == "PUSHDOWN_DISABLED")
    assert(SpjAdvisor.PARTITION_KEYS_NOT_PRESERVED == "PARTITION_KEYS_NOT_PRESERVED")
  }

  test("reason builders populate code, side, and repair policy") {
    val nkg = SpjAdvisor.notKeyGrouped("left")
    assert(nkg.code == SpjAdvisor.NOT_KEY_GROUPED && nkg.side.contains("left") &&
      nkg.repair.isEmpty)

    val ki = SpjAdvisor.keysIncompatible
    assert(ki.code == SpjAdvisor.KEYS_INCOMPATIBLE && ki.side.isEmpty && ki.repair.isEmpty)

    val pd = SpjAdvisor.pushdownDisabled
    assert(pd.code == SpjAdvisor.PUSHDOWN_DISABLED && pd.side.isEmpty &&
      pd.repair.exists(_.contains("pushPartValues")))

    val pknp = SpjAdvisor.partitionKeysNotPreserved
    assert(pknp.code == SpjAdvisor.PARTITION_KEYS_NOT_PRESERVED && pknp.side.isEmpty &&
      pknp.repair.isEmpty && pknp.explanation.nonEmpty)
  }

  test("format renders side suffix, a certain repair, and the unknown fallback") {
    val withSide = SpjReason("CODE", Some("left"), "why.", Some("Set x to true."))
    assert(SpjAdvisor.format(withSide) == "[CODE (left)] why. Repair: Set x to true.")

    val unknownRepair = SpjReason("CODE", None, "why.", None)
    assert(SpjAdvisor.format(unknownRepair) ==
      "[CODE] why. Repair: unknown (the cause is connector-side; Spark core cannot determine it)")
  }
}
