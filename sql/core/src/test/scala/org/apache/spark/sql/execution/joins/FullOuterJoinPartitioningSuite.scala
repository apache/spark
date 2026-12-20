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

package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.{Column, DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, Attribute, AttributeReference, Coalesce, Literal, TransformExpression}
import org.apache.spark.sql.catalyst.plans.FullOuter
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.connector.catalog.functions.BucketFunction
import org.apache.spark.sql.execution.{RDDScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanHelper, AQEShuffleReadExec}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.functions.{coalesce, col}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.LongType

class FullOuterJoinPartitioningSuite
  extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {

  private val numShufflePartitions = 5

  private val baseConfs = Seq(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
    SQLConf.SHUFFLE_PARTITIONS.key -> numShufflePartitions.toString)

  private val usingGroupBy =
    "SELECT k, count(*), sum(va), sum(vb) FROM a FULL OUTER JOIN b USING (k) GROUP BY k"

  private val aggregated = "(SELECT k, count(*) AS cnt FROM a GROUP BY k) x"

  /** A FULL OUTER join of a strict hash side and a null-aware side, in both orders. */
  private val mixedJoins = Seq(
    s"$aggregated FULL OUTER JOIN b ON x.k = b.k" -> "coalesce(x.k, b.k)",
    s"b FULL OUTER JOIN $aggregated ON b.k = x.k" -> "coalesce(b.k, x.k)")

  /**
   * AQE coalescing that still leaves several partitions, so misplaced rows can show. The target
   * size is far above the data, so the reducer cap alone draws the boundaries: every 3 of the 10
   * reducers, whatever the shuffled bytes are.
   */
  private val aqeCoalescing = Seq(
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
    SQLConf.COALESCE_PARTITIONS_PARALLELISM_FIRST.key -> "false",
    SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "64MB",
    SQLConf.COALESCE_PARTITIONS_MAX_REDUCER_PARTITIONS_PER_TASK.key -> "3",
    SQLConf.SHUFFLE_PARTITIONS.key -> "10")

  private def assertCoalescedToSeveralPartitions(plan: SparkPlan): Unit = {
    val reads = collect(plan) { case r: AQEShuffleReadExec => r }
    assert(reads.nonEmpty, plan)
    assert(reads.forall(r => (2 to 4).contains(r.outputPartitioning.numPartitions)), plan)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Nullable keys with NULLs, overlapping key ranges, and duplicate keys on every side.
    // `nullif` keeps `k2` nullable in ANSI mode too, where `%` over non-nullable inputs is not.
    spark.range(0, 30)
      .selectExpr("IF(id % 7 = 0, NULL, id % 10) AS k", "nullif(id % 3, -1) AS k2", "id AS va")
      .createOrReplaceTempView("a")
    spark.range(0, 30)
      .selectExpr(
        "IF(id % 5 = 0, NULL, id % 10 + 5) AS k", "nullif(id % 3, -1) AS k2", "id AS vb")
      .createOrReplaceTempView("b")
    spark.range(0, 30)
      .selectExpr(
        "IF(id % 4 = 0, NULL, id % 10 + 8) AS k", "nullif(id % 3, -1) AS k2", "id AS vc")
      .createOrReplaceTempView("c")
  }

  override def afterAll(): Unit = {
    try {
      Seq("a", "b", "c").foreach(spark.catalog.dropTempView)
    } finally {
      super.afterAll()
    }
  }

  private def numShuffles(plan: SparkPlan): Int =
    collect(plan) { case s: ShuffleExchangeExec => s }.size

  private def fullOuterJoins(plan: SparkPlan): Seq[ShuffledJoin] =
    collect(plan) { case j: ShuffledJoin if j.joinType == FullOuter => j }

  /** The members of a reported partitioning, each over the coalesced join keys. */
  private def members(partitioning: Partitioning): Seq[Partitioning] = {
    val ps = PartitioningCollection.flatten(partitioning)
    ps.foreach {
      case h: HashPartitioningLike =>
        assert(h.expressions.forall(_.isInstanceOf[Coalesce]), partitioning)
      case other => fail(s"Unexpected output partitioning: $other")
    }
    ps
  }

  private def firstFullOuterJoin(df: DataFrame): ShuffledJoin = {
    val joins = fullOuterJoins(df.queryExecution.executedPlan)
    assert(joins.nonEmpty, df.queryExecution.executedPlan)
    joins.head
  }

  private def fullOuterJoinOf(query: String, confs: (String, String)*): ShuffledJoin =
    withSQLConf(baseConfs ++ confs: _*) { firstFullOuterJoin(sql(query)) }

  /** The partition a BIGINT `v`, or NULL, hashes to. */
  private def partitionOf(v: Any): Int =
    HashPartitioning(Seq(Literal.create(v, LongType)), numShufflePartitions)
      .partitionIdExpression.eval().asInstanceOf[Int]

  /** The answer of `query` on a single shuffle partition, where no placement can go wrong. */
  private def singlePartitionAnswer(query: String, confs: (String, String)*): Seq[Row] =
    withSQLConf(baseConfs ++ confs ++ Seq(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1"): _*) {
      sql(query).collect().toSeq
    }

  /**
   * Runs `query` under `confs`, checks the answer against `singlePartitionAnswer`, and returns the
   * number of shuffles.
   */
  private def compare(query: String, confs: (String, String)*): Int = {
    val expected = singlePartitionAnswer(query, confs: _*)
    withSQLConf(baseConfs ++ confs: _*) {
      val df = sql(query)
      checkAnswer(df, expected)
      numShuffles(df.queryExecution.executedPlan)
    }
  }

  test("USING join followed by GROUP BY on the merged key does not shuffle again") {
    val query = usingGroupBy
    // A split NULL group would give the answer two NULL-keyed rows.
    assert(compare(query) == 2)

    val ps = members(fullOuterJoinOf(query).outputPartitioning)
    assert(ps.size == 2)
    assert(ps.forall {
      case HashPartitioning(Seq(_), `numShufflePartitions`) => true
      case _ => false
    })
  }

  test("GROUP BY an explicit COALESCE of the join keys does not shuffle again") {
    def query(merged: String): String =
      s"""SELECT c, count(*), sum(va), sum(vb) FROM (
         |  SELECT $merged AS c, va, vb FROM a FULL OUTER JOIN b ON a.k = b.k
         |) GROUP BY c""".stripMargin
    assert(compare(query("coalesce(a.k, b.k)")) == 2)
    assert(compare(query("coalesce(b.k, a.k)")) == 2)
  }

  test("a downstream join on either COALESCE order does not shuffle the join output again") {
    def query(merged: String): String =
      s"""SELECT * FROM (
         |  SELECT $merged AS m, va, vb FROM a FULL OUTER JOIN b ON a.k = b.k
         |) x FULL OUTER JOIN c ON x.m = c.k""".stripMargin
    assert(compare(query("coalesce(a.k, b.k)")) == 3)
    assert(compare(query("coalesce(b.k, a.k)")) == 3)
  }

  test("multi-column keys report the two uniform orders only") {
    val join = "a FULL OUTER JOIN b ON a.k = b.k AND a.k2 = b.k2"
    def query(k: String, k2: String): String =
      s"SELECT $k AS c, $k2 AS c2, count(*) FROM $join GROUP BY 1, 2"
    val (lk, rk, lk2, rk2) = ("coalesce(a.k, b.k)", "coalesce(b.k, a.k)",
      "coalesce(a.k2, b.k2)", "coalesce(b.k2, a.k2)")
    Seq(query(lk, lk2), query(rk, rk2)).foreach { q =>
      assert(compare(q) == 2, q)
    }
    // A mixed order is not reported, so the aggregate shuffles again.
    Seq(query(lk, rk2), query(rk, lk2)).foreach { q =>
      assert(compare(q) == 3, q)
    }
    assert(members(fullOuterJoinOf(s"SELECT * FROM $join").outputPartitioning).size == 2)
  }

  test("a chain of FULL OUTER joins on explicit merged keys keeps the claim") {
    // The second join's left key is the first join's merged key.
    val query =
      """SELECT coalesce(coalesce(a.k, b.k), c.k) AS g, count(*), sum(va), sum(vb), sum(vc)
        |FROM a FULL OUTER JOIN b ON a.k = b.k
        |FULL OUTER JOIN c ON coalesce(a.k, b.k) = c.k
        |GROUP BY 1""".stripMargin
    assert(compare(query) == 3)
  }

  test("chained FULL OUTER JOIN USING shuffles only the new side") {
    val query =
      """SELECT k, count(*), sum(va), sum(vb), sum(vc)
        |FROM a FULL OUTER JOIN b USING (k) FULL OUTER JOIN c USING (k)
        |GROUP BY k""".stripMargin
    assert(compare(query) == 3)
  }

  test("USING join on keys of different types") {
    // The analyzer casts `k` of `ia` to BIGINT on both the join key and the merged column.
    withTempView("ia") {
      sql("SELECT CAST(k AS INT) AS k, va FROM a").createOrReplaceTempView("ia")
      assert(compare(usingGroupBy.replace("FROM a ", "FROM ia ")) == 2)
    }
  }

  test("window partitioned by the merged key does not shuffle again") {
    val query =
      """SELECT k, va, vb, row_number() OVER (PARTITION BY k ORDER BY va, vb) AS rn
        |FROM a FULL OUTER JOIN b USING (k)""".stripMargin
    assert(compare(query) == 2)
  }

  test("multi-column USING join") {
    val query =
      "SELECT k, k2, count(*) FROM a FULL OUTER JOIN b USING (k, k2) GROUP BY k, k2"
    assert(compare(query) == 2)
  }

  test("shuffled hash join") {
    val query =
      """SELECT /*+ SHUFFLE_HASH(b) */ k, count(*)
        |FROM a FULL OUTER JOIN b USING (k) GROUP BY k""".stripMargin
    assert(compare(query, SQLConf.PREFER_SORTMERGEJOIN.key -> "false") == 2)
    assert(fullOuterJoinOf(query, SQLConf.PREFER_SORTMERGEJOIN.key -> "false")
      .isInstanceOf[ShuffledHashJoinExec])
  }

  test("AQE coalesced partitions keep the claim") {
    val query = usingGroupBy
    assert(compare(query, aqeCoalescing: _*) == 2)
    withSQLConf(baseConfs ++ aqeCoalescing: _*) {
      val df = sql(query)
      df.collect()
      assertCoalescedToSeveralPartitions(df.queryExecution.executedPlan)
      val ps = members(firstFullOuterJoin(df).outputPartitioning)
      assert(ps.size == 2 && ps.forall(_.isInstanceOf[CoalescedHashPartitioning]))
    }
  }

  test("a child PartitioningCollection pairs the member that matches the join keys") {
    Seq("a.k", "b.k").foreach { innerKey =>
      val join = s"a JOIN b ON a.k = b.k FULL OUTER JOIN c ON $innerKey = c.k"
      val query = s"SELECT coalesce($innerKey, c.k) AS g, count(*) FROM $join GROUP BY 1"
      assert(compare(query) == 3, innerKey)
      val fullOuter = fullOuterJoinOf(s"SELECT * FROM $join")
      val keys = members(fullOuter.outputPartitioning).map {
        case h: HashPartitioningLike => h.expressions.head.children.toSet
      }
      assert(keys.distinct.size == 1)
      assert(keys.head.size == 2)
      assert(keys.head.exists(_.semanticEquals(fullOuter.leftKeys.head)))
      assert(keys.head.exists(_.semanticEquals(fullOuter.rightKeys.head)))
    }
  }

  test("every sound member pair is reported") {
    // The inner join reports Hash(ak) or Hash(bk), and with duplicated join keys both pair with
    // Hash(ck). Each coalesced claim holds on every row, since the inner join makes ak = bk.
    val base =
      """SELECT * FROM (SELECT a.k AS ak, b.k AS bk FROM a JOIN b ON a.k = b.k) x
        |FULL OUTER JOIN (SELECT k AS ck FROM c) y
        |ON x.ak = y.ck AND x.bk = y.ck""".stripMargin
    val coPartition = SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false"
    Seq("coalesce(ak, ck)", "coalesce(bk, ck)").foreach { merged =>
      val query = s"SELECT $merged AS g, count(*) FROM ($base) GROUP BY $merged"
      assert(compare(query, coPartition) == 3, merged)
    }
    // Two sound pairs, each in its two uniform orders.
    assert(members(fullOuterJoinOf(base, coPartition).outputPartitioning).size == 4)
  }

  test("GROUP BY one side's key still shuffles") {
    val query = "SELECT a.k, count(*) FROM a FULL OUTER JOIN b ON a.k = b.k GROUP BY a.k"
    assert(compare(query) == 3)
  }

  test("null-aware children give a null-aware output") {
    val spread = SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "true"
    // Spread NULL-keyed rows rule out a strict clustering, so the aggregate shuffles again ...
    // A split NULL group would give the answer two NULL-keyed rows.
    val grouped = usingGroupBy
    assert(compare(grouped, spread) == 3)
    // ... while a chained FULL OUTER join, which tolerates spread NULL keys, does not.
    val chained = "SELECT * FROM a FULL OUTER JOIN b USING (k) FULL OUTER JOIN c USING (k)"
    assert(compare(chained, spread) == 3)

    assert(members(fullOuterJoinOf(grouped, spread).outputPartitioning)
      .forall(_.isInstanceOf[NullAwareHashPartitioning]))
  }

  test("a strict hash side next to a null-aware side gives a null-aware output") {
    val spread = SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "true"
    mixedJoins.foreach { case (join, merged) =>
      // A chained FULL OUTER join tolerates spread NULL keys, so it reuses the null-aware output.
      assert(compare(s"SELECT * FROM $join FULL OUTER JOIN c ON $merged = c.k", spread) == 3)
      val fullOuter = fullOuterJoinOf(s"SELECT * FROM $join", spread)
      val sides = Seq(fullOuter.left, fullOuter.right).map(_.outputPartitioning)
      assert(sides.count(_.isInstanceOf[NullAwareHashPartitioning]) == 1, join)
      assert(sides.count(_.isInstanceOf[HashPartitioning]) == 1, join)
      assert(members(fullOuter.outputPartitioning)
        .forall(_.isInstanceOf[NullAwareHashPartitioning]), join)
    }
  }

  test("a key that is not NULL on a NULL-padded row keeps the output partitioning unknown") {
    // `f` is 0 on a NULL-padded row, not NULL, yet nullable, so the optimizer keeps the
    // COALESCE below as written. The unmatched `y` row with key 5 sits on hash(5) but its
    // coalesced key is f(NULL) = 0, the key of the matched rows on hash(0). Claiming the
    // coalesced key would split group 0 across two partitions.
    assert(partitionOf(0L) != partitionOf(5L))

    def f(k: String): String = s"CASE WHEN $k IS NULL THEN 0 WHEN $k = 99 THEN NULL ELSE $k END"
    withTempView("x", "y") {
      spark.range(0, 2).selectExpr("CAST(IF(id = 0, 0, NULL) AS BIGINT) AS k")
        .createOrReplaceTempView("x")
      spark.range(0, 2).selectExpr("CAST(IF(id = 0, 5, NULL) AS BIGINT) AS k")
        .createOrReplaceTempView("y")
      val key = s"coalesce(${f("x.k")}, ${f("y.k")})"
      val query =
        s"""SELECT $key AS key, count(*)
           |FROM x FULL OUTER JOIN y ON ${f("x.k")} = ${f("y.k")}
           |GROUP BY $key""".stripMargin
      assert(compare(query) == 3)
      withSQLConf(baseConfs: _*) {
        val df = sql(query)
        assert(firstFullOuterJoin(df).outputPartitioning.isInstanceOf[UnknownPartitioning])
        checkAnswer(df, Row(0L, 3L))
      }
    }
  }

  test("a key that fails the guard on one side keeps the output partitioning unknown") {
    // `coalesce(k, 0)` is 0 on a NULL-padded row. With the other side's key first, the merged key
    // below is 0 on an unmatched row of that side whose own key is NULL, which sits on
    // hash(NULL) rather than hash(0).
    assert(partitionOf(0L) != partitionOf(null))

    withTempView("x", "y") {
      spark.range(0, 2).selectExpr("CAST(IF(id = 0, 0, NULL) AS BIGINT) AS k")
        .createOrReplaceTempView("x")
      spark.range(0, 2).selectExpr("CAST(IF(id = 0, 0, NULL) AS BIGINT) AS k")
        .createOrReplaceTempView("y")
      Seq(
        "x.k = coalesce(y.k, 0)" -> "coalesce(x.k, coalesce(y.k, 0))",
        "coalesce(x.k, 0) = y.k" -> "coalesce(y.k, coalesce(x.k, 0))").foreach {
        case (condition, merged) =>
          val join = s"x FULL OUTER JOIN y ON $condition"
          assert(compare(s"SELECT $merged AS g, count(*) FROM $join GROUP BY 1") == 3,
            condition)
          assert(fullOuterJoinOf(s"SELECT * FROM $join").outputPartitioning
            .isInstanceOf[UnknownPartitioning], condition)
      }
    }
  }

  test("one key pair failing the guard keeps the output partitioning unknown") {
    val join = "a FULL OUTER JOIN b ON a.k = b.k AND a.k2 = coalesce(b.k2, 0)"
    val query =
      s"""SELECT coalesce(a.k, b.k) AS g, coalesce(a.k2, coalesce(b.k2, 0)) AS g2, count(*)
         |FROM $join GROUP BY 1, 2""".stripMargin
    assert(compare(query) == 3)
    assert(fullOuterJoinOf(s"SELECT * FROM $join").outputPartitioning
      .isInstanceOf[UnknownPartitioning])
  }

  test("changing spreadNullJoinKeys after the plan is prepared keeps its answer") {
    val spread = SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key
    // Each leg pairs a strict hash side with a null-aware one, which only spreading allows. The
    // union of the legs is partitioning-aware, and the join above it does not shuffle it, so both
    // rely on the copies of the legs made at execution keeping their claim.
    val (join, merged) = mixedJoins.head
    val leg = s"SELECT $merged AS k, x.cnt FROM $join"
    val query =
      s"""SELECT u.k, u.cnt, c.vc FROM ($leg UNION ALL $leg) u
         |FULL OUTER JOIN c ON u.k = c.k""".stripMargin
    assert(compare(query, spread -> "true") == 3)
    val expected = singlePartitionAnswer(query, spread -> "true")
    Seq(Nil, aqeCoalescing, Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")).foreach {
      confs =>
        withSQLConf(baseConfs ++ confs :+ (spread -> "true"): _*) {
          checkAnswer(sql(query), expected)
          val df = sql(query)
          df.queryExecution.executedPlan
          withSQLConf(spread -> "false") {
            checkAnswer(df, expected)
          }
        }
    }
  }

  test("a checkpointed join output keeps the claim on nullable keys") {
    // `ak` and `bk` are not nullable below the join. The claim's keys are nullable, as in the
    // join's output, so the optimizer does not simplify the recorded `coalesce(ak, bk)` to `ak`,
    // which is NULL on the rows that pad the left side and was not placed by it. A key over an
    // attribute, such as `ak + 1`, takes its nullability from that attribute, so every attribute
    // in the key has to be nullable.
    withSQLConf(baseConfs: _*) {
      val left = spark.range(0, 100).selectExpr("id AS ak")
      val right = spark.range(50, 150).selectExpr("id AS bk")
      Seq(0, 1).foreach { offset =>
        def key(c: String): Column = if (offset == 0) col(c) else col(c) + offset
        val checkpointed =
          left.join(right, key("ak") === key("bk"), "full_outer").localCheckpoint()

        val byKey = checkpointed.groupBy(key("ak")).count()
        checkAnswer(byKey,
          (0L until 100L).map(v => Row(v + offset, 1L)) :+ Row(null, 50L))
        assert(numShuffles(byKey.queryExecution.executedPlan) == 1, offset)

        val byMergedKey = checkpointed.groupBy(coalesce(key("ak"), key("bk"))).count()
        checkAnswer(byMergedKey, (0L until 150L).map(v => Row(v + offset, 1L)))
        assert(numShuffles(byMergedKey.queryExecution.executedPlan) == 0, offset)
      }
    }
  }

  test("a null-safe equality keeps the output partitioning unknown") {
    // `a.k <=> b.k` plans as the keys (coalesce(k, 0), isnull(k)), which are 0 and true on a
    // NULL-padded row, so the coalesced key of an unmatched row is not its own key.
    val query =
      "SELECT coalesce(a.k, b.k), count(*) FROM a FULL OUTER JOIN b ON a.k <=> b.k GROUP BY 1"
    assert(compare(query) == 3)
    assert(fullOuterJoinOf(query).outputPartitioning.isInstanceOf[UnknownPartitioning])
  }

  test("a normalized floating-point key keeps the output partitioning unknown") {
    // The planner wraps a floating-point key in `knownfloatingpointnormalized`, which is not
    // null-intolerant, so the guard falls back.
    withTempView("fa", "fb") {
      sql("SELECT * FROM VALUES (0.0D), (-0.0D), (CAST('NaN' AS DOUBLE)), (1.5D), (NULL) AS t(d)")
        .createOrReplaceTempView("fa")
      sql("SELECT * FROM VALUES (-0.0D), (CAST('NaN' AS DOUBLE)), (2.5D), (NULL) AS t(d)")
        .createOrReplaceTempView("fb")
      val query = "SELECT d, count(*) FROM fa FULL OUTER JOIN fb USING (d) GROUP BY d"
      assert(compare(query) == 3)
      assert(fullOuterJoinOf(query).outputPartitioning.isInstanceOf[UnknownPartitioning])
    }
  }

  test("AQE: a strict hash side next to a null-aware side gives a coalesced null-aware output") {
    val confs = aqeCoalescing :+ (SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "true")
    val (join, merged) = mixedJoins.head
    assert(compare(s"SELECT * FROM $join FULL OUTER JOIN c ON $merged = c.k", confs: _*) == 3)
    withSQLConf(baseConfs ++ confs: _*) {
      val df = sql(s"SELECT * FROM $join FULL OUTER JOIN c ON $merged = c.k")
      df.collect()
      assertCoalescedToSeveralPartitions(df.queryExecution.executedPlan)
      // The lower join, over the strict and the null-aware side.
      val fullOuter = fullOuterJoins(df.queryExecution.executedPlan).last
      assert(fullOuter.left.outputPartitioning.isInstanceOf[CoalescedHashPartitioning])
      assert(fullOuter.right.outputPartitioning.isInstanceOf[CoalescedNullAwareHashPartitioning])
      assert(members(fullOuter.outputPartitioning).forall {
        case CoalescedNullAwareHashPartitioning(
            NullAwareHashPartitioning(_, 10), _) => true
        case _ => false
      })
    }
  }

  test("a null-intolerant key over an attribute keeps the claim") {
    withTempView("sa", "sb") {
      Seq("a" -> "va", "b" -> "vb").foreach { case (t, v) =>
        sql(s"SELECT named_struct('f', k) AS s, array(k) AS arr, k, $v FROM $t")
          .createOrReplaceTempView(s"s$t")
      }
      Seq("k + 1", "s.f", "arr[0]").foreach { key =>
        val merged = s"coalesce(sa.$key, sb.$key)"
        val query =
          s"""SELECT $merged AS key, count(*), sum(va), sum(vb)
             |FROM sa FULL OUTER JOIN sb ON sa.$key = sb.$key
             |GROUP BY $merged""".stripMargin
        assert(compare(query) == 2, key)
        assert(members(fullOuterJoinOf(query).outputPartitioning)
          .forall(_.isInstanceOf[HashPartitioning]), key)
      }
    }
  }

  test("FULL OUTER keyed partitioning preserves the layout and makes merged keys nullable") {
    val left = keyedLayout(keyedLeft)
    val right = keyedLayout(keyedRight)
    Seq(HASH_ROUTING, ROUTING_LOST).foreach { origin =>
      Seq(
        left.withLayout(_.copy(isCollapsed = true, unknownKeysOrigin = Some(origin))) -> right,
        left -> right.withLayout(_.copy(isCollapsed = true, unknownKeysOrigin = Some(origin))))
        .foreach { case (l, r) =>
          val ps = PartitioningCollection.flatten(keyedJoin(l, r).outputPartitioning)
            .map(_.asInstanceOf[KeyedPartitioning])
          val nl = keyedLeft.withNullability(true)
          val nr = keyedRight.withNullability(true)
          assert(ps.map(_.expressions) ==
            Seq(Seq(Coalesce(Seq(nl, nr))), Seq(Coalesce(Seq(nr, nl)))))
          assert(ps.forall(_.layout eq ps.head.layout))
          assert(ps.forall(p => p.partitionKeys == left.partitionKeys &&
            p.keyDataTypes == left.keyDataTypes && p.numPartitions == 2 && p.isGrouped &&
            p.isCollapsed && p.unknownKeysOrigin.contains(origin) && p.ungroupingOrigin.isEmpty))
        }
    }
  }

  test("FULL OUTER rejects incompatible routing of undeclared keys") {
    val left = keyedLayout(keyedLeft).withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    val right = keyedLayout(keyedRight).withLayout(_.copy(unknownKeysOrigin = Some(ROUTING_LOST)))
    assert(keyedJoin(left, right).outputPartitioning == UnknownPartitioning(2))
  }

  test("FULL OUTER keyed partitioning coalesces transform arguments, not transform results") {
    // Both arguments have the same type, so the merged key keeps the left transform's
    // interpretation mode even when the right transform has a different storedKey flag.
    Seq(false, true).foreach { storedKey =>
      val left = TransformExpression(
        BucketFunction, Seq(keyedLeft), Some(4), storedKey = storedKey)
      val right = TransformExpression(
        BucketFunction, Seq(keyedRight), Some(4), storedKey = !storedKey)
      val ps = PartitioningCollection.flatten(keyedJoin(
        KeyedPartitioning(Seq(left), Seq(InternalRow(1), InternalRow(2))),
        KeyedPartitioning(Seq(right), Seq(InternalRow(1), InternalRow(2)))).outputPartitioning)
        .map(_.asInstanceOf[KeyedPartitioning])
      val nl = keyedLeft.withNullability(true)
      val nr = keyedRight.withNullability(true)
      assert(ps.map(_.expressions) == Seq(
        Seq(left.copy(children = Seq(Coalesce(Seq(nl, nr))))),
        Seq(left.copy(children = Seq(Coalesce(Seq(nr, nl)))))))
    }
  }

  test("FULL OUTER keyed partitioning rejects transforms used as join keys") {
    val left = TransformExpression(BucketFunction, Seq(keyedLeft), Some(4))
    val right = TransformExpression(BucketFunction, Seq(keyedRight), Some(6))
    val keys = Seq(InternalRow(1), InternalRow(3))
    // Joining on bucket values leaves two unmatched rows for input 9, one in bucket 1
    // and one in bucket 3. Grouping by the coalesced input must bring them together.
    val join = keyedJoin(KeyedPartitioning(Seq(left), keys), KeyedPartitioning(Seq(right), keys))
      .copy(leftKeys = Seq(left), rightKeys = Seq(right))
    assert(join.outputPartitioning == UnknownPartitioning(2))
  }

  test("FULL OUTER keyed partitioning pairs every compatible collection member") {
    val alias = keyedLeft.newInstance()
    val left = PartitioningCollection.fromPartitionings(
      Seq(keyedLayout(keyedLeft), keyedLayout(alias)))
    val ps = PartitioningCollection.flatten(keyedJoin(left, keyedLayout(keyedRight),
      Seq(keyedLeft, alias), Seq(keyedRight, keyedRight)).outputPartitioning)
      .map(_.asInstanceOf[KeyedPartitioning])
    assert(ps.size == 4)
    assert(ps.map(_.expressions).distinct.size == 4)
    assert(ps.forall(_.layout eq ps.head.layout))
  }

  test("FULL OUTER rejects matching layouts on different join key positions") {
    // The partition columns have the same declared values but are not equated by the join.
    val join = keyedJoin(keyedLayout(keyedLeft), keyedLayout(keyedRight),
      Seq(keyedLeft, keyedLeft.newInstance()), Seq(keyedRight.newInstance(), keyedRight))
    assert(join.outputPartitioning == UnknownPartitioning(2))
  }

  test("FULL OUTER keyed partitioning compares actual key order without regrouping") {
    // createShuffleSpec would sort the reversed keys under this config, hiding the mismatch.
    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val left = keyedLayout(keyedLeft)
      val right = keyedLayout(keyedRight)
      Seq(
        right.withLayout(l => l.copy(partitionKeys = l.partitionKeys.reverse)),
        KeyedPartitioning(Seq(keyedRight), Seq(InternalRow(1L), InternalRow(3L))),
        KeyedPartitioning(Seq(keyedRight), Seq(InternalRow(1L))))
        .foreach { r =>
          assert(keyedJoin(left, r).outputPartitioning == UnknownPartitioning(2))
        }
    }
  }

  test("FULL OUTER keyed partitioning rejects split and ungrouped layouts") {
    val keys = Seq(InternalRow(1L), InternalRow(1L))
    val left = KeyedPartitioning(Seq(keyedLeft), keys)
    val right = KeyedPartitioning(Seq(keyedRight), keys)
    Seq(
      left -> right,
      left.withLayout(_.copy(ungroupingOrigin = Some(SPLIT_FOR_JOIN))) ->
        right.withLayout(_.copy(ungroupingOrigin = Some(REPLICATED_FOR_JOIN))))
      .foreach { case (l, r) =>
        assert(keyedJoin(l, r).outputPartitioning == UnknownPartitioning(2))
      }
  }

  test("FULL OUTER keyed partitioning rejects unsupported expression shapes and transforms") {
    val left = TransformExpression(BucketFunction, Seq(keyedLeft), Some(4))
    val right = TransformExpression(BucketFunction, Seq(keyedRight), Some(4))
    val reducedLeft = left.copy(reducedWith = Some(right.copy(numBucketsOpt = Some(6)).functionId))
    val reducedRight = right.copy(numBucketsOpt = Some(6), reducedWith = Some(left.functionId))
    val keys = Seq(InternalRow(1), InternalRow(2))
    Seq(
      left -> right.copy(numBucketsOpt = Some(8)),
      reducedLeft -> reducedRight,
      left.copy(children = Seq(Add(keyedLeft, Literal(1L)))) ->
        right.copy(children = Seq(Add(keyedRight, Literal(1L)))),
      left.copy(children = Seq(keyedLeft, keyedLeft)) ->
        right.copy(children = Seq(keyedRight, keyedRight)))
      .foreach { case (l, r) =>
        assert(keyedJoin(KeyedPartitioning(Seq(l), keys), KeyedPartitioning(Seq(r), keys))
          .outputPartitioning == UnknownPartitioning(2))
      }
    assert(keyedJoin(keyedLayout(keyedLeft.newInstance()), keyedLayout(keyedRight))
      .outputPartitioning == UnknownPartitioning(2))
    assert(keyedJoin(
      KeyedPartitioning(Seq(Add(keyedLeft, Literal(1L))), Seq(InternalRow(1L), InternalRow(2L))),
      KeyedPartitioning(Seq(Add(keyedRight, Literal(1L))), Seq(InternalRow(1L), InternalRow(2L))))
      .outputPartitioning == UnknownPartitioning(2))
  }

  private val keyedLeft = AttributeReference("leftKey", LongType, nullable = false)()
  private val keyedRight = AttributeReference("rightKey", LongType, nullable = false)()

  private def keyedLayout(key: Attribute): KeyedPartitioning =
    KeyedPartitioning(Seq(key), Seq(InternalRow(1L), InternalRow(2L)))

  private def keyedJoin(
      left: Partitioning,
      right: Partitioning,
      leftKeys: Seq[Attribute] = Seq(keyedLeft),
      rightKeys: Seq[Attribute] = Seq(keyedRight)): SortMergeJoinExec = {

    // Empty scans let us exercise the real join's metadata guards with layouts the planner would
    // normally repair before execution, such as mismatched key orders and ungrouped inputs.
    val rows = spark.sparkContext.emptyRDD[InternalRow]
    SortMergeJoinExec(leftKeys, rightKeys, FullOuter, None,
      RDDScanExec(leftKeys.distinct, rows, "left", left),
      RDDScanExec(rightKeys.distinct, rows, "right", right))
  }
}
