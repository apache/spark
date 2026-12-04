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


package org.apache.spark.sql.execution

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * A plan answers from the confs its output partitioning was planned against, even if they change
 * between preparing and executing it.
 */
class PartitioningConfSnapshotSuite extends QueryTest with SharedSparkSession {

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.range(0, 30)
      .selectExpr("IF(id % 7 = 0, NULL, id % 10) AS k", "id AS va")
      .createOrReplaceTempView("a")
    spark.range(0, 30)
      .selectExpr("IF(id % 5 = 0, NULL, id % 10 + 5) AS k", "id AS vb")
      .createOrReplaceTempView("b")
    spark.range(0, 30)
      .selectExpr("IF(id % 4 = 0, NULL, id % 10 + 8) AS k", "id AS vc")
      .createOrReplaceTempView("c")
  }

  override def afterAll(): Unit = {
    try {
      Seq("a", "b", "c").foreach(spark.catalog.dropTempView)
    } finally {
      super.afterAll()
    }
  }

  /** Prepares `query`, sets `conf` to `value`, then checks the rows against a fresh run. */
  private def checkAfterChange(query: String, conf: String, value: String): Unit = {
    val expected = sql(query).collect().toSeq
    val df = sql(query)
    df.queryExecution.executedPlan
    withSQLConf(conf -> value) {
      checkAnswer(df, expected)
    }
  }

  private val usingUnion =
    """SELECT k, count(*) FROM (
      |  SELECT k FROM a JOIN b USING (k) UNION ALL
      |  SELECT k FROM b JOIN c USING (k)) GROUP BY k""".stripMargin

  private val broadcastUnion =
    """SELECT k, count(*) FROM (
      |  SELECT /*+ BROADCAST(b) */ b.k FROM (SELECT k FROM a GROUP BY k) x JOIN b ON x.k = b.k
      |  UNION ALL
      |  SELECT /*+ BROADCAST(c) */ c.k FROM (SELECT k FROM b GROUP BY k) y JOIN c ON y.k = c.k
      |) GROUP BY k""".stripMargin

  Seq(true, false).foreach { aqe =>
    val confs = Seq(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "5")

    test(s"expressionProjectionCandidateLimit changed after preparation, AQE $aqe") {
      withSQLConf(confs: _*) {
        checkAfterChange(usingUnion, SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT.key, "0")
      }
    }

    test(s"broadcastHashJoin.outputPartitioningExpandLimit changed after preparation, AQE $aqe") {
      withSQLConf(confs: _*) {
        checkAfterChange(broadcastUnion,
          SQLConf.BROADCAST_HASH_JOIN_OUTPUT_PARTITIONING_EXPAND_LIMIT.key, "0")
      }
    }
  }
}
