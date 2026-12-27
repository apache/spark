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

package org.apache.spark.sql.catalyst.analysis

import java.util.Locale

import org.apache.logging.log4j.Level

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, Expression, Literal, SortOrder}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.IntegerType

class ResolveHintsSuite extends AnalysisTest {
  import org.apache.spark.sql.catalyst.analysis.TestRelations._

  test("invalid hints should be ignored") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("some_random_hint_that_does_not_exist", Seq("TaBlE"), table("TaBlE")),
      testRelation,
      caseSensitive = false)
  }

  test("case-sensitive or insensitive parameters") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("TaBlE"), table("TaBlE")),
      ResolvedHint(testRelation, HintInfo(strategy = Some(BROADCAST))),
      caseSensitive = false)

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("table"), table("TaBlE")),
      ResolvedHint(testRelation, HintInfo(strategy = Some(BROADCAST))),
      caseSensitive = false)

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("TaBlE"), table("TaBlE")),
      ResolvedHint(testRelation, HintInfo(strategy = Some(BROADCAST))),
      caseSensitive = true)

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("table"), table("TaBlE")),
      testRelation,
      caseSensitive = true)
  }

  test("join strategy hints accept only relation names") {
    Seq("BROADCAST", "merge").foreach { hintName =>
      assertAnalysisErrorCondition(
        UnresolvedHint(hintName, Seq(Literal(1)), table("TaBlE")),
        expectedErrorCondition = "INVALID_HINT_PARAMETER.JOIN_STRATEGY_RELATION",
        expectedMessageParameters = Map(
          "hintName" -> hintName.toUpperCase(Locale.ROOT),
          "parameter" -> "\"1\""))
    }
  }

  test("multiple broadcast hint aliases") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("table", "table2"), table("table").join(table("table2"))),
      Join(ResolvedHint(testRelation, HintInfo(strategy = Some(BROADCAST))),
        ResolvedHint(testRelation2, HintInfo(strategy = Some(BROADCAST))),
        Inner, None, JoinHint.NONE),
      caseSensitive = false)
  }

  test("do not traverse past existing broadcast hints") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("table"),
        ResolvedHint(table("table").where($"a" > 1), HintInfo(strategy = Some(BROADCAST)))),
      ResolvedHint(testRelation.where($"a" > 1), HintInfo(strategy = Some(BROADCAST))).analyze,
      caseSensitive = false)
  }

  test("merge into an existing hint directly over the matched relation") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MERGE", Seq("table"),
        ResolvedHint(table("table"), HintInfo(strategy = Some(BROADCAST)))),
      ResolvedHint(testRelation, HintInfo(strategy = Some(SHUFFLE_MERGE))),
      caseSensitive = false)
  }

  test("should work for subqueries") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("tableAlias"), table("table").as("tableAlias")),
      ResolvedHint(testRelation, HintInfo(strategy = Some(BROADCAST))),
      caseSensitive = false)

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("tableAlias"), table("table").subquery("tableAlias")),
      ResolvedHint(testRelation, HintInfo(strategy = Some(BROADCAST))),
      caseSensitive = false)

    // Negative case: if the alias doesn't match, don't match the original table name.
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("table"), table("table").as("tableAlias")),
      testRelation,
      caseSensitive = false)
  }

  test("do not traverse past subquery alias") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("MAPJOIN", Seq("table"), table("table").where($"a" > 1)
        .subquery("tableAlias")),
      testRelation.where($"a" > 1).analyze,
      caseSensitive = false)
  }

  test("should work for CTE") {
    checkAnalysisWithoutViewWrapper(
      CatalystSqlParser.parsePlan(
        """
          |WITH ctetable AS (SELECT * FROM table WHERE a > 1)
          |SELECT /*+ BROADCAST(ctetable) */ * FROM ctetable
        """.stripMargin
      ),
      ResolvedHint(testRelation.where($"a" > 1).select($"a"), HintInfo(strategy = Some(BROADCAST)))
        .select($"a").analyze,
      caseSensitive = false,
      inlineCTE = true)
  }

  test("should not traverse down CTE") {
    checkAnalysisWithoutViewWrapper(
      CatalystSqlParser.parsePlan(
        """
          |WITH ctetable AS (SELECT * FROM table WHERE a > 1)
          |SELECT /*+ BROADCAST(table) */ * FROM ctetable
        """.stripMargin
      ),
      testRelation.where($"a" > 1).select($"a").select($"a").analyze,
      caseSensitive = false,
      inlineCTE = true)
  }

  test("coalesce and repartition hint") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("COALESCE", Seq(Literal(10)), table("TaBlE")),
      Repartition(numPartitions = 10, shuffle = false, child = testRelation))
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("coalesce", Seq(Literal(20)), table("TaBlE")),
      Repartition(numPartitions = 20, shuffle = false, child = testRelation))
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("coalesce", Seq(Literal(20.toByte)), table("TaBlE")),
      Repartition(numPartitions = 20, shuffle = false, child = testRelation))
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("REPARTITION", Seq(Literal(100)), table("TaBlE")),
      Repartition(numPartitions = 100, shuffle = true, child = testRelation))
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("RePARTITion", Seq(Literal(200)), table("TaBlE")),
      Repartition(numPartitions = 200, shuffle = true, child = testRelation))
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("REPARTITION", Seq(Literal(100.toShort)), table("TaBlE")),
      Repartition(numPartitions = 100, shuffle = true, child = testRelation))

    assertAnalysisErrorCondition(
      UnresolvedHint("REPARTITION", Seq(Literal(1.5)), table("TaBlE")),
      expectedErrorCondition = "INVALID_HINT_PARAMETER.PARTITIONING_EXPRESSION",
      expectedMessageParameters = Map("hintName" -> "REPARTITION", "parameters" -> "\"1.5\""))

    Seq(Seq.empty, Seq(Literal(10), Literal(false)), Seq(Literal(1.0))).foreach { parameters =>
      assertAnalysisErrorCondition(
        UnresolvedHint("COALESCE", parameters, table("TaBlE")),
        expectedErrorCondition = "INVALID_HINT_PARAMETER.COALESCE_PARTITION_NUMBER",
        expectedMessageParameters = Map("hintName" -> "COALESCE"))
    }

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("RePartition", Seq(Literal(10), UnresolvedAttribute("a")), table("TaBlE")),
      RepartitionByExpression(Seq(AttributeReference("a", IntegerType)()), testRelation, 10))

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("REPARTITION", Seq(Literal(10), UnresolvedAttribute("a")), table("TaBlE")),
      RepartitionByExpression(Seq(AttributeReference("a", IntegerType)()), testRelation, 10))

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("REPARTITION", Seq(UnresolvedAttribute("a")), table("TaBlE")),
      RepartitionByExpression(
        Seq(AttributeReference("a", IntegerType)()), testRelation, None))

    val e = intercept[AnalysisException] {
      checkAnalysis(
        UnresolvedHint("REPARTITION",
          Seq(SortOrder(AttributeReference("a", IntegerType)(), Ascending)),
          table("TaBlE")),
        RepartitionByExpression(
          Seq(SortOrder(AttributeReference("a", IntegerType)(), Ascending)), testRelation, 10)
      )
    }
    e.getMessage.contains("For range partitioning use REPARTITION_BY_RANGE instead")

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint(
        "REPARTITION_BY_RANGE", Seq(Literal(10), UnresolvedAttribute("a")), table("TaBlE")),
      RepartitionByExpression(
        Seq(SortOrder(AttributeReference("a", IntegerType)(), Ascending)), testRelation, 10))

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint(
        "REPARTITION_BY_RANGE", Seq(UnresolvedAttribute("a")), table("TaBlE")),
      RepartitionByExpression(
        Seq(SortOrder(AttributeReference("a", IntegerType)(), Ascending)),
        testRelation, None))

    def assertInvalidPartitioningExpressions(
        hintName: String, parameters: Seq[Expression], invalidParameters: String): Unit = {
      assertAnalysisErrorCondition(
        UnresolvedHint(hintName, parameters, table("TaBlE")),
        expectedErrorCondition = "INVALID_HINT_PARAMETER.PARTITIONING_EXPRESSION",
        expectedMessageParameters = Map("hintName" -> hintName, "parameters" -> invalidParameters))
    }

    assertInvalidPartitioningExpressions("REPARTITION", Seq(Literal(true)), "\"true\"")
    assertInvalidPartitioningExpressions(
      "REPARTITION", Seq(Literal(1.0), AttributeReference("a", IntegerType)()), "\"1.0\", \"a\"")
    assertInvalidPartitioningExpressions(
      "REPARTITION_BY_RANGE",
      Seq(Literal(1.0), AttributeReference("a", IntegerType)()),
      "\"1.0\", \"a\"")
    assertInvalidPartitioningExpressions(
      "REPARTITION_BY_RANGE", Seq(Literal(10), Literal(10)), "\"10\"")
    assertInvalidPartitioningExpressions(
      "REPARTITION_BY_RANGE", Seq(Literal(10), Literal(10), UnresolvedAttribute("a")), "\"10\"")
  }

  test("log warnings for invalid hints") {
    val logAppender = new LogAppender("invalid hints")
    withLogAppender(logAppender) {
      checkAnalysisWithoutViewWrapper(
        UnresolvedHint("unknown_hint", Seq("TaBlE"), table("TaBlE")),
        testRelation,
        caseSensitive = false)
    }
    assert(logAppender.loggingEvents.exists(
      e => e.getLevel == Level.WARN &&
        e.getMessage.getFormattedMessage.contains("Unrecognized hint: unknown_hint")))
  }

  test("SPARK-30003: Do not throw stack overflow exception in non-root unknown hint resolution") {
    checkAnalysisWithoutViewWrapper(
      Project(testRelation.output, UnresolvedHint("unknown_hint", Seq("TaBlE"), table("TaBlE"))),
      Project(testRelation.output, testRelation),
      caseSensitive = false)
  }

  test("Supports multi-part table names for join strategy hint resolution") {
    Seq(("MAPJOIN", BROADCAST),
        ("MERGEJOIN", SHUFFLE_MERGE),
        ("SHUFFLE_HASH", SHUFFLE_HASH),
        ("SHUFFLE_REPLICATE_NL", SHUFFLE_REPLICATE_NL)).foreach { case (hintName, st) =>
      // local temp table (single-part identifier case)
      checkAnalysisWithoutViewWrapper(
        UnresolvedHint(hintName, Seq("table", "table2"),
          table("TaBlE").join(table("TaBlE2"))),
        Join(
          ResolvedHint(testRelation, HintInfo(strategy = Some(st))),
          ResolvedHint(testRelation2, HintInfo(strategy = Some(st))),
          Inner,
          None,
          JoinHint.NONE),
        caseSensitive = false)

      checkAnalysisWithoutViewWrapper(
        UnresolvedHint(hintName, Seq("TaBlE", "table2"),
          table("TaBlE").join(table("TaBlE2"))),
        Join(
          ResolvedHint(testRelation, HintInfo(strategy = Some(st))),
          testRelation2,
          Inner,
          None,
          JoinHint.NONE),
        caseSensitive = true)

      // global temp table (multi-part identifier case)
      checkAnalysisWithoutViewWrapper(
        UnresolvedHint(hintName, Seq("GlOBal_TeMP.table4", "table5"),
          table("global_temp", "table4").join(table("global_temp", "table5"))),
        Join(
          ResolvedHint(testRelation4, HintInfo(strategy = Some(st))),
          ResolvedHint(testRelation5, HintInfo(strategy = Some(st))),
          Inner,
          None,
          JoinHint.NONE),
        caseSensitive = false)

      checkAnalysisWithoutViewWrapper(
        UnresolvedHint(hintName, Seq("global_temp.TaBlE4", "table5"),
          table("global_temp", "TaBlE4").join(table("global_temp", "TaBlE5"))),
        Join(
          ResolvedHint(testRelation4, HintInfo(strategy = Some(st))),
          testRelation5,
          Inner,
          None,
          JoinHint.NONE),
        caseSensitive = true)
    }
  }

  test("SPARK-35786: Support optimize rebalance by expression in AQE") {
    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("REBALANCE", Seq(UnresolvedAttribute("a")), table("TaBlE")),
      RebalancePartitions(Seq(AttributeReference("a", IntegerType)()), testRelation))

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("REBALANCE", Seq(1, UnresolvedAttribute("a")), table("TaBlE")),
      RebalancePartitions(Seq(AttributeReference("a", IntegerType)()), testRelation, Some(1)))

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("REBALANCE", Seq(Literal(1), UnresolvedAttribute("a")), table("TaBlE")),
      RebalancePartitions(Seq(AttributeReference("a", IntegerType)()), testRelation, Some(1)))

    checkAnalysisWithoutViewWrapper(
      UnresolvedHint("REBALANCE", Seq.empty, table("TaBlE")),
      RebalancePartitions(Seq.empty, testRelation))

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      checkAnalysisWithoutViewWrapper(
        UnresolvedHint("REBALANCE", Seq(UnresolvedAttribute("a")), table("TaBlE")),
        testRelation)

      checkAnalysisWithoutViewWrapper(
        UnresolvedHint("REBALANCE", Seq(1, UnresolvedAttribute("a")), table("TaBlE")),
        testRelation)

      checkAnalysisWithoutViewWrapper(
        UnresolvedHint("REBALANCE", Seq(Literal(1), UnresolvedAttribute("a")), table("TaBlE")),
        testRelation)

      checkAnalysisWithoutViewWrapper(
        UnresolvedHint("REBALANCE", Seq.empty, table("TaBlE")),
        testRelation)

      checkAnalysisWithoutViewWrapper(
        UnresolvedHint("REBALANCE", 1 :: Nil, table("TaBlE")),
        testRelation)
    }

    assertAnalysisErrorCondition(
      UnresolvedHint("REBALANCE", Seq(Literal(1), Literal(1)), table("TaBlE")),
      expectedErrorCondition = "INVALID_HINT_PARAMETER.PARTITIONING_EXPRESSION",
      expectedMessageParameters = Map("hintName" -> "REBALANCE", "parameters" -> "\"1\""))

    assertAnalysisErrorCondition(
      UnresolvedHint("REBALANCE", Seq(1, Literal(1)), table("TaBlE")),
      expectedErrorCondition = "INVALID_HINT_PARAMETER.PARTITIONING_EXPRESSION",
      expectedMessageParameters = Map("hintName" -> "REBALANCE", "parameters" -> "\"1\""))

    assertAnalysisErrorCondition(
      UnresolvedHint("REBALANCE", Seq(1, Literal(Array[Byte](0, 1, 3))), table("TaBlE")),
      expectedErrorCondition = "INVALID_HINT_PARAMETER.PARTITIONING_EXPRESSION",
      expectedMessageParameters = Map("hintName" -> "REBALANCE", "parameters" -> "\"X'000103'\""))
  }

  test("SPARK-38410: Support specify initial partition number for rebalance") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3") {
      Seq(
        Nil -> 3,
        Seq(Literal(1)) -> 1,
        Seq(UnresolvedAttribute("a")) -> 3,
        Seq(Literal(1), UnresolvedAttribute("a")) -> 1).foreach { case (param, numberPartitions) =>
        assert(UnresolvedHint("REBALANCE", param, testRelation).analyze
          .asInstanceOf[RebalancePartitions].partitioning.numPartitions == numberPartitions)
      }
    }
  }

  test("SPARK-57993: Support specify advisory partition size for rebalance") {
    withSQLConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "1024") {
      Seq(
        Seq(Literal(2048)) -> Some(2048L),
        Seq(Literal(4096L)) -> Some(4096L),
        Seq(Literal("2k")) -> Some(2048L),
        Seq(Literal("4k")) -> Some(4096L),
        Seq(Literal("2k"), Literal("a")) -> Some(2048L)).foreach {
        case (param, advisoryPartitionSize) =>
          assert(
            UnresolvedHint("REBALANCE_BY_SIZE", param, testRelation).analyze
              .asInstanceOf[RebalancePartitions]
              .optAdvisoryPartitionSize == advisoryPartitionSize)
      }

      // invalid parameters for REBALANCE_BY_SIZE hint
      Seq(
        Seq(Literal(-1)) -> "-1",
        Seq(Literal(0)) -> "0",
        Nil -> "empty",
        Seq(Literal("a")) -> "a",
        Seq(UnresolvedAttribute("a")) -> "a").foreach { case (params, advisoryPartitionSize) =>
        checkError(
          exception = intercept[AnalysisException] {
            UnresolvedHint("REBALANCE_BY_SIZE", params, testRelation).analyze
          },
          condition = "INVALID_REBALANCE_BY_SIZE_HINT_PARAMETER",
          parameters = Map(
            "hintName" -> "REBALANCE_BY_SIZE",
            "advisoryPartitionSize" -> advisoryPartitionSize))
      }
    }

    // REBALANCE_BY_SIZE hint should be ignored when AQE is disabled
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      Seq(
        Seq(Literal(2048)),
        Seq(Literal(4096L)),
        Seq(Literal("4k")),
        Seq(Literal("2k"), Literal("a"))).foreach { params =>
        checkAnalysisWithoutViewWrapper(
          UnresolvedHint("REBALANCE_BY_SIZE", params, table("TaBlE")),
          testRelation)
      }
    }
  }
}
