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

package org.apache.spark.sql.catalyst.parser

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.AliasIdentifier
import org.apache.spark.sql.catalyst.analysis.{AnalysisTest, NamedStreamingRelation, RelationChanges, UnresolvedRelation, UnresolvedStar, UnresolvedTableValuedFunction}
import org.apache.spark.sql.catalyst.plans.logical.{Project, SubqueryAlias}
import org.apache.spark.sql.catalyst.streaming.{Unassigned, UserProvided}
import org.apache.spark.sql.connector.catalog.{ChangelogContext, ChangelogRange}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class StreamRelationParserSuite extends AnalysisTest {
  import CatalystSqlParser._

  test("STREAM parses correctly on table identifier") {
    Seq("SELECT * FROM STREAM(t)", "SELECT * FROM STREAM t").foreach { query =>
      val plan = parsePlan(query)
      comparePlans(
        plan,
        Project(
          projectList = Seq(UnresolvedStar(None)),
          child = NamedStreamingRelation(
            child = UnresolvedRelation(
              multipartIdentifier = Seq("t"),
              isStreaming = true
            ),
            sourceIdentifyingName = Unassigned
          )
        )
      )
    }
  }

  test("STREAM with alias is parsed correctly") {
    Seq(
      "SELECT * FROM STREAM(t) AS `a.b.c`",
      "SELECT * FROM STREAM t AS `a.b.c`"
    ).foreach { query =>
      val plan = parsePlan(query)
      comparePlans(
        plan,
        Project(
          projectList = Seq(UnresolvedStar(None)),
          child = SubqueryAlias(
            identifier = AliasIdentifier(
              name = "a.b.c",
              qualifier = Seq.empty
            ),
            child = NamedStreamingRelation(
              child = UnresolvedRelation(
                multipartIdentifier = Seq("t"),
                isStreaming = true
              ),
              sourceIdentifyingName = Unassigned
            )
          )
        )
      )
    }
  }

  test("Parse Exceptions: Unsupported STREAM relations") {
    // Sub-queries within STREAM keyword
    interceptParseException(parsePlan)("SELECT * FROM STREAM ( SELECT * FROM t3 )")(None)
    // Temporal Clause within STREAM keyword
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM ( t1 TIMESTAMP AS OF current_date() )"
    )(None)
  }

  test("STREAM parses WITH options") {
    comparePlans(
      parsePlan("SELECT * FROM STREAM table WITH ('key'='value')"),
      Project(
        projectList = Seq(UnresolvedStar(None)),
        child = NamedStreamingRelation(
          child = UnresolvedRelation(
            multipartIdentifier = Seq("table"),
            options = new CaseInsensitiveStringMap(Map("key" -> "value").asJava),
            isStreaming = true
          ),
          sourceIdentifyingName = Unassigned
        )
      )
    )
  }

  test("STREAM with options and alias wraps NamedStreamingRelation below SubqueryAlias") {
    comparePlans(
      parsePlan("SELECT * FROM STREAM table WITH ('key'='value') AS src"),
      Project(
        projectList = Seq(UnresolvedStar(None)),
        child = SubqueryAlias(
          identifier = AliasIdentifier(
            name = "src",
            qualifier = Seq.empty
          ),
          child = NamedStreamingRelation(
            child = UnresolvedRelation(
              multipartIdentifier = Seq("table"),
              options = new CaseInsensitiveStringMap(Map("key" -> "value").asJava),
              isStreaming = true
            ),
            sourceIdentifyingName = Unassigned
          )
        )
      )
    )
  }

  test("STREAM with multiple key/value pairs in WITH options") {
    comparePlans(
      parsePlan("SELECT * FROM STREAM t WITH ('key1'='value1', 'key2'='value2', 'key3'='value3')"),
      Project(
        projectList = Seq(UnresolvedStar(None)),
        child = NamedStreamingRelation(
          child = UnresolvedRelation(
            multipartIdentifier = Seq("t"),
            options = new CaseInsensitiveStringMap(
              Map("key1" -> "value1", "key2" -> "value2", "key3" -> "value3").asJava),
            isStreaming = true
          ),
          sourceIdentifyingName = Unassigned
        )
      )
    )
  }

  test("inner join of two streaming tables") {
    val plan = parsePlan("SELECT * FROM STREAM t1 JOIN STREAM t2 ON t1.id = t2.id")

    // Verify both streaming sources are wrapped in NamedStreamingRelation
    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 2,
      "Expected 2 NamedStreamingRelation nodes for join of two streaming tables")

    // Verify both have Unassigned names
    namedStreamingRelations.foreach { n =>
      assert(n.sourceIdentifyingName == Unassigned)
    }

    // Verify the underlying relations are streaming
    namedStreamingRelations.foreach { n =>
      n.child match {
        case u: UnresolvedRelation => assert(u.isStreaming)
        case _ => fail("Expected UnresolvedRelation as child")
      }
    }
  }

  test("streaming table in CTE (WITH clause)") {
    val plan = parsePlan(
      """
        |WITH streaming_cte AS (SELECT * FROM STREAM source_table)
        |SELECT * FROM streaming_cte
      """.stripMargin)

    // CTE definitions are stored in UnresolvedWith.cteRelations, not as children,
    // so we need to extract them manually
    val cteRelations = plan match {
      case w: org.apache.spark.sql.catalyst.plans.logical.UnresolvedWith => w.cteRelations
      case _ => fail("Expected UnresolvedWith")
    }
    assert(cteRelations.size == 1)

    // The CTE definition is wrapped in SubqueryAlias
    val cteDefinition = cteRelations.head.plan
    val namedStreamingRelations = cteDefinition.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 1,
      "Expected 1 NamedStreamingRelation node in CTE definition")
    assert(namedStreamingRelations.head.sourceIdentifyingName == Unassigned)
  }

  test("lateral join with streaming table") {
    val plan = parsePlan(
      "SELECT * FROM STREAM t1 JOIN LATERAL (SELECT * FROM t2 WHERE t2.id = t1.id) sub")

    // Verify the streaming source is wrapped in NamedStreamingRelation
    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 1,
      "Expected 1 NamedStreamingRelation node for streaming table in lateral join")
    assert(namedStreamingRelations.head.sourceIdentifyingName == Unassigned)

    // Verify it's a LateralJoin
    val lateralJoins = plan.collect {
      case l: org.apache.spark.sql.catalyst.plans.logical.LateralJoin => l
    }
    assert(lateralJoins.size == 1, "Expected 1 LateralJoin node")
  }

  // ===================================
  // Negative test cases for WITH options syntax
  // ===================================

  test("Parse Exception: WITH option key without value") {
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t WITH ('key')"
    )(None)
  }

  test("Parse Exception: WITH option using => instead of =") {
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t WITH ('key'=>'value')"
    )(None)
  }

  test("Parse Exception: WITH option key with no value") {
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t WITH ('key'=)"
    )(None)
  }

  test("Parse Exception: WITH option missing quotes around value") {
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t WITH ('key'=value)"
    )(None)
  }

  test("Parse Exception: WITH option empty parentheses") {
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t WITH ()"
    )(None)
  }

  // ===================================
  // IDENTIFIED BY syntax tests
  // ===================================

  test("STREAM with IDENTIFIED BY parses correctly") {
    Seq(
      "SELECT * FROM STREAM(t1) IDENTIFIED BY my_source",
      "SELECT * FROM STREAM t1 IDENTIFIED BY my_source"
    ).foreach { query =>
      val plan = parsePlan(query)
      val namedStreamingRelations = plan.collect {
        case n: NamedStreamingRelation => n
      }
      assert(namedStreamingRelations.size == 1)
      assert(namedStreamingRelations.head.sourceIdentifyingName == UserProvided("my_source"))
    }
  }

  test("STREAM with IDENTIFIED BY and alias") {
    val plan = parsePlan("SELECT * FROM STREAM t1 IDENTIFIED BY my_source AS src")
    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 1)
    assert(namedStreamingRelations.head.sourceIdentifyingName == UserProvided("my_source"))
  }

  test("STREAM with WITH options and IDENTIFIED BY") {
    val plan = parsePlan(
      "SELECT * FROM STREAM t1 WITH ('key' = 'value') IDENTIFIED BY my_source")
    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 1)
    assert(namedStreamingRelations.head.sourceIdentifyingName == UserProvided("my_source"))

    // Also verify options are parsed
    val unresolvedRelation = plan.collectFirst {
      case rel: UnresolvedRelation if rel.isStreaming => rel
    }
    assert(unresolvedRelation.isDefined)
    assert(unresolvedRelation.get.options.get("key") == "value")
  }

  test("STREAM with WITH options, IDENTIFIED BY, and alias") {
    val plan = parsePlan(
      "SELECT * FROM STREAM t1 WITH ('key' = 'value') IDENTIFIED BY my_source AS src")
    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 1)
    assert(namedStreamingRelations.head.sourceIdentifyingName == UserProvided("my_source"))
  }

  test("join of two streaming sources with IDENTIFIED BY") {
    val plan = parsePlan(
      """SELECT *
        |FROM STREAM t1 IDENTIFIED BY source_one
        |JOIN STREAM t2 IDENTIFIED BY source_two
        |ON t1.a = t2.a""".stripMargin)

    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 2,
      "Expected 2 NamedStreamingRelation nodes for join of two streaming tables")

    val names = namedStreamingRelations.map(_.sourceIdentifyingName).toSet
    assert(names == Set(UserProvided("source_one"), UserProvided("source_two")))
  }

  test("IDENTIFIED BY with backtick-quoted identifier") {
    val plan = parsePlan("SELECT * FROM STREAM t1 IDENTIFIED BY `my-source-name`")
    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 1)
    assert(namedStreamingRelations.head.sourceIdentifyingName == UserProvided("my-source-name"))
  }

  // =============================================================
  // Comprehensive tests for all clause combinations with tables
  // =============================================================

  test("STREAM table non-parenthesized form with various clause combinations") {
    // Non-parenthesized form: STREAM table clauses
    val wm = "WATERMARK col DELAY OF INTERVAL 1 MINUTE"
    val testCases = Seq(
      // (query, expectedSourceName)
      ("SELECT * FROM STREAM t AS src", Unassigned),
      ("SELECT * FROM STREAM t IDENTIFIED BY src1", UserProvided("src1")),
      ("SELECT * FROM STREAM t IDENTIFIED BY src1 AS tbl", UserProvided("src1")),
      (s"SELECT * FROM STREAM t $wm", Unassigned),
      (s"SELECT * FROM STREAM t $wm AS tbl", Unassigned),
      (s"SELECT * FROM STREAM t IDENTIFIED BY src1 $wm", UserProvided("src1")),
      (s"SELECT * FROM STREAM t IDENTIFIED BY src1 $wm AS tbl", UserProvided("src1"))
    )

    testCases.foreach { case (query, expectedSourceName) =>
      val plan = parsePlan(query)
      assert(plan.isStreaming, s"Expected streaming plan for: $query")
      val namedStreamingRelations = plan.collect {
        case n: NamedStreamingRelation => n
      }
      assert(namedStreamingRelations.size == 1,
        s"Expected 1 NamedStreamingRelation node in: $query")
      assert(namedStreamingRelations.head.sourceIdentifyingName == expectedSourceName,
        s"Expected source name $expectedSourceName in: $query")
    }
  }

  test("STREAM table parenthesized form with various clause combinations") {
    // Parenthesized form: STREAM(table) clauses
    val wm = "WATERMARK col DELAY OF INTERVAL 1 MINUTE"
    val testCases = Seq(
      // (query, expectedSourceName)
      ("SELECT * FROM STREAM(t) AS src", Unassigned),
      ("SELECT * FROM STREAM(t) IDENTIFIED BY src1", UserProvided("src1")),
      ("SELECT * FROM STREAM(t) IDENTIFIED BY src1 AS tbl", UserProvided("src1")),
      (s"SELECT * FROM STREAM(t) $wm", Unassigned),
      (s"SELECT * FROM STREAM(t) $wm AS tbl", Unassigned),
      (s"SELECT * FROM STREAM(t) IDENTIFIED BY src1 $wm", UserProvided("src1")),
      (s"SELECT * FROM STREAM(t) IDENTIFIED BY src1 $wm AS tbl", UserProvided("src1"))
    )

    testCases.foreach { case (query, expectedSourceName) =>
      val plan = parsePlan(query)
      assert(plan.isStreaming, s"Expected streaming plan for: $query")
      val namedStreamingRelations = plan.collect {
        case n: NamedStreamingRelation => n
      }
      assert(namedStreamingRelations.size == 1,
        s"Expected 1 NamedStreamingRelation node in: $query")
      assert(namedStreamingRelations.head.sourceIdentifyingName == expectedSourceName,
        s"Expected source name $expectedSourceName in: $query")
    }
  }

  test("STREAM table with IDENTIFIED BY and alias verifies SubqueryAlias structure") {
    // Verify that SubqueryAlias wraps NamedStreamingRelation when both are present
    comparePlans(
      parsePlan("SELECT * FROM STREAM t IDENTIFIED BY my_source AS src"),
      Project(
        projectList = Seq(UnresolvedStar(None)),
        child = SubqueryAlias(
          identifier = AliasIdentifier(
            name = "src",
            qualifier = Seq.empty
          ),
          child = NamedStreamingRelation(
            child = UnresolvedRelation(
              multipartIdentifier = Seq("t"),
              isStreaming = true
            ),
            sourceIdentifyingName = UserProvided("my_source")
          )
        )
      )
    )
  }

  test("STREAM table with options, IDENTIFIED BY, and alias verifies plan structure") {
    // Verify complete plan structure with all clauses
    comparePlans(
      parsePlan("SELECT * FROM STREAM t WITH ('key'='value') IDENTIFIED BY my_source AS src"),
      Project(
        projectList = Seq(UnresolvedStar(None)),
        child = SubqueryAlias(
          identifier = AliasIdentifier(
            name = "src",
            qualifier = Seq.empty
          ),
          child = NamedStreamingRelation(
            child = UnresolvedRelation(
              multipartIdentifier = Seq("t"),
              options = new CaseInsensitiveStringMap(Map("key" -> "value").asJava),
              isStreaming = true
            ),
            sourceIdentifyingName = UserProvided("my_source")
          )
        )
      )
    )
  }

  // ===================================
  // IDENTIFIED BY syntax tests for TVFs
  // ===================================

  test("STREAM TVF non-parenthesized form with various clause combinations") {
    // Non-parenthesized form: STREAM tvf() clauses
    val wm = "WATERMARK col DELAY OF INTERVAL 1 MINUTE"
    val testCases = Seq(
      // (query, expectedSourceName)
      ("SELECT * FROM STREAM range(10) AS src", Unassigned),
      ("SELECT * FROM STREAM range(10) IDENTIFIED BY src1", UserProvided("src1")),
      ("SELECT * FROM STREAM range(10) IDENTIFIED BY src1 AS t", UserProvided("src1")),
      (s"SELECT * FROM STREAM range(10) $wm", Unassigned),
      (s"SELECT * FROM STREAM range(10) $wm AS t", Unassigned),
      (s"SELECT * FROM STREAM range(10) IDENTIFIED BY src1 $wm", UserProvided("src1")),
      (s"SELECT * FROM STREAM range(10) IDENTIFIED BY src1 $wm AS t", UserProvided("src1"))
    )

    testCases.foreach { case (query, expectedSourceName) =>
      val plan = parsePlan(query)
      val namedStreamingRelations = plan.collect {
        case n: NamedStreamingRelation => n
      }
      assert(namedStreamingRelations.size == 1,
        s"Expected 1 NamedStreamingRelation node in: $query")
      assert(namedStreamingRelations.head.sourceIdentifyingName == expectedSourceName,
        s"Expected source name $expectedSourceName in: $query")
    }

    // Also verify the underlying TVF is streaming
    val plan = parsePlan("SELECT * FROM STREAM range(10) IDENTIFIED BY src1")
    plan.collectFirst { case n: NamedStreamingRelation => n }.get.child match {
      case u: UnresolvedTableValuedFunction =>
        assert(u.isStreaming, "TVF should be marked as streaming")
      case _ => fail("Expected UnresolvedTableValuedFunction as child")
    }
  }

  test("STREAM TVF parenthesized form with various clause combinations") {
    // Parenthesized form: STREAM(tvf()) clauses - clauses OUTSIDE parentheses
    // This is consistent with table syntax: STREAM(table) IDENTIFIED BY ...
    val wm = "WATERMARK col DELAY OF INTERVAL 1 MINUTE"
    val testCases = Seq(
      // (query, expectedSourceName)
      ("SELECT * FROM STREAM(range(10)) AS src", Unassigned),
      ("SELECT * FROM STREAM(range(10)) IDENTIFIED BY src1", UserProvided("src1")),
      ("SELECT * FROM STREAM(range(10)) IDENTIFIED BY src1 AS t", UserProvided("src1")),
      (s"SELECT * FROM STREAM(range(10)) $wm", Unassigned),
      (s"SELECT * FROM STREAM(range(10)) $wm AS t", Unassigned),
      (s"SELECT * FROM STREAM(range(10)) IDENTIFIED BY src1 $wm", UserProvided("src1")),
      (s"SELECT * FROM STREAM(range(10)) IDENTIFIED BY src1 $wm AS t", UserProvided("src1"))
    )

    testCases.foreach { case (query, expectedSourceName) =>
      val plan = parsePlan(query)
      val namedStreamingRelations = plan.collect {
        case n: NamedStreamingRelation => n
      }
      assert(namedStreamingRelations.size == 1,
        s"Expected 1 NamedStreamingRelation node in: $query")
      assert(namedStreamingRelations.head.sourceIdentifyingName == expectedSourceName,
        s"Expected source name $expectedSourceName in: $query")
    }
  }

  test("STREAM TVF with IDENTIFIED BY and alias verifies SubqueryAlias structure") {
    // Verify that SubqueryAlias wraps NamedStreamingRelation when both are present
    val plan = parsePlan("SELECT * FROM STREAM range(10) IDENTIFIED BY my_source AS src")

    // Check that we have a SubqueryAlias wrapping NamedStreamingRelation
    plan match {
      case Project(_, SubqueryAlias(aliasId, namedStream: NamedStreamingRelation)) =>
        assert(aliasId.name == "src", "Expected alias name 'src'")
        assert(namedStream.sourceIdentifyingName == UserProvided("my_source"),
          "Expected source name 'my_source'")
        namedStream.child match {
          case tvf: UnresolvedTableValuedFunction =>
            assert(tvf.isStreaming, "TVF should be marked as streaming")
            assert(tvf.name == Seq("range"), "Expected 'range' TVF")
          case other => fail(s"Expected UnresolvedTableValuedFunction but got: $other")
        }
      case other => fail(s"Expected Project(SubqueryAlias(NamedStreamingRelation)) but got: $other")
    }
  }

  test("STREAM TVF with all clauses verifies complete plan structure") {
    // Verify the complete plan structure with IDENTIFIED BY, WATERMARK, and alias
    // The structure should be:
    // Project -> SubqueryAlias -> UnresolvedEventTimeWatermark -> NamedStreamingRelation -> TVF
    val query = """SELECT * FROM STREAM range(10)
                  |  IDENTIFIED BY my_source
                  |  WATERMARK col DELAY OF INTERVAL 1 MINUTE
                  |  AS src""".stripMargin
    val plan = parsePlan(query)

    // Verify the complete structure including watermark
    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 1,
      "Expected 1 NamedStreamingRelation node")
    assert(namedStreamingRelations.head.sourceIdentifyingName == UserProvided("my_source"),
      "Expected source name 'my_source'")

    // Verify SubqueryAlias is present
    plan match {
      case Project(_, SubqueryAlias(aliasId, _)) =>
        assert(aliasId.name == "src", "Expected alias name 'src'")
      case other => fail(s"Expected Project with SubqueryAlias but got: $other")
    }
  }

  test("STREAM TVF parenthesized form with alias verifies SubqueryAlias structure") {
    // Verify parenthesized form: STREAM(tvf()) IDENTIFIED BY ... AS ...
    val plan = parsePlan("SELECT * FROM STREAM(range(10)) IDENTIFIED BY my_source AS src")

    plan match {
      case Project(_, SubqueryAlias(aliasId, namedStream: NamedStreamingRelation)) =>
        assert(aliasId.name == "src", "Expected alias name 'src'")
        assert(namedStream.sourceIdentifyingName == UserProvided("my_source"),
          "Expected source name 'my_source'")
        namedStream.child match {
          case tvf: UnresolvedTableValuedFunction =>
            assert(tvf.isStreaming, "TVF should be marked as streaming")
          case other => fail(s"Expected UnresolvedTableValuedFunction but got: $other")
        }
      case other => fail(s"Expected Project(SubqueryAlias(NamedStreamingRelation)) but got: $other")
    }
  }

  test("IDENTIFIED BY is not allowed for non-streaming TVFs") {
    val sql = "SELECT * FROM range(10) IDENTIFIED BY my_source"
    val e = intercept[ParseException] {
      parsePlan(sql)
    }
    assert(e.getMessage.contains("IDENTIFIED BY clause is only supported for streaming sources"))
  }

  // ==========================================
  // Negative tests for IDENTIFIED BY clause
  // ==========================================

  test("Parse Exception: IDENTIFIED BY without source name") {
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t IDENTIFIED BY"
    )(None)
  }

  test("Parse Exception: Multiple IDENTIFIED BY clauses") {
    // The grammar should prevent multiple IDENTIFIED BY clauses
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t IDENTIFIED BY src1 IDENTIFIED BY src2"
    )(None)
  }

  // ===================================
  // Streaming CHANGES clause tests
  // ===================================

  test("STREAM t CHANGES - bare (unbounded)") {
    val plan = parsePlan("SELECT * FROM STREAM t CHANGES")
    val relationChanges = plan.collect { case rc: RelationChanges => rc }
    assert(relationChanges.size == 1)
    assert(relationChanges.head.changelogContext.range()
      .isInstanceOf[ChangelogRange.UnboundedRange])
    assert(relationChanges.head.changelogContext.deduplicationMode() ==
      ChangelogContext.DeduplicationMode.DROP_CARRYOVERS)
    assert(!relationChanges.head.changelogContext.computeUpdates())
    assert(relationChanges.head.changelogContext.isStreaming())
  }

  test("SPARK-60557: STREAM(t) CHANGES is an unbounded change feed, not an alias") {
    parsePlan("SELECT * FROM STREAM(t) CHANGES") match {
      case Project(_, NamedStreamingRelation(changes: RelationChanges, Unassigned)) =>
        assert(changes.relation == UnresolvedRelation(Seq("t"), isStreaming = true))
        assert(changes.changelogContext.range().isInstanceOf[ChangelogRange.UnboundedRange])
      case other =>
        fail(s"Expected an unaliased, unbounded streaming change feed, but got: $other")
    }
  }

  test("SPARK-60557: STREAM(t) AS changes keeps changes as an alias") {
    parsePlan("SELECT * FROM STREAM(t) AS changes") match {
      case Project(_, SubqueryAlias(alias, NamedStreamingRelation(relation, Unassigned))) =>
        assert(alias.name == "changes")
        assert(relation == UnresolvedRelation(Seq("t"), isStreaming = true))
      case other =>
        fail(s"Expected a streaming relation aliased as changes, but got: $other")
    }
  }

  test("STREAM t CHANGES FROM VERSION") {
    val plan = parsePlan("SELECT * FROM STREAM t CHANGES FROM VERSION 1")
    val relationChanges = plan.collect { case rc: RelationChanges => rc }
    assert(relationChanges.size == 1)
    val range = relationChanges.head.changelogContext.range()
      .asInstanceOf[ChangelogRange.VersionRange]
    assert(range.startingVersion() == "1")
    assert(!range.endingVersion().isPresent)
    assert(range.startingBoundInclusive())
  }

  test("STREAM t CHANGES FROM VERSION EXCLUSIVE") {
    val plan = parsePlan("SELECT * FROM STREAM t CHANGES FROM VERSION 5 EXCLUSIVE")
    val relationChanges = plan.collect { case rc: RelationChanges => rc }
    assert(relationChanges.size == 1)
    val range = relationChanges.head.changelogContext.range()
      .asInstanceOf[ChangelogRange.VersionRange]
    assert(range.startingVersion() == "5")
    assert(!range.startingBoundInclusive())
  }

  test("STREAM t CHANGES FROM TIMESTAMP") {
    val plan = parsePlan("SELECT * FROM STREAM t CHANGES FROM TIMESTAMP '2026-01-01'")
    val relationChanges = plan.collect { case rc: RelationChanges => rc }
    assert(relationChanges.size == 1)
    assert(relationChanges.head.changelogContext.range()
      .isInstanceOf[ChangelogRange.TimestampRange])
  }

  test("STREAM t CHANGES with IDENTIFIED BY and alias") {
    val plan = parsePlan(
      "SELECT * FROM STREAM t CHANGES FROM VERSION 1 IDENTIFIED BY my_source AS src")
    val namedStreamingRelations = plan.collect {
      case n: NamedStreamingRelation => n
    }
    assert(namedStreamingRelations.size == 1)
    assert(namedStreamingRelations.head.sourceIdentifyingName == UserProvided("my_source"))
    val relationChanges = plan.collect { case rc: RelationChanges => rc }
    assert(relationChanges.size == 1)
  }

  test("SPARK-60525: STREAM t CHANGES wraps RelationChanges directly in NamedStreamingRelation") {
    val wm = "WATERMARK col DELAY OF INTERVAL 1 MINUTE"
    val testCases = Seq(
      // (trailing clauses, expectedSourceName)
      ("", Unassigned),
      ("AS tbl", Unassigned),
      (wm, Unassigned),
      (s"$wm AS tbl", Unassigned),
      ("IDENTIFIED BY src1", UserProvided("src1")),
      ("IDENTIFIED BY src1 AS tbl", UserProvided("src1")),
      (s"IDENTIFIED BY src1 $wm", UserProvided("src1")),
      (s"IDENTIFIED BY src1 $wm AS tbl", UserProvided("src1"))
    )

    testCases.foreach { case (clauses, expectedSourceName) =>
      val query = s"SELECT * FROM STREAM t CHANGES FROM VERSION 1 $clauses"
      val namedStreamingRelations = parsePlan(query).collect {
        case n: NamedStreamingRelation => n
      }
      assert(namedStreamingRelations.size == 1,
        s"Expected 1 NamedStreamingRelation node in: $query")
      assert(namedStreamingRelations.head.sourceIdentifyingName == expectedSourceName,
        s"Expected source name $expectedSourceName in: $query")
      assert(namedStreamingRelations.head.child.isInstanceOf[RelationChanges],
        s"Expected NamedStreamingRelation to directly wrap RelationChanges in: $query")
    }
  }

  test("STREAM t CHANGES with WITH options") {
    val plan = parsePlan(
      "SELECT * FROM STREAM t CHANGES FROM VERSION 1 " +
        "WITH (deduplicationMode = 'none', computeUpdates = 'true')")
    val relationChanges = plan.collect { case rc: RelationChanges => rc }
    assert(relationChanges.size == 1)
    assert(relationChanges.head.changelogContext.deduplicationMode() ==
      ChangelogContext.DeduplicationMode.NONE)
    assert(relationChanges.head.changelogContext.computeUpdates())
  }

  test("STREAM(t) CHANGES is equivalent to the non-parenthesized form") {
    val clauses = """CHANGES FROM VERSION 1
                    |WITH (deduplicationMode = 'none', computeUpdates = 'true')
                    |IDENTIFIED BY my_source
                    |WATERMARK event_time DELAY OF INTERVAL 1 MINUTE
                    |AS src""".stripMargin
    comparePlans(
      parsePlan(s"SELECT * FROM STREAM t $clauses"),
      parsePlan(s"SELECT * FROM STREAM(t) $clauses"))
  }

  test("STREAM table-valued functions do not support CHANGES") {
    Seq(
      "SELECT * FROM STREAM range(1) CHANGES FROM VERSION 1",
      "SELECT * FROM STREAM(range(1)) CHANGES FROM VERSION 1"
    ).foreach { query =>
      interceptParseException(parsePlan)(query)(None)
    }
  }

  test("STREAM t CHANGES - error: subquery in timestamp") {
    checkError(
      intercept[AnalysisException] {
        parsePlan(
          "SELECT * FROM STREAM t CHANGES " +
            "FROM TIMESTAMP (SELECT MAX(ts) FROM other_table)")
      },
      condition = "INVALID_CDC_OPTION.INVALID_TIMESTAMP_EXPR")
  }

  test("STREAM t CHANGES - error: column reference in timestamp") {
    val sql = "SELECT * FROM STREAM t CHANGES FROM TIMESTAMP col_name"
    checkError(
      exception = parseException(parsePlan)(sql),
      condition = "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.COLUMN_REFERENCE",
      sqlState = "42K0E",
      parameters = Map("expr" -> "\"col_name\""),
      context = ExpectedContext(
        fragment = "STREAM t CHANGES FROM TIMESTAMP col_name",
        start = 14,
        stop = 53))
  }

  test("Parse Exception: IDENTIFIED BY on non-streaming table") {
    // Regular (non-streaming) tables should not allow IDENTIFIED BY
    interceptParseException(parsePlan)(
      "SELECT * FROM t IDENTIFIED BY my_source"
    )(None)
  }

  test("Parse Exception: IDENTIFIED BY on subquery") {
    // Subqueries should not allow IDENTIFIED BY
    interceptParseException(parsePlan)(
      "SELECT * FROM (SELECT * FROM t) IDENTIFIED BY my_source"
    )(None)
  }

  test("Parse Exception: IDENTIFIED BY before WITH options") {
    // IDENTIFIED BY should come after WITH options
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t IDENTIFIED BY src WITH ('key' = 'value')"
    )(None)
  }

  test("Parse Exception: IDENTIFIED BY after alias") {
    // IDENTIFIED BY should come before alias
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t AS src IDENTIFIED BY my_source"
    )(None)
  }

  test("Parse Exception: IDENTIFIED BY after WATERMARK") {
    // IDENTIFIED BY should come before WATERMARK
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM t WATERMARK col DELAY OF INTERVAL 1 MINUTE IDENTIFIED BY src"
    )(None)
  }

  test("Parse Exception: TVF IDENTIFIED BY after alias") {
    // IDENTIFIED BY should come before alias for TVFs too
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM range(10) AS t IDENTIFIED BY src"
    )(None)
  }

  test("Parse Exception: TVF IDENTIFIED BY after WATERMARK") {
    // IDENTIFIED BY should come before WATERMARK for TVFs too
    interceptParseException(parsePlan)(
      "SELECT * FROM STREAM range(10) WATERMARK col DELAY OF INTERVAL 1 MINUTE IDENTIFIED BY src"
    )(None)
  }
}
