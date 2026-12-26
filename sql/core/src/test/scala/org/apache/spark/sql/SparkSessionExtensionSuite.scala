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
package org.apache.spark.sql

import java.io.File
import java.util.{Locale, UUID}

import scala.collection.mutable.ListBuffer
import scala.concurrent.Future

import org.apache.logging.log4j.Level

import org.apache.spark.{MapOutputStatistics, SparkConf, SparkContext, TaskContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{Star, UnresolvedAttribute, UnresolvedRelation}
import org.apache.spark.sql.catalyst.analysis.resolver.ExplicitlyUnsupportedResolverFeature
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Final, Max, Partial}
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParserInterface, SqlStatementSplitResult}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, AggregateHint, ColumnStat, Deduplicate, Limit, LocalRelation, LogicalPlan, Project, Range, Sort, SortHint, Statistics, UnresolvedHint}
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, SinglePartition, UnknownPartitioning}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.classic.ClassicConversions._
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.connector.write.WriterCommitMessage
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, AQEShuffleReadExec, AQEShuffleReadRule, QueryStageExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.datasources.{FileFormat, WriteFilesExec, WriteFilesExecBase, WriteFilesSpec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, BroadcastExchangeLike, ENSURE_REQUIREMENTS, ShuffleExchangeExec, ShuffleExchangeLike, ShuffleOrigin}
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.COLUMN_BATCH_SIZE
import org.apache.spark.sql.internal.StaticSQLConf.SPARK_SESSION_EXTENSIONS
import org.apache.spark.sql.internal.StaticSQLConf.SPARK_SESSION_EXTENSIONS_DEFAULT_LIST
import org.apache.spark.sql.types.{DataType, Decimal, IntegerType, LongType, Metadata, StructType}
import org.apache.spark.sql.vectorized.{ColumnarArray, ColumnarBatch, ColumnarMap, ColumnVector}
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

/**
 * Test cases for the [[SparkSessionExtensions]].
 */
class SparkSessionExtensionSuite extends PlanTest with AdaptiveSparkPlanHelper {
  private def create(
      builder: SparkSessionExtensionsProvider): Seq[SparkSessionExtensionsProvider] = Seq(builder)

  private def assertSingleProjectLiteral(
      plan: LogicalPlan,
      expected: Any,
      clue: String): Unit = {
    val literals = plan.collect {
      case Project(projectList, _) => projectList.collect {
        case Alias(Literal(value, _), _) => value
      }
    }.flatten
    assert(literals === Seq(expected), s"$clue, plan:\n$plan")
  }

  private def stop(spark: SparkSession): Unit = {
    spark.stop()
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
  }

  private def withSession(
      builders: Seq[SparkSessionExtensionsProvider])(f: SparkSession => Unit): Unit = {
    val builder = SparkSession.builder().master("local[1]")
    builders.foreach(builder.withExtensions)
    val spark = builder.getOrCreate()
    try f(spark) finally {
      stop(spark)
    }
  }

  private def withTable(spark: SparkSession, tableNames: String*)(f: => Unit): Unit = {
    try f finally {
      tableNames.foreach { name =>
        spark.sql(s"DROP TABLE IF EXISTS $name")
      }
    }
  }

  test("inject analyzer rule") {
    withSession(Seq(_.injectResolutionRule(MyRule))) { session =>
      assert(session.sessionState.analyzer.extendedResolutionRules.contains(MyRule(session)))
    }
  }

  test("inject analyzer rule - hidden column") {
    withSession(Seq(_.injectResolutionRule(MyHiddenColumn))) { session: SparkSession =>
      val rel = LocalRelation(
        AttributeReference("a", IntegerType)(),
        AttributeReference("b", IntegerType)())
      rel.setTagValue[Long](LogicalPlan.PLAN_ID_TAG, 0L)

      val u = UnresolvedAttribute("x")
      u.setTagValue[Long](LogicalPlan.PLAN_ID_TAG, 0L)
      val proj = Project(Seq(u), rel)

      val df = Dataset.ofRows(session, proj)
      assert(df.schema.fieldNames === Array("x"))
    }
  }

  test("inject post hoc resolution analyzer rule") {
    withSession(Seq(_.injectPostHocResolutionRule(MyRule))) { session =>
      assert(session.sessionState.analyzer.postHocResolutionRules.contains(MyRule(session)))
    }
  }

  test("inject check analysis rule") {
    withSession(Seq(_.injectCheckRule(MyCheckRule))) { session =>
      assert(session.sessionState.analyzer.extendedCheckRules.contains(MyCheckRule(session)))
    }
  }

  test("inject optimizer rule") {
    withSession(Seq(_.injectOptimizerRule(MyRule))) { session =>
      assert(session.sessionState.optimizer.batches.flatMap(_.rules).contains(MyRule(session)))
    }
  }

  test("SPARK-33621: inject a pre CBO rule") {
    withSession(Seq(_.injectPreCBORule(MyRule))) { session =>
      assert(session.sessionState.optimizer.preCBORules.contains(MyRule(session)))
    }
  }

  test("SPARK-57194: inject pre operator optimization rule") {
    withSession(Seq(_.injectPreOperatorOptimizationRule(MyRule))) { session =>
      assert(session.sessionState.optimizer.preOperatorOptimizationRules.contains(MyRule(session)))
    }
  }

  test("inject spark planner strategy") {
    withSession(Seq(_.injectPlannerStrategy(MySparkStrategy))) { session =>
      assert(session.sessionState.planner.strategies.contains(MySparkStrategy(session)))
    }
  }

  test("inject parser") {
    val extension = create { extensions =>
      extensions.injectParser((_: SparkSession, _: ParserInterface) => CatalystSqlParser)
    }
    withSession(extension) { session =>
      assert(session.sessionState.sqlParser === CatalystSqlParser)
    }
  }

  test("inject multiple rules") {
    withSession(Seq(_.injectOptimizerRule(MyRule),
        _.injectPlannerStrategy(MySparkStrategy))) { session =>
      assert(session.sessionState.optimizer.batches.flatMap(_.rules).contains(MyRule(session)))
      assert(session.sessionState.planner.strategies.contains(MySparkStrategy(session)))
    }
  }

  test("inject stacked parsers") {
    val extension = create { extensions =>
      extensions.injectParser((_: SparkSession, _: ParserInterface) => CatalystSqlParser)
      extensions.injectParser(MyParser)
      extensions.injectParser(MyParser)
    }
    withSession(extension) { session =>
      val parser = MyParser(session, MyParser(session, CatalystSqlParser))
      assert(session.sessionState.sqlParser === parser)
    }
  }

  test("SPARK-59672: injected parser binds SQL parameters") {
    val extension = create { extensions =>
      extensions.injectParser(MyParser)
    }
    withSession(extension) { session =>
      assert(session.sql("SELECT ? AS col", Array[Any](42)).collect() === Array(Row(42)))
      assert(session.sql("SELECT :p AS col", Map("p" -> 42)).collect() === Array(Row(42)))
      // Markers with no value supplied are still rejected.
      val e = intercept[AnalysisException](session.sql("SELECT ? AS col").collect())
      assert(e.getCondition === "UNBOUND_SQL_PARAMETER")

      // In legacy mode the markers are bound during analysis instead.
      val legacyKey = SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key
      session.conf.set(legacyKey, "true")
      try {
        assert(session.sql("SELECT ? AS col", Array[Any](42)).collect() === Array(Row(42)))
        assert(session.sql("SELECT :p AS col", Map("p" -> 42)).collect() === Array(Row(42)))
      } finally {
        session.conf.unset(legacyKey)
      }
    }
  }

  test("inject function") {
    val extensions = create { extensions =>
      extensions.injectFunction(MyExtensions.myFunction)
    }
    withSession(extensions) { session =>
      // Extension functions are treated as built-ins (unqualified, 3-part key)
      val builtinIdent = FunctionIdentifier(
        MyExtensions.myFunction._1.funcName.toLowerCase(Locale.ROOT),
        Some(CatalogManager.BUILTIN_NAMESPACE),
        Some(CatalogManager.SYSTEM_CATALOG_NAME))
      assert(session.sessionState.functionRegistry.lookupFunction(builtinIdent).isDefined)
    }
  }

  test("SPARK-59144: injected json_array replacement receives an expanded star") {
    // An injected `json_array` takes over `system.builtin.json_array`, so `json_array(*)` must
    // route to it with the star expanded, not hit the built-in routed-JSON direct-star rejection.
    // The replacement returns its argument count, so two columns yield 2 iff the star was expanded.
    val extensions = create { extensions =>
      extensions.injectFunction((
        FunctionIdentifier("json_array"),
        new ExpressionInfo("noClass", "json_array"),
        (children: Seq[Expression]) => Literal(children.size)))
    }
    withSession(extensions) { session =>
      val query = "SELECT json_array(*) FROM VALUES (1, 'x') AS t(a, b)"
      Seq(false, true).foreach { singlePass =>
        session.conf.set(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
        session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")
        val analyzed = session.sql(query).queryExecution.analyzed
        assert(analyzed.resolved, s"singlePass=$singlePass")
        assertSingleProjectLiteral(
          analyzed,
          2,
          s"injected function should receive expanded star, singlePass=$singlePass")
        assert(!analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[Star]))),
          s"star should be expanded for the injected function, singlePass=$singlePass")
      }
      session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "false")
      // The fixed-point analyzer runs it end to end: the two columns expand to two arguments.
      val rows = session.sql(query).collect()
      assert(rows.length === 1 && rows(0) === Row(2))
    }
  }

  test("SPARK-59243: injected json_array replacement wins a nested clause-free call") {
    // An injected replacement must own `json_array(json_array(1))`, as it owns the flat call. It
    // returns its argument count, so the result is 1 iff it won (it owns the inner call too).
    val extensions = create { extensions =>
      extensions.injectFunction((
        FunctionIdentifier("json_array"),
        new ExpressionInfo("noClass", "json_array"),
        (children: Seq[Expression]) => Literal(children.size)))
    }
    withSession(extensions) { session =>
      val query = "SELECT json_array(json_array(1))"
      try {
        Seq(false, true).foreach { singlePass =>
          session.conf.set(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
          session.conf.set(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
          session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")
          val analyzed = session.sql(query).queryExecution.analyzed
          assert(analyzed.resolved, s"singlePass=$singlePass")
          assertSingleProjectLiteral(
            analyzed,
            1,
            s"injected replacement should win the nested call, singlePass=$singlePass")
        }

        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "false")
        assert(
          session.sql(query).collect() === Array(Row(1)),
          "injected replacement should win the nested call")
        // A clause selects Spark's constructor for that call only; qualifying does not, as the
        // replacement owns it.
        assert(session.sql("SELECT json_array(json_array(1) NULL ON NULL)").collect() ===
          Array(Row("[1]")))
        assert(session.sql("SELECT json_array(json_array(1 NULL ON NULL) NULL ON NULL)")
          .collect() === Array(Row("[[1]]")))
        assert(session.sql("SELECT builtin.json_array(builtin.json_array(1))").collect() ===
          Array(Row(1)))
      } finally {
        session.conf.unset(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key)
      }
    }
  }

  test("SPARK-59243: injected replacements keep their type for nested calls under a view " +
      "default collation") {
    // An INT-returning replacement keeps INT for nested calls under a view default collation.
    // Strict single-pass rejects a view body with a non-builtin function, so only fixed-point.
    val extensions = create { extensions =>
      Seq("json_array", "json_object").foreach { name =>
        extensions.injectFunction((
          FunctionIdentifier(name),
          new ExpressionInfo("noClass", name),
          (children: Seq[Expression]) => Literal(children.size)))
      }
    }
    withSession(extensions) { session =>
      session.conf.set(SQLConf.OBJECT_LEVEL_COLLATIONS_ENABLED.key, "true")
      try {
        session.sql(
          """CREATE VIEW v DEFAULT COLLATION UTF8_LCASE AS
            |SELECT json_array(json_array(1)) AS a,
            |       json_object('a', json_object('b', 1)) AS o,
            |       json_object('a' VALUE json_object('b' VALUE 1)) AS ov""".stripMargin)
        val schema = session.table("v").schema
        Seq("a", "o", "ov").foreach { c =>
          assert(schema(c).dataType === IntegerType, s"for $c")
        }
        assert(session.table("v").collect() === Array(Row(1, 2, 2)))
      } finally {
        session.sql("DROP VIEW IF EXISTS v")
      }
    }
  }

  test("SPARK-59243: injected json_array replacement receives expanded star in a nested call") {
    // The outer clause-free call routes through `UnresolvedRoutedJsonArray` because of the nested
    // JSON_ARRAY sibling. If an injected replacement owns `json_array`, the direct star must expand
    // for that replacement instead of taking the stock built-in rejection path.
    val extensions = create { extensions =>
      extensions.injectFunction((
        FunctionIdentifier("json_array"),
        new ExpressionInfo("noClass", "json_array"),
        (children: Seq[Expression]) => Literal(children.size)))
    }
    withSession(extensions) { session =>
      val query = "SELECT json_array(*, json_array(1)) FROM VALUES (1, 'x') AS t(a, b)"
      try {
        Seq(false, true).foreach { singlePass =>
          session.conf.set(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
          session.conf.set(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
          session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")
          val analyzed = session.sql(query).queryExecution.analyzed
          assert(analyzed.resolved, s"singlePass=$singlePass")
          assertSingleProjectLiteral(
            analyzed,
            3,
            s"injected function should receive expanded nested star, singlePass=$singlePass")
          assert(!analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[Star]))),
            s"star should be expanded for the injected function, singlePass=$singlePass")
        }

        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "false")
        assert(
          session.sql(query).collect() === Array(Row(3)),
          "injected replacement should receive both star columns plus the nested array")
      } finally {
        session.conf.unset(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key)
      }
    }
  }

  test("SPARK-59243: injected json_object replacement receives plain nested arguments") {
    // A routed JSON_OBJECT wrapper must keep stock built-in splice metadata out of replacement
    // functions: the replacement should see ordinary key/value expressions, not parser-only tags.
    val extensions = create { extensions =>
      extensions.injectFunction((
        FunctionIdentifier("json_object"),
        new ExpressionInfo("noClass", "json_object"),
        (children: Seq[Expression]) => {
          val hasTaggingExpression = children.exists(_.exists(_.isInstanceOf[TaggingExpression]))
          Literal(if (hasTaggingExpression) "wrapped" else s"plain-${children.length}")
        }))
    }
    withSession(extensions) { session =>
      val queries = Seq(
        "SELECT json_object('a', json_object('b', 1))",
        "SELECT json_object('a' VALUE json_object('b' VALUE 1))",
        "SELECT json_object('a': json_object('b': 1))")
      try {
        Seq(false, true).foreach { singlePass =>
          session.conf.set(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
          session.conf.set(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
          session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")
          queries.foreach { query =>
            val analyzed = session.sql(query).queryExecution.analyzed
            assert(analyzed.resolved, s"singlePass=$singlePass for $query")
            assertSingleProjectLiteral(
              analyzed,
              UTF8String.fromString("plain-2"),
              s"injected replacement should receive plain arguments, singlePass=$singlePass")
          }
        }
      } finally {
        session.conf.unset(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key)
      }
    }
  }

  test("SPARK-59243: injected json_object replacement receives an expanded star") {
    // A routed JSON_OBJECT with a direct star (`'a' VALUE *`) plus a nested JSON_OBJECT sibling
    // goes through `UnresolvedRoutedJsonObject`. If an injected replacement owns `json_object`, the
    // direct star must expand for that replacement instead of taking the stock built-in rejection
    // -- the json_object analog of the nested json_array star case. The replacement returns its
    // argument count, so the flattened list ['a', a, b, 'b', json_object('c' VALUE 1)] yields 5
    // iff the star expanded (the nested object is itself one argument, however it resolves).
    val extensions = create { extensions =>
      extensions.injectFunction((
        FunctionIdentifier("json_object"),
        new ExpressionInfo("noClass", "json_object"),
        (children: Seq[Expression]) => Literal(children.size)))
    }
    withSession(extensions) { session =>
      Seq(
        "SELECT json_object('a' VALUE *, 'b' VALUE json_object('c' VALUE 1)) " +
          "FROM VALUES ('id', 7) AS t(a, b)",
        "SELECT json_object('a': *, 'b': json_object('c': 1)) " +
          "FROM VALUES ('id', 7) AS t(a, b)"
      ).foreach { query =>
        try {
          Seq(false, true).foreach { singlePass =>
            session.conf.set(
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
            session.conf.set(
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
            session.conf.set(
              SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")
            val analyzed = session.sql(query).queryExecution.analyzed
            assert(analyzed.resolved, s"singlePass=$singlePass for $query")
            assertSingleProjectLiteral(
              analyzed,
              5,
              s"injected replacement should receive the expanded star, singlePass=$singlePass")
            assert(!analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[Star]))),
              s"star should be expanded for the injected function, singlePass=$singlePass")
          }

          session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "false")
          assert(
            session.sql(query).collect() === Array(Row(5)),
            s"injected replacement should receive both star columns plus the nested object: $query")
        } finally {
          session.conf.unset(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key)
        }
      }
    }
  }

  test("inject table function") {
    val extensions = create { extensions =>
      extensions.injectTableFunction(MyExtensions.myTableFunction)
    }
    withSession(extensions) { session =>
      // Extension table functions are in the builtin namespace (3-part key)
      val builtinIdent = FunctionIdentifier(
        MyExtensions.myTableFunction._1.funcName.toLowerCase(Locale.ROOT),
        Some(CatalogManager.BUILTIN_NAMESPACE),
        Some(CatalogManager.SYSTEM_CATALOG_NAME))
      assert(session.sessionState.tableFunctionRegistry.lookupFunction(builtinIdent).isDefined)
      val rows = session.sql("SELECT * FROM myTableFunc()").collect()
      assert(rows.length === 2, s"expected 2 rows, got ${rows.length}")
      assert(rows(0).getLong(0) === 0L && rows(1).getLong(0) === 1L)
    }
  }

  test("SPARK-62157: an injected table function named object is listed") {
    val (_, info, builder) = MyExtensions.myTableFunction
    val extensions = create { extensions =>
      extensions.injectTableFunction((FunctionIdentifier("object"), info, builder))
    }
    withSession(extensions) { session =>
      Seq("false", "true").foreach { enabled =>
        session.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, enabled)
        assert(session.sql("SELECT * FROM object()").collect().length == 2)
        assert(session.sql("SHOW FUNCTIONS LIKE 'object'").collect().toSeq == Seq(Row("object")))
        assert(session.catalog.listFunctions().collect().count(_.name == "object") == 1)
      }
      session.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, "false")
      val catalog = session.sessionState.catalog
      assert(catalog.listFunctions("default", "object") ==
        Seq((FunctionIdentifier("object"), "SYSTEM")))
      assert(catalog.lookupFunctionInfo(FunctionIdentifier("object")).getClassName == "noClass")
    }
  }

  case class MyHintRule(spark: SparkSession) extends Rule[LogicalPlan] {
    val MY_HINT_NAME = Set("CONVERT_TO_EMPTY")

    override def apply(plan: LogicalPlan): LogicalPlan =
      plan.resolveOperators {
      case h: UnresolvedHint if MY_HINT_NAME.contains(h.name.toUpperCase(Locale.ROOT)) =>
        LocalRelation(h.output, data = Seq.empty, isStreaming = h.isStreaming)
    }
  }

  private val REDIRECT_SUFFIX = "-redirected"

  /**
   * Rewrites `parquet`.`<path>` to `parquet`.`<path>-redirected`, standing in for an extension
   * that has to adjust path-based relations before their metadata is resolved.
   */
  case class RedirectPathRelation(spark: SparkSession) extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan =
      plan.resolveOperators {
        case u: UnresolvedRelation
            if u.multipartIdentifier.size == 2 &&
              u.multipartIdentifier.head.equalsIgnoreCase("parquet") &&
              !u.multipartIdentifier.last.endsWith(REDIRECT_SUFFIX) =>
          u.copy(multipartIdentifier =
            Seq(u.multipartIdentifier.head, u.multipartIdentifier.last + REDIRECT_SUFFIX))
      }
  }

  /**
   * Replaces a projection that does not already contain a scalar subquery with one over
   * [[IntroducePathSubquery.path]]. [[RedirectPathRelation]] then has to rewrite that relation,
   * which only happens if hint rules run again on subqueries created by an earlier rule.
   */
  case class IntroducePathSubquery(spark: SparkSession) extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperators {
      case project @ Project(projectList, _)
          if IntroducePathSubquery.path.isDefined &&
            !projectList.exists(_.exists(
              _.isInstanceOf[org.apache.spark.sql.catalyst.expressions.ScalarSubquery])) =>
        val path = IntroducePathSubquery.path.get
        val relation = UnresolvedRelation(Seq("parquet", path))
        val countStar = org.apache.spark.sql.catalyst.analysis.UnresolvedFunction(
          Seq("count"),
          Seq(org.apache.spark.sql.catalyst.analysis.UnresolvedStar(None)),
          isDistinct = false)
        val subqueryPlan = Aggregate(Nil, Seq(Alias(countStar, "c")()), relation)
        val scalar = org.apache.spark.sql.catalyst.expressions.ScalarSubquery(subqueryPlan)
        project.copy(projectList = Seq(Alias(scalar, "c")()))
    }
  }

  object IntroducePathSubquery {
    var path: Option[String] = None
  }

  test("inject custom hint rule") {
    withSession(Seq(_.injectHintResolutionRule(MyHintRule))) { session =>
      assert(
        session.range(1).hint("CONVERT_TO_EMPTY").logicalPlan.isInstanceOf[LocalRelation],
        "plan is expected to be a local relation"
      )
    }
  }

  test("SPARK-59574: inject custom hint rule with single-pass resolver") {
    withSession(Seq(_.injectHintResolutionRule(MyHintRule))) { session =>
      session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "true")
      session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")
      assert(
        session.range(1).hint("CONVERT_TO_EMPTY").logicalPlan.isInstanceOf[LocalRelation],
        "plan is expected to be a local relation"
      )
    }
  }

  /**
   * [[Deduplicate]] is not among the operators the single-pass Resolver can resolve, and it is not
   * listed in `ExplicitlyUnsupportedResolverFeature.OPERATORS` either, so a rule that introduces
   * it makes the single-pass resolution fail rather than fall back.
   */
  case class DeduplicatingRule(spark: SparkSession) extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan match {
      case _: Deduplicate => plan
      case _ => Deduplicate(Nil, plan)
    }
  }

  test("SPARK-59574: rule introducing an operator unsupported by single-pass fails resolution") {
    withSession(Seq(_.injectHintResolutionRule(DeduplicatingRule))) { session =>
      session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "true")
      session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")

      checkError(
        exception = intercept[AnalysisException] {
          session.sql("SELECT id FROM VALUES (1), (2) AS t(id)").queryExecution.analyzed
        },
        condition = "UNSUPPORTED_SINGLE_PASS_ANALYZER_FEATURE",
        parameters = Map(
          "feature" ->
            ("class org.apache.spark.sql.catalyst.plans.logical.Deduplicate operator resolution")
        )
      )
    }

    // In dual-run the failure is reported against the fixed-point result rather than falling
    // back, because the plan only becomes unsupported after the guard has already accepted it.
    // Before this change the same query failed too, with LOGICAL_PLAN_COMPARISON_MISMATCH, as
    // only the fixed-point half applied the rule.
    withSession(Seq(_.injectHintResolutionRule(DeduplicatingRule))) { session =>
      session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "false")
      session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
      session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "true")
      session.conf.set(SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key, "1.0")

      val error = intercept[AnalysisException] {
        session.sql("SELECT id FROM VALUES (1), (2) AS t(id)").queryExecution.analyzed
      }
      assert(
        error.getCondition ===
        "HYBRID_ANALYZER_EXCEPTION.SINGLE_PASS_FAILED_FIXED_POINT_SUCCEEDED"
      )
    }
  }

  test("SPARK-59574: injected hint rules are bound by spark.sql.analyzer.maxIterations") {
    val maxIterations = 5
    Seq(false, true).foreach { singlePass =>
      withSession(Seq(_.injectHintResolutionRule(_ => AddLimitAlways))) { session =>
        session.conf.set(SQLConf.ANALYZER_MAX_ITERATIONS.key, maxIterations.toString)
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
        session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")

        // The rule never reaches a fixed point, so both analyzers are expected to stop at
        // spark.sql.analyzer.maxIterations and to report that exact bound in the error.
        val error = intercept[RuntimeException] {
          session.range(1).logicalPlan
        }
        val message = error.getMessage
        assert(
          message.contains(s"Max iterations ($maxIterations) reached for batch Hints"),
          s"unexpected error for singlePass=$singlePass: $message"
        )
        assert(
          message.contains(SQLConf.ANALYZER_MAX_ITERATIONS.key),
          s"unexpected error for singlePass=$singlePass: $message"
        )
      }
    }
  }

  test("SPARK-59574: containing plan's hint batch sees an unprocessed subquery") {
    Seq(false, true).foreach { singlePass =>
      var sawUnprocessedSubquery = false
      case class ObserveThenRename(spark: SparkSession) extends Rule[LogicalPlan] {
        private val original = Seq("nosuch_order_table")

        override def apply(plan: LogicalPlan): LogicalPlan = {
          plan.expressions.foreach { expression =>
            expression.foreach {
              case subquery: org.apache.spark.sql.catalyst.expressions.ScalarSubquery =>
                subquery.plan.foreach {
                  case relation: UnresolvedRelation
                      if relation.multipartIdentifier == original =>
                    sawUnprocessedSubquery = true
                  case _ =>
                }
              case _ =>
            }
          }
          plan.resolveOperators {
            case relation: UnresolvedRelation if relation.multipartIdentifier == original =>
              relation.copy(multipartIdentifier = Seq("nosuch_order_table_renamed"))
          }
        }
      }

      withSession(Seq(_.injectHintResolutionRule(ObserveThenRename))) { session =>
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
        session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")
        intercept[AnalysisException] {
          session.sql("SELECT (SELECT * FROM nosuch_order_table)").queryExecution.analyzed
        }
        assert(sawUnprocessedSubquery, s"subquery was already rewritten (singlePass=$singlePass)")
      }
    }
  }

  test("SPARK-59574: subquery created by a hint rule is rewritten before metadata lookup") {
    Seq(false, true).foreach { singlePass =>
      withSession(Seq(
          _.injectHintResolutionRule(IntroducePathSubquery.apply),
          _.injectHintResolutionRule(RedirectPathRelation))) { session =>
        val dir = Utils.createTempDir()
        try {
          val path = new File(dir, "data").getCanonicalPath
          session.range(1).write.parquet(path)
          session.range(3).write.parquet(path + REDIRECT_SUFFIX)
          IntroducePathSubquery.path = Some(path)
          session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
          session.conf.set(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
          session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")

          assert(session.sql("SELECT 1").head().getLong(0) === 3)
        } finally {
          IntroducePathSubquery.path = None
          Utils.deleteRecursively(dir)
        }
      }
    }
  }

  test("SPARK-59574: injected hint rules honour spark.sql.optimizer.disableHints") {
    Seq(false, true).foreach { singlePass =>
      withSession(Seq(_.injectHintResolutionRule(MyHintRule))) { session =>
        session.conf.set(SQLConf.DISABLE_HINTS.key, "true")
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
        session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")

        // The "Disable Hints" batch removes the hint before the "Hints" batch runs, so the
        // injected rule never sees it and the plan keeps its original shape.
        assert(
          !session.range(1).hint("CONVERT_TO_EMPTY").logicalPlan.isInstanceOf[LocalRelation],
          s"the hint should have been removed before the rule ran (singlePass=$singlePass)"
        )
      }
    }
  }

  test("SPARK-59574: hint rule rewrites path relations") {
    checkHintRuleRewritesPathRelations(singlePass = false, dualRun = false)
  }

  test("SPARK-59574: hint rule rewrites path relations with single-pass resolver") {
    checkHintRuleRewritesPathRelations(singlePass = true, dualRun = false)
  }

  test("SPARK-59574: hint rule rewrites path relations in dual-run") {
    checkHintRuleRewritesPathRelations(singlePass = false, dualRun = true)
  }

  test("SPARK-59574: hint rule rewrites path relations with the resolver enabled tentatively") {
    checkHintRuleRewritesPathRelations(singlePass = false, dualRun = false, tentative = true)
  }

  test("SPARK-59574: hint rule rewrites path relations in a view body") {
    withSession(Seq(_.injectHintResolutionRule(RedirectPathRelation))) { session =>
      val dir = Utils.createTempDir()
      try {
        val path = new File(dir, "data").getCanonicalPath
        session.range(1).write.parquet(path)
        session.range(3).write.parquet(path + REDIRECT_SUFFIX)
        session.sql(s"CREATE VIEW v AS SELECT * FROM parquet.`$path`")

        // The fixed-point Analyzer applies the rules to a view body, because it resolves the body
        // by re-entering the whole Analyzer. Dual-run agrees with it: the single-pass half bails
        // out on the view (see below) and the result is taken from the fixed-point half.
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "false")
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
        session.conf.set(SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key, "1.0")
        Seq(false, true).foreach { dualRun =>
          session.conf.set(
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key,
            dualRun.toString)

          assert(
            session.sql("SELECT count(*) FROM v").head().getLong(0) === 3,
            s"unexpected result for the view body with dualRun=$dualRun"
          )
        }

        // The single-pass Resolver does not support resolving a view body that holds a relation
        // yet, independently of this change, so with the single-pass resolver forced there is no
        // result to compare against. The check is kept to document that this is an unsupported
        // feature and not a wrong answer.
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, "true")
        session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")

        intercept[ExplicitlyUnsupportedResolverFeature] {
          session.sql("SELECT count(*) FROM v").head()
        }
      } finally {
        session.conf.unset(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key)
        session.conf.unset(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key)
        session.conf.unset(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key)
        session.conf.unset(SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key)
        session.sql("DROP VIEW IF EXISTS v")
        Utils.deleteRecursively(dir)
      }
    }
  }

  /**
   * Limits an [[Aggregate]] handed to it as the root, and leaves [[Aggregate]]s deeper in the plan
   * alone. The result of a query therefore depends on which roots the rule was handed.
   */
  case class LimitAggregateRoot(spark: SparkSession) extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan match {
      case aggregate: Aggregate => Limit(Literal(1), aggregate)
      case other => other
    }
  }

  test("SPARK-59574: root-sensitive hint rule sees a CTE query as one plan") {
    // (singlePass, dualRun, tentative)
    Seq((false, false, false), (true, false, false), (false, true, false), (false, false, true))
      .foreach { case (singlePass, dualRun, tentative) =>
        withSession(Seq(_.injectHintResolutionRule(LimitAggregateRoot))) { session =>
          session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
          session.conf.set(
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key,
            dualRun.toString)
          session.conf.set(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key,
            tentative.toString)
          session.conf.set(SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key, "1.0")

          // Both analyzers hand the rule the whole CTE query, whose root is not an Aggregate, so
          // the CTE definition keeps both of its groups. Handing the rule the definition on its
          // own would limit it to one.
          val query =
            """WITH a AS (SELECT id, count(*) AS c FROM VALUES (1), (2) AS t(id) GROUP BY id)
              |SELECT count(*) FROM a""".stripMargin
          assert(
            session.sql(query).head().getLong(0) === 2,
            s"unexpected result for singlePass=$singlePass, dualRun=$dualRun, " +
              s"tentative=$tentative"
          )
        }
      }
  }

  test("SPARK-59574: CTE definitions do not multiply hint rule invocations") {
    val invocations = Seq(false, true).map { singlePass =>
      var count = 0
      case class CountInvocations(spark: SparkSession) extends Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          count += 1
          plan
        }
      }

      withSession(Seq(_.injectHintResolutionRule(CountInvocations))) { session =>
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key, "false")
        session.conf.set(SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key, "false")

        session.sql(
          """WITH a AS (SELECT 1 AS id), b AS (SELECT 2 AS id), c AS (SELECT 3 AS id)
            |SELECT * FROM a UNION ALL SELECT * FROM b UNION ALL SELECT * FROM c""".stripMargin
        ).queryExecution.analyzed
      }
      count
    }

    assert(
      invocations.head == invocations.last,
      s"fixed-point and single-pass invoked the rule ${invocations.mkString(" and ")} times"
    )
  }

  /**
   * Hint resolution rules run before relation metadata is resolved, which is what allows an
   * extension to rewrite a path-based relation - for example to attach storage credentials to it
   * before the files are listed. Redirecting the relation to another directory makes that
   * rewrite observable in the query result.
   */
  private def checkHintRuleRewritesPathRelations(
      singlePass: Boolean,
      dualRun: Boolean,
      tentative: Boolean = false): Unit = {
    withSession(Seq(_.injectHintResolutionRule(RedirectPathRelation))) { session =>
      val dir = Utils.createTempDir()
      try {
        val path = new File(dir, "data").getCanonicalPath
        session.range(1).write.parquet(path)
        session.range(3).write.parquet(path + REDIRECT_SUFFIX)

        session.conf.set(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key, singlePass.toString)
        session.conf.set(
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key,
          dualRun.toString)
        session.conf.set(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key,
          tentative.toString)
        session.conf.set(SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key, "1.0")

        // The rule is expected to have redirected every relation to the directory holding three
        // rows, so a count of one means the original path was listed instead.
        Seq(
          s"SELECT count(*) FROM parquet.`$path`",
          s"WITH cte AS (SELECT * FROM parquet.`$path`) SELECT count(*) FROM cte",
          s"SELECT (SELECT count(*) FROM parquet.`$path`)"
        ).foreach { query =>
          assert(session.sql(query).head().getLong(0) === 3, s"unexpected result for: $query")
        }
      } finally {
        Utils.deleteRecursively(dir)
      }
    }
  }

  test("inject adaptive query prep rule") {
    val extensions = create { extensions =>
      // inject rule that will run during AQE query stage preparation and will add custom tags
      // to the plan
      extensions.injectQueryStagePrepRule(session => MyQueryStagePrepRule())
      // inject rule that will run during AQE query stage optimization and will verify that the
      // custom tags were written in the preparation phase
      extensions.injectColumnar(session =>
        MyColumnarRule(MyNewQueryStageRule(), MyNewQueryStageRule()))
    }
    withSession(extensions) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
      assert(session.sessionState.adaptiveRulesHolder.queryStagePrepRules
        .contains(MyQueryStagePrepRule()))
      assert(session.sessionState.columnarRules.contains(
        MyColumnarRule(MyNewQueryStageRule(), MyNewQueryStageRule())))
      import session.implicits._
      val data = Seq((100L), (200L), (300L)).toDF("vals").repartition(1)
      val df = data.selectExpr("vals + 1")
      df.collect()
    }
  }

  test("inject columnar AQE on") {
    testInjectColumnar(true)
  }

  test("inject columnar AQE off") {
    testInjectColumnar(false)
  }

  test("inject plan normalization rules") {
    val extensions = create { extensions =>
      extensions.injectPlanNormalizationRule { session =>
        org.apache.spark.sql.catalyst.optimizer.PushDownPredicates
      }
    }
    withSession(extensions) { session =>
      import session.implicits._
      val df = Seq((1, "a"), (2, "b")).toDF("i", "s")
      df.select("i").filter($"i" > 1).cache()
      assert(find(df.filter($"i" > 1).select("i").queryExecution.executedPlan) {
        case _: org.apache.spark.sql.execution.columnar.InMemoryTableScanExec => true
        case _ => false
      }.isDefined)
    }
  }

  test("SPARK-39991: AQE should retain column statistics from completed query stages") {
    val extensions = create { extensions =>
      extensions.injectColumnar(_ =>
        MyColumnarRule(PreRuleReplaceAddWithBrokenVersion(), MyPostRule()))
    }
    withSession(extensions) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
      session.conf.set(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key, "-1")
      assert(session.sessionState.columnarRules.contains(
        MyColumnarRule(PreRuleReplaceAddWithBrokenVersion(), MyPostRule())))
      import session.implicits._
      // perform a join to inject a shuffle exchange
      val left = Seq((1, 50L), (2, 100L), (3, 150L)).toDF("l1", "l2")
      val right = Seq((1, 50L), (2, 100L), (3, 150L)).toDF("r1", "r2")
      val data = left.join(right, $"l1" === $"r1")
        // repartitioning avoids having the add operation pushed up into the LocalTableScan
        .repartition(1)
      val df = data.selectExpr("l2 + r2")
      // execute the plan so that the final adaptive plan is available
      df.collect()

      // check that column stats exist
      def findColumnStats(plan: SparkPlan,
          columnStats: ListBuffer[AttributeMap[ColumnStat]]): Unit = {
        plan match {
          case a: AdaptiveSparkPlanExec =>
            findColumnStats(stripAQEPlan(a), columnStats)
          case qs: ShuffleQueryStageExec =>
            columnStats += qs.computeStats().get.attributeStats
            findColumnStats(qs.plan, columnStats)
          case _ =>
            plan.children.foreach(findColumnStats(_, columnStats))
        }
      }

      // check for expected column stats (hard-coded in MyShuffleExchangeExec)
      val columnStats = ListBuffer[AttributeMap[ColumnStat]]()
      findColumnStats(df.queryExecution.executedPlan, columnStats)
      assert(columnStats.length == 3)
      assert(columnStats.forall(s => s.forall {
        case (_, columnStat) => columnStat.distinctCount.contains(BigInt(123))
      }))
    }
  }

  private def testInjectColumnar(enableAQE: Boolean): Unit = {
    def collectPlanSteps(plan: SparkPlan): Seq[Int] = plan match {
      case a: AdaptiveSparkPlanExec =>
        assert(a.toString.startsWith("AdaptiveSparkPlan isFinalPlan=true"))
        collectPlanSteps(a.executedPlan)
      case _ => plan.collect {
        case _: ReplacedRowToColumnarExec => 1
        case _: ColumnarProjectExec => 10
        case _: ColumnarToRowExec => 100
        case s: QueryStageExec => collectPlanSteps(s.plan).sum
        case _: MyShuffleExchangeExec => 1000
        case _: MyBroadcastExchangeExec => 10000
      }
    }

    val extensions = create { extensions =>
      extensions.injectColumnar(session =>
        MyColumnarRule(PreRuleReplaceAddWithBrokenVersion(), MyPostRule()))
    }
    withSession(extensions) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, enableAQE)
      assert(session.sessionState.columnarRules.contains(
        MyColumnarRule(PreRuleReplaceAddWithBrokenVersion(), MyPostRule())))
      import session.implicits._
      // perform a join to inject a broadcast exchange
      val left = Seq((1, 50L), (2, 100L), (3, 150L)).toDF("l1", "l2")
      val right = Seq((1, 50L), (2, 100L), (3, 150L)).toDF("r1", "r2")
      val data = left.join(right, $"l1" === $"r1")
        // repartitioning avoids having the add operation pushed up into the LocalTableScan
        .repartition(1)
      val df = data.selectExpr("l2 + r2")
      // execute the plan so that the final adaptive plan is available when AQE is on
      df.collect()
      val found = collectPlanSteps(df.queryExecution.executedPlan).sum
      // 1 MyBroadcastExchangeExec
      // 1 MyShuffleExchangeExec
      // 1 ColumnarToRowExec
      // 2 ColumnarProjectExec
      // 1 ReplacedRowToColumnarExec
      // so 11121 is expected.
      assert(found == 11121)

      // Verify that we get back the expected, wrong, result
      val result = df.collect()
      assert(result(0).getLong(0) == 101L) // Check that broken columnar Add was used.
      assert(result(1).getLong(0) == 201L)
      assert(result(2).getLong(0) == 301L)

      withTempPath { path =>
        val e = intercept[Exception](df.write.parquet(path.getCanonicalPath))
        assert(e.getMessage == "columnar write")
      }
    }
  }

  test("reset column vectors") {
    val session = SparkSession.builder()
      .master("local[1]")
      .config(COLUMN_BATCH_SIZE.key, 2)
      .withExtensions { extensions =>
        extensions.injectColumnar(session =>
          MyColumnarRule(PreRuleReplaceAddWithBrokenVersion(), MyPostRule())) }
      .getOrCreate()

    try {
      assert(session.sessionState.columnarRules.contains(
        MyColumnarRule(PreRuleReplaceAddWithBrokenVersion(), MyPostRule())))
      import session.implicits._

      val input = Seq((100L), (200L), (300L))
      val data = input.toDF("vals").repartition(1)
      val df = data.selectExpr("vals + 1")
      val result = df.collect()
      assert(result sameElements input.map(x => Row(x + 2)))
    } finally {
      stop(session)
    }
  }

  test("use custom class for extensions") {
    val session = SparkSession.builder()
      .master("local[1]")
      .config(SPARK_SESSION_EXTENSIONS.key, classOf[MyExtensions].getCanonicalName)
      .getOrCreate()
    try {
      assert(session.sessionState.planner.strategies.contains(MySparkStrategy(session)))
      assert(session.sessionState.analyzer.extendedResolutionRules.contains(MyRule(session)))
      assert(session.sessionState.analyzer.postHocResolutionRules.contains(MyRule(session)))
      assert(session.sessionState.analyzer.extendedCheckRules.contains(MyCheckRule(session)))
      assert(session.sessionState.optimizer.batches.flatMap(_.rules).contains(MyRule(session)))
      assert(session.sessionState.sqlParser.isInstanceOf[MyParser])
      // Extension functions are in the builtin namespace (3-part key)
      val builtinIdent = FunctionIdentifier(
        MyExtensions.myFunction._1.funcName.toLowerCase(Locale.ROOT),
        Some(CatalogManager.BUILTIN_NAMESPACE),
        Some(CatalogManager.SYSTEM_CATALOG_NAME))
      assert(session.sessionState.functionRegistry.lookupFunction(builtinIdent).isDefined)
      assert(session.sessionState.columnarRules.contains(
        MyColumnarRule(PreRuleReplaceAddWithBrokenVersion(), MyPostRule())))
    } finally {
      stop(session)
    }
  }

  test("use multiple custom class for extensions in the specified order") {
    val session = SparkSession.builder()
      .master("local[1]")
      .config(SPARK_SESSION_EXTENSIONS.key, Seq(
        classOf[MyExtensions2].getCanonicalName,
        classOf[MyExtensions].getCanonicalName).mkString(","))
      .getOrCreate()
    try {
      assert(session.sessionState.planner.strategies.containsSlice(
        Seq(MySparkStrategy2(session), MySparkStrategy(session))))
      val orderedRules = Seq(MyRule2(session), MyRule(session))
      val orderedCheckRules = Seq(MyCheckRule2(session), MyCheckRule(session))
      val parser = MyParser(session, CatalystSqlParser)
      assert(session.sessionState.analyzer.extendedResolutionRules.containsSlice(orderedRules))
      assert(session.sessionState.analyzer.postHocResolutionRules.containsSlice(orderedRules))
      assert(session.sessionState.analyzer.extendedCheckRules.containsSlice(orderedCheckRules))
      assert(session.sessionState.optimizer.batches.flatMap(_.rules).filter(orderedRules.contains)
        .containsSlice(orderedRules ++ orderedRules)) // The optimizer rules are duplicated
      assert(session.sessionState.sqlParser === parser)
      // Extension functions are in the builtin namespace (3-part key)
      val builtinIdent1 = FunctionIdentifier(
        MyExtensions.myFunction._1.funcName.toLowerCase(Locale.ROOT),
        Some(CatalogManager.BUILTIN_NAMESPACE),
        Some(CatalogManager.SYSTEM_CATALOG_NAME))
      val builtinIdent2 = FunctionIdentifier(
        MyExtensions2.myFunction._1.funcName.toLowerCase(Locale.ROOT),
        Some(CatalogManager.BUILTIN_NAMESPACE),
        Some(CatalogManager.SYSTEM_CATALOG_NAME))
      assert(session.sessionState.functionRegistry.lookupFunction(builtinIdent1).isDefined)
      assert(session.sessionState.functionRegistry.lookupFunction(builtinIdent2).isDefined)
    } finally {
      stop(session)
    }
  }

  test("allow an extension to be duplicated") {
    val session = SparkSession.builder()
      .master("local[1]")
      .config(SPARK_SESSION_EXTENSIONS.key, Seq(
        classOf[MyExtensions].getCanonicalName,
        classOf[MyExtensions].getCanonicalName).mkString(","))
      .getOrCreate()
    try {
      assert(session.sessionState.planner.strategies.count(_ === MySparkStrategy(session)) === 2)
      assert(session.sessionState.analyzer.extendedResolutionRules.count(_ === MyRule(session)) ===
        2)
      assert(session.sessionState.analyzer.postHocResolutionRules.count(_ === MyRule(session)) ===
        2)
      assert(session.sessionState.analyzer.extendedCheckRules.count(_ === MyCheckRule(session)) ===
        2)
      assert(session.sessionState.optimizer.batches.flatMap(_.rules)
        .count(_ === MyRule(session)) === 4) // The optimizer rules are duplicated
      val outerParser = session.sessionState.sqlParser
      assert(outerParser.isInstanceOf[MyParser])
      assert(outerParser.asInstanceOf[MyParser].delegate.isInstanceOf[MyParser])
      // Extension functions are in the builtin namespace (3-part key)
      val builtinIdent = FunctionIdentifier(
        MyExtensions.myFunction._1.funcName.toLowerCase(Locale.ROOT),
        Some(CatalogManager.BUILTIN_NAMESPACE),
        Some(CatalogManager.SYSTEM_CATALOG_NAME))
      assert(session.sessionState.functionRegistry.lookupFunction(builtinIdent).isDefined)
    } finally {
      stop(session)
    }
  }

  test("SPARK-60483: use the operator default list ahead of user extensions") {
    val session = SparkSession.builder()
      .master("local[1]")
      .config(SPARK_SESSION_EXTENSIONS_DEFAULT_LIST.key, classOf[MyExtensions].getCanonicalName)
      .config(SPARK_SESSION_EXTENSIONS.key, classOf[MyExtensions2].getCanonicalName)
      .getOrCreate()
    try {
      val orderedRules = Seq(MyRule(session), MyRule2(session))
      val orderedCheckRules = Seq(MyCheckRule(session), MyCheckRule2(session))
      assert(session.sessionState.analyzer.extendedResolutionRules.containsSlice(orderedRules))
      assert(session.sessionState.analyzer.extendedCheckRules.containsSlice(orderedCheckRules))
      assert(session.sessionState.planner.strategies.containsSlice(
        Seq(MySparkStrategy(session), MySparkStrategy2(session))))
    } finally {
      stop(session)
    }
  }

  test("SPARK-60483: use the operator default list when user extensions are unset") {
    val session = SparkSession.builder()
      .master("local[1]")
      .config(SPARK_SESSION_EXTENSIONS_DEFAULT_LIST.key, classOf[MyExtensions].getCanonicalName)
      .getOrCreate()
    try {
      assert(session.sessionState.analyzer.extendedResolutionRules.contains(MyRule(session)))
      assert(session.sessionState.planner.strategies.contains(MySparkStrategy(session)))
    } finally {
      stop(session)
    }
  }

  test("SPARK-60483: an extension listed by both the operator and the user is applied once") {
    // De-duplicated across the two lists; the next test pins which position is kept and that
    // repeats in spark.sql.extensions stay.
    val session = SparkSession.builder()
      .master("local[1]")
      .config(SPARK_SESSION_EXTENSIONS_DEFAULT_LIST.key, classOf[MyExtensions].getCanonicalName)
      .config(SPARK_SESSION_EXTENSIONS.key, classOf[MyExtensions].getCanonicalName)
      .getOrCreate()
    try {
      assert(session.sessionState.analyzer.extendedResolutionRules.count(_ === MyRule(session)) ===
        1)
    } finally {
      stop(session)
    }
  }

  test("SPARK-60483: a shared extension is applied last-win with user-list repeats kept") {
    // The shared extension must run only at its user-list positions; plain concatenation,
    // first-win, and whole-list distinct all give a different rule order here.
    val warnings = withExtensionLists(
        Seq(classOf[MyExtensions]),
        Seq(classOf[MyExtensions], classOf[MyExtensions2], classOf[MyExtensions])) { session =>
      val rules = session.sessionState.analyzer.extendedResolutionRules
      assert(rules.filter(r => r == MyRule(session) || r == MyRule2(session)) ===
        Seq(MyRule(session), MyRule2(session), MyRule(session)))
    }
    // One warning per class, not one per user-list occurrence.
    assert(warnings.size === 1)
  }

  /**
   * Runs `f` on a session built from the two extension lists and returns the logged warnings
   * about an entry listed in both.
   */
  private def withExtensionLists(
      defaultList: Seq[Class[_]],
      userList: Seq[Class[_]] = Seq.empty)(f: SparkSession => Unit): Seq[String] = {
    val appender = new LogAppender("SPARK-61843 extension lists")
    withLogAppender(appender) {
      val builder = SparkSession.builder()
        .master("local[1]")
        .config(SPARK_SESSION_EXTENSIONS_DEFAULT_LIST.key,
          defaultList.map(_.getCanonicalName).mkString(","))
      if (userList.nonEmpty) {
        builder.config(SPARK_SESSION_EXTENSIONS.key, userList.map(_.getCanonicalName).mkString(","))
      }
      val session = builder.getOrCreate()
      try f(session) finally stop(session)
    }
    appender.loggingEvents.filter(_.getLevel == Level.WARN).map(_.getMessage.getFormattedMessage)
      .filter(m => m.contains(SPARK_SESSION_EXTENSIONS_DEFAULT_LIST.key) &&
        m.contains(s"appears in ${SPARK_SESSION_EXTENSIONS.key}.")).toSeq
  }

  test("SPARK-61843: repeats inside the default list are applied as listed") {
    // Only an entry listed in both configs is de-duplicated.
    val warnings = withExtensionLists(
        Seq(classOf[MyExtensions], classOf[MyExtensions]), Seq(classOf[MyExtensions2])) { session =>
      val rules = session.sessionState.analyzer.extendedResolutionRules
      assert(rules.filter(r => r == MyRule(session) || r == MyRule2(session)) ===
        Seq(MyRule(session), MyRule(session), MyRule2(session)))
    }
    assert(warnings.isEmpty)
  }

  test("SPARK-61843: an entry in both lists is dropped from the default list and warned once") {
    val warnings = withExtensionLists(
        Seq(classOf[MyExtensions], classOf[MyExtensions]), Seq(classOf[MyExtensions])) { session =>
      assert(
        session.sessionState.analyzer.extendedResolutionRules.count(_ === MyRule(session)) === 1)
    }
    // One warning per class, not one per default-list occurrence.
    assert(warnings.size === 1)
    // Every class listed in both configs is warned about, not just the first.
    val shared = Seq(classOf[MyExtensions], classOf[MyExtensions2])
    val sharedWarnings = withExtensionLists(shared, shared)(_ => ())
    // The trailing space keeps MyExtensions from also matching the MyExtensions2 warning.
    assert(shared.map(c => sharedWarnings.count(_.contains(c.getCanonicalName + " "))) ===
      Seq(1, 1))
  }

  test("SPARK-61843: spark.sql.extensions shows only the user list") {
    // SET is parsed by SparkSqlParser, so use an extension whose parser, if any, delegates to it.
    val ext = classOf[MyExtensions2Duplicate]
    val key = SPARK_SESSION_EXTENSIONS.key
    withExtensionLists(Seq(ext)) { session =>
      // The default list alone applies the extension.
      assert(session.sql("SELECT myFunction2()").head().getInt(0) === 5)
      assert(session.conf.getOption(key).isEmpty)
      assert(session.sql(s"SET $key").collect() === Array(Row(key, "<undefined>")))
    }
    withExtensionLists(Seq(ext), Seq(ext)) { session =>
      assert(session.conf.getOption(key) === Some(ext.getCanonicalName))
      assert(session.sql(s"SET $key").collect() === Array(Row(key, ext.getCanonicalName)))
    }
    // Both lists on the SparkConf that creates the SparkContext, as spark-defaults.conf and
    // --conf do, so a combined list written back into that conf would show up here.
    val sc = new SparkContext(new SparkConf().setMaster("local[1]").setAppName("test")
      .set(SPARK_SESSION_EXTENSIONS_DEFAULT_LIST.key, classOf[MyExtensions].getCanonicalName)
      .set(key, ext.getCanonicalName))
    try {
      val session = SparkSession.builder().getOrCreate()
      try {
        assert(session.sparkContext eq sc)
        assert(session.sessionState.analyzer.extendedResolutionRules.contains(MyRule(session)))
        assert(session.conf.getOption(key) === Some(ext.getCanonicalName))
        assert(session.sql(s"SET $key").collect() === Array(Row(key, ext.getCanonicalName)))
      } finally {
        stop(session)
      }
    } finally {
      // Also stops the context if the session could not be created.
      sc.stop()
    }
  }

  test("SPARK-61843: the default list cannot be set at runtime") {
    val key = SPARK_SESSION_EXTENSIONS_DEFAULT_LIST.key
    val value = classOf[MyExtensions].getCanonicalName
    withSession(Seq.empty) { session =>
      Seq[() => Unit](
        () => session.sql(s"SET $key=$value"),
        () => session.conf.set(key, value),
        () => session.conf.unset(key)).foreach { modify =>
        checkError(
          exception = intercept[AnalysisException](modify()),
          condition = "CANNOT_MODIFY_STATIC_CONFIG",
          parameters = Map("key" -> s"\"${key}\""))
      }
    }
  }

  test("use the last registered function name when there are duplicates") {
    val session = SparkSession.builder()
      .master("local[1]")
      .config(SPARK_SESSION_EXTENSIONS.key, Seq(
        classOf[MyExtensions2].getCanonicalName,
        classOf[MyExtensions2Duplicate].getCanonicalName).mkString(","))
      .getOrCreate()
    try {
      // Extension functions are in the builtin namespace (3-part key); last registered wins
      val builtinIdent = FunctionIdentifier(
        "myfunction2",
        Some(CatalogManager.BUILTIN_NAMESPACE),
        Some(CatalogManager.SYSTEM_CATALOG_NAME))
      val lastRegistered = session.sessionState.functionRegistry.lookupFunctionBuilder(builtinIdent)
      assert(lastRegistered.isDefined)
      assert(lastRegistered.get !== MyExtensions2.myFunction._3)
      assert(lastRegistered.get === MyExtensions2Duplicate.myFunction._3)
    } finally {
      stop(session)
    }
  }

  test("SPARK-35380: Loading extensions from ServiceLoader") {
    val builder = SparkSession.builder().master("local[1]")

    Seq(None, Some(classOf[YourExtensions].getName)).foreach { ext =>
      ext.foreach(builder.config(SPARK_SESSION_EXTENSIONS.key, _))
      val session = builder.getOrCreate()
      try {
        assert(session.sql("select get_fake_app_name()").head().getString(0) === "Fake App Name")
      } finally {
        stop(session)
      }
    }
  }

  test("SPARK-35673: user-defined hint and unrecognized hint in subquery") {
    withSession(Seq(_.injectPostHocResolutionRule(MyHintRule))) { session =>
      // unrecognized hint
      QueryTest.checkAnswer(
        session.sql(
          """
            |SELECT *
            |FROM (
            |    SELECT /*+ some_random_hint_that_does_not_exist */ 42
            |)
            |""".stripMargin),
        Row(42) :: Nil)

      // user-defined hint
      QueryTest.checkAnswer(
        session.sql(
          """
            |SELECT *
            |FROM (
            |    SELECT /*+ CONVERT_TO_EMPTY */ 42
            |)
            |""".stripMargin),
        Nil)
    }
  }

  test("SPARK-37202: temp view refers a inject function") {
    val extensions = create { extensions =>
      extensions.injectFunction(MyExtensions.myFunction)
    }
    withSession(extensions) { session =>
      session.sql("CREATE TEMP VIEW v AS SELECT myFunction(a) FROM VALUES(1), (2) t(a)")
      session.sql("SELECT * FROM v")
    }
  }

  test("SPARK-38697: Extend SparkSessionExtensions to inject rules into AQE Optimizer") {
    def executedPlan(df: Dataset[java.lang.Long]): SparkPlan = {
      assert(df.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])
      stripAQEPlan(df.queryExecution.executedPlan)
    }
    val extensions = create { extensions =>
      extensions.injectRuntimeOptimizerRule(_ => AddLimit)
    }
    withSession(extensions) { session =>
      assert(session.sessionState.adaptiveRulesHolder.runtimeOptimizerRules.contains(AddLimit))

      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        val df = session.range(2).repartition()
        assert(!executedPlan(df).isInstanceOf[CollectLimitExec])
        df.collect()
        assert(executedPlan(df).isInstanceOf[CollectLimitExec])
      }
    }
  }

  test("SPARK-42963: Extend SparkSessionExtensions to inject rules into AQE query stage " +
    "optimizer") {
    val extensions = create { extensions =>
      extensions.injectQueryStageOptimizerRule(_ => RequireAtLeaseTwoPartitions)
    }
    withSession(extensions) { session =>
      assert(session.sessionState.adaptiveRulesHolder.queryStageOptimizerRules
        .contains(RequireAtLeaseTwoPartitions))
      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3") {
        val df = session.range(1).repartition()
        df.collect()
        assert(df.rdd.partitions.length == 3)
      }
    }
  }

  test("SPARK-46170: Support inject adaptive query post planner strategy rules in " +
    "SparkSessionExtensions") {
    val extensions = create { extensions =>
      extensions.injectQueryPostPlannerStrategyRule(_ => MyQueryPostPlannerStrategyRule)
    }
    withSession(extensions) { session =>
      assert(session.sessionState.adaptiveRulesHolder.queryPostPlannerStrategyRules
        .contains(MyQueryPostPlannerStrategyRule))
      import session.implicits._
      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
        val input = Seq(10, 20, 10).toDF("c1")
        val df = input.groupBy("c1").count()
        df.collect()
        assert(df.rdd.partitions.length == 1)
        assert(collectFirst(df.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec if s.outputPartitioning == SinglePartition => true
        }.isDefined)
        assert(collectFirst(df.queryExecution.executedPlan) {
          case _: SortExec => true
        }.isDefined)
      }
    }
  }

  /**
   * Prepares a plan whose `UnionExec` was made by an injected rule, then turns
   * `UNION_OUTPUT_PARTITIONING` off and reads that node again. A union the `StampUnionDecisions`
   * barrier following the hook reached keeps answering from the decision it was prepared with; one
   * that reached no barrier and no snapshot pass has nothing to answer from, so this read derives
   * an answer from the conf as it is now and comes back `UnknownPartitioning`. `UnionCodegenSuite`
   * covers the stamping itself by calling the rule directly, so it stays green if one of the
   * post-hook listings is dropped; these pin the post-hook stamping in each pipeline.
   */
  private def checkInjectedUnionIsStamped(
      extensions: Seq[SparkSessionExtensionsProvider], aqeEnabled: Boolean): Unit = {
    withSession(extensions) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, aqeEnabled)
      // The union ends up over the projection above a repartition by `k`, so it has a concrete
      // partitioning to pass through. A filter would not do: `PushPredicateThroughNonJoin` pushes
      // it below the exchange.
      val df = session.range(0, 20, 1, 2).selectExpr("id % 5 AS k", "id AS v")
        .repartition(4, col("k")).selectExpr("k", "v + 1 AS w")
      // Also what makes the final adaptive plan available in the two AQE cases. `w` is `id + 1`, so
      // a union that dropped or duplicated a row would show up here.
      assert(df.collect().map(_.getLong(1)).sorted.toSeq == (1L to 20L).toSeq,
        "the injected union must not drop or duplicate rows")

      val unions = collect(df.queryExecution.executedPlan) { case u: UnionExec => u }
      assert(unions.size == 1, s"expected the one union the rule adds, got ${unions.size}")
      val union = unions.head
      val prepared = union.outputPartitioning
      assert(!prepared.isInstanceOf[UnknownPartitioning],
        s"this union must be prepared partitioning-aware, got $prepared")

      session.conf.set(SQLConf.UNION_OUTPUT_PARTITIONING.key, false)
      assert(union.outputPartitioning == prepared,
        "no barrier stamped the union the rule added, so this conf change decided it: " +
          s"${union.outputPartitioning}")
    }
  }

  test("SPARK-59122: the barrier after the injected columnar rules stamps a union they added") {
    checkInjectedUnionIsStamped(
      create(_.injectColumnar(_ => WrapRootInUnionColumnarRule)), aqeEnabled = false)
  }

  test("SPARK-59122: a union an injected query stage prep rule adds is stamped before execution") {
    // The barrier in `postStageCreationRules` stands behind the one after the prep rules, so the
    // conf flip in `checkInjectedUnionIsStamped` cannot tell them apart. What only the earlier one
    // can do is have the answer ready for the stage optimizers, which run in between and read it:
    // `CoalesceShufflePartitions` asks whether a union's children have to be coalesced as one
    // group. `ObserveUnionPartitioning` reads the node from there, so removing the earlier barrier
    // fails this case.
    val seen = ListBuffer.empty[Partitioning]
    checkInjectedUnionIsStamped(
      create { extensions =>
        extensions.injectQueryStagePrepRule(_ => WrapRootInUnion)
        extensions.injectQueryStageOptimizerRule(_ => ObserveUnionPartitioning(seen))
      }, aqeEnabled = true)
    assert(seen.nonEmpty, "the stage optimizers must have seen the union")
    assert(!seen.exists(_.isInstanceOf[UnknownPartitioning]),
      s"the barrier after the prep rules must decide before the stage optimizers read: $seen")
  }

  test("SPARK-59122: the barrier in AQE post stage creation stamps a union added there") {
    // With AQE on, the columnar rules reach this plan only through `postStageCreationRules`: the
    // root of the plan `QueryExecution.preparations` hands them is `AdaptiveSparkPlanExec`, which
    // `WrapRootInUnion` leaves alone. An injected stage-optimizer rule runs ahead of the same
    // barrier, so it needs no case of its own.
    checkInjectedUnionIsStamped(
      create(_.injectColumnar(_ => WrapRootInUnionColumnarRule)), aqeEnabled = true)
  }

  test("SPARK-59122: a union one injected prep rule adds is recorded before the next one reads") {
    // The barrier sits after the whole injected list, so between two of them a fresh union used to
    // have no record and answered live. A rule planning requirements over it could then elide an
    // exchange over a concrete partitioning while the barrier stamped the preparation's value and
    // execution concatenated, which puts one group in two partitions.
    // `SnapshotUnionPreparationConf.before` lists a snapshot pass ahead of each injected rule.
    val seen = ListBuffer.empty[Partitioning]
    checkInjectedUnionIsStamped(
      create { extensions =>
        extensions.injectQueryStagePrepRule(_ => WrapRootInUnion)
        extensions.injectQueryStagePrepRule(_ => ObserveUnionPartitioning(seen))
      }, aqeEnabled = true)
    assert(seen.nonEmpty, "the second prep rule must have seen the union")
    assert(!seen.exists(_.isInstanceOf[UnknownPartitioning]),
      s"the snapshot pass between the two rules must have recorded the conf: $seen")
  }

  test("SPARK-59122: a union an injected post planner strategy rule adds is recorded next") {
    // These rules run before `ensureRequirements`, so a reader among them can still drop an
    // exchange over a union another of them created, which makes this the injected list where the
    // window costs wrong rows rather than a lost fusion.
    val seen = ListBuffer.empty[Partitioning]
    checkInjectedUnionIsStamped(
      create { extensions =>
        extensions.injectQueryPostPlannerStrategyRule(_ => WrapRootInUnion)
        extensions.injectQueryPostPlannerStrategyRule(_ => ObserveUnionPartitioning(seen))
      }, aqeEnabled = true)
    assert(seen.nonEmpty, "the second post planner strategy rule must have seen the union")
    assert(!seen.exists(_.isInstanceOf[UnknownPartitioning]),
      s"the snapshot pass between the two rules must have recorded the conf: $seen")
  }

  test("SPARK-59122: a union one injected stage optimizer rule adds is recorded before the next") {
    // These rules are folded over inside `optimizeQueryStage`, which has no list to put a pass
    // into, so the record is written on each rule result that changed the plan. What this case
    // reads is the next rule; the `ValidateRequirements` check in the same fold answers from the
    // same write, and reaching it takes an injected rule that is itself an `AQEShuffleReadRule`,
    // since the built-in ones are listed ahead of the injected list.
    val seen = ListBuffer.empty[Partitioning]
    withSession(create { extensions =>
      extensions.injectQueryStageOptimizerRule(_ => WrapRootInUnion)
      extensions.injectQueryStageOptimizerRule(_ => ObserveUnionPartitioning(seen))
    }) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
      val df = session.range(0, 20, 1, 2).selectExpr("id % 5 AS k", "id AS v")
        .repartition(4, col("k")).selectExpr("k", "v + 1 AS w")
      assert(df.collect().map(_.getLong(1)).sorted.toSeq == (1L to 20L).toSeq,
        "the injected union must not drop or duplicate rows")
      // These rules run on each stage's plan as well, and the union the first one adds inside the
      // shuffle stands over a range, which has nothing to pass through either way.
      assert(seen.exists(!_.isInstanceOf[UnknownPartitioning]),
        s"the union over the shuffle read must answer from the recorded conf: $seen")
    }
  }

  test("SPARK-59122: a union one injected columnar rule adds is recorded before the next") {
    // The injected columnar rules share one `ApplyColumnarRulesAndInsertTransitions`, so the record
    // rides on each rule's own transitions, one override per phase. The post transitions run in
    // reverse list order and the pre transitions in list order, so each phase needs the rule that
    // adds the union injected at the other end.
    Seq(false, true).foreach { aqeEnabled =>
      val post = ListBuffer.empty[Partitioning]
      checkInjectedUnionIsStamped(
        create { extensions =>
          extensions.injectColumnar(_ => ObserveUnionPartitioningColumnarRule(post))
          extensions.injectColumnar(_ => WrapRootInUnionColumnarRule)
        }, aqeEnabled)
      val pre = ListBuffer.empty[Partitioning]
      checkInjectedUnionIsStamped(
        create { extensions =>
          extensions.injectColumnar(_ => WrapRootInUnionPreColumnarRule)
          extensions.injectColumnar(_ => ObserveUnionPartitioningPreColumnarRule(pre))
        }, aqeEnabled)
      Seq("post" -> post, "pre" -> pre).foreach { case (phase, seen) =>
        assert(seen.nonEmpty,
          s"the second columnar rule must have seen the union, $phase, aqe=$aqeEnabled")
        assert(!seen.exists(_.isInstanceOf[UnknownPartitioning]),
          s"the record must ride behind the rule that added it, $phase, aqe=$aqeEnabled: $seen")
      }
    }
  }

  test("SPARK-59122: the codegen conf is recorded for a prep rule after the one that added it") {
    // The same window, read through the codegen gate rather than the partitioning. The repartition
    // is what makes AQE engage at all; it is round-robin, so the union above it has nothing to pass
    // through and stays plain, which leaves its gate turning on the codegen confs. Only enablement
    // is observable here: a one-child union is under any legal `maxChildren`, which cannot go below
    // two, so `UnionCodegenSuite` pins that field on a union of three.
    val seen = ListBuffer.empty[Boolean]
    withSession(create { extensions =>
      extensions.injectQueryStagePrepRule(_ => WrapRootInUnion)
      extensions.injectQueryStagePrepRule(_ => ObserveUnionSupportCodegen(seen))
    }) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
      val df = session.range(0, 20, 1, 2).repartition(2).selectExpr("id + 1 AS w")
      assert(df.collect().map(_.getLong(0)).sorted.toSeq == (1L to 20L).toSeq,
        "the injected union must not drop or duplicate rows")
      assert(seen.nonEmpty, "the second prep rule must have seen the union")
      assert(seen.forall(identity),
        s"the snapshot pass between the two rules must have recorded the codegen conf: $seen")
    }
  }

  test("SPARK-59122: an injected shuffle read rule's union is recorded before validation") {
    // The other consumer inside `optimizeQueryStage`. For an `AQEShuffleReadRule` the fold checks
    // the rewrite with `ValidateRequirements` and keeps the plan from before the rule when it
    // fails, so a union the rule put under the aggregate is present afterwards only if the check
    // saw the recorded conf. The flip lands after the wrapper read its snapshot, so the live value
    // says the union concatenates while the record says it passes the partitioning through.
    withSession(create(_.injectQueryStageOptimizerRule(_ => WrapAggChildInUnion))) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
      session.conf.set(SQLConf.UNION_OUTPUT_PARTITIONING.key, true)
      val df = session.range(0, 20, 1, 2).selectExpr("id % 5 AS k").groupBy("k").count()
      assert(df.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])

      session.conf.set(SQLConf.UNION_OUTPUT_PARTITIONING.key, false)
      assert(df.collect().map(r => (r.getLong(0), r.getLong(1))).sortBy(_._1).toSeq ==
        (0L until 5L).map((_, 4L)), "the injected union must not drop or duplicate rows")

      val unions = collect(df.queryExecution.executedPlan) { case u: UnionExec => u }
      assert(unions.size == 1,
        "the aggregate's requirement must have been judged against the recorded conf, or the " +
          s"rewrite was dropped, got\n${df.queryExecution.executedPlan}")
    }
  }

  test("SPARK-59122: the barrier in AQE post stage creation stamps from the adaptive snapshot") {
    // The cases above leave the conf where it is until their barriers have run, so one answering
    // from a read of its own rather than the snapshot `AdaptiveSparkPlanExec` took at construction
    // would pass them too. Here the two differ: the flip lands after the wrapper is built and
    // before the stage carrying the injected union is created. This is where it can be seen, since
    // the rules listed per stage are the ones built anew each time; the lists that run per
    // re-planning round are built once, with the snapshot, so a barrier in them cannot take a
    // later value to begin with.
    withSession(create(_.injectColumnar(_ => WrapRootInUnionColumnarRule))) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
      session.conf.set(SQLConf.UNION_OUTPUT_PARTITIONING.key, true)
      val df = session.range(0, 20, 1, 2).selectExpr("id % 5 AS k", "id AS v")
        .repartition(4, col("k")).selectExpr("k", "v + 1 AS w")
      // Constructing the wrapper is what reads AQE's snapshot.
      assert(df.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])

      session.conf.set(SQLConf.UNION_OUTPUT_PARTITIONING.key, false)
      // The stages, the columnar rules and the barrier behind them all run here.
      assert(df.collect().map(_.getLong(1)).sorted.toSeq == (1L to 20L).toSeq,
        "the injected union must not drop or duplicate rows")

      val unions = collect(df.queryExecution.executedPlan) { case u: UnionExec => u }
      assert(unions.size == 1, s"expected the one union the rule adds, got ${unions.size}")
      assert(!unions.head.outputPartitioning.isInstanceOf[UnknownPartitioning],
        "the barrier must stamp from the snapshot, not from the value the conf holds when it " +
          s"runs, got ${unions.head.outputPartitioning}")
    }
  }

  test("SPARK-59122: a late AQE barrier records the codegen confs the wrapper was built with") {
    // The same divergence read through the codegen gate. A barrier taking the value the conf holds
    // when it runs would record fusion as out, so nothing would fuse and the copy of the union
    // inside the shell would carry no `numOutputRows`. Round-robin children, so the union has
    // nothing to pass through and stays plain, which is what leaves its gate on these two confs.
    withSession(create(_.injectColumnar(_ => RebuildRootUnionColumnarRule))) { session =>
      session.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, true)
      Seq(
        "enablement" -> (SQLConf.WHOLESTAGE_UNION_CODEGEN_ENABLED.key -> "false"),
        "the child cap" -> (SQLConf.WHOLESTAGE_UNION_MAX_CHILDREN.key -> "2")
      ).foreach { case (what, (key, flipped)) =>
        session.conf.set(SQLConf.WHOLESTAGE_UNION_CODEGEN_ENABLED.key, "true")
        // Three children, so that a cap of two excludes this union; the cap cannot go below two.
        session.conf.set(SQLConf.WHOLESTAGE_UNION_MAX_CHILDREN.key, "3")
        val df = session.range(0, 20, 1, 2).repartition(2)
          .union(session.range(20, 40, 1, 2).repartition(2))
          .union(session.range(40, 60, 1, 2).repartition(2))
        assert(df.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])

        session.conf.set(key, flipped)
        assert(df.collect().map(_.longValue()).sorted.toSeq == (0L until 60L).toSeq,
          "the rebuilt union must not drop or duplicate rows")

        val fused = collect(df.queryExecution.executedPlan) { case w: WholeStageCodegenExec => w }
          .flatMap(_.collect { case u: UnionExec => u })
        assert(fused.size == 1, s"the rebuilt union must fuse with $what flipped, got\n" +
          df.queryExecution.executedPlan)
        assert(fused.head.children.forall(_.isInstanceOf[InputAdapter]),
          s"expected the copy inside the shell, got ${fused.head.children.map(_.getClass)}")
        assert(fused.head.metrics("numOutputRows").value == 60,
          s"the copy inside the shell must count the rows with $what flipped")
      }
    }
  }

  test("custom aggregate hint") {
    // The custom hint allows us to replace the aggregate (without grouping keys) with just
    // Literal.
    withSession(Seq(_.injectHintResolutionRule(CustomAggregateHintResolutionRule),
      _.injectOptimizerRule(CustomAggregateRule))) { session =>
      val res = session.range(10).agg(max("id")).as("max_id")
        .hint("MAX_VALUE", "id", 10)
        .queryExecution.optimizedPlan
      assert(res.isInstanceOf[Aggregate])
      val expectedAlias = Alias(Literal(10L), "max(id)")()
      compareExpressions(expectedAlias, res.asInstanceOf[Aggregate].aggregateExpressions.head)
    }
  }

  test("custom sort hint") {
    // The custom hint allows us to replace the sort with its input
    withSession(Seq(_.injectHintResolutionRule(CustomSortHintResolutionRule),
      _.injectOptimizerRule(CustomSortRule))) { session =>
      val res = session.range(10).sort("id")
        .hint("INPUT_SORTED")
        .queryExecution.optimizedPlan
      assert(res.collect {case s: Sort => s}.isEmpty)
    }
  }

  test("early batch rule is applied on resolved IDENTIFIER") {
    var ruleApplied = false

    case class UnresolvedRelationRule(spark: SparkSession) extends Rule[LogicalPlan] {
      override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperators {
        case r: UnresolvedRelation =>
          ruleApplied = true
          r
      }
    }

    withSession(Seq(_.injectHintResolutionRule(UnresolvedRelationRule))) { session =>
      withTable(session, "my_table") {
        session.sql("CREATE TABLE IF NOT EXISTS my_table (col1 INT)")
        ruleApplied = false

        session.sql("SELECT * FROM IDENTIFIER('my_' || 'table')").collect()
        assert(ruleApplied)
      }
    }
  }
}

case class MyRule(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan
}

case class MyHiddenColumn(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperators {
    case rel: LocalRelation if rel.output.size == 2 =>
      // rel.output.size == 2 for idempotence
      val newRel = rel.copy(
        output = rel.output :+ AttributeReference("x", IntegerType)()
      )
      assert(rel.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(0L))
      newRel.setTagValue(LogicalPlan.PLAN_ID_TAG, 0L)
      newRel
  }
}

case class MyCheckRule(spark: SparkSession) extends (LogicalPlan => Unit) {
  override def apply(plan: LogicalPlan): Unit = { }
}

case class MySparkStrategy(spark: SparkSession) extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = Seq.empty
}

case class MyParser(spark: SparkSession, delegate: ParserInterface) extends ParserInterface {
  override def parsePlan(sqlText: String): LogicalPlan =
    delegate.parsePlan(sqlText)

  override def parseExpression(sqlText: String): Expression =
    delegate.parseExpression(sqlText)

  override def parseTableIdentifier(sqlText: String): TableIdentifier =
    delegate.parseTableIdentifier(sqlText)

  override def parseFunctionIdentifier(sqlText: String): FunctionIdentifier =
    delegate.parseFunctionIdentifier(sqlText)

  override def parseMultipartIdentifier(sqlText: String): Seq[String] =
    delegate.parseMultipartIdentifier(sqlText)

  override def parseTableSchema(sqlText: String): StructType =
    delegate.parseTableSchema(sqlText)

  override def parseDataType(sqlText: String): DataType =
    delegate.parseDataType(sqlText)

  override def parseQuery(sqlText: String): LogicalPlan =
    delegate.parseQuery(sqlText)

  override def parseRoutineParam(sqlText: String): StructType = {
    delegate.parseRoutineParam(sqlText)
  }

  override def splitStatements(sqlText: String): SqlStatementSplitResult =
    delegate.splitStatements(sqlText)
}

object MyExtensions {

  val myFunction = (FunctionIdentifier("myFunction"),
    new ExpressionInfo(
      "noClass",
      "myDb",
      "myFunction",
      "usage",
      "extended usage",
      "    Examples:",
      """
       note
      """,
      "",
      "3.0.0",
      """
       deprecated
      """,
      ""),
    (_: Seq[Expression]) => Literal(5, IntegerType))

  val myTableFunction = (FunctionIdentifier("myTableFunc"),
    new ExpressionInfo(
      "noClass",
      "",
      "myTableFunc",
      "usage",
      "",
      "",
      "",
      "",
      "3.0.0",
      "",
      ""),
    (_: Seq[Expression]) => Range(0, 2, 1, None, Range.getOutputAttrs, isStreaming = false))
}

case class CloseableColumnBatchIterator(itr: Iterator[ColumnarBatch],
    f: ColumnarBatch => ColumnarBatch) extends Iterator[ColumnarBatch] {
  var cb: ColumnarBatch = null

  private def closeCurrentBatch(): Unit = {
    if (cb != null) {
      cb.close
      cb = null
    }
  }

  TaskContext.get().addTaskCompletionListener[Unit]((tc: TaskContext) => {
    closeCurrentBatch()
  })

  override def hasNext: Boolean = {
    closeCurrentBatch()
    itr.hasNext
  }

  override def next(): ColumnarBatch = {
    closeCurrentBatch()
    cb = f(itr.next())
    cb
  }
}

object NoCloseColumnVector extends Logging {
  def wrapIfNeeded(cv: ColumnVector): NoCloseColumnVector = cv match {
    case ref: NoCloseColumnVector =>
      ref
    case vec => NoCloseColumnVector(vec)
  }
}

/**
 * Provide a ColumnVector so ColumnarExpression can close temporary values without
 * having to guess what type it really is.
 */
case class NoCloseColumnVector(wrapped: ColumnVector) extends ColumnVector(wrapped.dataType) {
  private var refCount = 1

  /**
   * Don't actually close the ColumnVector this wraps.  The producer of the vector will take
   * care of that.
   */
  override def close(): Unit = {
    // Empty
  }

  override def hasNull: Boolean = wrapped.hasNull

  override def numNulls(): Int = wrapped.numNulls

  override def isNullAt(rowId: Int): Boolean = wrapped.isNullAt(rowId)

  override def getBoolean(rowId: Int): Boolean = wrapped.getBoolean(rowId)

  override def getByte(rowId: Int): Byte = wrapped.getByte(rowId)

  override def getShort(rowId: Int): Short = wrapped.getShort(rowId)

  override def getInt(rowId: Int): Int = wrapped.getInt(rowId)

  override def getLong(rowId: Int): Long = wrapped.getLong(rowId)

  override def getFloat(rowId: Int): Float = wrapped.getFloat(rowId)

  override def getDouble(rowId: Int): Double = wrapped.getDouble(rowId)

  override def getArray(rowId: Int): ColumnarArray = wrapped.getArray(rowId)

  override def getMap(ordinal: Int): ColumnarMap = wrapped.getMap(ordinal)

  override def getDecimal(rowId: Int, precision: Int, scale: Int): Decimal =
    wrapped.getDecimal(rowId, precision, scale)

  override def getUTF8String(rowId: Int): UTF8String = wrapped.getUTF8String(rowId)

  override def getBinary(rowId: Int): Array[Byte] = wrapped.getBinary(rowId)

  override def getChild(ordinal: Int): ColumnVector = wrapped.getChild(ordinal)
}

trait ColumnarExpression extends Expression with Serializable {
  /**
   * Returns true if this expression supports columnar processing through [[columnarEval]].
   */
  def supportsColumnar: Boolean = true

  /**
   * Returns the result of evaluating this expression on the entire
   * [[org.apache.spark.sql.vectorized.ColumnarBatch]]. The result of
   * calling this may be a single [[org.apache.spark.sql.vectorized.ColumnVector]] or a scalar
   * value. Scalar values typically happen if they are a part of the expression i.e. col("a") + 100.
   * In this case the 100 is a [[org.apache.spark.sql.catalyst.expressions.Literal]] that
   * [[org.apache.spark.sql.catalyst.expressions.Add]] would have to be able to handle.
   *
   * By convention any [[org.apache.spark.sql.vectorized.ColumnVector]] returned by [[columnarEval]]
   * is owned by the caller and will need to be closed by them. This can happen by putting it into
   * a [[org.apache.spark.sql.vectorized.ColumnarBatch]] and closing the batch or by closing the
   * vector directly if it is a temporary value.
   */
  def columnarEval(batch: ColumnarBatch): Any = {
    throw new IllegalStateException(s"Internal Error ${this.getClass} has column support mismatch")
  }

  // We need to override equals because we are subclassing a case class
  override def equals(other: Any): Boolean = {
    if (!super.equals(other)) {
      return false
    }
    other.isInstanceOf[ColumnarExpression]
  }

  override def hashCode(): Int = super.hashCode()
}

object ColumnarBindReferences extends Logging {

  // Mostly copied from BoundAttribute.scala so we can do columnar processing
  def bindReference[A <: ColumnarExpression](
      expression: A,
      input: AttributeSeq,
      allowFailures: Boolean = false): A = {
    expression.transform { case a: AttributeReference =>
      val ordinal = input.indexOf(a.exprId)
      if (ordinal == -1) {
        if (allowFailures) {
          a
        } else {
          sys.error(s"Couldn't find $a in ${input.attrs.mkString("[", ",", "]")}")
        }
      } else {
        new ColumnarBoundReference(ordinal, a.dataType, input(ordinal).nullable)
      }
    }.asInstanceOf[A]
  }

  /**
   * A helper function to bind given expressions to an input schema.
   */
  def bindReferences[A <: ColumnarExpression](
      expressions: Seq[A],
      input: AttributeSeq): Seq[A] = {
    expressions.map(ColumnarBindReferences.bindReference(_, input))
  }
}

class ColumnarBoundReference(ordinal: Int, dataType: DataType, nullable: Boolean)
  extends BoundReference(ordinal, dataType, nullable) with ColumnarExpression {

  override def columnarEval(batch: ColumnarBatch): Any = {
    // Because of the convention that the returned ColumnVector must be closed by the
    // caller we wrap this column vector so a close is a NOOP, and let the original source
    // of the vector close it.
    NoCloseColumnVector.wrapIfNeeded(batch.column(ordinal))
  }
}

class ColumnarAlias(child: ColumnarExpression, name: String)(
    override val exprId: ExprId = NamedExpression.newExprId,
    override val qualifier: Seq[String] = Seq.empty,
    override val explicitMetadata: Option[Metadata] = None,
    override val nonInheritableMetadataKeys: Seq[String] = Seq.empty)
  extends Alias(child, name)(exprId, qualifier, explicitMetadata, nonInheritableMetadataKeys)
  with ColumnarExpression {

  override def columnarEval(batch: ColumnarBatch): Any = child.columnarEval(batch)

  override protected def withNewChildInternal(newChild: Expression): ColumnarAlias =
    new ColumnarAlias(newChild.asInstanceOf[ColumnarExpression], name)(exprId, qualifier,
      explicitMetadata, nonInheritableMetadataKeys)
}

class ColumnarAttributeReference(
    name: String,
    dataType: DataType,
    nullable: Boolean = true,
    override val metadata: Metadata = Metadata.empty)(
    override val exprId: ExprId = NamedExpression.newExprId,
    override val qualifier: Seq[String] = Seq.empty[String])
  extends AttributeReference(name, dataType, nullable, metadata)(exprId, qualifier)
  with ColumnarExpression {

  // No columnar eval is needed because this must be bound before it is evaluated
}

class ColumnarLiteral (value: Any, dataType: DataType) extends Literal(value, dataType)
  with ColumnarExpression {
  override def columnarEval(batch: ColumnarBatch): Any = value
}

/**
 * A version of ProjectExec that adds in columnar support.
 */
class ColumnarProjectExec(projectList: Seq[NamedExpression], child: SparkPlan)
  extends ProjectExec(projectList, child) {

  override def supportsColumnar: Boolean =
    projectList.forall(_.asInstanceOf[ColumnarExpression].supportsColumnar)

  // Disable code generation
  override def supportCodegen: Boolean = false

  override def doExecuteColumnar() : RDD[ColumnarBatch] = {
    val boundProjectList: Seq[Any] =
      ColumnarBindReferences.bindReferences(
        projectList.asInstanceOf[Seq[ColumnarExpression]], child.output)
    val rdd = child.executeColumnar()
    rdd.mapPartitions((itr) => CloseableColumnBatchIterator(itr,
      (cb) => {
        val newColumns = boundProjectList.map(
          expr => expr.asInstanceOf[ColumnarExpression].columnarEval(cb).asInstanceOf[ColumnVector]
        ).toArray
        new ColumnarBatch(newColumns, cb.numRows())
      })
    )
  }

  // We have to override equals because subclassing a case class like ProjectExec is not that clean
  // One of the issues is that the generated equals will see ColumnarProjectExec and ProjectExec
  // as being equal and this can result in the withNewChildren method not actually replacing
  // anything
  override def equals(other: Any): Boolean = {
    if (!super.equals(other)) {
      return false
    }
    other.isInstanceOf[ColumnarProjectExec]
  }

  override def hashCode(): Int = super.hashCode()

  override def withNewChildInternal(newChild: SparkPlan): ColumnarProjectExec =
    new ColumnarProjectExec(projectList, newChild)
}

case class ColumnarWriteExec(
    child: SparkPlan,
    fileFormat: FileFormat,
    partitionColumns: Seq[Attribute],
    bucketSpec: Option[BucketSpec],
    options: Map[String, String],
    staticPartitions: TablePartitionSpec) extends WriteFilesExecBase {

  override def supportsColumnar: Boolean = true

  override def doExecuteWrite(writeFilesSpec: WriteFilesSpec): RDD[WriterCommitMessage] = {
    assert(child.supportsColumnar)
    throw new Exception("columnar write")
  }

  override protected def withNewChildInternal(newChild: SparkPlan): ColumnarWriteExec =
    ColumnarWriteExec(
      newChild, fileFormat, partitionColumns, bucketSpec, options, staticPartitions)
}

/**
 * A version of add that supports columnar processing for longs.  This version is broken
 * on purpose so it adds the numbers plus 1 so that the tests can show that it was replaced.
 */
class BrokenColumnarAdd(
    left: ColumnarExpression,
    right: ColumnarExpression,
    failOnError: Boolean = false)
  extends Add(left, right, NumericEvalContext(EvalMode.fromBoolean(failOnError)))
    with ColumnarExpression {

  override def supportsColumnar: Boolean = left.supportsColumnar && right.supportsColumnar

  override def columnarEval(batch: ColumnarBatch): Any = {
    var lhs: Any = null
    var rhs: Any = null
    var ret: Any = null
    try {
      lhs = left.columnarEval(batch)
      rhs = right.columnarEval(batch)

      (lhs, rhs) match {
        case (null, null) =>
          ret = null
        case (l: ColumnVector, r: ColumnVector) =>
          val result = new OnHeapColumnVector(batch.numRows(), dataType)
          ret = result

          for (i <- 0 until batch.numRows()) {
            result.appendLong(l.getLong(i) + r.getLong(i) + 1) // BUG to show we replaced Add
          }
        case (l: Long, r: ColumnVector) =>
          val result = new OnHeapColumnVector(batch.numRows(), dataType)
          ret = result

          for (i <- 0 until batch.numRows()) {
            result.appendLong(l + r.getLong(i) + 1) // BUG to show we replaced Add
          }
        case (l: ColumnVector, r: Long) =>
          val result = new OnHeapColumnVector(batch.numRows(), dataType)
          ret = result

          for (i <- 0 until batch.numRows()) {
            result.appendLong(l.getLong(i) + r + 1) // BUG to show we replaced Add
          }
        case  (l, r) =>
          ret = nullSafeEval(l, r)
      }
    } finally {
      if (lhs != null && lhs.isInstanceOf[ColumnVector]) {
        lhs.asInstanceOf[ColumnVector].close()
      }
      if (rhs != null && rhs.isInstanceOf[ColumnVector]) {
        rhs.asInstanceOf[ColumnVector].close()
      }
    }
    ret
  }

  override def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): BrokenColumnarAdd =
    new BrokenColumnarAdd(
      left = newLeft.asInstanceOf[ColumnarExpression],
      right = newRight.asInstanceOf[ColumnarExpression], failOnError)
}

class CannotReplaceException(str: String) extends RuntimeException(str) {

}

case class PreRuleReplaceAddWithBrokenVersion() extends Rule[SparkPlan] {
  def replaceWithColumnarExpression(exp: Expression): ColumnarExpression = exp match {
    case a: Alias =>
      new ColumnarAlias(replaceWithColumnarExpression(a.child),
        a.name)(a.exprId, a.qualifier, a.explicitMetadata, a.nonInheritableMetadataKeys)
    case att: AttributeReference =>
      new ColumnarAttributeReference(att.name, att.dataType, att.nullable,
        att.metadata)(att.exprId, att.qualifier)
    case lit: Literal =>
      new ColumnarLiteral(lit.value, lit.dataType)
    case add: Add if (add.dataType == LongType) &&
      (add.left.dataType == LongType) &&
      (add.right.dataType == LongType) =>
      // Add only supports Longs for now.
      new BrokenColumnarAdd(replaceWithColumnarExpression(add.left),
        replaceWithColumnarExpression(add.right))
    case exp =>
      throw new CannotReplaceException(s"expression " +
        s"${exp.getClass} ${exp} is not currently supported.")
  }

  def replaceWithColumnarPlan(plan: SparkPlan): SparkPlan =
    try {
      plan match {
        case e: ShuffleExchangeExec =>
          // note that this is not actually columnar but demonstrates that exchanges can
          // be replaced.
          val replaced = e.withNewChildren(e.children.map(replaceWithColumnarPlan))
          MyShuffleExchangeExec(replaced.asInstanceOf[ShuffleExchangeExec])
        case e: BroadcastExchangeExec =>
          // note that this is not actually columnar but demonstrates that exchanges can
          // be replaced.
          val replaced = e.withNewChildren(e.children.map(replaceWithColumnarPlan))
          MyBroadcastExchangeExec(replaced.asInstanceOf[BroadcastExchangeExec])
        case plan: ProjectExec =>
          new ColumnarProjectExec(plan.projectList.map((exp) =>
            replaceWithColumnarExpression(exp).asInstanceOf[NamedExpression]),
            replaceWithColumnarPlan(plan.child))
        case write: WriteFilesExec =>
          ColumnarWriteExec(
            replaceWithColumnarPlan(write.child),
            write.fileFormat,
            write.partitionColumns,
            write.bucketSpec,
            write.options,
            write.staticPartitions)
        case p =>
          logWarning(s"Columnar processing for ${p.getClass} is not currently supported.")
          p.withNewChildren(p.children.map(replaceWithColumnarPlan))
      }
    } catch {
      case exp: CannotReplaceException =>
        logWarning(s"Columnar processing for ${plan.getClass} is not currently supported" +
          s"because ${exp.getMessage}")
        plan
    }

  override def apply(plan: SparkPlan): SparkPlan = replaceWithColumnarPlan(plan)
}

/**
 * Custom Exchange used in tests to demonstrate that shuffles can be replaced regardless of
 * whether AQE is enabled.
 */
case class MyShuffleExchangeExec(delegate: ShuffleExchangeExec) extends ShuffleExchangeLike {
  override def numMappers: Int = delegate.numMappers
  override def numPartitions: Int = delegate.numPartitions
  override def advisoryPartitionSize: Option[Long] = delegate.advisoryPartitionSize
  override def shuffleOrigin: ShuffleOrigin = {
    delegate.shuffleOrigin
  }
  override def mapOutputStatisticsFuture: Future[MapOutputStatistics] =
    delegate.submitShuffleJob()
  override def getShuffleRDD(partitionSpecs: Array[ShufflePartitionSpec]): RDD[_] =
    delegate.getShuffleRDD(partitionSpecs)
  override def runtimeStatistics: Statistics = {
    val stats = delegate.runtimeStatistics
    // add some mock column stats so we can test that AQE retains them in SPARK-39991
    val columnStats = ColumnStat(distinctCount = Some(BigInt(123)))
    val attributeStats = AttributeMap(Seq((child.output.head, columnStats)))
    Statistics(stats.sizeInBytes, stats.rowCount, attributeStats)
  }
  override def shuffleId: Int = delegate.shuffleId
  override def child: SparkPlan = delegate.child
  override protected def doExecute(): RDD[InternalRow] = delegate.execute()
  override def outputPartitioning: Partitioning = delegate.outputPartitioning
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    super.legacyWithNewChildren(Seq(newChild))
}

/**
 * Custom Exchange used in tests to demonstrate that broadcasts can be replaced regardless of
 * whether AQE is enabled.
 */
case class MyBroadcastExchangeExec(delegate: BroadcastExchangeExec) extends BroadcastExchangeLike {
  override val runId: UUID = delegate.runId
  override def relationFuture: java.util.concurrent.Future[Broadcast[Any]] =
    delegate.relationFuture
  override def completionFuture: Future[Broadcast[Any]] = delegate.submitBroadcastJob()
  override def runtimeStatistics: Statistics = delegate.runtimeStatistics
  override def child: SparkPlan = delegate.child
  override protected def doPrepare(): Unit = delegate.prepare()
  override protected def doExecute(): RDD[InternalRow] = delegate.execute()
  override def doExecuteBroadcast[T](): Broadcast[T] = delegate.executeBroadcast()
  override def outputPartitioning: Partitioning = delegate.outputPartitioning

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    super.legacyWithNewChildren(Seq(newChild))
}

class ReplacedRowToColumnarExec(override val child: SparkPlan)
  extends RowToColumnarExec(child) {

  // We have to override equals because subclassing a case class like ProjectExec is not that clean
  // One of the issues is that the generated equals will see ColumnarProjectExec and ProjectExec
  // as being equal and this can result in the withNewChildren method not actually replacing
  // anything
  override def equals(other: Any): Boolean = {
    if (!super.equals(other)) {
      return false
    }
    other.isInstanceOf[ReplacedRowToColumnarExec]
  }

  override def hashCode(): Int = super.hashCode()

  override def withNewChildInternal(newChild: SparkPlan): ReplacedRowToColumnarExec =
    new ReplacedRowToColumnarExec(newChild)
}

case class MyPostRule() extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan match {
    case rc: RowToColumnarExec => new ReplacedRowToColumnarExec(rc.child)
    case plan => plan.withNewChildren(plan.children.map(apply))
  }
}

case class MyColumnarRule(pre: Rule[SparkPlan], post: Rule[SparkPlan]) extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = pre
  override def postColumnarTransitions: Rule[SparkPlan] = post
}

class MyExtensions extends (SparkSessionExtensions => Unit) {
  def apply(e: SparkSessionExtensions): Unit = {
    e.injectPlannerStrategy(MySparkStrategy)
    e.injectResolutionRule(MyRule)
    e.injectPostHocResolutionRule(MyRule)
    e.injectCheckRule(MyCheckRule)
    e.injectOptimizerRule(MyRule)
    e.injectParser(MyParser)
    e.injectFunction(MyExtensions.myFunction)
    e.injectColumnar(session => MyColumnarRule(PreRuleReplaceAddWithBrokenVersion(), MyPostRule()))
  }
}

object QueryPrepRuleHelper {
  val myPrepTag: TreeNodeTag[String] = TreeNodeTag[String]("myPrepTag")
  val myPrepTagValue: String = "myPrepTagValue"
}

// this rule will run during AQE query preparation and will write custom tags to each node
case class MyQueryStagePrepRule() extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan.transformDown {
    case plan =>
      plan.setTagValue(QueryPrepRuleHelper.myPrepTag, QueryPrepRuleHelper.myPrepTagValue)
      plan
  }
}

// this rule will run during AQE query stage optimization and will verify custom tags were
// already written during query preparation phase
case class MyNewQueryStageRule() extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan.transformDown {
    case plan if !plan.isInstanceOf[AdaptiveSparkPlanExec] =>
      assert(plan.getTagValue(QueryPrepRuleHelper.myPrepTag).get ==
          QueryPrepRuleHelper.myPrepTagValue)
      plan
  }
}

case class MyRule2(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan
}

case class MyCheckRule2(spark: SparkSession) extends (LogicalPlan => Unit) {
  override def apply(plan: LogicalPlan): Unit = { }
}

case class MySparkStrategy2(spark: SparkSession) extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = Seq.empty
}

object MyExtensions2 {

  val myFunction = (FunctionIdentifier("myFunction2"),
    new ExpressionInfo(
      "noClass",
      "myDb",
      "myFunction2",
      "usage",
      "extended usage",
      "    Examples:",
      """
       note
      """,
      "",
      "3.0.0",
      """
       deprecated
      """,
      ""),
    (_: Seq[Expression]) => Literal(5, IntegerType))
}

class MyExtensions2 extends (SparkSessionExtensions => Unit) {
  def apply(e: SparkSessionExtensions): Unit = {
    e.injectPlannerStrategy(MySparkStrategy2)
    e.injectResolutionRule(MyRule2)
    e.injectPostHocResolutionRule(MyRule2)
    e.injectCheckRule(MyCheckRule2)
    e.injectOptimizerRule(MyRule2)
    e.injectParser((_: SparkSession, _: ParserInterface) => CatalystSqlParser)
    e.injectFunction(MyExtensions2.myFunction)
  }
}

object MyExtensions2Duplicate {

  val myFunction = (FunctionIdentifier("myFunction2"),
    new ExpressionInfo(
      "noClass",
      "myDb",
      "myFunction2",
      "usage",
      "extended usage",
      "    Examples:",
      """
       note
      """,
      "",
      "3.0.0",
      """
       deprecated
      """,
      ""),
    (_: Seq[Expression]) => Literal(5, IntegerType))
}

class MyExtensions2Duplicate extends (SparkSessionExtensions => Unit) {
  def apply(e: SparkSessionExtensions): Unit = {
    e.injectFunction(MyExtensions2Duplicate.myFunction)
  }
}

class YourExtensions extends SparkSessionExtensionsProvider {
  val getAppName = (FunctionIdentifier("get_fake_app_name"),
    new ExpressionInfo(
      "zzz.zzz.zzz",
      "",
      "get_fake_app_name"),
    (_: Seq[Expression]) => Literal("Fake App Name"))

  override def apply(v1: SparkSessionExtensions): Unit = {
    v1.injectFunction(getAppName)
  }
}

// Never reaches a fixed point, used to check the iteration limit of the "Hints" batch.
object AddLimitAlways extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = Limit(Literal(1), plan)
}

object AddLimit extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case Limit(_, _) => plan
    case _ => Limit(Literal(1), plan)
  }
}

object RequireAtLeaseTwoPartitions extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    val readOpt = plan.find(_.isInstanceOf[AQEShuffleReadExec])
    if (readOpt.exists(_.outputPartitioning.numPartitions == 1)) {
      plan.transform {
        case read: AQEShuffleReadExec => read.child
      }
    } else {
      plan
    }
  }
}

object MyQueryPostPlannerStrategyRule extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    plan.transformUp {
      case h: HashAggregateExec if h.aggregateExpressions.map(_.mode).contains(Partial) =>
        ShuffleExchangeExec(SinglePartition, h)
      case h: HashAggregateExec if h.aggregateExpressions.map(_.mode).contains(Final) =>
        SortExec(h.groupingExpressions.map(k => SortOrder.apply(k, Ascending)), false, h)
    }
  }
}

/**
 * Stands for an extension that introduces a `UnionExec` of its own: replaces a root `ProjectExec`
 * with a fresh one-child union, which carries no stamped decision because it is a new instance, and
 * leaves the rows alone. Matching only the root keeps it idempotent, since the root is a
 * `UnionExec` afterwards; matching a `ProjectExec` keeps it out of the way of
 * `postStageCreationRules`, which requires the exchange it is handed to stay an exchange.
 */
object WrapRootInUnion extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan match {
    case p: ProjectExec => UnionExec(Seq(p))
    case other => other
  }
}

/**
 * Stands for an injected shuffle-read optimizer that builds a parent over a `UnionExec` of its own:
 * a fresh one-child union under the final aggregate, which leaves the rows alone and makes
 * `ValidateRequirements` judge the aggregate's clustering requirement against what that union
 * reports. `optimizeQueryStage` drops the whole rewrite when that check fails, so the union
 * survives only if it answered from the recorded conf. Matching `Final` mode keeps it off the
 * partial aggregate inside the shuffle stage, whose requirement is unspecified either way.
 */
object WrapAggChildInUnion extends Rule[SparkPlan] with AQEShuffleReadRule {
  override protected def supportedShuffleOrigins: Seq[ShuffleOrigin] = Seq(ENSURE_REQUIREMENTS)

  override def apply(plan: SparkPlan): SparkPlan = plan.transformUp {
    case agg: HashAggregateExec
        if agg.aggregateExpressions.exists(_.mode == Final) &&
          !agg.child.isInstanceOf[UnionExec] =>
      agg.withNewChildren(Seq(UnionExec(Seq(agg.child))))
  }
}

/** The columnar-rule wrapper for `WrapRootInUnion`. */
object WrapRootInUnionColumnarRule extends ColumnarRule {
  override def postColumnarTransitions: Rule[SparkPlan] = WrapRootInUnion
}

/** `WrapRootInUnion` in the other phase, where the injected rules run in list order. */
object WrapRootInUnionPreColumnarRule extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = WrapRootInUnion
}

/**
 * Stands for an extension that returns a `UnionExec` of its own in place of one already in the
 * plan: a fresh instance over the same children, so it carries no stamped decision, and the rows
 * are the same ones. Replaces the root only, which is where `postStageCreationRules` hands it a
 * union; a stage's own plan is rooted at the exchange, so those applications leave it alone.
 */
object RebuildRootUnion extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan match {
    case u: UnionExec => UnionExec(u.children)
    case other => other
  }
}

/** The columnar-rule wrapper for `RebuildRootUnion`. */
object RebuildRootUnionColumnarRule extends ColumnarRule {
  override def postColumnarTransitions: Rule[SparkPlan] = RebuildRootUnion
}

/**
 * Records what each `UnionExec` reports, with `UNION_OUTPUT_PARTITIONING` turned off: a concrete
 * answer can then only come from a decision stamped earlier, or from the conf a snapshot pass
 * recorded. Injected as a stage-optimizer rule it runs after the barrier at the end of the query
 * stage preparation rules; injected as a prep rule it runs among them. Puts the conf back, so
 * nothing downstream sees the flip.
 */
case class ObserveUnionPartitioning(seen: ListBuffer[Partitioning]) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    plan.foreach {
      case u: UnionExec =>
        val enabled = u.conf.getConf(SQLConf.UNION_OUTPUT_PARTITIONING)
        u.conf.setConf(SQLConf.UNION_OUTPUT_PARTITIONING, false)
        try seen += u.outputPartitioning
        finally u.conf.setConf(SQLConf.UNION_OUTPUT_PARTITIONING, enabled)
      case _ =>
    }
    plan
  }
}

/** The columnar-rule wrapper for `ObserveUnionPartitioning`. */
case class ObserveUnionPartitioningColumnarRule(seen: ListBuffer[Partitioning])
  extends ColumnarRule {
  override def postColumnarTransitions: Rule[SparkPlan] = ObserveUnionPartitioning(seen)
}

/** `ObserveUnionPartitioning` in the other phase. */
case class ObserveUnionPartitioningPreColumnarRule(seen: ListBuffer[Partitioning])
  extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = ObserveUnionPartitioning(seen)
}

/**
 * Records whether each `UnionExec` says it supports codegen, read with
 * `WHOLESTAGE_UNION_CODEGEN_ENABLED` turned off: a `true` can then only come from the conf a
 * snapshot pass recorded for it, or from a decision stamped earlier. Puts the conf back, so nothing
 * downstream sees the flip.
 */
case class ObserveUnionSupportCodegen(seen: ListBuffer[Boolean]) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    plan.foreach {
      case u: UnionExec =>
        val enabled = u.conf.getConf(SQLConf.WHOLESTAGE_UNION_CODEGEN_ENABLED)
        u.conf.setConf(SQLConf.WHOLESTAGE_UNION_CODEGEN_ENABLED, false)
        try seen += u.supportCodegen
        finally u.conf.setConf(SQLConf.WHOLESTAGE_UNION_CODEGEN_ENABLED, enabled)
      case _ =>
    }
    plan
  }
}


// Example of an Aggregate hint that tells that 'attribute' values are no larger than 'max'.
// We will use them to rewrite MAX(attribute) with 'max' constant.
case class CustomAggHint(attribute: AttributeReference, max: Int) extends AggregateHint

// Attaches the CustomAggHint to the aggregate node without grouping keys if the aggregate
// function is MAX over the specified column.
case class CustomAggregateHintResolutionRule(spark: SparkSession) extends Rule[LogicalPlan] {
  val MY_HINT_NAME = Set("MAX_VALUE")

  def isMax(expr: NamedExpression, attribute: String): Option[AttributeReference] = {
    expr match {
      case Alias(AggregateExpression(Max(a @ AttributeReference(name, _, _, _)), _, _, _, _), _)
        if name.equalsIgnoreCase(attribute) =>
        Some(a)
      case _ => None
    }
  }

  private def applyMaxValueHint(
      plan: LogicalPlan,
      attribute: String,
      max: Int): LogicalPlan = {
    val newPlan = plan match {
      case a @ Aggregate(keys, aggs, _, None) if keys.isEmpty && aggs.size == 1 =>
        isMax(aggs.head, attribute) match {
          case Some(attr) => a.copy(hint = Some(CustomAggHint(attr, max)))
          case None => a
        }
      case _ => plan
    }
    newPlan.mapChildren { child =>
      applyMaxValueHint(child, attribute, max)
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperators {
    case h: UnresolvedHint if MY_HINT_NAME.contains(h.name.toUpperCase(Locale.ROOT)) =>
      applyMaxValueHint(h.child, "id", 10)
  }
}

// Logical rule that replaces the MAX aggregation function (in Aggregates with CustomAggHint)
// with just the constant from the hint.
case class CustomAggregateRule(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    plan transformDown {
      case a @ Aggregate(groupingKeys, aggregates, _, Some(CustomAggHint(_, max)))
        if groupingKeys.isEmpty && aggregates.size == 1 =>
        a.copy(aggregateExpressions = Seq(Alias(Cast(Literal(max), aggregates.head.dataType),
          aggregates.head.name)()), hint = None)
    }
  }
}

// Example of a Sort hint that tells that the input is already sorted,
// and the rule that removes all Sort nodes based on such hint.
case class CustomSortHint(inputSorted: Boolean) extends SortHint

// Attaches the CustomSortHint to the sort node.
case class CustomSortHintResolutionRule(spark: SparkSession) extends Rule[LogicalPlan] {
  val MY_HINT_NAME = Set("INPUT_SORTED")

  private def applySortHint(plan: LogicalPlan): LogicalPlan = plan.transformDown {
    case s @ Sort(_, _, _, None) => s.copy(hint = Some(CustomSortHint(true)))
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperators {
    case h: UnresolvedHint if MY_HINT_NAME.contains(h.name.toUpperCase(Locale.ROOT)) =>
      applySortHint(h.child)
  }
}

case class CustomSortRule(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan transformDown {
    case s @ Sort(_, _, _, Some(CustomSortHint(true))) => s.child
  }
}
