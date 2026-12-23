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

import java.util.Locale

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, BroadcastValueProjection, Cast, DelegateExpression, DynamicPruningSubquery, Expression, Literal, MultiGetJsonObject, Right, Substring, Upper}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LocalRelation, LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.execution.{LowerDelegateExpression, SubqueryBroadcastExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StringType

/**
 * End-to-end tests of [[DelegateExpression]]: `right()` is analyzed as the `RuntimeReplaceable` it
 * has always been, and `ReplaceExpressions` turns it into a delegate that stays readable in the
 * optimized plan and is lowered in the plan's expressions to its real definition (by
 * `LowerDelegateExpression`) before physical planning, so the planner, the pushdown it does,
 * columnar rules and codegen see the actual executed expression; filters that logical-phase scan
 * pushdown hands on keep the wrapper, as the [[DelegateExpression]] doc says.
 * `spark.sql.optimizer.delegateExpression.enabled` turns the wrapper off. The tests run with
 * delegates enabled and disabled, except that the tests of right() in the optimized plan, of the
 * analyzed plan of right(), of the hybrid analyzer and of right() in a dynamic partition pruning
 * build key run with delegates enabled, and the tests of `LowerDelegateExpression` alone build
 * their delegates directly.
 */
class DelegateExpressionQuerySuite
  extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {

  private def withDelegates[T](enabled: Boolean)(f: => T): T =
    withSQLConf(SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> enabled.toString)(f)

  /** Runs `f` with delegates enabled and disabled: the results must not depend on it. */
  private def withAndWithoutDelegates(f: => Unit): Unit =
    Seq(true, false).foreach(withDelegates(_)(f))

  private def hasDelegate(plan: LogicalPlan): Boolean =
    plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[DelegateExpression])))

  test("right() is a DelegateExpression in the optimized plan, lowered before execution") {
    withDelegates(enabled = true) {
      val df = spark.range(0, 3).selectExpr("right(concat('row', cast(id as string)), 1) as r")
      checkAnswer(df, Seq(Row("0"), Row("1"), Row("2")))

      // Analysis is that of any RuntimeReplaceable: the call, with no delegate yet.
      val analyzed = df.queryExecution.analyzed
      assert(analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[Right]))), analyzed)
      assert(!hasDelegate(analyzed), analyzed)
      // Readable in the optimized logical plan ...
      val optimized = df.queryExecution.optimizedPlan
      assert(hasDelegate(optimized),
        s"expected a DelegateExpression in the optimized plan:\n$optimized")
      assert(optimized.toString.contains("right(concat(row, cast(id#"), optimized)
      // ... but lowered away before physical execution, so engines see the real expression.
      val executed = df.queryExecution.executedPlan
      assert(!executed.exists(_.expressions.exists(_.exists(_.isInstanceOf[DelegateExpression]))),
        s"DelegateExpression should be lowered before execution:\n$executed")
      assert(executed.exists(_.isInstanceOf[WholeStageCodegenExec]),
        s"expected whole-stage codegen in the executed plan:\n$executed")
    }
  }

  test("right() keeps the analyzed plan of a RuntimeReplaceable, with its implicit casts") {
    withDelegates(enabled = true) {
      val analyzed = spark.sql("SELECT right(12345, 2) AS r").queryExecution.analyzed
      val rights = analyzed.expressions.flatMap(_.collect { case r: Right => r })
      assert(rights.size == 1, analyzed)
      assert(rights.head.str.isInstanceOf[Cast], analyzed)
      assert(spark.sql("SELECT right(12345, 2)").schema.fieldNames.toSeq == Seq("right(12345, 2)"))
    }
  }

  test("with delegates disabled, right() is replaced by its bare definition") {
    import testImplicits._
    withTempView("t") {
      Seq[(String, Integer)](("abc", 2), (null, 1), ("abc", 0), ("abc", null), ("abc", -1))
        .toDF("s", "n").createOrReplaceTempView("t")
      val query = "SELECT right(s, n) AS r, right(s, CAST(rand(0) * 3 AS INT)) AS x FROM t"
      def optimizedAndRows(enabled: Boolean): (LogicalPlan, Seq[Row]) = withDelegates(enabled) {
        val df = sql(query)
        (df.queryExecution.optimizedPlan, df.collect().toSeq)
      }
      val (withWrapper, rowsWithWrapper) = optimizedAndRows(enabled = true)
      val (withoutWrapper, rowsWithoutWrapper) = optimizedAndRows(enabled = false)
      assert(hasDelegate(withWrapper), withWrapper)
      assert(!hasDelegate(withoutWrapper), withoutWrapper)
      // Lowering the wrapper gives the plan the optimizer builds without it.
      comparePlans(LowerDelegateExpression(withWrapper), withoutWrapper, checkAnalysis = false)
      assert(rowsWithWrapper == rowsWithoutWrapper)
      assert(rowsWithWrapper.map(_.get(0)) == Seq("bc", null, "", null, ""))
    }
  }

  test("a right() filter on an equi-join key infers the filter on the other side as without " +
    "delegates") {
    // `InferFiltersFromConstraints` infers only a filter that cannot fail, so the wrapper, which
    // is total, must leave that judgment to its definition. Over a non-nullable key, the definition
    // of `right(code, 2)` is a total `Substring`; over a nullable one it is an `If`, which is not.
    Seq(false, true).foreach { nullableKey =>
      val key = if (nullableKey) {
        "IF(id % 7 = 0, CAST(NULL AS STRING), CAST(id AS STRING))"
      } else {
        "CAST(id AS STRING)"
      }
      withTempView("fact", "dim") {
        spark.range(0, 2000, 1, 2).selectExpr(s"$key AS code", "id AS v")
          .createOrReplaceTempView("fact")
        spark.range(0, 1000, 1, 1).selectExpr(s"$key AS code", "id AS w")
          .createOrReplaceTempView("dim")
        val query =
          "SELECT f.v, d.w FROM fact f JOIN dim d ON f.code = d.code WHERE right(d.code, 2) = '01'"
        val expected = (1 until 10).map(_ * 100L + 1)
          .filter(id => !nullableKey || id % 7 != 0).map(id => Row(id, id))
        val Seq(withWrapper, withoutWrapper) = Seq(true, false).map { enabled =>
          withSQLConf(
            SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> enabled.toString,
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true",
            SQLConf.LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "false") {
            val df = sql(query)
            checkAnswer(df, expected)
            df.queryExecution.optimizedPlan
          }
        }
        assert(hasDelegate(withWrapper), withWrapper)
        def factFilters(plan: LogicalPlan): Seq[Expression] = plan.collect {
          case j: Join => j.left.collect { case f: Filter => f.condition }
        }.flatten
        // Without delegates, the fact side gets the inferred `right()` filter only over the
        // non-nullable key.
        val inferred = factFilters(withoutWrapper)
        assert(inferred.exists(_.exists(_.isInstanceOf[Substring])) == !nullableKey,
          withoutWrapper)
        // With them, it gets the same filters once they are lowered. The dim side's own filter
        // over the nullable key keeps another shape, which the `DelegateExpression` doc describes.
        assert(factFilters(LowerDelegateExpression(withWrapper)) == inferred, withWrapper)
      }
    }
  }

  test("right() produces identical results with whole-stage codegen on and off") {
    withAndWithoutDelegates {
      Seq("true", "false").foreach { flag =>
        withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> flag) {
          checkAnswer(
            spark.range(0, 3).selectExpr("right(concat('row', cast(id as string)), 2) as r"),
            Seq(Row("w0"), Row("w1"), Row("w2")))
        }
      }
    }
  }

  test("right() does not evaluate the length when the string is null") {
    withAndWithoutDelegates {
      checkAnswer(
        spark.sql(
          """SELECT right(
            |  IF(id = 0, CAST(NULL AS STRING), 'abc'),
            |  raise_error(concat('boom-', CAST(id AS STRING))))
            |FROM range(1)""".stripMargin),
        Row(null))
    }
  }

  test("right() supports constant inline-table values") {
    withAndWithoutDelegates {
      checkAnswer(spark.sql("VALUES (right('abc', 1))"), Row("c"))
      checkAnswer(
        spark.sql("SELECT IDENTIFIER(right('xxa', 1)) FROM VALUES (1) AS t(a)"),
        Row(1))
    }
  }

  test("right() stays within enclosing evaluation boundaries") {
    withAndWithoutDelegates {
      Seq("true", "false").foreach { codegenEnabled =>
        withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegenEnabled) {
          checkAnswer(
            spark.sql(
              """SELECT transform(
                |  IF(id = 0, array(), array('x')),
                |  x -> right(
                |    IF(id = 0, CAST(raise_error('boom') AS STRING), 'b'),
                |    1))
                |FROM range(2)""".stripMargin),
            Seq(Row(Seq.empty[String]), Row(Seq("b"))))

          checkAnswer(
            spark.sql(
              """SELECT instr(
                |  IF(id = 0, CAST(NULL AS STRING), 'b'),
                |  right(IF(id = 0, CAST(raise_error('boom') AS STRING), 'b'), 1))
                |FROM range(2)""".stripMargin),
            Seq(Row(null), Row(1)))
        }
      }
    }
  }

  test("optimizer-inserted MultiGetJsonObject is a delegate in the optimized plan, lowered " +
    "before execution") {
    import testImplicits._
    Seq(true, false).foreach { enabled =>
      withSQLConf(
        SQLConf.GET_JSON_OBJECT_SHARED_PARSING_ENABLED.key -> "true",
        SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> enabled.toString) {
        val df = Seq("""{"a":1,"b":2}""").toDF("j")
          .selectExpr("get_json_object(j, '$.a') as a", "get_json_object(j, '$.b') as b")
        checkAnswer(df, Row("1", "2"))

        // The two sibling get_json_object calls were shared into one delegate, readable in the
        // optimized plan, or into its bare definition with delegates disabled ...
        val optimized = df.queryExecution.optimizedPlan
        assert(optimized.exists(_.expressions.exists(_.exists(MultiGetJsonObject.isInstance))) ==
          enabled, s"multi_get_json_object delegate with delegates enabled = $enabled:\n$optimized")
        assert(optimized.toString.contains("_shared_json_paths"), optimized)
        // ... and lowered to its Invoke definition before execution.
        val executed = df.queryExecution.executedPlan
        assert(!executed.exists(_.expressions.exists(_.exists(MultiGetJsonObject.isInstance))),
          s"delegate should be lowered before execution:\n$executed")
        assert(executed.exists(_.isInstanceOf[WholeStageCodegenExec]))
      }
    }
  }

  test("hybrid analyzer ignores display-only state in delegate inputs") {
    // The dual run compares the two analyzed plans after `ReplaceExpressions`, which turns `right`
    // into a delegate whose display-only inputs keep the unreplaced `assert_true` of each analyzer.
    withSQLConf(
      SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_EXPOSE_RESOLVER_GUARD_FAILURE.key -> "true") {
      val analyzed = spark.sql(
        "SELECT right(assert_true(CAST(1 AS BOOLEAN)), 1)").queryExecution.analyzed
      assert(analyzed.resolved)
    }
  }

  test("LowerDelegateExpression fully unwraps a directly-nested delegate-of-delegate") {
    // A delegate whose `definition` is itself a delegate (e.g. one delegate function composing
    // another). transformDown does not re-apply the rule to the replacement it produces, so the
    // rule must unwrap the chain itself -- otherwise the inner wrapper would reach the planner.
    val inner = DelegateExpression("inner", Seq(Literal(1)), Literal(1))
    val outer = DelegateExpression("outer", Seq(Literal(1)), inner)
    val lowered = LowerDelegateExpression(Project(Seq(Alias(outer, "c")()), OneRowRelation()))
    assert(!lowered.exists(_.expressions.exists(_.exists(_.isInstanceOf[DelegateExpression]))),
      s"nested delegates should be fully lowered:\n$lowered")
  }

  test("a constant right() folds in a column DEFAULT value") {
    // `ResolveSessionCatalog` and `ResolveDefaultColumns` accept a default only when it folds after
    // analysis, which a constant `right()` does as a `RuntimeReplaceable`.
    withAndWithoutDelegates {
      withTable("t") {
        sql("CREATE TABLE t (i INT, c STRING DEFAULT right('abc', 1), " +
          "d STRING DEFAULT concat('x', right('abc', 1))) USING parquet")
        sql("ALTER TABLE t ADD COLUMNS (e STRING DEFAULT right(12345, 2))")
        // The omitted columns are filled from the stored defaults, which are analyzed again.
        sql("INSERT INTO t (i) VALUES (1)")
        checkAnswer(spark.table("t"), Row(1, "c", "xc", "45"))
      }
    }
  }

  test("a constant right() evaluates in table OPTIONS, and PIVOT values reject it as before") {
    withAndWithoutDelegates {
      // OPTIONS are evaluated during analysis, before `ReplaceExpressions` runs.
      withTable("t") {
        sql("CREATE TABLE t (i INT) USING parquet " +
          "OPTIONS (k = right('abc', 1), n = right(12345, 2))")
        val options = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
          .storage.properties
        assert(options.get("k").contains("c") && options.get("n").contains("45"), options)
      }
      // A PIVOT value must be foldable during analysis, and `right()` is not, since `Right` does
      // not override `foldable`, so it is rejected there as it was before it had a delegate.
      checkError(
        exception = intercept[AnalysisException](
          sql("SELECT * FROM VALUES ('c', 1), ('d', 2) AS t(k, v) PIVOT (sum(v) FOR k IN " +
            "(right('abc', 1) AS c, right('xyzd', 1) AS d))")),
        condition = "NON_LITERAL_PIVOT_VALUES",
        parameters = Map("expression" -> "\"right(abc, 1) AS c\""))
    }
  }

  test("right() in a dynamic partition pruning build key is lowered in the subquery broadcast") {
    // `DynamicPruningSubquery.buildKeys` are not children, so the strip before planning has to
    // reach them on its own: the subquery broadcast and its broadcast mode are built from them.
    Seq("true", "false").foreach { aqe =>
      withSQLConf(
        SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10MB") {
        withTable("fact", "dim") {
          spark.range(20).selectExpr("id", "CAST(id % 4 AS STRING) AS part")
            .write.partitionBy("part").format("parquet").saveAsTable("fact")
          spark.range(4)
            .selectExpr(
              "concat('code-', CAST(id AS STRING)) AS code", "IF(id = 1, 'x', 'y') AS flag")
            .write.format("parquet").saveAsTable("dim")
          val df = sql(
            "SELECT f.id FROM fact f JOIN dim d ON f.part = right(d.code, 1) WHERE d.flag = 'x'")
          checkAnswer(df, (0 until 20).filter(_ % 4 == 1).map(i => Row(i.toLong)))

          val plan = df.queryExecution.executedPlan
          assert(collectWithSubqueries(plan) { case s: SubqueryBroadcastExec => s }.nonEmpty,
            s"expected dynamic partition pruning with AQE $aqe:\n$plan")
          val withDelegate = collectWithSubqueries(plan) {
            case p if p.expressions.exists(_.exists(_.isInstanceOf[DelegateExpression])) => p
          }
          assert(withDelegate.isEmpty,
            s"DelegateExpression reached a physical plan with AQE $aqe:\n${withDelegate.mkString}")
        }
      }
    }
  }

  test("LowerDelegateExpression lowers the keys and value of a reused broadcast in DPP") {
    // A `DynamicPruningSubquery` can carry a projection of an existing broadcast, whose keys and
    // value the planner uses in place of the build keys. They are not children either.
    val key = AttributeReference("k", StringType)()
    val partition = AttributeReference("p", StringType)()
    val source = LocalRelation(key)
    val delegate = DelegateExpression("wrap", Seq(key), Upper(key))
    val pruning = DynamicPruningSubquery(
      pruningKey = partition,
      buildQuery = source,
      buildKeys = Seq(delegate),
      broadcastKeyIndices = Seq(0),
      onlyInBroadcast = true)(
      Some(BroadcastValueProjection(source, Seq(delegate), delegate)))
    val plan = LowerDelegateExpression(Filter(pruning, LocalRelation(partition)))
    val lowered = plan.expressions.flatMap(_.collect { case d: DynamicPruningSubquery => d })
    assert(lowered.size == 1, plan)
    val projection = lowered.head.broadcastValueProjection.get
    val fields = lowered.head.buildKeys ++ projection.sourceHashKeys :+ projection.valueExpression
    assert(fields == Seq.fill(3)(Upper(key)), fields)
  }

  test("the delegate does not change how often right() evaluates its argument") {
    // `nullif` reads its first argument twice through a `With`, and `right` reads its string
    // argument twice. The wrapper sits above both and must leave the memoization of the costly
    // input as it is without it.
    val calls = spark.sparkContext.longAccumulator("calls")
    withUserDefinedFunction("counted_upper" -> true) {
      spark.udf.register("counted_upper", (s: String) => {
        calls.add(1)
        if (s == null) null else s.toUpperCase(Locale.ROOT)
      })
      Seq(("NO_CODEGEN", "false"), ("CODEGEN_ONLY", "true")).foreach { case (mode, wholeStage) =>
        val callsByMode = Seq(true, false).map { enabled =>
          withSQLConf(
            SQLConf.DELEGATE_EXPRESSION_ENABLED.key -> enabled.toString,
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
            calls.reset()
            val rows = spark.range(0, 4, 1, 1)
              .selectExpr("CASE id WHEN 0 THEN NULL WHEN 1 THEN 'a' ELSE 'bcd' END AS s")
              .selectExpr("right(nullif(counted_upper(s), 'A'), 2) AS r")
              .collect()
            assert(rows.toSeq == Seq(Row(null), Row(null), Row("CD"), Row("CD")))
            calls.value
          }
        }
        assert(callsByMode.distinct.size == 1,
          s"calls with and without delegates with $mode: ${callsByMode.mkString(", ")}")
      }
    }
  }
}
