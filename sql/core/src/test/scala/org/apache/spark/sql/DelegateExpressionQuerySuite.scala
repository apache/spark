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
import org.apache.spark.sql.catalyst.analysis.resolver.ResolverRunner
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, BroadcastValueProjection, Cast, DelegateExpression, DynamicPruningSubquery, ImplicitCastInput, Literal, MultiGetJsonObject, TypeCheckInput, Upper}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, OneRowRelation, Project}
import org.apache.spark.sql.execution.{LowerDelegateExpression, SubqueryBroadcastExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StringType

/**
 * End-to-end proof for the delegate-expression redesign: `right()` is built as a
 * [[DelegateExpression]] -- a logical-phase wrapper that stays readable in the optimized plan and
 * is lowered to its real definition (by `LowerDelegateExpression`) before physical execution, so
 * the planner, pushdown, columnar rules and codegen see the actual executed expression.
 */
class DelegateExpressionQuerySuite
  extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {

  test("right() is a DelegateExpression in the optimized plan, lowered before execution") {
    val df = spark.range(0, 3).selectExpr("right(concat('row', cast(id as string)), 1) as r")
    checkAnswer(df, Seq(Row("0"), Row("1"), Row("2")))

    // Readable in the optimized logical plan ...
    assert(df.queryExecution.optimizedPlan.exists(
      _.expressions.exists(_.exists(_.isInstanceOf[DelegateExpression]))),
      s"expected a DelegateExpression in the optimized plan:\n${df.queryExecution.optimizedPlan}")
    // ... but lowered away before physical execution, so engines see the real expression.
    val executed = df.queryExecution.executedPlan
    assert(!executed.exists(_.expressions.exists(_.exists(_.isInstanceOf[DelegateExpression]))),
      s"DelegateExpression should be lowered before execution:\n$executed")
    assert(executed.exists(_.isInstanceOf[WholeStageCodegenExec]),
      s"expected whole-stage codegen in the executed plan:\n$executed")
  }

  test("right() implicit-casts a non-string arg via the standard coercion rule (no extra step)") {
    // The old plain-form `right` was ImplicitCastInputTypes; the delegate form preserves this by
    // wrapping the arg in an ImplicitCastInput shim that the standard TypeCoercion rule handles.
    checkAnswer(spark.sql("SELECT right(12345, 2)"), Row("45"))
  }

  test("internal input shims are stripped at the end of analysis") {
    val df = spark.range(0, 3).selectExpr("right(concat('row', cast(id as string)), 2) as r")
    val analyzed = df.queryExecution.analyzed
    // The high-level delegate remains in the plan ...
    assert(analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[DelegateExpression]))))
    // ... but the internal coercion shims are gone (they were inserted, then stripped).
    assert(!analyzed.exists(_.expressions.exists(_.exists(e =>
      e.isInstanceOf[ImplicitCastInput] || e.isInstanceOf[TypeCheckInput]))),
      s"input shims should be stripped after analysis:\n$analyzed")
  }

  test("right() produces identical results with whole-stage codegen on and off") {
    Seq("true", "false").foreach { flag =>
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> flag) {
        checkAnswer(
          spark.range(0, 3).selectExpr("right(concat('row', cast(id as string)), 2) as r"),
          Seq(Row("w0"), Row("w1"), Row("w2")))
      }
    }
  }

  test("right() does not evaluate the length when the string is null") {
    checkAnswer(
      spark.sql(
        """SELECT right(
          |  IF(id = 0, CAST(NULL AS STRING), 'abc'),
          |  raise_error(concat('boom-', CAST(id AS STRING))))
          |FROM range(1)""".stripMargin),
      Row(null))
  }

  test("right() supports constant inline-table values") {
    checkAnswer(spark.sql("VALUES (right('abc', 1))"), Row("c"))
    checkAnswer(
      spark.sql("SELECT IDENTIFIER(right('xxa', 1)) FROM VALUES (1) AS t(a)"),
      Row(1))
  }

  test("right() stays within enclosing evaluation boundaries") {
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

  test("right() extracts a window input only once") {
    val df = spark.sql(
      """SELECT right(
        |  listagg(CAST(id AS STRING), chr(44))
        |    OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
        |  1)
        |FROM range(5)""".stripMargin)

    val windowExpressions = collect(df.queryExecution.executedPlan) {
      case window: WindowExec => window.windowExpression
    }.flatten
    assert(windowExpressions.size == 1,
      s"right() should produce one window aggregate, got:\n${df.queryExecution.executedPlan}")
    checkAnswer(df, (0 until 5).map(i => Row(i.toString)))
  }

  test("right() extracts a window length only once") {
    val df = spark.sql(
      """SELECT right(
        |  'abcdef',
        |  CAST(sum(id) OVER (ORDER BY id) AS INT))
        |FROM range(5)""".stripMargin)

    val windowExpressions = collect(df.queryExecution.executedPlan) {
      case window: WindowExec => window.windowExpression
    }.flatten
    assert(windowExpressions.size == 1,
      s"right() should produce one window aggregate, got:\n${df.queryExecution.executedPlan}")
    checkAnswer(df, Seq("", "f", "def", "abcdef", "abcdef").map(Row(_)))
  }

  test("optimizer-inserted MultiGetJsonObject is a delegate in the optimized plan, lowered " +
    "before execution") {
    import testImplicits._
    withSQLConf(SQLConf.GET_JSON_OBJECT_SHARED_PARSING_ENABLED.key -> "true") {
      val df = Seq("""{"a":1,"b":2}""").toDF("j")
        .selectExpr("get_json_object(j, '$.a') as a", "get_json_object(j, '$.b') as b")
      checkAnswer(df, Row("1", "2"))

      // The two sibling get_json_object calls were shared into one delegate, readable in the
      // optimized plan ...
      assert(df.queryExecution.optimizedPlan.exists(
        _.expressions.exists(_.exists(MultiGetJsonObject.isInstance))),
        s"expected a multi_get_json_object delegate in the optimized plan")
      // ... and lowered to its Invoke definition before execution.
      val executed = df.queryExecution.executedPlan
      assert(!executed.exists(_.expressions.exists(_.exists(MultiGetJsonObject.isInstance))),
        s"delegate should be lowered before execution:\n$executed")
      assert(executed.exists(_.isInstanceOf[WholeStageCodegenExec]))
    }
  }

  test("right() resolves cleanly under the single-pass resolver (input-type markers stripped)") {
    // The single-pass resolver builds DelegateFunctions through the same registry path (inserting
    // the input-type markers) but has no fixed-point batch to strip them; FunctionResolver must
    // remove them after coercion, else the Unevaluable markers would reach execution. We assert at
    // the analyzed-plan level (where the fix lives): single-pass does not yet support the
    // DeserializeToObject operator a typed `collect`/`checkAnswer` introduces, so the right()
    // execution results stay covered by the fixed-point tests above.
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true") {
      // 12345 (int) exercises the ImplicitCastInput path: it must be cast to string.
      val analyzed = spark.sql("SELECT right(12345, 2) AS r").queryExecution.analyzed
      // single-pass actually ran (there is no fallback when the conf is on) ...
      assert(analyzed.getTagValue(ResolverRunner.SINGLE_PASS_ANALYSIS_MARKER).contains(true),
        s"expected single-pass analysis to run:\n$analyzed")
      assert(analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[DelegateExpression]))),
        s"expected the right() delegate in the analyzed plan:\n$analyzed")
      // ... the DelegateFunction's input-type markers were stripped ...
      assert(!analyzed.exists(_.expressions.exists(_.exists(e =>
        e.isInstanceOf[ImplicitCastInput] || e.isInstanceOf[TypeCheckInput]))),
        s"input shims should be stripped under single-pass:\n$analyzed")
      // ... and the implicit cast the marker drove still applies (the marker was removed, not the
      // Cast).
      assert(analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[Cast]))),
        s"expected the implicit Cast to survive marker removal:\n$analyzed")
    }
  }

  test("ResolverGuard accepts right() in an already-resolved subtree") {
    withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true") {
      val analyzed = spark.range(3)
        .selectExpr("right(cast(id as string), 1) AS r")
        .selectExpr("r")
        .queryExecution.analyzed
      assert(analyzed.getTagValue(ResolverRunner.SINGLE_PASS_ANALYSIS_MARKER).contains(true),
        s"expected single-pass analysis to run:\n$analyzed")
    }
  }

  test("hybrid analyzer ignores display-only state in delegate inputs") {
    withSQLConf(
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

  test("right() preserves the input column's collation in its output type") {
    // `Right.lower` builds the null/empty `If` branches as plain StringType literals (it cannot
    // read the not-yet-coerced arg's dataType); type coercion then re-unifies the branches to the
    // column's collation, since string literals carry the weakest collation strength.
    val df = spark.sql("SELECT right('Hello' COLLATE UTF8_LCASE, 3) AS r")
    assert(df.schema("r").dataType === StringType("UTF8_LCASE"),
      s"right() should preserve the UTF8_LCASE collation, got ${df.schema("r").dataType}")
    checkAnswer(df, Row("llo"))
  }

  test("right() preserves the input CHAR/VARCHAR type with preserveCharVarcharTypeInfo") {
    // `Right.lower` types its null/empty `If` branch literals with `str.dataType` (the resolved
    // input type the marker delegates), so the result keeps CHAR(N) instead of being widened to
    // plain string when type coercion unifies the branches.
    withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      checkAnswer(spark.sql("SELECT typeof(right(CAST('abc' AS CHAR(5)), 2)) AS t"), Row("char(5)"))
    }
  }

  test("right() rejects a wrong number of arguments with WRONG_NUM_ARGS") {
    // `DelegateFunction.build` validates arity before lowering, so too few/too many arguments fail
    // with the structured error rather than an IndexOutOfBoundsException or a silently ignored
    // extra arg.
    Seq("SELECT right('abcd')", "SELECT right('abcd', 1, 99)").foreach { q =>
      val e = intercept[AnalysisException](spark.sql(q))
      assert(e.getCondition == "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
        s"unexpected error condition for `$q`: ${e.getCondition}")
    }
  }

  test("a delegate over a HAVING aggregate gets a clean generated name (TempResolvedColumn " +
    "trimmed)") {
    // SPARK-52385-style: in an aggregate/HAVING, `v` is wrapped in a `TempResolvedColumn` while it
    // resolves against the grouping input. That wrapper rides in the delegate's display-only
    // `inputs`, which the pretty-printer's `transform` never rewrites; without an explicit trim the
    // generated column name would leak `right(tempresolvedcolumn(v), 1)` instead of `right(v, 1)`.
    import testImplicits._
    withTempView("hav") {
      Seq((1, 3), (1, 5)).toDF("k", "v").createOrReplaceTempView("hav")
      val df = spark.sql("SELECT max(right(v, 1)) FROM hav HAVING max(right(v, 1)) IS NOT NULL")
      val name = df.schema.fields.head.name
      assert(!name.contains("tempresolvedcolumn"),
        s"generated name should not leak the temp-resolution marker, got: $name")
      assert(name == "max(right(v, 1))", s"unexpected generated name: $name")
    }
  }

  test("an un-castable argument is reported against the delegate call, not the internal marker") {
    // A failed implicit cast leaves the `ImplicitCastInput` marker in the tree so `CheckAnalysis`
    // (walking bottom-up) can reject it. The marker is an analysis-only detail, so it reports as if
    // the check ran on the high-level `right(...)` call: the `sqlExpr` stays `right('abc', ...)`
    // (not `implicitcastinput(...)`) and `paramIndex` is the real argument position (`second`),
    // matching the pre-delegate `right` -- no user-facing change.
    checkError(
      exception = intercept[AnalysisException](spark.sql("SELECT right('abc', array(1))")),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"right(abc, array(1))\"",
        "paramIndex" -> "second",
        "requiredType" -> "\"INT\"",
        "inputSql" -> "\"array(1)\"",
        "inputType" -> "\"ARRAY<INT>\""),
      queryContext = Array(ExpectedContext(
        fragment = "right('abc', array(1))", start = 7, stop = 28)))

    checkError(
      exception = intercept[AnalysisException](spark.sql("SELECT right(array(1), 1)")),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"right(array(1), 1)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"STRING\"",
        "inputSql" -> "\"array(1)\"",
        "inputType" -> "\"ARRAY<INT>\""),
      queryContext = Array(ExpectedContext(
        fragment = "right(array(1), 1)", start = 7, stop = 24)))

    // A column argument is not constant, so `right` binds it in a `With`, whose body
    // `CheckAnalysis` reaches before its definitions. The marker still reports the error against
    // the call.
    checkError(
      exception = intercept[AnalysisException](
        spark.sql("SELECT right(a, 1) FROM VALUES (array(1)) AS t(a)")),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"right(a, 1)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"STRING\"",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"ARRAY<INT>\""),
      queryContext = Array(ExpectedContext(fragment = "right(a, 1)", start = 7, stop = 17)))

    checkError(
      exception = intercept[AnalysisException](
        spark.sql("SELECT right(s, a) FROM VALUES ('abc', array(1)) AS t(s, a)")),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"right(s, a)\"",
        "paramIndex" -> "second",
        "requiredType" -> "\"INT\"",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"ARRAY<INT>\""),
      queryContext = Array(ExpectedContext(fragment = "right(s, a)", start = 7, stop = 17)))
  }

  test("a constant right() folds in a column DEFAULT value") {
    // `ResolveSessionCatalog` and `ResolveDefaultColumns` accept a default only when it folds after
    // analysis, without running the optimizer's `With` rewrite, so a constant `right()` must not
    // bind its arguments in a `With`.
    withTable("t") {
      sql("CREATE TABLE t (i INT, c STRING DEFAULT right('abc', 1), " +
        "d STRING DEFAULT concat('x', right('abc', 1))) USING parquet")
      sql("ALTER TABLE t ADD COLUMNS (e STRING DEFAULT right(12345, 2))")
      // The omitted columns are filled from the stored defaults, which are analyzed again.
      sql("INSERT INTO t (i) VALUES (1)")
      checkAnswer(spark.table("t"), Row(1, "c", "xc", "45"))
    }
  }

  test("a constant right() evaluates in table OPTIONS and PIVOT values") {
    // Both are evaluated during analysis, before the input-type markers are removed, so a resolved
    // marker must fold and evaluate through its child.
    withTable("t") {
      sql("CREATE TABLE t (i INT) USING parquet OPTIONS (k = right('abc', 1), n = right(12345, 2))")
      val options = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t"))
        .storage.properties
      assert(options.get("k").contains("c") && options.get("n").contains("45"), options)
    }
    checkAnswer(
      sql("SELECT * FROM VALUES ('c', 1), ('d', 2) AS t(k, v) PIVOT (sum(v) FOR k IN " +
        "(right('abc', 1) AS c, right('xyzd', 1) AS d))"),
      Row(1, 2))
  }

  test("right() in a dynamic partition pruning build key is lowered in the subquery broadcast") {
    // `DynamicPruningSubquery.buildKeys` are not children, so the strip before planning has to
    // reach them on its own: the subquery broadcast and its broadcast mode are built from them.
    Seq("true", "false").foreach { aqe =>
      withSQLConf(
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

  test("right() evaluates the input of a With-producing argument once per row") {
    // `nullif` reads its first argument twice through a `With`, and `right` reads its string
    // argument twice. Both `With`s stay in the delegate definition and memoize their values, so the
    // costly input runs once per row: not hoisted out of the delegate, and not inlined into each
    // read either.
    val calls = spark.sparkContext.longAccumulator("calls")
    withUserDefinedFunction("counted_upper" -> true) {
      spark.udf.register("counted_upper", (s: String) => {
        calls.add(1)
        if (s == null) null else s.toUpperCase(Locale.ROOT)
      })
      Seq(("NO_CODEGEN", "false"), ("CODEGEN_ONLY", "true")).foreach { case (mode, wholeStage) =>
        withSQLConf(
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
          calls.reset()
          val rows = spark.range(0, 4, 1, 1)
            .selectExpr("CASE id WHEN 0 THEN NULL WHEN 1 THEN 'a' ELSE 'bcd' END AS s")
            .selectExpr("right(nullif(counted_upper(s), 'A'), 2) AS r")
            .collect()
          assert(rows.toSeq == Seq(Row(null), Row(null), Row("CD"), Row("CD")))
          assert(calls.value == 4, s"expected one call per row with $mode, got ${calls.value}")
        }
      }
    }
  }

}
