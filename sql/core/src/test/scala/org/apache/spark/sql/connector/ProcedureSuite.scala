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

import java.sql.Timestamp
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfter

import org.apache.spark.{SparkException, SparkNumberFormatException}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{registerTestUDF, shouldTestPythonUDFs, TestPythonUDF}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{NoSuchFunctionException, NoSuchNamespaceException, ResolvedBoundProcedure, ResolvedProcedure}
import org.apache.spark.sql.catalyst.expressions.{Exists, LateralSubquery, Literal}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{
  Call,
  CommandResult,
  Filter,
  LateralJoin,
  Limit,
  LocalRelation,
  LogicalPlan,
  MergeIntoTable,
  OneRowRelation,
  Project
}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLId
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, DefaultValue, DelegatingCatalogExtension, Identifier, InMemoryCatalog, ProcedureCatalog}
import org.apache.spark.sql.connector.catalog.procedures.{BoundProcedure, Procedure, ProcedureParameter, SimpleProcedure, UnboundProcedure}
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter.Mode
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter.Mode.{IN, INOUT, OUT}
import org.apache.spark.sql.connector.expressions.{Expression, GeneralScalarExpression, LiteralValue}
import org.apache.spark.sql.connector.read.{LocalScan, Scan}
import org.apache.spark.sql.errors.DataTypeErrors.{toSQLType, toSQLValue}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.exceptions.SqlScriptingException
import org.apache.spark.sql.execution.{CommandExecutionMode, CommandResultExec, ExtendedMode, HiveResult}
import org.apache.spark.sql.execution.datasources.v2.CallExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.CASE_SENSITIVE
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, DataTypes, IntegerType, SqlObjectType, StructField, StructType}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class ProcedureSuite extends SharedSparkSession with BeforeAndAfter {

  before {
    spark.conf.set(s"spark.sql.catalog.cat", classOf[InMemoryCatalog].getName)
    spark.conf.set(s"spark.sql.catalog.cat2", classOf[InMemoryCatalog].getName)
  }

  after {
    spark.sessionState.catalogManager.reset()
    spark.sessionState.conf.unsetConf(s"spark.sql.catalog.cat")
    spark.sessionState.conf.unsetConf(s"spark.sql.catalog.cat2")
  }

  private def catalog: InMemoryCatalog = catalog("cat")

  private def catalog(name: String): InMemoryCatalog = {
    val catalog = spark.sessionState.catalogManager.catalog(name)
    catalog.asInstanceOf[InMemoryCatalog]
  }

  private def explain(sqlText: String): String = {
    val output = sql(s"EXPLAIN $sqlText").collect().map(_.getString(0)).mkString("\n")
    assert(output.startsWith("== Physical Plan =="))
    output
  }

  test("position arguments") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkAnswer(sql("CALL cat.ns.sum(5, 5)"), Row(10) :: Nil)
  }

  test("named arguments") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkAnswer(sql("CALL cat.ns.sum(in2 => 3, in1 => 5)"), Row(8) :: Nil)
  }

  test("SPARK-53523: named arguments respect spark.sql.caseSensitive") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    withSQLConf(CASE_SENSITIVE.key -> "true") {
      checkError(
        exception = intercept[AnalysisException](
          sql("CALL cat.ns.sum(IN1 => 3, in2 => 5)")
        ),
        condition = "UNRECOGNIZED_PARAMETER_NAME",
        parameters = Map(
          "routineName" -> toSQLId("sum"),
          "argumentName" -> toSQLId("IN1"),
          "proposal" -> (toSQLId("in1") + " " + toSQLId("in2"))))
    }
    withSQLConf(CASE_SENSITIVE.key -> "false") {
      checkAnswer(sql("CALL cat.ns.sum(IN1 => 3, in2 => 5)"), Row(8) :: Nil)
    }
  }

  test("position and named arguments") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkAnswer(sql("CALL cat.ns.sum(3, in2 => 1)"), Row(4) :: Nil)
  }

  test("foldable expressions") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkAnswer(sql("CALL cat.ns.sum(1 + 1, in2 => 2)"), Row(4) :: Nil)
    checkAnswer(sql("CALL cat.ns.sum(in2 => 1, in1 => 2 + 1)"), Row(4) :: Nil)
    checkAnswer(sql("CALL cat.ns.sum((1 + 1) * 2, in2 => (2 + 1) / 3)"), Row(5) :: Nil)
  }

  test("SPARK-61557: non-foldable arguments") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(1, CAST(rand() * 10 AS INT))")
      },
      condition = "NON_FOLDABLE_ARGUMENT",
      parameters = Map(
        "funcName" -> toSQLId("sum"),
        "paramName" -> toSQLId("in2"),
        "paramType" -> toSQLType("INT")))
  }

  test("a scalar subquery in an argument nested inside a function call") {
    // The subquery sits inside `nullif`, which reads its value twice. The optimizer used to fold
    // it into a literal before the procedure ran; it is now rejected like a subquery that is a
    // whole argument.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(nullif((SELECT 5), 3), 1)")
      },
      condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SUBQUERY_IN_CALL",
      parameters = Map("procedureName" -> toSQLId("sum")),
      context = ExpectedContext(fragment = "(SELECT 5)", start = 23, stop = 32))
  }

  test("CALL argument validation agrees with execution when a subquery is cached") {
    // A subquery argument is accepted only with the legacy config.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val cached = sql("SELECT 5").cache()
    try {
      cached.count()
      withSQLConf(SQLConf.LEGACY_ALLOW_SUBQUERY_IN_CALL_ARGUMENTS.key -> "true") {
        checkAnswer(sql("CALL cat.ns.sum((SELECT 5), 1)"), Row(6) :: Nil)
      }
    } finally {
      cached.unpersist()
    }
  }

  test("SPARK-61656: an argument with an IN subquery") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(1, CAST(1 IN (SELECT 1) AS INT))")
      },
      condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY",
      parameters = Map("treeNode" -> "(?s)Call cat.ns.sum.*"),
      matchPVals = true,
      queryContext = Array(ExpectedContext(fragment = "IN (SELECT 1)", start = 26, stop = 38)))
  }

  test("SPARK-61669: an argument with an IN subquery inside a scalar subquery") {
    // Unlike the case above, `CheckAnalysis` accepts the IN subquery inside the scalar subquery,
    // but the scalar subquery itself is rejected before the optimizer would inline it and
    // `RewritePredicateSubquery` would evaluate the IN subquery in a join under the `Call`.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(1, (SELECT CAST(1 IN (SELECT 1) AS INT)))")
      },
      condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SUBQUERY_IN_CALL",
      parameters = Map("procedureName" -> toSQLId("sum")),
      context = ExpectedContext(
        fragment = "(SELECT CAST(1 IN (SELECT 1) AS INT))",
        start = 19,
        stop = 55))
  }

  test("SPARK-61669: an argument with a Python UDF") {
    assume(shouldTestPythonUDFs)
    // `ExtractPythonUDFs` evaluates the Python UDF in an operator under the `Call`.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    withUserDefinedFunction("pyudf" -> true) {
      registerTestUDF(TestPythonUDF(name = "pyudf"), spark)
      checkError(
        exception = intercept[AnalysisException] {
          sql("CALL cat.ns.sum(1, CAST(pyudf(1) AS INT))")
        },
        condition = "NON_FOLDABLE_ARGUMENT",
        parameters = Map(
          "funcName" -> toSQLId("sum"),
          "paramName" -> toSQLId("in2"),
          "paramType" -> toSQLType("INT")))
    }
  }

  test("SPARK-61669: an operator under the CALL with foldable arguments") {
    // No built-in rule leads here, but invoking the procedure would ignore the operator.
    object AddProjectUnderCall extends Rule[LogicalPlan] {
      override def apply(plan: LogicalPlan): LogicalPlan = plan.transform {
        case c @ Call(p: ResolvedBoundProcedure, _, _, _) =>
          c.copy(procedure = Project(p.output, p))
      }
    }
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val saved = spark.experimental.extraOptimizations
    spark.experimental.extraOptimizations = saved :+ AddProjectUnderCall
    try {
      checkError(
        exception = intercept[SparkException] {
          sql("CALL cat.ns.sum(1, 2)")
        },
        condition = "INTERNAL_ERROR",
        parameters = Map("message" -> "Unexpected plan for optimized CALL statement"))
    } finally {
      spark.experimental.extraOptimizations = saved
    }
  }

  test("SPARK-61885: an argument with an invalid subquery") {
    // `CheckAnalysis` rejects these subqueries, as for `EXPLAIN CALL`. The procedure must not be
    // invoked before that, and `NonExecutableSum` throws if it is.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum((SELECT 1, 2), 3)")
      },
      condition = "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
      parameters = Map("number" -> "2"),
      context = ExpectedContext(fragment = "(SELECT 1, 2)", start = 16, stop = 28))
    // The optimizer can remove the invalid `max(1)` and fold the argument.
    Seq(
      "(SELECT 1 WHERE true OR max(1) > 0)" -> 17,
      "CAST(EXISTS (SELECT 1 WHERE true OR max(1) > 0) AS INT)" -> 29).foreach {
      case (arg, start) =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"CALL cat.ns.sum($arg, 2)")
          },
          condition = "INVALID_WHERE_CONDITION",
          parameters = Map(
            "condition" -> "\"(true OR (max(1) > 0))\"",
            "expressionList" -> "max(1)"),
          context = ExpectedContext(
            fragment = "SELECT 1 WHERE true OR max(1) > 0", start = start, stop = start + 32))
    }
  }

  test("an argument with a valid uncorrelated EXISTS subquery") {
    // The optimizer used to rewrite this EXISTS subquery into a scalar subquery and fold it
    // before the procedure ran. Like every subquery in an argument, it is now left for
    // `CheckAnalysis`, which rejects an EXISTS subquery in a CALL, as it does for `EXPLAIN CALL`.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(CAST(EXISTS (SELECT 1) AS INT), 2)")
      },
      condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY",
      parameters = Map("treeNode" -> "(?s)Call cat.ns.sum.*"),
      matchPVals = true,
      queryContext = Array(
        ExpectedContext(fragment = "CAST(EXISTS (SELECT 1) AS INT)", start = 16, stop = 45)))
  }

  test("a scalar subquery argument") {
    // The optimizer used to fold this one-row subquery into the literal 5 before the procedure
    // ran. It is rejected up front, so that the result does not depend on that folding rule.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum((SELECT 5), 1)")
      },
      condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SUBQUERY_IN_CALL",
      parameters = Map("procedureName" -> toSQLId("sum")),
      context = ExpectedContext(fragment = "(SELECT 5)", start = 16, stop = 25))
  }

  test("a scalar subquery in a named argument") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(in2 => (SELECT 5), in1 => 1)")
      },
      condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SUBQUERY_IN_CALL",
      parameters = Map("procedureName" -> toSQLId("sum")),
      context = ExpectedContext(fragment = "(SELECT 5)", start = 23, stop = 32))
  }

  test("a scalar subquery argument over a table") {
    withTempView("src") {
      spark.range(1, 3).createOrReplaceTempView("src")
      catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
      checkError(
        exception = intercept[AnalysisException] {
          sql("CALL cat.ns.sum((SELECT max(id) FROM src), 1)")
        },
        condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.SUBQUERY_IN_CALL",
        parameters = Map("procedureName" -> toSQLId("sum")),
        context = ExpectedContext(
          fragment = "(SELECT max(id) FROM src)",
          start = 16,
          stop = 40))
    }
  }

  test("EXPLAIN rejects a subquery argument without invoking the procedure") {
    // `NonExecutableSum` throws if it runs. `ExplainCommand` reports an analysis failure of the
    // explained statement in its output instead of throwing, so the error message in the output
    // proves that the non-invoking path rejects the CALL without running the procedure.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    def explainOutput(sqlText: String): String =
      sql(s"EXPLAIN $sqlText").collect().map(_.getString(0)).mkString("\n")
    val explain1 = explainOutput("CALL cat.ns.sum((SELECT 5), 1)")
    assert(explain1.contains("SUBQUERY_IN_CALL"), explain1)
    val explain2 =
      explainOutput("EXECUTE IMMEDIATE 'CALL cat.ns.sum((SELECT 5), 1)'")
    assert(explain2.contains("SUBQUERY_IN_CALL"), explain2)
  }

  test("legacy config: a subquery argument that the optimizer folds invokes the procedure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    withSQLConf(SQLConf.LEGACY_ALLOW_SUBQUERY_IN_CALL_ARGUMENTS.key -> "true") {
      checkAnswer(sql("CALL cat.ns.sum((SELECT 5), 1)"), Row(6) :: Nil)
      checkAnswer(sql("CALL cat.ns.sum(nullif((SELECT 5), 3), 1)"), Row(6) :: Nil)
      checkAnswer(sql("CALL cat.ns.sum(in2 => (SELECT 5), in1 => 1)"), Row(6) :: Nil)
      checkAnswer(sql("CALL cat.ns.sum(CAST(EXISTS (SELECT 1) AS INT), 2)"), Row(3) :: Nil)
      checkAnswer(sql("EXECUTE IMMEDIATE 'CALL cat.ns.sum((SELECT 5), 1)'"), Row(6) :: Nil)
    }
  }

  test("legacy config: other subquery arguments still fail") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    withSQLConf(SQLConf.LEGACY_ALLOW_SUBQUERY_IN_CALL_ARGUMENTS.key -> "true") {
      withTempView("src") {
        spark.range(1, 3).createOrReplaceTempView("src")
        // The optimizer cannot fold a subquery over a table.
        checkError(
          exception = intercept[AnalysisException] {
            sql("CALL cat.ns.sum((SELECT CAST(max(id) AS INT) FROM src), 1)")
          },
          condition = "NON_FOLDABLE_ARGUMENT",
          parameters = Map(
            "funcName" -> toSQLId("sum"),
            "paramName" -> toSQLId("in1"),
            "paramType" -> toSQLType("INT")))
      }
      checkError(
        exception = intercept[AnalysisException] {
          sql("CALL cat.ns.sum(1, CAST(1 IN (SELECT 1) AS INT))")
        },
        condition = "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.UNSUPPORTED_IN_EXISTS_SUBQUERY",
        parameters = Map("treeNode" -> "(?s)Call cat.ns.sum.*"),
        matchPVals = true,
        queryContext = Array(ExpectedContext(fragment = "IN (SELECT 1)", start = 26, stop = 38)))
      // `CheckAnalysis` checks the subqueries before the procedure runs, which `NonExecutableSum`
      // would fail.
      checkError(
        exception = intercept[AnalysisException] {
          sql("CALL cat.ns.sum((SELECT 1, 2), 3)")
        },
        condition =
          "INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN",
        parameters = Map("number" -> "2"),
        context = ExpectedContext(fragment = "(SELECT 1, 2)", start = 16, stop = 28))
      checkError(
        exception = intercept[AnalysisException] {
          sql("CALL cat.ns.sum((SELECT 1 WHERE true OR max(1) > 0), 2)")
        },
        condition = "INVALID_WHERE_CONDITION",
        parameters = Map(
          "condition" -> "\"(true OR (max(1) > 0))\"",
          "expressionList" -> "max(1)"),
        context = ExpectedContext(
          fragment = "SELECT 1 WHERE true OR max(1) > 0", start = 17, stop = 49))
    }
  }

  test("legacy config: EXPLAIN accepts a subquery argument") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    withSQLConf(SQLConf.LEGACY_ALLOW_SUBQUERY_IN_CALL_ARGUMENTS.key -> "true") {
      val explain =
        sql("EXPLAIN CALL cat.ns.sum((SELECT 5), 1)").collect().map(_.getString(0)).mkString("\n")
      assert(!explain.contains("SUBQUERY_IN_CALL"), explain)
      assert(explain.contains("Call"), explain)
    }
  }

  test("type coercion") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundLongSum)
    checkAnswer(sql("CALL cat.ns.sum(1, 2)"), Row(3) :: Nil)
    checkAnswer(sql("CALL cat.ns.sum(1L, 2)"), Row(3) :: Nil)
    checkAnswer(sql("CALL cat.ns.sum(1, 2L)"), Row(3) :: Nil)
  }

  test("multiple output rows") {
    catalog.createProcedure(Identifier.of(Array("ns"), "complex"), UnboundComplexProcedure)
    checkAnswer(
      sql("CALL cat.ns.complex('X', 'Y', 3)"),
      Row(1, "X1", "Y1") :: Row(2, "X2", "Y2") :: Row(3, "X3", "Y3") :: Nil)
  }

  test("parameters with default values") {
    catalog.createProcedure(Identifier.of(Array("ns"), "complex"), UnboundComplexProcedure)
    checkAnswer(sql("CALL cat.ns.complex()"), Row(1, "A1", "B1") :: Nil)
    checkAnswer(sql("CALL cat.ns.complex('X', 'Y')"), Row(1, "X1", "Y1") :: Nil)
  }

  test("parameters with invalid default values") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundInvalidDefaultProcedure)
    checkError(
      exception = intercept[AnalysisException](
        sql("CALL cat.ns.sum()")
      ),
      condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
      parameters = Map(
        "statement" -> "CALL",
        "colName" -> toSQLId("in2"),
        "defaultValue" -> toSQLValue("B"),
        "expectedType" -> toSQLType("INT"),
        "actualType" -> toSQLType("STRING")))
  }

  test("IDENTIFIER") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkAnswer(
      spark.sql("CALL IDENTIFIER(:p1)(1, 2)", Map("p1" -> "cat.ns.sum")),
      Row(3) :: Nil)
  }

  test("IDENTIFIER inside EXPLAIN") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val explain1 = spark.sql(
      "EXPLAIN CALL IDENTIFIER(:p1)(5, 3)",
      Map("p1" -> "cat.ns.sum")).head().getString(0)
    assert(explain1.contains("Call cat.ns.sum(5, 3)"))
    val explain2 = spark.sql(
      "EXPLAIN EXTENDED CALL IDENTIFIER(:p1)(10, 10)",
      Map("p1" -> "cat.ns.sum")).head().getString(0)
    assert(explain2.contains("Call cat.ns.sum(10, 10)"))
  }

  test("parameterized statements") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkAnswer(
      spark.sql("CALL cat.ns.sum(?, ?)", Array(2, 3)),
      Row(5) :: Nil)
  }

  test("undefined procedure") {
    checkError(
      exception = intercept[AnalysisException](
        sql("CALL cat.non_exist(1, 2)")
      ),
      sqlState = Some("38000"),
      condition = "FAILED_TO_LOAD_ROUTINE",
      parameters = Map("routineName" -> "`cat`.`non_exist`")
    )
  }

  test("a catalog registered as session is resolved as a catalog") {
    withSQLConf(
        "spark.sql.catalog.session" -> classOf[BasicInMemoryTableCatalog].getName,
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      checkError(
        exception = intercept[AnalysisException](sql("CALL session.missing()")),
        condition = "MISSING_CATALOG_ABILITY.PROCEDURES",
        parameters = Map("plugin" -> "session"))
    }
  }

  test("non-procedure catalog") {
    withSQLConf("spark.sql.catalog.testcat" -> classOf[BasicInMemoryTableCatalog].getName) {
      checkError(
        exception = intercept[AnalysisException](
          sql("CALL testcat.procedure(1, 2)")
        ),
        condition = "MISSING_CATALOG_ABILITY.PROCEDURES",
        parameters = Map("plugin" -> "testcat")
      )

      checkError(
        exception = intercept[AnalysisException](
          sql("SHOW PROCEDURES IN testcat")
        ),
        condition = "MISSING_CATALOG_ABILITY.PROCEDURES",
        parameters = Map("plugin" -> "testcat")
      )
    }
  }

  test("too many arguments") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException](
        sql("CALL cat.ns.sum(1, 2, 3)")
      ),
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> toSQLId("sum"),
        "expectedNum" -> "2",
        "actualNum" -> "3",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot))
  }

  test("custom default catalog") {
    withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "cat") {
      catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
      val df = sql("CALL ns.sum(1, 2)")
      checkAnswer(df, Row(3) :: Nil)
    }
  }

  test("custom default catalog and namespace") {
    withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "cat") {
      catalog.createNamespace(Array("ns"), Collections.emptyMap)
      catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
      sql("USE ns")
      val df = sql("CALL sum(1, 2)")
      checkAnswer(df, Row(3) :: Nil)
    }
  }

  test("PATH enabled: unqualified CALL skips missing candidate and keeps searching") {
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      try {
        catalog("cat2").createProcedure(Identifier.of(Array("ns_hit"), "sum"), UnboundLongSum)
        sql("SET PATH = cat.ns_miss, cat2.ns_hit")
        checkAnswer(sql("CALL sum(1, 2)"), Row(3L) :: Nil)
      } finally {
        sql("SET PATH = DEFAULT_PATH")
      }
    }
  }

  test("SPARK-61553: a null from loadProcedure means the procedure is not found") {
    withSQLConf("spark.sql.catalog.nullcat" -> classOf[NullReturningProcedureCatalog].getName) {
      checkError(
        exception = intercept[AnalysisException](sql("CALL nullcat.ns.missing()")),
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`nullcat`.`ns`.`missing`",
          "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
        context = ExpectedContext(fragment = "CALL nullcat.ns.missing()", start = 0, stop = 24))

      checkError(
        exception = intercept[AnalysisException](sql("DESC PROCEDURE nullcat.ns.missing")),
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`nullcat`.`ns`.`missing`",
          "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
        context = ExpectedContext(
          fragment = "DESC PROCEDURE nullcat.ns.missing", start = 0, stop = 32))

      withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
        try {
          catalog("cat2").createProcedure(Identifier.of(Array("ns_hit"), "sum"), UnboundLongSum)
          sql("SET PATH = nullcat.ns_miss, cat2.ns_hit")
          checkAnswer(sql("CALL sum(1, 2)"), Row(3L) :: Nil)
        } finally {
          sql("SET PATH = DEFAULT_PATH")
        }
      }
    }
  }

  test("required parameter not found") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum()")
      },
      condition = "REQUIRED_PARAMETER_NOT_FOUND",
      parameters = Map(
        "routineName" -> toSQLId("sum"),
        "parameterName" -> toSQLId("in1"),
        "index" -> "0"))
  }

  test("conflicting position and named parameter assignments") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(1, in1 => 2)")
      },
      condition = "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED",
      parameters = Map(
        "routineName" -> toSQLId("sum"),
        "parameterName" -> toSQLId("in1")))
  }

  test("duplicate named parameter assignments") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(in1 => 1, in1 => 2)")
      },
      condition = "DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE",
      parameters = Map(
        "routineName" -> toSQLId("sum"),
        "parameterName" -> toSQLId("in1")))
  }

  test("unknown parameter name") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(in1 => 1, in5 => 2)")
      },
      condition = "UNRECOGNIZED_PARAMETER_NAME",
      parameters = Map(
        "routineName" -> toSQLId("sum"),
        "argumentName" -> toSQLId("in5"),
        "proposal" -> (toSQLId("in1") + " " + toSQLId("in2"))))
  }

  test("position parameter after named parameter") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(in1 => 1, 2)")
      },
      condition = "UNEXPECTED_POSITIONAL_ARGUMENT",
      parameters = Map(
        "routineName" -> toSQLId("sum"),
        "parameterName" -> toSQLId("in1")))
  }

  test("invalid argument type") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val call = "CALL cat.ns.sum(1, TIMESTAMP '2016-11-15 20:54:00.000')"
    checkError(
      exception = intercept[AnalysisException] {
        sql(call)
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "CALL",
        "paramIndex" -> "second",
        "inputSql" -> "\"TIMESTAMP '2016-11-15 20:54:00'\"",
        "inputType" -> toSQLType("TIMESTAMP"),
        "requiredType" -> toSQLType("INT")),
      context = ExpectedContext(fragment = call, start = 0, stop = call.length - 1))
  }

  test("malformed input to implicit cast") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> true.toString) {
      catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
      val call = "CALL cat.ns.sum('A', 2)"
      checkError(
        exception = intercept[SparkNumberFormatException](
          sql(call)
        ),
        condition = "CAST_INVALID_INPUT",
        parameters = Map(
          "expression" -> toSQLValue("A"),
          "sourceType" -> toSQLType("STRING"),
          "targetType" -> toSQLType("INT"),
          "ansiConfig" -> f"\"${SQLConf.ANSI_ENABLED.key}\""),
        context = ExpectedContext(fragment = call, start = 0, stop = call.length - 1))
    }
  }

  test("required parameters after optional") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundInvalidSum)
    val e = intercept[SparkException] {
      sql("CALL cat.ns.sum(in2 => 1)")
    }
    assert(e.getMessage.contains("required arguments should come before optional arguments"))
  }

  test("INOUT parameters are not supported") {
    catalog.createProcedure(Identifier.of(Array("ns"), "procedure"), UnboundInoutProcedure)
    val e = intercept[SparkException] {
      sql("CALL cat.ns.procedure(1)")
    }
    assert(e.getMessage.contains(" Unsupported parameter mode: INOUT"))
  }

  test("OUT parameters are not supported") {
    catalog.createProcedure(Identifier.of(Array("ns"), "procedure"), UnboundOutProcedure)
    val e = intercept[SparkException] {
      sql("CALL cat.ns.procedure(1)")
    }
    assert(e.getMessage.contains("Unsupported parameter mode: OUT"))
  }

  test("connector OUT and INOUT reject even writable variables") {
    catalog.createProcedure(Identifier.of(Array("ns"), "out_proc"), UnboundOutProcedure)
    catalog.createProcedure(Identifier.of(Array("ns"), "inout_proc"), UnboundInoutProcedure)
    sql("DECLARE VARIABLE connector_output INT DEFAULT 7")
    try {
      for ((statement, mode) <- Seq(
          "CALL cat.ns.out_proc(1, connector_output)" -> "OUT",
          "CALL cat.ns.inout_proc(connector_output)" -> "INOUT")) {
        checkError(
          exception = intercept[SparkException] { sql(statement) },
          condition = "INTERNAL_ERROR",
          parameters = Map("message" -> s"Unsupported parameter mode: $mode"))
        checkAnswer(sql("SELECT connector_output"), Row(7))
      }
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS connector_output")
    }
  }

  test("EXPLAIN") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    val explain1 = sql("EXPLAIN CALL cat.ns.sum(5, 5)").head().get(0)
    assert(explain1.toString.contains("cat.ns.sum(5, 5)"))
    val explain2 = sql("EXPLAIN EXTENDED CALL cat.ns.sum(10, 10)").head().get(0)
    assert(explain2.toString.contains("cat.ns.sum(10, 10)"))
  }

  test("SPARK-61554: EXPLAIN does not run a CALL inside EXECUTE IMMEDIATE") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    val explain = sql("EXPLAIN EXECUTE IMMEDIATE 'CALL cat.ns.sum(5, 5)'").head().getString(0)
    assert(explain.contains("Call cat.ns.sum(5, 5)"), explain)
  }

  test("SPARK-61889: CALL with an aggregate, window or generator expression in an argument") {
    // The optimizer folds these arguments away, so the procedure must not be invoked.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    val call = "CALL cat.ns.sum(IF(true OR max(1) > 0, 1, 2), 2)"
    checkError(
      exception = intercept[AnalysisException](sql(call)),
      condition = "UNSUPPORTED_EXPR_FOR_OPERATOR",
      parameters = Map("operator" -> "Call", "invalidExprSqls" -> "\"max(1)\""),
      context = ExpectedContext(fragment = call, start = 0, stop = call.length - 1))
    val windowCall = "CALL cat.ns.sum(IF(true OR row_number() OVER (ORDER BY 1) > 0, 1, 2), 2)"
    checkError(
      exception = intercept[AnalysisException](sql(windowCall)),
      condition = "UNSUPPORTED_EXPR_FOR_OPERATOR",
      parameters = Map(
        "operator" -> "Call",
        "invalidExprSqls" -> ("\"row_number() OVER (ORDER BY 1 ASC NULLS FIRST " +
          "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)\"")),
      context = ExpectedContext(fragment = windowCall, start = 0, stop = windowCall.length - 1))
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(IF(true OR size(explode(array(1))) > 0, 1, 2), 2)")
      },
      condition = "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT",
      parameters = Map("plan" -> "(?s)Call cat.ns.sum.*"),
      matchPVals = true)
    // A window function without OVER and a grouping function.
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(IF(true OR row_number() > 0, 1, 2), 2)")
      },
      condition = "WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE",
      parameters = Map("funcName" -> "\"row_number()\""),
      context = ExpectedContext(fragment = "row_number() > 0", start = 27, stop = 42))
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.sum(IF(true OR grouping(1) > 0, 1, 2), 2)")
      },
      condition = "UNSUPPORTED_GROUPING_EXPRESSION",
      parameters = Map.empty,
      context = ExpectedContext(fragment = "grouping(1)", start = 27, stop = 37))
  }

  test("SPARK-61889: CALL with a window function as a whole argument") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    checkError(
      exception = intercept[AnalysisException](sql("CALL cat.ns.sum(row_number(), 2)")),
      condition = "NON_FOLDABLE_ARGUMENT",
      parameters = Map(
        "funcName" -> toSQLId("sum"),
        "paramName" -> toSQLId("in1"),
        "paramType" -> toSQLType("INT")))
  }

  test("void procedure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "proc"), UnboundVoidProcedure)
    checkAnswer(sql("CALL cat.ns.proc('A', 'B')"), Nil)
  }

  test("multi-result procedure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "proc"), UnboundMultiResultProcedure)
    val e = intercept[SparkException] {
      sql("CALL cat.ns.proc()").collect()
    }
    assert(e.getMessage.contains("Multi-result procedures are temporarily not supported"))
  }

  test("procedure returning a non-local scan is rejected") {
    catalog.createProcedure(Identifier.of(Array("ns"), "proc"), UnboundNonLocalProcedure)
    val e = intercept[SparkException] {
      sql("CALL cat.ns.proc()").collect()
    }
    assert(e.getMessage.contains("Only local scans are temporarily supported as procedure output"))
  }

  test("invalid input to struct procedure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "proc"), UnboundStructProcedure)
    val actualType =
      StructType(Seq(
        StructField("X", DataTypes.DateType, nullable = false),
        StructField("Y", DataTypes.IntegerType, nullable = false)))
    val expectedType = StructProcedure.parameters.head.dataType
    val call = "CALL cat.ns.proc(named_struct('X', DATE '2011-11-11', 'Y', 2), 'VALUE')"
    checkError(
      exception = intercept[AnalysisException](sql(call)),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "CALL",
        "paramIndex" -> "first",
        "inputSql" -> "\"named_struct(X, DATE '2011-11-11', Y, 2)\"",
        "inputType" -> toSQLType(actualType),
        "requiredType" -> toSQLType(expectedType)),
      context = ExpectedContext(fragment = call, start = 0, stop = call.length - 1))
  }

  test("SPARK-62183: an OBJECT argument with an attribute that is NOT NULL") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      catalog.createProcedure(Identifier.of(Array("ns"), "proc"), SimpleObjectProcedure)
      checkAnswer(sql("CALL cat.ns.proc(object('a', 1))"), Row(1))
      checkAnswer(sql("CALL cat.ns.proc(object('a', nullif(1, 2)))"), Row(1))
      Seq("object('b', 1)", "object('A', 1)", "object('a', 1L)", "named_struct('a', 1)")
        .foreach { arg =>
          val e = intercept[AnalysisException](sql(s"CALL cat.ns.proc($arg)"))
          assert(e.getCondition === "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE", arg)
        }
    }
  }

  test("save execution summary") {
    withTable("summary") {
      catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
      val result = sql("CALL cat.ns.sum(1, 2)")
      result.write.saveAsTable("summary")
      checkAnswer(spark.table("summary"), Row(3) :: Nil)
    }
  }

  test("procedure is not invoked during analysis") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    // NonExecutableSum.call throws. Analysis (including checkAnalysis) must not invoke it, so
    // resolving/analyzing the CALL must not throw and must leave a Call node (not a result).
    val plan = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.sum(5, 5)")
    val qe = spark.sessionState.executePlan(plan)
    qe.assertAnalyzed()
    assert(qe.analyzed.isInstanceOf[Call])
  }

  test("schema-only analysis does not execute a CALL and reports an empty schema") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    // A QueryExecution in SKIP mode analyzes a CALL without running it, so the procedure is not
    // invoked and the analyzed schema is empty, because a procedure's columns are known only after
    // it runs. Spark Connect's SCHEMA and TREE_STRING requests instead run a root CALL to report
    // its schema, as SparkConnectServiceSuite checks for SCHEMA.
    val plan = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
    val qe = spark.sessionState.executePlan(plan, CommandExecutionMode.SKIP)
    assert(qe.commandExecuted.schema.isEmpty)
    assert(InvocationCounter.count == 0)
    // Executing the CALL invokes the procedure and reports its real schema (classic path).
    assert(sql("CALL cat.ns.counter()").schema.fieldNames === Array("count"))
    assert(InvocationCounter.count == 1)
  }

  test("procedure is invoked exactly once at execution") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("CALL cat.ns.counter()")
    assert(InvocationCounter.count == 1)
    checkAnswer(df, Row(1) :: Nil)
    checkAnswer(df, Row(1) :: Nil)
    assert(InvocationCounter.count == 1)
  }

  test("parameterized CALL runs eagerly and reuses its result") {
    catalog.createProcedure(Identifier.of(Array("ns"), "counter_arg"),
      UnboundParameterizedCountingProcedure)
    Seq("true", "false").foreach { legacy =>
      withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> legacy) {
        InvocationCounter.reset()
        val df = spark.sql("CALL cat.ns.counter_arg(:x)", Map("x" -> 7))
        assert(InvocationCounter.count == 1)
        assert(df.schema.fieldNames === Array("count"))
        checkAnswer(df, Row(1) :: Nil)
        checkAnswer(df, Row(1) :: Nil)
        checkAnswer(df.filter("count = 1"), Row(1) :: Nil)
        df.cache()
        try {
          checkAnswer(df, Row(1) :: Nil)
          assert(InvocationCounter.count == 1)
        } finally {
          df.unpersist()
        }
      }
    }
  }

  test("invalid CALL arguments do not invoke the procedure") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter_arg"),
      UnboundParameterizedCountingProcedure)
    checkError(
      exception = intercept[AnalysisException] {
        sql("CALL cat.ns.counter_arg(CAST(rand() * 10 AS INT))")
      },
      condition = "NON_FOLDABLE_ARGUMENT",
      parameters = Map(
        "funcName" -> toSQLId("counter_arg"),
        "paramName" -> toSQLId("x"),
        "paramType" -> toSQLType("INT")))
    assert(InvocationCounter.count == 0)
  }

  test("CALL query execution descriptions do not invoke the procedure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    Seq("CALL cat.ns.counter()", "EXECUTE IMMEDIATE 'CALL cat.ns.counter()'").foreach { text =>
      InvocationCounter.reset()
      val plan = spark.sessionState.sqlParser.parsePlan(text)
      val qe = spark.sessionState.executePlan(plan)
      qe.assertAnalyzed()
      qe.toString
      qe.simpleString
      qe.stringWithStats
      qe.debug.codegenToSeq()
      assert(InvocationCounter.count == 0)
      qe.commandExecuted
      assert(InvocationCounter.count == 1)
      qe.toString
      qe.simpleString
      qe.stringWithStats
      qe.debug.codegenToSeq()
      assert(InvocationCounter.count == 1)
    }
  }

  test("CALL result is reused by schema, derived plans and semantic comparison") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("CALL cat.ns.counter()")
    assert(InvocationCounter.count == 1)
    assert(df.schema.fieldNames === Array("count"))
    val filtered = df.filter("count = 1")
    checkAnswer(filtered, Row(1) :: Nil)
    checkAnswer(df.join(df, Seq("count")), Row(1) :: Nil)
    assert(df.sameSemantics(df))
    df.semanticHash()
    checkAnswer(df, Row(1) :: Nil)
    assert(InvocationCounter.count == 1)
    // A second execution returns another result, so it is not the same as the first.
    val second = sql("CALL cat.ns.counter()")
    checkAnswer(second, Row(2) :: Nil)
    assert(second.sameSemantics(second))
    assert(!df.sameSemantics(second))
    assert(df.semanticHash() != second.semanticHash())
  }

  test("EXPLAIN retains analysis errors for other queries") {
    val output = sql("EXPLAIN EXTENDED SELECT * FROM no_such_call_test_table")
      .collect().map(_.getString(0)).mkString("\n")
    assert(output.contains("== Parsed Logical Plan =="))
    assert(output.contains("TABLE_OR_VIEW_NOT_FOUND"))
  }

  test("DataFrame explain does not re-invoke CALL") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("CALL cat.ns.counter()")
    assert(!df.isStreaming)
    assert(df.storageLevel == StorageLevel.NONE)
    df.unpersist()
    df.explain("extended")
    assert(InvocationCounter.count == 1)
    checkAnswer(df, Row(1) :: Nil)
    assert(InvocationCounter.count == 1)
  }

  test("EXPLAIN and parse_sql ANALYZE do not invoke dynamic CALL") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val explainOutput = sql("EXPLAIN EXECUTE IMMEDIATE 'CALL cat.ns.counter()'")
      .collect().map(_.getString(0)).mkString("\n")
    assert(explainOutput.contains("cat.ns.counter"))
    assert(!explainOutput.contains("Error occurred during query planning"))
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      val statements = Seq(
        "CALL cat.ns.counter()",
        "EXECUTE IMMEDIATE ''CALL cat.ns.counter()''")
      statements.foreach { statement =>
        val parsed = sql(s"SELECT parse_sql('$statement', 'ANALYZE')").head().getString(0)
        assert(parsed.contains("\"analyze_success\":true"))
      }
    }
    assert(InvocationCounter.count == 0)
  }

  test("a CALL under another operator fails with NESTED_CALL without running it") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    // A CALL's columns are known only after it runs, so an operator above it cannot be resolved.
    val call = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
    checkError(
      exception = intercept[AnalysisException] {
        spark.sessionState.executePlan(Limit(Literal(1), call)).assertAnalyzed()
      },
      condition = "UNSUPPORTED_FEATURE.NESTED_CALL",
      parameters = Map.empty,
      context = ExpectedContext(fragment = "CALL cat.ns.counter()", start = 0, stop = 20))
    assert(InvocationCounter.count == 0)
    // A staged CALL, as under EXPLAIN, does not run and may be nested.
    val staged = call.transform { case c: Call => c.copy(execute = false) }
    spark.sessionState.executePlan(Limit(Literal(1), staged)).assertAnalyzed()
    assert(InvocationCounter.count == 0)
  }

  test("a CALL in a subquery fails with NESTED_CALL without running it") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val call = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
    Seq(
      Filter(Exists(call), OneRowRelation()),
      LateralJoin(OneRowRelation(), LateralSubquery(call), Inner, None)).foreach { plan =>
      checkError(
        exception = intercept[AnalysisException] {
          spark.sessionState.executePlan(plan).assertAnalyzed()
        },
        condition = "UNSUPPORTED_FEATURE.NESTED_CALL",
        parameters = Map.empty,
        context = ExpectedContext(fragment = "CALL cat.ns.counter()", start = 0, stop = 20))
    }
    assert(InvocationCounter.count == 0)
    // A staged CALL, as under EXPLAIN, does not run and may be in a subquery.
    val staged = call.transform { case c: Call => c.copy(execute = false) }
    spark.sessionState.executePlan(Filter(Exists(staged), OneRowRelation())).assertAnalyzed()
    assert(InvocationCounter.count == 0)
  }

  test("EXPLAIN and parse_sql ANALYZE accept a dynamic CALL whose argument does not fold") {
    InvocationCounter.reset()
    catalog.createProcedure(
      Identifier.of(Array("ns"), "counter_arg"), UnboundParameterizedCountingProcedure)
    val explainOutput = sql("EXPLAIN EXECUTE IMMEDIATE 'CALL cat.ns.counter_arg(rand(0))'")
      .collect().map(_.getString(0)).mkString("\n")
    assert(explainOutput.contains("== Physical Plan =="))
    assert(explainOutput.contains("cat.ns.counter_arg"))
    assert(!explainOutput.contains("Error occurred during query planning"))
    withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      Seq(
        "CALL cat.ns.counter_arg(rand(0))",
        "EXECUTE IMMEDIATE ''CALL cat.ns.counter_arg(rand(0))''").foreach { statement =>
        val parsed = sql(s"SELECT parse_sql('$statement', 'ANALYZE')").head().getString(0)
        assert(parsed.contains("\"analyze_success\":true"), parsed)
      }
    }
    // Running the CALL still rejects the argument before the procedure runs.
    Seq(
      "CALL cat.ns.counter_arg(rand(0))",
      "EXECUTE IMMEDIATE 'CALL cat.ns.counter_arg(rand(0))'").foreach { statement =>
      checkError(
        exception = intercept[AnalysisException](sql(statement)),
        condition = "NON_FOLDABLE_ARGUMENT",
        parameters = Map(
          "funcName" -> toSQLId("counter_arg"),
          "paramName" -> toSQLId("x"),
          "paramType" -> toSQLType(IntegerType)))
    }
    assert(InvocationCounter.count == 0)
  }

  test("EXPLAIN and parse_sql ANALYZE of EXECUTE IMMEDIATE INTO a CALL do not invoke it") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    withSessionVariable("call_into_target") {
      sql("DECLARE VARIABLE call_into_target INT")
      sql("EXPLAIN EXECUTE IMMEDIATE 'CALL cat.ns.counter()' INTO call_into_target").collect()
      withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
        val statement = "EXECUTE IMMEDIATE ''CALL cat.ns.counter()'' INTO call_into_target"
        sql(s"SELECT parse_sql('$statement', 'ANALYZE')").collect()
      }
    }
    assert(InvocationCounter.count == 0)
  }

  test("EXPLAIN and parse_sql ANALYZE in a SQL script do not invoke a CALL assigned INTO") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    // The script runs the EXPLAIN, which does not run the assignment it explains.
    sql(
      """BEGIN
        |  DECLARE v INT;
        |  EXPLAIN EXECUTE IMMEDIATE 'CALL cat.ns.counter()' INTO v;
        |END""".stripMargin).collect()
    withSessionVariable("call_into_target") {
      sql("DECLARE VARIABLE call_into_target INT")
      withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
        val statement = "EXECUTE IMMEDIATE ''CALL cat.ns.counter()'' INTO call_into_target"
        val result = sql(
          s"""BEGIN
             |  SELECT parse_sql('$statement', 'ANALYZE');
             |END""".stripMargin).collect()
        // The statement parses, so its analysis is what does not invoke the CALL.
        assert(result.head.get(0).toString.replaceAll("\\s", "")
          .contains("\"parse_success\":true"), result.head)
      }
    }
    assert(InvocationCounter.count == 0)
  }

  test("debug codegen helpers do not invoke an unexecuted CALL") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val plan = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
    val qe = spark.sessionState.executePlan(plan)
    qe.debug.codegen()
    withTempPath { dir =>
      qe.debug.toFile(dir.getCanonicalPath)
    }
    assert(InvocationCounter.count == 0)
  }

  test("explain strings of a CALL are built once and do not re-invoke it") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val plan = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
    val qe = spark.sessionState.executePlan(plan)
    val before = Seq.fill(3)(qe.toString)
    assert(before.distinct.size == 1)
    assert(InvocationCounter.count == 0)
    assert(!before.head.contains("CommandResult"), before.head)
    qe.commandExecuted
    assert(InvocationCounter.count == 1)
    // Once the CALL ran, the string describes the plan that ran it, and is built once too.
    val after = Seq.fill(3)(qe.toString)
    assert(after.distinct.size == 1)
    assert(after.head.contains("CommandResult"), after.head)
    assert(InvocationCounter.count == 1)
  }

  test("legacy: a CALL runs during analysis and its result is reused") {
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    withSQLConf(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key -> "true") {
      InvocationCounter.reset()
      // The analysis replaces the CALL with its result, even when the plan is not executed.
      val plan = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
      val qe = spark.sessionState.executePlan(plan, CommandExecutionMode.SKIP)
      assert(qe.analyzed.isInstanceOf[CommandResult])
      assert(qe.analyzed.schema.fieldNames === Array("count"))
      assert(InvocationCounter.count == 1)

      InvocationCounter.reset()
      val df = sql("CALL cat.ns.counter()")
      assert(InvocationCounter.count == 1)
      assert(df.queryExecution.analyzed.isInstanceOf[CommandResult])
      assert(df.schema.fieldNames === Array("count"))
      checkAnswer(df, Row(1) :: Nil)
      checkAnswer(df, Row(1) :: Nil)
      checkAnswer(df.filter("count = 1"), Row(1) :: Nil)
      assert(df.sameSemantics(df))
      df.explain("extended")
      assert(InvocationCounter.count == 1)
    }
  }

  test("legacy: EXPLAIN and parse_sql ANALYZE do not invoke a CALL") {
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    withSQLConf(
        SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key -> "true",
        SQLConf.PARSE_SQL_ENABLED.key -> "true") {
      InvocationCounter.reset()
      Seq("CALL cat.ns.counter()", "EXECUTE IMMEDIATE 'CALL cat.ns.counter()'").foreach { text =>
        val output = sql(s"EXPLAIN EXTENDED $text").collect().map(_.getString(0)).mkString("\n")
        assert(output.contains("cat.ns.counter"), output)
        assert(!output.contains("Error occurred during query planning"), output)
      }
      Seq("CALL cat.ns.counter()", "EXECUTE IMMEDIATE ''CALL cat.ns.counter()''").foreach {
        statement =>
          val parsed = sql(s"SELECT parse_sql('$statement', 'ANALYZE')").head().getString(0)
          assert(parsed.contains("\"analyze_success\":true"), parsed)
      }
      assert(InvocationCounter.count == 0)
    }
  }

  test("legacy: invalid CALL arguments do not invoke the procedure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "counter_arg"),
      UnboundParameterizedCountingProcedure)
    withSQLConf(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key -> "true") {
      InvocationCounter.reset()
      checkError(
        exception = intercept[AnalysisException] {
          sql("CALL cat.ns.counter_arg(CAST(rand() * 10 AS INT))")
        },
        condition = "NON_FOLDABLE_ARGUMENT",
        parameters = Map(
          "funcName" -> toSQLId("counter_arg"),
          "paramName" -> toSQLId("x"),
          "paramType" -> toSQLType("INT")))
      assert(InvocationCounter.count == 0)
    }
  }

  test("legacy: a CALL under another operator runs during analysis") {
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    withSQLConf(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key -> "true") {
      InvocationCounter.reset()
      val call = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
      checkAnswer(Dataset.ofRows(spark, Limit(Literal(1), call)), Row(1) :: Nil)
      assert(InvocationCounter.count == 1)
    }
  }

  test("legacy: EXECUTE IMMEDIATE runs a CALL during analysis") {
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    withSQLConf(SQLConf.LEGACY_RUN_CALL_DURING_ANALYSIS.key -> "true") {
      InvocationCounter.reset()
      val df = sql("EXECUTE IMMEDIATE 'CALL cat.ns.counter()'")
      assert(InvocationCounter.count == 1)
      checkAnswer(df, Row(1) :: Nil)
      assert(InvocationCounter.count == 1)
      withSessionVariable("legacy_call_into_v") {
        sql("DECLARE legacy_call_into_v INT")
        sql("EXECUTE IMMEDIATE 'CALL cat.ns.counter()' INTO legacy_call_into_v")
        checkAnswer(sql("SELECT legacy_call_into_v"), Row(2) :: Nil)
      }
      assert(InvocationCounter.count == 2)
    }
  }

  test("jobs that a procedure submits are recorded under the CALL's SQL execution") {
    catalog.createProcedure(Identifier.of(Array("ns"), "run_job"), UnboundJobProcedure)
    Seq("true", "false").foreach { wholeStage =>
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
        val statusStore = spark.sharedState.statusStore
        val before = statusStore.executionsList().map(_.executionId).toSet
        checkAnswer(sql("CALL cat.ns.run_job()"), Row(10L) :: Nil)
        spark.sparkContext.listenerBus.waitUntilEmpty()
        val callExecutions = statusStore.executionsList()
          .filterNot(e => before.contains(e.executionId))
          .filter(_.physicalPlanDescription.contains("run_job"))
        assert(callExecutions.nonEmpty, s"no SQL execution for the CALL (wholeStage=$wholeStage)")
        assert(callExecutions.exists(_.jobs.nonEmpty),
          s"the procedure's job is not under the CALL's execution (wholeStage=$wholeStage)")
      }
    }
  }

  test("writers and an expression self-join reuse a multi-row CALL result") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "two_rows"), UnboundTwoRowsProcedure)
    val df = sql("CALL cat.ns.two_rows()")
    assert(InvocationCounter.count == 1)
    withTable("cat.ns.two_rows_overwrite") {
      df.write.mode("overwrite").saveAsTable("cat.ns.two_rows_overwrite")
      checkAnswer(spark.table("cat.ns.two_rows_overwrite"), Row(1) :: Row(2) :: Nil)
    }
    withTable("cat.two_rows_options") {
      df.write.format(classOf[CatalogSupportingInMemoryTableProvider].getName)
        .option("catalog", "cat").option("name", "two_rows_options")
        .save()
      checkAnswer(spark.table("cat.two_rows_options"), Row(1) :: Row(2) :: Nil)
    }
    checkAnswer(df.join(df, df("c") === df("c")), Row(1, 1) :: Row(2, 2) :: Nil)
    assert(InvocationCounter.count == 1)
  }

  test("executed CALL is planned as CallExec") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val executedPlan = sql("CALL cat.ns.sum(5, 5)").queryExecution.executedPlan
    val commandResult = executedPlan.collectFirst { case c: CommandResultExec => c }
    assert(commandResult.isDefined, s"expected a CommandResultExec, but got:\n$executedPlan")
    assert(commandResult.get.commandPhysicalPlan.isInstanceOf[CallExec])
    // It is described by the procedure's qualified name, not by the procedure object.
    val description = commandResult.get.commandPhysicalPlan.simpleString(25)
    assert(description.contains("cat.ns.sum"), description)
    assert(!description.contains("$"), description)
  }

  test("CALL results are used as merge sources") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("CALL cat.ns.counter()")
    val writer = df.mergeInto("cat.ns.target", org.apache.spark.sql.functions.lit(true))
      .asInstanceOf[org.apache.spark.sql.classic.MergeIntoWriter[Row]]
    writer.whenNotMatched().insertAll()
    val merge = writer.mergeCommand().asInstanceOf[MergeIntoTable]
    assert(merge.sourceTable.output.map(_.name) === Seq("count"))
    assert(InvocationCounter.count == 1)
  }

  test("CALL physical plan copies share the QueryExecution result") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("CALL cat.ns.counter()")
    val result = df.queryExecution.executedPlan.collectFirst { case c: CommandResultExec => c }.get
    val call = result.commandPhysicalPlan.asInstanceOf[CallExec]
    val copy = call.copy()
    assert(copy.resultOutput.map(_.name) === Seq("count"))
    assert(copy.executeCollect().length == 1)
    checkAnswer(df, Row(1) :: Nil)
    assert(InvocationCounter.count == 1)
  }

  test("CALL copies made before execution share the same result") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val plan = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
    val qe = spark.sessionState.executePlan(plan, CommandExecutionMode.NON_ROOT)
    val call = qe.sparkPlan.collectFirst { case c: CallExec => c }.get
    val copy = call.copy()
    assert(qe.executedPlan.executeCollect().length == 1)
    assert(copy.resultOutput.map(_.name) === Seq("count"))
    assert(call.resultOutput.map(_.name) === Seq("count"))
    assert(copy.executeCollect().length == 1)
    assert(InvocationCounter.count == 1)
  }

  test("reading the physical plan of a CALL does not invoke the procedure") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val plan = spark.sessionState.sqlParser.parsePlan("CALL cat.ns.counter()")
    val qe = spark.sessionState.executePlan(plan, CommandExecutionMode.SKIP)
    val call = qe.sparkPlan.collectFirst { case c: CallExec => c }.get
    assert(qe.sparkPlan.output.isEmpty)
    assert(qe.sparkPlan.schema.isEmpty)
    assert(qe.executedPlan.output.isEmpty)
    assert(qe.executedPlan.schema.isEmpty)
    qe.executedPlan.treeString
    assert(InvocationCounter.count == 0)
    intercept[SparkException](call.resultOutput)
    qe.executedPlan.executeCollect()
    assert(call.resultOutput.map(_.name) === Seq("count"))
    assert(InvocationCounter.count == 1)
  }

  test("CALL results are formatted with their columns") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val executedPlan = sql("CALL cat.ns.sum(5, 5)").queryExecution.executedPlan
    assert(HiveResult.hiveResultString(executedPlan) === Seq("10"))
  }

  test("CALL results keep their rows with the legacy empty output of V2 write commands") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    withSQLConf(SQLConf.LEGACY_EMPTY_V2_WRITE_COMMAND_OUTPUT.key -> "true") {
      checkAnswer(sql("CALL cat.ns.sum(5, 5)"), Row(10) :: Nil)
    }
  }

  test("collecting a CALL describes it with the arguments it ran with") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val df = withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      sql("CALL cat.ns.sum(size(map(1, 1, 1, 2)), 0)")
    }
    // Optimizing the arguments again would fail on the duplicated map key.
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "EXCEPTION") {
      assert(df.collect().toSeq == Seq(Row(1)))
      val qe = df.queryExecution
      assert(qe.explainString(ExtendedMode).contains("sum"))
      // The other descriptions render the plan that ran too, not a staged copy planned again.
      Seq(qe.toString, qe.simpleString, qe.stringWithStats).foreach { description =>
        assert(description.contains("CommandResult"), description)
        assert(!description.contains("ExplainOnly"), description)
      }
      qe.debug.codegenToSeq()
    }
  }

  test("caching a CALL before schema access reuses its result") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("CALL cat.ns.counter()")
    assert(InvocationCounter.count == 1)
    df.cache()
    try {
      checkAnswer(df, Row(1) :: Nil)
      checkAnswer(df, Row(1) :: Nil)
      assert(InvocationCounter.count == 1)
    } finally {
      df.unpersist()
    }
  }

  test("CALL result columns are addressable via the DataFrame API") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val df = sql("CALL cat.ns.sum(5, 5)")
    // The result columns are known only after execution, but must be addressable via the
    // DataFrame API consistently with `df.schema` (they come from the executed plan, not the
    // empty output of the `Call` logical node).
    assert(df.schema.fieldNames === Array("out"))
    checkAnswer(df.select(df("out")), Row(10) :: Nil)
    checkAnswer(df.select(df.col("out")), Row(10) :: Nil)
    checkAnswer(df.select(df.col("*")), Row(10) :: Nil)
    assert(df.drop("out").columns.isEmpty)
    assert(df.drop("nonexistent").columns === Array("out"))
  }

  test("CALL result columns support DataFrame numeric aggregation") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    // `groupBy().mean()` enumerates numeric columns via `Dataset.numericColumns`, which resolves
    // against the result of the executed CALL, as the analyzed `Call` has no output.
    checkAnswer(sql("CALL cat.ns.sum(5, 5)").groupBy().mean(), Row(10.0) :: Nil)
  }

  test("na functions operate on the CALL result columns") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    val df = sql("CALL cat.ns.sum(5, 5)")
    // `na.fill`/`na.replace` enumerate columns from the result of the executed CALL, as the
    // analyzed `Call` has no output.
    assert(df.na.fill(0L).columns === Array("out"))
    assert(df.na.fill(Map("out" -> 0)).columns === Array("out"))
    val replaced = df.na.replace(Seq("out"), Map(10 -> 20))
    assert(replaced.columns === Array("out"))
    checkAnswer(replaced, Row(20) :: Nil)
  }

  test("writing a CALL result to a table uses the executed result") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("CALL cat.ns.counter()")
    assert(InvocationCounter.count == 1)
    assert(df.schema.fieldNames === Array("count"))
    assert(InvocationCounter.count == 1)
    withTable("cat.ns.call_results") {
      df.write.saveAsTable("cat.ns.call_results")
      // Writing must reuse the already-executed result (real schema + cached rows), not re-plan the
      // empty-output `Call` node, which would build a schemaless table and invoke the procedure
      // a second time.
      assert(InvocationCounter.count == 1)
      val written = spark.table("cat.ns.call_results")
      assert(written.schema.fieldNames === Array("count"))
      checkAnswer(written, Row(1) :: Nil)
    }
  }

  test("caching a CALL DataFrame does not re-invoke the procedure") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("CALL cat.ns.counter()")
    assert(InvocationCounter.count == 1)
    assert(df.schema.fieldNames === Array("count"))
    assert(InvocationCounter.count == 1)
    // Caching must reuse the already-executed result (a CommandResult holding the rows), not the
    // empty-output `Call` node, which would invoke the procedure a second time when materialized.
    df.persist()
    try {
      checkAnswer(df, Row(1) :: Nil)
      assert(InvocationCounter.count == 1)
    } finally {
      df.unpersist()
    }
  }

  test("EXPLAIN CALL does not invoke the procedure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    // NonExecutableSum.call throws; EXPLAIN must render the CALL without invoking the procedure.
    val explain = sql("EXPLAIN CALL cat.ns.sum(5, 5)").head().get(0).toString
    assert(explain.contains("cat.ns.sum(5, 5)"))
  }

  test("EXECUTE IMMEDIATE 'CALL' runs the procedure and reports its result schema") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    // Without INTO the CALL is spliced by ResolveExecuteImmediate and run by the outer command
    // path, so it reports the procedure's real schema and rows -- not the empty `Call` output.
    val df = sql("EXECUTE IMMEDIATE 'CALL cat.ns.sum(5, 5)'")
    assert(df.schema.fieldNames === Array("out"))
    checkAnswer(df, Row(10) :: Nil)
  }

  test("EXECUTE IMMEDIATE 'CALL' invokes the procedure exactly once") {
    InvocationCounter.reset()
    catalog.createProcedure(Identifier.of(Array("ns"), "counter"), UnboundCountingProcedure)
    val df = sql("EXECUTE IMMEDIATE 'CALL cat.ns.counter()'")
    assert(InvocationCounter.count == 1)
    checkAnswer(df.filter("count = 1"), Row(1) :: Nil)
    checkAnswer(df, Row(1) :: Nil)
    assert(InvocationCounter.count == 1)
  }

  test("EXECUTE IMMEDIATE 'CALL' INTO assigns the procedure result to the target variable") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    withSessionVariable("call_into_v") {
      sql("DECLARE call_into_v INT")
      // With INTO the CALL is executed during analysis so its real output resolves the assignment.
      sql("EXECUTE IMMEDIATE 'CALL cat.ns.sum(5, 5)' INTO call_into_v")
      checkAnswer(sql("SELECT call_into_v"), Row(10) :: Nil)
    }
  }

  test("a CALL of EXECUTE IMMEDIATE in a SQL script does not see its local variables") {
    catalog.createProcedure(Identifier.of(Array("ns"), "read_v"), UnboundReadVariableProcedure)
    withSessionVariable("v") {
      sql("DECLARE VARIABLE v STRING DEFAULT 'session'")
      // The procedure reads `v` with SQL on the session, which sees the session variable, as
      // the dynamic SQL does, and not the local variable of the script that shadows it.
      ReadVariableProcedure.lastRead.set(null)
      sql("BEGIN DECLARE v STRING DEFAULT 'local'; " +
        "EXECUTE IMMEDIATE 'CALL cat.ns.read_v()'; END").collect()
      assert(ReadVariableProcedure.lastRead.get() == "session")
      ReadVariableProcedure.lastRead.set(null)
      checkAnswer(
        sql("BEGIN DECLARE v STRING DEFAULT 'local'; DECLARE r STRING; " +
          "EXECUTE IMMEDIATE 'CALL cat.ns.read_v()' INTO r; SELECT r; END"),
        Row("session") :: Nil)
      assert(ReadVariableProcedure.lastRead.get() == "session")
    }
  }

  test("SPARK-51350: Implement SHOW procedures") {
    catalog.createProcedure(Identifier.of(Array("ns"), "foo"), UnboundSum)
    catalog.createProcedure(Identifier.of(Array("ns"), "abc"), UnboundLongSum)
    catalog.createProcedure(Identifier.of(Array(""), "xyz"), UnboundComplexProcedure)
    catalog.createProcedure(Identifier.of(Array(), "xxx"), UnboundStructProcedure)

    sql("USE cat")
    withNamespace("cat2.db_1") {
      sql("CREATE NAMESPACE cat2.db_1")

      catalog("cat2").createProcedure(Identifier.of(Array("ns_1", "db_1"), "foo"),
        UnboundVoidProcedure)
      catalog("cat2").createProcedure(Identifier.of(Array("ns_1", "db_1"), "bar"),
        UnboundMultiResultProcedure)
      catalog("cat2").createProcedure(Identifier.of(Array(""), "foo"),
        UnboundVoidProcedure)
      catalog("cat2").createProcedure(Identifier.of(Array(), "bar"),
        UnboundMultiResultProcedure)

      checkAnswer(
        // uses default catalog and ns
        sql("SHOW PROCEDURES"),
        Row("cat", Array(), null, "xxx") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES IN ns"),
        Row("cat", Array("ns"), "ns", "abc") ::
          Row("cat", Array("ns"), "ns", "foo") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES IN cat.ns"),
        Row("cat", Array("ns"), "ns", "abc") ::
          Row("cat", Array("ns"), "ns", "foo") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES FROM cat.ns"),
        Row("cat", Array("ns"), "ns", "abc") ::
          Row("cat", Array("ns"), "ns", "foo") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES FROM ``"),
        Row("cat", Array(""), "", "xyz") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES FROM cat.``"),
        Row("cat", Array(""), "", "xyz") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES FROM cat2.ns_1.db_1"),
        Row("cat2", Array("ns_1", "db_1"), "db_1", "foo") ::
        Row("cat2", Array("ns_1", "db_1"), "db_1", "bar") :: Nil)

      // Switch catalog.
      sql("USE cat2")

      checkAnswer(
        sql("SHOW PROCEDURES IN cat.ns"),
        Row("cat", Array("ns"), "ns", "abc") ::
          Row("cat", Array("ns"), "ns", "foo") :: Nil)

      checkAnswer(
        // uses default catalog and ns
        sql("SHOW PROCEDURES"),
        Row("cat2", Array(), null, "bar") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES FROM ns_1.db_1"),
        Row("cat2", Array("ns_1", "db_1"), "db_1", "foo") ::
          Row("cat2", Array("ns_1", "db_1"), "db_1", "bar") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES FROM cat2.ns_1.db_1"),
        Row("cat2", Array("ns_1", "db_1"), "db_1", "foo") ::
          Row("cat2", Array("ns_1", "db_1"), "db_1", "bar") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES FROM ``"),
        Row("cat2", Array(""), "", "foo") :: Nil)

      checkAnswer(
        sql("SHOW PROCEDURES FROM cat2.``"),
        Row("cat2", Array(""), "", "foo") :: Nil)

      // Switch catalog back to 'cat' before clean up.
      sql("USE cat")
    }
  }

  test("a failure of the session connector is not hidden by a SQL procedure of that name") {
    withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key ->
          classOf[ThrowingProcedureSessionCatalog].getName,
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      spark.sessionState.catalogManager.reset()
      try {
        sql("CREATE PROCEDURE default.sqlproc() BEGIN SELECT 1; END")
        // The connector throws for this name, so the SQL procedure must not run instead.
        // The same holds for a name without a catalog or schema.
        Seq("DESCRIBE PROCEDURE spark_catalog.default.sqlproc",
          "SHOW CREATE PROCEDURE spark_catalog.default.sqlproc",
          "DESCRIBE PROCEDURE spark_catalog.default.nope",
          "DESCRIBE PROCEDURE sqlproc",
          "SHOW CREATE PROCEDURE sqlproc",
          "DESCRIBE PROCEDURE default.sqlproc",
          "CALL spark_catalog.default.sqlproc()",
          "CALL default.sqlproc()",
          "CALL sqlproc()").foreach { statement =>
          Seq("true", "false").foreach { path =>
            withSQLConf(SQLConf.PATH_ENABLED.key -> path) {
              val error = intercept[AnalysisException](sql(statement))
              assert(error.getCondition == "FAILED_TO_LOAD_ROUTINE", s"$statement, path $path")
              // The name reported is the one of the procedure, not of a virtual system schema
              // that the search of an unqualified name tries first.
              val routineName = error.getMessageParameters.get("routineName")
              assert(!routineName.contains("system"), s"$statement, path $path: $routineName")
              assert(routineName.contains("default") || statement.endsWith("nope"),
                s"$statement, path $path: $routineName")
            }
          }
        }
      } finally {
        sql("DROP PROCEDURE IF EXISTS default.sqlproc")
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  test("an analysis error of the session connector is raised also with several candidates") {
    withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key ->
          classOf[AnalysisErrorProcedureSessionCatalog].getName,
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "true") {
      spark.sessionState.catalogManager.reset()
      try {
        sql("CREATE SCHEMA IF NOT EXISTS default2")
        sql("CREATE PROCEDURE default2.sqlproc() BEGIN SELECT 1; END")
        sql("SET PATH = spark_catalog.default, spark_catalog.default2")
        // The connector fails on the first candidate with an analysis error: it is raised, and
        // the SQL procedure of the second candidate does not run instead.
        Seq("DESCRIBE PROCEDURE sqlproc", "CALL sqlproc()").foreach { statement =>
          val error = intercept[AnalysisException](sql(statement))
          assert(error.getCondition == "INTERNAL_ERROR", statement)
        }
      } finally {
        sql("SET PATH = DEFAULT_PATH")
        sql("DROP PROCEDURE IF EXISTS default2.sqlproc")
        sql("DROP SCHEMA IF EXISTS default2")
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  test("a session connector that reports a missing procedure as not found is a miss") {
    withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key ->
          classOf[NotFoundProcedureSessionCatalog].getName,
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      spark.sessionState.catalogManager.reset()
      try {
        sql("CREATE PROCEDURE default.sqlproc() BEGIN SELECT 1; END")
        assert(sql("DESCRIBE PROCEDURE spark_catalog.default.sqlproc").collect().nonEmpty)
        val error = intercept[AnalysisException](
          sql("DESCRIBE PROCEDURE spark_catalog.default.nope"))
        assert(error.getCondition == "UNRESOLVED_ROUTINE")
      } finally {
        sql("DROP PROCEDURE IF EXISTS default.sqlproc")
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  test("SHOW and DESCRIBE combine SQL and session connector procedures") {
    withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> classOf[ProcedureSessionCatalog].getName,
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      spark.sessionState.catalogManager.reset()
      try {
        sql("CREATE PROCEDURE default.sqlproc() BEGIN END")
        sql("CREATE SCHEMA v1_only")
        sql("CREATE PROCEDURE v1_only.sqlproc() BEGIN END")
        checkAnswer(sql("SHOW PROCEDURES IN spark_catalog.v1_only"),
          Seq(Row("spark_catalog", Array("v1_only"), "v1_only", "sqlproc")))
        checkAnswer(sql("SHOW PROCEDURES IN spark_catalog.default"),
          Seq(Row("spark_catalog", Array("default"), "default", "connector_proc"),
            Row("spark_catalog", Array("default"), "default", "sqlproc")))
        checkAnswer(sql("SHOW PROCEDURES IN spark_catalog.connector_ns.child"),
          Seq(Row("spark_catalog", Array("connector_ns", "child"), "child", "connector_proc")))
        checkAnswer(sql("DESCRIBE PROCEDURE EXTENDED spark_catalog.default.connector_proc"),
          Seq(Row("Procedure:   connector_proc"), Row("Description: session connector"),
            Row("Parameters:  ()")))
        sql("CREATE PROCEDURE default.connector_proc() BEGIN SELECT 200; END")
        checkAnswer(sql("CALL spark_catalog.default.connector_proc()"), Row(100))
        checkAnswer(sql("DESCRIBE PROCEDURE spark_catalog.default.connector_proc"),
          Seq(Row("Procedure:   connector_proc"), Row("Description: session connector"),
            Row("Parameters:  ()")))
      } finally {
        sql("DROP PROCEDURE IF EXISTS default.sqlproc")
        sql("DROP PROCEDURE IF EXISTS default.connector_proc")
        sql("DROP PROCEDURE IF EXISTS v1_only.sqlproc")
        sql("DROP SCHEMA IF EXISTS v1_only")
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  test("SHOW CREATE rejects connector procedures without a SQL definition") {
    withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
      catalog.createProcedure(Identifier.of(Array("ns"), "foo"), UnboundSum)
      checkError(
        exception = intercept[AnalysisException](sql("SHOW CREATE PROCEDURE cat.ns.foo")),
        condition = "UNSUPPORTED_PROCEDURE_SHOW_CREATE",
        parameters = Map.empty)
    }
  }

  test("connector procedures are unchanged while the SQL stored procedure flag is off") {
    withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "false") {
      catalog.createProcedure(Identifier.of(Array("ns"), "foo"), UnboundSum)
      checkAnswer(sql("CALL cat.ns.foo(5, 5)"), Row(10) :: Nil)
      checkAnswer(
        sql("SHOW PROCEDURES IN cat.ns"),
        Row("cat", Array("ns"), "ns", "foo") :: Nil)
      checkAnswer(
        sql("DESCRIBE PROCEDURE cat.ns.foo"),
        Row("Procedure:   sum") :: Row("Description: sum integers") :: Nil)
      // The syntax of SQL stored procedures is rejected.
      Seq("DESCRIBE PROCEDURE EXTENDED cat.ns.foo", "SHOW CREATE PROCEDURE cat.ns.foo")
        .foreach { statement =>
          val error = intercept[SqlScriptingException] { sql(statement) }
          assert(error.getCondition == "PROCEDURE_NOT_SUPPORTED", statement)
        }
    }
  }

  test("session catalog procedures behave as before while the SQL stored procedure flag is off") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true") {
      withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
        sql("CREATE PROCEDURE default.off_proc() BEGIN SELECT 1; END")
      }
      try {
        withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "false") {
          // The plain session catalog has no procedures, as before SQL stored procedures.
          Seq(
            "SHOW PROCEDURES",
            "SHOW PROCEDURES IN spark_catalog.default",
            "DESCRIBE PROCEDURE spark_catalog.default.off_proc").foreach { statement =>
            checkError(
              exception = intercept[AnalysisException](sql(statement)),
              condition = "MISSING_CATALOG_ABILITY.PROCEDURES",
              parameters = Map("plugin" -> "spark_catalog"))
          }
          withSQLConf(
              SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key ->
                classOf[ProcedureSessionCatalog].getName,
              SQLConf.PATH_ENABLED.key -> "false") {
            spark.sessionState.catalogManager.reset()
            // A session catalog that has connector procedures lists only those.
            checkAnswer(sql("SHOW PROCEDURES IN spark_catalog.default"),
              Seq(Row("spark_catalog", Array("default"), "default", "connector_proc")))
            checkAnswer(sql("DESCRIBE PROCEDURE spark_catalog.default.connector_proc"),
              Seq(Row("Procedure:   connector_proc"), Row("Description: session connector"),
                Row("Parameters:  ()")))
          }
        }
      } finally {
        spark.sessionState.catalogManager.reset()
        withSQLConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key -> "true") {
          sql("DROP PROCEDURE IF EXISTS default.off_proc")
        }
      }
    }
  }

  test("default values with expressions") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSumWithDefaultExpr)
    checkAnswer(sql("CALL cat.ns.sum(5)"), Row(9) :: Nil)
  }

  test("simple procedure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "simple_sum"), SimpleSum)
    checkAnswer(sql("CALL cat.ns.simple_sum(3, 7)"), Row(10) :: Nil)
    checkAnswer(sql("CALL cat.ns.simple_sum(in2 => 4, in1 => 6)"), Row(10) :: Nil)
  }

  test("SPARK-61506: simple procedure with a late-resolving argument") {
    // `ResolveBinaryArithmetic` rewrites the timestamp subtraction into an interval addition that
    // still needs a time zone. `ResolveTimeZone` sets it in the next analyzer iteration, after
    // `BindProcedures` has run in that iteration.
    catalog.createProcedure(Identifier.of(Array("ns"), "simple_ts"), SimpleTimestampProcedure)
    val tsExpr = "TIMESTAMP '2026-01-02 00:00:00' - INTERVAL '1' DAY"
    val expected = Timestamp.valueOf("2026-01-01 00:00:00")
    checkAnswer(sql(s"CALL cat.ns.simple_ts($tsExpr)"), Row(expected, "none") :: Nil)
    checkAnswer(
      sql(s"CALL cat.ns.simple_ts(label => 'x', ts => $tsExpr)"),
      Row(expected, "x") :: Nil)
    checkError(
      exception = intercept[AnalysisException](
        sql(s"CALL cat.ns.simple_ts($tsExpr, 'x', 1)")
      ),
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> toSQLId("simple_ts"),
        "expectedNum" -> "[1, 2]",
        "actualNum" -> "3",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot))
  }

  test("SPARK-61506: other late-resolving arguments") {
    catalog.createProcedure(Identifier.of(Array("ns"), "simple_ts"), SimpleTimestampProcedure)
    val expected = Row(Timestamp.valueOf("2026-01-01 00:00:00"), "x") :: Nil
    Seq(
      "CAST('2026-01-01 00:00:00' AS TIMESTAMP)",
      // A DATE, which needs an implicit cast to the TIMESTAMP parameter once bound.
      "DATE '2026-01-02' - INTERVAL '1' DAY").foreach { ts =>
      checkAnswer(sql(s"CALL cat.ns.simple_ts(label => 'x', ts => $ts)"), expected)
    }
  }

  test("SPARK-61506: procedure that is both unbound and bound is used only after binding") {
    val binds = new AtomicInteger()
    catalog.createProcedure(
      Identifier.of(Array("ns"), "rebinding_ts"),
      new RebindingTimestampProcedure(binds, isBound = false))
    checkAnswer(
      sql("CALL cat.ns.rebinding_ts(TIMESTAMP '2026-01-02 00:00:00' - INTERVAL '1' DAY, 'x')"),
      Row(Timestamp.valueOf("2026-01-01 00:00:00"), "x") :: Nil)
    assert(binds.get() == 1)
    // EXPLAIN does not run the procedure, so later iterations see the bound `Call` again and must
    // not bind it again.
    val plan = explain("CALL cat.ns.rebinding_ts(label => 'x', ts => TIMESTAMP '2026-01-01')")
    assert(binds.get() == 2)
    assert(plan.contains("Call cat.ns.rebinding_ts(2026-01-01 00:00:00, x)"))
  }

  test("SPARK-61506: EXPLAIN CALL with a nondeterministic argument") {
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundNonExecutableSum)
    val plan = explain("CALL cat.ns.sum(rand(0), 1)")
    assert(plan.contains("Call cat.ns.sum(cast(rand(0) as int), 1)"))
  }

  test("SPARK-61506: CALL with a nondeterministic argument of the wrong type") {
    catalog.createProcedure(Identifier.of(Array("ns"), "simple_date"), SimpleDateProcedure)
    val call = "CALL cat.ns.simple_date(rand())"
    checkError(
      exception = intercept[AnalysisException](sql(call)),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "CALL",
        "paramIndex" -> "first",
        "inputSql" -> "\"rand()\"",
        "inputType" -> toSQLType("DOUBLE"),
        "requiredType" -> toSQLType("DATE")),
      context = ExpectedContext(fragment = call, start = 0, stop = call.length - 1))
  }

  test("SPARK-61506: CALL over a procedure that is only bound") {
    // Spark loads procedures as `UnboundProcedure`s, but `ResolvedProcedure` takes any procedure.
    val ident = Identifier.of(Array("ns"), "proc")
    val sum = Call(ResolvedProcedure(catalog, ident, new Sum), Seq(Literal(1), Literal(2)))
    checkAnswer(Dataset.ofRows(spark, sum), Row(3) :: Nil)
    // Analysis requires a bound `Call`. `BindProcedures` keeps `execute`, so the procedure is not
    // invoked.
    val notInvoked = Dataset.ofRows(spark, sum.copy(execute = false)).queryExecution.analyzed
    assert(notInvoked.isInstanceOf[Call], notInvoked)

    val ts = Timestamp.valueOf("2026-01-01 00:00:00")
    val procedure = new TimestampProcedure { override def name: String = "proc" }
    val tsCall = Call(ResolvedProcedure(catalog, ident, procedure), Seq(Literal(ts)))
    checkAnswer(Dataset.ofRows(spark, tsCall), Row(ts, "none") :: Nil)

    val inoutCall = Call(ResolvedProcedure(catalog, ident, InoutProcedure), Seq(Literal(1)))
    checkError(
      exception = intercept[SparkException](Dataset.ofRows(spark, inoutCall)),
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> "Unsupported parameter mode: INOUT"))

    val neither = new Procedure { override def name: String = "proc" }
    val neitherCall = Call(ResolvedProcedure(catalog, ident, neither), Seq(Literal(1)))
    checkError(
      exception = intercept[SparkException](Dataset.ofRows(spark, neitherCall)),
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> s"Unsupported procedure: ${neither.getClass.getName}"))
  }

  test("SPARK-61506: a CALL with a time window argument fails analysis") {
    // `TimeWindowing` and `SessionWindowing` put an operator under the `Call` before it is bound.
    catalog.createProcedure(Identifier.of(Array("ns"), "sum"), UnboundSum)
    Seq(
      "window(TIMESTAMP '2026-01-01 00:00:00', '1 hour')" -> "\"window\"",
      "window(TIMESTAMP '2026-01-01 00:00:00', '1 hour', '30 minutes')" -> "\"window\"",
      "session_window(TIMESTAMP '2026-01-01 00:00:00', '5 minutes')" -> "\"session_window\""
    ).foreach { case (window, invalidExprSqls) =>
      val call = s"CALL cat.ns.sum(in2 => (SELECT 1), in1 => $window)"
      checkError(
        exception = intercept[AnalysisException](sql(call)),
        condition = "UNSUPPORTED_EXPR_FOR_OPERATOR",
        parameters = Map("operator" -> "Call", "invalidExprSqls" -> invalidExprSqls),
        context = ExpectedContext(fragment = call, start = 0, stop = call.length - 1))
    }

    val window = "window(TIMESTAMP '2026-01-01 00:00:00', '1 hour')"
    Seq(
      s"CALL cat.ns.sum($window, IF(true OR max(1) > 0, 1, 2))" -> "\"window\", \"max(1)\"",
      s"CALL cat.ns.sum(max($window.start), 1)" -> "\"max(window.start)\""
    ).foreach { case (call, invalidExprSqls) =>
      checkError(
        exception = intercept[AnalysisException](sql(call)),
        condition = "UNSUPPORTED_EXPR_FOR_OPERATOR",
        parameters = Map("operator" -> "Call", "invalidExprSqls" -> invalidExprSqls),
        context = ExpectedContext(fragment = call, start = 0, stop = call.length - 1))
    }
  }

  test("SPARK-61506: a resolved CALL that is not bound fails analysis") {
    val call = Call(Project(Nil, LocalRelation()), Seq(Literal(1)))
    checkError(
      exception = intercept[SparkException](Dataset.ofRows(spark, call)),
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> "CALL is resolved but not bound: Project"))
  }

  test("SPARK-51780: Implement DESC PROCEDURE") {
    catalog.createProcedure(Identifier.of(Array("ns"), "foo"), SimpleSum)
    catalog.createProcedure(Identifier.of(Array("ns", "db"), "abc"), UnboundLongSum)
    catalog.createProcedure(Identifier.of(Array(""), "xyz"), UnboundComplexProcedure)
    catalog.createProcedure(Identifier.of(Array(), "xxx"), UnboundStructProcedure)

    sql("USE cat")
    withNamespace("cat2.db_1") {
      sql("CREATE NAMESPACE cat2.db_1")

      catalog("cat2").createProcedure(Identifier.of(Array("ns_1", "db_1"), "foo"),
        UnboundVoidProcedure)

      checkError(
        // check non-existing procedure
        exception = intercept[AnalysisException](
          sql("DESC PROCEDURE cat.ns.non_exist")
        ),
        sqlState = Some("38000"),
        condition = "FAILED_TO_LOAD_ROUTINE",
        parameters = Map("routineName" -> "`cat`.`ns`.`non_exist`")
      )

      checkAnswer(
        sql("DESC PROCEDURE cat.ns.foo"),
        Row("Procedure:   simple_sum") ::
          Row("Description: simple sum integers") ::
          Row("Parameters:  IN in1 INT") ::
          Row("             IN in2 INT") :: Nil)

      checkAnswer(
        // use DESCRIBE instead of DESC
        sql("DESCRIBE PROCEDURE cat.ns.foo"),
        Row("Procedure:   simple_sum") ::
          Row("Description: simple sum integers") ::
          Row("Parameters:  IN in1 INT") ::
          Row("             IN in2 INT") :: Nil)

      checkAnswer(
        // use default catalog
        sql("DESC PROCEDURE ns.foo"),
        Row("Procedure:   simple_sum") ::
          Row("Description: simple sum integers") ::
          Row("Parameters:  IN in1 INT") ::
          Row("             IN in2 INT") :: Nil)

      checkAnswer(
        // use multi-part namespace
        sql("DESCRIBE PROCEDURE cat.ns.db.abc"),
        Row("Procedure:   long_sum") ::
          Row("Description: sum longs") :: Nil)

      checkAnswer(
        // use multi-part namespace with default catalog
        sql("DESCRIBE PROCEDURE ns.db.abc"),
        Row("Procedure:   long_sum") ::
          Row("Description: sum longs") :: Nil)

      checkAnswer(
        sql("DESC PROCEDURE cat.``.xyz"),
        Row("Procedure:   complex") ::
          Row("Description: complex procedure") :: Nil)

      checkAnswer(
        sql("DESC PROCEDURE cat.xxx"),
        Row("Procedure:   struct_input") ::
          Row("Description: struct procedure") :: Nil)

      checkAnswer(
        // check across catalogs
        sql("DESC PROCEDURE cat2.ns_1.db_1.foo"),
        Row("Procedure:   void") ::
          Row("Description: void procedure") :: Nil)
    }
  }

  test("SPARK-51780: DESC PROCEDURE with binding failure") {
    catalog.createProcedure(Identifier.of(Array("ns"), "bind_fail"), UnboundBindFailProcedure)
    checkAnswer(
      sql("DESC PROCEDURE cat.ns.bind_fail"),
      Row("Procedure:   bind_fail") ::
      Row("Description: bind fail procedure") :: Nil)
  }

  test("SPARK-51780: DESC PROCEDURE with zero parameters") {
    catalog.createProcedure(
      Identifier.of(Array("ns"), "zero_params"), SimpleZeroParameterProcedure)
    checkAnswer(
      sql("DESC PROCEDURE cat.ns.zero_params"),
      Row("Procedure:   zero_params") ::
      Row("Description: zero parameter procedure") ::
      Row("Parameters:  ()") :: Nil)
  }

  test("SPARK-55982: DROP NAMESPACE CASCADE removes procedures") {
    sql("CREATE NAMESPACE cat.dropns")
    catalog.createProcedure(Identifier.of(Array("dropns"), "sum"), UnboundSum)
    // Procedure resolves before drop.
    checkAnswer(sql("CALL cat.dropns.sum(1, 2)"), Row(3) :: Nil)
    sql("DROP NAMESPACE cat.dropns CASCADE")
    // After cascade drop, the procedure must no longer resolve.
    checkError(
      exception = intercept[AnalysisException](sql("CALL cat.dropns.sum(1, 2)")),
      condition = "FAILED_TO_LOAD_ROUTINE",
      parameters = Map("routineName" -> "`cat`.`dropns`.`sum`"))
  }

  object UnboundBindFailProcedure extends UnboundProcedure {
    override def name: String = "bind_fail"
    override def description: String = "bind fail procedure"
    override def bind(inputType: StructType): BoundProcedure = {
      throw new UnsupportedOperationException("Cannot bind")
    }
  }

  object UnboundVoidProcedure extends UnboundProcedure {
    override def name: String = "void"
    override def description: String = "void procedure"
    override def bind(inputType: StructType): BoundProcedure = VoidProcedure
  }

  object VoidProcedure extends BoundProcedure {
    override def name: String = "void"

    override def description: String = "void procedure"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.StringType).build(),
      ProcedureParameter.in("in2", DataTypes.StringType).build()
    )

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      Collections.emptyIterator
    }
  }

  object UnboundMultiResultProcedure extends UnboundProcedure {
    override def name: String = "multi"
    override def description: String = "multi-result procedure"
    override def bind(inputType: StructType): BoundProcedure = MultiResultProcedure
  }

  object MultiResultProcedure extends BoundProcedure {
    override def name: String = "multi"

    override def description: String = "multi-result procedure"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array()

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val scans = java.util.Arrays.asList[Scan](
        Result(
          new StructType().add("out", DataTypes.IntegerType),
          Array(InternalRow(1))),
        Result(
          new StructType().add("out", DataTypes.StringType),
          Array(InternalRow(UTF8String.fromString("last"))))
      )
      scans.iterator()
    }
  }

  object UnboundNonExecutableSum extends UnboundProcedure {
    override def name: String = "sum"
    override def description: String = "sum integers"
    override def bind(inputType: StructType): BoundProcedure = NonExecutableSum
  }

  object NonExecutableSum extends BoundProcedure {
    override def name: String = "sum"

    override def description: String = "sum integers"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.IntegerType).build(),
      ProcedureParameter.in("in2", DataTypes.IntegerType).build()
    )

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      throw new UnsupportedOperationException()
    }
  }

  object InvocationCounter {
    private val counter = new AtomicInteger(0)
    def reset(): Unit = counter.set(0)
    def count: Int = counter.get()
    def increment(): Int = counter.incrementAndGet()
  }

  object UnboundNonLocalProcedure extends UnboundProcedure {
    override def name: String = "non_local"
    override def description: String = "returns a non-local scan"
    override def bind(inputType: StructType): BoundProcedure = NonLocalProcedure
  }

  object NonLocalProcedure extends BoundProcedure {
    override def name: String = "non_local"
    override def description: String = "returns a non-local scan"
    override def isDeterministic: Boolean = true
    override def parameters: Array[ProcedureParameter] = Array.empty
    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val scan = new Scan {
        override def readSchema(): StructType = new StructType()
      }
      Collections.singleton[Scan](scan).iterator()
    }
  }

  object UnboundJobProcedure extends UnboundProcedure {
    override def name: String = "run_job"
    override def description: String = "runs a Spark job"
    override def bind(inputType: StructType): BoundProcedure = JobProcedure
  }

  object JobProcedure extends BoundProcedure {
    override def name: String = "run_job"
    override def description: String = "runs a Spark job"
    override def isDeterministic: Boolean = false
    override def parameters: Array[ProcedureParameter] = Array.empty
    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val count = org.apache.spark.sql.SparkSession.active.sparkContext.parallelize(1 to 10).count()
      val result = Result(
        new StructType().add("count", DataTypes.LongType),
        Array(InternalRow(count)))
      Collections.singleton[Scan](result).iterator()
    }
  }

  object UnboundTwoRowsProcedure extends UnboundProcedure {
    override def name: String = "two_rows"
    override def description: String = "returns two rows and counts invocations"
    override def bind(inputType: StructType): BoundProcedure = TwoRowsProcedure
  }

  object TwoRowsProcedure extends BoundProcedure {
    override def name: String = "two_rows"
    override def description: String = "returns two rows and counts invocations"
    override def isDeterministic: Boolean = false
    override def parameters: Array[ProcedureParameter] = Array.empty
    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      InvocationCounter.increment()
      val result = Result(
        new StructType().add("c", DataTypes.IntegerType),
        Array(InternalRow(1), InternalRow(2)))
      Collections.singleton[Scan](result).iterator()
    }
  }

  object UnboundReadVariableProcedure extends UnboundProcedure {
    override def name: String = "read_v"
    override def description: String = "reads the variable v"
    override def bind(inputType: StructType): BoundProcedure = ReadVariableProcedure
  }

  object ReadVariableProcedure extends BoundProcedure {
    // The value that the last call read, as the result of a CALL in a script is not returned.
    val lastRead = new java.util.concurrent.atomic.AtomicReference[String]()
    override def name: String = "read_v"
    override def description: String = "reads the variable v"
    override def isDeterministic: Boolean = false
    override def parameters: Array[ProcedureParameter] = Array.empty
    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val v = org.apache.spark.sql.SparkSession.active.sql("SELECT v").head().getString(0)
      lastRead.set(v)
      val result = Result(
        new StructType().add("v", DataTypes.StringType),
        Array(InternalRow(UTF8String.fromString(v))))
      Collections.singleton[Scan](result).iterator()
    }
  }

  object UnboundCountingProcedure extends UnboundProcedure {
    override def name: String = "counter"
    override def description: String = "counts invocations"
    override def bind(inputType: StructType): BoundProcedure = CountingProcedure
  }

  object UnboundParameterizedCountingProcedure extends UnboundProcedure {
    override def name: String = "counter_arg"
    override def description: String = "counts invocations with an argument"
    override def bind(inputType: StructType): BoundProcedure = ParameterizedCountingProcedure
  }

  object ParameterizedCountingProcedure extends BoundProcedure {
    override def name: String = "counter_arg"
    override def description: String = "counts invocations with an argument"
    override def isDeterministic: Boolean = false
    override def parameters: Array[ProcedureParameter] =
      Array(ProcedureParameter.in("x", DataTypes.IntegerType).build())
    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      require(input.getInt(0) == 7)
      CountingProcedure.call(input)
    }
  }

  object CountingProcedure extends BoundProcedure {
    override def name: String = "counter"

    override def description: String = "counts invocations"

    override def isDeterministic: Boolean = false

    override def parameters: Array[ProcedureParameter] = Array.empty

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val invocations = InvocationCounter.increment()
      val result = Result(
        new StructType().add("count", DataTypes.IntegerType),
        Array(InternalRow(invocations)))
      Collections.singleton[Scan](result).iterator()
    }
  }

  object UnboundSum extends UnboundProcedure {
    override def name: String = "sum"
    override def description: String = "sum integers"
    override def bind(inputType: StructType): BoundProcedure = new Sum
  }

  class Sum extends BoundProcedure {
    override def name: String = "sum"

    override def description: String = "sum integers"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.IntegerType).build(),
      ProcedureParameter.in("in2", DataTypes.IntegerType).build()
    )

    def outputType: StructType = new StructType().add("out", DataTypes.IntegerType)

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val in1 = input.getInt(0)
      val in2 = input.getInt(1)
      val result = Result(outputType, Array(InternalRow(in1 + in2)))
      Collections.singleton[Scan](result).iterator()
    }
  }

  object UnboundLongSum extends UnboundProcedure {
    override def name: String = "long_sum"
    override def description: String = "sum longs"
    override def bind(inputType: StructType): BoundProcedure = LongSum
  }

  object LongSum extends BoundProcedure {
    override def name: String = "long_sum"

    override def description: String = "sum longs"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.LongType).build(),
      ProcedureParameter.in("in2", DataTypes.LongType).build()
    )

    def outputType: StructType = new StructType().add("out", DataTypes.LongType)

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val in1 = input.getLong(0)
      val in2 = input.getLong(1)
      val result = Result(outputType, Array(InternalRow(in1 + in2)))
      Collections.singleton[Scan](result).iterator()
    }
  }

  object UnboundInvalidSum extends UnboundProcedure {
    override def name: String = "invalid"
    override def description: String = "sum integers"
    override def bind(inputType: StructType): BoundProcedure = InvalidSum
  }

  object InvalidSum extends BoundProcedure {
    override def name: String = "invalid"

    override def description: String = "sum integers"

    override def isDeterministic: Boolean = false

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.IntegerType).defaultValue("1").build(),
      ProcedureParameter.in("in2", DataTypes.IntegerType).build()
    )

    def outputType: StructType = new StructType().add("out", DataTypes.IntegerType)

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      throw new UnsupportedOperationException()
    }
  }

  object UnboundInvalidDefaultProcedure extends UnboundProcedure {
    override def name: String = "sum"
    override def description: String = "invalid default value procedure"
    override def bind(inputType: StructType): BoundProcedure = InvalidDefaultProcedure
  }

  object InvalidDefaultProcedure extends BoundProcedure {
    override def name: String = "sum"

    override def description: String = "invalid default value procedure"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.IntegerType).defaultValue("10").build(),
      ProcedureParameter.in("in2", DataTypes.IntegerType).defaultValue("'B'").build()
    )

    def outputType: StructType = new StructType().add("out", DataTypes.IntegerType)

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      throw new UnsupportedOperationException()
    }
  }

  object UnboundComplexProcedure extends UnboundProcedure {
    override def name: String = "complex"
    override def description: String = "complex procedure"
    override def bind(inputType: StructType): BoundProcedure = ComplexProcedure
  }

  object ComplexProcedure extends BoundProcedure {
    override def name: String = "complex"

    override def description: String = "complex procedure"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.StringType).defaultValue("'A'").build(),
      ProcedureParameter.in("in2", DataTypes.StringType).defaultValue("'B'").build(),
      ProcedureParameter.in("in3", DataTypes.IntegerType).defaultValue("1 + 1 - 1").build()
    )

    def outputType: StructType = new StructType()
      .add("out1", DataTypes.IntegerType)
      .add("out2", DataTypes.StringType)
      .add("out3", DataTypes.StringType)


    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val in1 = input.getString(0)
      val in2 = input.getString(1)
      val in3 = input.getInt(2)

      val rows = (1 to in3).map { index =>
        val v1 = UTF8String.fromString(s"$in1$index")
        val v2 = UTF8String.fromString(s"$in2$index")
        InternalRow(index, v1, v2)
      }.toArray

      val result = Result(outputType, rows)
      Collections.singleton[Scan](result).iterator()
    }
  }

  object UnboundStructProcedure extends UnboundProcedure {
    override def name: String = "struct_input"
    override def description: String = "struct procedure"
    override def bind(inputType: StructType): BoundProcedure = StructProcedure
  }

  object StructProcedure extends BoundProcedure {
    override def name: String = "struct_input"

    override def description: String = "struct procedure"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter
        .in(
          "in1",
          StructType(Seq(
            StructField("nested1", DataTypes.IntegerType),
            StructField("nested2", DataTypes.StringType))))
        .build(),
      ProcedureParameter.in("in2", DataTypes.StringType).build()
    )

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      Collections.emptyIterator
    }
  }

  object UnboundInoutProcedure extends UnboundProcedure {
    override def name: String = "procedure"
    override def description: String = "inout procedure"
    override def bind(inputType: StructType): BoundProcedure = InoutProcedure
  }

  object InoutProcedure extends BoundProcedure {
    override def name: String = "procedure"

    override def description: String = "inout procedure"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      CustomParameterImpl(INOUT, "in1", DataTypes.IntegerType)
    )

    def outputType: StructType = new StructType().add("out", DataTypes.IntegerType)

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      throw new UnsupportedOperationException()
    }
  }

  object UnboundOutProcedure extends UnboundProcedure {
    override def name: String = "procedure"
    override def description: String = "out procedure"
    override def bind(inputType: StructType): BoundProcedure = OutProcedure
  }

  object OutProcedure extends BoundProcedure {
    override def name: String = "procedure"

    override def description: String = "out procedure"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      CustomParameterImpl(IN, "in1", DataTypes.IntegerType),
      CustomParameterImpl(OUT, "out1", DataTypes.IntegerType)
    )

    def outputType: StructType = new StructType().add("out", DataTypes.IntegerType)

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      throw new UnsupportedOperationException()
    }
  }

  object UnboundSumWithDefaultExpr extends UnboundProcedure {
    override def name: String = "sum"
    override def description: String = "sum longs"
    override def bind(inputType: StructType): BoundProcedure = SumWithDefaultExpr
  }

  object SumWithDefaultExpr extends BoundProcedure {
    override def name: String = "sum"

    override def description: String = "sum longs"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("in1", DataTypes.LongType).build(),
      ProcedureParameter.in("in2", DataTypes.LongType)
        .defaultValue(
          new GeneralScalarExpression(
            "+",
            Array[Expression](LiteralValue(1, IntegerType), LiteralValue(3, IntegerType))))
        .build()
    )

    def outputType: StructType = new StructType().add("out", DataTypes.LongType)

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val in1 = input.getLong(0)
      val in2 = input.getLong(1)
      val result = Result(outputType, Array(InternalRow(in1 + in2)))
      Collections.singleton[Scan](result).iterator()
    }
  }

  case class Result(readSchema: StructType, rows: Array[InternalRow]) extends LocalScan

  case class CustomParameterImpl(
      mode: Mode,
      name: String,
      dataType: DataType) extends ProcedureParameter {
    override def defaultValue: DefaultValue = null
    override def comment: String = null
  }

  object SimpleSum extends Sum with SimpleProcedure {
    override def name: String = "simple_sum"

    override def description: String = "simple sum integers"
  }

  abstract class TimestampProcedure extends BoundProcedure {
    override def description: String = "returns a timestamp and an optional label"

    override def isDeterministic: Boolean = true

    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("ts", DataTypes.TimestampType).build(),
      ProcedureParameter.in("label", DataTypes.StringType).defaultValue("'none'").build())

    def outputType: StructType = new StructType()
      .add("ts", DataTypes.TimestampType)
      .add("label", DataTypes.StringType)

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val result = Result(outputType, Array(InternalRow(input.getLong(0), input.getUTF8String(1))))
      Collections.singleton[Scan](result).iterator()
    }
  }

  object SimpleTimestampProcedure extends TimestampProcedure with SimpleProcedure {
    override def name: String = "simple_ts"
  }

  class RebindingTimestampProcedure(binds: AtomicInteger, isBound: Boolean)
    extends TimestampProcedure with UnboundProcedure {

    override def name: String = "rebinding_ts"

    override def bind(inputType: StructType): BoundProcedure = {
      binds.incrementAndGet()
      new RebindingTimestampProcedure(binds, isBound = true)
    }

    override def parameters: Array[ProcedureParameter] = {
      assert(isBound, "only the procedure returned by bind can be used")
      super.parameters
    }

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      assert(isBound, "only the procedure returned by bind can be used")
      super.call(input)
    }
  }

  object SimpleDateProcedure extends SimpleProcedure {
    override def name: String = "simple_date"
    override def description: String = "date procedure"
    override def isDeterministic: Boolean = true
    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter.in("d", DataTypes.DateType).build())
    override def call(input: InternalRow): java.util.Iterator[Scan] = Collections.emptyIterator
  }

  object SimpleObjectProcedure extends SimpleProcedure {
    override def name: String = "object_input"
    override def description: String = "returns the attribute of an OBJECT"
    override def isDeterministic: Boolean = true
    override def parameters: Array[ProcedureParameter] = Array(
      ProcedureParameter
        .in("in", SqlObjectType(Array(StructField("a", DataTypes.IntegerType))))
        .build())

    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val result = Result(
        new StructType().add("out", DataTypes.IntegerType),
        Array(InternalRow(input.getStruct(0, 1).getInt(0))))
      Collections.singleton[Scan](result).iterator()
    }
  }

  object SimpleZeroParameterProcedure extends SimpleProcedure {
    override def name: String = "zero_params"
    override def description: String = "zero parameter procedure"
    override def isDeterministic: Boolean = true
    override def parameters: Array[ProcedureParameter] = Array.empty
    override def call(input: InternalRow): java.util.Iterator[Scan] = Collections.emptyIterator
  }
}

/** A session extension with connector procedures for namespace and fallback tests. */
class ProcedureSessionCatalog extends DelegatingCatalogExtension with ProcedureCatalog {
  private val connectorProcedure = new SimpleProcedure {
    override def name: String = "connector_proc"
    override def description: String = "session connector"
    override def isDeterministic: Boolean = true
    override def parameters: Array[ProcedureParameter] = Array.empty
    override def call(input: InternalRow): java.util.Iterator[Scan] = {
      val scan = new LocalScan {
        override def readSchema: StructType = new StructType().add("result", IntegerType)
        override def rows: Array[InternalRow] = Array(InternalRow(100))
      }
      Collections.singleton[Scan](scan).iterator()
    }
  }

  override def listProcedures(namespace: Array[String]): Array[Identifier] = {
    if (namespace.sameElements(Array("default")) ||
        namespace.sameElements(Array("connector_ns", "child"))) {
      Array(Identifier.of(namespace, "connector_proc"))
    } else {
      throw new NoSuchNamespaceException(namespace)
    }
  }

  override def loadProcedure(ident: Identifier): UnboundProcedure = {
    if (ident.name() == "connector_proc" && listProcedures(ident.namespace()).nonEmpty) {
      connectorProcedure
    } else {
      null
    }
  }
}

/** A session extension whose connector throws a generic error for an unknown procedure. */
class ThrowingProcedureSessionCatalog extends ProcedureSessionCatalog {
  override def loadProcedure(ident: Identifier): UnboundProcedure = {
    val procedure = super.loadProcedure(ident)
    if (procedure == null) throw new RuntimeException("Procedure not found: " + ident)
    procedure
  }
}

/**
 * A session extension whose connector throws an analysis error for an unknown procedure of the
 * schema `default`, and returns null, a miss, for the other schemas.
 */
class AnalysisErrorProcedureSessionCatalog extends ProcedureSessionCatalog {
  override def loadProcedure(ident: Identifier): UnboundProcedure = {
    val procedure = super.loadProcedure(ident)
    if (procedure == null && ident.namespace().sameElements(Array("default"))) {
      throw new AnalysisException(
        errorClass = "INTERNAL_ERROR",
        messageParameters = Map("message" -> ("connector failure for " + ident)))
    }
    procedure
  }
}

/** A session extension whose connector throws a not found error for an unknown procedure. */
class NotFoundProcedureSessionCatalog extends ProcedureSessionCatalog {
  override def loadProcedure(ident: Identifier): UnboundProcedure = {
    val procedure = super.loadProcedure(ident)
    if (procedure == null) throw new NoSuchFunctionException(ident)
    procedure
  }
}

/** A procedure catalog that returns null for an unknown procedure instead of throwing. */
class NullReturningProcedureCatalog extends InMemoryCatalog {
  override def loadProcedure(ident: Identifier): UnboundProcedure = procedures.get(ident)
}
