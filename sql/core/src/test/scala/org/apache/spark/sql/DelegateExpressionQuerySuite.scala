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

import org.apache.spark.sql.catalyst.expressions.{Add, Attribute, Expression, IsNotNull, TestUpper}
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan}
import org.apache.spark.sql.execution.{SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.functions.{call_function, col, format_string, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * End-to-end tests of [[org.apache.spark.sql.catalyst.expressions.DelegateExpression]] through
 * `test_upper`, a test-only delegate whose `Invoke` implementation stays hidden in every plan.
 */
class DelegateExpressionQuerySuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sessionState.functionRegistry.createOrReplaceTempFunction(
      "test_upper", children => TestUpper(children.head), "scala_udf")
  }

  override def afterAll(): Unit = {
    try {
      spark.sql("DROP TEMPORARY FUNCTION IF EXISTS test_upper")
    } finally {
      super.afterAll()
    }
  }

  private def expressionsIn(plan: LogicalPlan): Seq[Expression] = plan.flatMap(_.expressions)
  private def expressionsIn(plan: SparkPlan): Seq[Expression] = plan.flatMap(_.expressions)

  test("test_upper stays in the optimized and physical plans, and its input is optimized") {
    Seq(true, false).foreach { wholeStage =>
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage.toString) {
        val df = spark.range(3).selectExpr(
          "test_upper(concat('a', cast(id + 1 AS STRING), cast(1 + 2 AS STRING))) AS s")
        checkAnswer(df, Seq(Row("A13"), Row("A23"), Row("A33")))

        val optimized = expressionsIn(df.queryExecution.optimizedPlan).flatMap(_.collect {
          case u: TestUpper => u
        })
        assert(optimized.size == 1, df.queryExecution.optimizedPlan)
        // The optimizer folded `1 + 2` inside the input.
        assert(!optimized.head.input.exists(e => e.isInstanceOf[Add] && e.foldable), optimized)

        val executed = df.queryExecution.executedPlan
        assert(expressionsIn(executed).exists(_.exists(_.isInstanceOf[TestUpper])), executed)
        assert(!expressionsIn(executed).exists(_.exists(_.isInstanceOf[Invoke])), executed)
        assert(executed.toString.contains("test_upper("), executed)
        assert(!executed.toString.toLowerCase(Locale.ROOT).contains("invoke("), executed)
      }
    }
  }

  test("test_upper compiles where whole-stage codegen defers the read of its input column") {
    // `ProjectExec` reads a column that its expressions use once inside the code of the
    // expression that uses it, so a replacement that read its input twice would generate the
    // read twice. `FilterExec` reads the column before the predicate, so the `where` query checks
    // the answer under `FilterExec` in whole-stage generated code.
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      val df = Seq("abc", "xyz", null).toDF("s")
      Seq(
        df.selectExpr("test_upper(s)") -> Seq(Row("ABC"), Row("XYZ"), Row(null)),
        df.where("test_upper(s) = 'ABC'") -> Seq(Row("abc"))
      ).foreach { case (query, expected) =>
        checkAnswer(query, expected)
        val executed = query.queryExecution.executedPlan
        assert(executed.exists(_.isInstanceOf[WholeStageCodegenExec]), executed)
      }
    }
  }

  test("test_upper of a constant folds into a literal") {
    val df = spark.range(1).selectExpr("test_upper('abc') AS s")
    checkAnswer(df, Row("ABC"))
    val plan = df.queryExecution.optimizedPlan
    assert(!expressionsIn(plan).exists(_.exists(_.isInstanceOf[TestUpper])), plan)
  }

  test("a filter on test_upper infers IsNotNull for its input") {
    withSQLConf(SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true") {
      withTable("t") {
        Seq("abc", "xyz", null).toDF("s").write.saveAsTable("t")
        val df = spark.table("t").where("test_upper(s) = 'ABC'")
        checkAnswer(df, Row("abc"))
        val conditions = df.queryExecution.optimizedPlan.collect { case f: Filter => f.condition }
        assert(conditions.exists(_.exists {
          case IsNotNull(a: Attribute) => a.name == "s"
          case _ => false
        }), conditions)
      }
    }
  }

  test("an input shared with another column is evaluated once per row") {
    Seq(true, false).foreach { wholeStage =>
      withSQLConf(
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage.toString,
          SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
        val calls = spark.sparkContext.longAccumulator
        // A deterministic UDF that counts its calls, so that subexpression elimination can share
        // it between `n` and the input of `test_upper`.
        val normalize = udf { (s: String) => calls.add(1); s.trim }
        val input = normalize(format_string("x%d ", col("id") + 1))
        val df = spark.range(3).select(input.as("n"), call_function("test_upper", input).as("u"))
        assert(df.collect().toSeq == Seq(Row("x1", "X1"), Row("x2", "X2"), Row("x3", "X3")))
        assert(calls.value == 3, s"wholeStage=$wholeStage")
      }
    }
  }
}
