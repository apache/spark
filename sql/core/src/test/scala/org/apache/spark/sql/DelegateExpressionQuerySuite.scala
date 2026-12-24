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

import org.apache.spark.sql.catalyst.expressions.{Add, Attribute, Expression, IsNotNull, Luhncheck}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan}
import org.apache.spark.sql.execution.{SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.functions.{call_function, col, format_string, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * End-to-end tests of [[org.apache.spark.sql.catalyst.expressions.DelegateExpression]] through
 * `luhn_check`, whose `StaticInvoke` implementation stays hidden in every plan.
 */
class DelegateExpressionQuerySuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  private def expressionsIn(plan: LogicalPlan): Seq[Expression] = plan.flatMap(_.expressions)
  private def expressionsIn(plan: SparkPlan): Seq[Expression] = plan.flatMap(_.expressions)

  test("luhn_check stays in the optimized and physical plans, and its input is optimized") {
    Seq(true, false).foreach { wholeStage =>
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage.toString) {
        val df = spark.range(3).selectExpr(
          "luhn_check(concat('799273987', cast(id + 1 AS STRING), cast(1 + 2 AS STRING))) AS ok")
        checkAnswer(df, Seq(Row(true), Row(false), Row(false)))

        val optimized = expressionsIn(df.queryExecution.optimizedPlan).flatMap(_.collect {
          case l: Luhncheck => l
        })
        assert(optimized.size == 1, df.queryExecution.optimizedPlan)
        // The optimizer folded `1 + 2` inside the input.
        assert(!optimized.head.input.exists(e => e.isInstanceOf[Add] && e.foldable), optimized)

        val executed = df.queryExecution.executedPlan
        assert(expressionsIn(executed).exists(_.exists(_.isInstanceOf[Luhncheck])), executed)
        assert(!expressionsIn(executed).exists(_.exists(_.isInstanceOf[StaticInvoke])), executed)
        assert(executed.toString.contains("luhn_check("), executed)
        assert(!executed.toString.toLowerCase(Locale.ROOT).contains("staticinvoke"), executed)
      }
    }
  }

  test("luhn_check compiles where whole-stage codegen defers the read of its input column") {
    // `ProjectExec` and `FilterExec` read a column that their expressions use once where it is
    // used, so a replacement that read its input twice would generate the read twice.
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      val df = Seq("79927398713", "79927398714", null).toDF("s")
      Seq(
        df.selectExpr("luhn_check(s)") -> Seq(Row(true), Row(false), Row(null)),
        df.where("luhn_check(s)") -> Seq(Row("79927398713"))
      ).foreach { case (query, expected) =>
        checkAnswer(query, expected)
        val executed = query.queryExecution.executedPlan
        assert(executed.exists(_.isInstanceOf[WholeStageCodegenExec]), executed)
      }
    }
  }

  test("luhn_check of a constant folds into a literal") {
    val df = spark.range(1).selectExpr("luhn_check('79927398713') AS ok")
    checkAnswer(df, Row(true))
    val plan = df.queryExecution.optimizedPlan
    assert(!expressionsIn(plan).exists(_.exists(_.isInstanceOf[Luhncheck])), plan)
  }

  test("a filter on luhn_check infers IsNotNull for its input") {
    withTable("t") {
      Seq("79927398713", "79927398714", null).toDF("s").write.saveAsTable("t")
      val df = spark.table("t").where("luhn_check(s)")
      checkAnswer(df, Row("79927398713"))
      val conditions = df.queryExecution.optimizedPlan.collect { case f: Filter => f.condition }
      assert(conditions.exists(_.exists {
        case IsNotNull(a: Attribute) => a.name == "s"
        case _ => false
      }), conditions)
    }
  }

  test("an input shared with another column is evaluated once per row") {
    Seq(true, false).foreach { wholeStage =>
      withSQLConf(
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage.toString,
          SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
        val calls = spark.sparkContext.longAccumulator
        // A deterministic UDF that counts its calls, so that subexpression elimination can share
        // it between `n` and the input of `luhn_check`.
        val normalize = udf { (s: String) => calls.add(1); s.trim }
        val input = normalize(format_string("799273987%d3 ", col("id") + 1))
        val df = spark.range(3).select(input.as("n"), call_function("luhn_check", input).as("ok"))
        val rows = df.collect().toSeq
        assert(rows == Seq(
          Row("79927398713", true), Row("79927398723", false), Row("79927398733", false)))
        assert(calls.value == 3, s"wholeStage=$wholeStage")
      }
    }
  }
}
