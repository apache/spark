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
package org.apache.spark.sql.errors

import org.apache.spark._
import org.apache.spark.SparkBuildInfo
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskStart}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.{CaseWhen, Cast, CheckOverflowInTableInsert, ExpressionProxy, Literal, SubExprEvaluationRuntime}
import org.apache.spark.sql.catalyst.plans.logical.OneRowRelation
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.{SharedSparkSession, TestSparkSession}
import org.apache.spark.sql.types.ByteType

// Test suite for all the execution errors that requires enable ANSI SQL mode.
class QueryExecutionAnsiErrorsSuite extends SharedSparkSession
  with IntervalErrorContextTestUtils {
  import testImplicits._

  override def sparkConf: SparkConf = super.sparkConf.set(SQLConf.ANSI_ENABLED.key, "true")

  override def createSparkSession: TestSparkSession = {
    SparkSession.cleanupAnyExistingSession()
    new TestSparkSession(sparkConf, maxLocalTaskFailures = 2)
  }

  private val ansiConf = "\"" + SQLConf.ANSI_ENABLED.key + "\""

  test("CAST_OVERFLOW: from timestamp to int") {
    checkError(
      exception = intercept[SparkArithmeticException] {
        sql("select CAST(TIMESTAMP '9999-12-31T12:13:14.56789Z' AS INT)").collect()
      },
      condition = "CAST_OVERFLOW",
      parameters = Map("value" -> "TIMESTAMP '9999-12-31 04:13:14.56789'",
        "sourceType" -> "\"TIMESTAMP\"",
        "targetType" -> "\"INT\"",
        "ansiConfig" -> ansiConf),
      sqlState = "22003")
  }

  test("DIVIDE_BY_ZERO: can't divide an integer by zero") {
    checkError(
      exception = intercept[SparkArithmeticException] {
        sql("select 6/0").collect()
      },
      condition = "DIVIDE_BY_ZERO",
      sqlState = "22012",
      parameters = Map("config" -> ansiConf),
      context = ExpectedContext(fragment = "6/0", start = 7, stop = 9))

    checkError(
      exception = intercept[SparkArithmeticException] {
        OneRowRelation().select(lit(5) / lit(0)).collect()
      },
      condition = "DIVIDE_BY_ZERO",
      sqlState = "22012",
      parameters = Map("config" -> ansiConf),
      context = ExpectedContext(fragment = "div", callSitePattern = getCurrentClassCallSitePattern))

    checkError(
      exception = intercept[SparkArithmeticException] {
        OneRowRelation().select(lit(5).divide(lit(0))).collect()
      },
      condition = "DIVIDE_BY_ZERO",
      sqlState = "22012",
      parameters = Map("config" -> ansiConf),
      context = ExpectedContext(
        fragment = "divide",
        callSitePattern = getCurrentClassCallSitePattern))
  }

  test("REMAINDER_BY_ZERO: can't take modulo of an integer by zero") {
    checkError(
      exception = intercept[SparkArithmeticException] {
        sql("select 6 % 0").collect()
      },
      condition = "REMAINDER_BY_ZERO",
      sqlState = "22012",
      parameters = Map("config" -> ansiConf),
      context = ExpectedContext(fragment = "6 % 0", start = 7, stop = 11))

    checkError(
      exception = intercept[SparkArithmeticException] {
        sql("select pmod(6, 0)").collect()
      },
      condition = "REMAINDER_BY_ZERO",
      sqlState = "22012",
      parameters = Map("config" -> ansiConf),
      context = ExpectedContext(fragment = "pmod(6, 0)", start = 7, stop = 16))
  }

  test("SPARK-59639: a division by zero is not evaluated when only its nullness is needed") {
    withTempView("t") {
      Seq((1, 0)).toDF("a", "b").createOrReplaceTempView("t")
      // `/`, `%`, `div` and `pmod` are not nullable over non-nullable inputs, so the optimizer
      // answers these queries without evaluating them, as for any other non-nullable expression.
      checkAnswer(
        sql("SELECT count(a / b), count(a % b), count(a div b), count(pmod(a, b)) FROM t"),
        Row(1, 1, 1, 1))
      checkAnswer(sql("SELECT * FROM t WHERE (a / b) IS NULL OR (a % b) IS NULL"), Nil)
      checkAnswer(sql("SELECT * FROM t WHERE (a div b) IS NOT NULL AND pmod(a, b) IS NOT NULL"),
        Row(1, 0))

      // The values themselves still fail.
      Seq("a / b" -> "DIVIDE_BY_ZERO", "a % b" -> "REMAINDER_BY_ZERO",
          "a div b" -> "DIVIDE_BY_ZERO", "pmod(a, b)" -> "REMAINDER_BY_ZERO").foreach {
        case (expr, condition) =>
          val e = intercept[SparkArithmeticException] {
            sql(s"SELECT $expr FROM t").collect()
          }
          assert(e.getCondition === condition, expr)
      }
    }
  }

  test("INTERVAL_DIVIDED_BY_ZERO: interval divided by zero") {
    checkError(
      exception = intercept[SparkArithmeticException] {
        sql("select interval 1 day / 0").collect()
      },
      condition = "INTERVAL_DIVIDED_BY_ZERO",
      sqlState = "22012",
      parameters = Map.empty[String, String],
      context = ExpectedContext(fragment = "interval 1 day / 0", start = 7, stop = 24))
  }

  test("SPARK-61352: an interval division error keeps its query context") {
    // Without whole-stage codegen the projection is built on the executor from a deserialized
    // copy of the expression. `SimplifyCasts` replaces a cast or a `try_cast` to the type of the
    // division with the division, which takes the context of the cast, as the other ANSI
    // expressions do.
    def withSameTypeCasts(expr: String, dataType: String): Seq[String] =
      Seq(expr, s"CAST($expr AS $dataType)", s"try_cast($expr AS $dataType)")
    Seq("true", "false").foreach { wholeStage =>
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
        Seq(
          (withSameTypeCasts(ymDivide, "INTERVAL YEAR TO MONTH"),
            "INTERVAL_ARITHMETIC_OVERFLOW.WITH_SUGGESTION", "22015",
            Map("functionName" -> "`try_divide`")),
          (withSameTypeCasts(dtDivide, "INTERVAL DAY TO SECOND"),
            "INTERVAL_DIVIDED_BY_ZERO", "22012", Map.empty[String, String])
        ).foreach { case (queries, condition, sqlState, parameters) =>
          queries.foreach { query =>
            checkError(
              exception = intercept[SparkArithmeticException] {
                sql(s"SELECT $query FROM range(1)").collect()
              },
              condition = condition,
              sqlState = sqlState,
              parameters = parameters,
              context = expectedContext(query, query))
          }
        }
        // The Column API gives the division a `DataFrameQueryContext`.
        checkError(
          exception = intercept[SparkArithmeticException] {
            spark.range(1).select(expr("CAST(id + 1 AS INTERVAL DAY)") / $"id".cast("int"))
              .collect()
          },
          condition = "INTERVAL_DIVIDED_BY_ZERO",
          sqlState = "22012",
          parameters = Map.empty[String, String],
          context = ExpectedContext(
            fragment = "div", callSitePattern = getCurrentClassCallSitePattern))
      }
    }
  }

  test("INVALID_FRACTION_OF_SECOND: in the function make_timestamp") {
    checkError(
      exception = intercept[SparkDateTimeException] {
        sql("select make_timestamp(2012, 11, 30, 9, 19, 60.1)").collect()
      },
      condition = "INVALID_FRACTION_OF_SECOND",
      sqlState = "22023",
      parameters = Map(
        "secAndMicros" -> "60.1"
      ))
  }

  test("SPARK-49642: DATETIME_FIELD_OUT_OF_BOUNDS does not suggest ANSI config") {
    checkError(
      exception = intercept[SparkDateTimeException] {
        sql("select make_date(2000, 13, 1)").collect()
      },
      condition = "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION",
      sqlState = "22023",
      parameters = Map("rangeMessage" -> "Invalid value for MonthOfYear (valid values 1 - 12): 13"))
    // Ensure message does not contain the removed ANSI bypass suggestion
    val e = intercept[SparkDateTimeException] {
      sql("select make_date(2000, 1, 33)").collect()
    }
    assert(e.getCondition === "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION")
    assert(!e.getMessage.contains("spark.sql.ansi.enabled"))
    assert(!e.getMessage.contains("to \"false\" to bypass"))
  }

  test("NUMERIC_VALUE_OUT_OF_RANGE: cast string to decimal") {
    checkError(
      exception = intercept[SparkArithmeticException] {
        sql("select CAST('66666666666666.666' AS DECIMAL(8, 1))").collect()
      },
      condition = "NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT",
      sqlState = "22003",
      parameters = Map(
        "value" -> "66666666666666.666",
        "precision" -> "8",
        "scale" -> "1"),
      context = ExpectedContext(
        fragment = "CAST('66666666666666.666' AS DECIMAL(8, 1))",
        start = 7,
        stop = 49))

    checkError(
      exception = intercept[SparkArithmeticException] {
        OneRowRelation().select(lit("66666666666666.666").cast("DECIMAL(8, 1)")).collect()
      },
      condition = "NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT",
      sqlState = "22003",
      parameters = Map(
        "value" -> "66666666666666.666",
        "precision" -> "8",
        "scale" -> "1"),
      context = ExpectedContext(
        fragment = "cast",
        callSitePattern = getCurrentClassCallSitePattern))

    // Ensure the message does not contain the removed ANSI bypass suggestion
    val e = intercept[SparkArithmeticException] {
      sql("select CAST('66666666666666.666' AS DECIMAL(8, 1))").collect()
    }
    assert(e.getCondition === "NUMERIC_VALUE_OUT_OF_RANGE.DEFAULT")
    assert(!e.getMessage.contains("spark.sql.ansi.enabled"))
    assert(!e.getMessage.contains("to \"false\" to bypass"))
  }

  test("INVALID_ARRAY_INDEX: get element from array") {
    checkError(
      exception = intercept[SparkArrayIndexOutOfBoundsException] {
        sql("select array(1, 2, 3, 4, 5)[8]").collect()
      },
      condition = "INVALID_ARRAY_INDEX",
      parameters = Map("indexValue" -> "8", "arraySize" -> "5"),
      context = ExpectedContext(fragment = "array(1, 2, 3, 4, 5)[8]", start = 7, stop = 29))

    checkError(
      exception = intercept[SparkArrayIndexOutOfBoundsException] {
        OneRowRelation().select(lit(Array(1, 2, 3, 4, 5))(8)).collect()
      },
      condition = "INVALID_ARRAY_INDEX",
      parameters = Map("indexValue" -> "8", "arraySize" -> "5"),
      context = ExpectedContext(
        fragment = "apply",
        callSitePattern = getCurrentClassCallSitePattern))

    checkError(
      exception = intercept[SparkArrayIndexOutOfBoundsException] {
        sql("select array(id, 2, 3)[5] from range(1)").collect()
      },
      condition = "INVALID_ARRAY_INDEX",
      parameters = Map("indexValue" -> "5", "arraySize" -> "3"),
      context = ExpectedContext(fragment = "array(id, 2, 3)[5]", start = 7, stop = 24))
  }

  test("INVALID_ARRAY_INDEX_IN_ELEMENT_AT: element_at from array") {
    checkError(
      exception = intercept[SparkArrayIndexOutOfBoundsException] {
        sql("select element_at(array(1, 2, 3, 4, 5), 8)").collect()
      },
      condition = "INVALID_ARRAY_INDEX_IN_ELEMENT_AT",
      parameters = Map("indexValue" -> "8", "arraySize" -> "5"),
      context = ExpectedContext(
        fragment = "element_at(array(1, 2, 3, 4, 5), 8)",
        start = 7,
        stop = 41))

    checkError(
      exception = intercept[SparkArrayIndexOutOfBoundsException] {
        OneRowRelation().select(element_at(lit(Array(1, 2, 3, 4, 5)), 8)).collect()
      },
      condition = "INVALID_ARRAY_INDEX_IN_ELEMENT_AT",
      parameters = Map("indexValue" -> "8", "arraySize" -> "5"),
      context =
        ExpectedContext(fragment = "element_at", callSitePattern = getCurrentClassCallSitePattern))
  }

  test("INVALID_INDEX_OF_ZERO: element_at from array by index zero") {
    checkError(
      exception = intercept[SparkRuntimeException](
        sql("select element_at(array(1, 2, 3, 4, 5), 0)").collect()
      ),
      condition = "INVALID_INDEX_OF_ZERO",
      parameters = Map.empty,
      context = ExpectedContext(
        fragment = "element_at(array(1, 2, 3, 4, 5), 0)",
        start = 7,
        stop = 41)
    )

    checkError(
      exception = intercept[SparkRuntimeException](
        OneRowRelation().select(element_at(lit(Array(1, 2, 3, 4, 5)), 0)).collect()
      ),
      condition = "INVALID_INDEX_OF_ZERO",
      parameters = Map.empty,
      context =
        ExpectedContext(fragment = "element_at", callSitePattern = getCurrentClassCallSitePattern))
  }

  test("CAST_INVALID_INPUT: cast string to double") {
    checkError(
      exception = intercept[SparkNumberFormatException] {
        sql("select CAST('111111111111xe23' AS DOUBLE)").collect()
      },
      condition = "CAST_INVALID_INPUT",
      parameters = Map(
        "expression" -> "'111111111111xe23'",
        "sourceType" -> "\"STRING\"",
        "targetType" -> "\"DOUBLE\"",
        "ansiConfig" -> ansiConf),
      context = ExpectedContext(
        fragment = "CAST('111111111111xe23' AS DOUBLE)",
        start = 7,
        stop = 40))

    checkError(
      exception = intercept[SparkNumberFormatException] {
        OneRowRelation().select(lit("111111111111xe23").cast("DOUBLE")).collect()
      },
      condition = "CAST_INVALID_INPUT",
      parameters = Map(
        "expression" -> "'111111111111xe23'",
        "sourceType" -> "\"STRING\"",
        "targetType" -> "\"DOUBLE\"",
        "ansiConfig" -> ansiConf),
      context = ExpectedContext(
        fragment = "cast",
        callSitePattern = getCurrentClassCallSitePattern))
  }

  test("CANNOT_PARSE_TIMESTAMP: parse string to timestamp") {
    checkError(
      exception = intercept[SparkDateTimeException] {
        sql("select to_timestamp('abc', 'yyyy-MM-dd HH:mm:ss')").collect()
      },
      condition = "CANNOT_PARSE_TIMESTAMP",
      parameters = Map(
        "func" -> "`try_to_timestamp`",
        "message" -> "Text 'abc' could not be parsed at index 0")
    )
  }

  test("INVALID_DATETIME_PATTERN with constant pattern (constant folding path)") {
    // Test that invalid pattern letters (like 'I') are properly wrapped with error code
    // when the pattern is a constant literal. This triggers the formatterOption lazy val
    // during constant folding optimization phase.
    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("select to_timestamp('20231225143045', 'yyyyMMddHHMIss')").collect()
      },
      condition = "INVALID_DATETIME_PATTERN.WITH_SUGGESTION",
      parameters = Map(
        "pattern" -> "'yyyyMMddHHMIss'",
        "docroot" -> SparkBuildInfo.spark_doc_root),
      sqlState = "22007"
    )
  }

  test("INVALID_DATETIME_PATTERN with non-constant pattern") {
    withTable("patterns") {
      sql("create table patterns(pattern string) using parquet")
      sql("insert into patterns values ('yyyyMMddHHMIss')")
      checkError(
        exception = intercept[SparkRuntimeException] {
          sql("select to_timestamp('20231225143045', pattern) from patterns").collect()
        },
        condition = "INVALID_DATETIME_PATTERN.WITH_SUGGESTION",
        parameters = Map(
          "pattern" -> "'yyyyMMddHHMIss'",
          "docroot" -> SparkBuildInfo.spark_doc_root),
        sqlState = "22007"
      )
    }
  }

  test("INVALID_DATETIME_PATTERN with various invalid pattern letters") {
    Seq("yyyyMMddHHMIss", "yyyyMMddHHPmss", "yyyyMMddRHmmss").foreach { pattern =>
      checkError(
        exception = intercept[SparkRuntimeException] {
          sql(s"select to_timestamp('20231225143045', '$pattern')").collect()
        },
        condition = "INVALID_DATETIME_PATTERN.WITH_SUGGESTION",
        parameters = Map(
          "pattern" -> s"'$pattern'",
          "docroot" -> SparkBuildInfo.spark_doc_root),
        sqlState = "22007"
      )
    }
  }

  test("CAST_OVERFLOW_IN_TABLE_INSERT: overflow during table insertion") {
    Seq("TINYINT", "SMALLINT", "INT", "BIGINT", "DECIMAL(7,2)").foreach { targetType =>
      val tableName = "overflowTable"
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName(i $targetType) USING parquet")
        checkError(
          exception = intercept[SparkArithmeticException] {
            sql(s"insert into $tableName values 12345678901234567890D")
          },
          condition = "CAST_OVERFLOW_IN_TABLE_INSERT",
          parameters = Map(
            "sourceType" -> "\"DOUBLE\"",
            "targetType" -> ("\"" + targetType + "\""),
            "columnName" -> "`i`")
        )
      }
    }
  }

  test("SPARK-42286: CheckOverflowInTableInsert with CaseWhen should throw an exception") {
    val caseWhen = CaseWhen(
      Seq((Literal(true), Cast(Literal.apply(12345678901234567890D), ByteType))), None)
    checkError(
      exception = intercept[SparkArithmeticException] {
        CheckOverflowInTableInsert(caseWhen, "col").eval(null)
      },
      condition = "CAST_OVERFLOW",
      parameters = Map("value" -> "1.2345678901234567E19D",
        "sourceType" -> "\"DOUBLE\"",
        "targetType" -> ("\"TINYINT\""),
        "ansiConfig" -> ansiConf)
    )
  }

  test("SPARK-42286: End-to-end query with Case When throwing CAST_OVERFLOW exception") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (x double) USING parquet")
      sql("insert into t1 values (1.2345678901234567E19D)")
      sql("CREATE TABLE t2 (x tinyint) USING parquet")
      val insertCmd = "insert into t2 select 0 - (case when x = 1.2345678901234567E19D " +
        "then 1.2345678901234567E19D else x end) from t1 where x = 1.2345678901234567E19D;"
      checkError(
        exception = intercept[SparkArithmeticException] {
          sql(insertCmd).collect()
        },
        condition = "CAST_OVERFLOW",
        parameters = Map("value" -> "-1.2345678901234567E19D",
          "sourceType" -> "\"DOUBLE\"",
          "targetType" -> "\"TINYINT\"",
          "ansiConfig" -> ansiConf),
        sqlState = "22003")
    }
  }

  test("SPARK-39981: interpreted CheckOverflowInTableInsert should throw an exception") {
    checkError(
      exception = intercept[SparkArithmeticException] {
        CheckOverflowInTableInsert(
          Cast(Literal.apply(12345678901234567890D), ByteType), "col").eval(null)
      }.asInstanceOf[SparkThrowable],
      condition = "CAST_OVERFLOW_IN_TABLE_INSERT",
      parameters = Map(
        "sourceType" -> "\"DOUBLE\"",
        "targetType" -> ("\"TINYINT\""),
        "columnName" -> "`col`")
    )
  }

  test("SPARK-41991: interpreted CheckOverflowInTableInsert with ExpressionProxy should " +
    "throw an exception") {
    val runtime = new SubExprEvaluationRuntime(1)
    val proxy = ExpressionProxy(Cast(Literal.apply(12345678901234567890D), ByteType), 0, runtime)
    checkError(
      exception = intercept[SparkArithmeticException] {
        CheckOverflowInTableInsert(proxy, "col").eval(null)
      }.asInstanceOf[SparkThrowable],
      condition = "CAST_OVERFLOW_IN_TABLE_INSERT",
      parameters = Map(
        "sourceType" -> "\"DOUBLE\"",
        "targetType" -> ("\"TINYINT\""),
        "columnName" -> "`col`")
    )
  }

  test("SPARK-46922: user-facing runtime errors") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      var numTaskStarted = 0
      val listener = new SparkListener {
        override def onTaskStart(taskStart: SparkListenerTaskStart): Unit = {
          numTaskStarted += 1
        }
      }
      sparkContext.addSparkListener(listener)
      try {
        val df1 = spark.range(0, 10, 1, 1).map { v =>
          if (v > 5) throw new RuntimeException("test error") else v
        }
        // If error is not user-facing, it will be wrapped by `SparkException` with "Job aborted".
        val e1 = intercept[SparkException](df1.collect())
        assert(e1.getMessage.contains("Job aborted"))
        sparkContext.listenerBus.waitUntilEmpty()
        // In this test suite, Spark re-tries the task 2 times.
        assert(numTaskStarted == 2)
        numTaskStarted = 0

        val df2 = spark.range(0, 10, 1, 2).map { v =>
          if (v > 5) throw new RuntimeException("test error") else v
        }
        val e2 = intercept[SparkException](df2.collect())
        assert(e2.getMessage.contains("Job aborted"))
        sparkContext.listenerBus.waitUntilEmpty()
        // In this test suite, Spark re-tries the task 2 times, the input data has 2 partitions, but
        // only the first task will fail (contains value 0), so in total 3 tasks started.
        assert(numTaskStarted == 3)
        numTaskStarted = 0

        val df3 = spark.range(0, 10, 1, 1).select(lit(1) / $"id")
        checkError(
          // If error is user-facing, it will be thrown directly.
          exception = intercept[SparkArithmeticException](df3.collect()),
          condition = "DIVIDE_BY_ZERO",
          parameters = Map("config" -> ansiConf),
          context = ExpectedContext(
            fragment = "div",
            callSitePattern = getCurrentClassCallSitePattern
          )
        )
        sparkContext.listenerBus.waitUntilEmpty()
        // TODO (SPARK-46951): Spark should not re-try tasks for this error.
        assert(numTaskStarted == 2)
        numTaskStarted = 0

        val df4 = spark.range(0, 10, 1, 2).select(lit(1) / $"id")
        checkError(
          exception = intercept[SparkArithmeticException](df4.collect()),
          condition = "DIVIDE_BY_ZERO",
          parameters = Map("config" -> ansiConf),
          context = ExpectedContext(
            fragment = "div",
            callSitePattern = getCurrentClassCallSitePattern
          )
        )
        sparkContext.listenerBus.waitUntilEmpty()
        // TODO (SPARK-46951): Spark should not re-try tasks for this error.
        assert(numTaskStarted == 3)
      } finally {
        sparkContext.removeSparkListener(listener)
      }
    }
  }

  test("SPARK-49773: INVALID_TIMEZONE for bad timezone") {
    checkError(
      exception = intercept[SparkDateTimeException] {
        sql("select make_timestamp(1, 2, 28, 23, 1, 1, -100)").collect()
      },
      condition = "INVALID_TIMEZONE",
      parameters = Map("timeZone" -> "-100")
    )
  }
}
