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

import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Literal}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.classic.{Dataset => ClassicDataset, ExpressionColumnNode}
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, lit, row_number, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, DataType, FloatType, IntegerType, MapType, StringType, StructType, VectorDataType}

/**
 * Tests for the VECTOR type gate. Most plans are built from a `LocalRelation`, so they get
 * a VECTOR column without the SQL parser, which the flag gates separately.
 */
class VectorDataTypeSuite extends QueryTest with SharedSparkSession with QueryErrorsBase {
  import testImplicits._

  private val vector = VectorDataType(FloatType, 3)

  private def dataFrameWith(dataType: DataType): Dataset[_] =
    ClassicDataset.ofRows(
      spark,
      LocalRelation(AttributeReference("id", IntegerType)(), AttributeReference("v", dataType)()))

  private def assertRejected(df: Dataset[_]): Unit = {
    checkError(
      exception = intercept[AnalysisException] {
        df.queryExecution.optimizedPlan
      },
      condition = "UNSUPPORTED_DATATYPE",
      sqlState = "0A000",
      parameters = Map("typeName" -> "\"VECTOR\""))
  }

  test("a plan with VECTOR passes while the VECTOR type is enabled") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      dataFrameWith(vector).queryExecution.optimizedPlan
    }
  }

  test("a plan without VECTOR passes while the VECTOR type is disabled") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkAnswer(dataFrameWith(ArrayType(FloatType)).toDF(), Nil)
    }
  }

  test("a window query without VECTOR passes while the VECTOR type is disabled") {
    // A window specification and its frame are resolved expressions whose dataType throws.
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkAnswer(
        spark.range(2).select(row_number().over(Window.orderBy("id"))),
        Seq(Row(1), Row(2)))
    }
  }

  test("a plan with VECTOR fails while the VECTOR type is disabled") {
    Seq(
      vector,
      ArrayType(vector),
      MapType(StringType, vector),
      new StructType().add("v", vector)).foreach { dataType =>
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
        assertRejected(dataFrameWith(dataType))
      }
    }
  }

  test("a plan that projects away the VECTOR column still fails while VECTOR is disabled") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      assertRejected(dataFrameWith(vector).select("id"))
    }
  }

  test("a plan analyzed while VECTOR is enabled fails once VECTOR is disabled") {
    val df = withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      dataFrameWith(vector)
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      assertRejected(df)
    }
  }

  test("a cached projection cannot hide a VECTOR column after the flag is disabled") {
    def ids: DataFrame = dataFrameWith(vector).select("id")
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val cached = ids.cache()
      try {
        cached.collect()
        val alreadySubstituted = ids
        assert(alreadySubstituted.queryExecution.withCachedData.isInstanceOf[InMemoryRelation])
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
          assertRejected(ids)
          assertRejected(alreadySubstituted)
        }
      } finally {
        cached.unpersist()
      }
    }
  }

  test("a VECTOR-typed null from an expression fails while VECTOR is disabled") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      assertRejected(spark.range(1).select(lit(null).cast(vector)))
    }
  }

  test("a VECTOR-typed subexpression under a non-VECTOR output fails while VECTOR is disabled") {
    val vectorNull = lit(null).cast(vector)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      assertRejected(spark.range(1).select(vectorNull.isNull))
      assertRejected(spark.range(1).where(vectorNull.isNull))
      // The subquery outputs only `id`; the VECTOR is in its filter condition.
      assertRejected(spark.range(1).where(spark.range(1).where(vectorNull.isNull).exists()))
    }
  }

  test("a VECTOR-typed literal or UDF under a non-VECTOR output fails while VECTOR is disabled") {
    val vectorUdf = udf(new UDF1[java.lang.Long, AnyRef] {
      override def call(id: java.lang.Long): AnyRef = null
    }, vector)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      val vectorLiteral = new Column(ExpressionColumnNode(Literal(null, vector)))
      assertRejected(spark.range(1).select(vectorLiteral.isNull))
      assertRejected(spark.range(1).select(vectorUdf(col("id")).isNull))
    }
  }

  test("a VECTOR column inside a subquery fails while VECTOR is disabled") {
    withTempView("vectors") {
      dataFrameWith(vector).createOrReplaceTempView("vectors")
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
        // The error points at the first operator, in pre-order, that outputs VECTOR or has a
        // VECTOR-typed expression. Here that is the subquery, also when it projects VECTOR away.
        Seq(
          "SELECT id FROM range(1) WHERE EXISTS (SELECT v FROM vectors)" -> "SELECT v FROM vectors",
          "SELECT id FROM range(1) WHERE id IN (SELECT size(array(v)) FROM vectors)" ->
            "SELECT size(array(v)) FROM vectors",
          "SELECT (SELECT first(v) FROM vectors) IS NULL FROM range(1)" ->
            "SELECT first(v) FROM vectors"
        ).foreach { case (query, subquery) =>
          checkError(
            exception = intercept[AnalysisException] {
              sql(query).queryExecution.optimizedPlan
            },
            condition = "UNSUPPORTED_DATATYPE",
            sqlState = "0A000",
            parameters = Map("typeName" -> "\"VECTOR\""),
            context = ExpectedContext(
              fragment = subquery,
              start = query.indexOf(subquery),
              stop = query.indexOf(subquery) + subquery.length - 1))
        }
      }
    }
  }

  test("the error for a SQL query over VECTOR points at the query text") {
    withTempView("vectors") {
      dataFrameWith(vector).createOrReplaceTempView("vectors")
      val query = "SELECT v FROM vectors"
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
        checkError(
          exception = intercept[AnalysisException] {
            sql(query).queryExecution.optimizedPlan
          },
          condition = "UNSUPPORTED_DATATYPE",
          sqlState = "0A000",
          parameters = Map("typeName" -> "\"VECTOR\""),
          context = ExpectedContext(fragment = query, start = 0, stop = query.length - 1))
      }
    }
  }

  test("a disabled VECTOR is rejected before any optimizer rule runs") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkError(
        exception = intercept[AnalysisException] {
          dataFrameWith(vector).queryExecution.withCachedData
        },
        condition = "UNSUPPORTED_DATATYPE",
        sqlState = "0A000",
        parameters = Map("typeName" -> "\"VECTOR\""))
    }
  }

  test("a VECTOR parameter is checked before SQL parameter substitution") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      val parameter = new Column(ExpressionColumnNode(Literal(null, vector)))
      checkError(
        exception = intercept[AnalysisException](spark.sql("SELECT 1", Map("v" -> parameter))),
        condition = "UNSUPPORTED_DATATYPE",
        sqlState = "0A000",
        parameters = Map("typeName" -> "\"VECTOR\""))
    }
  }

  // VECTOR values cannot be created yet, so a CAST to VECTOR over streaming input fails in
  // analysis. These tests pin that error for a flat and a composed streaming query.
  Seq(
    "flat" -> "SELECT CAST(value AS VECTOR(3, FLOAT)) FROM stream_input",
    "composed" ->
      ("WITH s AS (SELECT CAST(value AS VECTOR(3, FLOAT)) AS v FROM stream_input) " +
        "SELECT s.v FROM s JOIN VALUES (1) AS d(k)")
  ).foreach { case (shape, query) =>
    test(s"a $shape streaming SQL CAST to VECTOR fails analysis while VECTOR is enabled") {
      withTempView("stream_input") {
        MemoryStream[Int](spark).toDF().createOrReplaceTempView("stream_input")
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
          val cast = "CAST(value AS VECTOR(3, FLOAT))"
          checkError(
            exception = intercept[AnalysisException] {
              sql(query)
            },
            condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
            sqlState = "42K09",
            parameters = Map(
              // The analyzer quotes the CAST as written in the query.
              "sqlExpr" -> ("\"" + cast + "\""),
              "srcType" -> toSQLType(IntegerType),
              "targetType" -> toSQLType(vector)),
            context = ExpectedContext(
              fragment = cast,
              start = query.indexOf(cast),
              stop = query.indexOf(cast) + cast.length - 1))
        }
      }
    }

    test(s"a $shape streaming SQL CAST to VECTOR fails to parse while VECTOR is disabled") {
      withTempView("stream_input") {
        MemoryStream[Int](spark).toDF().createOrReplaceTempView("stream_input")
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
          checkError(
            exception = intercept[ParseException] {
              sql(query)
            },
            condition = "PARSE_SYNTAX_ERROR",
            sqlState = "42601",
            parameters = Map("error" -> "'VECTOR'", "hint" -> ""))
        }
      }
    }
  }
}
