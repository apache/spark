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

import org.apache.spark.SparkException
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.catalyst.analysis.CreateTableValidation
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{AddColumns, CreateTable, ReplaceColumns}
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{lit, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, FloatType, IntegerType, StructType, VectorDataType}

class VectorDataTypeSuite extends QueryTest with SharedSparkSession with QueryErrorsBase {
  import testImplicits._

  private def checkVectorDisabled(f: => Any, context: ExpectedContext*): Unit = {
    checkError(
      exception = intercept[SparkException](f),
      condition = "FEATURE_NOT_ENABLED",
      sqlState = Some("56038"),
      parameters = Map(
        "featureName" -> "VECTOR data type",
        "configKey" -> SQLConf.VECTOR_TYPE_ENABLED.key,
        "configValue" -> "true"),
      queryContext = context.toArray)
  }

  test("a cast checks a previously constructed VECTOR target, including inside a struct") {
    val vector = VectorDataType(FloatType, 3)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
        SQLConf.DATA_FRAME_QUERY_CONTEXT_ENABLED.key -> "true") {
      Seq(vector, new StructType().add("v", ArrayType(vector))).foreach { target =>
        checkVectorDisabled(spark.range(1).select(lit(null).cast(target)).queryExecution.analyzed,
          ExpectedContext(fragment = "cast", callSitePattern = getCurrentClassCallSitePattern))
      }
    }
  }

  test("a V1 file source checks a VECTOR in a user-supplied schema") {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
        SQLConf.USE_V1_SOURCE_LIST.key -> "json") {
      val schema = new StructType().add("vectors", ArrayType(VectorDataType(FloatType, 3)))
      withTempDir { path =>
        checkVectorDisabled(spark.read.schema(schema).json(path.getPath).queryExecution.analyzed)
      }
    }
  }

  test("an untyped UDF validates its declared VECTOR result when building the converter") {
    val asVector = udf(new UDF1[java.lang.Long, AnyRef] {
      override def call(value: java.lang.Long): AnyRef = null
    }, VectorDataType(FloatType, 4))
    def projection: DataFrame = spark.range(1).select(asVector($"id"))
    val analyzed = withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") { projection }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
        SQLConf.DATA_FRAME_QUERY_CONTEXT_ENABLED.key -> "false") {
      checkVectorDisabled(projection.queryExecution.analyzed)
      checkVectorDisabled(analyzed.semanticHash())
    }
  }

  test("typed CREATE and ALTER plans validate a nested VECTOR without reparsing the SQL") {
    val column = "embedding ARRAY<VECTOR(4, DOUBLE)>"
    val createSql = s"CREATE TABLE points ($column) USING parquet"
    val replaceSql = s"ALTER TABLE points REPLACE COLUMNS ($column)"
    val parser = spark.sessionState.sqlParser
    val (create, add, replace) = withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      (parser.parsePlan(createSql).asInstanceOf[CreateTable],
        parser.parsePlan(s"ALTER TABLE points ADD COLUMNS ($column)").asInstanceOf[AddColumns],
        parser.parsePlan(replaceSql).asInstanceOf[ReplaceColumns])
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkVectorDisabled(CreateTableValidation.validateV2CreateTablePlan(create,
        spark.sessionState.conf), ExpectedContext(fragment = createSql))
      checkVectorDisabled(AddColumns(add.table, add.columnsToAdd),
        ExpectedContext(fragment = column))
      checkVectorDisabled(ReplaceColumns(replace.table, replace.columnsToAdd),
        ExpectedContext(fragment = replaceSql))
    }
  }

  test("a projection analyzed with VECTOR enabled still runs after disabling it") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val df = sql("SELECT id, CAST(NULL AS VECTOR(3, FLOAT)) AS v FROM range(1)")
      val ids = df.select("id")
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
        checkAnswer(ids, Row(0L))
      }
      ids.cache()
      try {
        val cached = df.select("id")
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
          assert(cached.queryExecution.withCachedData.isInstanceOf[InMemoryRelation])
          checkAnswer(cached, Row(0L))
        }
      } finally {
        ids.unpersist()
      }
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
              "targetType" -> toSQLType(VectorDataType(FloatType, 3))),
            context = ExpectedContext(
              fragment = cast,
              start = query.indexOf(cast),
              stop = query.indexOf(cast) + cast.length - 1))
        }
      }
    }

    test(s"a $shape streaming SQL CAST to VECTOR is a syntax error while disabled") {
      withTempView("stream_input") {
        MemoryStream[Int](spark).toDF().createOrReplaceTempView("stream_input")
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
          val error = intercept[ParseException](sql(query))
          assert(error.getCondition == "PARSE_SYNTAX_ERROR")
          assert(error.getSqlState == "42601")
        }
      }
    }
  }
}
