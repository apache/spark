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

import java.util.Collections

import org.apache.spark.{SparkException, SparkIllegalArgumentException}
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.catalyst.analysis.CreateTableValidation
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{AddColumns, CreateTable, LocalRelation, ReplaceColumns}
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{lit, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.SimpleInsertSource
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

class VectorDataTypeSuite extends QueryTest with SharedSparkSession with QueryErrorsBase {
  import testImplicits._

  private def checkVectorDisabled(f: => Any): Unit = {
    checkError(
      exception = intercept[SparkException](f),
      condition = "FEATURE_NOT_ENABLED",
      sqlState = Some("56038"),
      parameters = Map(
        "featureName" -> "VECTOR data type",
        "configKey" -> SQLConf.VECTOR_TYPE_ENABLED.key,
        "configValue" -> "true"))
  }

  test("a cast checks a previously constructed VECTOR target, including inside a struct") {
    val vector = VectorDataType(FloatType, 3)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      Seq(vector, new StructType().add("v", ArrayType(vector))).foreach { target =>
        checkVectorDisabled(spark.range(1).select(lit(null).cast(target)).queryExecution.analyzed)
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

  private def checkInvalidMapKey(map: MapType, context: ExpectedContext*)(op: => Any): Unit = {
    checkError(
      exception = intercept[AnalysisException](op),
      condition = "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE",
      sqlState = Some("42K09"),
      parameters = Map("sqlExpr" -> toSQLType(map), "keyType" -> toSQLType(map.keyType)),
      queryContext = context.toArray)
  }

  test("user-supplied schemas reject VECTOR in map keys only after the feature check") {
    val vector = VectorDataType(DoubleType, 4)
    val key = new StructType().add("embedding", ArrayType(vector))
    val invalid = MapType(key, StringType)
    def frame(map: MapType): DataFrame = {
      val schema = new StructType().add("s", MapType(StringType, ArrayType(map)))
      spark.createDataFrame(Collections.emptyList[Row](), schema)
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkVectorDisabled(frame(invalid))
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      checkInvalidMapKey(invalid)(frame(invalid))
      val valid = MapType(ArrayType(DoubleType), key)
      assert(frame(valid).schema("s").dataType === MapType(StringType, ArrayType(valid)))
    }
  }

  test("V1 and V2 CREATE TABLE reject VECTOR keys in SQL and catalog schemas") {
    val vector = VectorDataType(FloatType, 3)
    val nested = new StructType().add("v", ArrayType(vector))
    val valid = MapType(ArrayType(FloatType), nested)
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      Seq("points" -> classOf[SimpleInsertSource].getName, "testcat.ns.points" -> "foo").foreach {
        case (table, provider) =>
          withTable(table) {
            Seq(vector, nested, MapType(StringType, vector)).foreach { key =>
              val map = MapType(key, IntegerType)
              val schema = new StructType().add("m", map)
              checkInvalidMapKey(map) {
                sql(s"CREATE TABLE $table (m ${map.sql}) USING $provider")
              }
              assert(!spark.catalog.tableExists(table))
              checkInvalidMapKey(map) {
                spark.catalog.createTable(table, provider, schema, Map.empty[String, String])
              }
              assert(!spark.catalog.tableExists(table))
            }
            sql(s"CREATE TABLE $table (m ${valid.sql}) USING $provider")
            assert(spark.table(table).schema("m").dataType === valid)
          }
      }
    }
  }

  test("a non-file V1 reader validates both typed and DDL input schemas") {
    val source = classOf[SimpleInsertSource].getName
    val vector = VectorDataType(FloatType, 3)
    val map = MapType(ArrayType(vector), IntegerType)
    val schema = new StructType().add("m", map)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      checkInvalidMapKey(map)(spark.read.schema(schema).format(source).load())
      checkInvalidMapKey(map)(spark.read.schema(schema.toDDL).format(source).load())
      val valid = new StructType().add("m", MapType(ArrayType(FloatType), vector))
      assert(spark.read.schema(valid).format(source).load().schema === valid)
    }
  }

  test("a nested map key is validated in CAST, temporary view and ALTER TABLE schemas") {
    val key = ArrayType(VectorDataType(FloatType, 3))
    val map = MapType(key, IntegerType)
    val target = s"MAP<STRING, ARRAY<${map.sql}>>"
    val source = classOf[SimpleInsertSource].getName
    val cast = s"SELECT CAST(NULL AS $target)"
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      assert(intercept[ParseException](sql(cast)).getCondition == "PARSE_SYNTAX_ERROR")
    }
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      def checkInvalidKey(statement: String): Unit = {
        checkInvalidMapKey(map, ExpectedContext(statement))(sql(statement))
      }
      checkInvalidKey(cast)
      withTempView("points") {
        checkInvalidKey(s"CREATE TEMPORARY VIEW points (m $target) USING $source")
      }
      withTable("testcat.ns.points") {
        sql("CREATE TABLE testcat.ns.points (id INT) USING foo")
        checkInvalidKey(s"ALTER TABLE testcat.ns.points ADD COLUMN m $target")
        checkInvalidKey(s"ALTER TABLE testcat.ns.points REPLACE COLUMNS (m $target)")
      }
    }
  }

  test("ALTER TABLE cannot introduce a VECTOR in an existing map key") {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      withTable("testcat.ns.points") {
        sql("CREATE TABLE testcat.ns.points (m MAP<STRUCT<p: STRUCT<x: VOID>>, " +
          "STRUCT<key: STRUCT<x: INT>>>) USING foo")
        val add = "ALTER TABLE testcat.ns.points ADD COLUMN"
        val ddl = s"$add m.key.p.v ARRAY<VECTOR(3, FLOAT)>"
        checkError(
          exception = intercept[AnalysisException](sql(ddl)),
          condition = "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE",
          sqlState = "42K09",
          parameters = Map("sqlExpr" -> "`m`.`key`.`p`.`v`",
            "keyType" -> "\"ARRAY<VECTOR(3, FLOAT)>\""))
        checkError(
          exception = intercept[AnalysisException] {
            sql("ALTER TABLE testcat.ns.points ALTER COLUMN m.key.p.x TYPE VECTOR(3, FLOAT)")
          },
          condition = "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE",
          sqlState = "42K09",
          parameters = Map("sqlExpr" -> "`m`.`key`.`p`.`x`", "keyType" -> "\"VECTOR(3, FLOAT)\""))
        sql(s"$add m.value.key.v ARRAY<VECTOR(3, FLOAT)>")
        sql(s"$add m.key.p.coords ARRAY<FLOAT>")
      }
    }
  }

  test("map expressions reject VECTOR keys without evaluating them") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val schema = new StructType().add("v", VectorDataType(FloatType, 3))
      val data = spark.createDataFrame(Collections.emptyList[Row](), schema)
      checkError(
        exception = intercept[AnalysisException] {
          data.selectExpr("map(v, 1)").queryExecution.analyzed
        },
        condition = "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE",
        sqlState = "42K09",
        parameters = Map("sqlExpr" -> "\"map(v, 1)\"", "keyType" -> "\"VECTOR(3, FLOAT)\""),
        context = ExpectedContext(fragment = "map(v, 1)", start = 0, stop = 8))
    }
  }

  test("local rows cannot supply non-null VECTOR values, including in nested types") {
    val vector = VectorDataType(FloatType, 3)
    val value = Array(1f, 2f, 3f, 4f, 5f)
    def frame(dt: DataType, field: Any): DataFrame = {
      spark.createDataFrame(Collections.singletonList(Row(field)), new StructType().add("v", dt))
    }

    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkVectorDisabled(frame(vector, value))
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      Seq(
        vector -> value,
        ArrayType(vector) -> Seq(value),
        MapType(StringType, vector) -> Map("key" -> value),
        new StructType().add("nested", vector) -> Row(value)
      ).foreach { case (dt, field) =>
        checkError(
          exception = intercept[SparkIllegalArgumentException](frame(dt, field)),
          condition = "INVALID_EXTERNAL_VALUE",
          sqlState = "42K0N",
          parameters = Map(
            "other" -> value.toString,
            "otherClass" -> "float[]",
            "dataType" -> vector.sql))
      }
      val df = frame(vector, null)
      val rows = df.queryExecution.analyzed.asInstanceOf[LocalRelation].data
      assert(rows.size == 1 && rows.head.isNullAt(0))
      // Restore ConvertToLocalRelation so the cast runs locally, before an unsafe row is needed.
      withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "") {
        checkAnswer(df.select($"v".cast(StringType)), Row(null))
      }
    }
  }

  test("an untyped UDF cannot pass a non-null VECTOR result through a cast to STRING") {
    def query(result: Array[Float]): DataFrame = {
      val asVector = udf(new UDF1[java.lang.Long, Array[Float]] {
        override def call(value: java.lang.Long): Array[Float] = result
      }, VectorDataType(FloatType, 3))
      spark.range(1).select(asVector($"id").cast(StringType))
    }

    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val error = intercept[Exception](query(Array(1f, 2f, 3f)).collect())
      val cause = Utils.getRootCause(error).asInstanceOf[SparkIllegalArgumentException]
      assert(cause.getCondition == "INVALID_EXTERNAL_VALUE")
      checkAnswer(query(null), Row(null))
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
        spark.sessionState.conf))
      checkVectorDisabled(AddColumns(add.table, add.columnsToAdd))
      checkVectorDisabled(ReplaceColumns(replace.table, replace.columnsToAdd))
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
              // sqlExpr is Spark's SQL rendering of the resolved CAST (Cast.sql), which
              // equals the query text here only because the query writes the CAST in that form.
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
