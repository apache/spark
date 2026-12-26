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
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.api.java.UDF1
import org.apache.spark.sql.catalyst.analysis.CreateTableValidation
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.{AddColumns, CreateTable, LocalRelation, ReplaceColumns}
import org.apache.spark.sql.connector.ReserveSchemaNullabilityCatalog
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Identifier, InMemoryRelationCatalog, InMemoryTableCatalog, SupportsWrite}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.connector.write.LogicalWriteInfoImpl
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.execution.arrow.ArrowConverters
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.v2.python.{PythonDataSourceV2, UserDefinedPythonDataSource}
import org.apache.spark.sql.execution.python.{DummyUDF, UserDefinedPythonFunction, UserDefinedPythonTableFunction}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{lit, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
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

  test("a VECTOR map key can be declared when VECTOR is enabled") {
    val schema = new StructType().add("m", MapType(VectorDataType(FloatType, 768), IntegerType))
    def frame: DataFrame = spark.createDataFrame(Collections.emptyList[Row](), schema)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkVectorDisabled(frame)
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      assert(StructType.fromDDL("m MAP<VECTOR(768, FLOAT), INT>") === schema)
      assert(frame.schema === schema)
    }
  }

  test("map expressions accept VECTOR values but reject VECTOR keys") {
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val vector = VectorDataType(FloatType, 3)
      val coords = ArrayType(FloatType)
      val schema = new StructType().add("v", vector).add("coords", coords)
      val data = spark.createDataFrame(Collections.emptyList[Row](), schema)
      val result = data.selectExpr("map(coords, v) AS m")
      assert(result.schema("m").dataType === MapType(coords, vector))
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

  test("Python rows check VECTOR when applying the schema, not when reading JSON") {
    val rows = spark.sparkContext.parallelize(Seq(Array[Any](null)))
    val empty = spark.sparkContext.emptyRDD[Array[Any]]
    val nested = MapType(StringType, ArrayType(VectorDataType(DoubleType, 3)))
    Seq(VectorDataType(FloatType, 3), nested).foreach { dt =>
      val schema = new StructType().add("v", dt)
      Seq("false", "true").foreach { file =>
        withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> file) {
          withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
            assert(spark.applySchemaToPythonRDD(rows, schema.json).schema == schema)
            assert(spark.applySchemaToPythonRDD(empty, schema.json, 0L, 0, 0L).schema == schema)
          }
          withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
            assert(spark.parseDataType(schema.json) == schema)
            checkVectorDisabled(spark.applySchemaToPythonRDD(rows, schema.json))
            checkVectorDisabled(spark.applySchemaToPythonRDD(empty, schema.json, 0L, 0, 0L))
          }
        }
      }
    }
  }

  test("Python rows preserve FILE priority and accept other preview types and numeric arrays") {
    val empty = spark.sparkContext.emptyRDD[Array[Any]]
    val mixed = new StructType().add("u", UuidType)
      .add("v", VectorDataType(FloatType, 3)).add("f", FileType())
    val controls = new StructType().add("a", ArrayType(FloatType)).add("t", TimeType())
      .add("ts", TimestampNTZNanosType(9))
      .add("g", GeometryType(GeometryType.GEOMETRY_DEFAULT_CRS))
    val withUuid = controls.add("u", UuidType)
    withSQLConf(
        SQLConf.FILE_TYPE_ENABLED.key -> "false",
        SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
        SQLConf.TIME_TYPE_ENABLED.key -> "false",
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false",
        SQLConf.UUID_TYPE_ENABLED.key -> "false",
        SQLConf.GEOSPATIAL_ENABLED.key -> "false") {
      assert(spark.applySchemaToPythonRDD(empty, controls.json).schema == controls)
      checkError(
        exception = intercept[AnalysisException] {
          spark.applySchemaToPythonRDD(empty, withUuid.json)
        },
        condition = "UNSUPPORTED_UUID_TYPE",
        parameters = Map.empty)
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        assert(spark.applySchemaToPythonRDD(empty, withUuid.json).schema == withUuid)
      }
      checkError(
        exception = intercept[AnalysisException](spark.applySchemaToPythonRDD(empty, mixed.json)),
        condition = "UNSUPPORTED_FILE_TYPE",
        parameters = Map.empty)
    }
  }

  test("Python functions check VECTOR in the analyzing session") {
    val vector = VectorDataType(FloatType, 3)
    val nested = new StructType().add("v", ArrayType(vector))
    val other = spark.newSession()
    other.conf.set(SQLConf.VECTOR_TYPE_ENABLED.key, "false")
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val scalar = UserDefinedPythonFunction("scalar", new DummyUDF,
        spark.parseDataType(vector.json), PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true)
      val column = scalar($"id")
      val analyzed = spark.range(1).select(column.as("v"))
      assert(analyzed.schema("v").dataType == vector)
      val grouped = scalar.copy(pythonEvalType = PythonEvalType.SQL_GROUPED_AGG_PANDAS_UDF)
      val aggregate = scalar.copy(dataType = LongType, bufferType = nested,
        pythonEvalType = PythonEvalType.SQL_GROUPED_AGG_ARROW_INCREMENTAL_FINAL_UDF)
      val result = aggregate.copy(
        dataType = vector, bufferType = new StructType().add("n", LongType))
      val array = scalar.copy(dataType = ArrayType(FloatType))
      val table = UserDefinedPythonTableFunction("table", new DummyUDF, Some(nested),
        PythonEvalType.SQL_TABLE_UDF, udfDeterministic = true)
      Seq("true", "false").foreach { file =>
        other.conf.set(SQLConf.FILE_TYPE_ENABLED.key, file)
        assert(other.range(1).select(array($"id")).schema.head.dataType == ArrayType(FloatType))
        checkVectorDisabled(other.range(1).select(column).queryExecution.analyzed)
        checkVectorDisabled(other.range(1).select(grouped($"id")).queryExecution.analyzed)
        checkVectorDisabled(other.range(1).select(aggregate($"id")).queryExecution.analyzed)
        checkVectorDisabled(other.range(1).select(result($"id")).queryExecution.analyzed)
        checkVectorDisabled(table(other).queryExecution.analyzed)
      }
    }
  }

  test("SPARK-63230: Python table metadata remains available when VECTOR is disabled") {
    spark.dataSource.registerPython("vecsrc", UserDefinedPythonDataSource(
      new DummyUDF, implementsLookupReader = false, implementsReader = true))
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        SQLConf.PYTHON_FILTER_PUSHDOWN_ENABLED.key -> "false") {
      withTable("points") {
        sql("CREATE TABLE points (v VECTOR(3, FLOAT)) USING vecsrc")
        val planned = sql("SELECT * FROM points").queryExecution.optimizedPlan
        assert(planned.schema("v").dataType == VectorDataType(FloatType, 3))
        withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
          sql("DESCRIBE TABLE points")
          sql("DESCRIBE TABLE EXTENDED points")
          sql("DESCRIBE TABLE EXTENDED points v")
          sql("SHOW CREATE TABLE points")
          sql("ALTER TABLE points ADD COLUMNS (id INT)")
          checkVectorDisabled(sql("SELECT * FROM points").collect())
          checkVectorDisabled(sql("SELECT id FROM points").collect())
          sql("DROP TABLE points")
          assert(!spark.catalog.tableExists("points"))
        }
      }
    }
  }

  test("SPARK-63230: Python data sources check VECTOR when planning reads and writes") {
    val provider = new PythonDataSourceV2
    provider.setShortName("python")
    val schema = new StructType().add("v", ArrayType(VectorDataType(DoubleType, 3)))
    val options = CaseInsensitiveStringMap.empty()
    def read(input: StructType): Unit = {
      provider.getOrCreateDataSourceInPython("python", options, Some(input))
    }
    def write(input: StructType): Unit = {
      val table = provider.getTable(schema, Array.empty, Collections.emptyMap())
      assert(table.columns().head.dataType() == schema.head.dataType)
      table.asInstanceOf[SupportsWrite].newWriteBuilder(LogicalWriteInfoImpl("id", input, options))
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      write(schema)
    }
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
        SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      val fileOnly = new StructType().add("f", FileType())
      val table = provider.getTable(fileOnly, Array.empty, Collections.emptyMap())
      assert(table.columns().head.dataType() == FileType())
      write(fileOnly)
      Seq[StructType => Unit](read, write).foreach { plan =>
        checkVectorDisabled(plan(schema))
        checkError(
          exception = intercept[AnalysisException](plan(schema.add("f", FileType()))),
          condition = "UNSUPPORTED_FILE_TYPE",
          parameters = Map.empty)
      }
    }
  }

  test("Python Arrow input checks a disabled VECTOR before decoding batches") {
    val schema = new StructType().add("v", VectorDataType(FloatType, 3))
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkVectorDisabled(ArrowConverters.toDataFrame(Iterator.empty, schema.json, spark))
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

  test("SPARK-62978: V2 CREATE TABLE and empty CTAS preserve VECTOR and ARRAY columns") {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.vectors" -> classOf[InMemoryTableCatalog].getName,
        "spark.sql.catalog.vectors.copyOnLoad" -> "true",
        "spark.sql.catalog.preserve" -> classOf[ReserveSchemaNullabilityCatalog].getName) {
      def storedSchema(catalogName: String, tableName: String): StructType = {
        val catalog = spark.sessionState.catalogManager.catalog(catalogName).asTableCatalog
        val table = catalog.loadTable(Identifier.of(Array.empty, tableName))
        CatalogV2Util.v2ColumnsToStructType(table.columns())
      }

      withTable("vectors.points", "vectors.projected", "preserve.projected") {
        sql(
          """CREATE TABLE vectors.points (
            |  embedding VECTOR(3, FLOAT) NOT NULL,
            |  samples ARRAY<FLOAT> NOT NULL,
            |  optional VECTOR(7, DOUBLE),
            |  nested STRUCT<point: VECTOR(2, DOUBLE) NOT NULL>
            |) USING foo""".stripMargin)
        def source(nullable: Boolean): StructType = {
          val nested = new StructType().add("point", VectorDataType(DoubleType, 2), nullable)
          new StructType()
            .add("embedding", VectorDataType(FloatType, 3), nullable)
            .add("samples", ArrayType(FloatType), nullable)
            .add("optional", VectorDataType(DoubleType, 7))
            .add("nested", nested)
        }
        val stored = storedSchema("vectors", "points")
        assert(stored == source(nullable = false))
        assert(stored.treeString ==
          """root
            | |-- embedding: vector(3,float) (nullable = false)
            | |-- samples: array (nullable = false)
            | |    |-- element: float (containsNull = true)
            | |-- optional: vector(7,double) (nullable = true)
            | |-- nested: struct (nullable = true)
            | |    |-- point: vector(2,double) (nullable = false)
            |""".stripMargin)

        val query =
          """SELECT embedding, samples, optional, nested, reverse(samples) AS reversed
            |FROM vectors.points WHERE false""".stripMargin
        def projected(nullable: Boolean): StructType =
          source(nullable).add("reversed", ArrayType(FloatType), nullable)
        assert(sql(query).schema == projected(nullable = false))

        sql(s"CREATE TABLE vectors.projected USING foo AS $query")
        assert(storedSchema("vectors", "projected") == projected(nullable = true))
        sql(s"CREATE TABLE preserve.projected USING foo AS $query")
        assert(storedSchema("preserve", "projected") == projected(nullable = false))
      }
    }
  }

  test("SPARK-62978: persistent views keep projected VECTORs and array expression results") {
    withSQLConf(
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.vectors" -> classOf[InMemoryTableCatalog].getName,
        "spark.sql.catalog.vectors.copyOnLoad" -> "true",
        "spark.sql.catalog.views" -> classOf[InMemoryRelationCatalog].getName) {
      withTable("vectors.docs") {
        sql(
          """CREATE TABLE vectors.docs (
            |  embedding VECTOR(8, DOUBLE) NOT NULL,
            |  samples ARRAY<DOUBLE>,
            |  history ARRAY<VECTOR(3, FLOAT)>
            |) USING foo""".stripMargin)
        val query =
          """SELECT embedding AS point, samples, reverse(samples) AS reversed, history
            |FROM vectors.docs""".stripMargin
        val expected = new StructType()
          .add("point", VectorDataType(DoubleType, 8), nullable = false)
          .add("samples", ArrayType(DoubleType))
          .add("reversed", ArrayType(DoubleType))
          .add("history", ArrayType(VectorDataType(FloatType, 3)))
        withView("projected", "views.ns.projected") {
          sql(s"CREATE VIEW projected AS $query")
          sql(s"CREATE VIEW views.ns.projected AS $query")
          val views = spark.sessionState.catalogManager.catalog("views")
            .asInstanceOf[InMemoryRelationCatalog]
          withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
            val stored = spark.sharedState.externalCatalog.getTable("default", "projected")
            assert(stored.schema == expected)
            assert(views.getStoredView(Array("ns"), "projected").schema() == expected)
          }
          assert(spark.table("projected").schema == expected)
          assert(spark.table("views.ns.projected").schema == expected)
        }
      }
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
