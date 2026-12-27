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

package org.apache.spark.sql.hive

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.{AnalysisException, QueryTest, Row, SaveMode}
import org.apache.spark.sql.catalyst.{AliasIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.SubqueryAlias
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelationWithTable}
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.hive.orc.{OrcFileFormat => HiveOrcFileFormat}
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.{HiveSerDe, SQLConf}
import org.apache.spark.sql.sources.SimpleInsertSource
import org.apache.spark.sql.test.ExamplePointUDT
import org.apache.spark.sql.types._

class HiveMetastoreCatalogSuite extends TestHiveSingleton with QueryTest {
  import spark.implicits._

  test("struct field should accept underscore in sub-column name") {
    val hiveTypeStr = "struct<a: int, b_1: string, c: string>"
    val dataType = CatalystSqlParser.parseDataType(hiveTypeStr)
    assert(dataType.isInstanceOf[StructType])
  }

  test("udt to metastore type conversion") {
    val udt = new ExamplePointUDT
    assertResult(udt.sqlType.catalogString) {
      udt.catalogString
    }
  }

  test("duplicated metastore relations") {
    val df = spark.sql("SELECT * FROM src")
    logInfo(df.queryExecution.toString)
    df.as("a").join(df.as("b"), $"a.key" === $"b.key")
  }

  test("should not truncate struct type catalog string") {
    def field(n: Int): StructField = {
      StructField("col" + n, StringType)
    }
    val dataType = StructType((1 to 100).map(field))
    assert(CatalystSqlParser.parseDataType(dataType.catalogString) == dataType)
  }

  test("view relation") {
    withView("vw1") {
      spark.sql("create view vw1 as select 1 as id")
      val plan = spark.sql("select id from vw1").queryExecution.analyzed
      val aliases = plan.collect {
        case x @ SubqueryAlias(AliasIdentifier("vw1", Seq("spark_catalog", "default")), _) => x
      }
      assert(aliases.size == 1)
    }
  }

  test("SPARK-62978: restore VECTOR and ARRAY columns from Hive table and view properties") {
    def checkStoredSchema(name: String, expected: StructType): Unit = {
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
        val restored = spark.sharedState.externalCatalog.getTable("default", name).schema
        assert(restored == expected)
      }
      val raw = hiveClient.getTable("default", name)
      assert(raw.schema == HiveExternalCatalog.EMPTY_DATA_SCHEMA)
      val json = CatalogTable.readLargeTableProp(
        raw.properties, HiveExternalCatalog.DATASOURCE_SCHEMA)
      assert(json.map(DataType.fromJson) == Some(expected))
      assert(spark.sessionState.catalog.getTableMetadata(TableIdentifier(name)).schema == expected)
      assert(spark.table(name).schema == expected)
    }

    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      withTable("points") {
        sql(
          s"""CREATE TABLE points (
             |  embedding VECTOR(3, FLOAT) NOT NULL,
             |  samples ARRAY<FLOAT>,
             |  payload STRUCT<point: VECTOR(7, DOUBLE)>,
             |  history ARRAY<VECTOR(5, FLOAT)>,
             |  lookup MAP<STRING, VECTOR(2, DOUBLE)>
             |) USING ${classOf[SimpleInsertSource].getName}""".stripMargin)
        val nested = new StructType()
          .add("payload", new StructType().add("point", VectorDataType(DoubleType, 7)))
          .add("history", ArrayType(VectorDataType(FloatType, 5)))
          .add("lookup", MapType(StringType, VectorDataType(DoubleType, 2)))
        val columns = new StructType()
          .add("embedding", VectorDataType(FloatType, 3), nullable = false)
          .add("samples", ArrayType(FloatType))
        checkStoredSchema("points", StructType(columns ++ nested))
        val nestedDescription = Seq(
          Row("payload", "struct<point:vector(7,double)>", null),
          Row("history", "array<vector(5,float)>", null),
          Row("lookup", "map<string,vector(2,double)>", null))
        val columnsDescription = Seq(
          Row("embedding", "vector(3,float)", null),
          Row("samples", "array<float>", null))
        checkAnswer(sql("DESCRIBE TABLE points"), columnsDescription ++ nestedDescription)

        withView("projected") {
          sql(
            """CREATE VIEW projected AS
              |SELECT embedding, samples, reverse(samples) AS reversed FROM points""".stripMargin)
          checkStoredSchema("projected", columns.add("reversed", ArrayType(FloatType)))
          withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
            checkAnswer(sql("DESCRIBE TABLE projected"),
              columnsDescription :+ Row("reversed", "array<float>", null))
          }

          sql("ALTER VIEW projected AS SELECT payload, history, lookup FROM points")
          checkStoredSchema("projected", nested)
          withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
            checkAnswer(sql("DESCRIBE TABLE projected"), nestedDescription)
          }
          val restored = spark.sharedState.externalCatalog.getTable("default", "projected")
          assert(restored.schema.toDDL == "payload STRUCT<point: VECTOR(7, DOUBLE)>," +
            "history ARRAY<VECTOR(5, FLOAT)>,lookup MAP<STRING, VECTOR(2, DOUBLE)>")
        }
      }
    }
  }

  test("Validate catalog metadata for supported data types")  {
    withTable("t") {
      sql(
        """
          |CREATE TABLE t (
          |c1 boolean,
          |c2 tinyint,
          |c3 smallint,
          |c4 short,
          |c5 bigint,
          |c6 long,
          |c7 float,
          |c8 double,
          |c9 date,
          |c10 timestamp,
          |c11 string,
          |c12 char(10),
          |c13 varchar(10),
          |c14 binary,
          |c15 decimal,
          |c16 decimal(10),
          |c17 decimal(10,2),
          |c18 array<string>,
          |c19 array<int>,
          |c20 array<char(10)>,
          |c21 map<int,int>,
          |c22 map<int,char(10)>,
          |c23 struct<a:int,b:int>,
          |c24 struct<c:varchar(10),d:int>
          |) USING hive
        """.stripMargin)

      val schema = hiveClient.getTable("default", "t").schema
      val expectedSchema = new StructType()
        .add("c1", "boolean")
        .add("c2", "tinyint")
        .add("c3", "smallint")
        .add("c4", "short")
        .add("c5", "bigint")
        .add("c6", "long")
        .add("c7", "float")
        .add("c8", "double")
        .add("c9", "date")
        .add("c10", "timestamp")
        .add("c11", "string")
        .add("c12", CharType(10), true)
        .add("c13", VarcharType(10), true)
        .add("c14", "binary")
        .add("c15", "decimal")
        .add("c16", "decimal(10)")
        .add("c17", "decimal(10,2)")
        .add("c18", "array<string>")
        .add("c19", "array<int>")
        .add("c20", ArrayType(CharType(10)), true)
        .add("c21", "map<int,int>")
        .add("c22", MapType(IntegerType, CharType(10)), true)
        .add("c23", "struct<a:int,b:int>")
        .add("c24", new StructType().add("c", VarcharType(10)).add("d", "int"), true)
      assert(schema == expectedSchema)
    }
  }
}

class DataSourceWithHiveMetastoreCatalogSuite
  extends QueryTest with TestHiveSingleton {
  import hiveContext._
  import testImplicits._

  private val testDF = range(1, 3).select(
    ($"id" + 0.1) cast DecimalType(10, 3) as "d1",
    $"id" cast StringType as "d2"
  ).coalesce(1)

  override def beforeAll(): Unit = {
    super.beforeAll()
    sparkSession.sessionState.catalog.reset()
    sparkSession.metadataHive.reset()
  }

  Seq(
    "parquet" -> ((
      "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
      "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
      "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    )),

    "org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat" -> ((
      "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
      "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
      "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    )),

    "orc" -> ((
      "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
      "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
      "org.apache.hadoop.hive.ql.io.orc.OrcSerde"
    )),

    "org.apache.spark.sql.hive.orc" -> ((
      "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
      "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
      "org.apache.hadoop.hive.ql.io.orc.OrcSerde"
    )),

    "org.apache.spark.sql.execution.datasources.orc.OrcFileFormat" -> ((
      "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
      "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
      "org.apache.hadoop.hive.ql.io.orc.OrcSerde"
    ))
  ).foreach { case (provider, (inputFormat, outputFormat, serde)) =>
    test(s"Persist non-partitioned $provider relation into metastore as managed table") {
      withTable("t") {
        withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "true") {
          testDF
            .write
            .mode(SaveMode.Overwrite)
            .format(provider)
            .saveAsTable("t")
        }

        val hiveTable = sessionState.catalog.getTableMetadata(TableIdentifier("t", Some("default")))
        assert(hiveTable.storage.inputFormat === Some(inputFormat))
        assert(hiveTable.storage.outputFormat === Some(outputFormat))
        assert(hiveTable.storage.serde === Some(serde))

        assert(hiveTable.partitionColumnNames.isEmpty)
        assert(hiveTable.tableType === CatalogTableType.MANAGED)

        val columns = hiveTable.schema
        assert(columns.map(_.name) === Seq("d1", "d2"))
        assert(columns.map(_.dataType) === Seq(DecimalType(10, 3), StringType))

        checkAnswer(table("t"), testDF)
        assert(sparkSession.metadataHive.runSqlHive("SELECT * FROM t") ===
          Seq("1.100\t1", "2.100\t2"))
      }
    }

    test(s"Persist non-partitioned $provider relation into metastore as external table") {
      withTempPath { dir =>
        withTable("t") {
          val path = dir.getCanonicalFile

          withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "true") {
            testDF
              .write
              .mode(SaveMode.Overwrite)
              .format(provider)
              .option("path", path.toString)
              .saveAsTable("t")
          }

          val hiveTable =
            sessionState.catalog.getTableMetadata(TableIdentifier("t", Some("default")))
          assert(hiveTable.storage.inputFormat === Some(inputFormat))
          assert(hiveTable.storage.outputFormat === Some(outputFormat))
          assert(hiveTable.storage.serde === Some(serde))

          assert(hiveTable.tableType === CatalogTableType.EXTERNAL)
          assert(hiveTable.storage.locationUri === Some(makeQualifiedPath(dir.getAbsolutePath)))

          val columns = hiveTable.schema
          assert(columns.map(_.name) === Seq("d1", "d2"))
          assert(columns.map(_.dataType) === Seq(DecimalType(10, 3), StringType))

          checkAnswer(table("t"), testDF)
          assert(sparkSession.metadataHive.runSqlHive("SELECT * FROM t") ===
            Seq("1.100\t1", "2.100\t2"))
        }
      }
    }

    test(s"Persist non-partitioned $provider relation into metastore as managed table using CTAS") {
      withTempPath { dir =>
        withTable("t") {
          sql(
            s"""CREATE TABLE t USING $provider
               |OPTIONS (path '${dir.toURI}')
               |AS SELECT 1 AS d1, "val_1" AS d2
             """.stripMargin)

          val hiveTable =
            sessionState.catalog.getTableMetadata(TableIdentifier("t", Some("default")))
          assert(hiveTable.storage.inputFormat === Some(inputFormat))
          assert(hiveTable.storage.outputFormat === Some(outputFormat))
          assert(hiveTable.storage.serde === Some(serde))

          assert(hiveTable.partitionColumnNames.isEmpty)
          assert(hiveTable.tableType === CatalogTableType.EXTERNAL)

          val columns = hiveTable.schema
          assert(columns.map(_.name) === Seq("d1", "d2"))
          assert(columns.map(_.dataType) === Seq(IntegerType, StringType))

          checkAnswer(table("t"), Row(1, "val_1"))
          assert(sparkSession.metadataHive.runSqlHive("SELECT * FROM t") === Seq("1\tval_1"))
        }
      }
    }

  }

  test("SPARK-27592 set the bucketed data source table SerDe correctly") {
    val provider = "parquet"
    withTable("t") {
      spark.sql(
        s"""
          |CREATE TABLE t
          |USING $provider
          |CLUSTERED BY (c1)
          |SORTED BY (c1)
          |INTO 2 BUCKETS
          |AS SELECT 1 AS c1, 2 AS c2
        """.stripMargin)

      val metadata = sessionState.catalog.getTableMetadata(TableIdentifier("t", Some("default")))

      val hiveSerDe = HiveSerDe.sourceToSerDe(provider).get
      assert(metadata.storage.serde === hiveSerDe.serde)
      assert(metadata.storage.inputFormat === hiveSerDe.inputFormat)
      assert(metadata.storage.outputFormat === hiveSerDe.outputFormat)

      // It's a bucketed table at Spark side
      assert(sql("DESC FORMATTED t").collect().containsSlice(
        Seq(Row("Num Buckets", "2", ""), Row("Bucket Columns", "[`c1`]", ""))
      ))
      checkAnswer(table("t"), Row(1, 2))

      // It's not a bucketed table at Hive side
      val hiveSide = sparkSession.metadataHive.runSqlHive("DESC FORMATTED t")
      assert(hiveSide.contains("Num Buckets:        \t-1                  \t "))
      assert(hiveSide.contains("Bucket Columns:     \t[]                  \t "))
      assert(hiveSide.contains("\tspark.sql.sources.schema.numBuckets\t2                   "))
      assert(hiveSide.contains("\tspark.sql.sources.schema.bucketCol.0\tc1                  "))
      assert(sparkSession.metadataHive.runSqlHive("SELECT * FROM t") === Seq("1\t2"))
    }
  }

  test("SPARK-27592 set the partitioned bucketed data source table SerDe correctly") {
    val provider = "parquet"
    withTable("t") {
      spark.sql(
        s"""
           |CREATE TABLE t
           |USING $provider
           |PARTITIONED BY (p)
           |CLUSTERED BY (key)
           |SORTED BY (value)
           |INTO 2 BUCKETS
           |AS SELECT key, value, cast(key % 3 as string) as p FROM src
        """.stripMargin)

      val metadata = sessionState.catalog.getTableMetadata(TableIdentifier("t", Some("default")))

      val hiveSerDe = HiveSerDe.sourceToSerDe(provider).get
      assert(metadata.storage.serde === hiveSerDe.serde)
      assert(metadata.storage.inputFormat === hiveSerDe.inputFormat)
      assert(metadata.storage.outputFormat === hiveSerDe.outputFormat)

      // It's a bucketed table at Spark side
      assert(sql("DESC FORMATTED t").collect().containsSlice(
        Seq(Row("Num Buckets", "2", ""), Row("Bucket Columns", "[`key`]", ""))
      ))
      checkAnswer(table("t").select("key", "value"), table("src"))

      // It's not a bucketed table at Hive side
      val hiveSide = sparkSession.metadataHive.runSqlHive("DESC FORMATTED t")
      assert(hiveSide.contains("Num Buckets:        \t-1                  \t "))
      assert(hiveSide.contains("Bucket Columns:     \t[]                  \t "))
      assert(hiveSide.contains("\tspark.sql.sources.schema.numBuckets\t2                   "))
      assert(hiveSide.contains("\tspark.sql.sources.schema.bucketCol.0\tkey                 "))
      assert(sparkSession.metadataHive.runSqlHive("SELECT count(*) FROM t") ===
        Seq(table("src").count().toString))
    }
  }

  test("SPARK-29869: Fix convertToLogicalRelation throws unclear AssertionError") {
    withTempPath(dir => {
      val baseDir = s"${dir.getCanonicalFile.toURI.toString}/non_partition_table"
      val partitionLikeDir = s"$baseDir/dt=20191113"
      spark.range(3).selectExpr("id").write.parquet(partitionLikeDir)
      withTable("non_partition_table") {
        withSQLConf(HiveUtils.CONVERT_METASTORE_PARQUET.key -> "true") {
          spark.sql(
            s"""
               |CREATE TABLE non_partition_table (id bigint)
               |STORED AS PARQUET LOCATION '$baseDir'
               |""".stripMargin)
          checkError(
            exception = intercept[AnalysisException](spark.table("non_partition_table")),
            condition = "_LEGACY_ERROR_TEMP_3096",
            parameters = Map(
              "resLen" -> "2",
              "relLen" -> "1",
              "key" -> "spark.sql.hive.convertMetastoreParquet",
              "ident" -> "`spark_catalog`.`default`.`non_partition_table`"))
        }
      }
    })
  }

  Seq(
    "single-pass" -> Seq(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true"),
    "tentative" -> Seq(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true"),
    "dual run" -> Seq(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
      SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_RELATION_BRIDGING_ENABLED.key -> "true")
  ).foreach { case (mode, analyzerConfs) =>
    test(s"SPARK-62872: Reading a Hive table whose conversion fails should fail in $mode mode") {
      withTempPath { dir =>
        val baseDir = s"${dir.getCanonicalFile.toURI.toString}/t"
        spark.range(3).selectExpr("id").write.parquet(s"$baseDir/dt=20191113")
        withTable("t") {
          sql(s"CREATE TABLE t (id BIGINT) STORED AS PARQUET LOCATION '$baseDir'")
          withSQLConf(analyzerConfs :+ (HiveUtils.CONVERT_METASTORE_PARQUET.key -> "true"): _*) {
            checkError(
              exception = intercept[AnalysisException](spark.table("t")),
              condition = "_LEGACY_ERROR_TEMP_3096",
              parameters = Map(
                "resLen" -> "2",
                "relLen" -> "1",
                "key" -> "spark.sql.hive.convertMetastoreParquet",
                "ident" -> "`spark_catalog`.`default`.`t`"))
          }
        }
      }
    }

    test(s"SPARK-62872: A query failing name resolution should not convert its Hive tables " +
        s"in $mode mode") {
      withTable("t1", "t2") {
        sql("CREATE TABLE t1 (id INT) STORED AS PARQUET")
        sql("CREATE TABLE t2 (id INT) STORED AS PARQUET")
        withSQLConf(analyzerConfs :+ (HiveUtils.CONVERT_METASTORE_PARQUET.key -> "true"): _*) {
          checkError(
            exception = intercept[AnalysisException](sql("SELECT id FROM t1 JOIN t2")),
            condition = "AMBIGUOUS_REFERENCE",
            parameters = Map(
              "name" -> "`id`",
              "referenceNames" -> ("[`spark_catalog`.`default`.`t1`.`id`, " +
                "`spark_catalog`.`default`.`t2`.`id`]")),
            context = ExpectedContext(fragment = "id", start = 7, stop = 8))
          val metastoreCatalog =
            spark.sessionState.catalog.asInstanceOf[HiveSessionCatalog].metastoreCatalog
          assert(metastoreCatalog.getCachedDataSourceTable(TableIdentifier("t1")) === null)
        }
      }
    }
  }

  test("SPARK-62872: Reading a partitioned Hive table without stats in single-pass mode") {
    withTable("t") {
      sql("CREATE TABLE t (id BIGINT) PARTITIONED BY (p INT) STORED AS PARQUET")
      sql("INSERT INTO t PARTITION (p = 1) SELECT 1")
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true",
        HiveUtils.CONVERT_METASTORE_PARQUET.key -> "true") {
        QueryTest.checkAnswer(spark.table("t"), Row(1, 1) :: Nil, checkToRDD = false)
      }
    }
  }

  test("SPARK-62872: Names should resolve against a Hive table before its conversion " +
      "in single-pass mode") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) STORED AS PARQUET")
      sql("INSERT INTO t SELECT 1")
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true",
        SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED.key -> "true",
        HiveUtils.CONVERT_METASTORE_PARQUET.key -> "true") {
        QueryTest.checkAnswer(
          sql("SELECT 1 AS _metadata, _metadata FROM t"), Row(1, 1) :: Nil, checkToRDD = false)
      }
    }
  }

  test("SPARK-62872: A view should read a Hive ORC table with its captured ORC " +
      "implementation in single-pass mode") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) PARTITIONED BY (p INT) STORED AS ORC")
      sql("INSERT INTO t PARTITION (p = 1) SELECT 1")
      withView("v") {
        withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
          sql("CREATE VIEW v AS SELECT * FROM t")
        }
        withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true",
          SQLConf.ORC_IMPLEMENTATION.key -> "native",
          HiveUtils.CONVERT_METASTORE_ORC.key -> "true") {
          val fileFormats = sql("SELECT * FROM t UNION ALL SELECT * FROM v")
            .queryExecution.analyzed.collect {
              case LogicalRelationWithTable(relation: HadoopFsRelation, _) =>
                relation.fileFormat.getClass
            }
          assert(fileFormats === Seq(classOf[OrcFileFormat], classOf[HiveOrcFileFormat]))
        }
      }
    }
  }

  Seq(
    "parquet" -> (
      "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
      HiveUtils.CONVERT_METASTORE_PARQUET.key),
    "orc" -> (
      "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
      HiveUtils.CONVERT_METASTORE_ORC.key)
  ).foreach { case (format, (serde, formatConvertConf)) =>
    test("SPARK-28266: convertToLogicalRelation should not interpret `path` property when " +
      s"reading Hive tables using $format file format") {
      withTempPath(dir => {
        val baseDir = dir.getAbsolutePath
        withSQLConf(formatConvertConf -> "true") {

          withTable("t1") {
            hiveClient.runSqlHive(
              s"""
                 |CREATE TABLE t1 (id bigint)
                 |ROW FORMAT SERDE '$serde'
                 |WITH SERDEPROPERTIES ('path'='someNonLocationValue')
                 |STORED AS $format LOCATION '$baseDir'
                 |""".stripMargin)

            assertResult(0) {
              spark.sql("SELECT * FROM t1").count()
            }
          }

          spark.range(3).selectExpr("id").write.format(format).save(baseDir)
          withTable("t2") {
            hiveClient.runSqlHive(
              s"""
                 |CREATE TABLE t2 (id bigint)
                 |ROW FORMAT SERDE '$serde'
                 |WITH SERDEPROPERTIES ('path'='$baseDir')
                 |STORED AS $format LOCATION '$baseDir'
                 |""".stripMargin)

            assertResult(3) {
              spark.sql("SELECT * FROM t2").count()
            }
          }
        }
      })
    }
  }

  Seq(
    "parquet" -> HiveUtils.CONVERT_METASTORE_PARQUET.key,
    "orc" -> HiveUtils.CONVERT_METASTORE_ORC.key
  ).foreach { case (format, formatConvertConf) =>
    test("SPARK-62859: Enabling convertMetastoreAsNullable should not reuse the cached " +
      s"relation of Hive tables using $format file format") {
      withTable("d") {
        // Single-pass does not yet apply Hive metastore conversion; pin to the fixed-point
        // analyzer.
        withSQLConf(
          formatConvertConf -> "true",
          HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "false",
          HiveUtils.CONVERT_INSERTING_PARTITIONED_TABLE.key -> "false",
          "hive.exec.dynamic.partition.mode" -> "nonstrict",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
          sql(s"CREATE TABLE d (a INT NOT NULL, p INT) PARTITIONED BY (p) STORED AS $format")
          sql("INSERT INTO d PARTITION (p) VALUES (NULL, 1)")
          assert(!spark.table("d").schema("a").nullable)
          withSQLConf(HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "true") {
            checkAnswer(spark.table("d"), Row(null, 1))
          }
        }
      }
    }

    test("SPARK-62859: Disabling convertMetastoreAsNullable should not reuse the cached " +
      s"relation of Hive tables using $format file format") {
      withTable("e") {
        withSQLConf(
          formatConvertConf -> "true",
          HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "true",
          HiveUtils.CONVERT_INSERTING_PARTITIONED_TABLE.key -> "true") {
          sql(s"CREATE TABLE e (a INT NOT NULL, p INT) PARTITIONED BY (p) STORED AS $format")
          assert(spark.table("e").schema("a").nullable)
          withSQLConf(HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "false") {
            val e = intercept[SparkRuntimeException] {
              sql("INSERT INTO e PARTITION (p) VALUES (NULL, 1)")
            }
            assert(e.getCondition === "NOT_NULL_ASSERT_VIOLATION")
          }
        }
      }
    }

    test("SPARK-62859: Disabling convertMetastoreAsNullable should not reuse the cached " +
      s"relation of non-partitioned Hive tables using $format file format") {
      withTable("n") {
        withSQLConf(
          formatConvertConf -> "true",
          SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true",
          HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "true",
          HiveUtils.CONVERT_INSERTING_UNPARTITIONED_TABLE.key -> "true") {
          sql(s"CREATE TABLE n (a INT NOT NULL) STORED AS $format")
          checkAnswer(spark.table("n"), Nil)
          withSQLConf(HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "false") {
            val e = intercept[SparkRuntimeException] {
              sql("INSERT INTO n VALUES (NULL)")
            }
            assert(e.getCondition === "NOT_NULL_ASSERT_VIOLATION")
          }
        }
      }
    }
  }

  test("SPARK-46934: Handle special characters in struct types") {
    withTable("t") {
      val schema =
        "a struct<" +
          "`a.a`:int," +
          "`a.b`:struct<" +
          "  `a b b`:array<string>" +
          "  ,`a b c`:map<int, string>" +
          "  ,````:int" +
          "  >" +
          ">"
      sql("CREATE TABLE t(" + schema + ")")
      assert(spark.table("t").schema === CatalystSqlParser.parseTableSchema(schema))

      // Also test views with this schema
      withView("v") {
        sql("CREATE VIEW v AS SELECT * FROM t")
        assert(spark.table("v").schema === CatalystSqlParser.parseTableSchema(schema))
      }
    }
  }

  test("SPARK-54028: Table and View with complex nested schema and ALTER operations") {
    withTable("t") {
      val schema =
          "struct_field STRUCT<" +
          "`colon:field_name`:STRING" +
          ">"
      sql("CREATE TABLE t (" + schema + ")")

      // Verify initial table schema
      assert(spark.table("t").schema === CatalystSqlParser.parseTableSchema(schema))

      withView("v") {
        sql("CREATE VIEW v AS SELECT `struct_field` FROM t")

        // Verify view schema matches the original schema
        val expectedViewSchema = CatalystSqlParser.parseTableSchema(schema)
        assert(spark.table("v").schema === expectedViewSchema)

        // Add new column to table
        sql("ALTER TABLE t ADD COLUMN (field_1 INT)")

        // Update schema string to include new column
        val updatedSchema = schema + ",field_1 INT"

        // Verify table schema after ALTER
        assert(spark.table("t").schema === CatalystSqlParser.parseTableSchema(updatedSchema))

        // Alter view to include new column
        sql("ALTER VIEW v AS " +
          "SELECT `struct_field`,`field_1` FROM t")

        // Verify view schema after ALTER
        assert(spark.table("v").schema === CatalystSqlParser.parseTableSchema(updatedSchema))
      }
    }
  }

  test("SPARK-46934: Handle special characters in struct types with CTAS") {
    withTable("t") {
      val schema = "`a.b` struct<`a.b.b`:array<string>, `a b c`:map<int, string>>"
      sql("CREATE TABLE t AS " +
        "SELECT named_struct('a.b.b', array('a'), 'a b c', map(1, 'a')) AS `a.b`")
      assert(spark.table("t").schema === CatalystSqlParser.parseTableSchema(schema))
    }
  }

  test("SPARK-46934: Handle special characters in struct types with hive DDL") {
    withTable("t") {
      val schema =
        "a struct<" +
          "`a.a`:int," +
          "`a.b`:struct<" +
          "  `a.b.b`:array<string>," +
          "  `a b c`:map<int, string>" +
          "  >" +
          ">"
      sparkSession.metadataHive.runSqlHive(s"CREATE TABLE t($schema)")
      assert(spark.table("t").schema === CatalystSqlParser.parseTableSchema(schema))
    }
  }

  test("SPARK-55645: Read/write Serde Name to/from an external table") {
    withTable("t") {
      sql("CREATE TABLE t (d1 DECIMAL(10,3), d2 STRING) STORED AS TEXTFILE")

      val hiveTable =
        sessionState.catalog.getTableMetadata(TableIdentifier("t", Some("default")))
      val updated =
        hiveTable.copy(storage = hiveTable.storage.copy(serdeName = Some("testSerdeName")))
      sessionState.catalog.alterTable(updated)
      val tableWithSerdeName =
        sessionState.catalog.getTableMetadata(TableIdentifier("t", Some("default")))
      assert(tableWithSerdeName.storage.serdeName === Some("testSerdeName"))
    }
  }

  test("SPARK-55645: serdeName should be None for tables without an explicit serde name") {
    withTable("t") {
      sql("CREATE TABLE t (d1 DECIMAL(10,3), d2 STRING) STORED AS TEXTFILE")

      val hiveTable =
        sessionState.catalog.getTableMetadata(TableIdentifier("t", Some("default")))
      // Hive Metastore returns "" for tables without an explicit serde name.
      // This should be mapped to None, not Some("").
      assert(hiveTable.storage.serdeName === None)
    }
  }

  Seq(
    "parquet" -> HiveUtils.CONVERT_METASTORE_PARQUET.key,
    "orc" -> HiveUtils.CONVERT_METASTORE_ORC.key
  ).foreach { case (format, formatConvertConf) =>
    test("SPARK-62790: convertMetastoreAsNullable should make partition columns nullable " +
      s"for Hive tables using $format file format") {
      withTable("t") {
        // Single-pass does not yet apply Hive metastore conversion; pin to the fixed-point
        // analyzer.
        withSQLConf(
          formatConvertConf -> "true",
          HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "false",
          HiveUtils.CONVERT_INSERTING_PARTITIONED_TABLE.key -> "false",
          "hive.exec.dynamic.partition.mode" -> "nonstrict",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
          sql(s"CREATE TABLE t (a INT, p INT NOT NULL) PARTITIONED BY (p) STORED AS $format")
          sql("INSERT INTO t PARTITION (p) VALUES (1, NULL), (2, 2)")
          assert(!spark.table("t").schema("p").nullable)
          withSQLConf(HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "true") {
            checkAnswer(spark.table("t"), Seq(Row(1, null), Row(2, 2)))
            checkAnswer(sql("SELECT count(*) FROM t WHERE p IS NULL"), Row(1))
            withSQLConf(HiveUtils.CONVERT_INSERTING_PARTITIONED_TABLE.key -> "true") {
              sql("INSERT INTO t PARTITION (p) VALUES (3, NULL)")
            }
            checkAnswer(sql("SELECT count(*) FROM t WHERE p IS NULL"), Row(2))
          }
        }
      }
    }
  }

  Seq(
    ("parquet", HiveUtils.CONVERT_METASTORE_PARQUET, SQLConf.PARQUET_VECTORIZED_READER_ENABLED),
    ("orc", HiveUtils.CONVERT_METASTORE_ORC, SQLConf.ORC_VECTORIZED_READER_ENABLED)
  ).foreach { case (format, convertConf, vectorizedReaderConf) =>
    test("SPARK-62913: Read and write partitioned Hive tables with nested NOT NULL fields " +
      s"using $format file format") {
      withTempDir { dir =>
        withTable("t") {
          withSQLConf(
            convertConf.key -> "true",
            vectorizedReaderConf.key -> "false",
            HiveUtils.CONVERT_METASTORE_AS_NULLABLE.key -> "false",
            HiveUtils.CONVERT_INSERTING_PARTITIONED_TABLE.key -> "true") {
            sql("CREATE TABLE t (s STRUCT<x: INT NOT NULL>, p INT) PARTITIONED BY (p) " +
              s"STORED AS $format LOCATION '${dir.getCanonicalPath}'")
            sql("INSERT INTO t PARTITION (p = 1) SELECT named_struct('x', 1)")
            sql("SELECT named_struct('x', CAST(NULL AS INT)) AS s")
              .write.format(format).save(s"${dir.getCanonicalPath}/p=2")
            sql("ALTER TABLE t ADD PARTITION (p = 2)")
            checkAnswer(spark.table("t"), Seq(Row(Row(1), 1), Row(Row(null), 2)))
          }
        }
      }
    }
  }

  test("SPARK-62913: The conversion error of Hive ORC tables should name convertMetastoreOrc") {
    withTempPath { dir =>
      val baseDir = s"${dir.getCanonicalFile.toURI.toString}/t"
      spark.range(3).selectExpr("id").write.orc(s"$baseDir/dt=20191113")
      withTable("t") {
        withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> "true") {
          sql(s"CREATE TABLE t (id BIGINT) STORED AS ORC LOCATION '$baseDir'")
          checkError(
            exception = intercept[AnalysisException](spark.table("t")),
            condition = "_LEGACY_ERROR_TEMP_3096",
            parameters = Map(
              "resLen" -> "2",
              "relLen" -> "1",
              "key" -> "spark.sql.hive.convertMetastoreOrc",
              "ident" -> "`spark_catalog`.`default`.`t`"))
        }
      }
    }
  }
}
