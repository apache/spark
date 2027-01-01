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

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, Row, SqlObjectTableSuiteBase}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.util.ObjectTypeEncoding
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, IntegerType, MetadataBuilder, PythonUserDefinedType, SqlObjectType, StructField, StructType, TimestampNTZType}

/** Tests for OBJECT columns of data source tables in the Hive metastore. */
class HiveSqlObjectTableSuite extends SqlObjectTableSuiteBase with TestHiveSingleton {

  private def catalog: HiveExternalCatalog =
    spark.sharedState.externalCatalog.unwrapped.asInstanceOf[HiveExternalCatalog]

  private def storedSchema(table: String): StructType = {
    val properties = catalog.getRawTable("default", table).properties
    val json = CatalogTable.readLargeTableProp(properties, HiveExternalCatalog.DATASOURCE_SCHEMA)
    DataType.fromJson(json.get).asInstanceOf[StructType]
  }

  test("SPARK-63483: the metastore stores an OBJECT as a STRUCT") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (id INT, o OBJECT<a INT>, l ARRAY<OBJECT<a INT>>) USING parquet")
        // Spark versions without the OBJECT type read these types and ignore the metadata.
        val stored = storedSchema("t")
        val struct = new StructType().add("a", IntegerType)
        assert(stored.map(_.dataType) === Seq(IntegerType, struct, ArrayType(struct)))
        assert(stored.map(_.metadata.contains(ObjectTypeEncoding.OBJECTS_METADATA_KEY)) ===
          Seq(false, true, true))
      }
    }
  }

  test("SPARK-63483: the error for invalid OBJECT metadata names the table") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (o OBJECT<a INT>) USING parquet")
        val table = catalog.getRawTable("default", "t")
        val key = HiveExternalCatalog.DATASOURCE_SCHEMA
        val json = CatalogTable.readLargeTableProp(table.properties, key).get
        val changed = json.replace(""""__OBJECTS":[""]""", """"__OBJECTS":["element"]""")
        assert(changed != json)
        def withSchema(json: String): CatalogTable = table.copy(
          properties = table.properties.filterNot(_._1.startsWith(key)) + (key -> json))
        catalog.client.alterTable(withSchema(changed))
        try {
          spark.sessionState.catalog.invalidateAllCachedTables()
          val e = intercept[AnalysisException](sql("SELECT * FROM t").collect())
          checkError(
            exception = e,
            condition = "INVALID_OBJECT_TYPE_METADATA.UNRESOLVED_PATH",
            parameters = Map(
              "columnName" -> "`default`.`t`.`o`",
              "metadataKey" -> "__OBJECTS",
              "path" -> "\"element\"",
              "dataType" -> "\"STRUCT<a: INT>\""))
        } finally {
          catalog.client.alterTable(withSchema(json))
        }
      }
    }
  }

  test("SPARK-63487: a column of a Hive SerDe table cannot become an OBJECT") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (id INT, s STRUCT<a: INT>) STORED AS PARQUET")
        val e = intercept[AnalysisException] {
          sql("ALTER TABLE t ALTER COLUMN s TYPE OBJECT<a INT>")
        }
        assert(e.getCondition === "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
        assert(spark.table("t").schema("s").dataType === new StructType().add("a", IntegerType))
      }
    }
  }

  test("SPARK-63487: a comment change of a Hive SerDe table doesn't check the other columns") {
    val avroSchema = """{"type": "record", "name": "r", "fields": [{"name": "id", "type": "int"},
      |{"name": "l", "type": {"type": "array", "items": "string"}}]}""".stripMargin
    withTable("t") {
      sql(
        s"""CREATE TABLE t (id INT, l ARRAY<TIMESTAMP>)
          |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'
          |WITH SERDEPROPERTIES ('respectSparkSchema' = 'true')
          |STORED AS
          |  INPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat'
          |  OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat'
          |TBLPROPERTIES ('avro.schema.literal' = '$avroSchema')
          |""".stripMargin)
      // Older Spark versions could create such a table with a TIMESTAMP_NTZ.
      val table = catalog.getRawTable("default", "t")
      val key = HiveExternalCatalog.DATASOURCE_SCHEMA
      val json = CatalogTable.readLargeTableProp(table.properties, key).get
      val changed = json.replace("\"timestamp\"", "\"timestamp_ntz\"")
      assert(changed != json)
      catalog.client.alterTable(table.copy(
        properties = table.properties.filterNot(_._1.startsWith(key)) + (key -> changed)))
      spark.sessionState.catalog.invalidateAllCachedTables()
      assert(spark.table("t").schema("l").dataType === ArrayType(TimestampNTZType))
      sql("ALTER TABLE t ALTER COLUMN id COMMENT 'the id'")
      assert(spark.table("t").schema("id").getComment() === Some("the id"))
    }
  }

  test("SPARK-63483: ALTER TABLE keeps the OBJECT columns, also in a long schema") {
    withTable("t", "t2") {
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
        // The comment makes the stored schema so long that it is split into several properties.
        sql("CREATE TABLE t (id INT, l ARRAY<OBJECT<k INT, c CHAR(3)>> " +
          s"COMMENT '${"x" * 5000}') USING parquet")
        assert(catalog.getRawTable("default", "t").properties
          .contains(s"${HiveExternalCatalog.DATASOURCE_SCHEMA}.numParts"))
        sql("INSERT INTO t VALUES (1, array(object('k', 7, 'c', 'x')))")
        sql("ALTER TABLE t ADD COLUMNS (n INT)")
        sql("ALTER TABLE t ALTER COLUMN id COMMENT 'the id'")
        sql("ALTER TABLE t SET TBLPROPERTIES ('p' = 'q')")
        sql("ALTER TABLE t RENAME TO t2")
        sql("ANALYZE TABLE t2 COMPUTE STATISTICS")
      }
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
        val types = sql("DESCRIBE TABLE t2").collect().map(r => r.getString(0) -> r.getString(1))
        assert(types.toMap.apply("l") === "array<object<k:int,c:char(3)>>")
        checkAnswer(sql("SELECT * FROM t2"), Row(1, Seq(Row(7, "x  ")), null))
      }
    }
  }

  test("SPARK-63483: Hive SerDe tables reject OBJECT") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        Seq("OBJECT<a: INT>", "ARRAY<OBJECT<a: INT>>", "STRUCT<s: OBJECT<a: INT>>").foreach { t =>
          Seq("PARQUET", "ORC", "TEXTFILE").foreach { format =>
            checkError(
              exception = intercept[AnalysisException] {
                sql(s"CREATE TABLE t (o $t) STORED AS $format")
              },
              condition = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
              parameters = Map(
                "columnName" -> "`o`", "columnType" -> s""""$t"""", "format" -> "Hive"))
          }
        }
        val e = intercept[AnalysisException] {
          sql("CREATE TABLE t STORED AS PARQUET AS SELECT object('a', 1) AS o")
        }
        assert(e.getCondition === "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
        withTempDir { dir =>
          def insert(format: String): Unit =
            sql(s"INSERT OVERWRITE LOCAL DIRECTORY '${dir.toURI}' STORED AS $format " +
              "SELECT object('a', 1) AS o")
          def checkRejected(format: String): Unit = {
            // The command wraps each error.
            intercept[SparkException](insert(format)).getCause match {
              case e: AnalysisException =>
                assert(e.getCondition === "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
              case e => fail(e)
            }
          }
          checkRejected("TEXTFILE")
          withSQLConf(HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "false") {
            checkRejected("ORC")
          }
          // With these conversions, the ORC data source writes the files, and it supports OBJECT.
          withSQLConf(
              HiveUtils.CONVERT_METASTORE_INSERT_DIR.key -> "true",
              HiveUtils.CONVERT_METASTORE_ORC.key -> "true") {
            insert("ORC")
            checkAnswer(spark.read.orc(dir.getCanonicalPath).select("o.a"), Row(1))
          }
        }
      }
    }
  }

  test("SPARK-63483: Hive SerDe tables reject a UDT that is stored as an OBJECT") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        val fields = Array(StructField("a", IntegerType))
        def create(storage: DataType): Unit = {
          val udt = new PythonUserDefinedType(storage, "example.Obj", "x")
          spark.catalog.createTable(
            "t", "hive", new StructType().add("u", udt), Map("fileFormat" -> "parquet"))
        }
        Seq(SqlObjectType(fields), ArrayType(SqlObjectType(fields))).foreach { storage =>
          val e = intercept[AnalysisException](create(storage))
          assert(e.getCondition === "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
          assert(e.getMessageParameters.get("columnName") === "`u`")
          assert(e.getMessageParameters.get("format") === "Hive")
          assert(!spark.catalog.tableExists("t"))
        }
        create(StructType(fields))
        assert(spark.catalog.tableExists("t"))
      }
    }
  }

  test("SPARK-63483: a Hive SerDe table with copied OBJECT markers has STRUCT columns") {
    val key = HiveExternalCatalog.DATASOURCE_SCHEMA
    // The second path does not fit the type.
    Seq("", "element").foreach { path =>
      withTable("t", "t2") {
        sql("CREATE TABLE t (Id INT, Obj STRUCT<A: INT>) STORED AS PARQUET")
        sql("INSERT INTO t VALUES (1, named_struct('A', 2))")
        val expected = spark.table("t").schema
        assert(expected.map(_.name) === Seq("Id", "Obj"))
        // What a Spark version without the OBJECT type stores for a CREATE TABLE AS SELECT.
        val marked = StructType(storedSchema("t").map {
          case f if f.name == "Obj" =>
            f.copy(metadata = new MetadataBuilder().withMetadata(f.metadata)
              .putStringArray(ObjectTypeEncoding.OBJECTS_METADATA_KEY, Array(path)).build())
          case f => f
        })
        val table = catalog.getRawTable("default", "t")
        catalog.client.alterTable(table.copy(
          properties = table.properties.filterNot(_._1.startsWith(key)) + (key -> marked.json)))
        spark.sessionState.catalog.invalidateAllCachedTables()
        assert(storedSchema("t") === marked)
        val loaded = catalog.getTable("default", "t")
        assert(loaded.schema === expected)
        assert(loaded.schemaPreservesCase)
        assert(spark.table("t").schema === expected)
        checkAnswer(sql("SELECT Id, Obj.A FROM t"), Row(1, 2))
        // The marker is not copied again.
        sql("CREATE TABLE t2 USING parquet AS SELECT * FROM t")
        assert(spark.table("t2").schema.apply("Obj").dataType ===
          new StructType().add("A", IntegerType))
      }
    }
  }

  test("SPARK-63483: OBJECT columns with the Hive implementation of ORC") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
      withTable("t") {
        sql("CREATE TABLE t (id INT, o OBJECT<a INT, n OBJECT<b STRING>>, " +
          "l ARRAY<OBJECT<k INT>>) USING orc")
        sql("INSERT INTO t VALUES " +
          "(1, object('a', 1, 'n', object('b', 'x')), array(object('k', 2), NULL)), " +
          "(2, NULL, NULL)")
        checkAnswer(
          sql("SELECT * FROM t"),
          Seq(Row(1, Row(1, Row("x")), Seq(Row(2), null)), Row(2, null, null)))
        checkAnswer(sql("SELECT o.n.b FROM t WHERE o.a = 1"), Row("x"))
      }
    }
  }
}
