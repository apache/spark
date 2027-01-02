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

import java.util

import scala.collection.mutable
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.{InternalRow, ProjectingInternalRow}
import org.apache.spark.sql.catalyst.analysis.NamedRelation
import org.apache.spark.sql.catalyst.expressions.{DynamicPruningExpression, Expression, InSet, NamedExpression}
import org.apache.spark.sql.catalyst.plans.logical.{ReplaceData, WriteDelta}
import org.apache.spark.sql.catalyst.util.ObjectTypeEncoding
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.catalog.constraints.{Check, Constraint}
import org.apache.spark.sql.connector.distributions.Distribution
import org.apache.spark.sql.connector.expressions.{Cast => V2Cast, Expression => V2Expression, FieldReference, LiteralValue, NamedReference, SortOrder, Transform, VariantGet => V2VariantGet}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{InputPartition, Scan, ScanBuilder, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters, SupportsPushDownVariantExtractions, SupportsRuntimeV2Filtering, V1Scan, VariantExtraction}
import org.apache.spark.sql.connector.read.streaming.{ContinuousPartitionReaderFactory, ContinuousStream, Offset, PartitionOffset}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, RowLevelOperation, RowLevelOperationBuilder, RowLevelOperationInfo, RowLevelOperationTable, SupportsOverwriteV2, SupportsTruncate, V1Write, Write, WriteBuilder}
import org.apache.spark.sql.execution.{InSubqueryExec, LocalTableScanExec, SubqueryExec}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation, PushDownUtils, V2Writes}
import org.apache.spark.sql.execution.streaming.runtime.{LongOffset, MemoryStream}
import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig
import org.apache.spark.sql.sources.{BaseRelation, InsertableRelation, TableScan}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/** OBJECT columns of tables in DSv2 catalogs, with and without support for the type. */
class SqlObjectV2CatalogSuite extends SharedSparkSession {
  import testImplicits._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.OBJECT_TYPE_ENABLED.key, "true")
    .set("spark.sql.catalog.structcat", classOf[StructOnlyCatalog].getName)
    .set("spark.sql.catalog.objectcat", classOf[ObjectCatalog].getName)
    .set("spark.sql.catalog.stagingcat", classOf[StructOnlyStagingCatalog].getName)
    .set("spark.sql.catalog.objectstagingcat", classOf[ObjectStagingCatalog].getName)
    .set("spark.sql.catalog.filtercat", classOf[StructOnlyV2FilterCatalog].getName)
    .set("spark.sql.catalog.objectfiltercat", classOf[ObjectV2FilterCatalog].getName)
    .set("spark.sql.catalog.joincat", classOf[InMemoryTableWithJoinAndSampleCatalog].getName)
    .set("spark.sql.catalog.objectjoincat", classOf[ObjectJoinCatalog].getName)
    .set("spark.sql.catalog.dropcat", classOf[MetadataDroppingCatalog].getName)
    .set("spark.sql.catalog.v1cat", classOf[V1StructOnlyCatalog].getName)
    .set("spark.sql.catalog.objectv1cat", classOf[V1ObjectCatalog].getName)
    .set("spark.sql.catalog.relationcat", classOf[InMemoryRelationCatalog].getName)
    .set("spark.sql.catalog.objectrelationcat", classOf[ObjectRelationCatalog].getName)
    .set("spark.sql.catalog.rowcat", classOf[InMemoryRowLevelOperationTableCatalog].getName)
    .set("spark.sql.catalog.objectrowcat", classOf[ObjectRowLevelCatalog].getName)

  private def columnTypes(table: String): Map[String, String] =
    sql(s"DESCRIBE TABLE $table").collect().map(r => r.getString(0) -> r.getString(1)).toMap

  /** The columns as the catalog has them. */
  private def storedColumns(catalog: String, table: String): Map[String, Column] =
    spark.sessionState.catalogManager.catalog(catalog).asInstanceOf[TableCatalog]
      .loadTable(Identifier.of(Array("ns"), table)).columns().map(c => c.name -> c).toMap

  private def pushDowns(catalog: String): PushDowns =
    spark.sessionState.catalogManager.catalog(catalog).asInstanceOf[V2FilterCatalog].pushDowns

  private def scanRelations(df: DataFrame): Seq[DataSourceV2ScanRelation] =
    df.queryExecution.optimizedPlan.collect { case r: DataSourceV2ScanRelation => r }

  private def hasObject(dataType: DataType): Boolean =
    dataType.existsRecursively(_.isInstanceOf[SqlObjectType])

  private val columns = "id INT, o OBJECT<a INT, B STRING, n OBJECT<x INT, y STRUCT<z: INT>>>, " +
    "l ARRAY<OBJECT<k INT>>, m MAP<STRING, OBJECT<v INT>>, s STRUCT<`p.q`: OBJECT<`r s` INT>>"

  private val describedTypes = Map(
    "id" -> "int",
    "o" -> "object<a:int,B:string,n:object<x:int,y:struct<z:int>>>",
    "l" -> "array<object<k:int>>",
    "m" -> "map<string,object<v:int>>",
    "s" -> "struct<p.q:object<r s:int>>")

  private val rows = Seq(
    Row(1, Row(1, "b", Row(5, Row(6))), Seq(Row(7), null), Map("p" -> Row(8)), Row(Row(9))),
    Row(2, null, null, null, null))

  private def insertRows(table: String): Unit = {
    sql(s"""INSERT INTO $table VALUES
           |  (1, object('a', 1, 'B', 'b', 'n', object('x', 5, 'y', named_struct('z', 6))),
           |   array(object('k', 7), NULL), map('p', object('v', 8)),
           |   named_struct('p.q', object('r s', 9)))""".stripMargin)
    sql(s"INSERT INTO $table (id) VALUES (2)")
  }

  Seq("structcat", "objectcat").foreach { catalog =>
    test(s"SPARK-63486: OBJECT columns of tables in $catalog") {
      val (t, t2) = (s"$catalog.ns.t", s"$catalog.ns.t2")
      withTable(t, t2) {
        sql(s"CREATE TABLE $t ($columns) USING foo")
        insertRows(t)
        checkAnswer(sql(s"SELECT * FROM $t"), rows)
        assert(columnTypes(t) === describedTypes)
        assert(spark.catalog.listColumns(t).collect().map(c => c.name -> c.dataType).toMap ===
          describedTypes)
        assert(sql(s"SHOW CREATE TABLE $t").head().getString(0)
          .contains("l ARRAY<OBJECT<k: INT>>"))
        val schema = spark.table(t).schema
        assert(schema("l").dataType ===
          ArrayType(SqlObjectType(Array(StructField("k", IntegerType)))))
        assert(schema.forall(_.metadata.json == "{}"))
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false") {
          checkAnswer(sql(s"SELECT o.a, l FROM $t"), rows.map(r =>
            Row(if (r.isNullAt(1)) null else r.getStruct(1).get(0), r.get(2))))
        }
        checkAnswer(
          sql(s"SELECT o.a, o.n.y.z, l[0].k, m['p'].v, s.`p.q`.`r s` FROM $t WHERE o.n.x = 5"),
          Row(1, 6, 7, 8, 9))
        checkAnswer(sql(s"SELECT o.n FROM $t WHERE id = 1"), Row(Row(5, Row(6))))
        checkAnswer(sql(s"SELECT id FROM $t WHERE o IS NULL"), Row(2))
        checkAnswer(
          sql(s"SELECT id FROM $t WHERE s = named_struct('p.q', object('r s', 9))"), Row(1))
        checkAnswer(sql(s"SELECT id FROM $t WHERE l[0] = object('k', 7)"), Row(1))

        sql(s"CREATE TABLE $t2 USING foo AS SELECT * FROM $t")
        checkAnswer(sql(s"SELECT * FROM $t2"), rows)
        assert(columnTypes(t2) === describedTypes)
        sql(s"INSERT OVERWRITE $t2 SELECT * FROM $t WHERE id = 2")
        checkAnswer(sql(s"SELECT * FROM $t2"), rows.last)
        sql(s"CREATE OR REPLACE TABLE $t2 USING foo AS SELECT l[0] AS e, o.n FROM $t WHERE id = 1")
        checkAnswer(sql(s"SELECT * FROM $t2"), Row(Row(7), Row(5, Row(6))))
        assert(columnTypes(t2) ===
          Map("e" -> "object<k:int>", "n" -> "object<x:int,y:struct<z:int>>"))
        sql(s"REPLACE TABLE $t2 (o OBJECT<c INT>) USING foo")
        assert(columnTypes(t2) === Map("o" -> "object<c:int>"))
      }
    }

    test(s"SPARK-63486: writes to an OBJECT column in $catalog use the OBJECT rules") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT, b STRING>) USING foo")
        sql(s"INSERT INTO $t (o, id) VALUES (object('a', 1S, 'b', NULL), 1)")
        spark.range(2, 3).selectExpr("CAST(id AS INT) AS id", "object('a', 2, 'b', 'x') AS o")
          .writeTo(t).append()
        checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, Row(1, null)), Row(2, Row(2, "x"))))
        // A STRUCT target would match the attributes by position.
        intercept[AnalysisException](sql(s"INSERT INTO $t VALUES (2, object('c', 1, 'd', 'x'))"))
      }
    }

    test(s"SPARK-63486: DEFAULT of an OBJECT column in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, " +
          "o OBJECT<a INT, b STRING> DEFAULT object('a', 1, 'b', 'x')) USING foo")
        sql(s"INSERT INTO $t (id) VALUES (1)")
        sql(s"INSERT INTO $t VALUES (2, DEFAULT)")
        checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, Row(1, "x")), Row(2, Row(1, "x"))))
        assert(columnTypes(t)("o") === "object<a:int,b:string>")
      }
    }

    test(s"SPARK-63486: constants keep the time zone of the DDL in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        val ts = "TIMESTAMP'2020-01-01 00:00:00'"
        // Only an ANSI cast to a STRING has a V2 expression.
        withSQLConf(
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          sql(s"""CREATE TABLE $t (
                 |  id INT,
                 |  o OBJECT<t TIMESTAMP> DEFAULT object('t', $ts),
                 |  n OBJECT<p OBJECT<t TIMESTAMP>> DEFAULT object('P', object('T', $ts)),
                 |  s STRING DEFAULT CAST(object('t', $ts) AS STRING),
                 |  c OBJECT<t TIMESTAMP>,
                 |  h OBJECT<c CHAR(3), t TIMESTAMP> DEFAULT object('c', 'a', 't', $ts),
                 |  r STRUCT<t: TIMESTAMP> DEFAULT named_struct('t', $ts),
                 |  g OBJECT<t TIMESTAMP> GENERATED ALWAYS AS (object('t', $ts)),
                 |  CONSTRAINT k CHECK (
                 |    id = 1 OR CAST(c AS STRING) <> CAST(object('t', $ts) AS STRING))) USING foo
                 |""".stripMargin)
        }
        withSQLConf(
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          sql(s"INSERT INTO $t (id) VALUES (1)")
          checkAnswer(
            sql(s"SELECT o.t = r.t, n.p.t = r.t, s = CAST(r AS STRING), h.t = r.t, g.t = r.t, " +
              s"h.c, c, CAST(r AS STRING) FROM $t"),
            Row(true, true, true, true, true, "a  ", null, "{2020-01-01 08:00:00}"))
          val e = intercept[Exception] {
            sql(s"INSERT INTO $t (id, c) VALUES (2, object('t', TIMESTAMP'2020-01-01 08:00:00'))")
          }
          assert(e.getMessage.contains("CHECK_CONSTRAINT_VIOLATION"))
        }
      }
    }

    test(s"SPARK-63486: generated columns with an OBJECT in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"""CREATE TABLE $t (
               |  id INT,
               |  c OBJECT<x CHAR(3)>,
               |  k OBJECT<a INT> GENERATED ALWAYS AS (object('a', 1)),
               |  g OBJECT<a INT> GENERATED ALWAYS AS (object('a', id)),
               |  l ARRAY<OBJECT<a INT>> GENERATED ALWAYS AS (array(object('a', id))),
               |  s STRING GENERATED ALWAYS AS (CAST(object('a', 1) AS STRING)),
               |  b BOOLEAN GENERATED ALWAYS AS (c.x = 'a  '),
               |  CONSTRAINT k CHECK (c.x <> 'c  ')) USING foo
               |""".stripMargin)
        sql(s"INSERT INTO $t (id, c) VALUES (1, object('x', 'a'))")
        sql(s"INSERT INTO $t VALUES (2, object('x', 'b'), object('a', 1), object('a', 2), " +
          "array(object('a', 2)), '{1}', false)")
        checkAnswer(sql(s"SELECT * FROM $t"), Seq(
          Row(1, Row("a  "), Row(1), Row(1), Seq(Row(1)), "{1}", true),
          Row(2, Row("b  "), Row(1), Row(2), Seq(Row(2)), "{1}", false)))
        Seq("k" -> "object('a', 2)", "g" -> "object('a', 1)", "l" -> "array(object('a', 1))")
          .foreach { case (column, value) =>
            val e = intercept[Exception] {
              sql(s"INSERT INTO $t (id, c, $column) VALUES (3, NULL, $value)")
            }
            assert(e.getMessage.contains("CHECK_CONSTRAINT_VIOLATION"), column)
          }
        val e = intercept[Exception](sql(s"INSERT INTO $t (id, c) VALUES (3, object('x', 'c'))"))
        assert(e.getMessage.contains("CHECK_CONSTRAINT_VIOLATION"))
      }
    }

    test(s"SPARK-63486: CHAR and VARCHAR attributes in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (o OBJECT<c CHAR(3), v VARCHAR(2)>) USING foo")
        sql(s"INSERT INTO $t VALUES (object('c', 'a', 'v', 'b'))")
        checkAnswer(sql(s"SELECT o FROM $t"), Row(Row("a  ", "b")))
        checkAnswer(sql(s"SELECT o.c FROM $t WHERE o.c = 'a  '"), Row("a  "))
        assert(columnTypes(t)("o") === "object<c:char(3),v:varchar(2)>")
        intercept[Exception](sql(s"INSERT INTO $t VALUES (object('c', 'abcd', 'v', 'b'))"))
      }
    }

    test(s"SPARK-63486: streaming write and read of a table in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT, b STRING>) USING foo")
        withTempDir { dir =>
          val input = MemoryStream[Int]
          val query = input.toDF().selectExpr("value AS id", "object('a', value, 'b', 'x') AS o")
            .writeStream.option("checkpointLocation", dir.getCanonicalPath).toTable(t)
          try {
            input.addData(1, 2)
            query.processAllAvailable()
          } finally {
            query.stop()
          }
        }
        val written = Seq(Row(1, Row(1, "x")), Row(2, Row(2, "x")))
        checkAnswer(sql(s"SELECT * FROM $t"), written)

        val source = spark.readStream.table(t)
        assert(source.schema("o").dataType.isInstanceOf[SqlObjectType])
        val query = source.where("o = object('a', id, 'b', 'x')").select($"o", $"o.a")
          .writeStream.format("memory").queryName("object_stream").start()
        try {
          query.processAllAvailable()
          checkAnswer(
            spark.table("object_stream"), Seq(Row(Row(1, "x"), 1), Row(Row(2, "x"), 2)))
        } finally {
          query.stop()
          spark.catalog.dropTempView("object_stream")
        }
      }
    }
  }

  Seq("stagingcat", "objectstagingcat").foreach { catalog =>
    test(s"SPARK-63486: CTAS and RTAS in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t USING foo AS SELECT 1 AS id, object('a', 1) AS o")
        checkAnswer(sql(s"SELECT * FROM $t"), Row(1, Row(1)))
        assert(columnTypes(t) === Map("id" -> "int", "o" -> "object<a:int>"))
        sql(s"REPLACE TABLE $t USING foo AS SELECT array(object('b', 2)) AS l")
        checkAnswer(sql(s"SELECT * FROM $t"), Row(Seq(Row(2))))
        assert(columnTypes(t) === Map("l" -> "array<object<b:int>>"))
        sql(s"CREATE OR REPLACE TABLE $t USING foo AS SELECT object('c', 3) AS o")
        checkAnswer(sql(s"SELECT * FROM $t"), Row(Row(3)))
        assert(columnTypes(t) === Map("o" -> "object<c:int>"))
        sql(s"REPLACE TABLE $t (o OBJECT<d INT>) USING foo")
        assert(columnTypes(t) === Map("o" -> "object<d:int>"))
        sql(s"CREATE OR REPLACE TABLE $t (l ARRAY<OBJECT<e INT>>) USING foo")
        assert(columnTypes(t) === Map("l" -> "array<object<e:int>>"))
      }
    }
  }

  test("SPARK-63486: DESCRIBE EXTENDED and SHOW TABLE EXTENDED") {
    val t = "structcat.ns.t"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT> DEFAULT object('a', 1)) USING foo")
      val defaults = sql(s"DESCRIBE TABLE EXTENDED $t").collect()
        .dropWhile(_.getString(0) != "# Column Default Values").tail
      assert(defaults.head === Row("o", "object<a:int>", "object('a', 1)"))
      val info = sql("SHOW TABLE EXTENDED IN structcat.ns LIKE 't'").head().getString(3)
      assert(info.contains(" |-- o: object (nullable = true)"), info)
    }
  }

  Seq("structcat", "objectcat").foreach { catalog =>
    test(s"SPARK-63486: writes in continuous mode in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT>) USING foo")
        withTempDir { dir =>
          val query = spark.readStream.format("rate").option("numPartitions", 1)
            .option("rowsPerSecond", 100).load()
            .selectExpr("CAST(value AS INT) AS id", "object('a', CAST(value AS INT)) AS o")
            .writeStream.option("checkpointLocation", dir.getCanonicalPath)
            .trigger(Trigger.Continuous("100 milliseconds")).toTable(t)
          try {
            eventually(timeout(60.seconds)) {
              query.exception.foreach(throw _)
              checkAnswer(sql(s"SELECT o, o.a FROM $t WHERE id = 1"), Row(Row(1), 1))
            }
          } finally {
            query.stop()
          }
        }
      }
    }

    test(s"SPARK-63486: streaming reads with column pruning in $catalog") {
      val t = s"$catalog.ns.t"
      withSQLConf(SQLConf.STREAMING_V2_COLUMN_PRUNING_ENABLED.key -> "true") {
        withTable(t) {
          sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT>, i INT) USING foo " +
            s"TBLPROPERTIES ('${InMemoryBaseTable.STREAMING_COLUMN_PRUNING}' = 'true')")
          sql(s"INSERT INTO $t VALUES (1, object('a', 2), 3)")
          val readSchemas = spark.sessionState.catalogManager.catalog(catalog)
            .asInstanceOf[CheckingCatalog].readSchemas
          readSchemas.clear()
          val query = spark.readStream.table(t).select("o")
            .writeStream.format("memory").queryName("object_stream").start()
          try {
            query.processAllAvailable()
            checkAnswer(spark.table("object_stream"), Row(Row(2)))
          } finally {
            query.stop()
            spark.catalog.dropTempView("object_stream")
          }
          // The stream did not fall back to a scan of all the columns.
          assert(readSchemas.map(_.fieldNames.toSeq).toSet === Set(Seq("o")))
        }
      }
    }
  }

  test("SPARK-63486: a table that accepts any schema") {
    val t = "structcat.ns.t"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT) USING foo TBLPROPERTIES ('accept-any-schema' = 'true')")
      val catalog = spark.sessionState.catalogManager.catalog("structcat")
        .asInstanceOf[StructOnlyCatalog]
      def check(write: => Unit): Unit = {
        catalog.writeSchemas.clear()
        write
        assert(catalog.writeSchemas.map(_("o").dataType.catalogString) === Seq("struct<a:int>"))
      }
      check(sql("SELECT 1 AS id, object('a', 1) AS o").writeTo(t).append())
      // `start()` builds the write of a continuous query before it returns.
      withTempDir { dir =>
        check(spark.readStream.format("rate").load()
          .selectExpr("CAST(value AS INT) AS id", "object('a', CAST(value AS INT)) AS o")
          .writeStream.option("checkpointLocation", dir.getCanonicalPath)
          .trigger(Trigger.Continuous("1 second")).toTable(t).stop())
      }
    }
  }

  test("SPARK-63486: the write schema has an OBJECT only if the connector accepts it") {
    Seq("filtercat" -> false, "objectfiltercat" -> true).foreach { case (catalog, accepted) =>
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT>) USING foo")
        val schemas = pushDowns(catalog).writeSchemas
        schemas.clear()
        sql(s"INSERT INTO $t VALUES (1, object('a', 1))")
        assert(schemas.map(schema => hasObject(schema("o").dataType)) === Seq(accepted))
      }
    }
  }

  test("SPARK-63486: variant extractions beside one of an OBJECT") {
    withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "true") {
      Seq("filtercat" -> false, "objectfiltercat" -> true).foreach { case (catalog, accepted) =>
        val t = s"$catalog.ns.t"
        withTable(t) {
          sql(s"CREATE TABLE $t (v1 VARIANT, v2 VARIANT, s STRUCT<v1: VARIANT, v2: VARIANT>) " +
            "USING foo")
          sql(s"INSERT INTO $t SELECT v, v, named_struct('v1', v, 'v2', v) " +
            """FROM (SELECT parse_json('{"a": 1, "x": {"y": 2}}') AS v)""")
          val recorded = pushDowns(catalog)
          val objectType = "object<y:int>"
          Seq(
            ("v1", "v2") -> Set("v2" -> "int"),
            ("s.v1", "s.v2") -> Set("s.v2" -> "int"),
            // Spark needs the whole value for the OBJECT.
            ("v1", "v1") -> Set.empty[(String, String)]
          ).foreach { case ((v1, v2), withoutObject) =>
            val query = s"SELECT try_variant_get($v1, '$$.x', 'OBJECT<y INT>') AS o, " +
              s"try_variant_get($v2, '$$.a', 'INT') AS i FROM $t"
            recorded.extractions.clear()
            checkAnswer(sql(query), Row(Row(2), 1))
            assert(recorded.extractions
              .map(e => e.columnName.mkString(".") -> e.expectedDataType.catalogString).toSet ===
              (if (accepted) Set(v1 -> objectType, v2 -> "int") else withoutObject), query)
            withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "false") {
              checkAnswer(sql(query), Row(Row(2), 1))
            }
          }

          // The scan only serves the planning.
          recorded.acceptExtractions = true
          try {
            val Seq(scan) = scanRelations(sql("SELECT try_variant_get(v1, '$.x', " +
              s"'OBJECT<y INT>'), try_variant_get(v2, '$$.a', 'INT') FROM $t"))
            assert(scan.output.map(a => a.name -> (a.dataType == VariantType)).toMap ===
              Map("v1" -> !accepted, "v2" -> false))
          } finally {
            recorded.acceptExtractions = false
          }
        }
      }
    }
  }

  test("SPARK-63486: schema evolution in INSERT and MERGE") {
    withTable("structcat.ns.t", "structcat.ns.t2", "rowcat.ns.t", "objectcat.ns.t") {
      val source = "SELECT 1 AS id, object('a', 1) AS o"
      Seq("structcat", "rowcat", "objectcat").foreach { catalog =>
        sql(s"CREATE TABLE $catalog.ns.t (id INT) USING foo")
      }
      Seq(
        "structcat" -> s"INSERT WITH SCHEMA EVOLUTION INTO structcat.ns.t $source",
        "rowcat" -> (s"MERGE WITH SCHEMA EVOLUTION INTO rowcat.ns.t t USING ($source) s " +
          "ON t.id = s.id WHEN NOT MATCHED THEN INSERT *")
      ).foreach { case (catalog, statement) =>
        checkError(
          exception = intercept[AnalysisException](sql(statement)),
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> s"`$catalog`.`ns`.`t`",
            "operation" -> "schema evolution with the OBJECT type"))
        assert(columnTypes(s"$catalog.ns.t") === Map("id" -> "int"))
      }
      // Another column can be added beside one with the stored form.
      sql("CREATE TABLE structcat.ns.t2 (o OBJECT<a INT>) USING foo")
      sql("INSERT WITH SCHEMA EVOLUTION INTO structcat.ns.t2 SELECT object('a', 1) AS o, 2 AS n")
      checkAnswer(sql("SELECT * FROM structcat.ns.t2"), Row(Row(1), 2))
      assert(columnTypes("structcat.ns.t2") === Map("o" -> "object<a:int>", "n" -> "int"))

      sql(s"INSERT WITH SCHEMA EVOLUTION INTO objectcat.ns.t $source")
      checkAnswer(sql("SELECT * FROM objectcat.ns.t"), Row(1, Row(1)))
      assert(columnTypes("objectcat.ns.t") === Map("id" -> "int", "o" -> "object<a:int>"))
    }
  }

  test("SPARK-63486: a scan that reports NOT NULL attributes as nullable") {
    val t = "structcat.ns.t"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT NOT NULL, o OBJECT<a INT NOT NULL, " +
        "l ARRAY<OBJECT<b INT NOT NULL>> NOT NULL> NOT NULL) USING foo")
      sql(s"INSERT INTO $t VALUES (1, object('a', 1, 'l', array(object('b', 2))))")
      Seq(
        "SELECT * FROM t" -> Row(1, Row(1, Seq(Row(2)))),
        "SELECT o FROM t WHERE o.a = 1" -> Row(Row(1, Seq(Row(2)))),
        "SELECT o.l[0] FROM t WHERE id = 1" -> Row(Row(2)),
        "SELECT x.o FROM t x JOIN t y ON x.o = y.o" -> Row(Row(1, Seq(Row(2)))),
        "SELECT max(o) FROM t GROUP BY id" -> Row(Row(1, Seq(Row(2)))),
        "SELECT o FROM t UNION SELECT o FROM t" -> Row(Row(1, Seq(Row(2))))
      ).foreach { case (query, expected) =>
        val df = sql(query.replaceAll("\\bt\\b", t))
        checkAnswer(df, expected)
        assert(df.queryExecution.optimizedPlan.schema.map(_.dataType) ===
          df.queryExecution.analyzed.schema.map(_.dataType), query)
      }
    }
  }

  test("SPARK-63486: a scan that reports elements and values in an OBJECT as nullable") {
    withTable("structcat.ns.t") {
      // SQL cannot declare such a type.
      val objectType = SqlObjectType(Array(
        StructField("l", ArrayType(IntegerType, containsNull = false)),
        StructField("m", MapType(StringType, IntegerType, valueContainsNull = false))))
      val catalog = spark.sessionState.catalogManager.catalog("structcat")
        .asInstanceOf[TableCatalog]
      catalog.createTable(Identifier.of(Array("ns"), "t"), new TableInfo.Builder()
        .withColumns(
          CatalogV2Util.columnsForCatalog(catalog, Array(Column.create("o", objectType))))
        .build())
      sql("INSERT INTO structcat.ns.t VALUES (object('l', array(1), 'm', map('k', 2)))")
      val df = sql("SELECT o FROM structcat.ns.t WHERE o.l[0] = 1")
      checkAnswer(df, Row(Row(Seq(1), Map("k" -> 2))))
      assert(df.queryExecution.analyzed.schema("o").dataType === objectType)
      assert(df.queryExecution.optimizedPlan.schema("o").dataType === objectType)
    }
  }

  test("SPARK-63486: pushed expressions have an OBJECT only if the connector accepts it") {
    Seq("filtercat", "objectfiltercat").foreach { name =>
      val t = s"$name.ns.t"
      // Only an ANSI cast to a STRING has a V2 expression.
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "10") {
        withTable(t) {
          checkPushedExpressions(t, pushDowns(name), acceptsObjects = name == "objectfiltercat")
        }
      }
    }
  }

  private def checkPushedExpressions(
      t: String,
      pushDowns: PushDowns,
      acceptsObjects: Boolean): Unit = {
    sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT>, l ARRAY<OBJECT<a INT>>, v VARIANT) USING foo")
    sql(s"INSERT INTO $t SELECT id, object('a', id), array(object('a', id)), " +
      "parse_json(concat('{\"x\": {\"y\": ', id, '}}')) FROM VALUES (1), (2), (3) AS s(id)")
    val objects = (1 to 21 by 2).map(i => s"object('a', $i)")
    val inSet = s"o IN (${objects.mkString(", ")})"
    Seq(
      "o = object('a', 1)" -> Seq(1),
      "NOT (o = object('a', 1))" -> Seq(2, 3),
      "(id = 1 OR (o = object('a', 1) AND id < 5))" -> Seq(1),
      s"o IN (${objects.take(3).mkString(", ")})" -> Seq(1, 3),
      inSet -> Seq(1, 3),
      "l = array(object('a', 2))" -> Seq(2),
      "CAST(o AS STRING) = '{3}'" -> Seq(3),
      "CAST(o AS STRUCT<b: INT>) = named_struct('b', 3)" -> Seq(3),
      "variant_get(v, '$.x', 'OBJECT<y INT>') = object('y', 2)" -> Seq(2),
      "variant_get(v, '$.x', 'OBJECT<y INT>') IS NOT NULL" -> Seq(1, 2, 3)
    ).foreach { case (filter, expected) =>
      pushDowns.predicates.clear()
      val df = sql(s"SELECT id FROM $t WHERE $filter AND id < 10")
      checkAnswer(df, expected.map(Row(_)))
      assert(df.queryExecution.optimizedPlan.exists(
        _.expressions.exists(_.exists(_.isInstanceOf[InSet]))) === (filter == inSet), filter)
      assert(pushDowns.predicates.exists(_.toString.contains("id < 10")), filter)
      // A cast to a STRUCT is not pushed for any connector.
      assert(pushDowns.predicates.exists(PushDowns.typesOf(_).exists(hasObject)) ===
        (acceptsObjects && !filter.contains("STRUCT")), filter)
    }
    pushDowns.predicates.clear()
    checkAnswer(
      sql(s"SELECT id, o.a FROM $t WHERE o.a = 1 AND o IS NOT NULL"), Row(1, 1))
    assert(pushDowns.predicates.exists(_.toString.contains("o.a = 1")))

    withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "true") {
      pushDowns.extractions.clear()
      checkAnswer(
        sql(s"SELECT try_variant_get(v, '$$.x', 'OBJECT<y INT>') FROM $t WHERE id = 1"),
        Row(Row(1)))
      assert(pushDowns.extractions.map(_.expectedDataType.catalogString).toSet ===
        (if (acceptsObjects) Set("object<y:int>") else Set.empty))
      pushDowns.extractions.clear()
      checkAnswer(sql(s"SELECT try_variant_get(v, '$$.x.y', 'INT') FROM $t WHERE id = 1"), Row(1))
      assert(pushDowns.extractions.map(_.expectedDataType).toSet === Set(IntegerType))

      pushDowns.acceptExtractions = true
      try {
        // The scan only serves the planning.
        val Seq(scan) = scanRelations(sql(s"SELECT try_variant_get(v, '$$.x.y', 'INT'), o FROM $t"))
        assert(scan.scan.readSchema.fieldNames.toSet === Set("o", "v"))
        assert(hasObject(scan.scan.readSchema) === acceptsObjects)
        assert(scan.output.find(_.name == "o").get.dataType.catalogString === "object<a:int>")
      } finally {
        pushDowns.acceptExtractions = false
      }
    }
  }

  test("SPARK-63486: predicates pushed to a source without a catalog") {
    val schema = StructType.fromDDL("id INT, o OBJECT<a INT>")
    val df = spark.read.format(classOf[V2FilterSource].getName).schema(schema).load()
      .where("o = object('a', 1)")
    V2FilterSource.pushDowns.predicates.clear()
    checkAnswer(df, Nil)
    assert(V2FilterSource.pushDowns.predicates.exists(PushDowns.typesOf(_).exists(hasObject)))
  }

  test("SPARK-63486: predicates pushed to a streaming read") {
    withSQLConf(SQLConf.STREAMING_V2_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      Seq(
        ("filtercat", "o = object('a', 1)", false),
        ("filtercat", "variant_get(v, '$.x', 'OBJECT<y INT>') IS NOT NULL", false),
        ("objectfiltercat", "o = object('a', 1)", true),
        ("objectfiltercat", "variant_get(v, '$.x', 'OBJECT<y INT>') IS NOT NULL", true)
      ).foreach { case (catalog, filter, pushed) =>
        val t = s"$catalog.ns.t"
        withTable(t) {
          // Without the OBJECT column, the table does not show whether the connector has the type.
          val column = if (filter.startsWith("o")) "o OBJECT<a INT>" else "v VARIANT"
          sql(s"CREATE TABLE $t (id INT, $column) USING foo " +
            s"TBLPROPERTIES ('${InMemoryBaseTable.STREAMING_FILTER_PUSHDOWN}' = 'true')")
          val value = if (filter.startsWith("o")) {
            "object('a', 1)"
          } else {
            "parse_json('{\"x\": {\"y\": 1}}')"
          }
          sql(s"INSERT INTO $t VALUES (1, $value)")
          pushDowns(catalog).predicates.clear()
          val query = spark.readStream.table(t).where("id < 10").where(filter).select("id")
            .writeStream.format("memory").queryName("object_stream").start()
          try {
            query.processAllAvailable()
            checkAnswer(spark.table("object_stream"), Row(1))
          } finally {
            query.stop()
            spark.catalog.dropTempView("object_stream")
          }
          val predicates = pushDowns(catalog).predicates
          assert(predicates.exists(_.toString.contains("id < 10")), filter)
          assert(predicates.exists(PushDowns.typesOf(_).exists(hasObject)) === pushed, filter)
        }
      }
    }
  }

  test("SPARK-63486: predicates pushed to a continuous read") {
    withSQLConf(SQLConf.STREAMING_V2_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      Seq("filtercat" -> false, "objectfiltercat" -> true).foreach { case (catalog, pushed) =>
        val t = s"$catalog.ns.t"
        withTable(t) {
          sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT>) USING foo " +
            s"TBLPROPERTIES ('${V2FilterCatalog.Continuous}' = 'true')")
          val predicates = pushDowns(catalog).predicates
          predicates.clear()
          // `start()` builds the scan of a continuous query before it returns.
          spark.readStream.table(t).where("id < 10").where("o = object('a', 1)")
            .writeStream.format("noop").trigger(Trigger.Continuous("1 second")).start().stop()
          assert(predicates.exists(_.toString.contains("id < 10")))
          assert(predicates.exists(PushDowns.typesOf(_).exists(hasObject)) === pushed)
        }
      }
    }
  }

  test("SPARK-63486: predicates of group-based row-level operations") {
    Seq("filtercat" -> false, "objectfiltercat" -> true).foreach { case (catalog, pushed) =>
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (pk INT NOT NULL, o OBJECT<a INT>) USING foo TBLPROPERTIES (" +
          s"'${V2FilterCatalog.RowLevel}' = 'true', 'no-metadata' = 'true')")
        sql(s"INSERT INTO $t VALUES (1, object('a', 1)), (2, object('a', 2)), (20, object('a', 1))")
        val recorded = pushDowns(catalog)
        def check(statement: String, expected: Row*): Unit = {
          recorded.predicates.clear()
          recorded.deletes.clear()
          sql(statement)
          // The scan gets them.
          assert(recorded.predicates.exists(_.toString.contains("pk < 10")), statement)
          assert(recorded.predicates.exists(PushDowns.typesOf(_).exists(hasObject)) === pushed,
            statement)
          checkAnswer(sql(s"SELECT * FROM $t"), expected)
        }
        check(s"UPDATE $t SET o = object('a', 3) WHERE o = object('a', 2) AND pk < 10",
          Row(1, Row(1)), Row(2, Row(3)), Row(20, Row(1)))
        check(s"DELETE FROM $t WHERE o = object('a', 1) AND pk < 10",
          Row(2, Row(3)), Row(20, Row(1)))
        // `canDeleteWhere` gets all the predicates or none.
        assert(recorded.deletes.exists(PushDowns.typesOf(_).exists(hasObject)) === pushed)
        assert(recorded.deletes.nonEmpty === pushed)
      }
    }
  }

  test("SPARK-63486: predicates of DELETE and of an overwrite") {
    withTable("filtercat.ns.t", "objectfiltercat.ns.t") {
      Seq("filtercat", "objectfiltercat").foreach { catalog =>
        val t = s"$catalog.ns.t"
        sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT>) USING foo")
        val predicates = pushDowns(catalog).predicates
        Seq[() => Unit](
          () => sql(s"DELETE FROM $t WHERE o = object('a', 1)"),
          () => sql("SELECT 1 AS id, object('a', 1) AS o").writeTo(t)
            .overwrite(expr("o = object('a', 1)"))
        ).foreach { statement =>
          predicates.clear()
          if (catalog == "objectfiltercat") {
            statement()
            assert(predicates.exists(PushDowns.typesOf(_).exists(hasObject)))
          } else {
            val e = intercept[AnalysisException](statement())
            assert(e.getMessage.contains("annot translate expression to source filter"))
            assert(predicates.isEmpty)
          }
        }
      }
    }
  }

  test("SPARK-63486: runtime filters over an OBJECT key") {
    withTable("structcat.ns.t", "objectcat.ns.t") {
      Seq("structcat", "objectcat").foreach { catalog =>
        sql(s"CREATE TABLE $catalog.ns.t (o OBJECT<a INT>, id INT) USING foo")
        val relation = spark.table(s"$catalog.ns.t").queryExecution.analyzed.collectFirst {
          case r: DataSourceV2Relation => r
        }.get
        var pushed = Seq.empty[Predicate]
        val scan = new Scan with SupportsRuntimeV2Filtering {
          override def readSchema: StructType = relation.schema
          override def filterAttributes: Array[NamedReference] = Array(FieldReference.column("o"))
          override def filter(predicates: Array[Predicate]): Unit = pushed ++= predicates
        }
        def runtimeFilter(key: Expression, value: Any): Expression = DynamicPruningExpression(
          InSubqueryExec(key, SubqueryExec("dpp", LocalTableScanExec(Nil, Nil, None)),
            NamedExpression.newExprId, isDynamicPruning = true, resultBroadcast = null,
            result = Array(value)))
        PushDownUtils.pushRuntimeFilters(
          scan,
          Seq(runtimeFilter(relation.output.head, InternalRow(1)),
            runtimeFilter(relation.output(1), 2)),
          relation.table,
          relation.output)
        val onId = new Predicate("IN", Array(FieldReference("id"), LiteralValue(2, IntegerType)))
        val onObject = new Predicate("IN", Array(
          FieldReference("o"), LiteralValue(InternalRow(1), relation.output.head.dataType)))
        assert(pushed.toSet === (if (catalog == "objectcat") Set(onId, onObject) else Set(onId)))
      }
    }
  }

  test("SPARK-63486: a pushed join") {
    withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
      withTable("joincat.ns.t", "objectjoincat.ns.t", "objectjoincat.ns.stored") {
        Seq("joincat", "objectjoincat").foreach { catalog =>
          val t = s"$catalog.ns.t"
          sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT>) USING foo")
          def scans(condition: String): Seq[DataSourceV2ScanRelation] = scanRelations(
            sql(s"SELECT x.o AS xo, y.o AS yo FROM $t x JOIN $t y ON $condition"))

          val Seq(joined) = scans("x.id = y.id")
          assert(joined.output.map(_.dataType.catalogString) ===
            Seq("int", "object<a:int>", "int", "object<a:int>"))
          assert(hasObject(joined.scan.readSchema) === (catalog == "objectjoincat"))
          // This condition has an OBJECT.
          assert(scans("x.id = y.id OR x.o = object('a', 1)").size ===
            (if (catalog == "objectjoincat") 1 else 2))
        }

        // One side has the stored form, although the catalog supports the type.
        val stored = CatalogV2Util.columnsForCatalog(
          spark.sessionState.catalogManager.catalog("joincat"),
          Array(
            Column.create("id", IntegerType),
            Column.create("o", SqlObjectType(Array(StructField("a", IntegerType))))))
        spark.sessionState.catalogManager.catalog("objectjoincat").asInstanceOf[TableCatalog]
          .createTable(
            Identifier.of(Array("ns"), "stored"),
            new TableInfo.Builder().withColumns(stored).build())
        Seq("t x JOIN objectjoincat.ns.stored y", "stored x JOIN objectjoincat.ns.t y")
          .foreach { join =>
            val relations = scanRelations(sql("SELECT x.id AS xid, y.id AS yid " +
              s"FROM objectjoincat.ns.$join ON x.id = y.id OR x.o = object('a', 1)"))
            assert(relations.size === 2, join)
          }
      }
    }
  }

  test("SPARK-63486: what the catalog gets for an OBJECT") {
    val structType = new StructType()
      .add("a", IntegerType)
      .add(StructField("n", ArrayType(new StructType().add("x", IntegerType)),
        metadata = new MetadataBuilder().putStringArray("__OBJECTS", Array("element")).build()))
    val objectType = SqlObjectType(Array(
      StructField("a", IntegerType),
      StructField("n", ArrayType(SqlObjectType(Array(StructField("x", IntegerType)))))))
    Seq("structcat" -> structType, "rowcat" -> structType, "objectcat" -> objectType).foreach {
      case (catalog, expected) =>
        withTable(s"$catalog.ns.t") {
          sql(s"CREATE TABLE $catalog.ns.t (id INT, o OBJECT<a INT, n ARRAY<OBJECT<x INT>>>) " +
            "USING foo")
          val stored = storedColumns(catalog, "t")
          assert(stored("o").dataType === expected)
          assert(stored("o").metadataInJSON ===
            (if (expected == structType) """{"__OBJECTS":[""]}""" else null))
          assert(stored("id").metadataInJSON === null)
        }
    }
  }

  test("SPARK-63486: a catalog that drops the metadata of columns returns a STRUCT") {
    withTable("dropcat.ns.t", "dropcat.ns.t2", "dropcat.ns.t3", "dropcat.ns.t5") {
      sql("CREATE TABLE dropcat.ns.t5 (s STRUCT<p: OBJECT<b INT>>) USING foo")
      assert(columnTypes("dropcat.ns.t5") === Map("s" -> "struct<p:struct<b:int>>"))
      sql(s"CREATE TABLE dropcat.ns.t (id INT, o OBJECT<a INT, b STRING>) USING foo")
      assert(columnTypes("dropcat.ns.t")("o") === "struct<a:int,b:string>")
      // An OBJECT must be cast explicitly, as for any STRUCT column.
      checkError(
        exception = intercept[AnalysisException] {
          sql("INSERT INTO dropcat.ns.t VALUES (1, object('a', 1, 'b', 'x'))")
        },
        condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
        parameters = Map(
          "tableName" -> "`dropcat`.`ns`.`t`",
          "colName" -> "`o`",
          "srcType" -> "\"OBJECT<A:INT,B:STRING>\"",
          "targetType" -> "\"STRUCT<A:INT,B:STRING>\""))
      sql("INSERT INTO dropcat.ns.t VALUES " +
        "(1, CAST(object('a', 1, 'b', 'x') AS STRUCT<a: INT, b: STRING>))")
      checkAnswer(sql("SELECT o, o.b FROM dropcat.ns.t"), Row(Row(1, "x"), "x"))
      sql("CREATE TABLE dropcat.ns.t2 USING foo AS " +
        "SELECT object('a', 1) AS o, array(object('b', 2)) AS l")
      checkAnswer(sql("SELECT * FROM dropcat.ns.t2"), Row(Row(1), Seq(Row(2))))
      assert(columnTypes("dropcat.ns.t2") ===
        Map("o" -> "struct<a:int>", "l" -> "array<struct<b:int>>"))

      // The catalog keeps the text of a default, which returns an OBJECT.
      sql("CREATE TABLE dropcat.ns.t3 (id INT, o OBJECT<a INT, b BIGINT> " +
        "DEFAULT object('a', 1, 'b', 2)) USING foo")
      sql("INSERT INTO dropcat.ns.t3 (id) VALUES (1)")
      sql("INSERT INTO dropcat.ns.t3 VALUES (2, DEFAULT)")
      checkAnswer(
        sql("SELECT * FROM dropcat.ns.t3"), Seq(Row(1, Row(1, 2L)), Row(2, Row(1, 2L))))
      // This applies to stored defaults only.
      intercept[AnalysisException] {
        sql("CREATE TABLE dropcat.ns.t4 (o STRUCT<a: INT> DEFAULT object('a', 1)) USING foo")
      }
    }
  }

  test("SPARK-63486: ALTER TABLE") {
    withTable("structcat.ns.t", "objectcat.ns.t") {
      Seq("structcat", "objectcat").foreach { catalog =>
        sql(s"CREATE TABLE $catalog.ns.t (id INT, o OBJECT<a INT>, s STRUCT<x: INT>) USING foo")
      }
      Seq("p OBJECT<c INT>", "p ARRAY<OBJECT<c INT>>", "s.y OBJECT<c INT>").foreach { column =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE structcat.ns.t ADD COLUMN $column")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> "`structcat`.`ns`.`t`",
            "operation" -> "ALTER TABLE with the OBJECT type"))
      }
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER TABLE structcat.ns.t REPLACE COLUMNS (o OBJECT<a INT>)")
        },
        condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        parameters = Map(
          "tableName" -> "`structcat`.`ns`.`t`",
          "operation" -> "ALTER TABLE with the OBJECT type"))
      sql("ALTER TABLE objectcat.ns.t ADD COLUMN p OBJECT<c INT>")
      assert(columnTypes("objectcat.ns.t")("p") === "object<c:int>")

      // Other changes keep the markers.
      sql("ALTER TABLE structcat.ns.t ADD COLUMN p INT")
      sql("ALTER TABLE structcat.ns.t RENAME COLUMN o TO q")
      sql("ALTER TABLE structcat.ns.t ALTER COLUMN q COMMENT 'c'")
      assert(columnTypes("structcat.ns.t") ===
        Map("id" -> "int", "q" -> "object<a:int>", "s" -> "struct<x:int>", "p" -> "int"))
    }
  }

  Seq("structcat", "objectcat").foreach { catalog =>
    test(s"SPARK-63487: change the attributes of OBJECT columns in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t ($columns) USING foo")
        // Changes of attributes do not need the feature flag, like reading the column.
        withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
          sql(s"ALTER TABLE $t ADD COLUMN o.c INT COMMENT 'new'")
          sql(s"ALTER TABLE $t ADD COLUMN o.n.first INT FIRST")
          sql(s"ALTER TABLE $t ADD COLUMN l.element.j BIGINT AFTER k")
          sql(s"ALTER TABLE $t ADD COLUMN m.value.w STRING")
          sql(s"ALTER TABLE $t ADD COLUMN s.`p.q`.t INT")
          sql(s"ALTER TABLE $t RENAME COLUMN o.B TO b2")
          sql(s"ALTER TABLE $t RENAME COLUMN o.n.y TO y2")
          sql(s"ALTER TABLE $t DROP COLUMN o.n.x")
          sql(s"ALTER TABLE $t ALTER COLUMN o.a TYPE BIGINT")
          sql(s"ALTER TABLE $t ALTER COLUMN o.a AFTER b2")
          sql(s"ALTER TABLE $t ALTER COLUMN m.value.v COMMENT 'v'")
          sql(s"ALTER TABLE $t DROP COLUMN l.element.k")
        }
        assert(columnTypes(t) === Map(
          "id" -> "int",
          "o" -> "object<b2:string,a:bigint,n:object<first:int,y2:struct<z:int>>,c:int>",
          "l" -> "array<object<j:bigint>>",
          "m" -> "map<string,object<v:int,w:string>>",
          "s" -> "struct<p.q:object<r s:int,t:int>>"))
        val SqlObjectType(attributes) = spark.table(t).schema("o").dataType: @unchecked
        assert(attributes.last.getComment() === Some("new"))
        sql(s"INSERT INTO $t (id, o) VALUES (1, object(" +
          "'b2', 'x', 'a', 1L, 'n', object('first', 2, 'y2', named_struct('z', 3)), 'c', 4))")
        checkAnswer(sql(s"SELECT o FROM $t"), Row(Row("x", 1L, Row(2, Row(3)), 4)))
      }
    }

    test(s"SPARK-63487: attribute changes that break the OBJECT rules in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT, b INT>, l ARRAY<OBJECT<k INT>>) USING foo")
        Seq(
          s"ALTER TABLE $t ADD COLUMN o.A INT" -> "FIELD_ALREADY_EXISTS",
          s"ALTER TABLE $t RENAME COLUMN o.a TO B" -> "FIELD_ALREADY_EXISTS",
          s"ALTER TABLE $t ADD COLUMNS (o.c INT, o.c INT)" -> "COLUMN_ALREADY_EXISTS",
          s"ALTER TABLE $t ADD COLUMN o.`` INT" -> "OBJECT_EMPTY_ATTRIBUTE_NAME",
          s"ALTER TABLE $t RENAME COLUMN o.a TO ``" -> "OBJECT_EMPTY_ATTRIBUTE_NAME",
          s"ALTER TABLE $t RENAME COLUMN l.element.k TO ``" -> "OBJECT_EMPTY_ATTRIBUTE_NAME"
        ).foreach { case (statement, condition) =>
          val e = intercept[AnalysisException](sql(statement))
          assert(e.getCondition === condition, statement)
        }
        assert(columnTypes(t) ===
          Map("id" -> "int", "o" -> "object<a:int,b:int>", "l" -> "array<object<k:int>>"))
      }
    }
  }

  test("SPARK-63487: change a column between STRUCT and OBJECT") {
    val t = "objectcat.ns.t"
    withTable(t) {
      sql(s"""CREATE TABLE $t (
             |  id INT,
             |  s STRUCT<a: INT NOT NULL COMMENT 'ca', c: CHAR(3), n: STRUCT<x: INT>>,
             |  l ARRAY<STRUCT<k: INT>>) USING foo""".stripMargin)
      sql(s"INSERT INTO $t VALUES (1, named_struct('a', 1, 'c', 'c', 'n', named_struct('x', 2)), " +
        "array(named_struct('k', 3)))")
      val before = spark.table(t).schema
      val expected = Row(1, Row(1, "c  ", Row(2)), Seq(Row(3)))

      sql(s"ALTER TABLE $t ALTER COLUMN s TYPE " +
        "OBJECT<a INT NOT NULL, c CHAR(3), n OBJECT<x INT>>")
      sql(s"ALTER TABLE $t ALTER COLUMN l.element TYPE OBJECT<k INT>")
      checkAnswer(sql(s"SELECT * FROM $t"), expected)
      val SqlObjectType(attributes) = spark.table(t).schema("s").dataType: @unchecked
      assert(attributes.head.getComment() === Some("ca"))
      assert(!attributes.head.nullable)
      assert(columnTypes(t)("s") === "object<a:int,c:char(3),n:object<x:int>>")
      assert(columnTypes(t)("l") === "array<object<k:int>>")
      // Writes use the rules of the new type.
      intercept[AnalysisException] {
        sql(s"INSERT INTO $t (id, s) VALUES (2, object('z', 1, 'c', 'c', 'n', object('x', 2)))")
      }

      sql(s"ALTER TABLE $t ALTER COLUMN s TYPE " +
        "STRUCT<a: INT NOT NULL, c: CHAR(3), n: STRUCT<x: INT>>")
      sql(s"ALTER TABLE $t ALTER COLUMN l TYPE ARRAY<STRUCT<k: INT>>")
      checkAnswer(sql(s"SELECT * FROM $t"), expected)
      assert(spark.table(t).schema === before)
    }
  }

  test("SPARK-63487: an attribute can be used where a field of a STRUCT can") {
    Seq("structcat", "objectcat").foreach { catalog =>
      val results = Seq("STRUCT<a: INT, b: STRING>" -> "named_struct('a', 1, 'b', 'x')",
        "OBJECT<a INT, b STRING>" -> "object('a', 1, 'b', 'x')").map { case (dataType, value) =>
        val t = s"$catalog.ns.t"
        var outcomes = Seq.empty[Seq[String]]
        withTable(t) {
          outcomes = Seq(
            s"CREATE TABLE $t (id INT, c $dataType) USING foo PARTITIONED BY (c.a)",
            s"INSERT INTO $t VALUES (1, $value)",
            s"SELECT id FROM $t WHERE c.a = 1",
            s"SELECT id FROM $t WHERE c.a = 2",
            s"DESCRIBE TABLE $t c.a",
            s"SHOW CREATE TABLE $t",
            s"ALTER TABLE $t ALTER COLUMN c.b DROP NOT NULL",
            s"ALTER TABLE $t ADD COLUMN c.d INT DEFAULT 1",
            s"ALTER TABLE $t ALTER COLUMN c.b SET DEFAULT 'x'",
            s"ALTER TABLE $t DROP COLUMN IF EXISTS c.z",
            s"CREATE OR REPLACE TABLE $t PARTITIONED BY (c.b) AS SELECT $value AS c",
            s"SELECT * FROM $t"
          ).map { statement =>
            try {
              sql(statement).collect().map(_.toString
                .replaceAll("(OBJECT|STRUCT)<[^>]*>", "")).toSeq
            } catch {
              case e: SparkThrowable => Seq(e.getCondition)
            }
          }
        }
        outcomes
      }
      assert(results.head === results.last)
      assert(results.head(2) === Seq("[1]"))
    }
  }

  Seq("structcat", "objectcat").foreach { catalog =>
    test(s"SPARK-63487: existing rows and DataFrames after attribute changes in $catalog") {
      val results = Seq("STRUCT" -> "named_struct", "OBJECT" -> "object").map {
        case (kind, function) =>
          val t = s"$catalog.ns.t"
          var outcomes = Seq.empty[Seq[Row]]
          withTable(t) {
            sql(s"CREATE TABLE $t (id INT, o $kind<a: INT, b: STRING, n: $kind<x: INT>>, " +
              s"l ARRAY<$kind<k: INT>>, m MAP<STRING, $kind<v: INT>>) USING foo")
            sql(s"INSERT INTO $t VALUES (1, $function('a', 1, 'b', 'x', 'n', $function('x', 2)), " +
              s"array($function('k', 3), NULL), map('p', $function('v', 4))), " +
              "(2, NULL, NULL, NULL)")
            val before = spark.table(t)
            outcomes = Seq(
              "ALTER COLUMN o.a COMMENT 'c'",
              "ADD COLUMN o.c INT",
              "ADD COLUMN o.n.y INT",
              "ADD COLUMN l.element.j INT",
              "ADD COLUMN m.value.w INT",
              "ALTER COLUMN o.b FIRST",
              "DROP COLUMN o.c").flatMap { change =>
              sql(s"ALTER TABLE $t $change")
              withClue(s"$kind, $change: ") {
                val old = before.orderBy("id").collect().toSeq
                assert(old.head.getStruct(1).schema.fieldNames === Array("a", "b", "n"))
                Seq(old, spark.table(t).orderBy("id").collect().toSeq)
              }
            }
          }
          outcomes
      }
      assert(results.head === results.last)
      // The old DataFrame returns the same rows after each change.
      val oldRows = results.last.grouped(2).map(_.head).toSeq
      assert(oldRows.distinct === Seq(Seq(
        Row(1, Row(1, "x", Row(2)), Seq(Row(3), null), Map("p" -> Row(4))),
        Row(2, null, null, null))))
      assert(results.last.last === Seq(
        Row(1, Row("x", 1, Row(2, null)), Seq(Row(3, null), null), Map("p" -> Row(4, null))),
        Row(2, null, null, null)))
    }
  }

  test("SPARK-63487: MERGE WITH SCHEMA EVOLUTION doesn't change an OBJECT") {
    val t = "rowcat.ns.t"
    val catalog = spark.sessionState.catalogManager.catalog("rowcat")
      .asInstanceOf[InMemoryRowLevelOperationTableCatalog]
    withTable(t) {
      sql(s"CREATE TABLE $t (pk INT NOT NULL, o OBJECT<a INT, n STRUCT<x: INT>>, " +
        "s STRUCT<a: INT, p: OBJECT<x INT>>) USING foo " +
        "TBLPROPERTIES ('auto-schema-evolution' = 'true')")
      sql(s"INSERT INTO $t VALUES (1, object('a', 1, 'n', named_struct('x', 1)), " +
        "named_struct('a', 1, 'p', object('x', 1)))")
      def merge(set: String): Unit = sql(
        s"""MERGE WITH SCHEMA EVOLUTION INTO $t t
           |USING (SELECT 1 AS pk,
           |  named_struct('a', 2L, 'b', 3, 'n', named_struct('x', 7, 'y', 4)) AS o,
           |  named_struct('b', 5, 'p', named_struct('y', 6)) AS s, 8 AS c) s
           |ON t.pk = s.pk WHEN MATCHED THEN UPDATE SET $set""".stripMargin)
      val before = columnTypes(t)
      Seq("o.b = s.o.b", "o.n.y = s.o.n.y", "s.p.y = s.s.p.y").foreach { set =>
        val e = intercept[AnalysisException](merge(set))
        assert(e.getCondition.startsWith("UNRESOLVED_COLUMN") ||
          e.getCondition === "FIELD_NOT_FOUND", set)
        assert(columnTypes(t) === before, set)
        // Another column isn't added either, not even in the aborted transaction.
        assert(intercept[AnalysisException](merge(s"c = s.c, $set")).getCondition ===
          e.getCondition, set)
        val txnTable = catalog.lastTransaction.catalog.txnTables(Identifier.of(Array("ns"), "t"))
        assert(txnTable.columns().map(_.name).toSeq === Seq("pk", "o", "s"), set)
      }
      // A field of a STRUCT inside the OBJECT isn't added, and a type isn't widened.
      val e = intercept[AnalysisException](merge("o.n = s.o.n"))
      assert(e.getCondition === "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_STRUCT_FIELDS")
      merge("o.a = s.o.a")
      assert(columnTypes(t) === before)
      merge("s.b = s.s.b")
      assert(columnTypes(t)("s") === "struct<a:int,p:object<x:int>,b:int>")
      checkAnswer(sql(s"SELECT * FROM $t"), Row(1, Row(2, Row(1)), Row(1, Row(1), 5)))
    }
  }

  test("SPARK-63487: unsupported changes between STRUCT and OBJECT") {
    val t = "objectcat.ns.t"
    withTable(t, "structcat.ns.t") {
      sql(s"CREATE TABLE $t (s STRUCT<a: INT, b: INT>, " +
        "d STRUCT<a: INT> DEFAULT named_struct('a', 1), " +
        "e STRUCT<n: STRUCT<a: INT>> DEFAULT named_struct('n', named_struct('a', 1))) USING foo")
      Seq(
        "a INT", "b INT, a INT", "A INT, b INT", "a BIGINT, b INT", "a INT NOT NULL, b INT",
        "a INT, b INT, c INT"
      ).foreach { attributes =>
        val e = intercept[AnalysisException] {
          sql(s"ALTER TABLE $t ALTER COLUMN s TYPE OBJECT<$attributes>")
        }
        assert(e.getCondition === "NOT_SUPPORTED_CHANGE_COLUMN", attributes)
      }
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $t ALTER COLUMN d TYPE OBJECT<a INT>")
        },
        condition = "CANNOT_UPDATE_FIELD.STRUCT_OBJECT_WITH_DEFAULT",
        parameters = Map("table" -> "`objectcat`.`ns`.`t`", "fieldName" -> "`d`"),
        context = ExpectedContext(
          s"ALTER TABLE $t ALTER COLUMN d TYPE OBJECT<a INT>", 0, 59))

      val e = intercept[AnalysisException] {
        sql(s"ALTER TABLE $t ALTER COLUMN e.n TYPE OBJECT<a INT>")
      }
      assert(e.getCondition === "CANNOT_UPDATE_FIELD.STRUCT_OBJECT_WITH_DEFAULT")

      // A nested field with a DEFAULT whose type changes together with the column.
      withSQLConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS.key ->
          s"${SQLConf.get.getConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS)},foo") {
        sql(s"ALTER TABLE $t ADD COLUMN f STRUCT<x: INT>")
        sql(s"ALTER TABLE $t ADD COLUMN f.n STRUCT<a: INT> DEFAULT named_struct('a', 1)")
      }
      val nested = intercept[AnalysisException] {
        sql(s"ALTER TABLE $t ALTER COLUMN f TYPE OBJECT<x INT, n OBJECT<a INT>>")
      }
      assert(nested.getCondition === "CANNOT_UPDATE_FIELD.STRUCT_OBJECT_WITH_DEFAULT")
      sql(s"ALTER TABLE $t ALTER COLUMN f TYPE OBJECT<x INT, n STRUCT<a: INT>>")
      assert(columnTypes(t)("f") === "object<x:int,n:struct<a:int>>")

      sql("CREATE TABLE structcat.ns.t (s STRUCT<a: INT>, o OBJECT<a INT>) USING foo")
      Seq("s TYPE OBJECT<a INT>", "o TYPE STRUCT<a: INT>").foreach { change =>
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"ALTER TABLE structcat.ns.t ALTER COLUMN $change")
          },
          condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          parameters = Map(
            "tableName" -> "`structcat`.`ns`.`t`",
            "operation" -> "ALTER TABLE with the OBJECT type"))
      }
      assert(columnTypes("structcat.ns.t") ===
        Map("s" -> "struct<a:int>", "o" -> "object<a:int>"))
    }
  }

  test("SPARK-63486: CREATE TABLE LIKE between catalogs") {
    withTable("structcat.ns.t", "structcat.ns.t2", "objectcat.ns.t", "objectcat.ns.t2") {
      Seq("structcat" -> "objectcat", "objectcat" -> "structcat").foreach { case (from, to) =>
        sql(s"CREATE TABLE $from.ns.t ($columns) USING foo")
        sql(s"CREATE TABLE $to.ns.t2 LIKE $from.ns.t")
        assert(columnTypes(s"$to.ns.t2") === describedTypes)
      }
      assert(storedColumns("objectcat", "t2")("o").dataType.isInstanceOf[SqlObjectType])
      assert(storedColumns("structcat", "t2")("o").dataType.isInstanceOf[StructType])
    }
  }

  Seq(false, true).foreach { delta =>
    test(s"SPARK-63486: UPDATE, DELETE and MERGE, delta-based: $delta") {
      val t = "rowcat.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (pk INT NOT NULL, o OBJECT<a INT, b STRING>) USING foo " +
          s"TBLPROPERTIES ('supports-deltas' = '$delta')")
        sql(s"INSERT INTO $t VALUES (1, object('a', 1, 'b', 'x')), " +
          "(2, object('a', 2, 'b', 'y')), (3, NULL)")
        def writtenTypes: Seq[DataType] = {
          val catalog = spark.sessionState.catalogManager.catalog("rowcat")
            .asInstanceOf[InMemoryRowLevelOperationTableCatalog]
          val info = catalog.liveTable(Identifier.of(Array("ns"), "t"))
            .asInstanceOf[InMemoryRowLevelOperationTable].lastWriteInfo
          info.schema.map(_.dataType)
        }
        val structType = new StructType().add("a", IntegerType).add("b", StringType)

        sql(s"UPDATE $t SET o = object('a', 10, 'b', 'z') WHERE pk = 1")
        assert(writtenTypes === Seq(IntegerType, structType))
        sql(s"UPDATE $t SET o.b = 'w' WHERE o.a = 2")
        checkAnswer(sql(s"SELECT * FROM $t"),
          Seq(Row(1, Row(10, "z")), Row(2, Row(2, "w")), Row(3, null)))
        sql(s"DELETE FROM $t WHERE o = object('a', 2, 'b', 'w')")
        sql(s"""MERGE INTO $t t USING (
               |  SELECT 1 AS pk, object('a', 11, 'b', 'm') AS o
               |  UNION ALL SELECT 4, object('a', 4, 'b', 'n')) s
               |ON t.pk = s.pk
               |WHEN MATCHED THEN UPDATE SET *
               |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
        assert(writtenTypes === Seq(IntegerType, structType))
        checkAnswer(sql(s"SELECT * FROM $t"),
          Seq(Row(1, Row(11, "m")), Row(3, null), Row(4, Row(4, "n"))))
      }
    }
  }

  for {
    property <- Seq("supports-deltas", "column-update", "column-update-cow")
    (catalog, form) <- Seq("rowcat" -> "struct", "objectrowcat" -> "object")
  } {
    test(s"SPARK-63486: all the schemas of a row-level write in $catalog, $property") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (pk INT NOT NULL, dep STRING, o OBJECT<a INT>) USING foo " +
          s"PARTITIONED BY (dep) TBLPROPERTIES ('$property' = 'true')")
        val update = spark.sessionState.sqlParser.parsePlan(
          s"UPDATE $t SET o = object('a', 1) WHERE pk = 1")
        val objectType = SqlObjectType(Array(StructField("m", IntegerType)))
        // The test table has no metadata column and no row ID with an OBJECT.
        def withObjects(projection: ProjectingInternalRow): ProjectingInternalRow =
          ProjectingInternalRow(
            StructType(projection.schema.map(_.copy(dataType = objectType))),
            projection.colOrdinals)
        var table: InMemoryRowLevelOperationTable = null
        def setTable(relation: NamedRelation): Unit = table = relation
          .asInstanceOf[DataSourceV2Relation].table.asInstanceOf[RowLevelOperationTable].table
          .asInstanceOf[InMemoryRowLevelOperationTable]
        V2Writes(spark.sessionState.analyzer.execute(update).transform {
          case w: WriteDelta =>
            setTable(w.table)
            w.copy(projections = w.projections.copy(
              rowIdProjection = withObjects(w.projections.rowIdProjection),
              metadataProjection = w.projections.metadataProjection.map(withObjects)))
          case w: ReplaceData =>
            setTable(w.table)
            w.copy(projections = w.projections.copy(
              metadataProjection = w.projections.metadataProjection.map(withObjects)))
        })

        val info = table.lastWriteInfo
        val narrow = property != "supports-deltas"
        val rowSchema = if (narrow) info.columnUpdateSchema.get else info.schema
        assert(rowSchema("o").dataType.catalogString === s"$form<a:int>")
        assert(info.columnUpdateSchema.isPresent === narrow)
        val other = Seq(info.metadataSchema.get) ++
          Option.when(property != "column-update-cow")(info.rowIdSchema.get)
        other.foreach { schema =>
          assert(schema.nonEmpty)
          assert(schema.forall(_.dataType.catalogString == s"$form<m:int>"), schema)
        }
        assert(form == "object" || !hasObject(info.schema))
      }
    }
  }

  Seq("STRUCT" -> "named_struct", "OBJECT" -> "object").foreach { case (kind, function) =>
    test(s"SPARK-63486: UPDATE and MERGE of fields, $kind") {
      val t = "rowcat.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (pk INT NOT NULL, o $kind<a: INT NOT NULL, c: CHAR(3), " +
          s"n: OBJECT<x: INT, s: STRUCT<y: INT>>, m: STRUCT<p: OBJECT<z: INT>>>) USING foo")
        sql(s"INSERT INTO $t SELECT pk, $function('a', pk, 'c', 'k', " +
          "'n', object('x', pk, 's', named_struct('y', pk)), " +
          "'m', named_struct('p', object('z', pk))) FROM VALUES (1), (2) AS s(pk)")
        sql(s"UPDATE $t SET o.a = 10, o.c = 'z', o.n.s.y = 11, o.m.p.z = 12 WHERE pk = 1")
        checkAnswer(sql(s"SELECT * FROM $t"), Seq(
          Row(1, Row(10, "z  ", Row(1, Row(11)), Row(Row(12)))),
          Row(2, Row(2, "k  ", Row(2, Row(2)), Row(Row(2))))))
        sql(s"MERGE INTO $t t USING (SELECT 2 AS pk, 20 AS v) s ON t.pk = s.pk " +
          "WHEN MATCHED THEN UPDATE SET t.o.n.x = s.v, t.o.m.p.z = s.v + 1")
        checkAnswer(sql(s"SELECT o FROM $t WHERE pk = 2"),
          Row(Row(2, "k  ", Row(20, Row(2)), Row(Row(21)))))

        def condition(update: String): String = {
          val e = intercept[Exception](sql(s"UPDATE $t SET $update WHERE pk = 1"))
          Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
            .collect { case s: SparkThrowable if s.getCondition != null => s.getCondition }
            .toSeq.last
        }
        assert(condition("o.c = 'long'") === "EXCEED_LIMIT_LENGTH")
        assert(condition("o.a = CAST(NULL AS INT)") === "NOT_NULL_ASSERT_VIOLATION")
        assert(condition("o.x = 1") === "FIELD_NOT_FOUND")
        assert(condition("o.a = 1, o.a = 2") ===
          "DATATYPE_MISMATCH.INVALID_ROW_LEVEL_OPERATION_ASSIGNMENTS")
      }
    }
  }

  test("SPARK-63486: a view and a V1 table in a DSv2 catalog") {
    withTempPath { path =>
      withTable("relationcat.ns.t") {
        sql("CREATE TABLE relationcat.ns.t (o OBJECT<a INT>) USING parquet " +
          s"LOCATION '${path.toURI}'")
        sql("INSERT INTO relationcat.ns.t VALUES (object('a', 1))")
        checkAnswer(sql("SELECT o, o.a FROM relationcat.ns.t"), Row(Row(1), 1))
        assert(columnTypes("relationcat.ns.t") === Map("o" -> "object<a:int>"))
        checkError(
          exception = intercept[AnalysisException] {
            sql("INSERT INTO relationcat.ns.t VALUES (named_struct('a', 1))")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
          parameters = Map(
            "tableName" -> "`relationcat`.`ns`.`t`",
            "colName" -> "`o`",
            "srcType" -> "\"STRUCT<A:INT>\"",
            "targetType" -> "\"OBJECT<A:INT>\""))
      }
    }
    val fields = Array(StructField("a", IntegerType, nullable = false))
    Seq(
      "relationcat" -> StructType(fields),
      "objectrelationcat" -> SqlObjectType(fields)
    ).foreach { case (name, storedType) =>
      val catalog = spark.sessionState.catalogManager.catalog(name)
        .asInstanceOf[InMemoryRelationCatalog]
      val v = s"$name.ns.v"
      withView(v) {
        sql(s"CREATE VIEW $v AS SELECT object('a', 1) AS o, array(object('a', 2)) AS l")
        def checkView(): Unit = {
          val stored = catalog.loadView(Identifier.of(Array("ns"), "v")).columns
          assert(stored.map(_.dataType) ===
            Array(storedType, ArrayType(storedType, containsNull = false)))
          // The marker of the stored form.
          stored.foreach { c =>
            assert(Option(c.metadataInJSON).exists(_.contains("__OBJECTS")) ===
              storedType.isInstanceOf[StructType], c.name)
          }
          val df = sql(s"SELECT * FROM $v")
          checkAnswer(df, Row(Row(1), Seq(Row(2))))
          assert(df.schema("o").dataType.isInstanceOf[SqlObjectType])
          assert(columnTypes(v) === Map("o" -> "object<a:int>", "l" -> "array<object<a:int>>"))
          assert(sql(s"DESCRIBE TABLE $v o").collect().toSeq
            .contains(Row("data_type", "object<a:int>")))
          assert(spark.catalog.listColumns(v).collect().map(_.dataType) ===
            Array("object<a:int>", "array<object<a:int>>"))
        }
        checkView()
        sql(s"ALTER VIEW $v SET TBLPROPERTIES ('p' = 'q')")
        checkView()
        sql(s"ALTER VIEW $v AS SELECT object('a', 1) AS o, array(object('a', 2)) AS l")
        checkView()
      }
    }
  }

  Seq(
    "v1cat" -> "struct<a:int,l:array<struct<x:int>>>",
    "objectv1cat" -> "object<a:int,l:array<object<x:int>>>"
  ).foreach { case (catalog, writtenType) =>
    test(s"SPARK-63486: V1 reads and writes in $catalog") {
      val t = s"$catalog.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT, l ARRAY<OBJECT<x INT>>>) USING foo")
        sql(s"INSERT INTO $t VALUES (1, object('a', 1, 'l', array(object('x', 2)))), (2, NULL)")
        val (schema, written) = V1CheckingCatalog.lastWrite
        assert(schema("o").dataType.catalogString === writtenType)
        assert(written.toSet === Set(Row(1, Row(1, Seq(Row(2)))), Row(2, null)))
        checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, Row(1, Seq(Row(2)))), Row(2, null)))
        checkAnswer(sql(s"SELECT o.l FROM $t WHERE o.a = 1"), Row(Seq(Row(2))))
        assert(spark.table(t).schema("o").dataType.isInstanceOf[SqlObjectType])

        sql(s"INSERT OVERWRITE $t VALUES (3, object('a', 3, 'l', NULL))")
        assert(DataType.equalsIgnoreNullability(V1CheckingCatalog.lastWrite._1, schema))
        checkAnswer(sql(s"SELECT * FROM $t"), Row(3, Row(3, null)))
      }
    }
  }

  test("SPARK-63486: a catalog extension passes the stored form to the session catalog") {
    withSQLConf(
        SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key -> classOf[PassThroughExtension].getName) {
      val catalog = spark.sessionState.catalogManager.v2SessionCatalog.asInstanceOf[TableCatalog]
      assert(!catalog.capabilities().contains(TableCatalogCapability.SUPPORTS_OBJECT_TYPE))
      withTable("t", "t2") {
        sql(s"CREATE TABLE t ($columns) USING parquet")
        insertRows("t")
        checkAnswer(sql("SELECT * FROM t"), rows)
        assert(columnTypes("t") === describedTypes)
        sql("CREATE TABLE t2 USING parquet AS SELECT * FROM t")
        checkAnswer(sql("SELECT * FROM t2"), rows)
        assert(columnTypes("t2") === describedTypes)
        val schema = spark.sessionState.catalog
          .getTableMetadata(catalyst.TableIdentifier("t")).schema
        assert(schema("o").dataType.isInstanceOf[SqlObjectType])
        assert(schema("o").metadata === Metadata.empty)
      }
      // The statements above create the tables through the V1 path. This is the V2 path.
      withTable("t3") {
        val tableColumns =
          CatalogV2Util.structTypeToV2Columns(StructType.fromDDL(columns))
        val stored = CatalogV2Util.columnsForCatalog(catalog, tableColumns)
        assert(stored.map(_.dataType).forall(!hasObject(_)))
        catalog.createTable(Identifier.of(Array("default"), "t3"), new TableInfo.Builder()
          .withColumns(stored)
          .withProperties(util.Map.of(TableCatalog.PROP_PROVIDER, "parquet"))
          .build())
        val schema = spark.sessionState.catalog
          .getTableMetadata(catalyst.TableIdentifier("t3")).schema
        assert(schema === StructType.fromDDL(columns))
        assert(!schema.json.contains("__OBJECTS"))
      }
    }
  }
}

/** Fails if a connector gets another form of the OBJECT type than its catalog declares. */
private object CheckedForm {
  def check(schema: StructType, acceptsObjects: Boolean): Unit = if (acceptsObjects) {
    // Only the stored form has markers.
    assert(!ObjectTypeEncoding.hasMarkers(schema), schema.json)
  } else {
    StructOnly.check(schema)
  }

  def check(columns: Array[Column], acceptsObjects: Boolean): Unit = {
    check(CatalogV2Util.v2ColumnsToStructType(columns), acceptsObjects)
    if (!acceptsObjects) StructOnly.check(columns)
  }

  def capabilities(
      default: util.Set[TableCatalogCapability],
      acceptsObjects: Boolean): util.Set[TableCatalogCapability] = {
    val added = Option.when(acceptsObjects)(TableCatalogCapability.SUPPORTS_OBJECT_TYPE)
    (default.asScala.toSet ++ added).asJava
  }
}

/** Fails if a type that a connector gets has an OBJECT. */
private object StructOnly {
  def check(dataType: DataType): Unit =
    assert(!dataType.existsRecursively(_.isInstanceOf[SqlObjectType]), dataType.catalogString)

  def check(columns: Array[Column]): Unit = columns.foreach { column =>
    check(column.dataType)
    Option(column.defaultValue).toSeq.flatMap(d => Option(d.getValue) ++ Option(d.getExpression))
      .foreach(check)
    Option(column.columnGenerationExpression).flatMap(g => Option(g.getExpression)).foreach(check)
  }

  def check(expression: V2Expression): Unit = {
    expression match {
      case l: LiteralValue[_] => check(l.dataType)
      case c: V2Cast =>
        check(c.expressionDataType)
        check(c.dataType)
      case v: V2VariantGet => check(v.targetType)
      case _ =>
    }
    expression.children.foreach(check)
  }
}

/** A connector that checks which form of the OBJECT type it gets. */
abstract class CheckingCatalog(acceptsObjects: Boolean) extends InMemoryTableCatalog {
  val readSchemas = mutable.ArrayBuffer.empty[StructType]
  val writeSchemas = mutable.ArrayBuffer.empty[StructType]

  override def capabilities: util.Set[TableCatalogCapability] =
    CheckedForm.capabilities(super.capabilities, acceptsObjects)

  // scalastyle:off argcount
  override protected def newInMemoryTable(
      name: String,
      columns: Array[Column],
      partitioning: Array[Transform],
      properties: util.Map[String, String],
      constraints: Array[Constraint],
      distribution: Distribution,
      ordering: Array[SortOrder],
      requiredNumPartitions: Option[Int],
      advisoryPartitionSize: Option[Long],
      distributionStrictlyRequired: Boolean,
      numRowsPerSplit: Int,
      id: String,
      schemaAlignmentConfig: SchemaAlignmentConfig): InMemoryBaseTable = {
    // scalastyle:on argcount
    CheckedForm.check(columns, acceptsObjects)
    // The V2 expression of a constraint has a STRUCT for every connector.
    constraints.collect { case c: Check => c.predicate }.filter(_ != null)
      .foreach(StructOnly.check)
    new InMemoryTable(name, columns, partitioning, properties, constraints, distribution,
        ordering, requiredNumPartitions, advisoryPartitionSize, distributionStrictlyRequired,
        numRowsPerSplit, id, schemaAlignmentConfig) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new InMemoryScanBuilder(schema(), options) {
          override def pruneColumns(requiredSchema: StructType): Unit = {
            CheckedForm.check(requiredSchema, acceptsObjects)
            readSchemas += requiredSchema
            // As connectors that do not keep NOT NULL.
            super.pruneColumns(requiredSchema.asNullable)
          }
        }

      override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
        CheckedForm.check(info.schema, acceptsObjects)
        writeSchemas += info.schema
        super.newWriteBuilder(info)
      }
    }
  }
}

/** A connector that does not know the OBJECT type. */
class StructOnlyCatalog extends CheckingCatalog(acceptsObjects = false)

/** A connector that supports the OBJECT type. */
class ObjectCatalog extends CheckingCatalog(acceptsObjects = true)

/** The same for a catalog that stages tables. */
abstract class CheckingStagingCatalog(acceptsObjects: Boolean)
  extends StagingInMemoryTableCatalog {

  override def capabilities: util.Set[TableCatalogCapability] =
    CheckedForm.capabilities(super.capabilities, acceptsObjects)

  override def stageCreate(ident: Identifier, tableInfo: TableInfo): StagedTable = {
    CheckedForm.check(tableInfo.columns, acceptsObjects)
    super.stageCreate(ident, tableInfo)
  }

  override def stageReplace(ident: Identifier, tableInfo: TableInfo): StagedTable = {
    CheckedForm.check(tableInfo.columns, acceptsObjects)
    super.stageReplace(ident, tableInfo)
  }

  override def stageCreateOrReplace(ident: Identifier, tableInfo: TableInfo): StagedTable = {
    CheckedForm.check(tableInfo.columns, acceptsObjects)
    super.stageCreateOrReplace(ident, tableInfo)
  }
}

class StructOnlyStagingCatalog extends CheckingStagingCatalog(acceptsObjects = false)

class ObjectStagingCatalog extends CheckingStagingCatalog(acceptsObjects = true)

/** A connector with row-level operations that supports the OBJECT type. */
class ObjectRowLevelCatalog extends InMemoryRowLevelOperationTableCatalog {
  override def capabilities: util.Set[TableCatalogCapability] =
    CheckedForm.capabilities(super.capabilities, acceptsObjects = true)
}

/** What a connector got from push-down. */
class PushDowns(acceptsObjects: Boolean) {
  val predicates = mutable.ArrayBuffer.empty[Predicate]
  // Those that a table with row-level operations gets in `canDeleteWhere`.
  val deletes = mutable.ArrayBuffer.empty[Predicate]
  val extractions = mutable.ArrayBuffer.empty[VariantExtraction]
  val writeSchemas = mutable.ArrayBuffer.empty[StructType]
  @volatile var acceptExtractions = false

  def add(pushed: Array[Predicate]): Unit = {
    // Spark can catch the failure of the check.
    predicates ++= pushed
    if (!acceptsObjects) pushed.foreach(StructOnly.check)
  }

  def addDelete(pushed: Array[Predicate]): Unit = {
    deletes ++= pushed
    if (!acceptsObjects) pushed.foreach(StructOnly.check)
  }

  def add(pushed: Array[VariantExtraction]): Unit = {
    if (!acceptsObjects) pushed.foreach(e => StructOnly.check(e.expectedDataType))
    extractions ++= pushed
  }

  def checkSchema(schema: StructType): Unit = if (!acceptsObjects) StructOnly.check(schema)
}

object PushDowns {
  /** The types that `expression` has for values. */
  def typesOf(expression: V2Expression): Seq[DataType] = {
    val own = expression match {
      case l: LiteralValue[_] => Seq(l.dataType)
      case c: V2Cast => Seq(c.expressionDataType, c.dataType)
      case v: V2VariantGet => Seq(v.targetType)
      case _ => Nil
    }
    own ++ expression.children.flatMap(typesOf)
  }
}

/**
 * Records the V2 predicates and variant extractions that it gets. It evaluates no predicate, so a
 * DELETE changes nothing, and an overwrite only appends.
 */
class V2FilterTable(table: InMemoryTable, pushDowns: PushDowns)
  extends Table with SupportsRead with SupportsWrite with SupportsDeleteV2 {

  override def name: String = table.name
  override def id: String = table.id
  override def columns: Array[Column] = table.columns
  override def capabilities: util.Set[TableCapability] = table.capabilities

  override def canDeleteWhere(predicates: Array[Predicate]): Boolean = {
    pushDowns.add(predicates)
    true
  }
  override def deleteWhere(predicates: Array[Predicate]): Unit = {}

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    pushDowns.writeSchemas += info.schema
    val builder = table.newWriteBuilder(info)
    new WriteBuilder with SupportsOverwriteV2 {
      override def canOverwrite(predicates: Array[Predicate]): Boolean = {
        pushDowns.add(predicates)
        true
      }
      override def overwrite(predicates: Array[Predicate]): WriteBuilder = this
      override def build(): Write = builder.build()
    }
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    record(table.newScanBuilder(options))

  protected def record(scanBuilder: ScanBuilder): ScanBuilder = {
    val builder = scanBuilder.asInstanceOf[SupportsPushDownRequiredColumns]
    new SupportsPushDownV2Filters
        with SupportsPushDownRequiredColumns
        with SupportsPushDownVariantExtractions {
      private var accepted = Seq.empty[VariantExtraction]

      override def pruneColumns(requiredSchema: StructType): Unit = {
        pushDowns.checkSchema(requiredSchema)
        builder.pruneColumns(requiredSchema)
      }
      override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
        pushDowns.add(predicates)
        predicates
      }
      override def pushedPredicates: Array[Predicate] = Array.empty
      override def pushVariantExtractions(all: Array[VariantExtraction]): Array[Boolean] = {
        pushDowns.add(all)
        if (pushDowns.acceptExtractions) accepted = all.toSeq
        all.map(_ => pushDowns.acceptExtractions)
      }
      override def build(): Scan = {
        val scan = builder.build()
        if (accepted.isEmpty) {
          scan
        } else {
          def extracted(column: String): Seq[StructField] =
            accepted.filter(_.columnName.toSeq == Seq(column)).zipWithIndex.map { case (e, i) =>
              StructField(i.toString, e.expectedDataType, nullable = true, e.metadata)
            }
          new Scan {
            override def readSchema: StructType = StructType(scan.readSchema.map { field =>
              val fields = extracted(field.name)
              if (fields.isEmpty) field else field.copy(dataType = StructType(fields))
            })
          }
        }
      }
    }
  }
}

/** The same with group-based row-level operations. It rejects each DELETE by predicates. */
class RowLevelV2FilterTable(table: InMemoryRowLevelOperationTable, pushDowns: PushDowns)
  extends V2FilterTable(table, pushDowns) with SupportsRowLevelOperations {

  override def canDeleteWhere(predicates: Array[Predicate]): Boolean = {
    pushDowns.addDelete(predicates)
    false
  }

  override def newRowLevelOperationBuilder(info: RowLevelOperationInfo): RowLevelOperationBuilder =
    () => {
      val operation = table.newRowLevelOperationBuilder(info).build()
      new RowLevelOperation {
        override def command: RowLevelOperation.Command = operation.command
        override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
          record(operation.newScanBuilder(options))
        override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
          operation.newWriteBuilder(info)
      }
    }
}

/** The same for continuous reads, which return no rows. */
class ContinuousV2FilterTable(table: InMemoryTable, pushDowns: PushDowns)
  extends V2FilterTable(table, pushDowns) {

  override def capabilities: util.Set[TableCapability] =
    util.EnumSet.of(TableCapability.CONTINUOUS_READ, TableCapability.STREAMING_FILTER_PUSHDOWN)

  override protected def record(scanBuilder: ScanBuilder): ScanBuilder = {
    val builder = super.record(scanBuilder).asInstanceOf[SupportsPushDownV2Filters]
    new SupportsPushDownV2Filters {
      override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] =
        builder.pushPredicates(predicates)
      override def pushedPredicates: Array[Predicate] = builder.pushedPredicates
      override def build(): Scan = new Scan {
        override def readSchema: StructType = CatalogV2Util.v2ColumnsToStructType(columns)
        override def toContinuousStream(checkpointLocation: String): ContinuousStream =
          new EmptyContinuousStream
      }
    }
  }
}

class EmptyContinuousStream extends ContinuousStream {
  override def initialOffset: Offset = LongOffset(0)
  override def deserializeOffset(json: String): Offset = LongOffset(json.toLong)
  override def mergeOffsets(offsets: Array[PartitionOffset]): Offset = LongOffset(0)
  override def planInputPartitions(start: Offset): Array[InputPartition] = Array.empty
  override def createContinuousReaderFactory: ContinuousPartitionReaderFactory =
    _ => throw new UnsupportedOperationException("There are no partitions.")
  override def commit(end: Offset): Unit = {}
  override def stop(): Unit = {}
}

object V2FilterCatalog {
  // Table properties.
  val RowLevel = "row-level"
  val Continuous = "continuous"
}

trait V2FilterCatalog extends InMemoryTableCatalog {
  def pushDowns: PushDowns

  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    if (tableInfo.properties.containsKey(V2FilterCatalog.RowLevel)) {
      val table = InMemoryRowLevelOperationTable.withColumns(
        s"$name.$ident", tableInfo.columns, tableInfo.partitions, tableInfo.properties)
      tables.put(ident, table)
      table
    } else {
      super.createTable(ident, tableInfo)
    }
  }

  override def loadTable(ident: Identifier): Table = super.loadTable(ident) match {
    case table: InMemoryRowLevelOperationTable => new RowLevelV2FilterTable(table, pushDowns)
    case table: InMemoryTable if table.properties.containsKey(V2FilterCatalog.Continuous) =>
      new ContinuousV2FilterTable(table, pushDowns)
    case table: InMemoryTable => new V2FilterTable(table, pushDowns)
  }

  override def loadTable(ident: Identifier, privileges: util.Set[TableWritePrivilege]): Table =
    loadTable(ident)
}

/** A connector with V2 predicates that does not know the OBJECT type. */
class StructOnlyV2FilterCatalog extends V2FilterCatalog {
  override val pushDowns: PushDowns = new PushDowns(acceptsObjects = false)
}

/** A connector with V2 predicates that supports the OBJECT type. */
class ObjectV2FilterCatalog extends ObjectCatalog with V2FilterCatalog {
  override val pushDowns: PushDowns = new PushDowns(acceptsObjects = true)
}

/** The same without a catalog, for an empty table. */
class V2FilterSource extends TableProvider {
  override def supportsExternalMetadata: Boolean = true
  override def inferSchema(options: CaseInsensitiveStringMap): StructType = new StructType()
  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: util.Map[String, String]): Table = {
    val table = new InMemoryTable(
      "t", CatalogV2Util.structTypeToV2Columns(schema), partitioning, properties)
    new V2FilterTable(table, V2FilterSource.pushDowns)
  }
}

object V2FilterSource {
  val pushDowns = new PushDowns(acceptsObjects = true)
}

/** A connector with join push-down that supports the OBJECT type. */
class ObjectJoinCatalog extends InMemoryTableWithJoinAndSampleCatalog {
  override def capabilities: util.Set[TableCatalogCapability] =
    CheckedForm.capabilities(super.capabilities, acceptsObjects = true)
}

/** A catalog with views that supports the OBJECT type. */
class ObjectRelationCatalog extends InMemoryRelationCatalog {
  override def capabilities: util.Set[TableCatalogCapability] =
    util.EnumSet.of(TableCatalogCapability.SUPPORTS_OBJECT_TYPE)
}

/** A connector that has no place for the metadata of columns and nested fields. */
class MetadataDroppingCatalog extends StructOnlyCatalog {
  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    val columns = tableInfo.columns.map { c =>
      Column.create(
        c.name, withoutMetadata(c.dataType), c.nullable, c.comment, c.defaultValue, null)
    }
    super.createTable(ident, new TableInfo.Builder()
      .withColumns(columns)
      .withPartitions(tableInfo.partitions)
      .withProperties(tableInfo.properties)
      .build())
  }

  private def withoutMetadata(dataType: DataType): DataType = dataType.transformRecursively {
    case StructType(fields) => StructType(fields.map { f =>
      f.copy(dataType = withoutMetadata(f.dataType), metadata = Metadata.empty)
    })
  }
}

/** A connector that reads and writes through the V1 API. */
abstract class V1CheckingCatalog(acceptsObjects: Boolean) extends InMemoryTableCatalog {
  override def capabilities: util.Set[TableCatalogCapability] =
    CheckedForm.capabilities(super.capabilities, acceptsObjects)

  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    CheckedForm.check(tableInfo.columns, acceptsObjects)
    val table = new Table with SupportsRead with SupportsWrite {
      override def name: String = ident.toString
      override def columns: Array[Column] = tableInfo.columns
      override def capabilities: util.Set[TableCapability] =
        util.EnumSet.of(TableCapability.BATCH_READ, TableCapability.V1_BATCH_WRITE,
          TableCapability.TRUNCATE)
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        () => new V1Scan {
          override def readSchema: StructType = V1CheckingCatalog.lastWrite._1
          override def toV1TableScan[T <: BaseRelation with TableScan](context: SQLContext): T =
            new BaseRelation with TableScan {
              override def sqlContext: SQLContext = context
              override def schema: StructType = readSchema
              override def buildScan(): RDD[Row] =
                context.sparkContext.parallelize(V1CheckingCatalog.lastWrite._2.toSeq)
            }.asInstanceOf[T]
        }
      override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
        CheckedForm.check(info.schema, acceptsObjects)
        new WriteBuilder with SupportsTruncate {
          // Each write replaces the rows.
          override def truncate(): WriteBuilder = this
          override def build(): Write = new V1Write {
            override def toInsertableRelation: InsertableRelation = (data: DataFrame, _: Boolean) =>
              V1CheckingCatalog.lastWrite = (data.schema, data.collect())
          }
        }
      }
    }
    tables.put(ident, table)
    table
  }
}

class V1StructOnlyCatalog extends V1CheckingCatalog(acceptsObjects = false)

class V1ObjectCatalog extends V1CheckingCatalog(acceptsObjects = true)

object V1CheckingCatalog {
  @volatile var lastWrite: (StructType, Array[Row]) = _
}

/** An extension that forwards everything to the session catalog, like those of table formats. */
class PassThroughExtension extends DelegatingCatalogExtension
