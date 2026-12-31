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
import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.catalog.constraints.{Check, Constraint}
import org.apache.spark.sql.connector.distributions.Distribution
import org.apache.spark.sql.connector.expressions.{Cast => V2Cast, Expression => V2Expression, LiteralValue, SortOrder, Transform, VariantGet => V2VariantGet}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters, SupportsPushDownVariantExtractions, V1Scan, VariantExtraction}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, V1Write, Write, WriteBuilder}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig
import org.apache.spark.sql.sources.{BaseRelation, InsertableRelation, TableScan}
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
    .set("spark.sql.catalog.filtercat", classOf[StructOnlyV2FilterCatalog].getName)
    .set("spark.sql.catalog.dropcat", classOf[MetadataDroppingCatalog].getName)
    .set("spark.sql.catalog.v1cat", classOf[V1StructOnlyCatalog].getName)
    .set("spark.sql.catalog.relationcat", classOf[InMemoryRelationCatalog].getName)
    .set("spark.sql.catalog.rowcat", classOf[InMemoryRowLevelOperationTableCatalog].getName)

  private def columnTypes(table: String): Map[String, String] =
    sql(s"DESCRIBE TABLE $table").collect().map(r => r.getString(0) -> r.getString(1)).toMap

  /** The columns as the catalog has them. */
  private def storedColumns(catalog: String, table: String): Map[String, Column] =
    spark.sessionState.catalogManager.catalog(catalog).asInstanceOf[TableCatalog]
      .loadTable(Identifier.of(Array("ns"), table)).columns().map(c => c.name -> c).toMap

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
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          sql(s"""CREATE TABLE $t (
                 |  id INT,
                 |  o OBJECT<t TIMESTAMP> DEFAULT object('t', $ts),
                 |  n OBJECT<p OBJECT<t TIMESTAMP>> DEFAULT object('P', object('T', $ts)),
                 |  s STRING DEFAULT CAST(object('t', $ts) AS STRING),
                 |  c OBJECT<t TIMESTAMP>,
                 |  h OBJECT<c CHAR(3), t TIMESTAMP> DEFAULT object('c', 'a', 't', $ts),
                 |  r STRUCT<t: TIMESTAMP> DEFAULT named_struct('t', $ts),
                 |  CONSTRAINT k CHECK (
                 |    id = 1 OR CAST(c AS STRING) <> CAST(object('t', $ts) AS STRING))) USING foo
                 |""".stripMargin)
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          sql(s"INSERT INTO $t (id) VALUES (1)")
          checkAnswer(
            sql(s"SELECT o.t = r.t, n.p.t = r.t, s = CAST(r AS STRING), h.t = r.t, h.c, c, " +
              s"CAST(r AS STRING) FROM $t"),
            Row(true, true, true, true, "a  ", null, "{2020-01-01 08:00:00}"))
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
               |  b BOOLEAN GENERATED ALWAYS AS (c.x = 'a  ')) USING foo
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

  test("SPARK-63486: CTAS and RTAS with a staging catalog") {
    val t = "stagingcat.ns.t"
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

  test("SPARK-63486: pushed expressions do not have an OBJECT") {
    val t = "filtercat.ns.t"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT>, l ARRAY<OBJECT<a INT>>, v VARIANT) USING foo")
      sql(s"INSERT INTO $t SELECT id, object('a', id), array(object('a', id)), " +
        "parse_json(concat('{\"x\": {\"y\": ', id, '}}')) FROM VALUES (1), (2), (3) AS s(id)")
      val catalog = spark.sessionState.catalogManager.catalog("filtercat")
        .asInstanceOf[StructOnlyV2FilterCatalog]
      val objects = (1 to 20 by 2).map(i => s"object('a', $i)")
      Seq(
        "o = object('a', 1)" -> Seq(1),
        s"o IN (${objects.take(3).mkString(", ")})" -> Seq(1, 3),
        s"o IN (${(objects :+ "object('a', 21)").mkString(", ")})" -> Seq(1, 3),
        "l = array(object('a', 2))" -> Seq(2),
        "CAST(o AS STRING) = '{3}'" -> Seq(3),
        "CAST(o AS STRUCT<b: INT>) = named_struct('b', 3)" -> Seq(3),
        "variant_get(v, '$.x', 'OBJECT<y INT>') = object('y', 2)" -> Seq(2),
        "variant_get(v, '$.x', 'OBJECT<y INT>') IS NOT NULL" -> Seq(1, 2, 3)
      ).foreach { case (filter, expected) =>
        catalog.pushed.clear()
        checkAnswer(sql(s"SELECT id FROM $t WHERE $filter AND id < 10"), expected.map(Row(_)))
        assert(catalog.pushed.exists(_.toString.contains("id < 10")), filter)
      }
      catalog.pushed.clear()
      checkAnswer(
        sql(s"SELECT id, o.a FROM $t WHERE o.a = 1 AND o IS NOT NULL"), Row(1, 1))
      assert(catalog.pushed.exists(_.toString.contains("o.a = 1")))

      withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "true") {
        catalog.extractions.clear()
        checkAnswer(
          sql(s"SELECT try_variant_get(v, '$$.x', 'OBJECT<y INT>') FROM $t WHERE id = 1"),
          Row(Row(1)))
        assert(catalog.extractions.isEmpty)
        checkAnswer(sql(s"SELECT try_variant_get(v, '$$.x.y', 'INT') FROM $t WHERE id = 1"), Row(1))
        assert(catalog.extractions.map(_.expectedDataType).toSet === Set(IntegerType))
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
    withTable("dropcat.ns.t", "dropcat.ns.t2", "dropcat.ns.t3") {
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
    val catalog = spark.sessionState.catalogManager.catalog("relationcat")
      .asInstanceOf[InMemoryRelationCatalog]
    def stored: View = catalog.loadView(Identifier.of(Array("ns"), "v"))
    val structType = new StructType().add("a", IntegerType, nullable = false)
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
    withView("relationcat.ns.v") {
      sql("CREATE VIEW relationcat.ns.v AS SELECT object('a', 1) AS o, array(object('a', 2)) AS l")
      def checkView(): Unit = {
        assert(stored.columns.map(_.dataType) ===
          Array(structType, ArrayType(structType, containsNull = false)))
        val df = sql("SELECT * FROM relationcat.ns.v")
        checkAnswer(df, Row(Row(1), Seq(Row(2))))
        assert(df.schema("o").dataType.isInstanceOf[SqlObjectType])
        assert(columnTypes("relationcat.ns.v") ===
          Map("o" -> "object<a:int>", "l" -> "array<object<a:int>>"))
        assert(spark.catalog.listColumns("relationcat.ns.v").collect().map(_.dataType) ===
          Array("object<a:int>", "array<object<a:int>>"))
      }
      checkView()
      sql("ALTER VIEW relationcat.ns.v SET TBLPROPERTIES ('p' = 'q')")
      checkView()
      sql("ALTER VIEW relationcat.ns.v AS SELECT object('a', 1) AS o, array(object('a', 2)) AS l")
      checkView()
    }
  }

  test("SPARK-63486: V1 reads and writes have a STRUCT") {
    val t = "v1cat.ns.t"
    withTable(t) {
      sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT, l ARRAY<OBJECT<x INT>>>) USING foo")
      sql(s"INSERT INTO $t VALUES (1, object('a', 1, 'l', array(object('x', 2)))), (2, NULL)")
      val (schema, written) = V1StructOnlyCatalog.lastWrite
      assert(DataType.equalsIgnoreNullability(
        schema("o").dataType,
        new StructType().add("a", IntegerType)
          .add("l", ArrayType(new StructType().add("x", IntegerType)))))
      assert(written.toSet === Set(Row(1, Row(1, Seq(Row(2)))), Row(2, null)))
      checkAnswer(sql(s"SELECT * FROM $t"), Seq(Row(1, Row(1, Seq(Row(2)))), Row(2, null)))
      checkAnswer(sql(s"SELECT o.l FROM $t WHERE o.a = 1"), Row(Seq(Row(2))))
      assert(spark.table(t).schema("o").dataType.isInstanceOf[SqlObjectType])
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
    }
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

/** A connector that does not know the OBJECT type. */
class StructOnlyCatalog extends InMemoryTableCatalog {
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
    StructOnly.check(columns)
    constraints.collect { case c: Check => c.predicate }.filter(_ != null)
      .foreach(StructOnly.check)
    new InMemoryTable(name, columns, partitioning, properties, constraints, distribution,
        ordering, requiredNumPartitions, advisoryPartitionSize, distributionStrictlyRequired,
        numRowsPerSplit, id, schemaAlignmentConfig) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new InMemoryScanBuilder(schema(), options) {
          override def pruneColumns(requiredSchema: StructType): Unit = {
            StructOnly.check(requiredSchema)
            // As connectors that do not keep NOT NULL.
            super.pruneColumns(requiredSchema.asNullable)
          }
        }

      override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
        StructOnly.check(info.schema)
        super.newWriteBuilder(info)
      }
    }
  }
}

/** The same for a catalog that stages tables. */
class StructOnlyStagingCatalog extends StagingInMemoryTableCatalog {
  override def stageCreate(ident: Identifier, tableInfo: TableInfo): StagedTable = {
    StructOnly.check(tableInfo.columns)
    super.stageCreate(ident, tableInfo)
  }

  override def stageReplace(ident: Identifier, tableInfo: TableInfo): StagedTable = {
    StructOnly.check(tableInfo.columns)
    super.stageReplace(ident, tableInfo)
  }

  override def stageCreateOrReplace(ident: Identifier, tableInfo: TableInfo): StagedTable = {
    StructOnly.check(tableInfo.columns)
    super.stageCreateOrReplace(ident, tableInfo)
  }
}

/** The same for a connector that gets V2 predicates and variant extractions. */
class StructOnlyV2FilterCatalog extends InMemoryTableCatalog {
  val pushed = mutable.ArrayBuffer.empty[Predicate]
  val extractions = mutable.ArrayBuffer.empty[VariantExtraction]

  override def loadTable(ident: Identifier): Table = {
    val table = super.loadTable(ident).asInstanceOf[InMemoryTable]
    new Table with SupportsRead with SupportsWrite {
      override def name: String = table.name
      override def columns: Array[Column] = table.columns
      override def capabilities: util.Set[TableCapability] = table.capabilities
      override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
        table.newWriteBuilder(info)
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
        val builder = table.newScanBuilder(options).asInstanceOf[SupportsPushDownRequiredColumns]
        new SupportsPushDownV2Filters
            with SupportsPushDownRequiredColumns
            with SupportsPushDownVariantExtractions {
          override def pruneColumns(requiredSchema: StructType): Unit =
            builder.pruneColumns(requiredSchema)
          override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
            predicates.foreach(StructOnly.check)
            pushed ++= predicates
            predicates
          }
          override def pushedPredicates: Array[Predicate] = Array.empty
          override def pushVariantExtractions(all: Array[VariantExtraction]): Array[Boolean] = {
            all.foreach(e => StructOnly.check(e.expectedDataType))
            extractions ++= all
            all.map(_ => false)
          }
          override def build(): Scan = builder.build()
        }
      }
    }
  }
}

/** A connector that supports the OBJECT type. */
class ObjectCatalog extends InMemoryTableCatalog {
  override def capabilities: util.Set[TableCatalogCapability] =
    (super.capabilities.asScala.toSet + TableCatalogCapability.SUPPORTS_OBJECT_TYPE).asJava
}

/** A connector that has no place for the metadata of columns and nested fields. */
class MetadataDroppingCatalog extends StructOnlyCatalog {
  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    val columns = tableInfo.columns.map { c =>
      Column.create(c.name, c.dataType, c.nullable, c.comment, c.defaultValue, null)
    }
    super.createTable(ident, new TableInfo.Builder()
      .withColumns(columns)
      .withPartitions(tableInfo.partitions)
      .withProperties(tableInfo.properties)
      .build())
  }
}

/** A connector that reads and writes through the V1 API and does not know the OBJECT type. */
class V1StructOnlyCatalog extends InMemoryTableCatalog {
  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    StructOnly.check(tableInfo.columns)
    val table = new Table with SupportsRead with SupportsWrite {
      override def name: String = ident.toString
      override def columns: Array[Column] = tableInfo.columns
      override def capabilities: util.Set[TableCapability] =
        util.EnumSet.of(TableCapability.BATCH_READ, TableCapability.V1_BATCH_WRITE)
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        () => new V1Scan {
          override def readSchema: StructType = V1StructOnlyCatalog.lastWrite._1
          override def toV1TableScan[T <: BaseRelation with TableScan](context: SQLContext): T =
            new BaseRelation with TableScan {
              override def sqlContext: SQLContext = context
              override def schema: StructType = readSchema
              override def buildScan(): RDD[Row] =
                context.sparkContext.parallelize(V1StructOnlyCatalog.lastWrite._2.toSeq)
            }.asInstanceOf[T]
        }
      override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
        StructOnly.check(info.schema)
        new WriteBuilder {
          override def build(): Write = new V1Write {
            override def toInsertableRelation: InsertableRelation = (data: DataFrame, _: Boolean) =>
              V1StructOnlyCatalog.lastWrite = (data.schema, data.collect())
          }
        }
      }
    }
    tables.put(ident, table)
    table
  }
}

object V1StructOnlyCatalog {
  @volatile var lastWrite: (StructType, Array[Row]) = _
}

/** An extension that forwards everything to the session catalog, like those of table formats. */
class PassThroughExtension extends DelegatingCatalogExtension
