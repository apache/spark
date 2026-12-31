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

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.distributions.Distribution
import org.apache.spark.sql.connector.expressions.{SortOrder, Transform}
import org.apache.spark.sql.connector.read.{ScanBuilder, V1Scan}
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
    withTable("dropcat.ns.t", "dropcat.ns.t2") {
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
    Option(column.defaultValue).flatMap(d => Option(d.getValue)).foreach(v => check(v.dataType))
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
    new InMemoryTable(name, columns, partitioning, properties, constraints, distribution,
        ordering, requiredNumPartitions, advisoryPartitionSize, distributionStrictlyRequired,
        numRowsPerSplit, id, schemaAlignmentConfig) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new InMemoryScanBuilder(schema(), options) {
          override def pruneColumns(requiredSchema: StructType): Unit = {
            StructOnly.check(requiredSchema)
            super.pruneColumns(requiredSchema)
          }
        }

      override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
        StructOnly.check(info.schema)
        super.newWriteBuilder(info)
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
      Column.create(c.name, c.dataType, c.nullable, c.comment, null)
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
