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

package org.apache.spark.sql.connector

import java.util

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.{Identifier, MetadataColumn, SupportsMetadataColumns, SupportsRead, TableCapability}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.connector.read.{LocalScan, Scan, ScanBuilder, SupportsPushDownRequiredColumns}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.functions.{col, struct}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, DataType, IntegerType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class MetadataColumnSuite extends DatasourceV2SQLBase {
  import testImplicits._

  private val tbl = "testcat.t"

  private def prepareTable(): Unit = {
    sql(s"CREATE TABLE $tbl (id bigint, data string) PARTITIONED BY (bucket(4, id), id)")
    sql(s"INSERT INTO $tbl VALUES (1, 'a'), (2, 'b'), (3, 'c')")
  }

  test("SPARK-31255: Project a metadata column") {
    withTable(tbl) {
      prepareTable()
      val sqlQuery = sql(s"SELECT id, data, index, _partition FROM $tbl")
      val dfQuery = spark.table(tbl).select("id", "data", "index", "_partition")

      Seq(sqlQuery, dfQuery).foreach { query =>
        checkAnswer(query, Seq(Row(1, "a", 0, "1/1"), Row(2, "b", 0, "2/2"), Row(3, "c", 0, "3/3")))
      }
    }
  }

  test("a pruned scan keeps first-class CHAR when only a metadata column has that type") {
    val table = new SupportsRead with SupportsMetadataColumns {
      override def name(): String = "char_metadata"
      override def schema(): StructType = new StructType().add("id", IntegerType)
      override def capabilities(): util.Set[TableCapability] =
        util.EnumSet.of(TableCapability.BATCH_READ)
      override def metadataColumns(): Array[MetadataColumn] = Array(new MetadataColumn {
        override def name(): String = "tag"
        override def dataType(): DataType = CharType(3)
      })
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new SupportsPushDownRequiredColumns {
          private var required = schema()
          override def pruneColumns(requiredSchema: StructType): Unit = required = requiredSchema
          override def build(): Scan = new LocalScan {
            override def readSchema(): StructType = required
            override def rows(): Array[InternalRow] = Array(InternalRow.fromSeq(required.map {
              case f if f.name == "tag" => UTF8String.fromString("x  ")
              case _ => 1
            }))
          }
        }
    }

    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val df = Dataset.ofRows(spark, DataSourceV2Relation.create(table, None, None))
      val query = df.select(df.metadataColumn("tag"))
      assert(query.schema("tag").dataType === CharType(3))
      val scan = query.queryExecution.optimizedPlan.collectFirst {
        case r: DataSourceV2ScanRelation => r
      }.get
      assert(scan.output.map(_.dataType) === Seq(CharType(3)))
      checkAnswer(query, Row("x  "))
    }
  }

  test("SPARK-31255: Projects data column when metadata column has the same name") {
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (index bigint, data string) PARTITIONED BY (bucket(4, index), index)")
      sql(s"INSERT INTO $tbl VALUES (3, 'c'), (2, 'b'), (1, 'a')")

      val sqlQuery = sql(s"SELECT index, data, _partition FROM $tbl")
      val dfQuery = spark.table(tbl).select("index", "data", "_partition")

      Seq(sqlQuery, dfQuery).foreach { query =>
        checkAnswer(query, Seq(Row(3, "c", "3/3"), Row(2, "b", "2/2"), Row(1, "a", "1/1")))
      }
    }
  }

  test("SPARK-31255: * expansion does not include metadata columns") {
    withTable(tbl) {
      prepareTable()
      val sqlQuery = sql(s"SELECT * FROM $tbl")
      val dfQuery = spark.table(tbl)

      Seq(sqlQuery, dfQuery).foreach { query =>
        checkAnswer(query, Seq(Row(1, "a"), Row(2, "b"), Row(3, "c")))
      }
    }
  }

  test("SPARK-31255: metadata column should only be produced when necessary") {
    withTable(tbl) {
      prepareTable()
      val sqlQuery = sql(s"SELECT * FROM $tbl WHERE index = 0")
      val dfQuery = spark.table(tbl).filter("index = 0")

      Seq(sqlQuery, dfQuery).foreach { query =>
        assert(query.schema.fieldNames.toSeq == Seq("id", "data"))
      }
    }
  }

  test("SPARK-34547: metadata columns are resolved last") {
    withTable(tbl) {
      prepareTable()
      withTempView("v") {
        sql(s"CREATE TEMPORARY VIEW v AS SELECT * FROM " +
          s"VALUES (1, -1), (2, -2), (3, -3) AS v(id, index)")

        val sqlQuery = sql(s"SELECT $tbl.id, v.id, data, index, $tbl.index, v.index " +
          s"FROM $tbl JOIN v WHERE $tbl.id = v.id")
        val tableDf = spark.table(tbl)
        val viewDf = spark.table("v")
        val dfQuery = tableDf.join(viewDf, tableDf.col("id") === viewDf.col("id"))
          .select(s"$tbl.id", "v.id", "data", "index", s"$tbl.index", "v.index")

        Seq(sqlQuery, dfQuery).foreach { query =>
          checkAnswer(query,
            Seq(
              Row(1, 1, "a", -1, 0, -1),
              Row(2, 2, "b", -2, 0, -2),
              Row(3, 3, "c", -3, 0, -3)
            )
          )
        }
      }
    }
  }

  test("SPARK-34555: Resolve DataFrame metadata column") {
    withTable(tbl) {
      prepareTable()
      val table = spark.table(tbl)
      val dfQuery = table.select(
        table.col("id"),
        table.col("data"),
        table.col("index"),
        table.col("_partition")
      )

      checkAnswer(
        dfQuery,
        Seq(Row(1, "a", 0, "1/1"), Row(2, "b", 0, "2/2"), Row(3, "c", 0, "3/3"))
      )
    }
  }

  test("SPARK-34923: propagate metadata columns through Project") {
    withTable(tbl) {
      prepareTable()
      checkAnswer(
        spark.table(tbl).select("id", "data").select("index", "_partition"),
        Seq(Row(0, "1/1"), Row(0, "2/2"), Row(0, "3/3"))
      )
    }
  }

  test("SPARK-34923: do not propagate metadata columns through View") {
    val view = "view"
    withTable(tbl) {
      withTempView(view) {
        prepareTable()
        sql(s"CACHE TABLE $view AS SELECT * FROM $tbl")
        assertThrows[AnalysisException] {
          sql(s"SELECT index, _partition FROM $view")
        }
      }
    }
  }

  test("SPARK-34923: propagate metadata columns through Filter") {
    withTable(tbl) {
      prepareTable()
      val sqlQuery = sql(s"SELECT id, data, index, _partition FROM $tbl WHERE id > 1")
      val dfQuery = spark.table(tbl).where("id > 1").select("id", "data", "index", "_partition")

      Seq(sqlQuery, dfQuery).foreach { query =>
        checkAnswer(query, Seq(Row(2, "b", 0, "2/2"), Row(3, "c", 0, "3/3")))
      }
    }
  }

  test("SPARK-34923: propagate metadata columns through Sort") {
    withTable(tbl) {
      prepareTable()
      val sqlQuery = sql(s"SELECT id, data, index, _partition FROM $tbl ORDER BY id")
      val dfQuery = spark.table(tbl).orderBy("id").select("id", "data", "index", "_partition")

      Seq(sqlQuery, dfQuery).foreach { query =>
        checkAnswer(query, Seq(Row(1, "a", 0, "1/1"), Row(2, "b", 0, "2/2"), Row(3, "c", 0, "3/3")))
      }
    }
  }

  test("SPARK-34923: propagate metadata columns through RepartitionBy") {
    withTable(tbl) {
      prepareTable()
      val sqlQuery = sql(
        s"SELECT /*+ REPARTITION_BY_RANGE(3, id) */ id, data, index, _partition FROM $tbl")
      val dfQuery = spark.table(tbl).repartitionByRange(3, $"id")
        .select("id", "data", "index", "_partition")

      Seq(sqlQuery, dfQuery).foreach { query =>
        checkAnswer(query, Seq(Row(1, "a", 0, "1/1"), Row(2, "b", 0, "2/2"), Row(3, "c", 0, "3/3")))
      }
    }
  }

  test("SPARK-34923: propagate metadata columns through SubqueryAlias") {
    val sbq = "sbq"
    withTable(tbl) {
      prepareTable()
      val sqlQuery = sql(
        s"SELECT $sbq.id, $sbq.data, $sbq.index, $sbq._partition FROM $tbl $sbq")
      val dfQuery = spark.table(tbl).as(sbq).select(
        s"$sbq.id", s"$sbq.data", s"$sbq.index", s"$sbq._partition")

      Seq(sqlQuery, dfQuery).foreach { query =>
        checkAnswer(query, Seq(Row(1, "a", 0, "1/1"), Row(2, "b", 0, "2/2"), Row(3, "c", 0, "3/3")))
      }

      // Metadata columns are propagated through SubqueryAlias even if child is not a leaf node.
      checkAnswer(
        sql(s"SELECT $sbq.index FROM (SELECT id FROM $tbl) $sbq"),
        Seq(Row(0), Row(0), Row(0))
      )
      checkAnswer(
        spark.table(tbl).select($"id").as(sbq).select(s"$sbq.index"),
        Seq(Row(0), Row(0), Row(0))
      )
    }
  }

  test("ambiguous metadata columns after join with SubqueryAlias") {
    val tbl2 = "testcat.t2"
    withTable(tbl, tbl2) {
      prepareTable()
      sql(s"CREATE TABLE $tbl2 (id2 bigint, value string) PARTITIONED BY (bucket(4, id2), id2)")
      sql(s"INSERT INTO $tbl2 VALUES (1, 'x'), (2, 'y'), (3, 'z')")

      // Both tables have 'index' metadata column. When joined and aliased,
      // accessing 'j.index' is ambiguous.
      val ambiguousError = intercept[AnalysisException] {
        sql(s"SELECT j.index FROM ($tbl JOIN $tbl2 ON $tbl.id = $tbl2.id2) AS j")
      }
      assert(ambiguousError.getMessage.contains("ambiguous"))

      // Accessing with the original table qualifier works without alias.
      checkAnswer(
        sql(s"SELECT t.index, t2.index FROM $tbl AS t JOIN $tbl2 AS t2 ON t.id = t2.id2"),
        Seq(Row(0, 0), Row(0, 0), Row(0, 0))
      )

      // Accessing non-ambiguous columns through SubqueryAlias works fine
      checkAnswer(
        sql(s"SELECT j.data, j.value FROM ($tbl JOIN $tbl2 ON $tbl.id = $tbl2.id2) AS j"),
        Seq(Row("a", "x"), Row("b", "y"), Row("c", "z"))
      )
    }
  }

  test("SPARK-40149: select outer join metadata columns with DataFrame API") {
    val df1 = Seq(1 -> "a").toDF("k", "v").as("left")
    val df2 = Seq(1 -> "b").toDF("k", "v").as("right")
    val dfQuery = df1.join(df2, "k", "outer")
      .withColumn("left_all", struct($"left.*"))
      .withColumn("right_all", struct($"right.*"))
    checkAnswer(dfQuery, Row(1, "a", "b", Row(1, "a"), Row(1, "b")))
  }

  test("SPARK-40429: Only set KeyGroupedPartitioning when the referenced column is in the output") {
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (id bigint, data string) PARTITIONED BY (id)")
      sql(s"INSERT INTO $tbl VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      checkAnswer(
        spark.table(tbl).select("index", "_partition"),
        Seq(Row(0, "3"), Row(0, "2"), Row(0, "1"))
      )

      checkAnswer(
        spark.table(tbl).select("id", "index", "_partition"),
        Seq(Row(3, 0, "3"), Row(2, 0, "2"), Row(1, 0, "1"))
      )
    }
  }

  test("SPARK-41660: only propagate metadata columns if they are used") {
    withTable(tbl) {
      prepareTable()
      val df = sql(s"SELECT t2.id FROM $tbl t1 JOIN $tbl t2 USING (id)")
      val scans = df.logicalPlan.collect {
        case d: DataSourceV2Relation => d
      }
      assert(scans.length == 2)
      scans.foreach { scan =>
        // The query only access join hidden columns, and scan nodes should not expose its metadata
        // columns.
        assert(scan.output.map(_.name) == Seq("id", "data"))
      }
    }
  }

  test("SPARK-42683: Project a metadata column by its logical name - table schema conflict") {
    withTable(tbl) {
      sql(s"CREATE TABLE $tbl (index bigint, data string) PARTITIONED BY (bucket(4, index), index)")
      sql(s"INSERT INTO $tbl VALUES (1, 'a'), (2, 'b'), (3, 'c')")

      val df = sql(s"select * from $tbl")
      checkAnswer(
        df.select(df.metadataColumn("index")),
        Seq(Row(0), Row(0), Row(0)))
    }
  }

  test("SPARK-42683: Project a metadata column by its logical name - no conflict") {
    withTable(tbl) {
      prepareTable()

      val df = sql(s"select * from $tbl")
      checkAnswer(
        df.select(df.metadataColumn("index")),
        Seq(Row(0), Row(0), Row(0)))
    }
  }

  test("SPARK-42683: Project a metadata column by its logical name - manually renamed") {
    withTable(tbl) {
      prepareTable()
      val baseDf = sql(s"select index from $tbl")

      // If the user renames a metadata column
      var df = baseDf.select(col("index").as("renamed"))
      checkAnswer(
        df.select(df.metadataColumn("index")),
        Seq(Row(0), Row(0), Row(0)))

      df = baseDf.withColumnRenamed("index", "renamed")
      checkAnswer(
        df.select(df.metadataColumn("index")),
        Seq(Row(0), Row(0), Row(0)))
    }
  }
  test("SPARK-42683: Project a metadata column by its logical name - column not found") {
    withTable(tbl) {
      prepareTable()
      val df = sql(s"select index from $tbl")

      // Not a column at all
      checkError(
        exception = intercept[AnalysisException] {
          df.metadataColumn("foo")
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> "`foo`", "proposal" -> "`index`, `_partition`"),
        queryContext = Array(ExpectedContext("select index from testcat.t", 0, 26)))

      // Name exists, but does not reference a metadata column
      checkError(
        exception = intercept[AnalysisException] {
          df.metadataColumn("data")
        },
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        parameters = Map("objectName" -> "`data`", "proposal" -> "`index`, `_partition`"),
        queryContext = Array(ExpectedContext("select index from testcat.t", 0, 26)))
    }
  }

  test("SPARK-42683: Project a metadata column by its logical name - project conflict") {
    withTable(tbl) {
      prepareTable()

      val df = sql(s"select * from $tbl").select(col("data").as("index"))
      checkAnswer(
        df.withColumn("real_index", df.metadataColumn("index")),
        Seq(Row("a", 0), Row("b", 0), Row("c", 0)))
    }
  }

  test("SPARK-43030: deduplicate relations with metadata columns") {
    withTable(tbl) {
      prepareTable()
      val df = spark.table(tbl)
      val unioned = df.filter($"id" > 2).select("id", "index").union(
        df.select("id", "index"))
      checkAnswer(unioned, Seq(Row(3, 0), Row(1, 0), Row(2, 0), Row(3, 0)))
      val relations = unioned.logicalPlan.collect {
        case r: DataSourceV2Relation => r
      }
      assert(relations.length == 2)
      assert(relations(0).output != relations(1).output)
    }
  }

  test("SPARK-56132: streaming read of metadata columns from V2 source") {
    withTable(tbl) {
      prepareTable()
      withTempDir { checkpointDir =>
        // "index" is a metadata column (not in the table schema); "id" and "data" are data columns.
        val df = spark.readStream.table(tbl).select("id", "data", "index")
        val q = df.writeStream
          .format("memory")
          .queryName("result_56132")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .start()
        try {
          q.processAllAvailable()
          val result = spark.table("result_56132")
          // Verify data columns arrive correctly and index (metadata) is non-null.
          checkAnswer(result.select("id", "data").orderBy("id"),
            Seq(Row(1, "a"), Row(2, "b"), Row(3, "c")))
          assert(result.select("index").collect().forall(!_.isNullAt(0)),
            "index metadata column should be non-null in streaming output")
        } finally {
          q.stop()
        }
      }
    }
  }

  test("SPARK-43123: Metadata column related field metadata should not be leaked to catalogs") {
    withTable(tbl, "testcat.target") {
      prepareTable()
      sql(s"CREATE TABLE testcat.target AS SELECT index FROM $tbl")
      val cols = catalog("testcat").asTableCatalog.loadTable(
        Identifier.of(Array.empty, "target")).columns()
      assert(cols.length == 1)
      assert(cols.head.name() == "index")
      assert(cols.head.dataType() == IntegerType)
      assert(cols.head.metadataInJSON() == null)
    }
  }

  test("SPARK-49110: Project a metadata column while reading a padded char column") {
    withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
      withTable(tbl) {
        sql(s"CREATE TABLE $tbl (id bigint, data char(1)) PARTITIONED BY (bucket(4, id), id)")
        sql(s"INSERT INTO $tbl VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        val expected = Seq(Row(1, "a", 0, "1/1"), Row(2, "b", 0, "2/2"), Row(3, "c", 0, "3/3"))

        // Unqualified column access
        checkAnswer(sql(s"SELECT id, data, index, _partition FROM $tbl"), expected)
        checkAnswer(spark.table(tbl).select("id", "data", "index", "_partition"), expected)

        // Qualified column access without table alias (using full table path)
        checkAnswer(
          sql(s"SELECT $tbl.id, $tbl.data, $tbl.index, $tbl._partition FROM $tbl"),
          expected)

        // Qualified column access with table alias
        checkAnswer(
          sql(s"SELECT t.id, t.data, t.index, t._partition FROM $tbl AS t"),
          expected)
        checkAnswer(
          spark.table(tbl).as("t").select("t.id", "t.data", "t.index", "t._partition"),
          expected)
      }
    }
  }
}
