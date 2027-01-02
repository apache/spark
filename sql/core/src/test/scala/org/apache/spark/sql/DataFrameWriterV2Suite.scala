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

import java.sql.Timestamp

import scala.jdk.CollectionConverters._

import org.scalatest.BeforeAndAfter

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{CannotReplaceMissingTableException, TableAlreadyExistsException}
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, LogicalPlan, OverwriteByExpression, OverwritePartitionsDynamic}
import org.apache.spark.sql.connector.InMemoryV1Provider
import org.apache.spark.sql.connector.catalog.{Column => ColumnV2, Identifier, InMemoryTable, InMemoryTableCatalog, InMemoryTableWithV2Filter, InMemoryTableWithV2FilterCatalog, TableCatalog}
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.connector.expressions.{BucketTransform, ClusterByTransform, DaysTransform, FieldReference, HoursTransform, IdentityTransform, LiteralValue, MonthsTransform, YearsTransform}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.FakeSourceOne
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructType, TimestampType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

@DataSourceV2Test
class DataFrameWriterV2Suite extends SharedSparkSession with BeforeAndAfter {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
  import org.apache.spark.sql.functions._
  import testImplicits._

  private def catalog(name: String): TableCatalog = {
    spark.sessionState.catalogManager.catalog(name).asTableCatalog
  }

  private val defaultOwnership = Map(TableCatalog.PROP_OWNER -> Utils.getCurrentUserName())

  before {
    spark.conf.set("spark.sql.catalog.testcat", classOf[InMemoryTableCatalog].getName)

    val df = spark.createDataFrame(Seq((1L, "a"), (2L, "b"), (3L, "c"))).toDF("id", "data")
    df.createOrReplaceTempView("source")
    val df2 = spark.createDataFrame(Seq((4L, "d"), (5L, "e"), (6L, "f"))).toDF("id", "data")
    df2.createOrReplaceTempView("source2")
  }

  after {
    spark.sessionState.catalog.reset()
    spark.sessionState.catalogManager.reset()
    spark.sessionState.conf.clear()
  }

  test("DataFrameWriteV2 encode identifiers correctly") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

    var plan: LogicalPlan = null
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        plan = qe.analyzed

      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }
    spark.listenerManager.register(listener)

    spark.table("source").writeTo("testcat.table_name").append()
    sparkContext.listenerBus.waitUntilEmpty()
    assert(plan.isInstanceOf[AppendData])
    checkV2Identifiers(plan.asInstanceOf[AppendData].table)

    spark.table("source").writeTo("testcat.table_name").overwrite(lit(true))
    sparkContext.listenerBus.waitUntilEmpty()
    assert(plan.isInstanceOf[OverwriteByExpression])
    checkV2Identifiers(plan.asInstanceOf[OverwriteByExpression].table)

    spark.table("source").writeTo("testcat.table_name").overwritePartitions()
    sparkContext.listenerBus.waitUntilEmpty()
    assert(plan.isInstanceOf[OverwritePartitionsDynamic])
    checkV2Identifiers(plan.asInstanceOf[OverwritePartitionsDynamic].table)
  }

  private def checkV2Identifiers(
      plan: LogicalPlan,
      identifier: String = "table_name",
      catalogPlugin: TableCatalog = catalog("testcat")): Unit = {
    assert(plan.isInstanceOf[DataSourceV2Relation])
    val v2 = plan.asInstanceOf[DataSourceV2Relation]
    assert(v2.identifier.exists(_.name() == identifier))
    assert(v2.catalog.exists(_ == catalogPlugin))
  }

  test("Append: basic append") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

    checkAnswer(spark.table("testcat.table_name"), Seq.empty)

    spark.table("source").writeTo("testcat.table_name").append()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    spark.table("source2").writeTo("testcat.table_name").append()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
  }

  test("Append: write to a temp view of v2 relation") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")
    spark.table("testcat.table_name").createOrReplaceTempView("temp_view")
    spark.table("source").writeTo("temp_view").append()
    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))
    checkAnswer(
      spark.table("temp_view"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))
  }

  test("Append: by name not position") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

    checkAnswer(spark.table("testcat.table_name"), Seq.empty)

    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").withColumnRenamed("data", "d").writeTo("testcat.table_name").append()
      },
      condition = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS",
      parameters = Map("tableName" -> "`testcat`.`table_name`", "extraColumns" -> "`d`")
    )

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq())
  }

  test("SPARK-57223: Append: extra column with special-char name is quoted correctly in error") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").withColumnRenamed("data", "b.c")
          .writeTo("testcat.table_name").append()
      },
      condition = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS",
      parameters = Map(
        "tableName" -> "`testcat`.`table_name`",
        "extraColumns" -> "`b.c`")
    )
  }

  test("SPARK-57223: by-position insert with extra nested struct field with special-char " +
    "name is quoted correctly in error") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, info struct<a: bigint>) USING foo")
    checkError(
      exception = intercept[AnalysisException] {
        spark.sql("INSERT INTO testcat.table_name " +
          "SELECT id, named_struct('a', id, 'b.c', id) AS info FROM range(1)")
      },
      condition = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_STRUCT_FIELDS",
      parameters = Map(
        "tableName" -> "`testcat`.`table_name`",
        "colName" -> "`info`",
        "extraFields" -> "`b.c`")
    )
  }

  test("SPARK-57223: by-position insert with missing nested struct field with special-char " +
    "name is quoted correctly in error") {
    spark.sql("CREATE TABLE testcat.table_name " +
      "(id bigint, info struct<a: bigint, `b.c`: bigint>) USING foo")
    checkError(
      exception = intercept[AnalysisException] {
        spark.sql("INSERT INTO testcat.table_name " +
          "SELECT id, named_struct('a', id) AS info FROM range(1)")
      },
      condition = "INCOMPATIBLE_DATA_FOR_TABLE.STRUCT_MISSING_FIELDS",
      parameters = Map(
        "tableName" -> "`testcat`.`table_name`",
        "colName" -> "`info`",
        "missingFields" -> "`b.c`")
    )
  }

  test("Append: fail if table does not exist") {
    val exc = intercept[AnalysisException] {
      spark.table("source").writeTo("testcat.table_name").append()
    }

    checkErrorTableNotFound(exc, "`testcat`.`table_name`")
  }

  test("Append: fail if it writes to a temp view that is not v2 relation") {
    spark.range(10).createOrReplaceTempView("temp_view")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("temp_view").append()
      },
      condition = "VIEW_WRITE_NOT_ALLOWED",
      parameters = Map("name" -> "temp_view")
    )
  }

  test("Append: fail if it writes to a view") {
    spark.sql("CREATE VIEW v AS SELECT 1")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("v").append()
      },
      condition = "VIEW_WRITE_NOT_ALLOWED",
      parameters = Map("name" -> "`spark_catalog`.`default`.`v`")
    )
  }

  test("Append: fail if it writes to a v1 table") {
    sql(s"CREATE TABLE table_name USING ${classOf[FakeSourceOne].getName}")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("table_name").append()
      },
      condition = "UNSUPPORTED_FEATURE.DATAFRAME_WRITER_V2_TO_V1_TABLE",
      sqlState = "0A000",
      parameters = Map("tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`table_name`"))
  }

  test("Overwrite: overwrite by expression: true") {
    spark.sql(
      "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")

    checkAnswer(spark.table("testcat.table_name"), Seq.empty)

    spark.table("source").writeTo("testcat.table_name").append()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    spark.table("source2").writeTo("testcat.table_name").overwrite(lit(true))

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
  }

  test("Overwrite: overwrite by expression: id = 3") {
    spark.sql(
      "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")

    checkAnswer(spark.table("testcat.table_name"), Seq.empty)

    spark.table("source").writeTo("testcat.table_name").append()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    spark.table("source2").writeTo("testcat.table_name").overwrite($"id" === 3)

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
  }

  test("SPARK-61504: Overwrite: overwrite by expression on a CHAR column") {
    spark.conf.set(
      "spark.sql.catalog.testv2filter", classOf[InMemoryTableWithV2FilterCatalog].getName)
    val t = "testv2filter.table_name"
    // the table pads the stored values for the overwrite condition, as a read does
    spark.sql(s"CREATE TABLE $t (id bigint, dep char(8)) USING foo PARTITIONED BY (dep) " +
      s"TBLPROPERTIES ('${InMemoryTableWithV2Filter.AcceptCharReadSidePaddingKey}' = 'true')")
    withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
      spark.sql(s"INSERT INTO $t VALUES (1L, 'hr')")
    }
    spark.sql(s"INSERT INTO $t VALUES (2L, 'hr'), (3L, 'software')")

    // the query is not resolved when the command is created, unlike the query of a SQL INSERT
    Seq((4L, "hr")).toDF("id", "dep").writeTo(t).overwrite($"dep" === "hr")

    checkAnswer(spark.table(t), Seq(Row(3L, "software"), Row(4L, "hr      ")))
  }

  test("Overwrite: fail if the condition has an optional reference") {
    spark.sql(
      "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")
    spark.table("source").writeTo("testcat.table_name").append()

    // A column that the table does not have must not turn the condition into NULL IS NULL.
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      checkError(
        exception = intercept[AnalysisException] {
          spark.table("source2").writeTo("testcat.table_name").overwrite(expr("deleted? IS NULL"))
        },
        condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
        sqlState = "0A000",
        parameters = Map("context" -> "INSERT ... REPLACE"),
        context = ExpectedContext(fragment = "deleted?", start = 0, stop = 7))
      // Also in a subquery built from a Dataset, which is analyzed when it is built, also where
      // the rest of that analysis folded the NULL away.
      checkError(
        exception = intercept[AnalysisException] {
          val deleted = spark.table("source").where("tags?[0] IS NULL").select("id")
          spark.table("source2").writeTo("testcat.table_name").overwrite(col("id").isin(deleted))
        },
        condition = "OPTIONAL_REFERENCE_NOT_SUPPORTED.IN_DML",
        sqlState = "0A000",
        parameters = Map("context" -> "INSERT ... REPLACE"),
        context = ExpectedContext(fragment = "tags?", start = 0, stop = 4))
    }

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))
  }

  test("Overwrite: the source can have an optional reference") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")
    spark.table("source").writeTo("testcat.table_name").append()

    // Like the query of INSERT ... REPLACE, the source produces the rows to write.
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      spark.table("source").selectExpr("id", "CAST(missing? AS STRING) AS data")
        .writeTo("testcat.table_name").overwrite(lit(true))
    }

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, null), Row(2L, null), Row(3L, null)))
  }

  test("Overwrite: write to a temp view of v2 relation") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")
    spark.table("source").writeTo("testcat.table_name").append()
    spark.table("testcat.table_name").createOrReplaceTempView("temp_view")

    spark.table("source2").writeTo("testcat.table_name").overwrite(lit(true))
    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
    checkAnswer(
      spark.table("temp_view"),
      Seq(Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
  }

  test("Overwrite: by name not position") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

    checkAnswer(spark.table("testcat.table_name"), Seq.empty)

    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").withColumnRenamed("data", "d")
          .writeTo("testcat.table_name").overwrite(lit(true))
      },
      condition = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS",
      parameters = Map("tableName" -> "`testcat`.`table_name`", "extraColumns" -> "`d`")
    )

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq())
  }

  test("Overwrite: fail if table does not exist") {
    val exc = intercept[AnalysisException] {
      spark.table("source").writeTo("testcat.table_name").overwrite(lit(true))
    }

    checkErrorTableNotFound(exc, "`testcat`.`table_name`")
  }

  test("Overwrite: fail if it writes to a temp view that is not v2 relation") {
    spark.range(10).createOrReplaceTempView("temp_view")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("temp_view").overwrite(lit(true))
      },
      condition = "VIEW_WRITE_NOT_ALLOWED",
      parameters = Map("name" -> "temp_view")
    )
  }

  test("Overwrite: fail if it writes to a view") {
    spark.sql("CREATE VIEW v AS SELECT 1")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("v").overwrite(lit(true))
      },
      condition = "VIEW_WRITE_NOT_ALLOWED",
      parameters = Map("name" -> "`spark_catalog`.`default`.`v`")
    )
  }

  test("Overwrite: fail if it writes to a v1 table") {
    sql(s"CREATE TABLE table_name USING ${classOf[FakeSourceOne].getName}")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("table_name").overwrite(lit(true))
      },
      condition = "UNSUPPORTED_FEATURE.DATAFRAME_WRITER_V2_TO_V1_TABLE",
      sqlState = "0A000",
      parameters = Map("tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`table_name`"))
  }

  test("OverwritePartitions: overwrite conflicting partitions") {
    spark.sql(
      "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")

    checkAnswer(spark.table("testcat.table_name"), Seq.empty)

    spark.table("source").writeTo("testcat.table_name").append()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    spark.table("source2").withColumn("id", $"id" - 2)
        .writeTo("testcat.table_name").overwritePartitions()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "d"), Row(3L, "e"), Row(4L, "f")))
  }

  test("OverwritePartitions: overwrite all rows if not partitioned") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

    checkAnswer(spark.table("testcat.table_name"), Seq.empty)

    spark.table("source").writeTo("testcat.table_name").append()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    spark.table("source2").writeTo("testcat.table_name").overwritePartitions()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
  }

  test("OverwritePartitions: write to a temp view of v2 relation") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")
    spark.table("source").writeTo("testcat.table_name").append()
    spark.table("testcat.table_name").createOrReplaceTempView("temp_view")

    spark.table("source2").writeTo("testcat.table_name").overwritePartitions()
    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
    checkAnswer(
      spark.table("temp_view"),
      Seq(Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
  }

  test("OverwritePartitions: by name not position") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

    checkAnswer(spark.table("testcat.table_name"), Seq.empty)

    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").withColumnRenamed("data", "d")
          .writeTo("testcat.table_name").overwritePartitions()
      },
      condition = "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS",
      parameters = Map("tableName" -> "`testcat`.`table_name`", "extraColumns" -> "`d`")
    )

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq())
  }

  test("OverwritePartitions: fail if table does not exist") {
    val exc = intercept[AnalysisException] {
      spark.table("source").writeTo("testcat.table_name").overwritePartitions()
    }

    checkErrorTableNotFound(exc, "`testcat`.`table_name`")
   }

  test("OverwritePartitions: fail if it writes to a temp view that is not v2 relation") {
    spark.range(10).createOrReplaceTempView("temp_view")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("temp_view").overwritePartitions()
      },
      condition = "VIEW_WRITE_NOT_ALLOWED",
      parameters = Map("name" -> "temp_view")
    )
  }

  test("OverwritePartitions: fail if it writes to a view") {
    spark.sql("CREATE VIEW v AS SELECT 1")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("v").overwritePartitions()
      },
      condition = "VIEW_WRITE_NOT_ALLOWED",
      parameters = Map("name" -> "`spark_catalog`.`default`.`v`")
    )
  }

  test("OverwritePartitions: fail if it writes to a v1 table") {
    sql(s"CREATE TABLE table_name USING ${classOf[FakeSourceOne].getName}")
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("table_name").overwritePartitions()
      },
      condition = "UNSUPPORTED_FEATURE.DATAFRAME_WRITER_V2_TO_V1_TABLE",
      sqlState = "0A000",
      parameters = Map("tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`table_name`"))
  }

  test("SPARK-62100: Append and overwrite check a NOT NULL column against a value " +
    "made nullable by an outer join") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data bigint NOT NULL) USING foo")
    val left = Seq(1L, 2L).toDF("id")
    val right = Seq(2L).toDF("data")
    // right("data") is non-nullable in `right`, but NULL for id 1 after the left outer join
    val df = left.join(right, left("id") === right("data"), "left_outer")
      .select(left("id"), right("data"))
    Seq[DataFrameWriterV2[Row] => Unit](
      _.append(),
      _.overwrite(lit(true)),
      _.overwritePartitions()).foreach { write =>
      val e = intercept[SparkRuntimeException] {
        write(df.writeTo("testcat.table_name"))
      }
      assert(e.getCondition == "NOT_NULL_ASSERT_VIOLATION")
    }
    checkAnswer(spark.table("testcat.table_name"), Seq.empty)
  }

  test("Create: basic behavior") {
    spark.table("source").writeTo("testcat.table_name").create()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning.isEmpty)
    assert(table.properties == defaultOwnership.asJava)
  }

  test("Create: with using") {
    spark.table("source").writeTo("testcat.table_name").using("foo").create()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning.isEmpty)
    assert(table.properties === (Map("provider" -> "foo") ++ defaultOwnership).asJava)
  }

  test("Create: with property") {
    spark.table("source").writeTo("testcat.table_name").tableProperty("prop", "value").create()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning.isEmpty)
    assert(table.properties === (Map("prop" -> "value") ++ defaultOwnership).asJava)
  }

  test("Create: identity partitioned table") {
    spark.table("source").writeTo("testcat.table_name").partitionedBy($"id").create()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning === Seq(IdentityTransform(FieldReference("id"))))
    assert(table.properties == defaultOwnership.asJava)
  }

  test("Create: partitioned by years(ts)") {
    spark.table("source")
        .withColumn("ts", lit("2019-06-01 10:00:00.000000").cast("timestamp"))
        .writeTo("testcat.table_name")
        .partitionedBy(partitioning.years($"ts"))
        .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.partitioning === Seq(YearsTransform(FieldReference("ts"))))
  }

  test("Create: partitioned by months(ts)") {
    spark.table("source")
        .withColumn("ts", lit("2019-06-01 10:00:00.000000").cast("timestamp"))
        .writeTo("testcat.table_name")
        .partitionedBy(partitioning.months($"ts"))
        .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.partitioning === Seq(MonthsTransform(FieldReference("ts"))))
  }

  test("Create: partitioned by days(ts)") {
    spark.table("source")
        .withColumn("ts", lit("2019-06-01 10:00:00.000000").cast("timestamp"))
        .writeTo("testcat.table_name")
        .partitionedBy(partitioning.days($"ts"))
        .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.partitioning === Seq(DaysTransform(FieldReference("ts"))))
  }

  test("Create: partitioned by hours(ts)") {
    spark.table("source")
        .withColumn("ts", lit("2019-06-01 10:00:00.000000").cast("timestamp"))
        .writeTo("testcat.table_name")
        .partitionedBy(partitioning.hours($"ts"))
        .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.partitioning === Seq(HoursTransform(FieldReference("ts"))))
  }

  test("Create: partitioned by bucket(4, id)") {
    spark.table("source")
        .writeTo("testcat.table_name")
        .partitionedBy(partitioning.bucket(4, $"id"))
        .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.partitioning ===
        Seq(BucketTransform(LiteralValue(4, IntegerType), Seq(FieldReference("id")))))
  }

  test("Create: partitioned by an expression that is not a column or a partition transform") {
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("testcat.table_name").partitionedBy(upper($"data"))
      },
      condition = "INVALID_PARTITIONED_BY_EXPRESSION",
      sqlState = "42K0E",
      parameters = Map("expression" -> "\"upper(data)\""))

    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("testcat.table_name")
          .partitionedBy(partitioning.bucket(4, upper($"data")))
      },
      condition = "INVALID_PARTITIONED_BY_EXPRESSION",
      sqlState = "42K0E",
      parameters = Map("expression" -> "\"bucket(4, upper(data))\""))
  }

  test("Create: partitioned by bucket with a number of buckets that is not an integer literal") {
    Seq(
      lit(4L) -> "\"4L\"",
      typedLit[java.lang.Integer](null) -> "\"CAST(NULL AS INT)\"").foreach {
      case (numBuckets, invalidValue) =>
        checkError(
          exception = intercept[AnalysisException] {
            spark.table("source").writeTo("testcat.table_name")
              .partitionedBy(partitioning.bucket(numBuckets, $"id"))
          },
          condition = "INVALID_PARAMETER_VALUE.INTEGER",
          sqlState = "22023",
          parameters = Map(
            "functionName" -> "`bucket`",
            "parameter" -> "`numBuckets`",
            "invalidValue" -> invalidValue))

        checkError(
          exception = intercept[AnalysisException] {
            spark.range(1).select(partitioning.bucket(numBuckets, $"id")).collect()
          },
          condition = "INVALID_PARAMETER_VALUE.INTEGER",
          sqlState = "22023",
          parameters = Map(
            "functionName" -> "`bucket`",
            "parameter" -> "`numBuckets`",
            "invalidValue" -> invalidValue),
          context = ExpectedContext(
            fragment = "bucket", callSitePattern = getCurrentClassCallSitePattern))
    }
  }

  test("Create: cluster by") {
    spark.table("source")
      .writeTo("testcat.table_name")
      .clusterBy("id")
      .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.partitioning === Seq(ClusterByTransform(Seq(FieldReference("id")))))
  }

  test("Create: fail if table already exists") {
    spark.sql(
      "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")

    val exc = intercept[TableAlreadyExistsException] {
      spark.table("source").writeTo("testcat.table_name").create()
    }

    assert(exc.getMessage.contains("table_name"))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // table should not have been changed
    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning === Seq(IdentityTransform(FieldReference("id"))))
    assert(table.properties === (Map("provider" -> "foo") ++ defaultOwnership).asJava)
  }

  test("SPARK-39543 writeOption should be passed to storage properties when fallback to v1") {
    val provider = classOf[InMemoryV1Provider].getName

    withSQLConf((SQLConf.USE_V1_SOURCE_LIST.key, provider)) {
      spark.range(10)
        .writeTo("table_name")
        .option("compression", "zstd").option("name", "table_name")
        .using(provider)
        .create()
      val table = spark.sessionState.catalog.getTableMetadata(TableIdentifier("table_name"))

      assert(table.identifier ===
        TableIdentifier("table_name", Some("default"), Some(SESSION_CATALOG_NAME)))
      assert(table.storage.properties.contains("compression"))
      assert(table.storage.properties.getOrElse("compression", "foo") == "zstd")
    }
  }

  test("Replace: basic behavior") {
    spark.sql(
      "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")
    spark.sql("INSERT INTO TABLE testcat.table_name SELECT * FROM source")

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the initial table
    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning === Seq(IdentityTransform(FieldReference("id"))))
    assert(table.properties === (Map("provider" -> "foo") ++ defaultOwnership).asJava)

    spark.table("source2")
        .withColumn("even_or_odd", when(($"id" % 2) === 0, "even").otherwise("odd"))
        .writeTo("testcat.table_name").replace()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d", "even"), Row(5L, "e", "odd"), Row(6L, "f", "even")))

    val replaced = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the replacement table
    assert(replaced.name === "testcat.table_name")
    assert(replaced.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType),
      ColumnV2.create("even_or_odd", StringType)))
    assert(replaced.partitioning.isEmpty)
    assert(replaced.properties === defaultOwnership.asJava)
  }

  test("Replace: partitioned table") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")
    spark.sql("INSERT INTO TABLE testcat.table_name SELECT * FROM source")

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the initial table
    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning.isEmpty)
    assert(table.properties === (Map("provider" -> "foo") ++ defaultOwnership).asJava)

    spark.table("source2")
        .withColumn("even_or_odd", when(($"id" % 2) === 0, "even").otherwise("odd"))
        .writeTo("testcat.table_name").partitionedBy($"id").replace()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d", "even"), Row(5L, "e", "odd"), Row(6L, "f", "even")))

    val replaced = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the replacement table
    assert(replaced.name === "testcat.table_name")
    assert(replaced.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType),
      ColumnV2.create("even_or_odd", StringType)))
    assert(replaced.partitioning === Seq(IdentityTransform(FieldReference("id"))))
    assert(replaced.properties === defaultOwnership.asJava)
  }

  test("Replace: clustered table") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")
    spark.sql("INSERT INTO TABLE testcat.table_name SELECT * FROM source")

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the initial table
    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning.isEmpty)
    assert(table.properties === (Map("provider" -> "foo") ++ defaultOwnership).asJava)

    spark.table("source2")
        .withColumn("even_or_odd", when(($"id" % 2) === 0, "even").otherwise("odd"))
        .writeTo("testcat.table_name").clusterBy("id").replace()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d", "even"), Row(5L, "e", "odd"), Row(6L, "f", "even")))

    val replaced = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the replacement table
    assert(replaced.name === "testcat.table_name")
    assert(replaced.columns sameElements
      Array(ColumnV2.create("id", LongType),
        ColumnV2.create("data", StringType),
        ColumnV2.create("even_or_odd", StringType)))
    assert(replaced.partitioning === Seq(ClusterByTransform(Seq(FieldReference("id")))))
    assert(replaced.properties === defaultOwnership.asJava)
  }

  test("Replace: fail if table does not exist") {
    val exc = intercept[CannotReplaceMissingTableException] {
      spark.table("source").writeTo("testcat.table_name").replace()
    }

    checkErrorTableNotFound(exc, "`table_name`")
  }

  test("CreateOrReplace: table does not exist") {
    spark.table("source2").writeTo("testcat.table_name").createOrReplace()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))

    val replaced = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the replacement table
    assert(replaced.name === "testcat.table_name")
    assert(replaced.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(replaced.partitioning.isEmpty)
    assert(replaced.properties === defaultOwnership.asJava)
  }

  test("CreateOrReplace: table exists") {
    spark.sql(
      "CREATE TABLE testcat.table_name (id bigint, data string) USING foo PARTITIONED BY (id)")
    spark.sql("INSERT INTO TABLE testcat.table_name SELECT * FROM source")

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(1L, "a"), Row(2L, "b"), Row(3L, "c")))

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the initial table
    assert(table.name === "testcat.table_name")
    assert(table.columns sameElements
      Array(ColumnV2.create("id", LongType), ColumnV2.create("data", StringType)))
    assert(table.partitioning === Seq(IdentityTransform(FieldReference("id"))))
    assert(table.properties === (Map("provider" -> "foo") ++ defaultOwnership).asJava)

    spark.table("source2")
        .withColumn("even_or_odd", when(($"id" % 2) === 0, "even").otherwise("odd"))
        .writeTo("testcat.table_name").createOrReplace()

    checkAnswer(
      spark.table("testcat.table_name"),
      Seq(Row(4L, "d", "even"), Row(5L, "e", "odd"), Row(6L, "f", "even")))

    val replaced = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    // validate the replacement table
    assert(replaced.name === "testcat.table_name")
    assert(replaced.columns sameElements Array(
      ColumnV2.create("id", LongType),
      ColumnV2.create("data", StringType),
      ColumnV2.create("even_or_odd", StringType)))
    assert(replaced.partitioning.isEmpty)
    assert(replaced.properties === defaultOwnership.asJava)
  }

  test("SPARK-30289 Create: partitioned by nested column") {
    val schema = new StructType().add("ts", new StructType()
      .add("created", TimestampType)
      .add("modified", TimestampType)
      .add("timezone", StringType))

    val data = Seq(
      Row(Row(Timestamp.valueOf("2019-06-01 10:00:00"), Timestamp.valueOf("2019-09-02 07:00:00"),
        "America/Los_Angeles")),
      Row(Row(Timestamp.valueOf("2019-08-26 18:00:00"), Timestamp.valueOf("2019-09-26 18:00:00"),
        "America/Los_Angeles")),
      Row(Row(Timestamp.valueOf("2018-11-23 18:00:00"), Timestamp.valueOf("2018-12-22 18:00:00"),
        "America/New_York")))
    val df = spark.createDataFrame(spark.sparkContext.parallelize(data, 1), schema)

    df.writeTo("testcat.table_name")
      .partitionedBy($"ts.timezone")
      .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))
      .asInstanceOf[InMemoryTable]

    assert(table.name === "testcat.table_name")
    assert(table.partitioning ===
      Seq(IdentityTransform(FieldReference(Array("ts", "timezone").toImmutableArraySeq))))
    checkAnswer(spark.table(table.name), data)
    assert(table.dataMap.toArray.length == 2)
    assert(table.dataMap(Seq(UTF8String.fromString("America/Los_Angeles"))).head.rows.size == 2)
    assert(table.dataMap(Seq(UTF8String.fromString("America/New_York"))).head.rows.size == 1)

    // TODO: `DataSourceV2Strategy` can not translate nested fields into source filter yet
    // so the following sql will fail.
    // sql("DELETE FROM testcat.table_name WHERE ts.timezone = \"America/Los_Angeles\"")
  }

  test("SPARK-30289 Create: partitioned by multiple transforms on nested columns") {
    spark.table("source")
      .withColumn("ts", struct(
        lit("2019-06-01 10:00:00.000000").cast("timestamp") as "created",
        lit("2019-09-02 07:00:00.000000").cast("timestamp") as "modified",
        lit("America/Los_Angeles") as "timezone"))
      .writeTo("testcat.table_name")
      .partitionedBy(
        years($"ts.created"), months($"ts.created"), days($"ts.created"), hours($"ts.created"),
        years($"ts.modified"), months($"ts.modified"), days($"ts.modified"), hours($"ts.modified")
      )
      .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.partitioning === Seq(
      YearsTransform(FieldReference(Array("ts", "created").toImmutableArraySeq)),
      MonthsTransform(FieldReference(Array("ts", "created").toImmutableArraySeq)),
      DaysTransform(FieldReference(Array("ts", "created").toImmutableArraySeq)),
      HoursTransform(FieldReference(Array("ts", "created").toImmutableArraySeq)),
      YearsTransform(FieldReference(Array("ts", "modified").toImmutableArraySeq)),
      MonthsTransform(FieldReference(Array("ts", "modified").toImmutableArraySeq)),
      DaysTransform(FieldReference(Array("ts", "modified").toImmutableArraySeq)),
      HoursTransform(FieldReference(Array("ts", "modified").toImmutableArraySeq))))
  }

  test("SPARK-30289 Create: partitioned by bucket(4, ts.timezone)") {
    spark.table("source")
      .withColumn("ts", struct(
        lit("2019-06-01 10:00:00.000000").cast("timestamp") as "created",
        lit("2019-09-02 07:00:00.000000").cast("timestamp") as "modified",
        lit("America/Los_Angeles") as "timezone"))
      .writeTo("testcat.table_name")
      .partitionedBy(partitioning.bucket(4, $"ts.timezone"))
      .create()

    val table = catalog("testcat").loadTable(Identifier.of(Array(), "table_name"))

    assert(table.name === "testcat.table_name")
    assert(table.partitioning === Seq(BucketTransform(LiteralValue(4, IntegerType),
      Seq(FieldReference(Seq("ts", "timezone"))))))
  }

  test("can not be called on streaming Dataset/DataFrame") {
    val ds = MemoryStream[Int].toDS()

    checkError(
      exception = intercept[AnalysisException] {
        ds.write
      },
      condition = "CALL_ON_STREAMING_DATASET_UNSUPPORTED",
      parameters = Map("methodName" -> "`write`"))

    checkError(
      exception = intercept[AnalysisException] {
        ds.writeTo("testcat.table_name")
      },
      condition = "CALL_ON_STREAMING_DATASET_UNSUPPORTED",
      parameters = Map("methodName" -> "`writeTo`"))
  }

  test("SPARK-51281: DataFrameWriterV2 should respect the path option") {
    def checkResults(df: DataFrame): Unit = {
      checkAnswer(df, spark.range(10).toDF())
    }

    Seq(true, false).foreach { ignorePath =>
      withSQLConf(SQLConf.LEGACY_DF_WRITER_V2_IGNORE_PATH_OPTION.key -> ignorePath.toString) {
        withTable("t1", "t2") {
          spark.range(10).writeTo("t1").using("json").create()
          checkResults(spark.table("t1"))

          withTempPath { p =>
            val path = p.getCanonicalPath
            spark.range(10).writeTo("t2").using("json").option("path", path).create()
            checkResults(spark.table("t2"))
            if (ignorePath) {
              assert(!p.exists())
            } else {
              checkResults(spark.read.json(path))
            }
          }
        }
      }
    }
  }

  test("SPARK-52312: caching dataframe created from INSERT shouldn't re-execute the command") {
    spark.sql("CREATE TABLE testcat.table_name (c1 int, c2 string) USING foo")

    val insertDF = spark.sql("INSERT INTO testcat.table_name VALUES (1, 'a'), (2, 'b')")
    checkAnswer(spark.table("testcat.table_name"), Seq(Row(1, "a"), Row(2, "b")))

    // Caching the DataFrame created from INSERT should not re-execute the command
    insertDF.cache()
    checkAnswer(spark.table("testcat.table_name"), Seq(Row(1, "a"), Row(2, "b")))
  }

  test("withSchemaEvolution: append evolves the table schema to add a new column") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint) USING foo")
    val df = Seq((1L, "a")).toDF("id", "data")

    // Without withSchemaEvolution the extra column is rejected.
    checkError(
      exception = intercept[AnalysisException](df.writeTo("testcat.table_name").append()),
      condition = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
      parameters = Map(
        "tableName" -> "`testcat`.`table_name`",
        "tableColumns" -> "`id`",
        "dataColumns" -> "`id`, `data`"))

    df.writeTo("testcat.table_name").withSchemaEvolution().append()

    assert(spark.table("testcat.table_name").schema ===
      new StructType().add("id", LongType).add("data", StringType))
    checkAnswer(spark.table("testcat.table_name"), Seq(Row(1L, "a")))
  }

  test("withSchemaEvolution: overwrite evolves the table schema to add a new column") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint) USING foo")
    val df = Seq((1L, "a")).toDF("id", "data")

    df.writeTo("testcat.table_name").withSchemaEvolution().overwrite(lit(true))

    assert(spark.table("testcat.table_name").schema ===
      new StructType().add("id", LongType).add("data", StringType))
    checkAnswer(spark.table("testcat.table_name"), Seq(Row(1L, "a")))
  }

  test("withSchemaEvolution: overwritePartitions evolves the table schema to add a new column") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint) USING foo PARTITIONED BY (id)")
    val df = Seq((1L, "a")).toDF("id", "data")

    df.writeTo("testcat.table_name").withSchemaEvolution().overwritePartitions()

    assert(spark.table("testcat.table_name").schema ===
      new StructType().add("id", LongType).add("data", StringType))
    checkAnswer(spark.table("testcat.table_name"), Seq(Row(1L, "a")))
  }

  test("withSchemaEvolution: fails if the table does not support automatic schema evolution") {
    spark.sql(
      """CREATE TABLE testcat.table_name (id bigint) USING foo
        |TBLPROPERTIES ('auto-schema-evolution' = 'false')""".stripMargin)
    val df = Seq((1L, "a")).toDF("id", "data")

    // With auto-schema-evolution disabled the extra column still fails.
    checkError(
      exception = intercept[AnalysisException] {
        df.writeTo("testcat.table_name").withSchemaEvolution().append()
      },
      condition = "INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS",
      parameters = Map(
        "tableName" -> "`testcat`.`table_name`",
        "tableColumns" -> "`id`",
        "dataColumns" -> "`id`, `data`"))
  }

  test("withSchemaEvolution: create fails with CREATE_TABLE sub-error") {
    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("testcat.new_table").using("foo")
          .withSchemaEvolution().create()
      },
      condition = "UNSUPPORTED_SCHEMA_EVOLUTION.CREATE_TABLE",
      parameters = Map.empty)
  }

  test("withSchemaEvolution: replace/createOrReplace fail with REPLACE_TABLE sub-error") {
    spark.sql("CREATE TABLE testcat.table_name (id bigint, data string) USING foo")

    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("testcat.table_name").using("foo")
          .withSchemaEvolution().replace()
      },
      condition = "UNSUPPORTED_SCHEMA_EVOLUTION.REPLACE_TABLE",
      parameters = Map.empty)

    checkError(
      exception = intercept[AnalysisException] {
        spark.table("source").writeTo("testcat.table_name").using("foo")
          .withSchemaEvolution().createOrReplace()
      },
      condition = "UNSUPPORTED_SCHEMA_EVOLUTION.REPLACE_TABLE",
      parameters = Map.empty)
  }
}
