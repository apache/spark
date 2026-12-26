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

package org.apache.spark.sql.pipelines.graph

import java.util.Locale

import org.apache.spark.sql.Row
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.connector.catalog.{
  Identifier,
  InMemoryBaseTable,
  SharedTablesInMemoryRowLevelOperationTableCatalog,
  Table => V2Table,
  TableCatalog,
  TableChange
}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.autocdc.{
  AutoCdcReservedNames,
  Scd1BatchProcessor,
  Scd2BatchProcessor,
  ScdType
}
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{
  DataType,
  IntegerType,
  LongType,
  StringType,
  StructField,
  StructType
}

/**
 * Tests for a full refresh of an existing AutoCDC target whose flow changes its sequencing type or
 * its SCD type, which is what the AutoCDC drift errors ask for, and which changes the types of the
 * reserved columns of the target. They run against [[RestrictedAlterTableCatalog]], because
 * `alterTable` of the default test catalog applies every type change.
 */
class AutoCdcFullRefreshSchemaChangeSuite
    extends ExecutionTest
    with SharedSparkSession
    with AutoCdcGraphExecutionTestMixin {

  import testImplicits._

  private def targetName: String = s"$catalog.$namespace.target"

  /** Registers `catalogClass` as [[catalog]] for the rest of the test. */
  private def useCatalog(catalogClass: Class[_ <: TableCatalog]): Unit = {
    spark.sessionState.catalogManager.reset()
    spark.conf.set(s"spark.sql.catalog.$catalog", catalogClass.getName)
    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $catalog.$namespace")
  }

  /**
   * What a test changes about a pipeline: the SCD type of its AutoCDC flow, the type that the flow
   * casts the `version` column of its source to for sequencing, and whether the schema of the
   * target is declared or inferred. A declared schema is the schema of the flow, in which the
   * metadata column is NOT NULL, and may spell the name of the metadata column in another case.
   * An inferred schema has every column nullable.
   */
  private case class Settings(
      scdType: ScdType,
      sequencingType: DataType = LongType,
      declareSchema: Boolean = false,
      metadataColName: String = AutoCdcReservedNames.cdcMetadataColName)

  /** The reserved columns that an AutoCDC flow of `settings` adds to its target. */
  private def reservedFields(settings: Settings): Seq[StructField] = {
    val sequencingType = settings.sequencingType
    settings.scdType match {
      case ScdType.Type1 =>
        Seq(StructField(
          settings.metadataColName, Scd1BatchProcessor.cdcMetadataColSchema(sequencingType), false))
      case ScdType.Type2 =>
        Seq(
          StructField(Scd2BatchProcessor.startAtColName, sequencingType),
          StructField(Scd2BatchProcessor.endAtColName, sequencingType),
          StructField(
            settings.metadataColName,
            Scd2BatchProcessor.cdcMetadataColSchema(sequencingType),
            false))
    }
  }

  /** A pipeline with one AutoCDC flow from `events`, of `(id, name, version)`, into the target. */
  private def pipeline(
      events: MemoryStream[(Int, String, Long)],
      settings: Settings): TestGraphRegistrationContext = {
    val source = events.toDF().toDF("id", "name", "version")
    val declaredSchema = Option.when(settings.declareSchema) {
      StructType(source.schema.fields ++ reservedFields(settings))
    }
    new TestGraphRegistrationContext(spark) {
      registerTable(
        "target",
        specifiedSchema = declaredSchema,
        catalog = Some(catalog),
        database = Some(namespace))
      registerFlow(autoCdcFlow(
        name = "auto_cdc_flow",
        target = "target",
        query = dfFlowFunc(source),
        keys = Seq("id"),
        sequencing = $"version".cast(settings.sequencingType),
        scdType = settings.scdType))
    }
  }

  /** The `(id, name)` of the rows the target holds as the current version of their key. */
  private def currentRows(scdType: ScdType): DataFrame = {
    val rows = spark.table(targetName)
    val current = scdType match {
      case ScdType.Type1 => rows
      case ScdType.Type2 => rows.where(rows(Scd2BatchProcessor.endAtColName).isNull)
    }
    current.select("id", "name")
  }

  /** The types, by name, of the reserved columns of the target. */
  private def targetReservedColumnTypes: Map[String, String] =
    spark.table(targetName).schema.fields
      .filter { field =>
        Scd2BatchProcessor.reservedFrameworkColNames.exists(_.equalsIgnoreCase(field.name))
      }
      .map(field => field.name -> field.dataType.sql)
      .toMap

  private val scd1 = Settings(ScdType.Type1)
  private val scd2 = Settings(ScdType.Type2)
  private val scd1DeclaredInUpperCase = scd1.copy(
    declareSchema = true,
    metadataColName = AutoCdcReservedNames.cdcMetadataColName.toUpperCase(Locale.ROOT))
  private val restrictedCatalog = classOf[RestrictedAlterTableCatalog]

  Seq(
    // Changes of reserved columns that RestrictedAlterTableCatalog rejects in place. A change of
    // the sequencing type from STRING to BIGINT is not an up-cast. A change of the SCD type turns
    // the values of the metadata column's version map from BIGINT to BOOLEAN or back, and adds
    // and removes fields of the metadata column.
    ("the sequencing type of an SCD type 1 flow",
      scd1.copy(sequencingType = StringType), scd1, restrictedCatalog),
    ("the sequencing type of an SCD type 2 flow",
      scd2.copy(sequencingType = StringType), scd2, restrictedCatalog),
    ("the SCD type from 1 to 2", scd1, scd2, restrictedCatalog),
    ("the SCD type from 2 to 1", scd2, scd1, restrictedCatalog),
    // The metadata column is found by the resolver of the session. It is declared NOT NULL, and
    // RestrictedAlterTableCatalog refuses to add a NOT NULL column.
    ("the sequencing type of an SCD type 1 flow whose declared schema spells the metadata column " +
      "in upper case",
      scd1DeclaredInUpperCase.copy(sequencingType = StringType), scd1DeclaredInUpperCase,
      restrictedCatalog),
    // A change from INT to BIGINT is made in place, so the catalog need not drop a column.
    ("the sequencing type of an SCD type 1 flow to a wider type, on a catalog that drops no column",
      scd1.copy(sequencingType = IntegerType), scd1, classOf[NoDropColumnCatalog]),
    ("the sequencing type of an SCD type 2 flow to a wider type, on a catalog that drops no column",
      scd2.copy(sequencingType = IntegerType), scd2, classOf[NoDropColumnCatalog])
  ).foreach { case (change, before, after, catalogClass) =>
    test(s"SPARK-63199: a full refresh rebuilds the target after a change of $change") {
      // A declared schema that spells a reserved column in another case resolves to the column
      // of the flow only when names are not case sensitive.
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        useCatalog(catalogClass)
        val eventsBefore = MemoryStream[(Int, String, Long)]
        eventsBefore.addData((1, "alice", 5L))
        runPipeline(pipeline(eventsBefore, before))
        checkAnswer(currentRows(before.scdType), Row(1, "alice"))

        // The full refresh starts the flow from a new checkpoint, so it can read a new source.
        val eventsAfter = MemoryStream[(Int, String, Long)]
        eventsAfter.addData((2, "bob", 1L))
        runPipeline(pipeline(eventsAfter, after), fullRefreshTables = AllTables)
        checkAnswer(currentRows(after.scdType), Row(2, "bob"))
        assert(targetReservedColumnTypes ===
          reservedFields(after).map(field => field.name -> field.dataType.sql).toMap)
        assert(
          spark.table(targetName).schema(after.metadataColName).nullable === !after.declareSchema)

        // The next update applies new events to the rebuilt target and auxiliary table.
        eventsAfter.addData((2, "bobby", 2L), (3, "carol", 1L))
        runPipeline(pipeline(eventsAfter, after))
        checkAnswer(currentRows(after.scdType), Seq(Row(2, "bobby"), Row(3, "carol")))
      }
    }
  }
}

/**
 * A [[SharedTablesInMemoryRowLevelOperationTableCatalog]] whose `alterTable` applies the table's
 * own `supportsColumnChange` rule to a type change, which allows what `Cast.canUpCast` accepts
 * (for example INT to BIGINT, and also INT to STRING), and also rejects adding a NOT NULL column,
 * even to a table without rows.
 */
class RestrictedAlterTableCatalog extends SharedTablesInMemoryRowLevelOperationTableCatalog {

  /** Whether this catalog drops columns. */
  protected def dropsColumns: Boolean = true

  override def alterTable(ident: Identifier, changes: TableChange*): V2Table = {
    val table = loadTable(ident).asInstanceOf[InMemoryBaseTable]
    changes.collectFirst {
      case c: TableChange.UpdateColumnType if !table.supportsColumnChange(c) =>
        s"ALTER COLUMN ${c.fieldNames().mkString(".")} TYPE ${c.newDataType().sql}"
      case c: TableChange.AddColumn if !c.isNullable =>
        s"ADD COLUMN ${c.fieldNames().mkString(".")} NOT NULL"
      case c: TableChange.DeleteColumn if !dropsColumns =>
        s"DROP COLUMN ${c.fieldNames().mkString(".")}"
    }.foreach { rejectedOperation =>
      throw QueryCompilationErrors.unsupportedTableOperationError(this, ident, rejectedOperation)
    }
    super.alterTable(ident, changes: _*)
  }
}

/** A [[RestrictedAlterTableCatalog]] that also rejects dropping a column. */
class NoDropColumnCatalog extends RestrictedAlterTableCatalog {
  override protected def dropsColumns: Boolean = false
}
