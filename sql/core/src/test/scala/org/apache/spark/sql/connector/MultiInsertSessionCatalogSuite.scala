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

import java.util.Locale

import org.apache.hadoop.fs.Path

import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, QueryTest, Row, SparkSession, SparkSessionExtensions, SQLContext}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.CommandExecutionMode
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, InMemoryFileIndex, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf.{LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE, V2_SESSION_CATALOG_IMPLEMENTATION}
import org.apache.spark.sql.internal.StaticSQLConf.SPARK_SESSION_EXTENSIONS
import org.apache.spark.sql.sources.BaseRelation
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StructType
import org.apache.spark.tags.DataSourceV2Test

/**
 * Multi-insert statements on the tables of a V2 source in a session catalog that extends the
 * built-in one, as Delta Lake does. A clause writes such a table with a V2 write, and
 * [[DeltaShapedReads]] lets a clause read it with a V1 relation, as Delta Lake reads its tables.
 */
@DataSourceV2Test
class MultiInsertSessionCatalogSuite extends QueryTest with SharedSparkSession {

  private val v2Format = classOf[FakeV2ProviderWithCustomSchema].getName

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[InMemoryTableSessionCatalog].getName)
    .set(SPARK_SESSION_EXTENSIONS.key, classOf[DeltaShapedReadsExtension].getName)

  // Creates events = (1, 2026-01-01), (2, 2026-06-01) and an empty events_archive.
  private def withEventTables(eventsClauses: String)(f: => Unit): Unit = {
    withTable("events", "events_archive") {
      sql(s"CREATE TABLE events (id INT, d STRING) USING $v2Format $eventsClauses")
      sql(s"CREATE TABLE events_archive (id INT, d STRING) USING $v2Format")
      sql("INSERT INTO events VALUES (1, '2026-01-01'), (2, '2026-06-01')")
      f
    }
  }

  private def archiveAndPrune(eventsTarget: String = "events"): String =
    s"""FROM events
       |INSERT OVERWRITE $eventsTarget SELECT * WHERE d >= '2026-03-01'
       |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
       |""".stripMargin

  // The archiving clause reads the rows before the overwrite removes them.
  private val archiveThenPrune =
    """FROM events
      |INSERT INTO events_archive SELECT * WHERE d < '2026-03-01'
      |INSERT OVERWRITE events SELECT * WHERE d >= '2026-03-01'
      |""".stripMargin

  private def checkArchiveRejected(e: AnalysisException, relation: String): Unit = {
    checkError(
      exception = e,
      condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
      sqlState = Some("42809"),
      parameters = Map(
        "relation" -> relation,
        "readingClause" -> "2",
        "writingClause" -> "1"))
  }

  // Analyzes the statement without running it, as the relations of DeltaShapedReads cannot be
  // scanned.
  private def analyzedPlan(query: String): LogicalPlan = {
    val qe = spark.sessionState.executePlan(
      spark.sessionState.sqlParser.parsePlan(query), CommandExecutionMode.SKIP)
    qe.assertAnalyzed()
    qe.analyzed
  }

  private def analyze(query: String): Unit = analyzedPlan(query)

  // Asserts that the clauses of the statement read events only with relations that `isV1Read`
  // accepts, and with no DSv2 relation, so that the check relates a V1 read to the V2 write. The
  // statement is analyzed under the legacy conf, which skips the check, so that its plan has the
  // reads that the check rejects.
  private def checkReadsOfEvents(query: String)(isV1Read: LogicalRelation => Boolean): Unit = {
    val reads: Seq[LogicalPlan] =
      withSQLConf(LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE.key -> "true") {
        analyzedPlan(query).collectWithSubqueries {
          case r: LogicalRelation => r
          case r: DataSourceV2Relation => r
        }
      }
    assert(!reads.exists(_.isInstanceOf[DataSourceV2Relation]),
      s"A read of events is a DSv2 relation:\n${reads.mkString("\n")}")
    assert(reads.nonEmpty && reads.forall {
      case r: LogicalRelation => isV1Read(r)
      case _ => false
    }, s"A read of events is not the expected V1 relation:\n${reads.mkString("\n")}")
  }

  test("multi-insert rejects archiving rows of a session catalog table that an earlier clause " +
      "prunes") {
    withEventTables("") {
      checkArchiveRejected(
        intercept[AnalysisException](sql(archiveAndPrune())),
        "`spark_catalog`.`default`.`events`")
      checkAnswer(spark.table("events"), Seq(Row(1, "2026-01-01"), Row(2, "2026-06-01")))
      checkAnswer(spark.table("events_archive"), Nil)

      sql(archiveThenPrune)
      checkAnswer(spark.table("events"), Row(2, "2026-06-01"))
      checkAnswer(spark.table("events_archive"), Row(1, "2026-01-01"))
    }
  }

  test("multi-insert rejects a clause that reads with a V1 relation by name a session catalog " +
      "table that an earlier V2 write prunes") {
    withEventTables(s"TBLPROPERTIES ('${DeltaShapedReads.READ_AS}' = 'name')") {
      checkReadsOfEvents(archiveAndPrune()) {
        case LogicalRelation(_: AnalysisOnlyRelation, _, Some(table), _, _, _) =>
          table.identifier.table == "events"
        case _ => false
      }
      checkArchiveRejected(
        intercept[AnalysisException](analyze(archiveAndPrune())),
        "`spark_catalog`.`default`.`events`")
      analyze(archiveThenPrune)
    }
  }

  test("multi-insert rejects a clause that reads with a V1 relation by path a session catalog " +
      "table that an earlier V2 write prunes") {
    withTempDir { dir =>
      withEventTables(
          s"LOCATION '${dir.toURI}' TBLPROPERTIES ('${DeltaShapedReads.READ_AS}' = 'path')") {
        // A read by path has no catalog table, so only the location relates it to the V2 write.
        checkReadsOfEvents(archiveAndPrune()) {
          case LogicalRelation(_: HadoopFsRelation, _, None, _, _, _) => true
          case _ => false
        }
        checkArchiveRejected(
          intercept[AnalysisException](analyze(archiveAndPrune())),
          "`spark_catalog`.`default`.`events`")
        analyze(archiveThenPrune)
      }
    }
  }

  test("multi-insert compares table names without regard to case") {
    withEventTables("") {
      // The catalog finds a table whatever the case of its name, while the relations keep the
      // name as the statement spells it.
      def lowerCase(ident: Identifier): Identifier = Identifier.of(
        ident.namespace().map(_.toLowerCase(Locale.ROOT)), ident.name().toLowerCase(Locale.ROOT))
      InMemoryTableSessionCatalog.withCustomIdentifierResolver(lowerCase) {
        checkArchiveRejected(
          intercept[AnalysisException](sql(archiveAndPrune(eventsTarget = "EVENTS"))),
          "`spark_catalog`.`default`.`EVENTS`")
      }
      checkAnswer(spark.table("events"), Seq(Row(1, "2026-01-01"), Row(2, "2026-06-01")))
      checkAnswer(spark.table("events_archive"), Nil)
    }
  }
}

/** Injects [[DeltaShapedReads]] through `spark.sql.extensions`. */
class DeltaShapedReadsExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectResolutionRule(DeltaShapedReads(_))
  }
}

/**
 * Replaces a read of a session catalog table that has the table property [[READ_AS]] with a V1
 * relation, the way Delta Lake reads its tables, and leaves the writes of the table V2:
 *  - `name`: a relation with the catalog table of the session catalog, as for a table read by
 *    name;
 *  - `path`: a file source relation over the location of the table without a catalog table, as for
 *    a table read by path.
 * The relations cannot be scanned.
 */
case class DeltaShapedReads(session: SparkSession) extends Rule[LogicalPlan] {
  import DeltaShapedReads._

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUp {
    case r: DataSourceV2Relation if readAs(r).contains("name") =>
      val ident = r.identifier.get
      val catalogTable = session.sessionState.catalog.getTableMetadata(
        TableIdentifier(ident.name(), ident.namespace().headOption))
      val relation =
        new AnalysisOnlyRelation(DataTypeUtils.fromAttributes(r.output), session.sqlContext)
      LogicalRelation(relation, r.output, Some(catalogTable), isStreaming = false, stream = None,
        charVarcharReadMode = None)
    case r: DataSourceV2Relation if readAs(r).contains("path") =>
      val location = new Path(r.table.properties().get(TableCatalog.PROP_LOCATION))
      val relation = HadoopFsRelation(
        new InMemoryFileIndex(session, Seq(location), Map.empty, None),
        partitionSchema = new StructType(),
        dataSchema = DataTypeUtils.fromAttributes(r.output),
        bucketSpec = None,
        fileFormat = new ParquetFileFormat,
        options = Map.empty)(session)
      LogicalRelation(relation, r.output, None, isStreaming = false, stream = None,
        charVarcharReadMode = None)
  }

  private def readAs(r: DataSourceV2Relation): Option[String] =
    Option(r.table.properties().get(READ_AS))
}

object DeltaShapedReads {
  val READ_AS = "multi_insert_test.read_as"
}

// A relation that is analyzed but never scanned.
class AnalysisOnlyRelation(override val schema: StructType, override val sqlContext: SQLContext)
  extends BaseRelation
