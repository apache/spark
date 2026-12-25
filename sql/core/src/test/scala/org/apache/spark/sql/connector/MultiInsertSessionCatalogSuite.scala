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
import org.apache.spark.sql.internal.StaticSQLConf.{FILESOURCE_TABLE_RELATION_CACHE_SIZE, SPARK_SESSION_EXTENSIONS}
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

  // DSV2SQLInsertTestSuite runs the statements on the tables of a V2 catalog that a clause reads
  // with a V2 relation. Here a clause reads events with the V1 relation of DeltaShapedReads that
  // `isV1Read` accepts, by name or, in the location of events, by path.
  Seq[(String, Boolean, LogicalRelation => Boolean)](
    ("name", false, {
      case LogicalRelation(_: AnalysisOnlyRelation, _, Some(table), _, _, _) =>
        table.identifier.table == "events"
      case _ => false
    }),
    // A read by path has no catalog table, so only the location relates it to the V2 write.
    ("path", true, {
      case LogicalRelation(_: HadoopFsRelation, _, None, _, _, _) => true
      case _ => false
    })
  ).foreach { case (readAs, withLocation, isV1Read) =>
    test(s"multi-insert rejects a clause that reads with a V1 relation by $readAs a session " +
        "catalog table that an earlier V2 write prunes") {
      withTempDir { dir =>
        val location = if (withLocation) s"LOCATION '${dir.toURI}'" else ""
        withEventTables(s"$location TBLPROPERTIES ('${DeltaShapedReads.READ_AS}' = '$readAs')") {
          checkReadsOfEvents(archiveAndPrune())(isV1Read)
          checkArchiveRejected(
            intercept[AnalysisException](analyze(archiveAndPrune())),
            "`spark_catalog`.`default`.`events`")
          analyze(archiveThenPrune)
        }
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

/**
 * Multi-insert statements on tables that a V2 catalog describes with a
 * [[org.apache.spark.sql.connector.catalog.DelegatingTable]], which Spark reads and writes through
 * the V1 path. The V1 identifier of such a table keeps only the last part of its namespace.
 */
@DataSourceV2Test
class MultiInsertDelegatingTableSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.table_catalog", classOf[TestingDataSourceTableCatalog].getName)
    // The session catalog caches the V1 relation of a table under a name that keeps only the last
    // part of its namespace, so in a statement that reads or writes two tables whose namespaces
    // end alike, the second table would get the cached relation of the first one. Without the
    // cache, each table has a relation of its own.
    .set(FILESOURCE_TABLE_RELATION_CACHE_SIZE.key, "0")

  // Writes the JSON directories of the tables `table(base, "a")`, which holds "a", and
  // `table(base, "x")`, which holds "x". Their namespaces end with the same part, `b`.
  private def withNestedNamespaceTables(f: String => Unit): Unit = {
    withTempPath { path =>
      val base = path.getCanonicalPath
      Seq("a", "x").foreach(ns => Seq(ns).toDF("s").write.json(s"$base/$ns/b"))
      withTempView("src") {
        Seq("new").toDF("s").createOrReplaceTempView("src")
        f(base)
      }
    }
  }

  // A table of TestingDataSourceTableCatalog in the namespace `base`.`ns`.`b`, whose data is in
  // the directory base/ns/b.
  private def table(base: String, ns: String): String = s"table_catalog.`$base`.$ns.b.test_ns_json"

  test("multi-insert does not relate tables of a V2 catalog whose namespaces end alike") {
    withNestedNamespaceTables { base =>
      val (first, second) = (table(base, "a"), table(base, "x"))
      // The second clause reads the second table after the first clause wrote the first one.
      sql(s"FROM src INSERT INTO $first SELECT s " +
        s"INSERT INTO $second SELECT s WHERE EXISTS (SELECT 1 FROM $second)")
      checkAnswer(spark.table(first), Seq(Row("a"), Row("new")))
      checkAnswer(spark.table(second), Seq(Row("x"), Row("new")))
    }
  }

  test("multi-insert names a table of a V2 catalog by its full name") {
    withNestedNamespaceTables { base =>
      val (first, second) = (table(base, "a"), table(base, "x"))
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"FROM src INSERT INTO $first SELECT s " +
            s"INSERT INTO $second SELECT s WHERE EXISTS (SELECT 1 FROM $first)")
        },
        condition = "UNSUPPORTED_INSERT.MULTI_INSERT_READ_AFTER_WRITE",
        sqlState = Some("42809"),
        parameters = Map(
          "relation" -> s"`table_catalog`.`$base`.`a`.`b`.`test_ns_json`",
          "readingClause" -> "2",
          "writingClause" -> "1"))
      checkAnswer(spark.table(first), Row("a"))
      checkAnswer(spark.table(second), Row("x"))
    }
  }
}
