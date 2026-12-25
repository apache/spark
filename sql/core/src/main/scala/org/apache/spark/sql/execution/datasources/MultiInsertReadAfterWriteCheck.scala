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

package org.apache.spark.sql.execution.datasources

import java.util.Locale

import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path

import org.apache.spark.sql.catalyst.catalog.{CatalogTable, HiveTableRelation}
import org.apache.spark.sql.catalyst.plans.logical.{Command, CommandResult, CTERelationDef, CTERelationRef, LogicalPlan, Union, V2WriteCommand, WithCTE}
import org.apache.spark.sql.catalyst.trees.TreePattern.UNION
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.catalog.{CatalogManager, TableCatalog}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, ExternalLookupRelation, FileTable}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{BaseRelation, InsertableRelation}

/**
 * Rejects a multi-insert statement (`FROM src INSERT ... INSERT ...`) in which an INSERT clause
 * reads a table that an earlier INSERT clause of the same statement writes.
 *
 * Such a statement analyzes to a [[Union]] of insert commands, which run one after another, each
 * to completion. A clause can read what the earlier clauses wrote if its scan lists the files of a
 * table when the clause runs, as a Hive table scan does, or if it reads through the file index that
 * the file source insert of an earlier clause refreshes after it writes, as a read of a file source
 * table or of a temporary view over a path can: an archiving clause after an INSERT OVERWRITE that
 * prunes the table finds nothing to archive. A clause may still read the table it writes itself,
 * which a single INSERT handles, unless an earlier clause also writes that table, and several
 * clauses may write one table.
 *
 * A read and a write are of the same table when they have a key in common:
 *  - the name of the table, compared without regard to case unless `spark.sql.caseSensitive` is
 *    true;
 *  - the path of the table data, qualified if it has no scheme: a root path of a file source
 *    relation, the output path of a file source insert, the location of a Hive table, the
 *    location in the properties of a DSv2 table that a clause writes, or a root path of a DSv2
 *    file source table that a clause reads;
 *  - the relation of a V1 data source, if it is an [[InsertableRelation]].
 * A read that Spark plans as a DSv2 scan of a table with a catalog and an identifier, also the
 * lookup side of an external lookup join, has the name key, and no other key unless its table is a
 * file source table. A read with time travel (VERSION AS OF or TIMESTAMP AS OF) has it too:
 * whether such a read can see what an earlier clause wrote depends on how the connector loads the
 * version, which the check cannot tell. A DSv2 read of a file source table, which a DataFrame read
 * of files by path gives when the internal spark.sql.sources.useV1SourceList leaves the format
 * out and which a catalog plugin can return for an identifier, also has the
 * root paths of its file index, as a V1 file source read has: Spark plans an insert into such a
 * table as a file source insert without a table, which has only the key of its output path. Any
 * other DSv2 read without a catalog identifier, for example of a connector by path, has no key,
 * so it is not related to any write. A V1 read without a table whose relation is neither a file
 * source relation nor an InsertableRelation has no key either, and neither has a read of a
 * DataFrame that Spark builds from an RDD, a LogicalRDD or an ExternalRDD, for example with
 * createDataFrame or by a checkpoint, as the RDD names neither a table nor a location. The check
 * compares tables, not partitions or the data that a scan sees, so it also rejects a clause that
 * reads only partitions that the earlier clauses do not write, a scan that is fixed when the plan
 * is built, a read with SQL on files of a path that the earlier clauses only append to, whose file
 * index lists the files when the statement is analyzed, or a read of such a path through a
 * DataFrame or a table of a catalog plugin that Spark plans as a DSv2 file source scan. Keys must
 * be equal, so the check does not relate a write to a read of the same data under another name or
 * path, such as a path inside the location of the written table or another table whose location is
 * inside that location, and it does not reject such a read.
 *
 * CheckAnalysis runs the check on the analyzed plan itself, not on the copy with the CTEs inlined
 * that most checks get, so that the definition of every CTE that a clause references is in the
 * plan (see `CheckAnalysis.extendedCheckRulesBeforeCTEInlining`).
 *
 * @param session the session whose Hadoop configuration qualifies a path that has no scheme.
 * @param extraWriteTargets the table that an insert command unknown to this module writes, such as
 *                          the Hive insert command.
 */
class MultiInsertReadAfterWriteCheck(
    session: SparkSession,
    extraWriteTargets: PartialFunction[LogicalPlan, CatalogTable] = PartialFunction.empty)
  extends (LogicalPlan => Unit) {

  import MultiInsertReadAfterWriteCheck._

  override def apply(plan: LogicalPlan): Unit = {
    if (plan.containsPattern(UNION) &&
        !SQLConf.get.getConf(SQLConf.LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE)) {
      // The plan has all of its CTE definitions: CheckAnalysis does not inline its CTEs for this
      // check. A clause references a CTE by its id, also in a query that a command holds outside
      // of its children, such as the query of InsertIntoDataSourceCommand, which the inlining
      // would not reach. So find the bodies of each CTE by its id in its definitions. Two
      // definitions can have one id: the stored plans of temporary views that CACHE TABLE ... AS
      // WITH creates when spark.sql.legacy.storeAnalyzedPlanForView is true number their CTEs
      // from 0. When Spark inlines the CTEs, it gives every reference to such an id one body: that
      // of the first WithCTE node it meets that holds the id, unless a later such node also holds
      // an id that it has not met, whose definitions then replace the earlier ones. The check
      // cannot tell which body that is, so a reference reads every definition of its id.
      lazy val cteBodies: Map[Long, Seq[LogicalPlan]] = {
        // A view that a statement reads twice repeats its definitions, which count once.
        val bodies = mutable.LinkedHashMap.empty[Long, mutable.LinkedHashSet[LogicalPlan]]
        foreachNestedPlan(plan, cteDefinitions = true) {
          case cteDef: CTERelationDef =>
            bodies.getOrElseUpdate(cteDef.id, mutable.LinkedHashSet.empty) += cteDef.child
          case _ =>
        }
        bodies.map { case (id, idBodies) => id -> idBodies.toSeq }.toMap
      }
      plan.foreach {
        // A multi-insert analyzes to a Union of commands. A Union that has a child that is not a
        // command is not checked, on purpose.
        case Union(clauses, _, _)
            if clauses.length > 1 && clauses.forall(_.isInstanceOf[Command]) =>
          checkClauses(clauses, id => cteBodies.getOrElse(id, Nil))
        case _ =>
      }
    }
  }

  private def checkClauses(
      clauses: Seq[LogicalPlan],
      cteBodies: Long => Seq[LogicalPlan]): Unit = {
    // Built only for the first path that has no scheme.
    lazy val hadoopConf = session.sessionState.newHadoopConf()
    // The same data can be named by a path with or without a scheme, so qualify every path that
    // has no scheme. A path that has a scheme is used as it is, which keeps the cost low for a
    // source with many root paths.
    def normalize(key: TableKey): TableKey = key match {
      case PathKey(path) if path.toUri.getScheme == null =>
        try {
          PathKey(path.getFileSystem(hadoopConf).makeQualified(path))
        } catch {
          case NonFatal(_) => key
        }
      case _ => key
    }
    // The first clause that writes each key. The earlier clauses can write one table under keys
    // that have different first writers, such as its name and its path, so every key that a clause
    // reads is looked up, and the error names the earliest clause that writes one of them, with the
    // table that clause writes.
    val firstWriters = mutable.HashMap.empty[TableKey, (Int, WriteTarget)]
    clauses.zipWithIndex.foreach { case (clause, index) =>
      val earlierWriters =
        tablesRead(clause, cteBodies).flatMap(key => firstWriters.get(normalize(key)))
      earlierWriters.minByOption(_._1).foreach { case (writingIndex, target) =>
        throw QueryCompilationErrors.multiInsertReadAfterWriteError(
          target.relation, readingClause = index + 1, writingClause = writingIndex + 1)
      }
      // A clause that reads the table it writes is not checked against its own write, which is
      // added after its reads are checked. It is checked against an earlier write of that table.
      writeTarget(clause).foreach { target =>
        target.keys.foreach(key => firstWriters.getOrElseUpdate(normalize(key), index -> target))
      }
    }
  }

  // The table that a clause writes. These clauses have no write target, on purpose: INSERT
  // OVERWRITE DIRECTORY (InsertIntoDataSourceDirCommand, InsertIntoHiveDirCommand), whose queries
  // are still checked as reads; a V2 write to a relation without a catalog and an identifier; an
  // insert into a stand-in relation of parse_sql (InsertIntoSuppliedRelation), which parse_sql
  // only analyzes; and an insert command that a connector plans itself. A read of a stand-in, a
  // LocalRelation, has no key either, so parse_sql in ANALYZE mode does not report the error of
  // this check for a multi-insert whose clauses read and write stand-ins.
  private def writeTarget(clause: LogicalPlan): Option[WriteTarget] = clause match {
    case i: InsertIntoHadoopFsRelationCommand =>
      val nameParts = i.catalogTable.map(catalogTableNameParts)
      Some(WriteTarget(
        nameParts.map(tableName).getOrElse(i.outputPath.toString),
        nameParts.map(nameKey).toSeq :+ PathKey(i.outputPath)))
    case i: InsertIntoDataSourceCommand =>
      val relation = i.logicalRelation
      // A relation without a table is named by its path if it is a file source relation with one
      // root path, as a file source insert without a table is, and else by its class: the string
      // of a relation can be an object identity that changes from run to run.
      val name = relation.catalogTable.map(t => tableName(catalogTableNameParts(t)))
        .getOrElse(relation.relation match {
          case fs: HadoopFsRelation if fs.location.rootPaths.length == 1 =>
            fs.location.rootPaths.head.toString
          case other => other.getClass.getName
        })
      Some(WriteTarget(name, logicalRelationKeys(relation)))
    case w: V2WriteCommand => w.table match {
      case r: DataSourceV2Relation =>
        v2RelationNameParts(r).map(parts => WriteTarget(tableName(parts), v2WriteKeys(r)))
      case _ => None
    }
    case other => extraWriteTargets.lift(other).map { table =>
      WriteTarget(tableName(catalogTableNameParts(table)), catalogTableKeys(table))
    }
  }

  // The keys of the tables a clause reads: in its query, in the subqueries and views it reads, in
  // the queries that commands such as InsertIntoDataSourceCommand hold outside of their children,
  // and in the bodies of the CTEs it references: every body of a CTE id that `cteBodies` gives. A
  // CTE definition that nothing references adds no key, because Spark drops it without running it.
  // The result of a command that the clause reads, such as that of a temporary view over the
  // DataFrame that spark.sql returns for a command, adds no key (see `foreachNestedPlan`).
  private def tablesRead(
      clause: LogicalPlan,
      cteBodies: Long => Seq[LogicalPlan]): Seq[TableKey] = {
    val keys = mutable.ArrayBuffer.empty[TableKey]
    val visitedCtes = mutable.HashSet.empty[Long]
    def visit(plan: LogicalPlan): Unit = foreachNestedPlan(plan, cteDefinitions = false) {
      case ref: CTERelationRef =>
        // A clause can reference one CTE several times.
        if (visitedCtes.add(ref.cteId)) cteBodies(ref.cteId).foreach(visit)
      case l: LogicalRelation =>
        keys ++= logicalRelationKeys(l)
      case h: HiveTableRelation =>
        keys ++= catalogTableKeys(h.tableMeta)
      // A DSv2 read of a table with a catalog and an identifier adds the name of the table, and no
      // location unless the table is a file source table. A DSv2 catalog can report one location
      // for identifiers that read other data (a branch, a tag, a snapshot, a metadata table or a
      // copy), and a DSv2 scan is built before any clause runs, unless a command plans its query
      // when it runs, as InsertIntoDataSourceCommand does. A read with time travel (VERSION AS OF
      // or TIMESTAMP AS OF) adds the name too: whether it can read what an earlier clause wrote
      // depends on how the connector loads the version. The keys come from `v2ReadKeys`.
      case r: DataSourceV2Relation =>
        keys ++= v2ReadKeys(r)
      // The lookup side of an external lookup join that a DataFrame read of a lookup-only table
      // builds. It holds the DSv2 relation of the table outside of its children.
      case l: ExternalLookupRelation =>
        keys ++= v2ReadKeys(l.relation)
      // Any other node adds no key of its own; the walk still visits the plans nested in it (see
      // `foreachNestedPlan`). A LogicalRDD or an ExternalRDD, which a DataFrame that Spark builds
      // from an RDD reads, names neither a table nor a location, so a read through it is not
      // related to any write.
      case _ =>
    }
    visit(clause)
    keys.toSeq
  }

  // The keys of a V1 relation, the same whether a clause reads or writes it. The relation is a key
  // only if it is an InsertableRelation: only the target of InsertIntoDataSourceCommand writes a
  // relation, and DataSourceAnalysis plans that command only for an InsertableRelation.
  private def logicalRelationKeys(l: LogicalRelation): Seq[TableKey] = {
    val pathKeys = l.relation match {
      case fs: HadoopFsRelation => fs.location.rootPaths.map(PathKey)
      case _ => Nil
    }
    val relationKey = l.relation match {
      case _: InsertableRelation => Some(RelationKey(l.relation))
      case _ => None
    }
    l.catalogTable.map(t => nameKey(catalogTableNameParts(t))).toSeq ++ pathKeys ++ relationKey
  }

  // The keys of a table that the session catalog describes, such as a Hive table, the same whether
  // a clause reads or writes it.
  private def catalogTableKeys(table: CatalogTable): Seq[TableKey] =
    nameKey(catalogTableNameParts(table)) +:
      table.storage.locationUri.map(uri => PathKey(new Path(uri))).toSeq

  // The keys of a DSv2 relation that a clause reads: the name of the table if the relation has a
  // catalog and an identifier; and, if its table is a file source table, also when it has an
  // identifier, the root paths of its file index, as for a V1 file source relation (see
  // `logicalRelationKeys`). Spark plans an insert into a file source table, also one that a
  // catalog returns for an identifier, as a file source insert without a table (see
  // FallBackFileSourceV2), whose only key is its output path. The index lists the files when the
  // relation is built, and Spark refreshes it only when an insert writes through it or when a
  // plan that reads it is cached, which does not change a scan that is already planned, so after
  // an INSERT OVERWRITE of the path the read can fail or, with spark.sql.files.ignoreMissingFiles,
  // miss rows. A relation without a catalog identifier whose table is not a file source table has
  // no key, as the check cannot tell which data a connector reads.
  private def v2ReadKeys(r: DataSourceV2Relation): Seq[TableKey] = {
    val rootPaths = r.table match {
      case fileTable: FileTable => fileTable.fileIndex.rootPaths
      case _ => Nil
    }
    v2RelationNameParts(r).map(nameKey).toSeq ++ rootPaths.map(PathKey)
  }

  // The keys of a DSv2 table that a clause writes: its name, and the location in its properties,
  // which relates the write to a read of the table by path, a V1 read or a DSv2 read of a file
  // source table. A location that is not a valid path adds no key.
  private def v2WriteKeys(r: DataSourceV2Relation): Seq[TableKey] = {
    val location =
      Option(r.table.properties()).flatMap(p => Option(p.get(TableCatalog.PROP_LOCATION)))
    v2RelationNameParts(r).map(nameKey).toSeq ++
      location.filter(_.nonEmpty).flatMap(l => Try(new Path(l)).toOption).map(PathKey)
  }

  // Applies `f` to `plan` and to every plan nested in it: its children, its subqueries and the
  // query plans it holds outside of its children, but not the plan that a command result holds.
  // Of the children of a WithCTE, it visits the CTE definitions only if `cteDefinitions` is true,
  // and else only the plan of the WithCTE, so that a walk reaches the body of a CTE only through a
  // reference to the CTE.
  private def foreachNestedPlan(
      plan: LogicalPlan,
      cteDefinitions: Boolean)(f: LogicalPlan => Unit): Unit = {
    f(plan)
    val innerPlans = plan match {
      // A command result, such as the plan of the DataFrame that spark.sql returns for a command,
      // holds the rows that the command returned when it ran, before the statement. The plan of
      // the command that it holds is only displayed for EXPLAIN, so a clause does not read it.
      // Neither do the CTE definitions in that plan give a body to any CTE reference of the
      // statement, as InlineCTE walks only the children and the subqueries of a node.
      case _: CommandResult => Nil
      case _ => plan.innerChildren.collect { case p: LogicalPlan => p }
    }
    val subqueries = plan.subqueries.filterNot(s => innerPlans.exists(_ eq s))
    val children = plan match {
      case w: WithCTE if !cteDefinitions => Seq(w.plan)
      case _ => plan.children
    }
    (innerPlans ++ subqueries ++ children).foreach(foreachNestedPlan(_, cteDefinitions)(f))
  }

  // The name of a table with its catalog. The identifier of the metadata of a table that a V2
  // catalog describes with a DelegatingTable keeps only the last part of a namespace with several
  // parts, so its name is the multipart identifier, which starts with the catalog.
  private def catalogTableNameParts(table: CatalogTable): Seq[String] =
    table.multipartIdentifier.getOrElse {
      val ident = table.identifier
      Seq(ident.catalog.getOrElse(CatalogManager.SESSION_CATALOG_NAME)) ++
        ident.database.toSeq :+ ident.table
    }

  // A table as the error names it, a quoted identifier. The error names a path as it is, and
  // another relation by its class.
  private def tableName(nameParts: Seq[String]): String = QueryCompilationErrors.toSQLId(nameParts)

  private def v2RelationNameParts(r: DataSourceV2Relation): Option[Seq[String]] =
    (r.catalog, r.identifier) match {
      case (Some(catalog), Some(ident)) =>
        Some(Seq(catalog.name()) ++ ident.namespace() :+ ident.name())
      case _ => None
    }

  // A V1 read of `spark_catalog.db.t` and a V2 write of `t` in namespace `db` of `spark_catalog`
  // have the same key. Unless `spark.sql.caseSensitive` is true, names that differ only in case
  // have the same key, also for two tables of a catalog whose names are case-sensitive.
  // TODO: When `spark.sql.caseSensitive` is true, names are compared as each relation spells
  // them, so two spellings of one table that the catalog resolves alike get different keys, and a
  // clause that reads the table under one spelling after an earlier clause writes it under the
  // other is not rejected, unless another key, such as the path of the table, relates them.
  private def nameKey(nameParts: Seq[String]): TableKey = NameKey(
    if (SQLConf.get.caseSensitiveAnalysis) nameParts else nameParts.map(_.toLowerCase(Locale.ROOT)))
}

object MultiInsertReadAfterWriteCheck {
  // An identity of a table that both a read and a write of the table have.
  private sealed trait TableKey
  private case class NameKey(nameParts: Seq[String]) extends TableKey
  private case class PathKey(path: Path) extends TableKey
  private case class RelationKey(relation: BaseRelation) extends TableKey

  // The table an INSERT clause writes, as the error names it, and its keys.
  private case class WriteTarget(relation: String, keys: Seq[TableKey])
}
