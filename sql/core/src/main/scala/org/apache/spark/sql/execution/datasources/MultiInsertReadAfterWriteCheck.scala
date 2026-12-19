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

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, HiveTableRelation}
import org.apache.spark.sql.catalyst.plans.logical.{Command, CTERelationDef, CTERelationRef, LogicalPlan, Union, UnionLoop, V2WriteCommand}
import org.apache.spark.sql.catalyst.trees.TreePattern.UNION
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.catalog.{CatalogManager, TableCatalog}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{BaseRelation, InsertableRelation}

/**
 * Rejects a multi-insert statement (`FROM src INSERT ... INSERT ...`) in which an INSERT clause
 * reads a table that an earlier INSERT clause of the same statement writes.
 *
 * Such a statement analyzes to a [[Union]] of insert commands, which run one after another, each
 * to completion. A clause whose scan lists the data of a table only when the clause runs, as file
 * and Hive table scans do, can read what the earlier clauses wrote: an archiving clause after
 * an INSERT OVERWRITE that prunes the table finds nothing to archive. A clause may still read the
 * table it writes itself, which a single INSERT handles, and several clauses may write one table.
 *
 * A read and a write are of the same table when they have a key in common:
 *  - the name of the table, compared without regard to case unless `spark.sql.caseSensitive` is
 *    true;
 *  - the path of the table data, qualified if it has no scheme: a root path of a file source
 *    relation, the output path of a file source insert, the location of a Hive table, or the
 *    location in the properties of a DSv2 table that a clause writes;
 *  - the relation of a V1 data source, if it is an [[InsertableRelation]].
 * A read that Spark plans as a DSv2 scan has only the name key, and none if it uses time travel:
 * it then reads a version that is fixed at analysis, so an earlier clause cannot change what it
 * reads. A connector that plans a read with time travel another way, as a V1 relation, can still
 * make the statement fail. The check compares tables, not partitions or the data that a scan
 * sees, so it also rejects a clause that reads only partitions that the earlier clauses do not
 * write, or a scan that is fixed when the plan is built.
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
      // CheckAnalysis inlines the CTEs before this check runs. A CTE reference is left only in a
      // query that a command holds outside of its children, such as the query of
      // InsertIntoDataSourceCommand, and inlining drops the definition of a CTE whose body it puts
      // into another clause. So find the body by the CTE id: in the definition, or in the
      // UnionLoop of a recursive CTE that inlining put into another clause. The inlined body of a
      // CTE that is not recursive has no id, so a reference to it adds no table.
      lazy val cteBodies: Map[Long, LogicalPlan] = {
        val bodies = mutable.HashMap.empty[Long, LogicalPlan]
        foreachNestedPlan(plan) {
          case cteDef: CTERelationDef => bodies(cteDef.id) = cteDef.child
          case loop: UnionLoop => bodies.getOrElseUpdate(loop.id, loop)
          case _ =>
        }
        bodies.toMap
      }
      plan.foreach {
        // A multi-insert analyzes to a Union of commands. A Union that has a child that is not a
        // command is not checked, on purpose.
        case Union(clauses, _, _)
            if clauses.length > 1 && clauses.forall(_.isInstanceOf[Command]) =>
          checkClauses(clauses, id => cteBodies.get(id))
        case _ =>
      }
    }
  }

  private def checkClauses(
      clauses: Seq[LogicalPlan],
      cteBody: Long => Option[LogicalPlan]): Unit = {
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
    // The first clause that writes each key, which the error names.
    val firstWriters = mutable.HashMap.empty[TableKey, (Int, WriteTarget)]
    clauses.zipWithIndex.foreach { case (clause, index) =>
      tablesRead(clause, cteBody).foreach { key =>
        firstWriters.get(normalize(key)).foreach { case (writingIndex, target) =>
          throw QueryCompilationErrors.multiInsertReadAfterWriteError(
            target.nameParts, readingClause = index + 1, writingClause = writingIndex + 1)
        }
      }
      // A clause that reads the table it writes is not checked against its own write.
      writeTarget(clause).foreach { target =>
        target.keys.foreach(key => firstWriters.getOrElseUpdate(normalize(key), index -> target))
      }
    }
  }

  // The table that a clause writes. These clauses have no write target, on purpose: INSERT
  // OVERWRITE DIRECTORY (InsertIntoDataSourceDirCommand, InsertIntoHiveDirCommand), whose queries
  // are still checked as reads; a V2 write to a relation without a catalog and an identifier; and
  // an insert command that a connector plans itself.
  private def writeTarget(clause: LogicalPlan): Option[WriteTarget] = clause match {
    case i: InsertIntoHadoopFsRelationCommand =>
      val nameParts = i.catalogTable.map(t => catalogTableNameParts(t.identifier))
      Some(WriteTarget(
        nameParts.getOrElse(Seq(i.outputPath.toString)),
        nameParts.map(nameKey).toSeq :+ PathKey(i.outputPath)))
    case i: InsertIntoDataSourceCommand =>
      val relation = i.logicalRelation
      // A relation without a table is named by its path if it is a file source relation with one
      // root path, as a file source insert without a table is, and else by the relation.
      val nameParts = relation.catalogTable.map(t => catalogTableNameParts(t.identifier))
        .getOrElse(relation.relation match {
          case fs: HadoopFsRelation if fs.location.rootPaths.length == 1 =>
            Seq(fs.location.rootPaths.head.toString)
          case other => Seq(other.toString)
        })
      Some(WriteTarget(nameParts, logicalRelationKeys(relation)))
    case w: V2WriteCommand => w.table match {
      case r: DataSourceV2Relation => v2RelationNameParts(r).map(WriteTarget(_, v2WriteKeys(r)))
      case _ => None
    }
    case other => extraWriteTargets.lift(other).map { table =>
      WriteTarget(catalogTableNameParts(table.identifier), catalogTableKeys(table))
    }
  }

  // The keys of the tables a clause reads: in its query, in the subqueries and views it reads, in
  // the queries that commands such as InsertIntoDataSourceCommand hold outside of their children,
  // and in the bodies of the CTEs it references.
  private def tablesRead(
      clause: LogicalPlan,
      cteBody: Long => Option[LogicalPlan]): Seq[TableKey] = {
    val keys = mutable.ArrayBuffer.empty[TableKey]
    val visitedCtes = mutable.HashSet.empty[Long]
    def visit(plan: LogicalPlan): Unit = foreachNestedPlan(plan) {
      case ref: CTERelationRef =>
        // A clause can reference one CTE several times.
        if (visitedCtes.add(ref.cteId)) cteBody(ref.cteId).foreach(visit)
      case l: LogicalRelation =>
        keys ++= logicalRelationKeys(l)
      case h: HiveTableRelation =>
        keys ++= catalogTableKeys(h.tableMeta)
      // A DSv2 read adds only the name of the table. A DSv2 catalog can report one location for
      // identifiers that read other data (a branch, a tag, a snapshot, a metadata table or a
      // copy), and a DSv2 scan is built before any clause runs, unless a command plans its query
      // when it runs, as InsertIntoDataSourceCommand does. A read with time travel reads a version
      // that is fixed at analysis, so it adds no key.
      case r: DataSourceV2Relation if r.timeTravelSpec.isEmpty =>
        keys ++= v2RelationNameParts(r).map(nameKey)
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
    l.catalogTable.map(t => nameKey(catalogTableNameParts(t.identifier))).toSeq ++ pathKeys ++
      relationKey
  }

  // The keys of a table that the session catalog describes, such as a Hive table, the same whether
  // a clause reads or writes it.
  private def catalogTableKeys(table: CatalogTable): Seq[TableKey] =
    nameKey(catalogTableNameParts(table.identifier)) +:
      table.storage.locationUri.map(uri => PathKey(new Path(uri))).toSeq

  // The keys of a DSv2 table that a clause writes: its name, and the location in its properties,
  // which relates the write to a V1 read of the table by path. A location that is not a valid path
  // adds no key.
  private def v2WriteKeys(r: DataSourceV2Relation): Seq[TableKey] = {
    val location =
      Option(r.table.properties()).flatMap(p => Option(p.get(TableCatalog.PROP_LOCATION)))
    v2RelationNameParts(r).map(nameKey).toSeq ++
      location.filter(_.nonEmpty).flatMap(l => Try(new Path(l)).toOption).map(PathKey)
  }

  // Applies `f` to `plan` and to every plan nested in it: its children, its subqueries and the
  // query plans it holds outside of its children.
  private def foreachNestedPlan(plan: LogicalPlan)(f: LogicalPlan => Unit): Unit = {
    f(plan)
    val innerPlans = plan.innerChildren.collect { case p: LogicalPlan => p }
    val subqueries = plan.subqueries.filterNot(s => innerPlans.exists(_ eq s))
    (innerPlans ++ subqueries ++ plan.children).foreach(foreachNestedPlan(_)(f))
  }

  private def catalogTableNameParts(ident: TableIdentifier): Seq[String] =
    Seq(ident.catalog.getOrElse(CatalogManager.SESSION_CATALOG_NAME)) ++
      ident.database.toSeq :+ ident.table

  private def v2RelationNameParts(r: DataSourceV2Relation): Option[Seq[String]] =
    (r.catalog, r.identifier) match {
      case (Some(catalog), Some(ident)) =>
        Some(Seq(catalog.name()) ++ ident.namespace() :+ ident.name())
      case _ => None
    }

  // A V1 read of `spark_catalog.db.t` and a V2 write of `t` in namespace `db` of `spark_catalog`
  // have the same key. Unless `spark.sql.caseSensitive` is true, names that differ only in case
  // have the same key, also for two tables of a catalog whose names are case-sensitive.
  private def nameKey(nameParts: Seq[String]): TableKey = NameKey(
    if (SQLConf.get.caseSensitiveAnalysis) nameParts else nameParts.map(_.toLowerCase(Locale.ROOT)))
}

object MultiInsertReadAfterWriteCheck {
  // An identity of a table that both a read and a write of the table have.
  private sealed trait TableKey
  private case class NameKey(nameParts: Seq[String]) extends TableKey
  private case class PathKey(path: Path) extends TableKey
  private case class RelationKey(relation: BaseRelation) extends TableKey

  // The table an INSERT clause writes, and the name of the table in the error.
  private case class WriteTarget(nameParts: Seq[String], keys: Seq[TableKey])
}
