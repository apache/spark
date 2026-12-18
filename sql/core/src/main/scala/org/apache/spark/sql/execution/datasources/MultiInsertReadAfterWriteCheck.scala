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

import org.apache.hadoop.fs.Path

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.plans.logical.{Command, CTERelationDef, CTERelationRef, LogicalPlan, Union, V2WriteCommand}
import org.apache.spark.sql.catalyst.trees.TreePattern.UNION
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.BaseRelation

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
 * @param extraWriteTargets the table that an insert command unknown to this module writes, such as
 *                          the Hive insert command.
 */
class MultiInsertReadAfterWriteCheck(
    extraWriteTargets: PartialFunction[LogicalPlan, TableIdentifier] = PartialFunction.empty)
  extends (LogicalPlan => Unit) {

  import MultiInsertReadAfterWriteCheck._

  override def apply(plan: LogicalPlan): Unit = {
    if (plan.containsPattern(UNION) &&
        !SQLConf.get.getConf(SQLConf.LEGACY_ALLOW_MULTI_INSERT_READ_AFTER_WRITE)) {
      // A clause can reference a CTE that is defined outside of it, such as a recursive CTE of the
      // statement, so look up the definitions in the whole plan.
      lazy val cteDefs: Map[Long, CTERelationDef] = {
        val defs = mutable.HashMap.empty[Long, CTERelationDef]
        foreachNestedPlan(plan) {
          case cteDef: CTERelationDef => defs(cteDef.id) = cteDef
          case _ =>
        }
        defs.toMap
      }
      plan.foreach {
        case Union(clauses, _, _)
            if clauses.length > 1 && clauses.forall(_.isInstanceOf[Command]) =>
          checkClauses(clauses, id => cteDefs.get(id))
        case _ =>
      }
    }
  }

  private def checkClauses(
      clauses: Seq[LogicalPlan],
      cteDef: Long => Option[CTERelationDef]): Unit = {
    val earlierWrites = mutable.ArrayBuffer.empty[(Int, WriteTarget)]
    clauses.zipWithIndex.foreach { case (clause, index) =>
      tablesRead(clause, cteDef).foreach { key =>
        earlierWrites.find(_._2.keys.contains(key)).foreach { case (writingIndex, target) =>
          throw QueryCompilationErrors.multiInsertReadAfterWriteError(
            target.nameParts, readingClause = index + 1, writingClause = writingIndex + 1)
        }
      }
      // A clause that reads the table it writes is not checked against its own write.
      writeTarget(clause).foreach(target => earlierWrites += index -> target)
    }
  }

  private def writeTarget(clause: LogicalPlan): Option[WriteTarget] = clause match {
    case i: InsertIntoHadoopFsRelationCommand =>
      val pathKey = PathKey(i.outputPath)
      Some(i.catalogTable.map(t => catalogTableTarget(t.identifier, pathKey))
        .getOrElse(WriteTarget(Seq(i.outputPath.toString), Seq(pathKey))))
    case i: InsertIntoDataSourceCommand =>
      val relationKey = RelationKey(i.logicalRelation.relation)
      Some(i.logicalRelation.catalogTable.map(t => catalogTableTarget(t.identifier, relationKey))
        .getOrElse(WriteTarget(Seq(i.logicalRelation.relation.toString), Seq(relationKey))))
    case w: V2WriteCommand => w.table match {
      case r: DataSourceV2Relation =>
        v2RelationNameParts(r).map(nameParts => WriteTarget(nameParts, Seq(nameKey(nameParts))))
      case _ => None
    }
    case other => extraWriteTargets.lift(other).map(catalogTableTarget(_))
  }

  private def catalogTableTarget(ident: TableIdentifier, keys: TableKey*): WriteTarget = {
    val nameParts = catalogTableNameParts(ident)
    WriteTarget(nameParts, nameKey(nameParts) +: keys)
  }

  // The keys of the tables a clause reads: in its query, in the subqueries and views it reads, in
  // the queries that commands such as InsertIntoDataSourceCommand hold outside of their children,
  // and in the definitions of the CTEs it references.
  private def tablesRead(
      clause: LogicalPlan,
      cteDef: Long => Option[CTERelationDef]): Seq[TableKey] = {
    val keys = mutable.ArrayBuffer.empty[TableKey]
    val visitedCtes = mutable.HashSet.empty[Long]
    def visit(plan: LogicalPlan): Unit = foreachNestedPlan(plan) {
      case ref: CTERelationRef =>
        // A recursive CTE references itself.
        if (visitedCtes.add(ref.cteId)) cteDef(ref.cteId).foreach(d => visit(d.child))
      case l: LogicalRelation =>
        keys ++= l.catalogTable.map(t => nameKey(catalogTableNameParts(t.identifier)))
        keys ++= (l.relation match {
          case fs: HadoopFsRelation => fs.location.rootPaths.map(PathKey)
          case relation => Seq(RelationKey(relation))
        })
      case h: HiveTableRelation =>
        keys += nameKey(catalogTableNameParts(h.tableMeta.identifier))
      case r: DataSourceV2Relation =>
        keys ++= v2RelationNameParts(r).map(nameKey)
      case _ =>
    }
    visit(clause)
    keys.toSeq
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
  // have the same key.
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
