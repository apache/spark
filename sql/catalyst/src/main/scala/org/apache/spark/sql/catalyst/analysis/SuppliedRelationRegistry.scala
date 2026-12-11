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

package org.apache.spark.sql.catalyst.analysis

import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{
  AddCheckConstraint,
  CacheTable,
  Filter,
  LogicalPlan,
  SubqueryAlias,
  UncacheTable
}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{CatalogManager, LookupCatalog}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.IdentifierHelper
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.metricview.logical.MetricViewPlaceholder
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.LexicalThreadLocal

/**
 * What analysis knows about a relation. A missing schema would need to be inferred by executing
 * the DDL; it is distinct from a query's known zero-column schema. A caller supplies only a
 * schema, while a CREATE statement also identifies the kind of object it creates.
 */
private[sql] case class SuppliedRelation(schema: Option[StructType], kind: SuppliedRelation.Kind)

private[sql] object SuppliedRelation {
  sealed trait Kind
  case object Unspecified extends Kind
  case object Table extends Kind
  case object View extends Kind

  /** Normalize the schema once so every stand-in exposes the same types as a real relation. */
  def apply(schema: Option[StructType], kind: Kind): SuppliedRelation =
    new SuppliedRelation(schema.map(CharVarcharUtils.replaceCharVarcharWithStringInSchema), kind)
}

/**
 * A lexical registry of schema-only relations supplied by an analysis caller.
 *
 * Supplied names are stored as canonical identities. During lookup, a match
 * eclipses the real table or view of that identity (temp view, global temp
 * view, persistent table, or persistent view) for that analysis only.
 */
private[sql] object SuppliedRelationRegistry
  extends LexicalThreadLocal[Seq[(Seq[String], SuppliedRelation)]] {

  val IDENTITY_TAG: TreeNodeTag[Seq[String]] =
    TreeNodeTag[Seq[String]]("suppliedRelationIdentity")

  /** Install `relations`, whose names must already be [[canonicalize]]d. */
  def create(relations: Seq[(Seq[String], SuppliedRelation)]): Handle = {
    if (relations.isEmpty) createHandle(None) else createHandle(Some(relations))
  }

  /**
   * The supplied relation named `nameParts`, even if its schema is unknown. The name and resolver
   * are evaluated only when a registry is installed.
   */
  def lookup(
      nameParts: => Seq[String],
      resolver: => ((String, String) => Boolean)): Option[SuppliedRelation] = {
    get().flatMap(relations => SuppliedNames.find(relations, nameParts, resolver))
  }

  /**
   * Set on a relation that names a catalog object, so no supplied relation stands in for it: the
   * target of ADD CONSTRAINT, CACHE TABLE, or UNCACHE TABLE, and any relation in the definition
   * of a metric view (its source, filter, and subqueries in its source, filter, dimension, or
   * measure expressions), which reads the relations it was written over, as a view body does.
   */
  val CATALOG_TARGET_TAG: TreeNodeTag[Unit] = TreeNodeTag[Unit]("suppliedCatalogTarget")

  private def tagSubqueryPlans(plan: LogicalPlan): Unit = {
    plan.foreachWithSubqueries {
      case u: UnresolvedRelation => u.setTagValue(CATALOG_TARGET_TAG, ())
      case _ =>
    }
  }

  /**
   * Tags every relation of `placeholder`, the planned definition of a metric view, as a catalog
   * object: its source and filter (including subqueries) and any subquery in its dimension or
   * measure expressions.
   */
  def markCatalogOnly(placeholder: MetricViewPlaceholder): Unit = {
    tagSubqueryPlans(placeholder.child)
    placeholder.inputColumns.foreach { col =>
      col.expr.foreach {
        case s: SubqueryExpression => tagSubqueryPlans(s.plan)
        case _ =>
      }
    }
  }

  /** Tags the catalog-only command targets in `plan`. Does nothing without supplied relations. */
  def markCatalogTargets(plan: LogicalPlan): Unit = {
    if (get().nonEmpty) {
      plan.foreach {
        case AddCheckConstraint(Filter(_, u: UnresolvedRelation), _, _) =>
          u.setTagValue(CATALOG_TARGET_TAG, ())
        case CacheTable(u: UnresolvedRelation, _, _, _, _) =>
          u.setTagValue(CATALOG_TARGET_TAG, ())
        case UncacheTable(u: UnresolvedRelation, _, _) =>
          u.setTagValue(CATALOG_TARGET_TAG, ())
        case _ =>
      }
    }
  }

  def isSupplied(plan: LogicalPlan): Boolean = plan match {
    case s: SubqueryAlias => isSupplied(s.child)
    case other => other.getTagValue(IDENTITY_TAG).isDefined
  }

  def sessionIdentity(name: String): Seq[String] = SuppliedNames.sessionIdentity(name)

  /** Name resolution of `catalogManager`, the one relation resolution uses for a statement. */
  private class StatementNames(override protected val catalogManager: CatalogManager)
    extends LookupCatalog

  /**
   * The identity a supplied name is stored and matched under, spelled as the
   * catalog's own name and the global temp database's configured name, so that
   * a lookup under any case spelling of the same object finds it: `system.session.v`
   * for a session-qualified name, the global temp database name for a two-part global
   * temp view, and otherwise the name parts that `CatalogAndIdentifier` qualifies the
   * name to, which is the probe a lookup of the same name makes. Idempotent.
   *
   * Throws the analysis error of `CatalogAndIdentifier` for a name that the catalog
   * cannot hold, such as `spark_catalog.t`.
   */
  def canonicalize(
      catalogManager: CatalogManager,
      nameParts: Seq[String]): Seq[String] = {
    if (CatalogManager.isSessionQualifiedViewName(nameParts)) {
      sessionIdentity(nameParts.last)
    } else if (nameParts.length == 2 &&
        catalogManager.v1SessionCatalog.isGlobalTempViewDB(nameParts.head)) {
      Seq(SQLConf.get.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE), nameParts.last)
    } else {
      val names = new StatementNames(catalogManager)
      import names.CatalogAndIdentifier
      nameParts match {
        case CatalogAndIdentifier(catalog, ident) => ident.toQualifiedNameParts(catalog)
      }
    }
  }
}
