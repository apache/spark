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

import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Alias, Cast, NamedExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, View}
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.metricview.logical.MetricViewPlaceholder
import org.apache.spark.sql.types.{DataType, MetadataBuilder}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

object ViewResolution {
  def resolve(
      view: View,
      options: CaseInsensitiveStringMap,
      resolveChild: LogicalPlan => LogicalPlan,
      checkAnalysis: LogicalPlan => Unit): View = {
    // The view's child should be a logical plan parsed from the `desc.viewText`, the variable
    // `viewText` should be defined, or else we throw an error on the generation of the View
    // operator.

    // Resolve all the UnresolvedRelations and Views in the child.
    val newChild = withV2ViewColumnTypes(view.desc,
      resolveInViewContext(view.desc, view.isTempView, view, view.child, resolveChild))

    // Fail the analysis eagerly because outside AnalysisContext, the unresolved operators
    // inside a view maybe resolved incorrectly.
    checkAnalysis(newChild)

    view.copy(child = withQueryCharVarcharTypes(view.desc, newChild), options = options)
  }

  /**
   * Gives the columns of a view WITH SCHEMA TYPE EVOLUTION the CHAR/VARCHAR types of its query's
   * columns, as their other types. [[SessionCatalog]] aliases the query's columns with the
   * metadata stored for the view's columns, which keeps their comments, but also the CHAR/VARCHAR
   * types the view was created with.
   */
  def withQueryCharVarcharTypes(desc: CatalogTable, child: LogicalPlan): LogicalPlan = {
    child match {
      case project: Project if desc.viewSchemaMode == SchemaTypeEvolution =>
        project.mapExpressions {
          case alias @ Alias(column: NamedExpression, name) =>
            val metadata = new MetadataBuilder()
              .withMetadata(CharVarcharUtils.cleanMetadata(alias.metadata))
            CharVarcharUtils.getRawTypeString(column.metadata).foreach { rawType =>
              metadata.putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType)
            }
            Alias(column, name)(
              exprId = alias.exprId,
              qualifier = alias.qualifier,
              explicitMetadata = Some(metadata.build()),
              nonInheritableMetadataKeys = alias.nonInheritableMetadataKeys)
          case other => other
        }
      case _ => child
    }
  }

  /**
   * Resolves the source of a metric view read from the catalog. Like a view's child, it resolves
   * in the catalog and namespace the metric view was created in, with its captured SQL configs.
   */
  def resolveMetricView(
      metricView: MetricViewPlaceholder,
      resolveChild: LogicalPlan => LogicalPlan,
      checkAnalysis: LogicalPlan => Unit): MetricViewPlaceholder = {
    val newChild = resolveInViewContext(
      metricView.metadata, isTempView = false, metricView, metricView.child, resolveChild)
    checkAnalysis(newChild)
    metricView.copy(child = newChild)
  }

  /**
   * Reconcile a fixed-schema v2 view's projection with the CHAR/VARCHAR types of its resolved
   * query. An unchanged column needs no expression above the scan (in particular, predicates can
   * still be pushed through the view). Evolution views are handled separately: full evolution has
   * no stored-schema projection, and TYPE EVOLUTION takes the query's types in
   * [[withQueryCharVarcharTypes]].
   */
  private[analysis] def withV2ViewColumnTypes(
      desc: CatalogTable,
      query: LogicalPlan): LogicalPlan = query match {
    case p: Project
        if desc.identifier.catalog.exists(!_.equalsIgnoreCase(SESSION_CATALOG_NAME)) &&
          p.resolved =>
      desc.viewSchemaMode match {
        case SchemaEvolution | SchemaTypeEvolution => p
        case _ =>
          p.mapExpressions {
            case a @ Alias(cast @ Cast(column: NamedExpression, _, _, _), _) =>
              withFixedColumnType(a, cast, column)
            case other => other
          }
      }
    case _ => query
  }

  private def withFixedColumnType(alias: Alias, cast: Cast, column: NamedExpression): Alias = {
    val stored = CharVarcharUtils.getRawTypeString(alias.metadata)
    if (stored.isEmpty || CharVarcharUtils.hasCharVarchar(cast.dataType)) return alias

    // Unlike a user-written CAST(c AS STRING), this view-generated cast doesn't erase the
    // annotation: the alias puts it back. Drop an identity cast so filters can reach the scan.
    val sameType = cast.dataType == column.dataType
    if (sameType && stored == CharVarcharUtils.getRawTypeString(column.metadata)) {
      return alias.withNewChild(column)
    }
    val bound = CharVarcharUtils.restoreCharVarcharTypes(cast.dataType, alias.metadata)
    val source = CharVarcharUtils.restoreCharVarcharTypes(column.dataType, column.metadata)
    if (DataType.equalsIgnoreNullability(bound, source)) {
      return if (sameType) alias.withNewChild(column) else alias
    }

    // Only fixed-schema views enforce a changed bound, using the same resolving configs that
    // typed their stored schema. With read padding off, enforce CHAR's upper bound without
    // padding short values. The same check applies inside structs, arrays and maps.
    val conf = SQLConf.get
    if (!CharVarcharUtils.shouldApplyWriteSideLengthCheck(conf)) return alias
    val target = if (CharVarcharReadMode.fromConf(conf).isDefined) bound else {
      CharVarcharUtils.replaceCharWithVarchar(bound)
    }
    // The inner cast enforces the declared bound; the outer one keeps the view's STRING
    // representation, including field metadata and nullability for complex types.
    alias.withNewChild(cast.copy(child = cast.copy(dataType = target)))
  }

  private def resolveInViewContext(
      desc: CatalogTable,
      isTempView: Boolean,
      viewPlan: LogicalPlan,
      child: LogicalPlan,
      resolveChild: LogicalPlan => LogicalPlan): LogicalPlan = {
    AnalysisContext.withAnalysisContext(desc) {
      val nestedViewDepth = AnalysisContext.get.nestedViewDepth
      val maxNestedViewDepth = AnalysisContext.get.maxNestedViewDepth
      if (nestedViewDepth > maxNestedViewDepth) {
        throw QueryCompilationErrors.viewDepthExceedsMaxResolutionDepthError(
          desc.fullIdent,
          maxNestedViewDepth,
          viewPlan
        )
      }
      SQLConf.withExistingConf(
        View.effectiveSQLConf(
          configs = desc.viewSQLConfigs,
          isTempView = isTempView,
          createSparkVersion = desc.createVersion
        )
      ) {
        resolveChild(child)
      }
    }
  }
}
