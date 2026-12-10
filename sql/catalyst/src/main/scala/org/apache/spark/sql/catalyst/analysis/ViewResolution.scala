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
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSet,
  Cast,
  Expression,
  NamedExpression
}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CTERelationRef,
  Deduplicate,
  Distinct,
  Except,
  Filter,
  GlobalLimit,
  Intersect,
  Join,
  LocalLimit,
  LogicalPlan,
  Offset,
  Project,
  RebalancePartitions,
  RepartitionOperation,
  ResolvedHint,
  Sample,
  Sort,
  SubqueryAlias,
  UnaryNode,
  UnionBase,
  View,
  WithCTE,
  WithWindowDefinition
}
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2RelationBase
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
    case p: Project if desc.multipartIdentifier.isDefined && p.resolved =>
      desc.viewSchemaMode match {
        case SchemaEvolution | SchemaTypeEvolution => p
        case _ =>
          p.mapExpressions {
            case a @ Alias(cast @ Cast(column: NamedExpression, _, _, _), _) =>
              withFixedColumnType(a, cast, column, p.child)
            case other => other
          }
      }
    case _ => query
  }

  private def withFixedColumnType(
      alias: Alias,
      cast: Cast,
      column: NamedExpression,
      queryChild: LogicalPlan): Alias = {
    val stored = CharVarcharUtils.getRawTypeString(alias.metadata)
    if (stored.isEmpty || CharVarcharUtils.hasCharVarchar(cast.dataType)) return alias

    // Unlike a user-written CAST(c AS STRING), this view-generated cast doesn't erase the
    // annotation: the alias puts it back. Drop an identity cast so filters can reach the scan,
    // provided the underlying column is provably produced with the declared bound.
    val sameType = cast.dataType == column.dataType
    lazy val bound = CharVarcharUtils.restoreCharVarcharTypes(cast.dataType, alias.metadata)
    val sameDeclared =
      (sameType && stored == CharVarcharUtils.getRawTypeString(column.metadata)) ||
        DataType.equalsIgnoreNullability(
          bound, CharVarcharUtils.restoreCharVarcharTypes(column.dataType, column.metadata))
    if (sameDeclared && columnSatisfiesBound(column, bound, queryChild)) {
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

  // Drop a fixed v2 view's bound cast only when the underlying column is provably produced with
  // `bound` (from a table scan whose declared type equals `bound` or an inner cast that already
  // enforces `bound`) through operators that preserve column values. Unknown operators and
  // expressions fail closed so the view keeps its cast.
  private def columnSatisfiesBound(
      column: NamedExpression,
      bound: DataType,
      plan: LogicalPlan): Boolean = {
    def restored(a: Attribute): DataType =
      CharVarcharUtils.restoreCharVarcharTypes(a.dataType, a.metadata)

    def isScanRelation(node: LogicalPlan): Boolean = node match {
      case _: NormalizeableRelation | _: DataSourceV2RelationBase => true
      case _ => false
    }

    def isReadSidePaddingExpr(expr: Expression, validRefs: AttributeSet): Boolean = {
      expr.references.nonEmpty && expr.references.subsetOf(validRefs) &&
        expr.exists {
          case CharVarcharUtils.ReadSidePaddingOrCheck(_, _, _) => true
          case _ => false
        }
    }

    // Fixed-point analysis runs `ApplyCharTypePadding` inside view resolution, wrapping a
    // non-scan-normalized relation in a `Project` whose aliases carry the raw metadata while the
    // relation below has its metadata cleared. Match that wrapper so both analyzers agree.
    def isReadSidePaddingProject(p: Project): Boolean = {
      isScanRelation(p.child) && p.projectList.exists {
        case a @ Alias(expr, _) =>
          a.explicitMetadata.isDefined && isReadSidePaddingExpr(expr, p.child.outputSet)
        case _ => false
      }
    }

    def check(
        target: Attribute,
        expected: DataType,
        node: LogicalPlan,
        cteDefs: Map[Long, LogicalPlan]): Boolean = node match {
      case w: WithCTE =>
        val updatedDefs = cteDefs ++ w.cteDefs.map(d => d.id -> d.child)
        check(target, expected, w.plan, updatedDefs)
      case ref: CTERelationRef =>
        val idx = ref.output.indexWhere(_.exprId == target.exprId)
        idx >= 0 && cteDefs.get(ref.cteId).exists { defPlan =>
          idx < defPlan.output.length && {
            val defAttr = defPlan.output(idx)
            DataType.equalsIgnoreNullability(expected, restored(defAttr)) &&
              check(defAttr, expected, defPlan, cteDefs)
          }
        }
      case u: UnionBase =>
        val idx = u.output.indexWhere(_.exprId == target.exprId)
        idx >= 0 && u.children.nonEmpty && u.children.forall { branch =>
          idx < branch.output.length && {
            val branchAttr = branch.output(idx)
            DataType.equalsIgnoreNullability(expected, restored(branchAttr)) &&
              check(branchAttr, expected, branch, cteDefs)
          }
        }
      case v: View =>
        check(target, expected, v.child, Map.empty)
      case p: Project if isReadSidePaddingProject(p) =>
        p.projectList.find(_.exprId == target.exprId) match {
          case Some(a @ Alias(expr, _)) =>
            a.explicitMetadata.isDefined &&
              DataType.equalsIgnoreNullability(expected, restored(a.toAttribute)) &&
              isReadSidePaddingExpr(expr, p.child.outputSet)
          case Some(a: Attribute) =>
            p.child.outputSet.contains(a) &&
              DataType.equalsIgnoreNullability(expected, restored(a))
          case _ => false
        }
      case p: Project =>
        p.projectList.find(_.exprId == target.exprId) match {
          case Some(a: Attribute) => check(a, expected, p.child, cteDefs)
          case Some(Alias(inner: Attribute, _)) => check(inner, expected, p.child, cteDefs)
          case Some(Alias(Cast(inner: Attribute, dt, _, _), _)) if inner.dataType == dt =>
            check(inner, expected, p.child, cteDefs)
          case Some(Alias(Cast(Cast(inner, innerTarget, _, _), _, _, _), _))
              if inner.dataType != innerTarget &&
                CharVarcharUtils.hasCharVarchar(innerTarget) &&
                DataType.equalsIgnoreNullability(expected, innerTarget) =>
            true
          case Some(Alias(Cast(inner, innerTarget, _, _), _))
              if inner.dataType != innerTarget &&
                CharVarcharUtils.hasCharVarchar(innerTarget) &&
                DataType.equalsIgnoreNullability(expected, innerTarget) =>
            true
          case _ => false
        }
      case a: Aggregate =>
        a.aggregateExpressions.find(_.exprId == target.exprId) match {
          case Some(Alias(inner: Attribute, _)) => check(inner, expected, a.child, cteDefs)
          case Some(inner: Attribute) => check(inner, expected, a.child, cteDefs)
          case _ => false
        }
      case j: Join =>
        if (j.left.outputSet.contains(target)) {
          check(target, expected, j.left, cteDefs)
        } else if (j.right.outputSet.contains(target)) {
          check(target, expected, j.right, cteDefs)
        } else {
          false
        }
      case Except(left, _, false) => check(target, expected, left, cteDefs)
      case Intersect(left, _, false) => check(target, expected, left, cteDefs)
      case u: UnaryNode if u.isInstanceOf[SubqueryAlias] || u.isInstanceOf[Filter] ||
          u.isInstanceOf[Sort] || u.isInstanceOf[LocalLimit] || u.isInstanceOf[GlobalLimit] ||
          u.isInstanceOf[Offset] || u.isInstanceOf[Distinct] || u.isInstanceOf[Deduplicate] ||
          u.isInstanceOf[Sample] || u.isInstanceOf[RepartitionOperation] ||
          u.isInstanceOf[RebalancePartitions] || u.isInstanceOf[ResolvedHint] ||
          u.isInstanceOf[WithWindowDefinition] =>
        check(target, expected, u.child, cteDefs)
      case r if isScanRelation(r) =>
        r.output.find(_.exprId == target.exprId).exists { a =>
          DataType.equalsIgnoreNullability(expected, restored(a))
        }
      case _ => false
    }

    column match {
      case attr: Attribute => check(attr, bound, plan, Map.empty)
      case _ => false
    }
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
