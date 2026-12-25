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

import scala.util.{Success, Try}

import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSet,
  Cast,
  CreateNamedStruct,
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
  LocalRelation,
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
import org.apache.spark.sql.metricview.logical.{DimensionInputColumn, MeasureInputColumn, MetricViewMeasures, MetricViewPlaceholder}
import org.apache.spark.sql.types.{
  ArrayType,
  CharType,
  DataType,
  MapType,
  MetadataBuilder,
  NullType,
  StringType,
  StructType,
  VarcharType
}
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
    if (desc.viewSchemaMode != SchemaTypeEvolution) return child
    def updateProject(project: Project): Project = {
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
    }
    def unwrap(plan: LogicalPlan): LogicalPlan = plan match {
      case w @ WithCTE(inner, _) =>
        val updated = unwrap(inner)
        if (updated eq inner) w else w.copy(plan = updated)
      case project: Project => updateProject(project)
      case other => other
    }
    unwrap(child)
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
    resolveMeasures(metricView.copy(child = newChild), resolveChild)
  }

  /**
   * Resolves the measures of a metric view over the columns that they can read: the dimensions, and
   * the source columns that no dimension hides. The metric view outputs the types that they have
   * now, which can differ from the stored ones, e.g. after the type of a source column changed.
   * A measure that does not resolve is left as it is, so that only a query that reads it fails.
   * Each read of the metric view gets its own attributes, as a query can have more than one.
   */
  private def resolveMeasures(
      metricView: MetricViewPlaceholder,
      resolveChild: LogicalPlan => LogicalPlan): MetricViewPlaceholder = {
    val columns = metricView.outputMetrics.map(_.newInstance()).zip(metricView.inputColumns)
    val dimensions = columns.collect { case (a, _: DimensionInputColumn) => a }
    val resolver = SQLConf.get.resolver
    val sourceColumns = metricView.child.output
      .filterNot(a => dimensions.exists(d => resolver(d.name, a.name)))
      .map(a => Alias(a, a.name)().toAttribute)
    val view = LocalRelation(sourceColumns ++ dimensions)

    // Returns each measure resolved, with the temporary functions that it calls. If a measure fails
    // or calls such a function, resolves them one by one to know which one does.
    def resolve(measures: Seq[Expression]): Seq[(Expression, Seq[String])] = {
      val (result, tempFunctions) = AnalysisContext.withOwnTempFunctions {
        Try(resolveChild(MetricViewMeasures(measures, view)))
      }
      result match {
        case Success(MetricViewMeasures(resolved, _))
            if tempFunctions.isEmpty || measures.length == 1 =>
          resolved.map(_ -> tempFunctions)
        case _ if measures.length > 1 => measures.flatMap(m => resolve(Seq(m)))
        case _ => measures.map(_ -> Nil)
      }
    }

    val measures = columns.collect { case (a, m: MeasureInputColumn) => a.exprId -> m.expr }
    val resolvedMeasures = measures.map(_._1).zip(resolve(measures.map(_._2))).toMap
    val (outputMetrics, inputColumns) = columns.map {
      case (a, m: MeasureInputColumn) =>
        resolvedMeasures(a.exprId) match {
          case (expr, _) if !expr.resolved => (a, m)
          case (expr, tempFunctions) if expr.references.subsetOf(view.outputSet) =>
            (a.withDataType(expr.dataType), m.copy(expr = expr, tempFunctions = tempFunctions))
          // `expr` reads a column that a rule added to the plan, e.g. the one of `window()`.
          case (expr, _) => (a.withDataType(expr.dataType), m)
        }
      case other => other
    }.unzip
    metricView.copy(
      inputColumns = inputColumns, outputMetrics = outputMetrics, sourceColumns = sourceColumns)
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
      query: LogicalPlan): LogicalPlan = {
    if (desc.multipartIdentifier.isEmpty || !query.resolved) return query
    desc.viewSchemaMode match {
      case SchemaEvolution | SchemaTypeEvolution => query
      case mode =>
        val isBinding = mode == SchemaBinding ||
          (mode == SchemaUnsupported && !SQLConf.get.viewSchemaCompensation)
        def unwrap(plan: LogicalPlan, cteDefs: Map[Long, LogicalPlan]): LogicalPlan = plan match {
          // `CTESubstitution` lifts non-inlined CTEs (e.g. multi-reference, MATERIALIZED, or
          // recursive) above the view's top-level `Project`. Reconcile that `Project` with the
          // outer CTE definitions in scope.
          case w @ WithCTE(inner, defs) =>
            val updated = unwrap(inner, cteDefs ++ defs.map(d => d.id -> d.child))
            if (updated eq inner) w else w.copy(plan = updated)
          case p: Project =>
            p.mapExpressions {
              case a @ Alias(cast @ Cast(column: NamedExpression, _, _, _), _) =>
                withFixedColumnType(a, cast, column, p.child, cteDefs, isBinding)
              case other => other
            }
          case other => other
        }
        unwrap(query, Map.empty)
    }
  }

  private def hasNestedCharVarcharMetadata(dt: DataType): Boolean = dt match {
    case StructType(fields) =>
      fields.exists { f =>
        CharVarcharUtils.getRawTypeString(f.metadata).isDefined ||
          hasNestedCharVarcharMetadata(f.dataType)
      }
    case ArrayType(et, _) => hasNestedCharVarcharMetadata(et)
    case MapType(kt, vt, _) =>
      hasNestedCharVarcharMetadata(kt) || hasNestedCharVarcharMetadata(vt)
    case _ => false
  }

  private def withFixedColumnType(
      alias: Alias,
      cast: Cast,
      column: NamedExpression,
      queryChild: LogicalPlan,
      cteDefs: Map[Long, LogicalPlan],
      isBinding: Boolean): Alias = {
    if (CharVarcharUtils.hasCharVarchar(cast.dataType)) return alias
    val stored = CharVarcharUtils.getRawTypeString(alias.metadata)
    // A constructed struct column (e.g. `named_struct('code', code)`) records CHAR/VARCHAR
    // metadata on nested `StructField`s of `cast.dataType` rather than on `alias.metadata`.
    if (stored.isEmpty && !hasNestedCharVarcharMetadata(cast.dataType)) return alias

    // Unlike a user-written CAST(c AS STRING), this view-generated cast doesn't erase the
    // annotation: the alias puts it back. Drop an identity cast so filters can reach the scan,
    // provided the underlying column is provably produced with the declared bound.
    val sameType = cast.dataType == column.dataType
    lazy val bound = CharVarcharUtils.restoreCharVarcharTypes(cast.dataType, alias.metadata)
    val sameDeclared =
      (sameType && stored.isDefined &&
        stored == CharVarcharUtils.getRawTypeString(column.metadata)) ||
        DataType.equalsIgnoreNullability(
          bound, CharVarcharUtils.restoreCharVarcharTypes(column.dataType, column.metadata))
    if (sameDeclared && columnSatisfiesBound(column, bound, queryChild, cteDefs)) {
      return if (sameType) alias.withNewChild(column) else alias
    }

    // Only fixed-schema views enforce a changed bound, using the same resolving configs that
    // typed their stored schema. With read padding off, enforce CHAR's upper bound without
    // padding short values. The same check applies inside structs, arrays and maps.
    val conf = SQLConf.get
    if (!CharVarcharUtils.shouldApplyWriteSideLengthCheck(conf)) return alias
    if (isBinding && !canUpCastToBound(column.dataType, bound)) {
      throw QueryCompilationErrors.upCastFailureError(column.sql, column, bound, Nil)
    }
    val target = if (CharVarcharReadMode.fromConf(conf).isDefined) bound else {
      CharVarcharUtils.replaceCharWithVarchar(bound)
    }
    // The inner cast enforces the declared bound; the outer one keeps the view's STRING
    // representation, including field metadata and nullability for complex types.
    alias.withNewChild(cast.copy(child = cast.copy(dataType = target)))
  }

  // Under `WITH SCHEMA BINDING`, `SessionCatalog` emitted `UpCast(col, StringType)` because the
  // v2 view's CHAR/VARCHAR column was lowered to annotated STRING. `UpCastRule` allows any
  // AtomicType or CalendarIntervalType to up-cast to plain STRING, but not to CHAR/VARCHAR. Reject
  // non-string -> CHAR/VARCHAR changes here so `SELECT count(*)` fails analysis as `UpCast` would
  // against the raw CHAR/VARCHAR type, while still allowing string -> CHAR/VARCHAR to enforce the
  // stored bound at runtime.
  private def canUpCastToBound(from: DataType, bound: DataType): Boolean = (from, bound) match {
    case (NullType, _) => true
    case (_: StringType, _: CharType | _: VarcharType) => true
    case (StructType(fromFields), StructType(toFields)) =>
      fromFields.length == toFields.length &&
        fromFields.zip(toFields).forall { case (f1, f2) =>
          (!f1.nullable || f2.nullable) && canUpCastToBound(f1.dataType, f2.dataType)
        }
    case (ArrayType(fromEt, fn), ArrayType(toEt, tn)) =>
      (!fn || tn) && canUpCastToBound(fromEt, toEt)
    case (MapType(fromKt, fromVt, fn), MapType(toKt, toVt, tn)) =>
      (!fn || tn) && canUpCastToBound(fromKt, toKt) && canUpCastToBound(fromVt, toVt)
    case _ => Cast.canUpCast(from, bound)
  }

  // Drop a fixed v2 view's bound cast only when the underlying column is provably produced with
  // `bound` (from a table scan whose declared type equals `bound` or an inner cast that already
  // enforces `bound`) through operators that preserve column values. Unknown operators and
  // expressions fail closed so the view keeps its cast.
  private def columnSatisfiesBound(
      column: NamedExpression,
      bound: DataType,
      plan: LogicalPlan,
      initialCteDefs: Map[Long, LogicalPlan]): Boolean = {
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
          case Some(Alias(cns: CreateNamedStruct, _)) =>
            expected match {
              case StructType(fields) if cns.valExprs.length == fields.length =>
                cns.valExprs.zip(fields).forall { case (valExpr, field) =>
                  !CharVarcharUtils.hasCharVarchar(field.dataType) || (valExpr match {
                    case attr: Attribute => check(attr, field.dataType, p.child, cteDefs)
                    case _ => false
                  })
                }
              case _ => false
            }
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
      case attr: Attribute => check(attr, bound, plan, initialCteDefs)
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
