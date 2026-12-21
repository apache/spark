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

import java.util.Locale

import scala.collection.mutable

import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.catalog.SessionCatalog
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.SubExprUtils.wrapOuterReference
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.CurrentOrigin.withOrigin
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.util.toPrettySQL
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.{DataTypeErrorsBase, QueryCompilationErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.NullType

trait ColumnResolutionHelper extends Logging with DataTypeErrorsBase {

  def conf: SQLConf

  def catalogManager: CatalogManager

  /**
   * This method tries to resolve expressions and find missing attributes recursively.
   * Specifically, when the expressions used in `Sort` or `Filter` contain unresolved attributes
   * or resolved attributes which are missing from child output. This method tries to find the
   * missing attributes and add them into the projection.
   */
  protected def resolveExprsAndAddMissingAttrs(
      exprs: Seq[Expression], plan: LogicalPlan): (Seq[Expression], LogicalPlan) = {
    // Missing attributes can be unresolved attributes or resolved attributes which are not in
    // the output attributes of the plan.
    if (exprs.forall(e => e.resolved && e.references.subsetOf(plan.outputSet))) {
      (exprs, plan)
    } else {
      plan match {
        case u: UnaryNode if ColumnResolutionHelper.canAddMissingAttrsThrough(u) =>
          val (newExprs, newChild) = {
            // Resolving expressions against current plan.
            val maybeResolvedExprs = exprs.map(resolveExpressionByPlanOutput(_, u))
            // Recursively resolving expressions on the child of current plan.
            resolveExprsAndAddMissingAttrs(maybeResolvedExprs, u.child)
          }
          // If some attributes used by expressions are resolvable only on the rewritten child
          // plan, we need to add them into original projection.
          lazy val missingAttrs =
            (AttributeSet(newExprs) -- u.outputSet).intersect(newChild.outputSet)
          u match {
            case p: Project =>
              val newProject = Project(p.projectList ++ missingAttrs, newChild)
              newProject.copyTagsFrom(p)
              (newExprs, newProject)

            case a @ Aggregate(groupExprs, aggExprs, child, _) =>
              if (missingAttrs.forall(attr => groupExprs.exists(_.semanticEquals(attr)))) {
                // All the missing attributes are grouping expressions, valid case.
                (newExprs, ColumnResolutionHelper.keepAggregationMarks(
                  a, a.copy(aggregateExpressions = aggExprs ++ missingAttrs, child = newChild)))
              } else {
                // Need to add non-grouping attributes, invalid case.
                (exprs, a)
              }

            case g: Generate =>
              (newExprs, g.copy(unrequiredChildIndex = Nil, child = newChild))

            case _ =>
              (newExprs, u.withNewChildren(Seq(newChild)))
          }
        // For other operators, we can't recursively resolve and add attributes via its children.
        case other =>
          (exprs.map(resolveExpressionByPlanOutput(_, other)), other)
      }
    }
  }

  /**
   * Resolves `UnresolvedAttribute`, `GetColumnByOrdinal` and extract value expressions(s) by
   * traversing the input expression in top-down manner. It must be top-down because we need to
   * skip over unbound lambda function expression. The lambda expressions are resolved in a
   * different place [[ResolveLambdaVariables]].
   *
   * Example :
   * SELECT transform(array(1, 2, 3), (x, i) -> x + i)"
   *
   * In the case above, x and i are resolved as lambda variables in [[ResolveLambdaVariables]].
   */
  private def resolveExpression(
      expr: Expression,
      // Resolves a multipart name, given the indices of its optional name parts.
      resolveColumnByName: (Seq[String], Set[Int]) => Option[Expression],
      getAttrCandidates: () => Seq[Attribute],
      throws: Boolean,
      includeLastResort: Boolean): Expression = {

    val resolver = conf.resolver

    def innerResolve(e: Expression, isTopLevel: Boolean): Expression = withOrigin(e.origin) {
      if (e.resolved) return e
      val resolved = e match {
        case f: LambdaFunction if !f.bound => f

        case GetColumnByOrdinal(ordinal, _) =>
          val attrCandidates = getAttrCandidates()
          if (ordinal < 0 || ordinal >= attrCandidates.length) {
            throw QueryCompilationErrors.ordinalOutOfBoundsError(
              ordinal,
              attrCandidates
            )
          }
          attrCandidates(ordinal)

        case GetViewColumnByNameAndOrdinal(
            viewName, colName, ordinal, expectedNumCandidates, viewDDL) =>
          val attrCandidates = getAttrCandidates()
          val matched = attrCandidates.filter(a => resolver(a.name, colName))
          if (matched.length != expectedNumCandidates) {
            throw QueryCompilationErrors.incompatibleViewSchemaChangeError(
              viewName, colName, expectedNumCandidates, matched, viewDDL)
          }
          matched(ordinal)

        case u @ UnresolvedAttribute(nameParts)
          if !u.containsTag(LogicalPlan.PLAN_ID_TAG) ||
            !conf.getConf(SQLConf.STRICT_DATAFRAME_COLUMN_RESOLUTION) =>
          // UnresolvedAttribute with PLAN_ID_TAG should be resolved in resolveDataFrameColumn.
          // When strict DataFrame column resolution is disabled, we also allow name-based
          // resolution as a fallback for tagged attributes.
          val result = withPosition(u) {
            // A missing optional field is only NULL here if the error of the same name without
            // `?` is final. Otherwise another resolution step can still resolve the name, e.g. as
            // a column from below the SELECT list in ORDER BY, and `ResolveOptionalReferences`
            // decides if none does.
            val optionalNamePartIndices =
              if (throws) OptionalReferences.optionalNamePartIndices(u) else Set.empty[Int]
            // A parameterless built-in function takes precedence over a SQL UDF parameter
            // that happens to share its name (per the documented SQL name resolution rules).
            // Real columns from relations -- which don't carry the
            // SQL_FUNCTION_PARAMETER_ALIAS_METADATA_KEY -- continue to win as before.
            // Gated by a legacy kill-switch conf so the pre-fix behavior can be restored.
            val column = resolveColumnByName(nameParts, optionalNamePartIndices)
            val resolved = column match {
              case Some(c) if isSQLFunctionParameterAlias(c) && !conf.getConf(
                  SQLConf.LEGACY_ALLOW_UDF_PARAMETER_TO_SHADOW_PARAMETERLESS_FUNCTION) =>
                LiteralFunctionResolution.resolve(nameParts).orElse(column)
              case Some(_) => column
              case None => LiteralFunctionResolution.resolve(nameParts)
            }
            resolved
              .map {
                // We trim unnecessary alias here. Note that, we cannot trim the alias at top-level,
                // as we should resolve `UnresolvedAttribute` to a named expression. The caller side
                // can trim the top-level alias if it's safe to do so. Since we will call
                // CleanupAliases later in Analyzer, trim non top-level unnecessary alias is safe.
                case Alias(child, _) if !isTopLevel => child
                case other => other
              }
              .getOrElse(u)
          }
          logDebug(s"Resolving $u to $result")
          result

        // Re-resolves `TempResolvedColumn` if it has tried to be resolved with Aggregate
        // but failed. If we still can't resolve it, we should keep it as `TempResolvedColumn`,
        // so that it won't become a fresh `TempResolvedColumn` again. The name of a Spark
        // Connect column reference that `markTriedAggregateInputColumn` marks with
        // `ColumnResolutionHelper.RESOLVE_BY_PLAN_ID_ONLY` keeps its plan id, so that strict
        // DataFrame column resolution does not resolve it by name.
        case t: TempResolvedColumn if t.hasTried => withPosition(t) {
          val rebuilt =
            OptionalReferences.withOptionalNamePartsOf(UnresolvedAttribute(t.nameParts), t)
          if (t.containsTag(ColumnResolutionHelper.RESOLVE_BY_PLAN_ID_ONLY)) {
            t.getTagValue(LogicalPlan.PLAN_ID_TAG)
              .foreach(rebuilt.setTagValue(LogicalPlan.PLAN_ID_TAG, _))
          }
          innerResolve(rebuilt, isTopLevel) match {
            case _: UnresolvedAttribute => t
            case other => other
          }
        }

        case u: UnresolvedExtractValue =>
          resolveExtractValue(u, isLastResort = false, isTopLevel = isTopLevel)

        // The missing optional field of a last-resort extraction is NULL in the first step that
        // resolves its child, see `LastResortExtractValue`. Until then, it stays wrapped.
        case LastResortExtractValue(u) =>
          resolveExtractValue(u, isLastResort = true, isTopLevel = isTopLevel) match {
            case unresolved: UnresolvedExtractValue => LastResortExtractValue(unresolved)
            case other => other
          }

        // An unaliased SELECT item is named after its child, so an extraction that is the whole
        // item is resolved as a top-level one, see `resolveExtractValue`.
        case alias: UnresolvedAlias if isTopLevel =>
          alias.mapChildren {
            case extraction @ (_: UnresolvedExtractValue | _: LastResortExtractValue) =>
              innerResolve(extraction, isTopLevel = true)
            case child =>
              innerResolve(child, isTopLevel = false)
          }

        // Default value expression can not reference real columns,
        // so we only need to resolve special literal columns like CURRENT_DATE.
        // See {@link LiteralFunctionResolution} for details.
        case d @ DefaultValueExpression(c: Expression, _, _) =>
          d.copy(child = resolveLiteralColumns(c))

        case _ => e.mapChildren(innerResolve(_, isTopLevel = false))
      }
      resolved.copyTagsFrom(e)
      resolved
    }

    /**
     * Resolves the extraction `u`. Like the NULL of a missing optional name, the NULL of a missing
     * optional field keeps the name of the extraction only at the top level (`isTopLevel`), so
     * that `coalesce(items[0].price?, 0)` is named `coalesce(NULL, 0)`, as `coalesce(s.price?, 0)`
     * is.
     */
    def resolveExtractValue(
        u: UnresolvedExtractValue,
        isLastResort: Boolean,
        isTopLevel: Boolean): Expression = {
      val newChild = innerResolve(u.child, isTopLevel = false)
      val resolvedField = if (conf.getConf(SQLConf.PREFER_COLUMN_OVER_LCA_IN_ARRAY_INDEX)) {
        innerResolve(u.extraction, isTopLevel = false)
      } else {
        u.extraction
      }
      // Like a missing optional field of a name, see above.
      val missingOptionalFieldAliasName = if (throws || isLastResort) {
        OptionalReferences.missingOptionalFieldAliasName(
          unresolvedExtractValue = u,
          child = newChild,
          extraction = resolvedField,
          resolver = resolver)
      } else {
        None
      }
      val resolved = if (missingOptionalFieldAliasName.isDefined) {
        val nullReference = OptionalReferences.nullReference()
        if (isTopLevel) {
          OptionalReferences.implicitAlias(nullReference, missingOptionalFieldAliasName.get)
        } else {
          nullReference
        }
      } else if (newChild.resolved) {
        // applyOrNull propagates NULL when the base is NullType instead of throwing
        // INVALID_EXTRACT_BASE_FIELD_TYPE, consistent with multipart field access (col.a).
        val extracted = ExtractValue.applyOrNull(
          child = newChild, extraction = resolvedField, resolver = resolver)
        // A NullType base yields a bare NULL literal, which would otherwise produce an output
        // column named `NULL`. Alias it with the extraction's text (e.g. `col[0]`) to keep a
        // stable column name; CleanupAliases later trims this alias where it's not a top-level
        // projection output.
        if (newChild.dataType == NullType) {
          Alias(
            OptionalReferences.extractedFromNullReference(newChild, extracted),
            toPrettySQL(u.copy(child = newChild, extraction = resolvedField)))()
        } else {
          extracted
        }
      } else {
        u.copy(child = newChild, extraction = resolvedField)
      }
      // The wrapper of a last-resort extraction has no tags of its own, so the ones of the
      // extraction are copied here rather than by `innerResolve`.
      resolved.copyTagsFrom(u)
      resolved
    }

    try {
      val resolved = innerResolve(expr, isTopLevel = true)
      if (includeLastResort) {
        resolveColsLastResort(resolved)
      } else {
        resolved
      }
    } catch {
      case ae: AnalysisException if !throws =>
        logDebug(ae.getMessage)
        expr
    }
  }

  private def resolveLiteralColumns(e: Expression) = {
    e.transformWithPruning(_.containsPattern(UNRESOLVED_ATTRIBUTE)) {
      case u @ UnresolvedAttribute(nameParts) =>
        LiteralFunctionResolution.resolve(nameParts).getOrElse(u)
    }
  }

  // Resolves `UnresolvedAttribute` to `OuterReference`, except for the ones for which `skip`
  // returns true. See `resolveAggregateInputColumnByFallback` for `aggregateOwnsTriedColumns`.
  protected def resolveOuterRef(
      e: Expression,
      skip: UnresolvedAttribute => Boolean = _ => false,
      aggregateOwnsTriedColumns: Boolean = true): Expression = {
    val outerPlan = AnalysisContext.get.outerPlan
    if (outerPlan.isEmpty) return e

    def tryResolve(f: => Option[NamedExpression]): Option[NamedExpression] = try f catch {
      case ae: AnalysisException =>
        logDebug(ae.getMessage)
        None
    }

    def resolve(nameParts: Seq[String]): Option[Expression] = {
      val sources = ColumnResolutionHelper.outerReferenceSources(outerPlan.get)
      val resolved =
        if (conf.getConf(SQLConf.LEGACY_ORDER_BY_AND_HAVING_SUBQUERY_OUTER_REFERENCES)) {
          tryResolve(sources.iterator.flatMap(_.resolveChildren(nameParts, conf.resolver))
            .nextOption())
        } else {
          // A name that fails to resolve against one source, e.g. because it is ambiguous among
          // the input of an aggregate, can still resolve against the next one, e.g. a selected
          // column.
          sources.iterator.flatMap(s => tryResolve(s.resolveChildren(nameParts, conf.resolver)))
            .nextOption()
        }
      if (ColumnResolutionHelper.aggregateOfOuterPlan(outerPlan.get).isDefined) {
        resolved.map {
          case alias: Alias =>
            wrapOuterReference(alias.child)
          case other => wrapOuterReference(other)
        }
      } else {
        resolved.map(wrapOuterReference)
      }
    }

    // The aggregation whose input a name of a subquery does not resolve against (see
    // `ColumnResolutionHelper.outerReferenceSources`), while the same name written directly in
    // the operator is marked: that of the query block of a Sort that reaches it through operators
    // other than one Filter, such as SELECT DISTINCT, and that of a Filter on an aggregation, such
    // as a DataFrame `filter`. It is None, so that such a name resolves as before Spark 4.5, for
    // example to a same-named session variable, while
    // `spark.sql.legacy.orderByAndHavingSubqueryOuterReferences` is set;
    // `markUnreferenceableAggregationInputColumns` marks nothing while
    // `LEGACY_RESOLVE_UNGROUPED_COLUMN_AS_OUTER_REFERENCE_OR_VARIABLE` is true.
    lazy val queryBlockAggregation =
      if (conf.getConf(SQLConf.LEGACY_ORDER_BY_AND_HAVING_SUBQUERY_OUTER_REFERENCES)) {
        None
      } else {
        outerPlan.get match {
          case sort: Sort if ColumnResolutionHelper.aggregateOfOuterPlan(sort).isEmpty =>
            ColumnResolutionHelper.aggregateOfQueryBlock(sort)
          case filter: Filter => ColumnResolutionHelper.aggregateOfFilter(filter.child)
          case _ => None
        }
      }

    // Marks `u`, a name of a subquery in the ordering that does not resolve against the outer
    // plan, as the same name written directly in the ordering is marked (see
    // `markUnreferenceableAggregateInputColumns`) when it names an input column of the
    // aggregation of the Sort's query block that ORDER BY cannot reference, so that
    // `resolveVariables` keeps it unresolved.
    def markUnreferenceableQueryBlockColumn(u: UnresolvedAttribute): Expression =
      queryBlockAggregation
        .map(markUnreferenceableAggregationInputColumns(Seq(u), _).head)
        .getOrElse(u)

    e.transformWithPruning(
      _.containsAnyPattern(UNRESOLVED_ATTRIBUTE, TEMP_RESOLVED_COLUMN)) {
      case u: UnresolvedAttribute if !skip(u) =>
        resolve(u.nameParts).getOrElse(markUnreferenceableQueryBlockColumn(u))
      case t: TempResolvedColumn if t.hasTried =>
        resolveAggregateInputColumnByFallback(t, resolve(t.nameParts), aggregateOwnsTriedColumns)
    }
  }

  // Resolves `UnresolvedAttribute` to its value, except for the ones for which `skip` returns true.
  // See `resolveAggregateInputColumnByFallback` for `aggregateOwnsTriedColumns`.
  protected def resolveVariables(
      e: Expression,
      skip: UnresolvedAttribute => Boolean = _ => false,
      aggregateOwnsTriedColumns: Boolean = true): Expression = {
    val variableResolution =
      new VariableResolution(catalogManager.tempVariableManager, catalogManager)

    def resolve(
        nameParts: Seq[String],
        optionalNamePartIndices: Set[Int] = Set.empty): Option[Expression] = {
      variableResolution.resolveMultipartName(
        nameParts = nameParts,
        resolvingView = AnalysisContext.get.catalogAndNamespace.nonEmpty,
        referredTempVariableNames = AnalysisContext.get.referredTempVariableNames,
        optionalNamePartIndices = optionalNamePartIndices
      ).map(e => OptionalReferences.implicitAlias(e, nameParts.last))
    }

    def innerResolve(e: Expression, isTopLevel: Boolean): Expression = withOrigin(e.origin) {
      if (e.resolved || !e.containsAnyPattern(UNRESOLVED_ATTRIBUTE, TEMP_RESOLVED_COLUMN)) return e
      val resolved = e match {
        case u @ UnresolvedAttribute(nameParts) if !skip(u) =>
          val result = withPosition(u) {
            resolve(nameParts, OptionalReferences.optionalNamePartIndices(u)).getOrElse(u) match {
              // We trim unnecessary alias here. Note that, we cannot trim the alias at top-level,
              case Alias(child, _) if !isTopLevel => child
              case other => other
            }
          }
          result

        case t: TempResolvedColumn if t.hasTried => withPosition(t) {
          resolveAggregateInputColumnByFallback(
            t,
            resolve(t.nameParts, OptionalReferences.optionalNamePartIndices(t))
              .filterNot(_.isInstanceOf[UnresolvedAttribute])
              .map {
                case Alias(child, _) if !isTopLevel && !keepInputColumnCoercionOnReResolution =>
                  child
                case other => other
              },
            aggregateOwnsTriedColumns)
        }

        case _ => e.mapChildren(innerResolve(_, isTopLevel = false))
      }
      resolved.copyTagsFrom(e)
      resolved
    }

    innerResolve(e, isTopLevel = true)
  }

  // Resolves `UnresolvedAttribute` to `TempResolvedColumn` via `plan.child.output` if plan is an
  // `Aggregate`. If `TempResolvedColumn` doesn't end up as aggregate function input or grouping
  // column, we will undo the column resolution later to avoid confusing error message. E,g,, if
  // a table `t` has columns `c1` and `c2`, for query `SELECT ... FROM t GROUP BY c1 HAVING c2 = 0`,
  // even though we can resolve column `c2` here, we should undo it and fail with
  // "Column c2 not found".
  protected def resolveColWithAgg(e: Expression, plan: LogicalPlan): Expression = plan match {
    case agg: Aggregate =>
      val resolved = e.transformWithPruning(_.containsAnyPattern(UNRESOLVED_ATTRIBUTE)) {
        case u: UnresolvedAttribute =>
          try {
            agg.child.resolve(u.nameParts, conf.resolver).map({
              case a: Alias => TempResolvedColumn(a.child, u.nameParts)
              case o => TempResolvedColumn(o, u.nameParts)
            }).getOrElse(u)
          } catch {
            case ae: AnalysisException =>
              logDebug(ae.getMessage)
              markAmbiguousAggregateInputColumn(u, agg.child, ae)
          }
      }
      if (!(resolved eq e) && !keepInputColumnCoercionOnReResolution) {
        resolved match {
          case sortOrder: SortOrder => rememberBeforeTypeCoercion(sortOrder.child)
          case other => rememberBeforeTypeCoercion(other)
        }
      }
      resolved
    case _ => e
  }

  /**
   * Marks `attribute`, whose resolution against `input`, the input of an aggregation, failed with
   * `error`. When `error` is an `AMBIGUOUS_REFERENCE` and the name matches output columns of
   * `input`, this returns it as a `TempResolvedColumn` that `hasTried` over one of those columns
   * (see `markTriedAggregateInputColumn`), the mark of an input column that is neither grouped
   * nor aggregated, so that `resolveOuterRef` and `resolveVariables` keep it unresolved, unless
   * `LEGACY_RESOLVE_UNGROUPED_COLUMN_AS_OUTER_REFERENCE_OR_VARIABLE` is true or the aggregation is
   * not the query block's own (see `resolveAggregateInputColumnByFallback`). For any other error,
   * or when no column matches, it returns `attribute` unchanged. Nothing reads the child of the
   * mark, because the mark is unresolved. The mark is a node of the plan that the analysis
   * returns, not of the plan it is given, so a later analysis of the same plan decides again.
   */
  private def markAmbiguousAggregateInputColumn(
      attribute: UnresolvedAttribute,
      input: LogicalPlan,
      error: AnalysisException): Expression = {
    val candidates = if (error.getCondition == "AMBIGUOUS_REFERENCE") {
      input.output.getCandidatesForResolution(attribute.nameParts, conf.resolver)._1
    } else {
      Seq.empty
    }
    candidates.headOption.map(markTriedAggregateInputColumn(_, attribute)).getOrElse(attribute)
  }

  /**
   * Returns the mark of `attribute`, a name of the input column `column` of an aggregation that
   * HAVING and ORDER BY cannot reference: a `TempResolvedColumn` over `column` that `hasTried` and
   * has the tags of `attribute`. A Spark Connect column reference carries `PLAN_ID_TAG`, and while
   * `STRICT_DATAFRAME_COLUMN_RESOLUTION` is true it resolves only by its plan id. Its mark is then
   * also marked with `ColumnResolutionHelper.RESOLVE_BY_PLAN_ID_ONLY`, so that `resolveExpression`
   * does not resolve it by name against the output of the aggregation, such as to a grouping
   * column or an aggregate alias of that name. Unless `resolveOuterRef` or `resolveVariables`
   * resolves it, the analysis then fails with `CANNOT_RESOLVE_DATAFRAME_COLUMN` for it, as for any
   * Spark Connect column reference that stays unresolved.
   */
  private def markTriedAggregateInputColumn(
      column: Expression,
      attribute: UnresolvedAttribute): TempResolvedColumn = {
    val tried = TempResolvedColumn(column, attribute.nameParts, hasTried = true)
    tried.copyTagsFrom(attribute)
    if (attribute.containsTag(LogicalPlan.PLAN_ID_TAG) &&
        conf.getConf(SQLConf.STRICT_DATAFRAME_COLUMN_RESOLUTION)) {
      tried.setTagValue(ColumnResolutionHelper.RESOLVE_BY_PLAN_ID_ONLY, ())
    }
    tried
  }

  /**
   * Resolves `column`, a name in HAVING or ORDER BY that matches an input column of an Aggregate
   * but is neither grouped nor aggregated, or that is ambiguous among these input columns (a
   * `TempResolvedColumn` that `hasTried`). As in the SQL standard, the innermost scope that defines
   * the name owns it, so the name is kept unresolved and fails with `UNRESOLVED_COLUMN`, instead
   * of resolving to `fallback`, a same-named outer column, SQL function parameter or SQL variable.
   * That is the default. This returns `fallback` instead, if it is defined, as before Spark 4.5,
   * when `LEGACY_RESOLVE_UNGROUPED_COLUMN_AS_OUTER_REFERENCE_OR_VARIABLE` is true, or when
   * `aggregateOwnsTriedColumns` is false because the Aggregate that marked `column` is not the
   * query block's own, such as the Aggregate of a PIVOT relation below a WHERE, an ORDER BY or a
   * SORT BY (see `ColumnResolutionHelper.PIVOT_RELATION`).
   */
  private def resolveAggregateInputColumnByFallback(
      column: Expression,
      fallback: => Option[Expression],
      aggregateOwnsTriedColumns: Boolean): Expression = {
    if (!aggregateOwnsTriedColumns ||
        conf.getConf(SQLConf.LEGACY_RESOLVE_UNGROUPED_COLUMN_AS_OUTER_REFERENCE_OR_VARIABLE)) {
      fallback.getOrElse(column)
    } else {
      column
    }
  }

  /**
   * Marks each name in `exprs`, the ordering of `sort`, that is still unresolved and names an
   * input column of the aggregation of the Sort's query block that HAVING and ORDER BY cannot
   * reference, one that is neither grouped nor aggregated or one that is ambiguous among these
   * input columns, as a `TempResolvedColumn` that `hasTried` (see
   * `markUnreferenceableAggregationInputColumns`). Then `resolveOuterRef` and `resolveVariables`
   * keep it unresolved, as for a Sort directly over an Aggregate or over a HAVING on it, which
   * `resolveColWithAgg` and `ResolveAggregateFunctions` mark. See
   * `ColumnResolutionHelper.aggregateOfQueryBlock` for the plans this looks through.
   */
  protected def markUnreferenceableAggregateInputColumns(
      exprs: Seq[Expression],
      sort: Sort): Seq[Expression] = {
    ColumnResolutionHelper.aggregateOfQueryBlock(sort)
      .map(markUnreferenceableAggregationInputColumns(exprs, _))
      .getOrElse(exprs)
  }

  /**
   * Marks each name in `e`, the condition of a Filter on `child` that is not a HAVING, as
   * `markUnreferenceableAggregationInputColumns` does, when the Filter is on an aggregation that
   * `child` is not itself an Aggregate of (see `ColumnResolutionHelper.aggregateOfFilter`): a
   * DataFrame pivot that `ResolvePivot` builds over two Aggregates
   * (`ColumnResolutionHelper.DATAFRAME_PIVOT`), or an aggregation below other filters or below
   * the Projects that the analysis of a HAVING, a filter or a SQL function call builds over it,
   * such as for a DataFrame `filter` after another `filter` on an aggregation. For a Filter
   * directly on an Aggregate, `resolveColWithAgg` and `ResolveAggregateFunctions` mark them.
   */
  protected def markUnreferenceableFilterInputColumns(
      e: Expression,
      child: LogicalPlan): Expression = child match {
    case _: Aggregate => e
    case _ =>
      ColumnResolutionHelper.aggregateOfFilter(child)
        .map(markUnreferenceableAggregationInputColumns(Seq(e), _).head)
        .getOrElse(e)
  }

  /**
   * Marks each name in `exprs` that is still unresolved and names an input column of
   * `aggregation` that is neither grouped nor aggregated, or one that is ambiguous among these
   * input columns, with `markTriedAggregateInputColumn`, unless
   * `LEGACY_RESOLVE_UNGROUPED_COLUMN_AS_OUTER_REFERENCE_OR_VARIABLE` is true.
   */
  private def markUnreferenceableAggregationInputColumns(
      exprs: Seq[Expression],
      aggregation: ColumnResolutionHelper.QueryBlockAggregation): Seq[Expression] = {
    if (conf.getConf(SQLConf.LEGACY_RESOLVE_UNGROUPED_COLUMN_AS_OUTER_REFERENCE_OR_VARIABLE)) {
      return exprs
    }
    val groupingExpressions = aggregation.groupingExpressions
    def isGrouped(column: Expression): Boolean =
      groupingExpressions.exists(_.semanticEquals(column)) ||
        (column.references.nonEmpty &&
          column.references.forall(a => groupingExpressions.exists(_.semanticEquals(a))))
    exprs.map(_.transformWithPruning(_.containsPattern(UNRESOLVED_ATTRIBUTE)) {
      case u: UnresolvedAttribute =>
        try {
          aggregation.input.resolve(u.nameParts, conf.resolver).map {
            case a: Alias => a.child
            case o => o
          } match {
            case Some(column) if !isGrouped(column) => markTriedAggregateInputColumn(column, u)
            case _ => u
          }
        } catch {
          case ae: AnalysisException =>
            logDebug(ae.getMessage)
            markAmbiguousAggregateInputColumn(u, aggregation.input, ae)
        }
    })
  }


  protected def keepInputColumnCoercionOnReResolution: Boolean =
    conf.getConf(SQLConf.LEGACY_KEEP_INPUT_COLUMN_COERCION_ON_RE_RESOLUTION)

  // Sets `TempResolvedColumn.beforeTypeCoercion` of the new columns in `host`. It is kept on the
  // columns, as rules replace the nodes above them. Nothing is recorded while `host` holds a
  // parameter marker: `BindParameters` binds it once, so going back to `host` would leave it
  // unbound.
  private def rememberBeforeTypeCoercion(host: Expression): Unit = {
    if (!host.containsPattern(PARAMETER)) {
      host.foreach {
        case t: TempResolvedColumn if t.beforeTypeCoercion.isEmpty =>
          t.beforeTypeCoercion = Some(TempResolvedColumnBeforeTypeCoercion(host, t))
        case _ =>
      }
    }
  }

  protected def resolveLateralColumnAlias(selectList: Seq[Expression]): Seq[Expression] = {
    if (!conf.getConf(SQLConf.LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED)) return selectList

    // A mapping from lower-cased alias name to either the Alias itself, or the count of aliases
    // that have the same lower-cased name. If the count is larger than 1, we won't use it to
    // resolve lateral column aliases.
    val aliasMap = mutable.HashMap.empty[String, Either[Alias, Int]]

    def resolve(e: Expression): Expression = {
      e.transformUpWithPruning(
        _.containsAnyPattern(UNRESOLVED_ATTRIBUTE, LATERAL_COLUMN_ALIAS_REFERENCE)) {
        case w: WindowExpression if w.containsPattern(LATERAL_COLUMN_ALIAS_REFERENCE) =>
          w.transformDownWithPruning(_.containsPattern(LATERAL_COLUMN_ALIAS_REFERENCE)) {
            case lcaRef: LateralColumnAliasReference =>
              throw QueryCompilationErrors.lateralColumnAliasInWindowUnsupportedError(
                lcaRef.nameParts, w)
          }

        case u: UnresolvedAttribute =>
          // Lateral column alias does not have qualifiers. We always use the first name part to
          // look up lateral column aliases.
          val lowerCasedName = u.nameParts.head.toLowerCase(Locale.ROOT)
          aliasMap.get(lowerCasedName).filter {
            // Do not resolve LCA with aliased `Generator`, as it will be rewritten by the rule
            // `ExtractGenerator` with fresh output attribute IDs. The `Generator` will be pulled
            // out and put in a `Generate` node below `Project`, so that we can resolve the column
            // normally without LCA resolution.
            case scala.util.Left(alias) => !alias.child.isInstanceOf[Generator]
            case _ => true
          }.map {
            case scala.util.Left(alias) =>
              if (alias.resolved) {
                val resolvedAttr = resolveExpressionByPlanOutput(
                  u, LocalRelation(Seq(alias.toAttribute)), throws = true
                ).asInstanceOf[NamedExpression]
                assert(resolvedAttr.resolved)
                LateralColumnAliasReference(resolvedAttr, u.nameParts, alias.toAttribute)
              } else {
                // Still returns a `LateralColumnAliasReference` even if the lateral column alias
                // is not resolved yet. This is to make sure we won't mistakenly resolve it to
                // outer references.
                LateralColumnAliasReference(u, u.nameParts, alias.toAttribute)
              }
            case scala.util.Right(count) =>
              throw QueryCompilationErrors.ambiguousLateralColumnAliasError(u.name, count)
          }.getOrElse(u)

        case LateralColumnAliasReference(u: UnresolvedAttribute, _, _) =>
          resolve(u)
      }
    }

    selectList.map {
      // The alias of an optional reference that is not found is not a lateral column alias.
      case a: Alias if !OptionalReferences.isNullReferenceAlias(a) =>
        val result = resolve(a)
        val lowerCasedName = a.name.toLowerCase(Locale.ROOT)
        aliasMap.get(lowerCasedName) match {
          case Some(scala.util.Left(_)) =>
            aliasMap(lowerCasedName) = scala.util.Right(2)
          case Some(scala.util.Right(count)) =>
            aliasMap(lowerCasedName) = scala.util.Right(count + 1)
          case None =>
            aliasMap += lowerCasedName -> scala.util.Left(a)
        }
        result
      case other => resolve(other)
    }
  }

  /**
   * Resolves `UnresolvedAttribute`, `GetColumnByOrdinal` and extract value expressions(s) by the
   * input plan's output attributes. In order to resolve the nested fields correctly, this function
   * makes use of `throws` parameter to control when to raise an AnalysisException.
   *
   * Example :
   * SELECT * FROM t ORDER BY a.b
   *
   * In the above example, after `a` is resolved to a struct-type column, we may fail to resolve `b`
   * if there is no such nested field named "b". We should not fail and wait for other rules to
   * resolve it if possible.
   */
  def resolveExpressionByPlanOutput(
      expr: Expression,
      plan: LogicalPlan,
      throws: Boolean = false,
      includeLastResort: Boolean = false): Expression = {
    resolveExpression(
      tryResolveDataFrameColumns(expr, Seq(plan)),
      resolveColumnByName = (nameParts, optionalNamePartIndices) => {
        plan.resolve(nameParts, conf.resolver, optionalNamePartIndices)
      },
      getAttrCandidates = () => plan.output,
      throws = throws,
      includeLastResort = includeLastResort)
  }

  /**
   * Resolves `UnresolvedAttribute`, `GetColumnByOrdinal` and extract value expressions(s) by the
   * input plan's children output attributes.
   *
   * @param e The expression need to be resolved.
   * @param q The LogicalPlan whose children are used to resolve expression's attribute.
   * @return resolved Expression.
   */
  def resolveExpressionByPlanChildren(
      e: Expression,
      q: LogicalPlan,
      includeLastResort: Boolean = false,
      throws: Boolean = true): Expression = {
    resolveExpression(
      tryResolveDataFrameColumns(e, q.children),
      resolveColumnByName = (nameParts, optionalNamePartIndices) => {
        q.resolveChildren(nameParts, conf.resolver, optionalNamePartIndices)
      },
      getAttrCandidates = () => {
        assert(q.children.length == 1)
        q.children.head.output
      },
      throws,
      includeLastResort = includeLastResort)
  }

  // Try to resolve `UnresolvedAttribute` by the children with Plan Ids.
  // The `UnresolvedAttribute` must have a Plan Id:
  //  - If Plan Id not found in the plan, raise CANNOT_RESOLVE_DATAFRAME_COLUMN.
  //  - If Plan Id found in the plan, but column not found, return None.
  //  - Otherwise, return the resolved expression.
  private[sql] def tryResolveColumnByPlanChildren(
      u: UnresolvedAttribute,
      q: LogicalPlan,
      includeLastResort: Boolean = false): Option[Expression] = {
    assert(u.containsTag(LogicalPlan.PLAN_ID_TAG),
      s"UnresolvedAttribute $u should have a Plan Id tag")

    resolveDataFrameColumn(u, q.children).map { r =>
      resolveExpression(
        r,
        resolveColumnByName = (nameParts, optionalNamePartIndices) => {
          q.resolveChildren(nameParts, conf.resolver, optionalNamePartIndices)
        },
        getAttrCandidates = () => {
          assert(q.children.length == 1)
          q.children.head.output
        },
        throws = true,
        includeLastResort = includeLastResort)
    }
  }

  /**
   * The last resort to resolve columns. Currently it does two things:
   *  - Try to resolve column names as outer references
   *  - Try to resolve column names as SQL variable
   */
  protected def resolveColsLastResort(e: Expression): Expression = {
    resolveVariables(resolveOuterRef(e))
  }

  /**
   * `resolveColsLastResort` for a condition or an ordering directly on the Aggregate of a PIVOT
   * relation, which is not the Aggregate of the query block, so a name that it marks as neither
   * grouped nor aggregated still resolves to an outer column or a variable (see
   * `resolveAggregateInputColumnByFallback`).
   */
  protected def resolveColsLastResortOverPivotRelation(e: Expression): Expression = {
    resolveVariables(
      resolveOuterRef(e, aggregateOwnsTriedColumns = false), aggregateOwnsTriedColumns = false)
  }

  /**
   * Applies [[resolveColsLastResort]] to the SELECT list of a `Project`, but keeps the columns
   * that reference the output of a preceding generator in the same SELECT list unresolved, such
   * as `tag` in `SELECT explode(tags) AS tag, upper(tag)`, or `col` in
   * `SELECT explode(tags), upper(col)`. The rule `ExtractGenerator` will pull the generator out
   * into a `Generate` node below the `Project`, and then these columns are resolved to the
   * generator output.
   *
   * The aggregate expressions of an `Aggregate` do not use this. `ExtractGenerator` keeps the
   * other aggregate expressions in the `Aggregate` below the generator, so they can never
   * reference the generator output, and a column there keeps its usual last-resort resolution,
   * such as to a SQL variable of the same name.
   *
   * This follows the lateral column alias rule: the output of a generator has higher priority
   * than outer references and SQL variables only for the SELECT items after the generator. A
   * reference that comes before the generator, or in the arguments of the generator, keeps its
   * current resolution.
   *
   * The output names of a generator are its alias names, or the field names of its element schema
   * if it has no alias. As this runs before the rule `ResolveFunctions` in an analyzer iteration,
   * the function call of a generator is not resolved yet in the first iteration, and a call to a
   * built-in generator function is recognized by its name. If such a call has no alias, its
   * output names are not known until it is resolved, so all the columns after it are kept
   * unresolved in this iteration.
   *
   * TODO: A generator call that [[isBuiltinGeneratorCall]] can not recognize, such as a call to a
   * temporary or persistent function, or a call with a qualified function name, is protected
   * before it is resolved only through its alias names. A multi-alias is always protected by
   * `generatorOutputNames`, and a single alias only by the lateral column alias resolution, while
   * `spark.sql.lateralColumnAlias.enableImplicitResolution` is true. Without an alias, the
   * references to its output names can still be resolved as outer references or SQL variables in
   * the first analyzer iteration.
   */
  protected def resolveSelectListColsLastResort(selectList: Seq[Expression]): Seq[Expression] = {
    if (!conf.getConf(SQLConf.PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE)) {
      return selectList.map(resolveColsLastResort)
    }
    val resolver = conf.resolver
    // The output names of the generators before the current SELECT item, or `None` if one of
    // these generators has output names that are not known yet.
    var precedingGeneratorOutputNames: Option[Seq[String]] = Some(Nil)
    // Whether a column may reference the output of a generator before the current SELECT item.
    // It is only rebuilt when a SELECT item changes `precedingGeneratorOutputNames`.
    var isPrecedingGeneratorOutputRef: Option[UnresolvedAttribute => Boolean] = None
    selectList.map { e =>
      val result = isPrecedingGeneratorOutputRef match {
        case Some(isRef) => resolveVariables(resolveOuterRef(e, isRef), isRef)
        case None => resolveColsLastResort(e)
      }
      (precedingGeneratorOutputNames, generatorOutputNames(e)) match {
        case (Some(precedingNames), Some(names)) if names.nonEmpty =>
          val allNames = precedingNames ++ names
          precedingGeneratorOutputNames = Some(allNames)
          // Like lateral column alias, only the first name part is used to look up the generator
          // output, as the generator output does not have qualifiers.
          isPrecedingGeneratorOutputRef =
            Some(u => allNames.exists(name => resolver(name, u.nameParts.head)))
        case (Some(_), None) =>
          // Any column may reference the output of this generator. Keep them all unresolved
          // until the generator is resolved in this analyzer iteration, and its output names are
          // known in the next one.
          precedingGeneratorOutputNames = None
          isPrecedingGeneratorOutputRef = Some(_ => true)
        case _ =>
      }
      result
    }
  }

  /**
   * Returns the output names of the generator in a SELECT item, or `None` if the SELECT item has
   * a generator whose output names are not known yet. Returns an empty sequence if the SELECT
   * item does not have a generator.
   */
  private def generatorOutputNames(selectItem: Expression): Option[Seq[String]] = {
    // Looks through the wrappers around the expression of a SELECT item that hide its generator:
    // `PipeExpression`, which wraps the items of the pipe operators `|> SELECT` and `|> EXTEND`
    // until they are resolved, and `GeneratorOuter`, which is never resolved and which the rule
    // `ExtractGenerator` replaces with the generator it wraps.
    def unwrap(e: Expression): Expression = e match {
      case PipeExpression(child, _, _) => unwrap(child)
      case GeneratorOuter(g) => unwrap(g)
      case other => other
    }
    selectItem match {
      case Alias(child, name) => unwrap(child) match {
        case _: Generator => Some(Seq(name))
        // The function call of a generator is not resolved yet in the first analyzer iteration.
        case f: UnresolvedFunction if isBuiltinGeneratorCall(f) => Some(Seq(name))
        case _ => Some(Nil)
      }
      // `MultiAlias` is only allowed for generators, even if its child is not resolved yet.
      case MultiAlias(_, names) if names.nonEmpty => Some(names)
      case MultiAlias(child, _) => unwrap(child) match {
        case g: Generator if g.resolved => Some(g.elementSchema.fieldNames.toSeq)
        case _ => None
      }
      case UnresolvedAlias(child, _) => unwrap(child) match {
        // Without an alias, the rule `ExtractGenerator` names the generator output with the field
        // names of the element schema. See `GeneratorResolution.makeGeneratorOutput`.
        case g: Generator if g.resolved => Some(g.elementSchema.fieldNames.toSeq)
        case _: Generator => None
        case f: UnresolvedFunction if isBuiltinGeneratorCall(f) => None
        case _ => Some(Nil)
      }
      case _ => Some(Nil)
    }
  }

  /**
   * Returns whether an unresolved function call will be resolved to a built-in generator
   * function, such as `explode`. Every built-in generator function is also a built-in table
   * function, and no other built-in scalar function is. A temporary function of the same name can
   * take precedence over the built-in function, depending on the function resolution order.
   */
  private def isBuiltinGeneratorCall(f: UnresolvedFunction): Boolean = f.nameParts match {
    case Seq(name) if !f.isInternal =>
      TableFunctionRegistry.functionSet.contains(
        FunctionRegistry.builtinFunctionIdentifier(name)) &&
        catalogManager.v1SessionCatalog.lookupBuiltinOrTempFunction(name)
          .exists(_.getSource == "built-in")
    case _ => false
  }

  /**
   * Wrap a top-level [[OuterReference]] of a subquery's Project/Aggregate output in an [[Alias]]
   * so that it gets a fresh ExprId in the subquery's scope. Without the [[Alias]] the outer
   * attribute's ExprId leaks through the operator's output (since [[OuterReference.toAttribute]]
   * strips the wrapper), and downstream operators referencing that leaked ExprId can produce
   * incorrect expression-id tracking. Expressions that are already a [[NamedExpression]] other
   * than a bare [[OuterReference]] (e.g. an [[Alias]] from struct star expansion or an explicit
   * alias) are left unchanged.
   */
  protected def aliasIfOuterReference(e: NamedExpression): NamedExpression = e match {
    case _: Alias => e
    case outerReference: OuterReference =>
      Alias(outerReference, toPrettySQL(outerReference.e))()
    case _ => e
  }

  def resolveExprInAssignment(
      expr: Expression,
      hostPlan: LogicalPlan,
      throws: Boolean = true): Expression = {
    resolveExpressionByPlanChildren(expr,
      hostPlan,
      includeLastResort = false,
      throws = throws) match {
      // Assignment key and value does not need the alias when resolving nested columns.
      case Alias(child: ExtractValue, _) => child
      case other => other
    }
  }

  // If the TreeNodeTag 'LogicalPlan.PLAN_ID_TAG' is attached, it means that the plan and
  // expression are from Spark Connect, and need to be resolved in this way:
  //    1. extract the attached plan id from UnresolvedAttribute;
  //    2. top-down traverse the query plan to find the plan node that matches the plan id;
  //    3. if can not find the matching node, fails with 'CANNOT_RESOLVE_DATAFRAME_COLUMN';
  //    4, if the matching node is found, but can not resolve the column, return the original one;
  //    5, resolve the expression against the target node, the resolved attribute will be
  //       filtered by the output attributes of nodes in the path (from matching to root node);
  //    6. if more than one resolved attributes are found in the above recursive process,
  //       disambiguate by preferring regular candidates (visible via `output`) over
  //       hidden ones (only via `metadataOutput`), then preferring depth-0 (direct)
  //       matches over deeper ones; fails with 'AMBIGUOUS_COLUMN_REFERENCE' if neither
  //       tiebreaker yields a single winner.
  //    7. if all the resolved attributes are filtered out, return the original expression
  //       as it is.
  private def tryResolveDataFrameColumns(
      e: Expression,
      q: Seq[LogicalPlan]): Expression = e match {
    case u: UnresolvedAttribute =>
      resolveDataFrameColumn(u, q).getOrElse(u)
    case u: UnresolvedDataFrameStar =>
      resolveDataFrameStar(u, q)
    case _ if e.containsAnyPattern(UNRESOLVED_ATTRIBUTE, UNRESOLVED_DF_STAR) =>
      e.mapChildren(c => tryResolveDataFrameColumns(c, q))
    case _ => e
  }

  private def resolveDataFrameColumn(
      u: UnresolvedAttribute,
      q: Seq[LogicalPlan]): Option[NamedExpression] = {
    val planIdOpt = u.getTagValue(LogicalPlan.PLAN_ID_TAG)
    if (planIdOpt.isEmpty) return None
    val planId = planIdOpt.get
    logDebug(s"Extract plan_id $planId from $u")

    val isMetadataAccess = u.containsTag(LogicalPlan.IS_METADATA_COL)

    val (candidates, matched) = resolveDataFrameColumnByPlanId(
      u, planId, isMetadataAccess, q, 0)
    if (!matched) {
      // Can not find the target plan node with plan id, e.g.
      //  df1 = spark.createDataFrame([Row(a = 1, b = 2, c = 3)]])
      //  df2 = spark.createDataFrame([Row(a = 1, b = 2)]])
      //  df1.select(df2.a)   <-   illegal reference df2.a
      throw QueryCompilationErrors.cannotResolveDataFrameColumn(u)
    }

    // If there is at least one regular (`hidden = false`) candidate, run the
    // merge over regular candidates only and ignore hidden ones (e.g. a
    // natural/USING join hidden key). Otherwise run the merge over hidden
    // candidates.
    val (regular, hidden) = candidates.partition(!_.hidden)
    val finalists = if (regular.nonEmpty) regular else hidden
    finalists.sortBy(_.depth).foldLeft(Option.empty[Candidate]) {
      case (None, c) => Some(c)
      // If the current winner is a direct match (depth 0) and a further
      // candidate is nested deeper, prefer the direct one.
      case (Some(c1), c2) if c1.depth == 0 && c2.depth != 0 => Some(c1)
      case _ => throw QueryCompilationErrors.ambiguousColumnReferences(u)
    }.map(_.expr)
  }

  // Candidate threaded through the plan walk:
  //   - expr:   the resolved expression
  //   - depth:  the depth at which it was matched
  //   - hidden: whether the candidate's references are not all visible at some
  //             plan node along the way, e.g. at a natural/USING join wrapper that
  //             hides a join key via `Project.hiddenOutputTag` (see the filter in
  //             `resolveDataFrameColumnRecursively`).
  private case class Candidate(expr: NamedExpression, depth: Int, hidden: Boolean)

  private def resolveDataFrameColumnByPlanId(
      u: UnresolvedAttribute,
      id: Long,
      isMetadataAccess: Boolean,
      q: Seq[LogicalPlan],
      currentDepth: Int): (Seq[Candidate], Boolean) = {
    val resolved = q.map(resolveDataFrameColumnRecursively(
      u, id, isMetadataAccess, _, currentDepth))
    val candidates = resolved.flatMap(_._1)
    val matched = resolved.exists(_._2)
    (candidates, matched)
  }

  private def resolveDataFrameColumnRecursively(
      u: UnresolvedAttribute,
      id: Long,
      isMetadataAccess: Boolean,
      p: LogicalPlan,
      currentDepth: Int): (Seq[Candidate], Boolean) = {
    val (candidates, matched) = if (p.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(id)) {
      val resolved = if (!isMetadataAccess) {
        p.resolve(u.nameParts, conf.resolver)
      } else if (u.nameParts.size == 1) {
        p.getMetadataAttributeByNameOpt(u.nameParts.head)
      } else {
        None
      }
      // The target plan node is found, but might still fail to resolve. In this
      // case, return an empty Seq to delay the failure, so it is possible to be
      // resolved in the next iteration.
      // Always initialize `hidden = false` here; the filter below will set it
      // correctly based on whether the references are all visible at `p`.
      (resolved.map(Candidate(_, currentDepth, hidden = false)).toSeq, true)
    } else {
      val children = p match {
        // treat Union node as the leaf node
        case _: Union => Seq.empty[LogicalPlan]
        case _ => p.children
      }
      resolveDataFrameColumnByPlanId(u, id, isMetadataAccess, children, currentDepth + 1)
    }

    // In self join case like:
    //   df1 = spark.range(10).withColumn("a", sf.lit(0))
    //   df2 = df1.withColumnRenamed("a", "b")
    //   df1.join(df2, df1["a"] == df2["b"])
    //
    // the logical plan would be like:
    //
    // 'Join Inner, '`==`('a, 'b)                             [plan_id=5]
    //    :- Project [id#22L, 0 AS a#25]                      [plan_id=1]
    //      :  +- Range (0, 10, step=1, splits=Some(12))
    //    +- Project [id#28L, a#31 AS b#36]                   [plan_id=2]
    //         +- Project [id#28L, 0 AS a#31]                 [plan_id=1]
    //            +- Range (0, 10, step=1, splits=Some(12))
    //
    // When resolving the column reference df1.a, the target node with plan_id=1
    // can be found in both sides of the Join node.
    // To correctly resolve df1.a, the analyzer discards the resolved attribute
    // on the right side, by filtering out the result by the output attributes of
    // Project plan_id=2.
    //
    // However, there are analyzer rules (e.g. ResolveReferencesInSort)
    // supporting missing column resolution. Then a valid resolved attribute
    // maybe filtered out here. For example:
    //
    // from pyspark.sql import functions as sf
    // df = spark.range(10).withColumn("v", sf.col("id") + 1)
    // df.select(df.v).sort(df.id)
    //
    // In this case, resolveDataFrameColumnByPlanId returns an empty Seq,
    // the dataframe column 'df.id' will remain unresolved, and the analyzer
    // will try to resolve 'id' without plan id later.
    //
    // A DataFrame column can also be resolved as a metadata column at some
    // ancestor plan (e.g. a natural/USING join wrapper that hides a join key
    // via `Project.hiddenOutputTag`). We accept that here but tag the candidate
    // as `hidden` so the top-level merge in `resolveDataFrameColumn` can prefer
    // a regular (p.output) match over hidden (p.metadataOutput) ones.
    //
    // A candidate becomes hidden at `p` when its references are not all visible at `p`,
    // and once hidden it stays hidden further up (`c.hidden`). An attribute is visible
    // at `p` if it is in `p.output` and `p` does not hide it itself, i.e. it is not in
    // the part of `p.metadataOutput` that `p` introduces rather than inherits from its
    // children. An attribute can be in both `p.output` and `p.metadataOutput`:
    //   - A Project that re-selects a USING join's hidden right key inherits the key in
    //     its `metadataOutput` (`Project.metadataOutput` falls back to the child's), and
    //     so does a USING join wrapper above it. The key is visible at both.
    //   - `AddMetadataColumns` adds a hidden key to the `output` of the USING join
    //     wrapper that hides it, and a metadata column to the `output` of a relation.
    //     That node introduces the attribute in its `metadataOutput`, so it stays hidden.
    val introducedHidden = AttributeSet(p.metadataOutput) --
      p.children.flatMap(_.metadataOutput)
    val visible = p.outputSet -- introducedHidden
    val filtered = candidates.flatMap { c =>
      val hidden = c.hidden || !c.expr.references.subsetOf(visible)
      if (c.expr.references.subsetOf(AttributeSet(p.output ++ p.metadataOutput))) {
        Some(c.copy(hidden = hidden))
      } else {
        None
      }
    }
    (filtered, matched)
  }

  private def resolveDataFrameStar(
      u: UnresolvedDataFrameStar,
      q: Seq[LogicalPlan]): ResolvedStar = {
    resolveDataFrameStarByPlanId(u, u.planId, q).getOrElse(
      // Can not find the target plan node with plan id, e.g.
      //  df1 = spark.createDataFrame([Row(a = 1, b = 2, c = 3)]])
      //  df2 = spark.createDataFrame([Row(a = 1, b = 2)]])
      //  df1.select(df2["*"])   <-   illegal reference df2["*"]
      throw QueryCompilationErrors.cannotResolveDataFrameColumn(u)
    )
  }

  private def resolveDataFrameStarByPlanId(
      u: UnresolvedDataFrameStar,
      id: Long,
      q: Seq[LogicalPlan]): Option[ResolvedStar] = {
    q.iterator.map(resolveDataFrameStarRecursively(u, id, _))
      .foldLeft(Option.empty[ResolvedStar]) {
        case (r1, r2) =>
          if (r1.nonEmpty && r2.nonEmpty) {
            throw QueryCompilationErrors.ambiguousColumnReferences(u)
          }
          if (r1.nonEmpty) r1 else r2
      }
  }

   private def resolveDataFrameStarRecursively(
      u: UnresolvedDataFrameStar,
      id: Long,
      p: LogicalPlan): Option[ResolvedStar] = {
     val resolved = if (p.getTagValue(LogicalPlan.PLAN_ID_TAG).contains(id)) {
       Some(ResolvedStar(p.output))
     } else {
       resolveDataFrameStarByPlanId(u, id, p.children)
     }
     resolved.filter { r =>
       val outputSet = AttributeSet(p.output ++ p.metadataOutput)
       r.expressions.forall(_.references.subsetOf(outputSet))
     }
   }

  /**
   * True if `e` originates from a SQL UDF input parameter alias, as marked by
   * `SessionCatalog.SQL_FUNCTION_PARAMETER_ALIAS_METADATA_KEY` at parameter-alias
   * construction sites. Unwraps `OuterReference` so callers that pass post-outer-resolution
   * expressions still get a correct answer; the metadata lives on the underlying named
   * expression.
   */
  private def isSQLFunctionParameterAlias(e: Expression): Boolean = e match {
    case OuterReference(inner) => isSQLFunctionParameterAlias(inner)
    case n: NamedExpression =>
      n.metadata.contains(SessionCatalog.SQL_FUNCTION_PARAMETER_ALIAS_METADATA_KEY)
    case _ => false
  }
}

object ColumnResolutionHelper {
  /**
   * Marks a `TempResolvedColumn` that `hasTried` for a Spark Connect column reference, which
   * carries `LogicalPlan.PLAN_ID_TAG`, so that its re-resolution keeps the plan id and resolves
   * it only by its plan id (see `markTriedAggregateInputColumn`).
   */
  val RESOLVE_BY_PLAN_ID_ONLY: TreeNodeTag[Unit] = TreeNodeTag[Unit]("resolveByPlanIdOnly")

  /**
   * Marks a Sort that the SQL parser builds for the ORDER BY or SORT BY of a query block. Every
   * Project, Window and Generate between such a Sort and the Aggregate of its query block is one
   * that the analysis of that query block builds, such as for a lateral column alias, a SQL
   * function call, a window function, a generator or a HAVING with an aggregate function missing
   * from the SELECT list. The parser does not mark an ORDER BY or SORT BY written after pipe
   * operators, as in `FROM t |> AGGREGATE ... |> EXTEND ... ORDER BY ...`: a pipe step such as
   * `|> EXTEND` builds a Project that ends the query block of the pipe aggregation. A Project, a
   * Window or a Generate between another Sort, such as a DataFrame `orderBy`, and an Aggregate can
   * be a DataFrame `select` or `explode`, which ends the query block of the Aggregate, unless the
   * analysis of a HAVING, a filter or a SQL function call built it (`AGGREGATE_FILTER_PROJECT`,
   * `SQL_FUNCTION_AGGREGATE_PROJECT`).
   */
  val QUERY_BLOCK_ORDER_BY: TreeNodeTag[Unit] = TreeNodeTag[Unit]("queryBlockOrderBy")

  /**
   * Marks a Sort that the SQL parser marks with `QUERY_BLOCK_ORDER_BY` and builds directly on the
   * hints of a SELECT clause, such as a REPARTITION hint. These hints wrap the whole query
   * specification, HAVING, SELECT DISTINCT and QUALIFY included, so the Repartition,
   * RepartitionByExpression and RebalancePartitions that the partitioning hints become are a chain
   * directly below the Sort, above the rest of its query block. A repartition below another Sort,
   * such as a DISTRIBUTE BY at the end of a parenthesized query, or a DataFrame `repartition` or
   * `hint`, ends the query block of the Aggregate.
   */
  val QUERY_BLOCK_ORDER_BY_OVER_HINTS: TreeNodeTag[Unit] =
    TreeNodeTag[Unit]("queryBlockOrderByOverHints")

  /**
   * Marks the Project that the analysis of a HAVING, or of a Filter directly on an Aggregate such
   * as a DataFrame `filter`, builds when the condition uses an aggregate function that the
   * Aggregate does not output: the Aggregate computes that function too, and the Project over the
   * Filter keeps only the output of the original Aggregate (see
   * `ResolveAggregateFunctions.resolveOperatorWithAggregate` and `ResolveGroupingAnalytics`). The
   * Project is part of the HAVING or filter, not a DataFrame `select`, so `aggregateOfQueryBlock`
   * passes it for every Sort and Filter, as it passes the Filter. A rule that rebuilds or replaces
   * the Project keeps the mark with `keepAggregationMarks`. The single-pass resolver marks the
   * Project that it builds over a HAVING the same way.
   */
  val AGGREGATE_FILTER_PROJECT: TreeNodeTag[Unit] = TreeNodeTag[Unit]("aggregateFilterProject")

  /** Whether `plan` is marked with `AGGREGATE_FILTER_PROJECT`. */
  def isAggregateFilterProject(plan: LogicalPlan): Boolean =
    plan.getTagValue(AGGREGATE_FILTER_PROJECT).isDefined

  /**
   * Marks each Project that `ResolveSQLFunctions` builds over an Aggregate whose output calls a
   * SQL function outside an aggregate function: the Project over the rewritten Aggregate that
   * computes the output, and each Project that the rewrite of its SQL function calls puts between
   * them. These Projects are part of the aggregation, not a DataFrame `select`, so
   * `aggregateOfQueryBlock` passes them for every Sort and Filter, as it passes a Project marked
   * with `AGGREGATE_FILTER_PROJECT`. A rule that rebuilds or replaces such a Project keeps the
   * mark with `keepAggregationMarks`.
   */
  val SQL_FUNCTION_AGGREGATE_PROJECT: TreeNodeTag[Unit] =
    TreeNodeTag[Unit]("sqlFunctionAggregateProject")

  /** Whether `plan` is marked with `SQL_FUNCTION_AGGREGATE_PROJECT`. */
  def isSQLFunctionAggregateProject(plan: LogicalPlan): Boolean =
    plan.getTagValue(SQL_FUNCTION_AGGREGATE_PROJECT).isDefined

  /**
   * Returns `result`, which the analysis of `filter`, a HAVING or a Filter directly on an
   * Aggregate, builds in its place, and marks it with `AGGREGATE_FILTER_PROJECT` if it is a
   * Project over a Filter or a HAVING. `resolveOperators` copies the tags of `filter`, such as a
   * plan id, only to a result that has no tags, so they are copied before the mark.
   */
  def markAggregateFilterProject(filter: LogicalPlan, result: LogicalPlan): LogicalPlan = {
    result match {
      case project @ Project(_, _: Filter | _: UnresolvedHaving) =>
        project.copyTagsFrom(filter)
        project.setTagValue(AGGREGATE_FILTER_PROJECT, ())
      case _ =>
    }
    result
  }

  /**
   * Marks the plan that the SQL parser builds for a PIVOT clause, such as one in a FROM clause.
   * A PIVOT is a relation of its query block, and the Aggregates that its analysis builds (see
   * `PivotTransformer`) are not the query block's. The rule `ResolvePivot` keeps the mark on the
   * plan it returns, because `resolveOperators` copies the tags of a rule's input to its result.
   * A rule that rebuilds or replaces the root of that plan in another way, such as to add a
   * missing attribute or to rewrite a SQL function call, keeps the mark with
   * `keepAggregationMarks`.
   * A pivot that the DataFrame or Spark Connect API builds is not marked, so a filter or sort on
   * it is one on an aggregation (see `DATAFRAME_PIVOT`).
   */
  val PIVOT_RELATION: TreeNodeTag[Unit] = TreeNodeTag[Unit]("pivotRelation")

  /** Whether `plan` is marked with `PIVOT_RELATION`. */
  def isPivotRelation(plan: LogicalPlan): Boolean = plan.getTagValue(PIVOT_RELATION).isDefined

  /**
   * Marks the Project that `ResolvePivot` builds over two Aggregates for a pivot that no PIVOT
   * clause produced (one not marked with `PIVOT_RELATION`), such as a DataFrame or Spark Connect
   * `pivot`, when `PivotFirst` supports the types of all its aggregates (see `PivotTransformer`).
   * Otherwise `ResolvePivot` builds one Aggregate over the input of the pivot, and a filter or
   * sort on the pivot is one on that Aggregate. With the mark, a filter or sort on the
   * Project is one on the aggregation that the Project and its two Aggregates build (see
   * `dataFramePivotAggregation`). A rule that rebuilds or replaces the Project keeps the mark
   * with `keepAggregationMarks`, as for `PIVOT_RELATION`.
   */
  val DATAFRAME_PIVOT: TreeNodeTag[Unit] = TreeNodeTag[Unit]("dataFramePivot")

  /** Whether `plan` is marked with `DATAFRAME_PIVOT`. */
  def isDataFramePivot(plan: LogicalPlan): Boolean = plan.getTagValue(DATAFRAME_PIVOT).isDefined

  /**
   * Returns `newPlan`, which replaces `plan`, marked with each of `PIVOT_RELATION`,
   * `DATAFRAME_PIVOT`, `AGGREGATE_FILTER_PROJECT` and `SQL_FUNCTION_AGGREGATE_PROJECT` that `plan`
   * is marked with. A case-class copy of a plan does not keep its tags.
   */
  def keepAggregationMarks[T <: LogicalPlan](plan: LogicalPlan, newPlan: T): T = {
    val marks =
      Seq(PIVOT_RELATION, DATAFRAME_PIVOT, AGGREGATE_FILTER_PROJECT, SQL_FUNCTION_AGGREGATE_PROJECT)
    marks.foreach { mark =>
      if (plan.getTagValue(mark).isDefined) {
        newPlan.setTagValue(mark, ())
      }
    }
    newPlan
  }

  /**
   * An aggregation that a HAVING, a Filter or a Sort is on: an Aggregate, or a DataFrame pivot
   * that `ResolvePivot` builds over two Aggregates (`DATAFRAME_PIVOT`). `input` is the plan whose
   * output is the input columns of the aggregation, and `groupingExpressions` are its grouping
   * expressions.
   */
  case class QueryBlockAggregation(input: LogicalPlan, groupingExpressions: Seq[Expression])

  /**
   * Returns the aggregation of `plan` if it is the Project of a DataFrame pivot that
   * `DATAFRAME_PIVOT` marks: its input is the input of the pivot, the child of the first
   * Aggregate, and its grouping expressions are those of the second Aggregate, the grouping
   * columns of the pivot.
   */
  def dataFramePivotAggregation(plan: LogicalPlan): Option[QueryBlockAggregation] = plan match {
    case project @ Project(_, second: Aggregate) if isDataFramePivot(project) =>
      // `ResolveSQLFunctions` puts Projects over the first Aggregate to rewrite a SQL function
      // call of the pivot: one when the call is inside an aggregate function, and two when it
      // wraps one.
      def firstAggregate(plan: LogicalPlan): Option[Aggregate] = plan match {
        case first: Aggregate => Some(first)
        case Project(_, child) => firstAggregate(child)
        case _ => None
      }
      firstAggregate(second.child)
        .map(first => QueryBlockAggregation(first.child, second.groupingExpressions))
    case _ => None
  }

  /**
   * Returns the aggregation of the query block of `sort`, if the Sort reaches it only through
   * operators that belong to that query block, or None. The aggregation is an Aggregate or a
   * DataFrame pivot (`DATAFRAME_PIVOT`). Which operators belong to the query block of an
   * aggregation depends on the clause, and this rule is the one that every check of a HAVING,
   * filter, ORDER BY or sort on an aggregation follows, in both analyzers:
   *  - An ORDER BY or SORT BY of a SQL query block (`QUERY_BLOCK_ORDER_BY`) passes any Filter,
   *    such as a HAVING or QUALIFY filter, any Project, SELECT DISTINCT, a Window and a Generate.
   *    When it is directly on the hints of its SELECT clause (`QUERY_BLOCK_ORDER_BY_OVER_HINTS`),
   *    it first passes the repartitions that these hints build.
   *  - Any other Sort, such as a DataFrame or Spark Connect `orderBy` or `sort`, or an ORDER BY or
   *    SORT BY written after pipe operators, passes any Filter, SELECT DISTINCT and the Projects
   *    that the analysis of a HAVING, a filter or a SQL function call builds as part of the
   *    aggregation (`AGGREGATE_FILTER_PROJECT`, `SQL_FUNCTION_AGGREGATE_PROJECT`).
   *  - A Filter, such as a DataFrame or Spark Connect `filter` or `where`, passes the same
   *    operators as such a Sort, except SELECT DISTINCT (see `aggregateOfFilter`).
   * Any other operator, such as a DataFrame `select` or `explode`, a pipe step such as
   * `|> EXTEND`, a DISTRIBUTE BY, any other repartition, a pipe operator, a subquery alias or a
   * PIVOT in the FROM clause (`PIVOT_RELATION`), ends the query block. In the single-pass
   * resolver, `ExpressionResolver.isAggregateInputOwningClause` follows the same rule.
   */
  def aggregateOfQueryBlock(sort: Sort): Option[QueryBlockAggregation] =
    aggregateOfQueryBlock(
      sort.child,
      throughSelectListOperators = sort.getTagValue(QUERY_BLOCK_ORDER_BY).isDefined,
      throughHintRepartitions = sort.getTagValue(QUERY_BLOCK_ORDER_BY_OVER_HINTS).isDefined)

  /**
   * Returns the aggregation that `child`, the child of a Filter that is not a HAVING, reaches
   * only through Filters and the Projects that the analysis of a HAVING, a filter or a SQL
   * function call builds as part of the aggregation, or None (see `aggregateOfQueryBlock(Sort)`).
   * Unlike a Sort, the Filter does not pass SELECT DISTINCT: a filter on the result of a SQL
   * SELECT DISTINCT is not part of that query block.
   */
  def aggregateOfFilter(child: LogicalPlan): Option[QueryBlockAggregation] =
    aggregateOfQueryBlock(
      child,
      throughSelectListOperators = false,
      throughHintRepartitions = false,
      throughDistinct = false)

  /**
   * See `aggregateOfQueryBlock(Sort)`. `throughSelectListOperators` is whether every Project,
   * Window and Generate below `plan` belongs to the query block of the aggregation, not only a
   * Project marked with `AGGREGATE_FILTER_PROJECT` or `SQL_FUNCTION_AGGREGATE_PROJECT`,
   * `throughHintRepartitions` is whether the chain of repartitions at the top of `plan` is the one
   * that the hints of a SELECT clause build (`QUERY_BLOCK_ORDER_BY_OVER_HINTS`), and
   * `throughDistinct` is whether SELECT DISTINCT belongs to the query block.
   */
  def aggregateOfQueryBlock(
      plan: LogicalPlan,
      throughSelectListOperators: Boolean,
      throughHintRepartitions: Boolean,
      throughDistinct: Boolean = true): Option[QueryBlockAggregation] = {
    def skipHintRepartitions(plan: LogicalPlan): LogicalPlan = plan match {
      case repartition: Repartition => skipHintRepartitions(repartition.child)
      case repartition: RepartitionByExpression => skipHintRepartitions(repartition.child)
      case rebalance: RebalancePartitions => skipHintRepartitions(rebalance.child)
      case other => other
    }
    def find(plan: LogicalPlan): Option[QueryBlockAggregation] = plan match {
      case pivot if isPivotRelation(pivot) => None
      case aggregate: Aggregate =>
        Some(QueryBlockAggregation(aggregate.child, aggregate.groupingExpressions))
      case pivot if isDataFramePivot(pivot) => dataFramePivotAggregation(pivot)
      case project @ Project(_, child) if throughSelectListOperators ||
          isAggregateFilterProject(project) || isSQLFunctionAggregateProject(project) =>
        find(child)
      case Filter(_, child) => find(child)
      case Distinct(child) if throughDistinct => find(child)
      case window: Window if throughSelectListOperators => find(window.child)
      case generate: Generate if throughSelectListOperators => find(generate.child)
      case _ => None
    }
    find(if (throughHintRepartitions) skipHintRepartitions(plan) else plan)
  }

  /**
   * Returns true if `resolveExprsAndAddMissingAttrs` can resolve a name below `plan` and add the
   * attribute to the output of `plan`. It cannot for a `Distinct`, a `SubqueryAlias`, or a
   * `PipeOperator`, nor for an operator with more than one child. Nor can it for the `Generate` of
   * GAP FILL and the `Project` over it: GAP FILL adds rows, so only its PARTITION BY columns pass
   * through, and they are in its output already.
   */
  def canAddMissingAttrsThrough(plan: LogicalPlan): Boolean = plan match {
    case _: Distinct | _: SubqueryAlias | _: PipeOperator => false
    case Generate(_: GapFillRows, _, _, _, _, _) => false
    case Project(_, Generate(_: GapFillRows, _, _, _, _, _)) => false
    case _: UnaryNode => true
    case _ => false
  }

  /**
   * Returns the plans against whose children `resolveOuterRef` resolves a name of a subquery of
   * `outerPlan`. A subquery in HAVING, or in ORDER BY over an aggregate, can reference grouping
   * expressions and aggregate functions, so it resolves a name against the input of the aggregate
   * first, and then against the children of `outerPlan`; `ResolveAggregateFunctions` pushes them
   * down to the aggregate later, as it does for the columns that the `UnresolvedHaving` branch of
   * `ResolveReferences` and `ResolveReferencesInSort` resolve with `resolveColWithAgg`. A
   * subquery in an ORDER BY that reaches the aggregation of its query block through other
   * operators, such as SELECT DISTINCT (see `aggregateOfQueryBlock`), or in a Filter on an
   * aggregation that is not a HAVING, such as a DataFrame `filter` (see `aggregateOfFilter`),
   * resolves a name only against the children of `outerPlan`, and `resolveOuterRef` keeps a name
   * that does not resolve there unresolved if it is an input column of the aggregation that is
   * neither grouped nor aggregated, or one that is ambiguous among these input columns, as for the
   * same name written directly in the ORDER BY or the filter, unless
   * `LEGACY_RESOLVE_UNGROUPED_COLUMN_AS_OUTER_REFERENCE_OR_VARIABLE` is true or
   * `spark.sql.legacy.orderByAndHavingSubqueryOuterReferences` is set. Under the latter, a
   * subquery in ORDER BY resolves names only against the children of `outerPlan`, and such a name
   * resolves as before Spark 4.5, for example to a same-named session variable.
   */
  def outerReferenceSources(outerPlan: LogicalPlan): Seq[LogicalPlan] =
    aggregateOfOuterPlan(outerPlan).toSeq :+ outerPlan

  /**
   * Returns the aggregate whose input a subquery of `outerPlan` can reference: the aggregate of
   * HAVING, or the aggregate below ORDER BY, which `ResolveAggregateFunctions` pushes the sort
   * order down to. When `spark.sql.legacy.orderByAndHavingSubqueryOuterReferences` is true, only
   * the aggregate of HAVING is returned, as before Spark 4.5.
   */
  def aggregateOfOuterPlan(outerPlan: LogicalPlan): Option[Aggregate] = outerPlan match {
    case UnresolvedHaving(_, aggregate: Aggregate) => Some(aggregate)
    case _ if SQLConf.get.getConf(SQLConf.LEGACY_ORDER_BY_AND_HAVING_SUBQUERY_OUTER_REFERENCES) =>
      None
    case Sort(_, _, aggregate: Aggregate, _) => Some(aggregate)
    case Sort(_, _, Filter(_, aggregate: Aggregate), _) => Some(aggregate)
    case _ => None
  }
}
