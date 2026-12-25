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

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Measure}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{METRIC_VIEW_PLACEHOLDER, RESOLVED_METRIC_VIEW}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.metricview.logical.{DimensionInputColumn, InputColumn, MeasureInputColumn, MetricViewPlaceholder, ResolvedMetricView}
import org.apache.spark.sql.types.{DataType, MetadataBuilder}

/**
 * Analysis rule for resolving metric view operations (CREATE and SELECT).
 *
 * == Background ==
 * A metric view is a special type of view that defines a semantic layer over raw data by
 * declaring dimensions (grouping columns) and measures (pre-aggregated metrics). Users can
 * query metric views using the MEASURE() function to access pre-defined aggregations without
 * needing to know the underlying aggregation logic.
 *
 * == Metric View Definition (YAML) ==
 * A metric view is defined using YAML syntax that specifies:
 * - source: The underlying table or SQL query
 * - where: Optional filter condition applied to the source
 * - select: List of columns, each being either a dimension or measure
 *   - Dimensions: Expressions used for grouping (e.g., "region", "upper(region)")
 *   - Measures: Aggregate expressions (e.g., "sum(count)", "avg(price)")
 *
 * Example YAML definition:
 * {{{
 *   version: "0.1"
 *   source:
 *     asset: "sales_table"
 *   where: "product = 'product_1'"
 *   select:
 *     - name: region
 *       expression: dimension(region)
 *     - name: region_upper
 *       expression: dimension(upper(region))
 *     - name: total_sales
 *       expression: measure(sum(amount))
 *     - name: avg_price
 *       expression: measure(avg(price))
 * }}}
 *
 * This rule handles two distinct workflows:
 *
 * == Workflow 1: CREATE METRIC VIEW ==
 * Purpose: Analyze the metric view definition and derive the output schema for catalog storage.
 *
 * SQL Example:
 * {{{
 *   CREATE VIEW sales_metrics
 *   WITH METRICS
 *   LANGUAGE YAML
 *   AS $$<yaml definition>$$
 * }}}
 *
 * Processing steps:
 * 1. Detect [[MetricViewPlaceholder]] nodes marked for creation (isCreate = true)
 * 2. Parse the YAML definition to extract dimensions and measures
 * 3. Build an [[Aggregate]] logical plan:
 *    {{{
 *      Aggregate(
 *        groupingExpressions = [region, upper(region)],  // all dimensions
 *        aggregateExpressions = [
 *          region,                // dimensions become output columns
 *          upper(region) AS region_upper,
 *          sum(amount) AS total_sales,    // measures with their aggregations
 *          avg(price) AS avg_price
 *        ],
 *        child = Filter(product = 'product_1', sales_table)
 *      )
 *    }}}
 * 4. The analyzer resolves this plan to derive column data types
 * 5. The resolved schema (with metadata about dimensions/measures) is stored in the catalog
 *
 * Key insight: We construct an Aggregate node even though it won't be executed. This allows
 * the analyzer to infer proper data types for measures (e.g., sum(int) -> long).
 *
 * == Workflow 2: SELECT FROM METRIC VIEW ==
 * Purpose: Rewrite user queries to replace MEASURE() function calls with actual aggregations.
 *
 * SQL Example:
 * {{{
 *   SELECT region, MEASURE(total_sales), MEASURE(avg_price)
 *   FROM sales_metrics
 *   WHERE region_upper = 'REGION_1'
 *   GROUP BY region
 * }}}
 *
 * Processing steps:
 * 1. Detect queries against metric views (identified by [[MetricViewReadOperation]])
 * 2. Load and parse the stored metric view definition from catalog metadata
 * 3. Build a [[Project]] node that:
 *    - Projects dimension expressions: [region, upper(region) AS region_upper]
 *    - Includes non-conflicting source columns for measure aggregate functions to reference
 *    - Result: The metric view now exposes dimensions as queryable columns
 * 4. Locate [[Aggregate]] nodes containing MEASURE() function calls
 * 5. Substitute each MEASURE() call with its corresponding aggregate expression, which
 *    [[ViewResolution]] has resolved over the source columns and the dimensions:
 *    {{{
 *      Before substitution:
 *        Aggregate(
 *          groupingExpressions = [region],
 *          aggregateExpressions = [region, MEASURE(total_sales), MEASURE(avg_price)],
 *          child = Filter(region_upper = 'REGION_1', sales_metrics)
 *        )
 *
 *      After substitution:
 *        Aggregate(
 *          groupingExpressions = [region],
 *          aggregateExpressions = [region, sum(amount), avg(price)],
 *          child = Filter(region_upper = 'REGION_1',
 *                   Project([upper(region) AS region_upper, region, amount, price],
 *                     Filter(product = 'product_1', sales_table)))
 *        )
 *    }}}
 * 6. Return the rewritten plan for further optimization and execution
 *
 * Key behaviors:
 * - Dimensions can be used directly in SELECT, WHERE, GROUP BY, ORDER BY
 * - Measures must be accessed via MEASURE() function and can only appear in aggregate context
 * - The WHERE clause from the metric view definition is automatically applied
 * - Source table columns are hidden from the metric view
 *
 * Example query patterns:
 * {{{
 *   -- Dimension only (no aggregation needed)
 *   SELECT region_upper FROM sales_metrics GROUP BY 1
 *   => SELECT upper(region) FROM sales_table WHERE product = 'product_1' GROUP BY 1
 *
 *   -- Measure only (aggregates entire dataset)
 *   SELECT MEASURE(total_sales) FROM sales_metrics
 *   => SELECT sum(amount) FROM sales_table WHERE product = 'product_1'
 *
 *   -- Dimensions + Measures (group by dimensions)
 *   SELECT region, MEASURE(total_sales) FROM sales_metrics GROUP BY region
 *   => SELECT region, sum(amount) FROM sales_table
 *      WHERE product = 'product_1' GROUP BY region
 * }}}
 *
 * The rule operates on unresolved plans and transforms [[MetricViewPlaceholder]] nodes
 * into resolved logical plans that can be further optimized and executed.
 */
case class ResolveMetricView(session: SparkSession) extends Rule[LogicalPlan] with AliasHelper {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(METRIC_VIEW_PLACEHOLDER)) {
      return plan
    }
    val waitingAggregates = CheckAnalysis.waitingMetricViewAggregates(plan)
    plan.resolveOperatorsUp {
      // CREATE PATH: to create a metric view, we need to analyze the metric view
      // definition and get the output schema (with column metadata). Since the measures
      // are aggregate functions, we need to use an Aggregate node and group by all
      // dimensions to get the output schema.
      case mvp: MetricViewPlaceholder if mvp.isCreate && mvp.child.resolved =>
        val (dimensions, measures) = buildMetricViewOutput(mvp.inputColumns)
        Aggregate(
          // group by all dimensions
          dimensions.map(_.toAttribute).toSeq,
          // select all dimensions and measures to get the final output (mostly data types)
          (dimensions ++ measures).toSeq,
          mvp.child
        )

      // SELECT PATH: to read a metric view, user will use the `MEASURE` aggregate function
      // to read the measures, so it'll lead to an Aggregate node. This way, we only need to
      // Resolve the Aggregate node based on the metric view output and then replace
      // the AttributeReference of the metric view output to the actual expressions.
      case node @ MetricViewReadOperation(metricView)
          if !waitingAggregates.exists(_ eq node) =>
        // step 1: build typed dimension / measure columns from the placeholder's
        // pre-parsed `inputColumns`. These were populated by `MetricViewPlanner` from the
        // YAML descriptor so the resolver doesn't need to re-parse expressions here.
        val (dimensions, measures) =
          buildMetricViewColumns(metricView.outputMetrics, metricView.inputColumns)

        // step 2: build the Project node containing the dimensions
        val dimensionExprs = dimensions.map(_.namedExpr)
        // Alias the source columns that no dimension hides to the attributes that the measures
        // read. `DeduplicateRelations` can renew the ids of the source, but it keeps the names and
        // their order.
        val sourceNames = metricView.sourceColumns.map(_.name).toSet
        val sourceProjList = metricView.child.output.filter(a => sourceNames.contains(a.name))
          .zip(metricView.sourceColumns).map { case (attr, column) =>
            Alias(attr, attr.name)(exprId = column.exprId)
          }
        val measureIds = measures.map(_.exprId).toSet
        def isMeasure(e: NamedExpression): Boolean = measureIds.contains(e.exprId)
        val viewColumns = metricView.sourceColumns ++ metricView.outputMetrics.filterNot(isMeasure)
        // A name in the query means one of its own columns first, e.g. a dimension that it renamed.
        def missingColumns(output: Seq[Attribute]): Seq[Attribute] = {
          val ids = output.map(_.exprId).toSet
          viewColumns.filterNot(a => ids.contains(a.exprId)).map { a =>
            a.withMetadata(new MetadataBuilder()
              .withMetadata(a.metadata).putNull("__is_duplicate").build())
          }
        }
        val withDimensions = node.transformUpWithPruning(
          _.containsPattern(METRIC_VIEW_PLACEHOLDER)) {
          case mv: MetricViewPlaceholder
            if mv.metadata.identifier == metricView.metadata.identifier =>
            ResolvedMetricView(
              mv.metadata.fullIdent,
              Project(sourceProjList ++ dimensionExprs, mv.child)
            )
          // A Project or an Expand between the Aggregate node and the metric view, e.g. the ones of
          // GROUP BY ROLLUP, outputs the measure columns, which the metric view no longer produces.
          // Output the source columns and the dimensions instead, as the measures read them.
          case p: Project if p.projectList.exists(isMeasure) =>
            val kept = p.projectList.filterNot(isMeasure)
            p.copy(projectList = kept ++ missingColumns(kept.map(_.toAttribute)))
          case e: Expand if e.output.exists(isMeasure) =>
            val kept = e.output.indices.filterNot(i => isMeasure(e.output(i)))
            val added = missingColumns(kept.map(e.output))
            e.copy(
              projections = e.projections.map(p => kept.map(p) ++ added),
              output = kept.map(e.output) ++ added)
        }
        // For a measure that `ViewResolution` cannot resolve, e.g. one that reads `_metadata`.
        val view = LocalRelation(viewColumns)
        val boundMeasures = measures.map { m =>
          m.copy(expr = session.sessionState.analyzer.resolveExpressionByPlanOutput(m.expr, view))
        }

        // step 3: resolve the measure references in Aggregate node
        withDimensions match {
          case aggregate: Aggregate => transformAggregateWithMeasures(
            aggregate,
            boundMeasures
          )
          case other =>
            throw SparkException.internalError("ran into unexpected node: " + other)
        }

      // A window function of a measure is evaluated after HAVING, like one in the query.
      case f: Filter if UnresolvedHaving.isHaving(f) && f.containsPattern(RESOLVED_METRIC_VIEW) =>
        toUnresolvedHaving(f.condition, f.child).getOrElse(f)
    }
  }

  /**
   * Puts `condition`, a HAVING clause above `plan`, directly above the aggregate as an
   * [[UnresolvedHaving]], from which `ExtractWindowExpressions` builds a plan in the right order.
   * Returns None if the aggregate has no window function.
   */
  private def toUnresolvedHaving(condition: Expression, plan: LogicalPlan): Option[LogicalPlan] =
    plan match {
      case a: Aggregate =>
        val windowExprs = a.aggregateExpressions.filter(WindowExpression.hasWindowExpression)
        // The references of a `grouping()` are not resolved.
        val references = condition.references.filter(_.resolved)
        if (windowExprs.exists(e => references.exists(_.exprId == e.exprId))) {
          throw QueryCompilationErrors.windowFunctionNotAllowedError("HAVING")
        }
        Option.when(windowExprs.nonEmpty)(UnresolvedHaving(condition, a))
      case p: Project =>
        val (newCondition, aliases) = replaceAliasWhileTracking(condition, getAliasMap(p))
        toUnresolvedHaving(newCondition, p.child).map { child =>
          // An alias can be neither evaluated twice nor replaced in a subquery.
          aliases.values.find(a => !a.deterministic || SubqueryExpression.hasSubquery(condition))
            .foreach { a =>
              throw QueryCompilationErrors
                .lateralColumnAliasInAggWithWindowAndHavingUnsupportedError(Seq(a.name))
            }
          p.copy(child = child)
        }
      case _ => None
    }

  /**
   * Builds the named expressions used by the CREATE-time aggregate (so the analyzer can
   * derive the output schema). Reads pre-parsed expressions from [[InputColumn]]s.
   */
  private def buildMetricViewOutput(inputColumns: Seq[InputColumn])
  : (Seq[NamedExpression], Seq[NamedExpression]) = {
    val dimensions = new mutable.ArrayBuffer[NamedExpression]()
    val measures = new mutable.ArrayBuffer[NamedExpression]()
    inputColumns.foreach {
      case c: DimensionInputColumn =>
        dimensions.append(Alias(c.expr, c.name)(explicitMetadata = Some(c.metadata)))
      case c: MeasureInputColumn =>
        measures.append(Alias(c.expr, c.name)(explicitMetadata = Some(c.metadata)))
    }
    (dimensions.toSeq, measures.toSeq)
  }

  /**
   * Pairs each pre-parsed [[InputColumn]] with the matching output attribute (by position)
   * so the resolver can replace `MEASURE(<measure-name>)` references with the original
   * aggregate expression while preserving exprId and data type.
   */
  private def buildMetricViewColumns(
      metricViewOutput: Seq[Attribute],
      inputColumns: Seq[InputColumn]
  ): (Seq[MetricViewDimension], Seq[MetricViewMeasure]) = {
    val dimensions = new mutable.ArrayBuffer[MetricViewDimension]()
    val measures = new mutable.ArrayBuffer[MetricViewMeasure]()
    metricViewOutput.zip(inputColumns).foreach { case (attr, column) =>
      column match {
        case c: DimensionInputColumn =>
          dimensions.append(MetricViewDimension(attr.name, c.expr, attr.exprId, attr.dataType))
        case c: MeasureInputColumn =>
          measures.append(MetricViewMeasure(
            attr.name, c.expr, attr.exprId, attr.dataType, c.tempFunctions))
      }
    }
    (dimensions.toSeq, measures.toSeq)
  }

  private def transformAggregateWithMeasures(
      aggregate: Aggregate,
      measures: Seq[MetricViewMeasure]): LogicalPlan = {
    val measuresMap = measures.map(m => m.exprId -> m).toMap
    // The grouping expressions of the query, with what they read from the metric view.
    val groupings =
      aggregate.groupingExpressions.map(g => g -> toViewExpression(g, aggregate.child))
    val newAggExprs = aggregate.aggregateExpressions.map { expr =>
      expr.transform {
        // A `measure()` of a column that is not a measure, e.g. a dimension, is kept, so that
        // `CheckAnalysis` reports it with INVALID_MEASURE_FUNCTION_USAGE.
        case AggregateExpression(Measure(a: AttributeReference), _, _, _, _)
          if measuresMap.contains(a.exprId) =>
          val measure = measuresMap(a.exprId)
          AnalysisContext.get.referredTempFunctionNames ++= measure.tempFunctions
          AnalysisContext.get.boundTempFunctionNames ++= measure.tempFunctions
          if (measure.expr.resolved) readGroupings(measure.expr, groupings) else measure.expr
      }.asInstanceOf[NamedExpression]
    }
    aggregate.copy(aggregateExpressions = newAggExprs)
  }

  /**
   * Returns what `expr`, an expression over the output of `plan`, reads from the metric view below
   * `plan`. An `Expand` outputs a grouping column as NULL in the grouping sets without it.
   */
  @scala.annotation.tailrec
  private def toViewExpression(expr: Expression, plan: LogicalPlan): Expression = plan match {
    case _: ResolvedMetricView => expr
    case p: Project => toViewExpression(replaceAlias(expr, getAliasMap(p)), p.child)
    case e: Expand =>
      val input = expr.transform { case a: Attribute =>
        val i = e.output.indexWhere(_.exprId == a.exprId)
        e.projections.flatMap(_.lift(i)).filterNot(isNullLiteral).distinct match {
          case Seq(column: Attribute) => column
          case _ => a
        }
      }
      toViewExpression(input, e.child)
    case _ => toViewExpression(expr, plan.children.head)
  }

  private def isNullLiteral(e: Expression): Boolean = e match {
    case Literal(null, _) => true
    case _ => false
  }

  /**
   * Makes a measure read `groupings` outside aggregate functions, where only the grouping
   * expressions of the query are available.
   */
  private def readGroupings(
      expr: Expression,
      groupings: Seq[(Expression, Expression)]): Expression = {
    groupings.collectFirst { case (g, viewExpr) if viewExpr.semanticEquals(expr) => g }
      .getOrElse(expr match {
        case _: AggregateExpression => expr
        case s: SubqueryExpression =>
          val newPlan = s.plan.transformAllExpressionsWithSubqueries {
            case OuterReference(a) =>
              OuterReference(readGroupings(a, groupings).asInstanceOf[NamedExpression])
          }
          s.withNewPlan(newPlan).mapChildren(readGroupings(_, groupings))
        case _ => expr.mapChildren(readGroupings(_, groupings))
      })
  }
}

object MetricViewReadOperation {
  def unapply(plan: LogicalPlan): Option[MetricViewPlaceholder] = {
    plan match {
      case a: Aggregate if a.resolved && a.containsPattern(METRIC_VIEW_PLACEHOLDER) =>
        collectMetricViewNode(a.child)
      case _ =>
        None
    }
  }

  @scala.annotation.tailrec
  private def collectMetricViewNode(plan: LogicalPlan): Option[MetricViewPlaceholder] = {
    plan match {
      case f: Filter => collectMetricViewNode(f.child)
      case s: Expand => collectMetricViewNode(s.child)
      case s: Project => collectMetricViewNode(s.child)
      case s: SubqueryAlias => collectMetricViewNode(s.child)
      case m: MetricViewPlaceholder => Some(m)
      case _ => None
    }
  }
}

sealed trait MetricViewColumn {
  def name: String
  def expr: Expression
  def exprId: ExprId
  def dataType: DataType
  def namedExpr: NamedExpression = {
    Alias(UpCast(expr, dataType), name)(exprId = exprId)
  }
}

case class MetricViewDimension(
    name: String,
    expr: Expression,
    exprId: ExprId,
    dataType: DataType) extends MetricViewColumn

case class MetricViewMeasure(
    name: String,
    expr: Expression,
    exprId: ExprId,
    dataType: DataType,
    tempFunctions: Seq[String]) extends MetricViewColumn
