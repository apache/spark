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
import org.apache.spark.sql.catalyst.trees.TreePattern.METRIC_VIEW_PLACEHOLDER
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.metricview.logical.{DimensionInputColumn, InputColumn, MeasureInputColumn, MetricViewPlaceholder, ResolvedMetricView}
import org.apache.spark.sql.types.DataType

/**
 * Resolves creation-time metric-view definitions. [[LowerMetricViewMeasures]] calls the read
 * planner after query binding, within analyzer resolution.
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
 *    - Keeps separate source attributes for measure aggregate functions to reference
 *    - Result: The metric view now exposes dimensions as queryable columns
 * 4. Locate [[Aggregate]] nodes containing MEASURE() function calls
 * 5. Substitute each MEASURE() call with its corresponding aggregate expression:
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
 * Read placeholders expose only public dimensions and measures while the query binds. The read
 * planner expands them only after HAVING and ORDER BY have entered their aggregates.
 */
case class ResolveMetricView(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(METRIC_VIEW_PLACEHOLDER)) {
      return plan
    }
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

      // HAVING can add a projection before ORDER BY has bound its aggregate inputs.
      case sort @ Sort(_, _, project @ Project(output, filter @ Filter(_, agg: Aggregate)), _)
          if output.forall(_.isInstanceOf[Attribute]) &&
            AttributeSet(output).subsetOf(filter.outputSet) &&
            MetricViewReadOperation.unapply(agg).nonEmpty =>
        project.copy(child = sort.copy(child = filter))
    }
  }

  /** Expands standalone reads only after the calling rule has checked query binding. */
  private[analysis] def lowerReads(plan: LogicalPlan): LogicalPlan = {
    AnalysisHelper.allowInvokingTransformsInAnalyzer {
      plan.resolveOperatorsUp {
        case mv: MetricViewPlaceholder if !mv.isCreate && mv.resolved &&
            !mv.inputColumns.exists(_.isInstanceOf[MeasureInputColumn]) =>
          lowerRead(Project(mv.output, mv), mv)
        case node @ MetricViewReadOperation(metricView) => lowerRead(node, metricView)
      }
    }
  }

  private def lowerRead(node: LogicalPlan, metricView: MetricViewPlaceholder): LogicalPlan = {
    val columns = metricView.outputMetrics.zip(metricView.inputColumns).map {
      case (attr, column) =>
        Alias(UpCast(column.expr, attr.dataType), attr.name)(
          exprId = attr.exprId,
          qualifier = attr.qualifier,
          explicitMetadata = Some(attr.metadata))
    }
    val dimensionIds = metricView.outputMetrics.zip(metricView.inputColumns).collect {
      case (attr, _: DimensionInputColumn) => attr.exprId
    }.toSet
    val definition = Aggregate(
      columns.filter(c => dimensionIds.contains(c.exprId)).map(_.toAttribute),
      columns,
      metricView.child)
    // Resolve only the definition in its creation context, before grouping sets can replace
    // dimension attributes with nullable grouping columns. The user query is already bound.
    val analyzer = session.sessionState.analyzer
    val boundDefinition = ViewResolution.resolveMetricView(
      metricView.copy(child = definition),
      resolveChild = { plan =>
        // Column definitions allow session functions; source validation remains separate.
        AnalysisContext.get.referredTempFunctionNames ++=
          session.sessionState.catalog.listTemporaryFunctions().map(_.funcName)
        analyzer.executeSameContext(plan)
      },
      checkAnalysis = analyzer.checkAnalysis).child

    def referenceAggregate(plan: LogicalPlan): Aggregate = plan match {
      case aggregate: Aggregate => aggregate
      case alias: SubqueryAlias => referenceAggregate(alias.child)
      case project: Project =>
        val aggregate = referenceAggregate(project.child)
        val definitions = AttributeMap(aggregate.output.zip(aggregate.aggregateExpressions.map {
          case alias: Alias => alias.child
          case other => other
        }))
        val expressions = project.projectList.map { expr =>
          val child = expr match {
            case alias: Alias => alias.child
            case other => other
          }
          Alias(child.transformDown {
            case attr: Attribute if definitions.contains(attr) => definitions(attr)
          }, expr.name)(
            exprId = expr.exprId,
            qualifier = expr.qualifier,
            explicitMetadata = Some(expr.metadata))
        }
        aggregate.copy(aggregateExpressions = expressions)
      case _ =>
        throw QueryCompilationErrors.invalidMeasureFunctionUsageError(
          metricView.inputColumns.collectFirst {
            case measure: MeasureInputColumn => measure.expr
          }.getOrElse(metricView.inputColumns.head.expr))
    }

    val bound = referenceAggregate(boundDefinition)
    val sourceColumns = bound.child.output.map(a => Alias(a, a.name)())
    val sourceAttrs = sourceColumns.map(_.toAttribute)
    val sourceMapping = AttributeMap(bound.child.output.zip(sourceAttrs))
    val boundColumns = bound.aggregateExpressions.map { expr =>
      expr.asInstanceOf[Alias].child.transform {
        case a: Attribute if sourceMapping.contains(a) => sourceMapping(a)
      }
    }
    val dimensions = metricView.outputMetrics.zip(boundColumns).collect {
      case (attr, expr) if dimensionIds.contains(attr.exprId) =>
        Alias(expr, attr.name)(
          exprId = attr.exprId,
          qualifier = attr.qualifier,
          explicitMetadata = Some(attr.metadata))
    }
    val measures = mutable.Map.empty[ExprId, Expression]
    metricView.outputMetrics.zip(boundColumns).foreach { case (attr, expr) =>
      if (!dimensionIds.contains(attr.exprId)) measures(attr.exprId) = expr
    }
    val body = ResolvedMetricView(
      metricView.metadata.fullIdent,
      Project(sourceAttrs ++ dimensions, Project(sourceColumns, bound.child)))

    def invalidMeasure(expr: Expression): Nothing =
      throw QueryCompilationErrors.invalidMeasureFunctionUsageError(expr)

    def rejectMeasures(expr: Expression): Unit = expr.foreach {
      case a: Attribute if measures.contains(a.exprId) => invalidMeasure(a)
      case _ =>
    }

    def appendSource(columns: Seq[NamedExpression]): Seq[NamedExpression] = {
      val present = AttributeSet(columns.map(_.toAttribute))
      columns ++ sourceAttrs.filterNot(present.contains)
    }

    def replaceInput(input: LogicalPlan): LogicalPlan = input match {
      case mv: MetricViewPlaceholder if mv eq metricView => body
      case p: Project =>
        val child = replaceInput(p.child)
        val kept = p.projectList.filterNot {
          case a: Attribute if measures.contains(a.exprId) => true
          case a @ Alias(ref: Attribute, _) if measures.contains(ref.exprId) =>
            measures(a.exprId) = measures(ref.exprId)
            true
          case expr =>
            rejectMeasures(expr)
            false
        }
        p.copy(projectList = appendSource(kept), child = child)
      case e: Expand =>
        val child = replaceInput(e.child)
        val kept = e.output.indices.filterNot { i =>
          val owners = e.projections.flatMap { projection =>
            projection(i) match {
              case a: Attribute => measures.get(a.exprId)
              case _ => None
            }
          }
          if (owners.nonEmpty) {
            measures(e.output(i).exprId) = owners.head
            true
          } else {
            e.projections.foreach(p => rejectMeasures(p(i)))
            false
          }
        }
        val output = kept.map(e.output)
        val added = sourceAttrs.filterNot(AttributeSet(output).contains)
        e.copy(
          projections = e.projections.map(p => kept.map(p) ++ added),
          output = output ++ added,
          child = child)
      case f: Filter =>
        val child = replaceInput(f.child)
        rejectMeasures(f.condition)
        f.copy(child = child)
      case other => other.withNewChildren(other.children.map(replaceInput))
    }

    val lowered = node match {
      case aggregate: Aggregate =>
        val child = replaceInput(aggregate.child)
        aggregate.groupingExpressions.foreach(rejectMeasures)
        def replaceMeasure(expr: Expression): Expression = expr match {
          case AggregateExpression(Measure(a: AttributeReference), _, false, None, _)
              if measures.contains(a.exprId) => measures(a.exprId)
          // Keep the complete invalid call for CheckAnalysis, including DISTINCT and FILTER.
          case aggregate @ AggregateExpression(_: Measure, _, _, _, _) => aggregate
          case a: Attribute if measures.contains(a.exprId) => invalidMeasure(a)
          case other => other.mapChildren(replaceMeasure)
        }
        val expressions = aggregate.aggregateExpressions.map { expr =>
          replaceMeasure(expr).asInstanceOf[NamedExpression]
        }
        aggregate.copy(aggregateExpressions = expressions, child = child)
      case project: Project =>
        val child = replaceInput(project.child)
        project.projectList.foreach(rejectMeasures)
        project.copy(child = child)
      case other => throw SparkException.internalError("Unexpected metric view read: " + other)
    }
    // Keep later DataFrame analysis above the read, with the original public output identities.
    Project(node.output, SubqueryAlias(metricView.metadata.fullIdent, lowered))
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
}

object MetricViewReadOperation {
  def unapply(plan: LogicalPlan): Option[MetricViewPlaceholder] = plan match {
    case a: Aggregate if a.resolved => collectMetricViewNode(a.child)
    case p: Project if p.resolved =>
      collectMetricViewNode(p.child).filter { mv =>
        val ids = measureIds(p.child, mv)
        !p.projectList.exists(_.references.exists(a => ids.contains(a.exprId)))
      }
    case _ => None
  }

  private def measureIds(plan: LogicalPlan, mv: MetricViewPlaceholder): Set[ExprId] = {
    val ids = mutable.Set.empty[ExprId]
    mv.outputMetrics.zip(mv.inputColumns).foreach {
      case (attr, _: MeasureInputColumn) => ids += attr.exprId
      case _ =>
    }
    plan.foreachUp {
      case p: Project => p.projectList.foreach {
        case a @ Alias(ref: Attribute, _) if ids.contains(ref.exprId) => ids += a.exprId
        case _ =>
      }
      case e: Expand => e.output.zipWithIndex.foreach { case (attr, i) =>
        if (e.projections.exists(_(i).references.exists(a => ids.contains(a.exprId)))) {
          ids += attr.exprId
        }
      }
      case _ =>
    }
    ids.toSet
  }

  @scala.annotation.tailrec
  private def collectMetricViewNode(plan: LogicalPlan): Option[MetricViewPlaceholder] = {
    plan match {
      case f: Filter => collectMetricViewNode(f.child)
      case s: Expand => collectMetricViewNode(s.child)
      case s: Project => collectMetricViewNode(s.child)
      case s: SubqueryAlias => collectMetricViewNode(s.child)
      case m: MetricViewPlaceholder if !m.isCreate => Some(m)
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
    dataType: DataType) extends MetricViewColumn
