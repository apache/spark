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

import org.apache.spark.sql.catalyst.expressions.{Alias, Ascending, AttributeMap, AttributeReference, AttributeSet, GapFillNeighbors, GapFillRows, SortOrder, WindowExpression, WindowSpecDefinition}
import org.apache.spark.sql.catalyst.plans.logical.{GapFillMethod, Generate, LogicalPlan, Project, UnresolvedGapFill, Window}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.UNRESOLVED_GAP_FILL
import org.apache.spark.sql.catalyst.util.MetadataColumnHelper
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.BooleanType

/**
 * Resolves [[UnresolvedGapFill]] with [[GapFillResolution]], into a Project over a Generate with
 * GapFillRows over a Window with GapFillNeighbors.
 *
 * When `spark.sql.gapFillRelationOperator.enabled` is off, it fails with
 * UNSUPPORTED_FEATURE.GAP_FILL without waiting for the child, so a missing table also gets that
 * error. When it is on, it waits until the child and
 * the clause expressions are resolved. If the child resolves only in a later batch, the final
 * analysis check rejects this node after it checks the child, so the child's own errors come
 * first.
 */
object ResolveGapFill extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsWithPruning(
      _.containsPattern(UNRESOLVED_GAP_FILL), ruleId) {
    case _: UnresolvedGapFill if !conf.getConf(SQLConf.GAP_FILL_ENABLED) =>
      throw QueryCompilationErrors.gapFillNotSupportedError()
    case g: UnresolvedGapFill if g.childrenResolved && g.expressions.forall(_.resolved) =>
      withPosition(g) {
        resolve(g)
      }
  }

  /**
   * Checks a GAP FILL whose child and clause expressions are resolved with [[GapFillResolution]],
   * and builds a [[Project]] over a [[Generate]] with [[GapFillRows]] over a [[Window]] with
   * [[GapFillNeighbors]]. The Window partitions the input by the partition columns and orders
   * each series by the time. Only the partition columns pass through the Generate. Every other
   * input column becomes a new nullable column with the name and the table name of the input
   * column. A column that the input repeats, also in another letter case, becomes one new column.
   * The Project puts the columns back in input order, and there each copy keeps its own name.
   */
  private def resolve(gapFill: UnresolvedGapFill): LogicalPlan = {
    val child = gapFill.child
    val columns = GapFillResolution.topLevelInputColumns(
      gapFill.partitionColumns.map("PARTITION BY" -> _) ++
        Seq("ORDER BY" -> gapFill.timeColumn) ++
        gapFill.fillColumns.map("FILL" -> _.column),
      child.outputSet)
    val partitionColumns = columns.take(gapFill.partitionColumns.length)
    val timeColumn = columns(partitionColumns.length)
    val parameters = GapFillResolution.validateAndComputeParameters(
      partitionColumns = partitionColumns,
      timeColumn = timeColumn,
      fillColumns = columns.drop(partitionColumns.length + 1),
      fillMethods = gapFill.fillColumns.map(_.method),
      binWidthExpr = gapFill.binWidthExpr,
      originExpr = gapFill.originExpr,
      rangeStartExpr = gapFill.rangeStartExpr,
      rangeEndExpr = gapFill.rangeEndExpr,
      maxGapExpr = gapFill.maxGapExpr)
    val timeType = timeColumn.dataType
    val partitionSet = AttributeSet(partitionColumns)
    // A value column that the input repeats, also in another letter case, is read once.
    // TODO: Prune the value columns that nothing above GAP FILL reads. Each one is a GapFillRows
    // child, so ColumnPruning keeps it in the plan down to the scan, also when the query drops it
    // after GAP FILL.
    val valueColumns = child.output.filterNot { column =>
      column.exprId == timeColumn.exprId || partitionSet.contains(column)
    }.distinctBy(_.exprId)
    val fillMethods =
      parameters.fills.map { case (column, method) => column.exprId -> method }.toMap
    val binStart = gapFill.binStart.map { c =>
      AttributeReference(c.alias.getOrElse("bin_start"), timeType)()
    }
    val isGenerated = gapFill.isGenerated.map { c =>
      AttributeReference(c.alias.getOrElse("is_generated"), BooleanType, nullable = false)()
    }
    // The generator holds most clause values as literals, so the analyzed plan no longer shows a
    // session variable that a value reads. It is recorded as ResolveIdentifierClause records the
    // variables of an IDENTIFIER clause. So a temporary view stores it, to resolve it when its
    // text is analyzed again, and a persisted view rejects it.
    AnalysisContext.get.referredTempVariableNamesUnderIdentifier ++=
      gapFill.expressions.flatMap(IdentifierResolution.collectTemporaryVariablesInExpressionTree)
    val methods = valueColumns.map(c => fillMethods.getOrElse(c.exprId, GapFillMethod.Null))
    // The window function reads the values of the FFILL, BFILL and LINEAR columns around each
    // row, in one pass over each series ordered by the time.
    val neighborColumns = valueColumns.zip(methods).filter {
      case (_, method) => GapFillNeighbors.hasValueFields(method)
    }
    val order = Seq(SortOrder(timeColumn, Ascending))
    val function = GapFillNeighbors(
      timeColumn = timeColumn,
      valueColumns = neighborColumns.map(_._1),
      fillMethods = neighborColumns.map(_._2),
      binWidth = parameters.binWidth,
      alignTo = parameters.alignTo,
      rangeStart = parameters.rangeStart,
      rangeEnd = parameters.rangeEnd,
      maxGap = parameters.maxGap,
      timeZoneId = parameters.timeZoneId)
    val neighbors = Alias(WindowExpression(function,
      WindowSpecDefinition(partitionColumns, order, function.frame)), "neighbors")()
    val window = Window(Seq(neighbors), partitionColumns, order, child)
    val generator = GapFillRows(
      neighbors = neighbors.toAttribute,
      timeColumn = timeColumn,
      valueColumns = valueColumns,
      fillMethods = methods,
      binWidth = parameters.binWidth,
      alignTo = parameters.alignTo,
      rangeStart = parameters.rangeStart,
      rangeEnd = parameters.rangeEnd,
      maxGap = parameters.maxGap,
      outputBinStart = binStart.isDefined,
      outputIsGenerated = isGenerated.isDefined,
      timeZoneId = parameters.timeZoneId)
    // The clause can spell the time column in another letter case. Its new column is built from
    // the input column, as the value columns are, so that it keeps the input name and the
    // optimizer can remove the Project when it changes nothing. Each new column takes its type
    // from the generator, which gives a CONSTANT column the type of its value.
    val inputTimeColumn = child.output.find(_.exprId == timeColumn.exprId).get
    val newColumns = (inputTimeColumn +: valueColumns).zip(generator.elementSchema).map {
      case (column, field) =>
        column.newInstance().withNullability(true).withDataType(field.dataType)
    }
    val generate = Generate(
      generator = generator,
      unrequiredChildIndex = window.output.zipWithIndex.collect {
        case (column, index) if !partitionSet.contains(column) => index
      },
      outer = false,
      qualifier = None,
      generatorOutput = newColumns ++ binStart ++ isGenerated,
      child = window)
    val newColumnFor = AttributeMap((timeColumn +: valueColumns).zip(newColumns))
    // The input can list one column in two letter cases. Each of them keeps its own name.
    val outputColumns = child.output.map { column =>
      newColumnFor.getOrElse(column, column).withName(column.name)
    }
    val project = Project(outputColumns ++ binStart ++ isGenerated, generate)
    // The analyzer copies tags only into a new node without tags, so the tags of GAP FILL, such
    // as the plan id of a Spark Connect DataFrame, are copied here before the tag below.
    project.copyTagsFrom(gapFill)
    // A hidden column such as the right key of a USING join cannot be used above GAP FILL. A
    // metadata column still resolves, so that CheckAnalysis can name it in its error. The tag is
    // set only when the input has a hidden column. Without the tag, the metadata columns follow
    // the input, so they are still right when a later rule replaces a relation of the input.
    if (child.metadataOutput.exists(_.qualifiedAccessOnly)) {
      project.setTagValue(
        Project.hiddenOutputTag, child.metadataOutput.filterNot(_.qualifiedAccessOnly))
    }
    project
  }
}
