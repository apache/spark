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

package org.apache.spark.sql.execution.datasources.v2

import org.apache.spark.internal.LogKeys
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, AttributeSet, Expression, ExpressionSet, PredicateHelper, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.planning.{GroupBasedRowLevelOperation, PhysicalOperation}
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan, ReplaceData}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.REPLACE_DATA
import org.apache.spark.sql.catalyst.util.CharVarcharReadNormalization
import org.apache.spark.sql.connector.expressions.filter.{Predicate => V2Filter}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.RowLevelOperation.Command.MERGE
import org.apache.spark.sql.execution.datasources.DataSourceStrategy
import org.apache.spark.sql.internal.connector.PartitionPredicateField
import org.apache.spark.sql.sources.Filter

/**
 * A rule that builds scans for group-based row-level operations.
 *
 * Note this rule must be run before [[V2ScanRelationPushDown]] as scans for group-based
 * row-level operations must be planned in a special way.
 */
object GroupBasedRowLevelOperationScanPlanning extends Rule[LogicalPlan] with PredicateHelper {

  import DataSourceV2Implicits._

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformDownWithPruning(
      _.containsPattern(REPLACE_DATA)) {
    // push down the filter from the command condition instead of the filter in the rewrite plan,
    // which is negated for data sources that only support replacing groups of data (e.g. files)
    case GroupBasedRowLevelOperation(rd: ReplaceData, cond, _, relation: DataSourceV2Relation) =>
      assert(cond.deterministic, "row-level operation conditions must be deterministic")

      val table = relation.table.asRowLevelOperationTable
      val scanBuilder = table.newScanBuilder(relation.options)
      val partitionPredicateFields = PushDownUtils.getPartitionPredicateSchema(relation)

      val (pushedFilters, evaluatedFilters, postScanFilters) =
        pushFilters(cond, relation.output, scanBuilder, partitionPredicateFields)

      val pushedFiltersStr = if (pushedFilters.isLeft) {
        pushedFilters.swap
          .getOrElse(throw new NoSuchElementException("The left node doesn't have pushedFilters"))
          .mkString(", ")
      } else {
        pushedFilters
          .getOrElse(throw new NoSuchElementException("The right node doesn't have pushedFilters"))
          .mkString(", ")
      }

      val requiredAttrs =
        if (V2Writes.hasNarrowRows(rd)) readAttrs(rd.query, relation) else relation.output
      val (scan, output) = PushDownUtils.pruneColumns(scanBuilder, relation, requiredAttrs, Nil)

      // scalastyle:off line.size.limit
      logInfo(
        log"""
            |Pushing operators to ${MDC(LogKeys.RELATION_NAME, relation.name)}
            |Pushed filters: ${MDC(LogKeys.PUSHED_FILTERS, pushedFiltersStr)}
            |Filters evaluated on data source side: ${MDC(LogKeys.EVALUATED_FILTERS, evaluatedFilters.mkString(", "))}
            |Filters evaluated on Spark side: ${MDC(LogKeys.POST_SCAN_FILTERS, postScanFilters.mkString(", "))}
            |Output: ${MDC(LogKeys.RELATION_OUTPUT, output.mkString(", "))}
           """.stripMargin)
      // scalastyle:on line.size.limit

      rd transformDown {
        // simplify the join condition in MERGE operations by discarding already evaluated filters
        case j @ Join(
            PhysicalOperation(_, _, r: DataSourceV2Relation), _, _, Some(cond), _)
            if rd.operation.command == MERGE && evaluatedFilters.nonEmpty && r.table.eq(table) =>
          j.copy(condition = Some(optimizeMergeJoinCondition(cond, evaluatedFilters, r)))

        // replace DataSourceV2Relation with DataSourceV2ScanRelation for the row operation table
        // there may be multiple read relations for UPDATEs that are rewritten as UNION.
        // The scan takes only filters and the read columns, so reading it again gives no other
        // rows.
        case r: DataSourceV2Relation if r.table eq table =>
          DataSourceV2ScanRelation(r, scan, PushDownUtils.toOutputAttrs(scan.readSchema(), r),
            repeatableRead = true)
      }
  }

  /**
   * Returns the columns of `relation` that the projections and filters directly above each read
   * of the table use, as the rest of the query sees only their output. Only whole columns are
   * pruned, as the query is not rewritten for a pruned nested schema.
   *
   * An UPDATE with a subquery in its condition reads the table twice, once per Union child, and
   * the analyzer gives the second read new expr IDs. Both reads share one scan, so the columns
   * are matched to `relation` by name.
   */
  private def readAttrs(
      plan: LogicalPlan,
      relation: DataSourceV2Relation): Seq[AttributeReference] = {
    def readNames(node: LogicalPlan): Seq[String] = node match {
      case PhysicalOperation(projects, filters, r: DataSourceV2Relation)
          if r.table eq relation.table =>
        val references = AttributeSet((projects ++ filters).flatMap(_.references))
        r.output.filter(references.contains).map(_.name)
      case _ =>
        node.children.flatMap(readNames)
    }
    val names = readNames(plan).toSet
    relation.output.filter(attr => names.contains(attr.name))
  }

  // pushes down the operation condition and returns the following information:
  // - pushed down filters
  // - filter expressions that are fully evaluated on the data source side
  //   (such filters can be discarded and don't have to be evaluated again on the Spark side)
  // - post-scan filter expressions that must be evaluated on the Spark side
  //   (such filters can overlap with pushed down filters, e.g. Parquet row group filtering)
  private def pushFilters(
      cond: Expression,
      tableAttrs: Seq[AttributeReference],
      scanBuilder: ScanBuilder,
      partitionPredicateFields: Option[Seq[PartitionPredicateField]])
  : (Either[Seq[Filter], Seq[V2Filter]], Seq[Expression], Seq[Expression]) = {

    val (filtersWithSubquery, filtersWithoutSubquery) = findTableFilters(cond, tableAttrs)

    val (pushedFilters, postScanFiltersWithoutSubquery) =
      PushDownUtils.pushFilters(scanBuilder, filtersWithoutSubquery, partitionPredicateFields)

    val postScanFilterSetWithoutSubquery = ExpressionSet(postScanFiltersWithoutSubquery)
    val evaluatedFilters = filtersWithoutSubquery.filterNot { filter =>
      postScanFilterSetWithoutSubquery.contains(filter)
    }

    val postScanFilters = postScanFiltersWithoutSubquery ++ filtersWithSubquery

    (pushedFilters, evaluatedFilters, postScanFilters)
  }

  private def findTableFilters(
      cond: Expression,
      tableAttrs: Seq[AttributeReference]): (Seq[Expression], Seq[Expression]) = {
    val tableAttrSet = AttributeSet(tableAttrs)
    val filters = splitConjunctivePredicates(cond).filter(_.references.subsetOf(tableAttrSet))
    val normalizedFilters = DataSourceStrategy.normalizeExprs(filters, tableAttrs)
    normalizedFilters.partition(SubqueryExpression.hasSubquery)
  }

  private def optimizeMergeJoinCondition(
      cond: Expression,
      evaluatedFilters: Seq[Expression],
      relation: DataSourceV2Relation): Expression = {
    val evaluatedFilterSet = ExpressionSet(evaluatedFilters)
    // The connector evaluated the condition on stored values. The join sees the normalized
    // scan output, so compare the two predicates in terms of stored values.
    val onStoredValues = CharVarcharReadNormalization.refNormalizer(
      relation.readNormalization, relation.output)
    val predicates = splitConjunctivePredicates(cond)
    val remainingPredicates = predicates.filterNot { p =>
      evaluatedFilterSet.contains(onStoredValues(p))
    }
    remainingPredicates.reduceLeftOption(And).getOrElse(TrueLiteral)
  }
}
