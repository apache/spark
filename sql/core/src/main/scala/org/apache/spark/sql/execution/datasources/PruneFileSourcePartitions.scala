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

import org.apache.spark.sql.catalyst.catalog.CatalogStatistics
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LeafNode, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.FilterEstimation
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.CharVarcharReadNormalization

/**
 * Prune the partitions of file source based table using partition filters. Currently, this rule
 * is applied to [[HadoopFsRelation]] with [[CatalogFileIndex]].
 *
 * For [[HadoopFsRelation]], the location will be replaced by pruned file index, and corresponding
 * statistics will be updated. And the partition filters will be kept in the filters of returned
 * logical plan.
 */
private[sql] object PruneFileSourcePartitions extends Rule[LogicalPlan] {

  private def rebuildPhysicalOperation(
      projects: Seq[NamedExpression],
      filters: Seq[Expression],
      relation: LeafNode): Project = {
    val withFilter = if (filters.nonEmpty) {
      val filterExpression = filters.reduceLeft(And)
      Filter(filterExpression, relation)
    } else {
      relation
    }
    Project(projects, withFilter)
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan transformDown {
    case op @ PhysicalOperation(projects, filters,
        logicalRelation @ LogicalRelationWithTable(
          fsRelation @
            HadoopFsRelation(
            catalogFileIndex: CatalogFileIndex,
            partitionSchema,
            _,
            _,
            _,
            _),
          _)
        )
        if filters.nonEmpty && fsRelation.partitionSchema.nonEmpty =>
      // Like FileSourceStrategy, a filter on a normalized column prunes through its normalized
      // value.
      val relationNormalization = CharVarcharReadNormalization.ofRelation(
        logicalRelation.charVarcharReadMode, logicalRelation.output)
      val normalizedOutput = AttributeSet(
        CharVarcharReadNormalization.normalizedAttributes(
          relationNormalization, logicalRelation.output))
      val normalizeRefs = CharVarcharReadNormalization.refNormalizer(
        relationNormalization, logicalRelation.output)
      val normalizedFilters = DataSourceStrategy.normalizeExprs(
        filters.filter { f =>
          f.deterministic &&
            // The tasks read files, not the driver that prunes partitions.
            !LoadFileContent.readsFile(f) &&
            !SubqueryExpression.hasSubquery(f) &&
            // Python UDFs might exist because this rule is applied before ``ExtractPythonUDFs``.
            !f.exists(_.isInstanceOf[PythonUDF])
        }.map { f =>
          if (f.references.exists(normalizedOutput.contains)) {
            normalizeRefs(f)
          } else {
            f
          }
        },
        logicalRelation.output)
      // External UDFs might exist because this rule is applied before ``PlanExternalUDFs``.
      // Check for them in the extracted filters, so that `(p = 1 AND ext(a) = 1) OR p = 2` still
      // prunes by `p = 1 OR p = 2`. Filters with Python UDFs keep the check on the whole filter
      // above, as before, so the driver does not evaluate the rest of their partition part either.
      // A UDF over partition columns only, as in `(p = 1 AND ext(p) = 1) OR p = 2`, stays in what
      // is extracted, so that filter prunes nothing.
      val partitionKeyFilters = DataSourceUtils
        .getPartitionFiltersAndDataFilters(partitionSchema, normalizedFilters)._1
        .filterNot(DataSourceUtils.containsWorkerUDF)

      if (partitionKeyFilters.nonEmpty) {
        val prunedFileIndex = catalogFileIndex.filterPartitions(partitionKeyFilters)
        val prunedFsRelation =
          fsRelation.copy(location = prunedFileIndex)(fsRelation.sparkSession)
        // Change table stats based on the sizeInBytes of pruned files
        val filteredStats =
          FilterEstimation(Filter(partitionKeyFilters.reduce(And), logicalRelation)).estimate
        val colStats = filteredStats.map(_.attributeStats.map { case (attr, colStat) =>
          (attr.name, colStat.toCatalogColumnStat(attr.name, attr.dataType))
        })
        val withStats = logicalRelation.catalogTable.map(_.copy(
          stats = Some(CatalogStatistics(
            sizeInBytes = BigInt(prunedFileIndex.sizeInBytes),
            rowCount = filteredStats.flatMap(_.rowCount),
            colStats = colStats.getOrElse(Map.empty)))))
        val prunedLogicalRelation = logicalRelation.copy(
          relation = prunedFsRelation, catalogTable = withStats)
        // Keep partition-pruning predicates so that they are visible in physical planning
        rebuildPhysicalOperation(projects, filters, prunedLogicalRelation)
      } else {
        op
      }
  }
}
