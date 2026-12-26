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

import org.apache.spark.sql.catalyst.analysis.{MultiInstanceRelation, NormalizeableRelation}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{AttributeMap, AttributeReference, AttributeSet, FileSourceMetadataAttribute}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.logical.{ExposesMetadataColumns, ExposesPruningColumns, LeafNode, LogicalPlan, Statistics, StreamSourceAwareLogicalPlan}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.{truncatedString, CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.connector.read.streaming.SparkDataStream
import org.apache.spark.sql.sources.BaseRelation

/**
 * Used to link a [[BaseRelation]] in to a logical query plan.
 *
 * This class is widely used for pattern matching. We encourage developers to avoid using the
 * default pattern if possible (except all parameters are needed). We provide convenient pattern
 * objects to help avoiding the default pattern.
 *
 * Here's the list of pattern objects:
 * - [[LogicalRelationWithTable]]
 */
case class LogicalRelation(
    relation: BaseRelation,
    output: Seq[AttributeReference],
    catalogTable: Option[CatalogTable],
    override val isStreaming: Boolean,
    @transient stream: Option[SparkDataStream],
    // The read-side CHAR/VARCHAR mode of a scan that normalizes the values it returns, a file scan
    // or the scan of a legacy source. It is part of the plan, so plans that normalize differently
    // are not the same plan, and it is shown in the plan as there is no projection above the scan.
    charVarcharReadMode: Option[CharVarcharReadMode])
  extends LeafNode
  with StreamSourceAwareLogicalPlan
  with MultiInstanceRelation
  with ExposesMetadataColumns
  with ExposesPruningColumns
  with NormalizeableRelation {

  // The partition columns, the bucket columns, by which `FileSourceStrategy` prunes buckets, and
  // the file metadata columns that the plan reads.
  override def pruningAttributes: AttributeSet = relation match {
    case fs: HadoopFsRelation =>
      val bucketColumns = fs.bucketSpec.map(_.bucketColumnNames).getOrElse(Nil)
      AttributeSet(output.filter { a =>
        fs.partitionSchema.names.contains(a.name) || bucketColumns.contains(a.name) ||
          FileSourceMetadataAttribute.isValid(a.metadata)
      })
    case _ => AttributeSet.empty
  }

  // Only care about relation when canonicalizing.
  override def doCanonicalize(): LogicalPlan = copy(
    output = output.map(QueryPlan.normalizeExpressions(_, output)),
    catalogTable = None)

  override def computeStats(): Statistics = {
    val stats = catalogTable
      .flatMap(_.stats.map(_.toPlanStats(output, conf.cboEnabled || conf.planStatsEnabled)))
      .getOrElse(Statistics(sizeInBytes = relation.sizeInBytes))
    // The scan returns padded values, as the projection above the relation did.
    if (charVarcharReadMode.isEmpty) stats else EstimationUtils.padCharColumnStats(stats, output)
  }

  /** Used to lookup original attribute capitalization */
  val attributeMap: AttributeMap[AttributeReference] = AttributeMap(output.map(o => (o, o)))

  /**
   * Returns a new instance of this LogicalRelation. According to the semantics of
   * MultiInstanceRelation, this method returns a copy of this object with
   * unique expression ids. We respect the `expectedOutputAttributes` and create
   * new instances of attributes in it.
   */
  override def newInstance(): LogicalRelation = {
    this.copy(output = output.map(_.newInstance()))
  }

  override def refresh(): Unit = relation match {
    case fs: HadoopFsRelation => fs.location.refresh()
    case _ =>  // Do nothing.
  }

  override def simpleString(maxFields: Int): String = {
    s"Relation ${catalogTable.map(_.identifier.unquotedString).getOrElse("")}" +
      s"[${truncatedString(output, ",", maxFields)}] $relation" +
      charVarcharReadMode.fold("")(mode => s" ReadMode: $mode")
  }

  override lazy val metadataOutput: Seq[AttributeReference] = relation match {
    case relation: HadoopFsRelation =>
      metadataOutputWithOutConflicts(Seq(relation.fileFormat.createFileMetadataCol()))
    case _ => Nil
  }

  override def withMetadataColumns(): LogicalRelation = {
    val newMetadata = metadataOutput.filterNot(outputSet.contains)
    if (newMetadata.nonEmpty) {
      val newRelation = this.copy(output = output ++ newMetadata)
      newRelation.copyTagsFrom(this)
      newRelation
    } else {
      this
    }
  }

  /**
   * Returns this relation with the partition columns of its [[HadoopFsRelation]] read as
   * nullable, see spark.sql.fileSource.read.partitionColumnsAsNullable.
   */
  def withNullablePartitionColumns: LogicalRelation = relation match {
    case fsRelation: HadoopFsRelation if fsRelation.partitionSchema.exists(!_.nullable) =>
      val partitionSchema = fsRelation.partitionSchema
      val resolver = conf.resolver
      copy(
        relation = fsRelation.copy(partitionSchema = partitionSchema.asNullable)(
          fsRelation.sparkSession),
        output = output.map { a =>
          if (partitionSchema.exists(f => resolver(f.name, a.name))) {
            a.withNullability(true)
          } else {
            a
          }
        })
    case _ => this
  }

  override def withStream(stream: SparkDataStream): LogicalRelation = copy(stream = Some(stream))

  override def getStream: Option[SparkDataStream] = stream

  /**
   * Minimally normalizes this [[LogicalRelation]] to make it comparable in [[NormalizePlan]].
   */
  override def normalize(): LogicalPlan = {
    copy(catalogTable = catalogTable.map(CatalogTable.normalize))
  }
}

object LogicalRelation {
  def apply(relation: BaseRelation, isStreaming: Boolean = false): LogicalRelation = {
    // The v1 source may return schema containing char/varchar type. We replace char/varchar
    // with "annotated" string type here as the query engine doesn't support char/varchar yet.
    val schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(relation.schema)
    LogicalRelation(relation, toAttributes(schema), None, isStreaming, None, None)
  }

  def apply(relation: BaseRelation, table: CatalogTable): LogicalRelation = {
    // The v1 source may return schema containing char/varchar type. We replace char/varchar
    // with "annotated" string type here as the query engine doesn't support char/varchar yet.
    val schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(relation.schema)
    LogicalRelation(relation, toAttributes(schema), Some(table), false, None, None)
  }
}

/**
 * Extract the [[BaseRelation]] and [[CatalogTable]] from [[LogicalRelation]]. You can also
 * retrieve the instance of LogicalRelation like following:
 *
 * case l @ LogicalRelationWithTable(relation, catalogTable) => ...
 */
object LogicalRelationWithTable {
  def unapply(plan: LogicalRelation): Option[(BaseRelation, Option[CatalogTable])] = {
    Some(plan.relation, plan.catalogTable)
  }
}
