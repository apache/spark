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

package org.apache.spark.sql.connector.catalog

import java.util
import java.util.Locale

import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.join.JoinType
import org.apache.spark.sql.connector.read.{InputPartition, SampleMethod, Scan, ScanBuilder, SupportsPushDownJoin, SupportsPushDownTableSample, SupportsPushDownV2Filters}
import org.apache.spark.sql.connector.read.SupportsPushDownJoin.ColumnWithAlias
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, WriteBuilder}
import org.apache.spark.sql.internal.connector.{InferredFilter, SupportsPushDownCatalystFilters}
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.ArrayImplicits._

/**
 * An in-memory table that supports TABLESAMPLE pushdown (both BERNOULLI and SYSTEM).
 *
 * For SYSTEM sampling, entire splits (InputPartitions) are included or skipped based on
 * a hash of their index and the seed. For BERNOULLI sampling, the pushdown is accepted
 * but rows are not actually filtered (Spark's row-level Sample operator handles it).
 */
class InMemoryTableWithTableSample(
    name: String,
    columns: Array[Column],
    partitioning: Array[Transform],
    properties: util.Map[String, String])
  extends InMemoryBaseTable(name, columns, partitioning, properties) {

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    InMemoryBaseTable.maybeSimulateFailedTableWrite(new CaseInsensitiveStringMap(properties))
    InMemoryBaseTable.maybeSimulateFailedTableWrite(info.options)
    new InMemoryWriterBuilder(info) {
      override def truncate(): WriteBuilder = {
        writer = new TruncateAndAppend(this.info)
        streamingWriter = new StreamingTruncateAndAppend(this.info)
        this
      }
    }
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new InMemoryTableSampleScanBuilder(schema, options)
  }

  class InMemoryTableSampleScanBuilder(
      tableSchema: StructType,
      options: CaseInsensitiveStringMap)
    extends InMemoryScanBuilder(tableSchema, options) with SupportsPushDownTableSample {

    protected var sampleFraction: Double = 1.0
    protected var sampleSeed: Long = 0L
    protected var sampleMethod: SampleMethod = SampleMethod.BERNOULLI
    protected var sampleWithReplacement: Boolean = false
    protected var samplePushed: Boolean = false

    override def pushTableSample(
        lowerBound: Double,
        upperBound: Double,
        withReplacement: Boolean,
        seed: Long): Boolean = {
      this.sampleFraction = upperBound - lowerBound
      this.sampleSeed = seed
      this.sampleMethod = SampleMethod.BERNOULLI
      this.sampleWithReplacement = withReplacement
      this.samplePushed = true
      true
    }

    override def pushTableSample(
        lowerBound: Double,
        upperBound: Double,
        withReplacement: Boolean,
        seed: Long,
        sampleMethod: SampleMethod): Boolean = {
      this.sampleFraction = upperBound - lowerBound
      this.sampleSeed = seed
      this.sampleMethod = sampleMethod
      this.sampleWithReplacement = withReplacement
      this.samplePushed = true
      true
    }

    override def build: Scan = {
      val allPartitions = data.map(_.asInstanceOf[InputPartition]).toImmutableArraySeq
      val filteredPartitions = if (samplePushed && sampleMethod == SampleMethod.SYSTEM) {
        // SYSTEM sampling: include/skip entire splits based on a hash of index + seed, mixed
        // so that the splits of one sample are selected independently of each other.
        allPartitions.zipWithIndex.filter { case (_, idx) =>
          new java.util.SplittableRandom(sampleSeed + idx).nextDouble() < sampleFraction
        }.map(_._1)
      } else {
        allPartitions
      }
      if (samplePushed) {
        new InMemoryBatchScanWithSample(
          filteredPartitions, prunedSchema, tableSchema, options,
          sampleFraction, sampleSeed, sampleMethod, sampleWithReplacement)
      } else {
        InMemoryBatchScan(filteredPartitions, prunedSchema, tableSchema, options)
      }
    }

    protected def hasResultAffectingSample: Boolean = {
      samplePushed && (sampleWithReplacement || sampleFraction < 1.0)
    }

    protected def sampleDescription(side: String): Option[String] = {
      if (samplePushed) {
        val pct = sampleFraction * 100
        val method = sampleMethod.toString.toUpperCase(Locale.ROOT)
        Some(s"$side SAMPLE: $method SAMPLE ($pct)")
      } else {
        None
      }
    }
  }

  private class InMemoryBatchScanWithSample(
      data: Seq[InputPartition],
      readSchema: StructType,
      tableSchema: StructType,
      options: CaseInsensitiveStringMap,
      sampleFraction: Double,
      sampleSeed: Long,
      sampleMethod: SampleMethod,
      sampleWithReplacement: Boolean)
    extends InMemoryBatchScan(data, readSchema, tableSchema, options) {

    override def description(): String = {
      val pct = sampleFraction * 100
      val method = sampleMethod.toString.toUpperCase(Locale.ROOT)
      s"${super.description()} $method SAMPLE ($pct) $sampleWithReplacement SEED($sampleSeed)"
    }
  }
}

/**
 * An in-memory table that supports both TABLESAMPLE pushdown and JOIN pushdown.
 * Used to test join pushdown when a side has a pushed sample.
 */
class InMemoryTableWithJoinAndSample(
    name: String,
    columns: Array[Column],
    partitioning: Array[Transform],
    properties: util.Map[String, String])
  extends InMemoryTableWithTableSample(name, columns, partitioning, properties) {

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new InMemoryJoinAndSampleScanBuilder(schema, options)
  }

  class InMemoryJoinAndSampleScanBuilder(
      tableSchema: StructType,
      options: CaseInsensitiveStringMap)
    extends InMemoryTableSampleScanBuilder(tableSchema, options)
      with SupportsPushDownJoin with SupportsPushDownV2Filters {

    private[catalog] val ownSchema: StructType = tableSchema
    private var pushed: Array[Predicate] = Array.empty
    private var joinedSchema: Option[StructType] = None
    private var joinedSampleDescription: Option[String] = None

    override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
      pushed = predicates
      // Return empty - all predicates accepted (not actually filtered, just cleared
      // so that the join pushdown pattern's Nil filter requirement is satisfied).
      Array.empty
    }

    // Override V1 pushFilters (inherited from InMemoryScanBuilder) to also accept all
    // filters. PushDownUtils.pushFilters matches SupportsPushDownFilters before
    // SupportsPushDownV2Filters, so without this override isnotnull predicates remain
    // as post-scan Filter nodes and block the join pushdown pattern match.
    override def pushFilters(filters: Array[Filter]): Array[Filter] = {
      Array.empty
    }

    override def pushedPredicates(): Array[Predicate] = pushed

    override def isOtherSideCompatibleForJoin(other: SupportsPushDownJoin): Boolean = true

    override def pushDownJoin(
        other: SupportsPushDownJoin,
        joinType: JoinType,
        leftSideRequiredColumnsWithAliases: Array[ColumnWithAlias],
        rightSideRequiredColumnsWithAliases: Array[ColumnWithAlias],
        condition: Predicate): Boolean = {
      val otherScanBuilder = other.asInstanceOf[InMemoryJoinAndSampleScanBuilder]
      if (sampleWithReplacement || otherScanBuilder.sampleWithReplacement) {
        return false
      }

      val otherSchema = otherScanBuilder.ownSchema
      val leftFields = leftSideRequiredColumnsWithAliases.map { col =>
        val name = if (col.alias() != null) col.alias() else col.colName()
        tableSchema(col.colName()).copy(name = name)
      }
      val rightFields = rightSideRequiredColumnsWithAliases.map { col =>
        val name = if (col.alias() != null) col.alias() else col.colName()
        otherSchema(col.colName()).copy(name = name)
      }
      joinedSchema = Some(StructType(leftFields ++ rightFields))
      joinedSampleDescription = Some(
        Seq(sampleDescription("LEFT"), otherScanBuilder.sampleDescription("RIGHT"))
          .flatten
          .mkString(" "))
      true
    }

    override def build: Scan = {
      joinedSchema match {
        case Some(js) =>
          new InMemoryBatchScanWithJoinSample(
            data.map(_.asInstanceOf[InputPartition]).toImmutableArraySeq,
            js, tableSchema, options, joinedSampleDescription.getOrElse(""))
        case None => super.build
      }
    }

    private class InMemoryBatchScanWithJoinSample(
        data: Seq[InputPartition],
        readSchema: StructType,
        tableSchema: StructType,
        options: CaseInsensitiveStringMap,
        sampleDescription: String)
      extends InMemoryBatchScan(data, readSchema, tableSchema, options) {

      override def description(): String = {
        Seq(super.description(), sampleDescription).filter(_.nonEmpty).mkString(" ")
      }
    }
  }
}

/**
 * An in-memory table that supports TABLESAMPLE pushdown and only the original
 * JOIN pushdown API. Used to test a connector rejecting pushed samples from pushDownJoin.
 */
class InMemoryTableWithLegacyJoinAndSample(
    name: String,
    columns: Array[Column],
    partitioning: Array[Transform],
    properties: util.Map[String, String])
  extends InMemoryTableWithTableSample(name, columns, partitioning, properties) {

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new InMemoryLegacyJoinAndSampleScanBuilder(schema, options)
  }

  class InMemoryLegacyJoinAndSampleScanBuilder(
      tableSchema: StructType,
      options: CaseInsensitiveStringMap)
    extends InMemoryTableSampleScanBuilder(tableSchema, options)
      with SupportsPushDownJoin with SupportsPushDownV2Filters {

    private[catalog] val ownSchema: StructType = tableSchema
    private var pushed: Array[Predicate] = Array.empty
    private var joinedSchema: Option[StructType] = None

    override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
      pushed = predicates
      Array.empty
    }

    override def pushFilters(filters: Array[Filter]): Array[Filter] = {
      Array.empty
    }

    override def pushedPredicates(): Array[Predicate] = pushed

    override def isOtherSideCompatibleForJoin(other: SupportsPushDownJoin): Boolean = true

    override def pushDownJoin(
        other: SupportsPushDownJoin,
        joinType: JoinType,
        leftSideRequiredColumnsWithAliases: Array[ColumnWithAlias],
        rightSideRequiredColumnsWithAliases: Array[ColumnWithAlias],
        condition: Predicate): Boolean = {
      val otherScanBuilder = other.asInstanceOf[InMemoryLegacyJoinAndSampleScanBuilder]
      if (hasResultAffectingSample || otherScanBuilder.hasResultAffectingSample) {
        return false
      }

      val otherSchema = otherScanBuilder.ownSchema
      val leftFields = leftSideRequiredColumnsWithAliases.map { col =>
        val name = if (col.alias() != null) col.alias() else col.colName()
        tableSchema(col.colName()).copy(name = name)
      }
      val rightFields = rightSideRequiredColumnsWithAliases.map { col =>
        val name = if (col.alias() != null) col.alias() else col.colName()
        otherSchema(col.colName()).copy(name = name)
      }
      joinedSchema = Some(StructType(leftFields ++ rightFields))
      true
    }

    override def build: Scan = {
      joinedSchema match {
        case Some(js) =>
          InMemoryBatchScan(
            data.map(_.asInstanceOf[InputPartition]).toImmutableArraySeq,
            js, tableSchema, options)
        case None => super.build
      }
    }
  }
}

/**
 * An in-memory table that supports TABLESAMPLE pushdown using only the legacy 4-arg
 * pushTableSample method (does NOT override the 5-arg default). Used to test backward
 * compatibility: BERNOULLI should push down via the default delegation, and SYSTEM
 * should fail because the default returns false for SYSTEM.
 */
class InMemoryTableWithLegacyTableSample(
    name: String,
    columns: Array[Column],
    partitioning: Array[Transform],
    properties: util.Map[String, String])
  extends InMemoryBaseTable(name, columns, partitioning, properties) {

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    InMemoryBaseTable.maybeSimulateFailedTableWrite(new CaseInsensitiveStringMap(properties))
    InMemoryBaseTable.maybeSimulateFailedTableWrite(info.options)
    new InMemoryWriterBuilder(info) {
      override def truncate(): WriteBuilder = {
        writer = new TruncateAndAppend(this.info)
        streamingWriter = new StreamingTruncateAndAppend(this.info)
        this
      }
    }
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new InMemoryLegacySampleScanBuilder(schema, options)
  }

  class InMemoryLegacySampleScanBuilder(
      tableSchema: StructType,
      options: CaseInsensitiveStringMap)
    extends InMemoryScanBuilder(tableSchema, options) with SupportsPushDownTableSample {

    // Only the 4-arg method is overridden; the 5-arg default method is inherited.
    override def pushTableSample(
        lowerBound: Double,
        upperBound: Double,
        withReplacement: Boolean,
        seed: Long): Boolean = true
  }
}

/**
 * Sample table plus inferred Catalyst filters. V1 `SupportsPushDownFilters` cannot
 * mix with `SupportsPushDownCatalystFilters` (`pushedFilters` return types clash),
 * so this wraps the sample builder. The inferred filter SQL is specified by the
 * `inferred-filter` property.
 */
class InMemoryTableWithTableSampleAndInferredFilters(
    name: String,
    columns: Array[Column],
    partitioning: Array[Transform],
    properties: util.Map[String, String])
  extends InMemoryTableWithTableSample(name, columns, partitioning, properties) {

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new SampleAndInferredScanBuilder(new InMemoryTableSampleScanBuilder(schema, options), schema)
  }

  private class SampleAndInferredScanBuilder(
      inner: InMemoryTableSampleScanBuilder,
      tableSchema: StructType)
    extends ScanBuilder
      with SupportsPushDownTableSample
      with SupportsPushDownCatalystFilters {

    private var originalFilters = Seq.empty[Expression]

    override def pushTableSample(
        lowerBound: Double,
        upperBound: Double,
        withReplacement: Boolean,
        seed: Long): Boolean =
      inner.pushTableSample(lowerBound, upperBound, withReplacement, seed)

    override def pushTableSample(
        lowerBound: Double,
        upperBound: Double,
        withReplacement: Boolean,
        seed: Long,
        sampleMethod: SampleMethod): Boolean =
      inner.pushTableSample(lowerBound, upperBound, withReplacement, seed, sampleMethod)

    override def pushFilters(filters: Seq[Expression]): Seq[Expression] = {
      originalFilters = filters
      filters
    }

    override def pushedFilters: Array[Predicate] = Array.empty

    override def inferredFilters: Seq[InferredFilter] =
      InMemoryTableWithTableSampleAndInferredFilters.parseInferred(properties, tableSchema)
        .map(InferredFilter(_, originalFilters))

    override def build(): Scan = inner.build
  }
}

object InMemoryTableWithTableSampleAndInferredFilters {
  val INFERRED_FILTER_PROP: String = "inferred-filter"

  def parseInferred(
      properties: util.Map[String, String],
      tableSchema: StructType): Seq[Expression] = {
    Option(properties.get(INFERRED_FILTER_PROP)).filter(_.nonEmpty).map { sql =>
      CatalystSqlParser.parseExpression(sql).transformUp {
        case u: UnresolvedAttribute =>
          val field = tableSchema(u.name)
          AttributeReference(field.name, field.dataType, field.nullable)()
      }
    }.toSeq
  }
}
