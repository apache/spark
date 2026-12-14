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
package org.apache.spark.sql.execution.datasources.v2.orc

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument
import org.apache.hadoop.mapreduce.{JobID, TaskAttemptID, TaskID, TaskType}
import org.apache.hadoop.mapreduce.lib.input.FileSplit
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl
import org.apache.orc.{OrcConf, OrcFile, Reader, TypeDescription}

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.memory.MemoryMode
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, JoinedRow}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.connector.expressions.aggregate.{
  Aggregation, Count, CountStar, Max, Min
}
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader}
import org.apache.spark.sql.execution.WholeStageCodegenExec
import org.apache.spark.sql.execution.datasources.{AggregatePushDownUtils, PartitionedFile}
import org.apache.spark.sql.execution.datasources.orc.{OrcColumnarBatchReader, OrcDeserializer, OrcFilters, OrcOptions, OrcUtils}
import org.apache.spark.sql.execution.datasources.v2._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.{SerializableConfiguration, Utils}
import org.apache.spark.util.ArrayImplicits._

/**
 * A factory used to create Orc readers.
 *
 * @param sqlConf SQL configuration.
 * @param broadcastedConf Broadcast serializable Hadoop Configuration.
 * @param dataSchema Schema of orc files.
 * @param readDataSchema Required data schema in the batch scan.
 * @param partitionSchema Schema of partitions.
 * @param options Options for parsing ORC files.
 */
case class OrcPartitionReaderFactory(
    sqlConf: SQLConf,
    broadcastedConf: Broadcast[SerializableConfiguration],
    dataSchema: StructType,
    readDataSchema: StructType,
    partitionSchema: StructType,
    filters: Array[Filter],
    aggregation: Option[Aggregation],
    options: OrcOptions,
    memoryMode: MemoryMode) extends FilePartitionReaderFactory {
  private val resultSchema = StructType(readDataSchema.fields ++ partitionSchema.fields)
  private val isCaseSensitive = sqlConf.caseSensitiveAnalysis
  private val capacity = sqlConf.orcVectorizedReaderBatchSize
  private val orcFilterPushDown = sqlConf.orcFilterPushDown

  override def supportColumnarReads(partition: InputPartition): Boolean = {
    sqlConf.orcVectorizedReaderEnabled && sqlConf.wholeStageEnabled &&
      !WholeStageCodegenExec.isTooManyFields(sqlConf, resultSchema) &&
      resultSchema.forall(s => OrcUtils.supportColumnarReads(
        s.dataType, sqlConf.orcVectorizedReaderNestedColumnEnabled))
  }

  private def pushDownPredicates(
      orcSchema: TypeDescription,
      schema: StructType): Option[SearchArgument] = {
    if (orcFilterPushDown && filters.nonEmpty) {
      val fileSchema = OrcUtils.toCatalystSchema(orcSchema)
      OrcFilters.createFilter(fileSchema, filters.toImmutableArraySeq, Some(schema))
    } else {
      None
    }
  }

  override def buildReader(file: PartitionedFile): PartitionReader[InternalRow] = {
    val conf = broadcastedConf.value.value
    if (aggregation.nonEmpty) {
      return buildReaderWithAggregates(file, conf)
    }
    buildReader(file, conf, readDataSchema, applyFilters = true)
  }

  private def buildReader(
      file: PartitionedFile,
      conf: Configuration,
      schema: StructType,
      applyFilters: Boolean): PartitionReader[InternalRow] = {
    val filePath = file.toPath

    val (orcSchemaReader, readerOptions) = createORCReader(filePath, conf)
    val orcSchema = Utils.tryWithResource(orcSchemaReader)(_.getSchema)
    val resultedColPruneInfo = OrcUtils.requestedColumnIds(
      isCaseSensitive, dataSchema, schema, orcSchema, conf)

    if (resultedColPruneInfo.isEmpty) {
      new EmptyPartitionReader[InternalRow]
    } else {
      val (requestedColIds, canPruneCols) = resultedColPruneInfo.get
      val schemaWithPartition = StructType(schema.fields ++ partitionSchema.fields)
      OrcUtils.orcResultSchemaString(
        canPruneCols, dataSchema, schemaWithPartition, partitionSchema, conf)
      assert(requestedColIds.length == schema.length,
        "[BUG] requested column IDs do not match required schema")

      val taskConf = new Configuration(conf)

      val fileSplit = new FileSplit(filePath, file.start, file.length, Array.empty)

      val searchArgument = if (applyFilters) pushDownPredicates(orcSchema, schema) else None
      val orcRecordReader = OrcUtils.createOrcMapreduceRecordReader(
        filePath, taskConf, fileSplit, readerOptions, searchArgument)

      val deserializer = new OrcDeserializer(schema, requestedColIds)
      val fileReader = new PartitionReader[InternalRow] {
        override def next(): Boolean = orcRecordReader.nextKeyValue()

        override def get(): InternalRow = deserializer.deserialize(orcRecordReader.getCurrentValue)

        override def close(): Unit = orcRecordReader.close()
      }

      new PartitionReaderWithPartitionValues(fileReader, schema,
        partitionSchema, file.partitionValues)
    }
  }

  override def buildColumnarReader(file: PartitionedFile): PartitionReader[ColumnarBatch] = {
    val conf = broadcastedConf.value.value
    if (aggregation.nonEmpty) {
      return buildColumnarReaderWithAggregates(file, conf)
    }
    val filePath = file.toPath
    val (reader, readerOptions) = createORCReader(filePath, conf)
    val orcSchema = Utils.tryWithResource(reader)(_.getSchema)
    val resultedColPruneInfo = OrcUtils.requestedColumnIds(
      isCaseSensitive, dataSchema, readDataSchema, orcSchema, conf)

    if (resultedColPruneInfo.isEmpty) {
      new EmptyPartitionReader
    } else {
      val (requestedDataColIds, canPruneCols) = resultedColPruneInfo.get
      val resultSchemaString = OrcUtils.orcResultSchemaString(canPruneCols,
        dataSchema, resultSchema, partitionSchema, conf)
      val requestedColIds = requestedDataColIds ++ Array.fill(partitionSchema.length)(-1)
      assert(requestedColIds.length == resultSchema.length,
        "[BUG] requested column IDs do not match required schema")
      val taskConf = new Configuration(conf)

      val fileSplit = new FileSplit(filePath, file.start, file.length, Array.empty)
      val attemptId = new TaskAttemptID(new TaskID(new JobID(), TaskType.MAP, 0), 0)
      val taskAttemptContext = new TaskAttemptContextImpl(taskConf, attemptId)

      val batchReader = new OrcColumnarBatchReader(capacity, memoryMode)
      batchReader.initialize(fileSplit, taskAttemptContext, readerOptions.getOrcTail,
        pushDownPredicates(orcSchema, readDataSchema).orNull)
      val requestedPartitionColIds =
        Array.fill(readDataSchema.length)(-1) ++ Range(0, partitionSchema.length)

      batchReader.initBatch(
        TypeDescription.fromString(resultSchemaString),
        resultSchema.fields,
        requestedColIds,
        requestedPartitionColIds,
        file.partitionValues)
      new PartitionRecordReader(batchReader)
    }
  }

  private def createORCReader(
      filePath: Path,
      conf: Configuration): (Reader, OrcFile.ReaderOptions) = {
    OrcConf.IS_SCHEMA_EVOLUTION_CASE_SENSITIVE.setBoolean(conf, isCaseSensitive)

    val fs = filePath.getFileSystem(conf)
    val readerOptions = OrcFile.readerOptions(conf).filesystem(fs)
    (OrcFile.createReader(filePath, readerOptions), readerOptions)
  }

  /**
   * Build reader with aggregate push down.
   */
  private def buildReaderWithAggregates(
      file: PartitionedFile,
      conf: Configuration): PartitionReader[InternalRow] = {
    new PartitionReader[InternalRow] {
      private var hasNext = true
      private lazy val row: InternalRow = createAggRow(file, conf)

      override def next(): Boolean = hasNext

      override def get(): InternalRow = {
        hasNext = false
        row
      }

      override def close(): Unit = {}
    }
  }

  /**
   * Build columnar reader with aggregate push down.
   */
  private def buildColumnarReaderWithAggregates(
      file: PartitionedFile,
      conf: Configuration): PartitionReader[ColumnarBatch] = {
    new PartitionReader[ColumnarBatch] {
      private var hasNext = true
      private lazy val batch: ColumnarBatch = {
        AggregatePushDownUtils.convertAggregatesRowToBatch(
          createAggRow(file, conf), readDataSchema, offHeap = false)
      }

      override def next(): Boolean = hasNext

      override def get(): ColumnarBatch = {
        hasNext = false
        batch
      }

      override def close(): Unit = {}
    }
  }

  /**
   * Partial aggregates for one file, from the footer statistics when they can
   * answer the aggregation, and by scanning the file otherwise (see
   * [[OrcUtils.createAggInternalRowFromFooter]]).
   */
  private def createAggRow(file: PartitionedFile, conf: Configuration): InternalRow = {
    val filePath = file.toPath
    val agg = aggregation.get
    Utils.tryWithResource(createORCReader(filePath, conf)._1) { reader =>
      OrcUtils.createAggInternalRowFromFooter(
        reader, filePath.toString, dataSchema, partitionSchema, agg,
        readDataSchema, file.partitionValues)
    }.getOrElse(computeAggregatesByScanning(file, conf, agg))
  }

  /**
   * Compute the pushed partial aggregates by reading only the columns they need.
   * Aggregate push-down is only offered without data filters and files are not
   * split when it is used, so scanning every row of the file is correct.
   */
  private def computeAggregatesByScanning(
      file: PartitionedFile,
      conf: Configuration,
      agg: Aggregation): InternalRow = {
    val partitionNames = partitionSchema.fields.map(_.name).toSet
    val neededColumnNames = agg.aggregateExpressions.flatMap {
      case max: Max => V2ColumnUtils.extractV2Column(max.column)
      case min: Min => V2ColumnUtils.extractV2Column(min.column)
      case count: Count => V2ColumnUtils.extractV2Column(count.column)
      case _ => None
    }.filterNot(partitionNames.contains).distinct
    val neededFields = neededColumnNames.map { columnName =>
      val index = dataSchema.getFieldIndex(columnName).getOrElse {
        throw new IllegalArgumentException(s"Column $columnName not found in $dataSchema")
      }
      dataSchema.fields(index)
    }
    val neededSchema = StructType(neededFields.toImmutableArraySeq)
    val neededIndex = neededColumnNames.zipWithIndex.toMap
    val schemaWithoutGroupBy =
      AggregatePushDownUtils.getSchemaWithoutGroupingExpression(readDataSchema, agg)
    val orderings = schemaWithoutGroupBy.fields.map { f =>
      TypeUtils.getInterpretedOrdering(f.dataType)
    }

    val values = Array.fill[Any](agg.aggregateExpressions.length)(null)
    agg.aggregateExpressions.zipWithIndex.foreach {
      case (_: Count, i) => values(i) = 0L
      case (_: CountStar, i) => values(i) = 0L
      case _ =>
    }
    var rowCount = 0L
    // Note: do not copy this factory here. It is deserialized on executors with a
    // SQLConf whose reader is null, and copy would re-derive fields from it.
    val reader = buildReader(
      file, conf, neededSchema, applyFilters = false)
    try {
      while (reader.next()) {
        val row = reader.get()
        rowCount += 1
        agg.aggregateExpressions.zipWithIndex.foreach {
          case (max: Max, i) =>
            val columnName = V2ColumnUtils.extractV2Column(max.column).get
            val index = neededIndex(columnName)
            if (!row.isNullAt(index)) {
              val value = row.get(index, neededSchema.fields(index).dataType)
              if (values(i) == null || orderings(i).gt(value, values(i))) {
                values(i) = value
              }
            }
          case (min: Min, i) =>
            val columnName = V2ColumnUtils.extractV2Column(min.column).get
            val index = neededIndex(columnName)
            if (!row.isNullAt(index)) {
              val value = row.get(index, neededSchema.fields(index).dataType)
              if (values(i) == null || orderings(i).lt(value, values(i))) {
                values(i) = value
              }
            }
          case (count: Count, i) =>
            val columnName = V2ColumnUtils.extractV2Column(count.column).get
            if (!partitionNames.contains(columnName)) {
              val index = neededIndex(columnName)
              if (!row.isNullAt(index)) {
                values(i) = values(i).asInstanceOf[Long] + 1L
              }
            }
          case _ =>
        }
      }
    } finally {
      reader.close()
    }
    agg.aggregateExpressions.zipWithIndex.foreach {
      case (count: Count, i) =>
        val columnName = V2ColumnUtils.extractV2Column(count.column).get
        if (partitionNames.contains(columnName)) {
          values(i) = rowCount
        }
      case (_: CountStar, i) => values(i) = rowCount
      case _ =>
    }
    val resultRow = new GenericInternalRow(values)
    if (agg.groupByExpressions.nonEmpty) {
      val reOrderedPartitionValues = AggregatePushDownUtils.reOrderPartitionCol(
        partitionSchema, agg, file.partitionValues)
      new JoinedRow(reOrderedPartitionValues, resultRow)
    } else {
      resultRow
    }
  }
}
