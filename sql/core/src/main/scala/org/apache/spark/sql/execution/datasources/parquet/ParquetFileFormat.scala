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

package org.apache.spark.sql.execution.datasources.parquet

import java.io.{Closeable, File, FileNotFoundException, IOException}
import java.time.ZoneId
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable
import scala.util.{Failure, Try}

import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, GlobPattern, Path}
import org.apache.hadoop.mapred.FileSplit
import org.apache.hadoop.mapreduce._
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl
import org.apache.parquet.filter2.compat.FilterCompat
import org.apache.parquet.filter2.predicate.{FilterApi, FilterPredicate, Operators}
import org.apache.parquet.format.converter.ParquetMetadataConverter.SKIP_ROW_GROUPS
import org.apache.parquet.hadoop._
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.ColumnOrder.ColumnOrderName.IEEE_754_TOTAL_ORDER
import org.apache.parquet.schema.MessageType

import org.apache.spark.{SparkContext, SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{PATH, SCHEMA}
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.{FileSourceOptions, InternalRow}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.catalyst.parser.LegacyTypeStringParser
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, DateTimeUtils, ObjectTypeEncoding, RebaseDateTime}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.parquet.types.ops.ParquetTypeOps
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.vectorized.{ConstantColumnVector, OffHeapColumnVector, OnHeapColumnVector}
import org.apache.spark.sql.internal.{SessionStateHelper, SQLConf}
import org.apache.spark.sql.internal.SQLConf._
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types._
import org.apache.spark.util.{LexicalThreadLocal, SerializableConfiguration, ThreadUtils, Utils}

class ParquetFileFormat
  extends FileFormat
  with DataSourceRegister
  with SessionStateHelper
  with SupportsArchiveFormat
  with Logging
  with Serializable {

  // Parquet part-files are often extensionless, so read every archive entry.
  override protected def archiveEntryFilter(name: String): Boolean = true

  override def shortName(): String = "parquet"

  override def toString: String = "Parquet"

  override def hashCode(): Int = getClass.hashCode()

  override def equals(other: Any): Boolean = other.isInstanceOf[ParquetFileFormat]

  override def prepareWrite(
      sparkSession: SparkSession,
      job: Job,
      options: Map[String, String],
      dataSchema: StructType): OutputWriterFactory = {
    val sqlConf = getSqlConf(sparkSession)
    val parquetOptions = new ParquetOptions(options, sqlConf)
    ParquetUtils.prepareWrite(sqlConf, job, dataSchema, parquetOptions)
  }

  override def inferSchema(
      sparkSession: SparkSession,
      parameters: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] = {
    ParquetUtils.inferSchema(sparkSession, parameters, files)
  }

  /**
   * Returns whether the reader can return the rows as batch or not.
   */
  override def supportBatch(sparkSession: SparkSession, schema: StructType): Boolean = {
    ParquetUtils.isBatchReadSupportedForSchema(getSqlConf(sparkSession), schema)
  }

  override def vectorTypes(
      requiredSchema: StructType,
      partitionSchema: StructType,
      sqlConf: SQLConf): Option[Seq[String]] = {
    Option(Seq.fill(requiredSchema.fields.length)(
      if (!sqlConf.offHeapColumnVectorEnabled) {
        classOf[OnHeapColumnVector].getName
      } else {
        classOf[OffHeapColumnVector].getName
      }
    ) ++ Seq.fill(partitionSchema.fields.length)(classOf[ConstantColumnVector].getName))
  }

  override def isSplitable(
      sparkSession: SparkSession,
      options: Map[String, String],
      path: Path): Boolean = {
    val parquetOptions = new ParquetOptions(options, getSqlConf(sparkSession))
    if (parquetOptions.archiveFormatEnabled && SupportsArchiveFormat.isArchivePath(path)) {
      return false
    }
    true
  }

  private def setupHadoopConf(
     hadoopConf: Configuration, sqlConf: SQLConf, requiredSchema: StructType): Unit = {
    hadoopConf.set(
      ParquetInputFormat.READ_SUPPORT_CLASS,
      classOf[ParquetReadSupport].getName)
    hadoopConf.set(
      ParquetReadSupport.SPARK_ROW_REQUESTED_SCHEMA,
      requiredSchema.json)
    hadoopConf.set(
      ParquetWriteSupport.SPARK_ROW_SCHEMA,
      requiredSchema.json)
    hadoopConf.set(
      SQLConf.SESSION_LOCAL_TIMEZONE.key,
      sqlConf.sessionLocalTimeZone)
    hadoopConf.setBoolean(
      SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key,
      sqlConf.nestedSchemaPruningEnabled)
    hadoopConf.setBoolean(
      SQLConf.CASE_SENSITIVE.key,
      sqlConf.caseSensitiveAnalysis)

    // Sets flags for `ParquetToSparkSchemaConverter`
    hadoopConf.setBoolean(
      SQLConf.PARQUET_BINARY_AS_STRING.key,
      sqlConf.isParquetBinaryAsString)
    hadoopConf.setBoolean(
      SQLConf.PARQUET_INT96_AS_TIMESTAMP.key,
      sqlConf.isParquetINT96AsTimestamp)
    hadoopConf.setBoolean(
      SQLConf.PARQUET_INFER_TIMESTAMP_NTZ_ENABLED.key,
      sqlConf.parquetInferTimestampNTZEnabled)
    hadoopConf.setBoolean(
      SQLConf.LEGACY_PARQUET_NANOS_AS_LONG.key,
      sqlConf.legacyParquetNanosAsLong)
    hadoopConf.setBoolean(
      SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key,
      sqlConf.timestampNanosTypesEnabled)
    hadoopConf.setBoolean(SQLConf.UUID_TYPE_ENABLED.key, sqlConf.isUuidTypeEnabled)
    hadoopConf.setBoolean(
      SQLConf.PARQUET_READER_RESPECT_UNKNOWN_TYPE_ANNOTATION.key,
      sqlConf.parquetReaderRespectUnknownTypeAnnotation)
    hadoopConf.setBoolean(
      SQLConf.PARQUET_TIME_TYPE_ALLOW_IS_ADJUSTED_TO_UTC_READ.key,
      sqlConf.parquetTimeTypeAllowIsAdjustedToUtcRead)
  }

  /**
   * Build the reader.
   *
   * @note It is required to pass FileFormat.OPTION_RETURNING_BATCH in options, to indicate whether
   *       the reader should return row or columnar output.
   *       If the caller can handle both, pass
   *       FileFormat.OPTION_RETURNING_BATCH ->
   *         supportBatch(sparkSession,
   *           StructType(requiredSchema.fields ++ partitionSchema.fields))
   *       as the option.
   *       It should be set to "true" only if this reader can support it.
   */
  override def buildReaderWithPartitionValues(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    buildParquetReader(
      sparkSession, dataSchema, partitionSchema, requiredSchema, filters, Nil, options, hadoopConf,
      Map.empty)
  }

  /**
   * The conf is read here, the way `supportBatch` reads its own. Subclasses answer false, since one
   * may customize reading through `buildReaderWithPartitionValues`, which a scan with storage
   * filters would bypass.
   */
  override def supportsStorageFilterPushdown(sparkSession: SparkSession): Boolean =
    getSqlConf(sparkSession).parquetStorageFilterPushdownEnabled && isExactlyParquetFileFormat

  /**
   * Whether this is `ParquetFileFormat` itself rather than a subclass, which both storage-filter
   * entry points ask. Private, so overriding one entry point does not opt a subclass in.
   */
  private def isExactlyParquetFileFormat: Boolean = getClass == classOf[ParquetFileFormat]

  override def supportsStorageFilter(expr: Expression): Boolean =
    ParquetStorageFilter.isSupportedStorageFilter(expr)

  /** See `StorageFilterMetrics` for what each of these counts. */
  override def storageFilterMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    StorageFilterMetrics.create(sparkContext)

  override def buildReaderWithStorageFilters(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      storageFilters: Seq[Expression],
      options: Map[String, String],
      hadoopConf: Configuration,
      storageFilterMetrics: Map[String, SQLMetric])
    : Option[PartitionedFile => Iterator[InternalRow]] = {
    // Asked again, since this entry point is reachable without the planner, and `None` sends the
    // caller to the builder a subclass overrides.
    if (!isExactlyParquetFileFormat) {
      None
    } else {
      Some(buildParquetReader(sparkSession, dataSchema, partitionSchema, requiredSchema, filters,
        storageFilters, options, hadoopConf, storageFilterMetrics))
    }
  }

  /** The implementation behind both public entry points above. */
  private def buildParquetReader(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      storageFilters: Seq[Expression],
      options: Map[String, String],
      hadoopConf: Configuration,
      storageFilterMetrics: Map[String, SQLMetric]): PartitionedFile => Iterator[InternalRow] = {
    val sqlConf = getSqlConf(sparkSession)
    setupHadoopConf(hadoopConf, sqlConf, requiredSchema)

    val broadcastedHadoopConf =
      SerializableConfiguration.broadcast(sparkSession.sparkContext, hadoopConf)

    // TODO: if you move this into the closure it reverts to the default values.
    // If true, enable using the custom RecordReader for parquet. This only works for
    // a subset of the types (no complex types).
    val resultSchema = StructType(partitionSchema.fields ++ requiredSchema.fields)
    val enableOffHeapColumnVector = sqlConf.offHeapColumnVectorEnabled
    val enableVectorizedReader: Boolean =
      ParquetUtils.isBatchReadSupportedForSchema(sqlConf, resultSchema)
    val enableRecordFilter: Boolean = sqlConf.parquetRecordFilterEnabled
    val timestampConversion: Boolean = sqlConf.isParquetINT96TimestampConversion
    val capacity = sqlConf.parquetVectorizedReaderBatchSize
    val enableParquetFilterPushDown: Boolean = sqlConf.parquetFilterPushDown
    val pushDownDate = sqlConf.parquetFilterPushDownDate
    val pushDownTimestamp = sqlConf.parquetFilterPushDownTimestamp
    val pushDownDecimal = sqlConf.parquetFilterPushDownDecimal
    val pushDownStringPredicate = sqlConf.parquetFilterPushDownStringPredicate
    val pushDownInFilterThreshold = sqlConf.parquetFilterPushDownInFilterThreshold
    val isCaseSensitive = sqlConf.caseSensitiveAnalysis
    // When shredded-variant predicate pushdown is enabled and `requiredSchema` actually carries a
    // variant-extraction struct produced by PushVariantIntoScan, passing it lets ParquetFilters map
    // logical paths like "v.`0`" to the physical shredded columns for row-group skipping. The
    // `isVariantStruct` check keeps the per-file ParquetFilters construction free of any shredded
    // traversal for the common case of scans with no variant-extraction columns.
    val variantExtractionSchema =
      if (sqlConf.getConf(SQLConf.VARIANT_SHREDDED_PREDICATE_PUSHDOWN_ENABLED) &&
          requiredSchema.existsRecursively(VariantMetadata.isVariantStruct)) {
        Some(requiredSchema)
      } else {
        None
      }
    val parquetOptions = new ParquetOptions(options, sqlConf)
    val datetimeRebaseModeInRead = parquetOptions.datetimeRebaseModeInRead
    val int96RebaseModeInRead = parquetOptions.int96RebaseModeInRead
    val archiveFormatEnabled = parquetOptions.archiveFormatEnabled

    // Late materialization needs the vectorized reader, which is decided again from the live conf
    // here. So a flip after planning leaves the filters out, and the post-scan Filter holds them.
    val storageFilterOpt: Option[ParquetStorageFilter] = if (storageFilters.isEmpty) {
      None
    } else if (!enableVectorizedReader) {
      logInfo(log"Not honoring storage filters for schema " +
        log"${MDC(SCHEMA, resultSchema.catalogString)}: the vectorized Parquet reader is disabled")
      None
    } else {
      Some(ParquetStorageFilter.create(storageFilters, requiredSchema,
        StorageFilterMetrics.fromMap(storageFilterMetrics),
        sqlConf.parquetStorageFilterPushdownMaxSplicedRowGroupBytes))
    }

    // Should always be set by FileSourceScanExec creating this.
    // Check conf before checking option, to allow working around an issue by changing conf.
    val returningBatch = sqlConf.parquetVectorizedReaderEnabled &&
      options.getOrElse(FileFormat.OPTION_RETURNING_BATCH,
        throw new IllegalArgumentException(
          "OPTION_RETURNING_BATCH should always be set for ParquetFileFormat. " +
            s"To workaround this issue, set ${PARQUET_VECTORIZED_READER_ENABLED.key}=false."))
        .equals("true")
    if (returningBatch) {
      // If the passed option said that we are to return batches, we need to also be able to
      // do this based on config and resultSchema.
      assert(supportBatch(sparkSession, resultSchema))
    }

    val readSingleFile: PartitionedFile => Iterator[InternalRow] = (file: PartitionedFile) => {
      assert(file.partitionValues.numFields == partitionSchema.size)

      val split = new FileSplit(file.toPath, file.start, file.length, Array.empty[String])
      val sharedConf = broadcastedHadoopConf.value.value

      // When there are vectorized reads, we can avoid
      // 1. opening the file twice by transfering the SeekableInputStream
      // 2. reading the footer twice by reading all row groups in advance and filter row groups
      //    according to filters that require push down
      val preserveColumnOrders = !enableVectorizedReader && enableRecordFilter &&
        enableParquetFilterPushDown && filters.nonEmpty
      val openedFooter = ParquetFooterReader.openFileAndReadFooter(
        sharedConf, file, enableVectorizedReader, preserveColumnOrders)
      assert(openedFooter.inputStreamOpt.isPresent == enableVectorizedReader)

      // Before transferring the ownership of inputStream to the vectorizedReader,
      // we must take responsibility to close the inputStream if something goes wrong
      // to avoid resource leak.
      val shouldCloseInputStream = new AtomicBoolean(openedFooter.inputStreamOpt.isPresent)
      try {
        val footerFileMetaData = openedFooter.footer.getFileMetaData
        val datetimeRebaseSpec = DataSourceUtils.datetimeRebaseSpec(
          footerFileMetaData.getKeyValueMetaData.get,
          datetimeRebaseModeInRead)
        val int96RebaseSpec = DataSourceUtils.int96RebaseSpec(
          footerFileMetaData.getKeyValueMetaData.get, int96RebaseModeInRead)

        // Try to push down filters when filter push-down is enabled.
        val pushed = if (enableParquetFilterPushDown) {
          val parquetSchema = footerFileMetaData.getSchema
          val parquetFilters = new ParquetFilters(
            parquetSchema,
            pushDownDate,
            pushDownTimestamp,
            pushDownDecimal,
            pushDownStringPredicate,
            pushDownInFilterThreshold,
            isCaseSensitive,
            datetimeRebaseSpec,
            variantExtractionSchema = variantExtractionSchema,
            readSchema = Some(requiredSchema))
          filters
            // Collects all converted Parquet filter predicates. Notice that not all predicates
            // can be converted (`ParquetFilters.createFilter` returns an `Option`). That's why
            // a `flatMap` is used here.
            .flatMap(parquetFilters.createFilter)
            .reduceOption(FilterApi.and)
        } else {
          None
        }

        // PARQUET_INT96_TIMESTAMP_CONVERSION says to apply timezone conversions to int96
        // timestamps *only* if the file was created by something other than "parquet-mr",
        // so check the actual writer here for this file.  We have to do this per-file,
        // as each file in the table may have different writers.
        // Define isCreatedByParquetMr as function to avoid unnecessary parquet footer reads.
        def isCreatedByParquetMr: Boolean =
          footerFileMetaData.getCreatedBy.startsWith("parquet-mr")

        val convertTz =
          if (timestampConversion && !isCreatedByParquetMr) {
            Some(DateTimeUtils.getZoneId(sharedConf.get(SQLConf.SESSION_LOCAL_TIMEZONE.key)))
          } else {
            None
          }

        val attemptId = new TaskAttemptID(new TaskID(new JobID(), TaskType.MAP, 0), 0)
        val hadoopAttemptContext =
          new TaskAttemptContextImpl(broadcastedHadoopConf.value.value, attemptId)

        // Try to push down filters when filter push-down is enabled.
        // Notice: This push-down is RowGroups level, not individual records.
        pushed.foreach {
          ParquetInputFormat.setFilterPredicate(hadoopAttemptContext.getConfiguration, _)
        }
        if (enableVectorizedReader) {
          buildVectorizedIterator(
            hadoopAttemptContext, split, file.partitionValues, partitionSchema, convertTz,
            datetimeRebaseSpec, int96RebaseSpec, enableOffHeapColumnVector, returningBatch,
            capacity, openedFooter, shouldCloseInputStream, storageFilterOpt)
        } else {
          logDebug(s"Falling back to parquet-mr")
          val useRecordFilter = enableRecordFilter && pushed.forall { predicate =>
            ParquetFileFormat.canUseRecordFilter(footerFileMetaData.getSchema, predicate)
          }
          buildRowBasedIterator(
            hadoopAttemptContext, split, file.partitionValues, partitionSchema, convertTz,
            datetimeRebaseSpec, int96RebaseSpec, requiredSchema, pushed, useRecordFilter)
        }
      } finally {
        if (shouldCloseInputStream.get) {
          openedFooter.inputStreamOpt.ifPresent(Utils.closeQuietly)
        }
      }
    }

    def readArchiveFile(file: PartitionedFile): Iterator[InternalRow] =
      readLocalizedEntries(
          file, broadcastedHadoopConf.value.value, "parquet-archive",
          parquetOptions.archivePathFilterPattern) {
        entryFile => readSingleFile(entryFile)
      }

    (file: PartitionedFile) => {
      if (archiveFormatEnabled && SupportsArchiveFormat.isArchivePath(file.toPath)) {
        readArchiveFile(file)
      } else {
        readSingleFile(file)
      }
    }
  }

  // scalastyle:off argcount
  private def buildVectorizedIterator(
      hadoopAttemptContext: TaskAttemptContextImpl,
      split: FileSplit,
      partitionValues: InternalRow,
      partitionSchema: StructType,
      convertTz: Option[ZoneId],
      datetimeRebaseSpec: RebaseDateTime.RebaseSpec,
      int96RebaseSpec: RebaseDateTime.RebaseSpec,
      enableOffHeapColumnVector: Boolean,
      returningBatch: Boolean,
      batchSize: Int,
      openedFooter: OpenedParquetFooter,
      shouldCloseInputStream: AtomicBoolean,
      storageFilter: Option[ParquetStorageFilter]): Iterator[InternalRow] = {
    // scalastyle:on argcount
    assert(openedFooter.inputStreamOpt.isPresent)
    // The storage-filter read path lives in a subclass, so the plain reader carries none of it.
    val vectorizedReader = storageFilter match {
      case None =>
        new VectorizedParquetRecordReader(
          convertTz.orNull,
          datetimeRebaseSpec.mode.toString,
          datetimeRebaseSpec.timeZone,
          int96RebaseSpec.mode.toString,
          int96RebaseSpec.timeZone,
          enableOffHeapColumnVector && TaskContext.get() != null,
          batchSize)
      case Some(filter) =>
        new LateMaterializationParquetRecordReader(
          convertTz.orNull,
          datetimeRebaseSpec.mode.toString,
          datetimeRebaseSpec.timeZone,
          int96RebaseSpec.mode.toString,
          int96RebaseSpec.timeZone,
          enableOffHeapColumnVector && TaskContext.get() != null,
          batchSize,
          filter)
    }
    // SPARK-37089: We cannot register a task completion listener to close this iterator here
    // because downstream exec nodes have already registered their listeners. Since listeners
    // are executed in reverse order of registration, a listener registered here would close the
    // iterator while downstream exec nodes are still running. When off-heap column vectors are
    // enabled, this can cause a use-after-free bug leading to a segfault.
    //
    // Instead, we use FileScanRDD's task completion listener to close this iterator.
    val iter = new RecordReaderIterator(vectorizedReader)
    try {
      vectorizedReader.initialize(
        split, hadoopAttemptContext, Some(openedFooter.inputFile),
        Some(openedFooter.inputStream), Some(openedFooter.footer))
      // The caller don't need to take care of the close of inputStream after calling
      // `initialize` because the ownership of inputStream has been transferred to the
      // vectorizedReader
      shouldCloseInputStream.set(false)
      logDebug(s"Appending $partitionSchema $partitionValues")
      vectorizedReader.initBatch(partitionSchema, partitionValues)
      if (returningBatch) {
        vectorizedReader.enableReturningBatches()
      }

      // UnsafeRowParquetRecordReader appends the columns internally to avoid another copy.
      iter.asInstanceOf[Iterator[InternalRow]]
    } catch {
      case e: Throwable =>
        // SPARK-23457: In case there is an exception in initialization, close the iterator to
        // avoid leaking resources.
        iter.close()
        throw e
    }
  }

  private def buildRowBasedIterator(
      hadoopAttemptContext: TaskAttemptContextImpl,
      split: FileSplit,
      partitionValues: InternalRow,
      partitionSchema: StructType,
      convertTz: Option[ZoneId],
      datetimeRebaseSpec: RebaseDateTime.RebaseSpec,
      int96RebaseSpec: RebaseDateTime.RebaseSpec,
      requiredSchema: StructType,
      pushed: Option[FilterPredicate],
      enableRecordFilter: Boolean): Iterator[InternalRow] with Closeable = {
    // ParquetRecordReader returns InternalRow
    val readSupport = new ParquetReadSupport(
      convertTz,
      enableVectorizedReader = false,
      datetimeRebaseSpec,
      int96RebaseSpec)
    val reader = if (pushed.isDefined && enableRecordFilter) {
      val parquetFilter = FilterCompat.get(pushed.get, null)
      new ParquetRecordReader[InternalRow](readSupport, parquetFilter)
    } else {
      new ParquetRecordReader[InternalRow](readSupport)
    }
    val readerWithRowIndexes = ParquetRowIndexUtil.addRowIndexToRecordReaderIfNeeded(reader,
      requiredSchema)
    val iter = new RecordReaderIterator[InternalRow](readerWithRowIndexes)
    try {
      readerWithRowIndexes.initialize(split, hadoopAttemptContext)

      val fullSchema = toAttributes(requiredSchema) ++ toAttributes(partitionSchema)
      val unsafeProjection = GenerateUnsafeProjection.generate(fullSchema, fullSchema)

      if (partitionSchema.length == 0) {
        // There is no partition columns
        iter.map(unsafeProjection)
      } else {
        val joinedRow = new JoinedRow()
        iter.map(d => unsafeProjection(joinedRow(d, partitionValues)))
      }
    } catch {
      case e: Throwable =>
        // SPARK-23457: In case there is an exception in initialization, close the iterator to
        // avoid leaking resources.
        iter.close()
        throw e
    }
  }

  override def supportDataType(dataType: DataType): Boolean =
    // Types Framework: framework FIRST, original match as fallback.
    ParquetTypeOps(dataType).map(_.supportDataType)
      .getOrElse(supportDataTypeDefault(dataType))

  private def supportDataTypeDefault(dataType: DataType): Boolean = dataType match {
    // GeoSpatial data types in Parquet are limited only to types with supported SRIDs.
    case g: GeometryType => GeometryType.isSridSupported(g.srid)
    case g: GeographyType => GeographyType.isSridSupported(g.srid)

    case _: AtomicType | _: NullType => true

    case StructLike(fields) => fields.forall { f => supportDataType(f.dataType) }

    case ArrayType(elementType, _) => supportDataType(elementType)

    case MapType(keyType, valueType, _) =>
      supportDataType(keyType) && supportDataType(valueType)

    case udt: UserDefinedType[_] => supportDataType(udt.sqlType)

    case _ => false
  }

  override def metadataSchemaFields: Seq[StructField] = {
    super.metadataSchemaFields :+ ParquetFileFormat.ROW_INDEX_FIELD
  }
}

object ParquetFileFormat extends Logging {
  private[sql] def canUseRecordFilter(schema: MessageType, predicate: FilterPredicate): Boolean = {
    def columnCompatible(column: Operators.Column[_]): Boolean = {
      val primitive = schema.getType(column.getColumnPath.toArray: _*).asPrimitiveType()
      primitive.columnOrder().getColumnOrderName != IEEE_754_TOTAL_ORDER
    }

    // Parquet's record filter distinguishes different NaN encodings and orders negative NaNs
    // before finite numbers under IEEE 754 total order. Spark treats all NaNs as equal and last.
    def compatible(filter: FilterPredicate): Boolean = filter match {
      case p: Operators.Eq[_] => p.getValue == null || columnCompatible(p.getColumn)
      case p: Operators.NotEq[_] => p.getValue == null || columnCompatible(p.getColumn)
      case p: Operators.Lt[_] => columnCompatible(p.getColumn)
      case p: Operators.LtEq[_] => columnCompatible(p.getColumn)
      case p: Operators.Gt[_] => columnCompatible(p.getColumn)
      case p: Operators.GtEq[_] => columnCompatible(p.getColumn)
      case p: Operators.SetColumnFilterPredicate[_] => columnCompatible(p.getColumn)
      case p: Operators.Contains[_] => columnCompatible(p.getColumn)
      case p: Operators.UserDefined[_, _] => columnCompatible(p.getColumn)
      case p: Operators.LogicalNotUserDefined[_, _] => compatible(p.getUserDefined)
      case p: Operators.And => compatible(p.getLeft) && compatible(p.getRight)
      case p: Operators.Or => compatible(p.getLeft) && compatible(p.getRight)
      case p: Operators.Not => compatible(p.getPredicate)
      case _ => false
    }

    compatible(predicate)
  }

  val ROW_INDEX = "row_index"

  // A name for a temporary column that holds row indexes computed by the file format reader
  // until they can be placed in the _metadata struct.
  val ROW_INDEX_TEMPORARY_COLUMN_NAME = s"_tmp_metadata_$ROW_INDEX"

  // The field readers can use to access the generated row index column.
  val ROW_INDEX_FIELD = FileSourceGeneratedMetadataStructField(
    ROW_INDEX, ROW_INDEX_TEMPORARY_COLUMN_NAME, LongType, nullable = false)

  private[datasources] case class UuidInferenceSettings(
      uuidTypeEnabled: Boolean,
      caseSensitive: Boolean,
      useFieldId: Boolean)

  private[datasources] def uuidInferenceSettings(conf: SQLConf): UuidInferenceSettings = {
    UuidInferenceSettings(
      conf.isUuidTypeEnabled, conf.caseSensitiveAnalysis, conf.parquetFieldIdReadEnabled)
  }

  // Record the settings used to match and type UUID fields on the driver, before any footer job.
  // A nested table lookup gets its own record, which is not inherited by child threads.
  private object UuidInference extends LexicalThreadLocal[mutable.Set[UuidInferenceSettings]] {
    def bind(settings: mutable.Set[UuidInferenceSettings]): Handle = createHandle(Some(settings))
  }

  private[datasources] def withUuidInferenceSettings[T](
      f: => T): (T, Set[UuidInferenceSettings]) = {
    val settings = mutable.Set.empty[UuidInferenceSettings]
    val result = UuidInference.bind(settings).runWith(f)
    (result, settings.toSet)
  }

  private def recordUuidInferenceSettings(conf: SQLConf): UuidInferenceSettings = {
    val settings = uuidInferenceSettings(conf)
    UuidInference.get().foreach(_ += settings)
    settings
  }

  private[parquet] def readSchema(
      footers: Seq[Footer], sparkSession: SparkSession): Option[StructType] = {

    val sqlConf = SessionStateHelper.getSqlConf(sparkSession)
    val settings = recordUuidInferenceSettings(sqlConf)
    val converter = new ParquetToSparkSchemaConverter(
      sqlConf.isParquetBinaryAsString,
      sqlConf.isParquetINT96AsTimestamp,
      caseSensitive = settings.caseSensitive,
      inferTimestampNTZ = sqlConf.parquetInferTimestampNTZEnabled,
      nanosAsLong = sqlConf.legacyParquetNanosAsLong,
      timestampNanosTypesEnabled = sqlConf.timestampNanosTypesEnabled,
      useFieldId = settings.useFieldId,
      respectUnknownTypeAnnotation =
        sqlConf.parquetReaderRespectUnknownTypeAnnotation,
      timeIsAdjustedToUTC = sqlConf.parquetTimeTypeAllowIsAdjustedToUtcRead,
      uuidTypeEnabled = settings.uuidTypeEnabled)

    val seen = mutable.HashSet[(String, MessageType)]()
    val finalSchemas: Seq[StructType] = footers.flatMap { footer =>
      val metadata = footer.getParquetMetadata.getFileMetaData
      val serializedSchema = metadata.getKeyValueMetaData.get(ParquetReadSupport.SPARK_METADATA_KEY)
      // Equal Spark metadata does not imply equal UUID annotations in the physical schema.
      Option.when(serializedSchema == null || seen.add(serializedSchema -> metadata.getSchema)) {
        readSchemaFromFooter(footer, converter)
      }
    }

    finalSchemas.reduceOption { (left, right) =>
      try left.merge(right) catch { case e: Throwable =>
        throw QueryExecutionErrors.failedToMergeIncompatibleSchemasError(left, right, e)
      }
    }
  }

  /**
   * Reads Parquet footers in multi-threaded manner.
   * If the config "spark.sql.files.ignoreCorruptFiles" is set to true, we will ignore the corrupted
   * files when reading footers.
   * If the config "spark.sql.files.ignoreMissingFiles" is set to true, we will ignore the missing
   * files when reading footers.
   */
  private[parquet] def readParquetFootersInParallel(
      conf: Configuration,
      partFiles: Seq[FileStatus],
      ignoreCorruptFiles: Boolean,
      ignoreMissingFiles: Boolean = false): Seq[Footer] = {
    val archiveEnabled = SQLConf.get.getConf(SQLConf.ARCHIVE_FORMAT_READER_ENABLED)
    // This signature is shared with `SchemaMergeUtils.mergeSchemasInParallel`'s `schemaReader`, so
    // the glob comes from `conf`, which that caller builds with the user options via
    // `newHadoopConfWithOptions`.
    val archivePathFilter = Option(conf.get(FileSourceOptions.ARCHIVE_PATH_FILTER))
      .filter(_.nonEmpty).map(FileSourceOptions.compileArchivePathFilter)
    ThreadUtils.parmap(partFiles, "readingParquetFooters", 8,
        preserveSparkThrowable = true) { currentFile =>
      try {
        // Skips row group information since we only need the schema.
        // ParquetFileReader.readFooter throws RuntimeException, instead of IOException,
        // when it can't read the footer.
        if (archiveEnabled && SupportsArchiveFormat.isArchivePath(currentFile.getPath)) {
          // An archive is atomic under ignoreCorruptFiles: one corrupt entry skips all of it.
          readArchiveFooters(conf, currentFile, archivePathFilter)
        } else {
          Seq(new Footer(currentFile.getPath,
            ParquetFooterReader.readFooter(
              HadoopInputFile.fromStatus(currentFile, conf), SKIP_ROW_GROUPS)))
        }
      } catch {
        case e: Exception if ignoreMissingFiles &&
            ExceptionUtils.getThrowables(e).exists(_.isInstanceOf[FileNotFoundException]) =>
          logWarning(log"Skipped missing file: ${MDC(PATH, currentFile)}", e)
          Seq.empty
        case e: RuntimeException if ignoreCorruptFiles =>
          logWarning(log"Skipped the footer in the corrupted file: ${MDC(PATH, currentFile)}", e)
          Seq.empty
        // A corrupt archive's failure arrives wrapped, not as a bare RuntimeException; a missing
        // file (FileNotFoundException) is excluded since ignoreMissingFiles governs it.
        case e: Exception if ignoreCorruptFiles &&
            archiveEnabled && SupportsArchiveFormat.isArchivePath(currentFile.getPath) && {
              val root = Utils.getRootCause(e)
              root.isInstanceOf[IOException] && !root.isInstanceOf[FileNotFoundException]
            } =>
          logWarning(log"Skipped the footer in the corrupted file: ${MDC(PATH, currentFile)}", e)
          Seq.empty
        case e: Exception =>
          throw QueryExecutionErrors.cannotReadFooterForFileError(currentFile.getPath, e)
      }
    }.flatten
  }

  /** Reads every Parquet entry's footer in one archive. */
  private def readArchiveFooters(
      conf: Configuration,
      archive: FileStatus,
      archivePathFilter: Option[GlobPattern]): Seq[Footer] = {
    val tempDir = Utils.createTempDir(Utils.getLocalDir(SparkEnv.get.conf), "parquet-archive-infer")
    // localizeEntries eagerly opens/copies the first entry, so build it inside the try -- a corrupt
    // archive throws there and the finally must still delete tempDir.
    var entries: Iterator[(String, File)] = Iterator.empty
    try {
      entries = SupportsArchiveFormat.localizeEntries(
        archive.getPath, conf, tempDir, _ => true, archivePathFilter)
      entries.map { case (_, entryFile) =>
        try {
          val status = new FileStatus(entryFile.length(), false, 0, 0, entryFile.lastModified(),
            0, null, null, null, new Path(entryFile.toURI))
          new Footer(archive.getPath,
            ParquetFooterReader.readFooter(HadoopInputFile.fromStatus(status, conf),
              SKIP_ROW_GROUPS))
        } finally entryFile.delete()
      }.toList
    } finally {
      entries match {
        case c: Closeable => c.close()
        case _ =>
      }
      Utils.deleteRecursively(tempDir)
    }
  }

  /**
   * Figures out a merged Parquet schema with a distributed Spark job.
   *
   * Note that locality is not taken into consideration here because:
   *
   *  1. For a single Parquet part-file, in most cases the footer only resides in the last block of
   *     that file.  Thus we only need to retrieve the location of the last block.  However, Hadoop
   *     `FileSystem` only provides API to retrieve locations of all blocks, which can be
   *     potentially expensive.
   *
   *  2. This optimization is mainly useful for S3, where file metadata operations can be pretty
   *     slow.  And basically locality is not available when using S3 (you can't run computation on
   *     S3 nodes).
   */
  def mergeSchemasInParallel(
      parameters: Map[String, String],
      filesToTouch: Seq[FileStatus],
      sparkSession: SparkSession): Option[StructType] = {
    val sqlConf = SessionStateHelper.getSqlConf(sparkSession)
    val assumeBinaryIsString = sqlConf.isParquetBinaryAsString
    val assumeInt96IsTimestamp = sqlConf.isParquetINT96AsTimestamp
    val settings = recordUuidInferenceSettings(sqlConf)
    val inferTimestampNTZ = sqlConf.parquetInferTimestampNTZEnabled
    val nanosAsLong = sqlConf.legacyParquetNanosAsLong
    val timestampNanosTypesEnabled = sqlConf.timestampNanosTypesEnabled
    val respectUnknownTypeAnnotation =
      sqlConf.parquetReaderRespectUnknownTypeAnnotation
    val timeIsAdjustedToUTC = sqlConf.parquetTimeTypeAllowIsAdjustedToUtcRead

    val reader = (files: Seq[FileStatus], conf: Configuration, ignoreCorruptFiles: Boolean,
        ignoreMissingFiles: Boolean) => {
      // Converter used to convert Parquet `MessageType` to Spark SQL `StructType`
      val converter = new ParquetToSparkSchemaConverter(
        assumeBinaryIsString = assumeBinaryIsString,
        assumeInt96IsTimestamp = assumeInt96IsTimestamp,
        caseSensitive = settings.caseSensitive,
        inferTimestampNTZ = inferTimestampNTZ,
        nanosAsLong = nanosAsLong,
        timestampNanosTypesEnabled = timestampNanosTypesEnabled,
        useFieldId = settings.useFieldId,
        respectUnknownTypeAnnotation = respectUnknownTypeAnnotation,
        timeIsAdjustedToUTC = timeIsAdjustedToUTC,
        uuidTypeEnabled = settings.uuidTypeEnabled)

      // readParquetFootersInParallel reads archivePathFilter from the conf (its signature is fixed
      // by SchemaMergeUtils' schemaReader type), so put the option there.
      new FileSourceOptions(CaseInsensitiveMap(parameters)).archivePathFilter.foreach(
        conf.set(FileSourceOptions.ARCHIVE_PATH_FILTER, _))

      readParquetFootersInParallel(conf, files, ignoreCorruptFiles, ignoreMissingFiles)
        .map(ParquetFileFormat.readSchemaFromFooter(_, converter))
    }

    SchemaMergeUtils.mergeSchemasInParallel(sparkSession, parameters, filesToTouch, reader)
  }

  /**
   * Reads Spark SQL schema from a Parquet footer.  If a valid serialized Spark SQL schema string
   * can be found in the file metadata, returns the deserialized [[StructType]], otherwise, returns
   * a [[StructType]] converted from the [[org.apache.parquet.schema.MessageType]] stored in this
   * footer.
   */
  def readSchemaFromFooter(
      footer: Footer, converter: ParquetToSparkSchemaConverter): StructType = {
    val fileMetaData = footer.getParquetMetadata.getFileMetaData
    Option(fileMetaData.getKeyValueMetaData.get(ParquetReadSupport.SPARK_METADATA_KEY))
      .flatMap(deserializeSchemaString)
      .map(converter.reconcileUuidTypes(_, fileMetaData.getSchema))
      .map { schema =>
        // A schema that can't be parsed is ignored, but not a marker for OBJECT types that is
        // wrong: the columns would be STRUCTs, and the names of their fields are not checked.
        try ObjectTypeEncoding.decode(schema) catch {
          case e: AnalysisException =>
            throw QueryExecutionErrors.cannotReadFooterForFileError(footer.getFile, e)
        }
      }
      .getOrElse(converter.convert(fileMetaData.getSchema))
  }

  private def deserializeSchemaString(schemaString: String): Option[StructType] = {
    // Tries to deserialize the schema string as JSON first, then falls back to the case class
    // string parser (data generated by older versions of Spark SQL uses this format).
    Try(DataType.fromJson(schemaString).asInstanceOf[StructType]).recover {
      case _: Throwable =>
        logInfo(
          "Serialized Spark schema in Parquet key-value metadata is not in JSON format, " +
            "falling back to the deprecated DataType.fromCaseClassString parser.")
        LegacyTypeStringParser.parseString(schemaString).asInstanceOf[StructType]
    }.recoverWith {
      case cause: Throwable =>
        logWarning(
          log"Failed to parse and ignored serialized Spark schema in " +
            log"Parquet key-value metadata:\n\t${MDC(SCHEMA, schemaString)}", cause)
        Failure(cause)
    }.toOption
  }
}
