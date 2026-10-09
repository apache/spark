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

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs._
import org.apache.hadoop.io.compress.{CompressionCodecFactory, SplittableCompressionCodec}
import org.apache.hadoop.mapreduce.Job

import org.apache.spark.SparkContext
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{FileSourceOptions, InternalRow}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.CompressionCodecs
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.{SessionStateHelper, SQLConf}
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types._


/**
 * Used to read and write data stored in files to/from the [[InternalRow]] format.
 */
trait FileFormat {
  /**
   * When possible, this method should return the schema of the given `files`.  When the format
   * does not support inference, or no valid files are given should return None.  In these cases
   * Spark will require that user specify the schema manually.
   */
  def inferSchema(
      sparkSession: SparkSession,
      options: Map[String, String],
      files: Seq[FileStatus]): Option[StructType]

  /**
   * Prepares a write job and returns an [[OutputWriterFactory]].  Client side job preparation can
   * be put here.  For example, user defined output committer can be configured here
   * by setting the output committer class in the conf of spark.sql.sources.outputCommitterClass.
   */
  def prepareWrite(
      sparkSession: SparkSession,
      job: Job,
      options: Map[String, String],
      dataSchema: StructType): OutputWriterFactory

  /**
   * Returns whether this format supports returning columnar batch or not.
   * If columnar batch output is requested, users shall supply
   * FileFormat.OPTION_RETURNING_BATCH -> true
   * in relation options when calling buildReaderWithPartitionValues.
   * This should only be passed as true if it can actually be supported.
   * For ParquetFileFormat and OrcFileFormat, passing this option is required.
   *
   * TODO: we should just have different traits for the different formats.
   */
  def supportBatch(sparkSession: SparkSession, dataSchema: StructType): Boolean = {
    false
  }

  /**
   * Returns concrete column vector class names for each column to be used in a columnar batch
   * if this format supports returning columnar batch.
   */
  def vectorTypes(
      requiredSchema: StructType,
      partitionSchema: StructType,
      sqlConf: SQLConf): Option[Seq[String]] = {
    None
  }

  /**
   * Returns whether a file with `path` could be split or not.
   */
  def isSplitable(
      sparkSession: SparkSession,
      options: Map[String, String],
      path: Path): Boolean = {
    false
  }

  /**
   * Returns a function that can be used to read a single file in as an Iterator of InternalRow.
   *
   * @param dataSchema The global data schema. It can be either specified by the user, or
   *                   reconciled/merged from all underlying data files. If any partition columns
   *                   are contained in the files, they are preserved in this schema.
   * @param partitionSchema The schema of the partition column row that will be present in each
   *                        PartitionedFile. These columns should be appended to the rows that
   *                        are produced by the iterator.
   * @param requiredSchema The schema of the data that should be output for each row.  This may be a
   *                       subset of the columns that are present in the file if column pruning has
   *                       occurred.
   * @param filters A set of filters than can optionally be used to reduce the number of rows output
   * @param options A set of string -> string configuration options.
   * @return
   */
  protected def buildReader(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    throw QueryExecutionErrors.buildReaderUnsupportedForFileFormatError(this.toString)
  }

  /**
   * Exactly the same as [[buildReader]] except that the reader function returned by this method
   * appends partition values to [[InternalRow]]s produced by the reader function [[buildReader]]
   * returns.
   */
  def buildReaderWithPartitionValues(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    val dataReader = buildReader(
      sparkSession, dataSchema, partitionSchema, requiredSchema, filters, options, hadoopConf)

    new (PartitionedFile => Iterator[InternalRow]) with Serializable {
      private val fullSchema = toAttributes(requiredSchema) ++ toAttributes(partitionSchema)

      // Using lazy val to avoid serialization
      private lazy val appendPartitionColumns =
        GenerateUnsafeProjection.generate(fullSchema, fullSchema)

      override def apply(file: PartitionedFile): Iterator[InternalRow] = {
        // Using local val to avoid per-row lazy val check (pre-mature optimization?...)
        val converter = appendPartitionColumns

        // Note that we have to apply the converter even though `file.partitionValues` is empty.
        // This is because the converter is also responsible for converting safe `InternalRow`s into
        // `UnsafeRow`s.
        if (partitionSchema.isEmpty) {
          dataReader(file).map { dataRow =>
            converter(dataRow)
          }
        } else {
          val joinedRow = new JoinedRow()
          dataReader(file).map { dataRow =>
            converter(joinedRow(dataRow, file.partitionValues))
          }
        }
      }
    }
  }

  /**
   * Like [[buildReaderWithPartitionValues]] but additionally accepts a sequence of storage filters:
   * Catalyst expressions that the storage layer may evaluate to prune the IO of the columns they do
   * not reference, by reading and evaluating the ones they do first (e.g. late materialization with
   * a runtime bloom filter).
   *
   * Honoring them is optional, here and in a reader that does implement them, because the planner
   * leaves every one of them in the post-scan `Filter` as well, so ignoring one is a missed
   * optimization rather than a wrong answer.
   *
   * The `Filter` can skip them on the rows the reader says it has checked. The planner asks for
   * that only where the scan returns columnar batches. `requiredSchema` then ends with a nullable
   * boolean column named [[FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME]], which is not a column
   * of the relation, and the `Filter` evaluates each storage filter as `IF(checked, true, filter)`.
   *  - True says every storage filter was evaluated on the row and kept it.
   *  - False or null says the row was not checked, and the `Filter` decides it as if the column
   *    were not there. So a reader that does not know the column, and reads it as missing from
   *    the file, is still right.
   * A reader that marks rows writes the column itself rather than decoding it from the file. A file
   * holding a column of that name is not supported, see
   * [[FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME]]. The column is in the `requiredSchema` of the
   * ordinary reader too, the one the caller builds when this returns `None`, so that reader has to
   * read it as missing or mark it as well.
   *
   * Being optional is also an obligation. A storage filter is evaluated out of the plan's order,
   * without the conjuncts that precede it, so it can raise an error on a row those conjuncts would
   * have rejected, which is an error a plain scan never raises. A reader must not fail the query
   * for that. It gives the filter up for as much of the read as it needs to and lets the post-scan
   * `Filter` decide, in its own order.
   *
   * A format that does not apply storage filters returns `None`, which is the default, and the
   * caller then builds an ordinary reader. Returning an `Option` rather than delegating from here
   * is what keeps the two builders from being able to call each other.
   *
   * Scalar subqueries inside `storageFilters` are expected to have been materialized before this
   * method is called, so that the returned reader can be safely serialized to executors.
   *
   * They also arrive bound to `requiredSchema`, as `BoundReference`s over the row a reader
   * assembles from it, so that the reader evaluates one per row without resolving anything by name.
   * `supportsStorageFilter` is asked about the unbound expression instead, where the names and the
   * metadata are still there, so that is where a format decides what it can evaluate.
   *
   * `storageFilterMetrics` is the SQL metrics the reader updates during execution, keyed the way
   * this format's own `storageFilterMetrics` created them, since that is where a scan gets them. A
   * format is free to ignore them, and free to require its own, so a caller that passes anything
   * else is a caller of the wrong format. The scan is expected to expose them via its `metrics`
   * field so they show up in the SQL UI.
   */
  def buildReaderWithStorageFilters(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      storageFilters: Seq[Expression],
      options: Map[String, String],
      hadoopConf: Configuration,
      storageFilterMetrics: Map[String, SQLMetric]
    ): Option[PartitionedFile => Iterator[InternalRow]] = None

  /**
   * Whether this format applies storage filters in this session at all, which is also where the
   * conf that enables them belongs, since a format's own conf should not decide for another format.
   * Asked once per scan, before anything per conjunct, so a format that answers false costs one
   * call.
   */
  def supportsStorageFilterPushdown(sparkSession: SparkSession): Boolean = false

  /**
   * The SQL metrics this format's reader updates while it applies storage filters, keyed the way
   * the scan then exposes them. Asked once per scan, and only for a scan that has storage filters.
   *
   * It belongs to the format for the same reason the conf does, that what there is to count is the
   * format's own vocabulary. Row groups and page filtering are Parquet's words, and another format
   * measures what it avoided differently.
   */
  def storageFilterMetrics(sparkContext: SparkContext): Map[String, SQLMetric] = Map.empty

  /**
   * Whether this format's reader can evaluate `expr` as a storage filter, i.e. whether the planner
   * may offer it to [[buildReaderWithStorageFilters]].
   *
   * The planner decides what it can see from the plan, that the conjunct is deterministic and
   * references only projected data columns. It asks this for everything else, so the expression
   * shapes and column types a reader supports stay in that reader's own package. Answering true
   * says the reader can evaluate the expression, not that it will, since the conjunct stays in the
   * post-scan `Filter`, so a reader is free to give a file up.
   */
  def supportsStorageFilter(expr: Expression): Boolean = false

  /**
   * Create a file metadata struct column containing fields supported by the given file format.
   */
  def createFileMetadataCol(): AttributeReference = {
    // Strip out the fields' metadata to avoid exposing it to the user. [[FileSourceStrategy]]
    // avoids confusion by mapping back to [[metadataSchemaFields]].
    val fields = metadataSchemaFields
      .map(FileSourceMetadataAttribute.cleanupFileSourceMetadataInformation)
    FileSourceMetadataAttribute(FileFormat.METADATA_NAME, StructType(fields), nullable = false)
  }

  /**
   * Returns whether this format supports the given [[DataType]] in read/write path.
   * By default all data types are supported.
   */
  def supportDataType(dataType: DataType): Boolean = true

  /**
   * Returns whether this format supports the given [[DataType]] in the read-only path.
   * By default, it is the same as `supportDataType`. In certain file formats, it can allow more
   * data types than `supportDataType`. At this point, only `CSVFileFormat` overrides it.
   */
  def supportReadDataType(dataType: DataType): Boolean = supportDataType(dataType)

  /**
   * Returns whether this format supports the given filed name in read/write path.
   * By default all field name is supported.
   */
  def supportFieldName(name: String): Boolean = true

  /**
   * Returns whether this format allows duplicated column names in the input query during writing.
   */
  def allowDuplicatedColumnNames: Boolean = false

  /**
   * All fields the file format's _metadata struct defines.
   *
   * Each metadata struct field is either "constant" or "generated" (respectively defined/matched by
   * [[FileSourceConstantMetadataStructField]] or [[FileSourceGeneratedMetadataAttribute]]).
   *
   * Constant metadata columns are derived from the [[PartitionedFile]] instances a scan's
   * [[FileIndex]] provides. Thus, a custom [[FileFormat]] that defines constant metadata columns
   * will generally pair with a a custom [[FileIndex]] that populates [[PartitionedFile]] with
   * appropriate metadata values. By default, constant attribute values are obtained by a simple
   * name-based lookup in [[PartitionedFile.extraConstantMetadataColumnValues]], but implementations
   * can override [[fileConstantMetadataExtractors]] to define custom extractors that have access to
   * the entire [[PartitionedFile]] when deriving the column's value.
   *
   * Generated metadata columns map to a hidden/internal column the underlying reader provides, and
   * so will often pair with a custom reader that can populate those columns. For example,
   * [[ParquetFileFormat]] defines a "_metadata.row_index" column that relies on
   * [[VectorizedParquetRecordReader]] to extract the actual row index values from the parquet scan.
   */
  def metadataSchemaFields: Seq[StructField] = FileFormat.BASE_METADATA_FIELDS

  /**
   * The extractors to use when deriving file-constant metadata columns for this file format.
   *
   * Implementations that define custom constant metadata columns can override this method to
   * associate a custom extractor with a given metadata column name, when a simple name-based lookup
   * in [[PartitionedFile.extraConstantMetadataColumnValues]] is not expressive enough; extractors
   * have access to the entire [[PartitionedFile]] and can perform arbitrary computations.
   *
   * NOTE: Extractors are lazy, invoked only if the query actually selects their column at runtime.
   *
   * Return types: extractors may return either a raw value (which is converted to the column's
   * catalyst form via [[Literal.create]]) or an already-built [[Literal]] (whose `.value` is
   * used directly). For complex types ([[ArrayType]] / [[MapType]] / [[StructType]]), return the
   * value in catalyst form ([[ArrayData]] / [[MapData]] / [[InternalRow]]).
   *
   * See also [[FileFormat.getFileConstantMetadataColumnValue]].
   */
  def fileConstantMetadataExtractors: Map[String, PartitionedFile => Any] =
    FileFormat.BASE_METADATA_EXTRACTORS
}

object FileFormat {

  val FILE_PATH = "file_path"

  val FILE_NAME = "file_name"

  val FILE_BLOCK_START = "file_block_start"

  val FILE_BLOCK_LENGTH = "file_block_length"

  val FILE_SIZE = "file_size"

  val FILE_MODIFICATION_TIME = "file_modification_time"

  val METADATA_NAME = "_metadata"

  /**
   * Option to pass to buildReaderWithPartitionValues to return columnar batch output or not.
   * For ParquetFileFormat and OrcFileFormat, passing this option is required.
   * This should only be passed as true if it can actually be supported, which can be checked
   * by calling supportBatch.
   */
  val OPTION_RETURNING_BATCH = "returning_batch"

  /**
   * The column a reader that applies storage filters marks the rows it has checked in. See
   * [[FileFormat.buildReaderWithStorageFilters]]. The name is reserved, as the row-index metadata
   * column's is. A relation with a column of that name is offered no storage filters, and a file
   * holding one outside the relation's schema is not supported.
   */
  val STORAGE_FILTER_CHECKED_COLUMN_NAME = "_tmp_storage_filter_checked"

  /**
   * Schema of metadata struct that can be produced by every file format,
   * metadata fields for every file format must be *not* nullable.
   */
  val BASE_METADATA_FIELDS: Seq[StructField] = Seq(
    FileSourceConstantMetadataStructField(FILE_PATH, StringType, nullable = false),
    FileSourceConstantMetadataStructField(FILE_NAME, StringType, nullable = false),
    FileSourceConstantMetadataStructField(FILE_SIZE, LongType, nullable = false),
    FileSourceConstantMetadataStructField(FILE_BLOCK_START, LongType, nullable = false),
    FileSourceConstantMetadataStructField(FILE_BLOCK_LENGTH, LongType, nullable = false),
    FileSourceConstantMetadataStructField(FILE_MODIFICATION_TIME, TimestampType, nullable = false))

  private val BASE_METADATA_NAME_TO_TYPE: Map[String, DataType] =
    BASE_METADATA_FIELDS.map(f => f.name -> f.dataType).toMap

  /**
   * All [[BASE_METADATA_FIELDS]] require custom extractors because they are derived directly from
   * fields of the [[PartitionedFile]], and do have entries in the file's metadata map.
   */
  val BASE_METADATA_EXTRACTORS: Map[String, PartitionedFile => Any] = Map(
    FILE_PATH -> { pf: PartitionedFile =>
      // Use `new Path(Path.toString)` as a form of canonicalization
      new Path(pf.filePath.toPath.toString).toUri.toString
    },
    FILE_NAME -> { pf: PartitionedFile =>
      pf.filePath.toUri.getRawPath.split("/").lastOption.getOrElse("")
    },
    FILE_SIZE -> { pf: PartitionedFile => pf.fileSize },
    FILE_BLOCK_START -> { pf: PartitionedFile => pf.start },
    FILE_BLOCK_LENGTH -> { pf: PartitionedFile => pf.length },
    // The modificationTime from the file has millisecond granularity, but the TimestampType for
    // `file_modification_time` has microsecond granularity.
    FILE_MODIFICATION_TIME -> { pf: PartitionedFile => pf.modificationTime * 1000 }
  )

  /**
   * Extracts the [[Literal]] value of a file-constant metadata column from a [[PartitionedFile]].
   *
   * If an extractor is available, apply it. Otherwise, look up the column's name in the file's
   * column value map and return the result (or null, if not found).
   *
   * Raw values (including null) are converted via [[Literal.create]], which accepts catalyst-form
   * values directly. This lets a complex constant metadata column return an [[ArrayData]] /
   * [[MapData]] / [[InternalRow]] whose element types only the caller knows. If the extractor
   * returns an already-built [[Literal]] (allowed by the extractor contract), its value is
   * unwrapped before delegating to [[Literal.create]] so the dataType validation in the
   * case-class constructor is checked against the raw value.
   */
  def getFileConstantMetadataColumnValue(
      name: String,
      file: PartitionedFile,
      metadataExtractors: Map[String, PartitionedFile => Any],
      dataType: DataType): Literal = {
    val extractor = metadataExtractors.getOrElse(name,
      { pf: PartitionedFile => pf.otherConstantMetadataColumnValues.get(name).orNull }
    )
    val rawValue = extractor.apply(file) match {
      case lit: Literal => lit.value
      case other => other
    }
    Literal.create(rawValue, dataType)
  }

  // create an internal row given required metadata fields and file information
  def createMetadataInternalRow(
      partitionValues: InternalRow,
      fieldNames: Seq[String],
      filePath: SparkPath,
      fileSize: Long,
      fileModificationTime: Long): InternalRow = {
    // When scanning files directly from the filesystem, we only support file-constant metadata
    // fields whose values can be derived from a file status. In particular, we don't have accurate
    // file split information yet, nor do we have a way to provide custom metadata column values.
    val validFieldNames = Set(FILE_PATH, FILE_NAME, FILE_SIZE, FILE_MODIFICATION_TIME)
    val extractors =
      FileFormat.BASE_METADATA_EXTRACTORS.filter { case (k, _) => validFieldNames.contains(k) }
    assert(fieldNames.forall(validFieldNames.contains))
    val pf = PartitionedFile(
      partitionValues = partitionValues,
      filePath = filePath,
      start = 0L,
      length = fileSize,
      locations = Array.empty,
      modificationTime = fileModificationTime,
      fileSize = fileSize,
      otherConstantMetadataColumnValues = Map.empty)
    val fieldDataTypes = fieldNames.map(BASE_METADATA_NAME_TO_TYPE)
    updateMetadataInternalRow(
      new GenericInternalRow(fieldNames.length), fieldNames, pf, extractors, fieldDataTypes)
  }

  // update an internal row given required metadata fields and file information
  def updateMetadataInternalRow(
      row: InternalRow,
      fieldNames: Seq[String],
      file: PartitionedFile,
      metadataExtractors: Map[String, PartitionedFile => Any],
      fieldDataTypes: Seq[DataType]): InternalRow = {
    require(fieldDataTypes.length == fieldNames.length,
      s"fieldDataTypes length ${fieldDataTypes.length} != fieldNames length ${fieldNames.length}")
    fieldNames.zipWithIndex.foreach { case (name, i) =>
      getFileConstantMetadataColumnValue(name, file, metadataExtractors, fieldDataTypes(i)) match {
        case Literal(null, _) => row.setNullAt(i)
        case literal => row.update(i, literal.value)
      }
    }
    row
  }
}

/**
 * The base class file format that is based on text file.
 */
abstract class TextBasedFileFormat extends FileFormat with SessionStateHelper {
  private var codecFactory: CompressionCodecFactory = _

  /**
   * Forces the `decompression` read option, when set, onto `hadoopConf` before the format's
   * [[buildReader]] broadcasts it, so the readers decompress every file with that codec instead of
   * inferring it from the file name extension
   * (see [[CompressionCodecs.setReadCodecConfiguration]]).
   */
  override def buildReaderWithPartitionValues(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    CompressionCodecs.setReadCodecConfiguration(
      hadoopConf, new FileSourceOptions(options).decompressionCodec)
    super.buildReaderWithPartitionValues(
      sparkSession, dataSchema, partitionSchema, requiredSchema, filters, options, hadoopConf)
  }

  /**
   * Whether the file at `path` can be split by its compression codec. When the `decompression`
   * read option is set, the splittability of that codec wins over the file name extension, so
   * the split decision always agrees with how [[buildReaderWithPartitionValues]] decompresses.
   */
  override def isSplitable(
      sparkSession: SparkSession,
      options: Map[String, String],
      path: Path): Boolean = {
    new FileSourceOptions(options).decompressionCodecSplittable.getOrElse {
      if (codecFactory == null) {
        codecFactory = new CompressionCodecFactory(getHadoopConf(sparkSession, options))
      }
      val codec = codecFactory.getCodec(path)
      codec == null || codec.isInstanceOf[SplittableCompressionCodec]
    }
  }
}
