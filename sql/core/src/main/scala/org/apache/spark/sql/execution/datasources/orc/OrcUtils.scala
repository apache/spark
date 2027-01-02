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

package org.apache.spark.sql.execution.datasources.orc

import java.io.{File, FileNotFoundException, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Locale

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, GlobPattern, Path}
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument
import org.apache.hadoop.hive.serde2.io.DateWritable
import org.apache.hadoop.io.{BooleanWritable, ByteWritable, DoubleWritable, FloatWritable, IntWritable, LongWritable, ShortWritable, WritableComparable}
import org.apache.hadoop.mapreduce.lib.input.FileSplit
import org.apache.orc.{BooleanColumnStatistics, ColumnStatistics, DateColumnStatistics, DoubleColumnStatistics, IntegerColumnStatistics, OrcConf, OrcFile, Reader, TypeDescription, Writer}
import org.apache.orc.mapred.{OrcInputFormat => OrcMapredInputFormat, OrcStruct}
import org.apache.orc.mapreduce.OrcMapreduceRecordReader

import org.apache.spark.{SPARK_VERSION_SHORT, SparkEnv, SparkException}
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.PATH
import org.apache.spark.sql.{SPARK_VERSION_METADATA_KEY, SparkSession}
import org.apache.spark.sql.catalyst.{FileSourceOptions, InternalRow}
import org.apache.spark.sql.catalyst.analysis.caseSensitiveResolution
import org.apache.spark.sql.catalyst.expressions.JoinedRow
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.util.{quoteIdentifier, CaseInsensitiveMap, CharVarcharUtils}
import org.apache.spark.sql.connector.expressions.aggregate.{Aggregation, Count, CountStar, Max, Min}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.{AggregatePushDownUtils, SchemaMergeUtils, SupportsArchiveFormat}
import org.apache.spark.sql.execution.datasources.orc.types.ops.OrcTypeOps
import org.apache.spark.sql.execution.datasources.v2.V2ColumnUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.{ThreadUtils, Utils}
import org.apache.spark.util.ArrayImplicits._

object OrcUtils extends Logging {

  // The extensions for ORC compression codecs
  val extensionsForCompressionCodecNames = Map(
    OrcCompressionCodec.NONE.name() -> "",
    OrcCompressionCodec.SNAPPY.name() -> ".snappy",
    OrcCompressionCodec.ZLIB.name() -> ".zlib",
    OrcCompressionCodec.ZSTD.name() -> ".zstd",
    OrcCompressionCodec.LZ4.name() -> ".lz4",
    OrcCompressionCodec.LZO.name() -> ".lzo",
    OrcCompressionCodec.BROTLI.name() -> ".brotli")

  val CATALYST_TYPE_ATTRIBUTE_NAME = "spark.sql.catalyst.type"

  // The value of the attribute that marks the ORC struct of an OBJECT. The fields of that struct
  // hold the attributes of the OBJECT.
  private val OBJECT_TYPE_NAME = "object"

  def listOrcFiles(pathStr: String, conf: Configuration): Seq[Path] = {
    val origPath = new Path(pathStr)
    val fs = origPath.getFileSystem(conf)
    val paths = SparkHadoopUtil.get.listLeafStatuses(fs, origPath)
      .filterNot(_.isDirectory)
      .map(_.getPath)
      .filterNot(_.getName.startsWith("_"))
      .filterNot(_.getName.startsWith("."))
    paths
  }

  def readSchema(file: Path, conf: Configuration, ignoreCorruptFiles: Boolean,
      ignoreMissingFiles: Boolean = false): Option[TypeDescription] = {
    val fs = file.getFileSystem(conf)
    val readerOptions = OrcFile.readerOptions(conf).filesystem(fs)
    // Follow-up to SPARK-57958: This runs on `readingOrcSchemas` parmap workers (Spark task
    // threads) during parallel/merged schema inference. When a sibling file fails and
    // the enclosing Spark job is aborted, the worker can be interrupted between opening
    // the ORC `Reader` (which holds an `FSDataInputStream` opened in
    // `ReaderImpl.extractFileTail`) and closing it. `Reader.close()` performs file-system
    // I/O, so a pending interrupt can turn it into a no-op/`ClosedByInterruptException`
    // and orphan the stream, which later surfaces as
    // `DebugFilesystem.assertNoOpenStreams` "possibly leaked file streams" aborting an
    // unrelated ORC suite. Hold the reader explicitly and close it uninterruptibly so the
    // handle is always released regardless of the enclosing task's interrupt state.
    var reader: Reader = null
    try {
      reader = OrcFile.createReader(file, readerOptions)
      val schema = reader.getSchema
      if (schema.getFieldNames.isEmpty) {
        None
      } else {
        Some(schema)
      }
    } catch {
      case e: Exception if ignoreMissingFiles &&
          ExceptionUtils.getThrowables(e).exists(_.isInstanceOf[FileNotFoundException]) =>
        logWarning(log"Skipped missing file: ${MDC(PATH, file)}", e)
        None
      case e: org.apache.orc.FileFormatException =>
        if (ignoreCorruptFiles) {
          logWarning(log"Skipped the footer in the corrupted file: ${MDC(PATH, file)}", e)
          None
        } else {
          throw QueryExecutionErrors.cannotReadFooterForFileError(file, e)
        }
    } finally {
      if (reader != null) {
        // Close without being aborted by a pending interrupt from job cancellation,
        // then restore the interrupt status for the caller.
        val interrupted = Thread.interrupted()
        try {
          reader.close()
        } catch {
          case NonFatal(t) =>
            logWarning(log"Failed to close the ORC reader for ${MDC(PATH, file)}", t)
        } finally {
          if (interrupted) {
            Thread.currentThread().interrupt()
          }
        }
      }
    }
  }

  def toCatalystSchema(schema: TypeDescription): StructType = {
    import TypeDescription.Category

    def toCatalystType(orcType: TypeDescription): DataType = {
      orcType.getCategory match {
        case Category.STRUCT =>
          val struct = toStructType(orcType)
          if (orcType.getAttributeValue(CATALYST_TYPE_ATTRIBUTE_NAME) == OBJECT_TYPE_NAME) {
            SqlObjectType(struct.fields)
          } else {
            struct
          }
        case Category.LIST => toArrayType(orcType)
        case Category.MAP => toMapType(orcType)
        // A Spark TIMESTAMP_LTZ column (catalyst type attribute `timestamp`) and a foreign ORC
        // TIMESTAMP column (no attribute) are both read as TimestampType, so do not let the
        // parser resolve `timestamp` by spark.sql.timestampType.
        case Category.TIMESTAMP if Option(orcType.getAttributeValue(CATALYST_TYPE_ATTRIBUTE_NAME))
            .forall(_ == TimestampType.typeName) =>
          TimestampType
        case _ =>
          val catalystTypeAttrValue = orcType.getAttributeValue(CATALYST_TYPE_ATTRIBUTE_NAME)
          if (catalystTypeAttrValue != null) {
            CatalystSqlParser.parseDataType(catalystTypeAttrValue)
          } else {
            CatalystSqlParser.parseDataType(orcType.toString)
          }
      }
    }

    def toStructType(orcType: TypeDescription): StructType = {
      val fieldNames = orcType.getFieldNames.asScala
      val fieldTypes = orcType.getChildren.asScala
      val fields = new ArrayBuffer[StructField]()
      fieldNames.zip(fieldTypes).foreach {
        case (fieldName, fieldType) =>
          val catalystType = toCatalystType(fieldType)
          fields += StructField(fieldName, catalystType)
      }
      StructType(fields.toArray)
    }

    def toArrayType(orcType: TypeDescription): ArrayType = {
      val elementType = orcType.getChildren.get(0)
      ArrayType(toCatalystType(elementType))
    }

    def toMapType(orcType: TypeDescription): MapType = {
      val Seq(keyType, valueType) = orcType.getChildren.asScala.toSeq
      val catalystKeyType = toCatalystType(keyType)
      val catalystValueType = toCatalystType(valueType)
      MapType(catalystKeyType, catalystValueType)
    }

    // Annotate metadata for the legacy path; under charVarcharFirstClassTypes the constrained
    // types are kept so ORC catalyst attributes / native char/varchar round-trip as first-class.
    CharVarcharUtils.replaceCharVarcharWithStringInSchema(toStructType(schema))
  }

  def readSchema(sparkSession: SparkSession, files: Seq[FileStatus], options: Map[String, String])
      : Option[StructType] = {
    val ignoreCorruptFiles = new FileSourceOptions(CaseInsensitiveMap(options)).ignoreCorruptFiles
    val conf = sparkSession.sessionState.newHadoopConfWithOptions(options)
    val ignoreMissingFiles =
      new FileSourceOptions(CaseInsensitiveMap(options)).ignoreMissingFiles
    val archiveFormatEnabled = SQLConf.get.getConf(SQLConf.ARCHIVE_FORMAT_READER_ENABLED)
    val archivePathFilter =
      new FileSourceOptions(CaseInsensitiveMap(options)).archivePathFilterPattern
    files.iterator.flatMap { file =>
      if (archiveFormatEnabled && SupportsArchiveFormat.isArchivePath(file.getPath)) {
        readArchiveSchemas(conf, file, ignoreCorruptFiles, ignoreMissingFiles,
          stopAtFirst = true, archivePathFilter)
          .headOption
      } else {
        readSchema(file.getPath, conf, ignoreCorruptFiles).map { schema =>
          logDebug(s"Reading schema from file $files, got Hive schema string: $schema")
          toCatalystSchema(schema)
        }
      }
    }.collectFirst { case schema => schema }
  }

  /**
   * Reads ORC file schemas in multi-threaded manner, using native version of ORC.
   * This is visible for testing.
   */
  def readOrcSchemasInParallel(
    files: Seq[FileStatus], conf: Configuration, ignoreCorruptFiles: Boolean,
    ignoreMissingFiles: Boolean): Seq[StructType] = {
    // The `parmap` workers do not inherit the task thread's `SQLConf` thread-local. Capture it so
    // schema conversion observes settings such as first-class CHAR/VARCHAR instead of defaults.
    val existingConf = SQLConf.get
    val archiveEnabled = existingConf.getConf(SQLConf.ARCHIVE_FORMAT_READER_ENABLED)
    // The signature is fixed by `SchemaMergeUtils.mergeSchemasInParallel`'s `schemaReader` type,
    // so the glob comes from `conf`, which that caller builds with the user options via
    // `newHadoopConfWithOptions`.
    val archivePathFilter = Option(conf.get(FileSourceOptions.ARCHIVE_PATH_FILTER))
      .filter(_.nonEmpty).map(FileSourceOptions.compileArchivePathFilter)
    ThreadUtils.parmap(files, "readingOrcSchemas", 8) { currentFile =>
      SQLConf.withExistingConf(existingConf) {
        if (archiveEnabled && SupportsArchiveFormat.isArchivePath(currentFile.getPath)) {
          readArchiveSchemas(conf, currentFile, ignoreCorruptFiles, ignoreMissingFiles,
            archivePathFilter = archivePathFilter,
            stopAtFirst = false)
        } else {
          OrcUtils.readSchema(currentFile.getPath, conf, ignoreCorruptFiles, ignoreMissingFiles)
            .map(toCatalystSchema).toSeq
        }
      }
    }.flatten
  }

  /**
   * Reads ORC entry schemas from one archive.
   *
   * @param stopAtFirst when true, returns just the first schema found (sample-one); otherwise
   *                    reads every entry so a corrupt entry fails the whole archive.
   */
  private def readArchiveSchemas(
      conf: Configuration,
      archive: FileStatus,
      ignoreCorruptFiles: Boolean,
      ignoreMissingFiles: Boolean,
      stopAtFirst: Boolean,
      archivePathFilter: Option[GlobPattern]): Seq[StructType] = {
    val tempDir = Utils.createTempDir(Utils.getLocalDir(SparkEnv.get.conf), "orc-archive-infer")
    // localizeEntries eagerly opens the first entry, so build it inside the try; the finally must
    // still delete tempDir when a corrupt archive throws there.
    var entries: Iterator[(String, File)] = Iterator.empty
    try {
      entries = SupportsArchiveFormat.localizeEntries(
        archive.getPath, conf, tempDir, _ => true, archivePathFilter)
      // The ignore flags are off here so a corrupt entry throws to the per-archive catch below.
      val schemas = entries.flatMap { case (_, entryFile) =>
        try {
          readSchema(new Path(entryFile.toURI), conf, ignoreCorruptFiles = false,
            ignoreMissingFiles = false).map(toCatalystSchema)
        } finally entryFile.delete()
      }
      if (stopAtFirst) schemas.take(1).toList else schemas.toList
    } catch {
      // A corrupt container throws IOException; a corrupt entry footer throws
      // cannotReadFooterForFileError, whose root cause is also an IOException.
      case e: Exception if ignoreMissingFiles &&
          ExceptionUtils.getThrowables(e).exists(_.isInstanceOf[FileNotFoundException]) =>
        logWarning(log"Skipped missing archive during inference: ${MDC(PATH, archive.getPath)}", e)
        Seq.empty
      case e: Exception if {
            val root = Utils.getRootCause(e)
            root.isInstanceOf[IOException] && !root.isInstanceOf[FileNotFoundException]
          } =>
        if (ignoreCorruptFiles) {
          logWarning(log"Skipped the corrupt archive during inference: " +
            log"${MDC(PATH, archive.getPath)}", e)
          Seq.empty
        } else if (e.isInstanceOf[SparkException]) {
          throw e // a corrupt entry footer already is cannotReadFooterForFileError
        } else {
          // Match the loose-file footer error rather than leaking the raw container IOException.
          throw QueryExecutionErrors.cannotReadFooterForFileError(archive.getPath, e)
        }
    } finally {
      entries match {
        case c: java.io.Closeable => c.close()
        case _ =>
      }
      Utils.deleteRecursively(tempDir)
    }
  }

  def inferSchema(sparkSession: SparkSession, files: Seq[FileStatus], options: Map[String, String])
    : Option[StructType] = {
    val orcOptions = new OrcOptions(options, sparkSession.sessionState.conf)
    if (orcOptions.mergeSchema) {
      SchemaMergeUtils.mergeSchemasInParallel(
        sparkSession, options, files, OrcUtils.readOrcSchemasInParallel)
    } else {
      OrcUtils.readSchema(sparkSession, files, options)
    }
  }

  /**
   * @return Returns the combination of requested column ids from the given ORC file and
   *         boolean flag to find if the pruneCols is allowed or not. Requested Column id can be
   *         -1, which means the requested column doesn't exist in the ORC file. Returns None
   *         if the given ORC file is empty.
   */
  def requestedColumnIds(
      isCaseSensitive: Boolean,
      dataSchema: StructType,
      requiredSchema: StructType,
      orcSchema: TypeDescription,
      conf: Configuration): Option[(Array[Int], Boolean)] = {
    def isOrcTimestamp(dt: DataType): Boolean = dt match {
      case TimestampType | TimestampNTZType | _: AnyTimestampNanoType => true
      case _ => false
    }

    // The ORC reader does not coerce between timestamp families/precisions, except between
    // nanos timestamps of the same kind (NTZ or LTZ), which share an ORC physical category and
    // only differ by the precision applied on read. Any other mismatch (zone or micros<->nanos)
    // would otherwise fail obscurely, so reject it with a clear error.
    def timestampReadCompatible(orcType: DataType, dataType: DataType): Boolean =
      (orcType, dataType) match {
        case _ if orcType == dataType => true
        case (_: TimestampNTZNanosType, _: TimestampNTZNanosType) => true
        case (_: TimestampLTZNanosType, _: TimestampLTZNanosType) => true
        case _ => false
      }

    // Recurse into struct/array/map so timestamp mismatches nested inside containers are caught
    // too, not just top-level and struct fields.
    def checkTypeCompatibility(orcType: DataType, dataType: DataType): Unit =
      (orcType, dataType) match {
        case (TimestampType, TimestampNTZType) =>
          throw QueryExecutionErrors.cannotConvertOrcTimestampToTimestampNTZError()
        case (TimestampNTZType, TimestampType) =>
          throw QueryExecutionErrors.cannotConvertOrcTimestampNTZToTimestampLTZError()
        case (o, d) if isOrcTimestamp(o) && isOrcTimestamp(d) && !timestampReadCompatible(o, d) =>
          throw QueryExecutionErrors.cannotCastOrcTimestampError(o, d)
        case (StructLike(o), StructLike(d)) =>
          checkTimestampCompatibility(StructType(o), StructType(d))
        case (ArrayType(o, _), ArrayType(d, _)) => checkTypeCompatibility(o, d)
        case (MapType(ok, ov, _), MapType(dk, dv, _)) =>
          checkTypeCompatibility(ok, dk)
          checkTypeCompatibility(ov, dv)
        case _ =>
      }

    def checkTimestampCompatibility(orcCatalystSchema: StructType, dataSchema: StructType): Unit = {
      orcCatalystSchema.fields.map(_.dataType).zip(dataSchema.fields.map(_.dataType)).foreach {
        case (orcType, dataType) => checkTypeCompatibility(orcType, dataType)
      }
    }

    checkTimestampCompatibility(toCatalystSchema(orcSchema), dataSchema)
    val orcFieldNames = orcSchema.getFieldNames.asScala
    val forcePositionalEvolution = OrcConf.FORCE_POSITIONAL_EVOLUTION.getBoolean(conf)
    if (orcFieldNames.isEmpty) {
      // SPARK-8501: Some old empty ORC files always have an empty schema stored in their footer.
      None
    } else {
      if (forcePositionalEvolution || orcFieldNames.forall(_.startsWith("_col"))) {
        // This is either an ORC file written by an old version of Hive and there are no field
        // names in the physical schema, or `orc.force.positional.evolution=true` is forced because
        // the file was written by a newer version of Hive where
        // `orc.force.positional.evolution=true` was set (possibly because columns were renamed so
        // the physical schema doesn't match the data schema).
        // In these cases we map the physical schema to the data schema by index.
        assert(orcFieldNames.length <= dataSchema.length, "The given data schema " +
          s"${dataSchema.catalogString} (length:${dataSchema.length}) " +
          s"has fewer ${orcFieldNames.length - dataSchema.length} fields than " +
          s"the actual ORC physical schema $orcSchema (length:${orcFieldNames.length}), " +
          "no idea which columns were dropped, fail to read.")
        // for ORC file written by Hive, no field names
        // in the physical schema, there is a need to send the
        // entire dataSchema instead of required schema.
        // So pruneCols is not done in this case
        Some(requiredSchema.fieldNames.map { name =>
          val index = dataSchema.fieldIndex(name)
          if (index < orcFieldNames.length) {
            index
          } else {
            -1
          }
        }, false)
      } else {
        if (isCaseSensitive) {
          Some(requiredSchema.fieldNames.zipWithIndex.map { case (name, idx) =>
            if (orcFieldNames.indexWhere(caseSensitiveResolution(_, name)) != -1) {
              idx
            } else {
              -1
            }
          }, true)
        } else {
          // Do case-insensitive resolution only if in case-insensitive mode
          val caseInsensitiveOrcFieldMap = orcFieldNames.groupBy(_.toLowerCase(Locale.ROOT))
          Some(requiredSchema.fieldNames.zipWithIndex.map { case (requiredFieldName, idx) =>
            caseInsensitiveOrcFieldMap
              .get(requiredFieldName.toLowerCase(Locale.ROOT))
              .map { matchedOrcFields =>
                if (matchedOrcFields.size > 1) {
                  // Need to fail if there is ambiguity, i.e. more than one field is matched.
                  val matchedOrcFieldsString = matchedOrcFields.mkString("[", ", ", "]")
                  throw QueryExecutionErrors.foundDuplicateFieldInCaseInsensitiveModeError(
                    requiredFieldName, matchedOrcFieldsString)
                } else {
                  idx
                }
              }.getOrElse(-1)
          }, true)
        }
      }
    }
  }

  /**
   * Add a metadata specifying Spark version.
   */
  def addSparkVersionMetadata(writer: Writer): Unit = {
    writer.addUserMetadata(SPARK_VERSION_METADATA_KEY, UTF_8.encode(SPARK_VERSION_SHORT))
  }

  /**
   * Given a `StructType` object, this methods converts it to corresponding string representation
   * in ORC.
   */
  def getOrcSchemaString(dt: DataType): String = dt match {
    case StructLike(fields) =>
      val fieldTypes = fields.map { f =>
        s"${quoteIdentifier(f.name)}:${getOrcSchemaString(f.dataType)}"
      }
      s"struct<${fieldTypes.mkString(",")}>"
    case a: ArrayType =>
      s"array<${getOrcSchemaString(a.elementType)}>"
    case m: MapType =>
      s"map<${getOrcSchemaString(m.keyType)},${getOrcSchemaString(m.valueType)}>"
    case _: DayTimeIntervalType | _: TimestampNTZType => LongType.catalogString
    case _: YearMonthIntervalType => IntegerType.catalogString
    // Framework types (TimeType, nanosecond timestamps) supply their own ORC schema string.
    case _ => OrcTypeOps(dt).map(_.orcSchemaString).getOrElse(dt.catalogString)
  }

  def orcTypeDescription(dt: DataType): TypeDescription = {
    def getInnerTypeDecription(dt: DataType): Option[TypeDescription] = {
      dt match {
        case y: YearMonthIntervalType =>
          val typeDesc = new TypeDescription(TypeDescription.Category.INT)
          typeDesc.setAttribute(CATALYST_TYPE_ATTRIBUTE_NAME, y.typeName)
          Some(typeDesc)
        case d: DayTimeIntervalType =>
          val typeDesc = new TypeDescription(TypeDescription.Category.LONG)
          typeDesc.setAttribute(CATALYST_TYPE_ATTRIBUTE_NAME, d.typeName)
          Some(typeDesc)
        case n: TimestampNTZType =>
          val typeDesc = new TypeDescription(TypeDescription.Category.LONG)
          typeDesc.setAttribute(CATALYST_TYPE_ATTRIBUTE_NAME, n.typeName)
          Some(typeDesc)
        case t: TimestampType =>
          val typeDesc = new TypeDescription(TypeDescription.Category.TIMESTAMP)
          typeDesc.setAttribute(CATALYST_TYPE_ATTRIBUTE_NAME, t.typeName)
          Some(typeDesc)
        // Framework types (TimeType, nanosecond timestamps) supply their own ORC category; the
        // CATALYST_TYPE_ATTRIBUTE_NAME is stamped uniformly here so the true Spark type
        // round-trips on read.
        case OrcTypeOps(ops) =>
          val typeDesc = new TypeDescription(ops.orcCategory)
          typeDesc.setAttribute(CATALYST_TYPE_ATTRIBUTE_NAME, dt.typeName)
          Some(typeDesc)
        // Spark CHAR/VARCHAR are stored as ORC STRING with spark.sql.catalyst.type metadata.
        // Native ORC CHAR/VARCHAR from Hive files are recovered by toCatalystSchema. Unbounded
        // STRING (including collated STRING) stamps StringType.typeName ("string"); collation
        // is not recovered from file-only reads.
        case s: StringType =>
          val typeDesc = new TypeDescription(TypeDescription.Category.STRING)
          typeDesc.setAttribute(
            CATALYST_TYPE_ATTRIBUTE_NAME,
            CharVarcharUtils.charVarcharTypeName(s).getOrElse(StringType.typeName))
          Some(typeDesc)
        case _ => None
      }
    }

    dt match {
      case StructLike(fields) =>
        val result = new TypeDescription(TypeDescription.Category.STRUCT)
        fields.foreach { f =>
          getInnerTypeDecription(f.dataType) match {
            case Some(t) => result.addField(f.name, t)
            case None => result.addField(f.name, orcTypeDescription(f.dataType))
          }
        }
        // Spark versions without the OBJECT type ignore the attribute of a struct.
        if (dt.isInstanceOf[SqlObjectType]) {
          result.setAttribute(CATALYST_TYPE_ATTRIBUTE_NAME, OBJECT_TYPE_NAME)
        }
        result
      case a: ArrayType =>
        val result = new TypeDescription(TypeDescription.Category.LIST)
        getInnerTypeDecription(a.elementType) match {
          case Some(t) => result.addChild(t)
          case None => result.addChild(orcTypeDescription(a.elementType))
        }
        result
      case m: MapType =>
        val result = new TypeDescription(TypeDescription.Category.MAP)
        getInnerTypeDecription(m.keyType) match {
          case Some(t) => result.addChild(t)
          case None => result.addChild(orcTypeDescription(m.keyType))
        }
        getInnerTypeDecription(m.valueType) match {
          case Some(t) => result.addChild(t)
          case None => result.addChild(orcTypeDescription(m.valueType))
        }
        result
      case other =>
        TypeDescription.fromString(other.catalogString)
    }
  }

  /**
   * Returns an ORC reader schema that represents Spark CHAR/VARCHAR as STRING, including when
   * first-class CHAR/VARCHAR types are enabled. Native ORC CHAR/VARCHAR semantics still apply
   * when the file itself stores those types.
   */
  private def orcReadSchemaWithoutCharVarchar(dt: DataType): DataType = dt match {
    case StructLike(fields) =>
      val rewrittenFields = fields.map { f =>
        f.copy(dataType = orcReadSchemaWithoutCharVarchar(f.dataType))
      }
      dt match {
        case _: SqlObjectType => SqlObjectType(rewrittenFields)
        case _: StructType => StructType(rewrittenFields)
      }
    case a: ArrayType =>
      ArrayType(orcReadSchemaWithoutCharVarchar(a.elementType), a.containsNull)
    case m: MapType =>
      MapType(
        orcReadSchemaWithoutCharVarchar(m.keyType),
        orcReadSchemaWithoutCharVarchar(m.valueType),
        m.valueContainsNull)
    case _: CharType | _: VarcharType => StringType
    case other => other
  }

  /**
   * Returns the result schema to read from ORC file. In addition, It sets
   * the schema string to 'orc.mapred.input.schema' so ORC reader can use later.
   *
   * @param canPruneCols Flag to decide whether pruned cols schema is send to resultSchema
   *                     or to send the entire dataSchema to resultSchema.
   * @param dataSchema   Schema of the orc files.
   * @param resultSchema Result data schema created after pruning cols.
   * @param partitionSchema Schema of partitions.
   * @param conf Hadoop Configuration.
   * @return Returns the result schema as string.
   */
  def orcResultSchemaString(
      canPruneCols: Boolean,
      dataSchema: StructType,
      resultSchema: StructType,
      partitionSchema: StructType,
      conf: Configuration): String = {
    val readSchema = if (canPruneCols) {
      resultSchema
    } else {
      StructType(dataSchema.fields ++ partitionSchema.fields)
    }
    // The ORC reader also parses the trailing partition fields, even though Spark supplies
    // their values from the path. Give ORC a binary placeholder for those UUID slots only.
    val orcSchema = if (partitionSchema.exists(_.dataType == UuidType)) {
      val partitions = partitionSchema.fields.map {
        case f if f.dataType == UuidType => f.copy(dataType = BinaryType)
        case f => f
      }
      StructType(readSchema.fields.dropRight(partitions.length) ++ partitions)
    } else {
      readSchema
    }
    // Spark CHAR/VARCHAR in the read schema are Catalyst constraints; ask ORC for STRING.
    val resultSchemaString =
      OrcUtils.getOrcSchemaString(orcReadSchemaWithoutCharVarchar(orcSchema))
    OrcConf.MAPRED_INPUT_SCHEMA.setString(conf, resultSchemaString)
    resultSchemaString
  }

  /**
   * Checks if `dataType` supports columnar reads.
   *
   * @param dataType Data type of the orc files.
   * @param nestedColumnEnabled True if columnar reads is enabled for nested column types.
   * @return Returns true if data type supports columnar reads.
   */
  def supportColumnarReads(
      dataType: DataType,
      nestedColumnEnabled: Boolean): Boolean = {
    dataType match {
      case _: AtomicType => true
      case StructLike(fields) if nestedColumnEnabled =>
        fields.forall(f => supportColumnarReads(f.dataType, nestedColumnEnabled))
      case ArrayType(elementType, _) if nestedColumnEnabled =>
        supportColumnarReads(elementType, nestedColumnEnabled)
      case MapType(keyType, valueType, _) if nestedColumnEnabled =>
        supportColumnarReads(keyType, nestedColumnEnabled) &&
          supportColumnarReads(valueType, nestedColumnEnabled)
      case _ => false
    }
  }

  /**
   * When the partial aggregates (Max/Min/Count) are pushed down to ORC, we don't need to read data
   * from ORC and aggregate at Spark layer. Instead we want to get the partial aggregates
   * (Max/Min/Count) result using the statistics information from ORC file footer, and then
   * construct an InternalRow from these aggregate results.
   *
   * NOTE: if statistics is missing from ORC file footer, exception would be thrown.
   *
   * @return Aggregate results in the format of InternalRow
   */
  def createAggInternalRowFromFooter(
      reader: Reader,
      conf: Configuration,
      filePath: String,
      dataSchema: StructType,
      isCaseSensitive: Boolean,
      partitionSchema: StructType,
      aggregation: Aggregation,
      aggSchema: StructType,
      partitionValues: InternalRow): InternalRow = {
    var columnsStatistics: OrcColumnStatistics = null
    try {
      columnsStatistics = OrcFooterReader.readStatistics(reader)
    } catch { case e: Exception =>
      throw new SparkException(
        s"Cannot read columns statistics in file: $filePath. Please consider disabling " +
        s"ORC aggregate push down by setting 'spark.sql.orc.aggregatePushdown' to false.", e)
    }

    // Find a column the way the reader does, with `requestedColumnIds`, which also fails in the
    // same cases: by position for a file with `_colN` names, written by an old version of Hive,
    // or with `orc.force.positional.evolution`, and otherwise by name, lower-cased with
    // `Locale.ROOT` in case-insensitive mode. The statistics follow the top-level columns of the
    // file schema, which may differ from the data schema. Maps each aggregated data column that
    // the file has to its index in the file schema. The lookup is built lazily, as COUNT(*) does
    // not use it.
    lazy val fileColumnIndexes: Map[String, Int] = {
      val columnNames = aggregation.aggregateExpressions.toSeq.flatMap {
        case max: Max => V2ColumnUtils.extractV2Column(max.column)
        case min: Min => V2ColumnUtils.extractV2Column(min.column)
        case count: Count => V2ColumnUtils.extractV2Column(count.column)
        case _ => None
      }.filterNot(partitionSchema.fieldNames.contains).distinct
      val orcSchema = reader.getSchema
      def lookupKey(name: String): String =
        if (isCaseSensitive) name else name.toLowerCase(Locale.ROOT)
      requestedColumnIds(isCaseSensitive, dataSchema, StructType(columnNames.map(dataSchema(_))),
          orcSchema, conf) match {
        case Some((ids, canPruneCols)) =>
          val orcFieldNames = orcSchema.getFieldNames.asScala.toIndexedSeq
          columnNames.zip(ids).collect { case (name, id) if id != -1 =>
            // When the columns can be pruned, they are matched by name, and `id` is the index of
            // the column in the required schema, not in the file schema. `requestedColumnIds`
            // already failed if the name matches more than one column.
            name -> (if (canPruneCols) {
              orcFieldNames.indexWhere(lookupKey(_) == lookupKey(name))
            } else {
              id
            })
          }.toMap
        // An old empty file with an empty schema (SPARK-8501).
        case None => Map.empty
      }
    }

    // Get the statistics of a data column, or None if the file does not have the column, which
    // is then all null.
    def getColumnStatistics(columnName: String): Option[ColumnStatistics] =
      fileColumnIndexes.get(columnName).map(columnsStatistics.get(_).getStatistics)

    // Get Min/Max statistics and store as ORC `WritableComparable` format.
    // Return null if number of non-null values is zero.
    def getMinMaxFromColumnStatistics(
        statistics: ColumnStatistics,
        dataType: DataType,
        isMax: Boolean): WritableComparable[_] = {
      if (statistics.getNumberOfValues == 0) {
        return null
      }

      statistics match {
        case s: BooleanColumnStatistics =>
          val value = if (isMax) s.getTrueCount > 0 else !(s.getFalseCount > 0)
          new BooleanWritable(value)
        case s: IntegerColumnStatistics =>
          val value = if (isMax) s.getMaximum else s.getMinimum
          dataType match {
            case ByteType => new ByteWritable(value.toByte)
            case ShortType => new ShortWritable(value.toShort)
            case IntegerType => new IntWritable(value.toInt)
            case LongType => new LongWritable(value)
            // ORC stores TIME as LONG (nanos-of-day), so its stats are
            // IntegerColumnStatistics. OrcDeserializer converts the LongWritable
            // back to the Spark TimeType.
            case _: TimeType => new LongWritable(value)
            case _ => throw new IllegalArgumentException(
              s"getMinMaxFromColumnStatistics should not take type $dataType " +
              "for IntegerColumnStatistics")
          }
        case s: DoubleColumnStatistics =>
          val value = if (isMax) s.getMaximum else s.getMinimum
          dataType match {
            case FloatType => new FloatWritable(value.toFloat)
            case DoubleType => new DoubleWritable(value)
            case _ => throw new IllegalArgumentException(
              s"getMinMaxFromColumnStatistics should not take type $dataType " +
                "for DoubleColumnStatistics")
          }
        case s: DateColumnStatistics =>
          new DateWritable(
            if (isMax) s.getMaximumDayOfEpoch.toInt else s.getMinimumDayOfEpoch.toInt)
        case _ => throw new IllegalArgumentException(
          s"getMinMaxFromColumnStatistics should not take ${statistics.getClass.getName}: " +
            s"$statistics as the ORC column statistics")
      }
    }

    // if there are group by columns, we will build result row first,
    // and then append group by columns values (partition columns values) to the result row.
    val schemaWithoutGroupBy =
      AggregatePushDownUtils.getSchemaWithoutGroupingExpression(aggSchema, aggregation)

    val aggORCValues: Seq[WritableComparable[_]] =
      aggregation.aggregateExpressions.zipWithIndex.map {
        case (max: Max, index) if V2ColumnUtils.extractV2Column(max.column).isDefined =>
          val columnName = V2ColumnUtils.extractV2Column(max.column).get
          val dataType = schemaWithoutGroupBy(index).dataType
          // A column the file does not have is all null, so its max is null.
          getColumnStatistics(columnName)
            .map(getMinMaxFromColumnStatistics(_, dataType, isMax = true)).orNull
        case (min: Min, index) if V2ColumnUtils.extractV2Column(min.column).isDefined =>
          val columnName = V2ColumnUtils.extractV2Column(min.column).get
          val dataType = schemaWithoutGroupBy.apply(index).dataType
          // A column the file does not have is all null, so its min is null.
          getColumnStatistics(columnName)
            .map(getMinMaxFromColumnStatistics(_, dataType, isMax = false)).orNull
        case (count: Count, _) if V2ColumnUtils.extractV2Column(count.column).isDefined =>
          val columnName = V2ColumnUtils.extractV2Column(count.column).get
          val isPartitionColumn = partitionSchema.fields.map(_.name).contains(columnName)
          // NOTE: Count(columnName) doesn't include null values.
          // org.apache.orc.ColumnStatistics.getNumberOfValues() returns number of non-null values
          // for ColumnStatistics of individual column. In addition to this, ORC also stores number
          // of all values (null and non-null) separately.
          val nonNullRowsCount = if (isPartitionColumn) {
            columnsStatistics.getStatistics.getNumberOfValues
          } else {
            // A column the file does not have is all null.
            getColumnStatistics(columnName).map(_.getNumberOfValues).getOrElse(0L)
          }
          new LongWritable(nonNullRowsCount)
        case (_: CountStar, _) =>
          // Count(*) includes both null and non-null values.
          new LongWritable(columnsStatistics.getStatistics.getNumberOfValues)
        case (x, _) =>
          throw new IllegalArgumentException(
            s"createAggInternalRowFromFooter should not take $x as the aggregate expression")
      }.toImmutableArraySeq

    val orcValuesDeserializer = new OrcDeserializer(schemaWithoutGroupBy,
      (0 until schemaWithoutGroupBy.length).toArray)
    val resultRow = orcValuesDeserializer.deserializeFromValues(aggORCValues)
    if (aggregation.groupByExpressions.nonEmpty) {
      val reOrderedPartitionValues = AggregatePushDownUtils.reOrderPartitionCol(
        partitionSchema, aggregation, partitionValues)
      new JoinedRow(reOrderedPartitionValues, resultRow)
    } else {
      resultRow
    }
  }

  def createOrcMapreduceRecordReader(
      filePath: Path,
      conf: Configuration,
      fileSplit: FileSplit,
      readerOptions: OrcFile.ReaderOptions,
      searchArgument: Option[SearchArgument]): OrcMapreduceRecordReader[OrcStruct] = {
    val fs = filePath.getFileSystem(conf)
    val orcReader = OrcFile.createReader(
      filePath,
      OrcFile.readerOptions(conf)
        .maxLength(OrcConf.MAX_FILE_LENGTH.getLong(conf))
        .filesystem(fs)
        .orcTail(readerOptions.getOrcTail))
    val options = OrcMapredInputFormat
      .buildOptions(conf, orcReader, fileSplit.getStart, fileSplit.getLength)
      .useSelected(true)
    // Set it directly rather than with `OrcInputFormat.setSearchArgument`, whose Kryo round trip
    // truncates timestamp values to milliseconds.
    searchArgument.foreach { sarg =>
      options.searchArgument(sarg, orcReader.getSchema.getFieldNames.asScala.toArray)
    }
    new OrcMapreduceRecordReader[OrcStruct](orcReader, options)
  }
}
