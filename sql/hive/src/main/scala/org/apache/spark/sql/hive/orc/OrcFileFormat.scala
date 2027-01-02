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

package org.apache.spark.sql.hive.orc

import java.sql.Timestamp
import java.time.Instant
import java.util.{Base64, Properties}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.esotericsoftware.kryo.Kryo
import com.esotericsoftware.kryo.io.Output
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.hadoop.hive.ql.io.orc._
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument
import org.apache.hadoop.hive.serde2.objectinspector
import org.apache.hadoop.hive.serde2.objectinspector.{SettableStructObjectInspector, StructObjectInspector}
import org.apache.hadoop.hive.serde2.typeinfo.{StructTypeInfo, TypeInfoUtils}
import org.apache.hadoop.io.{NullWritable, Writable}
import org.apache.hadoop.mapred.{JobConf, OutputFormat => MapRedOutputFormat, RecordWriter, Reporter}
import org.apache.hadoop.mapreduce._
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat
import org.apache.orc.OrcConf
import org.apache.orc.OrcConf.COMPRESS

import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.DateTimeConstants.NANOS_PER_MILLIS
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.orc.{OrcFilters, OrcOptions, OrcUtils}
import org.apache.spark.sql.hive.{HiveInspectors, HiveShim}
import org.apache.spark.sql.internal.SessionStateHelper
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types._
import org.apache.spark.util.SerializableConfiguration

/**
 * `FileFormat` for reading ORC files. If this is moved or renamed, please update
 * `DataSource`'s backwardCompatibilityMap.
 */
case class OrcFileFormat() extends FileFormat
  with DataSourceRegister
  with SessionStateHelper
  with Serializable {

  override def shortName(): String = "orc"

  override def toString: String = "ORC"

  override def inferSchema(
      sparkSession: SparkSession,
      options: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] = {
    val orcOptions = new OrcOptions(options, getSqlConf(sparkSession))
    if (orcOptions.mergeSchema) {
      SchemaMergeUtils.mergeSchemasInParallel(
        sparkSession, options, files, OrcFileOperator.readOrcSchemasInParallel)
    } else {
      OrcFileOperator.readSchema(
        files.map(_.getPath.toString),
        Some(getHadoopConf(sparkSession, options)),
        orcOptions.ignoreCorruptFiles
      )
    }
  }

  override def prepareWrite(
      sparkSession: SparkSession,
      job: Job,
      options: Map[String, String],
      dataSchema: StructType): OutputWriterFactory = {

    // The Hive ORC serializer has no type mapping for TIMESTAMP_NTZ, unlike TIMESTAMP_NTZ(7..9),
    // which it stores as a Hive timestamp. The type string would reach Hive's type parser and fail
    // inside a task, so reject the type here, on the driver, with the error that `supportDataType`
    // raises for the other unsupported types. It is not rejected in `supportDataType` itself
    // because that also gates reads, and TIMESTAMP_NTZ data written by the native ORC
    // implementation (an ORC LONG column holding the micros) is readable by this implementation.
    dataSchema.find(f => containsTimestampNTZ(f.dataType)).foreach { field =>
      throw QueryCompilationErrors.dataTypeUnsupportedByDataSourceError(toString, field)
    }

    val orcOptions = new OrcOptions(options, getSqlConf(sparkSession))

    val configuration = job.getConfiguration

    configuration.set(COMPRESS.getAttribute, orcOptions.compressionCodec)
    configuration match {
      case conf: JobConf =>
        conf.setOutputFormat(classOf[OrcOutputFormat])
      case conf =>
        conf.setClass(
          "mapred.output.format.class",
          classOf[OrcOutputFormat],
          classOf[MapRedOutputFormat[_, _]])
    }

    new OutputWriterFactory {
      override def newInstance(
          path: String,
          dataSchema: StructType,
          context: TaskAttemptContext): OutputWriter = {
        new OrcOutputWriter(path, OrcFileFormat.objectsAsStructs(dataSchema), context)
      }

      override def getFileExtension(context: TaskAttemptContext): String = {
        val compressionExtension: String = {
          val name = context.getConfiguration.get(COMPRESS.getAttribute)
          OrcUtils.extensionsForCompressionCodecNames.getOrElse(name, "")
        }

        compressionExtension + ".orc"
      }
    }
  }

  override def isSplitable(
      sparkSession: SparkSession,
      options: Map[String, String],
      path: Path): Boolean = {
    true
  }

  override def buildReader(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): (PartitionedFile) => Iterator[InternalRow] = {

    if (getSqlConf(sparkSession).orcFilterPushDown) {
      // Sets pushed predicates
      val pushedFilters = filters.filterNot(hasSubMillisTimestamp)
      OrcFilters.createFilter(withoutNanosTimestamps(requiredSchema), pushedFilters).foreach { f =>
        hadoopConf.set(OrcFileFormat.SARG_PUSHDOWN, toKryo(f))
        hadoopConf.setBoolean("hive.optimize.index.filter", true)
      }
    }

    val broadcastedHadoopConf =
      SerializableConfiguration.broadcast(sparkSession.sparkContext, hadoopConf)
    val ignoreCorruptFiles =
      new OrcOptions(options, getSqlConf(sparkSession)).ignoreCorruptFiles

    // The rows of the reader have STRUCT values for OBJECTs.
    val dataSchemaWithStructs = OrcFileFormat.objectsAsStructs(dataSchema)
    val requiredSchemaWithStructs = OrcFileFormat.objectsAsStructs(requiredSchema)

    (file: PartitionedFile) => {
      val conf = broadcastedHadoopConf.value.value

      val filePath = file.toPath

      // SPARK-8501: Empty ORC files always have an empty schema stored in their footer. In this
      // case, `OrcFileOperator.readSchema` returns `None`, and we can't read the underlying file
      // using the given physical schema. Instead, we simply return an empty iterator.
      val isEmptyFile =
        OrcFileOperator.readSchema(Seq(filePath.toString), Some(conf), ignoreCorruptFiles).isEmpty
      if (isEmptyFile) {
        Iterator.empty
      } else {
        OrcFileFormat.setRequiredColumns(conf, dataSchema, requiredSchema)

        val orcRecordReader = {
          val job = Job.getInstance(conf)
          FileInputFormat.setInputPaths(job, file.urlEncodedPath)

          // Custom OrcRecordReader is used to get
          // ObjectInspector during recordReader creation itself and can
          // avoid NameNode call in unwrapOrcStructs per file.
          // Specifically would be helpful for partitioned datasets.
          val orcReader = OrcFile.createReader(filePath, OrcFile.readerOptions(conf))
          new SparkOrcNewRecordReader(orcReader, conf, file.start, file.length)
        }

        val recordsIterator = new RecordReaderIterator[OrcStruct](orcRecordReader)
        Option(TaskContext.get())
          .foreach(_.addTaskCompletionListener[Unit](_ => recordsIterator.close()))

        // Unwraps `OrcStruct`s to `UnsafeRow`s
        OrcFileFormat.unwrapOrcStructs(
          conf,
          dataSchemaWithStructs,
          requiredSchemaWithStructs,
          Some(orcRecordReader.getObjectInspector.asInstanceOf[StructObjectInspector]),
          recordsIterator)
      }
    }
  }

  override def supportDataType(dataType: DataType): Boolean = dataType match {
    case _: VariantType => false

    case _: AnsiIntervalType => false
    case _: TimeType => false
    case _: GeometryType | _: GeographyType => false
    case _: AtomicType => true

    case StructLike(fields) => fields.forall { f => supportDataType(f.dataType) }

    case ArrayType(elementType, _) => supportDataType(elementType)

    case MapType(keyType, valueType, _) =>
      supportDataType(keyType) && supportDataType(valueType)

    case udt: UserDefinedType[_] => supportDataType(udt.sqlType)

    case _ => false
  }

  // Whether the type holds a TIMESTAMP_NTZ at any nesting level; see `prepareWrite`.
  private def containsTimestampNTZ(dataType: DataType): Boolean = dataType match {
    case _: TimestampNTZType => true
    case st: StructType => st.exists(f => containsTimestampNTZ(f.dataType))
    case ArrayType(elementType, _) => containsTimestampNTZ(elementType)
    case MapType(keyType, valueType, _) =>
      containsTimestampNTZ(keyType) || containsTimestampNTZ(valueType)
    case udt: UserDefinedType[_] => containsTimestampNTZ(udt.sqlType)
    case _ => false
  }

  // Removes the nanosecond timestamp fields, so that no predicate on them is pushed down. The
  // search argument reaches Hive's ORC reader through a Kryo round trip (see `toKryo`) that
  // truncates a java.sql.Timestamp value to milliseconds, while ORC compares it with nanosecond
  // statistics. Besides, the TIMESTAMP_LTZ(p) value that `OrcFilters` pushes down is for the
  // `timestamp with local time zone` column of the native ORC writer, while this format writes a
  // Hive `timestamp` column.
  private def withoutNanosTimestamps(schema: StructType): StructType = StructType(schema.collect {
    case f @ StructField(_, StructLike(fields), _, _) =>
      f.copy(dataType = withoutNanosTimestamps(StructType(fields)))
    case f if !f.dataType.isInstanceOf[AnyTimestampNanoType] => f
  })

  // Whether the filter has a TIMESTAMP value with a sub-millisecond part. Such a top-level filter
  // is not pushed down, because the Kryo round trip of the search argument (see `toKryo`)
  // truncates the value to milliseconds, while ORC compares it with nanosecond statistics.
  private def hasSubMillisTimestamp(filter: Filter): Boolean = {
    import org.apache.spark.sql.sources._

    def isSubMillis(value: Any): Boolean = value match {
      case t: Timestamp => t.getNanos % NANOS_PER_MILLIS != 0
      case i: Instant => i.getNano % NANOS_PER_MILLIS != 0
      case _ => false
    }
    filter match {
      case And(left, right) => hasSubMillisTimestamp(left) || hasSubMillisTimestamp(right)
      case Or(left, right) => hasSubMillisTimestamp(left) || hasSubMillisTimestamp(right)
      case Not(child) => hasSubMillisTimestamp(child)
      case EqualTo(_, value) => isSubMillis(value)
      case EqualNullSafe(_, value) => isSubMillis(value)
      case LessThan(_, value) => isSubMillis(value)
      case LessThanOrEqual(_, value) => isSubMillis(value)
      case GreaterThan(_, value) => isSubMillis(value)
      case GreaterThanOrEqual(_, value) => isSubMillis(value)
      case In(_, values) => values.exists(isSubMillis)
      case _ => false
    }
  }

  // HIVE-11253 moved `toKryo` from `SearchArgument` to `storage-api` module.
  // This is copied from Hive 1.2's SearchArgumentImpl.toKryo().
  private def toKryo(sarg: SearchArgument): String = {
    val kryo = new Kryo()
    val out = new Output(4 * 1024, 10 * 1024 * 1024)
    kryo.writeObject(out, sarg)
    out.close()
    Base64.getEncoder().encodeToString(out.toBytes)
  }
}

private[orc] class OrcSerializer(dataSchema: StructType, conf: Configuration)
  extends HiveInspectors {
  private def toHiveCompatibleDataType(dataType: DataType): DataType = {
    dataType match {
      case _: TimestampNTZNanosType | _: TimestampLTZNanosType =>
        TimestampType
      // Hive types have no collations, and its type parser rejects `string collate <name>`.
      case s: StringType =>
        StringHelper.removeCollation(s)
      case StructType(fields) =>
        StructType(fields.map(f => f.copy(dataType = toHiveCompatibleDataType(f.dataType))))
      case ArrayType(elementType, containsNull) =>
        ArrayType(toHiveCompatibleDataType(elementType), containsNull)
      case MapType(keyType, valueType, valueContainsNull) =>
        MapType(
          toHiveCompatibleDataType(keyType),
          toHiveCompatibleDataType(valueType),
          valueContainsNull)
      case other =>
        other
    }
  }

  private[this] val hiveCompatibleSchema = StructType(
    dataSchema.map(f => f.copy(dataType = toHiveCompatibleDataType(f.dataType))))

  def serialize(row: InternalRow): Writable = {
    wrapOrcStruct(cachedOrcStruct, structOI, row)
    serializer.serialize(cachedOrcStruct, structOI)
  }

  private[this] val serializer = {
    val table = new Properties()
    table.setProperty("columns", dataSchema.fieldNames.mkString(","))
    table.setProperty(
      "columns.types",
      hiveCompatibleSchema.map(_.dataType.catalogString).mkString(":"))

    val serde = new OrcSerde
    serde.initialize(conf, table)
    serde
  }

  // Object inspector converted from the schema of the relation to be serialized.
  val structOI = {
    val typeInfo = TypeInfoUtils.getTypeInfoFromTypeString(hiveCompatibleSchema.catalogString)
    OrcStruct.createObjectInspector(typeInfo.asInstanceOf[StructTypeInfo])
      .asInstanceOf[SettableStructObjectInspector]
  }

  private[this] val cachedOrcStruct = structOI.create().asInstanceOf[OrcStruct]

  // Wrapper functions used to wrap Spark SQL input arguments into Hive specific format
  private[this] val wrappers = dataSchema.zip(structOI.getAllStructFieldRefs().asScala.toSeq).map {
    case (f, i) => wrapperFor(i.getFieldObjectInspector, f.dataType)
  }

  private[this] def wrapOrcStruct(
      struct: OrcStruct,
      oi: SettableStructObjectInspector,
      row: InternalRow): Unit = {
    val fieldRefs = oi.getAllStructFieldRefs
    var i = 0
    val size = fieldRefs.size
    while (i < size) {

      oi.setStructFieldData(
        struct,
        fieldRefs.get(i),
        wrappers(i)(row.get(i, dataSchema(i).dataType))
      )
      i += 1
    }
  }
}

private[orc] class OrcOutputWriter(
    val path: String,
    dataSchema: StructType,
    context: TaskAttemptContext)
  extends OutputWriter with Logging {

  private[this] val serializer = new OrcSerializer(dataSchema, context.getConfiguration)

  private val recordWriter: RecordWriter[NullWritable, Writable] = {
    new OrcOutputFormat().getRecordWriter(
      new Path(path).getFileSystem(context.getConfiguration),
      context.getConfiguration.asInstanceOf[JobConf],
      path,
      Reporter.NULL
    ).asInstanceOf[RecordWriter[NullWritable, Writable]]
  }

  override def write(row: InternalRow): Unit = {
    recordWriter.write(NullWritable.get(), serializer.serialize(row))
  }

  override def close(): Unit = {
    try {
      OrcUtils.addSparkVersionMetadata(getOrCreateInternalWriter())
    } catch {
      case NonFatal(e) => log.warn(e.toString, e)
    }
    recordWriter.close(Reporter.NULL)
  }

  private def getOrCreateInternalWriter(): Writer = {
    val writerField = recordWriter.getClass.getDeclaredField("writer")
    writerField.setAccessible(true)
    var writer = writerField.get(recordWriter).asInstanceOf[Writer]
    if (writer == null) {
      // Hive ORC initializes its private `writer` field at the first write.
      // For empty write task, we need to create it manually to record our meta.
      val options = OrcFile.writerOptions(context.getConfiguration)
      options.inspector(serializer.structOI)
      writer = OrcFile.createWriter(new Path(path), options)
      // set the writer to make it flush meta on close
      writerField.set(recordWriter, writer)
    }
    writer
  }
}

private[orc] object OrcFileFormat extends HiveInspectors with Logging {
  // Hive has no OBJECT type. An OBJECT is stored as a STRUCT, whose values have the same layout.
  private def objectsAsStructs(schema: StructType): StructType =
    DataTypeUtils.objectsAsStructs(schema).asInstanceOf[StructType]

  // This constant duplicates `OrcInputFormat.SARG_PUSHDOWN`, which is unfortunately not public.
  private[orc] val SARG_PUSHDOWN = "sarg.pushdown"

  def unwrapOrcStructs(
      conf: Configuration,
      dataSchema: StructType,
      requiredSchema: StructType,
      maybeStructOI: Option[StructObjectInspector],
      iterator: Iterator[Writable]): Iterator[InternalRow] = {
    val deserializer = new OrcSerde
    val mutableRow = new SpecificInternalRow(requiredSchema.map(_.dataType))
    val unsafeProjection = UnsafeProjection.create(requiredSchema)
    val forcePositionalEvolution = OrcConf.FORCE_POSITIONAL_EVOLUTION.getBoolean(conf)

    def isNanosTimestamp(dt: DataType): Boolean = dt.isInstanceOf[AnyTimestampNanoType]

    def unwrap(oi: StructObjectInspector): Iterator[InternalRow] = {
      val (fieldRefs, fieldOrdinals) = requiredSchema.zipWithIndex.map {
        case (field, ordinal) =>
          var ref: objectinspector.StructField = null
          if (forcePositionalEvolution) {
            ref = oi.getAllStructFieldRefs.get(dataSchema.fieldIndex(field.name))
          } else {
            ref = oi.getStructFieldRef(field.name)
            if (ref == null) {
              ref = oi.getStructFieldRef("_col" + dataSchema.fieldIndex(field.name))
            }
          }
          ref -> ordinal
      }.unzip

      val unwrappers = fieldRefs.zip(requiredSchema).map {
        case (null, _) => null
        // Nanos timestamps (including those nested in struct/array/map) need the target Catalyst
        // type to produce TimestampNanosVal, and a TIMESTAMP_NTZ target needs it to reject a Hive
        // timestamp column, whose instant cannot be read as a wall-clock value (an ORC LONG column
        // written by the native implementation still decodes directly); the data-type-aware
        // unwrapper handles both the top-level and nested cases, while everything else keeps the
        // primitive fast paths.
        case (fieldRef, field) if field.dataType.existsRecursively(
            dt => isNanosTimestamp(dt) || dt.isInstanceOf[TimestampNTZType]) =>
          val unwrapper = unwrapperFor(fieldRef.getFieldObjectInspector, field.dataType)
          (value: Any, row: InternalRow, ordinal: Int) => row.update(ordinal, unwrapper(value))
        case (fieldRef, _) =>
          unwrapperFor(fieldRef)
      }

      iterator.map { value =>
        val raw = deserializer.deserialize(value)
        var i = 0
        val length = fieldRefs.length
        while (i < length) {
          val fieldRef = fieldRefs(i)
          val fieldValue = if (fieldRef == null) null else oi.getStructFieldData(raw, fieldRef)
          if (fieldValue == null) {
            mutableRow.setNullAt(fieldOrdinals(i))
          } else {
            unwrappers(i)(fieldValue, mutableRow, fieldOrdinals(i))
          }
          i += 1
        }
        unsafeProjection(mutableRow)
      }
    }

    maybeStructOI.map(unwrap).getOrElse(Iterator.empty)
  }

  def setRequiredColumns(
      conf: Configuration, dataSchema: StructType, requestedSchema: StructType): Unit = {
    val ids = requestedSchema.map(a => dataSchema.fieldIndex(a.name): Integer)
    val (sortedIDs, sortedNames) = ids.zip(requestedSchema.fieldNames).sorted.unzip
    HiveShim.appendReadColumns(conf, sortedIDs, sortedNames)
  }
}
