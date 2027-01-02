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

import java.io.IOException
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.io.ParquetDecodingException
import org.json4s.{Formats, NoTypeHints}
import org.json4s.jackson.Serialization

import org.apache.spark.{SparkException, SparkThrowable, SparkUpgradeException}
import org.apache.spark.sql.{sources, SPARK_LEGACY_DATETIME_METADATA_KEY, SPARK_LEGACY_INT96_METADATA_KEY, SPARK_TIMEZONE_METADATA_KEY, SPARK_VERSION_METADATA_KEY}
import org.apache.spark.sql.catalyst.FileSourceOptions
import org.apache.spark.sql.catalyst.catalog.{CatalogTable, CatalogUtils}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSet, Expression, ExpressionSet, PredicateHelper}
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, RebaseDateTime, TypeUtils}
import org.apache.spark.sql.catalyst.util.RebaseDateTime.RebaseSpec
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.execution.datasources.json.{JsonFileFormat, JsonUtils}
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat, ParquetOptions}
import org.apache.spark.sql.execution.datasources.v2.json.JsonDataSourceV2
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetDataSourceV2
import org.apache.spark.sql.execution.datasources.xml.XmlFileFormat
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.sources.BaseRelation
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.Utils


object DataSourceUtils extends PredicateHelper {

  /**
   * Merges write options into a Hadoop configuration. Keys "path" and "paths" are excluded.
   * This ensures per-write options are present in the conf even if they were added to the
   * options map after the Hadoop conf was originally created.
   */
  def mergeWriteOptionsIntoHadoopConf(
      options: Map[String, String], conf: Configuration): Unit = {
    // CaseInsensitiveMap.iterator yields lowercased keys, but Hadoop Configuration is
    // case-sensitive. Use the original map to preserve the user's key casing.
    val rawOptions = options match {
      case ci: CaseInsensitiveMap[String @unchecked] => ci.originalMap
      case other => other
    }
    rawOptions.foreach { case (k, v) =>
      if ((v ne null) && k != "path" && k != "paths") {
        conf.set(k, v)
      }
    }
  }

  /**
   * Sets a key in the Hadoop configuration only if it is not already present. Per-write
   * options should be merged into the conf first (via [[mergeWriteOptionsIntoHadoopConf]]),
   * so a non-null value means the user explicitly set a per-write option which should take
   * precedence over the session-level SQLConf default.
   */
  def setConfIfAbsent(conf: Configuration, key: String, value: => String): Unit = {
    if (conf.get(key) == null) {
      conf.set(key, value)
    }
  }

  /**
   * The key to use for storing partitionBy columns as options.
   */
  val PARTITIONING_COLUMNS_KEY = "__partition_columns"

  /**
   * The key to use for specifying partition overwrite mode when
   * INSERT OVERWRITE a partitioned data source table.
   */
  val PARTITION_OVERWRITE_MODE = "partitionOverwriteMode"

  /**
   * The key to use for storing clusterBy columns as options.
   */
  val CLUSTERING_COLUMNS_KEY = "__clustering_columns"

  /**
   * Utility methods for converting partitionBy columns to options and back.
   */
  private implicit val formats: Formats = Serialization.formats(NoTypeHints)

  def encodePartitioningColumns(columns: Seq[String]): String = {
    Serialization.write(columns)
  }

  def decodePartitioningColumns(str: String): Seq[String] = {
    Serialization.read[Seq[String]](str)
  }

  /**
   * Verify if the field name is supported in datasource. This verification should be done
   * in a driver side.
   */
  def checkFieldNames(format: FileFormat, schema: StructType): Unit = {
    schema.foreach { field =>
      if (!format.supportFieldName(field.name)) {
        throw QueryCompilationErrors.invalidColumnNameAsPathError(
          format.getClass.getSimpleName, field.name)
      }
      field.dataType match {
        case StructLike(fields) => checkFieldNames(format, StructType(fields))
        case _ =>
      }
    }
  }

  /**
   * Verify if the schema is supported in datasource. This verification should be done
   * in a driver side.
   */
  def verifySchema(format: FileFormat, schema: StructType, readOnly: Boolean = false): Unit = {
    TypeUtils.failUnsupportedDataType(schema, SQLConf.get)
    if (!readOnly) {
      checkUuidWrite(format.toString, schema, SQLConf.get, Some(format.getClass))
    }
    schema.foreach { field =>
      val supported = if (readOnly) {
        format.supportReadDataType(field.dataType)
      } else {
        format.supportDataType(field.dataType)
      }
      if (!supported) {
        throw QueryCompilationErrors.dataTypeUnsupportedByDataSourceError(format.toString, field)
      }
    }
  }

  // Formats accepting arbitrary AtomicTypes must not silently write all-null UUID columns.
  private[sql] def checkNoUuidWrite(format: String, schema: StructType): Unit = {
    schema.foreach { field =>
      if (TypeUtils.containsUuid(field.dataType)) {
        throw QueryCompilationErrors.dataTypeUnsupportedByDataSourceError(format, field)
      }
    }
  }

  // Use the resolved provider when available. The V2 file write API only has a format name.
  private[sql] def checkUuidWrite(
      format: String,
      schema: StructType,
      conf: SQLConf,
      provider: Option[Class[_]] = None): Unit = {
    def matches(name: String, v1: Class[_], v2: Class[_]): Boolean =
      provider.fold(format.equalsIgnoreCase(name))(c => v1.isAssignableFrom(c) || v2 == c)

    if (!conf.isUuidTypeEnabled) {
      checkNoUuidWrite(format, schema)
    } else if (matches("json", classOf[JsonFileFormat], classOf[JsonDataSourceV2])) {
      if (TypeUtils.containsUuid(schema)) {
        schema.foreach { field =>
          if (!JsonUtils.supportsDataType(field.dataType)) {
            throw QueryCompilationErrors.dataTypeUnsupportedByDataSourceError(format, field)
          }
        }
      }
    } else if (!matches("parquet", classOf[ParquetFileFormat], classOf[ParquetDataSourceV2])) {
      checkNoUuidWrite(format, schema)
    }
  }

  // SPARK-24626: Metadata files and temporary files should not be
  // counted as data files, so that they shouldn't participate in tasks like
  // location size calculation.
  private[sql] def isDataPath(path: Path): Boolean = isDataFile(path.getName)

  private[sql] def isDataFile(fileName: String) =
    !(fileName.startsWith("_") || fileName.startsWith("."))

  /**
   * Returns if the given relation's V1 datasource provider supports nested predicate pushdown.
   */
  private[sql] def supportNestedPredicatePushdown(relation: BaseRelation): Boolean =
    relation match {
      case hs: HadoopFsRelation =>
        val supportedDatasources =
          Utils.stringToSeq(SQLConf.get.getConf(SQLConf.NESTED_PREDICATE_PUSHDOWN_FILE_SOURCE_LIST)
            .toLowerCase(Locale.ROOT))
        supportedDatasources.contains(hs.toString)
      case _ => false
    }

  /**
   * Returns whether the rows this relation returns, or the values it returns for a column, depend
   * on which columns the read was asked for. For such a relation, reading a wider set of columns is
   * not just more work: it can return different data for the columns that were already being read.
   *
   * Two things put a V1 file source here. Its parser may resolve or validate a column against the
   * set of columns it was asked for, which lets a wider read drop or rewrite rows that the narrower
   * one returned: CSV, JSON and XML build their parser from the required schema and take `mode` and
   * the corrupt-record column from it. Or the read is not strict: under `ignoreCorruptFiles` a
   * failure in a column only the wider read touches is swallowed together with the rest of that
   * file's rows, whatever the format. `ignoreMissingFiles` has no such mechanism, since a missing
   * file is skipped whatever is projected; it is here to match
   * `FileSourceOptions.hasStrictFileReads`, the same predicate the reader and the
   * cache-repeatability check in `InMemoryRelation` use.
   *
   * Callers that widen a read need this. Subplan merging is one: top-level column pruning for a V1
   * file source happens in physical planning, from the attributes referenced above the relation, so
   * reusing one relation for two subqueries that project different columns widens its read to the
   * union of the two column sets.
   */
  private[sql] def isProjectionSensitiveRead(relation: BaseRelation): Boolean = relation match {
    case hs: HadoopFsRelation =>
      !new FileSourceOptions(hs.options).hasStrictFileReads ||
        hasProjectionSensitiveParser(hs.fileFormat)
    case _ => false
  }

  private def hasProjectionSensitiveParser(fileFormat: FileFormat): Boolean = fileFormat match {
    case _: CSVFileFormat | _: JsonFileFormat | _: XmlFileFormat => true
    case _ => false
  }

  private def getRebaseSpec(
      lookupFileMeta: String => String,
      modeByConfig: String,
      minVersion: String,
      metadataKey: String): RebaseSpec = {
    val policy = if (Utils.isTesting &&
      SQLConf.get.getConfString("spark.test.forceNoRebase", "") == "true") {
      LegacyBehaviorPolicy.CORRECTED
    } else {
      // If there is no version, we return the mode specified by the config.
      Option(lookupFileMeta(SPARK_VERSION_METADATA_KEY)).map { version =>
        // Files written by Spark 2.4 and earlier follow the legacy hybrid calendar and we need to
        // rebase the datetime values.
        // Files written by `minVersion` and latter may also need the rebase if they were written
        // with the "LEGACY" rebase mode.
        if (version < minVersion || lookupFileMeta(metadataKey) != null) {
          LegacyBehaviorPolicy.LEGACY
        } else {
          LegacyBehaviorPolicy.CORRECTED
        }
      }.getOrElse(LegacyBehaviorPolicy.withName(modeByConfig))
    }
    policy match {
      case LegacyBehaviorPolicy.LEGACY =>
        RebaseSpec(LegacyBehaviorPolicy.LEGACY, Option(lookupFileMeta(SPARK_TIMEZONE_METADATA_KEY)))
      case _ => RebaseSpec(policy)
    }
  }

  def datetimeRebaseSpec(
      lookupFileMeta: String => String,
      modeByConfig: String): RebaseSpec = {
    getRebaseSpec(
      lookupFileMeta,
      modeByConfig,
      "3.0.0",
      SPARK_LEGACY_DATETIME_METADATA_KEY)
  }

  def int96RebaseSpec(
      lookupFileMeta: String => String,
      modeByConfig: String): RebaseSpec = {
    getRebaseSpec(
      lookupFileMeta,
      modeByConfig,
      "3.1.0",
      SPARK_LEGACY_INT96_METADATA_KEY)
  }

  def newRebaseExceptionInRead(format: String): SparkUpgradeException = {
    val (config, option) = format match {
      case "Parquet INT96" =>
        (SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key, ParquetOptions.INT96_REBASE_MODE)
      case "Parquet" =>
        (SQLConf.PARQUET_REBASE_MODE_IN_READ.key, ParquetOptions.DATETIME_REBASE_MODE)
      case "Avro" =>
        (SQLConf.AVRO_REBASE_MODE_IN_READ.key, "datetimeRebaseMode")
      case _ => throw SparkException.internalError(s"Unrecognized format $format.")
    }
    QueryExecutionErrors.sparkUpgradeInReadingDatesError(format, config, option)
  }

  def newRebaseExceptionInWrite(format: String): SparkUpgradeException = {
    val config = format match {
      case "Parquet INT96" => SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key
      case "Parquet" => SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key
      case "Avro" => SQLConf.AVRO_REBASE_MODE_IN_WRITE.key
      case _ => throw SparkException.internalError(s"Unrecognized format $format.")
    }
    QueryExecutionErrors.sparkUpgradeInWritingDatesError(format, config)
  }

  /**
   * Whether `ignoreCorruptFiles` may skip the rest of a file whose read raised `e`.
   *
   * @param skipUpgradeErrors whether a `SparkUpgradeException` also counts as file corruption,
   *                          from `FileSourceOptions.ignoreCorruptFilesSkipsUpgradeErrors`.
   */
  def shouldIgnoreCorruptFileException(e: Throwable, skipUpgradeErrors: Boolean): Boolean =
    e match {
      // An upgrade error (e.g. an ancient datetime under an EXCEPTION rebase mode, or a datetime
      // only the legacy parser accepts under the EXCEPTION time parser policy) is not file
      // corruption, so by default it is raised rather than skipped along with the rest of the file.
      case _: SparkUpgradeException => skipUpgradeErrors
      case p: ParquetDecodingException if p.getCause.isInstanceOf[SparkUpgradeException] =>
        skipUpgradeErrors
      // A value that the reader decodes but cannot return is not file corruption: a variant value
      // that a cast pushed into the scan cannot cast to its target type (INVALID_VARIANT_CAST), or
      // a map whose keys are equal under its key type, such as a variant object whose field names
      // are equal under the key collation of the target map (DUPLICATED_MAP_KEY).
      case _ if isRejectedValue(e) => false
      case p: ParquetDecodingException if isRejectedValue(p.getCause) => false
      case _: RuntimeException | _: IOException | _: InternalError => true
      case _ => false
    }

  private val rejectedValueConditions = Set("INVALID_VARIANT_CAST", "DUPLICATED_MAP_KEY")

  private def isRejectedValue(e: Throwable): Boolean = e match {
    case s: SparkThrowable => rejectedValueConditions.contains(s.getCondition)
    case _ => false
  }

  def createDateRebaseFuncInRead(
      rebaseMode: LegacyBehaviorPolicy.Value,
      format: String): Int => Int = rebaseMode match {
    case LegacyBehaviorPolicy.EXCEPTION => days: Int =>
      if (days < RebaseDateTime.lastSwitchJulianDay) {
        throw DataSourceUtils.newRebaseExceptionInRead(format)
      }
      days
    case LegacyBehaviorPolicy.LEGACY => RebaseDateTime.rebaseJulianToGregorianDays
    case LegacyBehaviorPolicy.CORRECTED => identity[Int]
  }

  def createDateRebaseFuncInWrite(
      rebaseMode: LegacyBehaviorPolicy.Value,
      format: String): Int => Int = rebaseMode match {
    case LegacyBehaviorPolicy.EXCEPTION => days: Int =>
      if (days < RebaseDateTime.lastSwitchGregorianDay) {
        throw DataSourceUtils.newRebaseExceptionInWrite(format)
      }
      days
    case LegacyBehaviorPolicy.LEGACY => RebaseDateTime.rebaseGregorianToJulianDays
    case LegacyBehaviorPolicy.CORRECTED => identity[Int]
  }

  def createTimestampRebaseFuncInRead(
      rebaseSpec: RebaseSpec,
      format: String): Long => Long = rebaseSpec.mode match {
    case LegacyBehaviorPolicy.EXCEPTION => micros: Long =>
      if (micros < RebaseDateTime.lastSwitchJulianTs) {
        throw DataSourceUtils.newRebaseExceptionInRead(format)
      }
      micros
    case LegacyBehaviorPolicy.LEGACY =>
      RebaseDateTime.rebaseJulianToGregorianMicros(rebaseSpec.timeZone, _)
    case LegacyBehaviorPolicy.CORRECTED => identity[Long]
  }

  def createTimestampRebaseFuncInWrite(
      rebaseMode: LegacyBehaviorPolicy.Value,
      format: String): Long => Long = rebaseMode match {
    case LegacyBehaviorPolicy.EXCEPTION => micros: Long =>
      if (micros < RebaseDateTime.lastSwitchGregorianTs) {
        throw DataSourceUtils.newRebaseExceptionInWrite(format)
      }
      micros
    case LegacyBehaviorPolicy.LEGACY =>
      val timeZone = SQLConf.get.sessionLocalTimeZone
      RebaseDateTime.rebaseGregorianToJulianMicros(timeZone, _)
    case LegacyBehaviorPolicy.CORRECTED => identity[Long]
  }

  def generateDatasourceOptions(
      extraOptions: CaseInsensitiveStringMap, table: CatalogTable): Map[String, String] = {
    val pathOption = table.storage.locationUri.map("path" -> CatalogUtils.URIToString(_))
    val options = table.storage.properties ++ pathOption
    if (!SQLConf.get.getConf(SQLConf.LEGACY_EXTRA_OPTIONS_BEHAVIOR)) {
      // Check the same key with different values
      table.storage.properties.foreach { case (k, v) =>
        if (extraOptions.containsKey(k) && extraOptions.get(k) != v) {
          throw QueryCompilationErrors.failToResolveDataSourceForTableError(table, k)
        }
      }
      // To keep the original key from table properties, here we filter all case insensitive
      // duplicate keys out from extra options.
      val lowerCasedDuplicatedKeys =
        table.storage.properties.keySet.map(_.toLowerCase(Locale.ROOT))
          .intersect(extraOptions.keySet.asScala)
      extraOptions.asCaseSensitiveMap().asScala.filterNot {
        case (k, _) => lowerCasedDuplicatedKeys.contains(k.toLowerCase(Locale.ROOT))
      }.toMap ++ options
    } else {
      options
    }
  }

  /**
   * Splits `normalizedFilters` into partition filters and data filters by matching
   * [[AttributeReference]] against the given `partitionSchema` by their names.
   *
   * This is suitable for the V1 path where partition columns have non-nested names.
   */
  def getPartitionFiltersAndDataFilters(
      partitionSchema: StructType,
      normalizedFilters: Seq[Expression]): (Seq[Expression], Seq[Expression]) = {
    val partitionColumns = normalizedFilters.flatMap { expr =>
      expr.collect {
        case attr: AttributeReference if partitionSchema.names.contains(attr.name) =>
          attr
      }
    }
    getPartitionFiltersAndDataFilters(AttributeSet(partitionColumns), normalizedFilters)
  }

  /**
   * Splits `normalizedFilters` into partition filters and data filters by matching
   * [[AttributeReference]] against the given `partitionAttributes` by their `ExprId`s.
   */
  def getPartitionFiltersAndDataFilters(
      partitionAttributes: Seq[AttributeReference],
      normalizedFilters: Seq[Expression]): (Seq[Expression], Seq[Expression]) = {
    getPartitionFiltersAndDataFilters(AttributeSet(partitionAttributes), normalizedFilters)
  }

  private def getPartitionFiltersAndDataFilters(
      partitionSet: AttributeSet,
      normalizedFilters: Seq[Expression]): (Seq[Expression], Seq[Expression]) = {
    val (partitionFilters, dataFilters) = normalizedFilters.partition(f =>
      f.references.nonEmpty && f.references.subsetOf(partitionSet)
    )
    val extraPartitionFilter =
      dataFilters.flatMap(extractPredicatesWithinOutputSet(_, partitionSet))
    (ExpressionSet(partitionFilters ++ extraPartitionFilter).toSeq, dataFilters)
  }

  def containsFiltersWithCollation(filter: sources.Filter): Boolean = {
    filter match {
      case sources.And(left, right) =>
        containsFiltersWithCollation(left) || containsFiltersWithCollation(right)
      case sources.Or(left, right) =>
        containsFiltersWithCollation(left) || containsFiltersWithCollation(right)
      case sources.Not(child) =>
        containsFiltersWithCollation(child)
      case _: sources.CollatedFilter => true
      case _ => false
    }
  }
}
