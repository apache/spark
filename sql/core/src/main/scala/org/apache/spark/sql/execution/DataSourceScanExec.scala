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

package org.apache.spark.sql.execution

import java.util.Locale
import java.util.concurrent.TimeUnit._

import org.apache.hadoop.fs.Path

import org.apache.spark.internal.LogKeys.{COUNT, MAX_SPLIT_BYTES, OPEN_COST_IN_BYTES}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.{FileSourceOptions, InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning, SinglePartition, UnknownPartitioning}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.util.{truncatedString, CaseInsensitiveMap, CharVarcharReadMode, CharVarcharReadNormalization}
import org.apache.spark.sql.connector.read.streaming.SparkDataStream
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.binaryfile.BinaryFileFormat
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat => ParquetSource}
import org.apache.spark.sql.execution.datasources.v2.{PushedDownOperators, TableSampleInfo}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.execution.vectorized.ConstantColumnVector
import org.apache.spark.sql.internal.{SessionStateHelper, SQLConf}
import org.apache.spark.sql.sources.{BaseRelation, Filter}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils
import org.apache.spark.util.collection.BitSet

trait DataSourceScanExec extends LeafExecNode with StreamSourceAwareSparkPlan {
  def relation: BaseRelation
  def tableIdentifier: Option[TableIdentifier]

  protected val nodeNamePrefix: String = ""

  override val nodeName: String = {
    s"Scan $relation ${tableIdentifier.map(_.unquotedString).getOrElse("")}"
  }

  // Metadata that describes more details of this scan.
  protected def metadata: Map[String, String]

  protected val maxMetadataValueLength = conf.maxMetadataStringLength

  override def simpleString(maxFields: Int): String = {
    val metadataEntries = metadata.toSeq.sorted.map {
      case (key, value) =>
        key + ": " + Utils.abbreviate(redact(value), maxMetadataValueLength)
    }
    val metadataStr = truncatedString(metadataEntries, " ", ", ", "", maxFields)
    redact(
      s"$nodeNamePrefix$nodeName${truncatedString(output, "[", ",", "]", maxFields)}$metadataStr")
  }

  override def verboseStringWithOperatorId(): String = {
    val metadataStr = metadata.toSeq.sorted.filterNot {
      case (_, value) if (value.isEmpty || value.equals("[]")) => true
      case (key, _) if (key.equals("DataFilters") || key.equals("Format")) => true
      case (_, _) => false
    }.map {
      case (key, value) => s"$key: ${redact(value)}"
    }

    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Output", output)}
       |${metadataStr.mkString("\n")}
       |""".stripMargin
  }

  /**
   * Shorthand for calling redactString() without specifying redacting rules
   */
  protected def redact(text: String): String = {
    Utils.redact(conf.stringRedactionPattern, text)
  }

  /**
   * The data being read in.  This is to provide input to the tests in a way compatible with
   * [[InputRDDCodegen]] which all implementations used to extend.
   */
  def inputRDDs(): Seq[RDD[InternalRow]]
}

object DataSourceScanExec {
  val numOutputRowsKey = "numOutputRows"
}

/** Physical plan node for scanning data from a relation. */
case class RowDataSourceScanExec(
    output: Seq[Attribute],
    requiredSchema: StructType,
    filters: Set[Filter],
    handledFilters: Set[Filter],
    pushedDownOperators: PushedDownOperators,
    rdd: RDD[InternalRow],
    @transient relation: BaseRelation,
    @transient stream: Option[SparkDataStream],
    tableIdentifier: Option[TableIdentifier],
    // The normalization of the CHAR/VARCHAR values that the scan returns, if any.
    normalization: Option[CharVarcharReadNormalization] = None)
  extends DataSourceScanExec with InputRDDCodegen {

  override lazy val metrics: Map[String, SQLMetric] = {
    val metrics = Map(
      DataSourceScanExec.numOutputRowsKey ->
        SQLMetrics.createMetric(sparkContext, "number of output rows")
    )

    rdd match {
      case rddWithDSMetrics: DataSourceMetricsMixin => metrics ++ rddWithDSMetrics.getMetrics
      case _ => metrics
    }
  }

  override def verboseStringWithOperatorId(): String = {
    super.verboseStringWithOperatorId() + (rdd match {
      case externalEngineDatasourceRdd: ExternalEngineDatasourceRDD =>
        "External engine query: " +
          externalEngineDatasourceRdd.getExternalEngineQuery +
          System.lineSeparator()
      case _ => ""
    })
  }

  // The rows of `rdd` with their CHAR/VARCHAR values normalized, see `normalization`. The
  // projection is not thread-safe, so it is created per partition.
  private lazy val normalizedRdd: RDD[InternalRow] = normalization match {
    case Some(norm) =>
      val scanOutput = output
      rdd.mapPartitionsWithIndexInternal { (index, iter) =>
        val projection = norm.rowProjection(scanOutput)
        projection.initialize(index)
        iter.map(row => projection(row): InternalRow)
      }
    case None => rdd
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")

    // The projection of the normalization returns UnsafeRows already.
    if (normalization.isDefined) {
      normalizedRdd.mapPartitionsInternal { iter =>
        iter.map { r =>
          numOutputRows += 1
          r
        }
      }
    } else {
      normalizedRdd.mapPartitionsWithIndexInternal { (index, iter) =>
        val proj = UnsafeProjection.create(schema)
        proj.initialize(index)
        iter.map( r => {
          numOutputRows += 1
          proj(r)
        })
      }
    }
  }

  // Input can be InternalRow, has to be turned into UnsafeRows, unless the normalization
  // returns UnsafeRows already.
  override protected val createUnsafeProjection: Boolean = normalization.isEmpty

  override def inputRDD: RDD[InternalRow] = normalizedRdd

  private def seqToString(seq: Seq[Any]): String = seq.mkString("[", ", ", "]")

  private def pushedSampleMetadataString(s: TableSampleInfo): String = {
    val pct = (s.upperBound - s.lowerBound) * 100
    val method = s.sampleMethod.toString.toUpperCase(Locale.ROOT)
    s"$method SAMPLE ($pct) ${s.withReplacement} SEED(${s.seed})"
  }

  override val metadata: Map[String, String] = {
    val markedFilters = if (filters.nonEmpty) {
      for (filter <- filters) yield {
        if (handledFilters.contains(filter)) s"*$filter" else s"$filter"
      }
    } else {
      handledFilters
    }

    val topNOrLimitInfo =
      if (pushedDownOperators.limit.isDefined && pushedDownOperators.sortValues.nonEmpty) {
        val pushedTopN =
          s"ORDER BY ${seqToString(pushedDownOperators.sortValues.map(_.describe()))}" +
          s" LIMIT ${pushedDownOperators.limit.get}"
        Some("PushedTopN" -> pushedTopN)
      } else {
        pushedDownOperators.limit.map(value => "PushedLimit" -> s"LIMIT $value")
      }

    val offsetInfo = pushedDownOperators.offset.map(value => "PushedOffset" -> s"OFFSET $value")

    val pushedFilters = if (pushedDownOperators.pushedPredicates.nonEmpty) {
      seqToString(pushedDownOperators.pushedPredicates.map(_.describe()))
    } else {
      seqToString(markedFilters.toSeq)
    }

    val pushedJoins = if (pushedDownOperators.joinedRelationPushedDownOperators.nonEmpty) {
      Map("PushedJoins" ->
        s"\n${getPushedJoinString(
          pushedDownOperators.joinedRelationPushedDownOperators(0),
          pushedDownOperators.joinedRelationPushedDownOperators(1))}\n")
    } else {
      Map()
    }

    Map("ReadSchema" -> requiredSchema.catalogString,
      "PushedFilters" -> pushedFilters) ++
      // Only for a scan that normalizes CHAR/VARCHAR values, which has no projection to show it.
      normalization.map { norm =>
        "ReadSideNormalization" ->
          s"${norm.mode}(${norm.columns.map(column => output(column.ordinal).name).mkString(", ")})"
      } ++
      pushedDownOperators.aggregation.fold(Map[String, String]()) { v =>
        Map("PushedAggregates" -> seqToString(
          v.aggregateExpressions.map(_.describe()).toImmutableArraySeq),
          "PushedGroupByExpressions" ->
            seqToString(v.groupByExpressions.map(_.describe()).toImmutableArraySeq))} ++
      topNOrLimitInfo ++
      offsetInfo ++
      pushedDownOperators.sample.map(v => "PushedSample" -> pushedSampleMetadataString(v)) ++
      pushedJoins
  }

  /**
   * Build string for all the pushed down join operators. The method is recursive, so if there is
   * join on top of 2 already joined relations, all of these will be present in string.
   *
   * The exmaple of resulting string is the following:
   *
   * PushedFilters: [id_3 = (id_4 + 1)], PushedJoins:
   * [L]: PushedFilters: [ID_1 = (id_3 + 1)]
   *      PushedJoins:
   *      [L]: PushedFilters: [ID = (ID_1 + 1)]
   *           PushedJoins:
   *           [L]: Relation: join_pushdown_catalog.JOIN_SCHEMA.JOIN_TABLE_1
   *                PushedFilters: [ID IS NOT NULL]
   *           [R]: Relation: join_pushdown_catalog.JOIN_SCHEMA.JOIN_TABLE_2
   *                PushedFilters: [ID IS NOT NULL]
   *      [R]: Relation: join_pushdown_catalog.JOIN_SCHEMA.JOIN_TABLE_3
   *           PushedFilters: [id IS NOT NULL]
   * [R]: Relation: join_pushdown_catalog.JOIN_SCHEMA.JOIN_TABLE_4
   *      PushedFilters: [id IS NOT NULL]
   */
  private def getPushedJoinString(
      leftSidePushedDownOperators: PushedDownOperators,
      rightSidePushedDownOperators: PushedDownOperators,
      indent: Int = 0): String = {
    val indentStr = " ".repeat(indent)

    val leftSideOperators = buildOperatorParts(leftSidePushedDownOperators, indent)
    val leftSideMetadataStr = formatMetadata(leftSideOperators, indentStr + " ".repeat(5))

    val rightSideOperators = buildOperatorParts(rightSidePushedDownOperators, indent)
    val rightSideMetadataStr = formatMetadata(rightSideOperators, indentStr + " ".repeat(5))

    val leftSideString = s"$indentStr[L]: $leftSideMetadataStr"
    val rightSideString = s"$indentStr[R]: $rightSideMetadataStr"
    Seq(leftSideString, rightSideString).mkString("\n")
  }

  private def buildOperatorParts(operators: PushedDownOperators, indent: Int): List[String] = {
    val parts = List.newBuilder[String]

    // Add relation name for leaf nodes (nodes without further joins)
    if (operators.joinedRelationPushedDownOperators.isEmpty) {
      operators.relationName.foreach(name => parts += s"Relation: $name")
    }

    if (operators.pushedPredicates.nonEmpty) {
      parts += s"PushedFilters: ${seqToString(operators.pushedPredicates.map(_.describe()))}"
    }

    operators.sample.foreach { sample =>
      parts += s"PushedSample: ${pushedSampleMetadataString(sample)}"
    }

    // Recursively get the pushed join string for child with correct indentation.
    if (operators.joinedRelationPushedDownOperators.nonEmpty) {
      val nestedJoins = getPushedJoinString(
        operators.joinedRelationPushedDownOperators(0),
        operators.joinedRelationPushedDownOperators(1),
        indent + 5)
      parts += s"PushedJoins:\n$nestedJoins"
    }

    parts.result()
  }

  private def formatMetadata(parts: List[String], indentStr: String): String = {
    val (basicParts, nestedJoinsParts) = parts.partition(!_.startsWith("PushedJoins:"))
    (basicParts ++ nestedJoinsParts).mkString("\n" + indentStr)
  }

  // Don't care about `rdd` and `tableIdentifier`, and `stream` when canonicalizing.
  override def doCanonicalize(): SparkPlan =
    copy(
      output.map(QueryPlan.normalizeExpressions(_, output)),
      rdd = null,
      tableIdentifier = None,
      stream = None)

  override def getStream: Option[SparkDataStream] = stream
}

/**
 * A base trait for file scans containing file listing and metrics code.
 */
trait FileSourceScanLike extends DataSourceScanExec with SessionStateHelper {

  // Filters on non-partition columns.
  def dataFilters: Seq[Expression]
  // Filters the storage layer evaluates to skip reading the other columns of the rows they reject,
  // see `FileFormat.buildReaderWithStorageFilters`. Their subqueries are materialized on the
  // driver while the RDD is built.
  def storageFilters: Seq[Expression] = Nil

  // The normalization of the CHAR/VARCHAR values that the scan returns, if any.
  def normalization: Option[CharVarcharReadNormalization] = None

  // Post-scan guards that a scan returning rows evaluates on raw columns before it normalizes,
  // which can fail, e.g. on an overlength string or a duplicate map key, so that it does not
  // normalize the rows they reject. A batch scan ignores them; for top-level padding, which
  // cannot fail, they only spare a row scan from padding those rows. Whether a scan returns
  // batches does not depend on them.
  def preNormalizationFilters: Seq[Expression] = Nil
  // Whether this scan's bucketing is disabled. The flag is frozen at planning:
  // FileSourceStrategy sets it from `spark.sql.sources.bucketing.enabled` and where the scan
  // normalizes a bucket column (SPARK-62526). DisableUnnecessaryBucketedScan may later disable a
  // scan the query plan does not need bucketed (see that rule). `bucketedScan` no longer reads
  // the live config, so a caller that builds a scan directly must set this from the config; the
  // `false` default means bucketed whatever the live config.
  def disableBucketedScan: Boolean
  // The output attributes whose values the scan normalizes, see [[CharVarcharReadNormalization]].
  def normalizedAttributeIds: Set[ExprId] = Set.empty
  // Bucket ids for bucket pruning.
  def optionalBucketSet: Option[BitSet]
  // Number of coalesced buckets.
  def optionalNumCoalescedBuckets: Option[Int]
  // Output attributes of the scan, including data attributes and partition attributes.
  def output: Seq[Attribute]
  // Predicates to use for partition pruning.
  def partitionFilters: Seq[Expression]
  // The file-based relation to scan.
  def relation: HadoopFsRelation
  // Required schema of the underlying relation, excluding partition columns.
  def requiredSchema: StructType
  // Identifier for the table in the metastore.
  def tableIdentifier: Option[TableIdentifier]
  // When true, the `MarkSingleTaskExecution` optimizer rule has marked this scan's plan shape as a
  // candidate for single-task execution. The scan is only actually executed in a single task when
  // it additionally passes the file count and size thresholds (see `useSingleTaskExecution`).
  def markedForSingleTaskExecution: Boolean

  /**
   * Whether this file scan should run in a single task, reporting a `SinglePartition` output
   * partitioning so that a following shuffle can be elided. This is true when the plan shape was
   * marked eligible by the optimizer and the statically-selected files fall within the configured
   * count and size bounds. Bucketed scans are excluded: they report a `HashPartitioning` over the
   * bucket columns, which coalescing to a single partition would invalidate. It relies on
   * `selectedPartitions`, so it must not be evaluated before the scan's file listing is available.
   */
  lazy val useSingleTaskExecution: Boolean = {
    if (!markedForSingleTaskExecution || bucketedScan) {
      false
    } else {
      val sqlConf = getSqlConf(relation.sparkSession)
      val minNumFiles = sqlConf.getConf(SQLConf.SINGLE_TASK_EXECUTION_MIN_NUM_FILES)
      val maxNumFiles = sqlConf.getConf(SQLConf.SINGLE_TASK_EXECUTION_MAX_NUM_FILES)
      val minNumBytes = sqlConf.getConf(SQLConf.SINGLE_TASK_EXECUTION_MIN_NUM_BYTES)
      val maxPartitionBytes = sqlConf.getConf(SQLConf.FILES_MAX_PARTITION_BYTES)
      val numFiles = selectedPartitions.totalNumberOfFiles
      val numBytes = selectedPartitions.totalFileSize
      numFiles >= minNumFiles && numFiles <= maxNumFiles &&
        numBytes >= minNumBytes && numBytes <= maxPartitionBytes
    }
  }


  lazy val fileConstantMetadataColumns: Seq[AttributeReference] = output.collect {
    // Collect metadata columns to be handled outside of the scan by appending constant columns.
    case FileSourceConstantMetadataAttribute(attr) => attr
  }

  override def vectorTypes: Option[Seq[String]] =
    relation.fileFormat.vectorTypes(
      requiredSchema = requiredSchema,
      partitionSchema = relation.partitionSchema,
      getSqlConf(relation.sparkSession)).map { vectorTypes =>
        vectorTypes ++
          // for column-based file format, append metadata column's vector type classes if any
          fileConstantMetadataColumns.map { _ => classOf[ConstantColumnVector].getName }
      }

  lazy val driverMetrics = Map(
    "numFiles" -> SQLMetrics.createMetric(sparkContext, "number of files read"),
    "metadataTime" -> SQLMetrics.createTimingMetric(sparkContext, "metadata time"),
    "filesSize" -> SQLMetrics.createSizeMetric(sparkContext, "size of files read")
  ) ++ {
    if (relation.partitionSchema.nonEmpty) {
      Map(
        "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions read"),
        "pruningTime" ->
          SQLMetrics.createTimingMetric(sparkContext, "dynamic partition pruning time"))
    } else {
      Map.empty[String, SQLMetric]
    }
  } ++ staticMetrics

  /**
   * Send the driver-side metrics. Before calling this function, selectedPartitions has
   * been initialized. See SPARK-26327 for more details.
   */
  protected def sendDriverMetrics(): Unit = {
    val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    SQLMetrics.postDriverMetricUpdates(sparkContext, executionId, driverMetrics.values.toSeq)
  }

  protected def isDynamicPruningFilter(e: Expression): Boolean =
    e.exists(_.isInstanceOf[PlanExpression[_]])


  // This field will be accessed during planning (e.g., `outputPartitioning` relies on it), and can
  // only use static filters.
  @transient lazy val selectedPartitions: ScanFileListing = {
    val optimizerMetadataTimeNs = relation.location.metadataOpsTimeNs.getOrElse(0L)
    val startTime = System.nanoTime()
    // The filters may contain subquery expressions which can't be evaluated during planning.
    // Here we filter out subquery expressions and get the static data/partition filters, so that
    // they can be used to do pruning at the planning phase.
    val staticDataFilters = dataFilters.filterNot(isDynamicPruningFilter)
    val staticPartitionFilters = partitionFilters.filterNot(isDynamicPruningFilter)
    // binaryFile produces a row for the file itself, even when its content is empty.
    val partitionDirectories = (relation.fileFormat, relation.location) match {
      case (_: BinaryFileFormat, index: PartitioningAwareFileIndex) =>
        index.listFiles(staticPartitionFilters, staticDataFilters, includeEmptyFiles = true)
      case (_: BinaryFileFormat, index: CatalogFileIndex) =>
        index.filterPartitions(staticPartitionFilters)
          .listFiles(Nil, staticDataFilters, includeEmptyFiles = true)
      case (_, index) =>
        index.listFiles(staticPartitionFilters, staticDataFilters)
    }
    val fileListing = GenericScanFileListing(partitionDirectories.toArray)
    setFilesNumAndSizeMetric(fileListing, static = true)
    val timeTakenMs = NANOSECONDS.toMillis(
      (System.nanoTime() - startTime) + optimizerMetadataTimeNs)
    driverMetrics("metadataTime").set(timeTakenMs)
    fileListing
  }

  // We can only determine the actual partitions at runtime when a dynamic partition filter is
  // present. This is because such a filter relies on information that is only available at run
  // time (for instance the keys used in the other side of a join).
  @transient protected lazy val dynamicallySelectedPartitions: ScanFileListing = {
    val dynamicDataFilters = dataFilters.filter(isDynamicPruningFilter)
    val dynamicPartitionFilters = partitionFilters.filter(isDynamicPruningFilter)

    if (dynamicPartitionFilters.nonEmpty) {
      val startTime = System.nanoTime()
      // call the file index for the files matching all filters except dynamic partition filters
      val predicate = dynamicPartitionFilters.reduce(And)
      val partitionColumns = relation.partitionSchema
      val boundPredicate = Predicate.create(predicate.transform {
        case a: AttributeReference =>
          val index = partitionColumns.indexWhere(a.name == _.name)
          BoundReference(index, partitionColumns(index).dataType, nullable = true)
      }, Nil)
      val returnedFiles = selectedPartitions.filterAndPruneFiles(
          boundPredicate, dynamicDataFilters)
      setFilesNumAndSizeMetric(returnedFiles, false)
      val timeTakenMs = NANOSECONDS.toMillis(System.nanoTime() - startTime)
      driverMetrics("pruningTime").set(timeTakenMs)
      returnedFiles
    } else {
      selectedPartitions
    }
  }

  private def toAttribute(colName: String): Option[Attribute] =
    output.find(_.name == colName)

  // exposed for testing
  lazy val bucketedScan: Boolean = {
    // The bucketing decision is frozen into `disableBucketedScan` at planning: FileSourceStrategy
    // sets it from `spark.sql.sources.bucketing.enabled` (true when bucketing is off and the scan
    // reads every bucket column) and where the scan normalizes a bucket column (SPARK-62526), so a
    // scan rebuilt after planning (the copy PlanAdaptiveDynamicPruningFilters makes at AQE stage
    // creation) keeps the decision the plan was built with instead of re-reading the live config
    // (SPARK-60610).
    if (relation.bucketSpec.isDefined && !disableBucketedScan) {
      val spec = relation.bucketSpec.get
      val bucketColumns = spec.bucketColumnNames.flatMap(n => toAttribute(n))
      bucketColumns.size == spec.bucketColumnNames.size
    } else {
      false
    }
  }

  override lazy val (outputPartitioning, outputOrdering): (Partitioning, Seq[SortOrder]) = {
    if (bucketedScan) {
      // For bucketed columns:
      // -----------------------
      // `HashPartitioning` would be used only when:
      // 1. ALL the bucketing columns are being read from the table
      //
      // For sorted columns:
      // ---------------------
      // Sort ordering should be used when ALL these criteria's match:
      // 1. `HashPartitioning` is being used
      // 2. A prefix (or all) of the sort columns are being read from the table.
      //
      // Sort ordering would be over the prefix subset of `sort columns` being read
      // from the table.
      // e.g.
      // Assume (col0, col2, col3) are the columns read from the table
      // If sort columns are (col0, col1), then sort ordering would be considered as (col0)
      // If sort columns are (col1, col0), then sort ordering would be empty as per rule #2
      // above
      val spec = relation.bucketSpec.get
      val bucketColumns = spec.bucketColumnNames.flatMap(n => toAttribute(n))
      val numPartitions = optionalNumCoalescedBuckets.getOrElse(spec.numBuckets)
      val partitioning = HashPartitioning(bucketColumns, numPartitions)
      // A normalized sort column is ordered by its stored values, not by the padded ones.
      val normalizedIds = normalizedAttributeIds
      val sortColumns = spec.sortColumnNames.map(x => toAttribute(x))
        .takeWhile(x => x.isDefined && !normalizedIds.contains(x.get.exprId)).map(_.get)
      val shouldCalculateSortOrder =
        conf.getConf(SQLConf.LEGACY_BUCKETED_TABLE_SCAN_OUTPUT_ORDERING) &&
          sortColumns.nonEmpty

      val sortOrder = if (shouldCalculateSortOrder) {
        // In case of bucketing, its possible to have multiple files belonging to the
        // same bucket in a given relation. Each of these files are locally sorted
        // but those files combined together are not globally sorted. Given that,
        // the RDD partition will not be sorted even if the relation has sort columns set
        // Current solution is to check if all the buckets have a single file in it
        val singleFilePartitions = selectedPartitions.bucketsContainSingleFile

        // TODO SPARK-24528 Sort order is currently ignored if buckets are coalesced.
        if (singleFilePartitions && optionalNumCoalescedBuckets.isEmpty) {
          // TODO Currently Spark does not support writing columns sorting in descending order
          // so using Ascending order. This can be fixed in future
          sortColumns.map(attribute => SortOrder(attribute, Ascending))
        } else {
          Nil
        }
      } else {
        Nil
      }
      (partitioning, sortOrder)
    } else if (useSingleTaskExecution) {
      (SinglePartition, Nil)
    } else {
      (UnknownPartitioning(0), Nil)
    }
  }

  private def translateToV1Filters(
      dataFilters: Seq[Expression],
      replaceScalarSubqueries: Expression => Expression): Seq[Filter] = {
    // Replace scalar subquery to literal so that `DataSourceStrategy.translateFilter` can
    // support translating it.
    val scalarSubqueryReplaced = dataFilters.map(replaceScalarSubqueries)

    val supportNestedPredicatePushdown = DataSourceUtils.supportNestedPredicatePushdown(relation)
    // `dataFilters` should not include any constant metadata col filters
    // because the metadata struct has been flatted in FileSourceStrategy
    // and thus metadata col filters are invalid to be pushed down. Metadata that is generated
    // during the scan can be used for filters.
    scalarSubqueryReplaced.filterNot(_.references.exists {
      case FileSourceConstantMetadataAttribute(_) => true
      case _ => false
    }).flatMap(DataSourceStrategy.translateFilter(_, supportNestedPredicatePushdown))
  }

  // This field may execute subquery expressions and should not be accessed during planning.
  @transient
  protected lazy val pushedDownFilters: Seq[Filter] =
    translateToV1Filters(dataFilters, execution.ScalarSubquery.replaceWithLiterals)

  override lazy val metadata: Map[String, String] = {
    def seqToString(seq: Seq[Any]) = seq.mkString("[", ", ", "]")
    val location = relation.location
    val locationDesc =
      location.getClass.getSimpleName +
        Utils.buildLocationMetadata(location.rootPaths, maxMetadataValueLength)
    // `metadata` is accessed during planning and the scalar subquery is not executed yet. Here
    // we get the pretty string of the scalar subquery, for display purpose only. A filter with an
    // `In` that has a scalar subquery in its list is not displayed, since the values of an `In`
    // are converted to the type of its column, which the string does not have. A field read out
    // of a subquery that `MergeSubplans` merged with others gets the string as a whole, since the
    // string has no field to read.
    val pushedFiltersForDisplay = translateToV1Filters(
      dataFilters.filterNot(_.exists {
        case in: In => in.list.exists(_.exists(_.isInstanceOf[execution.ScalarSubquery]))
        case _ => false
      }),
      _.transform {
        case GetStructField(s: execution.ScalarSubquery, _, _) =>
          Literal("ScalarSubquery#" + s.exprId.id)
        case s: execution.ScalarSubquery => Literal("ScalarSubquery#" + s.exprId.id)
      })
    val metadata =
      Map(
        "Format" -> relation.fileFormat.toString,
        "ReadSchema" -> requiredSchema.catalogString,
        "Batched" -> supportsColumnar.toString,
        "PartitionFilters" -> seqToString(partitionFilters),
        "PushedFilters" -> seqToString(pushedFiltersForDisplay),
        "DataFilters" -> seqToString(dataFilters),
        "Location" -> locationDesc) ++
      // Only when there are some, since `simpleString` would render an empty entry too.
      Option.when(storageFilters.nonEmpty)("StorageFilters" -> seqToString(storageFilters)) ++
      // Only for a scan that normalizes CHAR/VARCHAR values, which has no projection to show it.
      normalization.map { norm =>
        "ReadSideNormalization" ->
          s"${norm.mode}(${norm.columns.map(column => output(column.ordinal).name).mkString(", ")})"
      } ++
      // Only for a scan that returns rows, since a batch scan does not evaluate them.
      Option.when(preNormalizationFilters.nonEmpty && !supportsColumnar)(
        "PreNormalizationFilters" -> seqToString(preNormalizationFilters))

    relation.bucketSpec.map { spec =>
      val bucketedKey = "Bucketed"
      if (bucketedScan) {
        val numSelectedBuckets = optionalBucketSet.map { b =>
          b.cardinality()
        } getOrElse {
          spec.numBuckets
        }
        metadata ++ Map(
          bucketedKey -> "true",
          "SelectedBucketsCount" -> (s"$numSelectedBuckets out of ${spec.numBuckets}" +
            optionalNumCoalescedBuckets.map { b => s" (Coalesced to $b)"}.getOrElse("")))
      } else if (!getSqlConf(relation.sparkSession).bucketingEnabled) {
        metadata + (bucketedKey -> "false (disabled by configuration)")
      } else if (disableBucketedScan) {
        metadata + (bucketedKey -> "false (disabled by query planner)")
      } else {
        metadata + (bucketedKey -> "false (bucket column(s) not read)")
      }
    } getOrElse {
      metadata
    }
  }

  override def verboseStringWithOperatorId(): String = {
    val metadataStr = metadata.toSeq.sorted.filterNot {
      case (_, value) if (value.isEmpty || value.equals("[]")) => true
      case (key, _) if (key.equals("DataFilters") || key.equals("Format")) => true
      case (_, _) => false
    }.map {
      case (key, _) if (key.equals("Location")) =>
        val location = relation.location
        val numPaths = location.rootPaths.length
        val abbreviatedLocation = if (numPaths <= 1) {
          location.rootPaths.mkString("[", ", ", "]")
        } else {
          "[" + location.rootPaths.head + s", ... ${numPaths - 1} entries]"
        }
        s"$key: ${location.getClass.getSimpleName} ${redact(abbreviatedLocation)}"
      case (key, value) => s"$key: ${redact(value)}"
    }

    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Output", output)}
       |${metadataStr.mkString("\n")}
       |""".stripMargin
  }

  override def metrics: Map[String, SQLMetric] = scanMetrics

  /** SQL metrics generated only for scans using dynamic partition pruning. */
  protected lazy val staticMetrics = if (partitionFilters.exists(isDynamicPruningFilter)) {
    Map("staticFilesNum" -> SQLMetrics.createMetric(sparkContext, "static number of files read"),
      "staticFilesSize" -> SQLMetrics.createSizeMetric(sparkContext, "static size of files read"))
  } else {
    Map.empty[String, SQLMetric]
  }

  /** Helper for computing total number and size of files in selected partitions. */
  private def setFilesNumAndSizeMetric(partitions: ScanFileListing, static: Boolean): Unit = {
    val filesNum = partitions.totalNumberOfFiles
    val filesSize = partitions.totalFileSize
    if (!static || !partitionFilters.exists(isDynamicPruningFilter)) {
      driverMetrics("numFiles").set(filesNum)
      driverMetrics("filesSize").set(filesSize)
    } else {
      driverMetrics("staticFilesNum").set(filesNum)
      driverMetrics("staticFilesSize").set(filesSize)
    }
    if (relation.partitionSchema.nonEmpty) {
      driverMetrics("numPartitions").set(partitions.partitionCount)
    }
  }

  private lazy val scanMetrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows")
  ) ++ {
    // Tracking scan time has overhead, we can't afford to do it for each row, and can only do
    // it for each batch.
    if (supportsColumnar) {
      Some("scanTime" -> SQLMetrics.createTimingMetric(sparkContext, "scan time"))
    } else {
      None
    }
  } ++ storageFilterMetrics ++ driverMetrics

  // The format creates these, and this node carries them into `metrics` for the SQL UI.
  protected lazy val storageFilterMetrics: Map[String, SQLMetric] = if (storageFilters.nonEmpty) {
    relation.fileFormat.storageFilterMetrics(sparkContext)
  } else {
    Map.empty
  }

  /**
   * A file listing that represents a file list as an array of [[PartitionDirectory]]. This extends
   * [[ScanFileListing]] in order to access methods for computing partition sizes and so forth.
   * This is the default file listing class used for all table formats.
   */
  private case class GenericScanFileListing(partitionDirectories: Array[PartitionDirectory])
    extends ScanFileListing {

    override def partitionCount: Int = partitionDirectories.length

    override def totalFileSize: Long = partitionDirectories.map(_.files.map(_.getLen).sum).sum

    override def totalNumberOfFiles: Long = partitionDirectories.map(_.files.length).sum.toLong

    override def filterAndPruneFiles(
        boundPredicate: BasePredicate,
        dynamicFileFilters: Seq[Expression]): ScanFileListing = {
      val filteredPartitions = partitionDirectories.filter(p => boundPredicate.eval(p.values))
      val prunedPartitions = if (dynamicFileFilters.nonEmpty) {
        val filePruningRunner = new FilePruningRunner(dynamicFileFilters)
        filteredPartitions.map(filePruningRunner.prune)
      } else {
        filteredPartitions
      }
      GenericScanFileListing(prunedPartitions)
    }

    override def toPartitionArray: Array[PartitionedFile] = {
      partitionDirectories.flatMap { p =>
        p.files.map { f =>
          PartitionedFileUtil.getPartitionedFile(f, f.getPath, p.values, 0, f.getLen)
        }
      }
    }

    override def calculateTotalPartitionBytes: Long = {
      val openCostInBytes = getSqlConf(relation.sparkSession).filesOpenCostInBytes
      partitionDirectories.flatMap(_.files.map(_.getLen + openCostInBytes)).sum
    }

    override def filePartitionIterator: Iterator[ListingPartition] = {
      partitionDirectories.iterator.map { partitionDirectory =>
        ListingPartition(
          partitionDirectory.values,
          partitionDirectory.files.size,
          partitionDirectory.files.iterator)
      }
    }

    override def bucketsContainSingleFile: Boolean = {
      val files = partitionDirectories.flatMap(_.files)
      val bucketToFilesGrouping =
        files.map(_.getPath.getName).groupBy(file => BucketingUtils.getBucketId(file))
      bucketToFilesGrouping.forall(p => p._2.length <= 1)
    }
  }
}

/**
 * Physical plan node for scanning data from HadoopFsRelations.
 *
 * @param relation The file-based relation to scan.
 * @param output Output attributes of the scan, including data attributes and partition attributes.
 * @param requiredSchema Required schema of the underlying relation, excluding partition columns.
 * @param partitionFilters Predicates to use for partition pruning.
 * @param optionalBucketSet Bucket ids for bucket pruning.
 * @param optionalNumCoalescedBuckets Number of coalesced buckets.
 * @param dataFilters Filters on non-partition columns.
 * @param tableIdentifier Identifier for the table in the metastore.
 * @param disableBucketedScan Whether bucketing is disabled for this scan, frozen at planning.
 *                            FileSourceStrategy sets it from `spark.sql.sources.bucketing.enabled`
 *                            and where the scan normalizes a bucket column (SPARK-62526), and
 *                            DisableUnnecessaryBucketedScan may later disable a scan the query
 *                            plan does not need bucketed (see that rule). A caller building a scan
 *                            directly must set it from the config; the `false` default means
 *                            bucketed whatever the live config.
 * @param storageFilters Filters evaluated by the storage layer (e.g. parquet reader) to drive
 *                       value-column IO pruning based on key-column evaluation. May contain
 *                       subqueries, which `preparedStorageFilters` materializes on the driver.
 * @param normalization The normalization of the CHAR/VARCHAR values that the scan returns.
 * @param preNormalizationFilters Guards that a scan returning rows evaluates on raw values
 *                                before it normalizes them: the leading steps, conjuncts and null
 *                                checks, of the filter above the scan, in the order in which that
 *                                filter would evaluate them over the normalization computed below
 *                                it, as without scan normalization. That is its whole-stage
 *                                compiled order when the planner predicts that it compiles, and
 *                                its written order otherwise (see `interpretedGuards`). The
 *                                `FilterExec` above a row scan reads normalized columns, which
 *                                cannot raise, so its own order can differ. The guards end at the
 *                                first step that is nondeterministic, holds a subquery, or reads
 *                                a normalized value. A null check on a normalized top-level
 *                                column, or on a nested value that the other conjuncts imply,
 *                                reads only the raw value. A scan that pads top-level
 *                                CHAR values also takes the later such steps on raw columns, past
 *                                steps that read a padded value, up to the first step that can
 *                                raise, is nondeterministic or holds a subquery. A guard that can
 *                                be NULL is wrapped so that a NULL drops the row only where the
 *                                filter would. A scan that returns batches ignores them. Only set
 *                                together with `normalization`.
 * @param filtersBeforeChecks Whether the filter starts with a conjunct that can be evaluated
 *                            unconditionally using only columns that `normalization` leaves raw.
 *                            Null checks implied by another conjunct neither count as a raw
 *                            filter nor end the run of raw filters. If `filtersBeforeChecks` is
 *                            true, a scan that checks top-level values returns rows. See
 *                            `FileSourceStrategy.hasFiltersBeforeChecks` and
 *                            `CharVarcharReadNormalization.supportsColumnar`.
 * @param filterCompiles Whether whole-stage code generation compiles the filter above the scan,
 *                       as predicted when the scan is planned. A scan that checks top-level
 *                       values returns rows when it does not, so that its guards drop the rows
 *                       an earlier conjunct rejects before it checks them, see
 *                       `CharVarcharReadNormalization.supportsColumnar`.
 * @param interpretedGuards The raw row filters to use outside a compiled filter, if they differ
 *                          from `preNormalizationFilters`. Some(Nil) means no guards in that mode.
 */
case class FileSourceScanExec(
    @transient override val relation: HadoopFsRelation,
    @transient stream: Option[SparkDataStream],
    override val output: Seq[Attribute],
    override val requiredSchema: StructType,
    override val partitionFilters: Seq[Expression],
    override val optionalBucketSet: Option[BitSet],
    override val optionalNumCoalescedBuckets: Option[Int],
    override val dataFilters: Seq[Expression],
    override val tableIdentifier: Option[TableIdentifier],
    override val disableBucketedScan: Boolean = false,
    override val markedForSingleTaskExecution: Boolean = false,
    override val storageFilters: Seq[Expression] = Nil,
    override val normalization: Option[CharVarcharReadNormalization] = None,
    override val preNormalizationFilters: Seq[Expression] = Nil,
    filtersBeforeChecks: Boolean = false,
    filterCompiles: Boolean = true,
    interpretedGuards: Option[Seq[Expression]] = None)
  extends FileSourceScanLike {

  override def normalizedAttributeIds: Set[ExprId] =
    normalization.toSeq.flatMap(_.columns.map(column => output(column.ordinal).exprId)).toSet

  // Whether the scan returns batches whose CHAR/VARCHAR values it normalizes when they are read.
  private[execution] def normalizesColumnarValues: Boolean =
    normalization.nonEmpty && supportsColumnar

  // Whether such a read can also fail, as a check of a value's length can.
  private[execution] def checksColumnarValues: Boolean =
    normalization.exists(_.mode == CharVarcharReadMode.Check) && supportsColumnar

  override def vectorTypes: Option[Seq[String]] = super.vectorTypes.map { types =>
    normalization.fold(types) { norm =>
      norm.columns.foldLeft(types) { (result, column) =>
        result.updated(column.ordinal, classOf[CharVarcharColumnVector].getName)
      }
    }
  }

  // Note that some vals referring the file-based relation are lazy intentionally
  // so that this plan can be canonicalized on executor side too. See SPARK-23731.
  //
  // The decision is also kept in a tag, which a copy of this node takes over. The transitions
  // around this node are planned against it, and a copy made after them, such as the one
  // `ReuseExchangeAndSubquery` makes when it rewrites a dynamic pruning filter, would otherwise
  // decide again from the conf at the time it is first asked.
  override lazy val supportsColumnar: Boolean =
    getTagValue(FileSourceScanExec.SUPPORTS_COLUMNAR).getOrElse {
      val conf = getSqlConf(relation.sparkSession)
      // Only output columnar if there is WSCG to read it.
      val requiredWholeStageCodegenSettings =
        conf.wholeStageEnabled && !WholeStageCodegenExec.isTooManyFields(conf, schema)
      val decision = requiredWholeStageCodegenSettings &&
        normalization.forall(CharVarcharColumnVector.canWrap(
          relation.fileFormat, _, filtersBeforeChecks, filterCompiles)) &&
        relation.fileFormat.supportBatch(relation.sparkSession, schema)
      setTagValue(FileSourceScanExec.SUPPORTS_COLUMNAR, decision)
      decision
    }

  private lazy val needsUnsafeRowConversion: Boolean = {
    if (relation.fileFormat.isInstanceOf[ParquetSource]) {
      conf.parquetVectorizedReaderEnabled
    } else {
      false
    }
  }

  // The file RDD before the normalization of CHAR/VARCHAR values, which the cache inspects.
  private[sql] lazy val fileRDD: RDD[InternalRow] = {
    val options = relation.options +
      (FileFormat.OPTION_RETURNING_BATCH -> supportsColumnar.toString)
    // The storage-filter entry point is only asked when there is something to push, so a format
    // that customizes `buildReaderWithPartitionValues` keeps it on every other query. Each builder
    // gets a conf of its own, so a declining builder's setup cannot reach the fallback.
    val storageFilterReader = if (preparedStorageFilters.isEmpty) {
      None
    } else {
      relation.fileFormat.buildReaderWithStorageFilters(
        sparkSession = relation.sparkSession,
        dataSchema = relation.dataSchema,
        partitionSchema = relation.partitionSchema,
        requiredSchema = requiredSchema,
        filters = pushedDownFilters,
        storageFilters = preparedStorageFilters,
        options = options,
        hadoopConf = getHadoopConf(relation.sparkSession, relation.options),
        storageFilterMetrics = storageFilterMetrics)
    }
    val readFile: (PartitionedFile) => Iterator[InternalRow] =
      storageFilterReader.getOrElse {
        relation.fileFormat.buildReaderWithPartitionValues(
          sparkSession = relation.sparkSession,
          dataSchema = relation.dataSchema,
          partitionSchema = relation.partitionSchema,
          requiredSchema = requiredSchema,
          filters = pushedDownFilters,
          options = options,
          hadoopConf = getHadoopConf(relation.sparkSession, relation.options))
      }

    val readRDD = if (bucketedScan) {
      createBucketedReadRDD(relation.bucketSpec.get, readFile, dynamicallySelectedPartitions)
    } else {
      createReadRDD(readFile, dynamicallySelectedPartitions)
    }
    sendDriverMetrics()
    readRDD
  }

  // The batch view normalizes strings on access, without buffering their padded bytes. The row
  // projection is not thread-safe, so each partition creates its own and applies it only after
  // the pre-normalization filters have discarded rows on their raw values.
  lazy val inputRDD: RDD[InternalRow] =
    normalizedRDD(interpretedGuards.getOrElse(preNormalizationFilters))

  private def normalizedRDD(guards: Seq[Expression]): RDD[InternalRow] = normalization match {
    case Some(norm) if supportsColumnar =>
      fileRDD.asInstanceOf[RDD[ColumnarBatch]].mapPartitionsInternal { batches =>
        val columns = norm.columnarFunctions
        batches.map(batch => CharVarcharColumnVector.wrapBatch(batch, columns))
      }.asInstanceOf[RDD[InternalRow]]
    case Some(norm) =>
      val condition = guards.reduceOption(And)
      fileRDD.mapPartitionsWithIndexInternal { (index, iter) =>
        val projection = norm.rowProjection(output)
        projection.initialize(index)
        val rows = condition.fold(iter) { guard =>
          val predicate = Predicate.create(guard, output)
          predicate.initialize(index)
          iter.filter(predicate.eval)
        }
        rows.map(row => projection(row): InternalRow)
      }
    case None => fileRDD
  }

  // The storage filters with their scalar subqueries materialized, bound to `requiredSchema`.
  // `output` is `readDataColumns ++ generatedMetadataColumns ++ storageFilterCheckedColumn ++
  // partitionColumns ++ constantMetadataColumns`, and `requiredSchema` is the first three groups,
  // so its fields are the first `requiredSchema.length` attributes of `output`. Subqueries must
  // be prepared before this is forced, as for `pushedDownFilters`. The conf is not checked again
  // here, since it decides at planning time whether a scan gets storage filters at all.
  @transient
  protected lazy val preparedStorageFilters: Seq[Expression] = {
    val requestedDataAttrs = output.take(requiredSchema.length)
    storageFilters.map { expr =>
      BindReferences.bindReference(
        StorageFilterPlanning.withSubqueryResults(expr), requestedDataAttrs)
    }
  }

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    inputRDD :: Nil
  }

  /**
   * The input RDD, coalesced to a single partition when this scan runs in single-task mode. This
   * enforces the `SinglePartition` output partitioning reported by `outputPartitioning`, which is
   * estimated from the statically-selected files and may not correspond exactly to the number of
   * partitions the input RDD produces after dynamic pruning. Coalescing here keeps the query
   * correct in either case.
   */
  private[spark] lazy val maybeCoalesceInputRDD: RDD[InternalRow] = maybeCoalesce(inputRDD)

  private def maybeCoalesce(rdd: RDD[InternalRow]): RDD[InternalRow] = {
    if (useSingleTaskExecution && rdd.getNumPartitions > 1) {
      rdd.coalesce(1)
    } else if (useSingleTaskExecution && rdd.getNumPartitions == 0) {
      // All files were pruned away; produce a single empty partition to match `SinglePartition`.
      sparkContext.parallelize[InternalRow](Nil, 1)
    } else {
      rdd
    }
  }

  protected override def doExecute(): RDD[InternalRow] = executeRows(maybeCoalesceInputRDD)

  // `executeQuery` waits for the subqueries of this scan. It runs outside the initializer of the
  // lazy value, which holds the monitor of this scan, so the wait does not hold it.
  private def compiledFilterRDD: RDD[InternalRow] = executeQuery(compiledFilterRows)

  private lazy val compiledFilterRows: RDD[InternalRow] =
    executeRows(maybeCoalesce(normalizedRDD(preNormalizationFilters)))

  private def executeRows(input: RDD[InternalRow]): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    // The projection of the normalization returns UnsafeRows already.
    if (needsUnsafeRowConversion && normalization.isEmpty) {
      input.mapPartitionsWithIndexInternal { (index, iter) =>
        val toUnsafe = UnsafeProjection.create(schema)
        toUnsafe.initialize(index)
        iter.map { row =>
          numOutputRows += 1
          toUnsafe(row)
        }
      }
    } else {
      input.mapPartitionsInternal { iter =>
        iter.map { row =>
          numOutputRows += 1
          row
        }
      }
    }
  }

  protected override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val numOutputRows = longMetric("numOutputRows")
    val scanTime = longMetric("scanTime")
    maybeCoalesceInputRDD.asInstanceOf[RDD[ColumnarBatch]].mapPartitionsInternal { batches =>
      new Iterator[ColumnarBatch] {

        override def hasNext: Boolean = {
          // The `FileScanRDD` returns an iterator which scans the file during the `hasNext` call.
          val startNs = System.nanoTime()
          val res = batches.hasNext
          scanTime += NANOSECONDS.toMillis(System.nanoTime() - startNs)
          res
        }

        override def next(): ColumnarBatch = {
          val batch = batches.next()
          numOutputRows += batch.numRows()
          batch
        }
      }
    }
  }

  override val nodeNamePrefix: String = "File"

  /**
   * Create an RDD for bucketed reads.
   * The non-bucketed variant of this function is [[createReadRDD]].
   *
   * The algorithm is pretty simple: each RDD partition being returned should include all the files
   * with the same bucket id from all the given Hive partitions.
   *
   * @param bucketSpec the bucketing spec.
   * @param readFile a function to read each (part of a) file.
   * @param selectedPartitions Hive-style partition that are part of the read.
   */
  private def createBucketedReadRDD(
      bucketSpec: BucketSpec,
      readFile: (PartitionedFile) => Iterator[InternalRow],
      selectedPartitions: ScanFileListing): RDD[InternalRow] = {
    logInfo(log"Planning with ${MDC(COUNT, bucketSpec.numBuckets)} buckets")
    val partitionArray = selectedPartitions.toPartitionArray
    val filesGroupedToBuckets = partitionArray.groupBy { f =>
      BucketingUtils
        .getBucketId(f.toPath.getName)
        .getOrElse(throw QueryExecutionErrors.invalidBucketFile(f.urlEncodedPath))
    }

    val prunedFilesGroupedToBuckets = if (optionalBucketSet.isDefined) {
      val bucketSet = optionalBucketSet.get
      filesGroupedToBuckets.filter {
        f => bucketSet.get(f._1)
      }
    } else {
      filesGroupedToBuckets
    }

    val filePartitions = optionalNumCoalescedBuckets.map { numCoalescedBuckets =>
      logInfo(log"Coalescing to ${MDC(COUNT, numCoalescedBuckets)} buckets")
      val coalescedBuckets = prunedFilesGroupedToBuckets.groupBy(_._1 % numCoalescedBuckets)
      Seq.tabulate(numCoalescedBuckets) { bucketId =>
        val partitionedFiles = coalescedBuckets.get(bucketId).map {
          _.values.flatten.toArray
        }.getOrElse(Array.empty)
        FilePartition(bucketId, partitionedFiles)
      }
    }.getOrElse {
      Seq.tabulate(bucketSpec.numBuckets) { bucketId =>
        FilePartition(bucketId, prunedFilesGroupedToBuckets.getOrElse(bucketId, Array.empty))
      }
    }

    new FileScanRDD(relation.sparkSession, readFile, filePartitions,
      new StructType(requiredSchema.fields ++ relation.partitionSchema.fields),
      fileConstantMetadataColumns, relation.fileFormat.fileConstantMetadataExtractors,
      new FileSourceOptions(CaseInsensitiveMap(relation.options)))
  }

  /**
   * Partition count of the scan's output RDD when no dynamic pruning filter is present, computed
   * without materializing `inputRDD` (which builds reader closures and posts driver metrics before
   * an execution ID is active) or caching splits for [[createReadRDD]] (so execution still uses
   * the live `leafNodeDefaultParallelism`).
   */
  private[sql] def staticNumPartitions: Option[Int] = {
    if (partitionFilters.exists(isDynamicPruningFilter) ||
        dataFilters.exists(isDynamicPruningFilter)) {
      None
    } else if (useSingleTaskExecution) {
      Some(1)
    } else if (bucketedScan) {
      Some(optionalNumCoalescedBuckets.getOrElse(relation.bucketSpec.get.numBuckets))
    } else {
      Some(computeReadPartitions(selectedPartitions, logSplitPlanning = false).size)
    }
  }

  private def computeReadPartitions(
      selectedPartitions: ScanFileListing,
      logSplitPlanning: Boolean): Seq[FilePartition] = {
    val openCostInBytes = getSqlConf(relation.sparkSession).filesOpenCostInBytes
    val maxSplitBytes =
      FilePartition.maxSplitBytes(relation.sparkSession, selectedPartitions)
    if (logSplitPlanning) {
      logInfo(log"Planning scan with bin packing, max size: " +
        log"${MDC(MAX_SPLIT_BYTES, maxSplitBytes)} bytes, open cost is considered as scanning " +
        log"${MDC(OPEN_COST_IN_BYTES, openCostInBytes)} bytes.")
    }

    // Filter files with bucket pruning if possible
    val bucketingEnabled = getSqlConf(relation.sparkSession).bucketingEnabled
    val shouldProcess: Path => Boolean = optionalBucketSet match {
      case Some(bucketSet) if bucketingEnabled =>
        // Do not prune the file if bucket file name is invalid
        filePath => BucketingUtils.getBucketId(filePath.getName).forall(bucketSet.get)
      case _ =>
        _ => true
    }

    val splitFiles = selectedPartitions.filePartitionIterator.flatMap { partition =>
      val ListingPartition(partitionVals, _, fileStatusIterator) = partition
      fileStatusIterator.flatMap { file =>
        // getPath() is very expensive so we only want to call it once in this block:
        val filePath = file.getPath
        if (shouldProcess(filePath)) {
          val isSplitable = relation.fileFormat.isSplitable(
              relation.sparkSession, relation.options, filePath)
          PartitionedFileUtil.splitFiles(
            file = file,
            filePath = filePath,
            isSplitable = isSplitable,
            maxSplitBytes = maxSplitBytes,
            partitionValues = partitionVals
          )
        } else {
          Seq.empty
        }
      }
    }.toArray.sortBy(_.length)(implicitly[Ordering[Long]].reverse)

    FilePartition
      .getFilePartitions(relation.sparkSession, splitFiles.toImmutableArraySeq, maxSplitBytes)
  }

  /**
   * Create an RDD for non-bucketed reads.
   * The bucketed variant of this function is [[createBucketedReadRDD]].
   *
   * @param readFile a function to read each (part of a) file.
   * @param selectedPartitions Hive-style partition that are part of the read.
   */
  private def createReadRDD(
      readFile: PartitionedFile => Iterator[InternalRow],
      selectedPartitions: ScanFileListing): RDD[InternalRow] = {
    val partitions = computeReadPartitions(selectedPartitions, logSplitPlanning = true)

    new FileScanRDD(relation.sparkSession, readFile, partitions,
      new StructType(requiredSchema.fields ++ relation.partitionSchema.fields),
      fileConstantMetadataColumns, relation.fileFormat.fileConstantMetadataExtractors,
      new FileSourceOptions(CaseInsensitiveMap(relation.options)))
  }

  // Filters unused DynamicPruningExpression expressions - one which has been replaced
  // with DynamicPruningExpression(Literal.TrueLiteral) during Physical Planning
  private def filterUnusedDynamicPruningExpressions(
      predicates: Seq[Expression]): Seq[Expression] = {
    predicates.filterNot(_ == DynamicPruningExpression(Literal.TrueLiteral))
  }

  override def doCanonicalize(): FileSourceScanExec = {
    FileSourceScanExec(
      relation,
      // remove stream on canonicalization; this is needed for reused shuffle to be effective in
      // self-join
      None,
      output.map(QueryPlan.normalizeExpressions(_, output)),
      requiredSchema,
      QueryPlan.normalizePredicates(
        filterUnusedDynamicPruningExpressions(partitionFilters), output),
      optionalBucketSet,
      optionalNumCoalescedBuckets,
      QueryPlan.normalizePredicates(dataFilters, output),
      None,
      disableBucketedScan,
      markedForSingleTaskExecution,
      QueryPlan.normalizePredicates(storageFilters, output),
      normalization,
      preNormalizationFilters.map(QueryPlan.normalizeExpressions(_, output)),
      filtersBeforeChecks,
      filterCompiles,
      interpretedGuards.map(_.map(QueryPlan.normalizeExpressions(_, output))))
  }

  override def getStream: Option[SparkDataStream] = stream
}

object FileSourceScanExec {
  /** The columnar decision of a [[FileSourceScanExec]]. See `supportsColumnar`. */
  private val SUPPORTS_COLUMNAR = TreeNodeTag[Boolean]("fileSourceScanSupportsColumnar")

  // FileSourceStrategy places the post-scan filter directly over the normalizing scan. Use its
  // compiled guards only when it requests its codegen inputs; execute() uses interpreted guards.
  private[execution] def compiledFilterInput(child: SparkPlan): Option[RDD[InternalRow]] = {
    child match {
      case InputAdapter(scan: FileSourceScanExec)
          if scan.interpretedGuards.isDefined && !scan.supportsColumnar =>
        Some(scan.compiledFilterRDD)
      case _ => None
    }
  }

  // A columnar operator (including one supplied by a plugin) may forward a reader batch.
  // A transition from rows creates fresh batches, so the reader's batch cannot cross it.
  private[execution] def mayForwardNormalizedBatch(plan: SparkPlan): Boolean = plan match {
    case scan: FileSourceScanExec => scan.normalization.nonEmpty && scan.supportsColumnar
    case _: RowToColumnarTransition => false
    case p => p.supportsColumnar && p.children.exists(mayForwardNormalizedBatch)
  }
}
