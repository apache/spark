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

import java.util.Locale

import scala.annotation.tailrec
import scala.collection.mutable

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{NUM_PRUNED, POST_SCAN_FILTERS, PUSHED_FILTERS, TOTAL}
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.expressions
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.planning.ScanOperation
import org.apache.spark.sql.catalyst.plans.logical.{ConstraintHelper, LogicalPlan}
import org.apache.spark.sql.catalyst.trees.TreePattern.{PLAN_EXPRESSION, SCALAR_SUBQUERY}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharReadNormalization}
import org.apache.spark.sql.classic.Strategy
import org.apache.spark.sql.execution.{FileSourceScanExec, GeneratePredicateHelper, SparkPlan,
  WholeStageCodegenExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, DoubleType, FloatType, StructType, VarcharType}
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.collection.BitSet

/**
 * A strategy for planning scans over collections of files that might be partitioned or bucketed
 * by user specified columns.
 *
 * At a high level planning occurs in several phases:
 *  - Split filters by when they need to be evaluated.
 *  - Prune the schema of the data requested based on any projections present. Today this pruning
 *    is only done on top level columns, but formats should support pruning of nested columns as
 *    well.
 *  - Construct a reader function by passing filters and the schema into the FileFormat.
 *  - Using a partition pruning predicates, enumerate the list of files that should be read.
 *  - Split the files into tasks and construct a FileScanRDD.
 *  - Add any projection or filters that must be evaluated after the scan.
 *
 * Files are assigned into tasks using the following algorithm:
 *  - If the table is bucketed, group files by bucket id into the correct number of partitions.
 *  - If the table is not bucketed or bucketing is turned off:
 *   - If any file is larger than the threshold, split it into pieces based on that threshold
 *   - Sort the files by decreasing file size.
 *   - Assign the ordered files to buckets using the following algorithm.  If the current partition
 *     is under the threshold with the addition of the next file, add it.  If not, open a new bucket
 *     and add it.  Proceed to the next file.
 */
object FileSourceStrategy extends Strategy with PredicateHelper with ConstraintHelper with Logging {

  // should prune buckets iff num buckets is greater than 1 and there is only one bucket column
  private def shouldPruneBuckets(bucketSpec: Option[BucketSpec]): Boolean = {
    bucketSpec match {
      case Some(spec) => spec.bucketColumnNames.length == 1 && spec.numBuckets > 1
      case None => false
    }
  }

  private def getExpressionBuckets(
      expr: Expression,
      bucketColumnName: String,
      numBuckets: Int): BitSet = {

    def getBucketNumber(attr: Attribute, v: Any): Int = {
      BucketingUtils.getBucketIdFromValue(attr, numBuckets, v)
    }

    def getBucketSetFromIterable(attr: Attribute, iter: Iterable[Any]): BitSet = {
      val matchedBuckets = new BitSet(numBuckets)
      iter
        .map(v => getBucketNumber(attr, v))
        .foreach(bucketNum => matchedBuckets.set(bucketNum))
      matchedBuckets
    }

    def getBucketSetFromValue(attr: Attribute, v: Any): BitSet = {
      val matchedBuckets = new BitSet(numBuckets)
      matchedBuckets.set(getBucketNumber(attr, v))
      matchedBuckets
    }

    expr match {
      case expressions.Equality(a: Attribute, Literal(v, _)) if a.name == bucketColumnName =>
        getBucketSetFromValue(a, v)
      case expressions.In(a: Attribute, list)
        if list.forall(_.isInstanceOf[Literal]) && a.name == bucketColumnName =>
        getBucketSetFromIterable(a, list.map(e => e.eval(EmptyRow)))
      case expressions.InSet(a: Attribute, hset) if a.name == bucketColumnName =>
        getBucketSetFromIterable(a, hset)
      case expressions.IsNull(a: Attribute) if a.name == bucketColumnName =>
        getBucketSetFromValue(a, null)
      case expressions.IsNaN(a: Attribute)
        if a.name == bucketColumnName && a.dataType == FloatType =>
        getBucketSetFromValue(a, Float.NaN)
      case expressions.IsNaN(a: Attribute)
        if a.name == bucketColumnName && a.dataType == DoubleType =>
        getBucketSetFromValue(a, Double.NaN)
      case expressions.And(left, right) =>
        getExpressionBuckets(left, bucketColumnName, numBuckets) &
          getExpressionBuckets(right, bucketColumnName, numBuckets)
      case expressions.Or(left, right) =>
        getExpressionBuckets(left, bucketColumnName, numBuckets) |
        getExpressionBuckets(right, bucketColumnName, numBuckets)
      case _ =>
        val matchedBuckets = new BitSet(numBuckets)
        matchedBuckets.setUntil(numBuckets)
        matchedBuckets
    }
  }

  private def genBucketSet(
      normalizedFilters: Seq[Expression],
      bucketSpec: BucketSpec): Option[BitSet] = {
    if (normalizedFilters.isEmpty) {
      return None
    }

    val bucketColumnName = bucketSpec.bucketColumnNames.head
    val numBuckets = bucketSpec.numBuckets

    val normalizedFiltersAndExpr = normalizedFilters
      .reduce(expressions.And)
    val matchedBuckets = getExpressionBuckets(normalizedFiltersAndExpr, bucketColumnName,
      numBuckets)

    val numBucketsSelected = matchedBuckets.cardinality()

    logInfo(log"Pruned ${MDC(NUM_PRUNED, numBuckets - numBucketsSelected)} " +
      log"out of ${MDC(TOTAL, numBuckets)} buckets.")

    // None means all the buckets need to be scanned
    if (numBucketsSelected == numBuckets) {
      None
    } else {
      Some(matchedBuckets)
    }
  }

  /**
   * The conjuncts of the scan's filter the file format can evaluate at the storage layer, to skip
   * reading the other columns of the rows they reject. They are taken from `normalizedFilters`, so
   * they carry the relation's column names, as the pushed data filters do. They stay in the
   * post-scan `Filter` as well, so a reader may give them up anywhere, see
   * [[FileFormat.buildReaderWithStorageFilters]].
   *
   * Per scan, failing any offers nothing:
   *  - [[FileFormat.supportsStorageFilterPushdown]] holds;
   *  - no column of the relation is named [[FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME]],
   *    compared case-insensitively;
   *  - [[FileFormat.supportBatch]] holds for `partitionSchema ++ readerDataSchema`, since late
   *    materialization needs a batch read. The checked column is left out of it, since every
   *    built-in batch read takes a boolean.
   *
   * Per conjunct, see [[StorageFilterPlanning.offeredConjuncts]]. The key candidates are the
   * projected data columns, and [[FileFormat.supportsStorageFilter]] must accept the conjunct.
   */
  private def storageFiltersFor(
      normalizedFilters: Seq[Expression],
      fsRelation: HadoopFsRelation,
      readDataColumns: Seq[Attribute],
      readerDataSchema: StructType): Seq[Expression] = {
    val sparkSession = fsRelation.sparkSession
    if (!fsRelation.fileFormat.supportsStorageFilterPushdown(sparkSession)) return Nil
    if (fsRelation.schema.fieldNames.exists(
        _.equalsIgnoreCase(FileFormat.STORAGE_FILTER_CHECKED_COLUMN_NAME))) {
      return Nil
    }
    val resultSchema = StructType(fsRelation.partitionSchema.fields ++ readerDataSchema.fields)
    if (!fsRelation.fileFormat.supportBatch(sparkSession, resultSchema)) return Nil

    val dataAttrs = AttributeSet(readDataColumns)
    StorageFilterPlanning.offeredConjuncts(
      normalizedFilters, dataAttrs, dataAttrs, fsRelation.fileFormat.supportsStorageFilter)
  }

  /**
   * Whether, among the leading conjuncts of the filter above a scan that can be evaluated
   * unconditionally (see `ExprUtils.canEvaluateUnconditionally`), one that reads only columns the
   * scan does not normalize, and is not a null check that another conjunct implies, comes before
   * the first conjunct that reads any other column, implied null checks aside. A scan that checks
   * top-level values under standard semantics then returns rows, see
   * `CharVarcharReadNormalization.supportsColumnar`. This written-order rule only chooses between
   * the batch and the row path, which return the same valid rows. It deliberately differs from
   * the evaluation order that `preNormalizationGuards` follows, and the two may disagree.
   */
  private def hasFiltersBeforeChecks(
      conjuncts: Seq[Expression],
      rawOutput: AttributeSet): Boolean = {
    def onRawColumns(p: Expression): Boolean =
      p.deterministic && !p.containsPattern(PLAN_EXPRESSION) && p.references.subsetOf(rawOutput)
    val (leading, rest) =
      conjuncts.takeWhile(ExprUtils.canEvaluateUnconditionally).span(onRawColumns)
    lazy val impliedNotNull = impliedNullChecks(conjuncts)
    def isImpliedNullCheck(p: Expression): Boolean =
      p.isInstanceOf[IsNotNull] && impliedNotNull.contains(p)
    (leading ++ rest.takeWhile {
      case p: IsNotNull => onRawColumns(p) || isImpliedNullCheck(p)
      case p => onRawColumns(p)
    }).exists(p => onRawColumns(p) && !isImpliedNullCheck(p))
  }

  // The null checks that the conjuncts other than null checks imply, as constraint propagation
  // infers them.
  private def impliedNullChecks(conjuncts: Seq[Expression]): ExpressionSet =
    constructIsNotNullConstraints(
      ExpressionSet(conjuncts.filterNot(_.isInstanceOf[IsNotNull])), Nil)

  // An attribute, or a field of a struct, or of the structs of an array, in it.
  @tailrec
  private def isExtractOnly(e: Expression): Boolean = e match {
    case _: Attribute => true
    case g: GetStructField => isExtractOnly(g.child)
    case g: GetArrayStructFields => isExtractOnly(g.child)
    case _ => false
  }

  /**
   * The conjuncts of the filter above a row scan that normalizes CHAR/VARCHAR values, and the null
   * checks it evaluates, that the scan evaluates on its raw columns before it normalizes. They are
   * the ones the filter evaluates first, in the order in which it evaluates them, up to the first
   * one that reads a normalized value, so the scan drops a row only where the filter would, after
   * the same ones ran on the row in the same order. The order is taken from the filter itself,
   * see `GeneratePredicateHelper.filterEvaluation`, as with the flag off, where a conjunct that
   * reads a normalized value evaluates the normalization and can fail when it can. A null check on
   * a normalized top-level column reads only whether the raw value is NULL, which the
   * normalization keeps, so the scan can evaluate it. So does a null check on a normalized nested
   * value, or on a field of one, that the other conjuncts imply: with the flag off, constraint
   * propagation infers it over the raw column. A null check written in the query on such a value
   * evaluates its normalization with the flag off instead, which can fail, so it reads the
   * normalized value, at its position in the filter. Top-level padding cannot fail, so a scan
   * that pads also takes the later raw steps that cannot raise, past steps that read a padded
   * value and cannot raise either, up to the first step that can raise.
   */
  private def preNormalizationGuards(
      conjuncts: Seq[Expression],
      scanOutput: Seq[Attribute],
      normalization: CharVarcharReadNormalization,
      compiled: Boolean): Seq[Expression] = {
    if (conjuncts.isEmpty) return Nil
    val output = AttributeSet(scanOutput)
    val normalized = AttributeSet(normalization.columns.map(column => scanOutput(column.ordinal)))
    val topLevel = AttributeSet(normalization.columns.collect {
      case column if column.rawType.isInstanceOf[CharType] ||
          column.rawType.isInstanceOf[VarcharType] => scanOutput(column.ordinal)
    })
    lazy val impliedNotNull = impliedNullChecks(conjuncts)
    // TODO(SPARK-62753): Distinguish written and inferred null checks on the same nested value.
    // Treating both as raw guards can hide an error such as duplicate map keys after padding.
    def checksNullOnly(p: Expression): Boolean = p match {
      case IsNotNull(a: Attribute) if topLevel.contains(a) => true
      case IsNotNull(e) => isExtractOnly(e) && impliedNotNull.contains(p)
      case _ => false
    }
    def onOutput(p: Expression): Boolean =
      p.deterministic && !p.containsPattern(PLAN_EXPRESSION) && p.references.subsetOf(output)
    def onRawColumns(p: Expression): Boolean =
      onOutput(p) && (!p.references.exists(normalized.contains) || checksNullOnly(p))
    // Top-level padding cannot fail. Checks can, and so can nested padding, for example when two
    // map keys become equal after padding.
    val canFail = normalization.mode == CharVarcharReadMode.Check || !normalization.isTopLevel
    def mayRaise(p: Expression): Boolean = !ExprUtils.canEvaluateUnconditionally(p) ||
      (canFail && p.references.exists(normalized.contains) && !checksNullOnly(p))

    // The null checks on a normalized value that the filter evaluates as conjuncts, as it does
    // with the flag off, where they are over the normalization.
    val conjunctNullChecks = ExpressionSet(conjuncts.filter {
      case p @ IsNotNull(e) =>
        isExtractOnly(e) && p.references.exists(normalized.contains) && !checksNullOnly(p)
      case _ => false
    })
    val conf = SQLConf.get
    val condition = conjuncts.reduce(expressions.And)
    val evaluation = GeneratePredicateHelper.filterEvaluation(
      condition, scanOutput, compiled, conf, mayRaise, conjunctNullChecks)
    val (leading, rest) = evaluation.steps.span(step => onRawColumns(step.predicate))
    val guards = if (canFail) {
      leading
    } else {
      // A step that reads a padded value and cannot raise is left to the filter. A later raw
      // step that cannot raise drops only rows that the filter drops too, before any error, since
      // every step until then cannot raise either.
      leading ++ rest.takeWhile(step => !mayRaise(step.predicate) && onOutput(step.predicate))
        .filter(step => onRawColumns(step.predicate))
    }
    if (guards.length == evaluation.steps.length && !evaluation.nullDropsRow) {
      // The guards are the whole filter, so their AND drops the rows that the filter drops,
      // the NULL ones included, after evaluating all of them, as the filter does.
      guards.map(_.predicate)
    } else {
      guards.map { step =>
        if (step.canBeNull) {
          // A NULL guard passes the row only if the filter still evaluates the rest on it.
          Coalesce(Seq(step.predicate, Literal(!evaluation.nullDropsRow)))
        } else {
          step.predicate
        }
      }
    }
  }

  def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case ScanOperation(projects, stayUpFilters, filters,
      l @ LogicalRelationWithTable(fsRelation: HadoopFsRelation, table)) =>
      // Filters on this relation fall into four categories based on where we can use them to avoid
      // reading unneeded data:
      //  - partition keys only - used to prune directories to read
      //  - bucket keys only - optionally used to prune files to read
      //  - keys stored in the data only - optionally used to skip groups of data in files
      //  - filters that need to be evaluated again after the scan
      val filterSet = ExpressionSet(filters)

      // A scan that normalizes a CHAR/VARCHAR column returns the normalized value, which a
      // filter on the column must compare. The reader only sees the raw value, so such a filter
      // is not offered to the reader as it is. It prunes partitions through its normalized value,
      // see below, and stays above the scan if it cannot.
      val relationNormalization =
        CharVarcharReadNormalization.ofRelation(l.charVarcharReadMode, l.output)
      val normalizedColumns =
        CharVarcharReadNormalization.normalizedAttributes(relationNormalization, l.output)
      val normalizedOutput = AttributeSet(normalizedColumns)
      val pushableFilters = filters.filterNot(_.references.exists(normalizedOutput.contains))
      // A filter that reads a file is evaluated by the tasks above the scan: the driver does not
      // read files to prune partitions.
      val normalizedFilters = DataSourceStrategy.normalizeExprs(
        pushableFilters.filter(f => f.deterministic && !LoadFileContent.readsFileInExpression(f)),
        l.output)

      val partitionColumns =
        l.resolve(
          fsRelation.partitionSchema, fsRelation.sparkSession.sessionState.analyzer.resolver)
      val partitionSet = AttributeSet(partitionColumns)

      // A filter on a normalized column prunes partitions through its normalized value, as it did
      // above the padding projection. That includes a filter with a subquery, such as a dynamic
      // pruning filter, whose key becomes the normalized value.
      // this partitionKeyFilters should be the same with the ones being executed in
      // PruneFileSourcePartitions
      val normalizeRefs =
        CharVarcharReadNormalization.refNormalizer(relationNormalization, l.output)
      val partitionFilterPairs = filters
        .filter(f => f.deterministic && !LoadFileContent.readsFileInExpression(f))
        .map { f =>
          if (f.references.exists(normalizedOutput.contains)) f -> normalizeRefs(f) else f -> f
        }
      val partitionKeyFilters = DataSourceStrategy.getPushedDownFilters(partitionColumns,
        if (normalizedOutput.isEmpty) {
          normalizedFilters
        } else {
          DataSourceStrategy.normalizeExprs(partitionFilterPairs.map(_._2), l.output)
        })
      // The rewrite of a filter on a normalized column is not equal to the filter, so the filter
      // is removed from the filters above the scan by its own identity once the rewrite prunes
      // partitions. A partition value is constant within a partition, so the pruning applies the
      // filter completely. A dynamic pruning filter does not broadcast its result, so only the
      // scan can evaluate it.
      val rewrittenFiltersInScan = partitionFilterPairs.collect {
        case (orig, rewritten) if (orig ne rewritten) && partitionKeyFilters.contains(rewritten) =>
          orig
      }
      // A filter whose normalized columns are all partition columns still gives bucket pruning
      // and the reader its parts on the other columns, such as `d = 1 OR d = 2` of
      // `(c = 'a' AND d = 1) OR (c = 'b' AND d = 2)` for a normalized partition column c. They
      // get its rewrite, whose parts on partition columns the data filters drop. A filter on a
      // normalized data column stays out of both.
      val readerFilters = if (normalizedOutput.isEmpty) {
        normalizedFilters
      } else {
        DataSourceStrategy.normalizeExprs(partitionFilterPairs.collect {
          case (orig, rewritten)
              if orig.references.filter(normalizedOutput.contains).subsetOf(partitionSet) =>
            rewritten
        }, l.output)
      }

      val bucketSpec: Option[BucketSpec] = fsRelation.bucketSpec
      val bucketSet = if (shouldPruneBuckets(bucketSpec)) {
        genBucketSet(readerFilters, bucketSpec.get)
      } else {
        None
      }

      val dataColumns =
        l.resolve(fsRelation.dataSchema, fsRelation.sparkSession.sessionState.analyzer.resolver)

      // Partition keys are not available in the statistics of the files.
      // `dataColumns` might have partition columns, we need to filter them out.
      val dataColumnsWithoutPartitionCols = dataColumns.filterNot(partitionSet.contains)
      // Scalar subquery can be pushed down as data filter at runtime, since we always
      // execute subquery first.
      // It has no meaning to push down bloom filter, so skip it.
      val normalizedFiltersWithScalarSubqueries = readerFilters
        .filterNot(e => e.containsPattern(PLAN_EXPRESSION) && !e.containsPattern(SCALAR_SUBQUERY))
        .filterNot(_.isInstanceOf[BloomFilterMightContain])
      val dataFilters = normalizedFiltersWithScalarSubqueries.flatMap { f =>
        if (f.references.intersect(partitionSet).nonEmpty) {
          extractPredicatesWithinOutputSet(f, AttributeSet(dataColumnsWithoutPartitionCols))
        } else {
          Some(f)
        }
      }

      val supportNestedPredicatePushdown =
        DataSourceUtils.supportNestedPredicatePushdown(fsRelation)
      // Expand struct equality predicates into field-level predicates for pushdown.
      // The original struct predicates remain in afterScanFilters for correctness.
      val expandedDataFilters = DataSourceStrategy.expandStructPredicatesForPushdown(
        dataFilters, fsRelation.sparkSession.sessionState.conf)
      val pushedFilters = expandedDataFilters
        .flatMap(DataSourceStrategy.translateFilter(_, supportNestedPredicatePushdown))
      logInfo(log"Pushed Filters: ${MDC(PUSHED_FILTERS, pushedFilters.mkString(","))}")

      // Predicates with both partition keys and attributes need to be evaluated after the scan.
      val afterScanFilters = filterSet -- partitionKeyFilters.filter(_.references.nonEmpty) --
        rewrittenFiltersInScan
      val maxToStringFields = fsRelation.sparkSession.conf.get(SQLConf.MAX_TO_STRING_FIELDS)
      logInfo(log"Post-Scan Filters: ${MDC(POST_SCAN_FILTERS,
        afterScanFilters.simpleString(maxToStringFields))}")

      val filterAttributes = AttributeSet(afterScanFilters ++ stayUpFilters)
      val requiredExpressions: Seq[NamedExpression] = filterAttributes.toSeq ++ projects
      val requiredAttributes = AttributeSet(requiredExpressions)

      val readDataColumns = dataColumnsWithoutPartitionCols
        .filter(requiredAttributes.contains)

      // Metadata attributes are part of a column of type struct up to this point. Here we extract
      // this column from the schema and specify a matcher for that.
      object MetadataStructColumn {
        // The column returned by [[FileFormat.createFileMetadataCol]] is sanitized and lacks
        // the internal metadata we rely on here. Map back to the real fields by field name.
        lazy val availableMetadataFields = fsRelation.fileFormat.metadataSchemaFields
          .map(field => field.name.toLowerCase(Locale.ROOT) -> field).toMap

        def unapply(attributeReference: AttributeReference): Option[AttributeReference] = {
          attributeReference match {
            case attr @ FileSourceMetadataAttribute(
                MetadataAttributeWithLogicalName(
                  AttributeReference(_, schema: StructType, _, _),
                  FileFormat.METADATA_NAME)) =>
              val adjustedFields = schema.fields.map { field =>
                val metadata = availableMetadataFields(field.name.toLowerCase(Locale.ROOT)).metadata
                field.copy(metadata = metadata)
              }
              Some(attr.withDataType(StructType(adjustedFields)))
            case _ => None
          }
        }
      }

      val metadataStructOpt = l.output.collectFirst {
        case MetadataStructColumn(attr) => attr
      }

      // Track constant and generated columns separately, because they are used differently in code
      // below. Also remember the attribute for each logical column name, so we can map back to it.
      val constantMetadataColumns = mutable.Buffer.empty[Attribute]
      val generatedMetadataColumns = mutable.Buffer.empty[Attribute]
      val metadataColumnsByName = mutable.Map.empty[String, Attribute]

      metadataStructOpt.foreach { metadataStruct =>
        val schemaColumns = (readDataColumns ++ partitionColumns)
          .map(_.name.toLowerCase(Locale.ROOT))
          .toSet

        metadataStruct.dataType.asInstanceOf[StructType].fields.foreach {
          case FileSourceGeneratedMetadataStructField(field, internalName) =>
            if (schemaColumns.contains(internalName)) {
              throw new AnalysisException(
                errorClass = "_LEGACY_ERROR_TEMP_3069",
                messageParameters = Map(
                  "internalName" -> internalName,
                  "colName" -> s"${FileFormat.METADATA_NAME}.${field.name}"
                ))
            }

            // NOTE: Readers require the internal column to be nullable because it's not part of the
            // file's public schema. The projection below will restore the correct nullability for
            // the column while constructing the final metadata struct.
            val attr = DataTypeUtils.toAttribute(field.copy(internalName, nullable = true))
            metadataColumnsByName.put(field.name, attr)
            generatedMetadataColumns += attr

          case FileSourceConstantMetadataStructField(field) =>
            val attr = DataTypeUtils.toAttribute(field)
            metadataColumnsByName.put(field.name, attr)
            constantMetadataColumns += attr

          case field => throw new AnalysisException(
            errorClass = "_LEGACY_ERROR_TEMP_3070",
            messageParameters = Map("field" -> field.toString))
        }
      }

      val readerDataColumns = readDataColumns ++ generatedMetadataColumns
      val outputWithoutChecked = readerDataColumns ++ partitionColumns ++ constantMetadataColumns
      def normalizationFor(output: Seq[Attribute]): Option[CharVarcharReadNormalization] =
        l.charVarcharReadMode.flatMap { mode =>
          CharVarcharReadNormalization.fromScanOutput(mode, output, l.output,
            requiredAttributes.contains)
        }
      val normalizationWithoutChecked = normalizationFor(outputWithoutChecked)

      // Reconstruct the public metadata struct, including its field names and nullability.
      val metadataProjection = metadataStructOpt.map { metadata =>
        val fields = metadata.dataType.asInstanceOf[StructType].fields.map { field =>
          metadataColumnsByName(field.name).withName(field.name).withNullability(field.nullable)
        }.toImmutableArraySeq
        // SPARK-41151: the file metadata struct is not nullable.
        val alias = Alias(KnownNotNull(CreateStruct(fields)), FileFormat.METADATA_NAME)(
          exprId = metadata.exprId)
        (alias, fields)
      }
      // The filter above a normalizing scan reads the flattened metadata columns, as the scan
      // does, see below, so the batch decision and the guards judge its conjuncts in that form.
      val metadataAboveFilter =
        metadataProjection.filter(_ => normalizationWithoutChecked.isDefined)
      def rebindMetadata(filters: Seq[Expression]): Seq[Expression] = metadataAboveFilter match {
        case Some((alias, fields)) =>
          filters.map(_.transformDown {
            case GetStructField(a: Attribute, i, _) if a.exprId == alias.exprId => fields(i)
            case a: Attribute if a.exprId == alias.exprId => alias.child
          })
        case None => filters
      }
      val normalizedScanFilters = rebindMetadata(afterScanFilters.toSeq)

      val filtersBeforeChecks = normalizationWithoutChecked.exists { norm =>
        val rawOutput = AttributeSet(outputWithoutChecked) --
          norm.columns.map(column => outputWithoutChecked(column.ordinal))
        hasFiltersBeforeChecks(normalizedScanFilters, rawOutput)
      }
      // Whether whole-stage codegen compiles the filter above a normalizing scan. A scan that
      // checks values returns rows when it does not, see `CharVarcharReadNormalization`.
      val filterCompiles = normalizationWithoutChecked.isEmpty ||
        normalizedScanFilters.isEmpty || WholeStageCodegenExec.compiles(
          SQLConf.get, normalizedScanFilters, Seq(outputWithoutChecked.toStructType))

      // Storage filters need a batch read. Normalizing nested values, or filtering rows before
      // checking their lengths, requires a row read (see FileSourceScanExec.supportsColumnar).
      val normalizesRowsOnly = normalizationWithoutChecked.exists { norm =>
        !CharVarcharColumnVector.canWrap(
          fsRelation.fileFormat, norm, filtersBeforeChecks, filterCompiles)
      }
      val storageFilters = if (normalizesRowsOnly) Nil else storageFiltersFor(
        normalizedFilters, fsRelation, readDataColumns, readerDataColumns.toStructType)
      val storageFilterCheckedColumn = StorageFilterPlanning.checkedColumn(
        fsRelation.sparkSession.sessionState.conf, storageFilters, outputWithoutChecked)

      // The output rows will be produced during file scan operation in three steps:
      //  (1) File format reader populates a `Row` with `readDataColumns`,
      //      `fileFormatReaderGeneratedMetadataColumns` and `storageFilterCheckedColumn`
      //  (2) Then, a row containing `partitionColumns` is joined at the end.
      //  (3) Finally, a row containing `fileConstantMetadataColumns` is also joined at the end.
      // By placing `fileFormatReaderGeneratedMetadataColumns` before `partitionColumns` and
      // `fileConstantMetadataColumns` in the `outputAttributes` we make these row operations
      // simpler and more efficient.
      val outputDataColumns = readerDataColumns ++ storageFilterCheckedColumn
      val outputDataSchema = outputDataColumns.toStructType
      val outputAttributes = outputDataColumns ++ partitionColumns ++ constantMetadataColumns
      // Inserting the checked column shifts the ordinals of partition and constant metadata
      // columns. The descriptor used at execution must match the final output layout.
      val scanNormalization = if (storageFilterCheckedColumn.isDefined) {
        normalizationFor(outputAttributes)
      } else {
        normalizationWithoutChecked
      }

      // Rebind metadata attribute references in filters after the metadata attribute struct has
      // been flattened. Only data filters can contain metadata references. After the rebinding
      // all references will be bound to output attributes which are either
      // [[FileSourceConstantMetadataAttribute]] or [[FileSourceGeneratedMetadataAttribute]] after
      // the flattening from the metadata struct.
      def rebindFileSourceMetadataAttributesInFilters(filters: Seq[Expression]): Seq[Expression] =
        filters.map { filter =>
          filter.transform {
            // Replace references to the _metadata column. This will affect references to the column
            // itself but also where fields from the metadata struct are used.
            case MetadataStructColumn(AttributeReference(_, fields: StructType, _, _)) =>
              val reboundFields = fields.map(field => metadataColumnsByName(field.name))
              CreateStruct(reboundFields)
          }.transform {
            // Replace references to struct fields with the field values. This is to avoid creating
            // temporaries to improve performance.
            case GetStructField(createNamedStruct: CreateNamedStruct, ordinal, _) =>
              createNamedStruct.valExprs(ordinal)
          }
        }

      // A normalizing scan and its filter must agree on the flattened metadata and checked-column
      // layout. Keep the metadata projection above that filter: on fallback it would otherwise
      // copy a whole row and normalize columns the filter never reads.
      val postScanFilters = StorageFilterPlanning.skipCheckedRows(
        afterScanFilters.toSeq, storageFilters, storageFilterCheckedColumn)
      val scanFilters = rebindMetadata(postScanFilters)
      // A row scan evaluates these guards on its raw columns before it normalizes, so it does not
      // normalize the rows they reject. A batch scan ignores them and normalizes a value when it
      // is read: only the values the filter above it reads and, for the rows it keeps, the values
      // later operators read, when the filter is compiled into the scan's whole-stage stage, and
      // also when that stage falls back at run time or the filter is not compiled into it, since
      // the filter then reads the rows of the batch before they are copied (see
      // `ColumnarToRowExec.executeWithFilter`). When the filter is not compiled into that stage, a
      // scan that checks values returns rows (see `filterCompiles`), whose guards drop the rows
      // an earlier conjunct rejects before it checks them.
      def guards(compiled: Boolean): Seq[Expression] = scanNormalization.toSeq.flatMap { norm =>
        preNormalizationGuards(scanFilters, outputAttributes, norm, compiled)
      }
      val interpretedGuards = guards(compiled = false)
      // Unlike batch eligibility, guard selection can use the final predicate and input schema,
      // including any checked column the storage filter added. Without one, neither has changed.
      def guardFilterCompiles: Boolean = if (storageFilterCheckedColumn.isDefined) {
        WholeStageCodegenExec.compiles(SQLConf.get, scanFilters, Seq(outputAttributes.toStructType))
      } else {
        filterCompiles
      }
      val preNormalizationFilters = if (scanNormalization.isDefined && scanFilters.nonEmpty &&
          guardFilterCompiles) {
        guards(compiled = true)
      } else {
        interpretedGuards
      }

      val scan =
        FileSourceScanExec(
          fsRelation,
          l.stream,
          outputAttributes,
          outputDataSchema,
          partitionKeyFilters.toSeq,
          bucketSet,
          None,
          rebindFileSourceMetadataAttributesInFilters(expandedDataFilters),
          table.map(_.identifier),
          markedForSingleTaskExecution =
            l.getTagValue(MarkSingleTaskExecution.markTag).getOrElse(false),
          storageFilters = storageFilters,
          // Freeze the bucketing decision here, at planning, in the existing `disableBucketedScan`
          // field, so a scan rebuilt after planning (for instance the copy
          // PlanAdaptiveDynamicPruningFilters makes at AQE stage creation) keeps the planned
          // decision instead of re-reading `spark.sql.sources.bucketing.enabled`, which can change
          // between planning and execution (SPARK-60610). Freeze it only where the scan reads
          // every bucket column, which is where `bucketedScan` could be true; elsewhere the flag
          // changes nothing, so leaving it out of the canonical form lets two scans built across
          // a bucketing-config change stay sameResult, which dynamic partition pruning relies on
          // to reuse a broadcast across the change. DisableUnnecessaryBucketedScan may later set
          // this field to true as well; it never clears it. A bucket column that the scan
          // normalizes also no longer matches the hash of its buckets (SPARK-62526), so disable
          // the bucketed scan in that case too.
          disableBucketedScan = {
            val frozenBucketingOff = !SQLConf.get.bucketingEnabled &&
              fsRelation.bucketSpec.exists(
                _.bucketColumnNames.forall(name => outputAttributes.exists(_.name == name)))
            val normalizedBucketColumn =
              fsRelation.bucketSpec.exists(_.bucketColumnNames.exists { name =>
                normalizedColumns.exists(attr =>
                  fsRelation.sparkSession.sessionState.analyzer.resolver(attr.name, name))
              })
            frozenBucketingOff || normalizedBucketColumn
          },
          normalization = scanNormalization,
          preNormalizationFilters = preNormalizationFilters,
          filtersBeforeChecks = filtersBeforeChecks,
          filterCompiles = filterCompiles,
          interpretedGuards = Option.when(preNormalizationFilters != interpretedGuards)(
            interpretedGuards))

      def withPostScanFilter(input: SparkPlan): SparkPlan =
        scanFilters.reduceOption(expressions.And).fold(input)(execution.FilterExec(_, input))

      def withMetadata(input: SparkPlan): SparkPlan = metadataProjection.fold(input) {
        case (alias, _) =>
          val flattened = AttributeSet(generatedMetadataColumns ++ constantMetadataColumns)
          execution.ProjectExec(input.output.filterNot(flattened.contains) :+ alias, input)
      }
      val withMetadataAndFilter = if (metadataAboveFilter.isDefined) {
        withMetadata(withPostScanFilter(scan))
      } else {
        withPostScanFilter(withMetadata(scan))
      }

      // bottom-most filters are put in the left of the list.
      val withFilter = stayUpFilters.foldLeft(withMetadataAndFilter)((plan, cond) => {
        execution.FilterExec(cond, plan)
      })
      val withProjections = if (projects == withFilter.output) {
        withFilter
      } else {
        execution.ProjectExec(projects, withFilter)
      }

      withProjections :: Nil

    case _ => Nil
  }
}
