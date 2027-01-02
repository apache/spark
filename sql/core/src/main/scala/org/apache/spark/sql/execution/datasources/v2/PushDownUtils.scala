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

package org.apache.spark.sql.execution.datasources.v2

import java.util.IdentityHashMap

import scala.annotation.nowarn
import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet, DynamicPruning, DynamicPruningExpression, Expression, ExpressionSet, GetStructField, Literal, NamedExpression, PythonUDF, SchemaPruning, SubqueryExpression, V2ExpressionUtils}
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.plans.logical.SampleMethod
import org.apache.spark.sql.catalyst.plans.physical.KeyedPartitioning
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, InternalRowComparableWrapper, ObjectTypeEncoding}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Table}
import org.apache.spark.sql.connector.expressions.{IdentityTransform, SortOrder, Transform}
import org.apache.spark.sql.connector.expressions.filter.{And => V2And, Not => V2Not, Or => V2Or, Predicate}
import org.apache.spark.sql.connector.read.{HasPartitionKey, InputPartition, SampleMethod => SampleMethodV2, Scan, ScanBuilder, SupportsPushDownFilters, SupportsPushDownLimit, SupportsPushDownOffset, SupportsPushDownRequiredColumns, SupportsPushDownTableSample, SupportsPushDownTopN, SupportsPushDownV2Filters, SupportsRuntimeV2Filtering}
import org.apache.spark.sql.connector.write.RowLevelOperationTable
import org.apache.spark.sql.execution.{InSubqueryExec, ScalarSubquery => ExecScalarSubquery}
import org.apache.spark.sql.execution.datasources.{DataSourceStrategy, DataSourceUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.{EvaluatesAllPushedPredicates, PartitionPredicateField, PartitionPredicateImpl, SupportsPushDownCatalystFilters, SupportsRuntimeCatalystFiltering}
import org.apache.spark.sql.sources
import org.apache.spark.sql.types.{MetadataBuilder, SqlObjectType, StructField, StructType}
import org.apache.spark.util.ArrayImplicits.SparkArrayOps
import org.apache.spark.util.collection.Utils

object PushDownUtils extends Logging {

  /** Returns whether [[pushFilters]] may push filters down to `scanBuilder`. */
  def supportsFilters(scanBuilder: ScanBuilder): Boolean = scanBuilder match {
    case _: SupportsPushDownFilters | _: SupportsPushDownV2Filters |
        _: SupportsPushDownCatalystFilters => true
    case _ => false
  }

  /**
   * Returns whether [[pushFilters]] gives `filter` to `scanBuilder` in some form: whether it
   * translates it to a data source filter or predicate, or whether it is deterministic for a
   * [[SupportsPushDownCatalystFilters]] builder. The other filters are only evaluated after the
   * scan. [[pushFilters]] decides with the same functions.
   */
  def getsFilter(
      scanBuilder: ScanBuilder,
      filter: Expression,
      acceptsObjects: Boolean): Boolean = scanBuilder match {
    case _: SupportsPushDownFilters => toDataSourceFilter(filter, None).isDefined
    case _: SupportsPushDownV2Filters => toPredicate(filter, acceptsObjects).isDefined
    case _: SupportsPushDownCatalystFilters => getsCatalystFilter(filter)
    case _ => false
  }

  // The data source filter that a `SupportsPushDownFilters` builder gets for `filter`, if any, with
  // the translated leaf filters mapped to their expressions in `mapping`.
  private def toDataSourceFilter(
      filter: Expression,
      mapping: Option[mutable.HashMap[sources.Filter, Expression]]): Option[sources.Filter] = {
    DataSourceStrategy.translateFilterWithMapping(filter, mapping,
      nestedPredicatePushdownEnabled = true)
  }

  // A nondeterministic filter is only evaluated after the scan, see `pushFilters`.
  private def toPredicate(filter: Expression, acceptsObjects: Boolean): Option[Predicate] = {
    if (filter.deterministic) {
      DataSourceV2Strategy.translateFilterV2(filter, acceptsObjects)
    } else {
      None
    }
  }

  // Whether a `SupportsPushDownCatalystFilters` builder gets `filter`.
  private def getsCatalystFilter(filter: Expression): Boolean = filter.deterministic

  /** Matches V2 residuals to whole original offers, in the order the source returned them. */
  private def matchReturnedPredicates(
      translated: Seq[(Predicate, Expression)],
      returned: Seq[Predicate]): Option[Seq[(Predicate, Expression)]] = {
    // CAST and TRY_CAST can produce equal V2 predicates. Prefer the actual object; accept a
    // copy only when its value identifies a single Catalyst expression.
    val originals = new IdentityHashMap[Predicate, Expression](translated.size)
    translated.foreach { case (p, e) => originals.put(p, e) }
    lazy val byValue = translated.groupMap(_._1)(_._2)
    val matched = returned.flatMap { p =>
      Option(originals.remove(p)).orElse {
        byValue.get(p).flatMap(es => es.headOption.filter(e => es.forall(_ == e)))
      }.map(p -> _)
    }
    Option.when(matched.size == returned.size)(matched)
  }

  // A legacy connector could rebuild a residual using the leaves of a partially pushed AND,
  // OR or NOT, then deduplicate it with another offer. Neither object identity nor the list of
  // pushed predicates can distinguish that from fully enforcing the omitted compound.
  private def mayHaveRebuiltResidual(omitted: Seq[Predicate], returned: Seq[Predicate]): Boolean = {
    def leaves(p: Predicate): Iterator[Predicate] = p match {
      case a: V2And => leaves(a.left()) ++ leaves(a.right())
      case o: V2Or => leaves(o.left()) ++ leaves(o.right())
      case n: V2Not => leaves(n.child())
      case other => Iterator.single(other)
    }
    lazy val residuals = returned.map(p => leaves(p).toSet)
    returned.nonEmpty && omitted.exists {
      case p @ (_: V2And | _: V2Or | _: V2Not) =>
        val available = leaves(p).toSet
        residuals.exists(_.subsetOf(available))
      case _ => false
    }
  }

  /**
   * Pushes down filters to the data source reader.
   *
   * @param scanBuilder The scan builder to push filters to.
   * @param filters Catalyst filter expressions to push down.
   * @param partitionFields When non-empty, metadata for [[Table#partitioning()]].
   *                        When set and the scan supports V2 filters,
   *                        [[PartitionPredicate]] can be pushed for a second pass.
   * @param acceptsObjects Whether V2 predicates can have an OBJECT, see
   *                       [[CatalogV2Util.acceptsObjectType]].
   * @return pushed filter and post-scan filters.
   */
  def pushFilters(
      scanBuilder: ScanBuilder,
      filters: Seq[Expression],
      partitionFields: Option[Seq[PartitionPredicateField]],
      acceptsObjects: Boolean = false)
      : (Either[Seq[sources.Filter], Seq[Predicate]], Seq[Expression]) = {
    // Both V2 filter APIs keep non-deterministic filters for post-scan evaluation. A source may
    // evaluate a pushed predicate a different number of times or at a different point than Spark,
    // so a partial push could evaluate a non-deterministic predicate twice with different results.
    lazy val (deterministicFilters, nonDeterministicFilters) = filters.partition(_.deterministic)
    scanBuilder match {
      case r: SupportsPushDownFilters =>
        // A map from translated data source leaf node filters to original catalyst filter
        // expressions. For a `And`/`Or` predicate, it is possible that the predicate is partially
        // pushed down. This map can be used to construct a catalyst filter expression from the
        // input filter, or a superset(partial push down filter) of the input filter.
        val translatedFilterToExpr = mutable.HashMap.empty[sources.Filter, Expression]
        val translatedFilters = mutable.ArrayBuffer.empty[sources.Filter]
        // Catalyst filter expression that can't be translated to data source filters.
        val untranslatableExprs = mutable.ArrayBuffer.empty[Expression]

        for (filterExpr <- filters) {
          val translated = toDataSourceFilter(filterExpr, Some(translatedFilterToExpr))
          if (translated.isEmpty) {
            untranslatableExprs += filterExpr
          } else {
            translatedFilters += translated.get
          }
        }

        // Data source filters that need to be evaluated again after scanning. which means
        // the data source cannot guarantee the rows returned can pass these filters.
        // As a result we must return it so Spark can plan an extra filter operator.
        val postScanFilters = r.pushFilters(translatedFilters.toArray).map { filter =>
          DataSourceStrategy.rebuildExpressionFromFilter(filter, translatedFilterToExpr)
        }
        // Normally translated filters (postScanFilters) are simple filters that can be evaluated
        // faster, while the untranslated filters are complicated filters that take more time to
        // evaluate, so we want to evaluate the postScanFilters filters first.
        // V2ScanRelationPushDown may restore the original query order afterward.
        (Left(r.pushedFilters().toImmutableArraySeq),
          (postScanFilters ++ untranslatableExprs).toImmutableArraySeq)

      case r: SupportsPushDownV2Filters =>
        // Keep the whole original for each offer: CAST and TRY_CAST, for example, can
        // translate to the same V2 predicate.
        val (translated, untranslatableExprs) = deterministicFilters.partitionMap { expr =>
          toPredicate(expr, acceptsObjects).map(_ -> expr).toLeft(expr)
        }
        val offered = translated.map(_._1)
        val returned = r.pushPredicates(offered.toArray).toImmutableArraySeq
        val firstPushed = r.pushedPredicates().toImmutableArraySeq
        val omitted = offered.diff(returned)

        def recheckAll(reason: String, ordered: Seq[Expression] = filters) = {
          logDebug("Rechecking all filters after the scan and skipping iterative pushdown for " +
            s"${r.getClass.getName}: $reason")
          (Right(firstPushed), ordered)
        }

        if (returned.diff(offered).nonEmpty) {
          recheckAll("pushPredicates returned a new predicate or too many copies of one")
        } else if (omitted.diff(firstPushed).nonEmpty) {
          recheckAll("an offered predicate was neither returned nor reported as pushed")
        } else {
          matchReturnedPredicates(translated, returned) match {
            case None =>
              recheckAll("a returned predicate matches distinct original expressions")
            case Some(postScan) if mayHaveRebuiltResidual(omitted, returned) =>
              // Keep a conforming source's residual order when query order is not required.
              val ordered = if (SQLConf.get.getConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER) ||
                  r.isInstanceOf[EvaluatesAllPushedPredicates]) {
                filters
              } else {
                val residuals = postScan.map(_._2)
                residuals ++ filters.diff(residuals)
              }
              recheckAll("a residual may have been rebuilt from an omitted predicate", ordered)
            case Some(postScan) =>
              val (finalPostScanFilters, pushed) = partitionFields match {
                case Some(fields) if fields.nonEmpty && r.supportsIterativePushdown =>
                  // Do not re-offer a filter already pushed, even partially.
                  val pushedSet = firstPushed.toSet
                  val (partial, notPushed) = postScan.partition { case (p, _) => pushedSet(p) }
                  val candidates = notPushed.map(_._2) ++ untranslatableExprs
                  val remaining = pushPartitionPredicates(r, fields, candidates)
                  (remaining ++ partial.map(_._2), r.pushedPredicates().toImmutableArraySeq)
                case _ =>
                  (postScan.map(_._2) ++ untranslatableExprs, firstPushed)
              }
              val ordered = r match {
                // Spark evaluates every original filter after the scan in query order.
                case _: EvaluatesAllPushedPredicates => filters
                case _ => prioritizeFilters(finalPostScanFilters,
                  ExpressionSet(untranslatableExprs)) ++ nonDeterministicFilters
              }
              (Right(pushed), ordered)
          }
        }
      case r: SupportsPushDownCatalystFilters =>
        val (pushedFilters, otherFilters) = filters.partition(getsCatalystFilter)
        val postScanFilters = r.pushFilters(pushedFilters) ++ otherFilters
        (Right(r.pushedFilters.toImmutableArraySeq), postScanFilters)
      case _ => (Left(Nil), filters)
    }
  }

  /**
   * Pushes runtime filters to a [[SupportsRuntimeV2Filtering]] scan. Translatable filters are
   * pushed first, followed by [[PartitionPredicate]] if the scan supports iterative filtering.
   * Only runtime filters whose translated form was not already accepted by the data source in
   * the first pass are used to derive PartitionPredicates in the second pass, avoiding duplicate
   * pushdown.
   *
   * Note: `filter` is mutating, and Spark may call this more than once for the same `scan`
   * instance: a plan can hold several scan nodes sharing one scan (e.g. the two branches of a
   * group-based UPDATE), each pushing its own copy of the runtime filters. Successive calls are
   * additive: a scan ANDs the newly pushed predicates with those it already holds.
   *
   * Non-deterministic filters are not pushed. A runtime filter is also evaluated by the
   * `FilterExec` above the scan, so pushing a non-deterministic one would evaluate it twice with
   * different results.
   *
   * A scan implementing [[SupportsRuntimeCatalystFiltering]] gets its runtime filters through
   * [[replanWithRuntimeFilters]] instead, so this method pushes nothing to it and returns false.
   * Correctness never depends on that pruning: the join applies a DPP filter, the `FilterExec`
   * above the scan applies a scalar subquery filter, and a row-level group filter only narrows
   * the groups read. The exception is a fully pushed filter (see [[isFullyPushedRuntimeFilter]]),
   * which has no other evaluator, so this method rejects the scan rather than leave it unapplied.
   * A scan whose classes do not declare `planInputPartitionsWithRuntimeFilters`, such as one built
   * against Spark 4.3, instead gets its screened filters through the deprecated `filter`, as in
   * Spark 4.3. A Scala scan compiled against this trait takes the path above even if it overrides
   * only `filter`.
   *
   * @return true if any filters were pushed to the data source
   */
  def pushRuntimeFilters(
      scan: Scan,
      runtimeFilters: Seq[Expression],
      table: Table,
      output: Seq[AttributeReference]): Boolean = {
    val pushableFilters = runtimeFilters.filter(
      isPushablePartitionFilter(_, includeSubquery = true))
    scan match {
      case _: SupportsRuntimeV2Filtering with SupportsRuntimeCatalystFiltering =>
        throw SparkException.internalError(
          "A scan must not implement both SupportsRuntimeV2Filtering and " +
          s"SupportsRuntimeCatalystFiltering, but ${scan.getClass.getName} implements both.")

      case filterableScan: SupportsRuntimeV2Filtering if pushableFilters.nonEmpty =>
        // Push down translatable runtime filters.
        val acceptsObjects = CatalogV2Util.hasObjectColumn(table)
        val filtersToTranslated = pushableFilters.flatMap { f =>
          (f match {
            case DynamicPruningExpression(e) =>
              DataSourceV2Strategy.translateRuntimeFilterV2(e, acceptsObjects)
            case o => DataSourceV2Strategy.translateScalarSubqueryFilterV2(o, acceptsObjects)
          }).map(f -> _)
        }.toMap

        val translatedFiltersPushed = filtersToTranslated.nonEmpty
        if (translatedFiltersPushed) {
          filterableScan.filter(filtersToTranslated.values.toArray)
        }

        // If the scan supports iterative filtering, derive PartitionPredicates from runtime
        // filters whose translation was not already accepted in the first pass.  (See SPARK-55596)
        // Only candidates whose referenced columns are declared in filterAttributes() are eligible.
        val partPredicatesPushed = filterableScan.supportsIterativePushdown() && {
          val filterAttrs = V2ExpressionUtils.resolveDataSourceRuntimeFilterRefs(
            filterableScan.filterAttributes(),
            output,
            "filterAttributes()",
            filterableScan.getClass.getName)
          val pushed = filterableScan.pushedPredicates().toSet
          val candidates = pushableFilters.filter { f =>
            !filtersToTranslated.get(f).exists(pushed.contains) &&
              f.references.subsetOf(filterAttrs)
          }
          val partPredicates = getPartitionPredicateSchema(table, output)
            .map(createRuntimePartitionPredicates(candidates, _))
            .getOrElse(Seq.empty)
          if (partPredicates.nonEmpty) {
            filterableScan.filter(partPredicates.toArray)
          }
          partPredicates.nonEmpty
        }

        translatedFiltersPushed || partPredicatesPushed

      case catalystScan: SupportsRuntimeCatalystFiltering
          if runtimeFilters.nonEmpty && implementsOnlyDeprecatedFilter(catalystScan) =>
        filterWithDeprecatedMethod(catalystScan, runtimeFilters, output)

      case catalystScan: SupportsRuntimeCatalystFiltering =>
        // Resolved only when a filter could be fully pushed, so a node with no such filter does
        // not ask the scan.
        lazy val fullyPushedAttrs = V2ExpressionUtils.resolveDataSourceRuntimeFilterRefs(
          catalystScan.fullyPushedFilterAttributes(),
          output,
          "fullyPushedFilterAttributes()",
          catalystScan.getClass.getName)
        val evaluatedOnlyByScan =
          runtimeFilters.filter(isFullyPushedRuntimeFilter(_, fullyPushedAttrs))
        if (evaluatedOnlyByScan.nonEmpty) {
          throw SparkException.internalError(
            s"${scan.getClass.getName} fully evaluates the runtime filters " +
            s"${evaluatedOnlyByScan.mkString(", ")}, so they must go through " +
            "PushDownUtils.replanWithRuntimeFilters, not pushRuntimeFilters.")
        }
        false

      case _ =>
        false
    }
  }

  /**
   * Screens runtime filters for a [[SupportsRuntimeCatalystFiltering]] scan and unwraps them to the
   * Catalyst predicates the scan plans with, untranslated.
   *
   * A filter is kept only if it references attributes the scan declared filterable and passes
   * `isPushablePartitionFilter`, the check `DataSourceV2Strategy` uses to drop a pushed filter's
   * `FilterExec`. A DPP filter degraded to true is removed, as the V2 path does by not translating
   * it. `DataSourceV2Strategy` already plans only filters over the declared attributes, so the
   * first check matters only for a scan node built elsewhere.
   */
  private def catalystRuntimeFilters(
      scan: SupportsRuntimeCatalystFiltering,
      runtimeFilters: Seq[Expression],
      output: Seq[AttributeReference]): Seq[Expression] = {
    val filterAttrs = V2ExpressionUtils.resolveDataSourceRuntimeFilterRefs(
      scan.filterAttributes(),
      output,
      "filterAttributes()",
      scan.getClass.getName)
    runtimeFilters
      .filter(f => f.references.subsetOf(filterAttrs))
      .filter(isPushablePartitionFilter(_, includeSubquery = true))
      .flatMap(unwrapRuntimeFilterExpression)
      .filterNot(_ == Literal.TrueLiteral)
  }

  /**
   * Whether `scan` gets `planInputPartitionsWithRuntimeFilters` from the default in
   * [[SupportsRuntimeCatalystFiltering]], such as a class compiled against Spark 4.3 or a Java
   * class implementing the trait directly that overrides only `filter`. A Scala class that mixes in
   * the trait gets a forwarder, so it and its subclasses take the general path.
   */
  private def implementsOnlyDeprecatedFilter(scan: SupportsRuntimeCatalystFiltering): Boolean =
    inheritsDefaultReplanning.get(scan.getClass)

  /**
   * [[implementsOnlyDeprecatedFilter]], one reflective lookup per class. The lookup can resolve
   * the public methods of the class and its supertypes, so a method whose signature names a class
   * the class loader cannot load fails it, with a `LinkageError` or whatever the loader throws.
   * Such a class takes the general path, as a Scala scan compiled against this version does.
   */
  private val inheritsDefaultReplanning: ClassValue[java.lang.Boolean] =
    new ClassValue[java.lang.Boolean] {
      override def computeValue(c: Class[_]): java.lang.Boolean = try {
        c.getMethod("planInputPartitionsWithRuntimeFilters", classOf[Array[Expression]])
          .getDeclaringClass == classOf[SupportsRuntimeCatalystFiltering]
      } catch {
        case NonFatal(_) | _: LinkageError => false
      }
    }

  /** Pushes the screened filters through the deprecated `filter`, as Spark 4.3 did. */
  @nowarn("cat=deprecation")
  private def filterWithDeprecatedMethod(
      scan: SupportsRuntimeCatalystFiltering,
      runtimeFilters: Seq[Expression],
      output: Seq[AttributeReference]): Boolean = {
    val catalystFilters = catalystRuntimeFilters(scan, runtimeFilters, output)
    if (catalystFilters.nonEmpty) scan.filter(catalystFilters.toArray)
    catalystFilters.nonEmpty
  }

  /**
   * Pushes runtime filters into `scan` and re-plans its input partitions. When the scan reported a
   * [[KeyedPartitioning]] (SPJ-active), validates that the data source preserved the original
   * partitioning and pads with `None` to preserve key alignment with the pre-filter partition set.
   *
   * Notes:
   *  - A [[SupportsRuntimeV2Filtering]] scan is filtered through the mutating `filter`, and Spark
   *    may call this more than once for the same `scan` instance (see [[pushRuntimeFilters]]);
   *    successive calls are additive. A [[SupportsRuntimeCatalystFiltering]] scan re-plans from
   *    the given expressions, once per scan node with runtime filters, unless it declares only
   *    the deprecated `filter`, which is then called as in Spark 4.3.
   *  - With a [[KeyedPartitioning]], every split returned on this path must implement
   *    [[HasPartitionKey]].
   *
   * @param scan                the V2 scan to push filters into
   * @param runtimeFilters      runtime filters to translate and push
   * @param table               the table backing the scan, used to derive the partition-predicate
   *                            schema for iterative [[PartitionPredicate]] pushdown
   * @param output              scan output attributes
   * @param keyedPartitioning   the partitioning as the source reported it, at its full key width.
   *                            The raw [[HasPartitionKey]] rows are read and ordered against it, so
   *                            a projected partitioning must not be passed here: it would read each
   *                            key row at the wrong positions and types
   * @param originalPartitions  unfiltered partitions, read only when the scan is not re-planned
   * @return the partitions to read. Under a [[KeyedPartitioning]] there is one entry per original
   *         input partition: `Some(part)` for a survivor and `None` where a key's splits were
   *         entirely pruned, which is what preserves SPJ key alignment. Otherwise the entries are
   *         the partitions the scan re-planned, and their number need not match the original's.
   */
  def replanWithRuntimeFilters(
      scan: Scan,
      runtimeFilters: Seq[Expression],
      table: Table,
      output: Seq[AttributeReference],
      keyedPartitioning: Option[KeyedPartitioning],
      originalPartitions: => Seq[InputPartition]): Seq[Option[InputPartition]] = {
    val (filtered, newPartitions) = scan match {
      // A Catalyst scan is asked even when screening leaves no filter, unless it also implements
      // SupportsRuntimeV2Filtering, which pushRuntimeFilters rejects, or declares only the
      // deprecated `filter`, which pushRuntimeFilters calls as Spark 4.3 did.
      case catalystScan: SupportsRuntimeCatalystFiltering
          if runtimeFilters.nonEmpty && !catalystScan.isInstanceOf[SupportsRuntimeV2Filtering] &&
            !implementsOnlyDeprecatedFilter(catalystScan) =>
        val catalystFilters = catalystRuntimeFilters(catalystScan, runtimeFilters, output)
        (true, catalystScan.planInputPartitionsWithRuntimeFilters(catalystFilters.toArray))
      case _ =>
        val pushed = pushRuntimeFilters(scan, runtimeFilters, table, output)
        // call toBatch again to get filtered partitions
        (pushed, if (pushed) scan.toBatch.planInputPartitions() else Array.empty[InputPartition])
    }
    if (filtered) {
      keyedPartitioning match {
        case Some(k) =>
          if (newPartitions.exists(!_.isInstanceOf[HasPartitionKey])) {
            throw new SparkException("Data source must have preserved the original partitioning " +
                "during runtime filtering: not all partitions implement HasPartitionKey after " +
                "filtering")
          }

          val inputMap = k.partitionKeys.groupBy(identity).view.mapValues(_.size)
          val comparableKeyWrapperFactory = InternalRowComparableWrapper
            .getInternalRowComparableWrapperFactory(k.keyDataTypes)
          val filteredMap = newPartitions.groupBy(
            p => comparableKeyWrapperFactory(p.asInstanceOf[HasPartitionKey].partitionKey())
          )

          if (!filteredMap.keySet.subsetOf(inputMap.keySet)) {
            throw new SparkException("During runtime filtering, data source must not report new " +
                "partition keys that are not present in the original partitioning.")
          }

          // Pad the post-filter partitions with `None` per original key so SPJ key alignment with
          // the other side of the join is preserved when splits are entirely pruned.
          inputMap.toSeq
            .sortBy(_._1)(k.keyOrdering)
            .flatMap { case (key, size) =>
              // We require the new number of partitions to be equal or less than the old number of
              // partitions for a given key. In the case of less than, empty partitions are added.
              val fps = filteredMap.getOrElse(key, Array.empty)

              if (fps.size > size) {
                throw new SparkException("During runtime filtering, data source must not report " +
                  s"new partitions for a given key. Before: $size partitions. " +
                  s"After: ${fps.size} partitions")
              }

              fps.map(Some).padTo(size, None)
            }

        case None =>
          // no validation is needed as the data source did not report any specific partitioning
          newPartitions.toSeq.map(Some)
      }

    } else {
      val parts = originalPartitions
      (keyedPartitioning match {
        case Some(k) =>
          if (parts.exists(!_.isInstanceOf[HasPartitionKey])) {
            throw new SparkException("Original partitions must implement HasPartitionKey when " +
                "the scan reported a KeyedPartitioning.")
          }
          parts.sortBy(_.asInstanceOf[HasPartitionKey].partitionKey())(k.keyRowOrdering)

        case None => parts
      }).map(Some)
    }
  }

  /**
   * Returns one [[PartitionPredicateField]] per transform of `relation.table.partitioning`, if
   * the partitioning supports [[PartitionPredicate]] push down. None if not supported.
   */
  def getPartitionPredicateSchema(relation: DataSourceV2Relation)
  : Option[Seq[PartitionPredicateField]] = {
    getPartitionPredicateSchema(relation.table, relation.output)
  }

  /**
   * Returns one [[PartitionPredicateField]] per transform of `table.partitioning`, if the
   * partitioning supports [[PartitionPredicate]] push down. None if not supported.
   */
  def getPartitionPredicateSchema(table: Table, output: Seq[AttributeReference])
  : Option[Seq[PartitionPredicateField]] = {
    getPartitionPredicateSchema(table.partitioning, output)
  }

  /**
   * Returns one [[PartitionPredicateField]] per transform, in partitioning order, if the
   * partitioning supports [[PartitionPredicate]] push down. None if not supported.
   *
   * Only an identity transform yields a field with an attribute, so only filters over identity
   * partition columns become partition predicates. Any other transform is kept as a field without
   * an attribute: Spark cannot evaluate a filter against its partition value, but the field must
   * keep its ordinal since a predicate is evaluated against the full partition key. The
   * partitioning is not supported when it is empty, has no identity transform, or has an identity
   * transform that does not resolve against `output`.
   *
   * Use this overload when the caller has access to the partition transforms but not the
   * full [[Table]].
   */
  def getPartitionPredicateSchema(
      transforms: Array[Transform],
      output: Seq[AttributeReference]): Option[Seq[PartitionPredicateField]] = {
    if (transforms.isEmpty) {
      None
    } else {
      val rootStruct = StructType(output.map { a =>
        StructField(a.name, a.dataType, a.nullable)})
      val fields = transforms.flatMap {
        case t: IdentityTransform =>
          resolveIdentityPartitionField(t, rootStruct).map { sf =>
            PartitionPredicateField(t.ref.fieldNames().toSeq, Some(DataTypeUtils.toAttribute(sf)))
          }
        case t => Some(PartitionPredicateField(Seq(t.describe()), None))
      }
      if (fields.length == transforms.length && fields.exists(_.attrRef.isDefined)) {
        Some(fields.toSeq)
      } else {
        None
      }
    }
  }

  /**
   * Returns a [[StructField]] for the given identity partition
   * transform if it can be resolved, or `None` if it cannot be resolved.
   */
  private def resolveIdentityPartitionField(
      transform: IdentityTransform,
      rootStruct: StructType): Option[StructField] = {
    val names = transform.ref.fieldNames().toSeq
    try {
      rootStruct.findNestedField(names, resolver = SQLConf.get.resolver).map {
        case (_, leaf) => StructField(names.mkString("."), leaf.dataType, leaf.nullable)
      }
    } catch {
      case _: AnalysisException =>
        logWarning(log"Invalid partition reference: " +
          log"${MDC(LogKeys.FIELD_NAME, names.mkString("."))}," +
          log" skipping creation of PartitionPredicate.")
        None
    }
  }

  /**
   * Separates partition filters from data filters and converts pushable partition
   * filters to [[PartitionPredicateImpl]] instances.
   *
   * Callers must first flatten nested partition field references via
   * [[flattenNestedPartitionFilters]] with [[ExprId]] matching the [[PartitionPredicateField]]s.
   *
   * @param flattenedFilters Catalyst filter expressions with partition field references
   *                         already flattened.
   * @param partitionFields Partition field metadata.
   * @param keepOnEvalFailure whether a created predicate reports a partition as matching when it
   *                          cannot be evaluated, instead of propagating the failure.
   *                          See [[PartitionPredicateImpl]].
   * @return a pair of (created partition predicates, remaining filters not converted).
   */
  private[v2] def createPartitionPredicates(
      flattenedFilters: Seq[Expression],
      partitionFields: Seq[PartitionPredicateField],
      keepOnEvalFailure: Boolean = false)
  : (Seq[PartitionPredicateImpl], Seq[Expression]) = {
    val partitionAttributes = partitionFields.flatMap(_.attrRef)
    val (partFilters, nonPartitionFilters) =
      DataSourceUtils.getPartitionFiltersAndDataFilters(partitionAttributes, flattenedFilters)
    val (pushable, nonPushable) = partFilters.partition(isPushablePartitionFilter(_))
    val (partitionPredicates, errorPartitionPredicates) = pushable.partitionMap { e =>
      PartitionPredicateImpl(e, partitionFields, keepOnEvalFailure).toLeft(e)
    }
    (partitionPredicates, nonPartitionFilters ++ nonPushable ++ errorPartitionPredicates)
  }

  /**
   * If the scan supports iterative filtering, infer additional partition filters,
   * convert these and unused partition filters to PartitionPredicates,
   * and push them down in another pass. (See SPARK-55596)
   */
  private def pushPartitionPredicates(
      scanBuilder: SupportsPushDownV2Filters,
      partitionFields: Seq[PartitionPredicateField],
      remainingFilters: Seq[Expression]): Seq[Expression] = {
    val flattenedToOriginal = flattenNestedPartitionFilters(remainingFilters, partitionFields)
    val flattened = flattenedToOriginal.keys.toSeq
    val (partPredicates, remaining) = createPartitionPredicates(flattened, partitionFields)
    val rejectedPartitionFilters = scanBuilder.pushPredicates(partPredicates.toArray).map {
      p => p.asInstanceOf[PartitionPredicateImpl].expression
    }.toSeq
    (remaining ++ rejectedPartitionFilters)
      .filter(flattenedToOriginal.contains)
      .map(flattenedToOriginal)
  }

  /**
   * Creates [[PartitionPredicateImpl]] instances from runtime filter expressions.
   * Extracts Catalyst expressions from the runtime filters (unwrapping DPP and literalizing
   * scalar subqueries), then converts partition-column filters to [[PartitionPredicateImpl]].
   */
  private[v2] def createRuntimePartitionPredicates(
      runtimeFilters: Seq[Expression],
      partitionFields: Seq[PartitionPredicateField]): Seq[PartitionPredicateImpl] = {
    val catalystExprs = runtimeFilters.flatMap(unwrapRuntimeFilterExpression)
    val flattened = flattenNestedPartitionFilters(catalystExprs, partitionFields).keys
    // A runtime filter only prunes: its rows are filtered anyway, by the post-scan `FilterExec`
    // for a scalar subquery filter, by the join it was derived from for a DPP filter, and by the
    // rewrite re-applying its own condition for a row-level operation's group filter. So a
    // partition the source cannot evaluate can be kept rather than failing the query.
    createPartitionPredicates(flattened.toSeq, partitionFields, keepOnEvalFailure = true)._1
  }

  /** Unwraps a runtime filter to the Catalyst predicate for pushdown. */
  private def unwrapRuntimeFilterExpression(rf: Expression): Option[Expression] =
    rf match {
      case DynamicPruningExpression(in: InSubqueryExec) if in.isResultUnavailable =>
        None
      case DynamicPruningExpression(e) => Some(e)
      case _: DynamicPruning => None
      case f => Some(ExecScalarSubquery.replaceWithLiterals(f))
    }

  /**
   * Whether the data source can be trusted to evaluate `f` in place of Spark: a non-deterministic
   * expression would not give the same answer twice, and a Python UDF or a subquery cannot be
   * evaluated by the source at all. Spark will attempt to push only these expressions to the
   * data source.
   *
   * Spark will also call this before dropping a fully pushed runtime filter from the
   * post-scan filters, so that it never removes the only evaluator of a filter that Spark
   * refuses to push.
   *
   * @param includeSubquery whether a subquery in `f` should be tolerated. Only safe for a runtime
   * filter, which is pushed at execution time, after its subquery has been evaluated.
   */
  private[v2] def isPushablePartitionFilter(
      f: Expression,
      includeSubquery: Boolean = false): Boolean =
    f.deterministic &&
      !f.exists(_.isInstanceOf[PythonUDF]) &&
      // The tasks read files, not the driver that evaluates a partition filter.
      !LoadFileContent.readsFileInExpression(f) &&
      (includeSubquery || !SubqueryExpression.hasSubquery(f))

  /**
   * Whether `DataSourceV2Strategy` leaves no `FilterExec` for runtime filter `f`, so the scan is
   * its only evaluator: a pushable scalar subquery filter, not a DPP filter, over attributes the
   * scan declared fully pushed. Both that strategy and [[pushRuntimeFilters]] decide with this.
   */
  private[v2] def isFullyPushedRuntimeFilter(
      f: Expression,
      fullyPushedAttrs: => AttributeSet): Boolean =
    mayBeFullyPushed(f) && f.references.subsetOf(fullyPushedAttrs)

  private def mayBeFullyPushed(f: Expression): Boolean =
    !f.isInstanceOf[DynamicPruning] && f.references.nonEmpty &&
      isPushablePartitionFilter(f, includeSubquery = true)

  /**
   * Replaces all partition column references with canonical [[AttributeReference]]s
   * provided by the matching [[PartitionPredicateField]].
   *
   * Nested struct accesses on partition fields are replaced with flat [[AttributeReference]]s
   * whose names match the partition schema. For example, given a table partitioned by `s.tz`
   * (identity transform on a nested field), the analyzer produces
   * `GetStructField(attr("s"), "tz")`. This method replaces that chain with `attr("s.tz")`.
   *
   * Returns a map from flattened expression to original.
   */
  private[v2] def flattenNestedPartitionFilters(
      filters: Seq[Expression],
      partitionFields: Seq[PartitionPredicateField])
  : Map[Expression, Expression] = {
    val pathToAttr = partitionFields.collect {
      case PartitionPredicateField(names, Some(attr)) => names -> attr
    }.toMap
    filters.map(f => doNormalizePartitionFilters(f, pathToAttr) -> f).toMap
  }

  private def doNormalizePartitionFilters(
      expr: Expression,
      pathToAttr: Map[Seq[String], AttributeReference]): Expression = {
    expr.mapChildren(
      doNormalizePartitionFilters(_, pathToAttr)
    ) match {
      case g: GetStructField => flattenStructFieldChain(g) match {
        case Some((root, suffix)) => resolvePartitionAttr(root.name +: suffix, g, pathToAttr)
        case None => g // Not a partition field
      }
      case a: AttributeReference => resolvePartitionAttr(Seq(a.name), a, pathToAttr)
      case other => other // Not a partition field
    }
  }

  private def resolvePartitionAttr(
      fieldPath: Seq[String],
      expr: Expression,
      pathToAttr: Map[Seq[String], AttributeReference]): Expression = {
    pathToAttr.collectFirst {
      case (path, attr) if pathsMatch(fieldPath, path) => attr.withNullability(expr.nullable)
    }.getOrElse(expr)
  }

  /**
   * Flattens a nested [[GetStructField]] chain into the root
   * [[AttributeReference]] and its field-name path. Returns `None`
   * when the expression is not a nested struct access.
   *
   * Example: `GetStructField(GetStructField(a#1, "x"), "y")`
   *   returns `Some((a#1, Seq("x", "y")))`.
   */
  private def flattenStructFieldChain(
      expr: Expression): Option[(AttributeReference, Seq[String])] = {
    def flatten(e: Expression): Option[(AttributeReference, Seq[String])] = e match {
      case ar: AttributeReference => Some((ar, Seq.empty))
      case g: GetStructField =>
        flatten(g.child).map { case (ar, tail) => (ar, tail :+ g.extractFieldName) }
      case _ => None
    }
    flatten(expr).filter(_._2.nonEmpty)
  }

  private def pathsMatch(left: Seq[String], right: Seq[String]): Boolean = {
    val resolver = SQLConf.get.resolver
    left.length == right.length && left.zip(right).forall { case (a, b) => resolver(a, b) }
  }

  /**
   * Normally translated filters (postScanFilters) are simple filters that can be
   * evaluated faster, while the untranslated filters are complicated filters
   * that take more time to evaluate, so we want to evaluate the translatable
   * filters first.
   * V2ScanRelationPushDown may restore the original query order afterward.
   */
  private def prioritizeFilters(
      filters: Seq[Expression],
      untranslatableFilterSet: ExpressionSet): Seq[Expression] = {
    val (translatable, untranslatable) = filters.partition(!untranslatableFilterSet.contains(_))
    translatable ++ untranslatable
  }

  /**
   * Pushes down TableSample to the data source Scan
   */
  def pushTableSample(scanBuilder: ScanBuilder, sample: TableSampleInfo): Boolean = {
    scanBuilder match {
      case s: SupportsPushDownTableSample =>
        s.pushTableSample(
          sample.lowerBound, sample.upperBound, sample.withReplacement, sample.seed,
          sample.sampleMethod match {
            case SampleMethod.Bernoulli => SampleMethodV2.BERNOULLI
            case SampleMethod.System => SampleMethodV2.SYSTEM
          })
      case _ => false
    }
  }

  /**
   * Pushes down LIMIT to the data source Scan.
   *
   * @return the tuple of Boolean. The first Boolean value represents whether to push down, and
   *         the second Boolean value represents whether to push down partially, which means
   *         Spark will keep the Limit and do it again.
   */
  def pushLimit(scanBuilder: ScanBuilder, limit: Int): (Boolean, Boolean) = {
    scanBuilder match {
      case s: SupportsPushDownLimit if s.pushLimit(limit) =>
        (true, s.isPartiallyPushed)
      case _ => (false, false)
    }
  }

  /**
   * Pushes down OFFSET to the data source Scan.
   *
   * @return the Boolean value represents whether to push down.
   */
  def pushOffset(scanBuilder: ScanBuilder, offset: Int): Boolean = {
    scanBuilder match {
      case s: SupportsPushDownOffset =>
        s.pushOffset(offset)
      case _ => false
    }
  }

  /**
   * Pushes down top N to the data source Scan.
   *
   * @return the tuple of Boolean. The first Boolean value represents whether to push down, and
   *         the second Boolean value represents whether to push down partially, which means
   *         Spark will keep the Sort and Limit and do it again.
   */
  def pushTopN(
      scanBuilder: ScanBuilder,
      order: Array[SortOrder],
      limit: Int): (Boolean, Boolean) = {
    scanBuilder match {
      case s: SupportsPushDownTopN if s.pushTopN(order, limit) =>
        (true, s.isPartiallyPushed)
      case _ => (false, false)
    }
  }

  /**
   * Applies column pruning to the data source, w.r.t. the references of the given expressions.
   *
   * @return the `Scan` instance (since column pruning is the last step of operator pushdown),
   *         and new output attributes after column pruning.
   */
  def pruneColumns(
      scanBuilder: ScanBuilder,
      relation: DataSourceV2Relation,
      projects: Seq[NamedExpression],
      filters: Seq[Expression]): (Scan, Seq[AttributeReference]) = {
    val exprs = projects ++ filters
    val requiredColumns = AttributeSet(exprs.flatMap(_.references))
    val neededOutput = relation.output.filter(requiredColumns.contains)

    scanBuilder match {
      case r: SupportsPushDownRequiredColumns if SQLConf.get.nestedSchemaPruningEnabled =>
        val rootFields = SchemaPruning.identifyRootFields(projects, filters)
        val prunedSchema = if (rootFields.nonEmpty) {
          SchemaPruning.pruneSchema(relation.schema, rootFields)
        } else {
          new StructType()
        }
        val neededFieldNames = neededOutput.map(_.name).toSet
        r.pruneColumns(schemaForScan(
          relation.table, StructType(prunedSchema.filter(f => neededFieldNames.contains(f.name)))))
        val scan = r.build()
        scan -> toOutputAttrs(scan.readSchema(), relation)

      case r: SupportsPushDownRequiredColumns =>
        r.pruneColumns(schemaForScan(relation.table, neededOutput.toStructType))
        val scan = r.build()
        // always project, in case the relation's output has been updated and doesn't match
        // the underlying table schema
        scan -> toOutputAttrs(scan.readSchema(), relation)

      case _ => scanBuilder.build() -> relation.output
    }
  }

  /**
   * Returns the schema that a scan of `table` is asked to read for `schema`, some columns of the
   * relation. The relation only has an OBJECT if the table has the type or its stored form.
   */
  def schemaForScan(table: Table, schema: StructType): StructType =
    CatalogV2Util.schemaForConnector(table, catalog = None, schema)

  /**
   * Returns `field`, which a scan reads for `column`, with the OBJECT types of `column`. The scan
   * of a table that has the stored form of the OBJECT type returns a STRUCT, with the same layout.
   * A scan can report NOT NULL attributes as nullable, so their nullability is that of `column`.
   */
  def restoreObjectTypes(field: StructField, column: Attribute): StructField = {
    if (column.dataType.existsRecursively(_.isInstanceOf[SqlObjectType])) {
      val like = StructType(Seq(StructField(field.name, column.dataType)))
      val restored = ObjectTypeEncoding.restoreTypes(
        StructType(Seq(field)), like, likeNullability = true).asInstanceOf[StructType].head
      // The type string for CHAR and VARCHAR has the OBJECT types too.
      val typeString = CharVarcharUtils.getRawTypeString(column.metadata)
      if (typeString.isDefined && CharVarcharUtils.getRawTypeString(field.metadata).isDefined) {
        restored.copy(metadata = new MetadataBuilder().withMetadata(restored.metadata)
          .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, typeString.get)
          .build())
      } else {
        restored
      }
    } else {
      field
    }
  }

  // The reader determines the layout; the analyzed CHAR/VARCHAR declaration determines the
  // bounds and collation. Do not restore nested fields the source pruned.
  private def toOutputField(
      field: StructField,
      analyzed: AttributeReference,
      restoreFromMetadata: Boolean): StructField = {
    val keepTypes = CharVarcharUtils.hasCharVarchar(analyzed.dataType)
    val read = CharVarcharUtils.charVarcharField(field, keepTypes)
    // A flag-off STRING output keeps the reader's collation, even if the table metadata
    // records a CHAR/VARCHAR declaration. First-class types remain part of the analyzed plan.
    if (read.dataType == analyzed.dataType || (!keepTypes && !restoreFromMetadata)) {
      read
    } else {
      val declared = if (keepTypes) Some(analyzed.dataType) else {
        CharVarcharUtils.getRawType(analyzed.metadata)
      }
      declared.fold(read) { dt =>
        read.copy(dataType = CharVarcharUtils.restoreCharVarcharType(read.dataType, dt, keepTypes))
      }
    }
  }

  def toOutputAttrs(
      schema: StructType,
      relation: DataSourceV2Relation): Seq[AttributeReference] = {
    val nameToAttr = Utils.toMap(relation.output.map(_.name), relation.output)
    val operationRead = relation.charVarcharReadMode.isDefined &&
      relation.table.isInstanceOf[RowLevelOperationTable]
    schema.map { field =>
      val orig = nameToAttr(field.name)
      val readField = toOutputField(
        restoreObjectTypes(field, orig), orig, restoreFromMetadata = relation.readPolicy.inScan)
      // Keep exprId. Drop __CHAR_VARCHAR_TYPE_STRING only when the relation
      // attribute already has none; keep it otherwise. This runs in the
      // optimizer with no second padding pass, so re-stamping a cleaned
      // attribute would look unpadded when a V2 scan readSchema() still
      // surfaces CHAR/VARCHAR. File sources usually already substituted
      // STRING, so the stamp was latent. AnalyzedSchemaProjection keeps
      // cleaned metadata across versioned-table refresh, so a padded
      // relation still arrives unstamped. Do not key off the session conf.
      val readMetadata = if (CharVarcharUtils.getRawTypeString(orig.metadata).isEmpty) {
        CharVarcharUtils.cleanMetadata(readField.metadata)
      } else {
        readField.metadata
      }
      // The write uses the analyzed type and metadata of its target columns, including hidden
      // metadata columns. A connector may report bare STRING for a declared CHAR.
      val metadata = if (operationRead && orig.metadata != readMetadata) {
        new MetadataBuilder().withMetadata(readMetadata).withMetadata(orig.metadata).build()
      } else {
        readMetadata
      }
      AttributeReference(readField.name, readField.dataType, readField.nullable, metadata)(
        orig.exprId)
    }
  }
}
