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

package org.apache.spark.sql.execution.exchange

import java.util.concurrent.atomic.AtomicReference
import java.util.function.Supplier

import scala.concurrent.{ExecutionContext, Future, Promise}

import org.apache.spark._
import org.apache.spark.internal.config
import org.apache.spark.rdd.{RDD, RDDOperationScope}
import org.apache.spark.serializer.Serializer
import org.apache.spark.shuffle.{ShuffleWriteMetricsReporter, ShuffleWriteProcessor}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  Attribute, BoundReference, CollationAwareMurmur3Hash, GenericInternalRow, Literal, Pmod,
  SortOrder, UnsafeProjection, UnsafeRow, UnsafeRowChecksum}
import org.apache.spark.sql.catalyst.expressions.BindReferences.bindReferences
import org.apache.spark.sql.catalyst.expressions.codegen.LazilyGeneratedOrdering
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics, SQLShuffleReadMetricsReporter, SQLShuffleWriteMetricsReporter}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.util.{MutablePair, ThreadUtils}
import org.apache.spark.util.collection.unsafe.sort.{PrefixComparators, RecordComparator}
import org.apache.spark.util.random.XORShiftRandom

/**
 * Common trait for all shuffle exchange implementations to facilitate pattern matching.
 */
trait ShuffleExchangeLike extends Exchange {
  /**
   * Returns the number of mappers of this shuffle.
   */
  def numMappers: Int

  /**
   * Returns the shuffle partition number.
   */
  def numPartitions: Int

  /**
   * Returns the advisory partition size.
   */
  def advisoryPartitionSize: Option[Long]

  /**
   * The origin of this shuffle operator.
   */
  def shuffleOrigin: ShuffleOrigin

  /**
   * Whether this shuffle was inserted to guarantee CTE (subplan) reuse.
   *
   * When true, shuffle-planning rules must treat this exchange as immutable so that all
   * references to the same CTE stay canonically equal and dedup into a single
   * `ReusedExchangeExec`. In particular `EnsureRequirements` must not rewrite its
   * partitioning in place; a consumer needing a different partitioning wraps it in a new
   * shuffle instead. A shuffle qualifies when it carries the `LOCAL_SHUFFLE_FOR_CTE`
   * origin, which is only produced for CTE reuse.
   */
  def isCreatedForSubplanReuse: Boolean = shuffleOrigin.isInstanceOf[LOCAL_SHUFFLE_FOR_CTE]

  @transient
  private lazy val promise = Promise[MapOutputStatistics]()

  @transient
  private lazy val completionFuture
  : scala.concurrent.Future[MapOutputStatistics] = promise.future

  @transient
  private[sql] // Exposed for testing
  val futureAction = new AtomicReference[Option[FutureAction[MapOutputStatistics]]](None)

  @transient
  private var isCancelled: Boolean = false

  @transient
  private lazy val triggerFuture: java.util.concurrent.Future[Any] = {
    SQLExecution.withThreadLocalCaptured(session, ShuffleExchangeExec.executionContext) {
      try {
        // Trigger shuffle preparation which can involve expensive operations like waiting on
        // subqueries and file listing.
        executeQuery(null)
        // Submit shuffle job if not cancelled.
        this.synchronized {
          if (isCancelled) {
            promise.tryFailure(new SparkException("Shuffle cancelled."))
          } else {
            val shuffleJob = RDDOperationScope.withScope(sparkContext, nodeName, false, true) {
              mapOutputStatisticsFuture
            }
            shuffleJob match {
              case action: FutureAction[MapOutputStatistics] => futureAction.set(Some(action))
              case _ =>
            }
            promise.completeWith(shuffleJob)
          }
        }
        null
      } catch {
        case e: Throwable =>
          promise.tryFailure(e)
          throw e
      }
    }
  }

  /**
   * The asynchronous job that materializes the shuffle. It also does the preparations work,
   * such as waiting for the subqueries.
   */
  final def submitShuffleJob(): Future[MapOutputStatistics] = {
    triggerFuture
    completionFuture
  }

  /**
   * Cancels the shuffle job with an optional reason.
   */
  final def cancelShuffleJob(reason: Option[String]): Unit = this.synchronized {
    if (!isCancelled) {
      isCancelled = true
      futureAction.get().foreach(_.cancel(reason))
    }
  }

  protected def mapOutputStatisticsFuture: Future[MapOutputStatistics]

  /**
   * Returns the shuffle RDD with specified partition specs.
   */
  def getShuffleRDD(partitionSpecs: Array[ShufflePartitionSpec]): RDD[_]

  /**
   * Returns the runtime statistics after shuffle materialization.
   */
  def runtimeStatistics: Statistics

  /**
   * The shuffle ID.
   */
  def shuffleId: Int
}

// Describes where the shuffle operator comes from.
sealed trait ShuffleOrigin

// Indicates that the shuffle operator was added by the internal `EnsureRequirements` rule. It
// means that the shuffle operator is used to ensure internal data partitioning requirements and
// Spark is free to optimize it as long as the requirements are still ensured.
case object ENSURE_REQUIREMENTS extends ShuffleOrigin

// Indicates that the shuffle operator was added by the user-specified repartition operator. Spark
// can still optimize it via changing shuffle partition number, as data partitioning won't change.
case object REPARTITION_BY_COL extends ShuffleOrigin

// Indicates that the shuffle operator was added by the user-specified repartition operator with
// a certain partition number. Spark can't optimize it.
case object REPARTITION_BY_NUM extends ShuffleOrigin

// Indicates that the shuffle operator was added by the user-specified rebalance operator.
// Spark will try to rebalance partitions that make per-partition size not too small and not
// too big. Local shuffle read will be used if possible to reduce network traffic.
case object REBALANCE_PARTITIONS_BY_NONE extends ShuffleOrigin

// Indicates that the shuffle operator was added by the user-specified rebalance operator with
// columns. Spark will try to rebalance partitions that make per-partition size not too small and
// not too big.
// Different from `REBALANCE_PARTITIONS_BY_NONE`, local shuffle read cannot be used for it as
// the output needs to be partitioned by the given columns.
case object REBALANCE_PARTITIONS_BY_COL extends ShuffleOrigin

// Indicates that the shuffle operator was added by the internal `EnsureRequirements` rule, but
// was required by a stateful operator. The physical partitioning is static and Spark shouldn't
// change it.
case object REQUIRED_BY_STATEFUL_OPERATOR extends ShuffleOrigin

// Indicates that the shuffle operator facilitates CTE reuse. The `cteId` is the plan-reuse id of
// the shared body, which every reference of one sealed definition carries. Sealed definitions
// whose deterministic bodies are canonically equal share it, and so does a sealed definition whose
// body only selects another sealed definition. It is not the CTERelationDef id that plans print.
case class LOCAL_SHUFFLE_FOR_CTE(cteId: Long) extends ShuffleOrigin

// Indicates that the shuffle operator was changed by `PreserveOrderingForLimitAndOffset` to keep
// the order of a global sort for the LIMIT/OFFSET above it: it has a `MapIndexPartitioning` and is
// read as one partition that concatenates its reducers in index order. The AQE rules that change
// how a shuffle is read, such as coalescing its partitions or reading them locally, do not apply
// to it: a read over several reducers at once would fetch their blocks in arrival order again.
case object ORDERED_LIMIT extends ShuffleOrigin

/**
 * Performs a shuffle that will result in the desired partitioning.
 */
case class ShuffleExchangeExec(
    override val outputPartitioning: Partitioning,
    child: SparkPlan,
    shuffleOrigin: ShuffleOrigin = ENSURE_REQUIREMENTS,
    advisoryPartitionSize: Option[Long] = None,
    pipelined: Boolean = false)
  extends ShuffleExchangeLike {

  private lazy val writeMetrics =
    SQLShuffleWriteMetricsReporter.createShuffleWriteMetrics(sparkContext)
  private[sql] lazy val readMetrics =
    SQLShuffleReadMetricsReporter.createShuffleReadMetrics(sparkContext)
  override lazy val metrics = Map(
    "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
    "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions")
  ) ++ readMetrics ++ writeMetrics

  override def nodeName: String = "Exchange"

  // Batch and streaming RTM rules mark existing exchanges. A case-class copy drops TreeNode tags,
  // including the link to the logical plan, so preserve them when enabling pipelined shuffle.
  private[sql] def withPipelinedShuffle: ShuffleExchangeExec = {
    val marked = copy(pipelined = true)
    marked.copyTagsFrom(this)
    marked
  }

  // The default arg string is positional, so printing `pipelined` unconditionally would add a bare
  // `false` to every shuffle in every plan. Show it only when set, and name it when shown.
  override def stringArgs: Iterator[Any] = {
    // `pipelined` is the last field, so drop it positionally rather than by value; argString drops
    // the child on its own. Exchange's `[plan_id=...]` suffix is re-appended here.
    val argsWithoutPipelined = productIterator.toSeq.dropRight(1).iterator
    val pipelinedArg = if (pipelined) Iterator("isPipelined=true") else Iterator.empty
    val candidate = getTagValue(DistributedPipelinedShuffle.candidate)
      .iterator.map(_ => "batchPipelinedCandidate=true")
    argsWithoutPipelined ++ pipelinedArg ++ candidate ++ Iterator(s"[plan_id=$id]")
  }

  private lazy val serializer: Serializer =
    new UnsafeRowSerializer(child.output.size, longMetric("dataSize"))

  @transient lazy val inputRDD: RDD[InternalRow] = child.execute()

  // 'mapOutputStatisticsFuture' is only needed when enable AQE.
  @transient
  override lazy val mapOutputStatisticsFuture: Future[MapOutputStatistics] = {
    if (inputRDD.getNumPartitions == 0) {
      Future.successful(null)
    } else {
      sparkContext.submitMapStage(shuffleDependency)
    }
  }

  override def numMappers: Int = shuffleDependency.rdd.getNumPartitions

  override def numPartitions: Int = shuffleDependency.partitioner.numPartitions

  override def getShuffleRDD(partitionSpecs: Array[ShufflePartitionSpec]): RDD[InternalRow] = {
    // A map-index shuffle keeps its order only when read as a single ordered partition, as
    // `doExecute` reads it; any other read would fetch its reducers in arrival order.
    if (outputPartitioning == MapIndexPartitioning && (partitionSpecs.length != 1 ||
        !partitionSpecs.head.isInstanceOf[OrderedCoalescedPartitionSpec])) {
      throw SparkException.internalError("A map-index shuffle must be read as one " +
        s"OrderedCoalescedPartitionSpec, got ${partitionSpecs.mkString("[", ", ", "]")}.")
    }
    new ShuffledRowRDD(shuffleDependency, readMetrics, partitionSpecs)
  }

  override def runtimeStatistics: Statistics = {
    val dataSize = metrics("dataSize").value
    val rowCount = metrics(SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN).value
    Statistics(dataSize, Some(rowCount))
  }

  override def shuffleId: Int = shuffleDependency.shuffleId

  // Cleanup after a failed prefix must not construct dependencies or start broadcast jobs.
  @transient @volatile private var allocatedShuffleId: Option[Int] = None
  private[execution] def initializedShuffleId: Option[Int] = allocatedShuffleId

  /**
   * A [[ShuffleDependency]] that will partition rows of its child based on
   * the partitioning scheme defined in `newPartitioning`. Those partitions of
   * the returned ShuffleDependency will be the input of shuffle.
   */
  @transient
  lazy val shuffleDependency : ShuffleDependency[Int, InternalRow, InternalRow] = {
    // Wrap in the exchange's RDD scope so that any wrapper RDDs created during shuffle dependency
    // preparation (e.g. by prepareShuffleDependency's mapPartitionsInternal calls) get this
    // exchange's scope ID.
    RDDOperationScope.withScope(sparkContext, nodeName, false, true, rddScopeId) {
      val dep = ShuffleExchangeExec.prepareShuffleDependency(
        inputRDD,
        child.output,
        outputPartitioning,
        serializer,
        writeMetrics,
        pipelined)
      allocatedShuffleId = Some(dep.shuffleId)
      metrics("numPartitions").set(dep.partitioner.numPartitions)
      val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
      SQLMetrics.postDriverMetricUpdates(
        sparkContext, executionId, metrics("numPartitions") :: Nil)
      dep
    }
  }

  protected override def doExecute(): RDD[InternalRow] = {
    // The ShuffleRowRDD will be cached in SparkPlan.executeRDD and reused if this plan is used by
    // multiple plans.
    outputPartitioning match {
      case MapIndexPartitioning =>
        new ShuffledRowRDD(shuffleDependency, readMetrics, Array(orderedReadSpec))
      case _ => new ShuffledRowRDD(shuffleDependency, readMetrics)
    }
  }

  /**
   * The one partition a map-index shuffle is read as: its reducers in index order, leaving out the
   * ones known to be empty. Under AQE the map output statistics are known by the time the stage is
   * executed; otherwise every reducer is listed, and an empty one fetches nothing.
   */
  private def orderedReadSpec: ShufflePartitionSpec = {
    val numReducers = shuffleDependency.partitioner.numPartitions
    val sizes = futureAction.get().flatMap(_.value).flatMap(_.toOption).flatMap(Option(_))
      .map(_.bytesByPartitionId)
    val reducers = sizes match {
      case Some(bytes) => (0 until numReducers).filter(bytes(_) > 0)
      case None => 0 until numReducers
    }
    OrderedCoalescedPartitionSpec(reducers)
  }

  // A map-index shuffle is read as one partition concatenating its child's partitions in index
  // order, each in the order the child produced it, so a child ordering holds across them only
  // when the child is globally ordered: in a single partition, or range-partitioned with range
  // keys that are a prefix of that ordering or of which that ordering is a prefix
  // (`isGloballyOrdered`). Every other shuffle has no ordering.
  override def outputOrdering: Seq[SortOrder] = outputPartitioning match {
    case MapIndexPartitioning if ShuffleExchangeExec.isGloballyOrdered(child) =>
      child.outputOrdering
    case _ => Nil
  }

  override protected def withNewChildInternal(newChild: SparkPlan): ShuffleExchangeExec =
    copy(child = newChild)
}

object ShuffleExchangeExec {
  /**
   * Whether `plan`'s rows are in `plan.outputOrdering` across its partitions, not only within
   * each: it has one partition, or it is range-partitioned with range keys that are a prefix of
   * that ordering, as the output of a global sort is, or of which that ordering is a prefix,
   * since lexicographic bounds on (a, b) keep a non-decreasing across partitions.
   */
  def isGloballyOrdered(plan: SparkPlan): Boolean = plan.outputOrdering.nonEmpty && {
    plan.outputPartitioning match {
      case SinglePartition => true
      case RangePartitioning(ordering, _) =>
        SortOrder.orderingSatisfies(plan.outputOrdering, ordering) ||
          SortOrder.orderingSatisfies(ordering, plan.outputOrdering)
      case _ => false
    }
  }


  private[execution] val executionContext = ExecutionContext.fromExecutorService(
    ThreadUtils.newDaemonCachedThreadPool("shuffle-exchange",
      SQLConf.get.getConf(StaticSQLConf.SHUFFLE_EXCHANGE_MAX_THREAD_THRESHOLD)))

  /**
   * Determines whether records must be defensively copied before being sent to the shuffle.
   * Several of Spark's shuffle components will buffer deserialized Java objects in memory. The
   * shuffle code assumes that objects are immutable and hence does not perform its own defensive
   * copying. In Spark SQL, however, operators' iterators return the same mutable `Row` object. In
   * order to properly shuffle the output of these operators, we need to perform our own copying
   * prior to sending records to the shuffle. This copying is expensive, so we try to avoid it
   * whenever possible. This method encapsulates the logic for choosing when to copy.
   *
   * In the long run, we might want to push this logic into core's shuffle APIs so that we don't
   * have to rely on knowledge of core internals here in SQL.
   *
   * See SPARK-2967, SPARK-4479, and SPARK-7375 for more discussion of this issue.
   *
   * @param partitioner the partitioner for the shuffle
   * @return true if rows should be copied before being shuffled, false otherwise
   */
  private def needToCopyObjectsBeforeShuffle(
      partitioner: Partitioner,
      pipelined: Boolean): Boolean = {
    if (pipelined) {
      return SparkEnv.get.pipelinedShuffleManager.requiresDetachedRecords
    }
    // Note: even though we only use the partitioner's `numPartitions` field, we require it to be
    // passed instead of directly passing the number of partitions in order to guard against
    // corner-cases where a partitioner constructed with `numPartitions` partitions may output
    // fewer partitions (like RangePartitioner, for example).
    val conf = SparkEnv.get.conf
    // The remaining cases concern the regular shuffle manager.
    val shuffleManager = SparkEnv.get.blockingShuffleManager
    val sortBasedShuffleOn = shuffleManager.isInstanceOf[SortShuffleManager]
    val bypassMergeThreshold = conf.get(config.SHUFFLE_SORT_BYPASS_MERGE_THRESHOLD)
    val numParts = partitioner.numPartitions
    if (sortBasedShuffleOn) {
      if (numParts <= bypassMergeThreshold) {
        // If we're using the original SortShuffleManager and the number of output partitions is
        // sufficiently small, then Spark will fall back to the hash-based shuffle write path, which
        // doesn't buffer deserialized records.
        // Note that we'll have to remove this case if we fix SPARK-6026 and remove this bypass.
        false
      } else if (numParts <= SortShuffleManager.MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE) {
        // SPARK-4550 and  SPARK-7081 extended sort-based shuffle to serialize individual records
        // prior to sorting them. This optimization is only applied in cases where shuffle
        // dependency does not specify an aggregator or ordering and the record serializer has
        // certain properties and the number of partitions doesn't exceed the limitation. If this
        // optimization is enabled, we can safely avoid the copy.
        //
        // Exchange never configures its ShuffledRDDs with aggregators or key orderings, and the
        // serializer in Spark SQL always satisfy the properties, so we only need to check whether
        // the number of partitions exceeds the limitation.
        false
      } else {
        // Spark's SortShuffleManager uses `ExternalSorter` to buffer records in memory, so we must
        // copy.
        true
      }
    } else {
      // Catch-all case to safely handle any future ShuffleManager implementations.
      true
    }
  }

  /**
   * Returns a [[ShuffleDependency]] that will partition rows of its child based on
   * the partitioning scheme defined in `newPartitioning`. Those partitions of
   * the returned ShuffleDependency will be the input of shuffle.
   */
  def prepareShuffleDependency(
      rdd: RDD[InternalRow],
      outputAttributes: Seq[Attribute],
      newPartitioning: Partitioning,
      serializer: Serializer,
      writeMetrics: Map[String, SQLMetric],
      pipelined: Boolean = false)
    : ShuffleDependency[Int, InternalRow, InternalRow] = {
    val part: Partitioner = newPartitioning match {
      case RoundRobinPartitioning(numPartitions) => new HashPartitioner(numPartitions)
      case HashPartitioning(_, n) =>
        // For HashPartitioning, the partitioning key is already a valid partition ID, as we use
        // `HashPartitioning.partitionIdExpression` to produce partitioning key.
        new PartitionIdPassthrough(n)
      case NullAwareHashPartitioning(_, n) =>
        // The null-aware extractor below produces partition IDs directly:
        // Pmod(hash, n) for non-NULL keys, and a round-robin counter for NULL keys.
        new PartitionIdPassthrough(n)
      case ShufflePartitionIdPassThrough(_, n) =>
        // For ShufflePartitionIdPassThrough, the DirectShufflePartitionID expression directly
        // produces partition IDs, so we use PartitionIdPassthrough to pass them through directly.
        new PartitionIdPassthrough(n)
      case RangePartitioning(sortingExpressions, numPartitions) =>
        // Extract only fields used for sorting to avoid collecting large fields that does not
        // affect sorting result when deciding partition bounds in RangePartitioner
        val rddForSampling = rdd.mapPartitionsInternal { iter =>
          val projection =
            UnsafeProjection.create(sortingExpressions.map(_.child), outputAttributes)
          val mutablePair = new MutablePair[InternalRow, Null]()
          // Internally, RangePartitioner runs a job on the RDD that samples keys to compute
          // partition bounds. To get accurate samples, we need to copy the mutable keys.
          iter.map(row => mutablePair.update(projection(row).copy(), null))
        }
        // Construct ordering on extracted sort key.
        val orderingAttributes = sortingExpressions.zipWithIndex.map { case (ord, i) =>
          ord.copy(child = BoundReference(i, ord.dataType, ord.nullable))
        }
        implicit val ordering = new LazilyGeneratedOrdering(orderingAttributes)
        new RangePartitioner(
          numPartitions,
          rddForSampling,
          ascending = true,
          samplePointsPerPartitionHint = SQLConf.get.rangeExchangeSampleSizePerPartition)
      case SinglePartition => new ConstantPartitioner
      case MapIndexPartitioning =>
        // One reducer per map partition; the extractor below returns the map partition index,
        // which is already a partition id.
        new PartitionIdPassthrough(rdd.getNumPartitions)
      case k: KeyedPartitioning =>
        // `partitionKeys` is the physical layout its producer declared: partition `i` holds key
        // `partitionKeys(i)`. Keep that order, whatever it is -- it need not be sorted, and
        // re-deriving one here would disagree with the side this shuffle co-partitions with.
        // Unique keys are a precondition, since each key gets exactly one partition;
        // `KeyedShuffleSpec.canCreatePartitioning` is what refuses an ungrouped partitioning.
        assert(k.isGrouped,
          s"Expected a grouped KeyedPartitioning on ${k.expressions}, but got ${k.numPartitions} " +
            "partition keys with duplicates among them")
        // The map keys and the lookup keys produced by `getPartitionKeyExtractor` below are
        // wrapped through the same `InternalRowComparableWrapper` factory over this
        // partitioning's expression data types, so map lookups share the exact equivalence
        // (`RowOrdering`, e.g. binary keys by content, -0.0 == 0.0, NaNs equal) that grouped and
        // de-duplicated `partitionKeys`. Re-wrapping the stored keys, which were built at
        // `keyDataTypes`, is what makes the two type lists agree, and a mismatch is silent:
        // `KeyGroupedPartitioner.getPartition` answers a miss with the key's hash (SPARK-59054).
        val wrapperFactory = InternalRowComparableWrapper
          .getInternalRowComparableWrapperFactory(k.expressionDataTypes)
        val valueMap = k.partitionKeys.map(key => wrapperFactory(key.row)).zipWithIndex
          .toMap[Any, Int]
        new KeyGroupedPartitioner(valueMap, k.numPartitions)
      case _ => throw SparkException.internalError(s"Exchange not implemented for $newPartitioning")
      // TODO: Handle BroadcastPartitioning.
    }
    def getPartitionKeyExtractor(): InternalRow => Any = newPartitioning match {
      case RoundRobinPartitioning(numPartitions) =>
        // Distributes elements evenly across output partitions, starting from a random partition.
        // nextInt(numPartitions) implementation has a special case when bound is a power of 2,
        // which is basically taking several highest bits from the initial seed, with only a
        // minimal scrambling. Due to deterministic seed, using the generator only once,
        // and lack of scrambling, the position values for power-of-two numPartitions always
        // end up being almost the same regardless of the index. substantially scrambling the
        // seed by hashing will help. Refer to SPARK-21782 for more details.
        val partitionId = TaskContext.get().partitionId()
        var position = new XORShiftRandom(partitionId).nextInt(numPartitions)
        (row: InternalRow) => {
          // The HashPartitioner will handle the `mod` by the number of partitions
          position += 1
          position
        }
      case h: HashPartitioning =>
        val projection = UnsafeProjection.create(h.partitionIdExpression :: Nil, outputAttributes)
        row => projection(row).getInt(0)
      case h: NullAwareHashPartitioning =>
        // Non-NULL keys must produce the same partition id as
        // HashPartitioning.partitionIdExpression so opted-in HashShuffleSpec and
        // NullAwareHashShuffleSpec inputs stay aligned.
        val joinKeyProjection = UnsafeProjection.create(h.expressions, outputAttributes)
        val boundJoinKeys = h.expressions.zipWithIndex.map { case (expr, index) =>
          BoundReference(index, expr.dataType, expr.nullable)
        }
        val partitionIdExpression = Pmod(
          new CollationAwareMurmur3Hash(boundJoinKeys),
          Literal(h.numPartitions))
        val partitionIdProjection = UnsafeProjection.create(partitionIdExpression :: Nil)
        var nullKeyPartition =
          new XORShiftRandom(TaskContext.get().partitionId()).nextInt(h.numPartitions)
        row => {
          val joinKeys = joinKeyProjection(row)
          if (joinKeys.anyNull()) {
            // NULL join keys cannot match under ordinary equi-join semantics. Spread them
            // round-robin within each map task so identical rows do not collapse to one reducer.
            val partition = nullKeyPartition
            nullKeyPartition = (nullKeyPartition + 1) % h.numPartitions
            partition
          } else {
            partitionIdProjection(joinKeys).getInt(0)
          }
        }
      case RangePartitioning(sortingExpressions, _) =>
        val projection = UnsafeProjection.create(sortingExpressions.map(_.child), outputAttributes)
        row => projection(row)
      case SinglePartition => identity
      case MapIndexPartitioning =>
        val partitionId = TaskContext.get().partitionId()
        _ => partitionId
      case k: KeyedPartitioning =>
        val expressions = bindReferences(k.expressions, outputAttributes).toArray
        // Wrap the evaluated partition key so it compares equal to the KeyGroupedPartitioner's
        // map keys (the partitioning's own wrappers) under `RowOrdering` semantics. The wrapped
        // row is reused across records; KeyGroupedPartitioner does not retain lookup keys.
        val wrapperFactory = InternalRowComparableWrapper
          .getInternalRowComparableWrapperFactory(k.expressionDataTypes)
        val partitionKeyRow = new GenericInternalRow(expressions.length)
        row => {
          var i = 0
          while (i < expressions.length) {
            partitionKeyRow.update(i, expressions(i).eval(row))
            i += 1
          }
          wrapperFactory(partitionKeyRow)
        }
      case s: ShufflePartitionIdPassThrough =>
        // For ShufflePartitionIdPassThrough, the expression directly evaluates to the partition ID
        // If the value is null, `InternalRow#getInt` returns 0.
        val projection = UnsafeProjection.create(s.partitionIdExpression :: Nil, outputAttributes)
        row => projection(row).getInt(0)
      case _ => throw SparkException.internalError(s"Exchange not implemented for $newPartitioning")
    }

    val isRoundRobin = newPartitioning.isInstanceOf[RoundRobinPartitioning] &&
      newPartitioning.numPartitions > 1
    val isNullAwareHashPartitioning =
      newPartitioning.isInstanceOf[NullAwareHashPartitioning] &&
        newPartitioning.numPartitions > 1
    val needsDeterministicLocalSort =
      (isRoundRobin || isNullAwareHashPartitioning) && SQLConf.get.sortBeforeRepartition

    val rddWithPartitionIds: RDD[Product2[Int, InternalRow]] = {
      // [SPARK-23207] Have to make sure stateful row-to-partition assignment is deterministic,
      // otherwise a retry task may output different rows and thus lead to data loss.
      //
      // Currently we following the most straight-forward way that perform a local sort before
      // partitioning.
      //
      // Note that we don't perform local sort if the new partitioning has only 1 partition, under
      // that case all output rows go to the same partition.
      val newRdd = if (needsDeterministicLocalSort) {
        rdd.mapPartitionsInternal { iter =>
          val recordComparatorSupplier = new Supplier[RecordComparator] {
            override def get: RecordComparator = new RecordBinaryComparator()
          }
          // The comparator for comparing row hashcode, which should always be Integer.
          val prefixComparator = PrefixComparators.LONG

          // The prefix computer generates row hashcode as the prefix, so we may decrease the
          // probability that the prefixes are equal when input rows choose column values from a
          // limited range.
          val prefixComputer = new UnsafeExternalRowSorter.PrefixComputer {
            private val result = new UnsafeExternalRowSorter.PrefixComputer.Prefix
            override def computePrefix(row: InternalRow):
            UnsafeExternalRowSorter.PrefixComputer.Prefix = {
              // The hashcode generated from the binary form of a [[UnsafeRow]] should not be null.
              result.isNull = false
              result.value = row.hashCode()
              result
            }
          }
          val pageSize = SparkEnv.get.memoryManager.pageSizeBytes

          val sorter = UnsafeExternalRowSorter.createWithRecordComparator(
            DataTypeUtils.fromAttributes(outputAttributes),
            recordComparatorSupplier,
            prefixComparator,
            prefixComputer,
            pageSize,
            // We are comparing binary here, which does not support radix sort.
            // See more details in SPARK-28699.
            false)
          sorter.sort(iter.asInstanceOf[Iterator[UnsafeRow]])
        }
      } else {
        rdd
      }

      // round-robin function is order sensitive if we don't sort the input.
      // Stateful partition assignment is order-sensitive when it depends on row visitation order.
      //
      // A pipelined shuffle is exempt. Marking the map RDD order-sensitive only serves to make it
      // INDETERMINATE when its own input is UNORDERED (see
      // MapPartitionsRDD.getOutputDeterministicLevel), which tells the scheduler a retry cannot be
      // trusted and the stage must be rolled back and recomputed. A pipelined stage is never
      // retried (a pipelined task set gets a single attempt) and never recomputed, and the
      // DAGScheduler rejects an indeterminate pipelined producer outright -- so keeping the flag
      // would reject a chain of round-robin repartitions rather than protect anything.
      val isOrderSensitive = (isRoundRobin || isNullAwareHashPartitioning) &&
        !SQLConf.get.sortBeforeRepartition && !pipelined
      if (needToCopyObjectsBeforeShuffle(part, pipelined)) {
        newRdd.mapPartitionsWithIndexInternal((_, iter) => {
          val getPartitionKey = getPartitionKeyExtractor()
          iter.map { row => (part.getPartition(getPartitionKey(row)), row.copy()) }
        }, isOrderSensitive = isOrderSensitive)
      } else {
        newRdd.mapPartitionsWithIndexInternal((_, iter) => {
          val getPartitionKey = getPartitionKeyExtractor()
          val mutablePair = new MutablePair[Int, InternalRow]()
          iter.map { row => mutablePair.update(part.getPartition(getPartitionKey(row)), row) }
        }, isOrderSensitive = isOrderSensitive)
      }
    }

    // Now, we manually create a ShuffleDependency. Because pairs in rddWithPartitionIds
    // are in the form of (partitionId, row) and every partitionId is in the expected range
    // [0, part.numPartitions - 1]. The partitioner of this is a PartitionIdPassthrough.
    val checksumSize = {
      if (SQLConf.get.shuffleOrderIndependentChecksumEnabled ||
        SQLConf.get.shuffleChecksumMismatchFullRetryEnabled) {
        part.numPartitions
      } else {
        0
      }
    }
    val dependency =
      if (pipelined) {
        // A pipelined shuffle is transient and incrementally readable: the DAGScheduler
        // co-schedules its producer and consumer stages instead of materializing the shuffle
        // first. The PipelinedShuffleDependency type is the entire opt-in -- routing to the
        // streaming shuffle manager and pipelined-group co-scheduling both follow from it. The
        // checksum-mismatch retry knobs are intentionally not carried over: a transient shuffle is
        // never recomputed, so PipelinedShuffleDependency does not expose them (they stay off).
        new PipelinedShuffleDependency[Int, InternalRow, InternalRow](
          rddWithPartitionIds,
          new PartitionIdPassthrough(part.numPartitions),
          serializer,
          shuffleWriterProcessor = createShuffleWriteProcessor(writeMetrics),
          rowBasedChecksums = UnsafeRowChecksum.createUnsafeRowChecksums(checksumSize))
      } else {
        new ShuffleDependency[Int, InternalRow, InternalRow](
          rddWithPartitionIds,
          new PartitionIdPassthrough(part.numPartitions),
          serializer,
          shuffleWriterProcessor = createShuffleWriteProcessor(writeMetrics),
          rowBasedChecksums = UnsafeRowChecksum.createUnsafeRowChecksums(checksumSize),
          _checksumMismatchFullRetryEnabled = SQLConf.get.shuffleChecksumMismatchFullRetryEnabled,
          checksumMismatchQueryLevelRollbackEnabled =
            SQLConf.get.shuffleChecksumMismatchQueryLevelRollbackEnabled)
      }

    dependency
  }

  /** Create the SQL shuffle metrics reporter shared by both shuffle transports. */
  def createShuffleWriteProcessor(metrics: Map[String, SQLMetric]): ShuffleWriteProcessor = {
    new ShuffleWriteProcessor {
      override protected def createMetricsReporter(
          context: TaskContext): ShuffleWriteMetricsReporter = {
        new SQLShuffleWriteMetricsReporter(context.taskMetrics().shuffleWriteMetrics, metrics)
      }
    }
  }
}
