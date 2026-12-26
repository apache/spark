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

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{LOGICAL_PLAN_COLUMNS, OPTIMIZED_PLAN_COLUMNS}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.Encoder
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.MultiInstanceRelation
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, PartitioningCollection, RangePartitioning, UnknownPartitioning}
import org.apache.spark.sql.catalyst.util.truncatedString
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.connector.read.streaming.SparkDataStream
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.internal.SQLConf

object ExternalRDD {

  def apply[T: Encoder](rdd: RDD[T], session: SparkSession): LogicalPlan = {
    val externalRdd = ExternalRDD(CatalystSerde.generateObjAttr[T], rdd)(session)
    CatalystSerde.serialize[T](externalRdd)
  }
}

/** Logical plan node for scanning data from an RDD. */
case class ExternalRDD[T](
    outputObjAttr: Attribute,
    rdd: RDD[T])(session: SparkSession)
  extends LeafNode with ObjectProducer with MultiInstanceRelation {

  override protected final def otherCopyArgs: Seq[AnyRef] = session :: Nil

  override def newInstance(): ExternalRDD.this.type =
    ExternalRDD(outputObjAttr.newInstance(), rdd)(session).asInstanceOf[this.type]

  override protected def stringArgs: Iterator[Any] = Iterator(output)

  override def computeStats(): Statistics = Statistics(
    // TODO: Instead of returning a default value here, find a way to return a meaningful size
    // estimate for RDDs. See PR 1238 for more discussions.
    sizeInBytes = BigInt(session.sessionState.conf.defaultSizeInBytes)
  )
}

/** Physical plan node for scanning data from an RDD. */
case class ExternalRDDScanExec[T](
    outputObjAttr: Attribute,
    rdd: RDD[T]) extends LeafExecNode with ObjectProducerExec {

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  private def rddName: String = Option(rdd.name).map(n => s" $n").getOrElse("")

  override val nodeName: String = s"Scan$rddName"

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    rdd.mapPartitionsInternal { iter =>
      val outputObject = ObjectOperator.wrapObjectToRow(outputObjectType)
      iter.map { value =>
        numOutputRows += 1
        outputObject(value)
      }
    }
  }

  override def simpleString(maxFields: Int): String = {
    s"$nodeName${truncatedString(output, "[", ", ", "]", maxFields)}"
  }
}

/**
 * Logical plan node for scanning data from an RDD of InternalRow.
 *
 * It is advised to set the field `originStats` and `originConstraints` if the RDD is directly
 * built from DataFrame, so that Spark can make better optimizations.
 */
case class LogicalRDD(
    output: Seq[Attribute],
    rdd: RDD[InternalRow],
    outputPartitioning: Partitioning = UnknownPartitioning(0),
    override val outputOrdering: Seq[SortOrder] = Nil,
    override val isStreaming: Boolean = false,
    @transient stream: Option[SparkDataStream] = None)(
    session: SparkSession,
    // originStats, originConstraints and originLayout are intentionally placed to "second"
    // parameter list, to prevent catalyst rules to mistakenly transform and rewrite them. Do not
    // change this.
    originStats: Option[Statistics] = None,
    originConstraints: Option[ExpressionSet] = None,
    fromCheckpoint: Boolean = false,
    // How the rows are laid out across the partitions, as `fromDataset` derives it from the plan
    // whose execution produced them, the final plan of an adaptive execution or the optimized
    // plan, see `partitionLayout`.
    originLayout: Option[Offset.PartitionLayout] = None)
  extends LeafNode
  with StreamSourceAwareLogicalPlan
  with MultiInstanceRelation {

  import LogicalRDD._

  override protected final def otherCopyArgs: Seq[AnyRef] =
    session :: originStats :: originConstraints :: Boolean.box(fromCheckpoint) :: originLayout ::
      Nil

  override def newInstance(): LogicalRDD.this.type = {
    // Keyed by exprId, because the attributes in the partitioning, the ordering, the layout, the
    // stats and the constraints can differ from `output` in qualifier or nullability.
    val rewrite = AttributeMap(output.zip(output.map(_.newInstance())))

    val rewrittenPartitioning = outputPartitioning match {
      case p: Expression =>
        p.transform {
          case e: Attribute => rewrite.getOrElse(e, e)
        }.asInstanceOf[Partitioning]

      case p => p
    }

    def rewriteOrder(order: SortOrder): SortOrder = order.transform {
      case e: Attribute => rewrite.getOrElse(e, e)
    }.asInstanceOf[SortOrder]
    val rewrittenOrdering = outputOrdering.map(rewriteOrder)
    val rewrittenLayout = originLayout.map(_.mapKeys(rewriteOrder))

    val rewrittenStatistics = originStats.map(rewriteStatistics(_, rewrite))
    val rewrittenConstraints = originConstraints.map(rewriteConstraints(_, rewrite))

    LogicalRDD(
      // Swap only the exprId, so that the columns sharing an exprId keep their own names.
      output.map(a => a.withExprId(rewrite(a).exprId)),
      rdd,
      rewrittenPartitioning,
      rewrittenOrdering,
      isStreaming,
      stream
    )(session, rewrittenStatistics, rewrittenConstraints, fromCheckpoint, rewrittenLayout)
      .asInstanceOf[this.type]
  }

  override protected def stringArgs: Iterator[Any] = Iterator(output, isStreaming)

  // The layout comes from `outputPartitioning`, which the scan of the RDD reports and which
  // describes its partitions, when it is one partition or has a range partitioning leaf by keys
  // that place the rows, so that the rows that are equal by them share a partition. Of several
  // range partitioning leaves, take the one that agrees with the ordering. Otherwise the layout is
  // the one that `fromDataset` recorded for the plan whose execution produced the rows, if any:
  // the final plan of its adaptive execution, whose root reports no partitioning, or else the
  // optimized plan, as for a Project that does not output a later key of a global sort, which
  // reports no partitioning while it keeps the leading sort orders.
  override private[sql] def partitionLayout: Option[Offset.PartitionLayout] =
    if (outputPartitioning.numPartitions == 1) {
      Some(Offset.OnePartition)
    } else {
      rangeLeaf(PartitioningCollection.flatten(outputPartitioning), outputOrdering)
        .map(range => Offset.RangeKeys(range.ordering, exact = true))
        .orElse(originLayout)
    }

  override def computeStats(): Statistics = {
    originStats.getOrElse {
      Statistics(
        // TODO: Instead of returning a default value here, find a way to return a meaningful size
        // estimate for RDDs. See PR 1238 for more discussions.
        sizeInBytes = BigInt(session.sessionState.conf.defaultSizeInBytes)
      )
    }
  }

  private[sql] def isCheckpointedInput: Boolean = fromCheckpoint && rdd.isCheckpointed

  override lazy val constraints: ExpressionSet = originConstraints.getOrElse(ExpressionSet())
    // Subqueries can have non-deterministic results even when they only contain deterministic
    // expressions (e.g. consider a LIMIT 1 subquery without an ORDER BY). Propagating predicates
    // containing a subquery causes the subquery to be executed twice (as the result of the subquery
    // in the checkpoint computation cannot be reused), which could result in incorrect results.
    // Therefore we assume that all subqueries are non-deterministic, and we do not expose any
    // constraints that contain a subquery.
    .filterNot(SubqueryExpression.hasSubquery)

  override def withStream(stream: SparkDataStream): LogicalRDD = {
    copy(stream = Some(stream))(
      session, originStats, originConstraints, fromCheckpoint, originLayout)
  }

  override def getStream: Option[SparkDataStream] = stream

}

object LogicalRDD extends Logging {
  /**
   * Create a new LogicalRDD based on existing Dataset. Stats and constraints are inherited from
   * origin Dataset, and so is the layout of the rows across the partitions, see `partitionLayout`.
   * `rdd` must be the result of executing the plan of `originDataset`. `producedBy` is the plan
   * whose execution produced `rdd`, which tells how the rows are laid out: for an adaptive plan,
   * the final plan of that run, not the AdaptiveSparkPlanExec, which reports no partitioning.
   * Without it, the final plan comes from the executed plan of `originDataset`, if that has run
   * adaptively, so a caller whose plan another action can run meanwhile must pass it.
   */
  private[sql] def fromDataset(
      rdd: RDD[InternalRow],
      originDataset: Dataset[_],
      isStreaming: Boolean,
      fromCheckpoint: Boolean = false,
      producedBy: Option[SparkPlan] = None): LogicalRDD = {
    val logicalPlan = originDataset.logicalPlan
    val optimizedPlan = originDataset.queryExecution.optimizedPlan
    val executedPlan = originDataset.queryExecution.executedPlan

    val (stats, constraints) = rewriteStatsAndConstraints(logicalPlan, optimizedPlan)

    // The executed plan can output other attributes than `logicalPlan.output`, e.g. when
    // `RemoveRedundantAliases` removes a same-name root alias. So map its partitioning and ordering
    // onto `logicalPlan.output` by position, and drop the parts that still refer to other
    // attributes, e.g. the input attributes of `SerializeFromObjectExec` or the pruned columns of
    // `InMemoryTableScanExec`.
    val outputSet = AttributeSet(logicalPlan.output)
    // Like `AliasAwareQueryOutputOrdering`, take the leading sort orders over the output only.
    def leadingOverOutput(orders: Seq[SortOrder]): Seq[SortOrder] = orders.map { order =>
      order.children.filter(_.references.subsetOf(outputSet)) match {
        case child +: rest => Some(order.copy(child = child, sameOrderExpressions = rest))
        case _ => None
      }
    }.takeWhile(_.isDefined).flatten
    // The ordering and the partitioning leaves of a physical plan of `logicalPlan`, on the output.
    def orderingAndLeaves(plan: SparkPlan): (Seq[SortOrder], Seq[Partitioning]) = {
      val toOutput = AttributeMap(plan.output.zip(logicalPlan.output))
      def remap[E <: Expression](e: E): E =
        e.transform { case a: Attribute => toOutput.getOrElse(a, a) }.asInstanceOf[E]
      def onOutput(partitioning: Partitioning): Partitioning = partitioning match {
        case p: Expression =>
          val remapped = remap(p)
          if (remapped.references.subsetOf(outputSet)) {
            remapped
          } else {
            UnknownPartitioning(p.numPartitions)
          }
        case p => p
      }
      (leadingOverOutput(plan.outputOrdering.map(remap)),
        PartitioningCollection.flatten(plan.outputPartitioning).map(onOutput))
    }
    val (ordering, leaves) = orderingAndLeaves(executedPlan)
    // Takes at most two leaf partitionings whenever we see a `PartitioningCollection`. Otherwise
    // the size of `PartitioningCollection` may grow exponentially for queries involving deep
    // inner joins. Every leaf describes the same partitioning of the rows. The first leaf is kept,
    // and so is a range partitioning leaf, the one that agrees with the ordering or else the first
    // one, which tells how the rows are laid out across the partitions, see `partitionLayout`. The
    // scan of the RDD reports both. The layout of the plan that produced the rows is recorded too,
    // see below. With the legacy flag, only the first leaf is kept, and no layout is recorded.
    val legacy = originDataset.sparkSession.sessionState.conf.getConf(
      SQLConf.LEGACY_OFFSET_INHERITS_LOCAL_ORDERING)
    val partitioning = (leaves.head, if (legacy) None else rangeLeaf(leaves, ordering)) match {
      case (first, Some(range)) if range != first => first match {
        case _: UnknownPartitioning => range
        case _ => PartitioningCollection(Seq(first, range))
      }
      case (first, _) => first
    }

    // How the rows are laid out across the partitions, when the partitioning does not show it. The
    // root of an adaptive execution is an AdaptiveSparkPlanExec, which reports no partitioning, so
    // the layout comes from the plan that produced the rows, `producedBy`, or else from the final
    // plan of the executed plan once that has run, the way `partitionLayout` derives it from a
    // partitioning: one partition, or the exact keys of the range partitioning leaf that agrees
    // with the ordering, mapped onto `logicalPlan.output` by position. A coalesced read of a range
    // partitioning reports it with fewer partitions, and a read that splits a skewed partition
    // reports none.
    lazy val finalLayout = producedBy.orElse(executedPlan match {
      case adaptive: AdaptiveSparkPlanExec if adaptive.isFinalPlan => Some(adaptive.executedPlan)
      case _ => None
    }).flatMap { plan =>
      if (plan.outputPartitioning.numPartitions == 1) {
        Some(Offset.OnePartition)
      } else {
        val (finalOrdering, finalLeaves) = orderingAndLeaves(plan)
        rangeLeaf(finalLeaves, finalOrdering)
          .map(range => Offset.RangeKeys(range.ordering, exact = true))
      }
    }
    // Without such a plan, or when it shows neither, the layout is the one that
    // `Offset.layout` derives from the optimized plan, as a cache records it, as after a Project
    // that does not output a later key of a global sort, which reports no partitioning while it
    // keeps the leading sort orders. The range keys refer to the output of the optimized plan, so
    // they are mapped onto `logicalPlan.output` by position, up to the first key that does not map,
    // and they stay exact only when every key maps.
    val layout = if (legacy) None else finalLayout.orElse(Offset.layout(optimizedPlan).flatMap {
      case Offset.RangeKeys(keys, exact) =>
        val fromOptimized = AttributeMap(optimizedPlan.output.zip(logicalPlan.output))
        val mapped = leadingOverOutput(keys.map(_.transform {
          case a: Attribute => fromOptimized.getOrElse(a, a)
        }.asInstanceOf[SortOrder]))
        if (mapped.isEmpty) {
          None
        } else {
          Some(Offset.RangeKeys(mapped, exact && mapped.length == keys.length))
        }
      case onePartition => Some(onePartition)
    })

    LogicalRDD(
      originDataset.logicalPlan.output,
      rdd,
      partitioning,
      ordering,
      isStreaming,
      None
    )(originDataset.sparkSession, stats, constraints, fromCheckpoint, layout)
  }

  /**
   * The range partitioning among `leaves` whose keys agree with `ordering`, as the keys of a global
   * sort agree with its ordering or with a prefix of it, or else the first range partitioning.
   */
  private def rangeLeaf(
      leaves: Seq[Partitioning],
      ordering: Seq[SortOrder]): Option[RangePartitioning] = {
    val ranges = leaves.collect { case r: RangePartitioning if r.ordering.nonEmpty => r }
    ranges.find { r =>
      Offset.isOrderPrefix(r.ordering, ordering) || Offset.isOrderPrefix(ordering, r.ordering)
    }.orElse(ranges.headOption)
  }

  private[sql] def buildOutputAssocForRewrite(
      source: Seq[Attribute],
      destination: Seq[Attribute]): Option[Map[Attribute, Attribute]] = {
    // We check the name and type, allowing nullability, exprId, metadata, qualifier be different
    // E.g. This could happen during optimization phase.
    val rewrite = source.zip(destination).flatMap { case (attr1, attr2) =>
      if (attr1.name == attr2.name && attr1.dataType == attr2.dataType) {
        Some(attr1 -> attr2)
      } else {
        None
      }
    }.toMap

    if (rewrite.size == source.size) {
      // Keyed by exprId, because the attributes in the stats and the constraints can differ from
      // `source` in qualifier or nullability.
      Some(AttributeMap(rewrite))
    } else {
      None
    }
  }

  // A version of buildOutputAssocForRewrite which doesn't assume that the names are the same,
  // because the new output can have different names. Used when copying the LogicalRDD with a new
  // output
  private[sql] def buildOutputAssocForRewriteWithNewOutput(
      source: Seq[Attribute],
      destination: Seq[Attribute]): Option[Map[Attribute, Attribute]] = {
    val rewrite = source.zip(destination).flatMap { case (attr1, attr2) =>
      if (attr1.dataType == attr2.dataType) {
        Some(attr1 -> attr2)
      } else {
        None
      }
    }.toMap

    if (rewrite.size == source.size) {
      // Keyed by exprId, for the same reason as in `buildOutputAssocForRewrite`.
      Some(AttributeMap(rewrite))
    } else {
      None
    }
  }

  private[sql] def rewriteStatsAndConstraints(
      logicalPlan: LogicalPlan,
      optimizedPlan: LogicalPlan,
      sameOutput: Boolean = true): (Option[Statistics], Option[ExpressionSet]) = {
    val rewrite = if (sameOutput) {
      buildOutputAssocForRewrite(optimizedPlan.output, logicalPlan.output)
    } else {
      buildOutputAssocForRewriteWithNewOutput(optimizedPlan.output, logicalPlan.output)
    }

    rewrite.map { rw =>
      val rewrittenStatistics = rewriteStatistics(optimizedPlan.stats, rw)
      val rewrittenConstraints = rewriteConstraints(optimizedPlan.constraints, rw)

      (Some(rewrittenStatistics), Some(rewrittenConstraints))
    }.getOrElse {
      // can't rewrite stats and constraints, give up
      logWarning(log"The output columns are expected to the same (for name and type) for output " +
        log"between logical plan and optimized plan, but they aren't. output in logical plan: " +
        log"${MDC(LOGICAL_PLAN_COLUMNS, logicalPlan.output.map(_.simpleString(10)))} " +
        log"/ output in optimized plan: " +
        log"${MDC(OPTIMIZED_PLAN_COLUMNS, optimizedPlan.output.map(_.simpleString(10)))}")

      (None, None)
    }
  }

  private[sql] def rewriteStatistics(
      originStats: Statistics,
      colRewrite: Map[Attribute, Attribute]): Statistics = {
    Statistics(
      originStats.sizeInBytes,
      originStats.rowCount,
      AttributeMap[ColumnStat](originStats.attributeStats.map {
        case (attr, v) => (colRewrite.getOrElse(attr, attr), v)
      }),
      originStats.isRuntime)
  }

  private[sql] def rewriteConstraints(
      originConstraints: ExpressionSet,
      colRewrite: Map[Attribute, Attribute]): ExpressionSet = {
    originConstraints.map(_.transform {
      case e: Attribute => colRewrite.getOrElse(e, e)
    })
  }
}

/** Physical plan node for scanning data from an RDD of InternalRow. */
case class RDDScanExec(
    output: Seq[Attribute],
    rdd: RDD[InternalRow],
    name: String,
    override val outputPartitioning: Partitioning = UnknownPartitioning(0),
    override val outputOrdering: Seq[SortOrder] = Nil,
    @transient stream: Option[SparkDataStream] = None)
  extends LeafExecNode
  with StreamSourceAwareSparkPlan
  with InputRDDCodegen {

  private def rddName: String = Option(rdd.name).map(n => s" $n").getOrElse("")

  override val nodeName: String = s"Scan $name$rddName"

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    rdd.mapPartitionsWithIndexInternal { (index, iter) =>
      val proj = UnsafeProjection.create(schema)
      proj.initialize(index)
      iter.map { r =>
        numOutputRows += 1
        proj(r)
      }
    }
  }

  override def simpleString(maxFields: Int): String = {
    s"$nodeName${truncatedString(output, "[", ",", "]", maxFields)}"
  }

  // Input can be InternalRow, has to be turned into UnsafeRows.
  override protected val createUnsafeProjection: Boolean = true

  override def inputRDD: RDD[InternalRow] = rdd

  // Don't care about `stream` when canonicalizing.
  override protected def doCanonicalize(): SparkPlan = {
    super.doCanonicalize().asInstanceOf[RDDScanExec].copy(stream = None)
  }

  override def getStream: Option[SparkDataStream] = stream
}

/**
 * A physical plan node for `OneRowRelation` for scans with no 'FROM' clause.
 *
 * We do not extend `RDDScanExec` in order to avoid complexity due to `TreeNode.makeCopy` and
 * `TreeNode`'s general use of reflection.
 */
case class OneRowRelationExec() extends LeafExecNode
  with InputRDDCodegen {

  override val nodeName: String = s"Scan OneRowRelation"

  override val output: Seq[Attribute] = Nil

  private val rdd: RDD[InternalRow] = {
    session
      .sparkContext
      .parallelize(Seq(""), 1)
      .mapPartitionsInternal { _ =>
        val proj = UnsafeProjection.create(Seq.empty[Expression])
        Iterator(proj.apply(InternalRow.empty))
      }
  }

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    rdd.map { r =>
      numOutputRows += 1
      r
    }
  }

  override def simpleString(maxFields: Int): String = s"$nodeName[]"

  override def inputRDD: RDD[InternalRow] = rdd

  override protected val createUnsafeProjection: Boolean = false

  override protected def doCanonicalize(): SparkPlan = {
    super.doCanonicalize().asInstanceOf[OneRowRelationExec].copy()
  }
}
