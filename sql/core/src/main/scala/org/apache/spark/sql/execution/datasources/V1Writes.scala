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

import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.catalyst.expressions.{Alias, Ascending, Attribute, AttributeMap, AttributeSet, BitwiseAnd, Empty2Null, Expression, HiveHash, Literal, NamedExpression, Pmod, SortOrder}
import org.apache.spark.sql.catalyst.optimizer.{EliminateSorts, FoldablePropagation}
import org.apache.spark.sql.catalyst.plans.logical.{CollectMetrics, Filter, GlobalLimit, LocalLimit, LogicalPlan, Offset, Project, RebalancePartitions, RepartitionOperation, Sort}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.command.DataWritingCommand
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StringType

trait V1WriteCommand extends DataWritingCommand {
  /**
   * Specify the [[FileFormat]] of the provider of V1 write command.
   */
  def fileFormat: FileFormat

  /**
   * Specify the partition columns of the V1 write command.
   */
  def partitionColumns: Seq[Attribute]

  /**
   * Specify the partition spec of the V1 write command.
   */
  def staticPartitions: TablePartitionSpec

  /**
   * Specify the bucket spec of the V1 write command.
   */
  def bucketSpec: Option[BucketSpec]

  /**
   * Specify the storage options of the V1 write command.
   */
  def options: Map[String, String]

  /**
   * Specify the required ordering for the V1 write command. `FileFormatWriter` will
   * add SortExec if necessary when the requiredOrdering is empty.
   */
  def requiredOrdering: Seq[SortOrder]
}

/**
 * A rule that plans v1 write for [[V1WriteCommand]].
 */
object V1Writes extends Rule[LogicalPlan] {

  import V1WritesUtils._

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (conf.plannedWriteEnabled) {
      plan.transformUp {
        case write: V1WriteCommand if !write.child.isInstanceOf[WriteFiles] =>
          val newQuery = prepareQuery(write, write.query)
          val attrMap = AttributeMap(write.query.output.zip(newQuery.output))
          val writeFiles = WriteFiles(newQuery, write.fileFormat, write.partitionColumns,
            write.bucketSpec, write.options, write.staticPartitions)
          val newChild = writeFiles.transformExpressions {
            case a: Attribute if attrMap.contains(a) =>
              a.withExprId(attrMap(a).exprId)
          }
          val newWrite = write.withNewChildren(newChild :: Nil).transformExpressions {
            case a: Attribute if attrMap.contains(a) =>
              a.withExprId(attrMap(a).exprId)
          }
          newWrite
      }
    } else {
      plan
    }
  }

  private def prepareQuery(write: V1WriteCommand, query: LogicalPlan): LogicalPlan = {
    val projectList = convertEmptyToNull(query.output, write.partitionColumns)
    val empty2NullPlan = if (projectList.isEmpty) query else Project(projectList, query)
    assert(empty2NullPlan.output.length == query.output.length)
    val attrMap = AttributeMap(query.output.zip(empty2NullPlan.output))

    val rebalancedPlan = rebalanceIfNeeded(write, query, empty2NullPlan, attrMap)
    // Rewrite the attribute references in the required ordering to use the new output,
    // then eliminate foldable ordering.
    val requiredOrdering = {
      val ordering = write.requiredOrdering.map(_.transform {
        case a: Attribute => attrMap.getOrElse(a, a)
      }.asInstanceOf[SortOrder])
      eliminateFoldableOrdering(ordering, rebalancedPlan).outputOrdering
    }
    if (isOrderingMatched(requiredOrdering.map(_.child), rebalancedPlan.outputOrdering)) {
      rebalancedPlan
    } else {
      Sort(requiredOrdering, global = false, rebalancedPlan)
    }
  }

  /**
   * Adds a [[RebalancePartitions]] on the dynamic partition columns on top of the query when
   * [[SQLConf.REBALANCE_BEFORE_WRITE_ENABLED]] is on. The rows of one table partition then go to
   * one task, or to a few when AQE splits a large table partition, instead of every task writing
   * a file into every table partition.
   *
   * `plan` is `query` with the empty2null projection on top, and `attrMap` maps the output of
   * `query` to the output of `plan`.
   *
   * Without AQE partition coalescing in the final stage the rebalance would be a plain shuffle
   * into `spark.sql.shuffle.partitions` partitions, so it is only added when that is enabled.
   * A write with no dynamic partition column is left alone: there the number of files after a
   * rebalance depends on how far AQE coalesces the partitions, which is not always further than
   * the query does on its own.
   */
  private def rebalanceIfNeeded(
      write: V1WriteCommand,
      query: LogicalPlan,
      plan: LogicalPlan,
      attrMap: AttributeMap[Attribute]): LogicalPlan = {
    val enabled = conf.rebalanceBeforeWriteEnabled && conf.adaptiveExecutionEnabled &&
      conf.coalesceShufflePartitionsEnabled &&
      conf.getConf(SQLConf.ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS)
    if (!enabled || write.bucketSpec.isDefined || query.maxRows.exists(_ <= 1) ||
        decidesOutputLayout(query)) {
      plan
    } else {
      val dynamicPartitionColumns = write.partitionColumns
        .filterNot(c => write.staticPartitions.keys.exists(conf.resolver(_, c.name)))
      // Whether a column is constant is checked on the query, where empty2null is not applied
      // to it yet.
      val rebalanceKeys = eliminateFoldableAttributes(dynamicPartitionColumns, query)
        .map(c => attrMap.getOrElse(c, c))
      if (rebalanceKeys.isEmpty) {
        plan
      } else {
        RebalancePartitions(
          rebalanceKeys,
          plan,
          optAdvisoryPartitionSize = conf.rebalanceBeforeWriteAdvisoryPartitionSize)
      }
    }
  }

  /**
   * Whether the query already decides how its output is partitioned or ordered, which the
   * rebalance would undo. It looks through the operators that keep both. A query for which this
   * cannot be told, e.g. with a repartition below a typed operator or a union, is rebalanced.
   */
  private def decidesOutputLayout(plan: LogicalPlan): Boolean = plan match {
    case _: RepartitionOperation | _: RebalancePartitions | _: Sort => true
    case _: GlobalLimit | _: LocalLimit => true
    case p: Project => decidesOutputLayout(p.child)
    case f: Filter => decidesOutputLayout(f.child)
    case o: Offset => decidesOutputLayout(o.child)
    case c: CollectMetrics => decidesOutputLayout(c.child)
    case _ => plan.outputOrdering.nonEmpty
  }
}

object V1WritesUtils {
  def getWriterBucketSpec(
      bucketSpec: Option[BucketSpec],
      dataColumns: Seq[Attribute],
      options: Map[String, String]): Option[WriterBucketSpec] = {
    bucketSpec.map { spec =>
      val bucketColumns = spec.bucketColumnNames.map(c => dataColumns.find(_.name == c).get)

      if (options.getOrElse(BucketingUtils.optionForHiveCompatibleBucketWrite, "false") ==
        "true") {
        // Hive bucketed table: use `HiveHash` and bitwise-and as bucket id expression.
        // Without the extra bitwise-and operation, we can get wrong bucket id when hash value of
        // columns is negative. See Hive implementation in
        // `org.apache.hadoop.hive.serde2.objectinspector.ObjectInspectorUtils#getBucketNumber()`.
        val hashId = BitwiseAnd(HiveHash(bucketColumns), Literal(Int.MaxValue))
        val bucketIdExpression = Pmod(hashId, Literal(spec.numBuckets))

        // The bucket file name prefix is following Hive, Presto and Trino conversion, so this
        // makes sure Hive bucketed table written by Spark, can be read by other SQL engines.
        //
        // Hive: `org.apache.hadoop.hive.ql.exec.Utilities#getBucketIdFromFile()`.
        // Trino: `io.trino.plugin.hive.BackgroundHiveSplitLoader#BUCKET_PATTERNS`.
        val fileNamePrefix = (bucketId: Int) => f"$bucketId%05d_0_"
        WriterBucketSpec(bucketIdExpression, fileNamePrefix)
      } else {
        // Spark bucketed table: use `HashPartitioning.partitionIdExpression` as bucket id
        // expression, so that we can guarantee the data distribution is same between shuffle and
        // bucketed data source, which enables us to only shuffle one side when join a bucketed
        // table and a normal one.
        val bucketIdExpression = HashPartitioning(bucketColumns, spec.numBuckets)
          .partitionIdExpression
        WriterBucketSpec(bucketIdExpression, (_: Int) => "")
      }
    }
  }

  def getBucketSortColumns(
      bucketSpec: Option[BucketSpec],
      dataColumns: Seq[Attribute]): Seq[Attribute] = {
    bucketSpec.toSeq.flatMap {
      spec => spec.sortColumnNames.map(c => dataColumns.find(_.name == c).get)
    }
  }

  def getSortOrder(
      outputColumns: Seq[Attribute],
      partitionColumns: Seq[Attribute],
      bucketSpec: Option[BucketSpec],
      options: Map[String, String],
      numStaticPartitionCols: Int = 0): Seq[SortOrder] = {
    require(partitionColumns.size >= numStaticPartitionCols)

    val partitionSet = AttributeSet(partitionColumns)
    val dataColumns = outputColumns.filterNot(partitionSet.contains)
    val writerBucketSpec = V1WritesUtils.getWriterBucketSpec(bucketSpec, dataColumns, options)
    val sortColumns = V1WritesUtils.getBucketSortColumns(bucketSpec, dataColumns)
    // Static partition must to be ahead of dynamic partition
    val dynamicPartitionColumns = partitionColumns.drop(numStaticPartitionCols)

    if (SQLConf.get.maxConcurrentOutputFileWriters > 0 && sortColumns.isEmpty) {
      // Do not insert logical sort when concurrent output writers are enabled.
      Seq.empty
    } else {
      // We should first sort by dynamic partition columns, then bucket id, and finally sorting
      // columns.
      (dynamicPartitionColumns ++ writerBucketSpec.map(_.bucketIdExpression) ++ sortColumns)
        .map(SortOrder(_, Ascending))
    }
  }

  def convertEmptyToNull(
      output: Seq[Attribute],
      partitionColumns: Seq[Attribute]): Seq[NamedExpression] = {
    val partitionSet = AttributeSet(partitionColumns)
    var needConvert = false
    val projectList: Seq[NamedExpression] = output.map {
      case p if partitionSet.contains(p) && p.dataType.isInstanceOf[StringType] && p.nullable =>
        needConvert = true
        Alias(Empty2Null(p), p.name)()
      case attr => attr
    }
    if (needConvert) projectList else Nil
  }

  def hasEmptyToNull(expressions: Seq[Expression]): Boolean = {
    expressions.exists(_.exists(_.isInstanceOf[Empty2Null]))
  }

  // SPARK-53738: the required ordering inferred from table spec (partition, bucketing, etc.)
  // may contain foldable sort ordering expressions, which causes the optimized query's output
  // ordering mismatch, here we calculate the required ordering more accurately, by creating a
  // fake Sort node with the input query, then remove the foldable sort ordering expressions.
  def eliminateFoldableOrdering(ordering: Seq[SortOrder], query: LogicalPlan): LogicalPlan =
    EliminateSorts(FoldablePropagation(Sort(ordering, global = false, query)))

  // Removes the attributes that the query produces as constants, such as a dynamic partition
  // column that is given a literal. Hashing on them would send every row to one partition.
  def eliminateFoldableAttributes(
      attributes: Seq[Attribute],
      query: LogicalPlan): Seq[Attribute] = {
    FoldablePropagation(Sort(attributes.map(SortOrder(_, Ascending)), global = false, query))
      match {
        case s: Sort if s.order.length == attributes.length =>
          attributes.zip(s.order).filterNot(_._2.child.foldable).map(_._1)
        case _ => attributes
      }
  }

  // The comparison ignores SortDirection and NullOrdering since it doesn't matter
  // for writing cases.
  def isOrderingMatched(
      requiredOrdering: Seq[Expression],
      outputOrdering: Seq[SortOrder]): Boolean = {
    if (requiredOrdering.length > outputOrdering.length) {
      false
    } else {
      requiredOrdering.zip(outputOrdering).forall {
        case (requiredOrder, outputOrder) =>
          outputOrder.satisfies(outputOrder.copy(child = requiredOrder))
      }
    }
  }

  def getWriteFilesOpt(child: SparkPlan): Option[WriteFilesExecBase] = {
    child.collectFirst {
      case w: WriteFilesExecBase => w
    }
  }
}
