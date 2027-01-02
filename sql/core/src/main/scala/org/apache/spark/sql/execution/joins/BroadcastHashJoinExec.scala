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

package org.apache.spark.sql.execution.joins

import scala.collection.mutable

import org.apache.spark.TaskContext
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide, JoinSelectionHelper}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastDistribution, Distribution, Partitioning, PartitioningCollection, UnspecifiedDistribution}
import org.apache.spark.sql.execution.{CodegenSupport, EmptyRDDWithPartitions, SparkPlan}
import org.apache.spark.sql.execution.exchange.DistributedPipelinedShuffle
import org.apache.spark.sql.execution.metric.SQLMetrics

/**
 * Performs an inner hash join of two child relations.  When the output RDD of this operator is
 * being constructed, a Spark job is asynchronously started to calculate the values for the
 * broadcast relation.  This data is then placed in a Spark broadcast variable.  The streamed
 * relation is not shuffled.
 */
case class BroadcastHashJoinExec private(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    buildSide: BuildSide,
    condition: Option[Expression],
    left: SparkPlan,
    right: SparkPlan,
    isNullAwareAntiJoin: Boolean = false,
    isSkewJoin: Boolean = false)
  extends HashJoin {

  override def nodeName: String = {
    if (isSkewJoin) super.nodeName + "(skew=true)" else super.nodeName
  }

  if (isNullAwareAntiJoin) {
    require(leftKeys.length == 1, "leftKeys length should be 1")
    require(rightKeys.length == 1, "rightKeys length should be 1")
    require(joinType == LeftAnti, "joinType must be LeftAnti.")
    require(buildSide == BuildRight, "buildSide must be BuildRight.")
    require(condition.isEmpty, "null aware anti join optimize condition should be empty.")
  }

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override def requiredChildDistribution: Seq[Distribution] = {
    val mode = HashedRelationBroadcastMode(buildBoundKeys, isNullAwareAntiJoin)
    buildSide match {
      case BuildLeft =>
        BroadcastDistribution(mode) :: UnspecifiedDistribution :: Nil
      case BuildRight =>
        UnspecifiedDistribution :: BroadcastDistribution(mode) :: Nil
    }
  }

  override lazy val outputPartitioning: Partitioning = {
    joinType match {
      case _: InnerLike if conf.broadcastHashJoinOutputPartitioningExpandLimit > 0 =>
        val expandedPartitioning = expandOutputPartitioning(streamedPlan.outputPartitioning)
        expandedPartitioning match {
          // We don't need to handle the empty case, since it could only occur if
          // `streamedPlan.outputPartitioning` were an empty `PartitioningCollection`, but its
          // constructor prevents that.

          case p :: Nil => p
          case ps => PartitioningCollection.fromPartitionings(ps)
        }
      case _ => streamedPlan.outputPartitioning
    }
  }

  // An one-to-many mapping from a streamed key to build keys.
  private lazy val streamedKeyToBuildKeyMapping = {
    val mapping = mutable.Map.empty[Expression, Seq[Expression]]
    streamedKeys.zip(buildKeys).foreach {
      case (streamedKey, buildKey) =>
        val key = streamedKey.canonicalized
        mapping.get(key) match {
          case Some(v) => mapping.put(key, v :+ buildKey)
          case None => mapping.put(key, Seq(buildKey))
        }
    }
    mapping.toMap
  }

  // Expands the given partitioning recursively.
  private def expandOutputPartitioning(partitioning: Partitioning): Seq[Partitioning] = {
    partitioning match {
      case c: PartitioningCollection => c.partitionings.flatMap(expandOutputPartitioning)
      case p: Partitioning with Expression =>
        // Expands the given partitioning, that is also an expression, by substituting streamed keys
        // with build keys.
        // For example, if the expressions for the given partitioning are Seq("a", "b", "c") where
        // the streamed keys are Seq("b", "c") and the build keys are Seq("x", "y"), the expanded
        // partitioning will have the following expressions:
        // Seq("a", "b", "c"), Seq("a", "b", "y"), Seq("a", "x", "c"), Seq("a", "x", "y").
        // The expanded expressions are returned as `Seq[Partitioning]`.
        p.multiTransformDown {
          case e: Expression if streamedKeyToBuildKeyMapping.contains(e.canonicalized) =>
            e +: streamedKeyToBuildKeyMapping(e.canonicalized)
        }.asInstanceOf[LazyList[Partitioning]]
          .take(conf.broadcastHashJoinOutputPartitioningExpandLimit)
          // Materialize the bounded expansion into a strict `List` -- never an unforced `LazyList`,
          // which chained across nodes can overflow the stack when serialized or deeply traversed.
          // A `List` also lets the `case p :: Nil` in `outputPartitioning` unwrap a single-element
          // expansion to the partitioning itself, not a one-element `PartitioningCollection`.
          .toList
      case other => Seq(other)
    }
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")

    val broadcastRelation = buildPlan.executeBroadcast[HashedRelation]()
    // A stateful operator below the join commits its state only when its output is read to the
    // end, which the join does not do when its result is empty without reading its streamed side.
    val readRemaining = ReadRemainingInput.hasStreamingStateStoreWriter(streamedPlan)
    if (isNullAwareAntiJoin) {
      streamedPlan.execute().mapPartitionsInternal { streamedIter =>
        val hashed = BroadcastHashJoinExec.buildReadOnlyRelation(broadcastRelation)
        if (hashed == EmptyHashedRelation) {
          streamedIter.map { row =>
            numOutputRows += 1
            row
          }
        } else if (hashed == HashedRelationWithAllNullKeys) {
          ReadRemainingInput.emptyAfterReading(streamedIter, readRemaining)
        } else {
          val keyGenerator = streamSideKeyGenerator()
          streamedIter.filter { row =>
            val lookupKey: UnsafeRow = keyGenerator(row)
            if (lookupKey.anyNull()) {
              false
            } else {
              // Anti Join: Drop the row on the streamed side if it is a match on the build
              hashed.get(lookupKey) == null
            }
          }.map { row =>
            numOutputRows += 1
            row
          }
        }
      }
    } else if (joinType == Inner &&
        containsTag(DistributedPipelinedShuffle.pipelinedProbe) &&
        broadcastRelation.value == EmptyHashedRelation) {
      // The interpreted inner join skips its probe on an empty build. Cut the dependency
      // before submitting tasks so no writer waits for a reader, and no streamed expression
      // runs just to drain the channel. Preserve the partition count for downstream operators.
      new EmptyRDDWithPartitions(sparkContext, streamedPlan.outputPartitioning.numPartitions)
    } else {
      streamedPlan.execute().mapPartitions { streamedIter =>
        val hashed = BroadcastHashJoinExec.buildReadOnlyRelation(broadcastRelation)
        join(streamedIter, hashed, numOutputRows, readRemaining)
      }
    }
  }

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    streamedPlan.asInstanceOf[CodegenSupport].inputRDDs()
  }

  private def multipleOutputForOneInput: Boolean = joinType match {
    case _: InnerLike | LeftOuter | RightOuter =>
      // For inner and outer joins, one row from the streamed side may produce multiple result rows,
      // if the build side has duplicated keys. Note that here we wait for the broadcast to be
      // finished, which is a no-op because it's already finished when we wait it in `doProduce`.
      !buildPlan.executeBroadcast[HashedRelation]().value.keyIsUnique

    // Other joins types(semi, anti, existence) can at most produce one result row for one input
    // row from the streamed side.
    case _ => false
  }

  // If the streaming side needs to copy result, this join plan needs to copy too. Otherwise,
  // this join plan only needs to copy result if it may output multiple rows for one input.
  override def needCopyResult: Boolean =
    streamedPlan.asInstanceOf[CodegenSupport].needCopyResult || multipleOutputForOneInput

  /**
   * Returns a tuple of Broadcast of HashedRelation and the variable name for it.
   */
  private def prepareBroadcast(ctx: CodegenContext): (Broadcast[HashedRelation], String) = {
    // create a name for HashedRelation
    val broadcastRelation = buildPlan.executeBroadcast[HashedRelation]()
    val broadcast = ctx.addReferenceObj("broadcast", broadcastRelation)
    val clsName = broadcastRelation.value.getClass.getName

    // Inline mutable state since not many join operations in a task.
    // Cast the helper's HashedRelation result back to the concrete class so the field stays
    // concretely typed for the hot-path getValue/get calls.
    val relationTerm = ctx.addMutableState(clsName, "relation",
      v => s"""
         | $v = ($clsName) org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
         |   .buildReadOnlyRelation($broadcast);
       """.stripMargin, forceInline = true)
    (broadcastRelation, relationTerm)
  }

  protected override def prepareRelation(ctx: CodegenContext): HashedRelationInfo = {
    val (broadcastRelation, relationTerm) = prepareBroadcast(ctx)
    HashedRelationInfo(relationTerm,
      broadcastRelation.value.keyIsUnique,
      broadcastRelation.value == EmptyHashedRelation)
  }

  /**
   * Generates the code for anti join.
   * Handles NULL-aware anti join (NAAJ) separately here.
   */
  protected override def codegenAnti(ctx: CodegenContext, input: Seq[ExprCode]): String = {
    if (isNullAwareAntiJoin) {
      val (broadcastRelation, relationTerm) = prepareBroadcast(ctx)
      val (keyEv, anyNull) = genStreamSideJoinKey(ctx, input)
      val numOutput = metricTerm(ctx, "numOutputRows")

      if (broadcastRelation.value == EmptyHashedRelation) {
        s"""
           |// If the right side is empty, NAAJ simply returns the left side.
           |$numOutput.add(1);
           |${consume(ctx, input)}
         """.stripMargin
      } else if (broadcastRelation.value == HashedRelationWithAllNullKeys) {
        """
           |// If the right side contains any all-null key, NAAJ simply returns Nothing.
         """.stripMargin
      } else {
        s"""
           |// generate join key for stream side
           |${keyEv.code}
           |if (!$anyNull && $relationTerm.getValue(${keyEv.value}) == null) {
           |  $numOutput.add(1);
           |  ${consume(ctx, input)}
           |}
         """.stripMargin
      }
    } else {
      super.codegenAnti(ctx, input)
    }
  }

  override protected def withNewChildrenInternal(
      newLeft: SparkPlan, newRight: SparkPlan): BroadcastHashJoinExec =
    copy(left = newLeft, right = newRight)
}

object BroadcastHashJoinExec extends JoinSelectionHelper {
  /**
   * Returns a read-only copy of the broadcast relation and records its size as peak execution
   * memory. Shared by `doExecute` and the generated code of `prepareBroadcast`. This is called by
   * generated Java class, should be public.
   */
  def buildReadOnlyRelation(broadcast: Broadcast[HashedRelation]): HashedRelation = {
    val relation = broadcast.value.asReadOnlyCopy()
    TaskContext.get().taskMetrics().incPeakExecutionMemory(relation.estimatedSize)
    relation
  }

  def apply(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      buildSide: BuildSide,
      condition: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      isNullAwareAntiJoin: Boolean = false,
      isSkewJoin: Boolean = false): BroadcastHashJoinExec = {
    val (normalizedLeftKeys, normalizedRightKeys) = HashJoin.normalizeJoinKeys(leftKeys, rightKeys)

    new BroadcastHashJoinExec(
      normalizedLeftKeys,
      normalizedRightKeys,
      joinType,
      buildSide,
      condition,
      left,
      right,
      isNullAwareAntiJoin,
      isSkewJoin)
  }
}
