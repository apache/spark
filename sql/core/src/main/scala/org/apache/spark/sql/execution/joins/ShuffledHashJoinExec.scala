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

import java.util.concurrent.TimeUnit._

import org.apache.spark.{Partition, TaskContext}
import org.apache.spark.rdd.{RDD, ZippedPartitionsPartition}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.execution.{
  ColumnarToRowExec,
  InputAdapter,
  RowIterator,
  RowToColumnarExec,
  ScalarSubquery => ExecScalarSubquery,
  SparkPlan,
  WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec
import org.apache.spark.sql.execution.exchange.{Exchange, ShuffleExchangeExec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.collection.{BitSet, OpenHashSet}

/**
 * Performs a hash join of two child relations by first shuffling the data using the join keys.
 */
case class ShuffledHashJoinExec private (
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    buildSide: BuildSide,
    condition: Option[Expression],
    left: SparkPlan,
    right: SparkPlan,
    isSkewJoin: Boolean = false)
  extends HashJoin with ShuffledJoin {

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "buildDataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size of build side"),
    "buildTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to build hash map"))

  override def output: Seq[Attribute] = super[ShuffledJoin].output

  override def outputPartitioning: Partitioning = super[ShuffledJoin].outputPartitioning

  override def outputOrdering: Seq[SortOrder] = joinType match {
    // For outer joins where the outer side is build-side, order cannot be guaranteed.
    // The algorithm performs an additional un-ordered iteration on build-side (HashedRelation)
    // to find unmatched rows to satisfy the outer join semantic.
    case FullOuter => Nil
    case LeftOuter if buildSide == BuildLeft => Nil
    case RightOuter if buildSide == BuildRight => Nil
    case _ => super.outputOrdering
  }

  private def validCondForIgnoreDupKey(cond: Expression): Boolean = {
    // to ignore duplicate keys on the build side, the join condition must
    // have the following properties:
    // 1) a subtree that is a semantic match to a build-side key, and/or
    // 2) outside any subtree that is a semantic match to a build-side key,
    //    all attributes should be from the stream-side.
    val buildKeysSet = ExpressionSet(buildKeys)
    val streamedOutputAttrs = AttributeSet(streamedOutput)

    def validCond(cond: Expression): Boolean = {
      cond match {
        // don't bother traversing any subtree that has a semantic match to a build key
        case e: Expression if buildKeysSet.contains(e) => true
        // all attributes (outside any subtree that matches a build key) should be
        // from the stream side
        case a: Attribute if !streamedOutputAttrs.contains(a) => false
        case e: Expression =>
          e.children.forall(validCond(_))
        case _ => true
      }
    }

    validCond(cond)
  }

  // Exposed for testing
  @transient lazy val ignoreDuplicatedKey = joinType match {
    case LeftExistence(_) =>
      condition.forall(validCondForIgnoreDupKey(_))
    case _ => false
  }

  private def createRelationBuilder(keys: Seq[Expression]): ShuffledHashJoinRelationBuilder = {
    new ShuffledHashJoinRelationBuilder(
      keys,
      // build-side or full outer join needs support for NULL key in HashedRelation.
      allowsNullKey = joinType == FullOuter ||
        (joinType == LeftOuter && buildSide == BuildLeft) ||
        (joinType == RightOuter && buildSide == BuildRight),
      ignoresDuplicatedKey = ignoreDuplicatedKey,
      buildTime = longMetric("buildTime"),
      buildDataSize = longMetric("buildDataSize"))
  }

  private def canSkipProbeOnEmptyBuild: Boolean = joinType match {
    case _: InnerLike | LeftSemi => true
    case _ => false
  }

  // Follow the streamed input through adapters and columnar transitions, but not across an
  // exchange: only writers feeding this stage can be waiting for us to drain their input.
  private def readsPipelinedShuffle(plan: SparkPlan): Boolean = plan match {
    case shuffle: ShuffleExchangeExec => shuffle.pipelined
    case stage: ShuffleQueryStageExec => readsPipelinedShuffle(stage.shuffle)
    case _: Exchange => false
    // A nested shuffled hash join drains its own build input during initialization.
    case join: ShuffledHashJoinExec => readsPipelinedShuffle(join.streamedPlan)
    case other => other.children.exists(readsPipelinedShuffle)
  }

  private def streamedInputRDD(): RDD[InternalRow] = {
    val input = streamedPlan.execute()
    if (!canSkipProbeOnEmptyBuild) return input

    def sameSplit(left: Partition, right: Partition): Boolean = (left, right) match {
      case (l, r) if l eq r => true
      case (l: ZippedPartitionsPartition, r: ZippedPartitionsPartition) =>
        l.index == r.index && l.partitions.length == r.partitions.length &&
          l.partitions.indices.forall(i => sameSplit(l.partitions(i), r.partitions(i)))
      case _ => false
    }

    def sameSplits(left: Array[Partition], right: Array[Partition]): Boolean = {
      (left eq right) || (left.length == right.length &&
        left.indices.forall(i => sameSplit(left(i), right(i))))
    }

    // Adapters alone can be drained as usual. A projection or filter, including one in a
    // separate generated stage, must not run just to acknowledge an unused shuffle input.
    def rawInput(plan: SparkPlan, bypass: Boolean): Option[RDD[InternalRow]] = plan match {
      case s: ShuffleExchangeExec if s.pipelined && bypass => Some(s.execute())
      case s: ShuffleQueryStageExec => rawInput(s.shuffle, bypass)
      case _: Exchange => None
      case j: ShuffledHashJoinExec if bypass && readsPipelinedShuffle(j.streamedPlan) =>
        Some(j.execute())
      case _: InputAdapter | _: WholeStageCodegenExec | _: ColumnarToRowExec |
          _: RowToColumnarExec => rawInput(plan.children.head, bypass)
      case p if p.children.size == 1 => rawInput(p.children.head, bypass = true)
      case _ => None
    }

    rawInput(streamedPlan, bypass = false) match {
      // Map-partition and zipped join operators preserve the exact leaf splits. Never infer a
      // reducer from the task index (e.g. after coalescing or a partition remapping).
      case Some(raw) if sameSplits(raw.partitions, input.partitions) => new ProbeRDD(input, raw)
      case _ => input
    }
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    val drainOnEmpty = canSkipProbeOnEmptyBuild && readsPipelinedShuffle(streamedPlan)
    streamedInputRDD().zipPartitions(buildPlan.execute()) { (streamIter, buildIter) =>
      // The closure captures this plan node anyway, so the builder is created in the task, as
      // `buildBoundKeys` and `ignoreDuplicatedKey` are transient.
      val hashed = createRelationBuilder(buildBoundKeys).build(buildIter)
      joinType match {
        case _ if drainOnEmpty && hashed == EmptyHashedRelation =>
          ShuffledHashJoinExec.drainProbe(streamIter)
          Iterator.empty
        case FullOuter => buildSideOrFullOuterJoin(streamIter, hashed, numOutputRows,
          isFullOuterJoin = true)
        case LeftOuter if buildSide.equals(BuildLeft) =>
          buildSideOrFullOuterJoin(streamIter, hashed, numOutputRows, isFullOuterJoin = false)
        case RightOuter if buildSide.equals(BuildRight) =>
          buildSideOrFullOuterJoin(streamIter, hashed, numOutputRows, isFullOuterJoin = false)
        case _ => join(streamIter, hashed, numOutputRows)
      }
    }
  }

  private def buildSideOrFullOuterJoin(
      streamIter: Iterator[InternalRow],
      hashedRelation: HashedRelation,
      numOutputRows: SQLMetric,
      isFullOuterJoin: Boolean): Iterator[InternalRow] = {
    val joinKeys = streamSideKeyGenerator()
    val joinRow = new JoinedRow
    val (joinRowWithStream, joinRowWithBuild) = {
      buildSide match {
        case BuildLeft => (joinRow.withRight _, joinRow.withLeft _)
        case BuildRight => (joinRow.withLeft _, joinRow.withRight _)
      }
    }
    val buildNullRow = new GenericInternalRow(buildOutput.length)
    val streamNullRow = new GenericInternalRow(streamedOutput.length)
    lazy val streamNullJoinRowWithBuild = {
      buildSide match {
        case BuildLeft =>
          joinRow.withRight(streamNullRow)
          joinRow.withLeft _
        case BuildRight =>
          joinRow.withLeft(streamNullRow)
          joinRow.withRight _
      }
    }

    val iter = if (hashedRelation.keyIsUnique) {
      buildSideOrFullOuterJoinUniqueKey(streamIter, hashedRelation, joinKeys, joinRowWithStream,
        joinRowWithBuild, streamNullJoinRowWithBuild, buildNullRow, isFullOuterJoin)
    } else {
      buildSideOrFullOuterJoinNonUniqueKey(streamIter, hashedRelation, joinKeys, joinRowWithStream,
        joinRowWithBuild, streamNullJoinRowWithBuild, buildNullRow, isFullOuterJoin)
    }

    val resultProj = UnsafeProjection.create(output, output)
    iter.map { r =>
      numOutputRows += 1
      resultProj(r)
    }
  }

  /**
   * Shuffled hash join with unique join keys, where an outer side is the build side.
   * 1. Process rows from stream side by looking up hash relation.
   *    Mark the matched rows from build side be looked up.
   *    A bit set is used to track matched rows with key index.
   * 2. Process rows from build side by iterating hash relation.
   *    Filter out rows from build side being matched already,
   *    by checking key index from bit set.
   */
  private def buildSideOrFullOuterJoinUniqueKey(
      streamIter: Iterator[InternalRow],
      hashedRelation: HashedRelation,
      joinKeys: UnsafeProjection,
      joinRowWithStream: InternalRow => JoinedRow,
      joinRowWithBuild: InternalRow => JoinedRow,
      streamNullJoinRowWithBuild: => InternalRow => JoinedRow,
      buildNullRow: GenericInternalRow,
      isFullOuterJoin: Boolean): Iterator[InternalRow] = {
    val matchedKeys = new BitSet(hashedRelation.maxNumKeysIndex)
    longMetric("buildDataSize") += matchedKeys.capacity / 8

    def noMatch = if (isFullOuterJoin) {
      Some(joinRowWithBuild(buildNullRow))
    } else {
      None
    }

    // Process stream side with looking up hash relation
    val streamResultIter = streamIter.flatMap { srow =>
      joinRowWithStream(srow)
      val keys = joinKeys(srow)
      if (keys.anyNull) {
        noMatch
      } else {
        val matched = hashedRelation.getValueWithKeyIndex(keys)
        if (matched != null) {
          val keyIndex = matched.getKeyIndex
          val buildRow = matched.getValue
          val joinRow = joinRowWithBuild(buildRow)
          if (boundCondition(joinRow)) {
            matchedKeys.set(keyIndex)
            Some(joinRow)
          } else {
            noMatch
          }
        } else {
          noMatch
        }
      }
    }

    // Process build side with filtering out the matched rows
    val buildResultIter = hashedRelation.valuesWithKeyIndex().flatMap {
      valueRowWithKeyIndex =>
        val keyIndex = valueRowWithKeyIndex.getKeyIndex
        val isMatched = matchedKeys.get(keyIndex)
        if (!isMatched) {
          val buildRow = valueRowWithKeyIndex.getValue
          Some(streamNullJoinRowWithBuild(buildRow))
        } else {
          None
        }
    }

    streamResultIter ++ buildResultIter
  }

  /**
   * Shuffled hash join with non-unique join keys, where an outer side is the build side.
   * 1. Process rows from stream side by looking up hash relation.
   *    Mark the matched rows from build side be looked up.
   *    A [[OpenHashSet]] (Long) is used to track matched rows with
   *    key index (Int) and value index (Int) together.
   * 2. Process rows from build side by iterating hash relation.
   *    Filter out rows from build side being matched already,
   *    by checking key index and value index from [[OpenHashSet]].
   *
   * The "value index" is defined as the index of the tuple in the chain
   * of tuples having the same key. For example, if certain key is found thrice,
   * the value indices of its tuples will be 0, 1 and 2.
   * Note that value indices of tuples with different keys are incomparable.
   */
  private def buildSideOrFullOuterJoinNonUniqueKey(
      streamIter: Iterator[InternalRow],
      hashedRelation: HashedRelation,
      joinKeys: UnsafeProjection,
      joinRowWithStream: InternalRow => JoinedRow,
      joinRowWithBuild: InternalRow => JoinedRow,
      streamNullJoinRowWithBuild: => InternalRow => JoinedRow,
      buildNullRow: GenericInternalRow,
      isFullOuterJoin: Boolean): Iterator[InternalRow] = {
    val matchedRows = new OpenHashSet[Long]
    // At the end of the task, update the task's memory usage for this OpenHashSet that tracks
    // matched rows (its underlying bit-set plus data array).
    JoinHelper.recordOpenHashSetMemoryUsageOnTaskCompletion(
      matchedRows, longMetric("buildDataSize"))

    def markRowMatched(keyIndex: Int, valueIndex: Int): Unit = {
      val rowIndex: Long = (keyIndex.toLong << 32) | valueIndex
      matchedRows.add(rowIndex)
    }

    def isRowMatched(keyIndex: Int, valueIndex: Int): Boolean = {
      val rowIndex: Long = (keyIndex.toLong << 32) | valueIndex
      matchedRows.contains(rowIndex)
    }

    // Process stream side with looking up hash relation
    val streamResultIter = streamIter.flatMap { srow =>
      val joinRow = joinRowWithStream(srow)
      val keys = joinKeys(srow)
      if (keys.anyNull) {
        // return row with build side NULL row to satisfy full outer join semantics if enabled
        if (isFullOuterJoin) {
          Iterator.single(joinRowWithBuild(buildNullRow))
        } else {
          Iterator.empty
        }
      } else {
        val buildIter = hashedRelation.getWithKeyIndex(keys)
        new RowIterator {
          private var found = false
          private var valueIndex = -1
          override def advanceNext(): Boolean = {
            while (buildIter != null && buildIter.hasNext) {
              val buildRowWithKeyIndex = buildIter.next()
              val keyIndex = buildRowWithKeyIndex.getKeyIndex
              val buildRow = buildRowWithKeyIndex.getValue
              valueIndex += 1
              if (boundCondition(joinRowWithBuild(buildRow))) {
                markRowMatched(keyIndex, valueIndex)
                found = true
                return true
              }
            }
            // When we reach here, it means no match is found for this key.
            // So we need to return one row with build side NULL row,
            // to satisfy the full outer join semantic if enabled.
            if (!found && isFullOuterJoin) {
              joinRowWithBuild(buildNullRow)
              // Set `found` to be true as we only need to return one row
              // but no more.
              found = true
              return true
            }
            false
          }
          override def getRow: InternalRow = joinRow
        }.toScala
      }
    }

    // Process build side with filtering out the matched rows
    var prevKeyIndex = -1
    var valueIndex = -1
    val buildResultIter = hashedRelation.valuesWithKeyIndex().flatMap {
      valueRowWithKeyIndex =>
        val keyIndex = valueRowWithKeyIndex.getKeyIndex
        if (prevKeyIndex == -1 || keyIndex != prevKeyIndex) {
          valueIndex = 0
          prevKeyIndex = keyIndex
        } else {
          valueIndex += 1
        }

        val isMatched = isRowMatched(keyIndex, valueIndex)
        if (!isMatched) {
          val buildRow = valueRowWithKeyIndex.getValue
          Some(streamNullJoinRowWithBuild(buildRow))
        } else {
          None
        }
    }

    streamResultIter ++ buildResultIter
  }

  override def supportCodegen: Boolean = joinType match {
    case FullOuter => conf.getConf(SQLConf.ENABLE_FULL_OUTER_SHUFFLED_HASH_JOIN_CODEGEN)
    case LeftOuter if buildSide == BuildLeft =>
      conf.getConf(SQLConf.ENABLE_BUILD_SIDE_OUTER_SHUFFLED_HASH_JOIN_CODEGEN)
    case RightOuter if buildSide == BuildRight =>
      conf.getConf(SQLConf.ENABLE_BUILD_SIDE_OUTER_SHUFFLED_HASH_JOIN_CODEGEN)
    case _ => true
  }

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    streamedInputRDD() :: buildPlan.execute() :: Nil
  }

  override def needCopyResult: Boolean = true

  // HashJoin calls prepareRelation while generating the probe. Reuse that same field in the
  // partition guard rather than building a second relation from the exhausted build iterator.
  @transient private var buildRelationTerm: String = _

  protected override def prepareRelation(ctx: CodegenContext): HashedRelationInfo = {
    // A scalar subquery in the keys would carry its plan along, so use its result instead, as the
    // generated code of the scalar subquery does. Its result is ready, as `produce` waits for the
    // subqueries of this plan.
    val keys = buildBoundKeys.map(ExecScalarSubquery.replaceWithLiterals)
    val relationBuilder = ctx.addReferenceObj("relationBuilder", createRelationBuilder(keys))
    val clsName = classOf[HashedRelation].getName

    // Inline mutable state since not many join operations in a task
    buildRelationTerm = ctx.addMutableState(clsName, "relation",
      v => s"$v = $relationBuilder.build(inputs[1]);", forceInline = true)
    HashedRelationInfo(buildRelationTerm, keyIsUnique = false, isEmpty = false)
  }

  override def doProduce(ctx: CodegenContext): String = try {
    // Specialize `doProduce` code for full outer join and build-side outer join,
    // because we need to iterate streamed and build side separately.
    val specializedProduce = joinType match {
      case FullOuter => true
      case LeftOuter if buildSide == BuildLeft => true
      case RightOuter if buildSide == BuildRight => true
      case _ => false
    }
    if (!specializedProduce) {
      val probe = super.doProduce(ctx)
      if (!canSkipProbeOnEmptyBuild) {
        return probe
      }
      val drain = if (readsPipelinedShuffle(streamedPlan)) {
        s"""else {
          |  ${ShuffledHashJoinExec.getClass.getName}.MODULE$$.drainProbe(inputs[0]);
          |}""".stripMargin
      } else {
        ""
      }
      val relationTerm = buildRelationTerm
      require(relationTerm != null)
      // Guard only this producer: a fused parent may still have work after its input ends.
      return s"""
         |if ($relationTerm != ${EmptyHashedRelation.getClass.getName}.MODULE$$) {
         |  $probe
         |} $drain
       """.stripMargin
    }

    val HashedRelationInfo(relationTerm, _, _) = prepareRelation(ctx)

    // Inline mutable state since not many join operations in a task
    val keyIsUnique = ctx.addMutableState("boolean", "keyIsUnique",
      v => s"$v = $relationTerm.keyIsUnique();", forceInline = true)
    val streamedInput = ctx.addMutableState("scala.collection.Iterator", "streamedInput",
      v => s"$v = inputs[0];", forceInline = true)
    val buildInput = ctx.addMutableState("scala.collection.Iterator", "buildInput",
      v => s"$v = $relationTerm.valuesWithKeyIndex();", forceInline = true)
    val streamedRow = ctx.addMutableState("InternalRow", "streamedRow", forceInline = true)
    val buildRow = ctx.addMutableState("InternalRow", "buildRow", forceInline = true)

    // Generate variables and related code from streamed side
    val streamedVars = genOneSideJoinVars(ctx, streamedRow, streamedPlan, setDefaultValue = false)
    val streamedKeyVariables = evaluateRequiredVariables(streamedOutput, streamedVars,
      AttributeSet.fromAttributeSets(streamedKeys.map(_.references)))
    ctx.currentVars = streamedVars
    val streamedKeyExprCode = GenerateUnsafeProjection.createCode(ctx, streamedBoundKeys)
    val streamedKeyEv =
      s"""
         |$streamedKeyVariables
         |${streamedKeyExprCode.code}
       """.stripMargin
    val streamedKeyAnyNull = s"${streamedKeyExprCode.value}.anyNull()"

    // Generate code for join condition
    val (_, conditionCheck, _) =
      getJoinCondition(ctx, streamedVars, streamedPlan, buildPlan, Some(buildRow))

    // Generate code for result output in separate function, as we need to output result from
    // multiple places in join code.
    val streamedResultVars = genOneSideJoinVars(
      ctx, streamedRow, streamedPlan, setDefaultValue = true)
    val buildResultVars = genOneSideJoinVars(
      ctx, buildRow, buildPlan, setDefaultValue = true)
    val resultVars = buildSide match {
      case BuildLeft => buildResultVars ++ streamedResultVars
      case BuildRight => streamedResultVars ++ buildResultVars
    }
    val consumeOuterJoinRow = ctx.freshName("consumeOuterJoinRow")
    val consumeOuterJoinRowFuncName = ctx.addNewFunction(consumeOuterJoinRow,
      s"""
         |private void $consumeOuterJoinRow() throws java.io.IOException {
         |  ${metricTerm(ctx, "numOutputRows")}.add(1);
         |  ${consume(ctx, resultVars)}
         |}
       """.stripMargin)

    val isFullOuterJoin = joinType == FullOuter
    val joinWithUniqueKey = codegenBuildSideOrFullOuterJoinWithUniqueKey(
      ctx, (streamedRow, buildRow), (streamedInput, buildInput), streamedKeyEv, streamedKeyAnyNull,
      streamedKeyExprCode.value, relationTerm, conditionCheck, consumeOuterJoinRowFuncName,
      isFullOuterJoin)
    val joinWithNonUniqueKey = codegenBuildSideOrFullOuterJoinNonUniqueKey(
      ctx, (streamedRow, buildRow), (streamedInput, buildInput), streamedKeyEv, streamedKeyAnyNull,
      streamedKeyExprCode.value, relationTerm, conditionCheck, consumeOuterJoinRowFuncName,
      isFullOuterJoin)

    s"""
       |if ($keyIsUnique) {
       |  $joinWithUniqueKey
       |} else {
       |  $joinWithNonUniqueKey
       |}
     """.stripMargin
  } finally {
    buildRelationTerm = null
  }

  /**
   * Generates the code for build-side or full outer join with unique join keys.
   * This is code-gen version of `buildSideOrFullOuterJoinUniqueKey()`.
   */
  private def codegenBuildSideOrFullOuterJoinWithUniqueKey(
      ctx: CodegenContext,
      rows: (String, String),
      inputs: (String, String),
      streamedKeyEv: String,
      streamedKeyAnyNull: String,
      streamedKeyValue: ExprValue,
      relationTerm: String,
      conditionCheck: String,
      consumeOuterJoinRow: String,
      isFullOuterJoin: Boolean): String = {
    // Inline mutable state since not many join operations in a task
    val matchedKeySetClsName = classOf[BitSet].getName
    val matchedKeySet = ctx.addMutableState(matchedKeySetClsName, "matchedKeySet",
      v => s"$v = new $matchedKeySetClsName($relationTerm.maxNumKeysIndex());", forceInline = true)
    val rowWithIndexClsName = classOf[ValueRowWithKeyIndex].getName
    val rowWithIndex = ctx.freshName("rowWithIndex")
    val foundMatch = ctx.freshName("foundMatch")
    val (streamedRow, buildRow) = rows
    val (streamedInput, buildInput) = inputs

    val joinStreamSide =
      s"""
         |while ($streamedInput.hasNext()) {
         |  $streamedRow = (InternalRow) $streamedInput.next();
         |
         |  // generate join key for stream side
         |  $streamedKeyEv
         |
         |  // find matches from HashedRelation
         |  boolean $foundMatch = false;
         |  $buildRow = null;
         |  $rowWithIndexClsName $rowWithIndex = $streamedKeyAnyNull ? null:
         |    $relationTerm.getValueWithKeyIndex($streamedKeyValue);
         |
         |  if ($rowWithIndex != null) {
         |    $buildRow = $rowWithIndex.getValue();
         |    // check join condition
         |    $conditionCheck {
         |      // set key index in matched keys set
         |      $matchedKeySet.set($rowWithIndex.getKeyIndex());
         |      $foundMatch = true;
         |    }
         |
         |    if (!$foundMatch) {
         |      $buildRow = null;
         |    }
         |  }
         |
         |  if ($foundMatch || $isFullOuterJoin) {
         |    $consumeOuterJoinRow();
         |  }
         |
         |  if (shouldStop()) return;
         |}
       """.stripMargin

    val filterBuildSide =
      s"""
         |$streamedRow = null;
         |
         |// find non-matched rows from HashedRelation
         |while ($buildInput.hasNext()) {
         |  $rowWithIndexClsName $rowWithIndex = ($rowWithIndexClsName) $buildInput.next();
         |
         |  // check if key index is not in matched keys set
         |  if (!$matchedKeySet.get($rowWithIndex.getKeyIndex())) {
         |    $buildRow = $rowWithIndex.getValue();
         |    $consumeOuterJoinRow();
         |  }
         |
         |  if (shouldStop()) return;
         |}
       """.stripMargin

    s"""
       |$joinStreamSide
       |$filterBuildSide
     """.stripMargin
  }

  /**
   * Generates the code for build-side or full outer join with non-unique join keys.
   * This is code-gen version of `buildSideOrFullOuterJoinNonUniqueKey()`.
   */
  private def codegenBuildSideOrFullOuterJoinNonUniqueKey(
      ctx: CodegenContext,
      rows: (String, String),
      inputs: (String, String),
      streamedKeyEv: String,
      streamedKeyAnyNull: String,
      streamedKeyValue: ExprValue,
      relationTerm: String,
      conditionCheck: String,
      consumeOuterJoinRow: String,
      isFullOuterJoin: Boolean): String = {
    // Inline mutable state since not many join operations in a task
    val matchedRowSetClsName = classOf[OpenHashSet[_]].getName
    val matchedRowSet = ctx.addMutableState(matchedRowSetClsName, "matchedRowSet",
      v => s"$v = new $matchedRowSetClsName(scala.reflect.ClassTag$$.MODULE$$.Long());",
      forceInline = true)
    val prevKeyIndex = ctx.addMutableState("int", "prevKeyIndex",
      v => s"$v = -1;", forceInline = true)
    val valueIndex = ctx.addMutableState("int", "valueIndex",
      v => s"$v = -1;", forceInline = true)
    val rowWithIndexClsName = classOf[ValueRowWithKeyIndex].getName
    val rowWithIndex = ctx.freshName("rowWithIndex")
    val buildIterator = ctx.freshName("buildIterator")
    val foundMatch = ctx.freshName("foundMatch")
    val keyIndex = ctx.freshName("keyIndex")
    val (streamedRow, buildRow) = rows
    val (streamedInput, buildInput) = inputs

    val rowIndex = s"(((long)$keyIndex) << 32) | $valueIndex"

    val joinStreamSide =
      s"""
         |while ($streamedInput.hasNext()) {
         |  $streamedRow = (InternalRow) $streamedInput.next();
         |
         |  // generate join key for stream side
         |  $streamedKeyEv
         |
         |  // find matches from HashedRelation
         |  boolean $foundMatch = false;
         |  $buildRow = null;
         |  scala.collection.Iterator $buildIterator = $streamedKeyAnyNull ? null:
         |    $relationTerm.getWithKeyIndex($streamedKeyValue);
         |
         |  int $valueIndex = -1;
         |  while ($buildIterator != null && $buildIterator.hasNext()) {
         |    $rowWithIndexClsName $rowWithIndex = ($rowWithIndexClsName) $buildIterator.next();
         |    int $keyIndex = $rowWithIndex.getKeyIndex();
         |    $buildRow = $rowWithIndex.getValue();
         |    $valueIndex++;
         |
         |    // check join condition
         |    $conditionCheck {
         |      // set row index in matched row set
         |      $matchedRowSet.add($rowIndex);
         |      $foundMatch = true;
         |      $consumeOuterJoinRow();
         |    }
         |  }
         |
         |  if (!$foundMatch) {
         |    $buildRow = null;
         |    if ($isFullOuterJoin) {
         |      $consumeOuterJoinRow();
         |    }
         |  }
         |
         |  if (shouldStop()) return;
         |}
       """.stripMargin

    val filterBuildSide =
      s"""
         |$streamedRow = null;
         |
         |// find non-matched rows from HashedRelation
         |while ($buildInput.hasNext()) {
         |  $rowWithIndexClsName $rowWithIndex = ($rowWithIndexClsName) $buildInput.next();
         |  int $keyIndex = $rowWithIndex.getKeyIndex();
         |  if ($prevKeyIndex == -1 || $keyIndex != $prevKeyIndex) {
         |    $valueIndex = 0;
         |    $prevKeyIndex = $keyIndex;
         |  } else {
         |    $valueIndex += 1;
         |  }
         |
         |  // check if row index is not in matched row set
         |  if (!$matchedRowSet.contains($rowIndex)) {
         |    $buildRow = $rowWithIndex.getValue();
         |    $consumeOuterJoinRow();
         |  }
         |
         |  if (shouldStop()) return;
         |}
       """.stripMargin

    s"""
       |$joinStreamSide
       |$filterBuildSide
     """.stripMargin
  }

  override protected def withNewChildrenInternal(
      newLeft: SparkPlan, newRight: SparkPlan): ShuffledHashJoinExec =
    copy(left = newLeft, right = newRight)
}

object ShuffledHashJoinExec {
  private[joins] def drainProbe(input: Iterator[InternalRow]): Unit = {
    val rows = input match {
      case probe: ProbeIterator => probe.rawRows
      case _ => input
    }
    while (rows.hasNext) rows.next()
  }

  def apply(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      buildSide: BuildSide,
      condition: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      isSkewJoin: Boolean = false): ShuffledHashJoinExec = {
    val (normalizedLeftKeys, normalizedRightKeys) = HashJoin.normalizeJoinKeys(leftKeys, rightKeys)

    new ShuffledHashJoinExec(
      normalizedLeftKeys,
      normalizedRightKeys,
      joinType,
      buildSide,
      condition,
      left,
      right,
      isSkewJoin)
  }
}

// Open exactly one reader per partition. zipPartitions constructs both iterators before the
// build is known, so opening the projected input eagerly would create a second shuffle reader.
private class ProbeRDD(input: RDD[InternalRow], raw: RDD[InternalRow])
  extends RDD[InternalRow](input) {

  override def getPartitions: Array[Partition] = firstParent[InternalRow].partitions

  override def compute(split: Partition, context: TaskContext): Iterator[InternalRow] =
    new ProbeIterator(firstParent[InternalRow].iterator(split, context),
      raw.iterator(split, context))
}

private class ProbeIterator(projected: => Iterator[InternalRow], raw: => Iterator[InternalRow])
  extends Iterator[InternalRow] {
  private lazy val rows = projected
  lazy val rawRows: Iterator[InternalRow] = raw
  override def hasNext: Boolean = rows.hasNext
  override def next(): InternalRow = rows.next()
}

/**
 * Builds the [[HashedRelation]] of the build side of a [[ShuffledHashJoinExec]] in each task.
 *
 * The generated code of the join references this builder, and the references of the generated
 * code are serialized into every task binary. So it holds only what building the relation needs,
 * not the plan node, whose child subtrees (through the exchanges below the join) would otherwise
 * be serialized and deserialized by every task.
 *
 * @param buildBoundKeys the build-side join keys, bound to the build-side output.
 * @param allowsNullKey whether the relation must support null keys (build-side outer and full
 *                      outer joins).
 * @param ignoresDuplicatedKey whether the relation keeps only the first row of each key.
 * @param buildTime the metric of the time to build the relation.
 * @param buildDataSize the metric of the size of the relation.
 */
private[joins] class ShuffledHashJoinRelationBuilder(
    buildBoundKeys: Seq[Expression],
    allowsNullKey: Boolean,
    ignoresDuplicatedKey: Boolean,
    buildTime: SQLMetric,
    buildDataSize: SQLMetric) extends Serializable {

  /**
   * Builds the relation from the build-side rows of the current task, and closes it when the task
   * completes. Called by the generated code and by `ShuffledHashJoinExec.doExecute`, so it must be
   * public.
   */
  def build(iter: Iterator[InternalRow]): HashedRelation = {
    val start = System.nanoTime()
    val context = TaskContext.get()
    val relation = HashedRelation(
      iter,
      buildBoundKeys,
      taskMemoryManager = context.taskMemoryManager(),
      allowsNullKey = allowsNullKey,
      ignoresDuplicatedKey = ignoresDuplicatedKey)
    buildTime += NANOSECONDS.toMillis(System.nanoTime() - start)
    buildDataSize += relation.estimatedSize
    // This relation is usually used until the end of task.
    context.addTaskCompletionListener[Unit](_ => relation.close())
    relation
  }
}
