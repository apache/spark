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

import java.io.Closeable

import org.apache.spark.{PartitionEvaluator, PartitionEvaluatorFactory}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, GenericInternalRow, JoinedRow, Predicate, Projection, RowOrdering, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, InnerLike, JoinType, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.execution.{ExternalAppendOnlyUnsafeRowArray, RowIterator, TaskResourceCleaner}
import org.apache.spark.sql.execution.metric.SQLMetric

class SortMergeJoinEvaluatorFactory(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: Option[Expression],
    leftOutput: Seq[Attribute],
    rightOutput: Seq[Attribute],
    taskResourceCleaners: Array[TaskResourceCleaner],
    output: Seq[Attribute],
    inMemoryThreshold: Int,
    spillThreshold: Int,
    sizeInBytesSpillThreshold: Long,
    numOutputRows: SQLMetric,
    spillSize: SQLMetric,
    onlyBufferFirstMatchedRow: Boolean,
    streamedOnlyCondition: Option[Expression] = None,
    restCondition: Option[Expression] = None)
    extends PartitionEvaluatorFactory[InternalRow, InternalRow] {
  override def createEvaluator(): PartitionEvaluator[InternalRow, InternalRow] =
    new SortMergeJoinEvaluator

  private class SortMergeJoinEvaluator extends PartitionEvaluator[InternalRow, InternalRow] {

    private def cleanupResources(): Unit = {
      taskResourceCleaners.foreach(_.cleanupResources())
    }
    private def createLeftKeyGenerator(): Projection =
      UnsafeProjection.create(leftKeys, leftOutput)

    private def createRightKeyGenerator(): Projection =
      UnsafeProjection.create(rightKeys, rightOutput)

    private def closeIterator(iterator: Iterator[UnsafeRow]): Unit = iterator match {
      case closeable: Closeable => closeable.close()
      case _ =>
    }

    override def eval(
        partitionIndex: Int,
        inputs: Iterator[InternalRow]*): Iterator[InternalRow] = {
      assert(inputs.length == 2)
      val leftIter = inputs(0)
      val rightIter = inputs(1)

      def bindPredicate(cond: Expression, input: Seq[Attribute]): InternalRow => Boolean = {
        val predicate = Predicate.create(cond, input)
        predicate.initialize(partitionIndex)
        predicate.eval _
      }

      val boundCondition: InternalRow => Boolean = {
        condition.map(bindPredicate(_, leftOutput ++ rightOutput)).getOrElse {
          (r: InternalRow) => true
        }
      }

      // An ordering that can be used to compare keys from both sides.
      val keyOrdering = RowOrdering.createNaturalAscendingOrdering(leftKeys.map(_.dataType))
      val resultProj: InternalRow => InternalRow = UnsafeProjection.create(output, output)

      joinType match {
        case _: InnerLike =>
          new RowIterator {
            private[this] var currentLeftRow: InternalRow = _
            private[this] var currentRightMatches: ExternalAppendOnlyUnsafeRowArray = _
            private[this] var rightMatchesIterator: Iterator[UnsafeRow] = null
            private[this] val smjScanner = new SortMergeJoinScanner(
              createLeftKeyGenerator(),
              createRightKeyGenerator(),
              keyOrdering,
              RowIterator.fromScala(leftIter),
              RowIterator.fromScala(rightIter),
              inMemoryThreshold,
              spillThreshold,
              sizeInBytesSpillThreshold,
              spillSize,
              cleanupResources)
            private[this] val joinRow = new JoinedRow

            if (smjScanner.findNextInnerJoinRows()) {
              currentRightMatches = smjScanner.getBufferedMatches
              currentLeftRow = smjScanner.getStreamedRow
              rightMatchesIterator = currentRightMatches.generateIterator()
            }

            override def advanceNext(): Boolean = {
              while (rightMatchesIterator != null) {
                if (!rightMatchesIterator.hasNext) {
                  if (smjScanner.findNextInnerJoinRows()) {
                    currentRightMatches = smjScanner.getBufferedMatches
                    currentLeftRow = smjScanner.getStreamedRow
                    rightMatchesIterator = currentRightMatches.generateIterator()
                  } else {
                    currentRightMatches = null
                    currentLeftRow = null
                    rightMatchesIterator = null
                    return false
                  }
                }
                joinRow(currentLeftRow, rightMatchesIterator.next())
                if (boundCondition(joinRow)) {
                  numOutputRows += 1
                  return true
                }
              }
              false
            }

            override def getRow: InternalRow = resultProj(joinRow)
          }.toScala

        case LeftOuter =>
          val smjScanner = new SortMergeJoinScanner(
            streamedKeyGenerator = createLeftKeyGenerator(),
            bufferedKeyGenerator = createRightKeyGenerator(),
            keyOrdering,
            streamedIter = RowIterator.fromScala(leftIter),
            bufferedIter = RowIterator.fromScala(rightIter),
            inMemoryThreshold,
            spillThreshold,
            sizeInBytesSpillThreshold,
            spillSize,
            cleanupResources)
          val rightNullRow = new GenericInternalRow(rightOutput.length)
          val boundStreamedOnly: InternalRow => Boolean = streamedOnlyCondition.map {
            bindPredicate(_, leftOutput)
          }.getOrElse((_: InternalRow) => true)
          val boundRest: InternalRow => Boolean = restCondition.map {
            bindPredicate(_, leftOutput ++ rightOutput)
          }.getOrElse((_: InternalRow) => true)
          new LeftOuterIterator(
            smjScanner,
            rightNullRow,
            boundStreamedOnly,
            boundRest,
            resultProj,
            numOutputRows).toScala

        case RightOuter =>
          val smjScanner = new SortMergeJoinScanner(
            streamedKeyGenerator = createRightKeyGenerator(),
            bufferedKeyGenerator = createLeftKeyGenerator(),
            keyOrdering,
            streamedIter = RowIterator.fromScala(rightIter),
            bufferedIter = RowIterator.fromScala(leftIter),
            inMemoryThreshold,
            spillThreshold,
            sizeInBytesSpillThreshold,
            spillSize,
            cleanupResources)
          val leftNullRow = new GenericInternalRow(leftOutput.length)
          val boundStreamedOnly: InternalRow => Boolean = streamedOnlyCondition.map {
            bindPredicate(_, rightOutput)
          }.getOrElse((_: InternalRow) => true)
          val boundRest: InternalRow => Boolean = restCondition.map {
            bindPredicate(_, leftOutput ++ rightOutput)
          }.getOrElse((_: InternalRow) => true)
          new RightOuterIterator(
            smjScanner,
            leftNullRow,
            boundStreamedOnly,
            boundRest,
            resultProj,
            numOutputRows).toScala

        case FullOuter =>
          val leftNullRow = new GenericInternalRow(leftOutput.length)
          val rightNullRow = new GenericInternalRow(rightOutput.length)
          val smjScanner = new SortMergeFullOuterJoinScanner(
            leftKeyGenerator = createLeftKeyGenerator(),
            rightKeyGenerator = createRightKeyGenerator(),
            keyOrdering,
            leftIter = RowIterator.fromScala(leftIter),
            rightIter = RowIterator.fromScala(rightIter),
            boundCondition,
            leftNullRow,
            rightNullRow)

          new FullOuterIterator(smjScanner, resultProj, numOutputRows).toScala

        case LeftSemi =>
          new RowIterator {
            private[this] var currentLeftRow: InternalRow = _
            private[this] val smjScanner = new SortMergeJoinScanner(
              createLeftKeyGenerator(),
              createRightKeyGenerator(),
              keyOrdering,
              RowIterator.fromScala(leftIter),
              RowIterator.fromScala(rightIter),
              inMemoryThreshold,
              spillThreshold,
              sizeInBytesSpillThreshold,
              spillSize,
              cleanupResources,
              onlyBufferFirstMatchedRow)
            private[this] val joinRow = new JoinedRow

            override def advanceNext(): Boolean = {
              while (smjScanner.findNextInnerJoinRows()) {
                val currentRightMatches = smjScanner.getBufferedMatches
                currentLeftRow = smjScanner.getStreamedRow
                if (currentRightMatches != null && currentRightMatches.length > 0) {
                  val rightMatchesIterator = currentRightMatches.generateIterator()
                  try {
                    while (rightMatchesIterator.hasNext) {
                      joinRow(currentLeftRow, rightMatchesIterator.next())
                      if (boundCondition(joinRow)) {
                        numOutputRows += 1
                        return true
                      }
                    }
                  } finally {
                    closeIterator(rightMatchesIterator)
                  }
                }
              }
              false
            }

            override def getRow: InternalRow = currentLeftRow
          }.toScala

        case LeftAnti =>
          val boundStreamedOnly: InternalRow => Boolean = streamedOnlyCondition.map {
            bindPredicate(_, leftOutput)
          }.getOrElse((_: InternalRow) => true)
          val boundRest: InternalRow => Boolean = restCondition.map {
            bindPredicate(_, leftOutput ++ rightOutput)
          }.getOrElse((_: InternalRow) => true)
          new RowIterator {
            private[this] var currentLeftRow: InternalRow = _
            private[this] val smjScanner = new SortMergeJoinScanner(
              createLeftKeyGenerator(),
              createRightKeyGenerator(),
              keyOrdering,
              RowIterator.fromScala(leftIter),
              RowIterator.fromScala(rightIter),
              inMemoryThreshold,
              spillThreshold,
              sizeInBytesSpillThreshold,
              spillSize,
              cleanupResources,
              onlyBufferFirstMatchedRow)
            private[this] val joinRow = new JoinedRow

            override def advanceNext(): Boolean = {
              while (smjScanner.findNextOuterJoinRows()) {
                currentLeftRow = smjScanner.getStreamedRow
                if (!boundStreamedOnly(currentLeftRow)) {
                  // streamed-only predicate is false/null -> full condition is false -> emit row
                  numOutputRows += 1
                  return true
                }
                val currentRightMatches = smjScanner.getBufferedMatches
                if (currentRightMatches == null || currentRightMatches.length == 0) {
                  numOutputRows += 1
                  return true
                }
                var found = false
                val rightMatchesIterator = currentRightMatches.generateIterator()
                try {
                  while (!found && rightMatchesIterator.hasNext) {
                    joinRow(currentLeftRow, rightMatchesIterator.next())
                    if (boundRest(joinRow)) {
                      found = true
                    }
                  }
                } finally {
                  closeIterator(rightMatchesIterator)
                }
                if (!found) {
                  numOutputRows += 1
                  return true
                }
              }
              false
            }

            override def getRow: InternalRow = currentLeftRow
          }.toScala

        case j: ExistenceJoin =>
          val boundStreamedOnly: InternalRow => Boolean = streamedOnlyCondition.map {
            bindPredicate(_, leftOutput)
          }.getOrElse((_: InternalRow) => true)
          val boundRest: InternalRow => Boolean = restCondition.map {
            bindPredicate(_, leftOutput ++ rightOutput)
          }.getOrElse((_: InternalRow) => true)
          new RowIterator {
            private[this] var currentLeftRow: InternalRow = _
            private[this] val result: InternalRow = new GenericInternalRow(Array[Any](null))
            private[this] val smjScanner = new SortMergeJoinScanner(
              createLeftKeyGenerator(),
              createRightKeyGenerator(),
              keyOrdering,
              RowIterator.fromScala(leftIter),
              RowIterator.fromScala(rightIter),
              inMemoryThreshold,
              spillThreshold,
              sizeInBytesSpillThreshold,
              spillSize,
              cleanupResources,
              onlyBufferFirstMatchedRow)
            private[this] val joinRow = new JoinedRow

            override def advanceNext(): Boolean = {
              while (smjScanner.findNextOuterJoinRows()) {
                currentLeftRow = smjScanner.getStreamedRow
                if (!boundStreamedOnly(currentLeftRow)) {
                  // streamed-only predicate is false/null -> full condition is false ->
                  // exists=false
                  result.setBoolean(0, false)
                  numOutputRows += 1
                  return true
                }
                val currentRightMatches = smjScanner.getBufferedMatches
                var found = false
                if (currentRightMatches != null && currentRightMatches.length > 0) {
                  val rightMatchesIterator = currentRightMatches.generateIterator()
                  try {
                    while (!found && rightMatchesIterator.hasNext) {
                      joinRow(currentLeftRow, rightMatchesIterator.next())
                      if (boundRest(joinRow)) {
                        found = true
                      }
                    }
                  } finally {
                    closeIterator(rightMatchesIterator)
                  }
                }
                result.setBoolean(0, found)
                numOutputRows += 1
                return true
              }
              false
            }

            override def getRow: InternalRow = resultProj(joinRow(currentLeftRow, result))
          }.toScala

        case x =>
          throw new IllegalArgumentException(s"SortMergeJoin should not take $x as the JoinType")
      }

    }
  }
}
