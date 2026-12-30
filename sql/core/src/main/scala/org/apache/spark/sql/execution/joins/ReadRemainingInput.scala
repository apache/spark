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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.Exchange
import org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreWriter

/**
 * A join that knows its result before it has read all of its inputs stops reading them. A
 * stateful streaming operator below the join, in the same stage, commits its state only when the
 * join has read its whole output, so the state of its partition would be missing in the next
 * micro-batch. This is the case, for example, in a partition in which the static side of a
 * sort-merge join has no rows, or in which the build side of a hash join is empty.
 *
 * A join reads the rest of its inputs, as `StreamingLocalLimitExec` does, when a stateful
 * operator is below it, and before it releases the resources of the operators below it.
 */
private[joins] object ReadRemainingInput {

  /**
   * Whether a stateful streaming operator runs in the same task as `join`, below it: one that is
   * found below the join up to an [[Exchange]], as for the cleaners of
   * `TaskResourceCleaner.inStage`.
   */
  def hasStateStoreWriterInStage(join: SparkPlan): Boolean = {
    def visit(plan: SparkPlan): Boolean = plan match {
      case _: Exchange => false
      case _: StateStoreWriter => true
      case other => other.children.exists(visit)
    }
    join.children.exists(visit)
  }

  /**
   * The empty result of a join that does not read `streamedIter`, which is read first when
   * `readRemaining` is true.
   */
  def emptyAfterReading(
      streamedIter: Iterator[InternalRow],
      readRemaining: Boolean): Iterator[InternalRow] = {
    if (readRemaining) {
      new Iterator[InternalRow] {
        override def hasNext: Boolean = {
          while (streamedIter.hasNext) streamedIter.next()
          false
        }
        override def next(): InternalRow = Iterator.empty.next()
      }
    } else {
      Iterator.empty
    }
  }
}
