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

package org.apache.spark.sql.execution.streaming

import scala.reflect.ClassTag

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.classic.ClassicConversions.castToImpl
import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperatorStateInfo
import org.apache.spark.sql.internal.SessionState
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.TaskCompletionListener

package object state {

  /**
   * A stateful operator commits its state when the operator above it has read all of its output.
   * An operator that stops reading its child in a task leaves the state of that partition
   * uncommitted, and the next micro-batch fails because the delta file is missing. This happens
   * to a sort-merge join in a partition in which its other child has no rows, and to a broadcast
   * or shuffled hash join with an empty build side.
   *
   * This registers a task pre-completion listener that reads the rest of the `output` when the
   * task has succeeded and `isCommitted` is false, so that the operator processes its whole input
   * and commits its state, as if the operator above it had read all the rows. It does nothing
   * when the output was read in full, or when the task has failed or was interrupted.
   *
   * It must be a pre-completion listener. These run before every completion listener, including
   * the ones that the operators upstream register lazily when they start (for example, the free
   * of the map of a code-generated hash aggregate), so the resources of the upstream operators
   * are still alive. They also run while `TaskContext.isCompleted()` is false, which the code
   * upstream, such as the Python input of a stateful Python operator, can check, and before the
   * pipelined Python writers stop.
   *
   * A `foreachBatch` that runs a partial action such as `take` or `isEmpty` on the batch
   * DataFrame, and then another action, runs the stateful operator in both jobs. The first job
   * now reads the whole partition and commits the state version of the batch, and the second one
   * commits the same version again. The second commit overwrites the first one with the same
   * content, and the checkpoint format version 2 picks one of the stores of each partition, so
   * it is safe. Two actions without `persist` already ran the operator twice before.
   *
   * It also changes what the commit validation of the micro-batch reports for a `foreachBatch`
   * that only reads part of the batch (see `STATE_STORE_COMMIT_VALIDATION_ENABLED`). A partial
   * action such as `take(1)` now commits the state of every partition that it runs, so the
   * validation only rejects the micro-batch for partitions that the action did not run at all.
   * A `foreachBatch` that only calls `take(1)` on a query with one shuffle partition now commits
   * its state instead of failing the validation.
   *
   * `spark.sql.streaming.statefulOperator.readRemainingOutputOnTaskCompletion` turns this off.
   */
  private[streaming] def processUnreadOutputOnTaskCompletion[U](
      ctxt: TaskContext,
      output: Iterator[U],
      isCommitted: () => Boolean): Iterator[U] = {
    @volatile var taskFailed = false
    ctxt.addTaskFailureListener((_: TaskContext, _: Throwable) => taskFailed = true)
    ctxt.addTaskPreCompletionListener(new TaskCompletionListener {
      override def onTaskCompletion(context: TaskContext): Unit = {
        if (!taskFailed && !context.isInterrupted() && !isCommitted()) {
          while (output.hasNext) output.next()
        }
      }
    })
    output
  }

  implicit class StateStoreOps[T: ClassTag](dataRDD: RDD[T]) {

    /** Map each partition of an RDD along with data in a [[StateStore]]. */
    def mapPartitionsWithStateStore[U: ClassTag](
        sqlContext: SQLContext,
        stateInfo: StatefulOperatorStateInfo,
        keySchema: StructType,
        valueSchema: StructType,
        keyStateEncoderSpec: KeyStateEncoderSpec)(
        storeUpdateFunction: (StateStore, Iterator[T]) => Iterator[U]): StateStoreRDD[T, U] = {

      mapPartitionsWithStateStore(
        stateInfo,
        keySchema,
        valueSchema,
        keyStateEncoderSpec,
        sqlContext.sparkSession.sessionState,
        Some(castToImpl(sqlContext.sparkSession).streams.stateStoreCoordinator))(
        storeUpdateFunction)
    }

    // Disable scala style because num parameters exceeds the max limit used to enforce scala style
    // scalastyle:off
    /** Map each partition of an RDD along with data in a [[StateStore]]. */
    def mapPartitionsWithStateStore[U: ClassTag](
        stateInfo: StatefulOperatorStateInfo,
        keySchema: StructType,
        valueSchema: StructType,
        keyStateEncoderSpec: KeyStateEncoderSpec,
        sessionState: SessionState,
        storeCoordinator: Option[StateStoreCoordinatorRef],
        useColumnFamilies: Boolean = false,
        extraOptions: Map[String, String] = Map.empty,
        useMultipleValuesPerKey: Boolean = false,
        readUnreadOutput: Boolean = true)(
        storeUpdateFunction: (StateStore, Iterator[T]) => Iterator[U]): StateStoreRDD[T, U] = {

      val cleanedF = dataRDD.sparkContext.clean(storeUpdateFunction)
      // Read on the driver, to put the value into the closure.
      val readRemainingOutput =
        readUnreadOutput && sessionState.conf.statefulOperatorReadRemainingOutput
      val wrappedF = (store: StateStore, iter: Iterator[T]) => {
        val ctxt = TaskContext.get()
        // Abort the state store in case of error
        ctxt.addTaskCompletionListener[Unit](_ => {
          if (!store.hasCommitted) store.abort()
        })
        val output = cleanedF(store, iter)
        if (readRemainingOutput) {
          processUnreadOutputOnTaskCompletion(ctxt, output, () => store.hasCommitted)
        } else {
          output
        }
      }

      new StateStoreRDD(
        dataRDD,
        wrappedF,
        stateInfo.checkpointLocation,
        stateInfo.queryRunId,
        stateInfo.operatorId,
        stateInfo.storeVersion,
        stateInfo.stateStoreCkptIds,
        stateInfo.stateSchemaMetadata,
        keySchema,
        valueSchema,
        keyStateEncoderSpec,
        sessionState,
        storeCoordinator,
        useColumnFamilies,
        extraOptions,
        useMultipleValuesPerKey)
    }
    // scalastyle:on

    /** Map each partition of an RDD along with data in a [[ReadStateStore]]. */
    private[streaming] def mapPartitionsWithReadStateStore[U: ClassTag](
        stateInfo: StatefulOperatorStateInfo,
        keySchema: StructType,
        valueSchema: StructType,
        keyStateEncoderSpec: KeyStateEncoderSpec,
        sessionState: SessionState,
        storeCoordinator: Option[StateStoreCoordinatorRef],
        useColumnFamilies: Boolean = false,
        extraOptions: Map[String, String] = Map.empty)(
        storeReadFn: (ReadStateStore, Iterator[T]) => Iterator[U])
      : ReadStateStoreRDD[T, U] = {

      val cleanedF = dataRDD.sparkContext.clean(storeReadFn)
      val wrappedF = (store: ReadStateStore, iter: Iterator[T]) => {
        // Clean up the state store.
        val ctxt = TaskContext.get()
        ctxt.addTaskCompletionListener[Unit](_ => {
          StateStoreThreadLocalTracker.clearStore()
        })
        cleanedF(store, iter)
      }
      new ReadStateStoreRDD(
        dataRDD,
        wrappedF,
        stateInfo.checkpointLocation,
        stateInfo.queryRunId,
        stateInfo.operatorId,
        stateInfo.storeVersion,
        stateInfo.stateStoreCkptIds,
        stateInfo.stateSchemaMetadata,
        keySchema,
        valueSchema,
        keyStateEncoderSpec,
        sessionState,
        storeCoordinator,
        useColumnFamilies,
        extraOptions)
    }
  }
}
