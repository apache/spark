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

package object state {

  /**
   * A stateful operator commits its state when the operator above it has read all of its output.
   * An operator that stops reading its child in a task, such as a sort-merge join in a partition
   * in which its other child has no rows, leaves the state of that partition uncommitted, and the
   * next micro-batch fails because the delta file is missing. This registers a task completion
   * listener that reads the rest of the `output` when the task has succeeded and `isCommitted`
   * is false, so that the operator processes its whole input and commits its state, as if the
   * operator above had read all the rows. It does nothing when the output was fully read, or
   * when the task has failed or was interrupted.
   *
   * Register the listener that aborts an uncommitted state store before calling this, so that it
   * runs afterwards.
   */
  private[streaming] def processUnreadOutputOnTaskCompletion[U](
      ctxt: TaskContext,
      output: Iterator[U],
      isCommitted: () => Boolean): Iterator[U] = {
    @volatile var taskFailed = false
    ctxt.addTaskFailureListener((_: TaskContext, _: Throwable) => taskFailed = true)
    ctxt.addTaskCompletionListener[Unit]((_: TaskContext) => {
      if (!taskFailed && !ctxt.isInterrupted() && !isCommitted()) {
        while (output.hasNext) output.next()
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
        useMultipleValuesPerKey: Boolean = false)(
        storeUpdateFunction: (StateStore, Iterator[T]) => Iterator[U]): StateStoreRDD[T, U] = {

      val cleanedF = dataRDD.sparkContext.clean(storeUpdateFunction)
      val wrappedF = (store: StateStore, iter: Iterator[T]) => {
        val ctxt = TaskContext.get()
        // Abort the state store in case of error
        ctxt.addTaskCompletionListener[Unit](_ => {
          if (!store.hasCommitted) store.abort()
        })
        // This listener is registered after the one above, so it runs before it.
        processUnreadOutputOnTaskCompletion(ctxt, cleanedF(store, iter), () => store.hasCommitted)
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
