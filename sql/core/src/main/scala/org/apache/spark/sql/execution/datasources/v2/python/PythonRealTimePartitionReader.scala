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
package org.apache.spark.sql.execution.datasources.v2.python

import org.apache.spark.TaskContext
import org.apache.spark.api.python.PythonFunction
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader, PartitionReaderFactory}
import org.apache.spark.sql.connector.read.streaming.PartitionOffset
import org.apache.spark.sql.execution.datasources.v2.SupportsRealTimeBatchRead
import org.apache.spark.sql.execution.python.streaming.PythonRealTimeSourceRunner
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.TaskCompletionListener

private[sql] case class PythonRealTimeInputPartition(
    index: Int,
    pickledPartition: Array[Byte]) extends InputPartition

private[sql] class PythonRealTimePartitionReaderFactory(
    function: PythonFunction,
    schema: StructType,
    maxRecords: Int,
    batchDelayNs: Long,
    workerEnvVars: Map[String, String],
    jobArtifactUUID: Option[String]) extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val input = partition.asInstanceOf[PythonRealTimeInputPartition]
    new SupportsRealTimeBatchRead {
      override val partitionIndex: Int = input.index
      private val runner = new PythonRealTimeSourceRunner(
        function, schema, maxRecords, input.pickledPartition, input.index, jobArtifactUUID,
        workerEnvVars, batchDelayNs)
      private var row: InternalRow = _
      try {
        runner.init()
      } catch {
        case error: Throwable =>
          TaskContext.get().addTaskPreCompletionListener(new TaskCompletionListener {
            override def onTaskCompletion(context: TaskContext): Unit = {
              if (!context.isFailed() && !context.isInterrupted()) throw error
            }
          })
          try runner.stop() catch {
            case cleanup: Throwable if cleanup ne error => error.addSuppressed(cleanup)
          }
          throw error
      }
      TaskContext.get().addTaskCompletionListener[Unit](_ => runner.stop())

      override def readNext(deadlineMs: Long): Boolean = {
        row = runner.poll(deadlineMs).orNull
        row != null
      }
      override def next(): Boolean = throw new UnsupportedOperationException(
        "Python real-time batches require the real-time scan")
      override def get(): InternalRow = row
      override def stopPolling(): Unit = runner.stopPolling()
      override def hasPendingRecords: Boolean = runner.hasPendingRecords
      override def completedOffset: Option[PartitionOffset] =
        runner.getOffset().map(PythonStreamingSourcePartitionOffset)
      override private[sql] def onBatchReadCompletion(successful: Boolean): Unit =
        runner.onBatchReadCompletion(successful)
      override def close(): Unit = runner.stop()
    }
  }
}
