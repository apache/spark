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

package org.apache.spark.sql.execution.python

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream, InputStream, IOException}
import java.util.Collections
import java.util.concurrent.{CountDownLatch, FutureTask, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowStreamWriter

import org.apache.spark.{SparkEnv, SparkException, TaskContext, TaskKilledException}
import org.apache.spark.api.python.{ChainedPythonFunctions, PythonEvalType, PythonWorkerUtils, SimplePythonFunction, SpecialLengths}
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.TaskInputThreads

class PythonArrowOutputLifecycleSuite extends QueryTest with SharedSparkSession {
  private val schema = new StructType()
    .add("s", StringType)
    .add("st", new StructType().add("s", StringType))
    .add("a", ArrayType(StringType))
    .add("m", MapType(StringType, StringType))
  private val text = "borrowed Arrow value " * 20

  private def outputStream(): (Array[Byte], Int, Int) = {
    val out = new ByteArrayOutputStream()
    val data = new DataOutputStream(out)
    data.writeInt(SpecialLengths.START_OF_INIT_RESPONSE)
    PythonWorkerUtils.writeUTF("{}", data)
    data.writeInt(SpecialLengths.START_ARROW_STREAM)
    val schemaStart = out.size()
    val writer = ArrowWriter.create(schema, "UTC")
    try {
      val stream = new ArrowStreamWriter(writer.root, null, out)
      stream.start()
      val batchStart = out.size()
      (0 until 3).foreach { _ =>
        val value = UTF8String.fromString(text)
        val array = new GenericArrayData(Array[Any](value))
        writer.write(InternalRow(value, InternalRow(value), array,
          new ArrayBasedMapData(array, array)))
      }
      writer.finish()
      stream.writeBatch()
      stream.end()
      data.writeInt(SpecialLengths.END_OF_DATA_SECTION)
      data.writeInt(0) // No accumulator updates.
      data.writeInt(SpecialLengths.END_OF_STREAM)
      (out.toByteArray, schemaStart, batchStart)
    } finally {
      writer.root.close()
    }
  }

  private def reader(input: InputStream, context: TaskContext): Iterator[ColumnarBatch] = {
    val funcs = Seq((ChainedPythonFunctions(Seq(SimplePythonFunction(
      Seq.empty, Collections.emptyMap(), Collections.emptyList(), "python3", "3",
      Collections.emptyList(), null))), 0L))
    val metrics = Map(
      "pythonNumRowsReceived" -> new SQLMetric("sum"),
      "pythonDataReceived" -> new SQLMetric("size"))
    class Runner extends ArrowPythonRunner(
        funcs, PythonEvalType.SQL_SCALAR_PANDAS_UDF, Array(Array(0)), schema, "UTC", false,
        Map.empty, metrics, None, None) {
      def output: Iterator[ColumnarBatch] = {
        // Only the real Arrow output reader is driven; no Python process or input writer is run.
        val writer = newWriter(SparkEnv.get, null, Iterator.empty, 0, context)
        newReaderIterator(new DataInputStream(input), writer, System.currentTimeMillis(),
          SparkEnv.get, null, None, new AtomicBoolean(true), context, None)
      }
    }
    new Runner().output
  }

  private def allocators: Set[BufferAllocator] =
    ArrowUtils.rootAllocator.getChildAllocators.asScala
      .filter(_.getName.startsWith("stdin reader for ")).toSet

  private def withOutputMode(mode: String)(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_OUTPUT_BATCH.key ->
        (if (mode == "records") "1" else "-1"),
      SQLConf.ARROW_EXECUTION_MAX_BYTES_PER_OUTPUT_BATCH.key ->
        (if (mode == "bytes") "128" else "-1"))(f)
  }

  private def complete(context: TaskContext): Unit = {
    val result = new FutureTask[Unit](() => context.markTaskCompleted(None))
    val thread = new Thread(result, "Arrow output task completion")
    thread.start()
    result.get(30, TimeUnit.SECONDS)
    thread.join(TimeUnit.SECONDS.toMillis(30))
    assert(!thread.isAlive)
  }

  gridTest("SPARK-62704: completion preserves returned strings, structs, arrays and maps")(
      for (mode <- Seq("whole", "records", "bytes"); prefetch <- Seq(false, true))
        yield (mode, prefetch)) { case (mode, prefetch) =>
    withOutputMode(mode) {
      val context = TaskContext.empty()
      val before = allocators
      val output = reader(new ByteArrayInputStream(outputStream()._1), context)
      // Script transformation can prefetch a batch on the task thread before starting its helper.
      val prefetched = if (prefetch) Some(output.next()) else None
      val reading = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val result = new FutureTask[Unit](() => {
        try {
          val batch = prefetched.getOrElse(output.next())
          // Retain values independently of the batch, as consumers can do before the next read.
          val string = batch.column(0).getUTF8String(0)
          val struct = batch.column(1).getStruct(0)
          val array = batch.column(2).getArray(0)
          val map = batch.column(3).getMap(0)
          reading.countDown()
          assert(resume.await(30, TimeUnit.SECONDS))
          // Fail safely before dereferencing Arrow memory if completion closed the allocator.
          assert((allocators -- before).exists(_.getAllocatedMemory > 0))
          assert(string.toString == text)
          assert(struct.getUTF8String(0).toString == text)
          assert(array.getUTF8String(0).toString == text)
          assert(map.keyArray().getUTF8String(0).toString == text)
          assert(map.valueArray().getUTF8String(0).toString == text)
          intercept[TaskKilledException](output.hasNext)
        } finally {
          TaskInputThreads.finished(context)
        }
      })
      val thread = new Thread(result, "Arrow output consumer")
      TaskInputThreads.start(context, thread)
      try {
        assert(reading.await(30, TimeUnit.SECONDS))
        complete(context)
        assert((allocators -- before).exists(_.getAllocatedMemory > 0))
        resume.countDown()
        result.get(30, TimeUnit.SECONDS)
        assert(allocators == before)
      } finally {
        resume.countDown()
        thread.join(TimeUnit.SECONDS.toMillis(30))
        context.markTaskCompleted(None)
        assert(!thread.isAlive)
      }
    }
  }

  gridTest("SPARK-62704: completion defers cleanup during Arrow initialization and batch loading")(
      for (initializing <- Seq(false, true); failRead <- Seq(false, true))
        yield (initializing, failRead)) { case (initializing, failRead) =>
    withOutputMode("whole") {
      val context = TaskContext.empty()
      val before = allocators
      val (bytes, schemaStart, batchStart) = outputStream()
      val pauseAt = (if (initializing) schemaStart else batchStart) + 1
      val reading = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val input = new ByteArrayInputStream(bytes) {
        private var paused = false
        override def read(b: Array[Byte], off: Int, len: Int): Int = {
          if (!paused && pos == pauseAt) {
            paused = true
            reading.countDown()
            assert(resume.await(30, TimeUnit.SECONDS))
            assert((allocators -- before).nonEmpty)
            if (failRead) throw new IOException("injected read failure")
          }
          val count = if (pos < pauseAt) math.min(len, pauseAt - pos) else len
          super.read(b, off, count)
        }
      }
      val output = reader(input, context)
      val result = new FutureTask[Unit](() => {
        try {
          if (failRead) {
            val error = intercept[SparkException](output.next())
            assert(error.getCause.getMessage == "injected read failure")
          } else if (initializing) {
            // Initialization finishes safely; the recursive read then observes completion.
            intercept[TaskKilledException](output.next())
          } else {
            assert(output.next().column(0).getUTF8String(0).toString == text)
          }
        } finally {
          TaskInputThreads.finished(context)
        }
      })
      val thread = new Thread(result, "Arrow output reader")
      TaskInputThreads.start(context, thread)
      try {
        assert(reading.await(30, TimeUnit.SECONDS))
        complete(context)
        assert((allocators -- before).nonEmpty)
        resume.countDown()
        result.get(30, TimeUnit.SECONDS)
        assert(allocators == before)
      } finally {
        resume.countDown()
        thread.join(TimeUnit.SECONDS.toMillis(30))
        context.markTaskCompleted(None)
        assert(!thread.isAlive)
      }
    }
  }

  gridTest("SPARK-62704: ordinary completion and EOF release Arrow output eagerly")(
      for (mode <- Seq("whole", "records", "bytes"); eof <- Seq(false, true))
        yield (mode, eof)) { case (mode, eof) =>
    withOutputMode(mode) {
      val context = TaskContext.empty()
      val before = allocators
      val output = reader(new ByteArrayInputStream(outputStream()._1), context)
      try {
        assert(output.next().numRows() > 0)
        if (eof) {
          while (output.hasNext) output.next()
          assert(allocators == before)
        }
        context.markTaskCompleted(None)
        assert(allocators == before)
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }
}
