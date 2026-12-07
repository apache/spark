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

package org.apache.spark.sql.execution.python.streaming

import java.io.File
import java.nio.file.Files

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs}
import org.apache.spark.sql.execution.datasources.v2.{LowLatencyClock, RealTimeBatchReaderWrap, SupportsRealTimeBatchRead}
import org.apache.spark.sql.execution.datasources.v2.python._
import org.apache.spark.sql.execution.python.PythonDataSourceSuiteBase
import org.apache.spark.sql.internal.connector.PartitionOffsetWithIndex
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.{CollectionAccumulator, ManualClock, ThreadUtils}

class PythonRealTimeFailureSuite extends PythonDataSourceSuiteBase {
  private val sourceName = "PythonFailureSource"
  private val script = s"""
    |import os
    |import time
    |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
    |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
    |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
    |    def __init__(self, options):
    |        self.options = options
    |    def initialOffset(self):
    |        return {"0": 17}
    |    def read(self, partition):
    |        raise AssertionError("Use poll")
    |    def planInputPartitions(self, start):
    |        return [InputPartition(start["0"])]
    |    def open(self, partition):
    |        start = partition.value
    |        self.calls = 0
    |    def poll(self, timeout):
    |        self.calls += 1
    |        if (self.options["mode"] == "block" or
    |                self.options["mode"] == "block_after_grant" and self.calls == 2):
    |            with open(self.options["path"], "w") as f:
    |                f.write(str(os.getpid()))
    |            time.sleep(600)
    |        if self.options["mode"] == "block_footer":
    |            import pyarrow as pa
    |            def records():
    |                yield pa.record_batch([pa.array([1], type=pa.int32())], names=["id"])
    |                with open(self.options["path"], "w") as f:
    |                    f.write(str(os.getpid()))
    |                time.sleep(600)
    |                yield pa.record_batch([pa.array([2], type=pa.int32())], names=["id"])
    |            return records(), 2
    |        if self.options["mode"] == "bad":
    |            return iter([("wrong type",)]), 9
    |        if self.options["mode"] == "block_after_grant":
    |            return iter([(1,)]), 1
    |        return iter([(1,), (2,)]), 2
    |    def close(self):
    |        if self.options["mode"] == "close_timeout":
    |            with open(self.options["path"], "w") as f:
    |                f.write(str(os.getpid()))
    |            time.sleep(600)
    |        if self.options["mode"] == "close":
    |            raise RuntimeError("partition close failed")
    |class $sourceName(DataSource):
    |    def schema(self):
    |        return "id INT"
    |    def streamReader(self, schema):
    |        return Reader(self.options)
    |""".stripMargin

  private def input(mode: String, path: String = "") = {
    assume(shouldTestPandasUDFs)
    val source = createUserDefinedPythonDataSource(sourceName, script)
    spark.dataSource.registerPython(sourceName, source)
    val ds = new PythonDataSourceV2
    ds.setShortName(sourceName)
    val schema = StructType.fromDDL("id INT")
    val options = new CaseInsensitiveStringMap(Map("mode" -> mode, "path" -> path).asJava)
    val function = source.createPythonFunction(
      ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
    val driver = PythonMicroBatchStream.createPythonStreamingSourceRunner(
      ds, sourceName, schema, options)
    try {
      driver.init()
      driver.prepareForRealTimeMode()
      val pair = driver.planRealTimePartitions(driver.initialOffset()).head
      val factory = new PythonRealTimePartitionReaderFactory(
        function, schema, if (mode == "block_after_grant") 2 else 1,
        if (mode == "block_after_grant") 1000000000L else 0L, function.envVars.asScala.toMap)
      (factory, PythonRealTimeInputPartition(0, pair))
    } finally driver.stop()
  }

  test("serialization failure reports no completed offset and preserves its Python traceback") {
    val (factory, partition) = input("bad")
    val result = spark.sparkContext.parallelize(Seq(partition), 1).map { p =>
      val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
      try {
        val error = try {
          reader.readNext(LowLatencyClock.getTimeMillis() + 1000L)
          "no failure"
        } catch {
          case error: Exception => error.getMessage
        }
        (reader.completedOffset, error)
      } finally reader.close()
    }.collect().head
    assert(result._1.isEmpty)
    assert(result._2.contains("Traceback"))
    assert(result._2.contains("wrong type"))
  }

  test("caught poll failures remain terminal on repeated reads and finalization") {
    val (factory, partition) = input("bad")
    val result = spark.sparkContext.parallelize(Seq(partition), 1).map { p =>
      val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
      def failure(deadlineMs: Long): SparkException = {
        try {
          reader.readNext(deadlineMs)
          throw new IllegalStateException("Expected the source failure")
        } catch {
          case error: SparkException => error
        }
      }
      try {
        val first = failure(LowLatencyClock.getTimeMillis() + 1000L)
        assert(failure(LowLatencyClock.getTimeMillis() + 1000L) eq first)
        assert(failure(Long.MinValue) eq first)
        val finalization = try {
          reader.stopPolling()
          throw new IllegalStateException("Expected the source failure during finalization")
        } catch {
          case error: SparkException => error
        }
        assert(finalization eq first)
        (reader.completedOffset,
          first.getMessage)
      } finally reader.close()
    }.collect().head
    assert(result._1.isEmpty)
    assert(result._2.contains("wrong type"))
    assert(!result._2.contains("EOF"))
  }

  test("connector close failure fails a successful task") {
    val (factory, partition) = input("close")
    val failure = intercept[SparkException] {
      spark.sparkContext.parallelize(Seq(partition), 1).map { p =>
        val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
        try {
          while (reader.readNext(LowLatencyClock.getTimeMillis() + 1000L)) {}
        } finally reader.close()
        1
      }.collect()
    }
    assert(failure.getMessage.contains("partition close failed"))
  }

  test("connector close timeout stops the Python process and fails the task") {
    withTempDir { directory =>
      val marker = new File(directory, "pid")
      val (factory, partition) = input("close_timeout", marker.getCanonicalPath)
      val error = intercept[SparkException] {
        spark.sparkContext.parallelize(Seq(partition), 1).map { p =>
          val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
          try {
            val deadline = LowLatencyClock.getTimeMillis() + 1000L
            while (reader.readNext(deadline)) {}
          } finally reader.close()
          1
        }.collect()
      }
      assert(error.getMessage.contains("Timed out stopping the Python real-time partition reader"))
      val file = scala.io.Source.fromFile(marker)
      val pid = try file.mkString.toLong finally file.close()
      eventually(timeout(30.seconds)) {
        val process = ProcessHandle.of(pid)
        assert(!process.isPresent || !process.get().isAlive)
      }
    }
  }

  test("cancellation during early finalization stops the worker without thread interruption") {
    withTempDir { directory =>
      val marker = new File(directory, "pid")
      val (factory, partition) = input("block_footer", marker.getCanonicalPath)
      val sc = spark.sparkContext
      val reports = sc.collectionAccumulator[PartitionOffsetWithIndex]
      val group = "cancel-python-real-time-finalization"
      val finalizing = new File(directory, "finalizing").getCanonicalPath
      implicit val ec: ExecutionContext = ExecutionContext.global
      val job = Future {
        sc.setJobGroup(group, group, interruptOnCancel = false)
        try {
          sc.parallelize(Seq(partition), 1).map { p =>
            val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
            val signaledReader = new SupportsRealTimeBatchRead {
              override def partitionIndex: Int = reader.partitionIndex
              override def readNext(deadlineMs: Long): Boolean = reader.readNext(deadlineMs)
              override def next(): Boolean = reader.next()
              override def get() = reader.get()
              override def hasPendingRecords: Boolean = reader.hasPendingRecords
              override def completedOffset = reader.completedOffset
              override def stopPolling(): Unit = {
                reader.stopPolling()
                Files.writeString(new File(finalizing).toPath, "entered")
              }
              override def close(): Unit = reader.close()
            }
            val wrapper = new RealTimeBatchReaderWrap(
              signaledReader, LowLatencyClock.getTimeMillis() + 1000L, reports)
            assert(wrapper.next())
            wrapper.get().getInt(0)
          }.collect()
        } finally sc.clearJobGroup()
      }
      try {
        eventually(timeout(30.seconds)) {
          assert(marker.exists() && marker.length() > 0)
          assert(new File(finalizing).exists())
        }
        val file = scala.io.Source.fromFile(marker)
        val pid = try file.mkString.toLong finally file.close()
        sc.cancelJobGroup(group)
        intercept[SparkException] { ThreadUtils.awaitResult(job, 30.seconds) }
        eventually(timeout(30.seconds)) {
          val process = ProcessHandle.of(pid)
          assert(!process.isPresent || !process.get().isAlive)
          assert(sc.statusTracker.getActiveStageIds().isEmpty)
        }
        assert(reports.value.isEmpty)
      } finally sc.cancelJobGroup(group)
    }
  }

  Seq("block", "block_after_grant", "late_block").foreach { mode =>
    test(s"task cancellation stops a Python process blocked inside poll - mode=$mode") {
      withTempDir { directory =>
        val marker = new File(directory, "pid")
        val (factory, partition) = input(
          if (mode == "late_block") "block" else mode, marker.getCanonicalPath)
        val sc = spark.sparkContext
        val group = s"cancel-python-real-time-poll-$mode"
        implicit val ec: ExecutionContext = ExecutionContext.global
        val job = Future {
          sc.setJobGroup(group, group, interruptOnCancel = true)
          try {
            sc.parallelize(Seq(partition), 1).map { p =>
              val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
              val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
              val previousClock = LowLatencyClock.getClock
              if (mode == "late_block") {
                LowLatencyClock.setClock(new ManualClock(0L) {
                  private var samples = 0
                  override def getTimeMillis(): Long = synchronized {
                    samples += 1
                    // The wrapper and runner see positive time, then dispatch after expiry.
                    if (samples == 2) setTime(2000L)
                    if (samples <= 2) 0L else super.getTimeMillis()
                  }
                })
              }
              try {
                val wrapper = new RealTimeBatchReaderWrap(reader,
                  if (mode == "late_block") 1000L else LowLatencyClock.getTimeMillis() + 1000L,
                  reports)
                try wrapper.next() finally wrapper.close()
              } finally LowLatencyClock.setClock(previousClock)
            }.collect()
          } finally sc.clearJobGroup()
        }
        try {
          eventually(timeout(30.seconds)) { assert(marker.exists() && marker.length() > 0) }
          val file = scala.io.Source.fromFile(marker)
          val pid = try file.mkString.toLong finally file.close()
          assert(!job.isCompleted)
          val running = ProcessHandle.of(pid)
          assert(running.isPresent && running.get().isAlive)
          if (mode == "late_block") assert(LowLatencyClock.getTimeMillis() >= 1000L)
          sc.cancelJobGroup(group)
          intercept[SparkException] { ThreadUtils.awaitResult(job, 30.seconds) }
          eventually(timeout(30.seconds)) {
            val process = ProcessHandle.of(pid)
            assert(!process.isPresent || !process.get().isAlive)
          }
        } finally {
          sc.cancelJobGroup(group)
        }
      }
    }
  }
}
