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
import java.util.concurrent.TimeUnit

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs}
import org.apache.spark.sql.execution.datasources.v2.{LowLatencyClock, RealTimeBatchReaderWrap, SupportsRealTimeBatchRead}
import org.apache.spark.sql.execution.datasources.v2.python._
import org.apache.spark.sql.execution.python.PythonDataSourceSuiteBase
import org.apache.spark.sql.internal.connector.PartitionOffsetWithIndex
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.{CollectionAccumulator, ManualClock, ThreadUtils, Utils}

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
    |        if self.options["mode"] in ("empty_sleep", "empty_default"):
    |            with open(self.options["path"] + ".calls", "a") as f:
    |                f.write("x")
    |            if self.calls == 1:
    |                with open(self.options["path"], "w") as f:
    |                    f.write(str(os.getpid()))
    |            return iter(()), 17
    |        if (self.options["mode"] in ("block", "block_long") or
    |                self.options["mode"] == "block_in_later_poll" and self.calls == 2):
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
    |        if self.options["mode"] == "block_in_later_poll":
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
      val batchDelayNs = mode match {
        case "block_in_later_poll" => 1000000000L
        case "empty_sleep" | "block_long" => 60000000000L
        case "empty_default" => 10000000L
        case _ => 0L
      }
      val factory = new PythonRealTimePartitionReaderFactory(
        function, schema, if (mode == "block_in_later_poll") 2 else 1,
        batchDelayNs, function.envVars.asScala.toMap, None)
      (factory, PythonRealTimeInputPartition(0, pair))
    } finally driver.stop()
  }

  test("caught poll failures remain terminal on repeated reads and finalization") {
    val (factory, partition) = input("bad")
    val result = spark.sparkContext.parallelize(Seq(partition), 1).map { p =>
      val previousClock = LowLatencyClock.getClock
      LowLatencyClock.setClock(new ManualClock(0L))
      try {
        val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
        def failure(deadlineMs: Long): SparkException = {
          try {
            reader.readNext(deadlineMs)
            throw new IllegalStateException("Expected the source failure")
          } catch {
            case error: SparkException => error
          }
        }
        Utils.tryWithSafeFinally {
          val first = failure(1000L)
          val repeated = failure(1000L)
          val expired = failure(Long.MinValue)
          val finalization = try {
            reader.stopPolling()
            throw new IllegalStateException("Expected the source failure during finalization")
          } catch {
            case error: SparkException => error
          }
          Seq(first, repeated, expired, finalization).foreach { error =>
            assert(error.getCondition == "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR")
            assert(error.getMessage.contains("wrong type"))
            assert(error.getMessage.contains("Traceback"))
            assert(!error.getMessage.contains("EOF"))
          }
          (reader.completedOffset, first.getMessage)
        } {
          reader.close()
        }
      } finally LowLatencyClock.setClock(previousClock)
    }.collect().head
    assert(result._1.isEmpty)
    assert(result._2.contains("wrong type"))
    assert(result._2.contains("Traceback"))
    assert(!result._2.contains("EOF"))
  }

  test("connector close failure fails a successful task") {
    val (factory, partition) = input("close")
    val failure = intercept[SparkException] {
      spark.sparkContext.parallelize(Seq(partition), 1).map { p =>
        val previousClock = LowLatencyClock.getClock
        LowLatencyClock.setClock(new ManualClock(0L))
        try {
          val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
          Utils.tryWithSafeFinally {
            while (reader.readNext(1000L)) {}
          } {
            reader.close()
          }
        } finally LowLatencyClock.setClock(previousClock)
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
          val previousClock = LowLatencyClock.getClock
          LowLatencyClock.setClock(new ManualClock(0L))
          try {
            val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
            Utils.tryWithSafeFinally {
              while (reader.readNext(1000L)) {}
            } {
              reader.close()
            }
          } finally LowLatencyClock.setClock(previousClock)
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
            val previousClock = LowLatencyClock.getClock
            var reader: SupportsRealTimeBatchRead = null
            var wrapper: RealTimeBatchReaderWrap = null
            // Keep the clock installed until the wrapper's pre-completion finalization finishes.
            TaskContext.get().addTaskCompletionListener[Unit] { _ =>
              try {
                Utils.tryWithSafeFinally {
                  if (wrapper != null) wrapper.close()
                } {
                  if (reader != null) reader.close()
                }
              } finally LowLatencyClock.setClock(previousClock)
            }
            LowLatencyClock.setClock(new ManualClock(0L))
            reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
            val signaledReader = new SupportsRealTimeBatchRead {
              private var stopped = false
              override def partitionIndex: Int = reader.partitionIndex
              override def readNext(deadlineMs: Long): Boolean = {
                if (stopped) Files.writeString(new File(finalizing).toPath, "lookahead")
                reader.readNext(deadlineMs)
              }
              override def next(): Boolean = reader.next()
              override def get() = reader.get()
              override def hasPendingRecords: Boolean = reader.hasPendingRecords
              override def completedOffset = reader.completedOffset
              override def stopPolling(): Unit = {
                reader.stopPolling()
                stopped = true
              }
              override def close(): Unit = reader.close()
            }
            wrapper = new RealTimeBatchReaderWrap(signaledReader, 1000L, reports)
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
        assert(!job.isCompleted)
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

  Seq("block", "block_in_later_poll").foreach { mode =>
    test(s"task cancellation stops a Python process blocked inside poll - mode=$mode") {
      withTempDir { directory =>
        val marker = new File(directory, "pid")
        val (factory, partition) = input(mode, marker.getCanonicalPath)
        val sc = spark.sparkContext
        val group = s"cancel-python-real-time-poll-$mode"
        implicit val ec: ExecutionContext = ExecutionContext.global
        val job = Future {
          sc.setJobGroup(group, group, interruptOnCancel = true)
          try {
            sc.parallelize(Seq(partition), 1).map { p =>
              val previousClock = LowLatencyClock.getClock
              LowLatencyClock.setClock(new ManualClock(0L))
              try {
                val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
                Utils.tryWithSafeFinally {
                  val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
                  val wrapper = new RealTimeBatchReaderWrap(reader, 1000L, reports)
                  Utils.tryWithSafeFinally {
                    wrapper.next()
                  } {
                    wrapper.close()
                  }
                } {
                  reader.close()
                }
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

  private case class CancellationTiming(
      callsAtStart: Long,
      callsAfterOneSecond: Long,
      pollsInOneSecond: Int,
      cancelToExceptionMs: Long,
      cancelToExitMs: Long)

  /**
   * Starts one real-time read with a 120 second deadline, waits until `poll` writes the PID of
   * its Python worker, counts the polls during the next second, then cancels the job and
   * measures how long the job takes to fail and the worker to exit.
   */
  private def cancelRealTimeRead(mode: String): CancellationTiming = {
    var timing: CancellationTiming = null
    withTempDir { directory =>
      val marker = new File(directory, "pid")
      val calls = new File(directory, "pid.calls")
      val (factory, partition) = input(mode, marker.getCanonicalPath)
      val sc = spark.sparkContext
      val group = s"cancel-python-real-time-$mode"
      implicit val ec: ExecutionContext = ExecutionContext.global
      val job = Future {
        sc.setJobGroup(group, group, interruptOnCancel = true)
        try {
          sc.parallelize(Seq(partition), 1).map { p =>
            val reader = factory.createReader(p).asInstanceOf[SupportsRealTimeBatchRead]
            val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
            val wrapper = new RealTimeBatchReaderWrap(
              reader, LowLatencyClock.getTimeMillis() + 120000L, reports)
            try wrapper.next() finally wrapper.close()
          }.collect()
        } finally sc.clearJobGroup()
      }
      try {
        eventually(timeout(30.seconds)) { assert(marker.exists() && marker.length() > 0) }
        val file = scala.io.Source.fromFile(marker)
        val pid = try file.mkString.toLong finally file.close()
        val before = calls.length()
        Thread.sleep(1000)
        val after = calls.length()
        val pollsInOneSecond = (after - before).toInt
        assert(!job.isCompleted)
        val running = ProcessHandle.of(pid)
        assert(running.isPresent && running.get().isAlive)
        val cancelled = System.nanoTime()
        sc.cancelJobGroup(group)
        intercept[SparkException] { ThreadUtils.awaitResult(job, 30.seconds) }
        val failed = System.nanoTime()
        eventually(timeout(30.seconds), interval(10.milliseconds)) {
          val process = ProcessHandle.of(pid)
          assert(!process.isPresent || !process.get().isAlive)
        }
        val exited = System.nanoTime()
        timing = CancellationTiming(
          before,
          after,
          pollsInOneSecond,
          TimeUnit.NANOSECONDS.toMillis(failed - cancelled),
          TimeUnit.NANOSECONDS.toMillis(exited - cancelled))
      } finally {
        sc.cancelJobGroup(group)
      }
    }
    timing
  }

  test("task cancellation stops a Python worker that paces an empty poll - long delay") {
    // A source that returns no rows at once makes the worker sleep for the rest of a 60 second
    // window. Compare its cancellation with a worker blocked inside poll in the same window.
    val sleeping = cancelRealTimeRead("empty_sleep")
    val blocked = cancelRealTimeRead("block_long")
    info(s"empty poll: $sleeping; blocked poll: $blocked")
    // Each poll appends one byte to the counter file, so both readings must be the first poll.
    assert(sleeping.callsAtStart == 1 && sleeping.callsAfterOneSecond == 1,
      "The worker polled again instead of sleeping")
  }

  test("an empty source is polled about once per window with the default delay") {
    val timing = cancelRealTimeRead("empty_default")
    info(s"empty poll with the default delay: $timing")
    assert(timing.pollsInOneSecond > 0 && timing.pollsInOneSecond <= 200,
      s"${timing.pollsInOneSecond} polls in one second")
  }
}
