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

package org.apache.spark.sql.execution.datasources.v2

import org.apache.spark.{SparkFunSuite, TaskContext, TaskContextImpl}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.streaming.PartitionOffset
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.PartitionOffsetWithIndex
import org.apache.spark.util.{CollectionAccumulator, ManualClock}

class RealTimeBatchReaderSuite extends SparkFunSuite {
  private case class Position(value: Int) extends PartitionOffset

  private def withClock(f: ManualClock => Unit): Unit = {
    val previous = LowLatencyClock.getClock
    val clock = new ManualClock(0)
    LowLatencyClock.setClock(clock)
    try TaskContext.withTaskContext(TaskContext.empty()) { f(clock) }
    finally LowLatencyClock.setClock(previous)
  }

  test("finish an admitted response past the deadline without admitting another") {
    withClock { clock =>
      val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
      val reader = new SupportsRealTimeBatchRead {
        override val partitionIndex: Int = 0
        var calls = 0
        override def readNext(timeoutMs: Long): Boolean = {
          calls += 1
          require(calls <= 4)
          clock.setTime(1000)
          calls <= 3
        }
        override def stopPolling(): Unit = {}
        override def hasPendingRecords: Boolean = calls > 0 && calls < 4
        override def completedOffset: PartitionOffset = Position(if (calls == 4) 3 else 0)
        override def next(): Boolean = fail("The row-reader API was invoked")
        override def get(): InternalRow = InternalRow(calls)
        override def close(): Unit = {}
      }
      val wrapper = new RealTimeBatchReaderWrap(reader, 1000, reports)
      val rows = Iterator.continually(wrapper.next()).takeWhile(identity)
        .map(_ => wrapper.get().getInt(0)).toVector
      assert(rows == Vector(1, 2, 3))
      assert(reports.value.size() == 1)
      assert(reports.value.get(0).partitionOffset == Position(3))
      assert(!wrapper.next())
      assert(reports.value.size() == 1)
      wrapper.close()
    }
  }

  test("empty responses retry before deadline and an expired scan reports its start") {
    withClock { clock =>
      val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
      var calls = 0
      val reader = new SupportsRealTimeBatchRead {
        override val partitionIndex: Int = 0
        override def readNext(timeoutMs: Long): Boolean = {
          calls += 1
          clock.advance(10)
          false
        }
        override def stopPolling(): Unit = {}
        override def hasPendingRecords: Boolean = false
        override def completedOffset: PartitionOffset = Position(17)
        override def next(): Boolean = fail("Unexpected row-reader call")
        override def get(): InternalRow = fail("Empty response")
        override def close(): Unit = {}
      }
      val wrapper = new RealTimeBatchReaderWrap(reader, 20, reports)
      assert(!wrapper.next())
      assert(calls == 2)
      wrapper.close()
      val expired = new RealTimeBatchReaderWrap(reader, 20, reports)
      assert(!expired.next())
      assert(calls == 2)
      assert(reports.value.get(1).partitionOffset == Position(17))
      expired.close()
    }
  }

  Seq("close", "complete", "failure", "cancel", "failure-during", "cancel-during", "footer-error")
    .foreach { outcome =>
    test(s"early consumer finalization - $outcome") {
      withClock { _ =>
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        var calls = 0
        var closed = false
        var stopped = false
        val reader = new SupportsRealTimeBatchRead {
          override val partitionIndex: Int = 0
          override def readNext(deadlineMs: Long): Boolean = {
            calls += 1
            if (calls > 1) {
              assert(stopped)
              assert(deadlineMs == 0L)
            }
            if (calls == 2 && outcome == "cancel-during") {
              TaskContext.get().asInstanceOf[TaskContextImpl].markInterrupted("cancel")
            }
            if (calls == 2 && outcome == "failure-during") {
              TaskContext.get().asInstanceOf[TaskContextImpl]
                .markTaskFailed(new IllegalStateException("sink"))
            }
            if (calls == 4 && outcome == "footer-error") throw new IllegalStateException("footer")
            calls <= 3
          }
          override def stopPolling(): Unit = { stopped = true }
          override def hasPendingRecords: Boolean = calls > 0 && calls < 4
          override def completedOffset: PartitionOffset = Position(if (calls == 4) 3 else 0)
          override def next(): Boolean = fail("Unexpected row-reader call")
          override def get(): InternalRow = InternalRow(calls)
          override def close(): Unit = { closed = true }
        }
        val context = TaskContext.get().asInstanceOf[TaskContextImpl]
        context.addTaskCompletionListener[Unit] { _ =>
          if (outcome == "complete") assert(reports.value.size() == 1)
        }
        val wrapper = new RealTimeBatchReaderWrap(reader, 20, reports)
        assert(wrapper.next())
        outcome match {
          case "failure" => context.markTaskFailed(new IllegalStateException("sink"))
          case "cancel" => context.markInterrupted("cancel")
          case "complete" => context.markTaskCompleted(None)
          case _ =>
        }
        if (outcome == "footer-error") {
          intercept[IllegalStateException](wrapper.close())
          assert(reports.value.isEmpty)
        } else {
          wrapper.close()
          if (outcome.startsWith("failure") || outcome.startsWith("cancel")) {
            assert(calls == (if (outcome.endsWith("during")) 2 else 1))
            assert(reader.completedOffset == Position(0))
            assert(reports.value.isEmpty)
          } else {
            assert(calls == 4)
            assert(reports.value.get(0).partitionOffset == Position(3))
            wrapper.close()
            assert(reports.value.size() == 1)
          }
        }
        assert(closed)
      }
    }
  }

  test("unread partitions retain planned starts and invalid reports are rejected") {
    def report(index: Int, position: Int): PartitionOffsetWithIndex =
      PartitionOffsetWithIndex(index, Position(position))
    assert(RealTimeStreamScanExec.completeBatchReports(Seq.empty, Seq.empty).isEmpty)
    val starts = Seq(Position(10), Position(20))
    assert(RealTimeStreamScanExec.completeBatchReports(starts, Seq.empty).map(_.partitionOffset) ==
      starts)
    assert(RealTimeStreamScanExec.completeBatchReports(starts, Seq(report(1, 25)))
      .map(_.partitionOffset) == Seq(Position(10), Position(25)))
    val explicitNull = RealTimeStreamScanExec.completeBatchReports(
      starts, Seq(PartitionOffsetWithIndex(0, null)))
    assert(explicitNull.head.partitionOffset == null)
    Seq(Seq(report(0, 11), report(0, 12)), Seq(report(2, 30)), Seq(report(-1, 0)))
      .foreach { reports =>
        intercept[IllegalArgumentException] {
          RealTimeStreamScanExec.completeBatchReports(starts, reports)
        }
      }
  }

  test("coalescing configuration preserves submillisecond precision and rejects invalid values") {
    val conf = new SQLConf
    val entry = SQLConf.PYTHON_SOURCE_MAX_BATCH_DELAY
    assert(conf.getConf(entry) == 10000000L)
    conf.setConfString(entry.key, "500us")
    assert(conf.getConf(entry) == 500000L)
    conf.setConfString(entry.key, "0")
    assert(conf.getConf(entry) == 0L)
    intercept[IllegalArgumentException](conf.setConfString(entry.key, "-1"))
    intercept[IllegalArgumentException](conf.setConfString(entry.key, "9223372036854775807d"))
  }
}
