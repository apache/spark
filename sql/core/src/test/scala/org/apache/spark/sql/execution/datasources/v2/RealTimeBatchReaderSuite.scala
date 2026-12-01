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

import org.apache.spark.{SparkFunSuite, TaskContext}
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

  test("early consumer close fails and never publishes pending progress") {
    withClock { _ =>
      val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
      var closed = false
      val reader = new SupportsRealTimeBatchRead {
        override val partitionIndex: Int = 0
        override def readNext(timeoutMs: Long): Boolean = true
        override def hasPendingRecords: Boolean = true
        override def completedOffset: PartitionOffset = Position(0)
        override def next(): Boolean = fail("Unexpected row-reader call")
        override def get(): InternalRow = InternalRow(1)
        override def close(): Unit = { closed = true }
      }
      val wrapper = new RealTimeBatchReaderWrap(reader, 20, reports)
      assert(wrapper.next())
      intercept[IllegalArgumentException](wrapper.close())
      assert(closed)
      assert(reports.value.isEmpty)
    }
  }

  test("reports match the complete planned partition set including an empty plan") {
    def report(index: Int): PartitionOffsetWithIndex =
      PartitionOffsetWithIndex(index, Position(index))
    RealTimeStreamScanExec.validateBatchReports(0, Seq.empty)
    RealTimeStreamScanExec.validateBatchReports(2, Seq(report(1), report(0)))
    Seq(Seq(report(0)), Seq(report(0), report(0)), Seq(report(0), report(2)))
      .foreach { reports =>
        intercept[IllegalArgumentException] {
          RealTimeStreamScanExec.validateBatchReports(2, reports)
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
