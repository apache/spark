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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.{SparkException, SparkFunSuite, TaskContext, TaskContextImpl}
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

  private class FiniteReader(clock: ManualClock, rows: Int = 3, trailerReads: Int = 1)
      extends SupportsRealTimeBatchRead {
    override val partitionIndex: Int = 0
    var calls = 0
    var gets = 0
    var offsetReads = 0
    var closes = 0
    var stopped = false
    val completions = ArrayBuffer.empty[Boolean]
    override def onBatchReadCompletion(successful: Boolean): Unit = completions += successful
    override def readNext(deadlineMs: Long): Boolean = {
      calls += 1
      clock.setTime(20)
      assert(calls <= rows + trailerReads, "An extra poll was admitted")
      if (deadlineMs == 0L) assert(stopped)
      calls <= rows
    }
    override def hasPendingRecords: Boolean = calls > 0 && calls < rows + trailerReads
    override def completedOffset: Option[PartitionOffset] = {
      offsetReads += 1
      if (calls == rows + trailerReads) Some(Position(rows)) else None
    }
    override def stopPolling(): Unit = { stopped = true }
    override def next(): Boolean = fail("Unexpected row-reader call")
    override def get(): InternalRow = {
      gets += 1
      InternalRow(calls)
    }
    override def close(): Unit = { closes += 1 }
  }

  private def assertUnread(error: Throwable): SparkException = {
    val seen = scala.collection.mutable.HashSet.empty[Throwable]
    def causes(t: Throwable): Seq[Throwable] = {
      if (!seen.add(t)) Seq.empty else Seq(t) ++
        Option(t.getCause).toSeq.flatMap(causes) ++ t.getSuppressed.toSeq.flatMap(causes)
    }
    val message = "Cannot complete real-time source partition 0 because its consumer left a " +
      "source row unread. The completed source offset will not be reported."
    val unread = causes(error).collectFirst {
      case e: SparkException
          if e.getCondition == "INTERNAL_ERROR" &&
            e.getMessageParameters.get("message") == message => e
    }
    assert(unread.nonEmpty, error.toString)
    checkError(
      exception = unread.get,
      condition = "INTERNAL_ERROR",
      sqlState = Some("XX000"),
      parameters = Map("message" -> message))
    unread.get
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
        override def completedOffset: Option[PartitionOffset] =
          if (calls == 4) Some(Position(3)) else None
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

  Seq(false, true).foreach { attemptRead =>
    test(s"an expired read or early close and retry do not report - read=$attemptRead") {
      withClock { clock =>
        clock.setTime(1000L)
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        var calls = 0
        val reader = new SupportsRealTimeBatchRead {
          override val partitionIndex: Int = 0
          override def readNext(deadlineMs: Long): Boolean = {
            calls += 1
            fail("An expired interval must not read")
          }
          override def hasPendingRecords: Boolean = false
          override def completedOffset: Option[PartitionOffset] = None
          override def stopPolling(): Unit = {}
          override def next(): Boolean = fail("Unexpected row-reader call")
          override def get(): InternalRow = fail("No admitted rows")
          override def close(): Unit = {}
        }
        val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
        try {
          if (attemptRead) assert(!wrapper.next()) else wrapper.close()
          assert(!wrapper.next())
          assert(calls == 0)
          assert(reports.value.isEmpty)
        } finally wrapper.close()
      }
    }
  }

  test("empty responses retry before deadline and report their completed offset") {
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
        override def completedOffset: Option[PartitionOffset] = Some(Position(17))
        override def next(): Boolean = fail("Unexpected row-reader call")
        override def get(): InternalRow = fail("Empty response")
        override def close(): Unit = {}
      }
      val wrapper = new RealTimeBatchReaderWrap(reader, 20, reports)
      assert(!wrapper.next())
      assert(calls == 2)
      wrapper.close()
      assert(reports.value.size() == 1)
      assert(reports.value.get(0).partitionOffset == Position(17))
    }
  }

  Seq("close", "complete", "failure", "cancel", "failure-during", "cancel-during", "footer-error")
    .foreach { outcome =>
    test(s"early consumer finalization - $outcome") {
      withClock { clock =>
        val context = TaskContext.get().asInstanceOf[TaskContextImpl]
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        val footer = new IllegalStateException("footer")
        val reader = new FiniteReader(clock) {
          override def readNext(deadlineMs: Long): Boolean = {
            val available = super.readNext(deadlineMs)
            if (calls == 2 && outcome == "cancel-during") context.markInterrupted("cancel")
            if (calls == 2 && outcome == "failure-during") {
              context.markTaskFailed(new IllegalStateException("sink"))
            }
            if (!available && outcome == "footer-error") throw footer
            available
          }
        }
        val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
        assert(wrapper.next())
        assert(wrapper.get().getInt(0) == 1)
        outcome match {
          case "failure" => context.markTaskFailed(new IllegalStateException("sink"))
          case "cancel" => context.markInterrupted("cancel")
          case "footer-error" =>
            (2 to 3).foreach { row =>
              assert(wrapper.next())
              assert(wrapper.get().getInt(0) == row)
            }
          case _ =>
        }
        outcome match {
          case "complete" =>
            val error = intercept[Exception] { context.markTaskCompleted(None) }
            assertUnread(error)
            assert(context.isFailed())
            assertUnread(intercept[SparkException](wrapper.close()))
            assert(reader.calls == 2)
          case "close" =>
            assertUnread(intercept[SparkException](wrapper.close()))
            assert(reader.calls == 2)
          case "footer-error" =>
            assert(intercept[IllegalStateException](wrapper.close()) eq footer)
            assert(reader.calls == 4)
          case _ =>
            wrapper.close()
            assert(reader.calls == (if (outcome.endsWith("during")) 2 else 1))
        }
        assert(reader.stopped == (!Set("failure", "cancel").contains(outcome)))
        assert(reader.closes == 1)
        assert(reader.offsetReads == 0)
        assert(reader.completions.nonEmpty && !reader.completions.last)
        assert(reports.value.isEmpty)
      }
    }
  }

  for (completion <- Seq(false, true); trailerReads <- Seq(1, 3)) {
    test(s"fully forwarded response completes its trailer - task=$completion tail=$trailerReads") {
      withClock { clock =>
        val reader = new FiniteReader(clock, trailerReads = trailerReads)
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
        (1 to 3).foreach { row =>
          assert(wrapper.next())
          assert(wrapper.get().getInt(0) == row)
        }
        assert(reader.hasPendingRecords)
        if (completion) TaskContext.get().asInstanceOf[TaskContextImpl].markTaskCompleted(None)
        wrapper.close()
        wrapper.close()
        assert(!wrapper.next())
        assert(reader.calls == 3 + trailerReads)
        assert(reader.gets == 3)
        assert(reader.closes == 1)
        assert(reader.offsetReads == 1)
        assert(reader.completions.toSeq == Seq(true))
        assert(reports.value.size() == 1)
        assert(reports.value.get(0).partitionOffset == Position(3))
      }
    }
  }

  Seq("close", "complete", "next").foreach { action =>
    test(s"a prepared row cannot be forgotten - $action") {
      withClock { clock =>
        val reader = new FiniteReader(clock, rows = 1) {
          override def hasPendingRecords: Boolean = false
          override def completedOffset: Option[PartitionOffset] = {
            offsetReads += 1
            Some(Position(1))
          }
        }
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
        assert(wrapper.next())
        val error = intercept[Exception] {
          action match {
            case "close" => wrapper.close()
            case "complete" =>
              TaskContext.get().asInstanceOf[TaskContextImpl].markTaskCompleted(None)
            case "next" => wrapper.next()
          }
        }
        val unread = assertUnread(error)
        assert(intercept[SparkException](wrapper.close()) eq unread)
        assert(reader.calls == 1)
        assert(reader.gets == 0)
        assert(reader.offsetReads == 0)
        assert(reader.closes == 1)
        assert(reader.completions.nonEmpty && !reader.completions.last)
        assert(reports.value.isEmpty)
      }
    }
  }

  Seq("unread", "footer", "get", "read", "stop").foreach { mode =>
    test(s"the first failure survives repeated calls and a close failure - $mode") {
      withClock { clock =>
        val source = new IllegalStateException(mode)
        val cleanup = new IllegalStateException("close")
        val reader = new FiniteReader(clock) {
          override def readNext(deadlineMs: Long): Boolean = {
            val available = super.readNext(deadlineMs)
            if ((mode == "read" && calls == 2) || (mode == "footer" && !available)) throw source
            available
          }
          override def get(): InternalRow = {
            if (mode == "get") throw source
            super.get()
          }
          override def stopPolling(): Unit = {
            super.stopPolling()
            if (mode == "stop") throw source
          }
          override def close(): Unit = {
            super.close()
            throw cleanup
          }
        }
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
        assert(wrapper.next())
        if (mode == "get") {
          assert(intercept[IllegalStateException](wrapper.get()) eq source)
        } else if (mode != "stop") {
          wrapper.get()
          if (mode == "footer") {
            (2 to 3).foreach { _ =>
              assert(wrapper.next())
              wrapper.get()
            }
          }
        }
        val first = intercept[Exception](wrapper.close())
        if (mode == "unread") assertUnread(first) else assert(first eq source)
        val readsBeforeRetry = reader.calls
        Seq[() => Any](() => wrapper.next(), () => wrapper.get(), () => wrapper.close(),
          () => wrapper.close()).foreach { retry =>
          assert(intercept[Exception](retry()) eq first)
        }
        assert(first.getSuppressed.toSeq == Seq(cleanup))
        assert(reader.calls == readsBeforeRetry)
        assert(reader.closes == 1)
        assert(reader.offsetReads == 0)
        assert(reader.completions.nonEmpty && !reader.completions.last)
        assert(reports.value.isEmpty)
      }
    }
  }

  Seq(false, true).foreach { interrupted =>
    test(s"a task state change while stopping skips completion inspection - cancel=$interrupted") {
      withClock { clock =>
        val context = TaskContext.get().asInstanceOf[TaskContextImpl]
        val reader = new FiniteReader(clock) {
          override def stopPolling(): Unit = {
            super.stopPolling()
            if (interrupted) context.markInterrupted("cancel")
            else context.markTaskFailed(new IllegalStateException("sink"))
          }
        }
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
        assert(wrapper.next())
        wrapper.close()
        assert(reader.calls == 1)
        assert(reader.gets == 0)
        assert(reader.offsetReads == 0)
        assert(reader.completions.nonEmpty && !reader.completions.last)
        assert(reports.value.isEmpty)
      }
    }
  }

  Seq(false, true).foreach { interrupted =>
    test(s"a task state change during offset access prevents reporting - cancel=$interrupted") {
      withClock { clock =>
        val context = TaskContext.get().asInstanceOf[TaskContextImpl]
        val reader = new FiniteReader(clock) {
          override def completedOffset: Option[PartitionOffset] = {
            val offset = super.completedOffset
            if (interrupted) context.markInterrupted("cancel")
            else context.markTaskFailed(new IllegalStateException("sink"))
            offset
          }
        }
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
        while (wrapper.next()) wrapper.get()
        wrapper.close()
        assert(reader.calls == 4)
        assert(reader.closes == 1)
        assert(reader.completions.nonEmpty && !reader.completions.last)
        assert(reports.value.isEmpty)
      }
    }
  }

  test("a close failure stays terminal after a completed response") {
    withClock { clock =>
      val cleanup = new IllegalStateException("close")
      val reader = new FiniteReader(clock) {
        override def close(): Unit = { super.close(); throw cleanup }
      }
      val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
      val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
      while (wrapper.next()) wrapper.get()
      assert(reports.value.size() == 1)
      assert(intercept[IllegalStateException](wrapper.close()) eq cleanup)
      assert(intercept[IllegalStateException](wrapper.next()) eq cleanup)
      assert(intercept[IllegalStateException](wrapper.close()) eq cleanup)
      assert(reader.closes == 1)
      assert(cleanup.getSuppressed.isEmpty)
      assert(reader.completions.toSeq == Seq(true, false))
    }
  }


  test("finite consumption attestation follows offset reporting and a later get can veto it") {
    withClock { clock =>
      val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
      val failure = new IllegalStateException("late get")
      var completed = false
      val reader = new FiniteReader(clock) {
        override def onBatchReadCompletion(successful: Boolean): Unit = {
          if (successful) {
            assert(reports.value.size() == 1)
            completed = true
          }
          super.onBatchReadCompletion(successful)
        }
        override def get(): InternalRow = {
          if (completed) throw failure
          super.get()
        }
      }
      val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
      while (wrapper.next()) wrapper.get()
      assert(reader.completions.toSeq == Seq(true))
      assert(intercept[IllegalStateException](wrapper.get()) eq failure)
      assert(!reader.completions.last, "Failure callback must deliver false before cleanup")
      assert(intercept[IllegalStateException](wrapper.close()) eq failure)
      assert(!reader.completions.last)
    }
  }

  Seq(false, true).foreach { interrupted =>
    test(s"a task state change after finite completion vetoes reuse - cancel=$interrupted") {
      withClock { clock =>
        val reader = new FiniteReader(clock)
        val reports = new CollectionAccumulator[PartitionOffsetWithIndex]
        val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
        while (wrapper.next()) wrapper.get()
        assert(reader.completions.toSeq == Seq(true))
        val context = TaskContext.get().asInstanceOf[TaskContextImpl]
        if (interrupted) context.markInterrupted("cancel after finish")
        else context.markTaskFailed(new IllegalStateException("failure after finish"))
        wrapper.close()
        assert(reader.completions.toSeq == Seq(true, false))
      }
    }
  }

  test("an offset reporting failure vetoes finite consumption") {
    withClock { clock =>
      val failure = new IllegalStateException("report offset")
      val reports = new CollectionAccumulator[PartitionOffsetWithIndex] {
        override def add(value: PartitionOffsetWithIndex): Unit = throw failure
      }
      val reader = new FiniteReader(clock)
      val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
      (1 to 3).foreach { _ => assert(wrapper.next()); wrapper.get() }
      assert(intercept[IllegalStateException](wrapper.next()) eq failure)
      assert(intercept[IllegalStateException](wrapper.close()) eq failure)
      assert(!reader.completions.contains(true))
      assert(reader.completions.nonEmpty && !reader.completions.last)
    }
  }

  test("coalescing configuration preserves submillisecond precision and rejects invalid values") {
    val conf = new SQLConf
    val entry = SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY
    conf.setConfString(entry.key, "500us")
    assert(conf.getConf(entry) == 500000L)
    conf.setConfString(entry.key, "0")
    assert(conf.getConf(entry) == 0L)
    intercept[IllegalArgumentException](conf.setConfString(entry.key, "-1"))
    intercept[IllegalArgumentException](conf.setConfString(entry.key, "9223372036854775807d"))
  }
}
