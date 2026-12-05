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

import java.io.File
import java.util.concurrent.{CompletionException, CountDownLatch, ExecutionException, TimeUnit}

import org.scalatest.BeforeAndAfter
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import org.apache.spark.{SparkException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.sql.{Encoder, SparkSession}
import org.apache.spark.sql.connector.read.streaming.{Offset => OffsetV2, ReadLimit}
import org.apache.spark.sql.execution.streaming.runtime.{AsyncProgressTrackingMicroBatchExecution, StreamExecution}
import org.apache.spark.sql.execution.streaming.runtime.AsyncProgressTrackingMicroBatchExecution.{ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_MS, ASYNC_PROGRESS_TRACKING_ENABLED}
import org.apache.spark.sql.execution.streaming.runtime.MicroBatchExecution
import org.apache.spark.sql.execution.streaming.sources.ContinuousMemorySink
import org.apache.spark.sql.execution.streaming.sources.LowLatencyMemoryStream
import org.apache.spark.sql.execution.streaming.sources.MemorySink
import org.apache.spark.sql.execution.streaming.state.{FailureInjectionCheckpointFileManager, FailureInjectionFileSystem}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{OutputMode, StreamRealTimeModeManualClockSuiteBase}
import org.apache.spark.util.{SparkErrorUtils, Utils}


private class UnsupportedSink extends MemorySink {
  override def name(): String = "UnsupportedSink"
}

private class CategorizedExecutionException(cause: Throwable)
  extends ExecutionException("categorized execution failure", cause) with SparkThrowable {

  override def getCondition: String = "TEST_ERROR_CLASS"
}

private class BlockingLatestOffsetMemoryStream(
    sparkSession: SparkSession,
    latestOffsetEntered: CountDownLatch,
    releaseLatestOffset: CountDownLatch)(
    implicit encoder: Encoder[Int])
  extends LowLatencyMemoryStream[Int](Int.MaxValue, sparkSession) {

  override def latestOffset(startOffset: OffsetV2, limit: ReadLimit): OffsetV2 = {
    latestOffsetEntered.countDown()
    releaseLatestOffset.await()
    super.latestOffset(startOffset, limit)
  }
}

class AsyncProgressTrackingRealTimeModeSuite
  extends StreamRealTimeModeManualClockSuiteBase with BeforeAndAfter with Matchers {

  import testImplicits._

  after {
    sqlContext.streams.active.foreach(_.stop())
  }

  def waitPendingOffsetWrites(streamExecution: StreamExecution): Unit = {
    assert(streamExecution.isInstanceOf[AsyncProgressTrackingMicroBatchExecution])
    eventually(timeout(Span(60, Seconds))) {
      streamExecution
        .asInstanceOf[AsyncProgressTrackingMicroBatchExecution]
        .areWritesPendingOrInProgress() should be(false)
    }
  }

  def getListOfFiles(dir: String): List[File] = {
    val d = new File(dir)
    if (d.exists && d.isDirectory) {
      d.listFiles.filter(_.isFile).toList
    } else {
      List[File]()
    }
  }

  def getBatchIdsSortedFromLog(logPath: String): List[Int] = {
    getListOfFiles(logPath)
      .filter(file => !file.isHidden)
      .map(file => file.getName.toInt)
      .sorted
  }

  test("async progress tracking happy path") {
    val checkpointLocation = Utils.createTempDir(namePrefix = "streaming.metadata").getCanonicalPath
    val inputData = LowLatencyMemoryStream[Int]
    val df = inputData.toDF()

    testStream(
      df,
      outputMode = OutputMode.Update(),
      sink = new ContinuousMemorySink(),
      extraOptions = Map(
        ASYNC_PROGRESS_TRACKING_ENABLED -> "true",
        ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_MS -> "0"
      ))(
      StartStream(checkpointLocation = checkpointLocation),
      AddData(inputData, 0 until 10: _*),
      CheckAnswerWithTimeout(60000, 0 until 10: _*),
      advanceRealTimeClock,
      AddData(inputData, 10 until 20: _*),
      CheckAnswerWithTimeout(60000, 0 until 20: _*),
      advanceRealTimeClock,
      AddData(inputData, 20 until 30: _*),
      CheckAnswerWithTimeout(60000, 0 until 30: _*),
      advanceRealTimeClock,
      WaitUntilBatchProcessed(2),
      Execute { query =>
        waitPendingOffsetWrites(query)
        getBatchIdsSortedFromLog(checkpointLocation + "/offsets") should
          equal(Array(0, 1, 2))
        getBatchIdsSortedFromLog(checkpointLocation + "/commits") should
          equal(Array(0, 1, 2))
      }
    )
  }

  test("async progress tracking enabled by default in RTM for stateless queries") {
    val inputData = LowLatencyMemoryStream[Int]
    val df = inputData.toDF()
    testStream(df, outputMode = OutputMode.Update)(
      AssertOnQuery(_.getClass == classOf[AsyncProgressTrackingMicroBatchExecution]))
  }

  test("user setting for APT takes precedence over default behavior") {
    // We respect the user setting even if the query is APT-compatible
    {
      val inputData = LowLatencyMemoryStream[Int]
      val df = inputData.toDF()
      testStream(
        df,
        outputMode = OutputMode.Update,
        extraOptions = Map(ASYNC_PROGRESS_TRACKING_ENABLED -> "false"))(
        AssertOnQuery(_.getClass == classOf[MicroBatchExecution]))
    }

    {
      val inputData = LowLatencyMemoryStream[Int]
      val df = inputData.toDF()
      testStream(
        df,
        outputMode = OutputMode.Update,
        extraOptions = Map(ASYNC_PROGRESS_TRACKING_ENABLED -> "true"))(
        AssertOnQuery(_.getClass == classOf[AsyncProgressTrackingMicroBatchExecution]))
    }

    // Even if it would lead to an error
    {
      val inputData = LowLatencyMemoryStream[Int]
      val df = inputData.toDF()
      val e = intercept[IllegalArgumentException] {
        testStream(
          df,
          outputMode = OutputMode.Update,
          sink = new UnsupportedSink(),
          extraOptions = Map(ASYNC_PROGRESS_TRACKING_ENABLED -> "true"))()
      }
      assert(e.getMessage.contains("does not support async progress tracking"))
    }
  }

  test("we do not enable APT in RTM by default when the logical plan is stateful") {
    val inputData = LowLatencyMemoryStream[Int]
    val df = inputData.toDF().groupBy("value").count()
    testStream(df, outputMode = OutputMode.Update)(
      AssertOnQuery(_.getClass != classOf[AsyncProgressTrackingMicroBatchExecution]))
  }

  test("async progress tracking recovery") {
    val checkpointLocation = Utils.createTempDir(namePrefix = "streaming.metadata").getCanonicalPath
    val inputData = LowLatencyMemoryStream[Int]
    val df = inputData.toDF()
    val sink = new ContinuousMemorySink()

    testStream(df, outputMode = OutputMode.Update(), sink = sink, extraOptions = Map(
      ASYNC_PROGRESS_TRACKING_ENABLED -> "true",
      ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_MS -> "0"
    ))(
      StartStream(checkpointLocation = checkpointLocation),
      AddData(inputData, 0 until 10: _*),
      CheckAnswerWithTimeout(60000, 0 until 10: _*),
      advanceRealTimeClock,
      AddData(inputData, 10 until 20: _*),
      CheckAnswerWithTimeout(60000, 0 until 20: _*),
      advanceRealTimeClock,
      WaitUntilBatchProcessed(1),
      StopStream, // Should automatically wait for pending writes.
      Execute { _ =>
        sink.clear()
        getBatchIdsSortedFromLog(checkpointLocation + "/offsets") should
          equal(Array(0, 1))
        getBatchIdsSortedFromLog(checkpointLocation + "/commits") should
          equal(Array(0, 1))
      },
      // Restart the query.
      StartStream(checkpointLocation = checkpointLocation),
      AddData(inputData, 100),
      CheckAnswerWithTimeout(60000, 100) // Should not reprocess old data.
    )
  }

  test("restart a sync-checkpoint RTM query with async progress tracking on by default") {
    // Enabling APT by default for stateless RTM means an existing query that previously ran on
    // the synchronous MicroBatchExecution will silently switch to
    // AsyncProgressTrackingMicroBatchExecution on its next restart. This verifies the async engine
    // can resume from a checkpoint written by the sync engine, and the reverse direction, without
    // reprocessing or skipping data. A fresh sink is used per run so each assertion sees only that
    // run's output.
    val checkpointLocation = Utils.createTempDir(namePrefix = "streaming.metadata").getCanonicalPath
    val inputData = LowLatencyMemoryStream[Int]
    val df = inputData.toDF()

    // Run 1: force the synchronous engine by disabling APT explicitly.
    testStream(df, outputMode = OutputMode.Update(), sink = new ContinuousMemorySink(),
      extraOptions = Map(ASYNC_PROGRESS_TRACKING_ENABLED -> "false"))(
      StartStream(checkpointLocation = checkpointLocation),
      AssertOnQuery(_.getClass == classOf[MicroBatchExecution]),
      AddData(inputData, 0 until 10: _*),
      CheckAnswerWithTimeout(60000, 0 until 10: _*),
      advanceRealTimeClock,
      WaitUntilBatchProcessed(0),
      StopStream
    )

    // Run 2: same checkpoint, default settings -> APT is now enabled. Must resume, not replay.
    testStream(df, outputMode = OutputMode.Update(), sink = new ContinuousMemorySink())(
      StartStream(checkpointLocation = checkpointLocation),
      AssertOnQuery(_.getClass == classOf[AsyncProgressTrackingMicroBatchExecution]),
      AddData(inputData, 10 until 20: _*),
      CheckAnswerWithTimeout(60000, 10 until 20: _*), // Only new data; 0..9 must not reprocess.
      advanceRealTimeClock,
      WaitUntilBatchProcessed(1),
      StopStream
    )

    // Run 3: restart again with APT explicitly disabled to confirm the reverse direction
    // (APT-written checkpoint resumed by the sync engine) also resumes cleanly.
    testStream(df, outputMode = OutputMode.Update(), sink = new ContinuousMemorySink(),
      extraOptions = Map(ASYNC_PROGRESS_TRACKING_ENABLED -> "false"))(
      StartStream(checkpointLocation = checkpointLocation),
      AssertOnQuery(_.getClass == classOf[MicroBatchExecution]),
      AddData(inputData, 20 until 30: _*),
      CheckAnswerWithTimeout(60000, 20 until 30: _*), // Only new data; nothing reprocessed.
      advanceRealTimeClock,
      StopStream
    )
  }

  test("current batch wait for the previous batch to commit") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key ->
        classOf[FailureInjectionCheckpointFileManager].getName) {
      withTempDir { checkpointDir =>
        val injectionState = FailureInjectionFileSystem.registerTempPath(checkpointDir.getPath)
        try {
          val inputData = LowLatencyMemoryStream[Int]
          val df = inputData.toDF()

          // This regex will delay the createAtomic() of commit file for batch 1.
          injectionState.delayCreateAtomicRegex = Seq(".*/commits/1")

          testStream(df, outputMode = OutputMode.Update(), sink = new ContinuousMemorySink(),
            extraOptions = Map(
              ASYNC_PROGRESS_TRACKING_ENABLED -> "true",
              ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_MS -> "0"
            ))(
            StartStream(checkpointLocation = checkpointDir.getAbsolutePath),

            // Batch 0 - should complete normally.
            AddData(inputData, 0 until 10: _*),
            CheckAnswerWithTimeout(60000, 0 until 10: _*),
            advanceRealTimeClock,
            WaitUntilBatchProcessed(0),

            // Batch 1 - the commit will be delayed!
            AddData(inputData, 10 until 20: _*),
            CheckAnswerWithTimeout(60000, 0 until 20: _*),
            advanceRealTimeClock,
            WaitUntilBatchProcessed(1),

            // Batch 2 - should wait for batch 1's commit to complete.
            AddData(inputData, 20 until 30: _*),
            CheckAnswerWithTimeout(60000, 0 until 30: _*),
            advanceRealTimeClock,
            // At this point batch 2 should be blocked waiting for batch 1's commit.

            // Verify that batch 2 is waiting.
            Execute { query =>
              Thread.sleep(2000) // wait a bit to ensure batch 2 is blocked
              query.lastProgress.batchId should be(1) // still at batch 1
            },

            // Signal the delayed streams to allow batch 1's commit to finish, and unblock batch 2.
            Execute { q =>
              FailureInjectionFileSystem.createAtomicDelaySemaphore.release()
              // Clear the regex so subsequent batches aren't delayed.
              injectionState.delayCreateAtomicRegex = Seq.empty
            },
            WaitUntilBatchProcessed(2),
            Execute { query =>
              waitPendingOffsetWrites(query)
              getBatchIdsSortedFromLog(checkpointDir.getAbsolutePath + "/offsets") should
                equal(Array(0, 1, 2))
              getBatchIdsSortedFromLog(checkpointDir.getAbsolutePath + "/commits") should
                equal(Array(0, 1, 2))
            },
            StopStream
          )
        } finally {
          FailureInjectionFileSystem.removePathFromTempToInjectionState(checkpointDir.getPath)
        }
      }
    }
  }

  // Inject a close() failure on the batch-1 write of the given log ("commits" or "offsets") and
  // assert the stream fails fast with the matching categorized log-write-failure error, preserving
  // the original IOException as the cause. Covers both the commit-log and offset-log async write
  // failure paths in RTM.
  private def testAsyncLogWriteFailure(logType: String, expectedErrorClass: String): Unit = {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key ->
        classOf[FailureInjectionCheckpointFileManager].getName) {
      withTempDir { checkpointDir =>
        val injectionState = FailureInjectionFileSystem.registerTempPath(checkpointDir.getPath)
        try {
          val inputData = LowLatencyMemoryStream[Int]
          val df = inputData.toDF()

          // This regex will make the close() of the batch-1 log file for `logType` throw error.
          injectionState.createAtomicDelayCloseRegex = Seq(s".*/$logType/1")

          testStream(df, outputMode = OutputMode.Update(), sink = new ContinuousMemorySink(),
            extraOptions = Map(
              ASYNC_PROGRESS_TRACKING_ENABLED -> "true",
              ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_MS -> "0"
            ))(
            StartStream(checkpointLocation = checkpointDir.getAbsolutePath),

            // Batch 0 - should complete normally.
            AddData(inputData, 0 until 10: _*),
            CheckAnswerWithTimeout(60000, 0 until 10: _*),
            advanceRealTimeClock,
            WaitUntilBatchProcessed(0),

            // Batch 1 - The close() will throw IOException, and the stream should fail fast.
            AddData(inputData, 10 until 20: _*),
            CheckAnswerWithTimeout(60000, 0 until 20: _*),
            advanceRealTimeClock,
            ExpectFailure[SparkRuntimeException](
              assertFailure = e => {
                val asyncFailure = e.asInstanceOf[SparkRuntimeException]
                assert(asyncFailure.getCondition === "STREAMING_ASYNC_OPERATION_FAILED")
                val sparkEx = asyncFailure.getCause.asInstanceOf[SparkException]
                checkError(
                  sparkEx,
                  expectedErrorClass,
                  parameters = Map("batchId" -> "1", "checkpointLocation" -> ".*"),
                  matchPVals = true)
                // The original IOException must be preserved as the root cause.
                assert(sparkEx.getCause.isInstanceOf[java.io.IOException])
                assert(sparkEx.getCause.getMessage === "Fake File Stream Close Failure")
              })
          )
        } finally {
          FailureInjectionFileSystem.removePathFromTempToInjectionState(checkpointDir.getPath)
        }
      }
    }
  }

  private def testInjectedAsyncFailure(
      asyncWriteError: Throwable,
      retainedError: Option[Throwable] = None,
      batchId: Long = 7L)(
      assertFailure: SparkRuntimeException => Unit): Unit = {
    withTempDir { checkpointDir =>
      val latestOffsetEntered = new CountDownLatch(1)
      val releaseLatestOffset = new CountDownLatch(1)
      val inputData = new BlockingLatestOffsetMemoryStream(
        spark, latestOffsetEntered, releaseLatestOffset)

      testStream(
        inputData.toDF(),
        outputMode = OutputMode.Update(),
        sink = new ContinuousMemorySink(),
        extraOptions = Map(
          ASYNC_PROGRESS_TRACKING_ENABLED -> "true",
          ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_MS -> "0"))(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
        Execute { query =>
          try {
            assert(latestOffsetEntered.await(60, TimeUnit.SECONDS))
            val execution = query.asInstanceOf[AsyncProgressTrackingMicroBatchExecution]
            retainedError.foreach(execution.errorNotifier.markError)
            execution.handleAsyncLogWriteError(
              asyncWriteError, batchId, StreamingErrors.offsetLogWriteFailure)
          } finally {
            releaseLatestOffset.countDown()
          }
        },
        ExpectFailure[SparkRuntimeException] { error =>
          assertFailure(error.asInstanceOf[SparkRuntimeException])
        })
    }
  }

  private def testRetainedAndInterruptingErrors(
      retainedError: Throwable,
      writeError: Throwable,
      expectedSuppressedErrors: Seq[Throwable]): Unit = {
    testInjectedAsyncFailure(writeError, retainedError = Some(retainedError)) { failure =>
      assert(failure.getCondition === "STREAMING_ASYNC_OPERATION_FAILED")
      val categorized = failure.getCause.asInstanceOf[SparkException]
      checkError(
        categorized,
        StreamingErrors.OFFSET_LOG_WRITE_FAILURE,
        parameters = Map("batchId" -> "7", "checkpointLocation" -> ".*"),
        matchPVals = true)
      assert(categorized.getCause eq writeError)
      assert(failure.getSuppressed.toSeq === expectedSuppressedErrors)
      assert(retainedError.getSuppressed.isEmpty)
      assert(!SparkErrorUtils.stackTraceToString(failure).contains("CIRCULAR REFERENCE"))
    }
  }

  private def testWrappedCategorizedFailure(
      wrap: Throwable => Throwable,
      preserveWrapper: Boolean = false): Unit = {
    val categorizedError = StreamingErrors.offsetLogWriteFailure(
      batchId = 1L,
      checkpointLocation = "/checkpoint",
      cause = new java.io.IOException("checkpoint authorization failure"))
    val asyncWriteError = wrap(categorizedError)
    val expectedCause = if (preserveWrapper) asyncWriteError else categorizedError

    testInjectedAsyncFailure(asyncWriteError, batchId = 1L) { failure =>
      assert(failure.getCondition === "STREAMING_ASYNC_OPERATION_FAILED")
      assert(failure.getCause eq expectedCause)
    }
  }

  test("throw exceptions immediately on commit log write failure") {
    testAsyncLogWriteFailure("commits", StreamingErrors.COMMIT_LOG_WRITE_FAILURE)
  }

  test("throw exceptions immediately on offset log write failure") {
    testAsyncLogWriteFailure("offsets", StreamingErrors.OFFSET_LOG_WRITE_FAILURE)
  }

  test("report the async error that interrupted RTM instead of an earlier retained error") {
    val retainedError = new java.io.IOException("earlier async purge failure")
    testRetainedAndInterruptingErrors(
      retainedError = retainedError,
      writeError = new java.io.IOException("current offset write failure"),
      expectedSuppressedErrors = Seq(retainedError))
  }

  test("wrap a non-fatal notifier error observed before the RTM interruption") {
    val retainedError = new java.io.IOException("earlier async failure")
    val interruptingError = new java.io.IOException("interrupting async failure")
    val failure = AsyncProgressTrackingMicroBatchExecution.getAsyncOperationFailure(
      thrownError = retainedError,
      isInterruption = false,
      interruptingError = Some(interruptingError),
      notifierError = Some(retainedError)).get

    assert(failure.getCause eq interruptingError)
    assert(failure.getSuppressed.toSeq === Seq(retainedError))
  }

  test("do not wrap a fatal notifier error observed before the RTM interruption") {
    val fatalError = SparkCoreErrors.outOfMemoryError(
      requestedBytes = 1L,
      receivedBytes = 0L,
      consumerBreakdown = "test")
    val failure = AsyncProgressTrackingMicroBatchExecution.getAsyncOperationFailure(
      thrownError = fatalError,
      isInterruption = false,
      interruptingError = Some(new RuntimeException("interrupting async failure")),
      notifierError = Some(fatalError))

    assert(failure.isEmpty)
  }

  test("cleanup preserves an independent commit failure after a shared async error") {
    val shared = new java.io.IOException("shared async cause")
    val primary = new RuntimeException("existing query failure", shared)
    val async = new RuntimeException("async failure", shared)
    val commit = new java.io.IOException("independent commit failure")
    val failure = AsyncProgressTrackingMicroBatchExecution.getCleanupFailure(
      Some(primary), Seq(async, commit, commit)).get

    assert(failure eq primary)
    assert(primary.getSuppressed.toSeq === Seq(commit))
    assert(async.getSuppressed.isEmpty)
    assert(!SparkErrorUtils.stackTraceToString(primary).contains("CIRCULAR REFERENCE"))
  }

  test("cleanup chooses the first new failure only when no query failure exists") {
    val async = new java.io.IOException("async failure")
    val commit = new java.io.IOException("commit failure")
    val failure = AsyncProgressTrackingMicroBatchExecution.getCleanupFailure(
      None, Seq(async, commit)).get

    assert(failure eq async)
    assert(async.getSuppressed.toSeq === Seq(commit))
    assert(AsyncProgressTrackingMicroBatchExecution.getCleanupFailure(None, Seq.empty).isEmpty)
  }

  test("do not suppress a retained error already in the interrupting error graph") {
    val retainedError = new java.io.IOException("earlier async failure")
    testRetainedAndInterruptingErrors(
      retainedError = retainedError,
      writeError = retainedError,
      expectedSuppressedErrors = Seq.empty)
  }

  Seq[(String, Throwable => Throwable)](
    "CompletionException" -> ((error: Throwable) => new CompletionException(error)),
    "ExecutionException" -> ((error: Throwable) => new ExecutionException(error)),
    "mixed future wrappers" -> ((error: Throwable) =>
      new CompletionException(new ExecutionException(error)))).foreach {
    case (wrapperName, wrap) =>
      test(s"unwrap a categorized failure nested in $wrapperName") {
        testWrappedCategorizedFailure(wrap)
      }
  }

  test("preserve a categorized failure that is also an ExecutionException") {
    testWrappedCategorizedFailure(
      error => new CategorizedExecutionException(error),
      preserveWrapper = true)
  }
}
