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
package org.apache.spark.sql.connect.planner

import java.util.UUID
import java.util.concurrent.CountDownLatch

import org.mockito.Mockito.atLeastOnce
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.mockito.Mockito.when
import org.scalatestplus.mockito.MockitoSugar

import org.apache.spark.SparkIllegalStateException
import org.apache.spark.sql.connect.SparkConnectTestUtils
import org.apache.spark.sql.connect.service.{SessionHolder, SparkConnectService}
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.test.SharedSparkSession

class StreamingForeachBatchHelperSuite extends SharedSparkSession with MockitoSugar {

  // A session holder that is NOT registered in the global SparkConnectService.sessionManager
  // (unlike SparkConnectTestUtils.createDummySessionHolder). The closing-session tests below call
  // sessionHolder.close() directly, bypassing the manager; a holder registered in the manager's
  // store at that point would stay there as a closed entry, and a later suite's
  // invalidateAllSessions() would log a warning closing it a second time (SESSION_ALREADY_CLOSED).
  private def unregisteredSessionHolder(): SessionHolder = {
    SessionHolder(userId = "testUser", sessionId = UUID.randomUUID().toString, session = spark)
  }

  private def mockQuery(): StreamingQuery = {
    val query = mock[StreamingQuery]
    val (queryId, runId) = (UUID.randomUUID(), UUID.randomUUID())
    when(query.id).thenReturn(queryId)
    when(query.runId).thenReturn(runId)
    when(query.isActive).thenReturn(true)
    query
  }

  test("CleanerCache functionality: register queries, terminate, full cleanup") {

    val cleaner1 = mock[AutoCloseable]
    val cleaner2 = mock[AutoCloseable]

    val query1 = mockQuery()
    val query2 = mockQuery()

    val cache = new StreamingForeachBatchHelper.CleanerCache(
      SparkConnectTestUtils.createDummySessionHolder(spark))

    cache.registerCleanerForQuery(query1, cleaner1)

    // Verify listener is registered.
    assert(spark.streams.listListeners().contains(cache.listenerForTesting))

    cache.registerCleanerForQuery(query2, cleaner2)

    assert(cache.listEntriesForTesting().size == 2)

    // No calls to close yet.
    verify(cleaner1, times(0)).close()

    // Terminate query1
    val terminatedEvent =
      new StreamingQueryListener.QueryTerminatedEvent(id = query1.id, runId = query1.runId, None)
    cache.listenerForTesting.onQueryTerminated(terminatedEvent)

    // This should close 'cleaner1' and remove it from the cache.
    verify(cleaner1, times(1)).close()
    assert(cache.listEntriesForTesting().size == 1)

    // Clean up remaining entries
    verify(cleaner2, times(0)).close() // cleaner2 is not closed yet.
    cache.cleanUpAll() // It should be closed now.
    verify(cleaner2, times(1)).close()

    // No more entries left in it now.
    assert(cache.listEntriesForTesting().isEmpty)
  }

  test("CleanerCache: a runner registered for a closing session is cleaned up immediately") {
    // Mirrors the SparkConnectStreamingQueryCache shutdown-race guard. A runner registered after
    // SessionHolder.close() has already run cleanUpAll() (for a query started concurrently with
    // close()) would otherwise be missed by both reapers and strand a Python worker.
    val cleaner = mock[AutoCloseable]
    val query = mockQuery()
    val sessionHolder = unregisteredSessionHolder()
    val cache = new StreamingForeachBatchHelper.CleanerCache(sessionHolder)

    // Mark the session as closing before the runner is registered.
    sessionHolder.close()
    assert(sessionHolder.isClosing)

    val listenersBefore = spark.streams.listListeners().length
    cache.registerCleanerForQuery(query, cleaner)

    // The runner must not be stranded: it is closed and never cached.
    verify(cleaner, times(1)).close()
    assert(cache.listEntriesForTesting().isEmpty)
    // The fast path must not register a (leaking) listener on the closing session's streams.
    assert(spark.streams.listListeners().length == listenersBefore)
  }

  test("ForeachBatchSessionManager: close is terminal, and a closing root session is refused") {
    // The cloned holder is registered with customInactiveTimeoutMs = -1, so it never expires by
    // inactivity: once the cleaner ran, a later batch must not be able to register another one.
    // Use a child session, not the shared one -- closing the holder tears its session down.
    val batchDf = spark.newSession().range(1).toDF()

    val manager = new StreamingForeachBatchHelper.ForeachBatchSessionManager(
      SparkConnectTestUtils.createDummySessionHolder(spark),
      useClonedSession = true)
    val clonedHolder = manager.getOrCreateClonedSessionHolder(batchDf)
    // The id is pinned for the whole query: every batch resolves to the same holder.
    assert(manager.getOrCreateClonedSessionHolder(batchDf) eq clonedHolder)
    // The holder is registered in the global session manager and never expires by inactivity, so
    // close() must unregister it; a broken unregister step would leak it until server shutdown.
    assert(
      SparkConnectService.sessionManager.getIsolatedSessionIfPresent(clonedHolder.key).isDefined)

    manager.close()
    assert(
      SparkConnectService.sessionManager.getIsolatedSessionIfPresent(clonedHolder.key).isEmpty)
    checkError(
      exception =
        intercept[SparkIllegalStateException](manager.getOrCreateClonedSessionHolder(batchDf)),
      condition = "SPARK_CONNECT_ILLEGAL_STATE.STREAM_LIFECYCLE_ALREADY_COMPLETED",
      parameters = Map("operation" -> "getOrCreateClonedSessionHolder"))

    // Same for a root session that is already closing: the query has no owner to clean up after
    // it, so registering a holder for it would strand that holder.
    val closingRoot = unregisteredSessionHolder()
    closingRoot.close()
    assert(closingRoot.isClosing)
    val managerOnClosingRoot =
      new StreamingForeachBatchHelper.ForeachBatchSessionManager(
        closingRoot,
        useClonedSession = true)
    checkError(
      exception = intercept[SparkIllegalStateException](
        managerOnClosingRoot.getOrCreateClonedSessionHolder(batchDf)),
      condition = "SPARK_CONNECT_ILLEGAL_STATE.SESSION_MANAGEMENT_SESSION_ALREADY_CLOSED",
      parameters = Map("key" -> closingRoot.key.toString))
  }

  test("CleanerCache: a cleaner registered for an already terminated query is cleaned up") {
    // onQueryTerminated only fires for a query that terminates after the registration, so a
    // cleaner registered for a query that is already gone has no reaper left. It holds the cloned
    // SessionHolder, which never expires by inactivity, so it must be closed here.
    val cleaner = mock[AutoCloseable]
    val query = mockQuery()
    when(query.isActive).thenReturn(false)
    val cache = new StreamingForeachBatchHelper.CleanerCache(
      SparkConnectTestUtils.createDummySessionHolder(spark))

    cache.registerCleanerForQuery(query, cleaner)

    verify(cleaner, times(1)).close()
    assert(cache.listEntriesForTesting().isEmpty)

    cache.cleanUpAll() // Drops the listener this registration added.
  }

  test("CleanerCache.cleanUpAll unregisters the streaming listener") {
    // close() does not remove the StreamingRunnerCleanerListener (it is not tracked in the
    // session's listenerCache), so cleanUpAll() must drop it; otherwise the listener keeps the
    // cache / session reachable after the session is closed.
    val cleaner = mock[AutoCloseable]
    val query = mockQuery()
    val cache = new StreamingForeachBatchHelper.CleanerCache(
      SparkConnectTestUtils.createDummySessionHolder(spark))

    cache.registerCleanerForQuery(query, cleaner)
    val listener = cache.listenerForTesting
    assert(spark.streams.listListeners().contains(listener))

    cache.cleanUpAll()

    verify(cleaner, times(1)).close()
    assert(!spark.streams.listListeners().contains(listener))
  }

  test("CleanerCache: listener is recoverable -- re-registered after cleanUpAll") {
    // streamingListener is no longer a one-shot lazy val: after cleanUpAll() removes it, a later
    // registration must re-add a working listener so the cache is safe to reuse.
    val cache = new StreamingForeachBatchHelper.CleanerCache(
      SparkConnectTestUtils.createDummySessionHolder(spark))

    cache.registerCleanerForQuery(mockQuery(), mock[AutoCloseable])
    val firstListener = cache.listenerForTesting
    assert(spark.streams.listListeners().contains(firstListener))

    cache.cleanUpAll()
    assert(!spark.streams.listListeners().contains(firstListener))

    // Reuse: a new registration re-registers a listener on session.streams.
    cache.registerCleanerForQuery(mockQuery(), mock[AutoCloseable])
    val secondListener = cache.listenerForTesting
    assert(spark.streams.listListeners().contains(secondListener))

    cache.cleanUpAll()
    assert(!spark.streams.listListeners().contains(secondListener))
  }

  test("CleanerCache: registration racing with session shutdown strands no runner or listener") {
    // Mirrors the SparkConnectStreamingQueryCache race test for the foreachBatch cleaner:
    // registration runs concurrently with the shutdown sequence (close() marks the session closing,
    // then cleanUpAll() reaps runners and the listener). Whatever the interleaving, the runner must
    // be closed and no listener may be left registered on session.streams.
    val baselineListeners = spark.streams.listListeners().length
    val numIterations = 200
    (1 to numIterations).foreach { _ =>
      val cleaner = mock[AutoCloseable]
      val query = mockQuery()
      val sessionHolder = unregisteredSessionHolder()
      val cache = new StreamingForeachBatchHelper.CleanerCache(sessionHolder)

      val startLatch = new CountDownLatch(1)
      val closeThread = new Thread(() => {
        startLatch.await()
        sessionHolder.close() // Marks the session closing.
        cache.cleanUpAll() // Mirrors close()'s runner + listener reaping.
      })
      val registerThread = new Thread(() => {
        startLatch.await()
        cache.registerCleanerForQuery(query, cleaner)
      })
      closeThread.start()
      registerThread.start()
      startLatch.countDown()
      closeThread.join()
      registerThread.join()

      // The runner must be closed by one of the paths: the fast path, the post-insert guard, or
      // cleanUpAll(). registerCleanerForQuery and cleanUpAll are synchronous, so this is settled
      // once both threads have joined.
      verify(cleaner, atLeastOnce()).close()
    }
    // No iteration may leave a listener registered on the shared streams manager.
    assert(spark.streams.listListeners().length == baselineListeners)
  }
}
