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

package org.apache.spark.sql.connect.service

import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, ConcurrentMap, Executors, ScheduledExecutorService, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.common.cache.CacheBuilder

import org.apache.spark.{SparkEnv, SparkException, SparkSQLException}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{INTERVAL, SESSION_HOLD_INFO}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connect.config.Connect.{CONNECT_SESSION_MANAGER_CLOSED_SESSIONS_TOMBSTONES_SIZE, CONNECT_SESSION_MANAGER_DEFAULT_SESSION_TIMEOUT, CONNECT_SESSION_MANAGER_MAINTENANCE_INTERVAL}
import org.apache.spark.sql.connect.ml.MLCacheStatus
import org.apache.spark.util.ThreadUtils

/**
 * Global tracker of all SessionHolders holding Spark Connect sessions.
 */
class SparkConnectSessionManager extends Logging {

  // Used to lazily initialize the base session
  private val baseSessionCreator = new AtomicReference[Option[() => SparkSession]](None)

  // Base SparkSession created from the SparkContext, used to create new isolated sessions
  @volatile private var _baseSession: Option[SparkSession] = None

  private val sessionStore: ConcurrentMap[SessionKey, SessionHolder] =
    new ConcurrentHashMap[SessionKey, SessionHolder]()

  private val closedSessionsCache =
    CacheBuilder
      .newBuilder()
      .maximumSize(SparkEnv.get.conf.get(CONNECT_SESSION_MANAGER_CLOSED_SESSIONS_TOMBSTONES_SIZE))
      .build[SessionKey, SessionHolderInfo]()

  // Sessions that are being closed and whose session id is released for reuse once the close
  // finishes. They are kept out of the bounded closedSessionsCache so that they never evict
  // another session's tombstone. Holds at most one entry per in-flight close.
  private val closingSessions = new ConcurrentHashMap[SessionKey, SessionHolder]()

  // Whether the session id is reserved by a closed session or by a session that is still closing.
  private def isSessionClosed(key: SessionKey): Boolean =
    closingSessions.containsKey(key) || closedSessionsCache.getIfPresent(key) != null

  private def baseSession: Option[SparkSession] = synchronized {
    if (_baseSession.isEmpty) {
      _baseSession = baseSessionCreator.get().map(_())
    }
    _baseSession
  }

  /**
   * Initialize the base SparkSession from the provided SparkContext. This should be called once
   * during SparkConnectService startup.
   */
  def initializeBaseSession(createSession: () => SparkSession): Unit = {
    // Not synchronized: SparkConnectService.start calls this from SparkContext initialization,
    // which can hold the SparkSession companion lock that the creator run by `baseSession` takes.
    baseSessionCreator.compareAndSet(None, Some(createSession))
  }

  /** Executor for the periodic maintenance */
  private val scheduledExecutor: AtomicReference[ScheduledExecutorService] =
    new AtomicReference[ScheduledExecutorService]()

  private def validateSessionId(
      key: SessionKey,
      sessionUUID: String,
      previouslyObservedSessionId: String) = {
    if (sessionUUID != previouslyObservedSessionId) {
      throw sessionChangedError(key)
    }
  }

  private def sessionChangedError(key: SessionKey): SparkSQLException =
    new SparkSQLException(
      errorClass = "INVALID_HANDLE.SESSION_CHANGED",
      messageParameters = Map("handle" -> key.sessionId))

  /**
   * Based on the userId and sessionId, find or create a new SparkSession.
   */
  private[connect] def getOrCreateIsolatedSession(
      key: SessionKey,
      previouslyObservedSesssionId: Option[String]): SessionHolder = {
    val holder = getSession(
      key,
      Some(() => {
        validateSessionCreate(key)
        // A client that observed a previous session expects that session, so do not create a
        // new one that it cannot use. Throwing here leaves sessionStore unchanged.
        if (previouslyObservedSesssionId.isDefined) {
          throw sessionChangedError(key)
        }
        val holder = SessionHolder(key.userId, key.sessionId, newIsolatedSession())
        holder.initializeSession()
        holder
      }))
    previouslyObservedSesssionId.foreach(sessionId =>
      validateSessionId(key, holder.session.sessionUUID, sessionId))
    holder
  }

  /**
   * Based on the userId and sessionId, find an existing SparkSession or throw error.
   */
  private[connect] def getIsolatedSession(
      key: SessionKey,
      previouslyObservedSesssionId: Option[String]): SessionHolder = {
    val holder = getSession(
      key,
      Some(() => {
        logDebug(s"Session not found: $key")
        if (isSessionClosed(key)) {
          throw new SparkSQLException(
            errorClass = "INVALID_HANDLE.SESSION_CLOSED",
            messageParameters = Map("handle" -> key.sessionId))
        } else if (previouslyObservedSesssionId.isDefined) {
          // The client observed a session that no longer exists, e.g. one that was closed
          // and allowed its id to be reused.
          throw sessionChangedError(key)
        } else {
          throw new SparkSQLException(
            errorClass = "INVALID_HANDLE.SESSION_NOT_FOUND",
            messageParameters = Map("handle" -> key.sessionId))
        }
      }))
    previouslyObservedSesssionId.foreach(sessionId =>
      validateSessionId(key, holder.session.sessionUUID, sessionId))
    holder
  }

  /**
   * Based on the userId and sessionId, get an existing SparkSession if present.
   */
  private[connect] def getIsolatedSessionIfPresent(key: SessionKey): Option[SessionHolder] = {
    Option(getSession(key, None))
  }

  /**
   * Clone an existing session with a new session ID. Creates a new SessionHolder with a cloned
   * SparkSession that shares configuration and catalog state but has independent caches and
   * runtime state.
   */
  private[connect] def cloneSession(
      sourceKey: SessionKey,
      newSessionId: String,
      previouslyObservedSessionId: Option[String]): SessionHolder = {

    // Get source session (must exist)
    val sourceSessionHolder = getIsolatedSession(sourceKey, previouslyObservedSessionId)

    val newKey = SessionKey(sourceKey.userId, newSessionId)

    // Validate new sessionId for clone operation
    validateCloneTargetSession(newKey)

    // Create cloned session
    val clonedSessionHolder = getSession(
      newKey,
      Some(() => {
        val session = sessionStore.get(newKey)
        if (session == null) {
          // Re-check atomically with the store update, the id may have been closed since the
          // validation above.
          if (isSessionClosed(newKey)) throw cloneTargetClosedError(newKey)
          // Clone the underlying SparkSession using cloneSession() which preserves
          // configuration, catalog, session state, temporary views, and registered functions
          val clonedSparkSession = sourceSessionHolder.session.cloneSession()

          val newHolder = SessionHolder(newKey.userId, newKey.sessionId, clonedSparkSession)
          newHolder.initializeSession()
          newHolder
        } else {
          // A session was created in the meantime.
          session
        }
      }))

    clonedSessionHolder
  }

  private def cloneTargetClosedError(newKey: SessionKey): SparkSQLException =
    new SparkSQLException(
      errorClass = "INVALID_CLONE_SESSION_REQUEST.TARGET_SESSION_ID_ALREADY_CLOSED",
      messageParameters = Map("targetSessionId" -> newKey.sessionId))

  private def validateCloneTargetSession(newKey: SessionKey): Unit = {
    // Validate that sessionId is formatted like UUID before creating session.
    try {
      UUID.fromString(newKey.sessionId).toString
    } catch {
      case _: IllegalArgumentException =>
        throw new SparkSQLException(
          errorClass = "INVALID_CLONE_SESSION_REQUEST.TARGET_SESSION_ID_FORMAT",
          messageParameters = Map("targetSessionId" -> newKey.sessionId))
    }
    // Validate that session with that key has not been already closed.
    if (isSessionClosed(newKey)) {
      throw cloneTargetClosedError(newKey)
    }
    // Validate that session with that key does not already exist.
    if (sessionStore.containsKey(newKey)) {
      throw new SparkSQLException(
        errorClass = "INVALID_CLONE_SESSION_REQUEST.TARGET_SESSION_ID_ALREADY_EXISTS",
        messageParameters = Map("targetSessionId" -> newKey.sessionId))
    }
  }

  private def getSession(key: SessionKey, default: Option[() => SessionHolder]): SessionHolder = {
    schedulePeriodicChecks() // Starts the maintenance thread if it hasn't started yet.

    // Get the existing session from the store or create a new one.
    val session = default match {
      case Some(callable) =>
        sessionStore.computeIfAbsent(key, _ => callable())
      case None =>
        sessionStore.get(key)
    }

    // Record the access time before returning the session holder.
    if (session != null) {
      session.updateAccessTime()
    }

    session
  }

  // Removes the session with the given key from sessionStore, if any. Returns the removed
  // session and whether its tombstone is dropped after the close, see tryRemoveSessionHolder.
  private def removeSessionHolder(
      key: SessionKey,
      allowReconnect: Boolean): Option[(SessionHolder, Boolean)] = {
    Option(sessionStore.get(key)).flatMap { sessionHolder =>
      tryRemoveSessionHolder(sessionHolder, allowReconnect).map(sessionHolder -> _)
    }
  }

  // Removes the given session from sessionStore if it is still stored there. Returns
  // Some(dropTombstone) only for the one caller that removed it; that caller must then call
  // shutdownSessionHolder with it. Returns None if the session was not removed.
  //
  // The session id is fenced before the session is removed, and the fence is kept until
  // shutdownSessionHolder has finished closing it. Otherwise a session with the same key could be
  // created while the old session is still closing, and the key-based cleanup in
  // SessionHolder.close() would tear it down. dropTombstone is decided here, once: if true, the
  // fence is an entry in closingSessions that is dropped after the close, so the session id can
  // be reused; otherwise it is a tombstone in closedSessionsCache that is kept.
  private[service] def tryRemoveSessionHolder(
      sessionHolder: SessionHolder,
      allowReconnect: Boolean = false): Option[Boolean] = {
    // Fence and remove the session in one atomic step for the key, matched by identity, so that
    // two callers cannot both remove the same session, a caller that loses cannot re-put a fence
    // that the owner already dropped, and a later session with the same key is never removed.
    var removed: Option[Boolean] = None
    sessionStore.computeIfPresent(
      sessionHolder.key,
      (_, current) => {
        if (current eq sessionHolder) {
          val dropTombstone = allowReconnect || current.allowReconnectAfterClose
          if (dropTombstone) {
            closingSessions.put(current.key, current)
          } else {
            closedSessionsCache.put(current.key, current.getSessionHolderInfo)
          }
          removed = Some(dropTombstone)
          null
        } else {
          current
        }
      })
    removed
  }

  // Shuts down the session after removing.
  private def shutdownSessionHolder(
      sessionHolder: SessionHolder,
      dropTombstone: Boolean): Unit = {
    try {
      sessionHolder.close()
    } finally {
      if (dropTombstone) {
        // Close has finished, so the session id can now be reused for a new, empty session.
        closingSessions.remove(sessionHolder.key, sessionHolder)
      } else {
        // Update in closedSessionsCache: above it wasn't updated with closedTime etc. yet.
        closedSessionsCache.put(sessionHolder.key, sessionHolder.getSessionHolderInfo)
      }
    }
  }

  def closeSession(key: SessionKey, allowReconnect: Boolean = false): Unit = {
    val removed = removeSessionHolder(key, allowReconnect)
    // Rest of the cleanup: the session cannot be accessed anymore by getOrCreateIsolatedSession.
    removed.foreach { case (sessionHolder, dropTombstone) =>
      shutdownSessionHolder(sessionHolder, dropTombstone)
    }
  }

  private[connect] def shutdown(): Unit = {
    val executor = scheduledExecutor.getAndSet(null)
    if (executor != null) {
      ThreadUtils.shutdown(executor, FiniteDuration(1, TimeUnit.MINUTES))
    }

    // note: this does not cleanly shut down the sessions, but the server is shutting down.
    sessionStore.clear()
    closingSessions.clear()
    closedSessionsCache.invalidateAll()
  }

  def listActiveSessions: Seq[SessionHolderInfo] = {
    sessionStore.values().asScala.map(_.getSessionHolderInfo).toSeq
  }

  def listClosedSessions: Seq[SessionHolderInfo] = {
    closedSessionsCache.asMap.asScala.values.toSeq
  }

  // Read live cache state directly without updating the sessions' last-access times.
  private[connect] def getMLCacheStatuses: Map[SessionKey, Option[MLCacheStatus]] = {
    sessionStore
      .entrySet()
      .asScala
      .iterator
      .map(entry => entry.getKey -> entry.getValue.getMLCacheStatus)
      .toMap
  }

  /**
   * Schedules periodic maintenance checks if it is not already scheduled.
   *
   * The checks are looking to remove sessions that expired.
   */
  private def schedulePeriodicChecks(): Unit = {
    var executor = scheduledExecutor.getAcquire()
    if (executor == null) {
      executor = Executors.newSingleThreadScheduledExecutor()
      if (scheduledExecutor.compareAndExchangeRelease(null, executor) == null) {
        val interval = SparkEnv.get.conf.get(CONNECT_SESSION_MANAGER_MAINTENANCE_INTERVAL)
        logInfo(
          log"Starting thread for cleanup of expired sessions every " +
            log"${MDC(INTERVAL, interval)} ms")
        executor.scheduleAtFixedRate(
          () => {
            try {
              val defaultInactiveTimeoutMs =
                SparkEnv.get.conf.get(CONNECT_SESSION_MANAGER_DEFAULT_SESSION_TIMEOUT)
              periodicMaintenance(defaultInactiveTimeoutMs)
            } catch {
              case NonFatal(ex) => logWarning("Unexpected exception in periodic task", ex)
            }
          },
          interval,
          interval,
          TimeUnit.MILLISECONDS)
      }
    }
  }

  // Visible for testing
  private[connect] def periodicMaintenance(defaultInactiveTimeoutMs: Long): Unit =
    periodicMaintenance(defaultInactiveTimeoutMs, ignoreCustomTimeout = false)

  // Test only: ignoreCustomTimeout=true is used by invalidateAllSessions to force cleanup in tests.
  private def periodicMaintenance(
      defaultInactiveTimeoutMs: Long,
      ignoreCustomTimeout: Boolean): Unit = {
    // Find any sessions that expired and should be removed.
    logDebug("Started periodic run of SparkConnectSessionManager maintenance.")

    def shouldExpire(info: SessionHolderInfo, nowMs: Long): Boolean = {
      val timeoutMs = if (info.customInactiveTimeoutMs.isDefined && !ignoreCustomTimeout) {
        info.customInactiveTimeoutMs.get
      } else {
        defaultInactiveTimeoutMs
      }
      // timeout of -1 indicates to never timeout
      timeoutMs != -1 && info.lastAccessTimeMs + timeoutMs <= nowMs
    }

    val nowMs = System.currentTimeMillis()
    sessionStore.forEach((_, sessionHolder) => {
      val info = sessionHolder.getSessionHolderInfo
      if (shouldExpire(info, nowMs)) {
        logInfo(
          log"Found session ${MDC(SESSION_HOLD_INFO, info)} that expired " +
            log"and will be closed.")
        // If another caller, for example a concurrent ReleaseSession, already removed this
        // session, that caller owns its close().
        tryRemoveSessionHolder(sessionHolder).foreach { dropTombstone =>
          try {
            shutdownSessionHolder(sessionHolder, dropTombstone)
          } catch {
            case NonFatal(ex) => logWarning("Unexpected exception closing session", ex)
          }
        }
      }
    })

    logDebug("Finished periodic run of SparkConnectSessionManager maintenance.")
  }

  private def newIsolatedSession(): SparkSession = {
    baseSession match {
      case None =>
        throw SparkException.internalError(
          "SparkConnectSessionManager: base session is not initialized. " +
            "Call initializeBaseSession before creating isolated sessions.")
      case Some(session) =>
        if (session.sparkContext.isStopped) {
          assert(SparkSession.getDefaultSession.nonEmpty)
          SparkSession.getDefaultSession.get.newSession()
        } else {
          session.newSession()
        }
    }
  }

  private def validateSessionCreate(key: SessionKey): Unit = {
    // Validate that sessionId is formatted like UUID before creating session.
    try {
      UUID.fromString(key.sessionId).toString
    } catch {
      case _: IllegalArgumentException =>
        throw new SparkSQLException(
          errorClass = "INVALID_HANDLE.FORMAT",
          messageParameters = Map("handle" -> key.sessionId))
    }
    // Validate that session with that key has not been already closed.
    if (isSessionClosed(key)) {
      throw new SparkSQLException(
        errorClass = "INVALID_HANDLE.SESSION_CLOSED",
        messageParameters = Map("handle" -> key.sessionId))
    }
  }

  /**
   * Register an existing SparkSession under a new session ID. Unlike [[cloneSession]], this wraps
   * the *exact* SparkSession instance (no cloning). Used for foreachBatch to register the
   * stream-level SparkSession created by StreamExecution.
   *
   * The returned SessionHolder has `customInactiveTimeoutMs = Some(-1)` (never expire by
   * inactivity); its lifecycle is managed by the streaming query termination.
   */
  private[connect] def registerExistingSession(
      userId: String,
      newSessionId: String,
      existingSession: SparkSession): SessionHolder = {

    // Validate UUID format.
    try {
      UUID.fromString(newSessionId).toString
    } catch {
      case _: IllegalArgumentException =>
        throw new SparkSQLException(
          errorClass = "INVALID_HANDLE.FORMAT",
          messageParameters = Map("handle" -> newSessionId))
    }

    val key = SessionKey(userId, newSessionId)

    def sessionClosedError = new SparkSQLException(
      errorClass = "INVALID_HANDLE.SESSION_CLOSED",
      messageParameters = Map("handle" -> newSessionId))

    // Validate that session with this key has not been already closed.
    if (isSessionClosed(key)) {
      throw sessionClosedError
    }

    schedulePeriodicChecks()
    sessionStore.computeIfAbsent(
      key,
      _ => {
        // Re-check atomically with the store update, the id may have been closed since.
        if (isSessionClosed(key)) throw sessionClosedError
        val h = SessionHolder(userId, newSessionId, existingSession)
        h.initializeSession()
        h.setCustomInactiveTimeoutMs(Some(-1L)) // Never expire; query manages lifetime.
        h
      })
  }

  /**
   * Used for testing
   */
  private[connect] def invalidateAllSessions(): Unit = {
    // Holders closed outside the manager, or still being closed by another thread, are skipped.
    // Any other non-fatal close failure is rethrown after the remaining holders are closed and
    // the cache is cleared.
    var failure: Throwable = null
    sessionStore.forEach((_, sessionHolder) => {
      tryRemoveSessionHolder(sessionHolder).foreach { dropTombstone =>
        if (!sessionHolder.isClosing) {
          try {
            shutdownSessionHolder(sessionHolder, dropTombstone)
          } catch {
            case NonFatal(ex) =>
              if (failure == null) failure = ex else if (ex ne failure) failure.addSuppressed(ex)
          }
        }
      }
    })
    closingSessions.clear()
    closedSessionsCache.invalidateAll()
    if (failure != null) throw failure
  }

  /**
   * Used for testing.
   */
  private[connect] def resetBaseSessionForTesting(): Unit = synchronized {
    baseSessionCreator.set(None)
    _baseSession = None
  }

  /**
   * Clears the creator and caches `session` as the base session. Used for testing.
   */
  private[connect] def setBaseSessionForTesting(session: SparkSession): Unit = synchronized {
    baseSessionCreator.set(None)
    _baseSession = Some(session)
  }

  /**
   * Used for testing.
   */
  private[connect] def putSessionForTesting(sessionHolder: SessionHolder): Unit = {
    sessionStore.put(sessionHolder.key, sessionHolder)
  }
}
