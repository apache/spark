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

package org.apache.spark.util

import java.util.{ArrayDeque, Collections, IdentityHashMap}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicReference

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging

/**
 * Captures an error raised out of band (e.g. on a Netty event-loop or other background thread) so
 * the owning task / driver thread can surface it at a safe point.
 *
 * A background thread records the first error via [[markError]] rather than failing the task
 * directly; the owning thread polls [[throwErrorIfExists]] (or [[getError]]) at a safe point and
 * re-throws on its own thread. Calling `TaskContext.markTaskFailed` from a background thread
 * can instead run the failure listeners on that thread, if no other thread is invoking listeners,
 * and a concurrent `markTaskCompleted` on the task thread then waits for them before it runs the
 * completion listeners (including cleanup).
 *
 * Shared by the streaming shuffle and the streaming-query async checkpointing paths.
 */
private[spark] class ErrorNotifier extends Logging {

  private val error = new AtomicReference[Throwable]
  private val suppressionLock = new Object
  private val listeners = new ConcurrentLinkedQueue[() => Unit]()

  private def notifyListeners(): Unit = {
    listeners.forEach { listener =>
      try {
        listener()
      } catch {
        case NonFatal(e) =>
          logWarning(log"ErrorNotifier listener failed.", e)
      }
    }
  }

  /**
   * Registers a non-blocking callback invoked when the first error is recorded, or immediately
   * if an error has already been recorded. The callback may be invoked more than once and must
   * be idempotent.
   */
  def addListener(listener: () => Unit): Unit = {
    listeners.add(listener)
    if (error.get() != null) {
      listener()
    }
  }

  /**
   * Record a fatal error. Only the first error is retained. Subsequent errors with disjoint
   * throwable graphs are attached to it as suppressed exceptions so cascading failures cannot
   * mask the original cause or create cyclic exception chains.
   */
  def markError(th: Throwable): Unit = {
    if (!tryMarkError(th)) {
      suppressionLock.synchronized {
        val existing = error.get()
        if (existing != null && existing != th &&
            ErrorNotifier.haveDisjointThrowableGraphs(existing, th)) {
          existing.addSuppressed(th)
        }
      }
    }
  }

  /**
   * Record an error only if none has been retained.
   *
   * @return true if this error was retained
   */
  def tryMarkError(th: Throwable): Boolean = {
    if (error.compareAndSet(null, th)) {
      logError(log"A fatal error has occurred.", th)
      notifyListeners()
      true
    } else {
      false
    }
  }

  /** Get any errors that have occurred */
  def getError(): Option[Throwable] = {
    Option(error.get())
  }

  /** Throw errors that have occurred */
  def throwErrorIfExists(): Unit = {
    getError().foreach({th => throw th})
  }
}

private[spark] object ErrorNotifier {

  /**
   * @return true if the cause and suppressed graphs share no Throwable object by identity
   */
  def haveDisjointThrowableGraphs(first: Throwable, second: Throwable): Boolean = {
    def collect(root: Throwable): java.util.Set[Throwable] = {
      val graph = Collections.newSetFromMap(
        new IdentityHashMap[Throwable, java.lang.Boolean]())
      val pending = new ArrayDeque[Throwable]()
      pending.push(root)
      while (!pending.isEmpty) {
        val current = pending.pop()
        if (graph.add(current)) {
          if (current.getCause != null) {
            pending.push(current.getCause)
          }
          current.getSuppressed.foreach(pending.push)
        }
      }
      graph
    }

    Collections.disjoint(collect(first), collect(second))
  }
}
