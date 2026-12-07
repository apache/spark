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

import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable

import com.google.common.collect.MapMaker

import org.apache.spark.{TaskContext, TaskKilledException}

/**
 * Tells which tasks have a thread that reads the input of the task on its own, and that the task
 * does not wait for when it completes: the stdin writer thread of `PipedRDD` and the writer
 * thread of script transformation. Such a thread may still read the batch that a reader of the
 * task returned last while the completion listeners of the task close that reader.
 *
 * So a reader whose batches are read at the addresses of their buffers, as the one of native
 * data sources, frees the buffers of that batch when it is closed only in a task without such a
 * thread, and otherwise once the batch is unreachable. An operator that reads the input of a
 * task on a thread that the task does not wait for registers it here before it starts the
 * thread. The writer of pipelined Python UDFs does not: the task waits for it before its
 * completion listeners run (`BasePythonRunner.startPipelinedWriter`).
 *
 * Readers that release their output in a task completion listener can instead defer that cleanup
 * with [[runAfterInputThreads]]. The input threads register before starting and call [[finished]]
 * once they stop consuming input, so cleanup protects values borrowed from returned batches too.
 */
private[spark] object TaskInputThreads {
  private class InputThreads {
    val unawaited = new AtomicBoolean(false)
    val running = mutable.HashSet.empty[Thread]
    val cleanup = mutable.ArrayBuffer.empty[() => Unit]
  }

  // The flag of each task that was asked for. The keys are weak, compared by identity, so that
  // the flag of a task goes with its context. A task is the key rather than its attempt ID,
  // which is 0 for each context of `TaskContext.empty()`.
  private val tasks = new MapMaker().weakKeys().makeMap[TaskContext, InputThreads]()

  private def inputThreads(context: TaskContext): InputThreads =
    tasks.computeIfAbsent(context, _ => new InputThreads)

  /**
   * Returns the flag that is set once a thread that the task of `context` does not wait for
   * reads its input. A reader keeps the flag rather than the context, which a batch that
   * outlives its task then does not keep alive.
   */
  def unawaitedFlag(context: TaskContext): AtomicBoolean =
    inputThreads(context).unawaited

  /**
   * Tells that a thread that the task of `context` does not wait for reads its input, before
   * the thread starts. It does nothing without a task.
   */
  def registerUnawaited(context: TaskContext): Unit = {
    if (context != null) {
      unawaitedFlag(context).set(true)
    }
  }

  /**
   * Registers a thread before starting it. Its run method must call [[finished]] in a finally
   * block, after it stops consuming input, including any rows or values borrowed from that input.
   */
  def start(context: TaskContext, thread: Thread): Unit = {
    val state = inputThreads(context)
    state.synchronized {
      if (context.isCompleted()) {
        throw new TaskKilledException("Cannot start an input thread after task completion")
      }
      state.unawaited.set(true)
      state.running.add(thread)
    }
    try {
      thread.start()
    } catch {
      case t: Throwable =>
        finished(context, thread)
        throw t
    }
  }

  /**
   * Called by a task completion listener to run cleanup after the registered threads stop using
   * their input, without waiting for them. Their finally blocks must still run: a thread stuck in
   * I/O that ignores interrupts keeps these resources allocated until it stops consuming input.
   */
  def runAfterInputThreads(context: TaskContext)(cleanup: => Unit): Unit = {
    val state = inputThreads(context)
    val runNow = state.synchronized {
      if (state.running.nonEmpty) {
        state.cleanup += (() => cleanup)
        false
      } else {
        true
      }
    }
    if (runNow) cleanup
  }

  def finished(context: TaskContext): Unit = finished(context, Thread.currentThread())

  private def finished(context: TaskContext, thread: Thread): Unit = {
    val state = inputThreads(context)
    val cleanup = state.synchronized {
      state.running.remove(thread)
      if (state.running.isEmpty) {
        val pending = state.cleanup.toList
        state.cleanup.clear()
        pending
      } else {
        Nil
      }
    }
    // Cleanup deferred by a completion listener runs on the last input thread. Report failures
    // without replacing its exception or skipping the cleanup of other readers in the task.
    cleanup.foreach(action => Utils.tryLogNonFatalError(action()))
  }
}
