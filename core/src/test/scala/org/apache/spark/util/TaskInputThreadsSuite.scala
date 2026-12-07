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

import java.util.concurrent.{CountDownLatch, FutureTask, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.{SparkFunSuite, TaskContext, TaskKilledException}

class TaskInputThreadsSuite extends SparkFunSuite {
  test("SPARK-62704: completion cleans up immediately without input threads") {
    val context = TaskContext.empty()
    val cleaned = new AtomicInteger()
    context.addTaskCompletionListener[Unit] { _ =>
      TaskInputThreads.runAfterInputThreads(context) { cleaned.incrementAndGet() }
    }
    context.markTaskCompleted(None)
    assert(cleaned.get() == 1)
  }

  test("SPARK-62704: completion defers cleanup until all input threads exit") {
    val context = TaskContext.empty()
    val cleaned = new AtomicInteger()
    val entered = new CountDownLatch(2)
    val exits = Seq.fill(2)(new CountDownLatch(1))
    val readers = exits.map { exit =>
      val result = new FutureTask[Unit](() => {
        try {
          entered.countDown()
          assert(exit.await(30, TimeUnit.SECONDS))
          assert(cleaned.get() == 0)
        } finally {
          TaskInputThreads.finished(context)
        }
      })
      val thread = new Thread(result, "task input reader")
      TaskInputThreads.start(context, thread)
      (thread, result)
    }
    try {
      assert(entered.await(30, TimeUnit.SECONDS))
      context.addTaskCompletionListener[Unit] { _ =>
        TaskInputThreads.runAfterInputThreads(context) { cleaned.incrementAndGet() }
      }
      val completion = new FutureTask[Unit](() => context.markTaskCompleted(None))
      val completionThread = new Thread(completion, "task completion")
      completionThread.start()
      completion.get(30, TimeUnit.SECONDS)
      completionThread.join(TimeUnit.SECONDS.toMillis(30))
      assert(cleaned.get() == 0)
      assert(TaskInputThreads.unawaitedFlag(context).get())
      exits.head.countDown()
      readers.head._2.get(30, TimeUnit.SECONDS)
      assert(cleaned.get() == 0)
      exits.last.countDown()
      readers.last._2.get(30, TimeUnit.SECONDS)
      assert(cleaned.get() == 1)
    } finally {
      exits.foreach(_.countDown())
      readers.foreach { case (thread, _) =>
        thread.join(TimeUnit.SECONDS.toMillis(30))
        assert(!thread.isAlive)
      }
      context.markTaskCompleted(None)
    }
  }

  test("SPARK-62704: a completed task rejects a new input thread") {
    val context = TaskContext.empty()
    val ran = new AtomicInteger()
    val thread = new Thread(() => { ran.incrementAndGet() })
    context.markTaskCompleted(None)
    intercept[TaskKilledException] { TaskInputThreads.start(context, thread) }
    assert(thread.getState == Thread.State.NEW)
    assert(ran.get() == 0)
  }

  test("SPARK-62704: thread startup failure does not retain completion cleanup") {
    val context = TaskContext.empty()
    val thread = new Thread {
      // Inject a start failure without launching a thread, to check registration rollback.
      override def start(): Unit = throw new IllegalStateException("start failed")
    }
    intercept[IllegalStateException] { TaskInputThreads.start(context, thread) }
    var cleaned = false
    context.addTaskCompletionListener[Unit] { _ =>
      TaskInputThreads.runAfterInputThreads(context) { cleaned = true }
    }
    context.markTaskCompleted(None)
    assert(cleaned)
  }
}
