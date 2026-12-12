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
package org.apache.spark.sql.connect

import java.util.concurrent.Executors

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, ExecutionContextExecutor, Future}
import scala.concurrent.duration._
import scala.util.{Failure, Success}

import org.scalatest.concurrent.Eventually._

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders.StringEncoder
import org.apache.spark.sql.connect.test.{ConnectFunSuite, RemoteSparkSession}
import org.apache.spark.util.SparkThreadUtils.awaitResult

/**
 * NOTE: Do not import classes that only exist in `spark-connect-client-jvm.jar` into the this
 * class, whether explicit or implicit, as it will trigger a UDF deserialization error during
 * Maven build/test.
 */
class SparkSessionE2ESuite extends ConnectFunSuite with RemoteSparkSession {

  test("interrupt all - background queries, foreground interrupt") {
    val session = spark
    import session.implicits._
    implicit val ec: ExecutionContextExecutor = ExecutionContext.global
    // Run the long-running query through a single call site, and warm it up once before any
    // interrupt. Otherwise the very first execution has to ship/fetch the map closure and its
    // TypeTag artifact classes to the executor on demand; if an interrupt lands during that
    // first-time remote class fetch, it surfaces as a RemoteClassLoaderError instead of
    // OPERATION_CANCELED, making this test flaky (see SparkSessionE2ESuite$$typecreatorNN).
    def runMapQuery(sleepMs: Long): Unit = {
      spark.range(10).map(n => { Thread.sleep(sleepMs); n }).collect()
    }
    runMapQuery(0)
    val q1 = Future {
      runMapQuery(30000)
    }
    val q2 = Future {
      runMapQuery(30000)
    }
    var q1Interrupted = false
    var q2Interrupted = false
    var error: Option[String] = None
    q1.onComplete {
      case Success(_) =>
        error = Some("q1 shouldn't have finished!")
      case Failure(t) if t.getMessage.contains("OPERATION_CANCELED") =>
        q1Interrupted = true
      case Failure(t) =>
        error = Some("unexpected failure in q1: " + t.toString)
    }
    q2.onComplete {
      case Success(_) =>
        error = Some("q2 shouldn't have finished!")
      case Failure(t) if t.getMessage.contains("OPERATION_CANCELED") =>
        q2Interrupted = true
      case Failure(t) =>
        error = Some("unexpected failure in q2: " + t.toString)
    }
    // 20 seconds is < 30 seconds the queries should be running,
    // because it should be interrupted sooner
    val interrupted = mutable.ListBuffer[String]()
    eventually(timeout(20.seconds), interval(1.seconds)) {
      // keep interrupting every second, until both queries get interrupted.
      val ids = spark.interruptAll()
      interrupted ++= ids
      assert(error.isEmpty, s"Error not empty: $error")
      assert(q1Interrupted)
      assert(q2Interrupted)
    }
    assert(interrupted.length == 2, s"Interrupted operations: $interrupted.")
  }

  test("interrupt all - foreground queries, background interrupt") {
    val session = spark
    import session.implicits._
    implicit val ec: ExecutionContextExecutor = ExecutionContext.global

    @volatile var finished = false
    val interrupted = mutable.ListBuffer[String]()

    // Run the long-running query through a single call site, and warm it up once before the
    // background interruptor starts. Otherwise the first execution has to ship/fetch the map
    // closure and its TypeTag artifact classes to the executor on demand; if an interrupt lands
    // during that first-time remote class fetch, it surfaces as a RemoteClassLoaderError instead
    // of OPERATION_CANCELED, making this test flaky (see SparkSessionE2ESuite$$typecreatorNN).
    def runMapQuery(sleepMs: Long): Unit = {
      spark.range(10).map(n => { Thread.sleep(sleepMs); n }).collect()
    }
    runMapQuery(0)

    val interruptor = Future {
      eventually(timeout(20.seconds), interval(1.seconds)) {
        val ids = spark.interruptAll()
        interrupted ++= ids
        assert(finished)
      }
      finished
    }
    try {
      val e1 = intercept[SparkException] {
        runMapQuery(30.seconds.toMillis)
      }
      assert(e1.getMessage.contains("OPERATION_CANCELED"), s"Unexpected exception: $e1")
      val e2 = intercept[SparkException] {
        runMapQuery(30.seconds.toMillis)
      }
      assert(e2.getMessage.contains("OPERATION_CANCELED"), s"Unexpected exception: $e2")
    } finally {
      // Always release the background interruptor. If an assertion above fails, this prevents the
      // interruptor Future from continuing to call interruptAll() and canceling operations of the
      // subsequent tests in this suite (which previously caused cascading OPERATION_CANCELED
      // failures across the whole suite).
      finished = true
    }
    assert(awaitResult(interruptor, 10.seconds))
    assert(interrupted.length == 2, s"Interrupted operations: $interrupted.")
  }

  test("interrupt all - streaming queries") {
    val q1 = spark.readStream
      .format("rate")
      .option("rowsPerSecond", 1)
      .load()
      .writeStream
      .format("console")
      .start()

    val q2 = spark.readStream
      .format("rate")
      .option("rowsPerSecond", 1)
      .load()
      .writeStream
      .format("console")
      .start()

    assert(q1.isActive)
    assert(q2.isActive)

    val interrupted = spark.interruptAll()

    q1.awaitTermination(timeoutMs = 20 * 1000)
    q2.awaitTermination(timeoutMs = 20 * 1000)
    assert(!q1.isActive)
    assert(!q2.isActive)
    assert(interrupted.length == 2, s"Interrupted operations: $interrupted.")
  }

  test("interrupt tag") {
    val session = spark
    import session.implicits._

    // global ExecutionContext has only 2 threads in Apache Spark CI
    // create own thread pool for four Futures used in this test
    val numThreads = 4
    val fpool = Executors.newFixedThreadPool(numThreads)
    val executionContext = ExecutionContext.fromExecutorService(fpool)

    val q1 = Future {
      assert(spark.getTags() == Set())
      spark.addTag("two")
      assert(spark.getTags() == Set("two"))
      spark.clearTags() // check that clearing all tags works
      assert(spark.getTags() == Set())
      spark.addTag("one")
      assert(spark.getTags() == Set("one"))
      try {
        spark
          .range(start = 0, end = 10, step = 1, numPartitions = 2)
          .map(n => {
            Thread.sleep(40000); n
          })
          .collect()
      } finally {
        spark.clearTags() // clear for the case of thread reuse by another Future
      }
    }(executionContext)
    val q2 = Future {
      assert(spark.getTags() == Set())
      spark.addTag("one")
      spark.addTag("two")
      spark.addTag("one")
      spark.addTag("two") // duplicates shouldn't matter
      assert(spark.getTags() == Set("one", "two"))
      try {
        spark
          .range(start = 0, end = 10, step = 1, numPartitions = 2)
          .map(n => {
            Thread.sleep(40000); n
          })
          .collect()
      } finally {
        spark.clearTags() // clear for the case of thread reuse by another Future
      }
    }(executionContext)
    val q3 = Future {
      assert(spark.getTags() == Set())
      spark.addTag("foo")
      spark.removeTag("foo")
      assert(spark.getTags() == Set()) // check that remove works removing the last tag
      spark.addTag("two")
      assert(spark.getTags() == Set("two"))
      try {
        spark
          .range(start = 0, end = 10, step = 1, numPartitions = 2)
          .map(n => {
            Thread.sleep(40000); n
          })
          .collect()
      } finally {
        spark.clearTags() // clear for the case of thread reuse by another Future
      }
    }(executionContext)
    val q4 = Future {
      assert(spark.getTags() == Set())
      spark.addTag("one")
      spark.addTag("two")
      spark.addTag("two")
      assert(spark.getTags() == Set("one", "two"))
      spark.removeTag("two") // check that remove works, despite duplicate add
      assert(spark.getTags() == Set("one"))
      try {
        spark
          .range(start = 0, end = 10, step = 1, numPartitions = 2)
          .map(n => {
            Thread.sleep(40000); n
          })
          .collect()
      } finally {
        spark.clearTags() // clear for the case of thread reuse by another Future
      }
    }(executionContext)
    val interrupted = mutable.ListBuffer[String]()

    // q2 and q3 should be cancelled
    interrupted.clear()
    eventually(timeout(1.minute), interval(1.seconds)) {
      val ids = spark.interruptTag("two")
      interrupted ++= ids
      assert(interrupted.length == 2, s"Interrupted operations: $interrupted.")
    }
    val e2 = intercept[SparkException] {
      awaitResult(q2, 1.minute)
    }
    assert(e2.getCause.getMessage contains "OPERATION_CANCELED")
    val e3 = intercept[SparkException] {
      awaitResult(q3, 1.minute)
    }
    assert(e3.getCause.getMessage contains "OPERATION_CANCELED")
    assert(interrupted.length == 2, s"Interrupted operations: $interrupted.")

    // q1 and q4 should be cancelled
    interrupted.clear()
    eventually(timeout(1.minute), interval(1.seconds)) {
      val ids = spark.interruptTag("one")
      interrupted ++= ids
      assert(interrupted.length == 2, s"Interrupted operations: $interrupted.")
    }
    val e1 = intercept[SparkException] {
      awaitResult(q1, 1.minute)
    }
    assert(e1.getCause.getMessage contains "OPERATION_CANCELED")
    val e4 = intercept[SparkException] {
      awaitResult(q4, 1.minute)
    }
    assert(e4.getCause.getMessage contains "OPERATION_CANCELED")
    assert(interrupted.length == 2, s"Interrupted operations: $interrupted.")
  }

  test("interrupt tag - streaming query") {
    spark.addTag("foo")
    val q1 = spark.readStream
      .format("rate")
      .option("rowsPerSecond", 1)
      .load()
      .writeStream
      .format("console")
      .start()
    assert(spark.getTags() == Set("foo"))

    spark.addTag("bar")
    val q2 = spark.readStream
      .format("rate")
      .option("rowsPerSecond", 1)
      .load()
      .writeStream
      .format("console")
      .start()
    assert(spark.getTags() == Set("foo", "bar"))

    spark.clearTags()

    spark.addTag("zoo")
    val q3 = spark.readStream
      .format("rate")
      .option("rowsPerSecond", 1)
      .load()
      .writeStream
      .format("console")
      .start()
    assert(spark.getTags() == Set("zoo"))

    assert(q1.isActive)
    assert(q2.isActive)
    assert(q3.isActive)

    val interrupted = spark.interruptTag("foo")

    q1.awaitTermination(timeoutMs = 20 * 1000)
    q2.awaitTermination(timeoutMs = 20 * 1000)
    assert(!q1.isActive)
    assert(!q2.isActive)
    assert(q3.isActive)
    assert(interrupted.length == 2, s"Interrupted operations: $interrupted.")
  }

  test("progress is available for the spark result") {
    spark
      .range(10000)
      .repartition(1000)
      .withResult { result =>
        assert(result.length == 10000)
        assert(result.progress.stages.map(_.numTasks).sum > 100)
        assert(result.progress.stages.map(_.completedTasks).sum > 100)
      }
  }

  test("interrupt operation") {
    val session = spark
    import session.implicits._

    spark
      .range(10)
      .map(n => {
        Thread.sleep(5000); n
      })
      .withResult { result =>
        // cancel
        val operationId = result.operationId
        val canceledId = spark.interruptOperation(operationId)
        assert(canceledId == Seq(operationId))
        // and check that it got canceled
        val e = intercept[SparkException] {
          result.toArray
        }
        assert(e.getMessage contains "OPERATION_CANCELED")
      }
  }

  test("option propagation") {
    val remote = s"sc://localhost:$serverPort"
    val session1 = SparkSession
      .builder()
      .remote(remote)
      .config("foo", 12L)
      .config("bar", value = true)
      .config("bob", 12.0)
      .config("heading", "north")
      .getOrCreate()
    assert(session1.conf.get("foo") == "12")
    assert(session1.conf.get("bar") == "true")
    assert(session1.conf.get("bob") == String.valueOf(12.0))
    assert(session1.conf.get("heading") == "north")

    // Check if new options are applied to an existing session.
    val session2 = SparkSession
      .builder()
      .remote(remote)
      .config("heading", "south")
      .getOrCreate()
    assert(session2 == session1)
    assert(session2.conf.get("heading") == "south")

    // Create a completely different session, confs are not support to leak.
    val session3 = SparkSession
      .builder()
      .remote(remote)
      .config(Map("foo" -> "13", "baar" -> "false", "heading" -> "east"))
      .create()
    assert(session3 != session1)
    assert(session3.conf.get("foo") == "13")
    assert(session3.conf.get("baar") == "false")
    assert(session3.conf.getOption("bob").isEmpty)
    assert(session3.conf.get("heading") == "east")

    // Try to set a static conf.
    intercept[Exception] {
      SparkSession
        .builder()
        .remote(remote)
        .config("spark.sql.globalTempDatabase", "not_gonna_happen")
        .create()
    }
  }

  test("addArtifact invalidates a server-closed session") {
    val session = SparkSession.builder().remote(s"sc://localhost:$serverPort").create()
    try {
      assert(session.client.validateSession(5))
      session.client.releaseSession()
      assert(session.client.isSessionValid)

      val error = intercept[SparkException] {
        session.addArtifact(Array[Byte](1), "example.class")
      }
      assert(error.getMessage.contains("[INVALID_HANDLE.SESSION_CLOSED]"))
      assert(!session.client.isSessionValid)
    } finally {
      session.close()
    }
  }

  test("SPARK-47986: get or create after session changed") {
    val remote = s"sc://localhost:$serverPort"

    SparkSession.clearDefaultSession()
    SparkSession.clearActiveSession()

    val session1 = SparkSession
      .builder()
      .remote(remote)
      .getOrCreate()

    assert(session1 eq SparkSession.getActiveSession.get)
    assert(session1 eq SparkSession.getDefaultSession.get)
    assert(session1.range(3).collect().length == 3)

    session1.client.hijackServerSideSessionIdForTesting("-testing")

    val e = intercept[SparkException] {
      session1.range(3).analyze
    }

    assert(e.getMessage.contains("[INVALID_HANDLE.SESSION_CHANGED]"))
    assert(e.getSqlState == "08003")
    assert(!session1.client.isSessionValid)
    assert(SparkSession.getActiveSession.isEmpty)
    assert(SparkSession.getDefaultSession.isEmpty)

    val session2 = SparkSession
      .builder()
      .remote(remote)
      .getOrCreate()

    assert(session1 ne session2)
    assert(session2.client.isSessionValid)
    assert(session2 eq SparkSession.getActiveSession.get)
    assert(session2 eq SparkSession.getDefaultSession.get)
    assert(session2.range(3).collect().length == 3)
  }

  test("SPARK-48810: session.stop should not throw when the session is invalid") {
    val remote = s"sc://localhost:$serverPort"

    SparkSession.clearDefaultSession()
    SparkSession.clearActiveSession()

    val session = SparkSession
      .builder()
      .remote(remote)
      .getOrCreate()

    session.range(3).collect()

    session.hijackServerSideSessionIdForTesting("-testing")

    // no error is thrown here.
    session.stop()
  }

  test("executeCommand") {
    val df = spark.executeCommand(
      "org.apache.spark.sql.sources.FakeCommandRunner",
      "command",
      Map("one" -> "1", "two" -> "2"))
    assert(df.as(StringEncoder).collect().toSet == Set("one", "two"))
  }

  test("dataframes with cached local relations succeed - changing values") {
    val rowSize = 1000
    val rowCount = 64 * 1000
    val suffix = "abcdef"
    val str = scala.util.Random.alphanumeric.take(rowSize).mkString + suffix
    val data = Seq.tabulate(rowCount)(i => (i, str))
    for (_ <- 0 until 2) {
      val df = spark.createDataFrame(data)
      assert(df.count() === rowCount)
      assert(!df.filter(df("_2").endsWith(suffix)).isEmpty)
    }
  }

  test("dataframes with cached local relations succeed - same values") {
    val rowSize = 1000
    val rowCount = 64 * 1000
    val suffix = "abcdef"
    val str = scala.util.Random.alphanumeric.take(rowSize).mkString + suffix
    val data = Seq.tabulate(rowCount)(_ => (0, str))
    for (_ <- 0 until 2) {
      val df = spark.createDataFrame(data)
      assert(df.count() === rowCount)
      assert(!df.filter(df("_2").endsWith(suffix)).isEmpty)
    }
  }

  test("large local relation size limit exceeded") {
    // Set a low limit so we don't need to create a huge dataset
    val conf_key = "spark.sql.session.localRelationSizeLimit"
    val originalLimit = spark.conf.get(conf_key)
    try {
      val newLimit = (50 * 1024 * 1024).toString
      spark.conf.set(conf_key, newLimit)
      val rowSize = 1000
      val rowCount = 64 * 1000
      val suffix = "abcdef"
      val str = scala.util.Random.alphanumeric.take(rowSize).mkString + suffix
      val data = Seq.tabulate(rowCount)(i => (i, str))

      val e = intercept[Exception] {
        val df = spark.createDataFrame(data)
        df.count()
      }
      assert(e.getMessage.contains("LOCAL_RELATION_SIZE_LIMIT_EXCEEDED"))
      assert(e.getMessage.contains(newLimit))
    } finally {
      spark.conf.set(conf_key, originalLimit)
    }
  }
}
