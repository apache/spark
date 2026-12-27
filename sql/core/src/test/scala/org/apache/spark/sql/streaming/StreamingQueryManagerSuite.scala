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

package org.apache.spark.sql.streaming

import java.io.File
import java.util.concurrent.CountDownLatch

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future
import scala.util.Random
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path
import org.scalatest.concurrent.PatienceConfiguration.Timeout
import org.scalatest.time.Span
import org.scalatest.time.SpanSugar._

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, DataFrame, Dataset, Encoders, Row}
import org.apache.spark.sql.catalyst.expressions.{Contains, IsNotNull, RLike}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, Project}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2ScanRelation
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog,
  OffsetSeqMetadata, OffsetSeqMetadataV2}
import org.apache.spark.sql.execution.streaming.runtime._
import org.apache.spark.sql.functions.{col, rand, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.util.BlockingSource
import org.apache.spark.sql.types.{CharType, Metadata}
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.util.Utils

@SlowSQLTest
class StreamingQueryManagerSuite extends StreamTest {

  import AwaitTerminationTester._
  import testImplicits._

  override val streamingTimeout = 20.seconds

  private def rewriteOffsetLogConf(
      checkpoint: File)(f: Map[String, String] => Map[String, String]): Unit = {
    val offsetsPath = new File(checkpoint, "offsets").getCanonicalPath
    val offsetLog = new OffsetSeqLog(spark, offsetsPath)
    val (batchId, offsetSeq) = offsetLog.getLatest().getOrElse {
      fail("Missing offset log entry")
    }
    val updatedMetadata = offsetSeq.metadataOpt.map {
      case m: OffsetSeqMetadata => m.copy(conf = f(m.conf))
      case m: OffsetSeqMetadataV2 => m.copy(conf = f(m.conf))
    }
    val updatedOffsetSeq = offsetSeq match {
      case o: OffsetSeq =>
        o.copy(metadataOpt = updatedMetadata.map(_.asInstanceOf[OffsetSeqMetadata]))
      case o: OffsetMap =>
        o.copy(metadata = updatedMetadata.map(_.asInstanceOf[OffsetSeqMetadataV2]).get)
    }
    val hadoopConf = spark.sessionState.newHadoopConf()
    val batchFile = new Path(offsetsPath, batchId.toString)
    assert(batchFile.getFileSystem(hadoopConf).delete(batchFile, false))
    assert(offsetLog.add(batchId, updatedOffsetSeq))
  }

  override def beforeEach(): Unit = {
    super.beforeEach()
    assert(spark.streams.active.isEmpty)
    spark.streams.resetTerminated()
  }

  override def afterEach(): Unit = {
    try {
      assert(spark.streams.active.isEmpty)
      spark.streams.resetTerminated()
    } finally {
      super.afterEach()
    }
  }

  test("streaming EXCEPT compatibility defaults to legacy behavior for old checkpoints") {
    withTempDir { checkpointDir =>
      val input = MemoryStream[Int]
      val result = input.toDS().except(Seq(100).toDS())
      val checkpointLocation = checkpointDir.getCanonicalPath
      val output = ArrayBuffer.empty[Int]

      def startQuery(): StreamingQuery = result.writeStream
        .outputMode("update")
        .foreachBatch { (batch: Dataset[Int], _: Long) =>
          output ++= batch.collect()
          ()
        }
        .option("checkpointLocation", checkpointLocation)
        .start()

      withSQLConf(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "true") {
        val query = startQuery()
        try {
          input.addData(1)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
      }

      rewriteOffsetLogConf(checkpointDir)(
        _ - SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key)

      withSQLConf(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "false") {
        val query = startQuery()
        try {
          input.addData(2)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
        assert(!spark.conf.get(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME))
      }

      assert(output.sorted === Seq(1, 2))
    }
  }

  test("streaming EXCEPT compatibility restores false from the checkpoint") {
    withTempDir { checkpointDir =>
      val input = MemoryStream[Int]
      val result = input.toDS().except(Seq(100).toDS())
      val checkpointLocation = checkpointDir.getCanonicalPath

      def startQuery(): StreamingQuery = result.writeStream
        .outputMode("update")
        .foreachBatch { (batch: Dataset[Int], _: Long) =>
          batch.collect()
          ()
        }
        .option("checkpointLocation", checkpointLocation)
        .start()

      withSQLConf(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "true") {
        val query = startQuery()
        try {
          input.addData(1)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
      }

      rewriteOffsetLogConf(checkpointDir)(_.updated(
        SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key, "false"))

      withSQLConf(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "true") {
        val error = intercept[AnalysisException](startQuery())
        assert(error.getMessage.contains(
          "Except on a streaming DataFrame/Dataset on the left is not supported"))
        assert(spark.conf.get(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME))
      }
    }
  }

  test("SPARK-61972: a restored streaming query keeps the CHAR padding of its set operations") {
    val key = SQLConf.LEGACY_NO_CHAR_WIDENING_IN_SET_OPERATIONS.key
    def charColumn(input: MemoryStream[String], length: Int): DataFrame = input.toDF()
      .select(col("value").as("c", CharVarcharUtils.withRawType(Metadata.empty, CharType(length))))
    // Adds a value to `input` and returns the rows of the batch of a query with an aggregation.
    def run(result: => DataFrame, input: MemoryStream[String], checkpoint: File): Seq[Row] = {
      val output = ArrayBuffer.empty[Row]
      val query = result.writeStream
        .outputMode("update")
        .foreachBatch { (batch: DataFrame, _: Long) =>
          output ++= batch.collect()
          ()
        }
        .option("checkpointLocation", checkpoint.getCanonicalPath)
        .start()
      try {
        input.addData("b")
        query.processAllAvailable()
      } finally {
        query.stop()
      }
      output.toSeq
    }
    val padded = "b" + " ".repeat(4)

    // A query written as one SQL statement is analyzed again with the value of the checkpoint,
    // which for a checkpoint that predates the flag is true.
    withTempDir { checkpoint =>
      withTempView("s3", "s5") {
        val in3 = MemoryStream[String]
        val in5 = MemoryStream[String]
        charColumn(in3, 3).createOrReplaceTempView("s3")
        charColumn(in5, 5).createOrReplaceTempView("s5")
        def result: DataFrame = spark.sql("SELECT c, count(*) FROM " +
          "(SELECT c FROM s3 UNION ALL SELECT c FROM s5) GROUP BY c")
        withSQLConf(key -> "true") {
          assert(run(result, in3, checkpoint) === Seq(Row("b", 1)))
        }
        rewriteOffsetLogConf(checkpoint)(_ - key)
        assert(run(result, in3, checkpoint) === Seq(Row("b", 2)))
      }
    }

    // A Classic DataFrame is analyzed when it is built, so the query fails to start.
    withTempDir { checkpoint =>
      val in3 = MemoryStream[String]
      val in5 = MemoryStream[String]
      def result: DataFrame = charColumn(in3, 3).union(charColumn(in5, 5)).groupBy("c").count()
      withSQLConf(key -> "true") {
        assert(run(result, in3, checkpoint) === Seq(Row("b", 1)))
      }
      rewriteOffsetLogConf(checkpoint)(_ - key)
      checkError(
        exception = intercept[AnalysisException](run(result, in3, checkpoint)),
        condition = "STREAMING_SET_OPERATION_CHAR_PADDING_CHANGED",
        parameters = Map("config" -> ("\"" + key + "\""), "recordedValue" -> "\"true\""))
      withSQLConf(key -> "true") {
        assert(run(result, in3, checkpoint) === Seq(Row("b", 2)))
      }
    }

    // A query started with the padding records it, and keeps it when it is restarted.
    withTempDir { checkpoint =>
      val in3 = MemoryStream[String]
      val in5 = MemoryStream[String]
      def result: DataFrame = charColumn(in3, 3).union(charColumn(in5, 5)).groupBy("c").count()
      assert(run(result, in3, checkpoint) === Seq(Row(padded, 1)))
      val offsetLog = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
      val metadata = offsetLog.getLatest().get._2.metadataOpt.get
      assert(OffsetSeqMetadata.readValue(
        metadata, SQLConf.LEGACY_NO_CHAR_WIDENING_IN_SET_OPERATIONS) === "false")
      assert(run(result, in3, checkpoint) === Seq(Row(padded, 2)))
    }
  }

  test("SPARK-60632: regex pattern cost estimate version 0 for old checkpoints") {
    withTempDir { checkpointDir =>
      val input = MemoryStream[String]
      // `NOT` caches whether its child is expensive, and both queries share this plan.
      val result = input.toDF().select($"value", !$"value".rlike("^1") as "p").where($"p")

      def run(data: String): Boolean = {
        val query = result.writeStream
          .format("noop")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .start()
        try {
          input.addData(data)
          query.processAllAvailable()
          // Whether the filter stays above the projection.
          query.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution.optimizedPlan
            .exists {
              case Filter(_, _: Project) => true
              case _ => false
            }
        } finally {
          query.stop()
        }
      }

      assert(!run("a"))
      rewriteOffsetLogConf(checkpointDir)(_ - SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key)
      assert(run("b"))
    }
  }

  test("SPARK-60844: RLIKE rewrite keeps predicate placement across streaming restarts") {
    withSQLConf(
        SQLConf.RLIKE_SIMPLIFICATION_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      Seq("0", "1", "2").foreach { version =>
        withTempDir { checkpointDir =>
          val left = MemoryStream[(Int, String)]
          val right = MemoryStream[(Int, String)]
          // The nondeterministic conjunct keeps a non-total RLIKE above the join.
          val df = left.toDF().toDF("key", "leftText")
            .join(right.toDF().toDF("key", "rightText"), "key")
            .where(rand(0) < 0.5 && $"leftText".rlike("foo"))
            .select($"key", $"leftText")
          val checkpoint = checkpointDir.getCanonicalPath

          def assertPredicatePlacement(checkpointVersion: String): AssertOnQuery =
            AssertOnQuery { query =>
              val filters = query.lastExecution.optimizedPlan.collect {
                case filter: Filter => filter
              }
              if (checkpointVersion == "2") {
                // Contains is total, so it moves below the join while rand stays above it.
                assert(filters.exists(filter => filter.child.isInstanceOf[Join] &&
                  !filter.condition.exists(_.isInstanceOf[RLike]) &&
                  !filter.condition.exists(_.isInstanceOf[Contains])))
                assert(filters.exists(filter =>
                  filter.condition.exists(_.isInstanceOf[Contains]) &&
                    !filter.condition.exists(_.isInstanceOf[RLike])))
              } else {
                assert(filters.exists(filter => filter.child.isInstanceOf[Join] &&
                  filter.condition.exists(_.isInstanceOf[RLike])))
              }
              true
            }

          testStream(df)(
            StartStream(
              checkpointLocation = checkpoint,
              additionalConfs = Map(SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> version)),
            MultiAddData(left, (1, "foo"))(right, (1, "right")),
            ProcessAllAvailable(),
            assertPredicatePlacement(version),
            StopStream)

          if (version == "0") {
            rewriteOffsetLogConf(checkpointDir)(_ - SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key)
          }

          testStream(df)(
            StartStream(
              checkpointLocation = checkpoint,
              additionalConfs = Map(SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> "2")),
            MultiAddData(left, (2, "bar"))(right, (2, "right")),
            ProcessAllAvailable(),
            assertPredicatePlacement(version),
            StopStream)
        }
      }
    }
  }

  test("SPARK-60844: checkpoint keeps RLIKE simplification disabled when restart enables it") {
    withTempDir { checkpointDir =>
      val left = MemoryStream[(Int, String)]
      val right = MemoryStream[(Int, String)]
      val alwaysTrue = udf(() => true).asNondeterministic()
      // The nondeterministic conjunct keeps RLIKE above the join, so a nonmatching row enters
      // state. Enabling the rewrite on restart must not push Contains below the join and emit it.
      val df = left.toDF().toDF("key", "leftText")
        .join(right.toDF().toDF("key", "rightText"), "key")
        .where(alwaysTrue() && $"leftText".rlike("foo"))
        .select($"key", $"leftText", $"rightText")
      val checkpoint = checkpointDir.getCanonicalPath

      testStream(df)(
        StartStream(
          checkpointLocation = checkpoint,
          additionalConfs = Map(
            SQLConf.RLIKE_SIMPLIFICATION_ENABLED.key -> "false",
            SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> "2",
            SQLConf.SHUFFLE_PARTITIONS.key -> "1")),
        MultiAddData(left, (1, "baz"))(right, (1, "r1")),
        ProcessAllAvailable(),
        CheckNewAnswer(),
        StopStream,
        StartStream(
          checkpointLocation = checkpoint,
          additionalConfs = Map(
            SQLConf.RLIKE_SIMPLIFICATION_ENABLED.key -> "true",
            SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> "2",
            SQLConf.SHUFFLE_PARTITIONS.key -> "1")),
        AddData(right, (1, "r2")),
        ProcessAllAvailable(),
        CheckNewAnswer(),
        StopStream)
    }
  }

  test("SPARK-60844: RLIKE rewrite preserves checkpoint nullability inference across restarts") {
    withSQLConf(
        SQLConf.RLIKE_SIMPLIFICATION_ENABLED.key -> "true",
        SQLConf.STATEFUL_OPERATOR_ALWAYS_NULLABLE_OUTPUT.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      Seq("0", "1", "2").foreach { version =>
        withTempDir { checkpointDir =>
          val left = MemoryStream[(Int, String)]
          val right = MemoryStream[(Int, String)]
          // The alternation verifies that the rewrite retains RLIKE's inferred IsNotNull.
          val df = left.toDF().toDF("key", "leftText")
            .join(right.toDF().toDF("key", "rightText"), "key")
            .where($"leftText".rlike("foo|bar"))
            .select($"key", $"leftText")
          val checkpoint = checkpointDir.getCanonicalPath

          def assertNullabilityInference(checkpointVersion: String): AssertOnQuery =
            AssertOnQuery { query =>
              val plan = query.lastExecution.optimizedPlan
              if (checkpointVersion == "2") {
                assert(plan.exists {
                  case Filter(condition, _) =>
                    condition.exists(_.isInstanceOf[Contains]) &&
                      !condition.exists(_.isInstanceOf[RLike]) &&
                      condition.exists(_.isInstanceOf[IsNotNull])
                  case _ => false
                })
              } else {
                assert(plan.exists {
                  case Filter(condition, _) if condition.exists(_.isInstanceOf[RLike]) =>
                    condition.exists(_.isInstanceOf[IsNotNull])
                  case _ => false
                })
              }
              true
            }

          testStream(df)(
            StartStream(
              checkpointLocation = checkpoint,
              additionalConfs = Map(SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> version)),
            AddData(left, (1, "foo"), (2, "bar"), (3, "baz")),
            ProcessAllAvailable(),
            assertNullabilityInference(version),
            StopStream)

          if (version == "0") {
            rewriteOffsetLogConf(checkpointDir)(_ - SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key)
          }

          testStream(df)(
            StartStream(
              checkpointLocation = checkpoint,
              additionalConfs = Map(SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION.key -> "2")),
            MultiAddData(left, (4, "bar"))(
              right, (1, "right1"), (2, "right2"), (3, "right3"), (4, "right4")),
            CheckNewAnswer((1, "foo"), (2, "bar"), (4, "bar")),
            assertNullabilityInference(version),
            StopStream)
        }
      }
    }
  }

  test("streaming EXCEPT compatibility uses the query session checkpoint location") {
    withTempDir { checkpointRoot =>
      withTempDir { otherCheckpointRoot =>
        val querySession = spark.cloneSession()
        val otherSession = spark.cloneSession()
        val input = MemoryStream(Encoders.scalaInt, querySession)
        val static = querySession.createDataset(Seq(100))(Encoders.scalaInt)
        val result = input.toDS().except(static)
        val output = ArrayBuffer.empty[Int]

        querySession.conf.set(SQLConf.CHECKPOINT_LOCATION.key, checkpointRoot.getCanonicalPath)
        otherSession.conf.set(
          SQLConf.CHECKPOINT_LOCATION.key, otherCheckpointRoot.getCanonicalPath)

        def startQuery(): StreamingQuery = result.writeStream
          .queryName("streaming-except")
          .outputMode("update")
          .foreachBatch { (batch: Dataset[Int], _: Long) =>
            output ++= batch.collect()
            ()
          }
          .start()

        querySession.conf.set(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key, true)
        val firstQuery = startQuery()
        try {
          input.addData(1)
          firstQuery.processAllAvailable()
        } finally {
          firstQuery.stop()
        }

        querySession.conf.set(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key, false)
        val secondQuery = otherSession.withActive(startQuery())
        try {
          input.addData(2)
          secondQuery.processAllAvailable()
        } finally {
          secondQuery.stop()
        }

        assert(output.sorted === Seq(1, 2))
        assert(!querySession.conf.get(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME))
      }
    }
  }

  test("streaming EXCEPT reuses the generated checkpoint location during analysis") {
    withTempDir { checkpointRoot =>
      val input = MemoryStream[Int]
      val result = input.toDS().except(Seq(100).toDS())

      withSQLConf(
          SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "true",
          SQLConf.CHECKPOINT_LOCATION.key -> checkpointRoot.getCanonicalPath) {
        val query = result.writeStream
          .outputMode("update")
          .foreachBatch { (batch: Dataset[Int], _: Long) =>
            batch.collect()
            ()
          }
          .start()
        try {
          input.addData(1)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
      }

      assert(checkpointRoot.listFiles().count(_.isDirectory) === 1)
    }
  }

  test("SPARK-60885: avoidDoubleFilterEval is read from the offset log") {
    val key = SQLConf.AVOID_DOUBLE_FILTER_EVAL.key
    val left = MemoryStream[(Int, Int)]
    val right = MemoryStream[(Int, Int)]
    val expensive = udf((value: Int) => value)
    // With the conf on, the filter stays above the join and the left state also keeps the rows
    // failing it. Turning it off would push the filter under the join, so those rows would join.
    val df = left.toDF().toDF("key", "leftValue")
      .join(right.toDF().toDF("key", "rightValue"), "key")
      .select($"key", expensive($"leftValue").as("result"), $"rightValue")
      .where($"result" > 0)

    withTempDir { dir =>
      withSQLConf(key -> "true", SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
        testStream(df)(
          StartStream(checkpointLocation = dir.getCanonicalPath),
          AddData(left, (1, -1), (2, 10)),
          CheckNewAnswer(),
          StopStream,
          StartStream(
            checkpointLocation = dir.getCanonicalPath,
            additionalConfs = Map(key -> "false")),
          AddData(right, (1, 100), (2, 200)),
          CheckNewAnswer((2, 10, 200)))
      }
    }
  }

  testQuietly("listing") {
    val (m1, ds1) = makeDataset
    val (m2, ds2) = makeDataset
    val (m3, ds3) = makeDataset

    withQueriesOn(ds1, ds2, ds3) { queries =>
      require(queries.size === 3)
      assert(spark.streams.active.toSet === queries.toSet)
      val (q1, q2, q3) = (queries(0), queries(1), queries(2))

      assert(spark.streams.get(q1.id).eq(q1))
      assert(spark.streams.get(q2.id).eq(q2))
      assert(spark.streams.get(q3.id).eq(q3))
      assert(spark.streams.get(java.util.UUID.randomUUID()) === null) // non-existent id
      q1.stop()

      assert(spark.streams.active.toSet === Set(q2, q3))
      assert(spark.streams.get(q1.id) === null)
      assert(spark.streams.get(q2.id).eq(q2))

      m2.addData(0)   // q2 should terminate with error

      eventually(Timeout(streamingTimeout)) {
        require(!q2.isActive)
        require(q2.exception.isDefined)
        assert(spark.streams.get(q2.id) === null)
        assert(spark.streams.active.toSet === Set(q3))
      }
    }
  }

  testRetry("awaitAnyTermination without timeout and resetTerminated") {
    val datasets = Seq.fill(5)(makeDataset._2)
    withQueriesOn(datasets: _*) { queries =>
      require(queries.size === datasets.size)
      assert(spark.streams.active.toSet === queries.toSet)

      // awaitAnyTermination should be blocking
      testAwaitAnyTermination(ExpectBlocked)

      // Stop a query asynchronously and see if it is reported through awaitAnyTermination
      val q1 = stopRandomQueryAsync(stopAfter = 100.milliseconds, withError = false)
      testAwaitAnyTermination(ExpectNotBlocked)
      require(!q1.isActive) // should be inactive by the time the prev awaitAnyTerm returned

      // All subsequent calls to awaitAnyTermination should be non-blocking
      testAwaitAnyTermination(ExpectNotBlocked)

      // Resetting termination should make awaitAnyTermination() blocking again
      spark.streams.resetTerminated()
      testAwaitAnyTermination(ExpectBlocked)

      // Terminate a query asynchronously with exception and see awaitAnyTermination throws
      // the exception
      val q2 = stopRandomQueryAsync(100.milliseconds, withError = true)
      testAwaitAnyTermination(ExpectException[SparkException]())
      require(!q2.isActive) // should be inactive by the time the prev awaitAnyTerm returned

      // All subsequent calls to awaitAnyTermination should throw the exception
      testAwaitAnyTermination(ExpectException[SparkException]())

      // Resetting termination should make awaitAnyTermination() blocking again
      spark.streams.resetTerminated()
      testAwaitAnyTermination(ExpectBlocked)

      // Terminate multiple queries, one with failure and see whether awaitAnyTermination throws
      // the exception
      val q3 = stopRandomQueryAsync(10.milliseconds, withError = false)
      testAwaitAnyTermination(ExpectNotBlocked)
      require(!q3.isActive)
      val q4 = stopRandomQueryAsync(10.milliseconds, withError = true)
      eventually(Timeout(streamingTimeout)) { require(!q4.isActive) }
      // After q4 terminates with exception, awaitAnyTerm should start throwing exception
      testAwaitAnyTermination(ExpectException[SparkException]())
    }
  }

  testQuietly("awaitAnyTermination with timeout and resetTerminated") {
    val datasets = Seq.fill(6)(makeDataset._2)
    withQueriesOn(datasets: _*) { queries =>
      require(queries.size === datasets.size)
      assert(spark.streams.active.toSet === queries.toSet)

      // awaitAnyTermination should be blocking or non-blocking depending on timeout values
      testAwaitAnyTermination(
        ExpectBlocked,
        awaitTimeout = 4.seconds,
        expectedReturnedValue = false,
        testBehaviorFor = 2.seconds)

      testAwaitAnyTermination(
        ExpectNotBlocked,
        awaitTimeout = 50.milliseconds,
        expectedReturnedValue = false,
        testBehaviorFor = 1.second)

      // Stop a query asynchronously within timeout and awaitAnyTerm should be unblocked
      val q1 = stopRandomQueryAsync(stopAfter = 100.milliseconds, withError = false)
      testAwaitAnyTermination(
        ExpectNotBlocked,
        awaitTimeout = 2.seconds,
        expectedReturnedValue = true,
        testBehaviorFor = 4.seconds)
      require(!q1.isActive) // should be inactive by the time the prev awaitAnyTerm returned

      // All subsequent calls to awaitAnyTermination should be non-blocking even if timeout is high
      testAwaitAnyTermination(
        ExpectNotBlocked, awaitTimeout = 4.seconds, expectedReturnedValue = true)

      // Resetting termination should make awaitAnyTermination() blocking again
      spark.streams.resetTerminated()
      testAwaitAnyTermination(
        ExpectBlocked,
        awaitTimeout = 4.seconds,
        expectedReturnedValue = false,
        testBehaviorFor = 1.second)

      // Terminate a query asynchronously with exception within timeout, awaitAnyTermination should
      // throws the exception
      val q2 = stopRandomQueryAsync(100.milliseconds, withError = true)
      testAwaitAnyTermination(
        ExpectException[SparkException](),
        awaitTimeout = 4.seconds,
        testBehaviorFor = 6.seconds)
      require(!q2.isActive) // should be inactive by the time the prev awaitAnyTerm returned

      // All subsequent calls to awaitAnyTermination should throw the exception
      testAwaitAnyTermination(
        ExpectException[SparkException](),
        awaitTimeout = 2.seconds,
        testBehaviorFor = 4.seconds)

      // Terminate a query asynchronously outside the timeout, awaitAnyTerm should be blocked
      spark.streams.resetTerminated()
      val q3 = stopRandomQueryAsync(2.seconds, withError = true)
      testAwaitAnyTermination(
        ExpectNotBlocked,
        awaitTimeout = 100.milliseconds,
        expectedReturnedValue = false,
        testBehaviorFor = 4.seconds)

      // After that query is stopped, awaitAnyTerm should throw exception
      eventually(Timeout(streamingTimeout)) { require(!q3.isActive) } // wait for query to stop
      // When `isActive` becomes `false`, `StreamingQueryManager` may not receive the error yet.
      // Hence, call `stop` to wait until the thread of `q3` exits so that we can ensure
      // `StreamingQueryManager` has already received the error.
      q3.stop()
      testAwaitAnyTermination(
        ExpectException[SparkException](),
        awaitTimeout = 100.milliseconds,
        testBehaviorFor = 4.seconds)


      // Terminate multiple queries, one with failure and see whether awaitAnyTermination throws
      // the exception
      spark.streams.resetTerminated()

      val q4 = stopRandomQueryAsync(10.milliseconds, withError = false)
      testAwaitAnyTermination(
        ExpectNotBlocked, awaitTimeout = 2.seconds, expectedReturnedValue = true)
      require(!q4.isActive)
      val q5 = stopRandomQueryAsync(10.milliseconds, withError = true)
      eventually(Timeout(streamingTimeout)) { require(!q5.isActive) }
      // When `isActive` becomes `false`, `StreamingQueryManager` may not receive the error yet.
      // Hence, call `stop` to wait until the thread of `q5` exits so that we can ensure
      // `StreamingQueryManager` has already received the error.
      q5.stop()
      // After q5 terminates with exception, awaitAnyTerm should start throwing exception
      testAwaitAnyTermination(ExpectException[SparkException](), awaitTimeout = 2.seconds)
    }
  }

  test("SPARK-18811: Source resolution should not block main thread") {
    failAfter(streamingTimeout) {
      BlockingSource.latch = new CountDownLatch(1)
      withTempDir { tempDir =>
        // if source resolution was happening on the main thread, it would block the start call,
        // now it should only be blocking the stream execution thread
        val sq = spark.readStream
          .format("org.apache.spark.sql.streaming.util.BlockingSource")
          .load()
          .writeStream
          .format("org.apache.spark.sql.streaming.util.BlockingSource")
          .option("checkpointLocation", tempDir.toString)
          .start()
        eventually(Timeout(streamingTimeout)) {
          assert(sq.status.message.contains("Initializing sources"))
        }
        BlockingSource.latch.countDown()
        sq.stop()
      }
    }
  }

  testQuietly("can't start a streaming query with the same name in the same session") {
    val ds1 = makeDataset._2
    val ds2 = makeDataset._2
    val queryName = "abc"

    val query1 = ds1.writeStream.format("noop").queryName(queryName).start()
    try {
      val e = intercept[IllegalArgumentException] {
        ds2.writeStream.format("noop").queryName(queryName).start()
      }
      assert(e.getMessage.contains("query with that name is already active"))
    } finally {
      query1.stop()
    }
  }

  testQuietly("can start a streaming query with the same name in a different session") {
    val session2 = spark.cloneSession()

    val ds1 = MemoryStream(Encoders.INT, spark).toDS()
    val ds2 = MemoryStream(Encoders.INT, session2).toDS()
    val queryName = "abc"

    val query1 = ds1.writeStream.format("noop").queryName(queryName).start()
    val query2 = ds2.writeStream.format("noop").queryName(queryName).start()

    query1.stop()
    query2.stop()
  }

  testQuietly("can't start multiple instances of the same streaming query in the same session") {
    withSQLConf(SQLConf.STREAMING_STOP_ACTIVE_RUN_ON_RESTART.key -> "false") {
      withTempDir { dir =>
        val (ms1, ds1) = makeDataset
        val (ms2, ds2) = makeDataset
        val chkLocation = new File(dir, "_checkpoint").getCanonicalPath
        val dataLocation = new File(dir, "data").getCanonicalPath

        val query1 = ds1.writeStream.format("parquet")
          .option("checkpointLocation", chkLocation).start(dataLocation)
        ms1.addData(1, 2, 3)
        try {
          val e = intercept[IllegalStateException] {
            ds2.writeStream.format("parquet")
              .option("checkpointLocation", chkLocation).start(dataLocation)
          }
          assert(e.getMessage.contains("same id"))
        } finally {
          spark.streams.active.foreach(_.stop())
        }
      }
    }
  }

  testQuietly("new instance of the same streaming query stops old query in the same session") {
    failAfter(90 seconds) {
      withSQLConf(SQLConf.STREAMING_STOP_ACTIVE_RUN_ON_RESTART.key -> "true") {
        withTempDir { dir =>
          val (ms1, ds1) = makeDataset
          val (ms2, ds2) = makeDataset
          val chkLocation = new File(dir, "_checkpoint").getCanonicalPath
          val dataLocation = new File(dir, "data").getCanonicalPath

          val query1 = ds1.writeStream.format("parquet")
            .option("checkpointLocation", chkLocation).start(dataLocation)
          ms1.addData(1, 2, 3)
          query1.processAllAvailable() // ensure offset log has been written

          val query2 = ds2.writeStream.format("parquet")
            .option("checkpointLocation", chkLocation).start(dataLocation)
          try {
            ms2.addData(1, 2, 3)
            query2.processAllAvailable()
            assert(spark.sharedState.activeStreamingQueries.get(query2.id) ===
              query2.asInstanceOf[StreamingQueryWrapper].streamingQuery,
              "The correct streaming query is not being tracked in global state")

            assert(!query1.isActive,
              "First query should have stopped before starting the second query")
          } finally {
            spark.streams.active.foreach(_.stop())
          }
        }
      }
    }
  }

  testQuietly(
    "can't start multiple instances of the same streaming query in the different sessions") {
    withSQLConf(SQLConf.STREAMING_STOP_ACTIVE_RUN_ON_RESTART.key -> "false") {
      withTempDir { dir =>
        val session2 = spark.cloneSession()

        val ms1 = MemoryStream(Encoders.INT, spark)
        val ds2 = MemoryStream(Encoders.INT, session2).toDS()
        val chkLocation = new File(dir, "_checkpoint").getCanonicalPath
        val dataLocation = new File(dir, "data").getCanonicalPath

        val query1 = ms1.toDS().writeStream.format("parquet")
          .option("checkpointLocation", chkLocation).start(dataLocation)
        ms1.addData(1, 2, 3)
        try {
          val e = intercept[IllegalStateException] {
            ds2.writeStream.format("parquet")
              .option("checkpointLocation", chkLocation).start(dataLocation)
          }
          assert(e.getMessage.contains("same id"))
        } finally {
          spark.streams.active.foreach(_.stop())
          session2.streams.active.foreach(_.stop())
        }
      }
    }
  }

  testQuietly(
    "new instance of the same streaming query stops old query in a different session") {
    failAfter(90 seconds) {
      withSQLConf(SQLConf.STREAMING_STOP_ACTIVE_RUN_ON_RESTART.key -> "true") {
        withTempDir { dir =>
          val session2 = spark.cloneSession()

          val ms1 = MemoryStream(Encoders.INT, spark)
          val ds2 = MemoryStream(Encoders.INT, session2).toDS()
          val chkLocation = new File(dir, "_checkpoint").getCanonicalPath
          val dataLocation = new File(dir, "data").getCanonicalPath

          val query1 = ms1.toDS().writeStream.format("parquet")
            .option("checkpointLocation", chkLocation).start(dataLocation)
          ms1.addData(1, 2, 3)
          query1.processAllAvailable() // ensure offset log has been written

          val query2 = ds2.writeStream.format("parquet")
            .option("checkpointLocation", chkLocation).start(dataLocation)
          try {
            ms1.addData(1, 2, 3)
            query2.processAllAvailable()
            assert(spark.sharedState.activeStreamingQueries.get(query2.id) ===
              query2.asInstanceOf[StreamingQueryWrapper].streamingQuery,
              "The correct streaming execution is not being tracked in global state")

            assert(!query1.isActive,
              "First query should have stopped before starting the second query")
          } finally {
            spark.streams.active.foreach(_.stop())
            session2.streams.active.foreach(_.stop())
          }
        }
      }
    }
  }

  /** Run a body of code by defining a query on each dataset */
  private def withQueriesOn(datasets: Dataset[_]*)(body: Seq[StreamingQuery] => Unit): Unit = {
    failAfter(streamingTimeout) {
      val queries = withClue("Error starting queries") {
        datasets.zipWithIndex.map { case (ds, i) =>
          var query: StreamingQuery = null
          try {
            val df = ds.toDF()
            val metadataRoot =
              Utils.createTempDir(namePrefix = "streaming.checkpoint").getCanonicalPath
            query =
              df.writeStream
                .format("memory")
                .queryName(s"query$i")
                .option("checkpointLocation", metadataRoot)
                .outputMode("append")
                .start()
          } catch {
            case NonFatal(e) =>
              if (query != null) query.stop()
              throw e
          }
          query
        }
      }
      try {
        body(queries)
      } finally {
        queries.foreach(_.stop())
      }
    }
  }

  /** Test the behavior of awaitAnyTermination */
  private def testAwaitAnyTermination(
      expectedBehavior: ExpectedBehavior,
      expectedReturnedValue: Boolean = false,
      awaitTimeout: Span = null,
      testBehaviorFor: Span = 4.seconds
    ): Unit = {

    def awaitTermFunc(): Unit = {
      if (awaitTimeout != null && awaitTimeout.toMillis > 0) {
        val returnedValue = spark.streams.awaitAnyTermination(awaitTimeout.toMillis)
        assert(returnedValue === expectedReturnedValue, "Returned value does not match expected")
      } else {
        spark.streams.awaitAnyTermination()
      }
    }

    AwaitTerminationTester.test(expectedBehavior, () => awaitTermFunc(), testBehaviorFor)
  }

  /** Stop a random active query either with `stop()` or with an error */
  private def stopRandomQueryAsync(stopAfter: Span, withError: Boolean): StreamingQuery = {
    // scalastyle:off executioncontextglobal
    import scala.concurrent.ExecutionContext.Implicits.global
    // scalastyle:on executioncontextglobal
    val activeQueries = spark.streams.active
    val queryToStop = activeQueries(Random.nextInt(activeQueries.length))
    Future {
      Thread.sleep(stopAfter.toMillis)
      if (withError) {
        logDebug(s"Terminating query ${queryToStop.name} with error")
        queryToStop.asInstanceOf[StreamingQueryWrapper].streamingQuery.logicalPlan.collect {
          case r: StreamingDataSourceV2ScanRelation =>
            r.stream.asInstanceOf[MemoryStream[Int]].addData(0)
        }
      } else {
        logDebug(s"Stopping query ${queryToStop.name}")
        queryToStop.stop()
      }
    }
    queryToStop
  }

  private def makeDataset: (MemoryStream[Int], Dataset[Int]) = {
    val inputData = MemoryStream[Int]
    val mapped = inputData.toDS().map(6 / _)
    (inputData, mapped)
  }
}
