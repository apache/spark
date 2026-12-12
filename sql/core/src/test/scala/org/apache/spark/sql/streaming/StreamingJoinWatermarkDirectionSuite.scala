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
import java.nio.file.Files

import org.apache.logging.log4j.Level

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf

class StreamingJoinWatermarkDirectionSuite extends StreamTest {
  import testImplicits._

  // The check runs when the query starts, before its first micro-batch, and the query is not
  // ready to take data then, so add the data before StartStream.
  private def expectRejection(messages: String*): StreamAction =
    ExpectFailure[AnalysisException](e => messages.foreach { message =>
      assert(e.getMessage.contains(message), e.getMessage)
    }, typeIsSuperClass = true)

  private val leftStateUnbounded =
    "without a watermark on the right input that bounds the state of the left input"

  // The left watermark would finalize left rows that a later right row can still match.
  private def joinWithoutRightWatermark(joinType: String = "left_outer")
      : (MemoryStream[(Int, Int)], MemoryStream[(Int, Int)], DataFrame) = {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val left = leftInput.toDF().toDF("lk", "t")
      .select($"lk", timestamp_seconds($"t").as("lt"))
      .withWatermark("lt", "10 seconds")
    val right = rightInput.toDF().toDF("rk", "t")
      .select($"rk", timestamp_seconds($"t").as("rt"))
    (leftInput, rightInput, left.join(right, expr("lk = rk AND lt = rt"), joinType)
      .select($"lk", $"lt".cast("long"), $"rt".cast("long")))
  }

  test("left outer join on event time needs a watermark on the right input") {
    val (leftInput, _, joined) = joinWithoutRightWatermark()
    testStream(joined)(
      AddData(leftInput, (1, 5)),
      StartStream(),
      expectRejection(leftStateUnbounded))
  }

  // No micro-batch runs without data, so only the check at start can stop the query.
  test("a rejected join stops the query when it starts, before any data arrives") {
    val (_, _, joined) = joinWithoutRightWatermark()
    testStream(joined)(
      StartStream(),
      expectRejection(leftStateUnbounded))
  }

  // The check does not depend on which input has data.
  Seq(("left_outer", "right"), ("full_outer", "left"), ("full_outer", "right")).foreach {
    case (joinType, inputWithData) =>
      test(s"$joinType join on event time without a right watermark is rejected when only the " +
          s"$inputWithData input has data in the first micro-batch") {
        val (leftInput, rightInput, joined) = joinWithoutRightWatermark(joinType)
        val addData = if (inputWithData == "left") {
          AddData(leftInput, (1, 5))
        } else {
          AddData(rightInput, (1, 5))
        }
        testStream(joined)(
          addData,
          StartStream(),
          expectRejection("without a watermark on the right input that bounds the state of the " +
            "left input"))
      }
  }

  test("the correctness check conf does not turn the rejection into a warning") {
    val (leftInput, _, joined) = joinWithoutRightWatermark()
    withSQLConf(SQLConf.STATEFUL_OPERATOR_CHECK_CORRECTNESS_ENABLED.key -> "false") {
      testStream(joined)(
        AddData(leftInput, (1, 5)),
        StartStream(),
        expectRejection(leftStateUnbounded))
    }
  }

  private val legacyConf = SQLConf.STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION.key

  // The test runs it as a query restarted from a checkpoint of an earlier version, which only
  // warns. If eviction stops losing this match, this test fails, and the check may be relaxed.
  test("left outer join on event time without a right watermark loses a match when only " +
      "warned") {
    val (leftInput, rightInput, joined) = joinWithoutRightWatermark()
    withSQLConf(legacyConf -> "true") {
      testStream(joined)(
        AddData(leftInput, (1, 5)),
        CheckNewAnswer(),
        // The left watermark moves to 10, so the join evicts (1, 5) and outputs it with NULLs.
        AddData(leftInput, (2, 20)),
        CheckNewAnswer(Row(1, 5L, null)),
        // Without a right watermark, this row is not late, but it finds no left row to match.
        AddData(rightInput, (1, 5)),
        CheckNewAnswer())
    }
  }

  private def hasDirectionWarning(logAppender: LogAppender): Boolean =
    logAppender.loggingEvents.exists { event =>
      event.getLevel == Level.WARN && event.getMessage.getFormattedMessage.contains(
        "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE")
    }

  // Rewrites every entry of the offset log of `checkpoint`.
  private def rewriteOffsetLog(checkpoint: File)(rewrite: String => String): Unit = {
    new File(checkpoint, "offsets").listFiles().foreach { file =>
      if (file.getName.endsWith(".crc")) {
        assert(file.delete())
      } else {
        Files.writeString(file.toPath, rewrite(Files.readString(file.toPath)))
      }
    }
  }

  // The checkpoint's value counts at a restart, whatever the session sets.
  test("a checkpoint that records the watermark direction check fails at restart") {
    withTempDir { checkpoint =>
      val (leftInput, _, joined) = joinWithoutRightWatermark()
      withSQLConf(legacyConf -> "true") {
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 5)),
          CheckNewAnswer(),
          StopStream)
      }
      // Record false, as a new checkpoint does by default.
      rewriteOffsetLog(checkpoint)(_.replace(s""""$legacyConf":"true"""",
        s""""$legacyConf":"false""""))
      withSQLConf(legacyConf -> "true") {
        val (restartedInput, _, restarted) = joinWithoutRightWatermark()
        testStream(restarted)(
          AddData(restartedInput, (1, 5), (2, 6)),
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          expectRejection(leftStateUnbounded))
      }
    }
  }

  test("a new query started with the legacy conf records it and only warns at restart") {
    withTempDir { checkpoint =>
      val (leftInput, _, joined) = joinWithoutRightWatermark()
      withSQLConf(legacyConf -> "true") {
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 5)),
          CheckNewAnswer(),
          StopStream)
      }
      new File(checkpoint, "offsets").listFiles().filterNot(_.getName.endsWith(".crc"))
        .foreach(file => assert(Files.readString(file.toPath).contains(
          s""""$legacyConf":"true"""")))
      // The restart does not set the conf, and keeps the recorded value.
      val (restartedInput, _, restarted) = joinWithoutRightWatermark()
      val logAppender = new LogAppender("watermark direction warning at restart")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        testStream(restarted)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(restartedInput, (1, 5), (2, 6)),
          CheckNewAnswer())
      }
      assert(hasDirectionWarning(logAppender))
    }
  }

  test("a checkpoint written before the watermark direction check only warns at restart") {
    withTempDir { checkpoint =>
      val (leftInput, _, joined) = joinWithoutRightWatermark()
      withSQLConf(legacyConf -> "true") {
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 5)),
          CheckNewAnswer(),
          StopStream)
      }
      // Remove the conf from the offset log, as in a checkpoint written before it existed.
      val key = legacyConf
      rewriteOffsetLog(checkpoint) { content =>
        val updated = content.replace(s""""$key":"true",""", "")
          .replace(s""","$key":"true"""", "")
        assert(!updated.contains(key))
        updated
      }
      val (restartedInput, _, restarted) = joinWithoutRightWatermark()
      val logAppender = new LogAppender("watermark direction warning at restart")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        testStream(restarted)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // The new source starts at the offset that the checkpoint already committed.
          AddData(restartedInput, (1, 5)),
          AddData(restartedInput, (2, 6)),
          CheckNewAnswer())
      }
      assert(hasDirectionWarning(logAppender))
      // Changing the join on this checkpoint would match its state by other keys.
      assert(logAppender.loggingEvents.exists(_.getMessage.getFormattedMessage.contains(
        "start the changed query from a new checkpoint")))
    }
  }

  private def watermarkedInputs(): (MemoryStream[(Int, Int, Int)], MemoryStream[(Int, Int, Int)],
      DataFrame, DataFrame) = {
    val leftInput = MemoryStream[(Int, Int, Int)]
    val rightInput = MemoryStream[(Int, Int, Int)]
    val left = leftInput.toDF().toDF("lk", "t", "b")
      .select($"lk", timestamp_seconds($"t").as("lt"), timestamp_seconds($"b").as("lb"))
      .withWatermark("lt", "10 seconds")
    val right = rightInput.toDF().toDF("rk", "t", "a")
      .select($"rk", timestamp_seconds($"t").as("rt"), timestamp_seconds($"a").as("ra"))
      .withWatermark("rt", "10 seconds")
    (leftInput, rightInput, left, right)
  }

  test("a no-op cast does not move the key that the check reads") {
    // The optimizer removes the cast, so whichever way the condition spells it, the right input's
    // first watermarked key is `rt` of `lb = rt`, which evicts the left input. A checkpoint that
    // keeps evicting both inputs by the first watermarked left key uses the key that shifts rt
    // backward instead, and fails.
    Seq("CAST(lt AS TIMESTAMP) = rt - INTERVAL 10 SECONDS", "lt = rt - INTERVAL 10 SECONDS")
        .foreach { key =>
      val (leftInput, _, left, right) = watermarkedInputs()
      val joined = left.join(right, expr(s"lk = rk AND $key AND lb = rt"), "left_outer")
      testStream(joined)(
        AddData(leftInput, (1, 5, 5)),
        StartStream(),
        CheckNewAnswer())
      withSQLConf(SQLConf.STREAMING_JOIN_LEGACY_EVICT_BOTH_INPUTS_BY_SHARED_KEY.key -> "true") {
        val (leftInput, _, left, right) = watermarkedInputs()
        val joined = left.join(right, expr(s"lk = rk AND $key AND lb = rt"), "left_outer")
        testStream(joined)(
          AddData(leftInput, (1, 5, 5)),
          StartStream(),
          expectRejection(leftStateUnbounded, "by the equality \"(lt = "))
      }
    }
  }

  test("a cast of the right event time to its own type bounds the left state") {
    val (leftInput, rightInput, left, right) = watermarkedInputs()
    val joined = left.join(right, expr("lk = rk AND lt = CAST(rt AS TIMESTAMP)"), "left_outer")
      .select($"lk", $"lt".cast("long"), $"rt".cast("long"))
    testStream(joined)(
      AddData(leftInput, (1, 5, 0)),
      AddData(rightInput, (1, 5, 0)),
      CheckNewAnswer((1, 5L, 5L)))
  }

  test("a key shifted forward from the right event time bounds the left state") {
    Seq("rt + INTERVAL 10 SECONDS", "timestampadd(SECOND, 10, rt)").foreach { shifted =>
      val (leftInput, rightInput, left, right) = watermarkedInputs()
      val joined = left.join(right, expr(s"lk = rk AND lt = $shifted"), "left_outer")
        .select($"lk", $"lt".cast("long"), $"rt".cast("long"))
      testStream(joined)(
        AddData(leftInput, (1, 15, 0)),
        AddData(rightInput, (1, 5, 0)),
        CheckNewAnswer((1, 15L, 5L)))
    }
  }

  // The check does not decide a function of the event time yet, see SPARK-62794.
  test("a UDF of the right event time is not checked") {
    val shiftForward = udf((t: java.sql.Timestamp) => new java.sql.Timestamp(t.getTime + 10000))
    val (leftInput, rightInput, left, right) = watermarkedInputs()
    testStream(left.join(right, $"lk" === $"rk" && $"lt" === shiftForward($"rt"), "left_outer")
        .select($"lk", $"lt".cast("long"), $"rt".cast("long")))(
      AddData(leftInput, (1, 15, 0)),
      AddData(rightInput, (1, 5, 0)),
      CheckNewAnswer((1, 15L, 5L)))
  }

  // The check does not decide a key that the other input computes yet, see SPARK-62794.
  test("a key that the right input computes before a join with a static DataFrame is not " +
      "checked") {
    val static = Seq((1, "a")).toDF("rk", "name")
    val (leftInput, rightInput, left, right) = watermarkedInputs()
    val keyed = right.withColumn("rs", $"rt" + expr("INTERVAL 10 SECONDS")).join(static, "rk")
    testStream(left.join(keyed, expr("lk = rk AND lt = rs"), "left_outer")
        .select($"lk", $"lt".cast("long"), $"rt".cast("long")))(
      AddData(leftInput, (1, 15, 0)),
      AddData(rightInput, (1, 5, 0)),
      CheckNewAnswer((1, 15L, 5L)))
  }

  // The query reads only the shifted key of the right input, and the residual condition keeps
  // column pruning from preserving the event time, so pruning drops rt before the join. The right
  // input still has its watermark below the join, so it is no input without a watermark.
  private def joinOnPrunedEventTime(shift: String, joinType: String)
      : (MemoryStream[(Int, Int, Int)], MemoryStream[(Int, Int, Int)], DataFrame) = {
    val (leftInput, rightInput, left, right) = watermarkedInputs()
    val shifted = right.withColumn("rs", expr(s"rt $shift INTERVAL 10 SECONDS"))
    val joined = left.join(shifted, expr("lk = rk AND lt = rs AND lk + rk > 0"), joinType)
    (leftInput, rightInput, if (joinType == "left_semi") {
      joined.select($"lk", $"lt".cast("long"))
    } else {
      joined.select($"lk", $"lt".cast("long"), $"rs".cast("long"))
    })
  }

  test("a right input whose watermarked column column pruning drops before the join keeps its " +
      "watermark") {
    val (leftInput, rightInput, joined) = joinOnPrunedEventTime("+", "left_outer")
    testStream(joined)(
      StreamProgressLockedActions(Seq(AddData(leftInput, (1, 15, 0), (2, 51, 0)),
        AddData(rightInput, (9, 50, 0)))),
      // The watermark reaches 40 seconds, so (1, 15) is evicted and output with NULLs.
      CheckNewAnswer(Row(1, 15L, null)),
      // (1, 5) is late, and only it could match (1, 15). (2, 41) is not late.
      AddData(rightInput, (1, 5, 0), (2, 41, 0)),
      CheckNewAnswer(Row(2, 51L, 51L)))
  }

  test("a key shifted backward from the right event time is rejected") {
    val (leftInput, _, left, right) = watermarkedInputs()
    val joined = left.join(right, expr("lk = rk AND lt = rt - INTERVAL 10 SECONDS"), "left_outer")
    testStream(joined)(
      AddData(leftInput, (1, 5, 0)),
      StartStream(),
      ExpectFailure[AnalysisException](e => {
        assert(e.getMessage.contains(leftStateUnbounded))
        assert(e.getMessage.contains("shifts the right input's event-time column backward"))
        assert(e.getMessage.contains("move the shift to the left side"), e.getMessage)
        // Eviction uses the key and ignores a range condition, so the message does not offer one.
        assert(!e.getMessage.contains("range condition"), e.getMessage)
      }, typeIsSuperClass = true))
  }

  // A DataFrame column reference keeps the metadata of the plan it was taken from, but late-row
  // filtering reads the watermark of the joined input itself.
  test("a key reference taken before withWatermark is bounded by the input's watermark") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val left = leftInput.toDF().toDF("lk", "t")
      .select($"lk", timestamp_seconds($"t").as("lt"))
      .withWatermark("lt", "10 seconds")
    val rightWithoutWatermark = rightInput.toDF().toDF("rk", "t")
      .select($"rk", timestamp_seconds($"t").as("rt"))
    val right = rightWithoutWatermark.withWatermark("rt", "10 seconds")
    val joined = left.join(right,
      left("lk") === rightWithoutWatermark("rk") && left("lt") === rightWithoutWatermark("rt"),
      "left_outer")
      .select($"lk", $"lt".cast("long"), $"rt".cast("long"))
    testStream(joined)(
      AddData(leftInput, (1, 5)),
      AddData(rightInput, (1, 5)),
      CheckNewAnswer((1, 5L, 5L)))
  }

  test("a key reference from a watermarked copy does not bound the state of the other input") {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val left = leftInput.toDF().toDF("lk", "t")
      .select($"lk", timestamp_seconds($"t").as("lt"))
      .withWatermark("lt", "10 seconds")
    val right = rightInput.toDF().toDF("rk", "t")
      .select($"rk", timestamp_seconds($"t").as("rt"))
    // The joined right input has no watermark, although the reference to rt carries one.
    val watermarkedCopy = right.withWatermark("rt", "10 seconds")
    val joined = left.join(right,
      left("lk") === right("rk") && left("lt") === watermarkedCopy("rt"), "left_outer")
    testStream(joined)(
      AddData(leftInput, (1, 5)),
      StartStream(),
      expectRejection(leftStateUnbounded))
  }

  // With a watermarked equality key, eviction uses only the key and ignores the range condition.
  test("a range condition does not make up for a backward-shifted watermarked key") {
    val (leftInput, _, left, right) = watermarkedInputs()
    val joined = left.join(right, expr("lk = rk AND lt = rt - INTERVAL 10 SECONDS AND " +
      "lt BETWEEN rt - INTERVAL 20 SECONDS AND rt"), "left_outer")
    testStream(joined)(
      AddData(leftInput, (1, 5, 0)),
      StartStream(),
      expectRejection(leftStateUnbounded, "by the equality"))
  }

  test("the watermark direction check does not run with the unsupported operation check off") {
    val (leftInput, _, joined) = joinWithoutRightWatermark()
    val logAppender = new LogAppender("no watermark direction warning")
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      withSQLConf(SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false") {
        testStream(joined)(
          AddData(leftInput, (1, 5)),
          CheckNewAnswer())
      }
    }
    assert(!hasDirectionWarning(logAppender))
  }

  // The check optimizes the query's plan at start with its static subtrees as placeholders,
  // without falling back to the first micro-batch.
  test("a stream-stream join whose right input joins a static DataFrame is checked") {
    val static = Seq((1, "a")).toDF("rk", "name")
    val logAppender = new LogAppender("streaming plan optimization with a static subtree")
    withLogAppender(logAppender, level = Some(Level.INFO)) {
      val (leftInput, rightInput, left, right) = watermarkedInputs()
      val joined = left.join(right.join(static, "rk"), expr("lk = rk AND lt = rt"), "left_outer")
        .select($"lk", $"lt".cast("long"), $"rt".cast("long"), $"name")
      testStream(joined)(
        AddData(leftInput, (1, 5, 0)),
        AddData(rightInput, (1, 5, 0)),
        CheckNewAnswer((1, 5L, 5L, "a")))
    }
    assert(!logAppender.loggingEvents.exists(_.getMessage.getFormattedMessage.contains(
      "Could not optimize the streaming query when it starts")))
    // Without a watermark on the right input, the same join is rejected.
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val left = leftInput.toDF().toDF("lk", "t")
      .select($"lk", timestamp_seconds($"t").as("lt"))
      .withWatermark("lt", "10 seconds")
    val right = rightInput.toDF().toDF("rk", "t")
      .select($"rk", timestamp_seconds($"t").as("rt"))
      .join(static, "rk")
    testStream(left.join(right, expr("lk = rk AND lt = rt"), "left_outer"))(
      AddData(leftInput, (1, 5)),
      StartStream(),
      expectRejection(leftStateUnbounded))
  }

  // The check does not decide the end of a window that the other input computes before its
  // watermark yet, see SPARK-62794.
  test("the end of a window that the right input computes before its watermark is not checked") {
    val (leftInput, _, left, _) = watermarkedInputs()
    val rightInput = MemoryStream[(Int, Int)]
    val right = rightInput.toDF().toDF("rk", "t")
      .select($"rk", timestamp_seconds($"t").as("rt"))
      .withColumn("w", window($"rt", "10 seconds"))
      .withWatermark("rt", "10 seconds")
    // The query reads the whole window, so the optimizer does not inline its end.
    val joined = left.join(right, expr("lk = rk AND lt = w.end"), "left_outer")
      .select($"lk", $"lt".cast("long"), $"w")
    testStream(joined)(
      AddData(leftInput, (1, 10, 0)),
      AddData(rightInput, (1, 5)),
      CheckNewAnswer(
        Row(1, 10L, Row(new java.sql.Timestamp(0L), new java.sql.Timestamp(10000L)))))
  }

  // An inner join evicts both inputs by the eviction key too, so a later right row that is not
  // late can miss an evicted left row.
  test("inner join with watermarks on both inputs on a backward-shifted key is rejected") {
    val (leftInput, _, left, right) = watermarkedInputs()
    testStream(left.join(right, expr("lk = rk AND lt = rt - INTERVAL 10 SECONDS"), "inner"))(
      AddData(leftInput, (1, 45, 0)),
      StartStream(),
      expectRejection("Stream-stream INNER join", leftStateUnbounded, "by the equality"))
  }

  // Eviction takes its ordinal from rt, so a later left row just above the watermark, which is
  // not late, has a key at or below it, and can miss an evicted right row.
  test("inner join with watermarks on both inputs on a key shifted backward from the left event " +
      "time is rejected") {
    val (_, rightInput, left, right) = watermarkedInputs()
    testStream(left.join(right, expr("lk = rk AND lt - INTERVAL 10 SECONDS = rt"), "inner"))(
      AddData(rightInput, (1, 45, 0)),
      StartStream(),
      expectRejection("Stream-stream INNER join",
        "without a watermark on the left input that bounds the state of the right input",
        "by the equality"))
  }

  // The test runs it as a query whose checkpoint records the legacy conf. If eviction stops
  // losing this match, this test fails, and the check may be relaxed.
  test("inner join with watermarks on both inputs on a backward-shifted key loses a match when " +
      "only warned") {
    val (leftInput, rightInput, left, right) = watermarkedInputs()
    val joined = left.join(right, expr("lk = rk AND lt = rt - INTERVAL 10 SECONDS"), "inner")
      .select($"lk", $"lt".cast("long"), $"rt".cast("long"))
    withSQLConf(legacyConf -> "true") {
      testStream(joined)(
        AddData(leftInput, (1, 45, 0), (2, 50, 0)),
        AddData(rightInput, (3, 50, 0)),
        CheckNewAnswer(),
        // Both watermarks move to 50, so the join evicts the left row (1, 45).
        AddData(leftInput, (4, 60, 0)),
        AddData(rightInput, (5, 60, 0)),
        CheckNewAnswer(),
        // This row is not late, but its key, 45 seconds, finds no left row to match.
        AddData(rightInput, (1, 55, 0)),
        CheckNewAnswer())
    }
  }

  // The backward shift moved to the left side is the rewrite that the migration guide gives.
  test("inner join with watermarks on both inputs on the right event time or a forward shift of " +
      "it returns its matches") {
    Seq(("lt = rt", 5, 5),
        ("lt = rt + INTERVAL 10 SECONDS", 15, 5),
        ("lt + INTERVAL 10 SECONDS = rt", 5, 15)).foreach { case (key, leftTime, rightTime) =>
      val (leftInput, rightInput, left, right) = watermarkedInputs()
      testStream(left.join(right, expr(s"lk = rk AND $key"), "inner")
          .select($"lk", $"lt".cast("long"), $"rt".cast("long")))(
        AddData(leftInput, (1, leftTime, 0)),
        AddData(rightInput, (1, rightTime, 0)),
        CheckNewAnswer((1, leftTime.toLong, rightTime.toLong)))
    }
  }

  // Without a watermarked equality key or a range condition, the join never evicts its state,
  // which loses no match, so the check accepts it as earlier versions did.
  test("inner join with watermarks on both inputs and no bound on its state is accepted") {
    val (leftInput, rightInput, left, right) = watermarkedInputs()
    testStream(left.join(right, expr("lk = rk"), "inner")
        .select($"lk", $"lt".cast("long"), $"rt".cast("long")))(
      AddData(leftInput, (1, 5, 0)),
      AddData(rightInput, (1, 50, 0)),
      CheckNewAnswer((1, 5L, 50L)))
  }

  test("inner join from a checkpoint written before the watermark direction check only warns at " +
      "restart") {
    def backwardJoin(): (MemoryStream[(Int, Int, Int)], DataFrame) = {
      val (leftInput, _, left, right) = watermarkedInputs()
      (leftInput, left.join(right, expr("lk = rk AND lt = rt - INTERVAL 10 SECONDS"), "inner")
        .select($"lk", $"lt".cast("long"), $"rt".cast("long")))
    }
    withTempDir { checkpoint =>
      val (leftInput, joined) = backwardJoin()
      withSQLConf(legacyConf -> "true") {
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 5, 0)),
          CheckNewAnswer(),
          StopStream)
      }
      // Remove the conf from the offset log, as in a checkpoint written before it existed.
      rewriteOffsetLog(checkpoint) { content =>
        val updated = content.replace(s""""$legacyConf":"true",""", "")
          .replace(s""","$legacyConf":"true"""", "")
        assert(!updated.contains(legacyConf))
        updated
      }
      val (restartedInput, restarted) = backwardJoin()
      val logAppender = new LogAppender("watermark direction warning at an inner join restart")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        testStream(restarted)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // The new source starts at the offset that the checkpoint already committed.
          AddData(restartedInput, (1, 5, 0)),
          AddData(restartedInput, (2, 6, 0)),
          CheckNewAnswer())
      }
      assert(hasDirectionWarning(logAppender))
    }
  }

  // With the legacy conf of earlier versions, which their checkpoints restore, the join derives
  // no cutoff through unix_seconds, and the check rejects it, see UnsupportedOperationsSuite.
  test("a range condition through unix_seconds bounds the left state of a join without a " +
      "watermarked equality key") {
    val (leftInput, rightInput, left, right) = watermarkedInputs()
    val joined = left.join(right,
      expr("lk = rk AND unix_seconds(lt) >= unix_seconds(rt) - 3600"), "left_outer")
      .select($"lk", $"lt".cast("long"), $"rt".cast("long"))
    testStream(joined)(
      AddData(leftInput, (1, 5, 0)),
      CheckNewAnswer(),
      // Both watermarks move to 3990, so the join evicts (1, 5) and outputs it with NULLs.
      AddData(leftInput, (2, 4000, 0)),
      AddData(rightInput, (2, 4000, 0)),
      CheckNewAnswer(Row(2, 4000L, 4000L), Row(1, 5L, null)))
  }

  // The levels at which the messages that contain `message` were logged.
  private def levelsOf(logAppender: LogAppender, message: String): Seq[Level] =
    logAppender.loggingEvents.filter(_.getMessage.getFormattedMessage.contains(message))
      .map(_.getLevel).toSeq

  private val startFailure = "Could not optimize the streaming query when it starts"

  // Fails the optimization of a plan that reads a stream that is not planned yet: only the
  // query's plan when its execution starts.
  private object FailOnUnplannedStream extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = {
      if (plan.exists(_.isInstanceOf[StreamingRelationV2])) {
        throw new IllegalStateException("injected optimizer error")
      }
      plan
    }
  }

  // The plan of the first micro-batch keeps the join's keys and the watermarks of its inputs, also
  // for an input without data in it, so it gives the verdicts of the check at start.
  test("the first micro-batch checks the joins when the optimization at start fails") {
    spark.experimental.extraOptimizations = Seq(FailOnUnplannedStream)
    try {
      val logAppender = new LogAppender("start-time optimization failure")
      withLogAppender(logAppender, level = Some(Level.INFO)) {
        val (leftInput, rightInput, left, right) = watermarkedInputs()
        testStream(left.join(right, expr("lk = rk AND lt = rt"), "left_outer")
            .select($"lk", $"lt".cast("long"), $"rt".cast("long")))(
          AddData(leftInput, (1, 5, 0)),
          AddData(rightInput, (1, 5, 0)),
          CheckNewAnswer((1, 5L, 5L)))
        val (lossyLeftInput, _, lossy) = joinWithoutRightWatermark()
        testStream(lossy)(
          AddData(lossyLeftInput, (1, 5)),
          expectRejection(leftStateUnbounded))
        // The right input has no data in the first micro-batch.
        val (backwardLeftInput, _, backwardLeft, backwardRight) = watermarkedInputs()
        testStream(backwardLeft.join(backwardRight,
            expr("lk = rk AND lt = rt - INTERVAL 10 SECONDS"), "left_outer"))(
          AddData(backwardLeftInput, (1, 5, 0)),
          expectRejection(leftStateUnbounded, "by the equality"))
      }
      // The user can do nothing about the failure, so it is no warning.
      assert(levelsOf(logAppender, startFailure).nonEmpty)
      assert(levelsOf(logAppender, startFailure).forall(_ == Level.INFO))
    } finally {
      spark.experimental.extraOptimizations = Nil
    }
  }
}
