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

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.optimizer.ConstantFolding
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.StreamingSQLTest

/**
 * Range conditions of stream-stream joins only bound the state of one input when they can be
 * rearranged to `stateTime > otherTime + c`, where otherTime is the other input's watermark.
 */
@StreamingSQLTest
class StreamingJoinRangeCutoffSuite extends StreamTest {
  import testImplicits._

  private def withJoinStateVersion(version: Int)(body: => Unit): Unit = {
    withSQLConf(
        SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      body
    }
  }

  private def inputs(): (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], DataFrame,
      DataFrame) = {
    val leftInput = MemoryStream[(Int, Long)]
    val rightInput = MemoryStream[(Int, Long)]
    val left = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time").as("lt"))
      .withWatermark("lt", "1 second")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rt"))
      .withWatermark("rt", "1 second")
    (leftInput, rightInput, left, right)
  }

  private val legacyConf = SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS.key

  // Removes the conf from the latest offset log entry, as versions without it wrote it.
  private def removeLegacyConf(checkpoint: File): Unit = {
    val offsetsPath = new File(checkpoint, "offsets").getCanonicalPath
    val log = new OffsetSeqLog(spark, offsetsPath)
    val (batchId, offsets) = log.getLatest().get
    val updated = offsets match {
      case o: OffsetSeq =>
        assert(o.metadataOpt.exists(_.conf.contains(legacyConf)))
        o.copy(metadataOpt = o.metadataOpt.map(m => m.copy(conf = m.conf - legacyConf)))
      case o: OffsetMap =>
        assert(o.metadata.conf.contains(legacyConf))
        o.copy(metadata = o.metadata.copy(conf = o.metadata.conf - legacyConf))
    }
    val path = new Path(offsetsPath, batchId.toString)
    assert(path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, false))
    assert(log.add(batchId, updated))
  }

  private val negativeSign = "leftKey = rightKey AND CAST(lt AS LONG) + CAST(rt AS LONG) > 100"

  private def expectNotEvicted(cause: String, side: String, joinType: String): StreamAction =
    ExpectFailure[AnalysisException] { e =>
      checkError(
        e.asInstanceOf[AnalysisException],
        condition = s"STREAMING_JOIN_OUTER_INPUT_NOT_EVICTED.$cause",
        parameters = Map("side" -> side, "joinType" -> joinType))
    }

  for (version <- Seq(2, 4)) {
    test(s"negative watermark term does not evict state that can still match, V$version") {
      withJoinStateVersion(version) {
        val (leftInput, rightInput, left, right) = inputs()
        val joined = left.join(right, expr(negativeSign))
          .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))

        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 5L)), AddData(rightInput, (9, 5L)))),
          CheckNewAnswer(),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 21L)), AddData(rightInput, (9, 21L)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 22L)),
          CheckNewAnswer(),
          // The watermark is past 5, but a later rt still matches lt = 5.
          AddData(rightInput, (1, 100L)),
          CheckNewAnswer(Row(1, 5L, 100L)))
      }
    }

    test(s"constant-only conjunct does not cap the state cutoff, V$version") {
      withJoinStateVersion(version) {
        val (leftInput, rightInput, left, right) = inputs()
        val condition = expr(
          "leftKey = rightKey AND lt > rt - INTERVAL 5 SECONDS AND CAST(lt AS LONG) > 10")
        val joined = left.join(right, condition, "left_outer")
          .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))

        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 20L)), AddData(rightInput, (9, 20L)))),
          CheckNewAnswer(),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 40L)), AddData(rightInput, (9, 40L)))),
          CheckNewAnswer(),
          // The watermark is 39, so no right row can match lt = 20 any more.
          AddData(rightInput, (9, 41L)),
          CheckNewAnswer(Row(1, 20L, null)))
      }
    }

    test(s"SPARK-62899: a bare TIMESTAMP literal conjunct does not cap the any-sign cutoff, " +
        s"V$version") {
      withJoinStateVersion(version) {
        withSQLConf(legacyConf -> "true", SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          val (leftInput, rightInput, left, right) = inputs()
          val condition = expr("leftKey = rightKey AND lt > rt - INTERVAL 5 SECONDS AND " +
            "lt > TIMESTAMP '1970-01-01 00:00:10 UTC'")
          val joined = left.join(right, condition, "left_outer")
            .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
          testStream(joined)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 20L)), AddData(rightInput, (9, 20L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 40L)), AddData(rightInput, (9, 40L)))),
            CheckNewAnswer(),
            // The watermark is 39, so no right row can match lt = 20 any more.
            AddData(rightInput, (9, 41L)),
            CheckNewAnswer(Row(1, 20L, null)))
        }
      }
    }

    Seq(
      "constant" -> "CAST(lt AS DOUBLE) > CAST(TIMESTAMP '1970-01-01 00:00:10 UTC' AS DOUBLE)",
      "wider window" -> ("CAST(lt AS DOUBLE) > CAST(rt AS DOUBLE) - " +
        "CAST(TIMESTAMP '1970-01-01 00:01:00 UTC' AS DOUBLE)")
    ).foreach { case (label, extraConjunct) =>
      test(s"SPARK-62899: pre-4.5 checkpoint keeps earlier cutoff for $label cast literal, " +
          s"V$version") {
        withJoinStateVersion(version) {
          withSQLConf(
              SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key ->
                "true",
              SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS.key -> "true",
              SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key -> "true",
              SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConstantFolding.ruleName,
              SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
            val (leftInput, rightInput, left, right) = inputs()
            val condition =
              expr(s"leftKey = rightKey AND lt > rt - INTERVAL 5 SECONDS AND $extraConjunct")
            val joined = left.join(right, condition, "left_outer")
              .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
            testStream(joined)(
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 20L)), AddData(rightInput, (9, 20L)))),
              CheckNewAnswer(),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (8, 40L)), AddData(rightInput, (9, 40L)))),
              CheckNewAnswer(),
              // The watermark is 39, so the range conjunct's cutoff is 34.
              AddData(rightInput, (9, 41L)),
              CheckNewAnswer(Row(1, 20L, null)))
          }
        }
      }
    }

    test(s"SPARK-62899: pre-4.5 checkpoint keeps match for falling cast literal conjunct, " +
        s"V$version") {
      withJoinStateVersion(version) {
        withSQLConf(
            SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key ->
              "true",
            SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS.key -> "true",
            SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key -> "true",
            SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConstantFolding.ruleName,
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          val (leftInput, rightInput, left, right) = inputs()
          val condition = expr("leftKey = rightKey AND " +
            "CAST(lt AS LONG) + CAST(rt AS LONG) > " +
            "CAST(TIMESTAMP '1970-01-01 00:01:40 UTC' AS LONG)")
          val joined = left.join(right, condition)
            .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
          testStream(joined)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 5L)), AddData(rightInput, (9, 5L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 21L)), AddData(rightInput, (9, 21L)))),
            CheckNewAnswer(),
            AddData(rightInput, (8, 80L)),
            CheckNewAnswer(Row(8, 21L, 80L)))
        }
      }
    }

    // The left input has no cutoff, so the join keeps (1, 5) and emits it with (1, 100) at the
    // watermark of 50 s. The negative-sign conjunct does not hold back the join's output
    // watermark, which would let the deduplication drop that row as late, so the query fails.
    test(s"an operator that drops late rows after a join bounded only by a negative-sign " +
        s"conjunct fails the query, V$version") {
      withJoinStateVersion(version) {
        val (leftInput, _, left, right) = inputs()
        val joined = left.join(right, expr(negativeSign))
          .select($"leftKey", $"lt").dropDuplicatesWithinWatermark()
          .select($"leftKey", $"lt".cast("long"))
        testStream(joined)(
          AddData(leftInput, (1, 5L)),
          ExpectFailure[AnalysisException](e => assert(e.getMessage.contains(
            "the state of the left input of a stream-stream join has no cutoff")),
            typeIsSuperClass = true))
      }
    }

    // A left semi join processes its right input first. Its right row (1, 1200) is stored for the
    // left row of the same batch.
    test(s"left semi join keeps a right row that a negative-sign conjunct also bounds, " +
        s"V$version") {
      withJoinStateVersion(version) {
        val (leftInput, rightInput, left, right) = inputs()
        val joined = left.join(right, expr("leftKey = rightKey AND rt BETWEEN " +
            "lt - INTERVAL 10 MINUTES AND lt + INTERVAL 10 MINUTES AND " +
            "CAST(lt AS LONG) + CAST(rt AS LONG) > 100"), "left_semi")
          .select($"leftKey", $"lt".cast("long"))

        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (9, 1000L)), AddData(rightInput, (9, 1000L)))),
          CheckNewAnswer(Row(9, 1000L)),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 2000L)), AddData(rightInput, (8, 2000L)))),
          CheckNewAnswer(Row(8, 2000L)),
          StreamProgressLockedActions(Seq(
            AddData(rightInput, (1, 1200L)), AddData(leftInput, (1, 1300L)))),
          CheckNewAnswer(Row(1, 1300L)))
      }
    }

    // DECIMAL(10, 0) rounds half up, so 39.3 and 39.45 both become 39. The inexact cutoff is
    // lowered on its own, so the constant-only conjunct is not needed to keep the match.
    test(s"a cutoff through a rounding cast keeps the match without a constant-only cap, " +
        s"V$version") {
      withJoinStateVersion(version) {
        val leftInput = MemoryStream[(Int, Double)]
        val rightInput = MemoryStream[(Int, Double)]
        val left = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("lt"))
          .withWatermark("lt", "1 second")
        val right = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rt"))
          .withWatermark("rt", "1 second")
        val condition = expr("leftKey = rightKey AND " +
          "CAST(lt AS DECIMAL(10, 0)) >= CAST(rt AS DECIMAL(10, 0)) AND CAST(lt AS LONG) > 10")
        val joined = left.join(right, condition, "left_outer")
          .select($"leftKey", $"lt".cast("double"), $"rt".cast("double"))

        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 39.3)), AddData(rightInput, (9, 39.3)))),
          CheckNewAnswer(),
          // The watermark becomes 39.4 s, above lt = 39.3 s.
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 40.4)), AddData(rightInput, (9, 40.4)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 40.5)),
          CheckNewAnswer(),
          AddData(rightInput, (1, 39.45)),
          CheckNewAnswer(Row(1, 39.3, 39.45)))
      }
    }

    // The legacy mode, with a single global watermark, keeps the rules of earlier versions: it
    // evicts the left input by its event time with the cutoff of lexp, which the constant-only
    // conjunct caps, so the left row (1, 100) is kept for the later right row (1, 460).
    test(s"the legacy mode keeps the earlier cutoffs, V$version") {
      withJoinStateVersion(version) {
        withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
          val (leftInput, rightInput, input, right) = inputs()
          val left = input.select($"leftKey", $"lt", expr("lt + INTERVAL 10 MINUTES").as("lexp"))
          val joined = left.join(right, expr("leftKey = rightKey AND rt BETWEEN lt AND lexp AND " +
              "CAST(lt AS LONG) > 10"), "left_outer")
            .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
          testStream(joined)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L), (8, 400L)), AddData(rightInput, (9, 400L)))),
            CheckNewAnswer(),
            // The watermark is 399 s, above the cutoff of lexp for the left row (1, 100).
            AddData(rightInput, (9, 400L)),
            CheckNewAnswer(),
            AddData(rightInput, (1, 460L)),
            CheckNewAnswer(Row(1, 100L, 460L)))
        }
      }
    }

    // The left input is bounded by the right watermark only through its STRING column cast to
    // TIMESTAMP outside TRY mode, which eviction does not evaluate, as the cast can fail on a
    // malformed value, and otherwise only by a negative-sign conjunct.
    // So it gets no cutoff: the inner join keeps the left row (1, 60) for the right row (1, 200),
    // and the left outer join fails, since it would never output the unmatched left rows.
    for (joinType <- Seq("inner", "left_outer")) {
      test(s"an input bounded only through a STRING column cast to TIMESTAMP gets no cutoff, " +
          s"V$version $joinType") {
        withJoinStateVersion(version) {
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
              SQLConf.ANSI_ENABLED.key -> "true") {
            val leftInput = MemoryStream[(Int, Long, Int)]
            val rightInput = MemoryStream[(Int, Long)]
            val left = leftInput.toDF().toDF("leftKey", "time", "days")
              .select($"leftKey", timestamp_seconds($"time").as("lt"),
                date_from_unix_date($"days").cast("string").as("ls"))
              .withWatermark("lt", "0 seconds")
            val right = rightInput.toDF().toDF("rightKey", "time")
              .select($"rightKey", timestamp_seconds($"time").as("rt"))
              .withWatermark("rt", "0 seconds")
            val joined = left.join(right, expr("leftKey = rightKey AND " +
                "CAST(ls AS TIMESTAMP) >= rt AND CAST(lt AS LONG) + CAST(rt AS LONG) > 100"),
                joinType)
              .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
            val firstBatch = StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 60L, 1), (8, 100L, 0)), AddData(rightInput, (9, 100L))))
            if (joinType == "inner") {
              testStream(joined)(
                firstBatch,
                CheckNewAnswer(),
                AddData(rightInput, (9, 101L)),
                CheckNewAnswer(),
                AddData(rightInput, (1, 200L)),
                CheckNewAnswer(Row(1, 60L, 200L)))
            } else {
              testStream(joined)(
                firstBatch,
                expectNotEvicted("UNEVALUABLE_BOUND", "left", "LEFT OUTER"))
            }
          }
        }
      }
    }

    // A checkpoint written before this change keeps the rule of earlier versions: the outer join
    // runs after the restart, and the negative-sign conjunct gives the left input the cutoff
    // 100 s minus the watermark. It evicts the left row (8, 21) at the watermark 4 s, so the later
    // right row (8, 80) finds no match, as in earlier versions.
    for (joinType <- Seq("inner", "left_outer")) {
      test(s"a restart from a checkpoint of an earlier version keeps the earlier cutoffs, " +
          s"V$version $joinType") {
        withJoinStateVersion(version) {
          withTempDir { checkpoint =>
            val (leftInput, rightInput, left, right) = inputs()
            val joined = left.join(right, expr(negativeSign), joinType)
              .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
            val start = StartStream(checkpointLocation = checkpoint.getCanonicalPath)
            def outer(rows: Row*): Seq[Row] = if (joinType == "inner") Nil else rows
            // The rule of earlier versions writes the checkpoint, as an earlier version would.
            withSQLConf(legacyConf -> "true") {
              testStream(joined)(start,
                StreamProgressLockedActions(Seq(
                  AddData(leftInput, (1, 5L)), AddData(rightInput, (9, 5L)))),
                CheckNewAnswer(outer(Row(1, 5L, null)): _*),
                StopStream)
            }
            removeLegacyConf(checkpoint)
            testStream(joined)(start,
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (8, 21L)), AddData(rightInput, (9, 21L)))),
              CheckNewAnswer(outer(Row(8, 21L, null)): _*),
              AddData(rightInput, (8, 80L)),
              CheckNewAnswer())
          }
        }
      }
    }

    // With the rule of earlier versions, the constant-only conjunct caps the left cutoff at 10 s,
    // so the output watermark stays at 10 s too, and the window that starts at 20 s is not
    // finalized while the join can still emit (1, 20, null).
    test(s"the output watermark keeps the earlier cutoffs for a checkpoint of an earlier " +
        s"version, V$version") {
      withJoinStateVersion(version) {
        withSQLConf(legacyConf -> "true") {
          val (leftInput, rightInput, left, right) = inputs()
          val counts = left.join(right, expr("leftKey = rightKey AND " +
              "lt > rt - INTERVAL 5 SECONDS AND CAST(lt AS LONG) > 10"), "left_outer")
            .groupBy(window($"lt", "10 seconds")).count()
            .select($"window.start".cast("long"), $"count")
          testStream(counts)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 20L), (2, 22L)), AddData(rightInput, (2, 25L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 40L)), AddData(rightInput, (9, 40L)))),
            CheckNewAnswer(),
            AddData(rightInput, (9, 41L)),
            CheckNewAnswer(),
            AddData(rightInput, (9, 42L)),
            CheckNewAnswer())
        }
      }
    }
  }

  // The check does not depend on the state format. Each condition bounds the emitted input, so
  // the query passes the check at query start, but none gives it a cutoff that rises with the
  // other input's watermark, so the first batch fails. A full outer join fails for its left input.
  for {
    (name, leftCondition, rightCondition) <- Seq(
      ("negative-sign", "CAST(lt AS LONG) + CAST(rt AS LONG) > 100",
        "CAST(rt AS LONG) + CAST(lt AS LONG) > 100"),
      ("constant-only", "CAST(lt AS LONG) > 10", "CAST(rt AS LONG) > 10"))
    (joinType, joinTypeSql, side, bound) <- Seq(
      ("left_outer", "LEFT OUTER", "left", leftCondition),
      ("right_outer", "RIGHT OUTER", "right", rightCondition),
      ("full_outer", "FULL OUTER", "left", leftCondition))
    // A constant-only bound on the left input leaves the right input of a full outer join
    // unbounded, which the watermark direction check rejects at query start (SPARK-61987).
    if !(name == "constant-only" && joinType == "full_outer")
  } {
    test(s"a new $joinType join whose only range condition is $name fails") {
      withJoinStateVersion(2) {
        val (leftInput, _, left, right) = inputs()
        val joined = left.join(right, expr(s"leftKey = rightKey AND $bound"), joinType)
          .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
        testStream(joined)(
          AddData(leftInput, (1, 5L)),
          expectNotEvicted("NON_RISING_BOUND", side, joinTypeSql))
      }
    }
  }

  // The only range condition bounds a LONG column of the left input by a constant, so neither the
  // event time nor a TIMESTAMP column of that input has a cutoff. Only the cutoff solved over the
  // whole input finds that conjunct, which does not rise with the other input's watermark, so the
  // first batch fails for the left input.
  test("a new left_outer join whose only range condition bounds a LONG column by a constant " +
      "fails") {
    withJoinStateVersion(2) {
      val leftInput = MemoryStream[(Int, Long, Long)]
      val (_, _, _, right) = inputs()
      val left = leftInput.toDF().toDF("leftKey", "time", "leftEnd")
        .select($"leftKey", timestamp_seconds($"time").as("lt"), $"leftEnd")
        .withWatermark("lt", "1 second")
      val joined = left.join(right, expr("leftKey = rightKey AND leftEnd > 10"), "left_outer")
        .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
      testStream(joined)(
        AddData(leftInput, (1, 5L, 20L)),
        expectNotEvicted("NON_RISING_BOUND", "left", "LEFT OUTER"))
    }
  }

  // The only range condition bounds a LONG column of the left input with a negative sign of the
  // right event time, so only the cutoff solved over the whole input finds it. An inner join does
  // not emit unmatched rows, so it logs that the left input grows without limit. The condition
  // does not bound the right input through the left watermark, so that input gets no warning.
  test("a new inner join whose only range condition bounds a LONG column with a negative sign " +
      "logs that its left input grows without limit") {
    withJoinStateVersion(2) {
      val leftInput = MemoryStream[(Int, Long, Long)]
      val (_, rightInput, _, right) = inputs()
      val left = leftInput.toDF().toDF("leftKey", "time", "leftEnd")
        .select($"leftKey", timestamp_seconds($"time").as("lt"), $"leftEnd")
        .withWatermark("lt", "1 second")
      val joined = left.join(right,
        expr("leftKey = rightKey AND leftEnd + CAST(rt AS LONG) > 100"), "inner")
        .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
      val logAppender = new LogAppender("never evicted input")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 50L, 60L)), AddData(rightInput, (1, 60L)))),
          CheckNewAnswer(Row(1, 50L, 60L)))
      }
      val warnings = logAppender.loggingEvents.map(_.getMessage.getFormattedMessage)
        .filter(_.contains("is never evicted, so its state grows without limit"))
      assert(warnings.size == 1, warnings)
      assert(warnings.head.contains("The left input of a stream-stream INNER join"))
      assert(warnings.head.contains("does not rise with the other input's watermark"))
      assert(warnings.head.contains("such as leftTime >= rightTime - INTERVAL 10 MINUTES"))
    }
  }

  // An input whose unmatched rows the join does not emit is not rejected, but no conjunct evicts
  // it, so the query logs that its state grows without limit. The negative-sign conjunct bounds
  // both inputs. A constant-only conjunct on one input of such a join is pushed into that input,
  // so the join condition does not bound it, and no version evicts it.
  for ((joinType, joinTypeSql) <- Seq(("inner", "INNER"), ("left_semi", "LEFT SEMI"))) {
    test(s"a new $joinType join whose only range condition is negative-sign logs that its " +
        "state grows without limit") {
      withJoinStateVersion(2) {
        val (leftInput, rightInput, left, right) = inputs()
        val joined = left.join(right, expr(negativeSign), joinType)
          .select($"leftKey", $"lt".cast("long"))
        val logAppender = new LogAppender("never evicted input")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(joined)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 50L)), AddData(rightInput, (1, 60L)))),
            CheckNewAnswer(Row(1, 50L)))
        }
        val warnings = logAppender.loggingEvents.map(_.getMessage.getFormattedMessage)
          .filter(_.contains("is never evicted, so its state grows without limit"))
        Seq(("left", "leftTime >= rightTime"), ("right", "rightTime >= leftTime"))
          .foreach { case (side, fix) =>
            assert(warnings.exists(w =>
              w.contains(s"The $side input of a stream-stream $joinTypeSql join") &&
                w.contains(s"such as $fix - INTERVAL 10 MINUTES")), warnings)
          }
        assert(warnings.forall(_.contains("does not rise with the other input's watermark")),
          warnings)
      }
    }
  }

  // The warning depends on the side, not only on the join type. In a left outer join, the
  // conjunct `lt > rt - INTERVAL 5 SECONDS` gives the left input a cutoff that rises, while the
  // right input, whose unmatched rows the join does not emit, is bounded only through the
  // negative-sign conjunct, so only the right input is never evicted.
  test("a new left_outer join logs that only its right input, bounded only by a negative-sign " +
      "conjunct, grows without limit") {
    withJoinStateVersion(2) {
      val (leftInput, rightInput, left, right) = inputs()
      val joined = left.join(right,
        expr(s"$negativeSign AND lt > rt - INTERVAL 5 SECONDS"), "left_outer")
        .select($"leftKey", $"lt".cast("long"))
      val logAppender = new LogAppender("never evicted input")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 50L)), AddData(rightInput, (1, 52L)))),
          CheckNewAnswer(Row(1, 50L)))
      }
      val warnings = logAppender.loggingEvents.map(_.getMessage.getFormattedMessage)
        .filter(_.contains("is never evicted, so its state grows without limit"))
      assert(warnings.size == 1, warnings)
      assert(warnings.head.contains("The right input of a stream-stream LEFT OUTER join"))
      assert(warnings.head.contains("such as rightTime >= leftTime - INTERVAL 10 MINUTES"))
    }
  }

  test("a new full_outer join whose only range condition is constant-only fails at start") {
    withJoinStateVersion(2) {
      val (leftInput, _, left, right) = inputs()
      val joined = left.join(right, expr("leftKey = rightKey AND CAST(lt AS LONG) > 10"),
          "full_outer")
        .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
      testStream(joined)(
        AddData(leftInput, (1, 5L)),
        StartStream(),
        ExpectFailure[AnalysisException]({ e =>
          checkError(
            e.asInstanceOf[AnalysisException],
            condition = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE.NO_EVICTION",
            parameters = Map(
              "joinType" -> "FULL OUTER", "stateSide" -> "right", "otherSide" -> "left"))
        }, typeIsSuperClass = true))
    }
  }
}
