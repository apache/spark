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

package org.apache.spark.sql

import java.nio.ByteBuffer
import java.util.UUID

import org.apache.spark.sql.execution.FilterExec
import org.apache.spark.sql.execution.joins._
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.UuidType

class UuidRelationalSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  private val nil = new UUID(0L, 0L)
  private val lowBit = new UUID(0L, Long.MinValue)
  private val highBit = new UUID(Long.MinValue, 0L)
  private val allOnes = new UUID(-1L, -1L)

  private def withUuidSQL(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.UUID_TYPE_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      SQLConf.DATAFRAME_RETAIN_GROUP_COLUMNS.key -> "true")(f)
  }

  // Use an RDD so the optimizer cannot evaluate projections on a LocalRelation.
  private def keys(values: UUID*): DataFrame = {
    val rows = spark.sparkContext.parallelize(values.zipWithIndex, 2)
    spark.createDataFrame(rows).toDF("k", "pos")
  }

  testWithWholeStageCodegenOnAndOff("UUID hash and shuffle parity with BINARY") { enabled =>
    val mode = if (enabled.toBoolean) "CODEGEN_ONLY" else "NO_CODEGEN"
    withUuidSQL {
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
        val example = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
        val rows = Seq(nil, lowBit, example, null, highBit, example, allOnes).map { k =>
          val bytes = if (k == null) null else {
            ByteBuffer.allocate(16).putLong(k.getMostSignificantBits)
              .putLong(k.getLeastSignificantBits).array()
          }
          (k, bytes)
        }
        val df = spark.createDataFrame(spark.sparkContext.parallelize(rows, 2)).toDF("k", "b")
        assert(df.schema("k").dataType == UuidType)

        def hashes(c: Column, partition: Column): Seq[Column] = Seq(
          $"k", partition, hash(c), xxhash64(c), hash(lit(17), c, c), xxhash64(lit(17), c, c),
          hash(struct(array(c))), xxhash64(struct(array(c))))

        val partitions = 5
        checkAnswer(
          df.repartition(partitions, $"k").select(hashes($"k", spark_partition_id()): _*),
          df.select(hashes($"b", pmod(hash($"b"), lit(partitions))): _*))
      }
    }
  }

  for ((hint, operator) <- Seq(
      "BROADCAST" -> classOf[BroadcastHashJoinExec],
      "SHUFFLE_HASH" -> classOf[ShuffledHashJoinExec],
      "MERGE" -> classOf[SortMergeJoinExec])) {
    test(s"UUID $hint join distinguishes ordinary and null-safe equality") {
      withUuidSQL {
        // Keep nulls in the inputs: otherwise inferred IS NOT NULL filters can remove them
        // before the join even when neither side has an explicit filter.
        withSQLConf(
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
          val left = keys(nil, lowBit, null, nil, highBit).as("l")
          val right = keys(highBit, nil, allOnes, null, nil).as("r")
          val matches = Seq(
            Row(nil, 0, 1), Row(nil, 0, 4), Row(nil, 3, 1), Row(nil, 3, 4), Row(highBit, 4, 0))
          def checkJoin(condition: Column, expected: Seq[Row]): Unit = {
            val joined = left.join(right.hint(hint), condition)
              .select($"l.k", $"l.pos", $"r.pos")
            checkAnswer(joined, expected)
            val plan = joined.queryExecution.executedPlan
            assert(plan.exists(operator.isInstance), plan)
            assert(!plan.exists(_.isInstanceOf[FilterExec]), plan)
          }
          checkJoin($"l.k" === $"r.k", matches)
          checkJoin($"l.k" <=> $"r.k", matches :+ Row(null, 2, 3))
        }
      }
    }
  }

  testWithWholeStageCodegenOnAndOff("standalone UUID min and max use unsigned order") { enabled =>
    val mode = if (enabled.toBoolean) "CODEGEN_ONLY" else "NO_CODEGEN"
    withUuidSQL {
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
        val df = keys(highBit, nil, allOnes, lowBit, null)
        checkAnswer(df.select(min($"k"), max($"k")), Row(nil, allOnes))
      }
    }
  }

  test("UUID grouping, distinct aggregates and nested keys use all 128 bits") {
    withUuidSQL {
      val df = keys(highBit, nil, null, lowBit, nil, highBit, null).select($"k")
      checkAnswer(df.groupBy("k").count(), Seq(
        Row(highBit, 2L), Row(nil, 2L), Row(null, 2L), Row(lowBit, 1L)))
      checkAnswer(df.select(count($"k"), count_distinct($"k"), min($"k"), max($"k"),
        sort_array(collect_set($"k"))), Row(5L, 3L, nil, highBit, Seq(nil, lowBit, highBit)))
      checkAnswer(df.select(struct(array($"k"))).distinct(), Seq(
        Row(Row(Seq(highBit))), Row(Row(Seq(nil))), Row(Row(Seq(null))), Row(Row(Seq(lowBit)))))
    }
  }

  test("UUID set operations distinguish nil from null and preserve ALL multiplicities") {
    withUuidSQL {
      val left = keys(nil, lowBit, null, nil, lowBit, nil).select($"k")
      val right = keys(highBit, nil, null, nil).select($"k")
      checkAnswer(left.union(right).distinct(), Seq(Row(nil), Row(lowBit), Row(highBit), Row(null)))
      checkAnswer(left.intersect(right), Seq(Row(nil), Row(null)))
      checkAnswer(left.intersectAll(right), Seq(Row(nil), Row(nil), Row(null)))
      checkAnswer(left.except(right), Row(lowBit))
      checkAnswer(left.exceptAll(right), Seq(Row(nil), Row(lowBit), Row(lowBit)))

      // With both nil and null on both sides, a spurious match can go unnoticed.
      val onlyNil = keys(nil).select($"k")
      val onlyNull = keys(null).select($"k")
      checkAnswer(onlyNil.intersect(onlyNull), Seq.empty[Row])
      checkAnswer(onlyNil.except(onlyNull), Row(nil))
      checkAnswer(onlyNull.except(onlyNil), Row(null))
    }
  }

  test("spilled windows partition by UUID and order both words as unsigned") {
    withUuidSQL {
      withSQLConf(
          SQLConf.WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD.key -> "1",
          SQLConf.WINDOW_EXEC_BUFFER_SPILL_THRESHOLD.key -> "1") {
        val beforeLow = new UUID(0L, Long.MaxValue)
        val beforeHigh = new UUID(Long.MaxValue, -1L)
        // The second and last values must differ even after spilling.
        val rows = Seq((nil, lowBit), (highBit, highBit), (nil, beforeLow), (highBit, beforeHigh),
          (nil, allOnes), (highBit, allOnes))
        val df = spark.createDataFrame(spark.sparkContext.parallelize(rows, 2)).toDF("k", "v")
        val w = Window.partitionBy($"k").orderBy($"v")
        val full = w.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
        val result = df.select($"k", $"v", lag($"v", 1).over(w), lead($"v", 1).over(w),
          first_value($"v").over(full), last_value($"v").over(full), nth_value($"v", 2).over(full))
          .orderBy($"k", $"v")
        checkAnswer(result, Seq(
          Row(nil, beforeLow, null, lowBit, beforeLow, allOnes, lowBit),
          Row(nil, lowBit, beforeLow, allOnes, beforeLow, allOnes, lowBit),
          Row(nil, allOnes, lowBit, null, beforeLow, allOnes, lowBit),
          Row(highBit, beforeHigh, null, highBit, beforeHigh, allOnes, highBit),
          Row(highBit, highBit, beforeHigh, allOnes, beforeHigh, allOnes, highBit),
          Row(highBit, allOnes, highBit, null, beforeHigh, allOnes, highBit)))
        val plan = result.queryExecution.executedPlan
        val spills = plan.collect { case win: WindowExec => win.metrics("spillSize").value }
        assert(spills.exists(_ > 0), plan)
      }
    }
  }
}
