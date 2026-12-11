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

package org.apache.spark.sql.execution

import org.apache.spark.{HashPartitioner, SparkConf}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.aggregate.ObjectHashAggregateExec
import org.apache.spark.sql.functions.{col, collect_list}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests that an operator's `spill size` metric only counts its own spills, while the task's
 * spill metrics still include the spills of every operator of the task.
 */
class SpillMetricAttributionSuite extends SharedSparkSession {
  import testImplicits._

  override protected def sparkConf: SparkConf = super.sparkConf
    // Force the RDD-based input to spill in the same task as the operator under test.
    .set("spark.shuffle.spill.numElementsForceSpillThreshold", "10")
    .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")

  /**
   * An RDD whose iterator spills in the task that consumes it: `distinct` keeps the partitioner,
   * so it deduplicates each partition in an `ExternalAppendOnlyMap` instead of shuffling. Both
   * partitions spill, and `coalesce(1)` computes the second one only after the operator under
   * test has started reading its input, so that spill happens while the operator runs.
   */
  private def spillingInput(): DataFrame = {
    sparkContext.parallelize(0 until 100, 2)
      .map(i => (i, i))
      .partitionBy(new HashPartitioner(2))
      .mapPartitions(it => it.flatMap(pair => Iterator(pair, pair)), preservesPartitioning = true)
      .distinct()
      .coalesce(1)
      .toDF("k", "v")
  }

  /** Run the query and return the spill bytes summed over the tasks it ran. */
  private def taskSpillBytes(df: DataFrame): (Long, Long) = {
    val sc = spark.sparkContext
    var memoryBytes = 0L
    var diskBytes = 0L
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = synchronized {
        memoryBytes += taskEnd.taskMetrics.memoryBytesSpilled
        diskBytes += taskEnd.taskMetrics.diskBytesSpilled
      }
    }
    sc.addSparkListener(listener)
    try {
      df.collect()
      sc.listenerBus.waitUntilEmpty()
    } finally {
      sc.removeSparkListener(listener)
    }
    (memoryBytes, diskBytes)
  }

  test("SPARK-62735: an in-memory sort reports no spill size when its input spills") {
    // The filter keeps the rows that reach the sort below the force-spill threshold, so the sort
    // stays in memory while the RDD deduplication spills.
    val df = spillingInput().where(col("k") < 5).sortWithinPartitions(col("k"))
    val sorts = df.queryExecution.executedPlan.collect { case s: SortExec => s }
    assert(sorts.length === 1)

    val (memoryBytes, _) = taskSpillBytes(df)
    assert(memoryBytes > 0)
    assert(sorts.head.metrics("spillSize").value === 0)
  }

  test("SPARK-62735: an in-memory aggregation reports no spill size when its input spills") {
    val df = spillingInput().agg(collect_list(col("v")))
    val aggregates = df.queryExecution.executedPlan.collect {
      case a: ObjectHashAggregateExec => a
    }
    assert(aggregates.nonEmpty)

    val (memoryBytes, _) = taskSpillBytes(df)
    assert(memoryBytes > 0)
    aggregates.foreach { agg =>
      assert(agg.metrics("spillSize").value === 0)
    }
  }
}
