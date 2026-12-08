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

package org.apache.spark.rdd

import org.apache.spark._
import org.apache.spark.internal.config.SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD

class DistinctSuite extends SparkFunSuite with SharedSparkContext {
  conf.set(SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD, 10)

  test("SPARK-62735: distinct with a known partitioner reports spill bytes") {
    val input = sc.parallelize(0 until 100, 1).map(i => (i, i))
      .partitionBy(new HashPartitioner(1))
      .mapPartitions(it => it.flatMap(row => Iterator(row, row)), preservesPartitioning = true)
    val distinct = input.distinct()
    assert(distinct.partitioner == input.partitioner)
    val result = distinct.mapPartitions { it =>
      val rows = it.toArray
      val metrics = TaskContext.get().taskMetrics()
      Iterator((rows.toSet, metrics.memoryBytesSpilled, metrics.diskBytesSpilled))
    }.collect()
    assert(result.length == 1)
    assert(result.head._1 == (0 until 100).map(i => (i, i)).toSet)
    assert(result.head._2 > 0)
    assert(result.head._3 > 0)
  }
}
