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

import java.io.File

import org.apache.spark._
import org.apache.spark.internal.config.{
  SHUFFLE_SPILL_INITIAL_MEM_THRESHOLD,
  SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD}

class CoGroupedRDDSuite extends SparkFunSuite with LocalSparkContext {
  test("SPARK-62735: cogroup reports spilled bytes in task metrics") {
    // Force spills by element count and disable the memory-based spill so the test does not
    // depend on how much memory the memory manager grants.
    val conf = new SparkConf(false)
      .set(SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD, 10)
      .set(SHUFFLE_SPILL_INITIAL_MEM_THRESHOLD, Long.MaxValue)
    sc = new SparkContext("local", "test", conf)

    val left = sc.parallelize((0 until 50).map(i => (i, i)), 1)
    val right = sc.parallelize((0 until 50).map(i => (i, -i)), 1)
    // Read the metrics from the narrow stage that consumes the cogroup output, so they belong
    // to the same task that built the ExternalAppendOnlyMap in CoGroupedRDD.compute.
    val result = left.cogroup(right, 1).mapPartitions { it =>
      // Compare against the size of the spill files, measured before consuming the iterator,
      // so that a caller reporting the same bytes again would not go unnoticed.
      val spilledOnDisk = CoGroupedRDDSuite.tempLocalBlockBytes()
      val metrics = TaskContext.get().taskMetrics()
      val memorySpilled = metrics.memoryBytesSpilled
      val diskSpilled = metrics.diskBytesSpilled
      val rows = it.toArray
      Iterator((rows.length, memorySpilled, diskSpilled, spilledOnDisk))
    }.collect()

    assert(result.length === 1)
    assert(result.head._1 === 50)
    assert(result.head._2 > 0)
    assert(result.head._3 > 0)
    assert(result.head._3 === result.head._4)
  }
}

object CoGroupedRDDSuite {
  /** Sum of the sizes of the task's temp local block files, which hold the spills. */
  private def tempLocalBlockBytes(): Long = {
    def files(dir: File): Seq[File] =
      Option(dir.listFiles()).getOrElse(Array.empty[File]).toSeq

    SparkEnv.get.blockManager.diskBlockManager.localDirs.toSeq
      .flatMap(files)
      .flatMap(f => if (f.isDirectory) files(f) else Seq(f))
      .filter(_.getName.startsWith("temp_local_"))
      .map(_.length())
      .sum
  }
}
