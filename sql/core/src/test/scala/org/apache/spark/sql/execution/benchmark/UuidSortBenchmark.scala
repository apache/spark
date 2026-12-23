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

package org.apache.spark.sql.execution.benchmark

import java.util.{Random, UUID}

import org.apache.spark.benchmark.Benchmark
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders
import org.apache.spark.sql.catalyst.util.UuidUtils
import org.apache.spark.sql.internal.SQLConf

/**
 * Compare UUID and BINARY sorts of the same 16-byte keys in a single partition.
 * To run this benchmark:
 * {{{
 *   1. without sbt:
 *      bin/spark-submit --class <this class> \
 *        --jars <spark core test jar>,<spark catalyst test jar> <spark sql test jar>
 *   2. build/sbt "sql/Test/runMain <this class>"
 *   3. generate results:
 *      SPARK_GENERATE_BENCHMARK_FILES=1 build/sbt "sql/Test/runMain <this class>"
 *      Results will be written to "benchmarks/UuidSortBenchmark-results.txt" on JDK 21
 *      and "benchmarks/UuidSortBenchmark-jdk25-results.txt" on JDK 25.
 * }}}
 */
object UuidSortBenchmark extends SqlBasedBenchmark {
  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    val rows = 2000000
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      for (tied <- Seq(false, true)) {
        val name = if (tied) "Identical first eight bytes" else "Random keys"
        val ids = spark.range(0, rows, 1, 1).mapPartitions { input =>
          val random = new Random(42L)
          input.map { _ =>
            val high = random.nextLong()
            new UUID(if (tied) 0L else high, random.nextLong())
          }
        }(AgnosticEncoders.UuidEncoder).cache()
        val bytes = ids.map(UuidUtils.toBytes)(Encoders.BINARY).cache()
        try {
          // Materialize both inputs outside the timed region.
          ids.count()
          bytes.count()
          runBenchmark(name) {
            val benchmark = new Benchmark(name, rows, output = output)
            for ((label, data) <- Seq("UUID" -> ids.toDF("id"), "BINARY" -> bytes.toDF("id"))) {
              benchmark.addCase(label, 5) { _ =>
                // Count the physical rows so the optimizer cannot eliminate the sort.
                data.sortWithinPartitions("id").queryExecution.toRdd.count()
              }
            }
            benchmark.run()
          }
        } finally {
          bytes.unpersist(blocking = true)
          ids.unpersist(blocking = true)
        }
      }
    }
  }
}
