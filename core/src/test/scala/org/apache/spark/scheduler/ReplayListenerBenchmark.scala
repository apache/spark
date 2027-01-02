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

package org.apache.spark.scheduler

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets.UTF_8

import org.apache.spark.benchmark.{Benchmark, BenchmarkBase}
import org.apache.spark.util.{JsonProtocol, Utils}

/**
 * Separates event-log line reading from JSON conversion using existing replay fixtures.
 * Run with: build/sbt "core/Test/runMain org.apache.spark.scheduler.ReplayListenerBenchmark"
 */
object ReplayListenerBenchmark extends BenchmarkBase {
  @volatile private var result = 0L

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    val fixtures = Seq("local-1422981780767", "local-1426633911242",
      "app-20180109111548-0000")
    val bytes = fixtures.flatMap { name =>
      Utils.tryWithResource(getClass.getResourceAsStream(s"/spark-events/$name")) { stream =>
        stream.readAllBytes().toSeq
      }
    }.toArray
    val lines = new String(bytes, UTF_8).linesIterator.toArray
    val repetitions = 128

    runBenchmark("Event log replay") {
      val benchmark = new Benchmark("Event log replay", lines.length.toLong * repetitions,
        output = output)
      benchmark.addCase("Read lines without parsing") { _ =>
        var characters = 0L
        for (_ <- 0 until repetitions) {
          val bus = new ReplayListenerBus()
          assert(bus.replay(new ByteArrayInputStream(bytes), "fixtures", eventsFilter = line => {
            characters += line.length
            false
          }))
        }
        result = characters
      }
      benchmark.addCase("Parse preloaded lines") { _ =>
        var events = 0L
        for (_ <- 0 until repetitions; line <- lines) {
          events += JsonProtocol.sparkEventFromJson(line).getClass.getName.length
        }
        result = events
      }
      benchmark.addCase("Read and parse lines") { _ =>
        for (_ <- 0 until repetitions) {
          val bus = new ReplayListenerBus()
          assert(bus.replay(new ByteArrayInputStream(bytes), "fixtures"))
        }
      }
      benchmark.run()
    }
  }
}
