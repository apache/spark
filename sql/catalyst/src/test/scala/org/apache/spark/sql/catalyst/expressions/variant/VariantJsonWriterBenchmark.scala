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

package org.apache.spark.sql.catalyst.expressions.variant

import java.io.CharArrayWriter

import org.apache.spark.benchmark.{Benchmark, BenchmarkBase}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, JsonArray, JsonConstructorNullBehavior}
import org.apache.spark.sql.catalyst.json.{JacksonGenerator, JSONOptions}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{LongType, StringType, StructType, VariantType}
import org.apache.spark.types.variant.VariantBuilder
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}

/**
 * Measures serialization of small VARIANT values, excluding JSON parsing.
 * Run with build/sbt "catalyst/Test/runMain <this class>".
 */
object VariantJsonWriterBenchmark extends BenchmarkBase {
  @volatile private var totalLength = 0L

  private def compare(name: String)(prepare: => () => Int): Unit = runBenchmark(name) {
    val rows = 200000
    val benchmark = new Benchmark(name, rows, output = output)
    Seq(false, true).foreach { enabled =>
      val conf = new SQLConf
      conf.setConf(SQLConf.VARIANT_INCREMENTAL_JSON_WRITER_ENABLED, enabled)
      benchmark.addTimerCase(s"incremental = $enabled") { timer =>
        SQLConf.withExistingConf(conf) {
          val render = prepare
          var length = 0L
          var i = 0
          timer.startTiming()
          while (i < rows) {
            length += render()
            i += 1
          }
          timer.stopTiming()
          totalLength = length
        }
      }
    }
    benchmark.run(relativeTime = true)
  }

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    def variant(text: String): VariantVal = {
      val v = VariantBuilder.parseJson(text, false)
      new VariantVal(v.getValue, v.getMetadata)
    }

    val schema = new StructType().add("id", LongType).add("v", VariantType)
    Seq("42", "1.5").foreach { text =>
      val row = InternalRow(1L, variant(text))
      compare(s"JacksonGenerator with $text") {
        val out = new CharArrayWriter()
        val gen = new JacksonGenerator(schema, out, new JSONOptions(Map.empty, "UTC"))
        () => {
          out.reset()
          gen.write(row)
          gen.flush()
          out.toString.length
        }
      }
    }

    val input = InternalRow(variant("42"), variant("1.5"), variant("42"))
    compare("JSON_ARRAY of three scalar variants") {
      val refs = (0 until 3).map(BoundReference(_, VariantType, nullable = false))
      val flags = Seq.fill(3)(false)
      val array = JsonArray(refs, flags, flags, JsonConstructorNullBehavior.Null,
        StringType, Some("UTC"))
      () => array.eval(input).asInstanceOf[UTF8String].numBytes()
    }
  }
}
