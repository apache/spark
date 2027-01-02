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

package org.apache.spark.sql.execution.joins

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.read.{ExternalLookupReader, ExternalLookupResultCursor}
import org.apache.spark.sql.execution.metric.SQLMetric

/** The connector metrics that the lookup readers of one task report. */
class ExternalLookupReaderMetricsSuite extends SparkFunSuite {

  /**
   * A reader that reports `value` for the metric `rows`, and rejects a metrics read once it is
   * closed. Two readers with the same `name` are equal, but each owns its own state.
   */
  private case class MetricsReader(name: String) extends ExternalLookupReader {
    var value = 1L
    var closed = false
    var onSample: () => Unit = () => ()

    override def currentMetricsValues(): Array[CustomTaskMetric] = {
      if (closed) throw new IllegalStateException(s"$name: metrics read after close")
      val sample = onSample
      onSample = () => ()
      sample()
      val current = value
      Array(new CustomTaskMetric {
        override def name(): String = "rows"
        override def value(): Long = current
      })
    }

    override def lookupBatch(uniqueParameters: Array[InternalRow]): ExternalLookupResultCursor =
      throw new UnsupportedOperationException()

    override def close(): Unit = closed = true
  }

  private def readersWithMetric(): (TaskLookupReaders, SQLMetric) = {
    val metric = new SQLMetric("sum")
    (new TaskLookupReaders(Map(ExternalLookupJoinExec.sourceMetricKey("rows") -> metric)), metric)
  }

  test("a closing reader is removed by identity, so an equal reader keeps being sampled") {
    val (readers, metric) = readersWithMetric()
    val first = MetricsReader("reader")
    val second = MetricsReader("reader")
    assert(first === second)
    assert(!(first eq second))
    first.value = 1L
    second.value = 2L
    readers.opened(first)
    readers.opened(second)
    // The second reader closes first, as a join does: its final values, then its close.
    readers.closing(second)
    second.close()
    // A later sample reads only the reader that is still open, not the closed one: the metric is
    // the first reader's live 1 plus the second reader's final 2.
    readers.report()
    assert(metric.value === 3L)
  }

  test("a reader that closes while it is sampled counts its final values once") {
    val (readers, metric) = readersWithMetric()
    val reader = MetricsReader("reader")
    readers.opened(reader)
    // The close comes after the sample has read the reader, and before the sample merges.
    reader.onSample = () => readers.closing(reader)
    readers.report()
    assert(metric.value === 1L)
  }
}
