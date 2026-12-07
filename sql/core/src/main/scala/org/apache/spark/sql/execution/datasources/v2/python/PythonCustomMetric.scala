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
package org.apache.spark.sql.execution.datasources.v2.python

import org.apache.spark.sql.connector.metric.{CustomMetric, CustomTaskMetric}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.python.PythonSQLMetrics
import org.apache.spark.util.Utils


class PythonCustomMetric(
    override val name: String,
    override val description: String) extends CustomMetric {
  // To allow the aggregation can be called. See `SQLAppStatusListener.aggregateMetrics`
  def this() = this(null, null)

  override def aggregateTaskMetrics(taskMetrics: Array[Long]): String = {
    // Every value comes from a task, but this method does not get which task reported the max.
    // So unlike `MetricUtils.stringValue`, this shows neither "(driver)" nor a stage and task.
    val values = taskMetrics.filter(_ >= 0).sorted
    if (values.length <= 1) {
      Utils.bytesToString(values.headOption.getOrElse(0L))
    } else {
      val Seq(sum, min, med, max) =
        Seq(values.sum, values.head, values(values.length / 2), values.last)
          .map(Utils.bytesToString(_))
      s"total (min, med, max)\n$sum ($min, $med, $max)"
    }
  }
}

class PythonCustomTaskMetric(
    override val name: String,
    override val value: Long) extends CustomTaskMetric


object PythonCustomMetric {
  // Creates new metrics on every call. Each reader or writer must have its own metrics, as it
  // reports their values as the values of its task.
  def newPythonMetrics(): Map[String, SQLMetric] = {
    // Dummy SQLMetrics. The result is manually reported via DSv2 interface
    // via passing the value to `CustomTaskMetric`. Note that `pythonOtherMetricsDesc`
    // is not used when it is reported. It is to reuse existing Python runner.
    // See also `UserDefinedPythonDataSource.createPythonMetrics`.
    PythonSQLMetrics.pythonSizeMetricsDesc.keys
      .map(_ -> new SQLMetric("size", -1)).toMap ++
      PythonSQLMetrics.pythonTimingMetricsDesc.keys
        .map(_ -> new SQLMetric("timing", -1)).toMap ++
      PythonSQLMetrics.pythonOtherMetricsDesc.keys
        .map(_ -> new SQLMetric("sum", -1)).toMap
  }
}
