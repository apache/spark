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

package org.apache.spark.sql.execution.python.streaming

import java.io.File
import java.nio.file.Files

import scala.concurrent.duration._

import org.apache.spark.SparkConf
import org.apache.spark.sql.{ForeachWriter, QueryTest, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs}
import org.apache.spark.sql.execution.datasources.v2.LowLatencyClock
import org.apache.spark.sql.execution.streaming.RealTimeTrigger
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.SystemClock

private[streaming] object PythonRealTimeWorkerEnv {
  val script: String = """
    |import os
    |import time
    |from pyspark import TaskContext
    |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
    |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
    |
    |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
    |    def initialOffset(self):
    |        return {"0": 0}
    |    def planInputPartitions(self, start):
    |        return [InputPartition(start["0"])]
    |    def open(self, partition):
    |        self.offset = partition.value
    |    def poll(self, timeout):
    |        time.sleep(min(timeout, 0.01))
    |        self.offset += 1
    |        names = ("OMP_NUM_THREADS", "SPARK_HIDE_TRACEBACK",
    |                 "SPARK_SIMPLIFIED_TRACEBACK", "SPARK_TRACEBACK_WITH_LOCALS")
    |        values = tuple(os.environ.get(name) for name in names)
    |        return iter([values + (TaskContext.get().cpus(),)]), self.offset
    |
    |class FinitePythonSource(DataSource):
    |    def schema(self):
    |        return "omp STRING, hide STRING, simplified STRING, locals STRING, cpus INT"
    |    def streamReader(self, schema):
    |        return Reader()
    |""".stripMargin
}

class PythonRealTimeWorkerEnvSuite extends QueryTest with SharedSparkSession {
  protected def expectedOmp: String = "2"

  override def sparkConf: SparkConf = super.sparkConf
    .remove("spark.executorEnv.OMP_NUM_THREADS")
    .set("spark.master", "local[2]")
    .set("spark.task.cpus", "2")

  test("RTM worker respects the executor OMP setting or defaults to task CPUs") {
    assume(shouldTestPandasUDFs)
    val source =
      createUserDefinedPythonDataSource("FinitePythonSource", PythonRealTimeWorkerEnv.script)
    // Copies spark.executorEnv entries into the function, as the Python client does.
    sparkConf.getExecutorEnv.foreach { case (name, value) =>
      source.dataSourceCls.envVars.put(name, value)
    }
    spark.dataSource.registerPython("FinitePythonSource", source)
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
      SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
        "false") {
      withTempDir { directory =>
        val output = new File(directory, "output").getCanonicalPath
        val previousClock = LowLatencyClock.getClock
        LowLatencyClock.setClock(new SystemClock)
        try {
          val query = spark.readStream.format("FinitePythonSource").load()
            .writeStream.outputMode("update").option("mode", "atLeastOnce")
            .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = {
                val values = s"${row.getString(0)},${row.getInt(4)}"
                Files.writeString(new File(output).toPath, values)
              }
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          try {
            val expected = s"$expectedOmp,2"
            eventually(timeout(10.seconds)) {
              assert(query.exception.isDefined ||
                Files.readString(new File(output).toPath) == expected)
            }
            query.exception.foreach(throw _)
            info(s"Verified worker OMP and task CPUs: $expected")
          } finally query.stop()
        } finally LowLatencyClock.setClock(previousClock)
      }
    }
  }
}

class PythonRealTimeWorkerExplicitOmpSuite extends PythonRealTimeWorkerEnvSuite {
  override protected def expectedOmp: String = "7"

  override def sparkConf: SparkConf = super.sparkConf
    .set("spark.executorEnv.OMP_NUM_THREADS", "7")
}
