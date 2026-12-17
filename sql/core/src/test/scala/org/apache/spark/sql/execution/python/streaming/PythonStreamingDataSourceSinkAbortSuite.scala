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

import scala.concurrent.duration._

import org.apache.spark.SparkConf
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs}
import org.apache.spark.sql.execution.python.PythonDataSourceSuiteBase
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamingQuery

/**
 * The abort of a Python streaming sink reuses an idle sink-commit worker of the driver only when
 * the queries share one worker pool, as they do without artifact isolation, which is how PySpark
 * Classic and spark-shell run. With isolation, each run has its own pool, so the case needs a
 * session that is created without it, which a config cannot change afterwards.
 */
class PythonStreamingDataSourceSinkAbortSuite extends PythonDataSourceSuiteBase {
  import testImplicits._

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ARTIFACTS_SESSION_ISOLATION_ENABLED.key, "false")

  // When the write job of the first micro-batch of a run fails on its own, Spark calls the abort
  // of the sink, which first creates the data source because nothing has cached one in that run.
  // Stopping the query while that creation waits for its worker must not end the creation: the
  // exception of an ended creation would only be kept as a suppressed exception of the write
  // failure, and the abort of the sink would never run, although it runs without the interrupt
  // behavior when the driver has an idle sink-commit worker, as an earlier query that committed
  // leaves one. So the test first runs a query that commits. The creation blocks for 5 seconds,
  // from the first failing write on, as a slow call to an external system would.
  test("SPARK-62898: stopping the query during the creation that its sink's abort runs " +
      "still aborts the sink") {
    assume(shouldTestPandasUDFs)
    val script =
      s"""
         |import os
         |import time
         |from pyspark.sql.datasource import DataSource, DataSourceStreamWriter
         |from pyspark.sql.datasource import WriterCommitMessage
         |
         |class FailingSinkWriter(DataSourceStreamWriter):
         |    def __init__(self, options):
         |        self.options = options
         |
         |    def write(self, iterator):
         |        for row in iterator:
         |            pass
         |        if self.options.get("fail") == "true":
         |            # From now on, the creation of the data source blocks, as the abort runs it.
         |            open(self.options["flag"], "w").close()
         |            raise Exception("the write job fails on its own")
         |        return WriterCommitMessage()
         |
         |    def commit(self, messages, batchId):
         |        open(self.options["committed"], "w").close()
         |
         |    def abort(self, messages, batchId):
         |        open(self.options["aborted"], "w").close()
         |
         |class $dataSourceName(DataSource):
         |    def __init__(self, options):
         |        super().__init__(options)
         |        if os.path.exists(options["flag"]) and not os.path.exists(options["started"]):
         |            with open(options["started"], "w") as f:
         |                f.write(str(os.getpid()))
         |            time.sleep(5)
         |
         |    def schema(self) -> str:
         |        return "id INT"
         |
         |    def streamWriter(self, schema, overwrite):
         |        return FailingSinkWriter(self.options)
         |""".stripMargin
    spark.dataSource.registerPython(
      dataSourceName, createUserDefinedPythonDataSource(dataSourceName, script))
    withTempDir { dir =>
      def start(name: String, input: MemoryStream[Int], fail: Boolean): StreamingQuery = {
        input.toDF()
          .writeStream
          .format(dataSourceName)
          .option("checkpointLocation", new File(dir, s"$name-checkpoint").getAbsolutePath)
          .option("fail", fail.toString)
          .option("flag", new File(dir, s"$name-flag").getAbsolutePath)
          .option("started", new File(dir, s"$name-creation-started").getAbsolutePath)
          .option("committed", new File(dir, s"$name-committed").getAbsolutePath)
          .option("aborted", new File(dir, s"$name-aborted").getAbsolutePath)
          .start(new File(dir, s"$name-output").getAbsolutePath)
      }
      // A query that commits leaves an idle sink-commit worker in the driver.
      val warmInput = MemoryStream[Int]
      val warm = start("warm", warmInput, fail = false)
      try {
        warmInput.addData(1, 2, 3)
        warm.processAllAvailable()
      } finally {
        warm.stop()
      }
      assert(new File(dir, "warm-committed").exists())

      val inputData = MemoryStream[Int]
      val q = start("failing", inputData, fail = true)
      try {
        inputData.addData(1, 2, 3)
        // The abort after the failed write job creates the data source, which blocks.
        eventually(timeout(60.seconds)) {
          assert(new File(dir, "failing-creation-started").exists())
        }
        q.stop()
        assert(!new File(dir, "failing-committed").exists())
        assert(new File(dir, "failing-aborted").exists(),
          "the abort of the sink did not run after the interrupt")
      } finally {
        q.stop()
      }
    }
  }
}
