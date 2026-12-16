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

package org.apache.spark.sql.execution.python

import org.apache.spark.{SparkConf, SparkEnv}
import org.apache.spark.internal.config.Python.PYTHON_WORKER_REUSE
import org.apache.spark.sql.{IntegratedUDFTestUtils, QueryTest}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.LongType

/**
 * SPARK-61998: The Python worker factories of a session stop when the session ends, also when
 * its tasks do not reuse their workers and so close them instead of releasing them for reuse.
 */
class PythonWorkerReleaseSuite extends QueryTest with SharedSparkSession {
  import IntegratedUDFTestUtils._

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(PYTHON_WORKER_REUSE, false)

  test("SPARK-61998: Ending a session stops its Python worker factories when its tasks do not " +
      "reuse their workers") {
    assume(shouldTestPythonUDFs)
    val session = spark.newSession()
    val uuid = session.sessionUUID
    val pythonUDF = TestPythonUDF(name = "pyUDF", Some(LongType))
    assert(session.range(4).repartition(2).select(pythonUDF(col("id"))).collect().length === 4)
    val factories = SparkEnv.get.pythonWorkerFactories(uuid)
    assert(factories.nonEmpty)

    session.artifactManager.cleanUpResourcesForTesting()
    assert(SparkEnv.get.pythonWorkerFactories(uuid).isEmpty)
    assert(factories.forall(_.isStopped))
  }

  test("SPARK-61998: Ending a session without artifact isolation stops the Python worker " +
      "factories that worker logging gives it") {
    assume(shouldTestPythonUDFs)
    val session = spark.newSession()
    session.conf.set(SQLConf.ARTIFACTS_SESSION_ISOLATION_ENABLED.key, "false")
    session.conf.set(SQLConf.PYTHON_WORKER_LOGGING_ENABLED.key, "true")
    assert(session.artifactManager.state === null)
    val uuid = session.sessionUUID
    val pythonUDF = TestPythonUDF(name = "pyUDF", Some(LongType))
    assert(session.range(4).repartition(2).select(pythonUDF(col("id"))).collect().length === 4)
    val factories = SparkEnv.get.pythonWorkerFactories(uuid)
    assert(factories.nonEmpty)

    session.artifactManager.cleanUpResourcesForTesting()
    assert(SparkEnv.get.pythonWorkerFactories(uuid).isEmpty)
    assert(factories.forall(_.isStopped))
  }
}
