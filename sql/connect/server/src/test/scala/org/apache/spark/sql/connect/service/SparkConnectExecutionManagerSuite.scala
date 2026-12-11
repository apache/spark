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
package org.apache.spark.sql.connect.service

import org.apache.spark.{SparkEnv, SparkIllegalArgumentException}
import org.apache.spark.sql.connect.config.Connect
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Test suite for SparkConnectExecutionManager.
 */
class SparkConnectExecutionManagerSuite extends SharedSparkSession {

  test("SPARK-62721: Reject a negative abandoned tombstones size") {
    val key = Connect.CONNECT_EXECUTE_MANAGER_ABANDONED_TOMBSTONES_SIZE.key
    try {
      SparkEnv.get.conf.set(key, "-1")
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          new SparkConnectExecutionManager()
        },
        condition = "INVALID_CONF_VALUE.REQUIREMENT",
        parameters = Map(
          "confName" -> key,
          "confValue" -> "-1",
          "confRequirement" -> "The abandoned tombstones size must be non-negative."))
      // Zero, which keeps no tombstones, is still allowed.
      SparkEnv.get.conf.set(key, "0")
      assert(new SparkConnectExecutionManager().listAbandonedExecutions.isEmpty)
    } finally {
      SparkEnv.get.conf.remove(key)
    }
  }
}
