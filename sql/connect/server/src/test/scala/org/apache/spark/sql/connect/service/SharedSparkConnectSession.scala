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

import org.scalatest.Suite

import org.apache.spark.sql.test.SharedSparkSession

/**
 * Mixin for Spark Connect test suites that use [[SparkConnectService.sessionManager]].
 *
 * Registers a base-session creator once per suite (beforeAll) so suite execution order in a
 * shared JVM does not matter, and flushes all sessions around every test (beforeEach / afterEach)
 * so no session leaks between tests or into the next suite.
 *
 * The creator is not cleared after the suite: [[SparkConnectService.start]] does not register one
 * while an earlier suite's service is still running.
 */
trait SharedSparkConnectSession extends SharedSparkSession { self: Suite =>

  protected override def beforeAll(): Unit = {
    super.beforeAll()
    SparkConnectService.sessionManager.resetBaseSessionForTesting()
    SparkConnectService.sessionManager.initializeBaseSession(() => spark.newSession())
  }

  protected override def beforeEach(): Unit = {
    super.beforeEach()
    SparkConnectService.sessionManager.invalidateAllSessions()
  }

  protected override def afterEach(): Unit = {
    SparkConnectService.sessionManager.invalidateAllSessions()
    super.afterEach()
  }
}
