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
 * Caches a base session of this suite once per suite (beforeAll), replacing any creator or base
 * session an earlier suite in the same JVM left behind, and flushes the sessions of the global
 * manager around every test (beforeEach / afterEach) so they do not leak between tests.
 *
 * No creator is registered, so [[SparkConnectService.start]] in a later suite can register its
 * own. Until a reset, the cached session still takes precedence over that creator. Once this
 * suite stops its context, a later suite gets sessions from its own default session through the
 * stopped-context fallback.
 */
trait SharedSparkConnectSession extends SharedSparkSession { self: Suite =>

  protected override def beforeAll(): Unit = {
    super.beforeAll()
    SparkConnectService.sessionManager.resetBaseSessionForTesting()
    SparkConnectService.sessionManager.setBaseSessionForTesting(spark.newSession())
  }

  protected override def beforeEach(): Unit = {
    super.beforeEach()
    SparkConnectService.sessionManager.invalidateAllSessions()
  }

  protected override def afterEach(): Unit = {
    try {
      SparkConnectService.sessionManager.invalidateAllSessions()
    } finally {
      super.afterEach()
    }
  }
}
