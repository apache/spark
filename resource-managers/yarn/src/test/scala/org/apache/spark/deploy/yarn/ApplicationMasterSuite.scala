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

package org.apache.spark.deploy.yarn

import java.io.IOException

import org.apache.hadoop.yarn.api.records.{ContainerExitStatus, FinalApplicationStatus}
import org.apache.hadoop.yarn.conf.YarnConfiguration

import org.apache.spark.{SparkConf, SparkFunSuite}
import org.apache.spark.deploy.yarn.config._
import org.apache.spark.util.ManualClock

class ApplicationMasterSuite extends SparkFunSuite {

  test("history url with hadoop and spark substitutions") {
    val host = "rm.host.com"
    val port = 18080
    val sparkConf = new SparkConf()

    sparkConf.set(HISTORY_SERVER_ADDRESS,
      "http://${hadoopconf-yarn.resourcemanager.hostname}:${spark.history.ui.port}")
    val yarnConf = new YarnConfiguration()
    yarnConf.set("yarn.resourcemanager.hostname", host)
    val appId = "application_123_1"
    val attemptId = appId + "_1"

    val shsAddr = ApplicationMaster
      .getHistoryServerAddress(sparkConf, yarnConf, appId, attemptId)

    assert(shsAddr === s"http://${host}:${port}/history/${appId}/${attemptId}")
  }

  test("SPARK-22876: skip the attempt history lookup when the attempt number decides") {
    val clock = new ManualClock(100000L)
    var lookupCalled = false
    def unexpectedLookup(cutoff: Long): Seq[(Long, Option[Int])] = {
      lookupCalled = true
      throw new IOException("Unexpected attempt history lookup")
    }

    for (attempt <- Seq(1, 2, 3)) {
      assert(ApplicationMaster.isLastAttempt(
        attempt, 2, FinalApplicationStatus.SUCCEEDED, Some(60000L), clock)(
        unexpectedLookup) == (attempt >= 2))
      for (interval <- Seq(None, Some(0L), Some(-1000L))) {
        assert(ApplicationMaster.isLastAttempt(
          attempt, 2, FinalApplicationStatus.FAILED, interval, clock)(
          unexpectedLookup) == (attempt >= 2))
      }
    }

    assert(!ApplicationMaster.isLastAttempt(
      1, 2, FinalApplicationStatus.FAILED, Some(60000L), clock)(unexpectedLookup))
    assert(!lookupCalled)
  }

  test("SPARK-22876: fall back to the attempt number when history cannot be loaded") {
    val clock = new ManualClock(100000L)
    var lookupCalled = false
    assert(ApplicationMaster.isLastAttempt(
      2, 2, FinalApplicationStatus.FAILED, Some(60000L), clock) { _ =>
      lookupCalled = true
      throw new IOException("ResourceManager unavailable")
    })
    assert(lookupCalled)
  }

  test("SPARK-22876: count recent failures and include the current attempt") {
    val clock = new ManualClock(100000L)
    def isLast(limit: Int, attempts: (Long, Option[Int])*): Boolean = {
      ApplicationMaster.isLastAttempt(
        3, limit, FinalApplicationStatus.FAILED, Some(60000L), clock)(_ => attempts.toList)
    }

    assert(!isLast(2))
    assert(!isLast(2, (39999L, Some(1))))
    assert(isLast(2, (40000L, Some(1))))
    assert(isLast(2, (50000L, None)))

    val ignoredStatuses = Seq(
      ContainerExitStatus.PREEMPTED,
      ContainerExitStatus.ABORTED,
      ContainerExitStatus.DISKS_FAILED,
      ContainerExitStatus.KILLED_BY_RESOURCEMANAGER)
    ignoredStatuses.foreach { status =>
      assert(!isLast(2, (50000L, Some(status))))
    }

    assert(!isLast(3, (50000L, Some(1))))
    assert(isLast(3, (50000L, Some(1)), (60000L, None)))
  }

  test("SPARK-22876: recheck the window after loading attempt history") {
    val clock = new ManualClock(100000L)
    var lookupCutoff = 0L
    assert(!ApplicationMaster.isLastAttempt(
      2, 2, FinalApplicationStatus.FAILED, Some(60000L), clock) { cutoff =>
      lookupCutoff = cutoff
      clock.advance(1L)
      Seq((cutoff, Some(1)))
    })
    assert(lookupCutoff == 40000L)
  }
}
