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

package org.apache.spark.sql.pipelines.util

import scala.collection.mutable
import scala.util.Try

import org.apache.hadoop.fs.Path

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.internal.StaticSQLConf

object SparkSessionUtils extends Logging {

  /**
   * Sets all SQL configurations specified in `pairs`, calls `f`, and then restores all SQL
   * configurations.
   *
   * Every pair is set, so a pair the session cannot modify throws as `spark.conf.set` does. A
   * pipeline's flows only pass pairs that were checked before analysis; see
   * [[modifiablePipelineConfs]].
   */
  def withSqlConf[T](spark: SparkSession, pairs: (String, String)*)(f: => T): T = {
    val conf = spark.conf
    // Record each previous value as its pair is applied, so that a pair that fails to set (for
    // example a value that does not parse) still restores the pairs applied before it.
    val previousValues = mutable.ArrayBuffer.empty[(String, Option[String])]
    try {
      pairs.foreach { case (k, v) =>
        val previous = conf.getOption(k)
        conf.set(k, v)
        previousValues += k -> previous
      }
      f
    } finally {
      previousValues.reverseIterator.foreach {
        case (key, Some(value)) => conf.set(key, value)
        case (key, None) => conf.unset(key)
      }
    }
  }

  /**
   * Returns the pairs of a pipeline's `configuration` that `spark` can modify on a running
   * session, dropping the others.
   *
   * A pair is dropped when `spark.conf.set` would reject it: static SQL configurations and, while
   * `spark.sql.legacy.setCommandRejectsSparkCoreConfs` is true, Spark core configurations. Every
   * pair is decided against the session's conf as it is before any of `pairs` is applied, so the
   * result does not depend on the order of `pairs`. Such settings are set when the session or
   * application starts (for example `--conf key=value` when starting the application or the Spark
   * Connect server). For each dropped pair whose value differs from the session's value, one
   * warning is logged on the driver, with the value redacted the way the session redacts options.
   * Values are compared as strings (after qualifying `spark.sql.warehouse.dir`), so an equivalent
   * spelling such as `2048m` for `2g` is still reported.
   *
   * Flow-level settings are not filtered: a flow that sets a configuration the session cannot
   * modify fails before it is analyzed (see `FlowAnalysis.createFlowFunctionFromLogicalPlan`).
   */
  def modifiablePipelineConfs(
      spark: SparkSession,
      pairs: Map[String, String]): Map[String, String] = {
    val conf = spark.conf
    val (modifiable, unmodifiable) = pairs.partition { case (k, _) =>
      Try(conf.requireNonStaticConf(k)).isSuccess
    }
    val ignored = unmodifiable.filterNot { case (k, v) => isInEffect(spark, k, v) }
    spark.sessionState.conf.redactOptions(ignored.toSeq).foreach { case (k, redacted) =>
      logWarning(log"Ignoring pipeline configuration " +
        log"${MDC(LogKeys.CONFIG, k)}=${MDC(LogKeys.VALUE, redacted)} because it cannot be " +
        log"modified on a running session. Set it when the session or application starts, for " +
        log"example with --conf key=value when starting the application or the Spark Connect " +
        log"server.")
    }
    modifiable
  }

  /**
   * Whether the session already holds `value` for `key`, so that skipping the pair changes
   * nothing.
   */
  private def isInEffect(spark: SparkSession, key: String, value: String): Boolean = {
    val requested = if (key == StaticSQLConf.WAREHOUSE_PATH.key) {
      // The session stores the warehouse directory qualified (see `SharedState`), so qualify the
      // requested directory the same way before comparing. Keep the raw value if that fails.
      Try {
        val path = new Path(value)
        path.getFileSystem(spark.sessionState.newHadoopConf()).makeQualified(path).toString
      }.getOrElse(value)
    } else {
      value
    }
    spark.conf.getOption(key).contains(requested)
  }
}
