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

import scala.collection.immutable.ListMap

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level

import org.apache.spark.internal.config.{AUTH_SECRET, BUFFER_SIZE, DEFAULT_PARALLELISM, DRIVER_MEMORY, UNSAFE_EXCEPTION_ON_MEMORY_LEAK}
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

class SparkSessionUtilsSuite extends QueryTest with SharedSparkSession {

  private val helperLoggerName = SparkSessionUtils.getClass.getName.stripSuffix("$")
  private val rejectsCoreConfsKey = SQLConf.SET_COMMAND_REJECTS_SPARK_CORE_CONFS.key

  /**
   * Runs `modifiablePipelineConfs` on `pairs`, in their given order, and returns the pairs it
   * keeps together with the warnings it logged.
   */
  private def modifiableConfsAndWarnings(
      pairs: (String, String)*): (Map[String, String], Seq[String]) = {
    val appender = new LogAppender("pipeline-level conf warnings")
    var result: Option[Map[String, String]] = None
    withLogAppender(appender, Seq(helperLoggerName)) {
      result = Some(SparkSessionUtils.modifiablePipelineConfs(spark, ListMap(pairs: _*)))
    }
    val warnings = appender.loggingEvents
      .filter(_.getLevel == Level.WARN)
      .map(_.getMessage.getFormattedMessage)
      .toSeq
    (result.get, warnings)
  }

  /** A value for the static `spark.sql.catalogImplementation` that differs from the session's. */
  private def otherCatalogImplementation: String =
    if (spark.conf.get(StaticSQLConf.CATALOG_IMPLEMENTATION.key) == "hive") "in-memory" else "hive"

  test("withSqlConf sets the confs for the duration of the block and restores them") {
    val setKey = SQLConf.SHUFFLE_PARTITIONS.key
    val unsetKey = "spark.sql.pipelines.test.unsetConf"
    val original = spark.conf.get(setKey)
    val inside = SparkSessionUtils.withSqlConf(spark, setKey -> "7", unsetKey -> "x") {
      (spark.conf.get(setKey), spark.conf.get(unsetKey))
    }
    assert(inside == ("7", "x"))
    assert(spark.conf.get(setKey) == original)
    assert(spark.conf.getOption(unsetKey).isEmpty)
  }

  test("SPARK-61825: withSqlConf restores the confs set before a conf that fails to set") {
    val key = SQLConf.SHUFFLE_PARTITIONS.key
    val original = spark.conf.get(key)
    assert(original != "7")
    intercept[IllegalArgumentException] {
      SparkSessionUtils.withSqlConf(spark, key -> "7", SQLConf.ANSI_ENABLED.key -> "notabool") {
        fail("the block must not run when a conf fails to set")
      }
    }
    assert(spark.conf.get(key) == original)
  }

  test("SPARK-61825: pipeline-level confs that a running session cannot modify are dropped") {
    val staticKey = StaticSQLConf.CATALOG_IMPLEMENTATION.key
    val runtimeKey = SQLConf.SHUFFLE_PARTITIONS.key
    withSQLConf(rejectsCoreConfsKey -> "true") {
      Seq(spark.conf.get(staticKey), otherCatalogImplementation).foreach { v =>
        val (kept, _) = modifiableConfsAndWarnings(
          staticKey -> v, DRIVER_MEMORY.key -> "1234m", runtimeKey -> "7")
        assert(kept == Map(runtimeKey -> "7"))
      }
    }
  }

  test("SPARK-61825: pipeline-level core confs are kept when the session does not reject them") {
    withSQLConf(rejectsCoreConfsKey -> "false") {
      val (kept, warnings) = modifiableConfsAndWarnings(BUFFER_SIZE.key -> "4096")
      assert(kept == Map(BUFFER_SIZE.key -> "4096"))
      assert(warnings.isEmpty, warnings)
    }
  }

  test("SPARK-61825: a pipeline-level spark.default.parallelism is kept") {
    withSQLConf(rejectsCoreConfsKey -> "true") {
      val (kept, warnings) = modifiableConfsAndWarnings(DEFAULT_PARALLELISM.key -> "3")
      assert(kept == Map(DEFAULT_PARALLELISM.key -> "3"))
      assert(warnings.isEmpty, warnings)
    }
  }

  test("SPARK-61825: whether a core conf is dropped does not depend on the order of the confs") {
    val coreConf = DRIVER_MEMORY.key -> "1234m"
    val flagConf = rejectsCoreConfsKey -> "false"
    withSQLConf(rejectsCoreConfsKey -> "true") {
      val (flagFirst, _) = modifiableConfsAndWarnings(flagConf, coreConf)
      val (flagLast, _) = modifiableConfsAndWarnings(coreConf, flagConf)
      assert(flagFirst == Map(flagConf))
      assert(flagLast == flagFirst)
    }
  }

  test("SPARK-61825: a dropped conf is warned about only when the requested value differs") {
    val staticKey = StaticSQLConf.CATALOG_IMPLEMENTATION.key
    // A registered Spark core key that the test session's SparkConf sets.
    val coreKey = UNSAFE_EXCEPTION_ON_MEMORY_LEAK.key
    val coreValue = spark.conf.get(coreKey)
    withSQLConf(rejectsCoreConfsKey -> "true") {
      Seq(
        (staticKey, spark.conf.get(staticKey), otherCatalogImplementation),
        (coreKey, coreValue, (!coreValue.toBoolean).toString)
      ).foreach { case (key, sameValue, otherValue) =>
        val (_, noWarnings) = modifiableConfsAndWarnings(key -> sameValue)
        assert(noWarnings.isEmpty, noWarnings)
        val (_, warnings) = modifiableConfsAndWarnings(key -> otherValue)
        assert(warnings.size == 1, warnings)
        assert(warnings.head.contains(s"$key=$otherValue"), warnings.head)
        assert(warnings.head.contains("when the session or application starts"), warnings.head)
      }
    }
  }

  test("SPARK-61825: the warning redacts a sensitive value with the session's redaction rules") {
    // `spark.sql.redaction.options.regex` matches "url" by default. A pipeline-level conf that
    // changes it must not change how the other confs in the same pipeline are redacted.
    val urlValue = "jdbc_url_value"
    val regexConf = SQLConf.SQL_OPTIONS_REDACTION_PATTERN.key -> "nomatch"
    val urlConf = StaticSQLConf.GLOBAL_TEMP_DATABASE.key -> urlValue
    withSQLConf(rejectsCoreConfsKey -> "true") {
      Seq(
        Seq(AUTH_SECRET.key -> "hunter2-value") -> "hunter2-value",
        Seq(regexConf, urlConf) -> urlValue,
        Seq(urlConf, regexConf) -> urlValue
      ).foreach { case (pairs, sensitiveValue) =>
        val (_, warnings) = modifiableConfsAndWarnings(pairs: _*)
        assert(warnings.size == 1, warnings)
        assert(!warnings.head.contains(sensitiveValue), warnings.head)
      }
    }
  }

  test("SPARK-61825: no warning for another spelling of the session's warehouse directory") {
    val key = StaticSQLConf.WAREHOUSE_PATH.key
    val sessionValue = spark.conf.get(key)
    val localPath = new Path(sessionValue).toUri.getPath
    Seq(localPath, s"file://$localPath").foreach { spelling =>
      assert(spelling != sessionValue)
      val (kept, warnings) = modifiableConfsAndWarnings(key -> spelling)
      assert(kept.isEmpty)
      assert(warnings.isEmpty, s"$spelling: $warnings")
    }
  }

  test("SPARK-61825: a warning for a warehouse directory that differs from the session's") {
    val key = StaticSQLConf.WAREHOUSE_PATH.key
    withTempDir { dir =>
      val (kept, warnings) = modifiableConfsAndWarnings(key -> dir.getCanonicalPath)
      assert(kept.isEmpty)
      assert(warnings.size == 1, warnings)
      assert(warnings.head.contains(key))
    }
  }
}
