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

package org.apache.spark.sql.internal

import java.util.TimeZone

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level

import org.apache.spark.{SPARK_DOC_ROOT, SparkIllegalArgumentException, SparkNoSuchElementException}
import org.apache.spark.internal.config.{ConfigBindingPolicy, ConfigBuilder, ConfigEntry}
import org.apache.spark.network.util.ByteUnit
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.MIT
import org.apache.spark.sql.classic.{SparkSession, SQLContext}
import org.apache.spark.sql.execution.datasources.parquet.ParquetCompressionCodec.{GZIP, LZO}
import org.apache.spark.sql.internal.SQLConf.ParquetOutputTimestampType
import org.apache.spark.sql.internal.StaticSQLConf._
import org.apache.spark.sql.test.{SharedSparkSession, TestSQLContext}
import org.apache.spark.util.Utils

class SQLConfSuite extends SharedSparkSession {

  private val testKey = "test.key.0"
  private val testVal = "test.val.0"

  test("propagate from spark conf") {
    // We create a new context here to avoid order dependence with other tests that might call
    // clear().
    val newContext = new SQLContext(SparkSession.builder().sparkContext(sparkContext).getOrCreate())
    assert(newContext.getConf("spark.sql.testkey", "false") === "true")
  }

  test("programmatic ways of basic setting and getting") {
    // Set a conf first.
    spark.conf.set(testKey, testVal)
    // Clear the conf.
    sqlConf.clear()
    // After clear, only overrideConfs used by unit test should be in the SQLConf.
    assert(spark.conf.getAll === TestSQLContext.overrideConfs)

    spark.conf.set(testKey, testVal)
    assert(spark.conf.get(testKey) === testVal)
    assert(spark.conf.get(testKey, testVal + "_") === testVal)
    assert(spark.conf.getAll.contains(testKey))

    // Tests SQLConf as accessed from a SQLContext is mutable after
    // the latter is initialized, unlike SparkConf inside a SparkContext.
    assert(spark.conf.get(testKey) === testVal)
    assert(spark.conf.get(testKey, testVal + "_") === testVal)
    assert(spark.conf.getAll.contains(testKey))

    sqlConf.clear()
  }

  test("parse SQL set commands") {
    sqlConf.clear()
    sql(s"set $testKey=$testVal")
    assert(spark.conf.get(testKey, testVal + "_") === testVal)
    assert(spark.conf.get(testKey, testVal + "_") === testVal)

    sql("set some.property=20")
    assert(spark.conf.get("some.property", "0") === "20")
    sql("set some.property = 40")
    assert(spark.conf.get("some.property", "0") === "40")

    val key = "spark.sql.key"
    val vs = "val0,val_1,val2.3,my_table"
    sql(s"set $key=$vs")
    assert(spark.conf.get(key, "0") === vs)

    sql(s"set $key=")
    assert(spark.conf.get(key, "0") === "")

    sqlConf.clear()
  }

  test("set command for display") {
    sqlConf.clear()
    checkAnswer(
      sql("SET").where("key = 'spark.sql.groupByOrdinal'").select("key", "value"),
      Nil)

    checkAnswer(
      sql("SET -v").where("key = 'spark.sql.groupByOrdinal'").select("key", "value"),
      Row("spark.sql.groupByOrdinal", "true"))

    sql("SET spark.sql.groupByOrdinal=false")

    checkAnswer(
      sql("SET").where("key = 'spark.sql.groupByOrdinal'").select("key", "value"),
      Row("spark.sql.groupByOrdinal", "false"))

    checkAnswer(
      sql("SET -v").where("key = 'spark.sql.groupByOrdinal'").select("key", "value"),
      Row("spark.sql.groupByOrdinal", "false"))
  }

  test("deprecated property") {
    sqlConf.clear()
    val original = sqlConf.getConf(SQLConf.SHUFFLE_PARTITIONS)
    try {
      sql(s"set ${SQLConf.Deprecated.MAPRED_REDUCE_TASKS}=10")
      assert(sqlConf.getConf(SQLConf.SHUFFLE_PARTITIONS) === 10)
    } finally {
      sql(s"set ${SQLConf.SHUFFLE_PARTITIONS.key}=$original")
    }
  }

  test(s"SPARK-35168: ${SQLConf.Deprecated.MAPRED_REDUCE_TASKS} should respect" +
      s" ${SQLConf.SHUFFLE_PARTITIONS.key}") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key -> "1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      checkAnswer(sql(s"SET ${SQLConf.Deprecated.MAPRED_REDUCE_TASKS}"),
        Row(SQLConf.SHUFFLE_PARTITIONS.key, "2"))
    }
  }

  test("SPARK-31234: reset will not change static sql configs and spark core configs") {
    val conf = spark.sparkContext.getConf.getAll.toMap
    val appName = conf.get("spark.app.name")
    val driverHost = conf.get("spark.driver.host")
    val master = conf.get("spark.master")
    val warehouseDir = conf.get("spark.sql.warehouse.dir")
    // ensure the conf here is not default value, and will not be reset to default value later
    assert(warehouseDir.get.contains(this.getClass.getCanonicalName))
    sql("RESET")
    assert(conf.get("spark.app.name") === appName)
    assert(conf.get("spark.driver.host") === driverHost)
    assert(conf.get("spark.master") === master)
    assert(conf.get("spark.sql.warehouse.dir") === warehouseDir)
  }

  test("reset - public conf") {
    sqlConf.clear()
    val original = sqlConf.getConf(SQLConf.GROUP_BY_ORDINAL)
    try {
      assert(sqlConf.getConf(SQLConf.GROUP_BY_ORDINAL))
      sql(s"set ${SQLConf.GROUP_BY_ORDINAL.key}=false")
      assert(sqlConf.getConf(SQLConf.GROUP_BY_ORDINAL) === false)
      assert(sql(s"set").where(s"key = '${SQLConf.GROUP_BY_ORDINAL.key}'").count() == 1)
      assert(sqlConf.getConf(SQLConf.OPTIMIZER_EXCLUDED_RULES).isEmpty)
      sql(s"reset")
      assert(sqlConf.getConf(SQLConf.GROUP_BY_ORDINAL))
      assert(sql(s"set").where(s"key = '${SQLConf.GROUP_BY_ORDINAL.key}'").count() == 0)
      assert(sqlConf.getConf(SQLConf.OPTIMIZER_EXCLUDED_RULES) ===
        Some("org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation"))
    } finally {
      sql(s"set ${SQLConf.GROUP_BY_ORDINAL.key}=$original")
    }
  }

  test("reset - internal conf") {
    sqlConf.clear()
    val original = sqlConf.getConf(SQLConf.OPTIMIZER_MAX_ITERATIONS)
    try {
      assert(sqlConf.getConf(SQLConf.OPTIMIZER_MAX_ITERATIONS) === 100)
      sql(s"set ${SQLConf.OPTIMIZER_MAX_ITERATIONS.key}=10")
      assert(sqlConf.getConf(SQLConf.OPTIMIZER_MAX_ITERATIONS) === 10)
      assert(sql(s"set").where(s"key = '${SQLConf.OPTIMIZER_MAX_ITERATIONS.key}'").count() == 1)
      sql(s"reset")
      assert(sqlConf.getConf(SQLConf.OPTIMIZER_MAX_ITERATIONS) === 100)
      assert(sql(s"set").where(s"key = '${SQLConf.OPTIMIZER_MAX_ITERATIONS.key}'").count() == 0)
    } finally {
      sql(s"set ${SQLConf.OPTIMIZER_MAX_ITERATIONS.key}=$original")
    }
  }

  test("SPARK-62151: OBJECT type is disabled by default") {
    val config = SQLConf.OBJECT_TYPE_ENABLED
    assert(config.key === "spark.sql.objectType.enabled")
    assert(SQLConf.getConfigEntry(config.key) === config)
    assert(!config.isPublic)
    assert(config.defaultValue === Some(false))
    assert(config.bindingPolicy === Some(ConfigBindingPolicy.SESSION))

    sqlConf.clear()
    assert(sqlConf.getConf(config) === false)
    withSQLConf(config.key -> "true") {
      assert(sqlConf.getConf(config) === true)
    }
    withSQLConf(config.key -> "false") {
      assert(sqlConf.getConf(config) === false)
    }
    assert(sqlConf.getConf(config) === false)
  }

  test("proto-backed config - OPTIMIZER_MAX_ITERATIONS") {
    // Verify that the config is loaded from the prototext file with correct properties
    val config = SQLConf.OPTIMIZER_MAX_ITERATIONS
    assert(config.key === "spark.sql.optimizer.maxIterations")
    assert(config.defaultValueString === "100")
    assert(config.doc === "The max number of iterations the optimizer runs.")
    assert(config.version === "2.0.0")
    // This config is internal (not public)
    assert(!config.isPublic)

    // Verify the config works correctly at runtime
    sqlConf.clear()
    assert(sqlConf.getConf(config) === 100)
    sql(s"set ${config.key}=50")
    assert(sqlConf.getConf(config) === 50)
    sqlConf.clear()
  }

  test("proto-backed config cannot be replaced by an ordinary config entry") {
    val key = SQLConf.OPTIMIZER_MAX_ITERATIONS.key
    val original = ConfigEntry.findEntry(key)

    intercept[IllegalArgumentException] {
      ConfigBuilder(key).intConf.createWithDefault(1)
    }
    assert(ConfigEntry.findEntry(key) eq original)
  }

  test("proto-backed config with checkValue - SHUFFLE_HASH_JOIN_FACTOR") {
    val config = SQLConf.SHUFFLE_HASH_JOIN_FACTOR
    assert(config.key === "spark.sql.shuffledHashJoinFactor")
    assert(config.defaultValueString === "3")
    assert(config.version === "3.3.0")
    assert(config.isPublic)

    // Verify the config works correctly at runtime
    sqlConf.clear()
    assert(sqlConf.getConf(config) === 3)
    sql(s"set ${config.key}=5")
    assert(sqlConf.getConf(config) === 5)

    // Verify the checkValue validation works - value must be >= 1
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        spark.conf.set(config.key, 0)
      },
      condition = "INVALID_CONF_VALUE.REQUIREMENT",
      parameters = Map(
        "confName" -> config.key,
        "confValue" -> "0",
        "confRequirement" -> "The shuffle hash join factor must be at least 1."))

    sqlConf.clear()
  }

  test("getConfByKeyStrict - read proto-backed config by key") {
    sqlConf.clear()

    // Test reading default value
    assert(sqlConf.getConfByKeyStrict[Int]("spark.sql.optimizer.maxIterations") === 100)
    assert(sqlConf.getConfByKeyStrict[Boolean](
      "spark.sql.optimizer.datasourceV2ExprFolding") === true)

    // Test reading configured value
    sql("set spark.sql.optimizer.maxIterations=50")
    assert(sqlConf.getConfByKeyStrict[Int]("spark.sql.optimizer.maxIterations") === 50)

    // Test that non-existent key throws error
    val e = intercept[Exception] {
      sqlConf.getConfByKeyStrict[Int]("spark.nonexistent.config")
    }
    assert(e.getMessage.contains("not found in ConfigRegistry"))

    // Test that type mismatch throws ClassCastException
    // spark.sql.optimizer.maxIterations is an INT config, reading as Boolean should fail
    intercept[ClassCastException] {
      sqlConf.getConfByKeyStrict[Boolean]("spark.sql.optimizer.maxIterations")
    }

    sqlConf.clear()
  }

  test("reset - user-defined conf") {
    sqlConf.clear()
    val userDefinedConf = "x.y.z.reset"
    try {
      assert(spark.conf.getOption(userDefinedConf).isEmpty)
      sql(s"set $userDefinedConf=false")
      assert(spark.conf.get(userDefinedConf) === "false")
      assert(sql(s"set").where(s"key = '$userDefinedConf'").count() == 1)
      sql(s"reset")
      assert(spark.conf.getOption(userDefinedConf).isEmpty)
    } finally {
      spark.conf.unset(userDefinedConf)
    }
  }

  test("SPARK-32406: reset - single configuration") {
    sqlConf.clear()
    // spark core conf w/o entry registered
    val appId = spark.sparkContext.getConf.getAppId
    sql("RESET spark.app.id")
    assert(spark.conf.get("spark.app.id") === appId, "Should not change spark core ones")
    // spark core conf w/ entry registered
    checkError(
      exception = intercept[AnalysisException](sql("RESET spark.executor.cores")),
      condition = "CANNOT_MODIFY_CONFIG",
      parameters = Map("key" -> "\"spark.executor.cores\"", "docroot" -> SPARK_DOC_ROOT)
    )

    // user defined settings
    sql("SET spark.abc=xyz")
    assert(spark.conf.get("spark.abc") === "xyz")
    sql("RESET spark.abc")
    intercept[NoSuchElementException](spark.conf.get("spark.abc"))
    sql("RESET spark.abc") // ignore nonexistent keys

    // runtime sql configs
    val original = sqlConf.getConf(SQLConf.GROUP_BY_ORDINAL)
    sql(s"SET ${SQLConf.GROUP_BY_ORDINAL.key}=false")
    sql(s"RESET ${SQLConf.GROUP_BY_ORDINAL.key}")
    assert(sqlConf.getConf(SQLConf.GROUP_BY_ORDINAL) === original)

    // runtime sql configs with optional defaults
    assert(sqlConf.getConf(SQLConf.OPTIMIZER_EXCLUDED_RULES).isEmpty)
    sql(s"RESET ${SQLConf.OPTIMIZER_EXCLUDED_RULES.key}")
    assert(sqlConf.getConf(SQLConf.OPTIMIZER_EXCLUDED_RULES) ===
      Some("org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation"))
    sql(s"SET ${SQLConf.PLAN_CHANGE_LOG_RULES.key}=abc")
    sql(s"RESET ${SQLConf.PLAN_CHANGE_LOG_RULES.key}")
    assert(sqlConf.getConf(SQLConf.PLAN_CHANGE_LOG_RULES).isEmpty)

    // static sql configs
    checkError(
      exception = intercept[AnalysisException](sql(s"RESET ${StaticSQLConf.WAREHOUSE_PATH.key}")),
      condition = "CANNOT_MODIFY_STATIC_CONFIG",
      parameters = Map("key" -> "\"spark.sql.warehouse.dir\""))

  }

  test("invalid conf value") {
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "10") {
          sql(s"SET ${SQLConf.CASE_SENSITIVE.key}")
        }
      },
      condition = "INVALID_CONF_VALUE.TYPE_MISMATCH",
      parameters = Map(
        "confName" -> SQLConf.CASE_SENSITIVE.key,
        "confValue" -> "10",
        "confType" -> "boolean")
    )
  }

  test("Test ADVISORY_PARTITION_SIZE_IN_BYTES's method") {
    sqlConf.clear()

    spark.conf.set(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key, "100")
    assert(sqlConf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES) === 100)

    spark.conf.set(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key, "1k")
    assert(sqlConf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES) === 1024)

    spark.conf.set(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key, "1M")
    assert(sqlConf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES) === 1048576)

    spark.conf.set(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key, "1g")
    assert(sqlConf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES) === 1073741824)

    // test negative value
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        spark.conf.set(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key, "-1k")
      },
      condition = "INVALID_CONF_VALUE.REQUIREMENT",
      parameters = Map(
        "confName" -> "spark.sql.adaptive.advisoryPartitionSizeInBytes",
        "confValue" -> "-1024b",
        "confRequirement" -> "advisoryPartitionSizeInBytes must be positive")
    )

    // Test overflow exception
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        // This value exceeds Long.MaxValue
        spark.conf.set(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key, "90000000000g")
      },
      condition = "INVALID_CONF_VALUE.TYPE_MISMATCH",
      parameters = Map(
        "confName" -> "spark.sql.adaptive.advisoryPartitionSizeInBytes",
        "confValue" -> "90000000000g",
        "confType" -> s"bytes in ${ByteUnit.BYTE}")
    )

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        // This value less than Long.MinValue
        spark.conf.set(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key, "-90000000000g")
      },
      condition = "INVALID_CONF_VALUE.TYPE_MISMATCH",
      parameters = Map(
        "confName" -> "spark.sql.adaptive.advisoryPartitionSizeInBytes",
        "confValue" -> "-90000000000g",
        "confType" -> s"bytes in ${ByteUnit.BYTE}")
    )

    sqlConf.clear()
  }

  test("SparkSession can access configs set in SparkConf") {
    try {
      sparkContext.conf.set("spark.to.be.or.not.to.be", "my love")
      sparkContext.conf.set("spark.sql.with.or.without.you", "my love")
      val spark = new SparkSession(sparkContext)
      assert(spark.conf.get("spark.to.be.or.not.to.be") == "my love")
      assert(spark.conf.get("spark.sql.with.or.without.you") == "my love")
    } finally {
      sparkContext.conf.remove("spark.to.be.or.not.to.be")
      sparkContext.conf.remove("spark.sql.with.or.without.you")
    }
  }

  test("default value of WAREHOUSE_PATH") {
    // JVM adds a trailing slash if the directory exists and leaves it as-is, if it doesn't
    // In our comparison, strip trailing slash off of both sides, to account for such cases
    assert(new Path(Utils.resolveURI("spark-warehouse")).toString.stripSuffix("/") === spark
      .sessionState.conf.warehousePath.stripSuffix("/"))
  }

  test("static SQL conf comes from SparkConf") {
    val previousValue = sparkContext.conf.get(GLOBAL_TEMP_DATABASE)
    try {
      sparkContext.conf.set(GLOBAL_TEMP_DATABASE, "a")
      val newSession = new SparkSession(sparkContext)
      assert(newSession.sessionState.conf.getConf(GLOBAL_TEMP_DATABASE) == "a")
      checkAnswer(
        newSession.sql(s"SET ${GLOBAL_TEMP_DATABASE.key}"),
        Row(GLOBAL_TEMP_DATABASE.key, "a"))
    } finally {
      sparkContext.conf.set(GLOBAL_TEMP_DATABASE, previousValue)
    }
  }

  test("cannot set/unset static SQL conf") {
    checkError(
      exception = intercept[AnalysisException](sql(s"SET ${GLOBAL_TEMP_DATABASE.key}=10")),
      condition = "CANNOT_MODIFY_STATIC_CONFIG",
      parameters = Map("key" -> "\"spark.sql.globalTempDatabase\"")
    )
    checkError(
      exception = intercept[AnalysisException](spark.conf.unset(GLOBAL_TEMP_DATABASE.key)),
      condition = "CANNOT_MODIFY_STATIC_CONFIG",
      parameters = Map("key" -> "\"spark.sql.globalTempDatabase\"")
    )
  }

  test("SPARK-36643: Show migration guide when attempting SparkConf") {
    val e1 = intercept[AnalysisException](spark.conf.set("spark.driver.host", "myhost"))
    assert(e1.message.contains("https://spark.apache.org/docs/latest/sql-migration-guide.html"))
  }

  test("SPARK-21588 SQLContext.getConf(key, null) should return null") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      assert("1" == spark.conf.get(SQLConf.SHUFFLE_PARTITIONS.key, null))
      assert("1" == spark.conf.get(SQLConf.SHUFFLE_PARTITIONS.key, "<undefined>"))
    }

    assert(spark.conf.getOption("spark.sql.nonexistent").isEmpty)
    assert(null == spark.conf.get("spark.sql.nonexistent", null))
    assert("<undefined>" == spark.conf.get("spark.sql.nonexistent", "<undefined>"))
  }

  test("SPARK-10365: PARQUET_OUTPUT_TIMESTAMP_TYPE") {
    sqlConf.clear()

    // check default value
    assert(spark.sessionState.conf.parquetOutputTimestampType ==
      SQLConf.ParquetOutputTimestampType.INT96)

    sqlConf.setConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE,
      ParquetOutputTimestampType.TIMESTAMP_MICROS)
    assert(spark.sessionState.conf.parquetOutputTimestampType ==
      ParquetOutputTimestampType.TIMESTAMP_MICROS)
    sqlConf.setConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE, ParquetOutputTimestampType.INT96)
    assert(spark.sessionState.conf.parquetOutputTimestampType ==
      SQLConf.ParquetOutputTimestampType.INT96)

    // test invalid conf value
    intercept[IllegalArgumentException] {
      spark.conf.set(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key, "invalid")
    }

    sqlConf.clear()
  }

  test("SPARK-22779: correctly compute default value for fallback configs") {
    val fallback = SQLConf.buildConf("spark.sql.__test__.spark_22779")
      .fallbackConf(SQLConf.PARQUET_COMPRESSION)

    assert(spark.conf.get(fallback.key) ===
      SQLConf.PARQUET_COMPRESSION.defaultValue.get)
    assert(spark.conf.get(fallback.key, LZO.lowerCaseName()) === LZO.lowerCaseName())

    val displayValue = spark.sessionState.conf.getAllDefinedConfs
      .find { case (key, _, _, _) => key == fallback.key }
      .map { case (_, v, _, _) => v }
      .get
    assert(displayValue === fallback.defaultValueString)

    sqlConf.setConf(SQLConf.PARQUET_COMPRESSION, GZIP.lowerCaseName())
    assert(spark.conf.get(fallback.key) === GZIP.lowerCaseName())

    sqlConf.setConf(fallback, LZO.lowerCaseName())
    assert(spark.conf.get(fallback.key) === LZO.lowerCaseName())

    val newDisplayValue = spark.sessionState.conf.getAllDefinedConfs
      .find { case (key, _, _, _) => key == fallback.key }
      .map { case (_, v, _, _) => v }
      .get
    assert(newDisplayValue === LZO.lowerCaseName())

    SQLConf.unregister(fallback)
  }

  test("SPARK-24783: spark.sql.shuffle.partitions=0 should throw exception ") {
    val e = intercept[IllegalArgumentException] {
      spark.conf.set(SQLConf.SHUFFLE_PARTITIONS.key, 0)
    }
    assert(e.getMessage.contains("spark.sql.shuffle.partitions"))
    val e2 = intercept[IllegalArgumentException] {
      spark.conf.set(SQLConf.SHUFFLE_PARTITIONS.key, -1)
    }
    assert(e2.getMessage.contains("spark.sql.shuffle.partitions"))
  }

  test("set removed config to non-default value") {
    val config = "spark.sql.fromJsonForceNullableSchema"
    val defaultValue = true

    spark.conf.set(config, defaultValue)

    checkError(
      exception = intercept[AnalysisException] {
        spark.conf.set(config, !defaultValue)
      },
      condition = "CANNOT_MODIFY_REMOVED_CONFIG",
      sqlState = "46110",
      parameters = Map(
        "key" -> s""""$config"""",
        "version" -> "3.0.0",
        "comment" -> SQLConf.removedSQLConfigs(config).comment))
  }

  test("log deprecation warnings") {
    val logAppender = new LogAppender("deprecated SQL configs")
    def check(config: String): Unit = {
      assert(logAppender.loggingEvents.exists(
        e => e.getLevel == Level.WARN &&
        e.getMessage.getFormattedMessage.contains(config)))
    }

    val config1 = SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key
    withLogAppender(logAppender) {
      spark.conf.set(config1, 1)
    }
    check(config1)

    val config2 = SQLConf.ARROW_EXECUTION_ENABLED.key
    withLogAppender(logAppender) {
      spark.conf.unset(config2)
    }
    check(config2)
  }

  test("spark.sql.session.timeZone should only accept valid zone id") {
    spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, MIT.getId)
    assert(sql(s"set ${SQLConf.SESSION_LOCAL_TIMEZONE.key}").head().getString(1) === MIT.getId)
    spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "America/Chicago")
    assert(sql(s"set ${SQLConf.SESSION_LOCAL_TIMEZONE.key}").head().getString(1) ===
      "America/Chicago")
    spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "GMT+8:00")
    assert(sql(s"set ${SQLConf.SESSION_LOCAL_TIMEZONE.key}").head().getString(1) === "GMT+8:00")

    intercept[SparkIllegalArgumentException] {
      spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "pst")
    }

    val invalidTz = "Asia/shanghai"
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, invalidTz)
      },
      condition = "INVALID_CONF_VALUE.TIME_ZONE",
      parameters = Map(
        "confValue" -> invalidTz,
        "confName" -> SQLConf.SESSION_LOCAL_TIMEZONE.key))
  }

  test("set time zone") {
    TimeZone.getAvailableIDs().foreach { zid =>
      sql(s"set time zone '$zid'")
      assert(sqlConf.getConf(SQLConf.SESSION_LOCAL_TIMEZONE) === zid)
    }
    sql("set time zone local")
    assert(sqlConf.getConf(SQLConf.SESSION_LOCAL_TIMEZONE) === TimeZone.getDefault.getID)

    val tz = "Invalid TZ"
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        sql(s"SET TIME ZONE '$tz'").collect()
      },
      condition = "INVALID_CONF_VALUE.TIME_ZONE",
      parameters = Map(
        "confValue" -> tz,
        "confName" -> SQLConf.SESSION_LOCAL_TIMEZONE.key))

    (-18 to 18).map(v => (v, s"interval '$v' hours")).foreach { case (i, interval) =>
      sql(s"set time zone $interval")
      val zone = sqlConf.getConf(SQLConf.SESSION_LOCAL_TIMEZONE)
      if (i == 0) {
        assert(zone === "Z")
      } else {
        assert(zone === String.format("%+03d:00", Integer.valueOf(i)))
      }
    }
    val sqlText = "set time zone interval 19 hours"
    checkError(
      exception = intercept[ParseException](sql(sqlText)),
      condition = "INVALID_INTERVAL_FORMAT.TIMEZONE_INTERVAL_OUT_OF_RANGE",
      parameters = Map("input" -> "19"),
      context = ExpectedContext(sqlText, 0, 30))
  }

  test("SPARK-34454: configs from the legacy namespace should be internal") {
    val nonInternalLegacyConfigs = spark.sessionState.conf.getAllDefinedConfs
      .filter { case (key, _, _, _) => key.contains("spark.sql.legacy.") }
    assert(nonInternalLegacyConfigs.isEmpty,
      s"""
         |Non internal legacy SQL configs:
         |${nonInternalLegacyConfigs.map(_._1).mkString("\n")}
         |""".stripMargin)
  }

  test("SPARK-43028: config not found error") {
    checkError(
      exception = intercept[SparkNoSuchElementException](spark.conf.get("some.conf")),
      condition = "SQL_CONF_NOT_FOUND",
      parameters = Map("sqlConf" -> "\"some.conf\""))
  }

  test("SPARK-51874: Add Enum support to ConfigBuilder") {
    assert(spark.conf.get(SQLConf.LEGACY_TIME_PARSER_POLICY) === LegacyBehaviorPolicy.CORRECTED)

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        spark.conf.set(SQLConf.LEGACY_TIME_PARSER_POLICY.key, "invalid")
      },
      condition = "INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS",
      parameters = Map(
        "confName" -> SQLConf.LEGACY_TIME_PARSER_POLICY.key,
        "confValue" -> "invalid",
        "confOptions" -> LegacyBehaviorPolicy.values.mkString(", ")))
  }

  test("[SPARK-54063] STATE_STORE_FORCE_SNAPSHOT_UPLOAD_ON_LAG requires " +
    "STATE_STORE_COORDINATOR_REPORT_SNAPSHOT_UPLOAD_LAG") {
    // Default values should work fine - both default to true
    assert(spark.sessionState.conf.stateStoreForceSnapshotUploadOnLag === true)

    // This should work fine - both enabled
    withSQLConf(
      SQLConf.STATE_STORE_COORDINATOR_REPORT_SNAPSHOT_UPLOAD_LAG.key -> "true",
      SQLConf.STATE_STORE_FORCE_SNAPSHOT_UPLOAD_ON_LAG.key -> "true") {
      assert(spark.sessionState.conf.stateStoreForceSnapshotUploadOnLag === true)
    }

    // This should work fine - both disabled
    withSQLConf(
      SQLConf.STATE_STORE_COORDINATOR_REPORT_SNAPSHOT_UPLOAD_LAG.key -> "false",
      SQLConf.STATE_STORE_FORCE_SNAPSHOT_UPLOAD_ON_LAG.key -> "false") {
      assert(spark.sessionState.conf.stateStoreForceSnapshotUploadOnLag === false)
    }

    // This should work fine - report enabled, force disabled
    withSQLConf(
      SQLConf.STATE_STORE_COORDINATOR_REPORT_SNAPSHOT_UPLOAD_LAG.key -> "true",
      SQLConf.STATE_STORE_FORCE_SNAPSHOT_UPLOAD_ON_LAG.key -> "false") {
      assert(spark.sessionState.conf.stateStoreForceSnapshotUploadOnLag === false)
    }

    // This should throw - force enabled but report disabled
    val e = intercept[IllegalArgumentException] {
      withSQLConf(
        SQLConf.STATE_STORE_COORDINATOR_REPORT_SNAPSHOT_UPLOAD_LAG.key -> "false",
        SQLConf.STATE_STORE_FORCE_SNAPSHOT_UPLOAD_ON_LAG.key -> "true") {
        spark.sessionState.conf.stateStoreForceSnapshotUploadOnLag
      }
    }
    assert(e.getMessage.contains("forceSnapshotUploadOnLag"))
    assert(e.getMessage.contains("coordinatorReportSnapshotUploadLag"))
  }

  test("SPARK-61764: the Python UDF worker idle timeout has the limit of its fallback") {
    import org.apache.spark.internal.config.Python._

    val key = SQLConf.PYTHON_UDF_WORKER_IDLE_TIMEOUT_SECONDS.key
    val maxSeconds = PYTHON_WORKER_MAX_IDLE_TIMEOUT_SECONDS
    withSQLConf(key -> maxSeconds.toString) {
      assert(spark.sessionState.conf.pythonUDFWorkerIdleTimeoutSeconds === maxSeconds)
    }
    Seq((maxSeconds + 1).toString, "30d").foreach { value =>
      val e = intercept[IllegalArgumentException] {
        withSQLConf(key -> value) {}
      }
      // The value is checked by the fallback, but the error names the key that was set.
      assert(e.getMessage.contains(key))
      assert(e.getMessage.contains(s"at most $maxSeconds seconds"))
    }
  }

  test("SPARK-62587: the sizing confs of runtime bloom filters must be positive") {
    Seq(
      SQLConf.RUNTIME_BLOOM_FILTER_EXPECTED_NUM_ITEMS -> "The expected number of items",
      SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS -> "The max number of expected items",
      SQLConf.RUNTIME_BLOOM_FILTER_NUM_BITS -> "The number of bits",
      SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_BITS -> "The max number of bits").foreach {
      case (entry, name) =>
        Seq("0", "-1").foreach { value =>
          checkError(
            exception = intercept[SparkIllegalArgumentException] {
              sql(s"SET ${entry.key}=$value")
            },
            condition = "INVALID_CONF_VALUE.REQUIREMENT",
            parameters = Map(
              "confName" -> entry.key,
              "confValue" -> value,
              "confRequirement" -> s"$name must be positive."))
        }
    }
    // The per-partition confs fall back to two of them, and so does their check. The error names
    // the key that was set.
    Seq(
      SQLConf.RUNTIME_BLOOM_FILTER_PER_PARTITION_EXPECTED_NUM_ITEMS ->
        "The expected number of items",
      SQLConf.RUNTIME_BLOOM_FILTER_PER_PARTITION_NUM_BITS ->
        "The number of bits").foreach {
      case (entry, name) =>
        checkError(
          exception = intercept[SparkIllegalArgumentException] {
            sql(s"SET ${entry.key}=0")
          },
          condition = "INVALID_CONF_VALUE.REQUIREMENT",
          parameters = Map(
            "confName" -> entry.key,
            "confValue" -> "0",
            "confRequirement" -> s"$name must be positive."))
    }
  }
}
