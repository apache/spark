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

import java.io.{File, IOException}
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.BufferAllocator
import org.apache.logging.log4j.Level

import org.apache.spark.{JobArtifactSet, JobArtifactState, SparkEnv, SparkException, SparkFiles, TaskContext}
import org.apache.spark.api.python.{ChainedPythonFunctions, PythonException, PythonRunner, PythonUtils, SimplePythonFunction}
import org.apache.spark.internal.config.Python.PYTHON_UDF_PIPELINED_EXECUTION
import org.apache.spark.sql.{AnalysisException, DataFrame, IntegratedUDFTestUtils, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.functions.{aggregate, array, assert_true, avg, col, count, lit, transform}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{LongType, StringType, StructType}
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

class PythonUDFSuite extends SharedSparkSession {
  import testImplicits._

  import IntegratedUDFTestUtils._

  val scalaTestUDF = TestScalaUDF(name = "scalaUDF", Some(LongType))
  val pythonTestUDF = TestPythonUDF(name = "pyUDF", Some(LongType))

  lazy val base = Seq(
    (Some(1), Some(1)), (Some(1), Some(2)), (Some(2), Some(1)),
    (Some(2), Some(2)), (Some(3), Some(1)), (Some(3), Some(2)),
    (None, Some(1)), (Some(3), None), (None, None)).toDF("a", "b")

  test("SPARK-28445: PythonUDF as grouping key and aggregate expressions") {
    assume(shouldTestPythonUDFs)
    val df1 = base.groupBy(scalaTestUDF(base("a") + 1))
      .agg(scalaTestUDF(base("a") + 1), scalaTestUDF(count(base("b"))))
    val df2 = base.groupBy(pythonTestUDF(base("a") + 1))
      .agg(pythonTestUDF(base("a") + 1), pythonTestUDF(count(base("b"))))
    checkAnswer(df1, df2)
  }

  test("SPARK-28445: PythonUDF as grouping key and used in aggregate expressions") {
    assume(shouldTestPythonUDFs)
    val df1 = base.groupBy(scalaTestUDF(base("a") + 1))
      .agg(scalaTestUDF(base("a") + 1) + 1, scalaTestUDF(count(base("b"))))
    val df2 = base.groupBy(pythonTestUDF(base("a") + 1))
      .agg(pythonTestUDF(base("a") + 1) + 1, pythonTestUDF(count(base("b"))))
    checkAnswer(df1, df2)
  }

  test("SPARK-28445: PythonUDF in aggregate expression has grouping key in its arguments") {
    assume(shouldTestPythonUDFs)
    val df1 = base.groupBy(scalaTestUDF(base("a") + 1))
      .agg(scalaTestUDF(scalaTestUDF(base("a") + 1)), scalaTestUDF(count(base("b"))))
    val df2 = base.groupBy(pythonTestUDF(base("a") + 1))
      .agg(pythonTestUDF(pythonTestUDF(base("a") + 1)), pythonTestUDF(count(base("b"))))
    checkAnswer(df1, df2)
  }

  test("SPARK-28445: PythonUDF over grouping key is argument to aggregate function") {
    assume(shouldTestPythonUDFs)
    val df1 = base.groupBy(scalaTestUDF(base("a") + 1))
      .agg(scalaTestUDF(scalaTestUDF(base("a") + 1)),
        scalaTestUDF(count(scalaTestUDF(base("a") + 1))))
    val df2 = base.groupBy(pythonTestUDF(base("a") + 1))
      .agg(pythonTestUDF(pythonTestUDF(base("a") + 1)),
        pythonTestUDF(count(pythonTestUDF(base("a") + 1))))
    checkAnswer(df1, df2)
  }

  test("SPARK-39962: Global aggregation of Pandas UDF should respect the column order") {
    assume(shouldTestPandasUDFs)
    val df = Seq[(java.lang.Integer, java.lang.Integer)]((1, null)).toDF("a", "b")

    val pandasTestUDF = TestGroupedAggPandasUDF(name = "pandas_udf")
    val reorderedDf = df.select("b", "a")
    val actual = reorderedDf.agg(
      pandasTestUDF(reorderedDf("a")), pandasTestUDF(reorderedDf("b")))
    val expected = df.agg(pandasTestUDF(df("a")), pandasTestUDF(df("b")))

    checkAnswer(actual, expected)
  }

  test("SPARK-34265: Instrument Python UDF execution using SQL Metrics") {
    assume(shouldTestPythonUDFs)
    val pythonSQLMetrics = List(
      "data sent to Python workers",
      "data returned from Python workers",
      "number of output rows",
      "time to initialize Python workers",
      "time to start Python workers",
      "time to run Python workers")

    val df = base.groupBy(pythonTestUDF(base("a") + 1))
      .agg(pythonTestUDF(pythonTestUDF(base("a") + 1)))
    val lastExecId = runAndWaitForExecution(df.count())

    val statusStore = spark.sharedState.statusStore
    val executionMetrics = statusStore.execution(lastExecId).get.metrics.mkString
    for (metric <- pythonSQLMetrics) {
      assert(executionMetrics.contains(metric))
    }
  }

  test("PythonUDAF pretty name") {
    assume(shouldTestPandasUDFs)
    val udfName = "pandas_udf"
    val df = spark.range(1)
    val pandasTestUDF = TestGroupedAggPandasUDF(name = udfName)
    assert(df.agg(pandasTestUDF(df("id"))).schema.fieldNames.exists(_.startsWith(udfName)))
  }

  test("SPARK-60150: filter on a float key above a grouped-agg pandas UDF aggregate") {
    assume(shouldTestPandasUDFs)
    val pandasTestUDF = TestGroupedAggPandasUDF(name = "pandas_udf")
    // The aggregate outputs the raw key -0.0, and the filter pushed below it must read it raw.
    val grouped = Seq(-0.0d, -0.0d).toDF("x").groupBy("x").agg(pandasTestUDF(col("x")))
    assert(grouped.where(col("x").cast("string") === "-0.0").collect().length == 1)
    assert(grouped.where(col("x").cast("string") === "0.0").collect().isEmpty)

    // Column pruning removes an aggregate function after the filter push-down, which keeps the
    // filter above the aggregate. With count(*) pruned, the aggregate outputs the raw key -0.0,
    // which the filter keeps.
    val df = Seq((-0.0d, 1.0d), (-0.0d, 2.0d)).toDF("x", "v")
    val mixed = df.groupBy("x").agg(pandasTestUDF(col("v")).as("p"), count("*").as("c"))
      .where(col("x").cast("string") === "-0.0").select("x", "p")
    assert(mixed.collect().length == 1)
    // With the pandas UDF pruned, the aggregate is group-only and outputs the normalized key 0.0,
    // which the filter then reads, pushed below it in normalized form.
    def keys(key: String): Array[String] = df.groupBy("x").agg(pandasTestUDF(col("v")).as("p"))
      .where(col("x").cast("string") === key).select(col("x").cast("string")).as[String].collect()
    assert(keys("0.0").toSeq == Seq("0.0"))
    assert(keys("-0.0").isEmpty)
  }

  test("SPARK-27052: Python UDF in a higher order function lambda") {
    assume(shouldTestPythonUDFs)
    // SPARK-48706 originally rejected this. `ExtractPythonUDFFromLambda` now rewrites it so the
    // UDF is applied to the whole array outside the lambda, so it runs and returns a result.
    checkAnswer(
      spark.range(1).select(transform(array("id"), x => pythonTestUDF(x))),
      Row(Seq(0)))
  }

  test("SPARK-27052: Negative test case for Python UDF in higher order functions") {
    assume(shouldTestPythonUDFs)
    // A UDF reading `aggregate`'s accumulator is sequential, so there is no array to precompute
    // over and the rewrite does not apply. This must still fail rather than give a wrong answer.
    checkError(
      exception = intercept[AnalysisException] {
        spark.range(1).select(
          aggregate(array("id"), lit(0L), (acc, x) => pythonTestUDF(acc) + x)).collect()
      },
      condition = "UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_PYTHON_UDF",
      parameters = Map("funcName" -> "\"pyUDF(namedlambdavariable())\""),
      context = ExpectedContext(
        "aggregate", s".*${this.getClass.getSimpleName}.*"))
  }

  test("SPARK-48666: Python UDF execution against partitioned column") {
    assume(shouldTestPythonUDFs)
    withTable("t") {
      spark.range(1).selectExpr("id AS t", "(id + 1) AS p").write.partitionBy("p").saveAsTable("t")
      val table = spark.table("t")
      val newTable = table.withColumn("new_column", pythonTestUDF(table("p")))
      val df = newTable.as("t1").join(
        newTable.as("t2"), col("t1.new_column") === col("t2.new_column"))
      checkAnswer(df, Row(0, 1, 1, 0, 1, 1))
    }
  }

  test("SPARK-53311: Nondeterministic Python UDF pull out in aggregate with grouping") {
    assume(shouldTestPythonUDFs)

    // nondeterministic UDF
    val pythonUDF = TestPythonUDF(name = "foo", Some(LongType), deterministic = false)

    // This query should work without throwing an analysis exception
    // The UDF foo(value) appears in both grouping expressions and aggregate expressions
    // The fix ensures that both instances are properly mapped to the same attribute
    val df = spark.range(1)
      .selectExpr("id", "id % 3 as value")
      .groupBy(pythonUDF(col("value")))
      .agg(avg("id"), pythonUDF(col("value")))

    checkAnswer(df, Row(0, 0.0, 0))
  }

  test("SPARK-55046: pythonProcessingTime metric is available for Python UDFs") {
    assume(shouldTestPythonUDFs)
    val pythonSQLMetrics = List(
      "data sent to Python workers",
      "data returned from Python workers",
      "number of output rows",
      "time to initialize Python workers",
      "time to start Python workers",
      "time to run Python workers",
      "time to execute Python code")

    val df = base.groupBy(pythonTestUDF(base("a") + 1))
      .agg(pythonTestUDF(pythonTestUDF(base("a") + 1)))
    val lastExecId = runAndWaitForExecution(df.count())

    val statusStore = spark.sharedState.statusStore
    val executionMetrics = statusStore.execution(lastExecId).get.metrics.mkString
    for (metric <- pythonSQLMetrics) {
      assert(executionMetrics.contains(metric),
        s"Expected metric '$metric' not found in execution metrics")
    }
  }

  test(
    "SPARK-55046: pythonProcessingTime reflects actual UDF computation time"
  ) {
    assume(shouldTestPythonUDFs)
    val df = spark.range(10000)
    val result = df.select(pythonTestUDF(col("id")))
    result.collect()

    val pythonExec = result.queryExecution.executedPlan.collectFirst {
      case p: BatchEvalPythonExec => p
    }.getOrElse {
      fail("Expected BatchEvalPythonExec in executed plan")
    }

    val processingTime = pythonExec.metrics.get("pythonProcessingTime").map(_.value).getOrElse(0L)
    val pythonTotalTime = pythonExec.metrics.get("pythonTotalTime").map(_.value).getOrElse(0L)

    // Processing time should be non-zero
    assert(processingTime > 0,
      s"pythonProcessingTime should be > 0, but was $processingTime")

    // Python total time should also be non-zero and >= processing time
    assert(pythonTotalTime > 0 && pythonTotalTime >= processingTime,
      s"pythonTotalTime should be > 0, but was $pythonTotalTime")
  }

  test("default compute does not pull row input when worker initialization fails") {
    assume(shouldTestPythonUDFs)
    // A real worker rejects the empty pickled command during initialization.
    val function = PythonUtils.createPythonFunction(Array.emptyByteArray)
    val runner = new PythonRunner(Seq(ChainedPythonFunctions(Seq(function))), None)
    val context = TaskContext.empty()
    val inputPulls = new AtomicInteger(0)
    val input = Iterator.single(Array[Byte](1)).map { row =>
      inputPulls.incrementAndGet()
      row
    }
    try {
      val error = intercept[PythonException] {
        runner.compute(input, 0, context).hasNext
      }
      assert(error.getMessage.contains("EOFError"))
      assert(inputPulls.get() == 0)
    } finally {
      context.markTaskCompleted(None)
    }
  }

  test("reused Python worker initialization excludes pre-task idle time") {
    assume(shouldTestPythonUDFs)

    def executePythonUDF(): BatchEvalPythonExec = {
      val result = spark.range(1).coalesce(1).select(pythonTestUDF(col("id")))
      result.collect()
      result.queryExecution.executedPlan.collectFirst {
        case exec: BatchEvalPythonExec => exec
      }.getOrElse {
        fail("Expected BatchEvalPythonExec in executed plan")
      }
    }

    executePythonUDF()

    eventually(timeout(10.seconds), interval(100.milliseconds)) {
      Thread.sleep(1000L)
      val pythonExec = executePythonUDF()
      val bootTime = pythonExec.metrics("pythonBootTime").value
      val initTime = pythonExec.metrics("pythonInitTime").value
      val totalTime = pythonExec.metrics("pythonTotalTime").value

      assert(bootTime === 0L, s"expected a reused Python worker, but boot time was $bootTime ms")
      assert(initTime >= 0L && initTime <= totalTime,
        s"initialization time $initTime ms fell outside the worker's $totalTime ms")
    }
  }

  test("SPARK-55046:pythonProcessingTime metric for ArrowEvalPythonExec") {
    assume(shouldTestPythonUDFs)
    withSQLConf(SQLConf.ARROW_PYSPARK_EXECUTION_ENABLED.key -> "true") {
      val df = spark.range(100)
      val result = df.select(pythonTestUDF(col("id")))
      result.collect()

      val arrowExec = result.queryExecution.executedPlan.collectFirst {
        case p: ArrowEvalPythonExec => p
      }

      // If Arrow execution is available, verify the metric, otherwise, skip the test
      arrowExec.foreach { exec =>
        val processingTime = exec.metrics.get("pythonProcessingTime").map(_.value).getOrElse(0L)
        val pythonTotalTime = exec.metrics.get("pythonTotalTime").map(_.value).getOrElse(0L)

        assert(processingTime > 0,
          s"pythonProcessingTime should be > 0 for ArrowEvalPythonExec, but was $processingTime")
        assert(pythonTotalTime > 0 && pythonTotalTime >= processingTime,
          s"pythonTotalTime should be > 0 for ArrowEvalPythonExec, but was $pythonTotalTime")
      }
    }
  }

  test("SPARK-55046: pythonProcessingTime metric for BatchEvalPythonUDTFExec") {
    assume(shouldTestPythonUDFs)
    val udtf = TestPythonUDTF(name = "test_udtf")

    spark.udtf.registerPython(udtf.name, udtf.udtf)
    withTempView("t") {
      try {
        spark.range(1000).selectExpr("id % 100 as a", "id % 50 as b")
          .createOrReplaceTempView("t")
        val result = sql(s"SELECT f.* FROM t, LATERAL ${udtf.name}(a, b) f")
        result.collect()

        val udtfExec = result.queryExecution.executedPlan.collectFirst {
          case p: BatchEvalPythonUDTFExec => p
        }.getOrElse {
          fail("Expected BatchEvalPythonUDTFExec in executed plan")
        }

        // Verify the metric exists and has a positive value
        val processingTime = udtfExec.metrics.get("pythonProcessingTime").map(_.value).getOrElse(0L)
        val pythonTotalTime = udtfExec.metrics.get("pythonTotalTime").map(_.value).getOrElse(0L)

        assert(processingTime > 0,
          s"pythonProcessingTime should be > 0 for BatchEvalPythonUDTFExec," +
            s" but was $processingTime")
        assert(pythonTotalTime > 0 && pythonTotalTime >= processingTime,
          s"pythonTotalTime should be > 0 for BatchEvalPythonUDTFExec," +
            s" but was $pythonTotalTime")
      } finally {
        spark.sessionState.catalog.dropTempFunction(udtf.name, ignoreIfNotExists = true)
      }
    }
  }

  test("SPARK-57593: pythonPeakPickledBatchBytes metric for BatchEvalPythonUDTFExec") {
    assume(shouldTestPythonUDFs)
    val udtf = TestPythonUDTF(name = "test_udtf")

    spark.udtf.registerPython(udtf.name, udtf.udtf)
    withTempView("t") {
      try {
        spark.range(1000).selectExpr("id % 100 as a", "id % 50 as b")
          .createOrReplaceTempView("t")
        val result = sql(s"SELECT f.* FROM t, LATERAL ${udtf.name}(a, b) f")
        result.collect()

        val udtfExec = result.queryExecution.executedPlan.collectFirst {
          case p: BatchEvalPythonUDTFExec => p
        }.getOrElse {
          fail("Expected BatchEvalPythonUDTFExec in executed plan")
        }

        // The UDTF pickle path pickles its input through the same contiguous-allocation code as
        // BatchEvalPythonExec, so the peak pickled-batch size is recorded here too (passed via the
        // shared pythonMetrics map) even though the UDTF path sets no byte cap.
        val peakPickledBatchBytes =
          udtfExec.metrics.get("pythonPeakPickledBatchBytes").map(_.value).getOrElse(0L)
        assert(peakPickledBatchBytes > 0,
          "pythonPeakPickledBatchBytes should be > 0 for BatchEvalPythonUDTFExec, " +
            s"but was $peakPickledBatchBytes")
      } finally {
        spark.sessionState.catalog.dropTempFunction(udtf.name, ignoreIfNotExists = true)
      }
    }
  }

  test("SPARK-60737: Close the Arrow input of a pandas UDF when the task ends before the input") {
    assume(shouldTestPandasUDFs)
    registerTestUDF(TestScalarPandasUDF(name = "pandas_udf", returnType = Some(StringType)), spark)
    val payload = UTF8String.fromString("x" * 1000)
    // More input than the socket to the Python worker can buffer, so that the input is not
    // exhausted when the task ends. Asking for the row at `failAt` throws.
    def input(failAt: Int): DataFrame = {
      val rdd = spark.sparkContext.parallelize(Seq(0), 1).mapPartitions { _ =>
        Iterator.tabulate(100000) { i =>
          if (i == failAt) throw new IllegalStateException("input failure")
          InternalRow(payload)
        }
      }
      spark.internalCreateDataFrame(rdd, new StructType().add("s", StringType))
    }
    // The open allocators of the Arrow input of Python workers.
    def inputAllocators(): Set[BufferAllocator] = ArrowUtils.rootAllocator.getChildAllocators
      .asScala.filter(_.getName.startsWith("stdout writer for")).toSet

    Seq(false, true).foreach { pipelined =>
      SparkEnv.get.conf.set(PYTHON_UDF_PIPELINED_EXECUTION, pipelined)
      try {
        withSQLConf(SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "100") {
          val allocatorsBefore = inputAllocators()
          // The task fails.
          val e = intercept[SparkException] {
            input(failAt = 1000).selectExpr("pandas_udf(s)").collect()
          }
          assert(e.getMessage.contains("input failure"))
          // The task stops reading the output early. The filter keeps the limit above the UDF.
          assert(input(failAt = -1).selectExpr("pandas_udf(s) AS u").filter("u IS NOT NULL")
            .limit(1).collect().length == 1)
          assert((inputAllocators() -- allocatorsBefore).isEmpty)
        }
      } finally {
        SparkEnv.get.conf.remove(PYTHON_UDF_PIPELINED_EXECUTION)
      }
    }
  }

  test("SPARK-60633: a throwable filter condition is not pushed below a Python UDF " +
    "evaluation ahead of its order") {
    assume(shouldTestPythonUDFs)
    val udfs = Seq(pythonTestUDF) ++ (if (shouldTestPandasUDFs) {
      Seq(TestScalarPandasUDF(name = "pandasUDF", Some(LongType)))
    } else {
      Nil
    })
    udfs.foreach { testUDF =>
      // `assert_true(id > 5)` only holds for the rows `f > 5` keeps. Once the UDF is extracted
      // into its own operator, `f > 5` cannot be pushed below it. The query is built inside the
      // config loop, so it is planned under that config.
      def df(): DataFrame = spark.range(0, 10, 1, 1)
        .select($"id", testUDF($"id") as "f")
        .where($"f" > 5 && assert_true($"id" > 5).isNull)
      Seq(true, false).foreach { avoid =>
        withSQLConf(SQLConf.AVOID_DOUBLE_FILTER_EVAL.key -> avoid.toString) {
          checkAnswer(df(), (6L until 10L).map(i => Row(i, i)))
        }
      }
    }
  }

  private def notInstalled(module: String): String =
    s"""raise ModuleNotFoundError("No module named '$module'", name="$module")"""

  // Runs `f` with the worker environment of a Python whose path starts with `modules`.
  private def withPythonModules(modules: (String, String)*)(
      f: Map[String, String] => Unit): Unit = {
    withTempDir { dir =>
      modules.foreach { case (name, code) =>
        Files.writeString(new File(dir, s"$name.py").toPath, code)
      }
      f(Map("PYTHONPATH" ->
        PythonUtils.mergePythonPaths(dir.getAbsolutePath, pysparkPythonPath, pythonPath)))
    }
  }

  private def canRunArrowOptimization(
      pythonExec: String,
      envVars: Map[String, String],
      requirePandas: Boolean = false): Boolean = {
    val func = SimplePythonFunction(
      command = Seq.empty,
      envVars = new java.util.HashMap(envVars.asJava),
      pythonIncludes = java.util.Collections.emptyList(),
      pythonExec = pythonExec,
      pythonVer = pythonVer,
      broadcastVars = java.util.Collections.emptyList(),
      accumulator = null)
    new ArrowOptimizationCheckRunner(func, requirePandas).runInPython()
  }

  // The reasons that `f` logged for Arrow optimization failing to enable.
  private def arrowOptimizationWarnings(f: => Unit): Seq[String] = {
    val logAppender = new LogAppender("Arrow optimization fallback warning")
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      f
    }
    logAppender.loggingEvents
      .map(_.getMessage.getFormattedMessage)
      .filter(_.contains("Arrow optimization failed to enable"))
      .toSeq
  }

  test("SPARK-60241: ArrowOptimizationCheckRunner optionally requires pandas") {
    assume(shouldTestPandasUDFs)
    withPythonModules() { envVars =>
      assert(canRunArrowOptimization(pythonExec, envVars))
      assert(canRunArrowOptimization(pythonExec, envVars, requirePandas = true))
    }
    withPythonModules("pandas" -> notInstalled("pandas")) { envVars =>
      assert(canRunArrowOptimization(pythonExec, envVars))
      val warnings = arrowOptimizationWarnings {
        assert(!canRunArrowOptimization(pythonExec, envVars, requirePandas = true))
      }
      assert(warnings.size === 1)
      assert(warnings.head.contains("[PACKAGE_NOT_INSTALLED] Pandas >= "))
    }
  }

  test("SPARK-60241: ArrowOptimizationCheckRunner reports a missing or too old PyArrow") {
    assume(shouldTestPythonUDFs)
    withPythonModules("pyarrow" -> notInstalled("pyarrow")) { envVars =>
      val warnings = arrowOptimizationWarnings {
        assert(!canRunArrowOptimization(pythonExec, envVars))
      }
      assert(warnings.size === 1)
      assert(warnings.head.contains("[PACKAGE_NOT_INSTALLED] PyArrow >= "))
      // The legacy pandas conversion requires pandas, and PyArrow still.
      if (shouldTestPandasUDFs) {
        val legacyWarnings = arrowOptimizationWarnings {
          assert(!canRunArrowOptimization(pythonExec, envVars, requirePandas = true))
        }
        assert(legacyWarnings.size === 1)
        assert(legacyWarnings.head.contains("[PACKAGE_NOT_INSTALLED] PyArrow >= "))
      }
    }
    withPythonModules("pyarrow" -> "__version__ = '1.0.0'") { envVars =>
      val warnings = arrowOptimizationWarnings {
        assert(!canRunArrowOptimization(pythonExec, envVars))
      }
      assert(warnings.size === 1)
      assert(warnings.head.contains("[UNSUPPORTED_PACKAGE_VERSION] PyArrow >= "))
    }
  }

  test("SPARK-60241: ArrowOptimizationCheckRunner throws when the check cannot run") {
    assume(shouldTestPythonUDFs)
    withPythonModules() { envVars =>
      val e = intercept[IOException] {
        canRunArrowOptimization("/nonexistent/python3", envVars)
      }
      assert(e.getMessage.contains("/nonexistent/python3"))
    }
    withPythonModules("pyarrow" -> "raise RuntimeError('broken')") { envVars =>
      val e = intercept[SparkException] {
        canRunArrowOptimization(pythonExec, envVars)
      }
      assert(e.getMessage.contains("RuntimeError: broken"))
    }
  }

  test("SPARK-60241: ArrowOptimizationCheckRunner runs in the session's working directory") {
    assume(shouldTestPythonUDFs && !Utils.isWindows)
    val uuid = UUID.randomUUID().toString
    val sessionDir = new File(SparkFiles.getRootDirectory(), uuid)
    try {
      // A Python environment that the session unpacked, without PyArrow, run by a relative path.
      val modules = new File(sessionDir, "modules")
      assert(modules.mkdirs())
      Files.writeString(new File(modules, "pyarrow.py").toPath, notInstalled("pyarrow"))
      val python = new File(sessionDir, "environment/bin/python")
      assert(python.getParentFile.mkdirs())
      Files.writeString(
        python.toPath,
        s"""#!/bin/sh
           |export PYTHONPATH="$modules:$$PYTHONPATH"
           |exec "$pythonExec" "$$@"
           |""".stripMargin)
      assert(python.setExecutable(true))
      withPythonModules() { envVars =>
        JobArtifactSet.withActiveJobArtifactState(JobArtifactState(uuid, None)) {
          assert(!canRunArrowOptimization("environment/bin/python", envVars))
        }
        intercept[Exception] {
          canRunArrowOptimization("environment/bin/python", envVars)
        }
      }
    } finally {
      Utils.deleteRecursively(sessionDir)
    }
  }
}
