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

package org.apache.spark

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.{Locale, TimeZone}

import scala.collection.mutable.{ArrayBuffer, ListBuffer}
import scala.jdk.CollectionConverters._

import org.apache.logging.log4j._
import org.apache.logging.log4j.core.{LogEvent, Logger, LoggerContext}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach, Failed, Outcome}
import org.scalatest.TestSuite
import org.scalatest.concurrent.TimeLimits

import org.apache.spark.deploy.LocalSparkCluster
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.Tests.IS_TESTING
import org.apache.spark.util.{AccumulatorContext, Utils}

/**
 * Base trait for all unit tests in Spark for handling common functionality.
 * The major difference between this trait and SparkFunSuite:
 * 1, SparkFunSuite extends AnyFunSuite, while this trait can be used for all test styles.
 * 2, SparkFunSuite provides some extra testing functions based on AnyFunSuite's test function.
 *
 * Thread audit happens normally here automatically when a new test suite created.
 *
 * It is possible to override the default thread audit behavior by setting enableAutoThreadAudit
 * to false and manually calling the audit methods, if desired. For example:
 *
 * class MyTestSuite extends AnyFunSuite with SparkTestSuite {
 *
 *   override val enableAutoThreadAudit = false
 *
 *   protected override def beforeAll(): Unit = {
 *     doThreadPreAudit()
 *     super.beforeAll()
 *   }
 *
 *   protected override def afterAll(): Unit = {
 *     super.afterAll()
 *     doThreadPostAudit()
 *   }
 * }
 */
trait SparkTestSuite
  extends TestSuite
    with BeforeAndAfterAll
    with BeforeAndAfterEach
    with ThreadAudit
    with TimeLimits
    with Logging {
  // scalastyle:on

  // Initialize the logger forcibly to let the logger log timestamp
  // based on the local time zone depending on environments.
  // The default time zone will be set to America/Los_Angeles later
  // so this initialization is necessary here.
  log

  // Timezone is fixed to America/Los_Angeles for those timezone sensitive tests (timestamp_*)
  // This must be set at class construction time, not in beforeAll(), because some tests
  // create timezone-sensitive objects (like Timestamp) during test registration.
  TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"))
  // Add Locale setting
  Locale.setDefault(Locale.US)

  protected def enableAutoThreadAudit = true

  protected def regenerateGoldenFiles: Boolean =
    System.getenv("SPARK_GENERATE_GOLDEN_FILES") == "1"

  protected override def beforeAll(): Unit = {
    System.setProperty(IS_TESTING.key, "true")
    if (enableAutoThreadAudit) {
      doThreadPreAudit()
    }
    super.beforeAll()
  }

  protected override def afterAll(): Unit = {
    try {
      // Avoid leaking map entries in tests that use accumulators without SparkContext
      AccumulatorContext.clear()
    } finally {
      super.afterAll()
      if (enableAutoThreadAudit) {
        doThreadPostAudit()
      }
    }
  }

  // helper function
  protected final def getTestResourceFile(file: String): File = {
    new File(getClass.getClassLoader.getResource(file).getFile)
  }

  protected final def getTestResourcePath(file: String): String = {
    getTestResourceFile(file).getCanonicalPath
  }

  protected final def copyAndGetResourceFile(fileName: String, suffix: String): File = {
    val url = Thread.currentThread().getContextClassLoader.getResource(fileName)
    // To avoid illegal accesses to a resource file inside jar
    // (URISyntaxException might be thrown when accessing it),
    // copy it into a temporary one for accessing it from the dependent module.
    val file = File.createTempFile("test-resource", suffix)
    file.deleteOnExit()
    Utils.copyURLToFile(url, file)
    file
  }

  /**
   * Get a Path relative to the root project. It is assumed that a spark home is set.
   */
  protected final def getWorkspaceFilePath(first: String, more: String*): Path = {
    if (!(sys.props.contains("spark.test.home") || sys.env.contains("SPARK_HOME"))) {
      fail("spark.test.home or SPARK_HOME is not set.")
    }
    val sparkHome = sys.props.getOrElse("spark.test.home", sys.env("SPARK_HOME"))
    java.nio.file.Paths.get(sparkHome, first +: more: _*)
  }

  // subclasses can override this to exclude certain tests by name
  // useful when inheriting a test suite but do not want to run all tests in it
  protected def excluded: Seq[String] = Seq.empty

  protected def logForFailedTest(): Unit = {
    LocalSparkCluster.get.foreach { localCluster =>
      val workerLogfiles = localCluster.workerLogfiles()
      if (workerLogfiles.nonEmpty) {
        logInfo("\n\n===== EXTRA LOGS FOR THE FAILED TEST\n")
        workerLogfiles.foreach { logFile =>
          logInfo(s"\n----- Logfile: ${logFile.getAbsolutePath()}")
          logInfo(Files.readString(logFile.toPath))
        }
      }
    }
  }

  /**
   * Log the suite name and the test name before and after each test.
   *
   * Subclasses should never override this method. If they wish to run
   * custom code before and after each test, they should mix in the
   * {{org.scalatest.BeforeAndAfter}} trait instead.
   */
  final protected override def withFixture(test: NoArgTest): Outcome = {
    val testName = test.text
    val suiteName = this.getClass.getName
    val shortSuiteName = suiteName.replaceAll("org.apache.spark", "o.a.s")
    try {
      logInfo(s"\n\n===== TEST OUTPUT FOR $shortSuiteName: '$testName' =====\n")
      val outcome = test()
      outcome match {
        case _: Failed =>
          logForFailedTest()
        case _ =>
      }
      outcome
    } finally {
      logInfo(s"\n\n===== FINISHED $shortSuiteName: '$testName' =====\n")
    }
  }

  /**
   * Creates a temporary directory, which is then passed to `f` and will be deleted after `f`
   * returns.
   */
  protected def withTempDir(f: File => Unit): Unit = {
    val dir = Utils.createTempDir()
    try f(dir) finally {
      Utils.deleteRecursively(dir)
    }
  }

  /**
   * Creates a temporary directory containing a secret file, which is then passed to `f` and
   * will be deleted after `f` returns.
   */
  protected def withSecretFile(contents: String = "test-secret")(f: File => Unit): Unit = {
    val secretDir = Utils.createTempDir("temp-secrets")
    val secretFile = new File(secretDir, "temp-secret.txt")
    Files.write(secretFile.toPath, contents.getBytes(UTF_8))
    try f(secretFile) finally {
      Utils.deleteRecursively(secretDir)
    }
  }

  /**
   * Adds a log appender and optionally sets a log level to the root logger or the logger with
   * the specified name, then executes the specified function, and in the end removes the log
   * appender and restores the log level if necessary.
   */
  protected def withLogAppender(
      appender: AbstractAppender,
      loggerNames: Seq[String] = Seq.empty,
      level: Option[Level] = Some(Level.INFO))(
      f: => Unit): Unit = {
    val loggers = if (loggerNames.nonEmpty) {
      loggerNames.map(LogManager.getLogger)
    } else {
      Seq(LogManager.getRootLogger)
    }
    if (loggers.size == 0) {
      throw new SparkException(s"Cannot get any logger to add the appender")
    }
    val restoreLevels = loggers.map(_.getLevel)
    val config = LogManager.getContext(false).asInstanceOf[LoggerContext].getConfiguration
    val loggersWithoutConfig =
      loggers.map(_.getName).filter(name => config.getLoggerConfig(name).getName != name)
    loggers.foreach { l =>
      val logger = l.asInstanceOf[Logger]
      logger.addAppender(appender)
      appender.start()
      if (level.isDefined) {
        logger.setLevel(level.get)
        logger.get().setLevel(level.get)
        LogManager.getContext(false).asInstanceOf[LoggerContext].updateLoggers()
      }
    }
    try f finally {
      loggers.foreach(_.asInstanceOf[Logger].removeAppender(appender))
      appender.stop()
      if (level.isDefined) {
        loggers.zipWithIndex.foreach { case (logger, i) =>
          logger.asInstanceOf[Logger].setLevel(restoreLevels(i))
          logger.asInstanceOf[Logger].get().setLevel(restoreLevels(i))
        }
      }
      loggersWithoutConfig.foreach(config.removeLogger)
      LogManager.getContext(false).asInstanceOf[LoggerContext].updateLoggers()
    }
  }

  /**
   * Sets all configurations specified in `pairs` in SparkEnv SparkConf, calls `f`, and then
   * restores all configurations.
   */
  protected def withSparkEnvConfs(pairs: (String, String)*)(f: => Unit): Unit = {
    val conf = SparkEnv.get.conf
    val (keys, values) = pairs.unzip
    val currentValues = keys.map { key =>
      if (conf.getOption(key).isDefined) {
        Some(conf.get(key))
      } else {
        None
      }
    }
    pairs.foreach { kv => conf.set(kv._1, kv._2) }
    try f
    finally {
      keys.zip(currentValues).foreach {
        case (key, Some(value)) => conf.set(key, value)
        case (key, None) => conf.remove(key)
      }
    }
  }

  /**
   * Parameter keys that are omitted from comparison when absent from the expected map.
   * For each error condition, the set lists keys that are removed from the actual
   * exception parameters before comparison with the expected map.
   * Test suites may override this to add or change ignorable parameters per condition.
   */
  protected def checkErrorIgnorableParameters: Map[String, Set[String]] = Map(
    "TABLE_OR_VIEW_NOT_FOUND" -> Set("searchPath")
  )

  /**
   * Checks an exception with an error condition against expected results.
   * @param exception     The exception to check
   * @param condition     The expected error condition identifying the error
   * @param sqlState      Optional the expected SQLSTATE, not verified if not supplied
   * @param parameters    A map of parameter names and values. The names are as defined
   *                      in the error-classes file.
   * @param matchPVals    Optionally treat the parameters value as regular expression pattern.
   *                      false if not supplied.
   */
  protected def checkError(
      exception: SparkThrowable,
      condition: String,
      sqlState: Option[String] = None,
      parameters: Map[String, String] = Map.empty,
      matchPVals: Boolean = false,
      queryContext: Array[ExpectedContext] = Array.empty): Unit = {
    val mismatches = new ListBuffer[String]

    if (exception.getCondition != condition) {
      mismatches += s"condition: expected '$condition' but got '${exception.getCondition}'"
    }
    sqlState.foreach { state =>
      if (exception.getSqlState != state) {
        mismatches += s"sqlState: expected '$state' but got '${exception.getSqlState}'"
      }
    }

    val actualParameters = exception.getMessageParameters.asScala
    val ignorable = checkErrorIgnorableParameters.getOrElse(condition, Set.empty[String])
    val actualParametersToCompare = actualParameters.filter { case (k, _) =>
      !ignorable.contains(k) || parameters.contains(k)
    }
    if (matchPVals) {
      if (actualParametersToCompare.size != parameters.size) {
        mismatches += s"parameters size: expected ${parameters.size} but got" +
          s" ${actualParametersToCompare.size}"
      }
      actualParametersToCompare.foreach { case (key, actualVal) =>
        parameters.get(key) match {
          case None =>
            mismatches += s"parameters: unexpected key '$key' with value '$actualVal'"
          case Some(pattern) if !actualVal.matches(pattern) =>
            mismatches += s"parameters['$key']: value '$actualVal' does not match pattern" +
              s" '$pattern'"
          case _ =>
        }
      }
      parameters.keys.filterNot(actualParametersToCompare.contains).foreach { key =>
        mismatches += s"parameters: missing expected key '$key'"
      }
    } else if (actualParametersToCompare != parameters) {
      mismatches += s"parameters: expected $parameters but got $actualParametersToCompare"
    }

    val actualQueryContext = exception.getQueryContext()
    if (actualQueryContext.length != queryContext.length) {
      mismatches += s"queryContext.length: expected ${queryContext.length}" +
        s" but got ${actualQueryContext.length}"
    }
    actualQueryContext.zip(queryContext).zipWithIndex.foreach {
      case ((actual, expected), idx) =>
        if (actual.contextType() != expected.contextType) {
          mismatches += s"queryContext[$idx].contextType: expected ${expected.contextType}" +
            s" but got ${actual.contextType()}"
        }
        if (actual.contextType() == QueryContextType.SQL) {
          if (actual.objectType() != expected.objectType) {
            mismatches += s"queryContext[$idx].objectType: expected '${expected.objectType}'" +
              s" but got '${actual.objectType()}'"
          }
          if (actual.objectName() != expected.objectName) {
            mismatches += s"queryContext[$idx].objectName: expected '${expected.objectName}'" +
              s" but got '${actual.objectName()}'"
          }
          // If startIndex and stopIndex are -1, it means we simply want to check the
          // fragment of the query context. This should be the case when the fragment is
          // distinguished within the query text.
          if (expected.startIndex != -1 && actual.startIndex() != expected.startIndex) {
            mismatches += s"queryContext[$idx].startIndex: expected ${expected.startIndex}" +
              s" but got ${actual.startIndex()}"
          }
          if (expected.stopIndex != -1 && actual.stopIndex() != expected.stopIndex) {
            mismatches += s"queryContext[$idx].stopIndex: expected ${expected.stopIndex}" +
              s" but got ${actual.stopIndex()}"
          }
          if (actual.fragment() != expected.fragment) {
            mismatches += s"queryContext[$idx].fragment: expected '${expected.fragment}'" +
              s" but got '${actual.fragment()}'"
          }
        } else if (actual.contextType() == QueryContextType.DataFrame) {
          if (actual.fragment() != expected.fragment) {
            mismatches += s"queryContext[$idx].fragment: expected '${expected.fragment}'" +
              s" but got '${actual.fragment()}'"
          }
          if (expected.callSitePattern.nonEmpty &&
              !actual.callSite().matches(expected.callSitePattern)) {
            mismatches += s"queryContext[$idx].callSite: '${actual.callSite()}'" +
              s" does not match pattern '${expected.callSitePattern}'"
          }
        }
    }

    if (mismatches.nonEmpty) {
      val sb = new StringBuilder
      sb.append(s"checkError found ${mismatches.size} mismatch(es).\n\n")
      sb.append("=== Actual Exception State ===\n")
      sb.append(s"  condition: ${exception.getCondition}\n")
      sb.append(s"  sqlState:  ${exception.getSqlState}\n")
      sb.append(s"  parameters:\n")
      if (actualParameters.isEmpty) {
        sb.append("    (empty)\n")
      } else {
        actualParameters.foreach { case (k, v) => sb.append(s"    $k -> $v\n") }
      }
      actualQueryContext.zipWithIndex.foreach { case (ctx, idx) =>
        sb.append(s"  queryContext[$idx] (${ctx.contextType()}):\n")
        if (ctx.contextType() == QueryContextType.SQL) {
          sb.append(s"    objectType: ${ctx.objectType()}\n")
          sb.append(s"    objectName: ${ctx.objectName()}\n")
          sb.append(s"    startIndex: ${ctx.startIndex()}\n")
          sb.append(s"    stopIndex:  ${ctx.stopIndex()}\n")
          sb.append(s"    fragment:   ${ctx.fragment()}\n")
        } else if (ctx.contextType() == QueryContextType.DataFrame) {
          sb.append(s"    fragment:   ${ctx.fragment()}\n")
          sb.append(s"    callSite:   ${ctx.callSite()}\n")
        }
      }
      sb.append("\n=== Mismatches ===\n")
      mismatches.foreach(m => sb.append(s"  $m\n"))
      fail(sb.toString())
    }
  }

  protected def checkError(
      exception: SparkThrowable,
      condition: String,
      sqlState: String,
      parameters: Map[String, String]): Unit =
    checkError(exception, condition, Some(sqlState), parameters)

  protected def checkError(
      exception: SparkThrowable,
      condition: String,
      sqlState: String,
      parameters: Map[String, String],
      context: ExpectedContext): Unit =
    checkError(exception, condition, Some(sqlState), parameters, false, Array(context))

  protected def checkError(
      exception: SparkThrowable,
      condition: String,
      parameters: Map[String, String],
      context: ExpectedContext): Unit =
    checkError(exception, condition, None, parameters, false, Array(context))

  protected def checkError(
      exception: SparkThrowable,
      condition: String,
      sqlState: String,
      context: ExpectedContext): Unit =
    checkError(exception, condition, Some(sqlState), Map.empty, false, Array(context))

  protected def checkError(
      exception: SparkThrowable,
      condition: String,
      sqlState: Option[String],
      parameters: Map[String, String],
      context: ExpectedContext): Unit =
    checkError(exception, condition, sqlState, parameters,
      false, Array(context))

  protected def checkErrorMatchPVals(
      exception: SparkThrowable,
      condition: String,
      parameters: Map[String, String]): Unit =
    checkError(exception, condition, None, parameters, matchPVals = true)

  protected def checkErrorMatchPVals(
      exception: SparkThrowable,
      condition: String,
      sqlState: Option[String],
      parameters: Map[String, String],
      context: ExpectedContext): Unit =
    checkError(exception, condition, sqlState, parameters,
      matchPVals = true, Array(context))

  protected def checkErrorTableNotFound(
      exception: SparkThrowable,
      tableName: String,
      queryContext: ExpectedContext): Unit =
    checkError(exception = exception,
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map(
        "relationName" -> tableName,
        "searchPath" -> Option(exception.getMessageParameters.get("searchPath")).getOrElse("")),
      queryContext = Array(queryContext))

  protected def checkErrorTableNotFound(
      exception: SparkThrowable,
      tableName: String): Unit =
    checkError(exception = exception,
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map(
        "relationName" -> tableName,
        "searchPath" -> Option(exception.getMessageParameters.get("searchPath")).getOrElse(""))
    )

  protected val defaultSearchPathForTests: String =
    "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"

  protected def checkErrorTableNotFoundWithSearchPath(
      exception: SparkThrowable,
      tableName: String,
      searchPath: String = defaultSearchPathForTests): Unit =
    checkError(exception = exception,
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map(
        "relationName" -> tableName,
        "searchPath" -> searchPath))

  protected def checkErrorTableNotFoundWithSearchPath(
      exception: SparkThrowable,
      tableName: String,
      queryContext: ExpectedContext,
      searchPath: String): Unit =
    checkError(exception = exception,
      condition = "TABLE_OR_VIEW_NOT_FOUND",
      parameters = Map(
        "relationName" -> tableName,
        "searchPath" -> searchPath),
      queryContext = Array(queryContext))

  protected def checkErrorTableAlreadyExists(
      exception: SparkThrowable,
      tableName: String): Unit =
    checkError(exception = exception,
      condition = "TABLE_OR_VIEW_ALREADY_EXISTS",
      parameters = Map("relationName" -> tableName))

  case class ExpectedContext(
      contextType: QueryContextType,
      objectType: String,
      objectName: String,
      startIndex: Int,
      stopIndex: Int,
      fragment: String,
      callSitePattern: String
  )

  object ExpectedContext {
    def apply(fragment: String, start: Int, stop: Int): ExpectedContext = {
      ExpectedContext("", "", start, stop, fragment)
    }

    // Check the fragment only. This is only used when the fragment is distinguished within
    // the query text
    def apply(fragment: String): ExpectedContext = {
      ExpectedContext("", "", -1, -1, fragment)
    }

    def apply(
        objectType: String,
        objectName: String,
        startIndex: Int,
        stopIndex: Int,
        fragment: String): ExpectedContext = {
      new ExpectedContext(QueryContextType.SQL, objectType, objectName, startIndex, stopIndex,
        fragment, "")
    }

    def apply(fragment: String, callSitePattern: String): ExpectedContext = {
      new ExpectedContext(QueryContextType.DataFrame, "", "", -1, -1, fragment, callSitePattern)
    }
  }

  class LogAppender(msg: String = "", maxEvents: Int = 1000)
      extends AbstractAppender("logAppender", null, null, true, Property.EMPTY_ARRAY) {
    private val _loggingEvents = new ArrayBuffer[LogEvent]()
    private var _threshold: Level = Level.INFO

    override def append(loggingEvent: LogEvent): Unit = loggingEvent.synchronized {
      val copyEvent = loggingEvent.toImmutable
      if (copyEvent.getLevel.isMoreSpecificThan(_threshold)) {
        _loggingEvents.synchronized {
          if (_loggingEvents.size >= maxEvents) {
            val loggingInfo = if (msg == "") "." else s" while logging $msg."
            throw new IllegalStateException(
              s"Number of events reached the limit of $maxEvents$loggingInfo")
          }
          _loggingEvents.append(copyEvent)
        }
      }
    }

    def setThreshold(threshold: Level): Unit = {
      _threshold = threshold
    }

    def loggingEvents: ArrayBuffer[LogEvent] = _loggingEvents.synchronized {
      _loggingEvents.filterNot(_ == null)
    }
  }
}

