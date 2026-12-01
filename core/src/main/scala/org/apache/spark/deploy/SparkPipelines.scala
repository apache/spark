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

package org.apache.spark.deploy

import java.util.{Arrays => JArrays, List => JList}
import java.util.Locale

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.apache.spark.SparkUserAppException
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{CONFIG, VALUE}
import org.apache.spark.launcher.SparkLauncher.SPARK_API_MODE
import org.apache.spark.launcher.SparkSubmitArgumentsParser
import org.apache.spark.util.SparkExitCode

/**
 * Outer implementation of the spark-pipelines command line interface. Responsible for routing
 * spark-submit args to spark-submit, and pipeline-specific args to the inner Python CLI
 * implementation that loads the user code and submits it to the backend.
 */
object SparkPipelines extends Logging {
  def main(args: Array[String]): Unit = {
    val pipelinesCliFile = args(0)
    val sparkSubmitAndPipelinesArgs = args.slice(1, args.length)
    SparkSubmit.main(
      constructSparkSubmitArgs(pipelinesCliFile, sparkSubmitAndPipelinesArgs).toArray)
  }

  protected[deploy] def constructSparkSubmitArgs(
      pipelinesCliFile: String,
      args: Array[String]): Seq[String] = {
    val (sparkSubmitArgs, pipelinesArgs) = splitArgs(args)
    sparkSubmitArgs ++ Seq(pipelinesCliFile) ++ pipelinesArgs
  }

  /** The pipeline commands that run a pipeline, and so need a Spark Connect server. */
  private val commandsThatNeedServer = Set("run", "dry-run")

  /**
   * Split the arguments into spark-submit args (--master, --remote, etc.) and pipeline args
   * (run, --spec, etc.).
   *
   * `run` and `dry-run` are refused unless `--remote sc://host:port` names a Spark Connect server.
   * Without one, spark-submit would start a local server that ends with the command, and its
   * in-memory catalog would forget the tables while their storage stays. `init` and help need no
   * server and still get `--remote local`.
   */
  private def splitArgs(args: Array[String]): (Seq[String], Seq[String]) = {
    val sparkSubmitArgs = new ArrayBuffer[String]()
    val pipelinesArgs = new ArrayBuffer[String]()
    var remote = "local"

    new SparkSubmitArgumentsParser() {
      parse(JArrays.asList(args: _*))

      override protected def handle(opt: String, value: String): Boolean = {
        if (opt == "--remote") {
          remote = value
        } else if (opt == "--class") {
          logError("--class argument not supported.")
          throw SparkUserAppException(SparkExitCode.EXIT_FAILURE)
        } else if ((opt == "--conf" || opt == "-c") && value.startsWith(s"$SPARK_API_MODE=")) {
          val apiMode = value.stripPrefix(s"$SPARK_API_MODE=").trim
          if (apiMode.toLowerCase(Locale.ROOT) != "connect") {
            logError(
              log"${MDC(CONFIG, SPARK_API_MODE)} must be 'connect' (was " +
                log"'${MDC(VALUE, apiMode)}'). " +
                log"Declarative Pipelines currently only supports Spark Connect."
            )
            throw SparkUserAppException(SparkExitCode.EXIT_FAILURE)
          }
        } else if (Seq("--name", "-h", "--help").contains(opt)) {
          pipelinesArgs += opt
          if (value != null && value.nonEmpty) {
            pipelinesArgs += value
          }
        } else {
          sparkSubmitArgs += opt
          if (value != null) {
            sparkSubmitArgs += value
          }
        }

        true
      }

      override protected def handleExtraArgs(extra: JList[String]): Unit = {
        pipelinesArgs.appendAll(extra.asScala)
      }

      override protected def handleUnknown(opt: String): Boolean = {
        pipelinesArgs += opt
        true
      }
    }

    if (pipelineCommand(pipelinesArgs.toSeq).exists(commandsThatNeedServer.contains) &&
        !pipelinesArgs.exists(Seq("-h", "--help").contains) &&
        !remote.startsWith("sc://")) {
      logError(
        log"A pipeline run needs a Spark Connect server. Start one, for example with " +
          log"sbin/start-connect-server.sh, and pass its address with --remote sc://host:port.")
      throw SparkUserAppException(SparkExitCode.EXIT_FAILURE)
    }

    sparkSubmitArgs += "--conf"
    sparkSubmitArgs += s"$SPARK_API_MODE=connect"
    sparkSubmitArgs += "--remote"
    sparkSubmitArgs += remote
    (sparkSubmitArgs.toSeq, pipelinesArgs.toSeq)
  }

  /**
   * Returns the first positional pipeline argument, which the Python CLI's parser takes as the
   * command. `--name` is the only option the parser accepts before the command whose value
   * arrives as a separate argument, so its value is skipped.
   */
  @scala.annotation.tailrec
  private def pipelineCommand(pipelinesArgs: Seq[String]): Option[String] = pipelinesArgs match {
    case "--name" +: rest => pipelineCommand(rest.drop(1))
    case arg +: rest if arg.startsWith("-") => pipelineCommand(rest)
    case arg +: _ => Some(arg)
    case _ => None
  }

}
