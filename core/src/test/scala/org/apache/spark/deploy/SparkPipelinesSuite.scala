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

import org.apache.spark.SparkUserAppException

class SparkPipelinesSuite extends SparkSubmitTestUtils {
  test("only spark submit args") {
    val args = Array(
      "--remote",
      "local[2]",
      "--deploy-mode",
      "client",
      "--supervise",
      "--conf",
      "spark.conf1=2",
      "--conf",
      "spark.conf2=3"
    )
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
      Seq(
        "--deploy-mode",
        "client",
        "--supervise",
        "--conf",
        "spark.conf1=2",
        "--conf",
        "spark.conf2=3",
        "--conf",
        "spark.api.mode=connect",
        "--remote",
        "local[2]",
        "abc/python/pyspark/pipelines/cli.py"
      )
    )
  }

  test("only pipelines args") {
    val args = Array(
      "init",
      "--name",
      "myproject"
    )
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
      Seq(
        "--conf",
        "spark.api.mode=connect",
        "--remote",
        "local",
        "abc/python/pyspark/pipelines/cli.py",
        "init",
        "--name",
        "myproject"
      )
    )
  }

  test("spark-submit and pipelines args") {
    val args = Array(
      "--remote",
      "sc://localhost:15002",
      "run",
      "--supervise",
      "--spec",
      "spark-pipeline.yml",
      "--conf",
      "spark.conf2=3"
    )
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
      Seq(
        "--supervise",
        "--conf",
        "spark.conf2=3",
        "--conf",
        "spark.api.mode=connect",
        "--remote",
        "sc://localhost:15002",
        "abc/python/pyspark/pipelines/cli.py",
        "run",
        "--spec",
        "spark-pipeline.yml"
      )
    )
  }

  test("class arg prohibited") {
    val args = Array(
      "--class",
      "org.apache.spark.deploy.SparkPipelines"
    )
    intercept[SparkUserAppException] {
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args)
    }
  }

  test("spark.api.mode arg") {
    var args = Array("--conf", "spark.api.mode=classic")
    intercept[SparkUserAppException] {
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args)
    }
    args = Array("-c", "spark.api.mode=classic")
    intercept[SparkUserAppException] {
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args)
    }
    args = Array("--conf", "spark.api.mode=CONNECT")
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
        Seq(
          "--conf",
          "spark.api.mode=connect",
          "--remote",
          "local",
          "abc/python/pyspark/pipelines/cli.py"
        )
    )
    args = Array("--conf", "spark.api.mode=CoNNect")
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
        Seq(
          "--conf",
          "spark.api.mode=connect",
          "--remote",
          "local",
          "abc/python/pyspark/pipelines/cli.py"
        )
    )
    args = Array("--conf", "spark.api.mode=connect")
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
        Seq(
          "--conf",
          "spark.api.mode=connect",
          "--remote",
          "local",
          "abc/python/pyspark/pipelines/cli.py"
        )
    )
    args = Array("--conf", "spark.api.mode= connect")
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
        Seq(
          "--conf",
          "spark.api.mode=connect",
          "--remote",
          "local",
          "abc/python/pyspark/pipelines/cli.py"
        )
    )
    args = Array("-c", "spark.api.mode=connect")
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
        Seq(
          "--conf",
          "spark.api.mode=connect",
          "--remote",
          "local",
          "abc/python/pyspark/pipelines/cli.py"
        )
    )
  }

  test("name arg") {
    val args = Array(
      "init",
      "--name",
      "myproject"
    )
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = "abc/python/pyspark/pipelines/cli.py", args = args) ==
        Seq(
          "--conf",
          "spark.api.mode=connect",
          "--remote",
          "local",
          "abc/python/pyspark/pipelines/cli.py",
          "init",
          "--name",
          "myproject"
        )
    )
  }

  test("SPARK-61826: run and dry-run need a Spark Connect server") {
    val cliFile = "abc/python/pyspark/pipelines/cli.py"
    Seq("run", "dry-run").foreach { command =>
      Seq(Array(command), Array("--remote", "local", command)).foreach { args =>
        intercept[SparkUserAppException] {
          SparkPipelines.constructSparkSubmitArgs(pipelinesCliFile = cliFile, args = args)
        }
      }
      assert(
        SparkPipelines.constructSparkSubmitArgs(
          pipelinesCliFile = cliFile, args = Array("--remote", "sc://localhost:15002", command)) ==
          Seq("--conf", "spark.api.mode=connect", "--remote", "sc://localhost:15002", cliFile,
            command))
    }
    // Help needs no server, and an option value that is the word "run" is not the command.
    assert(
      SparkPipelines.constructSparkSubmitArgs(pipelinesCliFile = cliFile, args = Array("run", "-h"))
        == Seq("--conf", "spark.api.mode=connect", "--remote", "local", cliFile, "run", "--help"))
    assert(
      SparkPipelines.constructSparkSubmitArgs(
        pipelinesCliFile = cliFile, args = Array("init", "--name", "run")) ==
        Seq("--conf", "spark.api.mode=connect", "--remote", "local", cliFile, "init", "--name",
          "run"))
  }
}
