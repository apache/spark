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

import java.io.{DataInputStream, DataOutputStream}

import net.razorvine.pickle.Pickler

import org.apache.spark.SparkException
import org.apache.spark.api.python.{PythonFunction, PythonWorkerUtils, SpecialLengths}
import org.apache.spark.internal.LogKeys.{PYTHON_EXEC, REASON}

/**
 * Checks in the Python of `func`, launched the way the Python UDF and UDTF runners launch it,
 * whether it can run Arrow-optimized Python UDFs and UDTFs: whether it has PyArrow at the version
 * PySpark requires, and pandas too if `requirePandas`, which the legacy pandas conversion needs.
 * A Python client runs the same check before it creates such a function, see `_create_py_udf`
 * in `pyspark.sql.udf` and `_create_py_udtf` in `pyspark.sql.udtf`.
 *
 * `runInPython` returns whether it can, and logs why not when it cannot. It throws if the check
 * cannot run.
 */
class ArrowOptimizationCheckRunner(func: PythonFunction, requirePandas: Boolean)
  extends PythonPlannerRunner[Boolean](func) {

  override val workerModule = "pyspark.sql.worker.check_arrow_optimization"

  override protected def writeToPython(dataOut: DataOutputStream, pickler: Pickler): Unit = {
    dataOut.writeBoolean(requirePandas)
  }

  override protected def receiveFromPython(dataIn: DataInputStream): Boolean = {
    dataIn.readInt() match {
      case SpecialLengths.PYTHON_EXCEPTION_THROWN =>
        val msg = PythonWorkerUtils.readUTF(dataIn)
        throw new SparkException(s"Failed to check whether ${func.pythonExec} can run " +
          s"Arrow-optimized Python UDFs and UDTFs: $msg")
      case 0 =>
        val reason = PythonWorkerUtils.readUTF(dataIn)
        logWarning(log"Arrow optimization failed to enable because the Python that runs Python " +
          log"UDFs and UDTFs, ${MDC(PYTHON_EXEC, func.pythonExec)}, does not have the required " +
          log"packages installed. Falling back to non-Arrow-optimized UDFs and UDTFs. " +
          log"${MDC(REASON, reason)}")
        false
      case 1 => true
      case other =>
        throw new SparkException(
          s"Unexpected result $other from the Arrow optimization check in ${func.pythonExec}")
    }
  }
}
