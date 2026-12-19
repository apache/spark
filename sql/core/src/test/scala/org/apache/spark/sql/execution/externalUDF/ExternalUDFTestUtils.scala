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

package org.apache.spark.sql.execution.externalUDF

import org.apache.spark.sql.QueryCleanupHelper
import org.apache.spark.sql.catalyst.expressions.ExternalUserDefinedFunction
import org.apache.spark.sql.catalyst.plans.logical.{ExecuteExternalUDF, Filter, LogicalPlan}
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.types.{DataType, IntegerType}
import org.apache.spark.udf.worker.UDFWorkerSpecification

/**
 * Helpers for tests of queries with a scalar external UDF.
 */
trait ExternalUDFTestUtils extends QueryCleanupHelper {

  /**
   * Registers a scalar external UDF `name` that returns `dataType` and runs in a worker of
   * `workerSpec`, and runs `f`. The default worker specification starts no worker, so a query
   * with the UDF can be planned but not run; use [[EchoExternalUDFWorker]] to run one. No public
   * API builds such a UDF yet, so it is registered as a function, like one registered with
   * `spark.udf.register`. Planning it needs a static conf, which this sets to `enabled` only
   * while `f` runs. `withSQLConf` rejects static confs, and the Hive suites share one session, so
   * this sets the conf in the session directly: `PlanExternalUDFs` reads the conf each time it
   * runs, so the session sees the change.
   */
  protected def withExternalUDF(
      name: String,
      workerSpec: UDFWorkerSpecification = UDFWorkerSpecification.getDefaultInstance,
      dataType: DataType = IntegerType,
      enabled: Boolean = true)(f: => Unit): Unit = {
    val conf = spark.sessionState.conf
    val key = StaticSQLConf.UNIFIED_UDF_EXECUTION_ENABLED.key
    val previous = if (conf.contains(key)) Some(conf.getConfString(key)) else None
    conf.setConf(StaticSQLConf.UNIFIED_UDF_EXECUTION_ENABLED, enabled)
    try {
      spark.sessionState.functionRegistry.createOrReplaceTempFunction(name,
        children => ExternalUserDefinedFunction(Some(name), workerSpec, Array.emptyByteArray,
          dataType, children, udfDeterministic = true, udfNullable = true),
        "scala_udf")
      withUserDefinedFunction(name -> true)(f)
    } finally {
      previous match {
        case Some(value) => conf.setConfString(key, value)
        case None => conf.unsetConf(key)
      }
    }
  }

  /**
   * Asserts that `plan` evaluates an external UDF in an operator of its own and filters rows by
   * its result, that is, a filter with an external UDF still runs after the scan.
   */
  protected def assertFiltersByExternalUDF(plan: LogicalPlan): Unit = {
    val results = plan.collect { case e: ExecuteExternalUDF => e.resultAttr }
    assert(results.nonEmpty, s"No ExecuteExternalUDF in:\n$plan")
    assert(plan.exists {
      case Filter(condition, _) => condition.references.exists(results.contains)
      case _ => false
    }, s"No Filter over the result of an external UDF in:\n$plan")
  }
}
