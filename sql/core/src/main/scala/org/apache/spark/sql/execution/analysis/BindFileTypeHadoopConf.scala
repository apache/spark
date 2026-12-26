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
package org.apache.spark.sql.execution.analysis

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.expressions.ScalaUDF
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{LOAD_FILE_CONTENT, SCALA_UDF}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.util.SerializableConfiguration

/**
 * Gives the [[LoadFileContent]] expressions of a plan the Hadoop configuration of the session, in
 * a broadcast, so that a task reads a file with the file system settings and credentials of the
 * session, including the ones that are not Spark configuration. It gives it as well to the
 * [[ScalaUDF]]s whose arguments or result hold a FILE, for the I/O methods of the FileRefs that
 * they read and write. A scan of a file source also
 * applies the options of its read or table, such as an `fs.s3a.endpoint` given with
 * `DataFrameReader.option`, to the Hadoop configuration it reads with; the read of a FILE value
 * does not, also when the value comes from that scan. One broadcast serves the expressions of one
 * analysis run. A subquery or view that the analyzer analyzes on its
 * own gets its own, and so does each analysis of a plan, also one that only asks for the schema or
 * explains the plan. Expressions that already have a configuration keep it.
 *
 * A projection or filter over a local relation with a [[LoadFileContent]] or a Scala or Java UDF
 * whose arguments or result hold a FILE is evaluated by a job with that configuration, not on the
 * driver.
 *
 * It is a post-hoc resolution rule of the fixed-point analyzer and of the single-pass analyzer.
 */
case class BindFileTypeHadoopConf(session: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsAnyPattern(LOAD_FILE_CONTENT, SCALA_UDF)) {
      plan
    } else {
      lazy val hadoopConf: Broadcast[SerializableConfiguration] =
        session.sparkContext.broadcast(
          new SerializableConfiguration(session.sessionState.newHadoopConf()))
      plan.resolveExpressionsWithPruning(_.containsAnyPattern(LOAD_FILE_CONTENT, SCALA_UDF)) {
        case load: LoadFileContent if load.hadoopConf.isEmpty =>
          load.copy(hadoopConf = Some(hadoopConf))
        // Both analyzers resolve expressions before their post-hoc rules. Leave unresolved UDFs
        // alone so their children are not asked for a data type before the analyzer reports errors.
        case udf: ScalaUDF if udf.hadoopConf.isEmpty && udf.resolved && ScalaUDF.holdsFile(udf) =>
          udf.copy(hadoopConf = Some(hadoopConf))
      }
    }
  }
}
