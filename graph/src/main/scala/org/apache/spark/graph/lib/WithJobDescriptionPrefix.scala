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

package org.apache.spark.graph.lib

import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession

/**
 * The prefix of the Spark job descriptions of an iterative algorithm. The descriptions are shown
 * in the Jobs and Stages pages of the Spark UI, so the progress of a long run is visible without
 * reading the driver logs. A description is "<prefix>: <phase>", for example
 * "AggregateNeighbors: iteration 2 / 5".
 */
private[graph] trait WithJobDescriptionPrefix {

  private var jobDescriptionPrefix: Option[String] = None

  /** The session of the processed graph, to set the job descriptions in. */
  protected def sparkSession: SparkSession

  /** The prefix when no prefix is set, usually the algorithm name. */
  protected def defaultJobDescriptionPrefix: String

  /**
   * Sets the prefix of the Spark job descriptions of this algorithm (default: the algorithm
   * name). Distinct prefixes tell apart concurrent runs in the same Spark application.
   *
   * @param value
   *   the prefix
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setJobDescriptionPrefix(value: String): this.type = {
    jobDescriptionPrefix = Some(value)
    this
  }

  /**
   * Gets the prefix of the Spark job descriptions of this algorithm.
   *
   * @return
   *   the prefix set with `setJobDescriptionPrefix`, or the algorithm name if it is not set
   *
   * @since 4.5.0
   */
  def getJobDescriptionPrefix: String = jobDescriptionPrefix.getOrElse(defaultJobDescriptionPrefix)

  /** Sets the description of the next jobs of the current thread to "<prefix>: <phase>". */
  private[graph] def setJobDescription(phase: String): Unit =
    sparkSession.sparkContext.setJobDescription(s"$getJobDescriptionPrefix: $phase")

  /**
   * Runs `body`, then restores the job description that the caller had set, also when `body`
   * throws. The description is a thread-local property, so without this the descriptions of the
   * algorithm would be shown for the later jobs of the caller.
   */
  private[graph] def withRestoredJobDescription[T](body: => T): T = {
    val sc = sparkSession.sparkContext
    val previous = sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION)
    try {
      body
    } finally {
      sc.setLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION, previous)
    }
  }
}
