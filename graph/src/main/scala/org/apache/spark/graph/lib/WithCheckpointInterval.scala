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

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.graph.GraphConf

/**
 * The checkpoint interval of an iterative algorithm. The setter takes precedence over the
 * "spark.graph.checkpointInterval" configuration of the session of the graph.
 */
private[graph] trait WithCheckpointInterval {

  private var checkpointInterval: Option[Int] = None

  /** The session of the processed graph, to read the configuration from. */
  protected def sparkSession: SparkSession

  /**
   * Sets the checkpoint interval in iterations (default: the "spark.graph.checkpointInterval"
   * configuration). Checkpoints cut the lineage of the iterative state: they are not free, but a
   * growing lineage makes every iteration slower. A non-positive value disables checkpoints.
   *
   * @param value
   *   the number of iterations between checkpoints
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setCheckpointInterval(value: Int): this.type = {
    checkpointInterval = Some(value)
    this
  }

  /**
   * Gets the checkpoint interval in iterations.
   *
   * @return
   *   the interval set with `setCheckpointInterval`, or the default from the configuration if it
   *   is not set
   *
   * @since 4.5.0
   */
  def getCheckpointInterval: Int =
    checkpointInterval.getOrElse(GraphConf.checkpointInterval(sparkSession))
}
