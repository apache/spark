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
 * The type of the checkpoints of an algorithm: local or reliable. The setter takes precedence over
 * the "spark.graph.checkpointMode" configuration of the session of the graph.
 *
 * Local checkpoints are faster and do not need the checkpoint directory of the `SparkContext`,
 * but they are less reliable: the checkpointed data is lost together with the executors that
 * store it, for example on executor failure or preemption, and the job fails.
 */
private[graph] trait WithLocalCheckpoints {

  private var useLocalCheckpoints: Option[Boolean] = None

  /** The session of the processed graph, to read the configuration from. */
  protected def sparkSession: SparkSession

  /**
   * Sets whether to use local checkpoints instead of reliable checkpoints (default: true if the
   * "spark.graph.checkpointMode" configuration is LOCAL). Local checkpoints are faster but do not
   * survive the loss of executors.
   *
   * @param value
   *   true for local checkpoints, false for reliable checkpoints
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setUseLocalCheckpoints(value: Boolean): this.type = {
    useLocalCheckpoints = Some(value)
    this
  }

  /**
   * Gets whether local checkpoints are used instead of reliable checkpoints.
   *
   * @return
   *   the value set with `setUseLocalCheckpoints`, or the default from the configuration if it is
   *   not set
   *
   * @since 4.5.0
   */
  def getUseLocalCheckpoints: Boolean = useLocalCheckpoints.getOrElse(
    GraphConf.checkpointMode(sparkSession) == GraphConf.CheckpointMode.LOCAL)
}
