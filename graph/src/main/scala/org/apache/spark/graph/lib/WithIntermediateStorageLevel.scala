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
import org.apache.spark.storage.StorageLevel

/**
 * The storage level of the data that an algorithm persists. The setter takes precedence over the
 * "spark.graph.storageLevel" configuration of the session of the graph.
 */
private[graph] trait WithIntermediateStorageLevel {

  private var intermediateStorageLevel: Option[StorageLevel] = None

  /** The session of the processed graph, to read the configuration from. */
  protected def sparkSession: SparkSession

  /**
   * Sets the storage level for intermediate datasets that require multiple passes (default: the
   * "spark.graph.storageLevel" configuration or, if it is not set, the
   * "spark.sql.defaultCacheStorageLevel" configuration).
   *
   * @param value
   *   the storage level
   * @return
   *   this instance, for chaining
   *
   * @since 4.5.0
   */
  def setIntermediateStorageLevel(value: StorageLevel): this.type = {
    intermediateStorageLevel = Some(value)
    this
  }

  /**
   * Gets the storage level for intermediate datasets that require multiple passes.
   *
   * @return
   *   the storage level set with `setIntermediateStorageLevel`, or the default from the
   *   configuration if it is not set
   *
   * @since 4.5.0
   */
  def getIntermediateStorageLevel: StorageLevel =
    intermediateStorageLevel.getOrElse(GraphConf.storageLevel(sparkSession))
}
