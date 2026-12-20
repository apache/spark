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

package org.apache.spark.shuffle

import org.apache.spark.SparkConf
import org.apache.spark.annotation.DeveloperApi
import org.apache.spark.storage.StorageUtils

/**
 * An external shuffle service endpoint.
 *
 * @param hostname host the shuffle service listens on
 * @param port port the shuffle service listens on
 */
@DeveloperApi
case class ShuffleServiceEndpoint(hostname: String, port: Int)

/**
 * Provides the shuffle service endpoint.
 *
 * Set the implementation with `spark.shuffle.service.endpointProvider.class`. It must have a
 * public no-argument constructor.
 */
@DeveloperApi
trait ShuffleServiceEndpointProvider {
  /**
   * Returns the shuffle service endpoint for the given executor
   */
  def getEndpoint(conf: SparkConf, executorHost: String): ShuffleServiceEndpoint
}

/**
 * Default implementation for the shuffle service endpoint provider.
 */
private[spark] class DefaultShuffleServiceEndpointProvider
  extends ShuffleServiceEndpointProvider {
  /**
   * Returns the shuffle service endpoint with same hostname as the executor
   */
  override def getEndpoint(conf: SparkConf, executorHost: String): ShuffleServiceEndpoint =
    ShuffleServiceEndpoint(executorHost, StorageUtils.externalShuffleServicePort(conf))
}
