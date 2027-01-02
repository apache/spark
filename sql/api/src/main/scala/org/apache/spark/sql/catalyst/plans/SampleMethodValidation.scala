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

package org.apache.spark.sql.catalyst.plans

/**
 * Acceptance list for the sample method of the DataFrame API, e.g.
 * `Dataset.sample(fraction, sampleMethod)`, shared by the classic and Spark Connect clients.
 */
private[sql] object SampleMethodValidation {

  /** The ANSI SQL `TABLESAMPLE BERNOULLI` sample method: row-level sampling. */
  val Bernoulli: String = "bernoulli"

  /** The ANSI SQL `TABLESAMPLE SYSTEM` sample method: block-level sampling. */
  val System: String = "system"

  /** Strings accepted as a sample method. Lower-cased before the membership check. */
  val SupportedSampleMethods: Seq[String] = Seq(Bernoulli, System)
}
