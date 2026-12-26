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

package org.apache.spark.sql.catalyst

import java.time.Instant

import org.apache.spark.util.LexicalThreadLocal

/**
 * The first current-time expression evaluated while planning a statement fixes its instant.
 * The execution owns the handle. A view can be read by many statements, and a streaming plan
 * needs the timestamp recorded for each batch.
 */
private[sql] object QueryTime extends LexicalThreadLocal[() => Instant] {
  def create(clock: => Instant = Instant.now()): Handle = {
    lazy val instant = clock
    createHandle(Some(() => instant))
  }

  // Expressions can also be evaluated on their own, outside a query.
  def now(): Instant = get().fold(Instant.now())(_())
}
