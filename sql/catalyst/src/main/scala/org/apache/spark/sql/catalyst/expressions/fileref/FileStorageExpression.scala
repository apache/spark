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
package org.apache.spark.sql.catalyst.expressions.fileref

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.util.SerializableConfiguration

/**
 * An expression that reads or writes files with the session's Hadoop configuration. The analyzer
 * binds the configuration, see the rule `BindFileTypeHadoopConf`, and a task never evaluates the
 * expression without it.
 */
trait FileStorageExpression extends Expression {

  /** The Hadoop configuration of the session, or None when the analyzer has not bound it. */
  def hadoopConf: Option[Broadcast[SerializableConfiguration]]

  /** This expression with `conf` as its Hadoop configuration. */
  def withHadoopConf(conf: Broadcast[SerializableConfiguration]): Expression
}
