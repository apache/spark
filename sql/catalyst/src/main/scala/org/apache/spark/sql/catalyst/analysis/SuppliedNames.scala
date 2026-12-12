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

package org.apache.spark.sql.catalyst.analysis

import org.apache.spark.sql.connector.catalog.CatalogManager.{
  SESSION_NAMESPACE,
  SYSTEM_CATALOG_NAME
}

/**
 * Name matching shared by the registries of caller-supplied objects and by the parse_sql
 * ANALYZE scope, so that variables, relations and the scope agree on what a supplied name means.
 */
private[sql] object SuppliedNames {

  /** The identity of a session-shaped name `name`: `system.session.<name>`. */
  def sessionIdentity(name: String): Seq[String] = {
    Seq(SYSTEM_CATALOG_NAME, SESSION_NAMESPACE, name)
  }

  /** Whether `left` and `right` name the same object, part by part under `resolver`. */
  def sameName(
      left: Seq[String],
      right: Seq[String],
      resolver: (String, String) => Boolean): Boolean = {
    left.length == right.length && left.zip(right).forall {
      case (a, b) => resolver(a, b)
    }
  }

  /** The value of the first entry whose name is `name` under `resolver`, if any. */
  def find[T](
      entries: Seq[(Seq[String], T)],
      name: Seq[String],
      resolver: (String, String) => Boolean): Option[T] = {
    entries.collectFirst {
      case (provided, value) if sameName(provided, name, resolver) => value
    }
  }
}
