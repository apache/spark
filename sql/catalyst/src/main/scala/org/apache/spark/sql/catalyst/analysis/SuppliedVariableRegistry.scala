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

import java.util.Locale

import org.apache.spark.sql.connector.catalog.CatalogManager.{
  SESSION_NAMESPACE,
  SYSTEM_CATALOG_NAME
}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataType
import org.apache.spark.util.LexicalThreadLocal

/**
 * A lexical registry of types for variables supplied by an analysis caller.
 *
 * Session-shaped names are stored as `system.session.<name>`. Other names
 * (SQL script locals, SQL function parameters) keep the supplied identity.
 */
private[sql] object SuppliedVariableRegistry
  extends LexicalThreadLocal[Seq[(Seq[String], DataType)]] {

  def create(variables: Seq[(Seq[String], DataType)]): Handle = {
    val entries = variables.map { case (nameParts, dataType) =>
      canonicalize(nameParts) -> dataType
    }
    if (entries.isEmpty) createHandle(None) else createHandle(Some(entries))
  }

  /**
   * The type of the supplied variable named `nameParts`. The arguments are by-name, so the name
   * and the resolver are built only when a registry is installed. Outside parse_sql ANALYZE none
   * is, so a lookup is one thread-local read.
   */
  def lookup(
      nameParts: => Seq[String],
      resolver: => ((String, String) => Boolean)): Option[DataType] = {
    get().flatMap { variables =>
      val name = nameParts
      variables.collectFirst {
        case (provided, dataType) if sameIdentity(provided, name, resolver) => dataType
      }
    }
  }

  /**
   * Session variables have three-part canonical identities. Their keys match by exact equality
   * after normalization, as in TempVariableManager. Supplied locals retain SQL name matching.
   */
  def sameIdentity(
      left: Seq[String],
      right: Seq[String],
      resolver: => ((String, String) => Boolean)): Boolean = {
    if (left.length == 3) left == right else SuppliedNames.sameName(left, right, resolver)
  }

  /**
   * Runs `f` with only the session-shaped entries visible. Supplied script locals and function
   * parameters are hidden, as they are for EXECUTE IMMEDIATE payloads.
   */
  def withoutLocals[A](f: => A): A = {
    val sessionOnly = get().map(_.filter { case (name, _) => isSessionName(name) })
    createHandle(sessionOnly.filter(_.nonEmpty)).runWith(f)
  }

  def isSessionName(nameParts: Seq[String]): Boolean = nameParts.length == 1 || {
    if (nameParts.length == 2) {
      nameParts.head.equalsIgnoreCase(SESSION_NAMESPACE)
    } else if (nameParts.length == 3) {
      nameParts(0).equalsIgnoreCase(SYSTEM_CATALOG_NAME) &&
        nameParts(1).equalsIgnoreCase(SESSION_NAMESPACE)
    } else {
      false
    }
  }

  def variableNameKey(name: String): String =
    if (SQLConf.get.caseSensitiveAnalysis) name else name.toLowerCase(Locale.ROOT)

  def sessionIdentity(name: String): Seq[String] =
    SuppliedNames.sessionIdentity(variableNameKey(name))

  /** The identity a supplied name is stored and matched under. */
  def canonicalize(nameParts: Seq[String]): Seq[String] = {
    if (isSessionName(nameParts)) {
      sessionIdentity(nameParts.last)
    } else {
      nameParts
    }
  }
}
