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

import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.util.QuotingUtils

/**
 * Builds the catalog name that a `SET CATALOG` command evaluates when it runs. The command parses
 * the evaluated string as a multipart identifier, so names are wrapped in backticks:
 *
 * {{{ SET CATALOG foo }}}
 *
 * =>
 *
 * {{{ SetCatalogCommand(Literal("`foo`")) }}}
 */
private[sql] object SetCatalogCommandResolution {

  /**
   * Replaces an unresolved name with its quoted string literal. Any other expression is returned
   * unchanged and evaluated when the command runs.
   */
  def resolveCatalogNameExpression(expr: Expression): Expression = expr match {
    case UnresolvedAttribute(nameParts) =>
      // Convert `SET CATALOG foo` into Literal("`foo`").
      // Wrap each identifier part with backticks to handle
      // special characters.
      Literal(QuotingUtils.quoteNameParts(nameParts))

    case other =>
      // Other expressions (identifier(), CAST, CONCAT, etc.) are resolved
      // by earlier analysis rules and will be evaluated at runtime.
      other
  }
}
