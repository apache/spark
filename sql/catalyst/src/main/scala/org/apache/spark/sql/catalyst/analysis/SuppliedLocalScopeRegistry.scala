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

import org.apache.spark.sql.catalyst.catalog.VariableDefinition
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataType
import org.apache.spark.util.LexicalThreadLocal

/**
 * One lexical SQL script scope supplied by an analysis caller: the scope label
 * and the local variables declared in it so far, in declaration order.
 */
private[sql] case class SuppliedLocalScope(
    label: String,
    variables: Seq[(String, DataType)])

/**
 * A lexical registry of SQL script local scopes supplied by an analysis
 * caller that analyzes a script without executing it.
 *
 * Scopes are ordered outermost first. Lookup mirrors the SQL script
 * interpreter: an unqualified name binds to the innermost scope declaring it,
 * and `label.name` binds to the innermost scope with that label.
 */
private[sql] object SuppliedLocalScopeRegistry
  extends LexicalThreadLocal[Seq[SuppliedLocalScope]] {

  def create(scopes: Seq[SuppliedLocalScope]): Handle = {
    // The interpreter keys its variable maps by Locale.ROOT-lowercased strings, not by
    // equalsIgnoreCase (the two disagree, for example, on dotless i).
    val normalized = if (scopes.isEmpty || SQLConf.get.caseSensitiveAnalysis) scopes else {
      scopes.map { scope =>
        SuppliedLocalScope(scope.label.toLowerCase(Locale.ROOT), scope.variables.map {
          case (name, dataType) => name.toLowerCase(Locale.ROOT) -> dataType
        })
      }
    }
    createHandle(Option.when(normalized.nonEmpty)(normalized))
  }

  /** Look up a case-normalized name, as in the scripting variable manager. */
  def lookup(nameParts: Seq[String]): Option[VariableDefinition] = {
    get().flatMap { scopes =>
      def variableIn(scope: SuppliedLocalScope, name: String): Option[VariableDefinition] =
        scope.variables.reverseIterator.collectFirst {
          case (`name`, dataType) =>
            val ident = Identifier.of(Array(scope.label), name)
            VariableDefinition(ident, "NULL", Literal.create(null, dataType))
        }
      nameParts match {
        case Seq(name) =>
          scopes.reverseIterator.flatMap(variableIn(_, name)).nextOption()
        case Seq(label, name) =>
          scopes.reverseIterator.find(_.label == label).flatMap(variableIn(_, name))
        case _ => None
      }
    }
  }
}
