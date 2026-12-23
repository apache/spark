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
 * and the local variables and cursors declared in it so far. The cursor map is keyed by
 * normalized name, as in the interpreter.
 */
private[sql] case class SuppliedLocalScope(
    label: String,
    variables: Seq[(String, DataType)],
    cursors: Map[String, SuppliedCursor] = Map.empty)

/** A representative declaration; OPEN may use its text only if every path agrees on it. */
private[sql] case class SuppliedCursor(
    queryText: String,
    definite: Boolean = true,
    uniqueBody: Boolean = true) {
  def join(other: SuppliedCursor): SuppliedCursor =
    copy(definite = definite && other.definite,
      uniqueBody = uniqueBody && other.uniqueBody && queryText == other.queryText)
}

/**
 * A lexical registry of SQL script local scopes supplied by an analysis
 * caller that analyzes a script without executing it.
 *
 * Scopes are ordered outermost first. Lookup mirrors the SQL script
 * interpreter: an unqualified name binds to the innermost scope declaring it,
 * and `label.name` binds to the innermost scope with that label. Variables and
 * cursors are separate namespaces.
 */
private[sql] object SuppliedLocalScopeRegistry {

  final class Binding private[SuppliedLocalScopeRegistry](
      val scopes: Seq[SuppliedLocalScope],
      val variablesVisible: Boolean) {
    def runWith[A](f: => A): A = Active.bind(this).runWith(f)
  }

  private object Active extends LexicalThreadLocal[Binding] {
    def bind(binding: Binding): Handle = createHandle(Option.when(binding.scopes.nonEmpty)(binding))
  }

  def create(scopes: Seq[SuppliedLocalScope]): Binding = {
    // For case-insensitive lookup the interpreter uses Locale.ROOT lowercasing, not
    // equalsIgnoreCase (the two disagree on dotless i). The caller already normalizes cursor
    // keys when it records declarations.
    val normalized = if (scopes.isEmpty || SQLConf.get.caseSensitiveAnalysis) scopes else {
      def normalize[T](entries: Seq[(String, T)]): Seq[(String, T)] =
        entries.map { case (name, value) => name.toLowerCase(Locale.ROOT) -> value }
      scopes.map { scope =>
        scope.copy(label = scope.label.toLowerCase(Locale.ROOT),
          variables = normalize(scope.variables))
      }
    }
    new Binding(normalized, variablesVisible = true)
  }

  def inScript: Boolean = Active.get().isDefined

  /** The scopes visible to variable resolution and variable DDL. */
  def get(): Option[Seq[SuppliedLocalScope]] = Active.get().filter(_.variablesVisible).map(_.scopes)

  /** EXECUTE IMMEDIATE hides script variables and their labels, but still resolves cursors. */
  def withoutVariables[A](f: => A): A = Active.get() match {
    case Some(binding) if binding.variablesVisible =>
      new Binding(binding.scopes, variablesVisible = false).runWith(f)
    case _ => f
  }

  /** Look up a case-normalized name, as in the scripting variable manager. */
  def lookup(nameParts: Seq[String]): Option[VariableDefinition] = {
    val scopes = get().iterator.flatMap(lookupScopes(_, nameParts))
    scopes.flatMap { scope =>
      scope.variables.reverseIterator.collectFirst {
        case (name, dataType) if name == nameParts.last =>
          val ident = Identifier.of(Array(scope.label), name)
          VariableDefinition(ident, "NULL", Literal.create(null, dataType))
      }
    }.nextOption()
  }

  /** A conditional declaration can shadow an outer cursor on some, but not all, paths. */
  def lookupCursor(nameParts: Seq[String]): Option[SuppliedCursor] = {
    val scopes = Active.get().iterator.flatMap(binding => lookupScopes(binding.scopes, nameParts))
    val candidates = scopes.flatMap(_.cursors.get(nameParts.last))
    var possible: Option[SuppliedCursor] = None
    while (candidates.hasNext) {
      val candidate = candidates.next()
      val visible = possible.fold(candidate)(_.join(candidate))
      if (candidate.definite) {
        return Some(visible.copy(definite = true))
      }
      possible = Some(visible)
    }
    None
  }

  private def lookupScopes(
      scopes: Seq[SuppliedLocalScope],
      nameParts: Seq[String]): Iterator[SuppliedLocalScope] = nameParts match {
    case Seq(_) => scopes.reverseIterator
    case Seq(label, _) => scopes.reverseIterator.find(_.label == label).iterator
    case _ => Iterator.empty
  }
}
