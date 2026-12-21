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

import org.apache.spark.sql.catalyst.{SQLConfHelper, SqlScriptingContextManager}
import org.apache.spark.sql.catalyst.catalog.{TempVariableManager, VariableDefinition}
import org.apache.spark.sql.catalyst.expressions.{
  Expression,
  ExtractValue,
  Literal,
  VariableReference
}
import org.apache.spark.sql.catalyst.parser.SqlScriptingLabelContext.isForbiddenLabelOrForVariableName
import org.apache.spark.sql.connector.catalog.{
  CatalogManager,
  Identifier
}
import org.apache.spark.sql.errors.QueryCompilationErrors

class VariableResolution(
    tempVariableManager: TempVariableManager,
    catalogManager: CatalogManager)
    extends SQLConfHelper {

  /**
   * Unqualified session variables resolve only when SYSTEM.SESSION is on the SQL path
   * (PATH enabled and explicitly set).
   */
  private def allowUnqualifiedSessionTempVariableLookup(nameParts: Seq[String]): Boolean = {
    nameParts.length != 1 || catalogManager.isSystemSessionOnPath
  }

  /**
   * Search-path entries to report in `UNRESOLVED_VARIABLE` for DML lookups (`SET VAR`,
   * `FETCH ... INTO`). The full SQL path is reported regardless of how the name was
   * qualified, matching the convention used by `TABLE_OR_VIEW_NOT_FOUND` and
   * `UNRESOLVED_ROUTINE`. Keeping the rendering qualification-independent also avoids
   * re-shaping the error if Spark ever grows struct-field assignment, where 2-part forms
   * become genuinely ambiguous.
   *
   * DDL paths (`DECLARE` / `DROP` name validation in
   * [[org.apache.spark.sql.catalyst.analysis.ResolveCatalogs]]) do not consult the SQL path
   * and report `[system.session]` directly at their throw site.
   */
  def searchPathEntriesForError: Seq[Seq[String]] = {
    catalogManager.resolutionPathEntriesForAnalysis(
      AnalysisContext.get.resolutionPathEntries,
      AnalysisContext.get.catalogAndNamespace)
  }

  /**
   * Resolves a `multipartName` to an [[Expression]] tree, supporting nested field access.
   *
   * This method implements a longest-match strategy similar to column resolution,
   * preferring fully qualified variable names to avoid naming conflicts. It supports
   * accessing nested fields within variables through dot notation.
   *
   * The resolution process works as follows:
   * 1. Attempts to resolve the full name as a variable
   * 2. If unsuccessful, treats the rightmost parts as nested field access
   * 3. Continues until a variable is found or all combinations are exhausted
   * 4. Wraps the result in ExtractValue expressions for nested field access
   *
   * @param nameParts The sequence of name parts representing the variable identifier
   *   (e.g., ["catalog", "schema", "variable", "field1", "field2"])
   * @param resolvingView Whether this resolution is happening within a view context.
   *   When true, only variables explicitly referred to in the view definition are accessible.
   * @param referredTempVariableNames When resolving within a view, this contains the list of
   *   variable names that the view explicitly references and should have access to.
   * @param referredLocalVariableNames When resolving within a view, the names among
   *   `referredTempVariableNames` that referred to local variables of a SQL script when the view
   *   was created. The other names refer to session variables only.
   * @param optionalNamePartIndices The indices of the optional name parts of `nameParts`. A
   *   missing nested field whose name part is optional resolves to a static NULL. A name with
   *   an optional part resolves to no variable in the body of a persistent SQL function, see
   *   `AnalysisContext.isPersistentSQLFunctionBody`.
   *
   * @return Some(Expression) if a variable is successfully resolved, potentially wrapped in
   *   [[ExtractValue]] expressions for nested field access. None if no variable can be resolved
   *   from the given name parts.
   */
  def resolveMultipartName(
      nameParts: Seq[String],
      resolvingView: Boolean,
      referredTempVariableNames: Seq[Seq[String]],
      referredLocalVariableNames: Seq[Seq[String]] = Seq.empty,
      optionalNamePartIndices: Set[Int] = Set.empty): Option[Expression] = {
    val canResolveToVariable =
      optionalNamePartIndices.isEmpty || !AnalysisContext.get.isPersistentSQLFunctionBody
    var resolvedVariable: Option[Expression] = None
    // We only support temp variables for now, so the variable name can at most have 3 parts.
    var numInnerFields: Int = math.max(0, nameParts.length - 3)
    // Follow the column resolution and prefer the longest match. This makes sure that users
    // can always use fully qualified variable name to avoid name conflicts.
    while (canResolveToVariable && resolvedVariable.isEmpty &&
        numInnerFields < nameParts.length) {
      resolvedVariable = resolveVariable(
        nameParts = nameParts.dropRight(numInnerFields),
        resolvingView = resolvingView,
        referredTempVariableNames = referredTempVariableNames,
        referredLocalVariableNames = referredLocalVariableNames
      )

      if (resolvedVariable.isEmpty) {
        numInnerFields += 1
      }
    }

    resolvedVariable.map { variable =>
      if (numInnerFields != 0) {
        val nestedFields = nameParts.takeRight(numInnerFields)
        if (optionalNamePartIndices.nonEmpty) {
          val extracted = OptionalReferences.extractNestedFields(
            base = variable,
            nestedFields = nestedFields,
            firstNestedFieldIndex = nameParts.length - numInnerFields,
            optionalNamePartIndices = optionalNamePartIndices,
            resolver = conf.resolver,
            voidBaseIsNull = false)
          // The NULL of a missing optional field no longer mentions the variable, which a view or
          // a SQL function that is being created still depends on, like a variable that an
          // IDENTIFIER clause reads.
          variable match {
            case reference: VariableReference if OptionalReferences.isNullReference(extracted) =>
              AnalysisContext.get.referredTempVariableNamesUnderIdentifier +=
                reference.originalNameParts
            case _ =>
          }
          extracted
        } else {
          nestedFields.foldLeft(variable: Expression) { (e, name) =>
            ExtractValue(e, Literal(name), conf.resolver)
          }
        }
      } else {
        variable
      }
    }
  }

  /**
   * Look up variable by nameParts.
   * If in SQL Script, first check local variables.
   * If not found fall back to session variables.
   * @param nameParts NameParts of the variable.
   * @return Reference to the variable.
   */
  def lookupVariable(nameParts: Seq[String]): Option[VariableReference] = {
    val namePartsCaseAdjusted = normalizeNameParts(nameParts)

    lookupScriptLocal(nameParts, namePartsCaseAdjusted)
      .orElse(lookupSuppliedLocal(nameParts, namePartsCaseAdjusted))
      .orElse(lookupUnqualifiedSuppliedLocal(nameParts, namePartsCaseAdjusted))
      .orElse(lookupSession(nameParts, namePartsCaseAdjusted))
  }

  // If variable name is qualified with session.<varName> treat it as a session variable.
  private def maybeScriptLocalName(nameParts: Seq[String]): Boolean =
    !(nameParts.length > 2 ||
      (nameParts.length == 2 && isForbiddenLabelOrForVariableName(nameParts.head)))

  private def lookupScriptLocal(
      nameParts: Seq[String],
      namePartsCaseAdjusted: Seq[String]): Option[VariableReference] = {
    val manager = SqlScriptingContextManager.get().flatMap(_.getVariableManager)
    if (manager.isEmpty && SuppliedLocalScopeRegistry.get().isEmpty) return None
    if (!maybeScriptLocalName(nameParts)) return None

    manager.flatMap(_.get(namePartsCaseAdjusted))
      .orElse(SuppliedLocalScopeRegistry.lookup(namePartsCaseAdjusted))
      .map { varDef =>
        VariableReference(
          nameParts,
          FakeLocalCatalog,
          Identifier.of(Array(varDef.identifier.namespace().last), namePartsCaseAdjusted.last),
          varDef
        )
      }
  }

  private def lookupSuppliedLocal(
      nameParts: Seq[String],
      namePartsCaseAdjusted: Seq[String]): Option[VariableReference] = {
    if (SuppliedVariableRegistry.isSessionName(nameParts)) {
      None
    } else {
      SuppliedVariableRegistry.lookup(nameParts, conf.resolver).map { dataType =>
        // A name that is not a session name is qualified, as in proc.p.
        val ident = Identifier.of(
          Array(namePartsCaseAdjusted.dropRight(1).last), namePartsCaseAdjusted.last)
        VariableReference(
          nameParts,
          FakeLocalCatalog,
          ident,
          VariableDefinition(ident, "NULL", Literal.create(null, dataType)))
      }
    }
  }

  /**
   * A one-part name that is no script local names a supplied local `proc.p` by its last part, as
   * a procedure or script body refers to its own locals. Two supplied locals with that last part
   * are ambiguous. Session variables are looked up after this, so a supplied local shadows them.
   */
  private def lookupUnqualifiedSuppliedLocal(
      nameParts: Seq[String],
      namePartsCaseAdjusted: Seq[String]): Option[VariableReference] = {
    if (nameParts.length != 1) {
      None
    } else {
      SuppliedVariableRegistry.get().flatMap { variables =>
        val locals = variables.collect {
          case (name, dataType)
              if name.length == 2 && !SuppliedVariableRegistry.isSessionName(name) &&
                conf.resolver(name.last, nameParts.head) =>
            name -> dataType
        }
        locals match {
          case Seq() => None
          case Seq((name, dataType)) =>
            val qualified = normalizeNameParts(name)
            val ident = Identifier.of(Array(qualified.head), qualified.last)
            Some(VariableReference(
              nameParts,
              FakeLocalCatalog,
              ident,
              VariableDefinition(ident, "NULL", Literal.create(null, dataType))))
          case _ =>
            throw QueryCompilationErrors.ambiguousSuppliedLocalError(
              nameParts, locals.map { case (name, _) => name })
        }
      }
    }
  }

  private def lookupSession(
      nameParts: Seq[String],
      namePartsCaseAdjusted: Seq[String]): Option[VariableReference] = {
    if (!(SuppliedVariableRegistry.isSessionName(nameParts) &&
        allowUnqualifiedSessionTempVariableLookup(nameParts))) {
      None
    } else {
      // The identifier is built only for a hit. The supplied lookup reads the registry first.
      def sessionIdent: Identifier =
        Identifier.of(Array(CatalogManager.SESSION_NAMESPACE), namePartsCaseAdjusted.last)
      val supplied = SuppliedVariableRegistry.lookup(
        SuppliedVariableRegistry.sessionIdentity(namePartsCaseAdjusted.last),
        conf.resolver).map { dataType =>
        VariableReference(
          nameParts,
          FakeSystemCatalog,
          sessionIdent,
          VariableDefinition(sessionIdent, "NULL", Literal.create(null, dataType)))
      }
      supplied.orElse {
        tempVariableManager.get(namePartsCaseAdjusted).map { varDef =>
          VariableReference(nameParts, FakeSystemCatalog, sessionIdent, varDef)
        }
      }
    }
  }

  private def resolveVariable(
      nameParts: Seq[String],
      resolvingView: Boolean,
      referredTempVariableNames: Seq[Seq[String]],
      referredLocalVariableNames: Seq[Seq[String]]): Option[Expression] = {
    if (resolvingView) {
      if (!referredTempVariableNames.contains(nameParts)) {
        None
      } else if (referredLocalVariableNames.contains(nameParts)) {
        // The view was created in a SQL script over a local variable of the script.
        lookupVariable(nameParts = nameParts)
      } else {
        // The view was created over a session variable. A local variable of the same name in
        // the SQL script that uses the view must not be read in its place.
        lookupSession(nameParts, normalizeNameParts(nameParts))
      }
    } else {
      lookupVariable(nameParts = nameParts)
    }
  }

  /**
   * Returns true if a variable that [[lookupVariable]] resolves can have the qualifier
   * `qualifier`: `session` or `system.session` for a session variable, or, if
   * `includeScopeLabels`, the label of an active SQL scripting scope for the variables of the
   * scope, i.e. of a compound statement or a FOR statement.
   */
  def isVariableQualifier(qualifier: Seq[String], includeScopeLabels: Boolean): Boolean = {
    lazy val label = normalizeNameParts(qualifier).head
    isSessionVariableQualifier(qualifier) ||
    includeScopeLabels && qualifier.length == 1 &&
    !isForbiddenLabelOrForVariableName(qualifier.head) &&
    (SqlScriptingContextManager.get().flatMap(_.getVariableManager).exists(_.isScopeLabel(label)) ||
      SuppliedLocalScopeRegistry.get().exists(_.exists(_.label == label)))
  }

  // Variable names and scope labels are case insensitive unless the analysis is case sensitive.
  private def normalizeNameParts(nameParts: Seq[String]): Seq[String] = {
    if (conf.caseSensitiveAnalysis) {
      nameParts
    } else {
      nameParts.map(_.toLowerCase(Locale.ROOT))
    }
  }

  private def isSessionVariableQualifier(qualifier: Seq[String]): Boolean = qualifier match {
    case Seq(namespace) =>
      namespace.equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE)
    case Seq(catalog, namespace) =>
      catalog.equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME) &&
      namespace.equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE)
    case _ =>
      false
  }

}
