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

import java.util.concurrent.atomic.AtomicBoolean

import scala.util.control.NonFatal

import org.apache.spark.SparkThrowable
import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{FunctionIdentifier, SQLConfHelper}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.catalog.SessionCatalog
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.{
  CatalogManager,
  CatalogNotFoundException,
  CatalogPlugin,
  CatalogV2Util,
  Identifier,
  LookupCatalog,
  ProcedureCatalog
}

/**
 * Represents the type/location of a function.
 */
sealed trait FunctionType
object FunctionType {
  /** Function is a built-in or temporary function in the session registry. */
  case object Local extends FunctionType
  /** Function is a persistent function in the external catalog. */
  case object Persistent extends FunctionType
  /** Function exists only as a table function (cannot be used in scalar context). */
  case object TableOnly extends FunctionType
  /** Function does not exist anywhere. */
  case object NotFound extends FunctionType
}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.errors.{DataTypeErrorsBase, QueryCompilationErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.V1Function
import org.apache.spark.sql.types._
import org.apache.spark.util.ArrayImplicits._

class FunctionResolution(
    override val catalogManager: CatalogManager,
    relationResolution: RelationResolution)
    extends DataTypeErrorsBase with LookupCatalog with SQLConfHelper with Logging {
  private val v1SessionCatalog = catalogManager.v1SessionCatalog

  private val trimWarningEnabled = new AtomicBoolean(true)

  /** True if nameParts is 3-part and the first part is the system catalog name. */
  private def isSystemCatalogQualified(nameParts: Seq[String]): Boolean =
    nameParts.length == 3 &&
      nameParts.head.equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME)

  /**
   * Produces the ordered list of candidate names for resolution. Expansion happens in two cases:
   *
   * 1. Single-part names: expanded via [[CatalogManager.sqlResolutionPathEntries]] (same list as
   *    relation resolution), where each path entry is fully qualified so appending the name
   *    produces fully qualified candidates.
   * 2. `builtin.name` or `session.name`: prepending `system` creates a fully qualified
   *    system catalog candidate. The original 2-part name is also kept as a persistent
   *    catalog candidate (qualified downstream). Order is controlled by
   *    the `persistentCatalogFirst` config.
   *
   * All other multi-part names are returned as-is for downstream resolution.
   *
   * When [[AnalysisContext.resolutionPathEntries]] is set (view or SQL function / table function
   * body with a pinned path, with [[SQLConf.PATH_ENABLED]] true), that frozen list is used
   * directly, matching [[RelationResolution.relationResolutionEntries]] so routine order stays
   * aligned with relation order.
   */
  private[analysis] def sqlResolutionPathEntriesForAnalysis: Seq[Seq[String]] = {
    // Per-analysis-pass memo (SPARK-57758): computing the path (reading the live [[CatalogManager]]
    // and several confs, then allocating `Seq`s) used to run once per [[UnresolvedFunction]], and
    // under Spark Connect once per node on every re-analysis of the growing plan. The path is
    // stable within a pass (`SET PATH` / `USE` / conf changes happen between passes, each under a
    // fresh [[AnalysisContext]]), so it is memoized on the current context, which shares the pass's
    // lifetime. See [[AnalysisContext.memoizedResolutionPath]] for why this needs no identity key.
    val context = AnalysisContext.get
    context.memoizedResolutionPath {
      catalogManager.resolutionPathEntriesForAnalysis(
        context.resolutionPathEntries, context.catalogAndNamespace)
    }
  }

  /**
   * True when `system.builtin` is the first entry of the effective resolution path. In that case a
   * single-part name that resolves to a built-in cannot be shadowed by any earlier entry -- neither
   * a `system.session` entry (a temporary/session function) nor a catalog/schema entry placed
   * before `system.builtin` by a custom `SET PATH` -- so the built-in fast-path in
   * [[resolveFunction]] / [[resolveTableFunction]] cannot change resolution precedence. A miss
   * still falls through to the full candidate loop, so non-built-in names are unaffected.
   *
   * The default `spark.sql.functionResolution.sessionOrder` modes `second` and `last` put
   * `system.builtin` first; only `first` puts `system.session` before it, where the fast-path is
   * correctly disabled. Only a custom `SET PATH` can place another entry before `system.builtin`.
   *
   * Reads the per-pass memoized path ([[sqlResolutionPathEntriesForAnalysis]]), so the check is
   * O(1) per [[UnresolvedFunction]].
   */
  private def builtinFastPathSafe: Boolean =
    CatalogManager.isBuiltinFirstOnPath(sqlResolutionPathEntriesForAnalysis)

  private def resolutionCandidates(nameParts: Seq[String]): Seq[Seq[String]] = {
    if (nameParts.size == 1) {
      // Built lazily so an early-returning consumer (built-in hit, routed direct-star owner walk)
      // skips concatenating the unused PATH suffix; consumers walk candidates in order.
      sqlResolutionPathEntriesForAnalysis.to(LazyList).map(_ ++ nameParts)
    } else if (nameParts.size == 2 &&
        FunctionResolution.sessionNamespaceKind(nameParts).isDefined) {
      val systemCandidate = CatalogManager.SYSTEM_CATALOG_NAME +: nameParts
      if (conf.prioritizeSystemCatalog) {
        Seq(systemCandidate, nameParts)
      } else {
        Seq(nameParts, systemCandidate)
      }
    } else {
      Seq(nameParts)
    }
  }

  private def deferDisabledObjectBuiltin(nameParts: Seq[String]): Boolean = {
    nameParts.size == 1 && nameParts.head.equalsIgnoreCase("object") &&
      !conf.objectTypeEnabled && v1SessionCatalog.isStockBuiltinFunction(nameParts.head)
  }

  // A disabled constructor must not hide routines that existed before the builtin was added.
  private def scalarResolutionCandidates(nameParts: Seq[String]): Seq[Seq[String]] = {
    val candidates = resolutionCandidates(nameParts)
    if (deferDisabledObjectBuiltin(nameParts)) {
      candidates.filterNot(isSystemBuiltinCandidate) ++ candidates.filter(isSystemBuiltinCandidate)
    } else {
      candidates
    }
  }

  private def disabledObjectOwner(nameParts: Seq[String]): Option[Seq[String]] =
    scalarResolutionCandidates(nameParts)
      .find(functionCandidateIdentity(_, tableFunction = false).isDefined)

  private def resolveFunctionCandidate(
      nameParts: Seq[String],
      unresolvedFunc: UnresolvedFunction): Option[Expression] = {
    // NOTE: the `system.builtin.<name>` case here is the same registry lookup the built-in
    // fast-path in `resolveFunction` performs directly (both go through
    // `identifierFromSystemNameParts` / `builtinFunctionIdentifier` ->
    // `resolveScalarFunctionByIdentifier`). The two must stay equivalent; a change to built-in
    // scalar resolution has to touch both. `resolveTableFunctionCandidate` / `resolveTableFunction`
    // mirror this for table functions.
    if (isSystemCatalogQualified(nameParts)) {
      v1SessionCatalog.identifierFromSystemNameParts(nameParts).flatMap { ident =>
        val expr = v1SessionCatalog.resolveScalarFunctionByIdentifier(
          ident, unresolvedFunc.arguments)
        if (expr.isEmpty) {
          if (v1SessionCatalog.lookupFunctionInfoByIdentifier(
              ident, tableFunction = true).isDefined) {
            throw QueryCompilationErrors.notAScalarFunctionError(ident.funcName, unresolvedFunc)
          }
        }
        expr.map(e => validateFunction(e, unresolvedFunc.arguments.length, unresolvedFunc))
      }
    } else {
      try {
        val CatalogAndIdentifier(catalog, ident) =
          relationResolution.expandIdentifier(nameParts)
        val loaded = catalog.asFunctionCatalog.loadFunction(ident)
        Some(loaded match {
          case v1Func: V1Function =>
            val func = v1Func.invoke(unresolvedFunc.arguments)
            validateFunction(func, unresolvedFunc.arguments.length, unresolvedFunc)
          case unboundV2Func =>
            resolveV2Function(unboundV2Func, unresolvedFunc.arguments, unresolvedFunc)
        })
      } catch {
        case _: NoSuchFunctionException |
             _: NoSuchNamespaceException |
             _: CatalogNotFoundException =>
          None
        case e: AnalysisException if e.getCondition == "FORBIDDEN_OPERATION" =>
          None
        case e: AnalysisException =>
          throw e
      }
    }
  }

  def resolveFunction(unresolvedFunc: UnresolvedFunction): Expression = {
    withPosition(unresolvedFunc) {
      // Preprocessing already bound this call's owner (a shadow of a routed SQL/JSON built-in) and
      // expanded its star. Resolve only that candidate so a shadow dropped since then fails here
      // instead of falling through the PATH to the stock built-in.
      unresolvedFunc.boundOwner match {
        case Some(candidate) =>
          return resolveFunctionCandidate(candidate, unresolvedFunc).getOrElse {
            throw QueryCompilationErrors.unresolvedRoutineError(
              unresolvedFunc.nameParts,
              sqlResolutionPathEntriesForAnalysis.map(toSQLId),
              unresolvedFunc.origin)
          }
        case None =>
      }

      // Internal functions resolve via the internal registry when the parser marks them as
      // internal; they are not resolved via the search path.
      if (unresolvedFunc.isInternal && unresolvedFunc.nameParts.size == 1) {
        try {
          val func = FunctionRegistry.internal.lookupFunction(
            FunctionIdentifier(unresolvedFunc.nameParts.head), unresolvedFunc.arguments)
          return validateFunction(func, unresolvedFunc.arguments.length, unresolvedFunc)
        } catch {
          case _: NoSuchFunctionException =>
            // Ignore and try standard resolution.
          case e: AnalysisException if e.getCondition == "UNRESOLVED_ROUTINE" =>
            // The internal registry throws AnalysisException when the function is not found;
            // fall through to standard resolution.
        }
      }

      // Fast-path (SPARK-57758): an unqualified, non-internal name that resolves to a built-in
      // is by far the common case. When `system.builtin` is the first entry of the effective path,
      // a built-in hit cannot be shadowed by any earlier entry (a session/temporary function, or a
      // catalog/schema placed before `system.builtin` via `SET PATH`), so it can be resolved with a
      // single registry lookup instead of building and iterating the candidate search path. A miss
      // falls through to the full candidate resolution below. This lookup is equivalent to the
      // `system.builtin.<name>` branch of `resolveFunctionCandidate`; keep the two in sync.
      if (unresolvedFunc.nameParts.size == 1 && !unresolvedFunc.isInternal &&
          builtinFastPathSafe && !deferDisabledObjectBuiltin(unresolvedFunc.nameParts)) {
        val builtin = v1SessionCatalog.resolveScalarFunctionByIdentifier(
          FunctionRegistry.builtinFunctionIdentifier(unresolvedFunc.nameParts.head),
          unresolvedFunc.arguments)
        if (builtin.isDefined) {
          return validateFunction(builtin.get, unresolvedFunc.arguments.length, unresolvedFunc)
        }
      }

      val candidates = scalarResolutionCandidates(unresolvedFunc.nameParts)
      for (nameParts <- candidates) {
        resolveFunctionCandidate(nameParts, unresolvedFunc) match {
          case Some(expr) => return expr
          case None =>
        }
      }
      throw QueryCompilationErrors.unresolvedRoutineError(
        unresolvedFunc.nameParts,
        sqlResolutionPathEntriesForAnalysis.map(toSQLId),
        unresolvedFunc.origin)
    }
  }

  private def resolveTableFunctionCandidate(
      nameParts: Seq[String],
      arguments: Seq[Expression]): Option[LogicalPlan] = {
    if (isSystemCatalogQualified(nameParts)) {
      v1SessionCatalog.identifierFromSystemNameParts(nameParts).flatMap { ident =>
        val resolvedPlan = v1SessionCatalog.resolveTableFunctionByIdentifier(ident, arguments)
        if (resolvedPlan.isDefined) return resolvedPlan
        if (v1SessionCatalog.lookupFunctionInfoByIdentifier(
            ident, tableFunction = false).isDefined) {
          throw QueryCompilationErrors.notATableFunctionError(ident.funcName)
        }
        None
      }
    } else {
      val CatalogAndIdentifier(catalog, ident) = relationResolution.expandIdentifier(nameParts)
      try {
        val function = persistentTableFunctionIdentifier(catalog, ident)
        Some(v1SessionCatalog.resolvePersistentTableFunction(function, arguments))
      } catch {
        case _: NoSuchFunctionException | _: NoSuchNamespaceException |
             _: CatalogNotFoundException =>
          tryRethrowNotTableFunction(catalog, ident)
          None
        case e: AnalysisException if e.getCondition == "FORBIDDEN_OPERATION" =>
          None
        case e: AnalysisException =>
          throw e
      }
    }
  }

  private def persistentTableFunctionIdentifier(
      catalog: CatalogPlugin,
      ident: Identifier): FunctionIdentifier = {
    if (!CatalogV2Util.isSessionCatalog(catalog)) {
      throw QueryCompilationErrors.missingCatalogTableValuedFunctionsAbilityError(catalog)
    }
    ident.asFunctionIdentifier
  }

  /**
   * On table-function lookup failure, throw a clearer error if the name exists
   * as a non-table function.
   */
  private def tryRethrowNotTableFunction(catalog: CatalogPlugin, ident: Identifier): Unit = {
    try {
      if (CatalogV2Util.isSessionCatalog(catalog)) {
        if (v1SessionCatalog.isPersistentFunction(ident.asFunctionIdentifier)) {
          throw QueryCompilationErrors.notATableFunctionError(ident.name())
        }
      } else if (catalog.asFunctionCatalog.functionExists(ident)) {
        throw QueryCompilationErrors.notATableFunctionError(ident.name())
      }
    } catch {
      case _: NoSuchFunctionException | _: NoSuchNamespaceException |
           _: CatalogNotFoundException =>
        ()
      case e: AnalysisException if e.getCondition == "FORBIDDEN_OPERATION" =>
        ()
    }
  }

  def resolveTableFunction(
      nameParts: Seq[String],
      arguments: Seq[Expression]): Option[LogicalPlan] = {
    // Fast-path (SPARK-57758): see `resolveFunction`. Short-circuit a single-part name to a
    // built-in table function when `system.builtin` is the first entry of the path; a miss
    // (including a built-in scalar of the same name) falls through to the candidate loop, which
    // preserves the NOT_A_TABLE_FUNCTION semantics.
    if (nameParts.size == 1 && builtinFastPathSafe) {
      val builtin = v1SessionCatalog.resolveTableFunctionByIdentifier(
        FunctionRegistry.builtinFunctionIdentifier(nameParts.head), arguments)
      if (builtin.isDefined) return builtin
    }

    val candidates = resolutionCandidates(nameParts)
    for (nameParts <- candidates) {
      resolveTableFunctionCandidate(nameParts, arguments) match {
        case Some(plan) => return Some(plan)
        case None =>
      }
    }
    None
  }

  private def resolveInternalFunction(
      name: String, arguments: Seq[Expression]): Expression = {
    val qualified = FunctionIdentifier(
      name, Some(CatalogManager.SESSION_NAMESPACE), Some(CatalogManager.SYSTEM_CATALOG_NAME))
    if (FunctionRegistry.internal.functionExists(qualified)) {
      FunctionRegistry.internal.lookupFunction(qualified, arguments)
    } else {
      FunctionRegistry.internal.lookupFunction(FunctionIdentifier(name), arguments)
    }
  }

  def resolveBuiltinOrTempFunction(
      name: Seq[String],
      arguments: Seq[Expression],
      u: UnresolvedFunction): Option[Expression] = {
    val expression = if (name.length == 1 && u.isInternal) {
      Option(resolveInternalFunction(name.head, arguments))
    } else if (name.length == 1) {
      v1SessionCatalog.resolveBuiltinOrTempFunction(name.head, arguments)
    } else {
      None
    }
    expression.map { func =>
      validateFunction(func, arguments.length, u)
    }
  }

  def resolveTableValuedFunction(u: UnresolvedTableValuedFunction): LogicalPlan = {
    resolveTableFunction(u.name, u.functionArgs)
      .getOrElse {
        throw new NoSuchFunctionException(
          db = u.name.dropRight(1).mkString("."),
          func = u.name.last)
      }
  }

  /**
   * Check if the arguments of a function are either resolved or a lambda function.
   */
  def hasLambdaAndResolvedArguments(expressions: Seq[Expression]): Boolean = {
    val (lambdas, others) = expressions.partition(_.isInstanceOf[LambdaFunction])
    lambdas.nonEmpty && others.forall(_.resolved)
  }

  /**
   * Resolves function metadata for commands such as `DESCRIBE FUNCTION`, using the caller's
   * catalog extractor when supplied.
   */
  private[sql] def resolveFunctionName(
      unresolvedFunctionName: UnresolvedFunctionName,
      lookupCatalog: LookupCatalog = this): LogicalPlan = {
    val nameParts = unresolvedFunctionName.multipartIdentifier
    val deferredObject = deferDisabledObjectBuiltin(nameParts)
    val candidate = if (deferredObject) {
      disabledObjectOwner(nameParts) match {
        case Some(owner) => owner
        case None => return unresolvedFunctionName
      }
    } else {
      nameParts
    }
    val localInfo = if (deferredObject && !isSystemCatalogQualified(candidate)) {
      None
    } else {
      lookupBuiltinOrTempFunction(candidate, None)
        .orElse(lookupBuiltinOrTempTableFunction(candidate))
    }
    localInfo.map { info =>
      ResolvedNonPersistentFunc(nameParts.head, V1Function.metadataOnly(info))
    }.getOrElse {
      val lookupCatalog.CatalogAndIdentifier(catalog, ident) =
        relationResolution.expandIdentifier(candidate)
      val fullName = catalog.name +: ident.namespace :+ ident.name
      CatalogV2Util.loadFunction(catalog, ident).map { func =>
        ResolvedPersistentFunc(catalog.asFunctionCatalog, ident, func)
      }.getOrElse(unresolvedFunctionName.copy(
        possibleQualifiedName = Some(fullName.toImmutableArraySeq)))
    }
  }

  def lookupBuiltinOrTempFunction(
      nameParts: Seq[String],
      unresolvedFunc: Option[UnresolvedFunction]): Option[ExpressionInfo] = {
    val n = nameParts.length
    if (n == 1 && unresolvedFunc.exists(_.isInternal)) {
      return FunctionRegistry.internal.lookupFunction(FunctionIdentifier(nameParts.head))
    }
    if (deferDisabledObjectBuiltin(nameParts)) {
      return disabledObjectOwner(nameParts).filter(isSystemCatalogQualified).flatMap { candidate =>
        lookupBuiltinOrTempFunction(candidate, unresolvedFunc)
      }
    }
    v1SessionCatalog.identifierFromSystemNameParts(nameParts) match {
      case Some(ident) =>
        v1SessionCatalog.lookupFunctionInfoByIdentifier(ident, tableFunction = false)
      case None =>
        if (n == 1) v1SessionCatalog.lookupBuiltinOrTempFunction(nameParts.head)
        else None
    }
  }

  def lookupBuiltinOrTempTableFunction(nameParts: Seq[String]): Option[ExpressionInfo] = {
    val n = nameParts.length
    v1SessionCatalog.identifierFromSystemNameParts(nameParts) match {
      case Some(ident) =>
        v1SessionCatalog.lookupFunctionInfoByIdentifier(ident, tableFunction = true)
      case None =>
        if (n == 1) v1SessionCatalog.lookupBuiltinOrTempTableFunction(nameParts.head)
        else None
    }
  }

  /**
   * Returns whether an unqualified function name reaches `system.builtin` before any temp or
   * persistent function in the effective SQL PATH. When a temp or persistent function shadows the
   * builtin, special-syntax handling that only applies to Spark's builtins must not fire, since the
   * name no longer refers to the builtin -- e.g. rejecting a direct star (bare `*` or qualified
   * `t.*`) in a routed SQL/JSON function or the `count(tbl.*)` guard. Parser-built `count(*)` is
   * normalized to `count(1)` in `AstBuilder` so it skips this probe, but a DataFrame `count("*")`
   * keeps its star and does reach the probe during analyzer normalization.
   *
   * Precondition: `functionName` must already be known to be a stock built-in name (as
   * `functionNameResolvesToBuiltin` ensures by checking `FunctionRegistry.functionSet` first). This
   * returns true as soon as the PATH reaches `system.builtin`, without verifying that
   * `system.builtin` actually defines a function of this name, so calling it for a non-builtin name
   * would wrongly report builtin ownership.
   */
  def unqualifiedFunctionResolvesToBuiltinBeforeAnyShadow(functionName: String): Boolean =
    unqualifiedFunctionOwnerKind(functionName).contains(SessionCatalog.Builtin)

  /**
   * Whether a temp function owns an unqualified name: it comes first in the effective SQL PATH,
   * before `system.builtin` and any persistent function. Same precondition as
   * [[unqualifiedFunctionResolvesToBuiltinBeforeAnyShadow]].
   */
  def unqualifiedFunctionResolvesToTemp(functionName: String): Boolean =
    unqualifiedFunctionOwnerKind(functionName).contains(SessionCatalog.Temp)

  /**
   * The kind of the first PATH entry that owns an unqualified name: `Builtin`, `Temp`, or None for
   * a persistent function (or no owner).
   */
  private def unqualifiedFunctionOwnerKind(
      functionName: String): Option[SessionCatalog.SessionFunctionKind] = {
    // Walk the PATH in order and stop at the first entry that owns the name. The default order puts
    // system.builtin first, so the common case returns on the first entry with no catalog lookup;
    // only a custom PATH that lists a persistent catalog ahead of system.builtin reaches the probe
    // below (one lookup per such preceding entry, recomputed on each call -- not cached).
    sqlResolutionPathEntriesForAnalysis.foreach { pathEntry =>
      val candidate = pathEntry :+ functionName
      FunctionResolution.sessionNamespaceKind(candidate) match {
        case Some(SessionCatalog.Builtin) =>
          return Some(SessionCatalog.Builtin)
        case Some(SessionCatalog.Temp) =>
          // A visible temp scalar function shadows the builtin; a visible temp *table* function
          // makes scalar resolution terminal at this PATH entry (NOT_A_SCALAR_FUNCTION). Either way
          // the name never reaches system.builtin, mirroring `resolveFunctionCandidate`.
          val ident = FunctionIdentifier(functionName)
          if (v1SessionCatalog.isTemporaryScalarFunctionVisible(ident) ||
              v1SessionCatalog.isTemporaryTableFunctionVisible(ident)) {
            return Some(SessionCatalog.Temp)
          }
        case None =>
          if (persistentFunctionExists(candidate)) {
            return None
          }
      }
    }
    None
  }

  /**
   * Returns true when a function reference resolves to the system built-in with the requested name.
   * This mirrors [[resolveFunction]] for special parser/analyzer rewrites that must run only for
   * Spark's built-ins. In particular, two-part `builtin.name` is not always a system built-in:
   * with `spark.sql.legacy.persistentCatalogFirst=true`, an existing persistent
   * `current_catalog.builtin.name` takes precedence.
   */
  def functionNameResolvesToBuiltin(nameParts: Seq[String], expectedName: String): Boolean = {
    if (!FunctionRegistry.functionSet.contains(
          FunctionRegistry.builtinFunctionIdentifier(expectedName)) ||
        !FunctionResolution.isUnqualifiedOrBuiltinFunctionName(nameParts, expectedName)) {
      return false
    }
    nameParts.length match {
      case 1 =>
        unqualifiedFunctionResolvesToBuiltinBeforeAnyShadow(nameParts.head)
      case 2 =>
        conf.prioritizeSystemCatalog || !persistentFunctionExists(nameParts)
      case 3 =>
        true
      case _ =>
        false
    }
  }

  /**
   * Like [[functionNameResolvesToBuiltin]], but false for an `injectFunction` replacement: it keeps
   * the built-in name, yet must be called like an ordinary function.
   */
  def functionNameResolvesToStockBuiltin(nameParts: Seq[String], expectedName: String): Boolean = {
    functionNameResolvesToBuiltin(nameParts, expectedName) &&
      v1SessionCatalog.isStockBuiltinFunction(expectedName)
  }

  /**
   * Whether a routine or an `injectFunction` replacement, not the built-in, owns a routed JSON
   * constructor call.
   */
  def routesJsonConstructorToFunction(j: UnresolvedJsonConstructor): Boolean = {
    j.routeThroughResolution &&
      !functionNameResolvesToStockBuiltin(Seq(j.prettyName), j.prettyName)
  }

  // All routed SQL/JSON functions forbid a direct star argument (a bare `*` or a qualified
  // `t.*`). Derived from the single registry list so a newly routed function is covered without
  // editing this file too.
  private val starDisallowedSqlJsonFunctions = FunctionRegistry.routedSqlJsonFunctionNames

  /**
   * Resolves, once, who owns a routed SQL/JSON call (e.g. `json_array(*)`) that carries a direct
   * star, so direct-star preprocessing and the later [[resolveFunction]] consume a single SQL PATH
   * decision. Otherwise each phase probes ownership independently, and a temp/persistent shadow
   * dropped between them lets preprocessing expand the star for the shadow while resolution falls
   * through to the stock built-in, which no longer sees a [[Star]] and skips
   * `INVALID_USAGE_OF_STAR_OR_REGEX`. See [[RoutedSqlJsonStarOwner]] for outcomes.
   */
  def selectRoutedSqlJsonDirectStarOwner(nameParts: Seq[String]): RoutedSqlJsonStarOwner = {
    val objectName = if (FunctionResolution.isUnqualifiedOrBuiltinFunctionName(
        nameParts, "object")) {
      Some("object")
    } else {
      None
    }
    routedSqlJsonBuiltinName(nameParts).orElse(objectName) match {
      case None => RoutedSqlJsonStarOwner.NoBinding
      case Some(name) => routedSqlJsonStarOwnerFromPath(nameParts, name)
    }
  }

  /**
   * One ordered pass over the SQL PATH candidates: bind the first shadow that owns the call ahead
   * of the stock `system.builtin`; reach `system.builtin` first and the stock builder owns it
   * (reject the star, unless an injectFunction replacement holds the slot -- keep pass-through).
   * A single pass avoids two independent probes disagreeing when a shadow is dropped between them,
   * which could bind the stock built-in with the [[Star]] already expanded away.
   */
  private def routedSqlJsonStarOwnerFromPath(
      nameParts: Seq[String],
      name: String): RoutedSqlJsonStarOwner = {
    for (candidate <- scalarResolutionCandidates(nameParts)) {
      if (isSystemBuiltinCandidate(candidate)) {
        return if (v1SessionCatalog.isStockBuiltinFunction(name)) {
          RoutedSqlJsonStarOwner.RejectStockBuiltin
        } else {
          RoutedSqlJsonStarOwner.NoBinding
        }
      } else if (functionCandidateIdentity(candidate, tableFunction = false).isDefined) {
        return RoutedSqlJsonStarOwner.BindShadowOwner(candidate)
      }
    }
    RoutedSqlJsonStarOwner.NoBinding
  }

  /** The routed SQL/JSON built-in name this unqualified/`builtin`-qualified call could refer to. */
  private def routedSqlJsonBuiltinName(nameParts: Seq[String]): Option[String] =
    starDisallowedSqlJsonFunctions.find { name =>
      FunctionResolution.isUnqualifiedOrBuiltinFunctionName(nameParts, name)
    }

  /** Whether `candidate` is the stock `system.builtin.<name>` terminus of the PATH walk. */
  private def isSystemBuiltinCandidate(candidate: Seq[String]): Boolean =
    isSystemCatalogQualified(candidate) &&
      candidate(1).equalsIgnoreCase(CatalogManager.BUILTIN_NAMESPACE)

  /**
   * Find the owner of a scalar or table-valued reference without binding its arguments.
   * A wrong-kind match owns the name too: resolution fails there instead of trying later entries.
   */
  private[analysis] def lookupFunctionIdentity(
      nameParts: Seq[String],
      tableFunction: Boolean): Option[Seq[String]] = {
    val candidates =
      if (tableFunction) resolutionCandidates(nameParts) else scalarResolutionCandidates(nameParts)
    candidates.iterator.flatMap(functionCandidateIdentity(_, tableFunction)).nextOption()
  }

  private def functionCandidateIdentity(
      candidate: Seq[String],
      tableFunction: Boolean): Option[Seq[String]] = {
    if (isSystemCatalogQualified(candidate)) {
      v1SessionCatalog.identifierFromSystemNameParts(candidate).filter { ident =>
        v1SessionCatalog.lookupFunctionInfoByIdentifier(ident, tableFunction).isDefined ||
          v1SessionCatalog.lookupFunctionInfoByIdentifier(ident, !tableFunction).isDefined
      }.map(_.nameParts)
    } else {
      persistentFunctionOwner(candidate, tableFunction).map { case (catalog, ident) =>
        if (CatalogV2Util.isSessionCatalog(catalog) && ident.namespace().length == 1) {
          val qualified = v1SessionCatalog.qualifyIdentifier(ident.asFunctionIdentifier)
          catalog.name() +: qualified.asMultipart
        } else {
          ident.toQualifiedNameParts(catalog)
        }
      }
    }
  }

  private def persistentFunctionExists(nameParts: Seq[String]): Boolean =
    persistentFunctionOwner(nameParts, tableFunction = false).isDefined

  private def persistentFunctionOwner(
      nameParts: Seq[String],
      tableFunction: Boolean): Option[(CatalogPlugin, Identifier)] = {
    try {
      val CatalogAndIdentifier(catalog, ident) = relationResolution.expandIdentifier(nameParts)
      val exists = if (tableFunction) {
        v1SessionCatalog.isPersistentFunction(persistentTableFunctionIdentifier(catalog, ident))
      } else {
        catalog.asFunctionCatalog.functionExists(ident)
      }
      Option.when(exists)((catalog, ident))
    } catch {
      case _: NoSuchFunctionException
         | _: NoSuchNamespaceException
         | _: CatalogNotFoundException =>
        None
      case e: AnalysisException if e.getCondition == "FORBIDDEN_OPERATION" =>
        None
    }
  }

  /**
   * Determines the type/location of a function (builtin, temporary, persistent, etc.).
   * This is used by the LookupFunctions analyzer rule for early validation and optimization.
   *
   * Note: may throw for malformed identifiers (e.g. REQUIRES_SINGLE_PART_NAMESPACE).
   *
   * @param nameParts The function name parts.
   * @param unresolvedFunc Optional UnresolvedFunction node for lookups that may need it.
   * @return The type of the function (Local, Persistent, TableOnly, or NotFound).
   */
  def lookupFunctionType(
      nameParts: Seq[String],
      unresolvedFunc: Option[UnresolvedFunction] = None): FunctionType = {

    if (deferDisabledObjectBuiltin(nameParts) && !unresolvedFunc.exists(_.isInternal)) {
      return disabledObjectOwner(nameParts) match {
        case Some(candidate) if !isSystemCatalogQualified(candidate) => FunctionType.Persistent
        case Some(candidate) if lookupBuiltinOrTempFunction(candidate, None).isDefined =>
          FunctionType.Local
        case Some(_) => FunctionType.TableOnly
        case None => FunctionType.NotFound
      }
    }

    if (lookupBuiltinOrTempFunction(nameParts, unresolvedFunc).isDefined) {
      return FunctionType.Local
    }

    // Check if function exists as table function only
    if (lookupBuiltinOrTempTableFunction(nameParts).isDefined) {
      return FunctionType.TableOnly
    }

    // Check external catalog for persistent functions
    if (nameParts.length == 1) {
      // Must match [[resolutionCandidates]] / [[resolveFunction]]: single-part names use PATH +
      // session order, not only the current namespace (LookupCatalog single-part rule).
      // `system.session.<name>` and `system.builtin.<name>` candidates were already resolved by
      // [[lookupBuiltinOrTempFunction]] / [[lookupBuiltinOrTempTableFunction]] above (they
      // route through `identifierFromSystemNameParts`, which only accepts those two
      // namespaces); skip them here to avoid redundant catalog calls. Other `system.<x>`
      // namespaces -- if any are ever added -- still go through persistent lookup.
      val persistentCandidates = resolutionCandidates(nameParts).filterNot { c =>
        c.length >= 2 &&
          c.head.equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME) && {
            val ns = c(1)
            ns.equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE) ||
              ns.equalsIgnoreCase(CatalogManager.BUILTIN_NAMESPACE)
          }
      }
      for (candidate <- persistentCandidates) {
        try {
          candidate match {
            case CatalogAndIdentifier(catalog, ident) =>
              if (catalog.asFunctionCatalog.functionExists(ident)) {
                return FunctionType.Persistent
              }
            case _ =>
          }
        } catch {
          // Only treat explicit "not found" / "forbidden" signals as a miss. Any other failure
          // (e.g. permission denied, transient catalog error) propagates.
          case _: NoSuchFunctionException
             | _: NoSuchNamespaceException
             | _: CatalogNotFoundException =>
          case e: AnalysisException if e.getCondition == "FORBIDDEN_OPERATION" =>
        }
      }
      return FunctionType.NotFound
    }

    val CatalogAndIdentifier(catalog, ident) = relationResolution.expandIdentifier(nameParts)
    if (catalog.asFunctionCatalog.functionExists(ident)) {
      return FunctionType.Persistent
    }

    // Function doesn't exist anywhere
    FunctionType.NotFound
  }

  private def validateFunction(
      func: Expression,
      numArgs: Int,
      unresolvedFunc: UnresolvedFunction): Expression = {
    func match {
      // Only CollectWithOrdering functions accept ORDER BY in the argument list.
      case f if unresolvedFunc.isOrderingInArguments && !f.isInstanceOf[CollectWithOrdering] =>
        throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
          f.prettyName,
          orderingSyntax(unresolvedFunc)
        )
      case owg: SupportsOrderingWithinGroup
          if !owg.isDistinctSupported && unresolvedFunc.isDistinct =>
        throw QueryCompilationErrors.distinctWithOrderingFunctionUnsupportedError(owg.prettyName)
      case owg: SupportsOrderingWithinGroup
          if owg.isOrderingMandatory && !owg.orderingFilled &&
            unresolvedFunc.orderingWithinGroup.isEmpty =>
        throw QueryCompilationErrors.functionMissingWithinGroupError(owg.prettyName)
      case owg: SupportsOrderingWithinGroup
          if owg.orderingFilled && unresolvedFunc.orderingWithinGroup.nonEmpty =>
        // e.g mode(expr1) within group (order by expr2) is not supported
        throw QueryCompilationErrors.wrongNumOrderingsForFunctionError(
          owg.prettyName,
          0,
          unresolvedFunc.orderingWithinGroup.length
        )
      case f if !f.isInstanceOf[SupportsOrderingWithinGroup] &&
          unresolvedFunc.orderingWithinGroup.nonEmpty =>
        throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
          func.prettyName,
          "WITHIN GROUP (ORDER BY ...)"
        )
      // AggregateWindowFunctions are AggregateFunctions that can only be evaluated within
      // the context of a Window clause. They do not need to be wrapped in an
      // AggregateExpression.
      case wf: AggregateWindowFunction =>
        if (unresolvedFunc.isDistinct) {
          throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(wf.prettyName, "DISTINCT")
        } else if (unresolvedFunc.filter.isDefined) {
          throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
            wf.prettyName,
            "FILTER clause"
          )
        } else {
          resolveIgnoreNulls(wf, unresolvedFunc.ignoreNulls)
        }
      case owf: FrameLessOffsetWindowFunction =>
        if (unresolvedFunc.isDistinct) {
          throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
            owf.prettyName,
            "DISTINCT"
          )
        } else if (unresolvedFunc.filter.isDefined) {
          throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
            owf.prettyName,
            "FILTER clause"
          )
        } else {
          resolveIgnoreNulls(owf, unresolvedFunc.ignoreNulls)
        }
      // We get an aggregate function, we need to wrap it in an AggregateExpression.
      case agg: AggregateFunction =>
        // Note: neither PythonUDAF nor the incremental PythonAggregate support these advanced
        // clauses (DISTINCT / FILTER / ORDER BY / IGNORE NULLS). They have dedicated physical
        // operators that do not honor them, so reject rather than silently drop the clause.
        if (agg.isInstanceOf[PythonUDAF] || agg.isInstanceOf[PythonAggregate]) {
          checkUnsupportedAggregateClause(agg.prettyName, unresolvedFunc)
        }
        // `ResolveMetricView` replaces `measure()` with the measure's own aggregate expression,
        // which would silently drop DISTINCT and FILTER, so reject them.
        if (agg.isInstanceOf[Measure]) {
          checkUnsupportedAggregateClause(agg.prettyName, unresolvedFunc)
        }
        // After parse, the functions not set the ordering within group yet.
        val newAgg = agg match {
          case owg: SupportsOrderingWithinGroup
              if !owg.orderingFilled && unresolvedFunc.orderingWithinGroup.nonEmpty =>
            owg.withOrderingWithinGroup(unresolvedFunc.orderingWithinGroup)
          case _ =>
            agg
        }

        unresolvedFunc.filter match {
          case Some(filter) if !filter.deterministic =>
            throw QueryCompilationErrors.nonDeterministicFilterInAggregateError(filterExpr = filter)
          case Some(filter) if filter.dataType != BooleanType =>
            throw QueryCompilationErrors.nonBooleanFilterInAggregateError(filterExpr = filter)
          case Some(filter) if filter.exists(_.isInstanceOf[AggregateExpression]) =>
            throw QueryCompilationErrors.aggregateInAggregateFilterError(
              filterExpr = filter,
              aggExpr = filter.find(_.isInstanceOf[AggregateExpression]).get
            )
          case Some(filter) if filter.exists(_.isInstanceOf[WindowExpression]) =>
            throw QueryCompilationErrors.windowFunctionInAggregateFilterError(
              filterExpr = filter,
              windowExpr = filter.find(_.isInstanceOf[WindowExpression]).get
            )
          case _ =>
        }
        val aggFunc = resolveIgnoreNulls(newAgg, unresolvedFunc.ignoreNulls)
        aggFunc.toAggregateExpression(unresolvedFunc.isDistinct, unresolvedFunc.filter)
      // An INTERPOLATE function always skips NULL values, so RESPECT NULLS is not allowed either.
      case f: InterpolateFunction if unresolvedFunc.ignoreNulls.contains(false) =>
        throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
          f.prettyName,
          "RESPECT NULLS"
        )
      // This function is not an aggregate function, just return the resolved one.
      case other =>
        checkUnsupportedAggregateClause(other.prettyName, unresolvedFunc)
        if (other.isInstanceOf[String2TrimExpression] && numArgs == 2) {
          if (trimWarningEnabled.get) {
            log.warn(
              "Two-parameter TRIM/LTRIM/RTRIM function signatures are deprecated." +
              " Use SQL syntax `TRIM((BOTH | LEADING | TRAILING)? trimStr FROM str)`" +
              " instead."
            )
            trimWarningEnabled.set(false)
          }
        }
        other
    }
  }

  private def checkUnsupportedAggregateClause(
      funcName: String,
      unresolvedFunc: UnresolvedFunction): Unit = {
    if (unresolvedFunc.isDistinct) {
      throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(funcName, "DISTINCT")
    }
    if (unresolvedFunc.filter.isDefined) {
      throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
        funcName,
        "FILTER clause"
      )
    }
    // Only fail for IGNORE NULLS; RESPECT NULLS is the default behavior
    if (unresolvedFunc.ignoreNulls.contains(true)) {
      throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
        funcName,
        "IGNORE NULLS"
      )
    }
  }

  /**
   * Fails if a DataSource V2 function call has an ordering, which these functions cannot apply.
   * The legacy setting ignores WITHIN GROUP instead.
   */
  private def checkV2FunctionOrdering(
      funcName: String,
      unresolvedFunc: UnresolvedFunction): Unit = {
    val ignoreWithinGroup = !unresolvedFunc.isOrderingInArguments &&
      conf.getConf(SQLConf.LEGACY_V2_FUNCTIONS_IGNORE_ORDERING)
    if (unresolvedFunc.orderingWithinGroup.nonEmpty && !ignoreWithinGroup) {
      throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
        funcName,
        orderingSyntax(unresolvedFunc)
      )
    }
  }

  /** The ordering syntax of the function call, for error messages. */
  private def orderingSyntax(unresolvedFunc: UnresolvedFunction): String = {
    if (unresolvedFunc.isOrderingInArguments) {
      "ORDER BY in the argument list"
    } else {
      "WITHIN GROUP (ORDER BY ...)"
    }
  }

  /**
   * Resolves the IGNORE NULLS / RESPECT NULLS clause for a function.
   * If ignoreNulls is defined, applies it to the function; otherwise returns unchanged.
   */
  private def resolveIgnoreNulls[T <: Expression](func: T, ignoreNulls: Option[Boolean]): T = {
    ignoreNulls.map(applyIgnoreNulls(func, _)).getOrElse(func)
  }

  /**
   * Applies the IGNORE NULLS / RESPECT NULLS clause to functions that support it.
   * Returns the modified function if supported, throws error otherwise.
   */
  private def applyIgnoreNulls[T <: Expression](func: T, ignoreNulls: Boolean): T = {
    val result = func match {
      // Window functions
      case nthValue: NthValue => nthValue.copy(ignoreNulls = ignoreNulls)
      case lead: Lead => lead.copy(ignoreNulls = ignoreNulls)
      case lag: Lag => lag.copy(ignoreNulls = ignoreNulls)
      // Aggregate functions
      case first: First => first.copy(ignoreNulls = ignoreNulls)
      case last: Last => last.copy(ignoreNulls = ignoreNulls)
      case anyValue: AnyValue => anyValue.copy(ignoreNulls = ignoreNulls)
      case collectList: CollectList => collectList.copy(ignoreNulls = ignoreNulls)
      case collectSet: CollectSet => collectSet.copy(ignoreNulls = ignoreNulls)
      case collectUnion: CollectUnion => collectUnion.copy(ignoreNulls = ignoreNulls)
      case _ if ignoreNulls =>
        // Only fail for IGNORE NULLS; RESPECT NULLS is the default behavior
        throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
          func.prettyName,
          "IGNORE NULLS"
        )
      case _ =>
        // RESPECT NULLS is the default, silently return unchanged
        func
    }
    result.asInstanceOf[T]
  }

  private def resolveV2Function(
      unbound: UnboundFunction,
      arguments: Seq[Expression],
      unresolvedFunc: UnresolvedFunction): Expression = {
    V2ExpressionUtils.bindFunction(unbound, arguments) match {
      case aggregator: V2Aggregator[_, _] =>
        processV2AggregateFunction(aggregator, unresolvedFunc)
      case scalarExpr =>
        checkUnsupportedAggregateClause(unbound.name(), unresolvedFunc)
        checkV2FunctionOrdering(unbound.name(), unresolvedFunc)
        scalarExpr
    }
  }

  private def processV2AggregateFunction(
      aggregator: V2Aggregator[_, _],
      unresolvedFunc: UnresolvedFunction): Expression = {
    // Only fail for IGNORE NULLS; RESPECT NULLS is the default behavior
    if (unresolvedFunc.ignoreNulls.contains(true)) {
      throw QueryCompilationErrors.functionWithUnsupportedSyntaxError(
        aggregator.aggrFunc.name(),
        "IGNORE NULLS"
      )
    }
    checkV2FunctionOrdering(aggregator.aggrFunc.name(), unresolvedFunc)
    aggregator.toAggregateExpression(unresolvedFunc.isDistinct, unresolvedFunc.filter)
  }

  /**
   * Resolves [[UnresolvedProcedure]] for `CALL` / `DESCRIBE PROCEDURE` using the same multipart
   * candidates as SQL functions and relations ([[resolutionCandidates]] /
   * [[sqlResolutionPathEntriesForAnalysis]]). Catalogs that do not implement
   * [[ProcedureCatalog]] are skipped for unqualified names; an explicitly catalog-qualified name
   * that targets a non-[[ProcedureCatalog]] still raises
   * [[QueryCompilationErrors.missingCatalogProceduresAbilityError]].
   */
  def resolveProcedure(unresolved: UnresolvedProcedure): LogicalPlan = {
    val candidates = resolutionCandidates(unresolved.nameParts)
    val skipCandidateFailures = unresolved.nameParts.length == 1
    for (multipart <- candidates) {
      val expandedOpt =
        try {
          Some(relationResolution.expandIdentifier(multipart))
        } catch {
          case NonFatal(_) => None
        }
      expandedOpt.foreach { expanded =>
        CatalogAndIdentifier.unapply(expanded).foreach { case (catalog, ident) =>
          catalog match {
            case pc: ProcedureCatalog =>
              try {
                val procedure = pc.loadProcedure(ident)
                // A null means the catalog has no such procedure. Treat it as a miss, so an
                // unqualified name keeps searching PATH and a qualified one fails as unresolved.
                if (procedure != null) {
                  return ResolvedProcedure(pc, ident, procedure)
                }
              } catch {
                // ProcedureCatalog has no standard "not found" exception type today. For
                // unqualified names searched through PATH, treat candidate failures as misses and
                // continue to the next entry (matching table/function PATH iteration semantics).
                // Explicitly catalog-qualified names still preserve existing error behavior.
                case _: AnalysisException if skipCandidateFailures =>
                case _: SparkThrowable if skipCandidateFailures =>
                case NonFatal(_) if skipCandidateFailures =>
                case e: AnalysisException => throw e
                case e: SparkThrowable => throw e
                case NonFatal(e) =>
                  val cause = e match {
                    case ex: Exception => ex
                    case th => new RuntimeException(th)
                  }
                  throw QueryCompilationErrors.failedToLoadRoutineError(
                    catalog.name +: ident.asMultipartIdentifier,
                    cause)
              }
            case _ =>
              if (unresolved.nameParts.length > 1 &&
                  catalogManager.isCatalogRegistered(unresolved.nameParts.head) &&
                  catalog.name().equalsIgnoreCase(unresolved.nameParts.head)) {
                throw QueryCompilationErrors.missingCatalogProceduresAbilityError(catalog)
              }
          }
        }
      }
    }
    throw QueryCompilationErrors.unresolvedRoutineError(
      unresolved.nameParts,
      sqlResolutionPathEntriesForAnalysis.map(toSQLId),
      unresolved.origin)
  }
}

/**
 * Companion object with shared utility methods for function name qualification checks.
 */
object FunctionResolution {
  /**
   * Check if a function name is qualified as a builtin function.
   * Valid forms: builtin.func or system.builtin.func
   */
  private def maybeBuiltinFunctionName(nameParts: Seq[String]): Boolean = {
    isQualifiedWithSystemNamespace(nameParts, CatalogManager.BUILTIN_NAMESPACE)
  }

  /**
   * Check if a function name is qualified as a session temporary function.
   * Valid forms: session.func or system.session.func
   */
  private def maybeTempFunctionName(nameParts: Seq[String]): Boolean = {
    isQualifiedWithSystemNamespace(nameParts, CatalogManager.SESSION_NAMESPACE)
  }

  /**
   * Single qualification result for session namespaces: returns the kind when nameParts
   * is explicitly qualified as builtin or session; None otherwise.
   *
   * @param nameParts The function name parts (e.g. Seq("builtin", "abs"), Seq("session", "my_udf"))
   * @return Some(Builtin) or Some(Temp) for 2/3-part session qualification; None otherwise
   */
  def sessionNamespaceKind(nameParts: Seq[String])
    : Option[org.apache.spark.sql.catalyst.catalog.SessionCatalog.SessionFunctionKind] = {
    if (nameParts.length <= 1) None
    else if (maybeBuiltinFunctionName(nameParts)) {
      Some(org.apache.spark.sql.catalyst.catalog.SessionCatalog.Builtin)
    } else if (maybeTempFunctionName(nameParts)) {
      Some(org.apache.spark.sql.catalyst.catalog.SessionCatalog.Temp)
    } else None
  }

  /**
   * Checks if a multi-part name is qualified with a specific namespace.
   * Supports both 2-part (namespace.name) and 3-part (system.namespace.name) qualifications.
   * Validates both the namespace prefix AND that a function name is present.
   *
   * @param nameParts The multi-part name to check
   * @param namespace The namespace to check for (e.g., "builtin", "session")
   * @return true if qualified with the given namespace and has a non-empty function name
   */
  private def isQualifiedWithSystemNamespace(nameParts: Seq[String], namespace: String): Boolean = {
    val n = nameParts.length
    if (n == 2) {
      // Format: namespace.funcName (e.g., "builtin.abs")
      nameParts.head.equalsIgnoreCase(namespace) && nameParts.last.nonEmpty
    } else if (n == 3) {
      // Format: system.namespace.funcName (e.g., "system.builtin.abs")
      nameParts(0).equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME) &&
        nameParts(1).equalsIgnoreCase(namespace) &&
        nameParts(2).nonEmpty
    } else {
      false
    }
  }

  /**
   * Returns true if the name is unqualified or explicitly qualified as builtin with the given
   * function name. Used for special syntax (e.g. COUNT(*) -> COUNT(1)) that should only apply
   * to the builtin function, not to user-defined or persistent functions.
   *
   * @param nameParts The function name parts (e.g. Seq("count"), Seq("builtin", "count")).
   * @param expectedName The expected function name (e.g. "count").
   */
  def isUnqualifiedOrBuiltinFunctionName(nameParts: Seq[String], expectedName: String): Boolean = {
    nameParts.lastOption.exists(_.equalsIgnoreCase(expectedName)) &&
      (nameParts.length == 1 || maybeBuiltinFunctionName(nameParts))
  }
}

/**
 * Who owns a routed SQL/JSON call carrying a direct star, resolved once during star preprocessing
 * (see [[FunctionResolution.selectRoutedSqlJsonDirectStarOwner]]) so later resolution reuses it.
 */
sealed trait RoutedSqlJsonStarOwner
object RoutedSqlJsonStarOwner {
  /** Spark's stock routed SQL/JSON builder owns the call; reject the direct star. */
  case object RejectStockBuiltin extends RoutedSqlJsonStarOwner

  /**
   * A temp/persistent shadow owns the call. `candidate` is the winning SQL PATH candidate; bind it
   * via [[UnresolvedFunction.boundOwner]] so later resolution resolves it (or fails), never the
   * stock built-in.
   */
  case class BindShadowOwner(candidate: Seq[String]) extends RoutedSqlJsonStarOwner

  /** Not a routed built-in, or an injectFunction replacement owns the slot: expand the star. */
  case object NoBinding extends RoutedSqlJsonStarOwner
}
