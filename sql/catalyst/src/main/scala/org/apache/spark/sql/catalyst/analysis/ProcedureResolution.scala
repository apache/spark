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

import scala.util.control.NonFatal

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.{CatalogManager, CatalogV2Util, Identifier, LookupCatalog, ProcedureCatalog}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.errors.{DataTypeErrorsBase, QueryCompilationErrors}
import org.apache.spark.sql.internal.SQLConf

object ProcedureResolution {
  // Analysis errors of a connector that report a procedure that does not exist or is not
  // accessible, which count as a miss.
  private[analysis] val MissLikeConditions = Set("ROUTINE_NOT_FOUND", "FORBIDDEN_OPERATION")
}

/** Resolves CALL and procedure inspection using the function resolution path. */
class ProcedureResolution(
    override val catalogManager: CatalogManager,
    relationResolution: RelationResolution,
    functionResolution: FunctionResolution) extends DataTypeErrorsBase with LookupCatalog {
  private val v1SessionCatalog = catalogManager.v1SessionCatalog

  private def isVirtualSystemSchema(ident: Identifier): Boolean = {
    val namespace = ident.namespace()
    namespace.length == 2 && namespace.head.equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME)
  }

  /**
   * Resolves [[UnresolvedProcedure]] for `CALL` / `DESCRIBE PROCEDURE` using the same multipart
   * candidates as SQL functions and relations. Catalogs that do not implement [[ProcedureCatalog]]
   * are skipped for unqualified names; an explicitly catalog-qualified name
   * that targets a non-[[ProcedureCatalog]] still raises
   * [[QueryCompilationErrors.missingCatalogProceduresAbilityError]]. Session-catalog connector
   * procedures take precedence over persisted SQL procedures for both CALL and inspection.
   */
  def resolveProcedure(unresolved: UnresolvedProcedure): LogicalPlan = {
    // Without SQL stored procedures only the procedures of connector catalogs are resolved,
    // exactly as before the feature was added.
    if (!SQLConf.get.getConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED)) {
      return functionResolution.resolveProcedure(unresolved)
    }
    val nameParts = unresolved.nameParts
    val origin = unresolved.origin
    val candidates = functionResolution.resolutionCandidates(nameParts)
    // A catalog registered as `session` is a catalog, not the shorthand of the session namespace.
    val skipCandidateFailures = nameParts.length == 1 ||
      (nameParts.length == 2 && FunctionResolution.sessionNamespaceKind(nameParts).isDefined &&
        !catalogManager.isCatalogRegistered(nameParts.head))
    // The first failure of a connector that is not a definite miss. The procedure at that name is
    // unknown, so a SQL procedure of the same name must not run instead; the search goes on with
    // the next candidate, and the failure is reported if nothing else resolves.
    var connectorFailure: Option[(Seq[String], Throwable)] = None
    for (multipart <- candidates) {
      var connectorFailed = false
      val expandedOpt =
        try {
          Some(relationResolution.expandIdentifier(multipart))
        } catch {
          case NonFatal(_) => None
        }
      expandedOpt.foreach { expanded =>
        CatalogAndIdentifier.unapply(expanded).foreach { case (catalog, ident) =>
          val isSession = CatalogV2Util.isSessionCatalog(catalog)
          // A custom session catalog's connector procedures take precedence. A hit does not
          // require a metastore lookup; SQL procedures are checked only after a connector miss.
          catalog match {
            // The virtual system.builtin and system.session schemas that the search of an
            // unqualified name tries first have no connector procedures.
            case pc: ProcedureCatalog if !isVirtualSystemSchema(ident) =>
              try {
                val procedure = pc.loadProcedure(ident)
                if (procedure != null) {
                  return ResolvedProcedure(pc, ident, procedure)
                }
              } catch {
                // Only a definite miss, a null or one of these, lets a SQL procedure of the same
                // name run. An analysis error of the connector is reported at once. Any other
                // failure is reported too, or for a name that several candidates can resolve,
                // after the other candidates.
                case _: NoSuchFunctionException | _: NoSuchPermanentFunctionException |
                     _: NoSuchNamespaceException =>
                case e: AnalysisException
                    if ProcedureResolution.MissLikeConditions.contains(e.getCondition) =>
                case e: AnalysisException => throw e
                case e: Throwable if skipCandidateFailures && candidates.size > 1 &&
                    (e.isInstanceOf[SparkThrowable] || NonFatal(e)) =>
                  connectorFailed = true
                  if (connectorFailure.isEmpty) {
                    connectorFailure = Some((catalog.name +: ident.asMultipartIdentifier, e))
                  }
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
            case _ if !isSession && !skipCandidateFailures &&
                nameParts.length > 1 &&
                catalogManager.isCatalogRegistered(nameParts.head) &&
                catalog.name().equalsIgnoreCase(nameParts.head) =>
              throw QueryCompilationErrors.missingCatalogProceduresAbilityError(catalog)
            case _ =>
          }
          if (isSession && !connectorFailed) {
            if (ident.namespace().length == 1) {
              val functionIdent = ident.asFunctionIdentifier
              // The definition is loaded once and carried on the resolved node.
              val sqlProcedure = try {
                v1SessionCatalog.getProcedureOption(functionIdent)
              } catch {
                case _: NoSuchNamespaceException
                    if skipCandidateFailures || catalog.isInstanceOf[ProcedureCatalog] => None
              }
              sqlProcedure.foreach { procedure =>
                return ResolvedSQLProcedure(catalog, ident, procedure)
              }
              if (!skipCandidateFailures && !catalog.isInstanceOf[ProcedureCatalog]) {
                // Use the session catalog's standard ROUTINE_NOT_FOUND error.
                v1SessionCatalog.getProcedure(functionIdent)
              }
            } else if (!skipCandidateFailures && !catalog.isInstanceOf[ProcedureCatalog]) {
              throw QueryCompilationErrors.requiresSinglePartNamespaceError(
                ident.namespace().toSeq :+ ident.name())
            }
          }
        }
      }
    }
    connectorFailure.foreach {
      case (_, e: SparkThrowable) => throw e.asInstanceOf[Throwable]
      case (name, e) =>
        val cause = e match {
          case ex: Exception => ex
          case th => new RuntimeException(th)
        }
        throw QueryCompilationErrors.failedToLoadRoutineError(name, cause)
    }
    throw QueryCompilationErrors.unresolvedRoutineError(
      nameParts,
      functionResolution.sqlResolutionPathEntriesForAnalysis.map(toSQLId),
      origin)
  }
}
