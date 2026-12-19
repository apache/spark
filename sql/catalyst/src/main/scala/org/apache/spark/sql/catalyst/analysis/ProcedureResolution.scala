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
import org.apache.spark.sql.connector.catalog.{CatalogManager, CatalogV2Util, LookupCatalog, ProcedureCatalog}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.errors.{DataTypeErrorsBase, QueryCompilationErrors}
import org.apache.spark.sql.internal.SQLConf

/** Resolves CALL and procedure inspection using the function resolution path. */
class ProcedureResolution(
    override val catalogManager: CatalogManager,
    relationResolution: RelationResolution,
    functionResolution: FunctionResolution) extends DataTypeErrorsBase with LookupCatalog {
  private val v1SessionCatalog = catalogManager.v1SessionCatalog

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
    val skipCandidateFailures = nameParts.length == 1 ||
      (nameParts.length == 2 && FunctionResolution.sessionNamespaceKind(nameParts).isDefined)
    for (multipart <- candidates) {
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
            case pc: ProcedureCatalog =>
              try {
                val procedure = pc.loadProcedure(ident)
                if (procedure != null) {
                  return ResolvedProcedure(pc, ident, procedure)
                }
              } catch {
                case _: NoSuchFunctionException | _: NoSuchPermanentFunctionException |
                     _: NoSuchNamespaceException if isSession =>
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
            case _ if !isSession && !skipCandidateFailures &&
                nameParts.length > 1 &&
                catalogManager.isCatalogRegistered(nameParts.head) &&
                catalog.name().equalsIgnoreCase(nameParts.head) =>
              throw QueryCompilationErrors.missingCatalogProceduresAbilityError(catalog)
            case _ =>
          }
          if (isSession) {
            if (ident.namespace().length == 1) {
              val functionIdent = ident.asFunctionIdentifier
              val exists = try {
                v1SessionCatalog.procedureExists(functionIdent)
              } catch {
                case _: NoSuchNamespaceException
                    if skipCandidateFailures || catalog.isInstanceOf[ProcedureCatalog] => false
              }
              if (exists) return ResolvedSQLProcedure(catalog, ident)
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
    throw QueryCompilationErrors.unresolvedRoutineError(
      nameParts,
      functionResolution.sqlResolutionPathEntriesForAnalysis.map(toSQLId),
      origin)
  }
}
