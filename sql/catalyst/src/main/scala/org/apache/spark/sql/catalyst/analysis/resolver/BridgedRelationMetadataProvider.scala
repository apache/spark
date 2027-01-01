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

package org.apache.spark.sql.catalyst.analysis.resolver

import org.apache.spark.sql.catalyst.analysis.RelationResolution
import org.apache.spark.sql.catalyst.catalog.UnresolvedCatalogRelation
import org.apache.spark.sql.catalyst.plans.logical.{LeafNode, LogicalPlan, SubqueryAlias}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.internal.SQLConf

/**
 * The [[BridgedRelationMetadataProvider]] is a [[RelationMetadataProvider]] that just reuses
 * resolved metadata from the [[AnalyzerBridgeState]]. This is used in the single-pass [[Resolver]]
 * to avoid duplicate catalog/table lookups in dual-run mode, so metadata is simply reused from the
 * fixed-point [[Analyzer]] run. We strictly rely on the [[AnalyzerBridgeState]] to avoid any
 * blocking calls here.
 */
class BridgedRelationMetadataProvider(
    override val catalogManager: CatalogManager,
    override val relationResolution: RelationResolution,
    analyzerBridgeState: AnalyzerBridgeState,
    viewResolver: ViewResolver
) extends RelationMetadataProvider {
  override val relationsWithResolvedMetadata = new RelationsWithResolvedMetadata

  /**
   * We update relations on each [[resolve]] call, because relation IDs might have changed.
   * This can happen for the nested views, since catalog name may differ, and expanded table name
   * will differ for the same [[UnresolvedRelation]]. In order to overcome this issue, we use
   * [[viewResolver]]'s context to peek into the most recent context and to only resolve the
   * relations which were created under this same context.
   *
   * See [[ViewResolver.resolve]] for more info on how SQL configs are propagated to nested views).
   */
  override def resolve(unresolvedPlan: LogicalPlan): Unit = {
    updateRelationsWithResolvedMetadata()
  }

  private def updateRelationsWithResolvedMetadata(): Unit = {
    val conf = SQLConf.get
    val firstClass = conf.charVarcharFirstClassTypes
    val keepV2 = conf.getConf(SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS)
    analyzerBridgeState.relationsWithResolvedMetadata.forEach(
      (bridgeRelationId, relationWithResolvedMetadata) => {
        if (viewResolver.getViewResolutionContext
            .flatMap(_.catalogAndNamespace)
            .getOrElse(Seq.empty)
          == bridgeRelationId.catalogAndNamespace &&
          bridgeRelationId.charVarcharFirstClassTypes == firstClass &&
          bridgeRelationId.keepCharVarcharTypesInV2Views == keepV2) {
          relationsWithResolvedMetadata.put(
            relationIdFromUnresolvedRelation(bridgeRelationId.unresolvedRelation),
            visitUnderSubqueryAlias(relationWithResolvedMetadata)({ relation =>
              tryConvertRelation(tryConvertUnresolvedCatalogRelation(relation))
            })
          )
        }
      }
    )
  }

  private def tryConvertUnresolvedCatalogRelation(relation: LogicalPlan): LogicalPlan = {
    relation match {
      case unresolvedCatalogRelation: UnresolvedCatalogRelation =>
        analyzerBridgeState.catalogRelationsWithResolvedMetadata.getOrDefault(
          (unresolvedCatalogRelation,
            SQLConf.get.getConf(SQLConf.FILE_SOURCE_READ_PARTITION_COLUMNS_AS_NULLABLE)),
          unresolvedCatalogRelation)

      case _ =>
        relation
    }
  }

  private def tryConvertRelation(relation: LogicalPlan): LogicalPlan = {
    relation match {
      case leafNode: LeafNode =>
        analyzerBridgeState.getLogicalRelationForHiveRelation(leafNode).getOrElse(leafNode)
      case _ =>
        relation
    }
  }

  private def visitUnderSubqueryAlias(operator: LogicalPlan)(
      visitor: LogicalPlan => LogicalPlan): LogicalPlan = {
    operator match {
      case SubqueryAlias(id, child: LogicalPlan) =>
        SubqueryAlias(id, visitor(child))
      case _ =>
        visitor(operator)
    }
  }

  private[sql] object TestOnly {
    def getRelationsWithResolvedMetadata: RelationsWithResolvedMetadata = {
      relationsWithResolvedMetadata
    }
  }
}
