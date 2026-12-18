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

package org.apache.spark.sql.execution.datasources.v2

import scala.annotation.tailrec

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, AttributeReference, AttributeSet, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.expressions.codegen.CodeGenerator
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, RowLevelWrite, SubqueryAlias, WriteDelta}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.DATA_SOURCE_V2_NORMALIZED_READ
import org.apache.spark.sql.catalyst.util.CharVarcharReadMode.Padding
import org.apache.spark.sql.catalyst.util.RowDeltaUtils.UPDATE_OPERATION
import org.apache.spark.sql.connector.write.RowLevelOperationTable
import org.apache.spark.sql.types.{AtomicType, BinaryType, StringType, StructType}

/**
 * Keep the analyzed table bare for cache lookup. Only materialize its normalized columns in the
 * scan for an unfiltered read of the whole row in source order. Otherwise restore the ordinary
 * projection before optimizing any consumer. A CHAR filter moved below that projection carries
 * the read-side padding into V2 predicate pushdown, just as on a read analyzed with the projection.
 * Omitting it can change which rows reach a Spark expression or an external Row encoder.
 */
private[sql] class PrepareV2ScanRead(allowDirectRead: () => Boolean) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(DATA_SOURCE_V2_NORMALIZED_READ) ||
        (isDirectRead(plan) && conf.optimizerExcludedRules.forall(_.trim.isEmpty) &&
          allowDirectRead())) {
      plan
    } else {
      plan.transformDownWithSubqueriesAndPruning(
        _.containsPattern(DATA_SOURCE_V2_NORMALIZED_READ)) {
        case write: RowLevelWrite => restoreOperationRead(write)
        case r: DataSourceV2Relation => r.withReadModeAsProjection
      }
    }
  }

  // The write's predicates already contain the target's padding expressions, for pushdown and
  // runtime group selection on stored values. Unlike consumers of the write query, they must
  // refer to the raw inputs of the restored projection, including in correlated subqueries.
  private def restoreOperationRead(write: RowLevelWrite): LogicalPlan = {
    val rawAttrs = Seq.newBuilder[(Attribute, Attribute)]
    val query = write.query.transformWithPruning(
      _.containsPattern(DATA_SOURCE_V2_NORMALIZED_READ)) {
      case r: DataSourceV2Relation if r.table.isInstanceOf[RowLevelOperationTable] =>
        r.withReadModeAsProjection match {
          case p @ Project(_, raw: DataSourceV2Relation) =>
            rawAttrs ++= r.output.zip(raw.output).filter { case (a, b) => a.exprId != b.exprId }
            p
          case other => other
        }
    }
    if (query eq write.query) {
      write
    } else {
      write.withNewQuery(query).rewriteAttrs(AttributeMap(rawAttrs.result()))
    }
  }

  @tailrec
  private def unalias(plan: LogicalPlan): LogicalPlan = plan match {
    case alias: SubqueryAlias => unalias(alias.child)
    case other => other
  }

  // Inspect the entire consumer, not just the subtree directly above the scan: e.g. a Sample
  // above a simple projection can skip evaluation of its checked columns in whole-stage codegen.
  private def isDirectRead(plan: LogicalPlan): Boolean = unalias(plan) match {
    case r: DataSourceV2Relation => canNormalize(r)
    case w: WriteDelta if w.condition == TrueLiteral => isWholeRowUpdate(w)
    case p: Project if p.projectList.forall(_.isInstanceOf[AttributeReference]) =>
      unalias(p.child) match {
        case r: DataSourceV2Relation if canNormalize(r) =>
          // A scan normalizes by copying a whole returned row. A connector need not honor
          // pruning, and fetching even an ordinary, unselected column can raise an error.
          r.output.map(_.exprId) == p.output.map(_.exprId)
        case _ => false
      }
    case _ => false
  }

  // An unconditional delta UPDATE that copies every column in source order only adds a constant
  // operation tag. It has no predicate to push or assignment that could skip or reorder a read.
  // Limit this to padding; the connector's actual layout is checked by withConfirmedScanRead.
  private def isWholeRowUpdate(write: WriteDelta): Boolean = {
    @tailrec
    def value(e: Expression): Expression = e match {
      case a: Alias => value(a.child)
      case other => other
    }
    write.query match {
      case p @ Project(op +: cols, Filter(TrueLiteral, r: DataSourceV2Relation)) =>
        r.charVarcharReadMode.contains(Padding) && canNormalize(r) &&
          value(op) == Literal(UPDATE_OPERATION) && write.references == AttributeSet(p.output) &&
          cols.size == r.output.size &&
          cols.zip(r.output).forall { case (col, attr) => value(col).semanticEquals(attr) }
      case _ => false
    }
  }

  private def canNormalize(r: DataSourceV2Relation): Boolean =
    r.charVarcharReadMode.isDefined && PrepareV2ScanRead.supportsSchema(r.schema)
}

private[v2] object PrepareV2ScanRead {
  // A fused Project can evaluate later columns before copying a nested value into the output.
  // Even an unchecked column can then change which lazy getter fails first. Only admit whole
  // rows of strings, byte arrays and primitive scalars, whose writes need no further getters.
  def supportsSchema(schema: StructType): Boolean = schema.forall(_.dataType match {
    case _: StringType | BinaryType => true
    case t: AtomicType => CodeGenerator.isPrimitiveType(t)
    case _ => false
  })
}
