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

package org.apache.spark.sql.execution.datasources

import java.util.concurrent.atomic.AtomicBoolean

import org.apache.spark.internal.LogKeys
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, ApplyCharTypePaddingHelper, SetOperationCharPadding}
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, AttributeReference, Cast, Expression, NamedExpression, OuterReference, SubExprUtils, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{DeleteFromTable, LogicalPlan,
  OverwriteByExpression, Project, ReplaceData, UnionLoop, View, WriteDelta}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern.{COMMAND, REPLACE_DATA, WRITE_DELTA}
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharReadNormalization, CharVarcharUtils}
import org.apache.spark.sql.connector.catalog.{Table, TableCapability}
import org.apache.spark.sql.connector.write.RowLevelOperationTable
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, ExternalLookupRelation,
  ExtractV2Table}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{BaseRelation, CatalystScan, PrunedFilteredScan, PrunedScan, TableScan}
import org.apache.spark.sql.types.DataType

/**
 * This rule performs string padding for char type.
 *
 * When reading values from column/field of type CHAR(N), right-pad the values to length N, if the
 * read-side padding config is turned on.
 *
 * When comparing char type column/field with string literal or char type column/field,
 * right-pad the shorter one to the longer length.
 */
object ApplyCharTypePadding extends Rule[LogicalPlan] {

  private val readSidePaddingOverrideWarned = new AtomicBoolean(false)
  private val v2TablePadding = TreeNodeTag[Boolean]("v2TablePadding")

  private def warnReadSidePaddingOverride(): Unit = {
    if (readSidePaddingOverrideWarned.compareAndSet(false, true)) {
      logWarning(log"${MDC(LogKeys.CONFIG, SQLConf.READ_SIDE_CHAR_PADDING.key)} is disabled but " +
        log"${MDC(LogKeys.CONFIG2, SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key)} is enabled; " +
        log"read-side CHAR/VARCHAR checks are still applied because standard semantics require " +
        log"a read to observe the value a write would have produced.")
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    // standardSemantics takes precedence over legacy charVarcharAsString.
    val padCharCol = ApplyCharTypePaddingHelper.stringComparisonPadCharCol(conf) match {
      case Some(padCharCol) => padCharCol
      case None => return plan
    }

    if (conf.charVarcharStandardSemantics && !conf.readSideCharPadding) {
      warnReadSidePaddingOverride()
    }

    // A subquery is named after the outer references of its plan, e.g. `exists(c)`, which the
    // analyzer collects when it has resolved the plan. The padding of a comparison can refer to an
    // outer column more than once: an IN that is split refers to its value once per IN, and the
    // padding of a struct refers to the struct once per field and in its NULL check. So while the
    // analyzer resolves the plan of a subquery expression, the comparisons are left to the
    // analysis of the query around the subquery, which pads them after the outer references are
    // collected. The subquery is then named after its comparisons as they are written. The
    // single-pass analyzer, which runs this rule on the plan of each subquery expression before
    // the whole plan, leaves them to its pass over the whole plan too, see `PlanRewriter`. So both
    // analyzers look up the CTEs that a constant subquery in a comparison reads in the whole plan.
    def padComparisons(plan: LogicalPlan): LogicalPlan = {
      if (AnalysisContext.get.isSubqueryPlan) {
        plan
      } else {
        ApplyCharTypePaddingHelper.paddingForStringComparison(plan, padCharCol)
      }
    }

    // fromConf re-reads configs that the checks above already read, so that this rule decides
    // through the same mode resolver as ResolveRowLevelCommandAssignments and the scan-side
    // normalization. That costs up to two in-memory config lookups per analysis; do not inline
    // the old condition to save them.
    CharVarcharReadMode.fromConf(conf) match {
      case Some(mode) =>
        // A DELETE that is not rewritten as a row-level operation does not read its table, so
        // the table is not padded, and the condition gets the padding instead, see
        // padDeleteConditions. Under the flag, eligible V1 file, legacy source, Hive and DSv2
        // batch relations record their read mode so cache lookup sees a stable analyzed plan.
        // The source query of a V1 CTAS, of an INSERT into an InsertableRelation and of INSERT
        // OVERWRITE DIRECTORY is an inner child of its command, and is padded when the command
        // runs and analyzes it; the source query of an INSERT into a file source table is a child
        // of its command, and this rule pads it in the same run.
        val flagOn = conf.getConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED)
        val newPlan = padRelations(plan, mode, scanOwned = flagOn)
        padRowLevelConditions(padDeleteConditions(padComparisons(narrowCharColumns(newPlan))))
      case None =>
        padComparisons(narrowCharColumns(plan))
    }
  }

  /**
   * Set operations of CHAR columns of different lengths have the widest length, see
   * [[SetOperationCharPadding]]. This narrows the values of recursive CTEs and views, whose
   * columns keep shorter lengths, to those lengths.
   */
  private def narrowCharColumns(plan: LogicalPlan): LogicalPlan = {
    if (SetOperationCharPadding.isEnabled) narrowViewColumns(narrowRecursiveTerms(plan)) else plan
  }

  /**
   * The columns of a recursive CTE have the CHAR lengths of its anchor. This narrows values of the
   * recursive term with longer CHAR lengths, such as those of a set operation in it, to them, as
   * [[narrowViewColumns]] does for a view, and pads those with shorter CHAR lengths to them, such
   * as when the anchor is a set operation padded to a longer length than the recursive term reads.
   */
  private def narrowRecursiveTerms(plan: LogicalPlan): LogicalPlan = {
    plan.resolveOperatorsUp {
      case loop: UnionLoop if loop.resolved =>
        val recursion = loop.recursion
        val projectList = recursion.output.zip(loop.anchor.output).map { case (attr, anchorAttr) =>
          (for {
            rawType <- CharVarcharUtils.getValueRawType(attr.dataType, attr.metadata)
            anchorType <- CharVarcharUtils.getValueRawType(anchorAttr.dataType, anchorAttr.metadata)
            narrowed <- narrowToLength(attr, rawType, anchorType, padShorter = true)
          } yield Alias(narrowed, attr.name)(
            qualifier = attr.qualifier,
            explicitMetadata = Some(CharVarcharUtils.withRawType(attr.metadata, anchorType))
          )).getOrElse(attr)
        }
        if (projectList == recursion.output) {
          loop
        } else {
          loop.copy(recursion = Project(projectList, recursion))
        }
    }
  }

  // The value narrowed to the CHAR lengths of `toType`, with the data type of the value. A rebuilt
  // struct loses the metadata of its fields, which holds their raw types.
  private def narrowToLength(
      expr: Expression,
      fromType: DataType,
      toType: DataType,
      padShorter: Boolean = false): Option[Expression] = {
    CharVarcharUtils.narrowCharToLength(expr, fromType, toType, padShorter).map { narrowed =>
      if (narrowed.dataType == expr.dataType) {
        narrowed
      } else {
        Cast(narrowed, expr.dataType, Some(conf.sessionLocalTimeZone))
      }
    }
  }

  /**
   * A view stores the CHAR types of its columns, and keeps them for the values of its query. The
   * stored CHAR length of a column can be shorter than the one of its query, such as for a view of
   * a set operation created before the output had the widest length of its children, which stores
   * the length of the first child, or a view of a table recreated with a longer CHAR column. This
   * narrows the values of such a column back to the stored length, so that comparisons padded to
   * it still match them. The columns keep their expression IDs and metadata.
   *
   * TODO: neither ReadSidePadding nor V2ExpressionBuilder translates the narrowing, so a filter on
   * such a column is not pushed down to the source and does not use its column statistics.
   */
  private def narrowViewColumns(plan: LogicalPlan): LogicalPlan = {
    // The query's column and the types of the casts on it, the innermost first.
    def queryAttr(e: Expression): Option[(Attribute, Seq[DataType])] = e match {
      case a: Attribute => Some((a, Nil))
      case c: Cast => queryAttr(c.child).map { case (a, casts) => (a, casts :+ c.dataType) }
      case _ => None
    }
    plan.resolveOperatorsUp {
      case v @ View(_, _, p @ Project(projectList, _), _) =>
        val newProjectList = projectList.map {
          case a @ Alias(child, _) =>
            (for {
              (attr, casts) <- queryAttr(child)
              // A column whose query has the raw type that the view stores needs no narrowing.
              viewTypeString = CharVarcharUtils.getRawTypeString(a.metadata)
              if viewTypeString.isEmpty ||
                viewTypeString != CharVarcharUtils.getRawTypeString(attr.metadata)
              viewType <- CharVarcharUtils.getValueRawType(a.dataType, a.metadata)
              // The raw type of the query's column after the casts on it: the view's cast to its
              // stored type, and for a v2 view the cast to its stored bound, see
              // ViewResolution.withV2ViewColumnTypes.
              queryType <- casts.foldLeft(
                CharVarcharUtils.getValueRawType(attr.dataType, attr.metadata)) { (rawType, dt) =>
                rawType.flatMap(CharVarcharUtils.rawTypeOfCast(_, dt))
              }
              narrowed <- narrowToLength(child, queryType, viewType)
            } yield a.withNewChildren(Seq(narrowed)).asInstanceOf[Alias]).getOrElse(a)
          case other => other
        }
        if (newProjectList == projectList) {
          v
        } else {
          v.copy(child = p.copy(projectList = newProjectList))
        }
    }
  }

  // FileSourceStrategy handles HadoopFsRelation. Keep the legacy sources below in sync with
  // DataSourceStrategy.apply: only drop the projection if the planned row scan can normalize.
  private def isScanOwned(relation: BaseRelation): Boolean = relation match {
    case _: HadoopFsRelation | _: TableScan | _: PrunedScan | _: PrunedFilteredScan |
        _: CatalystScan => true
    case _ => false
  }

  // With scan-owned reads enabled, scanOwnedRead handles file and legacy source relations.
  // Eligible Hive and DSv2 batch relations record the mode in place. At the start of optimization,
  // PrepareHiveScanRead and PrepareV2ScanRead restore the projection with withReadModeAsProjection
  // unless a direct read can normalize in its scan. Other reads use readSidePadding.
  private def padRelations(
      plan: LogicalPlan,
      mode: CharVarcharReadMode,
      scanOwned: Boolean): LogicalPlan = {
    plan.transformUpWithNewOutput({
      // A relation that records a read mode was analyzed already, and keeps the mode it was
      // analyzed with, whatever the session configs are now. A copy that DeduplicateRelations
      // renews for the second side of a self-join reaches this rule again, and must read the
      // files as the first side does.
      case r: LogicalRelation if r.charVarcharReadMode.isDefined =>
        r -> Nil
      case r: LogicalRelation if scanOwned && isScanOwned(r.relation) &&
          CharVarcharReadNormalization.fromOutput(mode, r.output).isDefined =>
        scanOwnedRead(r, mode)
      case r: LogicalRelation =>
        ApplyCharTypePaddingHelper.readSidePadding(r, () =>
          r.copy(output = r.output.map(CharVarcharUtils.cleanAttrMetadata)))
      // A DSv2 relation that records a read mode was analyzed already, and keeps the mode it was
      // analyzed with, as a LogicalRelation does.
      case r: DataSourceV2Relation if r.charVarcharReadMode.isDefined =>
        r -> Nil
      case r: DataSourceV2Relation =>
        padV2Read(r)
      // A lookup-only table is read through an external lookup join, which evaluates the
      // padding projection on the lookup results.
      case r: ExternalLookupRelation =>
        ApplyCharTypePaddingHelper.readSidePadding(r, () =>
          r.copy(relation = r.relation.copy(
            output = r.relation.output.map(CharVarcharUtils.cleanAttrMetadata))))
      case r: HiveTableRelation if r.charVarcharReadMode.isDefined =>
        r -> Nil
      case r: HiveTableRelation if scanOwned &&
          CharVarcharReadNormalization.fromOutput(mode, r.output).isDefined =>
        r.copy(charVarcharReadMode = Some(mode)) -> Nil
      case r: HiveTableRelation =>
        ApplyCharTypePaddingHelper.readSidePadding(r, () => {
          val cleanedDataCols = r.dataCols.map(CharVarcharUtils.cleanAttrMetadata)
          val cleanedPartCols = r.partitionCols.map(CharVarcharUtils.cleanAttrMetadata)
          r.copy(dataCols = cleanedDataCols, partitionCols = cleanedPartCols)
        })
    }, skipCond = p => p.analyzed || p.isInstanceOf[DeleteFromTable], canGetOutput = _.resolved)
  }

  // The scan reads the mode from the relation and normalizes the values it returns, so the
  // relation needs no projection. This helper handles only file and legacy source relations
  // for which isScanOwned is true.
  private def scanOwnedRead(
      relation: LogicalRelation,
      mode: CharVarcharReadMode): (LogicalPlan, Seq[(Attribute, Attribute)]) = {
    relation.copy(charVarcharReadMode = Some(mode)) -> Nil
  }

  // Row-level operation scans follow the same policy as ordinary batch reads. A column that
  // ResolveRowLevelCommandAssignments cleaned to preserve its stored value has no raw type here.
  private def padV2Read(r: DataSourceV2Relation): (LogicalPlan, Seq[(Attribute, Attribute)]) = {
    r.readPolicy.mode match {
      case None => r -> Nil
      case Some(mode) =>
        def cleanedRelation(): DataSourceV2Relation = {
          val raw = r.copy(output = r.output.map(CharVarcharUtils.cleanAttrMetadata))
          raw.copyTagsFrom(r)
          raw
        }
        // Like the padding of other relations, it keeps the type of the column, which the plan
        // above it was resolved against: under first-class CHAR/VARCHAR typing, a column that the
        // relation keeps as STRING with CHAR/VARCHAR metadata is padded as STRING.
        val (read, mapping) = ApplyCharTypePaddingHelper.readSidePadding(r, cleanedRelation,
          attr => CharVarcharUtils.getRawType(attr.metadata).map { raw =>
            lazy val firstClassTypes = CharVarcharUtils.hasCharVarchar(attr.dataType)
            CharVarcharUtils.addPaddingForScan(attr, raw, mode, firstClassTypes,
              r.readPolicy.trustNestedNotNull)
          }.getOrElse(attr))
        read match {
          // Rebuilding a nullable struct can widen its fields' nullability or drop their
          // metadata. Keep the projection if a bare relation would expose a different schema;
          // its source attributes must still describe the captured table for refresh.
          case p: Project if r.readPolicy.inScan &&
              r.table.capabilities().contains(TableCapability.BATCH_READ) &&
              p.schema == r.schema =>
            val scanned = r.copy(charVarcharReadMode = Some(mode))
            scanned.copyTagsFrom(r)
            scanned -> Nil
          case p: Project =>
            p.copyTagsFrom(r)
            p.setTagValue(v2TablePadding, true)
            p -> mapping
          case _ => r -> Nil
        }
    }
  }

  /** Only the analyzer's table padding projection, not a cached query's own SELECT list. */
  private[sql] def stripV2TablePadding(plan: LogicalPlan): LogicalPlan = plan match {
    case p @ Project(_, r: DataSourceV2Relation) if p.containsTag(v2TablePadding) => r
    case other => other
  }

  /** Rebuild a whole-table cache against its new schema with the original analysis policy. */
  private[sql] def refreshedTableRead(r: DataSourceV2Relation, table: Table): LogicalPlan = {
    val refreshed = r.copy(table = table, output = r.outputForRefreshedTable(table),
      charVarcharReadMode = None)
    refreshed.copyTagsFrom(r)
    val read = padV2Read(refreshed)._1
    read.setAnalyzed()
    read
  }

  /**
   * The plan that analysis builds for `relation` when the scan does not normalize: the relation
   * without its read mode, below the padding projection of that mode. The projection keeps the
   * attributes of the relation, so the plan can replace the relation in a plan above it. A
   * relation without a read mode is returned as it is.
   */
  private[sql] def withReadModeAsProjection(relation: LogicalRelation): LogicalPlan = {
    relation.charVarcharReadMode match {
      case Some(mode) =>
        val projectList = relation.output.map { attr =>
          CharVarcharUtils.getRawType(attr.metadata).map { rawType =>
            CharVarcharUtils.addPaddingForScan(
              attr, rawType, mode, CharVarcharUtils.hasCharVarchar(attr.dataType),
              CharVarcharUtils.trustsNestedNotNull(conf)) match {
              case ne: NamedExpression => ne
              case other =>
                Alias(other, attr.name)(
                  exprId = attr.exprId, explicitMetadata = Some(attr.metadata))
            }
          }.getOrElse(attr)
        }
        Project(projectList, relation.copy(
          output = relation.output.map(CharVarcharUtils.cleanAttrMetadata),
          charVarcharReadMode = None))
      case None => relation
    }
  }

  private[sql] def withReadModeAsProjection(relation: HiveTableRelation): LogicalPlan = {
    relation.charVarcharReadMode match {
      case Some(mode) =>
        // The optimizer must not equate the raw input to a check with its result, for example
        // when inferring IS NOT NULL. Only normalized columns need fresh input IDs; all output
        // IDs stay unchanged for consumers of the analyzed relation (including outer references).
        val rawTypes = relation.readNormalization.toSeq.flatMap(_.columns)
          .map(c => c.ordinal -> c.rawType).toMap
        val (rawOutput, projectList) = relation.output.zipWithIndex.map { case (attr, ordinal) =>
          val cleaned = CharVarcharUtils.cleanAttrMetadata(attr)
          rawTypes.get(ordinal) match {
            case Some(rawType) =>
              val raw = cleaned.newInstance()
              val value = CharVarcharUtils.addPaddingForScan(
                raw, rawType, mode, CharVarcharUtils.hasCharVarchar(attr.dataType),
                relation.readNormalization.forall(_.trustNestedNotNull))
              raw -> Alias(value, attr.name)(exprId = attr.exprId, qualifier = attr.qualifier,
                explicitMetadata = Some(attr.metadata))
            case None => cleaned -> attr
          }
        }.unzip
        val (data, parts) = rawOutput.splitAt(relation.dataCols.size)
        val raw = relation.copy(dataCols = data, partitionCols = parts, charVarcharReadMode = None)
        raw.copyTagsFrom(relation)
        Project(projectList, raw)
      case None => relation
    }
  }

  /**
   * A DELETE that is not rewritten as a row-level operation, and an overwrite by expression such
   * as `INSERT INTO ... REPLACE WHERE`, delete with filters translated from their condition, which
   * the data source compares with the stored values. To match what a read of the table returns,
   * the condition evaluates the read-side padding of the columns itself, after its comparisons are
   * padded. The data source can only delete with such a filter if it supports the padding, e.g.
   * `CHAR_READ_SIDE_PADDING`, or, with V1 filters, the IN or equality that `PredicateUtils.toV1`
   * converts it into.
   */
  private def padDeleteConditions(plan: LogicalPlan): LogicalPlan = {
    plan.resolveOperatorsWithPruning(_.containsPattern(COMMAND)) {
      case d: DeleteFromTable => d.copy(condition = padRawTypedColumns(d.condition))
      // Under standard semantics, the read-side check of the columns cannot be translated to a
      // filter, so the overwrite keeps comparing the stored values.
      case o: OverwriteByExpression if !conf.charVarcharStandardSemantics &&
          !conf.getConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_OVERWRITE_CONDITION) =>
        o.copy(deleteExpr = padRawTypedColumns(o.deleteExpr))
    }
  }

  private def padRawTypedColumns(condition: Expression): Expression = condition.transform {
    // the padded value refers to the attribute without the raw type and is not padded again
    case attr: AttributeReference if CharVarcharUtils.getRawType(attr.metadata).isDefined =>
      CharVarcharUtils.addPaddingForScan(attr).transform {
        case a: AttributeReference => CharVarcharUtils.cleanAttrMetadata(a)
      }
  }

  /**
   * The conditions of a row-level write are not evaluated on top of the padded read in its query:
   * they are pushed down to the scan and to metadata-only deletes, and they select the groups to
   * read at runtime. To compare padded values with the padded literals and columns, as the read
   * does, they must apply the padding of the target columns themselves.
   */
  private def padRowLevelConditions(plan: LogicalPlan): LogicalPlan = {
    plan.resolveOperatorsWithPruning(_.containsAnyPattern(REPLACE_DATA, WRITE_DELTA)) {
      case rd: ReplaceData =>
        val paddings = targetColumnPaddings(rd.query)
        rd.copy(
          condition = padColumns(rd.condition, paddings),
          groupFilterCondition = rd.groupFilterCondition.map(padColumns(_, paddings)))
      case wd: WriteDelta =>
        val paddings = targetColumnPaddings(wd.query)
        wd.copy(
          condition = padColumns(wd.condition, paddings),
          groupFilterCondition = wd.groupFilterCondition.map(padColumns(_, paddings)))
    }
  }

  // Maps the stored and the padded attribute of each padded target column to the padded value.
  // A condition can refer to either one. The read-side padding rewrites the attributes a node
  // references. A `ReplaceData` references every column its projections read, and the row
  // projection of a group-based DELETE reads every data column, so a group-based DELETE refers to
  // the padded alias. A delta-based DELETE does not output the column and keeps the stored one.
  // The aliases of the padding keep the raw type, unlike the new values that an UPDATE also
  // projects directly on top of the read relation.
  private def targetColumnPaddings(query: LogicalPlan): AttributeMap[Expression] = {
    AttributeMap(query.collect {
      case r @ ExtractV2Table(_: RowLevelOperationTable) if r.readNormalization.isDefined =>
        // The query references normalized values. The connector and the runtime group filter
        // instead evaluate the command condition against stored values.
        val norm = r.readNormalization.get
        norm.columns.map { column =>
          val attr = r.output(column.ordinal)
          attr -> CharVarcharUtils.addPaddingForScan(CharVarcharUtils.cleanAttrMetadata(attr),
            column.rawType, norm.mode, r.readPolicy.firstClassTypes, norm.trustNestedNotNull)
        }
      case Project(projectList, r @ ExtractV2Table(_: RowLevelOperationTable))
          if r.charVarcharReadMode.isEmpty =>
        projectList.collect {
          case alias: Alias if hasRawType(alias) =>
            val padded = alias.child.transform {
              case attr: AttributeReference => CharVarcharUtils.cleanAttrMetadata(attr)
            }
            (alias.toAttribute +: alias.child.references.toSeq).map(_ -> padded)
        }.flatten
    }.flatten)
  }

  private def hasRawType(expr: NamedExpression): Boolean = {
    CharVarcharUtils.getRawType(expr.metadata).isDefined
  }

  private def padColumns(cond: Expression, paddings: AttributeMap[Expression]): Expression = {
    // The padded value refers to the attribute without the raw type, which is not padded again.
    def isPadded(attr: AttributeReference): Boolean = paddings.contains(attr) && hasRawType(attr)

    def pad(expr: Expression): Expression = expr match {
      case attr: AttributeReference if isPadded(attr) =>
        paddings(attr)

      // The analyzer pads the subqueries it resolves, but the group filter subquery of a MERGE is
      // built from a resolved source, which only gets its read-side padding here. `apply` leaves
      // a subquery that is already padded unchanged: its relations no longer have the raw type,
      // and its padded comparisons are not padded again. The outer attributes are collected again
      // from the new plan, because they may refer to the padded alias. Unlike the analyzer, which
      // collects them before it pads the comparisons of a subquery, this collects them after the
      // padding, so they can list an outer column more than once, e.g. once per IN of a split IN;
      // that does not matter, as these subqueries name no column.
      case subquery: SubqueryExpression =>
        val newPlan = apply(subquery.plan).transformAllExpressionsWithSubqueries {
          case OuterReference(attr: AttributeReference) if isPadded(attr) =>
            paddings(attr).transform { case a: AttributeReference => OuterReference(a) }
        }
        subquery.withNewPlan(newPlan).withNewOuterAttrs(SubExprUtils.getOuterReferences(newPlan))

      case other =>
        other.mapChildren(pad)
    }

    pad(cond)
  }
}
