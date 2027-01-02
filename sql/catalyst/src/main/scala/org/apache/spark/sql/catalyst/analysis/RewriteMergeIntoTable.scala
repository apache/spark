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

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeReference, AttributeSet, Cast, EvalOnlyWhen, Exists, Expression, ExprUtils, IsNotNull, Literal, MetadataAttribute, MonotonicallyIncreasingID, Or, OuterReference, PredicateHelper, SubqueryExpression, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.Literal.{FalseLiteral, TrueLiteral}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.{ComputeCurrentTime, ConstantFolding, ReplaceExpressions, SpecialDatetimeValues}
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, JoinType, LeftAnti, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, DeleteAction, ExposesMetadataColumns, Filter, HintInfo, InsertAction, InsertOnlyMerge, Join, JoinHint, LogicalPlan, MergeAction, MergeIntoTable, MergeRows, NO_BROADCAST_AND_REPLICATION, Project, ReplaceData, UpdateAction, WriteDelta}
import org.apache.spark.sql.catalyst.plans.logical.MergeRows.{Copy, Delete, Discard, Insert, Instruction, Keep, ROW_ID, Split, Update}
import org.apache.spark.sql.catalyst.trees.TreePattern.{CURRENT_LIKE, MERGE_INTO_TABLE, WINDOW_EXPRESSION}
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, MetadataColumnHelper}
import org.apache.spark.sql.catalyst.util.RowDeltaUtils.{COPY_OPERATION, INSERT_OPERATION, OPERATION_COLUMN, UPDATE_OPERATION}
import org.apache.spark.sql.connector.catalog.SupportsRowLevelOperations
import org.apache.spark.sql.connector.write.{RowLevelOperationTable, SupportsDelta}
import org.apache.spark.sql.connector.write.RowLevelOperation.Command.MERGE
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, ExtractV2Table}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BooleanType, CharType, DataType, IntegerType, MapType, NullType, StringType, StructType}
import org.apache.spark.util.Utils

/**
 * A rule that rewrites MERGE operations using plans that operate on individual or groups of rows.
 *
 * This rule assumes the commands have been fully resolved and all assignments have been aligned.
 */
object RewriteMergeIntoTable extends RewriteRowLevelCommand with PredicateHelper {

  private final val ROW_FROM_SOURCE = "__row_from_source"
  private final val ROW_FROM_TARGET = "__row_from_target"

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsWithPruning(
    _.containsPattern(MERGE_INTO_TABLE)) {
    // aligned is false when schema evolution is pending (see ResolveRowLevelCommandAssignments)
    case m @ MergeIntoTable(aliasedTable, source, cond, matchedActions, notMatchedActions,
        notMatchedBySourceActions, _, _) if m.resolved && m.rewritable && m.aligned &&
        matchedActions.isEmpty && notMatchedBySourceActions.isEmpty =>

      EliminateSubqueryAliases(aliasedTable) match {
        case r: DataSourceV2Relation =>
          checkNoGeneratedColumns(r, MERGE)
          validateMergeIntoConditions(m)

          val dataNotMatchedActions = removeMetadataAssignments(notMatchedActions)
          val query = dataNotMatchedActions match {
            case Seq(insertAction: InsertAction) =>
              buildSingleInsertOnlyMergeQuery(r, source, cond, insertAction)
            case actions =>
              val joinPlan = Join(source, r, LeftAnti, Some(cond), JoinHint.NONE)
              buildInsertOnlyMergeRows(r, joinPlan, actions)
          }

          InsertOnlyMerge(r, query, m.output)

        case _ =>
          m
      }

    case m @ MergeIntoTable(aliasedTable, source, cond, matchedActions, notMatchedActions,
        notMatchedBySourceActions, _, _) if m.resolved && m.rewritable && m.aligned =>
      EliminateSubqueryAliases(aliasedTable) match {
        case r @ ExtractV2Table(tbl: SupportsRowLevelOperations) =>
          checkNoGeneratedColumns(r, MERGE)
          validateMergeIntoConditions(m)
          val dataMatchedActions = removeMetadataAssignments(matchedActions)
          val dataNotMatchedActions = removeMetadataAssignments(notMatchedActions)
          val dataNotMatchedBySourceActions = removeMetadataAssignments(notMatchedBySourceActions)
          val table = buildOperationTable(tbl, MERGE, r.options)
          table.operation match {
            case _: SupportsDelta =>
              buildWriteDeltaPlan(
                r, table, source, cond, dataMatchedActions,
                dataNotMatchedActions, dataNotMatchedBySourceActions, m.output)
            case _ =>
              buildReplaceDataPlan(
                r, table, source, cond, dataMatchedActions,
                dataNotMatchedActions, dataNotMatchedBySourceActions, m.output)
          }

        case _ =>
          m
      }
  }

  // the aligned assignments of UPDATE and INSERT actions may include the metadata columns that
  // AddMetadataColumns adds to the target table (see RewriteRowLevelCommand)
  private def removeMetadataAssignments(actions: Seq[MergeAction]): Seq[MergeAction] = {
    actions.map {
      case update @ UpdateAction(_, assignments, _) =>
        update.copy(assignments = removeMetadataAssignments(assignments, isSelfAssignment))
      case insert @ InsertAction(_, assignments) =>
        insert.copy(assignments = removeMetadataAssignments(assignments, isNullAssignment))
      case other =>
        other
    }
  }

  // aligning INSERT assignments assigns null to each nullable column that has no value or default
  // inserted rows are passed to the writer without metadata, so such an assignment changes nothing
  private def isNullAssignment(assignment: Assignment): Boolean = assignment.value match {
    case Literal(null, _) | Alias(Literal(null, _), _) => true
    case _ => false
  }

  /**
   * Builds an append query, optionally keeping expressions with failing constants in MergeRows.
   *
   * Keep the source filter when a retained condition would expose failable ON or source
   * expressions to additional rows. Failed values can still use MergeRows after that filter.
   * Otherwise, retain failed folds in MergeRows and push eligible conjuncts below the anti join.
   */
  private def buildSingleInsertOnlyMergeQuery(
      relation: DataSourceV2Relation,
      source: LogicalPlan,
      cond: Expression,
      insertAction: InsertAction): LogicalPlan = {
    val probeEnabled = canProbeSingleInsertAction(insertAction)
    val (pushedCondition, remainingCondition) = if (probeEnabled) {
      splitInsertCondition(insertAction.condition, source)
    } else {
      (insertAction.condition, None)
    }
    val checkedValues = insertAction.assignments.map { assignment =>
      if (probeEnabled) {
        tryFoldInsertOnlyMergeExpression(assignment.value, isCondition = false).map(_.expression)
      } else {
        Some(assignment.value)
      }
    }

    // Keep filtering before the join so rejected rows do not fail source casts.
    // With current user 'alice', this excludes Bob's code = 'n/a' before casting:
    // MERGE INTO t USING (SELECT CAST(code AS BIGINT) AS id, owner FROM raw) s
    // ON t.id = s.id
    // WHEN NOT MATCHED
    //   AND IF(s.owner IS NULL, 1 DIV 0 = 1, s.owner = lower(current_user())) THEN
    //   INSERT (id) VALUES (s.id);
    val preserveSourceFilter = remainingCondition.nonEmpty &&
      (!ExprUtils.canEvaluateUnconditionally(cond) || source.exists { plan =>
        plan.expressions.exists(e => !ExprUtils.canEvaluateUnconditionally(trimAliases(e)))
      })
    val sourceCondition = if (preserveSourceFilter) insertAction.condition else pushedCondition
    val filteredSource = sourceCondition.map { insertCond =>
      Filter(toBooleanCondition(insertCond), source)
    }.getOrElse(source)
    val joinPlan = Join(filteredSource, relation, LeftAnti, Some(cond), JoinHint.NONE)
    val assignments = insertAction.assignments.zip(checkedValues).map {
      case (assignment, checked) => assignment.copy(value = checked.getOrElse(assignment.value))
    }

    val retainedCondition = if (preserveSourceFilter) None else remainingCondition
    if (retainedCondition.isEmpty && checkedValues.forall(_.isDefined)) {
      val projectList = assignments.map(_.value).zip(relation.output).map { case (expr, attr) =>
        Alias(expr, attr.name)()
      }
      Project(projectList, joinPlan)
    } else {
      val action = insertAction.copy(
        condition = retainedCondition,
        assignments = assignments)
      buildInsertOnlyMergeRows(relation, joinPlan, Seq(action))
    }
  }

  /**
   * Whether probing a single INSERT preserves its analysis and UDF evaluation guards.
   *
   * Subquery and window values need Project during analysis. Python and external UDFs
   * in values or conditions are lifted below MergeRows, where they would run before their guards.
   */
  private def canProbeSingleInsertAction(action: InsertAction): Boolean = {
    conf.getConf(SQLConf.MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED) &&
      !SubqueryExpression.hasSubquery(action) &&
      !action.containsPattern(WINDOW_EXPRESSION) &&
      !action.assignments.exists(a => EvalOnlyWhen.hasLiftedUDF(a.value)) &&
      !action.condition.exists(EvalOnlyWhen.hasLiftedUDF) &&
      !conf.optimizerExcludedRules.exists(
        Utils.stringToSeq(_).contains(ConstantFolding.ruleName))
  }

  /**
   * Probes each INSERT conjunct once and splits source predicates from those kept in MergeRows.
   *
   * Source filters also run for matched rows, so rejected conjuncts stay above the anti join.
   * Passing conjuncts before the first rejection can filter the source. Later conjuncts can move
   * only when splitMovable proves they can be evaluated ahead of the rejected ones without
   * failing. Retain the others in written order.
   */
  private def splitInsertCondition(
      condition: Option[Expression],
      source: LogicalPlan): (Option[Expression], Option[Expression]) = {
    val conjuncts = condition.toSeq.flatMap(splitConjunctivePredicates)
    val checked = conjuncts.map { conjunct =>
      (conjunct, tryFoldInsertOnlyMergeExpression(conjunct, isCondition = true))
    }
    val (leading, following) = checked.span { case (_, result) => result.isDefined }
    // Judge movement with prepared forms while keeping analyzed expressions in the plan.
    val prepared = following.flatMap { case (_, result) => result.map(_.prepared) }
    val (movable, _) = splitMovable(prepared, Seq(source), afterBarrier = true)
    val movableSet = movable.toSet
    val (pushable, remaining) = following.partition { case (_, result) =>
      result.exists(folded => movableSet.contains(folded.prepared))
    }
    val pushed = (leading ++ pushable).flatMap { case (_, result) => result.map(_.expression) }
    val retained = remaining.map { case (original, _) => original }

    // Preserve the analyzed AND grouping when all conjuncts are unchanged.
    def rebuild(parts: Seq[Expression]): Option[Expression] = {
      if (parts.corresponds(conjuncts)((part, original) => original.fastEquals(part))) condition
      else parts.reduceLeftOption(And)
    }

    (rebuild(pushed), rebuild(retained))
  }

  private def buildInsertOnlyMergeRows(
      relation: DataSourceV2Relation,
      joinPlan: LogicalPlan,
      actions: Seq[MergeAction]): MergeRows = {
    val instructions = actions.map {
      case InsertAction(cond, assignments) =>
        Keep(Insert, toBooleanCondition(cond.getOrElse(TrueLiteral)), assignments.map(_.value))
      case other =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3053",
          messageParameters = Map("other" -> other.toString))
    }

    // Only unmatched source rows that select an action are appended to the table.
    MergeRows(
      isSourceRowPresent = TrueLiteral,
      isTargetRowPresent = FalseLiteral,
      matchedInstructions = Nil,
      notMatchedInstructions = instructions,
      notMatchedBySourceInstructions = Nil,
      checkCardinality = false,
      output = generateExpandOutput(dataAttrs(relation), instructions.flatMap(_.outputs)),
      joinPlan)
  }

  // NULL (VOID) conditions select no rows, but Filter and MergeRows predicates require BOOLEAN.
  private def toBooleanCondition(condition: Expression): Expression = condition.dataType match {
    case NullType => Cast(condition, BooleanType)
    case _ => condition
  }

  private case class FoldedInsertExpression(expression: Expression, prepared: Expression)

  /**
   * Probes optimizer folding and reuses complete, stable literal folds.
   *
   * Later optimizer rewrites, including those for NULLIF and BETWEEN, may expose failing constants
   * that this check cannot see. SpecialDatetimeValues eagerly evaluates strings cast to DATE,
   * TIMESTAMP or TIMESTAMP_NTZ before constant folding. Constant arguments evaluated during code
   * generation can also fail before any row selects the clause.
   */
  private def tryFoldInsertOnlyMergeExpression(
      expression: Expression,
      isCondition: Boolean): Option[FoldedInsertExpression] = {
    try {
      val replaced = ReplaceExpressions.replace(expression)
      val withCurrentTime = ComputeCurrentTime.applyForExpression(replaced)
      val rewritten = SpecialDatetimeValues.applyForExpression(withCurrentTime)
      val failed = java.util.Collections.newSetFromMap(
        new java.util.IdentityHashMap[Expression, java.lang.Boolean]())
      val folded = ConstantFolding.constantFolding(rewritten, failed = failed)
      if ((isCondition || withCurrentTime.containsPattern(CURRENT_LIKE)) && (!failed.isEmpty ||
          folded.exists(_.containsTag(ConstantFolding.FAILED_TO_EVALUATE)))) {
        None
      } else {
        // Current-like string folds in conditions stay eager to preserve scan filtering.
        // Keep analysis-time wrappers and the optimizer's shared snapshot of query-time values.
        prepareCurrentLikeFolds(folded, keepStringFolds = isCondition).map { prepared =>
          val planned = folded match {
            case literal: Literal if rewritten.fastEquals(replaced) => literal
            case alias @ Alias(_: Literal, _) if rewritten.fastEquals(replaced) => alias
            case _ => expression
          }
          FoldedInsertExpression(planned, prepared)
        }
      }
    } catch {
      case NonFatal(e) =>
        logDebug("Keeping MergeRows for insert-only MERGE because expression preparation " +
          "or constant folding failed.", e)
        None
    }
  }

  private def prepareCurrentLikeFolds(
      expression: Expression,
      keepStringFolds: Boolean): Option[Expression] = {
    var hasUnsafeFold = false
    // Stand-ins describe what becomes a literal during optimization, only for movement checks.
    // String-only containers can be intermediate steps of a string-valued fold in a condition.
    val prepared = expression.transformUpWithPruning(_.containsPattern(CURRENT_LIKE)) {
      case current if current.children.isEmpty =>
        Literal.create(null, current.dataType)
      case e if e.foldable =>
        if (!e.isTotal && !(keepStringFolds && isStringOnlyType(e.dataType))) {
          hasUnsafeFold = true
        }
        Literal.create(null, e.dataType)
    }
    if (hasUnsafeFold) None else Some(prepared)
  }

  private def isStringOnlyType(dataType: DataType): Boolean = dataType match {
    case _: StringType => true
    case ArrayType(elementType, _) => isStringOnlyType(elementType)
    case MapType(keyType, valueType, _) => isStringOnlyType(keyType) && isStringOnlyType(valueType)
    case struct: StructType => struct.fields.forall(field => isStringOnlyType(field.dataType))
    case _ => false
  }

  // build a rewrite plan for sources that support replacing groups of data (e.g. files, partitions)
  private def buildReplaceDataPlan(
      relation: DataSourceV2Relation,
      operationTable: RowLevelOperationTable,
      source: LogicalPlan,
      cond: Expression,
      matchedActions: Seq[MergeAction],
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction],
      output: Seq[Attribute]): ReplaceData = {

    // resolve all required metadata attrs that may be used for grouping data on write
    // for instance, JDBC data source may cluster data by shard/host before writing
    val metadataAttrs = resolveRequiredMetadataAttrs(relation, operationTable.operation)

    // construct a read relation and include all required metadata columns
    // as well as metadata columns referenced in the condition or actions
    // carried over rows contain all read metadata columns, so every instruction must produce them
    // in the same order, where the metadata columns of the target table come first (see dataAttrs)
    val actions = matchedActions ++ notMatchedActions ++ notMatchedBySourceActions
    val referencedMetadataAttrs = resolveReferencedMetadataAttrs(relation, cond +: actions)
    val targetMetadataAttrs = relation.output.filter { attr =>
      MetadataAttribute.isValid(attr.metadata)
    }
    val readMetadataAttrs = dedupAttrs(
      targetMetadataAttrs ++ metadataAttrs ++ referencedMetadataAttrs)
    val readRelation = buildRelationWithAttrs(relation, operationTable, readMetadataAttrs)

    val checkCardinality = shouldCheckCardinality(matchedActions)

    // use left outer join if there is no NOT MATCHED action, unmatched source rows can be discarded
    // use full outer join in all other cases, unmatched source rows may be needed
    val joinType = if (notMatchedActions.isEmpty) LeftOuter else FullOuter
    val joinPlan = join(readRelation, source, joinType, cond, checkCardinality)

    val mergeRowsPlan = buildReplaceDataMergeRowsPlan(
      readRelation, joinPlan, matchedActions, notMatchedActions,
      notMatchedBySourceActions, readMetadataAttrs, checkCardinality)

    // predicates that can be used to filter the target table (planning):
    // - without NOT MATCHED BY SOURCE clauses, target rows that don't satisfy the ON condition
    //   match no action and are simply carried over, so the ON condition can filter the target
    // - if every NOT MATCHED BY SOURCE clause is conditional, a target row can be skipped only
    //   if it satisfies neither the ON condition nor any of those conditions, so the filter is
    //   their disjunction; the ON condition takes part through the strongest target-only
    //   predicate it implies (which may itself be a disjunction), as a disjunction that
    //   references the source is not a valid filter for the target table
    // - an unconditional NOT MATCHED BY SOURCE clause matches any target row and disables this
    // - so does a disjunction that references a CHAR column, see `referencesCharColumn`
    val pushableCond = if (notMatchedBySourceActions.isEmpty) {
      cond
    } else if (notMatchedBySourceActions.exists(_.condition.isEmpty)) {
      TrueLiteral
    } else {
      val targetCond = extractPredicatesWithinOutputSet(cond, readRelation.outputSet)
        .getOrElse(TrueLiteral)
      val targetFilter = (targetCond +: notMatchedBySourceActions.flatMap(_.condition)).reduce(Or)
      if (referencesCharColumn(targetFilter)) TrueLiteral else targetFilter
    }

    // predicates of the ON condition can be used to filter the target table at runtime
    // only if there is no NOT MATCHED BY SOURCE clause
    val groupFilterCond = if (notMatchedBySourceActions.isEmpty && groupFilterEnabled) {
      Some(toGroupFilterCondition(relation, source, cond))
    } else {
      None
    }

    // build a plan to replace read groups in the table
    val writeRelation = relation.copy(table = operationTable)
    val projections = buildReplaceDataProjections(mergeRowsPlan, dataAttrs(relation), metadataAttrs)
    ReplaceData(
      writeRelation, pushableCond, mergeRowsPlan, relation, projections, output, groupFilterCond)
  }

  private def buildReplaceDataMergeRowsPlan(
      targetTable: LogicalPlan,
      joinPlan: LogicalPlan,
      matchedActions: Seq[MergeAction],
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction],
      metadataAttrs: Seq[Attribute],
      checkCardinality: Boolean): MergeRows = {

    // target records that were read but did not match any MATCHED or NOT MATCHED BY SOURCE actions
    // must be copied over and included in the new state of the table as groups are being replaced
    // that's why an extra unconditional instruction that would produce the original row is added
    // as the last MATCHED and NOT MATCHED BY SOURCE instruction
    // this logic is specific to data sources that replace groups of data
    val carryoverRowsOutput = Literal(COPY_OPERATION) +: targetTable.output
    val keepCarryoverRowsInstruction = Keep(Copy, TrueLiteral, carryoverRowsOutput)

    val matchedInstructions = matchedActions.map { action =>
      toInstruction(action, metadataAttrs)
    } :+ keepCarryoverRowsInstruction

    val notMatchedInstructions = notMatchedActions.map { action =>
      toInstruction(action, metadataAttrs)
    }

    val notMatchedBySourceInstructions = notMatchedBySourceActions.map { action =>
      toInstruction(action, metadataAttrs)
    } :+ keepCarryoverRowsInstruction

    val rowFromSourceAttr = resolveAttrRef(ROW_FROM_SOURCE, joinPlan)
    val rowFromTargetAttr = resolveAttrRef(ROW_FROM_TARGET, joinPlan)

    val outputs = matchedInstructions.flatMap(_.outputs) ++
      notMatchedInstructions.flatMap(_.outputs) ++
      notMatchedBySourceInstructions.flatMap(_.outputs)

    val operationTypeAttr = AttributeReference(OPERATION_COLUMN, IntegerType, nullable = false)()
    val attrs = operationTypeAttr +: targetTable.output

    MergeRows(
      isSourceRowPresent = IsNotNull(rowFromSourceAttr),
      isTargetRowPresent = IsNotNull(rowFromTargetAttr),
      matchedInstructions = matchedInstructions,
      notMatchedInstructions = notMatchedInstructions,
      notMatchedBySourceInstructions = notMatchedBySourceInstructions,
      checkCardinality = checkCardinality,
      output = generateExpandOutput(attrs, outputs),
      joinPlan)
  }

  // converts a MERGE condition into an EXISTS subquery for runtime filtering
  private def toGroupFilterCondition(
      relation: DataSourceV2Relation,
      source: LogicalPlan,
      cond: Expression): Expression = {

    // the condition may also refer to metadata columns of the target table
    val relationAttrs = AttributeSet(relation.output ++ relation.metadataOutput)
    val condWithOuterRefs = cond transformUp {
      case attr: Attribute if relationAttrs.contains(attr) => OuterReference(attr)
      case other => other
    }
    val outerRefs = condWithOuterRefs.collect {
      case OuterReference(e) => e
    }
    // the condition may refer to source metadata columns that are not in the source output
    // AddMetadataColumns adds them to the source in the join but does not reach this subquery
    val sourceMetadataAttrs =
      AttributeSet(source.metadataOutput).intersect(cond.references) -- source.outputSet
    val filterSource = if (sourceMetadataAttrs.isEmpty) {
      source
    } else {
      addMetadataAttrs(source, sourceMetadataAttrs)
    }
    Exists(Filter(condWithOuterRefs, filterSource), outerRefs)
  }

  // adds the given metadata attributes to the output of a plan like AddMetadataColumns does
  private def addMetadataAttrs(plan: LogicalPlan, attrs: AttributeSet): LogicalPlan = {
    plan match {
      case r: ExposesMetadataColumns if r.metadataOutput.exists(attrs.contains) =>
        r.withMetadataColumns()
      case p: Project if p.metadataOutput.exists(attrs.contains) =>
        val newAttrs = p.metadataOutput.filter(a => attrs.contains(a) && !p.outputSet.contains(a))
        val newProject = p.copy(
          projectList = p.projectList ++ newAttrs.map(_.markAsAllowAnyAccess()),
          child = addMetadataAttrs(p.child, attrs))
        newProject.copyTagsFrom(p)
        newProject
      case _ =>
        plan.withNewChildren(plan.children.map(addMetadataAttrs(_, attrs)))
    }
  }

  // checks whether the given condition references a column whose type contains CHAR
  // CHAR columns are padded on read by ApplyCharTypePadding, which runs after this rule, but the
  // condition pushed to the target table keeps referencing the stored value while the literals
  // it is compared with get padded; if CHAR values are stored without padding (e.g. written with
  // spark.sql.legacy.charVarcharAsString or by another engine), such a condition can skip groups
  // with rows that the rest of the plan would match
  private def referencesCharColumn(cond: Expression): Boolean = {
    cond.references.exists { attr =>
      CharVarcharUtils.getRawType(attr.metadata).exists { rawType =>
        rawType.existsRecursively(_.isInstanceOf[CharType])
      }
    }
  }

  // build a rewrite plan for sources that support row deltas
  private def buildWriteDeltaPlan(
      relation: DataSourceV2Relation,
      operationTable: RowLevelOperationTable,
      source: LogicalPlan,
      cond: Expression,
      matchedActions: Seq[MergeAction],
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction],
      output: Seq[Attribute]): WriteDelta = {

    val operation = operationTable.operation.asInstanceOf[SupportsDelta]

    // resolve all needed attrs (e.g. row ID and any required metadata attrs)
    val rowAttrs = dataAttrs(relation)
    val rowIdAttrs = resolveRowIdAttrs(relation, operation)
    val metadataAttrs = resolveRequiredMetadataAttrs(relation, operation)

    // construct a read relation and include all required metadata columns
    // as well as metadata columns referenced in the condition or actions
    val actions = matchedActions ++ notMatchedActions ++ notMatchedBySourceActions
    val referencedMetadataAttrs = resolveReferencedMetadataAttrs(relation, cond +: actions)
    val readRelation = buildRelationWithAttrs(
      relation, operationTable, metadataAttrs ++ referencedMetadataAttrs, rowIdAttrs)

    // if there is no NOT MATCHED BY SOURCE clause, predicates of the ON condition that
    // reference only the target table can be pushed down
    val (filteredReadRelation, joinCond) = if (notMatchedBySourceActions.isEmpty) {
      pushDownTargetPredicates(readRelation, cond)
    } else {
      (readRelation, cond)
    }

    val checkCardinality = shouldCheckCardinality(matchedActions)

    val joinType = chooseWriteDeltaJoinType(notMatchedActions, notMatchedBySourceActions)
    val joinPlan = join(filteredReadRelation, source, joinType, joinCond, checkCardinality)

    val mergeRowsPlan = buildWriteDeltaMergeRowsPlan(
      readRelation, joinPlan, matchedActions, notMatchedActions,
      notMatchedBySourceActions, rowIdAttrs, checkCardinality,
      operation.representUpdateAsDeleteAndInsert)

    // build a plan to write the row delta to the table
    val writeRelation = relation.copy(table = operationTable)
    val projections = buildWriteDeltaProjections(mergeRowsPlan, rowAttrs, rowIdAttrs, metadataAttrs)
    val groupFilterCond = if (notMatchedBySourceActions.isEmpty && groupFilterEnabled) {
      Some(toGroupFilterCondition(relation, source, cond))
    } else {
      None
    }
    WriteDelta(writeRelation, cond, mergeRowsPlan, relation, projections, output, groupFilterCond)
  }

  private def chooseWriteDeltaJoinType(
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction]): JoinType = {

    val unmatchedTargetRowsRequired = notMatchedBySourceActions.nonEmpty
    val unmatchedSourceRowsRequired = notMatchedActions.nonEmpty

    if (unmatchedTargetRowsRequired && unmatchedSourceRowsRequired) {
      FullOuter
    } else if (unmatchedTargetRowsRequired) {
      LeftOuter
    } else if (unmatchedSourceRowsRequired) {
      RightOuter
    } else {
      Inner
    }
  }

  private def buildWriteDeltaMergeRowsPlan(
      targetTable: DataSourceV2Relation,
      joinPlan: LogicalPlan,
      matchedActions: Seq[MergeAction],
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction],
      rowIdAttrs: Seq[Attribute],
      checkCardinality: Boolean,
      splitUpdates: Boolean): MergeRows = {

    val (metadataAttrs, rowAttrs) = targetTable.output.partition { attr =>
      MetadataAttribute.isValid(attr.metadata)
    }

    val originalRowIdValues = if (splitUpdates) {
      Seq.empty
    } else {
      // original row ID values must be preserved and passed back to the table to encode updates
      // if there are any assignments to row ID attributes, add extra columns for original values
      val updateAssignments = (matchedActions ++ notMatchedBySourceActions).flatMap {
        case UpdateAction(_, assignments, _) => assignments
        case _ => Nil
      }
      buildOriginalRowIdValues(rowIdAttrs, updateAssignments)
    }

    val matchedInstructions = matchedActions.map { action =>
      toInstruction(action, rowAttrs, rowIdAttrs, metadataAttrs, originalRowIdValues, splitUpdates)
    }

    val notMatchedInstructions = notMatchedActions.map { action =>
      toInstruction(action, rowAttrs, rowIdAttrs, metadataAttrs, originalRowIdValues, splitUpdates)
    }

    val notMatchedBySourceInstructions = notMatchedBySourceActions.map { action =>
      toInstruction(action, rowAttrs, rowIdAttrs, metadataAttrs, originalRowIdValues, splitUpdates)
    }

    val rowFromSourceAttr = resolveAttrRef(ROW_FROM_SOURCE, joinPlan)
    val rowFromTargetAttr = resolveAttrRef(ROW_FROM_TARGET, joinPlan)

    val outputs = matchedInstructions.flatMap(_.outputs) ++
      notMatchedInstructions.flatMap(_.outputs) ++
      notMatchedBySourceInstructions.flatMap(_.outputs)

    val operationTypeAttr = AttributeReference(OPERATION_COLUMN, IntegerType, nullable = false)()
    val originalRowIdAttrs = originalRowIdValues.map(_.toAttribute)
    val attrs = Seq(operationTypeAttr) ++ targetTable.output ++ originalRowIdAttrs

    MergeRows(
      isSourceRowPresent = IsNotNull(rowFromSourceAttr),
      isTargetRowPresent = IsNotNull(rowFromTargetAttr),
      matchedInstructions = matchedInstructions,
      notMatchedInstructions = notMatchedInstructions,
      notMatchedBySourceInstructions = notMatchedBySourceInstructions,
      checkCardinality = checkCardinality,
      output = generateExpandOutput(attrs, outputs),
      joinPlan)
  }

  private def pushDownTargetPredicates(
      targetTable: LogicalPlan,
      cond: Expression): (LogicalPlan, Expression) = {

    val predicates = splitConjunctivePredicates(cond)
    val (targetPredicates, joinPredicates) = predicates.partition { predicate =>
      predicate.references.subsetOf(targetTable.outputSet)
    }
    val targetCond = targetPredicates.reduceOption(And).getOrElse(TrueLiteral)
    val joinCond = joinPredicates.reduceOption(And).getOrElse(TrueLiteral)
    (Filter(targetCond, targetTable), joinCond)
  }

  private def join(
      targetTable: LogicalPlan,
      source: LogicalPlan,
      joinType: JoinType,
      joinCond: Expression,
      checkCardinality: Boolean): LogicalPlan = {

    // project an extra column to check if a target row exists after the join
    // if needed, project a synthetic row ID used to perform the cardinality check later
    val rowFromTarget = Alias(TrueLiteral, ROW_FROM_TARGET)()
    val targetTableProjExprs = if (checkCardinality) {
      val rowId = Alias(MonotonicallyIncreasingID(), ROW_ID)()
      targetTable.output ++ Seq(rowFromTarget, rowId)
    } else {
      targetTable.output :+ rowFromTarget
    }
    val targetTableProj = Project(targetTableProjExprs, targetTable)

    // project an extra column to check if a source row exists after the join
    val rowFromSource = Alias(TrueLiteral, ROW_FROM_SOURCE)()
    val sourceTableProjExprs = source.output :+ rowFromSource
    val sourceTableProj = Project(sourceTableProjExprs, source)

    // the cardinality check prohibits broadcasting and replicating the target table
    // all matches for a particular target row must be in one partition
    val joinHint = if (checkCardinality) {
      JoinHint(leftHint = Some(HintInfo(Some(NO_BROADCAST_AND_REPLICATION))), rightHint = None)
    } else {
      JoinHint.NONE
    }
    Join(targetTableProj, sourceTableProj, joinType, Some(joinCond), joinHint)
  }

  // skip the cardinality check in these cases:
  // - no MATCHED actions
  // - there is only one MATCHED action and it is an unconditional DELETE
  private def shouldCheckCardinality(matchedActions: Seq[MergeAction]): Boolean = {
    matchedActions match {
      case Nil => false
      case Seq(DeleteAction(None)) => false
      case _ => true
    }
  }

  // converts a MERGE action into an instruction on top of the joined plan for group-based plans
  private def toInstruction(action: MergeAction, metadataAttrs: Seq[Attribute]): Instruction = {
    val condition = toBooleanCondition(action.condition.getOrElse(TrueLiteral))
    action match {
      case UpdateAction(_, assignments, _) =>
        val rowValues = assignments.map(_.value)
        val metadataValues = nullifyMetadataOnUpdate(metadataAttrs)
        val output = Seq(Literal(UPDATE_OPERATION)) ++ rowValues ++ metadataValues
        Keep(Update, condition, output)

      case DeleteAction(_) =>
        Discard(condition)

      case InsertAction(_, assignments) =>
        val rowValues = assignments.map(_.value)
        val metadataValues = metadataAttrs.map(attr => Literal(null, attr.dataType))
        val output = Seq(Literal(INSERT_OPERATION)) ++ rowValues ++ metadataValues
        Keep(Insert, condition, output)

      case other =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3052",
          messageParameters = Map("other" -> other.toString))
    }
  }

  // converts a MERGE action into an instruction on top of the joined plan for delta-based plans
  private def toInstruction(
      action: MergeAction,
      rowAttrs: Seq[Attribute],
      rowIdAttrs: Seq[Attribute],
      metadataAttrs: Seq[Attribute],
      originalRowIdValues: Seq[Alias],
      splitUpdates: Boolean): Instruction = {

    val condition = toBooleanCondition(action.condition.getOrElse(TrueLiteral))
    action match {
      case UpdateAction(_, assignments, _) if splitUpdates =>
        val output = deltaDeleteOutput(rowAttrs, rowIdAttrs, metadataAttrs, originalRowIdValues)
        val otherOutput = deltaReinsertOutput(assignments, metadataAttrs, originalRowIdValues)
        Split(condition, output, otherOutput)

      case UpdateAction(_, assignments, _) =>
        val output = deltaUpdateOutput(assignments, metadataAttrs, originalRowIdValues)
        Keep(Update, condition, output)

      case DeleteAction(_) =>
        val output = deltaDeleteOutput(rowAttrs, rowIdAttrs, metadataAttrs, originalRowIdValues)
        Keep(Delete, condition, output)

      case InsertAction(_, assignments) =>
        val output = deltaInsertOutput(assignments, metadataAttrs, originalRowIdValues)
        Keep(Insert, condition, output)

      case other =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3052",
          messageParameters = Map("other" -> other.toString))
    }
  }

  private def validateMergeIntoConditions(merge: MergeIntoTable): Unit = {
    checkMergeIntoCondition("SEARCH", merge.mergeCondition)
    val actions = merge.matchedActions ++ merge.notMatchedActions ++ merge.notMatchedBySourceActions
    actions.foreach {
      case DeleteAction(Some(cond)) => checkMergeIntoCondition("DELETE", cond)
      case UpdateAction(Some(cond), _, _) => checkMergeIntoCondition("UPDATE", cond)
      case InsertAction(Some(cond), _) => checkMergeIntoCondition("INSERT", cond)
      case _ => // OK
    }
    actions.flatMap(_.condition).foreach { cond =>
      if (cond.dataType != BooleanType && cond.dataType != NullType) {
        throw QueryCompilationErrors.nonBooleanMergeCondition(cond)
      }
    }
    actions.foreach {
      case UpdateAction(_, assignments, _) => checkMergeIntoValues("UPDATE", assignments)
      case InsertAction(_, assignments) => checkMergeIntoValues("INSERT", assignments)
      case _ => // OK
    }
  }

  private def checkMergeIntoCondition(condName: String, cond: Expression): Unit = {
    if (!cond.deterministic) {
      throw QueryCompilationErrors.nonDeterministicMergeCondition(condName, cond)
    }

    if (SubqueryExpression.hasSubquery(cond)) {
      throw QueryCompilationErrors.subqueryNotAllowedInMergeCondition(condName, cond)
    }

    if (cond.exists(_.isInstanceOf[AggregateExpression])) {
      throw QueryCompilationErrors.aggregationNotAllowedInMergeCondition(condName, cond)
    }
  }

  private def checkMergeIntoValues(actionName: String, assignments: Seq[Assignment]): Unit = {
    assignments.foreach { assignment =>
      val windowAggExprs = assignment.value.collect {
        case WindowExpression(ae: AggregateExpression, _) => ae
      }.toSet
      assignment.value.find {
        case ae: AggregateExpression => !windowAggExprs.contains(ae)
        case _ => false
      }.foreach { aggExpr =>
        throw QueryCompilationErrors.aggregationNotAllowedInMergeValue(actionName, aggExpr)
      }
    }
  }
}
