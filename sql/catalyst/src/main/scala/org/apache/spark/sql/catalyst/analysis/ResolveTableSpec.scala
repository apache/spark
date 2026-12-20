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

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.optimizer.ComputeCurrentTime
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.COMMAND
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, MapType, StructType}

/**
 * This object is responsible for processing unresolved table specifications in commands with
 * OPTIONS lists. The parser produces such lists as maps from strings to unresolved expressions.
 * After otherwise resolving such expressions in the analyzer, here we convert them to resolved
 * table specifications wherein these OPTIONS list values are represented as strings instead, for
 * convenience.
 */
object ResolveTableSpec extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    val preparedPlan = if (SQLConf.get.legacyEvalCurrentTime && plan.containsPattern(COMMAND)) {
      AnalysisHelper.allowInvokingTransformsInAnalyzer {
        ComputeCurrentTime(ResolveTimeZone(plan))
      }
    } else {
      plan
    }

    preparedPlan.resolveOperatorsWithPruning(_.containsAnyPattern(COMMAND), ruleId) {
      case t: CreateTable =>
        resolveTableSpec(t, t.tableSpec, s => t.copy(tableSpec = s))
      case t: CreateTableAsSelect =>
        resolveTableSpec(t, t.tableSpec, s => t.copy(tableSpec = s))
      case t: ReplaceTable =>
        resolveTableSpec(t, t.tableSpec, s => t.copy(tableSpec = s))
      case t: ReplaceTableAsSelect =>
        resolveTableSpec(t, t.tableSpec, s => t.copy(tableSpec = s))
    }
  }

  /** Helper method to resolve the table specification within a logical plan. */
  private def resolveTableSpec(
      input: LogicalPlan,
      tableSpec: TableSpecBase,
      withNewSpec: TableSpecBase => LogicalPlan): LogicalPlan = {
    val resolvedSpec = resolveTableSpec(tableSpec)
    if (resolvedSpec eq tableSpec) input else withNewSpec(resolvedSpec)
  }

  /** Resolves a table specification after its expressions have been analyzed. */
  def resolveTableSpec(tableSpec: TableSpecBase): TableSpecBase = tableSpec match {
    // Check this before `childrenResolved`: `ResolveSubquery` skips these commands, so a subquery
    // may never resolve. One that needs no resolution would be dropped by `toV2Constraint` or
    // evaluated as an option value below.
    case u: UnresolvedTableSpec if SubqueryExpression.hasSubquery(u) =>
      u.constraints.foreach {
        case check: CheckConstraint => check.failIfContainsSubquery()
        case _ =>
      }
      u.optionExpression.options.foreach {
        case (key, value) if SubqueryExpression.hasSubquery(value) =>
          throw QueryCompilationErrors.optionMustBeConstant(key)
        case _ =>
      }
      tableSpec
    case u: UnresolvedTableSpec if u.childrenResolved =>
      val newOptions: Seq[(String, String)] = u.optionExpression.options.map {
        case (key: String, null) =>
          (key, null)
        case (key: String, value: Expression) =>
          val newValue: String = try {
            val dt = value.dataType
            value match {
              case Literal(null, _) =>
                null
              case _
                if dt.isInstanceOf[ArrayType] ||
                  dt.isInstanceOf[StructType] ||
                  dt.isInstanceOf[MapType] =>
                throw QueryCompilationErrors.optionMustBeConstant(key)
              case _ if LoadFileContent.readsFile(value) =>
                // The tasks read files, not the analyzer.
                throw QueryCompilationErrors.optionMustBeConstant(key)
              case _ =>
                val result = value.eval()
                Literal(result, dt).toString
            }
          } catch {
            case e @ (_: SparkThrowable | _: java.lang.RuntimeException) =>
              throw QueryCompilationErrors.optionMustBeConstant(key, Some(e))
          }
          (key, newValue)
      }

      u.constraints.foreach {
        case check: CheckConstraint =>
          if (!check.child.deterministic) {
            check.child.failAnalysis(
              errorClass = "NON_DETERMINISTIC_CHECK_CONSTRAINT",
              messageParameters = Map("checkCondition" -> check.condition)
            )
          }
          check.child.collectFirst {
            case e @ (_: AggregateExpression | _: Grouping | _: GroupingID |
                _: WindowExpression | _: WindowFunction) => e
          }.foreach { call =>
            call.failAnalysis(
              errorClass = "AGGREGATE_OR_WINDOW_FUNCTION_IN_CHECK_CONSTRAINT",
              messageParameters = Map("checkCondition" -> check.condition)
            )
          }
          check.child.collectFirst { case g: Generator => g }.foreach { generator =>
            generator.failAnalysis(
              errorClass = "GENERATOR_IN_CHECK_CONSTRAINT",
              messageParameters = Map("checkCondition" -> check.condition)
            )
          }
          check.failIfCallsUserDefinedFunction()
        case _ =>
      }

      val newTableSpec = TableSpec(
        properties = u.properties,
        provider = u.provider,
        options = newOptions.toMap,
        location = u.location,
        comment = u.comment,
        collation = u.collation,
        serde = u.serde,
        external = u.external,
        constraints = u.constraints.map(_.toV2Constraint))
      newTableSpec
    case _ =>
      tableSpec
  }
}
