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

import java.util.regex.{Pattern, PatternSyntaxException}

import scala.util.Random

import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, BaseGroupingSets, Expression, ExpressionWithRandomSeed, Generator, LambdaFunction, Literal, NamedExpression, NamedLambdaVariable, PredicateHelper, RuntimeReplaceable, SubqueryExpression, Unevaluable, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.ExpressionWithRandomSeed.AUTO_SEED_TAG
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{EXPRESSION_WITH_RANDOM_SEED, UNRESOLVED_COLUMNS}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types.{BooleanType, StringType}

/**
 * Expands [[UnresolvedColumns]], the `COLUMNS(...)` expression, in the select list and the WHERE
 * clause.
 *
 * A select item or WHERE conjunct that contains COLUMNS is replaced with one copy per matching
 * input column, in input order, with each COLUMNS replaced by that column. A select item that is
 * only COLUMNS keeps the column names, like a star. The copies of a WHERE conjunct are combined
 * with AND. All COLUMNS in one select item or conjunct must match the same columns.
 *
 * COLUMNS in other clauses is left in place, and `CheckAnalysis` reports it.
 *
 * COLUMNS matches the child's output when it expands, which can be an analyzer iteration or more
 * after parsing. Rules that add columns under an operator, such as `ExtractGenerator` and the
 * time window rules, wait for [[hasPendingColumns]] to be false.
 */
object ResolveColumnsExpression extends Rule[LogicalPlan] with PredicateHelper {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUpWithPruning(
    _.containsPattern(UNRESOLVED_COLUMNS), ruleId) {
    case p: LogicalPlan if !p.childrenResolved => p

    case p: Project if hasColumns(p.projectList) =>
      p.copy(projectList = expandSelectList(p.projectList, p.child))

    case a: Aggregate if hasColumns(a.aggregateExpressions) =>
      if (a.groupingExpressions.exists(hasSelectListOrdinal(_, a.aggregateExpressions))) {
        throw QueryCompilationErrors.columnsExpressionWithGroupByOrdinalError(
          collectColumns(a.aggregateExpressions).head)
      }
      a.copy(aggregateExpressions = expandSelectList(a.aggregateExpressions, a.child))

    case f: Filter if hasColumns(Seq(f.condition)) =>
      val conjuncts = splitConjunctivePredicates(f.condition).map { conjunct =>
        if (hasColumns(Seq(conjunct))) expand(conjunct, f.child) else Some(Seq(conjunct))
      }
      if (conjuncts.forall(_.isDefined)) {
        f.copy(condition = conjuncts.flatMap(_.get).reduce(And))
      } else {
        f
      }
  }

  /** Whether the operator's own expressions hold a COLUMNS that is not expanded yet. */
  def hasPendingColumns(plan: LogicalPlan): Boolean =
    plan.containsPattern(UNRESOLVED_COLUMNS) && hasColumns(plan.expressions)

  // `exists` does not look into subquery plans, which the analyzer resolves on their own.
  private def hasColumns(exprs: Seq[Expression]): Boolean =
    exprs.exists(_.exists(_.isInstanceOf[UnresolvedColumns]))

  /**
   * Whether a GROUP BY expression is or holds an ordinal into the select list, which would refer
   * to the list after the expansion, as for a star. A pipe AGGREGATE ordinal points at an entry
   * that refers to an input column, so it is allowed.
   */
  private def hasSelectListOrdinal(e: Expression, aggregates: Seq[NamedExpression]): Boolean =
    e match {
      case UnresolvedOrdinal(i) =>
        i < 1 || i > aggregates.length ||
          !aggregates(i - 1).isInstanceOf[UnresolvedPipeAggregateOrdinal]
      case g: BaseGroupingSets => g.children.exists(hasSelectListOrdinal(_, aggregates))
      case _ => false
    }

  private def collectColumns(exprs: Seq[Expression]): Seq[UnresolvedColumns] =
    exprs.flatMap(_.collect { case c: UnresolvedColumns => c })

  private def expandSelectList(
      items: Seq[NamedExpression],
      child: LogicalPlan): Seq[NamedExpression] = items.flatMap {
    case item if !hasColumns(Seq(item)) => Seq(item)
    case item @ (_: Alias | _: MultiAlias) =>
      throw QueryCompilationErrors.columnsExpressionWithAliasError(item)
    case item @ UnresolvedAlias(columns: UnresolvedColumns, _) =>
      matchingColumns(columns, child).getOrElse(Seq(item))
    case item @ UnresolvedAlias(expr, aliasFunc) =>
      expand(expr, child).map(_.map(UnresolvedAlias(_, aliasFunc))).getOrElse(Seq(item))
    case item => Seq(item)
  }

  /**
   * Returns one copy of `expr` per column that its COLUMNS match, or None if a COLUMNS argument
   * is not resolved yet.
   */
  private def expand(expr: Expression, child: LogicalPlan): Option[Seq[Expression]] = {
    val matches = collectColumns(Seq(expr)).map(matchingColumns(_, child))
    if (matches.exists(_.isEmpty)) {
      None
    } else {
      // A struct field from `COLUMNS(s.*)` is an alias; use the field itself in the expression.
      val columns = matches.map(_.get.map {
        case a: Alias => a.child
        case e => e
      })
      val first = columns.head
      if (columns.exists(c => c.length != first.length ||
          c.zip(first).exists { case (a, b) => !a.semanticEquals(b) })) {
        throw QueryCompilationErrors.columnsExpressionDifferentColumnsError(expr)
      }
      Some(first.zipWithIndex.map { case (column, i) =>
        val copy = expr.transformWithPruning(_.containsPattern(UNRESOLVED_COLUMNS)) {
          case _: UnresolvedColumns => column
        }
        // Give each copy its own random seed.
        if (i == 0) copy else withNewAutoSeeds(copy)
      })
    }
  }

  private lazy val random = new Random()

  // A seed the user wrote, such as rand(42), is kept.
  private def withNewAutoSeeds(expr: Expression): Expression =
    expr.transformWithPruning(_.containsPattern(EXPRESSION_WITH_RANDOM_SEED)) {
      case e: ExpressionWithRandomSeed if e.getTagValue(AUTO_SEED_TAG).isDefined =>
        ExpressionWithRandomSeed.withAutoSeed(e, random.nextLong())
    }

  /**
   * Returns the input columns that `columns` matches, or None if its argument is not resolved
   * yet.
   */
  private def matchingColumns(
      columns: UnresolvedColumns,
      child: LogicalPlan): Option[Seq[NamedExpression]] = {
    val matched = (columns.star, columns.selector) match {
      case (Some(star), _) => Some(withPosition(columns)(star.expand(child, conf.resolver)))
      case (_, Some(lambda: LambdaFunction)) if lambda.resolved =>
        Some(matchLambda(columns, lambda, child.output))
      case (_, Some(regex)) if regex.resolved => Some(matchRegex(columns, regex, child.output))
      case _ => None
    }
    if (matched.exists(_.isEmpty)) {
      throw QueryCompilationErrors.columnsExpressionNoMatchingColumnsError(columns)
    }
    matched
  }

  private def matchLambda(
      columns: UnresolvedColumns,
      lambda: LambdaFunction,
      output: Seq[Attribute]): Seq[Attribute] = {
    val condition = replaceRuntimeReplaceable(lambda.function)
    // The condition is evaluated here, so it must be evaluable.
    val invalid = lambda.dataType != BooleanType || !lambda.deterministic ||
      lambda.references.nonEmpty || condition.exists {
        case _: AggregateExpression | _: WindowExpression | _: Generator |
             _: SubqueryExpression | _: Unevaluable => true
        case _ => false
      }
    if (invalid) {
      throw QueryCompilationErrors.invalidColumnsExpressionLambdaError(columns)
    }
    val parameter = lambda.arguments.head.asInstanceOf[NamedLambdaVariable]
    output.filter { attr =>
      val predicate = condition.transform {
        case v: NamedLambdaVariable if v.exprId == parameter.exprId => Literal(attr.name)
      }
      predicate.eval() == true
    }
  }

  private def matchRegex(
      columns: UnresolvedColumns,
      regex: Expression,
      output: Seq[Attribute]): Seq[Attribute] = {
    val value = regex.dataType match {
      case _: StringType if regex.foldable => evaluate(regex)
      case _ => null
    }
    if (value == null) {
      throw QueryCompilationErrors.invalidColumnsExpressionArgumentError(columns, regex)
    }
    val flags = if (conf.caseSensitiveAnalysis) 0 else Pattern.CASE_INSENSITIVE
    val pattern = try {
      Pattern.compile(value.toString, flags)
    } catch {
      case _: PatternSyntaxException =>
        throw QueryCompilationErrors.invalidColumnsExpressionRegexError(columns, value.toString)
    }
    output.filter(attr => pattern.matcher(attr.name).matches())
  }

  private def evaluate(expr: Expression): Any = replaceRuntimeReplaceable(expr).eval()

  // A runtime replaceable expression, such as `left`, cannot be evaluated directly.
  private def replaceRuntimeReplaceable(expr: Expression): Expression =
    expr.transform { case r: RuntimeReplaceable => r.replacement }
}
