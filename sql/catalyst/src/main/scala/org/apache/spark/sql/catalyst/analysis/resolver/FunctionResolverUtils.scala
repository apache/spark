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

import org.apache.spark.sql.catalyst.analysis.{
  FunctionResolution,
  ResolvedStar,
  RoutedSqlJsonStarOwner,
  Star,
  UnresolvedDataFrameStar,
  UnresolvedFunction,
  UnresolvedStar
}
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf

/**
 * Trait with utility methods shared between [[FunctionResolver]] and
 * [[HigherOrderFunctionResolver]].
 */
trait FunctionResolverUtils {
  protected def expressionResolver: ExpressionResolver
  protected def functionResolution: FunctionResolution
  protected def conf: SQLConf

  private val scopes = expressionResolver.getNameScopes

  /**
   * Expand all star expressions in arguments. Separately handles 2 cases with count function:
   *  - `count(*)` is replaced with `count(1)`. See [[normalizeCountExpression]]
   *
   *  - `count(table.*)` throws an exception if the flag
   *    [[SQLConf.ALLOW_STAR_WITH_SINGLE_TABLE_IDENTIFIER_IN_COUNT]] is false.
   *    (see [[assertSingleTableStarNotInCountFunction]])
   *    It is done to avoid confusion since `count(*)` and `count(table.*)` would produce
   *    different results:
   *    - `count(*)` returns the number of rows
   *    - `count(table.*)` returns the number of rows where all columns are not null. It's the same
   *    behavior as if explicitly listing all columns of the table in count.
   *
   * Returns [[UnresolvedFunction]] without any star expressions in arguments.
   */
  protected def handleStarInArguments(
      unresolvedFunction: UnresolvedFunction): UnresolvedFunction = {
    val functionContainsDirectStarInArguments =
      unresolvedFunction.arguments.exists(ExpressionResolver.isStarLike)

    // Distinct-agnostic probe for the builtin `count`. Lazy so only the count(*)/count(tbl.*) paths
    // pay for the (possibly external) lookup; reused by the rewrite and the single-table guard.
    lazy val resolvesToCountBuiltin =
      functionResolution.functionNameResolvesToBuiltin(unresolvedFunction.nameParts, "count")

    if (!functionContainsDirectStarInArguments) {
      unresolvedFunction
    } else {
      // Resolve the routed SQL/JSON owner once and mirror the fixed-point analyzer.
      functionResolution.selectRoutedSqlJsonDirectStarOwner(unresolvedFunction.nameParts) match {
        case RoutedSqlJsonStarOwner.RejectStockBuiltin =>
          throw QueryCompilationErrors.invalidStarUsageError(
            s"expression `${unresolvedFunction.prettyName}`",
            extractStar(unresolvedFunction.arguments))
        case RoutedSqlJsonStarOwner.BindShadowOwner(candidate) =>
          unresolvedFunction.copy(
            arguments = expressionResolver.expandStarExpressions(unresolvedFunction.arguments),
            boundOwner = Some(candidate))
        case RoutedSqlJsonStarOwner.NoBinding =>
          if (!unresolvedFunction.isDistinct && resolvesToCountBuiltin &&
              hasSingleSimpleStarArgument(unresolvedFunction)) {
            // Resolve `df("*")` by plan id first, so an unknown or ambiguous plan id fails like in
            // the fixed-point Analyzer instead of being replaced with `count(1)`.
            unresolvedFunction.arguments match {
              case Seq(unresolvedDataFrameStar: UnresolvedDataFrameStar) =>
                scopes.current.planIdTargetRegistry.resolveStar(unresolvedDataFrameStar)
              case _ =>
            }
            normalizeCountExpression(unresolvedFunction)
          } else {
            assertSingleTableStarNotInCountFunction(unresolvedFunction, resolvesToCountBuiltin)
            unresolvedFunction.copy(
              arguments = expressionResolver.expandStarExpressions(unresolvedFunction.arguments)
            )
          }
      }
    }
  }

  /**
   * Check if the given unresolved function has one `*` as argument. Usually used to detect cases
   * where `count(*)` should be replaced with `count(1)`.
   *
   * Returns True for [[ResolvedStar]], [[UnresolvedStar]] without specified target, and
   * [[UnresolvedDataFrameStar]] (`df("*")`).
   *
   * Note that it's False even for other implementation of [[Star]] trait, for example
   * [[UnresolvedStarExceptOrReplace]] (`* except ...`) or [[UnresolvedStar]] with specified
   * target (`table.*`).
   */
  private def hasSingleSimpleStarArgument(unresolvedFunction: UnresolvedFunction): Boolean =
    unresolvedFunction.arguments match {
      case Seq(UnresolvedStar(None)) => true
      case Seq(_: ResolvedStar) => true
      case Seq(_: UnresolvedDataFrameStar) => true
      case _ => false
    }

  private def extractStar(expressions: Seq[Expression]): Seq[Star] =
    expressions.filter(ExpressionResolver.isStarLike).map(ExpressionResolver.asStarForError)

  /**
   * Method used to replace the `count(*)` function with `count(1)` function. Resolution of the
   * `count(*)` is done in the following way:
   *  - SQL: It is done during the construction of the AST (in [[AstBuilder]]).
   *  - Dataframes: It is done during the analysis phase and that's why we need to do it here.
   */
  private def normalizeCountExpression(
      unresolvedFunction: UnresolvedFunction): UnresolvedFunction = {
    unresolvedFunction.copy(
      arguments = Seq(Literal(1)),
      filter = unresolvedFunction.filter
    )
  }

  /**
   * Throws an exception according to [[SQLConf.ALLOW_STAR_WITH_SINGLE_TABLE_IDENTIFIER_IN_COUNT]].
   *
   * See [[handleStarInArguments]]
   */
  private def assertSingleTableStarNotInCountFunction(
      unresolvedFunction: UnresolvedFunction,
      resolvesToCountBuiltin: Boolean): Unit = {
    if (!conf.allowStarWithSingleTableIdentifierInCount &&
      resolvesToCountBuiltin &&
      unresolvedFunction.arguments.length == 1) {
      unresolvedFunction.arguments.head match {
        case star: UnresolvedStar if scopes.current.isStarQualifiedByTable(star) =>
          throw QueryCompilationErrors
            .singleTableStarInCountNotAllowedError(star.target.get.mkString("."))
        case _ =>
      }
    }
  }
}
