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

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis.{
  AnsiGetDateFieldOperationsTypeCoercion,
  AnsiStringPromotionTypeCoercion,
  AnsiTypeCoercion,
  BooleanEqualityTypeCoercion,
  CollationTypeCoercion,
  DecimalPrecisionTypeCoercion,
  DivisionTypeCoercion,
  FileCastCoercion,
  IntegralDivisionTypeCoercion,
  StackTypeCoercion,
  StringLiteralTypeCoercion,
  StringPromotionTypeCoercion,
  TypeCoercion
}
import org.apache.spark.sql.catalyst.expressions.{Cast, Expression}
import org.apache.spark.sql.catalyst.trees.CurrentOrigin.withOrigin

/**
 * [[CoercesExpressionTypes]] is extended by resolvers that need to apply type coercion.
 * `ansiTransformations` and `nonAnsiTransformations` may be overridden with custom transformation
 * lists.
 */
trait CoercesExpressionTypes extends SQLConfHelper with ResolverMetricTracker {
  protected val ansiTransformations: CoercesExpressionTypes.Transformations =
    CoercesExpressionTypes.DEFAULT_ANSI_TYPE_COERCION_TRANSFORMATIONS
  protected val nonAnsiTransformations: CoercesExpressionTypes.Transformations =
    CoercesExpressionTypes.DEFAULT_NON_ANSI_TYPE_COERCION_TRANSFORMATIONS

  /**
   * Coerces the expression types by applying necessary transformations on the expression
   * and its children. Because fixed-point sometimes resolves type coercion in multiple passes, we
   * apply each provided transformation twice, cyclically, to ensure that types are resolved. For
   * example in a query like:
   *
   * {{{ SELECT '1' + '1' }}}
   *
   * fixed-point analyzer requires two passes to resolve types.
   *
   * In the end, we apply [[DefaultCollationTypeCoercion]].
   * See [[DefaultCollationTypeCoercion]] doc for more info.
   *
   * Additionally, we copy the tags and origin in case the call to this method didn't come from
   * [[ExpressionResolver]], where they are copied generically.
   */
  def coerceExpressionTypes(
      expression: Expression,
      expressionTreeTraversal: ExpressionTreeTraversal): Expression = {
    recordProfileAndLatency(
      "coerceExpressionTypes",
      "SINGLE_PASS_ANALYZER_TYPE_COERCION_LATENCY"
    ) {
      withOrigin(expression.origin) {
        val coercedExpressionOnce = applyTypeCoercion(
          expression = expression,
          expressionTreeTraversal = expressionTreeTraversal
        )

        // If the expression isn't changed by the first iteration of type coercion,
        // second iteration won't be effective either.
        val expressionAfterTypeCoercion = if (coercedExpressionOnce.eq(expression)) {
          coercedExpressionOnce
        } else {
          // This is a hack necessary because fixed-point analyzer sometimes requires multiple
          // passes to resolve type coercion. Instead, in single pass, we apply type coercion twice
          // on the same node in order to ensure that types are resolved.
          applyTypeCoercion(
            expression = coercedExpressionOnce,
            expressionTreeTraversal = expressionTreeTraversal
          )
        }

        val coercionResult = expressionTreeTraversal.defaultCollation match {
          case Some(defaultCollation) =>
            // A `Cast` wrapped on here comes after `applyTypeCoercion` resolved child-cast
            // timezones, so resolve its timezone too -- else it reaches `ResolutionValidator`
            // unset (seen on the view re-resolution path).
            DefaultCollationTypeCoercion(expressionAfterTypeCoercion, defaultCollation) match {
              case cast: Cast =>
                TimezoneAwareExpressionResolver
                  .resolveTimezone(cast, expressionTreeTraversal.sessionLocalTimeZone)
              case other => other
            }
          case None =>
            expressionAfterTypeCoercion
        }

        coercionResult.copyTagsFrom(expression)
        coercionResult
      }
    }
  }

  /**
   * Takes in a sequence of type coercion transformations that should be applied to an expression
   * and applies them in order. Finally, [[TypeCoercionResolver]] applies timezone to expression's
   * children, as a child could be replaced with Cast(child, type), therefore [[Cast]] resolution
   * is needed. [[TimezoneAwareExpressionResolver]] will apply timezone recursively up until the
   * first [[TimeZoneAwareExpression]] that already has timezone, which means it was previously
   * resolved.
   */
  private def applyTypeCoercion(
      expression: Expression,
      expressionTreeTraversal: ExpressionTreeTraversal): Expression = {
    val withTypeCoercion = runCoercionTransformations(
      expression = expression,
      ansiMode = expressionTreeTraversal.ansiMode
    )

    val newChildren = withTypeCoercion.children.map {
      case cast: Cast =>
        TimezoneAwareExpressionResolver
          .resolveTimezone(cast, expressionTreeTraversal.sessionLocalTimeZone)
      case other => other
    }

    withTypeCoercion.withNewChildren(newChildren)
  }

  private def runCoercionTransformations(expression: Expression, ansiMode: Boolean): Expression = {
    val transformations = if (ansiMode) {
      ansiTransformations
    } else {
      nonAnsiTransformations
    }

    transformations.foldLeft(expression) {
      case (intermediateResult, transformation) => transformation.apply(intermediateResult)
    }
  }
}

object CoercesExpressionTypes {
  type Transformations = Seq[Expression => Expression]

  // Ordering in the list of type coercions should be in sync with the list in [[AnsiTypeCoercion]].
  val DEFAULT_ANSI_TYPE_COERCION_TRANSFORMATIONS: Transformations = Seq(
    FileCastCoercion.apply,
    CollationTypeCoercion.apply,
    AnsiTypeCoercion.InTypeCoercion.apply,
    AnsiStringPromotionTypeCoercion.apply,
    DecimalPrecisionTypeCoercion.apply,
    AnsiTypeCoercion.FunctionArgumentTypeCoercion.apply,
    AnsiTypeCoercion.ConcatTypeCoercion.apply,
    AnsiTypeCoercion.MapZipWithTypeCoercion.apply,
    AnsiTypeCoercion.EltTypeCoercion.apply,
    AnsiTypeCoercion.CaseWhenTypeCoercion.apply,
    AnsiTypeCoercion.IfTypeCoercion.apply,
    StackTypeCoercion.apply,
    DivisionTypeCoercion.apply,
    IntegralDivisionTypeCoercion.apply,
    AnsiTypeCoercion.ImplicitTypeCoercion.apply,
    AnsiTypeCoercion.AnsiDateTimeOperationsTypeCoercion.apply,
    AnsiTypeCoercion.WindowFrameTypeCoercion.apply,
    AnsiGetDateFieldOperationsTypeCoercion.apply
  )

  // Ordering in the list of type coercions should be in sync with the list in [[TypeCoercion]].
  val DEFAULT_NON_ANSI_TYPE_COERCION_TRANSFORMATIONS: Transformations = Seq(
    FileCastCoercion.apply,
    CollationTypeCoercion.apply,
    TypeCoercion.InTypeCoercion.apply,
    StringPromotionTypeCoercion.apply,
    DecimalPrecisionTypeCoercion.apply,
    BooleanEqualityTypeCoercion.apply,
    TypeCoercion.FunctionArgumentTypeCoercion.apply,
    TypeCoercion.ConcatTypeCoercion.apply,
    TypeCoercion.MapZipWithTypeCoercion.apply,
    TypeCoercion.EltTypeCoercion.apply,
    TypeCoercion.CaseWhenTypeCoercion.apply,
    TypeCoercion.IfTypeCoercion.apply,
    StackTypeCoercion.apply,
    DivisionTypeCoercion.apply,
    IntegralDivisionTypeCoercion.apply,
    TypeCoercion.ImplicitTypeCoercion.apply,
    TypeCoercion.DateTimeOperationsTypeCoercion.apply,
    TypeCoercion.WindowFrameTypeCoercion.apply,
    StringLiteralTypeCoercion.apply
  )
}
