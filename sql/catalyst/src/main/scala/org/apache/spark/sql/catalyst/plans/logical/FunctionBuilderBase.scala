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
package org.apache.spark.sql.catalyst.plans.logical

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.expressions.{Expression, NamedArgumentExpression}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.connector.catalog.procedures.{BoundProcedure, ProcedureParameter}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.util.ArrayImplicits._

/**
 * This is a base trait that is used for implementing builder classes that can be used to construct
 * expressions or logical plans depending on if it is a table-valued or scalar-valued function.
 *
 * Two classes of builders currently exist for this trait: [[GeneratorBuilder]] and
 * [[ExpressionBuilder]]. If a new class of functions are to be added, a new trait should also be
 * created which extends this trait.
 *
 * @tparam T The type that is expected to be returned by the [[FunctionBuilderBase.build]] function
 */
trait FunctionBuilderBase[T] {
  /**
   * A method that returns the method signature for this function.
   * Each function signature includes a list of parameters to which the analyzer can
   * compare a function call with provided arguments to determine if that function
   * call is a match for the function signature.
   *
   * IMPORTANT: For now, each function expression builder should have only one function signature.
   * Also, for any function signature, required arguments must always come before optional ones.
   */
  def functionSignature: Option[FunctionSignature] = None

  /**
   * This function rearranges the arguments provided during function invocation in positional order
   * according to the function signature. This method will fill in the default values if optional
   * parameters do not have their values specified. Any function which supports named arguments
   * will have this routine invoked, even if no named arguments are present in the argument list.
   * This is done to eliminate constructor overloads in some methods which use them for default
   * values prior to the implementation of the named argument framework. This function will also
   * check if the number of arguments are correct. If that is not the case, then an error will be
   * thrown.
   *
   * IMPORTANT: This method will be called before the [[FunctionBuilderBase.build]] method is
   * invoked. It is guaranteed that the expressions provided to the [[FunctionBuilderBase.build]]
   * functions forms a valid set of argument expressions that can be used in the construction of
   * the function expression.
   *
   * @param expectedSignature The method signature which we rearrange our arguments according to
   * @param providedArguments The list of arguments passed from function invocation
   * @param functionName The name of the function
   * @param resolver The resolver used to match the arguments
   * @return The rearranged argument list with arguments in positional order
   */
  def rearrange(
      expectedSignature: FunctionSignature,
      providedArguments: Seq[Expression],
      functionName: String,
      resolver: Resolver) : Seq[Expression] = {
    NamedParametersSupport.defaultRearrange(
      expectedSignature, providedArguments, functionName, resolver)
  }

  def build(funcName: String, expressions: Seq[Expression]): T

  def supportsLambda: Boolean = false
}

object NamedParametersSupport {
  /**
   * This method splits named arguments from the argument list.
   * Also checks if:
   * - the named arguments don't contains positional arguments once keyword arguments start
   * - the named arguments don't use the duplicated names
   *
   * @param args The argument list provided in function invocation
   * @param functionName The name of the function
   * @param resolver The resolver used to match the arguments
   * @return A tuple of a list of positional arguments and a list of keyword arguments
   */
  def splitAndCheckNamedArguments(
      args: Seq[Expression],
      functionName: String,
      resolver: Resolver): (Seq[Expression], Seq[NamedArgumentExpression]) = {
    val (positionalArgs, namedArgs) = args.span(!_.isInstanceOf[NamedArgumentExpression])

    val namedParametersSet = collection.mutable.Set[String]()

    (positionalArgs,
      namedArgs.zipWithIndex.map {
        case (namedArg @ NamedArgumentExpression(parameterName, _), _) =>
          if (namedParametersSet.exists(resolver(_, parameterName))) {
            throw QueryCompilationErrors.doubleNamedArgumentReference(
              functionName, parameterName)
          }
          namedParametersSet.add(parameterName)
          namedArg
        case (_, index) =>
          throw QueryCompilationErrors.unexpectedPositionalArgument(
            functionName, namedArgs(index - 1).asInstanceOf[NamedArgumentExpression].key)
      })
  }

  /**
   * This method is the default routine which rearranges the arguments in positional order according
   * to the function signature provided. This will also fill in any default values that exists for
   * optional arguments. This method will also be invoked even if there are no named arguments in
   * the argument list. This method will keep all positional arguments in their original order.
   *
   * @param functionSignature The function signature that defines the positional ordering
   * @param args The argument list provided in function invocation
   * @param functionName The name of the function
   * @param resolver The resolver used to match the arguments
   * @return A list of arguments rearranged in positional order defined by the provided signature
   */
  final def defaultRearrange(
      functionSignature: FunctionSignature,
      args: Seq[Expression],
      functionName: String,
      resolver: Resolver): Seq[Expression] = {
    defaultRearrange(
      functionName, functionSignature.parameters.map(LazyParameter.fromInputParameter), args,
      resolver)
  }

  final def defaultRearrange(
      procedure: BoundProcedure,
      args: Seq[Expression],
      resolver: Resolver): Seq[Expression] = {
    defaultRearrange(
      procedure.name,
      procedure.parameters.map(toLazyParameter).toSeq,
      args,
      resolver)
  }

  def rearrangeProcedureParameters(
      name: FunctionIdentifier,
      parameters: Seq[ProcedureParameter],
      args: Seq[Expression],
      resolver: Resolver): Seq[Expression] = {
    try {
      defaultRearrange(name.funcName, parameters.map(toLazyParameter), args, resolver)
    } catch {
      case e: AnalysisException if e.messageParameters.contains("routineName") ||
          e.messageParameters.contains("functionName") =>
        val qualified = QueryCompilationErrors.toSQLId(
          name.copy(catalog = Some(name.catalog.getOrElse(CatalogManager.SESSION_CATALOG_NAME)))
            .nameParts)
        val params = e.messageParameters.map {
          case (key @ ("routineName" | "functionName"), _) => key -> qualified
          case entry => entry
        }
        throw new AnalysisException(e.getCondition, params, e.context, Some(e))
    }
  }

  /**
   * A parameter whose default value is analyzed only when it is used, because a default that
   * cannot be evaluated must not fail a call that passes its own value.
   */
  private case class LazyParameter(
      name: String,
      hasDefault: Boolean,
      default: () => Expression) {
    def toInputParameter: InputParameter = InputParameter(name, Option.when(hasDefault)(default()))
  }

  private object LazyParameter {
    def fromInputParameter(param: InputParameter): LazyParameter =
      LazyParameter(param.name, param.default.isDefined, () => param.default.get)
  }

  private def toLazyParameter(param: ProcedureParameter): LazyParameter = {
    LazyParameter(
      param.name,
      param.defaultValue != null,
      () => ResolveDefaultColumns.analyze(param.name, param.dataType, param.defaultValue, "CALL"))
  }

  private def defaultRearrange(
      routineName: String,
      parameters: Seq[LazyParameter],
      args: Seq[Expression],
      resolver: Resolver): Seq[Expression] = {
    if (parameters.dropWhile(!_.hasDefault).exists(!_.hasDefault)) {
      throw QueryCompilationErrors.unexpectedRequiredParameter(
        routineName, parameters.map(_.toInputParameter))
    }

    val (positionalArgs, namedArgs) = splitAndCheckNamedArguments(args, routineName, resolver)
    val namedParameters: Seq[LazyParameter] = parameters.drop(positionalArgs.size)

    // The following loop checks for the following:
    // 1. Unrecognized parameter names
    // 2. Duplicate routine parameter assignments
    val allParameterNames: Seq[String] = parameters.map(_.name)
    val parameterNamesSet: Set[String] = allParameterNames.toSet
    val positionalParametersSet = allParameterNames.take(positionalArgs.size).toSet

    namedArgs.foreach { namedArg =>
      val parameterName = namedArg.key
      if (!parameterNamesSet.exists(resolver(_, parameterName))) {
        throw QueryCompilationErrors.unrecognizedParameterName(routineName, namedArg.key,
          parameterNamesSet.toSeq)
      }
      if (positionalParametersSet.exists(resolver(_, parameterName))) {
        throw QueryCompilationErrors.positionalAndNamedArgumentDoubleReference(
          routineName, namedArg.key)
      }
    }

    // Check the argument list size against the provided parameter list length.
    if (parameters.size < args.length) {
      val validParameterSizes =
        Array.range(parameters.count(!_.hasDefault), parameters.size + 1).toImmutableArraySeq
      throw QueryCompilationErrors.wrongNumArgsError(
        routineName, validParameterSizes, args.length)
    }

    // This constructs a map from argument name to value for argument rearrangement.
    val namedArgMap = namedArgs.map { namedArg =>
      namedArg.key -> namedArg.value
    }.toMap

    // We rearrange named arguments to match their positional order.
    val rearrangedNamedArgs: Seq[Expression] = namedParameters.zipWithIndex.map {
      case (param, index) =>
        namedArgMap.view.filterKeys(resolver(_, param.name)).headOption.map(_._2).getOrElse {
          if (!param.hasDefault) {
            throw QueryCompilationErrors.requiredParameterNotFound(routineName, param.name, index)
          } else {
            param.default()
          }
        }
    }
    val rearrangedArgs = positionalArgs ++ rearrangedNamedArgs
    assert(rearrangedArgs.size == parameters.size)
    rearrangedArgs
  }
}

/**
 * Represents a parameter of a function expression. Function expressions should use this class
 * to construct the argument lists returned in [[Builder]]
 *
 * @param name     The name of the string.
 * @param default  The default value of the argument. If the default is none, then that means the
 *                 argument is required. If no argument is provided, an exception is thrown.
 */
case class InputParameter(name: String, default: Option[Expression] = None)

/**
 * Represents a method signature and the list of arguments it receives as input.
 * Currently, overloads are not supported and only one FunctionSignature is allowed
 * per function expression.
 *
 * @param parameters The list of arguments which the function takes
 */
case class FunctionSignature(parameters: Seq[InputParameter])
