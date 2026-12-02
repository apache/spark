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

import org.apache.spark.internal.LogKeys
import org.apache.spark.sql.catalyst.expressions.{TranspiledPythonUDF, TranspiledUDFParameter}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.TRANSPILED_PYTHON_UDF
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{
  BinaryType, BooleanType, ByteType, DataType, DoubleType, FloatType, IntegerType, LongType,
  ShortType, StringType}
import org.apache.spark.util.Utils

/**
 * Prunes the per-input-type options carried by a [[TranspiledPythonUDF]] down to those whose
 * declared categories match the resolved argument types.
 *
 * A Python operator such as `a + b` is overloaded for text, so the transpiler emits one option
 * per input-type variant -- a numeric `Add` and a string `concat`, say -- each tagged with the
 * input-type categories it expects. Those options are children of the node, so leaving a
 * type-incompatible one in place (a numeric `Add` over string columns) would make `CheckAnalysis`
 * reject the whole plan. We can only choose once the argument types are known, which is after
 * reference resolution -- hence a rule here rather than in the builder, which runs at
 * call-construction time before the columns are bound -- and we must run before `CheckAnalysis`.
 *
 * Matching is strict by category (a numeric option only for numeric columns, a string option only
 * for string columns). We deliberately do not lean on implicit type coercion, which would, e.g.,
 * make a numeric `Add` "valid" over a string column and silently diverge from Python's
 * `TypeError`. When no option matches, the list is emptied and `ConvertToCatalyst` falls back to
 * the original Python UDF.
 *
 * A category match does not make an option resolvable -- `cast(binary as bigint)` matches "binary"
 * and never resolves -- and this rule deliberately does not check, because the options it hands
 * back are unresolved on purpose and stay that way until the analyzer coerces them. Dropping the
 * ones that never get there is [[DropUnresolvedTranspiledPythonUDFOptions]], which runs once this
 * batch has converged.
 *
 * "integral", "integral32" and "fractional" narrow "numeric" rather than sitting beside it, and
 * that overlap is deliberate. Some Python operators only have an exact lowering once the operand's
 * *kind* of number is known -- `x ** 3` as `x*x*x` is exact on a bigint but rounds twice on a
 * double, and `a // b` needs `div`, which rejects fractional input -- so the transpiler tags those
 * options with the narrower category. Comparisons and `min`/`max`/`round` split the same way;
 * every other body keeps the single "numeric" option.
 */
object ResolveTranspiledPythonUDFOptions extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(TRANSPILED_PYTHON_UDF)) {
      plan
    } else {
      plan.resolveOperatorsWithPruning(_.containsPattern(TRANSPILED_PYTHON_UDF)) {
        case op if op.containsPattern(TRANSPILED_PYTHON_UDF) =>
          // Bottom-up so a nested TranspiledPythonUDF (a transpiled UDF feeding another) is pruned
          // -- and thus resolved -- before its parent's input types are inspected.
          op.transformExpressionsUpWithPruning(_.containsPattern(TRANSPILED_PYTHON_UDF)) {
            // The second half of the guard stops this firing every later iteration: categories
            // cleared and options resolved means there's nothing to do. It would still converge
            // without it, but it would re-walk every option each time round.
            case t: TranspiledPythonUDF if t.arguments.forall(_.resolved) &&
                (t.optionInputCategories.nonEmpty || !t.transpiledOptions.forall(_.resolved)) =>
              pruneByCategoryAndTypeParameters(t)
          }
      }
    }
  }

  /**
   * Prunes to the options whose categories match the argument types (when the categories are still
   * set, clearing them), then types every `_udf_param_N` reference from the argument it stands for.
   *
   * Shared with [[DropUnresolvedTranspiledPythonUDFOptions]], which has to do this same work for a
   * node this rule can never reach -- see that rule's doc. One copy, so the two cannot drift.
   *
   * The options are unresolved until the typing runs, so from inside the Resolution batch the
   * analyzer comes back after and coerces their bodies like anything else.
   */
  private[analysis] def pruneByCategoryAndTypeParameters(
      t: TranspiledPythonUDF): TranspiledPythonUDF = {
    val args = t.arguments
    val pruned = if (t.optionInputCategories.isEmpty) {
      t
    } else {
      val argTypes = args.map(_.dataType)
      val floatArgs = argTypes.indices.filter(argTypes(_) == FloatType).toSet
      val kept = t.transpiledOptions.zip(t.optionInputCategories).collect {
        // Only a numeric category admits FloatType, so every float argument a kept option
        // reads is one it expects to compute on in double -- see optionMatchesTypes.
        case (option, categories) if optionMatchesTypes(categories, argTypes) =>
          if (categories.isEmpty) {
            option
          } else {
            TranspiledUDFParameter.castReferences(option, floatArgs, DoubleType)
          }
      }
      t.copy(transpiledOptions = kept, optionInputCategories = Nil)
    }
    pruned.copy(transpiledOptions =
      pruned.transpiledOptions.map(TranspiledUDFParameter.resolveTypes(_, args)))
  }

  // True when each declared category matches the corresponding argument type:
  // "numeric" -> Byte/Short/Integer/Long/Float/DoubleType, "string" -> StringType,
  // "bool" -> BooleanType, "binary" -> BinaryType. "string" matches only StringType
  // (not BinaryType): a
  // bytes/BinaryType column is tagged "binary" instead, so the string lowerings
  // (e.g. `repeat`) never see it. Empty categories means "no restriction", so the
  // option is kept.
  //
  // The narrow numeric categories (see the class doc):
  // - "integral" -> Byte/Short/Integer/LongType, for `//`, the bitwise operators, the
  //   shifts, `**`, `round` and `min`/`max`, none of which have an exact double lowering.
  // - "integral32" -> Byte/Short/IntegerType, for true division: int32 values are all
  //   exactly representable as doubles, so the double division is correctly rounded and
  //   matches Python's int/int division. LongType doesn't (past 2^53 the cast to double
  //   rounds first), so bigint columns get no option and fall back.
  // - "fractional" -> Float/DoubleType, which lets `a / b` lower for a double operand
  //   since Python also converts to double before dividing. Python's `float` is an
  //   IEEE binary64, so DoubleType is its counterpart; FloatType is admitted only
  //   by computing in double, below.
  //
  // FloatType is admitted by "numeric" and "fractional" only because the caller widens it:
  // Python has no single-precision float, so a FloatType value arrives in the UDF as a Python
  // float (a double) and every operation on it runs in double precision. An expression left in
  // FloatType rounds to 24 bits per step where Python rounds to 53 -- `(x + y) * y` on two float
  // columns disagreed on every sampled pair -- and overflows to Infinity for operands Python
  // handles comfortably (-9.726323523430302E29 * -260872823898112.0 is Infinity in FloatType and
  // 2.5373334837038975E44 in double). `pruneByCategoryAndTypeParameters` therefore casts every
  // float argument a kept option reads to DoubleType, which reproduces CPython exactly: each
  // float32 value is exactly representable as a double, so the cast hands the option the very
  // value the interpreted UDF receives. A FloatType return type narrows the double result once,
  // as `EvaluatePython` narrows the interpreted one.
  //
  // Two deliberate exclusions keep the transpiled semantics faithful to Python:
  // - DecimalType is NOT "numeric" (nor "fractional", which it extends): Python
  //   receives decimal.Decimal objects, which raise TypeError when mixed with float
  //   literals and carry different precision semantics than Spark's decimal
  //   arithmetic, so decimal columns fall back to interpreted Python.
  // The "integer" and "float" labels remain accepted for custom transpilers ("float" is
  // DoubleType only, so a custom option never sees the widening cast). The built-in
  // transpiler uses the richer categories above.
  // - "string" requires the default UTF8_BINARY collation: under a non-binary
  //   collation (e.g. UTF8_LCASE) Spark's `=`/`<`/`concat` follow collation
  //   rules while Python compares codepoints, so `'abc' == 'ABC'` would return
  //   true where Python returns False.
  private def optionMatchesTypes(categories: Seq[String], argTypes: Seq[DataType]): Boolean = {
    if (categories.isEmpty) {
      true
    } else if (categories.length != argTypes.length) {
      false
    } else {
      categories.zip(argTypes).forall {
        // Allow-lists rather than "NumericType minus the exclusions": the numeric
        // categories admit exactly the column types with a faithful Python
        // counterpart, and spelling that out means a numeric type added to Spark
        // later falls back until someone deliberately admits it, instead of being
        // silently swept in by an `isInstanceOf` and diverging.
        case ("numeric", ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType) =>
          true
        case ("integral", ByteType | ShortType | IntegerType | LongType) => true
        case ("integral32", ByteType | ShortType | IntegerType) => true
        case ("fractional", FloatType | DoubleType) => true
        case ("integer", ByteType | ShortType | IntegerType | LongType) => true
        case ("float", DoubleType) => true
        case ("string", st: StringType) => st.isUTF8BinaryCollation
        case ("bool", dt) => dt.isInstanceOf[BooleanType]
        case ("binary", dt) => dt.isInstanceOf[BinaryType]
        case _ => false
      }
    }
  }
}

/**
 * Drops any transpiled option that analysis left unresolved, so the call falls back to interpreted
 * Python instead of failing the query.
 *
 * An option is a child of [[TranspiledPythonUDF]], so one that is still unresolved when analysis
 * finishes reaches `CheckAnalysis`, which reports on an expression the user never wrote. For the
 * common shape that is a type-check failure: an option of `cast(binary as bigint)` is measured as
 * [[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION]], "cannot cast BINARY to BIGINT", naming a cast the
 * transpiler invented. The honest answer is the one a category miss already gets: run the Python.
 *
 * Matching categories does not rule any of this out -- the transpiler picks a lowering per operator
 * rather than per exact type, so `cast(binary as bigint)` matches "binary" and never resolves.
 *
 * Separate from [[ResolveTranspiledPythonUDFOptions]], and in a batch after the Resolution batch,
 * because inside that batch `!resolved` does not mean unresolvable. Every option starts unresolved
 * by design: its `_udf_param_N` references carry no type until ResolveTranspiledPythonUDFOptions
 * reads one off each bound argument, and the node staying unresolved is what brings the analyzer
 * back to coerce the body. Dropping on `!resolved` from inside the batch would throw away every
 * option that reads a parameter and turn transpilation off without saying so. Once the batch is at
 * a fixed point, nothing is going to resolve one.
 *
 * Dropping an option resolves the UDF, but the Resolution batch has already converged, so whatever
 * was waiting on the UDF stays unresolved on its own: the enclosing `UnresolvedAlias` of
 * `SELECT udf(a)`, or a parent held by name such as the `r` of `SELECT r + 1 FROM (SELECT udf(a)
 * AS r ...)`. `CheckAnalysis` would then report the fall-back itself as an error, so after
 * dropping, this rule re-runs the resolution rules that finish those parents off -- and only on
 * plans it changed, so queries without a dropped option never pay for this. The re-run is a single
 * pass of each rule in Resolution-batch order; each walks bottom-up, which covers the parents of
 * every dropped UDF at any nesting depth. `resolveAggregateFunctions` comes along because
 * `resolveReferences` wraps ORDER BY/HAVING references over an Aggregate in `TempResolvedColumn`,
 * and only `ResolveAggregateFunctions` marks the invalid ones `hasTried` for the later
 * `RemoveTempResolvedColumn` batch to turn back into an unresolved attribute -- without it, an
 * invalid ORDER BY in the same query as a dropped option would be unwrapped to a resolved
 * attribute the Aggregate never provides, and reported as `MISSING_ATTRIBUTES` instead of the
 * `UNRESOLVED_COLUMN` the same query gets without a UDF. The batch must therefore run before
 * "Remove TempResolvedColumn", so that batch can still clean up behind this re-run. A shape
 * needing a resolution rule not listed here fails `CheckAnalysis` as it did before the drop rule
 * existed, rather than analyzing wrongly.
 *
 * @param resolveReferences a `ResolveReferences`; the Analyzer builds a new one for this batch.
 * @param resolveAliases the Analyzer's `ResolveAliases`.
 * @param resolveAggregateFunctions the Analyzer's `ResolveAggregateFunctions`.
 */
class DropUnresolvedTranspiledPythonUDFOptions(
    resolveReferences: Rule[LogicalPlan],
    resolveAliases: Rule[LogicalPlan],
    resolveAggregateFunctions: Rule[LogicalPlan]) extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = {
    val dropped =
      if (!plan.containsPattern(TRANSPILED_PYTHON_UDF)) {
        plan
      } else {
        plan.resolveOperatorsWithPruning(_.containsPattern(TRANSPILED_PYTHON_UDF)) {
          case op if op.containsPattern(TRANSPILED_PYTHON_UDF) =>
            op.transformExpressionsUpWithPruning(_.containsPattern(TRANSPILED_PYTHON_UDF)) {
              case t: TranspiledPythonUDF if t.arguments.forall(_.resolved) &&
                  (t.optionInputCategories.nonEmpty || !t.transpiledOptions.forall(_.resolved)) =>
                val typed = ResolveTranspiledPythonUDFOptions.pruneByCategoryAndTypeParameters(t)
                val (kept, dropped) = typed.transpiledOptions.partition(_.resolved)
                if (dropped.nonEmpty) {
                  val first = Utils.redact(
                    SQLConf.get.stringRedactionPattern, dropped.head.simpleString(maxFields = 100))
                  // Only claim "falls back to interpreted Python" when every option was
                  // dropped; with survivors, ConvertToCatalyst still picks the first kept one.
                  if (kept.isEmpty) {
                    logWarning(log"Dropping ${MDC(LogKeys.COUNT, dropped.length)} transpiled " +
                      log"option(s) for Python UDF ${MDC(LogKeys.FUNCTION_NAME, t.name)}; " +
                      log"the call falls back to interpreted Python. First dropped: " +
                      log"${MDC(LogKeys.EXPR, first)}")
                  } else {
                    logWarning(log"Dropping ${MDC(LogKeys.COUNT, dropped.length)} transpiled " +
                      log"option(s) for Python UDF ${MDC(LogKeys.FUNCTION_NAME, t.name)}; " +
                      log"${MDC(LogKeys.NUM_REMAINED, kept.length)} option(s) remain. " +
                      log"First dropped: ${MDC(LogKeys.EXPR, first)}")
                  }
                }
                typed.copy(transpiledOptions = kept)
            }
        }
      }
    if (dropped eq plan) {
      plan
    } else {
      resolveAggregateFunctions(resolveAliases(resolveReferences(dropped)))
    }
  }
}
