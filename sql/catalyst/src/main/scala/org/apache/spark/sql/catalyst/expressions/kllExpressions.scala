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

package org.apache.spark.sql.catalyst.expressions

import org.apache.datasketches.kll.{KllDoublesSketch, KllFloatsSketch, KllLongsSketch}
import org.apache.datasketches.memory.Memory
import org.apache.datasketches.quantilescommon.QuantilesUtil

import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions.Cast.{toSQLExpr, toSQLId, toSQLType}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.util.{ArrayData, GenericArrayData}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{AbstractDataType, ArrayType, BinaryType, DataType, DoubleType, FloatType, LongType, StringType, TypeCollection}
import org.apache.spark.unsafe.types.UTF8String

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns human readable summary information about this sketch.
  """,
  arguments = """
    Arguments:
      * expr - The sketch to return summary information about.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT LENGTH(_FUNC_(kll_sketch_agg_bigint(col))) > 0 FROM VALUES (1), (2), (3), (4), (5) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchToStringBigint(child: Expression) extends KllSketchToStringBase {
  override protected def withNewChildInternal(newChild: Expression): KllSketchToStringBigint =
    copy(child = newChild)
  override def prettyName: String = "kll_sketch_to_string_bigint"
  override def nullSafeEval(input: Any): Any = {
    try {
      val buffer = input.asInstanceOf[Array[Byte]]
      val sketch = KllLongsSketch.heapify(Memory.wrap(buffer))
      UTF8String.fromString(sketch.toString())
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns human readable summary information about this sketch.
  """,
  arguments = """
    Arguments:
      * expr - The sketch to return summary information about.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT LENGTH(_FUNC_(kll_sketch_agg_float(col))) > 0 FROM VALUES (CAST(1.0 AS FLOAT)), (CAST(2.0 AS FLOAT)), (CAST(3.0 AS FLOAT)), (CAST(4.0 AS FLOAT)), (CAST(5.0 AS FLOAT)) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchToStringFloat(child: Expression) extends KllSketchToStringBase {
  override protected def withNewChildInternal(newChild: Expression): KllSketchToStringFloat =
    copy(child = newChild)
  override def prettyName: String = "kll_sketch_to_string_float"
  override def nullSafeEval(input: Any): Any = {
    try {
      val buffer = input.asInstanceOf[Array[Byte]]
      val sketch = KllFloatsSketch.heapify(Memory.wrap(buffer))
      UTF8String.fromString(sketch.toString())
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns human readable summary information about this sketch.
  """,
  arguments = """
    Arguments:
      * expr - The sketch to return summary information about.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT LENGTH(_FUNC_(kll_sketch_agg_double(col))) > 0 FROM VALUES (CAST(1.0 AS DOUBLE)), (CAST(2.0 AS DOUBLE)), (CAST(3.0 AS DOUBLE)), (CAST(4.0 AS DOUBLE)), (CAST(5.0 AS DOUBLE)) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchToStringDouble(child: Expression) extends KllSketchToStringBase {
  override protected def withNewChildInternal(newChild: Expression): KllSketchToStringDouble =
    copy(child = newChild)
  override def prettyName: String = "kll_sketch_to_string_double"
  override def nullSafeEval(input: Any): Any = {
    try {
      val buffer = input.asInstanceOf[Array[Byte]]
      val sketch = KllDoublesSketch.heapify(Memory.wrap(buffer))
      UTF8String.fromString(sketch.toString())
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

/** This is a base class for the above expressions to reduce boilerplate. */
abstract class KllSketchToStringBase
    extends UnaryExpression
        with CodegenFallback
        with ImplicitCastInputTypes {
  override def dataType: DataType = StringType
  override def inputTypes: Seq[AbstractDataType] = Seq(BinaryType)
  override def nullIntolerant: Boolean = true
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the number of items collected in the sketch.
  """,
  arguments = """
    Arguments:
      * expr - The sketch to return the number of collected items from.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_bigint(col)) FROM VALUES (1), (2), (3), (4), (5) tab(col);
       5
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetNBigint(child: Expression) extends KllSketchGetNBase {
  override protected def withNewChildInternal(newChild: Expression): KllSketchGetNBigint =
    copy(child = newChild)
  override def prettyName: String = "kll_sketch_get_n_bigint"
  override def nullSafeEval(input: Any): Any = {
    try {
      val buffer = input.asInstanceOf[Array[Byte]]
      val sketch = KllLongsSketch.heapify(Memory.wrap(buffer))
      sketch.getN()
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the number of items collected in the sketch.
  """,
  arguments = """
    Arguments:
      * expr - The sketch to return the number of collected items from.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_float(col)) FROM VALUES (CAST(1.0 AS FLOAT)), (CAST(2.0 AS FLOAT)), (CAST(3.0 AS FLOAT)), (CAST(4.0 AS FLOAT)), (CAST(5.0 AS FLOAT)) tab(col);
       5
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetNFloat(child: Expression) extends KllSketchGetNBase {
  override protected def withNewChildInternal(newChild: Expression): KllSketchGetNFloat =
    copy(child = newChild)
  override def prettyName: String = "kll_sketch_get_n_float"
  override def nullSafeEval(input: Any): Any = {
    try {
      val buffer = input.asInstanceOf[Array[Byte]]
      val sketch = KllFloatsSketch.heapify(Memory.wrap(buffer))
      sketch.getN()
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the number of items collected in the sketch.
  """,
  arguments = """
    Arguments:
      * expr - The sketch to return the number of collected items from.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_double(col)) FROM VALUES (CAST(1.0 AS DOUBLE)), (CAST(2.0 AS DOUBLE)), (CAST(3.0 AS DOUBLE)), (CAST(4.0 AS DOUBLE)), (CAST(5.0 AS DOUBLE)) tab(col);
       5
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetNDouble(child: Expression) extends KllSketchGetNBase {
  override protected def withNewChildInternal(newChild: Expression): KllSketchGetNDouble =
    copy(child = newChild)
  override def prettyName: String = "kll_sketch_get_n_double"
  override def nullSafeEval(input: Any): Any = {
    try {
      val buffer = input.asInstanceOf[Array[Byte]]
      val sketch = KllDoublesSketch.heapify(Memory.wrap(buffer))
      sketch.getN()
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

/** This is a base class for the above expressions to reduce boilerplate. */
abstract class KllSketchGetNBase
    extends UnaryExpression
        with CodegenFallback
        with ImplicitCastInputTypes {
  override def dataType: DataType = LongType
  override def inputTypes: Seq[AbstractDataType] = Seq(BinaryType)
  override def nullIntolerant: Boolean = true
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Merges two sketch buffers together into one. The result has the k of
    `left`.
  """,
  arguments = """
    Arguments:
      * left - The first sketch buffer to merge.
        An expression that evaluates to a binary.
      * right - The second sketch buffer to merge.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT LENGTH(kll_sketch_to_string_bigint(_FUNC_(kll_sketch_agg_bigint(col), kll_sketch_agg_bigint(col)))) > 0 FROM VALUES (1), (2), (3), (4), (5) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchMergeBigint(left: Expression, right: Expression) extends KllSketchMergeBase {
  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_merge_bigint"
  override def nullSafeEval(left: Any, right: Any): Any = {
    try {
      val leftBuffer = left.asInstanceOf[Array[Byte]]
      val rightBuffer = right.asInstanceOf[Array[Byte]]
      val leftSketch = KllLongsSketch.heapify(Memory.wrap(leftBuffer))
      val rightSketch = KllLongsSketch.wrap(Memory.wrap(rightBuffer))
      leftSketch.merge(rightSketch)
      leftSketch.toByteArray
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Merges two sketch buffers together into one. The result has the k of
    `left`.
  """,
  arguments = """
    Arguments:
      * left - The first sketch buffer to merge.
        An expression that evaluates to a binary.
      * right - The second sketch buffer to merge.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT LENGTH(kll_sketch_to_string_float(_FUNC_(kll_sketch_agg_float(col), kll_sketch_agg_float(col)))) > 0 FROM VALUES (CAST(1.0 AS FLOAT)), (CAST(2.0 AS FLOAT)), (CAST(3.0 AS FLOAT)), (CAST(4.0 AS FLOAT)), (CAST(5.0 AS FLOAT)) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchMergeFloat(left: Expression, right: Expression) extends KllSketchMergeBase {
  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_merge_float"
  override def nullSafeEval(left: Any, right: Any): Any = {
    try {
      val leftBuffer = left.asInstanceOf[Array[Byte]]
      val rightBuffer = right.asInstanceOf[Array[Byte]]
      val leftSketch = KllFloatsSketch.heapify(Memory.wrap(leftBuffer))
      val rightSketch = KllFloatsSketch.wrap(Memory.wrap(rightBuffer))
      leftSketch.merge(rightSketch)
      leftSketch.toByteArray
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Merges two sketch buffers together into one. The result has the k of
    `left`.
  """,
  arguments = """
    Arguments:
      * left - The first sketch buffer to merge.
        An expression that evaluates to a binary.
      * right - The second sketch buffer to merge.
        An expression that evaluates to a binary.
  """,
  examples = """
    Examples:
      > SELECT LENGTH(kll_sketch_to_string_double(_FUNC_(kll_sketch_agg_double(col), kll_sketch_agg_double(col)))) > 0 FROM VALUES (CAST(1.0 AS DOUBLE)), (CAST(2.0 AS DOUBLE)), (CAST(3.0 AS DOUBLE)), (CAST(4.0 AS DOUBLE)), (CAST(5.0 AS DOUBLE)) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchMergeDouble(left: Expression, right: Expression) extends KllSketchMergeBase {
  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_merge_double"
  override def nullSafeEval(left: Any, right: Any): Any = {
    try {
      val leftBuffer = left.asInstanceOf[Array[Byte]]
      val rightBuffer = right.asInstanceOf[Array[Byte]]
      val leftSketch = KllDoublesSketch.heapify(Memory.wrap(leftBuffer))
      val rightSketch = KllDoublesSketch.wrap(Memory.wrap(rightBuffer))
      leftSketch.merge(rightSketch)
      leftSketch.toByteArray
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }
}

/** This is a base class for the above expressions to reduce boilerplate. */
abstract class KllSketchMergeBase
    extends BinaryExpression
        with CodegenFallback
        with ImplicitCastInputTypes {
  override def dataType: DataType = BinaryType
  override def inputTypes: Seq[AbstractDataType] = Seq(BinaryType, BinaryType)
  override def nullIntolerant: Boolean = true
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Extracts a single value from the quantiles sketch representing the
    desired quantile given the input rank. The desired quantile can either be a single value
    or an array. In the latter case, the function will return an array of results of equal
    length to the input array.
    A NULL sketch, scalar NULL rank, or NULL rank array returns NULL.
    An empty sketch, such as the one that kll_sketch_agg_bigint returns for no non-NULL input
    values, also returns NULL, but a rank outside [0, 1] still fails.
    When a rank array already has element type DOUBLE, NULL elements are treated as 0.0, requesting
    the minimum quantile. A NULL-containing array that needs an implicit element cast fails
    analysis. For example, SQL array(0.5D, NULL) is accepted, but array(0.5, NULL) fails.
  """,
  arguments = """
    Arguments:
      * left - The sketch buffer to extract the quantile from.
        An expression that evaluates to a binary.
      * right - The input rank, or array of ranks, to compute the quantile for.
        An expression that evaluates to a double or array. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_bigint(col), 0.5) > 1 FROM VALUES (1), (2), (3), (4), (5) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetQuantileBigint(
    left: Expression,
    right: Expression,
    failOnEmptySketch: Boolean)
    extends KllSketchGetQuantileBase {
  def this(left: Expression, right: Expression) =
    this(left, right, SQLConf.get.legacyKllSketchGetQuantileFailOnEmptySketch)

  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_get_quantile_bigint"
  override def outputDataType: DataType = LongType
  override def kllSketchGetQuantile(memory: Memory, rank: Double): Any = {
    withQuantileErrorHandling(rank) {
      val sketch = KllLongsSketch.wrap(memory)
      if (!failOnEmptySketch && sketch.isEmpty) {
        emptySketchResult(Array(rank))
      } else {
        sketch.getQuantile(rank)
      }
    }
  }
  override def kllSketchGetQuantiles(memory: Memory, ranks: Array[Double]): Array[Any] = {
    withQuantileErrorHandling(if (ranks.length > 0) ranks(0) else 0.0) {
      val sketch = KllLongsSketch.wrap(memory)
      if (!failOnEmptySketch && sketch.isEmpty) {
        emptySketchResult(ranks)
      } else {
        sketch.getQuantiles(ranks).map(_.asInstanceOf[Any])
      }
    }
  }
}

@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Extracts a single value from the quantiles sketch representing the
    desired quantile given the input rank. The desired quantile can either be a single value
    or an array. In the latter case, the function will return an array of results of equal
    length to the input array.
    A NULL sketch, scalar NULL rank, or NULL rank array returns NULL.
    An empty sketch, such as the one that kll_sketch_agg_float returns for no non-NULL input
    values, also returns NULL, but a rank outside [0, 1] still fails.
    When a rank array already has element type DOUBLE, NULL elements are treated as 0.0, requesting
    the minimum quantile. A NULL-containing array that needs an implicit element cast fails
    analysis. For example, SQL array(0.5D, NULL) is accepted, but array(0.5, NULL) fails.
  """,
  arguments = """
    Arguments:
      * left - The sketch buffer to extract the quantile from.
        An expression that evaluates to a binary.
      * right - The input rank, or array of ranks, to compute the quantile for.
        An expression that evaluates to a double or array. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_float(col), 0.5) > 1 FROM VALUES (CAST(1.0 AS FLOAT)), (CAST(2.0 AS FLOAT)), (CAST(3.0 AS FLOAT)), (CAST(4.0 AS FLOAT)), (CAST(5.0 AS FLOAT)) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetQuantileFloat(
    left: Expression,
    right: Expression,
    failOnEmptySketch: Boolean)
    extends KllSketchGetQuantileBase {
  def this(left: Expression, right: Expression) =
    this(left, right, SQLConf.get.legacyKllSketchGetQuantileFailOnEmptySketch)

  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_get_quantile_float"
  override def outputDataType: DataType = FloatType
  override def kllSketchGetQuantile(memory: Memory, rank: Double): Any = {
    withQuantileErrorHandling(rank) {
      val sketch = KllFloatsSketch.wrap(memory)
      if (!failOnEmptySketch && sketch.isEmpty) {
        emptySketchResult(Array(rank))
      } else {
        sketch.getQuantile(rank)
      }
    }
  }
  override def kllSketchGetQuantiles(memory: Memory, ranks: Array[Double]): Array[Any] = {
    withQuantileErrorHandling(if (ranks.length > 0) ranks(0) else 0.0) {
      val sketch = KllFloatsSketch.wrap(memory)
      if (!failOnEmptySketch && sketch.isEmpty) {
        emptySketchResult(ranks)
      } else {
        sketch.getQuantiles(ranks).map(_.asInstanceOf[Any])
      }
    }
  }
}

@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Extracts a single value from the quantiles sketch representing the
    desired quantile given the input rank. The desired quantile can either be a single value
    or an array. In the latter case, the function will return an array of results of equal
    length to the input array.
    A NULL sketch, scalar NULL rank, or NULL rank array returns NULL.
    An empty sketch, such as the one that kll_sketch_agg_double returns for no non-NULL input
    values, also returns NULL, but a rank outside [0, 1] still fails.
    When a rank array already has element type DOUBLE, NULL elements are treated as 0.0, requesting
    the minimum quantile. A NULL-containing array that needs an implicit element cast fails
    analysis. For example, SQL array(0.5D, NULL) is accepted, but array(0.5, NULL) fails.
  """,
  arguments = """
    Arguments:
      * left - The sketch buffer to extract the quantile from.
        An expression that evaluates to a binary.
      * right - The input rank, or array of ranks, to compute the quantile for.
        An expression that evaluates to a double or array. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_double(col), 0.5) > 1 FROM VALUES (CAST(1.0 AS DOUBLE)), (CAST(2.0 AS DOUBLE)), (CAST(3.0 AS DOUBLE)), (CAST(4.0 AS DOUBLE)), (CAST(5.0 AS DOUBLE)) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetQuantileDouble(
    left: Expression,
    right: Expression,
    failOnEmptySketch: Boolean)
    extends KllSketchGetQuantileBase {
  def this(left: Expression, right: Expression) =
    this(left, right, SQLConf.get.legacyKllSketchGetQuantileFailOnEmptySketch)

  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_get_quantile_double"
  override def outputDataType: DataType = DoubleType
  override def kllSketchGetQuantile(memory: Memory, rank: Double): Any = {
    withQuantileErrorHandling(rank) {
      val sketch = KllDoublesSketch.wrap(memory)
      if (!failOnEmptySketch && sketch.isEmpty) {
        emptySketchResult(Array(rank))
      } else {
        sketch.getQuantile(rank)
      }
    }
  }
  override def kllSketchGetQuantiles(memory: Memory, ranks: Array[Double]): Array[Any] = {
    withQuantileErrorHandling(if (ranks.length > 0) ranks(0) else 0.0) {
      val sketch = KllDoublesSketch.wrap(memory)
      if (!failOnEmptySketch && sketch.isEmpty) {
        emptySketchResult(ranks)
      } else {
        sketch.getQuantiles(ranks).map(_.asInstanceOf[Any])
      }
    }
  }
}

/**
 * This is a base class for the above expressions to reduce boilerplate.
 * Each implementor is expected to define four members: one to specify the output data type,
 * one to compute the quantile of an input sketch buffer given a single input rank,
 * one to compute multiple quantiles given an array of ranks (batch API for performance),
 * and failOnEmptySketch, the empty-sketch policy, which each implementor's two-argument
 * constructor reads from spark.sql.legacy.kllSketchGetQuantile.failOnEmptySketch when the
 * function is built. When failOnEmptySketch is false, the result is always nullable and both
 * quantile methods must return emptySketchResult for an empty sketch. When it is true, the
 * result is nullable only when the sketch or the rank is, and both quantile methods call the
 * DataSketches getters directly, which fail on an empty sketch.
 */
abstract class KllSketchGetQuantileBase
    extends BinaryExpression
        with CodegenFallback
        with ImplicitCastInputTypes {
  protected def failOnEmptySketch: Boolean

  /**
   * This method accepts a KLL quantiles Memory segment, wraps it with the corresponding
   * Kll*Sketch.wrap method, and then calls getQuantile on the result.
   * @param memory The input KLL quantiles sketch buffer to extract the quantile from
   * @param rank The input rank to use to compute the quantile
   * @return The result quantile, or null for an empty sketch under the default policy
   */
  protected def kllSketchGetQuantile(memory: Memory, rank: Double): Any

  /**
   * This method accepts a KLL quantiles Memory segment, wraps it with the corresponding
   * Kll*Sketch.wrap method, and then calls getQuantiles on the result (batch API).
   * @param memory The input KLL quantiles sketch buffer to extract the quantiles from
   * @param ranks The input ranks array to use to compute the quantiles
   * @return The result quantiles as an array, or null for an empty sketch under the default policy
   */
  protected def kllSketchGetQuantiles(memory: Memory, ranks: Array[Double]): Array[Any]

  /**
   * Returns the result for a valid empty sketch, such as the sketch that kll_sketch_agg_*
   * returns when it has no non-NULL input values: NULL, as its quantiles are undefined. Like the
   * quantiles of a non-empty sketch, it fails if a rank is not a valid normalized rank.
   * @param ranks The input ranks to check
   * @return null
   */
  protected def emptySketchResult(ranks: Array[Double]): Null = {
    ranks.foreach(QuantilesUtil.checkNormalizedRankBounds)
    null
  }

  /**
   * Helper method to wrap quantile operations with consistent error handling.
   * @param rankForError The rank value to include in error messages
   * @param operation The operation to execute
   * @return The result of the operation
   */
  protected def withQuantileErrorHandling[T](rankForError: Double)(operation: => T): T = {
    try {
      operation
    } catch {
      case e: org.apache.datasketches.common.SketchesArgumentException =>
        if (e.getMessage.contains("normalized rank")) {
          throw QueryExecutionErrors.kllSketchInvalidQuantileRangeError(prettyName)
        } else {
          throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
        }
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }

  /** The output data type for a single value (not array) */
  protected def outputDataType: DataType

  // The rank argument must be foldable (compile-time constant).
  override def checkInputDataTypes(): TypeCheckResult = {
    if (!right.foldable) {
      TypeCheckResult.DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("rank"),
          "inputType" -> toSQLType(right.dataType),
          "inputExpr" -> toSQLExpr(right)))
    } else {
      super.checkInputDataTypes()
    }
  }

  override def nullIntolerant: Boolean = true
  // The default policy returns NULL for an empty sketch even when both inputs are non-NULL.
  override def nullable: Boolean = !failOnEmptySketch || super.nullable
  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      BinaryType,
      TypeCollection(
        DoubleType,
        ArrayType(DoubleType, containsNull = false)))

  override def dataType: DataType = {
    right.dataType match {
      case ArrayType(_, _) => ArrayType(outputDataType, containsNull = false)
      case _ => outputDataType
    }
  }

  override def nullSafeEval(leftInput: Any, rightInput: Any): Any = {
    val buffer = leftInput.asInstanceOf[Array[Byte]]
    val memory = Memory.wrap(buffer)

    rightInput match {
      case null => null
      case num: Double =>
        // Single value case
        kllSketchGetQuantile(memory, num)
      case arrayData: ArrayData =>
        // Array case - use batch API for better performance
        val ranks = arrayData.toDoubleArray()
        val results = kllSketchGetQuantiles(memory, ranks)
        if (results == null) null else new GenericArrayData(results)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Extracts a single value from the quantiles sketch representing the
    desired rank given the input quantile. The desired rank can either be a single value
    or an array. In the latter case, the function will return an array of results of equal
    length to the input array.
    A NULL sketch, scalar NULL quantile, or NULL quantile array returns NULL.
    When a quantile array already has element type BIGINT, NULL elements are treated as zero,
    returning the rank of zero. A NULL-containing array that needs an implicit element cast fails
    analysis. For example, SQL array(3L, NULL) is accepted, but array(3, NULL) fails.
  """,
  arguments = """
    Arguments:
      * left - The sketch buffer to extract the rank from.
        An expression that evaluates to a binary.
      * right - The input quantile, or array of quantiles, to compute the rank for.
        An expression that evaluates to a long or array. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_bigint(col), 3) > 0.3 FROM VALUES (1), (2), (3), (4), (5) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetRankBigint(left: Expression, right: Expression)
    extends KllSketchGetRankBase {
  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_get_rank_bigint"
  override def inputDataType: DataType = LongType
  override def kllSketchGetRank(memory: Memory, quantile: Any): Double = {
    withRankErrorHandling {
      KllLongsSketch.wrap(memory).getRank(quantile.asInstanceOf[Long])
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Extracts a single value from the quantiles sketch representing the
    desired rank given the input quantile. The desired rank can either be a single value
    or an array. In the latter case, the function will return an array of results of equal
    length to the input array.
    A NULL sketch, scalar NULL quantile, or NULL quantile array returns NULL.
    When a quantile array already has element type FLOAT, NULL elements are treated as zero,
    returning the rank of zero. A NULL-containing array that needs an implicit element cast fails
    analysis. For example, SQL array(3.0F, NULL) is accepted, but array(3.0, NULL) fails.
  """,
  arguments = """
    Arguments:
      * left - The sketch buffer to extract the rank from.
        An expression that evaluates to a binary.
      * right - The input quantile, or array of quantiles, to compute the rank for.
        An expression that evaluates to a float or array. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_float(col), 3.0) > 0.3 FROM VALUES (CAST(1.0 AS FLOAT)), (CAST(2.0 AS FLOAT)), (CAST(3.0 AS FLOAT)), (CAST(4.0 AS FLOAT)), (CAST(5.0 AS FLOAT)) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetRankFloat(left: Expression, right: Expression)
    extends KllSketchGetRankBase {
  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_get_rank_float"
  override def inputDataType: DataType = FloatType
  override def kllSketchGetRank(memory: Memory, quantile: Any): Double = {
    withRankErrorHandling {
      KllFloatsSketch.wrap(memory).getRank(quantile.asInstanceOf[Float])
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(left, right) - Extracts a single value from the quantiles sketch representing the
    desired rank given the input quantile. The desired rank can either be a single value
    or an array. In the latter case, the function will return an array of results of equal
    length to the input array.
    A NULL sketch, scalar NULL quantile, or NULL quantile array returns NULL.
    When a quantile array already has element type DOUBLE, NULL elements are treated as zero,
    returning the rank of zero. A NULL-containing array that needs an implicit element cast fails
    analysis. For example, SQL array(3.0D, NULL) is accepted, but array(3.0, NULL) fails.
  """,
  arguments = """
    Arguments:
      * left - The sketch buffer to extract the rank from.
        An expression that evaluates to a binary.
      * right - The input quantile, or array of quantiles, to compute the rank for.
        An expression that evaluates to a double or array. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(kll_sketch_agg_double(col), 3.0) > 0.3 FROM VALUES (CAST(1.0 AS DOUBLE)), (CAST(2.0 AS DOUBLE)), (CAST(3.0 AS DOUBLE)), (CAST(4.0 AS DOUBLE)), (CAST(5.0 AS DOUBLE)) tab(col);
       true
  """,
  group = "sketch_funcs",
  since = "4.1.0")
case class KllSketchGetRankDouble(left: Expression, right: Expression)
    extends KllSketchGetRankBase {
  override def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Expression =
    copy(left = newLeft, right = newRight)
  override def prettyName: String = "kll_sketch_get_rank_double"
  override def inputDataType: DataType = DoubleType
  override def kllSketchGetRank(memory: Memory, quantile: Any): Double = {
    withRankErrorHandling {
      KllDoublesSketch.wrap(memory).getRank(quantile.asInstanceOf[Double])
    }
  }
}

/**
 * This is a base class for the above expressions to reduce boilerplate.
 * Each implementor is expected to define two methods, one to specify the input argument data type,
 * and another to compute the rank of an input sketch buffer given the input quantile.
 *
 * TODO: On a valid empty sketch, these rank getters still fail with KLL_INVALID_INPUT_SKETCH_BUFFER
 * for scalar or nonempty-array requests; a typed empty quantile array returns an empty array.
 * By default, the quantile getters return NULL for an empty sketch (see
 * KllSketchGetQuantileBase.emptySketchResult). The rank getters' behavior is deliberately left
 * unchanged for now, because their result for an empty sketch has not been decided.
 */
abstract class KllSketchGetRankBase
    extends BinaryExpression
        with CodegenFallback
        with ImplicitCastInputTypes {
  /**
   * Helper method to wrap rank operations with consistent error handling.
   * @param operation The operation to execute
   * @return The result of the operation
   */
  protected def withRankErrorHandling[T](operation: => T): T = {
    try {
      operation
    } catch {
      case _: Exception =>
        throw QueryExecutionErrors.kllInvalidInputSketchBuffer(prettyName)
    }
  }

  protected def inputDataType: DataType

  /**
   * This method accepts a KLL quantiles Memory segment, wraps it with the corresponding
   * Kll*Sketch.wrap method, and then calls getRank on the result.
   * @param memory The input KLL quantiles sketch buffer to extract the rank from
   * @param quantile The input quantile to use to compute the rank
   * @return The result rank
   */
  protected def kllSketchGetRank(memory: Memory, quantile: Any): Double

  // The quantile argument must be foldable (compile-time constant).
  override def checkInputDataTypes(): TypeCheckResult = {
    if (!right.foldable) {
      TypeCheckResult.DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("quantile"),
          "inputType" -> toSQLType(right.dataType),
          "inputExpr" -> toSQLExpr(right)))
    } else {
      super.checkInputDataTypes()
    }
  }

  override def nullIntolerant: Boolean = true
  override def inputTypes: Seq[AbstractDataType] = {
    Seq(
      BinaryType,
      TypeCollection(
        inputDataType,
        ArrayType(inputDataType, containsNull = false)))
  }
  override def dataType: DataType = {
    right.dataType match {
      case ArrayType(_, _) => ArrayType(DoubleType, containsNull = false)
      case _ => DoubleType
    }
  }

  override def nullSafeEval(leftInput: Any, rightInput: Any): Any = {
    val buffer: Array[Byte] = leftInput.asInstanceOf[Array[Byte]]
    val memory: Memory = Memory.wrap(buffer)

    rightInput match {
      case null => null
      case value if !value.isInstanceOf[ArrayData] =>
        // Single value case
        kllSketchGetRank(memory, value)
      case arrayData: ArrayData =>
        // Array case - use direct iteration to avoid multiple array allocations
        val numElements = arrayData.numElements()
        val results = new Array[Double](numElements)
        var i = 0
        inputDataType match {
          case LongType =>
            while (i < numElements) {
              results(i) = kllSketchGetRank(memory, arrayData.getLong(i))
              i += 1
            }
          case FloatType =>
            while (i < numElements) {
              results(i) = kllSketchGetRank(memory, arrayData.getFloat(i))
              i += 1
            }
          case DoubleType =>
            while (i < numElements) {
              results(i) = kllSketchGetRank(memory, arrayData.getDouble(i))
              i += 1
            }
        }
        new GenericArrayData(results)
    }
  }
}


