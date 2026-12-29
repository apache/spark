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
package org.apache.spark.sql.connector.catalog.functions;

import org.apache.spark.annotation.Evolving;
import org.apache.spark.sql.connector.expressions.Literal;

/**
 * Base class for user-defined functions that can be 'reduced' on another function.
 *
 * A function f_source(x) is 'reducible' on another function f_target(x) if
 * <ul>
 *   <li> There exists a reducer function r(x) such that r(f_source(x)) = f_target(x)
 *        for all input x, or </li>
 *   <li> More generally, there exists reducer functions r1(x) and r2(x) such that
 *        r1(f_source(x)) = r2(f_target(x)) for all input x. </li>
 * </ul>
 * <p>
 * Examples:
 * <ul>
 *    <li>Bucket functions where one side has reducer
 *    <ul>
 *        <li>f_source(x) = bucket(4, x)</li>
 *        <li>f_target(x) = bucket(2, x)</li>
 *        <li>r(x) = x % 2</li>
 *    </ul>
 *
 *    <li>Bucket functions where both sides have reducer
 *    <ul>
 *        <li>f_source(x) = bucket(16, x)</li>
 *        <li>f_target(x) = bucket(12, x)</li>
 *        <li>r1(x) = x % 4</li>
 *        <li>r2(x) = x % 4</li>
 *    </ul>
 *
 *    <li>Date functions
 *    <ul>
 *        <li>f_source(x) = hours(x)</li>
 *        <li>f_target(x) = days(x)</li>
 *        <li>r(x) = Math.floorDiv(x, 24)</li>
 *     </ul>
 * </ul>
 * <p>
 * Each overload throws {@link UnsupportedOperationException} by default, which Spark reads as that
 * overload not being implemented; see the dispatch order on
 * {@link #reducer(Literal[], ReducibleFunction, Literal[])}. Unlike {@code null}, a direction that
 * implements no reducer also stops Spark from using the other function's reducer (see below).
 * <p>
 * Spark asks both functions of a pair for a reducer onto the other. A reducer from one of the two
 * functions, with {@code null} from the other, is read as r(f_source(x)) = f_target(x), so only
 * the source side is reduced. A pair that needs a reducer on each side, such as two bucket counts
 * that reduce onto their greatest common divisor, returns one from each function. A reducer is not
 * used when the other function implements no reducer for the pair, since Spark then cannot tell
 * whether that reducer is one-sided. Spark does not ask a pair of one function, the same canonical
 * name and literal parameters on both sides, whose result types agree: it reads such a pair's
 * keys as they stand.
 *
 * @param <I> reducer function input type
 * @param <O> reducer function output type
 * @since 4.0.0
 */
@Evolving
public interface ReducibleFunction<I, O> {

  /**
   * Generic reducer for parameterized functions (bucket, truncate, etc.).
   *
   * If this function is 'reducible' on another function, return the {@link Reducer}.
   * <p>
   * Each parameter is a {@link Literal} carrying both its value and data type, such as a bucket
   * count, a truncate width, or a {@code CalendarInterval}. {@link Literal#value()} is Spark's
   * internal representation (e.g. {@code UTF8String} for strings, {@code Decimal} for decimals);
   * use {@link Literal#dataType()} to interpret it rather than assuming a JVM type. Spark does not
   * call this method for a pair where either side has a null literal or a literal of array, map,
   * struct or UDT type; such a pair is not reducible, so Spark does not pair the two transforms
   * unless they are the same. Nor for a transform with a {@code FLOAT} or {@code DOUBLE} literal,
   * alone or nested: Spark's literal equality equates every NaN with every other, and a top-level
   * {@code 0.0} with {@code -0.0}, so it cannot tell such transforms apart, and a scan partitioned
   * by one reports no partitioning. Nor does it call it when a literal's type differs from the one
   * the function declares at its position in {@code inputTypes()}, or, for a transform with a
   * literal parameter, when {@code inputTypes()} cannot be read; it then treats this method as not
   * implemented, see the dispatch order below. A literal past the declared arity has no declared
   * type, so it is passed as it is.
   * <p>
   * {@code thisParams} and {@code otherParams} hold each side's own literal parameters and may have
   * different lengths -- for example a zero-parameter transform reducing onto a one-parameter one.
   * Implementations must check each array's length before indexing into it. Each call gets its own
   * arrays, but the literal values may be shared, so implementations must not modify them.
   * Spark asks this method only when the two transforms' arguments line up position by position,
   * so {@code days(ts)} may be offered {@code truncate(ts, 3)} but never {@code bucket(4, ts)};
   * a {@code bucket(n, col)} paired with a transform with no parameter is offered
   * {@link #reducer(ReducibleFunction)} instead.
   * <p>
   * Returning {@code null} means "not reducible for these parameters" and is authoritative:
   * Spark consults no other overload. Spark reduces only one side of a pair when the other
   * function answers, by returning {@code null}, and only with a reducer that satisfies
   * {@code r(f1(x)) = f2(x)}; if the other function implements no reducer for the pair, the pair
   * is not reducible, and Spark logs at INFO, once per pair of transforms, that it does not use the
   * reducer. Where the other function was not asked this overload because a literal's type, on
   * either side, differs from the one its function declares, the warning described below says so
   * instead. Dispatch order: Spark tries this generalized overload first, for every pair it asks
   * about whose arguments line up. It asks only when a join may reduce its keys (see
   * {@code spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled}), and not for a pair
   * of one function whose result types agree (see the class documentation).
   * Only if it is not implemented (throws {@link UnsupportedOperationException}) does Spark fall
   * back: to {@link #reducer(ReducibleFunction)} when neither side has a parameter, or to the
   * deprecated {@code reducer(int, ReducibleFunction, int)} overload when both sides are
   * {@code bucket(n, col)} transforms with a non-null count. If every eligible overload throws
   * {@link UnsupportedOperationException}, Spark logs an "implements no reducer" warning, or, when
   * this overload was not asked because a literal's type differs from the declared one, a warning
   * that says so, once per function class. It logs neither for a {@code bucket(n, col)} paired with
   * a transform with no parameter, which is never asked this overload. Any other exception fails
   * the query. Spark may ask for the same pair more than once while planning, so an implementation
   * must give the same answer each time.
   * <p>
   * Examples:
   * <ul>
   *     <li>bucket(4, x) and bucket(2, x): thisParams = [4], otherParams = [2]</li>
   *     <li>truncate(x, 3) and truncate(x, 5): thisParams = [3], otherParams = [5]</li>
   *     <li>hypothetical range_bucket(x, 0L, 100L, 4): thisParams = [0L, 100L, 4]</li>
   * </ul>
   *
   * @param thisParams literal parameters for this function (may differ in length from otherParams)
   * @param otherFunction the other parameterized function
   * @param otherParams literal parameters for the other function (may differ in length from
   *                    thisParams)
   * @return a reduction function if reducible, null otherwise. Where no other overload of this
   *         function answers for the pair, return null rather than keep the default if another
   *         function may reduce onto this one: the default's exception then stops Spark from
   *         using that function's reducer.
   * @since 4.5.0
   */
  default Reducer<I, O> reducer(
          Literal<?>[] thisParams,
          ReducibleFunction<?, ?> otherFunction,
          Literal<?>[] otherParams) {
    throw new UnsupportedOperationException();
  }

  /**
   * This method is for the bucket function. Spark offers it only a pair of transforms both resolved
   * from a {@code bucket(n, col)} transform, a sorted bucket with no sort columns included, and
   * only when the generalized overload is not implemented, or was not asked because a count's type
   * differs from the one the function declares or {@code inputTypes()} cannot be read.
   *
   * If this bucket function is 'reducible' on another bucket function,
   * return the {@link Reducer} function.
   * <p>
   * For example, to return reducer for reducing f_source = bucket(4, x) on f_target = bucket(2, x)
   * <ul>
   *     <li>thisBucketFunction = bucket</li>
   *     <li>thisNumBuckets = 4</li>
   *     <li>otherBucketFunction = bucket</li>
   *     <li>otherNumBuckets = 2</li>
   * </ul>
   *
   * @param thisNumBuckets parameter for this function
   * @param otherBucketFunction the other parameterized function
   * @param otherNumBuckets parameter for the other function
   * @return a reduction function if it is reducible, null if not. Return null rather than
   *         keep the default when another function may reduce onto this one: the default's
   *         exception also stops Spark from using that function's reducer.
   * @deprecated as of 4.5.0. Please override
   *     {@link #reducer(Literal[], ReducibleFunction, Literal[])} instead.
   *     The new overload supports transforms with any number of parameters, of the types it
   *     describes (e.g. truncate width, multi-arg range buckets), not just a single int.
   */
  @Deprecated(since = "4.5.0")
  default Reducer<I, O> reducer(
      int thisNumBuckets,
      ReducibleFunction<?, ?> otherBucketFunction,
      int otherNumBuckets) {
    throw new UnsupportedOperationException();
  }

  /**
   * This method is for a pair of transforms that have no literal parameters, such as
   * {@code days(x)} and {@code hours(x)}, and for a {@code bucket(n, col)} paired with a transform
   * with no parameter over the same kind of column. Spark asks it for the former only when the
   * generalized {@link #reducer(Literal[], ReducibleFunction, Literal[])} is not implemented, and
   * for the latter as the only overload, since their arguments do not line up. No other pair where
   * a side has a parameter is offered it. A bucket function that a transform with no parameter may
   * reduce onto keeps that reduce by returning {@code null} from this method.
   *
   * If this function is 'reducible' on another function, return the {@link Reducer} function.
   * <p>
   * Example of reducing f_source = hours(x) on f_target = days(x)
   * <ul>
   *     <li>thisFunction = hours</li>
   *     <li>otherFunction = days</li>
   * </ul>
   *
   * @param otherFunction the other function
   * @return a reduction function if it is reducible, null if not. Return null rather than
   *         keep the default when another function may reduce onto this one: the default's
   *         exception also stops Spark from using that function's reducer.
   */
  default Reducer<I, O> reducer(ReducibleFunction<?, ?> otherFunction) {
    throw new UnsupportedOperationException();
  }
}
