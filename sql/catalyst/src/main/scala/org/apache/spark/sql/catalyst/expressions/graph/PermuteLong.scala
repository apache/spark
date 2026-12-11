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

package org.apache.spark.sql.catalyst.expressions.graph

import scala.util.Random

import org.apache.spark.sql.catalyst.expressions.{ExpectsInputTypes, Expression, Literal,
  TernaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.types.{AbstractDataType, DataType, LongType}

/**
 * A keyed pseudo-random permutation of 64-bit integers: `permute_long(x, keyA, keyB)`.
 *
 * Graph algorithms use it to relabel vertices in a random order without losing their identity,
 * for example the randomized contraction of the connected components. They rely only on these
 * properties:
 *   - For a fixed key, it is a bijection of all the `LONG` values: distinct inputs give distinct
 *     outputs.
 *   - For a random key, the order of the outputs looks random: the element of a set of inputs
 *     with the minimal output is close to uniformly distributed, whatever the inputs are, for
 *     example consecutive IDs.
 *   - The family is closed under composition: `PermuteLong.andThen` computes on the driver the
 *     key of applying two keys one after the other, and for every `x`,
 *     `permute(x, andThen(k1, k2)) == permute(permute(x, k1), k2)` exactly. The reverse pass of
 *     the randomized contraction depends on it: it maps the labels of an earlier iteration to the
 *     labels of the last iteration with one call of this expression and the composed key of all
 *     the later iterations, instead of one call per iteration. If the equality does not hold, the
 *     vertices of one component get different labels. No inverse permutation is needed.
 *
 * The current family is the affine map `keyA * x + keyB` over the finite field GF(2^64) with the
 * irreducible polynomial x^64 + x^4 + x^3 + x + 1, as in Boegeholz, Brand and Todor, "In-database
 * connected component analysis", ICDE 2020, where `keyA` is not 0. Multiplication is the
 * carry-less product of the bit vectors reduced by the polynomial, and addition is XOR.
 *
 * This expression is a separate class, not a UDF, so that native execution engines can replace it
 * in physical plans. A replacement must return exactly the same values: keys are composed on the
 * driver by this class, so a different permutation breaks the results of the algorithms. The
 * values are pinned in `PermuteLongSuite`. Carry-less multiplication instructions (such as
 * PCLMULQDQ on x86 or PMULL on ARM) compute it much faster than the bit loop of `permute`.
 *
 * Inputs: all three arguments are `LONG`, without implicit casts. The keys are usually literals.
 * The result is NULL if any argument is NULL. It is deterministic.
 */
case class PermuteLong(child: Expression, keyA: Expression, keyB: Expression)
  extends TernaryExpression with ExpectsInputTypes {

  override def first: Expression = child

  override def second: Expression = keyA

  override def third: Expression = keyB

  override def dataType: DataType = LongType

  override def inputTypes: Seq[AbstractDataType] = Seq(LongType, LongType, LongType)

  override def nullIntolerant: Boolean = true

  override def prettyName: String = "permute_long"

  override protected def nullSafeEval(x: Any, a: Any, b: Any): Any =
    PermuteLong.permute(x.asInstanceOf[Long], a.asInstanceOf[Long], b.asInstanceOf[Long])

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val permuteLong = PermuteLong.getClass.getName.stripSuffix("$")
    defineCodeGen(ctx, ev, (x, a, b) => s"$permuteLong.permute($x, $a, $b)")
  }

  override protected def withNewChildrenInternal(
      newFirst: Expression,
      newSecond: Expression,
      newThird: Expression): PermuteLong =
    copy(child = newFirst, keyA = newSecond, keyB = newThird)
}

object PermuteLong {

  /**
   * The key of a permutation.
   *
   * @param a
   *   the multiplier, not 0
   * @param b
   *   the addend
   */
  case class Key(a: Long, b: Long)

  /** The key of the identity permutation. */
  val IDENTITY: Key = Key(1L, 0L)

  /** The lower 64 bits of the irreducible polynomial x^64 + x^4 + x^3 + x + 1. */
  private val IRREDUCIBLE_POLYNOMIAL: Long = 0x1bL

  /**
   * The expression that permutes `child` with `key`.
   *
   * @param child
   *   a `LONG` expression
   * @param key
   *   the key
   * @return
   *   the expression
   */
  def apply(child: Expression, key: Key): PermuteLong =
    PermuteLong(child, Literal(key.a), Literal(key.b))

  /**
   * Permutes `x`: computes `a * x + b` over GF(2^64). Called by the generated code.
   *
   * @param x
   *   the value to permute
   * @param a
   *   the multiplier of the key, not 0 for a bijection
   * @param b
   *   the addend of the key
   * @return
   *   the permuted value
   */
  def permute(x: Long, a: Long, b: Long): Long = {
    var product = 0L
    var multiplier = a
    var rest = x
    while (rest != 0L) {
      if ((rest & 1L) != 0L) {
        product ^= multiplier
      }
      rest >>>= 1
      // Multiplies by the polynomial x: a shift, reduced when the degree reaches 64.
      multiplier = if (multiplier < 0L) {
        (multiplier << 1) ^ IRREDUCIBLE_POLYNOMIAL
      } else {
        multiplier << 1
      }
    }
    product ^ b
  }

  /**
   * Permutes `x` with `key`. See `permute(x, a, b)`.
   *
   * @param x
   *   the value to permute
   * @param key
   *   the key
   * @return
   *   the permuted value
   */
  def permute(x: Long, key: Key): Long = permute(x, key.a, key.b)

  /**
   * The key of applying `first`, then `second`: for every `x`,
   * `permute(x, andThen(first, second)) == permute(permute(x, first), second)`.
   *
   * @param first
   *   the key applied first
   * @param second
   *   the key applied second
   * @return
   *   the key of the composition
   */
  def andThen(first: Key, second: Key): Key = {
    // second(first(x)) = A * (a * x + b) + B = (A * a) * x + (A * b + B)
    Key(permute(first.a, second.a, 0L), permute(first.b, second.a, second.b))
  }

  /**
   * A random key of a bijection.
   *
   * @param random
   *   the source of randomness
   * @return
   *   the key
   */
  def randomKey(random: Random): Key = {
    var a = 0L
    while (a == 0L) {
      a = random.nextLong()
    }
    Key(a, random.nextLong())
  }
}
