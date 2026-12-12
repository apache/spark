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

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions.{ExpressionEvalHelper, Literal}
import org.apache.spark.sql.types.{IntegerType, LongType}

class PermuteLongSuite extends SparkFunSuite with ExpressionEvalHelper {

  // (x, a, b, a * x + b over GF(2^64)), computed by the C function `axplusb` of Fig. 7 in
  // Boegeholz, Brand and Todor, ICDE 2020. A native replacement must return the same values.
  private val referenceValues = Seq(
    (0L, 1L, 0L, 0L),
    (12345L, 1L, 0L, 12345L),
    (2L, 27L, 7L, 49L),
    (Long.MinValue, 2L, 0L, 27L),
    (2L, Long.MinValue, 0L, 27L),
    (-1L, -1L, 0L, 6148914691236517139L),
    (-1L, -1L, -1L, -6148914691236517140L),
    (1147797409030816545L, 81985529216486895L, 42L, 326554589817566928L),
    (4437113781045784766L, -4962768465676381896L, -6688467811848818630L, 2966608909608503362L),
    (3L, 3L, 0L, 5L),
    (1L, -7046029254386353131L, Long.MinValue, 2177342782468422677L),
    (Long.MaxValue, 7L, 0L, 9223372036854775782L))

  test("the values of the paper") {
    referenceValues.foreach { case (x, a, b, expected) =>
      assert(PermuteLong.permute(x, a, b) === expected, s"x = $x, a = $a, b = $b")
      // Both the interpreted and the generated code.
      checkEvaluation(PermuteLong(Literal(x), Literal(a), Literal(b)), expected)
    }
  }

  test("NULL in any argument gives NULL") {
    val nullLong = Literal.create(null, LongType)
    checkEvaluation(PermuteLong(nullLong, Literal(1L), Literal(2L)), null)
    checkEvaluation(PermuteLong(Literal(1L), nullLong, Literal(2L)), null)
    checkEvaluation(PermuteLong(Literal(1L), Literal(2L), nullLong), null)
    assert(PermuteLong(nullLong, Literal(1L), Literal(2L)).nullIntolerant)
  }

  test("only LONG arguments") {
    assert(PermuteLong(Literal(1L), Literal(2L), Literal(3L)).checkInputDataTypes().isSuccess)
    assert(PermuteLong(Literal(1), Literal(2L), Literal(3L)).checkInputDataTypes().isFailure)
    assert(PermuteLong(Literal(1L), Literal(2), Literal(3L)).checkInputDataTypes().isFailure)
    assert(PermuteLong(Literal(1L), Literal(2L), Literal(3)).checkInputDataTypes().isFailure)
    assert(
      PermuteLong(Literal.create(null, IntegerType), Literal(2L), Literal(3L))
        .checkInputDataTypes()
        .isFailure)
  }

  test("a random key gives a bijection") {
    val random = new Random(7L)
    (0 until 5).foreach { _ =>
      val key = PermuteLong.randomKey(random)
      assert(key.a !== 0L)
      // Consecutive IDs, the extremes and the IDs around them.
      val inputs = (-50000L to 50000L) ++ (Long.MaxValue - 1000L to Long.MaxValue) ++
        (Long.MinValue to Long.MinValue + 1000L)
      assert(inputs.map(PermuteLong.permute(_, key)).distinct.length === inputs.length)
    }
  }

  test("andThen is the composition") {
    val random = new Random(11L)
    (0 until 100).foreach { _ =>
      val first = PermuteLong.randomKey(random)
      val second = PermuteLong.randomKey(random)
      val composed = PermuteLong.andThen(first, second)
      (Seq(0L, 1L, -1L, Long.MinValue, Long.MaxValue) ++ Seq.fill(20)(random.nextLong()))
        .foreach { x =>
          assert(
            PermuteLong.permute(x, composed) ===
              PermuteLong.permute(PermuteLong.permute(x, first), second))
        }
      assert(PermuteLong.andThen(PermuteLong.IDENTITY, first) === first)
      assert(PermuteLong.andThen(first, PermuteLong.IDENTITY) === first)
    }
  }

  test("the identity key") {
    Seq(0L, 1L, -1L, Long.MinValue, Long.MaxValue, 123456789L).foreach { x =>
      assert(PermuteLong.permute(x, PermuteLong.IDENTITY) === x)
    }
  }

  test("pretty name") {
    assert(PermuteLong(Literal(1L), Literal(2L), Literal(3L)).prettyName === "permute_long")
  }
}
