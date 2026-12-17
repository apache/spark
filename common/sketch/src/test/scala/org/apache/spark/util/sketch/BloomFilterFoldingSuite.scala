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

package org.apache.spark.util.sketch

import scala.util.Random

import org.scalatest.funsuite.AnyFunSuite // scalastyle:ignore funsuite

class BloomFilterFoldingSuite extends AnyFunSuite { // scalastyle:ignore funsuite

  // An empty V3 filter with `numHashFunctions` hash functions and `numBits` bits.
  private def filter(numHashFunctions: Int, numBits: Long): BloomFilterImplV3 =
    new BloomFilterImplV3(numHashFunctions, numBits, 7)

  test("a folded filter is the filter the same items give at the smaller size") {
    val r = new Random(37)
    for (numWords <- Seq(16, 1024); folds <- Seq(1, 2, 4, 6, 10) if (1 << folds) <= numWords;
        numHashFunctions <- Seq(1, 5, 23)) {
      val large = filter(numHashFunctions, numWords * 64L)
      val small = filter(numHashFunctions, numWords * 64L >> folds)
      Seq.fill(numWords * 16 >> folds)(r.nextLong()).foreach { item =>
        large.putLong(item)
        small.putLong(item)
      }
      assert(large.foldedExpectedFpp() == large.folded().expectedFpp())
      val folded = (1 to folds).foldLeft(large)((f, _) => f.folded())
      assert(folded == small, s"$numWords words folded $folds times, k = $numHashFunctions")
    }
  }

  test("foldToFpp folds to the smallest filter within the fpp") {
    val r = new Random(42)
    val fpp = 0.01
    for (numItems <- Seq(50000, 10000, 1000, 10)) {
      // The optimal number of hash functions for the fpp, -log2(fpp) rounded.
      val large = filter(numHashFunctions = 7, numBits = 1L << 20)
      val items = Seq.fill(numItems)(r.nextLong())
      items.foreach(large.putLong)
      val folded = BloomFilterFolding.foldToFpp(large, fpp).asInstanceOf[BloomFilterImplV3]
      assert(folded.bitSize() < large.bitSize(), s"$numItems items")
      assert(folded.expectedFpp() <= fpp, s"$numItems items")
      assert(folded.bitSize() == 64 || folded.folded().expectedFpp() > fpp, s"$numItems items")
      assert(items.forall(folded.mightContainLong), s"$numItems items")
    }
    // A filter over the fpp does not fold.
    val full = BloomFilter.create(BloomFilter.Version.V3, 100, 1024, 0)
    Seq.fill(1000)(r.nextLong()).foreach(full.putLong)
    assert(full.expectedFpp() > fpp && (BloomFilterFolding.foldToFpp(full, fpp) eq full))
  }

  test("foldToFpp stops at an odd number of words, and folds only V3") {
    // A filter folds while it has an even number of words, so 12 words fold to 3.
    val twelveWords = BloomFilter.create(BloomFilter.Version.V3, 100, 12 * 64, 0)
    twelveWords.putLong(1L)
    assert(BloomFilterFolding.foldToFpp(twelveWords, 0.5).bitSize() == 3 * 64)
    val oddWords = BloomFilter.create(BloomFilter.Version.V3, 100, 3 * 64, 0)
    oddWords.putLong(1L)
    assert(BloomFilterFolding.foldToFpp(oddWords, 0.5) eq oddWords)
    // A fold of it would drop its last word.
    intercept[IllegalStateException](oddWords.asInstanceOf[BloomFilterImplV3].folded())
    intercept[IllegalStateException](oddWords.asInstanceOf[BloomFilterImplV3].foldedExpectedFpp())

    Seq(BloomFilter.Version.V1, BloomFilter.Version.V2).foreach { version =>
      val other = BloomFilter.create(version, 1, 1024, 0)
      other.putLong(1L)
      assert(BloomFilterFolding.foldToFpp(other, 0.5) eq other, version)
    }
  }

  test("a filter for numItemsAtFpp items gets the optimal number of hash functions") {
    for (numBits <- Seq(1L << 14, 1L << 26); (fpp, k) <- Seq(0.5 -> 1, 0.1 -> 3, 0.01 -> 7,
        1e-6 -> 20)) {
      val bloom = BloomFilter.create(BloomFilter.Version.V3,
        BloomFilterFolding.numItemsAtFpp(numBits, fpp), numBits, 0)
      assert(bloom.asInstanceOf[BloomFilterImplV3].numHashFunctions == k, s"$numBits bits, $fpp")
    }
  }

  test("foldableNumBits rounds up to a power of 2 of words, within the max rounded down") {
    val max = 1L << 26
    assert(BloomFilterFolding.foldableNumBits(0, max) == 64)
    assert(BloomFilterFolding.foldableNumBits(64, max) == 64)
    assert(BloomFilterFolding.foldableNumBits(65, max) == 128)
    assert(BloomFilterFolding.foldableNumBits(9585, max) == 16384)
    assert(BloomFilterFolding.foldableNumBits(max, max) == max)
    assert(BloomFilterFolding.foldableNumBits(Long.MaxValue, max) == max)
    // 10^7 bits are 156250 words, so a foldable filter has 131072 words at most.
    assert(BloomFilterFolding.foldableNumBits(1L << 20, 10000000) == (1L << 20))
    assert(BloomFilterFolding.foldableNumBits(9000000, 10000000) == 131072 * 64)
    assert(BloomFilterFolding.foldableNumBits(1, 1) == 64)
    assert(BloomFilterFolding.foldableNumBits(Long.MaxValue, Long.MaxValue) == (1L << 30) * 64)
  }
}
