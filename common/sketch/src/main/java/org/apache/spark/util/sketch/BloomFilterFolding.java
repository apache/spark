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

package org.apache.spark.util.sketch;

import org.apache.spark.annotation.Private;

/**
 * Folds a bloom filter into a smaller one. For Spark's runtime bloom filters, not a public API.
 * It can change or go away in any release.
 */
@Private
public final class BloomFilterFolding {

  private BloomFilterFolding() {}

  /**
   * The number of bits of a filter for `numBits` bits that folds furthest. It is `numBits` rounded
   * up to a power of 2 of 64-bit words, and `maxNumBits` rounded down to one at most, since each
   * fold halves a filter with an even number of words. It is one word at least, and 2^30 words at
   * most, the largest power of 2 of words that a `BitArray` holds.
   */
  public static long foldableNumBits(long numBits, long maxNumBits) {
    long maxWords =
      Long.highestOneBit(Math.max(1L, Math.min(maxNumBits / Long.SIZE, 1L << 30)));
    long words = BitArray.numWords(Math.min(Math.max(1L, numBits), maxWords * Long.SIZE));
    long rounded = Long.highestOneBit(words);
    return (rounded < words ? rounded << 1 : rounded) * Long.SIZE;
  }

  /**
   * The number of items that `numBits` bits hold at `fpp`. A filter that `BloomFilter.create`
   * builds for them gets about the optimal number of hash functions for `fpp`, `-log2(fpp)`,
   * which a fold keeps.
   */
  public static long numItemsAtFpp(long numBits, double fpp) {
    return Math.max(1L, Math.round(numBits * Math.log(2) * Math.log(2) / -Math.log(fpp)));
  }

  /**
   * `filter` folded into the smallest filter whose expected false positive probability is within
   * `fpp`. Each fold halves the filter, ORing the two bits of it that map to one bit of the half.
   * So the folded filter is the one the same items give at that size, with the same number of hash
   * functions and seed. It merges only with a filter of that size.
   *
   * `filter` itself when no fold keeps `fpp`, and for a filter of a version other than 3. A
   * version 2 filter does not keep its expected false positive probability once it is small. A
   * filter folds while it has an even number of 64-bit words.
   */
  public static BloomFilter foldToFpp(BloomFilter filter, double fpp) {
    if (!(filter instanceof BloomFilterImplV3 bloom)) {
      return filter;
    }
    BloomFilterImplV3 result = bloom;
    // A fold never lowers the share of set bits, so the first fold over `fpp` ends the search.
    while (result.bitSize() % (2 * Long.SIZE) == 0) {
      BloomFilterImplV3 half = result.folded();
      if (half.expectedFpp() > fpp) {
        break;
      }
      result = half;
    }
    return result;
  }
}
