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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

final class BitArray {
  private final long[] data;
  private long bitCount;

  static int numWords(long numBits) {
    if (numBits <= 0) {
      throw new IllegalArgumentException("numBits must be positive, but got " + numBits);
    }
    long numWords = (long) Math.ceil(numBits / 64.0);
    if (numWords > Integer.MAX_VALUE) {
      throw new IllegalArgumentException("Can't allocate enough space for " + numBits + " bits");
    }
    return (int) numWords;
  }

  BitArray(long numBits) {
    this(new long[numWords(numBits)]);
  }

  private BitArray(long[] data) {
    this.data = data;
    long bitCount = 0;
    for (long word : data) {
      bitCount += Long.bitCount(word);
    }
    this.bitCount = bitCount;
  }

  /** Returns true if the bit changed value. */
  boolean set(long index) {
    if (!get(index)) {
      data[(int) (index >>> 6)] |= (1L << index);
      bitCount++;
      return true;
    }
    return false;
  }

  boolean get(long index) {
    return (data[(int) (index >>> 6)] & (1L << index)) != 0;
  }

  /** Number of bits */
  long bitSize() {
    return (long) data.length * Long.SIZE;
  }

  /** Number of set bits (1s) */
  long cardinality() {
    return bitCount;
  }

  /** Combines the two BitArrays using bitwise OR. */
  void putAll(BitArray array) {
    assert data.length == array.data.length : "BitArrays must be of equal length when merging";
    long bitCount = 0;
    for (int i = 0; i < data.length; i++) {
      data[i] |= array.data[i];
      bitCount += Long.bitCount(data[i]);
    }
    this.bitCount = bitCount;
  }

  /** Combines the two BitArrays using bitwise AND. */
  void and(BitArray array) {
    assert data.length == array.data.length : "BitArrays must be of equal length when merging";
    long bitCount = 0;
    for (int i = 0; i < data.length; i++) {
      data[i] &= array.data[i];
      bitCount += Long.bitCount(data[i]);
    }
    this.bitCount = bitCount;
  }

  /**
   * This array folded into half its size by ORing each pair of adjacent bits, where bit `i` goes
   * to bit `i / 2`. It needs an even number of words.
   */
  BitArray foldPairs() {
    checkEvenNumberOfWords();
    long[] folded = new long[data.length / 2];
    for (int i = 0; i < folded.length; i++) {
      folded[i] = orOfPairs(data[2 * i]) | (orOfPairs(data[2 * i + 1]) << 32);
    }
    return new BitArray(folded);
  }

  /** The number of set bits of `foldPairs()`, without building it. */
  long foldedCardinality() {
    checkEvenNumberOfWords();
    long count = 0;
    for (int i = 0; i < data.length; i += 2) {
      count += Long.bitCount(orOfPairs(data[i]) | (orOfPairs(data[i + 1]) << 32));
    }
    return count;
  }

  // A fold of an odd number of words would drop the last one, and its items with it.
  private void checkEvenNumberOfWords() {
    if (data.length % 2 != 0) {
      throw new IllegalStateException("The number of words must be even: " + data.length);
    }
  }

  // The OR of each pair of adjacent bits of `word`, in its low 32 bits.
  private static long orOfPairs(long word) {
    long x = (word | (word >>> 1)) & 0x5555555555555555L;
    x = (x | (x >>> 1)) & 0x3333333333333333L;
    x = (x | (x >>> 2)) & 0x0f0f0f0f0f0f0f0fL;
    x = (x | (x >>> 4)) & 0x00ff00ff00ff00ffL;
    x = (x | (x >>> 8)) & 0x0000ffff0000ffffL;
    return (x | (x >>> 16)) & 0x00000000ffffffffL;
  }

  void writeTo(DataOutputStream out) throws IOException {
    out.writeInt(data.length);
    for (long datum : data) {
      out.writeLong(datum);
    }
  }

  // The most words that `readFrom` asks the stream for in one read.
  private static final int READ_CHUNK_WORDS = 1024;

  static BitArray readFrom(DataInputStream in) throws IOException {
    int numWords = in.readInt();
    // A bit array has one word at least.
    if (numWords <= 0) {
      throw new IOException("Invalid number of words in a bit array: " + numWords);
    }
    long[] data = new long[numWords];
    // In chunks, since each read can cost much, as with a GZIPInputStream. The words end the
    // filter, so this reads no further than the filter.
    byte[] chunk = new byte[Math.min(numWords, READ_CHUNK_WORDS) * Long.BYTES];
    for (int i = 0; i < numWords; ) {
      int n = Math.min(numWords - i, READ_CHUNK_WORDS);
      in.readFully(chunk, 0, n * Long.BYTES);
      ByteBuffer.wrap(chunk, 0, n * Long.BYTES).asLongBuffer().get(data, i, n);
      i += n;
    }
    return new BitArray(data);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) return true;
    if (!(other instanceof BitArray that)) return false;
    return Arrays.equals(data, that.data);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(data);
  }
}
