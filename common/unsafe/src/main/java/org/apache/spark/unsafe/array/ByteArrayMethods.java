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

package org.apache.spark.unsafe.array;

import org.apache.spark.unsafe.Platform;

import static org.apache.spark.unsafe.Platform.BYTE_ARRAY_OFFSET;

public class ByteArrayMethods {

  private ByteArrayMethods() {
    // Private constructor, since this class only contains static methods.
  }

  /** Returns the next number greater or equal num that is power of 2. */
  public static long nextPowerOf2(long num) {
    final long highBit = Long.highestOneBit(num);
    return (highBit == num) ? num : highBit << 1;
  }

  public static int roundNumberOfBytesToNearestWord(int numBytes) {
    return (int)roundNumberOfBytesToNearestWord((long)numBytes);
  }

  public static long roundNumberOfBytesToNearestWord(long numBytes) {
    long remainder = numBytes & 0x07;  // This is equivalent to `numBytes % 8`
    return numBytes + ((8 - remainder) & 0x7);
  }

  public static final int MAX_ROUNDED_ARRAY_LENGTH = ByteArrayUtils.MAX_ROUNDED_ARRAY_LENGTH;

  private static final boolean unaligned = Platform.unaligned();
  /**
   * Optimized byte array equality check for byte arrays.
   * @return true if the arrays are equal, false otherwise
   */
  public static boolean arrayEquals(
      Object leftBase, long leftOffset, Object rightBase, long rightOffset, final long length) {
    long i = 0;

    // check if stars align and we can get both offsets to be aligned
    if (!unaligned && ((leftOffset % 8) == (rightOffset % 8))) {
      while ((leftOffset + i) % 8 != 0 && i < length) {
        if (Platform.getByte(leftBase, leftOffset + i) !=
            Platform.getByte(rightBase, rightOffset + i)) {
              return false;
        }
        i += 1;
      }
    }
    // for architectures that support unaligned accesses, chew it up 8 bytes at a time
    if (unaligned || (((leftOffset + i) % 8 == 0) && ((rightOffset + i) % 8 == 0))) {
      while (i <= length - 8) {
        if (Platform.getLong(leftBase, leftOffset + i) !=
            Platform.getLong(rightBase, rightOffset + i)) {
              return false;
        }
        i += 8;
      }
    }
    // this will finish off the unaligned comparisons, or do the entire aligned
    // comparison whichever is needed.
    while (i < length) {
      if (Platform.getByte(leftBase, leftOffset + i) !=
          Platform.getByte(rightBase, rightOffset + i)) {
            return false;
      }
      i += 1;
    }
    return true;
  }

  /**
   * Returns the first relative offset p >= fromIndex where the raw bytes match target, or -1 if
   * no raw byte match exists in [fromIndex, sourceLength - targetLength]. Callers must guarantee
   * {@code fromIndex >= 0} and {@code targetLength > 0}.
   */
  public static int indexOf(
      Object sourceBase, long sourceOffset, int sourceLength,
      Object targetBase, long targetOffset, final int targetLength, int fromIndex) {
    assert targetLength > 0 && fromIndex >= 0;
    final int lastStart = sourceLength - targetLength;
    if (fromIndex > lastStart) {
      return -1;
    }

    int p = fromIndex;

    // for architectures that support unaligned accesses, compare the boundary 8-byte words at a
    // time and only check the middle bytes when targetLength > 16
    if (unaligned && targetLength >= 8) {
      final long prefix = Platform.getLong(targetBase, targetOffset);
      final long suffix =
          targetLength == 8 ? 0 : Platform.getLong(targetBase, targetOffset + targetLength - 8);
      final int middleLength = targetLength - 16;
      while (p <= lastStart) {
        if (Platform.getLong(sourceBase, sourceOffset + p) != prefix) {
          p += 1;
          continue;
        }
        if (targetLength == 8) {
          return p;
        }
        if (Platform.getLong(sourceBase, sourceOffset + p + targetLength - 8) != suffix) {
          p += 1;
          continue;
        }
        if (middleLength <= 0 || arrayEquals(
            sourceBase, sourceOffset + p + 8, targetBase, targetOffset + 8, middleLength)) {
          return p;
        }
        p += 1;
      }
      return -1;
    }

    // for targets of 4-7 bytes, compare the first and last ints
    if (unaligned && targetLength >= 4) {
      final int prefix = Platform.getInt(targetBase, targetOffset);
      final int suffix =
          targetLength == 4 ? 0 : Platform.getInt(targetBase, targetOffset + targetLength - 4);
      while (p <= lastStart) {
        if (Platform.getInt(sourceBase, sourceOffset + p) == prefix &&
            (targetLength == 4 ||
             Platform.getInt(sourceBase, sourceOffset + p + targetLength - 4) == suffix)) {
          return p;
        }
        p += 1;
      }
      return -1;
    }

    // for targets of 2-3 bytes, compare the first and last shorts
    if (unaligned && targetLength >= 2) {
      final short prefix = Platform.getShort(targetBase, targetOffset);
      final short suffix = targetLength == 2 ? 0 :
          Platform.getShort(targetBase, targetOffset + targetLength - 2);
      while (p <= lastStart) {
        if (Platform.getShort(sourceBase, sourceOffset + p) == prefix &&
            (targetLength == 2 ||
             Platform.getShort(sourceBase, sourceOffset + p + targetLength - 2) == suffix)) {
          return p;
        }
        p += 1;
      }
      return -1;
    }

    // this will finish off one-byte targets or targets on architectures without unaligned access
    final byte first = Platform.getByte(targetBase, targetOffset);
    while (p <= lastStart) {
      if (Platform.getByte(sourceBase, sourceOffset + p) == first &&
          (targetLength == 1 || arrayEquals(
              sourceBase, sourceOffset + p, targetBase, targetOffset, targetLength))) {
        return p;
      }
      p += 1;
    }
    return -1;
  }

  public static boolean contains(byte[] arr, byte[] sub) {
    if (sub.length == 0) {
      return true;
    }
    byte first = sub[0];
    for (int i = 0; i <= arr.length - sub.length; i++) {
      if (arr[i] == first && matchAt(arr, sub, i)) {
        return true;
      }
    }
    return false;
  }

  public static boolean startsWith(byte[] array, byte[] target) {
    if (target.length > array.length) {
      return false;
    }
    return arrayEquals(array, BYTE_ARRAY_OFFSET, target, BYTE_ARRAY_OFFSET, target.length);
  }

  public static boolean endsWith(byte[] array, byte[] target) {
    if (target.length > array.length) {
      return false;
    }
    return arrayEquals(array, BYTE_ARRAY_OFFSET + array.length - target.length,
      target, BYTE_ARRAY_OFFSET, target.length);
  }

  public static boolean matchAt(byte[] arr, byte[] sub, int pos) {
    if (sub.length + pos > arr.length || pos < 0) {
      return false;
    }
    return arrayEquals(arr, BYTE_ARRAY_OFFSET + pos, sub, BYTE_ARRAY_OFFSET, sub.length);
  }
}
