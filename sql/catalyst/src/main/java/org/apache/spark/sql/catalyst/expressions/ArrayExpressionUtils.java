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
package org.apache.spark.sql.catalyst.expressions;

import java.util.Arrays;
import java.util.Comparator;

import org.apache.spark.QueryContext;
import org.apache.spark.sql.catalyst.util.SQLOrderingUtil;
import org.apache.spark.sql.errors.QueryExecutionErrors;

public class ArrayExpressionUtils {

  // ANSI index helpers used by ArrayType expression codegen and eval paths.

  /**
   * Resolves the user-supplied 1-based {@code element_at} index to a
   * 0-based array position. Throws when the absolute index exceeds the
   * array length (ANSI out-of-bounds) or when {@code index} is zero
   * (always invalid).
   *
   * @param length  the array length
   * @param index   the 1-based index supplied by the user (positive or negative)
   * @param context the query context attached to the error
   * @return        the resolved 0-based position
   */
  public static int resolveArrayIndex(int length, int index, QueryContext context) {
    // Widen the index to long before Math.abs to avoid overflow: Math.abs(Int.MinValue)
    // wraps back to a negative value and would bypass this out-of-bounds guard.
    if (length < Math.abs((long) index)) {
      throw QueryExecutionErrors.invalidElementAtIndexError(index, length, context);
    }
    if (index == 0) {
      throw QueryExecutionErrors.invalidIndexOfZeroError(context);
    }
    return index > 0 ? index - 1 : length + index;
  }

  /**
   * Validates a 0-based {@code arr[idx]} index against the array length
   * under ANSI mode. Throws when {@code index} is negative or
   * {@code >= length}; otherwise returns {@code index} unchanged so the
   * caller can chain into {@code arr.get(idx, dataType)}.
   * {@code GetArrayItem}'s generated code calls this overload for a TINYINT,
   * SMALLINT or INT index, which cannot leave the INT range.
   *
   * @param length  the array length
   * @param index   the 0-based index supplied by the user
   * @param context the query context attached to the error
   * @return        the validated 0-based position (== {@code index})
   */
  public static int checkArrayIndex(int length, int index, QueryContext context) {
    if (index < 0 || index >= length) {
      throw QueryExecutionErrors.invalidArrayIndexError(index, length, context);
    }
    return index;
  }

  /**
   * Validates a 0-based {@code arr[idx]} index against the array length
   * under ANSI mode. Throws when {@code index} is negative or
   * {@code >= length}; otherwise returns {@code index} as an int so the
   * caller can chain into {@code arr.get(idx, dataType)}. The index is a
   * long so that a BIGINT index is checked before it is narrowed: a value
   * outside the INT range would otherwise wrap around into a valid position.
   * {@code GetArrayItem}'s generated code calls this overload for a BIGINT
   * index, and its interpreted evaluation passes every index to it as a long.
   *
   * @param length  the array length
   * @param index   the 0-based index supplied by the user
   * @param context the query context attached to the error
   * @return        the validated 0-based position (== {@code index})
   */
  public static int checkArrayIndex(int length, long index, QueryContext context) {
    if (index < 0 || index >= length) {
      throw QueryExecutionErrors.invalidArrayIndexError(index, length, context);
    }
    return (int) index;
  }

  // comparator
  // Boolean ascending nullable comparator
  private static final Comparator<Boolean> booleanComp = (o1, o2) -> {
    if (o1 == null && o2 == null) {
      return 0;
    } else if (o1 == null) {
      return -1;
    } else if (o2 == null) {
      return 1;
    }
    return o1.equals(o2) ? 0 : (o1 ? 1 : -1);
  };

  // Byte ascending nullable comparator
  private static final Comparator<Byte> byteComp = (o1, o2) -> {
    if (o1 == null && o2 == null) {
      return 0;
    } else if (o1 == null) {
      return -1;
    } else if (o2 == null) {
      return 1;
    }
    return Byte.compare(o1, o2);
  };

  // Short ascending nullable comparator
  private static final Comparator<Short> shortComp = (o1, o2) -> {
    if (o1 == null && o2 == null) {
      return 0;
    } else if (o1 == null) {
      return -1;
    } else if (o2 == null) {
      return 1;
    }
    return Short.compare(o1, o2);
  };

  // Integer ascending nullable comparator
  private static final Comparator<Integer> integerComp = (o1, o2) -> {
    if (o1 == null && o2 == null) {
      return 0;
    } else if (o1 == null) {
      return -1;
    } else if (o2 == null) {
      return 1;
    }
    return Integer.compare(o1, o2);
  };

  // Long ascending nullable comparator
  private static final Comparator<Long> longComp = (o1, o2) -> {
    if (o1 == null && o2 == null) {
      return 0;
    } else if (o1 == null) {
      return -1;
    } else if (o2 == null) {
      return 1;
    }
    return Long.compare(o1, o2);
  };

  // Float ascending nullable comparator
  private static final Comparator<Float> floatComp = (o1, o2) -> {
    if (o1 == null && o2 == null) {
      return 0;
    } else if (o1 == null) {
      return -1;
    } else if (o2 == null) {
      return 1;
    }
    return SQLOrderingUtil.compareFloats(o1, o2);
  };

  // Double ascending nullable comparator
  private static final Comparator<Double> doubleComp = (o1, o2) -> {
    if (o1 == null && o2 == null) {
      return 0;
    } else if (o1 == null) {
      return -1;
    } else if (o2 == null) {
      return 1;
    }
    return SQLOrderingUtil.compareDoubles(o1, o2);
  };

  // boolean
  // boolean non-nullable
  public static int binarySearch(boolean[] data, boolean value) {
    int low = 0;
    int high = data.length - 1;

    while (low <= high) {
      int mid = (low + high) >>> 1;
      boolean midVal = data[mid];

      if (value == midVal) {
        return mid; // key found
      } else if (value) {
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }

    return -(low + 1);  // key not found.
  }

  // Boolean nullable
  public static int binarySearch(Boolean[] data, Boolean value) {
    return Arrays.binarySearch(data, value, booleanComp);
  }

  // byte
  // byte non-nullable
  public static int binarySearch(byte[] data, byte value) {
    return Arrays.binarySearch(data, value);
  }

  // Byte nullable
  public static int binarySearch(Byte[] data, Byte value) {
    return Arrays.binarySearch(data, value, byteComp);
  }

  // short
  // short non-nullable
  public static int binarySearch(short[] data, short value) {
    return Arrays.binarySearch(data, value);
  }

  // Short nullable
  public static int binarySearch(Short[] data, Short value) {
    return Arrays.binarySearch(data, value, shortComp);
  }

  // int
  // int non-nullable
  public static int binarySearch(int[] data, int value) {
    return Arrays.binarySearch(data, value);
  }

  // Integer nullable
  public static int binarySearch(Integer[] data, Integer value) {
    return Arrays.binarySearch(data, value, integerComp);
  }

  // long
  // long non-nullable
  public static int binarySearch(long[] data, long value) {
    return Arrays.binarySearch(data, value);
  }

  // Long nullable
  public static int binarySearch(Long[] data, Long value) {
    return Arrays.binarySearch(data, value, longComp);
  }

  // float
  // float non-nullable
  public static int binarySearch(float[] data, float value) {
    return Arrays.binarySearch(data, value);
  }

  // Float nullable
  public static int binarySearch(Float[] data, Float value) {
    return Arrays.binarySearch(data, value, floatComp);
  }

  // double
  // double non-nullable
  public static int binarySearch(double[] data, double value) {
    return Arrays.binarySearch(data, value);
  }

  // Double nullable
  public static int binarySearch(Double[] data, Double value) {
    return Arrays.binarySearch(data, value, doubleComp);
  }

  // Object
  public static int binarySearch(Object[] data, Object value, Comparator<Object> comp) {
    return Arrays.binarySearch(data, value, comp);
  }

  // ----- slice(array, start, length) index resolution -----
  // Pure 1-based -> 0-based index arithmetic, independent of the array element
  // type, shared by Slice's eval and codegen paths.

  /**
   * Resolves the 0-based start index for {@code slice(array, start, length)}.
   * SQL {@code slice} is 1-based; a negative {@code start} counts back from the
   * end of the array. A {@code start} of 0 is rejected.
   */
  public static int sliceStartIndex(int start, int numElements, String functionName) {
    if (start == 0) {
      throw QueryExecutionErrors.unexpectedValueForStartInFunctionError(functionName);
    } else if (start < 0) {
      return start + numElements;
    } else {
      // arrays in SQL are 1-based instead of 0-based
      return start - 1;
    }
  }

  /**
   * Resolves the result length for {@code slice(array, start, length)} given the
   * already-resolved {@code startIdx}, clamping it to the number of elements
   * remaining after {@code startIdx}. A negative {@code length} is rejected.
   */
  public static int sliceLength(int length, int numElements, int startIdx, String functionName) {
    if (length < 0) {
      throw QueryExecutionErrors.unexpectedValueForLengthInFunctionError(functionName, length);
    } else if (length > numElements - startIdx) {
      return numElements - startIdx;
    } else {
      return length;
    }
  }
}
