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

package org.apache.spark.sql.catalyst.expressions.ml;

import java.util.HashSet;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeArrayData;
import org.apache.spark.sql.catalyst.util.ArrayData;

public class MLExpressionUtils {
  private static final byte SPARSE_VECTOR_TYPE = 0;
  private static final byte DENSE_VECTOR_TYPE = 1;

  private MLExpressionUtils() {}

  public static InternalRow arrayToVector(ArrayData values, boolean containsNull) {
    if (containsNull) {
      for (int i = 0; i < values.numElements(); i++) {
        if (values.isNullAt(i)) {
          throw new IllegalArgumentException("array_to_vector requires non-null array elements.");
        }
      }
    }
    return new GenericInternalRow(new Object[] {DENSE_VECTOR_TYPE, null, null, values});
  }

  public static ArrayData vectorToArray(InternalRow vector, boolean asFloat) {
    boolean dense = vector.getByte(0) == DENSE_VECTOR_TYPE;
    if (vector.isNullAt(3) || (!dense && (vector.isNullAt(1) || vector.isNullAt(2)))) {
      return null;
    }
    ArrayData values = vector.getArray(3);
    if (dense && !asFloat) {
      return values;
    }
    ArrayData indices = null;
    if (!dense) {
      validateSparseVector(vector);
      indices = vector.getArray(2);
    }
    int size = dense ? values.numElements() : vector.getInt(1);
    if (asFloat) {
      float[] result = new float[size];
      for (int i = 0; i < values.numElements(); i++) {
        result[dense ? i : indices.getInt(i)] = (float) values.getDouble(i);
      }
      return UnsafeArrayData.fromPrimitiveArray(result);
    } else {
      double[] result = new double[size];
      for (int i = 0; i < values.numElements(); i++) {
        result[indices.getInt(i)] = values.getDouble(i);
      }
      return UnsafeArrayData.fromPrimitiveArray(result);
    }
  }

  public static void validateSparseVector(InternalRow vector) {
    byte vectorType = vector.getByte(0);
    if (vectorType != SPARSE_VECTOR_TYPE) {
      throw new IllegalArgumentException("Unknown sparse vector type " + vectorType + ".");
    }
    int size = vector.getInt(1);
    if (size < 0) {
      throw new IllegalArgumentException("Sparse vector size must be nonnegative: " + size);
    }
    ArrayData indices = vector.getArray(2);
    ArrayData values = vector.getArray(3);
    if (indices.numElements() != values.numElements()) {
      throw new IllegalArgumentException(
        "Sparse vector indices and values must have equal lengths.");
    }
    boolean increasing = true;
    int previous = -1;
    for (int i = 0; i < indices.numElements(); i++) {
      int index = indices.getInt(i);
      if (index < 0 || index >= size) {
        throw new IllegalArgumentException(
          "Sparse vector index " + index + " is out of bounds for size " + size + ".");
      }
      increasing &= index > previous;
      previous = index;
    }
    // Avoid allocating a set for the usual, strictly increasing representation.
    if (!increasing) {
      HashSet<Integer> seen = new HashSet<>();
      for (int i = 0; i < indices.numElements(); i++) {
        int index = indices.getInt(i);
        if (!seen.add(index)) {
          throw new IllegalArgumentException("Sparse vector has a repeated index: " + index);
        }
      }
    }
  }

  public static double dotProduct(InternalRow left, InternalRow right) {
    byte leftType = left.getByte(0);
    ArrayData leftValues = left.getArray(3);
    int leftSize = vectorSize(left, leftType, leftValues);
    byte rightType = right.getByte(0);
    ArrayData rightValues = right.getArray(3);
    int rightSize = vectorSize(right, rightType, rightValues);
    if (leftSize != rightSize) {
      throw new IllegalArgumentException(
        "requirement failed: VectorDotProduct was given vectors with non-matching sizes:" +
          " left.size = " + leftSize + ", right.size = " + rightSize);
    }

    if (leftType == DENSE_VECTOR_TYPE && rightType == DENSE_VECTOR_TYPE) {
      return dotDenseDense(leftValues, rightValues);
    } else if (leftType == SPARSE_VECTOR_TYPE && rightType == DENSE_VECTOR_TYPE) {
      return dotSparseDense(left.getArray(2), leftValues, rightValues);
    } else if (leftType == DENSE_VECTOR_TYPE && rightType == SPARSE_VECTOR_TYPE) {
      return dotSparseDense(right.getArray(2), rightValues, leftValues);
    } else {
      return dotSparseSparse(left.getArray(2), leftValues, right.getArray(2), rightValues);
    }
  }

  public static double dotProduct(
      InternalRow left,
      int rightSize,
      int[] rightIndices,
      double[] rightValues) {
    byte leftType = left.getByte(0);
    ArrayData leftValues = left.getArray(3);
    int leftSize = vectorSize(left, leftType, leftValues);
    if (leftSize != rightSize) {
      throw new IllegalArgumentException(
        "requirement failed: VectorDotProduct was given vectors with non-matching sizes:" +
          " left.size = " + leftSize + ", right.size = " + rightSize);
    }

    if (leftType == DENSE_VECTOR_TYPE && rightIndices == null) {
      return dotDenseDense(leftValues, rightValues);
    } else if (leftType == SPARSE_VECTOR_TYPE && rightIndices == null) {
      return dotSparseDense(left.getArray(2), leftValues, rightValues);
    } else if (leftType == DENSE_VECTOR_TYPE) {
      return dotSparseDense(rightIndices, rightValues, leftValues);
    } else {
      return dotSparseSparse(left.getArray(2), leftValues, rightIndices, rightValues);
    }
  }

  private static int vectorSize(InternalRow vector, byte vectorType, ArrayData values) {
    if (vectorType == SPARSE_VECTOR_TYPE) {
      return vector.getInt(1);
    } else if (vectorType == DENSE_VECTOR_TYPE) {
      return values.numElements();
    } else {
      throw new IllegalArgumentException("Unknown vector type " + vectorType + ".");
    }
  }

  private static double dotDenseDense(ArrayData left, ArrayData right) {
    double sum = 0.0;
    for (int index = 0; index < left.numElements(); index++) {
      sum += left.getDouble(index) * right.getDouble(index);
    }
    return sum;
  }

  private static double dotDenseDense(ArrayData left, double[] right) {
    double sum = 0.0;
    for (int index = 0; index < right.length; index++) {
      sum += left.getDouble(index) * right[index];
    }
    return sum;
  }

  private static double dotSparseDense(
      ArrayData sparseIndices,
      ArrayData sparseValues,
      ArrayData denseValues) {
    double sum = 0.0;
    for (int index = 0; index < sparseIndices.numElements(); index++) {
      sum += sparseValues.getDouble(index) *
        denseValues.getDouble(sparseIndices.getInt(index));
    }
    return sum;
  }

  private static double dotSparseDense(
      ArrayData sparseIndices,
      ArrayData sparseValues,
      double[] denseValues) {
    double sum = 0.0;
    for (int index = 0; index < sparseIndices.numElements(); index++) {
      sum += sparseValues.getDouble(index) * denseValues[sparseIndices.getInt(index)];
    }
    return sum;
  }

  private static double dotSparseDense(
      int[] sparseIndices,
      double[] sparseValues,
      ArrayData denseValues) {
    double sum = 0.0;
    for (int index = 0; index < sparseIndices.length; index++) {
      sum += sparseValues[index] * denseValues.getDouble(sparseIndices[index]);
    }
    return sum;
  }

  private static double dotSparseSparse(
      ArrayData leftIndices,
      ArrayData leftValues,
      ArrayData rightIndices,
      ArrayData rightValues) {
    double sum = 0.0;
    int leftIndex = 0;
    int rightIndex = 0;
    int leftNumActives = leftIndices.numElements();
    int rightNumActives = rightIndices.numElements();
    while (leftIndex < leftNumActives && rightIndex < rightNumActives) {
      int index = leftIndices.getInt(leftIndex);
      while (rightIndex < rightNumActives && rightIndices.getInt(rightIndex) < index) {
        rightIndex++;
      }
      if (rightIndex < rightNumActives && rightIndices.getInt(rightIndex) == index) {
        sum += leftValues.getDouble(leftIndex) * rightValues.getDouble(rightIndex);
        rightIndex++;
      }
      leftIndex++;
    }
    return sum;
  }

  private static double dotSparseSparse(
      ArrayData leftIndices,
      ArrayData leftValues,
      int[] rightIndices,
      double[] rightValues) {
    double sum = 0.0;
    int leftIndex = 0;
    int rightIndex = 0;
    int leftNumActives = leftIndices.numElements();
    while (leftIndex < leftNumActives && rightIndex < rightIndices.length) {
      int index = leftIndices.getInt(leftIndex);
      while (rightIndex < rightIndices.length && rightIndices[rightIndex] < index) {
        rightIndex++;
      }
      if (rightIndex < rightIndices.length && rightIndices[rightIndex] == index) {
        sum += leftValues.getDouble(leftIndex) * rightValues[rightIndex];
        rightIndex++;
      }
      leftIndex++;
    }
    return sum;
  }

  public static InternalRow scaleShift(
      InternalRow vector,
      ArrayData scale,
      ArrayData shift) {
    return scaleShift(vector, scale, shift, null, null);
  }

  public static InternalRow scaleShift(
      InternalRow vector,
      ArrayData scale,
      ArrayData shift,
      double[] cachedScale,
      double[] cachedShift) {
    boolean hasScale = scale != null || cachedScale != null;
    boolean hasShift = shift != null || cachedShift != null;
    if (!hasScale && !hasShift) {
      return vector;
    }

    byte vectorType = vector.getByte(0);
    ArrayData vectorValues = vector.getArray(3);
    int size;
    if (vectorType == SPARSE_VECTOR_TYPE) {
      size = vector.getInt(1);
    } else if (vectorType == DENSE_VECTOR_TYPE) {
      size = vectorValues.numElements();
    } else {
      throw new IllegalArgumentException("Unknown vector type " + vectorType + ".");
    }

    int scaleSize = !hasScale ? size :
      (cachedScale == null ? scale.numElements() : cachedScale.length);
    int shiftSize = !hasShift ? size :
      (cachedShift == null ? shift.numElements() : cachedShift.length);
    if (size != scaleSize || size != shiftSize) {
      throw new IllegalArgumentException(
        "requirement failed: VectorScaleShift was given inputs with non-matching sizes: " +
          "vector.size = " + size + ", scale.size = " + scaleSize +
          ", shift.size = " + shiftSize);
    }

    if (vectorType == SPARSE_VECTOR_TYPE && !hasShift) {
      ArrayData vectorIndices = vector.getArray(2);
      double[] resultValues = new double[vectorValues.numElements()];
      if (cachedScale == null) {
        for (int vectorIndex = 0; vectorIndex < resultValues.length; vectorIndex++) {
          int featureIndex = vectorIndices.getInt(vectorIndex);
          resultValues[vectorIndex] =
            vectorValues.getDouble(vectorIndex) * scale.getDouble(featureIndex);
        }
      } else {
        for (int vectorIndex = 0; vectorIndex < resultValues.length; vectorIndex++) {
          int featureIndex = vectorIndices.getInt(vectorIndex);
          resultValues[vectorIndex] =
            vectorValues.getDouble(vectorIndex) * cachedScale[featureIndex];
        }
      }
      return new GenericInternalRow(new Object[] {
        SPARSE_VECTOR_TYPE,
        size,
        vectorIndices,
        UnsafeArrayData.fromPrimitiveArray(resultValues)
      });
    }

    double[] resultValues = new double[size];
    if (vectorType == DENSE_VECTOR_TYPE) {
      if (!hasScale) {
        if (cachedShift == null) {
          for (int featureIndex = 0; featureIndex < size; featureIndex++) {
            resultValues[featureIndex] =
              vectorValues.getDouble(featureIndex) + shift.getDouble(featureIndex);
          }
        } else {
          for (int featureIndex = 0; featureIndex < size; featureIndex++) {
            resultValues[featureIndex] =
              vectorValues.getDouble(featureIndex) + cachedShift[featureIndex];
          }
        }
      } else if (!hasShift) {
        if (cachedScale == null) {
          for (int featureIndex = 0; featureIndex < size; featureIndex++) {
            resultValues[featureIndex] =
              vectorValues.getDouble(featureIndex) * scale.getDouble(featureIndex);
          }
        } else {
          for (int featureIndex = 0; featureIndex < size; featureIndex++) {
            resultValues[featureIndex] =
              vectorValues.getDouble(featureIndex) * cachedScale[featureIndex];
          }
        }
      } else if (cachedScale != null && cachedShift != null) {
        for (int featureIndex = 0; featureIndex < size; featureIndex++) {
          resultValues[featureIndex] = vectorValues.getDouble(featureIndex) *
            cachedScale[featureIndex] + cachedShift[featureIndex];
        }
      } else if (cachedScale != null) {
        for (int featureIndex = 0; featureIndex < size; featureIndex++) {
          resultValues[featureIndex] = vectorValues.getDouble(featureIndex) *
            cachedScale[featureIndex] + shift.getDouble(featureIndex);
        }
      } else if (cachedShift != null) {
        for (int featureIndex = 0; featureIndex < size; featureIndex++) {
          resultValues[featureIndex] = vectorValues.getDouble(featureIndex) *
            scale.getDouble(featureIndex) + cachedShift[featureIndex];
        }
      } else {
        for (int featureIndex = 0; featureIndex < size; featureIndex++) {
          resultValues[featureIndex] = vectorValues.getDouble(featureIndex) *
            scale.getDouble(featureIndex) + shift.getDouble(featureIndex);
        }
      }
    } else {
      if (cachedShift == null) {
        for (int featureIndex = 0; featureIndex < size; featureIndex++) {
          resultValues[featureIndex] = 0.0 + shift.getDouble(featureIndex);
        }
      } else {
        for (int featureIndex = 0; featureIndex < size; featureIndex++) {
          resultValues[featureIndex] = 0.0 + cachedShift[featureIndex];
        }
      }

      ArrayData vectorIndices = vector.getArray(2);
      if (!hasScale) {
        for (int vectorIndex = 0; vectorIndex < vectorValues.numElements(); vectorIndex++) {
          int featureIndex = vectorIndices.getInt(vectorIndex);
          resultValues[featureIndex] += vectorValues.getDouble(vectorIndex);
        }
      } else if (cachedScale == null) {
        for (int vectorIndex = 0; vectorIndex < vectorValues.numElements(); vectorIndex++) {
          int featureIndex = vectorIndices.getInt(vectorIndex);
          resultValues[featureIndex] +=
            vectorValues.getDouble(vectorIndex) * scale.getDouble(featureIndex);
        }
      } else {
        for (int vectorIndex = 0; vectorIndex < vectorValues.numElements(); vectorIndex++) {
          int featureIndex = vectorIndices.getInt(vectorIndex);
          resultValues[featureIndex] +=
            vectorValues.getDouble(vectorIndex) * cachedScale[featureIndex];
        }
      }
    }
    return new GenericInternalRow(new Object[] {
      DENSE_VECTOR_TYPE,
      null,
      null,
      UnsafeArrayData.fromPrimitiveArray(resultValues)
    });
  }
}
