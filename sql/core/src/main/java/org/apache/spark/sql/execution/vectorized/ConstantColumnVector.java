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
package org.apache.spark.sql.execution.vectorized;

import java.math.BigDecimal;
import java.math.BigInteger;

import scala.Option;

import org.apache.spark.sql.catalyst.types.ops.TypeOps$;
import org.apache.spark.sql.types.*;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarArray;
import org.apache.spark.sql.vectorized.ColumnarMap;
import org.apache.spark.unsafe.types.CalendarInterval;
import org.apache.spark.unsafe.types.TimestampNanosVal;
import org.apache.spark.unsafe.types.UTF8String;
import org.apache.spark.unsafe.types.VariantVal;

/**
 * This class adds the constant support to ColumnVector.
 * It supports all the types and contains `set` APIs,
 * which will set the exact same value to all rows.
 *
 * Capacity: The vector stores only one copy of the data.
 */
public class ConstantColumnVector extends ColumnVector {

  // The data stored in this ConstantColumnVector, the vector stores only one copy of the data.
  private byte nullData;
  private byte byteData;
  private short shortData;
  private int intData;
  private long longData;
  private float floatData;
  private double doubleData;
  private UTF8String stringData;
  private byte[] byteArrayData;
  private ConstantColumnVector[] childData;
  private ColumnarArray arrayData;
  private ColumnarMap mapData;
  // Optionally owned backing storage for arrayData / mapData. Closed by close().
  private WritableColumnVector ownedBacking;

  private final int numRows;

  /**
   * @param numRows: The number of rows for this ConstantColumnVector
   * @param type: The data type of this ConstantColumnVector
   */
  public ConstantColumnVector(int numRows, DataType type) {
    super(type);
    this.numRows = numRows;

    Option<StructField[]> structFields =
      StructLike.unapply(TypeOps$.MODULE$.rowRepresentationOrSelf(type));
    if (structFields.isDefined()) {
      StructField[] fields = structFields.get();
      this.childData = new ConstantColumnVector[fields.length];
      for (int i = 0; i < fields.length; i++) {
        this.childData[i] = new ConstantColumnVector(1, fields[i].dataType());
      }
    } else if (type instanceof CalendarIntervalType) {
      // Three columns. Months as int. Days as Int. Microseconds as Long.
      this.childData = new ConstantColumnVector[3];
      this.childData[0] = new ConstantColumnVector(1, DataTypes.IntegerType);
      this.childData[1] = new ConstantColumnVector(1, DataTypes.IntegerType);
      this.childData[2] = new ConstantColumnVector(1, DataTypes.LongType);
    } else if (type instanceof AnyTimestampNanoType) {
      // Two columns. EpochMicros as Long. NanosWithinMicro as Short.
      this.childData = new ConstantColumnVector[2];
      this.childData[0] = new ConstantColumnVector(1, DataTypes.LongType);
      this.childData[1] = new ConstantColumnVector(1, DataTypes.ShortType);
    } else if (type instanceof VariantType) {
      this.childData = new ConstantColumnVector[2];
      this.childData[0] = new ConstantColumnVector(1, DataTypes.BinaryType);
      this.childData[1] = new ConstantColumnVector(1, DataTypes.BinaryType);
    } else {
      this.childData = null;
    }
  }

  public void closeIfFreeable() {
    // no-op: `ConstantColumnVector`s reuse the data backing its value across multiple batches and
    // are freed at the end of execution in `close`.
  }

  @Override
  public void close() {
    stringData = null;
    byteArrayData = null;
    if (childData != null) {
      for (int i = 0; i < childData.length; i++) {
        if (childData[i] != null) {
          childData[i].close();
          childData[i] = null;
        }
      }
      childData = null;
    }
    arrayData = null;
    mapData = null;
    if (ownedBacking != null) {
      ownedBacking.close();
      ownedBacking = null;
    }
  }

  @Override
  public boolean hasNull() {
    return nullData == 1;
  }

  @Override
  public int numNulls() {
    return hasNull() ? numRows : 0;
  }

  @Override
  public boolean isNullAt(int rowId) {
    return nullData == 1;
  }

  /**
   * Sets all rows as `null`
   */
  public void setNull() {
    nullData = (byte) 1;
  }

  /**
   * Sets all rows as not `null`
   */
  public void setNotNull() {
    nullData = (byte) 0;
  }

  @Override
  public boolean getBoolean(int rowId) {
    return byteData == 1;
  }

  /**
   * Sets the boolean `value` for all rows
   */
  public void setBoolean(boolean value) {
    byteData = (byte) ((value) ? 1 : 0);
  }

  @Override
  public byte getByte(int rowId) {
    return byteData;
  }

  /**
   * Sets the byte `value` for all rows
   */
  public void setByte(byte value) {
    byteData = value;
  }

  @Override
  public short getShort(int rowId) {
    return shortData;
  }

  /**
   * Sets the short `value` for all rows
   */
  public void setShort(short value) {
    shortData = value;
  }

  @Override
  public int getInt(int rowId) {
    return intData;
  }

  /**
   * Sets the int `value` for all rows
   */
  public void setInt(int value) {
    intData = value;
  }

  @Override
  public long getLong(int rowId) {
    return longData;
  }

  /**
   * Sets the long `value` for all rows
   */
  public void setLong(long value) {
    longData = value;
  }

  @Override
  public float getFloat(int rowId) {
    return floatData;
  }

  /**
   * Sets the float `value` for all rows
   */
  public void setFloat(float value) {
    floatData = value;
  }

  @Override
  public double getDouble(int rowId) {
    return doubleData;
  }

  /**
   * Sets the double `value` for all rows
   */
  public void setDouble(double value) {
    doubleData = value;
  }

  @Override
  public ColumnarArray getArray(int rowId) {
    return arrayData;
  }

  /**
   * Sets the `ColumnarArray` `value` for all rows. The caller retains ownership of the backing
   * storage for `value`; use `setArrayWithBacking` if this vector should own and close it.
   */
  public void setArray(ColumnarArray value) {
    arrayData = value;
  }

  /**
   * Sets the `ColumnarArray` `value` for all rows and takes ownership of `backing`, which will be
   * closed when this vector is closed.
   */
  public void setArrayWithBacking(ColumnarArray value, WritableColumnVector backing) {
    arrayData = value;
    replaceOwnedBacking(backing);
  }

  @Override
  public ColumnarMap getMap(int ordinal) {
    return mapData;
  }

  /**
   * Sets the `ColumnarMap` `value` for all rows. The caller retains ownership of the backing
   * storage for `value`; use `setMapWithBacking` if this vector should own and close it.
   */
  public void setMap(ColumnarMap value) {
    mapData = value;
  }

  /**
   * Sets the `ColumnarMap` `value` for all rows and takes ownership of `backing`, which will be
   * closed when this vector is closed.
   */
  public void setMapWithBacking(ColumnarMap value, WritableColumnVector backing) {
    mapData = value;
    replaceOwnedBacking(backing);
  }

  private void replaceOwnedBacking(WritableColumnVector backing) {
    if (ownedBacking != null && ownedBacking != backing) {
      ownedBacking.close();
    }
    ownedBacking = backing;
  }

  @Override
  public Decimal getDecimal(int rowId, int precision, int scale) {
    // copy and modify from WritableColumnVector
    if (precision <= Decimal.MAX_INT_DIGITS()) {
      return Decimal.createUnsafe(getInt(rowId), precision, scale);
    } else if (precision <= Decimal.MAX_LONG_DIGITS()) {
      return Decimal.createUnsafe(getLong(rowId), precision, scale);
    } else {
      byte[] bytes = getBinary(rowId);
      BigInteger bigInteger = new BigInteger(bytes);
      BigDecimal javaDecimal = new BigDecimal(bigInteger, scale);
      return Decimal.apply(javaDecimal, precision, scale);
    }
  }

  /**
   * Sets the `Decimal` `value` with the precision for all rows
   */
  public void setDecimal(Decimal value, int precision) {
    // copy and modify from WritableColumnVector
    if (precision <= Decimal.MAX_INT_DIGITS()) {
      setInt((int) value.toUnscaledLong());
    } else if (precision <= Decimal.MAX_LONG_DIGITS()) {
      setLong(value.toUnscaledLong());
    } else {
      BigInteger bigInteger = value.toJavaBigDecimal().unscaledValue();
      setByteArray(bigInteger.toByteArray());
    }
  }

  @Override
  public UTF8String getUTF8String(int rowId) {
    return stringData;
  }

  /**
   * Sets the `UTF8String` `value` for all rows
   */
  public void setUtf8String(UTF8String value) {
    stringData = value;
  }

  /**
   * Sets the byte array `value` for all rows
   */
  private void setByteArray(byte[] value) {
    byteArrayData =  value;
  }

  @Override
  public byte[] getBinary(int rowId) {
    return byteArrayData;
  }

  /**
   * Sets the binary `value` for all rows
   */
  public void setBinary(byte[] value) {
    setByteArray(value);
  }

  @Override
  public ColumnVector getChild(int ordinal) {
    return childData[ordinal];
  }

  /**
   * Sets the child `ConstantColumnVector` `value` at the given ordinal for all rows. Closes any
   * previously-set child at this ordinal (e.g., one auto-allocated by the constructor) to avoid
   * leaking its backing storage.
   */
  public void setChild(int ordinal, ConstantColumnVector value) {
    if (childData[ordinal] != null && childData[ordinal] != value) {
      childData[ordinal].close();
    }
    childData[ordinal] = value;
  }

  /**
   * Sets the CalendarInterval `value` for all rows
   */
  public void setCalendarInterval(CalendarInterval value) {
    this.childData[0].setInt(value.months);
    this.childData[1].setInt(value.days);
    this.childData[2].setLong(value.microseconds);
  }

  /**
   * Sets the nanosecond timestamp `value` for all rows
   */
  public void setTimestampNanosVal(TimestampNanosVal value) {
    this.childData[0].setLong(value.epochMicros);
    this.childData[1].setShort(value.nanosWithinMicro);
  }

  /**
   * Sets the Variant `value` for all rows
   */
  public void setVariant(VariantVal value) {
    this.childData[0].setBinary(value.getValue());
    this.childData[1].setBinary(value.getMetadata());
  }
}
