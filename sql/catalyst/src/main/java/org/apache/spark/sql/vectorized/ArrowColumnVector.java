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

package org.apache.spark.sql.vectorized;

import java.math.BigDecimal;
import java.nio.ByteOrder;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.complex.*;
import org.apache.arrow.vector.holders.NullableIntervalMonthDayNanoHolder;
import org.apache.arrow.vector.holders.NullableLargeVarCharHolder;
import org.apache.arrow.vector.holders.NullableVarCharHolder;

import org.apache.spark.SparkUnsupportedOperationException;
import org.apache.spark.annotation.DeveloperApi;
import org.apache.spark.sql.catalyst.util.DateTimeConstants;
import org.apache.spark.sql.catalyst.util.DateTimeUtils;
import org.apache.spark.sql.catalyst.util.STUtils;
import org.apache.spark.sql.util.ArrowUtils;
import org.apache.spark.sql.types.*;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.unsafe.types.BinaryView;
import org.apache.spark.unsafe.types.CalendarInterval;
import org.apache.spark.unsafe.types.TimestampNanosVal;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * A column vector backed by Apache Arrow.
 */
@DeveloperApi
public class ArrowColumnVector extends ColumnVector {

  ArrowVectorAccessor accessor;
  ArrowColumnVector[] childColumns;

  public ValueVector getValueVector() { return accessor.vector; }

  @Override
  public boolean hasNull() {
    return accessor.getNullCount() > 0;
  }

  @Override
  public int numNulls() {
    return accessor.getNullCount();
  }

  boolean hasNull(int rowId, int count) {
    return accessor.hasNull(rowId, count);
  }

  @Override
  public void close() {
    if (childColumns != null) {
      for (int i = 0; i < childColumns.length; i++) {
        childColumns[i].close();
        childColumns[i] = null;
      }
      childColumns = null;
    }
    accessor.close();
  }

  @Override
  public boolean isNullAt(int rowId) {
    return accessor.isNullAt(rowId);
  }

  @Override
  public boolean getBoolean(int rowId) {
    return accessor.getBoolean(rowId);
  }

  @Override
  public byte getByte(int rowId) {
    return accessor.getByte(rowId);
  }

  @Override
  public short getShort(int rowId) {
    return accessor.getShort(rowId);
  }

  @Override
  public int getInt(int rowId) {
    return accessor.getInt(rowId);
  }

  @Override
  public long getLong(int rowId) {
    return accessor.getLong(rowId);
  }

  @Override
  public float getFloat(int rowId) {
    return accessor.getFloat(rowId);
  }

  @Override
  public double getDouble(int rowId) {
    return accessor.getDouble(rowId);
  }

  @Override
  public boolean[] getBooleans(int rowId, int count) {
    if (getClass() != ArrowColumnVector.class) return super.getBooleans(rowId, count);
    return accessor.getBooleans(rowId, count);
  }

  @Override
  public byte[] getBytes(int rowId, int count) {
    if (getClass() != ArrowColumnVector.class) return super.getBytes(rowId, count);
    return accessor.getBytes(rowId, count);
  }

  @Override
  public short[] getShorts(int rowId, int count) {
    if (getClass() != ArrowColumnVector.class) return super.getShorts(rowId, count);
    return accessor.getShorts(rowId, count);
  }

  @Override
  public int[] getInts(int rowId, int count) {
    if (getClass() != ArrowColumnVector.class) return super.getInts(rowId, count);
    return accessor.getInts(rowId, count);
  }

  @Override
  public long[] getLongs(int rowId, int count) {
    if (getClass() != ArrowColumnVector.class) return super.getLongs(rowId, count);
    return accessor.getLongs(rowId, count);
  }

  @Override
  public float[] getFloats(int rowId, int count) {
    if (getClass() != ArrowColumnVector.class) return super.getFloats(rowId, count);
    return accessor.getFloats(rowId, count);
  }

  @Override
  public double[] getDoubles(int rowId, int count) {
    if (getClass() != ArrowColumnVector.class) return super.getDoubles(rowId, count);
    return accessor.getDoubles(rowId, count);
  }

  @Override
  public Decimal getDecimal(int rowId, int precision, int scale) {
    if (isNullAt(rowId)) return null;
    return accessor.getDecimal(rowId, precision, scale);
  }

  @Override
  public UTF8String getUTF8String(int rowId) {
    if (isNullAt(rowId)) return null;
    return accessor.getUTF8String(rowId);
  }

  @Override
  public CalendarInterval getInterval(int rowId) {
    if (isNullAt(rowId)) return null;
    return accessor.getInterval(rowId);
  }

  @Override
  public TimestampNanosVal getTimestampNTZNanos(int rowId) {
    if (isNullAt(rowId)) return null;
    return accessor.getTimestampNanos(rowId);
  }

  @Override
  public TimestampNanosVal getTimestampLTZNanos(int rowId) {
    if (isNullAt(rowId)) return null;
    return accessor.getTimestampNanos(rowId);
  }

  @Override
  public byte[] getBinary(int rowId) {
    if (isNullAt(rowId)) return null;
    return accessor.getBinary(rowId);
  }

  @Override
  public ColumnarArray getArray(int rowId) {
    if (isNullAt(rowId)) return null;
    return accessor.getArray(rowId);
  }

  @Override
  public ColumnarMap getMap(int rowId) {
    if (isNullAt(rowId)) return null;
    return accessor.getMap(rowId);
  }

  @Override
  public ArrowColumnVector getChild(int ordinal) { return childColumns[ordinal]; }

  ArrowColumnVector(DataType type) {
     super(type);
  }

  @Override
  public BinaryView getBinaryView(int rowId) {
    if (isNullAt(rowId)) return null;

    if (this.type instanceof GeographyType gt) {
      int srid = getChild(0).getInt(rowId);
      gt.assertSridAllowedForType(srid);
      byte[] bytes = getChild(1).getBinary(rowId);
      return (bytes == null) ? null : STUtils.stGeogFromWKB(bytes, srid);
    } else if (this.type instanceof GeometryType gt) {
      int srid = getChild(0).getInt(rowId);
      gt.assertSridAllowedForType(srid);
      byte[] bytes = getChild(1).getBinary(rowId);
      return (bytes == null) ? null : STUtils.stGeomFromWKB(bytes, srid);
    }
    return super.getBinaryView(rowId);
  }

  public ArrowColumnVector(ValueVector vector) {
    this(ArrowUtils.fromArrowField(vector.getField()));
    initAccessor(vector);
  }

  void initAccessor(ValueVector vector) {
    if (vector instanceof BitVector bitVector) {
      accessor = new BooleanAccessor(bitVector);
    } else if (vector instanceof TinyIntVector tinyIntVector) {
      accessor = new ByteAccessor(tinyIntVector);
    } else if (vector instanceof SmallIntVector smallIntVector) {
      accessor = new ShortAccessor(smallIntVector);
    } else if (vector instanceof IntVector intVector) {
      accessor = new IntAccessor(intVector);
    } else if (vector instanceof BigIntVector bigIntVector) {
      accessor = new LongAccessor(bigIntVector);
    } else if (vector instanceof Float4Vector float4Vector) {
      accessor = new FloatAccessor(float4Vector);
    } else if (vector instanceof Float8Vector float8Vector) {
      accessor = new DoubleAccessor(float8Vector);
    } else if (vector instanceof DecimalVector decimalVector) {
      int precision = decimalVector.getPrecision();
      if (precision > 0 && precision <= Decimal.MAX_LONG_DIGITS()) {
        accessor = new SmallDecimalAccessor(decimalVector, ByteOrder.nativeOrder());
      } else {
        accessor = new DecimalAccessor(decimalVector);
      }
    } else if (vector instanceof VarCharVector varCharVector) {
      accessor = new StringAccessor(varCharVector);
    } else if (vector instanceof LargeVarCharVector largeVarCharVector) {
      accessor = new LargeStringAccessor(largeVarCharVector);
    } else if (vector instanceof UuidVector uuidVector) {
      accessor = new UuidAccessor(uuidVector, uuidVector.getUnderlyingVector());
    } else if (vector instanceof FixedSizeBinaryVector fixed && dataType() instanceof UuidType) {
      accessor = new UuidAccessor(fixed, fixed);
    } else if (vector instanceof VarBinaryVector varBinaryVector) {
      accessor = new BinaryAccessor(varBinaryVector);
    } else if (vector instanceof LargeVarBinaryVector largeVarBinaryVector) {
      accessor = new BinaryAccessor(largeVarBinaryVector);
    } else if (vector instanceof ViewVarCharVector viewVarCharVector) {
      accessor = new StringViewAccessor(viewVarCharVector);
    } else if (vector instanceof ViewVarBinaryVector viewVarBinaryVector) {
      accessor = new BinaryAccessor(viewVarBinaryVector);
    } else if (vector instanceof DateDayVector dateDayVector) {
      accessor = new DateAccessor(dateDayVector);
    } else if (vector instanceof TimeStampMicroTZVector timeStampMicroTZVector) {
      accessor = new TimestampAccessor(timeStampMicroTZVector);
    } else if (vector instanceof TimeStampMicroVector timeStampMicroVector) {
      accessor = new TimestampNTZAccessor(timeStampMicroVector);
    } else if (vector instanceof TimeNanoVector timeNanoVector) {
      accessor = new TimeNanoAccessor(timeNanoVector);
    } else if (vector instanceof TimeStampNanoTZVector timeStampNanoTZVector) {
      accessor = new TimestampLTZNanosAccessor(timeStampNanoTZVector, nanosPrecision(type));
    } else if (vector instanceof TimeStampNanoVector timeStampNanoVector) {
      accessor = new TimestampNTZNanosAccessor(timeStampNanoVector, nanosPrecision(type));
    } else if (vector instanceof MapVector mapVector) {
      accessor = new MapAccessor(mapVector);
    } else if (vector instanceof ListVector listVector) {
      accessor = new ArrayAccessor<>(listVector);
    } else if (vector instanceof ListViewVector listViewVector) {
      accessor = new ArrayAccessor<>(listViewVector);
    } else if (vector instanceof StructVector structVector) {
      if (ArrowUtils.isTimestampNanosStructField(structVector.getField())) {
        // Lossless struct representation of a nanosecond timestamp (ArrowUtils.toArrowField with
        // losslessInternalTypes = true): logically a scalar, so no child columns are exposed.
        accessor = new TimestampNanosStructAccessor(structVector);
      } else if (ArrowUtils.isCalendarIntervalStructField(structVector.getField())) {
        // Lossless struct representation of a CalendarInterval: also logically a scalar.
        accessor = new CalendarIntervalStructAccessor(structVector);
      } else {
        accessor = new StructAccessor(structVector);

        childColumns = new ArrowColumnVector[structVector.size()];
        for (int i = 0; i < childColumns.length; ++i) {
          childColumns[i] = new ArrowColumnVector(structVector.getVectorById(i));
        }
      }
    } else if (vector instanceof NullVector nullVector) {
      accessor = new NullAccessor(nullVector);
    } else if (vector instanceof IntervalYearVector intervalYearVector) {
      accessor = new IntervalYearAccessor(intervalYearVector);
    } else if (vector instanceof DurationVector durationVector) {
      accessor = new DurationAccessor(durationVector);
    } else if (vector instanceof IntervalMonthDayNanoVector intervalMonthDayNanoVector) {
      accessor = new IntervalMonthDayNanoAccessor(intervalMonthDayNanoVector);
    } else {
      throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3160");
    }
  }

  abstract static class ArrowVectorAccessor {

    final ValueVector vector;

    ArrowVectorAccessor(ValueVector vector) {
      this.vector = vector;
    }

    final boolean isNullAt(int rowId) {
      return vector.isNull(rowId);
    }

    final int getNullCount() {
      return vector.getNullCount();
    }

    final boolean hasNull(int rowId, int count) {
      if (count == 0) {
        return false;
      }
      ArrowBuf validity = vector.getValidityBuffer();
      int end = rowId + count - 1;
      int first = rowId >> 3;
      int last = end >> 3;
      validity.checkBytes(first, last + 1);
      long address = validity.memoryAddress();
      int firstMask = (0xFF << (rowId & 7)) & 0xFF;
      int lastMask = 0xFF >> (7 - (end & 7));
      if (first == last) {
        int mask = firstMask & lastMask;
        return (Platform.getByte(null, address + first) & mask) != mask;
      }
      if ((Platform.getByte(null, address + first) & firstMask) != firstMask) {
        return true;
      }
      int i = first + 1;
      for (; i + 8 <= last; i += 8) {
        if (Platform.getLong(null, address + i) != -1L) {
          return true;
        }
      }
      for (; i < last; i++) {
        if (Platform.getByte(null, address + i) != (byte) -1) {
          return true;
        }
      }
      return (Platform.getByte(null, address + last) & lastMask) != lastMask;
    }

    final void close() {
      vector.close();
    }

    boolean getBoolean(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    byte getByte(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    short getShort(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    int getInt(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    long getLong(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    float getFloat(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    double getDouble(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    // Arrow's get(int) throws for a null slot, so the accessors that read with it override
    // these to read only the non-null slots.
    boolean[] getBooleans(int rowId, int count) {
      boolean[] res = new boolean[count];
      for (int i = 0; i < count; i++) {
        res[i] = getBoolean(rowId + i);
      }
      return res;
    }

    byte[] getBytes(int rowId, int count) {
      byte[] res = new byte[count];
      for (int i = 0; i < count; i++) {
        res[i] = getByte(rowId + i);
      }
      return res;
    }

    short[] getShorts(int rowId, int count) {
      short[] res = new short[count];
      for (int i = 0; i < count; i++) {
        res[i] = getShort(rowId + i);
      }
      return res;
    }

    int[] getInts(int rowId, int count) {
      int[] res = new int[count];
      for (int i = 0; i < count; i++) {
        res[i] = getInt(rowId + i);
      }
      return res;
    }

    long[] getLongs(int rowId, int count) {
      long[] res = new long[count];
      for (int i = 0; i < count; i++) {
        res[i] = getLong(rowId + i);
      }
      return res;
    }

    float[] getFloats(int rowId, int count) {
      float[] res = new float[count];
      for (int i = 0; i < count; i++) {
        res[i] = getFloat(rowId + i);
      }
      return res;
    }

    double[] getDoubles(int rowId, int count) {
      double[] res = new double[count];
      for (int i = 0; i < count; i++) {
        res[i] = getDouble(rowId + i);
      }
      return res;
    }

    // The address of a bitmap, after checking that it holds the bits of the rows.
    static long bitmapAddress(ArrowBuf bitmap, int rowId, int count) {
      bitmap.checkBytes(rowId >> 3, (rowId + count + 7L) >> 3);
      return bitmap.memoryAddress();
    }

    // The address of the value of rowId, after checking that the buffer holds the values of the
    // rows.
    static long dataAddress(ArrowBuf data, int rowId, int count, int width) {
      data.checkBytes((long) rowId * width, ((long) rowId + count) * width);
      return data.memoryAddress() + (long) rowId * width;
    }

    static boolean isSet(long bitmap, int index) {
      return (Platform.getByte(null, bitmap + (index >> 3)) & (1 << (index & 7))) != 0;
    }

    CalendarInterval getInterval(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    TimestampNanosVal getTimestampNanos(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    Decimal getDecimal(int rowId, int precision, int scale) {
      throw SparkUnsupportedOperationException.apply();
    }

    UTF8String getUTF8String(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    byte[] getBinary(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    ColumnarArray getArray(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }

    ColumnarMap getMap(int rowId) {
      throw SparkUnsupportedOperationException.apply();
    }
  }

  static class BooleanAccessor extends ArrowVectorAccessor {

    private final BitVector accessor;

    BooleanAccessor(BitVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final boolean getBoolean(int rowId) {
      return accessor.get(rowId) == 1;
    }

    @Override
    final boolean[] getBooleans(int rowId, int count) {
      boolean[] res = new boolean[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = bitmapAddress(accessor.getDataBuffer(), rowId, count);
      for (int i = 0; i < count; i++) {
        res[i] = isSet(validity, rowId + i) && isSet(data, rowId + i);
      }
      return res;
    }
  }

  static class ByteAccessor extends ArrowVectorAccessor {

    private final TinyIntVector accessor;

    ByteAccessor(TinyIntVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final byte getByte(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final byte[] getBytes(int rowId, int count) {
      byte[] res = new byte[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 1);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getByte(null, data + i);
      }
      return res;
    }
  }

  static class ShortAccessor extends ArrowVectorAccessor {

    private final SmallIntVector accessor;

    ShortAccessor(SmallIntVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final short getShort(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final short[] getShorts(int rowId, int count) {
      short[] res = new short[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 2);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getShort(null, data + 2L * i);
      }
      return res;
    }
  }

  static class IntAccessor extends ArrowVectorAccessor {

    private final IntVector accessor;

    IntAccessor(IntVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final int getInt(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final int[] getInts(int rowId, int count) {
      int[] res = new int[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 4);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getInt(null, data + 4L * i);
      }
      return res;
    }
  }

  static class LongAccessor extends ArrowVectorAccessor {

    private final BigIntVector accessor;

    LongAccessor(BigIntVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final long getLong(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final long[] getLongs(int rowId, int count) {
      long[] res = new long[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 8);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getLong(null, data + 8L * i);
      }
      return res;
    }
  }

  static class FloatAccessor extends ArrowVectorAccessor {

    private final Float4Vector accessor;

    FloatAccessor(Float4Vector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final float getFloat(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final float[] getFloats(int rowId, int count) {
      float[] res = new float[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 4);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getFloat(null, data + 4L * i);
      }
      return res;
    }
  }

  static class DoubleAccessor extends ArrowVectorAccessor {

    private final Float8Vector accessor;

    DoubleAccessor(Float8Vector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final double getDouble(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final double[] getDoubles(int rowId, int count) {
      double[] res = new double[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 8);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getDouble(null, data + 8L * i);
      }
      return res;
    }
  }

  static class SmallDecimalAccessor extends ArrowVectorAccessor {

    private final DecimalVector accessor;
    private final int lowWordOffset;
    private final int highWordOffset;

    SmallDecimalAccessor(DecimalVector vector, ByteOrder byteOrder) {
      super(vector);
      this.accessor = vector;
      this.lowWordOffset = byteOrder == ByteOrder.LITTLE_ENDIAN ? 0 : Long.BYTES;
      this.highWordOffset = byteOrder == ByteOrder.LITTLE_ENDIAN ? Long.BYTES : 0;
    }

    @Override
    final Decimal getDecimal(int rowId, int precision, int scale) {
      if (isNullAt(rowId)) return null;
      // Arrow stores Decimal128 values in native byte order.
      long offset = (long) rowId * DecimalVector.TYPE_WIDTH;
      ArrowBuf data = accessor.getDataBuffer();
      long unscaled = data.getLong(offset + lowWordOffset);
      long high = data.getLong(offset + highWordOffset);
      // Preserve full-width values even when they exceed the declared source precision.
      if (high == (unscaled >> 63)) {
        // Keep BigDecimal-backed Decimal semantics, including checked integral conversions.
        return Decimal.apply(
          BigDecimal.valueOf(unscaled, accessor.getScale()), precision, scale);
      }
      return Decimal.apply(accessor.getObject(rowId), precision, scale);
    }
  }

  static class DecimalAccessor extends ArrowVectorAccessor {

    private final DecimalVector accessor;

    DecimalAccessor(DecimalVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final Decimal getDecimal(int rowId, int precision, int scale) {
      if (isNullAt(rowId)) return null;
      return Decimal.apply(accessor.getObject(rowId), precision, scale);
    }
  }

  static class StringAccessor extends ArrowVectorAccessor {

    private final VarCharVector accessor;
    private final NullableVarCharHolder stringResult = new NullableVarCharHolder();

    StringAccessor(VarCharVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final UTF8String getUTF8String(int rowId) {
      accessor.get(rowId, stringResult);
      if (stringResult.isSet == 0) {
        return null;
      } else {
        return UTF8String.fromAddress(null,
          stringResult.buffer.memoryAddress() + stringResult.start,
          stringResult.end - stringResult.start);
      }
    }
  }

  static class LargeStringAccessor extends ArrowVectorAccessor {

    private final LargeVarCharVector accessor;
    private final NullableLargeVarCharHolder stringResult = new NullableLargeVarCharHolder();

    LargeStringAccessor(LargeVarCharVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final UTF8String getUTF8String(int rowId) {
      accessor.get(rowId, stringResult);
      if (stringResult.isSet == 0) {
        return null;
      } else {
        return UTF8String.fromAddress(null,
          stringResult.buffer.memoryAddress() + stringResult.start,
          // A single string cannot be larger than the max integer size, so the conversion is safe
          (int)(stringResult.end - stringResult.start));
      }
    }
  }

  static class UuidAccessor extends ArrowVectorAccessor {
    private final FixedSizeBinaryVector accessor;

    UuidAccessor(ValueVector vector, FixedSizeBinaryVector storage) {
      super(vector);
      this.accessor = storage;
    }

    @Override
    final byte[] getBinary(int rowId) {
      return accessor.getObject(rowId);
    }
  }

  // Covers VarBinaryVector, LargeVarBinaryVector and ViewVarBinaryVector: all of them return
  // the value as a byte array from getObject, with a null check.
  static class BinaryAccessor extends ArrowVectorAccessor {

    private final VariableWidthFieldVector accessor;

    BinaryAccessor(VariableWidthFieldVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final byte[] getBinary(int rowId) {
      return (byte[]) accessor.getObject(rowId);
    }
  }

  static class StringViewAccessor extends ArrowVectorAccessor {

    private final ViewVarCharVector accessor;

    StringViewAccessor(ViewVarCharVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final UTF8String getUTF8String(int rowId) {
      if (accessor.isNull(rowId)) {
        return null;
      }
      // Decode the 16-byte view struct directly rather than through Arrow's
      // NullableViewVarCharHolder: the holder's int start/end fields truncate the inline-value
      // offset (rowId * 16 + 4) once the views buffer grows past Integer.MAX_VALUE bytes, which
      // would silently read the wrong memory. Both branches read the value with zero copy, like
      // the non-view string accessors.
      ArrowBuf views = accessor.getDataBuffer();
      long viewOffset = (long) rowId * BaseVariableWidthViewVector.ELEMENT_SIZE;
      int length = views.getInt(viewOffset);
      if (length <= BaseVariableWidthViewVector.INLINE_SIZE) {
        // Short values are stored inline in the views buffer, right after the length.
        long start = viewOffset + BaseVariableWidthViewVector.LENGTH_WIDTH;
        return UTF8String.fromAddress(null, views.memoryAddress() + start, length);
      } else {
        // Long values live in one of the variadic data buffers; the view struct holds the buffer
        // index and the offset within that buffer, after the length and a 4-byte prefix.
        long bufferIndexOffset = viewOffset + BaseVariableWidthViewVector.LENGTH_WIDTH
          + BaseVariableWidthViewVector.PREFIX_WIDTH;
        int bufferIndex = views.getInt(bufferIndexOffset);
        int start = views.getInt(bufferIndexOffset + BaseVariableWidthViewVector.BUF_INDEX_WIDTH);
        ArrowBuf dataBuffer = accessor.getDataBuffers().get(bufferIndex);
        return UTF8String.fromAddress(null, dataBuffer.memoryAddress() + start, length);
      }
    }
  }

  static class DateAccessor extends ArrowVectorAccessor {

    private final DateDayVector accessor;

    DateAccessor(DateDayVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final int getInt(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final int[] getInts(int rowId, int count) {
      int[] res = new int[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 4);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getInt(null, data + 4L * i);
      }
      return res;
    }
  }

  static class TimestampAccessor extends ArrowVectorAccessor {

    private final TimeStampMicroTZVector accessor;

    TimestampAccessor(TimeStampMicroTZVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final long getLong(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final long[] getLongs(int rowId, int count) {
      long[] res = new long[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 8);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getLong(null, data + 8L * i);
      }
      return res;
    }
  }

  static class TimestampNTZAccessor extends ArrowVectorAccessor {

    private final TimeStampMicroVector accessor;

    TimestampNTZAccessor(TimeStampMicroVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final long getLong(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final long[] getLongs(int rowId, int count) {
      long[] res = new long[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 8);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getLong(null, data + 8L * i);
      }
      return res;
    }
  }

  static class TimeNanoAccessor extends ArrowVectorAccessor {

    private final TimeNanoVector accessor;

    TimeNanoAccessor(TimeNanoVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final long getLong(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final long[] getLongs(int rowId, int count) {
      long[] res = new long[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 8);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getLong(null, data + 8L * i);
      }
      return res;
    }
  }

  // The vector class and its field's time zone can disagree, so accept either nanos type.
  private static int nanosPrecision(DataType type) {
    if (type instanceof TimestampNTZNanosType t) return t.precision();
    if (type instanceof TimestampLTZNanosType t) return t.precision();
    return TimestampNTZNanosType.MAX_PRECISION();
  }

  // Decodes a single int64 of epoch-nanoseconds back into the (epochMicros, nanosWithinMicro)
  // pair. floorDiv/floorMod keep nanosWithinMicro in [0, 999] for pre-epoch (negative) values too.
  // Below p = 9 it floors to the column precision, as foreign producers may send extra digits.
  private static TimestampNanosVal decodeEpochNanos(long nanos, int precision) {
    if (precision < TimestampNTZNanosType.MAX_PRECISION()) {
      return DateTimeUtils.epochNanosToTimestampNanos(nanos, precision);
    }
    return TimestampNanosVal.fromTrustedRowBytes(
      Math.floorDiv(nanos, DateTimeConstants.NANOS_PER_MICROS),
      (short) Math.floorMod(nanos, DateTimeConstants.NANOS_PER_MICROS));
  }

  static class TimestampNTZNanosAccessor extends ArrowVectorAccessor {

    private final TimeStampNanoVector accessor;
    private final int precision;

    TimestampNTZNanosAccessor(TimeStampNanoVector vector, int precision) {
      super(vector);
      this.accessor = vector;
      this.precision = precision;
    }

    @Override
    final TimestampNanosVal getTimestampNanos(int rowId) {
      return decodeEpochNanos(accessor.get(rowId), precision);
    }
  }

  static class TimestampLTZNanosAccessor extends ArrowVectorAccessor {

    private final TimeStampNanoTZVector accessor;
    private final int precision;

    TimestampLTZNanosAccessor(TimeStampNanoTZVector vector, int precision) {
      super(vector);
      this.accessor = vector;
      this.precision = precision;
    }

    @Override
    final TimestampNanosVal getTimestampNanos(int rowId) {
      return decodeEpochNanos(accessor.get(rowId), precision);
    }
  }

  /**
   * Reads the lossless struct representation of a nanosecond timestamp (epochMicros: int64,
   * nanosWithinMicro: int16), built by ArrowUtils.toArrowField with losslessInternalTypes = true.
   * The components are stored as-is (TimestampNanosVal's own layout), so unlike the int64
   * epoch-nanoseconds accessors above there is no decoding arithmetic and no reduced value domain.
   */
  static class TimestampNanosStructAccessor extends ArrowVectorAccessor {

    private final BigIntVector epochMicros;
    private final SmallIntVector nanosWithinMicro;

    TimestampNanosStructAccessor(StructVector vector) {
      super(vector);
      this.epochMicros = (BigIntVector) vector.getChild("epochMicros");
      this.nanosWithinMicro = (SmallIntVector) vector.getChild("nanosWithinMicro");
    }

    @Override
    final TimestampNanosVal getTimestampNanos(int rowId) {
      // fromParts validates nanosWithinMicro is in [0, 999]; the write side always stores a valid
      // TimestampNanosVal, but this format may be deserialized from stored bytes, so validate
      // rather than trusting blindly.
      return TimestampNanosVal.fromParts(epochMicros.get(rowId), nanosWithinMicro.get(rowId));
    }
  }

  /**
   * Reads the lossless struct representation of a CalendarInterval (months: int32, days: int32,
   * microseconds: int64), built by ArrowUtils.toArrowField with losslessInternalTypes = true.
   * The components are stored as-is, so unlike IntervalMonthDayNanoAccessor there is no unit
   * conversion and no reduced value domain.
   */
  static class CalendarIntervalStructAccessor extends ArrowVectorAccessor {

    private final IntVector months;
    private final IntVector days;
    private final BigIntVector microseconds;

    CalendarIntervalStructAccessor(StructVector vector) {
      super(vector);
      this.months = (IntVector) vector.getChild("months");
      this.days = (IntVector) vector.getChild("days");
      this.microseconds = (BigIntVector) vector.getChild("microseconds");
    }

    @Override
    final CalendarInterval getInterval(int rowId) {
      return new CalendarInterval(months.get(rowId), days.get(rowId), microseconds.get(rowId));
    }
  }

  // Covers ListVector and ListViewVector. ListView stores an explicit per-value offset and size
  // (rather than ListVector's contiguous offsets), but both expose a value's element range in the
  // data vector as [getElementStartIndex, getElementEndIndex).
  static class ArrayAccessor<T extends BaseListVector & RepeatedValueVector>
      extends ArrowVectorAccessor {

    private final T accessor;
    private final ArrowColumnVector arrayData;

    ArrayAccessor(T vector) {
      super(vector);
      this.accessor = vector;
      this.arrayData = new ArrowColumnVector(vector.getDataVector());
    }

    @Override
    final ColumnarArray getArray(int rowId) {
      int start = accessor.getElementStartIndex(rowId);
      int end = accessor.getElementEndIndex(rowId);
      return new ColumnarArray(arrayData, start, end - start);
    }
  }

  /**
   * Any call to "get" method will throw UnsupportedOperationException.
   *
   * Access struct values in a ArrowColumnVector doesn't use this accessor. Instead, it uses
   * getStruct() method defined in the parent class. Any call to "get" method in this class is a
   * bug in the code.
   *
   */
  static class StructAccessor extends ArrowVectorAccessor {

    StructAccessor(StructVector vector) {
      super(vector);
    }
  }

  static class MapAccessor extends ArrowVectorAccessor {
    private final MapVector accessor;
    private final ArrowColumnVector keys;
    private final ArrowColumnVector values;

    MapAccessor(MapVector vector) {
      super(vector);
      this.accessor = vector;
      StructVector entries = (StructVector) vector.getDataVector();
      this.keys = new ArrowColumnVector(entries.getChild(MapVector.KEY_NAME));
      this.values = new ArrowColumnVector(entries.getChild(MapVector.VALUE_NAME));
    }

    @Override
    final ColumnarMap getMap(int rowId) {
      int index = rowId * MapVector.OFFSET_WIDTH;
      int offset = accessor.getOffsetBuffer().getInt(index);
      int length = accessor.getInnerValueCountAt(rowId);
      return new ColumnarMap(keys, values, offset, length);
    }
  }

  static class NullAccessor extends ArrowVectorAccessor {

    NullAccessor(NullVector vector) {
      super(vector);
    }
  }

  static class IntervalYearAccessor extends ArrowVectorAccessor {

    private final IntervalYearVector accessor;

    IntervalYearAccessor(IntervalYearVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    int getInt(int rowId) {
      return accessor.get(rowId);
    }

    @Override
    final int[] getInts(int rowId, int count) {
      int[] res = new int[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 4);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getInt(null, data + 4L * i);
      }
      return res;
    }
  }

  static class DurationAccessor extends ArrowVectorAccessor {

    private final DurationVector accessor;

    DurationAccessor(DurationVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    final long getLong(int rowId) {
      return DurationVector.get(accessor.getDataBuffer(), rowId);
    }

    @Override
    final long[] getLongs(int rowId, int count) {
      long[] res = new long[count];
      long validity = bitmapAddress(accessor.getValidityBuffer(), rowId, count);
      long data = dataAddress(accessor.getDataBuffer(), rowId, count, 8);
      for (int i = 0; i < count; i++) {
        if (isSet(validity, rowId + i)) res[i] = Platform.getLong(null, data + 8L * i);
      }
      return res;
    }
  }

  static class IntervalMonthDayNanoAccessor extends ArrowVectorAccessor {

    private final IntervalMonthDayNanoVector accessor;

    private final NullableIntervalMonthDayNanoHolder result =
      new NullableIntervalMonthDayNanoHolder();

    IntervalMonthDayNanoAccessor(IntervalMonthDayNanoVector vector) {
      super(vector);
      this.accessor = vector;
    }

    @Override
    CalendarInterval getInterval(int rowId) {
      accessor.get(rowId, result);
      if (result.isSet == 0) {
        return null;
      } else {
        return new CalendarInterval(result.months, result.days, result.nanoseconds / 1000);
      }
    }
  }
}
