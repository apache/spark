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
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import scala.Option;

import org.apache.spark.SparkUnsupportedOperationException;
import org.apache.spark.memory.MemoryMode;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.types.*;
import org.apache.spark.sql.catalyst.types.ops.TypeOps;
import org.apache.spark.sql.catalyst.util.DateTimeUtils;
import org.apache.spark.sql.errors.QueryExecutionErrors;
import org.apache.spark.sql.execution.RowToColumnConverter;
import org.apache.spark.sql.types.*;
import org.apache.spark.sql.vectorized.ColumnarArray;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.apache.spark.sql.vectorized.ColumnarMap;
import org.apache.spark.unsafe.types.CalendarInterval;
import org.apache.spark.unsafe.types.TimestampNanosVal;
import org.apache.spark.unsafe.types.UTF8String;
import org.apache.spark.unsafe.types.VariantVal;

/**
 * Utilities to help manipulate data associate with ColumnVectors. These should be used mostly
 * for debugging or other non-performance critical paths.
 * These utilities are mostly used to convert ColumnVectors into other formats.
 */
public class ColumnVectorUtils {

  /**
   * Populates the value of `row[fieldIdx]` into `ConstantColumnVector`. For complex types
   * (array / map) this allocates a small backing `WritableColumnVector` on-heap by default. Use
   * the {@link #populate(ConstantColumnVector, InternalRow, int, MemoryMode)} overload to control
   * the backing memory mode.
   */
  public static void populate(ConstantColumnVector col, InternalRow row, int fieldIdx) {
    populate(col, row, fieldIdx, MemoryMode.ON_HEAP);
  }

  /**
   * Populates the value of `row[fieldIdx]` into `ConstantColumnVector`. For array / map values,
   * `memMode` selects on-heap vs off-heap allocation for the backing `WritableColumnVector` that
   * holds the constant element data; it has no effect on primitive types.
   */
  public static void populate(
      ConstantColumnVector col, InternalRow row, int fieldIdx, MemoryMode memMode) {
    DataType t = col.dataType();
    PhysicalDataType pdt = PhysicalDataType.apply(t);

    if (row.isNullAt(fieldIdx)) {
      col.setNull();
    } else {
      if (pdt instanceof PhysicalBooleanType) {
        col.setBoolean(row.getBoolean(fieldIdx));
      } else if (pdt instanceof PhysicalBinaryType) {
        col.setBinary(row.getBinary(fieldIdx));
      } else if (pdt instanceof PhysicalByteType) {
        col.setByte(row.getByte(fieldIdx));
      } else if (pdt instanceof PhysicalShortType) {
        col.setShort(row.getShort(fieldIdx));
      } else if (pdt instanceof PhysicalIntegerType) {
        col.setInt(row.getInt(fieldIdx));
      } else if (pdt instanceof PhysicalLongType) {
        col.setLong(row.getLong(fieldIdx));
      } else if (pdt instanceof PhysicalFloatType) {
        col.setFloat(row.getFloat(fieldIdx));
      } else if (pdt instanceof PhysicalDoubleType) {
        col.setDouble(row.getDouble(fieldIdx));
      } else if (pdt instanceof PhysicalStringType) {
        UTF8String v = row.getUTF8String(fieldIdx);
        col.setUtf8String(v);
      } else if (pdt instanceof PhysicalDecimalType dt) {
        Decimal d = row.getDecimal(fieldIdx, dt.precision(), dt.scale());
        if (dt.precision() <= Decimal.MAX_INT_DIGITS()) {
          col.setInt((int)d.toUnscaledLong());
        } else if (dt.precision() <= Decimal.MAX_LONG_DIGITS()) {
          col.setLong(d.toUnscaledLong());
        } else {
          final BigInteger integer = d.toJavaBigDecimal().unscaledValue();
          byte[] bytes = integer.toByteArray();
          col.setBinary(bytes);
        }
      } else if (pdt instanceof PhysicalCalendarIntervalType) {
        // The value of `numRows` is irrelevant.
        col.setCalendarInterval((CalendarInterval) row.get(fieldIdx, t));
      } else if (pdt instanceof PhysicalTimestampNTZNanosType ||
          pdt instanceof PhysicalTimestampLTZNanosType) {
        col.setTimestampNanosVal((TimestampNanosVal) row.get(fieldIdx, t));
      } else if (pdt instanceof PhysicalVariantType) {
        col.setVariant((VariantVal)row.get(fieldIdx, t));
      } else if (pdt instanceof PhysicalStructType pst) {
        // A struct, or a framework type stored as one, such as FileType.
        StructField[] fields = pst.fields();
        InternalRow inner = row.getStruct(fieldIdx, fields.length);
        InternalRow tmpRow = new GenericInternalRow(1);
        for (int i = 0; i < fields.length; i++) {
          StructField field = fields[i];
          tmpRow.update(0, inner.isNullAt(i) ? null : inner.get(i, field.dataType()));
          // ConstantColumnVector's constructor pre-allocates struct children, so the recursive
          // populate call below has a target vector to write into.
          populate((ConstantColumnVector) col.getChild(i), tmpRow, 0, memMode);
        }
      } else if (pdt instanceof PhysicalArrayType || pdt instanceof PhysicalMapType) {
        // Allocate a 1-row backing vector (on-heap or off-heap per `memMode`) to hold the
        // constant complex value.
        WritableColumnVector backing = memMode == MemoryMode.OFF_HEAP
            ? new OffHeapColumnVector(1, t)
            : new OnHeapColumnVector(1, t);
        // Reuse RowToColumnConverter by wrapping `t` as a single-field struct schema and
        // converting the one-row input. This recursively handles all element types correctly.
        StructType wrapperSchema = new StructType().add("v", t, true);
        RowToColumnConverter converter = new RowToColumnConverter(wrapperSchema);
        InternalRow wrapped = new GenericInternalRow(new Object[]{row.get(fieldIdx, t)});
        converter.convert(wrapped, new WritableColumnVector[]{backing});
        if (pdt instanceof PhysicalArrayType) {
          col.setArrayWithBacking(backing.getArray(0), backing);
        } else {
          col.setMapWithBacking(backing.getMap(0), backing);
        }
      } else {
        throw new RuntimeException(String.format("DataType %s is not supported" +
            " in column vectorized reader.", t.sql()));
      }
    }
  }

  /**
   * Returns the array data as the java primitive array.
   * For example, an array of IntegerType will return an int[].
   * Throws exceptions for unhandled schemas.
   */
  public static int[] toJavaIntArray(ColumnarArray array) {
    for (int i = 0; i < array.numElements(); i++) {
      if (array.isNullAt(i)) {
        throw new RuntimeException("Cannot handle NULL values.");
      }
    }
    return array.toIntArray();
  }

  public static Map<Integer, Integer> toJavaIntMap(ColumnarMap map) {
    int[] keys = toJavaIntArray(map.keyArray());
    int[] values = toJavaIntArray(map.valueArray());
    assert keys.length == values.length;

    Map<Integer, Integer> result = new HashMap<>();
    for (int i = 0; i < keys.length; i++) {
      result.put(keys[i], values[i]);
    }
    return result;
  }

  private static void appendValue(WritableColumnVector dst, DataType t, Object o) {
    PhysicalDataType physicalType = PhysicalDataType.apply(t);
    if (o == null) {
      if (physicalType instanceof PhysicalCalendarIntervalType ||
          physicalType instanceof PhysicalVariantType ||
          physicalType instanceof PhysicalTimestampNTZNanosType ||
          physicalType instanceof PhysicalTimestampLTZNanosType) {
        dst.appendStruct(true);
      } else {
        dst.appendNull();
      }
    } else {
      Option<TypeOps> typeOps = TypeOps.apply(t);
      if (typeOps.isDefined()) {
        // Nanos values may already use the internal representation.
        Object value = o instanceof TimestampNanosVal ? o : typeOps.get().toCatalyst(o);
        appendFrameworkValue(dst, physicalType, value, t);
      } else if (t == DataTypes.BooleanType) {
        dst.appendBoolean((Boolean) o);
      } else if (t == DataTypes.ByteType) {
        dst.appendByte((Byte) o);
      } else if (t == DataTypes.ShortType) {
        dst.appendShort((Short) o);
      } else if (t == DataTypes.IntegerType) {
        dst.appendInt((Integer) o);
      } else if (t == DataTypes.LongType) {
        dst.appendLong((Long) o);
      } else if (t == DataTypes.FloatType) {
        dst.appendFloat((Float) o);
      } else if (t == DataTypes.DoubleType) {
        dst.appendDouble((Double) o);
      } else if (t == DataTypes.StringType) {
        byte[] b =((String)o).getBytes(StandardCharsets.UTF_8);
        dst.appendByteArray(b, 0, b.length);
      } else if (t == DataTypes.BinaryType) {
        byte[] b = (byte[]) o;
        dst.appendByteArray(b, 0, b.length);
      } else if (t instanceof DecimalType dt) {
        Decimal d = Decimal.apply((BigDecimal) o, dt.precision(), dt.scale());
        if (dt.precision() <= Decimal.MAX_INT_DIGITS()) {
          dst.appendInt((int) d.toUnscaledLong());
        } else if (dt.precision() <= Decimal.MAX_LONG_DIGITS()) {
          dst.appendLong(d.toUnscaledLong());
        } else {
          final BigInteger integer = d.toJavaBigDecimal().unscaledValue();
          byte[] bytes = integer.toByteArray();
          dst.appendByteArray(bytes, 0, bytes.length);
        }
      } else if (t instanceof CalendarIntervalType) {
        CalendarInterval c = (CalendarInterval)o;
        dst.appendStruct(false);
        dst.getChild(0).appendInt(c.months);
        dst.getChild(1).appendInt(c.days);
        dst.getChild(2).appendLong(c.microseconds);
      } else if (t instanceof VariantType) {
        VariantVal v = (VariantVal) o;
        dst.appendStruct(false);
        dst.getChild(0).appendByteArray(v.getValue(), 0, v.getValue().length);
        dst.getChild(1).appendByteArray(v.getMetadata(), 0, v.getMetadata().length);
      } else if (t instanceof DateType) {
        dst.appendInt(DateTimeUtils.fromJavaDate((Date) o));
      } else if (t instanceof TimestampType) {
        dst.appendLong(DateTimeUtils.fromJavaTimestamp((Timestamp) o));
      } else if (t instanceof TimestampNTZType) {
        dst.appendLong(DateTimeUtils.localDateTimeToMicros((LocalDateTime) o));
      } else {
        throw new SparkUnsupportedOperationException(
          "UNSUPPORTED_DATATYPE", Map.of("typeName", QueryExecutionErrors.toSQLType(t)));
      }
    }
  }

  private static void appendFrameworkValue(
      WritableColumnVector dst, PhysicalDataType physicalType, Object value, DataType t) {
    if (physicalType instanceof PhysicalBooleanType) {
      dst.appendBoolean((Boolean) value);
    } else if (physicalType instanceof PhysicalByteType) {
      dst.appendByte((Byte) value);
    } else if (physicalType instanceof PhysicalShortType) {
      dst.appendShort((Short) value);
    } else if (physicalType instanceof PhysicalIntegerType) {
      dst.appendInt((Integer) value);
    } else if (physicalType instanceof PhysicalLongType) {
      dst.appendLong((Long) value);
    } else if (physicalType instanceof PhysicalFloatType) {
      dst.appendFloat((Float) value);
    } else if (physicalType instanceof PhysicalDoubleType) {
      dst.appendDouble((Double) value);
    } else if (physicalType instanceof PhysicalTimestampNTZNanosType ||
        physicalType instanceof PhysicalTimestampLTZNanosType) {
      TimestampNanosVal v = (TimestampNanosVal) value;
      dst.appendStruct(false);
      dst.getChild(0).appendLong(v.epochMicros);
      dst.getChild(1).appendShort(v.nanosWithinMicro);
    } else {
      throw new SparkUnsupportedOperationException(
        "UNSUPPORTED_DATATYPE", Map.of("typeName", QueryExecutionErrors.toSQLType(t)));
    }
  }

  private static void appendValue(WritableColumnVector dst, DataType t, Row src, int fieldIdx) {
    if (t instanceof ArrayType at) {
      if (src.isNullAt(fieldIdx)) {
        dst.appendNull();
      } else {
        List<Object> values = src.getList(fieldIdx);
        dst.appendArray(values.size());
        for (Object o : values) {
          appendValue(dst.arrayData(), at.elementType(), o);
        }
      }
    } else if (t instanceof StructType st) {
      appendStructValue(dst, st.fields(), src, fieldIdx);
    } else if (t instanceof SqlObjectType ot) {
      appendStructValue(dst, ot.fields(), src, fieldIdx);
    } else {
      appendValue(dst, t, src.get(fieldIdx));
    }
  }

  private static void appendStructValue(
      WritableColumnVector dst, StructField[] fields, Row src, int fieldIdx) {
    if (src.isNullAt(fieldIdx)) {
      dst.appendStruct(true);
    } else {
      dst.appendStruct(false);
      Row c = src.getStruct(fieldIdx);
      for (int i = 0; i < fields.length; i++) {
        appendValue(dst.getChild(i), fields[i].dataType(), c, i);
      }
    }
  }

  /**
   * Converts an iterator of rows into a single ColumnBatch.
   */
  public static ColumnarBatch toBatch(
      StructType schema, MemoryMode memMode, Iterator<Row> row) {
    int capacity = 4 * 1024;
    WritableColumnVector[] columnVectors;
    if (memMode == MemoryMode.OFF_HEAP) {
      columnVectors = OffHeapColumnVector.allocateColumns(capacity, schema);
    } else {
      columnVectors = OnHeapColumnVector.allocateColumns(capacity, schema);
    }

    int n = 0;
    while (row.hasNext()) {
      Row r = row.next();
      for (int i = 0; i < schema.fields().length; i++) {
        appendValue(columnVectors[i], schema.fields()[i].dataType(), r, i);
      }
      n++;
    }
    ColumnarBatch batch = new ColumnarBatch(columnVectors);
    batch.setNumRows(n);
    return batch;
  }
}
