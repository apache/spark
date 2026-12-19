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

package org.apache.spark.types.variant;

import com.fasterxml.jackson.core.JsonGenerator;

import java.io.CharArrayWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Base64;
import java.util.Locale;
import java.util.UUID;

import static org.apache.spark.types.variant.VariantUtil.*;

/**
 * This class is structurally equivalent to {@link org.apache.spark.unsafe.types.VariantVal}. We
 * define a new class to avoid depending on or modifying Spark.
 */
public final class Variant {
  final byte[] value;
  final byte[] metadata;
  // The variant value doesn't use the whole `value` binary, but starts from its `pos` index and
  // spans a size of `valueSize(value, pos)`. This design avoids frequent copies of the value binary
  // when reading a sub-variant in the array/object element.
  final int pos;

  public Variant(byte[] value, byte[] metadata) {
    this(value, metadata, 0);
  }

  Variant(byte[] value, byte[] metadata, int pos) {
    this.value = value;
    this.metadata = metadata;
    this.pos = pos;
    // There is currently only one allowed version.
    if (metadata.length < 1 || (metadata[0] & VERSION_MASK) != VERSION) {
      throw malformedVariant();
    }
    // Don't attempt to use a Variant larger than `SIZE_LIMIT`. We'll never produce one, and it
    // risks memory instability.
    if (metadata.length > SIZE_LIMIT || value.length > SIZE_LIMIT) {
      throw variantConstructorSizeLimit();
    }
  }

  public byte[] getValue() {
    if (pos == 0) return value;
    int size = valueSize(value, pos);
    checkIndex(pos + size - 1, value.length);
    return Arrays.copyOfRange(value, pos, pos + size);
  }

  public byte[] getMetadata() {
    return metadata;
  }

  // Get a boolean value from the variant.
  public boolean getBoolean() {
    return VariantUtil.getBoolean(value, pos);
  }

  // Get a long value from the variant.
  public long getLong() {
    return VariantUtil.getLong(value, pos);
  }

  // Get a double value from the variant.
  public double getDouble() {
    return VariantUtil.getDouble(value, pos);
  }

  // Get a decimal value from the variant.
  public BigDecimal getDecimal() {
    return VariantUtil.getDecimal(value, pos);
  }

  // Get the decimal value, including trailing zeros
  public BigDecimal getDecimalWithOriginalScale() {
    return VariantUtil.getDecimalWithOriginalScale(value, pos);
  }

  // Get a float value from the variant.
  public float getFloat() {
    return VariantUtil.getFloat(value, pos);
  }

  // Get a binary value from the variant.
  public byte[] getBinary() {
    return VariantUtil.getBinary(value, pos);
  }

  // Get a string value from the variant.
  public String getString() {
    return VariantUtil.getString(value, pos);
  }

  // Get the type info bits from a variant value.
  public int getTypeInfo() {
    return VariantUtil.getTypeInfo(value, pos);
  }

  // Get the value type of the variant.
  public Type getType() {
    return VariantUtil.getType(value, pos);
  }

  // Get a UUID value from the variant.
  public UUID getUuid() {
    return VariantUtil.getUuid(value, pos);
  }

  // Get the number of object fields in the variant.
  // It is only legal to call it when `getType()` is `Type.OBJECT`.
  public int objectSize() {
    return handleObject(value, pos,
        (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> size);
  }

  // Find the field value whose key is equal to `key`. Return null if the key is not found.
  // It is only legal to call it when `getType()` is `Type.OBJECT`.
  public Variant getFieldByKey(String key) {
    return handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
      byte[] keyBytes = encodeKey(key);
      int numAttempts = 1;
      // UTF-8 and UTF-16 order can differ only for keys with a code unit at or above U+D800.
      for (int i = 0; i < key.length(); ++i) {
        if (key.charAt(i) >= Character.MIN_SURROGATE) {
          numAttempts = 2;
          break;
        }
      }
      // Search the spec's UTF-8 order first, then the UTF-16 order written by older Spark versions.
      for (int attempt = 0; attempt < numAttempts; ++attempt) {
        int low = 0;
        int high = size - 1;
        while (low <= high) {
          // Use unsigned right shift to compute the middle of `low` and `high`. This is not only a
          // performance optimization, because it can properly handle the case where `low + high`
          // overflows int.
          int mid = (low + high) >>> 1;
          int id = readUnsigned(value, idStart + idSize * mid, idSize);
          String midKey = getMetadataKey(metadata, id);
          int cmp = attempt == 0
              ? compareKeys(encodeKey(midKey), keyBytes)
              : midKey.compareTo(key);
          if (cmp < 0) {
            low = mid + 1;
          } else if (cmp > 0) {
            high = mid - 1;
          } else {
            int offset = readUnsigned(value, offsetStart + offsetSize * mid, offsetSize);
            return new Variant(value, metadata, dataStart + offset);
          }
        }
      }
      return null;
    });
  }

  public static final class ObjectField {
    public final String key;
    public final Variant value;

    public ObjectField(String key, Variant value) {
      this.key = key;
      this.value = value;
    }
  }

  // Get the object field at the `index` slot. Return null if `index` is out of the bound of
  // `[0, objectSize())`.
  // It is only legal to call it when `getType()` is `Type.OBJECT`.
  public ObjectField getFieldAtIndex(int index) {
    return handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
      if (index < 0 || index >= size) return null;
      int id = readUnsigned(value, idStart + idSize * index, idSize);
      int offset = readUnsigned(value, offsetStart + offsetSize * index, offsetSize);
      String key = getMetadataKey(metadata, id);
      Variant v = new Variant(value, metadata, dataStart + offset);
      return new ObjectField(key, v);
    });
  }

  // Get the dictionary ID for the object field at the `index` slot. Throws malformedVariant if
  // `index` is out of the bound of `[0, objectSize())`.
  // It is only legal to call it when `getType()` is `Type.OBJECT`.
  public int getDictionaryIdAtIndex(int index) {
    return handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
      if (index < 0 || index >= size) {
        throw malformedVariant();
      }
      return readUnsigned(value, idStart + idSize * index, idSize);
    });
  }

  // Get the number of array elements in the variant.
  // It is only legal to call it when `getType()` is `Type.ARRAY`.
  public int arraySize() {
    return handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> size);
  }

  // Get the array element at the `index` slot. Return null if `index` is out of the bound of
  // `[0, arraySize())`.
  // It is only legal to call it when `getType()` is `Type.ARRAY`.
  public Variant getElementAtIndex(int index) {
    return handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
      if (index < 0 || index >= size) return null;
      int offset = readUnsigned(value, offsetStart + offsetSize * index, offsetSize);
      return new Variant(value, metadata, dataStart + offset);
    });
  }

  // Compare variants by type, then by value. All numeric types share a rank so we can compare
  // them by the numbers they represent.
  public static int compare(Variant left, Variant right) {
    Type leftType = left.getType();
    Type rightType = right.getType();
    int rankComparison = Integer.compare(typeRank(leftType), typeRank(rightType));
    if (rankComparison != 0) return rankComparison;
    return switch (leftType) {
      case NULL -> 0;
      case BOOLEAN -> Boolean.compare(left.getBoolean(), right.getBoolean());
      case LONG, DECIMAL, FLOAT, DOUBLE -> compareNumbers(left, leftType, right, rightType);
      case DATE, TIMESTAMP_NTZ, TIMESTAMP -> Long.compare(left.getLong(), right.getLong());
      case UUID, BINARY, STRING -> Arrays.compareUnsigned(
          left.value, left.payloadStart(), left.payloadEnd(),
          right.value, right.payloadStart(), right.payloadEnd());
      case ARRAY -> compareArrays(left, right);
      case OBJECT -> Arrays.compare(left.sortedFields(), right.sortedFields(),
          Variant::compareFields);
    };
  }

  private static int typeRank(Type type) {
    return switch (type) {
      case NULL -> 0;
      case BOOLEAN -> 1;
      case LONG, DECIMAL, FLOAT, DOUBLE -> 2;
      case DATE -> 3;
      case TIMESTAMP_NTZ -> 4;
      case TIMESTAMP -> 5;
      case UUID -> 6;
      case BINARY -> 7;
      case STRING -> 8;
      case ARRAY -> 9;
      case OBJECT -> 10;
    };
  }

  // Compare the exact values, breaking ties by type (LONG = DECIMAL < FLOAT < DOUBLE).
  private static int compareNumbers(Variant left, Type leftType, Variant right, Type rightType) {
    if (leftType == Type.LONG && rightType == Type.LONG) {
      return Long.compare(left.getLong(), right.getLong());
    }

    boolean leftFloating = isFloating(leftType);
    boolean rightFloating = isFloating(rightType);
    if (leftFloating && rightFloating) {
      int cmp = compareDoubles(left.floatingNumber(leftType), right.floatingNumber(rightType));
      return cmp != 0 ? cmp : Boolean.compare(leftType == Type.DOUBLE, rightType == Type.DOUBLE);
    }
    if (leftFloating) {
      return compareMixed(left.floatingNumber(leftType), right.exactNumber(rightType));
    }
    if (rightFloating) {
      return -compareMixed(right.floatingNumber(rightType), left.exactNumber(leftType));
    }
    return left.exactNumber(leftType).compareTo(right.exactNumber(rightType));
  }

  private static int compareMixed(double floating, BigDecimal exact) {
    // Rounding to double preserves order. Only a tie needs the exact value of `floating`.
    int cmp = compareDoubles(floating, exact.doubleValue());
    if (cmp != 0) return cmp;
    return new BigDecimal(floating).compareTo(exact) < 0 ? -1 : 1;
  }

  private static boolean isFloating(Type type) {
    return type == Type.FLOAT || type == Type.DOUBLE;
  }

  private BigDecimal exactNumber(Type type) {
    return type == Type.LONG ? BigDecimal.valueOf(getLong()) : getDecimalWithOriginalScale();
  }

  private double floatingNumber(Type type) {
    return type == Type.FLOAT ? getFloat() : getDouble();
  }

  // Treat both zeros as equal and use Double.compare for NaN.
  private static int compareDoubles(double left, double right) {
    return left == right ? 0 : Double.compare(left, right);
  }

  // The payload of a UUID, BINARY or STRING variant is the last part of the variant value. It
  // follows the header byte and, in a binary or a long string, the 4-byte payload size.
  private int payloadStart() {
    boolean hasSize = value[pos] == primitiveHeader(BINARY) ||
        value[pos] == primitiveHeader(LONG_STR);
    return pos + 1 + (hasSize ? U32_SIZE : 0);
  }

  private int payloadEnd() {
    int end = pos + valueSize(value, pos);
    checkIndex(end - 1, value.length);
    return end;
  }

  private static int compareArrays(Variant left, Variant right) {
    int leftSize = left.arraySize();
    int rightSize = right.arraySize();
    int commonSize = Math.min(leftSize, rightSize);
    for (int i = 0; i < commonSize; ++i) {
      int comparison = compare(left.getElementAtIndex(i), right.getElementAtIndex(i));
      if (comparison != 0) return comparison;
    }
    return Integer.compare(leftSize, rightSize);
  }

  private record EncodedField(byte[] key, Variant value) {}

  private static int compareFields(EncodedField left, EncodedField right) {
    int cmp = compareKeys(left.key, right.key);
    return cmp != 0 ? cmp : compare(left.value, right.value);
  }

  // Older Spark versions sorted keys by UTF-16 code units. The Variant spec uses UTF-8 bytes.
  private EncodedField[] sortedFields() {
    return handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
      // Check that the field IDs and offsets fit before allocating. dataStart can overflow int.
      long end = idStart + (long) size * idSize + (size + 1L) * offsetSize;
      if (end > value.length) throw malformedVariant();
      EncodedField[] fields = new EncodedField[size];
      boolean needsSort = false;
      for (int i = 0; i < size; ++i) {
        int id = readUnsigned(value, idStart + idSize * i, idSize);
        int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
        fields[i] = new EncodedField(getMetadataKeyBytes(metadata, id),
            new Variant(value, metadata, dataStart + offset));
        if (!needsSort && i > 0 && compareKeys(fields[i - 1].key, fields[i].key) > 0) {
          needsSort = true;
        }
      }
      if (needsSort) {
        Arrays.sort(fields, Variant::compareFields);
      }
      return fields;
    });
  }

  // Stringify the variant in JSON format.
  // Throw `MALFORMED_VARIANT` if the variant is malformed.
  public String toJson(ZoneId zoneId) {
    StringBuilder sb = new StringBuilder();
    toJsonImpl(value, metadata, pos, sb, zoneId);
    return sb.toString();
  }

  // Escape a string so that it can be pasted into JSON structure.
  // For example, if `str` only contains a new-line character, then the result content is "\n"
  // (4 characters).
  static String escapeJson(String str) {
    try (CharArrayWriter writer = new CharArrayWriter();
         JsonGenerator gen = JSON_FACTORY.createGenerator(writer)) {
      gen.writeString(str);
      gen.flush();
      return writer.toString();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  // A simplified and more performant version of `sb.append(escapeJson(str))`. It is used when we
  // know `str` doesn't contain any special character that needs escaping.
  static void appendQuoted(StringBuilder sb, String str) {
    sb.append('"');
    sb.append(str);
    sb.append('"');
  }

  private static final DateTimeFormatter TIMESTAMP_NTZ_FORMATTER = new DateTimeFormatterBuilder()
      .append(DateTimeFormatter.ISO_LOCAL_DATE)
      .appendLiteral(' ')
      .append(DateTimeFormatter.ISO_LOCAL_TIME)
      .toFormatter(Locale.US);

  private static final DateTimeFormatter TIMESTAMP_FORMATTER = new DateTimeFormatterBuilder()
      .append(TIMESTAMP_NTZ_FORMATTER)
      .appendOffset("+HH:MM", "+00:00")
      .toFormatter(Locale.US);

  private static Instant microsToInstant(long timestamp) {
    return Instant.EPOCH.plus(timestamp, ChronoUnit.MICROS);
  }

  static void toJsonImpl(byte[] value, byte[] metadata, int pos, StringBuilder sb, ZoneId zoneId) {
    switch (VariantUtil.getType(value, pos)) {
      case OBJECT:
        handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
          sb.append('{');
          for (int i = 0; i < size; ++i) {
            int id = readUnsigned(value, idStart + idSize * i, idSize);
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            int elementPos = dataStart + offset;
            if (i != 0) sb.append(',');
            sb.append(escapeJson(getMetadataKey(metadata, id)));
            sb.append(':');
            toJsonImpl(value, metadata, elementPos, sb, zoneId);
          }
          sb.append('}');
          return null;
        });
        break;
      case ARRAY:
        handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
          sb.append('[');
          for (int i = 0; i < size; ++i) {
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            int elementPos = dataStart + offset;
            if (i != 0) sb.append(',');
            toJsonImpl(value, metadata, elementPos, sb, zoneId);
          }
          sb.append(']');
          return null;
        });
        break;
      case NULL:
        sb.append("null");
        break;
      case BOOLEAN:
        sb.append(VariantUtil.getBoolean(value, pos));
        break;
      case LONG:
        sb.append(VariantUtil.getLong(value, pos));
        break;
      case STRING:
        sb.append(escapeJson(VariantUtil.getString(value, pos)));
        break;
      case DOUBLE: {
        double d = VariantUtil.getDouble(value, pos);
        if (Double.isFinite(d)) {
          sb.append(d);
        } else {
          appendQuoted(sb, Double.toString(d));
        }
        break;
      }
      case DECIMAL:
        sb.append(VariantUtil.getDecimal(value, pos).toPlainString());
        break;
      case DATE:
        appendQuoted(sb, LocalDate.ofEpochDay((int) VariantUtil.getLong(value, pos)).toString());
        break;
      case TIMESTAMP:
        appendQuoted(sb, TIMESTAMP_FORMATTER.format(
            microsToInstant(VariantUtil.getLong(value, pos)).atZone(zoneId)));
        break;
      case TIMESTAMP_NTZ:
        appendQuoted(sb, TIMESTAMP_NTZ_FORMATTER.format(
            microsToInstant(VariantUtil.getLong(value, pos)).atZone(ZoneOffset.UTC)));
        break;
      case FLOAT: {
        float f = VariantUtil.getFloat(value, pos);
        if (Float.isFinite(f)) {
          sb.append(f);
        } else {
          appendQuoted(sb, Float.toString(f));
        }
        break;
      }
      case BINARY:
        appendQuoted(sb, Base64.getEncoder().encodeToString(VariantUtil.getBinary(value, pos)));
        break;
      case UUID:
        appendQuoted(sb, VariantUtil.getUuid(value, pos).toString());
        break;
    }
  }
}
