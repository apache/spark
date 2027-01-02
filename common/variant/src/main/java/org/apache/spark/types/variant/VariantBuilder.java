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

import org.apache.spark.QueryContext;
import org.apache.spark.SparkRuntimeException;
import scala.collection.immutable.Map;
import scala.collection.immutable.Map$;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.*;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.exc.InputCoercionException;

import static org.apache.spark.types.variant.VariantUtil.*;

/**
 * Build variant value and metadata by parsing JSON values.
 */
public class VariantBuilder {
  public VariantBuilder(boolean allowDuplicateKeys) {
    this(allowDuplicateKeys, true);
  }

  public VariantBuilder(boolean allowDuplicateKeys, boolean validateUnicodeInJsonParsing) {
    this(allowDuplicateKeys, validateUnicodeInJsonParsing, false);
  }

  /**
   * @param primitivesAsString when true, JSON number and boolean tokens are stored as variant
   *     strings holding the parser's token text, instead of numeric or boolean values. The token
   *     text is the input text, except that a parser configured to accept leading zeros in
   *     numbers omits them. JSON nulls remain variant nulls.
   */
  public VariantBuilder(
      boolean allowDuplicateKeys,
      boolean validateUnicodeInJsonParsing,
      boolean primitivesAsString) {
    this.allowDuplicateKeys = allowDuplicateKeys;
    this.validateUnicodeInJsonParsing = validateUnicodeInJsonParsing;
    this.primitivesAsString = primitivesAsString;
  }

  /**
   * Parse a JSON string as a Variant value.
   * @throws VariantSizeLimitException if the resulting variant value or metadata would exceed
   * {@link VariantUtil#SIZE_LIMIT}.
   * @throws IOException if any JSON parsing error happens.
   */
  public static Variant parseJson(String json, boolean allowDuplicateKeys) throws IOException {
    return parseJson(json, allowDuplicateKeys, true);
  }

  /**
   * Similar to {@link #parseJson(String, boolean)}, but additionally controls whether JSON
   * string contents are validated to be well-formed Unicode (no unpaired UTF-16 surrogate code
   * units). Strict validation is the default and matches RFC 8259 section 7. The flag exists
   * to allow callers to opt out for backward compatibility with input that previously parsed
   * (with the unpaired surrogate silently replaced by the Unicode replacement character).
   */
  public static Variant parseJson(String json, boolean allowDuplicateKeys,
      boolean validateUnicodeInJsonParsing) throws IOException {
    try (JsonParser parser = JSON_FACTORY.createParser(json)) {
      parser.nextToken();
      return parseJson(parser, allowDuplicateKeys, validateUnicodeInJsonParsing);
    }
  }

  /**
   * Similar to {@link #parseJson(String, boolean)}, but takes a JSON parser instead of string
   * input.
   */
  public static Variant parseJson(JsonParser parser, boolean allowDuplicateKeys)
      throws IOException {
    return parseJson(parser, allowDuplicateKeys, true);
  }

  /**
   * Similar to {@link #parseJson(JsonParser, boolean)}, but additionally controls whether JSON
   * string contents are validated to be well-formed Unicode. See
   * {@link #parseJson(String, boolean, boolean)}.
   */
  public static Variant parseJson(JsonParser parser, boolean allowDuplicateKeys,
      boolean validateUnicodeInJsonParsing) throws IOException {
    return parseJson(parser, allowDuplicateKeys, validateUnicodeInJsonParsing, false);
  }

  /**
   * Similar to {@link #parseJson(JsonParser, boolean, boolean)}, but additionally controls
   * whether JSON number and boolean tokens are stored as strings holding their token text. See
   * {@link #VariantBuilder(boolean, boolean, boolean)}.
   */
  public static Variant parseJson(JsonParser parser, boolean allowDuplicateKeys,
      boolean validateUnicodeInJsonParsing, boolean primitivesAsString) throws IOException {
    VariantBuilder builder = new VariantBuilder(
      allowDuplicateKeys, validateUnicodeInJsonParsing, primitivesAsString);
    builder.buildJson(parser);
    return builder.result();
  }

  // A segment in a JSONPath used by variant manipulation functions.
  public abstract static class PathSegment {}

  // Object field access (e.g. `.a` or `['a']`).
  public static final class ObjectKeySegment extends PathSegment {
    public final String key;

    public ObjectKeySegment(String key) {
      this.key = key;
    }
  }

  // Array index access (e.g. `[0]`).
  public static final class ArrayIndexSegment extends PathSegment {
    public final int index;

    public ArrayIndexSegment(int index) {
      this.index = index;
    }
  }

  // Access to every element of an array (`[*]`).
  public static final class ArrayWildcardSegment extends PathSegment {}

  // Return a new variant with the field or array element at `segments` removed. If the path does
  // not match (missing key, out-of-range index, or incompatible container type), a semantically
  // equivalent variant is returned. A `[*]` segment applies the rest of the path to every element
  // of the array, and as the last segment it removes every element. The result is always rebuilt
  // with fresh metadata, so the binary representation may differ even when nothing is deleted.
  // `segments` must be non-empty.
  public static Variant deleteAtPath(Variant v, PathSegment[] segments) {
    if (segments.length == 0) {
      throw new IllegalArgumentException("Segments must be non-empty");
    }
    VariantBuilder builder = new VariantBuilder(false);
    builder.appendWithDeletionImpl(v.value, v.metadata, v.pos, segments, 0);
    return builder.result();
  }

  // Return a new variant equal to `v` with `val` inserted at `segments` (which must be non-empty).
  // An object leaf adds a field (or throws VARIANT_DUPLICATE_KEY if the key exists); an array leaf
  // inserts at the index, shifting elements right and padding with nulls past the end. Missing
  // intermediate keys/indices are created. A segment applied to an incompatible value throws
  // VariantPathTypeMismatchException, which the caller maps to VARIANT_PATH_TYPE_MISMATCH.
  public static Variant insertAtPath(Variant v, PathSegment[] segments, Variant val) {
    if (segments.length == 0) {
      throw new IllegalArgumentException("Segments must be non-empty");
    }
    VariantBuilder builder = new VariantBuilder(false);
    builder.appendWithInsertionImpl(v.value, v.metadata, v.pos, segments, 0, val);
    return builder.result();
  }

  // Return a new variant with the field or array element at `segments` set to the given value
  // (`segments` must be non-empty). An object leaf replaces the field if present, otherwise adds
  // it; an array leaf replaces the element at the index. When `createIfMissing` is true, missing
  // leaves and intermediate keys/indices are created; when false, a missing key/index leaves the
  // variant unchanged. A segment that targets an incompatible value throws
  // VariantPathTypeMismatchException, which the caller maps to VARIANT_PATH_TYPE_MISMATCH.
  public static Variant setAtPath(
      Variant v, PathSegment[] segments, Variant val, boolean createIfMissing) {
    if (segments.length == 0) {
      throw new IllegalArgumentException("Segments must be non-empty");
    }
    VariantBuilder builder = new VariantBuilder(false);
    builder.appendWithSetImpl(v.value, v.metadata, v.pos, segments, 0, val, createIfMissing);
    return builder.result();
  }

  // Return a new variant with `val` appended to the array at `segments`, where an empty `segments`
  // refers to the whole variant. If the path does not match (missing key or out-of-range index), a
  // semantically equivalent variant is returned. A target that is not an array, or a segment
  // applied to an incompatible container type, throws VariantPathTypeMismatchException, which the
  // caller maps to VARIANT_PATH_TYPE_MISMATCH.
  public static Variant arrayAppendAtPath(Variant v, PathSegment[] segments, Variant val) {
    VariantBuilder builder = new VariantBuilder(false);
    builder.appendWithArrayAppendImpl(v.value, v.metadata, v.pos, segments, 0, val);
    return builder.result();
  }

  // Return a new variant with null-valued object fields removed, recursing into nested objects
  // and arrays. When `includeArrays` is true, null array elements are removed too; when false,
  // arrays keep their nulls but objects inside them are still cleaned. A container emptied by
  // stripping is preserved as {} / [] rather than collapsed to a variant null, and a top-level
  // variant null is returned unchanged. The result is always rebuilt with fresh metadata.
  public static Variant stripNulls(Variant v, boolean includeArrays) {
    VariantBuilder builder = new VariantBuilder(false);
    builder.appendWithNullStrippingImpl(v.value, v.metadata, v.pos, includeArrays);
    return builder.result();
  }

  // Return a new variant keeping only the substructures at `paths`. A kept object field stays
  // nested under its parent objects; kept array elements are compacted into a new array in their
  // original order. A `[*]` segment applies the rest of the path to every element of the array.
  // Missing keys, out-of-range indices, and type mismatches are skipped, dropping any parent left
  // with nothing. The top-level object/array shape is preserved (possibly empty); a scalar,
  // variant null, or root `$` returns v unchanged.
  public static Variant pickAtPaths(Variant v, List<PathSegment[]> paths) {
    return pickAtPaths(v, buildPickTree(paths));
  }

  public static PickNode buildPickTree(List<PathSegment[]> paths) {
    PickNode root = new PickNode();
    for (PathSegment[] path : paths) {
      root.add(path, 0);
    }
    return root;
  }

  public static Variant pickAtPaths(Variant v, PickNode tree) {
    VariantBuilder builder = new VariantBuilder(false);
    builder.pickImplTopLevel(v.value, v.metadata, v.pos, tree);
    return builder.result();
  }

  /**
   * Return {@code v} in canonical form, or {@code v} itself if it is already canonical.
   * <p>
   * The variant binary encoding allows the same logical value to be encoded in several ways
   * (dictionary order, unused keys, integer and offset widths, decimal scale, ...). Canonical form
   * picks one encoding per value, so that values which are equal under the variant equality rules
   * have identical {@code value} and {@code metadata} bytes and can be compared, hashed and
   * grouped bytewise. It is a Spark-internal normalization, not part of the variant spec, and
   * nothing outside Spark is expected to produce or require it. Only valid variants are supported.
   * Malformed bytes fail with {@code MALFORMED_VARIANT} where they are detected; repeated field
   * names within an object fail with {@code VARIANT_DUPLICATE_KEY}.
   * <p>
   * A variant is canonical when its {@code metadata} and {@code value} satisfy all of the following
   * rules. The scalar and container encoding rules apply recursively to every nested value.
   * <ul>
   *   <li>Metadata header: version {@link VariantUtil#VERSION}, {@code sorted_strings} and the
   *       reserved bit 5 clear, and the smallest offset size (1 to 4 bytes) that holds both the
   *       key count and the total key length, as the key count is stored with the same size.
   *       {@code sorted_strings} stays clear although the keys are sorted: this builder never sets
   *       it, and keeping it clear avoids rebuilding otherwise canonical builder output only to
   *       set it.</li>
   *   <li>Metadata dictionary: the first offset is 0 and the offsets are non-decreasing, the key
   *       bytes end exactly at the last offset, the keys are strictly increasing under unsigned
   *       byte comparison (so each key appears once), and every key is used by some object
   *       field.</li>
   *   <li>Value: {@code value} holds exactly one encoded value, with no bytes after it.</li>
   *   <li>Object: the field ids are strictly increasing, which stores the fields in key order and
   *       rules out a repeated key; the field values are canonical and stored contiguously in
   *       field order, so each offset is the sum of the preceding value sizes and the last offset
   *       is the total size; the header uses the smallest id size for the largest id (one byte for
   *       an empty object), the smallest offset size for the total size, {@code is_large} only for
   *       more than 255 fields, and has the reserved bit 7 clear.</li>
   *   <li>Array: the elements are canonical and stored contiguously in element order, so each
   *       offset is the sum of the preceding element sizes and the last offset is the total size;
   *       the header uses the smallest offset size for the total size, {@code is_large} only for
   *       more than 255 elements, and has the reserved bits 5 to 7 clear.</li>
   *   <li>Integer: the smallest of INT1, INT2, INT4 and INT8 that holds the value.</li>
   *   <li>Decimal: trailing zeros stripped, and a scale that stripping made negative (1E+20 for
   *       10^20) set back to 0. An integral value that fits in a signed 64-bit integer is stored
   *       as an integer instead. Otherwise the smallest of DECIMAL4 (precision and scale at most
   *       9), DECIMAL8 (at most 18) and DECIMAL16 that holds the value.</li>
   *   <li>Float and double: -0.0 is stored as 0.0 and NaN as the canonical NaN bit pattern of
   *       {@link Float#floatToIntBits} and {@link Double#doubleToLongBits}. The type is kept, so
   *       a float and a double are never identical.</li>
   *   <li>String: strings of at most {@link VariantUtil#MAX_SHORT_STR_SIZE} bytes use the
   *       short-string encoding, longer strings the long-string encoding.</li>
   *   <li>Null, boolean, date, microsecond timestamp and timestamp_ntz, binary and uuid have a
   *       single encoding in the spec and are kept as they are.</li>
   * </ul>
   * These are all the supported types; a value of any other type fails with
   * {@code UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT}.
   * <p>
   * A view into a larger variant ({@code v.pos != 0}) is never canonical; its canonical form is a
   * new root value with its own metadata. {@code isCanonical} checks exactly these rules and
   * {@code doCanonicalize} produces them; the two must be changed together when a rule changes or
   * a type is added to the spec.
   *
   * @throws VariantSizeLimitException if the rebuilt value or metadata would exceed
   * {@link VariantUtil#SIZE_LIMIT}.
   */
  public static Variant canonicalize(Variant v) {
    if (isCanonical(v)) {
      return v;
    }
    return doCanonicalize(v);
  }

  // Check whether `v` already satisfies every rule listed in `canonicalize`. Return false at the
  // first non-canonical encoding. Malformed bytes that the check can reject from what it has
  // already read return false, and the rebuild then decides whether they fail. This includes a
  // container whose declared data runs past the value and a child whose encoding runs past its
  // container's declared data: the rebuild accepts both when every child it reaches is in bounds,
  // and re-encodes each child from its own header. Malformed bytes that the check has to decode
  // throw instead, for example `MALFORMED_VARIANT` for an unreadable metadata table, a truncated
  // container size field or offset list, or a decimal whose precision or scale is out of range,
  // and `UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT` for an unknown type ID. When the check throws,
  // `canonicalize` fails with that error. Returning false does not establish validity.
  static boolean isCanonical(Variant v) {
    if (v.pos != 0) {
      return false;
    }
    byte[] value = v.value;
    byte[] metadata = v.metadata;
    int offsetSize = getMetadataOffsetSize(metadata);
    int numKeys = getMetadataNumKeys(metadata, offsetSize);
    int stringStart = getMetadataStringStart(metadata, numKeys, offsetSize);
    int lastOffset = readUnsigned(metadata, stringStart - offsetSize, offsetSize);
    // The key bytes must end exactly at lastOffset; trailing bytes are not canonical.
    if (metadata.length != stringStart + lastOffset) {
      return false;
    }
    int canonicalOffsetSize = getIntegerSize(Math.max(lastOffset, numKeys));
    if (metadata[0] != metadataHeader(canonicalOffsetSize)) {
      return false;
    }
    int firstOffset = readUnsigned(metadata, 1 + offsetSize, offsetSize);
    if (firstOffset != 0) {
      return false;
    }
    int previousOffset = 0;
    int currentOffset = 0;
    for (int keyId = 0; keyId < numKeys; ++keyId) {
      int nextOffset = readUnsigned(metadata, 1 + (keyId + 2) * offsetSize, offsetSize);
      if (currentOffset > nextOffset || nextOffset > lastOffset) {
        return false;
      }
      if (keyId > 0 && Arrays.compareUnsigned(
          metadata, stringStart + previousOffset, stringStart + currentOffset,
          metadata, stringStart + currentOffset, stringStart + nextOffset) >= 0) {
        return false;
      }
      previousOffset = currentOffset;
      currentOffset = nextOffset;
    }
    boolean[] referenced = new boolean[numKeys];
    if (valueSize(value, 0) != value.length || !isValueCanonical(value, 0, referenced)) {
      return false;
    }
    for (boolean keyReferenced : referenced) {
      if (!keyReferenced) {
        return false;
      }
    }
    return true;
  }

  // Check canonical value encoding and mark key IDs in referenced as they are visited.
  // On false, referenced may be incomplete. Keep these checks in sync with
  // appendCanonicalizedScalar, canonical object/array rebuilding in appendVariantImpl,
  // finishWritingObject, and finishWritingArray.
  private static boolean isValueCanonical(byte[] value, int pos, boolean[] referenced) {
    int encodedSize = valueSize(value, pos);
    if (encodedSize <= 0 || (long) pos + encodedSize > value.length) {
      return false;
    }
    switch (getType(value, pos)) {
      case OBJECT:
        return handleObject(value, pos,
            (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
          int previousId = -1;
          int dataSize = 0;
          for (int fieldIndex = 0; fieldIndex < size; ++fieldIndex) {
            int keyId = readUnsigned(value, idStart + idSize * fieldIndex, idSize);
            if (keyId <= previousId || keyId >= referenced.length) {
              return false;
            }
            previousId = keyId;
            referenced[keyId] = true;
            int offset = readUnsigned(value, offsetStart + offsetSize * fieldIndex, offsetSize);
            if (offset != dataSize) {
              return false;
            }
            int elementPos = dataStart + offset;
            if (!isValueCanonical(value, elementPos, referenced)) {
              return false;
            }
            dataSize += valueSize(value, elementPos);
          }
          int lastOffset = readUnsigned(value, offsetStart + offsetSize * size, offsetSize);
          if (lastOffset != dataSize) {
            return false;
          }
          int maxId = size == 0 ? 0 : previousId;
          return value[pos] ==
              objectHeader(size > U8_MAX, getIntegerSize(maxId), getIntegerSize(dataSize));
        });
      case ARRAY:
        return handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
          int dataSize = 0;
          for (int elementIndex = 0; elementIndex < size; ++elementIndex) {
            int offset = readUnsigned(value, offsetStart + offsetSize * elementIndex, offsetSize);
            if (offset != dataSize) {
              return false;
            }
            int elementPos = dataStart + offset;
            if (!isValueCanonical(value, elementPos, referenced)) {
              return false;
            }
            dataSize += valueSize(value, elementPos);
          }
          int lastOffset = readUnsigned(value, offsetStart + offsetSize * size, offsetSize);
          return lastOffset == dataSize &&
              value[pos] == arrayHeader(size > U8_MAX, getIntegerSize(dataSize));
        });
      case LONG:
        return getTypeInfo(value, pos) == minimalLongTypeInfo(getLong(value, pos));
      case DECIMAL: {
        BigDecimal original = getDecimalWithOriginalScale(value, pos);
        BigDecimal stripped = original.stripTrailingZeros();
        if (decimalPromotesToLong(stripped)) {
          return false;
        }
        BigDecimal canonical = canonicalDecimalForm(stripped);
        return original.scale() == canonical.scale() &&
            getTypeInfo(value, pos) == minimalDecimalTypeInfo(canonical);
      }
      case FLOAT: {
        int rawBits = (int) readLong(value, pos + 1, 4);
        float number = Float.intBitsToFloat(rawBits);
        return rawBits == Float.floatToIntBits(normalizeNegativeZero(number));
      }
      case DOUBLE: {
        long rawBits = readLong(value, pos + 1, 8);
        double number = Double.longBitsToDouble(rawBits);
        return rawBits == Double.doubleToLongBits(normalizeNegativeZero(number));
      }
      case STRING: {
        // Strings of at most MAX_SHORT_STR_SIZE bytes must use the short-string encoding.
        boolean shortString = (value[pos] & BASIC_TYPE_MASK) == SHORT_STR;
        int length = encodedSize - (shortString ? 1 : 1 + U32_SIZE);
        return shortString || length > MAX_SHORT_STR_SIZE;
      }
      case NULL:
      case BOOLEAN:
      case DATE:
      case TIMESTAMP:
      case TIMESTAMP_NTZ:
      case BINARY:
      case UUID:
        // Single encoding in the spec; copied unchanged by the rebuild.
        return true;
      default:
        // A type added to the spec must be classified here and in `appendCanonicalizedScalar`
        // before it can be canonicalized.
        throw unknownPrimitiveTypeInVariant(getTypeInfo(value, pos));
    }
  }

  // Rebuild `v` so that it satisfies every rule listed in `canonicalize`, without checking
  // whether it already does. The result is a new root value, also when `v` is a nested value of a
  // larger variant.
  static Variant doCanonicalize(Variant v) {
    VariantBuilder builder = new VariantBuilder(false);
    builder.buildCanonicalized(v.value, v.metadata, v.pos);
    return builder.result();
  }

  // Rebuild the value at `pos` into this builder: collect the keys it uses in sorted order, then
  // append it with the remapped field IDs and canonical scalar encodings.
  private void buildCanonicalized(byte[] value, byte[] metadata, int pos) {
    int offsetSize = getMetadataOffsetSize(metadata);
    int numKeys = getMetadataNumKeys(metadata, offsetSize);
    // Validate metadata table bounds before allocating the key-ID mapping.
    getMetadataStringStart(metadata, numKeys, offsetSize);
    int[] canonicalIds = new int[numKeys];
    Arrays.fill(canonicalIds, -1);
    TreeMap<byte[], Integer> keys = new TreeMap<>(VariantUtil::compareKeys);
    collectAllObjectKeys(value, metadata, pos, canonicalIds, keys, new int[1]);
    // Remap the IDs assigned during collection to unsigned byte order without decoding keys.
    int[] sortedIds = new int[keys.size()];
    for (java.util.Map.Entry<byte[], Integer> key : keys.entrySet()) {
      sortedIds[key.getValue()] = dictionaryKeys.size();
      dictionaryKeys.add(key.getKey());
    }
    for (int i = 0; i < canonicalIds.length; ++i) {
      if (canonicalIds[i] >= 0) {
        canonicalIds[i] = sortedIds[canonicalIds[i]];
      }
    }
    appendVariantImpl(value, metadata, pos, canonicalIds);
  }

  // Container offsets may point several entries at the same child, so a small value can reach far
  // more values than its size. The rebuild writes at least one byte per reached value, so fail with
  // `VariantSizeLimitException` once more than `SIZE_LIMIT` values are reached.
  private static void collectAllObjectKeys(
      byte[] value, byte[] metadata, int pos, int[] canonicalIds, TreeMap<byte[], Integer> keys,
      int[] visitedValues) {
    if (++visitedValues[0] > SIZE_LIMIT) {
      throw new VariantSizeLimitException();
    }
    checkIndex(pos, value.length);
    switch (value[pos] & BASIC_TYPE_MASK) {
      case OBJECT:
        handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
          for (int fieldIndex = 0; fieldIndex < size; ++fieldIndex) {
            int keyId = readUnsigned(value, idStart + idSize * fieldIndex, idSize);
            int offset = readUnsigned(value, offsetStart + offsetSize * fieldIndex, offsetSize);
            if (keyId >= canonicalIds.length) {
              throw malformedVariant();
            }
            if (canonicalIds[keyId] < 0) {
              byte[] key = getMetadataKeyBytes(metadata, keyId);
              Integer id = keys.get(key);
              if (id == null) {
                id = keys.size();
                keys.put(key, id);
              }
              canonicalIds[keyId] = id;
            }
            collectAllObjectKeys(
                value, metadata, dataStart + offset, canonicalIds, keys, visitedValues);
          }
          return null;
        });
        break;
      case ARRAY:
        handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
          for (int elementIndex = 0; elementIndex < size; ++elementIndex) {
            int offset = readUnsigned(value, offsetStart + offsetSize * elementIndex, offsetSize);
            collectAllObjectKeys(
                value, metadata, dataStart + offset, canonicalIds, keys, visitedValues);
          }
          return null;
        });
        break;
      default:
        break;
    }
  }

  // Build the variant metadata from `dictionaryKeys` and return the variant result.
  public Variant result() {
    int numKeys = dictionaryKeys.size();
    // Use long to avoid overflow in accumulating lengths.
    long dictionaryStringSize = 0;
    for (byte[] key : dictionaryKeys) {
      dictionaryStringSize += key.length;
    }
    // Determine the number of bytes required per offset entry.
    // The largest offset is the one-past-the-end value, which is total string size. It's very
    // unlikely that the number of keys could be larger, but incorporate that into the calcualtion
    // in case of pathological data.
    long maxSize = Math.max(dictionaryStringSize, numKeys);
    if (maxSize > SIZE_LIMIT) {
      throw new VariantSizeLimitException();
    }
    int offsetSize = getIntegerSize((int)maxSize);

    int offsetStart = 1 + offsetSize;
    int stringStart = offsetStart + (numKeys + 1) * offsetSize;
    long metadataSize = stringStart + dictionaryStringSize;

    if (metadataSize > SIZE_LIMIT) {
      throw new VariantSizeLimitException();
    }
    byte[] metadata = new byte[(int) metadataSize];
    int headerByte = VERSION | ((offsetSize - 1) << 6);
    writeLong(metadata, 0, headerByte, 1);
    writeLong(metadata, 1, numKeys, offsetSize);
    int currentOffset = 0;
    for (int i = 0; i < numKeys; ++i) {
      writeLong(metadata, offsetStart + i * offsetSize, currentOffset, offsetSize);
      byte[] key = dictionaryKeys.get(i);
      System.arraycopy(key, 0, metadata, stringStart + currentOffset, key.length);
      currentOffset += key.length;
    }
    writeLong(metadata, offsetStart + numKeys * offsetSize, currentOffset, offsetSize);
    return new Variant(Arrays.copyOfRange(writeBuffer, 0, writePos), metadata);
  }

  // Return the variant value only, without metadata.
  // Used in shredding to produce a final value, where all shredded values refer to a common
  // metadata. It is expected to be called instead of `result()`, although it is valid to call both
  // methods, in any order.
  public byte[] valueWithoutMetadata() {
    return Arrays.copyOfRange(writeBuffer, 0, writePos);
  }

  public void appendString(String str) {
    byte[] text = str.getBytes(StandardCharsets.UTF_8);
    appendString(text, 0, text.length);
  }

  private void appendString(byte[] text, int offset, int length) {
    boolean longStr = length > MAX_SHORT_STR_SIZE;
    checkCapacity((longStr ? 1 + U32_SIZE : 1) + length);
    if (longStr) {
      writeBuffer[writePos++] = primitiveHeader(LONG_STR);
      writeLong(writeBuffer, writePos, length, U32_SIZE);
      writePos += U32_SIZE;
    } else {
      writeBuffer[writePos++] = shortStrHeader(length);
    }
    System.arraycopy(text, offset, writeBuffer, writePos, length);
    writePos += length;
  }

  public void appendNull() {
    checkCapacity(1);
    writeBuffer[writePos++] = primitiveHeader(NULL);
  }

  public void appendBoolean(boolean b) {
    checkCapacity(1);
    writeBuffer[writePos++] = primitiveHeader(b ? TRUE : FALSE);
  }

  // Append a long value to the variant builder. The actual used integer type depends on the value
  // range of the long value.
  public void appendLong(long l) {
    checkCapacity(1 + 8);
    if (l == (byte) l) {
      writeBuffer[writePos++] = primitiveHeader(INT1);
      writeLong(writeBuffer, writePos, l, 1);
      writePos += 1;
    } else if (l == (short) l) {
      writeBuffer[writePos++] = primitiveHeader(INT2);
      writeLong(writeBuffer, writePos, l, 2);
      writePos += 2;
    } else if (l == (int) l) {
      writeBuffer[writePos++] = primitiveHeader(INT4);
      writeLong(writeBuffer, writePos, l, 4);
      writePos += 4;
    } else {
      writeBuffer[writePos++] = primitiveHeader(INT8);
      writeLong(writeBuffer, writePos, l, 8);
      writePos += 8;
    }
  }

  public void appendDouble(double d) {
    checkCapacity(1 + 8);
    writeBuffer[writePos++] = primitiveHeader(DOUBLE);
    writeLong(writeBuffer, writePos, Double.doubleToLongBits(d), 8);
    writePos += 8;
  }

  // Append a decimal value to the variant builder. The caller should guarantee that its precision
  // and scale fit into `MAX_DECIMAL16_PRECISION`.
  public void appendDecimal(BigDecimal d) {
    checkCapacity(2 + 16);
    BigInteger unscaled = d.unscaledValue();
    if (d.scale() <= MAX_DECIMAL4_PRECISION && d.precision() <= MAX_DECIMAL4_PRECISION) {
      writeBuffer[writePos++] = primitiveHeader(DECIMAL4);
      writeBuffer[writePos++] = (byte) d.scale();
      writeLong(writeBuffer, writePos, unscaled.intValueExact(), 4);
      writePos += 4;
    } else if (d.scale() <= MAX_DECIMAL8_PRECISION && d.precision() <= MAX_DECIMAL8_PRECISION) {
      writeBuffer[writePos++] = primitiveHeader(DECIMAL8);
      writeBuffer[writePos++] = (byte) d.scale();
      writeLong(writeBuffer, writePos, unscaled.longValueExact(), 8);
      writePos += 8;
    } else {
      assert d.scale() <= MAX_DECIMAL16_PRECISION && d.precision() <= MAX_DECIMAL16_PRECISION;
      writeBuffer[writePos++] = primitiveHeader(DECIMAL16);
      writeBuffer[writePos++] = (byte) d.scale();
      // `toByteArray` returns a big-endian representation. We need to copy it reversely and sign
      // extend it to 16 bytes.
      byte[] bytes = unscaled.toByteArray();
      for (int i = 0; i < bytes.length; ++i) {
        writeBuffer[writePos + i] = bytes[bytes.length - 1 - i];
      }
      byte sign = (byte) (bytes[0] < 0 ? -1 : 0);
      for (int i = bytes.length; i < 16; ++i) {
        writeBuffer[writePos + i] = sign;
      }
      writePos += 16;
    }
  }

  public void appendDate(int daysSinceEpoch) {
    checkCapacity(1 + 4);
    writeBuffer[writePos++] = primitiveHeader(DATE);
    writeLong(writeBuffer, writePos, daysSinceEpoch, 4);
    writePos += 4;
  }

  public void appendTimestamp(long microsSinceEpoch) {
    checkCapacity(1 + 8);
    writeBuffer[writePos++] = primitiveHeader(TIMESTAMP);
    writeLong(writeBuffer, writePos, microsSinceEpoch, 8);
    writePos += 8;
  }

  public void appendTimestampNtz(long microsSinceEpoch) {
    checkCapacity(1 + 8);
    writeBuffer[writePos++] = primitiveHeader(TIMESTAMP_NTZ);
    writeLong(writeBuffer, writePos, microsSinceEpoch, 8);
    writePos += 8;
  }

  public void appendFloat(float f) {
    checkCapacity(1 + 4);
    writeBuffer[writePos++] = primitiveHeader(FLOAT);
    writeLong(writeBuffer, writePos, Float.floatToIntBits(f), 4);
    writePos += 4;
  }

  public void appendBinary(byte[] binary) {
    checkCapacity(1 + U32_SIZE + binary.length);
    writeBuffer[writePos++] = primitiveHeader(BINARY);
    writeLong(writeBuffer, writePos, binary.length, U32_SIZE);
    writePos += U32_SIZE;
    System.arraycopy(binary, 0, writeBuffer, writePos, binary.length);
    writePos += binary.length;
  }

  public void appendUuid(UUID uuid) {
    checkCapacity(1 + 16);
    writeBuffer[writePos++] = primitiveHeader(UUID);

    // UUID is stored big-endian, so don't use writeLong.
    ByteBuffer buffer = ByteBuffer.wrap(writeBuffer, writePos, 16);
    buffer.order(ByteOrder.BIG_ENDIAN);
    buffer.putLong(writePos, uuid.getMostSignificantBits());
    buffer.putLong(writePos + 8, uuid.getLeastSignificantBits());
    writePos += 16;
  }

  // Add a key to the variant dictionary. If the key already exists, the dictionary is not modified.
  // In either case, return the id of the key.
  public int addKey(String key) {
    int id;
    if (dictionary.containsKey(key)) {
      id = dictionary.get(key);
    } else {
      id = dictionaryKeys.size();
      dictionary.put(key, id);
      dictionaryKeys.add(encodeKey(key));
    }
    return id;
  }

  // Return the current write position of the variant builder. It is used together with
  // `finishWritingObject` or `finishWritingArray`.
  public int getWritePos() {
    return writePos;
  }

  // Finish writing a variant object after all of its fields have already been written. The process
  // is as follows:
  // 1. The caller calls `getWritePos` before writing any fields to obtain the `start` parameter.
  // 2. The caller appends all the object fields to the builder. In the meantime, it should maintain
  // the `fields` parameter. Before appending each field, it should append an entry to `fields` to
  // record the offset of the field. The offset is computed as `getWritePos() - start`.
  // 3. The caller calls `finishWritingObject` to finish writing a variant object.
  //
  // This function is responsible to sort the fields by key. If there are duplicate field keys:
  // - when `allowDuplicateKeys` is true, the field with the greatest offset value (the last
  // appended one) is kept.
  // - otherwise, throw an exception.
  public void finishWritingObject(int start, ArrayList<FieldEntry> fields) {
    int size = fields.size();
    Collections.sort(fields);
    int maxId = size == 0 ? 0 : fields.get(0).id;
    if (allowDuplicateKeys) {
      int distinctPos = 0;
      // Maintain a list of distinct keys in-place.
      for (int i = 1; i < size; ++i) {
        maxId = Math.max(maxId, fields.get(i).id);
        if (fields.get(i).id == fields.get(i - 1).id) {
          // Found a duplicate key. Keep the field with a greater offset.
          if (fields.get(distinctPos).offset < fields.get(i).offset) {
            fields.set(distinctPos, fields.get(distinctPos).withNewOffset(fields.get(i).offset));
          }
        } else {
          // Found a distinct key. Add the field to the list.
          ++distinctPos;
          fields.set(distinctPos, fields.get(i));
        }
      }
      if (distinctPos + 1 < fields.size()) {
        size = distinctPos + 1;
        // Resize `fields` to `size`.
        fields.subList(size, fields.size()).clear();
        // Sort the fields by offsets so that we can move the value data of each field to the new
        // offset without overwriting the fields after it.
        fields.sort(Comparator.comparingInt(f -> f.offset));
        int currentOffset = 0;
        for (int i = 0; i < size; ++i) {
          int oldOffset = fields.get(i).offset;
          int fieldSize = VariantUtil.valueSize(writeBuffer, start + oldOffset);
          System.arraycopy(writeBuffer, start + oldOffset,
              writeBuffer, start + currentOffset, fieldSize);
          fields.set(i, fields.get(i).withNewOffset(currentOffset));
          currentOffset += fieldSize;
        }
        writePos = start + currentOffset;
        // Change back to the sort order by field keys to meet the variant spec.
        Collections.sort(fields);
      }
    } else {
      for (int i = 1; i < size; ++i) {
        maxId = Math.max(maxId, fields.get(i).id);
        FieldEntry field = fields.get(i);
        FieldEntry previous = fields.get(i - 1);
        boolean duplicate = field.key == null ? field.id == previous.id :
            field.key.equals(previous.key);
        if (duplicate) {
          String key = field.key != null ? field.key :
              new String(field.keyBytes, StandardCharsets.UTF_8);
          @SuppressWarnings("unchecked")
          Map<String, String> parameters = Map$.MODULE$.<String, String>empty().updated("key", key);
          throw new SparkRuntimeException("VARIANT_DUPLICATE_KEY", parameters,
              null, new QueryContext[]{}, "");
        }
      }
    }
    int dataSize = writePos - start;
    boolean largeSize = size > U8_MAX;
    int sizeBytes = largeSize ? U32_SIZE : 1;
    int idSize = getIntegerSize(maxId);
    int offsetSize = getIntegerSize(dataSize);
    // The space for header byte, object size, id list, and offset list.
    int headerSize = 1 + sizeBytes + size * idSize + (size + 1) * offsetSize;
    checkCapacity(headerSize);
    // Shift the just-written field data to make room for the object header section.
    System.arraycopy(writeBuffer, start, writeBuffer, start + headerSize, dataSize);
    writePos += headerSize;
    writeBuffer[start] = objectHeader(largeSize, idSize, offsetSize);
    writeLong(writeBuffer, start + 1, size, sizeBytes);
    int idStart = start + 1 + sizeBytes;
    int offsetStart = idStart + size * idSize;
    for (int i = 0; i < size; ++i) {
      writeLong(writeBuffer, idStart + i * idSize, fields.get(i).id, idSize);
      writeLong(writeBuffer, offsetStart + i * offsetSize, fields.get(i).offset, offsetSize);
    }
    writeLong(writeBuffer, offsetStart + size * offsetSize, dataSize, offsetSize);
  }

  // Finish writing a variant array after all of its elements have already been written. The process
  // is similar to that of `finishWritingObject`.
  public void finishWritingArray(int start, ArrayList<Integer> offsets) {
    int dataSize = writePos - start;
    int size = offsets.size();
    boolean largeSize = size > U8_MAX;
    int sizeBytes = largeSize ? U32_SIZE : 1;
    int offsetSize = getIntegerSize(dataSize);
    // The space for header byte, object size, and offset list.
    int headerSize = 1 + sizeBytes + (size + 1) * offsetSize;
    checkCapacity(headerSize);
    // Shift the just-written field data to make room for the header section.
    System.arraycopy(writeBuffer, start, writeBuffer, start + headerSize, dataSize);
    writePos += headerSize;
    writeBuffer[start] = arrayHeader(largeSize, offsetSize);
    writeLong(writeBuffer, start + 1, size, sizeBytes);
    int offsetStart = start + 1 + sizeBytes;
    for (int i = 0; i < size; ++i) {
      writeLong(writeBuffer, offsetStart + i * offsetSize, offsets.get(i), offsetSize);
    }
    writeLong(writeBuffer, offsetStart + size * offsetSize, dataSize, offsetSize);
  }

  // Append a variant value to the variant builder. We need to insert the keys in the input variant
  // into the current variant dictionary and rebuild it with new field ids. For scalar values in the
  // input variant, we can directly copy the binary slice.
  public void appendVariant(Variant v) {
    appendVariantImpl(v.value, v.metadata, v.pos);
  }

  private void appendVariantImpl(byte[] value, byte[] metadata, int pos) {
    appendVariantImpl(value, metadata, pos, null);
  }

  private void appendVariantImpl(
      byte[] value, byte[] metadata, int pos, int[] canonicalIds) {
    checkIndex(pos, value.length);
    int basicType = value[pos] & BASIC_TYPE_MASK;
    switch (basicType) {
      case OBJECT:
        handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
          ArrayList<FieldEntry> fields = new ArrayList<>(size);
          int start = writePos;
          Integer[] fieldOrder = null;
          if (canonicalIds != null && size > 1) {
            // Canonical IDs follow key order. Only sort if the remapped IDs are out of order.
            boolean needsSort = false;
            int previousId = -1;
            for (int fieldIndex = 0; fieldIndex < size; ++fieldIndex) {
              int keyId = readUnsigned(value, idStart + idSize * fieldIndex, idSize);
              int newId = canonicalIds[keyId];
              if (newId < previousId) {
                needsSort = true;
                break;
              }
              previousId = newId;
            }
            if (needsSort) {
              fieldOrder = new Integer[size];
              int[] newIds = new int[size];
              for (int fieldIndex = 0; fieldIndex < size; ++fieldIndex) {
                fieldOrder[fieldIndex] = fieldIndex;
                int keyId = readUnsigned(value, idStart + idSize * fieldIndex, idSize);
                newIds[fieldIndex] = canonicalIds[keyId];
              }
              Arrays.sort(fieldOrder,
                  (left, right) -> Integer.compare(newIds[left], newIds[right]));
            }
          }
          for (int fieldIndex = 0; fieldIndex < size; ++fieldIndex) {
            int sourceIndex = fieldOrder == null ? fieldIndex : fieldOrder[fieldIndex];
            int id = readUnsigned(value, idStart + idSize * sourceIndex, idSize);
            int offset = readUnsigned(value, offsetStart + offsetSize * sourceIndex, offsetSize);
            int elementPos = dataStart + offset;
            if (canonicalIds != null) {
              int newId = canonicalIds[id];
              fields.add(new FieldEntry(dictionaryKeys.get(newId), newId, writePos - start));
            } else {
              String key = getMetadataKey(metadata, id);
              fields.add(new FieldEntry(key, addKey(key), writePos - start));
            }
            appendVariantImpl(value, metadata, elementPos, canonicalIds);
          }
          finishWritingObject(start, fields);
          return null;
        });
        break;
      case ARRAY:
        handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
          ArrayList<Integer> offsets = new ArrayList<>(size);
          int start = writePos;
          for (int i = 0; i < size; ++i) {
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            int elementPos = dataStart + offset;
            offsets.add(writePos - start);
            appendVariantImpl(value, metadata, elementPos, canonicalIds);
          }
          finishWritingArray(start, offsets);
          return null;
        });
        break;
      default:
        if (canonicalIds != null) {
          appendCanonicalizedScalar(value, pos);
        } else {
          shallowAppendVariantImpl(value, pos);
        }
        break;
    }
  }

  // Append the scalar at `value[pos...]` in canonical form. Keep in sync with the scalar cases
  // of `isValueCanonical`.
  private void appendCanonicalizedScalar(byte[] value, int pos) {
    switch (getType(value, pos)) {
      case LONG:
        appendLong(getLong(value, pos));
        break;
      case DECIMAL: {
        BigDecimal stripped = getDecimal(value, pos);
        if (decimalPromotesToLong(stripped)) {
          appendLong(stripped.longValue());
        } else {
          appendDecimal(canonicalDecimalForm(stripped));
        }
        break;
      }
      case FLOAT:
        appendFloat(normalizeNegativeZero(getFloat(value, pos)));
        break;
      case DOUBLE:
        appendDouble(normalizeNegativeZero(getDouble(value, pos)));
        break;
      case STRING: {
        int size = valueSize(value, pos);
        if (size <= 0 || (long) pos + size > value.length) {
          throw malformedVariant();
        }
        int headerSize = (value[pos] & BASIC_TYPE_MASK) == SHORT_STR ? 1 : 1 + U32_SIZE;
        appendString(value, pos + headerSize, size - headerSize);
        break;
      }
      case NULL:
      case BOOLEAN:
      case DATE:
      case TIMESTAMP:
      case TIMESTAMP_NTZ:
      case BINARY:
      case UUID:
        // Single encoding in the spec; copy the bytes unchanged.
        shallowAppendVariantImpl(value, pos);
        break;
      default:
        // A type added to the spec must be classified here and in `isValueCanonical` before it
        // can be canonicalized.
        throw unknownPrimitiveTypeInVariant(getTypeInfo(value, pos));
    }
  }

  private static int minimalLongTypeInfo(long value) {
    if (value == (byte) value) return INT1;
    if (value == (short) value) return INT2;
    if (value == (int) value) return INT4;
    return INT8;
  }

  private static int minimalDecimalTypeInfo(BigDecimal value) {
    if (value.scale() <= MAX_DECIMAL4_PRECISION && value.precision() <= MAX_DECIMAL4_PRECISION) {
      return DECIMAL4;
    } else if (value.scale() <= MAX_DECIMAL8_PRECISION &&
        value.precision() <= MAX_DECIMAL8_PRECISION) {
      return DECIMAL8;
    } else {
      return DECIMAL16;
    }
  }

  // Map -0.0 to 0.0. NaN needs no handling here: appendFloat/appendDouble write
  // Float.floatToIntBits/Double.doubleToLongBits, which already collapse every NaN to one pattern,
  // and isValueCanonical compares against those same bits.
  private static float normalizeNegativeZero(float value) {
    return value == 0.0f ? 0.0f : value;
  }

  private static double normalizeNegativeZero(double value) {
    return value == 0.0d ? 0.0d : value;
  }

  private static final BigDecimal LONG_MIN_AS_DECIMAL = BigDecimal.valueOf(Long.MIN_VALUE);
  private static final BigDecimal LONG_MAX_AS_DECIMAL = BigDecimal.valueOf(Long.MAX_VALUE);

  private static boolean decimalPromotesToLong(BigDecimal stripped) {
    return stripped.scale() <= 0 && stripped.compareTo(LONG_MIN_AS_DECIMAL) >= 0 &&
        stripped.compareTo(LONG_MAX_AS_DECIMAL) <= 0;
  }

  private static BigDecimal canonicalDecimalForm(BigDecimal stripped) {
    return stripped.scale() < 0 ? stripped.setScale(0) : stripped;
  }

  private void appendWithDeletionImpl(
      byte[] value, byte[] metadata, int pos, PathSegment[] segments, int depth) {
    checkIndex(pos, value.length);
    PathSegment seg = segments[depth];
    boolean isLast = depth == segments.length - 1;
    int basicType = value[pos] & BASIC_TYPE_MASK;
    if (seg instanceof ObjectKeySegment && basicType == OBJECT) {
      String key = ((ObjectKeySegment) seg).key;
      handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
        ArrayList<FieldEntry> fields = new ArrayList<>(size);
        int start = writePos;
        for (int i = 0; i < size; ++i) {
          int id = readUnsigned(value, idStart + idSize * i, idSize);
          int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
          int elementPos = dataStart + offset;
          String fieldKey = getMetadataKey(metadata, id);
          boolean isTarget = fieldKey.equals(key);
          if (!(isTarget && isLast)) {
            int newId = addKey(fieldKey);
            fields.add(new FieldEntry(fieldKey, newId, writePos - start));
            if (isTarget) {
              appendWithDeletionImpl(value, metadata, elementPos, segments, depth + 1);
            } else {
              appendVariantImpl(value, metadata, elementPos);
            }
          }
        }
        finishWritingObject(start, fields);
        return null;
      });
    } else if ((seg instanceof ArrayIndexSegment || seg instanceof ArrayWildcardSegment)
        && basicType == ARRAY) {
      // `[*]` targets every element.
      boolean isWildcard = seg instanceof ArrayWildcardSegment;
      int index = isWildcard ? -1 : ((ArrayIndexSegment) seg).index;
      handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
        ArrayList<Integer> offsets = new ArrayList<>(size);
        int start = writePos;
        for (int i = 0; i < size; ++i) {
          boolean isTarget = isWildcard || i == index;
          if (!(isTarget && isLast)) {
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            int elementPos = dataStart + offset;
            offsets.add(writePos - start);
            if (isTarget) {
              appendWithDeletionImpl(value, metadata, elementPos, segments, depth + 1);
            } else {
              appendVariantImpl(value, metadata, elementPos);
            }
          }
        }
        finishWritingArray(start, offsets);
        return null;
      });
    } else {
      // Container type does not match the segment kind; append unchanged.
      appendVariantImpl(value, metadata, pos);
    }
  }

  private void appendWithInsertionImpl(
      byte[] value, byte[] metadata, int pos, PathSegment[] segments, int depth, Variant val) {
    checkIndex(pos, value.length);
    PathSegment seg = segments[depth];
    boolean isLast = depth == segments.length - 1;
    int basicType = value[pos] & BASIC_TYPE_MASK;
    if (seg instanceof ObjectKeySegment && basicType == OBJECT) {
      String key = ((ObjectKeySegment) seg).key;
      handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
        ArrayList<FieldEntry> fields = new ArrayList<>(size + 1);
        int start = writePos;
        boolean found = false;
        for (int i = 0; i < size; ++i) {
          int id = readUnsigned(value, idStart + idSize * i, idSize);
          int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
          int elementPos = dataStart + offset;
          String fieldKey = getMetadataKey(metadata, id);
          boolean isTarget = fieldKey.equals(key);
          found |= isTarget;
          int newId = addKey(fieldKey);
          fields.add(new FieldEntry(fieldKey, newId, writePos - start));
          if (isTarget && !isLast) {
            appendWithInsertionImpl(value, metadata, elementPos, segments, depth + 1, val);
          } else {
            appendVariantImpl(value, metadata, elementPos);
          }
        }
        if (isLast) {
          // Append the new field unconditionally; if `key` already exists, the duplicate is
          // detected by `finishWritingObject`, which raises VARIANT_DUPLICATE_KEY.
          int newId = addKey(key);
          fields.add(new FieldEntry(key, newId, writePos - start));
          appendVariant(val);
        } else if (!found) {
          // Intermediate object key is missing; create the rest of the path under it.
          int newId = addKey(key);
          fields.add(new FieldEntry(key, newId, writePos - start));
          appendNewPath(segments, depth + 1, val);
        }
        finishWritingObject(start, fields);
        return null;
      });
    } else if (seg instanceof ArrayIndexSegment && basicType == ARRAY) {
      int index = ((ArrayIndexSegment) seg).index;
      handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
        ArrayList<Integer> offsets = new ArrayList<>(size + 1);
        int start = writePos;
        if (isLast) {
          // Insert `val` at `index`, shifting existing elements right.
          for (int i = 0; i < size; ++i) {
            if (i == index) {
              offsets.add(writePos - start);
              appendVariant(val);
            }
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            offsets.add(writePos - start);
            appendVariantImpl(value, metadata, dataStart + offset);
          }
          if (index >= size) {
            // Pad with variant nulls up to `index`, then append `val`.
            for (int i = size; i < index; ++i) {
              offsets.add(writePos - start);
              appendNull();
            }
            offsets.add(writePos - start);
            appendVariant(val);
          }
        } else if (index < size) {
          // Descend into the existing element at `index`.
          for (int i = 0; i < size; ++i) {
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            int elementPos = dataStart + offset;
            offsets.add(writePos - start);
            if (i == index) {
              appendWithInsertionImpl(value, metadata, elementPos, segments, depth + 1, val);
            } else {
              appendVariantImpl(value, metadata, elementPos);
            }
          }
        } else {
          // Intermediate index is past the end; copy existing elements, pad with variant nulls up
          // to `index`, then create the rest of the path at `index`.
          for (int i = 0; i < size; ++i) {
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            offsets.add(writePos - start);
            appendVariantImpl(value, metadata, dataStart + offset);
          }
          for (int i = size; i < index; ++i) {
            offsets.add(writePos - start);
            appendNull();
          }
          offsets.add(writePos - start);
          appendNewPath(segments, depth + 1, val);
        }
        finishWritingArray(start, offsets);
        return null;
      });
    } else {
      // The segment kind does not match the container at this path prefix.
      throw new VariantPathTypeMismatchException(depth);
    }
  }

  private void appendWithSetImpl(
      byte[] value, byte[] metadata, int pos, PathSegment[] segments, int depth, Variant val,
      boolean createIfMissing) {
    checkIndex(pos, value.length);
    PathSegment seg = segments[depth];
    boolean isLast = depth == segments.length - 1;
    int basicType = value[pos] & BASIC_TYPE_MASK;
    if (seg instanceof ObjectKeySegment && basicType == OBJECT) {
      String key = ((ObjectKeySegment) seg).key;
      handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
        ArrayList<FieldEntry> fields = new ArrayList<>(size + 1);
        int start = writePos;
        boolean found = false;
        for (int i = 0; i < size; ++i) {
          int id = readUnsigned(value, idStart + idSize * i, idSize);
          int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
          int elementPos = dataStart + offset;
          String fieldKey = getMetadataKey(metadata, id);
          boolean isTarget = fieldKey.equals(key);
          found |= isTarget;
          int newId = addKey(fieldKey);
          fields.add(new FieldEntry(fieldKey, newId, writePos - start));
          if (isTarget && isLast) {
            // Replace the existing field's value in place.
            appendVariant(val);
          } else if (isTarget) {
            appendWithSetImpl(
                value, metadata, elementPos, segments, depth + 1, val, createIfMissing);
          } else {
            appendVariantImpl(value, metadata, elementPos);
          }
        }
        if (!found && createIfMissing) {
          // Target key is missing; create it (and any remaining path). When `createIfMissing` is
          // false this is a no-op: the fields copied above already reproduce the input object.
          int newId = addKey(key);
          fields.add(new FieldEntry(key, newId, writePos - start));
          if (isLast) {
            appendVariant(val);
          } else {
            appendNewPath(segments, depth + 1, val);
          }
        }
        finishWritingObject(start, fields);
        return null;
      });
    } else if (seg instanceof ArrayIndexSegment && basicType == ARRAY) {
      int index = ((ArrayIndexSegment) seg).index;
      handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
        ArrayList<Integer> offsets = new ArrayList<>(size + 1);
        int start = writePos;
        if (index < size) {
          // Replace the element at `index`, or descend into it for an intermediate segment.
          for (int i = 0; i < size; ++i) {
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            int elementPos = dataStart + offset;
            offsets.add(writePos - start);
            if (i != index) {
              appendVariantImpl(value, metadata, elementPos);
            } else if (isLast) {
              appendVariant(val);
            } else {
              appendWithSetImpl(
                  value, metadata, elementPos, segments, depth + 1, val, createIfMissing);
            }
          }
        } else {
          // Index is past the end. Copy existing elements; when `createIfMissing` is true, pad with
          // variant nulls up to `index` and create the leaf value or the rest of the path. When
          // false this is a no-op: the copied elements already reproduce the input array.
          for (int i = 0; i < size; ++i) {
            int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
            offsets.add(writePos - start);
            appendVariantImpl(value, metadata, dataStart + offset);
          }
          if (createIfMissing) {
            for (int i = size; i < index; ++i) {
              offsets.add(writePos - start);
              appendNull();
            }
            offsets.add(writePos - start);
            if (isLast) {
              appendVariant(val);
            } else {
              appendNewPath(segments, depth + 1, val);
            }
          }
        }
        finishWritingArray(start, offsets);
        return null;
      });
    } else {
      // The segment kind does not match the container at this path prefix.
      throw new VariantPathTypeMismatchException(depth);
    }
  }

  private void appendWithArrayAppendImpl(
      byte[] value, byte[] metadata, int pos, PathSegment[] segments, int depth, Variant val) {
    checkIndex(pos, value.length);
    int basicType = value[pos] & BASIC_TYPE_MASK;
    if (depth == segments.length) {
      // Reached the target: it must be an array, to which `val` is appended.
      if (basicType != ARRAY) {
        throw new VariantPathTypeMismatchException(depth);
      }
      handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
        ArrayList<Integer> offsets = new ArrayList<>(size + 1);
        int start = writePos;
        for (int i = 0; i < size; ++i) {
          int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
          offsets.add(writePos - start);
          appendVariantImpl(value, metadata, dataStart + offset);
        }
        offsets.add(writePos - start);
        appendVariant(val);
        finishWritingArray(start, offsets);
        return null;
      });
      return;
    }
    PathSegment seg = segments[depth];
    if (seg instanceof ObjectKeySegment && basicType == OBJECT) {
      String key = ((ObjectKeySegment) seg).key;
      handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
        ArrayList<FieldEntry> fields = new ArrayList<>(size);
        int start = writePos;
        for (int i = 0; i < size; ++i) {
          int id = readUnsigned(value, idStart + idSize * i, idSize);
          int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
          int elementPos = dataStart + offset;
          String fieldKey = getMetadataKey(metadata, id);
          int newId = addKey(fieldKey);
          fields.add(new FieldEntry(fieldKey, newId, writePos - start));
          if (fieldKey.equals(key)) {
            appendWithArrayAppendImpl(value, metadata, elementPos, segments, depth + 1, val);
          } else {
            appendVariantImpl(value, metadata, elementPos);
          }
        }
        // A missing key is a no-op: the fields copied above already reproduce the input object.
        finishWritingObject(start, fields);
        return null;
      });
    } else if (seg instanceof ArrayIndexSegment && basicType == ARRAY) {
      int index = ((ArrayIndexSegment) seg).index;
      handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
        ArrayList<Integer> offsets = new ArrayList<>(size);
        int start = writePos;
        for (int i = 0; i < size; ++i) {
          int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
          int elementPos = dataStart + offset;
          offsets.add(writePos - start);
          if (i == index) {
            appendWithArrayAppendImpl(value, metadata, elementPos, segments, depth + 1, val);
          } else {
            appendVariantImpl(value, metadata, elementPos);
          }
        }
        // An out-of-range index is a no-op: the elements copied above reproduce the input array.
        finishWritingArray(start, offsets);
        return null;
      });
    } else {
      // The segment kind does not match the container at this path prefix.
      throw new VariantPathTypeMismatchException(depth);
    }
  }

  // Build a fresh chain of containers for `segments[depth..]`, terminating in `val`. Used to
  // materialize missing intermediate path segments during insertion. The kind of each segment
  // decides the container created: an object-key segment creates a single-field object, while an
  // array-index segment creates an array padded with variant nulls up to the index.
  private void appendNewPath(PathSegment[] segments, int depth, Variant val) {
    PathSegment seg = segments[depth];
    boolean isLast = depth == segments.length - 1;
    if (seg instanceof ObjectKeySegment) {
      String key = ((ObjectKeySegment) seg).key;
      ArrayList<FieldEntry> fields = new ArrayList<>(1);
      int start = writePos;
      int id = addKey(key);
      fields.add(new FieldEntry(key, id, writePos - start));
      if (isLast) {
        appendVariant(val);
      } else {
        appendNewPath(segments, depth + 1, val);
      }
      finishWritingObject(start, fields);
    } else {
      int index = ((ArrayIndexSegment) seg).index;
      ArrayList<Integer> offsets = new ArrayList<>();
      int start = writePos;
      for (int i = 0; i < index; ++i) {
        offsets.add(writePos - start);
        appendNull();
      }
      offsets.add(writePos - start);
      if (isLast) {
        appendVariant(val);
      } else {
        appendNewPath(segments, depth + 1, val);
      }
      finishWritingArray(start, offsets);
    }
  }

  private void appendWithNullStrippingImpl(
      byte[] value, byte[] metadata, int pos, boolean includeArrays) {
    checkIndex(pos, value.length);
    int basicType = value[pos] & BASIC_TYPE_MASK;
    if (basicType == OBJECT) {
      handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
        ArrayList<FieldEntry> fields = new ArrayList<>(size);
        int start = writePos;
        for (int i = 0; i < size; ++i) {
          int id = readUnsigned(value, idStart + idSize * i, idSize);
          int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
          int elementPos = dataStart + offset;
          // Drop the whole field when its value is a variant null.
          if (getType(value, elementPos) == Type.NULL) {
            continue;
          }
          String key = getMetadataKey(metadata, id);
          int newId = addKey(key);
          fields.add(new FieldEntry(key, newId, writePos - start));
          appendWithNullStrippingImpl(value, metadata, elementPos, includeArrays);
        }
        finishWritingObject(start, fields);
        return null;
      });
    } else if (basicType == ARRAY) {
      handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
        ArrayList<Integer> offsets = new ArrayList<>(size);
        int start = writePos;
        for (int i = 0; i < size; ++i) {
          int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
          int elementPos = dataStart + offset;
          // Drop variant-null elements only when stripping arrays; otherwise keep them but still
          // recurse into nested containers.
          if (includeArrays && getType(value, elementPos) == Type.NULL) {
            continue;
          }
          offsets.add(writePos - start);
          appendWithNullStrippingImpl(value, metadata, elementPos, includeArrays);
        }
        finishWritingArray(start, offsets);
        return null;
      });
    } else {
      // Scalars and standalone variant nulls are appended unchanged.
      appendVariantImpl(value, metadata, pos);
    }
  }

  // A node in the keep-tree built from `variant_pick`'s JSONPaths. It records whether a path
  // terminates here (keep everything below), else which object keys / array indices to descend
  // into. Holds only strings and ints, so it is `Serializable` for whole-stage codegen.
  public static final class PickNode implements java.io.Serializable {
    // A path terminates here: keep the whole value, subsuming any deeper paths under this node.
    private boolean keepAll = false;
    // Lazily created; a node may hold both maps when paths disagree on the container type, and
    // only the map matching the actual value is used.
    private HashMap<String, PickNode> objectChildren = null;
    private HashMap<Integer, PickNode> arrayChildren = null;
    // The node of the `[*]` paths, which applies to every array element without a node of its own
    // in `arrayChildren`. A node in `arrayChildren` also holds every path of `wildcardChild`.
    private PickNode wildcardChild = null;

    // Insert the path suffix `path[depth..]` under this node.
    private void add(PathSegment[] path, int depth) {
      // A broader path already keeps everything here, so any deeper path is subsumed.
      if (keepAll) {
        return;
      }
      if (depth == path.length) {
        keepAll = true;
        // Drop children from narrower paths added earlier; keepAll subsumes them.
        objectChildren = null;
        arrayChildren = null;
        wildcardChild = null;
        return;
      }
      PathSegment seg = path[depth];
      if (seg instanceof ObjectKeySegment) {
        if (objectChildren == null) {
          objectChildren = new HashMap<>();
        }
        objectChildren.computeIfAbsent(((ObjectKeySegment) seg).key, k -> new PickNode())
            .add(path, depth + 1);
      } else if (seg instanceof ArrayIndexSegment) {
        if (arrayChildren == null) {
          arrayChildren = new HashMap<>();
        }
        arrayChildren.computeIfAbsent(((ArrayIndexSegment) seg).index,
            k -> wildcardChild == null ? new PickNode() : wildcardChild.copy())
            .add(path, depth + 1);
      } else {
        if (wildcardChild == null) {
          wildcardChild = new PickNode();
        }
        wildcardChild.add(path, depth + 1);
        if (arrayChildren != null) {
          for (PickNode child : arrayChildren.values()) {
            child.add(path, depth + 1);
          }
        }
      }
    }

    private PickNode copy() {
      PickNode node = new PickNode();
      node.keepAll = keepAll;
      if (objectChildren != null) {
        node.objectChildren = new HashMap<>();
        objectChildren.forEach((key, child) -> node.objectChildren.put(key, child.copy()));
      }
      if (arrayChildren != null) {
        node.arrayChildren = new HashMap<>();
        arrayChildren.forEach((index, child) -> node.arrayChildren.put(index, child.copy()));
      }
      if (wildcardChild != null) {
        node.wildcardChild = wildcardChild.copy();
      }
      return node;
    }
  }

  // Top-level entry for `pickAtPaths`: an object or array input yields a (possibly empty) object
  // or array; a scalar, variant null, or root `$` (`keepAll`) keeps the value unchanged.
  private void pickImplTopLevel(byte[] value, byte[] metadata, int pos, PickNode root) {
    checkIndex(pos, value.length);
    int basicType = value[pos] & BASIC_TYPE_MASK;
    if (root.keepAll || (basicType != OBJECT && basicType != ARRAY)) {
      appendVariantImpl(value, metadata, pos);
    } else if (!pickImpl(value, metadata, pos, root)) {
      // `pickImpl` writes nothing when it keeps nothing, so the top-level empty object/array (the
      // preserved shape) is emitted here rather than in the recursion.
      if (basicType == OBJECT) {
        finishWritingObject(writePos, new ArrayList<>());
      } else {
        finishWritingArray(writePos, new ArrayList<>());
      }
    }
  }

  // Append the substructures at `pos` selected by `node`, returning whether anything was appended.
  // It writes bytes if it returns true, so misses and empty sub-containers leave no trace and the
  // top-level empty object/array comes from `pickImplTopLevel`. A key is registered only if kept.
  private boolean pickImpl(byte[] value, byte[] metadata, int pos, PickNode node) {
    checkIndex(pos, value.length);
    if (node.keepAll) {
      appendVariantImpl(value, metadata, pos);
      return true;
    }
    int basicType = value[pos] & BASIC_TYPE_MASK;
    if (basicType == OBJECT) {
      return handleObject(
          value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
        ArrayList<FieldEntry> fields = new ArrayList<>();
        int start = writePos;
        // No object-key children here: skip the whole scan and its per-field key lookups.
        if (node.objectChildren != null) {
          for (int i = 0; i < size; ++i) {
            int id = readUnsigned(value, idStart + idSize * i, idSize);
            String fieldKey = getMetadataKey(metadata, id);
            PickNode child = node.objectChildren.get(fieldKey);
            if (child != null) {
              int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
              int fieldOffset = writePos - start;
              if (pickImpl(value, metadata, dataStart + offset, child)) {
                fields.add(new FieldEntry(fieldKey, addKey(fieldKey), fieldOffset));
              }
            }
          }
        }
        if (fields.isEmpty()) {
          return false;
        }
        finishWritingObject(start, fields);
        return true;
      });
    } else if (basicType == ARRAY) {
      return handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
        ArrayList<Integer> offsets = new ArrayList<>();
        int start = writePos;
        // No array children here: skip the whole element scan.
        if (node.arrayChildren != null || node.wildcardChild != null) {
          for (int i = 0; i < size; ++i) {
            PickNode child = node.arrayChildren == null ? null : node.arrayChildren.get(i);
            if (child == null) {
              child = node.wildcardChild;
            }
            if (child != null) {
              int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
              int elementOffset = writePos - start;
              if (pickImpl(value, metadata, dataStart + offset, child)) {
                offsets.add(elementOffset);
              }
            }
          }
        }
        if (offsets.isEmpty()) {
          return false;
        }
        finishWritingArray(start, offsets);
        return true;
      });
    } else {
      // The value is a scalar but the node still has segments to follow: nothing matches.
      return false;
    }
  }

  // Append the variant value without rewriting or creating any metadata. This is used when
  // building an object during shredding, where there is a fixed pre-existing metadata that
  // all shredded values will refer to.
  public void shallowAppendVariant(Variant v) {
    shallowAppendVariantImpl(v.value, v.pos);
  }

  private void shallowAppendVariantImpl(byte[] value, int pos) {
    int size = valueSize(value, pos);
    checkIndex(pos + size - 1, value.length);
    checkCapacity(size);
    System.arraycopy(value, pos, writeBuffer, writePos, size);
    writePos += size;
  }

  private void checkCapacity(int additional) {
    int required = writePos + additional;
    if (required > writeBuffer.length) {
      // Allocate a new buffer with a capacity of the next power of 2 of `required`.
      int newCapacity = Integer.highestOneBit(required);
      newCapacity = newCapacity < required ? newCapacity * 2 : newCapacity;
      if (newCapacity > SIZE_LIMIT) {
        throw new VariantSizeLimitException();
      }
      byte[] newValue = new byte[newCapacity];
      System.arraycopy(writeBuffer, 0, newValue, 0, writePos);
      writeBuffer = newValue;
    }
  }

  // Temporarily store the information of a field. We need to collect all fields in an JSON object,
  // sort them by their keys, and build the variant object in sorted order.
  public static final class FieldEntry implements Comparable<FieldEntry> {
    final String key;
    final int id;
    final int offset;
    private byte[] keyBytes;

    public FieldEntry(String key, int id, int offset) {
      this.key = key;
      this.id = id;
      this.offset = offset;
    }

    // Canonicalization preserves raw keys; decode them only when reporting a duplicate key.
    private FieldEntry(byte[] keyBytes, int id, int offset) {
      this.key = null;
      this.id = id;
      this.offset = offset;
      this.keyBytes = keyBytes;
    }

    FieldEntry withNewOffset(int newOffset) {
      return key == null ? new FieldEntry(keyBytes, id, newOffset) :
          new FieldEntry(key, id, newOffset);
    }

    private byte[] keyBytes() {
      if (keyBytes == null) {
        keyBytes = encodeKey(key);
      }
      return keyBytes;
    }

    @Override
    public int compareTo(FieldEntry other) {
      return compareKeys(keyBytes(), other.keyBytes());
    }
  }

  private void buildJson(JsonParser parser) throws IOException {
    JsonToken token = parser.currentToken();
    if (token == null) {
      throw new JsonParseException(parser, "Unexpected null token");
    }
    switch (token) {
      case START_OBJECT: {
        ArrayList<FieldEntry> fields = new ArrayList<>();
        int start = writePos;
        while (parser.nextToken() != JsonToken.END_OBJECT) {
          String key = parser.currentName();
          if (validateUnicodeInJsonParsing) {
            checkValidUnicodeString(key, parser);
          }
          parser.nextToken();
          int id = addKey(key);
          fields.add(new FieldEntry(key, id, writePos - start));
          buildJson(parser);
        }
        finishWritingObject(start, fields);
        break;
      }
      case START_ARRAY: {
        ArrayList<Integer> offsets = new ArrayList<>();
        int start = writePos;
        while (parser.nextToken() != JsonToken.END_ARRAY) {
          offsets.add(writePos - start);
          buildJson(parser);
        }
        finishWritingArray(start, offsets);
        break;
      }
      case VALUE_STRING: {
        String text = parser.getText();
        if (validateUnicodeInJsonParsing) {
          checkValidUnicodeString(text, parser);
        }
        appendString(text);
        break;
      }
      case VALUE_NUMBER_INT:
        if (primitivesAsString) {
          appendString(parser.getText());
          break;
        }
        try {
          appendLong(parser.getLongValue());
        } catch (InputCoercionException ignored) {
          // If the value doesn't fit any integer type, parse it as decimal or floating instead.
          parseFloatingPoint(parser);
        }
        break;
      case VALUE_NUMBER_FLOAT:
        if (primitivesAsString) {
          appendString(parser.getText());
          break;
        }
        parseFloatingPoint(parser);
        break;
      case VALUE_TRUE:
      case VALUE_FALSE:
        if (primitivesAsString) {
          appendString(parser.getText());
        } else {
          appendBoolean(token == JsonToken.VALUE_TRUE);
        }
        break;
      case VALUE_NULL:
        appendNull();
        break;
      default:
        throw new JsonParseException(parser, "Unexpected token " + token);
    }
  }

  // Choose the smallest unsigned integer type that can store `value`. It must be within
  // `[0, SIZE_LIMIT]`.
  private static int getIntegerSize(int value) {
    assert value >= 0 && value <= SIZE_LIMIT;
    if (value <= U8_MAX) return 1;
    if (value <= U16_MAX) return 2;
    if (value <= U24_MAX) return 3;
    return 4;
  }

  private void parseFloatingPoint(JsonParser parser) throws IOException {
    if (!tryParseDecimal(parser.getText())) {
      appendDouble(parser.getDoubleValue());
    }
  }

  // Reject JSON strings that contain unpaired UTF-16 surrogate code units. Java strings can
  // hold lone surrogates, but RFC 8259 section 7 requires JSON string contents to be well-formed
  // Unicode. Stricter parsers such as simdjson reject these inputs, while Jackson's
  // `ReaderBasedJsonParser` accepts them and silently replaces the invalid character with U+FFFD
  // when the result is encoded as UTF-8. That silent replacement causes data corruption, so
  // we surface a JSON parse error instead.
  private static void checkValidUnicodeString(String str, JsonParser parser)
      throws JsonParseException {
    int len = str.length();
    for (int i = 0; i < len; ++i) {
      char c = str.charAt(i);
      if (Character.isHighSurrogate(c)) {
        if (i + 1 >= len || !Character.isLowSurrogate(str.charAt(i + 1))) {
          throw new JsonParseException(parser, String.format(
              "Invalid Unicode in JSON string: lone high surrogate U+%04X", (int) c));
        }
        ++i;
      } else if (Character.isLowSurrogate(c)) {
        throw new JsonParseException(parser, String.format(
            "Invalid Unicode in JSON string: lone low surrogate U+%04X", (int) c));
      }
    }
  }

  // Try to parse a JSON number as a decimal. Return whether the parsing succeeds. The input must
  // only use the decimal format (an integer value with an optional '.' in it) and must not use
  // scientific notation. It also must fit into the precision limitation of decimal types.
  private boolean tryParseDecimal(String input) {
    for (int i = 0; i < input.length(); ++i) {
      char ch = input.charAt(i);
      if (ch != '-' && ch != '.' && !(ch >= '0' && ch <= '9')) {
        return false;
      }
    }
    BigDecimal d = new BigDecimal(input);
    if (d.scale() <= MAX_DECIMAL16_PRECISION && d.precision() <= MAX_DECIMAL16_PRECISION) {
      appendDecimal(d);
      return true;
    }
    return false;
  }

  // The write buffer in building the variant value. Its first `writePos` bytes has been written.
  private byte[] writeBuffer = new byte[128];
  private int writePos = 0;
  // Map keys to a monotonically increasing id.
  private final HashMap<String, Integer> dictionary = new HashMap<>();
  // Store key bytes in ID order. Canonicalization populates this directly,
  // without populating `dictionary`, to preserve the original key bytes.
  private final ArrayList<byte[]> dictionaryKeys = new ArrayList<>();
  private final boolean allowDuplicateKeys;
  // When true, JSON string contents are validated to be well-formed Unicode (RFC 8259 sec 7).
  // Unpaired UTF-16 surrogate code units cause a `JsonParseException` to be thrown during
  // `buildJson`, which surfaces as a `MALFORMED_RECORD_IN_PARSING` error to SQL callers.
  private final boolean validateUnicodeInJsonParsing;
  // When true, `buildJson` stores JSON number and boolean tokens as strings holding the parser's
  // token text. See `VariantBuilder(boolean, boolean, boolean)`.
  private final boolean primitivesAsString;
}
