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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.StreamWriteConstraints;

import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Base64;

import static org.apache.spark.types.variant.VariantUtil.*;

/**
 * Writes a variant as the same JSON text as {@link Variant#toJson(ZoneId)} without building the
 * text as a String. It walks the variant like {@code Variant.toJsonImpl}, and a Jackson generator
 * from the factory {@code Variant.escapeJson} uses, without its nesting limit, writes all of the
 * text.
 *
 * <p>An instance reuses its generator and buffers across calls, so it is not thread-safe.
 * {@link #forCurrentThread} returns one per thread, for callers that keep no writer of their own.
 */
public final class VariantJsonWriter {
  // Passes the generator's text to the writer of the current call.
  private static final class Target extends Writer {
    private Writer out;

    @Override
    public void write(char[] cbuf, int off, int len) throws IOException {
      out.write(cbuf, off, len);
    }

    @Override
    public void write(String str, int off, int len) throws IOException {
      out.write(str, off, len);
    }

    @Override
    public void flush() {}

    @Override
    public void close() {}
  }

  // JSON_FACTORY with no limit on nesting depth: Jackson's generators stop at 1000 levels by
  // default, and toJson has no such limit.
  private static final JsonFactory WRITE_FACTORY = JSON_FACTORY.rebuild()
      .streamWriteConstraints(
          StreamWriteConstraints.builder().maxNestingDepth(Integer.MAX_VALUE).build())
      .build();

  // Kept for the life of its thread: a generator with its buffers and the bounded scratch of a
  // ChunkedUtf8Writer (64 KiB of chars, up to 64 KiB of byte chunk and 4 KiB of encoder output),
  // about 136 KiB in all, whatever size of value the thread has written.
  private static final ThreadLocal<VariantJsonWriter> THREAD_WRITER =
      ThreadLocal.withInitial(VariantJsonWriter::new);

  private final Target target = new Target();
  private JsonGenerator gen;
  private ChunkedUtf8Writer utf8;

  /**
   * Returns this thread's writer, which keeps its generator and scratch between calls. A call that
   * fails leaves it ready for the next one.
   */
  public static VariantJsonWriter forCurrentThread() {
    return THREAD_WRITER.get();
  }

  /** Writes the same text as {@code v.toJson(zoneId)} to {@code out}. */
  public void write(Variant v, ZoneId zoneId, Writer out) throws IOException {
    if (gen == null) {
      gen = WRITE_FACTORY.createGenerator(target);
      gen.setRootValueSeparator(null);
    }
    target.out = out;
    boolean done = false;
    try {
      emit(v.value, v.metadata, v.pos, zoneId);
      gen.flush();
      done = true;
    } catch (UncheckedIOException e) {
      throw e.getCause();
    } finally {
      target.out = null;
      // A variant that failed part-way leaves the generator inside one of its values.
      if (!done) gen = null;
    }
  }

  /** Releases the generator's buffers to Jackson's recycler. The writer can still be used. */
  public void close() {
    if (gen != null) {
      try {
        gen.close();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      } finally {
        gen = null;
      }
    }
  }

  /**
   * Whether {@code v} is a scalar other than a string or binary, whose JSON {@code Variant.toJson}
   * writes in a few chars without a Jackson generator. Reads only the value's header, so a
   * malformed value is not rejected here.
   */
  public static boolean isShortScalar(Variant v) {
    if (v.pos < 0 || v.pos >= v.value.length) return false;
    int header = v.value[v.pos];
    if ((header & BASIC_TYPE_MASK) != PRIMITIVE) return false;
    int typeInfo = (header >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    return typeInfo != LONG_STR && typeInfo != BINARY;
  }

  /**
   * Whether {@code v} is an object or array with no elements, whose JSON {@code Variant.toJson}
   * writes in two chars without a Jackson generator. Reads only the value's header and element
   * count, as {@code VariantUtil.handleObject} and {@code handleArray} read them, and returns false
   * instead of throwing when they lie outside the value.
   */
  public static boolean isEmptyContainer(Variant v) {
    byte[] value = v.value;
    int pos = v.pos;
    if (pos < 0 || pos >= value.length) return false;
    int header = value[pos];
    int basicType = header & BASIC_TYPE_MASK;
    int typeInfo = (header >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    boolean largeSize;
    if (basicType == OBJECT) {
      largeSize = ((typeInfo >> 4) & 0x1) != 0;
    } else if (basicType == ARRAY) {
      largeSize = ((typeInfo >> 2) & 0x1) != 0;
    } else {
      return false;
    }
    int sizeBytes = largeSize ? U32_SIZE : 1;
    if (sizeBytes > value.length - pos - 1) return false;
    for (int i = 1; i <= sizeBytes; ++i) {
      if (value[pos + i] != 0) return false;
    }
    return true;
  }

  /** Returns the same bytes as {@code v.toJson(zoneId).getBytes(StandardCharsets.UTF_8)}. */
  public byte[] toJsonUtf8(Variant v, ZoneId zoneId) {
    boolean done = false;
    try {
      writeToUtf8(v, zoneId);
      byte[] bytes = utf8.toByteArrayAndReset();
      done = true;
      return bytes;
    } finally {
      if (!done) utf8.reset();
    }
  }

  /**
   * Returns the same {@code String} as {@code v.toJson(zoneId)}, without toJson's escaped copy of
   * each key and string.
   */
  public String toJsonString(Variant v, ZoneId zoneId) {
    StringWriter out = new StringWriter();
    try {
      write(v, zoneId, out);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out.toString();
  }

  // Writes `v` into `utf8`, which holds only `v`'s text afterwards; on failure it holds part of it.
  private void writeToUtf8(Variant v, ZoneId zoneId) {
    if (utf8 == null) utf8 = new ChunkedUtf8Writer();
    try {
      write(v, zoneId, utf8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Walks the variant in the same order as `Variant.toJsonImpl`, so a malformed variant fails with
  // the same error from the same element.
  private void emit(byte[] value, byte[] metadata, int pos, ZoneId zoneId) throws IOException {
    Type type = getType(value, pos);
    switch (type) {
      case OBJECT:
        handleObject(value, pos, (size, idSize, offsetSize, idStart, offsetStart, dataStart) -> {
          try {
            gen.writeStartObject();
            for (int i = 0; i < size; ++i) {
              int id = readUnsigned(value, idStart + idSize * i, idSize);
              int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
              gen.writeFieldName(getMetadataKey(metadata, id));
              emit(value, metadata, dataStart + offset, zoneId);
            }
            gen.writeEndObject();
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
          return null;
        });
        break;
      case ARRAY:
        handleArray(value, pos, (size, offsetSize, offsetStart, dataStart) -> {
          try {
            gen.writeStartArray();
            for (int i = 0; i < size; ++i) {
              int offset = readUnsigned(value, offsetStart + offsetSize * i, offsetSize);
              emit(value, metadata, dataStart + offset, zoneId);
            }
            gen.writeEndArray();
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
          return null;
        });
        break;
      case NULL:
        gen.writeNull();
        break;
      case BOOLEAN:
        gen.writeBoolean(getBoolean(value, pos));
        break;
      case LONG:
        gen.writeNumber(getLong(value, pos));
        break;
      case STRING:
        gen.writeString(getString(value, pos));
        break;
      case DOUBLE:
        gen.writeNumber(getDouble(value, pos));
        break;
      case DECIMAL:
        gen.writeNumber(getDecimal(value, pos).toPlainString());
        break;
      case DATE:
        gen.writeString(LocalDate.ofEpochDay((int) getLong(value, pos)).toString());
        break;
      case TIMESTAMP:
        gen.writeString(Variant.TIMESTAMP_FORMATTER.format(
            Variant.microsToInstant(getLong(value, pos)).atZone(zoneId)));
        break;
      case TIMESTAMP_NTZ:
        gen.writeString(Variant.TIMESTAMP_NTZ_FORMATTER.format(
            Variant.microsToInstant(getLong(value, pos)).atZone(ZoneOffset.UTC)));
        break;
      case FLOAT:
        gen.writeNumber(getFloat(value, pos));
        break;
      case BINARY:
        gen.writeString(Base64.getEncoder().encodeToString(getBinary(value, pos)));
        break;
      case UUID:
        gen.writeString(getUuid(value, pos).toString());
        break;
      default:
        throw new IllegalStateException("VariantJsonWriter does not handle variant type " + type);
    }
  }
}
