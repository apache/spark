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

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;

import org.apache.spark.SparkUnsupportedOperationException;

/**
 * A {@code Writer} that returns what was written as UTF-8 bytes, without holding long text as
 * chars, then as a {@code String}, then as bytes. The JDK encodes the text, so
 * {@link #toByteArrayAndReset} returns the same bytes as {@code String.getBytes(UTF_8)} of
 * everything written since the last reset.
 *
 * <p>Text of up to {@link #SHORT_TEXT_CHARS} (32768) chars is kept as chars and encoded with
 * {@code String.getBytes} at the end, which is fastest for short text. Longer text goes through a
 * reusable JDK UTF-8 encoder into byte chunks of up to 1 MiB, which are copied once into the
 * result. Between texts it keeps at most 64 KiB of short text, 4 KiB of encoder output and
 * {@link #MAX_RETAINED_CHUNK_BYTES} (64 KiB) of chunk storage, about 132 KiB in all.
 *
 * <p>Text longer than the byte limit (by default the largest array the JVM allocates) fails with
 * {@code JSON_TEXT_SIZE_LIMIT_EXCEEDED}, an {@code UnsupportedOperationException}, instead of the
 * writer requesting an array past the JVM's limit. The bytes held before the limit is reached (up
 * to the limit, plus the same again for the result) still have to fit in the heap.
 *
 * <p>Meant to be reused for many texts. Not thread-safe.
 */
public final class ChunkedUtf8Writer extends Writer {
  /** The most chars kept as chars before the text streams through the encoder. */
  public static final int SHORT_TEXT_CHARS = 32768;
  // The short-text buffer starts small and doubles up to SHORT_TEXT_CHARS, so that a writer used
  // for one small text (e.g. a cast evaluated outside a task) stays small.
  private static final int INITIAL_SHORT_TEXT_CHARS = 256;
  private static final int MIN_CHUNK_BYTES = 256;
  private static final int MAX_CHUNK_BYTES = 1 << 20;
  private static final int ENCODING_BUFFER_BYTES = 4 << 10;
  /**
   * The largest byte chunk kept for the next text. Keeps chunks for medium rows, but releases the
   * large chunks used by huge rows. The char buffer is already bounded by SHORT_TEXT_CHARS and must
   * not shrink and regrow on each row.
   */
  public static final int MAX_RETAINED_CHUNK_BYTES = 64 << 10;
  private static final int MAX_ARRAY_LENGTH = Integer.MAX_VALUE - 15;

  private char[] shortText = new char[INITIAL_SHORT_TEXT_CHARS];
  private int shortTextLength = 0;
  private final Chunks chunks;
  private boolean streaming;
  // Created on the first long text and reset, rather than closed, between texts. The input view
  // uses shortText itself; compacting it preserves a high surrogate split between write calls.
  private CharsetEncoder encoder;
  private CharBuffer input;
  private ByteBuffer encoded;

  public ChunkedUtf8Writer() {
    this(MAX_ARRAY_LENGTH);
  }

  /** A writer whose texts may hold up to {@code maxBytes} bytes of UTF-8 (at least 4 bytes). */
  public ChunkedUtf8Writer(int maxBytes) {
    if (maxBytes < 4 || maxBytes > MAX_ARRAY_LENGTH) {
      throw new IllegalArgumentException("maxBytes must be in [4, " + MAX_ARRAY_LENGTH + "]");
    }
    chunks = new Chunks(maxBytes);
  }

  @Override
  public void write(int c) throws IOException {
    if (!streaming && shortTextLength < SHORT_TEXT_CHARS) {
      ensureShortText(shortTextLength + 1);
      shortText[shortTextLength++] = (char) c;
    } else {
      startStreaming();
      if (shortTextLength == SHORT_TEXT_CHARS) encodeBuffered(false);
      shortText[shortTextLength++] = (char) c;
    }
  }

  @Override
  public void write(char[] cbuf, int off, int len) throws IOException {
    if (off < 0 || len < 0 || off > cbuf.length - len) throw new IndexOutOfBoundsException();
    if (!streaming && len <= SHORT_TEXT_CHARS - shortTextLength) {
      ensureShortText(shortTextLength + len);
      System.arraycopy(cbuf, off, shortText, shortTextLength, len);
      shortTextLength += len;
    } else {
      startStreaming();
      while (len > 0) {
        if (shortTextLength == SHORT_TEXT_CHARS) encodeBuffered(false);
        int n = Math.min(len, SHORT_TEXT_CHARS - shortTextLength);
        System.arraycopy(cbuf, off, shortText, shortTextLength, n);
        shortTextLength += n;
        off += n;
        len -= n;
      }
    }
  }

  @Override
  public void write(String str, int off, int len) throws IOException {
    if (off < 0 || len < 0 || off > str.length() - len) throw new IndexOutOfBoundsException();
    if (!streaming && len <= SHORT_TEXT_CHARS - shortTextLength) {
      ensureShortText(shortTextLength + len);
      str.getChars(off, off + len, shortText, shortTextLength);
      shortTextLength += len;
    } else {
      startStreaming();
      while (len > 0) {
        if (shortTextLength == SHORT_TEXT_CHARS) encodeBuffered(false);
        int n = Math.min(len, SHORT_TEXT_CHARS - shortTextLength);
        str.getChars(off, off + n, shortText, shortTextLength);
        shortTextLength += n;
        off += n;
        len -= n;
      }
    }
  }

  // Grows `shortText` to hold `chars` (at most SHORT_TEXT_CHARS) chars.
  private void ensureShortText(int chars) {
    if (chars > shortText.length) {
      shortText = Arrays.copyOf(shortText,
          Math.min(SHORT_TEXT_CHARS, Math.max(chars, 2 * shortText.length)));
    }
  }

  private void startStreaming() {
    if (streaming) return;
    ensureShortText(SHORT_TEXT_CHARS);
    if (encoder == null) {
      // String.getBytes replaces malformed surrogates with '?', which is the UTF-8 encoder's
      // default replacement. Keep the JDK responsible for encoding and replacement.
      encoder = StandardCharsets.UTF_8.newEncoder()
          .onMalformedInput(CodingErrorAction.REPLACE)
          .onUnmappableCharacter(CodingErrorAction.REPLACE);
      input = CharBuffer.wrap(shortText);
      encoded = ByteBuffer.allocate(ENCODING_BUFFER_BYTES);
    }
    streaming = true;
  }

  private void drainEncoded() {
    chunks.write(encoded.array(), 0, encoded.position());
    encoded.clear();
  }

  private void encodeBuffered(boolean endOfInput) throws IOException {
    input.clear();
    input.limit(shortTextLength);
    while (true) {
      CoderResult result = encoder.encode(input, encoded, endOfInput);
      drainEncoded();
      if (result.isUnderflow()) break;
      if (result.isError()) result.throwException();
    }
    input.compact();
    shortTextLength = input.position();
  }

  private void finishEncoding() throws IOException {
    // End the row before resetting the encoder: a final high surrogate must be replaced, not
    // paired with a low surrogate in the next row. reset() without this finalization is for aborts.
    encodeBuffered(true);
    while (true) {
      CoderResult result = encoder.flush(encoded);
      drainEncoded();
      if (result.isUnderflow()) return;
      if (result.isError()) result.throwException();
    }
  }

  /** Returns the UTF-8 bytes of everything written since the last reset, and resets. */
  public byte[] toByteArrayAndReset() {
    try {
      if (!streaming) {
        byte[] bytes = new String(shortText, 0, shortTextLength).getBytes(StandardCharsets.UTF_8);
        if (bytes.length > chunks.maxBytes) throw chunks.tooLong();
        return bytes;
      }
      finishEncoding();
      return chunks.toByteArray();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } finally {
      reset();
    }
  }

  /**
   * Returns everything written since the last reset as a {@code String}, with the same size-limit
   * failure as {@link #toByteArrayAndReset}, and resets. Text of up to SHORT_TEXT_CHARS chars is
   * returned from its chars as written, without encoding it to UTF-8 and back. Longer text is
   * decoded once from its UTF-8 bytes, so an unpaired surrogate in it comes back as {@code '?'}, as
   * from {@code new String(text.getBytes(UTF_8), UTF_8)}.
   */
  public String toStringAndReset() {
    if (streaming) {
      return new String(toByteArrayAndReset(), StandardCharsets.UTF_8);
    }
    try {
      String text = new String(shortText, 0, shortTextLength);
      // A char takes at most 3 bytes of UTF-8 (a surrogate pair 4), so only count the bytes when
      // the text might exceed the limit.
      if (3L * shortTextLength > chunks.maxBytes) {
        int bytes = text.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > chunks.maxBytes) throw chunks.tooLong();
      }
      return text;
    } finally {
      reset();
    }
  }

  /** Drops everything written since the last reset. */
  public void reset() {
    shortTextLength = 0;
    streaming = false;
    if (encoder != null) {
      encoder.reset();
      input.clear();
      encoded.clear();
    }
    chunks.reset();
  }

  /** The bytes of array storage kept between texts, including the encoder's output buffer. */
  public int retainedBytes() {
    return 2 * shortText.length + chunks.chunk.length + (encoded == null ? 0 : encoded.capacity());
  }

  @Override
  public void flush() {}

  @Override
  public void close() {}

  // Bytes in chunks that double up to 1 MiB. Between texts it keeps its last chunk when that chunk
  // is at most 64 KiB, except that after a text of more bytes than that chunk but at most 64 KiB it
  // keeps a new chunk of at least that text's size, up to 64 KiB; a last chunk over 64 KiB is
  // replaced with a 256-byte one.
  private static final class Chunks extends OutputStream {
    private final int maxBytes;
    private final ArrayList<byte[]> fullChunks = new ArrayList<>();
    private long fullChunkBytes = 0;
    private byte[] chunk = new byte[MIN_CHUNK_BYTES];
    private int chunkUsed = 0;

    Chunks(int maxBytes) {
      this.maxBytes = maxBytes;
    }

    @Override
    public void write(int b) {
      if (chunkUsed == chunk.length) nextChunk();
      chunk[chunkUsed++] = (byte) b;
    }

    @Override
    public void write(byte[] b, int off, int len) {
      while (len > 0) {
        if (chunkUsed == chunk.length) nextChunk();
        int n = Math.min(len, chunk.length - chunkUsed);
        System.arraycopy(b, off, chunk, chunkUsed, n);
        chunkUsed += n;
        off += n;
        len -= n;
      }
    }

    private void nextChunk() {
      fullChunks.add(chunk);
      fullChunkBytes += chunk.length;
      if (fullChunkBytes > maxBytes) throw tooLong();
      chunk = new byte[(int) Math.min(MAX_CHUNK_BYTES, fullChunkBytes)];
      chunkUsed = 0;
    }

    byte[] toByteArray() {
      long total = fullChunkBytes + chunkUsed;
      if (total > maxBytes) throw tooLong();
      if (fullChunks.isEmpty()) return Arrays.copyOf(chunk, chunkUsed);
      byte[] result = new byte[(int) total];
      int pos = 0;
      for (byte[] full : fullChunks) {
        System.arraycopy(full, 0, result, pos, full.length);
        pos += full.length;
      }
      System.arraycopy(chunk, 0, result, pos, chunkUsed);
      return result;
    }

    private SparkUnsupportedOperationException tooLong() {
      return new SparkUnsupportedOperationException("JSON_TEXT_SIZE_LIMIT_EXCEEDED.UTF8_BYTES",
          Map.of("sizeLimit", Integer.toString(maxBytes)));
    }

    void reset() {
      long bytes = fullChunkBytes + chunkUsed;
      if (bytes > chunk.length && bytes <= MAX_RETAINED_CHUNK_BYTES) {
        // Keep enough room for another medium row, not just its final partial chunk. Otherwise a
        // row just larger than the retained chunk would allocate another chunk on every call.
        chunk = new byte[(int) Math.min(MAX_RETAINED_CHUNK_BYTES,
            Math.max(bytes, 2L * chunk.length))];
      } else if (chunk.length > MAX_RETAINED_CHUNK_BYTES) {
        chunk = new byte[MIN_CHUNK_BYTES];
      }
      fullChunks.clear();
      fullChunkBytes = 0;
      chunkUsed = 0;
    }
  }
}
