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
package org.apache.spark.network.crypto;

import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

import com.google.crypto.tink.subtle.AesGcmHkdfStreaming;
import com.google.crypto.tink.subtle.StreamSegmentEncrypter;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.FileRegion;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.commons.crypto.stream.CryptoInputStream;
import org.apache.commons.crypto.stream.CryptoOutputStream;
import org.apache.spark.network.buffer.ManagedBuffer;
import org.apache.spark.network.buffer.NioManagedBuffer;
import org.apache.spark.network.protocol.ChunkFetchSuccess;
import org.apache.spark.network.protocol.MessageDecoder;
import org.apache.spark.network.protocol.MessageEncoder;
import org.apache.spark.network.protocol.StreamChunkId;
import org.apache.spark.network.util.ByteBufferWriteableChannel;
import org.apache.spark.network.util.MapConfigProvider;
import org.apache.spark.network.util.TransportConf;
import org.apache.spark.network.util.TransportFrameDecoder;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TransportCipherSuite {

  @Test
  public void testSmallGcmShuffleBuffersDoNotRetainFullSegments() throws Exception {
    GcmTransportCipher cipher =
            new GcmTransportCipher(new SecretKeySpec(new byte[16], "AES"));
    EmbeddedChannel sender =
            new EmbeddedChannel(cipher.getEncryptionHandler(), MessageEncoder.INSTANCE);
    EmbeddedChannel receiver = new EmbeddedChannel(cipher.getDecryptionHandler(),
            new TransportFrameDecoder(), MessageDecoder.INSTANCE);
    List<ManagedBuffer> retained = new ArrayList<>();
    Set<byte[]> backingArrays = Collections.newSetFromMap(new IdentityHashMap<>());
    int blockCount = 64;
    int blockSize = 160;
    long retainedBytes = 0;
    long plaintextBytes = 0;
    try {
      for (int i = 0; i < blockCount; i++) {
        byte[] data = new byte[blockSize];
        for (int j = 0; j < data.length; j++) {
          data[j] = (byte) (i + j);
        }
        StreamChunkId chunkId = new StreamChunkId(1, i);
        ChunkFetchSuccess message = new ChunkFetchSuccess(chunkId,
                new NioManagedBuffer(ByteBuffer.wrap(data)));
        plaintextBytes += Long.BYTES + message.type().encodedLength()
                + message.encodedLength() + data.length;
        sender.writeOutbound(message);
        FileRegion encrypted = sender.readOutbound();
        ByteBuffer ciphertext = ByteBuffer.allocate((int) encrypted.count());
        try {
          ByteBufferWriteableChannel sink = new ByteBufferWriteableChannel(ciphertext);
          while (encrypted.transferred() < encrypted.count()) {
            encrypted.transferTo(sink, encrypted.transferred());
          }
        } finally {
          encrypted.release();
        }
        ((Buffer) ciphertext).flip();
        receiver.writeInbound(Unpooled.wrappedBuffer(ciphertext));
        ChunkFetchSuccess response = receiver.readInbound();
        assertEquals(chunkId, response.streamChunkId);
        ManagedBuffer body = response.body();
        retained.add(body);
        byte[] actual = new byte[blockSize];
        body.nioByteBuffer().get(actual);
        assertArrayEquals(data, actual);

        // Keep the fetched blocks alive as ShuffleBlockFetcherIterator does. Count the
        // backing arrays rather than readable bytes, which hide oversized allocations.
        ByteBuf nettyBuffer = (ByteBuf) body.convertToNetty();
        try {
          for (ByteBuffer component : nettyBuffer.nioBuffers()) {
            assertTrue(component.hasArray());
            if (backingArrays.add(component.array())) {
              retainedBytes += component.array().length;
            }
          }
        } finally {
          nettyBuffer.release();
        }
      }
      assertEquals(plaintextBytes, retainedBytes,
              "Small shuffle blocks should retain only plaintext bytes");
    } finally {
      for (ManagedBuffer buffer : retained) {
        buffer.release();
      }
      receiver.finishAndReleaseAll();
      sender.finishAndReleaseAll();
    }
  }

  @Test
  public void testGcmAuthenticationTagLengthBoundary() throws Exception {
    GcmTransportCipher cipher =
            new GcmTransportCipher(new SecretKeySpec(new byte[16], "AES"));
    AesGcmHkdfStreaming streaming = cipher.getAesGcmHkdfStreaming();
    int overhead = streaming.getCiphertextOverhead();
    int headerBytes = GcmTransportCipher.LENGTH_HEADER_BYTES + streaming.getHeaderLength();
    int messageSize = headerBytes + overhead;
    byte[] aad = ByteBuffer.allocate(Long.BYTES).putLong(messageSize).array();
    StreamSegmentEncrypter encrypter = streaming.newStreamSegmentEncrypter(aad);
    ByteBuffer ciphertext = ByteBuffer.allocate(messageSize);
    ciphertext.putLong(messageSize).put(encrypter.getHeader());
    encrypter.encryptSegment(ByteBuffer.allocate(0), true, ciphertext);
    ((Buffer) ciphertext).flip();

    // A tag-only segment is valid and needs a zero-length plaintext buffer.
    ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
    ArgumentCaptor<ByteBuf> plaintextCaptor = ArgumentCaptor.forClass(ByteBuf.class);
    cipher.getDecryptionHandler().channelRead(ctx,
            Unpooled.wrappedBuffer(ciphertext.duplicate()));
    verify(ctx).fireChannelRead(plaintextCaptor.capture());
    ByteBuf plaintext = plaintextCaptor.getValue();
    try {
      assertEquals(0, plaintext.readableBytes());
    } finally {
      plaintext.release();
    }

    // Shorter segments must be rejected before calculating a negative allocation size.
    for (int size = 1; size < overhead; size++) {
      ByteBuffer truncated = ciphertext.duplicate();
      ((Buffer) truncated).limit(headerBytes + size);
      ByteBuf buffer = Unpooled.wrappedBuffer(truncated);
      buffer.setLong(0, buffer.readableBytes());
      IllegalStateException error = assertThrows(IllegalStateException.class,
              () -> cipher.getDecryptionHandler().channelRead(ctx, buffer));
      assertEquals("Ciphertext segment is shorter than its authentication tag.",
              error.getMessage());
      assertEquals(0, buffer.refCnt());
    }
  }

  @Test
  public void testCtrBufferNotLeaksOnInternalError() throws IOException {
    String algorithm = "TestAlgorithm";
    TransportConf conf = new TransportConf("Test", MapConfigProvider.EMPTY);
    CtrTransportCipher cipher = new CtrTransportCipher(conf.cryptoConf(),
      new SecretKeySpec(new byte[256], algorithm), new byte[0], new byte[0]) {

      @Override
      CryptoOutputStream createOutputStream(WritableByteChannel ch) {
        return null;
      }

      @Override
      CryptoInputStream createInputStream(ReadableByteChannel ch) throws IOException {
        CryptoInputStream mockInputStream = mock(CryptoInputStream.class);
        when(mockInputStream.read(any(byte[].class), anyInt(), anyInt()))
          .thenThrow(new InternalError());
        return mockInputStream;
      }
    };

    EmbeddedChannel channel = new EmbeddedChannel();
    cipher.addToChannel(channel);

    ByteBuf buffer = Unpooled.wrappedBuffer(new byte[] { 1, 2 });
    ByteBuf buffer2 = Unpooled.wrappedBuffer(new byte[] { 1, 2 });

    assertThrows(InternalError.class, () -> channel.writeInbound(buffer));
    assertEquals(0, buffer.refCnt());

    Throwable expected = assertThrows(Throwable.class, () -> channel.writeInbound(buffer2));
    assertEquals(expected.getClass(), IOException.class);
    assertEquals(0, buffer2.refCnt());

    // Simulate closing the connection
    assertFalse(channel.finish());
  }
}
