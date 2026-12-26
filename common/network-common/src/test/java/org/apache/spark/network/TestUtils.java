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

package org.apache.spark.network;

import java.net.InetAddress;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.FileRegion;
import io.netty.channel.embedded.EmbeddedChannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import org.apache.spark.network.buffer.NettyManagedBuffer;
import org.apache.spark.network.protocol.OneWayMessage;

public class TestUtils {
  public static String getLocalHost() {
    try {
      return (System.getenv().containsKey("SPARK_LOCAL_IP"))?
        System.getenv("SPARK_LOCAL_IP"):
          InetAddress.getLocalHost().getHostAddress();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  public static void assertSingleEncryptedOneWayWrite(EmbeddedChannel channel) {
    ByteBuf payload = Unpooled.compositeBuffer().addComponents(true,
      Unpooled.copyShort(1), Unpooled.copyShort(2));
    try {
      channel.writeOutbound(new OneWayMessage(new NettyManagedBuffer(payload)));
      assertEquals(1, channel.outboundMessages().size());
      assertInstanceOf(FileRegion.class, channel.outboundMessages().element());
    } finally {
      channel.finishAndReleaseAll();
    }
    assertEquals(0, payload.refCnt());
  }
}
