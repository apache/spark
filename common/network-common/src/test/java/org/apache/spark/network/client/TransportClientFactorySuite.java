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

package org.apache.spark.network.client;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.spark.network.TestUtils;
import org.apache.spark.network.TransportContext;
import org.apache.spark.network.server.NoOpRpcHandler;
import org.apache.spark.network.server.OneForOneStreamManager;
import org.apache.spark.network.server.RpcHandler;
import org.apache.spark.network.server.StreamManager;
import org.apache.spark.network.server.TransportServer;
import org.apache.spark.network.util.ConfigProvider;
import org.apache.spark.network.util.MapConfigProvider;
import org.apache.spark.network.util.JavaUtils;
import org.apache.spark.network.util.TransportConf;

import static org.junit.jupiter.api.Assertions.*;

public class TransportClientFactorySuite {
  protected TransportConf conf;
  protected TransportContext context;
  protected TransportServer server1;
  protected TransportServer server2;

  @BeforeEach
  public void setUp() {
    conf = new TransportConf("shuffle", MapConfigProvider.EMPTY);
    RpcHandler rpcHandler = new NoOpRpcHandler();
    context = new TransportContext(conf, rpcHandler);
    server1 = context.createServer();
    server2 = context.createServer();
  }

  @AfterEach
  public void tearDown() {
    JavaUtils.closeQuietly(server1);
    JavaUtils.closeQuietly(server2);
    JavaUtils.closeQuietly(context);
  }

  /**
   * Request a bunch of clients to a single server to test
   * we create up to maxConnections of clients.
   *
   * If concurrent is true, create multiple threads to create clients in parallel.
   */
  private void testClientReuse(int maxConnections, boolean concurrent)
    throws IOException, InterruptedException {

    Map<String, String> configMap = new HashMap<>();
    configMap.put("spark.shuffle.io.numConnectionsPerPeer", Integer.toString(maxConnections));
    TransportConf conf = new TransportConf("shuffle", new MapConfigProvider(configMap));

    RpcHandler rpcHandler = new NoOpRpcHandler();
    try (TransportContext context = new TransportContext(conf, rpcHandler)) {
      TransportClientFactory factory = context.createClientFactory();
      Set<TransportClient> clients = Collections.synchronizedSet(
              new HashSet<>());

      AtomicInteger failed = new AtomicInteger();
      Thread[] attempts = new Thread[maxConnections * 10];

      // Launch a bunch of threads to create new clients.
      for (int i = 0; i < attempts.length; i++) {
        attempts[i] = new Thread(() -> {
          try {
            TransportClient client =
                factory.createClient(TestUtils.getLocalHost(), server1.getPort());
            assertTrue(client.isActive());
            clients.add(client);
          } catch (IOException e) {
            failed.incrementAndGet();
          } catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
        });

        if (concurrent) {
          attempts[i].start();
        } else {
          attempts[i].run();
        }
      }

      // Wait until all the threads complete.
      for (Thread attempt : attempts) {
        attempt.join();
      }

      Assertions.assertEquals(0, failed.get());
      Assertions.assertTrue(clients.size() <= maxConnections);

      for (TransportClient client : clients) {
        client.close();
      }

      factory.close();
    }
  }

  @Test
  public void reuseClientsUpToConfigVariable() throws Exception {
    testClientReuse(1, false);
    testClientReuse(2, false);
    testClientReuse(3, false);
    testClientReuse(4, false);
  }

  @Test
  public void reuseClientsUpToConfigVariableConcurrent() throws Exception {
    testClientReuse(1, true);
    testClientReuse(2, true);
    testClientReuse(3, true);
    testClientReuse(4, true);
  }

  @Test
  public void returnDifferentClientsForDifferentServers() throws IOException, InterruptedException {
    TransportClientFactory factory = context.createClientFactory();
    TransportClient c1 = factory.createClient(TestUtils.getLocalHost(), server1.getPort());
    TransportClient c2 = factory.createClient(TestUtils.getLocalHost(), server2.getPort());
    assertTrue(c1.isActive());
    assertTrue(c2.isActive());
    assertNotSame(c1, c2);
    factory.close();
  }

  @Test
  public void neverReturnInactiveClients() throws IOException, InterruptedException {
    TransportClientFactory factory = context.createClientFactory();
    TransportClient c1 = factory.createClient(TestUtils.getLocalHost(), server1.getPort());
    c1.close();

    long start = System.currentTimeMillis();
    while (c1.isActive() && (System.currentTimeMillis() - start) < 3000) {
      Thread.sleep(10);
    }
    assertFalse(c1.isActive());

    TransportClient c2 = factory.createClient(TestUtils.getLocalHost(), server1.getPort());
    assertNotSame(c1, c2);
    assertTrue(c2.isActive());
    factory.close();
  }

  @Test
  public void closeBlockClientsWithFactory() throws IOException, InterruptedException {
    TransportClientFactory factory = context.createClientFactory();
    TransportClient c1 = factory.createClient(TestUtils.getLocalHost(), server1.getPort());
    TransportClient c2 = factory.createClient(TestUtils.getLocalHost(), server2.getPort());
    assertTrue(c1.isActive());
    assertTrue(c2.isActive());
    factory.close();
    assertFalse(c1.isActive());
    assertFalse(c2.isActive());
  }

  @Test
  public void closeIdleConnectionForRequestTimeOut() throws IOException, InterruptedException {
    TransportConf conf = new TransportConf("shuffle", new ConfigProvider() {

      @Override
      public String get(String name) {
        if ("spark.shuffle.io.connectionTimeout".equals(name)) {
          // We should make sure there is enough time for us to observe the channel is active
          return "1s";
        }
        String value = System.getProperty(name);
        if (value == null) {
          throw new NoSuchElementException(name);
        }
        return value;
      }

      @Override
      public Iterable<Map.Entry<String, String>> getAll() {
        throw new UnsupportedOperationException();
      }
    });
    try (TransportContext context = new TransportContext(conf, new NoOpRpcHandler(), true);
         TransportClientFactory factory = context.createClientFactory()) {
      TransportClient c1 = factory.createClient(TestUtils.getLocalHost(), server1.getPort());
      assertTrue(c1.isActive());
      long expiredTime = System.currentTimeMillis() + 10000; // 10 seconds
      while (c1.isActive() && System.currentTimeMillis() < expiredTime) {
        Thread.sleep(10);
      }
      assertFalse(c1.isActive());
    }
  }

  @Test
  public void closeFactoryBeforeCreateClient() {
    TransportClientFactory factory = context.createClientFactory();
    io.netty.channel.EventLoopGroup groupBeforeClose = factory.getWorkerGroup();
    factory.close();
    Assertions.assertThrows(IOException.class,
      () -> factory.createClient(TestUtils.getLocalHost(), server1.getPort()));
    // SPARK-58292: createClient on a closed factory fails with the terminated-executor cause, but
    // the closed factory must NOT recreate a fresh worker group (which would leak threads). The
    // group is left as-is, i.e. the shut-down one from before close().
    assertSame(groupBeforeClose, factory.getWorkerGroup());
  }

  @Test
  public void fastFailConnectionInTimeWindow() throws IOException, InterruptedException {
    TransportClientFactory factory = context.createClientFactory();
    TransportServer server = context.createServer();
    int unreachablePort = server.getPort();
    server.close();
    Thread.sleep(1000);
    Assertions.assertThrows(IOException.class,
      () -> factory.createClient(TestUtils.getLocalHost(), unreachablePort, true));
    Assertions.assertThrows(IOException.class,
      () -> factory.createClient(TestUtils.getLocalHost(), unreachablePort, true),
      "fail this connection directly");
  }

  @Test
  public void unlimitedConnectionAndCreationTimeouts() throws IOException, InterruptedException {
    Map<String, String> configMap = new HashMap<>();
    configMap.put("spark.shuffle.io.connectionTimeout", "-1");
    configMap.put("spark.shuffle.io.connectionCreationTimeout", "-1");
    TransportConf conf = new TransportConf("shuffle", new MapConfigProvider(configMap));
    RpcHandler rpcHandler = new NoOpRpcHandler();
    try (TransportContext ctx = new TransportContext(conf, rpcHandler, true);
      TransportClientFactory factory = ctx.createClientFactory()){
      TransportClient c1 = factory.createClient(TestUtils.getLocalHost(), server1.getPort());
      assertTrue(c1.isActive());
      long expiredTime = System.currentTimeMillis() + 5000;
      while (c1.isActive() && System.currentTimeMillis() < expiredTime) {
        Thread.sleep(10);
      }
      assertTrue(c1.isActive());
      // When connectionCreationTimeout is unlimited, the connection shall be able to
      // fail when the server is not reachable.
      TransportServer server = ctx.createServer();
      int unreachablePort = server.getPort();
      JavaUtils.closeQuietly(server);
      Thread.sleep(1000);
      IOException exception = Assertions.assertThrows(IOException.class,
          () -> factory.createClient(TestUtils.getLocalHost(), unreachablePort, true));
      assertNotEquals(exception.getCause(), null);
    }
  }

  @Test
  public void recreatesWorkerGroupWhenEventLoopIsDead() throws Exception {
    // SPARK-58292: a dead netty worker event loop is never replaced within a fixed-size group and
    // permanently poisons connections. Simulate it by shutting down the factory's worker group:
    // the next createClient's channel registration is rejected with "event executor terminated", so
    // createClient must swap in a fresh worker group (and rethrow so the caller can retry).
    try (TransportClientFactory factory = context.createClientFactory()) {
      io.netty.channel.EventLoopGroup deadGroup = factory.getWorkerGroup();
      deadGroup.shutdownGracefully().sync();
      assertTrue(deadGroup.isShuttingDown());

      // The connect fails because the (dead) group rejects the channel registration.
      assertThrows(IOException.class,
        () -> factory.createClient(TestUtils.getLocalHost(), server1.getPort()));

      // The worker group was replaced with a fresh, live one.
      io.netty.channel.EventLoopGroup freshGroup = factory.getWorkerGroup();
      assertNotSame(deadGroup, freshGroup);
      assertFalse(freshGroup.isShuttingDown());

      // And a subsequent connection now succeeds on the fresh group.
      TransportClient client = factory.createClient(TestUtils.getLocalHost(), server1.getPort());
      assertTrue(client.isActive());
    }
  }

  @Test
  public void doesNotRecreateWorkerGroupWhenDisabled() throws Exception {
    // With the recreation disabled, a dead worker group is NOT recreated: createClient still
    // fails, but the worker group is left unchanged.
    Map<String, String> configMap = new HashMap<>();
    configMap.put("spark.network.recreateWorkerGroupOnDeadEventLoop", "false");
    TransportConf disabledConf = new TransportConf("shuffle", new MapConfigProvider(configMap));
    try (TransportContext ctx = new TransportContext(disabledConf, new NoOpRpcHandler());
         TransportClientFactory factory = ctx.createClientFactory()) {
      io.netty.channel.EventLoopGroup deadGroup = factory.getWorkerGroup();
      deadGroup.shutdownGracefully().sync();

      assertThrows(IOException.class,
        () -> factory.createClient(TestUtils.getLocalHost(), server1.getPort()));

      assertSame(deadGroup, factory.getWorkerGroup());
    }
  }

  @Test
  public void createUnmanagedClientWithHandlerRunsBootstrapsBeforeReturning() throws Exception {
    List<String> events = Collections.synchronizedList(new ArrayList<>());
    AtomicBoolean bootstrapSawActiveChannel = new AtomicBoolean(false);
    CountDownLatch inboundHandled = new CountDownLatch(1);

    RpcHandler echoServerHandler = new RpcHandler() {
      private final StreamManager streamManager = new OneForOneStreamManager();

      @Override
      public void receive(
          TransportClient client,
          ByteBuffer message,
          RpcResponseCallback callback) {
        callback.onSuccess(ByteBuffer.allocate(0));
        client.send(ByteBuffer.wrap(new byte[] { 42 }));
      }

      @Override
      public StreamManager getStreamManager() {
        return streamManager;
      }
    };

    TransportClientBootstrap bootstrap = (client, channel) -> {
      bootstrapSawActiveChannel.set(events.contains("channelActive"));
      client.sendRpcSync(ByteBuffer.allocate(0), 5000);
      events.add("bootstrap");
    };

    RpcHandler inboundHandler = new NoOpRpcHandler() {
      @Override
      public void channelActive(TransportClient client) {
        events.add("channelActive");
      }

      @Override
      public void receive(
          TransportClient client,
          ByteBuffer message,
          RpcResponseCallback callback) {
        if (message.remaining() == 1 && message.get() == 42) {
          inboundHandled.countDown();
        }
      }
    };

    try (TransportContext serverCtx = new TransportContext(conf, echoServerHandler);
         TransportServer server = serverCtx.createServer();
         TransportContext clientCtx = new TransportContext(conf, new NoOpRpcHandler(), false, true);
         TransportClientFactory factory = clientCtx.createClientFactory(List.of(bootstrap));
         TransportClient client = factory.createUnmanagedClient(
           TestUtils.getLocalHost(), server.getPort(), inboundHandler)) {
      events.add("returned");
      assertTrue(client.isActive());
      assertTrue(bootstrapSawActiveChannel.get());
      assertEquals(List.of("channelActive", "bootstrap", "returned"), events);
      assertTrue(inboundHandled.await(5, TimeUnit.SECONDS));
    }
  }
}
