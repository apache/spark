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

package org.apache.spark.network.shuffle;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.StandardCopyOption;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.io.CharStreams;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.spark.network.shuffle.protocol.ExecutorShuffleInfo;
import org.apache.spark.network.shuffledb.DBBackend;
import org.apache.spark.network.util.MapConfigProvider;
import org.apache.spark.network.util.TransportConf;
import org.apache.spark.network.shuffle.ExternalShuffleBlockResolver.AppExecId;
import org.apache.spark.network.util.JavaUtils;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import static org.junit.Assert.*;

public class ExternalShuffleBlockResolverSuite {
  private static final String sortBlock0 = "Hello!";
  private static final String sortBlock1 = "World!";
  private static final String SORT_MANAGER = "org.apache.spark.shuffle.sort.SortShuffleManager";

  private static TestShuffleDataContext dataContext;

  // The state store tests use RocksDB, the default backend on the master branch, as LevelDB, the
  // default here, has no native library for every platform.
  private static final TransportConf conf = new TransportConf("shuffle", new MapConfigProvider(
    ImmutableMap.of(Constants.SHUFFLE_SERVICE_DB_BACKEND, DBBackend.ROCKSDB.name())));

  @BeforeClass
  public static void beforeAll() throws IOException {
    dataContext = new TestShuffleDataContext(2, 5);

    dataContext.create();
    // Write some sort data.
    dataContext.insertSortShuffleData(0, 0, new byte[][] {
        sortBlock0.getBytes(StandardCharsets.UTF_8),
        sortBlock1.getBytes(StandardCharsets.UTF_8)});
  }

  @AfterClass
  public static void afterAll() {
    dataContext.cleanup();
  }

  @Test
  public void testBadRequests() throws IOException {
    ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
    // Unregistered executor
    RuntimeException e = assertThrows(RuntimeException.class,
      () -> resolver.getBlockData("app0", "exec1", 1, 1, 0));
    assertTrue("Bad error message: " + e, e.getMessage().contains("not registered"));

    // Nonexistent shuffle block
    resolver.registerExecutor("app0", "exec3",
      dataContext.createExecutorInfo(SORT_MANAGER));
    assertThrows(Exception.class,
      () -> resolver.getBlockData("app0", "exec3", 1, 1, 0));
  }

  @Test
  public void testSortShuffleBlocks() throws IOException {
    ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
    resolver.registerExecutor("app0", "exec0",
      dataContext.createExecutorInfo(SORT_MANAGER));

    try (InputStream block0Stream = resolver.getBlockData(
        "app0", "exec0", 0, 0, 0).createInputStream()) {
      String block0 =
        CharStreams.toString(new InputStreamReader(block0Stream, StandardCharsets.UTF_8));
      assertEquals(sortBlock0, block0);
    }

    try (InputStream block1Stream = resolver.getBlockData(
        "app0", "exec0", 0, 0, 1).createInputStream()) {
      String block1 =
        CharStreams.toString(new InputStreamReader(block1Stream, StandardCharsets.UTF_8));
      assertEquals(sortBlock1, block1);
    }

    try (InputStream blocksStream = resolver.getContinuousBlocksData(
        "app0", "exec0", 0, 0, 0, 2).createInputStream()) {
      String blocks =
        CharStreams.toString(new InputStreamReader(blocksStream, StandardCharsets.UTF_8));
      assertEquals(sortBlock0 + sortBlock1, blocks);
    }
  }

  @Test
  public void testBlockFileResolvingOutsideLocalDirsRejected() throws IOException {
    // A registered executor's directories can be modified after registration. The resolver
    // must refuse to serve a block whose resolved path escapes the registered local dirs.
    File outsideFile = File.createTempFile("outside", ".txt");
    TestShuffleDataContext context = new TestShuffleDataContext(2, 5);
    context.create();
    try {
      context.insertSortShuffleData(1, 0, new byte[][] {
        "AAAA".getBytes(StandardCharsets.UTF_8),
        "BBBB".getBytes(StandardCharsets.UTF_8)});
      ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
      resolver.registerExecutor("app1", "exec0", context.createExecutorInfo(SORT_MANAGER));

      // Sanity check: the block is served normally before the file is replaced.
      try (InputStream in = resolver.getBlockData("app1", "exec0", 1, 0, 0)
          .createInputStream()) {
        assertEquals("AAAA",
          CharStreams.toString(new InputStreamReader(in, StandardCharsets.UTF_8)));
      }

      // Point the data file at a path outside the registered local dirs.
      File dataFile = new File(ExecutorDiskUtils.getFilePath(
        context.localDirs, context.subDirsPerLocalDir, "shuffle_1_0_0.data"));
      assertTrue(dataFile.delete());
      try {
        Files.createSymbolicLink(dataFile.toPath(), outsideFile.toPath());
      } catch (UnsupportedOperationException | IOException e) {
        // Filesystems without symlink support cannot exercise this case.
        Assume.assumeTrue("symlinks unsupported on this filesystem", false);
      }

      RuntimeException e = assertThrows(RuntimeException.class,
        () -> resolver.getBlockData("app1", "exec0", 1, 0, 0));
      assertTrue("Bad error message: " + e, e.getMessage().contains("resolves outside"));
    } finally {
      context.cleanup();
      outsideFile.delete();
    }
  }

  @Test
  public void testIndexFileResolvingOutsideLocalDirsRejected() throws IOException {
    // The index file is verified when it is loaded into the index cache.
    File outsideFile = File.createTempFile("outside", ".index");
    TestShuffleDataContext context = new TestShuffleDataContext(2, 5);
    context.create();
    try {
      context.insertSortShuffleData(1, 0, new byte[][] {
        "AAAA".getBytes(StandardCharsets.UTF_8),
        "BBBB".getBytes(StandardCharsets.UTF_8)});
      ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
      resolver.registerExecutor("app1", "exec0", context.createExecutorInfo(SORT_MANAGER));

      // Replace the index file with a link to a valid copy outside the registered local dirs.
      File indexFile = new File(ExecutorDiskUtils.getFilePath(
        context.localDirs, context.subDirsPerLocalDir, "shuffle_1_0_0.index"));
      Files.copy(indexFile.toPath(), outsideFile.toPath(),
        StandardCopyOption.REPLACE_EXISTING);
      assertTrue(indexFile.delete());
      try {
        Files.createSymbolicLink(indexFile.toPath(), outsideFile.toPath());
      } catch (UnsupportedOperationException | IOException e) {
        // Filesystems without symlink support cannot exercise this case.
        Assume.assumeTrue("symlinks unsupported on this filesystem", false);
      }

      RuntimeException e = assertThrows(RuntimeException.class,
        () -> resolver.getBlockData("app1", "exec0", 1, 0, 0));
      assertTrue("Bad error message: " + e, e.getMessage().contains("resolves outside"));
    } finally {
      context.cleanup();
      outsideFile.delete();
    }
  }

  /**
   * A fetch resolves the path of the block file, and Java 8 and 11 cache such resolutions by
   * default. A subdir that another process replaces with a link after that fetch must still be
   * refused on the next fetch.
   */
  @Test
  public void blockFileOfSubdirReplacedAfterAFetchRejected() throws Exception {
    File root = Files.createTempDirectory("ess-local").toFile();
    File outsideDir = Files.createTempDirectory("ess-outside").toFile();
    try {
      File localDir = new File(root, "blockmgr-x");
      String[] localDirs = { localDir.getPath() };
      ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
      resolver.registerExecutor("app0", "exec0",
        new ExecutorShuffleInfo(localDirs, 1, SORT_MANAGER));
      File blockFile = new File(ExecutorDiskUtils.getFilePath(localDirs, 1, "rdd_0_0"));
      assertTrue("precondition: directory created", blockFile.getParentFile().mkdirs());
      Files.write(blockFile.toPath(), "block".getBytes(StandardCharsets.UTF_8));
      try (InputStream in = resolver.getRddBlockData("app0", "exec0", 0, 0).createInputStream()) {
        assertEquals("block",
          CharStreams.toString(new InputStreamReader(in, StandardCharsets.UTF_8)));
      }

      // Replace the subdir outside the JVM: deleteRecursively uses rm -rf on Unix.
      Files.write(new File(outsideDir, blockFile.getName()).toPath(),
        "should not be served".getBytes(StandardCharsets.UTF_8));
      JavaUtils.deleteRecursively(blockFile.getParentFile());
      createSymbolicLinkOrSkip(blockFile.getParentFile(), outsideDir);

      RuntimeException e = assertThrows(RuntimeException.class,
        () -> resolver.getRddBlockData("app0", "exec0", 0, 0));
      assertTrue("Bad error message: " + e, e.getMessage().contains("resolves outside"));
    } finally {
      JavaUtils.deleteRecursively(root);
      JavaUtils.deleteRecursively(outsideDir);
    }
  }

  @Test
  public void canonicalLocalDirsEvictedOnApplicationRemoved() throws IOException {
    ExternalShuffleBlockResolver resolver =
      new ExternalShuffleBlockResolver(conf, null, Runnable::run);
    String root = new File(System.getProperty("java.io.tmpdir"), UUID.randomUUID().toString())
      .getAbsolutePath();
    String sharedDir = root + "/shared";
    int numExecutors = 100;
    for (String appId : new String[] {"app1", "app2"}) {
      for (int i = 0; i < numExecutors; i++) {
        String[] localDirs = {root + "/" + appId + "/exec" + i, sharedDir};
        resolver.registerExecutor(appId, "exec" + i,
          new ExecutorShuffleInfo(localDirs, 64, SORT_MANAGER));
      }
    }
    assertEquals(2 * numExecutors + 1, resolver.canonicalLocalDirs.size());

    // Executor removal keeps the executor registered, so its dirs stay cached.
    for (int i = 0; i < numExecutors; i++) {
      resolver.executorRemoved("exec" + i, "app1");
    }
    assertEquals(2 * numExecutors + 1, resolver.canonicalLocalDirs.size());

    // A dir still referenced by another application's executor is kept.
    resolver.applicationRemoved("app1", false);
    assertEquals(numExecutors + 1, resolver.canonicalLocalDirs.size());
    assertTrue(resolver.canonicalLocalDirs.containsKey(sharedDir));

    resolver.applicationRemoved("app2", false);
    assertTrue(resolver.canonicalLocalDirs.isEmpty());
    assertEquals(0, resolver.getRegisteredExecutorsSize());
  }

  @Test
  public void canonicalLocalDirsOfReplacedRegistrationEvictedOnApplicationRemoved()
      throws IOException {
    TransportConf noReadVerification = new TransportConf("shuffle", new MapConfigProvider(
      ImmutableMap.of(Constants.SHUFFLE_SERVICE_VERIFY_BLOCK_PATHS_AT_READ, "false")));
    String root = new File(System.getProperty("java.io.tmpdir"), UUID.randomUUID().toString())
      .getAbsolutePath();
    String sharedDir = root + "/shared";
    for (TransportConf resolverConf : new TransportConf[] { conf, noReadVerification }) {
      ExternalShuffleBlockResolver resolver =
        new ExternalShuffleBlockResolver(resolverConf, null, Runnable::run);
      resolver.registerExecutor("app0", "exec0",
        new ExecutorShuffleInfo(new String[] { root + "/first", sharedDir }, 64, SORT_MANAGER));
      resolver.registerExecutor("app1", "exec0",
        new ExecutorShuffleInfo(new String[] { sharedDir }, 64, SORT_MANAGER));
      resolver.registerExecutor("app0", "exec0",
        new ExecutorShuffleInfo(new String[] { root + "/second" }, 64, SORT_MANAGER));
      // The dirs of the replaced registration stay pinned while its application runs.
      assertEquals(ImmutableSet.of(root + "/first", root + "/second", sharedDir),
        resolver.canonicalLocalDirs.keySet());

      // They are evicted with the application's other dirs, except a dir that another
      // application's executor still references.
      resolver.applicationRemoved("app0", false);
      assertEquals(ImmutableSet.of(sharedDir), resolver.canonicalLocalDirs.keySet());

      resolver.applicationRemoved("app1", false);
      assertTrue(resolver.canonicalLocalDirs.isEmpty());
    }
  }

  @Test
  public void jsonSerializationOfExecutorRegistration() throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    AppExecId appId = new AppExecId("foo", "bar");
    String appIdJson = mapper.writeValueAsString(appId);
    AppExecId parsedAppId = mapper.readValue(appIdJson, AppExecId.class);
    assertEquals(parsedAppId, appId);

    ExecutorShuffleInfo shuffleInfo =
      new ExecutorShuffleInfo(new String[]{"/bippy", "/flippy"}, 7, SORT_MANAGER);
    String shuffleJson = mapper.writeValueAsString(shuffleInfo);
    ExecutorShuffleInfo parsedShuffleInfo =
      mapper.readValue(shuffleJson, ExecutorShuffleInfo.class);
    assertEquals(parsedShuffleInfo, shuffleInfo);

    // Intentionally keep these hard-coded strings in here, to check backwards-compatibility.
    // its not legacy yet, but keeping this here in case anybody changes it
    String legacyAppIdJson = "{\"appId\":\"foo\", \"execId\":\"bar\"}";
    assertEquals(appId, mapper.readValue(legacyAppIdJson, AppExecId.class));
    String legacyShuffleJson = "{\"localDirs\": [\"/bippy\", \"/flippy\"], " +
      "\"subDirsPerLocalDir\": 7, \"shuffleManager\": " + "\"" + SORT_MANAGER + "\"}";
    assertEquals(shuffleInfo, mapper.readValue(legacyShuffleJson, ExecutorShuffleInfo.class));
  }

  /**
   * removeBlocks only operates on plain block-id file names. A block id containing parent-directory
   * segments is skipped: it is not removed, and a file located outside the executor's local
   * directory is left untouched.
   */
  @Test
  public void removeBlocksIgnoresBlockIdWithParentDirSegments() throws IOException {
    TestShuffleDataContext context = new TestShuffleDataContext(1, 5);
    context.create();
    File outsideFile = null;
    try {
      File localDir = new File(context.localDirs[0]);
      File parentOfLocalDir = localDir.getParentFile();
      outsideFile = new File(parentOfLocalDir, "outside-" + UUID.randomUUID() + ".txt");
      Files.write(outsideFile.toPath(), "should not be deleted".getBytes(StandardCharsets.UTF_8));
      assertTrue("precondition: file was created", outsideFile.exists());

      ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
      resolver.registerExecutor("app0", "0", context.createExecutorInfo(SORT_MANAGER));

      String blockId = ".." + File.separator + ".." + File.separator + outsideFile.getName();
      int removed = resolver.removeBlocks("app0", "0", new String[] { blockId });

      assertEquals("A block id with parent-dir segments must not remove a block", 0, removed);
      assertTrue(
        "A file outside the local directory must not be removed (" +
          outsideFile.getAbsolutePath() + ")",
        outsideFile.exists());
    } finally {
      if (outsideFile != null && outsideFile.exists()) {
        assertTrue(outsideFile.delete() || !outsideFile.exists());
      }
      context.cleanup();
    }
  }

  /**
   * A block id containing a path separator is not a plain file name and is skipped, so removeBlocks
   * reports zero removed blocks.
   */
  @Test
  public void removeBlocksIgnoresBlockIdWithSeparator() throws IOException {
    TestShuffleDataContext context = new TestShuffleDataContext(1, 5);
    context.create();
    try {
      ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
      resolver.registerExecutor("app0", "0", context.createExecutorInfo(SORT_MANAGER));

      String blockId = "sub" + File.separator + "child";
      int removed = resolver.removeBlocks("app0", "0", new String[] { blockId });

      assertEquals("A block id containing a path separator must be skipped", 0, removed);
    } finally {
      context.cleanup();
    }
  }

  /**
   * In a batched call, an invalid block id does not abort the whole operation: a valid block id in
   * the same batch is still removed while the invalid one is skipped.
   */
  @Test
  public void removeBlocksContinuesAfterIgnoringInvalidBlockId() throws IOException {
    TestShuffleDataContext context = new TestShuffleDataContext(1, 5);
    context.create();
    File outsideFile = null;
    try {
      File localDir = new File(context.localDirs[0]);
      File parentOfLocalDir = localDir.getParentFile();
      outsideFile = new File(parentOfLocalDir, "outside-" + UUID.randomUUID() + ".txt");
      Files.write(outsideFile.toPath(), "should not be deleted".getBytes(StandardCharsets.UTF_8));

      // Plant a real, legitimately-named block in the localDir so the valid removal has something
      // to actually remove.
      context.insertCachedRddData(7, 0, new byte[] { 1, 2, 3 });
      String validBlockId = "rdd_7_0";
      File validFile = new File(ExecutorDiskUtils.getFilePath(
        context.localDirs, context.subDirsPerLocalDir, validBlockId));
      assertTrue("precondition: block file was created", validFile.exists());

      ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
      resolver.registerExecutor("app0", "0", context.createExecutorInfo(SORT_MANAGER));

      String invalidBlockId =
        ".." + File.separator + ".." + File.separator + outsideFile.getName();
      int removed = resolver.removeBlocks(
        "app0", "0", new String[] { invalidBlockId, validBlockId });

      assertEquals("The valid block id in the batch should still be removed", 1, removed);
      assertTrue(
        "The invalid entry must not remove a file outside the local directory",
        outsideFile.exists());
      assertFalse("The valid block file should have been removed by the batch", validFile.exists());
    } finally {
      if (outsideFile != null && outsideFile.exists()) {
        assertTrue(outsideFile.delete() || !outsideFile.exists());
      }
      context.cleanup();
    }
  }

  private static void createSymbolicLinkOrSkip(File link, File target) {
    try {
      Files.createSymbolicLink(link.toPath(), target.toPath());
    } catch (UnsupportedOperationException | IOException e) {
      // Filesystems without symlink support cannot exercise this case.
      Assume.assumeTrue("symlinks unsupported on this filesystem", false);
    }
  }

  /**
   * removeBlocks checks the resolved path of a block like a block fetch does, so a block whose
   * hashed sub-directory was replaced by a link to another directory is not removed there. The
   * rest of the batch is still removed.
   */
  @Test
  public void removeBlocksSkipsBlockResolvingOutsideLocalDirs() throws Exception {
    TestShuffleDataContext context = new TestShuffleDataContext(1, 5);
    context.create();
    File outsideDir = Files.createTempDirectory("outside").toFile();
    try {
      String blockId = "rdd_7_0";
      File subDir = new File(ExecutorDiskUtils.getFilePath(
        context.localDirs, context.subDirsPerLocalDir, blockId)).getParentFile();
      File realFile = null;
      for (int split = 1; realFile == null; split++) {
        File candidate = new File(ExecutorDiskUtils.getFilePath(
          context.localDirs, context.subDirsPerLocalDir, "rdd_7_" + split));
        if (!candidate.getParentFile().equals(subDir)) {
          realFile = candidate;
        }
      }
      Files.write(realFile.toPath(), "block".getBytes(StandardCharsets.UTF_8));
      File outsideFile = new File(outsideDir, blockId);
      Files.write(outsideFile.toPath(), "should not be deleted".getBytes(StandardCharsets.UTF_8));
      JavaUtils.deleteRecursively(subDir);
      createSymbolicLinkOrSkip(subDir, outsideDir);

      ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
      resolver.registerExecutor("app0", "0", context.createExecutorInfo(SORT_MANAGER));

      assertEquals(1,
        resolver.removeBlocks("app0", "0", new String[] { blockId, realFile.getName() }));
      assertTrue("A file outside the local directory must not be removed", outsideFile.exists());
      assertFalse("The block after the skipped one should be removed", realFile.exists());
    } finally {
      context.cleanup();
      JavaUtils.deleteRecursively(outsideDir);
    }
  }

  /**
   * Executors reloaded from the state store are validated like a registration, and the ones the
   * validator rejects are dropped. Their state store rows stay until their application is removed,
   * so a restart after the local dirs are fixed brings them back.
   */
  @Test
  public void reloadDropsExecutorsWithInvalidLocalDirs() throws Exception {
    File root = Files.createTempDirectory("ess-local-root").toFile();
    File dbDir = Files.createTempDirectory("ess-db").toFile();
    try {
      File dbFile = new File(dbDir, "registeredExecutors.rdb");
      File ownDir = new File(root, "spark-x/executor-x/blockmgr-x");
      assertTrue("precondition: directory created", ownDir.mkdirs());

      ExternalShuffleBlockResolver writer = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        writer.registerExecutor("app0", "exec0",
          new ExecutorShuffleInfo(new String[] { ownDir.getPath() }, 64, SORT_MANAGER));
        writer.registerExecutor("app0", "exec1",
          new ExecutorShuffleInfo(new String[] { root.getPath() }, 64, SORT_MANAGER));
      } finally {
        writer.close();
      }

      AppExecId kept = new AppExecId("app0", "exec0");
      AppExecId dropped = new AppExecId("app0", "exec1");
      LocalDirValidator validator = new LocalDirValidator(new String[] { root.getPath() }, false);
      ExternalShuffleBlockResolver reader =
        new ExternalShuffleBlockResolver(conf, dbFile, Runnable::run, validator);
      try {
        assertEquals(ImmutableSet.of(kept), reader.executors.keySet());
        assertEquals(ImmutableSet.of(kept, dropped),
          ExternalShuffleBlockResolver.reloadRegisteredExecutors(reader.db).keySet());
      } finally {
        reader.close();
      }

      // A restart that accepts the dir again, as after the local dirs are fixed.
      ExternalShuffleBlockResolver fixed = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        assertEquals(ImmutableSet.of(kept, dropped), fixed.executors.keySet());
      } finally {
        fixed.close();
      }

      ExternalShuffleBlockResolver removing =
        new ExternalShuffleBlockResolver(conf, dbFile, Runnable::run, validator);
      try {
        removing.applicationRemoved("app0", false);
        assertTrue(ExternalShuffleBlockResolver.reloadRegisteredExecutors(removing.db).isEmpty());
      } finally {
        removing.close();
      }
    } finally {
      JavaUtils.deleteRecursively(root);
      JavaUtils.deleteRecursively(dbDir);
    }
  }

  /**
   * A stored executor that the reload cannot even resolve is dropped as well, instead of failing
   * the shuffle service's start.
   */
  @Test
  public void reloadDropsExecutorWithUnresolvableLocalDir() throws Exception {
    File dbDir = Files.createTempDirectory("ess-db").toFile();
    try {
      File dbFile = new File(dbDir, "registeredExecutors.rdb");
      ExternalShuffleBlockResolver writer = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        // Registration stores the row before it pins the dirs, which fails on a null entry.
        assertThrows(NullPointerException.class, () -> writer.registerExecutor("app0", "exec0",
          new ExecutorShuffleInfo(new String[] { null }, 64, SORT_MANAGER)));
      } finally {
        writer.close();
      }

      ExternalShuffleBlockResolver reader = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        assertTrue(reader.executors.isEmpty());
      } finally {
        reader.close();
      }
    } finally {
      JavaUtils.deleteRecursively(dbDir);
    }
  }

  /**
   * With roots configured, a reloaded executor whose local dir cannot be canonicalized, as on a
   * disk returning I/O errors, is dropped, and its row is kept. Without roots it is kept.
   */
  @Test
  public void reloadDropsExecutorWithUnresolvableLocalDirUnderRoots() throws Exception {
    File root = Files.createTempDirectory("ess-local-root").toFile();
    File dbDir = Files.createTempDirectory("ess-db").toFile();
    try {
      File dbFile = new File(dbDir, "registeredExecutors.rdb");
      File localDir = new File(root, "a/blockmgr-x");
      assertTrue("precondition: directory created", localDir.mkdirs());

      ExternalShuffleBlockResolver writer = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        writer.registerExecutor("app0", "exec0",
          new ExecutorShuffleInfo(new String[] { localDir.getPath() }, 64, SORT_MANAGER));
      } finally {
        writer.close();
      }

      // Replace "a" with a symlink loop, outside the JVM (deleteRecursively uses rm -rf on Unix),
      // so resolving the local dir throws an IOException.
      JavaUtils.deleteRecursively(new File(root, "a"));
      File a = new File(root, "a");
      File b = new File(root, "b");
      createSymbolicLinkOrSkip(a, b);
      createSymbolicLinkOrSkip(b, a);

      AppExecId exec0 = new AppExecId("app0", "exec0");
      LocalDirValidator validator = new LocalDirValidator(new String[] { root.getPath() }, false);
      ExternalShuffleBlockResolver reader =
        new ExternalShuffleBlockResolver(conf, dbFile, Runnable::run, validator);
      try {
        assertTrue(reader.executors.isEmpty());
        assertEquals(ImmutableSet.of(exec0),
          ExternalShuffleBlockResolver.reloadRegisteredExecutors(reader.db).keySet());
      } finally {
        reader.close();
      }

      // Without configured roots a dir that cannot be resolved at reload is only logged, not
      // a reason to drop, so the executor is kept.
      ExternalShuffleBlockResolver noRoots = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        assertEquals(ImmutableSet.of(exec0), noRoots.executors.keySet());
      } finally {
        noRoots.close();
      }
    } finally {
      JavaUtils.deleteRecursively(root);
      JavaUtils.deleteRecursively(dbDir);
    }
  }

  /**
   * With app scoping, the reload checks each executor against its own application, so an executor
   * whose local dir is in another application's directory is dropped.
   */
  @Test
  public void reloadDropsExecutorsWithLocalDirsOfAnotherApplication() throws Exception {
    File root = Files.createTempDirectory("ess-nm-local").toFile();
    File dbDir = Files.createTempDirectory("ess-db").toFile();
    try {
      File dbFile = new File(dbDir, "registeredExecutors.rdb");
      File ownDir = new File(root, "usercache/u/appcache/app1/blockmgr-a");
      File otherAppDir = new File(root, "usercache/u/appcache/app2/blockmgr-b");

      ExternalShuffleBlockResolver writer = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        writer.registerExecutor("app1", "exec1",
          new ExecutorShuffleInfo(new String[] { ownDir.getPath() }, 64, SORT_MANAGER));
        writer.registerExecutor("app1", "exec2",
          new ExecutorShuffleInfo(new String[] { otherAppDir.getPath() }, 64, SORT_MANAGER));
      } finally {
        writer.close();
      }

      LocalDirValidator validator = new LocalDirValidator(new String[] { root.getPath() }, true);
      ExternalShuffleBlockResolver reader =
        new ExternalShuffleBlockResolver(conf, dbFile, Runnable::run, validator);
      try {
        assertEquals(ImmutableSet.of(new AppExecId("app1", "exec1")), reader.executors.keySet());
      } finally {
        reader.close();
      }
    } finally {
      JavaUtils.deleteRecursively(root);
      JavaUtils.deleteRecursively(dbDir);
    }
  }

  /**
   * Creates the file of {@code blockId} in {@code dir}, under the hashed sub-directory name that
   * the block has in {@code localDir}.
   */
  private static File createBlockFileIn(
      File dir, String localDir, int subDirsPerLocalDir, String blockId) throws IOException {
    File blockFile = new File(
      ExecutorDiskUtils.getFilePath(new String[] { localDir }, subDirsPerLocalDir, blockId));
    File file = new File(new File(dir, blockFile.getParentFile().getName()), blockId);
    assertTrue("precondition: directory created", file.getParentFile().mkdirs());
    Files.write(file.toPath(), "should not be deleted".getBytes(StandardCharsets.UTF_8));
    return file;
  }

  /**
   * removeBlocks checks a block against the local dir as it was at registration, also when the
   * read-time check is disabled, so a registered dir replaced by a link later is not followed.
   */
  @Test
  public void removeBlocksSkipsReplacedLocalDirWithoutReadVerification() throws Exception {
    TransportConf noReadVerification = new TransportConf("shuffle", new MapConfigProvider(
      ImmutableMap.of(Constants.SHUFFLE_SERVICE_VERIFY_BLOCK_PATHS_AT_READ, "false")));
    TestShuffleDataContext context = new TestShuffleDataContext(1, 5);
    context.create();
    File outsideDir = Files.createTempDirectory("outside").toFile();
    try {
      String blockId = "rdd_7_0";
      File outsideFile =
        createBlockFileIn(outsideDir, context.localDirs[0], context.subDirsPerLocalDir, blockId);
      ExternalShuffleBlockResolver resolver =
        new ExternalShuffleBlockResolver(noReadVerification, null);
      resolver.registerExecutor("app0", "0", context.createExecutorInfo(SORT_MANAGER));

      // Replace the registered dir itself with a link to another directory.
      File localDir = new File(context.localDirs[0]);
      JavaUtils.deleteRecursively(localDir);
      createSymbolicLinkOrSkip(localDir, outsideDir);

      assertEquals(0, resolver.removeBlocks("app0", "0", new String[] { blockId }));
      assertTrue("A file outside the local directory must not be removed", outsideFile.exists());
    } finally {
      context.cleanup();
      JavaUtils.deleteRecursively(outsideDir);
    }
  }

  /**
   * An executor reloaded from the state store gets its local dirs pinned after the validation, so a
   * registered dir replaced by a link after the restart is not followed when a block is removed.
   */
  @Test
  public void removeBlocksSkipsReplacedLocalDirOfReloadedExecutor() throws Exception {
    File root = Files.createTempDirectory("ess-local-root").toFile();
    File outsideDir = Files.createTempDirectory("outside").toFile();
    File dbDir = Files.createTempDirectory("ess-db").toFile();
    try {
      File dbFile = new File(dbDir, "registeredExecutors.rdb");
      File localDir = new File(root, "spark-x/blockmgr-x");
      assertTrue("precondition: directory created", localDir.mkdirs());
      String blockId = "rdd_7_0";
      File outsideFile = createBlockFileIn(outsideDir, localDir.getPath(), 64, blockId);

      ExternalShuffleBlockResolver writer = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        writer.registerExecutor("app0", "exec0",
          new ExecutorShuffleInfo(new String[] { localDir.getPath() }, 64, SORT_MANAGER));
      } finally {
        writer.close();
      }

      LocalDirValidator validator = new LocalDirValidator(new String[] { root.getPath() }, false);
      ExternalShuffleBlockResolver reader =
        new ExternalShuffleBlockResolver(conf, dbFile, Runnable::run, validator);
      try {
        // Replace the registered dir itself with a link to another directory after the restart.
        JavaUtils.deleteRecursively(localDir);
        createSymbolicLinkOrSkip(localDir, outsideDir);

        assertEquals(0, reader.removeBlocks("app0", "exec0", new String[] { blockId }));
        assertTrue("A file outside the local directory must not be removed", outsideFile.exists());
      } finally {
        reader.close();
      }
    } finally {
      JavaUtils.deleteRecursively(root);
      JavaUtils.deleteRecursively(outsideDir);
      JavaUtils.deleteRecursively(dbDir);
    }
  }

  /**
   * A block file that is itself a link is removed, since File.delete() removes the link and not
   * its target.
   */
  @Test
  public void removeBlocksRemovesLinkedBlockFile() throws Exception {
    TestShuffleDataContext context = new TestShuffleDataContext(1, 5);
    context.create();
    File outsideDir = Files.createTempDirectory("outside").toFile();
    try {
      String blockId = "rdd_7_0";
      File blockFile = new File(ExecutorDiskUtils.getFilePath(
        context.localDirs, context.subDirsPerLocalDir, blockId));
      File target = new File(outsideDir, "target");
      Files.write(target.toPath(), "should not be deleted".getBytes(StandardCharsets.UTF_8));
      createSymbolicLinkOrSkip(blockFile, target);
      ExternalShuffleBlockResolver resolver = new ExternalShuffleBlockResolver(conf, null);
      resolver.registerExecutor("app0", "0", context.createExecutorInfo(SORT_MANAGER));

      assertEquals(1, resolver.removeBlocks("app0", "0", new String[] { blockId }));
      assertFalse(Files.exists(blockFile.toPath(), LinkOption.NOFOLLOW_LINKS));
      assertTrue("The target of the link must not be removed", target.exists());
    } finally {
      context.cleanup();
      JavaUtils.deleteRecursively(outsideDir);
    }
  }

  /**
   * An ExternalBlockHandler built with local-dir roots passes its validator to the block resolver
   * it creates, so the resolver validates the executors it reloads.
   */
  @Test
  public void blockHandlerPassesItsValidatorToTheResolver() throws Exception {
    File root = Files.createTempDirectory("ess-local-root").toFile();
    File dbDir = Files.createTempDirectory("ess-db").toFile();
    try {
      File dbFile = new File(dbDir, "registeredExecutors.rdb");
      File ownDir = new File(root, "spark-x/executor-x/blockmgr-x");
      assertTrue("precondition: directory created", ownDir.mkdirs());
      ExternalShuffleBlockResolver writer = new ExternalShuffleBlockResolver(conf, dbFile);
      try {
        writer.registerExecutor("app0", "exec0",
          new ExecutorShuffleInfo(new String[] { ownDir.getPath() }, 64, SORT_MANAGER));
        writer.registerExecutor("app0", "exec1",
          new ExecutorShuffleInfo(new String[] { root.getPath() }, 64, SORT_MANAGER));
      } finally {
        writer.close();
      }

      ExternalBlockHandler handler =
        new ExternalBlockHandler(conf, dbFile, new String[] { root.getPath() }, false);
      try {
        assertEquals(ImmutableSet.of(new AppExecId("app0", "exec0")),
          handler.getBlockResolver().executors.keySet());
      } finally {
        handler.close();
      }
    } finally {
      JavaUtils.deleteRecursively(root);
      JavaUtils.deleteRecursively(dbDir);
    }
  }

}
