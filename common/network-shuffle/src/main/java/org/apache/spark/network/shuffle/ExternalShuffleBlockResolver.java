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

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.cache.Weigher;

import org.apache.spark.internal.SparkLogger;
import org.apache.spark.internal.SparkLoggerFactory;
import org.apache.spark.internal.LogKeys;
import org.apache.spark.internal.MDC;
import org.apache.spark.network.buffer.FileSegmentManagedBuffer;
import org.apache.spark.network.buffer.ManagedBuffer;
import org.apache.spark.network.shuffle.checksum.Cause;
import org.apache.spark.network.shuffle.checksum.ShuffleChecksumHelper;
import org.apache.spark.network.shuffle.protocol.ExecutorShuffleInfo;
import org.apache.spark.network.shuffledb.DB;
import org.apache.spark.network.shuffledb.DBBackend;
import org.apache.spark.network.shuffledb.DBIterator;
import org.apache.spark.network.shuffledb.StoreVersion;
import org.apache.spark.network.util.DBProvider;
import org.apache.spark.network.util.JavaUtils;
import org.apache.spark.network.util.NettyUtils;
import org.apache.spark.network.util.TransportConf;
import org.apache.spark.util.Pair;

/**
 * Manages converting shuffle BlockIds into physical segments of local files, from a process outside
 * of Executors. Each Executor must register its own configuration about where it stores its files
 * (local dirs) and how (shuffle manager). The logic for retrieval of individual files is replicated
 * from Spark's IndexShuffleBlockResolver.
 */
public class ExternalShuffleBlockResolver {
  private static final SparkLogger logger =
    SparkLoggerFactory.getLogger(ExternalShuffleBlockResolver.class);

  private static final ObjectMapper mapper = new ObjectMapper();

  /**
   * This a common prefix to the key for each app registration we stick in RocksDB, so they
   * are easy to find, since RocksDB lets you search based on prefix.
   */
  private static final String APP_KEY_PREFIX = "AppExecShuffleInfo";
  private static final StoreVersion CURRENT_VERSION = new StoreVersion(1, 0);

  // Map containing all registered executors' metadata.
  @VisibleForTesting
  final ConcurrentMap<AppExecId, ExecutorShuffleInfo> executors;

  /**
   *  Caches index file information so that we can avoid open/close the index files
   *  for each block fetch.
   */
  private final LoadingCache<String, ShuffleIndexInformation> shuffleIndexCache;

  // Single-threaded Java executor used to perform expensive recursive directory deletion.
  private final Executor directoryCleaner;

  private final TransportConf conf;

  private final boolean rddFetchEnabled;

  private final boolean verifyBlockPathsAtRead;

  // Validates the local dirs of reloaded executors.
  private final LocalDirValidator localDirValidator;

  // Canonical forms of registered executor local dirs, cached because they are checked on
  // every block open and before every block removal. Keyed by the raw registered path string.
  // Only registration and reload add entries, so a block check never pins a dir again after
  // applicationRemoved() evicted it. Entries are evicted when the last registered executor
  // referencing the dir is removed in applicationRemoved(), or registers again with other dirs.
  @VisibleForTesting
  final ConcurrentMap<String, Path> canonicalLocalDirs = new ConcurrentHashMap<>();

  // Reloaded executors that the validator rejected. They are not served, but their state store
  // rows stay until their application is removed, so a restart after the local dirs are fixed
  // brings them back.
  private final Set<AppExecId> droppedReloadedExecutors = ConcurrentHashMap.newKeySet();

  @VisibleForTesting
  final File registeredExecutorFile;
  @VisibleForTesting
  final DB db;

  public ExternalShuffleBlockResolver(TransportConf conf, File registeredExecutorFile)
      throws IOException {
    this(conf, registeredExecutorFile, LocalDirValidator.ACCEPT_ALL);
  }

  ExternalShuffleBlockResolver(
      TransportConf conf,
      File registeredExecutorFile,
      LocalDirValidator localDirValidator) throws IOException {
    this(conf, registeredExecutorFile, Executors.newSingleThreadExecutor(
        // Add `spark` prefix because it will run in NM in Yarn mode.
        NettyUtils.createThreadFactory("spark-shuffle-directory-cleaner")), localDirValidator);
  }

  // Allows tests to have more control over when directories are cleaned up.
  @VisibleForTesting
  ExternalShuffleBlockResolver(
      TransportConf conf,
      File registeredExecutorFile,
      Executor directoryCleaner) throws IOException {
    this(conf, registeredExecutorFile, directoryCleaner, LocalDirValidator.ACCEPT_ALL);
  }

  @VisibleForTesting
  ExternalShuffleBlockResolver(
      TransportConf conf,
      File registeredExecutorFile,
      Executor directoryCleaner,
      LocalDirValidator localDirValidator) throws IOException {
    this.conf = conf;
    this.localDirValidator = localDirValidator;
    this.rddFetchEnabled =
      Boolean.parseBoolean(conf.get(Constants.SHUFFLE_SERVICE_FETCH_RDD_ENABLED, "false"));
    this.verifyBlockPathsAtRead =
      Boolean.parseBoolean(conf.get(Constants.SHUFFLE_SERVICE_VERIFY_BLOCK_PATHS_AT_READ, "true"));
    this.registeredExecutorFile = registeredExecutorFile;
    String indexCacheSize = conf.get("spark.shuffle.service.index.cache.size", "100m");
    CacheLoader<String, ShuffleIndexInformation> indexCacheLoader =
        new CacheLoader<String, ShuffleIndexInformation>() {
          @Override
          public ShuffleIndexInformation load(String filePath) throws IOException {
            return new ShuffleIndexInformation(filePath);
          }
        };
    shuffleIndexCache = CacheBuilder.newBuilder()
      .maximumWeight(JavaUtils.byteStringAsBytes(indexCacheSize))
      .weigher((Weigher<String, ShuffleIndexInformation>)
        (filePath, indexInfo) -> indexInfo.getRetainedMemorySize())
      .build(indexCacheLoader);
    String dbBackendName =
      conf.get(Constants.SHUFFLE_SERVICE_DB_BACKEND, DBBackend.ROCKSDB.name());
    DBBackend dbBackend = DBBackend.byName(dbBackendName);
    db = DBProvider.initDB(dbBackend, this.registeredExecutorFile, CURRENT_VERSION, mapper);
    if (db != null) {
      logger.info("Use {} as the implementation of {}",
        MDC.of(LogKeys.SHUFFLE_DB_BACKEND_NAME, dbBackend),
        MDC.of(LogKeys.SHUFFLE_DB_BACKEND_KEY, Constants.SHUFFLE_SERVICE_DB_BACKEND));
      executors = reloadRegisteredExecutors(db);
      validateReloadedExecutors();
    } else {
      executors = new ConcurrentHashMap<>();
    }
    this.directoryCleaner = directoryCleaner;
  }

  public int getRegisteredExecutorsSize() {
    return executors.size();
  }

  /**
   * Validates the reloaded executors like a registration. Their state store entries can predate
   * the check at registration, or were checked against other local-dir roots. An executor whose
   * local dirs the validator rejects, or cannot resolve when roots are configured, is dropped, so
   * it is neither served nor cleaned up. Its state store row is kept until its application is
   * removed. For the others, the canonical form of their local dirs is pinned, as at registration.
   */
  private void validateReloadedExecutors() {
    Iterator<Map.Entry<AppExecId, ExecutorShuffleInfo>> it = executors.entrySet().iterator();
    while (it.hasNext()) {
      Map.Entry<AppExecId, ExecutorShuffleInfo> entry = it.next();
      AppExecId fullId = entry.getKey();
      try {
        Map<String, Path> pinned =
          localDirValidator.validate(entry.getValue().localDirs, fullId.appId);
        pinCanonicalLocalDirs(entry.getValue().localDirs, pinned);
      } catch (RuntimeException e) {
        logger.warn("Dropping reloaded executor {} with invalid local dirs: {}",
          MDC.of(LogKeys.APP_EXECUTOR_ID, fullId), MDC.of(LogKeys.ERROR, e.toString()));
        it.remove();
        droppedReloadedExecutors.add(fullId);
      }
    }
  }

  /** Registers a new Executor with all the configuration we need to find its shuffle files. */
  public void registerExecutor(
      String appId,
      String execId,
      ExecutorShuffleInfo executorInfo) {
    registerExecutor(appId, execId, executorInfo, Collections.emptyMap());
  }

  /**
   * Same, but pins the canonical form the caller's validation already computed for the local dirs,
   * so the pinned form is the one that was checked. A dir not in {@code pinnedDirs} is resolved
   * here, as when no roots are configured.
   */
  void registerExecutor(
      String appId,
      String execId,
      ExecutorShuffleInfo executorInfo,
      Map<String, Path> pinnedDirs) {
    AppExecId fullId = new AppExecId(appId, execId);
    logger.info("Registered executor {} with {}",
      MDC.of(LogKeys.APP_EXECUTOR_ID, fullId),
      MDC.of(LogKeys.EXECUTOR_SHUFFLE_INFO, executorInfo));
    try {
      if (db != null && AppsWithRecoveryDisabled.isRecoveryEnabledForApp(appId)) {
        byte[] key = dbAppExecKey(fullId);
        byte[] value = mapper.writeValueAsString(executorInfo).getBytes(StandardCharsets.UTF_8);
        db.put(key, value);
      }
    } catch (Exception e) {
      logger.error("Error saving registered executors", e);
    }
    ExecutorShuffleInfo previous = executors.put(fullId, executorInfo);
    pinCanonicalLocalDirs(executorInfo.localDirs, pinnedDirs);
    // A registration that replaces an earlier one drops the pins only the earlier one needed.
    if (previous != null && previous.localDirs != null) {
      evictCanonicalLocalDirs(new HashSet<>(Arrays.asList(previous.localDirs)));
    }
  }

  /**
   * Pins the canonical form of an executor's local dirs while they are known to be validated, so
   * a later change to a registered dir itself is still detected when a block is read or removed.
   * It pins them whatever verifyBlockPathsAtRead says, because removing a block always checks its
   * path.
   */
  private void pinCanonicalLocalDirs(String[] localDirs, Map<String, Path> pinnedDirs) {
    if (localDirs == null) {
      return;
    }
    for (String localDir : localDirs) {
      Path pinned = pinnedDirs.get(localDir);
      if (pinned != null) {
        canonicalLocalDirs.put(localDir, pinned);
        continue;
      }
      try {
        canonicalLocalDirs.put(localDir, new File(localDir).getCanonicalFile().toPath());
      } catch (IOException e) {
        logger.warn("Failed to resolve local dir {}; will resolve it at each use", e,
          MDC.of(LogKeys.PATH, localDir));
      }
    }
  }

  /**
   * Obtains a FileSegmentManagedBuffer from a single block (shuffleId, mapId, reduceId).
   */
  public ManagedBuffer getBlockData(
      String appId,
      String execId,
      int shuffleId,
      long mapId,
      int reduceId) {
    return getContinuousBlocksData(appId, execId, shuffleId, mapId, reduceId, reduceId + 1);
  }

  /**
   * Obtains a FileSegmentManagedBuffer from (shuffleId, mapId, [startReduceId, endReduceId)).
   * We make assumptions about how the hash and sort based shuffles store their data.
   */
  public ManagedBuffer getContinuousBlocksData(
      String appId,
      String execId,
      int shuffleId,
      long mapId,
      int startReduceId,
      int endReduceId) {
    ExecutorShuffleInfo executor = executors.get(new AppExecId(appId, execId));
    if (executor == null) {
      throw new RuntimeException(
        String.format("Executor is not registered (appId=%s, execId=%s)", appId, execId));
    }
    return getSortBasedShuffleBlockData(executor, shuffleId, mapId, startReduceId, endReduceId);
  }

  public ManagedBuffer getRddBlockData(
      String appId,
      String execId,
      int rddId,
      int splitIndex) {
    ExecutorShuffleInfo executor = executors.get(new AppExecId(appId, execId));
    if (executor == null) {
      throw new RuntimeException(
        String.format("Executor is not registered (appId=%s, execId=%s)", appId, execId));
    }
    return getDiskPersistedRddBlockData(executor, rddId, splitIndex);
  }
  /**
   * Removes our metadata of all executors registered for the given application, and optionally
   * also deletes the local directories associated with the executors of that application in a
   * separate thread.
   *
   * It is not valid to call registerExecutor() for an executor with this appId after invoking
   * this method.
   */
  public void applicationRemoved(String appId, boolean cleanupLocalDirs) {
    logger.info("Application {} removed, cleanupLocalDirs = {}",
      MDC.of(LogKeys.APP_ID, appId),
      MDC.of(LogKeys.CLEANUP_LOCAL_DIRS, cleanupLocalDirs));
    Set<String> removedLocalDirs = new HashSet<>();
    Iterator<Map.Entry<AppExecId, ExecutorShuffleInfo>> it = executors.entrySet().iterator();
    while (it.hasNext()) {
      Map.Entry<AppExecId, ExecutorShuffleInfo> entry = it.next();
      AppExecId fullId = entry.getKey();
      final ExecutorShuffleInfo executor = entry.getValue();

      // Only touch executors associated with the appId that was removed.
      if (appId.equals(fullId.appId)) {
        it.remove();
        if (executor.localDirs != null) {
          removedLocalDirs.addAll(Arrays.asList(executor.localDirs));
        }
        if (db != null && AppsWithRecoveryDisabled.isRecoveryEnabledForApp(fullId.appId)) {
          try {
            db.delete(dbAppExecKey(fullId));
          } catch (IOException e) {
            logger.error("Error deleting {} from executor state db", e,
              MDC.of(LogKeys.APP_ID, appId));
          }
        }

        if (cleanupLocalDirs) {
          logger.info("Cleaning up executor {}'s {} local dirs",
            MDC.of(LogKeys.APP_EXECUTOR_ID, fullId),
            MDC.of(LogKeys.NUM_LOCAL_DIRS, executor.localDirs.length));

          // Execute the actual deletion in a different thread, as it may take some time.
          directoryCleaner.execute(() -> deleteExecutorDirs(executor.localDirs));
        }
      }
    }
    droppedReloadedExecutors.removeIf(fullId -> {
      if (!appId.equals(fullId.appId)) {
        return false;
      }
      try {
        db.delete(dbAppExecKey(fullId));
      } catch (Exception e) {
        logger.error("Error deleting {} from executor state db", e,
          MDC.of(LogKeys.APP_EXECUTOR_ID, fullId));
      }
      return true;
    });
    evictCanonicalLocalDirs(removedLocalDirs);
  }

  /**
   * Drops the cached canonical forms of the given local dirs, except those still referenced by
   * a registered executor. Without this, the cache would grow with every application served.
   */
  private void evictCanonicalLocalDirs(Set<String> localDirs) {
    if (localDirs.isEmpty() || canonicalLocalDirs.isEmpty()) {
      return;
    }
    for (ExecutorShuffleInfo executor : executors.values()) {
      if (executor.localDirs != null) {
        for (String localDir : executor.localDirs) {
          localDirs.remove(localDir);
        }
      }
    }
    canonicalLocalDirs.keySet().removeAll(localDirs);
  }

  /**
   * Removes all the files which cannot be served by the external shuffle service (non-shuffle and
   * non-RDD files) in any local directories associated with the finished executor.
   */
  public void executorRemoved(String executorId, String appId) {
    logger.info("Clean up non-shuffle and non-RDD files associated with the finished executor {}",
      MDC.of(LogKeys.EXECUTOR_ID, executorId));
    AppExecId fullId = new AppExecId(appId, executorId);
    final ExecutorShuffleInfo executor = executors.get(fullId);
    if (executor == null) {
      // Executor not registered, skip clean up of the local directories.
      logger.info("Executor is not registered (appId={}, execId={})",
        MDC.of(LogKeys.APP_ID, appId),
        MDC.of(LogKeys.EXECUTOR_ID, executorId));
    } else {
      logger.info("Cleaning up non-shuffle and non-RDD files in executor {}'s {} local dirs",
        MDC.of(LogKeys.APP_EXECUTOR_ID, fullId),
        MDC.of(LogKeys.NUM_LOCAL_DIRS, executor.localDirs.length));

      // Execute the actual deletion in a different thread, as it may take some time.
      directoryCleaner.execute(() -> deleteNonShuffleServiceServedFiles(executor.localDirs));
    }
  }

  /**
   * Synchronously deletes each directory one at a time.
   * Should be executed in its own thread, as this may take a long time.
   */
  private void deleteExecutorDirs(String[] dirs) {
    for (String localDir : dirs) {
      try {
        JavaUtils.deleteRecursively(new File(localDir));
        logger.debug("Successfully cleaned up directory: {}", localDir);
      } catch (Exception e) {
        logger.error("Failed to delete directory: {}", e,
          MDC.of(LogKeys.PATH, localDir));
      }
    }
  }

  /**
   * Synchronously deletes files not served by shuffle service in each directory recursively.
   * Should be executed in its own thread, as this may take a long time.
   */
  private void deleteNonShuffleServiceServedFiles(String[] dirs) {
    FilenameFilter filter = (dir, name) -> {
      // Don't delete shuffle data, shuffle index files or cached RDD files.
      return !name.endsWith(".index") && !name.endsWith(".data")
        && (!rddFetchEnabled || !name.startsWith("rdd_"));
    };

    for (String localDir : dirs) {
      try {
        JavaUtils.deleteRecursively(new File(localDir), filter);
        logger.debug("Successfully cleaned up files not served by shuffle service in directory: {}",
          localDir);
      } catch (Exception e) {
        logger.error("Failed to delete files not served by shuffle service in directory: {}", e,
          MDC.of(LogKeys.PATH, localDir));
      }
    }
  }

  /**
   * Same as {@link #getContainedFile}, but skips the path check when
   * {@code spark.shuffle.service.verifyBlockPathsAtRead} is disabled.
   */
  private File getVerifiedFile(ExecutorShuffleInfo executor, String filename) {
    if (!verifyBlockPathsAtRead) {
      return new File(
        ExecutorDiskUtils.getFilePath(executor.localDirs, executor.subDirsPerLocalDir, filename));
    }
    return getContainedFile(executor, filename);
  }

  /**
   * Returns a File for {@code filename} under the executor's registered local dirs, and fails if
   * its fully resolved path is not contained in one of those directories. The local dirs
   * themselves are validated when the executor registers, but their contents can change
   * afterwards, so the resolved path is re-checked here against the canonical form of the
   * registered dirs.
   */
  private File getContainedFile(ExecutorShuffleInfo executor, String filename) {
    String path =
      ExecutorDiskUtils.getFilePath(executor.localDirs, executor.subDirsPerLocalDir, filename);
    File file = new File(path);
    try {
      if (isContained(executor, file)) {
        return file;
      }
    } catch (IOException e) {
      throw new RuntimeException("Failed to resolve block file: " + path, e);
    }
    throw new RuntimeException("Block file " + path
      + " resolves outside the executor's registered local directories");
  }

  /**
   * Whether {@code file} resolves to a path under one of the executor's local dirs, compared with
   * the canonical form pinned at registration or reload. A dir with no pin is not resolved again
   * here, so a block under it is treated as outside. A registered dir always has a pin, unless it
   * was evicted or could not be resolved, so this only fails closed on such a dir.
   */
  private boolean isContained(ExecutorShuffleInfo executor, File file) throws IOException {
    Path canonicalFile = file.getCanonicalFile().toPath();
    for (String localDir : executor.localDirs) {
      Path canonicalDir = canonicalLocalDirs.get(localDir);
      if (canonicalDir != null && canonicalFile.startsWith(canonicalDir)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Sort-based shuffle data uses an index called "shuffle_ShuffleId_MapId_0.index" into a data file
   * called "shuffle_ShuffleId_MapId_0.data". This logic is from IndexShuffleBlockResolver,
   * and the block id format is from ShuffleDataBlockId and ShuffleIndexBlockId.
   */
  private ManagedBuffer getSortBasedShuffleBlockData(
    ExecutorShuffleInfo executor, int shuffleId, long mapId, int startReduceId, int endReduceId) {
    String indexFileName = "shuffle_" + shuffleId + "_" + mapId + "_0.index";
    String indexFilePath = ExecutorDiskUtils.getFilePath(
      executor.localDirs, executor.subDirsPerLocalDir, indexFileName);

    try {
      // The index file is only read when it is loaded into the cache, so verify its path only
      // on a cache miss. The data file is opened on every fetch and is verified every time.
      ShuffleIndexInformation shuffleIndexInformation =
        shuffleIndexCache.getIfPresent(indexFilePath);
      if (shuffleIndexInformation == null) {
        getVerifiedFile(executor, indexFileName);
        shuffleIndexInformation = shuffleIndexCache.get(indexFilePath);
      }
      ShuffleIndexRecord shuffleIndexRecord = shuffleIndexInformation.getIndex(
        startReduceId, endReduceId);
      return new FileSegmentManagedBuffer(
        conf,
        getVerifiedFile(executor, "shuffle_" + shuffleId + "_" + mapId + "_0.data"),
        shuffleIndexRecord.offset(),
        shuffleIndexRecord.length());
    } catch (ExecutionException e) {
      throw new RuntimeException("Failed to open file: " + indexFilePath, e);
    }
  }

  public ManagedBuffer getDiskPersistedRddBlockData(
      ExecutorShuffleInfo executor, int rddId, int splitIndex) {
    File file = getVerifiedFile(executor, "rdd_" + rddId + "_" + splitIndex);
    long fileLength = file.length();
    ManagedBuffer res = null;
    if (file.exists()) {
      res = new FileSegmentManagedBuffer(conf, file, 0, fileLength);
    }
    return res;
  }

  void close() {
    if (db != null) {
      try {
        db.close();
      } catch (IOException e) {
        logger.error("Exception closing RocksDB with registered executors", e);
      }
    }
  }

  public int removeBlocks(String appId, String execId, String[] blockIds) {
    ExecutorShuffleInfo executor = executors.get(new AppExecId(appId, execId));
    if (executor == null) {
      throw new RuntimeException(
        String.format("Executor is not registered (appId=%s, execId=%s)", appId, execId));
    }
    int numRemovedBlocks = 0;
    for (String blockId : blockIds) {
      try {
        validateBlockId(blockId);
      } catch (IllegalArgumentException e) {
        logger.warn("Skipping block with invalid id: {}",
          MDC.of(LogKeys.BLOCK_ID, blockId));
        continue;
      }
      File file = new File(
        ExecutorDiskUtils.getFilePath(executor.localDirs, executor.subDirsPerLocalDir, blockId));
      // The parent dir is checked right before the delete, whatever verifyBlockPathsAtRead says.
      // Checking the parent is enough, since File.delete() removes a link in the last path
      // component, not its target. It is checked per block, not cached for the batch, so a dir
      // swapped after an earlier block's check is still checked for a later block. A swap between
      // this block's own check and delete is a narrow race that a path check cannot close.
      boolean contained;
      try {
        contained = isContained(executor, file.getParentFile());
      } catch (IOException e) {
        logger.warn("Skipping block whose path could not be verified: {} ({})",
          MDC.of(LogKeys.BLOCK_ID, blockId), MDC.of(LogKeys.ERROR, e.getMessage()));
        continue;
      }
      if (!contained) {
        logger.warn("Skipping block that resolves outside the executor's local directories: {}",
          MDC.of(LogKeys.BLOCK_ID, blockId));
        continue;
      }
      if (file.delete()) {
        numRemovedBlocks++;
      } else {
        logger.warn("Failed to delete block: {}",
          MDC.of(LogKeys.PATH, file.getAbsolutePath()));
      }
    }
    return numRemovedBlocks;
  }

  public Map<String, String[]> getLocalDirs(String appId, Set<String> execIds) {
    return execIds.stream()
      .map(exec -> {
        ExecutorShuffleInfo info = executors.get(new AppExecId(appId, exec));
        if (info == null) {
          throw new RuntimeException(
            String.format("Executor is not registered (appId=%s, execId=%s)", appId, exec));
        }
        return Pair.of(exec, info.localDirs);
      })
      .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
  }

  /**
   * Diagnose the possible cause of the shuffle data corruption by verifying the shuffle checksums
   */
  public Cause diagnoseShuffleBlockCorruption(
      String appId,
      String execId,
      int shuffleId,
      long mapId,
      int reduceId,
      long checksumByReader,
      String algorithm) {
    ExecutorShuffleInfo executor = executors.get(new AppExecId(appId, execId));
    // This should be in sync with IndexShuffleBlockResolver.getChecksumFile
    String fileName = "shuffle_" + shuffleId + "_" + mapId + "_0.checksum." + algorithm;
    File checksumFile = getVerifiedFile(executor, fileName);
    ManagedBuffer data = getBlockData(appId, execId, shuffleId, mapId, reduceId);
    return ShuffleChecksumHelper.diagnoseCorruption(
      algorithm, checksumFile, reduceId, data, checksumByReader);
  }

  /**
   * Validates that a blockId is a plain file name before it is used to build a file path under
   * {@code <localDir>/<subDirHex>/}. Legitimate Spark block ids contain only ASCII alphanumerics,
   * underscores, dots and dashes (see {@code BlockId} in core), so a well-formed blockId never
   * contains a path separator and is never {@code "."} or {@code ".."}. Such values are rejected.
   */
  @VisibleForTesting
  static void validateBlockId(String blockId) {
    if (blockId == null || blockId.isEmpty()) {
      throw new IllegalArgumentException("blockId must not be null or empty");
    }
    if (blockId.indexOf('/') >= 0 || blockId.indexOf('\\') >= 0 || blockId.indexOf('\0') >= 0) {
      throw new IllegalArgumentException(
        "blockId must not contain a path separator or NUL: " + blockId);
    }
    if (blockId.equals("..") || blockId.equals(".")) {
      throw new IllegalArgumentException("blockId must not be \".\" or \"..\": " + blockId);
    }
  }

  /** Simply encodes an executor's full ID, which is appId + execId. */
  public static class AppExecId {
    public final String appId;
    public final String execId;

    @JsonCreator
    public AppExecId(@JsonProperty("appId") String appId, @JsonProperty("execId") String execId) {
      this.appId = appId;
      this.execId = execId;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (o == null || getClass() != o.getClass()) return false;

      AppExecId appExecId = (AppExecId) o;
      return Objects.equals(appId, appExecId.appId) && Objects.equals(execId, appExecId.execId);
    }

    @Override
    public int hashCode() {
      return Objects.hash(appId, execId);
    }

    @Override
    public String toString() {
      return "ExternalShuffleBlockResolver[appId=" + appId + ",execId=" + execId + "]";
    }
  }

  private static byte[] dbAppExecKey(AppExecId appExecId) throws IOException {
    // we stick a common prefix on all the keys so we can find them in the DB
    String appExecJson = mapper.writeValueAsString(appExecId);
    String key = (APP_KEY_PREFIX + ";" + appExecJson);
    return key.getBytes(StandardCharsets.UTF_8);
  }

  private static AppExecId parseDbAppExecKey(String s) throws IOException {
    if (!s.startsWith(APP_KEY_PREFIX)) {
      throw new IllegalArgumentException("expected a string starting with " + APP_KEY_PREFIX);
    }
    String json = s.substring(APP_KEY_PREFIX.length() + 1);
    AppExecId parsed = mapper.readValue(json, AppExecId.class);
    return parsed;
  }

  @VisibleForTesting
  static ConcurrentMap<AppExecId, ExecutorShuffleInfo> reloadRegisteredExecutors(DB db)
      throws IOException {
    ConcurrentMap<AppExecId, ExecutorShuffleInfo> registeredExecutors = new ConcurrentHashMap<>();
    if (db != null) {
      try (DBIterator itr = db.iterator()) {
        itr.seek(APP_KEY_PREFIX.getBytes(StandardCharsets.UTF_8));
        while (itr.hasNext()) {
          Map.Entry<byte[], byte[]> e = itr.next();
          String key = new String(e.getKey(), StandardCharsets.UTF_8);
          if (!key.startsWith(APP_KEY_PREFIX)) {
            break;
          }
          AppExecId id = parseDbAppExecKey(key);
          logger.info("Reloading registered executors: {}",
            MDC.of(LogKeys.APP_EXECUTOR_ID, id));
          ExecutorShuffleInfo shuffleInfo =
            mapper.readValue(e.getValue(), ExecutorShuffleInfo.class);
          registeredExecutors.put(id, shuffleInfo);
        }
      }
    }
    return registeredExecutors;
  }
}
