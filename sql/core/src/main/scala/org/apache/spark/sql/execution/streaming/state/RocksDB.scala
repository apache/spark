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

package org.apache.spark.sql.execution.streaming.state

import java.io.File
import java.util.{Arrays, Locale}
import java.util.Set
import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}

import scala.collection.{mutable, Map}
import scala.jdk.CollectionConverters.{ConcurrentMapHasAsScala, ListHasAsScala}
import scala.util.Try
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.json4s.{Formats, NoTypeHints}
import org.json4s.jackson.Serialization
import org.rocksdb.{RocksDB => NativeRocksDB, _}
import org.rocksdb.CompressionType._
import org.rocksdb.TickerType._

import org.apache.spark.TaskContext
import org.apache.spark.internal.{LogEntry, Logging, LogKeys}
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.streaming.checkpointing.ChecksumCheckpointFileManager
import org.apache.spark.unsafe.Platform
import org.apache.spark.util.{NextIterator, Utils}

// RocksDB operations that could acquire/release the instance lock
sealed abstract class RocksDBOpType(name: String) {
  override def toString: String = name
}
case object LoadStore extends RocksDBOpType("load_store")
case object RollbackStore extends RocksDBOpType("rollback_store")
case object CloseStore extends RocksDBOpType("close_store")
case object ReportStoreMetrics extends RocksDBOpType("report_store_metrics")
case object StoreTaskCompletionListener extends RocksDBOpType("store_task_completion_listener")

/**
 * Class representing a RocksDB instance that checkpoints version of data to DFS.
 * After a set of updates, a new version can be committed by calling `commit()`.
 * Any past version can be loaded by calling `load(version)`.
 *
 * @note This class is not thread-safe, so use it only from one thread.
 * @see [[RocksDBFileManager]] to see how the files are laid out in local disk and DFS.
 * @param conf         Configuration for RocksDB
 * @param stateStoreId StateStoreId for the state store
 * @param localRootDir Root directory in local disk that is used to working and checkpointing dirs
 * @param hadoopConf   Hadoop configuration for talking to the remote file system
 * @param eventForwarder The RocksDBEventForwarder object for reporting events to the coordinator
 */
class RocksDB(
    dfsRootDir: String,
    val conf: RocksDBConf,
    val localRootDir: File = Utils.createTempDir(),
    hadoopConf: Configuration = new Configuration,
    loggingId: String = "",
    useColumnFamilies: Boolean = false,
    enableStateStoreCheckpointIds: Boolean = false,
    partitionId: Int = 0,
    eventForwarder: Option[RocksDBEventForwarder] = None,
    uniqueId: Option[String] = None) extends Logging {

  import RocksDB._

  @volatile private var lastSnapshotVersion = 0L

  RocksDBLoader.loadLibrary()

  // Java wrapper objects linking to native RocksDB objects
  private val readOptions = new ReadOptions()  // used for gets
  // disable WAL since we flush explicitly on commit
  private val writeOptions = new WriteOptions().setDisableWAL(true)
  private val flushOptions = new FlushOptions().setWaitForFlush(true)  // wait for flush to complete

  private val bloomFilter = new BloomFilter()
  private val tableFormatConfig = new BlockBasedTableConfig()

  private val (writeBufferManager, lruCache) = RocksDBMemoryManager
    .getOrCreateRocksDBMemoryManagerAndCache(conf)

  tableFormatConfig.setBlockSize(conf.blockSizeKB * 1024)
  tableFormatConfig.setBlockCache(lruCache)
  tableFormatConfig.setFilterPolicy(bloomFilter)
  tableFormatConfig.setFormatVersion(conf.formatVersion)

  if (conf.boundedMemoryUsage) {
    tableFormatConfig.setCacheIndexAndFilterBlocks(true)
    tableFormatConfig.setCacheIndexAndFilterBlocksWithHighPriority(true)
    tableFormatConfig.setPinL0FilterAndIndexBlocksInCache(true)
  }

  private[state] val rocksDbOptions = new Options() // options to open the RocksDB

  rocksDbOptions.setCreateIfMissing(true)

  // Set RocksDB options around MemTable memory usage. By default, we let RocksDB
  // use its internal default values for these settings.
  if (conf.writeBufferSizeMB > 0L) {
    rocksDbOptions.setWriteBufferSize(conf.writeBufferSizeMB * 1024 * 1024)
  }

  if (conf.maxWriteBufferNumber > 0L) {
    rocksDbOptions.setMaxWriteBufferNumber(conf.maxWriteBufferNumber)
  }

  rocksDbOptions.setCompressionType(getCompressionType(conf.compression))

  rocksDbOptions.setTableFormatConfig(tableFormatConfig)
  rocksDbOptions.setMaxOpenFiles(conf.maxOpenFiles)
  rocksDbOptions.setAllowFAllocate(conf.allowFAllocate)
  rocksDbOptions.setAvoidFlushDuringShutdown(true)
  // Set merge operator based on version for backward compatibility
  // Version 1: comma delimiter ",", Version 2: empty string ""
  // NOTE: RocksDB does not document about the behavior of an empty string delimiter,
  // only the PR description explains this - https://github.com/facebook/rocksdb/pull/8536
  val mergeDelimiter = conf.mergeOperatorVersion match {
    case 1 => ","
    case 2 => ""
    case v => throw new IllegalArgumentException(
      s"Invalid merge operator version: $v. Supported versions are 1 and 2")
  }
  rocksDbOptions.setMergeOperator(new StringAppendOperator(mergeDelimiter))

  // Store delimiter size for use in encode/decode operations
  private[state] val delimiterSize = mergeDelimiter.length

  if (conf.boundedMemoryUsage) {
    rocksDbOptions.setWriteBufferManager(writeBufferManager)
  }

  private val dbLogger = createLogger() // for forwarding RocksDB native logs to log4j
  private val nativeStats = new Statistics()
  rocksDbOptions.setStatistics(nativeStats)

  private val workingDir = createTempDir("workingDir")

  // To avoid blocking, we need 2 threads per fm caller (one for main file, one for checksum file).
  // Since this fm is used by both query task and maintenance thread, the recommended default is
  // 2 * 2 = 4 threads. A value of 0 disables the thread pool (sequential execution).
  protected val fileChecksumThreadPoolSize: Option[Int] = {
    val size = conf.fileChecksumThreadPoolSize
    if (size < ChecksumCheckpointFileManager.DEFAULT_THREAD_POOL_SIZE) {
      logWarning(log"fileChecksumThreadPoolSize for the state store file checksum thread pool " +
        log"is set to ${MDC(LogKeys.THREAD_POOL_SIZE, size)}, which is below the recommended " +
        log"default of ${MDC(LogKeys.DEFAULT_VALUE,
          ChecksumCheckpointFileManager.DEFAULT_THREAD_POOL_SIZE)}. " +
        log"This may have performance impact.")
    }
    Some(size)
  }

  protected def createFileManager(
      dfsRootDir: String,
      localTempDir: File,
      hadoopConf: Configuration,
      codecName: String,
      loggingId: String,
      storeConf: StateStoreConf): RocksDBFileManager = {
    new RocksDBFileManager(
      dfsRootDir,
      localTempDir,
      hadoopConf,
      codecName,
      loggingId = loggingId,
      storeConf,
      fileChecksumEnabled = conf.fileChecksumEnabled,
      fileChecksumThreadPoolSize = fileChecksumThreadPoolSize
    )
  }

  private[spark] val fileManager = createFileManager(
    dfsRootDir,
    createTempDir("fileManager"),
    hadoopConf,
    conf.compressionCodec,
    loggingId = loggingId,
    storeConf = conf.stateStoreConf
  )

  private val byteArrayPair = new ByteArrayPair()
  // The open prefix and range scans of each task, which one completion listener per task closes.
  // A scan leaves its task's set when it is closed. Every task that opens a scan on this instance,
  // even a single one, stays a key until it completes, so its listener is registered once. Keyed
  // by `TaskContext.get()` at scan open, which in a barrier task is the `BarrierTaskContext`, not
  // the `TaskContextImpl` that completion listeners receive. Scans opened on a thread without a
  // task are not tracked. Guarded by itself.
  private val scanIterators = mutable.HashMap.empty[TaskContext, mutable.Set[ScanIterator]]
  // The pooled iterator of each task and column family, for scans that may reuse one. Guarded by
  // scanIterators.
  private val pooledScanIterators =
    mutable.HashMap.empty[(TaskContext, String), PooledScanIterator]
  private val commitLatencyMs = new mutable.HashMap[String, Long]()

  private val loadMetrics = new mutable.HashMap[String, Long]()

  @volatile private var db: NativeRocksDB = _
  @volatile private var changelogWriter: Option[StateStoreChangelogWriter] = None
  @volatile private var enableChangelogCheckpointing: Boolean = conf.enableChangelogCheckpointing
  @volatile protected var loadedVersion: Long = -1L   // -1 = nothing valid is loaded

  // Can be updated by whichever thread uploaded a snapshot, which could be either task,
  // maintenance, or both. -1 represents no version has ever been uploaded.
  protected val lastUploadedSnapshotVersion: AtomicLong = new AtomicLong(-1L)

  // variables to manage checkpoint ID. Once a checkpointing finishes, it needs to return
  // `lastCommittedStateStoreCkptId` as the committed checkpointID, as well as
  // `lastCommitBasedStateStoreCkptId` as the checkpontID of the previous version that is based on.
  // `loadedStateStoreCkptId` is the checkpointID for the current live DB. After the batch finishes
  // and checkpoint finishes, it will turn into `lastCommitBasedStateStoreCkptId`.
  // `sessionStateStoreCkptId` store an ID to be used for future checkpoints. It will be used as
  // `lastCommittedStateStoreCkptId` after the checkpoint is committed. It will be reused until
  // we have to use a new one. We have to update `sessionStateStoreCkptId` if we reload a previous
  // batch version, as we would have to use a new checkpointID for re-committing a version.
  // The reusing is to help debugging but is not required for the algorithm to work.
  protected var lastCommitBasedStateStoreCkptId: Option[String] = None
  protected var lastCommittedStateStoreCkptId: Option[String] = None
  protected var loadedStateStoreCkptId: Option[String] = None
  protected var sessionStateStoreCkptId: Option[String] = None
  protected[sql] val lineageManager: RocksDBLineageManager = new RocksDBLineageManager

  // Memory tracking fields for unmanaged memory monitoring
  // This allows the UnifiedMemoryManager to track RocksDB memory usage without
  // directly accessing RocksDB from the polling thread, avoiding segmentation faults

  // Timestamp of the last memory usage update in milliseconds.
  // Used to enforce the update interval and prevent excessive memory queries.
  private val lastMemoryUpdateTime = new AtomicLong(0L)

  // Minimum interval between memory usage updates in milliseconds.
  // This prevents performance impact from querying RocksDB memory too frequently.
  private val memoryUpdateIntervalMs = conf.memoryUpdateIntervalMs

  // Generate a unique ID if not provided to ensure proper memory tracking
  private val instanceUniqueId = uniqueId.getOrElse(UUID.randomUUID().toString)

  // Register with RocksDBMemoryManager
  // Initial registration with zero memory usage
  RocksDBMemoryManager.updateMemoryUsage(instanceUniqueId, 0L, conf.boundedMemoryUsage)

  @volatile private var numKeysOnLoadedVersion = 0L
  @volatile private var numKeysOnWritingVersion = 0L

  @volatile private var numInternalKeysOnLoadedVersion = 0L
  @volatile private var numInternalKeysOnWritingVersion = 0L

  // Was snapshot auto repair performed when loading the current version
  @volatile private var performedSnapshotAutoRepair = false

  // Was state loaded from DFS during the current load operation
  @volatile private var loadedFromDfs = false

  @volatile private var fileManagerMetrics = RocksDBFileManagerMetrics.EMPTY_METRICS

  // SPARK-46249 - Keep track of recorded metrics per version which can be used for querying later
  // Updates and access to recordedMetrics are protected by the DB instance lock
  @volatile private var recordedMetrics: Option[RocksDBMetrics] = None

  private val colFamilyNameToInfoMap = new ConcurrentHashMap[String, ColumnFamilyInfo]()

  private val colFamilyIdToNameMap = new ConcurrentHashMap[Short, String]()

  private val maxColumnFamilyId: AtomicInteger = new AtomicInteger(-1)

  private val shouldForceSnapshot: AtomicBoolean = new AtomicBoolean(false)

  // Integrity verifier that is only used when clients read from the db e.g. db.get()
  private val readVerifier: Option[KeyValueIntegrityVerifier] = KeyValueIntegrityVerifier.create(
    loggingId,
    conf.rowChecksumEnabled,
    conf.rowChecksumReadVerificationRatio)

  private def getColumnFamilyInfo(cfName: String): ColumnFamilyInfo = {
    colFamilyNameToInfoMap.get(cfName)
  }

  private def getColumnFamilyNameForId(cfId: Short): String = {
    colFamilyIdToNameMap.get(cfId)
  }

  private def addToColFamilyMaps(cfName: String, cfId: Short, isInternal: Boolean): Unit = {
    colFamilyNameToInfoMap.putIfAbsent(cfName, ColumnFamilyInfo(cfId, isInternal))
    colFamilyIdToNameMap.putIfAbsent(cfId, cfName)
  }

  private def removeFromColFamilyMaps(cfName: String): Unit = {
    val colFamilyInfo = colFamilyNameToInfoMap.get(cfName)
    if (colFamilyInfo != null) {
      colFamilyNameToInfoMap.remove(cfName)
      colFamilyIdToNameMap.remove(colFamilyInfo.cfId)
    }
  }

  private def clearColFamilyMaps(): Unit = {
    colFamilyNameToInfoMap.clear()
    colFamilyIdToNameMap.clear()
  }

  /**
   * Check if the column family exists with given name and create one if it doesn't. Users can
   * create external column families storing user facing data as well as internal column families
   * such as secondary indexes. Metrics for both of these types are tracked separately.
   *
   * @param colFamilyName - column family name
   * @param isInternal - whether the column family is for internal use or not
   * @param readOnly - when true (read-only callers), do not force a snapshot for a newly created
   *                   family; read stores never commit, so registering a family carries no write
   *                   intent.
   * @return - virtual column family id
   */
  def createColFamilyIfAbsent(
      colFamilyName: String,
      isInternal: Boolean,
      readOnly: Boolean = false): Short = {
    if (!checkColFamilyExists(colFamilyName)) {
      val newColumnFamilyId = maxColumnFamilyId.incrementAndGet().toShort
      addToColFamilyMaps(colFamilyName, newColumnFamilyId, isInternal)
      if (!readOnly) shouldForceSnapshot.set(true)
      newColumnFamilyId
    } else {
      colFamilyNameToInfoMap.get(colFamilyName).cfId
    }
  }

  /**
   * Remove RocksDB column family, if exists
   * @return columnFamilyId if it exists, else None
   */
  def removeColFamilyIfExists(colFamilyName: String): Boolean = {
    if (checkColFamilyExists(colFamilyName)) {
      shouldForceSnapshot.set(true)
      iterator(colFamilyName).foreach { kv =>
        remove(kv.key, colFamilyName)
      }
      removeFromColFamilyMaps(colFamilyName)
      true
    } else {
      false
    }
  }

  /**
   * Function to check if the column family exists in the state store instance.
   *
   * @param colFamilyName - name of the column family
   * @return - true if the column family exists, false otherwise
   */
  def checkColFamilyExists(colFamilyName: String): Boolean = {
    colFamilyNameToInfoMap.containsKey(colFamilyName)
  }

  // This method sets the internal column family metadata to
  // the default values it should be set to on load
  private def setInitialCFInfo(): Unit = {
    clearColFamilyMaps()
    shouldForceSnapshot.set(false)
    maxColumnFamilyId.set(0)
  }

  def getColFamilyCount(isInternal: Boolean): Long = {
    colFamilyNameToInfoMap.asScala.values.toSeq.count(_.isInternal == isInternal)
  }

  /**
   * Returns all column family names currently registered in RocksDB.
   * This includes column families loaded from checkpoint metadata.
   */
  def allColumnFamilyNames: scala.collection.immutable.Set[String] = {
    colFamilyNameToInfoMap.asScala.keySet.toSet
  }

  private val rocksDBFileMapping: RocksDBFileMapping = new RocksDBFileMapping()

  // We send snapshots that needs to be uploaded by the maintenance thread to this queue
  private val snapshotsToUploadQueue = new ConcurrentLinkedQueue[RocksDBSnapshot]()

  /**
   * Read the lineage from the changelog files. It first get the changelog reader
   * of the correct changelog version and then read the lineage information from the file.
   * The changelog file is named as version_stateStoreCkptId.changelog
   * @param version version of the changelog file, used to load changelog file.
   * @param stateStoreCkptId uniqueId of the changelog file, used to load changelog file.
   * @return the lineage stored in the changelog file
   */
  private def getLineageFromChangelogFile(
      version: Long,
      stateStoreCkptId: Option[String]): Array[LineageItem] = {
    var changelogReader: StateStoreChangelogReader = null
    var currLineage: Array[LineageItem] = Array.empty
    try {
      changelogReader = fileManager.getChangelogReader(version, stateStoreCkptId)
      currLineage = changelogReader.lineage
      logInfo(log"Loading lineage: " +
        log"${MDC(LogKeys.LINEAGE, lineageManager)} from " +
        log"changelog version: ${MDC(LogKeys.VERSION_NUM, version)} " +
        log"uniqueId: ${MDC(LogKeys.UUID, stateStoreCkptId.getOrElse(""))}.")
    } finally {
      if (changelogReader != null) {
        changelogReader.closeIfNeeded()
      }
    }
    currLineage
  }

  /**
   * Construct the full lineage from startVersion to endVersion (inclusive) by
   * walking backwards using lineage information embedded in changelog files.
   */
  def getFullLineage(
      startVersion: Long,
      endVersion: Long,
      endVersionStateStoreCkptId: Option[String]): Array[LineageItem] = {
    assert(startVersion <= endVersion,
      s"startVersion $startVersion should be less than or equal to endVersion $endVersion")
    assert(endVersionStateStoreCkptId.isDefined,
      "endVersionStateStoreCkptId should be defined")

    // A buffer to collect the lineage information, the entries should be decreasing in version
    val buf = mutable.ArrayBuffer[LineageItem]()
    buf.append(LineageItem(endVersion, endVersionStateStoreCkptId.get))

    while (buf.last.version > startVersion) {
      val prevSmallestVersion = buf.last.version
      val lineage = getLineageFromChangelogFile(buf.last.version, Some(buf.last.checkpointUniqueId))
      // lineage array is sorted in increasing order, we need to make it decreasing
      val lineageSortedDecreasing = lineage.filter(_.version >= startVersion).sortBy(-_.version)
      // append to the buffer in reverse order, so the buffer is always decreasing in version
      buf.appendAll(lineageSortedDecreasing)

      // to prevent infinite loop if we make no progress, throw an exception
      if (buf.last.version == prevSmallestVersion) {
        throw QueryExecutionErrors.invalidCheckpointLineage(printLineageItems(buf.reverse.toArray),
          s"Cannot find version smaller than ${buf.last.version} in lineage.")
      }
    }

    // we return the lineage in increasing order
    val ret = buf.reverse.toArray

    // Sanity checks
    if (ret.head.version != startVersion) {
      throw QueryExecutionErrors.invalidCheckpointLineage(printLineageItems(ret),
        s"Lineage does not start with startVersion: $startVersion.")
    }
    if (ret.last.version != endVersion) {
      throw QueryExecutionErrors.invalidCheckpointLineage(printLineageItems(ret),
        s"Lineage does not end with endVersion: $endVersion.")
    }
    // Verify that the lineage versions are increasing by one
    // We do this by checking that each entry is one version higher than the previous one
    val increasingByOne = ret.sliding(2).forall {
      case Array(prev, next) => prev.version + 1 == next.version
      case _ => true
    }
    if (!increasingByOne) {
      throw QueryExecutionErrors.invalidCheckpointLineage(printLineageItems(ret),
        "Lineage versions are not increasing by one.")
    }

    ret
  }

  /**
   * Load the given version of data in a native RocksDB instance.
   * Note that this will copy all the necessary file from DFS to local disk as needed,
   * and possibly restart the native RocksDB instance.
   */
  private def loadWithCheckpointId(
      version: Long,
      stateStoreCkptId: Option[String],
      readOnly: Boolean = false,
      loadEmpty: Boolean = false): RocksDB = {
    // An array contains lineage information from [snapShotVersion, version]
    // (inclusive in both ends)
    var currVersionLineage: Array[LineageItem] = lineageManager.getLineageForCurrVersion()
    try {
      if (loadEmpty) {
        // Handle empty store loading separately for clarity
        require(stateStoreCkptId.isEmpty,
          "stateStoreCkptId should be empty when loadEmpty is true")
        closeDB(ignoreException = false)
        loadEmptyStore(version)
        lineageManager.clear()
        // After loading empty store, set the key counts and metrics
        numKeysOnLoadedVersion = numKeysOnWritingVersion
        numInternalKeysOnLoadedVersion = numInternalKeysOnWritingVersion
        fileManagerMetrics = fileManager.latestLoadCheckpointMetrics
      } else if (loadedVersion != version || loadedStateStoreCkptId.isEmpty ||
        stateStoreCkptId.get != loadedStateStoreCkptId.get) {
        // Handle normal checkpoint loading
        closeDB(ignoreException = false)

        if (version == 0) {
          // Version 0 is the empty initial state — load directly without
          // DFS listing or auto-repair overhead.
          assert(stateStoreCkptId.isEmpty,
            "stateStoreCkptId should be empty when version is zero")
          currVersionLineage = Array.empty
          val metadata = fileManager.loadCheckpointFromDfs(0,
            workingDir, rocksDBFileMapping, None)
          loadedVersion = 0
          lastSnapshotVersion = 0
          fileManager.setMaxSeenVersion(0)
          openLocalRocksDB(metadata)
          reportSnapshotUploadToCoordinator(0)
        } else {
          // Build initial lineage. If the exact snapshot file exists on DFS, use a
          // sparse lineage (just the target version) as an optimization to skip reading
          // the changelog header. If auto-repair is needed later,
          // getEligibleSnapshotsForRepair() will enrich this via getFullLineage().
          if (fileManager.existsSnapshotFile(version, stateStoreCkptId)) {
            currVersionLineage = Array(LineageItem(version, stateStoreCkptId.get))
          } else {
            currVersionLineage = getLineageFromChangelogFile(version, stateStoreCkptId) :+
              LineageItem(version, stateStoreCkptId.get)
            currVersionLineage = currVersionLineage.sortBy(_.version)
          }
          // Delegate to AutoSnapshotLoader which handles both the happy path
          // and auto-repair fallback to older snapshots. Sets loadedVersion to
          // the actually loaded snapshot version as a side effect.
          currVersionLineage =
            loadSnapshotWithCheckpointId(version, stateStoreCkptId, currVersionLineage)

          // Replay changelogs from the loaded snapshot version to the target version.
          if (loadedVersion != version) {
            val versionsAndUniqueIds = currVersionLineage.collect {
              case i if i.version > loadedVersion && i.version <= version =>
                (i.version, Option(i.checkpointUniqueId))
            }
            replayChangelog(versionsAndUniqueIds)
            loadedVersion = version
          }
        }
        loadedFromDfs = version > 0
        lineageManager.resetLineage(currVersionLineage)
        // After changelog replay the numKeysOnWritingVersion will be updated to
        // the correct number of keys in the loaded version.
        numKeysOnLoadedVersion = numKeysOnWritingVersion
        numInternalKeysOnLoadedVersion = numInternalKeysOnWritingVersion
        fileManagerMetrics = fileManager.latestLoadCheckpointMetrics
      }

      lastCommitBasedStateStoreCkptId = None
      loadedStateStoreCkptId = stateStoreCkptId
      sessionStateStoreCkptId = Some(java.util.UUID.randomUUID.toString)
      lastCommittedStateStoreCkptId = None

      if (conf.resetStatsOnLoad) {
        nativeStats.reset
      }
      if (loadEmpty) {
        logInfo(log"Loaded empty store at version ${MDC(LogKeys.VERSION_NUM, version)} " +
          log"with empty uniqueId")
      } else {
        val lineageStart = currVersionLineage.headOption.map { item =>
          log" starting at ${MDC(LogKeys.MIN_VERSION_NUM, item.version)}"
        }.getOrElse(log"")
        logInfo(log"Loaded ${MDC(LogKeys.VERSION_NUM, version)} " +
          log"with uniqueId ${MDC(LogKeys.UUID, stateStoreCkptId)}, lineage of " +
          log"${MDC(LogKeys.COUNT, currVersionLineage.length)} versions" + lineageStart)
      }
    } catch {
      case t: Throwable =>
        loadedVersion = -1  // invalidate loaded data
        lastCommitBasedStateStoreCkptId = None
        lastCommittedStateStoreCkptId = None
        loadedStateStoreCkptId = None
        sessionStateStoreCkptId = None
        lineageManager.clear()
        throw t
    }
    // Checking conf.enableChangelogCheckpointing instead of enableChangelogCheckpointing.
    // enableChangelogCheckpointing is set to false when loadEmpty is true, but we still want
    // to abort previous used changelogWriter if there is any
    if (conf.enableChangelogCheckpointing && !readOnly) {
      // Make sure we don't leak resource.
      changelogWriter.foreach(_.abort())
      if (loadEmpty) {
        // We don't want to write changelog file when loadEmpty is true
        changelogWriter = None
      } else {
        // Initialize the changelog writer with lineage info
        // The lineage stored in changelog files should normally start with
        // the version of a snapshot, except for the first few versions.
        // Because they are solely loaded from changelog file.
        // (e.g. with default minDeltasForSnapshot, there is only 1_uuid1.changelog, no 1_uuid1.zip)
        // It should end with exactly one version before the change log's version.
        changelogWriter = Some(fileManager.getChangeLogWriter(
          version + 1,
          useColumnFamilies,
          sessionStateStoreCkptId,
          Some(currVersionLineage)))
      }
    }
    this
  }

  private def loadEmptyStore(version: Long): Unit = {
    // Use version 0 logic to create empty directory with no SST files
    val metadata = fileManager.loadCheckpointFromDfs(0, workingDir, rocksDBFileMapping, None)
    loadedVersion = version
    fileManager.setMaxSeenVersion(version)
    openLocalRocksDB(metadata)
  }

  private def loadWithoutCheckpointId(
      version: Long,
      readOnly: Boolean = false,
      loadEmpty: Boolean = false): RocksDB = {

    try {
      // For loadEmpty, always proceed; otherwise, only if version changed
      if (loadEmpty || loadedVersion != version) {
        closeDB(ignoreException = false)

        if (loadEmpty) {
          loadEmptyStore(version)
        } else {
          // load the latest snapshot
          loadSnapshotWithoutCheckpointId(version)
          // version 0 is the empty initial state; loadCheckpointFromDfs skips DFS for it
          loadedFromDfs = version > 0

          if (loadedVersion != version) {
            val versionsAndUniqueIds: Array[(Long, Option[String])] =
              (loadedVersion + 1 to version).map((_, None)).toArray
            replayChangelog(versionsAndUniqueIds)
            loadedVersion = version
          }
        }
        // After changelog replay the numKeysOnWritingVersion will be updated to
        // the correct number of keys in the loaded version.
        numKeysOnLoadedVersion = numKeysOnWritingVersion
        numInternalKeysOnLoadedVersion = numInternalKeysOnWritingVersion
        fileManagerMetrics = fileManager.latestLoadCheckpointMetrics
      }
      if (conf.resetStatsOnLoad) {
        nativeStats.reset
      }
      if (loadEmpty) {
        logInfo(log"Loaded empty store at version ${MDC(LogKeys.VERSION_NUM, version)}")
      } else {
        logInfo(log"Loaded ${MDC(LogKeys.VERSION_NUM, version)}")
      }
    } catch {
      case t: Throwable =>
        loadedVersion = -1  // invalidate loaded data
        throw t
    }
    // Checking conf.enableChangelogCheckpointing instead of enableChangelogCheckpointing.
    // enableChangelogCheckpointing is set to false when loadEmpty is true, but we still want
    // to abort previous used changelogWriter if there is any
    if (conf.enableChangelogCheckpointing && !readOnly) {
      // Make sure we don't leak resource.
      changelogWriter.foreach(_.abort())
      if (loadEmpty) {
        changelogWriter = None
      } else {
        changelogWriter = Some(fileManager.getChangeLogWriter(version + 1, useColumnFamilies))
      }
    }
    this
  }

  /**
   * Whether auto snapshot repair is allowed. Repair is only allowed when
   * changelog checkpointing is enabled, since repair relies on replaying
   * changelogs to rebuild state from an older snapshot.
   */
  private def allowAutoSnapshotRepair: Boolean = {
    if (enableChangelogCheckpointing) {
      conf.stateStoreConf.autoSnapshotRepairEnabled
    } else {
      false
    }
  }

  private def loadSnapshotWithoutCheckpointId(versionToLoad: Long): Long = {
    val snapshotLoader = new AutoSnapshotLoader(
      allowAutoSnapshotRepair,
      conf.stateStoreConf.autoSnapshotRepairNumFailuresBeforeActivating,
      conf.stateStoreConf.autoSnapshotRepairMaxChangeFileReplay,
      loggingId) {
      override protected def beforeLoad(): Unit = closeDB(ignoreException = false)

      override protected def loadSnapshotFromCheckpoint(
          snapshotVersion: Long, uniqueId: Option[String]): Unit = {
        val remoteMetaData = fileManager.loadCheckpointFromDfs(snapshotVersion,
          workingDir, rocksDBFileMapping)

        loadedVersion = snapshotVersion
        // Initialize maxVersion upon successful load from DFS
        fileManager.setMaxSeenVersion(snapshotVersion)

        openLocalRocksDB(remoteMetaData)

        // By setting this to the snapshot version we successfully loaded,
        // if auto snapshot repair is enabled, and we end up skipping the latest snapshot
        // and used an older one, we will create a new snapshot at commit time
        // if the loaded one is old enough.
        lastSnapshotVersion = snapshotVersion
        // Report this snapshot version to the coordinator
        reportSnapshotUploadToCoordinator(snapshotVersion)
      }

      override protected def onLoadSnapshotFromCheckpointFailure(): Unit = {
        loadedVersion = -1  // invalidate loaded data
      }

      override protected def getEligibleSnapshots(
          version: Long): Seq[(Long, Option[String])] = {
        fileManager.getEligibleSnapshotsForVersion(version).map((_, None))
      }
    }

    val (version, autoRepairCompleted) = snapshotLoader.loadSnapshot(versionToLoad)
    performedSnapshotAutoRepair = autoRepairCompleted
    version
  }

  /**
   * V2-aware snapshot loading with auto-repair support.
   * Uses lineage to discover eligible snapshots and falls back to older ones if corrupt.
   * Loads only the snapshot; changelog replay to reach versionToLoad is the caller's
   * responsibility.
   *
   * Sets [[performedSnapshotAutoRepair]] as a side effect if auto-repair was used,
   * and sets [[loadedVersion]] to the actually loaded snapshot version.
   *
   * @param versionToLoad The target version to load
   * @param stateStoreCkptId The checkpoint ID for the target version (for lineage enrichment)
   * @param initialLineage The lineage for the target version (may be enriched by
   *                       getAdditionalEligibleSnapshots during auto-repair)
   * @return The lineage array to assign to currVersionLineage. During auto-repair,
   *         this may contain more entries than the initial sparse lineage. With
   *         truncateLineageOnLoad, it has no versions before the loaded snapshot.
   */
  private def loadSnapshotWithCheckpointId(
      versionToLoad: Long,
      stateStoreCkptId: Option[String],
      initialLineage: Array[LineageItem]): Array[LineageItem] = {
    // Local var (intentionally named differently from the class field currVersionLineage)
    // so that getAdditionalEligibleSnapshots can enrich the lineage and
    // getEligibleSnapshots (re-called after enrichment) sees the updated lineage.
    var workingLineage = initialLineage

    val snapshotLoader = new AutoSnapshotLoader(
      allowAutoSnapshotRepair,
      conf.stateStoreConf.autoSnapshotRepairNumFailuresBeforeActivating,
      conf.stateStoreConf.autoSnapshotRepairMaxChangeFileReplay,
      loggingId) {
      override protected def beforeLoad(): Unit = closeDB(ignoreException = false)

      override protected def loadSnapshotFromCheckpoint(
          snapshotVersion: Long, uniqueId: Option[String]): Unit = {
        // Validate that the working lineage covers all versions needed to replay
        // from this snapshot to versionToLoad. If not, throw so AutoSnapshotLoader
        // treats this as a snapshot load failure and tries the next snapshot.
        // This guards against falling back to a snapshot (e.g., version 0) when
        // the lineage was not enriched (e.g., getFullLineage failed).
        if (snapshotVersion != versionToLoad) {
          val neededVersions = ((snapshotVersion + 1) to versionToLoad).toSet
          val availableVersions = workingLineage.collect {
            case i if i.version > snapshotVersion && i.version <= versionToLoad => i.version
          }.toSet
          if (availableVersions != neededVersions) {
            throw new IllegalStateException(
              s"Cannot replay changelogs from snapshot $snapshotVersion to $versionToLoad: " +
              s"lineage is incomplete, missing versions " +
              s"${(neededVersions diff availableVersions).toSeq.sorted.mkString(",")}")
          }
        }

        val remoteMetaData = fileManager.loadCheckpointFromDfs(snapshotVersion,
          workingDir, rocksDBFileMapping, uniqueId)

        loadedVersion = snapshotVersion
        fileManager.setMaxSeenVersion(versionToLoad)
        openLocalRocksDB(remoteMetaData)
        lastSnapshotVersion = snapshotVersion
        reportSnapshotUploadToCoordinator(snapshotVersion)
      }

      override protected def onLoadSnapshotFromCheckpointFailure(): Unit = {
        loadedVersion = -1
      }

      override protected def getEligibleSnapshots(
          version: Long): Seq[(Long, Option[String])] = {
        fileManager.getSnapshotVersionsAndUniqueIdsFromLineage(workingLineage)
          .map { case (ver, id) => (ver, Option(id)) }
      }

      override protected def getAdditionalEligibleSnapshots(
          version: Long): Seq[(Long, Option[String])] = {
        // Build lineage back to (versionToLoad - maxChangeFileReplay) so that
        // auto-repair can discover older snapshots in the lineage. We don't walk
        // all the way to version 1 since snapshots beyond maxChangeFileReplay
        // would be filtered out anyway.
        if (stateStoreCkptId.isDefined) {
          try {
            val startVer = math.max(1L,
              versionToLoad - conf.stateStoreConf.autoSnapshotRepairMaxChangeFileReplay)
            workingLineage = getFullLineage(startVer, versionToLoad, stateStoreCkptId)
          } catch {
            case NonFatal(e) =>
              logWarning(log"Failed to enrich lineage via getFullLineage during " +
                log"auto-repair for version ${MDC(LogKeys.VERSION_NUM, versionToLoad)}. " +
                log"Falling back to existing lineage; repair options may be limited.", e)
          }
        }
        // Re-discover eligible snapshots from the (potentially enriched) lineage
        getEligibleSnapshots(version)
      }
    }

    val (loadedSnapshotVersion, autoRepairCompleted) = snapshotLoader.loadSnapshot(versionToLoad)
    performedSnapshotAutoRepair = autoRepairCompleted
    if (conf.truncateLineageOnLoad) {
      // The snapshot upload path truncates the lineage only in memory, so after a restart the
      // lineage read from the changelog can still start before the loaded snapshot, and every
      // new changelog would carry those versions until this instance uploads a snapshot.
      workingLineage.filter(_.version >= loadedSnapshotVersion)
    } else {
      workingLineage
    }
  }

  /**
   * Function to check if col family is internal or not based on information recorded in
   * checkpoint metadata.
   * @param cfName - column family name
   * @param metadata - checkpoint metadata
   * @return - type of column family (internal or otherwise)
   */
  private def isInternalColFamily(
      cfName: String,
      metadata: RocksDBCheckpointMetadata): Boolean = {
    if (metadata.columnFamilyTypeMap.isEmpty) {
      false
    } else {
      metadata.columnFamilyTypeMap.get.get(cfName) match {
        case Some(cfType) =>
          cfType
        case None =>
          false
      }
    }
  }

  /**
   * Initialize key metrics based on the metadata loaded from DFS and open local RocksDB.
   */
  private def openLocalRocksDB(metadata: RocksDBCheckpointMetadata): Unit = {
    setInitialCFInfo()
    metadata.columnFamilyMapping.foreach { mapping =>
      mapping.foreach { case (colFamilyName, cfId) =>
        addToColFamilyMaps(colFamilyName, cfId, isInternalColFamily(colFamilyName, metadata))
      }
    }

    metadata.maxColumnFamilyId.foreach { maxId =>
      maxColumnFamilyId.set(maxId)
    }

    openDB()
    // Call this after opening the DB to ensure that forcing snapshot is not triggered
    // unnecessarily.
    if (useColumnFamilies) {
      createColFamilyIfAbsent(StateStore.DEFAULT_COL_FAMILY_NAME, isInternal = false)
    }

    val (numKeys, numInternalKeys) = {
      if (!conf.trackTotalNumberOfRows) {
        // we don't track the total number of rows - discard the number being track
        (-1L, -1L)
      } else if (metadata.numKeys < 0) {
        // we track the total number of rows, but the snapshot doesn't have tracking number
        // need to count keys now
        countKeys()
      } else {
        (metadata.numKeys, metadata.numInternalKeys)
      }
    }
    numKeysOnWritingVersion = numKeys
    numInternalKeysOnWritingVersion = numInternalKeys
  }

  def load(
      version: Long,
      stateStoreCkptId: Option[String] = None,
      readOnly: Boolean = false,
      loadEmpty: Boolean = false): RocksDB = {
    val startTime = System.currentTimeMillis()

    assert(version >= 0)
    recordedMetrics = None
    performedSnapshotAutoRepair = false
    loadedFromDfs = false
    // Reset the load metrics before loading
    loadMetrics.clear()

    logInfo(log"Loading ${MDC(LogKeys.VERSION_NUM, version)} with stateStoreCkptId: ${
      MDC(LogKeys.UUID, stateStoreCkptId.getOrElse(""))}")
    // If loadEmpty is true, we will not generate a changelog but only a snapshot file to prevent
    // mistakenly applying new changelog to older state version
    enableChangelogCheckpointing = if (loadEmpty) false else conf.enableChangelogCheckpointing
    if (stateStoreCkptId.isDefined ||
      enableStateStoreCheckpointIds && (version == 0 || loadEmpty)) {
      loadWithCheckpointId(version, stateStoreCkptId, readOnly, loadEmpty)
    } else {
      loadWithoutCheckpointId(version, readOnly, loadEmpty)
    }

    // Record the metrics after loading
    val duration = System.currentTimeMillis() - startTime
    loadMetrics ++= Map(
      "load" -> duration
    )
    // Register with memory manager after successful load
    updateMemoryUsageIfNeeded()

    this
  }

  /**
   * Load from the start snapshot version and apply all the changelog records to reach the
   * end version. Note that this will copy all the necessary files from DFS to local disk as needed,
   * and possibly restart the native RocksDB instance.
   *
   * @param snapshotVersion version of the snapshot to start with
   * @param endVersion end version
   * @param snapshotVersionStateStoreCkptId state store checkpoint ID of the snapshot version
   * @param endVersionStateStoreCkptId state store checkpoint ID of the end version
   * @return A RocksDB instance loaded with the state endVersion replayed from snapshotVersion.
   *         Note that the instance will be read-only since this method is only used in State Data
   *         Source.
   */
  def loadFromSnapshot(
      snapshotVersion: Long,
      endVersion: Long,
      snapshotVersionStateStoreCkptId: Option[String] = None,
      endVersionStateStoreCkptId: Option[String] = None): RocksDB = {
    val startTime = System.currentTimeMillis()

    assert(snapshotVersionStateStoreCkptId.isDefined == endVersionStateStoreCkptId.isDefined)
    assert(snapshotVersion >= 0 && endVersion >= snapshotVersion)
    recordedMetrics = None
    loadMetrics.clear()

    logInfo(
      log"Loading snapshot at version ${MDC(LogKeys.VERSION_NUM, snapshotVersion)} and apply " +
      log"changelog files to version ${MDC(LogKeys.VERSION_NUM, endVersion)}.")
    try {
      replayFromCheckpoint(
        snapshotVersion,
        endVersion,
        snapshotVersionStateStoreCkptId,
        endVersionStateStoreCkptId)

      // version 0 is the empty initial state; loadCheckpointFromDfs skips DFS for it
      loadedFromDfs = endVersion > 0

      logInfo(
        log"Loaded snapshot at version ${MDC(LogKeys.VERSION_NUM, snapshotVersion)} and apply " +
        log"changelog files to version ${MDC(LogKeys.VERSION_NUM, endVersion)}.")
    } catch {
      case t: Throwable =>
        loadedVersion = -1  // invalidate loaded data
        throw t
    }
    // Report this snapshot version to the coordinator
    reportSnapshotUploadToCoordinator(snapshotVersion)

    // Record the metrics after loading
    loadMetrics ++= Map(
      "loadFromSnapshot" -> (System.currentTimeMillis() - startTime)
    )

    this
  }

  /**
   * Load from the start checkpoint version and apply all the changelog records to reach the
   * end version.
   * If the start version does not exist, it will throw an exception.
   *
   * @param snapshotVersion start checkpoint version
   * @param endVersion end version
   * @param snapshotVersionStateStoreCkptId state store checkpoint ID of the snapshot version
   * @param endVersionStateStoreCkptId state store checkpoint ID of the end version
   */
  private def replayFromCheckpoint(
      snapshotVersion: Long,
      endVersion: Long,
      snapshotVersionStateStoreCkptId: Option[String] = None,
      endVersionStateStoreCkptId: Option[String] = None): Any = {
    assert(snapshotVersionStateStoreCkptId.isDefined == endVersionStateStoreCkptId.isDefined)

    closeDB()
    val metadata = fileManager.loadCheckpointFromDfs(snapshotVersion,
      workingDir, rocksDBFileMapping, snapshotVersionStateStoreCkptId)
    loadedVersion = snapshotVersion
    lastSnapshotVersion = snapshotVersion

    setInitialCFInfo()
    metadata.columnFamilyMapping.foreach { mapping =>
      mapping.foreach { case (colFamilyName, cfId) =>
        addToColFamilyMaps(colFamilyName, cfId, isInternalColFamily(colFamilyName, metadata))
      }
    }

    metadata.maxColumnFamilyId.foreach { maxId =>
      maxColumnFamilyId.set(maxId)
    }

    openDB()

    val (numKeys, numInternalKeys) = if (!conf.trackTotalNumberOfRows) {
      // we don't track the total number of rows - discard the number being track
      (-1L, -1L)
    } else if (metadata.numKeys < 0) {
      // we track the total number of rows, but the snapshot doesn't have tracking number
      // need to count keys now
      countKeys()
    } else {
      (metadata.numKeys, metadata.numInternalKeys)
    }
    numKeysOnWritingVersion = numKeys
    numInternalKeysOnWritingVersion = numInternalKeys

    if (loadedVersion != endVersion) {
      val versionsAndUniqueIds: Array[(Long, Option[String])] =
      if (endVersionStateStoreCkptId.isDefined) {
        val fullVersionLineage = getFullLineage(
          loadedVersion + 1,
          endVersion,
          endVersionStateStoreCkptId)
        fullVersionLineage
          .sortBy(_.version)
          .map(item => (item.version, Some(item.checkpointUniqueId)))
      } else {
        (loadedVersion + 1 to endVersion).map((_, None)).toArray
      }
      replayChangelog(versionsAndUniqueIds)
      loadedVersion = endVersion
    }
    // After changelog replay the numKeysOnWritingVersion will be updated to
    // the correct number of keys in the loaded version.
    numKeysOnLoadedVersion = numKeysOnWritingVersion
    numInternalKeysOnLoadedVersion = numInternalKeysOnWritingVersion
    fileManagerMetrics = fileManager.latestLoadCheckpointMetrics

    if (conf.resetStatsOnLoad) {
      nativeStats.reset
    }
  }

  /**
   * Replay change log from the loaded version to the target version.
   */
  private def replayChangelog(versionsAndUniqueIds: Array[(Long, Option[String])]): Unit = {
    val startTime = System.currentTimeMillis()

    assert(!versionsAndUniqueIds.isEmpty && versionsAndUniqueIds.head._1 == loadedVersion + 1,
      s"Replay changelog should start from one version after loadedVersion: $loadedVersion," +
        s" but it is not."
    )

    logInfo(log"Replaying changelog from version " +
      log"${MDC(LogKeys.LOADED_VERSION, loadedVersion)} -> " +
      log"${MDC(LogKeys.END_VERSION, versionsAndUniqueIds.lastOption.map(_._1))}")

    versionsAndUniqueIds.foreach { case (v, uniqueId) =>
      logInfo(log"replaying changelog from version ${MDC(LogKeys.VERSION_NUM, v)} with " +
        log"unique Id: ${MDC(LogKeys.UUID, uniqueId)}")

      var changelogReader: StateStoreChangelogReader = null
      try {
        changelogReader = fileManager.getChangelogReader(v, uniqueId)

        // If row checksum is enabled, verify every record in the changelog file
        val kvVerifier = KeyValueIntegrityVerifier
          .create(loggingId, conf.rowChecksumEnabled, verificationRatio = 1)

        changelogReader.foreach { case (recordType, key, value) =>
          recordType match {
            case RecordType.PUT_RECORD =>
              verifyChangelogRecord(kvVerifier, key, Some(value))
              put(key, value, includesPrefix = useColumnFamilies,
                deriveCfName = useColumnFamilies, includesChecksum = conf.rowChecksumEnabled)

            case RecordType.DELETE_RECORD =>
              verifyChangelogRecord(kvVerifier, key, None)
              remove(key, includesPrefix = useColumnFamilies,
                deriveCfName = useColumnFamilies, includesChecksum = conf.rowChecksumEnabled)

            case RecordType.MERGE_RECORD =>
              verifyChangelogRecord(kvVerifier, key, Some(value))
              merge(key, value, includesPrefix = useColumnFamilies,
                deriveCfName = useColumnFamilies, includesChecksum = conf.rowChecksumEnabled)

            case RecordType.DELETE_RANGE_RECORD =>
              // For deleteRange, 'key' is beginKey and 'value' is endKey
              verifyChangelogRecord(kvVerifier, key, Some(value))
              deleteRange(key, value, includesPrefix = useColumnFamilies,
                includesChecksum = conf.rowChecksumEnabled)
          }
        }
      } finally {
        if (changelogReader != null) changelogReader.closeIfNeeded()
      }
    }

    val duration = System.currentTimeMillis() - startTime
    loadMetrics ++= Map(
      "replayChangelog" -> Math.max(duration, 1L), // avoid flaky tests
      "numReplayChangeLogFiles" -> versionsAndUniqueIds.length
    )
  }

  private def verifyChangelogRecord(
      verifier: Option[KeyValueIntegrityVerifier],
      keyBytes: Array[Byte],
      valueBytes: Option[Array[Byte]]): Unit = {
    verifier match {
      case Some(v) if v.isInstanceOf[KeyValueChecksumVerifier] =>
        // Do checksum verification inline using array index without copying bytes
        valueBytes.map { value =>
          // Checksum is on the value side for PUT/MERGE record
          val (valueIndex, checksum) = KeyValueChecksumEncoder
            .decodeOneValueRowIndexWithChecksum(value)
          v.verify(ArrayIndexRange(keyBytes, 0, keyBytes.length), Some(valueIndex), checksum)
        }.getOrElse {
          // For DELETE valueBytes is None, we only check the key
          val (keyIndex, checksum) = KeyValueChecksumEncoder
            .decodeKeyRowIndexWithChecksum(keyBytes)
          v.verify(keyIndex, None, checksum)
        }
      case _ =>
    }
  }

  /**
   * Function to encode state row with virtual col family id prefix
   * @param data - passed byte array to be stored in state store
   * @param cfName - name of column family
   * @return - encoded byte array with virtual column family id prefix
   */
  private def encodeStateRowWithPrefix(
      data: Array[Byte],
      cfName: String): Array[Byte] = {
    val cfInfo = getColumnFamilyInfo(cfName)
    RocksDBStateStoreProvider.encodeStateRowWithPrefix(data, cfInfo.cfId)
  }

  /**
   * Function to decode state row with virtual col family id prefix
   * @param data - passed byte array retrieved from state store
   * @return - pair of decoded byte array without virtual column family id prefix
   *           and name of column family
   */
  private def decodeStateRowWithPrefix(data: Array[Byte]): (Array[Byte], String) = {
    val cfId = RocksDBStateStoreProvider.getColumnFamilyBytesAsId(data)
    val cfName = getColumnFamilyNameForId(cfId)
    val key = RocksDBStateStoreProvider.decodeStateRowWithPrefix(data)
    (key, cfName)
  }

  /**
   * Get the value for the given key if present, or null.
   * @note This will return the last written value even if it was uncommitted.
   */
  def get(
      key: Array[Byte],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME): Array[Byte] = {
    updateMemoryUsageIfNeeded()
    val (finalKey, value) = getValue(key, cfName)
    if (conf.rowChecksumEnabled && value != null) {
      KeyValueChecksumEncoder.decodeAndVerifyValueRowWithChecksum(
        readVerifier, finalKey, value, delimiterSize)
    } else {
      value
    }
  }

  /**
   * Get the values for multiple keys in a single batch operation.
   * Uses RocksDB's native multiGet for efficient batch lookups.
   *
   * @param keys   Array of keys to look up
   * @param cfName The column family name
   * @return Array of values corresponding to the keys (null for keys that don't exist)
   */
  def multiGet(
      keys: Array[Array[Byte]],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME): Iterator[Array[Byte]] = {
    updateMemoryUsageIfNeeded()
    // Prepare keys
    val finalKeys = if (useColumnFamilies) {
      keys.map(encodeStateRowWithPrefix(_, cfName))
    } else {
      keys
    }

    val keysList = java.util.Arrays.asList(finalKeys: _*)

    // Call RocksDB multiGetAsList
    val valuesList = db.multiGetAsList(readOptions, keysList)

    // Decode and verify checksums if enabled, then return iterator
    if (conf.rowChecksumEnabled) {
      valuesList.asScala.iterator.zipWithIndex.map {
        case (value, idx) if value != null =>
          KeyValueChecksumEncoder.decodeAndVerifyValueRowWithChecksum(
            readVerifier, finalKeys(idx), value, delimiterSize)
        case _ => null
      }
    } else {
      valuesList.asScala.iterator
    }
  }

  /**
   * This method should gives a 100% guarantee of a correct result, whether the key exists or
   * not.
   *
   * @param key The key to check
   * @param cfName The column family name
   * @return true if the key exists, false otherwise
   */
  def keyExists(
      key: Array[Byte],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME): Boolean = {
    updateMemoryUsageIfNeeded()
    val keyWithPrefix = if (useColumnFamilies) {
      encodeStateRowWithPrefix(key, cfName)
    } else {
      key
    }
    db.keyExists(keyWithPrefix)
  }

  /**
   * Get multiple values for a given key that were stored via merge operation.
   * This returns the values as an iterator of index range, to allow inline access
   * of each value bytes without copying, for better performance.
   * Note: This method is currently only supported when row checksum is enabled.
   * */
  def getMergedValues(
      key: Array[Byte],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME): Iterator[ArrayIndexRange[Byte]] = {
    assert(conf.rowChecksumEnabled, "getMergedValues is only allowed when row checksum is enabled")
    updateMemoryUsageIfNeeded()

    val (finalKey, value) = getValue(key, cfName)
    KeyValueChecksumEncoder.decodeAndVerifyMultiValueRowWithChecksum(
      readVerifier, finalKey, value, delimiterSize)
  }

  /** Returns a tuple of the final key used to store the value in the db and the value. */
  private def getValue(key: Array[Byte], cfName: String): (Array[Byte], Array[Byte]) = {
    val keyWithPrefix = if (useColumnFamilies) {
      encodeStateRowWithPrefix(key, cfName)
    } else {
      key
    }

    (keyWithPrefix, db.get(readOptions, keyWithPrefix))
  }

  /**
   * Function to check if value exists for a key or not depending on the operation type.
   * @param oldValue - old value for the key
   * @param isPutOrMerge - flag to indicate if the operation is put or merge
   * @return - true if the value doesn't exist for putAndMerge operation and vice versa for remove
   */
  private def checkExistingEntry(
    oldValue: Array[Byte],
    isPutOrMerge: Boolean): Boolean = {
    if (isPutOrMerge) {
      oldValue == null
    } else {
      oldValue != null
    }
  }

  /**
   * Function to keep track of metrics updates around the number of keys in the store.
   * @param keyWithPrefix - key with prefix
   * @param cfName - column family name
   * @param isPutOrMerge - flag to indicate if the operation is put or merge
   */
  private def handleMetricsUpdate(
      keyWithPrefix: Array[Byte],
      cfName: String,
      isPutOrMerge: Boolean): Unit = {
    val updateCount = if (isPutOrMerge) 1L else -1L
    if (useColumnFamilies) {
      if (conf.trackTotalNumberOfRows) {
        val oldValue = db.get(readOptions, keyWithPrefix)
        if (checkExistingEntry(oldValue, isPutOrMerge)) {
          val cfInfo = getColumnFamilyInfo(cfName)
          if (cfInfo.isInternal) {
            numInternalKeysOnWritingVersion += updateCount
          } else {
            numKeysOnWritingVersion += updateCount
          }
        }
      }
    } else {
      if (conf.trackTotalNumberOfRows) {
        val oldValue = db.get(readOptions, keyWithPrefix)
        if (checkExistingEntry(oldValue, isPutOrMerge)) {
          numKeysOnWritingVersion += updateCount
        }
      }
    }
  }

  /**
   * Put the given value for the given key.
   * @note This update is not committed to disk until commit() is called.
   */
  def put(
      key: Array[Byte],
      value: Array[Byte],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME,
      includesPrefix: Boolean = false,
      deriveCfName: Boolean = false,
      includesChecksum: Boolean = false): Unit = {
    updateMemoryUsageIfNeeded()
    val keyWithPrefix = if (useColumnFamilies && !includesPrefix) {
      encodeStateRowWithPrefix(key, cfName)
    } else {
      key
    }

    val columnFamilyName = if (deriveCfName && useColumnFamilies) {
      val (_, cfName) = decodeStateRowWithPrefix(keyWithPrefix)
      cfName
    } else {
      cfName
    }

    val valueWithChecksum = if (conf.rowChecksumEnabled && !includesChecksum) {
      KeyValueChecksumEncoder.encodeValueRowWithChecksum(value,
        KeyValueChecksum.create(keyWithPrefix, Some(value)))
    } else {
      value
    }

    handleMetricsUpdate(keyWithPrefix, columnFamilyName, isPutOrMerge = true)
    db.put(writeOptions, keyWithPrefix, valueWithChecksum)
    changelogWriter.foreach(_.put(keyWithPrefix, valueWithChecksum))
  }

  /**
   * Convert the given list of value row bytes into a single byte array. The returned array
   * bytes supports additional values to be later merged to it.
   */
  private def getListValuesInArrayByte(
      keyWithPrefix: Array[Byte],
      values: List[Array[Byte]],
      includesChecksum: Boolean): Array[Byte] = {
    val valueWithChecksum = if (conf.rowChecksumEnabled && !includesChecksum) {
      values.map { value =>
        KeyValueChecksumEncoder.encodeValueRowWithChecksum(value,
          KeyValueChecksum.create(keyWithPrefix, Some(value)))
      }
    } else {
      values
    }
    // Delimit each value row bytes with delimiter, the last
    // value row won't have a delimiter at the end.
    val delimiterNum = valueWithChecksum.length - 1
    // The bytes in valueWithChecksum already include the bytes length prefix
    val totalSize = valueWithChecksum.map(_.length).sum +
      delimiterNum * delimiterSize // for each delimiter

    val result = new Array[Byte](totalSize)
    var pos = Platform.BYTE_ARRAY_OFFSET

    valueWithChecksum.zipWithIndex.foreach { case (rowBytes, idx) =>
      // Write the data
      Platform.copyMemory(rowBytes, Platform.BYTE_ARRAY_OFFSET, result, pos, rowBytes.length)
      pos += rowBytes.length

      // Add the delimiter if not the last value and delimiter is not empty
      if (idx < delimiterNum && delimiterSize > 0) {
        mergeDelimiter.getBytes.zipWithIndex.foreach { case (b, i) =>
          result(pos - Platform.BYTE_ARRAY_OFFSET + i) = b
        }
      }
      // Move the position for delimiter
      pos += delimiterSize
    }
    result
  }

  /**
   * Put the given list of values for the given key.
   * @note
   *   This update is not committed to disk until commit() is called.
   */
  def putList(
      key: Array[Byte],
      values: List[Array[Byte]],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME,
      includesPrefix: Boolean = false,
      includesChecksum: Boolean = false,
      deriveCfName: Boolean = false): Unit = {
    updateMemoryUsageIfNeeded()
    val keyWithPrefix = if (useColumnFamilies && !includesPrefix) {
      encodeStateRowWithPrefix(key, cfName)
    } else {
      key
    }

    val valuesInArrayByte = getListValuesInArrayByte(keyWithPrefix, values, includesChecksum)

    val columnFamilyName = if (deriveCfName && useColumnFamilies) {
      val (_, cfName) = decodeStateRowWithPrefix(keyWithPrefix)
      cfName
    } else {
      cfName
    }

    handleMetricsUpdate(keyWithPrefix, columnFamilyName, isPutOrMerge = true)
    db.put(writeOptions, keyWithPrefix, valuesInArrayByte)
    changelogWriter.foreach(_.put(keyWithPrefix, valuesInArrayByte))
  }


  /**
   * Merge the given value for the given key. This is equivalent to the Atomic
   * Read-Modify-Write operation in RocksDB, known as the "Merge" operation. The
   * modification is appending the provided value to current list of values for
   * the given key.
   *
   * @note This operation requires that the encoder used can decode multiple values for
   * a key from the values byte array.
   *
   * @note This update is not committed to disk until commit() is called.
   */
  def merge(
      key: Array[Byte],
      value: Array[Byte],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME,
      includesPrefix: Boolean = false,
      deriveCfName: Boolean = false,
      includesChecksum: Boolean = false): Unit = {
    updateMemoryUsageIfNeeded()
    val keyWithPrefix = if (useColumnFamilies && !includesPrefix) {
      encodeStateRowWithPrefix(key, cfName)
    } else {
      key
    }

    val columnFamilyName = if (deriveCfName && useColumnFamilies) {
      val (_, cfName) = decodeStateRowWithPrefix(keyWithPrefix)
      cfName
    } else {
      cfName
    }

    val valueWithChecksum = if (conf.rowChecksumEnabled && !includesChecksum) {
      KeyValueChecksumEncoder.encodeValueRowWithChecksum(value,
        KeyValueChecksum.create(keyWithPrefix, Some(value)))
    } else {
      value
    }

    handleMetricsUpdate(keyWithPrefix, columnFamilyName, isPutOrMerge = true)
    db.merge(writeOptions, keyWithPrefix, valueWithChecksum)
    changelogWriter.foreach(_.merge(keyWithPrefix, valueWithChecksum))
  }

  /**
   * Merge the given list of values for the given key.
   *
   * This is similar to the merge() function, but allows merging multiple values at once. The
   * provided values will be appended to the current list of values for the given key.
   */
  def mergeList(
      key: Array[Byte],
      values: List[Array[Byte]],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME,
      includesPrefix: Boolean = false,
      includesChecksum: Boolean = false,
      deriveCfName: Boolean = false): Unit = {
    updateMemoryUsageIfNeeded()
    val keyWithPrefix = if (useColumnFamilies && !includesPrefix) {
      encodeStateRowWithPrefix(key, cfName)
    } else {
      key
    }

    val columnFamilyName = if (deriveCfName && useColumnFamilies) {
      val (_, cfName) = decodeStateRowWithPrefix(keyWithPrefix)
      cfName
    } else {
      cfName
    }

    val valueInArrayByte = getListValuesInArrayByte(keyWithPrefix, values, includesChecksum)

    handleMetricsUpdate(keyWithPrefix, columnFamilyName, isPutOrMerge = true)
    db.merge(writeOptions, keyWithPrefix, valueInArrayByte)
    changelogWriter.foreach(_.merge(keyWithPrefix, valueInArrayByte))
  }

  /**
   * Remove the key if present.
   * @note This update is not committed to disk until commit() is called.
   */
  def remove(
      key: Array[Byte],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME,
      includesPrefix: Boolean = false,
      deriveCfName: Boolean = false,
      includesChecksum: Boolean = false): Unit = {
    updateMemoryUsageIfNeeded()
    val originalKey = if (conf.rowChecksumEnabled && includesChecksum) {
      // When we are replaying changelog record, the delete key in the file includes checksum.
      // Remove the checksum, so we use the original key for db.delete.
      KeyValueChecksumEncoder.decodeKeyRowWithChecksum(key)._1
    } else {
      key
    }

    val keyWithPrefix = if (useColumnFamilies && !includesPrefix) {
      encodeStateRowWithPrefix(originalKey, cfName)
    } else {
      originalKey
    }

    val columnFamilyName = if (deriveCfName && useColumnFamilies) {
      val (_, cfName) = decodeStateRowWithPrefix(keyWithPrefix)
      cfName
    } else {
      cfName
    }

    handleMetricsUpdate(keyWithPrefix, columnFamilyName, isPutOrMerge = false)
    db.delete(writeOptions, keyWithPrefix)
    changelogWriter match {
      case Some(writer) =>
        val keyWithChecksum = if (conf.rowChecksumEnabled) {
          // For delete, we will write a checksum with the key row only to the changelog file.
          KeyValueChecksumEncoder.encodeKeyRowWithChecksum(keyWithPrefix,
            KeyValueChecksum.create(keyWithPrefix, None))
        } else {
          keyWithPrefix
        }
        writer.delete(keyWithChecksum)
      case None => // During changelog replay, there is no changelog writer.
    }
  }

  /**
   * Delete all keys in the range [beginKey, endKey).
   * Uses RocksDB's native deleteRange for efficient bulk deletion.
   *
   * @param beginKey       The start key of the range (inclusive)
   * @param endKey         The end key of the range (exclusive)
   * @param cfName         The column family name
   * @param includesPrefix Whether the keys already include the column family prefix.
   *                       Set to true during changelog replay to avoid double-encoding.
   */
  def deleteRange(
      beginKey: Array[Byte],
      endKey: Array[Byte],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME,
      includesPrefix: Boolean = false,
      includesChecksum: Boolean = false): Unit = {
    updateMemoryUsageIfNeeded()

    val originalEndKey = if (conf.rowChecksumEnabled && includesChecksum) {
      KeyValueChecksumEncoder.decodeAndVerifyValueRowWithChecksum(
        readVerifier, beginKey, endKey, delimiterSize)
    } else {
      endKey
    }

    val beginKeyWithPrefix = if (useColumnFamilies && !includesPrefix) {
      encodeStateRowWithPrefix(beginKey, cfName)
    } else {
      beginKey
    }

    val endKeyWithPrefix = if (useColumnFamilies && !includesPrefix) {
      encodeStateRowWithPrefix(originalEndKey, cfName)
    } else {
      originalEndKey
    }

    db.deleteRange(writeOptions, beginKeyWithPrefix, endKeyWithPrefix)
    changelogWriter.foreach { writer =>
      val endKeyForChangelog = if (conf.rowChecksumEnabled) {
        KeyValueChecksumEncoder.encodeValueRowWithChecksum(endKeyWithPrefix,
          KeyValueChecksum.create(beginKeyWithPrefix, Some(endKeyWithPrefix)))
      } else {
        endKeyWithPrefix
      }
      writer.deleteRange(beginKeyWithPrefix, endKeyForChangelog)
    }
    // TODO: Add metrics update for deleteRange operations
  }

  /**
   * Get an iterator of all committed and uncommitted key-value pairs.
   */
  def iterator(): NextIterator[ByteArrayPair] = {
    updateMemoryUsageIfNeeded()
    val iter = db.newIterator()
    logInfo(log"Getting iterator from version ${MDC(LogKeys.LOADED_VERSION, loadedVersion)}")
    iter.seekToFirst()

    // Attempt to close this iterator if there is a task failure, or a task interruption.
    // This is a hack because it assumes that the RocksDB is running inside a task.
    Option(TaskContext.get()).foreach { tc =>
      tc.addTaskCompletionListener[Unit] { _ => iter.close() }
    }

    new NextIterator[ByteArrayPair] {
      override protected def getNext(): ByteArrayPair = {
        if (iter.isValid) {
          val key = if (useColumnFamilies) {
            decodeStateRowWithPrefix(iter.key)._1
          } else {
            iter.key
          }

          val value = if (conf.rowChecksumEnabled) {
            KeyValueChecksumEncoder.decodeAndVerifyValueRowWithChecksum(
              readVerifier, iter.key, iter.value, delimiterSize)
          } else {
            iter.value
          }

          byteArrayPair.set(key, value)
          iter.next()
          byteArrayPair
        } else {
          finished = true
          iter.close()
          null
        }
      }
      override protected def close(): Unit = { iter.close() }
    }
  }

  /**
   * Get an iterator of all committed and uncommitted key-value pairs for the given column family.
   */
  def iterator(cfName: String): NextIterator[ByteArrayPair] = {
    updateMemoryUsageIfNeeded()
    if (!useColumnFamilies) {
      iterator()
    } else {
      prefixScan(Array.empty[Byte], cfName)
    }
  }

  /**
   * Return an iterator that remains open when exhausted so it can be refreshed and reused.
   */
  private[state] def reusableIterator(
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME): RocksDBIterator = {
    updateMemoryUsageIfNeeded()
    val virtualColumnFamilyId = if (useColumnFamilies) {
      Some(getColumnFamilyInfo(cfName).cfId)
    } else {
      None
    }
    val reusableIterator = new RocksDBIterator(
      db.newIterator(),
      useColumnFamilies,
      virtualColumnFamilyId,
      conf.rowChecksumEnabled,
      readVerifier,
      delimiterSize)
    if (useColumnFamilies) {
      reusableIterator.seek(Array.emptyByteArray)
    } else {
      reusableIterator.seekToFirst()
    }

    Option(TaskContext.get()).foreach { tc =>
      tc.addTaskCompletionListener[Unit] { _ => reusableIterator.close() }
    }
    reusableIterator
  }

  private def countKeys(): (Long, Long) = {
    val iter = db.newIterator()

    try {
      logInfo(log"Counting keys - getting iterator from version " +
        log"${MDC(LogKeys.LOADED_VERSION, loadedVersion)}")

      iter.seekToFirst()

      var keys = 0L
      var internalKeys = 0L

      if (!useColumnFamilies) {
        while (iter.isValid) {
          keys += 1
          iter.next()
        }
      } else {
        var currCfInfoOpt: Option[(String, ColumnFamilyInfo)] = None
        while (iter.isValid) {
          val (_, cfName) = decodeStateRowWithPrefix(iter.key)
          if (currCfInfoOpt.isEmpty || currCfInfoOpt.get._1 != cfName) {
            currCfInfoOpt = Some((cfName, getColumnFamilyInfo(cfName)))
          }
          if (currCfInfoOpt.get._2.isInternal) {
            internalKeys += 1
          } else {
            keys += 1
          }
          iter.next()
        }
      }

      (keys, internalKeys)
    } finally {
      iter.close()
    }
  }

  /**
   * A prefix or range scan. Once it is exhausted or closed, it calls `releaseResources`, which
   * releases its native resources or, if `pooled`, gives the pooled iterator it reads back to the
   * pool; it is tracked for its task until then.
   */
  private abstract class ScanIterator(releaseResources: () => Unit, pooled: Boolean)
    extends NextIterator[ByteArrayPair] {
    val taskContext: TaskContext = TaskContext.get()

    override protected def close(): Unit = {
      // A closed scan of a pooled iterator reads as exhausted, as another scan may now read the
      // iterator. A closed scan of its own iterator must not be read: only RocksJava's
      // assertions, when enabled, check for the close, so a read returns a pair fetched before
      // the close or reads the closed native iterator.
      if (pooled) finished = true
      try {
        releaseResources()
      } finally {
        if (taskContext != null) {
          scanIterators.synchronized {
            scanIterators.get(taskContext).foreach(_ -= this)
          }
        }
      }
    }
  }

  /**
   * A pooled iterator for the scans of one task and column family. A scan that finds it in use
   * gets its own iterator, so an iterator is never refreshed or moved under a scan reading it.
   * Guarded by scanIterators.
   */
  private class PooledScanIterator(val iter: ReboundableRocksIterator) {
    var inUse = false
  }

  /**
   * Returns a native iterator positioned for a scan from `seekTarget` (null for the first key)
   * up to `upperBound`, the function that releases it, and whether it is pooled. With
   * `reuseIterator`, a bounded scan in a task reuses the pooled iterator of the task and column
   * family when it is free: it is rebounded, refreshed to see the latest writes, and sought again.
   * Otherwise the scan gets a new iterator.
   */
  private def newScanIterator(
      seekTarget: Array[Byte],
      upperBound: Option[Array[Byte]],
      cfName: String,
      reuseIterator: Boolean): (RocksIterator, () => Unit, Boolean) = {
    val taskContext = TaskContext.get()
    val pooled = upperBound match {
      case Some(bound) if reuseIterator && taskContext != null =>
        acquirePooledScanIterator(taskContext, cfName, bound.length)
      case _ => None
    }
    val (iter, releaseIterator) = pooled match {
      case Some(p) =>
        (p.iter.iterator, () => scanIterators.synchronized { p.inUse = false })
      case None =>
        val upperBoundSlice = upperBound.map(new Slice(_))
        val readOptions = new ReadOptions()
        upperBoundSlice.foreach(readOptions.setIterateUpperBound)
        val iter = db.newIterator(readOptions)
        (iter, () => closeScanResources(iter, readOptions, upperBoundSlice))
    }
    try {
      pooled.foreach(_.iter.rebound(upperBound.get))
      if (seekTarget != null) iter.seek(seekTarget) else iter.seekToFirst()
      (iter, releaseIterator, pooled.isDefined)
    } catch {
      case error: Throwable =>
        // A pooled iterator that fails to rebound or seek leaves the pool and is closed.
        val closeIterator = pooled match {
          case Some(p) =>
            scanIterators.synchronized { pooledScanIterators.remove((taskContext, cfName)) }
            () => p.iter.close()
          case None => releaseIterator
        }
        Utils.tryWithSafeFinally(throw error)(closeIterator())
    }
  }

  /**
   * Acquires the pooled iterator of `taskContext` and `cfName` for a scan whose upper bound is
   * `boundLength` bytes long, creating it if needed, or replacing an idle one whose bound storage
   * is too small. Returns None if it is in use.
   */
  private def acquirePooledScanIterator(
      taskContext: TaskContext,
      cfName: String,
      boundLength: Int): Option[PooledScanIterator] = scanIterators.synchronized {
    val key = (taskContext, cfName)
    pooledScanIterators.get(key) match {
      case Some(existing) if existing.inUse => None
      case existing =>
        // A bound longer than the pooled iterator's bound storage needs a new iterator.
        existing.filter(_.iter.boundCapacity < boundLength).foreach { old =>
          pooledScanIterators.remove(key)
          old.iter.close()
        }
        // A minimum capacity, so that small growth in bound length does not recreate it.
        val pooled = pooledScanIterators.getOrElseUpdate(key, new PooledScanIterator(
          new ReboundableRocksIterator(db, math.max(64, boundLength))))
        pooled.inUse = true
        Some(pooled)
    }
  }

  /**
   * Tracks `scan` until it is closed. The task's first scan of this instance registers the
   * cleanup listener that closes the task's open scans and pooled iterators when the task
   * completes.
   */
  private def registerScanIterator(scan: ScanIterator): NextIterator[ByteArrayPair] = {
    val taskContext = scan.taskContext
    if (taskContext != null) {
      val firstScan = scanIterators.synchronized {
        val first = !scanIterators.contains(taskContext)
        scanIterators.getOrElseUpdate(taskContext, mutable.Set.empty) += scan
        first
      }
      if (firstScan) {
        // Use the context the scans are keyed by, not the listener's argument: a barrier task's
        // `BarrierTaskContext` passes its listeners to the `TaskContextImpl` it wraps, which
        // calls them with itself.
        taskContext.addTaskCompletionListener[Unit](_ => completeTaskScans(taskContext))
      }
    }
    scan
  }

  /**
   * Closes the open scans and the pooled iterators of `taskContext`, e.g. before a store lease
   * of the task is released.
   */
  private[state] def closeScanIterators(taskContext: TaskContext): Unit = {
    closeScanIteratorsForTasks(Seq(taskContext))
  }

  /**
   * Closes the open scans and the pooled iterators of `taskContext` as it completes, and stops
   * tracking the task.
   */
  private def completeTaskScans(taskContext: TaskContext): Unit = scanIterators.synchronized {
    Utils.tryWithSafeFinally {
      closeScanIteratorsForTasks(Seq(taskContext))
    } {
      scanIterators.remove(taskContext)
    }
  }

  /**
   * Closes the open scans and the pooled iterators of `taskContexts`. Every one is closed even if
   * closing another one fails; the first failure is then thrown, with the later ones suppressed.
   */
  private def closeScanIteratorsForTasks(
      taskContexts: Seq[TaskContext]): Unit = scanIterators.synchronized {
    val scans = taskContexts.flatMap { taskContext =>
      scanIterators.get(taskContext).map { taskScans =>
        val open = taskScans.toList
        taskScans.clear()
        open
      }.getOrElse(Nil)
    }
    val poolKeys = pooledScanIterators.keys.filter(key => taskContexts.contains(key._1)).toList
    val pooled = poolKeys.flatMap(pooledScanIterators.remove)
    // The scans first, which return the pooled iterators they read.
    val closeActions = scans.map(scan => () => scan.closeIfNeeded()) ++
      pooled.map(p => () => p.iter.close())
    var failure: Option[Throwable] = None
    closeActions.foreach { closeAction =>
      try {
        closeAction()
      } catch {
        case error: Throwable =>
          failure match {
            case None => failure = Some(error)
            case Some(first) => if (first ne error) first.addSuppressed(error)
          }
      }
    }
    failure.foreach(error => throw error)
  }

  /** The number of pooled iterators, for tests. */
  private[state] def numPooledScanIterators: Int = scanIterators.synchronized {
    pooledScanIterators.size
  }

  /** Number of open scans tracked for `taskContext`, or None if the task is not tracked. */
  private[state] def numTrackedScans(taskContext: TaskContext): Option[Int] =
    scanIterators.synchronized {
      scanIterators.get(taskContext).map(_.size)
    }

  /**
   * Closes the open scans and the pooled iterators of every task, e.g. before the native db is
   * closed.
   */
  private def closeAllScanIterators(): Unit = scanIterators.synchronized {
    closeScanIteratorsForTasks(
      (scanIterators.keys ++ pooledScanIterators.keys.map(_._1)).toSeq.distinct)
  }

  /**
   * Releases a scan's native iterator, read options and upper bound. The native iterator goes
   * first, as it reads the upper bound until it is closed; the others are released even if
   * closing it fails.
   */
  private def closeScanResources(
      iter: RocksIterator,
      readOptions: ReadOptions,
      upperBound: Option[Slice]): Unit = {
    Utils.tryWithSafeFinally {
      iter.close()
    } {
      Utils.tryWithSafeFinally(readOptions.close())(upperBound.foreach(_.close()))
    }
  }

  /**
   * Scan the key-value pairs whose key starts with `prefix`.
   *
   * @param reuseIterator whether the scan may reuse a native iterator pooled for the task and
   *                      column family (see `newScanIterator`)
   */
  def prefixScan(
      prefix: Array[Byte],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME,
      reuseIterator: Boolean = false): NextIterator[ByteArrayPair] = {
    updateMemoryUsageIfNeeded()
    val updatedPrefix = if (useColumnFamilies) {
      encodeStateRowWithPrefix(prefix, cfName)
    } else {
      prefix
    }

    val (iter, releaseResources, pooled) = newScanIterator(
      updatedPrefix, RocksDB.prefixUpperBound(updatedPrefix), cfName, reuseIterator)

    registerScanIterator(new ScanIterator(releaseResources, pooled) {
      override protected def getNext(): ByteArrayPair = {
        if (iter.isValid && iter.key().take(updatedPrefix.length).sameElements(updatedPrefix)) {
          val key = if (useColumnFamilies) {
            decodeStateRowWithPrefix(iter.key)._1
          } else {
            iter.key
          }

          val value = if (conf.rowChecksumEnabled) {
            KeyValueChecksumEncoder.decodeAndVerifyValueRowWithChecksum(
              readVerifier, iter.key, iter.value, delimiterSize)
          } else {
            iter.value
          }

          byteArrayPair.set(key, value)
          iter.next()
          byteArrayPair
        } else {
          finished = true
          null
        }
      }
    })
  }

  /**
   * Scan key-value pairs in the range [startKey, endKey).
   *
   * @param startKey None to seek to the beginning of the column family,
   *                 or Some(key) to seek to the given start position (inclusive).
   * @param endKey   None to scan to the end of the column family,
   *                 or Some(key) as the exclusive upper bound for the scan (encoded key bytes).
   * @param cfName   The column family name.
   * @param reuseIterator whether the scan may reuse a native iterator pooled for the task and
   *                      column family (see `newScanIterator`)
   * @return An iterator of ByteArrayPairs in the given range.
   */
  def rangeScan(
      startKey: Option[Array[Byte]],
      endKey: Option[Array[Byte]],
      cfName: String = StateStore.DEFAULT_COL_FAMILY_NAME,
      reuseIterator: Boolean = false): NextIterator[ByteArrayPair] = {
    updateMemoryUsageIfNeeded()

    val upperBoundBytes: Option[Array[Byte]] = endKey match {
      case Some(key) =>
        Some(if (useColumnFamilies) encodeStateRowWithPrefix(key, cfName) else key)
      case None =>
        if (useColumnFamilies) {
          val cfPrefix = encodeStateRowWithPrefix(Array.emptyByteArray, cfName)
          RocksDB.prefixUpperBound(cfPrefix)
        } else {
          None
        }
    }

    val seekTarget = startKey match {
      case Some(key) =>
        if (useColumnFamilies) encodeStateRowWithPrefix(key, cfName) else key
      case None =>
        if (useColumnFamilies) encodeStateRowWithPrefix(Array.emptyByteArray, cfName)
        else null
    }

    val (iter, releaseResources, pooled) =
      newScanIterator(seekTarget, upperBoundBytes, cfName, reuseIterator)
    // A pooled iterator's upper bound is rewritten in place for each scan, which RocksDB documents
    // neither way, so a scan of a pooled iterator also ends at its bound itself.
    // Null unless pooled, so that a scan of its own iterator makes one null check per key.
    val pooledEndKey: Array[Byte] = if (pooled) upperBoundBytes.orNull else null

    registerScanIterator(new ScanIterator(releaseResources, pooled) {
      override protected def getNext(): ByteArrayPair = {
        val rawKey = if (iter.isValid) iter.key else null
        if (rawKey != null &&
            (pooledEndKey == null || Arrays.compareUnsigned(rawKey, pooledEndKey) < 0)) {
          val key = if (useColumnFamilies) {
            decodeStateRowWithPrefix(rawKey)._1
          } else {
            rawKey
          }

          val value = if (conf.rowChecksumEnabled) {
            KeyValueChecksumEncoder.decodeAndVerifyValueRowWithChecksum(
              readVerifier, rawKey, iter.value, delimiterSize)
          } else {
            iter.value
          }

          byteArrayPair.set(key, value)
          iter.next()
          byteArrayPair
        } else {
          finished = true
          null
        }
      }
    })
  }

  def release(): Unit = {}

  /**
   * Commit all the updates made as a version to DFS. The steps it needs to do to commits are:
   * - Flush all changes to disk
   * - Create a RocksDB checkpoint in a new local dir
   * - Sync the checkpoint dir files to DFS
   */
  def commit(forceSnapshot: Boolean = false): (Long, StateStoreCheckpointInfo) = {
    commitLatencyMs.clear()
    updateMemoryUsageIfNeeded()
    val newVersion = loadedVersion + 1
    try {
      logInfo(log"Flushing updates for ${MDC(LogKeys.VERSION_NUM, newVersion)}")

      if (forceSnapshot) {
        shouldForceSnapshot.set(true)
      }

      var snapshot: Option[RocksDBSnapshot] = None
      if (shouldCreateSnapshot() || shouldForceSnapshot.get()) {
        val (newSnapshot, snapshotLatency) = createSnapshot(newVersion, sessionStateStoreCkptId)
        snapshot = newSnapshot
        commitLatencyMs ++= snapshotLatency
      }

      var isUploaded = false

      logInfo(log"Syncing checkpoint for ${MDC(LogKeys.VERSION_NUM, newVersion)} to DFS")
      val fileSyncTimeMs = timeTakenMs {
        if (enableChangelogCheckpointing) {
          // If we have changed the columnFamilyId mapping, we have set a new
          // snapshot and need to upload this to the DFS even if changelog checkpointing
          // is enabled.
          if (shouldForceSnapshot.get()) {
            assert(snapshot.isDefined)
            // This snapshot can reuse stale files as well: other executors can have uploaded
            // snapshots and deleted old files since this instance loaded its version.
            replaceStaleReusedFilesAndUploadSnapshot(snapshot.get)
            isUploaded = true
            shouldForceSnapshot.set(false)
          }

          // ensure that changelog files are always written
          try {
            assert(changelogWriter.isDefined)
            val changeLogWriterCommitTimeMs = timeTakenMs {
              changelogWriter.foreach(_.commit())
            }
            // Record the commit time for the changelog writer
            commitLatencyMs ++= Map(
              "changeLogWriterCommit" -> changeLogWriterCommitTimeMs
            )

            if (!isUploaded) {
              snapshot.foreach(snapshotsToUploadQueue.offer)
            }
          } finally {
            changelogWriter = None
          }
        } else {
          assert(changelogWriter.isEmpty)
          assert(snapshot.isDefined)
          uploadSnapshot(snapshot.get)
          isUploaded = true
        }
      }

      if (isUploaded) {
        // If we have uploaded the snapshot, the fileManagerMetrics will be cleared and updated
        // in uploadSnapshot. If there are new metrics needed to be added specific to this commit,
        // add them here to not accidentally use old fileManagerMetrics from the maintenance threads
        commitLatencyMs ++= Map(
          "saveZipFiles" -> fileManagerMetrics.saveZipFilesTimeMs.getOrElse(0L)
        )
      }

      if (enableStateStoreCheckpointIds) {
        lastCommitBasedStateStoreCkptId = loadedStateStoreCkptId
        lastCommittedStateStoreCkptId = sessionStateStoreCkptId
        loadedStateStoreCkptId = sessionStateStoreCkptId
        lineageManager.appendLineageItem(LineageItem(newVersion, sessionStateStoreCkptId.get))
        logInfo(log"Update checkpoint IDs and lineage: ${MDC(
          LogKeys.LOADED_CHECKPOINT_ID, loadedStateStoreCkptId)}," +
          log" ${MDC(LogKeys.LAST_COMMITTED_CHECKPOINT_ID, lastCommittedStateStoreCkptId)}," +
          log" ${MDC(LogKeys.LAST_COMMIT_BASED_CHECKPOINT_ID, lastCommitBasedStateStoreCkptId)}," +
          log" ${MDC(LogKeys.LINEAGE, lineageManager)}")
      }

      // Set maxVersion when checkpoint files are synced to DFS successfully
      // We need to handle this explicitly in RocksDB as we could use different
      // changeLogWriter instances in fileManager instance when committing
      fileManager.setMaxSeenVersion(newVersion)

      numKeysOnLoadedVersion = numKeysOnWritingVersion
      numInternalKeysOnLoadedVersion = numInternalKeysOnWritingVersion
      loadedVersion = newVersion
      commitLatencyMs ++= Map(
        "fileSync" -> fileSyncTimeMs
      )
      recordedMetrics = Some(metrics)
      logInfo(log"Committed ${MDC(LogKeys.VERSION_NUM, newVersion)}, " +
        log"stats = ${MDC(LogKeys.METRICS_JSON, recordedMetrics.get.json)}")
      (loadedVersion, getLatestCheckpointInfo)
    } catch {
      case t: Throwable =>
        loadedVersion = -1  // invalidate loaded version
        throw t
    }
  }

  private def shouldCreateSnapshot(): Boolean = {
    if (enableChangelogCheckpointing) {
      assert(changelogWriter.isDefined)
      val newVersion = loadedVersion + 1
      newVersion - lastSnapshotVersion >= conf.minDeltasForSnapshot
    } else true
  }

  private def createSnapshot(
      version: Long,
      checkpointUniqueId: Option[String]): (Option[RocksDBSnapshot], Map[String, Long]) = {
    // Need to flush the change to disk before creating a checkpoint
    // because rocksdb wal is disabled.
    logInfo(log"Flushing updates for ${MDC(LogKeys.VERSION_NUM, version)}")
    val flushTimeMs = timeTakenMs {
      db.flush(flushOptions)
    }
    val compactTimeMs = if (conf.compactOnCommit) {
      logInfo(log"Compacting")
      timeTakenMs { db.compactRange() }
    } else 0L

    var snapshot: Option[RocksDBSnapshot] = None

    val checkpointTimeMs = timeTakenMs {
      val checkpointDir = createTempDir("checkpoint")
      logInfo(log"Creating checkpoint for ${MDC(LogKeys.VERSION_NUM, version)} in " +
        log"${MDC(LogKeys.CHECKPOINT_PATH, checkpointDir)}")
      // Make sure the directory does not exist. Native RocksDB fails if the directory to
      // checkpoint exists.
      Utils.deleteRecursively(checkpointDir)
      // We no longer pause background operation before creating a RocksDB checkpoint because
      // it is unnecessary. The captured snapshot will still be consistent with ongoing
      // background operations.
      val cp = Checkpoint.create(db)
      cp.createCheckpoint(checkpointDir.toString)

      val (dfsFileSuffix, immutableFileMapping) = rocksDBFileMapping.createSnapshotFileMapping(
        fileManager, checkpointDir, version)
      logInfo(log"RocksDB file mapping after creating snapshot file mapping for version " +
        log"${MDC(LogKeys.VERSION_NUM, version)}:\n" +
        log"${MDC(LogKeys.ROCKS_DB_FILE_MAPPING, rocksDBFileMapping)}")

      val newSnapshot = Some(RocksDBSnapshot(
        checkpointDir,
        version,
        numKeysOnWritingVersion,
        numInternalKeysOnWritingVersion,
        colFamilyNameToInfoMap.asScala.toMap,
        maxColumnFamilyId.get().toShort,
        dfsFileSuffix,
        immutableFileMapping,
        checkpointUniqueId))

        snapshot = newSnapshot
        lastSnapshotVersion = version
      }

    (snapshot,
      Map(
        "flush" -> flushTimeMs,
        "compact" -> compactTimeMs,
        "checkpoint" -> checkpointTimeMs
      )
    )
  }

  private[sql] def uploadSnapshot(snapshot: RocksDBSnapshot): Unit = {
    fileManagerMetrics = uploadSnapshot(
      snapshot,
      fileManager,
      rocksDBFileMapping.snapshotsPendingUpload,
      loggingId
    )
  }

  /**
   * Drop uncommitted changes, and roll back to previous version.
   */
  def rollback(): Unit = {
    logInfo(
      log"Rolling back uncommitted changes on version ${MDC(LogKeys.VERSION_NUM, loadedVersion)}")
    try {
      numKeysOnWritingVersion = numKeysOnLoadedVersion
      numInternalKeysOnWritingVersion = numInternalKeysOnLoadedVersion
      loadedVersion = -1L
      lastCommitBasedStateStoreCkptId = None
      lastCommittedStateStoreCkptId = None
      loadedStateStoreCkptId = None
      sessionStateStoreCkptId = None
      lineageManager.clear()
      changelogWriter.foreach(_.abort())
    } finally {
      // Make sure changelogWriter gets recreated next time even if the changelogWriter aborts with
      // an exception.
      changelogWriter = None
    }
    logInfo(log"Rolled back to ${MDC(LogKeys.VERSION_NUM, loadedVersion)}")
  }

  /** Run only the snapshot upload portion of maintenance. */
  def doSnapshotMaintenance(): Unit = {
    if (enableChangelogCheckpointing) {

      var mostRecentSnapshot: Option[RocksDBSnapshot] = None
      var snapshot = snapshotsToUploadQueue.poll()

      // We only want to upload the most recent snapshot and skip the previous ones.
      while (snapshot != null) {
        logDebug(s"RocksDB Maintenance - polled snapshot ${snapshot.version}")
        mostRecentSnapshot.foreach(_.close())
        mostRecentSnapshot = Some(snapshot)
        snapshot = snapshotsToUploadQueue.poll()
      }

      if (mostRecentSnapshot.isDefined) {
        // SPARK-55892: We are doing this because the time between when a snapshot was created,
        // and the time when maintenance upload is happening could be very long, such that the
        // reused files could have been deleted by maintenance on another executor due to
        // the existing uploaded snapshots depending on it being deleted.
        // This would also handle other cases where the fileMapping is referencing a file
        // that is already deleted in DFS.
        // This could lead to SST file missing, when the state store is being reloaded with
        // this new snapshot.
        replaceStaleReusedFilesAndUploadSnapshot(mostRecentSnapshot.get)
      }
    }
  }

  /** Run only the cleanup portion of maintenance. */
  def doCleanupMaintenance(): Unit = {
    val cleanupTime = timeTakenMs {
      fileManager.deleteOldVersions(
        numVersionsToRetain = conf.minVersionsToRetain,
        maxVersionsToDeletePerMaintenance = conf.maxVersionsToDeletePerMaintenance,
        minVersionsToDelete = conf.minVersionsToDelete)
    }
    logInfo(log"Cleaned old data, time taken: ${MDC(LogKeys.TIME_UNITS, cleanupTime)} ms")
  }

  def doMaintenance(): Unit = {
    doSnapshotMaintenance()
    doCleanupMaintenance()
  }

  /**
   * Upload the snapshot, after replacing its stale reused files unless
   * `checkStaleReusedFilesInSnapshot` is disabled. Can run on the task or maintenance thread.
   */
  private def replaceStaleReusedFilesAndUploadSnapshot(snapshot: RocksDBSnapshot): Unit = {
    if (conf.checkStaleReusedFilesInSnapshot) {
      val (snapshotToUpload, replacements) = replaceStaleReusedFilesInSnapshot(snapshot)
      uploadSnapshot(snapshotToUpload)
      // Only after the upload succeeded, so that no snapshot reuses a file that is not in DFS.
      rocksDBFileMapping.addUploadedReplacements(snapshot.version, replacements)
    } else {
      uploadSnapshot(snapshot)
    }
  }

  /**
   * This replaces stale reused files in the snapshot with new ones to be uploaded.
   * Stale means they are potential candidates for deletion by another
   * maintenance that could have happened on another executor before this snapshot is uploaded.
   * Checking if the file exists in DFS is not sufficient, since that could lead to race
   * with an ongoing maintenance on another executor.
   *
   * A file is not stale if it was created after the versions that maintenance can delete, or if
   * the latest snapshot in DFS references it, since maintenance only deletes a file along with
   * the last snapshot that references it. If a previous upload already replaced a stale file,
   * its replacement is reused unless that is stale too.
   *
   * @param snapshot The snapshot we want to upload
   * @return The snapshot with stale reused files replaced with new DFS files to be uploaded, and
   *         these new files by the name of the DFS file that they replace
   */
  private def replaceStaleReusedFilesInSnapshot(
      snapshot: RocksDBSnapshot): (RocksDBSnapshot, Map[String, RocksDBImmutableFile]) = {
    val isReusingFiles = snapshot.fileMapping.exists(_._2.reusedFromVersion.isDefined)

    if (isReusingFiles) {
      val latestSnapshots = fileManager.getLatestSnapshots()
      val latestSnapshotVersionInDfs = latestSnapshots.headOption.map(_._1).getOrElse(0L)
      // Any other maintenance wouldn't delete files after this version
      val maxVersionToDelete = Math.max(latestSnapshotVersionInDfs - conf.minVersionsToRetain, 0)
      // Lazy because this can read from DFS, and is only needed for files old enough
      lazy val dfsFilesInLatestSnapshots = latestSnapshots.flatMap { case (version, uniqueId) =>
        fileManager.getDfsFileNamesInSnapshot(version, uniqueId)
      }.toSet

      val replacements = mutable.HashMap[String, RocksDBImmutableFile]()
      val newFileMapping = snapshot.fileMapping.map {
        case (localFileName, snapshotFile) if snapshotFile.reusedFromVersion.isDefined =>
          val mappedDfsFileName = snapshotFile.immutableFile.dfsFileName
          val reusedFile = rocksDBFileMapping.getUploadedReplacement(mappedDfsFileName)
            .getOrElse(snapshotFile)
          if (reusedFile.reusedFromVersion.get <= maxVersionToDelete &&
              !dfsFilesInLatestSnapshots.contains(reusedFile.immutableFile.dfsFileName)) {
            // Don't reuse the file, lets upload a new one
            val newDfsFileName = fileManager.newDFSFileName(localFileName, snapshot.dfsFileSuffix)
            val newDfsFile = RocksDBImmutableFile(
              localFileName, newDfsFileName, snapshotFile.immutableFile.sizeBytes)
            replacements.put(mappedDfsFileName, newDfsFile)
            localFileName -> RocksDBSnapshotFile(newDfsFile, reusedFromVersion = None)
          } else {
            localFileName -> reusedFile
          }
        case other => other
      }.toMap
      (snapshot.copy(fileMapping = newFileMapping), replacements)
    } else {
      (snapshot, Map.empty)
    }
  }

  /** Release all resources */
  def close(): Unit = {
    // Acquire DB instance lock and release at the end to allow for synchronized access
    try {
      closeDB()

      readOptions.close()
      writeOptions.close()
      flushOptions.close()
      nativeStats.close()
      rocksDbOptions.close()
      dbLogger.close()
      // In unbounded memory mode each RocksDB instance owns its LRUCache. Without explicit
      // close() the native C++ cache object is only freed when the JVM GC finalizes the Java
      // wrapper -- which rarely happens under low heap pressure. Closing explicitly here
      // ensures native memory is reclaimed deterministically when the instance is released.
      // In bounded mode the cache is a shared singleton managed by RocksDBMemoryManager
      // and must not be closed here.
      if (!conf.boundedMemoryUsage && lruCache != null) {
        lruCache.close()
      }

      var snapshot = snapshotsToUploadQueue.poll()
      while (snapshot != null) {
        snapshot.close()
        snapshot = snapshotsToUploadQueue.poll()
      }

      // Unregister from RocksDBMemoryManager
      try {
        RocksDBMemoryManager.unregisterInstance(instanceUniqueId)
      } catch {
        case NonFatal(e) =>
          logWarning(log"Failed to unregister from RocksDBMemoryManager " +
            log"${MDC(LogKeys.EXCEPTION, e)}")
      }

      silentDeleteRecursively(localRootDir, "closing RocksDB")
      // Clear internal maps to reset the state
      clearColFamilyMaps()
      fileManager.close()
    } catch {
      case e: Exception =>
        logWarning("Error closing RocksDB", e)
    }
  }

  /** Get the latest version available in the DFS */
  def getLatestVersion(): Long = fileManager.getLatestVersion()

  /** Get the write buffer manager and cache */
  def getWriteBufferManagerAndCache(): (WriteBufferManager, Cache) = (writeBufferManager, lruCache)

  /**
   * Called by commit() to retrieve the checkpoint information to be
   * passed back to the stateful operator. It will return the information for the latest
   * state store checkpointing.
   */
  private def getLatestCheckpointInfo: StateStoreCheckpointInfo = {
    StateStoreCheckpointInfo(
      partitionId,
      loadedVersion,
      lastCommittedStateStoreCkptId,
      lastCommitBasedStateStoreCkptId)
  }

  /** Get current instantaneous statistics */
  private def metrics: RocksDBMetrics = {
    import HistogramType._
    val totalSSTFilesBytes = getDBProperty("rocksdb.total-sst-files-size")
    val nativeOpsHistograms = Seq(
      "get" -> DB_GET,
      "put" -> DB_WRITE,
      "compaction" -> COMPACTION_TIME
    ).toMap
    val nativeOpsLatencyMicros = nativeOpsHistograms.transform { (_, typ) =>
      RocksDBNativeHistogram(nativeStats.getHistogramData(typ))
    }
    val nativeOpsMetricTickers = Seq(
      /** Number of cache misses that required reading from local disk */
      "readBlockCacheMissCount" -> BLOCK_CACHE_MISS,
      /** Number of cache hits that read data from RocksDB block cache avoiding local disk read */
      "readBlockCacheHitCount" -> BLOCK_CACHE_HIT,
      /** Number of uncompressed bytes read (from memtables/cache/sst) from DB::Get() */
      "totalBytesRead" -> BYTES_READ,
      /** Number of uncompressed bytes issued by DB::{Put(), Delete(), Merge(), Write()} */
      "totalBytesWritten" -> BYTES_WRITTEN,
      /** The number of uncompressed bytes read from an iterator. */
      "totalBytesReadThroughIterator" -> ITER_BYTES_READ,
      /** Duration of writer requiring to wait for compaction or flush to finish. */
      "writerStallDuration" -> STALL_MICROS,
      /** Number of bytes read during compaction */
      "totalBytesReadByCompaction" -> COMPACT_READ_BYTES,
      /** Number of bytes written during compaction */
      "totalBytesWrittenByCompaction" -> COMPACT_WRITE_BYTES,
      /** Number of bytes written during flush */
      "totalBytesWrittenByFlush" -> FLUSH_WRITE_BYTES
    ).toMap
    val nativeOpsMetrics = nativeOpsMetricTickers.transform { (_, typ) =>
      nativeStats.getTickerCount(typ)
    }

    // Use RocksDBMemoryManager to calculate the memory usage accounting
    val memoryUsage = RocksDBMemoryManager.getInstanceMemoryUsage(instanceUniqueId, getMemoryUsage)

    val totalPinnedBlocksMemUsage = lruCache.getPinnedUsage()
    val pinnedBlocksMemUsage = RocksDBMemoryManager.getInstancePinnedBlocksMemUsage(
      instanceUniqueId, totalPinnedBlocksMemUsage)

    RocksDBMetrics(
      numKeysOnLoadedVersion,
      numKeysOnWritingVersion,
      numInternalKeysOnWritingVersion,
      memoryUsage,
      pinnedBlocksMemUsage,
      totalSSTFilesBytes,
      nativeOpsLatencyMicros,
      // Ensure that the maps are cloned to avoid sharing these Maps
      commitLatencyMs.clone(),
      loadMetrics.clone(),
      bytesCopied = fileManagerMetrics.bytesCopied,
      filesCopied = fileManagerMetrics.filesCopied,
      filesReused = fileManagerMetrics.filesReused,
      lastUploadedSnapshotVersion = lastUploadedSnapshotVersion.get(),
      zipFileBytesUncompressed = fileManagerMetrics.zipFileBytesUncompressed,
      nativeOpsMetrics = nativeOpsMetrics,
      numSnapshotsAutoRepaired = if (performedSnapshotAutoRepair) 1 else 0,
      loadedFromDfs = if (this.loadedFromDfs) 1 else 0)
  }

  /**
   * Function to return RocksDB metrics if the recorded metrics are available and the operator
   * has reached the commit stage for this state store instance and version. If not, we return None
   * @return - Return RocksDBMetrics if available and None otherwise
   */
  def metricsOpt: Option[RocksDBMetrics] = {
    var rocksDBMetricsOpt: Option[RocksDBMetrics] = None
    try {
      rocksDBMetricsOpt = recordedMetrics
    } catch {
      case ex: Exception =>
        logInfo(log"Failed to acquire metrics with exception=${MDC(LogKeys.ERROR, ex)}")
    }
    rocksDBMetricsOpt
  }

  /**
   * Refresh the recorded metrics with the latest metrics.
   */
  private[state] def refreshRecordedMetricsForTest(): Unit = {
    recordedMetrics = Some(metrics)
  }

  private def getDBProperty(property: String): Long = db.getProperty(property).toLong

  /**
   * Returns the current memory usage of this RocksDB instance in bytes.
   * WARNING: This method should only be called from the task thread when
   * RocksDB is in a safe state.
   *
   * This includes memory from all major RocksDB components:
   * - Table readers (indexes and filters in memory)
   * - Memtables (write buffers)
   * - Block cache (cached data blocks)
   * - Block cache pinned usage (blocks pinned in cache)
   *
   * @return Total memory usage in bytes across all tracked components
   */
  def getMemoryUsage: Long = {
    require(db != null && !db.isClosed, "RocksDB must be open to get memory usage")
    RocksDB.mainMemorySources.map(getDBProperty).sum
  }

  /**
   * Updates the cached memory usage if enough time has passed.
   * This is called from task thread operations, so it's already thread-safe.
   */
  def updateMemoryUsageIfNeeded(): Unit = {

    val currentTime = System.currentTimeMillis()
    val timeSinceLastUpdate = currentTime - lastMemoryUpdateTime.get()

    if (timeSinceLastUpdate >= memoryUpdateIntervalMs && db != null && !db.isClosed) {
      try {
        val usage = getMemoryUsage
        lastMemoryUpdateTime.set(currentTime)
        // Report usage to RocksDBMemoryManager
        RocksDBMemoryManager.updateMemoryUsage(
          instanceUniqueId,
          usage,
          conf.boundedMemoryUsage)
      } catch {
        case NonFatal(e) =>
          logDebug(s"Failed to update RocksDB memory usage: ${e.getMessage}")
      }
    }
  }

  private def openDB(): Unit = {
    assert(db == null)
    db = NativeRocksDB.open(rocksDbOptions, workingDir.toString)
    logInfo(log"Opened DB with conf ${MDC(LogKeys.CONFIG, conf)}")
  }

  private def closeDB(ignoreException: Boolean = true): Unit = {
    // Close the open prefix and range scans first: their native iterators must not outlive the
    // db. A failure to close one does not keep the db open.
    // TODO: Full-DB iterators from iterator() and reusable iterators from reusableIterator() are
    // not tracked, so they are not closed here; one still open when the db closes outlives it
    // until its task's completion listener closes it. Scans and iterators opened on a thread
    // without a task, such as the PySpark transformWithState state server's, are not tracked
    // either, and nothing closes one that its reader abandons: the reader has to close it.
    val scanCloseFailure = try {
      closeAllScanIterators()
      None
    } catch {
      case NonFatal(error) => Some(error)
    }
    Utils.tryWithSafeFinally {
      if (db != null) {
        // Cancel and wait until all background work finishes
        db.cancelAllBackgroundWork(true)
        if (ignoreException) {
          // Close the DB instance
          db.close()
        } else {
          // Close the DB instance and throw the exception if any
          db.closeE()
        }
        db = null
      }
    } {
      scanCloseFailure.foreach { error =>
        if (ignoreException) logWarning("Failed to close the open scans of the db", error)
        else throw error
      }
    }
  }

  /** Upload the snapshot to DFS and remove it from snapshots pending */
  private def uploadSnapshot(
      snapshot: RocksDBSnapshot,
      fileManager: RocksDBFileManager,
      snapshotsPendingUpload: Set[RocksDBVersionSnapshotInfo],
      loggingId: String): RocksDBFileManagerMetrics = {
    var fileManagerMetrics: RocksDBFileManagerMetrics = null
    try {
      val uploadTime = timeTakenMs {
        fileManager.saveCheckpointToDfs(
          snapshot.checkpointDir,
          snapshot.version,
          snapshot.numKeys,
          snapshot.numInternalKeys,
          snapshot.fileMapping,
          Some(snapshot.columnFamilyMapping),
          Some(snapshot.maxColumnFamilyId),
          snapshot.uniqueId,
          verifyNonEmptyFilesInZip = conf.verifyNonEmptyFilesInZip
        )
        fileManagerMetrics = fileManager.latestSaveCheckpointMetrics

        val snapshotInfo = RocksDBVersionSnapshotInfo(snapshot.version, snapshot.dfsFileSuffix)
        // We are only removing the uploaded snapshot info from the pending set,
        // to let the file mapping (i.e. query threads) know that the snapshot (i.e. and its files)
        // have been uploaded to DFS. We don't touch the file mapping here to avoid corrupting it.
        snapshotsPendingUpload.remove(snapshotInfo)
      }
      // This is relative aggressive because that even if the uploading succeeds,
      // it is not necessarily the one written to the commit log. But we can always load lineage
      // from commit log so it is fine.
      lineageManager.truncateFromVersion(snapshot.version)
      logInfo(log"${MDC(LogKeys.LOG_ID, loggingId)}: " +
        log"Upload snapshot of version ${MDC(LogKeys.VERSION_NUM, snapshot.version)}, " +
        log"with uniqueId: ${MDC(LogKeys.UUID, snapshot.uniqueId)} " +
        log"time taken: ${MDC(LogKeys.TIME_UNITS, uploadTime)} ms. " +
        log"Current lineage: ${MDC(LogKeys.LINEAGE, lineageManager)}")
      // Compare and update with the version that was just uploaded.
      lastUploadedSnapshotVersion.updateAndGet(v => Math.max(snapshot.version, v))
      // Report snapshot upload event to the coordinator.
      reportSnapshotUploadToCoordinator(snapshot.version)
    } finally {
      snapshot.close()
    }

    fileManagerMetrics
  }

  /** Reports to the coordinator with the event listener that a snapshot finished uploading */
  private def reportSnapshotUploadToCoordinator(version: Long): Unit = {
    if (conf.reportSnapshotUploadLag) {
      // Note that we still report snapshot versions even when changelog checkpointing is disabled.
      // The coordinator needs a way to determine whether upload messages are disabled or not,
      // which would be different between RocksDB and HDFS stores due to changelog checkpointing.
      eventForwarder.foreach(_.reportSnapshotUploaded(version))
    }
  }

  /** Create a native RocksDB logger that forwards native logs to log4j with correct log levels. */
  private def createLogger(): Logger = {
    val dbLogger = new Logger(rocksDbOptions.infoLogLevel()) {
      override def log(infoLogLevel: InfoLogLevel, logMsg: String) = {
        // Map DB log level to log4j levels
        // Warn is mapped to info because RocksDB warn is too verbose
        // Info is mapped to debug because RocksDB info is too verbose
        // (e.g. dumps non-warning stuff like stats)
        val loggingFunc: ( => LogEntry) => Unit = infoLogLevel match {
          case InfoLogLevel.FATAL_LEVEL | InfoLogLevel.ERROR_LEVEL => logError(_)
          case InfoLogLevel.WARN_LEVEL => logInfo(_)
          case InfoLogLevel.INFO_LEVEL | InfoLogLevel.DEBUG_LEVEL => logDebug(_)
          case _ => logTrace(_)
        }
        loggingFunc(log"[NativeRocksDB-${MDC(LogKeys.ROCKS_DB_LOG_LEVEL, infoLogLevel.getValue)}]" +
          log" ${MDC(LogKeys.ROCKS_DB_LOG_MESSAGE, logMsg)}")
      }
    }

    var dbLogLevel = InfoLogLevel.ERROR_LEVEL
    if (log.isWarnEnabled) dbLogLevel = InfoLogLevel.WARN_LEVEL
    if (log.isInfoEnabled) dbLogLevel = InfoLogLevel.INFO_LEVEL
    if (log.isDebugEnabled) dbLogLevel = InfoLogLevel.DEBUG_LEVEL
    dbLogger.setInfoLogLevel(dbLogLevel)
    // The log level set in dbLogger is effective and the one to dbOptions isn't applied to
    // customized logger. We still set it as it might show up in RocksDB config file or logging.
    rocksDbOptions.setInfoLogLevel(dbLogLevel)
    rocksDbOptions.setLogger(dbLogger)
    logInfo(log"Set RocksDB native logging level to ${MDC(LogKeys.ROCKS_DB_LOG_LEVEL, dbLogLevel)}")
    dbLogger
  }

  /** Create a temp directory inside the local root directory */
  private def createTempDir(prefix: String): File = {
    Utils.createDirectory(localRootDir.getAbsolutePath, prefix)
  }

  override protected def logName: String = s"${super.logName} $loggingId"
}

object RocksDB extends Logging {

  /**
   * Computes the exclusive upper bound for a prefix byte array by incrementing the prefix.
   * For example, [0x01, 0x02, 0x03] -> Some([0x01, 0x02, 0x04]).
   * Returns None if the prefix is all 0xFF bytes (no finite upper bound exists).
   */
  def prefixUpperBound(prefix: Array[Byte]): Option[Array[Byte]] = {
    if (prefix.isEmpty) return None

    var i = prefix.length - 1
    while (i >= 0) {
      val incremented = (prefix(i) & 0xFF) + 1
      if (incremented <= 0xFF) {
        val upperBound = java.util.Arrays.copyOf(prefix, i + 1)
        upperBound(i) = incremented.toByte
        return Some(upperBound)
      }
      i -= 1
    }
    None
  }

  val mainMemorySources: Seq[String] = Seq(
    "rocksdb.estimate-table-readers-mem",
    "rocksdb.size-all-mem-tables",
    "rocksdb.block-cache-usage")

  case class RocksDBSnapshot(
      checkpointDir: File,
      version: Long,
      numKeys: Long,
      numInternalKeys: Long,
      columnFamilyMapping: Map[String, ColumnFamilyInfo],
      maxColumnFamilyId: Short,
      dfsFileSuffix: String,
      fileMapping: Map[String, RocksDBSnapshotFile],
      uniqueId: Option[String] = None) {
    def close(): Unit = {
      silentDeleteRecursively(checkpointDir, s"Free up local checkpoint of snapshot $version")
    }
  }

  /** Attempt to delete recursively, and log the error if any */
  private def silentDeleteRecursively(file: File, msg: String): Unit = {
    try {
      Utils.deleteRecursively(file)
    } catch {
      case e: Exception =>
        logWarning(log"Error recursively deleting local dir ${MDC(LogKeys.PATH, file)} " +
          log"while ${MDC(LogKeys.ERROR, msg)}", e)
    }
  }

  private def printLineageItems(lineage: Array[LineageItem]): String = lineage.map {
    case LineageItem(l, optStr) => s"$l:$optStr"
  }.mkString(" ")

  /** Records the duration of running `body` for the next query progress update. */
  private def timeTakenMs(body: => Unit): Long = Utils.timeTakenMs(body)._2
}

// uniquely identifies a Snapshot. Multiple snapshots created for same version will
// use a different dfsFilesUUID, and hence will have different RocksDBVersionSnapshotInfo
case class RocksDBVersionSnapshotInfo(version: Long, dfsFilesUUID: String)

// Encapsulates a RocksDB immutable file, and the information whether it has been previously
// uploaded to DFS. Already uploaded files can be skipped during SST file upload.
case class RocksDBSnapshotFile(
    immutableFile: RocksDBImmutableFile,
    reusedFromVersion: Option[Long]) {
  def isUploaded: Boolean = reusedFromVersion.isDefined
}

// Encapsulates the mapping of local SST files to DFS files. This mapping prevents
// re-uploading the same SST file multiple times to DFS, saving I/O and reducing snapshot
// upload time. During version load, if a DFS file is already present on local file system,
// it will be reused.
// This mapping should only be updated using the Task thread - at version load and commit time.
// If same mapping instance is updated from different threads, it will result in undefined behavior
// (and most likely incorrect mapping state).
// The exceptions are snapshotsPendingUpload and uploadedReplacements, through which the thread that
// uploads a snapshot shares the result of the upload.
class RocksDBFileMapping {

  // Maps a local SST file to the DFS version and DFS file.
  private val localFileMappings: mutable.Map[String, (Long, RocksDBImmutableFile)] =
    mutable.HashMap[String, (Long, RocksDBImmutableFile)]()

  // Keeps track of all snapshots which have not been uploaded yet. This prevents Spark
  // from reusing SST files which have not been yet persisted to DFS,
  val snapshotsPendingUpload: Set[RocksDBVersionSnapshotInfo] = ConcurrentHashMap.newKeySet()

  // Maps the name of a mapped DFS file that was stale when a snapshot was uploaded to the file
  // that was uploaded with the same content instead, and the version of that snapshot. Unlike
  // localFileMappings, which keeps the stale file, this is updated by whichever thread uploaded
  // the snapshot, so it is looked up when a snapshot is uploaded rather than when it is created.
  private val uploadedReplacements =
    new ConcurrentHashMap[String, (Long, RocksDBImmutableFile)]()

  /**
   * Clear everything stored in the file mapping.
   */
  def clear(): Unit = {
    localFileMappings.clear()
    snapshotsPendingUpload.clear()
    uploadedReplacements.clear()
  }

  /**
   * Record the files that were uploaded in place of stale DFS files. Can be called from any
   * thread, once the snapshot of the given version that references the new files is in DFS.
   *
   * @param replacements the uploaded files by the name of the mapped DFS file they replace
   */
  def addUploadedReplacements(
      version: Long,
      replacements: Map[String, RocksDBImmutableFile]): Unit = {
    replacements.foreach { case (mappedDfsFileName, newDfsFile) =>
      // The task and maintenance threads can upload concurrently. Keep the later version, as
      // maintenance deletes its files last.
      uploadedReplacements.merge(mappedDfsFileName, (version, newDfsFile),
        (existing, added) => if (added._1 >= existing._1) added else existing)
    }
  }

  /** Get the file that was uploaded in place of the given mapped DFS file, if any. */
  def getUploadedReplacement(mappedDfsFileName: String): Option[RocksDBSnapshotFile] = {
    Option(uploadedReplacements.get(mappedDfsFileName)).map { case (version, dfsFile) =>
      RocksDBSnapshotFile(dfsFile, reusedFromVersion = Some(version))
    }
  }

  override def toString: String = localFileMappings.toString()

  /**
   * Get the mapped DFS file for the given local file for a DFS load operation.
   * If the currently mapped DFS file was mapped in the same or newer version as the version we
   * want to load (or was generated in a version which has not been uploaded to DFS yet),
   * the mapped DFS file is ignored. In this scenario, the local mapping to this DFS file
   * will be cleared, and function will return None.
   *
   * @note For same version number, this is because we want to make sure we are using
   *       the latest files in DFS, in case the previous zip file has been overwritten in DFS.
   *
   * @return - Option with the DFS file or None
   */
  def getDfsFileForLoad(
      fileManager: RocksDBFileManager,
      localFileName: String,
      versionToLoad: Long): Option[RocksDBImmutableFile] = {
    getDfsFileWithIncompatibilityCheck(
      fileManager,
      localFileName,
      // We can't reuse the current local file since it was added in the same or newer version
      // as the version we want to load
      (fileVersion, _) => fileVersion >= versionToLoad
    ).map(_._1)
  }

  /**
   * Get the mapped DFS file for the given local file for a DFS save (i.e. checkpoint) operation.
   * If the currently mapped DFS file was mapped in the same or newer version as the version we
   * want to save (or was generated in a version which has not been uploaded to DFS yet)
   * or the mapped dfs file isn't the same size as the local file,
   * then the mapped DFS file is ignored. In this scenario, the local mapping to this DFS file
   * will be cleared, and function will return None.
   *
   * @note If the file was added in current version (i.e. versionToSave - 1), we can reuse it.
   *       e.g. we load(v1) -> save(v2), the loaded SST files from version 1 can be reused
   *       in version 2 upload.
   *
   * @return - Option with the DFS file and version or None
   */
  private def getDfsFileForSave(
      fileManager: RocksDBFileManager,
      localFile: File,
      versionToSave: Long): Option[(RocksDBImmutableFile, Long)] = {
    getDfsFileWithIncompatibilityCheck(
      fileManager,
      localFile.getName,
      (dfsFileVersion, dfsFile) =>
        // The DFS file is not the same as the file we want to save, either if
        // the DFS file was added in the same or higher version, or the file size is different
        dfsFileVersion >= versionToSave || dfsFile.sizeBytes != localFile.length()
    )
  }

  private def getDfsFileWithIncompatibilityCheck(
      fileManager: RocksDBFileManager,
      localFileName: String,
      isIncompatible: (Long, RocksDBImmutableFile) => Boolean
  ): Option[(RocksDBImmutableFile, Long)] = {
    localFileMappings.get(localFileName).map { case (dfsFileMappedVersion, dfsFile) =>
      val dfsFileSuffix = fileManager.dfsFileSuffix(dfsFile)
      val versionSnapshotInfo = RocksDBVersionSnapshotInfo(dfsFileMappedVersion, dfsFileSuffix)
      if (isIncompatible(dfsFileMappedVersion, dfsFile) ||
        snapshotsPendingUpload.contains(versionSnapshotInfo)) {
        // the mapped dfs file cannot be used, delete from mapping
        remove(localFileName)
        None
      } else {
        Some((dfsFile, dfsFileMappedVersion))
      }
    }.getOrElse(None)
  }

  /**
   * Remove all local file mappings that are incompatible with the current version we are
   * trying to load.
   *
   * @return seq of purged mappings
   */
  def purgeIncompatibleMappingsForLoad(versionToLoad: Long):
  Seq[(String, (Long, RocksDBImmutableFile))] = {
    val filesToRemove = localFileMappings.filter {
      case (_, (dfsFileMappedVersion, _)) =>
        dfsFileMappedVersion >= versionToLoad
    }.toSeq
    filesToRemove.foreach { case (localFileName, _) =>
      remove(localFileName)
    }
    // Same for the replacements: the snapshot that uploaded them can be overwritten in DFS.
    uploadedReplacements.values().removeIf(_._1 >= versionToLoad)
    filesToRemove
  }

  def mapToDfsFile(
      localFileName: String,
      dfsFile: RocksDBImmutableFile,
      version: Long): Unit = {
    localFileMappings.put(localFileName, (version, dfsFile))
  }

  def remove(localFileName: String): Unit = {
    localFileMappings.remove(localFileName)
  }

  private def syncWithLocalState(localFiles: Seq[File]): Unit = {
    val localFileNames = localFiles.map(_.getName).toSet
    val deletedFiles = localFileMappings.keys.filterNot(localFileNames.contains)

    deletedFiles.foreach(localFileMappings.remove)

    val mappedDfsFileNames = localFileMappings.values.map(_._2.dfsFileName).toSet
    uploadedReplacements.keySet().removeIf(!mappedDfsFileNames.contains(_))
  }

  // Generates the DFS file names for local Immutable files in checkpoint directory, and
  // returns the mapping from local fileName in checkpoint directory to generated DFS file.
  // If the DFS file has been previously uploaded - the snapshot file isUploaded flag is set
  // to true.
  def createSnapshotFileMapping(
      fileManager: RocksDBFileManager,
      checkpointDir: File,
      version: Long): (String, Map[String, RocksDBSnapshotFile]) = {
    val (localImmutableFiles, _) = fileManager.listRocksDBFiles(checkpointDir)
    // UUID used to prefix files uploaded to DFS as part of commit
    val dfsFilesSuffix = UUID.randomUUID().toString
    val snapshotFileMapping = localImmutableFiles.map { f =>
      val localFileName = f.getName
      val existingDfsFileAndVersion = getDfsFileForSave(fileManager, f, version)
      val (dfsFile, reusedFromVersion) = existingDfsFileAndVersion match {
        case Some((file, version)) => (file, Some(version))
        case None =>
          val newDfsFileName = fileManager.newDFSFileName(localFileName, dfsFilesSuffix)
          val newDfsFile =
            RocksDBImmutableFile(localFileName, newDfsFileName, sizeBytes = f.length())
          mapToDfsFile(localFileName, newDfsFile, version)
          (newDfsFile, None)
      }
      localFileName -> RocksDBSnapshotFile(dfsFile, reusedFromVersion)
    }.toMap

    syncWithLocalState(localImmutableFiles)

    val rocksDBSnapshotInfo = RocksDBVersionSnapshotInfo(version, dfsFilesSuffix)
    snapshotsPendingUpload.add(rocksDBSnapshotInfo)
    (dfsFilesSuffix, snapshotFileMapping)
  }
}


/** Mutable and reusable pair of byte arrays */
class ByteArrayPair(var key: Array[Byte] = null, var value: Array[Byte] = null) {
  def set(key: Array[Byte], value: Array[Byte]): ByteArrayPair = {
    this.key = key
    this.value = value
    this
  }
}


/**
 * Configurations for optimizing RocksDB
 * @param compactOnCommit Whether to compact RocksDB data before commit / checkpointing
 */
case class RocksDBConf(
    minVersionsToRetain: Int,
    minVersionsToDelete: Long,
    minDeltasForSnapshot: Int,
    compactOnCommit: Boolean,
    enableChangelogCheckpointing: Boolean,
    blockSizeKB: Long,
    blockCacheSizeMB: Long,
    lockAcquireTimeoutMs: Long,
    resetStatsOnLoad : Boolean,
    formatVersion: Int,
    trackTotalNumberOfRows: Boolean,
    maxOpenFiles: Int,
    writeBufferSizeMB: Long,
    maxWriteBufferNumber: Int,
    boundedMemoryUsage: Boolean,
    totalMemoryUsageMB: Long,
    writeBufferCacheRatio: Double,
    highPriorityPoolRatio: Double,
    memoryUpdateIntervalMs: Long,
    compressionCodec: String,
    verifyNonEmptyFilesInZip: Boolean,
    checkStaleReusedFilesInSnapshot: Boolean,
    truncateLineageOnLoad: Boolean,
    allowFAllocate: Boolean,
    compression: String,
    reportSnapshotUploadLag: Boolean,
    maxVersionsToDeletePerMaintenance: Int,
    fileChecksumEnabled: Boolean,
    fileChecksumThreadPoolSize: Int,
    rowChecksumEnabled: Boolean,
    rowChecksumReadVerificationRatio: Long,
    mergeOperatorVersion: Int,
    stateStoreConf: StateStoreConf)

object RocksDBConf {
  /** Common prefix of all confs in SQLConf that affects RocksDB */
  val ROCKSDB_SQL_CONF_NAME_PREFIX = "spark.sql.streaming.stateStore.rocksdb"

  private abstract class ConfEntry(name: String, val default: String) {
    def fullName: String = name.toLowerCase(Locale.ROOT)
  }

  private case class SQLConfEntry(name: String, override val default: String)
    extends ConfEntry(name, default) {

    override def fullName: String =
      s"$ROCKSDB_SQL_CONF_NAME_PREFIX.${name}".toLowerCase(Locale.ROOT)
  }

  private case class ExtraConfEntry(name: String, override val default: String)
    extends ConfEntry(name, default)

  // Configuration that specifies whether to compact the RocksDB data every time data is committed
  private val COMPACT_ON_COMMIT_CONF = SQLConfEntry("compactOnCommit", "false")
  private val ENABLE_CHANGELOG_CHECKPOINTING_CONF = SQLConfEntry(
    "changelogCheckpointing.enabled", "false")
  private val BLOCK_SIZE_KB_CONF = SQLConfEntry("blockSizeKB", "4")
  private val BLOCK_CACHE_SIZE_MB_CONF = SQLConfEntry("blockCacheSizeMB", "8")
  // See SPARK-42794 for details.
  private val LOCK_ACQUIRE_TIMEOUT_MS_CONF = SQLConfEntry("lockAcquireTimeoutMs", "120000")
  private val RESET_STATS_ON_LOAD = SQLConfEntry("resetStatsOnLoad", "true")
  // Config to specify the number of open files that can be used by the DB. Value of -1 means
  // that files opened are always kept open.
  private val MAX_OPEN_FILES_CONF = SQLConfEntry("maxOpenFiles", "-1")
  // Configuration to set the RocksDB format version. When upgrading the RocksDB version in Spark,
  // it may introduce a new table format version that can not be supported by an old RocksDB version
  // used by an old Spark version. Hence, we store the table format version in the checkpoint when
  // a query starts and use it in the entire lifetime of the query. This will ensure the user can
  // still rollback their Spark version for an existing query when RocksDB changes its default
  // table format in a new version. See
  // https://github.com/facebook/rocksdb/wiki/RocksDB-Compatibility-Between-Different-Releases
  // for the RocksDB compatibility guarantee.
  //
  // Note: this is also defined in `SQLConf.STATE_STORE_ROCKSDB_FORMAT_VERSION`. These two
  // places should be updated together.
  private val FORMAT_VERSION = SQLConfEntry("formatVersion", "5")

  // Flag to enable/disable tracking the total number of rows.
  // When this is enabled, this class does additional lookup on write operations (put/delete) to
  // track the changes of total number of rows, which would help observability on state store.
  // The additional lookups bring non-trivial overhead on write-heavy workloads - if your query
  // does lots of writes on state, it would be encouraged to turn off the config and turn on
  // again when you really need the know the number for observability/debuggability.
  private val TRACK_TOTAL_NUMBER_OF_ROWS = SQLConfEntry("trackTotalNumberOfRows", "true")

  // RocksDB Memory Management Related Configurations
  // Configuration to control maximum size of MemTable in RocksDB
  val WRITE_BUFFER_SIZE_MB_CONF_KEY = "writeBufferSizeMB"
  private val WRITE_BUFFER_SIZE_MB_CONF = SQLConfEntry(WRITE_BUFFER_SIZE_MB_CONF_KEY, "-1")

  // Configuration to set maximum number of MemTables in RocksDB, both active and immutable.
  // If the active MemTable fills up and the total number of MemTables is larger than
  // maxWriteBufferNumber, then RocksDB will stall further writes.
  // This may happen if the flush process is slower than the write rate.
  val MAX_WRITE_BUFFER_NUMBER_CONF_KEY = "maxWriteBufferNumber"
  private val MAX_WRITE_BUFFER_NUMBER_CONF = SQLConfEntry(MAX_WRITE_BUFFER_NUMBER_CONF_KEY, "-1")

  // Config to determine whether RocksDB memory usage will be bounded for a given executor
  val BOUNDED_MEMORY_USAGE_CONF_KEY = "boundedMemoryUsage"
  private val BOUNDED_MEMORY_USAGE_CONF = SQLConfEntry(BOUNDED_MEMORY_USAGE_CONF_KEY, "false")

  // Total memory to be occupied by all RocksDB state store instances on this executor
  val MAX_MEMORY_USAGE_MB_CONF_KEY = "maxMemoryUsageMB"
  private val MAX_MEMORY_USAGE_MB_CONF = SQLConfEntry("maxMemoryUsageMB", "500")

  // Memory to be occupied by memtables as part of the cache
  val WRITE_BUFFER_CACHE_RATIO_CONF_KEY = "writeBufferCacheRatio"
  private val WRITE_BUFFER_CACHE_RATIO_CONF = SQLConfEntry(WRITE_BUFFER_CACHE_RATIO_CONF_KEY,
    "0.5")

  // Memory to be occupied by index and filter blocks as part of the cache
  val HIGH_PRIORITY_POOL_RATIO_CONF_KEY = "highPriorityPoolRatio"
  private val HIGH_PRIORITY_POOL_RATIO_CONF = SQLConfEntry(HIGH_PRIORITY_POOL_RATIO_CONF_KEY,
    "0.1")

  // Memory usage update interval for unmanaged memory tracking
  val MEMORY_UPDATE_INTERVAL_MS_CONF_KEY = "memoryUpdateIntervalMs"
  private val MEMORY_UPDATE_INTERVAL_MS_CONF = SQLConfEntry(MEMORY_UPDATE_INTERVAL_MS_CONF_KEY,
    "1000")


  // Allow files to be pre-allocated on disk using fallocate
  // Disabling may slow writes, but can solve an issue where
  // significant quantities of disk are wasted if there are
  // many smaller concurrent state-stores running with the
  // spark context
  val ALLOW_FALLOCATE_CONF_KEY = "allowFAllocate"
  private val ALLOW_FALLOCATE_CONF = SQLConfEntry(ALLOW_FALLOCATE_CONF_KEY, "true")

  // Pass as compression type to RocksDB.
  val COMPRESSION_KEY = "compression"
  private val COMPRESSION_CONF = SQLConfEntry(COMPRESSION_KEY, "lz4")

  // Config to determine whether we should verify that the files written
  // to the RocksDB snapshot zip file are not empty.
  val VERIFY_NON_EMPTY_FILES_IN_ZIP_CONF_KEY = "verifyNonEmptyFilesInZip"
  private val VERIFY_NON_EMPTY_FILES_IN_ZIP_CONF =
    SQLConfEntry(VERIFY_NON_EMPTY_FILES_IN_ZIP_CONF_KEY, "true")

  // Config to determine whether we should check for stale reused files
  // when uploading a snapshot, in maintenance or in a commit that forces a snapshot.
  val CHECK_STALE_REUSED_FILES_IN_SNAPSHOT_CONF_KEY = "checkStaleReusedFilesInSnapshot"
  private val CHECK_STALE_REUSED_FILES_IN_SNAPSHOT_CONF =
    SQLConfEntry(CHECK_STALE_REUSED_FILES_IN_SNAPSHOT_CONF_KEY, "true")

  // Kill switch for truncating the checkpoint v2 lineage to the loaded snapshot when a version
  // is reloaded from the checkpoint location.
  val TRUNCATE_LINEAGE_ON_LOAD_CONF_KEY = "truncateLineageOnLoad"
  private val TRUNCATE_LINEAGE_ON_LOAD_CONF =
    SQLConfEntry(TRUNCATE_LINEAGE_ON_LOAD_CONF_KEY, "true")

  // Configuration to set the merge operator version for backward compatibility.
  // Version 1 (default): Uses comma "," as delimiter for StringAppendOperator
  // Version 2: Uses empty string "" as delimiter (no delimiter, direct concatenation)
  //
  // Note: this is also defined in `SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION`.
  // These two places should be updated together.
  val MERGE_OPERATOR_VERSION_CONF_KEY = "mergeOperatorVersion"
  private val MERGE_OPERATOR_VERSION_CONF = SQLConfEntry(MERGE_OPERATOR_VERSION_CONF_KEY, "2")

  val MERGE_OPERATOR_VALID_VERSIONS: Seq[Int] = Seq(1, 2)

  def apply(storeConf: StateStoreConf): RocksDBConf = {
    val sqlConfs = CaseInsensitiveMap[String](storeConf.sqlConfs)
    val extraConfs = CaseInsensitiveMap[String](storeConf.extraOptions)

    def getConfigMap(conf: ConfEntry): CaseInsensitiveMap[String] = {
      conf match {
        case _: SQLConfEntry => sqlConfs
        case _: ExtraConfEntry => extraConfs
      }
    }

    def getBooleanConf(conf: ConfEntry): Boolean = {
      Try { getConfigMap(conf).getOrElse(conf.fullName, conf.default).toBoolean } getOrElse {
        throw new IllegalArgumentException(s"Invalid value for '${conf.fullName}', must be boolean")
      }
    }

    def getIntConf(conf: ConfEntry): Int = {
      Try { getConfigMap(conf).getOrElse(conf.fullName, conf.default).toInt } getOrElse {
        throw new IllegalArgumentException(s"Invalid value for '${conf.fullName}', " +
          "must be an integer")
      }
    }

    def getRatioConf(conf: ConfEntry): Double = {
      Try {
        getConfigMap(conf).getOrElse(conf.fullName, conf.default).toDouble
      } filter { config => config >= 0.0 && config <= 1.0 } getOrElse {
        throw new IllegalArgumentException(s"Invalid value for '${conf.fullName}', " +
          "must be a ratio between 0.0 and 1.0")
      }
    }

    def getLongConf(conf: ConfEntry): Long = {
      Try { getConfigMap(conf).getOrElse(conf.fullName, conf.default).toLong } getOrElse {
        throw new IllegalArgumentException(
          s"Invalid value for '${conf.fullName}', must be a long"
        )
      }
    }

    def getPositiveLongConf(conf: ConfEntry): Long = {
      Try {
        getConfigMap(conf).getOrElse(conf.fullName, conf.default).toLong
      } filter { _ >= 0 } getOrElse {
        throw new IllegalArgumentException(
          s"Invalid value for '${conf.fullName}', must be a positive integer")
      }
    }

    def getPositiveIntConf(conf: ConfEntry): Int = {
      Try {
        getConfigMap(conf).getOrElse(conf.fullName, conf.default).toInt
      } filter { _ >= 0 } getOrElse {
        throw new IllegalArgumentException(
          s"Invalid value for '${conf.fullName}', must be a positive integer")
      }
    }

    def getStringConf(conf: ConfEntry): String = {
      Try { getConfigMap(conf).getOrElse(conf.fullName, conf.default) } getOrElse {
        throw new IllegalArgumentException(
          s"Invalid value for '${conf.fullName}', must be a string"
        )
      }
    }

    RocksDBConf(
      storeConf.minVersionsToRetain,
      storeConf.minVersionsToDelete,
      storeConf.minDeltasForSnapshot,
      getBooleanConf(COMPACT_ON_COMMIT_CONF),
      getBooleanConf(ENABLE_CHANGELOG_CHECKPOINTING_CONF),
      getPositiveLongConf(BLOCK_SIZE_KB_CONF),
      getPositiveLongConf(BLOCK_CACHE_SIZE_MB_CONF),
      getPositiveLongConf(LOCK_ACQUIRE_TIMEOUT_MS_CONF),
      getBooleanConf(RESET_STATS_ON_LOAD),
      getPositiveIntConf(FORMAT_VERSION),
      getBooleanConf(TRACK_TOTAL_NUMBER_OF_ROWS),
      getIntConf(MAX_OPEN_FILES_CONF),
      getLongConf(WRITE_BUFFER_SIZE_MB_CONF),
      getIntConf(MAX_WRITE_BUFFER_NUMBER_CONF),
      getBooleanConf(BOUNDED_MEMORY_USAGE_CONF),
      getLongConf(MAX_MEMORY_USAGE_MB_CONF),
      getRatioConf(WRITE_BUFFER_CACHE_RATIO_CONF),
      getRatioConf(HIGH_PRIORITY_POOL_RATIO_CONF),
      getPositiveLongConf(MEMORY_UPDATE_INTERVAL_MS_CONF),
      storeConf.compressionCodec,
      getBooleanConf(VERIFY_NON_EMPTY_FILES_IN_ZIP_CONF),
      getBooleanConf(CHECK_STALE_REUSED_FILES_IN_SNAPSHOT_CONF),
      getBooleanConf(TRUNCATE_LINEAGE_ON_LOAD_CONF),
      getBooleanConf(ALLOW_FALLOCATE_CONF),
      getStringConf(COMPRESSION_CONF),
      storeConf.reportSnapshotUploadLag,
      storeConf.maxVersionsToDeletePerMaintenance,
      storeConf.checkpointFileChecksumEnabled,
      storeConf.fileChecksumThreadPoolSize,
      storeConf.rowChecksumEnabled,
      storeConf.rowChecksumReadVerificationRatio,
      getPositiveIntConf(MERGE_OPERATOR_VERSION_CONF),
      storeConf)
  }

  def apply(): RocksDBConf = apply(new StateStoreConf())
}

/** Class to represent stats from each commit. */
case class RocksDBMetrics(
    numCommittedKeys: Long,
    numUncommittedKeys: Long,
    numInternalKeys: Long,
    totalMemUsageBytes: Long,
    pinnedBlocksMemUsage: Long,
    totalSSTFilesBytes: Long,
    nativeOpsHistograms: Map[String, RocksDBNativeHistogram],
    lastCommitLatencyMs: Map[String, Long],
    loadMetrics: Map[String, Long],
    filesCopied: Long,
    bytesCopied: Long,
    filesReused: Long,
    zipFileBytesUncompressed: Option[Long],
    nativeOpsMetrics: Map[String, Long],
    lastUploadedSnapshotVersion: Long,
    numSnapshotsAutoRepaired: Long,
    loadedFromDfs: Long) {
  def json: String = Serialization.write(this)(RocksDBMetrics.format)
}

object RocksDBMetrics {
  val format: Formats = Serialization.formats(NoTypeHints)
}

/** Class to wrap RocksDB's native histogram */
case class RocksDBNativeHistogram(
    sum: Long, avg: Double, stddev: Double, median: Double, p95: Double, p99: Double, count: Long) {
  def json: String = Serialization.write(this)(RocksDBMetrics.format)
}

object RocksDBNativeHistogram {
  def apply(nativeHist: HistogramData): RocksDBNativeHistogram = {
    RocksDBNativeHistogram(
      nativeHist.getSum,
      nativeHist.getAverage,
      nativeHist.getStandardDeviation,
      nativeHist.getMedian,
      nativeHist.getPercentile95,
      nativeHist.getPercentile99,
      nativeHist.getCount)
  }
}

/**
 * A helper class to manage the lineage information when checkpoint unique id is enabled.
 * "lineage" is an array of LineageItem (version, uniqueId) pair.
 *
 * The first item of "lineage" should normally be the version of a snapshot, except
 * for the first few versions. Because they are solely loaded from changelog file.
 * (i.e. with default minDeltasForSnapshot, there is only 1_uuid1.changelog, no 1_uuid1.zip)
 *
 * The last item of "lineage" corresponds to one version before the to-be-committed version.
 */
private[sql] class RocksDBLineageManager {
  @volatile private var lineage: Array[LineageItem] = Array.empty

  override def toString: String = synchronized {
    lineage.map {
      case LineageItem(version, uuid) => s"$version: $uuid"
    }.mkString(" ")
  }

  def appendLineageItem(item: LineageItem): Unit = synchronized {
    lineage = lineage :+ item
  }

  def truncateFromVersion(versionToKeep: Long): Unit = synchronized {
    resetLineage(getLineageForCurrVersion().filter(i => i.version >= versionToKeep))
  }

  def resetLineage(newLineage: Array[LineageItem]): Unit = synchronized {
    lineage = newLineage
  }

  def getLineageForCurrVersion(): Array[LineageItem] = synchronized {
    lineage.clone()
  }

  def contains(item: LineageItem): Boolean = synchronized {
    lineage.contains(item)
  }

  def clear(): Unit = synchronized {
    lineage = Array.empty
  }
}
