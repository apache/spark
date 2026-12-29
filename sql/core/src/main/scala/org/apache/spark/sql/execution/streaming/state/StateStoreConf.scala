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

import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperatorStateInfo
import org.apache.spark.sql.internal.SQLConf

/** A class that contains configuration parameters for [[StateStore]]s. */
class StateStoreConf(
    // Should be private because it could be null under serialization (due to
    // the transient annotation)
    @transient private val sqlConf: SQLConf,
    val extraOptions: Map[String, String] = Map.empty)
  extends Serializable {

  def this() = this(new SQLConf)

  /**
   * Total number of maintenance threads. Split evenly between the snapshot
   * and cleanup thread pools. Each pool needs at least 1 thread, so the
   * minimum is 2.
   */
  val numStateStoreMaintenanceThreads: Int = sqlConf.numStateStoreMaintenanceThreads

  /** Ratio of threads for snapshot pool. Remainder goes to cleanup.
   *  Each pool gets at least 1 thread and the total is never exceeded. */
  val snapshotToCleanupThreadRatio: Double = sqlConf.snapshotToCleanupThreadRatio

  /**
   * Timeout for state store maintenance operations to complete on shutdown
   */
  val stateStoreMaintenanceShutdownTimeout: Long = sqlConf.stateStoreMaintenanceShutdownTimeout

  /**
   * Timeout to wait for tasks to respond to cancellation after force shutdown is initiated
   */
  val stateStoreMaintenanceForceShutdownTimeout: Long =
    sqlConf.stateStoreMaintenanceForceShutdownTimeout

  val stateStoreMaintenanceProcessingTimeout: Long = sqlConf.stateStoreMaintenanceProcessingTimeout

  /**
   * Minimum number of delta files in a chain after which HDFSBackedStateStore will
   * consider generating a snapshot.
   */
  val minDeltasForSnapshot: Int = sqlConf.stateStoreMinDeltasForSnapshot

  /** Whether we should enable automatic snapshot repair */
  val autoSnapshotRepairEnabled: Boolean = sqlConf.stateStoreAutoSnapshotRepairEnabled

  /** Number of failures before activating auto snapshot repair when enabled */
  val autoSnapshotRepairNumFailuresBeforeActivating: Int =
    sqlConf.stateStoreAutoSnapshotRepairNumFailuresBeforeActivating

  /** Maximum number of change files allowed to be replayed when auto snapshot repair is enabled */
  val autoSnapshotRepairMaxChangeFileReplay: Int =
    sqlConf.stateStoreAutoSnapshotRepairMaxChangeFileReplay

  /** Minimum versions a State Store implementation should retain to allow rollbacks */
  val minVersionsToRetain: Int = sqlConf.minBatchesToRetain

  /**
   * Minimum number of stale checkpoint versions that need to be present in the DFS
   * checkpoint directory for old state checkpoint version deletion to be invoked.
   * This is to amortize the cost of discovering and deleting old checkpoint versions.
   */
  val minVersionsToDelete: Long =
    Math.round(sqlConf.ratioExtraSpaceAllowedInCheckpoint * sqlConf.minBatchesToRetain)

  /** Maximum count of versions a State Store implementation should retain in memory */
  val maxVersionsToRetainInMemory: Int = sqlConf.maxBatchesToRetainInMemory

  /** Maximum number of versions to delete per maintenance operation */
  val maxVersionsToDeletePerMaintenance: Int = sqlConf.maxVersionsToDeletePerMaintenance

  /**
   * Optional fully qualified name of the subclass of [[StateStoreProvider]]
   * managing state data. That is, the implementation of the State Store to use.
   */
  val providerClass: String = sqlConf.stateStoreProviderClass

  /** Whether validate the underlying format or not. */
  val formatValidationEnabled: Boolean = sqlConf.stateStoreFormatValidationEnabled

  /**
   * Whether to validate StateStore commits for ForeachBatch sinks to ensure all partitions
   * are processed. This helps detect incomplete processing due to operations like show()
   * or limit().
   */
  val commitValidationEnabled = sqlConf.stateStoreCommitValidationEnabled

  /**
   * Whether to keep a state file that already exists for the same version instead of
   * replacing it, so that a later attempt of a task cannot delete a committed state file.
   */
  val keepExistingFiles: Boolean = sqlConf.stateStoreKeepExistingFiles

  /**
   * Whether to validate the value side. This config is applied to both validators as below:
   *
   * - whether to validate the value format when the format validation is enabled.
   * - whether to validate the value schema when the state schema check is enabled.
   */
  val formatValidationCheckValue: Boolean =
    extraOptions.getOrElse(StateStoreConf.FORMAT_VALIDATION_CHECK_VALUE_CONFIG, "true") == "true"

  /** Whether to skip null values for hash based stream-stream joins. */
  val skipNullsForStreamStreamJoins: Boolean = sqlConf.stateStoreSkipNullsForStreamStreamJoins

  /** Whether stream-stream join state format V4 probes may reuse native RocksDB iterators. */
  val reuseJoinProbeIterators: Boolean = sqlConf.stateStoreRocksDBReuseJoinProbeIterators

  /** The compression codec used to compress delta and snapshot files. */
  val compressionCodec: String = sqlConf.stateStoreCompressionCodec

  /** Whether file checksum generation and verification is enabled. */
  val checkpointFileChecksumEnabled: Boolean =
    sqlConf.checkpointFileChecksumEnabled && sqlConf.stateStoreCheckpointFormatVersion >= 2

  /** Number of threads for the file checksum thread pool (0 to disable). */
  val fileChecksumThreadPoolSize: Int = sqlConf.stateStoreFileChecksumThreadPoolSize

  /** whether to validate state schema during query run. */
  val stateSchemaCheckEnabled = sqlConf.isStateSchemaCheckEnabled

  /** The interval of maintenance tasks. */
  val maintenanceInterval = sqlConf.streamingMaintenanceInterval

  /** The interval of maintenance tasks. */
  val stateStoreEncodingFormat = sqlConf.stateStoreEncodingFormat

  /**
   * When creating new state store checkpoint, which format version to use.
   */
  val enableStateStoreCheckpointIds =
    StatefulOperatorStateInfo.enableStateStoreCheckpointIds(sqlConf)

  /**
   * Whether to skip checksum creation if file missing checksum.
   *
   * Consider the case using STATE_STORE_CHECKPOINT_FORMAT_VERSION = 1 when a batch fails but state
   * files are written. If on the next run, we try to upload both a new state file and a file
   * checksum, the file could fail to be uploaded but the file checksum is uploaded successfully.
   * This would lead to a situation where the old file could be loaded and compared with the new
   * file checksum, which would fail the checksum verification. This issue does not happen when
   * STATE_STORE_CHECKPOINT_FORMAT_VERSION = 2 since each batch run unique ids will be created.
   */
  val checkpointFileChecksumSkipCreationIfFileMissingChecksum: Boolean =
    sqlConf.checkpointFileChecksumSkipCreationIfFileMissingChecksum &&
    !enableStateStoreCheckpointIds

  /**
   * Whether the coordinator is reporting state stores trailing behind in snapshot uploads.
   */
  val reportSnapshotUploadLag: Boolean =
    sqlConf.stateStoreCoordinatorReportSnapshotUploadLag

  /** Whether to unload the store on task completion. */
  val unloadOnCommit = sqlConf.stateStoreUnloadOnCommit

  /** whether to enable checksum for state store rows. */
  val rowChecksumEnabled = sqlConf.stateStoreRowChecksumEnabled

  /** How often should we do row checksum verification when rows are read from the state store. */
  val rowChecksumReadVerificationRatio: Long = sqlConf.stateStoreRowChecksumReadVerificationRatio

  /** The version of the state store checkpoint format. */
  val stateStoreCheckpointFormatVersion: Int = sqlConf.stateStoreCheckpointFormatVersion

  /**
   * Additional configurations related to state store. This will capture all configs in
   * SQLConf that start with `spark.sql.streaming.stateStore.`
   */
  val sqlConfs: Map[String, String] =
    sqlConf.getAllConfs.filter(_._1.startsWith("spark.sql.streaming.stateStore."))
}

object StateStoreConf {
  val FORMAT_VALIDATION_CHECK_VALUE_CONFIG = "formatValidationCheckValue"

  val empty = new StateStoreConf()

  def apply(conf: SQLConf): StateStoreConf = new StateStoreConf(conf)
}
