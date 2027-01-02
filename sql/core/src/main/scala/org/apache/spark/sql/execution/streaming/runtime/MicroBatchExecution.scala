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

package org.apache.spark.sql.execution.streaming.runtime

import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable.{Map => MutableMap}
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkException, SparkIllegalArgumentException, SparkIllegalStateException}
import org.apache.spark.internal.LogKeys
import org.apache.spark.internal.LogKeys._
import org.apache.spark.sql.catalyst.analysis.{ResolveDeduplicate, V2Reference}
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet, CurrentBatchTimestamp, CurrentDate, CurrentTimestamp, CurrentTimestampNanos, FileSourceMetadataAttribute, LocalTimestamp, LocalTimestampNanos}
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PushDownLeftSemiAntiJoin}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, AsOfJoin, Deduplicate, DeduplicateWithinWatermark, Distinct, FlatMapGroupsInPandasWithState, FlatMapGroupsWithState, GlobalLimit, Join, LeafNode, LocalRelation, LogicalPlan, Project, StreamSourceAwareLogicalPlan, TransformWithState, TransformWithStateInPySpark}
import org.apache.spark.sql.catalyst.streaming.{StreamingRelationV2, StreamingSourceIdentifyingName, Unassigned, WriteToStream}
import org.apache.spark.sql.catalyst.trees.TreePattern.CURRENT_LIKE
import org.apache.spark.sql.catalyst.util.truncatedString
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.classic.ClassicConversions.castToImpl
import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, TableCapability, TransactionalCatalogPlugin}
import org.apache.spark.sql.connector.read.streaming.{MicroBatchStream, Offset => OffsetV2, ReadLimit, SparkDataStream, SupportsAdmissionControl, SupportsRealTimeMode, SupportsTriggerAvailableNow}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.{SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, RealTimeStreamScanExec, StreamingDataSourceV2Relation, StreamingDataSourceV2ScanRelation, StreamWriterCommitProgress, WriteToDataSourceV2Exec}
import org.apache.spark.sql.execution.datasources.v2.state.metadata.StateMetadataPartitionReader
import org.apache.spark.sql.execution.streaming.{AvailableNowTrigger, Offset, OneTimeTrigger, ProcessingTimeTrigger, RealTimeTrigger, Sink, Source, StreamingQueryPlanTraverseHelper}
import org.apache.spark.sql.execution.streaming.checkpointing.{CheckpointFileManager, CheckpointVersionManager, CommitLog, CommitLogType, CommitMetadataV3, OffsetLogType, OffsetSeqBase, OffsetSeqLog, OffsetSeqMetadata, OffsetSeqMetadataBase, OffsetSeqMetadataV2, SinkMetadataInfo}
import org.apache.spark.sql.execution.streaming.operators.stateful.{StatefulOperatorStateInfo, StatefulOpStateStoreCheckpointInfo, StateStoreWriter}
import org.apache.spark.sql.execution.streaming.runtime.StreamingCheckpointConstants.{DIR_NAME_COMMITS, DIR_NAME_OFFSETS, DIR_NAME_STATE}
import org.apache.spark.sql.execution.streaming.sources.{ForeachBatchSink, WriteToMicroBatchDataSource, WriteToMicroBatchDataSourceV1}
import org.apache.spark.sql.execution.streaming.state.{OfflineStateRepartitionUtils, RocksDBStateStoreProvider, StateSchemaBroadcast, StateStoreErrors}
import org.apache.spark.sql.execution.streaming.utils.StreamingUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.PartitionOffsetWithIndex
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.util.{Clock, ErrorNotifier, SerializableConfiguration, Utils}

class MicroBatchExecution(
    sparkSession: SparkSession,
    trigger: Trigger,
    triggerClock: Clock,
    extraOptions: Map[String, String],
    plan: WriteToStream)
  extends StreamExecution(
    sparkSession, plan.name, plan.resolvedCheckpointLocation, plan.inputQuery, plan.sink, trigger,
    triggerClock, plan.outputMode, plan.deleteCheckpointOnStop) with AsyncLogPurge {

  /**
   * Keeps track of the latest execution context
   */
  @volatile private var latestExecutionContext: StreamExecutionContext =
    new MicroBatchExecutionContext(
      id,
      runId,
      name,
      triggerClock,
      Seq.empty,
      sink,
      progressReporter,
      -1,
      sparkSession,
      offsetLogFormatVersionOpt = None,
      commitLogFormatVersionOpt = None,
      previousContext = None)

  override def getLatestExecutionContext(): StreamExecutionContext = latestExecutionContext

  /**
   * We will only set the lastExecutionContext only if the batch id is larger than the batch id
   * of the current latestExecutionContext.  This is done to make sure we will always tracking
   * the latest execution context i.e. we will never set latestExecutionContext
   * to a earlier / older batch.
   * @param ctx
   */
  def setLatestExecutionContext(ctx: StreamExecutionContext): Unit = synchronized {
    // make sure we are setting to the latest batch
    if (latestExecutionContext.batchId <= ctx.batchId) {
      latestExecutionContext = ctx
    }
  }


  protected[sql] val errorNotifier = new ErrorNotifier()

  @volatile protected var sources: Seq[SparkDataStream] = Seq.empty

  // Source ID mapping for OffsetMap support
  // Using index as sourceId initially, can be extended to support user-provided names
  // This is initialized in the same path as the sources Seq (defined above) and is used
  // in the same way, when OffsetLog v2 is used.
  @volatile protected var sourceIdMap: Map[String, SparkDataStream] = Map.empty

  override protected def sourceToIdMap: Map[SparkDataStream, String] = sourceIdMap.map(_.swap)

  // Sink name for commit log support
  // If sink evolution is enabled, use user-provided sinkName (or error if not provided)
  // Otherwise, always use DEFAULT_SINK_NAME for backward compatibility
  private val sinkName: String = {
    if (sparkSession.sessionState.conf.enableStreamingSinkEvolution) {
      plan.sinkName.getOrElse {
        throw new SparkException(
          errorClass = "STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SINKS_WITH_ENFORCEMENT",
          messageParameters = Map.empty,
          cause = null)
      }
    } else {
      MicroBatchExecution.DEFAULT_SINK_NAME
    }
  }

  // Historical sink metadata keyed by sink name, read from the commit log on restart. Hydrated by
  // [[populateStartOffsets]] from the latest CommitMetadataV3 and rewritten by the commit-log write
  // in [[markMicroBatchEnd]]. The active sink is identified by its isActive flag, not by position,
  // so the iteration order is not significant.
  private val sinkMetadataMap = mutable.HashMap.empty[String, SinkMetadataInfo]

  /** True when the current query should persist V3 sink metadata in the commit log. */
  private def commitLogV3Enabled: Boolean =
    sparkSession.sessionState.conf.enableStreamingSinkEvolution

  @volatile protected[sql] var triggerExecutor: TriggerExecutor = _

  protected def getTrigger(): TriggerExecutor = {
    assert(sources.nonEmpty, "sources should have been retrieved from the plan!")
    trigger match {
      case t: ProcessingTimeTrigger => ProcessingTimeExecutor(t, triggerClock)
      case OneTimeTrigger => SingleBatchExecutor()
      case _: RealTimeTrigger => ProcessingTimeExecutor(ProcessingTimeTrigger(0), triggerClock)
      case AvailableNowTrigger =>
        // When the flag is enabled, Spark will wrap sources which do not support
        // Trigger.AvailableNow with wrapper implementation, so that Trigger.AvailableNow can
        // take effect.
        // When the flag is disabled, Spark will fall back to single batch execution, whenever
        // it figures out any source does not support Trigger.AvailableNow.
        // See SPARK-45178 for more details.
        if (sparkSession.sessionState.conf.getConf(
            SQLConf.STREAMING_TRIGGER_AVAILABLE_NOW_WRAPPER_ENABLED)) {
          logInfo(log"Configured to use the wrapper of Trigger.AvailableNow for query " +
            log"${MDC(LogKeys.PRETTY_ID_STRING, prettyIdString)}.")
          MultiBatchExecutor()
        } else {
          val supportsTriggerAvailableNow = sources.distinct.forall { src =>
            val supports = src.isInstanceOf[SupportsTriggerAvailableNow]
            if (!supports) {
              logWarning(log"source [${MDC(LogKeys.SPARK_DATA_STREAM, src)}] does not support " +
                log"Trigger.AvailableNow. Falling back to single batch execution. Note that this " +
                log"may not guarantee processing new data if there is an uncommitted batch. " +
                log"Please consult with data source developer to support Trigger.AvailableNow.")
            }

            supports
          }

          if (supportsTriggerAvailableNow) {
            MultiBatchExecutor()
          } else {
            SingleBatchExecutor()
          }
        }
      case _ => throw new IllegalStateException(s"Unknown type of trigger: $trigger")
    }
  }

  protected var watermarkTracker: WatermarkTracker = _

  // Store checkpointIDs for state store checkpoints to be committed or have been committed to
  // the commit log.
  // operatorID -> (partitionID -> array of uniqueID)
  private val currentStateStoreCkptId = MutableMap[Long, Array[Array[String]]]()

  // This map keeps track of all active schemas in the StateStore per each operatorId
  // in the query plan. It is populated by the first batch at planning time, and passed
  // into every subsequent batch's query plan.
  private val stateSchemaMetadatas = MutableMap[Long, StateSchemaBroadcast]()

  // The rewrites of the filters that the scans of the sources got, which the micro-batches check.
  private val pushedFilterRewrites = new StreamingV2ScanPushDown.PushedFilterRewrites

  // Whether the watermark direction check of stream-stream joins ran when the execution started,
  // so that the first micro-batch does not need to run it.
  @volatile private var watermarkDirectionCheckedAtStart = false

  /**
   * Cached result of the first `offsetLog.getLatest()` call. Reused by both
   * `logicalPlan` (to determine `enforceNamedInCheckpoint`) and `initializeExecution` (to seed
   * `latestStartedBatch`). This avoids a redundant `ListStatus` on the checkpoint's
   * `offsets/` directory during stream startup. Safe to cache: between construction
   * and `initializeExecution`, nothing else writes the offset log on the query thread.
   */
  private lazy val initialLatestOffsetSeq: Option[(Long, OffsetSeqBase)] =
    offsetLog.getLatest()

  /** Whether the last written offset log entry tracks sources by name, if there is one. */
  private lazy val enforceNamedInCheckpoint: Option[Boolean] =
    initialLatestOffsetSeq.map { case (_, offsetSeq) =>
      offsetSeq.metadataOpt.flatMap { metadata =>
        OffsetSeqMetadata.readValueOpt(metadata, SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION)
      }.exists(_.toBoolean)
    }

  /**
   * Whether this run tracks sources by name (source evolution), decided once per run: the
   * checkpoint's recorded tracking wins, and a new query takes the session config.
   */
  private lazy val enforceNamed: Boolean = enforceNamedInCheckpoint.getOrElse(
    sparkSessionForStream.sessionState.conf.enableStreamingSourceEvolution)

  override lazy val logicalPlan: LogicalPlan = {
    assert(queryExecutionThread eq Thread.currentThread,
      "logicalPlan must be initialized in QueryExecutionThread " +
        s"but the current thread was ${Thread.currentThread}")
    val nextSourceId = new AtomicLong(0L)
    val toExecutionRelationMap = MutableMap[StreamingRelation, StreamingExecutionRelation]()
    val v2ToExecutionRelationMap = MutableMap[StreamingRelationV2, StreamingExecutionRelation]()
    val v2ToRelationMap = MutableMap[StreamingRelationV2, StreamingDataSourceV2ScanRelation]()
    // We transform each distinct streaming relation into a StreamingExecutionRelation, keeping a
    // map as we go to ensure each identical relation gets the same StreamingExecutionRelation
    // object. For each microbatch, the StreamingExecutionRelation will be replaced with a logical
    // plan for the data within that batch.
    // Note that we have to use the previous `output` as attributes in StreamingExecutionRelation,
    // since the existing logical plan has already used those attributes. The per-microbatch
    // transformation is responsible for replacing attributes with their final values.

    val disabledSources =
      Utils.stringToSeq(sparkSession.sessionState.conf.disabledV2StreamingMicroBatchReaders)

    checkSourceNames()
    // Every offset log entry records the decision from the query's session.
    val sourceEvolutionKey = SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key
    val previousValue = sparkSessionForStream.sessionState.conf
      .getConfString(sourceEvolutionKey, null)
    if (enforceNamedInCheckpoint.isDefined && previousValue != null &&
        previousValue != enforceNamed.toString) {
      logWarning(log"Updating the value of conf '${MDC(CONFIG, sourceEvolutionKey)}' in " +
        log"current session from '${MDC(OLD_VALUE, previousValue)}' " +
        log"to '${MDC(NEW_VALUE, enforceNamed.toString)}'.")
    }
    sparkSessionForStream.conf.set(sourceEvolutionKey, enforceNamed)

    // SPARK-57489: dropDuplicates / dropDuplicatesWithinWatermark resolve their keys with the
    // deterministic order by default, but streaming deduplication binds state-store keys by
    // position. A query restored from a checkpoint that predates this change must keep its original
    // (legacy) key order, so recompute the keys from the recipe carried on the resolved node using
    // the order pinned in the offset log (mirroring how `enforceNamed` is read above). For a new
    // query the offset log has no entry yet, so the session value is used and pinned at batch 0.
    val streamConf = sparkSessionForStream.sessionState.conf
    applyJoinStateConfigGuardrails(streamConf)
    applyLeftSemiJoinSplitGuardrail(streamConf)
    val orderDeterministically = initialLatestOffsetSeq.flatMap { case (_, offsetSeq) =>
      offsetSeq.metadataOpt.flatMap { metadata =>
        OffsetSeqMetadata.readValueOpt(metadata, SQLConf.DROP_DUPLICATES_DETERMINISTIC_KEY_ORDER)
          .map(_.toBoolean)
      }
    }.getOrElse(streamConf.getConf(SQLConf.DROP_DUPLICATES_DETERMINISTIC_KEY_ORDER))
    val dedupResolver = sparkSessionForStream.sessionState.analyzer.resolver
    // Recompute streaming subplans for checkpoint compatibility and static subplans so batch
    // deduplication keeps the same semantics when embedded in a streaming query.
    def withDedupKeys(plan: LogicalPlan): LogicalPlan = plan.transformUp {
      case d @ Deduplicate(keys, child, Some(spec)) =>
        d.copy(keys = ResolveDeduplicate.recomputeKeysPreservingMetadataBoundary(
          keys, child, spec, orderDeterministically, dedupResolver))
      case d @ DeduplicateWithinWatermark(keys, child, Some(spec)) =>
        d.copy(keys = ResolveDeduplicate.recomputeKeysPreservingMetadataBoundary(
          keys, child, spec, orderDeterministically, dedupResolver))
    }
    // SPARK-62246: a batch DataFrame as-of join on column names returns one key column. A query
    // whose checkpoint keeps both key columns gets them back here, before the dedup keys are
    // recomputed from the join output, so its state keeps its schema. The value comes from the
    // offset log, and a new query uses the session value.
    val keepBothAsOfJoinUsingColumns = initialLatestOffsetSeq.flatMap { case (_, offsetSeq) =>
      offsetSeq.metadataOpt.flatMap { metadata =>
        OffsetSeqMetadata.readValueOpt(
          metadata, SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS).map(_.toBoolean)
      }
    }.getOrElse(streamConf.getConf(SQLConf.LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS))
    // Only a streaming deduplication or Distinct takes the keys of its state from the columns of
    // its input, so only they can store a key column that is given back: the other stateful
    // operators read the columns that the analysis resolved. The restore neither adds nor
    // removes one of them, so a query without one skips the restore.
    def hasStreamingDedup: Boolean = analyzedPlan.exists {
      case d: Deduplicate => d.isStreaming
      case d: DeduplicateWithinWatermark => d.isStreaming
      case d: Distinct => d.isStreaming
      case _ => false
    }
    val planWithDedupKeys = if (keepBothAsOfJoinUsingColumns && hasStreamingDedup) {
      AsOfJoin.keepBothUsingColumns(analyzedPlan) match {
        case Right(restored) =>
          // The keys of those operators are found with every join restored, as only there do
          // they hold the columns given back. Then only the joins that give back one of those
          // columns, the joins above them, and the joins that share with them a Project hiding
          // keys named through their DataFrames are restored. Every other join, and every other
          // query, keeps its plan, so that a cached static side of it still reads the cache.
          val givenBack = AsOfJoin.keyColumnsGivenBack(analyzedPlan)
          val stateKeys = if (givenBack.isEmpty) {
            AttributeSet.empty
          } else {
            AttributeSet(withDedupKeys(restored).collect {
              case d: Deduplicate if d.isStreaming => d.keys.filter(givenBack.contains)
              case d: DeduplicateWithinWatermark if d.isStreaming =>
                d.keys.filter(givenBack.contains)
              case d: Distinct if d.isStreaming => d.child.output.filter(givenBack.contains)
            }.flatten)
          }
          if (stateKeys.nonEmpty) {
            withDedupKeys(
              AsOfJoin.keepBothUsingColumns(analyzedPlan, stateKeys).getOrElse(restored))
          } else {
            withDedupKeys(analyzedPlan)
          }
        case Left(reason) =>
          // The state schema check then fails the query only if its state has both key columns.
          logWarning(log"The DataFrame as-of joins on column names in this query keep one key " +
            log"column, since they cannot get the key column of both sides back: " +
            log"${MDC(REASON, reason)}.")
          withDedupKeys(analyzedPlan)
      }
    } else {
      withDedupKeys(analyzedPlan)
    }

    // The plan of this run: a copy, so that the tags below stay off the DataFrame's own plan,
    // which other starts read. A new query reads the confs after the guardrails above, and a
    // restarted query the values that its offset log restores. A query that splits a stream-stream
    // left semi join over a streaming Union tags the Unions that the split uses, before the
    // start-time checks, so that they judge the joins that the micro-batches plan (SPARK-62903).
    // A query that keeps one join, or restores the plan of a checkpoint that was written before
    // SPARK-62478, tags nothing, so a source's Union is flattened into the user's Union.
    applyLeftSemiJoinSplitStartupCheck(planWithDedupKeys)
    val runPlan = planWithDedupKeys.clone()
    val runConf = ExternalLookupJoinStartupCheck.startupConf(
      sparkSessionForStream, initialLatestOffsetSeq.flatMap(_._2.metadataOpt))
    if (runConf.getConf(SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION) &&
        !runConf.getConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION)) {
      PushDownLeftSemiAntiJoin.tagUnionsToSplit(runPlan)
    }
    // Before any source is created, so that a lookup join that cannot be planned stops the query
    // with no source to stop.
    ExternalLookupJoinStartupCheck(sparkSessionForStream, runPlan,
      initialLatestOffsetSeq.flatMap(_._2.metadataOpt), triggerClock.getTimeMillis())
    // Before any source is created, so that a join that the check rejects stops the query at once.
    watermarkDirectionCheckedAtStart = StreamStreamJoinWatermarkDirectionStartupCheck(
      sparkSessionForStream, runPlan, initialLatestOffsetSeq.flatMap(_._2.metadataOpt),
      triggerClock.getTimeMillis())

    import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Implicits._
    lazy val columnsAndFiltersOfSources = StreamingV2ScanPushDown.columnsAndFiltersOfSources(
      sparkSessionForStream, runPlan, initialLatestOffsetSeq.flatMap(_._2.metadataOpt))
    val _logicalPlan = runPlan.transform {
      case streamingRelation @ StreamingRelation(
          dataSourceV1, sourceName, output, sourceIdentifyingName) =>
        toExecutionRelationMap.getOrElseUpdate(streamingRelation, {
          // Materialize source to avoid creating it in every batch
          val metadataPath = StreamingUtils.getMetadataPath(
            sourceIdentifyingName, nextSourceId, resolvedCheckpointRoot)
          val source = dataSourceV1.createSource(metadataPath)
          logInfo(log"Using Source [${MDC(LogKeys.STREAMING_SOURCE, source)}] " +
            log"from DataSourceV1 named '${MDC(LogKeys.STREAMING_DATA_SOURCE_NAME, sourceName)}' " +
            log"[${MDC(LogKeys.STREAMING_DATA_SOURCE_DESCRIPTION, dataSourceV1)}]")
          StreamingExecutionRelation(
            source, output, dataSourceV1.catalogTable, sourceIdentifyingName)(sparkSession)
        })

      case s @ StreamingRelationV2(src, srcName, table: SupportsRead, options, output,
        catalog, identifier, v1, sourceIdentifyingName) =>
        val dsStr = if (src.nonEmpty) s"[${src.get}]" else ""
        val v2Disabled = disabledSources.contains(src.getOrElse(None).getClass.getCanonicalName)
        if (!v2Disabled && table.supports(TableCapability.MICRO_BATCH_READ)) {
          v2ToRelationMap.getOrElseUpdate(s, {
            // Materialize source to avoid creating it in every batch
            val metadataPath = StreamingUtils.getMetadataPath(
              sourceIdentifyingName, nextSourceId, resolvedCheckpointRoot)
            logInfo(log"Reading table [${MDC(LogKeys.STREAMING_TABLE, table)}] " +
              log"from DataSourceV2 named '${MDC(LogKeys.STREAMING_DATA_SOURCE_NAME, srcName)}' " +
              log"${MDC(LogKeys.STREAMING_DATA_SOURCE_DESCRIPTION, dsStr)}")
            // The scan gets the columns and the filters that the query reads from the source, see
            // StreamingV2ScanPushDown. The output includes the metadata columns that the query
            // reads, so that connectors implementing SupportsMetadataColumns include them in
            // readSchema().
            val streamingScan = StreamingV2ScanPushDown.buildScan(
              table, options, output, streamConf, columnsAndFiltersOfSources.get(s),
              StreamingV2ScanPushDown.sourceName(table, catalog, identifier))(
              _.toMicroBatchStream(metadataPath))
            val relation = StreamingDataSourceV2Relation(
                table,
                output,
                catalog,
                identifier,
                options,
                metadataPath,
                trigger match {
                  case RealTimeTrigger(duration) => Some(duration)
                  case _ => None
                },
                sourceIdentifyingName
              )
            streamingScan.toRelation(relation, output)
          })
        } else if (v1.isEmpty) {
          throw QueryExecutionErrors.microBatchUnsupportedByDataSourceError(
            srcName, sparkSession.sessionState.conf.disabledV2StreamingMicroBatchReaders, table)
        } else {
          v2ToExecutionRelationMap.getOrElseUpdate(s, {
            // Materialize source to avoid creating it in every batch
            val metadataPath = StreamingUtils.getMetadataPath(
              sourceIdentifyingName, nextSourceId, resolvedCheckpointRoot)
            val source =
              v1.get.asInstanceOf[StreamingRelation].dataSource.createSource(metadataPath)
            logInfo(log"Using Source [${MDC(LogKeys.STREAMING_SOURCE, source)}] from " +
              log"DataSourceV2 named '${MDC(LogKeys.STREAMING_DATA_SOURCE_NAME, srcName)}' " +
              log"${MDC(LogKeys.STREAMING_DATA_SOURCE_DESCRIPTION, dsStr)}")
            // We don't have a catalog table but may have a table identifier. Given this is about
            // v1 fallback path, we just give up and set the catalog table as None.
            StreamingExecutionRelation(source, output, None, sourceIdentifyingName)(sparkSession)
          })
        }
    }

    // Extract sources and their sourceIdentifyingName for sourceIdMap mapping
    val sourcesWithNames = _logicalPlan.collect {
      // v1 source
      case s: StreamingExecutionRelation => (s.source, s.sourceIdentifyingName)
      // v2 source
      case r: StreamingDataSourceV2ScanRelation => (r.stream, r.relation.sourceIdentifyingName)
    }
    sources = sourcesWithNames.map(_._1)

    if (enforceNamed) {
      // Create source ID mapping using names (for OffsetMap format)
      sourceIdMap = sourcesWithNames.map { case (source, sourceIdentifyingName) =>
        sourceIdentifyingName.nameOpt match {
          case Some(name) => name -> source
          case None =>
            throw new IllegalStateException(
              "Unassigned sources should not exist when enforcement is enabled")
        }
      }.toMap
    } else {
      // When enforcement is disabled, use positional indices (backward compatibility)
      sourceIdMap = sources.zipWithIndex.map {
        case (source, index) => index.toString -> source
      }.toMap
    }

    // Inform the source if it is in real time mode
    if (trigger.isInstanceOf[RealTimeTrigger]) {
      sources.foreach{
        case s: SupportsRealTimeMode =>
          s.prepareForRealTimeMode()
        case s =>
          throw new SparkIllegalArgumentException(
            errorClass = "STREAMING_REAL_TIME_MODE.INPUT_STREAM_NOT_SUPPORTED",
            messageParameters = Map("className" -> s.getClass.getName)
          )
      }
    }

    // Initializing TriggerExecutor relies on `sources`, hence calling this after initializing
    // sources.
    triggerExecutor = getTrigger()

    uniqueSources = triggerExecutor match {
      case _: SingleBatchExecutor =>
        sources.distinct.map {
          case s: SupportsAdmissionControl =>
            val limit = s.getDefaultReadLimit
            if (limit != ReadLimit.allAvailable()) {
              logWarning(log"The read limit ${MDC(LogKeys.READ_LIMIT, limit)} for " +
                log"${MDC(LogKeys.SPARK_DATA_STREAM, s)} is ignored when Trigger.Once is used.")
            }
            s -> ReadLimit.allAvailable()
          case s =>
            s -> ReadLimit.allAvailable()
        }.toMap

      case _: MultiBatchExecutor =>
        sources.distinct.map {
          case s: SupportsTriggerAvailableNow => s
          case s: Source => new AvailableNowSourceWrapper(s)
          case s: MicroBatchStream => new AvailableNowMicroBatchStreamWrapper(s)
        }.map { s =>
          s.prepareForTriggerAvailableNow()
          s -> s.getDefaultReadLimit
        }.toMap

      case _ =>
        sources.distinct.map {
          case s: SupportsAdmissionControl => s -> s.getDefaultReadLimit
          case s => s -> ReadLimit.allAvailable()
        }.toMap
    }
    if (trigger.isInstanceOf[RealTimeTrigger] && uniqueSources.size != sources.size) {
      throw new SparkIllegalStateException(
        errorClass = s"STREAMING_REAL_TIME_MODE.IDENTICAL_SOURCES_IN_UNION_NOT_SUPPORTED",
        messageParameters = Map("sources" -> sources.mkString(", "))
      )
    }

    sink match {
      case s: SupportsWrite =>
        val relation = plan.catalogAndIdent match {
          // For transactional catalog sinks, capture the baseline table metadata in a
          // V2TableReference so that each micro-batch re-resolves the table through the
          // transaction-aware catalog and fails if the table has been replaced or schema changed.
          case Some((catalog: TransactionalCatalogPlugin, ident)) =>
            // Re-resolve through the streaming session's catalog manager so the reference
            // captures the streaming-session-specific catalog instance. TransactionalWrite
            // detection and transaction begin must happen in the streaming session context.
            val catalogManager = sparkSessionForStream.sessionState.catalogManager
            val streamingCatalog = catalogManager.catalog(catalog.name)
            val v2Relation = DataSourceV2Relation.create(s, Some(streamingCatalog), Some(ident))
            V2Reference.createForWriteTarget(v2Relation)
          case Some((catalog, ident)) =>
            DataSourceV2Relation.create(s, Some(catalog), Some(ident))
          case None => DataSourceV2Relation.create(s, None, None)
        }
        WriteToMicroBatchDataSource(
          relation,
          query = _logicalPlan,
          queryId = id.toString,
          extraOptions,
          outputMode)

      case s: Sink =>
        // SinkV1 is not compatible with Real-Time Mode due to API limitations.
        // SinkV1 does not support writing outputs row by row.
        if (trigger.isInstanceOf[RealTimeTrigger]) {
          throw new SparkIllegalArgumentException(
            errorClass = "STREAMING_REAL_TIME_MODE.SINK_NOT_SUPPORTED",
            messageParameters = Map("className" -> s.getClass.getName)
          )
        }

        WriteToMicroBatchDataSourceV1(
          plan.catalogTable,
          sink = s,
          query = _logicalPlan,
          queryId = id.toString,
          extraOptions,
          outputMode)

      case _ =>
        throw new IllegalArgumentException(s"unknown sink type for $sink")
    }
  }

  /**
   * Rejects source names that do not fit the source tracking of this run. Runs before any source is
   * created, so that a rejected run writes nothing under the checkpoint's sources/ directory.
   */
  private def checkSourceNames(): Unit = {
    val sources = StreamingSourceIdentifyingName.collectSources(analyzedPlan)
    val hasNamedSources = sources.exists(_._2.nameOpt.isDefined)
    val unnamedSources = sources.zipWithIndex.collect {
      case ((source, Unassigned), i) => s"Leaf position $i - $source"
    }
    def unnamedSourcesError: Throwable =
      QueryCompilationErrors.unnamedStreamingSourcesWithEnforcementError(
        unnamedSources.mkString("\n"))
    val checkpointVersion = initialLatestOffsetSeq.map(_._2.version)
    // Offset log VERSION_1 cannot track sources by name, so the config alone is rejected there.
    checkpointVersion.filter(_ < OffsetSeqLog.VERSION_2).foreach { version =>
      if (sparkSessionForStream.sessionState.conf.enableStreamingSourceEvolution) {
        throw QueryCompilationErrors.cannotEnableSourceEvolutionOnExistingCheckpointError(version)
      }
    }
    if (enforceNamed && hasNamedSources && unnamedSources.nonEmpty) {
      throw unnamedSourcesError
    }
    (enforceNamedInCheckpoint, checkpointVersion) match {
      case (Some(false), Some(version)) if hasNamedSources =>
        throw QueryCompilationErrors.cannotEnableSourceEvolutionOnExistingCheckpointError(version)
      case (Some(true), _) if unnamedSources.nonEmpty =>
        throw QueryCompilationErrors.cannotDisableSourceEvolutionOnExistingCheckpointError()
      case (None, _) if enforceNamed && unnamedSources.nonEmpty =>
        throw unnamedSourcesError
      case _ =>
    }
  }

  /**
   * Align new stream-stream joins with the selected state store before checkpoint configuration
   * is pinned. On restart the checkpoint's configuration must take precedence.
   */
  private def applyJoinStateConfigGuardrails(streamConf: SQLConf): Unit = {
    def hasStreamStreamJoin: Boolean = analyzedPlan.exists {
      case join: Join => join.left.isStreaming && join.right.isStreaming
      case _ => false
    }

    def isRocksDBProvider(providerClassName: String): Boolean =
      classOf[RocksDBStateStoreProvider].isAssignableFrom(Utils.classForName(providerClassName))

    val configuredVersion = streamConf.getConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION)
    if (initialLatestOffsetSeq.isEmpty && configuredVersion >= 3 && hasStreamStreamJoin) {
      val stateStoreProvider = streamConf.getConf(SQLConf.STATE_STORE_PROVIDER_CLASS)
      if (!isRocksDBProvider(stateStoreProvider)) {
        val fallbackVersion = 2
        logInfo(log"Overriding " +
          log"${MDC(CONFIG, SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key)} from " +
          log"${MDC(OLD_VALUE, configuredVersion)} to ${MDC(NEW_VALUE, fallbackVersion)} " +
          log"because ${MDC(CONFIG, SQLConf.STATE_STORE_PROVIDER_CLASS.key)} is set to " +
          log"${MDC(CLASS_NAME, stateStoreProvider)}, which does not support the virtual column " +
          log"families required by this join state format.")
        streamConf.setConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION, fallbackVersion)
      } else if (configuredVersion == 4) {
        val mergeOperatorVersion =
          streamConf.getConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION)
        if (mergeOperatorVersion != 2) {
          logInfo(log"Overriding " +
            log"${MDC(CONFIG, SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key)} from " +
            log"${MDC(OLD_VALUE, mergeOperatorVersion)} to ${MDC(NEW_VALUE, 2)} " +
            log"because join state format version 4 requires RocksDB merge operator version 2.")
          streamConf.setConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION, 2)
        }
      }
    }
  }

  /**
   * A new query splits a stream-stream left semi join over a streaming Union per Union child only
   * when the copies of the join's right input give the same rows, apart from the cases that
   * `canCopyRightInput` lists, and when no Union input holds a stream-stream join, a static
   * relation, also inside a subquery, or a streaming aggregation when the query allows a stateful
   * join below one
   * (`canPushStatefulJoinThroughStreamingAggregate`), that the split semi join can be pushed
   * through, and when the query does not let the optimizer prune a union input without data
   * (`propagateEmptyRelationCanPruneStreamingUnionChildren`, which changes the number of joins in
   * a micro-batch) (SPARK-62903). The query decides
   * it once, from its analyzed plan, before the offset log records
   * `canPushStatefulLeftSemiJoinThroughStreamingUnion`: in a micro-batch in which a source has no
   * data, the optimizer can remove operators of the right input before it splits the join, or move
   * the join below an aggregation, so a decision made in each micro-batch could change the number
   * of joins or the order of the stateful operators. A query with such a join keeps every
   * stream-stream left semi join above a streaming Union, which plans one join where Spark 4.4
   * and 4.3 split it. A query with a real-time trigger keeps one join too. On restart the
   * checkpoint's value applies.
   */
  private def applyLeftSemiJoinSplitGuardrail(streamConf: SQLConf): Unit = {
    val split = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION
    val aggregate = SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE
    val prune = SQLConf.PROPAGATE_EMPTY_RELATION_CAN_PRUNE_STREAMING_UNION_CHILDREN
    // Real-time mode runs one join over the union, as before: it does not allow a stream-stream
    // left semi join, and when its allowlist check is off, its scheduler cannot run the stages
    // of the split joins, which mix a pipelined shuffle with a regular one.
    if (initialLatestOffsetSeq.isEmpty && streamConf.getConf(split) &&
        !streamConf.getConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION) &&
        trigger.isInstanceOf[RealTimeTrigger] &&
        PushDownLeftSemiAntiJoin.hasStatefulLeftSemiJoinOverStreamingUnion(
          InlineCTE(alwaysInline = true).apply(analyzedPlan))) {
      logInfo(log"Setting ${MDC(CONFIG, split.key)} to false: a real-time mode query keeps " +
        log"one join over a streaming union.")
      streamConf.setConf(split, false)
    }
    if (initialLatestOffsetSeq.isEmpty && streamConf.getConf(split) &&
        !streamConf.getConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION) &&
        PushDownLeftSemiAntiJoin.hasStatefulLeftSemiJoinThatCannotBeSplit(
          InlineCTE(alwaysInline = true).apply(analyzedPlan),
          streamConf.getConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE),
          streamConf.getConf(prune))) {
      logWarning(log"Setting ${MDC(CONFIG, split.key)} to false because a stream-stream left " +
        log"semi join over a streaming union can't be split safely: the copies of its right " +
        log"input can give different rows, or a union input holds a stream-stream join, or a " +
        log"static relation, also inside a subquery, or a streaming aggregation when " +
        log"${MDC(CONFIG, aggregate.key)} is true, that a split " +
        log"join can be pushed through, or ${MDC(CONFIG, prune.key)} is true, which prunes " +
        log"a union input without data and so changes the joins between micro-batches. The " +
        log"query keeps " +
        log"one join over a union, which judges every union input's rows by the first input's " +
        log"watermark, so it can drop rows that are on time by their own input's watermark.")
      // TODO(SPARK-63342): Decide the split for each stream-stream left semi join over a
      // streaming Union on its own. Until then, one such join that cannot be split keeps every
      // such join of the query as one join over its union, also a join whose right input and
      // union inputs pass every check, which then judges the rows of later union inputs by the
      // first input's watermark.
      streamConf.setConf(split, false)
    }
  }

  /**
   * A new query that still splits a stream-stream left semi join over a streaming Union checks
   * the plan that splits it when it starts, as its first micro-batch does, and keeps one join if
   * the output watermark check of stream-stream joins rejects that plan
   * (`LeftSemiJoinSplitStartupCheck`, SPARK-62903): a split join evicts its state by the column
   * that its condition bounds, which is not the event time of a Union input that watermarks
   * another column, so a join between the semi join and the Union, or a stateful operator after
   * it, that drops late rows by the Union's column would stop the query at its first
   * micro-batch. The check does not test the plan with one join, so a query that one join
   * rejects too still fails at its first micro-batch, with one join recorded. A restarted query
   * keeps the value that its checkpoint records.
   */
  private def applyLeftSemiJoinSplitStartupCheck(plan: LogicalPlan): Unit = {
    val split = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION
    val streamConf = sparkSessionForStream.sessionState.conf
    if (initialLatestOffsetSeq.isEmpty && streamConf.getConf(split) &&
        !streamConf.getConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION) &&
        PushDownLeftSemiAntiJoin.hasStatefulLeftSemiJoinOverStreamingUnion(
          InlineCTE(alwaysInline = true).apply(plan))) {
      LeftSemiJoinSplitStartupCheck.rejectionOfSplit(
        sparkSessionForStream, plan, triggerClock.getTimeMillis()).foreach { reason =>
        logWarning(log"Setting ${MDC(CONFIG, split.key)} to false because the check of " +
          log"stream-stream joins rejects the plan that splits a stream-stream left semi join " +
          log"over a streaming union per union input: ${MDC(ANALYSIS_ERROR, reason)}. The " +
          log"query keeps one join over a union, which judges every union input's rows by the " +
          log"first input's watermark, so it can drop rows that are on time by their own " +
          log"input's watermark.")
        // TODO(SPARK-63342): Decide the split for each stream-stream left semi join on its own.
        // Until then, when the check rejects the plan that splits every such join, every such
        // join keeps one join over its union, also one whose own split the check would accept.
        streamConf.setConf(split, false)
      }
    }
  }

  /**
   * Signals to the thread executing micro-batches that it should stop running after the next
   * batch. This method blocks until the thread stops running.
   */
  override def stop(): Unit = {
    // Set the state to TERMINATED so that the batching thread knows that it was interrupted
    // intentionally
    state.set(TERMINATED)
    if (queryExecutionThread.isAlive) {
      sparkSession.sparkContext.cancelJobGroup(runId.toString,
        s"Query $prettyIdString was stopped")
      interruptAndAwaitExecutionThreadTermination()
      // microBatchThread may spawn new jobs, so we need to cancel again to prevent a leak
      sparkSession.sparkContext.cancelJobGroup(runId.toString,
        s"Query $prettyIdString was stopped")
    }
    logInfo(log"Query ${MDC(LogKeys.PRETTY_ID_STRING, prettyIdString)} was stopped")
  }

  private val watermarkPropagator = WatermarkPropagator(sparkSession.sessionState.conf)
  private lazy val hasGlobalAggregateOrLimit = containsGlobalAggregateOrLimit(logicalPlan)

  private def containsGlobalAggregateOrLimit(logicalPlan: LogicalPlan): Boolean = {
    logicalPlan.collect {
      case agg: Aggregate if agg.groupingExpressions.isEmpty => agg
      case limit: GlobalLimit => limit
    }.nonEmpty
  }


  override def cleanup(): Unit = {
    super.cleanup()

    // shutdown and cleanup required for async log purge mechanism
    asyncLogPurgeShutdown()
    logInfo(log"Async log purge executor pool for query " +
      log"${MDC(LogKeys.PRETTY_ID_STRING, prettyIdString)} has been shutdown")
  }

  private def initializeExecution(
      sparkSessionForStream: SparkSession): MicroBatchExecutionContext = {
    var latestStartedBatch = initialLatestOffsetSeq
    val latestCommittedBatch = commitLog.getLatest()

    val lastCommittedBatchId = latestCommittedBatch match {
      case Some((batchId, _)) => batchId
      case _ => -1L
    }

    // Fail the query if the latest started batch is an uncommitted repartition batch
    if (sparkSessionForStream.sessionState.conf.streamingCheckUnfinishedRepartitionOnRestart) {
      checkUnfinishedRepartitionBatch(
        latestStartedBatch.map(_._1), lastCommittedBatchId, offsetLog)
    }

    // For a query running in Real-time Mode that fails after
    // writing to offset log but before writing to commit log, we delete the extra
    // entries in offsetLog to sync up. Note that this also means async checkpoint rollback handling
    // is not compatible with Real-time Mode at this stage.
    if (trigger.isInstanceOf[RealTimeTrigger]) {
      val lastOffsetLogBatchId = latestStartedBatch.map(_._1).getOrElse(-1L)
      if (lastOffsetLogBatchId > lastCommittedBatchId) {
        logWarning(log"Deleting extra entries in offset log to sync up with commit log. " +
          log"Last committed batch id = ${MDC(BATCH_ID, lastCommittedBatchId)}, " +
          log"last offset log batch id = ${MDC(CURRENT_BATCH_ID, lastOffsetLogBatchId)}")
        offsetLog.purgeAfter(lastCommittedBatchId)
        latestStartedBatch = offsetLog.getLatest()
        // When the deleted entry was the only one, the new batch 0 builds its metadata from the
        // session. This run planned its joins from the value that the deleted entry records, and
        // the left semi join split guardrail did not run, because that entry existed, so the
        // session still has the default. The new batch 0 must record the value that the plan was
        // tagged from, or a later restart plans the joins differently from the state.
        if (latestStartedBatch.isEmpty) {
          initialLatestOffsetSeq.flatMap(_._2.metadataOpt).foreach { metadata =>
            val split = SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION
            sparkSessionForStream.sessionState.conf.setConf(
              split, OffsetSeqMetadata.readValue(metadata, split).toBoolean)
          }
        }
      }
    }

    AcceptsLatestSeenOffsetHandler.setLatestSeenOffsetOnSources(
      offsetLog.getLatest().map(_._2),
      sources,
      sourceIdMap
    )

    // For existing queries, the offset log format version is read from the last written offset log
    // entry; for new queries, it is resolved from the session config (honoring any feature-driven
    // minimums).
    if (latestStartedBatch.isEmpty) {
      // If no offset log entries are found, assert that the query does not have any committed
      // batches to be extra safe.
      assert(lastCommittedBatchId == -1L)
    }
    val offsetLogFormatVersion = CheckpointVersionManager.resolveOffsetLogVersion(
      sparkSessionForStream, latestStartedBatch, enforceNamed)

    // Persist the resolved offset log format version on the streaming session.
    CheckpointVersionManager.setFormatVersion(
      sparkSessionForStream, OffsetLogType, offsetLogFormatVersion)

    // Resolve the commit log format version the same way: an existing checkpoint keeps the version
    // it was created with, and only a fresh one takes the version from the session config. Persist
    // the implied state store checkpoint format so it agrees with what is actually being written.
    val commitLogFormatVersion = CheckpointVersionManager.resolveCommitLogVersion(
      sparkSessionForStream, latestCommittedBatch)
    CheckpointVersionManager.setFormatVersion(
      sparkSessionForStream,
      CommitLogType,
      commitLogFormatVersion,
      latestCommittedBatch.map(_._2))
    val stateStoreCheckpointFormatVersion =
      sparkSessionForStream.sessionState.conf.stateStoreCheckpointFormatVersion

    // Real-Time Mode requires state store checkpoint format v2. It writes the offset log at
    // batch end
    // (markMicroBatchStart is a no-op for it), so a mid-batch failure can leave durable state at a
    // version that was never logged; the re-execution then rewrites that same state version. With
    // checkpoint format v1 the rewritten files reuse the same names as the orphaned ones, so a load
    // can pick up a stale file (see the checksum hazard documented on
    // StateStoreConf.skipChecksumOnFileMissingChecksum). Format v2 avoids this because each batch
    // run generates unique state store checkpoint ids. Commit log v2 persists those ids; a v3
    // commit may or may not contain them, so the resolved state store format is the authoritative
    // check. Reject v1 with an escape hatch.
    if (trigger.isInstanceOf[RealTimeTrigger] && stateStoreCheckpointFormatVersion < 2) {
      if (!sparkSessionForStream.sessionState.conf
          .getConf(SQLConf.STREAMING_REAL_TIME_MODE_DANGEROUSLY_ALLOW_CHECKPOINT_V1)) {
        throw new SparkIllegalArgumentException(
          errorClass = "STREAMING_REAL_TIME_MODE.CHECKPOINT_FORMAT_V1_NOT_SUPPORTED",
          messageParameters = Map(
            "config" -> SQLConf.STREAMING_REAL_TIME_MODE_DANGEROUSLY_ALLOW_CHECKPOINT_V1.key))
      }
      logWarning(log"Starting a Real-Time Mode query on state store checkpoint format version " +
        log"${MDC(LogKeys.FILE_VERSION, stateStoreCheckpointFormatVersion)} because " +
        log"${MDC(LogKeys.CONFIG, SQLConf.STREAMING_REAL_TIME_MODE_DANGEROUSLY_ALLOW_CHECKPOINT_V1
          .key)} is set. A failed batch may lose data on rerun.")
    }

    val execCtx = new MicroBatchExecutionContext(id, runId, name, triggerClock, sources, sink,
      progressReporter, -1, sparkSession,
      offsetLogFormatVersionOpt = Some(offsetLogFormatVersion),
      commitLogFormatVersionOpt = Some(commitLogFormatVersion),
      previousContext = None)

    execCtx.offsetSeqMetadata = offsetLogFormatVersion match {
      case OffsetSeqLog.VERSION_2 =>
        OffsetSeqMetadataV2(batchWatermarkMs = 0, batchTimestampMs = 0, sparkSessionForStream.conf)
      case OffsetSeqLog.VERSION_1 =>
        OffsetSeqMetadata(batchWatermarkMs = 0, batchTimestampMs = 0, sparkSessionForStream.conf)
      case v =>
        throw QueryExecutionErrors.logVersionGreaterThanSupported(v, OffsetSeqLog.MAX_VERSION)
    }
    setLatestExecutionContext(execCtx)

    populateStartOffsets(execCtx, sparkSessionForStream)

    // SPARK-53941: This code path is executed for the first batch, regardless of whether it's a
    // fresh new run or restart.
    disableAQESupportInStatelessIfUnappropriated(sparkSessionForStream)

    logInfo(log"Stream started from ${MDC(LogKeys.STREAMING_OFFSETS_START, execCtx.startOffsets)}")
    execCtx
  }

  protected def checkUnfinishedRepartitionBatch(
      latestStartedBatchId: Option[Long],
      lastCommittedBatchId: Long,
      offsetLog: OffsetSeqLog): Unit = {
    if (latestStartedBatchId.isDefined && lastCommittedBatchId >= 0 &&
      latestStartedBatchId.get > lastCommittedBatchId &&
      OfflineStateRepartitionUtils.isRepartitionBatch(latestStartedBatchId.get, offsetLog)) {
      throw QueryExecutionErrors
        .unfinishedRepartitionDetectedError(latestStartedBatchId.get, lastCommittedBatchId)
    }
  }

  private def disableAQESupportInStatelessIfUnappropriated(
      sparkSessionToRunBatches: SparkSession): Unit = {
    if (trigger.isInstanceOf[RealTimeTrigger]) {
      logWarning(log"Disabling AQE since AQE is not supported for Real-time Mode.")
      sparkSessionToRunBatches.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
    } else if (containsStatefulOperator(analyzedPlan)) {
      // SPARK-53941: We disable AQE for stateful workloads as of now.
      logWarning(log"Disabling AQE since AQE is not supported in stateful workloads.")
      sparkSessionToRunBatches.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
    }
  }

  private def containsStatefulOperator(p: LogicalPlan): Boolean = {
    p.exists {
      case node: Aggregate if node.isStreaming => true
      case node: Deduplicate if node.isStreaming => true
      case node: DeduplicateWithinWatermark if node.isStreaming => true
      case node: Distinct if node.isStreaming => true
      case node: Join if node.left.isStreaming && node.right.isStreaming => true
      case node: FlatMapGroupsWithState if node.isStreaming => true
      case node: FlatMapGroupsInPandasWithState if node.isStreaming => true
      case node: TransformWithState if node.isStreaming => true
      case node: TransformWithStateInPySpark if node.isStreaming => true
      case node: GlobalLimit if node.isStreaming => true
      case _ => false
    }
  }

  /**
   * Repeatedly attempts to run batches as data arrives.
   */
  protected def runActivatedStream(sparkSessionForStream: SparkSession): Unit = {

    // create the first batch to run
    val execCtx = initializeExecution(sparkSessionForStream)
    triggerExecutor.setNextBatch(execCtx)

    val noDataBatchesEnabled =
      sparkSessionForStream.sessionState.conf.streamingNoDataMicroBatchesEnabled

    triggerExecutor.execute(executeOneBatch(_, sparkSessionForStream, noDataBatchesEnabled))
  }

  private def executeOneBatch(
      execCtx: MicroBatchExecutionContext,
      sparkSessionForStream: SparkSession,
      noDataBatchesEnabled: Boolean): Boolean = {
    assert(execCtx != null)

    if (isActive) {
      logDebug(s"Running batch with context: ${execCtx}")
      setLatestExecutionContext(execCtx)

      // check if there are any previous errors and bubble up any existing async operations
      errorNotifier.throwErrorIfExists()

      var currentBatchHasNewData = false // Whether the current batch had new data

      execCtx.startTrigger()

      execCtx.reportTimeTaken("triggerExecution") {
        // Set this before calling constructNextBatch() so any Spark jobs executed by sources
        // while getting new data have the correct description
        sparkSession.sparkContext.setJobDescription(getBatchDescriptionString)

        // Try to construct the next batch. This will return true only if the next batch is
        // ready and runnable. Note that the current batch may be runnable even without
        // new data to process as `constructNextBatch` may decide to run a batch for
        // state cleanup, etc. `isNewDataAvailable` will be updated to reflect whether new data
        // is available or not.
        if (!execCtx.isCurrentBatchConstructed) {
          execCtx.isCurrentBatchConstructed = constructNextBatch(execCtx, noDataBatchesEnabled)
        }

        // Record the trigger offset range for progress reporting *before* processing the batch
        execCtx.recordTriggerOffsets(
          from = execCtx.startOffsets,
          to = if (trigger.isInstanceOf[RealTimeTrigger]) {
            // We don't know endOffsets in real time mode here.
            new StreamProgress(Map())
          } else {
            execCtx.endOffsets
          },
          latest = execCtx.latestOffsets)

        // Remember whether the current batch has data or not. This will be required later
        // for bookkeeping after running the batch, when `isNewDataAvailable` will have changed
        // to false as the batch would have already processed the available data.
        currentBatchHasNewData = isNewDataAvailable(execCtx)

        execCtx.currentStatus
          = execCtx.currentStatus.copy(isDataAvailable = isNewDataAvailable(execCtx))
        if (execCtx.isCurrentBatchConstructed) {
          if (currentBatchHasNewData) execCtx.updateStatusMessage("Processing new data")
          else execCtx.updateStatusMessage("No new data but cleaning up state")
          runBatch(execCtx, sparkSessionForStream)
        } else {
          execCtx.updateStatusMessage("Waiting for data to arrive")
        }
      }

      execCtx.carryOverExecStatsOnLatestExecutedBatch()
      // Must be outside reportTimeTaken so it is recorded
      if (execCtx.isCurrentBatchConstructed) {
        execCtx.finishTrigger(currentBatchHasNewData, execCtx.executionPlan, execCtx.batchId)
      } else {
        execCtx.finishNoExecutionTrigger(execCtx.batchId)
      }

      // Signal waiting threads. Note this must be after finishTrigger() to ensure all
      // activities (progress generation, etc.) have completed before signaling.
      withProgressLocked { awaitProgressLockCondition.signalAll() }

      // If the current batch has been executed, then increment the batch id and reset flag.
      // Otherwise, there was no data to execute the batch and sleep for some time
      if (execCtx.isCurrentBatchConstructed) {
        triggerExecutor.setNextBatch(execCtx.getNextContext())
        execCtx.onExecutionComplete()
      } else if (triggerExecutor.isInstanceOf[MultiBatchExecutor]) {
        logInfo("Finished processing all available data for the trigger, terminating this " +
          "Trigger.AvailableNow query")
        state.set(TERMINATED)
      } else Thread.sleep(pollingDelayMs)
    }
    execCtx.updateStatusMessage("Waiting for next trigger")
    isActive
  }

  /**
   * Conduct sanity checks on the offset log to make sure it is correct and expected.
   * Also return the previous offset written to the offset log
   * @param latestBatchId the batch id of the current micro batch
   * @return A option that contains the offset of the previously written batch
   */
  def validateOffsetLogAndGetPrevOffset(latestBatchId: Long): Option[OffsetSeqBase] = {
    if (latestBatchId != 0) {
      Some(offsetLog.get(latestBatchId - 1).getOrElse {
        logError(log"The offset log for batch ${MDC(LogKeys.BATCH_ID, latestBatchId - 1)} " +
          log"doesn't exist, which is required to restart the query from the latest batch " +
          log"${MDC(LogKeys.LATEST_BATCH_ID, latestBatchId)} from the offset log. Please ensure " +
          log"there are two subsequent offset logs available for the latest batch via manually " +
          log"deleting the offset file(s). Please also ensure the latest batch for commit log is " +
          log"equal or one batch earlier than the latest batch for offset log.")
        throw new IllegalStateException(s"batch ${latestBatchId - 1} doesn't exist")
      })
    } else {
      None
    }
  }

  /**
   * Populate the start offsets to start the execution at the current offsets stored in the sink
   * (i.e. avoid reprocessing data that we have already processed). This function must be called
   * before any processing occurs and will populate the following fields in the execution context
   * of this micro-batch
   *  - batchId
   *  - startOffset
   *  - endOffsets
   *  The basic structure of this method is as follows:
   *
   *  Identify (from the offset log) the offsets used to run the last batch
   *  IF last batch exists THEN
   *    Set the next batch to be executed as the last recovered batch
   *    Check the commit log to see which batch was committed last
   *    IF the last batch was committed THEN
   *      Call getBatch using the last batch start and end offsets
   *      // ^^^^ above line is needed since some sources assume last batch always re-executes
   *      Setup for a new batch i.e., start = last batch end, and identify new end
   *    DONE
   *  ELSE
   *    Identify a brand new batch
   *  DONE
   */
  protected def populateStartOffsets(
      execCtx: MicroBatchExecutionContext,
      sparkSessionToRunBatches: SparkSession): Unit = {
    execCtx.sinkCommitProgress = None
    offsetLog.getLatest() match {
      case Some((latestBatchId, nextOffsets)) =>
        /* First assume that we are re-executing the latest known batch
         * in the offset log */
        execCtx.batchId = latestBatchId
        execCtx.isCurrentBatchConstructed = true
        execCtx.endOffsets = nextOffsets.toStreamProgress(sources, sourceIdMap)

        // validate the integrity of offset log and get the previous offset from the offset log
        val secondLatestOffsets = validateOffsetLogAndGetPrevOffset(latestBatchId)
        secondLatestOffsets.foreach { offset =>
          execCtx.startOffsets = offset.toStreamProgress(sources, sourceIdMap)
        }
        val latestCommittedBatch = commitLog.getLatest()
        val committedBatchId = latestCommittedBatch.map(_._1).getOrElse(-1L)
        // update offset metadata
        nextOffsets.metadataOpt.foreach { metadata =>
          val metadataWithRecoveredPartitions = recoverStatefulShufflePartitions(
            metadata, sparkSessionToRunBatches, latestBatchId, committedBatchId)
          OffsetSeqMetadata.setSessionConf(
            metadataWithRecoveredPartitions, sparkSessionToRunBatches.sessionState.conf)
          execCtx.offsetSeqMetadata = OffsetSeqMetadata(
            metadataWithRecoveredPartitions.batchWatermarkMs,
            metadataWithRecoveredPartitions.batchTimestampMs,
            sparkSessionToRunBatches.conf)
          watermarkTracker = WatermarkTracker(sparkSessionToRunBatches.conf, logicalPlan)
          watermarkTracker.setWatermark(metadataWithRecoveredPartitions.batchWatermarkMs)
        }

        /* identify the current batch id: if commit log indicates we successfully processed the
         * latest batch id in the offset log, then we can safely move to the next batch
         * i.e., committedBatchId + 1 */
        latestCommittedBatch match {
          case Some((latestCommittedBatchId, commitMetadata)) =>
            commitMetadata.stateUniqueIds.foreach {
              stateUniqueIds => currentStateStoreCkptId ++= stateUniqueIds
            }
            commitMetadata match {
              case v3: CommitMetadataV3 =>
                sinkMetadataMap ++= v3.sinkMetadataMap
              case _ =>
            }
            if (latestBatchId == latestCommittedBatchId) {
              /* The last batch was successfully committed, so we can safely process a
               * new next batch but first:
               * Make a call to getBatch using the offsets from previous batch.
               * because certain sources (e.g., KafkaSource) assume on restart the last
               * batch will be executed before getOffset is called again. */
              execCtx.endOffsets.foreach {
                case (source: Source, end: Offset) =>
                  val start = execCtx.startOffsets.get(source).map(_.asInstanceOf[Offset])
                  source.getBatch(start, end)
                case nonV1Tuple =>
                  // The V2 API does not have the same edge case requiring getBatch to be called
                  // here, so we do nothing here.
              }
              execCtx.batchId = latestCommittedBatchId + 1
              execCtx.isCurrentBatchConstructed = false
              execCtx.startOffsets ++= execCtx.endOffsets
              watermarkTracker.setWatermark(
                math.max(watermarkTracker.currentWatermark, commitMetadata.nextBatchWatermarkMs))
            } else if (latestCommittedBatchId == latestBatchId - 1) {
              execCtx.endOffsets.foreach {
                case (source: Source, end: Offset) =>
                  val start = execCtx.startOffsets.get(source).map(_.asInstanceOf[Offset])
                  if (start.map(_ == end).getOrElse(true)) {
                    source.getBatch(start, end)
                  }
                case nonV1Tuple =>
                  // The V2 API does not have the same edge case requiring getBatch to be called
                  // here, so we do nothing here.
              }
            } else if (latestCommittedBatchId < latestBatchId - 1) {
              logWarning(log"Batch completion log latest batch id is " +
                log"${MDC(LogKeys.LATEST_COMMITTED_BATCH_ID, latestCommittedBatchId)}, which is " +
                log"not trailing batchid ${MDC(LogKeys.LATEST_BATCH_ID, latestBatchId)} by one")
            }
          case None => logInfo("no commit log present")
        }
        // initialize committed offsets to start offsets of the most recent committed batch
        committedOffsets = execCtx.startOffsets
        logInfo(log"Resuming at batch ${MDC(LogKeys.BATCH_ID, execCtx.batchId)} with committed " +
          log"offsets ${MDC(LogKeys.STREAMING_OFFSETS_START, execCtx.startOffsets)} and " +
          log"available offsets ${MDC(LogKeys.STREAMING_OFFSETS_END, execCtx.endOffsets)}")
      case None => // We are starting this stream for the first time.
        val shouldVerifyNewCheckpointDirectory =
          sparkSession.conf.get(SQLConf.STREAMING_VERIFY_CHECKPOINT_DIRECTORY_EMPTY_ON_START)
        if (shouldVerifyNewCheckpointDirectory) {
          verifyNewCheckpointDirectory()
        }
        logInfo(s"Starting new streaming query.")
        execCtx.batchId = 0
        watermarkTracker = WatermarkTracker(sparkSessionToRunBatches.conf, logicalPlan)
    }
  }

  private def recoverStatefulShufflePartitions(
      metadata: OffsetSeqMetadataBase,
      sparkSessionToRunBatches: SparkSession,
      latestBatchId: Long,
      committedBatchId: Long): OffsetSeqMetadataBase = {
    if (metadata.version != OffsetSeqLog.VERSION_2 ||
        OffsetSeqMetadata.readValueOpt(
          metadata, SQLConf.STATEFUL_SHUFFLE_PARTITIONS_INTERNAL).isDefined ||
        !containsStatefulOperator(analyzedPlan)) {
      metadata
    } else {
      metadata match {
        case v2: OffsetSeqMetadataV2 =>
          val stateCheckpointLocation = new Path(checkpointFile("state")).getParent
          val stateMetadataBatchId = if (committedBatchId >= 0) committedBatchId else latestBatchId
          val failedRecoveryMessage =
            s"Failed to recover the state-store partition count from checkpoint " +
              s"metadata at $stateCheckpointLocation. This can happen if the checkpoint " +
              "was created using offset log format V2 and state metadata was subsequently " +
              "corrupted due to a bug. See SPARK-59919 for more details. Delete the " +
              "checkpoint and restart the query to recover."
          val numPartitionsOpt = try {
            val stateMetadataReader = new StateMetadataPartitionReader(
              stateCheckpointLocation.toString,
              new SerializableConfiguration(
                sparkSessionToRunBatches.sessionState.newHadoopConf()),
              stateMetadataBatchId)
            stateMetadataReader.stateStoreNumPartitions
          } catch {
            case NonFatal(e) => throw new SparkException(failedRecoveryMessage, e)
          }
          val numPartitions = numPartitionsOpt.getOrElse {
            throw new SparkException(failedRecoveryMessage)
          }
          logWarning(log"Recovered state-store partition count " +
            log"${MDC(CONFIG, SQLConf.SHUFFLE_PARTITIONS.key)}=" +
            log"${MDC(NUM_PARTITIONS, numPartitions)} from checkpoint state metadata")
          OffsetSeqMetadata.withStatefulShufflePartitions(v2, numPartitions)
        case _ =>
          metadata
      }
    }
  }

  /**
   * Verify that the checkpoint directory is in a good state to start a new
   * streaming query. This checks that the offsets, state, commits directories are
   * either non-existent or empty.
   *
   * If this check fails, an exception is thrown.
   */
  private def verifyNewCheckpointDirectory(): Unit = {
    val fileManager = CheckpointFileManager.create(new Path(resolvedCheckpointRoot),
      sparkSession.sessionState.newHadoopConf())
    var dirNamesThatShouldNotHaveFiles = Array[String](DIR_NAME_OFFSETS, DIR_NAME_COMMITS)

    // Since real-time mode writes the offset log after the batch is committed, the state directory
    // may contain files so we want to allow the streaming query to retry.
    if (!trigger.isInstanceOf[RealTimeTrigger]) {
      dirNamesThatShouldNotHaveFiles :+= DIR_NAME_STATE
    }

    dirNamesThatShouldNotHaveFiles.foreach { dirName =>
      val path = new Path(resolvedCheckpointRoot, dirName)

      if (fileManager.exists(path) && !fileManager.list(path).isEmpty) {
        val loc = path.toString
        throw StateStoreErrors.streamingStateCheckpointLocationNotEmpty(loc)
      }
    }
  }

  /**
   * Returns true if there is any new data available to be processed.
   */
  private def isNewDataAvailable(execCtx: MicroBatchExecutionContext): Boolean = {
    // For real-time mode, we always assume there is new data and run the batch.
    if (trigger.isInstanceOf[RealTimeTrigger]) {
      true
    } else {
      execCtx.endOffsets.exists {
        case (source, available) =>
          execCtx.startOffsets
            .get(source)
            .map(committed => committed != available)
            .getOrElse(true)
      }
    }
  }

  /**
   * Get the startOffset from endOffsets. This is to be used in
   * latestOffset(startOffset, readLimit)
   */
  private def getStartOffset(
      execCtx: MicroBatchExecutionContext,
      dataStream: SparkDataStream): OffsetV2 = {
    val startOffsetOpt = execCtx.startOffsets.get(dataStream)
    dataStream match {
      case _: Source =>
        startOffsetOpt.orNull
      case v2: MicroBatchStream =>
        startOffsetOpt.map(offset => v2.deserializeOffset(offset.json))
          .getOrElse(v2.initialOffset())
    }
  }

  /**
   * Attempts to construct a batch according to:
   *  - Availability of new data
   *  - Need for timeouts and state cleanups in stateful operators
   *
   * Returns true only if the next batch should be executed.
   *
   * Here is the high-level logic on how this constructs the next batch.
   * - Check each source whether new data is available
   * - Updated the query's metadata and check using the last execution whether there is any need
   *   to run another batch (for state clean up, etc.)
   * - If either of the above is true, then construct the next batch by committing to the offset
   *   log that range of offsets that the next batch will process.
   */
  private def constructNextBatch(
      execCtx: MicroBatchExecutionContext,
      noDataBatchesEnabled: Boolean): Boolean = withProgressLocked {
    if (execCtx.isCurrentBatchConstructed) return true

    // Generate a map from each unique source to the next available offset.
    val (nextOffsets, recentOffsets) = uniqueSources.toSeq.map {
      case (s: AvailableNowDataStreamWrapper, limit) =>
        execCtx.updateStatusMessage(s"Getting offsets from $s")
        val originalSource = s.delegate
        execCtx.reportTimeTaken("latestOffset") {
          val next = s.latestOffset(getStartOffset(execCtx, originalSource), limit)
          val latest = s.reportLatestOffset()
          ((originalSource, Option(next)), (originalSource, Option(latest)))
        }
      case (s: SupportsAdmissionControl, limit) =>
        execCtx.updateStatusMessage(s"Getting offsets from $s")
        execCtx.reportTimeTaken("latestOffset") {
          val next = s.latestOffset(getStartOffset(execCtx, s), limit)
          val latest = s.reportLatestOffset()
          ((s, Option(next)), (s, Option(latest)))
        }
      case (s: Source, _) =>
        execCtx.updateStatusMessage(s"Getting offsets from $s")
        execCtx.reportTimeTaken("getOffset") {
          val offset = s.getOffset
          ((s, offset), (s, offset))
        }
      case (s: MicroBatchStream, _) =>
        execCtx.updateStatusMessage(s"Getting offsets from $s")
        execCtx.reportTimeTaken("latestOffset") {
          val latest = s.latestOffset()
          ((s, Option(latest)), (s, Option(latest)))
        }
      case (s, _) =>
        // for some reason, the compiler is unhappy and thinks the match is not exhaustive
        throw new IllegalStateException(s"Unexpected source: $s")
    }.unzip

    execCtx.endOffsets ++= nextOffsets.filter { case (_, o) => o.nonEmpty }
      .map(p => p._1 -> p._2.get).toMap
    execCtx.latestOffsets ++= recentOffsets.filter { case (_, o) => o.nonEmpty }
      .map(p => p._1 -> p._2.get).toMap

    // Update the query metadata
    execCtx.offsetSeqMetadata = execCtx.offsetLogFormatVersionOpt.get match {
      case OffsetSeqLog.VERSION_2 =>
        OffsetSeqMetadataV2(
          batchWatermarkMs = watermarkTracker.currentWatermark,
          batchTimestampMs = triggerClock.getTimeMillis(),
          conf = execCtx.offsetSeqMetadata.conf
        )
      case OffsetSeqLog.VERSION_1 =>
        OffsetSeqMetadata(
          batchWatermarkMs = watermarkTracker.currentWatermark,
          batchTimestampMs = triggerClock.getTimeMillis(),
          conf = execCtx.offsetSeqMetadata.conf
        )
      case v =>
        throw QueryExecutionErrors.logVersionGreaterThanSupported(v, OffsetSeqLog.MAX_VERSION)
    }

    // Check whether next batch should be constructed
    val lastExecutionRequiresAnotherBatch = noDataBatchesEnabled &&
      // need to check the execution plan of the previous batch
      execCtx.previousContext.map { plan =>
        Option(plan.executionPlan).exists(_.shouldRunAnotherBatch(execCtx.offsetSeqMetadata))
      }.getOrElse(false)
    val shouldConstructNextBatch = isNewDataAvailable(execCtx) || lastExecutionRequiresAnotherBatch
    logTrace(
      s"noDataBatchesEnabled = $noDataBatchesEnabled, " +
      s"lastExecutionRequiresAnotherBatch = $lastExecutionRequiresAnotherBatch, " +
      s"isNewDataAvailable = ${isNewDataAvailable(execCtx)}, " +
      s"shouldConstructNextBatch = $shouldConstructNextBatch")

    if (shouldConstructNextBatch) {
      // Commit the next batch offset range to the offset log
      execCtx.updateStatusMessage("Writing offsets to log")
      execCtx.reportTimeTaken("walCommit") {
        markMicroBatchStart(execCtx)

        // NOTE: The following code is correct because runStream() processes exactly one
        // batch at a time. If we add pipeline parallelism (multiple batches in flight at
        // the same time), this cleanup logic will need to change.

        // Now that we've updated the scheduler's persistent checkpoint, it is safe for the
        // sources to discard data from the previous batch.
        cleanUpLastExecutedMicroBatch(execCtx)

        // It is now safe to discard the metadata beyond the minimum number to retain.
        // Note that purge is exclusive, i.e. it purges everything before the target ID.
        if (minLogEntriesToMaintain < execCtx.batchId) {
          if (useAsyncPurge) {
            purgeAsync(execCtx.batchId)
          } else {
            purge(execCtx.batchId - minLogEntriesToMaintain)
          }
        }
      }
      noNewData = false
    } else {
      noNewData = true
      awaitProgressLockCondition.signalAll()
    }
    shouldConstructNextBatch
  }

  protected def commitSources(offsetSeq: OffsetSeqBase): Unit = {
    offsetSeq.toStreamProgress(sources, sourceIdMap).foreach {
      case (src: Source, off: Offset) => src.commit(off)
      case (stream: MicroBatchStream, off) =>
        stream.commit(stream.deserializeOffset(off.json))
      case (src, _) =>
        throw new IllegalArgumentException(
          s"Unknown source is found at constructNextBatch: $src")
    }
  }

  /**
   * Processes any data available between `endOffsets` and `startOffset`.
   * @param sparkSessionToRunBatch Isolated [[SparkSession]] to run this batch with.
   */
  private def runBatch(
      execCtx: MicroBatchExecutionContext,
      sparkSessionToRunBatch: SparkSession): Unit = {
    logDebug(s"Running batch ${execCtx.batchId}")

    // Request unprocessed data from all sources.
    val mutableNewData = mutable.Map.empty ++ execCtx.reportTimeTaken("getBatch") {
      execCtx.endOffsets.flatMap {
        case (source: Source, available: Offset)
          if execCtx.startOffsets.get(source).map(_ != available).getOrElse(true) =>
          val current = execCtx.startOffsets.get(source).map(_.asInstanceOf[Offset])
          val batch = source.getBatch(current, available)
          assert(batch.isStreaming,
            s"DataFrame returned by getBatch from $source did not have isStreaming=true\n" +
              s"${batch.queryExecution.logical}")
          logDebug(s"Retrieving data from $source: $current -> $available")
          Some(source -> batch.logicalPlan)

        case (stream: MicroBatchStream, _) if trigger.isInstanceOf[RealTimeTrigger] =>
          if (!stream.isInstanceOf[SupportsRealTimeMode]) {
            throw new SparkIllegalArgumentException(
              errorClass = "STREAMING_REAL_TIME_MODE.INPUT_STREAM_NOT_SUPPORTED",
              messageParameters = Map("className" -> stream.getClass.getName)
            )
          }
          val current = execCtx.startOffsets.get(stream).map {
            off => stream.deserializeOffset(off.json)
          }
          val startOffset = current.getOrElse(stream.initialOffset)
          Some(stream -> OffsetHolder(startOffset, None))

        case (stream: MicroBatchStream, available)
          if execCtx.startOffsets.get(stream).map(_ != available).getOrElse(true) =>
          val current = execCtx.startOffsets.get(stream).map {
            off => stream.deserializeOffset(off.json)
          }
          val endOffset: OffsetV2 = available match {
            case v1: SerializedOffset => stream.deserializeOffset(v1.json)
            case v2: OffsetV2 => v2
          }
          val startOffset = current.getOrElse(stream.initialOffset)
          logDebug(s"Retrieving data from $stream: $current -> $endOffset")

          // To be compatible with the v1 source, the `newData` is represented as a logical plan,
          // while the `newData` of v2 source is just the start and end offsets. Here we return a
          // fake logical plan to carry the offsets.
          Some(stream -> OffsetHolder(startOffset, Some(endOffset)))

        case _ => None
      }
    }

    // SPARK-63113: the plan that replaces a source without data names the source, as the plan of a
    // source with data does, so that two stateful children of a streaming Union over different
    // sources are not equal plans in a micro-batch in which both sources have no data, and
    // RemoveNoopUnion does not remove one of them. A checkpoint written before keeps the earlier
    // plan.
    val nameEmptySource = !sparkSessionToRunBatch.sessionState.conf.getConf(
      SQLConf.REMOVE_NOOP_UNION_CAN_REMOVE_STATEFUL_STREAMING_CHILDREN)
    // Replace sources in the logical plan with data that has arrived since the last batch.
    val newBatchesPlan = logicalPlan transform {
      // For v1 sources.
      case StreamingExecutionRelation(source, output, catalogTable, _) =>
        mutableNewData.get(source).map { dataPlan =>
          val hasFileMetadata = output.exists {
            case FileSourceMetadataAttribute(_) => true
            case _ => false
          }
          val finalDataPlan = dataPlan transformUp {
            // SPARK-53625: Propagate metadata columns through Projects
            case p: Project if hasFileMetadata =>
              // Check if there is any metadata fields not in the output list
              val newMetadata = p.metadataOutput.filterNot(p.outputSet.contains)
              if (newMetadata.nonEmpty) {
                // If so, add it to projection
                p.copy(projectList = p.projectList ++ newMetadata)
              } else {
                p
              }
            case l: LogicalRelation =>
              var newRelation = l
              if (hasFileMetadata) {
                newRelation = newRelation.withMetadataColumns()
              }
              // If the catalog table is not set in the batch plan generated by the source, we will
              // pick up the one from `StreamingExecutionRelation`. Otherwise, we will skip this
              // step. The skipping can happen in the following cases:
              // - We re-visit the same `StreamingExecutionRelation`. For example, self-union will
              //   share the same `StreamingExecutionRelation` and `transform` will visit it twice.
              //   This is safe to skip.
              // - A source that sets the catalog table explicitly. We will pick up the one provided
              //   by the source directly to maintain the same behavior.
              if (newRelation.catalogTable.isEmpty) {
                catalogTable.foreach { table =>
                  newRelation = newRelation.copy(catalogTable = Some(table))
                }
              } else if (catalogTable.exists(_ ne newRelation.catalogTable.get)) {
                // Output a warning if `catalogTable` is provided by the source rather than engine
                logWarning(log"Source ${MDC(LogKeys.SPARK_DATA_STREAM, source)} should not " +
                  log"produce the information of catalog table by its own.")
              }
              newRelation
          }
          val finalDataPlanWithStream = finalDataPlan transformUp {
            case l: StreamSourceAwareLogicalPlan => l.withStream(source)
          }
          // SPARK-40460: overwrite the entry with the new logicalPlan
          // because it might contain the _metadata column. It is a necessary change,
          // in the ProgressReporter, we use the following mapping to get correct streaming metrics:
          // streaming logical plan (with sources) <==> trigger's logical plan <==> executed plan
          mutableNewData.put(source, finalDataPlanWithStream)
          val maxFields = SQLConf.get.maxToStringFields
          assert(output.size == finalDataPlanWithStream.output.size,
            s"Invalid batch: ${truncatedString(output, ",", maxFields)} != " +
              s"${truncatedString(finalDataPlanWithStream.output, ",", maxFields)}")

          val aliases = output.zip(finalDataPlanWithStream.output).map { case (to, from) =>
            Alias(from, to.name)(exprId = to.exprId, explicitMetadata = Some(from.metadata))
          }
          Project(aliases, finalDataPlanWithStream)
        }.getOrElse {
          // The relation names its source unless the query reads the conf of RemoveNoopUnion as
          // true, so that RemoveNoopUnion keeps stateful children over different sources apart.
          // ProgressReporter counts input rows only for sources with new data, so the name does
          // not add rows for this source.
          LocalRelation(output, isStreaming = true,
            stream = if (nameEmptySource) Some(source) else None)
        }

      // For v2 sources.
      case r: StreamingDataSourceV2ScanRelation =>
        mutableNewData.get(r.stream).map {
          case OffsetHolder(start, end) =>
            r.copy(startOffset = Some(start), endOffset = end)
        }.getOrElse {
          // The relation names its source unless the query reads the conf of RemoveNoopUnion as
          // true, so that RemoveNoopUnion keeps stateful children over different sources apart.
          // ProgressReporter counts input rows only for sources with new data, so the name does
          // not add rows for this source.
          LocalRelation(r.output, isStreaming = true,
            stream = if (nameEmptySource) Some(r.stream) else None)
        }
    }
    execCtx.newData = mutableNewData.toMap
    // Rewire the plan to use the new attributes that were returned by the source.
    val newAttributePlan = MicroBatchExecution.withBatchTimestamp(
      newBatchesPlan, execCtx.offsetSeqMetadata.batchTimestampMs)

    val triggerLogicalPlan = sink match {
      case _: Sink =>
        newAttributePlan.asInstanceOf[WriteToMicroBatchDataSourceV1].withNewBatchId(execCtx.batchId)
      case _: SupportsWrite =>
        newAttributePlan.asInstanceOf[WriteToMicroBatchDataSource].withNewBatchId(execCtx.batchId)
      case _ => throw new IllegalArgumentException(s"unknown sink type for $sink")
    }

    sparkSessionToRunBatch.sparkContext.setLocalProperty(
      MicroBatchExecution.BATCH_ID_KEY, execCtx.batchId.toString)
    sparkSessionToRunBatch.sparkContext.setLocalProperty(
      StreamExecution.IS_CONTINUOUS_PROCESSING, false.toString)

    loggingThreadContext.put(LogKeys.BATCH_ID.name, execCtx.batchId.toString)

    execCtx.reportTimeTaken("queryPlanning") {
      execCtx.executionPlan = new IncrementalExecution(
        sparkSessionToRunBatch,
        triggerLogicalPlan,
        outputMode,
        checkpointFile("state"),
        id,
        runId,
        execCtx.batchId,
        offsetLog.offsetSeqMetadataForBatchId(execCtx.batchId - 1),
        execCtx.offsetSeqMetadata,
        watermarkPropagator,
        execCtx.previousContext.isEmpty,
        currentStateStoreCkptId,
        stateSchemaMetadatas,
        isTerminatingTrigger = trigger.isInstanceOf[AvailableNowTrigger.type],
        isRealTimeMode = trigger.isInstanceOf[RealTimeTrigger],
        pushedFilterRewrites = pushedFilterRewrites,
        watermarkDirectionCheckedAtStart = watermarkDirectionCheckedAtStart)
      execCtx.executionPlan.executedPlan // Force the lazy generation of execution plan
    }
    // Set up StateStore commit tracking before execution begins
    setupStateStoreCommitTracking(execCtx)

    markMicroBatchExecutionStart(execCtx)
    if (!isActive) {
      // Workaround for the case the interrupt status is unexpectedly cleared. See SPARK-57963 for
      // more details.
      Thread.currentThread.interrupt
    }

    if (trigger.isInstanceOf[RealTimeTrigger]) {
      RealTimeModeAllowlist.checkAllowedPhysicalOperator(
        execCtx.executionPlan.executedPlan,
        sparkSession.sessionState.conf.getConf(
          SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK)
      )
    }

    if (execCtx.previousContext.isEmpty) {
      purgeStatefulMetadataAsync(execCtx.executionPlan.executedPlan)
    }

    val nextBatch =
      new Dataset(execCtx.executionPlan, ExpressionEncoder(execCtx.executionPlan.analyzed.schema))

    val batchSinkProgress: Option[StreamWriterCommitProgress] =
      execCtx.reportTimeTaken("addBatch") {
      SQLExecution.withNewExecutionId(execCtx.executionPlan) {
        sink match {
          case s: Sink =>
            if (trigger.isInstanceOf[RealTimeTrigger]) {
              throw new SparkIllegalStateException(
                errorClass = "STREAMING_REAL_TIME_MODE.SINK_NOT_SUPPORTED",
                messageParameters = Map("className" -> s.getClass.getName)
              )
            }
            s.addBatch(execCtx.batchId, nextBatch)
            // DSv2 write node has a mechanism to invalidate DSv2 relation, but there is no
            // corresponding one for DSv1. Given we have an information of catalog table for sink,
            // we can refresh the catalog table once the write has succeeded.
            plan.catalogTable.foreach { tbl =>
              sparkSession.catalog.refreshTable(tbl.identifier.quotedString)
            }
          case _: SupportsWrite =>
            // This doesn't accumulate any data - it just forces execution of the microbatch writer.
            nextBatch.collect()
        }
        execCtx.executionPlan.executedPlan match {
          case w: WriteToDataSourceV2Exec => w.commitProgress
          case _ => None
        }
      }
    }

    withProgressLocked {
      execCtx.sinkCommitProgress = batchSinkProgress
      markMicroBatchEnd(execCtx)
    }
    logDebug(s"Completed batch ${execCtx.batchId}")
  }


  /**
   * Called at the start of the micro batch with given offsets. It takes care of offset
   * checkpointing to offset log and any microbatch startup tasks.
   */
  protected def markMicroBatchStart(execCtx: MicroBatchExecutionContext): Unit = {

    if (!trigger.isInstanceOf[RealTimeTrigger]) {
      if (!offsetLog.add(
          execCtx.batchId,
          execCtx.endOffsets.toOffsets(sources, sourceIdMap, execCtx.offsetSeqMetadata)
        )) {
        throw QueryExecutionErrors.concurrentStreamLogUpdate(execCtx.batchId)
      }

      logInfo(
        log"Committed offsets for batch ${MDC(LogKeys.BATCH_ID, execCtx.batchId)}. " +
        log"Metadata ${MDC(LogKeys.OFFSET_SEQUENCE_METADATA, execCtx.offsetSeqMetadata.toString)}"
      )
    } else {
      logInfo(log"Delay offset logging for batch ${MDC(BATCH_ID, execCtx.batchId)} " +
        log"in real time mode.")
    }
  }

  /**
   * Method called once after the planning is done and before the start of the microbatch execution.
   * It can be used to perform any pre-execution tasks.
   */
  protected def markMicroBatchExecutionStart(execCtx: MicroBatchExecutionContext): Unit = {}

  /**
   * Store the state store checkpoint id for a finishing batch to `currentStateStoreCkptId`,
   * which will be retrieved later when the next batch starts.
   */
  private def updateStateStoreCkptIdForOperator(
      execCtx: MicroBatchExecutionContext,
      opId: Long,
      checkpointInfo: Array[StatefulOpStateStoreCheckpointInfo]): Unit = {
    // Validate that each partition's baseStateStoreCkptId matches what the driver sent
    currentStateStoreCkptId.get(opId).foreach { previousCkptIds =>
      checkpointInfo.foreach { info =>
        val expectedBaseId = previousCkptIds(info.partitionId)
        val actualBaseId = info.baseStateStoreCkptId
        if (!actualBaseId.exists(_.sameElements(expectedBaseId))) {
          throw StateStoreErrors.stateStoreBaseCheckpointIdMismatch(
            info.batchVersion,
            info.partitionId,
            opId,
            expectedBaseId.mkString("[", ", ", "]"),
            actualBaseId.map(_.mkString("[", ", ", "]")).getOrElse("None"))
        }
      }
    }
    checkpointInfo.map(_.batchVersion).foreach { v =>
      assert(
        execCtx.batchId == -1 || v == execCtx.batchId + 1,
        s"Batch version ${execCtx.batchId} should generate state store checkpoint " +
          s"version ${execCtx.batchId + 1} but we see ${v}")
    }
    val ckptIds = checkpointInfo.map { info =>
      assert(info.stateStoreCkptId.isDefined)
      info.stateStoreCkptId.get
    }
    currentStateStoreCkptId.put(opId, ckptIds)
  }

  /**
   * Walk the query plan `latestExecPlan` to find out a StateStoreWriter operator. Retrieve
   * the state store checkpoint id from the operator and update it to `currentStateStoreCkptId`.
   * @param execCtx information is needed to do some validation.
   * @param latestExecPlan the query plan that contains stateful operators where we would
   *                       extract the state store checkpoint id.
   */
  private def updateStateStoreCkptId(
      execCtx: MicroBatchExecutionContext,
      latestExecPlan: SparkPlan): Unit = {
    latestExecPlan.collect {
      case e: StateStoreWriter =>
        assert(e.stateInfo.isDefined, "StateInfo should not be empty in StateStoreWriter")
        updateStateStoreCkptIdForOperator(
          execCtx,
          e.stateInfo.get.operatorId,
          e.getStateStoreCheckpointInfo())
    }
  }


  /**
   * Set up tracking for StateStore commits before batch execution begins.
   * This collects information about expected stateful operators and initializes
   * commit tracking, but only for ForeachBatchSink without global aggregates or limits.
   */
  private def setupStateStoreCommitTracking(execCtx: MicroBatchExecutionContext): Unit = {
    try {
      // Collect stateful operators from the executed plan
      val statefulOps = execCtx.executionPlan.executedPlan.collect {
        case s: StateStoreWriter => s
      }

      if (statefulOps.nonEmpty &&
        sparkSession.sessionState.conf.stateStoreCommitValidationEnabled) {

        // Start tracking before execution begins
        // We only validate commits for ForeachBatchSink because it's the only sink where
        // user-defined functions can cause partial processing (e.g., using show() or limit()).
        // We exclude queries with global aggregates or limits because they naturally don't
        // process all partitions, making commit validation unnecessary and potentially noisy.
        if (sink.isInstanceOf[ForeachBatchSink[_]] && !hasGlobalAggregateOrLimit) {
          progressReporter.shouldValidateStateStoreCommit.set(true)
          // Build expected stores map: operatorId -> (storeName -> numPartitions)
          val expectedStores = statefulOps.map { op =>
            val operatorId = op.getStateInfo.operatorId
            val numPartitions = op.getStateInfo.numPartitions
            val storeNames = op.stateStoreNames.map(_ -> numPartitions).toMap
            operatorId -> storeNames
          }.toMap
          sparkSession.streams.stateStoreCoordinator
            .startStateStoreCommitTrackingForBatch(runId, execCtx.batchId, expectedStores)
        }
        // TODO: Find out how to dynamically set the SQLConf at this point to disable
        //  the commit tracking
      }
    } catch {
      case NonFatal(e) =>
        // Log but don't fail the query for tracking setup errors
        logWarning(log"Error during StateStore commit tracking setup for batch " +
          log"${MDC(BATCH_ID, execCtx.batchId)}", e)
    }
  }

  /**
   * Called after the microbatch has completed execution. It takes care of committing the offset
   * to commit log and other bookkeeping.
   */
  protected def markMicroBatchEnd(execCtx: MicroBatchExecutionContext): Unit = {
    val latestExecPlan = execCtx.executionPlan.executedPlan
    watermarkTracker.updateWatermark(latestExecPlan)
    if (StatefulOperatorStateInfo.enableStateStoreCheckpointIds(
      sparkSessionForStream.sessionState.conf)) {
      updateStateStoreCkptId(execCtx, latestExecPlan)
    }

    // In real-time mode, we delay the offset logging until the end of the batch.
    // We first gather the offsets processed up to from all RealTimeStreamScanExec,
    // i.e. tasks that execute a source partition.  We merge the offsets and
    // write them to the offset log
    if (trigger.isInstanceOf[RealTimeTrigger]) {
      populateBatchOffsetsForRTM(execCtx)
      execCtx.reportTimeTaken("walCommit") {
        if (!offsetLog.add(
          execCtx.batchId,
          execCtx.endOffsets.toOffsets(sources, sourceIdMap, execCtx.offsetSeqMetadata)
          )) {
          throw QueryExecutionErrors.concurrentStreamLogUpdate(execCtx.batchId)
        }
      }
      logInfo(
        log"Committed offsets for batch ${MDC(LogKeys.BATCH_ID, execCtx.batchId)}. Metadata " +
        log"${MDC(LogKeys.OFFSET_SEQUENCE_METADATA, execCtx.offsetSeqMetadata)}"
      )

      // State schema validation and broadcast creation still happen during planning, but RTM
      // defers operator metadata until its end offset is durable. This prevents a failed batch
      // from leaving metadata that has no corresponding offset log entry.
      execCtx.executionPlan.writeRecordedStateMetadata()
    }

    execCtx.reportTimeTaken("commitOffsets") {
      val stateStoreCkptId = if (StatefulOperatorStateInfo.enableStateStoreCheckpointIds(
        sparkSessionForStream.sessionState.conf)) {
        Some(currentStateStoreCkptId.toMap)
      } else {
        None
      }
      val metadata = if (commitLogV3Enabled) {
        val sinkApiVersion = sink match {
          case _: SupportsWrite => "DSv2"
          case _ => "DSv1"
        }
        val currentSinkInfo = SinkMetadataInfo(
          sinkName = sinkName,
          commitOffset = OffsetSeqLog.SERIALIZED_VOID_OFFSET,
          providerName = sink.getClass.getName,
          apiVersion = sinkApiVersion,
          isActive = true)
        // Mark every previously-seen sink as inactive, then overlay the current sink as active.
        // The previous entry for [[sinkName]], if any, is overwritten here.
        val deactivated = sinkMetadataMap.iterator
          .map { case (name, info) => name -> info.copy(isActive = false) }
          .toMap
        val updatedSinkMap = deactivated + (sinkName -> currentSinkInfo)
        sinkMetadataMap.clear()
        sinkMetadataMap ++= updatedSinkMap
        commitLog.createMetadata(
          nextBatchWatermarkMs = watermarkTracker.currentWatermark,
          stateUniqueIds = stateStoreCkptId,
          sinkMetadataMap = updatedSinkMap,
          commitLogFormatVersion = CommitLog.VERSION_3)
      } else {
        commitLog.createMetadata(
          nextBatchWatermarkMs = watermarkTracker.currentWatermark,
          stateUniqueIds = stateStoreCkptId,
          commitLogFormatVersion = execCtx.commitLogFormatVersionOpt.getOrElse(
            sparkSessionForStream.sessionState.conf.streamingCommitLogFormatVersion))
      }
      if (!commitLog.add(execCtx.batchId, metadata)) {
        throw QueryExecutionErrors.concurrentStreamLogUpdate(execCtx.batchId)
      }
    }
    signalProcessAllAvailableIfRealTimeMode(execCtx)
    committedOffsets ++= execCtx.endOffsets
  }

  /**
   * When running in RealTimeTrigger mode, this method extracts the end offsets after the current
   * batch has finished execution and writes them to the execution context. In real-time mode the
   * end offsets are not known up front; they are gathered from all [[RealTimeStreamScanExec]]
   * nodes (i.e. tasks that execute a source partition), merged, and recorded on the context so
   * they can subsequently be written to the offset log.
   */
  protected def populateBatchOffsetsForRTM(execCtx: MicroBatchExecutionContext): Unit = {
    assert(trigger.isInstanceOf[RealTimeTrigger])

    val execs = StreamingQueryPlanTraverseHelper
      .collectFromUnfoldedPlan(lastExecution.executedPlan) {
      case e: RealTimeStreamScanExec => e
    }

    val endOffsetMap = MutableMap[SparkDataStream, OffsetV2]()
    execs.foreach { e =>
      val lowLatencyExec = e.asInstanceOf[RealTimeStreamScanExec]
      val accus: Seq[PartitionOffsetWithIndex] =
        lowLatencyExec.endOffsetsAccumulator.value.asScala.toSeq
      val sortedPartitionOffsets = accus.sortBy(_.index).map(_.partitionOffset).toArray
      val source = e.stream
      val endOffset = source
        .asInstanceOf[SupportsRealTimeMode]
        .mergeOffsets(sortedPartitionOffsets)
      endOffsetMap += (source -> endOffset)
    }

    assert(endOffsetMap.size == execs.size, "Identical sources exist in the physical nodes" +
      " which is not supported.")

    execCtx.endOffsets ++= endOffsetMap
    execCtx.recordEndOffsets(execCtx.endOffsets)
    execCtx.recordTriggerOffsets(
      from = execCtx.startOffsets,
      to = execCtx.endOffsets,
      latest = execCtx.latestOffsets
    )
  }

  /**
   * RealTime Mode deals with ProcessAllAvailable() differently. Unlike non-real-time mode, which
   * sets [[noNewData]] in the query planning phase, real-time mode only knows a batch was empty
   * (i.e. the end offsets did not advance past the start offsets) after the batch has finished.
   * When that is the case, this signals the progress lock so a pending processAllAvailable() call
   * can return.
   */
  protected def signalProcessAllAvailableIfRealTimeMode(
      execCtx: MicroBatchExecutionContext): Unit = {
    if (trigger.isInstanceOf[RealTimeTrigger]) {
      var emptyBatch = true
      sources.foreach { s =>
        execCtx.startOffsets.get(s).foreach { prevOffsets =>
          if (!prevOffsets.equals(execCtx.endOffsets.get(s).get)) {
            emptyBatch = false
          }
        }
      }
      if (emptyBatch) {
        // To trigger processAllAvailable() return.
        noNewData = true
        withProgressLocked {
          awaitProgressLockCondition.signalAll()
        }
      }
    }
  }

  protected def cleanUpLastExecutedMicroBatch(execCtx: MicroBatchExecutionContext): Unit = {
    if (execCtx.batchId != 0) {
      val prevBatchOff = offsetLog.get(execCtx.batchId - 1)
      if (prevBatchOff.isDefined) {
        commitSources(prevBatchOff.get)
        // The watermark for each batch is given as (prev. watermark, curr. watermark), hence
        // we can't purge the previous version of watermark.
        watermarkPropagator.purge(execCtx.batchId - 2)
      } else {
        throw new IllegalStateException(s"batch ${execCtx.batchId - 1} doesn't exist")
      }
    }
  }

  /** Execute a function while locking the stream from making an progress */
  private[sql] def withProgressLocked[T](f: => T): T = {
    awaitProgressLock.lock()
    try {
      f
    } finally {
      awaitProgressLock.unlock()
    }
  }
}

object MicroBatchExecution {
  val BATCH_ID_KEY = "streaming.sql.batchId"

  /**
   * `plan` with the current time and date as the batch timestamp, as each micro-batch reads them.
   * A `CurrentBatchTimestamp` stays non-deterministic until the optimization of the micro-batch
   * ends, when it becomes a literal.
   */
  private[sql] def withBatchTimestamp(plan: LogicalPlan, batchTimestampMs: Long): LogicalPlan =
    plan.transformAllExpressionsWithPruning(_.containsPattern(CURRENT_LIKE)) {
      case ct: CurrentTimestamp =>
        // CurrentTimestamp is not TimeZoneAwareExpression while CurrentBatchTimestamp is.
        // Without TimeZoneId, CurrentBatchTimestamp is unresolved. Here, we use an explicit
        // dummy string to prevent UnresolvedException and to prevent to be used in the future.
        CurrentBatchTimestamp(batchTimestampMs, ct.dataType, Some("Dummy TimeZoneId"))
      case ct: CurrentTimestampNanos =>
        // Like CurrentTimestamp, the nanosecond current_timestamp(p) is not
        // TimeZoneAwareExpression, so supply the dummy time zone. The batch timestamp is
        // millisecond resolution, so the folded TIMESTAMP_LTZ(p) literal has zero
        // nanos-within-micro.
        CurrentBatchTimestamp(batchTimestampMs, ct.dataType, Some("Dummy TimeZoneId"))
      case lt: LocalTimestamp =>
        CurrentBatchTimestamp(batchTimestampMs, lt.dataType, lt.timeZoneId)
      case lt: LocalTimestampNanos =>
        CurrentBatchTimestamp(batchTimestampMs, lt.dataType, lt.timeZoneId)
      case cd: CurrentDate =>
        CurrentBatchTimestamp(batchTimestampMs, cd.dataType, cd.timeZoneId)
    }

  /**
   * Default sink name used when sink evolution is disabled or no explicit name is provided.
   * This maintains backward compatibility with existing streaming queries.
   */
  private[sql] val DEFAULT_SINK_NAME = "sink-0"
}

case class OffsetHolder(start: OffsetV2, end: Option[OffsetV2]) extends LeafNode {
  override def output: Seq[Attribute] = Nil
}
