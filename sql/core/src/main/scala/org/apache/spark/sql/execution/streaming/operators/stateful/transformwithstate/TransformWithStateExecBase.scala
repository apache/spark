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
package org.apache.spark.sql.execution.streaming.operators.stateful.transformwithstate

import org.apache.hadoop.conf.Configuration

import org.apache.spark.{SparkThrowable, TaskContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{EventTime, ProcessingTime}
import org.apache.spark.sql.catalyst.plans.physical.Distribution
import org.apache.spark.sql.execution.{BinaryExecNode, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.LowLatencyClock
import org.apache.spark.sql.execution.streaming.operators.stateful.{StatefulOperatorCustomMetric, StatefulOperatorCustomSumMetric, StatefulOperatorPartitioning, StateStoreWriter, WatermarkSupport}
import org.apache.spark.sql.execution.streaming.operators.stateful.transformwithstate.statefulprocessor.ImplicitGroupingKeyTracker
import org.apache.spark.sql.execution.streaming.state.{NoPrefixKeyStateEncoderSpec, OperatorStateMetadata, RocksDBStateStoreProvider, StateStoreConf, StateStoreErrors, StateStoreId, StateStoreProvider, StateStoreProviderId, TransformWithStateUserFunctionException}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{OutputMode, TimeMode}
import org.apache.spark.sql.types.{BinaryType, StructType}
import org.apache.spark.util.{NextIterator, Utils}

/**
 * This is the base class for physical node that execute `TransformWithState`.
 *
 * It contains some common logics like state store metrics handling, co-locate
 * initial state with the incoming data, and etc. Concrete physical node like
 * `TransformWithStateInPySparkExec` and `TransformWithStateExec` should extend
 * this class.
 */
abstract class TransformWithStateExecBase(
    groupingAttributes: Seq[Attribute],
    timeMode: TimeMode,
    outputMode: OutputMode,
    batchTimestampMs: Option[Long],
    eventTimeWatermarkForEviction: Option[Long],
    child: SparkPlan,
    initialStateGroupingAttrs: Seq[Attribute],
    initialState: SparkPlan,
    isRealTimeMode: Boolean = false)
  extends BinaryExecNode
  with StateStoreWriter
  with WatermarkSupport
  with TransformWithStateMetadataUtils {

  override def operatorStateMetadataVersion: Int = 2

  /**
   * Whether this operator is planned as a streaming stateful operator, with its state in the
   * checkpoint, rather than as in a batch query.
   */
  def isStreaming: Boolean

  override def holdsStreamingState: Boolean = isStreaming

  // Supported state store providers for TransformWithState.
  // TransformWithState currently supports only RocksDBStateStoreProvider.
  private val SUPPORTED_STATE_STORE_PROVIDERS = Set(
    classOf[RocksDBStateStoreProvider].getName
  )

  override def supportsSchemaEvolution: Boolean = true

  override def left: SparkPlan = child

  override def right: SparkPlan = initialState

  // The keys that may have a watermark attribute.
  override def keyExpressions: Seq[Attribute] = groupingAttributes

  @inline
  protected lazy val currentTimestampMsFn: () => Long = () => {
    assert(
      batchTimestampMs.isDefined,
      "batchTimestampMs should be set when " +
        "invoking the currentTimestampMs function. This function must have been " +
        "eagerly created; ensure it is lazy and never invoked before physical planning.")
    // In real-time mode, we use the local wall time as the current processing time.
    // Skew between executors is possible, but we assume it is acceptable for now.
    if (isRealTimeMode) {
      LowLatencyClock.getClock.getTimeMillis()
    } else {
      batchTimestampMs.get
    }
  }

  /**
   * Distribute by grouping attributes - We need the underlying data and the initial state data to
   * have the same grouping so that the data are co-located on the same task.
   */
  override def requiredChildDistribution: Seq[Distribution] = {
    StatefulOperatorPartitioning.getCompatibleDistribution(
      groupingAttributes,
      getStateInfo,
      conf) ::
      StatefulOperatorPartitioning.getCompatibleDistribution(
        initialStateGroupingAttrs,
        getStateInfo,
        conf) ::
      Nil
  }

  /**
   * We need the initial state to also use the ordering as the data so that we can co-locate the
   * keys from the underlying data and the initial state.
   */
  override def requiredChildOrdering: Seq[Seq[SortOrder]] = {
    if (isRealTimeMode) {
      // In real-time mode, we don't need to order the initial state data since we produce the
      // (key, value) pair for every single data. Also, streaming shuffle does not support
      // sorting by nature.
      Seq.fill(children.size)(Nil)
    } else {
      Seq(
        groupingAttributes.map(SortOrder(_, Ascending)),
        initialStateGroupingAttrs.map(SortOrder(_, Ascending)))
    }
  }

  override def shouldRunAnotherBatch(newInputWatermark: Long): Boolean = {
    if (timeMode == ProcessingTime) {
      // TODO SPARK-50180: check if we can return true only if actual timers are registered,
      //  or there is expired state
      true
    } else if (outputMode == OutputMode.Append || outputMode == OutputMode.Update) {
      eventTimeWatermarkForEviction.isDefined &&
      newInputWatermark > eventTimeWatermarkForEviction.get
    } else {
      false
    }
  }

  /**
   * Controls watermark propagation to downstream modes. If timeMode is ProcessingTime, the output
   * rows cannot be interpreted in eventTime, hence this node will not propagate watermark in this
   * timeMode.
   *
   * For timeMode EventTime, output watermark is same as input Watermark because
   * transformWithState does not allow users to set the event time column to be earlier than the
   * watermark.
   */
  override def produceOutputWatermark(inputWatermarkMs: Long): Option[Long] = {
    timeMode match {
      case ProcessingTime =>
        None
      case _ =>
        Some(inputWatermarkMs)
    }
  }

  // operator specific metrics
  override def customStatefulOperatorMetrics: Seq[StatefulOperatorCustomMetric] = {
    Seq(
      // metrics around initial state
      StatefulOperatorCustomSumMetric(
        "initialStateProcessingTimeMs",
        "Number of milliseconds taken to process all initial state"),
      // metrics around state variables
      StatefulOperatorCustomSumMetric("numValueStateVars", "Number of value state variables"),
      StatefulOperatorCustomSumMetric("numListStateVars", "Number of list state variables"),
      StatefulOperatorCustomSumMetric("numMapStateVars", "Number of map state variables"),
      StatefulOperatorCustomSumMetric("numDeletedStateVars", "Number of deleted state variables"),
      // metrics around timers
      StatefulOperatorCustomSumMetric(
        "timerProcessingTimeMs",
        "Number of milliseconds taken to process all timers"),
      StatefulOperatorCustomSumMetric("numRegisteredTimers", "Number of registered timers"),
      StatefulOperatorCustomSumMetric("numDeletedTimers", "Number of deleted timers"),
      StatefulOperatorCustomSumMetric("numExpiredTimers", "Number of expired timers"),
      // metrics around TTL
      StatefulOperatorCustomSumMetric(
        "numValueStateWithTTLVars",
        "Number of value state variables with TTL"),
      StatefulOperatorCustomSumMetric(
        "numListStateWithTTLVars",
        "Number of list state variables with TTL"),
      StatefulOperatorCustomSumMetric(
        "numMapStateWithTTLVars",
        "Number of map state variables with TTL"),
      StatefulOperatorCustomSumMetric(
        "numValuesRemovedDueToTTLExpiry",
        "Number of values removed due to TTL expiry"))
  }

  /** Metadata of this stateful operator and its states stores. */
  override def operatorStateMetadata(
      stateSchemaPaths: List[List[String]]): OperatorStateMetadata = {
    val info = getStateInfo
    getOperatorStateMetadata(stateSchemaPaths, info, shortName, timeMode, outputMode)
  }

  override def validateNewMetadata(
      oldOperatorMetadata: OperatorStateMetadata,
      newOperatorMetadata: OperatorStateMetadata): Unit = {
    validateNewMetadataForTWS(oldOperatorMetadata, newOperatorMetadata)
  }

  // dummy value schema, the real schema will get during state variable init time
  protected val DUMMY_VALUE_ROW_SCHEMA = new StructType().add("value", BinaryType)

  // Wrapper to ensure that the implicit key is set when the methods on the iterator
  // are called. We process all the values for a particular key at a time, so we
  // only have to set the implicit key when the first call to the iterator is made, and
  // we have to remove it when the iterator is closed.
  //
  // Note: if we ever start to interleave the processing of the iterators we get back
  // from handleInputRows (i.e. we don't process each iterator all at once), then this
  // iterator will need to set/unset the implicit key every time hasNext/next is called,
  // not just at the first and last calls to hasNext.
  protected def iteratorWithImplicitKeySet(
      key: Any,
      iter: Iterator[InternalRow],
      onClose: () => Unit = () => {}): Iterator[InternalRow] = {
    new NextIterator[InternalRow] {
      var hasStarted = false

      override protected def getNext(): InternalRow = {
        if (!hasStarted) {
          hasStarted = true
          ImplicitGroupingKeyTracker.setImplicitKey(key)
        }

        if (!iter.hasNext) {
          finished = true
          null
        } else {
          iter.next()
        }
      }

      override protected def close(): Unit = {
        onClose()
        ImplicitGroupingKeyTracker.removeImplicitKey()
      }
    }
  }

  protected def validateTimeMode(): Unit = {
    timeMode match {
      case ProcessingTime =>
        TransformWithStateVariableUtils.validateTimeMode(timeMode, batchTimestampMs)

      case EventTime =>
        TransformWithStateVariableUtils.validateTimeMode(timeMode, eventTimeWatermarkForEviction)

      case _ =>
    }
  }

  /** Validates that the configured state store provider is supported by TransformWithState. */
  protected def validateStateStoreProvider(isStreaming: Boolean): Unit = {
    val providerName = conf.getConf(SQLConf.STATE_STORE_PROVIDER_CLASS)
    if (isStreaming && !SUPPORTED_STATE_STORE_PROVIDERS.contains(providerName)) {
      throw StateStoreErrors.storeBackendNotSupportedForTWS(providerName)
    }
  }

  /**
   * The conf of the throwaway state stores of a batch plan: the session's, so that settings such
   * as the RocksDB memory bounds apply, with the RocksDB provider and the UnsafeRow encoding. The
   * Avro encoding needs the state schema files that only a streaming plan writes. Built on the
   * driver.
   */
  protected def batchStateStoreConf(): StateStoreConf = {
    val sqlConf = session.sessionState.conf.clone()
    sqlConf.setConfString(SQLConf.STATE_STORE_PROVIDER_CLASS.key,
      classOf[RocksDBStateStoreProvider].getName)
    sqlConf.setConf(SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT, "unsaferow")
    new StateStoreConf(sqlConf)
  }

  /**
   * Creates the throwaway state store provider of a batch partition in a new temp directory.
   * The provider is closed and the directory deleted when the task completes, also when the task
   * stops before consuming all the output. A static input of a streaming query runs this in every
   * micro-batch, so the directories would otherwise pile up until the JVM exits.
   */
  protected def createBatchStateStoreProvider(
      partitionId: Int,
      keySchema: StructType,
      valueSchema: StructType,
      storeConf: StateStoreConf,
      hadoopConf: Configuration): StateStoreProvider = {
    val tempDir = Utils.createTempDir()
    val provider = StateStoreProvider.createAndInit(
      StateStoreProviderId(
        StateStoreId(tempDir.getAbsolutePath, 0, partitionId), getStateInfo.queryRunId),
      keySchema,
      valueSchema,
      NoPrefixKeyStateEncoderSpec(keySchema),
      useColumnFamilies = true,
      storeConf = storeConf,
      hadoopConf = hadoopConf,
      useMultipleValuesPerKey = true,
      stateSchemaProvider = getStateInfo.stateSchemaMetadata)
    // Registered before the store's own listener in getStore. Listeners run in reverse order, so
    // that one releases the store first; otherwise close() waits for it until a timeout.
    Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit] { _ =>
      Utils.tryLogNonFatalError(provider.close())
      Utils.tryLogNonFatalError(Utils.deleteRecursively(tempDir))
    })
    provider
  }

  /**
   * Executes a block of code with standardized error handling for StatefulProcessor operations.
   * Rethrows SparkThrowables directly and wraps other exceptions in
   * TransformWithStateUserFunctionException with the provided function name.
   *
   * @param functionName
   *   The name of the function being executed (for error reporting)
   * @param block
   *   The code block to execute with error handling
   * @return
   *   The result of the block execution
   */
  protected def withStatefulProcessorErrorHandling[R](functionName: String)(block: => R): R = {
    try {
      block
    } catch {
      case st: Exception with SparkThrowable if st.getCondition != null =>
        throw st
      case e: Exception =>
        throw TransformWithStateUserFunctionException(e, functionName)
    }
  }
}
