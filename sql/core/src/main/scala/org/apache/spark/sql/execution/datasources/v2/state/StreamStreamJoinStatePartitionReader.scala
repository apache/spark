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
package org.apache.spark.sql.execution.datasources.v2.state

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, GenericInternalRow, Literal, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader, PartitionReaderFactory}
import org.apache.spark.sql.execution.datasources.v2.state.StateSourceOptions.JoinSideValues
import org.apache.spark.sql.execution.datasources.v2.state.utils.SchemaUtil
import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperatorStateInfo
import org.apache.spark.sql.execution.streaming.operators.stateful.join.{JoinStateManagerStoreGenerator, SnapshotOptions, SymmetricHashJoinStateManager}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.{JoinSide, LeftSide, RightSide}
import org.apache.spark.sql.execution.streaming.state.StateStoreConf
import org.apache.spark.sql.types.{BooleanType, StructType}
import org.apache.spark.util.SerializableConfiguration

/**
 * An implementation of [[PartitionReaderFactory]] for State Store data source, specifically
 * to build a [[PartitionReader]] for reading the state from stream-stream join.
 */
class StreamStreamJoinStatePartitionReaderFactory(
    storeConf: StateStoreConf,
    hadoopConf: SerializableConfiguration,
    userFacingSchema: StructType,
    stateSchema: StructType,
    joinStateFormatVersion: Option[Int] = None) extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    new StreamStreamJoinStatePartitionReader(storeConf, hadoopConf,
      partition.asInstanceOf[StateStoreInputPartition], userFacingSchema, stateSchema,
      joinStateFormatVersion)
  }
}

/**
 * An implementation of [[PartitionReader]] for State Store data source, specifically to read
 * the partition for the state from stream-stream join.
 *
 * NOTE: The state data source is strictly read-only. Any new reader added here must open the
 * state store in read-only mode. For the join reader, this means constructing the
 * [[SymmetricHashJoinStateManager]] with readOnly = true.
 */
class StreamStreamJoinStatePartitionReader(
    storeConf: StateStoreConf,
    hadoopConf: SerializableConfiguration,
    partition: StateStoreInputPartition,
    userFacingSchema: StructType,
    stateSchema: StructType,
    joinStateFormatVersion: Option[Int] = None)
  extends PartitionReader[InternalRow] with Logging {

  private val keySchema = SchemaUtil.getSchemaAsDataType(stateSchema, "key")
    .asInstanceOf[StructType]
  private val valueSchema = SchemaUtil.getSchemaAsDataType(stateSchema, "value")
    .asInstanceOf[StructType]

  private val userFacingValueSchema = SchemaUtil.getSchemaAsDataType(userFacingSchema, "value")
    .asInstanceOf[StructType]

  private val joinSide: JoinSide = partition.sourceOptions.joinSide match {
    case JoinSideValues.left => LeftSide
    case JoinSideValues.right => RightSide
    case JoinSideValues.none =>
      throw StateDataSourceErrors.internalError("Unexpected join side for stream-stream read!")
  }

  private val usesVirtualColumnFamilies = StreamStreamJoinStateHelper.usesVirtualColumnFamilies(
    hadoopConf.value,
    partition.sourceOptions.stateCheckpointLocation.toString,
    partition.sourceOptions.operatorId)

  private val startStateStoreCheckpointIds =
    SymmetricHashJoinStateManager.getStateStoreCheckpointIds(
      partition.partition,
      partition.sourceOptions.startOperatorStateUniqueIds,
      usesVirtualColumnFamilies)

  private val endStateStoreCheckpointIds =
    SymmetricHashJoinStateManager.getStateStoreCheckpointIds(
      partition.partition,
      partition.sourceOptions.endOperatorStateUniqueIds,
      usesVirtualColumnFamilies)

  private val startKeyToNumValuesStateStoreCkptId = if (joinSide == LeftSide) {
    startStateStoreCheckpointIds.left.keyToNumValues
  } else {
    startStateStoreCheckpointIds.right.keyToNumValues
  }

  private val startKeyWithIndexToValueStateStoreCkptId = if (joinSide == LeftSide) {
    startStateStoreCheckpointIds.left.keyWithIndexToValue
  } else {
    startStateStoreCheckpointIds.right.keyWithIndexToValue
  }

  private val endKeyToNumValuesStateStoreCkptId = if (joinSide == LeftSide) {
    endStateStoreCheckpointIds.left.keyToNumValues
  } else {
    endStateStoreCheckpointIds.right.keyToNumValues
  }

  private val endKeyWithIndexToValueStateStoreCkptId = if (joinSide == LeftSide) {
    endStateStoreCheckpointIds.left.keyWithIndexToValue
  } else {
    endStateStoreCheckpointIds.right.keyWithIndexToValue
  }

  private val (inputAttributes, formatVersion) = {
    val maybeMatchedColumn = valueSchema.last
    // If there is a matched column, version is higher than 1. We need to drop the matched
    // column from the value schema to get the actual fields.
    val (fields, version) = joinStateFormatVersion match {
      // Use explicit format version when available from offset log
      case Some(v) if v >= 2 =>
        (valueSchema.dropRight(1), v)
      case Some(1) =>
        (valueSchema, 1)
      // Fall back to heuristic-based detection for old checkpoints
      case _ =>
        if (maybeMatchedColumn.name == "matched" && maybeMatchedColumn.dataType == BooleanType) {
          if (usesVirtualColumnFamilies) {
            (valueSchema.dropRight(1), 3)
          } else {
            (valueSchema.dropRight(1), 2)
          }
        } else {
          (valueSchema, 1)
        }
    }

    assert(fields.toArray.sameElements(userFacingValueSchema.fields),
      "Exposed fields should be same with given user facing schema for value! " +
        s"Exposed fields: ${fields.mkString("(", ", ", ")")} / " +
        s"User facing value fields: ${userFacingValueSchema.fields.mkString("(", ", ", ")")}")

    val attrs = fields.map {
      f => AttributeReference(f.name, f.dataType, f.nullable)()
    }
    (attrs, version)
  }

  private var joinStateManager: SymmetricHashJoinStateManager = _

  private lazy val iter = {
    if (joinStateManager == null) {
      // Here we don't know the StateStoreCheckpointID, so we set it to None in both stateInfo
      // and `keyToNumValuesStateStoreCkptId` and `keyWithIndexToValueStateStoreCkptId` passed
      // into SymmetricHashJoinStateManager.
      // TODO after we persistent the StateStoreCheckpointID to the commit log, we can get it from
      // there and pass it in.
      val stateInfo = StatefulOperatorStateInfo(
        partition.sourceOptions.stateCheckpointLocation.toString,
        partition.queryId, partition.sourceOptions.operatorId,
        partition.sourceOptions.batchId + 1, -1, None)
      joinStateManager = SymmetricHashJoinStateManager(
        joinSide,
        inputAttributes,
        joinKeys = DataTypeUtils.toAttributes(keySchema),
        stateInfo = Some(stateInfo),
        storeConf = storeConf,
        hadoopConf = hadoopConf.value,
        partitionId = partition.partition,
        keyToNumValuesStateStoreCkptId = startKeyToNumValuesStateStoreCkptId,
        keyWithIndexToValueStateStoreCkptId = startKeyWithIndexToValueStateStoreCkptId,
        formatVersion,
        skippedNullValueCount = None,
        useStateStoreCoordinator = false,
        snapshotOptions =
          partition.sourceOptions.fromSnapshotOptions.map(opts => SnapshotOptions(
            snapshotVersion = opts.snapshotStartBatchId + 1,
            endVersion = partition.sourceOptions.batchId + 1,
            startKeyToNumValuesStateStoreCkptId = startKeyToNumValuesStateStoreCkptId,
            startKeyWithIndexToValueStateStoreCkptId = startKeyWithIndexToValueStateStoreCkptId,
            endKeyToNumValuesStateStoreCkptId = endKeyToNumValuesStateStoreCkptId,
            endKeyWithIndexToValueStateStoreCkptId = endKeyWithIndexToValueStateStoreCkptId)),
        joinStoreGenerator = new JoinStateManagerStoreGenerator(),
        readOnly = true,
        // Only appending a row and looking up the rows of a watermarked join key read a window
        // struct's event time with this value; the reader only iterates over the stored state.
        readWindowEnd = true
      )
    }

    // state format 2
    val valueWithMatchedExprs = inputAttributes :+ Literal(true)
    val indexOrdinalInValueWithMatchedRow = inputAttributes.size
    val valueWithMatchedRowGenerator = UnsafeProjection.create(valueWithMatchedExprs,
      inputAttributes)

    joinStateManager.iterator.map { pair =>
      if (formatVersion >= 2) {
        val row = valueWithMatchedRowGenerator(pair.value)
        row.setBoolean(indexOrdinalInValueWithMatchedRow, pair.matched)
        unifyStateRowPair(pair.key, row)
      } else { // formatVersion == 1
        unifyStateRowPair(pair.key, pair.value)
      }
    }
  }

  private var current: InternalRow = _

  override def next(): Boolean = {
    if (iter.hasNext) {
      current = iter.next()
      true
    } else {
      current = null
      false
    }
  }

  override def get(): InternalRow = current

  override def close(): Unit = {
    current = null
    if (joinStateManager != null) {
      joinStateManager.abortIfNeeded()
    }
  }

  private def unifyStateRowPair(pair: (UnsafeRow, UnsafeRow)): InternalRow = {
    val row = new GenericInternalRow(3)
    row.update(0, pair._1)
    row.update(1, pair._2)
    row.update(2, partition.partition)
    row
  }
}
