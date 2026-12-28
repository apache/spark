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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, SpecificInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateUnsafeProjection
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_SECOND
import org.apache.spark.sql.execution.streaming.operators.stateful.{StatefulOperatorsUtils, StatePartitionKeyExtractorFactory, StreamingAggregationStateManager}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.sql.types.{IntegerType, LongType, MetadataBuilder, StructField, StructType, TimestampType}

class StreamingAggregationStateManagerSuite extends StreamTest {
  // ============================ fields and method for test data ============================

  val testKeys: Seq[String] = Seq("key1", "key2")
  val testValues: Seq[String] = Seq("sum(key1)", "sum(key2)")

  val testOutputSchema: StructType = StructType(
    testKeys.map(createIntegerField) ++ testValues.map(createIntegerField))

  val testOutputAttributes: Seq[Attribute] = toAttributes(testOutputSchema)
  val testKeyAttributes: Seq[Attribute] = testOutputAttributes.filter { p =>
    testKeys.contains(p.name)
  }
  val testValuesAttributes: Seq[Attribute] = testOutputAttributes.filter { p =>
    testValues.contains(p.name)
  }
  val expectedTestValuesSchema: StructType = testValuesAttributes.toStructType

  val testRow: UnsafeRow = {
    val unsafeRowProjection = UnsafeProjection.create(testOutputSchema)
    val row = unsafeRowProjection(new SpecificInternalRow(testOutputSchema))
    (testKeys ++ testValues).zipWithIndex.foreach { case (_, index) => row.setInt(index, index) }
    row
  }

  val expectedTestKeyRow: UnsafeRow = {
    val keyProjector = GenerateUnsafeProjection.generate(testKeyAttributes, testOutputAttributes)
    keyProjector(testRow)
  }

  val expectedTestValueRowForV2: UnsafeRow = {
    val valueProjector = GenerateUnsafeProjection.generate(testValuesAttributes,
      testOutputAttributes)
    valueProjector(testRow)
  }

  private def createIntegerField(name: String): StructField = {
    StructField(name, IntegerType, nullable = false)
  }

  // ============================ StateManagerImplV1 ============================

  test("StateManager v1 - get, put, iter") {
    val stateManager = StreamingAggregationStateManager.createStateManager(testKeyAttributes,
      testOutputAttributes, 1)

    // in V1, input row is stored as value
    testGetPutIterOnStateManager(stateManager, testOutputSchema, testRow,
      expectedTestKeyRow, expectedStateValue = testRow)
  }

  // ============================ StateManagerImplV2 ============================
  test("StateManager v2 - get, put, iter") {
    val stateManager = StreamingAggregationStateManager.createStateManager(testKeyAttributes,
      testOutputAttributes, 2)

    // in V2, row for values itself (excluding keys from input row) is stored as value
    // so that stored value doesn't have key part, but state manager V2 will provide same output
    // as V1 when getting row for key
    testGetPutIterOnStateManager(stateManager, expectedTestValuesSchema, testRow,
      expectedTestKeyRow, expectedTestValueRowForV2)
  }

  private def testGetPutIterOnStateManager(
      stateManager: StreamingAggregationStateManager,
      expectedValueSchema: StructType,
      inputRow: UnsafeRow,
      expectedStateKey: UnsafeRow,
      expectedStateValue: UnsafeRow): Unit = {

    assert(stateManager.getStateValueSchema === expectedValueSchema)

    val memoryStateStore = new MemoryStateStore()
    stateManager.put(memoryStateStore, inputRow)

    assert(memoryStateStore.iterator().size === 1)
    assert(stateManager.iterator(memoryStateStore).size === memoryStateStore.iterator().size)

    val keyRow = stateManager.getKey(inputRow)
    assert(keyRow === expectedStateKey)

    // iterate state store and verify whether expected format of key and value are stored
    val pair = memoryStateStore.iterator().next()
    assert(pair.key === keyRow)
    assert(pair.value === expectedStateValue)

    // iterate with state manager and see whether original rows are returned as values
    val pairFromStateManager = stateManager.iterator(memoryStateStore).next()
    assert(pairFromStateManager.key === keyRow)
    assert(pairFromStateManager.value === inputRow)

    // following as keys and values
    assert(stateManager.keys(memoryStateStore).next() === keyRow)
    assert(stateManager.values(memoryStateStore).next() === inputRow)

    // verify the stored value once again via get
    assert(memoryStateStore.get(keyRow) === expectedStateValue)

    // state manager should return row which is same as input row regardless of format version
    assert(inputRow === stateManager.get(memoryStateStore, keyRow))
  }

  StreamingAggregationStateManager.supportedVersions.foreach { version =>
    test(s"StateManager v$version - eviction iterator removes a row only on next") {
      val watermarkMetadata = new MetadataBuilder()
        .putLong(EventTimeWatermark.delayKey, 10)
        .build()
      val schema = new StructType()
        .add(StructField("eventTime", LongType, nullable = false, metadata = watermarkMetadata))
        .add(StructField("value", IntegerType, nullable = false))
      val attributes = toAttributes(schema)
      val stateManager = StreamingAggregationStateManager.createStateManager(
        keyExpressions = Seq(attributes.head),
        inputRowAttributes = attributes,
        stateFormatVersion = version)
      val store = new MemoryStateStore()
      val inputRow = UnsafeProjection.create(schema)(InternalRow(1000L, 1))
      val key = stateManager.getKey(inputRow).copy()
      stateManager.put(store, inputRow)

      val evictionIterator = stateManager.evictionIterator(store, Some(1L), readWindowEnd = true)
      assert(evictionIterator.numRowsReadDuringEvictionSoFar === 0)
      assert(evictionIterator.numRowsRemovedSoFar === 0)

      assert(evictionIterator.hasNext)
      assert(evictionIterator.hasNext)
      assert(evictionIterator.numRowsReadDuringEvictionSoFar === 1)
      assert(evictionIterator.numRowsRemovedSoFar === 0)
      assert(store.get(key) !== null)

      assert(evictionIterator.next().value === inputRow)
      assert(evictionIterator.numRowsRemovedSoFar === 1)
      assert(store.get(key) === null)
      assert(!evictionIterator.hasNext)
    }
  }

  StreamingAggregationStateManager.supportedVersions.foreach { version =>
    test(s"SPARK-63077: StateManager v$version - eviction reads the window end it is given") {
      val watermarkMetadata = new MetadataBuilder()
        .putLong(EventTimeWatermark.delayKey, 10)
        .build()
      // The end comes first, so the old read takes the start as the event time.
      val window = StructType(Seq(
        StructField("end", TimestampType), StructField("start", TimestampType)))
      val schema = new StructType()
        .add(StructField("w", window, nullable = false, metadata = watermarkMetadata))
        .add(StructField("value", IntegerType, nullable = false))
      val attributes = toAttributes(schema)
      Seq(true, false).foreach { readWindowEnd =>
        val stateManager = StreamingAggregationStateManager.createStateManager(
          keyExpressions = Seq(attributes.head),
          inputRowAttributes = attributes,
          stateFormatVersion = version)
        val store = new MemoryStateStore()
        // Window [0, 100) seconds, against an eviction watermark at 50 seconds.
        stateManager.put(store, UnsafeProjection.create(schema)(
          InternalRow(InternalRow(100 * MICROS_PER_SECOND, 0L), 1)))
        // The conf has the other value: eviction uses the value it is given, which the operator
        // reads when the plan is built.
        withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> (!readWindowEnd).toString) {
          val evicted = stateManager.evictionIterator(store, Some(50000L), readWindowEnd).size
          // Only the start is older than the watermark.
          assert(evicted === (if (readWindowEnd) 0 else 1))
        }
      }
    }
  }

  // ============================ Partition Key Extraction Tests ============================

  Seq(1, 2).foreach { version =>
    test(s"Partition key extraction - StateManager v$version") {
      val stateManager = StreamingAggregationStateManager.createStateManager(testKeyAttributes,
        testOutputAttributes, stateFormatVersion = version)

      val keySchema = testKeyAttributes.toStructType

      // Create extractor for aggregation operation
      val extractor = StatePartitionKeyExtractorFactory.create(
        StatefulOperatorsUtils.STATE_STORE_SAVE_EXEC_OP_NAME,
        keySchema
      )
      assert(extractor.partitionKeySchema === keySchema,
        "Partition key schema should match the aggregation key schema")

      // Write input aggregation row via state manager
      val memoryStateStore = new MemoryStateStore()
      stateManager.put(memoryStateStore, testRow)
      assert(stateManager.getKey(testRow) === expectedTestKeyRow)

      // Verify the state key and partition key by reading via store
      val pair = memoryStateStore.iterator().next()
      assert(pair.key === expectedTestKeyRow)
      assert(extractor.partitionKey(pair.key) === pair.key,
        "Partition key should be the same as the state key")
    }
  }
}
