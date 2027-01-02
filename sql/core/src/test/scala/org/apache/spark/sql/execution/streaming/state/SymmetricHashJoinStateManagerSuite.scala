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
import java.sql.Timestamp
import java.util.UUID

import org.apache.hadoop.conf.Configuration
import org.rocksdb.{ReadOptions, RocksDB => NativeRocksDB, RocksIterator}
import org.scalatest.BeforeAndAfter
import org.scalatest.PrivateMethodTester

import org.apache.spark.{SparkRuntimeException, SparkThrowable, TaskContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, BoundReference, Expression, GenericInternalRow, JoinedRow, LessThanOrEqual, Literal, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GeneratePredicate
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperatorStateInfo
import org.apache.spark.sql.execution.streaming.operators.stateful.join.{JoinStateManagerStoreGenerator, SupportsEvictByCondition, SupportsEvictByTimestamp, SupportsIndexedKeys, SymmetricHashJoinStateManager}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.LeftSide
import org.apache.spark.sql.execution.streaming.operators.stateful.join.SymmetricHashJoinStateManager.KeyToValuePair
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

abstract class SymmetricHashJoinStateManagerBaseSuite extends StreamTest with BeforeAndAfter {
  before {
    SparkSession.setActiveSession(spark) // set this before force initializing 'joinExec'
    spark.streams.stateStoreCoordinator // initialize the lazy coordinator
  }

  protected def inputValueAttributes: Seq[AttributeReference]
  protected def inputValueAttributesWithWatermark: AttributeReference
  protected def joinKeyExpressions: Seq[Expression]

  private def inputValueGen = UnsafeProjection.create(inputValueAttributes.map(_.dataType).toArray)
  private def joinKeyGen = UnsafeProjection.create(joinKeyExpressions.map(_.dataType).toArray)

  protected def toInputValue(key: Int, value: Int): UnsafeRow = {
    inputValueGen.apply(new GenericInternalRow(Array[Any](key, value)))
  }

  protected def toJoinKeyRow(key: Int): UnsafeRow = {
    joinKeyGen.apply(new GenericInternalRow(Array[Any](false, key, 10.0)))
  }

  protected def toValueInt(inputValueRow: UnsafeRow): Int = inputValueRow.getInt(1)

  protected def append(key: Int, value: Int)
                      (implicit manager: SymmetricHashJoinStateManager): Unit = {
    // we only put matched = false for simplicity - StreamingJoinSuite will test the functionality
    manager.append(toJoinKeyRow(key), toInputValue(key, value), matched = false)
  }

  protected def appendAndTest(key: Int, values: Int*)
                             (implicit manager: SymmetricHashJoinStateManager): Unit = {
    values.foreach { value => append(key, value)}
    require(get(key) === values)
  }

  protected def getNumValues(key: Int)
                            (implicit manager: SymmetricHashJoinStateManager): Int = {
    manager.get(toJoinKeyRow(key)).size
  }

  protected def get(key: Int)(implicit manager: SymmetricHashJoinStateManager): Seq[Int] = {
    manager.get(toJoinKeyRow(key)).map(toValueInt).toSeq.sorted
  }

  /** Remove keys (and corresponding values) where `time <= threshold` */
  protected def removeByKey(threshold: Long)
                           (implicit manager: SymmetricHashJoinStateManager): Long = {
    manager match {
      case evictByTimestamp: SupportsEvictByTimestamp =>
        evictByTimestamp.evictByTimestamp(threshold)

      case evictByCondition: SupportsEvictByCondition =>
        val expr =
          LessThanOrEqual(
            BoundReference(
              1,
              inputValueAttributesWithWatermark.dataType,
              inputValueAttributesWithWatermark.nullable),
            Literal(threshold))
        evictByCondition.evictByKeyCondition(GeneratePredicate.generate(expr).eval _)
    }
  }

  /** Remove keys (and corresponding values) where `time <= threshold` */
  protected def removeAndReturnByKey(threshold: Long)(
      implicit manager: SymmetricHashJoinStateManager): Iterator[KeyToValuePair] = {
    manager match {
      case evictByTimestamp: SupportsEvictByTimestamp =>
        evictByTimestamp.evictAndReturnByTimestamp(threshold)

      case evictByCondition: SupportsEvictByCondition =>
        val expr =
          LessThanOrEqual(
            BoundReference(
              1,
              inputValueAttributesWithWatermark.dataType,
              inputValueAttributesWithWatermark.nullable),
            Literal(threshold))
        evictByCondition.evictAndReturnByKeyCondition(GeneratePredicate.generate(expr).eval _)
    }
  }

  /** Remove values where `time <= threshold` */
  protected def removeByValue(watermark: Long)
                             (implicit manager: SymmetricHashJoinStateManager): Long = {
    manager match {
      case evictByTimestamp: SupportsEvictByTimestamp =>
        evictByTimestamp.evictByTimestamp(watermark)

      case evictByCondition: SupportsEvictByCondition =>
        val expr = LessThanOrEqual(inputValueAttributesWithWatermark, Literal(watermark))
        evictByCondition.evictByValueCondition(
          GeneratePredicate.generate(expr, inputValueAttributes).eval _)
    }
  }

  /** Remove values where `time <= threshold` */
  protected def removeAndReturnByValue(watermark: Long)(
      implicit manager: SymmetricHashJoinStateManager): Iterator[KeyToValuePair] = {
    manager match {
      case evictByTimestamp: SupportsEvictByTimestamp =>
        evictByTimestamp.evictAndReturnByTimestamp(watermark)

      case evictByCondition: SupportsEvictByCondition =>
        val expr = LessThanOrEqual(inputValueAttributesWithWatermark, Literal(watermark))
        evictByCondition.evictAndReturnByValueCondition(
          GeneratePredicate.generate(expr, inputValueAttributes).eval _)
    }
  }

  protected def assertNumRows(stateFormatVersion: Int, target: Long)(
    implicit manager: SymmetricHashJoinStateManager): Unit = {
    // This suite originally uses HDFSBackStateStoreProvider, which provides instantaneous metrics
    // for numRows.
    // But for version 3 with virtual column families, RocksDBStateStoreProvider updates metrics
    // asynchronously. This means the number of keys obtained from the metrics are very likely
    // to be outdated right after a put/remove.
    if (stateFormatVersion <= 2) {
      assert(manager.metrics.numKeys == target)
    }
  }

  protected def withJoinStateManager(
      inputValueAttribs: Seq[Attribute],
      joinKeyExprs: Seq[Expression],
      stateFormatVersion: Int,
      skipNullsForStreamStreamJoins: Boolean = false,
      metric: Option[SQLMetric] = None,
      joinKeyOrdinalForWatermark: Option[Int] = None,
      readWindowEnd: Boolean = true)
    (f: SymmetricHashJoinStateManager => Unit): Unit = {
    // HDFS store providers do not support virtual column families
    val storeProvider = if (stateFormatVersion >= 3) {
      classOf[RocksDBStateStoreProvider].getName
    } else {
      classOf[HDFSBackedStateStoreProvider].getName
    }
    withTempDir { file =>
      withSQLConf(
        SQLConf.STATE_STORE_SKIP_NULLS_FOR_STREAM_STREAM_JOINS.key ->
          skipNullsForStreamStreamJoins.toString,
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> storeProvider
      ) {
        val storeConf = new StateStoreConf(spark.sessionState.conf)
        val stateInfo = StatefulOperatorStateInfo(
          file.getAbsolutePath, UUID.randomUUID, 0, 0, 5, None)
        val manager = SymmetricHashJoinStateManager(
          LeftSide, inputValueAttribs, joinKeyExprs, Some(stateInfo), storeConf, new Configuration,
          partitionId = 0, None, None, stateFormatVersion, metric,
          joinStoreGenerator = new JoinStateManagerStoreGenerator(),
          joinKeyOrdinalForWatermark = joinKeyOrdinalForWatermark,
          readWindowEnd = readWindowEnd)
        try {
          f(manager)
        } finally {
          manager.abortIfNeeded()
        }
      }
    }
    StateStore.stop()
  }

  protected def withJoinStateManagerWithCheckpointDir(
      inputValueAttribs: Seq[Attribute],
      joinKeyExprs: Seq[Expression],
      stateFormatVersion: Int,
      checkpointDir: File,
      storeVersion: Int,
      changelogCheckpoint: Boolean,
      skipNullsForStreamStreamJoins: Boolean = false,
      metric: Option[SQLMetric] = None)
    (f: SymmetricHashJoinStateManager => Unit): Unit = {
    // HDFS store providers do not support virtual column families
    val storeProvider = if (stateFormatVersion >= 3) {
      classOf[RocksDBStateStoreProvider].getName
    } else {
      classOf[HDFSBackedStateStoreProvider].getName
    }
    withSQLConf(
      SQLConf.STATE_STORE_SKIP_NULLS_FOR_STREAM_STREAM_JOINS.key ->
        skipNullsForStreamStreamJoins.toString,
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> storeProvider,
      "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled" ->
        changelogCheckpoint.toString
    ) {
      val storeConf = new StateStoreConf(spark.sessionState.conf)
      val stateInfo = StatefulOperatorStateInfo(
        checkpointDir.getAbsolutePath, UUID.randomUUID, 0, storeVersion, 5, None)
      val manager = SymmetricHashJoinStateManager(
        LeftSide, inputValueAttribs, joinKeyExprs, Some(stateInfo), storeConf, new Configuration,
        partitionId = 0, None, None, stateFormatVersion, metric,
        joinStoreGenerator = new JoinStateManagerStoreGenerator(),
        readWindowEnd = true)
      try {
        f(manager)
      } finally {
        manager.abortIfNeeded()
      }
    }
    StateStore.stop()
  }
}

class SymmetricHashJoinStateManagerSuite extends SymmetricHashJoinStateManagerBaseSuite {
  private val watermarkMetadata = new MetadataBuilder()
    .putLong(EventTimeWatermark.delayKey, 10).build()
  private val inputValueSchema = new StructType()
    .add(StructField("key", IntegerType))
    .add(StructField("time", IntegerType, metadata = watermarkMetadata))

  override protected val inputValueAttributes = toAttributes(inputValueSchema)
  override protected val inputValueAttributesWithWatermark = inputValueAttributes(1)
  override protected val joinKeyExpressions = Seq[Expression](
    Literal(false), inputValueAttributes(0), Literal(10.0))

  // V4 is excluded because it does not use indexed values (SupportsIndexedKeys) and therefore
  // cannot have the null-hole problem that these tests exercise via updateNumValuesTestOnly.
  // V4 is covered by EventTimeInKeySuite and EventTimeInValueSuite for standard operations.
  private val versionsInTest = Seq(1, 2, 3)

  versionsInTest.foreach { version =>
    test(s"StreamingJoinStateManager V${version} - all operations with nulls") {
      testAllOperationsWithNulls(version)
    }
  }

  versionsInTest.foreach { version =>
    test(s"StreamingJoinStateManager V${version} - all operations with nulls in middle") {
      testAllOperationsWithNullsInMiddle(version)
    }
  }

  versionsInTest.foreach { version =>
    test(s"SPARK-35689: StreamingJoinStateManager V${version} - " +
        "printable key of keyWithIndexToValue") {

      val keyExprs = Seq[Expression](
        Literal(false),
        Literal(10.0),
        Literal("string"),
        Literal(Timestamp.valueOf("2021-6-8 10:25:50")))
      val keyGen = UnsafeProjection.create(keyExprs.map(_.dataType).toArray)

      withJoinStateManager(inputValueAttributes, keyExprs, version) { manager =>
        assert(manager.isInstanceOf[SupportsIndexedKeys])

        val currentKey = keyGen.apply(new GenericInternalRow(Array[Any](
          false, 10.0, UTF8String.fromString("string"),
          Timestamp.valueOf("2021-6-8 10:25:50").getTime)))

        val projectedRow = manager.asInstanceOf[SupportsIndexedKeys]
          .getInternalRowOfKeyWithIndex(currentKey)
        assert(s"$projectedRow" == "[false,10.0,string,1623173150000]")
      }
    }
  }

  /* Test removeByValue with nulls simulated by updating numValues on the state manager */
  private def testAllOperationsWithNulls(stateFormatVersion: Int): Unit = {
    withJoinStateManager(inputValueAttributes, joinKeyExpressions, stateFormatVersion) { manager =>
      implicit val mgr = manager

      appendAndTest(40, 100, 200, 300)
      appendAndTest(50, 125)
      appendAndTest(60, 275)              // prepare for testing removeByValue
      assertNumRows(stateFormatVersion, 5)

      updateNumValues(40, 5)   // update total values to 5 to create 2 nulls
      removeByValue(125)
      assert(get(40) === Seq(200, 300))
      assert(get(50) === Seq.empty)
      assert(get(60) === Seq(275))        // should remove only some values, not all and nulls
      assertNumRows(stateFormatVersion, 3)

      append(40, 50)
      assert(get(40) === Seq(50, 200, 300))
      assertNumRows(stateFormatVersion, 4)
      updateNumValues(40, 4)   // update total values to 4 to create 1 null

      removeByValue(200)
      assert(get(40) === Seq(300))
      assert(get(60) === Seq(275))        // should remove only some values, not all and nulls
      assertNumRows(stateFormatVersion, 2)
      updateNumValues(40, 2)   // update total values to simulate nulls
      updateNumValues(60, 4)

      removeByValue(300)
      assert(get(40) === Seq.empty)
      assert(get(60) === Seq.empty)       // should remove all values now including nulls
      assertNumRows(stateFormatVersion, 0)
    }
  }

  /* Test removeByValue with nulls in middle simulated by updating numValues on the state manager */
  private def testAllOperationsWithNullsInMiddle(stateFormatVersion: Int): Unit = {
    // Test with skipNullsForStreamStreamJoins set to false which would throw
    // STREAM_STREAM_JOIN_INCONSISTENT_STATE.NULL_VALUE while iterating
    withJoinStateManager(inputValueAttributes, joinKeyExpressions, stateFormatVersion) { manager =>
      implicit val mgr = manager

      val ex = intercept[Exception] {
        appendAndTest(40, 50, 200, 300)
        assertNumRows(stateFormatVersion, 3)
        updateNumValues(40, 4) // create a null at the end
        append(40, 400)
        updateNumValues(40, 7) // create nulls in between and end
        removeByValue(50)
      }
      assert(ex.isInstanceOf[SparkRuntimeException])
      assert(ex.asInstanceOf[SparkThrowable].getCondition ==
        "STREAM_STREAM_JOIN_INCONSISTENT_STATE.NULL_VALUE")
    }

    // Test with skipNullsForStreamStreamJoins set to true which would skip nulls
    // and continue iterating as part of removeByValue as well as get
    val metric = new SQLMetric("sum")
    withJoinStateManager(inputValueAttributes, joinKeyExpressions, stateFormatVersion, true,
        Some(metric)) { manager =>
      implicit val mgr = manager

      appendAndTest(40, 50, 200, 300)
      assertNumRows(stateFormatVersion, 3)
      updateNumValues(40, 4) // create a null at the end
      assert(getNumValues(40) === 3)
      assert(metric.value == 1)

      append(40, 400)
      assert(getNumValues(40) === 4)
      assert(metric.value == 2)

      updateNumValues(40, 7) // create nulls in between and end
      assert(getNumValues(40) === 4)
      assert(metric.value == 5)

      removeByValue(50)

      assert(getNumValues(40) === 3)       // we should now get (400, 200, 300) with nulls skipped

      removeByValue(300)
      assert(getNumValues(40) === 1)         // only 400 should remain
      assert(get(40) === Seq(400))
      removeByValue(400)
      assert(get(40) === Seq.empty)
      assertNumRows(stateFormatVersion, 0)   // ensure all elements removed
    }
  }

  protected def updateNumValues(key: Int, numValues: Long)
                               (implicit manager: SymmetricHashJoinStateManager): Unit = {
    assert(manager.isInstanceOf[SupportsIndexedKeys])
    manager.asInstanceOf[SupportsIndexedKeys].updateNumValuesTestOnly(toJoinKeyRow(key), numValues)
  }
}

class SymmetricHashJoinStateManagerEventTimeInKeySuite
  extends SymmetricHashJoinStateManagerBaseSuite {

  test("SPARK-62479: V4 keeps a join key with a null window end") {
    val window = StructType(Seq(
      StructField("end", TimestampType), StructField("start", TimestampType)))
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 15).build()
    val attributes = toAttributes(StructType(Seq(
      StructField("w", window, metadata = metadata), StructField("value", IntegerType))))
    val windowRow = new GenericInternalRow(Array[Any](null, 100001000000L))
    val key = UnsafeProjection.create(Array[DataType](window))
      .apply(new GenericInternalRow(Array[Any](windowRow)))
    val value = UnsafeProjection.create(attributes.map(_.dataType).toArray)
      .apply(new GenericInternalRow(Array[Any](windowRow, 1)))

    withJoinStateManager(attributes, Seq[Expression](attributes.head), 4,
        joinKeyOrdinalForWatermark = Some(0), readWindowEnd = true) { manager =>
      manager.append(key, value, matched = false)
      val indexed = manager.asInstanceOf[SupportsEvictByTimestamp]
      assert(indexed.evictByTimestamp(0L) === 0L)
      assert(manager.get(key).size === 1)
    }
  }

  test("SPARK-62479: V4 wide join key preserves the legacy read with the kill switch off") {
    val window = StructType(Seq(
      StructField("start", TimestampType), StructField("end", TimestampType)) ++
      (2 until 65).map(i => StructField(s"padding$i", TimestampType)))
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 15).build()
    val attributes = toAttributes(StructType(Seq(
      StructField("w", window, metadata = metadata), StructField("value", IntegerType))))
    val windowRow = new GenericInternalRow(
      Array[Any](100001000000L, 100011000000L) ++ Array.fill[Any](63)(0L))
    val key = UnsafeProjection.create(Array[DataType](window))
      .apply(new GenericInternalRow(Array[Any](windowRow)))
    val value = UnsafeProjection.create(attributes.map(_.dataType).toArray)
      .apply(new GenericInternalRow(Array[Any](windowRow, 1)))

    Seq(true, false).foreach { readWindowEnd =>
      // The conf has the other value: the manager uses the value it is given, which the operator
      // reads when the plan is built.
      withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> (!readWindowEnd).toString) {
        withJoinStateManager(attributes, Seq[Expression](attributes.head), 4,
            joinKeyOrdinalForWatermark = Some(0), readWindowEnd = readWindowEnd) { manager =>
          manager.append(key, value, matched = false)
          val indexed = manager.asInstanceOf[SupportsEvictByTimestamp]
          val expected = if (readWindowEnd) 0L else 1L
          assert(indexed.evictByTimestamp(100005000000L) === expected)
          if (readWindowEnd) {
            assert(indexed.evictByTimestamp(100011000000L) === 1L)
          }
        }
      }
    }
  }

  private val versionsInTest = SymmetricHashJoinStateManager.supportedVersions

  private val watermarkMetadata = new MetadataBuilder()
    .putLong(EventTimeWatermark.delayKey, 10).build()
  private val inputValueSchema = new StructType()
    .add(StructField("time", IntegerType, metadata = watermarkMetadata))
    .add(StructField("value", IntegerType))

  override protected val inputValueAttributes: Seq[AttributeReference] =
    toAttributes(inputValueSchema)
  override protected val inputValueAttributesWithWatermark: AttributeReference =
    inputValueAttributes(0)
  override protected val joinKeyExpressions: Seq[Expression] = Seq[Expression](
    Literal(false),
    inputValueAttributesWithWatermark,
    Literal(10.0))

  versionsInTest.foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - all operations") {
      testAllOperations(ver)
    }
  }

  versionsInTest.foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - all operations, with commit and load in between") {
      testAllOperationsWithCommitAndLoad(ver, changelogCheckpoint = false)
      testAllOperationsWithCommitAndLoad(ver, changelogCheckpoint = true)
    }
  }

  private def testAllOperations(stateFormatVersion: Int): Unit = {
    withJoinStateManager(
      inputValueAttributes,
      joinKeyExpressions,
      stateFormatVersion = stateFormatVersion) { manager =>
      implicit val mgr = manager

      assert(get(20) === Seq.empty)     // initially empty
      append(20, 2)
      assert(get(20) === Seq(2))        // should first value correctly
      assertNumRows(stateFormatVersion, 1)

      append(20, 3)
      assert(get(20) === Seq(2, 3))     // should append new values
      append(20, 3)
      assert(get(20) === Seq(2, 3, 3))  // should append another copy if same value added again
      assertNumRows(stateFormatVersion, 3)

      assert(get(30) === Seq.empty)
      append(30, 1)
      assert(get(30) === Seq(1))
      assert(get(20) === Seq(2, 3, 3))  // add another key-value should not affect existing ones
      assertNumRows(stateFormatVersion, 4)

      assert(removeByKey(25) === 3)
      assert(get(20) === Seq.empty)
      assert(get(30) === Seq(1))        // should remove 20, not 30
      assertNumRows(stateFormatVersion, 1)

      assert(removeByKey(30) === 1)
      assert(get(30) === Seq.empty)     // should remove 30
      assertNumRows(stateFormatVersion, 0)
    }
  }

  private def testAllOperationsWithCommitAndLoad(
      stateFormatVersion: Int,
      changelogCheckpoint: Boolean): Unit = {
    withTempDir { checkpointDir =>
      withJoinStateManagerWithCheckpointDir(
        inputValueAttributes,
        joinKeyExpressions,
        stateFormatVersion = stateFormatVersion,
        checkpointDir,
        storeVersion = 0,
        changelogCheckpoint = changelogCheckpoint) { manager =>

        implicit val mgr = manager

        assert(get(20) === Seq.empty)     // initially empty
        append(20, 2)
        assert(get(20) === Seq(2))        // should first value correctly

        append(20, 3)
        assert(get(20) === Seq(2, 3))     // should append new values
        append(20, 3)
        assert(get(20) === Seq(2, 3, 3))  // should append another copy if same value added again

        mgr.commit()
      }

      withJoinStateManagerWithCheckpointDir(
        inputValueAttributes,
        joinKeyExpressions,
        stateFormatVersion = stateFormatVersion,
        checkpointDir,
        storeVersion = 1,
        changelogCheckpoint = changelogCheckpoint) { manager =>

        implicit val mgr = manager

        assert(get(30) === Seq.empty)
        append(30, 1)
        assert(get(30) === Seq(1))
        assert(get(20) === Seq(2, 3, 3))  // add another key-value should not affect existing ones

        assert(removeByKey(25) === 3)
        assert(get(20) === Seq.empty)
        assert(get(30) === Seq(1))        // should remove 20, not 30

        mgr.commit()
      }

      withJoinStateManagerWithCheckpointDir(
        inputValueAttributes,
        joinKeyExpressions,
        stateFormatVersion = stateFormatVersion,
        checkpointDir,
        storeVersion = 2,
        changelogCheckpoint = changelogCheckpoint) { manager =>

        implicit val mgr = manager

        assert(removeByKey(30) === 1)
        assert(get(30) === Seq.empty)     // should remove 30

        mgr.commit()
      }
    }
  }

  versionsInTest.foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - evictAndReturnByKey returns correct rows") {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver) { manager =>
        implicit val mgr = manager

        append(20, 2)
        append(20, 3)
        append(30, 1)

        val evicted = removeAndReturnByKey(25)
        val evictedPairs = evicted.map(p => (toValueInt(p.value), p.matched)).toSeq
        assert(evictedPairs.map(_._1).sorted === Seq(2, 3))
        assert(evictedPairs.forall(!_._2))

        assert(get(20) === Seq.empty)
        assert(get(30) === Seq(1))
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - matched flag update + eviction roundtrip") {
      withTempDir { checkpointDir =>
        withJoinStateManagerWithCheckpointDir(
          inputValueAttributes, joinKeyExpressions, ver,
          checkpointDir, storeVersion = 0, changelogCheckpoint = false) { manager =>
          implicit val mgr = manager

          append(20, 2)
          append(20, 3)
          append(30, 1)

          val dummyRow = new GenericInternalRow(0)
          val matched = manager.getJoinedRows(
            toJoinKeyRow(20),
            row => new JoinedRow(row, dummyRow),
            jr => jr.getInt(1) == 2
          ).toSeq
          // Here we ensure consumption of the iterator provided by getJoinedRows.
          assert(matched.size == 1)

          mgr.commit()
        }

        withJoinStateManagerWithCheckpointDir(
          inputValueAttributes, joinKeyExpressions, ver,
          checkpointDir, storeVersion = 1, changelogCheckpoint = false) { manager =>
          implicit val mgr = manager

          val evicted = removeAndReturnByKey(25)
          val evictedPairs = evicted.map(p => (toValueInt(p.value), p.matched)).toSeq
          val matchedByValue = evictedPairs.toMap
          assert(matchedByValue(2) === true)
          assert(matchedByValue(3) === false)

          mgr.commit()
        }
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - getJoinedRowsAndRemoveMatched partial") {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver) { manager =>
        implicit val mgr = manager

        append(20, 2)
        append(20, 3)
        append(20, 4)
        append(30, 10)

        val dummyRow = new GenericInternalRow(0)
        val matched = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(20),
          row => new JoinedRow(row, dummyRow),
          jr => jr.getInt(1) < 4
        ).map(_.getInt(1)).toSeq
        assert(matched.sorted === Seq(2, 3))

        // Matched rows should be removed, unmatched should remain
        assert(get(20) === Seq(4))

        // Other keys should be unaffected
        assert(get(30) === Seq(10))

        // Calling again with same predicate should return nothing (already removed)
        val matchedAgain = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(20),
          row => new JoinedRow(row, dummyRow),
          jr => jr.getInt(1) < 4
        ).toSeq
        assert(matchedAgain.isEmpty)

        // Non-existent key should return empty
        val noMatch = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(99),
          row => new JoinedRow(row, dummyRow),
          _ => true
        ).toSeq
        assert(noMatch.isEmpty)
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - getJoinedRowsAndRemoveMatched all matched") {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver) { manager =>
        implicit val mgr = manager

        append(20, 2)
        append(20, 3)

        val dummyRow = new GenericInternalRow(0)
        val matched = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(20),
          row => new JoinedRow(row, dummyRow),
          _ => true
        ).map(_.getInt(1)).toSeq
        assert(matched.sorted === Seq(2, 3))

        // All matched, key should be fully removed
        assert(get(20) === Seq.empty)
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - " +
        "getJoinedRowsAndRemoveMatched evicts already-matched rows") {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver) { manager =>
        implicit val mgr = manager

        append(20, 2)
        append(20, 3)
        append(20, 4)

        val dummyRow = new GenericInternalRow(0)
        // First, mark values 2 and 3 as matched via getJoinedRows
        val firstPass = manager.getJoinedRows(
          toJoinKeyRow(20),
          row => new JoinedRow(row, dummyRow),
          jr => jr.getInt(1) < 4
        ).toSeq
        assert(firstPass.size == 2)

        // getJoinedRowsAndRemoveMatched proactively evicts already-matched rows
        // and removes+returns unmatched rows that satisfy the predicate.
        // Value 4 (unmatched) matches the predicate, so it is removed and returned.
        // Values 2 and 3 (already matched) are proactively evicted.
        val matched = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(20),
          row => new JoinedRow(row, dummyRow),
          _ => true
        ).map(_.getInt(1)).toSeq
        assert(matched === Seq(4))

        // All rows should be removed: 2 and 3 were proactively evicted, 4 was matched
        assert(get(20) === Seq.empty)
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - skipUpdatingMatchedFlag skips matched flag update") {
      withTempDir { checkpointDir =>
        withJoinStateManagerWithCheckpointDir(
          inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver,
          checkpointDir, storeVersion = 0, changelogCheckpoint = false) { manager =>
          implicit val mgr = manager

          append(20, 2)
          append(20, 3)
          append(30, 1)

          val dummyRow = new GenericInternalRow(0)
          val matched = manager.getJoinedRows(
            toJoinKeyRow(20),
            row => new JoinedRow(row, dummyRow),
            jr => jr.getInt(1) == 2,
            skipUpdatingMatchedFlag = true
          ).toSeq
          assert(matched.size == 1)

          mgr.commit()
        }

        withJoinStateManagerWithCheckpointDir(
          inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver,
          checkpointDir, storeVersion = 1, changelogCheckpoint = false) { manager =>
          implicit val mgr = manager

          val evicted = removeAndReturnByKey(25)
          val evictedPairs = evicted.map(p => (toValueInt(p.value), p.matched)).toSeq
          val matchedByValue = evictedPairs.toMap
          // Without skipUpdatingMatchedFlag = true, the value would be true.
          assert(matchedByValue(2) === false)
          assert(matchedByValue(3) === false)

          mgr.commit()
        }
      }
    }
  }

}

class SymmetricHashJoinStateManagerEventTimeInValueSuite
  extends SymmetricHashJoinStateManagerBaseSuite with PrivateMethodTester {

  test("SPARK-62479: V4 keeps a value with a null window end") {
    val window = StructType(Seq(
      StructField("end", TimestampType), StructField("start", TimestampType)))
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 15).build()
    val attributes = toAttributes(StructType(Seq(
      StructField("key", IntegerType), StructField("w", window, metadata = metadata))))
    val key = UnsafeProjection.create(Array[DataType](IntegerType))
      .apply(new GenericInternalRow(Array[Any](1)))
    val value = UnsafeProjection.create(attributes.map(_.dataType).toArray)
      .apply(new GenericInternalRow(Array[Any](1,
        new GenericInternalRow(Array[Any](null, 100001000000L)))))

    withJoinStateManager(attributes, Seq[Expression](attributes.head), 4,
        readWindowEnd = true) { manager =>
      manager.append(key, value, matched = false)
      val indexed = manager.asInstanceOf[SupportsEvictByTimestamp]
      assert(indexed.evictByTimestamp(0L) === 0L)
      assert(manager.get(key).size === 1)
    }
  }

  test("SPARK-62479: V4 value index follows the window end kill switch") {
    val window = StructType(Seq(
      StructField("end", TimestampType), StructField("start", TimestampType)))
    val metadata = new MetadataBuilder().putLong(EventTimeWatermark.delayKey, 15).build()
    val attributes = toAttributes(StructType(Seq(
      StructField("key", IntegerType), StructField("w", window, metadata = metadata))))
    val key = UnsafeProjection.create(Array[DataType](IntegerType))
      .apply(new GenericInternalRow(Array[Any](1)))
    val value = UnsafeProjection.create(attributes.map(_.dataType).toArray)
      .apply(new GenericInternalRow(Array[Any](1,
        new GenericInternalRow(Array[Any](100011000000L, 100001000000L)))))

    Seq(true, false).foreach { readWindowEnd =>
      // The conf has the other value: the manager uses the value it is given, which the operator
      // reads when the plan is built.
      withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> (!readWindowEnd).toString) {
        withJoinStateManager(attributes, Seq[Expression](attributes.head), 4,
            readWindowEnd = readWindowEnd) { manager =>
          manager.append(key, value, matched = false)
          val indexed = manager.asInstanceOf[SupportsEvictByTimestamp]
          val expected = if (readWindowEnd) 0L else 1L
          assert(indexed.evictByTimestamp(100005000000L) === expected)
          if (readWindowEnd) {
            assert(indexed.evictByTimestamp(100011000000L) === 1L)
          }
        }
      }
    }
  }

  private val versionsInTest = SymmetricHashJoinStateManager.supportedVersions

  private val watermarkMetadata = new MetadataBuilder()
    .putLong(EventTimeWatermark.delayKey, 10).build()
  private val inputValueSchema = new StructType()
    .add(StructField("key", IntegerType))
    .add(StructField("time", IntegerType, metadata = watermarkMetadata))

  protected override val inputValueAttributes = toAttributes(inputValueSchema)
  protected override val inputValueAttributesWithWatermark = inputValueAttributes(1)
  protected override val joinKeyExpressions = Seq[Expression](
    Literal(false), inputValueAttributes(0), Literal(10.0))

  versionsInTest.foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - all operations") {
      testAllOperations(ver)
    }
  }

  versionsInTest.foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - all operations, with commit and load in between") {
      testAllOperationsWithCommitAndLoad(ver, changelogCheckpoint = false)
      testAllOperationsWithCommitAndLoad(ver, changelogCheckpoint = true)
    }
  }

  private def testAllOperations(stateFormatVersion: Int): Unit = {
    withJoinStateManager(
      inputValueAttributes,
      joinKeyExpressions,
      stateFormatVersion = stateFormatVersion) { manager =>
      implicit val mgr = manager

      appendAndTest(40, 100, 200, 300)
      appendAndTest(50, 125)
      appendAndTest(60, 275)              // prepare for testing removeByValue
      assertNumRows(stateFormatVersion, 5)

      assert(removeByValue(125) === 2)
      assert(get(40) === Seq(200, 300))
      assert(get(50) === Seq.empty)
      assert(get(60) === Seq(275))        // should remove only some values, not all
      assertNumRows(stateFormatVersion, 3)

      append(40, 50)
      assert(get(40) === Seq(50, 200, 300))
      assertNumRows(stateFormatVersion, 4)

      assert(removeByValue(200) === 2)
      assert(get(40) === Seq(300))
      assert(get(60) === Seq(275))        // should remove only some values, not all
      assertNumRows(stateFormatVersion, 2)

      assert(removeByValue(300) === 2)
      assert(get(40) === Seq.empty)
      assert(get(60) === Seq.empty)       // should remove all values now
      assertNumRows(stateFormatVersion, 0)
    }
  }

  private def testAllOperationsWithCommitAndLoad(
      stateFormatVersion: Int,
      changelogCheckpoint: Boolean): Unit = {
    withTempDir { checkpointDir =>
      withJoinStateManagerWithCheckpointDir(
        inputValueAttributes,
        joinKeyExpressions,
        stateFormatVersion = stateFormatVersion,
        checkpointDir,
        storeVersion = 0,
        changelogCheckpoint = changelogCheckpoint) { manager =>

        implicit val mgr = manager

        appendAndTest(40, 100, 200, 300)
        appendAndTest(50, 125)
        appendAndTest(60, 275) // prepare for testing removeByValue

        mgr.commit()
      }

      withJoinStateManagerWithCheckpointDir(
        inputValueAttributes,
        joinKeyExpressions,
        stateFormatVersion = stateFormatVersion,
        checkpointDir,
        storeVersion = 1,
        changelogCheckpoint = changelogCheckpoint) { manager =>

        implicit val mgr = manager

        assert(removeByValue(125) === 2)
        assert(get(40) === Seq(200, 300))
        assert(get(50) === Seq.empty)
        assert(get(60) === Seq(275))        // should remove only some values, not all

        mgr.commit()
      }

      withJoinStateManagerWithCheckpointDir(
        inputValueAttributes,
        joinKeyExpressions,
        stateFormatVersion = stateFormatVersion,
        checkpointDir,
        storeVersion = 2,
        changelogCheckpoint = changelogCheckpoint) { manager =>

        implicit val mgr = manager

        append(40, 50)
        assert(get(40) === Seq(50, 200, 300))

        mgr.commit()
      }

      withJoinStateManagerWithCheckpointDir(
        inputValueAttributes,
        joinKeyExpressions,
        stateFormatVersion = stateFormatVersion,
        checkpointDir,
        storeVersion = 3,
        changelogCheckpoint = changelogCheckpoint) { manager =>

        implicit val mgr = manager

        assert(removeByValue(200) === 2)
        assert(get(40) === Seq(300))
        assert(get(60) === Seq(275))        // should remove only some values, not all

        mgr.commit()
      }

      withJoinStateManagerWithCheckpointDir(
        inputValueAttributes,
        joinKeyExpressions,
        stateFormatVersion = stateFormatVersion,
        checkpointDir,
        storeVersion = 4,
        changelogCheckpoint = changelogCheckpoint) { manager =>

        implicit val mgr = manager

        assert(removeByValue(300) === 2)
        assert(get(40) === Seq.empty)
        assert(get(60) === Seq.empty)       // should remove all values now

        mgr.commit()
      }
    }
  }

  versionsInTest.foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - evictAndReturnByValue returns correct rows") {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver) { manager =>
        implicit val mgr = manager

        appendAndTest(40, 100, 200, 300)
        appendAndTest(50, 125)
        appendAndTest(60, 275)

        val evicted = removeAndReturnByValue(125)
        val evictedPairs = evicted.map(p => (toValueInt(p.value), p.matched)).toSeq
        assert(evictedPairs.map(_._1).sorted === Seq(100, 125))
        assert(evictedPairs.forall(!_._2))

        assert(get(40) === Seq(200, 300))
        assert(get(50) === Seq.empty)
        assert(get(60) === Seq(275))
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - matched flag update + eviction roundtrip") {
      withTempDir { checkpointDir =>
        withJoinStateManagerWithCheckpointDir(
          inputValueAttributes, joinKeyExpressions, ver,
          checkpointDir, storeVersion = 0, changelogCheckpoint = false) { manager =>
          implicit val mgr = manager

          appendAndTest(40, 100, 200, 300)

          val dummyRow = new GenericInternalRow(0)
          val matched = manager.getJoinedRows(
            toJoinKeyRow(40),
            row => new JoinedRow(row, dummyRow),
            jr => jr.getInt(1) == 100
          ).toSeq
          assert(matched.size == 1)

          mgr.commit()
        }

        withJoinStateManagerWithCheckpointDir(
          inputValueAttributes, joinKeyExpressions, ver,
          checkpointDir, storeVersion = 1, changelogCheckpoint = false) { manager =>
          implicit val mgr = manager

          val evicted = removeAndReturnByValue(125)
          val evictedPairs = evicted.map(p => (toValueInt(p.value), p.matched)).toSeq
          val matchedByValue = evictedPairs.toMap
          assert(matchedByValue(100) === true)

          mgr.commit()
        }
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - getJoinedRowsAndRemoveMatched partial") {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver) { manager =>
        implicit val mgr = manager

        appendAndTest(40, 100, 200, 300)
        append(50, 400)

        val dummyRow = new GenericInternalRow(0)
        val matched = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(40),
          row => new JoinedRow(row, dummyRow),
          jr => jr.getInt(1) < 300
        ).map(_.getInt(1)).toSeq
        assert(matched.sorted === Seq(100, 200))

        assert(get(40) === Seq(300))

        assert(get(50) === Seq(400))

        val matchedAgain = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(40),
          row => new JoinedRow(row, dummyRow),
          jr => jr.getInt(1) < 300
        ).toSeq
        assert(matchedAgain.isEmpty)

        val noMatch = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(99),
          row => new JoinedRow(row, dummyRow),
          _ => true
        ).toSeq
        assert(noMatch.isEmpty)
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - getJoinedRowsAndRemoveMatched all matched") {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver) { manager =>
        implicit val mgr = manager

        appendAndTest(40, 100, 200)

        val dummyRow = new GenericInternalRow(0)
        val matched = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(40),
          row => new JoinedRow(row, dummyRow),
          _ => true
        ).map(_.getInt(1)).toSeq
        assert(matched.sorted === Seq(100, 200))

        assert(get(40) === Seq.empty)
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - " +
        "getJoinedRowsAndRemoveMatched evicts already-matched rows") {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver) { manager =>
        implicit val mgr = manager

        appendAndTest(40, 100, 200, 300)

        val dummyRow = new GenericInternalRow(0)
        // First, mark values 100 and 200 as matched via getJoinedRows
        val firstPass = manager.getJoinedRows(
          toJoinKeyRow(40),
          row => new JoinedRow(row, dummyRow),
          jr => jr.getInt(1) < 300
        ).toSeq
        assert(firstPass.size == 2)

        // getJoinedRowsAndRemoveMatched proactively evicts already-matched rows
        // and removes+returns unmatched rows that satisfy the predicate.
        // Value 300 (unmatched) matches the predicate, so it is removed and returned.
        // Values 100 and 200 (already matched) are proactively evicted.
        val matched = manager.getJoinedRowsAndRemoveMatched(
          toJoinKeyRow(40),
          row => new JoinedRow(row, dummyRow),
          _ => true
        ).map(_.getInt(1)).toSeq
        assert(matched === Seq(300))

        // All rows should be removed: 100 and 200 were proactively evicted, 300 was matched
        assert(get(40) === Seq.empty)
      }
    }
  }

  // NOTE: In practice, the predicate should contain the condition matching timestampRange.
  // Here we intentionally use a pass-all predicate to test timestampRange filtering directly.
  private def getJoinedRowTimestamps(
      key: Int,
      range: Option[(Long, Long)])(implicit manager: SymmetricHashJoinStateManager): Seq[Int] = {
    val dummyRow = new GenericInternalRow(0)
    manager.getJoinedRows(
      toJoinKeyRow(key),
      row => new JoinedRow(row, dummyRow),
      _ => true,
      timestampRange = range
    ).map(_.getInt(1)).toSeq.sorted
  }

  /**
   * Runs `f` in a task, with the RocksDB of the V4 `manager` counting the native iterators it
   * creates; `f` gets a function returning the count so far.
   */
  private def withIteratorCount[T](manager: SymmetricHashJoinStateManager)(
      f: (() => Int) => T): T = {
    val store = manager.invokePrivate(PrivateMethod[StateStore](Symbol("stateStore"))())
      .asInstanceOf[RocksDBStateStoreProvider#RocksDBStateStore]
    val db = store.dbInstance()
    // RocksDB has no hook to replace its native db, so swap the field.
    val nativeDBField = classOf[RocksDB].getDeclaredFields
      .find(f => f.getName == "db" || f.getName.endsWith("$$db"))
      .getOrElse(fail("RocksDB has no native db field"))
    nativeDBField.setAccessible(true)
    val nativeDB = nativeDBField.get(db).asInstanceOf[NativeRocksDB]
    var creations = 0
    val trackingDB = new NativeRocksDB(nativeDB.getNativeHandle) {
      override def newIterator(options: ReadOptions): RocksIterator = {
        creations += 1
        nativeDB.newIterator(options)
      }
      override def close(): Unit = disOwnNativeHandle()
    }
    val context = TaskContext.empty()
    nativeDBField.set(db, trackingDB)
    try {
      TaskContext.withTaskContext(context)(f(() => creations))
    } finally {
      context.markTaskCompleted(None)
      nativeDBField.set(db, nativeDB)
      trackingDB.close()
    }
  }

  private val reuseProbeIteratorsKey =
    SQLConf.STATE_STORE_ROCKSDB_REUSE_JOIN_PROBE_ITERATORS.key

  gridTest("V4 probe iterator reuse seeks backward with fresh merged values")(Seq(false, true)) {
    reuse =>
      withSQLConf(reuseProbeIteratorsKey -> reuse.toString) {
        withJoinStateManager(
          inputValueAttributes, joinKeyExpressions, stateFormatVersion = 4) { manager =>
          implicit val mgr = manager
          Seq(10, 40).foreach { key =>
            Seq(10, 20, 30).foreach(append(key, _))
          }
          withIteratorCount(manager) { creations =>
            assert(getJoinedRowTimestamps(40, Some((20L, 30L))) === Seq(20, 30))
            append(10, 10)
            assert(getJoinedRowTimestamps(10, Some((10L, 10L))) === Seq(10, 10))
            append(40, 20)
            assert(getJoinedRowTimestamps(40, Some((10L, 20L))) === Seq(10, 20, 20))
            assert(creations() === (if (reuse) 1 else 3))
            assert(get(10) === Seq(10, 10, 20, 30))
            assert(getJoinedRowTimestamps(40, Some((100L, 200L))) === Seq.empty)
            assert(getJoinedRowTimestamps(10, Some((20L, Long.MaxValue))) === Seq(20, 30))
            assert(creations() === (if (reuse) 1 else 6))
            assert(get(40) === Seq(10, 20, 20, 30))
            append(10, 30)
            assert(get(10) === Seq(10, 10, 20, 30, 30))
            assert(get(40) === Seq(10, 20, 20, 30))
            assert(creations() === (if (reuse) 1 else 9))
          }
        }
      }
  }

  gridTest("an overlapping V4 probe reads its own iterator and leaves the live probe " +
      "unaffected")(Seq(false, true)) { reuse =>
    withSQLConf(reuseProbeIteratorsKey -> reuse.toString) {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = 4) { manager =>
        implicit val mgr = manager
        Seq(10, 40).foreach { key =>
          Seq(10, 20, 30).foreach(append(key, _))
        }
        append(40, 20)
        withIteratorCount(manager) { creations =>
          val dummyRow = new GenericInternalRow(0)
          val live = manager.getJoinedRows(
            toJoinKeyRow(40), row => new JoinedRow(row, dummyRow), _ => true,
            timestampRange = Some((10L, 30L)), skipUpdatingMatchedFlag = true)
          assert(live.hasNext)
          val beforeOverlap = creations()
          assert(getJoinedRowTimestamps(10, Some((10L, 20L))) === Seq(10, 20))
          assert(creations() === beforeOverlap + 1)
          assert(live.map(_.getInt(1)).toSeq.sorted === Seq(10, 20, 20, 30))
          // Once the live probe is done, the pooled iterator serves the next probe.
          val beforeReuse = creations()
          assert(getJoinedRowTimestamps(40, Some((30L, 30L))) === Seq(30))
          assert(creations() === beforeReuse + (if (reuse) 0 else 1))
        }
      }
    }
  }

  gridTest("V4 probe iterator reuse removes the matched rows of a probed key")(
    Seq(false, true)) { reuse =>
    withSQLConf(reuseProbeIteratorsKey -> reuse.toString) {
      withJoinStateManager(
        inputValueAttributes, joinKeyExpressions, stateFormatVersion = 4) { manager =>
        implicit val mgr = manager
        Seq(10, 40).foreach { key =>
          Seq(10, 20, 30).foreach(append(key, _))
        }
        withIteratorCount(manager) { _ =>
          assert(getJoinedRowTimestamps(40, Some((10L, 30L))) === Seq(10, 20, 30))
          val dummyRow = new GenericInternalRow(0)
          val removed = manager.getJoinedRowsAndRemoveMatched(
            toJoinKeyRow(40), row => new JoinedRow(row, dummyRow), _ => true).toList
          assert(removed.isEmpty)
          assert(get(40) === Seq.empty)
          assert(get(10) === Seq(10, 20, 30))
        }
      }
    }
  }

  gridTest("V4 probe iterator reuse survives enable and disable across checkpoint reload")(
    Seq(false, true)) { changelog =>
    withTempDir { checkpointDir =>
      Seq(false, true, false).zipWithIndex.foreach { case (reuse, version) =>
        withSQLConf(reuseProbeIteratorsKey -> reuse.toString) {
          withJoinStateManagerWithCheckpointDir(
            inputValueAttributes, joinKeyExpressions, stateFormatVersion = 4,
            checkpointDir, storeVersion = version, changelogCheckpoint = changelog) { manager =>
            implicit val mgr = manager
            val previous = (1 to version).map(_ * 10)
            withIteratorCount(manager) { creations =>
              // Probes of the state loaded from the checkpoint, before and after a write.
              assert(getJoinedRowTimestamps(40, Some((0L, 100L))) === previous)
              append(40, (version + 1) * 10)
              assert(getJoinedRowTimestamps(40, Some((0L, 100L))) ===
                previous :+ ((version + 1) * 10))
              assert(creations() === (if (reuse) 1 else 2))
            }
            assert(get(40) === previous :+ ((version + 1) * 10))
            manager.commit()
          }
        }
      }
    }
  }

  test("StreamingJoinStateManager V4 - getJoinedRows with timestampRange") {
    withJoinStateManager(
      inputValueAttributes, joinKeyExpressions, stateFormatVersion = 4) { manager =>
      implicit val mgr = manager

      Seq(10, 20, 30, 40, 50).foreach(append(40, _))

      assert(getJoinedRowTimestamps(40, Some((20L, 40L))) === Seq(20, 30, 40))
      assert(getJoinedRowTimestamps(40, Some((20L, 20L))) === Seq(20))
      assert(getJoinedRowTimestamps(40, Some((25L, 35L))) === Seq(30))
      assert(getJoinedRowTimestamps(40, Some((0L, 100L))) === Seq(10, 20, 30, 40, 50))
      assert(getJoinedRowTimestamps(40, Some((10L, 30L))) === Seq(10, 20, 30))
      assert(getJoinedRowTimestamps(40, Some((50L, 100L))) === Seq(50))
      assert(getJoinedRowTimestamps(40, Some((60L, 100L))) === Seq.empty)
      assert(getJoinedRowTimestamps(40, Some((0L, 5L))) === Seq.empty)
      assert(getJoinedRowTimestamps(40, None) === Seq(10, 20, 30, 40, 50))
    }
  }

  test("StreamingJoinStateManager V4 - timestampRange with multiple values per timestamp") {
    withJoinStateManager(
      inputValueAttributes, joinKeyExpressions, stateFormatVersion = 4) { manager =>
      implicit val mgr = manager

      append(40, 10)
      append(40, 10)
      append(40, 20)
      append(40, 20)
      append(40, 20)
      append(40, 30)

      assert(getJoinedRowTimestamps(40, Some((20L, 20L))) === Seq(20, 20, 20))
      assert(getJoinedRowTimestamps(40, Some((10L, 20L))) === Seq(10, 10, 20, 20, 20))
      assert(getJoinedRowTimestamps(40, Some((10L, 30L))) === Seq(10, 10, 20, 20, 20, 30))
    }
  }

  test("StreamingJoinStateManager V4 - getValuesInRange boundary edge cases") {
    withJoinStateManager(
      inputValueAttributes, joinKeyExpressions, stateFormatVersion = 4) { manager =>
      implicit val mgr = manager

      Seq(10, 20, 30, 40, 50).foreach(append(40, _))

      // Exact boundary matches (both inclusive)
      assert(getJoinedRowTimestamps(40, Some((10L, 10L))) === Seq(10))
      assert(getJoinedRowTimestamps(40, Some((50L, 50L))) === Seq(50))

      // Range with Long.MinValue / Long.MaxValue
      assert(getJoinedRowTimestamps(40, Some((Long.MinValue, 30L))) === Seq(10, 20, 30))
      assert(getJoinedRowTimestamps(40, Some((30L, Long.MaxValue))) === Seq(30, 40, 50))
      assert(getJoinedRowTimestamps(40, Some((Long.MinValue, Long.MaxValue))) ===
        Seq(10, 20, 30, 40, 50))

      // Empty range (minTs > maxTs)
      assert(getJoinedRowTimestamps(40, Some((50L, 10L))) === Seq.empty)

      // Range entirely outside stored timestamps
      assert(getJoinedRowTimestamps(40, Some((100L, 200L))) === Seq.empty)
      assert(getJoinedRowTimestamps(40, Some((1L, 5L))) === Seq.empty)

      // Full range via None (all entries)
      assert(getJoinedRowTimestamps(40, None) === Seq(10, 20, 30, 40, 50))
    }
  }

  test("StreamingJoinStateManager V4 - evictByTimestamp boundary edge cases") {
    withJoinStateManager(
      inputValueAttributes, joinKeyExpressions, stateFormatVersion = 4) { manager =>
      implicit val mgr = manager
      val evictByTs = manager.asInstanceOf[SupportsEvictByTimestamp]

      // --- Range eviction with startTimestamp (exclusive) and endTimestamp (inclusive) ---
      Seq(10, 20, 30, 40, 50).foreach(append(40, _))
      // startTimestamp=20 is exclusive, endTimestamp=40 is inclusive: evicts timestamps 30, 40
      assert(evictByTs.evictByTimestamp(40, Some(20)) === 2)
      assert(get(40) === Seq(10, 20, 50))

      // --- evictAndReturnByTimestamp returns evicted values ---
      Seq(30, 40).foreach(append(40, _)) // restore evicted entries
      val evictedValues = evictByTs.evictAndReturnByTimestamp(30, Some(10))
        .map(p => toValueInt(p.value)).toSeq.sorted
      // startTimestamp=10 is exclusive, endTimestamp=30 is inclusive: timestamps 20 and 30
      assert(evictedValues === Seq(20, 30))
      assert(get(40) === Seq(10, 40, 50))

      // --- start equals end: empty range (exclusive start = inclusive end) ---
      // startTimestamp=40 (exclusive) and endTimestamp=40 (inclusive): range is empty
      assert(evictByTs.evictByTimestamp(40, Some(40)) === 0)
      assert(get(40) === Seq(10, 40, 50))

      // --- start just below entry: evicts exactly that entry ---
      // startTimestamp=39 (exclusive) means entries >= 40 are scanned; endTimestamp=40 inclusive
      assert(evictByTs.evictByTimestamp(40, Some(39)) === 1)
      assert(get(40) === Seq(10, 50))

      // --- overflow boundary: endTimestamp = Long.MaxValue ---
      // Restore entries for a clean slate
      Seq(20, 30, 40).foreach(append(40, _))
      // endTimestamp=Long.MaxValue with no startTimestamp: evicts all entries
      assert(evictByTs.evictByTimestamp(Long.MaxValue) === 5)
      assert(get(40) === Seq.empty)

      // --- overflow boundary: startTimestamp = Some(Long.MinValue) ---
      Seq(10, 20, 30).foreach(append(40, _))
      // startTimestamp=Long.MinValue (exclusive), endTimestamp=20 (inclusive):
      // Long.MinValue is excluded per the contract (already evicted). Since no real entry has
      // timestamp Long.MinValue, this effectively scans all entries up to endTimestamp.
      assert(evictByTs.evictByTimestamp(20, Some(Long.MinValue)) === 2)
      assert(get(40) === Seq(30))

      // --- overflow boundary: startTimestamp = Some(Long.MaxValue) ---
      Seq(10, 20).foreach(append(40, _))
      // startTimestamp=Long.MaxValue (exclusive) means everything <= Long.MaxValue was already
      // evicted. Nothing can remain, so the scan returns an empty iterator immediately.
      assert(evictByTs.evictByTimestamp(50, Some(Long.MaxValue)) === 0)
      assert(get(40) === Seq(10, 20, 30))
    }
  }

  test("SPARK-62163: V4 evicts an OBJECT key with a CHAR attribute below the space character") {
    val char = CharType(3)
    Seq[DataType](
      new StructType().add("c", char),
      SqlObjectType(Array(StructField("c", char)))
    ).foreach { keyType =>
      val attributes = toAttributes(new StructType().add("key", keyType)
        .add(StructField("time", IntegerType, metadata = watermarkMetadata)))
      withJoinStateManager(attributes, Seq(attributes.head), stateFormatVersion = 4) { manager =>
        val key = new GenericInternalRow(Array[Any](UTF8String.fromString("\u0001ab")))
        val keyRow = UnsafeProjection.create(Array[DataType](keyType))
          .apply(new GenericInternalRow(Array[Any](key))).copy()
        val valueRow = UnsafeProjection.create(attributes.map(_.dataType).toArray)
          .apply(new GenericInternalRow(Array[Any](key, 20))).copy()
        manager.append(keyRow, valueRow, matched = false)
        val evicted = manager.asInstanceOf[SupportsEvictByTimestamp]
          .evictAndReturnByTimestamp(20, Some(19)).map(p => toValueInt(p.value)).toSeq
        assert(evicted === Seq(20), keyType)
        assert(manager.get(keyRow).isEmpty)
      }
    }
  }

  test("SPARK-62163: V4 evicts keys that sort before the default one") {
    // The size of a nested row or an array is stored in little-endian order: the one of the default
    // key is 16 or 8, and the one of the long value 256, whose first byte is 0.
    Seq[(DataType, Int => Any)](
      SqlObjectType(Array(StructField("s", StringType))) ->
        (n => new GenericInternalRow(Array[Any](UTF8String.fromString("a" * n)))),
      new StructType().add("b", BinaryType) ->
        (n => new GenericInternalRow(Array[Any](Array.fill[Byte](n)(1)))),
      ArrayType(LongType) -> (n => new GenericArrayData(Array.fill[Any](n / 8)(1L)))
    ).foreach { case (keyType, value) =>
      val attributes = toAttributes(new StructType().add("key", keyType)
        .add(StructField("time", IntegerType, metadata = watermarkMetadata)))
      withJoinStateManager(attributes, Seq(attributes.head), stateFormatVersion = 4) { manager =>
        val evictByTs = manager.asInstanceOf[SupportsEvictByTimestamp]
        val toKeyRow = UnsafeProjection.create(Array[DataType](keyType))
        val toValueRow = UnsafeProjection.create(attributes.map(_.dataType).toArray)
        val keys = Seq(240, 1).map(value)
        val keyRows = keys.map(k => toKeyRow(new GenericInternalRow(Array[Any](k))).copy())
        def append(times: Int*): Unit = for ((key, keyRow) <- keys.zip(keyRows); t <- times) {
          manager.append(
            keyRow, toValueRow(new GenericInternalRow(Array[Any](key, t))).copy(), matched = false)
        }
        def times(keyRow: UnsafeRow): Seq[Int] = manager.get(keyRow).map(toValueInt).toSeq.sorted

        append(19, 20, 21)
        val evicted = evictByTs.evictAndReturnByTimestamp(20, Some(19))
          .map(p => toValueInt(p.value)).toSeq
        assert(evicted === Seq(20, 20), keyType)
        keyRows.foreach(k => assert(times(k) === Seq(19, 21), keyType))

        append(20)
        // The range is empty.
        assert(evictByTs.evictByTimestamp(20, Some(20)) === 0, keyType)
        assert(evictByTs.evictAndReturnByTimestamp(20, Some(20)).isEmpty, keyType)
        keyRows.foreach(k => assert(times(k) === Seq(19, 20, 21), keyType))
        assert(evictByTs.evictByTimestamp(20, Some(19)) === 2, keyType)
        keyRows.foreach(k => assert(times(k) === Seq(19, 21), keyType))
      }
    }
  }

  // V1 excluded: V1 converter does not persist matched flags (SPARK-26154)
  versionsInTest.filter(_ >= 2).foreach { ver =>
    test(s"StreamingJoinStateManager V$ver - skipUpdatingMatchedFlag skips matched flag update") {
      withTempDir { checkpointDir =>
        withJoinStateManagerWithCheckpointDir(
          inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver,
          checkpointDir, storeVersion = 0, changelogCheckpoint = false) { manager =>
          implicit val mgr = manager

          appendAndTest(40, 100, 200, 300)

          val dummyRow = new GenericInternalRow(0)
          val matched = manager.getJoinedRows(
            toJoinKeyRow(40),
            row => new JoinedRow(row, dummyRow),
            jr => jr.getInt(1) == 100,
            skipUpdatingMatchedFlag = true
          ).toSeq
          assert(matched.size == 1)

          mgr.commit()
        }

        withJoinStateManagerWithCheckpointDir(
          inputValueAttributes, joinKeyExpressions, stateFormatVersion = ver,
          checkpointDir, storeVersion = 1, changelogCheckpoint = false) { manager =>
          implicit val mgr = manager

          val evicted = removeAndReturnByValue(125)
          val evictedPairs = evicted.map(p => (toValueInt(p.value), p.matched)).toSeq
          val matchedByValue = evictedPairs.toMap
          // Without skipUpdatingMatchedFlag = true, the value would be true.
          assert(matchedByValue(100) === false)

          mgr.commit()
        }
      }
    }
  }
}
