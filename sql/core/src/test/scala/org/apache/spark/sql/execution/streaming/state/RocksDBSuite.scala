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

import java.io._
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.util.{Properties, UUID}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration._
import scala.language.implicitConversions
import scala.util.{Random, Try}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, Path}
import org.rocksdb.{AbstractSlice, CompressionType, FlushOptions, ReadOptions, RocksDB => NativeRocksDB, RocksIterator, RocksMutableObject}
import org.scalactic.source.Position
import org.scalatest.PrivateMethodTester
import org.scalatest.Tag

import org.apache.spark.{BarrierTaskContext, SparkConf, SparkException, SparkFunSuite, SparkIllegalArgumentException, TaskContext, TaskContextImpl}
import org.apache.spark.internal.Logging
import org.apache.spark.io.CompressionCodec
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.catalyst.util.quietly
import org.apache.spark.sql.execution.streaming.CreateAtomicTestManager
import org.apache.spark.sql.execution.streaming.checkpointing.{CheckpointFileManager, FileContextBasedCheckpointFileManager, FileSystemBasedCheckpointFileManager}
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager.{CancellableFSDataOutputStream, RenameBasedFSDataOutputStream}
import org.apache.spark.sql.execution.streaming.runtime.StreamExecution
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.ExtendedSQLTest
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.{NextIterator, SparkConfWithEnv, TaskCompletionListener, TaskCompletionListenerException, ThreadUtils, Utils}
import org.apache.spark.util.ArrayImplicits._

class NoOverwriteFileSystemBasedCheckpointFileManager(path: Path, hadoopConf: Configuration)
  extends FileSystemBasedCheckpointFileManager(path, hadoopConf) {

  override def createAtomic(path: Path,
                            overwriteIfPossible: Boolean): CancellableFSDataOutputStream = {
    new RenameBasedFSDataOutputStream(this, path, overwriteIfPossible)
  }

  override def renameTempFile(srcPath: Path, dstPath: Path,
                              overwriteIfPossible: Boolean): Unit = {
    if (!fs.exists(dstPath)) {
      // only write if a file does not exist at this location
      super.renameTempFile(srcPath, dstPath, overwriteIfPossible)
    }
  }
}

class TestStateStoreChangelogWriterV101(
    fm: CheckpointFileManager,
    file: Path,
    compressionCodec: CompressionCodec)
  extends StateStoreChangelogWriterV1(fm, file, compressionCodec) {

  override def version: Short = 101

  writeVersion()
}

trait RocksDBStateStoreChangelogCheckpointingTestUtil {
  val rocksdbChangelogCheckpointingConfKey: String = RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX +
    ".changelogCheckpointing.enabled"

  def isChangelogCheckpointingEnabled: Boolean =
    SQLConf.get.getConfString(rocksdbChangelogCheckpointingConfKey) == "true"

  def snapshotVersionsPresent(dir: File): Seq[Long] = {
    dir.listFiles.filter(_.getName.endsWith(".zip"))
      .map(_.getName.stripSuffix(".zip").split("_"))
      .map {
        case Array(version, _) => version.toLong
        case Array(version) => version.toLong
      }
      .sorted
      .toImmutableArraySeq
  }

  def changelogVersionsPresent(dir: File): Seq[Long] = {
    dir.listFiles.filter(_.getName.endsWith(".changelog"))
      .map(_.getName.stripSuffix(".changelog").split("_"))
      .map {
        case Array(version, _) => version.toLong
        case Array(version) => version.toLong
      }
      .sorted
      .toImmutableArraySeq
  }
}

/**
 * Whenever using this in conjunction with AlsoTestWithRocksDBFeatures, this should
 * always be inherited first, so 'testWithChangelogCheckpointingEnabled' tests with
 * both Avro and UnsafeRow enabled.
 */
trait AlsoTestWithEncodingTypes extends QueryTest {
  override protected def test(testName: String, testTags: Tag*)(testBody: => Any)
                             (implicit pos: Position): Unit = {
    Seq("unsaferow", "avro").foreach { encoding =>
      super.test(s"$testName (encoding = $encoding)", testTags: _*) {
        withSQLConf(SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key -> encoding) {
          testBody
        }
      }
    }
  }

  def usingAvroEncoding(): Boolean = {
    getCurrentEncoding() == StateStoreEncoding.Avro.toString
  }

  // Helper method to test with specific encoding
  protected def testWithEncoding(encoding: String)(testName: String)(testBody: => Any)
                                (implicit pos: Position): Unit = {
    super.test(s"$testName (encoding = $encoding)", Seq.empty: _*) {
      withSQLConf(SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key -> encoding) {
        testBody
      }
    }
  }

  protected def getCurrentEncoding(): String = {
    spark.conf.get(SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key)
  }
}

trait AlsoTestWithRocksDBFeatures
  extends QueryTest with RocksDBStateStoreChangelogCheckpointingTestUtil {

  sealed trait TestMode
  case object TestWithChangelogCheckpointingEnabled extends TestMode
  case object TestWithChangelogCheckpointingDisabled extends TestMode
  case object TestWithBothChangelogCheckpointingEnabledAndDisabled extends TestMode

  override protected def test(testName: String, testTags: Tag*)(testBody: => Any)
                             (implicit pos: Position): Unit = {
    testWithChangelogCheckpointingEnabled(testName, testTags: _*)(testBody)
    testWithChangelogCheckpointingDisabled(testName, testTags: _*)(testBody)
  }

  def testWithChangelogCheckpointingEnabled(testName: String, testTags: Tag*)
                                        (testBody: => Any): Unit = {
    super.test(testName + " (with changelog checkpointing)", testTags: _*) {
      // in case tests have any code that needs to execute before every test
      super.beforeEach()
      withSQLConf(rocksdbChangelogCheckpointingConfKey -> "true",
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName) {
        testBody
      }
      // in case tests have any code that needs to execute after every test
      super.afterEach()
    }
  }

  def testWithChangelogCheckpointingDisabled(testName: String, testTags: Tag*)
                                           (testBody: => Any): Unit = {
    super.test(testName + " (without changelog checkpointing)", testTags: _*) {
      // in case tests have any code that needs to execute before every test
      super.beforeEach()
      withSQLConf(rocksdbChangelogCheckpointingConfKey -> "false",
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName) {
        testBody
      }
      // in case tests have any code that needs to execute after every test
      super.afterEach()
    }
  }

  def testWithRocksDBStateStore(
    testName: String, testTags: Tag*)(testBody: => Any): Unit = {
    super.test(testName, testTags: _*) {
      // in case tests have any code that needs to execute before every test
      super.beforeEach()
      withSQLConf(
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName) {
        testBody
      }
      // in case tests have any code that needs to execute after every test
      super.afterEach()
    }
  }

  def testWithColumnFamiliesAndEncodingTypes(
      testName: String,
      testMode: TestMode = TestWithBothChangelogCheckpointingEnabledAndDisabled)
      (testBody: Boolean => Any): Unit = {
    // For each encoding type
    Seq("unsaferow", "avro").foreach { encoding =>
      // Call testWithColumnFamilies for each encoding
      testWithColumnFamilies(s"$testName (encoding = $encoding)", testMode) { colFamiliesEnabled =>
        withSQLConf(SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key -> encoding) {
          testBody(colFamiliesEnabled)
        }
      }
    }
  }

  def testWithColumnFamilies(
      testName: String,
      testMode: TestMode,
      testTags: Tag*)
      (testBody: Boolean => Any): Unit = {
    Seq(true, false).foreach { colFamiliesEnabled =>
      testMode match {
        case TestWithChangelogCheckpointingEnabled =>
          testWithChangelogCheckpointingEnabled(s"$testName - " +
            s"with colFamiliesEnabled=$colFamiliesEnabled", testTags: _*) {
            testBody(colFamiliesEnabled)
          }

        case TestWithChangelogCheckpointingDisabled =>
          testWithChangelogCheckpointingDisabled(s"$testName - " +
            s"with colFamiliesEnabled=$colFamiliesEnabled", testTags: _*) {
            testBody(colFamiliesEnabled)
          }

        case TestWithBothChangelogCheckpointingEnabledAndDisabled =>
          testWithChangelogCheckpointingEnabled(s"$testName - " +
            s"with colFamiliesEnabled=$colFamiliesEnabled", testTags: _*) {
            testBody(colFamiliesEnabled)
          }
          testWithChangelogCheckpointingDisabled(s"$testName - " +
            s"with colFamiliesEnabled=$colFamiliesEnabled", testTags: _*) {
            testBody(colFamiliesEnabled)
          }

        case _ =>
          throw new IllegalArgumentException(s"Unknown test mode: $testMode")
      }
    }
  }

  def testWithStateStoreCheckpointIdsAndColumnFamilies(
      testName: String,
      testMode: TestMode,
      testTags: Tag*)
      (testBody: (Boolean, Boolean) => Any): Unit = {
    Seq(true, false).foreach { enableStateStoreCheckpointIds =>
      val newTestName = s"$testName - with enableStateStoreCheckpointIds = " +
        s"$enableStateStoreCheckpointIds"
      testWithColumnFamilies(newTestName, testMode, testTags: _*) { colFamiliesEnabled =>
        val v2Confs = if (enableStateStoreCheckpointIds) {
          Seq(SQLConf.STATE_STORE_CHECKPOINT_FORMAT_VERSION.key -> "2")
        } else {
          Seq.empty
        }
        withSQLConf(v2Confs: _*) {
          testBody(enableStateStoreCheckpointIds, colFamiliesEnabled)
        }
      }
    }
  }

  def testWithStateStoreCheckpointIds(
    testName: String,
    testTags: Tag*)
    (testBody: Boolean => Any): Unit = {
    Seq(true, false).foreach { enableStateStoreCheckpointIds =>
      val newTestName = s"$testName - with enableStateStoreCheckpointIds = " +
        s"$enableStateStoreCheckpointIds"
      test(newTestName, testTags: _*) {
        val v2Confs = if (enableStateStoreCheckpointIds) {
          Seq(SQLConf.STATE_STORE_CHECKPOINT_FORMAT_VERSION.key -> "2")
        } else {
          Seq.empty
        }
        withSQLConf(v2Confs: _*) {
          testBody(enableStateStoreCheckpointIds)
        }
      }
    }
  }

  def testWithStateStoreCheckpointIdsAndChangelogEnabled(
    testName: String,
    testTags: Tag*)
    (testBody: Boolean => Any): Unit = {
    Seq(true, false).foreach { enableStateStoreCheckpointIds =>
      val newTestName = s"$testName - with enableStateStoreCheckpointIds = " +
        s"$enableStateStoreCheckpointIds"
      testWithChangelogCheckpointingDisabled(newTestName, testTags: _*) {
        val v2Confs = if (enableStateStoreCheckpointIds) {
          Seq(SQLConf.STATE_STORE_CHECKPOINT_FORMAT_VERSION.key -> "2")
        } else {
          Seq.empty
        }
        withSQLConf(v2Confs: _*) {
          testBody(enableStateStoreCheckpointIds)
        }
      }
    }
  }

  // The default implementation in QueryTest times out the `withTempDir()` call
  // after 10 seconds. We don't want that because it causes flakiness in tests.
  override protected def waitForTasksToFinish(): Unit = {}
}

class OpenNumCountedTestInputStream(in: InputStream) extends FSDataInputStream(in) {
  import OpenNumCountedTestInputStream._

  addOpenStreams(this)

  override def close(): Unit = {
    removeOpenStream(this)
    super.close()
  }
}

class OpenStreamCountedTestFileManager(path: Path, hadoopConf: Configuration)
  extends FileContextBasedCheckpointFileManager(path, hadoopConf) {

  override def open(path: Path): FSDataInputStream = {
    val stream = new OpenNumCountedTestInputStream(super.open(path))
    stream
  }
}

object OpenNumCountedTestInputStream extends Logging {
  private val openStreams = mutable.Map.empty[FSDataInputStream, Throwable]

  def addOpenStreams(stream: FSDataInputStream): Unit = openStreams.synchronized {
    openStreams.put(stream, new Throwable())
  }

  def removeOpenStream(stream: FSDataInputStream): Unit = openStreams.synchronized {
    openStreams.remove(stream)
  }

  def clearOpenStreams(): Unit = openStreams.synchronized {
    openStreams.clear()
  }

  def assertNoOpenStreams(): Unit = openStreams.synchronized {
    val numOpen = openStreams.values.size
    if (numOpen > 0) {
      for (exc <- openStreams.values) {
        logWarning("Leaked filesystem connection created at:")
        exc.printStackTrace()
      }
      throw new IllegalStateException(s"There are $numOpen possibly leaked file streams.",
        openStreams.values.head)
    }
  }
}

class RocksDBStateEncoderSuite extends SparkFunSuite {

  // Helper method to create test schemas
  private def createTestSchemas() = {
    val keySchema = StructType(Seq(
      StructField("k1", IntegerType),
      StructField("k2", LongType),
      StructField("k3", DoubleType)
    ))
    val valueSchema = StructType(Seq(
      StructField("v1", StringType),
      StructField("v2", BooleanType)
    ))
    (keySchema, valueSchema)
  }

  // Create encoders for different key encoding strategies
  private def createTestEncoder(keyStateEncoderSpec: KeyStateEncoderSpec): RocksDBDataEncoder = {
    val (keySchema, valueSchema) = createTestSchemas()
    val stateSchemaInfo = Some(StateSchemaInfo(
      keySchemaId = 0,
      valueSchemaId = 0
    ))
    // Create test state schema provider
    val testProvider = new TestStateSchemaProvider()
    testProvider.captureSchema(
      StateStore.DEFAULT_COL_FAMILY_NAME,
      keySchema,
      valueSchema,
      keySchemaId = 0,
      valueSchemaId = 0
    )

    // Create encoder with column family info
    new AvroStateEncoder(
      keyStateEncoderSpec,
      valueSchema,
      Some(testProvider),
      StateStore.DEFAULT_COL_FAMILY_NAME)
  }

  private def createNoPrefixKeyEncoder(): RocksDBDataEncoder = {
    val (keySchema, _) = createTestSchemas()
    createTestEncoder(NoPrefixKeyStateEncoderSpec(keySchema))
  }

  private def createPrefixKeyScanEncoder(): RocksDBDataEncoder = {
    val (keySchema, _) = createTestSchemas()
    createTestEncoder(PrefixKeyScanStateEncoderSpec(keySchema, numColsPrefixKey = 2))
  }

  private def createRangeKeyScanEncoder(): RocksDBDataEncoder = {
    val (keySchema, _) = createTestSchemas()
    createTestEncoder(RangeKeyScanStateEncoderSpec(keySchema, orderingOrdinals = Seq(0, 1)))
  }

  test("verify schema ID handling in prefix and range scan key encoding") {
    val keySchema = StructType(Seq(
      StructField("k1", IntegerType),
      StructField("k2", LongType),
      StructField("k3", DoubleType)
    ))
    val valueSchema = StructType(Seq(
      StructField("v1", StringType)
    ))

    val testProvider = new TestStateSchemaProvider()
    testProvider.captureSchema(
      StateStore.DEFAULT_COL_FAMILY_NAME,
      keySchema,
      valueSchema,
      keySchemaId = 18,
      valueSchemaId = 0
    )

    // Create test row with some data
    val keyProj = UnsafeProjection.create(keySchema)
    val fullKeyRow = keyProj.apply(InternalRow(42, 123L, 3.14))

    // Test prefix scan encoding with schema evolution
    withClue("Testing prefix scan encoding: ") {
      val prefixKeySpec = PrefixKeyScanStateEncoderSpec(keySchema, numColsPrefixKey = 2)
      val encoder = new AvroStateEncoder(prefixKeySpec, valueSchema, Some(testProvider),
        StateStore.DEFAULT_COL_FAMILY_NAME)

      // Then encode just the remaining key portion (which should include schema ID)
      val remainingKeyRow = keyProj.apply(InternalRow(null, null, 3.14))
      val encodedRemainingKey = encoder.encodeRemainingKey(remainingKeyRow)

      // Verify schema ID in remaining key bytes
      val decodedSchemaIdRow = encoder.decodeStateSchemaIdRow(
        encoder.removeVersionByte(encodedRemainingKey))
      assert(decodedSchemaIdRow.schemaId === 18,
        "Schema ID not preserved in prefix scan remaining key encoding")
    }

    testProvider.captureSchema(
      StateStore.DEFAULT_COL_FAMILY_NAME,
      keySchema,
      valueSchema,
      keySchemaId = 24,
      valueSchemaId = 0
    )

    // Test range scan encoding with schema evolution
    withClue("Testing range scan encoding: ") {
      val rangeScanSpec = RangeKeyScanStateEncoderSpec(keySchema, orderingOrdinals = Seq(0, 1))
      val encoder = new AvroStateEncoder(rangeScanSpec, valueSchema, Some(testProvider),
        StateStore.DEFAULT_COL_FAMILY_NAME)

      // Encode remaining key (non-ordering columns)
      // For range scan, the remaining key schema only contains columns NOT in orderingOrdinals
      val remainingKeySchema = StructType(Seq(
        StructField("k3", DoubleType)  // Only the non-ordering column
      ))
      val remainingKeyProj = UnsafeProjection.create(remainingKeySchema)
      val remainingKeyRow = remainingKeyProj.apply(InternalRow(3.14))
      val encodedRemainingKey = encoder.encodeRemainingKey(remainingKeyRow)

      // Verify schema ID in remaining key bytes
      val decodedSchemaIdRow = encoder.decodeStateSchemaIdRow(
        encoder.removeVersionByte(encodedRemainingKey))
      assert(decodedSchemaIdRow.schemaId === 24,
        "Schema ID not preserved in range scan remaining key encoding")

      // Verify we can decode the remaining key correctly
      // The decoded row should only have the non-ordering column (k3)
      val decodedRemainingKey = encoder.decodeRemainingKey(encodedRemainingKey)
      assert(decodedRemainingKey.getDouble(0) === 3.14,
        "Data not preserved in range scan remaining key encoding")

      // Test the range scan key portion (ordering columns)
      val rangeScanKeySchema = StructType(Seq(
        StructField("k1", IntegerType),
        StructField("k2", LongType)
      ))
      val rangeScanProj = UnsafeProjection.create(rangeScanKeySchema)
      val rangeScanRow = rangeScanProj.apply(InternalRow(42, 123L))
      val encodedRangeScan = encoder.encodePrefixKeyForRangeScan(rangeScanRow)

      // Range scan portion should not have schema ID since it uses special encoding
      val decodedRangeScan = encoder.decodePrefixKeyForRangeScan(encodedRangeScan)
      assert(decodedRangeScan.getInt(0) === 42)
      assert(decodedRangeScan.getLong(1) === 123L)
    }
  }

  test("verify schema ID preservation through encode/decode cycle") {
    val encoders = Seq(
      ("NoPrefixKey", createNoPrefixKeyEncoder()),
      ("PrefixKeyScan", createPrefixKeyScanEncoder()),
      ("RangeKeyScan", createRangeKeyScanEncoder())
    )

    // Test a range of schema IDs including edge cases
    val testSchemaIds = Seq[Short](
      0, // Min value
      1, // Common case
      42, // Arbitrary value
      -1, // Negative value
      Short.MaxValue, // Max positive
      Short.MinValue // Max negative
    )

    encoders.foreach { case (encoderType, encoder) =>
      testSchemaIds.foreach { schemaId =>
        withClue(s"Testing $encoderType encoder with schema ID $schemaId: ") {
          val testData = Array[Byte](1, 2, 3, 4)
          val schemaIdRow = StateSchemaIdRow(schemaId, testData)

          // Encode the row
          val encoded = encoder.encodeWithStateSchemaId(schemaIdRow)

          // Verify schema ID directly in encoded bytes
          val encodedSchemaId = Platform.getShort(encoded, Platform.BYTE_ARRAY_OFFSET)
          assert(encodedSchemaId === schemaId,
            s"Schema ID mismatch in encoded bytes: expected $schemaId but got $encodedSchemaId")

          // Decode and verify
          val decoded = encoder.decodeStateSchemaIdRow(encoded)
          assert(decoded.schemaId === schemaId,
            s"Schema ID mismatch after decode: expected $schemaId but got ${decoded.schemaId}")

          // Also verify data wasn't corrupted
          assert(decoded.bytes === testData,
            "Data corruption detected in encode/decode cycle")
        }
      }
    }
  }

  test("verify schema ID handling in single value encoder") {
    val keySchema = StructType(Seq(
      StructField("k1", IntegerType)
    ))
    val valueSchema = StructType(Seq(
      StructField("v1", StringType),
      StructField("v2", IntegerType),
      StructField("v3", BooleanType)
    ))
    val testProvider = new TestStateSchemaProvider()
    testProvider.captureSchema(
      StateStore.DEFAULT_COL_FAMILY_NAME,
      keySchema,
      valueSchema,
      keySchemaId = 0,
      valueSchemaId = 42
    )


    val valueProj = UnsafeProjection.create(valueSchema)
    val value = valueProj.apply(InternalRow(UTF8String.fromString("hello"), 42, true))

    withClue("Testing single value encoder: ") {
      val keySpec = NoPrefixKeyStateEncoderSpec(keySchema)
      val stateSchemaInfo = Some(StateSchemaInfo(keySchemaId = 0, valueSchemaId = 42))
      val avroEncoder = new AvroStateEncoder(keySpec, valueSchema, Some(testProvider),
        StateStore.DEFAULT_COL_FAMILY_NAME)
      val valueEncoder = new SingleValueStateEncoder(avroEncoder, valueSchema)

      // Encode value
      val encodedValue = valueEncoder.encodeValue(value)

      // Verify schema ID was included and preserved
      val decodedSchemaIdRow = avroEncoder.decodeStateSchemaIdRow(
        avroEncoder.removeVersionByte(encodedValue))
      assert(decodedSchemaIdRow.schemaId === 42,
        "Schema ID not preserved in single value encoding")

      // Verify value was preserved
      val decodedValue = valueEncoder.decodeValue(encodedValue)
      assert(decodedValue.getString(0) === "hello")
      assert(decodedValue.getInt(1) === 42)
      assert(decodedValue.getBoolean(2) === true)
    }
  }

  test("verify PrefixKeyScanStateEncoder full encode/decode cycle with multi-key session window") {
    // Simulate session window state with multiple grouping keys
    // Key schema: [userId, deviceId, sessionStartTime] - mimics session window with 2 grouping keys
    val keySchema = StructType(Seq(
      StructField("userId", IntegerType),
      StructField("deviceId", StringType),
      StructField("sessionStartTime", LongType)
    ))
    val valueSchema = StructType(Seq(
      StructField("count", LongType)
    ))

    // Session window uses first N columns as prefix (the grouping keys)
    val numColsPrefixKey = 2
    val prefixKeySpec = PrefixKeyScanStateEncoderSpec(keySchema, numColsPrefixKey)
    val dataEncoder = new UnsafeRowDataEncoder(prefixKeySpec, valueSchema)
    val keyEncoder = new PrefixKeyScanStateEncoder(
      dataEncoder, keySchema, numColsPrefixKey, useColumnFamilies = false)

    // Create a full key row
    val keyProj = UnsafeProjection.create(keySchema)
    val fullKey = keyProj.apply(InternalRow(123, UTF8String.fromString("device1"), 1000000L))

    // Encode the full key (this is what happens when putting to state store)
    val encodedKey = keyEncoder.encodeKey(fullKey)

    // Decode the key (this is what happens during prefix scan)
    val decodedKey = keyEncoder.decodeKey(encodedKey)

    // Verify the decoded key matches the original
    assert(decodedKey.numFields === 3,
      s"Expected 3 fields in decoded key, but got ${decodedKey.numFields}")
    assert(decodedKey.getInt(0) === 123, "userId not preserved")
    assert(decodedKey.getString(1) === "device1", "deviceId not preserved")
    assert(decodedKey.getLong(2) === 1000000L, "sessionStartTime not preserved")
  }

  test("verify decodeRemainingKey correctly decodes with fix") {
    // This test verifies the fix prevents garbage data reads
    val keySchema = StructType(Seq(
      StructField("k1", IntegerType),
      StructField("k2", StringType),
      StructField("k3", LongType)
    ))
    val valueSchema = StructType(Seq(
      StructField("v1", IntegerType)
    ))

    val prefixKeySpec = PrefixKeyScanStateEncoderSpec(keySchema, numColsPrefixKey = 2)
    val encoder = new UnsafeRowDataEncoder(prefixKeySpec, valueSchema)

    // Create and encode a remaining key with just the last column (k3)
    val remainingKeySchema = StructType(Seq(StructField("k3", LongType)))
    val remainingKeyProj = UnsafeProjection.create(remainingKeySchema)
    val remainingKeyRow = remainingKeyProj.apply(InternalRow(999999L))
    val encodedRemainingKey = encoder.encodeRemainingKey(remainingKeyRow)

    // Decode the remaining key
    val decodedRemainingKey = encoder.decodeRemainingKey(encodedRemainingKey)

    // With the FIX: numFields should be keySchema.length - numColsPrefixKey = 3 - 2 = 1
    assert(decodedRemainingKey.numFields === 1,
      s"Expected 1 field but got ${decodedRemainingKey.numFields}")

    // Field 0 should read correctly
    assert(decodedRemainingKey.getLong(0) === 999999L,
      "Field 0 value incorrect")

    // Trying to read field 1 should throw exception (doesn't exist)
    intercept[AssertionError] {
      decodedRemainingKey.getLong(1)
    }
  }

  test("verify AvroStateEncoder decodeRemainingKey with PrefixKeyScanStateEncoder") {
    // This test verifies that AvroStateEncoder correctly decodes remaining keys
    // AvroStateEncoder uses remainingKeySchema = keySchema.drop(numColsPrefixKey)
    // which is the correct calculation (unlike the bug in UnsafeRowDataEncoder)
    val keySchema = StructType(Seq(
      StructField("k1", IntegerType),
      StructField("k2", StringType),
      StructField("k3", LongType)
    ))
    val valueSchema = StructType(Seq(
      StructField("v1", IntegerType)
    ))

    // Create test state schema provider
    val testProvider = new TestStateSchemaProvider()
    testProvider.captureSchema(
      StateStore.DEFAULT_COL_FAMILY_NAME,
      keySchema,
      valueSchema,
      keySchemaId = 0,
      valueSchemaId = 0
    )

    val prefixKeySpec = PrefixKeyScanStateEncoderSpec(keySchema, numColsPrefixKey = 2)
    val encoder = new AvroStateEncoder(prefixKeySpec, valueSchema, Some(testProvider),
      StateStore.DEFAULT_COL_FAMILY_NAME)

    // Create and encode a remaining key with just the last column (k3)
    val remainingKeySchema = StructType(Seq(StructField("k3", LongType)))
    val remainingKeyProj = UnsafeProjection.create(remainingKeySchema)
    val remainingKeyRow = remainingKeyProj.apply(InternalRow(999999L))
    val encodedRemainingKey = encoder.encodeRemainingKey(remainingKeyRow)

    // Decode the remaining key
    val decodedRemainingKey = encoder.decodeRemainingKey(encodedRemainingKey)

    // Should have 1 field (keySchema.length - numColsPrefixKey = 3 - 2 = 1)
    assert(decodedRemainingKey.numFields === 1,
      s"Expected 1 field but got ${decodedRemainingKey.numFields}")

    // Field 0 should read correctly
    assert(decodedRemainingKey.getLong(0) === 999999L,
      "Field 0 value incorrect")

    // Trying to read field 1 should throw exception (doesn't exist)
    intercept[AssertionError] {
      decodedRemainingKey.getLong(1)
    }
  }
}

@ExtendedSQLTest
class RocksDBSuite extends AlsoTestWithRocksDBFeatures with SharedSparkSession
    with PrivateMethodTester {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(SQLConf.STATE_STORE_PROVIDER_CLASS, classOf[RocksDBStateStoreProvider].getName)
  }

  // In each test we verify opened streams are all closed
  private def hadoopConf: Configuration = {
    val fmClass = "org.apache.spark.sql.execution.streaming.state." +
      "OpenStreamCountedTestFileManager"
    val hadoopConf = new Configuration()
    hadoopConf.set(STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key, fmClass)
    hadoopConf
  }

  override def beforeEach(): Unit = {
    OpenNumCountedTestInputStream.clearOpenStreams()
  }

  override def afterEach(): Unit = {
    eventually(timeout(10.seconds), interval(2.seconds)) {
      OpenNumCountedTestInputStream.assertNoOpenStreams()
    }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies("RocksDB: check changelog and snapshot version",
      TestWithChangelogCheckpointingEnabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      val conf = dbConf.copy(minDeltasForSnapshot = 1)
      new File(remoteDir).delete() // to make sure that the directory gets created
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = conf,
        useColumnFamilies = colFamiliesEnabled,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
        versionToUniqueId = versionToUniqueId) { db =>
        for (version <- 0 to 49) {
          db.load(version, versionToUniqueId.get(version))
          db.put(version.toString, version.toString)
          db.commit()
          if ((version + 1) % 5 == 0) db.doMaintenance()
        }
      }

      if (isChangelogCheckpointingEnabled) {
        assert(changelogVersionsPresent(remoteDir) === (1 to 50))
        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1) ++ Range.inclusive(5, 50, 5))
        } else {
          assert(snapshotVersionsPresent(remoteDir) === Range.inclusive(5, 50, 5))
        }
      } else {
        assert(changelogVersionsPresent(remoteDir) === Seq.empty)
        assert(snapshotVersionsPresent(remoteDir) === (1 to 50))
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(s"RocksDB: load version that doesn't exist",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val provider = new RocksDBStateStoreProvider()
      var ex = intercept[SparkException] {
        provider.getStore(-1)
      }
      checkError(
        ex,
        condition = "CANNOT_LOAD_STATE_STORE.UNEXPECTED_VERSION",
        parameters = Map("version" -> "-1")
      )
      ex = intercept[SparkException] {
        provider.getReadStore(-1)
      }
      checkError(
        ex,
        condition = "CANNOT_LOAD_STATE_STORE.UNEXPECTED_VERSION",
        parameters = Map("version" -> "-1")
      )

      val remoteDir = Utils.createTempDir().toString
      new File(remoteDir).delete() // to make sure that the directory gets created
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
        ex = intercept[SparkException] {
          db.load(1, versionToUniqueId.get(1))
        }
        checkError(
          ex,
          condition = "CANNOT_LOAD_STATE_STORE.CANNOT_READ_STREAMING_STATE_FILE",
          parameters = Map(
            "fileToRead" -> s"$remoteDir/1.changelog"
          )
        )
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(
      "RocksDB: purge changelog and snapshots with minVersionsToDelete = 0",
    TestWithChangelogCheckpointingEnabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      new File(remoteDir).delete() // to make sure that the directory gets created
      val conf = dbConf.copy(enableChangelogCheckpointing = true,
        minVersionsToRetain = 3, minDeltasForSnapshot = 1, minVersionsToDelete = 0)
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds) { db =>
        db.load(0)
        db.commit()
        for (version <- 1 to 2) {
          db.load(version)
          db.commit()
          db.doMaintenance()
        }

        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1, 2, 3))
        } else {
          assert(snapshotVersionsPresent(remoteDir) === Seq(2, 3))
        }
        assert(changelogVersionsPresent(remoteDir) == Seq(1, 2, 3))

        for (version <- 3 to 4) {
          db.load(version)
          db.commit()
        }

        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1, 2, 3))
        } else {
          assert(snapshotVersionsPresent(remoteDir) === Seq(2, 3))
        }

        assert(changelogVersionsPresent(remoteDir) == (1 to 5))
        db.doMaintenance()
        // 3 is the latest snapshot <= maxSnapshotVersionPresent - minVersionsToRetain + 1
        assert(snapshotVersionsPresent(remoteDir) === Seq(3, 5))
        assert(changelogVersionsPresent(remoteDir) == (3 to 5))

        for (version <- 5 to 7) {
          db.load(version)
          db.commit()
        }
        assert(snapshotVersionsPresent(remoteDir) === Seq(3, 5))
        assert(changelogVersionsPresent(remoteDir) == (3 to 8))
        db.doMaintenance()
        // 5 is the latest snapshot <= maxSnapshotVersionPresent - minVersionsToRetain + 1
        assert(snapshotVersionsPresent(remoteDir) === Seq(5, 8))
        assert(changelogVersionsPresent(remoteDir) == (5 to 8))
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(
    "RocksDB: purge version files with minVersionsToDelete > 0",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      new File(remoteDir).delete() // to make sure that the directory gets created
      val conf = dbConf.copy(
        minVersionsToRetain = 3, minDeltasForSnapshot = 1, minVersionsToDelete = 3)
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds) { db =>
        // Commit 5 versions
        // stale versions: (1, 2)
        // keep versions: (3, 4, 5)
        for (version <- 0 to 4) {
          // Should upload latest snapshot but not delete any files
          // since number of stale versions < minVersionsToDelete
          db.load(version)
          db.commit()
          db.doMaintenance()
        }

        // Commit 1 more version
        // stale versions: (1, 2, 3)
        // keep versions: (4, 5, 6)
        db.load(5)
        db.commit()

        // Checkpoint directory before maintenance
        if (isChangelogCheckpointingEnabled) {
          assert(snapshotVersionsPresent(remoteDir) == (1 to 5))
          assert(changelogVersionsPresent(remoteDir) == (1 to 6))
        } else {
          assert(snapshotVersionsPresent(remoteDir) == (1 to 6))
        }

        // Should delete stale versions for zip files and change log files
        // since number of stale versions >= minVersionsToDelete
        db.doMaintenance()

        // Checkpoint directory after maintenance
        assert(snapshotVersionsPresent(remoteDir) == Seq(4, 5, 6))
        if (isChangelogCheckpointingEnabled) {
          assert(changelogVersionsPresent(remoteDir) == Seq(4, 5, 6))
        }
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(
    "RocksDB: purge version files with minVersionsToDelete > 0 " +
    "and maxVersionsToDeletePerMaintenance > 0",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      new File(remoteDir).delete() // to make sure that the directory gets created
      val conf = dbConf.copy(
        minVersionsToRetain = 3, minDeltasForSnapshot = 1, minVersionsToDelete = 3,
        maxVersionsToDeletePerMaintenance = 1)
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds) { db =>
        // Commit 5 versions
        // stale versions: (1, 2)
        // keep versions: (3, 4, 5)
        for (version <- 0 to 4) {
          // Should upload latest snapshot but not delete any files
          // since number of stale versions < minVersionsToDelete
          db.load(version)
          db.commit()
          db.doMaintenance()
        }

        // Commit 1 more version
        // stale versions: (1, 2, 3)
        // keep versions: (4, 5, 6)
        db.load(5)
        db.commit()

        // Checkpoint directory before maintenance
        if (isChangelogCheckpointingEnabled) {
          assert(snapshotVersionsPresent(remoteDir) == (1 to 5))
          assert(changelogVersionsPresent(remoteDir) == (1 to 6))
        } else {
          assert(snapshotVersionsPresent(remoteDir) == (1 to 6))
        }

        // Should delete stale versions for zip files and change log files
        // since number of stale versions >= minVersionsToDelete
        db.doMaintenance()

        // Checkpoint directory after maintenance
        // Verify that only one version is deleted because maxVersionsToDeletePerMaintenance = 1
        assert(snapshotVersionsPresent(remoteDir) == Seq(2, 3, 4, 5, 6))
        if (isChangelogCheckpointingEnabled) {
          assert(changelogVersionsPresent(remoteDir) == Seq(2, 3, 4, 5, 6))
        }

        // Commit 1 more version to ensure that minVersionsToDelete constraint is satisfied
        db.load(6)
        db.commit()
        db.doMaintenance()
        // Verify that only one version is deleted because maxVersionsToDeletePerMaintenance = 1
        assert(snapshotVersionsPresent(remoteDir) == Seq(3, 4, 5, 6, 7))
        if (isChangelogCheckpointingEnabled) {
          assert(changelogVersionsPresent(remoteDir) == Seq(3, 4, 5, 6, 7))
        }
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(
    "RocksDB: purge version files with minVersionsToDelete < maxVersionsToDeletePerMaintenance",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      new File(remoteDir).delete() // to make sure that the directory gets created
      val conf = dbConf.copy(
        minVersionsToRetain = 3, minDeltasForSnapshot = 1, minVersionsToDelete = 1,
        maxVersionsToDeletePerMaintenance = 2)
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds) { db =>
        // Commit 5 versions
        // stale versions: (1, 2)
        // keep versions: (3, 4, 5)
        for (version <- 0 to 4) {
          // Should upload latest snapshot but not delete any files
          // since number of stale versions < minVersionsToDelete
          db.load(version)
          db.commit()
          db.doMaintenance()
        }

        // Commit 1 more version
        // stale versions: (1, 2, 3)
        // keep versions: (4, 5, 6)
        db.load(5)
        db.commit()

        // Checkpoint directory before maintenance
        // Verify that 2 oldest stale versions are deleted
        if (isChangelogCheckpointingEnabled) {
          assert(snapshotVersionsPresent(remoteDir) == Seq(3, 4, 5))
          assert(changelogVersionsPresent(remoteDir) == Seq(3, 4, 5, 6))
        } else {
          assert(snapshotVersionsPresent(remoteDir) == Seq(3, 4, 5, 6))
        }

        // Should delete stale versions for zip files and change log files
        // since number of stale versions >= minVersionsToDelete
        db.doMaintenance()

        // Checkpoint directory after maintenance
        // Verify that only one version is deleted since thats the only stale version left
        assert(snapshotVersionsPresent(remoteDir) == Seq(4, 5, 6))
        if (isChangelogCheckpointingEnabled) {
          assert(changelogVersionsPresent(remoteDir) == Seq(4, 5, 6))
        }

        // Commit 1 more version to ensure that minVersionsToDelete constraint is satisfied
        db.load(6)
        db.commit()
        db.doMaintenance()
        // Verify that only one version is deleted since thats the only stale version left
        assert(snapshotVersionsPresent(remoteDir) == Seq(5, 6, 7))
        if (isChangelogCheckpointingEnabled) {
          assert(changelogVersionsPresent(remoteDir) == Seq(5, 6, 7))
        }
      }
  }

  test("RocksDB: split maintenance methods upload snapshots and clean up separately") {
    val remoteDir = Utils.createTempDir().toString
    new File(remoteDir).delete()
    val conf = dbConf.copy(enableChangelogCheckpointing = true,
      minVersionsToRetain = 3, minDeltasForSnapshot = 1, minVersionsToDelete = 3)
    withDB(remoteDir, conf = conf) { db =>
      // Commit 5 versions, uploading snapshots after each via doSnapshotMaintenance.
      for (version <- 0 to 4) {
        db.load(version)
        db.put(version.toString, version.toString)
        db.commit()
        db.doSnapshotMaintenance()
      }
      assert(snapshotVersionsPresent(remoteDir) == (1 to 5))
      assert(changelogVersionsPresent(remoteDir) == (1 to 5))

      // Commit 1 more version without maintenance.
      // stale versions: (1, 2, 3), keep versions: (4, 5, 6)
      db.load(5)
      db.put("5", "5")
      db.commit()
      assert(snapshotVersionsPresent(remoteDir) == (1 to 5))
      assert(changelogVersionsPresent(remoteDir) == (1 to 6))

      // doSnapshotMaintenance should upload version 6 and not clean up.
      db.doSnapshotMaintenance()
      assert(snapshotVersionsPresent(remoteDir) == (1 to 6))
      assert(changelogVersionsPresent(remoteDir) == (1 to 6))

      // doCleanupMaintenance should delete stale versions (1, 2, 3) and not upload a snapshot.
      db.doCleanupMaintenance()
      assert(snapshotVersionsPresent(remoteDir) == Seq(4, 5, 6))
      assert(changelogVersionsPresent(remoteDir) == Seq(4, 5, 6))
    }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(
    "RocksDB: minDeltasForSnapshot",
    TestWithChangelogCheckpointingEnabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      new File(remoteDir).delete() // to make sure that the directory gets created
      val conf = dbConf.copy(enableChangelogCheckpointing = true, minDeltasForSnapshot = 3)
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
        for (version <- 0 to 1) {
          db.load(version, versionToUniqueId.get(version))
          db.commit()
          db.doMaintenance()
        }

        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1))
        } else {
          // Snapshot should not be created because minDeltasForSnapshot = 3
          assert(snapshotVersionsPresent(remoteDir) === Seq.empty)
        }

        assert(changelogVersionsPresent(remoteDir) == Seq(1, 2))
        db.load(2, versionToUniqueId.get(2))
        db.commit()
        db.doMaintenance()
        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1))
        } else {
          assert(snapshotVersionsPresent(remoteDir) === Seq(3))
        }

        for (version <- 3 to 7) {
          db.load(version, versionToUniqueId.get(version))
          db.commit()
          db.doMaintenance()
        }

        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1, 4, 7))
        } else {
          assert(snapshotVersionsPresent(remoteDir) === Seq(3, 6))
        }

        for (version <- 8 to 17) {
          db.load(version, versionToUniqueId.get(version))
          db.commit()
        }
        db.doMaintenance()

        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1, 4, 7, 16))
        } else {
          assert(snapshotVersionsPresent(remoteDir) === Seq(3, 6, 18))
        }
      }

      // pick up from the last snapshot and the next upload will be for version 21
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
        db.load(18, versionToUniqueId.get(18))
        db.commit()
        db.doMaintenance()

        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1, 4, 7, 16, 19))
        } else {
          assert(snapshotVersionsPresent(remoteDir) === Seq(3, 6, 18))
        }

        for (version <- 19 to 20) {
          db.load(version, versionToUniqueId.get(version))
          db.commit()
        }
        db.doMaintenance()

        if (colFamiliesEnabled) {
          assert(snapshotVersionsPresent(remoteDir) === Seq(1, 4, 7, 16, 19))
        } else {
          assert(snapshotVersionsPresent(remoteDir) === Seq(3, 6, 18, 21))
        }
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies("SPARK-45419: Do not reuse SST files" +
    " in different RocksDB instances",
    TestWithChangelogCheckpointingEnabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      val conf = dbConf.copy(minDeltasForSnapshot = 0, compactOnCommit = false)
      new File(remoteDir).delete() // to make sure that the directory gets created
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
        for (version <- 0 to 2) {
          db.load(version, versionToUniqueId.get(version))
          db.put(version.toString, version.toString)
          db.commit()
        }
        // upload snapshot 3.zip
        db.doMaintenance()
        // Roll back to version 1 and start to process data.
        for (version <- 1 to 3) {
          db.load(version, versionToUniqueId.get(version))
          db.put(version.toString, version.toString)
          db.commit()
        }
        // Upload snapshot 4.zip, should not reuse the SST files in 3.zip
        db.doMaintenance()
      }

      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
        // Open the db to verify that the state in 4.zip is no corrupted.
        db.load(4, versionToUniqueId.get(4))
      }
  }

  // A rocksdb instance with changelog checkpointing enabled should be able to load
  // an existing checkpoint without changelog.
  testWithStateStoreCheckpointIdsAndColumnFamilies(
    "RocksDB: changelog checkpointing backward compatibility",
    TestWithChangelogCheckpointingEnabled) { (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
    val remoteDir = Utils.createTempDir().toString
    new File(remoteDir).delete() // to make sure that the directory gets created
    val disableChangelogCheckpointingConf =
      dbConf.copy(enableChangelogCheckpointing = false, minVersionsToRetain = 30)
    val versionToUniqueId = new mutable.HashMap[Long, String]()
    withDB(remoteDir, conf = disableChangelogCheckpointingConf,
      useColumnFamilies = colFamiliesEnabled,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
      for (version <- 1 to 30) {
        db.load(version - 1, versionToUniqueId.get(version - 1))
        db.put(version.toString, version.toString)
        db.remove((version - 1).toString)
        db.commit()
      }
      assert(snapshotVersionsPresent(remoteDir) === (1 to 30))
    }

    // Now enable changelog checkpointing in a checkpoint created by a state store
    // that disable changelog checkpointing.
    val enableChangelogCheckpointingConf =
      dbConf.copy(enableChangelogCheckpointing = true, minVersionsToRetain = 30,
        minDeltasForSnapshot = 1)
    withDB(remoteDir, conf = enableChangelogCheckpointingConf,
      useColumnFamilies = colFamiliesEnabled,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
      for (version <- 1 to 30) {
        db.load(version, versionToUniqueId.get(version))
        assert(db.iterator().map(toStr).toSet === Set((version.toString, version.toString)))
      }
      for (version <- 30 to 60) {
        db.load(version - 1, versionToUniqueId.get(version - 1))
        db.put(version.toString, version.toString)
        db.remove((version - 1).toString)
        db.commit()
      }

      assert(snapshotVersionsPresent(remoteDir) === (1 to 30))
      assert(changelogVersionsPresent(remoteDir) === (30 to 60))
      for (version <- 1 to 60) {
        db.load(version, versionToUniqueId.get(version), readOnly = true)
        assert(db.iterator().map(toStr).toSet === Set((version.toString, version.toString)))
      }

      // recommit 60 to ensure that acquireLock is released for maintenance
      for (version <- 60 to 60) {
        db.load(version - 1, versionToUniqueId.get(version - 1))
        db.put(version.toString, version.toString)
        db.remove((version - 1).toString)
        db.commit()
      }
      // Check that snapshots and changelogs get purged correctly.
      db.doMaintenance()

      assert(snapshotVersionsPresent(remoteDir) === Seq(30, 60))
      if (enableStateStoreCheckpointIds) {
        // recommit version 60 creates another changelog file with different unique id
        assert(changelogVersionsPresent(remoteDir) === (30 to 60) :+ 60)
      } else {
        assert(changelogVersionsPresent(remoteDir) === (30 to 60))
      }

      // Verify the content of retained versions.
      if (enableStateStoreCheckpointIds && colFamiliesEnabled) {
        for (version <- 31 to 60) {
          db.load(version, readOnly = true)
          assert(db.iterator().map(toStr).toSet === Set((version.toString, version.toString)))
        }
      } else {
        for (version <- 30 to 60) {
          db.load(version, readOnly = true)
          assert(db.iterator().map(toStr).toSet === Set((version.toString, version.toString)))
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled("RocksDB Fault Tolerance: correctly handle when there " +
    "are multiple snapshot files for the same version") {
    val enableStateStoreCheckpointIds = true
    val useColumnFamily = true
    val remoteDir = Utils.createTempDir().toString
    new File(remoteDir).delete() // to make sure that the directory gets created
    val enableChangelogCheckpointingConf =
      dbConf.copy(enableChangelogCheckpointing = true, minVersionsToRetain = 20,
        minDeltasForSnapshot = 3)

    // Simulate when there are multiple snapshot files for the same version
    // The first DB writes to version 0 with uniqueId
    val versionToUniqueId1 = new mutable.HashMap[Long, String]()
    withDB(remoteDir, conf = enableChangelogCheckpointingConf,
      useColumnFamilies = useColumnFamily,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId1) { db =>
      db.load(0, versionToUniqueId1.get(0))
      db.put("a", "1") // write key a here
      db.commit()

      // Add some change log files after the snapshot
      for (version <- 2 to 5) {
        db.load(version - 1, versionToUniqueId1.get(version - 1))
        db.put(version.toString, version.toString) // update "1" -> "1", "2" -> "2", ...
        db.commit()
      }

      // doMaintenance uploads the snapshot
      db.doMaintenance()

      for (version <- 6 to 10) {
        db.load(version - 1, versionToUniqueId1.get(version - 1))
        db.put(version.toString, version.toString)
        db.commit()
      }
    }

    // versionToUniqueId1 should be non-empty, meaning the id is updated from rocksDB to the map
    assert(versionToUniqueId1.nonEmpty)

    // The second DB writes to version 0 with another uniqueId
    val versionToUniqueId2 = new mutable.HashMap[Long, String]()
    withDB(remoteDir, conf = enableChangelogCheckpointingConf,
      useColumnFamilies = useColumnFamily,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId2) { db =>
      db.load(0, versionToUniqueId2.get(0))
      db.put("b", "2") // write key b here
      db.commit()
      // Add some change log files after the snapshot
      for (version <- 2 to 5) {
        db.load(version - 1, versionToUniqueId2.get(version - 1))
        db.put(version.toString, (version + 1).toString) // update "1" -> "2", "2" -> "3", ...
        db.commit()
      }

      // doMaintenance uploads the snapshot
      db.doMaintenance()

      for (version <- 6 to 10) {
        db.load(version - 1, versionToUniqueId2.get(version - 1))
        db.put(version.toString, (version + 1).toString)
        db.commit()
      }
    }

    // versionToUniqueId2 should be non-empty, meaning the id is updated from rocksDB to the map
    assert(versionToUniqueId2.nonEmpty)

    // During a load() with linage from the first rocksDB,
    // the DB should load with data in the first db
    withDB(remoteDir, conf = enableChangelogCheckpointingConf,
      useColumnFamilies = useColumnFamily,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId1) { db =>
      db.load(10, versionToUniqueId1.get(10))
      assert(toStr(db.get("a")) === "1")
      for (version <- 2 to 10) {
        // first time we write version -> version
        // second time we write version -> version + 1
        // here since we are loading from the first db lineage, we should see version -> version
        assert(toStr(db.get(version.toString)) === version.toString)
      }
    }

    // During a load() with linage from the second rocksDB,
    // the DB should load with data in the second db
    withDB(remoteDir, conf = enableChangelogCheckpointingConf,
      useColumnFamilies = useColumnFamily,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId2) { db =>
      db.load(10, versionToUniqueId2.get(10))
      assert(toStr(db.get("b")) === "2")
      for (version <- 2 to 10) {
        // first time we write version -> version
        // second time we write version -> version + 1
        // here since we are loading from the second db lineage,
        // we should see version -> version + 1
        assert(toStr(db.get(version.toString)) === (version + 1).toString)
      }
    }
  }

  // A rocksdb instance with changelog checkpointing disabled should be able to load
  // an existing checkpoint with changelog.
  testWithStateStoreCheckpointIdsAndColumnFamilies(
    "RocksDB: changelog checkpointing forward compatibility",
    TestWithChangelogCheckpointingEnabled) { (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
    val remoteDir = Utils.createTempDir().toString
    new File(remoteDir).delete() // to make sure that the directory gets created
    val enableChangelogCheckpointingConf =
      dbConf.copy(enableChangelogCheckpointing = true, minVersionsToRetain = 20,
        minDeltasForSnapshot = 3)
    val versionToUniqueId = new mutable.HashMap[Long, String]()
    withDB(remoteDir, conf = enableChangelogCheckpointingConf,
      useColumnFamilies = colFamiliesEnabled,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
      for (version <- 1 to 30) {
        db.load(version - 1, versionToUniqueId.get(version - 1))
        db.put(version.toString, version.toString)
        db.remove((version - 1).toString)
        db.commit()
      }
    }

    // Now disable changelog checkpointing in a checkpoint created by a state store
    // that enable changelog checkpointing.
    val disableChangelogCheckpointingConf =
      dbConf.copy(enableChangelogCheckpointing = false, minVersionsToRetain = 20,
        minDeltasForSnapshot = 1)
    withDB(remoteDir, conf = disableChangelogCheckpointingConf,
      useColumnFamilies = colFamiliesEnabled,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
      for (version <- 1 to 30) {
        db.load(version, versionToUniqueId.get(version))
        assert(db.iterator().map(toStr).toSet === Set((version.toString, version.toString)))
      }

      for (version <- 31 to 60) {
        db.load(version - 1, versionToUniqueId.get(version - 1))
        db.put(version.toString, version.toString)
        db.remove((version - 1).toString)
        db.commit()
      }
      assert(changelogVersionsPresent(remoteDir) === (1 to 30))

      var result: Seq[Long] = if (colFamiliesEnabled) {
        Seq(1)
      } else {
        Seq.empty
      }

      (31 to 60).foreach { i =>
        result = result :+ i
      }
      assert(snapshotVersionsPresent(remoteDir) === result)
      for (version <- 1 to 60) {
        db.load(version, versionToUniqueId.get(version), readOnly = true)
        assert(db.iterator().map(toStr).toSet === Set((version.toString, version.toString)))
      }
      // Check that snapshots and changelogs get purged correctly.
      db.doMaintenance()
      assert(snapshotVersionsPresent(remoteDir) === (41 to 60))
      assert(changelogVersionsPresent(remoteDir) === Seq.empty)
      // Verify the content of retained versions.
      for (version <- 41 to 60) {
        db.load(version, versionToUniqueId.get(version), readOnly = true)
        assert(db.iterator().map(toStr).toSet === Set((version.toString, version.toString)))
      }
    }
  }

  testWithColumnFamilies(s"RocksDB: compression conf",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
    val remoteDir = Utils.createTempDir().toString
    new File(remoteDir).delete() // to make sure that the directory gets created

    val conf = RocksDBConf().copy(compression = "zstd")
    withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled) { db =>
      assert(db.rocksDbOptions.compressionType() == CompressionType.ZSTD_COMPRESSION)
    }

    // Test the default is LZ4
    withDB(remoteDir, conf = RocksDBConf().copy(), useColumnFamilies = colFamiliesEnabled) { db =>
      assert(db.rocksDbOptions.compressionType() == CompressionType.LZ4_COMPRESSION)
    }
  }

  testWithColumnFamilies(
    "RocksDB: test includesPrefix parameter during changelog replay",
    TestWithChangelogCheckpointingEnabled) { colFamiliesEnabled =>

    // Only test when column families are enabled, as the includesPrefix parameter
    // is only relevant in that case
    if (colFamiliesEnabled) {
      val remoteDir = Utils.createTempDir().toString
      val conf = dbConf.copy(minDeltasForSnapshot = 3, compactOnCommit = false)
      new File(remoteDir).delete() // to make sure that the directory gets created

      withDB(remoteDir, conf = conf, useColumnFamilies = true) { db =>
        // Create a test column family
        val testCfName = "test_cf"
        db.createColFamilyIfAbsent(testCfName, isInternal = false)
        assert(db.allColumnFamilyNames == Set(StateStore.DEFAULT_COL_FAMILY_NAME, testCfName))

        // Write initial data
        db.load(0)
        db.put("key1", "value1", StateStore.DEFAULT_COL_FAMILY_NAME)
        db.put("key2", "value2", testCfName)
        db.commit()

        // Get the encoded keys with column family prefixes
        val keyWithPrefix1 = getKeyWithPrefix(db, "key1", StateStore.DEFAULT_COL_FAMILY_NAME)
        val keyWithPrefix2 = getKeyWithPrefix(db, "key2", testCfName)

        // Pretend we're replaying changelog with already-prefixed keys
        // Throughout this test, we will load version 0 and the latest version
        // in order to ensure that the changelog files are read from and
        // replayed
        db.load(0)
        db.load(1)

        // Use the includesPrefix=true parameter with keys that already have prefixes
        db.put(keyWithPrefix1, "updated1", includesPrefix = true)
        db.put(keyWithPrefix2, "updated2", includesPrefix = true)
        db.commit()

        // Verify the updates were applied correctly
        db.load(0)
        db.load(2)
        assert(toStr(db.get("key1", StateStore.DEFAULT_COL_FAMILY_NAME)) === "updated1")
        assert(toStr(db.get("key2", testCfName)) === "updated2")

        // Test remove with includesPrefix
        db.remove(keyWithPrefix1, includesPrefix = true)
        db.remove(keyWithPrefix2, includesPrefix = true)
        db.commit()

        // Verify removals worked
        db.load(0)
        db.load(3)
        assert(db.get("key1", StateStore.DEFAULT_COL_FAMILY_NAME) === null)
        assert(db.get("key2", testCfName) === null)

        // Add back some data for testing merge operation
        db.put("merge_key", "base", StateStore.DEFAULT_COL_FAMILY_NAME)
        db.commit()

        // Get encoded key for merge test
        val mergeKeyWithPrefix = getKeyWithPrefix(
          db, "merge_key", StateStore.DEFAULT_COL_FAMILY_NAME)

        // Test merge with includesPrefix
        db.load(0)
        db.load(4)
        db.merge(mergeKeyWithPrefix, "appended", includesPrefix = true)
        db.commit()

        // Verify merge operation worked
        db.load(0)
        db.load(5)
        // SPARK-55131: new merge operation concatenates the strings without any separator
        assert(toStr(db.get("merge_key", StateStore.DEFAULT_COL_FAMILY_NAME)) === "baseappended")
      }
    }
  }

  // Helper method to get a key with column family prefix
  private def getKeyWithPrefix(db: RocksDB, key: String, cfName: String): Array[Byte] = {
    // This uses reflection to call the private encodeStateRowWithPrefix method
    val encodeMethod = classOf[RocksDB].getDeclaredMethod(
      "encodeStateRowWithPrefix",
      classOf[Array[Byte]],
      classOf[String]
    )
    encodeMethod.setAccessible(true)
    encodeMethod.invoke(db, key.getBytes, cfName).asInstanceOf[Array[Byte]]
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(
    "RocksDB: keyExists over 1000 random keys across CFs",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      new File(remoteDir).delete()

      val conf = dbConf.copy(compactOnCommit = false)
      withDB(
        remoteDir,
        conf = conf,
        useColumnFamilies = colFamiliesEnabled,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds) { db =>
        val totalPresent = 500
        val totalAbsent = 500

        // Generate present and absent keys using simple disjoint prefixes
        val presentKeysAll = (0 until totalPresent).map(i => s"present_$i")

        // Insert present keys
        db.load(0)
        // If column families are enabled, create a CF and use it uniformly (after load)
        val cfNameOpt =
          if (colFamiliesEnabled) {
            val cf = "test_cf_random"
            db.createColFamilyIfAbsent(cf, isInternal = false)
            Some(cf)
          } else {
            None
          }
        cfNameOpt match {
          case Some(cf) =>
            presentKeysAll.foreach { k => db.put(k, s"v_$k", cf) }
          case None =>
            presentKeysAll.foreach { k => db.put(k, s"v_$k") }
        }

        // Generate absent keys using a different prefix to avoid overlap
        val absentKeysAll = (0 until totalAbsent).map(i => s"absent_$i")

        // Validation helper to avoid duplication
        def validate(label: String): Unit = {
          cfNameOpt match {
            case Some(cf) =>
              presentKeysAll.foreach { k =>
                assert(db.keyExists(k, cf),
                  s"$label Expected keyExists(true) for present CF key $k")
              }
              absentKeysAll.foreach { k =>
                assert(!db.keyExists(k, cf),
                  s"$label Expected keyExists(false) for absent CF key $k")
              }
            case None =>
              presentKeysAll.foreach { k =>
                assert(db.keyExists(k),
                  s"$label Expected keyExists(true) for present default key $k")
              }
              absentKeysAll.foreach { k =>
                assert(!db.keyExists(k),
                  s"$label Expected keyExists(false) for absent default key $k")
              }
          }
        }

        // First check before commit
        validate("(pre-commit)")

        // Commit and re-check
        db.commit()
        validate("(post-commit)")
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(s"RocksDB: get, put, iterator, commit, load",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      def testOps(compactOnCommit: Boolean): Unit = {
        val remoteDir = Utils.createTempDir().toString
        new File(remoteDir).delete() // to make sure that the directory gets created

        val conf = RocksDBConf().copy(compactOnCommit = compactOnCommit)
        val versionToUniqueId = new mutable.HashMap[Long, String]()
        withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
          assert(db.get("a") === null)
          assert(iterator(db).isEmpty)

          db.put("a", "1")
          assert(toStr(db.get("a")) === "1")
          db.commit()
        }

        withDB(remoteDir, conf = conf, version = 0, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
          // version 0 can be loaded again
          assert(toStr(db.get("a")) === null)
          assert(iterator(db).isEmpty)
        }

        withDB(remoteDir, conf = conf, version = 1, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
          // version 1 data recovered correctly
          assert(toStr(db.get("a")) === "1")
          assert(db.iterator().map(toStr).toSet === Set(("a", "1")))

          // make changes but do not commit version 2
          db.put("b", "2")
          assert(toStr(db.get("b")) === "2")
          assert(db.iterator().map(toStr).toSet === Set(("a", "1"), ("b", "2")))
        }

        withDB(remoteDir, conf = conf, version = 1, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
          // version 1 data not changed
          assert(toStr(db.get("a")) === "1")
          assert(db.get("b") === null)
          assert(db.iterator().map(toStr).toSet === Set(("a", "1")))

          // commit version 2
          db.put("b", "2")
          assert(toStr(db.get("b")) === "2")
          db.commit()
          assert(db.iterator().map(toStr).toSet === Set(("a", "1"), ("b", "2")))
        }

        withDB(remoteDir, conf = conf, version = 1, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
          // version 1 data not changed
          assert(toStr(db.get("a")) === "1")
          assert(db.get("b") === null)
        }

        withDB(remoteDir, conf = conf, version = 2, useColumnFamilies = colFamiliesEnabled,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
          // version 2 can be loaded again
          assert(toStr(db.get("b")) === "2")
          assert(db.iterator().map(toStr).toSet === Set(("a", "1"), ("b", "2")))

          db.load(1, versionToUniqueId.get(1))
          assert(toStr(db.get("b")) === null)
          assert(db.iterator().map(toStr).toSet === Set(("a", "1")))
        }
      }

      for (compactOnCommit <- Seq(false, true)) {
        withClue(s"compactOnCommit = $compactOnCommit") {
          testOps(compactOnCommit)
        }
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies(s"RocksDB: handle commit failures and aborts",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val hadoopConf = new Configuration()
      hadoopConf.set(
        SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key,
        classOf[CreateAtomicTestManager].getName)
      val remoteDir = Utils.createTempDir().getAbsolutePath
      withDB(remoteDir, hadoopConf = hadoopConf, useColumnFamilies = colFamiliesEnabled,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds) { db =>
        // Disable failure of output stream and generate versions
        CreateAtomicTestManager.shouldFailInCreateAtomic = false
        for (version <- 1 to 10) {
          db.load(version - 1)
          db.put(version.toString, version.toString) // update "1" -> "1", "2" -> "2", ...
          db.commit()
        }
        val version10Data = (1L to 10).map(_.toString).map(x => x -> x).toSet

        // Fail commit for next version and verify that reloading resets the files
        CreateAtomicTestManager.shouldFailInCreateAtomic = true
        db.load(10)
        db.put("11", "11")
        intercept[IOException] {
          quietly {
            db.commit()
          }
        }
        assert(db.load(10, readOnly = true).iterator().map(toStr).toSet === version10Data)
        CreateAtomicTestManager.shouldFailInCreateAtomic = false

        // Abort commit for next version and verify that reloading resets the files
        db.load(10)
        db.put("11", "11")
        db.rollback()
        assert(db.load(10, readOnly = true).iterator().map(toStr).toSet === version10Data)
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies("RocksDB close tests - " +
    "close before doMaintenance",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      val conf = dbConf.copy(minDeltasForSnapshot = 1, compactOnCommit = false)
      new File(remoteDir).delete() // to make sure that the directory gets created
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds) { db =>
        db.load(0)
        db.put("foo", "bar")
        db.commit()
        // call close first and maintenance can be still be invoked in the context of the
        // maintenance task's thread pool
        db.close()
        db.doMaintenance()
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies("RocksDB close tests - " +
    "close after doMaintenance",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      val remoteDir = Utils.createTempDir().toString
      val conf = dbConf.copy(minDeltasForSnapshot = 1, compactOnCommit = false)
      new File(remoteDir).delete() // to make sure that the directory gets created
      withDB(remoteDir, conf = conf, useColumnFamilies = colFamiliesEnabled,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds) { db =>
        db.load(0)
        db.put("foo", "bar")
        db.commit()
        // maintenance can be invoked in the context of the maintenance task's thread pool
        // and close is invoked after that
        db.doMaintenance()
        db.close()
      }
  }

  testWithChangelogCheckpointingEnabled("RocksDB: Unsupported Operations" +
    " with Changelog Checkpointing") {
    val dfsRootDir = new File(Utils.createTempDir().getAbsolutePath + "/state/1/1")
    val fileManager = new RocksDBFileManager(
      dfsRootDir.getAbsolutePath, Utils.createTempDir(), hadoopConf)
    val changelogWriter = fileManager.getChangeLogWriter(1)
    assert(changelogWriter.version === 1)

    val ex = intercept[UnsupportedOperationException] {
      changelogWriter.merge("a", "1")
    }

    assert(ex.getMessage.contains("state changelog writer v1"))
  }

  testWithChangelogCheckpointingEnabled("RocksDBFileManager: " +
    "background snapshot upload doesn't acquire RocksDB instance lock") {
    // Create a custom ExecutionContext
    implicit val ec: ExecutionContext = ExecutionContext
      .fromExecutor(Executors.newSingleThreadExecutor())

    val remoteDir = Utils.createTempDir().toString
    val conf = dbConf.copy(lockAcquireTimeoutMs = 10000, minDeltasForSnapshot = 0)
    new File(remoteDir).delete() // to make sure that the directory gets created

    withDB(remoteDir, conf = conf) { db =>
      db.load(0)
      db.put("0", "0")
      db.commit()

      // Acquire lock
      db.load(1)
      db.put("1", "1")

      // Run doMaintenance in another thread
      val maintenanceFuture = Future {
        db.doMaintenance()
      }

      val timeout = 5.seconds

      // Ensure that maintenance task runs without being blocked by task thread
      ThreadUtils.awaitResult(maintenanceFuture, timeout)
      assert(snapshotVersionsPresent(remoteDir) == Seq(1))

      // Release lock
      db.commit()
    }
  }

  test("RocksDBFileManager: missing snapshot during load reports the available versions") {
    // Loading a snapshot version that has not been uploaded yet (e.g. the asynchronous
    // maintenance thread has not finished uploading it when reading state with
    // snapshotStartBatchId) should fail with a FileNotFoundException whose message lists the
    // snapshot/changelog files that ARE present, so intermittent failures in scheduled jobs are
    // diagnosable straight from the logs.
    val hadoopConf = new Configuration()
    val remoteDir = Utils.createTempDir().toString
    val fileManager = new RocksDBFileManager(remoteDir, Utils.createTempDir(), hadoopConf)
    val fileMapping = new RocksDBFileMapping()
    // Upload only snapshot version 1, leaving version 2 absent.
    saveCheckpointFiles(
      fileManager, Seq("001.sst" -> 10, "002.sst" -> 20), version = 1, numKeys = 10, fileMapping)

    val ex = intercept[FileNotFoundException] {
      fileManager.loadCheckpointFromDfs(2, Utils.createTempDir(), fileMapping)
    }
    assert(ex.getMessage.contains("Failed to load the snapshot file for version 2"))
    assert(ex.getMessage.contains("Files currently present"))
    // The version-1 snapshot that does exist must be surfaced in the diagnostic.
    assert(ex.getMessage.contains("snapshots=[1.zip]"))

    // Also cover the checkpointUniqueId (state checkpoint v2) path, which loads the snapshot via
    // fm.open instead of fs.open. The diagnostic should still fire and name the unique id.
    val v2RemoteDir = Utils.createTempDir().toString
    val v2FileManager = new RocksDBFileManager(v2RemoteDir, Utils.createTempDir(), hadoopConf)
    val v2FileMapping = new RocksDBFileMapping()
    val checkpointUniqueId = Some(java.util.UUID.randomUUID.toString)
    saveCheckpointFiles(
      v2FileManager, Seq("001.sst" -> 10), version = 1, numKeys = 10, v2FileMapping,
      checkpointUniqueId = checkpointUniqueId)

    val v2Ex = intercept[FileNotFoundException] {
      v2FileManager.loadCheckpointFromDfs(
        2, Utils.createTempDir(), v2FileMapping, checkpointUniqueId = checkpointUniqueId)
    }
    assert(v2Ex.getMessage.contains("Failed to load the snapshot file for version 2"))
    assert(v2Ex.getMessage.contains(s"checkpointUniqueId=${checkpointUniqueId.get}"))
    assert(v2Ex.getMessage.contains("Files currently present"))
    // The version-1 snapshot that does exist (named with the unique id) must be surfaced.
    assert(v2Ex.getMessage.contains(s"1_${checkpointUniqueId.get}.zip"))
  }

  testWithChangelogCheckpointingEnabled("RocksDBFileManager: read and write changelog") {
    val dfsRootDir = new File(Utils.createTempDir().getAbsolutePath + "/state/1/1")
    val fileManager = new RocksDBFileManager(
      dfsRootDir.getAbsolutePath, Utils.createTempDir(), hadoopConf)
    val changelogWriter = fileManager.getChangeLogWriter(1)
    assert(changelogWriter.version === 1)

    (1 to 5).foreach(i => changelogWriter.put(i.toString, i.toString))
    (2 to 4).foreach(j => changelogWriter.delete(j.toString))

    changelogWriter.commit()
    val changelogReader = fileManager.getChangelogReader(1)
    assert(changelogReader.version === 1)
    val entries = changelogReader.toSeq
    val expectedEntries = (1 to 5).map { i =>
      (RecordType.PUT_RECORD, i.toString.getBytes,
        i.toString.getBytes, StateStore.DEFAULT_COL_FAMILY_NAME)
    } ++ (2 to 4).map { j =>
      (RecordType.DELETE_RECORD, j.toString.getBytes,
        null, StateStore.DEFAULT_COL_FAMILY_NAME)
    }

    assert(entries.size == expectedEntries.size)
    entries.zip(expectedEntries).map{
      case (e1, e2) => assert(e1._1 === e2._1 && e1._2 === e2._2 && e1._3 === e2._3)
    }

    changelogReader.closeIfNeeded()
  }

  testWithChangelogCheckpointingEnabled("RocksDBFileManager: StateStoreChangelogReaderFactory " +
    "edge case") {
    val dfsRootDir = new File(Utils.createTempDir().getAbsolutePath + "/state/1/1")
    val fileManager = new RocksDBFileManager(
      dfsRootDir.getAbsolutePath, Utils.createTempDir(), hadoopConf)

    val checkpointUniqueId = Some(java.util.UUID.randomUUID.toString)
    val lineage: Array[LineageItem] = Array(
      LineageItem(1, java.util.UUID.randomUUID.toString),
      LineageItem(2, java.util.UUID.randomUUID.toString),
      LineageItem(3, java.util.UUID.randomUUID.toString)
    )

    // Create a v1 writer
    val changelogWriterV1 = fileManager.getChangeLogWriter(101)
    assert(changelogWriterV1.version === 1)
    changelogWriterV1.commit() // v1 with empty content

    val changelogReaderV1 = fileManager.getChangelogReader(101)
    assert(changelogReaderV1.version === 1) // getChangelogReader should return a v1 reader
    changelogReaderV1.closeIfNeeded()

    // Create a v2 writer
    val changelogWriterV2 = fileManager.getChangeLogWriter(102, useColumnFamilies = true)
    assert(changelogWriterV2.version === 2)
    changelogWriterV2.commit() // v2 with empty content

    val changelogReaderV2 = fileManager.getChangelogReader(102)
    assert(changelogReaderV2.version === 2) // getChangelogReader should return a v2 reader
    changelogReaderV2.closeIfNeeded()

    // Create a v3 writer
    val changelogWriterV3 = fileManager.getChangeLogWriter(
      103, useColumnFamilies = false, checkpointUniqueId, Some(lineage))
    assert(changelogWriterV3.version === 3)
    changelogWriterV3.commit() // v1 with empty content

    val changelogReaderV3 = fileManager.getChangelogReader(
      103, checkpointUniqueId = checkpointUniqueId)
    assert(changelogReaderV3.version === 3) // getChangelogReader should return a v3 reader
    assert(changelogReaderV3.lineage sameElements lineage)
    changelogReaderV3.closeIfNeeded()

    // Create a v4 writer
    val changelogWriterV4 = fileManager.getChangeLogWriter(
      104, useColumnFamilies = true, checkpointUniqueId, Some(lineage))
    assert(changelogWriterV4.version === 4)
    changelogWriterV4.commit() // v1 with empty content

    val changelogReaderV4 = fileManager.getChangelogReader(
      104, checkpointUniqueId = checkpointUniqueId)
    assert(changelogReaderV4.version === 4) // getChangelogReader should return a v4 reader
    assert(changelogReaderV4.lineage sameElements lineage)
    changelogReaderV4.closeIfNeeded()
  }

  testWithChangelogCheckpointingEnabled("RocksDBFileManager: changelog reader / writer " +
    "failure cases") {
    val dfsRootDir = new File(Utils.createTempDir().getAbsolutePath + "/state/1/1")
    val fileManager = new RocksDBFileManager(
      dfsRootDir.getAbsolutePath, Utils.createTempDir(), hadoopConf)
    // Failure case 1: reader writer version mismatch
    // Create a v1 writer
    val changelogWriterV1 = fileManager.getChangeLogWriter(101)
    assert(changelogWriterV1.version === 1)

    (1 to 5).foreach(i => changelogWriterV1.put(i.toString, i.toString))
    (2 to 4).foreach(j => changelogWriterV1.delete(j.toString))

    changelogWriterV1.commit()
    // Success case, when reading from the same file, a V1 reader should be constructed.
    val changelogReaderV1 = fileManager.getChangelogReader(101)
    assert(changelogReaderV1.version === 1)
    changelogReaderV1.closeIfNeeded()

    // Failure case, force creating a V3 reader.
    val dfsChangelogFile = PrivateMethod[Path](Symbol("dfsChangelogFile"))
    val codec = PrivateMethod[CompressionCodec](Symbol("codec"))
    var changelogFile = fileManager invokePrivate dfsChangelogFile(101L, None)
    val compressionCodec = fileManager invokePrivate codec()
    val fm = CheckpointFileManager.create(new Path(dfsRootDir.getAbsolutePath), new Configuration)
    val e = intercept[AssertionError] {
      new StateStoreChangelogReaderV3(fm, changelogFile, compressionCodec)
    }
    assert(e.getMessage.contains("Changelog version mismatch"))

    changelogFile = fileManager invokePrivate dfsChangelogFile(1L, None)
    // Failure case 2: readerFactory throw when reading from ckpt built in future Spark version
    // Create a v101 writer
    val changelogWriter = new TestStateStoreChangelogWriterV101(
      fm, changelogFile, compressionCodec)
    assert(changelogWriter.version === 101)

    changelogWriter.commit()

    // Failure case, force creating a V3 reader.
    val ex = intercept[SparkException] {
      fileManager.getChangelogReader(1)
    }
    checkError(
      ex,
      condition = "CANNOT_LOAD_STATE_STORE.INVALID_CHANGE_LOG_READER_VERSION",
      parameters = Map("version" -> 101.toString)
    )
    assert(ex.getMessage.contains("please upgrade your Spark"))
  }

  testWithChangelogCheckpointingEnabled("RocksDBFileManager: read and write changelog " +
      "with state checkpoint id enabled") {
    val dfsRootDir = new File(Utils.createTempDir().getAbsolutePath + "/state/1/1")
    val fileManager = new RocksDBFileManager(
      dfsRootDir.getAbsolutePath, Utils.createTempDir(), hadoopConf)
    val checkpointUniqueId = Some(java.util.UUID.randomUUID.toString)
    val lineage: Array[LineageItem] = Array(
      LineageItem(1, java.util.UUID.randomUUID.toString),
      LineageItem(2, java.util.UUID.randomUUID.toString),
      LineageItem(3, java.util.UUID.randomUUID.toString)
    )
    val changelogWriter = fileManager.getChangeLogWriter(
      3, useColumnFamilies = false, checkpointUniqueId, Some(lineage))
    assert(changelogWriter.version === 3)

    (1 to 5).foreach(i => changelogWriter.put(i.toString, i.toString))
    (2 to 4).foreach(j => changelogWriter.delete(j.toString))

    changelogWriter.commit()
    val changelogReader = fileManager.getChangelogReader(3, checkpointUniqueId)
    assert(changelogReader.version === 3)
    assert(changelogReader.lineage sameElements lineage)
    val entries = changelogReader.toSeq
    val expectedEntries = (1 to 5).map { i =>
      (RecordType.PUT_RECORD, i.toString.getBytes,
        i.toString.getBytes, StateStore.DEFAULT_COL_FAMILY_NAME)
    } ++ (2 to 4).map { j =>
      (RecordType.DELETE_RECORD, j.toString.getBytes,
        null, StateStore.DEFAULT_COL_FAMILY_NAME)
    }

    assert(entries.size == expectedEntries.size)
    entries.zip(expectedEntries).map{
      case (e1, e2) => assert(e1._1 === e2._1 && e1._2 === e2._2 && e1._3 === e2._3)
    }

    changelogReader.closeIfNeeded()
  }

  testWithChangelogCheckpointingDisabled("Verify non empty files during zip file upload") {
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      withDB(remoteDir) { db =>
        // create an empty snapshot should succeed
        db.load(0)
        db.commit() // empty snapshot
        assert(new File(remoteDir, "1.zip").exists())

        // snapshot with only 1 key should succeed
        db.load(1)
        db.put("a", "1")
        db.commit()
        assert(new File(remoteDir, "2.zip").exists())
      }
    }

    // Now create snapshot with an empty file
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val fileManager = new RocksDBFileManager(
        remoteDir, Utils.createTempDir(), hadoopConf)
        // file name -> size
      val ckptFiles = Seq(
        "archive/00002.log" -> 0, // not included in the zip
        "archive/00003.log" -> 10,
        "001.sst" -> 10,
        "002.sst" -> 20,
        "empty-file" -> 0
      )
      // Should throw exception
      val ex = intercept[SparkException] {
        saveCheckpointFiles(fileManager, ckptFiles, version = 1,
          numKeys = 10, new RocksDBFileMapping(),
          verifyNonEmptyFilesInZip = true)
      }

      checkError(
        exception = ex,
        condition = "STATE_STORE_UNEXPECTED_EMPTY_FILE_IN_ROCKSDB_ZIP",
        parameters = Map(
          "fileName" -> "empty-file",
          "zipFileName" -> s"$remoteDir/1.zip"))

      // Shouldn't throw exception if disabled
      saveCheckpointFiles(fileManager, ckptFiles, version = 1,
        numKeys = 10, new RocksDBFileMapping(),
        verifyNonEmptyFilesInZip = false)
    }
  }

  testWithChangelogCheckpointingEnabled(
    "RocksDBFileManager: read and write v2 changelog with default col family") {
    val dfsRootDir = new File(Utils.createTempDir().getAbsolutePath + "/state/1/1")
    val fileManager = new RocksDBFileManager(
      dfsRootDir.getAbsolutePath, Utils.createTempDir(), hadoopConf)
    val changelogWriter = fileManager.getChangeLogWriter(1, useColumnFamilies = true)
    assert(changelogWriter.version === 2)
    (1 to 5).foreach { i =>
      changelogWriter.put(i.toString, i.toString)
    }
    (1 to 5).foreach { i =>
      changelogWriter.merge(i.toString, i.toString)
    }

    (2 to 4).foreach { j =>
      changelogWriter.delete(j.toString)
    }

    changelogWriter.commit()
    val changelogReader = fileManager.getChangelogReader(1)
    assert(changelogReader.version === 2)
    val entries = changelogReader.toSeq
    val expectedEntries = (1 to 5).map { i =>
      (RecordType.PUT_RECORD, i.toString.getBytes, i.toString.getBytes)
    } ++ (1 to 5).map { i =>
      (RecordType.MERGE_RECORD, i.toString.getBytes, i.toString.getBytes)
    } ++ (2 to 4).map { j =>
      (RecordType.DELETE_RECORD, j.toString.getBytes, null)
    }

    assert(entries.size == expectedEntries.size)
    entries.zip(expectedEntries).map{
      case (e1, e2) => assert(e1._1 === e2._1 && e1._2 === e2._2 && e1._3 === e2._3)
    }

    changelogReader.closeIfNeeded()
  }

  testWithChangelogCheckpointingEnabled("RocksDBFileManager: read and write v2 changelog with " +
      "default col family and state checkpoint id enabled") {
    val dfsRootDir = new File(Utils.createTempDir().getAbsolutePath + "/state/1/1")
    val fileManager = new RocksDBFileManager(
      dfsRootDir.getAbsolutePath, Utils.createTempDir(), hadoopConf)
    val checkpointUniqueId = Some(java.util.UUID.randomUUID.toString)
    val lineage: Array[LineageItem] = Array(
      LineageItem(1, java.util.UUID.randomUUID.toString),
      LineageItem(2, java.util.UUID.randomUUID.toString),
      LineageItem(3, java.util.UUID.randomUUID.toString)
    )
    val changelogWriter = fileManager.getChangeLogWriter(
      1, useColumnFamilies = true, checkpointUniqueId, Some(lineage))
    assert(changelogWriter.version === 4)
    (1 to 5).foreach { i =>
      changelogWriter.put(i.toString, i.toString)
    }
    (1 to 5).foreach { i =>
      changelogWriter.merge(i.toString, i.toString)
    }

    (2 to 4).foreach { j =>
      changelogWriter.delete(j.toString)
    }

    changelogWriter.commit()
    val changelogReader = fileManager.getChangelogReader(1, checkpointUniqueId)
    assert(changelogReader.version === 4)
    assert(changelogReader.lineage sameElements lineage)
    val entries = changelogReader.toSeq
    val expectedEntries = (1 to 5).map { i =>
      (RecordType.PUT_RECORD, i.toString.getBytes, i.toString.getBytes)
    } ++ (1 to 5).map { i =>
      (RecordType.MERGE_RECORD, i.toString.getBytes, i.toString.getBytes)
    } ++ (2 to 4).map { j =>
      (RecordType.DELETE_RECORD, j.toString.getBytes, null)
    }

    assert(entries.size == expectedEntries.size)
    entries.zip(expectedEntries).map{
      case (e1, e2) => assert(e1._1 === e2._1 && e1._2 === e2._2 && e1._3 === e2._3)
    }

    changelogReader.closeIfNeeded()
  }

  testWithColumnFamilies("RocksDBFileManager: create init dfs directory with " +
    s"unknown number of keys",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
    val dfsRootDir = new File(Utils.createTempDir().getAbsolutePath + "/state/1/1")
    try {
      val verificationDir = Utils.createTempDir().getAbsolutePath
      val fileManager = new RocksDBFileManager(
        dfsRootDir.getAbsolutePath, Utils.createTempDir(), hadoopConf)
      // Save a version of empty checkpoint files
      val cpFiles = Seq()
      generateFiles(verificationDir, cpFiles)
      assert(!dfsRootDir.exists())
      val fileMapping = new RocksDBFileMapping
      saveCheckpointFiles(fileManager, cpFiles, version = 1,
        numKeys = -1, fileMapping)
      // The dfs root dir is created even with unknown number of keys
      assert(dfsRootDir.exists())
      loadAndVerifyCheckpointFiles(fileManager, verificationDir, version = 1, Nil, -1, fileMapping)
    } finally {
      Utils.deleteRecursively(dfsRootDir)
    }
  }

  testWithChangelogCheckpointingEnabled("RocksDB: ensure that changelog files are written " +
    "and snapshots uploaded optionally with changelog format v2") {
    withTempDir { dir =>
      val remoteDir = Utils.createTempDir().toString
      val conf = dbConf.copy(minDeltasForSnapshot = 5, compactOnCommit = false)
      new File(remoteDir).delete() // to make sure that the directory gets created
      withDB(remoteDir, conf = conf, useColumnFamilies = true) { db =>
        db.createColFamilyIfAbsent("test", isInternal = false)
        db.load(0)
        db.put("a", "1")
        db.put("b", "2")
        db.commit()
        assert(changelogVersionsPresent(remoteDir) == Seq(1))
        assert(snapshotVersionsPresent(remoteDir) == Seq(1))

        db.load(1)
        db.put("a", "3")
        db.put("c", "4")
        db.commit()

        assert(changelogVersionsPresent(remoteDir) == Seq(1, 2))
        assert(snapshotVersionsPresent(remoteDir) == Seq(1))

        db.removeColFamilyIfExists("test")
        db.load(2)
        db.remove("a")
        db.put("d", "5")
        db.commit()
        assert(changelogVersionsPresent(remoteDir) == Seq(1, 2, 3))
        assert(snapshotVersionsPresent(remoteDir) == Seq(1, 3))

        db.load(3)
        db.put("e", "6")
        db.remove("b")
        db.commit()
        assert(changelogVersionsPresent(remoteDir) == Seq(1, 2, 3, 4))
        assert(snapshotVersionsPresent(remoteDir) == Seq(1, 3))
      }
    }
  }

  private def testMergeWithOperatorVersions(testName: String)(testFn: Int => Unit): Unit = {
    RocksDBConf.MERGE_OPERATOR_VALID_VERSIONS.foreach { version =>
      test(testName + s" - merge operator version $version") {
        withSQLConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key -> version.toString) {
          testFn(version)
        }
      }
    }
  }

  private def expectedResultForMerge(inputs: Seq[String], mergeOperatorVersion: Int): String = {
    mergeOperatorVersion match {
      case 1 => inputs.mkString(",")
      case 2 => inputs.mkString("")
    }
  }

  testMergeWithOperatorVersions("put then merge") { version =>
    withTempDir { dir =>
      // minDeltasForSnapshot being 5 ensures that only changelog files are created
      // for the 3 commits below
      val conf = dbConf.copy(minDeltasForSnapshot = 5, compactOnCommit = false)
      withDB(dir.getCanonicalPath, conf = conf, useColumnFamilies = true) { db =>
        db.load(0)
        db.put("a", "1")
        db.merge("a", "2")
        db.commit()

        db.load(1)
        db.merge("a", "3")
        db.commit()

        db.load(2)
        db.remove("a")
        db.commit()

        db.load(1)
        val expectedValue = expectedResultForMerge(Seq("1", "2"), version)
        assert(new String(db.get("a")) === expectedValue)
        assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue)))

        db.load(2)
        val expectedValue2 = expectedResultForMerge(Seq("1", "2", "3"), version)
        assert(new String(db.get("a")) === expectedValue2)
        assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue2)))

        db.load(3)
        assert(db.get("a") === null)
        assert(db.iterator().isEmpty)
      }
    }
  }

  test("blind merge without put against non-existence key with operator version 2") {
    withSQLConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key -> "2") {
      withTempDir { dir =>
        // minDeltasForSnapshot being 5 ensures that only changelog files are created
        // for the 3 commits below
        val conf = dbConf.copy(minDeltasForSnapshot = 5, compactOnCommit = false)
        withDB(dir.getCanonicalPath, conf = conf, useColumnFamilies = true) { db =>
          db.load(0)
          // We don't put "a" first here, we call merge against non-existence key
          // Note that this is only safe with merge operator version 2 - in version 1, reader side
          // can't distinguish the case where the first byte starts with the size of element, or
          // delimiter. Merge operator version 2 concatenates the values directly without delimiter
          // so that the reader side does not need to distinguish the two cases.
          db.merge("a", "1")
          db.merge("a", "2")
          db.commit()

          db.load(1)
          db.remove("a")
          db.commit()

          db.load(2)
          db.merge("a", "3")
          db.merge("a", "4")
          db.commit()

          db.load(1)
          val expectedValue = "12"
          assert(new String(db.get("a")) === expectedValue)
          assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue)))

          db.load(2)
          assert(db.get("a") === null)
          assert(db.iterator().isEmpty)

          db.load(3)
          val expectedValue2 = "34"
          assert(new String(db.get("a")) === expectedValue2)
          assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue2)))
        }
      }
    }
  }

  testMergeWithOperatorVersions("putList then mergeList") { version =>
    withTempDir { dir =>
      // minDeltasForSnapshot being 5 ensures that only changelog files are created
      // for the 3 commits below
      val conf = dbConf.copy(minDeltasForSnapshot = 5, compactOnCommit = false)
      withDB(dir.getCanonicalPath, conf = conf, useColumnFamilies = true) { db =>
        db.load(0)
        db.putList("a", Seq("1", "2").map(_.getBytes).toList)
        db.mergeList("a", Seq("3", "4").map(_.getBytes).toList)
        db.commit()

        db.load(1)
        db.mergeList("a", Seq("5", "6").map(_.getBytes).toList)
        db.commit()

        db.load(2)
        db.remove("a")
        db.commit()

        db.load(3)
        db.putList("a", Seq("7", "8", "9").map(_.getBytes).toList)
        db.commit()

        db.load(4)
        db.putList("a", Seq("10", "11").map(_.getBytes).toList)
        db.commit()

        db.load(1)
        val expectedValue = expectedResultForMerge(Seq("1", "2", "3", "4"), version)
        assert(new String(db.get("a")) === expectedValue)
        assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue)))

        db.load(2)
        val expectedValue2 = expectedResultForMerge(Seq("1", "2", "3", "4", "5", "6"), version)
        assert(new String(db.get("a")) === expectedValue2)
        assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue2)))

        db.load(3)
        assert(db.get("a") === null)
        assert(db.iterator().isEmpty)

        db.load(4)
        val expectedValue3 = expectedResultForMerge(Seq("7", "8", "9"), version)
        assert(new String(db.get("a")) === expectedValue3)
        assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue3)))

        db.load(5)
        val expectedValue4 = expectedResultForMerge(Seq("10", "11"), version)
        assert(new String(db.get("a")) === expectedValue4)
        assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue4)))
      }
    }
  }

  test("blind mergeList without putList against non-existence key with operator version 2") {
    withSQLConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key -> "2") {
      withTempDir { dir =>
        // minDeltasForSnapshot being 5 ensures that only changelog files are created
        // for the 3 commits below
        val conf = dbConf.copy(minDeltasForSnapshot = 5, compactOnCommit = false)
        withDB(dir.getCanonicalPath, conf = conf, useColumnFamilies = true) { db =>
          db.load(0)
          // We don't putList ("a", "b") first here, we call mergeList against non-existence key
          // Note that this is only safe with merge operator version 2, the same reason we
          // described in the prior test.
          db.mergeList("a", Seq("1", "2").map(_.getBytes).toList)
          db.mergeList("a", Seq("3", "4").map(_.getBytes).toList)
          db.commit()

          db.load(1)
          db.remove("a")
          db.commit()

          db.load(2)
          db.mergeList("a", Seq("5").map(_.getBytes).toList)
          db.mergeList("a", Seq("6", "7", "8").map(_.getBytes).toList)
          db.commit()

          db.load(1)
          val expectedValue = "1234"
          assert(new String(db.get("a")) === expectedValue)
          assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue)))

          db.load(2)
          assert(db.get("a") === null)
          assert(db.iterator().isEmpty)

          db.load(3)
          val expectedValue2 = "5678"
          assert(new String(db.get("a")) === expectedValue2)
          assert(db.iterator().map(toStr).toSet === Set(("a", expectedValue2)))
        }
      }
    }
  }

  test("merge operator version validation") {
    // Validation happens at SQLConf level
    val ex = intercept[SparkIllegalArgumentException] {
      withSQLConf(SQLConf.STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION.key -> "99") {
        // This should fail before we get here
      }
    }
    assert(ex.getMessage.contains("Must be 1 or 2"))
    assert(ex.getMessage.contains("99"))
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies("RocksDBFileManager: delete orphan files",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
    withTempDir { dir =>
      val dfsRootDir = dir.getAbsolutePath
      // Use 2 file managers here to emulate concurrent execution
      // that checkpoint the same version of state
      val fileManager = new RocksDBFileManager(
        dfsRootDir, Utils.createTempDir(), hadoopConf)
      val rocksDBFileMapping = new RocksDBFileMapping()
      val fileManager_ = new RocksDBFileManager(
        dfsRootDir, Utils.createTempDir(), hadoopConf)
      val sstDir = s"$dfsRootDir/SSTs"
      def numRemoteSSTFiles: Int = listFiles(sstDir).length
      val logDir = s"$dfsRootDir/logs"
      def numRemoteLogFiles: Int = listFiles(logDir).length

      // Save a version of checkpoint files
      val cpFiles1 = Seq(
        "001.sst" -> 10,
        "002.sst" -> 20,
        "other-file1" -> 100,
        "other-file2" -> 200,
        "archive/00001.log" -> 1000,
        "archive/00002.log" -> 2000
      )
      val uuid = enableStateStoreCheckpointIds match {
        case false => None
        case true => Some(UUID.randomUUID().toString)
      }
      saveCheckpointFiles(fileManager, cpFiles1, version = 1,
        numKeys = 101, rocksDBFileMapping,
        numInternalKeys = 0, uuid)
      assert(fileManager.getLatestVersion() === 1)
      assert(numRemoteSSTFiles == 2) // 2 sst files copied
      assert(numRemoteLogFiles == 2)

      // Overwrite version 1, previous sst and log files will become orphan
      val cpFiles1_ = Seq(
        "001.sst" -> 10,
        "002.sst" -> 20,
        "other-file1" -> 100,
        "other-file2" -> 200,
        "archive/00002.log" -> 1000,
        "archive/00003.log" -> 2000
      )
      saveCheckpointFiles(fileManager_, cpFiles1_, version = 1,
        numKeys = 101, new RocksDBFileMapping(),
        numInternalKeys = 0, uuid)
      assert(fileManager_.getLatestVersion() === 1)
      assert(numRemoteSSTFiles == 4)
      assert(numRemoteLogFiles == 4)

      // For orphan files cleanup test, add a sleep between 2 checkpoints.
      // We use file modification timestamp to find orphan files older than
      // any tracked files. Some file systems has timestamps in second precision.
      // Sleeping for 1.5s makes sure files from different versions has different timestamps.
      Thread.sleep(1500)
      // Save a version of checkpoint files
      val cpFiles2 = Seq(
        "003.sst" -> 10,
        "004.sst" -> 20,
        "other-file1" -> 100,
        "other-file2" -> 200,
        "archive/00004.log" -> 1000,
        "archive/00005.log" -> 2000
      )
      saveCheckpointFiles(fileManager_, cpFiles2,
        version = 2, numKeys = 121, new RocksDBFileMapping(),
        numInternalKeys = 0, uuid)
      fileManager_.deleteOldVersions(1)
      assert(numRemoteSSTFiles <= 4) // delete files recorded in 1.zip
      assert(numRemoteLogFiles <= 5) // delete files recorded in 1.zip and orphan 00001.log

      Thread.sleep(1500)
      // Save a version of checkpoint files
      val cpFiles3 = Seq(
        "005.sst" -> 10,
        "other-file1" -> 100,
        "other-file2" -> 200,
        "archive/00006.log" -> 1000,
        "archive/00007.log" -> 2000
      )
      saveCheckpointFiles(fileManager_, cpFiles3,
        version = 3, numKeys = 131, new RocksDBFileMapping(),
        numInternalKeys = 0, uuid)
      assert(fileManager_.getLatestVersion() === 3)
      fileManager_.deleteOldVersions(1)
      assert(numRemoteSSTFiles == 1)
      assert(numRemoteLogFiles == 2)
    }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies("RocksDBFileManager: don't delete " +
    s"orphan files when there is only 1 version",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
    withTempDir { dir =>
      val dfsRootDir = dir.getAbsolutePath
      val fileManager = new RocksDBFileManager(
        dfsRootDir, Utils.createTempDir(), hadoopConf)
      (new File(dfsRootDir, "SSTs")).mkdir()
      (new File(dfsRootDir, "logs")).mkdir()

      val sstDir = s"$dfsRootDir/SSTs"
      def numRemoteSSTFiles: Int = listFiles(sstDir).length

      val logDir = s"$dfsRootDir/logs"
      def numRemoteLogFiles: Int = listFiles(logDir).length

      new File(sstDir, "orphan.sst").createNewFile()
      new File(logDir, "orphan.log").createNewFile()

      Thread.sleep(1500)
      // Save a version of checkpoint files
      val cpFiles1 = Seq(
        "001.sst" -> 10,
        "002.sst" -> 20,
        "other-file1" -> 100,
        "other-file2" -> 200,
        "archive/00001.log" -> 1000,
        "archive/00002.log" -> 2000
      )
      val rocksDBFileMapping = new RocksDBFileMapping()
      val uuid = if (enableStateStoreCheckpointIds) {
        Some(UUID.randomUUID().toString)
      } else {
        None
      }

      saveCheckpointFiles(
        fileManager, cpFiles1, version = 1, numKeys = 101, rocksDBFileMapping,
        numInternalKeys = 0, uuid)
      fileManager.deleteOldVersions(1)
      // Should not delete orphan files even when they are older than all existing files
      // when there is only 1 version.
      assert(numRemoteSSTFiles == 3)
      assert(numRemoteLogFiles == 3)

      Thread.sleep(1500)
      // Save a version of checkpoint files
      val cpFiles2 = Seq(
        "003.sst" -> 10,
        "004.sst" -> 20,
        "other-file1" -> 100,
        "other-file2" -> 200,
        "archive/00003.log" -> 1000,
        "archive/00004.log" -> 2000
      )
      saveCheckpointFiles(
        fileManager, cpFiles2, version = 2, numKeys = 101, rocksDBFileMapping,
        numInternalKeys = 0, uuid)
      assert(numRemoteSSTFiles == 5)
      assert(numRemoteLogFiles == 5)
      fileManager.deleteOldVersions(1)
      // Orphan files should be deleted now.
      assert(numRemoteSSTFiles == 2)
      assert(numRemoteLogFiles == 2)
    }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies("RocksDBFileManager: upload only " +
    "new immutable files",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
      withTempDir { dir =>
        val dfsRootDir = dir.getAbsolutePath
        val verificationDir = Utils.createTempDir().getAbsolutePath // local dir to load checkpoints
        val fileManager = new RocksDBFileManager(
          dfsRootDir, Utils.createTempDir(), hadoopConf)
        val sstDir = s"$dfsRootDir/SSTs"
        def numRemoteSSTFiles: Int = listFiles(sstDir).length
        val logDir = s"$dfsRootDir/logs"
        def numRemoteLogFiles: Int = listFiles(logDir).length
        val fileMapping = new RocksDBFileMapping

        // Verify behavior before any saved checkpoints
        assert(fileManager.getLatestVersion() === 0)

        // Try to load incorrect versions
        intercept[FileNotFoundException] {
          fileManager.loadCheckpointFromDfs(1, Utils.createTempDir(), fileMapping)
        }

        // Save a version of checkpoint files
        val cpFiles1 = Seq(
          "sst-file1.sst" -> 10,
          "sst-file2.sst" -> 20,
          "other-file1" -> 100,
          "other-file2" -> 200,
          "archive/00001.log" -> 1000,
          "archive/00002.log" -> 2000
        )

        val uuid = if (enableStateStoreCheckpointIds) {
          Some(UUID.randomUUID().toString)
        } else {
          None
        }

        saveCheckpointFiles(
          fileManager, cpFiles1, version = 1, numKeys = 101, fileMapping, numInternalKeys = 0,
          uuid)
        assert(fileManager.getLatestVersion() === 1)
        assert(numRemoteSSTFiles == 2) // 2 sst files copied
        assert(numRemoteLogFiles == 2) // 2 log files copied

        // Load back the checkpoint files into another local dir with existing files and verify
        generateFiles(verificationDir, Seq(
          "sst-file1.sst" -> 11, // files with same name but different sizes, should get overwritten
          "other-file1" -> 101,
          "archive/00001.log" -> 1001,
          "random-sst-file.sst" -> 100, // unnecessary files, should get deleted
          "random-other-file" -> 9,
          "00005.log" -> 101,
          "archive/00007.log" -> 101
        ))

        // as we are loading version 1 again, the previously committed 1.zip and
        // SST files would not be reused.
        loadAndVerifyCheckpointFiles(
          fileManager, verificationDir, version = 1, cpFiles1, 101, fileMapping, uuid)

        // Save SAME version again with different checkpoint files and load back again to verify
        // whether files were overwritten.
        val cpFiles1_ = Seq(
          "sst-file1.sst" -> 10, // same SST file as before, but will be uploaded again
          "sst-file2.sst" -> 25, // new SST file with same name as before, but different length
          "sst-file3.sst" -> 30, // new SST file
          "other-file1" -> 100, // same non-SST file as before, should not get copied
          "other-file2" -> 210, // new non-SST file with same name as before, but different length
          "other-file3" -> 300, // new non-SST file
          "archive/00001.log" -> 1000, // same log file as before, this should get reused
          "archive/00002.log" -> 2500, // new log file with same name but different length
          "archive/00003.log" -> 3000 // new log file
        )

        // upload version 1 again, new checkpoint will be created and SST files from
        // previously committed version 1 will not be reused.
        saveCheckpointFiles(fileManager, cpFiles1_,
          version = 1, numKeys = 1001, fileMapping,
          numInternalKeys = 0, uuid)
        assert(numRemoteSSTFiles === 5, "shouldn't reuse old version 1 SST files" +
          " while uploading version 1 again") // 2 old + 3 new SST files
        assert(numRemoteLogFiles === 5, "shouldn't reuse old version 1 log files" +
          " while uploading version 1 again") // 2 old + 3 new log files

        // verify checkpoint state is correct
        loadAndVerifyCheckpointFiles(fileManager, verificationDir,
          version = 1, cpFiles1_, 1001, fileMapping, uuid)

        // Save another version and verify
        val cpFiles2 = Seq(
          "sst-file1.sst" -> 10, // same SST file as version 1, should be reused
          "sst-file2.sst" -> 25, // same SST file as version 1, should be reused
          "sst-file3.sst" -> 30, // same SST file as version 1, should be reused
          "sst-file4.sst" -> 40, // new sst file, should be uploaded
          "other-file4" -> 400,
          "archive/00004.log" -> 4000
        )
        saveCheckpointFiles(fileManager, cpFiles2,
          version = 2, numKeys = 1501, fileMapping,
          numInternalKeys = 0, uuid)
        assert(numRemoteSSTFiles === 6) // 1 new file over earlier 5 files
        assert(numRemoteLogFiles === 6) // 1 new file over earlier 6 files
        loadAndVerifyCheckpointFiles(fileManager, verificationDir,
          version = 2, cpFiles2, 1501, fileMapping, uuid)

        // Loading an older version should work
        loadAndVerifyCheckpointFiles(
          fileManager, verificationDir, version = 1, cpFiles1_, 1001, fileMapping, uuid)

        // Loading incorrect version should fail
        intercept[FileNotFoundException] {
          loadAndVerifyCheckpointFiles(
            fileManager, verificationDir, version = 3, Nil, 1001, fileMapping, uuid)
        }

        // Loading 0 should delete all files
        require(verificationDir.list().length > 0)
        loadAndVerifyCheckpointFiles(
          fileManager, verificationDir, version = 0, Nil, 0, fileMapping, uuid)
      }
  }

  testWithStateStoreCheckpointIdsAndColumnFamilies("RocksDBFileManager: error writing " +
    s"[version].zip cancels the output stream",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) {
    case (enableStateStoreCheckpointIds, colFamiliesEnabled) =>
    quietly {
      val hadoopConf = new Configuration()
      hadoopConf.set(
        SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key,
        classOf[CreateAtomicTestManager].getName)
      val dfsRootDir = Utils.createTempDir().getAbsolutePath
      val fileManager = new RocksDBFileManager(dfsRootDir, Utils.createTempDir(), hadoopConf)
      val cpFiles = Seq("sst-file1.sst" -> 10, "sst-file2.sst" -> 20, "other-file1" -> 100)
      CreateAtomicTestManager.shouldFailInCreateAtomic = true
      val uuid = if (enableStateStoreCheckpointIds) {
        Some(UUID.randomUUID().toString)
      } else {
        None
      }
      intercept[IOException] {
        saveCheckpointFiles(
          fileManager, cpFiles, version = 1, numKeys = 101, new RocksDBFileMapping(),
          numInternalKeys = 0, uuid)
      }
      assert(CreateAtomicTestManager.cancelCalledInCreateAtomic)
    }
  }

  testWithStateStoreCheckpointIds(
    "RocksDBFileManager: loading zip without checksum file succeeds when checksum enabled") { _ =>
    withTempDir { dir =>
      val dfsRootDir = dir.getAbsolutePath
      val cpFiles = Seq("sst-file1.sst" -> 10, "other-file1" -> 100)

      // Save checkpoint with checksum disabled (simulates a checkpoint written before
      // checksums were enabled, i.e. an older version)
      val fileMapping = new RocksDBFileMapping
      val writerFileManager = new RocksDBFileManager(
        dfsRootDir, Utils.createTempDir(), hadoopConf,
        fileChecksumEnabled = false)
      saveCheckpointFiles(writerFileManager, cpFiles, version = 1, numKeys = 3, fileMapping)
      assert(!new File(dfsRootDir, "1.zip.crc").exists())

      // Load with checksum enabled - should succeed without verification since no .crc exists
      val readerFileManager = new RocksDBFileManager(
        dfsRootDir, Utils.createTempDir(), hadoopConf,
        fileChecksumEnabled = true,
        fileChecksumThreadPoolSize = Some(2))
      val verificationDir = Utils.createTempDir().getAbsolutePath
      loadAndVerifyCheckpointFiles(
        readerFileManager, verificationDir, version = 1, cpFiles, 3, new RocksDBFileMapping())
    }
  }

  testWithStateStoreCheckpointIds("RocksDBFileManager: corrupted zip checksum fails on load") {
    enableStateStoreCheckpointIds =>
    withTempDir { dir =>
      val dfsRootDir = dir.getAbsolutePath
      val fileMapping = new RocksDBFileMapping
      val fileManager = new RocksDBFileManager(
        dfsRootDir, Utils.createTempDir(), hadoopConf,
        fileChecksumEnabled = true,
        fileChecksumThreadPoolSize = Some(2))
      val cpFiles = Seq("sst-file1.sst" -> 10, "other-file1" -> 100)
      val checkpointUniqueId =
        if (enableStateStoreCheckpointIds) Some(java.util.UUID.randomUUID.toString) else None

      saveCheckpointFiles(fileManager, cpFiles, version = 1, numKeys = 3, fileMapping,
        checkpointUniqueId = checkpointUniqueId)

      // Overwrite the checksum sidecar with a wrong value/size to simulate corruption
      val wrongChecksumJson =
        """{"algorithm":"CRC32C","value":0,"mainFileSize":0,""" +
        """"timestampMs":0,"creator":{"executorId":"","taskInfo":""}}"""
      val crcFileName = checkpointUniqueId.map(id => s"1_$id.zip.crc").getOrElse("1.zip.crc")
      Files.writeString(new File(dfsRootDir, crcFileName).toPath, wrongChecksumJson)

      if (enableStateStoreCheckpointIds) {
        val zipName = s"1_${checkpointUniqueId.get}\\.zip"
        val ex = intercept[SparkException] {
          fileManager.loadCheckpointFromDfs(
            1, Utils.createTempDir(), new RocksDBFileMapping(), checkpointUniqueId)
        }
        checkError(
          exception = ex,
          condition = "CHECKPOINT_FILE_CHECKSUM_VERIFICATION_FAILED",
          parameters = Map(
            "fileName" -> s"$dfsRootDir/$zipName",
            "expectedSize" -> "0",
            "expectedChecksum" -> "0",
            "computedSize" -> "^\\d+$",
            "computedChecksum" -> "^-?\\d+$"),
          matchPVals = true)
      } else {
        // Checkpoint verification is skipped for checkpoint v1 zip
        loadAndVerifyCheckpointFiles(
          fileManager, Utils.createTempDir().getAbsolutePath,
          version = 1, cpFiles, 3, new RocksDBFileMapping())
      }
    }
  }

  testWithColumnFamilies("ensure concurrent access lock is released after Spark task completes",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
    RocksDBSuite.withSingletonDB {
      // Load a RocksDB instance, that is, get a lock inside a task and then fail
      quietly {
        intercept[Exception] {
          sparkContext.makeRDD[Int](1 to 1, 1).map { i =>
            RocksDBSuite.singleton.load(0)
            throw new Exception("fail this task to test lock release")
          }.count()
        }
      }

      // Test whether you can load again, that is, will it successfully lock again
      RocksDBSuite.singleton.load(0)
    }
  }

  testWithColumnFamilies("checkpoint metadata serde roundtrip",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
    // expect read metadata error when metadata uses unsupported version
    withTempDir { dir =>
      val file2 = new File(dir, "json")
      val json2 = """{"sstFiles":[],"numKeys":0}"""
      Files.writeString(file2.toPath, s"v2\n$json2")
      val e = intercept[SparkException] {
        RocksDBCheckpointMetadata.readFromFile(file2)
      }
      checkError(
        e,
        condition = "CANNOT_LOAD_STATE_STORE.CANNOT_READ_CHECKPOINT",
        parameters = Map(
          "expectedVersion" -> "v1",
          "actualVersion" -> "v2"
        )
      )
    }

    def checkJsonRoundtrip(metadata: RocksDBCheckpointMetadata, json: String): Unit = {
      assert(metadata.json == json)
      withTempDir { dir =>
        val file = new File(dir, "json")
        Files.writeString(file.toPath, s"v1\n$json")
        assert(metadata == RocksDBCheckpointMetadata.readFromFile(file))
      }
    }
    val sstFiles = Seq(RocksDBSstFile("00001.sst", "00001-uuid.sst", 12345678901234L))
    val logFiles = Seq(RocksDBLogFile("00001.log", "00001-uuid.log", 12345678901234L))

    // scalastyle:off line.size.limit
    // should always include sstFiles and numKeys
    checkJsonRoundtrip(
      RocksDBCheckpointMetadata(Seq.empty, 0L),
      """{"sstFiles":[],"numKeys":0,"numInternalKeys":0}"""
    )
    // shouldn't include the "logFiles" field in json when it's empty
    checkJsonRoundtrip(
      RocksDBCheckpointMetadata(sstFiles, 12345678901234L),
      """{"sstFiles":[{"localFileName":"00001.sst","dfsSstFileName":"00001-uuid.sst","sizeBytes":12345678901234}],"numKeys":12345678901234,"numInternalKeys":0}"""
    )
    checkJsonRoundtrip(
      RocksDBCheckpointMetadata(sstFiles, logFiles, 12345678901234L),
      """{"sstFiles":[{"localFileName":"00001.sst","dfsSstFileName":"00001-uuid.sst","sizeBytes":12345678901234}],"logFiles":[{"localFileName":"00001.log","dfsLogFileName":"00001-uuid.log","sizeBytes":12345678901234}],"numKeys":12345678901234,"numInternalKeys":0}""")

    // verify format without including column family type
    val cfMapping: Option[scala.collection.Map[String, Short]] = Some(Map("cf1" -> 1, "cf2" -> 2))
    var cfTypeMap: Option[scala.collection.Map[String, Boolean]] = None
    val maxCfId: Option[Short] = Some(2)
    checkJsonRoundtrip(
      RocksDBCheckpointMetadata(Seq.empty, 5L, 0L, cfMapping, cfTypeMap, maxCfId),
      """{"sstFiles":[],"numKeys":5,"numInternalKeys":0,"columnFamilyMapping":{"cf1":1,"cf2":2},"maxColumnFamilyId":2}""")

    // verify format including column family type and non-zero internal keys
    cfTypeMap = Some(Map("cf1" -> true, "cf2" -> false))
    checkJsonRoundtrip(
      RocksDBCheckpointMetadata(Seq.empty, 3L, 2L, cfMapping, cfTypeMap, maxCfId),
      """{"sstFiles":[],"numKeys":3,"numInternalKeys":2,"columnFamilyMapping":{"cf1":1,"cf2":2},"columnFamilyTypeMap":{"cf1":true,"cf2":false},"maxColumnFamilyId":2}""")

    // scalastyle:on line.size.limit
  }

  testWithColumnFamilies("SPARK-36236: reset RocksDB metrics whenever a new version is loaded",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
    def verifyMetrics(putCount: Long, getCount: Long, iterCountPositive: Boolean = false,
                      metrics: RocksDBMetrics): Unit = {
      assert(metrics.nativeOpsHistograms("put").count === putCount, "invalid put count")
      assert(metrics.nativeOpsHistograms("get").count === getCount, "invalid get count")
      if (iterCountPositive) {
        assert(metrics.nativeOpsMetrics("totalBytesReadThroughIterator") > 0)
      } else {
        assert(metrics.nativeOpsMetrics("totalBytesReadThroughIterator") === 0)
      }

      // most of the time get reads from WriteBatch which is not counted in this metric
      assert(metrics.nativeOpsMetrics("totalBytesRead") >= 0)
      assert(metrics.nativeOpsMetrics("totalBytesWritten") >= putCount * 1)

      assert(metrics.nativeOpsHistograms("compaction") != null)
      assert(metrics.nativeOpsMetrics("readBlockCacheMissCount") >= 0)
      assert(metrics.nativeOpsMetrics("readBlockCacheHitCount") >= 0)

      assert(metrics.nativeOpsMetrics("writerStallDuration") >= 0)
      assert(metrics.nativeOpsMetrics("totalBytesReadByCompaction") >= 0)
      assert(metrics.nativeOpsMetrics("totalBytesWrittenByCompaction") >=0)

      assert(metrics.nativeOpsMetrics("totalBytesWrittenByFlush") >= 0)
    }

    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      withDB(remoteDir, useColumnFamilies = colFamiliesEnabled) { db =>
        db.load(0)
        db.put("a", "1") // put also triggers a db get
        db.get("a") // this is found in-memory writebatch - no get triggered in db
        db.get("b") // key doesn't exists - triggers db get
        db.commit()
        verifyMetrics(putCount = 1, getCount = 3, metrics = db.metricsOpt.get)

        db.load(1)
        db.put("b", "2") // put also triggers a db get
        db.get("a") // not found in-memory writebatch, so triggers a db get
        db.get("c") // key doesn't exists - triggers db get
        assert(iterator(db).toSet === Set(("a", "1"), ("b", "2")))
        db.commit()
        verifyMetrics(putCount = 1, getCount = 3, iterCountPositive = true, db.metricsOpt.get)
      }
    }

    // disable resetting stats
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      withDB(remoteDir,
        conf = dbConf.copy(resetStatsOnLoad = false),
        useColumnFamilies = colFamiliesEnabled) { db =>
        db.load(0)
        db.put("a", "1") // put also triggers a db get
        db.commit()
        // put and get counts are cumulative
        verifyMetrics(putCount = 1, getCount = 1, metrics = db.metricsOpt.get)

        db.load(1)
        db.put("b", "2") // put also triggers a db get
        db.get("a")
        db.commit()
        // put and get counts are cumulative: existing get=1, put=1: new get=2, put=1
        verifyMetrics(putCount = 2, getCount = 3, metrics = db.metricsOpt.get)
      }
    }

    // force compaction and check the compaction metrics
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      withDB(remoteDir,
        conf = RocksDBConf().copy(compactOnCommit = true),
        useColumnFamilies = colFamiliesEnabled) { db =>
        db.load(0)
        db.put("a", "5")
        db.put("b", "5")
        db.commit()

        db.load(1)
        db.put("a", "10")
        db.put("b", "25")
        db.commit()

        val metrics = db.metricsOpt.get
        assert(metrics.nativeOpsHistograms("compaction").count > 0)
        assert(metrics.nativeOpsMetrics("totalBytesReadByCompaction") > 0)
        assert(metrics.nativeOpsMetrics("totalBytesWrittenByCompaction") > 0)
        assert(metrics.pinnedBlocksMemUsage >= 0)
      }
    }
  }

  testWithChangelogCheckpointingEnabled("RocksDB metric Maps do not change after retrieved") {
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val conf = dbConf

      withDB(remoteDir, conf = conf) { db =>
        db.load(0)
        db.put("a", "5")
        db.put("b", "5")
        db.commit()

        // These should not change after retrieval
        val m1 = db.metricsOpt.get

        db.load(1)
        db.put("a", "5")
        db.put("b", "5")
        db.commit()

        val m2 = db.metricsOpt.get

        // verify that the metrics maps are not shared
        assert(!m1.lastCommitLatencyMs.eq(m2.lastCommitLatencyMs))
        assert(!m1.loadMetrics.eq(m2.loadMetrics))
        assert(!m1.nativeOpsHistograms.eq(m2.nativeOpsHistograms))
        assert(!m1.nativeOpsMetrics.eq(m2.nativeOpsMetrics))
      }
    }
  }

  test("load metrics are populated correctly") {
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val conf = dbConf

      withDB(remoteDir, conf = conf) { db =>
        db.load(0)
        db.put("a", "5")
        db.put("b", "5")
        db.commit()

        db.doMaintenance() // upload snapshot
        db.rollback() // invalidate the db, so next load will reload from dfs

        db.load(1)
        db.put("a", "10")
        db.put("b", "25")
        db.commit()

        val m1 = db.metricsOpt.get
        assert(m1.loadMetrics("load") > 0)
        // since we called load, loadFromSnapshot should not be populated
        assert(!m1.loadMetrics.contains("loadFromSnapshot"))

        assert(m1.loadedFromDfs === 1)
        if (conf.enableChangelogCheckpointing) {
          assert(m1.loadMetrics("replayChangelog") > 0)
          assert(m1.loadMetrics("numReplayChangeLogFiles") == 1)
        } else {
          assert(!m1.loadMetrics.contains("replayChangelog"))
          assert(!m1.loadMetrics.contains("numReplayChangeLogFiles"))
        }

        // A reload of the same version is served from local cache - no DFS fetch
        db.load(2)
        db.put("c", "1")
        db.commit()
        assert(db.metricsOpt.get.loadedFromDfs === 0)
      }
    }
  }

  testWithChangelogCheckpointingEnabled("load from snapshot metrics are populated correctly") {
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      // We want a snapshot for every two delta files
      val conf = dbConf.copy(minDeltasForSnapshot = 1)

      withDB(remoteDir, conf = conf) { db =>
        db.load(0)
        db.put("a", "5")
        db.commit()
        db.doMaintenance()

        db.load(1)
        db.put("b", "10")
        db.commit()
        db.doMaintenance()

        db.loadFromSnapshot(0, 1)

        db.refreshRecordedMetricsForTest()
        val m1 = db.metricsOpt.get
        assert(m1.loadMetrics("loadFromSnapshot") > 0)
        assert(m1.loadedFromDfs === 1)
        // since we called loadFromSnapshot, load should not be populated
        assert(!m1.loadMetrics.contains("load"))
        assert(m1.loadMetrics("replayChangelog") > 0)
        assert(m1.loadMetrics("numReplayChangeLogFiles") == 1)
      }
    }
  }

  test("commit metrics are populated correctly") {
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val conf = dbConf.copy()

      withDB(remoteDir, conf = conf) { db =>
        db.load(0)
        db.put("a", "5")
        db.put("b", "5")
        db.commit()
        db.doMaintenance() // upload snapshot

        val m1 = db.metricsOpt.get
        assert(m1.lastCommitLatencyMs("fileSync") > 0)

        if (conf.enableChangelogCheckpointing) {
          // Since changelog checkpoint is enabled, we should populate this metric
          assert(m1.lastCommitLatencyMs("changeLogWriterCommit") > 0)
          // A snapshot is not forced when changelog checkpointing is enabled
          assert(!m1.lastCommitLatencyMs.contains("saveZipFiles"))
        } else {
          // When changelog checkpoint is NOT enabled we should
          // always populate this metric in the snapshot
          assert(m1.lastCommitLatencyMs("saveZipFiles") > 0)
          // This metric is not populated when changelog checkpointing is disabled
          assert(!m1.lastCommitLatencyMs.contains("changeLogWriterCommit"))
        }
      }
    }
  }

  // Add tests to check valid and invalid values for max_open_files passed to the underlying
  // RocksDB instance.
  Seq("-1", "100", "1000").foreach { maxOpenFiles =>
    testWithColumnFamilies(s"SPARK-39781: adding valid max_open_files=$maxOpenFiles " +
      "config property for RocksDB state store instance should succeed",
      TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
      withTempDir { dir =>
        val sqlConf = SQLConf.get.clone()
        sqlConf.setConfString("spark.sql.streaming.stateStore.rocksdb.maxOpenFiles", maxOpenFiles)
        val dbConf = RocksDBConf(StateStoreConf(sqlConf))
        assert(dbConf.maxOpenFiles === maxOpenFiles.toInt)

        val remoteDir = dir.getCanonicalPath
        withDB(remoteDir, conf = dbConf,
          useColumnFamilies = colFamiliesEnabled) { db =>
          // Do some DB ops
          db.load(0)
          db.put("a", "1")
          db.commit()
          assert(toStr(db.get("a")) === "1")
        }
      }
    }
  }

  Seq("test", "true").foreach { maxOpenFiles =>
    testWithColumnFamilies(s"SPARK-39781: adding invalid max_open_files=$maxOpenFiles config " +
      "property for RocksDB state store instance should fail",
      TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
      withTempDir { dir =>
        val ex = intercept[IllegalArgumentException] {
          val sqlConf = SQLConf.get.clone()
          sqlConf.setConfString("spark.sql.streaming.stateStore.rocksdb.maxOpenFiles",
            maxOpenFiles)
          val dbConf = RocksDBConf(StateStoreConf(sqlConf))
          assert(dbConf.maxOpenFiles === maxOpenFiles.toInt)

          val remoteDir = dir.getCanonicalPath
          withDB(remoteDir, conf = dbConf, useColumnFamilies = colFamiliesEnabled) { db =>
            // Do some DB ops
            db.load(0)
            db.put("a", "1")
            db.commit()
            assert(toStr(db.get("a")) === "1")
          }
        }
        assert(ex.getMessage.contains("Invalid value for"))
        assert(ex.getMessage.contains("must be an integer"))
      }
    }
  }

  Seq("1", "2", "3").foreach { maxWriteBufferNumber =>
    Seq("16", "32", "64").foreach {writeBufferSizeMB =>
      testWithColumnFamilies(s"SPARK-42819: configure memtable memory usage with " +
        s"maxWriteBufferNumber=$maxWriteBufferNumber and writeBufferSize=$writeBufferSizeMB",
        TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
        withTempDir { dir =>
          val sqlConf = new SQLConf
          sqlConf.setConfString("spark.sql.streaming.stateStore.rocksdb.maxWriteBufferNumber",
            maxWriteBufferNumber)
          sqlConf.setConfString("spark.sql.streaming.stateStore.rocksdb.writeBufferSizeMB",
            writeBufferSizeMB)
          val dbConf = RocksDBConf(StateStoreConf(sqlConf))
          assert(dbConf.maxWriteBufferNumber === maxWriteBufferNumber.toInt)
          assert(dbConf.writeBufferSizeMB === writeBufferSizeMB.toInt)

          val remoteDir = dir.getCanonicalPath
          withDB(remoteDir, conf = dbConf, useColumnFamilies = colFamiliesEnabled) { db =>
            // Do some DB ops
            db.load(0)
            db.put("a", "1")
            db.commit()
            assert(toStr(db.get("a")) === "1")
          }
        }
      }
    }
  }

  testWithColumnFamilies("Verify that fallocate is allowed by default",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
     val sqlConf = new SQLConf
     val dbConf = RocksDBConf(StateStoreConf(sqlConf))
     assert(dbConf.allowFAllocate == true)
  }

 /** RocksDB memory management tests for bounded memory usage */
  testWithColumnFamilies("Memory mgmt - invalid config",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
    withTempDir { dir =>
      try {
        RocksDBMemoryManager.resetWriteBufferManagerAndCache
        val sqlConf = new SQLConf
        sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
          + RocksDBConf.BOUNDED_MEMORY_USAGE_CONF_KEY, "true")
        sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
          + RocksDBConf.MAX_MEMORY_USAGE_MB_CONF_KEY, "100")
        sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
          + RocksDBConf.WRITE_BUFFER_CACHE_RATIO_CONF_KEY, "0.7")
        sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
          + RocksDBConf.HIGH_PRIORITY_POOL_RATIO_CONF_KEY, "0.6")

        val dbConf = RocksDBConf(StateStoreConf(sqlConf))
        assert(dbConf.boundedMemoryUsage === true)
        assert(dbConf.totalMemoryUsageMB === 100)
        assert(dbConf.writeBufferCacheRatio === 0.7)
        assert(dbConf.highPriorityPoolRatio === 0.6)

        val ex = intercept[Exception] {
          val remoteDir = dir.getCanonicalPath
          withDB(remoteDir, conf = dbConf, useColumnFamilies = colFamiliesEnabled) { db =>
            db.load(0)
            db.put("a", "1")
            db.commit()
          }
        }
        assert(ex.isInstanceOf[IllegalArgumentException])
        assert(ex.getMessage.contains("should be less than 1.0"))
      } finally {
        RocksDBMemoryManager.resetWriteBufferManagerAndCache
      }
    }
  }

  Seq("true", "false").foreach { boundedMemoryUsage =>
    testWithColumnFamilies(s"Memory mgmt - Cache reuse for RocksDB " +
      s"with boundedMemoryUsage=$boundedMemoryUsage",
      TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
      withTempDir { dir1 =>
        withTempDir { dir2 =>
          try {
            val sqlConf = new SQLConf
            sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
              + RocksDBConf.BOUNDED_MEMORY_USAGE_CONF_KEY, boundedMemoryUsage)

            val dbConf = RocksDBConf(StateStoreConf(sqlConf))
            assert(dbConf.boundedMemoryUsage === boundedMemoryUsage.toBoolean)

            val remoteDir1 = dir1.getCanonicalPath
            val (writeManager1, cache1) = withDB(remoteDir1,
              conf = dbConf,
              useColumnFamilies = colFamiliesEnabled) { db =>
              db.load(0)
              db.put("a", "1")
              db.commit()
              assert(db.metricsOpt.get.totalMemUsageBytes > 0)
              db.getWriteBufferManagerAndCache()
            }

            val remoteDir2 = dir2.getCanonicalPath
            val (writeManager2, cache2) = withDB(remoteDir2,
              conf = dbConf,
              useColumnFamilies = colFamiliesEnabled) { db =>
              db.load(0)
              db.put("a", "1")
              db.commit()
              assert(db.metricsOpt.get.totalMemUsageBytes > 0)
              db.getWriteBufferManagerAndCache()
            }

            if (boundedMemoryUsage == "true") {
              assert(writeManager1 === writeManager2)
              assert(cache1 === cache2)
            } else {
              assert(writeManager1 === null)
              assert(writeManager2 === null)
              assert(cache1 != cache2)
            }
          } finally {
            RocksDBMemoryManager.resetWriteBufferManagerAndCache
          }
        }
      }
    }
  }

  Seq(true, false).foreach { boundedMemoryUsage =>
    testWithColumnFamilies(
      s"SPARK-57183: LRUCache is handled correctly on RocksDB.close() " +
        s"with boundedMemoryUsage=$boundedMemoryUsage",
      TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
      withTempDir { dir =>
        try {
          val sqlConf = new SQLConf
          sqlConf.setConfString(
            RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "." +
              RocksDBConf.BOUNDED_MEMORY_USAGE_CONF_KEY, boundedMemoryUsage.toString)
          if (boundedMemoryUsage) {
            sqlConf.setConfString(
              RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "." +
                RocksDBConf.MAX_MEMORY_USAGE_MB_CONF_KEY, "128")
          }
          val dbConf = RocksDBConf(StateStoreConf(sqlConf))

          val (_, cache) = withDB(dir.getCanonicalPath, conf = dbConf,
            useColumnFamilies = colFamiliesEnabled) { db =>
            db.load(0)
            db.put("k", "v")
            db.commit()
            db.getWriteBufferManagerAndCache()
          }
          if (boundedMemoryUsage) {
            // Shared singleton -- must remain open after a single instance closes
            assert(cache.isOwningHandle,
              "Shared LRUCache handle must not be released after a single RocksDB.close() " +
                "in bounded mode")
          } else {
            // Per-instance cache -- must be released deterministically on close()
            assert(!cache.isOwningHandle,
              "LRUCache native handle should be released after RocksDB.close() " +
                "in unbounded mode")
          }
        } finally {
          RocksDBMemoryManager.resetWriteBufferManagerAndCache
        }
      }
    }
  }

  Seq("100", "1000", "100000").foreach { totalMemorySizeMB =>
    testWithColumnFamilies(s"Memory mgmt - valid config " +
      s"with totalMemorySizeMB=$totalMemorySizeMB",
      TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
      withTempDir { dir =>
        try {
          val sqlConf = new SQLConf
          sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
            + RocksDBConf.BOUNDED_MEMORY_USAGE_CONF_KEY, "true")
          sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
            + RocksDBConf.MAX_MEMORY_USAGE_MB_CONF_KEY, totalMemorySizeMB)
          sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
            + RocksDBConf.WRITE_BUFFER_CACHE_RATIO_CONF_KEY, "0.4")
          sqlConf.setConfString(RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX + "."
            + RocksDBConf.HIGH_PRIORITY_POOL_RATIO_CONF_KEY, "0.1")

          val dbConf = RocksDBConf(StateStoreConf(sqlConf))
          assert(dbConf.boundedMemoryUsage === true)
          assert(dbConf.totalMemoryUsageMB === totalMemorySizeMB.toLong)
          assert(dbConf.writeBufferCacheRatio === 0.4)
          assert(dbConf.highPriorityPoolRatio === 0.1)

          val remoteDir = dir.getCanonicalPath
          withDB(remoteDir, conf = dbConf, useColumnFamilies = colFamiliesEnabled) { db =>
            db.load(0)
            db.put("a", "1")
            db.put("b", "2")
            db.remove("a")
            db.put("c", "3")
            db.commit()
            assert(db.metricsOpt.get.totalMemUsageBytes > 0)
          }
        } finally {
          RocksDBMemoryManager.resetWriteBufferManagerAndCache
        }
      }
    }
  }

  test("SPARK-53792: RocksDBMemoryManager getInstancePinnedBlocksMemUsage") {
    try {
      // Clear any existing providers from previous tests
      RocksDBMemoryManager.resetWriteBufferManagerAndCache

      val boundedMemoryId1 = "test-instance-1"
      val boundedMemoryId2 = "test-instance-2"
      val unboundedMemoryId = "test-instance"
      val cacheUsage = 1000L
      val cacheUsage1 = 300L  // This should be ignored for bounded memory

      // Register two bounded memory instances
      RocksDBMemoryManager.updateMemoryUsage(boundedMemoryId1, 0L, isBoundedMemory = true)
      RocksDBMemoryManager.updateMemoryUsage(boundedMemoryId2, 0L, isBoundedMemory = true)
      RocksDBMemoryManager.updateMemoryUsage(unboundedMemoryId, 0L, isBoundedMemory = false)

      // Test that both instances get the same divided value from globalPinnedUsage
      val result1 = RocksDBMemoryManager.getInstancePinnedBlocksMemUsage(
        boundedMemoryId1,
        cacheUsage)
      val result2 = RocksDBMemoryManager.getInstancePinnedBlocksMemUsage(
        boundedMemoryId2,
        cacheUsage)
      val result3 = RocksDBMemoryManager.getInstancePinnedBlocksMemUsage(
        unboundedMemoryId,
        cacheUsage1)

      // With 2 bounded instances, each should get half of globalPinnedUsage
      assert(result1 === 500L, s"Expected 500L for bounded instance 1, got $result1")
      assert(result2 === 500L, s"Expected 500L for bounded instance 2, got $result2")
      assert(result3 === 300L, s"Expected 300L for unbounded instance, got $result3")

      // Test with zero instances (unregistered instance)
      RocksDBMemoryManager.resetWriteBufferManagerAndCache
      val nonexistInstanceRes = RocksDBMemoryManager.getInstancePinnedBlocksMemUsage(
        boundedMemoryId1,
        cacheUsage)
      assert(
        nonexistInstanceRes === cacheUsage,
        s"Expected $cacheUsage when no instances, got $nonexistInstanceRes"
      )
    } finally {
      RocksDBMemoryManager.resetWriteBufferManagerAndCache
    }
  }

  testWithColumnFamilies("SPARK-37224: flipping option 'trackTotalNumberOfRows' during restart",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath

      var curVersion: Long = 0
      // starting with the config "trackTotalNumberOfRows = true"
      // this should track the number of rows correctly
      withDB(remoteDir,
        conf = dbConf.copy(trackTotalNumberOfRows = true),
        useColumnFamilies = colFamiliesEnabled) { db =>
        db.load(curVersion)
        db.put("a", "5")
        db.put("b", "5")

        curVersion = db.commit()._1

        assert(db.metricsOpt.get.numUncommittedKeys === 2)
        assert(db.metricsOpt.get.numCommittedKeys === 2)
      }

      // restart with config "trackTotalNumberOfRows = false"
      // this should reset the number of keys as -1, and keep the number as -1
      withDB(remoteDir,
        conf = dbConf.copy(trackTotalNumberOfRows = false),
        useColumnFamilies = colFamiliesEnabled) { db =>
        db.load(curVersion)

        db.put("b", "7")
        db.put("c", "7")

        curVersion = db.commit()._1

        assert(db.metricsOpt.get.numUncommittedKeys === -1)
        assert(db.metricsOpt.get.numCommittedKeys === -1)
      }

      // restart with config "trackTotalNumberOfRows = true" again
      // this should count the number of keys at the load phase, and continue tracking the number
      withDB(remoteDir,
        conf = dbConf.copy(trackTotalNumberOfRows = true),
        useColumnFamilies = colFamiliesEnabled) { db =>
        db.load(curVersion)

        db.put("c", "8")
        db.put("d", "8")

        curVersion = db.commit()._1

        assert(db.metricsOpt.get.numUncommittedKeys === 4)
        assert(db.metricsOpt.get.numCommittedKeys === 4)
      }
    }
  }

  testWithStateStoreCheckpointIds("time travel - " +
    "validate successful RocksDB load") { enableStateStoreCheckpointIds =>
    val remoteDir = Utils.createTempDir().toString
    val conf = dbConf.copy(minDeltasForSnapshot = 1, compactOnCommit = false)
    new File(remoteDir).delete() // to make sure that the directory gets created
    val versionToUniqueId = new mutable.HashMap[Long, String]()
    withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
      for (version <- 0 to 1) {
        db.load(version, versionToUniqueId.get(version))
        db.put(version.toString, version.toString)
        db.commit()
      }
      // upload snapshot 2.zip
      db.doMaintenance()
      for (version <- Seq(2)) {
        db.load(version, versionToUniqueId.get(version))
        db.put(version.toString, version.toString)
        db.commit()
      }
      // upload snapshot 3.zip
      db.doMaintenance()
      // simulate db in another executor that override the zip file
      // In checkpoint V2, reusing the same versionToUniqueId to simulate when two executors
      // are scheduled with the same uniqueId in the same microbatch
      withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
        versionToUniqueId = versionToUniqueId) { db1 =>
        for (version <- 0 to 1) {
          db1.load(version)
          db1.put(version.toString, version.toString)
          db1.commit()
        }
        db1.doMaintenance()
      }
      db.load(2, versionToUniqueId.get(2))
      for (version <- Seq(2)) {
        db.load(version, versionToUniqueId.get(version))
        db.put(version.toString, version.toString)
        db.commit()
      }
      // upload snapshot 3.zip
      db.doMaintenance()
      // rollback to version 2
      db.load(2, versionToUniqueId.get(2))
    }
  }

  testWithStateStoreCheckpointIds("time travel 2 - " +
    "validate successful RocksDB load") { enableStateStoreCheckpointIds =>
    Seq(1, 2).map(minDeltasForSnapshot => {
      val remoteDir = Utils.createTempDir().toString
      val conf = dbConf.copy(minDeltasForSnapshot = minDeltasForSnapshot,
        compactOnCommit = false)
      new File(remoteDir).delete() // to make sure that the directory gets created
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
        versionToUniqueId = versionToUniqueId) { db =>
        for (version <- 0 to 1) {
          db.load(version, versionToUniqueId.get(version))
          db.put(version.toString, version.toString)
          db.commit()
        }
        // upload snapshot 2.zip
        db.doMaintenance()
        for (version <- 2 to 3) {
          db.load(version, versionToUniqueId.get(version))
          db.put(version.toString, version.toString)
          db.commit()
        }
        db.load(0, versionToUniqueId.get(0))
        // simulate db in another executor that override the zip file
        // In checkpoint V2, reusing the same versionToUniqueId to simulate when two executors
        // are scheduled with the same uniqueId in the same microbatch
        withDB(remoteDir, conf = conf,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db1 =>
          for (version <- 0 to 1) {
            db1.load(version)
            db1.put(version.toString, version.toString)
            db1.commit()
          }
          db1.doMaintenance()
        }
        for (version <- 2 to 3) {
          db.load(version, versionToUniqueId.get(version))
          db.put(version.toString, version.toString)
          db.commit()
        }
        // upload snapshot 4.zip
        db.doMaintenance()
      }
      withDB(remoteDir, version = 4, conf = conf,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
        db.close()
      }
    })
  }

  testWithStateStoreCheckpointIds("time travel 3 - validate" +
    " successful RocksDB load") { enableStateStoreCheckpointIds =>
    val remoteDir = Utils.createTempDir().toString
    val conf = dbConf.copy(minDeltasForSnapshot = 0, compactOnCommit = false)
    new File(remoteDir).delete() // to make sure that the directory gets created
    val versionToUniqueId = new mutable.HashMap[Long, String]()
    withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
      for (version <- 0 to 2) {
        db.load(version, versionToUniqueId.get(version))
        db.put(version.toString, version.toString)
        db.commit()
      }
      // upload snapshot 2.zip
      db.doMaintenance()
      for (version <- 1 to 3) {
        db.load(version, versionToUniqueId.get(version))
        db.put(version.toString, version.toString)
        db.commit()
      }
      // upload snapshot 4.zip
      db.doMaintenance()
    }

    withDB(remoteDir, version = 4, conf = conf,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
        versionToUniqueId = versionToUniqueId) { db =>
      db.close()
    }
  }

  testWithStateStoreCheckpointIdsAndChangelogEnabled("time travel 4 - validate successful" +
    " RocksDB load when metadata file is overwritten") { enableStateStoreCheckpointIds =>
    val remoteDir = Utils.createTempDir().toString
    val conf = dbConf.copy(minDeltasForSnapshot = 2, compactOnCommit = false)
    new File(remoteDir).delete() // to make sure that the directory gets created
    val versionToUniqueId = new mutable.HashMap[Long, String]()
    withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
      for (version <- 0 to 1) {
        db.load(version, versionToUniqueId.get(version))
        db.put(version.toString, version.toString)
        db.commit()
      }

      // load previous version, and recreate the snapshot
      db.load(1, versionToUniqueId.get(1))
      db.put("3", "3")

      // upload any latest snapshots so far
      db.doMaintenance()
      db.commit()
      // upload newly created snapshot 2.zip
      db.doMaintenance()
    }

    // reload version 2 - should succeed
    withDB(remoteDir, version = 2, conf = conf,
      enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
    }
  }

  testWithStateStoreCheckpointIdsAndChangelogEnabled("time travel 5 - validate successful " +
    "RocksDB load when metadata file is not overwritten") { enableStateStoreCheckpointIds =>
    val fmClass = "org.apache.spark.sql.execution.streaming.state." +
      "NoOverwriteFileSystemBasedCheckpointFileManager"
    Seq(Some(fmClass), None).foreach { fm =>
      withTempDir { dir =>
        val conf = dbConf.copy(minDeltasForSnapshot = 0) // create snapshot every commit
        val hadoopConf = new Configuration()
        fm.foreach(value =>
          hadoopConf.set(STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key, value))
        val remoteDir = dir.getCanonicalPath
        val versionToUniqueId = new mutable.HashMap[Long, String]()
        withDB(remoteDir, conf = conf, hadoopConf = hadoopConf,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
          db.load(0, versionToUniqueId.get(0))
          db.put("a", "1")
          db.commit()

          // load previous version, will recreate snapshot on commit
          db.load(0, versionToUniqueId.get(0))
          db.put("a", "1")

          // upload version 1 snapshot created previously
          db.doMaintenance()
          assert(snapshotVersionsPresent(remoteDir) == Seq(1))

          db.commit() // create snapshot again

          // load version 1 - should succeed
          withDB(remoteDir, version = 1, conf = conf, hadoopConf = hadoopConf,
            enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
            versionToUniqueId = versionToUniqueId) { db =>
          }

          // upload recently created snapshot
          db.doMaintenance()
          // With V2 checkpoint format, each commit gets a unique ID so the second
          // version-1 snapshot has a different filename and both coexist on disk.
          if (enableStateStoreCheckpointIds) {
            assert(snapshotVersionsPresent(remoteDir) == Seq(1, 1))
          } else {
            assert(snapshotVersionsPresent(remoteDir) == Seq(1))
          }

          // load version 1 again - should succeed
          withDB(remoteDir, version = 1, conf = conf, hadoopConf = hadoopConf,
            enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
            versionToUniqueId = versionToUniqueId) { db =>
          }
        }
      }
    }
  }

  testWithStateStoreCheckpointIdsAndChangelogEnabled("reloading the " +
    "same version") { enableStateStoreCheckpointIds =>
    // Keep executing the same batch for two or more times. Some queries with ForEachBatch
    // will cause this behavior.
    // The test was accidentally fixed by SPARK-48586 (https://github.com/apache/spark/pull/47130)
    val remoteDir = Utils.createTempDir().toString
    val conf = dbConf.copy(minDeltasForSnapshot = 2, compactOnCommit = false)
    new File(remoteDir).delete() // to make sure that the directory gets created
    val versionToUniqueId = new mutable.HashMap[Long, String]()
    withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
      versionToUniqueId = versionToUniqueId) { db =>
      // load the same version of pending snapshot uploading
      // This is possible because after committing version x, we can continue to x+1, and replay
      // x+1. The replay will load a checkpoint by version x. At this moment, the snapshot
      // uploading may not be finished.
      // Previously this generated a problem: new files generated by reloading are added to
      // local -> cloud file map and the information is used to skip some files uploading, which is
      // wrong because these files aren't a part of the RocksDB checkpoint.
      // This test was accidentally fixed by
      // SPARK-48931 (https://github.com/apache/spark/pull/47393)

      db.load(0, versionToUniqueId.get(0))
      db.put("foo", "bar")
      // Snapshot checkpoint not needed
      db.commit()

      // Continue using local DB
      db.load(1, versionToUniqueId.get(1))
      db.put("foo", "bar")
      // Should create a local RocksDB snapshot
      db.commit()
      // Upload the local RocksDB snapshot to the cloud with 2.zip
      db.doMaintenance()

      // This will reload Db from the cloud.
      db.load(1, versionToUniqueId.get(1))
      db.put("foo", "bar")
      // Should create another local snapshot
      db.commit()

      // Continue using local DB
      db.load(2, versionToUniqueId.get(2))
      db.put("foo", "bar")
      // Snapshot checkpoint not needed
      db.commit()

      // Reload DB from the cloud, loading from 2.zip
      db.load(2, versionToUniqueId.get(2))
      db.put("foo", "bar")
      // Snapshot checkpoint not needed
      db.commit()

      // Will upload local snapshot and overwrite 2.zip
      db.doMaintenance()

      // Reload new 2.zip just uploaded to validate it is not corrupted.
      db.load(2, versionToUniqueId.get(2))
      db.put("foo", "bar")
      db.commit()

      // Test the maintenance thread is delayed even after the next snapshot is created.
      // There will be two outstanding snapshots.
      for (batchVersion <- 3 to 6) {
        db.load(batchVersion, versionToUniqueId.get(batchVersion))
        db.put("foo", "bar")
        // In batchVersion 3 and 5, it will generate a local snapshot but won't be uploaded.
        db.commit()
      }
      db.doMaintenance()

      // Test the maintenance is called after each batch. This tests a common case where
      // maintenance tasks finish quickly.
      for (batchVersion <- 7 to 10) {
        for (j <- 0 to 1) {
          db.load(batchVersion, versionToUniqueId.get(batchVersion))
          db.put("foo", "bar")
          db.commit()
          db.doMaintenance()
        }
      }
    }
  }

  for (randomSeed <- 1 to 8) {
    for (ifTestSkipBatch <- 0 to 1) {
      testWithStateStoreCheckpointIdsAndChangelogEnabled("randomized snapshotting " +
        s"$randomSeed ifTestSkipBatch $ifTestSkipBatch") { enableStateStoreCheckpointIds =>
          // The unit test simulates the case where batches can be reloaded and maintenance tasks
        // can be delayed. After each batch, we randomly decide whether we would move onto the
        // next batch, and whether maintenance task is executed.
        val remoteDir = Utils.createTempDir().toString
        val conf = dbConf.copy(minDeltasForSnapshot = 3, compactOnCommit = false)
        new File(remoteDir).delete() // to make sure that the directory gets created
        val versionToUniqueId = new mutable.HashMap[Long, String]()
        withDB(remoteDir, conf = dbConf,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db =>
          // A second DB is opened to simulate another executor that runs some batches that
          // skipped in the current DB.
          withDB(remoteDir, conf = dbConf,
            enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
            versionToUniqueId = versionToUniqueId) { db2 =>
            val random = new Random(randomSeed)
            var curVer: Int = 0
            for (i <- 1 to 100) {
              db.load(curVer, versionToUniqueId.get(curVer))
              db.put("foo", "bar")
              db.commit()
              // For a one in five chance, maintenance task is executed. The chance is created to
              // simulate the case where snapshot isn't immediatelly uploaded, and even delayed
              // so that the next snapshot is ready. We create a snapshot in every 3 batches, so
              // with 1/5 chance, it is more likely to create longer maintenance delay.
              if (random.nextInt(5) == 0) {
                db.doMaintenance()
              }
              // For half the chance, we move to the next version, and half the chance we keep the
              // same version. When the same version is kept, the DB will be reloaded.
              if (random.nextInt(2) == 0) {
                val inc = if (ifTestSkipBatch == 1) {
                  random.nextInt(3)
                } else {
                  1
                }
                if (inc > 1) {
                  // Create changelog files in the gap
                  for (j <- 1 to inc - 1) {
                    db2.load(curVer + j, versionToUniqueId.get(curVer + j))
                    db2.put("foo", "bar")
                    db2.commit()
                  }
                }
                curVer = curVer + inc
              }
            }
          }
        }
      }
    }
  }

  testWithStateStoreCheckpointIds("validate Rocks DB SST files do not have a VersionIdMismatch" +
    " when metadata file is not overwritten - scenario 1") { enableStateStoreCheckpointIds =>
    val fmClass = "org.apache.spark.sql.execution.streaming.state." +
      "NoOverwriteFileSystemBasedCheckpointFileManager"
    withTempDir { dir =>
      val dbConf = RocksDBConf(StateStoreConf(new SQLConf()))
      val hadoopConf = new Configuration()
      hadoopConf.set(STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key, fmClass)

      val remoteDir = dir.getCanonicalPath
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = dbConf, hadoopConf = hadoopConf,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
        versionToUniqueId = versionToUniqueId) { db1 =>
        withDB(remoteDir, conf = dbConf, hadoopConf = hadoopConf,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db2 =>
          // commit version 1 via db1
          db1.load(0, versionToUniqueId.get(0))
          db1.put("a", "1")
          db1.put("b", "1")

          db1.commit()

          // commit version 1 via db2
          db2.load(0, versionToUniqueId.get(0))
          db2.put("a", "1")
          db2.put("b", "1")

          db2.commit()

          // commit version 2 via db2
          db2.load(1, versionToUniqueId.get(1))
          db2.put("a", "2")
          db2.put("b", "2")

          db2.commit()

          // reload version 1, this should succeed
          db2.load(1, versionToUniqueId.get(1))
          db1.load(1, versionToUniqueId.get(1))

          // reload version 2, this should succeed
          db2.load(2, versionToUniqueId.get(2))
          db1.load(2, versionToUniqueId.get(2))
        }
      }
    }
  }

  testWithStateStoreCheckpointIds("validate Rocks DB SST files do not have a VersionIdMismatch" +
    " when metadata file is overwritten - scenario 1") { enableStateStoreCheckpointIds =>
    withTempDir { dir =>
      val dbConf = RocksDBConf(StateStoreConf(new SQLConf()))
      val hadoopConf = new Configuration()
      val remoteDir = dir.getCanonicalPath
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = dbConf, hadoopConf = hadoopConf,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
        versionToUniqueId = versionToUniqueId) { db1 =>
        withDB(remoteDir, conf = dbConf, hadoopConf = hadoopConf,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db2 =>
          // commit version 1 via db1
          db1.load(0, versionToUniqueId.get(0))
          db1.put("a", "1")
          db1.put("b", "1")

          db1.commit()

          // commit version 1 via db2
          db2.load(0, versionToUniqueId.get(0))
          db2.put("a", "1")
          db2.put("b", "1")

          db2.commit()

          // commit version 2 via db2
          db2.load(1, versionToUniqueId.get(1))
          db2.put("a", "2")
          db2.put("b", "2")

          db2.commit()

          // reload version 1, this should succeed
          db2.load(1, versionToUniqueId.get(1))
          db1.load(1, versionToUniqueId.get(1))

          // reload version 2, this should succeed
          db2.load(2, versionToUniqueId.get(2))
          db1.load(2, versionToUniqueId.get(2))
        }
      }
    }
  }

  testWithStateStoreCheckpointIds("validate Rocks DB SST files do not have a VersionIdMismatch" +
    " when metadata file is not overwritten - scenario 2") { enableStateStoreCheckpointIds =>
    val fmClass = "org.apache.spark.sql.execution.streaming.state." +
      "NoOverwriteFileSystemBasedCheckpointFileManager"
    withTempDir { dir =>
      val dbConf = RocksDBConf(StateStoreConf(new SQLConf()))
      val hadoopConf = new Configuration()
      hadoopConf.set(STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key, fmClass)

      val remoteDir = dir.getCanonicalPath
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = dbConf, hadoopConf = hadoopConf,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
        versionToUniqueId = versionToUniqueId) { db1 =>
        withDB(remoteDir, conf = dbConf, hadoopConf = hadoopConf,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db2 =>
          // commit version 1 via db2
          db2.load(0, versionToUniqueId.get(0))
          db2.put("a", "1")
          db2.put("b", "1")

          db2.commit()

          // commit version 1 via db1
          db1.load(0, versionToUniqueId.get(0))
          db1.put("a", "1")
          db1.put("b", "1")

          db1.commit()

          // commit version 2 via db2
          db2.load(1, versionToUniqueId.get(1))
          db2.put("a", "2")
          db2.put("b", "2")

          db2.commit()

          // reload version 1, this should succeed
          db2.load(1, versionToUniqueId.get(1))
          db1.load(1, versionToUniqueId.get(1))

          // reload version 2, this should succeed
          db2.load(2, versionToUniqueId.get(2))
          db1.load(2, versionToUniqueId.get(2))
        }
      }
    }
  }

  testWithStateStoreCheckpointIds("validate Rocks DB SST files do not have a VersionIdMismatch" +
    " when metadata file is overwritten - scenario 2") { enableStateStoreCheckpointIds =>
    withTempDir { dir =>
      val dbConf = RocksDBConf(StateStoreConf(new SQLConf()))
      val hadoopConf = new Configuration()
      val remoteDir = dir.getCanonicalPath
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = dbConf, hadoopConf = hadoopConf,
        enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
        versionToUniqueId = versionToUniqueId) { db1 =>
        withDB(remoteDir, conf = dbConf, hadoopConf = hadoopConf,
          enableStateStoreCheckpointIds = enableStateStoreCheckpointIds,
          versionToUniqueId = versionToUniqueId) { db2 =>
          // commit version 1 via db2
          db2.load(0, versionToUniqueId.get(0))
          db2.put("a", "1")
          db2.put("b", "1")

          db2.commit()

          // commit version 1 via db1
          db1.load(0, versionToUniqueId.get(0))
          db1.put("a", "1")
          db1.put("b", "1")

          db1.commit()

          // commit version 2 via db2
          db2.load(1, versionToUniqueId.get(1))
          db2.put("a", "2")
          db2.put("b", "2")

          db2.commit()

          // reload version 1, this should succeed
          db2.load(1, versionToUniqueId.get(1))
          db1.load(1, versionToUniqueId.get(1))

          // reload version 2, this should succeed
          db2.load(2, versionToUniqueId.get(2))
          db1.load(2, versionToUniqueId.get(2))
        }
      }
    }
  }

  test("Calling getInstanceMemoryUsage on an ID " +
    "that doesn't exist doesn't throw an error") {
    RocksDBMemoryManager.getInstanceMemoryUsage("This ID doesn't exist", 0L)
  }

  testWithChangelogCheckpointingEnabled(
    "SPARK-51717 - validate that RocksDB file mapping is cleared " +
      "when we reload version 0 after we have created a snapshot to avoid SST mismatch") {
    withTempDir { dir =>
      val conf = dbConf.copy(minDeltasForSnapshot = 2)
      val hadoopConf = new Configuration()
      val remoteDir = dir.getCanonicalPath
      withDB(remoteDir, conf = conf, hadoopConf = hadoopConf) { db =>
        db.load(0)
        db.put("a", "1")
        db.put("b", "1")
        db.commit()

        db.load(1)
        db.put("a", "1")
        db.commit() // we will create a snapshot for v2

        // invalidate the db, so next load will reload from dfs
        db.rollback()

        // We will replay changelog from 0 -> 2 since the v2 snapshot haven't been uploaded yet.
        // We had a bug where file mapping is not being cleared when we start from v0 again,
        // hence files of v2 snapshot were being reused, if v2 snapshot is uploaded
        // after this load(2) but before v3 snapshot
        db.load(2)
        // add a larger row to make sure new sst size is different
        db.put("b", "1555315569874537247638950872648")

        // now upload v2 snapshot
        db.doMaintenance()

        // we will create a snapshot for v3. We shouldn't reuse files of v2 snapshot,
        // given that v3 was not created from v2 snapshot since we replayed changelog from 0 -> 2
        db.commit()

        db.doMaintenance() // upload v3 snapshot

        // invalidate the db, so next load will reload from dfs
        db.rollback()

        // loading v3 from dfs should be successful and no SST mismatch error
        db.load(3)
      }
    }
  }

  test("ensure local files deleted on filesystem" +
    " are cleaned from dfs file mapping") {
    def getSSTFiles(dir: File): Set[File] = {
      val sstFiles = new mutable.HashSet[File]()
      dir.listFiles().foreach { f =>
        if (f.isDirectory) {
          sstFiles ++= getSSTFiles(f)
        } else {
          if (f.getName.endsWith(".sst")) {
            sstFiles.add(f)
          }
        }
      }
      sstFiles.toSet
    }

    def filterAndDeleteSSTFiles(dir: File, filesToKeep: Set[File]): Unit = {
      dir.listFiles().foreach { f =>
        if (f.isDirectory) {
          filterAndDeleteSSTFiles(f, filesToKeep)
        } else {
          if (!filesToKeep.contains(f) && f.getName.endsWith(".sst")) {
            logInfo(s"deleting ${f.getAbsolutePath} from local directory")
            f.delete()
          }
        }
      }
    }

    withTempDir { dir =>
      withTempDir { localDir =>
        val sqlConf = new SQLConf()
        val dbConf = RocksDBConf(StateStoreConf(sqlConf))
        logInfo(s"config set to ${dbConf.compactOnCommit}")
        val hadoopConf = new Configuration()
        val remoteDir = dir.getCanonicalPath
        withDB(remoteDir = remoteDir,
          conf = dbConf,
          hadoopConf = hadoopConf,
          localDir = localDir) { db =>
          db.load(0)
          db.put("a", "1")
          db.put("b", "1")
          db.commit()
          db.doMaintenance()

          // find all SST files written in version 1
          val sstFiles = getSSTFiles(localDir)

          // make more commits, this would generate more SST files and write
          // them to remoteDir
          for (version <- 1 to 10) {
            db.load(version)
            db.put("c", "1")
            db.put("d", "1")
            db.commit()
            db.doMaintenance()
          }

          // clean the SST files committed after version 1 from local
          // filesystem. This is similar to what a process like compaction
          // where multiple L0 SST files can be merged into a single L1 file
          filterAndDeleteSSTFiles(localDir, sstFiles)

          // reload 2, and overwrite commit for version 3, this should not
          // reuse any locally deleted files as they should be removed from the mapping
          db.load(2)
          db.put("e", "1")
          db.put("f", "1")
          db.commit()
          db.doMaintenance()

          // clean local state
          db.load(0)

          // reload version 3, should be successful
          db.load(3)
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled(
    "SPARK-55892: Stale reused files in snapshot are replaced during maintenance upload") {
    // This test verifies that when a snapshot is uploaded after a delay, files that were
    // reused from old versions (which are now eligible for deletion by another executor's
    // maintenance) are replaced with new files to be uploaded.
    //
    // Scenario:
    // db1 loads v0 and commits v1. Generates 1.changelog and 1.zip (but not uploaded to DFS)
    // db2 loads v1 but since no snapshot, it uses 1.changelog and generates snapshot 2.zip
    // db 1 maintenance uploads snapshot 1.zip to DFS
    // db 3 loads v2 using 1.zip + 2.changelog and generates 3.zip but not uploaded to DFS
    // db2 maintenance uploads 2.zip, and deletes files < 2.zip, because minVersionsToRetain = 1
    // db 3 uploads 3.zip to DFS <-- (with new fix, shouldn't include reused files from 1.zip)
    // db 4 loads v3 using 3.zip, should be successful (previously cause FileNotFoundException)

    val conf = dbConf.copy(
      minVersionsToRetain = 1,
      minDeltasForSnapshot = 0, // Force snapshot on every commit
      minVersionsToDelete = 0, // Allow immediate deletion of old versions
      compactOnCommit = false
    )

    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      withDB(remoteDir = remoteDir, conf = conf) { db1 =>
        db1.load(0)
        db1.put("key1", "value1")
        db1.commit() // produce 1.changelog and 1.zip but not uploaded to DFS

        withDB(remoteDir = remoteDir, conf = conf) { db2 =>
          db2.load(1)
          db2.put("key2", "value2")
          db2.commit() // produce 2.changelog and 2.zip but not uploaded to DFS

          db1.doMaintenance() // db1 now uploads 1.zip to DFS

          withDB(remoteDir = remoteDir, conf = conf) { db3 =>
            db3.load(2) // load using 1.zip from db1
            db3.put("key3", "value3")
            db3.commit() // produce 3.changelog and 3.zip but not uploaded to DFS

            // db2 maintenance uploads 2.zip, and deletes files < 2.zip,
            // so 1.zip and its associated SSTs are deleted
            db2.doMaintenance()

            // db3 now uploads 3.zip to DFS. Before the fix, it will reuse the SST files
            // from 1.zip, since 3.zip was created using 1.zip, leading to FileNotFoundException.
            // With the fix, during this maintenance, we check the reused files and
            // avoid reusing files that are eligible for deletion.
            db3.doMaintenance()
          }
        }
      }

      // db4 load(3) should be successful, and no FileNotFoundException
      withDB(remoteDir = remoteDir, conf = conf) { db4 =>
        db4.load(3) // load using 3.zip from db3
        assert(toStr(db4.get("key1")) == "value1") // record created in 1.zip
        db4.put("key4", "value4")
        db4.commit()
      }
    }
  }

  // Snapshot on every commit, and delete old versions in every maintenance.
  private def staleReusedFilesTestConf(minVersionsToRetain: Int): RocksDBConf = dbConf.copy(
    minVersionsToRetain = minVersionsToRetain,
    minDeltasForSnapshot = 0,
    minVersionsToDelete = 0,
    compactOnCommit = false)

  private def testStaleReusedFiles(testName: String)(testBody: Boolean => Any): Unit = {
    Seq(true, false).foreach { enableStateStoreCheckpointIds =>
      testWithChangelogCheckpointingEnabled(s"SPARK-63174: $testName - " +
        s"with enableStateStoreCheckpointIds = $enableStateStoreCheckpointIds") {
        val formatVersion = if (enableStateStoreCheckpointIds) "2" else "1"
        withSQLConf(SQLConf.STATE_STORE_CHECKPOINT_FORMAT_VERSION.key -> formatVersion) {
          testBody(enableStateStoreCheckpointIds)
        }
      }
    }
  }

  /** The SST files that the snapshot in DFS references. Fails if any of them is missing. */
  private def sstFilesInSnapshot(
      remoteDir: String,
      version: Long,
      versionToUniqueId: mutable.Map[Long, String]): Set[String] = {
    val fileManager = new RocksDBFileManager(remoteDir, Utils.createTempDir(), hadoopConf)
    fileManager.loadCheckpointFromDfs(
      version, Utils.createTempDir(), new RocksDBFileMapping(), versionToUniqueId.get(version))
      .immutableFiles.map(_.dfsFileName).filter(_.endsWith(".sst")).toSet
  }

  private def listSstFilesInDfs(remoteDir: String): Set[String] = {
    Option(new File(remoteDir, "SSTs").listFiles()).toSeq.flatten
      .map(_.getName).filter(_.endsWith(".sst")).toSet
  }

  testStaleReusedFiles("unchanged SST file is uploaded once per retention range") { enableCkptIds =>
    Seq(1, 5).foreach { minVersionsToRetain =>
      val conf = staleReusedFilesTestConf(minVersionsToRetain)
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val versionToUniqueId = new mutable.HashMap[Long, String]()
        withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableCkptIds,
            versionToUniqueId = versionToUniqueId) { db =>
          val sstFiles = (0 until 12).map { version =>
            db.load(version, versionToUniqueId.get(version))
            if (version == 0) db.put("key", "value")
            db.commit()
            db.doMaintenance()
            sstFilesInSnapshot(remoteDir, version + 1, versionToUniqueId)
          }
          // A copy uploaded with version v is stale once the latest snapshot in DFS is version
          // v + minVersionsToRetain, i.e. when the snapshot after that is uploaded.
          val copies = sstFiles.grouped(minVersionsToRetain + 1).map(_.toSet).toSeq
          assert(copies.forall(_.size == 1), sstFiles)
          assert(copies.flatten.flatten.distinct.size == copies.size, sstFiles)
        }

        withDB(remoteDir, version = 12, conf = conf,
            enableStateStoreCheckpointIds = enableCkptIds,
            versionToUniqueId = versionToUniqueId) { db =>
          assert(toStr(db.get("key")) == "value")
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled(
    "SPARK-63174: replacement is reused even if reporting its upload fails") {
    val conf = staleReusedFilesTestConf(minVersionsToRetain = 1)
      .copy(reportSnapshotUploadLag = true)
    // Fails as if the coordinator did not answer.
    val eventForwarder = new RocksDBEventForwarder(
        UUID.randomUUID().toString, StateStoreId("checkpoint", 0, 0)) {
      override def reportSnapshotUploaded(version: Long): Unit = {
        if (version == 3) throw new IOException("Fake report failure")
      }
    }
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val db = new RocksDB(remoteDir, conf = conf, localRootDir = Utils.createTempDir(),
        hadoopConf = hadoopConf, eventForwarder = Some(eventForwarder))
      try {
        val sstFiles = (1 to 4).map { version =>
          db.load(version - 1)
          if (version == 1) db.put("key", "value")
          db.commit()
          if (version == 3) {
            // Uploads 3.zip with a new copy of the SST file of version 1.
            intercept[IOException](db.doMaintenance())
          } else {
            db.doMaintenance()
          }
          sstFilesInSnapshot(remoteDir, version, mutable.Map.empty)
        }
        assert(sstFiles(2).nonEmpty && sstFiles(2) != sstFiles(1))
        assert(sstFiles(3) == sstFiles(2))
      } finally {
        db.close()
      }
    }
  }

  test("SPARK-63174: uploaded replacements in RocksDBFileMapping") {
    def file(dfsFileName: String): RocksDBImmutableFile =
      RocksDBImmutableFile("001.sst", dfsFileName, sizeBytes = 10)

    val mapping = new RocksDBFileMapping()
    // The later version wins, in whichever order the uploads finish.
    mapping.addUploadedReplacements(5, Map("a.sst" -> file("a5.sst"), "b.sst" -> file("b5.sst")))
    mapping.addUploadedReplacements(4, Map("a.sst" -> file("a4.sst")))
    mapping.addUploadedReplacements(6, Map("b.sst" -> file("b6.sst")))
    assert(mapping.getUploadedReplacement("a.sst") ==
      Some(RocksDBSnapshotFile(file("a5.sst"), reusedFromVersion = Some(5))))
    assert(mapping.getUploadedReplacement("b.sst") ==
      Some(RocksDBSnapshotFile(file("b6.sst"), reusedFromVersion = Some(6))))

    // Loading a version purges the replacements uploaded with the same or a later version.
    mapping.purgeIncompatibleMappingsForLoad(6)
    assert(mapping.getUploadedReplacement("a.sst").isDefined)
    assert(mapping.getUploadedReplacement("b.sst").isEmpty)
    mapping.purgeIncompatibleMappingsForLoad(5)
    assert(mapping.getUploadedReplacement("a.sst").isEmpty)

    // Creating a snapshot removes the replacements of files that are not mapped any more.
    withTempDir { dir =>
      val fileManager =
        new RocksDBFileManager(dir.getCanonicalPath, Utils.createTempDir(), hadoopConf)
      val checkpointDir = Utils.createTempDir()
      generateFiles(checkpointDir.getCanonicalPath, Seq("001.sst" -> 10, "002.sst" -> 10))
      val (_, files) = mapping.createSnapshotFileMapping(fileManager, checkpointDir, version = 1)
      val Seq(name1, name2) =
        Seq("001.sst", "002.sst").map(files(_).immutableFile.dfsFileName)
      mapping.snapshotsPendingUpload.clear()
      mapping.addUploadedReplacements(2, Map(name1 -> file("c2.sst"), name2 -> file("d2.sst")))

      Utils.deleteRecursively(new File(checkpointDir, "002.sst"))
      mapping.createSnapshotFileMapping(fileManager, checkpointDir, version = 3)
      assert(mapping.getUploadedReplacement(name1).isDefined)
      assert(mapping.getUploadedReplacement(name2).isEmpty)
    }
  }

  /**
   * Run `func` on a db that has loaded version 4 from 1.zip and the later changelogs, after which
   * another db uploads 4.zip, which references none of the files of 1.zip. The files that the
   * db reuses from 1.zip are then stale.
   */
  private def withDBReusingStaleFiles(
      remoteDir: String,
      conf: RocksDBConf,
      enableCkptIds: Boolean,
      versionToUniqueId: mutable.Map[Long, String])(func: RocksDB => Unit): Unit = {
    def withTestDB(func: RocksDB => Unit): Unit = {
      withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableCkptIds,
        versionToUniqueId = versionToUniqueId)(func)
    }

    withTestDB { db1 =>
      db1.put("key1", "value1")
      db1.commit() // 1.zip is not uploaded yet, so db2 loads version 1 from 1.changelog

      withTestDB { db2 =>
        (1 to 3).foreach { version =>
          db2.load(version, versionToUniqueId.get(version))
          db2.put(s"key${version + 1}", s"value${version + 1}")
          db2.commit()
        }
        db1.doMaintenance() // uploads 1.zip

        withTestDB { db3 =>
          db3.load(4, versionToUniqueId.get(4))
          db2.doMaintenance() // uploads 4.zip, and deletes 1.zip if it is old enough
          func(db3)
        }
      }
    }
  }

  private def checkKeys(
      remoteDir: String,
      version: Int,
      conf: RocksDBConf,
      enableCkptIds: Boolean,
      versionToUniqueId: mutable.Map[Long, String],
      numKeys: Int): Unit = {
    withDB(remoteDir, version = version, conf = conf,
        enableStateStoreCheckpointIds = enableCkptIds,
        versionToUniqueId = versionToUniqueId) { db =>
      (1 to numKeys).foreach { i => assert(toStr(db.get(s"key$i")) == s"value$i") }
    }
  }

  testStaleReusedFiles("replacement is reused until it is stale") { enableCkptIds =>
    val conf = staleReusedFilesTestConf(minVersionsToRetain = 2)
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDBReusingStaleFiles(remoteDir, conf, enableCkptIds, versionToUniqueId) { db =>
        // 1.zip is still retained, but its files are stale as 4.zip does not reference them.
        val sstFiles1 = sstFilesInSnapshot(remoteDir, 1, versionToUniqueId)
        assert(sstFiles1.nonEmpty)
        val Seq(sstFiles5, sstFiles6, sstFiles7, sstFiles8) = (5 to 8).map { version =>
          db.load(version - 1, versionToUniqueId.get(version - 1))
          db.commit()
          db.doMaintenance()
          sstFilesInSnapshot(remoteDir, version, versionToUniqueId)
        }
        assert(sstFiles5.nonEmpty && sstFiles5.intersect(sstFiles1).isEmpty)
        assert(sstFiles6 == sstFiles5)
        assert(sstFiles7 == sstFiles5)
        // The latest snapshot in DFS is version 7, so the files uploaded with version 5 are stale.
        assert(sstFiles8.size == sstFiles5.size && sstFiles8.intersect(sstFiles5).isEmpty)
      }
      checkKeys(remoteDir, 8, conf, enableCkptIds, versionToUniqueId, numKeys = 4)
    }
  }

  testStaleReusedFiles("lost SST file is uploaded again once it is stale") { enableCkptIds =>
    val conf = staleReusedFilesTestConf(minVersionsToRetain = 1)
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = enableCkptIds,
          versionToUniqueId = versionToUniqueId) { db =>
        (0 until 3).foreach { version =>
          db.load(version, versionToUniqueId.get(version))
          if (version == 0) db.put("key1", "value1")
          db.commit()
          db.doMaintenance()
          // 2.zip, the latest snapshot in DFS when 3.zip is uploaded, references the lost file.
          if (version == 1) {
            val sstFiles = listSstFilesInDfs(remoteDir)
            assert(sstFiles.size == 1)
            sstFiles.foreach(f => Utils.deleteRecursively(new File(s"$remoteDir/SSTs/$f")))
          }
        }
      }
      checkKeys(remoteDir, 3, conf, enableCkptIds, versionToUniqueId, numKeys = 1)
    }
  }

  testStaleReusedFiles("forced snapshot replaces stale reused files") { enableCkptIds =>
    val conf = staleReusedFilesTestConf(minVersionsToRetain = 1)
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDBReusingStaleFiles(remoteDir, conf, enableCkptIds, versionToUniqueId) { db =>
        db.commit(forceSnapshot = true)
        // 5.zip is in DFS already, so this loads from it instead of replaying changelogs.
        checkKeys(remoteDir, 5, conf, enableCkptIds, versionToUniqueId, numKeys = 4)
        val sstFiles5 = sstFilesInSnapshot(remoteDir, 5, versionToUniqueId)

        // The upload in maintenance reuses the files that the forced snapshot uploaded.
        db.load(5, versionToUniqueId.get(5))
        db.commit()
        db.doMaintenance()
        assert(sstFilesInSnapshot(remoteDir, 6, versionToUniqueId) == sstFiles5)
      }
      checkKeys(remoteDir, 6, conf, enableCkptIds, versionToUniqueId, numKeys = 4)
    }
  }

  testStaleReusedFiles("forced snapshot reuses replacement uploaded in maintenance") {
    enableCkptIds =>
      val conf = staleReusedFilesTestConf(minVersionsToRetain = 1)
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val versionToUniqueId = new mutable.HashMap[Long, String]()
        withDBReusingStaleFiles(remoteDir, conf, enableCkptIds, versionToUniqueId) { db =>
          db.commit()
          db.doMaintenance() // uploads 5.zip with a new copy of the stale file
          val sstFiles = listSstFilesInDfs(remoteDir)

          db.load(5, versionToUniqueId.get(5))
          db.commit(forceSnapshot = true)
          assert(listSstFilesInDfs(remoteDir) == sstFiles)
        }
        checkKeys(remoteDir, 6, conf, enableCkptIds, versionToUniqueId, numKeys = 4)
      }
  }

  testStaleReusedFiles("reload older version after stale file is replaced") { enableCkptIds =>
    val conf = staleReusedFilesTestConf(minVersionsToRetain = 2)
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val versionToUniqueId = new mutable.HashMap[Long, String]()
      withDBReusingStaleFiles(remoteDir, conf, enableCkptIds, versionToUniqueId) { db =>
        Seq(4, 5).foreach { version =>
          db.load(version, versionToUniqueId.get(version))
          db.commit()
          db.doMaintenance()
        }

        // Go back to version 5, and commit versions 6 and 7 on top of it.
        versionToUniqueId.remove(6)
        Seq(5, 6).foreach { version =>
          db.load(version, versionToUniqueId.get(version))
          db.put(s"key$version", s"value$version")
          db.commit()
          db.doMaintenance()
        }
      }
      checkKeys(remoteDir, 6, conf, enableCkptIds, versionToUniqueId, numKeys = 5)
      checkKeys(remoteDir, 7, conf, enableCkptIds, versionToUniqueId, numKeys = 6)
    }
  }

  test("RocksDB task completion listener correctly releases for failed task") {
    // This test verifies that a thread that locks the DB and then fails
    // can rely on the completion listener to release the lock.

    // Create a custom ExecutionContext with 1 thread
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(
      ThreadUtils.newDaemonSingleThreadExecutor("single-thread-executor"))
    val timeout = 5.seconds

    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      withDB(remoteDir) { db =>
        // Release the lock acquired by withDB
        db.commit()

        // New task that will load and then complete with failure
        val fut = Future {
          val taskContext = TaskContext.empty()
          TaskContext.setTaskContext(taskContext)

          db.load(0)

          // Task completion listener should unlock
          taskContext.markTaskCompleted(
            Some(new SparkException("Task failure injection")))
        }

        ThreadUtils.awaitResult(fut, timeout)
      }
    }
  }

  testWithChangelogCheckpointingEnabled("Auto snapshot repair") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED.key -> false.toString,
      SQLConf.STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT.key -> "2"
    ) {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        withDB(remoteDir) { db =>
          db.load(0)
          db.put("a", "0")
          db.commit()
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)

          db.load(1)
          db.put("b", "1")
          db.commit() // snapshot is created
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)
          db.doMaintenance() // upload snapshot 2.zip

          db.load(2)
          db.put("c", "2")
          db.commit()
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)

          db.load(3)
          db.put("d", "3")
          db.commit() // snapshot is created
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)
          db.doMaintenance() // upload snapshot 4.zip
        }

        // corrupt snapshot 4.zip
        corruptFile(new File(remoteDir, "4.zip"))

        withDB(remoteDir) { db =>
          // this should fail when trying to load from remote
          val ex = intercept[java.nio.file.NoSuchFileException] {
            db.load(4)
          }
          // would fail while trying to read the metadata file from the empty zip file
          assert(ex.getMessage.contains("/metadata"))
        }

        // Enable auto snapshot repair
        withSQLConf(SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED.key -> true.toString,
          SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING.key -> "1",
          SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY.key -> "5"
        ) {
          withDB(remoteDir) { db =>
            // this should now succeed
            db.load(4)
            assert(toStr(db.get("a")) == "0")
            db.put("e", "4")
            db.commit() // a new snapshot (5.zip) will be created since previous one is corrupt
            assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 1)
            assert(db.metricsOpt.get.loadedFromDfs === 1)
            db.doMaintenance() // upload snapshot 5.zip
          }

          // corrupt all snapshot files
          Seq(2, 5).foreach { v => corruptFile(new File(remoteDir, s"$v.zip")) }

          withDB(remoteDir) { db =>
            // this load should succeed due to auto repair, even though all snapshots are bad
            db.load(5)
            assert(toStr(db.get("b")) == "1")
            db.commit()
            assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 1)
            // All snapshots were corrupt; fallback to version 0 base and replay changelogs from DFS
            assert(db.metricsOpt.get.loadedFromDfs === 1)
          }
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled(
      "Auto snapshot repair with checkpoint format V2") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED.key -> false.toString,
      SQLConf.STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT.key -> "2"
    ) {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val versionToUniqueId = mutable.Map[Long, String]()

        // Build up state: 4 versions with snapshots at versions 2 and 4
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          db.load(0)
          db.put("a", "0")
          db.commit()
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)

          db.load(1)
          db.put("b", "1")
          db.commit() // snapshot is created
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)
          db.doMaintenance() // upload snapshot 2_{uuid}.zip

          db.load(2)
          db.put("c", "2")
          db.commit()
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)

          db.load(3)
          db.put("d", "3")
          db.commit() // snapshot is created
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)
          db.doMaintenance() // upload snapshot 4_{uuid}.zip
        }

        // Corrupt the latest V2 snapshot (version 4)
        val uuid4 = versionToUniqueId(4)
        corruptFile(new File(remoteDir, s"4_${uuid4}.zip"))

        // Without auto-repair, this should fail
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          val ex = intercept[java.nio.file.NoSuchFileException] {
            db.load(4)
          }
          assert(ex.getMessage.contains("/metadata"))
        }

        // With auto-repair enabled, should succeed by falling back to snapshot at version 2
        withSQLConf(SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED.key -> true.toString,
          SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING.key -> "1",
          SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY.key -> "5") {
          withDB(remoteDir, enableStateStoreCheckpointIds = true,
              versionToUniqueId = versionToUniqueId) { db =>
            db.load(4)
            assert(toStr(db.get("a")) == "0")
            assert(toStr(db.get("b")) == "1")
            assert(toStr(db.get("c")) == "2")
            assert(toStr(db.get("d")) == "3")
            db.put("e", "4")
            db.commit()
            assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 1)
            assert(db.metricsOpt.get.loadedFromDfs === 1)
            db.doMaintenance() // upload new snapshot
          }

          // Corrupt all V2 snapshot files - should fall back to version 0 + replay
          val uuid2 = versionToUniqueId(2)
          val uuid5 = versionToUniqueId(5)
          corruptFile(new File(remoteDir, s"2_${uuid2}.zip"))
          corruptFile(new File(remoteDir, s"5_${uuid5}.zip"))

          withDB(remoteDir, enableStateStoreCheckpointIds = true,
              versionToUniqueId = versionToUniqueId) { db =>
            db.load(5)
            assert(toStr(db.get("b")) == "1")
            db.commit()
            assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 1)
            assert(db.metricsOpt.get.loadedFromDfs === 1)
          }
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled(
      "V2 auto-repair respects maxChangeFileReplay limit") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED.key -> false.toString,
      SQLConf.STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT.key -> "2",
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED.key -> true.toString,
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING.key -> "1") {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val versionToUniqueId = mutable.Map[Long, String]()

        // Build 6 versions with snapshots at 2, 4, and 6
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          for (i <- 0 until 6) {
            db.load(i)
            db.put(s"k$i", s"v$i")
            db.commit()
            if (i > 0 && i % 2 == 1) db.doMaintenance() // snapshots at 2, 4, 6
          }
        }

        // Corrupt snapshots at version 6 and 4
        val uuid6 = versionToUniqueId(6)
        val uuid4 = versionToUniqueId(4)
        corruptFile(new File(remoteDir, s"6_${uuid6}.zip"))
        corruptFile(new File(remoteDir, s"4_${uuid4}.zip"))

        // With maxChangeFileReplay=2, snapshot 2 (4 changelogs away) should be
        // skipped, and version 0 (6 changelogs away) should also be skipped.
        // Auto-repair should fail since no eligible snapshot is within range.
        withSQLConf(
          SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY.key -> "2"
        ) {
          withDB(remoteDir, enableStateStoreCheckpointIds = true,
              versionToUniqueId = versionToUniqueId) { db =>
            intercept[StateStoreAutoSnapshotRepairFailed] {
              db.load(6)
            }
          }
        }

        // With maxChangeFileReplay=5, snapshot 2 (4 changelogs away) should be
        // eligible and auto-repair should succeed.
        withSQLConf(
          SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY.key -> "5"
        ) {
          withDB(remoteDir, enableStateStoreCheckpointIds = true,
              versionToUniqueId = versionToUniqueId) { db =>
            db.load(6)
            for (i <- 0 until 6) {
              assert(toStr(db.get(s"k$i")) == s"v$i")
            }
            db.commit()
            assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 1)
          }
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled(
      "V2 auto-repair followed by commit produces valid state for subsequent loads") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED.key -> false.toString,
      SQLConf.STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT.key -> "2",
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED.key -> true.toString,
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING.key -> "1",
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY.key -> "5"
    ) {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val versionToUniqueId = mutable.Map[Long, String]()

        // Build 4 versions with snapshots at 2 and 4
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          db.load(0)
          db.put("a", "0")
          db.commit()

          db.load(1)
          db.put("b", "1")
          db.commit()
          db.doMaintenance() // snapshot at 2

          db.load(2)
          db.put("c", "2")
          db.commit()

          db.load(3)
          db.put("d", "3")
          db.commit()
          db.doMaintenance() // snapshot at 4
        }

        // Corrupt snapshot at version 4
        val uuid4 = versionToUniqueId(4)
        corruptFile(new File(remoteDir, s"4_${uuid4}.zip"))

        // Auto-repair loads version 4 from snapshot 2 + replay, then commit version 5
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          db.load(4)
          assert(toStr(db.get("d")) == "3")
          db.put("e", "4")
          db.commit()
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 1)
          db.doMaintenance() // upload snapshot at version 5
        }

        // Reload version 5 in a fresh DB instance - verifies the lineage chain is intact
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          db.load(5)
          assert(toStr(db.get("a")) == "0")
          assert(toStr(db.get("b")) == "1")
          assert(toStr(db.get("c")) == "2")
          assert(toStr(db.get("d")) == "3")
          assert(toStr(db.get("e")) == "4")

          // Commit another version to verify the chain continues
          db.put("f", "5")
          db.commit()
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)
        }

        // Reload version 6 to verify continued integrity
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          db.load(6)
          assert(toStr(db.get("f")) == "5")
          db.commit()
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled(
      "V2 auto-repair with no snapshots falls back to version 0 + full replay") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED.key -> false.toString,
      // Set very high so no snapshots are ever created
      SQLConf.STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT.key -> "100",
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED.key -> true.toString,
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING.key -> "1",
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY.key -> "10"
    ) {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val versionToUniqueId = mutable.Map[Long, String]()

        // Build 4 versions with only changelogs (no snapshots due to high minDeltas)
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          for (i <- 0 until 4) {
            db.load(i)
            db.put(s"k$i", s"v$i")
            db.commit()
            db.doMaintenance() // no snapshot will be uploaded
          }
        }

        // Verify no snapshot files exist
        val snapshotFiles = dir.listFiles().filter(_.getName.endsWith(".zip"))
        assert(snapshotFiles.isEmpty, "Expected no snapshot files")

        // Loading should succeed via version 0 + full changelog replay.
        // getEligibleSnapshots returns empty (no snapshots in lineage),
        // AutoSnapshotLoader appends 0L, so we load version 0 and replay all changelogs.
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          db.load(4)
          for (i <- 0 until 4) {
            assert(toStr(db.get(s"k$i")) == s"v$i")
          }
          db.commit()
          // No auto-repair since version 0 is the first eligible and succeeds
          assert(db.metricsOpt.get.numSnapshotsAutoRepaired == 0)
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled(
      "V2 auto-repair with getFullLineage failure falls back using sparse lineage") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED.key -> false.toString,
      SQLConf.STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT.key -> "2",
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED.key -> true.toString,
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING.key -> "1",
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY.key -> "10"
    ) {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val versionToUniqueId = mutable.Map[Long, String]()

        // Build 4 versions with snapshots at 2 and 4
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          db.load(0)
          db.put("a", "0")
          db.commit()

          db.load(1)
          db.put("b", "1")
          db.commit()
          db.doMaintenance() // snapshot at 2

          db.load(2)
          db.put("c", "2")
          db.commit()

          db.load(3)
          db.put("d", "3")
          db.commit()
          db.doMaintenance() // snapshot at 4
        }

        // Corrupt snapshot at version 4 (to trigger auto-repair)
        val uuid4 = versionToUniqueId(4)
        corruptFile(new File(remoteDir, s"4_${uuid4}.zip"))

        // Also corrupt changelog at version 2 to break getFullLineage's backward walk.
        // getFullLineage reads changelogs from version 4 backward; corrupting version 2's
        // changelog means the backward walk will fail. The NonFatal catch should handle
        // this gracefully and repair using the sparse lineage (just version 4).
        // With sparse lineage, the only fallback is version 0 + full replay.
        val uuid2 = versionToUniqueId(2)
        corruptFile(new File(remoteDir, s"2_${uuid2}.changelog"))

        // When getFullLineage fails, we fall back to the sparse lineage which only
        // contains the target version. The version 0 fallback is rejected by the
        // lineage-completeness check inside loadSnapshotFromCheckpoint (sparse lineage
        // doesn't cover versions 1..3), so auto-repair fails with
        // StateStoreAutoSnapshotRepairFailed.
        withDB(remoteDir, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          intercept[StateStoreAutoSnapshotRepairFailed] {
            db.load(4)
          }
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled("SPARK-51922 - Changelog writer v1 with large key" +
    " does not cause UTFDataFormatException") {
    val remoteDir = Utils.createTempDir()

    withDB(remoteDir.toString) { db =>
      db.load(0)
      val key = new Array[Char](98304).mkString("") // Large key that would trigger UTFException
      // if handled incorrectly
      db.put(key, "0")
      db.commit()

      val changelogReader = db.fileManager.getChangelogReader(1)
      assert(changelogReader.version === 1)
      val entries = changelogReader.toSeq
      assert(entries.size == 1)
    }
  }

  private def commitVersions(db: RocksDB, versions: Seq[Int]): Unit = {
    versions.foreach { version =>
      db.load(version - 1)
      db.put(s"k$version", s"v$version")
      db.commit()
    }
  }

  private def inMemoryLineageVersions(db: RocksDB): Seq[Int] =
    db.lineageManager.getLineageForCurrVersion().map(_.version.toInt).toSeq

  private def changelogLineageVersions(
      db: RocksDB,
      version: Long,
      versionToUniqueId: mutable.Map[Long, String]): Seq[Int] = {
    val reader = db.fileManager.getChangelogReader(version, versionToUniqueId.get(version))
    try reader.lineage.map(_.version.toInt).toSeq finally reader.closeIfNeeded()
  }

  Seq(true -> (10 to 12), false -> (1 to 12)).foreach { case (truncate, expectedLineage) =>
    testWithChangelogCheckpointingEnabled("V2 reload from an older snapshot with " +
        s"truncateLineageOnLoad = $truncate starts the lineage at ${expectedLineage.head}") {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val conf = dbConf.copy(
          minDeltasForSnapshot = 5, compactOnCommit = false, truncateLineageOnLoad = truncate)
        val versionToUniqueId = mutable.Map[Long, String]()
        // Maintenance runs once at the end, so only the snapshot at version 10 is uploaded
        // and the changelogs keep the full lineage.
        withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          commitVersions(db, 1 to 12)
          db.doMaintenance()
        }

        withDB(remoteDir, version = 12, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          assertResult(expectedLineage)(inMemoryLineageVersions(db))
          commitVersions(db, Seq(13))
          assertResult(expectedLineage)(changelogLineageVersions(db, 13, versionToUniqueId))
        }
      }
    }
  }

  Seq(true -> (8 to 10), false -> (1 to 10)).foreach { case (truncate, expectedLineage) =>
    testWithChangelogCheckpointingEnabled("V2 restarts that never load a version with its own " +
        s"snapshot with truncateLineageOnLoad = $truncate start the lineage at " +
        s"${expectedLineage.head}") {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val conf = dbConf.copy(
          minDeltasForSnapshot = 2, compactOnCommit = false, truncateLineageOnLoad = truncate)
        val versionToUniqueId = mutable.Map[Long, String]()
        // Each run ends one version after its snapshot and uploads it after its last changelog,
        // so no restart loads a version that has its own snapshot, which would reset the lineage.
        Seq(0 -> (1 to 3), 3 -> (4 to 5), 5 -> (6 to 7), 7 -> (8 to 9), 9 -> (10 to 11))
          .foreach { case (loadVersion, versionsToCommit) =>
            withDB(remoteDir, version = loadVersion, conf = conf,
                enableStateStoreCheckpointIds = true, versionToUniqueId = versionToUniqueId) {
              db =>
                commitVersions(db, versionsToCommit)
                db.doMaintenance()
            }
          }

        withDB(remoteDir, version = 11, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          // Changelog 11 holds the lineage of run 5, which reloaded 9 from snapshot 8, then
          // committed 10.
          assertResult(expectedLineage)(changelogLineageVersions(db, 11, versionToUniqueId))
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled("V2 reload with truncateLineageOnLoad keeps the full " +
      "lineage when no snapshot was uploaded") {
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val conf = dbConf.copy(
        minDeltasForSnapshot = 100, compactOnCommit = false, truncateLineageOnLoad = true)
      val versionToUniqueId = mutable.Map[Long, String]()
      withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = true,
          versionToUniqueId = versionToUniqueId) { db =>
        commitVersions(db, 1 to 5)
      }

      // The load starts from version 0 and replays every changelog, so nothing is truncated.
      withDB(remoteDir, version = 5, conf = conf, enableStateStoreCheckpointIds = true,
          versionToUniqueId = versionToUniqueId) { db =>
        assertResult(1 to 5)(inMemoryLineageVersions(db))
      }
    }
  }

  testWithChangelogCheckpointingEnabled("V2 changelog written with truncateLineageOnLoad " +
      "loads with truncateLineageOnLoad off") {
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val conf = dbConf.copy(
        minDeltasForSnapshot = 5, compactOnCommit = false, truncateLineageOnLoad = true)
      val versionToUniqueId = mutable.Map[Long, String]()
      withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = true,
          versionToUniqueId = versionToUniqueId) { db =>
        commitVersions(db, 1 to 12)
        db.doMaintenance()
      }
      // Writes changelog 13 with the lineage truncated to start at snapshot 10.
      withDB(remoteDir, version = 12, conf = conf, enableStateStoreCheckpointIds = true,
          versionToUniqueId = versionToUniqueId) { db =>
        commitVersions(db, Seq(13))
      }

      // Loading with the conf off reads the checkpoint the way a release without truncation
      // on load does, so this checks that a rollback can still load it.
      withDB(remoteDir, version = 13, conf = conf.copy(truncateLineageOnLoad = false),
          enableStateStoreCheckpointIds = true, versionToUniqueId = versionToUniqueId) { db =>
        assertResult(10 to 13)(inMemoryLineageVersions(db))
        (1 to 13).foreach { i => assertResult(s"v$i")(toStr(db.get(s"k$i"))) }
      }
    }
  }

  testWithChangelogCheckpointingEnabled("V2 auto-repair finds an older snapshot through older " +
      "changelogs after the lineage was truncated on load") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED.key -> false.toString,
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED.key -> true.toString,
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING.key -> "1") {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val conf = dbConf.copy(
          minDeltasForSnapshot = 5, compactOnCommit = false, truncateLineageOnLoad = true)
        val versionToUniqueId = mutable.Map[Long, String]()

        withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          commitVersions(db, 1 to 5)
          db.doMaintenance() // uploads the snapshot at 5
          commitVersions(db, 6 to 12)
          db.doMaintenance() // uploads the snapshot at 10
        }
        // The reload truncates the lineage [5, 12] to [10, 12]. Then add a snapshot at 15.
        withDB(remoteDir, version = 12, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          assertResult(10 to 12)(inMemoryLineageVersions(db))
          commitVersions(db, 13 to 15)
          db.doMaintenance()
        }

        // Changelog 15 lists only snapshot 10. Corrupting 10 as well makes repair walk back
        // through changelog 10 to find snapshot 5, which the truncated lineage no longer lists.
        corruptFile(new File(remoteDir, s"15_${versionToUniqueId(15)}.zip"))
        corruptFile(new File(remoteDir, s"10_${versionToUniqueId(10)}.zip"))

        withDB(remoteDir, version = 15, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          (1 to 15).foreach { i => assertResult(s"v$i")(toStr(db.get(s"k$i"))) }
          assertResult(5 to 15)(inMemoryLineageVersions(db))
          db.commit()
          assertResult(1)(db.metricsOpt.get.numSnapshotsAutoRepaired)
        }
      }
    }
  }

  testWithChangelogCheckpointingEnabled("V2 auto-repair with truncateLineageOnLoad truncates " +
      "the lineage to the snapshot it falls back to") {
    withSQLConf(
      SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED.key -> false.toString,
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED.key -> true.toString,
      SQLConf.STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING.key -> "1") {
      withTempDir { dir =>
        val remoteDir = dir.getCanonicalPath
        val conf = dbConf.copy(
          minDeltasForSnapshot = 5, compactOnCommit = false, truncateLineageOnLoad = false)
        val versionToUniqueId = mutable.Map[Long, String]()

        // With truncation off, the lineage written after the reload at 12 still starts at 5.
        withDB(remoteDir, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          commitVersions(db, 1 to 5)
          db.doMaintenance() // uploads the snapshot at 5
        }
        withDB(remoteDir, version = 5, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          commitVersions(db, 6 to 12)
          db.doMaintenance() // uploads the snapshot at 10
        }
        withDB(remoteDir, version = 12, conf = conf, enableStateStoreCheckpointIds = true,
            versionToUniqueId = versionToUniqueId) { db =>
          commitVersions(db, 13 to 17)
          db.doMaintenance() // uploads the snapshot at 15
          assertResult(5 to 16)(changelogLineageVersions(db, 17, versionToUniqueId))
        }

        corruptFile(new File(remoteDir, s"15_${versionToUniqueId(15)}.zip"))

        withDB(remoteDir, version = 17, conf = conf.copy(truncateLineageOnLoad = true),
            enableStateStoreCheckpointIds = true, versionToUniqueId = versionToUniqueId) { db =>
          (1 to 17).foreach { i => assertResult(s"v$i")(toStr(db.get(s"k$i"))) }
          assertResult(10 to 17)(inMemoryLineageVersions(db))
          db.commit()
          assertResult(1)(db.metricsOpt.get.numSnapshotsAutoRepaired)
        }
      }
    }
  }

  // Test ensuring a race condition on no-overwrite filesystems (e.g., ABFS)
  // does not occur:
  // 1. Query run 1 uploads snapshot X.zip pointing to SST file Y.SST
  // 2. Query run 1 is cancelled before the commit log is written
  // 3. Query run 2 retries the batch, uploads Z.SST, tries to re-upload X.zip
  //    pointing to Z.SST. The zip overwrite silently fails on no-overwrite FS,
  //    but versionToRocksDBFiles maps version X -> Z.SST (stale)
  // 4. Maintenance/cleanup uses the stale in-memory mapping, sees Y.SST as
  //    untracked, and deletes it
  // 5. A subsequent query run tries to load X.zip from cloud, which still
  //    references Y.SST -> FileNotFoundException
  testWithChangelogCheckpointingEnabled("no-overwrite FS maintenance " +
    "does not delete SST files still referenced by zip in DFS") {
    withTempDir { dir =>
      val remoteDir = dir.getCanonicalPath
      val fmClass = "org.apache.spark.sql.execution.streaming.state." +
        "NoOverwriteFileSystemBasedCheckpointFileManager"
      val noOverwriteConf = new Configuration()
      noOverwriteConf.set(STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key, fmClass)
      noOverwriteConf.set(StreamExecution.RUN_ID_KEY, UUID.randomUUID().toString)

      // Snapshots at versions 10, 20, 30. With minVersionsToRetain = 2,
      // minVersionToRetain = 20, so version 10 is deleted and cleanup runs.
      // The fix fetches cloud metadata for the min retained version (20),
      // protecting run 1's SSTs referenced by the on-disk 20.zip.
      val conf = dbConf.copy(
        compactOnCommit = false,
        minVersionsToRetain = 2,
        minVersionsToDelete = 0,
        minDeltasForSnapshot = 10)

      // Phase 1: versions 1-19 (snapshot at 10, rest changelog-only).
      val localDir0 = Utils.createTempDir()
      val db0 = new RocksDB(
        remoteDir, conf = conf, localRootDir = localDir0,
        hadoopConf = noOverwriteConf,
        loggingId = s"[Thread-${Thread.currentThread.threadId}]")
      try {
        db0.load(0)
        db0.put("setup_key", "setup_value")
        db0.commit() // version 1
        db0.doMaintenance()
        for (v <- 2 to 19) {
          db0.load(v - 1)
          db0.put(s"setup_key_v$v", s"setup_value_v$v")
          db0.commit() // snapshot at v=10, changelog-only otherwise
          db0.doMaintenance()
        }
      } finally {
        db0.close()
      }

      val sstDir = new File(remoteDir, "SSTs")
      val setupSstFiles = if (sstDir.exists()) {
        sstDir.listFiles().filter(_.getName.endsWith(".sst")).map(_.getName).toSet
      } else {
        Set.empty[String]
      }

      // Phase 2: Run 1 commits version 20, creating 20.zip with run 1's SSTs.
      val localDir1 = Utils.createTempDir()
      val db1 = new RocksDB(
        remoteDir, conf = conf, localRootDir = localDir1,
        hadoopConf = noOverwriteConf,
        loggingId = s"[Thread-${Thread.currentThread.threadId}]")
      try {
        db1.load(19)
        db1.put("key", "value_from_run1")
        db1.commit() // version 20 -- snapshot queued
        db1.doMaintenance() // uploads 20.zip + run 1's SST files
      } finally {
        db1.close()
      }

      // Verify 20.zip was created
      val zipFilesAfterRun1 = new File(remoteDir).listFiles()
        .filter(_.getName.endsWith(".zip"))
      assert(zipFilesAfterRun1.exists(_.getName.startsWith("20")),
        s"Expected 20.zip after query run 1, found: " +
          s"${zipFilesAfterRun1.map(_.getName).mkString(", ")}")

      // Identify query run 1's SST files
      val sstFilesAfterRun1 = sstDir.listFiles()
        .filter(_.getName.endsWith(".sst")).map(_.getName).toSet
      val run1SstFiles = sstFilesAfterRun1 -- setupSstFiles
      assert(run1SstFiles.nonEmpty,
        "Expected new SST files from query run 1")

      // Phase 3: Run 2 (retry) commits version 20 again. 20.zip is not overwritten,
      // but the in-memory cache now maps version 20 to run 2's SSTs.
      val localDir2 = Utils.createTempDir()
      val db2 = new RocksDB(
        remoteDir,
        conf = conf,
        localRootDir = localDir2,
        hadoopConf = noOverwriteConf,
        loggingId = s"[Thread-${Thread.currentThread.threadId}]")
      try {
        db2.load(19)
        db2.put("key", "value_from_run2")
        db2.commit() // version 20 -- run 2's SSTs created, snapshot queued
        db2.doMaintenance() // run 2's SSTs uploaded, 20.zip silently not overwritten

        val sstFilesAfterRun2 = sstDir.listFiles()
          .filter(_.getName.endsWith(".sst")).map(_.getName).toSet
        val run2SstFiles = sstFilesAfterRun2 -- sstFilesAfterRun1
        assert(run2SstFiles.nonEmpty,
          "Expected new SST files from query run 2")

        // Phase 4: versions 21-30. Snapshot at 30 triggers cleanup
        // (minVersionToRetain = 20, deletes 10.zip).
        for (v <- 21 to 30) {
          db2.load(v - 1)
          db2.put(s"key_v$v", s"value_v$v")
          db2.commit()
          db2.doMaintenance()
        }

        // Run 1's SSTs survive cleanup: the fix fetches cloud metadata for
        // version 20, protecting files referenced by the on-disk 20.zip.
        val sstFilesAfterCleanup = sstDir.listFiles()
          .filter(_.getName.endsWith(".sst")).map(_.getName).toSet
        run1SstFiles.foreach { name =>
          assert(sstFilesAfterCleanup.contains(name),
            s"Expected run 1 SST file $name to still exist (protected by cloud " +
              s"metadata fetch), but it was deleted.")
        }

        // Phase 5: Fresh instance loads version 29 from 20.zip + changelogs.
        // Succeeds because run 1's SSTs (referenced by 20.zip) were preserved.
        val localDir3 = Utils.createTempDir()
        val db3 = new RocksDB(
          remoteDir,
          conf = conf,
          localRootDir = localDir3,
          hadoopConf = noOverwriteConf,
          loggingId = s"[Thread-${Thread.currentThread.threadId}]")
        try {
          db3.load(29)
          val value = new String(db3.get("key"), "UTF-8")
          assert(value == "value_from_run1",
            s"Expected stale value 'value_from_run1' from 20.zip (run 1's SSTs), " +
              s"but got '$value'")
        } finally {
          db3.close()
        }
      } finally {
        db2.close()
      }
    }
  }

  testWithChangelogCheckpointingEnabled("SPARK-52553 - v1 changelog with invalid version number" +
    " does not cause NumberFormatException") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        // In v1 changelog, the first key size would be written first in the file.
        // We want the first few bytes in the changelog file to represent the UTF-8 string "v)"
        // Because it has a prefix v, the changelog factory would try to parse ) as the version.
        val dfsChangelogFileMethod = PrivateMethod[Path](Symbol("dfsChangelogFile"))
        val changelogFilePath = db.fileManager invokePrivate dfsChangelogFileMethod(1L, None)

        val fileManagerMethod = PrivateMethod[CheckpointFileManager](Symbol("fm"))
        val fm = db.fileManager invokePrivate fileManagerMethod()

        val codecMethod = PrivateMethod[CompressionCodec](Symbol("codec"))
        val codec = db.fileManager invokePrivate codecMethod()

        // Write a changelog file (1.changelog) with the desired content
        val output = new DataOutputStream(codec.compressedOutputStream(
          fm.createAtomic(changelogFilePath, overwriteIfPossible = true)))
        // Write the string "v)"
        output.writeUTF("v)")
        output.close()

        // Now try to read the changelog file using changelog reader
        // It shouldn't throw NumberFormatException
        val changelogReader = db.fileManager.getChangelogReader(1)
        assert(changelogReader.version === 1)
        changelogReader.closeIfNeeded()
      }
    }
  }

  test("SPARK-52637: RocksDB compaction leading to incorrect file mapping during load " +
    "does not lead to versionID mismatch") {
    val sqlConf = new SQLConf
    sqlConf.setConf(
      SQLConf.STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT,
      1)
    val dbConf = RocksDBConf(StateStoreConf(sqlConf))

    withTempDir { remoteDir => withTempDir { localDir =>
      withDB(remoteDir.toString, localDir = localDir, conf = dbConf) { db =>
        db.load(0)
        db.commit()

        val workingDir = localDir.listFiles().filter(_.getName.startsWith("workingDir")).head

        logInfo(s"files: ${db.fileManager.listRocksDBFiles(workingDir)}")

        db.load(1)
        db.put("0", "0")
        db.commit()

        db.doMaintenance() // upload snapshot to remoteDir

        // confirm that sst files exist
        assert(db.fileManager.listRocksDBFiles(workingDir)._1.nonEmpty)
        db.fileManager.listRocksDBFiles(workingDir)._1
          .foreach(file => file.delete()) // simulate rocksdb compaction by removing SST files

        // confirm that there are entries in the mapping
        val fileMapping = PrivateMethod[RocksDBFileMapping](Symbol("rocksDBFileMapping"))
        val localFileMappings = PrivateMethod[mutable.Map[String, (Long, RocksDBImmutableFile)]](
          Symbol("localFileMappings"))
        val fileMappingObj = db invokePrivate fileMapping()
        val localFileMappingsObj = fileMappingObj invokePrivate localFileMappings()
        assert(localFileMappingsObj.exists { case (_, (version, _)) =>
          version >= 1
        })

        // reload version 1
        db.load(1)

        // ensure that there are no leftover fileMappings from the first load of version 1
        assert(!localFileMappingsObj.exists { case (_, (version, _)) =>
          version >= 1
        })
      }
    }}
  }

  testWithStateStoreCheckpointIds(
    "SPARK-54420: load with createEmpty creates empty store") { enableCkptId =>
      val remoteDir = Utils.createTempDir().toString
      new File(remoteDir).delete()
      var lastVersion = 0L
      var lastCheckpointInfo: Option[StateStoreCheckpointInfo] = None

      withDB(remoteDir, enableStateStoreCheckpointIds = enableCkptId) { db =>
        // loading batch 0 with loadEmpty = true
        db.load(0, None, loadEmpty = true)
        assert(iterator(db).isEmpty)
        db.put("a", "1")
        val (version1, checkpointInfoV1) = db.commit()
        assert(toStr(db.get("a")) === "1")

        // check we can load store normally even the previous one loadEmpty = true
        db.load(version1, checkpointInfoV1.stateStoreCkptId)
        db.put("b", "2")
        val (version2, _) = db.commit()
        assert(version2 === version1 + 1)
        assert(toStr(db.get("b")) === "2")
        assert(toStr(db.get("a")) === "1")

        // load an empty store
        db.load(version2, loadEmpty = true)
        db.put("c", "3")
        val (version3, _) = db.commit()
        assert(db.get("b") === null)
        assert(db.get("a") === null)
        assert(toStr(db.get("c")) === "3")
        assert(version3 === version2 + 1)

        // load 2 empty store in a row
        db.load(version3, loadEmpty = true)
        db.put("d", "4")

        val (version4, checkpointV4) = db.commit()
        assert(db.get("c") === null)
        assert(toStr(db.get("d")) === "4")
        lastVersion = version4
        lastCheckpointInfo = Option(checkpointV4)
        assert(lastVersion === version3 + 1)
      }

      withDB(remoteDir, enableStateStoreCheckpointIds = enableCkptId) { db =>
        db.load(lastVersion, lastCheckpointInfo.map(_.stateStoreCkptId).orNull)
        db.put("e", "5")
        db.commit()
        assert(db.iterator().map(toStr).toSet === Set(("d", "4"), ("e", "5")))
      }

      if (enableCkptId) {
        withDB(remoteDir, enableStateStoreCheckpointIds = enableCkptId) { db =>
          val ex = intercept[IllegalArgumentException] {
            db.load(
              lastVersion,
              lastCheckpointInfo.map(_.stateStoreCkptId).orNull,
              loadEmpty = true)
          }
          assert(ex.getMessage.contains("stateStoreCkptId should be empty when loadEmpty is true"))
        }
      }
  }

  test("SPARK-44639: Use Java tmp dir instead of configured local dirs on Yarn") {
    val conf = new Configuration()
    conf.set(StreamExecution.RUN_ID_KEY, UUID.randomUUID().toString)

    val provider = new RocksDBStateStoreProvider()
    provider.sparkConf = new SparkConfWithEnv(Map("CONTAINER_ID" -> "1"))
    provider.init(
      StateStoreId(
        "/checkpoint",
        0,
        0
      ),
      new StructType(),
      new StructType(),
      NoPrefixKeyStateEncoderSpec(new StructType()),
      false,
      new StateStoreConf(sqlConf),
      conf
    )

    assert(provider.rocksDB.localRootDir.getParent() == System.getProperty("java.io.tmpdir"))
  }

  test("prefixUpperBound computes correct exclusive upper bound") {
    def assertBound(input: Array[Byte], expected: Option[Seq[Byte]]): Unit = {
      assert(RocksDB.prefixUpperBound(input).map(_.toSeq) === expected)
    }

    // Normal increment
    assertBound(Array(0x01, 0x02, 0x03), Some(Seq(0x01, 0x02, 0x04)))

    // Single byte
    assertBound(Array(0x05), Some(Seq(0x06)))

    // Carry: last byte is 0xFF, so it's dropped and previous byte is incremented
    assertBound(Array(0x01, 0xFF.toByte), Some(Seq(0x02)))

    // Carry: trailing bytes after the incremented position are removed
    assertBound(Array(0x01, 0x02, 0xFF.toByte), Some(Seq(0x01, 0x03)))

    // Multiple carry
    assertBound(Array(0x01, 0xFF.toByte, 0xFF.toByte), Some(Seq(0x02)))

    // All 0xFF: no finite upper bound
    assertBound(Array(0xFF.toByte, 0xFF.toByte), None)

    // Single 0xFF
    assertBound(Array(0xFF.toByte), None)

    // Empty prefix
    assertBound(Array.empty[Byte], None)

    // Zero byte
    assertBound(Array(0x00.toByte), Some(Seq(0x01)))
  }

  /**
   * A native db that reads through `innerRocks` and tracks the iterators that scans create: how
   * often each is closed, and its read options and upper bound. Closing the i-th iterator fails
   * for every i in `failingCloses`, after the native iterator is closed. Closing the db only
   * counts the call, so the caller still owns `innerRocks`.
   */
  private class ScanTrackingRocksDB(
      innerRocks: NativeRocksDB,
      failingCloses: Set[Int],
      beforeIteratorClose: () => Unit)
    extends NativeRocksDB(innerRocks.getNativeHandle) {
    val iterators = mutable.ArrayBuffer.empty[RocksIterator]
    val readOptions = mutable.ArrayBuffer.empty[ReadOptions]
    val upperBounds = mutable.ArrayBuffer.empty[Option[AbstractSlice[_]]]
    val closeCounts = mutable.ArrayBuffer.empty[Int]
    @volatile var nativeCloseCalls = 0
    // The number of the next native iterator refreshes that fail.
    @volatile var failingRefreshes = 0
    // Whether new native iterators ignore the upper bound of their read options, as a RocksDB
    // that ignored a bound would.
    @volatile var ignoreUpperBounds = false

    override def newIterator(options: ReadOptions): RocksIterator = {
      val unboundedOptions = if (ignoreUpperBounds) Some(new ReadOptions()) else None
      val iterator = innerRocks.newIterator(unboundedOptions.getOrElse(options))
      val index = closeCounts.size
      closeCounts += 0
      val trackedIterator = new RocksIterator(innerRocks, iterator.getNativeHandle) {
        override def close(): Unit = {
          closeCounts(index) += 1
          try {
            beforeIteratorClose()
          } finally {
            disOwnNativeHandle()
            iterator.close()
            unboundedOptions.foreach(_.close())
          }
          if (failingCloses.contains(index)) {
            throw new IOException(
              if (index == 0) "scan close failure" else s"scan close failure $index")
          }
        }

        override def refresh(): Unit = {
          if (failingRefreshes > 0) {
            failingRefreshes -= 1
            throw new IOException("refresh failure")
          }
          super.refresh()
        }
      }
      iterators += trackedIterator
      readOptions += options
      upperBounds += Option(upperBoundField.get(options).asInstanceOf[AbstractSlice[_]])
      trackedIterator
    }

    override def close(): Unit = {
      nativeCloseCalls += 1
      disOwnNativeHandle()
    }

    override def closeE(): Unit = close()
  }

  /** The upper bound a [[ReadOptions]] holds on to while it is set. */
  private lazy val upperBoundField = {
    val field = classOf[ReadOptions].getDeclaredField("iterateUpperBoundSlice_")
    field.setAccessible(true)
    field
  }

  /** The native db field of [[RocksDB]]. */
  private lazy val nativeDBField = {
    val field = classOf[RocksDB].getDeclaredFields
      .find(f => f.getName == "db" || f.getName.endsWith("$$db"))
      .getOrElse(fail("RocksDB has no native db field"))
    field.setAccessible(true)
    field
  }

  /** Whether the native slice of `slice` is still allocated. */
  private def ownsHandle(slice: AbstractSlice[_]): Boolean = {
    // isOwningHandle of a slice is protected.
    val isOwningHandle = classOf[RocksMutableObject].getDeclaredMethod("isOwningHandle")
    isOwningHandle.setAccessible(true)
    isOwningHandle.invoke(slice).asInstanceOf[Boolean]
  }

  /**
   * Runs `func` with `db` reading through a [[ScanTrackingRocksDB]]. Closing the first native
   * iterator fails if `failFirstClose`, and closing the i-th one fails for every i in
   * `failingCloses`.
   */
  private def withScanTracking[T](
      db: RocksDB,
      failFirstClose: Boolean = false,
      failingCloses: Set[Int] = Set.empty,
      beforeIteratorClose: () => Unit = () => ())(
      func: ScanTrackingRocksDB => T): T = {
    val nativeDB = nativeDBField.get(db).asInstanceOf[NativeRocksDB]
    val failing = if (failFirstClose) failingCloses + 0 else failingCloses
    val trackingDB = new ScanTrackingRocksDB(nativeDB, failing, beforeIteratorClose)
    nativeDBField.set(db, trackingDB)
    try {
      func(trackingDB)
    } finally {
      nativeDBField.set(db, nativeDB)
      trackingDB.close()
    }
  }

  test("reusable probe scans refresh bounds and grow their bound storage") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "one")
        db.put("ba", "two")
        withScanTracking(db) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              assert(db.prefixScan("b".getBytes, reuseIterator = true).map(toStr).toList ===
                List("ba" -> "two"))
              db.put("aa", "updated")
              db.remove("ba")
              assert(db.rangeScan(Some("a".getBytes), Some("b".getBytes), reuseIterator = true)
                .map(toStr).toList === List("aa" -> "updated"))
              assert(db.prefixScan("b".getBytes, reuseIterator = true).isEmpty)
              assert(tracking.iterators.size === 1)
              val longKey = "c" * 100
              db.put(longKey, "large")
              assert(db.prefixScan(longKey.getBytes, reuseIterator = true).map(toStr).toList ===
                List(longKey -> "large"))
              assert(tracking.iterators.size === 2)
              assert(tracking.closeCounts.toList === List(1, 0))
              assert(db.prefixScan("a".getBytes, reuseIterator = true).map(toStr).toList ===
                List("aa" -> "updated"))
              assert(tracking.iterators.size === 2)
              // An unbounded scan is not pooled.
              assert(db.rangeScan(None, None, reuseIterator = true).map(toStr).toList ===
                List("aa" -> "updated", longKey -> "large"))
              assert(tracking.iterators.size === 3)
            }
          } finally {
            context.markTaskCompleted(None)
          }
          assert(tracking.closeCounts.forall(_ == 1))
          assert(tracking.readOptions.forall(!_.isOwningHandle))
        }
      }
    }
  }

  gridTest("reusable probe scans close idle and borrowed iterators on task completion")(
    for (borrowed <- Seq(false, true); outcome <- Seq("success", "failure", "cancellation"))
      yield (borrowed, outcome)) { case (borrowed, outcome) =>
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        withScanTracking(db) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              val scan = db.prefixScan("a".getBytes, reuseIterator = true)
              assert(scan.hasNext)
              if (!borrowed) scan.toList
              else assert(db.prefixScan("a".getBytes, reuseIterator = true).hasNext)
              val failure = if (outcome == "failure") {
                val error = new IOException("probe task failure")
                context.markTaskFailed(error)
                Some(error)
              } else {
                None
              }
              if (outcome == "cancellation") context.markInterrupted("probe cancellation")
              context.markTaskCompleted(failure)
              scan.closeIfNeeded()
              assert(tracking.closeCounts.forall(_ == 1))
              assert(tracking.readOptions.forall(!_.isOwningHandle))
              assert(tracking.upperBounds.toList.flatten.forall(!ownsHandle(_)))
              assert(db.numPooledScanIterators === 0)
            }
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }

  gridTest("a reusable range scan ends at its bound even if RocksDB does not")(
      Seq((false, true), (true, true), (true, false))) { case (useColumnFamilies, bounded) =>
    withTempDir { dir =>
      withDB(dir.getCanonicalPath, useColumnFamilies = useColumnFamilies) { db =>
        val cf = StateStore.DEFAULT_COL_FAMILY_NAME
        Seq("a1", "a2", "b1", "c1").foreach(db.put(_, "value", cf))
        if (useColumnFamilies) {
          // Keys of a column family created later, with a larger id, sort after the default one's.
          db.createColFamilyIfAbsent("other", isInternal = false)
          db.put("a0", "value", "other")
        }
        withScanTracking(db) { tracking =>
          tracking.ignoreUpperBounds = true
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              def keys(from: String, until: Option[String]): List[String] = db.rangeScan(
                Some(from.getBytes), until.map(_.getBytes), cf, reuseIterator = true)
                .map(toStr).map(_._1).toList
              if (bounded) {
                assert(keys("a", Some("c")) === List("a1", "a2", "b1"))
                // The pooled iterator is reused with a shorter bound.
                assert(keys("a", Some("b")) === List("a1", "a2"))
              } else {
                // The bound is the end of the column family.
                assert(keys("a", None) === List("a1", "a2", "b1", "c1"))
                assert(keys("b", None) === List("b1", "c1"))
              }
              assert(tracking.iterators.size === 1)
            }
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }

  gridTest("reusable scans honor each new bound over memtable and SST data")(
    for (reuse <- Seq(false, true); layout <- Seq("memtable", "flushed", "levels"))
      yield (reuse, layout)) { case (reuse, layout) =>
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        def nativeDB: NativeRocksDB = nativeDBField.get(db).asInstanceOf[NativeRocksDB]
        def key(i: Int): String = f"k$i%05d"
        val value = "v" * 100
        def flush(): Unit = {
          val options = new FlushOptions().setWaitForFlush(true)
          try nativeDB.flush(options) finally options.close()
        }
        layout match {
          case "memtable" =>
            (0 until 2000).foreach(i => db.put(key(i), value))
          case "flushed" =>
            (0 until 2000).foreach(i => db.put(key(i), value))
            flush()
          case "levels" =>
            (0 until 1000).foreach(i => db.put(key(i), value))
            flush()
            nativeDB.compactRange()
            (1000 until 2000).foreach(i => db.put(key(i), value))
            flush()
        }
        def filesAtLevel(level: Int): Int =
          nativeDB.getProperty(s"rocksdb.num-files-at-level$level").toInt
        layout match {
          case "memtable" => assert((0 to 6).forall(filesAtLevel(_) == 0))
          case "flushed" => assert(filesAtLevel(0) > 0)
          case "levels" => assert(filesAtLevel(0) > 0 && (1 to 6).exists(filesAtLevel(_) > 0))
        }
        def keys(scan: Iterator[ByteArrayPair]): Seq[String] = scan.map(toStr(_)._1).toList
        withScanTracking(db) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              def range(from: Int, until: Int): NextIterator[ByteArrayPair] = db.rangeScan(
                Some(key(from).getBytes), Some(key(until).getBytes), reuseIterator = reuse)
              // Keys of a range scan run to its end, where a pooled native iterator stops by
              // itself, not only because the scan checks its own end.
              def rangeKeys(from: Int, until: Int): Seq[String] = {
                val result = keys(range(from, until))
                if (reuse) assert(!tracking.iterators.head.isValid)
                result
              }
              assert(rangeKeys(10, 12) === (10 until 12).map(key))
              // A longer bound after a short one that ended inside the first data block.
              assert(rangeKeys(20, 300) === (20 until 300).map(key))
              // A shorter bound, sought forward in the block the previous scan stopped in.
              val partial = range(1001, 1900)
              assert(keys(partial.take(2)) === Seq(key(1001), key(1002)))
              partial.closeIfNeeded()
              assert(rangeKeys(1005, 1008) === (1005 until 1008).map(key))
              // A backward seek with a bound in another file, then a prefix scan.
              assert(rangeKeys(500, 1500) === (500 until 1500).map(key))
              assert(keys(db.prefixScan(key(150).getBytes, reuseIterator = reuse)) ===
                Seq(key(150)))
              assert(tracking.iterators.size === (if (reuse) 1 else 6))
            }
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }

  test("a failed refresh closes the pooled iterator and the next scan pools a new one") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "1")
        db.put("ab", "2")
        withScanTracking(db) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              assert(db.prefixScan("a".getBytes, reuseIterator = true).toList.size === 2)
              tracking.failingRefreshes = 1
              val error = intercept[IOException] {
                db.prefixScan("a".getBytes, reuseIterator = true)
              }
              assert(error.getMessage === "refresh failure")
              assert(tracking.closeCounts.toList === List(1))
              assert(db.numPooledScanIterators === 0)
              assert(db.prefixScan("a".getBytes, reuseIterator = true).map(toStr).toList ===
                List("aa" -> "1", "ab" -> "2"))
              assert(db.prefixScan("a".getBytes, reuseIterator = true).toList.size === 2)
              assert(tracking.iterators.size === 2)
              assert(db.numPooledScanIterators === 1)
            }
          } finally {
            context.markTaskCompleted(None)
          }
          assert(tracking.closeCounts.toList === List(1, 1))
        }
      }
    }
  }

  test("reusable scans outside a task are not pooled") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "1")
        withScanTracking(db) { tracking =>
          assert(TaskContext.get() == null)
          assert(db.prefixScan("a".getBytes, reuseIterator = true).map(toStr).toList ===
            List("aa" -> "1"))
          assert(db.rangeScan(Some("a".getBytes), Some("b".getBytes), reuseIterator = true)
            .map(toStr).toList === List("aa" -> "1"))
          assert(db.numPooledScanIterators === 0)
          assert(tracking.iterators.size === 2)
          assert(tracking.closeCounts.toList === List(1, 1))
        }
      }
    }
  }

  test("a closed reusable scan does not read the iterator a later scan reuses") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "1")
        db.put("ab", "2")
        withScanTracking(db) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              val closed = db.prefixScan("a".getBytes, reuseIterator = true)
              assert(toStr(closed.next()) === ("aa" -> "1"))
              closed.closeIfNeeded()
              // The later scan reuses the pooled iterator the closed scan read.
              val later = db.prefixScan("a".getBytes, reuseIterator = true)
              assert(later.hasNext)
              assert(tracking.iterators.size === 1)
              assert(!closed.hasNext)
              assert(later.map(toStr).toList === List("aa" -> "1", "ab" -> "2"))
            }
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }

  test("a partially consumed reusable scan makes later scans use fresh iterators") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "1")
        db.put("ab", "2")
        db.put("ba", "3")
        withScanTracking(db) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              val partial = db.prefixScan("a".getBytes, reuseIterator = true)
              assert(toStr(partial.next()) === ("aa" -> "1"))
              db.put("a0", "0")
              // The pooled iterator is in use, so these scans read fresh iterators.
              assert(db.prefixScan("a".getBytes, reuseIterator = true).map(toStr).toList ===
                List("a0" -> "0", "aa" -> "1", "ab" -> "2"))
              assert(db.prefixScan("b".getBytes, reuseIterator = true).map(toStr).toList ===
                List("ba" -> "3"))
              assert(tracking.iterators.size === 3)
              assert(tracking.closeCounts.toList === List(0, 1, 1))
              // The partial scan is not moved by the others.
              assert(partial.map(toStr).toList === List("ab" -> "2"))
              // Once it is done, the pooled iterator is reused and sees the latest writes.
              assert(db.prefixScan("a".getBytes, reuseIterator = true).map(toStr).toList ===
                List("a0" -> "0", "aa" -> "1", "ab" -> "2"))
              assert(tracking.iterators.size === 3)
            }
          } finally {
            context.markTaskCompleted(None)
          }
          assert(tracking.closeCounts.forall(_ == 1))
          assert(tracking.readOptions.forall(!_.isOwningHandle))
        }
      }
    }
  }

  gridTest("scan cleanup and native DB closure are serialized")(Seq(false, true)) { reuse =>
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        val closeStarted = new CountDownLatch(1)
        val allowClose = new CountDownLatch(1)
        withScanTracking(db, beforeIteratorClose = () => {
          closeStarted.countDown()
          assert(allowClose.await(30, TimeUnit.SECONDS))
        }) { tracking =>
          val context = TaskContext.empty()
          TaskContext.withTaskContext(context) {
            if (reuse) {
              // An exhausted reusable scan leaves its pooled iterator open and idle.
              assert(db.prefixScan("a".getBytes, reuseIterator = true).toList.nonEmpty)
            } else {
              assert(db.prefixScan("a".getBytes).hasNext)
            }
          }
          val cleanupResult = Promise[Unit]()
          val dbCloseResult = Promise[Unit]()
          val cleanupThread = new Thread("scan-cleanup") {
            override def run(): Unit = {
              cleanupResult.complete(Try(db.closeScanIterators(context)))
            }
          }
          val dbCloseThread = new Thread("db-close") {
            override def run(): Unit = {
              dbCloseResult.complete(Try(db.close()))
            }
          }
          cleanupThread.start()
          try {
            assert(closeStarted.await(10, TimeUnit.SECONDS))
            dbCloseThread.start()
            // Wait until the db close either went ahead or blocks on the scan cleanup.
            eventually(timeout(10.seconds)) {
              val threadInfo =
                ManagementFactory.getThreadMXBean.getThreadInfo(dbCloseThread.threadId)
              assert(tracking.nativeCloseCalls > 0 ||
                Option(threadInfo).exists(_.getLockOwnerId == cleanupThread.threadId))
            }
            assert(tracking.nativeCloseCalls === 0)
          } finally {
            allowClose.countDown()
            cleanupThread.join(10000)
            if (dbCloseThread.getState != Thread.State.NEW) dbCloseThread.join(10000)
            assert(!cleanupThread.isAlive)
            assert(!dbCloseThread.isAlive)
            context.markTaskCompleted(None)
          }
          ThreadUtils.awaitResult(cleanupResult.future, 10.seconds)
          ThreadUtils.awaitResult(dbCloseResult.future, 10.seconds)
          assert(tracking.nativeCloseCalls === 1)
        }
      }
    }
  }

  gridTest("a scan close failure does not prevent DB closure")(Seq(false, true)) { reuse =>
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        withScanTracking(db, failFirstClose = true) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              assert(db.prefixScan("a".getBytes, reuseIterator = reuse).hasNext)
            }
            // RocksDB.close() catches and logs any exception, so call closeDB directly to check
            // that it does not throw the scan close failure when ignoreException is true.
            db.invokePrivate(PrivateMethod[Unit](Symbol("closeDB"))(true))
            assert(tracking.closeCounts.toList === List(1))
            assert(tracking.nativeCloseCalls === 1)
            assert(tracking.readOptions.forall(!_.isOwningHandle))
            assert(tracking.upperBounds.toList.flatten.forall(!ownsHandle(_)))
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }

  test("a failed native iterator close still releases its read options and upper bound") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        withScanTracking(db, failFirstClose = true) { tracking =>
          val context = TaskContext.empty()
          try {
            val scan = TaskContext.withTaskContext(context) {
              db.prefixScan("a".getBytes)
            }
            assert(tracking.upperBounds.toList.flatten.map(ownsHandle) === List(true))
            val error = intercept[IOException] {
              scan.closeIfNeeded()
            }
            assert(error.getMessage === "scan close failure")
            assert(tracking.readOptions.forall(!_.isOwningHandle))
            assert(tracking.upperBounds.toList.flatten.map(ownsHandle) === List(false))
          } finally {
            context.markTaskCompleted(None)
          }
          assert(tracking.closeCounts.toList === List(1))
        }
      }
    }
  }

  test("completed scans share one task completion listener") {
    var completionListeners = 0
    val taskContext = new TaskContextImpl(
      0, 0, 0, 0, 0, 0, null, new Properties, null, cpuAmount = BigDecimal(1)) {
      override def addTaskCompletionListener(listener: TaskCompletionListener): this.type = {
        completionListeners += 1
        super.addTaskCompletionListener(listener)
      }
    }

    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        TaskContext.withTaskContext(taskContext) {
          try {
            (0 until 100).foreach { _ =>
              assert(db.prefixScan("a".getBytes).toList.nonEmpty)
              assert(db.rangeScan(Some("a".getBytes), Some("b".getBytes)).toList.nonEmpty)
            }
            assert(completionListeners == 1)
          } finally {
            taskContext.markTaskCompleted(None)
          }
        }
      }
    }
  }

  test("a task registers one scan cleanup listener across reloads and lease releases") {
    var completionListeners = 0
    val taskContext = new TaskContextImpl(
      0, 0, 0, 0, 0, 0, null, new Properties, null, cpuAmount = BigDecimal(1)) {
      override def addTaskCompletionListener(listener: TaskCompletionListener): this.type = {
        completionListeners += 1
        super.addTaskCompletionListener(listener)
      }
    }

    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        db.commit()
        TaskContext.withTaskContext(taskContext) {
          try {
            assert(db.prefixScan("a".getBytes).hasNext)
            // Loading another version closes and reopens the db, closing the open scan.
            db.load(0)
            db.put("ab", "value")
            assert(db.prefixScan("a".getBytes).hasNext)
            // As before a store lease is released.
            db.closeScanIterators(taskContext)
            assert(db.rangeScan(None, None).hasNext)
            assert(completionListeners == 1)
          } finally {
            taskContext.markTaskCompleted(None)
          }
        }
      }
    }
  }

  gridTest("scan resources close exactly once")(
    Seq("success", "failure", "cancellation")) { outcome =>
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        withScanTracking(db) { tracking =>
          val taskContext = TaskContext.empty()
          var released = false
          taskContext.addTaskCompletionListener[Unit] { _ =>
            assert(tracking.iterators.forall(!_.isOwningHandle))
            assert(tracking.readOptions.forall(!_.isOwningHandle))
            released = true
          }
          TaskContext.withTaskContext(taskContext) {
            try {
              assert(db.prefixScan("a".getBytes).map(toStr).toList == List("aa" -> "value"))
              assert(db.rangeScan(None, None).map(toStr).toList == List("aa" -> "value"))
              assert(db.prefixScan("missing".getBytes).isEmpty)
              assert(db.rangeScan(Some("b".getBytes), None).isEmpty)
              assert(tracking.iterators.forall(!_.isOwningHandle))
              assert(tracking.readOptions.forall(!_.isOwningHandle))

              val explicit = db.prefixScan("a".getBytes)
              explicit.closeIfNeeded()
              explicit.closeIfNeeded()
              assert(!tracking.iterators.last.isOwningHandle)
              assert(!tracking.readOptions.last.isOwningHandle)

              assert(db.prefixScan("a".getBytes).hasNext)
              assert(db.rangeScan(None, None).hasNext)
              assert(tracking.iterators.count(_.isOwningHandle) == 2)
              val error = if (outcome == "failure") {
                val failure = new IOException("task failure")
                taskContext.markTaskFailed(failure)
                Some(failure)
              } else {
                None
              }
              if (outcome == "cancellation") {
                taskContext.markInterrupted("task cancellation")
              }
              taskContext.markTaskCompleted(error)
              assert(released)
              assert(tracking.closeCounts.forall(_ == 1))
            } finally {
              taskContext.markTaskCompleted(None)
            }
          }
        }
      }
    }
  }

  /**
   * A `BarrierTaskContext` and the `TaskContextImpl` it wraps, which the caller completes. As in
   * a barrier task, `TaskContext.get()` is to return the former, while completion listeners are
   * called with the latter.
   */
  private def newBarrierTaskContext(): (BarrierTaskContext, TaskContextImpl) = {
    // Constructing a BarrierTaskContext looks up the driver's barrier coordinator, which the
    // scheduler registers when the first barrier stage runs.
    spark.sparkContext.parallelize(Seq(1), 1).barrier().mapPartitions(it => it).collect()
    val inner = TaskContext.empty()
    (new BarrierTaskContext(inner), inner)
  }

  test("a barrier task closes its open scans and stops being tracked when it completes") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        db.put("ab", "value")
        withScanTracking(db) { tracking =>
          val (barrierContext, taskContext) = newBarrierTaskContext()
          try {
            TaskContext.withTaskContext(barrierContext) {
              assert(db.prefixScan("a".getBytes).hasNext)
              assert(db.rangeScan(Some("a".getBytes), Some("b".getBytes)).hasNext)
              // An exhausted reusable scan leaves its pooled iterator idle.
              assert(db.prefixScan("a".getBytes, reuseIterator = true).toList.size === 2)
            }
            assert(db.numTrackedScans(barrierContext) === Some(2))
            assert(db.numPooledScanIterators === 1)
            taskContext.markTaskCompleted(None)
            assert(db.numPooledScanIterators === 0)
            assert(tracking.closeCounts.toList === List(1, 1, 1))
            assert(tracking.readOptions.forall(!_.isOwningHandle))
            assert(tracking.upperBounds.toList.flatten.forall(!ownsHandle(_)))
            assert(db.numTrackedScans(barrierContext) === None)
            assert(db.numTrackedScans(taskContext) === None)
          } finally {
            taskContext.markTaskCompleted(None)
          }
        }
      }
    }
  }

  test("scan cleanup is scoped to the owning task") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        withScanTracking(db) { tracking =>
          val firstTask = TaskContext.empty()
          val secondTask = TaskContext.empty()
          try {
            TaskContext.withTaskContext(firstTask) {
              assert(db.prefixScan("a".getBytes).hasNext)
            }
            val secondScan = TaskContext.withTaskContext(secondTask) {
              db.rangeScan(None, None)
            }
            firstTask.markTaskCompleted(None)
            assert(!tracking.iterators.head.isOwningHandle)
            assert(tracking.iterators.last.isOwningHandle)
            assert(secondScan.map(toStr).toList == List("aa" -> "value"))
            secondTask.markTaskCompleted(None)
            assert(tracking.closeCounts.toList == List(1, 1))
          } finally {
            firstTask.markTaskCompleted(None)
            secondTask.markTaskCompleted(None)
          }
        }
      }
    }
  }

  Seq("completes", "has its scans closed before it ends").foreach { howEnded =>
    test(s"pooled iterators are scoped to their task when the first task $howEnded") {
      withTempDir { dir =>
        withDB(dir.getCanonicalPath) { db =>
          db.put("aa", "1")
          db.put("ab", "2")
          db.put("ba", "3")
          withScanTracking(db) { tracking =>
            val firstTask = TaskContext.empty()
            val secondTask = TaskContext.empty()
            try {
              TaskContext.withTaskContext(firstTask) {
                // An exhausted scan leaves the first task's pooled iterator idle.
                assert(db.prefixScan("b".getBytes, reuseIterator = true).map(toStr).toList ===
                  List("ba" -> "3"))
              }
              // The second task's pooled iterator stays borrowed by a scan read halfway.
              val borrowed = TaskContext.withTaskContext(secondTask) {
                val scan = db.prefixScan("a".getBytes, reuseIterator = true)
                assert(toStr(scan.next()) === ("aa" -> "1"))
                scan
              }
              assert(db.numPooledScanIterators === 2)

              if (howEnded == "completes") {
                firstTask.markTaskCompleted(None)
              } else {
                db.closeScanIterators(firstTask)
              }
              assert(db.numPooledScanIterators === 1)
              assert(tracking.closeCounts.toList === List(1, 0))
              assert(tracking.iterators.last.isOwningHandle)
              assert(borrowed.map(toStr).toList === List("ab" -> "2"))

              secondTask.markTaskCompleted(None)
              assert(db.numPooledScanIterators === 0)
              assert(tracking.closeCounts.toList === List(1, 1))
            } finally {
              firstTask.markTaskCompleted(None)
              secondTask.markTaskCompleted(None)
            }
          }
        }
      }
    }
  }

  test("scans registered after task completion are closed immediately") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        withScanTracking(db) { tracking =>
          val taskContext = TaskContext.empty()
          taskContext.markTaskCompleted(None)
          TaskContext.withTaskContext(taskContext) {
            db.prefixScan("a".getBytes)
            db.rangeScan(None, None)
          }
          assert(tracking.iterators.forall(!_.isOwningHandle))
          assert(tracking.readOptions.forall(!_.isOwningHandle))
          assert(tracking.closeCounts.toList == List(1, 1))
        }
      }
    }
  }

  test("scan cleanup continues after a native close failure") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        withScanTracking(db, failFirstClose = true) { tracking =>
          val taskContext = TaskContext.empty()
          TaskContext.withTaskContext(taskContext) {
            try {
              val prefix = db.prefixScan("a".getBytes)
              val range = db.rangeScan(None, None)
              val error = intercept[TaskCompletionListenerException] {
                taskContext.markTaskCompleted(None)
              }
              assert(error.getMessage.contains("scan close failure"))
              assert(tracking.iterators.forall(!_.isOwningHandle))
              assert(tracking.readOptions.forall(!_.isOwningHandle))
              assert(db.numTrackedScans(taskContext) === None)
              prefix.closeIfNeeded()
              range.closeIfNeeded()
              assert(tracking.closeCounts.toList == List(1, 1))
            } finally {
              taskContext.markTaskCompleted(None)
            }
          }
        }
      }
    }
  }

  /**
   * A provider for the lease tests, whose stores wait at most `lockAcquireTimeoutMs` to acquire
   * a lease, so that with a short timeout an unreleased lease fails the next acquisition quickly.
   */
  private def newLeaseTestProvider(
      dir: File,
      lockAcquireTimeoutMs: Long = 120000L): RocksDBStateStoreProvider = {
    val provider = new RocksDBStateStoreProvider()
    val schema = new StructType().add("value", IntegerType)
    val providerConf = new Configuration(hadoopConf)
    providerConf.set(StreamExecution.RUN_ID_KEY, UUID.randomUUID().toString)
    val storeConf = withSQLConf(
        s"${RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX}.lockAcquireTimeoutMs" ->
          lockAcquireTimeoutMs.toString) {
      new StateStoreConf(SQLConf.get)
    }
    provider.init(
      StateStoreId(dir.getCanonicalPath, 0, 0),
      schema,
      schema,
      NoPrefixKeyStateEncoderSpec(schema),
      useColumnFamilies = false,
      storeConf = storeConf,
      hadoopConf = providerConf,
      stateSchemaProvider = None)
    provider
  }

  /**
   * In `taskContext`, commits version 1 with a scan run during that first lease, so that the
   * task's scan cleanup listener is registered before the second lease's listener, then takes a
   * second lease (version 1, uncommitted). Task completion listeners run in reverse order, so
   * the second lease's listener is the first to see the task's open scans.
   */
  private def takeSecondLease(
      provider: RocksDBStateStoreProvider,
      taskContext: TaskContext): Unit = TaskContext.withTaskContext(taskContext) {
    val projection = UnsafeProjection.create(new StructType().add("value", IntegerType))
    val firstStore = provider.getStore(0)
    firstStore.put(projection(InternalRow(1)).copy(), projection(InternalRow(2)))
    assert(provider.rocksDB.prefixScan(Array.emptyByteArray).toList.nonEmpty)
    firstStore.commit()
    provider.getStore(1)
  }

  gridTest("scan cleanup precedes release of a later store lease")(
      Seq("TaskContextImpl", "BarrierTaskContext")) { contextKind =>
    withTempDir { dir =>
      val provider = newLeaseTestProvider(dir)
      // Listeners are added to `context` and called with `taskContext`, which is the same object
      // unless `context` is a barrier task's context.
      val (context, taskContext) = if (contextKind == "BarrierTaskContext") {
        newBarrierTaskContext()
      } else {
        val impl = TaskContext.empty()
        (impl, impl)
      }
      try {
        takeSecondLease(provider, context)
        // The lease listener aborts the uncommitted second lease, which rolls the db back to no
        // loaded version: a scan closed before that still sees version 1 loaded.
        var loadedVersionAtScanClose: Option[Long] = None
        withScanTracking(provider.rocksDB, beforeIteratorClose = () => {
          loadedVersionAtScanClose = Some(
            provider.rocksDB.invokePrivate(PrivateMethod[Long](Symbol("loadedVersion"))()))
        }) { tracking =>
          try {
            TaskContext.withTaskContext(context) {
              assert(provider.rocksDB.rangeScan(None, None).hasNext)
            }
            taskContext.markTaskCompleted(None)
            assert(tracking.closeCounts.toList == List(1))
            assert(tracking.readOptions.forall(!_.isOwningHandle))
            assert(loadedVersionAtScanClose === Some(1L))
            assert(provider.rocksDB.numTrackedScans(context) === None)
          } finally {
            taskContext.markTaskCompleted(None)
          }
        }
      } finally {
        Utils.tryWithSafeFinally {
          taskContext.markTaskCompleted(None)
        } {
          provider.close()
        }
      }
    }
  }

  test("a scan close failure still releases the store lease") {
    withTempDir { dir =>
      val provider = newLeaseTestProvider(dir, lockAcquireTimeoutMs = 5000L)
      val taskContext = TaskContext.empty()
      try {
        takeSecondLease(provider, taskContext)
        withScanTracking(provider.rocksDB, failFirstClose = true) { tracking =>
          try {
            TaskContext.withTaskContext(taskContext) {
              assert(provider.rocksDB.rangeScan(None, None).hasNext)
            }
            val error = intercept[TaskCompletionListenerException] {
              taskContext.markTaskCompleted(None)
            }
            assert(error.getMessage.contains("scan close failure"))
            assert(tracking.closeCounts.toList == List(1))
          } finally {
            taskContext.markTaskCompleted(None)
          }
        }
        // The lease was released: another task gets the store at once.
        val nextTask = TaskContext.empty()
        try {
          TaskContext.withTaskContext(nextTask) {
            provider.getStore(1).abort()
          }
        } finally {
          nextTask.markTaskCompleted(None)
        }
      } finally {
        Utils.tryWithSafeFinally {
          taskContext.markTaskCompleted(None)
        } {
          provider.close()
        }
      }
    }
  }

  test("a scan close failure fails a load after the native DB is closed") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        db.commit()
        withScanTracking(db, failFirstClose = true) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              assert(db.prefixScan("a".getBytes).hasNext)
            }
            // Loading another version closes the db with ignoreException = false.
            val error = intercept[IOException] {
              db.load(0)
            }
            assert(error.getMessage === "scan close failure")
            assert(tracking.closeCounts.toList === List(1))
            assert(tracking.nativeCloseCalls === 1)
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }

  test("the first scan close failure is thrown with the later ones suppressed") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        withScanTracking(db, failingCloses = Set(0, 1, 2)) { tracking =>
          val context = TaskContext.empty()
          try {
            TaskContext.withTaskContext(context) {
              (0 until 3).foreach(_ => assert(db.prefixScan("a".getBytes).hasNext))
            }
            val error = intercept[IOException] {
              db.closeScanIterators(context)
            }
            assert(error.getSuppressed.length === 2)
            assert((error +: error.getSuppressed.toSeq).map(_.getMessage).toSet ===
              Set("scan close failure", "scan close failure 1", "scan close failure 2"))
            assert(tracking.closeCounts.toList === List(1, 1, 1))
            assert(tracking.readOptions.forall(!_.isOwningHandle))
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }

  test("many scans in a task leave no native iterators open") {
    withTempDir { dir =>
      withDB(dir.getCanonicalPath) { db =>
        db.put("aa", "value")
        db.put("ab", "value")
        withScanTracking(db) { tracking =>
          val taskContext = TaskContext.empty()
          try {
            TaskContext.withTaskContext(taskContext) {
              val openScans = (0 until 1000).flatMap { i =>
                if (i % 2 == 0) {
                  assert(db.prefixScan("a".getBytes).toList.size === 2)
                  None
                } else {
                  val scan = db.rangeScan(Some("a".getBytes), Some("b".getBytes))
                  assert(scan.hasNext)
                  Some(scan)
                }
              }
              // Exhausted scans are closed at once; partially consumed ones stay open. Only the
              // open ones stay tracked.
              assert(tracking.iterators.count(_.isOwningHandle) === 500)
              assert(db.numTrackedScans(taskContext) === Some(500))
              openScans.take(100).foreach(_.closeIfNeeded())
              assert(tracking.iterators.count(_.isOwningHandle) === 400)
              assert(db.numTrackedScans(taskContext) === Some(400))
            }
            taskContext.markTaskCompleted(None)
            assert(db.numTrackedScans(taskContext) === None)
            assert(tracking.iterators.size === 1000)
            assert(tracking.closeCounts.forall(_ == 1))
            assert(tracking.readOptions.forall(!_.isOwningHandle))
          } finally {
            taskContext.markTaskCompleted(None)
          }
        }
      }
    }
  }

  testWithColumnFamilies(
    "prefixScan returns only keys matching the prefix",
    TestWithBothChangelogCheckpointingEnabledAndDisabled) { colFamiliesEnabled =>
    val remoteDir = Utils.createTempDir().getAbsolutePath

    withDB(remoteDir, useColumnFamilies = colFamiliesEnabled) { db =>
      val cfName = if (colFamiliesEnabled) {
        val cf = "testCF"
        db.createColFamilyIfAbsent(cf, isInternal = false)
        cf
      } else {
        StateStore.DEFAULT_COL_FAMILY_NAME
      }

      db.put("aa1", "v1", cfName)
      db.put("aa2", "v2", cfName)
      db.put("ab1", "v3", cfName)
      db.put("bb1", "v4", cfName)
      db.commit()

      db.load(1)

      val resultAA = db.prefixScan("aa".getBytes, cfName).map(toStr).toSeq
      assert(resultAA.map(_._1).toSet === Set("aa1", "aa2"))
      assert(resultAA.size === 2)

      val resultAB = db.prefixScan("ab".getBytes, cfName).map(toStr).toSeq
      assert(resultAB.map(_._1).toSet === Set("ab1"))
      assert(resultAB.size === 1)

      val resultBB = db.prefixScan("bb".getBytes, cfName).map(toStr).toSeq
      assert(resultBB.map(_._1).toSet === Set("bb1"))
      assert(resultBB.size === 1)

      val resultCC = db.prefixScan("cc".getBytes, cfName).map(toStr).toSeq
      assert(resultCC.isEmpty)

      val resultA = db.prefixScan("a".getBytes, cfName).map(toStr).toSeq
      assert(resultA.map(_._1).toSet === Set("aa1", "aa2", "ab1"))
      assert(resultA.size === 3)
    }
  }

  private def dbConf = RocksDBConf(StateStoreConf(SQLConf.get.clone()))

  class RocksDBCheckpointFormatV2(
      dfsRootDir: String,
      conf: RocksDBConf,
      localRootDir: File = Utils.createTempDir(),
      hadoopConf: Configuration = new Configuration,
      loggingId: String = "",
      useColumnFamilies: Boolean = false,
      val versionToUniqueId : mutable.Map[Long, String] = mutable.Map[Long, String]())
    extends RocksDB(dfsRootDir, conf, localRootDir, hadoopConf, loggingId,
      useColumnFamilies, enableStateStoreCheckpointIds = true) {

    override def load(
        version: Long,
        ckptId: Option[String] = None,
        readOnly: Boolean = false,
        loadEmpty: Boolean = false): RocksDB = {
      // When a ckptId is defined, it means the test is explicitly using v2 semantic
      // When it is not, it is possible that implicitly uses it.
      // So still do a versionToUniqueId.get
      ckptId match {
        case Some(_) => super.load(version, ckptId, readOnly, loadEmpty)
        case None => super.load(
          version,
          if (!loadEmpty) versionToUniqueId.get(version) else None,
          readOnly,
          loadEmpty)
      }
    }

    override def commit(
        forceSnapshotOnCommit: Boolean = false
      ): (Long, StateStoreCheckpointInfo) = {
      val ret = super.commit(forceSnapshotOnCommit)
      // update versionToUniqueId from lineageManager
      lineageManager.getLineageForCurrVersion().foreach {
        case LineageItem(version, id) => versionToUniqueId.getOrElseUpdate(version, id)
      }
      ret
    }
  }

  // withDB override with checkpoint format v2
  def withDB[T](
      remoteDir: String,
      version: Int = 0,
      conf: RocksDBConf = dbConf,
      hadoopConf: Configuration = hadoopConf,
      useColumnFamilies: Boolean = false,
      enableStateStoreCheckpointIds: Boolean = false,
      // versionToUniqueId is used in checkpoint format v2, it simulates the lineage
      // stored in the commit log. The lineage will be automatically updated in db.commit()
      // When testing V2, please create a versionToUniqueId map
      // and call versionToUniqueId.get(version) in the db.load() function.
      // In V1, versionToUniqueId is not used and versionToUniqueId.get(version) returns None.
      versionToUniqueId : mutable.Map[Long, String] = mutable.Map[Long, String](),
      localDir: File = Utils.createTempDir())(
      func: RocksDB => T): T = {
    var db: RocksDB = null
    try {
      db = if (enableStateStoreCheckpointIds) {
        new RocksDBCheckpointFormatV2(
          remoteDir,
          conf = conf,
          localRootDir = localDir,
          hadoopConf = hadoopConf,
          loggingId = s"[Thread-${Thread.currentThread.threadId}]",
          useColumnFamilies = useColumnFamilies,
          versionToUniqueId = versionToUniqueId)
      } else {
        new RocksDB(
          remoteDir,
          conf = conf,
          localRootDir = localDir,
          hadoopConf = hadoopConf,
          loggingId = s"[Thread-${Thread.currentThread.threadId}]",
          useColumnFamilies = useColumnFamilies)
      }
      db.load(version, versionToUniqueId.get(version))
      if (useColumnFamilies) {
        db.createColFamilyIfAbsent(StateStore.DEFAULT_COL_FAMILY_NAME, isInternal = false)
      }
      func(db)
    } finally {
      if (useColumnFamilies && db != null) {
        db.removeColFamilyIfExists(StateStore.DEFAULT_COL_FAMILY_NAME)
      }
      if (db != null) {
        db.close()
      }
    }
  }

  def generateFiles(dir: String, fileToLengths: Seq[(String, Int)]): Unit = {
    fileToLengths.foreach { case (fileName, length) =>
      val file = new File(dir, fileName)
      file.getParentFile().mkdirs()
      Files.writeString(file.toPath, "a".repeat(length))
    }
  }

  def saveCheckpointFiles(
      fileManager: RocksDBFileManager,
      fileToLengths: Seq[(String, Int)],
      version: Int,
      numKeys: Int,
      fileMapping: RocksDBFileMapping,
      numInternalKeys: Int = 0,
      checkpointUniqueId: Option[String] = None,
      verifyNonEmptyFilesInZip: Boolean = true): Unit = {
    val checkpointDir = Utils.createTempDir().getAbsolutePath // local dir to create checkpoints
    generateFiles(checkpointDir, fileToLengths)
    val (dfsFileSuffix, immutableFileMapping) = fileMapping.createSnapshotFileMapping(
      fileManager, checkpointDir, version)
    fileManager.saveCheckpointToDfs(
      checkpointDir,
      version,
      numKeys,
      numInternalKeys,
      immutableFileMapping,
      checkpointUniqueId = checkpointUniqueId,
      verifyNonEmptyFilesInZip = verifyNonEmptyFilesInZip)

    val snapshotInfo = RocksDBVersionSnapshotInfo(version, dfsFileSuffix)
    fileMapping.snapshotsPendingUpload.remove(snapshotInfo)
  }

  def loadAndVerifyCheckpointFiles(
      fileManager: RocksDBFileManager,
      verificationDir: String,
      version: Int,
      expectedFiles: Seq[(String, Int)],
      expectedNumKeys: Int,
      fileMapping: RocksDBFileMapping,
      checkpointUniqueId: Option[String] = None): Unit = {
    val metadata = fileManager.loadCheckpointFromDfs(
      version, verificationDir, fileMapping, checkpointUniqueId)
    val filesAndLengths =
      listFiles(verificationDir).map(f => f.getName -> f.length).toSet ++
      listFiles(verificationDir + "/archive").map(f => s"archive/${f.getName}" -> f.length()).toSet
    assert(filesAndLengths === expectedFiles.toSet)
    assert(metadata.numKeys === expectedNumKeys)
  }

  implicit def toFile(path: String): File = new File(path)

  implicit def toArray(str: String): Array[Byte] = if (str != null) str.getBytes else null

  implicit def toStr(bytes: Array[Byte]): String = if (bytes != null) new String(bytes) else null

  def toStr(kv: ByteArrayPair): (String, String) = (toStr(kv.key), toStr(kv.value))

  def iterator(db: RocksDB): Iterator[(String, String)] = db.iterator().map(toStr)

  /** Overwrite a file with empty content to simulate corruption. */
  def corruptFile(file: File): Unit =
    new PrintWriter(file) { close() }

  def listFiles(file: File): Seq[File] = {
    if (!file.exists()) return Seq.empty
    file.listFiles.filter(file => !file.getName.endsWith("crc") && !file.isDirectory)
      .toImmutableArraySeq
  }

  def listFiles(file: String): Seq[File] = listFiles(new File(file))
}

object RocksDBSuite {
  @volatile var singleton: RocksDB = _

  def withSingletonDB[T](func: => T): T = {
    try {
      singleton = new RocksDB(
        dfsRootDir = Utils.createTempDir().getAbsolutePath,
        conf = RocksDBConf().copy(compactOnCommit = false, minVersionsToRetain = 100),
        hadoopConf = new Configuration(),
        loggingId = s"[Thread-${Thread.currentThread.threadId}]")

      func
    } finally {
      if (singleton != null) {
        singleton.close()
        singleton = null
      }
    }
  }
}

/**
 * Test suite that runs all RocksDBSuite tests with row checksum enabled.
 * This ensures row checksum works correctly with all RocksDB features.
 */
@ExtendedSQLTest
class RocksDBSuiteWithRowChecksum extends RocksDBSuite with EnableStateStoreRowChecksum
