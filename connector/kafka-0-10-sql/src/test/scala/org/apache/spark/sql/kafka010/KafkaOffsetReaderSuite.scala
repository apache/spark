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

package org.apache.spark.sql.kafka010

import java.util.Locale
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.{IsolationLevel, TopicPartition}
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, times, verify, when}

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.kafka010.KafkaOffsetRangeLimit.{EARLIEST, LATEST}
import org.apache.spark.sql.kafka010.KafkaSourceProvider.StrategyOnNoMatchStartingOffset
import org.apache.spark.sql.test.SharedSparkSession

class KafkaOffsetReaderSuite extends SharedSparkSession with KafkaTest {

  protected var testUtils: KafkaTestUtils = _

  private val topicId = new AtomicInteger(0)

  private def newTopic(): String = s"topic-${topicId.getAndIncrement()}"

  override def beforeAll(): Unit = {
    super.beforeAll()
    testUtils = new KafkaTestUtils
    testUtils.setup()
  }

  override def afterAll(): Unit = {
    try {
      if (testUtils != null) {
        testUtils.teardown()
        testUtils = null
      }
    } finally {
      super.afterAll()
    }
  }

  private def withKafkaReader[T](
      topic: String,
      minPartitions: Option[Int])(f: KafkaOffsetReader => T): T = {
    val reader = KafkaOffsetReader.build(
      SubscribeStrategy(Seq(topic)),
      KafkaSourceProvider.kafkaParamsForDriver(
        Map(
        "bootstrap.servers" ->
         testUtils.brokerAddress
      )),
      CaseInsensitiveMap(
        minPartitions.map(m => Map("minPartitions" -> m.toString)).getOrElse(Map.empty)),
      UUID.randomUUID().toString
    )
    try {
      f(reader)
    } finally {
      reader.close()
    }
  }

  test("isolationLevel must give back default isolation level when not set") {
    testIsolationLevel(None,
      IsolationLevel.valueOf(ConsumerConfig.DEFAULT_ISOLATION_LEVEL.toUpperCase(Locale.ROOT)))
  }

  test("isolationLevel must give back READ_UNCOMMITTED when set") {
    testIsolationLevel(Some("read_uncommitted"), IsolationLevel.READ_UNCOMMITTED)
  }

  test("isolationLevel must give back READ_COMMITTED when set") {
    testIsolationLevel(Some("read_committed"), IsolationLevel.READ_COMMITTED)
  }

  test("isolationLevel must throw exception when invalid isolation level set") {
    intercept[IllegalArgumentException] {
      testIsolationLevel(Some("intentionally_invalid"), IsolationLevel.READ_COMMITTED)
    }
  }

  private def testIsolationLevel(kafkaParam: Option[String], isolationLevel: IsolationLevel) = {
    var kafkaParams = Map(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG -> testUtils.brokerAddress)
    kafkaParam.foreach(p => kafkaParams ++= Map(ConsumerConfig.ISOLATION_LEVEL_CONFIG -> p))
    val reader = new KafkaOffsetReaderAdmin(
      SubscribeStrategy(Seq()),
      KafkaSourceProvider.kafkaParamsForDriver(kafkaParams),
      CaseInsensitiveMap(Map.empty),
      ""
    )
    try {
      assert(reader.isolationLevel === isolationLevel)
    } finally {
      reader.close()
    }
  }

  testWithAllOffsetFetchingSQLConf("SPARK-30656: getOffsetRangesFromUnresolvedOffsets - " +
    "using specific offsets") {
    val topic = newTopic()
    testUtils.createTopic(topic, partitions = 1)
    testUtils.sendMessages(topic, (0 until 10).map(_.toString).toArray, Some(0))
    val tp = new TopicPartition(topic, 0)
    val startingOffsets = SpecificOffsetRangeLimit(Map(tp -> 1))
    val endingOffsets = SpecificOffsetRangeLimit(Map(tp -> 4))
    val offsetRanges = withKafkaReader(topic, minPartitions = Some(3)) { reader =>
      reader.getOffsetRangesFromUnresolvedOffsets(startingOffsets, endingOffsets)
    }
    assert(offsetRanges.sortBy(_.topicPartition.toString) === Seq(
      KafkaOffsetRange(tp, 1, 2, None),
      KafkaOffsetRange(tp, 2, 3, None),
      KafkaOffsetRange(tp, 3, 4, None)).sortBy(_.topicPartition.toString))
  }

  testWithAllOffsetFetchingSQLConf("SPARK-30656: getOffsetRangesFromUnresolvedOffsets - " +
    "using special offsets") {
    val topic = newTopic()
    testUtils.createTopic(topic, partitions = 1)
    testUtils.sendMessages(topic, (0 until 4).map(_.toString).toArray, Some(0))
    val tp = new TopicPartition(topic, 0)
    val startingOffsets = EarliestOffsetRangeLimit
    val endingOffsets = LatestOffsetRangeLimit
    val offsetRanges = withKafkaReader(topic, minPartitions = Some(3)) { reader =>
      reader.getOffsetRangesFromUnresolvedOffsets(startingOffsets, endingOffsets)
    }
    assert(offsetRanges.sortBy(_.topicPartition.toString) === Seq(
      KafkaOffsetRange(tp, EARLIEST, 1, None),
      KafkaOffsetRange(tp, 1, 2, None),
      KafkaOffsetRange(tp, 2, LATEST, None)).sortBy(_.topicPartition.toString))
  }

  testWithAllOffsetFetchingSQLConf(
    "SPARK-48383: START_OFFSET_DOES_NOT_MATCH_ASSIGNED error class"
  ) {
    val topic = newTopic()
    testUtils.createTopic(topic, partitions = 3)
    // There are three topic partitions, but we only include two in offsets.
    val tp1 = new TopicPartition(topic, 0)
    val tp2 = new TopicPartition(topic, 1)
    val startingOffsets = SpecificOffsetRangeLimit(Map(tp1 -> EARLIEST, tp2 -> EARLIEST))
    val endingOffsets = SpecificOffsetRangeLimit(Map(tp1 -> LATEST, tp2 -> 3))

    val ex = withKafkaReader(topic, minPartitions = Some(4)) { reader =>
      intercept[KafkaIllegalStateException] {
        reader.getOffsetRangesFromUnresolvedOffsets(startingOffsets, endingOffsets)
      }
    }
    checkError(
      exception = ex,
      condition = "KAFKA_START_OFFSET_DOES_NOT_MATCH_ASSIGNED",
      parameters = Map(
        "specifiedPartitions" -> "Set\\(.*,.*\\)",
        "assignedPartitions" -> "Set\\(.*,.*,.*\\)"),
      matchPVals = true)
  }

  testWithAllOffsetFetchingSQLConf("SPARK-30656: getOffsetRangesFromUnresolvedOffsets - " +
    "multiple topic partitions") {
    val topic = newTopic()
    testUtils.createTopic(topic, partitions = 2)
    testUtils.sendMessages(topic, (0 until 100).map(_.toString).toArray, Some(0))
    testUtils.sendMessages(topic, (0 until 4).map(_.toString).toArray, Some(1))
    val tp1 = new TopicPartition(topic, 0)
    val tp2 = new TopicPartition(topic, 1)
    val startingOffsets = SpecificOffsetRangeLimit(Map(tp1 -> EARLIEST, tp2 -> EARLIEST))
    val endingOffsets = SpecificOffsetRangeLimit(Map(tp1 -> LATEST, tp2 -> 3))
    val offsetRanges = withKafkaReader(topic, minPartitions = Some(4)) { reader =>
      reader.getOffsetRangesFromUnresolvedOffsets(startingOffsets, endingOffsets)
    }
    assert(offsetRanges.sortBy(_.topicPartition.toString) === Seq(
      KafkaOffsetRange(tp2, EARLIEST, 3, None),
      KafkaOffsetRange(tp1, EARLIEST, 33, None),
      KafkaOffsetRange(tp1, 33, 66, None),
      KafkaOffsetRange(tp1, 66, LATEST, None)).sortBy(_.topicPartition.toString))
  }

  testWithAllOffsetFetchingSQLConf("SPARK-30656: getOffsetRangesFromResolvedOffsets") {
    val topic = newTopic()
    testUtils.createTopic(topic, partitions = 2)
    testUtils.sendMessages(topic, (0 until 100).map(_.toString).toArray, Some(0))
    testUtils.sendMessages(topic, (0 until 4).map(_.toString).toArray, Some(1))
    val tp1 = new TopicPartition(topic, 0)
    val tp2 = new TopicPartition(topic, 1)
    val fromPartitionOffsets = Map(tp1 -> 0L, tp2 -> 0L)
    val untilPartitionOffsets = Map(tp1 -> 100L, tp2 -> 3L)
    val offsetRanges = withKafkaReader(topic, minPartitions = Some(4)) { reader =>
      reader.getOffsetRangesFromResolvedOffsets(
        fromPartitionOffsets,
        untilPartitionOffsets,
        (_, _) => {})
    }
    assert(offsetRanges.sortBy(_.topicPartition.toString) === Seq(
      KafkaOffsetRange(tp1, 0, 33, None),
      KafkaOffsetRange(tp1, 33, 66, None),
      KafkaOffsetRange(tp1, 66, 100, None),
      KafkaOffsetRange(tp2, 0, 3, None)).sortBy(_.topicPartition.toString))
  }

  Seq(2, 4).foreach { numSpecifiedPartitions =>
    testWithAllOffsetFetchingSQLConf(
      s"KAFKA_TIMESTAMP_OFFSET_DOES_NOT_MATCH_ASSIGNED error class " +
        s"- partitions assigned: 3, specified: $numSpecifiedPartitions"
    ) {
      val topic = newTopic()
      testUtils.createTopic(topic, partitions = 3)
      // Specify partitions
      val specifiedPartitions = (0 until numSpecifiedPartitions).map(new TopicPartition(topic, _))
      val startingOffsets = SpecificTimestampRangeLimit(
        specifiedPartitions.map(tp => tp -> EARLIEST).toMap,
        StrategyOnNoMatchStartingOffset.ERROR
      )
      val endingOffsets = SpecificTimestampRangeLimit(
        specifiedPartitions.map(tp => tp -> LATEST).toMap,
        StrategyOnNoMatchStartingOffset.ERROR
      )

      val ex = withKafkaReader(topic, minPartitions = Some(4)) { reader =>
        if (reader.isInstanceOf[KafkaOffsetReaderConsumer]) {
          intercept[SparkException] {
            reader.getOffsetRangesFromUnresolvedOffsets(startingOffsets, endingOffsets)
          }.getCause.asInstanceOf[KafkaIllegalStateException]
        } else {
          intercept[KafkaIllegalStateException] {
            reader.getOffsetRangesFromUnresolvedOffsets(startingOffsets, endingOffsets)
          }
        }
      }

      checkError(
        exception = ex,
        condition = "KAFKA_TIMESTAMP_OFFSET_DOES_NOT_MATCH_ASSIGNED",
        parameters = Map(
          "position" -> "start",
          "specifiedPartitions" -> "Set\\(.*,.*\\)",
          "assignedPartitions" -> "Set\\(.*,.*,.*\\)"),
        matchPVals = true)
    }
  }

  private def testWithAllOffsetFetchingSQLConf(name: String)(func: => Any): Unit = {
    Seq("true", "false").foreach { useDeprecatedOffsetFetching =>
      val testName = s"$name with useDeprecatedOffsetFetching $useDeprecatedOffsetFetching"
      executeFuncWithSQLConf(testName, useDeprecatedOffsetFetching, func)
    }
  }

  private def executeFuncWithSQLConf(
      name: String,
      useDeprecatedOffsetFetching: String,
      func: => Any): Unit = {
    test(name) {
      withSQLConf(SQLConf.USE_DEPRECATED_KAFKA_OFFSET_FETCHING.key -> useDeprecatedOffsetFetching) {
        func
      }
    }
  }

  private def createReaderWithMockedStrategy(
      mockStrategy: ConsumerStrategy): KafkaOffsetReaderAdmin = {
    new KafkaOffsetReaderAdmin(
      mockStrategy,
      KafkaSourceProvider.kafkaParamsForDriver(Map(
        "bootstrap.servers" -> testUtils.brokerAddress
      )),
      CaseInsensitiveMap(Map(
        KafkaSourceProvider.FETCH_OFFSET_NUM_RETRY -> "3",
        KafkaSourceProvider.FETCH_OFFSET_RETRY_INTERVAL_MS -> "0"
      )),
      ""
    )
  }

  test("SPARK-55561: fetchPartitionOffsets retries on transient failures") {
    val tp0 = new TopicPartition("topic", 0)
    val tp1 = new TopicPartition("topic", 1)
    val expectedPartitions = Set(tp0, tp1)

    val mockStrategy = mock(classOf[ConsumerStrategy])
    val mockAdmin = mock(classOf[Admin])
    when(mockStrategy.createAdmin(any())).thenReturn(mockAdmin)
    when(mockStrategy.assignedTopicPartitions(any()))
      .thenThrow(new RuntimeException("Transient error"))
      .thenThrow(new RuntimeException("Transient error"))
      .thenReturn(expectedPartitions)

    val reader = createReaderWithMockedStrategy(mockStrategy)
    try {
      val result = reader.fetchPartitionOffsets(
        EarliestOffsetRangeLimit, isStartingOffsets = true)
      assert(result === expectedPartitions.map(tp => tp -> KafkaOffsetRangeLimit.EARLIEST).toMap)
      verify(mockStrategy, times(3)).assignedTopicPartitions(any())
    } finally {
      reader.close()
    }
  }

  test("SPARK-55561: fetchPartitionOffsets throws after all retries exhausted") {
    val mockStrategy = mock(classOf[ConsumerStrategy])
    val mockAdmin = mock(classOf[Admin])
    when(mockStrategy.createAdmin(any())).thenReturn(mockAdmin)
    when(mockStrategy.assignedTopicPartitions(any()))
      .thenThrow(new RuntimeException("Persistent error"))

    val reader = createReaderWithMockedStrategy(mockStrategy)
    try {
      val ex = intercept[RuntimeException] {
        reader.fetchPartitionOffsets(EarliestOffsetRangeLimit, isStartingOffsets = true)
      }
      assert(ex.getMessage === "Persistent error")
      verify(mockStrategy, times(3)).assignedTopicPartitions(any())
    } finally {
      reader.close()
    }
  }

  // SPARK-49442: When partition.metadata.cache.ttl.ms is set, repeated fetchLatestOffsets
  // calls within the TTL window must reuse the cached partition set and issue only one
  // DescribeTopics RPC to the broker, regardless of how many micro-batches run.
  test("SPARK-49442: partition.metadata.cache.ttl.ms suppresses redundant " +
      "DescribeTopics RPCs within the TTL window") {
    val topic = newTopic()
    testUtils.createTopic(topic, partitions = 3)

    val ttlMs = 300000 // 5 minutes
    val describeCount = new AtomicInteger(0)
    val countingStrategy = new SubscribeStrategy(Seq(topic)) {
      override def assignedTopicPartitions(admin: Admin): Set[TopicPartition] = {
        describeCount.incrementAndGet()
        super.assignedTopicPartitions(admin)
      }
    }

    val reader = new KafkaOffsetReaderAdmin(
      countingStrategy,
      KafkaSourceProvider.kafkaParamsForDriver(Map(
        "bootstrap.servers" -> testUtils.brokerAddress
      )),
      CaseInsensitiveMap(Map(
        KafkaSourceProvider.PARTITION_METADATA_CACHE_TTL_MS -> ttlMs.toString
      )),
      ""
    )

    try {
      val numBatches = 5
      for (_ <- 1 to numBatches) {
        reader.fetchLatestOffsets(None)
      }
      // All 5 fetches fall within the TTL window, so the partition set is resolved only once.
      assert(describeCount.get() === 1,
        s"Expected 1 DescribeTopics call but got ${describeCount.get()}")
    } finally {
      reader.close()
    }
  }

  test("SPARK-49442: partition.metadata.cache.ttl.ms refreshes after TTL expires") {
    val topic = newTopic()
    testUtils.createTopic(topic, partitions = 3)

    val ttlMs = 2000 // large enough to not expire during two sequential fetches
    val describeCount = new AtomicInteger(0)
    val countingStrategy = new SubscribeStrategy(Seq(topic)) {
      override def assignedTopicPartitions(admin: Admin): Set[TopicPartition] = {
        describeCount.incrementAndGet()
        super.assignedTopicPartitions(admin)
      }
    }

    val reader = new KafkaOffsetReaderAdmin(
      countingStrategy,
      KafkaSourceProvider.kafkaParamsForDriver(Map(
        "bootstrap.servers" -> testUtils.brokerAddress
      )),
      CaseInsensitiveMap(Map(
        KafkaSourceProvider.PARTITION_METADATA_CACHE_TTL_MS -> ttlMs.toString
      )),
      ""
    )

    try {
      // First fetch populates the cache (1 RPC).
      reader.fetchLatestOffsets(None)
      assert(describeCount.get() === 1)

      // Fetches within the TTL reuse the cache (still 1 RPC).
      reader.fetchLatestOffsets(None)
      assert(describeCount.get() === 1)

      // Sleep past the TTL so the next fetch must refresh.
      Thread.sleep(ttlMs + 50)

      // Cache has expired: one more RPC expected.
      reader.fetchLatestOffsets(None)
      assert(describeCount.get() === 2,
        s"Expected 2 DescribeTopics calls after TTL expiry but got ${describeCount.get()}")
    } finally {
      reader.close()
    }
  }
}
