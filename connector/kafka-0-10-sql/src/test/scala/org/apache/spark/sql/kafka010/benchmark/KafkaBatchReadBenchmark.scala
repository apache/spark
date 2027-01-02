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

package org.apache.spark.sql.kafka010.benchmark

import java.util.Properties

import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer

import org.apache.spark.benchmark.{Benchmark, BenchmarkBase}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.kafka010.KafkaTestUtils

/**
 * Benchmark for reading a Kafka topic with a batch query from a live embedded broker.
 *
 * Each poll returns at most `max.poll.records` records, so the cases differ in the number of
 * polls per task: the Kafka default of 500, and 20000.
 *
 * To run this benchmark:
 * {{{
 *   1. build/sbt "sql-kafka-0-10/Test/runMain <this class>"
 *   2. generate result:
 *      SPARK_GENERATE_BENCHMARK_FILES=1 build/sbt "sql-kafka-0-10/Test/runMain <this class>"
 *      Results will be written to:
 *      "connector/kafka-0-10-sql/benchmarks/KafkaBatchReadBenchmark-results.txt".
 * }}}
 */
object KafkaBatchReadBenchmark extends BenchmarkBase {

  private val numPartitions = 4
  private val numRecordsPerPartition = 500000
  private val numRecords = numPartitions.toLong * numRecordsPerPartition
  private val numIters = 5
  private val topic = "kafka-batch-read-benchmark"

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    // The test default flushes the log after every append, which only slows down the setup.
    val testUtils = new KafkaTestUtils(Map("log.flush.interval.messages" -> Long.MaxValue.toString))
    testUtils.setup()
    val spark = SparkSession.builder()
      .master(s"local[$numPartitions]")
      .appName(this.getClass.getCanonicalName)
      .getOrCreate()
    try {
      testUtils.createTopic(topic, numPartitions)
      produce(testUtils.brokerAddress)
      val numProduced = testUtils.getLatestOffsets(Set(topic)).values.sum
      assert(numProduced == numRecords, s"Produced $numProduced records, expected $numRecords")

      runBenchmark("Kafka batch read") {
        val benchmark = new Benchmark(s"Read $numRecords records", numRecords, output = output)
        Seq("500", "20000").foreach { maxPollRecords =>
          benchmark.addCase(s"max.poll.records=$maxPollRecords", numIters) { _ =>
            spark.read
              .format("kafka")
              .option("kafka.bootstrap.servers", testUtils.brokerAddress)
              .option("subscribe", topic)
              .option("kafka.max.poll.records", maxPollRecords)
              .load()
              .write.format("noop").mode("overwrite").save()
          }
        }
        benchmark.run()
      }
    } finally {
      spark.stop()
      testUtils.teardown()
    }
  }

  private def produce(bootstrapServers: String): Unit = {
    val props = new Properties()
    props.put("bootstrap.servers", bootstrapServers)
    props.put("key.serializer", classOf[StringSerializer].getName)
    props.put("value.serializer", classOf[StringSerializer].getName)
    props.put("linger.ms", "10")
    val producer = new KafkaProducer[String, String](props)
    val value = "x" * 100
    try {
      for (partition <- 0 until numPartitions; _ <- 0 until numRecordsPerPartition) {
        producer.send(new ProducerRecord[String, String](topic, partition, null, value))
      }
      producer.flush()
    } finally {
      producer.close()
    }
  }
}
