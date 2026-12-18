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

import java.time.Instant
import java.util.Optional

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.{outstandingZoneIds, withDefaultTimeZone}
import org.apache.spark.sql.catalyst.util.DateTimeUtils.instantToMicros

class KafkaRecordToRowConverterSuite extends SparkFunSuite {

  // The Java producer rejects negative timestamps, so records before 1970 can't go through a
  // broker in tests, but other clients can write them.
  private def record(timestamp: Long): KafkaRecordToRowConverter.Record = {
    new ConsumerRecord[Array[Byte], Array[Byte]]("topic", 0, 0L, timestamp,
      TimestampType.CREATE_TIME, 0, 0, null, null, new RecordHeaders(), Optional.empty[Integer]())
  }

  test("SPARK-63013: record timestamps are not rebased from the Julian calendar") {
    val converter = new KafkaRecordToRowConverter()
    val instants = Seq(
      "0001-01-01T00:00:00Z",
      "1000-03-01T12:34:56.789Z",
      "1582-10-04T23:59:59.999Z",
      "1582-10-15T00:00:00Z",
      "1800-01-01T00:00:00Z",
      "1969-12-31T23:59:59.999Z",
      "1970-01-01T00:00:00Z",
      "2026-12-16T01:02:03.456Z").map(Instant.parse)
    for {
      zoneId <- outstandingZoneIds
      includeHeaders <- Seq(false, true)
      instant <- instants
    } withDefaultTimeZone(zoneId) {
      val row = converter.toUnsafeRowProjector(includeHeaders)(record(instant.toEpochMilli))
      assert(row.getLong(5) === instantToMicros(instant), s"zone: $zoneId, instant: $instant")
    }
  }
}
