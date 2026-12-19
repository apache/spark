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

package org.apache.spark.sql.catalyst.util

import java.util.UUID

import scala.util.Random

import org.apache.spark.SparkFunSuite

class RandomUUIDv7GeneratorSuite extends SparkFunSuite {

  private def extractTimestamp(uuid: UUID): Long = {
    (uuid.getMostSignificantBits >>> 16) & 0xFFFFFFFFFFFFL
  }

  test("RandomUUIDv7Generator should generate version 7, variant 2 UUIDs") {
    val before = System.currentTimeMillis()
    val generator = RandomUUIDv7Generator(new Random().nextLong())
    val uuids = (0 until 100).map(_ => generator.getNextUUID())
    val after = System.currentTimeMillis()

    uuids.foreach { uuid =>
      assert(uuid.version() == 7)
      assert(uuid.variant() == 2)
      val ts = extractTimestamp(uuid)
      assert(ts >= before && ts <= after)
    }
  }

  test("UUIDv7 from RandomUUIDv7Generator should be deterministic with fixed seed and clock") {
    val fixedTs = 1740365184503L
    val generator1 = new RandomUUIDv7Generator(100L, () => fixedTs)
    val generator2 = new RandomUUIDv7Generator(100L, () => fixedTs)
    val generator3 = new RandomUUIDv7Generator(101L, () => fixedTs)

    for (_ <- 0 until 100) {
      val uuid1 = generator1.getNextUUID()
      val uuid2 = generator2.getNextUUID()
      val uuid3 = generator3.getNextUUID()
      assert(uuid1 == uuid2)
      assert(uuid1 != uuid3)
      assert(extractTimestamp(uuid1) == fixedTs)
    }
  }

  test("UUIDv7 should be strictly monotonic within the same millisecond and on clock rollback") {
    var now = 1740365184503L
    val generator = new RandomUUIDv7Generator(42L, () => now)

    var prev = generator.getNextUUID().toString
    // Same millisecond
    for (_ <- 0 until 5000) {
      val curr = generator.getNextUUID().toString
      assert(curr > prev)
      prev = curr
    }

    // Clock rollback
    now -= 1000L
    for (_ <- 0 until 100) {
      val currUuid = generator.getNextUUID()
      assert(extractTimestamp(currUuid) == 1740365184503L)
      val curr = currUuid.toString
      assert(curr > prev)
      prev = curr
    }

    // Clock moves forward
    now = 1740365185503L
    val nextUuid = generator.getNextUUID()
    assert(extractTimestamp(nextUuid) == now)
    assert(nextUuid.toString > prev)
  }

  test("UUIDv7 counter carry into rand_a and 42-bit overflow advance timestamp monotonically") {
    val fixedTs = 1740365184503L
    val generator = new RandomUUIDv7Generator(7L, () => fixedTs)

    // First call initializes lastTimestampMs
    generator.getNextUUID()

    // Test carry from low 30 counter bits into high 12 counter bits (rand_a)
    generator.counter = 0x3FFFFFFEL
    val beforeCarry = generator.getNextUUID()
    val afterCarry = generator.getNextUUID()
    assert(extractTimestamp(beforeCarry) == fixedTs)
    assert(extractTimestamp(afterCarry) == fixedTs)
    assert((beforeCarry.getMostSignificantBits & 0xFFFL) == 0L)
    assert((afterCarry.getMostSignificantBits & 0xFFFL) == 1L)
    assert(afterCarry.toString > beforeCarry.toString)

    // Test full 42-bit counter overflow advances timestamp by 1 ms
    generator.counter = (1L << 42) - 2L
    val atMaxCounter = generator.getNextUUID()
    val afterOverflow = generator.getNextUUID()
    val afterOverflowNext = generator.getNextUUID()
    assert(extractTimestamp(atMaxCounter) == fixedTs)
    assert(extractTimestamp(afterOverflow) == fixedTs + 1L)
    assert(extractTimestamp(afterOverflowNext) == fixedTs + 1L)
    assert(afterOverflow.toString > atMaxCounter.toString)
    assert(afterOverflowNext.toString > afterOverflow.toString)
  }

  test("UUIDv7 clamps negative clock values to epoch zero") {
    val generator = new RandomUUIDv7Generator(1L, () => -500L)
    val uuid = generator.getNextUUID()
    assert(uuid.version() == 7)
    assert(uuid.variant() == 2)
    assert(extractTimestamp(uuid) == 0L)
  }

  test("Get UTF8String UUIDv7") {
    val generator = RandomUUIDv7Generator(new Random().nextLong())
    val utf8StringUUID = generator.getNextUUIDUTF8String()
    val uuid = UUID.fromString(utf8StringUUID.toString)
    assert(uuid.version() == 7 && uuid.variant() == 2 && utf8StringUUID.toString == uuid.toString)
  }
}
