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

import org.apache.commons.math3.random.MersenneTwister

import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.UUIDv7Generator

/**
 * Generates RFC 9562 version 7 (time-ordered) UUIDs using a per-instance PRNG and a 42-bit
 * monotonic counter (RFC 9562 section 6.2, Method 1).
 *
 * Layout: 48-bit Unix epoch timestamp in milliseconds | 4-bit version (7) |
 * 12-bit counter high bits (rand_a) | 2-bit variant (2) | 30-bit counter low bits |
 * 32-bit random bits.
 */
class RandomUUIDv7Generator private[util] (
    val randomSeed: Long,
    clock: () => Long) extends Serializable {
  import RandomUUIDv7Generator._

  def this(randomSeed: Long) = this(randomSeed, () => System.currentTimeMillis())

  private val random = new MersenneTwister(randomSeed)
  private[util] var lastTimestampMs: Long = Long.MinValue
  private[util] var counter: Long = 0L

  def getNextUUID(): UUID = {
    val nowMs = math.max(0L, clock()) & TIMESTAMP_MASK
    if (nowMs > lastTimestampMs) {
      lastTimestampMs = nowMs
      // Seed the 42-bit counter randomly with MSB = 0 to guard against immediate rollover.
      counter = random.nextLong() & INITIAL_COUNTER_MASK
    } else {
      counter += 1L
      if (counter > COUNTER_MASK) {
        lastTimestampMs = (lastTimestampMs + 1L) & TIMESTAMP_MASK
        counter = random.nextLong() & INITIAL_COUNTER_MASK
      }
    }

    val randA = ((counter >>> 30) & 0xFFFL).toInt
    val randB = ((counter & 0x3FFFFFFFL) << 32) | (random.nextInt() & 0xFFFFFFFFL)
    UUIDv7Generator.generate(lastTimestampMs, randA, randB)
  }

  def getNextUUIDUTF8String(): UTF8String = UTF8String.fromString(getNextUUID().toString())
}

object RandomUUIDv7Generator {
  private val TIMESTAMP_MASK: Long = 0xFFFFFFFFFFFFL
  private val COUNTER_MASK: Long = (1L << 42) - 1L
  private val INITIAL_COUNTER_MASK: Long = (1L << 41) - 1L

  def apply(randomSeed: Long): RandomUUIDv7Generator = new RandomUUIDv7Generator(randomSeed)
}
