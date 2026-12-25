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

package org.apache.spark.sql.execution

import scala.collection.mutable

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.errors.QueryExecutionErrors

/**
 * Returns the map outputs of a single-partition shuffle in map index order, the same way driver
 * collection returns task results in partition index order.
 *
 * Each map output is read by its own shuffle reader, which starts fetching it when it is opened.
 * So that map outputs are fetched in parallel, the readers of the next map outputs are opened
 * before their turn, up to `maxMapOutputsInFlight` map outputs, counting the one being returned,
 * and `maxBytesInFlight` bytes, not counting it, as `ShuffleBlockFetcherIterator` does not count
 * the block it is returning. Unlike that block, the map output being returned may still be in
 * flight, so the bytes being fetched at once can exceed `maxBytesInFlight` by its size. At least
 * one map output is opened ahead even if it alone is larger than `maxBytesInFlight`, so that large
 * map outputs are still fetched while the one before them is returned. A map output that arrives
 * before its turn waits in its reader. Readers are only opened as rows are asked for, so a LIMIT
 * that stops asking for rows reads at most the map outputs in flight beyond it.
 *
 * Map outputs of size 0 are not read. With the sort shuffle, the only shuffle it is used with
 * (see `CollectLimitExec`), a map output of size 0 has no block, so its reader would return no
 * rows.
 *
 * @param mapSizes the size in bytes of each map output, by map index.
 * @param maxBytesInFlight the maximum total size in bytes of the map outputs opened ahead of the
 *                         one being returned; one map output is opened ahead even if it alone is
 *                         larger.
 * @param maxMapOutputsInFlight the maximum number of map outputs read at a time, counting the one
 *                              being returned.
 * @param readMapOutput opens the reader of the map output with the given map index.
 */
private[execution] class OrderedGatherIterator(
    mapSizes: Array[Long],
    maxBytesInFlight: Long,
    maxMapOutputsInFlight: Int,
    readMapOutput: Int => Iterator[InternalRow]) extends Iterator[InternalRow] {
  require(maxMapOutputsInFlight > 0,
    s"maxMapOutputsInFlight must be positive: $maxMapOutputsInFlight")

  // The readers of the map outputs in flight, by map index, in map index order. The first one is
  // being returned.
  private val inFlight = new mutable.Queue[(Int, Iterator[InternalRow])]
  // The reader being returned, the first in `inFlight`, or null when none is left.
  private var head: Iterator[InternalRow] = null
  // The size of the map outputs in flight after the first one.
  private var bytesAhead = 0L
  // The map index of the next map output to open, or past the last one.
  private var nextToOpen = 0
  // Whether `hasNext` found that the head reader has a row, which `next` has not returned yet.
  private var headHasRow = false

  /** Moves `nextToOpen` past the map outputs of size 0, which are not read. */
  private def skipEmptyMapOutputs(): Unit = {
    while (nextToOpen < mapSizes.length && mapSizes(nextToOpen) == 0) {
      nextToOpen += 1
    }
  }

  /** Opens the readers of the next map outputs, as far as the limits on reads in flight allow. */
  private def openAhead(): Unit = {
    skipEmptyMapOutputs()
    while (nextToOpen < mapSizes.length && (inFlight.isEmpty ||
        (inFlight.length < maxMapOutputsInFlight &&
          (bytesAhead == 0 || bytesAhead + mapSizes(nextToOpen) <= maxBytesInFlight)))) {
      if (inFlight.nonEmpty) {
        bytesAhead += mapSizes(nextToOpen)
      }
      inFlight.enqueue((nextToOpen, readMapOutput(nextToOpen)))
      nextToOpen += 1
      skipEmptyMapOutputs()
    }
  }

  override def hasNext: Boolean = headHasRow || {
    if (head == null && inFlight.isEmpty) {
      openAhead()
      head = if (inFlight.nonEmpty) inFlight.head._2 else null
    }
    while (head != null && !head.hasNext) {
      inFlight.dequeue()
      // The next map output is now the one being returned, so it is no longer ahead.
      if (inFlight.nonEmpty) {
        bytesAhead -= mapSizes(inFlight.head._1)
      }
      openAhead()
      head = if (inFlight.nonEmpty) inFlight.head._2 else null
    }
    headHasRow = head != null
    headHasRow
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw QueryExecutionErrors.endOfStreamError()
    }
    headHasRow = false
    head.next()
  }
}
