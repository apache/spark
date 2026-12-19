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

import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.internal.SQLConf

/**
 * Options of an [[OrderedGatherIterator]].
 *
 * @param numMaps the number of map outputs of the shuffle.
 * @param maxMapOutputsInFlight the maximum number of map outputs read at a time.
 */
private[execution] case class OrderedGatherOptions(numMaps: Int, maxMapOutputsInFlight: Int) {
  require(numMaps >= 0, s"numMaps must not be negative: $numMaps")
  require(maxMapOutputsInFlight > 0,
    s"maxMapOutputsInFlight must be positive: $maxMapOutputsInFlight")
}

private[execution] object OrderedGatherOptions {

  /** Creates the options from `conf`. Called on the driver. */
  def apply(conf: SQLConf, numMaps: Int): OrderedGatherOptions = OrderedGatherOptions(
    numMaps, conf.getConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT))
}

/**
 * Returns the map outputs of a single-partition shuffle in map index order, the same way driver
 * collection returns task results in partition index order.
 *
 * Each map output is read by its own shuffle reader, which starts fetching it when it is opened.
 * So that map outputs are fetched in parallel, the readers of the next map outputs are opened
 * before their turn, up to `maxMapOutputsInFlight` map outputs and `maxBytesInFlight` bytes,
 * counting the map output being returned. A map output that arrives before its turn waits in its
 * reader. Readers are only opened as rows are asked for, so a LIMIT that stops asking for rows
 * reads at most the map outputs in flight beyond it.
 *
 * @param mapSizes the size in bytes of each map output, by map index.
 * @param maxBytesInFlight the size of the map outputs read at a time. A larger map output is still
 *                         read, on its own.
 * @param maxMapOutputsInFlight the maximum number of map outputs read at a time.
 * @param readMapOutput opens the reader of the map output with the given map index.
 */
private[execution] class OrderedGatherIterator(
    mapSizes: Array[Long],
    maxBytesInFlight: Long,
    maxMapOutputsInFlight: Int,
    readMapOutput: Int => Iterator[InternalRow]) extends Iterator[InternalRow] {

  // The readers of the map outputs in flight, by map index, in map index order. The first one is
  // being returned.
  private val inFlight = new mutable.Queue[(Int, Iterator[InternalRow])]
  private var bytesInFlight = 0L
  // The map index of the next map output to open.
  private var nextToOpen = 0

  /** Opens the readers of the next map outputs, as far as the limits on reads in flight allow. */
  private def openAhead(): Unit = {
    while (nextToOpen < mapSizes.length && (inFlight.isEmpty ||
        (inFlight.length < maxMapOutputsInFlight &&
          bytesInFlight + mapSizes(nextToOpen) <= maxBytesInFlight))) {
      inFlight.enqueue((nextToOpen, readMapOutput(nextToOpen)))
      bytesInFlight += mapSizes(nextToOpen)
      nextToOpen += 1
    }
  }

  override def hasNext: Boolean = {
    if (inFlight.isEmpty) {
      openAhead()
    }
    while (inFlight.nonEmpty && !inFlight.head._2.hasNext) {
      bytesInFlight -= mapSizes(inFlight.dequeue()._1)
      openAhead()
    }
    inFlight.nonEmpty
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw SparkCoreErrors.endOfStreamError()
    }
    inFlight.head._2.next()
  }
}
