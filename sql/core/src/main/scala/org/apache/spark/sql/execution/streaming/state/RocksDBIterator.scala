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

import java.nio.ByteBuffer

import scala.util.control.NonFatal

import org.rocksdb.{DirectSlice, ReadOptions, RocksDB => NativeRocksDB, RocksIterator => NativeRocksIterator}

import org.apache.spark.SparkException
import org.apache.spark.util.Utils

/**
 * A RocksDB iterator that can be refreshed and repositioned without recreating its native
 * resources.
 */
private[state] class RocksDBIterator(
    iter: NativeRocksIterator,
    useColumnFamilies: Boolean,
    virtualColumnFamilyId: Option[Short],
    rowChecksumEnabled: Boolean,
    readVerifier: Option[KeyValueIntegrityVerifier],
    delimiterSize: Int) extends Iterator[ByteArrayPair] with AutoCloseable {

  private val byteArrayPair = new ByteArrayPair()

  def refresh(): Unit = iter.refresh()

  def seek(key: Array[Byte]): Unit = {
    val encodedKey = virtualColumnFamilyId match {
      case Some(id) => RocksDBStateStoreProvider.encodeStateRowWithPrefix(key, id)
      case None => key
    }
    iter.seek(encodedKey)
  }

  def seekToFirst(): Unit = iter.seekToFirst()

  override def hasNext: Boolean = {
    iter.isValid && virtualColumnFamilyId.forall { id =>
      RocksDBStateStoreProvider.getColumnFamilyBytesAsId(iter.key()) == id
    }
  }

  override def next(): ByteArrayPair = {
    val key = if (useColumnFamilies) {
      RocksDBStateStoreProvider.decodeStateRowWithPrefix(iter.key())
    } else {
      iter.key()
    }
    val value = if (rowChecksumEnabled) {
      KeyValueChecksumEncoder.decodeAndVerifyValueRowWithChecksum(
        readVerifier, iter.key(), iter.value(), delimiterSize)
    } else {
      iter.value()
    }

    byteArrayPair.set(key, value)
    iter.next()
    byteArrayPair
  }

  override def close(): Unit = iter.close()
}

/**
 * A native iterator whose upper bound is set for each scan with [[rebound]], so that one native
 * iterator serves many bounded scans. Its read options point RocksDB to a bound in a direct
 * buffer of `boundCapacity` bytes, which [[rebound]] rewrites before refreshing the iterator; a
 * longer bound needs a new iterator.
 */
private[state] class ReboundableRocksIterator(
    db: NativeRocksDB,
    val boundCapacity: Int) extends AutoCloseable {

  private val boundBuffer = ByteBuffer.allocateDirect(boundCapacity)

  private val (bound, readOptions, nativeIterator) = {
    val bound = new DirectSlice(boundBuffer, 0)
    var readOptions: ReadOptions = null
    try {
      readOptions = new ReadOptions()
      readOptions.setIterateUpperBound(bound)
      (bound, readOptions, db.newIterator(readOptions))
    } catch {
      case NonFatal(e) =>
        if (readOptions != null) readOptions.close()
        bound.close()
        throw e
    }
  }

  /** The native iterator, to be positioned with a seek after each [[rebound]]. */
  def iterator: NativeRocksIterator = nativeIterator

  /**
   * Sets the upper bound of the next scan to `upper` and refreshes the iterator to see the
   * latest writes. The iterator must then be positioned with a seek.
   *
   * RocksDB documents neither that it applies the bound rewritten in place after `refresh()`
   * and a seek nor the opposite, so a range scan of this iterator also checks its own end. The
   * RocksDBSuite test "reusable scans honor each new bound over memtable and SST data" checks
   * that the native iterator still stops at the rewritten bound.
   */
  def rebound(upper: Array[Byte]): Unit = {
    if (upper.length > boundCapacity) {
      throw SparkException.internalError(
        s"Bound of ${upper.length} bytes exceeds the capacity of $boundCapacity bytes")
    }
    boundBuffer.clear()
    boundBuffer.put(upper)
    bound.setLength(upper.length)
    nativeIterator.refresh()
  }

  override def close(): Unit = {
    // The native iterator first: it reads the bound until it is closed.
    Utils.tryWithSafeFinally {
      nativeIterator.close()
    } {
      Utils.tryWithSafeFinally(readOptions.close())(bound.close())
    }
  }
}
