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

package org.apache.spark.util.io

import org.apache.spark.util.Utils

/** Physical heap buffers within a broadcast piece. The piece size on the wire is unchanged. */
private[spark] object BroadcastBufferSize {
  private val HeaderRoom = 1024
  private val Fallback = 4 * 1024 * 1024

  private lazy val regionSize = {
    if (Utils.isG1GC) {
      Utils.getVMOptionValue("G1HeapRegionSize").flatMap(_.toIntOption)
        .filter(_ >= 1024 * 1024)
    } else {
      None
    }
  }

  def next(remaining: Long): Int = next(remaining, regionSize)

  // A full region is efficient for long-lived arrays. For a shorter remainder, stay below
  // the humongous threshold so that multiple arrays can share the same region. Leave room
  // for the array header and alignment at both boundaries.
  private[spark] def next(remaining: Long, region: Option[Int]): Int = {
    val limit = region match {
      case Some(bytes) if remaining >= bytes - HeaderRoom => bytes - HeaderRoom
      case Some(bytes) => bytes / 2 - HeaderRoom
      case None => Fallback
    }
    math.min(remaining, limit.toLong).toInt
  }
}
