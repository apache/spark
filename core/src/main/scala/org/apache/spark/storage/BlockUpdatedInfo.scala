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

package org.apache.spark.storage

import org.apache.spark.annotation.DeveloperApi
import org.apache.spark.storage.BlockManagerMessages.UpdateBlockInfo

/**
 * :: DeveloperApi ::
 * Stores information about a block status update in a block manager.
 *
 * `memDelta` and `diskDelta` are the signed changes in the memory and disk sizes that the driver
 * records for this block. These are None for shuffle block updates and for event logs written
 * without these fields.
 */
@DeveloperApi
case class BlockUpdatedInfo(
    blockManagerId: BlockManagerId,
    blockId: BlockId,
    storageLevel: StorageLevel,
    memSize: Long,
    diskSize: Long,
    memDelta: Option[Long],
    diskDelta: Option[Long])

private[spark] object BlockUpdatedInfo {

  private[spark] def apply(
      updateBlockInfo: UpdateBlockInfo,
      memDelta: Option[Long],
      diskDelta: Option[Long]): BlockUpdatedInfo = {
    BlockUpdatedInfo(
      updateBlockInfo.blockManagerId,
      updateBlockInfo.blockId,
      updateBlockInfo.storageLevel,
      updateBlockInfo.memSize,
      updateBlockInfo.diskSize,
      memDelta,
      diskDelta)
  }
}
