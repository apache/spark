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

import org.apache.spark.sql.catalyst.ProjectingInternalRow

case class WriteDeltaProjections(
    rowProjection: Option[ProjectingInternalRow],
    columnUpdateProjection: Option[ProjectingInternalRow],
    rowIdProjection: ProjectingInternalRow,
    metadataProjection: Option[ProjectingInternalRow]) extends RowLevelWriteProjections {

  override def all: Seq[ProjectingInternalRow] =
    rowProjection.toSeq ++ columnUpdateProjection ++ (rowIdProjection +: metadataProjection.toSeq)

  def remapOrdinals(ordinalMap: Int => Int): WriteDeltaProjections = {
    WriteDeltaProjections(
      rowProjection.map(_.remapOrdinals(ordinalMap)),
      columnUpdateProjection.map(_.remapOrdinals(ordinalMap)),
      rowIdProjection.remapOrdinals(ordinalMap),
      metadataProjection.map(_.remapOrdinals(ordinalMap)))
  }
}
