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

/** The projections through which a row-level write reads its query columns by ordinal. */
trait RowLevelWriteProjections {
  /**
   * The projection of rows that carry every data column: inserted rows if there is a column update
   * projection, and every row with data otherwise.
   */
  def rowProjection: Option[ProjectingInternalRow]

  /**
   * The projection of updated, copied, and reinserted rows to the columns the connector declares.
   */
  def columnUpdateProjection: Option[ProjectingInternalRow]

  /** Whether updated, copied, and reinserted rows follow the column update layout. */
  def hasColumnUpdate: Boolean = columnUpdateProjection.isDefined

  /** The projection of updated, copied, and reinserted rows. */
  def updatedRowProjection: Option[ProjectingInternalRow] = {
    columnUpdateProjection.orElse(rowProjection)
  }

  def all: Seq[ProjectingInternalRow]
}
