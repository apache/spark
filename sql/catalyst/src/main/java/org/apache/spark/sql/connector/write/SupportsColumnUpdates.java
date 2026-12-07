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

package org.apache.spark.sql.connector.write;

import org.apache.spark.annotation.Experimental;
import org.apache.spark.sql.connector.expressions.NamedReference;

/**
 * A mix-in interface for {@link RowLevelOperation}. Data sources can implement this interface to
 * receive only the columns declared in {@link #requiredDataAttributes()} for updated, copied, and
 * reinserted rows, instead of the full table row. Currently Spark narrows only UPDATE.
 * <p>
 * When Spark narrows the write, it sets {@link LogicalWriteInfo#columnUpdateSchema()}. Updated,
 * copied, and reinserted rows then follow that schema, while inserted rows carry the full table
 * schema and still follow {@link LogicalWriteInfo#schema()}.
 * <p>
 * To avoid reading columns the operation does not need, scans should support column pruning.
 *
 * @since 4.4.0
 */
@Experimental
public interface SupportsColumnUpdates extends RowLevelOperation {
  /**
   * Returns the data columns that updated, copied, and reinserted rows must carry.
   * <p>
   * Include every column in {@link RowLevelOperationInfo#updatedColumns()} and any other data
   * column the write needs, such as columns in the same column family as an updated column, source
   * columns of partition transforms, and columns used for distribution or ordering. Only top-level
   * data columns are allowed.
   * <p>
   * The connector must preserve the values of columns it does not return. If the returned array
   * is empty, Spark does not narrow the write.
   */
  NamedReference[] requiredDataAttributes();
}
