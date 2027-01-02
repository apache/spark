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

package org.apache.spark.sql.execution.datasources.parquet;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;

/**
 * Maps a row group of a Parquet file to its 0-based index among all row groups in the file footer.
 *
 * A reader of a file split sees only some of the row groups: those in its byte range and left
 * after row group filtering. Each of them still knows the file-level index of its first row, so
 * the row group's index in the file is found by looking that row index up in the row groups of
 * the full footer. Row groups without rows hold no row, so they are left out of the lookup.
 */
public final class ParquetRowGroupIndexes {
  // File-level index of the first row of each non-empty row group, in ascending order.
  private final long[] firstRowIndexes;
  // Index in the footer of the row group at the same position in `firstRowIndexes`.
  private final int[] rowGroupIndexes;

  private ParquetRowGroupIndexes(long[] firstRowIndexes, int[] rowGroupIndexes) {
    this.firstRowIndexes = firstRowIndexes;
    this.rowGroupIndexes = rowGroupIndexes;
  }

  /**
   * Builds the lookup from a footer that holds every row group of the file, i.e. one read without
   * a file range.
   */
  public static ParquetRowGroupIndexes fromFullFooter(ParquetMetadata footer) {
    List<BlockMetaData> blocks = footer.getBlocks();
    long[] firstRowIndexes = new long[blocks.size()];
    int[] rowGroupIndexes = new int[blocks.size()];
    int numNonEmpty = 0;
    long firstRowIndex = 0;
    for (int i = 0; i < blocks.size(); i++) {
      long rowCount = blocks.get(i).getRowCount();
      if (rowCount > 0) {
        firstRowIndexes[numNonEmpty] = firstRowIndex;
        rowGroupIndexes[numNonEmpty] = i;
        numNonEmpty++;
      }
      firstRowIndex += rowCount;
    }
    return new ParquetRowGroupIndexes(
      Arrays.copyOf(firstRowIndexes, numNonEmpty), Arrays.copyOf(rowGroupIndexes, numNonEmpty));
  }

  /**
   * Returns the index in the file of the row group whose first row has the file-level row index
   * `firstRowIndex`.
   */
  public int rowGroupStartingAt(long firstRowIndex) throws IOException {
    int pos = Arrays.binarySearch(firstRowIndexes, firstRowIndex);
    if (pos < 0) {
      throw new IOException("No row group of the file starts at row " + firstRowIndex);
    }
    return rowGroupIndexes[pos];
  }

  /**
   * Returns the index in the file of the row group that holds the row with the file-level row
   * index `rowIndex`.
   */
  public int rowGroupContaining(long rowIndex) throws IOException {
    int pos = Arrays.binarySearch(firstRowIndexes, rowIndex);
    if (pos < 0) {
      // The row is in the last row group that starts before it.
      pos = -pos - 2;
    }
    if (rowIndex < 0 || pos < 0) {
      throw new IOException("No row group of the file holds row " + rowIndex);
    }
    return rowGroupIndexes[pos];
  }
}
