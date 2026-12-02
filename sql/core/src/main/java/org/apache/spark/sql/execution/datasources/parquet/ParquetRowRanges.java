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

import java.util.Arrays;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.stream.IntStream;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexFilter;
import org.apache.parquet.internal.filter2.columnindex.RowRanges;

/**
 * What Parquet 1.18 offers on its public {@code RowRanges} and {@code ParquetFileReader}, built on
 * the internal {@code RowRanges} of Parquet 1.17, which this branch uses. Parquet 1.17 keeps
 * {@code ParquetFileReader.getRowRanges} private and has no way to build ranges row by row.
 */
final class ParquetRowRanges {

  private ParquetRowRanges() {}

  /**
   * The rows of a block the pushed record filter allows, at column-index granularity, as Parquet
   * 1.18's {@code ParquetFileReader.getRowRanges} computes them. {@code paths} are the columns of
   * the reader's current requested schema, which the block's column index store is built over.
   */
  static RowRanges ofBlock(
      ParquetFileReader fileReader,
      ParquetReadOptions options,
      int blockIdx,
      Set<ColumnPath> paths) {
    long rowCount = fileReader.getRowGroups().get(blockIdx).getRowCount();
    if (rowCount == 0) return RowRanges.EMPTY;
    FilterCompat.Filter filter = options.getRecordFilter();
    if (!FilterCompat.isFilteringRequired(filter)) return RowRanges.createSingle(rowCount);
    return ColumnIndexFilter.calculateRowRanges(
        filter, fileReader.getColumnIndexStore(blockIdx), paths, rowCount);
  }

  static Builder builder() {
    return new Builder();
  }

  /**
   * Collects ascending selected rows into ranges, as Parquet 1.18's {@code RowRanges.Builder}
   * does. The ranges are handed to {@code RowRanges.create} as the pages of an offset index, since
   * that is the only public way to build arbitrary ranges in Parquet 1.17.
   */
  static final class Builder {
    private long[] froms = new long[16];
    private long[] tos = new long[16];
    private int size = 0;

    private Builder() {}

    Builder addSelectedRow(long row) {
      if (size > 0 && tos[size - 1] + 1 == row) {
        tos[size - 1] = row;
      } else {
        if (size > 0 && row <= tos[size - 1]) {
          throw new IllegalArgumentException(
              "Rows must be added in ascending order: " + row + " after " + tos[size - 1]);
        }
        if (size == froms.length) {
          froms = Arrays.copyOf(froms, size * 2);
          tos = Arrays.copyOf(tos, size * 2);
        }
        froms[size] = row;
        tos[size] = row;
        size++;
      }
      return this;
    }

    RowRanges build() {
      if (size == 0) return RowRanges.EMPTY;
      final long[] f = froms;
      final long[] t = tos;
      final int n = size;
      OffsetIndex ranges = new OffsetIndex() {
        @Override public int getPageCount() { return n; }
        @Override public long getOffset(int pageIndex) { return 0L; }
        @Override public int getCompressedPageSize(int pageIndex) { return 0; }
        @Override public long getFirstRowIndex(int pageIndex) { return f[pageIndex]; }
        @Override public long getLastRowIndex(int pageIndex, long rowGroupRowCount) {
          return t[pageIndex];
        }
      };
      PrimitiveIterator.OfInt pages = IntStream.range(0, n).iterator();
      return RowRanges.create(t[n - 1] + 1, pages, ranges);
    }
  }
}
