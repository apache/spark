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
package org.apache.spark.sql.execution.datasources.parquet

import java.io.IOException

import scala.jdk.CollectionConverters._

import org.apache.hadoop.mapreduce.{InputSplit, RecordReader, TaskAttemptContext}
import org.apache.parquet.column.page.PageReadStore
import org.apache.parquet.hadoop.ParquetRecordReader

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.vectorized.WritableColumnVector
import org.apache.spark.sql.types.{DataType, IntegerType, LongType, StructField, StructType}


object ParquetRowIndexUtil {
  /**
   * Generate row indexes for vectorized readers.
  */
  class RowIndexGenerator(rowIndexColumnIdx: Int) {
    var rowIndexIterator: Iterator[Long] = _

    /** For Parquet only: initialize the generator using provided PageReadStore. */
    def initFromPageReadStore(pages: PageReadStore): Unit = {
      if (!pages.getRowIndexOffset.isPresent) {
        throw new IOException("PageReadStore returned no row index offset.")
      }
      val startingRowIdx: Long = pages.getRowIndexOffset.get()
      if (pages.getRowIndexes.isPresent) {
        // The presence of `getRowIndexes` indicates that page skipping is effective and only
        // a subset of rows in the row group is going to be read. Note that there is a name
        // collision here: these row indexes (unlike ones this class is generating) are counted
        // starting from 0 in each of the row groups.
        rowIndexIterator = pages.getRowIndexes.get.asScala.map(idx => idx + startingRowIdx)
      } else {
        val numRowsInRowGroup = pages.getRowCount
        rowIndexIterator = (startingRowIdx until startingRowIdx + numRowsInRowGroup).iterator
      }
    }

    /** Drops the iterator of the row group initialized last, which holds the rows it read. */
    def release(): Unit = {
      rowIndexIterator = null
    }

    def populateRowIndex(columnVectors: Array[ParquetColumnVector], numRows: Int): Unit = {
      populateRowIndex(columnVectors(rowIndexColumnIdx).getValueVector, numRows)
    }

    def populateRowIndex(columnVector: WritableColumnVector, numRows: Int): Unit = {
      for (i <- 0 until numRows) {
        columnVector.putLong(i, rowIndexIterator.next())
      }
    }
  }

  def createGeneratorIfNeeded(sparkSchema: StructType): RowIndexGenerator = {
    val columnIdx = findRowIndexColumnIndexInSchema(sparkSchema)
    if (columnIdx >= 0) new RowIndexGenerator(columnIdx)
    else null
  }

  /**
   * Generates the index, within the file, of the row group each row is in, for vectorized readers.
   * A batch holds rows of a single row group, so the whole batch gets the same value.
   */
  class RowGroupIndexGenerator(rowGroupIndexColumnIdx: Int) {
    private var rowGroupIndex: Int = -1

    /**
     * Looks up the row group of `pages` in `rowGroupIndexes` by the file-level index of its first
     * row, which parquet-java knows even when the reader sees only some of the row groups.
     */
    def initFromPageReadStore(
        pages: PageReadStore,
        rowGroupIndexes: ParquetRowGroupIndexes): Unit = {
      if (!pages.getRowIndexOffset.isPresent) {
        throw new IOException("PageReadStore returned no row index offset.")
      }
      rowGroupIndex = rowGroupIndexes.rowGroupStartingAt(pages.getRowIndexOffset.get())
    }

    def release(): Unit = {
      rowGroupIndex = -1
    }

    def populateRowGroupIndex(columnVectors: Array[ParquetColumnVector], numRows: Int): Unit = {
      if (numRows > 0) {
        columnVectors(rowGroupIndexColumnIdx).getValueVector.putInts(0, numRows, rowGroupIndex)
      }
    }
  }

  def createRowGroupIndexGeneratorIfNeeded(sparkSchema: StructType): RowGroupIndexGenerator = {
    val columnIdx = findRowGroupIndexColumnIndexInSchema(sparkSchema)
    if (columnIdx >= 0) new RowGroupIndexGenerator(columnIdx)
    else null
  }

  /**
   * A wrapper for `ParquetRecordReader` that sets row index column to the correct value in
   * the returned InternalRow. Used in combination with non-vectorized (parquet-mr) Parquet reader.
   */
  private class RecordReaderWithRowIndexes(
      parent: ParquetRecordReader[InternalRow],
      rowIndexColumnIdx: Int,
      rowGroupIndexColumnIdx: Int,
      rowGroupIndexes: Option[ParquetRowGroupIndexes])
    extends RecordReader[Void, InternalRow] {

    override def initialize(
        inputSplit: InputSplit,
        taskAttemptContext: TaskAttemptContext): Unit = {
      parent.initialize(inputSplit, taskAttemptContext)
    }

    override def nextKeyValue(): Boolean = parent.nextKeyValue()

    override def getCurrentKey: Void = parent.getCurrentKey

    override def getCurrentValue: InternalRow = {
      val row = parent.getCurrentValue
      if (rowIndexColumnIdx >= 0) {
        row.setLong(rowIndexColumnIdx, parent.getCurrentRowIndex)
      }
      if (rowGroupIndexColumnIdx >= 0) {
        // The row index is file-level, so its row group is found among all of the file's.
        row.setInt(rowGroupIndexColumnIdx,
          rowGroupIndexes.get.rowGroupContaining(parent.getCurrentRowIndex))
      }
      row
    }

    override def getProgress: Float = parent.getProgress

    override def close(): Unit = parent.close()
  }

  /**
   * Wraps `reader` to fill the row index and row group index columns of `sparkSchema`, if it has
   * them. The row group index column needs `rowGroupIndexes`, the row groups of the whole file.
   */
  def addRowIndexToRecordReaderIfNeeded(
      reader: ParquetRecordReader[InternalRow],
      sparkSchema: StructType,
      rowGroupIndexes: Option[ParquetRowGroupIndexes] = None): RecordReader[Void, InternalRow] = {
    val rowIndexColumnIdx = findRowIndexColumnIndexInSchema(sparkSchema)
    val rowGroupIndexColumnIdx = findRowGroupIndexColumnIndexInSchema(sparkSchema)
    if (rowGroupIndexColumnIdx >= 0 && rowGroupIndexes.isEmpty) {
      throw new IllegalArgumentException(
        s"Reading ${ParquetFileFormat.ROW_GROUP_INDEX_TEMPORARY_COLUMN_NAME} needs the row " +
          "group indexes of the file")
    }
    if (rowIndexColumnIdx >= 0 || rowGroupIndexColumnIdx >= 0) {
      new RecordReaderWithRowIndexes(
        reader, rowIndexColumnIdx, rowGroupIndexColumnIdx, rowGroupIndexes)
    } else {
      reader
    }
  }

  def findRowIndexColumnIndexInSchema(sparkSchema: StructType): Int =
    findColumnIndexInSchema(
      sparkSchema, ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME, LongType)

  def findRowGroupIndexColumnIndexInSchema(sparkSchema: StructType): Int =
    findColumnIndexInSchema(
      sparkSchema, ParquetFileFormat.ROW_GROUP_INDEX_TEMPORARY_COLUMN_NAME, IntegerType)

  private def findColumnIndexInSchema(
      sparkSchema: StructType,
      name: String,
      dataType: DataType): Int = {
    sparkSchema.fields.zipWithIndex.find { case (field: StructField, _: Int) =>
      field.name == name
    } match {
      case Some((field: StructField, idx: Int)) =>
        if (field.dataType != dataType) {
          throw new RuntimeException(s"$name must be of ${dataType.getClass.getSimpleName}")
        }
        idx
      case _ => -1
    }
  }

  def isRowIndexColumn(column: ParquetColumn): Boolean = {
    column.path.length == 1 && column.path.last == ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME
  }

  def isRowGroupIndexColumn(column: ParquetColumn): Boolean = {
    column.path.length == 1 &&
      column.path.last == ParquetFileFormat.ROW_GROUP_INDEX_TEMPORARY_COLUMN_NAME
  }

  /** Whether `sparkSchema` has the row group index column, which needs the full footer. */
  def needsRowGroupIndexes(sparkSchema: StructType): Boolean =
    sparkSchema.fieldNames.contains(ParquetFileFormat.ROW_GROUP_INDEX_TEMPORARY_COLUMN_NAME)
}
