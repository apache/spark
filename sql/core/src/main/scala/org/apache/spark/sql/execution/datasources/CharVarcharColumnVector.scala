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

package org.apache.spark.sql.execution.datasources

import org.apache.spark.sql.catalyst.util.CharVarcharReadNormalization
import org.apache.spark.sql.execution.{FileSourceScanExec, RowToColumnarTransition, SparkPlan}
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.vectorized.ConstantColumnVector
import org.apache.spark.sql.types.Decimal
import org.apache.spark.sql.vectorized.{ColumnarArray, ColumnarBatch, ColumnarMap, ColumnVector}
import org.apache.spark.unsafe.types.UTF8String

/** A string column of a reader batch, normalized as its values are read. */
private[sql] final class CharVarcharColumnVector(
    source: ColumnVector,
    normalize: UTF8String => UTF8String) extends ColumnVector(source.dataType()) {

  override def close(): Unit = source.close()
  override def closeIfFreeable(): Unit = source.closeIfFreeable()
  override def hasNull: Boolean = source.hasNull
  override def numNulls(): Int = source.numNulls()
  override def isNullAt(rowId: Int): Boolean = source.isNullAt(rowId)

  // A new view is created for every batch, even when the reader reuses its constant vector.
  private val isConstant = source.isInstanceOf[ConstantColumnVector]
  private var lastRowId = -1
  private var lastValue: UTF8String = _

  override def getUTF8String(rowId: Int): UTF8String = {
    val index = if (isConstant) 0 else rowId
    if (index != lastRowId) {
      lastValue = if (source.isNullAt(index)) null else normalize(source.getUTF8String(index))
      lastRowId = index
    }
    lastValue
  }

  private def notString: Nothing = throw new UnsupportedOperationException("Not a string access")
  override def getBoolean(rowId: Int): Boolean = notString
  override def getByte(rowId: Int): Byte = notString
  override def getShort(rowId: Int): Short = notString
  override def getInt(rowId: Int): Int = notString
  override def getLong(rowId: Int): Long = notString
  override def getFloat(rowId: Int): Float = notString
  override def getDouble(rowId: Int): Double = notString
  override def getArray(rowId: Int): ColumnarArray = notString
  override def getMap(rowId: Int): ColumnarMap = notString
  override def getDecimal(rowId: Int, precision: Int, scale: Int): Decimal = notString
  override def getBinary(rowId: Int): Array[Byte] = notString
  override def getChild(ordinal: Int): ColumnVector = notString
}

private[sql] object CharVarcharColumnVector {
  // A columnar operator (including one supplied by a plugin) may forward a reader batch.
  // A transition from rows creates fresh batches, so the reader's batch cannot cross it.
  def mayForwardNormalizedBatch(plan: SparkPlan): Boolean = plan match {
    case scan: FileSourceScanExec => scan.normalization.nonEmpty && scan.supportsColumnar
    case _: RowToColumnarTransition => false
    case p => p.supportsColumnar && p.children.exists(mayForwardNormalizedBatch)
  }

  // The view preserves the reader's columns and row indices, not a custom batch's rowIterator
  // or getRow implementation. Only the built-in readers guarantee this dense layout.
  def canWrap(
      format: FileFormat,
      normalization: CharVarcharReadNormalization,
      hasPreNormalizationFilters: Boolean): Boolean = {
    (format.getClass == classOf[ParquetFileFormat] || format.getClass == classOf[OrcFileFormat]) &&
      normalization.supportsColumnar(hasPreNormalizationFilters)
  }

  def wrapBatch(
      batch: ColumnarBatch,
      columns: Seq[(Int, UTF8String => UTF8String)]): ColumnarBatch = {
    val vectors = Array.tabulate(batch.numCols())(batch.column)
    columns.foreach { case (ordinal, normalize) =>
      vectors(ordinal) = new CharVarcharColumnVector(vectors(ordinal), normalize)
    }
    // The file format owns the input layout and may customize cleanup on the batch itself.
    new ColumnarBatch(vectors, batch.numRows()) {
      override def close(): Unit = batch.close()
      override def closeIfFreeable(): Unit = batch.closeIfFreeable()
    }
  }
}
