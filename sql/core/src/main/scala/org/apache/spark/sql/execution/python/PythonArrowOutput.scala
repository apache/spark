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
package org.apache.spark.sql.execution.python

import java.io.DataInputStream
import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._

import org.apache.arrow.vector.{BaseFixedWidthVector, BaseLargeVariableWidthVector, BaseVariableWidthVector, BaseVariableWidthViewVector, BitVectorHelper, FieldVector, ValueVector, VectorSchemaRoot}
import org.apache.arrow.vector.complex.{BaseRepeatedValueVector, ListVector}
import org.apache.arrow.vector.ipc.ArrowStreamReader

import org.apache.spark.{SparkEnv, TaskContext, TaskKilledException}
import org.apache.spark.api.python.{BasePythonRunner, PythonWorker, PythonWorkerHandle, SpecialLengths}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.vectorized.ReusedArrowColumnVector
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, SqlObjectType, StructType}
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.util.{TaskInputThreads, Utils}

private[python] object PythonArrowOutput {

  /**
   * Checks the types of the columns that a Python worker returned. An OBJECT matches a STRUCT:
   * Arrow tells them apart only by field metadata, which a worker does not always replace with that
   * of the declared type when a function returns its input.
   */
  def checkOutputTypes(
      operation: String,
      outputTypes: Seq[DataType],
      actualTypes: Seq[DataType]): Unit = {
    if (!DataType.equalsIgnoreCompatibleCollation(outputTypes, actualTypes) &&
        !DataType.equalsIgnoreCompatibleCollation(
          outputTypes.map(objectsAsStructs), actualTypes.map(objectsAsStructs))) {
      throw QueryExecutionErrors.arrowDataTypeMismatchError(operation, outputTypes, actualTypes)
    }
  }

  /**
   * Checks the type of the rows that a `mapInArrow` or `mapInPandas` function returned. A field may
   * be nullable in the declared type only. As in [[checkOutputTypes]], an OBJECT matches a STRUCT,
   * with the same rule for its attributes.
   */
  def checkMapOutputType(
      operation: String,
      outputType: DataType,
      actualType: DataType): Unit = {
    if (!DataType.equalsIgnoreCompatibleNullability(from = actualType, to = outputType) &&
        !DataType.equalsIgnoreCompatibleNullability(
          from = objectsAsStructs(actualType), to = objectsAsStructs(outputType))) {
      throw QueryExecutionErrors.arrowDataTypeMismatchError(
        operation, Seq(outputType), Seq(actualType))
    }
  }

  def objectsAsStructs(dataType: DataType): DataType = dataType.transformRecursively {
    case SqlObjectType(fields) =>
      StructType(fields.map(f => f.copy(dataType = objectsAsStructs(f.dataType))))
  }
}

/**
 * A trait that can be mixed-in with [[BasePythonRunner]]. It implements the logic from
 * Python (Arrow) to JVM (output type being deserialized from ColumnarBatch).
 */
private[python] trait PythonArrowOutput[OUT <: AnyRef] { self: BasePythonRunner[_, OUT] =>

  protected def pythonMetrics: Map[String, SQLMetric]

  protected def handleMetadataAfterExec(stream: DataInputStream): Unit = { }

  protected def deserializeColumnarBatch(batch: ColumnarBatch, schema: StructType): OUT

  // The limits for slicing the batches returned from Python. A runner whose consumer cannot take
  // a batch split into several, e.g. one that pairs each batch with one input row, overrides both
  // to -1, as `ArrowPythonUDTFRunner` does.
  protected def arrowMaxRecordsPerOutputBatch: Int = SQLConf.get.arrowMaxRecordsPerOutputBatch

  protected def arrowMaxBytesPerOutputBatch: Int = SQLConf.get.arrowMaxBytesPerOutputBatch.toInt

  if (arrowMaxRecordsPerOutputBatch > 0 && arrowMaxBytesPerOutputBatch > 0) {
    throw new IllegalArgumentException(
      "Both max records and max bytes of an Arrow output batch cannot be set at the same time.")
  }

  protected def newReaderIterator(
      stream: DataInputStream,
      writer: Writer,
      startTime: Long,
      env: SparkEnv,
      worker: PythonWorker,
      handle: Option[PythonWorkerHandle],
      releasedOrClosed: AtomicBoolean,
      context: TaskContext,
      readerInput: Option[ReaderInputStream]): ReaderIterator = {

    new ReaderIterator(
      stream, writer, startTime, env, worker, handle, releasedOrClosed, context, readerInput) {

      private val allocator = ArrowUtils.rootAllocator.newChildAllocator(
        s"stdin reader for $pythonExec", 0, Long.MaxValue)

      private var reader: ArrowStreamReader = _
      private var root: VectorSchemaRoot = _
      private var schema: StructType = _
      private var processor: ArrowOutputProcessor = _
      private var closed = false

      context.addTaskCompletionListener[Unit] { _ =>
        // Input threads may still load a batch or consume values returned by it. Waiting only
        // for read() would leave those borrowed values unprotected. Completion itself must not
        // wait: other listeners stop the process that the input thread may be blocked writing to.
        TaskInputThreads.runAfterInputThreads(context) {
          closeReader()
        }
      }

      private def closeReader(): Unit = synchronized {
        if (!closed) {
          closed = true
          Utils.tryWithSafeFinally {
            Utils.tryWithSafeFinally {
              if (processor != null) processor.close()
            } {
              if (reader != null) reader.close(false)
            }
          } {
            allocator.close()
          }
        }
      }

      private var batchLoaded = true

      protected override def handleEndOfDataSection(): Unit = {
        handleMetadataAfterExec(stream)
        super.handleEndOfDataSection()
      }

      protected override def handleMetricsData(): Unit = {
        // Get data size from pythonMetrics which is already being tracked
        totalDataReceived = pythonMetrics.get("pythonDataReceived")
          .map(_.value)
          .getOrElse(0L)
        super.handleMetricsData()
      }

      protected override def read(): OUT = {
        if (context.isCompleted()) {
          throw new TaskKilledException("Cannot read Python Arrow output after task completion")
        }
        throwIfWriterFailed()
        try {
          if (reader != null && batchLoaded) {
            batchLoaded = processor.loadBatch()
            if (batchLoaded) {
              batchesProcessed += 1
              val batch = processor.produceBatch()
              deserializeColumnarBatch(batch, schema)
            } else {
              closeReader()
              // Reach end of stream. Call `read()` again to read control data.
              read()
            }
          } else {
            stream.readInt() match {
              case SpecialLengths.START_ARROW_STREAM =>
                reader = new ArrowStreamReader(stream, allocator)
                root = reader.getVectorSchemaRoot()
                schema = ArrowUtils.fromArrowSchema(root.getSchema())

                if (arrowMaxRecordsPerOutputBatch > 0) {
                  processor = new SliceRecordsArrowOutputProcessorImpl(
                    reader, pythonMetrics, arrowMaxRecordsPerOutputBatch)
                } else if (arrowMaxBytesPerOutputBatch > 0) {
                  processor = new SliceBytesArrowOutputProcessorImpl(
                    reader, pythonMetrics, arrowMaxBytesPerOutputBatch)
                } else {
                  processor = new ArrowOutputProcessorImpl(reader, pythonMetrics)
                }

                read()
              case SpecialLengths.METRICS_DATA =>
                handleMetricsData()
                read()
              case SpecialLengths.PYTHON_EXCEPTION_THROWN =>
                throw handlePythonException()
              case SpecialLengths.END_OF_DATA_SECTION =>
                handleEndOfDataSection()
                null.asInstanceOf[OUT]
            }
          }
        } catch handleException
      }
    }
  }
}

private[python] trait BasicPythonArrowOutput extends PythonArrowOutput[ColumnarBatch] {
  self: BasePythonRunner[_, ColumnarBatch] =>

  protected def deserializeColumnarBatch(
      batch: ColumnarBatch,
      schema: StructType): ColumnarBatch = batch
}

trait ArrowOutputProcessor {
  def loadBatch(): Boolean
  protected def getRoot: VectorSchemaRoot
  protected def getVectors(root: VectorSchemaRoot): Array[ColumnVector]
  def produceBatch(): ColumnarBatch
  def close(): Unit
}

/**
 * Loads every batch from Python into the reader's root and returns batches over the same vectors,
 * so the vectors of a batch are only valid until the next one is loaded. They are
 * [[ReusedArrowColumnVector]]s: a consumer does not hold them past the next batch, and its
 * `closeIfFreeable` leaves them to this processor, which closes them in `close`.
 */
class ArrowOutputProcessorImpl(reader: ArrowStreamReader, pythonMetrics: Map[String, SQLMetric])
    extends ArrowOutputProcessor {
  protected val root = reader.getVectorSchemaRoot()
  protected val schema: StructType = ArrowUtils.fromArrowSchema(root.getSchema())
  private val vectors: Array[ColumnVector] = root.getFieldVectors().asScala.map { vector =>
    new ReusedArrowColumnVector(vector)
  }.toArray[ColumnVector]

  protected var rowCount = -1

  override def loadBatch(): Boolean = {
    val bytesReadStart = reader.bytesRead()
    val batchLoaded = reader.loadNextBatch()
    if (batchLoaded) {
      rowCount = root.getRowCount
      val bytesReadEnd = reader.bytesRead()
      pythonMetrics("pythonNumRowsReceived") += rowCount
      pythonMetrics("pythonDataReceived") += bytesReadEnd - bytesReadStart
    }
    batchLoaded
  }

  protected override def getRoot: VectorSchemaRoot = root
  protected override def getVectors(root: VectorSchemaRoot): Array[ColumnVector] = vectors
  override def produceBatch(): ColumnarBatch = {
    val batchRoot = getRoot
    val vectors = getVectors(batchRoot)
    val batch = new ColumnarBatch(vectors)
    batch.setNumRows(batchRoot.getRowCount)
    batch
  }
  override def close(): Unit = {
    vectors.foreach(_.close())
    root.close()
  }
}

abstract class BaseSliceArrowOutputProcessor(
    reader: ArrowStreamReader,
    pythonMetrics: Map[String, SQLMetric])
  extends ArrowOutputProcessorImpl(reader, pythonMetrics) {

  protected var currentRowIdx = -1
  protected var prevRoot: VectorSchemaRoot = root

  override def loadBatch(): Boolean = {
    if (currentRowIdx < rowCount) {
      true
    } else {
      val loaded = super.loadBatch()
      currentRowIdx = 0
      loaded
    }
  }

  override def produceBatch(): ColumnarBatch = {
    val batchRoot = getRoot
    closePrevSlice()
    prevRoot = batchRoot

    val batch = new ColumnarBatch(getVectors(batchRoot))
    batch.setNumRows(batchRoot.getRowCount)
    batch
  }

  // The vectors are either those of the reader's root, into which the next batch is loaded, or
  // those of a slice of it, which is closed once the next one is produced, so both are reused
  // vectors.
  protected override def getVectors(root: VectorSchemaRoot): Array[ColumnVector] = {
    if (root eq this.root) {
      super.getVectors(root)
    } else {
      root.getFieldVectors.asScala.map { vector =>
        new ReusedArrowColumnVector(vector)
      }.toArray[ColumnVector]
    }
  }

  // Releases the previous output batch if it is a slice. The reader loads every batch from Python
  // into the same root, so it must not be closed here; `ArrowOutputProcessorImpl.close` closes it.
  private def closePrevSlice(): Unit = {
    if (prevRoot ne root) {
      prevRoot.close()
    }
  }

  override def close(): Unit = {
    closePrevSlice()
    super.close()
  }

  private[python] def canSlice(root: VectorSchemaRoot): Boolean =
    root.getFieldVectors.asScala.forall(BaseSliceArrowOutputProcessor.canSlice)
}

object BaseSliceArrowOutputProcessor {
  /**
   * Returns whether `VectorSchemaRoot.slice` can slice `vector` and its children. Arrow computes
   * some byte positions of a slice in int, so it throws, and leaks the vectors sliced so far, for
   * a fixed-width vector of 2 GiB or more, a view vector with 2^27 rows or more, or a list vector
   * with 2^29 - 1 rows or more. A batch that holds one is output whole instead, and the writers of
   * columnar data sources convert such a column instead of slicing it.
   *
   * The offset positions of a list vector overflow only from 2^29 rows, but a slice of `length`
   * rows also allocates `(length + 1) * 4` bytes of offsets in int, and a list vector nested in
   * another one is sliced over all its rows when the slice of its parent covers them.
   */
  private[execution] def canSlice(vector: FieldVector): Boolean = {
    val fits = vector match {
      case v: BaseFixedWidthVector => v.getValueCount.toLong * v.getTypeWidth <= Int.MaxValue
      case v: BaseVariableWidthViewVector =>
        v.getValueCount.toLong * BaseVariableWidthViewVector.ELEMENT_SIZE <= Int.MaxValue
      case v: ListVector =>
        (v.getValueCount + 1L) * BaseRepeatedValueVector.OFFSET_WIDTH <= Int.MaxValue
      case _ => true
    }
    fits && vector.getChildrenFromFields.asScala.forall(canSlice)
  }
}

class SliceBytesArrowOutputProcessorImpl(
    reader: ArrowStreamReader,
    pythonMetrics: Map[String, SQLMetric],
    arrowMaxBytesPerOutputBatch: Int)
  extends BaseSliceArrowOutputProcessor(reader, pythonMetrics) {

  // The number of rows from which the search for the next slice of the current batch starts.
  private var sliceRowCount = 0
  // Whether the last output batch is one row larger than the limit.
  private var lastRowTooLarge = false

  protected override def getRoot: VectorSchemaRoot = {
    if (currentRowIdx == 0) {
      lastRowTooLarge = false
      // Output the whole root if it fits, which happens only if no row of it has been output yet,
      // or if Arrow cannot slice it.
      val rootBytes = batchBytes(root)
      if (rootBytes <= arrowMaxBytesPerOutputBatch || !canSlice(root)) {
        currentRowIdx = rowCount
        return root
      }
      // The first search starts from the rows that would fit at the bytes per row of the root.
      val estimate = math.max(rowCount.toLong * arrowMaxBytesPerOutputBatch / rootBytes, 1L)
      sliceRowCount = math.min(
        estimate, (rowCount * SliceBytesArrowOutputProcessorImpl.stepRatio).toLong).toInt
    }
    if (lastRowTooLarge) {
      // Probe the row after a row larger than the limit alone, and output it if it is larger than
      // the limit too, so that a run of such rows does not search from `sliceRowCount` every row.
      val rootSlice = root.slice(currentRowIdx, 1)
      if (batchBytes(rootSlice) > arrowMaxBytesPerOutputBatch) {
        currentRowIdx += 1
        return rootSlice
      }
      rootSlice.close()
      lastRowTooLarge = false
    }
    // We iteratively shrink the slice by 10% until it fits. Each later search starts from the
    // number of rows that would fit at the bytes per row of the last slice that fit, or of the
    // root while none has, rather than from all the remaining rows, since a slice usually copies
    // its offset buffers, and restarting from all the remaining rows would copy them again and
    // again.
    var numRows = math.min(sliceRowCount, rowCount - currentRowIdx)
    while (numRows > 0) {
      val rootSlice = root.slice(currentRowIdx, numRows)
      val bytes = batchBytes(rootSlice)
      if (bytes <= arrowMaxBytesPerOutputBatch) {
        // Never below `numRows`, so the next slice can grow again after a run of large rows.
        val estimate = numRows.toLong * arrowMaxBytesPerOutputBatch / math.max(bytes, 1L)
        sliceRowCount = math.min(estimate, Int.MaxValue).toInt
        currentRowIdx += numRows
        return rootSlice
      }
      if (numRows == 1) {
        // Even a single row is larger than the limit, so we output a batch with that one row.
        // Normally, this should not happen, but it is possible if the data is very large. The
        // next search starts from where this one did, since the next rows may be much smaller.
        lastRowTooLarge = true
        currentRowIdx += 1
        return rootSlice
      }
      rootSlice.close()
      numRows = (numRows * SliceBytesArrowOutputProcessorImpl.stepRatio).toInt
    }
    // A batch of one row that is larger than the limit, where the search does not run.
    val rootSlice = root.slice(currentRowIdx, 1)
    currentRowIdx += 1
    rootSlice
  }

  private[python] def batchBytes(root: VectorSchemaRoot): Long =
    SliceBytesArrowOutputProcessorImpl.batchBytes(root)
}

object SliceBytesArrowOutputProcessorImpl {
  private val stepRatio = 0.9

  /** Returns the size in bytes of the buffers of `root`, as the sum of [[bufferSize]]. */
  private[python] def batchBytes(root: VectorSchemaRoot): Long =
    root.getFieldVectors.asScala.map(bufferSize).sum

  /**
   * Returns the size in bytes of the buffers of `vector`, like `ValueVector.getBufferSize` but as
   * a Long. `getBufferSize` computes the size in int, so it wraps around for a vector over 2 GiB,
   * e.g. a struct vector, which adds up the sizes of its children, such as the one top-level
   * struct vector that holds the output of mapInArrow, mapInPandas and applyInPandas. A large
   * variable-width vector computes it in Long but caps it at Int.MaxValue instead.
   *
   * Fixed-width and (large) variable-width vectors are measured in Long. A nested vector adds up
   * its children in Long, but its own buffers come from its int `getBufferSize`, so they are
   * still wrong when they alone reach 2 GiB, e.g. the offsets of a list vector with 2^29 - 1 rows
   * or more. Other vectors, e.g. the view vectors, fall back to `getBufferSize`.
   */
  private[python] def bufferSize(vector: ValueVector): Long = vector match {
    case v: BaseFixedWidthVector if v.getTypeWidth > 0 && v.getValueCount > 0 =>
      BitVectorHelper.getValidityBufferSizeFromCount(v.getValueCount) +
        v.getValueCount.toLong * v.getTypeWidth
    case v: BaseVariableWidthVector if v.getValueCount > 0 =>
      val offsetWidth = BaseVariableWidthVector.OFFSET_WIDTH
      BitVectorHelper.getValidityBufferSizeFromCount(v.getValueCount) +
        (v.getValueCount + 1L) * offsetWidth +
        v.getOffsetBuffer.getInt(v.getValueCount.toLong * offsetWidth)
    case v: BaseLargeVariableWidthVector if v.getValueCount > 0 =>
      val offsetWidth = BaseLargeVariableWidthVector.OFFSET_WIDTH
      BitVectorHelper.getValidityBufferSizeFromCount(v.getValueCount) +
        (v.getValueCount + 1L) * offsetWidth +
        v.getOffsetBuffer.getLong(v.getValueCount.toLong * offsetWidth)
    case v: FieldVector if !v.getChildrenFromFields.isEmpty =>
      val children = v.getChildrenFromFields.asScala.toSeq
      // The size of the buffers of the nested vector itself, e.g. the validity and offsets. Its
      // `getBufferSize` adds them to the sizes of its children in int, so subtracting the sizes
      // of the children in int cancels out any wrap-around of the sum.
      val ownBytes = v.getBufferSize - children.map(_.getBufferSize).sum
      ownBytes + children.map(bufferSize).sum
    case v => v.getBufferSize
  }
}

class SliceRecordsArrowOutputProcessorImpl(
    reader: ArrowStreamReader,
    pythonMetrics: Map[String, SQLMetric],
    arrowMaxRecordsPerOutputBatch: Int)
  extends BaseSliceArrowOutputProcessor(reader, pythonMetrics) {

  protected override def getRoot: VectorSchemaRoot = {
    val numRows = math.min(rowCount - currentRowIdx, arrowMaxRecordsPerOutputBatch)
    // Output the whole root only if this chunk is the whole batch, or if Arrow cannot slice the
    // batch, which is checked before any row of it has been output.
    if (numRows == rowCount || (currentRowIdx == 0 && !canSlice(root))) {
      currentRowIdx = rowCount
      root
    } else {
      val rootSlice = root.slice(currentRowIdx, numRows)
      currentRowIdx = currentRowIdx + numRows
      rootSlice
    }
  }
}
