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

package org.apache.spark.sql.execution.datasources.v2

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.{SparkException, SparkFunSuite, TaskContext}
import org.apache.spark.sql.catalyst.{InternalRow, ProjectingInternalRow}
import org.apache.spark.sql.catalyst.util.{ReplaceDataProjections, WriteDeltaProjections}
import org.apache.spark.sql.catalyst.util.RowDeltaUtils.{COPY_OPERATION, INSERT_OPERATION, REINSERT_OPERATION, UPDATE_OPERATION}
import org.apache.spark.sql.connector.write.{DataWriterFactory, DeltaWriter, WriterCommitMessage}
import org.apache.spark.sql.types.StructType

class RowLevelWritingSparkTaskSuite extends SparkFunSuite {

  // a writer for every row-level writing task that records each call and the int values of its
  // rows other than metadata
  private class RecordingWriter extends DeltaWriter[InternalRow] {
    val calls = ArrayBuffer.empty[(String, Seq[Seq[Int]])]
    private def record(method: String, rows: InternalRow*): Unit = {
      calls += method -> rows.map(row => (0 until row.numFields).map(row.getInt))
    }
    override def delete(metadata: InternalRow, id: InternalRow): Unit = record("delete", id)
    override def update(metadata: InternalRow, id: InternalRow, row: InternalRow): Unit =
      record("update", id, row)
    override def reinsert(metadata: InternalRow, row: InternalRow): Unit = record("reinsert", row)
    override def insert(row: InternalRow): Unit = record("insert", row)
    override def write(row: InternalRow): Unit = record("write", row)
    override def write(metadata: InternalRow, row: InternalRow): Unit = record("write", row)
    override def writeColumnUpdate(row: InternalRow): Unit = record("writeColumnUpdate", row)
    override def writeColumnUpdate(metadata: InternalRow, row: InternalRow): Unit =
      record("writeColumnUpdate", row)
    override def commit(): WriterCommitMessage = null
    override def abort(): Unit = {}
    override def close(): Unit = {}
  }

  private def run(task: WritingSparkTask[_], rows: InternalRow*): RecordingWriter = {
    val writer = new RecordingWriter
    val factory: DataWriterFactory = (_, _) => writer
    task.run(factory, TaskContext.empty(), rows.iterator, useCommitCoordinator = false, Map.empty)
    writer
  }

  // a projection of the given ordinals of a query row (operation, pk, salary, dep), all ints
  private def projection(ordinals: Int*): ProjectingInternalRow = {
    val names = Seq("operation", "pk", "salary", "dep")
    ProjectingInternalRow(
      StructType.fromDDL(ordinals.map(i => s"${names(i)} INT").mkString(", ")),
      ordinals.toIndexedSeq)
  }

  test("SPARK-63100: a row-level writing task without the data projection that a row needs " +
    "fails with an internal error") {
    val metadata = projection(1)
    val rowId = projection(1)
    val copyOnWriteTasks = Seq(
      DataWithProjectionWritingSparkTask(ReplaceDataProjections(None, None, None), Map.empty),
      DataAndMetadataWritingSparkTask(
        ReplaceDataProjections(None, None, Some(metadata)), Map.empty))
    val deltaTasks = Seq(
      DeltaWritingSparkTask(WriteDeltaProjections(None, None, rowId, None), Map.empty),
      DeltaWithMetadataWritingSparkTask(
        WriteDeltaProjections(None, None, rowId, Some(metadata)), Map.empty))
    val cases =
      copyOnWriteTasks.map(_ -> Seq(UPDATE_OPERATION -> "updated", COPY_OPERATION -> "copied")) ++
        deltaTasks.map(_ -> Seq(UPDATE_OPERATION -> "updated", REINSERT_OPERATION -> "reinserted"))

    cases.foreach { case (task, rowKinds) =>
      (rowKinds :+ (INSERT_OPERATION -> "inserted")).foreach { case (operation, rowKind) =>
        checkError(
          exception = intercept[SparkException](run(task, InternalRow(operation, 1, 2, 3))),
          condition = "INTERNAL_ERROR",
          parameters = Map("message" -> s"The write has no projection for $rowKind rows."))
      }
    }
  }

  test("SPARK-63100: a row-level writing task for metadata without a metadata projection fails " +
    "with an internal error") {
    val row = Some(projection(1, 2, 3))
    Seq(
      DataAndMetadataWritingSparkTask(ReplaceDataProjections(row, None, None), Map.empty),
      DeltaWithMetadataWritingSparkTask(
        WriteDeltaProjections(row, None, projection(1), None), Map.empty)
    ).foreach { task =>
      checkError(
        exception = intercept[SparkException](run(task)),
        condition = "INTERNAL_ERROR",
        parameters = Map("message" -> "The write has no metadata projection."))
    }
  }

  test("SPARK-63100: with a column update projection, a row-level writing task writes inserted " +
    "rows through the row projection and updated, copied and reinserted rows through the column " +
    "update projection") {
    val row = Some(projection(1, 2, 3))
    val columnUpdate = Some(projection(1, 2))
    val metadata = Some(projection(3))
    val rowId = projection(1)
    val updated = InternalRow(UPDATE_OPERATION, 1, 10, 100)
    val inserted = InternalRow(INSERT_OPERATION, 2, 20, 200)
    val copied = InternalRow(COPY_OPERATION, 3, 30, 300)
    val reinserted = InternalRow(REINSERT_OPERATION, 4, 40, 400)

    Seq(
      DataWithProjectionWritingSparkTask(
        ReplaceDataProjections(row, columnUpdate, None), Map.empty),
      DataAndMetadataWritingSparkTask(
        ReplaceDataProjections(row, columnUpdate, metadata), Map.empty)
    ).foreach { task =>
      assert(run(task, updated, copied, inserted).calls == Seq(
        "writeColumnUpdate" -> Seq(Seq(1, 10)),
        "writeColumnUpdate" -> Seq(Seq(3, 30)),
        "write" -> Seq(Seq(2, 20, 200))), task)
    }
    Seq(
      DeltaWritingSparkTask(WriteDeltaProjections(row, columnUpdate, rowId, None), Map.empty),
      DeltaWithMetadataWritingSparkTask(
        WriteDeltaProjections(row, columnUpdate, rowId, metadata), Map.empty)
    ).foreach { task =>
      assert(run(task, updated, reinserted, inserted).calls == Seq(
        "update" -> Seq(Seq(1), Seq(1, 10)),
        "reinsert" -> Seq(Seq(4, 40)),
        "insert" -> Seq(Seq(2, 20, 200))), task)
    }
  }
}
