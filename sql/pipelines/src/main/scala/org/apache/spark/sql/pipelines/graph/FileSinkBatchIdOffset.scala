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

package org.apache.spark.sql.pipelines.graph

import java.nio.charset.StandardCharsets.UTF_8

import org.apache.hadoop.fs.Path

import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.streaming.sinks.FileStreamSink

/**
 * A full refresh starts a sink flow from a new checkpoint, whose batch IDs begin at 0 again, while
 * the log of a file sink keeps the batches of the previous checkpoints. This records, for each new
 * checkpoint version, where its batches continue in that log.
 */
private[graph] object FileSinkBatchIdOffset {

  /** The file sits next to the checkpoint version directories, not inside one. */
  private def offsetFile(checkpointDir: Path): Path =
    new Path(checkpointDir.getParent, s"fileSinkBatchIdOffset-${checkpointDir.getName}")

  /** Must be called before `nextCheckpointDir` is created. */
  def record(spark: SparkSession, sink: Sink, nextCheckpointDir: Path): Unit = {
    CaseInsensitiveMap(sink.options).get("path")
      .flatMap(p => FileStreamSink.latestCommittedBatchId(spark, new Path(p)))
      .foreach { latest =>
        val file = offsetFile(nextCheckpointDir)
        val fs = file.getFileSystem(spark.sessionState.newHadoopConf())
        val out = fs.create(file, true)
        try out.write((latest + 1).toString.getBytes(UTF_8)) finally out.close()
      }
  }

  /** The sink options that a flow running on `checkpointDir` has to add. */
  def options(spark: SparkSession, checkpointDir: Path): Map[String, String] = {
    val file = offsetFile(checkpointDir)
    val fs = file.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(file)) {
      val in = fs.open(file)
      val offset = try new String(in.readAllBytes(), UTF_8) finally in.close()
      Map(FileStreamSink.BATCH_ID_OFFSET_OPTION -> offset)
    } else {
      Map.empty
    }
  }
}
