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
package org.apache.spark.sql.execution.datasources.v2.python

import org.apache.spark.JobArtifactSet
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.read.streaming.MicroBatchStream
import org.apache.spark.sql.internal.connector.SupportsMetadata
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class PythonScan(
    ds: PythonDataSourceV2,
    shortName: String,
    outputSchema: StructType,
    options: CaseInsensitiveStringMap,
    supportedFilters: Array[Filter],
    pushedLimit: Option[Int] = None,
    // Read info computed during filter/limit pushdown, if any. Scoped to this scan so it does not
    // leak across scans that share the same `PythonDataSourceV2` (see `PythonScanBuilder`).
    readInfo: Option[PythonDataSourceReadInfo] = None,
    // The lookup planned while the scan was built, for a lookup scan.
    lookupPlan: Option[PythonDataSourceLookupPlan] = None
) extends Scan with SupportsMetadata {
  override def toBatch: Batch = new PythonBatch(ds, shortName, outputSchema, options, readInfo)

  override def toExternalLookup(): ExternalLookup = lookupPlan match {
    case Some(plan) => new PythonExternalLookup(ds.source, plan, outputSchema)
    case None => super.toExternalLookup()
  }

  override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream = {
    val runner = PythonMicroBatchStream.createPythonStreamingSourceRunner(
      ds, shortName, outputSchema, options)
    runner.init()

    val supportedFeatures = runner.checkSupportedFeatures()

    if (supportedFeatures.realTimeMode) {
      if (supportedFeatures.triggerAvailableNow) {
        new PythonMicroBatchStreamWithTriggerAvailableNow(
          ds, shortName, outputSchema, options, runner) with PythonMicroBatchStreamWithRealTimeMode
      } else if (supportedFeatures.admissionControl) {
        new PythonMicroBatchStreamWithAdmissionControl(
          ds, shortName, outputSchema, options, runner) with PythonMicroBatchStreamWithRealTimeMode
      } else {
        new PythonMicroBatchStream(ds, shortName, outputSchema, options, runner)
          with PythonMicroBatchStreamWithRealTimeMode
      }
    } else if (supportedFeatures.triggerAvailableNow) {
      new PythonMicroBatchStreamWithTriggerAvailableNow(
        ds, shortName, outputSchema, options, runner)
    } else if (supportedFeatures.admissionControl) {
      new PythonMicroBatchStreamWithAdmissionControl(
        ds, shortName, outputSchema, options, runner)
    } else {
      new PythonMicroBatchStream(ds, shortName, outputSchema, options, runner)
    }
  }

  override def description: String = "(Python)"

  override def readSchema(): StructType = outputSchema

  override def supportedCustomMetrics(): Array[CustomMetric] =
    ds.source.createPythonMetrics()

  override def columnarSupportMode(): Scan.ColumnarSupportMode =
    Scan.ColumnarSupportMode.UNSUPPORTED

  override def getMetaData(): Map[String, String] = {
    Map(
      "PushedFilters" -> supportedFilters.mkString("[", ", ", "]"),
      "ReadSchema" -> outputSchema.simpleString
    ) ++ pushedLimit.map(limit => "PushedLimit" -> s"LIMIT $limit")
  }
}

class PythonBatch(
    ds: PythonDataSourceV2,
    shortName: String,
    outputSchema: StructType,
    options: CaseInsensitiveStringMap,
    // Read info already computed during pushdown, if any. When empty (no pushdown), it is
    // computed lazily below via the provider, which is safe because that path always produces
    // the full, pushdown-free read info.
    readInfo: Option[PythonDataSourceReadInfo] = None) extends Batch {
  private val jobArtifactUUID = JobArtifactSet.getCurrentJobArtifactState.map(_.uuid)
  private val sessionUUID = {
    SparkSession.getActiveSession.collect {
      case session if session.sessionState.conf.pythonWorkerLoggingEnabled =>
        session.sessionUUID
    }
  }

  private lazy val infoInPython: PythonDataSourceReadInfo = {
    readInfo.getOrElse(
      ds.getOrCreateReadInfo(shortName, options, outputSchema, isStreaming = false))
  }

  override def planInputPartitions(): Array[InputPartition] =
    infoInPython.partitions.zipWithIndex.map(p => PythonInputPartition(p._2, p._1)).toArray

  override def createReaderFactory(): PartitionReaderFactory = {
    val readerFunc = infoInPython.func
    new PythonPartitionReaderFactory(
      ds.source, readerFunc, outputSchema, jobArtifactUUID, sessionUUID)
  }
}
