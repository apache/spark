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

import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.catalog.TableCapability.{BATCH_READ, BATCH_WRITE, EXTERNAL_LOOKUP, MICRO_BATCH_READ, STREAMING_WRITE, TRUNCATE}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, WriteBuilder}
import org.apache.spark.sql.execution.datasources.v2.DeferredExternalLookupSupport
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap


/**
 * A table of a Python data source. Whether the data source serves lookups is found out by a Python
 * worker on the driver, so it is asked only when Spark plans an external lookup join over the
 * table; see [[DeferredExternalLookupSupport]].
 */
class PythonTable(
    ds: PythonDataSourceV2,
    shortName: String,
    outputSchema: StructType
  ) extends Table with SupportsRead with SupportsWrite with DeferredExternalLookupSupport {
  override def name(): String = shortName

  override def capabilities(): java.util.Set[TableCapability] = java.util.EnumSet.of(
    BATCH_READ, BATCH_WRITE, MICRO_BATCH_READ, STREAMING_WRITE, TRUNCATE)

  override def lookupJoinCapabilities(): java.util.Set[TableCapability] = {
    val lookupCapabilities = capabilities()
    if (supportsExternalLookup) {
      lookupCapabilities.add(EXTERNAL_LOOKUP)
      // A data source that serves lookups but no batch reads is lookup-only: Spark reads it by
      // lookups in a stream-static join with no hint.
      if (!ds.source.lookupSupport.supportsBatchRead) {
        lookupCapabilities.remove(BATCH_READ)
      }
    }
    lookupCapabilities
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    new PythonScanBuilder(ds, shortName, outputSchema, options)

  // Spark asks for it only after lookupJoinCapabilities() reported EXTERNAL_LOOKUP.
  override def newLookupScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    val lookupOnly = !ds.source.lookupSupport.supportsBatchRead
    new PythonScanBuilder(ds, shortName, outputSchema, options, lookupOnly, servesLookups = true)
  }

  override def schema(): StructType = outputSchema

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    new PythonWriteBuilder(ds, shortName, info)
  }

  // Whether the data source serves lookups. Only with the lookup support turned on, so that
  // Python data sources keep their capabilities while it is off. Python finds it out on the
  // class, without creating the data source, once per registration: one Python worker on the
  // driver, whose daemon starts once per driver or Spark Connect session. Only the planning of an
  // external lookup join asks, so a data source that no such join reads pays nothing.
  private def supportsExternalLookup: Boolean =
    SQLConf.get.pythonExternalLookupEnabled && ds.source.lookupSupport.supportsLookup
}
