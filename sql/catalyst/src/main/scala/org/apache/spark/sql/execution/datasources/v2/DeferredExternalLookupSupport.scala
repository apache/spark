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

import org.apache.spark.sql.connector.catalog.{SupportsRead, TableCapability}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * A table that finds out whether it serves external lookups only when Spark plans a stream-static
 * join over it, because finding out is costly. Its `capabilities()` answer as if it served no
 * lookups, so that a read, a write and every other check of its capabilities pay nothing for it.
 * The planning of external lookup joins asks [[lookupJoinCapabilities]] instead, through
 * [[ExternalLookupRelations]], and only for the static side of a stream-static join or the lookup
 * side of a join with the `EXTERNAL_LOOKUP` hint.
 *
 * Spark loads such a table as an ordinary relation, so a batch read of one that serves only
 * lookups fails in the table's own batch scan, not in Spark's capability check.
 */
private[sql] trait DeferredExternalLookupSupport extends SupportsRead {
  /**
   * The capabilities of the table for the planning of an external lookup join: those of
   * `capabilities()`, with `EXTERNAL_LOOKUP` when the table serves lookups, and without
   * `BATCH_READ` when it serves only lookups.
   */
  def lookupJoinCapabilities(): java.util.Set[TableCapability]

  /**
   * The scan builder of the lookup side of an external lookup join. Spark pushes filters into it
   * before it tells the builder that the scan is a lookup, so the builder must know already.
   */
  def newLookupScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder
}
