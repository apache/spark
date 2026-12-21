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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.connector.catalog.TruncatableTable
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Physical plan node for table truncation.
 */
case class TruncateTableExec(
    override val output: Seq[Attribute],
    table: TruncatableTable,
    refreshCache: () => Unit,
    options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty())
  extends LeafV2CommandExec
  with SupportsCustomDriverMetrics {

  override lazy val customMetrics: Map[String, SQLMetric] =
    createCustomMetrics(table.supportedCustomMetrics())

  override protected def run(): Seq[InternalRow] = {
    try {
      if (table.truncateTable(options)) {
        refreshCache()
        // This exec also handles DELETE optimized as a truncate. After a successful truncate,
        // DELETE has a non-empty output and reports -1 because TruncatableTable does not provide
        // the affected row count, while an explicit TRUNCATE has no output rows.
        if (output.nonEmpty) Seq(InternalRow(-1L)) else Seq.empty
      } else {
        // TODO(SPARK-58239): A DELETE executed as a truncate returns no row here, even though its
        // output has num_affected_rows. Return the -1 row or fail the DELETE instead.
        Seq.empty
      }
    } finally {
      postDriverMetrics(table.reportDriverMetrics())
    }
  }
}
