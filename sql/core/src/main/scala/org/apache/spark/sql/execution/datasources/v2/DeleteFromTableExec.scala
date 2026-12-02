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
import org.apache.spark.sql.catalyst.transactions.TransactionUtils
import org.apache.spark.sql.connector.catalog.SupportsDeleteV2
import org.apache.spark.sql.connector.catalog.transactions.Transaction
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.util.CaseInsensitiveStringMap

case class DeleteFromTableExec(
    override val output: Seq[Attribute],
    table: SupportsDeleteV2,
    condition: Array[Predicate],
    refreshCache: () => Unit,
    options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty(),
    transaction: Option[Transaction] = None)
  extends LeafV2CommandExec
  with TransactionalExec
  with SupportsCustomDriverMetrics {

  override lazy val customMetrics: Map[String, SQLMetric] =
    createCustomMetrics(table.supportedCustomMetrics())

  override def withTransaction(txn: Option[Transaction]): DeleteFromTableExec =
    copy(transaction = txn)

  override protected def run(): Seq[InternalRow] = {
    try {
      table.deleteWhere(condition, options)
    } finally {
      postDriverMetrics(table.reportDriverMetrics())
    }
    transaction.foreach(TransactionUtils.commit)
    refreshCache()
    // SupportsDeleteV2 does not report the affected row count, so return -1 for an unknown count.
    // TODO(SPARK-58239): Use a connector-reported deleted row count when one is available.
    Seq(InternalRow(-1L))
  }
}
