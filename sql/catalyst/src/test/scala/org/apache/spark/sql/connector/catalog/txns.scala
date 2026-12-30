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

package org.apache.spark.sql.connector.catalog

import java.util
import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.connector.catalog.transactions.Transaction
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, RowLevelOperationBuilder, RowLevelOperationInfo, WriteBuilder}
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.util.CaseInsensitiveStringMap

sealed trait TransactionState
case object Active extends TransactionState
case object Committed extends TransactionState
case object Aborted extends TransactionState

class Txn(override val catalog: TxnTableCatalog) extends Transaction {

  private[this] var state: TransactionState = Active
  private[this] var closed: Boolean = false

  // Records every batch of scans the connector accepted via registerScans. Tests assert on this
  // to confirm cache substitution went through the txn path.
  val registeredScans: ArrayBuffer[Seq[Scan]] = ArrayBuffer.empty

  // Test-only switch. When true, `registerScans` unconditionally returns false, simulating
  // a connector that rejects all cache reuse. Used to verify Spark's cache-bypass behavior.
  var rejectRegisteredScansAttempt: Boolean = false

  def currentState: TransactionState = state

  def isClosed: Boolean = closed

  // Accept the batch only if every scan can be routed to a TxnTable this catalog is tracking;
  // otherwise refuse. Staleness is handled upstream: `loadTable` returns a snapshot pinned at
  // load, and version-aware `Table.equals` rejects cache matches whose underlying table has
  // moved on.
  override def registerScans(scans: Array[Scan]): Boolean = {
    if (rejectRegisteredScansAttempt) return false

    val routed = scans.toSeq.map {
      case s: InMemoryBaseTable#InMemoryBatchScan =>
        catalog.txnTables.values.find(_.delegate == s.table).map(_ -> s)
      case _ => None
    }
    if (routed.exists(_.isEmpty)) return false

    registeredScans += scans.toSeq
    routed.flatten.foreach { case (txnTable, s) =>
      txnTable.scanEvents += s.pushedFilters
    }
    true
  }

  override def commit(): Unit = {
    if (closed) throw new IllegalStateException("Can't commit, already closed")
    if (state == Aborted) throw new IllegalStateException("Can't commit, already aborted")
    catalog.commit()
    this.state = Committed
  }

  // This is idempotent since nested QEs can cause multiple aborts.
  override def abort(): Unit = {
    if (state == Committed || state == Aborted) return
    this.state = Aborted
  }

  // This is idempotent since nested QEs can cause multiple aborts.
  override def close(): Unit = {
    if (!closed) {
      catalog.clearActiveTransaction()
      this.closed = true
    }
  }
}

// A special table used in row-level operation transactions. It inherits data
// from the base table upon construction and propagates staged transaction state
// back after an explicit commit.
// Note, the in-memory data store does not handle concurrency at the moment. The assumes that the
// underlying delegate table cannot change from concurrent transactions. Data sources need to
// implement isolation semantics and make sure they are enforced.
class TxnTable(
    val delegate: InMemoryRowLevelOperationTable,
    txnColumns: Array[Column],
    catalog: TxnTableCatalog)
  extends InMemoryRowLevelOperationTable(
    delegate.name,
    txnColumns,
    delegate.partitioning,
    delegate.properties,
    delegate.constraints,
    tableId = delegate.id,
    schemaAlignmentConfig = delegate.schemaAlignmentConfig) {

  // Expose the same id as the delegate so that identity checks during transaction re-resolution
  // don't false-positive on the TxnTable wrapper having a different UUID.
  override val id: String = delegate.id

  // The starting version should be the delegate version.
  setVersion(delegate.version())

  // The schema at construction. `commit()` re-keys the data with it.
  private val initialSchema = schema()

  alterTableWithData(delegate.data, initialSchema)

  // A tracker of filters used in each scan.
  val scanEvents = new ArrayBuffer[Array[Filter]]()

  // Record scan events. This is invoked when building a scan for the particular table.
  override protected def recordScanEvent(filters: Array[Filter]): Unit = {
    scanEvents += filters
  }

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    catalog.writeTarget = this
    lastWriteInfo = info
    super.newWriteBuilder(info)
  }

  override def newRowLevelOperationBuilder(
      info: RowLevelOperationInfo): RowLevelOperationBuilder = {
    catalog.writeTarget = this
    super.newRowLevelOperationBuilder(info)
  }

  override def deleteWhere(filters: Array[Filter]): Unit = {
    catalog.writeTarget = this
    super.deleteWhere(filters)
  }

  // Propagates staged data and metadata changes to the delegate table.
  def commit(): Unit = {
    delegate.dataMap.clear()
    delegate.updateColumns(columns()) // Evolve schema if needed.
    delegate.alterTableWithData(data, initialSchema)
    delegate.replacedPartitions = replacedPartitions
    delegate.lastWriteInfo = lastWriteInfo
    delegate.lastWriteLog = lastWriteLog
    delegate.lastUpdatedColumns = lastUpdatedColumns
    delegate.commits ++= commits
    delegate.increaseVersion()
  }
}

// A special table catalog used in row-level operation transactions. The lifecycle of this catalog
// is tied to the transaction. A new catalog instance is created at the beginning of a transaction
// and discarded at the end. The catalog is responsible for pinning all tables involved in the
// transaction. Table changes are initially staged in memory and propagated only after an explicit
// commit.
class TxnTableCatalog(delegate: InMemoryRowLevelOperationTableCatalog) extends TableCatalog {

  private val tables: util.Map[Identifier, TxnTable] = new ConcurrentHashMap[Identifier, TxnTable]()
  val loadTableCalls: ArrayBuffer[(TableContext, CaseInsensitiveStringMap)] = ArrayBuffer.empty

  var writeTarget: TxnTable = _

  override def name: String = delegate.name

  override def capabilities: java.util.Set[TableCatalogCapability] = delegate.capabilities

  override def tableStateOptionKeys(): util.Set[String] = delegate.tableStateOptionKeys()

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {}

  override def listTables(namespace: Array[String]): Array[Identifier] = {
    throw new UnsupportedOperationException()
  }

  // This is where the table pinning logic should occur. In this implementation, a tables is loaded
  // (pinned) the first time is accessed. All subsequent accesses should return the same pinned
  // table.
  override def loadTable(ident: Identifier): Table = {
    tables.computeIfAbsent(ident, _ => {
      // Wrap the live underlying instance (not a snapshot copy from loadTable) so commits
      // propagate back to the catalog's authoritative state.
      val table = delegate.liveTable(ident).asInstanceOf[InMemoryRowLevelOperationTable]
      new TxnTable(table, table.columns(), this)
    })
  }

  override def loadTable(
      ident: Identifier,
      context: TableContext,
      options: CaseInsensitiveStringMap): Table = {
    loadTableCalls += ((context, options))
    super.loadTable(ident, context, options)
  }

  override def loadTable(ident: Identifier, version: String): Table = {
    delegate.loadTable(ident, version)
  }

  override def loadTable(ident: Identifier, timestamp: Long): Table = {
    delegate.loadTable(ident, timestamp)
  }

  override def alterTable(ident: Identifier, changes: TableChange*): Table = {
    // AlterTable may be called by ResolveSchemaEvolution when schema evolution is enabled. Thus,
    // it needs to be transactional. The schema changes are only propagated to the delegate at
    // commit time.
    //
    // We delegate schema computation to the underlying catalog so that catalogs with special
    // handling (e.g. PartialSchemaEvolutionCatalog) have the same behaviour inside a
    // transaction.
    val txnTable = tables.get(ident)
    val schema = delegate.computeAlterTableSchema(txnTable.schema, changes.toSeq)

    if (schema.fields.isEmpty) {
      throw new IllegalArgumentException(s"Cannot drop all fields")
    }

    val newTxnTable = new TxnTable(
      txnTable.delegate,
      InMemoryTableCatalog.alteredColumns(txnTable.columns(), schema, changes),
      this)
    newTxnTable.scanEvents ++= txnTable.scanEvents
    tables.put(ident, newTxnTable)
    newTxnTable
  }

  // TODO: Currently not transactional. Should be revised when Atomic CTAS/RTAS is implemented.
  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    delegate.createTable(ident, tableInfo)
    loadTable(ident)
  }

  // TODO: Currently not transactional. Should be revised when Atomic CTAS/RTAS is implemented.
  override def dropTable(ident: Identifier): Boolean = {
    tables.remove(ident)
    delegate.dropTable(ident)
  }

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit = {
    throw new UnsupportedOperationException()
  }

  // Returns all tables that participated in this transaction, keyed by identifier.
  def txnTables: scala.collection.Map[Identifier, TxnTable] = tables.asScala

  // Commit the write target table, propagating staged changes to the delegate.
  def commit(): Unit = {
    if (writeTarget != null) writeTarget.commit()
  }

  // Clear transaction context.
  def clearActiveTransaction(): Unit = {
    val txn = delegate.transaction
    delegate.lastTransaction = txn
    delegate.observedTransactions += txn
    delegate.transaction = null
  }

  override def equals(obj: Any): Boolean = {
    obj match {
      case that: CatalogPlugin => this.name == that.name
      case _ => false
    }
  }

  override def hashCode(): Int = name.hashCode()
}

/**
 * An InMemoryRowLevelOperationTableCatalog that utilizes tables backed by a shared map. This
 * simulates the behavior of real catalogs (Delta, Iceberg, etc.) where multiple instances
 * of the catalog share the same underlying persistent storage, thus, they see the same tables.
 *
 * This is needed for testing execution that spans multiple Spark sessions. In particular,
 * streaming queries execute micro-batches in cloned Spark sessions. Without this, the cloned
 * spark session catalog will not see any tables created in the original session.
 *
 * Tests that use this catalog must call
 * [[SharedTablesInMemoryRowLevelOperationTableCatalog.reset()]] in `afterEach` to clear the
 * shared state between test cases.
 */
class SharedTablesInMemoryRowLevelOperationTableCatalog
    extends InMemoryRowLevelOperationTableCatalog {
  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    super.initialize(name, options)
    tables = SharedTablesInMemoryRowLevelOperationTableCatalog.sharedTables
  }

  // Return the live table instance (not a snapshot copy) so that an in-place TRUNCATE --
  // which resolves its target via the read-path loadTable -- mutates the shared catalog
  // state instead of a discarded copy. (DROP bypasses loadTable, so it is unaffected.)
  override def loadTable(ident: Identifier): Table = liveTable(ident)
}

/**
 * An InMemoryRowLevelOperationTableCatalog that compares equal to any catalog with the same
 * name, matching [[TxnTableCatalog#equals]]. With the default reference equality, a relation
 * cached against this catalog never matches the transaction catalog, so tests cannot reach the
 * shared relation cache lookup from inside a transaction. Name-based equality in both
 * directions models connectors whose transaction catalog is interchangeable with the session
 * catalog for relation matching.
 */
class NameEqualityInMemoryRowLevelOperationTableCatalog
    extends InMemoryRowLevelOperationTableCatalog {
  override def equals(obj: Any): Boolean = {
    obj match {
      case that: CatalogPlugin => this.name == that.name
      case _ => false
    }
  }

  override def hashCode(): Int = java.util.Objects.hashCode(name)
}

object SharedTablesInMemoryRowLevelOperationTableCatalog {
  private[catalog] val sharedTables: ConcurrentHashMap[Identifier, Table] =
    new ConcurrentHashMap[Identifier, Table]()

  def reset(): Unit = sharedTables.clear()
}
