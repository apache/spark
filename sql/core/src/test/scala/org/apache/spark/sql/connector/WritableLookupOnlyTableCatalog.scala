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

package org.apache.spark.sql.connector

import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.connector.catalog.{Identifier, SupportsCatalogOptions, SupportsRead, SupportsWrite, Table, TableCapability, TableCatalog, TableChange}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, WriteBuilder}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * A catalog whose only table, `ns.dim`, is [[WritableLookupOnlyTable]]. Register it under
 * [[WritableLookupOnlyTableCatalog.NAME]], the catalog that
 * [[LookupOnlyTableCatalogOptionsSource]] reads the table from.
 */
class WritableLookupOnlyTableCatalog extends TableCatalog {
  private var catalogName: String = _

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit =
    catalogName = name
  override def name(): String = catalogName
  override def listTables(namespace: Array[String]): Array[Identifier] =
    Array(WritableLookupOnlyTableCatalog.IDENTIFIER)
  override def loadTable(ident: Identifier): Table =
    if (ident == WritableLookupOnlyTableCatalog.IDENTIFIER) {
      WritableLookupOnlyTable
    } else {
      throw new NoSuchTableException(ident.namespace().mkString("."), ident.name())
    }
  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    throw new UnsupportedOperationException()
  override def dropTable(ident: Identifier): Boolean = throw new UnsupportedOperationException()
  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    throw new UnsupportedOperationException()
}

object WritableLookupOnlyTableCatalog {
  val NAME = "lookup_only_cat"
  val IDENTIFIER: Identifier = Identifier.of(Array("ns"), "dim")
}

/**
 * A table that only an external lookup join can read, as [[SimpleExternalLookupTable]], and that
 * a statement can write. Spark builds no write for it in the tests that use it: their statements
 * fail analysis.
 */
object WritableLookupOnlyTable extends Table with SupportsRead with SupportsWrite {
  override def name(): String = "WritableLookupOnlyTable"
  override def schema(): StructType = SimpleExternalLookupDataSource.outputSchema
  override def capabilities(): java.util.Set[TableCapability] =
    java.util.EnumSet.of(TableCapability.EXTERNAL_LOOKUP, TableCapability.BATCH_WRITE)
  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    SimpleExternalLookupTable.newScanBuilder(options)
  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
    throw new UnsupportedOperationException(s"No write of ${name()} is expected")
}

/**
 * A source that reads [[WritableLookupOnlyTable]] through its catalog. A DataFrame read of a
 * lookup-only table with it is an `ExternalLookupRelation` of a DSv2 relation that has the catalog
 * and the identifier of the table.
 */
class LookupOnlyTableCatalogOptionsSource extends SupportsCatalogOptions {
  override def inferSchema(options: CaseInsensitiveStringMap): StructType =
    SimpleExternalLookupDataSource.outputSchema
  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: java.util.Map[String, String]): Table = WritableLookupOnlyTable
  override def extractIdentifier(options: CaseInsensitiveStringMap): Identifier =
    WritableLookupOnlyTableCatalog.IDENTIFIER
  override def extractCatalog(options: CaseInsensitiveStringMap): String =
    WritableLookupOnlyTableCatalog.NAME
}
