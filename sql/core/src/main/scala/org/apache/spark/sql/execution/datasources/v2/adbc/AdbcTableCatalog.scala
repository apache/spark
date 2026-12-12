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

package org.apache.spark.sql.execution.datasources.v2.adbc

import java.util
import java.util.Locale

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Using

import org.apache.arrow.adbc.core.{AdbcConnection, AdbcException, AdbcStatusCode, BulkIngestMode}
import org.apache.arrow.vector.VectorSchemaRoot

import org.apache.spark.sql.catalyst.analysis.{NamespaceAlreadyExistsException, NonEmptyNamespaceException, NoSuchNamespaceException, TableAlreadyExistsException}
import org.apache.spark.sql.connector.catalog.{Identifier, NamespaceChange, SupportsNamespaces, Table, TableCatalog, TableChange, TableInfo}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.apache.spark.sql.util.{ArrowUtils, CaseInsensitiveStringMap}

/**
 * A catalog of the tables of a database, accessed with an ADBC driver. It's configured with the
 * same options as the ADBC data source, except `dbtable` and `query`:
 * {{{
 *   spark.sql.catalog.mydb=org.apache.spark.sql.execution.datasources.v2.adbc.AdbcTableCatalog
 *   spark.sql.catalog.mydb.driver=...
 *   spark.sql.catalog.mydb.uri=...
 * }}}
 *
 * A namespace is a database schema of the connection's current catalog, if the driver reports
 * one. A table without a namespace is in the connection's current schema. Tables are created with
 * the driver's bulk ingestion, which maps the Spark types to the database's.
 */
class AdbcTableCatalog extends TableCatalog with SupportsNamespaces {

  private var catalogName: String = _
  private var catalogOptions: Map[String, String] = _
  // The catalog's options, for a connection.
  private var options: AdbcOptions = _

  override def name(): String = catalogName

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    catalogName = name
    // The relation is given by each table.
    val relationOptions = Set(AdbcOptions.ADBC_TABLE_NAME, AdbcOptions.ADBC_SCHEMA_NAME,
      AdbcOptions.ADBC_QUERY_STRING).map(_.toLowerCase(Locale.ROOT))
    catalogOptions = options.asCaseSensitiveMap().asScala.toMap.filter { case (k, _) =>
      !relationOptions.contains(k.toLowerCase(Locale.ROOT))
    }
    // These name a column, which the tables of a catalog don't share: set them on a read.
    val partitionOptions = AdbcOptions.RANGE_PARTITION_OPTIONS.filter(options.containsKey)
    if (partitionOptions.nonEmpty) {
      throw QueryExecutionErrors.adbcPartitionOptionsInCatalogError(partitionOptions)
    }
    // Validated now, rather than when a table is first used.
    this.options = new AdbcOptions(catalogOptions + (AdbcOptions.ADBC_TABLE_NAME -> "t"))
  }

  /** The options of a table: the catalog's, with the table to read. */
  private def tableOptions(schema: String, table: String): AdbcOptions = new AdbcOptions(
    catalogOptions ++ dbSchemaOption(schema).map(AdbcOptions.ADBC_SCHEMA_NAME -> _) ++
      Map(AdbcOptions.ADBC_TABLE_NAME -> table))

  private def withConnection[T](f: AdbcConnection => T): T = AdbcUtils.withConnection(options)(f)

  // The quote string doesn't change, so look it up at most once.
  private lazy val identifierQuoteChar: String =
    options.requireQuoteChar(options.quoteChar(withConnection(AdbcUtils.getIdentifierQuoteChar)))

  /** Returns the table, or the schema if `table` is None, as it appears in SQL. */
  private def sqlName(schema: String, table: Option[String]): String =
    (dbSchemaOption(schema).toSeq ++ table)
      .map(AdbcUtils.quoteIdentifier(_, identifierQuoteChar)).mkString(".")

  // The catalog that the connection uses, which holds the namespaces. None if the driver
  // doesn't report it, and then the namespaces of all catalogs are used.
  private lazy val currentCatalog: Option[String] =
    withConnection(conn => optionalInfo(conn.getCurrentCatalog))

  // The database schema that the connection uses, which holds the tables without a namespace.
  private lazy val currentDbSchema: Option[String] =
    withConnection(conn => optionalInfo(conn.getCurrentDbSchema))

  /**
   * Returns `info`, or None if the driver doesn't report it: Java drivers then fail with
   * NOT_IMPLEMENTED, and native drivers through JNI with NOT_FOUND, as the ADBC C API specifies
   * for an option that isn't recognized.
   */
  private def optionalInfo(info: => String): Option[String] = {
    try {
      Option(info)
    } catch {
      case e: AdbcException if e.getStatus == AdbcStatusCode.NOT_IMPLEMENTED ||
          e.getStatus == AdbcStatusCode.NOT_FOUND => None
    }
  }

  override def defaultNamespace(): Array[String] =
    currentDbSchema.filter(_.nonEmpty).map(Array(_)).getOrElse(Array.empty[String])

  // Whether the database has no schemas: the driver reports no schema with a name, but may
  // report tables without one, or nothing at all before there are tables.
  private lazy val withoutSchemas: Boolean =
    schemas().forall(_ == AdbcCatalogObjects.NO_SCHEMA)

  /**
   * Returns the database schema of a namespace: its single part, or if it's empty, the current
   * schema, or else [[AdbcCatalogObjects.NO_SCHEMA]] for a database without schemas. None if it
   * has more parts or an empty one, or is empty and neither applies.
   */
  private def dbSchemaOf(namespace: Array[String]): Option[String] = namespace match {
    case Array() => currentDbSchema.orElse(
      Some(AdbcCatalogObjects.NO_SCHEMA).filter(_ => withoutSchemas))
    case Array(schema) if schema != AdbcCatalogObjects.NO_SCHEMA => Some(schema)
    case _ => None
  }

  /** The schema to qualify a table with, or None for a table of a database without schemas. */
  private def dbSchemaOption(schema: String): Option[String] =
    Some(schema).filter(_ != AdbcCatalogObjects.NO_SCHEMA)

  private def dbSchema(namespace: Array[String]): String = dbSchemaOf(namespace).getOrElse {
    throw QueryCompilationErrors.requiresSinglePartNamespaceError(namespace.toSeq)
  }

  private def schemas(): Seq[String] =
    withConnection(AdbcCatalogObjects.schemas(_, currentCatalog))

  private def tables(schema: String, table: Option[String]): Seq[String] =
    withConnection(AdbcCatalogObjects.tables(_, currentCatalog, schema, table))

  // ------------------------------------------------------------
  // Tables
  // ------------------------------------------------------------

  override def listTables(namespace: Array[String]): Array[Identifier] = {
    val schema = dbSchema(namespace)
    // A database without schemas may report none before there are tables.
    if (schema != AdbcCatalogObjects.NO_SCHEMA && !schemas().contains(schema)) {
      throw new NoSuchNamespaceException(namespace)
    }
    tables(schema, None).map(t => Identifier.of(namespace, t)).toArray
  }

  override def tableExists(ident: Identifier): Boolean =
    dbSchemaOf(ident.namespace()).exists(tables(_, Some(ident.name())).nonEmpty)

  override def loadTable(ident: Identifier): Table = {
    if (!tableExists(ident)) {
      throw QueryCompilationErrors.noSuchTableError(name(), ident)
    }
    val options = tableOptions(dbSchema(ident.namespace()), ident.name())
    AdbcTable(AdbcUtils.getSchema(options), options, inCatalog = true)
  }

  override def createTable(ident: Identifier, tableInfo: TableInfo): Table = {
    if (tableInfo.partitions().nonEmpty) {
      throw QueryCompilationErrors.catalogOperationNotSupported(this, "partitioned tables")
    }
    checkProperties(tableInfo.properties(), "table")
    // Bulk ingestion creates the table from the Arrow schema, which can't carry comments.
    if (hasComment(tableInfo.schema())) {
      throw QueryCompilationErrors.catalogOperationNotSupported(this, "column comments")
    }
    val schema = dbSchema(ident.namespace())
    if (tableExists(ident)) {
      throw new TableAlreadyExistsException(ident)
    }
    val target =
      AdbcWriteTarget(ident.name(), dbSchemaOption(schema), sqlName(schema, Some(ident.name())))
    val arrowSchema = ArrowUtils.toArrowSchema(tableInfo.schema(), SQLConf.get.sessionLocalTimeZone,
      errorOnDuplicatedFieldNames = true, largeVarTypes = false)
    withConnection { conn =>
      // Ingesting no rows in create mode creates the table, with the driver's type mapping.
      Using.resource(VectorSchemaRoot.create(arrowSchema, ArrowUtils.rootAllocator)) { root =>
        Using.resource(target.bulkIngest(conn, BulkIngestMode.CREATE)) { stmt =>
          stmt.bind(root)
          stmt.executeUpdate()
        }
      }
    }
    loadTable(ident)
  }

  private def hasComment(dataType: DataType): Boolean = dataType match {
    case s: StructType => s.fields.exists(f => f.getComment().isDefined || hasComment(f.dataType))
    case a: ArrayType => hasComment(a.elementType)
    case m: MapType => hasComment(m.keyType) || hasComment(m.valueType)
    case _ => false
  }

  /**
   * Fails for properties that can't be set, such as a comment. The owner is ignored, and so is
   * the provider if it's this data source, as with `USING adbc`: the table is the database's.
   */
  private def checkProperties(properties: util.Map[String, String], kind: String): Unit = {
    properties.asScala.filter {
      case (TableCatalog.PROP_OWNER, _) => false
      case (TableCatalog.PROP_PROVIDER, provider) =>
        !provider.equalsIgnoreCase(AdbcDataSource.SHORT_NAME) &&
          provider != classOf[AdbcDataSource].getName
      case _ => true
    }.keys.toSeq.sorted.headOption.foreach { key =>
      throw QueryCompilationErrors.catalogOperationNotSupported(this, s"$kind property $key")
    }
  }

  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    throw QueryCompilationErrors.unsupportedTableOperationError(this, ident, "ALTER TABLE")

  override def dropTable(ident: Identifier): Boolean = {
    if (tableExists(ident)) {
      execute(s"DROP TABLE ${sqlName(dbSchema(ident.namespace()), Some(ident.name()))}")
      true
    } else {
      false
    }
  }

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    throw QueryCompilationErrors.unsupportedTableOperationError(this, oldIdent, "RENAME TABLE")

  // ------------------------------------------------------------
  // Namespaces
  // ------------------------------------------------------------

  // The tables of a database without schemas have the empty namespace, as Spark has no other.
  override def listNamespaces(): Array[Array[String]] =
    schemas().filter(_ != AdbcCatalogObjects.NO_SCHEMA).map(Array(_)).toArray

  override def listNamespaces(namespace: Array[String]): Array[Array[String]] = {
    if (namespace.isEmpty) {
      listNamespaces()
    } else if (namespaceExists(namespace)) {
      Array.empty
    } else {
      throw new NoSuchNamespaceException(namespace)
    }
  }

  override def namespaceExists(namespace: Array[String]): Boolean = namespace match {
    case Array(schema) if schema != AdbcCatalogObjects.NO_SCHEMA => schemas().contains(schema)
    case _ => false
  }

  override def loadNamespaceMetadata(namespace: Array[String]): util.Map[String, String] = {
    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException(namespace)
    }
    util.Collections.emptyMap()
  }

  override def createNamespace(
      namespace: Array[String],
      metadata: util.Map[String, String]): Unit = {
    // Not the empty namespace, which is the current schema or none.
    val schema = namespace match {
      case Array(s) if s != AdbcCatalogObjects.NO_SCHEMA => s
      case _ => throw QueryCompilationErrors.requiresSinglePartNamespaceError(namespace.toSeq)
    }
    checkProperties(metadata, "namespace")
    if (namespaceExists(namespace)) {
      throw new NamespaceAlreadyExistsException(namespace)
    }
    execute(s"CREATE SCHEMA ${sqlName(schema, None)}")
  }

  override def alterNamespace(namespace: Array[String], changes: NamespaceChange*): Unit =
    throw QueryCompilationErrors.catalogOperationNotSupported(this, "ALTER NAMESPACE")

  override def dropNamespace(namespace: Array[String], cascade: Boolean): Boolean = {
    if (!namespaceExists(namespace)) {
      false
    } else if (cascade) {
      throw QueryCompilationErrors.catalogOperationNotSupported(this, "DROP NAMESPACE CASCADE")
    } else if (tables(namespace.head, None).nonEmpty) {
      throw new NonEmptyNamespaceException(namespace)
    } else {
      execute(s"DROP SCHEMA ${sqlName(namespace.head, None)}")
      true
    }
  }

  private def execute(sql: String): Unit = withConnection { conn =>
    Using.resource(conn.createStatement()) { stmt =>
      stmt.setSqlQuery(sql)
      stmt.executeUpdate()
    }
  }
}

/** Reads the database objects that a driver reports with `getObjects`. */
private[adbc] object AdbcCatalogObjects {

  // The schema of the tables of a database without schemas, which the driver reports as null or
  // as the empty string.
  val NO_SCHEMA = ""

  /** Returns the names of the database schemas of a catalog, or of all catalogs if None. */
  def schemas(conn: AdbcConnection, catalog: Option[String]): Seq[String] =
    objects(conn, AdbcConnection.GetObjectsDepth.DB_SCHEMAS, catalog, None, None)
      .map(_._1).distinct

  /** Returns the names of the tables in a schema, or only `table` if it exists. */
  def tables(
      conn: AdbcConnection,
      catalog: Option[String],
      schema: String,
      table: Option[String]): Seq[String] =
    objects(conn, AdbcConnection.GetObjectsDepth.TABLES, catalog, Some(schema), table)
      .flatMap(_._2).distinct

  /**
   * Returns each schema with its tables. The names given are patterns, where `_` and `%` match
   * any characters, so the result is filtered to the exact names.
   */
  private def objects(
      conn: AdbcConnection,
      depth: AdbcConnection.GetObjectsDepth,
      catalog: Option[String],
      schema: Option[String],
      table: Option[String]): Seq[(String, Seq[String])] = {
    val result = mutable.ArrayBuffer[(String, Seq[String])]()
    // Without schemas, the driver may not match the empty string, so all schemas are listed.
    val schemaPattern = schema.filter(_ != NO_SCHEMA).orNull
    // Likewise, a catalog without a name may be reported as null or as the empty string.
    val catalogPattern = catalog.filter(_.nonEmpty).orNull
    val reader = conn.getObjects(depth, catalogPattern, schemaPattern, table.orNull, null, null)
    Using.resource(reader) { reader =>
      while (reader.loadNextBatch()) {
        val root = reader.getVectorSchemaRoot
        val catalogs = root.getVector("catalog_name")
        val schemas = root.getVector("catalog_db_schemas")
        val rows = (0 until root.getRowCount).filter { i =>
          catalog.forall(_ == Option(catalogs.getObject(i)).map(_.toString).getOrElse(""))
        }
        rows.foreach { i =>
          Option(schemas.getObject(i)).foreach { value =>
            value.asInstanceOf[util.List[util.Map[String, AnyRef]]].asScala.foreach { s =>
              val schemaName =
                Option(s.get("db_schema_name")).map(_.toString).getOrElse(NO_SCHEMA)
              val tableNames = Option(s.get("db_schema_tables")).toSeq.flatMap { tables =>
                tables.asInstanceOf[util.List[util.Map[String, AnyRef]]].asScala
                  .map(_.get("table_name").toString)
              }
              result += schemaName -> tableNames.filter(n => table.forall(_ == n)).toSeq
            }
          }
        }
      }
    }
    result.filter { case (s, _) => schema.forall(_ == s) }.toSeq
  }
}
