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
import java.util.{Collections, Locale}

import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkException, SparkIllegalArgumentException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.CurrentUserContext
import org.apache.spark.sql.catalyst.analysis.{AsOfTimestamp, AsOfVersion, NamedRelation, NoSuchDatabaseException, NoSuchFunctionException, NoSuchTableException, RelationCache, TimeTravelSpec}
import org.apache.spark.sql.catalyst.catalog.ClusterBySpec
import org.apache.spark.sql.catalyst.expressions.{Cast, Expression, Literal, V2ExpressionUtils}
import org.apache.spark.sql.catalyst.plans.logical.{SerdeInfo, TableSpec}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, GeneratedColumn, IdentityColumn, ObjectTypeEncoding}
import org.apache.spark.sql.catalyst.util.FieldMetadataUtils.FIELD_ID_METADATA_KEY
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns._
import org.apache.spark.sql.connector.catalog.TableChange._
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.connector.expressions.{ClusterByTransform, LiteralValue, Transform}
import org.apache.spark.sql.errors.DataTypeErrors.toSQLId
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.ColumnImpl
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, Metadata, MetadataBuilder, SqlObjectType, StructField, StructLike, StructType}
import org.apache.spark.sql.util.{CaseInsensitiveStringMap, SchemaUtils}
import org.apache.spark.util.ArrayImplicits._

private[sql] object CatalogV2Util {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  /**
   * The list of reserved table properties, which can not be removed or changed directly by
   * the syntax:
   * {{
   *   ALTER TABLE ... SET TBLPROPERTIES ...
   * }}
   *
   * They need specific syntax to modify
   */
  val TABLE_RESERVED_PROPERTIES =
    Seq(TableCatalog.PROP_COMMENT,
      TableCatalog.PROP_COLLATION,
      TableCatalog.PROP_LOCATION,
      TableCatalog.PROP_PROVIDER,
      TableCatalog.PROP_OWNER,
      TableCatalog.PROP_EXTERNAL,
      TableCatalog.PROP_IS_MANAGED_LOCATION,
      TableCatalog.PROP_TABLE_TYPE)

  /**
   * The list of reserved namespace properties, which can not be removed or changed directly by
   * the syntax:
   * {{
   *   ALTER NAMESPACE ... SET PROPERTIES ...
   * }}
   *
   * They need specific syntax to modify
   */
  val NAMESPACE_RESERVED_PROPERTIES =
    Seq(SupportsNamespaces.PROP_COMMENT,
      SupportsNamespaces.PROP_COLLATION,
      SupportsNamespaces.PROP_LOCATION,
      SupportsNamespaces.PROP_OWNER)

  private val COMMON_COL_METADATA_KEYS = Seq("comment", FIELD_ID_METADATA_KEY)

  private val DEFAULT_COL_METADATA_KEYS = Seq(
    CURRENT_DEFAULT_COLUMN_METADATA_KEY,
    EXISTS_DEFAULT_COLUMN_METADATA_KEY)

  private val GENERATED_COL_METADATA_KEYS = Seq(
    GeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY)

  private val IDENTITY_COL_METADATA_KEYS = Seq(
    IdentityColumn.IDENTITY_INFO_START,
    IdentityColumn.IDENTITY_INFO_STEP,
    IdentityColumn.IDENTITY_INFO_ALLOW_EXPLICIT_INSERT)

  /**
   * Apply properties changes to a map and return the result.
   */
  def applyNamespaceChanges(
      properties: Map[String, String],
      changes: Seq[NamespaceChange]): Map[String, String] = {
    applyNamespaceChanges(properties.asJava, changes).asScala.toMap
  }

  /**
   * Apply properties changes to a Java map and return the result.
   */
  def applyNamespaceChanges(
      properties: util.Map[String, String],
      changes: Seq[NamespaceChange]): util.Map[String, String] = {
    val newProperties = new util.HashMap[String, String](properties)

    changes.foreach {
      case set: NamespaceChange.SetProperty =>
        newProperties.put(set.property, set.value)

      case unset: NamespaceChange.RemoveProperty =>
        newProperties.remove(unset.property)

      case _ =>
      // ignore non-property changes
    }

    Collections.unmodifiableMap(newProperties)
  }

  /**
   * Apply properties changes to a map and return the result.
   */
  def applyPropertiesChanges(
      properties: Map[String, String],
      changes: Seq[TableChange]): Map[String, String] = {
    applyPropertiesChanges(properties.asJava, changes).asScala.toMap
  }

  /**
   * Apply properties changes to a Java map and return the result.
   */
  def applyPropertiesChanges(
      properties: util.Map[String, String],
      changes: Seq[TableChange]): util.Map[String, String] = {
    val newProperties = new util.HashMap[String, String](properties)

    changes.foreach {
      case set: SetProperty =>
        newProperties.put(set.property, set.value)

      case unset: RemoveProperty =>
        newProperties.remove(unset.property)

      case _ =>
      // ignore non-property changes
    }

    Collections.unmodifiableMap(newProperties)
  }

  /**
   * Apply ClusterBy changes to a map and return the result.
   */
  def applyClusterByChanges(
      properties: Map[String, String],
      schema: StructType,
      changes: Seq[TableChange]): Map[String, String] = {
    applyClusterByChanges(properties.asJava, schema, changes).asScala.toMap
  }

  /**
   * Apply ClusterBy changes to a Java map and return the result.
   */
  def applyClusterByChanges(
      properties: util.Map[String, String],
      schema: StructType,
      changes: Seq[TableChange]): util.Map[String, String] = {
    val newProperties = new util.HashMap[String, String](properties)

    changes.foreach {
      case clusterBy: ClusterBy =>
        val clusterByProp =
          ClusterBySpec.toProperty(
            schema,
            ClusterBySpec(clusterBy.clusteringColumns.toIndexedSeq),
            conf.resolver)
        newProperties.put(clusterByProp._1, clusterByProp._2)

      case _ =>
      // ignore non-property changes
    }

    Collections.unmodifiableMap(newProperties)
  }

  /**
   * Apply ClusterBy changes to the partitioning transforms and return the result.
   */
  def applyClusterByChanges(
     partitioning: Array[Transform],
     schema: StructType,
     changes: Seq[TableChange]): Array[Transform] = {

    var newPartitioning = partitioning
    // If there is a clusterBy change (only the first one), we overwrite the existing
    // clustering columns.
    val clusterByOpt = changes.collectFirst { case c: ClusterBy => c }
    clusterByOpt.foreach { clusterBy =>
      newPartitioning = partitioning.map {
        case _: ClusterByTransform => ClusterBySpec.extractClusterByTransform(
          schema, ClusterBySpec(clusterBy.clusteringColumns.toIndexedSeq), conf.resolver)
        case other => other
      }
    }

    newPartitioning
  }

  /**
   * Apply schema changes to a schema and return the result.
   */
  def applySchemaChanges(
      schema: StructType,
      changes: Seq[TableChange],
      tableProvider: Option[String],
      statementType: String): StructType = {
    changes.foldLeft(schema) { (schema, change) =>
      change match {
        case add: AddColumn =>
          add.fieldNames match {
            case Array(name) =>
              val field = StructField(name, add.dataType, nullable = add.isNullable)
              val fieldWithDefault: StructField = encodeDefaultValue(add.defaultValue(), field)
              val fieldWithComment: StructField =
                Option(add.comment).map(fieldWithDefault.withComment).getOrElse(fieldWithDefault)
              addField(schema, fieldWithComment, add.position(), tableProvider, statementType, true)
            case names =>
              replace(schema, names.init.toImmutableArraySeq, parent => parent.dataType match {
                case parentType @ StructLike(_) =>
                  val field = StructField(names.last, add.dataType, nullable = add.isNullable)
                  val fieldWithDefault: StructField = encodeDefaultValue(add.defaultValue(), field)
                  val fieldWithComment: StructField =
                    Option(add.comment).map(fieldWithDefault.withComment)
                      .getOrElse(fieldWithDefault)
                  Some(parent.copy(dataType = updateFields(parentType)(
                    addField(_, fieldWithComment, add.position(), tableProvider,
                      statementType, true))))
                case _ =>
                  throw new SparkIllegalArgumentException(
                    errorClass = "_LEGACY_ERROR_TEMP_3229",
                    messageParameters = Map("name" -> names.init.last))
              })
          }

        case rename: RenameColumn =>
          replace(schema, rename.fieldNames.toImmutableArraySeq, field =>
            Some(StructField(rename.newName, field.dataType, field.nullable, field.metadata)))

        case update: UpdateColumnType =>
          replace(schema, update.fieldNames.toImmutableArraySeq, field => {
            Some(field.copy(dataType = update.newDataType))
          })

        case update: UpdateColumnNullability =>
          replace(schema, update.fieldNames.toImmutableArraySeq, field => {
            Some(field.copy(nullable = update.nullable))
          })

        case update: UpdateColumnComment =>
          replace(schema, update.fieldNames.toImmutableArraySeq, field =>
            if (update.newComment != null) {
              Some(field.withComment(update.newComment))
            } else {
              Some(field.clearComment())
            })

        case update: UpdateColumnPosition =>
          def updateFieldPos(struct: StructType, name: String): StructType = {
            val oldField = struct.fields.find(_.name == name).getOrElse {
              throw new SparkIllegalArgumentException(
                errorClass = "_LEGACY_ERROR_TEMP_3230",
                messageParameters = Map("name" -> name))
            }
            val withFieldRemoved = StructType(struct.fields.filter(_ != oldField))
            addField(withFieldRemoved, oldField, update.position(), tableProvider, statementType,
              false)
          }

          update.fieldNames() match {
            case Array(name) =>
              updateFieldPos(schema, name)
            case names =>
              replace(schema, names.init.toImmutableArraySeq, parent => parent.dataType match {
                case parentType @ StructLike(_) =>
                  Some(parent.copy(dataType =
                    updateFields(parentType)(updateFieldPos(_, names.last))))
                case _ =>
                  throw new SparkIllegalArgumentException(
                    errorClass = "_LEGACY_ERROR_TEMP_3229",
                    messageParameters = Map("name" -> names.init.last))
              })
          }

        case update: UpdateColumnDefaultValue =>
          replace(schema, update.fieldNames.toImmutableArraySeq, field => {
            val newDefault = update.newCurrentDefault()
            if (newDefault != null) {
              Some(field.withCurrentDefaultValue(newDefault.getSql))
            } else {
              Some(field.clearCurrentDefaultValue())
            }
          })

        case delete: DeleteColumn =>
          replace(schema, delete.fieldNames.toImmutableArraySeq, _ => None, delete.ifExists)

        case _ =>
          // ignore non-schema changes
          schema
      }
    }
  }

  /**
   * Extracts and validates table constraints from a sequence of table changes.
   */
  def collectConstraintChanges(
      table: Table,
      changes: Seq[TableChange]): Array[Constraint] = {
    val constraints = table.constraints()

    def findExistingConstraint(name: String): Option[Constraint] = {
      constraints.find(_.name.toLowerCase(Locale.ROOT) == name.toLowerCase(Locale.ROOT))
    }

    changes.foldLeft(constraints) { (constraints, change) =>
      change match {
        case add: AddConstraint =>
          val newConstraint = add.constraint
          val existingConstraint = findExistingConstraint(newConstraint.name)
          if (existingConstraint.isDefined) {
            throw new AnalysisException(
              errorClass = "CONSTRAINT_ALREADY_EXISTS",
              messageParameters =
                Map("constraintName" -> existingConstraint.get.name,
                  "oldConstraint" -> existingConstraint.get.toDDL))
          }
          constraints :+ newConstraint

        case drop: DropConstraint =>
          val existingConstraint = findExistingConstraint(drop.name)
          if (existingConstraint.isEmpty && !drop.ifExists) {
            throw new AnalysisException(
              errorClass = "CONSTRAINT_DOES_NOT_EXIST",
              messageParameters =
                Map("constraintName" -> drop.name, "tableName" -> table.name()))
          }
          constraints.filterNot(_.name == drop.name)

        case _ =>
          // ignore non-constraint changes
          constraints
      }
    }.toArray
  }

  private def addField(
      schema: StructType,
      field: StructField,
      position: ColumnPosition,
      tableProvider: Option[String],
      statementType: String,
      addNewColumnToExistingTable: Boolean): StructType = {
    val newSchema: StructType = if (position == null) {
      schema.add(field)
    } else if (position.isInstanceOf[First]) {
      StructType(field +: schema.fields)
    } else {
      val afterCol = position.asInstanceOf[After].column()
      val fieldIndex = schema.fields.indexWhere(_.name == afterCol)
      if (fieldIndex == -1) {
        throw new SparkIllegalArgumentException(
          errorClass = "_LEGACY_ERROR_TEMP_3228",
          messageParameters = Map("afterCol" -> afterCol))
      }
      val (before, after) = schema.fields.splitAt(fieldIndex + 1)
      StructType(before ++ (field +: after))
    }
    validateTableProviderForDefaultValue(
      newSchema, tableProvider, statementType, addNewColumnToExistingTable)
    newSchema
  }

  /** Applies `update` to the fields of `dataType`, a STRUCT or an OBJECT. */
  private def updateFields(dataType: DataType)(update: StructType => StructType): DataType =
    dataType match {
      case struct: StructType => update(struct)
      case obj: SqlObjectType => SqlObjectType(update(obj.toStructType).fields)
    }

  private def replace(
      struct: StructType,
      fieldNames: Seq[String],
      update: StructField => Option[StructField],
      ifExists: Boolean = false): StructType = {

    val posOpt = struct.getFieldIndex(fieldNames.head)
    if (posOpt.isEmpty) {
      if (ifExists) {
        // We couldn't find the column to replace, but with IF EXISTS, we will silence the error
        // Currently only DROP COLUMN may pass down the IF EXISTS parameter
        return struct
      } else {
        throw new SparkIllegalArgumentException(
          errorClass = "FIELD_NOT_FOUND",
          messageParameters = Map(
            "fieldName" -> toSQLId(fieldNames.head),
            "fields" -> struct.fields.map(f => toSQLId(f.name)).mkString(", "))
        )
      }
    }

    val pos = posOpt.get
    val field = struct.fields(pos)
    val replacement: Option[StructField] = (fieldNames.tail, field.dataType) match {
      case (Seq(), _) =>
        update(field)

      case (names, structLike @ StructLike(_)) =>
        val updatedType = updateFields(structLike)(replace(_, names, update, ifExists))
        Some(StructField(field.name, updatedType, field.nullable, field.metadata))

      case (Seq("key"), map @ MapType(keyType, _, _)) =>
        val updated = update(StructField("key", keyType, nullable = false))
            .getOrElse(throw new SparkIllegalArgumentException("_LEGACY_ERROR_TEMP_3226"))
        Some(field.copy(dataType = map.copy(keyType = updated.dataType)))

      case (Seq("key", names @ _*), map @ MapType(keyStruct @ StructLike(_), _, _)) =>
        Some(field.copy(dataType = map.copy(keyType =
          updateFields(keyStruct)(replace(_, names, update, ifExists)))))

      case (Seq("value"), map @ MapType(_, mapValueType, isNullable)) =>
        val updated = update(StructField("value", mapValueType, nullable = isNullable))
            .getOrElse(throw new SparkIllegalArgumentException("_LEGACY_ERROR_TEMP_3225"))
        Some(field.copy(dataType = map.copy(
          valueType = updated.dataType,
          valueContainsNull = updated.nullable)))

      case (Seq("value", names @ _*), map @ MapType(_, valueStruct @ StructLike(_), _)) =>
        Some(field.copy(dataType = map.copy(valueType =
          updateFields(valueStruct)(replace(_, names, update, ifExists)))))

      case (Seq("element"), array @ ArrayType(elementType, isNullable)) =>
        val updated = update(StructField("element", elementType, nullable = isNullable))
            .getOrElse(throw new SparkIllegalArgumentException("_LEGACY_ERROR_TEMP_3224"))
        Some(field.copy(dataType = array.copy(
          elementType = updated.dataType,
          containsNull = updated.nullable)))

      case (Seq("element", names @ _*), array @ ArrayType(elementStruct @ StructLike(_), _)) =>
        Some(field.copy(dataType = array.copy(elementType =
          updateFields(elementStruct)(replace(_, names, update, ifExists)))))

      case (names, dataType) =>
        if (!ifExists) {
          throw new SparkIllegalArgumentException(
            errorClass = "_LEGACY_ERROR_TEMP_3223",
            messageParameters = Map("name" -> names.head, "dataType" -> dataType.simpleString))
        }
        None
    }

    val newFields = struct.fields.zipWithIndex.flatMap {
      case (_, index) if pos == index =>
        replacement
      case (other, _) =>
        Some(other)
    }

    new StructType(newFields)
  }

  def loadTable(
      catalog: CatalogPlugin,
      ident: Identifier,
      timeTravelSpec: Option[TimeTravelSpec] = None,
      writePrivilegesString: Option[String] = None,
      options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty()): Option[Table] = {
    val stateOptions = extractTableStateOptions(catalog, options)
    loadTableWithStateOptions(
      catalog, ident, stateOptions, timeTravelSpec, writePrivilegesString)
  }

  /**
   * Loads a table using table-state options already projected by the caller.
   */
  def loadTableWithStateOptions(
      catalog: CatalogPlugin,
      ident: Identifier,
      stateOptions: CaseInsensitiveStringMap,
      timeTravelSpec: Option[TimeTravelSpec] = None,
      writePrivilegesString: Option[String] = None): Option[Table] =
    try {
      Option(getTableWithStateOptions(
        catalog, ident, stateOptions, timeTravelSpec, writePrivilegesString))
    } catch {
      case _: NoSuchTableException => None
      case _: NoSuchDatabaseException => None
    }

  /**
   * Extracts the options that may select table state from a complete option map. These are the
   * only options passed to `loadTable` and used to identify a pinned table state.
   */
  def extractTableStateOptions(
      catalog: CatalogPlugin,
      options: CaseInsensitiveStringMap): CaseInsensitiveStringMap = {
    extractStateOptions(catalog.asTableCatalog.tableStateOptionKeys, options)
  }

  /**
   * Extracts the options passed to `loadChangelog`. Together with the changelog context, these
   * options identify changelog state independently of the complete options used to plan each scan.
   */
  def extractChangelogStateOptions(
      catalog: CatalogPlugin,
      options: CaseInsensitiveStringMap): CaseInsensitiveStringMap = {
    extractStateOptions(catalog.asTableCatalog.changelogStateOptionKeys, options)
  }

  private def extractStateOptions(
      keys: util.Set[String],
      options: CaseInsensitiveStringMap): CaseInsensitiveStringMap = {
    val stateKeys = keys.asScala.map(_.toLowerCase(Locale.ROOT)).toSet
    // Preserve the effective value even if differently cased aliases have different values.
    val projected = options.asCaseSensitiveMap().asScala.collect {
      case (key, _) if stateKeys.contains(key.toLowerCase(Locale.ROOT)) => key -> options.get(key)
    }.toMap
    new CaseInsensitiveStringMap(projected.asJava)
  }

  /**
   * Loads a table from the catalog. Callers may pass the complete option map, but only the keys the
   * catalog declares via `tableStateOptionKeys()` are forwarded to `loadTable`, so the loaded table
   * state stays independent of non-state options and of how many times the table is referenced.
   */
  def getTable(
      catalog: CatalogPlugin,
      ident: Identifier,
      timeTravelSpec: Option[TimeTravelSpec] = None,
      writePrivilegesString: Option[String] = None,
      options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty()): Table = {
    val stateOptions = extractTableStateOptions(catalog, options)
    getTableWithStateOptions(
      catalog, ident, stateOptions, timeTravelSpec, writePrivilegesString)
  }

  /**
   * Loads a table using table-state options already projected by the caller.
   */
  def getTableWithStateOptions(
      catalog: CatalogPlugin,
      ident: Identifier,
      stateOptions: CaseInsensitiveStringMap,
      timeTravelSpec: Option[TimeTravelSpec] = None,
      writePrivilegesString: Option[String] = None): Table = {
    val timeTravel: TimeTravel = timeTravelSpec match {
      case Some(v: AsOfVersion) => new TimeTravel.AsOfVersion(v.version)
      case Some(ts: AsOfTimestamp) => new TimeTravel.AsOfTimestamp(ts.timestamp)
      case None => null
    }
    val context = new TableContext(timeTravel, parseWritePrivileges(writePrivilegesString))
    catalog.asTableCatalog.loadTable(ident, context, stateOptions)
  }

  /**
   * Loads a table for a write, forwarding the required privileges and only the write options that
   * the catalog declares may affect table state. The complete option map remains on the write
   * relation for write planning.
   */
  def loadTableForV2Write(
      catalog: CatalogPlugin,
      ident: Identifier,
      writePrivileges: Set[TableWritePrivilege],
      options: CaseInsensitiveStringMap): Table = {
    rejectTimeTravelOptionsForWrite(catalog, ident, options)
    loadTableForWrite(catalog, ident, writePrivileges, options)
  }

  /**
   * Loads a table for a write without validating the complete write option map. This is used by
   * callers that must inspect whether the loaded table falls back to V1 before applying V2-only
   * option validation.
   */
  def loadTableForWrite(
      catalog: CatalogPlugin,
      ident: Identifier,
      writePrivileges: Set[TableWritePrivilege],
      options: CaseInsensitiveStringMap): Table = {
    val context = new TableContext(null, writePrivileges.asJava)
    val stateOptions = extractTableStateOptions(catalog, options)
    catalog.asTableCatalog.loadTable(ident, context, stateOptions)
  }

  def rejectTimeTravelOptionsForWrite(
      catalog: CatalogPlugin,
      ident: Identifier,
      options: CaseInsensitiveStringMap): Unit = {
    if (containsTimeTravelOptions(options)) {
      throw QueryCompilationErrors.timeTravelUnsupportedError(
        toSQLId(ident.toQualifiedNameParts(catalog)))
    }
  }

  def containsTimeTravelOptions(options: CaseInsensitiveStringMap): Boolean = {
    val conf = SQLConf.get
    Seq(
      conf.getConf(SQLConf.TIME_TRAVEL_TIMESTAMP_KEY),
      conf.getConf(SQLConf.TIME_TRAVEL_VERSION_KEY)).exists(options.containsKey)
  }

  /**
   * Parses the comma-separated write-privileges string (as carried in the internal
   * [[org.apache.spark.sql.catalyst.analysis.UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES]]
   * option) into a set of [[TableWritePrivilege]]. Returns an empty set when absent (a read).
   */
  private def parseWritePrivileges(
      writePrivilegesString: Option[String]): util.Set[TableWritePrivilege] = {
    writePrivilegesString match {
      case Some(str) =>
        str.split(",").map(_.trim).map(TableWritePrivilege.valueOf).toSet.asJava
      case None =>
        util.Set.of()
    }
  }

  /**
   * Search path for analysis errors for a V2 table identifier: catalog name, then either the
   * identifier's namespace (if non-empty) or the catalog's default namespace.
   */
  def searchPathForTableIdentifier(catalog: TableCatalog, ident: Identifier): Seq[String] = {
    catalog.name() +: (
      if (ident.namespace().nonEmpty) ident.namespace().toSeq
      else catalog.defaultNamespace().toSeq)
  }

  def loadFunction(catalog: CatalogPlugin, ident: Identifier): Option[UnboundFunction] = {
    try {
      Option(catalog.asFunctionCatalog.loadFunction(ident))
    } catch {
      case _: NoSuchFunctionException => None
      case _: NoSuchDatabaseException => None
    }
  }

  def loadRelation(catalog: CatalogPlugin, ident: Identifier): Option[NamedRelation] = {
    loadTable(catalog, ident).map(DataSourceV2Relation.create(_, Some(catalog), Some(ident)))
  }

  /**
   * Looks up a cached relation using table-state options already projected by the caller.
   * Reusing the projection keeps table pinning and shared-cache lookup on the same state key.
   */
  def lookupCachedRelationWithStateOptions(
      cache: RelationCache,
      catalog: CatalogPlugin,
      ident: Identifier,
      table: Table,
      stateOptions: CaseInsensitiveStringMap): Option[DataSourceV2Relation] = {
    cache.lookup(catalog, ident, Some(table.id), stateOptions).collect {
      case r: DataSourceV2Relation => r
    }
  }

  def isSessionCatalog(catalog: CatalogPlugin): Boolean = {
    catalog.name().equalsIgnoreCase(CatalogManager.SESSION_CATALOG_NAME)
  }

  /**
   * Construct a [[View.Builder]] seeded from an existing view's metadata. Used by ALTER
   * VIEW execs (SET / UNSET TBLPROPERTIES, ALTER VIEW ... WITH SCHEMA BINDING) -- override
   * the one field that changes, then `build` to produce the replacement payload for
   * [[ViewCatalog#replaceView]]. Every other field flows through unchanged so a metadata-only
   * mutation does not perturb the view body.
   */
  def viewInfoBuilderFrom(existing: View): View.Builder = {
    val builder = new View.Builder()
    builder
      .withSchema(existing.schema)
      .withProperties(existing.properties)
      .withQueryText(existing.queryText)
      .withSqlConfigs(existing.sqlConfigs)
      .withCurrentNamespace(existing.currentNamespace)
      .withQueryColumnNames(existing.queryColumnNames)
    Option(existing.currentCatalog).foreach(builder.withCurrentCatalog)
    Option(existing.schemaMode).foreach(builder.withSchemaMode)
    Option(existing.viewDependencies).foreach(builder.withViewDependencies)
    builder
  }

  /** Returns redacted, non-reserved table properties with additional display-only metadata. */
  def tablePropertiesForDisplay(
      properties: util.Map[String, String],
      displayProperties: util.Map[String, String],
      conf: SQLConf): Map[String, String] = {
    val merged = (displayProperties.asScala.toMap ++ properties.asScala)
      .filterNot { case (key, _) => TABLE_RESERVED_PROPERTIES.contains(key) }
    conf.redactOptions(merged)
  }

  def convertTableProperties(t: TableSpec): Map[String, String] = {
    val props = convertTableProperties(
      t.properties, t.options, t.serde, t.location, t.comment,
      t.collation, t.provider, t.external)
    withDefaultOwnership(props)
  }

  private def convertTableProperties(
      properties: Map[String, String],
      options: Map[String, String],
      serdeInfo: Option[SerdeInfo],
      location: Option[String],
      comment: Option[String],
      collation: Option[String],
      provider: Option[String],
      external: Boolean = false): Map[String, String] = {
    properties ++
      options ++ // to make the transition to the "option." prefix easier, add both
      options.map { case (key, value) => TableCatalog.OPTION_PREFIX + key -> value } ++
      convertToProperties(serdeInfo) ++
      (if (external) Some(TableCatalog.PROP_EXTERNAL -> "true") else None) ++
      provider.map(TableCatalog.PROP_PROVIDER -> _) ++
      comment.map(TableCatalog.PROP_COMMENT -> _) ++
      collation.map(TableCatalog.PROP_COLLATION -> _) ++
      location.map(TableCatalog.PROP_LOCATION -> _)
  }

  /**
   * Converts Hive Serde info to table properties. The mapped property keys are:
   *  - INPUTFORMAT/OUTPUTFORMAT: hive.input/output-format
   *  - STORED AS: hive.stored-as
   *  - ROW FORMAT SERDE: hive.serde
   *  - SERDEPROPERTIES: add "option." prefix
   */
  def convertToProperties(serdeInfo: Option[SerdeInfo]): Map[String, String] = {
    serdeInfo match {
      case Some(s) =>
        s.formatClasses.map { f =>
          Map("hive.input-format" -> f.input, "hive.output-format" -> f.output)
        }.getOrElse(Map.empty) ++
        s.storedAs.map("hive.stored-as" -> _) ++
        s.serde.map("hive.serde" -> _) ++
        s.serdeProperties.map {
          case (key, value) => TableCatalog.OPTION_PREFIX + key -> value
        }
      case None =>
        Map.empty
    }
  }

  def withDefaultOwnership(properties: Map[String, String]): Map[String, String] = {
    properties ++ Map(TableCatalog.PROP_OWNER -> CurrentUserContext.getCurrentUser)
  }

  def getTableProviderCatalog(
      provider: SupportsCatalogOptions,
      catalogManager: CatalogManager,
      options: CaseInsensitiveStringMap): TableCatalog = {
    Option(provider.extractCatalog(options))
      .map(catalogManager.catalog)
      .getOrElse(catalogManager.v2SessionCatalog)
      .asTableCatalog
  }

  def toStructType(cols: Seq[MetadataColumn]): StructType = {
    StructType(cols.map(toStructField))
  }

  private def toStructField(col: MetadataColumn): StructField = {
    val metadata = Option(col.metadataInJSON).map(Metadata.fromJson).getOrElse(Metadata.empty)
    var f = StructField(col.name, col.dataType, col.isNullable, metadata)
    if (col.comment != null) {
      f = f.withComment(col.comment)
    }
    f
  }

  def v2ColumnsToStructType(columns: Array[Column]): StructType = {
    v2ColumnsToStructType(columns.toImmutableArraySeq)
  }

  /**
   * Converts DS v2 columns to StructType, which encodes column comment, default value, and
   * column ID to StructField metadata. For the columns of a loaded table, use `asSchema` of
   * [[CatalogV2Implicits]] instead, which also restores the OBJECT types.
   */
  def v2ColumnsToStructType(columns: Seq[Column]): StructType = {
    StructType(columns.map(v2ColumnToStructField))
  }

  private def v2ColumnToStructField(col: Column): StructField = {
    val metadata = Option(col.metadataInJSON()).map(Metadata.fromJson).getOrElse(Metadata.empty)
    var f = StructField(col.name(), col.dataType(), col.nullable(), metadata)
    Option(col.comment()).foreach { comment =>
      f = f.withComment(comment)
    }
    Option(col.defaultValue()).foreach { default =>
      f = encodeDefaultValue(default, f)
    }
    Option(col.id()).foreach { id =>
      f = f.withId(id)
    }
    Option(col.generationExpression()).foreach { genExpr =>
      f = f.copy(metadata = new MetadataBuilder()
        .withMetadata(f.metadata)
        .putString(GeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY, genExpr)
        .build())
    }
    f
  }

  // For built-in file sources, we encode the default value in StructField metadata. An analyzer
  // rule will check the special metadata and change the DML input plan to fill the default value.
  private def encodeDefaultValue(defaultValue: ColumnDefaultValue, f: StructField): StructField = {
    Option(defaultValue).map { default =>
      // The "exists default" is used to back-fill the existing data when new columns are added, and
      // should be a fixed value which was evaluated at the definition time. For example, if the
      // default value is `current_date()`, the "exists default" should be the value of
      // `current_date()` when the column was defined/altered, instead of when back-fall happens.
      // Note: the back-fill here is a logical concept. The data source can keep the existing
      //       data unchanged and let the data reader to return "exists default" for missing
      //       columns.
      // The "exists default" may not be present if the data source has its own way for back-fill.
      val existsDefault = extractExistsDefault(default)
      val (sql, expr) = extractCurrentDefault(default, f.dataType)
      var metadataBuilder = new MetadataBuilder().withMetadata(f.metadata)
      existsDefault.foreach { ed =>
        metadataBuilder = metadataBuilder.putString(EXISTS_DEFAULT_COLUMN_METADATA_KEY, ed)
      }
      val metadata = metadataBuilder
        .putExpression(CURRENT_DEFAULT_COLUMN_METADATA_KEY, sql, expr)
        .build()
      f.copy(metadata = metadata)
    }.getOrElse(f)
  }

  private def extractExistsDefault(default: ColumnDefaultValue): Option[String] = {
    Option(default.getValue).map { literal =>
      existenceDefaultSQL(Literal(literal.value, literal.dataType))
    }
  }

  private def extractCurrentDefault(
      default: ColumnDefaultValue,
      columnType: DataType): (String, Option[Expression]) = {
    val expr = Option(default.getExpression).flatMap(V2ExpressionUtils.toCatalyst)
      .flatMap(restoreObjectTypes(_, columnType))
    val sql = Option(default.getSql).orElse(expr.map(_.sql)).getOrElse {
      throw SparkException.internalError(
        s"Can't generate SQL for $default. The connector expression couldn't be " +
        "converted to Catalyst and there is no provided SQL representation.")
    }
    (sql, expr)
  }

  /**
   * Converts a StructType to DS v2 columns, which decodes the StructField metadata to v2 column
   * comment, default value or generation expression, and column ID. This is mainly used to
   * generate DS v2 columns from table schema in DDL commands, so that Spark can pass DS v2
   * columns to DS v2 createTable and related APIs.
   */
  def structTypeToV2Columns(
      schema: StructType,
      keepIds: Boolean = true): Array[Column] = {
    schema.fields.map(structFieldToV2Column(_, keepIds))
  }

  def clearIds(columns: Array[Column]): Array[Column] = {
    columns.map(col => Column.builderFrom(col).clearIds().build())
  }

  /** Whether `catalog` stores the OBJECT type itself. The others get its stored form. */
  def supportsObjectType(catalog: CatalogPlugin): Boolean = catalog match {
    case c: TableCatalog =>
      c.capabilities().contains(TableCatalogCapability.SUPPORTS_OBJECT_TYPE)
    case _ => false
  }

  /**
   * Returns `columns` as they are passed to `catalog`: with the stored form of the OBJECT type, see
   * [[ObjectTypeEncoding]], unless the catalog supports the type itself.
   */
  def columnsForCatalog(catalog: CatalogPlugin, columns: Array[Column]): Array[Column] = {
    if (supportsObjectType(catalog)) {
      columns
    } else {
      columns.map { col =>
        if (hasObjectType(col.dataType)) {
          convertObjectTypes(
            col, ObjectTypeEncoding.encode, (dt, _) => DataTypeUtils.objectsAsStructs(dt))
        } else {
          col
        }
      }
    }
  }

  /**
   * Returns the columns of a table with the OBJECT types restored that [[columnsForCatalog]]
   * replaced. Spark must read the columns of a loaded table through this method, or through
   * `asSchema` of [[CatalogV2Implicits]]. [[v2ColumnsToStructType]] does not restore them, because
   * catalogs call it for the columns that they get.
   */
  def restoreObjectTypes(columns: Array[Column]): Array[Column] = columns.map { col =>
    if (hasObjectMarkers(col)) {
      convertObjectTypes(col, ObjectTypeEncoding.decode(_), ObjectTypeEncoding.restoreTypes(_, _))
    } else {
      col
    }
  }

  /**
   * Returns the default or generation expression `expr` of a column of the type `columnType`, read
   * from its V2 expression, which has a STRUCT for an OBJECT (see `objectsAsStructs` of
   * `V2ExpressionBuilder`). Returns None if a STRUCT is left where the column has an OBJECT,
   * because the names differ in upper and lower case. The SQL text must be used then.
   */
  def restoreObjectTypes(expr: Expression, columnType: DataType): Option[Expression] = expr match {
    case Literal(value, dataType) if hasObjectType(columnType) =>
      val restored = ObjectTypeEncoding.restoreTypes(dataType, columnType)
      // The value of a CHAR or VARCHAR attribute is a STRING.
      val expected = CharVarcharUtils.replaceCharVarcharWithString(columnType)
      Option.when(Cast.canAssignDefaultValue(restored, expected))(Literal(value, restored))
    case other => Some(other)
  }

  /**
   * Returns `schema` as it is passed to a connector that reads from or writes to `table`: with the
   * stored form of the OBJECT type, unless the table has the type itself. If the table has neither,
   * for example because it accepts any schema, `catalog` decides.
   */
  def schemaForConnector(
      table: Table,
      catalog: Option[CatalogPlugin],
      schema: StructType): StructType = {
    if (hasObjectType(schema) && !acceptsObjectType(table, catalog)) {
      ObjectTypeEncoding.encode(schema)
    } else {
      schema
    }
  }

  /**
   * Whether the connector of `table` gets the OBJECT type in schemas and pushed expressions. The
   * columns of the table decide, and `catalog` if they have neither the type nor its stored form.
   */
  def acceptsObjectType(table: Table, catalog: Option[CatalogPlugin]): Boolean = {
    val columns = table.columns
    columns.exists(col => hasObjectType(col.dataType)) ||
      (!columns.exists(hasObjectMarkers) && catalog.forall(supportsObjectType))
  }

  /**
   * Whether `table` itself has the OBJECT type. Push-down that does not know the catalog of the
   * table must use this instead of [[acceptsObjectType]]: a predicate can also extract an OBJECT
   * from a VARIANT column of a table that has no OBJECT column.
   */
  def hasObjectColumn(table: Table): Boolean =
    table.columns.exists(col => hasObjectType(col.dataType))

  /**
   * Fails if one of `changes` has an OBJECT type that `catalog` cannot store: a table change has no
   * metadata that could tell which STRUCT is an OBJECT. This also applies to a change of the type
   * of a column that has an OBJECT in the current `schema`, because its marker would stay.
   * The error names the `operation`.
   */
  def checkObjectTypeInChanges(
      operation: String,
      catalog: CatalogPlugin,
      ident: Identifier,
      schema: StructType,
      changes: Seq[TableChange]): Unit = {
    val hasObject = changes.exists {
      case add: AddColumn => hasObjectType(add.dataType)
      case update: UpdateColumnType =>
        hasObjectType(update.newDataType) ||
          findNestedType(schema, update.fieldNames.toSeq).exists(hasObjectType)
      case _ => false
    }
    if (hasObject && !supportsObjectType(catalog)) {
      throw QueryCompilationErrors.unsupportedTableOperationError(
        catalog, ident, s"$operation with the OBJECT type")
    }
  }

  private def findNestedType(dataType: DataType, path: Seq[String]): Option[DataType] =
    (path, dataType) match {
      case (Seq(), _) => Some(dataType)
      case (name +: rest, StructLike(fields)) =>
        fields.find(_.name == name).flatMap(f => findNestedType(f.dataType, rest))
      case ("element" +: rest, ArrayType(elementType, _)) => findNestedType(elementType, rest)
      case ("key" +: rest, MapType(keyType, _, _)) => findNestedType(keyType, rest)
      case ("value" +: rest, MapType(_, valueType, _)) => findNestedType(valueType, rest)
      case _ => None
    }

  def hasObjectType(dataType: DataType): Boolean =
    dataType.existsRecursively(_.isInstanceOf[SqlObjectType])

  private def hasObjectMarkers(col: Column): Boolean = {
    val metadata = col.metadataInJSON
    (metadata != null && metadata.contains(ObjectTypeEncoding.OBJECTS_METADATA_KEY)) ||
      ObjectTypeEncoding.hasMarkers(col.dataType)
  }

  /** The name, type, nullability and metadata of `col`, without its default and other details. */
  private def v2ColumnToTypedField(col: Column): StructField = {
    val metadata = Option(col.metadataInJSON()).map(Metadata.fromJson).getOrElse(Metadata.empty)
    StructField(col.name, col.dataType, col.nullable, metadata)
  }

  /**
   * Converts the type and metadata of `col` with `convert`, and the type of its default value, for
   * which it has the new type of the column too, with `convertDefault`.
   */
  private def convertObjectTypes(
      col: Column,
      convert: StructType => StructType,
      convertDefault: (DataType, DataType) => DataType): Column = {
    val field = convert(StructType(Seq(v2ColumnToTypedField(col)))).head
    val defaultValue = Option(col.defaultValue).map { default =>
      val value = Option(default.getValue).map { v =>
        LiteralValue[Any](v.value, convertDefault(v.dataType, field.dataType))
      }
      new ColumnDefaultValue(default.getSql, default.getExpression, value.orNull)
    }
    Column.builderFrom(col).build().asInstanceOf[ColumnImpl].copy(
      dataType = field.dataType,
      defaultValue = defaultValue.orNull,
      metadataInJSON = if (field.metadata == Metadata.empty) null else field.metadata.json)
  }

  private def structFieldToV2Column(f: StructField, keepIds: Boolean): Column = {
    def metadataAsJson(metadata: Metadata): String = {
      if (metadata == Metadata.empty) {
        null
      } else {
        metadata.json
      }
    }
    def metadataWithKeysRemoved(keys: Seq[String]): Metadata = {
      keys.foldLeft(new MetadataBuilder().withMetadata(f.metadata)) {
        (builder, key) => builder.remove(key)
      }.build()
    }

    val id = if (keepIds) f.id.orNull else null
    val dataType = if (keepIds) f.dataType else SchemaUtils.clearFieldIds(f.dataType)
    val comment = f.getComment().orNull

    val isDefaultColumn = f.getCurrentDefaultValue().isDefined
    val isGeneratedColumn = GeneratedColumn.isGeneratedColumn(f)
    val isIdentityColumn = IdentityColumn.isIdentityColumn(f)
    if (isDefaultColumn) {
      checkDefaultColumnConflicts(f)

      val existsDefault = if (f.getExistenceDefaultValue().isDefined) {
        val e = analyze(
          f,
          statementType = "Column analysis",
          metadataKey = EXISTS_DEFAULT_COLUMN_METADATA_KEY)

        assert(e.resolved && e.foldable,
          "The existence default value must be a simple SQL string that is resolved and " +
            "foldable, but got: " + f.getExistenceDefaultValue().get)
        LiteralValue(e.eval(), dataType)
      } else {
        null
      }
      val defaultValue = new ColumnDefaultValue(f.getCurrentDefaultValue().get, existsDefault)
      val removedMetaKeys = COMMON_COL_METADATA_KEYS ++ DEFAULT_COL_METADATA_KEYS
      Column.builderFor(f.name, dataType)
        .nullable(f.nullable)
        .comment(comment)
        .defaultValue(defaultValue)
        .metadata(metadataAsJson(metadataWithKeysRemoved(removedMetaKeys)))
        .id(id)
        .build()
    } else if (isGeneratedColumn) {
      val removedMetaKeys = COMMON_COL_METADATA_KEYS ++ GENERATED_COL_METADATA_KEYS
      Column.builderFor(f.name, dataType)
        .nullable(f.nullable)
        .comment(comment)
        .generationExpression(GeneratedColumn.getGenerationExpression(f).get)
        .metadata(metadataAsJson(metadataWithKeysRemoved(removedMetaKeys)))
        .id(id)
        .build()
    } else if (isIdentityColumn) {
      val removedMetaKeys = COMMON_COL_METADATA_KEYS ++ IDENTITY_COL_METADATA_KEYS
      Column.builderFor(f.name, dataType)
        .nullable(f.nullable)
        .comment(comment)
        .identityColumnSpec(IdentityColumn.getIdentityInfo(f).get)
        .metadata(metadataAsJson(metadataWithKeysRemoved(removedMetaKeys)))
        .id(id)
        .build()
    } else {
      Column.builderFor(f.name, dataType)
        .nullable(f.nullable)
        .comment(comment)
        .metadata(metadataAsJson(metadataWithKeysRemoved(COMMON_COL_METADATA_KEYS)))
        .id(id)
        .build()
    }
  }

  private def checkDefaultColumnConflicts(f: StructField): Unit = {
    if (GeneratedColumn.isGeneratedColumn(f)) {
      throw new AnalysisException(
        errorClass = "GENERATED_COLUMN_WITH_DEFAULT_VALUE",
        messageParameters = Map(
          "colName" -> f.name,
          "defaultValue" -> f.getCurrentDefaultValue().get,
          "genExpr" -> GeneratedColumn.getGenerationExpression(f).get
        )
      )
    }
    if (IdentityColumn.isIdentityColumn(f)) {
      throw new AnalysisException(
        errorClass = "IDENTITY_COLUMN_WITH_DEFAULT_VALUE",
        messageParameters = Map(
          "colName" -> f.name,
          "defaultValue" -> f.getCurrentDefaultValue().get,
          "identityColumnSpec" -> IdentityColumn.getIdentityInfo(f).get.toString
        )
      )
    }
  }
}
