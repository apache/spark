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

package org.apache.spark.sql.catalyst.util

import java.time.ZoneOffset

import scala.collection.mutable.ArrayBuffer
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

import org.apache.spark.{SparkException, SparkUnsupportedOperationException}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys._
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.catalog.{CatalogDatabase, InMemoryCatalog, SessionCatalog}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.{Literal => ExprLiteral}
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, Optimizer}
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParseException}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern.{COMMON_EXPR_REF, PLAN_EXPRESSION, WITH_EXPRESSION}
import org.apache.spark.sql.connector.catalog.{CatalogManager, Column, DefaultCatalogManager, DefaultValue, FunctionCatalog, Identifier, TableCatalog, TableCatalogCapability}
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryErrorsBase}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.types.variant.Variant
import org.apache.spark.types.variant.VariantUtil.Type
import org.apache.spark.unsafe.types.{TimestampNanosVal, VariantVal}
import org.apache.spark.util.Utils

/**
 * This object contains fields to help process DEFAULT columns.
 */
object ResolveDefaultColumns extends QueryErrorsBase
  with ResolveDefaultColumnsUtils
  with SQLConfHelper
  with Logging {
  // Name of attributes representing explicit references to the value stored in the above
  // CURRENT_DEFAULT_COLUMN_METADATA.
  val CURRENT_DEFAULT_COLUMN_NAME = "DEFAULT"

  // Read schemas retain the declared type so a default can be resolved before nested projection.
  private val EXISTS_DEFAULT_TYPE_METADATA_KEY = "__EXISTS_DEFAULT_SOURCE_TYPE"

  // Fails if the given catalog does not support column default value.
  def validateCatalogForDefaultValue(
      columns: Seq[ColumnDefinition],
      catalog: TableCatalog,
      ident: Identifier): Unit = {
    if (SQLConf.get.enableDefaultColumns && columns.exists(_.defaultValue.isDefined) &&
      !catalog.capabilities().contains(TableCatalogCapability.SUPPORT_COLUMN_DEFAULT_VALUE)) {
      throw QueryCompilationErrors.unsupportedTableOperationError(
        catalog, ident, "column default value")
    }
  }

  // Fails if the given table provider of the session catalog does not support column default value.
  def validateTableProviderForDefaultValue(
      schema: StructType,
      tableProvider: Option[String],
      statementType: String,
      addNewColumnToExistingTable: Boolean): Unit = {
    if (SQLConf.get.enableDefaultColumns &&
      schema.exists(_.metadata.contains(CURRENT_DEFAULT_COLUMN_METADATA_KEY))) {
      val keywords: Array[String] = SQLConf.get.getConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS)
        .toLowerCase().split(",").map(_.trim)
      val allowedTableProviders: Array[String] = if (Utils.isTesting) {
        "in-memory" +: keywords.map(_.stripSuffix("*"))
      } else {
        keywords.map(_.stripSuffix("*"))
      }
      val addColumnExistingTableBannedProviders: Array[String] =
        keywords.filter(_.endsWith("*")).map(_.stripSuffix("*"))
      val givenTableProvider: String = tableProvider.getOrElse("").toLowerCase()
      // Make sure that the target table has a provider that supports default column values.
      if (!allowedTableProviders.contains(givenTableProvider)) {
        throw QueryCompilationErrors.defaultReferencesNotAllowedInDataSource(
          statementType, givenTableProvider)
      }
      if (addNewColumnToExistingTable &&
        givenTableProvider.nonEmpty &&
        addColumnExistingTableBannedProviders.contains(givenTableProvider)) {
        throw QueryCompilationErrors.addNewDefaultColumnToExistingTableNotAllowed(
          statementType, givenTableProvider)
      }
    }
  }

  /**
   * Returns true if the unresolved column is an explicit DEFAULT column reference.
   */
  def isExplicitDefaultColumn(col: UnresolvedAttribute): Boolean = {
    col.name.equalsIgnoreCase(CURRENT_DEFAULT_COLUMN_NAME)
  }

  /**
   * Returns true if the given expression contains an explicit DEFAULT column reference.
   */
  def containsExplicitDefaultColumn(expr: Expression): Boolean = {
    expr.exists {
      case u: UnresolvedAttribute => isExplicitDefaultColumn(u)
      case _ => false
    }
  }

  /**
   * Resolves the column "DEFAULT" in UPDATE/MERGE assignment value expression if the following
   * conditions are met:
   * 1. The assignment value expression is a single `UnresolvedAttribute` with name "DEFAULT". This
   *    means `key = DEFAULT` is allowed but `key = DEFAULT + 1` is not.
   * 2. The assignment key expression is a top-level column. This means `col = DEFAULT` is allowed
   *    but `col.field = DEFAULT` is not.
   *
   * The column "DEFAULT" will be resolved to the default value expression defined for the column of
   * the assignment key.
   */
  def resolveColumnDefaultInAssignmentValue(
      key: Expression,
      value: Expression,
      invalidColumnDefaultException: => Throwable): Expression = {
    key match {
      case attr: AttributeReference =>
        value match {
          case u: UnresolvedAttribute if isExplicitDefaultColumn(u) =>
            getDefaultValueExprOrNullLit(attr)
          case other if containsExplicitDefaultColumn(other) =>
            throw invalidColumnDefaultException
          case other => other
        }
      case _ => value
    }
  }

  private def getDefaultValueExprOpt(field: StructField): Option[Expression] = {
    if (field.metadata.contains(CURRENT_DEFAULT_COLUMN_METADATA_KEY)) {
      Some(analyze(field, "INSERT"))
    } else {
      None
    }
  }

  /**
   * Generates the expression of the default value for the given field. If there is no
   * user-specified default value for this field and the field is nullable, returns null
   * literal, otherwise an exception is thrown.
   */
  def getDefaultValueExprOrNullLit(field: StructField): Expression = {
    val defaultValue = getDefaultValueExprOrNullLit(field, useNullAsDefault = true)
    if (defaultValue.isEmpty) {
      throw new AnalysisException(
        errorClass = "NO_DEFAULT_COLUMN_VALUE_AVAILABLE",
        messageParameters = Map("colName" -> toSQLId(Seq(field.name))))
    }
    defaultValue.get
  }

  /**
   * Generates the expression of the default value for the given attribute. If there is no
   * user-specified default value for this attribute and the attribute is nullable, returns null
   * literal, otherwise an exception is thrown.
   */
  def getDefaultValueExprOrNullLit(attr: Attribute): Expression = {
    val field = StructField(attr.name, attr.dataType, attr.nullable, attr.metadata)
    getDefaultValueExprOrNullLit(field)
  }

  /**
   * Generates the expression of the default value for the given field. If there is no
   * user-specified default value for this field, returns null literal if `useNullAsDefault` is
   * true and the field is nullable.
   */
  def getDefaultValueExprOrNullLit(
      field: StructField, useNullAsDefault: Boolean): Option[NamedExpression] = {
    getDefaultValueExprOpt(field).orElse {
      if (useNullAsDefault && field.nullable) {
        Some(Literal(null, field.dataType))
      } else {
        None
      }
    }.map(expr => Alias(expr, field.name)())
  }

  /**
   * Generates the expression of the default value for the given attribute. If there is no
   * user-specified default value for this attribute, returns null literal if `useNullAsDefault` is
   * true and the attribute is nullable.
   */
  def getDefaultValueExprOrNullLit(
      attr: Attribute, useNullAsDefault: Boolean): Option[NamedExpression] = {
    val field = StructField(attr.name, attr.dataType, attr.nullable, attr.metadata)
    getDefaultValueExprOrNullLit(field, useNullAsDefault)
  }

  /**
   * Parses and analyzes the DEFAULT column text in `field`, returning an error upon failure.
   *
   * @param field         represents the DEFAULT column value whose "default" metadata to parse
   *                      and analyze.
   * @param statementType which type of statement we are running, such as INSERT; useful for errors.
   * @param metadataKey   which key to look up from the column metadata; generally either
   *                      CURRENT_DEFAULT_COLUMN_METADATA_KEY or EXISTS_DEFAULT_COLUMN_METADATA_KEY.
   * @return Result of the analysis and constant-folding operation.
   */
  def analyze(
      field: StructField,
      statementType: String,
      metadataKey: String = CURRENT_DEFAULT_COLUMN_METADATA_KEY): Expression = {
    withDefaultColumnConf(field, metadataKey) {
      field.metadata.getExpression[Expression](metadataKey) match {
        case (sql, Some(expr)) =>
          analyze(field.name, field.dataType, expr, sql, statementType)
        case (sql, _) =>
          analyze(field.name, field.dataType, sql, statementType)
      }
    }
  }

  /**
   * Parses and analyzes the DEFAULT column SQL string, returning an error upon failure. The string
   * is stored text, read as it is, whether a DEFAULT clause or a catalog or connector supplied it.
   *
   * @return Result of the analysis and constant-folding operation.
   */
  def analyze(
      colName: String,
      dataType: DataType,
      defaultSQL: String,
      statementType: String): Expression = {
    // Parse the expression.
    lazy val parser = new CatalystSqlParser()
    val parsed: Expression = try {
      StoredSqlText.withStoredText(parser.parseExpression(defaultSQL))
    } catch {
      case ex: ParseException =>
        throw QueryCompilationErrors.defaultValuesUnresolvedExprError(
          statementType, colName, defaultSQL, ex)
    }
    analyze(colName, dataType, parsed, defaultSQL, statementType)
  }

  /**
   * Analyzes the connector default value.
   *
   * If the default value is defined as a connector expression, Spark first attempts to convert it
   * to a Catalyst expression. If conversion fails but a SQL string is provided, the SQL is parsed
   * instead. If only a SQL string is present, it is parsed directly.
   *
   * @return the result of the analysis and constant-folding operation
   */
  def analyze(
      colName: String,
      dataType: DataType,
      defaultValue: DefaultValue,
      statementType: String): Expression = {
    if (defaultValue.getExpression != null) {
      V2ExpressionUtils.toCatalyst(defaultValue.getExpression) match {
        case Some(defaultExpr) =>
          val defaultSQL = Option(defaultValue.getSql).getOrElse(defaultExpr.sql)
          analyze(colName, dataType, defaultExpr, defaultSQL, statementType)

        case None if defaultValue.getSql != null =>
          analyze(colName, dataType, defaultValue.getSql, statementType)

        case _ =>
          throw SparkException.internalError(s"Can't convert $defaultValue to Catalyst")
      }
    } else {
      analyze(colName, dataType, defaultValue.getSql, statementType)
    }
  }

  private def analyze(
      colName: String,
      dataType: DataType,
      defaultExpr: Expression,
      defaultSQL: String,
      statementType: String): Expression = {
    // Check invariants before moving on to analysis.
    if (defaultExpr.containsPattern(PLAN_EXPRESSION)) {
      throw QueryCompilationErrors.defaultValuesMayNotContainSubQueryExpressions(
        statementType, colName, defaultSQL)
    }
    // A DEFAULT clause of SQL text cannot have optional references, see
    // `OptionalReferenceValidation`, and neither can a default from metadata.
    OptionalReferences.unresolvedOptionalReference(defaultExpr).foreach { reference =>
      throw QueryCompilationErrors.optionalReferenceInDdlNotSupportedError(
        "DEFAULT", reference.origin)
    }

    // Analyze the parse result.
    val plan = try {
      val analyzer: Analyzer = DefaultColumnAnalyzer
      val analyzed = analyzer.execute(Project(Seq(Alias(defaultExpr, colName)()), OneRowRelation()))
      analyzer.checkAnalysis(analyzed)
      // Eagerly execute finish-analysis and constant-folding rules before checking whether the
      // expression is foldable and resolved.
      finishAnalysisAndFold(analyzed)
    } catch {
      case ex: AnalysisException =>
        throw QueryCompilationErrors.defaultValuesUnresolvedExprError(
          statementType, colName, defaultSQL, ex)
    }
    val analyzed: Expression = plan.collectFirst {
      case Project(Seq(a: Alias), OneRowRelation()) => a.child
    }.getOrElse {
      // An expression such as an aggregate function turns the plan into another shape.
      throw QueryCompilationErrors.defaultValueNotConstantError(statementType, colName, defaultSQL)
    }

    if (!analyzed.foldable) {
      throw QueryCompilationErrors.defaultValueNotConstantError(statementType, colName, defaultSQL)
    }

    // Another extra check, expressions should already be resolved if AnalysisException is not
    // thrown in the code block above
    if (!analyzed.resolved) {
      throw QueryCompilationErrors.defaultValuesUnresolvedExprError(
        statementType,
        colName,
        defaultSQL,
        cause = null)
    }

    // Perform implicit coercion from the provided expression type to the required column type.
    coerceDefaultValue(analyzed, dataType, statementType, colName, defaultSQL)
  }

  /**
   * Analyze EXISTS_DEFAULT value.  EXISTS_DEFAULT value was created from CURRENT_DEFAQULT
   * via [[analyze]] and thus this can skip most of those steps.
   */
  private def analyzeExistenceDefaultValue(field: StructField): Expression = {
    val defaultSQL = field.metadata.getString(EXISTS_DEFAULT_COLUMN_METADATA_KEY)

    // Parse the expression.
    val resolvedExpr = Try(
      StoredSqlText.withStoredText(Literal.fromSQL(defaultSQL))) match {
      case Success(literal) =>
        val expr = literal match {
          // EXISTS_DEFAULT will have a cast from analyze() due to coerceDefaultValue
          // hence we need to add timezone to the cast if necessary
          case c: Cast if c.child.resolved && c.needsTimeZone =>
            c.withTimeZone(SQLConf.get.sessionLocalTimeZone)
          case e: Expression => e
        }

        // Check invariants
        if (expr.containsPattern(PLAN_EXPRESSION)) {
          throw QueryCompilationErrors.defaultValuesMayNotContainSubQueryExpressions(
            "", field.name, defaultSQL)
        }

        expr match {
          case _: ExprLiteral => expr
          case c: Cast if c.resolved => expr
          case _ =>
            fallbackResolveExistenceDefaultValue(field)
        }

      case Failure(_) =>
        // If Literal.fromSQL fails, use fallback resolution
        fallbackResolveExistenceDefaultValue(field)
    }
    coerceDefaultValue(resolvedExpr, field.dataType, "", field.name, defaultSQL)
  }

  // In most cases, column existsDefault should already be persisted as resolved
  // and constant-folded literal sql, but because they are fetched from external catalog,
  // it is possible that this assumption does not hold, so we fallback to full analysis
  // if we encounter an unresolved existsDefault
  private def fallbackResolveExistenceDefaultValue(
      field: StructField): Expression = {
    field.getExistenceDefaultValue().map { defaultSQL: String =>

      logWarning(log"Encountered unresolved exists default value: " +
        log"'${MDC(COLUMN_DEFAULT_VALUE, defaultSQL)}' " +
        log"for column ${MDC(COLUMN_NAME, field.name)} " +
        log"with ${MDC(COLUMN_DATA_TYPE_SOURCE, field.dataType)}, " +
        log"falling back to full analysis.")

      val expr = analyze(field, "", EXISTS_DEFAULT_COLUMN_METADATA_KEY)
      val literal = expr match {
        case _: ExprLiteral | _: Cast => expr
        case _ => throw SparkException.internalError(s"parse existence default as literal err," +
          s" field name: ${field.name}, value: $defaultSQL")
      }
      literal
    }.orNull
  }

  /**
   * If the provided default value is a literal of a wider type than the target column,
   * but the literal value fits within the narrower type, just coerce it for convenience.
   * Exclude boolean/UUID/array/struct/object/map types from consideration for this type coercion to
   * avoid surprising behavior like interpreting "false" as integer zero.
   */
  private def defaultValueFromWiderTypeLiteral(
      expr: Expression,
      targetType: DataType,
      colName: String): Option[Expression] = {
    expr match {
      case e if e.foldable && !Seq(targetType, e.dataType).exists(_ match {
        case _: BooleanType | UuidType | _: ArrayType | StructLike(_) | _: MapType => true
        case _ => false
      }) =>
        val casted = Cast(e, targetType, Some(conf.sessionLocalTimeZone), evalMode = EvalMode.TRY)
        try {
          Option(casted.eval(EmptyRow)).map(Literal(_, targetType))
        } catch {
          case NonFatal(ex) =>
            logWarning(log"Failed to cast default value '${MDC(COLUMN_DEFAULT_VALUE, e)}' " +
              log"for column ${MDC(COLUMN_NAME, colName)} " +
              log"from ${MDC(COLUMN_DATA_TYPE_SOURCE, e.dataType)} " +
              log"to ${MDC(COLUMN_DATA_TYPE_TARGET, targetType)} " +
              log"due to ${MDC(ERROR, ex.getMessage)}", ex)
            None
        }
      case _ => None
    }
  }

  /**
   * Returns the result of type coercion from [[analyzed]] to [[dataType]], or throws an error if
   * the expression is not coercible.
   */
  def coerceDefaultValue(
      analyzed: Expression,
      dataType: DataType,
      statementType: String,
      colName: String,
      defaultSQL: String): Expression = {
    val supplanted = CharVarcharUtils.replaceCharVarcharWithString(dataType)
    // Perform implicit coercion from the provided expression type to the required column type.
    val ret = analyzed match {
      case equivalent if equivalent.dataType == supplanted =>
        equivalent
      case _ if Cast.canAssignDefaultValue(analyzed.dataType, supplanted) =>
        val cast = Cast(analyzed, supplanted, Some(conf.sessionLocalTimeZone))
        cast.setTagValue(Cast.BY_TABLE_INSERTION, ())
        cast
      case other =>
        defaultValueFromWiderTypeLiteral(other, supplanted, colName).getOrElse(
          throw QueryCompilationErrors.defaultValuesDataTypeError(
            statementType, colName, defaultSQL, dataType, other.dataType))
    }
    if (CharVarcharUtils.hasCharVarchar(dataType) &&
        CharVarcharUtils.shouldApplyWriteSideLengthCheck(conf) && ret.foldable) {
      CharVarcharUtils.stringLengthCheck(ret, dataType).eval(EmptyRow)
    }
    ret
  }

  /**
   * Normalizes a schema field name suitable for use in looking up into maps keyed by schema field
   * names.
   * @param str the field name to normalize
   * @return the normalized result
   */
  def normalizeFieldName(str: String): String = {
    if (SQLConf.get.caseSensitiveAnalysis) {
      str
    } else {
      str.toLowerCase()
    }
  }

  /**
   * Parses the text representing constant-folded default column literal values. These are known as
   * "existence" default values because each one is the constant-folded result of the original
   * default value first assigned to the column at table/column creation time. When scanning a field
   * from any data source, if the corresponding value is not present in storage, the output row
   * returns this "existence" default value instead of NULL.
   * @return a sequence of either (1) NULL, if the column had no default value, or (2) an object of
   *         Any type suitable for assigning into a row using the InternalRow.update method.
   */
  def getExistenceDefaultValues(schema: StructType): Array[Any] = {
    schema.fields.map(getExistenceDefaultValue)
  }

  // Projection can make map keys equal, so project the resolved value instead of rebuilding SQL.
  private[sql] def withExistenceDefaultType(
      field: StructField,
      original: StructField): StructField = {
    original.getExistenceDefaultValue().map { defaultSQL =>
      val metadata = new MetadataBuilder().withMetadata(field.metadata)
        .putString(EXISTS_DEFAULT_COLUMN_METADATA_KEY, defaultSQL)
      if (original.metadata.contains(EXISTS_DEFAULT_TYPE_METADATA_KEY)) {
        metadata.putString(EXISTS_DEFAULT_TYPE_METADATA_KEY,
          original.metadata.getString(EXISTS_DEFAULT_TYPE_METADATA_KEY))
      } else if (field.dataType != original.dataType) {
        metadata.putString(EXISTS_DEFAULT_TYPE_METADATA_KEY, original.dataType.json)
      } else {
        metadata.remove(EXISTS_DEFAULT_TYPE_METADATA_KEY)
      }
      field.copy(metadata = metadata.build())
    }.getOrElse(field)
  }

  def getExistenceDefaultValue(field: StructField): Any = {
    if (field.hasExistenceDefaultValue) {
      val sourceField = if (field.metadata.contains(EXISTS_DEFAULT_TYPE_METADATA_KEY)) {
        field.copy(dataType = DataType.fromJson(
          field.metadata.getString(EXISTS_DEFAULT_TYPE_METADATA_KEY)))
      } else {
        field
      }
      // The expression should be a literal value by this point, possibly wrapped in a cast
      // function. This is enforced by the execution of commands that assign default values.
      val value = withDefaultColumnConf(sourceField, EXISTS_DEFAULT_COLUMN_METADATA_KEY) {
        analyzeExistenceDefaultValue(sourceField).eval()
      }
      pruneDefaultValue(value, sourceField.dataType, field.dataType)
    } else {
      null
    }
  }

  // Both file readers and catalog column conversion decode persisted VARIANT values. A native
  // UUID tag in that data must survive a disabled preview. Never enable it for a declared UUID
  // column or for the current default used by a new INSERT. Likewise, the stored value of an
  // OBJECT column calls `object`, and an existing table stays readable while the type is disabled.
  private def withDefaultColumnConf[T](field: StructField, metadataKey: String)(f: => T): T = {
    val isStoredValue = metadataKey == EXISTS_DEFAULT_COLUMN_METADATA_KEY
    val enableUuid = isStoredValue && !conf.isUuidTypeEnabled &&
      field.dataType.existsRecursively(_ == VariantType) &&
      !TypeUtils.containsUuid(field.dataType) &&
      field.metadata.getString(metadataKey).contains("CAST(UUID '")
    val enableObject = isStoredValue && !conf.getConf(SQLConf.OBJECT_TYPE_ENABLED) &&
      field.dataType.existsRecursively(_.isInstanceOf[SqlObjectType])
    if (enableUuid || enableObject) {
      val decodingConf = StoredExpressionText.fixedConf(conf)
      if (enableUuid) decodingConf.setConf(SQLConf.UUID_TYPE_ENABLED, true)
      if (enableObject) decodingConf.setConf(SQLConf.OBJECT_TYPE_ENABLED, true)
      SQLConf.withExistingConf(decodingConf)(f)
    } else {
      f
    }
  }

  private def pruneDefaultValue(value: Any, sourceType: DataType, targetType: DataType): Any = {
    if (value == null || sourceType == targetType) {
      value
    } else {
      (sourceType, targetType) match {
        case (source: StructType, target: StructType) =>
          val row = value.asInstanceOf[InternalRow]
          InternalRow.fromSeq(target.fields.toSeq.map { field =>
            val index = source.fieldIndex(field.name)
            if (row.isNullAt(index)) {
              null
            } else {
              val sourceFieldType = source(index).dataType
              pruneDefaultValue(row.get(index, sourceFieldType), sourceFieldType, field.dataType)
            }
          })
        case (ArrayType(sourceElement, _), ArrayType(targetElement, _)) =>
          val array = value.asInstanceOf[ArrayData]
          new GenericArrayData(Array.tabulate[Any](array.numElements()) { index =>
            if (array.isNullAt(index)) {
              null
            } else {
              pruneDefaultValue(array.get(index, sourceElement), sourceElement, targetElement)
            }
          })
        case (MapType(sourceKey, sourceValue, sourceNulls),
            MapType(targetKey, targetValue, targetNulls)) =>
          val map = value.asInstanceOf[MapData]
          val keys = pruneDefaultValue(map.keyArray(), ArrayType(sourceKey, false),
            ArrayType(targetKey, false)).asInstanceOf[ArrayData]
          val values = pruneDefaultValue(map.valueArray(), ArrayType(sourceValue, sourceNulls),
            ArrayType(targetValue, targetNulls)).asInstanceOf[ArrayData]
          new ArrayBasedMapData(keys, values)
        case _ => value
      }
    }
  }

  /**
   * Returns the SQL text to store as the EXISTS_DEFAULT metadata of a column whose constant-folded
   * default value is `value`. The text must denote the same value in every session that reads
   * the column. `Literal.sql` renders a TIMESTAMP value, which is an instant, as its wall clock
   * in the session time zone without an offset. A session in another time zone reads it as another
   * instant, and a wall clock that the end of daylight saving time repeats denotes two instants.
   * So a TIMESTAMP or TIMESTAMP_LTZ(p) value, also in an array, a struct, an object or a map,
   * is rendered in UTC with the offset `Z`, which
   * the parser keeps regardless of the session time zone and `spark.sql.timestampType`.
   *
   * JSON renders native VARIANT UUIDs as strings. Instead, store each UUID as
   * `CAST(UUID '<uuid>' AS VARIANT)` and its enclosing arrays and objects as
   * `CAST(ARRAY(...) AS VARIANT)` and `VARIANT_FROM_ARRAYS(keys, values)`. Other elements use
   * `PARSE_JSON` of their JSON text. When `spark.sql.uuidType.enabled` is off and the column
   * type declares no UUID, [[getExistenceDefaultValue]] and catalog conversion enable the
   * preview only while decoding this stored default. Other values use `Literal.sql`.
   */
  def existenceDefaultSQL(value: Expression): String = value match {
    case l: ExprLiteral if l.value == null || !needsDefaultSQL(l.dataType) => l.sql
    case ExprLiteral(v, dataType) => existenceDefaultSQL(v, dataType)
    case other => other.sql
  }

  private def existenceDefaultSQL(value: Any, dataType: DataType): String = {
    (value, dataType) match {
      case _ if value == null || !needsDefaultSQL(dataType) =>
        ExprLiteral(value, dataType).sql
      case (v: VariantVal, VariantType) =>
        val variant = new Variant(v.getValue, v.getMetadata)
        variantUuidSQL(variant).getOrElse(ExprLiteral(v).sql)
      case (micros: Long, TimestampType) =>
        s"TIMESTAMP '${TimestampFormatter.getFractionFormatter(ZoneOffset.UTC).format(micros)}Z'"
      case (nanos: TimestampNanosVal, t: TimestampLTZNanosType) =>
        val formatted =
          TimestampFormatter.getFractionFormatter(ZoneOffset.UTC).formatNanos(nanos, t.precision)
        s"TIMESTAMP_LTZ '${ExprLiteral.padToNanosPrecision(formatted, t.precision)}Z'"
      // Mirror Literal.sql's supported internal containers, but recurse through this
      // renderer so nested timestamps and VARIANT UUIDs also retain their meaning.
      case (array: GenericArrayData, ArrayType(elementType, _)) =>
        array.array.map(existenceDefaultSQL(_, elementType)).mkString("ARRAY(", ", ", ")")
      case (row: GenericInternalRow, structType: StructType) =>
        row.values.zip(structType.fields).map { case (v, field) =>
          s"'${field.name}', ${existenceDefaultSQL(v, field.dataType)}"
        }.mkString("NAMED_STRUCT(", ", ", ")")
      case (row: GenericInternalRow, objectType: SqlObjectType) =>
        row.values.zip(objectType.fields).map { case (v, field) =>
          s"${ExprLiteral(field.name).sql}, ${existenceDefaultSQL(v, field.dataType)}"
        }.mkString("OBJECT(", ", ", ")")
      case (map: ArrayBasedMapData, MapType(keyType, valueType, _)) =>
        (map.keyArray, map.valueArray) match {
          case (keys: GenericArrayData, values: GenericArrayData) =>
            keys.array.zip(values.array).map { case (k, v) =>
              s"${existenceDefaultSQL(k, keyType)}, ${existenceDefaultSQL(v, valueType)}"
            }.mkString("MAP(", ", ", ")")
          case _ => ExprLiteral(value, dataType).sql
        }
      case _ => ExprLiteral(value, dataType).sql
    }
  }

  private def needsDefaultSQL(dataType: DataType): Boolean = dataType.existsRecursively {
    case TimestampType | _: TimestampLTZNanosType | VariantType => true
    case _ => false
  }

  // A JSON round trip would change the type of a native UUID. Only rebuild containers on
  // paths to UUIDs, leaving ordinary VARIANT defaults in their existing PARSE_JSON form.
  private def variantUuidSQL(v: Variant): Option[String] = {
    def elements(values: IndexedSeq[Variant]): Option[String] = {
      val children = values.map(variantUuidSQL)
      if (children.forall(_.isEmpty)) return None
      Some(children.zip(values).map { case (sql, child) =>
        sql.getOrElse {
          val json = child.toJson(DateTimeUtils.getZoneId(conf.sessionLocalTimeZone))
          s"PARSE_JSON(${ExprLiteral(json).sql})"
        }
      }.mkString("ARRAY(", ", ", ")"))
    }

    v.getType match {
      case Type.UUID => Some(s"CAST(UUID '${v.getUuid}' AS VARIANT)")
      case Type.ARRAY =>
        elements(Vector.tabulate(v.arraySize())(v.getElementAtIndex))
          .map(array => s"CAST($array AS VARIANT)")
      case Type.OBJECT =>
        val fields = Vector.tabulate(v.objectSize())(v.getFieldAtIndex)
        elements(fields.map(_.value)).map { array =>
          val keys = fields.map(f => ExprLiteral(f.key).sql).mkString("ARRAY(", ", ", ")")
          s"VARIANT_FROM_ARRAYS($keys, $array)"
        }
      case _ => None
    }
  }

  /**
   * Returns an array of boolean values equal in size to the result of [[getExistenceDefaultValues]]
   * above, for convenience.
   */
  def getExistenceDefaultsBitmask(schema: StructType): Array[Boolean] = {
    Array.fill[Boolean](schema.length)(true)
  }

  /**
   * Resets the elements of the array initially returned from [[getExistenceDefaultsBitmask]] above,
   * given the result of [[existenceDefaultValues]] for the schema as `defaultValues`.
   * Afterwards, set element(s) to false before calling [[applyExistenceDefaultValuesToRow]] below.
   */
  def resetExistenceDefaultsBitmask(defaultValues: Array[Any], bitmask: Array[Boolean]): Unit = {
    for (i <- 0 until defaultValues.length) {
      bitmask(i) = (defaultValues(i) != null)
    }
  }

  /**
   * Updates a subset of columns in the row with default values from the metadata in the schema,
   * given the result of [[existenceDefaultValues]] for the schema as `existingValues`.
   */
  def applyExistenceDefaultValuesToRow(existingValues: Array[Any], row: InternalRow,
      bitmask: Array[Boolean]): Unit = {
    if (existingValues.exists(_ != null)) {
      for (i <- 0 until existingValues.length) {
        if (bitmask(i)) {
          row.update(i, existingValues(i))
        }
      }
    }
  }

  /** If any fields in a schema have default values, appends them to the result. */
  def getDescribeMetadata(schema: StructType): Seq[(String, String, String)] = {
    val rows = new ArrayBuffer[(String, String, String)]()
    if (schema.fields.exists(_.metadata.contains(CURRENT_DEFAULT_COLUMN_METADATA_KEY))) {
      rows.append(("", "", ""))
      rows.append(("# Column Default Values", "", ""))
      schema.foreach { column =>
        column.getCurrentDefaultValue().map { value =>
          rows.append((column.name, column.dataType.simpleString, value))
        }
      }
    }
    rows.toSeq
  }

  /** If any fields in a schema have default values, appends them to the result. */
  def getDescribeMetadata(cols: Array[Column]): Seq[(String, String, String)] = {
    cols.filter(_.defaultValue() != null).flatMap { col =>
      ("", "", "") :: ("# Column Default Values", "", "") ::
        (col.name, col.dataType.simpleString, col.defaultValue().getSql) :: Nil
    }.toSeq
  }

  /**
   * These define existence default values for the struct fields for efficiency purposes.
   * The caller should avoid using such methods in a loop for efficiency.
   */
  def existenceDefaultValues(schema: StructType): Array[Any] =
    getExistenceDefaultValues(schema)
  def existenceDefaultsBitmask(schema: StructType): Array[Boolean] =
    getExistenceDefaultsBitmask(schema)

  // Called to check default value expressions in the analyzed plan.
  def validateDefaultValueExpr(
      default: DefaultValueExpression,
      statement: String,
      colName: String,
      targetTypeOption: Option[DataType]): Unit = {
    if (default.containsPattern(PLAN_EXPRESSION)) {
      throw QueryCompilationErrors.defaultValuesMayNotContainSubQueryExpressions(
        statement, colName, default.originalSQL)
    }

    if (default.references.nonEmpty || default.exists(_.isInstanceOf[VariableReference])) {
      // Ideally we should let the rest of `CheckAnalysis` report errors about why the default
      // expression is unresolved. But we should report a better error here if the default
      // expression references columns, which means it's not a constant for sure.
      // Note that, session variable should be considered as non-constant as well.
      throw QueryCompilationErrors.defaultValueNotConstantError(
        statement, colName, default.originalSQL)
    }

    if (default.resolved) {
      targetTypeOption.foreach { targetType =>
        // Type coercion should have already run before this check, so types should match.
        if (!ColumnDefinition.isDefaultValueTypeMatched(default.child.dataType, targetType)) {
          throw QueryCompilationErrors.defaultValuesDataTypeError(
            statement, colName, default.originalSQL, targetType, default.child.dataType)
        }
      }
    } else {
      throw QueryCompilationErrors.defaultValuesUnresolvedExprError(
        statement, colName, default.originalSQL, null)
    }

    // Our analysis check passes here. We do not further inspect whether the
    // expression is `foldable` here, as the plan is not optimized yet.

    if (!default.deterministic) {
      throw QueryCompilationErrors.defaultValueNonDeterministicError(
        statement, colName, default.originalSQL)
    }
  }

  /**
   * This is an Analyzer for processing default column values using built-in functions only.
   */
  object DefaultColumnAnalyzer extends Analyzer(
    new DefaultCatalogManager(BuiltInFunctionCatalog, BuiltInFunctionCatalog.v1Catalog)) {
  }

  /**
   * This is an Optimizer for convert default column expressions to foldable literals.
   */
  object DefaultColumnOptimizer extends Optimizer(DefaultColumnAnalyzer.catalogManager)

  /**
   * Runs the finish-analysis rules on the plan of a default value and constant-folds it. A `With`,
   * which NULLIF and BETWEEN build, is not foldable, so it is folded first by `foldWiths`.
   */
  // TODO(SPARK-62491): A runtime error from folding escapes without the column name, here and in
  // V2 DDL, which folds a default in the optimizer. Wrap it in INVALID_DEFAULT_VALUE.
  private[sql] def finishAnalysisAndFold(plan: LogicalPlan): LogicalPlan =
    ConstantFolding(DefaultColumnOptimizer.FinishAnalysis(plan).mapExpressions(foldWiths))

  /**
   * `e` with each `With` folded as far as its definitions allow. Each foldable definition is
   * evaluated, and replaced by its value if that succeeds, so no definition is copied. When every
   * definition has a value, the values are substituted at the references, and a child that is then
   * foldable is evaluated to a literal. Whatever does not fold, or fails to evaluate, is left to
   * `ConstantFolding`, which evaluates a failing child's foldable parts again.
   */
  private def foldWiths(e: Expression): Expression = e match {
    // `ConstantFolding` evaluates a foldable expression whole, and `typeof` reads only the type of
    // its argument, so a `With` under a foldable expression is left to it.
    case _ if !e.containsPattern(WITH_EXPRESSION) || e.foldable => e
    case w: With => foldWith(w.mapChildren(foldWiths).asInstanceOf[With])
    case _ => e.mapChildren(foldWiths)
  }

  private def foldWith(w: With): Expression = {
    val defs = w.defs.map {
      case d if d.child.foldable && !d.child.isInstanceOf[ExprLiteral] =>
        Try(ConstantFolding.evalToLiteral(d.child)).map(v => d.withNewChildren(Seq(v)))
          .getOrElse(d)
      case d => d
    }
    val values = defs.collect { case CommonExpressionDef(v: ExprLiteral, id) => id -> v }.toMap
    val folded = if (values.size < defs.length) None else {
      val child = w.child.transformWithPruning(_.containsPattern(COMMON_EXPR_REF)) {
        case ref: CommonExpressionRef if values.contains(ref.id) => values(ref.id)
      }
      if (child.foldable) Try(ConstantFolding.evalToLiteral(child)).toOption else None
    }
    // `withNewChildren` rebuilds the references of a definition whose nullability changed.
    folded.getOrElse(w.withNewChildren(w.child +: defs))
  }

  /**
   * This is a FunctionCatalog for performing analysis using built-in functions only. It is a helper
   * for the DefaultColumnAnalyzer above.
   */
  object BuiltInFunctionCatalog extends FunctionCatalog {
    val v1Catalog = new SessionCatalog(
      new InMemoryCatalog, FunctionRegistry.builtin, TableFunctionRegistry.builtin) {
      override def createDatabase(
          dbDefinition: CatalogDatabase, ignoreIfExists: Boolean): Unit = {}
    }
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
    override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {}
    override def name(): String = CatalogManager.SESSION_CATALOG_NAME
    override def listFunctions(namespace: Array[String]): Array[Identifier] = {
      throw SparkUnsupportedOperationException()
    }
    override def loadFunction(ident: Identifier): UnboundFunction = {
      v1Catalog.loadPersistentScalarFunction(ident.asFunctionIdentifier)
    }
    override def functionExists(ident: Identifier): Boolean = {
      v1Catalog.isPersistentFunction(ident.asFunctionIdentifier)
    }
  }
}
