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
package org.apache.spark.sql.execution.datasources.v2.jdbc

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{JOIN_CONDITION, JOIN_TYPE, SCHEMA, SQL_TEXT}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.V2ExpressionUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.expressions.{Expression, FieldReference, GeneralScalarExpression, SortOrder}
import org.apache.spark.sql.connector.expressions.aggregate.{AggregateFunc, Aggregation, Avg, Sum}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.join.JoinType
import org.apache.spark.sql.connector.read.{SampleMethod, ScanBuilder, SupportsPushDownAggregates, SupportsPushDownJoin, SupportsPushDownLimit, SupportsPushDownOffset, SupportsPushDownRequiredColumns, SupportsPushDownTableSample, SupportsPushDownTopN, SupportsPushDownV2Filters}
import org.apache.spark.sql.execution.datasources.PartitioningUtils
import org.apache.spark.sql.execution.datasources.jdbc.{JDBCDatabaseMetadata, JDBCOptions, JDBCPartition, JDBCRDD, JDBCRelation, JdbcUtils}
import org.apache.spark.sql.execution.datasources.v2.TableSampleInfo
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.jdbc.{JdbcDialects, JdbcSQLQueryBuilder, JoinPushdownAliasGenerator}
import org.apache.spark.sql.types.{ByteType, DataType, IntegerType, LongType, ShortType, StructType}

case class JDBCScanBuilder(
    session: SparkSession,
    schema: StructType,
    var jdbcOptions: JDBCOptions,
    additionalMetrics: Map[String, SQLMetric] = Map(),
    databaseMetadata: Option[JDBCDatabaseMetadata] = None)
  extends ScanBuilder
    with SupportsPushDownV2Filters
    with SupportsPushDownRequiredColumns
    with SupportsPushDownAggregates
    with SupportsPushDownLimit
    with SupportsPushDownOffset
    with SupportsPushDownTableSample
    with SupportsPushDownTopN
    with SupportsPushDownJoin
    with Logging {

  private val dialect = JdbcDialects.get(jdbcOptions.url)

  private val isCaseSensitive = session.sessionState.conf.caseSensitiveAnalysis

  private var pushedPredicate = Array.empty[Predicate]

  private var finalSchema = schema

  private var tableSampleClause: Option[String] = None

  private var pushedLimit = 0

  private var pushedOffset = 0

  private var sortOrders: Array[String] = Array.empty[String]

  private def containsUnsupportedCharPad(expr: Expression): Boolean = {
    if (dialect.isSupportedFunction(CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING)) {
      false
    } else {
      def walk(e: Expression): Boolean = e match {
        case g: GeneralScalarExpression
            if g.name() == CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING => true
        case _ => Option(e.children()).exists(_.exists(walk))
      }
      walk(expr)
    }
  }

  // Compiles under the legacy cast conf value the scan's tasks use.
  // TODO: the hour, minute or second of a TIMESTAMP is zone-dependent too, but is still pushed.
  private def compile(expr: Expression): Option[String] =
    JdbcUtils.withLegacyIntegralCastPushdown(jdbcOptions.legacyIntegralCastPushdown) {
      JdbcUtils.withLegacyBooleanInPushdown(jdbcOptions) {
        JdbcUtils.withTimestampPushdown(jdbcOptions)(dialect.compileExpression(expr))
      }
    }

  override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
    if (jdbcOptions.pushDownPredicate) {
      val (unsupportedCharPad, rest) = predicates.partition(containsUnsupportedCharPad)
      val (pushed, unSupported) = rest.partition(compile(_).isDefined)
      this.pushedPredicate = pushed
      unSupported ++ unsupportedCharPad
    } else {
      predicates
    }
  }

  override def pushedPredicates(): Array[Predicate] = pushedPredicate

  private var pushedAggregateList: Array[String] = Array()

  private var pushedGroupBys: Option[Array[String]] = None

  private var pushedAggregation: Option[Aggregation] = None

  override def supportCompletePushDown(aggregation: Aggregation): Boolean = {
    lazy val fieldNames = aggregation.groupByExpressions()(0) match {
      case field: FieldReference => field.fieldNames
      case _ => Array.empty[String]
    }
    jdbcOptions.numPartitions.map(_ == 1).getOrElse(true) ||
      (aggregation.groupByExpressions().length == 1 && fieldNames.length == 1 &&
        jdbcOptions.partitionColumn.exists(fieldNames(0).equalsIgnoreCase(_)))
  }

  override def pushAggregation(aggregation: Aggregation): Boolean = {
    if (!jdbcOptions.pushDownAggregate) return false
    if (aggregation.aggregateExpressions.exists(containsUnsupportedCharPad) ||
        aggregation.groupByExpressions.exists(containsUnsupportedCharPad)) {
      return false
    }

    val compiledAggs = aggregation.aggregateExpressions.flatMap(compile)
    if (compiledAggs.length != aggregation.aggregateExpressions.length) return false

    val compiledGroupBys = aggregation.groupByExpressions.flatMap(compile)
    if (compiledGroupBys.length != aggregation.groupByExpressions.length) return false

    // The column names here are already quoted and can be used to build sql string directly.
    // e.g. "DEPT","NAME",MAX("SALARY"),MIN("BONUS") =>
    // SELECT "DEPT","NAME",MAX("SALARY"),MIN("BONUS") FROM "test"."employee"
    //   GROUP BY "DEPT", "NAME"
    val selectList = compiledGroupBys ++ compiledAggs
    val groupByClause = if (compiledGroupBys.isEmpty) {
      ""
    } else {
      "GROUP BY " + compiledGroupBys.mkString(",")
    }

    val aggQuery = jdbcOptions.prepareQuery +
      s"SELECT ${selectList.mkString(",")} FROM ${jdbcOptions.tableOrQuery} " +
      s"WHERE 1=0 $groupByClause"
    try {
      val outputSchema = JDBCRDD.getQueryOutputSchema(aggQuery, jdbcOptions, dialect)
      val aggResultTypes = outputSchema.fields.drop(compiledGroupBys.length).map(_.dataType)
      val hasNarrowerResult = aggregation.aggregateExpressions.zip(aggResultTypes).exists {
        case (agg, dataType) => isNarrowerThanSparkResult(agg, dataType)
      }
      if (hasNarrowerResult) {
        false
      } else {
        finalSchema = outputSchema
        pushedAggregateList = selectList
        pushedGroupBys = Some(compiledGroupBys)
        pushedAggregation = Some(aggregation)
        true
      }
    } catch {
      case NonFatal(e) =>
        logError("Failed to push down aggregation to JDBC", e)
        false
    }
  }

  // Some databases (e.g. SQL Server, Db2) compute AVG over integers as an integer and SUM over
  // INT as INT, so the result is truncated or overflows where Spark returns DOUBLE and BIGINT.
  private def isNarrowerThanSparkResult(agg: AggregateFunc, remoteType: DataType): Boolean =
    (agg, remoteType) match {
      case (_: Avg, ByteType | ShortType | IntegerType | LongType) => true
      case (_: Sum, ByteType | ShortType | IntegerType) => true
      case _ => false
    }

  // TODO: currently we check that all the options are same (besides dbtable and query options).
  // That is too strict, so in the future we should relax this check by asserting only specific
  // options are some (e.g. host, port, username, password, database...).
  // Also, we need to check if join is done on 2 tables from 2 different databases within same
  // host. These shouldn't be allowed.
  override def isOtherSideCompatibleForJoin(other: SupportsPushDownJoin): Boolean = {
    if (!jdbcOptions.pushDownJoin ||
        !dialect.supportsJoin ||
        !other.isInstanceOf[JDBCScanBuilder]) {
      return false
    }

    val filteredJDBCOptions = jdbcOptions.parameters -
      JDBCOptions.JDBC_TABLE_NAME -
      JDBCOptions.JDBC_QUERY_STRING

    val otherSideFilteredJDBCOptions = other.asInstanceOf[JDBCScanBuilder].jdbcOptions.parameters -
      JDBCOptions.JDBC_TABLE_NAME -
      JDBCOptions.JDBC_QUERY_STRING

    filteredJDBCOptions == otherSideFilteredJDBCOptions
  }

  /**
   * Helper method to calculate StructType based on the SupportsPushDownJoin.ColumnWithAlias and
   * the given schema.
   *
   * If ColumnWithAlias object has defined alias, new field with new name being equal to alias
   * should be returned. Otherwise, original field is returned.
   */
  private def calculateJoinOutputSchema(
      columnsWithAliases: Array[SupportsPushDownJoin.ColumnWithAlias],
      schema: StructType): StructType = {
    var newSchema = StructType(Seq())
    columnsWithAliases.foreach { columnWithAlias =>
      val colName = columnWithAlias.colName()
      val alias = columnWithAlias.alias()
      val field = schema(colName)

      if (alias == null) {
        newSchema = newSchema.add(field)
      } else {
        newSchema = newSchema.add(alias, field.dataType, field.nullable, field.metadata)
      }
    }

    newSchema
  }

  override def pushDownJoin(
      other: SupportsPushDownJoin,
      joinType: JoinType,
      leftSideRequiredColumnsWithAliases: Array[SupportsPushDownJoin.ColumnWithAlias],
      rightSideRequiredColumnsWithAliases: Array[SupportsPushDownJoin.ColumnWithAlias],
      condition: Predicate ): Boolean = {
    if (!jdbcOptions.pushDownJoin || !dialect.supportsJoin) {
      return false
    }

    // Join pushdown uses the query option, which cannot be combined with partitionColumn.
    if (jdbcOptions.partitionColumn.isDefined) {
      logDebug("Skipping JDBC join pushdown because partitionColumn is defined.")
      return false
    }

    val joinTypeStringOption = joinType match {
      case JoinType.INNER_JOIN => Some("INNER JOIN")
      case JoinType.LEFT_OUTER_JOIN => Some("LEFT JOIN")
      case JoinType.RIGHT_OUTER_JOIN => Some("RIGHT JOIN")
      case _ => None
    }
    if (!joinTypeStringOption.isDefined) {
      logError(log"Failed to push down join to JDBC due to unsupported join type " +
        log"${MDC(JOIN_TYPE, joinType)}")
      return false
    }

    if (containsUnsupportedCharPad(condition)) {
      return false
    }

    val compiledCondition = compile(condition)
    if (!compiledCondition.isDefined) {
      logError(log"Failed to push down join to JDBC due to unsupported join condition " +
        log"${MDC(JOIN_CONDITION, condition)}")
      return false
    }

    val otherJdbcScanBuilder = other.asInstanceOf[JDBCScanBuilder]

    // requiredSchema will become the finalSchema of this JDBCScanBuilder
    var requiredSchema = StructType(Seq())
    requiredSchema = calculateJoinOutputSchema(leftSideRequiredColumnsWithAliases, finalSchema)
    requiredSchema = requiredSchema.merge(
      calculateJoinOutputSchema(
        rightSideRequiredColumnsWithAliases,
        otherJdbcScanBuilder.finalSchema
      )
    )

    val joinOutputColumns = requiredSchema.fields.map(f => dialect.quoteIdentifier(f.name))
    val conditionString = compiledCondition.get

    // Get left side and right side of join sql query builders and recursively build them when
    // crafting join sql query.
    val leftSideJdbcSQLBuilder = JdbcUtils.withTimestampPushdown(jdbcOptions)(
      getJoinPushdownJdbcSQLBuilder(leftSideRequiredColumnsWithAliases))
    val otherSideJdbcSQLBuilder = JdbcUtils.withTimestampPushdown(otherJdbcScanBuilder.jdbcOptions)(
      otherJdbcScanBuilder.getJoinPushdownJdbcSQLBuilder(rightSideRequiredColumnsWithAliases))

    val joinQuery = dialect
      .getJdbcSQLQueryBuilder(jdbcOptions)
      .withJoin(
        leftSideJdbcSQLBuilder,
        otherSideJdbcSQLBuilder,
        JoinPushdownAliasGenerator.getSubqueryQualifier,
        JoinPushdownAliasGenerator.getSubqueryQualifier,
        joinOutputColumns,
        joinTypeStringOption.get,
        conditionString
      )
      .build()

    val newJdbcOptionsMap = jdbcOptions.parameters.originalMap +
      (JDBCOptions.JDBC_QUERY_STRING -> joinQuery) - JDBCOptions.JDBC_TABLE_NAME
    val newJdbcOptions = new JDBCOptions(newJdbcOptionsMap)

    if (session.sessionState.conf.dataSourceV2JoinPushdownValidation) {
      if (!dialect.canValidateJoin(newJdbcOptions)) return false
      dialect.getJoinValidationQuery(newJdbcOptions.tableOrQuery) match {
        case Some(query) =>
          val validationQuery = newJdbcOptions.prepareQuery + query
          try {
            JDBCRDD.getQueryOutputSchema(validationQuery, newJdbcOptions, dialect)
          } catch {
            case NonFatal(e) =>
              logWarning(log"Validation of the pushed-down join failed; running it in Spark. " +
                log"Validation query: ${MDC(SQL_TEXT, validationQuery)}", e)
              return false
          }
        case None =>
      }
    }

    jdbcOptions = newJdbcOptions
    finalSchema = requiredSchema
    logInfo(log"Updated JDBC schema due to join pushdown. " +
      log"New schema: ${MDC(SCHEMA, finalSchema.toDDL)}")

    // We need to reset the pushedPredicate because it has already been consumed in previously
    // crafted SQL query.
    pushedPredicate = Array.empty[Predicate]
    // Table sample is pushed down already as well, so we need to reset it to None to not push it
    // down again when join pushdown is triggered again on this JDBCScanBuilder.
    tableSampleClause = None

    true
  }

  def getJoinPushdownJdbcSQLBuilder(
      columnsWithAliases: Array[SupportsPushDownJoin.ColumnWithAlias]): JdbcSQLQueryBuilder = {
    val quotedColumns = columnsWithAliases.map(col => dialect.quoteIdentifier(col.colName()))
    val quotedAliases = columnsWithAliases
      .map(col => Option(col.alias()).map(dialect.quoteIdentifier))

    val builder = JdbcUtils.withLegacyIntegralCastPushdown(jdbcOptions.legacyIntegralCastPushdown) {
      JdbcUtils.withLegacyBooleanInPushdown(jdbcOptions) {
        dialect
          .getJdbcSQLQueryBuilder(jdbcOptions)
          .withPredicates(pushedPredicate, JDBCPartition(whereClause = null, idx = 1))
          .withAliasedColumns(quotedColumns, quotedAliases)
      }
    }

    tableSampleClause.foreach(builder.withTableSampleClause)
    builder
  }

  override def pushTableSample(
      lowerBound: Double,
      upperBound: Double,
      withReplacement: Boolean,
      seed: Long,
      sampleMethod: SampleMethod): Boolean = {
    if (jdbcOptions.pushDownTableSample) {
      val sample = TableSampleInfo(
        lowerBound, upperBound, withReplacement, seed, V2ExpressionUtils.toCatalyst(sampleMethod))
      this.tableSampleClause = dialect.compileTableSample(sample)
      return this.tableSampleClause.isDefined
    }
    false
  }

  override def pushLimit(limit: Int): Boolean = {
    if (jdbcOptions.pushDownLimit && dialect.supportsLimit) {
      pushedLimit = limit
      return true
    }
    false
  }

  override def pushOffset(offset: Int): Boolean = {
    if (jdbcOptions.pushDownOffset && !isPartiallyPushed && dialect.supportsOffset) {
      // Spark pushes down LIMIT first, then OFFSET. In SQL statements, OFFSET is applied before
      // LIMIT. Here we need to adjust the LIMIT value to match SQL statements.
      if (pushedLimit > 0) {
        pushedLimit = pushedLimit - offset
      }
      pushedOffset = offset
      return true
    }
    false
  }

  override def pushTopN(orders: Array[SortOrder], limit: Int): Boolean = {
    if (jdbcOptions.pushDownLimit) {
      if (orders.exists(containsUnsupportedCharPad)) return false
      if (!dialect.supportsTopN(orders, pushedAggregation)) return false
      val compiledOrders = orders.flatMap(compile)
      if (orders.length != compiledOrders.length) return false
      pushedLimit = limit
      sortOrders = compiledOrders
      return true
    }
    false
  }

  override def isPartiallyPushed(): Boolean = jdbcOptions.numPartitions.map(_ > 1).getOrElse(false)

  override def pruneColumns(requiredSchema: StructType): Unit = {
    // JDBC doesn't support nested column pruning.
    // TODO (SPARK-32593): JDBC support nested column and nested column pruning.
    val requiredCols = requiredSchema.fields.map(PartitioningUtils.getColName(_, isCaseSensitive))
      .toSet
    val fields = schema.fields.filter { field =>
      val colName = PartitioningUtils.getColName(field, isCaseSensitive)
      requiredCols.contains(colName)
    }
    finalSchema = StructType(fields)
  }

  override def build(): JDBCScan = {
    val resolver = session.sessionState.conf.resolver
    val timeZoneId = session.sessionState.conf.sessionLocalTimeZone
    val parts = JDBCRelation.columnPartition(schema, resolver, timeZoneId, jdbcOptions)

    // the `finalSchema` is either pruned in pushAggregation (if aggregates are
    // pushed down), or pruned in pruneColumns (in regular column pruning). These
    // two are mutual exclusive.
    // For aggregate push down case, we want to pass down the quoted column lists such as
    // "DEPT","NAME",MAX("SALARY"),MIN("BONUS"), instead of getting column names from
    // prunedSchema and quote them (will become "MAX(SALARY)", "MIN(BONUS)" and can't
    // be used in sql string.
    JDBCScan(JDBCRelation(schema, parts, jdbcOptions, additionalMetrics)(session, databaseMetadata),
      finalSchema, pushedPredicate, pushedAggregateList, pushedGroupBys,
      tableSampleClause, pushedLimit, sortOrders, pushedOffset)
  }

}
