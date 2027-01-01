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

package org.apache.spark.sql.jdbc

import java.sql.SQLException
import java.time.Instant
import java.util.Locale

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.analysis.NonEmptyNamespaceException
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.expressions.{Cast => V2Cast, Expression, Literal, NamedReference, NullOrdering, SortDirection}
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, AlwaysTrue, Predicate}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.datasources.jdbc.{JDBCOptions, JdbcUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.jdbc.MsSqlServerDialect.{GEOGRAPHY, GEOMETRY, JSON}
import org.apache.spark.sql.types._


private case class MsSqlServerDialect() extends JdbcDialect with NoLegacyJDBCError {
  override def canHandle(url: String): Boolean =
    url.toLowerCase(Locale.ROOT).startsWith("jdbc:sqlserver")

  override def isObjectNotFoundException(e: SQLException): Boolean = {
    e.getErrorCode == 208
  }

  // Microsoft SQL Server does not have the boolean type.
  // Compile the boolean value to the bit data type instead.
  // scalastyle:off line.size.limit
  // See https://docs.microsoft.com/en-us/sql/t-sql/data-types/data-types-transact-sql?view=sql-server-ver15
  // scalastyle:on line.size.limit
  override def compileValue(value: Any): Any = value match {
    case booleanValue: Boolean => if (booleanValue) 1 else 0
    case binaryValue: Array[Byte] => binaryValue.map("%02X".format(_)).mkString("0x", "", "")
    // datetimeoffset reads zoneless text as UTC and datetime2 as JVM wall clock; the literal
    // cannot tell them apart, so keep the session-zone text.
    case instantValue: Instant => compileInstantInSessionZone(instantValue)
    case other => super.compileValue(other)
  }

  // scalastyle:off line.size.limit
  // See https://docs.microsoft.com/en-us/sql/t-sql/functions/aggregate-functions-transact-sql?view=sql-server-ver15
  // scalastyle:on line.size.limit
  private val supportedAggregateFunctions = Set("MAX", "MIN", "SUM", "COUNT", "AVG",
    "VAR_POP", "VAR_SAMP", "STDDEV_POP", "STDDEV_SAMP")
  private val supportedStringFunctions =
    Set("RPAD", "LPAD", CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING)
  private val supportedFunctions = supportedAggregateFunctions ++ supportedStringFunctions

  override def isSupportedFunction(funcName: String): Boolean =
    supportedFunctions.contains(funcName)

  // SQL Server rounds MONEY and SMALLMONEY (read as DECIMAL) when casting to an integral type, but
  // truncates FLOAT and REAL. ROUND with a nonzero third argument truncates instead.
  override def truncateFractionalValue(expr: String, from: NumericType): Option[String] =
    from match {
      case _: DecimalType => Some(s"ROUND($expr, 0, 1)")
      case _ => Some(expr)
    }

  class MsSqlServerSQLBuilder extends JDBCSQLBuilder {
    override protected def predicateToIntSQL(input: String): String =
      "IIF(" + input + ", 1, 0)"

    // IIF(p, 1, 0) turns an UNKNOWN p into 0, so a value holding an IN with a predicate operand is
    // left to Spark. TODO: render p as CASE WHEN p THEN 1 WHEN NOT (p) THEN 0 END to push these.
    override protected def inputToSQLNoBool(input: Expression): String = input match {
      case p: Predicate if booleanInAsBit && hasInWithPredicateOperand(p) => visitUnexpectedExpr(p)
      case _ => super.inputToSQLNoBool(input)
    }

    // Read once, so every guard of one compilation sees the same value.
    private val booleanInAsBit = !JdbcUtils.legacyBooleanInPushdown

    // Matches an IN with any predicate operand, boolean literals included (they are predicates).
    private def hasInWithPredicateOperand(e: Expression): Boolean = e match {
      case p: Predicate if p.name() == "IN" && p.children().exists(_.isInstanceOf[Predicate]) =>
        true
      case _ => e.children().exists(hasInWithPredicateOperand)
    }

    override def visitSortOrder(
        sortKey: String, sortDirection: SortDirection, nullOrdering: NullOrdering): String = {
      (sortDirection, nullOrdering) match {
        case (SortDirection.ASCENDING, NullOrdering.NULLS_FIRST) =>
          s"$sortKey $sortDirection"
        case (SortDirection.ASCENDING, NullOrdering.NULLS_LAST) =>
          s"CASE WHEN $sortKey IS NULL THEN 1 ELSE 0 END, $sortKey $sortDirection"
        case (SortDirection.DESCENDING, NullOrdering.NULLS_FIRST) =>
          s"CASE WHEN $sortKey IS NULL THEN 0 ELSE 1 END, $sortKey $sortDirection"
        case (SortDirection.DESCENDING, NullOrdering.NULLS_LAST) =>
          s"$sortKey $sortDirection"
      }
    }

    override def dialectFunctionName(funcName: String): String = funcName match {
      case "VAR_POP" => "VARP"
      case "VAR_SAMP" => "VAR"
      case "STDDEV_POP" => "STDEVP"
      case "STDDEV_SAMP" => "STDEV"
      case _ => super.dialectFunctionName(funcName)
    }

    // MsSqlServer converts a value to NVARCHAR the way Spark's CAST(x AS STRING) does only for
    // integral, DATE and string sources, and for decimal columns with a scale from 0 to 6. Others
    // render differently, for example FLOAT and REAL with at most 6 significant digits
    // (123.456789 -> '123.457', 1234567.0 -> '1.23457e+006'), BIT as '1' or '0', DATETIME as
    // 'Jan  1 2024 12:00AM' and VARBINARY bytes as UTF-16 text, so a pushed cast from them would
    // compare different strings than Spark.
    // TODO: some expressions over a refused cast do not depend on its rendering and could still
    // be pushed: IS [NOT] NULL as the null check on the cast's input, COUNT as COUNT of the
    // input, and a BOOLEAN-to-STRING cast used as a grouping or sort key as
    // CASE WHEN b = 1 THEN 'true' WHEN b = 0 THEN 'false' END. Comparisons must stay refused.
    override def visitCast(expr: String, exprDataType: DataType, dataType: DataType): String = {
      (exprDataType, dataType) match {
        // A decimal is cast to Spark's DECIMAL(p, s) first, because MONEY and SMALLMONEY columns,
        // which Spark reads as decimals, would otherwise be printed with 2 fractional digits.
        case (d: DecimalType, _: StringType) if rendersDecimalAsSpark(d) =>
          super.visitCast(s"CAST($expr AS DECIMAL(${d.precision},${d.scale}))", d, dataType)
        case (_, _: StringType) if !rendersCastToStringAsSpark(exprDataType) =>
          throw new UnsupportedOperationException(
            s"Cannot push down CAST from ${exprDataType.sql} to ${dataType.sql}")
        case _ => super.visitCast(expr, exprDataType, dataType)
      }
    }

    private def rendersCastToStringAsSpark(from: DataType): Boolean = from match {
      case ByteType | ShortType | IntegerType | LongType | DateType => true
      case _: StringType => true
      case _ => false
    }

    // With ANSI mode off, Spark can print decimals with a scale above 6 in exponent notation,
    // such as a DECIMAL(20,10) zero as '0E-10', and the V2 Cast does not say which mode Spark
    // uses, so they are not pushed.
    // TODO: carry the cast's eval mode into the V2 Cast, so that ANSI-mode casts from these
    // decimals can be pushed again.
    private def rendersDecimalAsSpark(d: DecimalType): Boolean = d.scale >= 0 && d.scale <= 6

    override def visitSQLFunction(funcName: String, inputs: Array[String]): String =
      funcName match {
        case "RPAD" =>
          val Array(str, len, pad) = inputs
          s"LEFT(CONCAT($str, REPLICATE($pad, $len)), $len)"
        case "LPAD" =>
          val Array(str, len, pad) = inputs
          s"RIGHT(CONCAT(REPLICATE($pad, $len), $str), $len)"
        case _ => super.visitSQLFunction(funcName, inputs)
      }

    // MsSqlServer has no boolean type: a predicate (comparison, IN, AND/OR/NOT, LIKE-family, ...)
    // cannot appear as a value. IS NULL / IS NOT NULL over any predicate operand is rejected so
    // Spark evaluates it locally. Rewriting the operand to a bit value (predicateToIntSQL) is not
    // an option because IIF(p, 1, 0) is never NULL, which would change the result. Non-predicate
    // operands such as arithmetic are still pushed down.
    // Binary comparisons themselves are pushed down via inputToSQLNoBool, which rewrites any
    // boolean sub-expressions into bit-typed equivalents.
    override def build(expr: Expression): String = {
      expr match {
        case e: Predicate => e.name() match {
          case "IS_NULL" | "IS_NOT_NULL" if e.children().head.isInstanceOf[Predicate] =>
            visitUnexpectedExpr(expr)
          // SQL Server rejects `f IN ((1 = 1), (1 = 0))`, so boolean literals compile as 1 and 0.
          // An IN that also has an operand other than a column or literal is left to Spark.
          case "IN" if booleanInAsBit && e.children().exists(_.isInstanceOf[Predicate]) =>
            def operand(o: Expression, compile: Expression => String): String = o match {
              case _: AlwaysTrue => "1"
              case _: AlwaysFalse => "0"
              case _: NamedReference | _: Literal[_] => compile(o)
              case _ => visitUnexpectedExpr(expr)
            }
            visitIn(operand(e.children().head, visitIsNullOperand),
              e.children().tail.map(operand(_, build)).toList.asJava)
          case "=" | "<>" | "<=>" | "<" | "<=" | ">" | ">=" =>
            val Array(l, r) = e.children().map(inputToSQLNoBool)
            visitBinaryComparison(e.name(), l, r)
          // A predicate result becomes IIF(p, 1, 0), which turns UNKNOWN into 0, so a CASE that
          // holds an IN with a predicate operand and has such a result is left to Spark.
          case "CASE_WHEN" if booleanInAsBit && hasInWithPredicateOperand(e) &&
              e.children().grouped(2).map(_.last).exists(r => r.isInstanceOf[Predicate] &&
                !r.isInstanceOf[AlwaysTrue] && !r.isInstanceOf[AlwaysFalse]) =>
            visitUnexpectedExpr(expr)
          case "CASE_WHEN" =>
            // Since MsSqlServer cannot handle boolean expressions inside
            // a CASE WHEN, it is necessary to convert those to another
            // CASE WHEN expression that will return 1 or 0 depending on
            // the result.
            // Example:
            // In:  ... CASE WHEN a = b THEN c = d ... END
            // Out: ... CASE WHEN a = b THEN CASE WHEN c = d THEN 1 ELSE 0 END ... END = 1
            val stringArray = e.children().grouped(2).flatMap {
              case Array(whenExpression, thenExpression) =>
                Array(inputToSQL(whenExpression), inputToSQLNoBool(thenExpression))
              case Array(elseExpression) =>
                Array(inputToSQLNoBool(elseExpression))
            }.toArray

            visitCaseWhen(stringArray) + " = 1"
          case _ => super.build(expr)
        }
        // MsSqlServer types decimal arithmetic by its own precision and scale rules, so the
        // text of a computed decimal can differ from Spark's (3 + 0.5 over DECIMAL(38,0) and
        // DECIMAL(38,6) prints '4'). Only decimal columns are cast to a string remotely.
        case c: V2Cast if c.dataType().isInstanceOf[StringType] &&
            c.expressionDataType().isInstanceOf[DecimalType] &&
            !c.expression().isInstanceOf[NamedReference] =>
          visitUnexpectedExpr(expr)
        case _ => super.build(expr)
      }
    }
  }

  override def compileExpression(expr: Expression): Option[String] = {
    val msSqlServerSQLBuilder = new MsSqlServerSQLBuilder()
    try {
      Some(msSqlServerSQLBuilder.build(expr))
    } catch {
      case NonFatal(e) =>
        logWarning("Error occurs while compiling V2 expression", e)
        None
    }
  }

  override def getCatalystType(
      sqlType: Int, typeName: String, size: Int, md: MetadataBuilder): Option[DataType] = {
    sqlType match {
      case _ if typeName.contains("datetimeoffset") =>
        if (SQLConf.get.legacyMsSqlServerDatetimeOffsetMappingEnabled) {
          Some(StringType)
        } else {
          Some(TimestampType)
        }
      case java.sql.Types.SMALLINT | java.sql.Types.TINYINT
          if !SQLConf.get.legacyMsSqlServerNumericMappingEnabled =>
        // Data range of TINYINT is 0-255 so it needs to be stored in ShortType.
        // Reference doc: https://learn.microsoft.com/en-us/sql/t-sql/data-types
        Some(ShortType)
      case java.sql.Types.REAL if !SQLConf.get.legacyMsSqlServerNumericMappingEnabled =>
        Some(FloatType)
      case GEOMETRY | GEOGRAPHY => Some(BinaryType)
      case JSON => Some(StringType)
      case _ => None
    }
  }

  override def getJDBCType(dt: DataType): Option[JdbcType] = dt match {
    case TimestampType => Some(JdbcType("DATETIME", java.sql.Types.TIMESTAMP))
    case TimestampNTZType => Some(JdbcType("DATETIME", java.sql.Types.TIMESTAMP))
    case StringType => Some(JdbcType("NVARCHAR(MAX)", java.sql.Types.NVARCHAR))
    case BooleanType => Some(JdbcType("BIT", java.sql.Types.BIT))
    case BinaryType => Some(JdbcType("VARBINARY(MAX)", java.sql.Types.VARBINARY))
    case ShortType if !SQLConf.get.legacyMsSqlServerNumericMappingEnabled =>
      Some(JdbcType("SMALLINT", java.sql.Types.SMALLINT))
    case ByteType => Some(JdbcType("SMALLINT", java.sql.Types.TINYINT))
    case _ => None
  }

  override def isCascadingTruncateTable(): Option[Boolean] = Some(false)

  // scalastyle:off line.size.limit
  // See https://docs.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-rename-transact-sql?view=sql-server-ver15
  // scalastyle:on line.size.limit
  override def renameTable(oldTable: Identifier, newTable: Identifier): String = {
    s"EXEC sp_rename ${getFullyQualifiedQuotedTableName(oldTable)}, " +
      s"${getFullyQualifiedQuotedTableName(newTable)}"
  }

  // scalastyle:off line.size.limit
  // see https://docs.microsoft.com/en-us/sql/relational-databases/tables/add-columns-to-a-table-database-engine?view=sql-server-ver15
  // scalastyle:on line.size.limit
  override def getAddColumnQuery(
      tableName: String,
      columnName: String,
      dataType: String): String = {
    s"ALTER TABLE $tableName ADD ${quoteIdentifier(columnName)} $dataType"
  }

  // scalastyle:off line.size.limit
  // See https://docs.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-rename-transact-sql?view=sql-server-ver15
  // scalastyle:on line.size.limit
  override def getRenameColumnQuery(
      tableName: String,
      columnName: String,
      newName: String,
      dbMajorVersion: Int): String = {
    // sp_rename takes @objname as a string value rather than at identifier position, so the
    // qualified "table.column" name needs both layers: quoteIdentifier for the identifier that
    // sp_rename itself parses out of the string, and escapeSql for the string literal carrying
    // it. escapeSql only doubles the single quote, so the generated text is unchanged for any
    // name that does not contain one.
    val objName = escapeSql(s"$tableName.${quoteIdentifier(columnName)}")
    s"EXEC sp_rename '$objName', ${quoteIdentifier(newName)}, 'COLUMN'"
  }

  // scalastyle:off line.size.limit
  // see https://docs.microsoft.com/en-us/sql/t-sql/statements/alter-table-transact-sql?view=sql-server-ver15
  // scalastyle:on line.size.limit
  // require to have column data type to change the column nullability
  // ALTER TABLE tbl_name ALTER COLUMN col_name datatype [NULL | NOT NULL]
  // column_definition:
  //    data_type [NOT NULL | NULL]
  // We don't have column data type here, so we throw Exception for now
  override def getUpdateColumnNullabilityQuery(
      tableName: String,
      columnName: String,
      isNullable: Boolean): String = {
    throw QueryExecutionErrors.unsupportedUpdateColumnNullabilityError()
  }

  // scalastyle:off line.size.limit
  // https://docs.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-addextendedproperty-transact-sql?redirectedfrom=MSDN&view=sql-server-ver15
  // scalastyle:on line.size.limit
  // need to use the stored procedure called sp_addextendedproperty to add comments to tables
  override def getTableCommentQuery(table: String, comment: String): String = {
    throw QueryExecutionErrors.commentOnTableUnsupportedError()
  }

  override def getLimitClause(limit: Integer): String = {
    if (limit > 0) s"TOP ($limit)" else ""
  }

  override def classifyException(
      e: Throwable,
      condition: String,
      messageParameters: Map[String, String],
      description: String,
      isRuntime: Boolean): Throwable with SparkThrowable = {
    e match {
      case sqlException: SQLException =>
        sqlException.getErrorCode match {
          case 3729 =>
            throw NonEmptyNamespaceException(
              namespace = messageParameters.get("namespace").toArray,
              details = sqlException.getMessage,
              cause = Some(e))
           case 15335 if condition == "FAILED_JDBC.RENAME_TABLE" =>
             val newTable = messageParameters("newName")
             throw QueryCompilationErrors.tableAlreadyExistsError(newTable)
          case _ =>
            super.classifyException(e, condition, messageParameters, description, isRuntime)
        }
      case _ => super.classifyException(e, condition, messageParameters, description, isRuntime)
    }
  }

  class MsSqlServerSQLQueryBuilder(dialect: JdbcDialect, options: JDBCOptions)
    extends JdbcSQLQueryBuilder(dialect, options) {

    override def build(): String = {
      val limitClause = dialect.getLimitClause(limit)

      options.prepareQuery +
        s"SELECT $limitClause $columnList FROM $tableOrQuery" +
        s" $whereClause $groupByClause $orderByClause"
    }
  }

  override def getJdbcSQLQueryBuilder(options: JDBCOptions): JdbcSQLQueryBuilder =
    new MsSqlServerSQLQueryBuilder(this, options)

  override def isSyntaxErrorBestEffort(exception: SQLException): Boolean = {
    val exceptionMessage = Option(exception.getMessage)
      .map(_.toLowerCase(Locale.ROOT))
      .getOrElse("")
    // scalastyle:off line.size.limit
    // All errors are shown here, but there is no consistent error code to identify
    // most syntax errors so we have to base off the exception message.
    // https://learn.microsoft.com/en-us/sql/relational-databases/errors-events/database-engine-events-and-errors?view=sql-server-ver16
    // scalastyle:on line.size.limit
    exceptionMessage.contains("incorrect syntax") || exceptionMessage.contains("syntax error")
  }

  override def supportsLimit: Boolean = true

  override def supportsJoin: Boolean = true

  override private[sql] def canValidateJoin(options: JDBCOptions): Boolean =
    !options.parameters.get(JDBCOptions.JDBC_PREPARE_QUERY).exists(_.nonEmpty)

  override def getJoinValidationQuery(query: String): Option[String] = {
    val validationQuery = s"SET FMTONLY ON; SELECT * FROM $query; SET FMTONLY OFF"
    // sp_executesql scopes FMTONLY to the validation batch.
    Some(s"EXEC sys.sp_executesql N'${validationQuery.replace("'", "''")}'")
  }
}

private object MsSqlServerDialect {
  // Special JDBC types in Microsoft SQL Server.
  // https://github.com/microsoft/mssql-jdbc/blob/v13.2.1/src/main/java/microsoft/sql/Types.java
  final val GEOMETRY = -157
  final val GEOGRAPHY = -158
  final val JSON = -159
}
