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

import java.sql.{Connection, Date, Driver, ResultSetMetaData, SQLException, Statement, Timestamp}
import java.time.{Instant, LocalDate, LocalDateTime, ZoneId}
import java.util
import java.util.Locale
import java.util.ServiceLoader
import java.util.concurrent.TimeUnit

import scala.collection.mutable.ArrayBuilder
import scala.util.control.NonFatal

import org.apache.spark.{SparkIllegalArgumentException, SparkRuntimeException, SparkThrowable,
  SparkUnsupportedOperationException}
import org.apache.spark.annotation.{DeveloperApi, Since}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.plans.logical.SampleMethod
import org.apache.spark.sql.catalyst.util.{
  CharVarcharUtils, DateFormatter, DateTimeUtils, TimestampFormatter}
import org.apache.spark.sql.catalyst.util.DateTimeUtils.{localDateTimeToMicros, toJavaTimestampNoRebase}
import org.apache.spark.sql.catalyst.util.IntervalUtils.{fromDayTimeString, fromYearMonthString, getDuration}
import org.apache.spark.sql.connector.catalog.{Identifier, TableChange}
import org.apache.spark.sql.connector.catalog.TableChange._
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.connector.catalog.index.TableIndex
import org.apache.spark.sql.connector.expressions.{Expression, GeneralScalarExpression, Literal,
  NamedReference, SortOrder}
import org.apache.spark.sql.connector.expressions.aggregate.{AggregateFunc, Aggregation}
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, AlwaysTrue, Predicate}
import org.apache.spark.sql.connector.util.V2ExpressionSQLBuilder
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.jdbc.{DriverRegistry, JDBCOptions, JdbcOptionsInWrite, JdbcUtils}
import org.apache.spark.sql.execution.datasources.jdbc.connection.ConnectionProvider
import org.apache.spark.sql.execution.datasources.v2.TableSampleInfo
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

/**
 * :: DeveloperApi ::
 * A database type definition coupled with the jdbc type needed to send null
 * values to the database.
 * @param databaseTypeDefinition The database type definition
 * @param jdbcNullType The jdbc type (as defined in java.sql.Types) used to
 *                     send a null value to the database.
 */
@DeveloperApi
case class JdbcType(databaseTypeDefinition : String, jdbcNullType : Int)

/**
 * :: DeveloperApi ::
 * Encapsulates everything (extensions, workarounds, quirks) to handle the
 * SQL dialect of a certain database or jdbc driver.
 * Lots of databases define types that aren't explicitly supported
 * by the JDBC spec.  Some JDBC drivers also report inaccurate
 * information---for instance, BIT(n{@literal >}1) being reported as a BIT type is quite
 * common, even though BIT in JDBC is meant for single-bit values. Also, there
 * does not appear to be a standard name for an unbounded string or binary
 * type; we use BLOB and CLOB by default but override with database-specific
 * alternatives when these are absent or do not behave correctly.
 *
 * Currently, the only thing done by the dialect is type mapping.
 * `getCatalystType` is used when reading from a JDBC table and `getJDBCType`
 * is used when writing to a JDBC table.  If `getCatalystType` returns `null`,
 * the default type handling is used for the given JDBC type.  Similarly,
 * if `getJDBCType` returns `(null, None)`, the default type handling is used
 * for the given Catalyst type.
 */
@DeveloperApi
abstract class JdbcDialect extends Serializable with Logging {
  /**
   * Check if this dialect instance can handle a certain jdbc url.
   * @param url the jdbc url.
   * @return True if the dialect can be applied on the given jdbc url.
   * @throws NullPointerException if the url is null.
   */
  def canHandle(url : String): Boolean

  /**
   * Get the custom datatype mapping for the given jdbc meta information.
   *
   * Guidelines for mapping database defined timestamps to Spark SQL timestamps:
   * <ul>
   *   <li>
   *     TIMESTAMP WITHOUT TIME ZONE if preferTimestampNTZ ->
   *     [[org.apache.spark.sql.types.TimestampNTZType]]
   *   </li>
   *   <li>
   *     TIMESTAMP WITHOUT TIME ZONE if !preferTimestampNTZ ->
   *     [[org.apache.spark.sql.types.TimestampType]](LTZ)
   *   </li>
   *   <li>TIMESTAMP WITH TIME ZONE -> [[org.apache.spark.sql.types.TimestampType]](LTZ)</li>
   *   <li>TIMESTAMP WITH LOCAL TIME ZONE -> [[org.apache.spark.sql.types.TimestampType]](LTZ)</li>
   *   <li>
   *     If the TIMESTAMP cannot be distinguished by `sqlType` and `typeName`, preferTimestampNTZ
   *     is respected for now, but we may need to add another option in the future if necessary.
   *   </li>
   * </ul>
   *
   * @param sqlType Refers to [[java.sql.Types]] constants, or other constants defined by the
   *                target database, e.g. `-101` is Oracle's TIMESTAMP WITH TIME ZONE type.
   *                This value is returned by [[java.sql.ResultSetMetaData#getColumnType]].
   * @param typeName The column type name used by the database (e.g. "BIGINT UNSIGNED"). This is
   *                 sometimes used to determine the target data type when `sqlType` is not
   *                 sufficient if multiple database types are conflated into a single id.
   *                 This value is returned by [[java.sql.ResultSetMetaData#getColumnTypeName]].
   * @param size The size of the type, e.g. the maximum precision for numeric types, length for
   *             character string, etc.
   *             This value is returned by [[java.sql.ResultSetMetaData#getPrecision]].
   * @param md Result metadata associated with this type. This contains additional information
   *           from [[java.sql.ResultSetMetaData]] or user specified options.
   *           <ul>
   *             <li>
   *               `isTimestampNTZ`: Whether read a TIMESTAMP WITHOUT TIME ZONE value as
   *               [[org.apache.spark.sql.types.TimestampNTZType]] or not. This is configured by
   *               `JDBCOptions.preferTimestampNTZ`.
   *             </li>
   *             <li>
   *               `scale`: The length of fractional part [[java.sql.ResultSetMetaData#getScale]]
   *             </li>
   *            </ul>
   * @return An option the actual DataType (subclasses of [[org.apache.spark.sql.types.DataType]])
   *         or None if the default type mapping should be used.
   */
  def getCatalystType(
      sqlType: Int, typeName: String, size: Int, md: MetadataBuilder): Option[DataType] = None

  /**
   * Retrieve the jdbc / sql type for a given datatype.
   * @param dt The datatype (e.g. [[org.apache.spark.sql.types.StringType]])
   * @return The new JdbcType if there is an override for this DataType
   */
  def getJDBCType(dt: DataType): Option[JdbcType] = None

  /**
   * Converts an instance of `java.sql.Timestamp` to a custom `java.sql.Timestamp` value.
   * @param t represents a specific instant in time based on
   *          the hybrid calendar which combines Julian and
   *          Gregorian calendars.
   * @return the timestamp value to convert to
   * @throws IllegalArgumentException if t is null
   */
  @Since("3.5.0")
  def convertJavaTimestampToTimestamp(t: Timestamp): Timestamp = t

  /**
   * Converts an instance of `java.sql.Date` to a custom `java.sql.Date` value.
   * @param d the date value returned from JDBC ResultSet getDate method.
   * @return the date value after conversion
   */
  @Since("4.0.0")
  def convertJavaDateToDate(d: Date): Date = d

  /**
   * Converts an year-month interval string to an int value `months`.
   *
   * @param yearmonthStr the year-month interval string
   * @return the number of total months in the interval
   * @throws IllegalArgumentException if the input string is invalid
   */
  @Since("4.0.0")
  def getYearMonthIntervalAsMonths(yearmonthStr: String): Int = {
    fromYearMonthString(yearmonthStr).months
  }

  /**
   * Converts a day-time interval string to a long value `micros`.
   *
   * @param daytimeStr the day-time interval string
   * @return the number of total microseconds in the interval
   * @throws IllegalArgumentException if the input string is invalid
   */
  @Since("4.0.0")
  def getDayTimeIntervalAsMicros(daytimeStr: String): Long = {
    getDuration(fromDayTimeString(daytimeStr), TimeUnit.MICROSECONDS)
  }

  /**
   * Convert java.sql.Timestamp to a LocalDateTime representing the same wall-clock time as the
   * value stored in a remote database.
   * JDBC dialects should override this function to provide implementations that suit their
   * JDBC drivers.
   * @param t Timestamp returned from JDBC driver getTimestamp method.
   * @return A LocalDateTime representing the same wall clock time as the timestamp in database.
   */
  @Since("3.5.0")
  def convertJavaTimestampToTimestampNTZ(t: Timestamp): LocalDateTime = {
    DateTimeUtils.microsToLocalDateTime(DateTimeUtils.fromJavaTimestampNoRebase(t))
  }

  /**
   * Converts a LocalDateTime representing a TimestampNTZ type to an
   * instance of `java.sql.Timestamp`.
   * @param ldt representing a TimestampNTZType.
   * @return A Java Timestamp representing this LocalDateTime.
   */
  @Since("3.5.0")
  def convertTimestampNTZToJavaTimestamp(ldt: LocalDateTime): Timestamp = {
    val micros = localDateTimeToMicros(ldt)
    toJavaTimestampNoRebase(micros)
  }

  /**
   * Default of the `timestampNTZAsWallClock` and `zonelessTimestampAsNTZ` JDBC options.
   * Snapshotted into `JDBCOptions` when the options are built.
   */
  @Since("4.4.0")
  def timestampNTZAsWallClock: Boolean = false

  /**
   * Returns a factory for creating connections to the given JDBC URL.
   * In general, creating a connection has nothing to do with JDBC partition id.
   * But sometimes it is needed, such as a database with multiple shard nodes.
   * @param options - JDBC options that contains url, table and other information.
   * @return The factory method for creating JDBC connections with the RDD partition ID. -1 means
             the connection is being created at the driver side.
   * @throws IllegalArgumentException if the driver could not open a JDBC connection.
   */
  @Since("3.3.0")
  def createConnectionFactory(options: JDBCOptions): Int => Connection = {
    val driverClass: String = options.driverClass
    (partitionId: Int) => {
      DriverRegistry.register(driverClass)
      val driver: Driver = DriverRegistry.get(driverClass)
      val connection =
        ConnectionProvider.create(driver, options.parameters, options.connectionProviderName)
      require(connection != null,
        s"The driver could not open a JDBC connection. Check the URL: ${options.getRedactUrl()}")
      connection
    }
  }

  /**
   * Quotes the identifier. This is used to put quotes around the identifier in case the column
   * name is a reserved keyword, or in case it contains characters that require quotes (e.g. space).
   */
  def quoteIdentifier(colName: String): String = {
    // By ANSI standard, quotes are escaped with another quotes.
    val escapedColName = colName.replace("\"", "\"\"")
    s""""$escapedColName""""
  }

  /**
   * Create the table if the table does not exist.
   * To allow certain options to append when create a new table, which can be
   * table_options or partition_options.
   * E.g., "CREATE TABLE t (name string) ENGINE=InnoDB DEFAULT CHARSET=utf8"
   *
   * @param statement The Statement object used to execute SQL statements.
   * @param tableName The name of the table to be created.
   * @param strSchema The schema of the table to be created.
   * @param options The JDBC options. It contains the create table option, which can be
   *                table_options or partition_options.
   */
  def createTable(
      statement: Statement,
      tableName: String,
      strSchema: String,
      options: JdbcOptionsInWrite): Unit = {
    val createTableOptions = options.createTableOptions
    statement.executeUpdate(s"CREATE TABLE $tableName ($strSchema) $createTableOptions")
  }

  /**
   * Returns an Insert SQL statement template for inserting a row into the target table via JDBC
   * conn. Use "?" as placeholder for each value to be inserted.
   * E.g. `INSERT INTO t ("name", "age", "gender") VALUES (?, ?, ?)`
   *
   * @param table The name of the table.
   * @param fields The fields of the row that will be inserted.
   * @return The SQL query to use for insert data into table.
   */
  @Since("4.0.0")
  def insertIntoTable(
      table: String,
      fields: Array[StructField]): String = {
    val placeholders = fields.map(_ => "?").mkString(",")
    val columns = fields.map(x => quoteIdentifier(x.name)).mkString(",")
    s"INSERT INTO $table ($columns) VALUES ($placeholders)"
  }

  /**
   * Get the SQL query that should be used to find if the given table exists. Dialects can
   * override this method to return a query that works best in a particular database.
   * @param table  The name of the table.
   * @return The SQL query to use for checking the table.
   */
  def getTableExistsQuery(table: String): String = {
    s"SELECT 1 FROM $table WHERE 1=0"
  }

  /**
   * The SQL query that should be used to discover the schema of a table. It only needs to
   * ensure that the result set has the same schema as the table, such as by calling
   * "SELECT * ...". Dialects can override this method to return a query that works best in a
   * particular database.
   * @param table The name of the table.
   * @return The SQL query to use for discovering the schema.
   */
  @Since("2.1.0")
  def getSchemaQuery(table: String): String = {
    s"SELECT * FROM $table WHERE 1=0"
  }

  /**
   * Returns an optional query to check whether the remote database accepts a pushed-down join.
   *
   * Spark runs the query while planning; if it fails, the join runs in Spark instead. The query
   * must return no rows and make the database plan the join.
   * @param query The pushed-down join, as a parenthesized and aliased subquery.
   * @return The query to use for checking the join, or None (the default) to skip validation.
   */
  @Since("4.5.0")
  def getJoinValidationQuery(query: String): Option[String] = None

  /** Whether a pushed join can be safely validated with these JDBC options. */
  private[sql] def canValidateJoin(options: JDBCOptions): Boolean = true

  /**
   * The SQL query that should be used to truncate a table. Dialects can override this method to
   * return a query that is suitable for a particular database. For PostgreSQL, for instance,
   * a different query is used to prevent "TRUNCATE" affecting other tables.
   * @param table The table to truncate
   * @return The SQL query to use for truncating a table
   */
  @Since("2.3.0")
  def getTruncateQuery(table: String): String = {
    getTruncateQuery(table, isCascadingTruncateTable())
  }

  /**
   * The SQL query that should be used to truncate a table. Dialects can override this method to
   * return a query that is suitable for a particular database. For PostgreSQL, for instance,
   * a different query is used to prevent "TRUNCATE" affecting other tables.
   * @param table The table to truncate
   * @param cascade Whether or not to cascade the truncation
   * @return The SQL query to use for truncating a table
   */
  @Since("2.4.0")
  def getTruncateQuery(
    table: String,
    cascade: Option[Boolean] = isCascadingTruncateTable()): String = {
      s"TRUNCATE TABLE $table"
  }

  /**
   * Returns the effective fetch size for reading from the JDBC source.
   * By default, returns the user-specified fetchSize from JDBCOptions.
   * Dialects can override this to provide a sensible default when the user does not
   * explicitly set the fetchSize option.
   */
  @Since("4.2.0")
  def getFetchSize(options: JDBCOptions): Int = options.fetchSize

  /**
   * Override connection specific properties to run before a select is made.  This is in place to
   * allow dialects that need special treatment to optimize behavior.
   * @param connection The connection object
   * @param properties The connection properties.  This is passed through from the relation.
   */
  @deprecated("Use beforeFetch(Connection, JDBCOptions) instead", "4.2.0")
  def beforeFetch(connection: Connection, properties: Map[String, String]): Unit = {
  }

  /**
   * Override connection specific properties to run before a select is made.  This is in place to
   * allow dialects that need special treatment to optimize behavior.
   * @param connection The connection object
   * @param options The JDBC options for the connection.
   */
  def beforeFetch(connection: Connection, options: JDBCOptions): Unit = {
    beforeFetch(connection, options.parameters)
  }

  /**
   * Escape special characters in SQL string literals.
   * @param value The string to be escaped.
   * @return Escaped string.
   */
  @Since("2.3.0")
  protected[jdbc] def escapeSql(value: String): String =
    if (value == null) null else value.replace("'", "''")

  /**
   * Converts value to SQL expression.
   * @param value The value to be converted.
   * @return Converted value.
   */
  @Since("2.3.0")
  def compileValue(value: Any): Any = value match {
    case stringValue: String => s"'${escapeSql(stringValue)}'"
    case timestampValue: Timestamp => "'" + timestampValue + "'"
    case timestampValue: LocalDateTime =>
      val timestampFormatter = TimestampFormatter.getFractionFormatter(
        DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
      s"'${timestampFormatter.format(timestampValue)}'"
    case timestampValue: Instant if JdbcUtils.legacySessionZoneTimestampLiteral =>
      compileInstantInSessionZone(timestampValue)
    case timestampValue: Instant =>
      // JVM-zone wall clock, the zone JDBC drivers use for zoneless values (as with java8API off).
      // Aggregate, top-N and join SQL, and the cast-pushdown choice, use the driver's zone.
      compileInstant(timestampValue, ZoneId.systemDefault())
    case dateValue: Date => "'" + dateValue + "'"
    case dateValue: LocalDate => s"'${DateFormatter().format(dateValue)}'"
    case arrayValue: Array[Any] => arrayValue.map(compileValue).mkString(", ")
    case binaryValue: Array[Byte] => binaryValue.map("%02X".format(_)).mkString("X'", "", "'")
    case _ => value
  }

  private[jdbc] def compileInstantInSessionZone(value: Instant): String =
    compileInstant(value, DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))

  private def compileInstant(value: Instant, zoneId: ZoneId): String =
    s"'${TimestampFormatter.getFractionFormatter(zoneId).format(value)}'"

  private[jdbc] class JDBCSQLBuilder extends V2ExpressionSQLBuilder {
    // SPARK-53454: Produce portable SQL for AlwaysTrue/AlwaysFalse predicates.
    // Some databases (Oracle, DB2) do not support bare TRUE/FALSE in WHERE clauses.
    // The result is parenthesized so it stays valid when nested as an operand of a
    // larger expression (e.g. "a" = (1 = 1) or (1 = 1) IS NOT NULL), not just as a
    // standalone WHERE predicate.
    override def build(expr: Expression): String = expr match {
      case _: AlwaysTrue => "(1 = 1)"
      case _: AlwaysFalse => "(1 = 0)"
      case e: GeneralScalarExpression
          if e.name() == CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING =>
        if (!isSupportedFunction(CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING)) {
          throw new SparkUnsupportedOperationException(
            errorClass = "_LEGACY_ERROR_TEMP_3177",
            messageParameters = Map(
              "class" -> this.getClass.getSimpleName,
              "funcName" -> e.name()))
        }
        inputToSQL(e.children()(0))
      case e: GeneralScalarExpression if isLikeStringPredicate(e.name()) =>
        buildLikeStringPredicate(e).getOrElse(visitUnexpectedExpr(e))
      case _ => super.build(expr)
    }

    protected def likeEscapeChar: Char = '\\'

    override protected def escapeSpecialCharsForLikePattern(str: String): String =
      str.flatMap {
        case c @ ('_' | '%') => s"$likeEscapeChar$c"
        case c if c == likeEscapeChar => s"$c$c"
        case c => c.toString
      }

    private def buildLikeStringPredicate(e: GeneralScalarExpression): Option[String] = {
      val children = e.children()
      if (children.length != 2) return None
      children(1) match {
        case lit: Literal[_] if lit.value() != null && lit.dataType().isInstanceOf[StringType] =>
          val escaped = escapeSpecialCharsForLikePattern(lit.value().toString)
          val pattern = e.name() match {
            case "STARTS_WITH" => escaped + "%"
            case "ENDS_WITH" => "%" + escaped
            case _ => "%" + escaped + "%"
          }
          val col = likeOperandToSQL(children(0))
          val escape = compileValue(likeEscapeChar.toString)
          Some(s"$col LIKE ${compileValue(pattern)} ESCAPE $escape")
        case _ => None
      }
    }

    /**
     * Builds the value that a LIKE predicate built from STARTS_WITH, ENDS_WITH or CONTAINS
     * matches against. A dialect overrides it to decline the predicate, by throwing, when the
     * remote database cannot match the value with LIKE.
     */
    protected def likeOperandToSQL(operand: Expression): String = build(operand)

    // Some dialects do not support boolean type and this convenient util function is
    // provided to generate SQL string without boolean values.
    protected def inputToSQLNoBool(input: Expression): String = input match {
      case p: Predicate if p.name() == "ALWAYS_TRUE" => "1"
      case p: Predicate if p.name() == "ALWAYS_FALSE" => "0"
      case p: Predicate => predicateToIntSQL(inputToSQL(p))
      case _ => inputToSQL(input)
    }

    protected def predicateToIntSQL(input: String): String =
      "CASE WHEN " + input + " THEN 1 ELSE 0 END"

    override def visitLiteral(literal: Literal[_]): String = {
      // JDBC has no portable UUID literal syntax. Bare UUID text can parse as subtraction.
      if (literal.dataType().existsRecursively(_ == UuidType)) {
        return visitUnexpectedExpr(literal)
      }
      Option(literal.value()).map(v =>
        compileValue(CatalystTypeConverters.convertToScala(v, literal.dataType())).toString)
        .getOrElse(super.visitLiteral(literal))
    }

    override def visitNamedReference(namedRef: NamedReference): String = {
      if (namedRef.fieldNames().length > 1) {
        // JDBC SQL cannot reference nested fields. `compileExpression` catches the error and
        // gives up the push-down.
        visitUnexpectedExpr(namedRef)
      } else {
        quoteIdentifier(namedRef.fieldNames.head)
      }
    }

    override def visitCast(expr: String, exprDataType: DataType, dataType: DataType): String = {
      val mappedType = getJDBCType(dataType).map(_.databaseTypeDefinition)
      val legacyIntegralCastPushdown = JdbcUtils.legacyIntegralCastPushdown
      val (fromElement, toElement) = elementTypes(exprDataType, dataType)
      toElement match {
        // Spark's name for this type, such as `string collate UTF8_LCASE`, is not valid SQL there.
        case s: StringType if !s.isUTF8BinaryCollation && mappedType.isEmpty &&
            !parsesSparkCollatedStringTypeNames =>
          cannotPushCast(exprDataType, dataType, "the dialect has no type for this collation")
        case _ =>
      }
      if (!legacyIntegralCastPushdown && fromElement.isInstanceOf[DatetimeType] &&
          toElement.isInstanceOf[NumericType] && !castsDatetimeToNumericLikeSpark) {
        cannotPushCast(exprDataType, dataType, "the dialect doesn't declare that the database " +
          "converts datetimes to numbers like Spark (JdbcDialect.castsDatetimeToNumericLikeSpark)")
      }
      def isSessionZoned(t: DataType): Boolean =
        t == TimestampType || t.isInstanceOf[TimestampLTZNanosType]
      // TODO: casts between TIMESTAMP and TIME are zone-dependent too, but are still pushed.
      def isWallClock(t: DataType): Boolean = t match {
        case _: StringType | DateType | TimestampNTZType | _: TimestampNTZNanosType => true
        case _ => false
      }
      // TODO: session-zone literals beside such casts would keep them pushed. Also, the planning
      // zone decides, not the one a cast was analyzed in, which the V2 Cast doesn't carry.
      if ((isSessionZoned(fromElement) && isWallClock(toElement) ||
          isWallClock(fromElement) && isSessionZoned(toElement)) &&
          !JdbcUtils.wallClockToTimestampCastPushdown) {
        cannotPushCast(exprDataType, dataType, "Spark evaluates the cast in the session time " +
          "zone, but the database's cast uses no time zone")
      }
      if (!legacyIntegralCastPushdown && isFractionalToIntegral(exprDataType, dataType)) {
        val databaseTypeDefinition = mappedType.getOrElse(dataType match {
          // Spark's names `short` and `long` aren't valid SQL types. TINYINT isn't portable either,
          // so ByteType keeps Spark's name.
          case ShortType => "SMALLINT"
          case IntegerType => "INTEGER"
          case LongType => "BIGINT"
          case _ => dataType.typeName
        })
        val value = exprDataType match {
          case d: DecimalType if d.scale == 0 => expr
          case f: FractionalType =>
            truncateFractionalValue(expr, f).getOrElse(cannotPushCast(exprDataType, dataType,
              "the dialect has no way to truncate the fraction like Spark " +
                "(JdbcDialect.truncateFractionalValue)"))
        }
        s"CAST($value AS $databaseTypeDefinition)"
      } else {
        // The fraction can't be truncated inside an array cast, so such a cast is pushed only when
        // the database's own cast already truncates.
        val elementDropsFraction = !legacyIntegralCastPushdown &&
          isFractionalToIntegral(fromElement, toElement) && (fromElement match {
            case d: DecimalType => d.scale != 0
            case _ => true
          })
        if (elementDropsFraction &&
            !truncateFractionalValue(expr, fromElement.asInstanceOf[NumericType]).contains(expr)) {
          cannotPushCast(exprDataType, dataType, "the database's cast doesn't truncate the " +
            "elements like Spark (JdbcDialect.truncateFractionalValue)")
        }
        // TODO(SPARK-62090): casts from other types still spell unmapped targets with Spark's
        // `short` and `long`, which most databases reject.
        s"CAST($expr AS ${mappedType.getOrElse(dataType.typeName)})"
      }
    }

    protected def isFractionalToIntegral(from: DataType, to: DataType): Boolean =
      from.isInstanceOf[FractionalType] && to.isInstanceOf[IntegralType]

    // The innermost element types of a cast between arrays, or the types themselves otherwise.
    private def elementTypes(from: DataType, to: DataType): (DataType, DataType) =
      (from, to) match {
        case (ArrayType(f, _), ArrayType(t, _)) => elementTypes(f, t)
        case _ => (from, to)
      }

    protected def cannotPushCast(from: DataType, to: DataType, reason: String): Nothing =
      throw new UnsupportedOperationException(
        s"Spark evaluates CAST(${from.sql} AS ${to.sql}) instead of pushing it down: $reason")

    override def visitSQLFunction(funcName: String, inputs: Array[Expression]): String = {
      if (isSupportedFunction(funcName)) {
        super.visitSQLFunction(funcName, inputs)
      } else {
        // The framework will catch the error and give up the push-down.
        // Please see `JdbcDialect.compileExpression(expr: Expression)` for more details.
        throw new SparkUnsupportedOperationException(
          errorClass = "_LEGACY_ERROR_TEMP_3177",
          messageParameters = Map(
            "class" -> this.getClass.getSimpleName,
            "funcName" -> funcName))
      }
    }

    override def visitSQLFunction(funcName: String, inputs: Array[String]): String = {
      s"""${dialectFunctionName(funcName)}(${inputs.mkString(", ")})"""
    }

    override def visitAggregateFunction(
        funcName: String, isDistinct: Boolean, inputs: Array[Expression]): String = {
      if (isSupportedFunction(funcName)) {
        super.visitAggregateFunction(dialectFunctionName(funcName), isDistinct, inputs)
      } else {
        throw new SparkUnsupportedOperationException(
          errorClass = "_LEGACY_ERROR_TEMP_3177",
          messageParameters = Map(
            "class" -> this.getClass.getSimpleName,
            "funcName" -> funcName))
      }
    }

    override def visitAggregateFunction(
        funcName: String, isDistinct: Boolean, inputs: Array[String]): String = {
      super.visitAggregateFunction(dialectFunctionName(funcName), isDistinct, inputs)
    }

    override def visitInverseDistributionFunction(
        funcName: String,
        isDistinct: Boolean,
        inputs: Array[String],
        orderingWithinGroups: Array[String]): String = {
      if (isSupportedFunction(funcName)) {
        super.visitInverseDistributionFunction(
          dialectFunctionName(funcName), isDistinct, inputs, orderingWithinGroups)
      } else {
        throw new SparkUnsupportedOperationException(
          errorClass = "_LEGACY_ERROR_TEMP_3178",
          messageParameters = Map(
            "class" -> this.getClass.getSimpleName,
            "funcName" -> funcName))
      }
    }

    protected def dialectFunctionName(funcName: String): String = funcName

    override def visitOverlay(inputs: Array[String]): String = {
      if (isSupportedFunction("OVERLAY")) {
        super.visitOverlay(inputs)
      } else {
        throw new SparkUnsupportedOperationException(
          errorClass = "_LEGACY_ERROR_TEMP_3177",
          messageParameters = Map(
            "class" -> this.getClass.getSimpleName,
            "funcName" -> "OVERLAY"))
      }
    }

    override def visitTrim(direction: String, inputs: Array[String]): String = {
      if (isSupportedFunction("TRIM")) {
        super.visitTrim(direction, inputs)
      } else {
        throw new SparkUnsupportedOperationException(
          errorClass = "_LEGACY_ERROR_TEMP_3177",
          messageParameters = Map(
            "class" -> this.getClass.getSimpleName,
            "funcName" -> "TRIM"))
      }
    }
  }

  /**
   * Truncates `expr` toward zero, so that a cast from a fractional type to an integral type that
   * is pushed down matches Spark, which truncates rather than rounds. Dialects for databases that
   * round such casts return the database's truncating function, and dialects for databases whose
   * cast already truncates return `expr` unchanged. The default returns `None`, so Spark evaluates
   * casts that drop a fraction instead of pushing them down. Casts from a `DECIMAL` with scale 0
   * have no fraction to drop and are pushed down without calling this. A cast between arrays whose
   * element cast drops a fraction is pushed down only when this returns `expr` unchanged for the
   * element type, since the fraction can't be truncated inside the cast. Only the default
   * `compileExpression` calls this; a dialect that overrides `compileExpression` with its own
   * expression builder must handle these casts in that builder's `visitCast`.
   * @param expr The SQL string of the value being cast.
   * @param from The type of the value being cast: `FloatType`, `DoubleType`, or a `DecimalType`
   *             with a nonzero scale.
   * @return The SQL string to cast instead of `expr`, or `None` if the database can't truncate it.
   */
  @Since("4.5.0")
  def truncateFractionalValue(expr: String, from: NumericType): Option[String] = None

  /**
   * Whether the database converts TIMESTAMP and TIME values to numbers as Spark does, for example
   * a TIMESTAMP to seconds since the epoch. Spark pushes down a cast of such a value to a numeric
   * type only when this is true; the default is false. Only the default `compileExpression` reads
   * this; a dialect that overrides `compileExpression` with its own expression builder must handle
   * these casts in that builder's `visitCast`.
   */
  @Since("4.5.0")
  def castsDatetimeToNumericLikeSpark: Boolean = false

  // Whether the database parses Spark's collated string type names, such as
  // `string collate UTF8_LCASE`. Casts to collated strings that getJDBCType doesn't map use them.
  private[jdbc] def parsesSparkCollatedStringTypeNames: Boolean = false

  /**
   * Returns whether the database supports function.
   *
   * For most names this means the remote can execute that SQL function.
   * CHAR_READ_SIDE_PADDING is different: Spark only emits it as a CHAR scan
   * column in equality, null-safe equality, inequality, or IN against a
   * literal already padded to the CHAR width. Returning true for that name
   * means JDBC may compile it as the raw column, so the remote must compare
   * that column with a blank-padded (PAD SPACE) CHAR literal the same way
   * Spark compares the padded value. Dialects that strip trailing spaces or
   * use a NO PAD collation must not opt in.
   *
   * @param funcName Upper-cased function name
   * @return True if the database supports function.
   */
  @Since("3.3.0")
  def isSupportedFunction(funcName: String): Boolean = false

  /**
   * Converts V2 expression to String representing a SQL expression.
   * @param expr The V2 expression to be converted.
   * @return Converted value.
   */
  @Since("3.3.0")
  def compileExpression(expr: Expression): Option[String] = {
    val jdbcSQLBuilder = new JDBCSQLBuilder()
    try {
      Some(jdbcSQLBuilder.build(expr))
    } catch {
      case NonFatal(e) =>
        logWarning("Error occurs while compiling V2 expression", e)
        None
    }
  }

  /**
   * Converts V2 expression to String representing a SQL expression, given the columns that the
   * expression refers to. The columns carry the remote type name in the `jdbcClientType` metadata
   * key when the schema was read from the database, so a dialect can decline an expression that
   * the database does not support for a column's type. By default the columns are ignored. A
   * dialect must return the same SQL as `compileExpression(expr)` whenever it returns one, since
   * pushed predicates are compiled again without the columns when the query is built.
   * @param expr The V2 expression to be converted.
   * @param columns The columns that the expression refers to.
   * @return Converted value.
   */
  private[sql] def compileExpressionWithColumns(
      expr: Expression,
      columns: StructType): Option[String] =
    compileExpression(expr)

  /**
   * Converts aggregate function to String representing a SQL expression.
   * @param aggFunction The aggregate function to be converted.
   * @return Converted value.
   */
  @Since("3.3.0")
  @deprecated("use org.apache.spark.sql.jdbc.JdbcDialect.compileExpression instead.", "3.4.0")
  def compileAggregate(aggFunction: AggregateFunc): Option[String] = compileExpression(aggFunction)

  /**
   * List the user-defined functions in jdbc dialect.
   * @return a sequence of tuple from function name to user-defined function.
   */
  def functions: Seq[(String, UnboundFunction)] = Nil

  /**
   * Create schema with an optional comment. Empty string means no comment.
   */
  def createSchema(statement: Statement, schema: String, comment: String): Unit = {
    val schemaCommentQuery = if (comment.nonEmpty) {
      // We generate comment query here so that it can fail earlier without creating the schema.
      getSchemaCommentQuery(schema, comment)
    } else {
      comment
    }
    statement.executeUpdate(s"CREATE SCHEMA ${quoteIdentifier(schema)}")
    if (comment.nonEmpty) {
      statement.executeUpdate(schemaCommentQuery)
    }
  }

  /**
   * Check schema exists or not.
   */
  def schemasExists(conn: Connection, options: JDBCOptions, schema: String): Boolean = {
    val rs = conn.getMetaData.getSchemas(null, schema)
    while (rs.next()) {
      if (rs.getString(1) == schema) return true
    }
    false
  }

  /**
   * Lists all the schemas in this table.
   */
  def listSchemas(conn: Connection, options: JDBCOptions): Array[Array[String]] = {
    val schemaBuilder = ArrayBuilder.make[Array[String]]
    val rs = conn.getMetaData.getSchemas()
    while (rs.next()) {
      schemaBuilder += Array(rs.getString(1))
    }
    schemaBuilder.result()
  }

  /**
   * Return Some[true] iff `TRUNCATE TABLE` causes cascading default.
   * Some[true] : TRUNCATE TABLE causes cascading.
   * Some[false] : TRUNCATE TABLE does not cause cascading.
   * None: The behavior of TRUNCATE TABLE is unknown (default).
   */
  def isCascadingTruncateTable(): Option[Boolean] = None

  /**
   * Attempts to determine if the given SQLException is a SQL syntax error.
   *
   * This check is best-effort: it may not detect all syntax errors across all JDBC dialects.
   * However, if this method returns true, the exception is guaranteed to be a syntax error.
   *
   * This is used to decide whether to wrap the exception in a more appropriate Spark exception.
   *
   * @return true if the exception is confidently identified as a syntax error; false otherwise.
   */
  @Since("4.1.0")
  def isSyntaxErrorBestEffort(exception: java.sql.SQLException): Boolean = false

  /**
   * Rename an existing table.
   *
   * @param oldTable The existing table.
   * @param newTable New name of the table.
   * @return The SQL statement to use for renaming the table.
   */
  @deprecated("Please override renameTable method with identifiers", "3.5.0")
  def renameTable(oldTable: String, newTable: String): String = {
    s"ALTER TABLE $oldTable RENAME TO $newTable"
  }

  /**
   * Rename an existing table.
   *
   * @param oldTable The existing table.
   * @param newTable New name of the table.
   * @return The SQL statement to use for renaming the table.
   */
  @Since("3.5.0")
  def renameTable(oldTable: Identifier, newTable: Identifier): String = {
    s"ALTER TABLE ${getFullyQualifiedQuotedTableName(oldTable)} RENAME TO " +
      s"${getFullyQualifiedQuotedTableName(newTable)}"
  }

  /**
   * Alter an existing table.
   *
   * @param tableName The name of the table to be altered.
   * @param changes Changes to apply to the table.
   * @return The SQL statements to use for altering the table.
   */
  def alterTable(
      tableName: String,
      changes: Seq[TableChange],
      dbMajorVersion: Int): Array[String] = {
    val updateClause = ArrayBuilder.make[String]
    for (change <- changes) {
      change match {
        case add: AddColumn if add.fieldNames.length == 1 =>
          val dataType = JdbcUtils.getJdbcType(add.dataType(), this).databaseTypeDefinition
          val name = add.fieldNames
          updateClause += getAddColumnQuery(tableName, name(0), dataType)
        case rename: RenameColumn if rename.fieldNames.length == 1 =>
          val name = rename.fieldNames
          updateClause += getRenameColumnQuery(tableName, name(0), rename.newName, dbMajorVersion)
        case delete: DeleteColumn if delete.fieldNames.length == 1 =>
          val name = delete.fieldNames
          updateClause += getDeleteColumnQuery(tableName, name(0))
        case updateColumnType: UpdateColumnType if updateColumnType.fieldNames.length == 1 =>
          val name = updateColumnType.fieldNames
          val dataType = JdbcUtils.getJdbcType(updateColumnType.newDataType(), this)
            .databaseTypeDefinition
          updateClause += getUpdateColumnTypeQuery(tableName, name(0), dataType)
        case updateNull: UpdateColumnNullability if updateNull.fieldNames.length == 1 =>
          val name = updateNull.fieldNames
          updateClause += getUpdateColumnNullabilityQuery(tableName, name(0), updateNull.nullable())
        case _ =>
          throw QueryCompilationErrors.unsupportedTableChangeInJDBCCatalogError(change, tableName)
      }
    }
    updateClause.result()
  }

  def getAddColumnQuery(tableName: String, columnName: String, dataType: String): String =
    s"ALTER TABLE $tableName ADD COLUMN ${quoteIdentifier(columnName)} $dataType"

  def getRenameColumnQuery(
      tableName: String,
      columnName: String,
      newName: String,
      dbMajorVersion: Int): String =
    s"ALTER TABLE $tableName RENAME COLUMN ${quoteIdentifier(columnName)} TO" +
      s" ${quoteIdentifier(newName)}"

  def getDeleteColumnQuery(tableName: String, columnName: String): String =
    s"ALTER TABLE $tableName DROP COLUMN ${quoteIdentifier(columnName)}"

  def getUpdateColumnTypeQuery(
      tableName: String,
      columnName: String,
      newDataType: String): String =
    s"ALTER TABLE $tableName ALTER COLUMN ${quoteIdentifier(columnName)} $newDataType"

  def getUpdateColumnNullabilityQuery(
      tableName: String,
      columnName: String,
      isNullable: Boolean): String = {
    val nullable = if (isNullable) "NULL" else "NOT NULL"
    s"ALTER TABLE $tableName ALTER COLUMN ${quoteIdentifier(columnName)} SET $nullable"
  }

  def getTableCommentQuery(table: String, comment: String): String = {
    s"COMMENT ON TABLE $table IS '${escapeSql(comment)}'"
  }

  def getSchemaCommentQuery(schema: String, comment: String): String = {
    s"COMMENT ON SCHEMA ${quoteIdentifier(schema)} IS '${escapeSql(comment)}'"
  }

  def removeSchemaCommentQuery(schema: String): String = {
    s"COMMENT ON SCHEMA ${quoteIdentifier(schema)} IS NULL"
  }

  def dropSchema(schema: String, cascade: Boolean): String = {
    if (cascade) {
      s"DROP SCHEMA ${quoteIdentifier(schema)} CASCADE"
    } else {
      s"DROP SCHEMA ${quoteIdentifier(schema)}"
    }
  }

  /**
   * Build a SQL statement to drop the given table.
   *
   * @param table the table name
   * @return The SQL statement to use for drop the table.
   */
  @Since("4.0.0")
  def dropTable(table: String): String = {
    s"DROP TABLE $table"
  }

  /**
   * Build a create index SQL statement.
   *
   * @param indexName         the name of the index to be created
   * @param tableIdent        the table on which index to be created
   * @param columns           the columns on which index to be created
   * @param columnsProperties the properties of the columns on which index to be created
   * @param properties        the properties of the index to be created
   * @return                  the SQL statement to use for creating the index.
   */
  def createIndex(
      indexName: String,
      tableIdent: Identifier,
      columns: Array[NamedReference],
      columnsProperties: util.Map[NamedReference, util.Map[String, String]],
      properties: util.Map[String, String]): String = {
    throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3179")
  }

  /**
   * Checks whether an index exists
   *
   * @param indexName the name of the index
   * @param tableIdent the table on which index to be checked
   * @param options JDBCOptions of the table
   * @return true if the index with `indexName` exists in the table with `tableName`,
   *         false otherwise
   */
  def indexExists(
      conn: Connection,
      indexName: String,
      tableIdent: Identifier,
      options: JDBCOptions): Boolean = {
    throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3180")
  }

  /**
   * Build a drop index SQL statement.
   *
   * @param indexName the name of the index to be dropped.
   * @param tableIdent the table on which index to be dropped.
   * @return the SQL statement to use for dropping the index.
   */
  def dropIndex(indexName: String, tableIdent: Identifier): String = {
    throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3181")
  }

  /**
   * Lists all the indexes in this table.
   */
  def listIndexes(
      conn: Connection,
      tableIdent: Identifier,
      options: JDBCOptions): Array[TableIndex] = {
    throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3182")
  }

  @Since("4.1.0")
  def isObjectNotFoundException(e: SQLException): Boolean = {
    Option(e.getSQLState).exists(_.startsWith("42"))
  }

  /**
   * Returns true if the given exception indicates the object exists but cannot be read as a
   * table or view (e.g. a synonym that resolves to a procedure, or an invalid view), as opposed
   * to not existing at all (see `isObjectNotFoundException`). Dialects override this to recognize
   * their own error codes; the default is false.
   */
  @Since("4.3.0")
  def isNotSelectableObjectException(e: SQLException): Boolean = false

  /**
   * Returns true if the given exception means the remote engine denied access because the user
   * lacks a privilege on the object (e.g. PostgreSQL SQLSTATE 42501). Spark then reports
   * `JDBC_EXTERNAL_ENGINE_PERMISSION_ERROR`, during output schema resolution or query execution.
   * Dialects override this to recognize their own error codes; the default is false.
   */
  @Since("4.4.0")
  def isPermissionDeniedException(e: SQLException): Boolean = false

  /**
   * Classifies a dialect exception using the supplied condition or a dialect-specific condition.
   * Also called on executors for destination JDBC write failures, with `FAILED_JDBC.WRITE`
   * and `isRuntime = true`.
   *
   * The default implementation delegates to the deprecated classifier and returns an
   * `AnalysisException`, even for runtime failures. Dialects using condition-based classification
   * can return a runtime exception when `isRuntime` is true. The executor write path replaces
   * the generic `FAILED_JDBC.UNCLASSIFIED` fallback with the original `SQLException`, preserving
   * specific dialect mappings. The default wrappers preserve the original exception as the cause;
   * dialect-specific mappings may handle it differently.
   * @param e The dialect specific exception.
   * @param condition The error condition assigned in the case of an unclassified `e`
   * @param messageParameters The message parameters of `errorClass`
   * @param description The error description
   * @param isRuntime Whether the exception is a runtime exception or not.
   * @return `SparkThrowable + Throwable` or its sub-class.
   */
  def classifyException(
      e: Throwable,
      condition: String,
      messageParameters: Map[String, String],
      description: String,
      isRuntime: Boolean): Throwable with SparkThrowable = {
    classifyException(description, e)
  }

  /**
   * Gets a dialect exception, classifies it and wraps it by `AnalysisException`.
   * @param message The error message to be placed to the returned exception.
   * @param e The dialect specific exception.
   * @return `AnalysisException` or its sub-class.
   */
  @deprecated("Please override the classifyException method with an error condition", "4.0.0")
  def classifyException(message: String, e: Throwable): AnalysisException = {
    new AnalysisException(
      errorClass = "FAILED_JDBC.UNCLASSIFIED",
      messageParameters = Map(
        "url" -> "jdbc:",
        "message" -> message),
      cause = Some(e))
  }

  /**
   * Returns the LIMIT clause for the SELECT statement
   */
  def getLimitClause(limit: Integer): String = {
    if (limit > 0) s"LIMIT $limit" else ""
  }

  /**
   * Returns the OFFSET clause for the SELECT statement
   */
  def getOffsetClause(offset: Integer): String = {
    if (offset > 0) s"OFFSET $offset" else ""
  }

  /**
   * Returns the SQL builder for the SELECT statement.
   */
  def getJdbcSQLQueryBuilder(options: JDBCOptions): JdbcSQLQueryBuilder =
    new JdbcSQLQueryBuilder(this, options)

  /**
   * Returns ture if dialect supports LIMIT clause.
   *
   * Note: Some build-in dialect supports LIMIT clause with some trick, please see:
   * {@link OracleDialect.OracleSQLQueryBuilder} and
   * {@link MsSqlServerDialect.MsSqlServerSQLQueryBuilder}.
   */
  def supportsLimit: Boolean = false

  /**
   * Returns ture if dialect supports OFFSET clause.
   *
   * Note: Some build-in dialect supports OFFSET clause with some trick, please see:
   * {@link OracleDialect.OracleSQLQueryBuilder} and
   * {@link MySQLDialect.MySQLSQLQueryBuilder}.
   */
  def supportsOffset: Boolean = false

  @deprecated("Use compileTableSample instead", "4.2.0")
  def supportsTableSample: Boolean = false

  @deprecated("Use compileTableSample instead", "4.2.0")
  def getTableSample(sample: TableSampleInfo): String =
    throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3183")

  /**
   * Compile a [[org.apache.spark.sql.execution.datasources.v2.TableSampleInfo]] into a
   * SQL `TABLESAMPLE` clause, or return [[scala.None]] if the dialect cannot represent
   * the requested sampling semantics (e.g. sampling with replacement).
   *
   * The default implementation delegates to [[getTableSample]] when [[supportsTableSample]]
   * is true and the requested sample is BERNOULLI without replacement (the contract
   * predating this method), and returns [[scala.None]] otherwise.
   */
  @Since("4.2.0")
  def compileTableSample(sample: TableSampleInfo): Option[String] = {
    if (supportsTableSample && !sample.withReplacement &&
        sample.sampleMethod == SampleMethod.Bernoulli) {
      Some(getTableSample(sample))
    } else {
      None
    }
  }

  def supportsHint: Boolean = false

  /**
   * Returns true if dialect supports JOIN operator.
   */
  def supportsJoin: Boolean = false

  /**
   * Returns false if the dialect cannot run the given ORDER BY ... LIMIT (top N) when pushed.
   * `aggregation` is the aggregate already pushed into the same query, if any; it stays pushed
   * either way. Returning true does not guarantee the push, as other pushdown checks still apply.
   * Defaults to true.
   */
  @Since("4.4.0")
  def supportsTopN(orders: Array[SortOrder], aggregation: Option[Aggregation]): Boolean = true

  /**
   * Return the DB-specific quoted and fully qualified table name
   */
  @Since("3.5.0")
  def getFullyQualifiedQuotedTableName(ident: Identifier): String = {
    (ident.namespace() :+ ident.name()).map(quoteIdentifier).mkString(".")
  }

  /**
   * Return TimestampType/TimestampNTZType based on the metadata.
   */
  protected final def getTimestampType(md: Metadata): DataType = {
    JdbcUtils.getTimestampType(md.getBoolean("isTimestampNTZ"))
  }

  /**
   * Get extra column metadata for the given column.
   *
   * @param conn The connection currently connection being used.
   * @param rsmd The metadata of the current result set.
   * @param columnIdx The index of the column.
   * @param metadata The metadata builder to store the extra column information.
   */
  @Since("4.0.0")
  def updateExtraColumnMeta(
      conn: Connection,
      rsmd: ResultSetMetaData,
      columnIdx: Int,
      metadata: MetadataBuilder): Unit = {}
}

/**
 * Make the `classifyException` method throw out the original exception
 */
private[sql] trait NoLegacyJDBCError extends JdbcDialect {

  override def classifyException(
      e: Throwable,
      condition: String,
      messageParameters: Map[String, String],
      description: String,
      isRuntime: Boolean): Throwable with SparkThrowable = {
    if (isRuntime) {
      new SparkRuntimeException(
        errorClass = condition,
        messageParameters = messageParameters,
        cause = e)
    } else {
      new AnalysisException(
        errorClass = condition,
        messageParameters = messageParameters,
        cause = Some(e))
    }
  }
}

/**
 * :: DeveloperApi ::
 * Registry of dialects that apply to every new jdbc `org.apache.spark.sql.DataFrame`.
 *
 * If multiple matching dialects are registered then all matching ones will be
 * tried in reverse order. A user-added dialect will thus be applied first,
 * overwriting the defaults.
 *
 * @note All new dialects are applied to new jdbc DataFrames only. Make
 * sure to register your dialects first.
 */
@DeveloperApi
object JdbcDialects {

  @volatile private[this] var dialectsByUrlPrefix = List[(String, JdbcDialect)]()

  /**
   * Register an existing dialect for an additional JDBC URL prefix. The registration affects
   * dialect lookup only; Spark still passes the original URL to the JDBC driver. Registering the
   * same prefix again replaces its previous dialect. These registrations are used only when no
   * registered dialect handles the URL through [[JdbcDialect#canHandle]].
   *
   * The prefix must start with `jdbc:` and end with `:`. Matching is case-insensitive.
   * For example, a MySQL-compatible wrapper can reuse the built-in MySQL dialect:
   *
   * {{{
   * JdbcDialects.registerDialectForUrlPrefix(
   *   "jdbc:aws-wrapper:mysql:",
   *   JdbcDialects.getBuiltInDialect("mysql"))
   * }}}
   *
   * @param urlPrefix The additional JDBC URL prefix.
   * @param dialect The existing dialect to use for URLs with the prefix.
   */
  @Since("4.3.0")
  def registerDialectForUrlPrefix(urlPrefix: String, dialect: JdbcDialect): Unit = synchronized {
    val prefix = normalizePrefix(urlPrefix)
    dialectsByUrlPrefix = ((prefix, dialect) :: dialectsByUrlPrefix.filterNot(_._1 == prefix))
      .sortBy { case (registeredPrefix, _) => -registeredPrefix.length }
  }

  /**
   * Unregister the dialect associated with an additional JDBC URL prefix. Does nothing if the
   * prefix is not registered.
   *
   * @param urlPrefix The additional JDBC URL prefix.
   */
  @Since("4.3.0")
  def unregisterDialectForUrlPrefix(urlPrefix: String): Unit = synchronized {
    val prefix = normalizePrefix(urlPrefix)
    dialectsByUrlPrefix = dialectsByUrlPrefix.filterNot(_._1 == prefix)
  }

  private def normalizePrefix(prefix: String): String = {
    val normalized = prefix.toLowerCase(Locale.ROOT)
    require(normalized.startsWith("jdbc:") && normalized.endsWith(":"),
      s"JDBC URL prefixes must start with 'jdbc:' and end with ':': $prefix")
    normalized
  }

  private def getDialectForUrlPrefix(url: String): Option[JdbcDialect] = {
    val normalizedUrl = url.toLowerCase(Locale.ROOT)
    dialectsByUrlPrefix.collectFirst {
      case (prefix, dialect) if normalizedUrl.startsWith(prefix) => dialect
    }
  }

  /**
   * Register a dialect for use on all new matching jdbc `org.apache.spark.sql.DataFrame`.
   * Reading an existing dialect will cause a move-to-front.
   *
   * @param dialect The new dialect.
   */
  def registerDialect(dialect: JdbcDialect) : Unit = {
    dialects = dialect :: dialects.filterNot(_ == dialect)
  }

  /**
   * Unregister a dialect. Does nothing if the dialect is not registered.
   *
   * @param dialect The jdbc dialect.
   */
  def unregisterDialect(dialect : JdbcDialect) : Unit = {
    dialects = dialects.filterNot(_ == dialect)
  }

  private[this] var dialects = List[JdbcDialect]()

  private def registerDialects(): Unit = {
    val loader = ServiceLoader.load(classOf[JdbcDialect], Utils.getContextOrSparkClassLoader)
    val iter = loader.iterator()
    while (iter.hasNext) {
      registerDialect(iter.next())
    }
  }
  registerDialects()

  private val builtInDialects: Map[String, JdbcDialect] = dialects.collect {
    case dialect: MySQLDialect => "mysql" -> dialect
    case dialect: PostgresDialect => "postgresql" -> dialect
    case dialect: DB2Dialect => "db2" -> dialect
    case dialect: MsSqlServerDialect => "sqlserver" -> dialect
    case dialect: DerbyDialect => "derby" -> dialect
    case dialect: OracleDialect => "oracle" -> dialect
    case dialect: TeradataDialect => "teradata" -> dialect
    case dialect: H2Dialect => "h2" -> dialect
    case dialect: SnowflakeDialect => "snowflake" -> dialect
    case dialect: DatabricksDialect => "databricks" -> dialect
  }.toMap

  /**
   * Return a built-in JDBC dialect by name. The lookup is case-insensitive. Supported names are
   * `mysql`, `postgresql`, `db2`, `sqlserver`, `derby`, `oracle`, `teradata`, `h2`, `snowflake`,
   * and `databricks`.
   *
   * @param name The name of the built-in JDBC dialect.
   */
  @Since("4.3.0")
  def getBuiltInDialect(name: String): JdbcDialect = {
    Option(name).flatMap(name => builtInDialects.get(name.toLowerCase(Locale.ROOT))).getOrElse {
      throw new SparkIllegalArgumentException(
        errorClass = "UNSUPPORTED_BUILT_IN_JDBC_DIALECT",
        messageParameters = Map(
          "name" -> String.valueOf(name),
          "supportedNames" -> builtInDialects.keys.toSeq.sorted.mkString(", ")))
    }
  }

  /**
   * Fetch the JdbcDialect class corresponding to a given database url.
   */
  def get(url: String): JdbcDialect = {
    val matchingDialects = dialects.filter(_.canHandle(url)) match {
      case Nil => getDialectForUrlPrefix(url).toList
      case matches => matches
    }
    matchingDialects.length match {
      case 0 => NoopDialect
      case 1 => matchingDialects.head
      case _ => new AggregatedDialect(matchingDialects)
    }
  }
}

/**
 * NOOP dialect object, always returning the neutral element.
 */
private[spark] object NoopDialect extends JdbcDialect {
  override def canHandle(url : String): Boolean = true
}
