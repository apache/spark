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

import java.sql.{Connection, ResultSet, ResultSetMetaData, SQLException, Statement, Types}

import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.anyString
import org.mockito.Mockito._
import org.scalatestplus.mockito.MockitoSugar

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.connector.expressions.{Expression, FieldReference, GeneralScalarExpression, LiteralValue}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions
import org.apache.spark.sql.types.{IntegerType, MetadataBuilder, StringType, StructType}
import org.apache.spark.unsafe.types.UTF8String

class PostgresDialectSuite extends SparkFunSuite with MockitoSugar {

  private val dialect = PostgresDialect()

  private def createJDBCOptions(extraOptions: Map[String, String]): JDBCOptions = {
    new JDBCOptions(Map(
      "url" -> "jdbc:postgresql://localhost:5432/test",
      "dbtable" -> "test_table"
    ) ++ extraOptions)
  }

  test("beforeFetch sets autoCommit=false with lowercase fetchsize") {
    val conn = mock[Connection]
    dialect.beforeFetch(conn, createJDBCOptions(Map("fetchsize" -> "100")))
    verify(conn).setAutoCommit(false)
  }

  test("beforeFetch sets autoCommit=false with camelCase fetchSize") {
    val conn = mock[Connection]
    dialect.beforeFetch(conn, createJDBCOptions(Map("fetchSize" -> "100")))
    verify(conn).setAutoCommit(false)
  }

  test("beforeFetch sets autoCommit=false with uppercase FETCHSIZE") {
    val conn = mock[Connection]
    dialect.beforeFetch(conn, createJDBCOptions(Map("FETCHSIZE" -> "100")))
    verify(conn).setAutoCommit(false)
  }

  test("beforeFetch does not set autoCommit when fetchSize is 0") {
    val conn = mock[Connection]
    dialect.beforeFetch(conn, createJDBCOptions(Map("fetchsize" -> "0")))
    verify(conn, never()).setAutoCommit(false)
  }

  test("SPARK-56251: getFetchSize: returns 1000 when not set (Postgres default)") {
    assert(dialect.getFetchSize(createJDBCOptions(Map.empty)) === 1000)
  }

  test("SPARK-56251: getFetchSize: base dialect returns 0 when not set") {
    val baseDialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = true
    }
    assert(baseDialect.getFetchSize(createJDBCOptions(Map.empty)) === 0)
  }

  test("SPARK-56251: beforeFetch sets autoCommit=false when using default fetchSize") {
    val conn = mock[Connection]
    // No explicit fetchsize - should use Postgres default (1000) and set autoCommit=false
    dialect.beforeFetch(conn, createJDBCOptions(Map.empty))
    verify(conn).setAutoCommit(false)
  }

  test("SPARK-59336: classify only SQLSTATE 42601 as a syntax error") {
    assert(dialect.isSyntaxErrorBestEffort(new SQLException("syntax error", "42601")))
    assert(!dialect.isSyntaxErrorBestEffort(new SQLException("access rule violation", "42000")))
    assert(!dialect.isSyntaxErrorBestEffort(new SQLException("permission denied", "42501")))
    assert(!dialect.isSyntaxErrorBestEffort(new SQLException("undefined table", "42P01")))
    assert(!dialect.isSyntaxErrorBestEffort(new SQLException("undefined column", "42703")))
    assert(!dialect.isSyntaxErrorBestEffort(new SQLException("undefined function", "42883")))
    assert(!dialect.isSyntaxErrorBestEffort(new SQLException("error without SQLSTATE")))
  }

  test("SPARK-61982: classify only SQLSTATE 42501 as a permission error") {
    assert(dialect.isPermissionDeniedException(new SQLException("permission denied", "42501")))
    assert(!dialect.isPermissionDeniedException(new SQLException("syntax error", "42601")))
    assert(!dialect.isPermissionDeniedException(new SQLException("access rule violation", "42000")))
    assert(!dialect.isPermissionDeniedException(new SQLException("undefined table", "42P01")))
    assert(!dialect.isPermissionDeniedException(new SQLException("error without SQLSTATE")))
  }

  test("updateExtraColumnMeta escapes a single quote in the table and column name") {
    // The array-dimension lookup embeds the table and column name as SQL string literals, so a
    // single quote in either must be escaped to keep the WHERE clause well-formed.
    val conn = mock[Connection]
    val stmt = mock[Statement]
    val rs = mock[ResultSet]
    val rsmd = mock[ResultSetMetaData]
    when(conn.createStatement()).thenReturn(stmt)
    when(stmt.executeQuery(anyString())).thenReturn(rs)
    when(rsmd.getColumnType(1)).thenReturn(Types.ARRAY)
    when(rsmd.getTableName(1)).thenReturn("ta'ble")
    when(rsmd.getColumnName(1)).thenReturn("co'l")

    dialect.updateExtraColumnMeta(conn, rsmd, 1, new MetadataBuilder())

    val sqlCaptor = ArgumentCaptor.forClass(classOf[String])
    verify(stmt).executeQuery(sqlCaptor.capture())
    assert(sqlCaptor.getValue.contains("pg_class.relname = 'ta''ble'"),
      s"Unexpected lookup SQL: ${sqlCaptor.getValue}")
    assert(sqlCaptor.getValue.contains("pg_attribute.attname = 'co''l'"),
      s"Unexpected lookup SQL: ${sqlCaptor.getValue}")
  }

  private def stringColumn(columns: StructType, name: String, remoteType: String): StructType =
    columns.add(name, StringType, nullable = true,
      new MetadataBuilder().putString("jdbcClientType", remoteType).build())

  private val likeColumns = Seq(
    "id" -> "uuid", "payload" -> "jsonb", "doc" -> "json", "status" -> "order_status",
    "address" -> "inet", "t" -> "text", "v" -> "varchar", "c" -> "bpchar", "q" -> "\"char\"",
    "q2" -> "char", "n" -> "name", "ci" -> "citext")
    .foldLeft(new StructType()) { case (columns, (name, remoteType)) =>
      stringColumn(columns, name, remoteType)
    }
    .add("note", StringType)
    .add("num", IntegerType, nullable = true,
      new MetadataBuilder().putString("jdbcClientType", "int4").build())

  private def like(name: String, column: String, value: String): Expression =
    new GeneralScalarExpression(name, Array[Expression](
      FieldReference(column), LiteralValue(UTF8String.fromString(value), StringType)))

  private def compile(expr: Expression, columns: StructType = likeColumns): Option[String] =
    dialect.compileExpressionWithColumns(expr, columns)

  test("SPARK-63317: LIKE on a column of a non-character type is not pushed down") {
    Seq("id", "payload", "doc", "status", "address").foreach { column =>
      Seq("STARTS_WITH", "ENDS_WITH", "CONTAINS").foreach { name =>
        assert(compile(like(name, column, "a")).isEmpty, s"$name on $column")
      }
    }
    val and = new Predicate("AND", Array[Expression](
      like("STARTS_WITH", "t", "a"), like("STARTS_WITH", "id", "a")))
    assert(compile(and).isEmpty)
    // An operand computed from such a column is declined too.
    val caseWhen = new GeneralScalarExpression("CASE_WHEN", Array[Expression](
      new Predicate("IS_NOT_NULL", Array[Expression](FieldReference("t"))), FieldReference("id")))
    val likeCaseWhen = new GeneralScalarExpression("STARTS_WITH", Array[Expression](
      caseWhen, LiteralValue(UTF8String.fromString("a"), StringType)))
    assert(compile(likeCaseWhen).isEmpty)
    assert(compile(likeCaseWhen, new StructType()).isDefined)
  }

  test("SPARK-63317: LIKE on a character column or a column of unknown type is pushed down") {
    Seq("t", "v", "c", "q", "q2", "n", "ci", "note").foreach { column =>
      assert(compile(like("STARTS_WITH", column, "a")) ===
        Some(s""""$column" LIKE 'a%' ESCAPE '\\'"""))
    }
    assert(compile(like("CONTAINS", "t", "a_b")) === Some(s""""t" LIKE '%a\\_b%' ESCAPE '\\'"""))
    // Without the columns, nothing is known about the remote types.
    assert(dialect.compileExpression(like("STARTS_WITH", "id", "a")) ===
      Some(s""""id" LIKE 'a%' ESCAPE '\\'"""))
    assert(compile(like("STARTS_WITH", "id", "a"), new StructType()) ===
      Some(s""""id" LIKE 'a%' ESCAPE '\\'"""))
    // A column whose type metadata is not a string is treated as of unknown type.
    val malformed = new StructType().add("id", StringType, nullable = true,
      new MetadataBuilder().putLong("jdbcClientType", 1L).build())
    assert(compile(like("STARTS_WITH", "id", "a"), malformed) ===
      Some(s""""id" LIKE 'a%' ESCAPE '\\'"""))
  }

  test("SPARK-63317: AggregatedDialect declines LIKE that PostgresDialect declines") {
    val custom = new JdbcDialect {
      override def canHandle(url: String): Boolean = url.startsWith("jdbc:postgresql")
    }
    Seq(
      new AggregatedDialect(List(custom, dialect)),
      new AggregatedDialect(List(dialect, custom))
    ).foreach { d =>
      assert(d.compileExpressionWithColumns(like("STARTS_WITH", "id", "a"), likeColumns).isEmpty,
        s"dialect=$d")
      assert(d.compileExpressionWithColumns(like("STARTS_WITH", "t", "a"), likeColumns) ===
        Some(s""""t" LIKE 'a%' ESCAPE '\\'"""), s"dialect=$d")
    }
    assert(new AggregatedDialect(List(custom, NoopDialect))
      .compileExpressionWithColumns(like("STARTS_WITH", "id", "a"), likeColumns) ===
      Some(s""""id" LIKE 'a%' ESCAPE '\\'"""))
    // A dialect whose compiler throws does not decline the expression.
    val throwing = new JdbcDialect {
      override def canHandle(url: String): Boolean = url.startsWith("jdbc:postgresql")
      override def compileExpression(expr: Expression): Option[String] =
        throw new IllegalStateException("unsupported")
    }
    assert(new AggregatedDialect(List(throwing, NoopDialect))
      .compileExpressionWithColumns(like("STARTS_WITH", "id", "a"), likeColumns) ===
      Some(s""""id" LIKE 'a%' ESCAPE '\\'"""))
  }

  test("SPARK-63317: other predicates on a column of a non-character type are pushed down") {
    val eq = new Predicate("=", Array[Expression](
      FieldReference("id"), LiteralValue(UTF8String.fromString("a"), StringType)))
    assert(compile(eq) === Some(""""id" = 'a'"""))
    val isNull = new Predicate("IS_NULL", Array[Expression](FieldReference("payload")))
    assert(compile(isNull) === Some(""""payload" IS NULL"""))
  }
}
