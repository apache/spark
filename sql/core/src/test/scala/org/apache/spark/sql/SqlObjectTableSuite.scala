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

package org.apache.spark.sql

import org.apache.spark.{SparkException, SparkRuntimeException}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.{SharedSparkSession, SQLTestUtils}
import org.apache.spark.sql.types.{ArrayType, IntegerType, MapType, SqlObjectType, StringType, StructField, StructType}

/** Tests for OBJECT columns of data source tables in the session catalog. */
trait SqlObjectTableSuiteBase extends QueryTest with SQLTestUtils {

  private def withObjectType[T](enabled: Boolean = true)(f: => T): Unit =
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled.toString)(f)

  private def columnTypes(table: String): Map[String, String] =
    sql(s"DESCRIBE TABLE $table").collect().map(r => r.getString(0) -> r.getString(1)).toMap

  private val columns = "id INT, o OBJECT<a INT, B STRING, n OBJECT<x INT, y STRUCT<z: INT>>>, " +
    "l ARRAY<OBJECT<k INT>>, m MAP<STRING, OBJECT<v INT>>, s STRUCT<`p.q`: OBJECT<`r s` INT>>"

  private val describedTypes = Map(
    "id" -> "int",
    "o" -> "object<a:int,B:string,n:object<x:int,y:struct<z:int>>>",
    "l" -> "array<object<k:int>>",
    "m" -> "map<string,object<v:int>>",
    "s" -> "struct<p.q:object<r s:int>>")

  private val rows = Seq(
    Row(1, Row(1, "b", Row(5, Row(6))), Seq(Row(7), null), Map("p" -> Row(8)), Row(Row(9))),
    Row(2, null, null, null, null))

  private def insertRows(table: String): Unit = {
    sql(s"""INSERT INTO $table VALUES
           |  (1, object('a', 1, 'B', 'b', 'n', object('x', 5, 'y', named_struct('z', 6))),
           |   array(object('k', 7), NULL), map('p', object('v', 8)),
           |   named_struct('p.q', object('r s', 9)))""".stripMargin)
    sql(s"INSERT INTO $table (id) VALUES (2)")
  }

  Seq("parquet", "orc", "json").foreach { format =>
    test(s"SPARK-63483: OBJECT columns of a $format table") {
      withObjectType() {
        withTable("t", "t2") {
          sql(s"CREATE TABLE t ($columns) USING $format")
          insertRows("t")
          checkAnswer(sql("SELECT * FROM t"), rows)
          assert(columnTypes("t") === describedTypes)
          checkAnswer(
            sql("SELECT o.a, o.n.y.z, l[0].k, m['p'].v, s.`p.q`.`r s` FROM t WHERE o.n.x = 5"),
            Row(1, 6, 7, 8, 9))
          checkAnswer(sql("SELECT id FROM t WHERE o IS NULL"), Row(2))

          sql(s"CREATE TABLE t2 USING $format AS SELECT * FROM t")
          checkAnswer(sql("SELECT * FROM t2"), rows)
          assert(columnTypes("t2") === describedTypes)
          sql("INSERT OVERWRITE t2 SELECT * FROM t WHERE id = 2")
          checkAnswer(sql("SELECT * FROM t2"), rows.last)
        }
      }
    }
  }

  test("SPARK-63483: the catalog returns the OBJECT types of a table") {
    withObjectType() {
      withTable("t") {
        sql(s"CREATE TABLE t ($columns) USING parquet")
        val schema = spark.sessionState.catalog.getTableMetadata(TableIdentifier("t")).schema
        assert(schema("o").dataType === SqlObjectType(Array(
          StructField("a", IntegerType),
          StructField("B", StringType),
          StructField("n", SqlObjectType(Array(
            StructField("x", IntegerType),
            StructField("y", new StructType().add("z", IntegerType))))))))
        assert(schema("l").dataType ===
          ArrayType(SqlObjectType(Array(StructField("k", IntegerType)))))
        assert(schema("m").dataType ===
          MapType(StringType, SqlObjectType(Array(StructField("v", IntegerType)))))
        assert(schema.forall(_.metadata.json == "{}"))
      }
    }
  }

  test("SPARK-63483: INSERT into an OBJECT column uses the OBJECT assignment rules") {
    withObjectType() {
      withTable("t") {
        sql("CREATE TABLE t (id INT, o OBJECT<a INT, b STRING>) USING parquet")
        sql("INSERT INTO t (o, id) VALUES (object('a', 1S, 'b', NULL), 1)")
        checkAnswer(sql("SELECT * FROM t"), Row(1, Row(1, null)))
        checkError(
          exception = intercept[AnalysisException] {
            sql("INSERT INTO t VALUES (2, object('b', 'x', 'a', 1))")
          },
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.UNEXPECTED_COLUMN_NAME",
          parameters = Map(
            "tableName" -> "`spark_catalog`.`default`.`t`",
            "colName" -> "`o`",
            "order" -> "0",
            "expected" -> "`a`",
            "found" -> "`b`"))
      }
    }
  }

  test("SPARK-63483: a table with OBJECT columns stays usable while the type is disabled") {
    withTable("t", "t2") {
      withObjectType() {
        sql(s"CREATE TABLE t ($columns) USING parquet")
        insertRows("t")
      }
      withObjectType(enabled = false) {
        spark.catalog.refreshTable("t")
        checkAnswer(sql("SELECT * FROM t"), rows)
        checkAnswer(sql("SELECT o.n.x FROM t WHERE o.a = 1"), Row(5))
        assert(columnTypes("t") === describedTypes)
        sql("INSERT INTO t SELECT * FROM t WHERE id = 1")
        checkAnswer(sql("SELECT count(*) FROM t"), Row(3))
        checkError(
          exception = intercept[SparkException] {
            sql("CREATE TABLE t2 (o OBJECT<a INT>) USING parquet")
          },
          condition = "FEATURE_NOT_ENABLED",
          parameters = Map(
            "featureName" -> "OBJECT type",
            "configKey" -> "spark.sql.objectType.enabled",
            "configValue" -> "true"))
        sql("DROP TABLE t")
      }
    }
  }

  test("SPARK-63483: OBJECT columns with a DEFAULT") {
    withTable("t") {
      withObjectType() {
        sql("CREATE TABLE t (id INT) USING parquet")
        sql("INSERT INTO t VALUES (1)")
        sql("ALTER TABLE t ADD COLUMN o OBJECT<a INT, b STRING> DEFAULT object('a', 1, 'b', 'x')")
        sql("INSERT INTO t (id) VALUES (2)")
        sql("INSERT INTO t VALUES (3, DEFAULT), (4, NULL)")
        checkAnswer(
          sql("SELECT * FROM t"),
          Seq(Row(1, Row(1, "x")), Row(2, Row(1, "x")), Row(3, Row(1, "x")), Row(4, null)))
      }
      // The rows written before the column was added take the stored value of the DEFAULT.
      withObjectType(enabled = false) {
        spark.catalog.refreshTable("t")
        checkAnswer(sql("SELECT o FROM t WHERE id = 1"), Row(Row(1, "x")))
      }
    }
  }

  test("SPARK-63483: CHAR and VARCHAR attributes of a table column") {
    val charVarchar = "c CHAR(3), v VARCHAR(3)"
    Seq(
      Nil,
      Seq(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true"),
      Seq(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true")).foreach { confs =>
      withClue(s"$confs: ") {
        withSQLConf(confs :+ (SQLConf.OBJECT_TYPE_ENABLED.key -> "true"): _*) {
          withTable("t") {
            sql(s"CREATE TABLE t (id INT, o OBJECT<$charVarchar>, l ARRAY<OBJECT<$charVarchar>>, " +
              s"m MAP<STRING, OBJECT<$charVarchar>>, n OBJECT<i STRUCT<$charVarchar>>, " +
              "o5 OBJECT<c CHAR(5), v STRING>) USING parquet")
            val value = "object('c', 'a', 'v', 'b')"
            sql(s"INSERT INTO t VALUES (1, $value, array($value, NULL), map('k', $value), " +
              s"object('i', named_struct('c', 'a', 'v', 'b')), $value)")
            sql("INSERT INTO t (id) VALUES (2)")
            // CHAR values are padded and NULL stays NULL.
            val padded = Row("a  ", "b")
            checkAnswer(
              sql("SELECT * FROM t"),
              Seq(
                Row(1, padded, Seq(padded, null), Map("k" -> padded), Row(padded),
                  Row("a    ", "b")),
                Row(2, null, null, null, null, null)))
            checkAnswer(sql("SELECT length(o.c), length(o.v) FROM t WHERE id = 1"), Row(3, 1))
            // The shorter CHAR of a comparison is padded.
            checkAnswer(sql("SELECT id FROM t WHERE o = o5"), Row(1))
            assert(columnTypes("t") === Map(
              "id" -> "int",
              "o" -> "object<c:char(3),v:varchar(3)>",
              "l" -> "array<object<c:char(3),v:varchar(3)>>",
              "m" -> "map<string,object<c:char(3),v:varchar(3)>>",
              "n" -> "object<i:struct<c:char(3),v:varchar(3)>>",
              "o5" -> "object<c:char(5),v:string>"))
            // Too long values are rejected, also below other types.
            Seq(
              "o" -> "object('c', 'abcd', 'v', 'b')",
              "o" -> "object('c', 'a', 'v', 'abcd')",
              "l" -> "array(object('c', 'abcd', 'v', 'b'))",
              "m" -> "map('k', object('c', 'abcd', 'v', 'b'))",
              "n" -> "object('i', named_struct('c', 'abcd', 'v', 'b'))").foreach {
              case (column, tooLong) =>
                val e = intercept[Exception] {
                  sql(s"INSERT INTO t (id, $column) VALUES (3, $tooLong)")
                }
                val cause = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
                  .collectFirst { case s: SparkRuntimeException => s }
                assert(cause.map(_.getCondition) === Some("EXCEED_LIMIT_LENGTH"), tooLong)
            }
          }
        }
      }
    }
  }

  test("SPARK-63483: partitioned and bucketed tables with an OBJECT data column") {
    withObjectType() {
      withTable("p", "b", "l") {
        sql("CREATE TABLE p (o OBJECT<a INT>, part INT) USING parquet PARTITIONED BY (part)")
        sql("INSERT INTO p PARTITION (part = 1) VALUES (object('a', 1))")
        sql("INSERT INTO p VALUES (object('a', 2), 2)")
        checkAnswer(sql("SELECT * FROM p WHERE part = 2 AND o.a = 2"), Row(Row(2), 2))
        sql("CREATE TABLE b (id INT, o OBJECT<a INT>) USING parquet " +
          "CLUSTERED BY (id) INTO 2 BUCKETS")
        sql("INSERT INTO b VALUES (1, object('a', 1))")
        checkAnswer(sql("SELECT * FROM b"), Row(1, Row(1)))
        sql("CREATE TABLE l LIKE p")
        assert(columnTypes("l")("o") === "object<a:int>")
      }
    }
  }
}

class SqlObjectTableSuite extends SqlObjectTableSuiteBase with SharedSparkSession
