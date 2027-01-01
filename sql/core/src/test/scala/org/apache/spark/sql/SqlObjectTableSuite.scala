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

import java.util.Locale

import org.apache.spark.{SparkException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.CollationKey
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.connector.catalog.InMemoryTableCatalog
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

  // Each entry is a type and a function that creates its values from the text of names and values.
  protected val rowTypes = Seq("STRUCT" -> "named_struct", "OBJECT" -> "object")

  private def errorCondition(f: => Any): String = {
    val e = intercept[Exception](f)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
      .collect { case t: SparkThrowable if t.getCondition != null => t.getCondition }
      .toSeq.last
  }

  test("SPARK-63483: CHAR attributes with spark.sql.charAsVarchar") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CHAR_AS_VARCHAR.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (o OBJECT<c CHAR(3)>, l ARRAY<OBJECT<c CHAR(3)>>) USING parquet")
        assert(columnTypes("t") ===
          Map("o" -> "object<c:varchar(3)>", "l" -> "array<object<c:varchar(3)>>"))
        sql("INSERT INTO t VALUES (object('c', 'a'), array(object('c', 'b')))")
        checkAnswer(sql("SELECT * FROM t"), Row(Row("a"), Seq(Row("b"))))
        Seq("object('c', 'abcd'), NULL", "NULL, array(object('c', 'abcd'))").foreach { values =>
          assert(errorCondition(sql(s"INSERT INTO t VALUES ($values)")) === "EXCEED_LIMIT_LENGTH")
        }
      }
    }
  }

  test("SPARK-63483: a view over an OBJECT whose attribute became CHAR") {
    withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
      for ((rowType, create) <- rowTypes; mode <- Seq("BINDING", "COMPENSATION")) {
        withClue(s"$rowType, $mode: ") {
          withObjectType() {
            withTable("t") {
              withView("v") {
                def createTable(a: String): Unit = sql(s"CREATE TABLE t (" +
                  s"o $rowType<a: $a, b: CHAR(3)>, l ARRAY<$rowType<a: $a, b: CHAR(3)>>) " +
                  "USING parquet")
                createTable("STRING")
                sql(s"CREATE VIEW v WITH SCHEMA $mode AS SELECT * FROM t")
                sql("DROP TABLE t")
                createTable("CHAR(3)")
                val value = s"$create('a', 'x', 'b', 'y')"
                sql(s"INSERT INTO t VALUES ($value, array($value))")
                checkAnswer(
                  sql("SELECT * FROM v"), Row(Row("x  ", "y  "), Seq(Row("x  ", "y  "))))
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-63483: reads pad CHAR attributes that the files don't have padded") {
    Seq("true", "false").foreach { inScan =>
      Seq("true", "false").foreach { vectorized =>
        rowTypes.foreach { case (rowType, create) =>
          withClue(s"in scan: $inScan, vectorized: $vectorized, $rowType: ") {
            withObjectType() {
              withSQLConf(
                  SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
                  SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan,
                  SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> vectorized,
                  SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized) {
                withTempPath { path =>
                  sql(s"SELECT 'x' AS c, $create('c', 'a') AS o, array($create('c', 'b')) AS l")
                    .write.parquet(path.getCanonicalPath)
                  withTable("t") {
                    sql(s"CREATE TABLE t (c CHAR(3), o $rowType<c: CHAR(3)>, " +
                      s"l ARRAY<$rowType<c: CHAR(3)>>) USING parquet LOCATION '${path.toURI}'")
                    checkAnswer(sql("SELECT * FROM t"),
                      Row("x  ", Row("a  "), Seq(Row("b  "))))
                    checkAnswer(sql("SELECT length(o.c), length(l[0].c) FROM t"), Row(3, 3))
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-63483: UNION widens VARCHAR attributes") {
    rowTypes.foreach { case (rowType, create) =>
      withClue(s"$rowType: ") {
        withObjectType() {
          withTable("t3", "t5", "u", "v") {
            Seq(3, 5).foreach { n =>
              sql(s"CREATE TABLE t$n (o $rowType<v: VARCHAR($n)>, v VARCHAR($n)) USING parquet")
              sql(s"INSERT INTO t$n VALUES ($create('v', '${"a" * n}'), '${"b" * n}')")
            }
            sql("CREATE TABLE u USING parquet AS SELECT o FROM t3 UNION ALL SELECT o FROM t5")
            assert(columnTypes("u")("o") === s"${rowType.toLowerCase(Locale.ROOT)}<v:varchar(5)>")
            checkAnswer(sql("SELECT o.v FROM u"), Seq(Row("aaa"), Row("aaaaa")))
            // The catalog does not store the internal metadata of the UNION, also in a field.
            sql(s"CREATE TABLE v USING parquet AS SELECT $create('a', v) AS o FROM " +
              "(SELECT v FROM t3 UNION ALL SELECT v FROM t5)")
            val fields = spark.sessionState.catalog.getTableMetadata(TableIdentifier("v"))
              .schema.head.dataType match {
                case StructType(fields) => fields
                case SqlObjectType(fields) => fields
              }
            assert(!fields.head.metadata.json.contains("__union"))
          }
        }
      }
    }
  }

  /** `charType` and `charValue` add an attribute to each STRUCT and OBJECT. */
  protected def checkNotNullEnforced(charType: String, charValue: String): Unit = {
    withSQLConf(SQLConf.FILE_SOURCE_INSERT_ENFORCE_NOT_NULL.key -> "true") {
      rowTypes.foreach { case (rowType, create) =>
        withClue(s"$rowType: ") {
          withObjectType() {
            withTable("t") {
              sql(s"CREATE TABLE t (o $rowType<a: INT NOT NULL$charType>, " +
                s"l ARRAY<$rowType<a: INT NOT NULL$charType>>) USING parquet")
              val value = s"$create('a', 1$charValue)"
              sql(s"INSERT INTO t VALUES ($value, array($value))")
              val nullField = s"$create('a', CAST(NULL AS INT)$charValue)"
              Seq(s"$nullField, NULL", s"NULL, array($nullField)").foreach { values =>
                assert(errorCondition(sql(s"INSERT INTO t VALUES ($values)")) ===
                  "NOT_NULL_ASSERT_VIOLATION")
              }
              checkAnswer(sql("SELECT o.a, l[0].a FROM t"), Row(1, 1))
            }
          }
        }
      }
    }
  }

  test("SPARK-63483: NOT NULL attributes with enforceNotNull") {
    checkNotNullEnforced("", "")
  }

  test("SPARK-63483: OBJECT columns are checked like STRUCT columns") {
    withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "false") {
      rowTypes.foreach { case (rowType, create) =>
        withClue(s"$rowType: ") {
          withObjectType() {
            withTable("t", "c") {
              assert(errorCondition(sql(
                s"CREATE TABLE t (o $rowType<m: MAP<STRING COLLATE UNICODE_CI, INT>>) " +
                  "USING parquet")) === "UNSUPPORTED_FEATURE.COLLATIONS_IN_MAP_KEYS")
              assert(errorCondition(sql(
                s"CREATE TABLE t USING parquet AS SELECT $create('a', " +
                  "c1 || c2) AS o FROM VALUES ('a' COLLATE UNICODE, 'b' COLLATE UNICODE_CI) " +
                  "AS v(c1, c2)")) === "INDETERMINATE_COLLATION_IN_SCHEMA")
              withTempPath { path =>
                assert(errorCondition(
                  sql(s"SELECT 1 AS id, $create() AS o").write.parquet(path.getCanonicalPath)) ===
                  "EMPTY_SCHEMA_NOT_SUPPORTED_FOR_DATASOURCE")
              }
              sql(s"CREATE TABLE c (o $rowType<A: INT>, l ARRAY<$rowType<b: INT>>) " +
                "USING parquet CLUSTER BY (o.a, l.b)")
              assert(spark.sessionState.catalog.getTableMetadata(TableIdentifier("c"))
                .clusterBySpec.get.columnNames.map(_.fieldNames.toSeq) ===
                Seq(Seq("o", "A"), Seq("l", "b")))
            }
          }
        }
      }
    }
  }

  test("SPARK-63483: IN pads the CHAR attributes of all its columns") {
    withObjectType() {
      rowTypes.foreach { case (rowType, create) =>
        withClue(rowType) {
          withTable("t") {
            def column(name: String, length: Int): String =
              s"$name $rowType<c: CHAR($length)>, ${name}l ARRAY<$rowType<c: CHAR($length)>>, " +
                s"${name}n $rowType<i: $rowType<c: CHAR($length)>>"
            def values(c: String): String =
              s"$create('c', '$c'), array($create('c', '$c')), $create('i', $create('c', '$c'))"
            sql(s"CREATE TABLE t (${column("o", 3)}, ${column("p", 5)}, ${column("q", 4)}) " +
              "USING parquet")
            sql(s"INSERT INTO t VALUES (${values("a")}, ${values("a")}, ${values("b")})")
            Seq("", "l", "n").foreach { suffix =>
              val Seq(o, p, q) = Seq("o", "p", "q").map(_ + suffix)
              // The matching column comes first or last, and is longer or shorter.
              checkAnswer(
                sql(s"SELECT $o IN ($p, $q), $o IN ($q, $p), $p IN ($q, $o), $q IN ($o, $p) " +
                  "FROM t"),
                Row(true, true, true, false))
              checkAnswer(sql(s"SELECT count(*) FROM t WHERE $o IN ($p, $q)"), Row(1))
            }
          }
        }
      }
    }
  }

  test("SPARK-63483: IN over CHAR attributes whose names need quotes") {
    withObjectType() {
      rowTypes.foreach { case (rowType, create) =>
        withClue(rowType) {
          withTable("t") {
            sql(s"CREATE TABLE t (o $rowType<`b c`: CHAR(3)>, p $rowType<`b c`: CHAR(5)>, " +
              s"q $rowType<`B c`: CHAR(3)>) USING parquet")
            sql(s"INSERT INTO t VALUES ($create('b c', 'x'), $create('b c', 'x'), " +
              s"$create('B c', 'x'))")
            Seq("o IN (p)", "o IN (p, NULL)", "p IN (NULL, o)", "o IN (p, o)").foreach { in =>
              checkAnswer(sql(s"SELECT count(*) FROM t WHERE $in"), Row(1))
            }
            if (rowType == "OBJECT") {
              // Type coercion casts the value or an element.
              Seq("q IN (p)", "q IN (p, NULL)", "q IN (p, q)", "p IN (NULL, q)").foreach { in =>
                checkAnswer(sql(s"SELECT count(*) FROM t WHERE $in"), Row(1))
              }
            }
          }
        }
      }
    }
  }

  Seq(true, false).foreach { singlePass =>
    test("SPARK-63483: CHAR attributes are padded when a comparison casts a column, " +
        s"singlePass=$singlePass") {
      def checkQuery(query: String, expected: Seq[Row]): Unit = withClue(s"$query: ") {
        var df: DataFrame = null
        // The single-pass analyzer cannot analyze the DDL here, or the plan of `collect`.
        withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          df = sql(query)
        }
        checkAnswer(df, expected)
      }
      withObjectType() {
        // The types of the two columns, and the text of a value in each.
        Seq(
          ("OBJECT<A CHAR(3)>", "object('A', 'x')", "OBJECT<a CHAR(5)>", "object('a', 'x')"),
          ("OBJECT<c CHAR(3), n INT>", "object('c', 'x', 'n', 1)",
            "OBJECT<c CHAR(5), n BIGINT>", "object('c', 'x', 'n', 1)"),
          ("ARRAY<OBJECT<A CHAR(3)>>", "array(object('A', 'x'))",
            "ARRAY<OBJECT<a CHAR(5)>>", "array(object('a', 'x'))"),
          ("STRUCT<i: OBJECT<A CHAR(3)>>", "named_struct('i', object('A', 'x'))",
            "STRUCT<i: OBJECT<a CHAR(5)>>", "named_struct('i', object('a', 'x'))")).foreach {
          case (oType, o, pType, p) =>
            withClue(s"$oType, $pType: ") {
              withTable("t", "u") {
                sql(s"CREATE TABLE t (id INT, o $oType, p $pType) USING parquet")
                sql(s"INSERT INTO t VALUES (1, $o, $p)")
                sql(s"CREATE TABLE u (id INT, q $pType, r $oType) USING parquet")
                sql(s"INSERT INTO u VALUES (1, $p, $o)")
                Seq(
                  "o = p", "p = o", "o <=> p", "o >= p", "NOT o < p", "o IN (p)", "p IN (o)",
                  "o IN (p, o)", "p IN (NULL, o)",
                  "o IN (SELECT q FROM u)", "p IN (SELECT r FROM u)",
                  "(id, o) IN (SELECT id, q FROM u)", "(o, p) IN (SELECT q, r FROM u)",
                  "(p, o) IN (SELECT q, q FROM u)",
                  "EXISTS (SELECT 1 FROM u WHERE q = o)", "EXISTS (SELECT 1 FROM u WHERE r = p)",
                  "EXISTS (SELECT 1 FROM u WHERE o IN (q))").foreach { condition =>
                  checkQuery(s"SELECT id FROM t WHERE $condition", Seq(Row(1)))
                }
                Seq("o <> p", "o < p", "o NOT IN (p)", "o NOT IN (SELECT q FROM u)").foreach {
                  condition => checkQuery(s"SELECT id FROM t WHERE $condition", Nil)
                }
                checkQuery("SELECT t.id FROM t JOIN u ON o = q", Seq(Row(1)))
                // The single-pass analyzer doesn't support grouping by a row value.
                if (!singlePass) {
                  checkQuery(
                    "SELECT (o, p) = (p, o) FROM t GROUP BY (o, p), (p, o)", Seq(Row(true)))
                }
              }
            }
        }
        // `c3` and `s` are padded in a projection over the subquery, and `r` below the cast.
        withTable("t", "u") {
          sql("CREATE TABLE t (id INT, c5 CHAR(5), q OBJECT<a CHAR(5)>, p OBJECT<a CHAR(5)>) " +
            "USING parquet")
          sql("INSERT INTO t VALUES (1, 'x', object('a', 'x'), object('a', 'x'))")
          sql("CREATE TABLE u (c3 CHAR(3), s OBJECT<a CHAR(3)>, r OBJECT<A CHAR(3)>) " +
            "USING parquet")
          sql("INSERT INTO u VALUES ('x', object('a', 'x'), object('A', 'x'))")
          Seq("(c5, p) IN (SELECT c3, r FROM u)", "(p, c5) IN (SELECT r, c3 FROM u)",
            "(q, p) IN (SELECT s, r FROM u)").foreach { condition =>
            checkQuery(s"SELECT id FROM t WHERE $condition", Seq(Row(1)))
            checkQuery(s"SELECT $condition FROM t", Seq(Row(true)))
          }
        }
      }
    }
  }

  test("SPARK-63483: a cast in a comparison doesn't match attribute names in another case") {
    withObjectType() {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        withTable("t") {
          sql("CREATE TABLE t (o OBJECT<A CHAR(3)>, p OBJECT<a CHAR(5)>) USING parquet")
          val e = intercept[AnalysisException](sql("SELECT * FROM t WHERE o = p"))
          assert(e.getCondition.startsWith("DATATYPE_MISMATCH"))
        }
      }
    }
  }

  test("SPARK-63483: a join on OBJECT columns with collated CHAR attributes uses collation keys") {
    withObjectType() {
      withTable("t", "u") {
        sql("CREATE TABLE t (o OBJECT<A CHAR(3) COLLATE UTF8_LCASE>) USING parquet")
        sql("CREATE TABLE u (p OBJECT<a CHAR(5) COLLATE UTF8_LCASE>) USING parquet")
        sql("INSERT INTO t VALUES (object('A', 'x'))")
        sql("INSERT INTO u VALUES (object('a', 'X'))")
        val df = sql("SELECT count(*) FROM t JOIN u ON o = p")
        checkAnswer(df, Row(1))
        val keys = df.queryExecution.optimizedPlan.collect {
          case ExtractEquiJoinKeys(_, left, right, _, _, _, _, _) => left ++ right
        }.flatten
        assert(keys.length === 2)
        keys.foreach(key => assert(key.exists(_.isInstanceOf[CollationKey]), key))
      }
    }
  }

  test("SPARK-63483: the error for OBJECT columns that cannot be compared") {
    withObjectType() {
      withTable("t") {
        sql("CREATE TABLE t (o OBJECT<a CHAR(3)>, p OBJECT<b CHAR(5)>, " +
          "q OBJECT<a CHAR(5), c INT>, s STRUCT<a: CHAR(5)>) USING parquet")
        Seq("p", "q", "s").foreach { other =>
          val e = intercept[AnalysisException](sql(s"SELECT * FROM t WHERE o = $other"))
          assert(e.getCondition.startsWith("DATATYPE_MISMATCH"))
          assert(e.getMessageParameters.get("sqlExpr") === s"\"(o = $other)\"")
        }
      }
    }
  }

  test("SPARK-63483: the error for STRUCT columns with CHAR fields and different field counts") {
    withTable("t") {
      sql("CREATE TABLE t (s STRUCT<a: CHAR(3)>, s2 STRUCT<a: CHAR(5), b: INT>) USING parquet")
      Seq(true, false).foreach { enabled =>
        withObjectType(enabled) {
          Seq("s = s2", "s2 = s").foreach { condition =>
            val e = intercept[AnalysisException](sql(s"SELECT * FROM t WHERE $condition"))
            assert(e.getCondition.startsWith("DATATYPE_MISMATCH"))
            assert(e.getMessageParameters.get("sqlExpr") === s"\"($condition)\"")
          }
        }
      }
    }
  }

  test("SPARK-63483: a cached table and SHOW CREATE TABLE") {
    withObjectType() {
      withTable("t", "t2") {
        sql("CREATE TABLE t (id INT, o OBJECT<a INT, `b c` CHAR(3)>) USING parquet")
        sql("INSERT INTO t VALUES (1, object('a', 1, 'b c', 'x'))")
        sql("CACHE TABLE t")
        checkAnswer(sql("SELECT o, o.`b c` FROM t"), Row(Row(1, "x  "), "x  "))
        sql("UNCACHE TABLE t")
        assert(columnTypes("t")("o") === "object<a:int,b c:char(3)>")
        val ddl = sql("SHOW CREATE TABLE t").head().getString(0)
        sql("DROP TABLE t")
        sql(ddl)
        // As for a STRUCT, the statement also has the default collation of a nested CHAR.
        assert(columnTypes("t")("o") === "object<a:int,b c:char(3) collate UTF8_BINARY>")
        checkAnswer(sql("SELECT * FROM t"), Nil)
      }
    }
  }

  Seq("parquet", "orc", "json").foreach { format =>
    test(s"SPARK-63487: change columns of a $format table between STRUCT and OBJECT") {
      withObjectType() {
        withTable("t") {
          sql("CREATE TABLE t (id INT, " +
            "s STRUCT<a: INT COMMENT 'ca', c: CHAR(2), n: STRUCT<x: INT>>, " +
            s"l ARRAY<STRUCT<k: INT>>, part INT) USING $format PARTITIONED BY (part)")
          sql("INSERT INTO t VALUES (" +
            "1, named_struct('a', 1, 'c', 'c', 'n', named_struct('x', 2)), " +
            "array(named_struct('k', 3)), 1)")
          val before = spark.table("t").schema

          sql("ALTER TABLE t ALTER COLUMN s TYPE OBJECT<a INT, c CHAR(2), n OBJECT<x INT>>")
          sql("ALTER TABLE t ALTER COLUMN l TYPE ARRAY<OBJECT<k INT>>")
          assert(columnTypes("t")("s") === "object<a:int,c:char(2),n:object<x:int>>")
          assert(columnTypes("t")("l") === "array<object<k:int>>")
          sql("INSERT INTO t VALUES (2, object('a', 4, 'c', 'd', 'n', object('x', 5)), " +
            "array(object('k', 6)), 1)")
          val expected = Seq(Row(1, Row(1, "c ", Row(2)), Seq(Row(3)), 1),
            Row(2, Row(4, "d ", Row(5)), Seq(Row(6)), 1))
          checkAnswer(sql("SELECT * FROM t"), expected)
          checkAnswer(sql("SELECT id FROM t WHERE s.n = object('x', 2)"), Row(1))

          sql("ALTER TABLE t ALTER COLUMN s TYPE STRUCT<a: INT, c: CHAR(2), n: STRUCT<x: INT>>")
          sql("ALTER TABLE t ALTER COLUMN l TYPE ARRAY<STRUCT<k: INT>>")
          checkAnswer(sql("SELECT * FROM t"), expected)
          assert(spark.table("t").schema === before)
        }
      }
    }
  }

  test("SPARK-63487: unsupported changes of STRUCT and OBJECT columns") {
    withObjectType() {
      withTable("t", "b") {
        sql("CREATE TABLE t (s STRUCT<a: INT>, o OBJECT<a INT>, " +
          "d STRUCT<a: INT> DEFAULT named_struct('a', 1)) USING parquet")
        Seq(
          "ALTER COLUMN s TYPE OBJECT<b INT>" -> "NOT_SUPPORTED_CHANGE_COLUMN",
          "ALTER COLUMN s TYPE OBJECT<a BIGINT>" -> "NOT_SUPPORTED_CHANGE_COLUMN",
          "ALTER COLUMN d TYPE OBJECT<a INT>" -> "CANNOT_UPDATE_FIELD.STRUCT_OBJECT_WITH_DEFAULT",
          // The session catalog does not support these for a STRUCT either.
          "ADD COLUMN s.b INT" -> "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          "ADD COLUMN o.b INT" -> "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          "RENAME COLUMN s.a TO b" -> "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          "RENAME COLUMN o.a TO b" -> "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          "DROP COLUMN s.a" -> "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          "DROP COLUMN o.a" -> "UNSUPPORTED_FEATURE.TABLE_OPERATION"
        ).foreach { case (change, condition) =>
          val e = intercept[AnalysisException](sql(s"ALTER TABLE t $change"))
          assert(e.getCondition === condition, change)
        }
        sql("CREATE TABLE b (s STRUCT<a: INT>) USING parquet CLUSTERED BY (s) INTO 2 BUCKETS")
        val e = intercept[AnalysisException](sql("ALTER TABLE b ALTER COLUMN s TYPE OBJECT<a INT>"))
        assert(e.getCondition === "NOT_SUPPORTED_CHANGE_COLUMN")
        withObjectType(enabled = false) {
          val e = intercept[SparkException](
            sql("ALTER TABLE t ALTER COLUMN s TYPE OBJECT<a INT>"))
          assert(e.getCondition === "FEATURE_NOT_ENABLED")
        }
        assert(Seq("s", "o", "d").map(columnTypes("t")) ===
          Seq("struct<a:int>", "object<a:int>", "struct<a:int>"))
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

class SqlObjectTableSuite extends SqlObjectTableSuiteBase with SharedSparkSession {

  // Not in the base class: a table with a CHAR attribute that is loaded from the Hive metastore
  // has no nested NOT NULL, because `CharVarcharUtils.getRawSchema` takes the type from the type
  // string. This is the same for a STRUCT.
  test("SPARK-63483: NOT NULL attributes with enforceNotNull beside a CHAR attribute") {
    checkNotNullEnforced(", c: CHAR(3)", ", 'c', 'x'")
  }

  // A table of the session catalog is read with nullable attributes, so this needs a v2 catalog.
  test("SPARK-63483: NOT NULL attributes stay NOT NULL when a comparison pads CHAR attributes") {
    def check(query: String, expected: Seq[Row]): Unit =
      withClue(s"$query: ")(checkAnswer(sql(query), expected))
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL.key -> "false",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      // The types of the two columns, and the text of a value in each.
      Seq(
        ("OBJECT<a INT NOT NULL, c CHAR(3)>", "OBJECT<a BIGINT NOT NULL, c CHAR(5)>",
          "object('a', 1, 'c', 'x')", "object('a', 1, 'c', 'x')"),
        ("OBJECT<a INT NOT NULL, c CHAR(3)>", "OBJECT<a INT NOT NULL, c CHAR(5)>",
          "object('a', 1, 'c', 'x')", "object('a', 1, 'c', 'x')"),
        ("OBJECT<A CHAR(3) NOT NULL>", "OBJECT<a CHAR(5) NOT NULL>",
          "object('A', 'x')", "object('a', 'x')"),
        ("OBJECT<n OBJECT<a INT NOT NULL, c CHAR(3)> NOT NULL>",
          "OBJECT<n OBJECT<a BIGINT NOT NULL, c CHAR(5)> NOT NULL>",
          "object('n', object('a', 1, 'c', 'x'))", "object('n', object('a', 1, 'c', 'x'))"),
        ("ARRAY<OBJECT<a INT NOT NULL, c CHAR(3)>>",
          "ARRAY<OBJECT<a BIGINT NOT NULL, c CHAR(5)>>",
          "array(object('a', 1, 'c', 'x'))", "array(object('a', 1, 'c', 'x'))"),
        ("OBJECT<l ARRAY<OBJECT<a INT NOT NULL, c CHAR(3)>> NOT NULL>",
          "OBJECT<l ARRAY<OBJECT<a BIGINT NOT NULL, c CHAR(5)>> NOT NULL>",
          "object('l', array(object('a', 1, 'c', 'x')))",
          "object('l', array(object('a', 1, 'c', 'x')))"),
        ("STRUCT<i: OBJECT<a INT NOT NULL, c CHAR(3)> NOT NULL>",
          "STRUCT<i: OBJECT<a BIGINT NOT NULL, c CHAR(5)> NOT NULL>",
          "named_struct('i', object('a', 1, 'c', 'x'))",
          "named_struct('i', object('a', 1, 'c', 'x'))")).foreach { case (oType, pType, o, p) =>
        // NOT NULL columns too, whose padded value has no check for NULL.
        Seq("", " NOT NULL").foreach { notNull =>
          withClue(s"$oType, $pType$notNull: ") {
            withTable("testcat.t", "testcat.u") {
              sql(s"CREATE TABLE testcat.t (id INT, o $oType$notNull, p $pType) USING foo")
              sql(s"CREATE TABLE testcat.u (id INT, q $pType, r $oType$notNull) USING foo")
              sql(s"INSERT INTO testcat.t VALUES (1, $o, $p)")
              sql(s"INSERT INTO testcat.u VALUES (1, $p, $o)")
              if (notNull.isEmpty) {
                sql("INSERT INTO testcat.t VALUES (2, NULL, NULL)")
                sql("INSERT INTO testcat.u VALUES (2, NULL, NULL)")
              }
              Seq("o = p", "p = o", "o IN (p)", "o IN (p, NULL)", "p IN (NULL, o)",
                "o IN (SELECT q FROM testcat.u)", "p IN (SELECT r FROM testcat.u)",
                "EXISTS (SELECT 1 FROM testcat.u WHERE q = o)").foreach { condition =>
                check(s"SELECT id FROM testcat.t WHERE $condition", Seq(Row(1)))
              }
              check("SELECT t.id FROM testcat.t JOIN testcat.u ON o = q", Seq(Row(1)))
              check(
                "SELECT t.id, u.id FROM testcat.t JOIN testcat.u ON o <=> q",
                Seq(Row(1, 1)) ++ (if (notNull.isEmpty) Seq(Row(2, 2)) else Nil))
            }
          }
        }
      }
    }
  }

  test("SPARK-63483: a comparison that pads CHAR attributes with NULL elements and attributes") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      withTable("testcat.t") {
        sql("CREATE TABLE testcat.t (id INT, o ARRAY<OBJECT<a INT NOT NULL, c CHAR(3)>>, " +
          "p ARRAY<OBJECT<a BIGINT NOT NULL, c CHAR(5)>>) USING foo")
        sql("INSERT INTO testcat.t VALUES " +
          "(1, array(NULL, object('a', 1, 'c', NULL)), array(NULL, object('a', 1, 'c', NULL))), " +
          "(2, array(NULL), array(object('a', 1, 'c', 'x')))")
        checkAnswer(sql("SELECT id, o = p FROM testcat.t"), Seq(Row(1, true), Row(2, false)))
      }
    }
  }

  test("SPARK-63483: a comparison that pads CHAR doesn't trust NOT NULL if writes don't check it") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL.key -> "true",
        // With the padding of reads, the attributes are already nullable below the comparison.
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "false",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      rowTypes.foreach { case (rowType, create) =>
        withClue(s"$rowType: ") {
          withTable("testcat.t") {
            def fields(n: Int): String = s"$rowType<a: BOOLEAN NOT NULL, c: CHAR($n)>"
            sql(s"CREATE TABLE testcat.t (id INT, o ${fields(3)}, p ${fields(5)}, " +
              s"l ARRAY<${fields(3)}>, m ARRAY<${fields(5)}>) USING foo")
            Seq("NULL", "false").zipWithIndex.foreach { case (a, id) =>
              val left = s"$create('a', CAST($a AS BOOLEAN), 'c', 'x')"
              val right = s"$create('a', false, 'c', 'x')"
              sql(s"INSERT INTO testcat.t VALUES ($id, $left, $right, array($left), array($right))")
            }
            checkAnswer(sql("SELECT id, o.a FROM testcat.t"), Seq(Row(0, null), Row(1, false)))
            Seq(("CODEGEN_ONLY", "true"), ("NO_CODEGEN", "false")).foreach { case (mode, whole) =>
              withSQLConf(
                  SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
                  SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> whole) {
                Seq("o = p", "o <=> p", "o IN (p)", "l = m", "l <=> m").foreach { condition =>
                  withClue(s"$condition, $mode: ") {
                    checkAnswer(sql(s"SELECT id, $condition FROM testcat.t"),
                      Seq(Row(0, false), Row(1, true)))
                    checkAnswer(sql(s"SELECT id FROM testcat.t WHERE $condition"), Row(1))
                  }
                }
              }
            }
          }
        }
      }
    }
  }
}
