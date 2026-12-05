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

package org.apache.spark.sql.hive.execution

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.spark.{SparkArithmeticException, SparkNumberFormatException, SparkRuntimeException}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogColumnStat, CatalogStatistics, HiveTableRelation}
import org.apache.spark.sql.catalyst.expressions.StringRPad
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.CharVarcharReadMode
import org.apache.spark.sql.execution.{FilterExec, SparkPlan}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf

/**
 * Checks the Hive table scan that normalizes the CHAR and VARCHAR values it returns, partition
 * values included, which replaces the projection that ApplyCharTypePadding inserts above the scan.
 */
class HiveCharVarcharScanNormalizationSuite extends QueryTest with TestHiveSingleton {

  private val scanOn = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true"
  private val scanOff = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false"
  private val padding = Seq(
    SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false")
  private val standard = Seq(
    SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true")

  // The defaults of the read-side configs differ, so every test pins the ones it depends on.
  private def withSemantics[T](semantics: Seq[(String, String)])(f: => T): T = {
    withSQLConf(semantics :+ (SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false"): _*)(f)
  }

  private def write(file: File, lines: String*): Unit = {
    file.getParentFile.mkdirs()
    Files.write(file.toPath, (lines.mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8))
  }

  // Declares the table t over raw text files, which hold the values as an external writer leaves
  // them, so that the table is read by a HiveTableScanExec.
  private def withRawTable(rows: String*)(f: => Unit): Unit = {
    withTempDir { dir =>
      write(new File(dir, "data.txt"), rows: _*)
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, c CHAR(5), v VARCHAR(3)) USING hive " +
          s"OPTIONS (fileFormat 'textfile', fieldDelim ',') LOCATION '${dir.getAbsolutePath}'")
        f
      }
    }
  }

  // Declares the table pt, partitioned by a CHAR column, over the directories that an external
  // writer leaves: the partition value is the name of the directory, as written.
  private def withRawPartitionedTable(dirs: (String, Seq[String])*)(f: => Unit): Unit = {
    withTempDir { dir =>
      dirs.foreach { case (name, rows) => write(new File(dir, s"p=$name/data.txt"), rows: _*) }
      withTable("pt") {
        sql(s"CREATE TABLE pt (id INT, c CHAR(5), p CHAR(3)) USING hive " +
          s"OPTIONS (fileFormat 'textfile', fieldDelim ',') PARTITIONED BY (p) " +
          s"LOCATION '${dir.getAbsolutePath}'")
        sql("ALTER TABLE pt RECOVER PARTITIONS")
        f
      }
    }
  }

  // sparkPlan rather than executedPlan: AQE wraps the latter, hiding the scan from collectFirst.
  private def scanOf(
      df: DataFrame,
      plan: SparkPlan = null): HiveTableScanExec = {
    val searched = if (plan == null) df.queryExecution.sparkPlan else plan
    searched.collectFirst { case s: HiveTableScanExec => s }
      .getOrElse(fail(s"no Hive table scan in:\n$searched"))
  }

  private def readMode(df: DataFrame): Option[CharVarcharReadMode] =
    scanOf(df).relation.charVarcharReadMode

  private def hasPaddingExpression(df: DataFrame): Boolean = {
    df.queryExecution.analyzed.exists(_.expressions.exists(_.exists {
      case _: StaticInvoke | _: StringRPad => true
      case _ => false
    }))
  }

  private def rawAnswer(query: String): Seq[Row] = withSQLConf(scanOff) {
    sql(query).collect().toSeq
  }

  private val defaultRows = Seq("1,a,ab", "2,ab,abc", "3,abcde,x")

  test("the scan pads CHAR values, and no projection is inserted above it") {
    withSemantics(padding) {
      withRawTable(defaultRows: _*) {
        val query = "SELECT id, c, v FROM t ORDER BY id"
        val expected = rawAnswer(query)
        assert(expected === Seq(Row(1, "a    ", "ab"), Row(2, "ab   ", "abc"),
          Row(3, "abcde", "x")))
        withSQLConf(scanOn) {
          val df = sql(query)
          checkAnswer(df, expected)
          assert(readMode(df) === Some(CharVarcharReadMode.Padding))
          assert(!hasPaddingExpression(df))
        }
        withSQLConf(scanOff) {
          val df = sql(query)
          assert(readMode(df).isEmpty)
          assert(hasPaddingExpression(df))
        }
      }
    }
  }

  test("the read mode is shown in the plan, and only under the flag") {
    withSemantics(padding) {
      withRawTable(defaultRows: _*) {
        withSQLConf(scanOn) {
          assert(sql("SELECT c FROM t").queryExecution.optimizedPlan.toString
            .contains("Read Mode: Padding"))
        }
        withSQLConf(scanOff) {
          assert(!sql("SELECT c FROM t").queryExecution.optimizedPlan.toString
            .contains("Read Mode"))
        }
      }
    }
  }

  test("the scan returns the values that the projection returns, under both semantics") {
    Seq(padding, standard).foreach { semantics =>
      withSemantics(semantics) {
        withRawTable(defaultRows: _*) {
          Seq("SELECT id, c, v FROM t ORDER BY id",
            "SELECT c FROM t WHERE c = 'a' OR v = 'abc'",
            "SELECT concat('<', c, '>') FROM t WHERE length(c) = 5").foreach { query =>
            val expected = rawAnswer(query)
            withSQLConf(scanOn) {
              checkAnswer(sql(query), expected)
            }
          }
        }
      }
    }
  }

  test("a filter on a normalized data column stays above the scan and sees the normalized value") {
    withSemantics(padding) {
      withRawTable(defaultRows: _*) {
        withSQLConf(scanOn) {
          val df = sql("SELECT id FROM t WHERE c = 'a'")
          checkAnswer(df, Row(1))
          assert(df.queryExecution.sparkPlan.exists(_.isInstanceOf[FilterExec]))
        }
      }
    }
  }

  test("a scan normalizes only the columns that the query reads") {
    withSemantics(padding) {
      withRawTable(defaultRows: _*) {
        withSQLConf(scanOn) {
          // Under the padding mode only CHAR needs it, so a scan of the VARCHAR column alone has
          // nothing to normalize, though the relation has a read mode.
          val varcharOnly = sql("SELECT v FROM t")
          checkAnswer(varcharOnly, rawAnswer("SELECT v FROM t"))
          assert(readMode(varcharOnly).isDefined)
          assert(scanOf(varcharOnly).normalization.isEmpty)
          val charToo = sql("SELECT c FROM t")
          assert(scanOf(charToo).normalization.isDefined)
        }
        withSQLConf(scanOn, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
          assert(readMode(sql("SELECT c FROM t")).isEmpty)
        }
      }
    }
  }

  test("the values that the Hive serde returns for a CHAR or VARCHAR column are normalized") {
    // The Hive serde conforms a value to the length of its column, so only the padding changes
    // what the scan returns for a data column.
    withSemantics(standard) {
      withRawTable("1,abcdefgh   ,abcdef", "2,ab   ,x") {
        val query = "SELECT id, c, v FROM t ORDER BY id"
        val expected = rawAnswer(query)
        withSQLConf(scanOn) {
          checkAnswer(sql(query), expected)
        }
      }
    }
  }

  test("a row rejected by a data filter is not checked for VARCHAR length") {
    withSemantics(standard) {
      withTempDir { dir =>
        // Unlike the text SerDe, OpenCSVSerde returns strings without truncating them.
        write(new File(dir, "data.csv"), "drop,toolong", "keep,abc  ")
        withTable("csvt") {
          sql(s"""CREATE TABLE csvt (k STRING, v VARCHAR(3))
                 |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
                 |WITH SERDEPROPERTIES ('respectSparkSchema' = 'true')
                 |STORED AS TEXTFILE LOCATION '${dir.getAbsolutePath}'""".stripMargin)
          Seq(scanOff, scanOn).foreach { flag =>
            withSQLConf(flag) {
              val kept = sql("SELECT v FROM csvt WHERE k = 'keep'")
              checkAnswer(kept, Row("abc"))
              assert(scanOf(kept).preNormalizationFilters.nonEmpty === (flag == scanOn))
              checkAnswer(sql("SELECT * FROM csvt WHERE k LIKE 'k%'"), Row("keep", "abc"))
              val plain = sql("SELECT v FROM csvt")
              if (flag == scanOn) {
                assert(scanOf(plain).normalization.isDefined)
                assert(!hasPaddingExpression(plain))
              }
              val e = intercept[SparkRuntimeException](plain.collect())
              assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
            }
          }
        }
      }
    }
  }

  test("a filter that can throw keeps its guard and reads normalized values") {
    withSemantics(standard) {
      withRawTable("1,a,x", "2,b,7") {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true") {
            val guarded = sql("SELECT c FROM t WHERE CASE WHEN id = 2 " +
              "THEN CAST(v AS INT) = 7 ELSE false END")
            checkAnswer(guarded, Row("b    "))
            assert(scanOf(guarded).preNormalizationFilters.isEmpty)
            val err = intercept[SparkNumberFormatException] {
              sql("SELECT c FROM t WHERE CAST(v AS INT) = 7").collect()
            }
            assert(err.getCondition === "CAST_INVALID_INPUT")
          }
        }
      }
    }
  }

  test("raw predicates are not moved past a division that can throw") {
    withSemantics(standard) {
      withRawTable("0,a,x", "1,b,y") {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true",
              SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false") {
            val prefix = "SELECT c FROM t WHERE "
            val unguarded = sql(prefix + "10 DIV id > 1 AND id <> 0")
            assert(scanOf(unguarded).preNormalizationFilters.isEmpty)
            val err = intercept[SparkArithmeticException](unguarded.collect())
            assert(err.getCondition === "DIVIDE_BY_ZERO")
            checkAnswer(sql(prefix + "id <> 0 AND 10 DIV id > 1"), Row("b    "))
          }
        }
      }
    }
  }

  // The directories of the partitions: unpadded, padded and exact.
  private val partitionDirs = Seq(
    "a" -> Seq("1,x"),
    "b  " -> Seq("2,y"),
    "abc" -> Seq("3,z", "4,w"))

  test("a CHAR partition column reads as the projection does, from unpadded and padded values") {
    Seq(padding, standard).foreach { semantics =>
      withSemantics(semantics) {
        withRawPartitionedTable(partitionDirs: _*) {
          val query = "SELECT id, c, p FROM pt ORDER BY id"
          val expected = rawAnswer(query)
          assert(expected === Seq(Row(1, "x    ", "a  "), Row(2, "y    ", "b  "),
            Row(3, "z    ", "abc"), Row(4, "w    ", "abc")))
          withSQLConf(scanOn) {
            val df = sql(query)
            checkAnswer(df, expected)
            assert(readMode(df).isDefined)
            assert(!hasPaddingExpression(df))
            assert(scanOf(df).normalization.isDefined)
          }
        }
      }
    }
  }

  test("a static filter on a CHAR partition column prunes partitions under both flags") {
    withSemantics(padding) {
      withRawPartitionedTable(partitionDirs: _*) {
        Seq("true", "false").foreach { metastorePruning =>
          withSQLConf(SQLConf.HIVE_METASTORE_PARTITION_PRUNING.key -> metastorePruning) {
            Seq(
              ("SELECT id FROM pt WHERE p = 'a'", 1),
              ("SELECT id FROM pt WHERE p = 'a  '", 1),
              ("SELECT id FROM pt WHERE p = 'b'", 1),
              ("SELECT id FROM pt WHERE p IN ('a', 'abc')", 2),
              ("SELECT id FROM pt WHERE p <> 'a'", 2),
              ("SELECT id FROM pt WHERE p = 'a' OR p = 'b'", 2),
              ("SELECT id FROM pt WHERE p = 'zz'", 0)).foreach { case (query, partitions) =>
              val expected = rawAnswer(query)
              Seq(scanOff, scanOn).foreach { flag =>
                withSQLConf(flag) {
                  val df = sql(query)
                  checkAnswer(df, expected)
                  val scan = scanOf(df)
                  assert(scan.prunedPartitions.size === partitions,
                    s"$flag $metastorePruning: $query")
                  // The pruning applies the filter completely, so it is not kept above the scan.
                  assert(!df.queryExecution.sparkPlan.exists(_.isInstanceOf[FilterExec]), query)
                }
              }
            }
          }
        }
      }
    }
  }

  test("a scalar subquery filter on a CHAR partition column prunes partitions") {
    withSemantics(padding) {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        withRawPartitionedTable(partitionDirs: _*) {
          withTable("sq") {
            // The optimizer does not fold the subquery, so the scan prunes with it.
            sql("CREATE TABLE sq (k STRING) USING parquet")
            sql("INSERT INTO sq VALUES ('a  ')")
            val query = "SELECT id FROM pt WHERE p = (SELECT max(k) FROM sq)"
            val expected = rawAnswer(query)
            assert(expected === Seq(Row(1)))
            withSQLConf(scanOn) {
              val df = sql(query)
              checkAnswer(df, expected)
              assert(scanOf(df, df.queryExecution.executedPlan).prunedPartitions.size === 1)
            }
          }
        }
      }
    }
  }

  test("standard semantics: trailing spaces beyond the length of a partition value are trimmed") {
    withSemantics(standard) {
      withRawPartitionedTable("ab    " -> Seq("1,x"), "abc" -> Seq("2,y")) {
        val query = "SELECT id, p FROM pt ORDER BY id"
        val expected = rawAnswer(query)
        assert(expected === Seq(Row(1, "ab "), Row(2, "abc")))
        withSQLConf(scanOn) {
          checkAnswer(sql(query), expected)
        }
        val filtered = "SELECT id FROM pt WHERE p = 'ab'"
        withSQLConf(scanOn) {
          checkAnswer(sql(filtered), rawAnswer(filtered))
        }
      }
    }
  }

  test("standard semantics: an overlong partition value fails the read of its partition") {
    // The reader checks the partition values it reads, as the type of the column is CHAR, whether
    // or not the scan normalizes, and whether or not a filter would discard the row.
    withSemantics(standard) {
      withRawPartitionedTable("abcdef" -> Seq("1,x"), "a" -> Seq("2,y")) {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            Seq("SELECT p FROM pt", "SELECT p FROM pt WHERE id = 2").foreach { query =>
              val e = intercept[SparkRuntimeException](sql(query).collect())
              assert(e.getCondition === "EXCEED_LIMIT_LENGTH", s"$flag: $query")
            }
          }
        }
      }
    }
  }

  test("a filter that mixes a CHAR partition column and a data column stays above the scan") {
    withSemantics(padding) {
      withRawPartitionedTable(partitionDirs: _*) {
        val query = "SELECT id, p FROM pt WHERE p = 'a' OR c = 'y'"
        val expected = rawAnswer(query)
        assert(expected === Seq(Row(1, "a  "), Row(2, "b  ")))
        withSQLConf(scanOn) {
          checkAnswer(sql(query), expected)
        }
      }
    }
  }

  test("dynamic partition pruning on a CHAR partition column prunes under both flags") {
    withSemantics(padding) {
      withSQLConf(
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
          SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        withRawPartitionedTable(partitionDirs: _*) {
          withTable("dim") {
            sql("CREATE TABLE dim (k CHAR(3), w INT) USING parquet")
            sql("INSERT INTO dim VALUES ('a', 2), ('b', 1), ('abc', 3)")
            val query = "SELECT /*+ BROADCAST(d) */ f.id FROM pt f JOIN dim d ON f.p = d.k " +
              "WHERE d.w = 2"
            val expected = rawAnswer(query)
            assert(expected === Seq(Row(1)))
            // The scan prunes the partitions that its dynamic pruning filter rejects, through the
            // padded value of the key.
            Seq(scanOff, scanOn).foreach { flag =>
              withSQLConf(flag) {
                val df = sql(query)
                checkAnswer(df, expected)
                val scan = scanOf(df, df.queryExecution.executedPlan)
                assert(scan.prunedPartitions.size === 1, flag)
              }
            }
          }
        }
      }
    }
  }

  test("the metadata-only optimization does not answer from a normalized partition column") {
    withSemantics(padding) {
      withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
        withRawPartitionedTable(partitionDirs: _*) {
          val query = "SELECT DISTINCT p FROM pt"
          val expected = rawAnswer(query)
          assert(expected.toSet === Set(Row("a  "), Row("b  "), Row("abc")))
          withSQLConf(scanOn) {
            checkAnswer(sql(query), expected)
          }
        }
      }
    }
  }

  test("a nondeterministic predicate on a pruned partition column is still evaluated per row") {
    withSemantics(padding) {
      withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
        withRawPartitionedTable(partitionDirs: _*) {
          Seq(scanOff, scanOn).foreach { flag =>
            withSQLConf(flag) {
              val df = sql("SELECT DISTINCT p FROM pt WHERE p <> 'zzz' AND length(p) < rand(7)")
              checkAnswer(df, Seq.empty)
            }
          }
        }
      }
    }
  }

  test("the metadata-only optimization answers a partition column next to a normalized one") {
    withSemantics(padding) {
      withTempDir { dir =>
        write(new File(dir, "p=a/q=1/data.txt"), "1,x")
        write(new File(dir, "p=b/q=2/data.txt"), "2,y")
        withTable("pq") {
          sql(s"CREATE TABLE pq (id INT, c CHAR(5), p CHAR(3), q INT) USING hive " +
            s"OPTIONS (fileFormat 'textfile', fieldDelim ',') PARTITIONED BY (p, q) " +
            s"LOCATION '${dir.getAbsolutePath}'")
          sql("ALTER TABLE pq RECOVER PARTITIONS")
          withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true", scanOn) {
            def readsTable(df: DataFrame): Boolean =
              df.queryExecution.optimizedPlan.exists(_.isInstanceOf[HiveTableRelation])
            val df = sql("SELECT DISTINCT q FROM pq")
            checkAnswer(df, Seq(Row(1), Row(2)))
            assert(!readsTable(df))
            val normalized = sql("SELECT DISTINCT p FROM pq")
            checkAnswer(normalized, Seq(Row("a  "), Row("b  ")))
            assert(readsTable(normalized))
          }
        }
      }
    }
  }

  test("a partition column that the query does not read is not normalized or checked") {
    withSemantics(standard) {
      // The value of p is longer than CHAR(3), and its directory is not trimmed by the metastore.
      withRawPartitionedTable("abcdef" -> Seq("1,x"), "a" -> Seq("2,y")) {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            checkAnswer(sql("SELECT id FROM pt ORDER BY id"), Seq(Row(1), Row(2)))
            val e = intercept[SparkRuntimeException](sql("SELECT p FROM pt").collect())
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH", flag)
          }
        }
      }
    }
  }

  test("a read of the table that only references partition columns pads the partition values") {
    withSemantics(padding) {
      withRawPartitionedTable(partitionDirs: _*) {
        Seq("SELECT count(*) FROM pt WHERE p = 'a'",
          "SELECT p, count(*) FROM pt GROUP BY p ORDER BY p").foreach { query =>
          val expected = rawAnswer(query)
          withSQLConf(scanOn) {
            checkAnswer(sql(query), expected)
          }
        }
      }
    }
  }

  test("the CHAR column statistics are padded by the relation under the flag") {
    withSemantics(padding) {
      withRawTable("1,a,x", "2,ab,y") {
        // Statistics as an external writer leaves them: the raw lengths, below CHAR(5).
        val rawStat = CatalogColumnStat(distinctCount = Some(2), nullCount = Some(0),
          avgLen = Some(2), maxLen = Some(2))
        spark.sessionState.catalog.alterTableStats(TableIdentifier("t", Some("default")),
          Some(CatalogStatistics(sizeInBytes = 100, rowCount = Some(2),
            colStats = Map("c" -> rawStat))))
        withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
          Seq(scanOff, scanOn).foreach { flag =>
            withSQLConf(flag) {
              val plan = sql("SELECT c FROM t").queryExecution.optimizedPlan
              assert(plan.stats.attributeStats(plan.output.head).maxLen.contains(5L), flag)
            }
          }
        }
      }
    }
  }

  test("a cached table and an INSERT that reads the table return the normalized values") {
    withSemantics(padding) {
      withSQLConf(scanOn) {
        withRawPartitionedTable(partitionDirs: _*) {
          withTable("copy") {
            sql("CREATE TABLE copy (id INT, c STRING, p STRING) USING parquet")
            sql("INSERT INTO copy SELECT id, c, p FROM pt")
            val expected = rawAnswer("SELECT id, c, p FROM pt")
            checkAnswer(sql("SELECT id, c, p FROM copy"), expected)
            sql("CACHE TABLE pt")
            try {
              checkAnswer(sql("SELECT id, c, p FROM pt"), expected)
              checkAnswer(sql("SELECT id FROM pt WHERE p = 'a'"), Row(1))
            } finally {
              sql("UNCACHE TABLE pt")
            }
          }
        }
      }
    }
  }

  test("the relation keeps the mode when it is canonicalized, so that scans do not mix") {
    withSemantics(padding) {
      withRawTable(defaultRows: _*) {
        val relation = withSQLConf(scanOn) {
          sql("SELECT c FROM t").queryExecution.optimizedPlan.collectFirst {
            case r: HiveTableRelation => r
          }.get
        }
        assert(relation.canonicalized.asInstanceOf[HiveTableRelation].charVarcharReadMode ===
          Some(CharVarcharReadMode.Padding))
        assert(!relation.sameResult(relation.copy(charVarcharReadMode = None)))
      }
    }
  }

  private def readModesOf(df: DataFrame): Seq[Option[CharVarcharReadMode]] =
    df.queryExecution.analyzed.collect { case r: HiveTableRelation => r.charVarcharReadMode }

  test("both sides of a self-join of a DataFrame keep the read mode it was analyzed with") {
    withRawTable(defaultRows: _*) {
      withSQLConf(scanOn) {
        val df = withSemantics(padding) { spark.table("t") }
        withSemantics(standard) {
          val joined = df.alias("a").join(df.alias("b"), col("a.id") === col("b.id"))
            .select(col("a.v"), col("b.v"))
          assert(readModesOf(joined) === Seq.fill(2)(Some(CharVarcharReadMode.Padding)))
          assert(joined.collect().length == 3)
          // A fresh query under standard semantics checks the values.
          assert(readMode(sql("SELECT c, v FROM t")).contains(CharVarcharReadMode.Check))
        }
      }
    }
  }

  test("enabling metastore conversion does not change an already analyzed Hive scan") {
    withSemantics(padding) {
      withSQLConf(scanOn, SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
        withTempDir { dir =>
          spark.range(1).selectExpr("CAST(id AS INT) AS id").write
            .parquet(new File(dir, "p=a").getAbsolutePath)
          withTable("pt") {
            sql(s"CREATE TABLE pt (id INT) PARTITIONED BY (p CHAR(3)) STORED AS PARQUET " +
              s"LOCATION '${dir.getAbsolutePath}'")
            sql("ALTER TABLE pt RECOVER PARTITIONS")
            val df = withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "false") {
              val t = spark.table("pt")
              assert(readModesOf(t) === Seq(Some(CharVarcharReadMode.Padding)))
              t
            }
            withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "true",
                SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
              assert(readModesOf(spark.table("pt")).isEmpty)
              val joined = df.alias("l").join(df.alias("r"), col("l.id") === col("r.id"))
                .selectExpr("length(l.p)", "length(r.p)")
              checkAnswer(joined, Row(3, 3))
              assert(readModesOf(joined) === Seq.fill(2)(Some(CharVarcharReadMode.Padding)))
            }
          }
        }
      }
    }
  }

  test("REFRESH, DROP and UNCACHE TABLE reach a cache entry built under the other flag value") {
    val cacheManager = spark.sharedState.cacheManager
    Seq(padding, standard).foreach { semantics =>
      for {
        cacheFlag <- Seq(scanOn, scanOff)
        commandFlag <- Seq(scanOff, scanOn)
      } withSemantics(semantics) {
        val desc = s"cached with ${cacheFlag._2}, command with ${commandFlag._2}"
        spark.catalog.clearCache()
        withTempDir { dir =>
          write(new File(dir, "data.txt"), "1,a,ab")
          withTable("t") {
            sql(s"CREATE TABLE t (id INT, c CHAR(5), v VARCHAR(3)) USING hive " +
              s"OPTIONS (fileFormat 'textfile', fieldDelim ',') LOCATION '${dir.getAbsolutePath}'")
            withSQLConf(cacheFlag) {
              sql("CACHE TABLE t")
              checkAnswer(sql("SELECT c FROM t"), Row("a    "))
            }
            // A file that only a REFRESH TABLE makes visible to the cache entry.
            write(new File(dir, "extra.txt"), "2,b,x")
            withSQLConf(commandFlag) {
              sql("REFRESH TABLE t")
            }
            withSQLConf(cacheFlag) {
              val df = sql("SELECT c FROM t")
              assert(df.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation]),
                desc)
              checkAnswer(df, Seq(Row("a    "), Row("b    ")))
            }
            withSQLConf(commandFlag) {
              sql("UNCACHE TABLE t")
            }
            assert(cacheManager.isEmpty, desc)
            withSQLConf(cacheFlag) {
              sql("CACHE TABLE t")
            }
            withSQLConf(commandFlag) {
              sql("DROP TABLE t")
            }
            assert(cacheManager.isEmpty, desc)
          }
        }
      }
    }
  }
}
