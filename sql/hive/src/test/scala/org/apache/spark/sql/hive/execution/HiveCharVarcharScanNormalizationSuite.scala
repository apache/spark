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

import org.apache.spark.{SparkArithmeticException, SparkException, SparkNumberFormatException, SparkRuntimeException}
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{registerTestUDF, shouldTestPythonUDFs, TestPythonUDF}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.catalog.{CatalogColumnStat, CatalogStatistics, HiveTableRelation}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.execution.{ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.PrepareHiveScanRead
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.hive.HiveUtils
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf

/**
 * Compares Hive scan-owned CHAR/VARCHAR normalization with the analyzer projection it replaces.
 * A simple read normalizes in the scan. Across other operators, the original evaluation order
 * determines which rows and columns are checked.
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
  private val readModes = Seq(padding -> CharVarcharReadMode.Padding,
    standard -> CharVarcharReadMode.Check)

  // The defaults of the read-side configs differ, so every test pins the ones it depends on.
  private def withSemantics[T](semantics: Seq[(String, String)])(f: => T): T = {
    withSQLConf(semantics ++ Seq(
      // TestHive excludes ConvertToLocalRelation. Use the ordinary optimizer here so eligible
      // reads actually reach the scan; the excluded-rule fallback is tested separately.
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "",
      SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false"): _*)(f)
  }

  private def write(file: File, lines: String*): Unit = {
    file.getParentFile.mkdirs()
    Files.write(file.toPath, lines.map(_ + "\n").mkString.getBytes(StandardCharsets.UTF_8))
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

  // Use sparkPlan by default. To inspect runtime partition pruning, pass the executed plan.
  private def scanOf(
      df: DataFrame,
      plan: SparkPlan = null): HiveTableScanExec = {
    val searched = if (plan == null) df.queryExecution.sparkPlan else plan
    AdaptiveSparkPlanHelper.collectFirst(searched) { case s: HiveTableScanExec => s }
      .getOrElse(fail(s"no Hive table scan in:\n$searched"))
  }

  private def isNormalization(expr: Expression): Boolean = expr.exists {
    case CharVarcharUtils.ReadSidePaddingOrCheck(_, _, _) => true
    case _ => false
  }

  private def readModesOf(df: DataFrame): Seq[Option[CharVarcharReadMode]] =
    df.queryExecution.analyzed.collect { case r: HiveTableRelation => r.charVarcharReadMode }

  private def assertAnalyzedModes(df: DataFrame, modes: Option[CharVarcharReadMode]*): Unit = {
    assert(readModesOf(df) === modes, df.queryExecution.analyzed)
    assert(!df.queryExecution.analyzed.exists {
      case p: Project => p.projectList.exists(isNormalization)
      case _ => false
    }, df.queryExecution.analyzed)
  }

  private def normalizingScan(df: DataFrame, mode: CharVarcharReadMode): HiveTableScanExec = {
    assertAnalyzedModes(df, Some(mode))
    val scan = scanOf(df)
    assert(scan.relation.charVarcharReadMode.contains(mode), scan)
    assert(scan.normalization.exists(_.mode == mode), scan)
    assert(!df.queryExecution.sparkPlan.exists {
      case p: ProjectExec => p.projectList.exists(isNormalization)
      case _ => false
    }, df.queryExecution.sparkPlan)
    scan
  }

  private def rawAnswer(query: String): Seq[Row] = withSQLConf(scanOff) {
    sql(query).collect().toSeq
  }

  private val defaultRows = Seq("1,a,ab", "2,ab,abc", "3,abcde,x")

  // Declares the text table `name` with the columns `schema` over `rows`, as an external writer
  // leaves them: fields separated by commas, and the fields of a struct by '|'. \N is NULL.
  private def withRawTextTable(name: String, schema: String, rows: String*)(f: => Unit): Unit = {
    withTempDir { dir =>
      write(new File(dir, "data.txt"), rows: _*)
      withTable(name) {
        sql(s"CREATE TABLE $name ($schema) USING hive OPTIONS (fileFormat 'textfile', " +
          s"fieldDelim ',', collectionDelim '|') LOCATION '${dir.getAbsolutePath}'")
        f
      }
    }
  }

  // A filter compiled by whole-stage codegen, which evaluates an IS NOT NULL check just before
  // the first other conjunct that reads its column.
  private val deferredNullChecks = Seq(
    SQLConf.ANSI_ENABLED.key -> "true",
    SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true",
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
    SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT
      .defaultValueString,
    SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> "false")

  // Declares the table csvt over OpenCSVSerde, which returns strings without truncating them,
  // unlike the text SerDe.
  private def withCsvTable(rows: String*)(f: => Unit): Unit = {
    withCsvTableOf("csvt", "k STRING, v VARCHAR(3)", rows: _*)(f)
  }

  // Declares the OpenCSVSerde table `name` with the columns `schema` over `rows`.
  private def withCsvTableOf(name: String, schema: String, rows: String*)(f: => Unit): Unit = {
    withTempDir { dir =>
      write(new File(dir, "data.csv"), rows: _*)
      withTable(name) {
        sql(s"""CREATE TABLE $name ($schema)
               |ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
               |WITH SERDEPROPERTIES ('respectSparkSchema' = 'true')
               |STORED AS TEXTFILE LOCATION '${dir.getAbsolutePath}'""".stripMargin)
        f
      }
    }
  }

  test("the Hive scan replaces the analyzer projection and returns normalized values") {
    // External row conversion checks first-class CHAR/VARCHAR itself. Read the internal strings
    // to observe what the scan actually emits before any projection or conversion.
    def leafRows(df: DataFrame): Seq[Row] = scanOf(df).executeCollect().map { r =>
      Row(r.getUTF8String(0).toString, r.getUTF8String(1).toString)
    }.toSeq

    for ((semantics, mode) <- readModes) {
      withSemantics(semantics) {
        withCsvTableOf("t", "c CHAR(3), v VARCHAR(2)", "x,ab  ") {
          val expected = Row("x  ", if (mode == CharVarcharReadMode.Check) "ab" else "ab  ")
          val offSchema = withSQLConf(scanOff) {
            val df = spark.table("t")
            val plan = EliminateSubqueryAliases(df.queryExecution.analyzed)
            assert(plan.exists {
              case Project(exprs, _: HiveTableRelation) => exprs.exists(isNormalization)
              case _ => false
            }, plan)
            assert(readModesOf(df) === Seq(None))
            assert(scanOf(df).normalization.isEmpty)
            assert(leafRows(df) === Seq(Row("x", "ab  ")))
            checkAnswer(df, expected)
            df.schema
          }
          withSQLConf(scanOn) {
            val df = spark.table("t")
            val plan = EliminateSubqueryAliases(df.queryExecution.analyzed)
            assert(plan.isInstanceOf[HiveTableRelation], plan)
            normalizingScan(df, mode)
            assert(df.schema === offSchema)
            assert(leafRows(df) === Seq(expected))
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("the flag leaves raw Hive reads unchanged when no normalization is needed") {
    withSemantics(padding) {
      withCsvTableOf("t", "c CHAR(3), v VARCHAR(2)", "x,toolong") {
        for (off <- Seq(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false",
            SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true")) {
          withSQLConf(off) {
            for (flag <- Seq(scanOff, scanOn)) {
              withSQLConf(flag) {
                val df = spark.table("t")
                assert(readModesOf(df) === Seq(None))
                checkAnswer(df, Row("x", "toolong"))
              }
            }
          }
        }
      }
      // Padding only applies to CHAR. A table containing just VARCHAR and STRING reads as before.
      withCsvTable("k,toolong") {
        val query = "SELECT v FROM csvt WHERE k = 'k'"
        val off = withSQLConf(scanOff) { scanOf(sql(query)) }
        withSQLConf(scanOn) {
          val df = sql(query)
          assert(readModesOf(df) === Seq(None))
          assert(scanOf(df).sameResult(off))
          checkAnswer(df, Row("toolong"))
        }
      }
    }
  }

  test("a read returns the values that the projection returns, under both semantics") {
    Seq(padding, standard).foreach { semantics =>
      withSemantics(semantics) {
        withRawTable(defaultRows: _*) {
          // With first-class CHAR, the common type of c and the STRING literal is STRING:
          // 'a    ' does not equal 'a'. In padding mode analysis also pads the literal.
          val matches = if (semantics == standard) Seq(Row("ab   ")) else {
            Seq(Row("a    "), Row("ab   "))
          }
          val cases = Seq(
            "SELECT id, c, v FROM t ORDER BY id" ->
              Seq(Row(1, "a    ", "ab"), Row(2, "ab   ", "abc"), Row(3, "abcde", "x")),
            "SELECT c FROM t WHERE c = 'a' OR v = 'abc'" -> matches,
            "SELECT concat('<', c, '>') FROM t WHERE length(c) = 5" ->
              Seq(Row("<a    >"), Row("<ab   >"), Row("<abcde>")))
          cases.foreach { case (query, expected) =>
            withSQLConf(scanOff) {
              checkAnswer(sql(query), expected)
            }
            withSQLConf(scanOn) {
              checkAnswer(sql(query), expected)
            }
          }
        }
      }
    }
  }

  test("a filter on a normalized data column sees the normalized value") {
    withSemantics(padding) {
      withRawTable(defaultRows: _*) {
        withSQLConf(scanOn) {
          val df = sql("SELECT id FROM t WHERE c = 'a' AND length(c) = 5")
          checkAnswer(df, Row(1))
          assertAnalyzedModes(df, Some(CharVarcharReadMode.Padding))
        }
      }
    }
  }

  test("a read normalizes only the columns that the query reads") {
    withSemantics(padding) {
      withRawTable(defaultRows: _*) {
        withSQLConf(scanOn) {
          // Under the padding mode only CHAR needs it, so a read of the VARCHAR column alone has
          // nothing to normalize.
          val varcharOnly = sql("SELECT v FROM t")
          checkAnswer(varcharOnly, rawAnswer("SELECT v FROM t"))
          assert(scanOf(varcharOnly).output.map(_.name) === Seq("v"))
          assert(scanOf(varcharOnly).normalization.isEmpty)
          val charToo = sql("SELECT c FROM t")
          normalizingScan(charToo, CharVarcharReadMode.Padding)
          checkAnswer(charToo, Seq(Row("a    "), Row("ab   "), Row("abcde")))
        }
      }
    }
  }

  test("the values that the Hive serde returns for a CHAR or VARCHAR column are normalized") {
    // The Hive serde conforms a value to the length of its column, so only the padding changes
    // what a read returns for a data column.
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

  test("a Hive ORC scan reads the filter column but emits only the padded CHAR column") {
    withSemantics(padding) {
      withSQLConf(HiveUtils.CONVERT_METASTORE_ORC.key -> "false") {
        withTable("t") {
          sql("CREATE TABLE t (k STRING, c CHAR(5)) STORED AS ORC")
          sql("INSERT INTO t VALUES ('keep', 'abc'), ('drop', 'xyz')")
          val query = "SELECT c FROM t WHERE k = 'keep'"
          val expected = rawAnswer(query)
          assert(expected === Seq(Row("abc  ")))
          withSQLConf(scanOn) {
            val df = sql(query)
            val scan = normalizingScan(df, CharVarcharReadMode.Padding)
            assert(df.queryExecution.sparkPlan eq scan, df.queryExecution.sparkPlan)
            assert(scan.output.map(_.name) === Seq("c"), scan)
            assert(scan.rowFilters.flatMap(_.references).map(_.name).toSet === Set("k"), scan)
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("a row rejected by a data filter is not checked for VARCHAR length") {
    withSemantics(standard) {
      withCsvTable("drop,toolong", "keep,abc  ") {
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            val kept = sql("SELECT v FROM csvt WHERE k = 'keep'")
            if (flag == scanOn) {
              val scan = normalizingScan(kept, CharVarcharReadMode.Check)
              val v = scan.output.indexWhere(_.name == "v")
              assert(v >= 0, scan)
              assert(scan.executeCollect().map(_.getUTF8String(v).toString).toSeq === Seq("abc"))
            }
            checkAnswer(kept, Row("abc"))
            checkAnswer(sql("SELECT * FROM csvt WHERE k LIKE 'k%'"), Row("keep", "abc"))
            val plain = sql("SELECT v FROM csvt")
            if (flag == scanOn) normalizingScan(plain, CharVarcharReadMode.Check)
            val e = intercept[SparkRuntimeException](plain.collect())
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
          }
        }
      }
    }
  }

  test("custom planning or excluded rules keep the checking projection for a direct Hive read") {
    withSemantics(standard) {
      withCsvTable("drop,toolong", "keep,abc  ") {
        val query = "SELECT v FROM csvt WHERE k = 'keep'"
        val expected = rawAnswer(query)
        assert(expected === Seq(Row("abc")))
        def checkProjection(): Unit = withSQLConf(scanOn) {
          val df = sql(query)
          assertAnalyzedModes(df, Some(CharVarcharReadMode.Check))
          val scan = scanOf(df)
          assert(scan.relation.charVarcharReadMode.isEmpty && scan.normalization.isEmpty, scan)
          val plan = df.queryExecution.sparkPlan
          assert(plan.exists {
            case p: ProjectExec =>
              p.projectList.exists(isNormalization) && p.child.exists(_ eq scan)
            case _ => false
          }, plan)
          checkAnswer(df, expected)
        }
        withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConvertToLocalRelation.ruleName) {
          checkProjection()
        }
        val experimental = spark.experimental
        val savedStrategies = experimental.extraStrategies
        val savedOptimizations = experimental.extraOptimizations
        try {
          experimental.extraOptimizations = Nil
          experimental.extraStrategies = Seq(_ => Nil)
          withClue("extraStrategies: ") { checkProjection() }
          experimental.extraStrategies = Nil
          experimental.extraOptimizations = Seq(plan => plan)
          withClue("extraOptimizations: ") { checkProjection() }
        } finally {
          experimental.extraStrategies = savedStrategies
          experimental.extraOptimizations = savedOptimizations
        }
      }
    }
  }

  private def checkRawBinaryCopyFails(v: String, queries: String*): Unit = {
    withSemantics(standard) {
      // OpenCSVSerde returns a string for b, but the raw Hive scan must copy b as BINARY.
      withCsvTableOf("bad", "k STRING, v VARCHAR(3), b BINARY", s"drop,$v,notbinary") {
        for (flag <- Seq(scanOff, scanOn); query <- queries) {
          withSQLConf(flag) {
            val df = sql(query)
            if (flag == scanOn && df.columns.contains("v")) {
              normalizingScan(df, CharVarcharReadMode.Check)
            }
            withClue(s"$flag: $query: ") {
              val e = intercept[SparkException](df.collect())
              assert(e.getCause.isInstanceOf[ClassCastException], e)
            }
          }
        }
      }
    }
  }

  test("the raw SerDe copy fails even when the data filter rejects the row") {
    checkRawBinaryCopyFails("abc",
      "SELECT v, b FROM bad WHERE k = 'keep'", "SELECT b FROM bad WHERE k = 'keep'")
  }

  test("the raw SerDe copy error precedes a VARCHAR length error on the same row") {
    checkRawBinaryCopyFails("toolong", "SELECT v, b FROM bad")
  }

  test("LIMIT checks only the Hive rows it consumes") {
    withSemantics(standard) {
      // The first line of the single text file is valid only after trimming. The next line is
      // invalid, so eager materialization would fail even when the caller takes just one row.
      withCsvTable("first,abc  ", "second,toolong") {
        for (flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag, SQLConf.LIMIT_INITIAL_NUM_PARTITIONS.key -> "1") {
            val query = "SELECT concat('<', v, '>') FROM csvt LIMIT "
            assert(sql(query + "1").collect().toSeq === Seq(Row("<abc>")), flag)
            val e = intercept[SparkRuntimeException](sql(query + "2").collect())
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH", flag)
          }
        }
      }
    }
  }

  test("a scalar subquery in a conditional projection checks only the selected branch") {
    withSemantics(standard) {
      withCsvTable("drop,toolong", "keep,abc  ", "skip,toolong") {
        withTable("tags") {
          sql("CREATE TABLE tags (k STRING) USING parquet")
          sql("INSERT INTO tags VALUES ('drop'), ('keep')")
          val query = "SELECT k, CASE WHEN k = (SELECT max(k) FROM tags) " +
            "THEN concat('<', v, '>') ELSE '-' END FROM csvt"
          val all = Seq(Row("drop", "-"), Row("keep", "<abc>"), Row("skip", "-"))
          for (aqe <- Seq("true", "false"); flag <- Seq(scanOff, scanOn)) {
            withSQLConf(flag, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
              // Exercise the projection both directly on the SerDe and after a residual filter.
              for ((suffix, expected) <- Seq("" -> all, " WHERE k <> 'skip'" -> all.take(2))) {
                val df = sql(query + suffix)
                assert(df.queryExecution.optimizedPlan.subqueriesAll.nonEmpty)
                checkAnswer(df, expected)
              }
            }
          }
        }
      }
    }
  }

  test("a repeated checked value in IF retains its separate projection") {
    withSemantics(standard) {
      withCsvTable("keep,abc  ", "drop,toolong") {
        val query = "SELECT IF(k = 'keep', concat(v, v), 'x') FROM csvt"
        // The optimizer does not inline a non-cheap check used twice. The projection of v
        // therefore sees both rows before IF chooses its branch.
        for (codegen <- Seq("true", "false"); flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
              SQLConf.COLLAPSE_PROJECT_ALWAYS_INLINE.key -> "false") {
            val df = sql(query)
            if (flag == scanOn) assertAnalyzedModes(df, Some(CharVarcharReadMode.Check))
            val e = intercept[SparkRuntimeException](df.collect())
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH", s"$codegen $flag")
          }
        }
      }
    }
  }

  test("a conditional on the streamed side of a join preserves codegen evaluation order") {
    withSemantics(standard) {
      withCsvTable("keep,abc  ", "drop,toolong") {
        val query = "SELECT /*+ BROADCAST(b) */ IF(a.k = 'keep', a.v, 'x') " +
          "FROM csvt a JOIN csvt b ON a.k = b.k"
        for (codegen <- Seq("true", "false"); flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
            val df = sql(query)
            if (flag == scanOn) {
              val mode = Some(CharVarcharReadMode.Check)
              assertAnalyzedModes(df, mode, mode)
            }
            if (codegen == "true") {
              // In the same stage, the conditional reads a.v only on the matching branch.
              assert(df.collect().map(_.getString(0)).sorted.toSeq === Seq("abc", "x"), flag)
            } else {
              val e = intercept[SparkRuntimeException](df.collect())
              assert(e.getCondition === "EXCEED_LIMIT_LENGTH", flag)
            }
          }
        }
      }
    }
  }

  test("a Python UDF residual short-circuits a VARCHAR check") {
    assume(shouldTestPythonUDFs,
      "Set PYSPARK_DRIVER_PYTHON and PYSPARK_PYTHON to a supported Python that can import pyspark.")
    withSemantics(standard) {
      withCsvTable("keep,abc  ", "drop,toolong") {
        withUserDefinedFunction("py_identity" -> true) {
          registerTestUDF(TestPythonUDF("py_identity"), spark)
          val query = "SELECT k FROM csvt WHERE py_identity(k) = 'drop' OR v = 'abc'"
          for (flag <- Seq(scanOff, scanOn)) {
            withSQLConf(flag) {
              val df = sql(query)
              if (flag == scanOn) assertAnalyzedModes(df, Some(CharVarcharReadMode.Check))
              assert(df.collect().map(_.getString(0)).sorted.toSeq === Seq("drop", "keep"), flag)
            }
          }
        }
      }
    }
  }

  test("standard semantics checks CHAR even when read-side padding is disabled") {
    withSemantics(standard) {
      withCsvTableOf("t", "k STRING, c CHAR(3)", "drop,xxyz", "keep,ab    ") {
        for (flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag, SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
            checkAnswer(sql("SELECT c FROM t WHERE k = 'keep'"), Row("ab "))
            val e = intercept[SparkRuntimeException](sql("SELECT c FROM t").collect())
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH", flag)
          }
        }
      }
    }
  }

  test("standard semantics: a raw conjunct before one that can throw discards a row first") {
    // 10 DIV length(k) can throw under ANSI mode. The filter evaluates k > 'j' first, on the raw
    // rows, and v is checked only on the rows it keeps. An equality on k would not do:
    // ConstantPropagation folds the division with the value of k.
    withSemantics(standard) {
      withCsvTable("drop,toolong", "keep,abc") {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          val query = "SELECT v FROM csvt WHERE k > 'j' AND 10 DIV length(k) > 1"
          val expected = rawAnswer(query)
          assert(expected === Seq(Row("abc")))
          withSQLConf(scanOn) {
            val df = sql(query)
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("standard semantics: a conjunct on a checked column drops a row before others are checked") {
    // With the setting off, the filter checks a on every row and b only on the rows it keeps, so
    // the overlong b of the rejected row is never checked. The read under the setting does the
    // same, with or without whole-stage codegen.
    withSemantics(standard) {
      withCsvTableOf("s", "a VARCHAR(1), b VARCHAR(2)", "a  ,ok  ", "b,long") {
        // Even when a is checked on every row, an unread b must not fail the scan.
        for (flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag) {
            val df = sql("SELECT a FROM s")
            if (flag == scanOn) {
              val scan = normalizingScan(df, CharVarcharReadMode.Check)
              assert(scan.output.map(_.name) === Seq("a"))
              assert(scan.executeCollect().map(_.getUTF8String(0).toString).sorted.toSeq ===
                Seq("a", "b"))
            }
            checkAnswer(df, Seq(Row("a"), Row("b")))
          }
        }
        val query = "SELECT concat('<', b, '>') FROM s WHERE a = 'a'"
        Seq("true", "false").foreach { codegen =>
          withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
            val expected = rawAnswer(query)
            assert(expected === Seq(Row("<ok>")), codegen)
            withSQLConf(scanOn) {
              val df = sql(query)
              checkAnswer(df, expected)
            }
          }
        }
      }
    }
  }

  test("standard semantics: an inferred IS NOT NULL does not check VARCHAR length early") {
    // Inferring IS NOT NULL(v) must not check the length of v before the guard on k.
    withSemantics(standard) {
      withCsvTable("drop,toolong", "keep,abc") {
        val query = "SELECT k FROM csvt WHERE k = 'keep' AND v = 'abc'"
        for (codegen <- Seq("true", "false"); flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
              SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true") {
            checkAnswer(sql(query), Row("keep"))
            val e = intercept[SparkRuntimeException] {
              sql("SELECT k FROM csvt WHERE v = 'abc' AND k = 'keep'").collect()
            }
            assert(e.getCondition === "EXCEED_LIMIT_LENGTH", s"$codegen $flag")
          }
        }
      }
    }
  }

  test("padding: filters can combine raw and normalized data columns") {
    withSemantics(padding) {
      withRawPartitionedTable(partitionDirs: _*) {
        Seq("id = 1", "c = 'x' AND id = 1").foreach { condition =>
          val query = s"SELECT c, p FROM pt WHERE $condition"
          val expected = rawAnswer(query)
          assert(expected === Seq(Row("x    ", "a  ")), condition)
          withSQLConf(scanOn) {
            val df = sql(query)
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("the scan normalizes nested CHAR fields, array elements and map keys") {
    withTempDir { dir =>
      // The text SerDe separates the fields of a struct and the entries of an array or a map
      // with the collection delimiter, and a map key from its value with the map key delimiter.
      write(new File(dir, "data.txt"), "1,a,b|c,k:1", "2,abc,de|f,kk:2")
      withTable("nt") {
        sql("CREATE TABLE nt (id INT, s STRUCT<c: CHAR(3)>, a ARRAY<CHAR(3)>, " +
          "m MAP<CHAR(3), INT>) USING hive OPTIONS (fileFormat 'textfile', fieldDelim ',', " +
          s"collectionDelim '|', mapkeyDelim ':') LOCATION '${dir.getAbsolutePath}'")
        for ((semantics, mode) <- readModes) {
          withSemantics(semantics) {
            Seq("SELECT id, s, a, m FROM nt", "SELECT s, a, m FROM nt WHERE id = 1").foreach {
              query =>
                val expected = rawAnswer(query)
                withSQLConf(scanOn) {
                  val df = sql(query)
                  val scan = normalizingScan(df, mode)
                  val a = scan.output.indexWhere(_.name == "a")
                  assert(a >= 0, scan)
                  val firstElements = scan.executeCollect().map { r =>
                    r.getArray(a).getUTF8String(0).toString
                  }
                  assert(firstElements.toSeq.sorted === expected.map { r =>
                    r.getSeq[String](df.columns.indexOf("a")).head
                  }.sorted)
                  checkAnswer(df, expected)
                }
            }
          }
        }
        withSemantics(padding) {
          for (flag <- Seq(scanOff, scanOn)) {
            withSQLConf(flag) {
              checkAnswer(sql("SELECT s.c, a[1], m['k  '] FROM nt WHERE id = 1"),
                Row("a  ", "c  ", 1))
            }
          }
        }
      }
    }
  }

  test("a materialized CTE over a nested CHAR array reuses its nondeterministic value") {
    withSemantics(padding) {
      withRawTextTable("nt", "i INT, a ARRAY<CHAR(3)>", "1,x") {
        val query =
          """WITH c AS MATERIALIZED (
            |  SELECT i, concat_ws(',', a) AS z, java_method('java.lang.System', 'nanoTime') AS t
            |  FROM nt
            |)
            |SELECT l.z, r.z, l.t = r.t FROM c l JOIN c r ON l.i = r.i""".stripMargin
        for (flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
              SQLConf.REPLACE_CTE_REF_WITH_CTE_REUSE.key -> "true",
              SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
            val df = sql(query)
            if (flag == scanOn) assertAnalyzedModes(df, Some(CharVarcharReadMode.Padding))
            assert(df.collect().toSeq === Seq(Row("x  ", "x  ", true)), flag)
            val plan = df.queryExecution.executedPlan
            assert(plan.exists(_.isInstanceOf[ReusedExchangeExec]), plan)
          }
        }
      }
    }
  }

  test("a transitive CHAR join predicate guards a cast on the broadcast build side") {
    withSemantics(padding) {
      withCsvTableOf("lt", "c CHAR(3)", "abc", "xyz") {
        withCsvTableOf("rt", "k STRING, c STRING", "42,abc", "bad,xyz") {
          val query = "SELECT /*+ BROADCAST(r) */ r.n FROM lt l JOIN " +
            "(SELECT c, CAST(k AS INT) AS n FROM rt) r ON l.c = r.c WHERE l.c = 'abc'"
          for (flag <- Seq(scanOff, scanOn)) {
            withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true",
                SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "true",
                SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
              val df = sql(query)
              if (flag == scanOn) assertAnalyzedModes(df, Some(CharVarcharReadMode.Padding), None)
              checkAnswer(df, Row(42))
            }
          }
        }
      }
    }
  }

  test("nested CHAR values: no raw conjunct runs before one that can raise") {
    // CAST(s.f AS INT) fails on 'bad' under ANSI mode. A raw conjunct written after it, or one
    // that is NULL on that row, must not discard the row first. Under the legacy NULL short
    // circuit, a compiled filter would drop the row at the NULL conjunct, so it is pinned off.
    withSemantics(padding) {
      withRawTextTable("nt", "j INT, s STRUCT<f: CHAR(3)>", "0,bad", "1,1") {
        for (flag <- Seq(scanOff, scanOn); codegen <- Seq("true", "false")) {
          withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true",
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
              SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> "false") {
            Seq("CAST(s.f AS INT) > 0 AND j > 0", "j IN (1, NULL) AND CAST(s.f AS INT) > 0")
              .foreach { condition =>
                val df = sql(s"SELECT s FROM nt WHERE $condition")
                val e = intercept[SparkNumberFormatException](df.collect())
                assert(e.getCondition === "CAST_INVALID_INPUT", s"$flag $codegen $condition")
              }
          }
        }
      }
    }
  }

  test("nested CHAR values: an IS NOT NULL check does not run before a conjunct that can raise") {
    // The code-generated filter evaluates IS NOT NULL(k) just before k > 0, after the cast that
    // fails on the row. A filter outside codegen evaluates it first, and drops the row.
    withSemantics(padding) {
      withRawTextTable("nt2", "k INT, x STRING, s STRUCT<f: CHAR(3)>", "\\N,bad,a") {
        val query = "SELECT s FROM nt2 WHERE CAST(x AS INT) > 0 AND k > 0"
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag +: deferredNullChecks: _*) {
            val df = sql(query)
            val e = intercept[SparkNumberFormatException](df.collect())
            assert(e.getCondition === "CAST_INVALID_INPUT", flag)
          }
          withSQLConf(flag +: deferredNullChecks :+
              (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"): _*) {
            checkAnswer(sql(query), Seq.empty)
          }
        }
      }
    }
  }

  test("nested CHAR values: a raw conjunct does not run before a nondeterministic one") {
    withSemantics(padding) {
      val rows = (0 until 40).map(i => s"${i % 2},x")
      withRawTextTable("nr", "j INT, s STRUCT<f: CHAR(3)>", rows: _*) {
        withSQLConf(deferredNullChecks: _*) {
          val query = "SELECT j, s FROM nr WHERE rand(7) < 0.5 AND j > 0"
          val expected = rawAnswer(query)
          withSQLConf(scanOn) {
            val df = sql(query)
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("a filter that falls back from codegen uses the interpreted null check order") {
    // The compiled filter defers IS NOT NULL(k) until k > 0, after the failing cast. When the
    // method size forces fallback, the null check runs first and drops that row.
    withSemantics(padding) {
      withRawTextTable("nt", "k INT, x STRING, s STRUCT<f: CHAR(3)>", "\\N,bad,a", "1,1,b") {
        val query = "SELECT s FROM nt WHERE k IS NOT NULL AND CAST(x AS INT) > 0 AND k > 0"
        for (flag <- Seq(scanOff, scanOn)) {
          withSQLConf(flag +: deferredNullChecks: _*) {
            val e = intercept[SparkNumberFormatException](sql(query).collect())
            assert(e.getCondition === "CAST_INVALID_INPUT", flag)
            withSQLConf(SQLConf.WHOLESTAGE_HUGE_METHOD_LIMIT.key -> "1") {
              checkAnswer(sql(query), Row(Row("b  ")))
            }
          }
        }
      }
    }
  }

  test("an explicit IS NOT NULL does not run before a conjunct that can raise") {
    // No other conjunct reads k, so the code-generated filter evaluates IS NOT NULL(k) after the
    // cast that fails on the row. A filter outside codegen evaluates it first, and drops the row.
    withSemantics(padding) {
      withRawTextTable("tn", "k INT, s STRING, c CHAR(5)", "\\N,abc,x") {
        val query = "SELECT c FROM tn WHERE k IS NOT NULL AND CAST(s AS INT) > 0"
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag +: deferredNullChecks: _*) {
            val e = intercept[SparkNumberFormatException](sql(query).collect())
            assert(e.getCondition === "CAST_INVALID_INPUT", flag)
          }
          withSQLConf(flag +: deferredNullChecks :+
              (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"): _*) {
            checkAnswer(sql(query), Seq.empty)
          }
        }
      }
    }
  }

  test("an IS NOT NULL on a struct field runs only where the filter evaluates it") {
    // The code-generated filter evaluates IS NOT NULL(s.f) just before the first other conjunct
    // that contains s.f, or after all of them. s.g <=> 1 reads s but does not contain s.f, so the
    // check runs after the cast that fails on the row, and it must not drop the row first.
    withSemantics(padding) {
      withRawTextTable("tsn", "c CHAR(5), s STRUCT<f: INT, g: INT>, t STRING", "x,\\N|1,abc") {
        val unguarded =
          "SELECT c FROM tsn WHERE s.g <=> 1 AND s.f IS NOT NULL AND CAST(t AS INT) > 0"
        // s.f > 0 contains s.f, so the filter evaluates the check before it, and before the cast.
        val guarded = "SELECT c FROM tsn WHERE s.f IS NOT NULL AND s.f > 0 AND CAST(t AS INT) > 0"
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag +: deferredNullChecks: _*) {
            val e = intercept[SparkNumberFormatException](sql(unguarded).collect())
            assert(e.getCondition === "CAST_INVALID_INPUT", flag)
            checkAnswer(sql(guarded), Seq.empty)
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
    for ((semantics, mode) <- readModes) {
      withSemantics(semantics) {
        withRawPartitionedTable(partitionDirs: _*) {
          val query = "SELECT id, c, p FROM pt ORDER BY id"
          val expected = rawAnswer(query)
          assert(expected === Seq(Row(1, "x    ", "a  "), Row(2, "y    ", "b  "),
            Row(3, "z    ", "abc"), Row(4, "w    ", "abc")))
          withSQLConf(scanOn) {
            val df = sql(query)
            checkAnswer(df, expected)
            assertAnalyzedModes(df, Some(mode))
          }
        }
      }
    }
  }

  test("a static filter on a CHAR partition column prunes partitions under both flags") {
    withSemantics(padding) {
      withRawPartitionedTable(partitionDirs: _*) {
        Seq("true", "false").foreach { metastorePruning =>
          withSQLConf(SQLConf.HIVE_METASTORE_PARTITION_PRUNING.key -> metastorePruning,
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
            Seq(
              ("p = 'a'", 1, Seq(1)),
              ("p = 'a  '", 1, Seq(1)),
              ("p = 'b'", 1, Seq(2)),
              ("p IN ('a', 'abc')", 2, Seq(1, 3, 4)),
              ("p <> 'a'", 2, Seq(2, 3, 4)),
              ("p = 'a' OR p = 'b'", 2, Seq(1, 2)),
              ("p = 'zz'", 0, Seq.empty)).foreach { case (condition, partitions, ids) =>
              Seq(scanOff, scanOn).foreach { flag =>
                withSQLConf(flag) {
                  val df = sql(s"SELECT id FROM pt WHERE $condition")
                  val clue = s"$flag $metastorePruning: $condition"
                  assert(df.collect().map(_.getInt(0)).sorted.toSeq === ids, clue)
                  val scan = scanOf(df, df.queryExecution.executedPlan)
                  assert(scan.prunedPartitions.size === partitions, clue)
                  assert(scan.longMetric("numOutputRows").value === ids.size.toLong, clue)
                }
              }
            }
          }
        }
      }
    }
  }

  test("a scalar subquery prunes CHAR partitions with and without a residual data predicate") {
    withSemantics(padding) {
      withRawPartitionedTable(partitionDirs: _*) {
        withTable("sq") {
          sql("CREATE TABLE sq (k STRING) USING parquet")
          sql("INSERT INTO sq VALUES ('a  '), ('abc')")
          val partitionOnly = "SELECT id FROM pt WHERE p = (SELECT min(k) FROM sq)"
          // Partition 'abc' has two rows. Another partition also has an even id. Neither the
          // partition predicate nor the residual data predicate alone produces the right answer.
          val mixed = "SELECT id, c FROM pt WHERE p = (SELECT max(k) FROM sq) AND id % 2 = 0"
          for (aqe <- Seq("true", "false"); flag <- Seq(scanOff, scanOn)) {
            withSQLConf(flag, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
              for ((query, row) <- Seq(partitionOnly -> Row(1), mixed -> Row(4, "w    "))) {
                val df = sql(query)
                val clue = s"aqe=$aqe, $flag: $query"
                assert(df.collect().toSeq === Seq(row), clue)
                assert(scanOf(df, df.queryExecution.executedPlan).prunedPartitions.size === 1,
                  clue)
              }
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
    // The reader checks the partition values it reads, as the type of the column is CHAR, with
    // the setting on or off, and whether or not a filter would discard the row.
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

  test("reordering Hive partition columns preserves the first raw partition cast error") {
    withSemantics(standard) {
      withTempDir { dir =>
        write(new File(dir, "a=aaaa/z=oops/data.txt"), "2")
        withTable("pt") {
          sql("CREATE TABLE pt (k INT, a CHAR(1), z INT) USING hive OPTIONS " +
            s"(fileFormat 'textfile') PARTITIONED BY (a, z) LOCATION '${dir.getAbsolutePath}'")
          sql("ALTER TABLE pt RECOVER PARTITIONS")
          for (flag <- Seq(scanOff, scanOn)) {
            withSQLConf(flag, SQLConf.ANSI_ENABLED.key -> "true") {
              // z is malformed too, but projecting it first must not cast it ahead of a.
              val df = sql("SELECT z, a FROM pt")
              if (flag == scanOn) normalizingScan(df, CharVarcharReadMode.Check)
              val length = intercept[SparkRuntimeException](df.collect())
              assert(length.getCondition === "EXCEED_LIMIT_LENGTH", flag)
              assert(length.getSqlState === "54006", flag)
              val cast = intercept[SparkNumberFormatException](sql("SELECT z FROM pt").collect())
              assert(cast.getCondition === "CAST_INVALID_INPUT", flag)
              assert(cast.getSqlState === "22018", flag)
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
                assert(df.collect().toSeq === expected, flag)
                val scan = scanOf(df, df.queryExecution.executedPlan)
                assert(scan.prunedPartitions.size === 1, flag)
                assert(scan.longMetric("numOutputRows").value === 1L, flag)
              }
            }
          }
        }
      }
    }
  }

  test("metadata-only DISTINCT returns padded CHAR values even for an empty partition") {
    withSemantics(padding) {
      withSQLConf(SQLConf.OPTIMIZER_METADATA_ONLY.key -> "true") {
        // Unlike a scan, the metadata-only optimization observes the empty partition p=b.
        withRawPartitionedTable("a" -> Seq("1,x"), "b" -> Nil, "abc" -> Seq("2,y")) {
          val query = "SELECT DISTINCT p FROM pt"
          for (excluded <- Seq("", classOf[PrepareHiveScanRead].getName)) {
            withSQLConf(scanOn, SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> excluded) {
              val expected = rawAnswer(query)
              assert(expected.toSet === Set(Row("a  "), Row("b  "), Row("abc")))
              val df = sql(query)
              assertAnalyzedModes(df, Some(CharVarcharReadMode.Padding))
              val optimized = df.queryExecution.optimizedPlan
              assert(!optimized.exists(_.isInstanceOf[HiveTableRelation]), optimized)
              checkAnswer(df, expected)
            }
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

  test("a Hive scan evaluates a nondeterministic partition-only conjunct per row") {
    withSemantics(padding) {
      // One partition: evaluating rand once per partition would keep all 40 rows or none.
      withRawPartitionedTable("a" -> (1 to 40).map(i => s"$i,x")) {
        val query = "SELECT id FROM pt WHERE p <> 'zzz' AND rand(7) < length(p) / 6.0"
        val expected = rawAnswer("SELECT id FROM pt WHERE rand(7) < 0.5")
        assert(expected.nonEmpty && expected.size < 40)
        Seq(scanOff, scanOn).foreach { flag =>
          withSQLConf(flag) {
            val df = sql(query)
            assert(scanOf(df).prunedPartitions.size === 1, flag)
            checkAnswer(df, expected)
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
            // Metadata for p contains unpadded values. The query must not return those values.
            checkAnswer(sql("SELECT DISTINCT p FROM pq"), Seq(Row("a  "), Row("b  ")))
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

  test("the CHAR column statistics describe the normalized output under both flags") {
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

  test("canonical Hive reads distinguish read modes, filters and projections") {
    withSemantics(padding) {
      withRawTable(defaultRows: _*) {
        withSQLConf(scanOn) {
          def plan(suffix: String, id: Int): SparkPlan =
            sql(s"SELECT concat(c, '$suffix') AS v FROM t WHERE id >= $id").queryExecution.sparkPlan

          val original = plan("!", 2)
          assert(original.sameResult(plan("!", 2)))
          assert(!original.sameResult(plan("!", 3)))
          assert(!original.sameResult(plan("?", 2)))

          def direct(columns: String, id: Int): HiveTableScanExec =
            normalizingScan(sql(s"SELECT $columns FROM t WHERE id >= $id"),
              CharVarcharReadMode.Padding)

          val scan = direct("c, id", 2)
          assert(scan.sameResult(direct("c, id", 2)))
          assert(!scan.sameResult(direct("c, id", 3)))
          assert(!scan.sameResult(direct("id, c", 2)))

          val relation = scan.relation
          assert(relation.canonicalized.asInstanceOf[HiveTableRelation].charVarcharReadMode ===
            Some(CharVarcharReadMode.Padding))
          assert(!relation.sameResult(relation.copy(charVarcharReadMode = None)))
          assert(!relation.sameResult(
            relation.copy(charVarcharReadMode = Some(CharVarcharReadMode.Check))))
        }
      }
    }
  }

  test("both sides of a self-join of a DataFrame keep the padding it was analyzed with") {
    withCsvTableOf("t", "k STRING, c CHAR(3), v VARCHAR(2)", "key,x,toolong") {
      withSQLConf(scanOn) {
        val df = withSemantics(padding) { spark.table("t") }
        withSemantics(standard) {
          val joined = df.alias("a").join(df.alias("b"), col("a.k") === col("b.k"))
            .select(col("a.c"), col("b.v"))
          assert(readModesOf(joined) === Seq.fill(2)(Some(CharVarcharReadMode.Padding)))
          checkAnswer(joined, Row("x  ", "toolong"))
          // A fresh query under standard semantics checks v and throws.
          val fresh = sql("SELECT v FROM t")
          normalizingScan(fresh, CharVarcharReadMode.Check)
          val e = intercept[SparkRuntimeException](fresh.collect())
          assert(e.getCondition === "EXCEED_LIMIT_LENGTH")
        }
      }
    }
  }

  test("an already analyzed Hive read keeps its padding when metastore conversion is enabled") {
    withSemantics(padding) {
      // Single-pass does not yet apply Hive Parquet metastore conversion; pin to the fixed-point
      // analyzer.
      withSQLConf(
        scanOn, SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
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

  test("cache lookup distinguishes the scan from the projection under the other flag") {
    Seq(padding, standard).foreach { semantics =>
      Seq(scanOn -> scanOff, scanOff -> scanOn).foreach { case (cacheFlag, readFlag) =>
        withSemantics(semantics) {
          withRawTable("1,a,ab", "2,abcde,x") {
            try {
              withSQLConf(cacheFlag) {
                sql("CACHE TABLE t")
                val df = sql("SELECT c FROM t")
                assert(df.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation]))
                checkAnswer(df, Seq(Row("a    "), Row("abcde")))
              }
              withSQLConf(readFlag) {
                val df = sql("SELECT c FROM t")
                assert(!df.queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation]),
                  s"cached with ${cacheFlag._2}, read with ${readFlag._2}")
                checkAnswer(df, Seq(Row("a    "), Row("abcde")))
              }
            } finally {
              spark.catalog.clearCache()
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
