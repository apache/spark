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

package org.apache.spark.sql.execution.command.v2

import org.apache.spark.{SparkException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.analysis.SchemaUnsupported
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, TableCatalog, View}
import org.apache.spark.sql.execution.{command, FileSourceScanExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.{ExamplePoint, ExamplePointUDT}
import org.apache.spark.sql.types.{
  CharType,
  StringType,
  StructField,
  StructType,
  TimestampType,
  VarcharType
}
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class CreateViewSuite extends command.CreateViewSuiteBase with ViewCommandSuiteBase {
  import testImplicits._

  test("V2: CREATE VIEW propagates DEFAULT COLLATION onto the stored View") {
    val view = s"$catalog.$namespace.v2_create_collation"
    withTable("spark_catalog.default.src_coll") {
      Seq("a", "b").toDF("col").write.saveAsTable("spark_catalog.default.src_coll")
      sql(s"CREATE VIEW $view DEFAULT COLLATION UTF8_BINARY AS " +
        s"SELECT col FROM spark_catalog.default.src_coll")
      val stored = viewCatalog.getStoredView(Array(namespace), "v2_create_collation")
      assert(stored.properties().get(TableCatalog.PROP_COLLATION) == "UTF8_BINARY")
    }
  }

  test("V2: CREATE VIEW stamps PROP_OWNER on the stored TableInfo") {
    val view = s"$catalog.$namespace.v2_create_owner"
    sql(s"CREATE VIEW $view AS SELECT 1 AS x")
    val stored = viewCatalog.getStoredView(Array(namespace), "v2_create_owner")
    assert(stored.properties().containsKey(TableCatalog.PROP_OWNER))
  }

  test("SPARK-62512: V2 CREATE VIEW keeps the CHAR/VARCHAR type of a column with a comment") {
    val baseName = "v2_create_char_comment"
    val src = "spark_catalog.default.src_char_comment"
    val modes = Seq(
      ("", s"${baseName}_def"),
      ("WITH SCHEMA BINDING", s"${baseName}_bind"),
      ("WITH SCHEMA EVOLUTION", s"${baseName}_evo"))
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5), v VARCHAR(3)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab', 'xy')")
        modes.foreach { case (mode, name) =>
          val view = s"$catalog.$namespace.$name"
          sql(s"CREATE VIEW $view (k COMMENT 'char column', w COMMENT 'varchar column') $mode " +
            s"AS SELECT c, v FROM $src")
          val cols = viewCatalog.getStoredView(Array(namespace), name).columns()
          assert(cols.map(_.name()).toSeq === Seq("k", "w"), name)
          assert(cols(0).dataType() === CharType(5), name)
          assert(cols(0).comment() === "char column", name)
          assert(cols(1).dataType() === VarcharType(3), name)
          assert(cols(1).comment() === "varchar column", name)

          withBothViewAnalyzers {
            withClue(name) {
              assert(sql(s"SELECT k, w FROM $view WHERE k = 'ab'").collect().toSeq ===
                Seq(Row("ab   ", "xy")))
              val schema = spark.table(view).schema
              assert(CharVarcharUtils.getRawType(schema(0).metadata) === Some(CharType(5)))
              assert(CharVarcharUtils.getRawType(schema(1).metadata) === Some(VarcharType(3)))
              assert(schema(0).getComment() === Some("char column"))
              assert(schema(1).getComment() === Some("varchar column"))
            }
          }
          withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
            checkAnswer(sql(s"SELECT k FROM $view WHERE k = 'ab'"), Row("ab   "))
          }
        }

        // After widening the source table, fixed views keep enforcing the stored CHAR(5) while
        // the WITH SCHEMA EVOLUTION view (stored as TYPE EVOLUTION due to the column list) takes
        // the widened CHAR(10) and preserves the comment.
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c CHAR(10), v VARCHAR(10)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('abcdefg', 'abcdefg')")
        Seq(s"${baseName}_def", s"${baseName}_bind").foreach { name =>
          val view = s"$catalog.$namespace.$name"
          withClue(name) {
            checkError(
              exception = intercept[SparkRuntimeException](sql(s"SELECT k FROM $view").collect()),
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "5"))
            assert(spark.table(view).schema(0).getComment() === Some("char column"))
          }
        }
        val evoView = s"$catalog.$namespace.${baseName}_evo"
        withBothViewAnalyzers {
          val schema = spark.table(evoView).schema
          assert(CharVarcharUtils.getRawType(schema(0).metadata) === Some(CharType(10)))
          assert(schema(0).getComment() === Some("char column"))
          assert(sql(s"SELECT k FROM $evoView WHERE k = 'abcdefg'").collect().toSeq ===
            Seq(Row("abcdefg   ")))
        }

        // The kept CHAR type follows CHAR_AS_VARCHAR, as it does for a column without a comment.
        val replaceName = s"${baseName}_def"
        val replaceView = s"$catalog.$namespace.$replaceName"
        withSQLConf(SQLConf.CHAR_AS_VARCHAR.key -> "true") {
          sql(s"CREATE OR REPLACE VIEW $replaceView " +
            s"(k COMMENT 'char column', w COMMENT 'varchar column') AS SELECT c, v FROM $src")
          val replaced = viewCatalog.getStoredView(Array(namespace), replaceName).columns()
          assert(replaced(0).dataType() === VarcharType(10))
          assert(replaced(0).comment() === "char column")
        }
      }
    }
  }

  test("SPARK-62512: V2 CREATE VIEW applies CHAR_AS_VARCHAR to a CHAR column with a comment " +
      "with first-class CHAR/VARCHAR types") {
    val name = "v2_create_char_comment_first_class"
    val view = s"$catalog.$namespace.$name"
    val src = "spark_catalog.default.src_char_comment_first_class"
    Seq(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key,
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key).foreach { firstClassKey =>
      val firstClassConfs = Map(
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") + (firstClassKey -> "true")
      withSQLConf((Seq(
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_AS_VARCHAR.key -> "false") ++ firstClassConfs): _*) {
        withTable(src) {
          sql(s"CREATE TABLE $src (c CHAR(5)) USING parquet")
          withSQLConf(SQLConf.CHAR_AS_VARCHAR.key -> "true") {
            sql(s"CREATE OR REPLACE VIEW $view (k COMMENT 'char column', n) " +
              s"AS SELECT c, c AS c2 FROM $src")
          }
          val cols = viewCatalog.getStoredView(Array(namespace), name).columns()
          assert(cols.map(_.dataType()).toSeq === Seq(VarcharType(5), VarcharType(5)),
            firstClassKey)
          assert(cols(0).comment() === "char column")
        }
      }
    }
  }

  test("V2: CREATE VIEW on a non-ViewCatalog catalog fails with MISSING_CATALOG_ABILITY.VIEWS") {
    withSQLConf(
      "spark.sql.catalog.no_view_cat" -> classOf[BasicInMemoryTableCatalog].getName) {
      val ex = intercept[AnalysisException] {
        sql("CREATE VIEW no_view_cat.default.v AS SELECT 1")
      }
      assert(ex.getCondition == "MISSING_CATALOG_ABILITY.VIEWS")
    }
  }

  test("V2: CREATE VIEW IF NOT EXISTS over a table leaves the underlying TableInfo untouched") {
    // The Base version of this scenario asserts the SQL behavior (errors / no-op);
    // here we additionally pin the v2-only post-condition that the persisted entry under
    // the colliding identifier remains a `TableInfo` and is NOT silently swapped for a
    // `View` by the IF NOT EXISTS path.
    val name = "v2_ifne_keeps_table"
    val view = s"$catalog.$namespace.$name"
    withSeededTable(view) {
      sql(s"CREATE VIEW IF NOT EXISTS $view AS SELECT 1 AS col")
      val stored = viewCatalog.getStoredInfo(Array(namespace), name)
      assert(!stored.isInstanceOf[View])
    }
  }

  test("SPARK-62436: V2 view keeps CHAR/VARCHAR types with the legacy config") {
    val view = s"$catalog.$namespace.v2_legacy_char"
    val evolutionView = s"$catalog.$namespace.v2_legacy_char_evolution"
    val legacyEvolutionView = s"$catalog.$namespace.v2_legacy_char_evolution_legacy"
    val src = "spark_catalog.default.src_legacy_char"
    def checkLegacyTypes(name: String): Unit = {
      val schema = spark.table(name).queryExecution.analyzed.schema
      assert(schema.map(_.dataType) === Seq(CharType(5), VarcharType(3)))
      checkAnswer(sql(s"SELECT count(*) FROM $name"), Row(1))
    }
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
        SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true") {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5), v VARCHAR(3)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab', 'xy')")
        sql(s"CREATE VIEW $view AS SELECT c, v FROM $src")
        sql(s"CREATE VIEW $evolutionView WITH SCHEMA EVOLUTION AS SELECT c, v FROM $view")
        withSQLConf(SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS.key -> "true") {
          sql(s"CREATE VIEW $legacyEvolutionView WITH SCHEMA EVOLUTION AS SELECT c, v FROM $view")
          Seq(view, evolutionView, legacyEvolutionView).foreach(checkLegacyTypes)
        }
        // The config is SESSION-bound, so a reading session that leaves it unset still uses the
        // value captured when the view was created (an explicit `false` overrides it).
        checkLegacyTypes(legacyEvolutionView)
        checkAnswer(spark.table(view), Row("ab   ", "xy"))
        checkAnswer(spark.table(evolutionView), Row("ab   ", "xy"))
      }
    }
  }

  private val defaultCharVarcharConfs = Seq(
    SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
    SQLConf.CHAR_AS_VARCHAR.key -> "false",
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
    SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS.key -> "false",
    SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
    SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
    SQLConf.VIEW_SCHEMA_COMPENSATION.key -> "true")

  private def withBothViewAnalyzers(f: => Unit): Unit = {
    Seq("false", "true").foreach { singlePass =>
      withClue(s"singlePass=$singlePass: ") {
        withSQLConf(
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass)(f)
      }
    }
  }

  test("SPARK-62436: V2 evolution view is read with a view its body reads in one query") {
    val src = "spark_catalog.default.src_char_cache"
    val view = s"$catalog.$namespace.v2_char_cache"
    val v1View = "spark_catalog.default.v1_char_cache"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab')")
        sql(s"CREATE VIEW $view AS SELECT c FROM $src")
        // The first reference resolves the view under the session's configs. For the LEGACY rows,
        // `spark.sql.legacy.keepCharVarcharTypesInV2Views` is SESSION-bound, so the session's
        // explicit `false` from `defaultCharVarcharConfs` overrides the `true` the view captured.
        Seq(
          ("EVOLUTION", SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key),
          ("TYPE EVOLUTION", SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key),
          ("EVOLUTION", SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS.key),
          ("TYPE EVOLUTION", SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS.key)
        ).zipWithIndex.foreach { case ((mode, key), i) =>
          val evolutionView = s"$catalog.$namespace.v2_char_cache_evolution_$i"
          withSQLConf(key -> "true") {
            sql(s"CREATE VIEW $evolutionView WITH SCHEMA $mode AS SELECT c FROM $view")
          }
          withClue(s"$mode created with $key") {
            checkAnswer(sql(s"SELECT count(*) FROM $view CROSS JOIN $evolutionView"), Row(1))
          }
        }
        Seq("EVOLUTION", "TYPE EVOLUTION").zipWithIndex.foreach { case (mode, i) =>
          val evolutionView = s"$catalog.$namespace.v2_char_cache_reverse_$i"
          sql(s"CREATE VIEW $evolutionView WITH SCHEMA $mode AS SELECT c FROM $view")
          withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
            withClue(s"$mode read with first-class types") {
              checkAnswer(sql(s"SELECT count(*) FROM $view CROSS JOIN $evolutionView"), Row(1))
            }
          }
        }
        // A session-catalog view cached under first-class CHAR/VARCHAR still hands CHAR(5) to a
        // later v2 evolution view whose stored schema is annotated STRING; sameType absorbs it.
        withView(v1View) {
          sql(s"CREATE VIEW $v1View AS SELECT c FROM $src")
          val stdView = s"$catalog.$namespace.v2_std_over_v1"
          withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
            sql(s"CREATE VIEW $stdView AS SELECT c FROM $v1View")
          }
          Seq("EVOLUTION", "TYPE EVOLUTION").zipWithIndex.foreach { case (mode, i) =>
            val evolutionOverV1 = s"$catalog.$namespace.v2_over_v1_evolution_$i"
            sql(s"CREATE VIEW $evolutionOverV1 WITH SCHEMA $mode AS SELECT c FROM $v1View")
            withClue(s"$mode over cached session-catalog view") {
              checkAnswer(
                sql(s"SELECT count(*) FROM $stdView CROSS JOIN $evolutionOverV1"), Row(1))
            }
          }
        }
      }
    }
  }

  test("SPARK-62436: cached v2 view is re-typed per reference CHAR/VARCHAR settings") {
    val src = "spark_catalog.default.src_char_retype"
    val view = s"$catalog.$namespace.v2_char_retype"
    val stdView = s"$catalog.$namespace.v2_char_retype_std"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab')")
        sql(s"CREATE VIEW $view AS SELECT c FROM $src")
        // Computed columns such as max(c) and array(c) carry no CHAR/VARCHAR metadata when typed
        // as STRING, so the evolution view's body must re-type the cached v2 view under its own
        // captured settings rather than receiving first-class CHAR(5) from the outer reference.
        Seq("EVOLUTION", "TYPE EVOLUTION").zipWithIndex.foreach { case (mode, i) =>
          val maxView = s"$catalog.$namespace.v2_char_retype_max_$i"
          val arrView = s"$catalog.$namespace.v2_char_retype_arr_$i"
          sql(s"CREATE VIEW $maxView WITH SCHEMA $mode AS SELECT max(c) AS m FROM $view")
          sql(s"CREATE VIEW $arrView WITH SCHEMA $mode AS SELECT array(c) AS a FROM $view")
          withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
            withClue(s"$mode max(c) under first-class session") {
              checkAnswer(sql(s"SELECT m FROM $view CROSS JOIN $maxView"), Row("ab   "))
            }
            withClue(s"$mode array(c) under first-class session") {
              checkAnswer(sql(s"SELECT a FROM $view CROSS JOIN $arrView"), Row(Seq("ab   ")))
            }
          }
        }
        // In a default session, a direct reference to the v2 view after a first-class view
        // reference must still be typed as annotated STRING so Scala Dataset collection works.
        withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
          sql(s"CREATE VIEW $stdView AS SELECT c FROM $view")
        }
        checkAnswer(sql(s"SELECT v.c FROM $stdView CROSS JOIN $view v"), Row("ab   "))
        // Self-joining the same cached v2 view under matching settings works.
        checkAnswer(sql(s"SELECT v1.c, v2.c FROM $view v1 CROSS JOIN $view v2"),
          Row("ab   ", "ab   "))
      }
    }
  }

  test("SPARK-62436: V2 evolution view with CHAR metadata inside a constructed struct") {
    val src = "spark_catalog.default.src_nested_char"
    val view = s"$catalog.$namespace.v2_nested_char"
    val modes = Seq(s"${view}_e" -> "EVOLUTION", s"${view}_te" -> "TYPE EVOLUTION")
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5), wider CHAR(6), v VARCHAR(3)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab', 'ab', 'xy')")
        sql(s"CREATE VIEW $view AS SELECT c, v, 'x' AS plain FROM $src")
        val body = "SELECT named_struct('a.b', c, 'plain', plain) s, " +
          "array(named_struct('i`d', c)) xs, " +
          s"map(named_struct('k:k', c), named_struct('b', v)) m FROM $view"
        modes.foreach { case (evolution, mode) =>
          sql(s"CREATE VIEW ${evolution}_reverse WITH SCHEMA $mode AS $body")
        }
        withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
          modes.foreach { case (evolution, mode) =>
            sql(s"CREATE VIEW $evolution WITH SCHEMA $mode AS $body")
            // The _reverse view, created in the default session, stores STRING types whose nested
            // fields record their CHAR/VARCHAR types. Under this session the outer reference keeps
            // the inner v2 view's CHAR(5) and VARCHAR(3) columns, and the _reverse view's body,
            // under the configs it captured, re-types them as annotated STRING inside constructed
            // structs.
            checkAnswer(sql("SELECT s.`a.b`, s.plain, xs[0].`i``d`, map_keys(m)[0].`k:k`, " +
              s"map_values(m)[0].b FROM $view CROSS JOIN ${evolution}_reverse"),
              Row("ab   ", "x", "ab   ", "ab   ", "xy"))
          }
        }
        // In a default session, the evolution view's stored schema is annotated STRING while its
        // body re-types the inner v2 view as CHAR/VARCHAR under the configs it captured.
        modes.foreach { case (evolution, _) =>
          checkAnswer(sql(s"SELECT count(*) FROM $view CROSS JOIN $evolution"), Row(1))
        }
        // A different bound, unbounded STRING, or a now-nullable struct field is a real change.
        val changes = Seq(("wider", "'x'"), ("CAST(c AS STRING)", "'x'"),
          ("c", "CAST(NULL AS STRING)"))
        changes.foreach { case (changed, plain) =>
          sql(s"CREATE OR REPLACE VIEW $view AS " +
            s"SELECT $changed AS c, v, $plain AS plain FROM $src")
          modes.foreach { case (evolution, _) =>
            val e = intercept[SparkException] {
              sql(s"SELECT count(*) FROM $view CROSS JOIN $evolution").collect()
            }
            assert(e.getCondition === "FAILED_UPDATE_VIEW_SCHEMA")
          }
        }
      }
    }
  }

  test("SPARK-62436: V2 view uses the stored or evolved CHAR/VARCHAR length after widening") {
    val src = "spark_catalog.default.src_char_length"
    val fixed = Seq("", "WITH SCHEMA BINDING").zipWithIndex.map {
      case (mode, i) => (s"$catalog.$namespace.v2_char_length_$i", mode)
    }
    val evolving = s"$catalog.$namespace.v2_char_length_evolving"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5), v VARCHAR(3), cl CHAR(5) COLLATE UTF8_LCASE) " +
          "USING parquet")
        fixed.foreach { case (view, mode) =>
          sql(s"CREATE VIEW $view $mode AS SELECT c, v, cl FROM $src")
        }
        sql(s"CREATE VIEW $evolving (k COMMENT 'key', v) WITH SCHEMA TYPE EVOLUTION " +
          s"AS SELECT c, v FROM $src")
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c CHAR(10), v VARCHAR(10), cl CHAR(10) COLLATE UTF8_LCASE) " +
          "USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab', 'xy', 'AB')")
        fixed.foreach { case (view, mode) =>
          withClue(mode) {
            checkAnswer(spark.table(view), Row("ab   ", "xy", "AB   "))
            checkAnswer(sql(s"SELECT count(*) FROM $view WHERE c = 'ab'"), Row(1))
            checkAnswer(sql(s"SELECT count(*) FROM $view WHERE c = 'ab   '"), Row(1))
            checkAnswer(sql(s"SELECT count(*) FROM $view WHERE cl = 'ab'"), Row(1))
          }
        }
        // The stored CHAR type of the legacy config applies its length through the cast.
        withSQLConf(SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS.key -> "true") {
          checkAnswer(sql(s"SELECT count(*) FROM ${fixed.head._1} WHERE c = 'ab   '"), Row(1))
        }
        sql(s"INSERT INTO $src VALUES ('abcdefg', 'abcdefg', 'ABCDEFG')")
        fixed.foreach { case (view, mode) =>
          withClue(mode) {
            Seq("c" -> "5", "v" -> "3", "cl" -> "5").foreach { case (column, limit) =>
              val e = intercept[SparkRuntimeException](sql(s"SELECT $column FROM $view").collect())
              checkError(
                exception = e,
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> limit))
            }
          }
        }
        withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
          val df = sql(s"SELECT rtrim(c), v FROM ${fixed.head._1} WHERE v = 'abcdefg'")
          checkAnswer(df, Row("abcdefg", "abcdefg"))
        }
        withBothViewAnalyzers {
          val schema = spark.table(evolving).schema
          assert(CharVarcharUtils.getRawType(schema("k").metadata).contains(CharType(10)))
          assert(CharVarcharUtils.getRawType(schema("v").metadata).contains(VarcharType(10)))
          assert(schema("k").getComment().contains("key"))
          val rows = sql(s"SELECT k, v FROM $evolving WHERE k = 'ab' OR k = 'abcdefg' ORDER BY k")
          assert(rows.collect().toSeq ===
            Seq(Row("ab        ", "xy"), Row("abcdefg   ", "abcdefg")))
        }
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c STRING, v STRING) USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab', 'unbounded')")
        withBothViewAnalyzers {
          val df = sql(s"SELECT k, v FROM $evolving WHERE k = 'ab'")
          assert(df.schema.forall(f => CharVarcharUtils.getRawTypeString(f.metadata).isEmpty))
          assert(df.schema("k").getComment().contains("key"))
          assert(df.collect().toSeq === Seq(Row("ab", "unbounded")))
        }
      }
    }
  }

  test("SPARK-62436: unchanged V2 view preserves scan padding and Parquet filter pushdown") {
    val scanConfs = defaultCharVarcharConfs.toMap ++ Map(
      SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
      SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "true",
      SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "false",
      SQLConf.LEGACY_NO_CHAR_PADDING_IN_PREDICATE.key -> "true")
    Seq(false, true).foreach { pad =>
      val src = s"spark_catalog.default.src_char_pushdown_$pad"
      val view = s"$catalog.$namespace.v2_char_pushdown_$pad"
      withSQLConf(scanConfs.updated(SQLConf.READ_SIDE_CHAR_PADDING.key, pad.toString).toSeq: _*) {
        withTempPath { path =>
          // An external writer can store a short CHAR value. Spark's own INSERT pads on write.
          Seq(("ab", "xy"), ("cd   ", "zz"), ("toolong", "no")).toDF("c", "v")
            .write.parquet(path.toString)
          withTable(src) {
            sql(s"CREATE TABLE $src (c CHAR(5), v VARCHAR(3)) USING parquet LOCATION '$path'")
            sql(s"CREATE VIEW $view AS SELECT c, v FROM $src")
            withBothViewAnalyzers {
              val short = sql(s"SELECT c FROM $view WHERE v = 'xy'")
              assert(short.collect().toSeq === Seq(Row(if (pad) "ab   " else "ab")),
                short.queryExecution)
              assert(sql(s"SELECT c FROM $view WHERE v = 'no'").collect().toSeq ===
                Seq(Row("toolong")))
              def filters(table: String, condition: String): String = {
                val plan = sql(s"SELECT c FROM $table WHERE $condition").queryExecution.sparkPlan
                plan.collectFirst { case scan: FileSourceScanExec =>
                  scan.metadata("PushedFilters")
                }.getOrElse(fail(s"No Parquet scan in $plan"))
              }
              val c = "c = 'cd'"
              val charFilters = filters(view, c)
              assert(charFilters === filters(src, c), s"readSideCharPadding=$pad")
              if (!pad) assert(charFilters.contains("EqualTo(c,cd   )"))
              assert(filters(view, "v = 'xy'").contains("EqualTo(v,xy)"))
              // An explicit cast in the user's query still drops the CHAR annotation.
              val plain = sql(s"SELECT v FROM $view WHERE CAST(c AS STRING) = 'ab'")
              assert(plain.collect().toSeq === (if (pad) Seq.empty else Seq(Row("xy"))))
            }
            if (!pad) {
              // Reuse the same raw files under a new declaration: the fixed bound must still
              // reject oversize values, but must not force short CHAR values up to that bound.
              sql(s"DROP TABLE $src")
              sql(s"CREATE TABLE $src (c CHAR(10), v VARCHAR(3)) USING parquet LOCATION '$path'")
              checkAnswer(sql(s"SELECT c FROM $view WHERE v = 'xy'"), Row("ab"))
              val e = intercept[SparkRuntimeException] {
                sql(s"SELECT c FROM $view WHERE v = 'no'").collect()
              }
              checkError(e, "EXCEED_LIMIT_LENGTH", parameters = Map("limit" -> "5"))
            }
          }
        }
      }
    }
  }

  test("SPARK-62436: fixed V2 view compares nested CHAR fields after the source widens") {
    val src = "spark_catalog.default.src_nested_length"
    val view = s"$catalog.$namespace.v2_nested_length"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        def create(n: Int): Unit =
          sql(s"CREATE TABLE $src (s STRUCT<k: CHAR($n)>, a ARRAY<CHAR($n)>) USING parquet")
        create(5)
        sql(s"CREATE VIEW $view WITH SCHEMA BINDING AS SELECT s, a FROM $src")
        sql(s"DROP TABLE $src")
        create(10)
        sql(s"INSERT INTO $src SELECT named_struct('k', 'ab'), array('ab')")
        checkAnswer(sql(s"SELECT v.s.k, v.a[0] FROM $view v JOIN $src t " +
          "ON v.s = t.s AND v.a = t.a"), Row("ab   ", "ab   "))
      }
    }
  }

  test("SPARK-63483: fixed V2 views over OBJECT columns enforce their CHAR/VARCHAR lengths") {
    val src = "spark_catalog.default.src_object_length"
    withSQLConf(defaultCharVarcharConfs :+ (SQLConf.OBJECT_TYPE_ENABLED.key -> "true"): _*) {
      withTable(src) {
        // An OBJECT column behaves like a STRUCT column.
        for {
          rowType <- Seq("STRUCT", "OBJECT")
          (mode, i) <- Seq("BINDING", "COMPENSATION").zipWithIndex
          ansi <- Seq("true", "false")
        } withClue(s"$rowType, $mode, ansi: $ansi: ")(withSQLConf(
            SQLConf.ANSI_ENABLED.key -> ansi) {
          val create = if (rowType == "STRUCT") "named_struct" else "object"
          val prefix = s"$catalog.$namespace.v2_${rowType}_length_${i}_$ansi"
          val views = Seq(s"${prefix}_column", s"${prefix}_array", s"${prefix}_new")
          def createSource(char: Int, varchar: Int, value: String): Unit = {
            sql(s"DROP TABLE IF EXISTS $src")
            sql(s"CREATE TABLE $src (o $rowType<c: CHAR($char), v: VARCHAR($varchar)>, " +
              s"l ARRAY<$rowType<c: CHAR($char)>>, c CHAR($char)) USING parquet")
            sql(s"INSERT INTO $src VALUES ($create('c', '$value', 'v', 'xy'), " +
              s"array($create('c', '$value')), '$value')")
          }
          def checkViews(expected: String): Unit = withBothViewAnalyzers {
            assert(
              sql(s"SELECT o.c, o.v FROM ${views(0)}").collect() === Array(Row(expected, "xy")))
            assert(sql(s"SELECT l[0].c FROM ${views(1)}").collect() === Array(Row(expected)))
            assert(sql(s"SELECT o.c FROM ${views(2)}").collect() === Array(Row(expected)))
          }

          createSource(char = 5, varchar = 3, "ab")
          Seq("o", "l", s"$create('c', c) AS o").zip(views).foreach { case (column, view) =>
            sql(s"CREATE VIEW $view WITH SCHEMA $mode AS SELECT $column FROM $src")
          }
          checkViews("ab   ")
          // A column that has the stored lengths needs no cast.
          views.take(2).foreach { view =>
            val plan = sql(s"SELECT * FROM $view").queryExecution.optimizedPlan
            assert(!plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[Cast]))), plan)
          }

          createSource(char = 3, varchar = 2, "ab")
          checkViews("ab   ")
          createSource(char = 10, varchar = 8, "ab")
          checkViews("ab   ")
          createSource(char = 10, varchar = 8, "abcdefg")
          withBothViewAnalyzers {
            Seq("o.c", "l[0].c", "o.c").zip(views).foreach { case (column, view) =>
              checkError(
                exception = intercept[SparkRuntimeException] {
                  sql(s"SELECT $column FROM $view").collect()
                },
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "5"))
            }
          }
        })
      }
    }
  }

  test("SPARK-63483: fixed V2 views over OBJECT columns fail for an invalid conversion") {
    val src = "spark_catalog.default.src_object_conversion"
    withSQLConf(defaultCharVarcharConfs :+ (SQLConf.OBJECT_TYPE_ENABLED.key -> "true"): _*) {
      withTable(src) {
        for {
          (rowType, create) <- Seq("STRUCT" -> "named_struct", "OBJECT" -> "object")
          (newType, value, condition) <- Seq(
            ("BIGINT", "3000000000", "CAST_OVERFLOW"),
            ("STRING", "'abc'", "CAST_INVALID_INPUT"))
        } withClue(s"$rowType, $newType: ") {
          val view = s"$catalog.$namespace.v2_${rowType}_conversion_$newType"
          def createSource(x: String): Unit = {
            sql(s"DROP TABLE IF EXISTS $src")
            sql(s"CREATE TABLE $src (s STRUCT<x: $x, o: $rowType<c: CHAR(3)>>) USING parquet")
          }
          createSource("INT")
          sql(s"CREATE VIEW $view WITH SCHEMA COMPENSATION AS SELECT * FROM $src")
          createSource(newType)
          sql(s"INSERT INTO $src VALUES (named_struct('x', $value, 'o', $create('c', 'a')))")
          // The cast of the view is an ANSI cast, whatever the session that reads it uses.
          Seq("true", "false").foreach { ansi =>
            withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
              withBothViewAnalyzers {
                val e = intercept[SparkThrowable](sql(s"SELECT s.x FROM $view").collect())
                assert(e.getCondition === condition)
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-62436: V2 TYPE EVOLUTION view over a CHAR column whose type changes fails") {
    val src = "spark_catalog.default.src_char_type_change"
    val view = s"$catalog.$namespace.v2_char_type_change"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5)) USING parquet")
        sql(s"CREATE VIEW $view WITH SCHEMA TYPE EVOLUTION AS SELECT c FROM $src")
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c INT) USING parquet")
        // The schema sync cannot alter a view in a v2 catalog.
        val e = intercept[SparkException](sql(s"SELECT count(*) FROM $view").collect())
        assert(e.getCondition === "FAILED_UPDATE_VIEW_SCHEMA")
      }
    }
  }

  test("SPARK-62436: streaming read of a V2 view created with view schema binding disabled") {
    val name = "v2_stream_no_schema_binding"
    val view = s"$catalog.$namespace.$name"
    val src = "spark_catalog.default.src_stream_no_schema_binding"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5)) USING parquet")
        withSQLConf(SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "false") {
          sql(s"CREATE VIEW $view AS SELECT c FROM $src")
        }
        val stored = viewCatalog.getStoredView(Array(namespace), name)
        assert(stored.schemaMode() === SchemaUnsupported.toString)
        assert(stored.columns().map(_.dataType()).toSeq === Seq(CharType(5)))
        withSQLConf(SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true") {
          checkError(
            exception = intercept[AnalysisException] {
              spark.readStream.table(view)
            },
            condition = "CANNOT_READ_VIEW_AS_STREAM.PERMANENT_VIEW",
            sqlState = "42KDE",
            parameters = Map("viewName" -> s"`$catalog`.`$namespace`.`$name`"))
        }
      }
    }
  }

  test("SPARK-62436: streaming read of a cached V2 view over CHAR is rejected") {
    val name = "v2_stream_cached_char"
    val view = s"$catalog.$namespace.$name"
    val src = "spark_catalog.default.src_stream_cached_char"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5)) USING parquet")
        sql(s"CREATE VIEW $view AS SELECT c FROM $src")
        // Batch reference caches the view in `v2ViewCache`; STREAM reference must still fail.
        checkError(
          exception = intercept[AnalysisException] {
            sql(s"SELECT * FROM $view CROSS JOIN STREAM $view")
          },
          condition = "CANNOT_READ_VIEW_AS_STREAM.PERMANENT_VIEW",
          sqlState = "42KDE",
          parameters = Map("viewName" -> s"`$catalog`.`$namespace`.`$name`"))
      }
    }
  }

  test("SPARK-62436: V2 write and parse_sql handle nested CHAR under quoted struct field names") {
    val view = s"$catalog.$namespace.v2_quoted_struct_char"
    val dst = s"$nonPartitionCatalog.$namespace.dst_quoted_struct_char"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        sql(s"CREATE VIEW $view AS SELECT named_struct('a.b', CAST('x' AS CHAR(5))) AS s")
      }
      withTable(dst) {
        sql(s"CREATE TABLE $dst (s STRUCT<`a.b`: STRING>) $defaultUsing")
        sql(s"INSERT INTO $dst SELECT s FROM $view")
        checkAnswer(spark.table(dst), Row(Row("x    ")))
      }
      withSQLConf(SQLConf.PARSE_SQL_ENABLED.key -> "true") {
        val analyzedJson = sql(s"SELECT parse_sql('SELECT s FROM $view', 'ANALYZE')")
          .head().getString(0)
        assert(analyzedJson.contains("\"name\":\"a.b\""), analyzedJson)
        assert(analyzedJson.contains("\"name\":\"char\",\"length\":5"), analyzedJson)
      }
    }
  }

  test("SPARK-62436: V2 evolution views over nested CHAR/VARCHAR with comments or NOT NULL") {
    val src = "spark_catalog.default.src_nested_comment"
    val v2Src = s"$nonPartitionCatalog.$namespace.src_v2_nested_not_null"
    val evoName = "v2_nested_comment_evo"
    val teName = "v2_nested_comment_te"
    val defName = "v2_nested_comment_def"
    val bindName = "v2_nested_comment_bind"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src, v2Src) {
        sql(s"CREATE TABLE $src (s STRUCT<k: VARCHAR(5) COMMENT 'key'>) USING parquet")
        sql(s"INSERT INTO $src SELECT named_struct('k', 'ab')")
        sql(s"CREATE VIEW $catalog.$namespace.$evoName WITH SCHEMA EVOLUTION AS SELECT s FROM $src")
        sql(s"CREATE VIEW $catalog.$namespace.$teName WITH SCHEMA TYPE EVOLUTION " +
          s"AS SELECT s FROM $src")
        sql(s"CREATE VIEW $catalog.$namespace.$defName AS SELECT s FROM $src")
        sql(s"CREATE VIEW $catalog.$namespace.$bindName WITH SCHEMA BINDING AS SELECT s FROM $src")

        val expectedWithComment =
          StructType(Seq(StructField("k", VarcharType(5)).withComment("key")))
        val expectedWithoutComment = StructType(Seq(StructField("k", VarcharType(5))))
        Seq(evoName, teName).foreach { n =>
          assert(viewCatalog.getStoredView(Array(namespace), n).columns().head.dataType() ===
            expectedWithComment, n)
          checkAnswer(sql(s"SELECT count(*) FROM $catalog.$namespace.$n"), Row(1))
        }
        Seq(defName, bindName).foreach { n =>
          assert(viewCatalog.getStoredView(Array(namespace), n).columns().head.dataType() ===
            expectedWithoutComment, n)
          checkAnswer(sql(s"SELECT count(*) FROM $catalog.$namespace.$n"), Row(1))
        }

        // Compensation view over STRUCT<v: VARIANT NOT NULL, c: VARCHAR(5) COMMENT 'key'> keeps
        // nullable VARIANT in getRawSchema (matching parseDataType), so reading the unchanged
        // table, dropping the comment, and widening VARCHAR(5) to VARCHAR(10) all succeed.
        val variantV1Src = "spark_catalog.default.src_variant_not_null_comment"
        val variantV2Src = s"$nonPartitionCatalog.$namespace.src_v2_variant_not_null_comment"
        val variantV1CompView = "spark_catalog.default.v1_variant_not_null_comp"
        val variantV2CompView = s"$catalog.$namespace.v2_variant_not_null_comp"
        val variantV2OnV2CompView = s"$catalog.$namespace.v2_on_v2_variant_not_null_comp"
        withTable(variantV1Src, variantV2Src) {
          sql(s"CREATE TABLE $variantV1Src " +
            "(s STRUCT<v: VARIANT NOT NULL, c: VARCHAR(5) COMMENT 'key'>) USING parquet")
          sql(s"CREATE TABLE $variantV2Src " +
            s"(s STRUCT<v: VARIANT NOT NULL, c: VARCHAR(5) COMMENT 'key'>) $defaultUsing")
          withView(variantV1CompView) {
            sql(s"CREATE VIEW $variantV1CompView WITH SCHEMA COMPENSATION " +
              s"AS SELECT s FROM $variantV1Src")
            sql(s"CREATE VIEW $variantV2CompView WITH SCHEMA COMPENSATION " +
              s"AS SELECT s FROM $variantV1Src")
            sql(s"CREATE VIEW $variantV2OnV2CompView WITH SCHEMA COMPENSATION " +
              s"AS SELECT s FROM $variantV2Src")
            checkAnswer(sql(s"SELECT count(*) FROM $variantV1CompView"), Row(0))
            checkAnswer(sql(s"SELECT count(*) FROM $variantV2CompView"), Row(0))
            checkAnswer(sql(s"SELECT count(*) FROM $variantV2OnV2CompView"), Row(0))

            // Removing only the sibling comment must still allow reading the view.
            sql(s"DROP TABLE $variantV1Src")
            sql(s"CREATE TABLE $variantV1Src " +
              "(s STRUCT<v: VARIANT NOT NULL, c: VARCHAR(5)>) USING parquet")
            checkAnswer(sql(s"SELECT count(*) FROM $variantV1CompView"), Row(0))
            checkAnswer(sql(s"SELECT count(*) FROM $variantV2CompView"), Row(0))

            // Widening the VARCHAR sibling must also succeed and enforce the stored VARCHAR(5).
            sql(s"DROP TABLE $variantV1Src")
            sql(s"CREATE TABLE $variantV1Src " +
              "(s STRUCT<v: VARIANT NOT NULL, c: VARCHAR(10) COMMENT 'key'>) USING parquet")
            sql(s"INSERT INTO $variantV1Src SELECT named_struct('v', parse_json('1'), 'c', 'ab')")
            checkAnswer(sql(s"SELECT count(*) FROM $variantV2CompView"), Row(1))
            checkAnswer(sql(s"SELECT s.c FROM $variantV2CompView"), Row("ab"))
            sql(s"INSERT INTO $variantV1Src " +
              "SELECT named_struct('v', parse_json('2'), 'c', 'toolong')")
            checkError(
              exception = intercept[SparkRuntimeException](
                sql(s"SELECT s.c FROM $variantV2CompView").collect()),
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "5"))
          }
        }

        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (s STRUCT<k: VARCHAR(10) COMMENT 'key'>) USING parquet")
        sql(s"INSERT INTO $src SELECT named_struct('k', 'abcdef')")
        Seq(evoName, teName).foreach { n =>
          checkAnswer(sql(s"SELECT count(*) FROM $catalog.$namespace.$n"), Row(1))
        }

        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (s STRUCT<k: INT COMMENT 'key'>) USING parquet")
        Seq(evoName, teName).foreach { n =>
          val e = intercept[SparkException](
            sql(s"SELECT count(*) FROM $catalog.$namespace.$n").collect())
          assert(e.getCondition === "FAILED_UPDATE_VIEW_SCHEMA", n)
        }

        // V2 table with nested NOT NULL field.
        sql(s"CREATE TABLE $v2Src (s STRUCT<k: VARCHAR(5) NOT NULL>) $defaultUsing")
        sql(s"INSERT INTO $v2Src SELECT named_struct('k', 'ab')")
        Seq("EVOLUTION", "TYPE EVOLUTION").zipWithIndex.foreach { case (mode, i) =>
          val v = s"$catalog.$namespace.v2_nested_not_null_$i"
          sql(s"CREATE VIEW $v WITH SCHEMA $mode AS SELECT s FROM $v2Src")
          checkAnswer(sql(s"SELECT count(*) FROM $v"), Row(1))
        }

        // Evolution views over CHAR with CHAR_AS_VARCHAR enabled and over named_struct must store
        // the query's actual CHAR types so schema sync succeeds on read.
        val charSrc = "spark_catalog.default.src_evo_char_as_varchar"
        withTable(charSrc) {
          sql(s"CREATE TABLE $charSrc (c CHAR(5)) USING parquet")
          sql(s"INSERT INTO $charSrc VALUES ('ab')")
          Seq(false, true).foreach { preserve =>
            withSQLConf(
              SQLConf.CHAR_AS_VARCHAR.key -> "true",
              SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> preserve.toString) {
              Seq("EVOLUTION", "TYPE EVOLUTION").zipWithIndex.foreach { case (mode, i) =>
                val v = s"$catalog.$namespace.v2_evo_char_as_varchar_${preserve}_$i"
                sql(s"CREATE VIEW $v WITH SCHEMA $mode AS SELECT c FROM $charSrc")
                checkAnswer(sql(s"SELECT c FROM $v"), Row("ab   "))
              }
            }
          }
          val nsName = "v2_evo_named_struct_char"
          sql(s"CREATE VIEW $catalog.$namespace.$nsName WITH SCHEMA EVOLUTION " +
            s"AS SELECT named_struct('a', c) AS s FROM $charSrc")
          assert(viewCatalog.getStoredView(Array(namespace), nsName).columns().head.dataType() ===
            StructType(Seq(StructField("a", CharType(5)))))
          checkAnswer(sql(s"SELECT s.a FROM $catalog.$namespace.$nsName"), Row("ab   "))
        }
      }
    }
  }

  test("SPARK-62436: V2 view over UNION ALL and other non-passthrough plans enforces bound") {
    val src = "spark_catalog.default.src_union_char"
    val v2Src = s"$nonPartitionCatalog.$namespace.src_v2_passthrough_char"
    val v1View = "spark_catalog.default.v1_widened_char"
    val v1SubqView = "spark_catalog.default.v1_subq_union_char"
    val v1UnpivotView = "spark_catalog.default.v1_unpivot_struct_char"
    val view = s"$catalog.$namespace.v2_union_char"
    val cteView = s"$catalog.$namespace.v2_union_char_cte"
    val rollupView = s"$catalog.$namespace.v2_union_char_rollup"
    val lateralView = s"$catalog.$namespace.v2_union_char_lateral"
    val scalarSubqView = s"$catalog.$namespace.v2_union_char_scalar_subq"
    val unpivotView = s"$catalog.$namespace.v2_unpivot_struct_char"
    val overV1View = s"$catalog.$namespace.v2_over_v1_widened_char"
    val passthroughV2View = s"$catalog.$namespace.v2_passthrough_v2_table"
    val overflowView = s"$catalog.$namespace.v2_union_char_overflow"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src, v2Src) {
        sql(s"CREATE TABLE $src (c CHAR(3)) USING parquet")
        sql(s"CREATE VIEW $view AS SELECT c FROM $src UNION ALL SELECT 'x' AS c")
        sql(s"CREATE VIEW $cteView AS " +
          s"WITH u AS (SELECT c FROM $src UNION ALL SELECT 'x' AS c) SELECT c FROM u")
        sql(s"CREATE VIEW $rollupView AS " +
          s"SELECT c FROM (SELECT c FROM $src UNION ALL SELECT 'x' AS c) GROUP BY ROLLUP(c)")
        sql(s"CREATE VIEW $lateralView AS " +
          s"SELECT l.c FROM (SELECT 1) t, " +
          s"LATERAL (SELECT c FROM $src UNION ALL SELECT 'x' AS c) l")
        sql(s"CREATE VIEW $overflowView AS SELECT c FROM $src UNION ALL SELECT 'toolong' AS c")

        withBothViewAnalyzers {
          Seq(view, cteView).foreach { v =>
            withClue(v) {
              assert(sql(s"SELECT c FROM $v").collect().toSeq === Seq(Row("x  ")))
              assert(sql(s"SELECT count(*) FROM $v WHERE c = 'x  '").collect().toSeq ===
                Seq(Row(1)))
              assert(sql(s"SELECT count(*) FROM $v WHERE c = 'x'").collect().toSeq ===
                Seq(Row(1)))
            }
          }
          assert(sql(s"SELECT count(*) FROM $rollupView WHERE c = 'x  '").collect().toSeq ===
            Seq(Row(1)))
          checkError(
            exception = intercept[SparkRuntimeException](sql(s"SELECT c FROM $overflowView")
              .collect()),
            condition = "EXCEED_LIMIT_LENGTH",
            parameters = Map("limit" -> "3"))
        }
        // Scan-owned read normalization avoids the unrelated single-pass PlanRewriter +
        // LateralJoin + ApplyCharTypePadding attribute-rewriting mismatch when testing both
        // analyzers; also verify fixed-point with scan-owned normalization off.
        Seq(
          ("false", "false"),
          ("true", "true")
        ).foreach { case (singlePass, scanNorm) =>
          withClue(s"lateral singlePass=$singlePass scanNorm=$scanNorm: ") {
            withSQLConf(
              SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
              SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> scanNorm) {
              assert(sql(s"SELECT c FROM $lateralView").collect().toSeq === Seq(Row("x  ")))
              assert(sql(s"SELECT count(*) FROM $lateralView WHERE c = 'x  '").collect().toSeq ===
                Seq(Row(1)))
            }
          }
        }

        // Scalar subquery returning a struct over a UNION ALL (hidden inside the subquery plan):
        // the fixed V2 view must keep its cast and pad 'x' to 'x  ' when read under legacy typing.
        withView(v1SubqView) {
          withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
            sql(s"CREATE VIEW $v1SubqView AS SELECT c FROM $src")
            sql(s"CREATE VIEW $scalarSubqView AS " +
              s"SELECT (SELECT named_struct('c', c) FROM $v1SubqView LIMIT 1) AS s")
          }
          sql(s"CREATE OR REPLACE VIEW $v1SubqView AS " +
            s"SELECT c FROM $src UNION ALL SELECT 'x' AS c")
          withSQLConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "true") {
            withBothViewAnalyzers {
              assert(sql(s"SELECT s.c FROM $scalarSubqView").collect().toSeq === Seq(Row("x  ")))
            }
          }
        }

        // UNPIVOT merges struct field metadata from the first column via StructType.unionLikeMerge
        // with no UnionBase in the plan; the fixed V2 view must keep its cast and pad 'x'.
        withView(v1UnpivotView) {
          withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
            sql(s"CREATE VIEW $v1UnpivotView AS " +
              s"SELECT named_struct('c', c) AS a, named_struct('c', c) AS b FROM $src")
            sql(s"CREATE VIEW $unpivotView AS " +
              s"SELECT s FROM $v1UnpivotView UNPIVOT (s FOR k IN (a, b))")
          }
          sql(s"CREATE OR REPLACE VIEW $v1UnpivotView AS " +
            s"SELECT named_struct('c', c) AS a, named_struct('c', 'x') AS b FROM $src")
          sql(s"INSERT INTO $src VALUES ('a')")
          withSQLConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "true") {
            withBothViewAnalyzers {
              assert(sql(s"SELECT s.c FROM $unpivotView").collect().toSeq ===
                Seq(Row("a  "), Row("x  ")))
            }
          }
        }

        // Fixed V2 view over a V1 view whose underlying table later widened from CHAR(3) to
        // CHAR(10) must still enforce the V2 view's CHAR(3) bound.
        withView(v1View) {
          sql(s"CREATE VIEW $v1View AS SELECT c FROM $src")
          sql(s"CREATE VIEW $overV1View AS SELECT c FROM $v1View")
          sql(s"DROP TABLE $src")
          sql(s"CREATE TABLE $src (c CHAR(10)) USING parquet")
          sql(s"INSERT INTO $src VALUES ('toolong')")
          withBothViewAnalyzers {
            checkError(
              exception = intercept[SparkRuntimeException](sql(s"SELECT c FROM $overV1View")
                .collect()),
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "3"))
          }
        }

        // Passthrough V2 view over a V2 table (padded via ApplyCharTypePadding projection) and
        // over a V1 table with scan-owned normalization off/on still drop the view's cast.
        sql(s"CREATE TABLE $v2Src (c CHAR(3), v VARCHAR(3)) $defaultUsing")
        sql(s"INSERT INTO $v2Src VALUES ('x', 'y')")
        sql(s"CREATE VIEW $passthroughV2View AS SELECT c, v FROM $v2Src")
        val v2Analyzed = spark.table(passthroughV2View).queryExecution.analyzed
        assert(!v2Analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[Cast]))))
        checkAnswer(spark.table(passthroughV2View), Row("x  ", "y"))

        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c CHAR(3)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('x')")
        val v1ScanView = s"$catalog.$namespace.v2_passthrough_v1_scan_norm"
        sql(s"CREATE VIEW $v1ScanView AS SELECT c FROM $src")
        Seq("false", "true").foreach { scanNorm =>
          withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> scanNorm) {
            withBothViewAnalyzers {
              val analyzed = sql(s"SELECT c FROM $v1ScanView").queryExecution.analyzed
              assert(!analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[Cast]))))
              assert(sql(s"SELECT c FROM $v1ScanView").collect().toSeq === Seq(Row("x  ")))
            }
          }
        }
      }
    }
  }

  test("SPARK-62436: V2 INSERT into CHAR destination enforces length regardless of column name") {
    val src = "spark_catalog.default.src_v2_write_len"
    val okSrc = "spark_catalog.default.src_v2_write_len_ok"
    val view = s"$catalog.$namespace.v2_write_len"
    val okView = s"$catalog.$namespace.v2_write_len_ok"
    val dst = s"$nonPartitionCatalog.$namespace.dst_v2_write_len"
    withSQLConf(
        (defaultCharVarcharConfs :+
          (SQLConf.STORE_ASSIGNMENT_POLICY.key ->
            SQLConf.StoreAssignmentPolicy.ANSI.toString)): _*) {
      withTempPath { path =>
        Seq("toolong").toDF("c").write.parquet(path.toString)
        withTable(src, okSrc, dst) {
          sql(s"CREATE TABLE $src (c CHAR(5)) USING parquet LOCATION '$path'")
          sql(s"CREATE VIEW $view AS SELECT c FROM $src")
          sql(s"CREATE TABLE $okSrc (c CHAR(5)) USING parquet")
          sql(s"INSERT INTO $okSrc VALUES ('ab')")
          sql(s"CREATE VIEW $okView AS SELECT c FROM $okSrc")
          sql(s"CREATE TABLE $dst (c CHAR(5)) $defaultUsing")
          sql(s"INSERT INTO $dst SELECT c FROM $okView")
          checkAnswer(spark.table(dst), Row("ab   "))
          Seq(s"SELECT c FROM $view", s"SELECT c AS renamed FROM $view").foreach { query =>
            withClue(query) {
              checkError(
                exception = intercept[SparkRuntimeException](sql(s"INSERT INTO $dst $query")),
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "5"))
            }
          }

          // Under LEGACY storeAssignmentPolicy, compatible schemas still run write-side
          // CHAR/VARCHAR length checks while incompatible writes keep rejecting LEGACY.
          val srcStruct = s"$nonPartitionCatalog.$namespace.src_v2_legacy_req_varchar"
          val dstStruct = s"$nonPartitionCatalog.$namespace.dst_v2_legacy_req_varchar"
          withTable(srcStruct, dstStruct) {
            sql(s"CREATE TABLE $srcStruct (s STRUCT<k: VARCHAR(5) NOT NULL>) $defaultUsing")
            sql(s"CREATE TABLE $dstStruct (s STRUCT<k: VARCHAR(5) NOT NULL>) $defaultUsing")
            sql(s"INSERT INTO $srcStruct VALUES (named_struct('k', 'ab')), (NULL)")

            withSQLConf(
                SQLConf.STORE_ASSIGNMENT_POLICY.key ->
                  SQLConf.StoreAssignmentPolicy.LEGACY.toString) {
              sql(s"INSERT INTO $dst SELECT c FROM $okView")
              checkAnswer(spark.table(dst), Seq(Row("ab   "), Row("ab   ")))
              checkError(
                exception = intercept[SparkRuntimeException](
                  sql(s"INSERT INTO $dst SELECT c FROM $view")),
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "5"))
              val e = intercept[AnalysisException](
                sql(s"INSERT INTO $dst SELECT c AS renamed FROM $view"))
              assert(e.getCondition === "_LEGACY_ERROR_TEMP_1000")

              // Copying between two V2 tables with the same nullable STRUCT containing a NOT NULL
              // VARCHAR field must succeed under LEGACY for positional insert, by-name append,
              // and overwrite (preserving inner non-nullability via KnownNotNull).
              sql(s"INSERT INTO $dstStruct SELECT * FROM $srcStruct")
              sql(s"INSERT INTO $dstStruct BY NAME SELECT s FROM $srcStruct")
              checkAnswer(spark.table(dstStruct),
                Seq(Row(Row("ab")), Row(null), Row(Row("ab")), Row(null)))
              sql(s"INSERT OVERWRITE $dstStruct SELECT * FROM $srcStruct")
              checkAnswer(spark.table(dstStruct), Seq(Row(Row("ab")), Row(null)))
            }
          }

          // First-class CHAR/VARCHAR V2 writes with matching schemas clean metadata without
          // looping in ResolveOutputRelation.
          withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
            sql(s"INSERT INTO $dst SELECT c FROM $okSrc")
            checkAnswer(spark.table(dst), Seq(Row("ab   "), Row("ab   "), Row("ab   ")))
          }
        }
      }
    }
  }

  test("SPARK-62436: V2 BINDING view rejects incompatible type change and CTE views enforce " +
      "bound") {
    val src = "spark_catalog.default.src_binding_incompat"
    val bindView = s"$catalog.$namespace.v2_binding_incompat"
    val multiCteView = s"$catalog.$namespace.v2_multi_ref_cte_varchar2"
    val matCteView = s"$catalog.$namespace.v2_materialized_cte_varchar2"
    val teCteView = s"$catalog.$namespace.v2_te_cte_varchar2"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c VARCHAR(2), s STRUCT<k: CHAR(3)>) USING parquet")
        sql(s"CREATE VIEW $bindView WITH SCHEMA BINDING AS SELECT c, s FROM $src")
        // Multi-reference and MATERIALIZED CTEs lift WithCTE above the view's top-level Project.
        sql(s"CREATE VIEW $multiCteView AS " +
          s"WITH u AS (SELECT c FROM $src) SELECT a.c FROM u a JOIN u b ON a.c = b.c")
        sql(s"CREATE VIEW $matCteView AS " +
          s"WITH u AS MATERIALIZED (SELECT c FROM $src) SELECT c FROM u")
        sql(s"CREATE VIEW $teCteView WITH SCHEMA TYPE EVOLUTION AS " +
          s"WITH u AS MATERIALIZED (SELECT c FROM $src) SELECT c FROM u")

        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c VARCHAR(10), s STRUCT<k: CHAR(3)>) USING parquet")
        sql(s"INSERT INTO $src SELECT 'abcdef', named_struct('k', 'ab')")
        withBothViewAnalyzers {
          Seq(multiCteView, matCteView).foreach { v =>
            withClue(v) {
              checkError(
                exception = intercept[SparkRuntimeException](sql(s"SELECT c FROM $v").collect()),
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "2"))
            }
          }
          assert(CharVarcharUtils.getRawType(spark.table(teCteView).schema("c").metadata)
            .contains(VarcharType(10)))
          assert(sql(s"SELECT c FROM $teCteView").collect().toSeq === Seq(Row("abcdef")))
        }

        // Changing CHAR/VARCHAR to INT on a WITH SCHEMA BINDING view must fail analysis even
        // on SELECT count(*) (UpCastRule rejects INT -> CHAR/VARCHAR).
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c INT, s STRUCT<k: CHAR(3)>) USING parquet")
        withBothViewAnalyzers {
          val e = intercept[AnalysisException](sql(s"SELECT count(*) FROM $bindView").collect())
          assert(e.getCondition === "CANNOT_UP_CAST_DATATYPE")
        }
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c VARCHAR(2), s STRUCT<k: INT>) USING parquet")
        withBothViewAnalyzers {
          val e = intercept[AnalysisException](sql(s"SELECT count(*) FROM $bindView").collect())
          assert(e.getCondition === "CANNOT_UP_CAST_DATATYPE")
        }
      }
    }
  }

  test("SPARK-62436: Fixed V2 view enforces VARCHAR length stored on nested named_struct field") {
    val codes = "spark_catalog.default.src_named_struct_codes"
    val innerV = s"$catalog.$namespace.v2_inner_named_struct_code"
    val outerCompV = s"$catalog.$namespace.v2_outer_named_struct_comp"
    val outerBindV = s"$catalog.$namespace.v2_outer_named_struct_bind"
    val outerArrV = s"$catalog.$namespace.v2_outer_named_struct_arr"
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(codes) {
        sql(s"CREATE TABLE $codes (code VARCHAR(2), wider_code VARCHAR(8), n INT) USING parquet")
        sql(s"INSERT INTO $codes VALUES ('ok', 'abcdef', 1)")
        sql(s"CREATE VIEW $innerV AS SELECT code FROM $codes")
        sql(s"CREATE VIEW $outerCompV WITH SCHEMA COMPENSATION AS " +
          s"SELECT named_struct('code', code) AS details FROM $innerV")
        sql(s"CREATE VIEW $outerBindV WITH SCHEMA BINDING AS " +
          s"SELECT named_struct('code', code) AS details FROM $innerV")
        sql(s"CREATE VIEW $outerArrV WITH SCHEMA COMPENSATION AS " +
          s"SELECT array(named_struct('code', code)) AS items FROM $innerV")

        withBothViewAnalyzers {
          assert(sql(s"SELECT length(details.code) FROM $outerCompV").collect().toSeq ===
            Seq(Row(2)))
          assert(sql(s"SELECT length(details.code) FROM $outerBindV").collect().toSeq ===
            Seq(Row(2)))
          assert(sql(s"SELECT length(items[0].code) FROM $outerArrV").collect().toSeq ===
            Seq(Row(2)))
        }

        // Redefine only the inner view to expose the wider column; all fixed outer views must
        // keep enforcing the original VARCHAR(2) limit saved on details.code.
        sql(s"CREATE OR REPLACE VIEW $innerV AS SELECT wider_code AS code FROM $codes")
        withBothViewAnalyzers {
          Seq(
            s"SELECT length(details.code) FROM $outerCompV",
            s"SELECT length(details.code) FROM $outerBindV",
            s"SELECT length(items[0].code) FROM $outerArrV"
          ).foreach { q =>
            withClue(q) {
              checkError(
                exception = intercept[SparkRuntimeException](sql(q).collect()),
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "2"))
            }
          }
        }

        // Changing the inner view column to INT must fail analysis on the BINDING outer view
        // even for SELECT count(*).
        sql(s"CREATE OR REPLACE VIEW $innerV AS SELECT n AS code FROM $codes")
        withBothViewAnalyzers {
          val e = intercept[AnalysisException](sql(s"SELECT count(*) FROM $outerBindV").collect())
          assert(e.getCondition === "CANNOT_UP_CAST_DATATYPE")
        }
      }
    }
  }

  test("SPARK-62436: V2 INSERT preserves UDT beside CHAR and parses reserved keyword fields") {
    val udtDst = s"$nonPartitionCatalog.$namespace.dst_v2_udt_char"
    val kwView = s"$catalog.$namespace.v2_kw_struct_char"
    withSQLConf(
        (defaultCharVarcharConfs ++ Seq(
          SQLConf.STORE_ASSIGNMENT_POLICY.key -> SQLConf.StoreAssignmentPolicy.ANSI.toString,
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.ENFORCE_RESERVED_KEYWORDS.key -> "true")): _*) {
      withTable(udtDst) {
        val charStructType = StructType(Seq(
          StructField("u", new ExamplePointUDT()),
          StructField("c", CharType(5))))
        val strStructType = StructType(Seq(
          StructField("u", new ExamplePointUDT()),
          StructField("c", StringType)))
        withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
          spark.createDataFrame(
            spark.sparkContext.parallelize(Seq(Row(Row(new ExamplePoint(1.0, 2.0), "ab")))),
            StructType(Seq(StructField("s", charStructType))))
            .writeTo(udtDst).create()
        }
        val okDf = spark.createDataFrame(
          spark.sparkContext.parallelize(Seq(Row(Row(new ExamplePoint(1.0, 2.0), "cd")))),
          StructType(Seq(StructField("s", strStructType))))
        okDf.writeTo(udtDst).append()
        checkAnswer(spark.table(udtDst),
          Seq(Row(Row(new ExamplePoint(1.0, 2.0), "ab   ")),
            Row(Row(new ExamplePoint(1.0, 2.0), "cd   "))))

        val tooLongDf = spark.createDataFrame(
          spark.sparkContext.parallelize(Seq(Row(Row(new ExamplePoint(1.0, 2.0), "toolong")))),
          StructType(Seq(StructField("s", strStructType))))
        checkError(
          exception = intercept[SparkRuntimeException](tooLongDf.writeTo(udtDst).append()),
          condition = "EXCEED_LIMIT_LENGTH",
          parameters = Map("limit" -> "5"))
      }

      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        sql(s"CREATE VIEW $kwView AS SELECT named_struct('select', CAST('x' AS CHAR(5))) AS s")
      }
      checkAnswer(sql(s"SELECT s.`select` FROM $kwView"), Row("x    "))
    }
  }

  test("SPARK-62436: CTAS from V2 view keeps TIMESTAMP_LTZ beside CHAR under TIMESTAMP_NTZ") {
    val src = "spark_catalog.default.src_struct_ts_char"
    val view = s"$catalog.$namespace.v2_struct_ts_char"
    val dstV1 = "spark_catalog.default.dst_v1_struct_ts_char"
    val dstV2 = s"$nonPartitionCatalog.$namespace.dst_v2_struct_ts_char"
    withSQLConf(
        (defaultCharVarcharConfs ++ Seq(
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
          SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ")): _*) {
      withTable(src, dstV1, dstV2) {
        sql(s"CREATE TABLE $src (s STRUCT<ts: TIMESTAMP, c: CHAR(5)>) USING parquet")
        sql(s"INSERT INTO $src SELECT named_struct('ts', TIMESTAMP '2025-01-01 12:00:00', " +
          "'c', 'ab')")
        sql(s"CREATE VIEW $view AS SELECT s FROM $src")
        checkAnswer(sql(s"SELECT CAST(s.ts AS STRING), s.c FROM $view"),
          Row("2025-01-01 12:00:00", "ab   "))

        withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_NTZ") {
          sql(s"CREATE TABLE $dstV1 USING parquet AS SELECT s FROM $view")
          sql(s"CREATE TABLE $dstV2 $defaultUsing AS SELECT s FROM $view")
          Seq(dstV1, dstV2).foreach { dst =>
            withClue(dst) {
              val sType = spark.table(dst).schema("s").dataType.asInstanceOf[StructType]
              assert(sType("ts").dataType === TimestampType)
              checkAnswer(sql(s"SELECT CAST(s.ts AS STRING), s.c FROM $dst"),
                Row("2025-01-01 12:00:00", "ab   "))
            }
          }
        }
      }
    }
  }
}
