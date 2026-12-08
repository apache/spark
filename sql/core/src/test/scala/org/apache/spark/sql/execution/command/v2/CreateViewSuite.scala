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

import org.apache.spark.{SparkException, SparkRuntimeException}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.analysis.SchemaUnsupported
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, TableCatalog, View}
import org.apache.spark.sql.execution.{command, FileSourceScanExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, VarcharType}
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
        // A view keeps the legacy config it was created with.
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
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab')")
        sql(s"CREATE VIEW $view AS SELECT c FROM $src")
        // The first reference resolves the view under the session's configs, and the body of
        // the evolution view, resolved under the configs it captured, is served that relation.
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
            checkAnswer(sql(s"SELECT count(*) FROM $view CROSS JOIN ${evolution}_reverse"), Row(1))
          }
        }
        // Resolve the inner view as STRING first. The struct fields, not the constructed columns,
        // carry the declared types when the evolution view reuses that relation.
        modes.foreach { case (evolution, _) =>
          checkAnswer(sql("SELECT s.`a.b`, s.plain, xs[0].`i``d`, map_keys(m)[0].`k:k`, " +
            s"map_values(m)[0].b FROM $view CROSS JOIN $evolution"),
            Row("ab   ", "x", "ab   ", "ab   ", "xy"))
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
        sql(s"CREATE TABLE $src (c CHAR(5), v VARCHAR(3)) USING parquet")
        fixed.foreach { case (view, mode) =>
          sql(s"CREATE VIEW $view $mode AS SELECT c, v FROM $src")
        }
        sql(s"CREATE VIEW $evolving (k COMMENT 'key', v) WITH SCHEMA TYPE EVOLUTION " +
          s"AS SELECT c, v FROM $src")
        sql(s"DROP TABLE $src")
        sql(s"CREATE TABLE $src (c CHAR(10), v VARCHAR(10)) USING parquet")
        sql(s"INSERT INTO $src VALUES ('ab', 'xy')")
        fixed.foreach { case (view, mode) =>
          withClue(mode) {
            checkAnswer(spark.table(view), Row("ab   ", "xy"))
            checkAnswer(sql(s"SELECT count(*) FROM $view WHERE c = 'ab'"), Row(1))
            checkAnswer(sql(s"SELECT count(*) FROM $view WHERE c = 'ab   '"), Row(1))
          }
        }
        // The stored CHAR type of the legacy config applies its length through the cast.
        withSQLConf(SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS.key -> "true") {
          checkAnswer(sql(s"SELECT count(*) FROM ${fixed.head._1} WHERE c = 'ab   '"), Row(1))
        }
        sql(s"INSERT INTO $src VALUES ('abcdefg', 'abcdefg')")
        fixed.foreach { case (view, mode) =>
          withClue(mode) {
            Seq("c" -> "5", "v" -> "3").foreach { case (column, limit) =>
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
            condition = "_LEGACY_ERROR_TEMP_1018",
            parameters = Map("quoted" -> s"$namespace.$name"))
        }
      }
    }
  }
}
