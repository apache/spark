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

package org.apache.spark.sql.execution.command.v1

import java.sql.Date

import org.apache.spark.SparkNumberFormatException
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.SchemaEvolution
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.catalog.CatalogTable.{VIEW_QUERY_OUTPUT_COLUMN_NAME_PREFIX, VIEW_QUERY_OUTPUT_NUM_COLUMNS, VIEW_QUERY_OUTPUT_PREFIX, VIEW_SCHEMA_MODE}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.execution.command
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructType}

class AlterViewSchemaBindingSuite
  extends command.AlterViewSchemaBindingSuiteBase with ViewCommandSuiteBase {

  private def viewMeta(viewName: String, ns: String = namespace): CatalogTable =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(viewName, Some(ns)))

  override protected def storedViewProperties(name: String): Map[String, String] =
    viewMeta(name).properties

  override protected def storedQueryColumnNames(name: String): Seq[String] =
    viewMeta(name).viewQueryColumnNames

  // Overwrites the view's stored query column names and keeps its schema.
  override protected def setStoredQueryColumnNames(viewName: String, names: Seq[String]): Unit = {
    val meta = viewMeta(viewName)
    val nameProps = names.zipWithIndex.map { case (name, i) =>
      s"$VIEW_QUERY_OUTPUT_COLUMN_NAME_PREFIX$i" -> name
    }
    val props = meta.properties.filterNot(_._1.startsWith(VIEW_QUERY_OUTPUT_PREFIX)) ++
      nameProps + (VIEW_QUERY_OUTPUT_NUM_COLUMNS -> names.length.toString)
    spark.sessionState.catalog.alterTable(meta.copy(properties = props))
  }

  override protected def setStoredSchemaModeWithoutQueryColumnNames(
      viewName: String,
      mode: String): Unit = {
    val meta = viewMeta(viewName)
    val props = meta.properties.filterNot(_._1.startsWith(VIEW_QUERY_OUTPUT_PREFIX)) +
      (VIEW_SCHEMA_MODE -> mode)
    spark.sessionState.catalog.alterTable(meta.copy(properties = props))
  }

  // A view whose column list repeats its body's names, switched to EVOLUTION, and a body that then
  // stops returning a listed column.
  private def withColumnListViewAfterSourceDropsColumn(legacy: Boolean)(f: String => Unit): Unit = {
    val src = s"$catalog.$namespace.v_evo_src_drops_column"
    val view = s"$catalog.$namespace.v_evo_column_list_src_drops_column"
    withView(view, src) {
      sql(s"CREATE VIEW $src AS SELECT 1 AS a, 2 AS b")
      sql(s"CREATE VIEW $view (a, b) AS SELECT * FROM $src")
      withSQLConf(SQLConf.VIEW_SCHEMA_EVOLUTION_DROPS_COLUMN_LIST.key -> legacy.toString) {
        sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
      }
      sql(s"CREATE OR REPLACE VIEW $src AS SELECT 1 AS a")
      f(view)
    }
  }

  test("a column-list view altered to EVOLUTION fails once its body loses a listed column") {
    withColumnListViewAfterSourceDropsColumn(legacy = false) { view =>
      assert(schemaModeOf(view) == "TYPE EVOLUTION")
      val e = intercept[AnalysisException](sql(s"SELECT * FROM $view").collect())
      assert(e.getCondition == "INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    }
  }

  test("with the legacy config a column-list view altered to EVOLUTION follows its body") {
    withColumnListViewAfterSourceDropsColumn(legacy = true) { view =>
      assert(schemaModeOf(view) == "EVOLUTION")
      val df = sql(s"SELECT * FROM $view")
      assert(df.columns.toSeq == Seq("a"))
      checkAnswer(df, Row(1))
    }
  }

  Seq("COMPENSATION", "BINDING", "TYPE EVOLUTION").foreach { mode =>
    test(s"leaving EVOLUTION for $mode rebuilds stale query column names") {
      val viewName = "v_evolution_stale_names"
      val view = s"$catalog.$namespace.$viewName"
      // Names left over from an older write, with fewer and with more columns than the schema.
      Seq(Seq("a", "b"), Seq("a", "b", "c", "d")).foreach { staleNames =>
        withView(view) {
          sql(s"CREATE VIEW $view WITH SCHEMA EVOLUTION AS SELECT 1 AS c1, 2 AS c2, 3 AS c3")
          setStoredQueryColumnNames(viewName, staleNames)

          sql(s"ALTER VIEW $view WITH SCHEMA $mode")
          checkAnswer(sql(s"SELECT * FROM $view"), Row(1, 2, 3))
          assert(viewMeta(viewName).viewQueryColumnNames == Seq("c1", "c2", "c3"))
        }
      }
    }
  }

  test("changing a non-EVOLUTION view keeps its stored query column names") {
    val viewName = "v_column_list_names"
    val view = s"$catalog.$namespace.$viewName"
    withView(view) {
      sql(s"CREATE VIEW $view (a, b) WITH SCHEMA BINDING AS SELECT 1 AS x, 2 AS y")
      sql(s"ALTER VIEW $view WITH SCHEMA COMPENSATION")
      val meta = viewMeta(viewName)
      assert(meta.viewQueryColumnNames == Seq("x", "y"))
      assert(meta.schema.fieldNames.toSeq == Seq("a", "b"))
      checkAnswer(sql(s"SELECT a, b FROM $view"), Row(1, 2))
    }
  }

  test("leaving EVOLUTION keeps stored query column names that match the schema size") {
    val viewName = "v_evolution_column_list"
    val view = s"$catalog.$namespace.$viewName"
    withView(view) {
      sql(s"CREATE VIEW $view (a, b) WITH SCHEMA BINDING AS SELECT 1 AS x, 2 AS y")
      // Older versions kept the stored names when such a view moved to EVOLUTION.
      val meta = viewMeta(viewName)
      spark.sessionState.catalog.alterTable(
        meta.copy(properties = meta.properties + (VIEW_SCHEMA_MODE -> SchemaEvolution.toString)))

      sql(s"ALTER VIEW $view WITH SCHEMA BINDING")
      checkAnswer(sql(s"SELECT a, b FROM $view"), Row(1, 2))
      assert(viewMeta(viewName).viewQueryColumnNames == Seq("x", "y"))
    }
  }

  test("leaving EVOLUTION keeps a Hive-created view without stored query column names") {
    val viewName = "v_hive_created"
    val view = s"$catalog.$namespace.$viewName"
    withView(view) {
      // Hive stores generated column names and no query column names.
      spark.sessionState.catalog.createTable(
        CatalogTable(
          identifier = TableIdentifier(viewName, Some(namespace)),
          tableType = CatalogTableType.VIEW,
          storage = CatalogStorageFormat.empty,
          schema = new StructType().add("_c0", IntegerType),
          viewText = Some("SELECT 1")),
        ignoreIfExists = false)

      sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
      sql(s"ALTER VIEW $view WITH SCHEMA BINDING")
      checkAnswer(sql(s"SELECT * FROM $view"), Row(1))
      assert(viewMeta(viewName).viewQueryColumnNames.isEmpty)
    }
  }

  test("ALTER VIEW ... WITH SCHEMA preserves the frozen SQL path") {
    // `generateViewProperties(captureNewPath = false)` is the documented behavior for
    // ALTER VIEW WITH SCHEMA: the view's body resolution path must stay pinned to the
    // create-time PATH, not the caller's current PATH. This test creates the view under
    // PATH=a, then runs ALTER VIEW WITH SCHEMA EVOLUTION under PATH=b, and asserts that
    // the persisted VIEW_RESOLUTION_PATH still reflects PATH=a.
    withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
      val viewName = "v_path_preserved_on_alter"
      val view = s"$catalog.$namespace.$viewName"
      sql(s"CREATE SCHEMA IF NOT EXISTS $catalog.alter_view_path_a")
      try {
        sql(s"SET PATH = $catalog.alter_view_path_a, system.builtin")
        sql(s"CREATE VIEW $view AS SELECT 1 AS x")
        val pathAfterCreate = spark.sessionState.catalog
          .getTableMetadata(TableIdentifier(viewName, Some(namespace)))
          .viewStoredResolutionPath
          .getOrElse(fail("Expected the view to persist a frozen SQL path"))
        val parsedCreate = CatalogManager.deserializePathEntries(pathAfterCreate)
          .getOrElse(fail(s"Expected a valid serialized path, got: $pathAfterCreate"))
        assert(parsedCreate.contains(Seq(catalog, "alter_view_path_a")),
          s"Frozen path should include alter_view_path_a; got: $parsedCreate")

        // Switch the live PATH to something else and run ALTER VIEW WITH SCHEMA.
        // The captureNewPath = false code path must NOT overwrite the frozen path.
        sql(s"SET PATH = $catalog.default, system.builtin")
        sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")

        val pathAfterAlter = spark.sessionState.catalog
          .getTableMetadata(TableIdentifier(viewName, Some(namespace)))
          .viewStoredResolutionPath
          .getOrElse(fail("Frozen SQL path was dropped by ALTER VIEW WITH SCHEMA"))
        assert(pathAfterAlter == pathAfterCreate,
          s"ALTER VIEW WITH SCHEMA must preserve the frozen path. " +
            s"Before: $pathAfterCreate; after: $pathAfterAlter")
      } finally {
        sql("SET PATH = DEFAULT_PATH")
        sql(s"DROP VIEW IF EXISTS $view")
        sql(s"DROP SCHEMA IF EXISTS $catalog.alter_view_path_a")
      }
    }
  }

  // ALTER VIEW ... WITH SCHEMA leaves the view text unchanged, so the view must keep the
  // namespace and SQL configs captured by CREATE VIEW.
  private val (homeNs, otherNs) = ("avs_ctx_home", "avs_ctx_other")
  private val schemaModes = Seq("BINDING", "COMPENSATION", "EVOLUTION", "TYPE EVOLUTION")

  /** `homeNs.orders` holds ids 1 and 2, a same-named `otherNs.orders` id 99; runs `f` in UTC. */
  private def withOrders(f: => Unit): Unit = {
    withNamespace(s"$catalog.$homeNs", s"$catalog.$otherNs") {
      withCurrentCatalogAndNamespace {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          Seq(homeNs -> "(1, TIMESTAMP'2024-03-01 12:00'), (2, TIMESTAMP'2024-03-01 23:30')",
              otherNs -> "(99, TIMESTAMP'2024-01-01 00:00')").foreach { case (ns, rows) =>
            sql(s"CREATE NAMESPACE $catalog.$ns")
            sql(s"CREATE TABLE $catalog.$ns.orders (id INT, ts TIMESTAMP) $defaultUsing")
            sql(s"INSERT INTO $catalog.$ns.orders VALUES $rows")
          }
          f
        }
      }
    }
  }

  /**
   * For each schema mode, creates `homeNs.v` over the unqualified `orders` in UTC with hints
   * disabled, then ALTERs its schema mode from `otherNs` in Asia/Tokyo with ordinals in ORDER BY
   * disabled and `confs` set, and calls `check` with the SQL configs the view stored at CREATE.
   */
  private def alterFromOtherNamespace(confs: (String, String)*)(
      check: Map[String, String] => Unit): Unit = {
    withOrders {
      schemaModes.foreach { mode =>
        sql(s"USE $catalog.$homeNs")
        withSQLConf(SQLConf.DISABLE_HINTS.key -> "true") {
          sql("CREATE OR REPLACE VIEW v AS SELECT id, CAST(ts AS DATE) d, hour(ts) h FROM orders")
        }
        val createdConfigs = viewMeta("v", homeNs).viewSQLConfigs
        sql(s"USE $catalog.$otherNs")
        val alterConfs = confs ++ Seq(
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo",
          SQLConf.ORDER_BY_ORDINAL.key -> "false")
        withSQLConf(alterConfs: _*) {
          sql(s"ALTER VIEW $catalog.$homeNs.v WITH SCHEMA $mode")
        }
        assert(viewMeta("v", homeNs).viewSchemaMode.toString == mode)
        check(createdConfigs)
      }
    }
  }

  private val keepsContextTest =
    "ALTER VIEW ... WITH SCHEMA keeps the view's captured namespace and SQL configs"

  test(keepsContextTest) {
    alterFromOtherNamespace() { createdConfigs =>
      // Reads home's `orders`, not other's, with the view's UTC date and hour.
      val day = Date.valueOf("2024-03-01")
      checkAnswer(sql(s"SELECT * FROM $catalog.$homeNs.v"), Seq(Row(1, day, 12), Row(2, day, 23)))
      val meta = viewMeta("v", homeNs)
      assert(meta.viewCatalogAndNamespace == Seq(catalog, homeNs))
      assert(meta.viewSQLConfigs == createdConfigs)
      assert(createdConfigs.get(SQLConf.SESSION_LOCAL_TIMEZONE.key).contains("UTC"))
      assert(createdConfigs.get(SQLConf.DISABLE_HINTS.key).contains("true"))
      assert(!createdConfigs.contains(SQLConf.ORDER_BY_ORDINAL.key))
    }
  }

  private val legacyRecaptureKey = SQLConf.VIEW_SCHEMA_MODE_CHANGE_RECAPTURES_CONTEXT.key

  test(s"$keepsContextTest unless $legacyRecaptureKey is true") {
    alterFromOtherNamespace(legacyRecaptureKey -> "true") { _ =>
      // The legacy behavior stores the namespace and SQL configs of the session running the ALTER.
      val meta = viewMeta("v", homeNs)
      assert(meta.viewCatalogAndNamespace == Seq(catalog, otherNs))
      val storedConfigs = meta.viewSQLConfigs
      assert(storedConfigs.get(SQLConf.SESSION_LOCAL_TIMEZONE.key).contains("Asia/Tokyo"))
      assert(storedConfigs.get(SQLConf.ORDER_BY_ORDINAL.key).contains("false"))
      assert(!storedConfigs.contains(SQLConf.DISABLE_HINTS.key))
      checkAnswer(sql(s"SELECT id FROM $catalog.$homeNs.v"), Row(99))
    }
  }

  test("ALTER VIEW ... WITH SCHEMA keeps the view's captured ANSI mode") {
    val view = s"$catalog.$namespace.v_ansi_off"
    withView(view) {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        sql(s"CREATE VIEW $view AS SELECT CAST('abc' AS INT) AS i")
      }
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        schemaModes.foreach { mode =>
          sql(s"ALTER VIEW $view WITH SCHEMA $mode")
          checkAnswer(sql(s"SELECT * FROM $view"), Row(null))
        }
      }
    }
  }

  test("a view created with ANSI mode on keeps raising after ALTER VIEW ... WITH SCHEMA " +
      "under ANSI mode off") {
    val table = s"$catalog.$namespace.t_ansi_on"
    val view = s"$catalog.$namespace.v_ansi_on"
    withTable(table) {
      withView(view) {
        sql(s"CREATE TABLE $table (s STRING) $defaultUsing")
        sql(s"INSERT INTO $table VALUES ('abc')")
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          sql(s"CREATE VIEW $view AS SELECT CAST(s AS INT) AS i FROM $table")
        }
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          schemaModes.foreach { mode =>
            sql(s"ALTER VIEW $view WITH SCHEMA $mode")
            val e = intercept[SparkNumberFormatException](sql(s"SELECT * FROM $view").collect())
            assert(e.getCondition == "CAST_INVALID_INPUT", mode)
          }
        }
      }
    }
  }
}
