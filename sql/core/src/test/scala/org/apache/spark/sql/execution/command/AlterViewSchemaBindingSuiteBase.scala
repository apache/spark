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

package org.apache.spark.sql.execution.command

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.catalog.CatalogTable.VIEW_HAS_COLUMN_LIST
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.LongType

/**
 * Unified tests for `ALTER VIEW ... WITH SCHEMA` against V1 (session) and V2 view catalogs.
 */
trait AlterViewSchemaBindingSuiteBase extends QueryTest with DDLCommandTestUtils {
  override val command: String = "ALTER VIEW ... WITH SCHEMA"

  protected def namespace: String = "default"

  protected def createView(view: String): Unit = {
    sql(s"CREATE VIEW $view AS SELECT 1 AS x")
  }

  protected def schemaModeOf(view: String): String = {
    val rows = sql(s"SHOW CREATE TABLE $view").collect()
    val ddl = rows.head.getString(0)
    // Extract the WITH SCHEMA <mode> clause if present.
    val pattern = """WITH SCHEMA\s+(BINDING|COMPENSATION|EVOLUTION|TYPE EVOLUTION)""".r
    pattern.findFirstMatchIn(ddl).map(_.group(1)).getOrElse("BINDING")
  }

  test("set EVOLUTION") {
    val view = s"$catalog.$namespace.v_schema_evolve"
    createView(view)
    sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
    assert(schemaModeOf(view) == "EVOLUTION")
  }

  test("set COMPENSATION") {
    val view = s"$catalog.$namespace.v_schema_compensate"
    createView(view)
    sql(s"ALTER VIEW $view WITH SCHEMA COMPENSATION")
    assert(schemaModeOf(view) == "COMPENSATION")
  }

  test("set BINDING (default)") {
    val view = s"$catalog.$namespace.v_schema_binding"
    createView(view)
    sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
    sql(s"ALTER VIEW $view WITH SCHEMA BINDING")
    assert(schemaModeOf(view) == "BINDING")
  }

  test("WITH SCHEMA does not change the view body") {
    val view = s"$catalog.$namespace.v_schema_body_intact"
    sql(s"CREATE VIEW $view AS SELECT 7 AS x")
    sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
    checkAnswer(sql(s"SELECT * FROM $view"), org.apache.spark.sql.Row(7))
  }

  // The stored properties of the view `name` in `namespace`, including internal ones.
  protected def storedViewProperties(name: String): Map[String, String]

  // Overwrites the stored query column names of the view `name` in `namespace`.
  protected def setStoredQueryColumnNames(name: String, names: Seq[String]): Unit

  // The stored query column names of the view `name` in `namespace`.
  protected def storedQueryColumnNames(name: String): Seq[String]

  // Stores `mode` as the schema mode of the view `name` in `namespace` and drops its stored query
  // column names, keeping its other properties.
  protected def setStoredSchemaModeWithoutQueryColumnNames(name: String, mode: String): Unit

  test("EVOLUTION on a view with a reordered column list keeps the column list") {
    withTable("prices") {
      sql("CREATE TABLE prices (sku STRING, list_price INT, sale_price INT) USING parquet")
      sql("INSERT INTO prices VALUES ('A-1', 100, 80), ('B-2', 50, 45)")
      val view = s"$catalog.$namespace.v_evo_reordered_column_list"
      sql(s"CREATE VIEW $view (sku, sale_price, list_price) AS " +
        "SELECT sku, list_price, sale_price FROM spark_catalog.default.prices")
      val query = s"SELECT sku, sale_price, list_price FROM $view"
      val expected = Seq(Row("A-1", 100, 80), Row("B-2", 50, 45))
      checkAnswer(sql(query), expected)

      sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
      checkAnswer(sql(query), expected)
      assert(schemaModeOf(view) == "TYPE EVOLUTION")
    }
  }

  test("EVOLUTION on a COMPENSATION view with a renaming column list keeps the column list") {
    val view = s"$catalog.$namespace.v_evo_renaming_column_list"
    sql(s"CREATE VIEW $view (id, given) WITH SCHEMA COMPENSATION AS " +
      "SELECT emp_id, first_name FROM VALUES (1, 'Ada'), (2, 'Alan') AS emp(emp_id, first_name)")
    sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
    checkAnswer(sql(s"SELECT id, given FROM $view"), Seq(Row(1, "Ada"), Row(2, "Alan")))
    assert(schemaModeOf(view) == "TYPE EVOLUTION")
  }

  test("EVOLUTION on a view without a column list stays EVOLUTION") {
    val view = s"$catalog.$namespace.v_evo_no_column_list"
    sql(s"CREATE VIEW $view AS " +
      "SELECT sku, list_price AS lp FROM VALUES ('A-1', 100) AS prices(sku, list_price)")
    sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
    checkAnswer(sql(s"SELECT sku, lp FROM $view"), Row("A-1", 100))
    assert(schemaModeOf(view) == "EVOLUTION")
  }

  test("EVOLUTION on a view with an identity column list keeps the column list") {
    val src = s"$catalog.$namespace.v_evo_identity_src"
    val viewName = "v_evo_identity_column_list"
    val view = s"$catalog.$namespace.$viewName"
    sql(s"CREATE VIEW $src AS SELECT 1 AS a")
    sql(s"CREATE VIEW $view (a) AS SELECT * FROM $src")
    sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
    assert(schemaModeOf(view) == "TYPE EVOLUTION")
    assert(storedViewProperties(viewName).get(VIEW_HAS_COLUMN_LIST).contains("true"))
    val userPropertyKeys = sql(s"SHOW TBLPROPERTIES $view").collect().map(_.getString(0))
    assert(!userPropertyKeys.contains(VIEW_HAS_COLUMN_LIST))
    assert(!sql(s"SHOW CREATE TABLE $view").head().getString(0).contains(VIEW_HAS_COLUMN_LIST))

    sql(s"CREATE OR REPLACE VIEW $src AS SELECT 1 AS a, 2 AS b")
    val df = sql(s"SELECT * FROM $view")
    assert(df.columns.toSeq == Seq("a"))
    checkAnswer(df, Row(1))

    // TYPE EVOLUTION still adopts a type change of a listed column. The v2 test catalog cannot
    // store the schema change that this read writes.
    if (catalogVersion == "V1") {
      sql(s"CREATE OR REPLACE VIEW $src AS SELECT CAST(1 AS BIGINT) AS a, 2 AS b")
      val widened = sql(s"SELECT * FROM $view")
      assert(widened.schema.map(f => f.name -> f.dataType) == Seq("a" -> LongType))
      checkAnswer(widened, Row(1L))
    }
  }

  test("ALTER VIEW ... AS and CREATE OR REPLACE VIEW drop the column list") {
    val viewName = "v_evo_column_list_replaced"
    val view = s"$catalog.$namespace.$viewName"
    Seq(s"ALTER VIEW $view AS SELECT 1 AS a",
        s"CREATE OR REPLACE VIEW $view AS SELECT 1 AS a").foreach { replace =>
      withView(view) {
        sql(s"CREATE VIEW $view (a) AS SELECT 1 AS a")
        assert(storedViewProperties(viewName).contains(VIEW_HAS_COLUMN_LIST))
        sql(replace)
        assert(!storedViewProperties(viewName).contains(VIEW_HAS_COLUMN_LIST))
        sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
        assert(schemaModeOf(view) == "EVOLUTION")
      }
    }
  }

  test("EVOLUTION on a view without the column list property detects a renaming column list") {
    val viewName = "v_evo_column_list_unmarked"
    val view = s"$catalog.$namespace.$viewName"
    sql(s"CREATE VIEW $view (id, given) AS " +
      "SELECT emp_id, first_name FROM VALUES (1, 'Ada') AS emp(emp_id, first_name)")
    // Views created by older versions do not have the property.
    sql(s"ALTER VIEW $view UNSET TBLPROPERTIES ('$VIEW_HAS_COLUMN_LIST')")
    assert(!storedViewProperties(viewName).contains(VIEW_HAS_COLUMN_LIST))
    sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
    checkAnswer(sql(s"SELECT id, given FROM $view"), Row(1, "Ada"))
    assert(schemaModeOf(view) == "TYPE EVOLUTION")
  }

  test("EVOLUTION on an EVOLUTION view with stale query column names stays EVOLUTION") {
    val viewName = "v_evo_stale_query_column_names"
    val view = s"$catalog.$namespace.$viewName"
    // Names left over from an older write, with fewer, more and as many columns as the schema.
    Seq(Seq("a", "b"), Seq("a", "b", "c", "d"), Seq("c2", "c1", "c3")).foreach { staleNames =>
      withView(view) {
        sql(s"CREATE VIEW $view WITH SCHEMA EVOLUTION AS SELECT 1 AS c1, 2 AS c2, 3 AS c3")
        setStoredQueryColumnNames(viewName, staleNames)
        sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
        assert(schemaModeOf(view) == "EVOLUTION", s"names $staleNames")
        assert(storedQueryColumnNames(viewName).isEmpty, s"names $staleNames")
        checkAnswer(sql(s"SELECT * FROM $view"), Row(1, 2, 3))
      }
    }
  }

  test("EVOLUTION repairs a view whose stale query column names differ in count") {
    val viewName = "v_evo_stale_names_count_mismatch"
    val view = s"$catalog.$namespace.$viewName"
    for {
      mode <- Seq("BINDING", "COMPENSATION", "TYPE EVOLUTION")
      // Names left over from an older write, with fewer and with more columns than the schema.
      staleNames <- Seq(Seq("a", "b"), Seq("a", "b", "c", "d"))
    } {
      withView(view) {
        sql(s"CREATE VIEW $view WITH SCHEMA $mode AS SELECT 1 AS c1, 2 AS c2, 3 AS c3")
        setStoredQueryColumnNames(viewName, staleNames)
        sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
        assert(schemaModeOf(view) == "EVOLUTION", s"mode $mode, names $staleNames")
        assert(storedQueryColumnNames(viewName).isEmpty, s"mode $mode, names $staleNames")
        checkAnswer(sql(s"SELECT * FROM $view"), Row(1, 2, 3))
      }
    }
  }

  test("EVOLUTION ignores the column list property on a view without stored query column names") {
    val viewName = "v_evo_column_list_property_without_names"
    val view = s"$catalog.$namespace.$viewName"
    // An older version's ALTER VIEW ... WITH SCHEMA EVOLUTION drops the names and keeps the
    // property; a later switch, such as to BINDING, keeps the view without names.
    Seq("EVOLUTION", "BINDING").foreach { mode =>
      withView(view) {
        sql(s"CREATE VIEW $view (id, given) AS " +
          "SELECT emp_id, first_name FROM VALUES (1, 'Ada') AS emp(emp_id, first_name)")
        setStoredSchemaModeWithoutQueryColumnNames(viewName, mode)
        assert(storedViewProperties(viewName).get(VIEW_HAS_COLUMN_LIST).contains("true"))
        sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
        assert(schemaModeOf(view) == "EVOLUTION", s"mode $mode")
        assert(storedQueryColumnNames(viewName).isEmpty, s"mode $mode")
      }
    }
  }

  test("EVOLUTION drops the column list with the legacy config") {
    val viewName = "v_evo_column_list_legacy"
    val view = s"$catalog.$namespace.$viewName"
    sql(s"CREATE VIEW $view (id, given) AS " +
      "SELECT first_name, emp_id FROM VALUES (1, 'Ada') AS emp(emp_id, first_name)")
    withSQLConf(SQLConf.VIEW_SCHEMA_EVOLUTION_DROPS_COLUMN_LIST.key -> "true") {
      sql(s"ALTER VIEW $view WITH SCHEMA EVOLUTION")
    }
    assert(schemaModeOf(view) == "EVOLUTION")
    assert(storedQueryColumnNames(viewName).isEmpty)
  }

  test("BINDING and COMPENSATION on a view with a column list keep the requested mode") {
    val view = s"$catalog.$namespace.v_non_evo_column_list_mode"
    sql(s"CREATE VIEW $view (a, b) WITH SCHEMA BINDING AS SELECT 1 AS x, 2 AS y")
    sql(s"ALTER VIEW $view WITH SCHEMA COMPENSATION")
    assert(schemaModeOf(view) == "COMPENSATION")
    sql(s"ALTER VIEW $view WITH SCHEMA BINDING")
    assert(schemaModeOf(view) == "BINDING")
  }
}
