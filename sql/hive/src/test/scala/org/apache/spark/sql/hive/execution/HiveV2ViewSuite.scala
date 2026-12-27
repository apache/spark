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

import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, InMemoryRelationCatalog}
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf

/**
 * Tests for CREATE VIEW and ALTER VIEW ... AS on a DS v2 view catalog in a Hive session.
 * `HiveSessionStateBuilder` builds its own analyzer, so these check that it validates v2 views
 * the same way as the analyzer of an in-memory session.
 */
class HiveV2ViewSuite extends QueryTest with TestHiveSingleton {

  private val catalog = "v2_view_cat"
  private val namespace = "ns"

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.set(s"spark.sql.catalog.$catalog", classOf[InMemoryRelationCatalog].getName)
  }

  override def afterAll(): Unit = {
    try {
      spark.sessionState.catalogManager.reset()
      spark.conf.unset(s"spark.sql.catalog.$catalog")
    } finally {
      super.afterAll()
    }
  }

  private def viewName(name: String): String = s"`$catalog`.`$namespace`.`$name`"

  // Runs `f` with the v2 namespace as the current namespace. Views are referenced by their
  // single-part names because `TestHiveQueryExecution` converts every relation name in a query
  // to a v1 `TableIdentifier` before analysis, and that rejects the three-part names of a
  // non-session catalog (IDENTIFIER_TOO_MANY_NAME_PARTS). This is a test-only artifact: the Hive
  // analyzer resolves such names, and so does a plain `QueryExecution`. Two-part names are
  // avoided too, as `TestHiveQueryExecution` also auto-loads its built-in test tables (such as
  // `src`) for any name that matches one.
  private def withV2Namespace(f: => Unit): Unit = {
    withNamespace(s"$catalog.$namespace") {
      sql(s"CREATE NAMESPACE $catalog.$namespace")
      withCurrentCatalogAndNamespace {
        sql(s"USE $catalog.$namespace")
        f
      }
    }
  }

  test("CREATE VIEW and ALTER VIEW ... AS on a v2 view catalog") {
    withV2Namespace {
      sql("CREATE VIEW v AS SELECT id FROM range(3)")
      checkAnswer(sql("SELECT * FROM v"), Seq(Row(0), Row(1), Row(2)))
      sql("ALTER VIEW v AS SELECT id * 10 AS id FROM range(2)")
      checkAnswer(sql("SELECT * FROM v"), Seq(Row(0), Row(10)))
    }
  }

  test("CREATE VIEW and ALTER VIEW ... AS on a v2 view catalog reject temporary objects") {
    withV2Namespace {
      sql("CREATE VIEW v AS SELECT id FROM range(3)")
      withTempView("tmp_view") {
        spark.range(3).createOrReplaceTempView("tmp_view")
        Seq(
          "CREATE VIEW v_tmp AS SELECT id FROM tmp_view" -> "v_tmp",
          "ALTER VIEW v AS SELECT id FROM tmp_view" -> "v").foreach { case (stmt, view) =>
          checkError(
            exception = intercept[AnalysisException](sql(stmt)),
            condition = "INVALID_TEMP_OBJ_REFERENCE",
            parameters = Map(
              "obj" -> "VIEW",
              "objName" -> viewName(view),
              "tempObj" -> "VIEW",
              "tempObjName" -> "`tmp_view`"))
        }
      }
      sql("CREATE TEMPORARY FUNCTION tmp_func(x BIGINT) RETURNS BIGINT RETURN x + 1")
      try {
        Seq(
          "CREATE VIEW v_tmp AS SELECT tmp_func(id) AS id FROM range(3)" -> "v_tmp",
          "ALTER VIEW v AS SELECT tmp_func(id) AS id FROM range(3)" -> "v").foreach {
          case (stmt, view) =>
            checkError(
              exception = intercept[AnalysisException](sql(stmt)),
              condition = "INVALID_TEMP_OBJ_REFERENCE",
              parameters = Map(
                "obj" -> "VIEW",
                "objName" -> viewName(view),
                "tempObj" -> "FUNCTION",
                "tempObjName" -> "`tmp_func`"))
        }
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS tmp_func")
      }
      sql("DECLARE VARIABLE tmp_var INT DEFAULT 1")
      try {
        Seq(
          "CREATE VIEW v_tmp AS SELECT tmp_var AS id" -> "v_tmp",
          "ALTER VIEW v AS SELECT tmp_var AS id" -> "v").foreach { case (stmt, view) =>
          checkError(
            exception = intercept[AnalysisException](sql(stmt)),
            condition = "INVALID_TEMP_OBJ_REFERENCE",
            parameters = Map(
              "obj" -> "VIEW",
              "objName" -> viewName(view),
              "tempObj" -> "VARIABLE",
              "tempObjName" -> "`tmp_var`"))
        }
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS tmp_var")
      }
      checkAnswer(sql("SELECT * FROM v"), Seq(Row(0), Row(1), Row(2)))
    }
  }

  test("CREATE VIEW and ALTER VIEW ... AS on a v2 view catalog reject auto-generated aliases") {
    withSQLConf(SQLConf.ALLOW_AUTO_GENERATED_ALIAS_FOR_VEW.key -> "false") {
      withV2Namespace {
        sql("CREATE VIEW v AS SELECT id FROM range(3)")
        Seq(
          "CREATE VIEW v_alias AS SELECT id + 1 FROM range(3)" -> "v_alias",
          "ALTER VIEW v AS SELECT id + 1 FROM range(3)" -> "v").foreach { case (stmt, view) =>
          checkError(
            exception = intercept[AnalysisException](sql(stmt)),
            condition = "CREATE_PERMANENT_VIEW_WITHOUT_ALIAS",
            parameters = Map("name" -> viewName(view), "attr" -> "\"(id + 1)\""))
        }
      }
    }
  }

  test("CREATE OR REPLACE VIEW and ALTER VIEW ... AS on a v2 view catalog reject cycles") {
    withV2Namespace {
      sql("CREATE VIEW v1 AS SELECT id FROM range(3)")
      sql("CREATE VIEW v2 AS SELECT id FROM v1")
      Seq(
        "CREATE OR REPLACE VIEW v1 AS SELECT id FROM v2",
        "ALTER VIEW v1 AS SELECT id FROM v2").foreach { stmt =>
        checkError(
          exception = intercept[AnalysisException](sql(stmt)),
          condition = "RECURSIVE_VIEW",
          parameters = Map(
            "viewIdent" -> viewName("v1"),
            "newPath" -> s"${viewName("v1")} -> ${viewName("v2")} -> ${viewName("v1")}"))
      }
    }
  }

  test("CREATE VIEW on a catalog without view support") {
    withSQLConf(
      "spark.sql.catalog.no_view_cat" -> classOf[BasicInMemoryTableCatalog].getName) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE VIEW no_view_cat.ns.v AS SELECT 1 AS id")
        },
        condition = "MISSING_CATALOG_ABILITY.VIEWS",
        parameters = Map("plugin" -> "no_view_cat"))
    }
  }
}
