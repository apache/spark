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
import org.apache.spark.sql.execution.command.DDLCommandTestUtils.V1_COMMAND_VERSION
import org.apache.spark.sql.internal.SQLConf

/**
 * Unified tests for `SHOW CREATE TABLE` against a view, on V1 (session) and V2 view catalogs.
 */
trait ShowCreateViewSuiteBase extends QueryTest with DDLCommandTestUtils {
  override val command: String = "SHOW CREATE TABLE on view"

  protected def namespace: String = "default"

  test("emits CREATE VIEW prefix") {
    val view = s"$catalog.$namespace.v_show_create_basic"
    sql(s"CREATE VIEW $view AS SELECT 1 AS x")
    val ddl = sql(s"SHOW CREATE TABLE $view").collect().head.getString(0)
    assert(ddl.startsWith("CREATE VIEW "), s"unexpected DDL: $ddl")
    assert(ddl.contains("AS SELECT 1 AS x"), s"unexpected DDL: $ddl")
  }

  test("includes user-set TBLPROPERTIES") {
    val view = s"$catalog.$namespace.v_show_create_props"
    sql(s"CREATE VIEW $view AS SELECT 1 AS x")
    sql(s"ALTER VIEW $view SET TBLPROPERTIES ('k' = 'v')")
    val ddl = sql(s"SHOW CREATE TABLE $view").collect().head.getString(0)
    assert(ddl.contains("'k' = 'v'"), s"property missing in DDL: $ddl")
  }

  test("renders the column list") {
    val view = s"$catalog.$namespace.v_show_create_cols"
    sql(s"CREATE VIEW $view (col_alpha, col_beta) AS SELECT 1, 2")
    val ddl = sql(s"SHOW CREATE TABLE $view").collect().head.getString(0)
    // Use distinctive column names so `contains` checks aren't satisfied by tokens that
    // appear elsewhere in the rendered DDL (e.g. inside `CREATE VIEW`, `AS SELECT`, etc.).
    assert(ddl.contains("col_alpha"), s"col_alpha missing in DDL: $ddl")
    assert(ddl.contains("col_beta"), s"col_beta missing in DDL: $ddl")
  }

  private def isV1: Boolean = commandVersion == V1_COMMAND_VERSION

  private def showCreate(view: String): String =
    sql(s"SHOW CREATE TABLE $view").collect().head.getString(0)

  private def hasColumnList(ddl: String): Boolean =
    ddl.substring(0, ddl.indexOf("AS SELECT")).contains("col_amount")

  test("omits the column list of a WITH SCHEMA EVOLUTION view so the DDL recreates it") {
    withSQLConf(SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true") {
      val viewName = "v_show_create_evo"
      val view = s"$catalog.$namespace.$viewName"
      val copy = s"${view}_copy"
      def renameToCopy(ddl: String): String = ddl.replaceFirst(viewName, s"${viewName}_copy")
      withTable("show_create_evo_base") {
        withView(view, copy) {
          val body = if (isV1) {
            sql("CREATE TABLE show_create_evo_base (col_id INT, col_amount INT) USING parquet")
            sql("INSERT INTO show_create_evo_base VALUES (1, 10)")
            "SELECT * FROM show_create_evo_base"
          } else {
            "SELECT 1 AS col_id, 10 AS col_amount"
          }
          sql(s"CREATE VIEW $view WITH SCHEMA EVOLUTION AS $body")
          val ddl = showCreate(view)
          assert(!hasColumnList(ddl), s"unexpected column list in DDL: $ddl")
          assert(ddl.contains("WITH SCHEMA EVOLUTION"), s"unexpected DDL: $ddl")
          sql(renameToCopy(ddl))
          assert(showCreate(copy) == renameToCopy(ddl))
          if (isV1) {
            assert(!hasColumnList(showCreate(s"$view AS SERDE")))
            sql("ALTER TABLE show_create_evo_base ADD COLUMNS (region STRING)")
            sql("INSERT INTO show_create_evo_base VALUES (2, 20, 'emea')")
            val expected = Seq(Row(1, 10, null), Row(2, 20, "emea"))
            checkAnswer(sql(s"SELECT * FROM $view"), expected)
            checkAnswer(sql(s"SELECT * FROM $copy"), expected)
          }
          withSQLConf(SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "false") {
            assert(hasColumnList(showCreate(view)), showCreate(view))
          }
        }
      }
    }
  }

  test("keeps the column list of a WITH SCHEMA TYPE EVOLUTION view") {
    withSQLConf(SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "true") {
      val typeEvolution = s"$catalog.$namespace.v_show_create_type_evo"
      // A column list turns WITH SCHEMA EVOLUTION into TYPE EVOLUTION.
      val withColumnList = s"$catalog.$namespace.v_show_create_evo_cols"
      withView(typeEvolution, withColumnList) {
        sql(s"CREATE VIEW $typeEvolution WITH SCHEMA TYPE EVOLUTION AS " +
          "SELECT 1 AS col_id, 10 AS col_amount")
        sql(s"CREATE VIEW $withColumnList (col_id, col_amount) WITH SCHEMA EVOLUTION AS " +
          "SELECT 1, 10")
        Seq(typeEvolution, withColumnList).foreach { view =>
          val ddl = showCreate(view)
          assert(hasColumnList(ddl), s"column list missing in DDL: $ddl")
          assert(ddl.contains("WITH SCHEMA TYPE EVOLUTION"), s"unexpected DDL: $ddl")
        }
      }
    }
  }
}
