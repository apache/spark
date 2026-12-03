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

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.analysis.SchemaUnsupported
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, TableCatalog, View}
import org.apache.spark.sql.execution.command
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
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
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

  test("SPARK-62436: streaming read of a V2 view created with view schema binding disabled") {
    val name = "v2_stream_no_schema_binding"
    val view = s"$catalog.$namespace.$name"
    withSQLConf(SQLConf.VIEW_SCHEMA_BINDING_ENABLED.key -> "false") {
      sql(s"CREATE VIEW $view AS SELECT 1 AS c")
    }
    assert(viewCatalog.getStoredView(Array(namespace), name).schemaMode() ===
      SchemaUnsupported.toString)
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
