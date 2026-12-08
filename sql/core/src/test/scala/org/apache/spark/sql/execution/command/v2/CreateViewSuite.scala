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

import org.apache.spark.sql.AnalysisException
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

  test("SPARK-62512: V2 CREATE VIEW keeps the CHAR/VARCHAR type of a column with a comment") {
    val name = "v2_create_char_comment"
    val view = s"$catalog.$namespace.$name"
    val src = "spark_catalog.default.src_char_comment"
    val viewDdl = s"VIEW $view (k COMMENT 'char column', w COMMENT 'varchar column') " +
      s"AS SELECT c, v FROM $src"
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.CHAR_AS_VARCHAR.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      withTable(src) {
        sql(s"CREATE TABLE $src (c CHAR(5), v VARCHAR(3)) USING parquet")
        sql(s"CREATE $viewDdl")
        val cols = viewCatalog.getStoredView(Array(namespace), name).columns()
        assert(cols.map(_.name()).toSeq === Seq("k", "w"))
        assert(cols(0).dataType() === CharType(5))
        assert(cols(0).comment() === "char column")
        assert(cols(1).dataType() === VarcharType(3))
        assert(cols(1).comment() === "varchar column")

        // The kept CHAR type follows CHAR_AS_VARCHAR, as it does for a column without a comment.
        withSQLConf(SQLConf.CHAR_AS_VARCHAR.key -> "true") {
          sql(s"CREATE OR REPLACE $viewDdl")
          val replaced = viewCatalog.getStoredView(Array(namespace), name).columns()
          assert(replaced(0).dataType() === VarcharType(5))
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
}
