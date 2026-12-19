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

package org.apache.spark.sql.hive

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf

/**
 * Regression tests for ResolveSetCatalogCommand in HiveSessionStateBuilder.
 *
 * The rule turns an unresolved catalog name into a string literal. It is registered on
 * BaseSessionStateBuilder but was missing from the Hive analyzer, so a plain identifier,
 * a backquoted identifier, and IDENTIFIER() failed with UNRESOLVED_COLUMN while a string
 * literal succeeded.
 *
 * Pins the fixed-point analyzer. The single-pass resolver does not implement SET CATALOG
 * and would otherwise fall back, hiding which rule list is under test.
 */
class SetCatalogHiveSuite extends QueryTest with TestHiveSingleton {

  private val catalogName = "my_cat"
  private val catalogConfKey = s"spark.sql.catalog.$catalogName"

  private def assertCurrentCatalog(expectedName: String): Unit = {
    assert(spark.sessionState.catalogManager.currentCatalog.name() == expectedName)
  }

  private def withMyCatalog(body: => Unit): Unit = {
    withSQLConf(
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      spark.conf.set(catalogConfKey, classOf[InMemoryCatalog].getName)
      try {
        body
      } finally {
        sql(s"SET CATALOG '$SESSION_CATALOG_NAME'")
        spark.sessionState.catalogManager.reset()
        spark.sessionState.conf.unsetConf(catalogConfKey)
      }
    }
  }

  test("SPARK-63007: SET CATALOG string literal works in a Hive session") {
    withMyCatalog {
      sql(s"SET CATALOG '$catalogName'")
      assertCurrentCatalog(catalogName)
    }
  }

  test("SPARK-63007: SET CATALOG unquoted identifier works in a Hive session") {
    withMyCatalog {
      sql(s"SET CATALOG $catalogName")
      assertCurrentCatalog(catalogName)
    }
  }

  test("SPARK-63007: SET CATALOG backquoted identifier works in a Hive session") {
    withMyCatalog {
      sql(s"SET CATALOG `$catalogName`")
      assertCurrentCatalog(catalogName)
    }
  }

  test("SPARK-63007: SET CATALOG IDENTIFIER() works in a Hive session") {
    withMyCatalog {
      sql(s"SET CATALOG IDENTIFIER('$catalogName')")
      assertCurrentCatalog(catalogName)
    }
  }
}
