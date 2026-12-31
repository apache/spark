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

import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogFunction, CatalogTestUtils, ExternalCatalog, SessionCatalogSuite}
import org.apache.spark.sql.hive.test.TestHiveSingleton

class HiveExternalSessionCatalogSuite extends SessionCatalogSuite with TestHiveSingleton {

  protected override val isHiveExternalCatalog = true

  private val externalCatalog = {
    val catalog = spark.sharedState.externalCatalog
    catalog.unwrapped.asInstanceOf[HiveExternalCatalog].client.reset()
    catalog
  }

  protected val utils = new CatalogTestUtils {
    override val tableInputFormat: String = "org.apache.hadoop.mapred.SequenceFileInputFormat"
    override val tableOutputFormat: String =
      "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat"
    override val defaultProvider: String = "hive"
    override def newEmptyCatalog(): ExternalCatalog = externalCatalog
  }

  test("Hive function class listing is scoped by database and pattern") {
    val first = "routine_scope_first"
    val second = "routine_scope_second"
    externalCatalog.createDatabase(utils.newDb(first), ignoreIfExists = false)
    externalCatalog.createDatabase(utils.newDb(second), ignoreIfExists = false)
    try {
      externalCatalog.createFunction(first,
        CatalogFunction(FunctionIdentifier("match_one", Some(first)), "sqlProcedure.", Nil))
      externalCatalog.createFunction(first,
        CatalogFunction(FunctionIdentifier("other", Some(first)), "example.Function", Nil))
      externalCatalog.createFunction(second,
        CatalogFunction(FunctionIdentifier("match_one", Some(second)), "example.Other", Nil))
      assert(externalCatalog.listFunctionsWithClass(first, "match*") ==
        Seq("match_one" -> "sqlProcedure."))
      assert(externalCatalog.listFunctionsWithClass(second, "match*") ==
        Seq("match_one" -> "example.Other"))
      assert(externalCatalog.listFunctionsWithClass(first, "absent*").isEmpty)
    } finally {
      Seq(first -> Seq("match_one", "other"), second -> Seq("match_one")).foreach {
        case (db, names) =>
          names.foreach { name =>
            if (externalCatalog.functionExists(db, name)) externalCatalog.dropFunction(db, name)
          }
          externalCatalog.dropDatabase(db, ignoreIfNotExists = true, cascade = true)
      }
    }
  }
}
