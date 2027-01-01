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

import org.apache.spark.sql.{Row, SqlObjectViewSuiteBase}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.util.ObjectTypeEncoding
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, MetadataBuilder, StructType}

/** Tests for permanent views with OBJECT columns in the Hive metastore. */
class HiveSqlObjectViewSuite extends SqlObjectViewSuiteBase with TestHiveSingleton {

  private def catalog: HiveExternalCatalog =
    spark.sharedState.externalCatalog.unwrapped.asInstanceOf[HiveExternalCatalog]

  test("SPARK-63484: a view with a copied OBJECT marker over a Hive SerDe table") {
    // A Spark version without the OBJECT type copies the marker of a table column to a Hive SerDe
    // table with CREATE TABLE AS SELECT, and from there to a view. The view then has an OBJECT, but
    // the table cannot have one.
    val key = HiveExternalCatalog.DATASOURCE_SCHEMA
    def addMarker(name: String): Unit = {
      val table = catalog.getRawTable("default", name)
      val json = CatalogTable.readLargeTableProp(table.properties, key).get
      val marked = StructType(DataType.fromJson(json).asInstanceOf[StructType].map { f =>
        f.copy(metadata = new MetadataBuilder().withMetadata(f.metadata)
          .putStringArray(ObjectTypeEncoding.OBJECTS_METADATA_KEY, Array("")).build())
      })
      catalog.client.alterTable(table.copy(
        properties = table.properties.filterNot(_._1.startsWith(key)) + (key -> marked.json)))
    }
    Seq("true", "false").foreach { enabled =>
      withTable("t") {
        withView("v") {
          sql("CREATE TABLE t (Obj STRUCT<A: INT, b: STRING>) STORED AS PARQUET")
          sql("INSERT INTO t VALUES (named_struct('A', 1, 'b', 'x'))")
          sql("CREATE VIEW v AS SELECT * FROM t")
          addMarker("t")
          addMarker("v")
          spark.sessionState.catalog.invalidateAllCachedTables()
          withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> enabled) {
            checkAnswer(sql("SELECT * FROM v"), Row(Row(1, "x")))
            checkAnswer(sql("SELECT Obj.A FROM v"), Row(1))
          }
        }
      }
    }
  }
}
