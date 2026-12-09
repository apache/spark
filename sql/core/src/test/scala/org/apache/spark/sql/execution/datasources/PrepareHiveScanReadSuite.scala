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

package org.apache.spark.sql.execution.datasources

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType, HiveTableRelation}
import org.apache.spark.sql.catalyst.expressions.{Alias, EqualTo, Literal, ScalarSubquery}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, Project}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, StructType, VarcharType}

class PrepareHiveScanReadSuite extends PlanTest {
  private val schema = CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(
    new StructType().add("v", VarcharType(3)).add("p", IntegerType))
  private val table = CatalogTable(TableIdentifier("t", Some("default")), CatalogTableType.MANAGED,
    CatalogStorageFormat.empty, schema, partitionColumnNames = Seq("p"))
  private val cols = toAttributes(schema)
  private val scan = HiveTableRelation(table, cols.take(1), cols.drop(1),
    charVarcharReadMode = Some(CharVarcharReadMode.Check))
  private val direct = Project(Seq(cols.head), Filter(EqualTo(cols.last, Literal(1)), scan))
  private val prepare = new PrepareHiveScanRead(() => true)

  test("keep a direct Hive read with a raw partition filter only without custom planning") {
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "") {
      val extensions = new SparkSessionExtensions
      val rule = new PrepareHiveScanRead(() => !extensions.hasOptimizerOrPlannerExtensions)
      assert(rule(direct) eq direct)
      extensions.injectPreOperatorOptimizationRule(_ => prepare)
      assert(!rule(direct).exists {
        case r: HiveTableRelation => r.charVarcharReadMode.isDefined
        case _ => false
      })
    }
  }

  test("lower the whole subquery even when its own input is a direct read") {
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> "") {
      val plan = Project(Seq(Alias(ScalarSubquery(direct), "q")()), LocalRelation())
      val prepared = prepare(plan)
      val Seq((project, raw)) = prepared.collectWithSubqueries {
        case p @ Project(_, r: HiveTableRelation) => p -> r
      }
      assert(raw.charVarcharReadMode.isEmpty)
      assert(project.output == scan.output)
      assert(raw.dataCols.head.exprId != scan.dataCols.head.exprId)
      assert(raw.partitionCols.head.exprId == scan.partitionCols.head.exprId)
      assert(prepare(prepared) eq prepared)
    }
  }
}
