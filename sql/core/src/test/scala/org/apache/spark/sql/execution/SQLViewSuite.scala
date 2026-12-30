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

package org.apache.spark.sql.execution

import org.apache.spark.{SparkArithmeticException, SparkException}
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Divide}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.internal.SQLConf._
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, CharType, LongType, StringType}

class SimpleSQLViewSuite extends SQLViewSuite with SharedSparkSession

/**
 * A suite for testing view related functionality.
 */
abstract class SQLViewSuite extends QueryTest {
  import testImplicits._

  protected override def beforeAll(): Unit = {
    super.beforeAll()
    // Create a simple table with two columns: id and id1
    spark.range(1, 10).selectExpr("id", "id id1").write.format("json").saveAsTable("jt")
  }

  protected override def afterAll(): Unit = {
    try {
      spark.sql(s"DROP TABLE IF EXISTS jt")
    } finally {
      super.afterAll()
    }
  }

  test("create a permanent view on a permanent view") {
    withView("jtv1", "jtv2") {
      sql("CREATE VIEW jtv1 AS SELECT * FROM jt WHERE id > 3")
      sql("CREATE VIEW jtv2 AS SELECT * FROM jtv1 WHERE id < 6")
      checkAnswer(sql("select count(*) FROM jtv2"), Row(2))
    }
  }

  test("create a temp view on a permanent view") {
    withView("jtv1") {
      withTempView("temp_jtv1") {
        sql("CREATE VIEW jtv1 AS SELECT * FROM jt WHERE id > 3")
        sql("CREATE TEMPORARY VIEW temp_jtv1 AS SELECT * FROM jtv1 WHERE id < 6")
        checkAnswer(sql("select count(*) FROM temp_jtv1"), Row(2))
      }
    }
  }

  test("create a temp view on a temp view") {
    withTempView("temp_jtv1", "temp_jtv2") {
      sql("CREATE TEMPORARY VIEW temp_jtv1 AS SELECT * FROM jt WHERE id > 3")
      sql("CREATE TEMPORARY VIEW temp_jtv2 AS SELECT * FROM temp_jtv1 WHERE id < 6")
      checkAnswer(sql("select count(*) FROM temp_jtv2"), Row(2))
    }
  }

  test("create a permanent view on a temp view") {
    withView("jtv1") {
      withTempView("temp_jtv1") {
        withGlobalTempView("global_temp_jtv1") {
          sql("CREATE TEMPORARY VIEW temp_jtv1 AS SELECT * FROM jt WHERE id > 3")
          checkError(
            exception = intercept[AnalysisException] {
              sql("CREATE VIEW jtv1 AS SELECT * FROM temp_jtv1 WHERE id < 6")
            },
            condition = "INVALID_TEMP_OBJ_REFERENCE",
            parameters = Map(
              "obj" -> "VIEW",
              "objName" -> s"`$SESSION_CATALOG_NAME`.`default`.`jtv1`",
              "tempObj" -> "VIEW",
              "tempObjName" -> "`temp_jtv1`"))
          val globalTempDB = spark.sharedState.globalTempDB
          sql("CREATE GLOBAL TEMP VIEW global_temp_jtv1 AS SELECT * FROM jt WHERE id > 0")
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"CREATE VIEW jtv1 AS SELECT * FROM $globalTempDB.global_temp_jtv1 WHERE id < 6")
            },
            condition = "INVALID_TEMP_OBJ_REFERENCE",
            parameters = Map(
              "obj" -> "VIEW",
              "objName" -> s"`$SESSION_CATALOG_NAME`.`default`.`jtv1`",
              "tempObj" -> "VIEW",
              "tempObjName" -> "`global_temp`.`global_temp_jtv1`"))
        }
      }
    }
  }

  test("error handling: existing a table with the duplicate name when creating/altering a view") {
    withTable("tab1") {
      sql("CREATE TABLE tab1 (id int) USING parquet")
      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE OR REPLACE VIEW tab1 AS SELECT * FROM jt")
        },
        condition = "EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE",
        parameters = Map(
          "tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`tab1`",
          "operation" -> "CREATE OR REPLACE VIEW")
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE VIEW tab1 AS SELECT * FROM jt")
        },
        condition = "TABLE_OR_VIEW_ALREADY_EXISTS",
        parameters = Map(
          "relationName" -> s"`$SESSION_CATALOG_NAME`.`default`.`tab1`")
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER VIEW tab1 AS SELECT * FROM jt")
        },
        condition = "EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE",
        parameters = Map(
          "tableName" -> s"`$SESSION_CATALOG_NAME`.`default`.`tab1`",
          "operation" -> "ALTER VIEW ... AS"
        ),
        context = ExpectedContext(
          fragment = "tab1",
          start = 11,
          stop = 14)
      )
    }
  }

  test("existing a table with the duplicate name when CREATE VIEW IF NOT EXISTS") {
    withTable("tab1") {
      sql("CREATE TABLE tab1 (id int) USING parquet")
      sql("CREATE VIEW IF NOT EXISTS tab1 AS SELECT * FROM jt")
      checkAnswer(sql("select count(*) FROM tab1"), Row(0))
    }
  }

  test("Issue exceptions for ALTER VIEW on the temporary view") {
    val viewName = "testView"
    withTempView(viewName) {
      spark.range(10).createTempView(viewName)
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER VIEW $viewName SET TBLPROPERTIES ('p' = 'an')")
        },
        condition = "EXPECT_PERMANENT_VIEW_NOT_TEMP",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER VIEW ... SET TBLPROPERTIES"
        ),
        context = ExpectedContext(
          fragment = "testView",
          start = 11,
          stop = 18
        )
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER VIEW $viewName UNSET TBLPROPERTIES ('p')")
        },
        condition = "EXPECT_PERMANENT_VIEW_NOT_TEMP",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER VIEW ... UNSET TBLPROPERTIES"
        ),
        context = ExpectedContext(
          fragment = "testView",
          start = 11,
          stop = 18
        )
      )
    }
  }

  test("Issue exceptions for ALTER TABLE on the temporary view") {
    val viewName = "testView"
    withTempView(viewName) {
      spark.range(10).createTempView(viewName)
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName SET SERDE 'whatever'")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]"
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName PARTITION (a=1, b=2) SET SERDE 'whatever'")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]"
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName SET SERDEPROPERTIES ('p' = 'an')")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]"
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName PARTITION (a='4') RENAME TO PARTITION (a='5')")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... RENAME TO PARTITION"
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName RECOVER PARTITIONS")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... RECOVER PARTITIONS"
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName SET LOCATION '/path/to/your/lovely/heart'")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... SET LOCATION ..."
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName PARTITION (a='4') SET LOCATION '/path/to/home'")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... SET LOCATION ..."
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName ADD IF NOT EXISTS PARTITION (a='4', b='8')")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... ADD PARTITION ..."
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName DROP PARTITION (a='4', b='8')")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... DROP PARTITION ..."
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName SET TBLPROPERTIES ('p' = 'an')")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... SET TBLPROPERTIES"
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ALTER TABLE $viewName UNSET TBLPROPERTIES ('p')")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ALTER TABLE ... UNSET TBLPROPERTIES"
        ),
        context = ExpectedContext(fragment = viewName, start = 12, stop = 19)
      )
    }
  }

  test("Issue exceptions for other table DDL on the temporary view") {
    val viewName = "testView"
    withTempView(viewName) {
      spark.range(10).createTempView(viewName)

      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $viewName SELECT 1")
        },
        condition = "UNSUPPORTED_INSERT.RDD_BASED",
        parameters = Map.empty
      )

      val dataFilePath =
        Thread.currentThread().getContextClassLoader.getResource("data/files/employee.dat")
      val sqlText = s"""LOAD DATA LOCAL INPATH "$dataFilePath" INTO TABLE $viewName"""
      checkError(
        exception = intercept[AnalysisException] {
          sql(sqlText)
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "LOAD DATA"
        ),
        context = ExpectedContext(
          fragment = viewName,
          start = sqlText.length - 8,
          stop = sqlText.length - 1
        )
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SHOW CREATE TABLE $viewName")
        },
        condition = "EXPECT_PERMANENT_VIEW_NOT_TEMP",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "SHOW CREATE TABLE"
        ),
        context = ExpectedContext(
          fragment = viewName,
          start = 18,
          stop = 25
        )
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ANALYZE TABLE $viewName COMPUTE STATISTICS")
        },
        condition = "EXPECT_PERMANENT_VIEW_NOT_TEMP",
        parameters = Map(
          "viewName" -> s"`$viewName`",
          "operation" -> "ANALYZE TABLE"
        ),
        context = ExpectedContext(
          fragment = viewName,
          start = 14,
          stop = 21
        )
      )
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"ANALYZE TABLE $viewName COMPUTE STATISTICS FOR COLUMNS id")
        },
        condition = "UNSUPPORTED_FEATURE.ANALYZE_UNCACHED_TEMP_VIEW",
        parameters = Map("viewName" -> s"`$viewName`")
      )
    }
  }

  private def assertAnalysisErrorCondition(
      query: String,
      condition: String,
      parameters: Map[String, String],
      context: ExpectedContext): Unit = {
    val e = intercept[AnalysisException](sql(query))
    checkError(e, condition = condition, parameters = parameters, context = context)
  }

  test("error handling: insert/load table commands against a view") {
    val viewName = "testView"
    withView(viewName) {
      sql(s"CREATE VIEW $viewName AS SELECT id FROM jt")
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"INSERT INTO TABLE $viewName SELECT 1")
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`testview`",
          "operation" -> "INSERT"
        ),
        context = ExpectedContext(fragment = viewName, start = 18, stop = 25)
      )

      val dataFilePath =
        Thread.currentThread().getContextClassLoader.getResource("data/files/employee.dat")
      val sqlText = s"""LOAD DATA LOCAL INPATH "$dataFilePath" INTO TABLE $viewName"""
      checkError(
        exception = intercept[AnalysisException] {
          sql(sqlText)
        },
        condition = "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        parameters = Map(
          "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`testview`",
          "operation" -> "LOAD DATA"),
        context = ExpectedContext(
          fragment = viewName,
          start = sqlText.length - 8,
          stop = sqlText.length - 1
        )
      )
    }
  }

  test("error handling: fail if the view sql itself is invalid") {
    // A database that does not exist
    assertRelationNotFound(
      "CREATE OR REPLACE VIEW myabcdview AS SELECT * FROM db_not_exist234.jt",
      "`db_not_exist234`.`jt`",
      ExpectedContext("db_not_exist234.jt", 51, 50 + "db_not_exist234.jt".length))

    // A table that does not exist
    assertRelationNotFound(
      "CREATE OR REPLACE VIEW myabcdview AS SELECT * FROM table_not_exist345",
      "`table_not_exist345`",
      ExpectedContext("table_not_exist345", 51, 50 + "table_not_exist345".length))

    // A column that does not exist
    intercept[AnalysisException] {
      sql("CREATE OR REPLACE VIEW myabcdview AS SELECT random1234 FROM jt").collect()
    }
  }

  private def assertRelationNotFound(query: String, relation: String, context: ExpectedContext):
  Unit = {
    val e = intercept[AnalysisException] {
      sql(query)
    }
    checkErrorTableNotFound(e, relation, context)
  }


  test("error handling: fail if the temp view name contains the database prefix") {
    // Fully qualified table name like "database.table" is not allowed for temporary view
    val sqlText = "CREATE OR REPLACE TEMPORARY VIEW default.myabcdview AS SELECT * FROM jt"
    checkError(
      exception = intercept[ParseException] {
        sql(sqlText)
      },
      condition = "INVALID_TEMP_OBJ_QUALIFIER",
      sqlState = "42602",
      parameters = Map(
        "objectType" -> "VIEW",
        "objectName" -> "`myabcdview`",
        "qualifier" -> "`default`"),
      context = ExpectedContext(
        fragment = sqlText,
        start = 0,
        stop = sqlText.length - 1))
  }

  test("error handling: disallow IF NOT EXISTS for CREATE TEMPORARY VIEW") {
    withTempView("myabcdview") {
      val sqlText = "CREATE TEMPORARY VIEW IF NOT EXISTS myabcdview AS SELECT * FROM jt"
      checkError(
        exception = intercept[ParseException] {
          sql(sqlText)
        },
        condition = "INVALID_SQL_SYNTAX.CREATE_TEMP_VIEW_WITH_IF_NOT_EXISTS",
        sqlState = "42000",
        parameters = Map.empty,
        context = ExpectedContext(fragment = sqlText, start = 0, stop = sqlText.length - 1))
    }
  }

  test("error handling: fail if the temp view sql itself is invalid") {
    // A database that does not exist
    assertAnalysisErrorCondition(
      "CREATE OR REPLACE TEMPORARY VIEW myabcdview AS SELECT * FROM db_not_exist234.jt",
      "TABLE_OR_VIEW_NOT_FOUND",
      Map("relationName" -> "`db_not_exist234`.`jt`"),
      ExpectedContext("db_not_exist234.jt", 61, 60 + "db_not_exist234.jt".length))

    // A table that does not exist
    assertRelationNotFound(
      "CREATE OR REPLACE TEMPORARY VIEW myabcdview AS SELECT * FROM table_not_exist1345",
      "`table_not_exist1345`",
      ExpectedContext("table_not_exist1345", 61, 60 + "table_not_exist1345".length))

    // A column that does not exist, for temporary view
    intercept[AnalysisException] {
      sql("CREATE OR REPLACE TEMPORARY VIEW myabcdview AS SELECT random1234 FROM jt")
    }
  }

  test("SPARK-32374: disallow setting properties for CREATE TEMPORARY VIEW") {
    withTempView("myabcdview") {
      val sqlText = "CREATE TEMPORARY VIEW myabcdview TBLPROPERTIES ('a' = 'b') AS SELECT * FROM jt"
      checkError(
        exception = intercept[ParseException] {
          sql(sqlText)
        },
        condition = "_LEGACY_ERROR_TEMP_0035",
        parameters = Map("message" -> "TBLPROPERTIES can't coexist with CREATE TEMPORARY VIEW"),
        context = ExpectedContext(sqlText, 0, 77))
    }
  }

  test("correctly parse CREATE VIEW statement") {
    withView("testView") {
      sql(
        """CREATE VIEW IF NOT EXISTS
          |default.testView (c1 COMMENT 'blabla', c2 COMMENT 'blabla')
          |TBLPROPERTIES ('a' = 'b')
          |AS SELECT * FROM jt
          |""".stripMargin)
      checkAnswer(sql("SELECT c1, c2 FROM testView ORDER BY c1"), (1 to 9).map(i => Row(i, i)))
    }
  }

  test("correctly parse a nested view") {
    withTempDatabase { db =>
      withView("view1", "view2", s"$db.view3") {
        sql("CREATE VIEW view1(x, y) AS SELECT * FROM jt")

        // Create a nested view in the same database.
        sql("CREATE VIEW view2(id, id1) AS SELECT * FROM view1")
        checkAnswer(sql("SELECT * FROM view2 ORDER BY id"), (1 to 9).map(i => Row(i, i)))

        // Create a nested view in a different database.
        activateDatabase(db) {
          sql(s"CREATE VIEW $db.view3(id, id1) AS SELECT * FROM default.view1")
          checkAnswer(sql("SELECT * FROM view3 ORDER BY id"), (1 to 9).map(i => Row(i, i)))
        }
      }
    }
  }

  test("correctly parse CREATE TEMPORARY VIEW statement") {
    withTempView("testView") {
      sql(
        """CREATE TEMPORARY VIEW
          |testView (c1 COMMENT 'blabla', c2 COMMENT 'blabla')
          |AS SELECT * FROM jt
          |""".stripMargin)
      checkAnswer(sql("SELECT c1, c2 FROM testView ORDER BY c1"), (1 to 9).map(i => Row(i, i)))
    }
  }

  test("should NOT allow CREATE TEMPORARY VIEW when TEMPORARY VIEW with same name exists") {
    withTempView("testView") {
      sql("CREATE TEMPORARY VIEW testView AS SELECT id FROM jt")

      val e = intercept[AnalysisException] {
        sql("CREATE TEMPORARY VIEW testView AS SELECT id FROM jt")
      }

      checkError(e,
        "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS",
        parameters = Map("relationName" -> "`testView`"))
    }
  }

  test("should allow CREATE TEMPORARY VIEW when a permanent VIEW with same name exists") {
    withView("testView", "default.testView") {
      withTempView("testView") {
        sql("CREATE VIEW testView AS SELECT id FROM jt")
        sql("CREATE TEMPORARY VIEW testView AS SELECT id FROM jt")
      }
    }
  }

  test("should allow CREATE permanent VIEW when a TEMPORARY VIEW with same name exists") {
    withView("testView", "default.testView") {
      withTempView("testView") {
        sql("CREATE TEMPORARY VIEW testView AS SELECT id FROM jt")
        sql("CREATE VIEW testView AS SELECT id FROM jt")
      }
    }
  }

  test("correctly handle CREATE VIEW IF NOT EXISTS") {
    withTable("jt2") {
      withView("testView") {
        sql("CREATE VIEW testView AS SELECT id FROM jt")

        val df = (1 until 10).map(i => i -> i).toDF("i", "j")
        df.write.format("json").saveAsTable("jt2")
        sql("CREATE VIEW IF NOT EXISTS testView AS SELECT * FROM jt2")

        // make sure our view doesn't change.
        checkAnswer(sql("SELECT * FROM testView ORDER BY id"), (1 to 9).map(i => Row(i)))
      }
    }
  }

  test(s"correctly handle CREATE OR REPLACE TEMPORARY VIEW") {
    withTable("jt2") {
      withView("testView") {
        sql("CREATE OR REPLACE TEMPORARY VIEW testView AS SELECT id FROM jt")
        checkAnswer(sql("SELECT * FROM testView ORDER BY id"), (1 to 9).map(i => Row(i)))

        sql("CREATE OR REPLACE TEMPORARY VIEW testView AS SELECT id AS i, id AS j FROM jt")
        // make sure the view has been changed.
        checkAnswer(sql("SELECT * FROM testView ORDER BY i"), (1 to 9).map(i => Row(i, i)))
      }
    }
  }

  test("correctly handle CREATE OR REPLACE VIEW") {
    withTable("jt2") {
      sql("CREATE OR REPLACE VIEW testView AS SELECT id FROM jt")
      checkAnswer(sql("SELECT * FROM testView ORDER BY id"), (1 to 9).map(i => Row(i)))

      val df = (1 until 10).map(i => i -> i).toDF("i", "j")
      df.write.format("json").saveAsTable("jt2")
      sql("CREATE OR REPLACE VIEW testView AS SELECT * FROM jt2")
      // make sure the view has been changed.
      checkAnswer(sql("SELECT * FROM testView ORDER BY i"), (1 to 9).map(i => Row(i, i)))

      sql("DROP VIEW testView")

      val sqlText = "CREATE OR REPLACE VIEW IF NOT EXISTS testView AS SELECT id FROM jt"
      checkError(
        exception = intercept[ParseException] {
          sql(sqlText)
        },
        condition = "CREATE_VIEW_WITH_IF_NOT_EXISTS_AND_REPLACE",
        sqlState = "42601",
        parameters = Map("viewName" -> "testView"),
        context = ExpectedContext(
          fragment = sqlText,
          start = 0,
          stop = sqlText.length - 1))
    }
  }

  test("correctly handle ALTER VIEW") {
    withTable("jt2") {
      withView("testView") {
        sql("CREATE VIEW testView AS SELECT id FROM jt")

        val df = (1 until 10).map(i => i -> i).toDF("i", "j")
        df.write.format("json").saveAsTable("jt2")
        sql("ALTER VIEW testView AS SELECT * FROM jt2")
        // make sure the view has been changed.
        checkAnswer(sql("SELECT * FROM testView ORDER BY i"), (1 to 9).map(i => Row(i, i)))
      }
    }
  }

  test("correctly handle ALTER VIEW on a referenced view") {
    withView("view1", "view2") {
      sql("CREATE VIEW view1(x, y) AS SELECT * FROM jt")

      // Create a nested view.
      sql("CREATE VIEW view2(id, id1) AS SELECT * FROM view1")
      checkAnswer(sql("SELECT * FROM view2 ORDER BY id"), (1 to 9).map(i => Row(i, i)))

      // Alter the referenced view.
      sql("ALTER VIEW view1 AS SELECT id AS x, id1 + 1 As y FROM jt")
      checkAnswer(sql("SELECT * FROM view2 ORDER BY id"), (1 to 9).map(i => Row(i, i + 1)))
    }
  }

  test("should not allow ALTER VIEW AS when the view does not exist") {
    assertRelationNotFound(
      "ALTER VIEW testView AS SELECT 1, 2",
      "`testView`",
      ExpectedContext("testView", 11, 10 + "testView".length))

    assertRelationNotFound(
      "ALTER VIEW default.testView AS SELECT 1, 2",
      "`default`.`testView`",
      ExpectedContext("default.testView", 11, 10 + "default.testView".length))
  }

  test("ALTER VIEW AS should try to alter temp view first if view name has no database part") {
    withView("test_view") {
      withTempView("test_view") {
        sql("CREATE VIEW test_view AS SELECT 1 AS a, 2 AS b")
        sql("CREATE TEMP VIEW test_view AS SELECT 1 AS a, 2 AS b")

        sql("ALTER VIEW test_view AS SELECT 3 AS i, 4 AS j")

        // The temporary view should be updated.
        checkAnswer(spark.table("test_view"), Row(3, 4))

        // The permanent view should stay same.
        checkAnswer(spark.table("default.test_view"), Row(1, 2))
      }
    }
  }

  test("ALTER VIEW AS should alter permanent view if view name has database part") {
    withView("test_view") {
      withTempView("test_view") {
        sql("CREATE VIEW test_view AS SELECT 1 AS a, 2 AS b")
        sql("CREATE TEMP VIEW test_view AS SELECT 1 AS a, 2 AS b")

        sql("ALTER VIEW default.test_view AS SELECT 3 AS i, 4 AS j")

        // The temporary view should stay same.
        checkAnswer(spark.table("test_view"), Row(1, 2))

        // The permanent view should be updated.
        checkAnswer(spark.table("default.test_view"), Row(3, 4))
      }
    }
  }

  test("ALTER VIEW AS should keep the previous table properties, comment, create_time, etc.") {
    withView("test_view") {
      sql(
        """
          |CREATE VIEW test_view
          |COMMENT 'test'
          |TBLPROPERTIES ('key' = 'a')
          |AS SELECT 1 AS a, 2 AS b
        """.stripMargin)

      val catalog = spark.sessionState.catalog
      val viewMeta = catalog.getTableMetadata(TableIdentifier("test_view"))
      assert(viewMeta.comment == Some("test"))
      assert(viewMeta.properties("key") == "a")

      sql("ALTER VIEW test_view AS SELECT 3 AS i, 4 AS j")
      val updatedViewMeta = catalog.getTableMetadata(TableIdentifier("test_view"))
      assert(updatedViewMeta.comment == Some("test"))
      assert(updatedViewMeta.properties("key") == "a")
      assert(updatedViewMeta.createTime == viewMeta.createTime)
      // The view should be updated.
      checkAnswer(spark.table("test_view"), Row(3, 4))
    }
  }

  test("create view for json table") {
    // json table is not hive-compatible, make sure the new flag fix it.
    withView("testView") {
      sql("CREATE VIEW testView AS SELECT id FROM jt")
      checkAnswer(sql("SELECT * FROM testView ORDER BY id"), (1 to 9).map(i => Row(i)))
    }
  }

  test("create view for partitioned parquet table") {
    // partitioned parquet table is not hive-compatible, make sure the new flag fix it.
    withTable("parTable") {
      withView("testView") {
        val df = Seq(1 -> "a").toDF("i", "j")
        df.write.format("parquet").partitionBy("i").saveAsTable("parTable")
        sql("CREATE VIEW testView AS SELECT i, j FROM parTable")
        checkAnswer(sql("SELECT * FROM testView"), Row(1, "a"))
      }
    }
  }

  test("create view for joined tables") {
    // make sure the new flag can handle some complex cases like join and schema change.
    withTable("jt1", "jt2") {
      spark.range(1, 10).toDF("id1").write.format("json").saveAsTable("jt1")
      spark.range(1, 10).toDF("id2").write.format("json").saveAsTable("jt2")
      withView("testView") {
        sql("CREATE VIEW testView AS SELECT * FROM jt1 JOIN jt2 ON id1 == id2")
        checkAnswer(sql("SELECT * FROM testView ORDER BY id1"), (1 to 9).map(i => Row(i, i)))

        val df = (1 until 10).map(i => i -> i).toDF("id1", "newCol")
        df.write.format("json").mode(SaveMode.Overwrite).saveAsTable("jt1")
        checkAnswer(sql("SELECT * FROM testView ORDER BY id1"), (1 to 9).map(i => Row(i, i)))
      }
    }
  }

  test("CTE within view") {
    withView("cte_view") {
      sql("CREATE VIEW cte_view AS WITH w AS (SELECT 1 AS n) SELECT n FROM w")
      checkAnswer(sql("SELECT * FROM cte_view"), Row(1))
    }
  }

  test("Using view after switching current database") {
    withView("v") {
      sql("CREATE VIEW v AS SELECT * FROM jt")
      withTempDatabase { db =>
        activateDatabase(db) {
          // Should look up table `jt` in database `default`.
          checkAnswer(sql("SELECT * FROM default.v"), sql("SELECT * FROM default.jt"))

          // The new `jt` table shouldn't be scanned.
          sql("CREATE TABLE jt(key INT, value STRING) USING parquet")
          checkAnswer(sql("SELECT * FROM default.v"), sql("SELECT * FROM default.jt"))
        }
      }
    }
  }

  test("Using view after adding more columns") {
    withTable("add_col") {
      spark.range(10).write.saveAsTable("add_col")
      withView("v") {
        sql("CREATE VIEW v AS SELECT * FROM add_col")
        spark.range(10).select($"id", $"id" as Symbol("a"))
          .write.mode("overwrite").saveAsTable("add_col")
        checkAnswer(sql("SELECT * FROM v"), spark.range(10).toDF())
      }
    }
  }

  test("error handling: fail if the referenced table or view is invalid") {
    withView("view1", "view2", "view3") {
      // Fail if the referenced table is defined in a invalid database.
      withTempDatabase { db =>
        withTable(s"$db.table1") {
          activateDatabase(db) {
            sql("CREATE TABLE table1(a int, b string) USING parquet")
            sql("CREATE VIEW default.view1 AS SELECT * FROM table1")
          }
        }
      }
      assertRelationNotFound("SELECT * FROM view1", "`table1`",
        ExpectedContext("VIEW", "spark_catalog.default.view1", 14, 13 + "table1".length, "table1"))

      // Fail if the referenced table is invalid.
      withTable("table2") {
        sql("CREATE TABLE table2(a int, b string) USING parquet")
        sql("CREATE VIEW view2 AS SELECT * FROM table2")
      }
      assertRelationNotFound("SELECT * FROM view2", "`table2`",
        ExpectedContext("VIEW", "spark_catalog.default.view2", 14, 13 + "table2".length, "table2"))

      // Fail if the referenced view is invalid.
      withView("testView") {
        sql("CREATE VIEW testView AS SELECT * FROM jt")
        sql("CREATE VIEW view3 AS SELECT * FROM testView")
      }
      assertRelationNotFound("SELECT * FROM view3", "`testView`",
        ExpectedContext("VIEW", "spark_catalog.default.view3", 14,
          13 + "testView".length, "testView"))
    }
  }

  test("correctly resolve a view in a self join") {
    withView("testView") {
      sql("CREATE VIEW testView AS SELECT * FROM jt")
      checkAnswer(
        sql("SELECT * FROM testView t1 JOIN testView t2 ON t1.id = t2.id ORDER BY t1.id"),
        (1 to 9).map(i => Row(i, i, i, i)))
    }
  }

  test("correctly handle a view with custom column names") {
    withTable("tab1") {
      spark.range(1, 10).selectExpr("id", "id + 1 id1").write.saveAsTable("tab1")
      withView("testView", "testView2") {
        sql("CREATE VIEW testView(x, y) AS SELECT * FROM tab1")

        // Correctly resolve a view with custom column names.
        checkAnswer(sql("SELECT * FROM testView ORDER BY x"), (1 to 9).map(i => Row(i, i + 1)))

        // Throw an AnalysisException if the number of columns don't match up.
        checkError(
          exception = intercept[AnalysisException] {
            sql("CREATE VIEW testView2(x, y, z) AS SELECT * FROM tab1")
          },
          condition = "CREATE_VIEW_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`testView2`",
            "viewColumns" -> "`x`, `y`, `z`",
            "dataColumns" -> "`id`, `id1`")
        )

        // Correctly resolve a view when the referenced table schema changes.
        spark.range(1, 10).selectExpr("id", "id + id dummy", "id + 1 id1")
          .write.mode(SaveMode.Overwrite).saveAsTable("tab1")
        checkAnswer(sql("SELECT * FROM testView ORDER BY x"), (1 to 9).map(i => Row(i, i + 1)))

        // Throw an AnalysisException if the column name is not found.
        spark.range(1, 10).selectExpr("id", "id + 1 dummy")
          .write.mode(SaveMode.Overwrite).saveAsTable("tab1")
        checkError(
          exception = intercept[AnalysisException](sql("SELECT * FROM testView")),
          condition = "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
          parameters = Map(
            "viewName" -> s"`$SESSION_CATALOG_NAME`.`default`.`testview`",
            "actualCols" -> "[]",
            "colName" -> "id1",
            "suggestion" -> ("CREATE OR REPLACE VIEW " +
              s"$SESSION_CATALOG_NAME.default.testview (x, y) AS SELECT * FROM tab1"),
            "expectedNum" -> "1")
        )
      }
    }
  }

  test("resolve a view when the dataTypes of referenced table columns changed") {
    withTable("tab1") {
      withSQLConf("spark.sql.legacy.viewSchemaCompensation" -> "false") {
        spark.range(1, 10).selectExpr("id", "id + 1 id1").write.saveAsTable("tab1")
        withView("testView") {
          sql("CREATE VIEW testView AS SELECT * FROM tab1")

          // Allow casting from IntegerType to LongType
          val df = (1 until 10).map(i => (i, i + 1)).toDF("id", "id1")
          df.write.format("json").mode(SaveMode.Overwrite).saveAsTable("tab1")
          checkAnswer(sql("SELECT * FROM testView ORDER BY id1"), (1 to 9).map(i => Row(i, i + 1)))

          // Casting from DoubleType to LongType might truncate, throw an AnalysisException.
          val df2 = (1 until 10).map(i => (i.toDouble, i.toDouble)).toDF("id", "id1")
          df2.write.format("json").mode(SaveMode.Overwrite).saveAsTable("tab1")
          checkError(
            exception = intercept[AnalysisException](sql("SELECT * FROM testView")),
            condition = "CANNOT_UP_CAST_DATATYPE",
            parameters = Map(
              "expression" -> s"$SESSION_CATALOG_NAME.default.tab1.id",
              "sourceType" -> "\"DOUBLE\"",
              "targetType" -> "\"BIGINT\"",
              "details" -> ("The type path of the target object is:\n\n" +
                "You can either add an explicit cast to the input data or " +
                "choose a higher precision type of the field in the target object")
            )
          )

          // Can't cast from ArrayType to LongType, throw an AnalysisException.
          val df3 = (1 until 10).map(i => (i, Seq(i))).toDF("id", "id1")
          df3.write.format("json").mode(SaveMode.Overwrite).saveAsTable("tab1")
          checkError(
            exception = intercept[AnalysisException](sql("SELECT * FROM testView")),
            condition = "CANNOT_UP_CAST_DATATYPE",
            parameters = Map(
              "expression" -> s"$SESSION_CATALOG_NAME.default.tab1.id1",
              "sourceType" -> "\"ARRAY<INT>\"",
              "targetType" -> "\"BIGINT\"",
              "details" -> ("The type path of the target object is:\n\n" +
                "You can either add an explicit cast to the input data or " +
                "choose a higher precision type of the field in the target object")
            )
          )
        }
      }
    }
  }

  test("legacy KLL quantile nullability restores a persisted view") {
    withView("v") {
      val legacyKey = LEGACY_KLL_SKETCH_GET_QUANTILE_FAIL_ON_EMPTY_SKETCH.key
      withSQLConf(USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "false") {
        withSQLConf(legacyKey -> "true") {
          sql("""
            |CREATE VIEW v WITH SCHEMA BINDING AS
            |SELECT array(kll_sketch_get_quantile_bigint(kll_sketch_agg_bigint(id), 0.5D))
            |  AS quantiles
            |FROM range(1)
            |""".stripMargin)
        }

        val catalog = spark.sessionState.catalog
        val metadata = catalog.getTableMetadata(TableIdentifier("v"))
        assert(metadata.schema("quantiles").dataType == ArrayType(LongType, containsNull = false))
        // Views created before the flag existed have no saved value for it.
        catalog.alterTable(metadata.copy(
          properties = metadata.properties - (CatalogTable.VIEW_SQL_CONFIG_PREFIX + legacyKey)))

        withSQLConf(legacyKey -> "false") {
          val error = intercept[AnalysisException](sql("SELECT quantiles FROM v"))
          assert(error.getCondition == "CANNOT_UP_CAST_DATATYPE")
        }
        withSQLConf(legacyKey -> "true") {
          checkAnswer(sql("SELECT quantiles FROM v"), Row(Seq(0L)))
        }
      }
    }
  }

  test("correctly handle a cyclic view reference") {
    withView("view1", "view2", "view3") {
      sql("CREATE VIEW view1 AS SELECT * FROM jt")
      sql("CREATE VIEW view2 AS SELECT * FROM view1")
      sql("CREATE VIEW view3 AS SELECT * FROM view2")

      // Detect cyclic view reference on ALTER VIEW.
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER VIEW view1 AS SELECT * FROM view2")
        },
        condition = "RECURSIVE_VIEW",
        parameters = Map(
          "viewIdent" -> s"`$SESSION_CATALOG_NAME`.`default`.`view1`",
          "newPath" -> (s"`$SESSION_CATALOG_NAME`.`default`.`view1` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view2` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view1`")
        )
      )

      // Detect the most left cycle when there exists multiple cyclic view references.
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER VIEW view1 AS SELECT * FROM view3 JOIN view2")
        },
        condition = "RECURSIVE_VIEW",
        parameters = Map(
          "viewIdent" -> s"`$SESSION_CATALOG_NAME`.`default`.`view1`",
          "newPath" -> (s"`$SESSION_CATALOG_NAME`.`default`.`view1` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view3` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view2` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view1`")
        )
      )

      // Detect cyclic view reference on CREATE OR REPLACE VIEW.
      checkError(
        exception = intercept[AnalysisException] {
          sql("CREATE OR REPLACE VIEW view1 AS SELECT * FROM view2")
        },
        condition = "RECURSIVE_VIEW",
        parameters = Map(
          "viewIdent" -> s"`$SESSION_CATALOG_NAME`.`default`.`view1`",
          "newPath" -> (s"`$SESSION_CATALOG_NAME`.`default`.`view1` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view2` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view1`")
        )
      )

      // Detect cyclic view reference from subqueries.
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER VIEW view1 AS SELECT * FROM jt WHERE EXISTS (SELECT 1 FROM view2)")
        },
        condition = "RECURSIVE_VIEW",
        parameters = Map(
          "viewIdent" -> s"`$SESSION_CATALOG_NAME`.`default`.`view1`",
          "newPath" -> (s"`$SESSION_CATALOG_NAME`.`default`.`view1` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view2` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view1`"))
      )

      // Detect cyclic view references from subqueries nested in larger expressions.
      checkError(
        exception = intercept[AnalysisException] {
          sql("ALTER VIEW view1 AS SELECT * FROM jt WHERE id = (SELECT id FROM view2)")
        },
        condition = "RECURSIVE_VIEW",
        parameters = Map(
          "viewIdent" -> s"`$SESSION_CATALOG_NAME`.`default`.`view1`",
          "newPath" -> (s"`$SESSION_CATALOG_NAME`.`default`.`view1` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view2` -> " +
            s"`$SESSION_CATALOG_NAME`.`default`.`view1`"))
      )
    }
  }

  test("permanent view should be case-preserving") {
    withView("v") {
      sql("CREATE VIEW v AS SELECT 1 as aBc")
      assert(spark.table("v").schema.head.name == "aBc")

      sql("CREATE OR REPLACE VIEW v AS SELECT 2 as cBa")
      assert(spark.table("v").schema.head.name == "cBa")
    }
  }

  test("sparkSession API view resolution with different default database") {
    withDatabase("db2") {
      withView("default.v1") {
        withTable("t1") {
          sql("USE default")
          sql("CREATE TABLE t1 USING parquet AS SELECT 1 AS c0")
          sql("CREATE VIEW v1 AS SELECT * FROM t1")
          sql("CREATE DATABASE IF NOT EXISTS db2")
          sql("USE db2")
          checkAnswer(spark.table("default.v1"), Row(1))
        }
      }
    }
  }

  test("SPARK-23519 view should be created even when query output contains duplicate col name") {
    withTable("t23519") {
      withView("v23519") {
        sql("CREATE TABLE t23519 USING parquet AS SELECT 1 AS c1")
        sql("CREATE VIEW v23519 (c1, c2) AS SELECT c1, c1 FROM t23519")
        checkAnswer(sql("SELECT * FROM v23519"), Row(1, 1))
      }
    }
  }

  test("temporary view should ignore useCurrentSQLConfigsForView config") {
    withTable("t") {
      Seq(2, 3, 1).toDF("c1").write.format("parquet").saveAsTable("t")
      withTempView("v1") {
        withSQLConf(ANSI_ENABLED.key -> "false") {
          sql("CREATE TEMPORARY VIEW v1 AS SELECT 1/0")
        }
        withSQLConf(
          USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "true",
          ANSI_ENABLED.key -> "true") {
          checkAnswer(sql("SELECT * FROM v1"), Seq(Row(null)))
        }
      }
    }
  }

  test("alter temporary view should follow current storeAnalyzedPlanForView config") {
    withTable("t") {
      Seq(2, 3, 1).toDF("c1").write.format("parquet").saveAsTable("t")
      withView("v1") {
        withSQLConf(STORE_ANALYZED_PLAN_FOR_VIEW.key -> "true") {
          sql("CREATE TEMPORARY VIEW v1 AS SELECT * FROM t")
          Seq(4, 6, 5).toDF("c1").write.mode("overwrite").format("parquet").saveAsTable("t")
          checkErrorMatchPVals(
            exception = intercept[SparkException] {
              sql("SELECT * FROM v1").collect()
            },
            condition = "FAILED_READ_FILE.FILE_NOT_EXIST",
            parameters = Map("path" -> ".*")
          )
        }

        withSQLConf(STORE_ANALYZED_PLAN_FOR_VIEW.key -> "false") {
          // alter view from legacy to non-legacy config
          sql("ALTER VIEW v1 AS SELECT * FROM t")
          Seq(1, 3, 5).toDF("c1").write.mode("overwrite").format("parquet").saveAsTable("t")
          checkAnswer(sql("SELECT * FROM v1"), Seq(Row(1), Row(3), Row(5)))
        }

        withSQLConf(STORE_ANALYZED_PLAN_FOR_VIEW.key -> "true") {
          // alter view from non-legacy to legacy config
          sql("ALTER VIEW v1 AS SELECT * FROM t")
          Seq(2, 4, 6).toDF("c1").write.mode("overwrite").format("parquet").saveAsTable("t")
          checkErrorMatchPVals(
            exception = intercept[SparkException] {
              sql("SELECT * FROM v1").collect()
            },
            condition = "FAILED_READ_FILE.FILE_NOT_EXIST",
            parameters = Map("path" -> ".*")
          )
        }
      }
    }
  }

  test("local temp view refers global temp view") {
    withGlobalTempView("v1") {
      withTempView("v2") {
        val globalTempDB = spark.sharedState.globalTempDB
        sql("CREATE GLOBAL TEMPORARY VIEW v1 AS SELECT 1")
        sql(s"CREATE TEMPORARY VIEW v2 AS SELECT * FROM ${globalTempDB}.v1")
        checkAnswer(sql("SELECT * FROM v2"), Seq(Row(1)))
      }
    }
  }

  test("global temp view refers local temp view") {
    withTempView("v1") {
      withGlobalTempView("v2") {
        val globalTempDB = spark.sharedState.globalTempDB
        sql("CREATE TEMPORARY VIEW v1 AS SELECT 1")
        sql(s"CREATE GLOBAL TEMPORARY VIEW v2 AS SELECT * FROM v1")
        checkAnswer(sql(s"SELECT * FROM ${globalTempDB}.v2"), Seq(Row(1)))
      }
    }
  }

  test("SPARK-33141: view should be parsed and analyzed with configs set when creating") {
    withTable("t") {
      withView("v1", "v2", "v3", "v4", "v5") {
        Seq(2, 3, 1).toDF("c1").write.format("parquet").saveAsTable("t")
        sql("CREATE VIEW v1 (c1) AS SELECT C1 FROM t")
        sql("CREATE VIEW v2 (c1) AS SELECT c1 FROM t ORDER BY 1 ASC, c1 DESC")
        sql("CREATE VIEW v3 (c1, count) AS SELECT c1, count(c1) AS cnt FROM t GROUP BY 1")
        sql("CREATE VIEW v4 (a, count) AS SELECT c1 as a, count(c1) AS cnt FROM t GROUP BY a")
        withSQLConf(ANSI_ENABLED.key -> "false") {
          sql("CREATE VIEW v5 (c1) AS SELECT 1/0 AS invalid")
        }

        withSQLConf(CASE_SENSITIVE.key -> "true") {
          checkAnswer(sql("SELECT * FROM v1"), Seq(Row(2), Row(3), Row(1)))
        }
        withSQLConf(ORDER_BY_ORDINAL.key -> "false") {
          checkAnswer(sql("SELECT * FROM v2"), Seq(Row(1), Row(2), Row(3)))
        }
        withSQLConf(GROUP_BY_ORDINAL.key -> "false") {
          checkAnswer(sql("SELECT * FROM v3"),
            Seq(Row(1, 1), Row(2, 1), Row(3, 1)))
        }
        withSQLConf(GROUP_BY_ALIASES.key -> "false") {
          checkAnswer(sql("SELECT * FROM v4"),
            Seq(Row(1, 1), Row(2, 1), Row(3, 1)))
        }
        withSQLConf(ANSI_ENABLED.key -> "true") {
          checkAnswer(sql("SELECT * FROM v5"), Seq(Row(null)))
        }

        withSQLConf(USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> "true") {
          withSQLConf(CASE_SENSITIVE.key -> "true") {
            val e = intercept[AnalysisException] {
              sql("SELECT * FROM v1")
            }
            checkError(e,
              condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
              sqlState = None,
              parameters = Map(
                "objectName" -> "`C1`",
                "proposal" -> "`c1`"),
              context = ExpectedContext(
                objectType = "VIEW",
                objectName = "spark_catalog.default.v1",
                startIndex = 7,
                stopIndex = 8,
                fragment = "C1"
              ))
          }
          withSQLConf(ORDER_BY_ORDINAL.key -> "false") {
            checkAnswer(sql("SELECT * FROM v2"), Seq(Row(3), Row(2), Row(1)))
          }
          withSQLConf(GROUP_BY_ORDINAL.key -> "false") {
            val e = intercept[AnalysisException] {
              sql("SELECT * FROM v3")
            }
            checkError(e,
              condition = "MISSING_AGGREGATION",
              parameters = Map(
                "expression" -> "\"c1\"",
                "expressionAnyValue" -> "\"any_value(c1)\""))
          }
          withSQLConf(GROUP_BY_ALIASES.key -> "false") {
            val e = intercept[AnalysisException] {
              sql("SELECT * FROM v4")
            }
            checkError(e,
              condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
              sqlState = None,
              parameters = Map(
                "objectName" -> "`a`",
                "proposal" -> "`c1`"),
              context = ExpectedContext(
                objectType = "VIEW",
                objectName = "spark_catalog.default.v4",
                startIndex = 49,
                stopIndex = 49,
                fragment = "a"
            ))
          }
          withSQLConf(ANSI_ENABLED.key -> "true") {
            checkError(
              exception = intercept[SparkArithmeticException] {
                sql("SELECT * FROM v5").collect()
              },
              condition = "DIVIDE_BY_ZERO",
              parameters = Map("config" -> "\"spark.sql.ansi.enabled\""),
              context = ExpectedContext(
                objectType = "VIEW",
                objectName = s"$SESSION_CATALOG_NAME.default.v5",
                fragment = "1/0",
                startIndex = 7,
                stopIndex = 9)
            )
          }
        }

        withSQLConf(ANSI_ENABLED.key -> "true") {
          sql("ALTER VIEW v1 AS SELECT 1/0 AS invalid")
        }
        checkError(
          exception = intercept[SparkArithmeticException] {
            sql("SELECT * FROM v1").collect()
          },
          condition = "DIVIDE_BY_ZERO",
          parameters = Map("config" -> "\"spark.sql.ansi.enabled\""),
          context = ExpectedContext(
            objectType = "VIEW",
            objectName = s"$SESSION_CATALOG_NAME.default.v1",
            fragment = "1/0",
            startIndex = 7,
            stopIndex = 9)
        )
      }
    }
  }

  test("SPARK-62156: views with case-sensitive OBJECT attributes work with legacy view configs") {
    withView("v_obj_cs", "v_obj_plain", "v_obj_bad") {
      withSQLConf(
          OBJECT_TYPE_ENABLED.key -> "true",
          CASE_SENSITIVE.key -> "true") {
        sql("CREATE VIEW v_obj_cs AS SELECT CAST(NULL AS OBJECT<a: INT, A: INT>) AS o")
        sql("CREATE VIEW v_obj_plain AS SELECT CAST(NULL AS OBJECT<a: INT, b: INT>) AS o")
      }
      Seq("true", "false").foreach { useCurrentConfigs =>
        withSQLConf(
            OBJECT_TYPE_ENABLED.key -> "true",
            CASE_SENSITIVE.key -> "false",
            USE_CURRENT_SQL_CONFIGS_FOR_VIEW.key -> useCurrentConfigs) {
          checkAnswer(sql("SELECT o IS NULL FROM v_obj_cs"), Row(true))
          checkAnswer(sql("SELECT o IS NULL FROM v_obj_plain"), Row(true))
          val e = intercept[AnalysisException] {
            sql("CREATE VIEW v_obj_bad AS SELECT CAST(NULL AS OBJECT<a: INT, A: INT>) AS o")
          }
          assert(e.getCondition === "OBJECT_DUPLICATE_ATTRIBUTE")
        }
      }
    }
  }

  test("CurrentOrigin is correctly set in and out of the View") {
    withTable("t") {
      Seq((1, 1), (2, 2)).toDF("a", "b").write.format("parquet").saveAsTable("t")
      Seq("VIEW", "TEMPORARY VIEW").foreach { viewType =>
        val viewId = "v"
        withView(viewId) {
          val viewText = "SELECT a + b c FROM t"
          sql(
            s"""
              |CREATE $viewType $viewId AS
              |-- the body of the view
              |$viewText
              |""".stripMargin)
          val plan = sql("select c / 2.0D d from v").logicalPlan
          val add = plan.collectFirst {
            case Project(Seq(Alias(a: Add, _)), _) => a
          }
          assert(add.isDefined)
          val qualifiedName = if (viewType == "VIEW") {
            s"$SESSION_CATALOG_NAME.default.$viewId"
          } else {
            viewId
          }
          val expectedAddOrigin = Origin(
            line = Some(1),
            startPosition = Some(7),
            startIndex = Some(7),
            stopIndex = Some(11),
            sqlText = Some("SELECT a + b c FROM t"),
            objectType = Some("VIEW"),
            objectName = Some(qualifiedName)
          )
          assert(add.get.origin == expectedAddOrigin)

          val divide = plan.collectFirst {
            case Project(Seq(Alias(d: Divide, _)), _) => d
          }
          assert(divide.isDefined)
          val expectedDivideOrigin = Origin(
            line = Some(1),
            startPosition = Some(7),
            startIndex = Some(7),
            stopIndex = Some(14),
            sqlText = Some("select c / 2.0D d from v"),
            objectType = None,
            objectName = None)
          assert(divide.get.origin == expectedDivideOrigin)
        }
      }
    }
  }

  test("SPARK-37932: view join with same view") {
    withTable("t") {
      withView("v1") {
        Seq((1, "test1"), (2, "test2"), (1, "test2")).toDF("id", "name")
          .write.format("parquet").saveAsTable("t")
        sql("CREATE VIEW v1 (id, name) AS SELECT id, name FROM t")

        checkAnswer(
          sql("""SELECT l1.id FROM v1 l1
                |INNER JOIN (
                |   SELECT id FROM v1
                |   GROUP BY id HAVING COUNT(DISTINCT name) > 1
                | ) l2 ON l1.id = l2.id GROUP BY l1.name, l1.id;
                |""".stripMargin),
          Seq(Row(1), Row(1)))
      }
    }
  }

  test("Inline table with current time expression") {
    withView("v1") {
      sql("CREATE VIEW v1 (t1, t2) AS SELECT * FROM VALUES (now(), now())")
      val r1 = sql("select t1, t2 from v1").collect()(0)
      val ts1 = (r1.getTimestamp(0), r1.getTimestamp(1))
      assert(ts1._1 == ts1._2)
      Thread.sleep(1)
      val r2 = sql("select t1, t2 from v1").collect()(0)
      val ts2 = (r2.getTimestamp(0), r2.getTimestamp(1))
      assert(ts2._1 == ts2._2)
      assert(ts1._1.getTime < ts2._1.getTime)
    }
  }

  test("SPARK-52521: view with ANSI expressions") {
    withView("v1") {
      withSQLConf(ANSI_ENABLED.key -> "true") {
        sql(
          """
            |CREATE VIEW v1 AS
            |SELECT RIGHT(CAST(id AS STRING), 1) AS c
            |FROM range(1)
            |GROUP BY RIGHT(CAST(id AS STRING), 1)
            |""".stripMargin)
      }
      withSQLConf(ANSI_ENABLED.key -> "false") {
        checkAnswer(sql("SELECT * FROM v1"), Row("0"))
      }
    }
  }

  test("SPARK-53968 reading the view after allowPrecisionLoss is changed") {
    import org.apache.spark.sql.internal.SQLConf
    val partsTableName = "parts_tbl"
    val ordersTableName = "orders_tbl"
    val viewName = "view_spark_53968"
    withTable(partsTableName, ordersTableName) {
      spark.sql(s"""CREATE TABLE $partsTableName (
           | part_number STRING
           |) USING PARQUET
           |""".stripMargin)
      spark.sql(s"INSERT INTO $partsTableName VALUES ('part1'), ('part2')")

      spark.sql(s"""CREATE TABLE $ordersTableName
           |USING PARQUET AS
           |SELECT * FROM VALUES
           |('part1', CAST(100 AS DECIMAL(38,18)), CAST(NULL   AS DECIMAL(38,18))),
           |('part2', CAST(100 AS DECIMAL(38,18)), CAST(0 AS DECIMAL(38,18))),
           |('part3', CAST(200.23 AS DECIMAL(38,18)), CAST(100 AS DECIMAL(38,18)))
           |AS t(part_number, unit_price, shipping_price);
           |""".stripMargin)

      Seq((true, false), (false, true)).foreach { case (oldValue, newValue) =>
        withView(viewName) {
          withSQLConf(SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> oldValue.toString) {
            spark.sql(s"""
                 |CREATE OR REPLACE VIEW $viewName AS
                 |WITH order_details AS (
                 |  SELECT
                 |    orders.part_number,
                 |    orders.unit_price
                 |      + COALESCE(orders.shipping_price, CAST(0 AS DECIMAL(38, 18)))
                 |      AS total_price
                 |  FROM $ordersTableName orders
                 |)
                 |SELECT
                 |  od.total_price
                 |FROM order_details od LEFT JOIN $partsTableName pt
                 |  ON pt.part_number = od.part_number
                 |ORDER BY od.total_price
            """.stripMargin)

            val expectedResults = Seq(
              Row(BigDecimal("100.00000000000000000")),
              Row(BigDecimal("100.00000000000000000")),
              Row(BigDecimal("300.23000000000000000")))

            checkAnswer(spark.sql(s"SELECT * FROM $viewName"), expectedResults)

            // Re-run the query with new value of the config, we should get the same result.
            withSQLConf(SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> newValue.toString) {

              checkAnswer(spark.sql(s"SELECT * FROM $viewName"), expectedResults)
            }
          }
        }
      }
    }
  }

  test("SPARK-56639: permanent view uses frozen SQL path") {
    withSQLConf(PATH_ENABLED.key -> "true") {
      withDatabase("path_view_db_a", "path_view_db_b") {
        withTable("path_view_db_a.frozen_t", "path_view_db_b.frozen_t") {
          withView("default.v_path_frozen") {
            sql("USE default")
            sql("CREATE DATABASE path_view_db_a")
            sql("CREATE DATABASE path_view_db_b")
            sql("CREATE TABLE path_view_db_a.frozen_t USING parquet AS SELECT 1 AS id")
            sql("CREATE TABLE path_view_db_b.frozen_t USING parquet AS SELECT 2 AS id")
            try {
              sql("SET PATH = spark_catalog.path_view_db_a, system.builtin")
              sql("CREATE VIEW default.v_path_frozen AS SELECT id FROM frozen_t")
              sql("SET PATH = spark_catalog.path_view_db_b, system.builtin")

              checkAnswer(sql("SELECT id FROM frozen_t"), Row(2))
              checkAnswer(sql("SELECT id FROM default.v_path_frozen"), Row(1))
            } finally {
              sql("SET PATH = DEFAULT_PATH")
            }
          }
        }
      }
    }
  }

  test("SPARK-56639: malformed persisted view path fails analysis") {
    withView("default.v_bad_path_metadata") {
      sql("CREATE VIEW default.v_bad_path_metadata AS SELECT 1 AS id")
      val ident = TableIdentifier("v_bad_path_metadata", Some("default"))
      val metadata = spark.sessionState.catalog.getTableMetadata(ident)
      val corrupted = metadata.copy(
        properties = metadata.properties + (CatalogTable.VIEW_RESOLUTION_PATH -> "{bad-json"))
      spark.sessionState.catalog.alterTable(corrupted)

      val e = intercept[AnalysisException] {
        sql("SELECT * FROM default.v_bad_path_metadata").collect()
      }
      assert(e.getMessage.contains("Invalid stored SQL path metadata for view"), e.getMessage)
    }
  }

  test("SPARK-56853: stored view path is ignored when PATH is disabled at read time") {
    // A view created with PATH enabled persists two things in metadata: the frozen
    // resolution path AND the creator session's current catalog+namespace at CREATE
    // VIEW time (the view's `viewCatalogAndNamespace` property). If the reader's
    // session has `spark.sql.path.enabled=false`, the pinned entries are intentionally
    // dropped (`CatalogManager.resolutionPathEntriesForAnalysis`); the view body's
    // unqualified references fall back to that captured catalog+namespace, which is
    // the creator's USE state at CREATE time -- NOT the schema the view physically
    // lives in (the two coincide below only because the test runs
    // `USE spark_catalog.compat_view_b` before CREATE VIEW). Verify both directions:
    //   - fully-qualified bodies keep working (qualification doesn't depend on PATH),
    //   - unqualified bodies that relied on the frozen path now resolve via the
    //     captured viewCatalogAndNamespace.
    withDatabase("compat_view_a", "compat_view_b") {
      sql("CREATE DATABASE compat_view_a")
      sql("CREATE DATABASE compat_view_b")
      withTable(
          "compat_view_a.compat_t",
          "compat_view_b.compat_t") {
        sql("CREATE TABLE compat_view_a.compat_t USING parquet AS SELECT 1 AS id")
        sql("CREATE TABLE compat_view_b.compat_t USING parquet AS SELECT 2 AS id")
        withView(
            "compat_view_b.v_unq_path",
            "compat_view_b.v_fq_path") {
          // Create both views with USE compat_view_b in effect so the stored
          // viewCatalogAndNamespace points at compat_view_b, then SET PATH=a so the
          // frozen path pins compat_view_a.
          withSQLConf(PATH_ENABLED.key -> "true") {
            try {
              sql("USE spark_catalog.compat_view_b")
              sql("SET PATH = spark_catalog.compat_view_a, system.builtin")
              sql(
                """
                  |CREATE VIEW compat_view_b.v_unq_path AS
                  |SELECT id FROM compat_t
                  |""".stripMargin)
              sql(
                """
                  |CREATE VIEW compat_view_b.v_fq_path AS
                  |SELECT id FROM spark_catalog.compat_view_a.compat_t
                  |""".stripMargin)
            } finally {
              sql("SET PATH = DEFAULT_PATH")
              sql("USE spark_catalog.default")
            }
          }

          // Now read with PATH disabled. The fully-qualified view body is independent of
          // PATH and must keep returning rows from compat_view_a. The unqualified-body view
          // drops its frozen-path pin and falls back to viewCatalogAndNamespace
          // (compat_view_b), so unqualified `compat_t` resolves to compat_view_b.compat_t.
          withSQLConf(PATH_ENABLED.key -> "false") {
            checkAnswer(sql("SELECT id FROM compat_view_b.v_fq_path"), Row(1))
            checkAnswer(sql("SELECT id FROM compat_view_b.v_unq_path"), Row(2))
          }
        }
      }
    }
  }

  test("SPARK-56853: stored view path with no fallback target fails clearly when PATH is off") {
    // Same shape as the previous test, but the captured `viewCatalogAndNamespace`
    // (the creator's USE state at CREATE VIEW time -- set here via
    // `USE spark_catalog.compat_home_only`) does NOT contain the unqualified name.
    // Under PATH disabled the analyzer cannot fall back anywhere, so the lookup
    // must raise TABLE_OR_VIEW_NOT_FOUND against that captured catalog+namespace.
    withDatabase("compat_home_only", "compat_referenced") {
      sql("CREATE DATABASE compat_home_only")
      sql("CREATE DATABASE compat_referenced")
      withTable("compat_referenced.only_here") {
        sql("CREATE TABLE compat_referenced.only_here USING parquet AS SELECT 7 AS id")
        withView("compat_home_only.v_unq_home") {
          withSQLConf(PATH_ENABLED.key -> "true") {
            try {
              sql("USE spark_catalog.compat_home_only")
              sql("SET PATH = spark_catalog.compat_referenced, system.builtin")
              sql(
                """
                  |CREATE VIEW compat_home_only.v_unq_home AS
                  |SELECT id FROM only_here
                  |""".stripMargin)
            } finally {
              sql("SET PATH = DEFAULT_PATH")
              sql("USE spark_catalog.default")
            }
          }

          withSQLConf(PATH_ENABLED.key -> "false") {
            val e = intercept[AnalysisException] {
              sql("SELECT id FROM compat_home_only.v_unq_home").collect()
            }
            assert(e.getCondition == "TABLE_OR_VIEW_NOT_FOUND" ||
                e.getMessage.contains("TABLE_OR_VIEW_NOT_FOUND"),
              s"Expected TABLE_OR_VIEW_NOT_FOUND; got: ${e.getCondition}: ${e.getMessage}")
          }
        }
      }
    }
  }

  // Regression guard: frozen resolution path must not leak into CURRENT_SCHEMA/CURRENT_PATH.
  test("SPARK-56639: current_schema/current_path in persisted view use invoker context") {
    withSQLConf(PATH_ENABLED.key -> "true") {
      withDatabase("path_ctx_view_a", "path_ctx_view_b") {
        withView("path_ctx_view_a.v_ctx") {
          sql("CREATE DATABASE path_ctx_view_a")
          sql("CREATE DATABASE path_ctx_view_b")
          try {
            sql("USE path_ctx_view_a")
            sql(
              """
                |CREATE VIEW path_ctx_view_a.v_ctx AS
                |SELECT current_schema() AS cs, current_path() AS cp
                |""".stripMargin)

            sql("USE path_ctx_view_b")
            sql("SET PATH = DEFAULT_PATH")
            val row = sql("SELECT cs, cp FROM path_ctx_view_a.v_ctx").head()
            val currentSchema = row.getString(0)
            val currentPath = row.getString(1)

            assert(currentSchema == "path_ctx_view_b",
              s"Expected invoker current_schema, got: $currentSchema")
            assert(currentPath.contains("path_ctx_view_b"),
              s"Expected invoker current_path to include path_ctx_view_b, got: $currentPath")
            assert(!currentPath.contains("path_ctx_view_a"),
              s"Did not expect creator schema in current_path, got: $currentPath")
          } finally {
            sql("SET PATH = DEFAULT_PATH")
            sql("USE default")
          }
        }
      }
    }
  }

  private def viewQueryColumnNames(viewName: String): Seq[String] =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(viewName)).viewQueryColumnNames

  private def viewProperties(viewName: String): Map[String, String] =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(viewName)).properties

  private def viewQueryOutputPropertyKeys(viewName: String): Set[String] =
    viewProperties(viewName).keySet.filter(_.startsWith(CatalogTable.VIEW_QUERY_OUTPUT_PREFIX))

  // Stores query column names the way older versions did for EVOLUTION views.
  private def setViewQueryColumnNames(viewName: String, names: String*): Unit = {
    val cols = names.zipWithIndex.map { case (name, i) =>
      s"'${CatalogTable.VIEW_QUERY_OUTPUT_COLUMN_NAME_PREFIX}$i' = '$name'"
    }
    sql(s"ALTER VIEW $viewName SET TBLPROPERTIES (" +
      s"'${CatalogTable.VIEW_QUERY_OUTPUT_NUM_COLUMNS}' = '${names.length}', " +
      s"${cols.mkString(", ")})")
  }

  test("schema sync of an EVOLUTION view removes stale query column names") {
    withTable("t") {
      withView("v") {
        sql("CREATE TABLE t (c1 INT, c2 INT) USING parquet")
        sql("CREATE VIEW v WITH SCHEMA EVOLUTION AS SELECT * FROM t")
        sql("ALTER VIEW v SET TBLPROPERTIES ('note' = 'kept')")
        setViewQueryColumnNames("v", "c1", "c2")
        assert(viewQueryOutputPropertyKeys("v").size == 3)
        // Hive adds properties of its own, so compare the user property and view metadata only.
        def keptProperties: Map[String, String] = viewProperties("v").filter { case (k, _) =>
          k == "note" || (k.startsWith(CatalogTable.VIEW_PREFIX) &&
            !k.startsWith(CatalogTable.VIEW_QUERY_OUTPUT_PREFIX))
        }
        val propsBefore = keptProperties

        sql("DROP TABLE t")
        sql("CREATE TABLE t (c2 INT, c1 INT) USING parquet")
        sql("INSERT INTO t VALUES (20, 10)")
        // The read syncs the view schema to the new column order.
        checkAnswer(sql("SELECT c1, c2 FROM v"), Row(10, 20))
        assert(viewQueryOutputPropertyKeys("v").isEmpty)
        assert(keptProperties == propsBefore)

        sql("ALTER VIEW v WITH SCHEMA BINDING")
        checkAnswer(sql("SELECT c1, c2 FROM v"), Row(10, 20))
      }
    }
  }

  test("schema sync of an EVOLUTION view with a new column removes stale query column names") {
    withTable("t") {
      withView("v") {
        sql("CREATE TABLE t (c1 INT, c2 INT) USING parquet")
        sql("CREATE VIEW v WITH SCHEMA EVOLUTION AS SELECT * FROM t")
        setViewQueryColumnNames("v", "c1", "c2")

        sql("DROP TABLE t")
        sql("CREATE TABLE t (c1 INT, c2 INT, c3 INT) USING parquet")
        sql("INSERT INTO t VALUES (10, 20, 30)")
        // The read syncs the view schema to the new column count.
        checkAnswer(sql("SELECT * FROM v"), Row(10, 20, 30))
        assert(viewQueryOutputPropertyKeys("v").isEmpty)

        sql("ALTER VIEW v WITH SCHEMA BINDING")
        checkAnswer(sql("SELECT * FROM v"), Row(10, 20, 30))
      }
    }
  }

  test("reading an unchanged EVOLUTION view keeps its stored query column names") {
    withTable("t") {
      withView("v") {
        sql("CREATE TABLE t (c1 INT, c2 INT) USING parquet")
        sql("INSERT INTO t VALUES (10, 20)")
        sql("CREATE VIEW v WITH SCHEMA EVOLUTION AS SELECT * FROM t")
        setViewQueryColumnNames("v", "c1", "c2")

        // The schema did not change, so the read does not write the view.
        checkAnswer(sql("SELECT c1, c2 FROM v"), Row(10, 20))
        assert(viewQueryColumnNames("v") == Seq("c1", "c2"))
      }
    }
  }

  test("schema sync of a TYPE EVOLUTION view keeps its query column names") {
    withTable("t") {
      withView("v") {
        sql("CREATE TABLE t (c1 INT) USING parquet")
        sql("CREATE VIEW v (a) WITH SCHEMA TYPE EVOLUTION AS SELECT * FROM t")
        assert(viewQueryColumnNames("v") == Seq("c1"))

        sql("DROP TABLE t")
        sql("CREATE TABLE t (c1 BIGINT) USING parquet")
        sql("INSERT INTO t VALUES (1)")
        // The read syncs the view schema to the new type.
        checkAnswer(sql("SELECT a FROM v"), Row(1L))
        val meta = spark.sessionState.catalog.getTableMetadata(TableIdentifier("v"))
        assert(meta.schema.fields.map(_.dataType).toSeq == Seq(LongType))
        assert(meta.viewQueryColumnNames == Seq("c1"))
      }
    }
  }

  private val defaultCharVarcharConfs = Seq(
    VIEW_SCHEMA_BINDING_ENABLED.key -> "true",
    LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
    CHAR_AS_VARCHAR.key -> "false",
    PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
    CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
    READ_SIDE_CHAR_PADDING.key -> "true")

  test("SPARK-62670: TYPE EVOLUTION view takes the CHAR/VARCHAR type of its query") {
    withSQLConf(defaultCharVarcharConfs: _*) {
      Seq(
        "CHAR(5)" -> "CHAR(10)",
        "CHAR(10)" -> "CHAR(5)",
        "VARCHAR(3)" -> "VARCHAR(10)",
        "CHAR(5)" -> "STRING",
        "STRING" -> "CHAR(5)").foreach { case (oldType, newType) =>
        withTable("t", "t2") {
          withView("v") {
            sql(s"CREATE TABLE t (c $oldType) USING parquet")
            sql("CREATE VIEW v WITH SCHEMA TYPE EVOLUTION AS SELECT c FROM t")
            sql("DROP TABLE t")
            sql(s"CREATE TABLE t (c $newType) USING parquet")
            sql("INSERT INTO t VALUES ('ab')")
            val tableType = CharVarcharUtils.getRawType(spark.table("t").schema("c").metadata)
            assert(CharVarcharUtils.getRawType(spark.table("v").schema("c").metadata) == tableType,
              s"$oldType -> $newType")
            checkAnswer(sql("SELECT c FROM v WHERE c = 'ab'"), spark.table("t"))
            sql("CREATE TABLE t2 USING parquet AS SELECT c FROM v")
            assert(CharVarcharUtils.getRawType(spark.table("t2").schema("c").metadata) == tableType,
              s"CTAS: $oldType -> $newType")
          }
        }
      }
    }
  }

  test("SPARK-62670: TYPE EVOLUTION view keeps its column comments with the CHAR/VARCHAR " +
      "type of its query") {
    withSQLConf(defaultCharVarcharConfs: _*) {
      withTable("t") {
        withView("v1", "v2") {
          sql("CREATE TABLE t (c CHAR(5)) USING parquet")
          sql("CREATE VIEW v1 (k COMMENT 'kc') WITH SCHEMA TYPE EVOLUTION AS SELECT c FROM t")
          // A view WITH SCHEMA EVOLUTION and a column list is created WITH SCHEMA TYPE EVOLUTION.
          sql("CREATE VIEW v2 (k) WITH SCHEMA EVOLUTION AS SELECT c FROM t")
          sql("DROP TABLE t")
          sql("CREATE TABLE t (c CHAR(10)) USING parquet")
          sql("INSERT INTO t VALUES ('ab')")
          Seq("v1" -> Some("kc"), "v2" -> None).foreach { case (view, comment) =>
            val field = spark.table(view).schema("k")
            assert(CharVarcharUtils.getRawType(field.metadata) == Some(CharType(10)), view)
            assert(field.getComment() == comment, view)
            checkAnswer(sql(s"SELECT k FROM $view WHERE k = 'ab'"), spark.table("t"))
          }
        }
      }
    }
  }

  test("SPARK-62670: TYPE EVOLUTION view over a CHAR column that becomes STRING, with " +
      "first-class CHAR/VARCHAR types") {
    Seq(PRESERVE_CHAR_VARCHAR_TYPE_INFO, CHAR_VARCHAR_STANDARD_SEMANTICS).foreach { firstClass =>
      withSQLConf(defaultCharVarcharConfs.toMap.updated(firstClass.key, "true").toSeq: _*) {
        withTable("t") {
          withView("v") {
            sql("CREATE TABLE t (c CHAR(5)) USING parquet")
            sql("CREATE VIEW v WITH SCHEMA TYPE EVOLUTION AS SELECT c FROM t")
            sql("DROP TABLE t")
            sql("CREATE TABLE t (c STRING) USING parquet")
            sql("INSERT INTO t VALUES ('ab')")
            val field = spark.table("v").schema("c")
            assert(field.dataType == StringType, firstClass.key)
            assert(CharVarcharUtils.getRawType(field.metadata).isEmpty, firstClass.key)
            checkAnswer(sql("SELECT c FROM v WHERE c = 'ab'"), Row("ab"))
          }
        }
      }
    }
  }

  test("SPARK-62183: a view over a DataFrame view whose OBJECT attribute becomes NOT NULL") {
    withSQLConf(OBJECT_TYPE_ENABLED.key -> "true") {
      withTempView("d", "w") {
        spark.range(3).selectExpr("object('a', nullif(id, 1)) AS o").createOrReplaceTempView("d")
        sql("CREATE TEMPORARY VIEW w AS SELECT o FROM d")
        checkAnswer(sql("SELECT o.a FROM w"), Seq(Row(0), Row(null), Row(2)))
        spark.range(3).selectExpr("object('a', id) AS o").createOrReplaceTempView("d")
        checkAnswer(sql("SELECT o.a FROM w"), Seq(Row(0), Row(1), Row(2)))
      }
    }
  }

  test("SPARK-62184: a view with an OBJECT whose source column gets another comment") {
    withSQLConf(OBJECT_TYPE_ENABLED.key -> "true") {
      Seq("", "WITH SCHEMA BINDING", "WITH SCHEMA COMPENSATION").foreach { mode =>
        withTable("t") {
          withView("v") {
            sql("CREATE TABLE t (c INT COMMENT 'x') USING parquet")
            sql(s"CREATE VIEW v $mode AS SELECT object('a', c) AS o, array(object('a', c)) AS l " +
              "FROM t")
            Seq("COMMENT 'y'", "").foreach { comment =>
              sql("DROP TABLE t")
              sql(s"CREATE TABLE t (c INT $comment) USING parquet")
              sql("INSERT INTO t VALUES (1)")
              checkAnswer(sql("SELECT o.a, l FROM v"), Row(1, Seq(Row(1))))
            }
          }
        }
      }
    }
  }
}
