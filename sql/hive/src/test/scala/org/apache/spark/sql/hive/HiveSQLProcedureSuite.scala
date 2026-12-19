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

import org.apache.spark.sql.{AnalysisException, QueryTest, Row, SparkSession}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.catalog.{ArgMode, StoredProcedure}
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf

class HiveSQLProcedureSuite extends QueryTest with TestHiveSingleton {
  private var previousFlag: Option[String] = None

  override def beforeAll(): Unit = {
    super.beforeAll()
    previousFlag = spark.conf.getOption(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key)
    spark.conf.set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
  }

  override def afterAll(): Unit = {
    try {
      // The session is shared, so put back what the surrounding test configuration had set.
      previousFlag match {
        case Some(value) => spark.conf.set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, value)
        case None => spark.conf.unset(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key)
      }
    } finally {
      super.afterAll()
    }
  }

  test("procedure metadata and execution survive a new Hive metastore client") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.CASE_SENSITIVE.key -> "false",
        SQLConf.LEGACY_NON_IDENTIFIER_OUTPUT_CATALOG_NAME.key -> "false") {
      val name = "hive_sql_procedure_e2e"
      val ident = FunctionIdentifier(name, Some("default"))
      val padding = "x" * 4500
      val body = s"BEGIN /* $padding */ SET b = a + 1; SET c = c + a; " +
        "SELECT b, c UNION ALL SELECT b + 10, c + 10; END"
      val previousActive = SparkSession.getActiveSession
      val previousDefault = SparkSession.getDefaultSession
      var fresh: Option[org.apache.spark.sql.classic.SparkSession] = None
      try {
        sql(s"CREATE PROCEDURE default.$name(IN a INT, OUT b INT, INOUT c INT) " +
          s"COMMENT 'hive procedure' NOT DETERMINISTIC $body")
        sql(s"CREATE PROCEDURE IF NOT EXISTS default.$name() BEGIN SELECT 0; END")

        // Pin the new client to the original client's metastore, not mutable context settings.
        val connectionKey = "javax.jdo.option.ConnectionURL"
        val urisKey = "hive.metastore.uris"
        val metastoreConnection = hiveClient.getConf(connectionKey, "")
        val metastoreUris = hiveClient.getConf(urisKey, "")
        assert(metastoreConnection.nonEmpty)
        val options = new java.util.HashMap[String, String]()
        options.put(connectionKey, metastoreConnection)
        options.put(urisKey, metastoreUris)
        // Simulate another context changing the mutable Hadoop metastore setting.
        // scalastyle:off hadoopconfiguration
        val hadoopConf = spark.sparkContext.hadoopConfiguration
        // scalastyle:on hadoopconfiguration
        val previousConnection = Option(hadoopConf.get(connectionKey))
        val otherConnection = HiveUtils.newTemporaryConfiguration(useInMemoryDerby = false)
          .apply(connectionKey)
        val session = try {
          hadoopConf.set(connectionKey, otherConnection)
          val independent =
            new org.apache.spark.sql.classic.SparkSession(spark.sparkContext, options)
          val newSession = independent.newSession()
          newSession.sharedState.externalCatalog.unwrapped.asInstanceOf[HiveExternalCatalog].client
          newSession
        } finally {
          previousConnection match {
            case Some(value) => hadoopConf.set(connectionKey, value)
            case None => hadoopConf.unset(connectionKey)
          }
        }
        fresh = Some(session)
        session.conf.set(SQLConf.SQL_SCRIPTING_ENABLED.key, "true")
        session.conf.set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
        session.conf.set(SQLConf.PATH_ENABLED.key, "false")
        session.conf.set(SQLConf.CASE_SENSITIVE.key, "false")
        session.conf.set(SQLConf.LEGACY_NON_IDENTIFIER_OUTPUT_CATALOG_NAME.key, "false")
        assert(session.sharedState ne spark.sharedState)
        assert(session.sessionState.catalog ne spark.sessionState.catalog)
        val catalog = session.sharedState.externalCatalog.unwrapped
          .asInstanceOf[HiveExternalCatalog]
        assert(catalog ne spark.sharedState.externalCatalog.unwrapped)
        assert(catalog.client ne hiveClient)
        assert(catalog.client.getConf(connectionKey, "") == metastoreConnection)
        assert(catalog.client.getConf(urisKey, "") == metastoreUris)
        val raw = catalog.client.getFunction("default", name)
        assert(raw.className == StoredProcedure.CLASS_NAME)
        assert(raw.resources.size > 1)
        assert(raw.resources.forall(_.uri.length <= 4000))
        val procedure = session.sessionState.catalog.getProcedure(ident)
        assert(procedure.codeLiteral == body)
        assert(procedure.inputParam.get.fields.map(ArgMode.extract).map(_.name).toSeq ==
          Seq("IN", "OUT", "INOUT"))
        assert(procedure.comment.contains("hive procedure"))

        val shown = session.sql("SHOW PROCEDURES IN default").collect().toSeq
        assert(shown.contains(Row("spark_catalog", Seq("default"), "default", name)))
        assert(session.sql(s"SHOW FUNCTIONS IN default LIKE '$name'").collect().isEmpty)
        val description = session.sql(s"DESCRIBE PROCEDURE EXTENDED default.$name")
          .collect().map(_.getString(0)).mkString("\n")
        assert(description.contains(body))
        assert(description.contains("IN    a INT"))
        assert(description.contains("OUT   b INT"))
        assert(description.contains("INOUT c INT"))
        assert(description.contains("Data Access:   MODIFIES SQL DATA"))
        assert(description.contains("Security Type: INVOKER"))
        assert(description.contains("Comment:       hive procedure"))
        assert(description.contains("Language:      SQL"))

        session.sql("DECLARE VARIABLE hive_out INT DEFAULT 99")
        session.sql("DECLARE VARIABLE hive_inout INT DEFAULT 5")
        checkAnswer(session.sql(s"CALL default.$name(3, session.hive_out, session.hive_inout)"),
          Seq(Row(4, 8), Row(14, 18)))
        checkAnswer(session.sql("SELECT session.hive_out, session.hive_inout"), Row(4, 8))
        val script = s"""BEGIN
          |  DECLARE local_out INT DEFAULT 99;
          |  DECLARE local_inout INT DEFAULT 10;
          |  CALL default.$name(2, local_out, local_inout);
          |  SELECT local_out, local_inout;
          |END""".stripMargin
        checkAnswer(session.sql(script), Row(3, 12))
        checkAnswer(session.sql("SELECT session.hive_out, session.hive_inout"), Row(4, 8))

        // TestHive's own newSession must also execute scripts via its query execution.
        val hiveSession = spark.newSession()
        hiveSession.conf.set(SQLConf.SQL_SCRIPTING_ENABLED.key, "true")
        hiveSession.conf.set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
        hiveSession.conf.set(SQLConf.PATH_ENABLED.key, "false")
        assert(hiveSession.sharedState eq spark.sharedState)
        assert(hiveSession.sessionState.catalog ne spark.sessionState.catalog)
        checkAnswer(hiveSession.sql(script), Row(3, 12))

        val ddl = session.sql(s"SHOW CREATE PROCEDURE default.$name").collect().head.getString(0)
        assert(ddl.contains("IN a INT"))
        assert(ddl.contains("OUT b INT"))
        assert(ddl.contains("INOUT c INT"))
        assert(ddl.contains(body))
        session.sql(s"DROP PROCEDURE default.$name")
        session.sql(ddl)
        assert(session.sql(s"SHOW CREATE PROCEDURE default.$name").collect().head.getString(0) ==
          ddl)
        checkAnswer(session.sql(script), Row(3, 12))

        val replacement = s"BEGIN /* $padding */ SET b = a + 2; SET c = c + a + 1; " +
          "SELECT b, c; END"
        session.sql(s"CREATE OR REPLACE PROCEDURE default.$name(" +
          s"IN a INT, OUT b INT, INOUT c INT) $replacement")
        assert(session.sessionState.catalog.getProcedure(ident).codeLiteral == replacement)
        checkAnswer(session.sql(s"CALL default.$name(3, session.hive_out, session.hive_inout)"),
          Row(5, 12))
        checkAnswer(session.sql("SELECT session.hive_out, session.hive_inout"), Row(5, 12))
        session.sql(s"DROP PROCEDURE default.$name")
        assert(!session.sessionState.catalog.procedureExists(ident))
      } finally {
        try {
          fresh.foreach { session =>
            session.sql("DROP TEMPORARY VARIABLE IF EXISTS hive_out")
            session.sql("DROP TEMPORARY VARIABLE IF EXISTS hive_inout")
          }
          spark.sql(s"DROP PROCEDURE IF EXISTS default.$name")
        } finally {
          previousActive match {
            case Some(session) => SparkSession.setActiveSession(session)
            case None => SparkSession.clearActiveSession()
          }
          previousDefault match {
            case Some(session) => SparkSession.setDefaultSession(session)
            case None => SparkSession.clearDefaultSession()
          }
        }
      }
    }
  }

  test("Hive procedure defaults and comments survive a SHOW CREATE round trip") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      val name = "hive_sql_procedure_defaults"
      try {
        sql(s"CREATE PROCEDURE default.$name(INOUT z INT, x INT DEFAULT 1 COMMENT 'xx', " +
          "y INT DEFAULT 3) COMMENT 'defaults' NOT DETERMINISTIC " +
          "BEGIN SET z = x + y; END")
        val session = spark.newSession()
        session.conf.set(SQLConf.SQL_SCRIPTING_ENABLED.key, "true")
        session.conf.set(SQLConf.SQL_STORED_PROCEDURE_ENABLED.key, "true")
        session.conf.set(SQLConf.PATH_ENABLED.key, "false")
        val simple = session.sql(s"DESCRIBE PROCEDURE default.$name")
          .collect().map(_.getString(0)).mkString("\n")
        val extended = session.sql(s"DESCRIBE PROCEDURE EXTENDED default.$name")
          .collect().map(_.getString(0)).mkString("\n")
        assert(!simple.contains("DEFAULT") && !simple.contains("xx"))
        assert(extended.contains("INOUT z INT"))
        assert(extended.contains("IN    x INT DEFAULT 1 'xx'"))
        assert(extended.contains("IN    y INT DEFAULT 3"))
        assert(extended.contains("Comment:       defaults"))
        val ddl = session.sql(s"SHOW CREATE PROCEDURE default.$name").collect().head.getString(0)
        assert(ddl.contains("IN x INT DEFAULT 1 COMMENT 'xx'"))
        session.sql(s"DROP PROCEDURE default.$name")
        session.sql(ddl)
        assert(session.sql(s"SHOW CREATE PROCEDURE default.$name").collect().head.getString(0) ==
          ddl)
        checkAnswer(session.sql(s"""BEGIN
          |  DECLARE res INT DEFAULT 0;
          |  CALL default.$name(res);
          |  SELECT res;
          |END""".stripMargin), Row(4))
      } finally {
        sql(s"DROP PROCEDURE IF EXISTS default.$name")
      }
    }
  }

  test("Hive procedure handler unwinds a nested call without writing its outputs") {
    withSQLConf(
        SQLConf.SQL_SCRIPTING_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      try {
        sql("""CREATE PROCEDURE default.hive_outer_outputs(OUT x INT, OUT y INT) BEGIN
            |  DECLARE EXIT HANDLER FOR DIVIDE_BY_ZERO BEGIN SET x = 3; END;
            |  SET x = 1;
            |  SET y = 1;
            |  CALL default.hive_inner_outputs(x, y);
            |END""".stripMargin)
        sql("""CREATE PROCEDURE default.hive_inner_outputs(OUT x INT, OUT y INT) BEGIN
            |  SET x = 2;
            |  SET y = 2;
            |  SELECT 1 / 0;
            |END""".stripMargin)
        checkAnswer(sql("""BEGIN
            |  DECLARE x INT DEFAULT 0;
            |  DECLARE y INT DEFAULT 0;
            |  CALL default.hive_outer_outputs(x, y);
            |  SELECT x, y;
            |END""".stripMargin), Row(3, 1))
      } finally {
        sql("DROP PROCEDURE IF EXISTS default.hive_outer_outputs")
        sql("DROP PROCEDURE IF EXISTS default.hive_inner_outputs")
      }
    }
  }

  test("Hive functions and procedures cannot replace or drop each other") {
    withSQLConf(SQLConf.SQL_SCRIPTING_ENABLED.key -> "true", SQLConf.PATH_ENABLED.key -> "false") {
      val name = "hive_sql_routine_collision"
      val ident = FunctionIdentifier(name, Some("default"))
      val catalog = spark.sessionState.catalog
      try {
        sql(s"CREATE PROCEDURE default.$name() BEGIN SELECT 1; END")
        intercept[AnalysisException] { sql(s"DROP FUNCTION default.$name") }
        sql(s"DROP FUNCTION IF EXISTS default.$name")
        assert(catalog.procedureExists(ident))
        val functionCollision = intercept[AnalysisException] {
          sql(s"CREATE FUNCTION default.$name(x INT) RETURNS INT RETURN x + 1")
        }
        assert(functionCollision.getCondition == "ROUTINE_KIND_CONFLICT")
        sql(s"DROP PROCEDURE default.$name")
        sql(s"CREATE FUNCTION default.$name(x INT) RETURNS INT RETURN x + 1")
        for (prefix <- Seq("CREATE", "CREATE OR REPLACE", "CREATE PROCEDURE IF NOT EXISTS")) {
          val statement = if (prefix.endsWith("EXISTS")) s"$prefix default.$name()" else {
            s"$prefix PROCEDURE default.$name()"
          }
          assert(intercept[AnalysisException] {
            sql(s"$statement BEGIN SELECT 1; END")
          }.getCondition == "ROUTINE_KIND_CONFLICT")
        }
        intercept[AnalysisException] { sql(s"DROP PROCEDURE default.$name") }
        sql(s"DROP PROCEDURE IF EXISTS default.$name")
        assert(catalog.functionExists(ident))
        checkAnswer(sql(s"SELECT default.$name(1)"), Row(2))
        sql(s"DROP FUNCTION default.$name")
      } finally {
        sql(s"DROP PROCEDURE IF EXISTS default.$name")
        sql(s"DROP FUNCTION IF EXISTS default.$name")
      }
    }
  }
}
