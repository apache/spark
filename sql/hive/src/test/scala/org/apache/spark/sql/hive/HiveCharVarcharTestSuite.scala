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

import org.apache.spark.metrics.source.HiveCatalogMetrics
import org.apache.spark.sql.{CharVarcharTestSuite, QueryTest, Row}
import org.apache.spark.sql.catalyst.QualifiedTableName
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.execution.command.CharVarcharDDLTestBase
import org.apache.spark.sql.execution.datasources.{FileIndex, HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.hive.test.TestHiveSingleton
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, VarcharType}

class HiveCharVarcharTestSuite extends CharVarcharTestSuite with TestHiveSingleton {

  // The default Hive serde doesn't support nested null values.
  override def format: String = "hive OPTIONS(fileFormat='parquet')"

  private var originalPartitionMode = ""

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    originalPartitionMode = spark.conf.get("hive.exec.dynamic.partition.mode", "")
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")
  }

  override protected def afterAll(): Unit = {
    if (originalPartitionMode == "") {
      spark.conf.unset("hive.exec.dynamic.partition.mode")
    } else {
      spark.conf.set("hive.exec.dynamic.partition.mode", originalPartitionMode)
    }
    super.afterAll()
  }

  test("SPARK-33892: SHOW CREATE TABLE AS SERDE w/ char/varchar") {
    withTable("t") {
      sql(s"CREATE TABLE t(v VARCHAR(3), c CHAR(5)) USING $format")
      val rest = sql("SHOW CREATE TABLE t AS SERDE").head().getString(0)
      assert(rest.contains("VARCHAR(3)"))
      assert(rest.contains("CHAR(5)"))
    }
  }

  test("SPARK-35700, SPARK-58814: read native char/varchar ORC") {
    withTable("t") {
      hiveClient.runSqlHive("CREATE TABLE t(c CHAR(5), v VARCHAR(7)) STORED AS ORC")
      hiveClient.runSqlHive("INSERT INTO t VALUES('Spark', 'kyuubi')")
      Seq(true, false).foreach { vectorizedReaderEnabled =>
        withSQLConf(
            SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorizedReaderEnabled.toString,
            HiveUtils.CONVERT_METASTORE_ORC.key -> "true") {
          checkAnswer(sql("SELECT c, v from t"), Row("Spark", "kyuubi"))
          checkAnswer(
            sql("SELECT v from t where c = 'Spark' and v = 'kyuubi'"),
            Row("kyuubi"))
        }
      }
    }
    withTable("t") {
      hiveClient.runSqlHive("CREATE TABLE t(c CHAR(5), v VARCHAR(7)) STORED AS ORC")
      hiveClient.runSqlHive("INSERT INTO t VALUES('Sp', 'kyuubi')")
      Seq(true, false).foreach { vectorizedReaderEnabled =>
        withSQLConf(
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
            SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorizedReaderEnabled.toString,
            HiveUtils.CONVERT_METASTORE_ORC.key -> "true") {
          assert(spark.table("t").schema.map(_.dataType) === Seq(CharType(5), VarcharType(7)))
          checkAnswer(sql("SELECT c, v from t"), Row("Sp   ", "kyuubi"))
          checkAnswer(
            sql("SELECT v from t where c = 'Sp   ' and v = 'kyuubi'"),
            Row("kyuubi"))
        }
      }
    }
  }

  test("SPARK-36552: Fix different behavior of writing char/varchar to hive and datasource table") {
    Seq("true", "false").foreach { v =>
      withSQLConf(
        "spark.sql.hive.convertMetastoreParquet" -> v,
        "spark.sql.legacy.charVarcharAsString" -> "true") {
        withTable("t") {
          sql(s"CREATE TABLE t (c varchar(2)) USING $format")
          sql("INSERT INTO t SELECT 'kyuubi'")
          checkAnswer(sql("SELECT c from t"), Row("kyuubi"))
        }
      }
    }
  }

  test("char/varchar type values length check: partitioned columns of other types") {
    val tableName = "t"
    Seq("CHAR(5)", "VARCHAR(5)").foreach { typ =>
      withTable(tableName) {
        sql(s"CREATE TABLE $tableName(i STRING, c $typ) USING $format PARTITIONED BY (c)")
        Seq(1, 10, 100, 1000, 10000).foreach { v =>
          sql(s"INSERT OVERWRITE $tableName VALUES ('1', $v)")
          checkPlainResult(spark.table(tableName), typ, v.toString)
          sql(s"ALTER TABLE $tableName DROP PARTITION(c=$v)")
          checkAnswer(spark.table(tableName), Nil)
        }
        assertLengthCheckFailure(s"INSERT OVERWRITE $tableName VALUES ('1', 100000)")
        assertLengthCheckFailure("ALTER TABLE t DROP PARTITION(c=100000)")
      }
    }
  }

  test("SPARK-59001: CHAR/VARCHAR partition filters prune client-side") {
    // Keep the relation a HiveTableRelation, otherwise the scan is converted to a file index
    // and never reaches HiveShim's metastore filter conversion. Hive convertFilters still
    // skips CHAR/VARCHAR keys; pruning is client-side under standardSemantics.
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.HIVE_METASTORE_PARTITION_PRUNING.key -> "true",
        HiveUtils.CONVERT_METASTORE_PARQUET.key -> "false") {
      val partitionValues = Seq("a", "b", "c", "d", "e")

      def withHivePartTable(partitionType: String)(body: => Unit): Unit = {
        withTable("std_hive_part") {
          sql(
            s"""CREATE TABLE std_hive_part (i INT, p $partitionType)
               |USING $format PARTITIONED BY (p)""".stripMargin)
          partitionValues.foreach { v =>
            sql(s"INSERT INTO std_hive_part PARTITION (p='$v') VALUES (1)")
          }
          body
        }
      }

      withHivePartTable("CHAR(5)") {
        HiveCatalogMetrics.reset()
        // Store assignment pads CHAR(5); compare is not PAD SPACE, so the literal must match.
        // checkToRDD = false: checkAnswer would otherwise scan twice and double the metric.
        QueryTest.checkAnswer(
          sql("SELECT i FROM std_hive_part WHERE p = 'a    '"),
          Seq(Row(1)),
          checkToRDD = false)
        assert(HiveCatalogMetrics.METRIC_PARTITIONS_FETCHED.getCount === 1)
        HiveCatalogMetrics.reset()
        QueryTest.checkAnswer(
          sql("SELECT i FROM std_hive_part WHERE p = 'a'"),
          Nil,
          checkToRDD = false)
        assert(HiveCatalogMetrics.METRIC_PARTITIONS_FETCHED.getCount === 0)
      }

      withHivePartTable("VARCHAR(5)") {
        HiveCatalogMetrics.reset()
        QueryTest.checkAnswer(
          sql("SELECT i FROM std_hive_part WHERE p = 'a'"),
          Seq(Row(1)),
          checkToRDD = false)
        assert(HiveCatalogMetrics.METRIC_PARTITIONS_FETCHED.getCount === 1)
      }

      // A supported conjunct must not bypass client-side pruning of the CHAR predicate.
      withTable("std_hive_part") {
        sql(
          s"""CREATE TABLE std_hive_part (i INT, ds INT, p CHAR(5))
             |USING $format PARTITIONED BY (ds, p)""".stripMargin)
        partitionValues.foreach { v =>
          sql(s"INSERT INTO std_hive_part PARTITION (ds=1, p='$v') VALUES (1)")
        }
        HiveCatalogMetrics.reset()
        QueryTest.checkAnswer(
          sql("SELECT i FROM std_hive_part WHERE ds = 1 AND p = 'a    '"),
          Seq(Row(1)),
          checkToRDD = false)
        assert(HiveCatalogMetrics.METRIC_PARTITIONS_FETCHED.getCount === 1)
      }
    }
  }

  test("SPARK-62940: TRUNCATE TABLE, REFRESH TABLE and UNCACHE TABLE under any CHAR/VARCHAR " +
    "typing reach the CACHE TABLE entry of a non-converted Hive table") {
    for (command <- Seq("TRUNCATE TABLE", "REFRESH TABLE", "UNCACHE TABLE");
        typing <- Seq(preserveCharType, standardSemantics, charAsString)) {
      val clue = s"$command with ${typing.mkString(", ")}"
      withTable("t") {
        withSQLConf(charAsString: _*) {
          sql("CREATE TABLE t(id INT, c CHAR(5)) STORED AS TEXTFILE")
          sql("INSERT INTO t VALUES (1, 'ab'), (2, 'cd')")
          // The table is read through a HiveTableRelation, which is not converted.
          assert(sql("SELECT * FROM t").queryExecution.analyzed.exists {
            case _: HiveTableRelation => true
            case _ => false
          }, clue)
          sql("CACHE TABLE t")
          assert(readsCachedData("SELECT * FROM t"), clue)
        }
        withSQLConf(typing: _*) {
          // Under other typing, the read does not match the entry by plan.
          assert(readsCachedData("SELECT * FROM t") === (typing == charAsString), clue)
          if (command == "REFRESH TABLE") {
            // A write through Hive, which re-caches no entry.
            hiveClient.runSqlHive("INSERT INTO TABLE t VALUES (3, 'ef')")
          }
          sql(s"$command t")
        }
        withSQLConf(charAsString: _*) {
          val (cached, rows) = command match {
            case "TRUNCATE TABLE" => (true, Nil)
            case "REFRESH TABLE" => (true, Seq(Row(1), Row(2), Row(3)))
            case "UNCACHE TABLE" => (false, Seq(Row(1), Row(2)))
          }
          assert(spark.sharedState.cacheManager.numCachedEntries === (if (cached) 1 else 0), clue)
          assert(readsCachedData("SELECT * FROM t") === cached, clue)
          checkAnswer(sql("SELECT id FROM t"), rows)
        }
      }
    }
  }

  test("SPARK-62940: a converted Hive table read directly and through a persisted view of other " +
    "CHAR/VARCHAR typing keeps its cached file index") {
    val convert = HiveUtils.CONVERT_METASTORE_PARQUET.key -> "true"
    def fileIndex: FileIndex = spark.sessionState.catalog.getCachedTable(
        QualifiedTableName(CatalogManager.SESSION_CATALOG_NAME, "default", "t")) match {
      case LogicalRelation(fs: HadoopFsRelation, _, _, _, _, _) => fs.location
    }
    for ((viewTyping, readTyping) <- Seq(
        (charAsString, preserveCharType), (standardSemantics, charAsString))) {
      val clue = s"view with ${viewTyping.mkString(", ")}, read with ${readTyping.mkString(", ")}"
      withTable("t") {
        withView("v") {
          withSQLConf((charAsString :+ convert): _*) {
            sql("CREATE TABLE t(id INT, c CHAR(5)) STORED AS PARQUET")
            sql("INSERT INTO t VALUES (1, 'ab'), (2, 'abcde')")
          }
          withSQLConf((viewTyping :+ convert): _*) {
            sql("CREATE VIEW v AS SELECT * FROM t")
          }
          withSQLConf((readTyping :+ convert): _*) {
            val query = "SELECT a.id, a.c, b.c FROM v a JOIN t b ON a.id = b.id"
            val outcome = readOutcome(query)
            assert(outcome.isRight, clue)
            val index = fileIndex
            assert(readOutcome(query) === outcome, clue)
            assert(fileIndex eq index, clue)
            // The read gives what a read after REFRESH TABLE gives.
            sql("REFRESH TABLE t")
            assert(readOutcome(query) === outcome, clue)
          }
        }
      }
    }
  }

  test("SPARK-62940: a partitioned converted Hive table read directly and through a persisted " +
    "view of other CHAR/VARCHAR typing keeps its cached file index") {
    val convert = HiveUtils.CONVERT_METASTORE_PARQUET.key -> "true"
    def fileIndex: FileIndex = spark.sessionState.catalog.getCachedTable(
        QualifiedTableName(CatalogManager.SESSION_CATALOG_NAME, "default", "t")) match {
      case LogicalRelation(fs: HadoopFsRelation, _, _, _, _, _) =>
        assert(fs.partitionSchema.fieldNames.toSeq === Seq("p"))
        fs.location
    }
    // Under case-sensitive analysis, a read of a view saved with standard semantics fails at the
    // default typing even without the join, so that pair is read only case-insensitively.
    for ((viewTyping, readTyping, caseSensitive) <- Seq(
        (charAsString, preserveCharType, false), (charAsString, preserveCharType, true),
        (standardSemantics, charAsString, false))) {
      val clue = s"view with ${viewTyping.mkString(", ")}, read with ${readTyping.mkString(", ")}" +
        s", caseSensitive=$caseSensitive"
      val sensitivity = SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString
      withTable("t") {
        withView("v") {
          withSQLConf((charAsString :+ convert :+ sensitivity): _*) {
            sql("CREATE TABLE t(id INT, c CHAR(5)) PARTITIONED BY (p INT) STORED AS PARQUET")
            sql("INSERT INTO t PARTITION (p = 1) VALUES (1, 'ab')")
            sql("INSERT INTO t PARTITION (p = 2) VALUES (2, 'abcde')")
          }
          withSQLConf((viewTyping :+ convert :+ sensitivity): _*) {
            sql("CREATE VIEW v AS SELECT * FROM t")
          }
          withSQLConf((readTyping :+ convert :+ sensitivity): _*) {
            val query = "SELECT a.id, a.c, a.p, b.c FROM v a JOIN t b ON a.id = b.id"
            val outcome = readOutcome(query)
            assert(outcome.isRight, s"$clue: $outcome")
            val index = fileIndex
            assert(readOutcome(query) === outcome, clue)
            assert(fileIndex eq index, clue)
            // The read gives what a read after REFRESH TABLE gives.
            sql("REFRESH TABLE t")
            assert(readOutcome(query) === outcome, clue)
          }
        }
      }
    }
  }
}

class HiveCharVarcharDDLTestSuite extends CharVarcharDDLTestBase with TestHiveSingleton {

  // The default Hive serde doesn't support nested null values.
  override def format: String = "hive OPTIONS(fileFormat='parquet')"

  override def getTableName(name: String): String = s"`spark_catalog`.`default`.`$name`"

  private var originalPartitionMode = ""

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    originalPartitionMode = spark.conf.get("hive.exec.dynamic.partition.mode", "")
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")
  }

  override protected def afterAll(): Unit = {
    if (originalPartitionMode == "") {
      spark.conf.unset("hive.exec.dynamic.partition.mode")
    } else {
      spark.conf.set("hive.exec.dynamic.partition.mode", originalPartitionMode)
    }
    super.afterAll()
  }
}
