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

import java.io.File

import org.apache.spark.{SparkException, SparkFunSuite}
import org.apache.spark.sql.{LocalSparkSession, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.classic.ClassicConversions._
import org.apache.spark.sql.execution.{CommandExecutionMode, QueryExecution, SQLExecution}
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.internal.SQLConf

/**
 * Tests for [[InsertIntoHadoopFsRelationCommand]] that stop the SparkContext or switch the active
 * session, so they cannot use a shared session.
 */
class InsertIntoHadoopFsRelationCommandSuite extends SparkFunSuite with LocalSparkSession {

  private def partitionDirs(dir: File): Seq[String] =
    dir.list().filter(_.startsWith("p=")).sorted.toSeq

  /**
   * Writes partitions p=0, p=1 and p=2 to `dir` and sets dynamic partition overwrite in the
   * session conf.
   */
  private def createSessionAndPartitions(dir: File): Unit = {
    spark = SparkSession.builder().master("local[2]").getOrCreate()
    spark.range(6).selectExpr("id", "id % 3 AS p")
      .write.mode("overwrite").partitionBy("p").parquet(dir.getCanonicalPath)
    spark.conf.set(SQLConf.PARTITION_OVERWRITE_MODE.key, "dynamic")
    assert(partitionDirs(dir) === Seq("p=0", "p=1", "p=2"))
  }

  /** The plan of `df.write.mode("overwrite").partitionBy("p").parquet(dir)` overwriting p=0. */
  private def pathOverwritePlan(dir: File): LogicalPlan = {
    val data = spark.range(1).selectExpr("id", "0L AS p")
    DataSource(
      spark,
      className = "parquet",
      partitionColumns = Seq("p"),
      options = Map("path" -> dir.getCanonicalPath))
      .planForWriting(SaveMode.Overwrite, data.logicalPlan)
  }

  /**
   * Plans `plan` and runs the planned insert command inside an execution, calling `beforeRun`
   * right before the command runs.
   */
  private def runPlannedInsert(plan: LogicalPlan)(beforeRun: => Unit): Unit = {
    // SKIP keeps the command from running eagerly, so that the test can act between planning
    // and `run`.
    val qe: QueryExecution = spark.sessionState.executePlan(plan, CommandExecutionMode.SKIP)
    val writeExec = qe.executedPlan.collectFirst { case w: DataWritingCommandExec => w }.get
    val insert = writeExec.cmd.asInstanceOf[InsertIntoHadoopFsRelationCommand]
    SQLExecution.withNewExecutionId(qe) {
      beforeRun
      insert.run(spark, writeExec.child)
    }
  }

  /**
   * Runs the insert after stopping the SparkContext, as if the context was stopped (e.g. by a
   * shutdown hook) while the insert was running. The insert fails, since the context is gone.
   */
  private def runInsertAfterContextStop(plan: LogicalPlan): Unit = {
    // Under spark.testing the write fails with "Execution ID should be set" (the local
    // properties are gone with the context), in production with an IllegalStateException.
    // Both come after the point where a static overwrite deletes the partitions.
    intercept[SparkException] {
      runPlannedInsert(plan) {
        spark.sparkContext.stop()
      }
    }
  }

  test("SPARK-48458: dynamic overwrite of a path keeps other partitions if the context stops") {
    withTempDir { dir =>
      createSessionAndPartitions(dir)
      runInsertAfterContextStop(pathOverwritePlan(dir))
      assert(partitionDirs(dir) === Seq("p=0", "p=1", "p=2"))
    }
  }

  test("SPARK-48458: INSERT OVERWRITE of a table keeps other partitions if the context stops") {
    withTempDir { dir =>
      createSessionAndPartitions(dir)
      // No withTable: the catalog goes away with the stopped session.
      spark.sql("CREATE TABLE t (id BIGINT, p BIGINT) USING parquet PARTITIONED BY (p) " +
        s"LOCATION '${dir.toURI}'")
      spark.sql("MSCK REPAIR TABLE t")
      runInsertAfterContextStop(
        spark.sessionState.sqlParser.parsePlan("INSERT OVERWRITE TABLE t SELECT 0, 0"))
      assert(partitionDirs(dir) === Seq("p=0", "p=1", "p=2"))
    }
  }

  test("SPARK-48458: dynamic overwrite uses the conf of the session that runs it") {
    withTempDir { dir =>
      createSessionAndPartitions(dir)
      val other = spark.newSession()
      assert(other.conf.get(SQLConf.PARTITION_OVERWRITE_MODE.key) === "STATIC")
      runPlannedInsert(pathOverwritePlan(dir)) {
        SparkSession.setActiveSession(other)
      }
      SparkSession.setActiveSession(spark)
      assert(partitionDirs(dir) === Seq("p=0", "p=1", "p=2"))
    }
  }
}
