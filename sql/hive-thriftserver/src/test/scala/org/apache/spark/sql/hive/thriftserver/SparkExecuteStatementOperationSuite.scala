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

package org.apache.spark.sql.hive.thriftserver

import java.util
import java.util.concurrent.Semaphore

import scala.concurrent.duration._

import org.apache.hadoop.hive.conf.HiveConf
import org.apache.hadoop.hive.conf.HiveConf.ConfVars
import org.apache.hive.service.cli.OperationState
import org.apache.hive.service.cli.session.{HiveSession, HiveSessionImpl}
import org.apache.hive.service.rpc.thrift.{TProtocolVersion, TTypeId}
import org.apache.logging.log4j.Level
import org.mockito.Mockito.{doReturn, mock, spy, when, RETURNS_DEEP_STUBS}
import org.mockito.invocation.InvocationOnMock

import org.apache.spark.sql.classic.{DataFrame, SparkSession}
import org.apache.spark.sql.hive.thriftserver.ui.HiveThriftServer2EventManager
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{GeographyType, GeometryType, IntegerType, NullType, SqlObjectType, StringType, StructField, StructType, TimestampLTZNanosType, TimestampNTZNanosType, UuidType}

class SparkExecuteStatementOperationSuite extends SharedSparkSession {

  test("SPARK-17112 `select null` via JDBC triggers IllegalArgumentException in ThriftServer") {
    val field1 = StructField("NULL", NullType)
    val field2 = StructField("(IF(true, NULL, NULL))", NullType)
    val tableSchema = StructType(Seq(field1, field2))
    val columns = SparkExecuteStatementOperation.toTTableSchema(tableSchema)
    assert(columns.getColumnsSize == 2)
    assert(columns.getColumns.get(0).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
      === TTypeId.NULL_TYPE)
    assert(columns.getColumns.get(1).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
      === TTypeId.NULL_TYPE)
  }

  test("SPARK-20146 Comment should be preserved") {
    val field1 = StructField("column1", StringType).withComment("comment 1")
    val field2 = StructField("column2", IntegerType)
    val tableSchema = StructType(Seq(field1, field2))
    val columns = SparkExecuteStatementOperation.toTTableSchema(tableSchema)
    assert(columns.getColumnsSize == 2)
    assert(columns.getColumns.get(0).getColumnName == "column1")
    assert(columns.getColumns.get(0).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
      === TTypeId.STRING_TYPE)
    assert(columns.getColumns.get(0).getComment == "comment 1")
    assert(columns.getColumns.get(1).getColumnName == "column2")
    assert(columns.getColumns.get(1).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
      === TTypeId.INT_TYPE)
    assert(columns.getColumns.get(1).getComment == "")
  }

  test("GeometryType and GeographyType are mapped to STRING_TYPE in ThriftServer") {
    val field1 = StructField("geom", GeometryType(4326))
    val field2 = StructField("geog", GeographyType(4326))
    val tableSchema = StructType(Seq(field1, field2))
    val columns = SparkExecuteStatementOperation.toTTableSchema(tableSchema)
    assert(columns.getColumnsSize == 2)
    val geomType = columns.getColumns.get(0).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
    assert(geomType === TTypeId.STRING_TYPE)
    val geogType = columns.getColumns.get(1).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
    assert(geogType === TTypeId.STRING_TYPE)
  }

  test("SPARK-62609: UUID columns are mapped to STRING_TYPE in ThriftServer") {
    assert(SparkExecuteStatementOperation.toTTypeId(UuidType) === TTypeId.STRING_TYPE)
  }

  test("SPARK-63310: OBJECT columns are mapped to STRUCT_TYPE in ThriftServer") {
    val objectType = SqlObjectType(Array(
      StructField("a", IntegerType), StructField("b", StringType)))
    assert(SparkExecuteStatementOperation.toTTypeId(objectType) === TTypeId.STRUCT_TYPE)
    val columns = SparkExecuteStatementOperation.toTTableSchema(
      StructType(Seq(StructField("o", objectType))))
    assert(columns.getColumnsSize == 1)
    assert(columns.getColumns.get(0).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
      === TTypeId.STRUCT_TYPE)
  }

  test("SPARK-57463 nanosecond-precision timestamp types are mapped to STRING_TYPE " +
    "in ThriftServer") {
    for (p <- TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION) {
      val tableSchema = StructType(Seq(
        StructField("ntz", TimestampNTZNanosType(p)),
        StructField("ltz", TimestampLTZNanosType(p))))
      val columns = SparkExecuteStatementOperation.toTTableSchema(tableSchema)
      assert(columns.getColumnsSize == 2)
      val ntzType = columns.getColumns.get(0).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
      assert(ntzType === TTypeId.STRING_TYPE)
      val ltzType = columns.getColumns.get(1).getTypeDesc.getTypes.get(0).getPrimitiveEntry.getType
      assert(ltzType === TTypeId.STRING_TYPE)
    }
  }

  Seq(
    (OperationState.CANCELED, (_: SparkExecuteStatementOperation).cancel()),
    (OperationState.TIMEDOUT, (_: SparkExecuteStatementOperation).timeoutCancel()),
    (OperationState.CLOSED, (_: SparkExecuteStatementOperation).close())
  ).foreach { case (finalState, transition) =>
    test("SPARK-32057 SparkExecuteStatementOperation should not transiently become ERROR " +
      s"before being set to $finalState") {
      val hiveSession = new HiveSessionImpl(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V1,
      "username", "password", new HiveConf, "ip address")
      hiveSession.open(new util.HashMap)

      HiveThriftServer2.eventManager = mock(classOf[HiveThriftServer2EventManager])

      val spySparkSession = spy[SparkSession](spark)

      // When cancel() is called on the operation, cleanup causes an exception to be thrown inside
      // of execute(). This should not cause the state to become ERROR. The exception here will be
      // triggered in our custom cleanup().
      val signal = new Semaphore(0)
      val dataFrame = mock(classOf[DataFrame], RETURNS_DEEP_STUBS)
      when(dataFrame.collect()).thenAnswer((_: InvocationOnMock) => {
        signal.acquire()
        throw new RuntimeException("Operation was cancelled by test cleanup.")
      })
      val statement = "stmt"
      doReturn(dataFrame, Nil: _*).when(spySparkSession).sql(statement)

      val executeStatementOperation = new MySparkExecuteStatementOperation(spySparkSession,
        hiveSession, statement, signal, finalState)

      val run = new Thread() {
        override def run(): Unit = executeStatementOperation.runInternal()
      }
      assert(executeStatementOperation.getStatus.getState === OperationState.INITIALIZED)
      run.start()
      eventually(timeout(5.seconds)) {
        assert(executeStatementOperation.getStatus.getState === OperationState.RUNNING)
      }
      transition(executeStatementOperation)
      run.join()
      assert(executeStatementOperation.getStatus.getState === finalState)
    }
  }

  test("SPARK-59118 HiveThriftServer2.init warns when doAs is not enforced") {
    // The warning is only worth anything if init() actually calls it.
    val hiveConf = new HiveConf()
    hiveConf.setVar(ConfVars.HIVE_SERVER2_AUTHENTICATION, "KERBEROS")
    hiveConf.setBoolVar(ConfVars.HIVE_SERVER2_ENABLE_DOAS, true)
    // init() boots Hive's service graph; operation logging attaches an appender to the root
    // logger that nothing ever removes, so keep it off rather than leak it into this JVM.
    hiveConf.setBoolVar(ConfVars.HIVE_SERVER2_LOGGING_OPERATION_ENABLED, false)
    // Attach to the root logger, not the HiveThriftServer2 logger by name: withLogAppender on
    // a named logger leaves behind a non-additive LoggerConfig (log4j2 copies root's additivity)
    // that swallows that logger's output for every later suite in this JVM.
    val appender = new LogAppender("doAs impersonation warning")
    withLogAppender(appender, level = Some(Level.WARN)) {
      new HiveThriftServer2(spark).init(hiveConf)
    }
    val warnings = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
    assert(warnings.exists { warning =>
      warning.contains(ConfVars.HIVE_SERVER2_ENABLE_DOAS.varname) &&
        warning.contains("SPARK-5159")
    })
  }

  private class MySparkExecuteStatementOperation(
      session: SparkSession,
      hiveSession: HiveSession,
      statement: String,
      signal: Semaphore,
      finalState: OperationState)
    extends SparkExecuteStatementOperation(session, hiveSession, statement,
      new util.HashMap, false, 0) {

    override def cleanup(): Unit = {
      super.cleanup()
      signal.release()
      // At this point, operation should already be in finalState (set by either close() or
      // cancel()). We want to check if it stays in finalState after the exception thrown by
      // releasing the semaphore propagates. We hence need to sleep for a short while.
      Thread.sleep(1000)
      // State should not be ERROR
      assert(getStatus.getState === finalState)
    }
  }
}
