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

import java.io.{ObjectOutputStream, OutputStream}
import java.lang.management.ManagementFactory
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Duration

import org.apache.spark.{SparkEnv, SparkException, SparkUnsupportedOperationException, TaskContext}
import org.apache.spark.rdd.{EmptyRDD, RDD}
import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  Attribute, AttributeReference, BloomFilterMightContain, Expression, ExprId, Literal, XxHash64}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.optimizer.PerPartitionSizing
import org.apache.spark.sql.catalyst.plans.logical.Deduplicate
import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.catalyst.trees.LeafLike
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReaderFactory, Scan}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, PerPartitionBloomFilter}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{BinaryType, DataType, IntegerType, StringType, StructType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.ThreadUtils

class SparkPlanSuite extends SharedSparkSession {

  test("SPARK-59884: columnar execution cache is not serialized with a plan") {
    val source = ColumnarCacheSerializationSource(Seq(AttributeReference("id", IntegerType)()))
    val rdd = source.executeColumnar()
    assert(source.executeColumnar() eq rdd)
    val serializer = SparkEnv.get.closureSerializer.newInstance()
    // Plans can be captured by task closures, but their execution caches belong to the driver.
    serializer.deserialize[ColumnarToRowExec](serializer.serialize(ColumnarToRowExec(source)))
  }

  test("SPARK-59884: columnar execution cache does not cross a shuffle in the task binary") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
      SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      withTempPath { path =>
        spark.range(0, 8, 1, 2).selectExpr("id % 2 AS key").write.parquet(path.getAbsolutePath)
        val query = spark.read.parquet(path.getAbsolutePath).groupBy("key").count()
        QueryTest.checkAnswer(query, Seq(Row(0L, 4L), Row(1L, 4L)), checkToRDD = false)

        val plan = query.queryExecution.executedPlan
        val exchanges = plan.collect { case exchange: ShuffleExchangeExec => exchange }
        assert(exchanges.size == 1)
        val scan = exchanges.head.child.collectFirst {
          case scan: FileSourceScanExec => scan
        }.get
        assert(scan.supportsColumnar)
        val columnarRDD = scan.executeColumnar()
        def lineage(rdd: RDD[_]): Seq[RDD[_]] = {
          rdd +: rdd.dependencies.flatMap(d => lineage(d.rdd))
        }
        assert(lineage(exchanges.head.inputRDD).exists(_ eq columnarRDD),
          "the job must create the columnar RDD, or the test exercises nothing")
        val stageRDD = plan.execute()

        var serializedScan = false
        var serializedColumnarRDD = false
        val out = new ObjectOutputStream(OutputStream.nullOutputStream()) {
          enableReplaceObject(true)
          override protected def replaceObject(obj: AnyRef): AnyRef = {
            serializedScan ||= obj eq scan
            serializedColumnarRDD ||= obj eq columnarRDD
            obj
          }
        }
        try {
          // DAGScheduler serializes the complete (stage.rdd, stage.func) tuple for a result task.
          // The scan's columnar wrapper RDD is outside the downstream stage's input lineage.
          // A captured plan must not reintroduce it through its columnar execution cache.
          // FileSourceScanExec.inputRDD is a separate cache and is not covered by this fix.
          // The code generated by the downstream aggregate no longer captures the plan
          // (SPARK-61661), so capture it explicitly, as any task closure referencing it would.
          val taskFunc = (_: TaskContext, rows: Iterator[InternalRow]) => rows.size
          out.writeObject((stageRDD, taskFunc, plan))
        } finally {
          out.close()
        }
        assert(serializedScan, "the serialized plan must include the upstream scan")
        assert(!serializedColumnarRDD, "upstream columnar RDD was captured across the shuffle")
      }
    }
  }

  test("SPARK-21619 execution of a canonicalized plan should fail") {
    val plan = spark.range(10).queryExecution.executedPlan.canonicalized

    intercept[SparkException] { plan.execute() }
    intercept[SparkException] { plan.executeCollect() }
    intercept[SparkException] { plan.executeCollectPublic() }
    intercept[SparkException] { plan.executeToIterator() }
    intercept[SparkException] { plan.executeBroadcast() }
    intercept[SparkException] { plan.executeTake(1) }
    intercept[SparkException] { plan.executeTail(1) }
  }

  test("SPARK-23731 plans should be canonicalizable after being (de)serialized") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTempPath { path =>
        spark.range(1).write.parquet(path.getAbsolutePath)
        val df = spark.read.parquet(path.getAbsolutePath)
        val fileSourceScanExec =
          df.queryExecution.sparkPlan.collectFirst { case p: FileSourceScanExec => p }.get
        val serializer = SparkEnv.get.serializer.newInstance()
        val readback =
          serializer.deserialize[FileSourceScanExec](serializer.serialize(fileSourceScanExec))
        try {
          readback.canonicalized
        } catch {
          case e: Throwable => fail("FileSourceScanExec was not canonicalizable", e)
        }
      }
    }
  }

  test("SPARK-27418 BatchScanExec should be canonicalizable after being (de)serialized") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempPath { path =>
        spark.range(1).write.parquet(path.getAbsolutePath)
        val df = spark.read.parquet(path.getAbsolutePath)
        val batchScanExec =
          df.queryExecution.sparkPlan.collectFirst { case p: BatchScanExec => p }.get
        val serializer = SparkEnv.get.serializer.newInstance()
        val readback =
          serializer.deserialize[BatchScanExec](serializer.serialize(batchScanExec))
        try {
          readback.canonicalized
        } catch {
          case e: Throwable => fail("BatchScanExec was not canonicalizable", e)
        }
      }
    }
  }

  test("SPARK-25357 SparkPlanInfo of FileScan contains nonEmpty metadata") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTempPath { path =>
        spark.range(5).write.parquet(path.getAbsolutePath)
        val f = spark.read.parquet(path.getAbsolutePath)
        assert(SparkPlanInfo.fromSparkPlan(f.queryExecution.sparkPlan).metadata.nonEmpty)
      }
    }
  }

  test("SPARK-30780 empty LocalTableScan should use RDD without partitions") {
    assert(LocalTableScanExec(Nil, Nil, None).execute().getNumPartitions == 0)
  }

  test("SPARK-33617: change default parallelism of LocalTableScan") {
    Seq(1, 4).foreach { minPartitionNum =>
      withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> minPartitionNum.toString) {
        val df = spark.sql("SELECT * FROM VALUES (1), (2), (3), (4), (5), (6), (7), (8)")
        assert(df.rdd.partitions.length === minPartitionNum)
      }
    }
  }

  test("SPARK-34420: Throw exception if non-streaming Deduplicate is not replaced by aggregate") {
    val df = spark.range(10)
    val planner = spark.sessionState.planner
    val deduplicate = Deduplicate(df.queryExecution.analyzed.output, df.queryExecution.analyzed)
    checkError(
      exception = intercept[SparkException] {
        planner.plan(deduplicate)
      },
      condition = "INTERNAL_ERROR",
      parameters = Map(
        "message" -> ("Deduplicate operator for non streaming data source should have been " +
          "replaced by aggregate in the optimizer")))
  }

  test("SPARK-37221: The collect-like API in SparkPlan should support columnar output") {
    val emptyResults = ColumnarOp(LocalTableScanExec(Nil, Nil, None)).toRowBased.executeCollect()
    assert(emptyResults.isEmpty)

    val relation = LocalTableScanExec(
      Seq(AttributeReference("val", IntegerType)()), Seq(InternalRow(1)), None)
    val nonEmpty = ColumnarOp(relation).toRowBased.executeCollect()
    assert(nonEmpty === relation.executeCollect())
  }

  test("BatchScanExec hashCode includes keyGroupedPartitioning") {
    // hashCode must include all fields used in equals.
    // Previously keyGroupedPartitioning was in equals but missing from hashCode,
    // violating the contract that equal objects must have equal hash codes.
    val exec1 = BatchScanExec(
      output = Seq.empty,
      scan = null,
      runtimeFilters = Seq.empty,
      table = null,
      keyGroupedPartitioning = Some(Seq(Literal(1)))
    )
    val exec2 = BatchScanExec(
      output = Seq.empty,
      scan = null,
      runtimeFilters = Seq.empty,
      table = null,
      keyGroupedPartitioning = Some(Seq(Literal(2)))
    )
    // With null batch, equals returns false (by design, see SPARK-42745),
    // so we only verify that hashCode differs for different keyGroupedPartitioning.
    assert(exec1.hashCode() != exec2.hashCode())
  }

  test("SPARK-37779: ColumnarToRowExec should be canonicalizable after being (de)serialized") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTempPath { path =>
        spark.range(1).write.parquet(path.getAbsolutePath)
        val df = spark.read.parquet(path.getAbsolutePath)
        val columnarToRowExec =
          df.queryExecution.executedPlan.collectFirst { case p: ColumnarToRowExec => p }.get
        try {
          spark.range(1).foreach { _ =>
            columnarToRowExec.canonicalized
            ()
          }
        } catch {
          case e: Throwable => fail("ColumnarToRowExec was not canonicalizable", e)
        }
      }
    }
  }

  test("SPARK-57041: waitForSubqueries must not hold the plan's monitor " +
    "while awaiting subquery results") {
    val enteredLatch = new CountDownLatch(1)
    val releaseLatch = new CountDownLatch(1)

    val subqueryExec = TestSubqueryExec(LocalTableScanExec(Nil, Nil, None))
    val subqueryExpr = BlockingSubquery(subqueryExec, ExprId(0), enteredLatch, releaseLatch)
    val plan = TestPlanWithSubquery(subqueryExpr)

    val executor = ThreadUtils.newDaemonSingleThreadExecutor("test-wait-for-subqueries")
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(executor)

    plan.testPrepare()
    val futureA = Future { plan.testWaitForSubqueries() }

    try {
      assert(enteredLatch.await(10, TimeUnit.SECONDS),
        "Thread A did not enter updateResult() within 10s")

      val threadB = new Thread(() => plan.synchronized {})
      threadB.setDaemon(true)
      threadB.start()

      val bean = ManagementFactory.getThreadMXBean
      val deadline = System.currentTimeMillis() + 5000L
      var threadBBlocked = false
      var waiting = true
      while (waiting) {
        if (!threadB.isAlive || System.currentTimeMillis() > deadline) {
          waiting = false
        } else {
          val state = Option(bean.getThreadInfo(threadB.threadId)).map(_.getThreadState).orNull
          if (state == Thread.State.BLOCKED) {
            threadBBlocked = true
            waiting = false
          } else if (state != null) {
            Thread.sleep(1)
          }
        }
      }

      releaseLatch.countDown()
      ThreadUtils.awaitResult(futureA, Duration(10, "seconds"))
      threadB.join(5000L)

      assert(!threadBBlocked,
        "Deadlock: plan.this.synchronized could not be acquired while waitForSubqueries() was " +
        "blocking on a subquery future. waitForSubqueries() must not hold the plan's monitor.")
    } finally {
      releaseLatch.countDown()
      executor.shutdown()
    }
  }

  test("SPARK-62527: a normalizing row scan awaits the subqueries of its compiled filter input " +
    "without holding its monitor") {
    import testImplicits._
    withTempPath { path =>
      Seq((1, "1", "a")).toDF("k", "s", "c").write.parquet(path.getCanonicalPath)
      withTable("t") {
        sql("CREATE TABLE t (k INT, s STRING, c CHAR(3)) USING parquet " +
          s"LOCATION '${path.toURI}'")
        withSQLConf(
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
            SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
            SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> "false") {
          // The compiled filter defers the IS NOT NULL on k, so the scan has separate guards for
          // the interpreted one. The scalar subquery is among its data filters.
          val plan = sql("SELECT c FROM t WHERE k IS NOT NULL AND CAST(s AS INT) > 0 AND " +
            "c = 'a  ' AND k > 0 AND k > (SELECT min(id) - 10 FROM range(1))")
            .queryExecution.executedPlan
          val scan = plan.collectFirst { case s: FileSourceScanExec => s }
            .getOrElse(fail(s"no FileSourceScanExec in:\n$plan"))
          assert(scan.dataFilters.exists(_.exists(_.isInstanceOf[ScalarSubquery])), scan)
          val enteredLatch = new CountDownLatch(1)
          val releaseLatch = new CountDownLatch(1)
          // The scan has not run, so the subquery that replaces this one is still to be awaited.
          val blocked = scan.transformExpressions {
            case s: ScalarSubquery => BlockingSubquery(
              TestSubqueryExec(LocalTableScanExec(Nil, Nil, None)), s.exprId, enteredLatch,
              releaseLatch)
          }.asInstanceOf[FileSourceScanExec]
          assert(blocked.normalization.isDefined && blocked.interpretedGuards.isDefined &&
            !blocked.supportsColumnar, blocked)

          val executor = ThreadUtils.newDaemonSingleThreadExecutor("test-compiled-filter-input")
          implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(executor)
          val input = Future { FileSourceScanExec.compiledFilterInput(InputAdapter(blocked)) }
          try {
            assert(enteredLatch.await(10, TimeUnit.SECONDS),
              "The compiled filter input did not await the subquery within 10s")
            // The thread ends at once unless the monitor of the scan is held.
            val other = new Thread(() => blocked.synchronized {})
            other.setDaemon(true)
            other.start()
            other.join(5000L)
            val monitorFree = !other.isAlive

            releaseLatch.countDown()
            val rdd = ThreadUtils.awaitResult(input, Duration(10, "seconds"))
              .getOrElse(fail("no compiled filter input"))
            assert(monitorFree, "The scan held its monitor while it awaited its subqueries")
            assert(FileSourceScanExec.compiledFilterInput(InputAdapter(blocked)).exists(_ eq rdd))
            assert(rdd.scope.map(_.id).contains(blocked.rddScopeId), rdd.scope)
          } finally {
            releaseLatch.countDown()
            executor.shutdown()
          }
        }
      }
    }
  }

  test("SPARK-58120: BatchScanExec doCanonicalize preserves keyGroupedPartitioning order") {
    // The int/string pair is known to reorder under normalizePredicates hashCode sorting.
    // See QueryPlanSuite "SPARK-58120: normalizePredicates reorders expressions by hashCode
    // via orderCommutative".
    val id = AttributeReference("id", IntegerType)(ExprId(0))
    val data = AttributeReference("data", StringType)(ExprId(1))
    val scan = BatchScanExec(
      output = Seq(id, data),
      scan = null,
      runtimeFilters = Seq.empty,
      table = null,
      keyGroupedPartitioning = Some(Seq(id, data)))
    val canonicalized = scan.canonicalized.asInstanceOf[BatchScanExec]
    assert(scan.keyGroupedPartitioning.isDefined,
      "Expected BatchScanExec to have keyGroupedPartitioning set")
    val originalTypes = scan.keyGroupedPartitioning.get.map(_.dataType)
    val canonicalizedTypes = canonicalized.keyGroupedPartitioning.get.map(_.dataType)
    assert(originalTypes == canonicalizedTypes,
      s"Expression order changed after canonicalization: " +
        s"original types=$originalTypes, canonicalized types=$canonicalizedTypes")
    assert(canonicalizedTypes == Seq(IntegerType, StringType),
      s"Expected [IntegerType, StringType] but got $canonicalizedTypes")
  }

  test("SPARK-60752: copies of a BatchScanExec share its Batch and the partitions it planned") {
    // A `Scan` that returns a new `Batch` from each `toBatch`, which a connector may do.
    class NewBatchScan extends Scan {
      override def readSchema(): StructType = new StructType()
      override def toBatch: Batch = new Batch {
        override def planInputPartitions(): Array[InputPartition] = Array(new InputPartition {})
        override def createReaderFactory(): PartitionReaderFactory =
          throw new UnsupportedOperationException()
      }
    }
    val scan = BatchScanExec(Seq.empty, new NewBatchScan, Seq.empty, table = null)
    def sharesPlanning(copy: SparkPlan, of: BatchScanExec = scan): Boolean = copy match {
      case c: BatchScanExec =>
        (c.batch eq of.batch) && (c.inputPartitions eq of.inputPartitions)
      case _ => false
    }
    val args = scan.productIterator.map(_.asInstanceOf[AnyRef]).toArray

    // Copies through `makeCopy`, `clone` or `doCanonicalize` share what the node planned, but not
    // over another `Scan`. A direct case-class `copy` plans its own.
    assert(sharesPlanning(scan.makeCopy(args)))
    assert(sharesPlanning(scan.clone()))
    assert(sharesPlanning(scan.canonicalized))
    assert(scan.sameResult(scan.clone()))
    assert(scan.sameResult(scan.makeCopy(args)))
    assert(!sharesPlanning(scan.makeCopy(args.updated(1, new NewBatchScan))))
    assert(!sharesPlanning(scan.copy(runtimeFilters = Nil)))

    // A scan with a per-partition bloom filter shares it with a copy over another aggregate, and
    // with one without the bloom filter.
    val withBloomFilter = scan.copy(
      perPartitionBloomFilter = Some(PerPartitionBloomFilter(
        BloomFilterMightContain(AttributeReference("bloomFilter", BinaryType)(),
          new XxHash64(Seq(Literal(1L)))),
        PerPartitionSizing(numItems = 1L, numBits = None, fpp = None, minPartitionKeys = 1L))),
      bloomFilterAggregate = Some(DummySparkPlan()))
    val otherAggregate = DummySparkPlan(outputPartitioning = SinglePartition)
    assert(sharesPlanning(withBloomFilter.withNewChildren(Seq(otherAggregate)), withBloomFilter))
    assert(sharesPlanning(withBloomFilter.withoutPerPartitionBloomFilter, withBloomFilter))
  }
}

case class ColumnarOp(child: SparkPlan) extends UnaryExecNode {
  override val supportsColumnar: Boolean = true
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    RowToColumnarExec(child).executeColumnar()
  override protected def doExecute(): RDD[InternalRow] = throw SparkUnsupportedOperationException()
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: SparkPlan): ColumnarOp =
    copy(child = newChild)
}

case class ColumnarCacheSerializationSource(output: Seq[Attribute]) extends LeafExecNode {
  override val supportsColumnar: Boolean = true

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    new EmptyRDD[ColumnarBatch](sparkContext) {
      val driverOnlyState: AnyRef = new Object
    }
  }

  override protected def doExecute(): RDD[InternalRow] = throw SparkUnsupportedOperationException()
}

private case class TestSubqueryExec(child: SparkPlan) extends BaseSubqueryExec {
  override def name: String = "TestSubqueryExec"
  override def children: Seq[SparkPlan] = Seq(child)
  override protected def doExecute(): RDD[InternalRow] = child.execute()
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[SparkPlan]): TestSubqueryExec = copy(child = newChildren.head)
}

private case class BlockingSubquery(
    plan: BaseSubqueryExec,
    exprId: ExprId,
    enteredLatch: CountDownLatch,
    releaseLatch: CountDownLatch)
    extends ExecSubqueryExpression with LeafLike[Expression] {

  override def dataType: DataType = IntegerType
  override def nullable: Boolean = true
  override def eval(input: InternalRow): Any = null
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw new UnsupportedOperationException("test only")
  override def withNewPlan(plan: BaseSubqueryExec): ExecSubqueryExpression =
    copy(plan = plan)

  override def updateResult(): Unit = {
    enteredLatch.countDown()
    releaseLatch.await(30, TimeUnit.SECONDS)
  }
}

private case class TestPlanWithSubquery(subqueryExpr: ExecSubqueryExpression)
    extends LeafExecNode {
  override def output: Seq[Attribute] = Nil
  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException("test only")
  def testPrepare(): Unit = prepare()
  def testWaitForSubqueries(): Unit = waitForSubqueries()
}
