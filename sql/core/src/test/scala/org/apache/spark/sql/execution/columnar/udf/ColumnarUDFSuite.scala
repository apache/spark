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

package org.apache.spark.sql.execution.columnar.udf

import java.io.{NotSerializableException, ObjectInputStream}
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import org.apache.arrow.vector.{BigIntVector, DurationVector, IntervalYearVector, VarCharVector}
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.{ArrowType, FieldType}
import org.scalatest.time.SpanSugar._

import org.apache.spark.{SparkException, SparkRuntimeException, SparkUnsupportedOperationException, TestUtils}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.analysis.StoredExpressionFunctions
import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain, ColumnarUDF, UserDefinedExpression}
import org.apache.spark.sql.catalyst.plans.NormalizePlan
import org.apache.spark.sql.catalyst.plans.logical.{EvalColumnarUDFs, Filter, Join, LogicalPlan}
import org.apache.spark.sql.columnar.{ColumnarScalarFunction, ColumnarUDFImplementation, ColumnarUserDefinedFunction}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.{ColumnarToRowExec, FileSourceScanExec, ProjectExec, RowToColumnarExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.MarkSingleTaskExecution
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.functions.{array, col, count, lit, map, struct, sum}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.{ExamplePoint, ExamplePointUDT, SharedSparkSession}
import org.apache.spark.sql.types.{ArrayType, CharType, DataType, DayTimeIntervalType, Decimal, FileType, LongType, MapType, StringType, StructField, StructType, VarcharType, YearMonthIntervalType}
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarArray, ColumnarBatch, ColumnarMap, ColumnVector}
import org.apache.spark.unsafe.types.UTF8String

/** Adds one to a bigint, and keeps nulls. */
class AddOneFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val in = args.column(0)
    val out = new OnHeapColumnVector(n, LongType)
    var i = 0
    if (in.hasNull) {
      while (i < n) {
        if (in.isNullAt(i)) out.putNull(i) else out.putLong(i, in.getLong(i) + 1)
        i += 1
      }
    } else {
      while (i < n) {
        out.putLong(i, in.getLong(i) + 1)
        i += 1
      }
    }
    out
  }
}

/** Adds two bigints, and returns null if either is null. */
class AddFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val a = args.column(0)
    val b = args.column(1)
    val out = new OnHeapColumnVector(n, LongType)
    var i = 0
    while (i < n) {
      if (a.isNullAt(i) || b.isNullAt(i)) {
        out.putNull(i)
      } else {
        out.putLong(i, a.getLong(i) + b.getLong(i))
      }
      i += 1
    }
    out
  }
}

/** The upper case of a string, followed by an exclamation mark. */
class ShoutFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val in = args.column(0)
    val out = new OnHeapColumnVector(n, StringType)
    var i = 0
    while (i < n) {
      if (in.isNullAt(i)) {
        out.putNull(i)
      } else {
        val upper = in.getUTF8String(i).toString.toUpperCase(Locale.ROOT)
        val bytes = UTF8String.fromString(upper + "!").getBytes
        out.putByteArray(i, bytes)
      }
      i += 1
    }
    out
  }
}

/** Returns the number of values that it has returned so far, which differs for every value. */
class CounterFunction extends ColumnarScalarFunction {
  private val counter = new AtomicLong()

  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val out = new OnHeapColumnVector(n, LongType)
    var i = 0
    while (i < n) {
      out.putLong(i, counter.incrementAndGet())
      i += 1
    }
    out
  }
}

/** Returns a vector that holds one value, whatever the number of rows. */
class ShortVectorFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = new OnHeapColumnVector(1, LongType)
}

/**
 * Returns its argument as an Arrow vector, whose value count is the given one, or the number of
 * rows when there is none.
 */
class ArrowCopyFunction(valueCount: Option[Int]) extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val vector = new BigIntVector("result", ArrowUtils.rootAllocator)
    vector.allocateNew(n)
    var i = 0
    while (i < n) {
      vector.set(i, args.column(0).getLong(i))
      i += 1
    }
    vector.setValueCount(valueCount.getOrElse(n))
    new ArrowColumnVector(vector)
  }
}

/** Counts the vectors that are created and closed. Only the node that owns one closes it. */
object CountingArrowVector {
  val created = new AtomicInteger()
  val closed = new AtomicInteger()
  lazy val allocator =
    ArrowUtils.rootAllocator.newChildAllocator("columnar-udf-test", 0, Long.MaxValue)
}

class CountingArrowVector(vector: BigIntVector) extends ArrowColumnVector(vector) {
  CountingArrowVector.created.incrementAndGet()

  // `ColumnarToRowExec` closes the vectors that can be freed, which would hide a close that
  // the node misses.
  override def closeIfFreeable(): Unit = {}

  override def close(): Unit = {
    CountingArrowVector.closed.incrementAndGet()
    super.close()
  }
}

/** Returns its argument as a counted Arrow vector, with the given value count if there is one. */
class CountingArrowFunction(valueCount: Option[Int]) extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val vector = new BigIntVector("result", CountingArrowVector.allocator)
    vector.allocateNew(n)
    var i = 0
    while (i < n) {
      vector.set(i, args.column(0).getLong(i))
      i += 1
    }
    vector.setValueCount(valueCount.getOrElse(n))
    new CountingArrowVector(vector)
  }
}

/** Keeps one writable vector for its results, and returns it from every call. */
class ReusedVectorFunction extends ColumnarScalarFunction {
  @transient private var out: OnHeapColumnVector = _

  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    if (out == null) out = new OnHeapColumnVector(n, LongType)
    var i = 0
    while (i < n) {
      out.putLong(i, args.column(0).getLong(i) + 1)
      i += 1
    }
    out
  }
}

/** Keeps one Arrow value vector for its results, and wraps it anew in every call. */
class ReusedArrowVectorFunction extends ColumnarScalarFunction {
  @transient private var vector: BigIntVector = _

  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    if (vector == null) vector = new BigIntVector("result", ArrowUtils.rootAllocator)
    vector.allocateNew(n)
    var i = 0
    while (i < n) {
      vector.set(i, args.column(0).getLong(i) + 1)
      i += 1
    }
    vector.setValueCount(n)
    new ArrowColumnVector(vector)
  }
}

/** Counts the instances that Spark closes, and the batches that a closed instance gets. */
object ClosingFunction {
  val closed = new AtomicInteger()
  val evaluatedAfterClose = new AtomicInteger()

  // The closes of the instances of one query, for a test whose instances can be closed after
  // it has ended: those closes are then not counted for another query.
  private val closedByQuery = new ConcurrentHashMap[String, AtomicInteger]()

  def closedOf(query: String): AtomicInteger = {
    if (query == null) closed else closedByQuery.computeIfAbsent(query, _ => new AtomicInteger())
  }
}

/** A Scala object, which the tasks of an executor share. */
object AddOneObject extends AddOneFunction

object ClosingObject extends AddOneFunction with AutoCloseable {
  override def close(): Unit = ()
}

class ClosingFunction(query: String) extends AddOneFunction with AutoCloseable {
  def this() = this(null)

  @volatile private var isClosed = false

  override def eval(args: ColumnarBatch): ColumnVector = {
    if (isClosed) ClosingFunction.evaluatedAfterClose.incrementAndGet()
    super.eval(args)
  }

  override def close(): Unit = {
    isClosed = true
    ClosingFunction.closedOf(query).incrementAndGet()
  }
}

/** Returns a vector of its own class, which counts its closes, or fails to close. */
object PlainVector {
  val created = new AtomicInteger()
  val closed = new AtomicInteger()
}

class PlainVector(values: Array[Long], failOnClose: Boolean) extends ColumnVector(LongType) {
  PlainVector.created.incrementAndGet()

  override def close(): Unit = {
    PlainVector.closed.incrementAndGet()
    if (failOnClose) throw new IllegalStateException("cannot close")
  }
  override def hasNull: Boolean = false
  override def numNulls(): Int = 0
  override def isNullAt(rowId: Int): Boolean = false
  override def getLong(rowId: Int): Long = values(rowId)
  override def getBoolean(rowId: Int): Boolean = throw new UnsupportedOperationException
  override def getByte(rowId: Int): Byte = throw new UnsupportedOperationException
  override def getShort(rowId: Int): Short = throw new UnsupportedOperationException
  override def getInt(rowId: Int): Int = throw new UnsupportedOperationException
  override def getFloat(rowId: Int): Float = throw new UnsupportedOperationException
  override def getDouble(rowId: Int): Double = throw new UnsupportedOperationException
  override def getArray(rowId: Int): ColumnarArray = throw new UnsupportedOperationException
  override def getMap(ordinal: Int): ColumnarMap = throw new UnsupportedOperationException
  override def getDecimal(rowId: Int, precision: Int, scale: Int): Decimal =
    throw new UnsupportedOperationException
  override def getUTF8String(rowId: Int): UTF8String = throw new UnsupportedOperationException
  override def getBinary(rowId: Int): Array[Byte] = throw new UnsupportedOperationException
  override def getChild(ordinal: Int): ColumnVector = throw new UnsupportedOperationException
}

class PlainVectorFunction(failOnClose: Boolean) extends ColumnarScalarFunction
  with AutoCloseable {
  override def eval(args: ColumnarBatch): ColumnVector = {
    new PlainVector(Array.tabulate(args.numRows())(args.column(0).getLong), failOnClose)
  }

  override def close(): Unit = ClosingFunction.closed.incrementAndGet()
}

/** Fails, and counts its closes with `ClosingFunction`. */
class FailingClosingFunction(query: String) extends ColumnarScalarFunction with AutoCloseable {
  override def eval(args: ColumnarBatch): ColumnVector = throw new ArithmeticException("boom")

  override def close(): Unit = ClosingFunction.closedOf(query).incrementAndGet()
}

/** An object that several functions hold. */
class SharedState extends Serializable

object SharedStateFunction {
  // The identities of the objects that the instances of a query held.
  val seen = ConcurrentHashMap.newKeySet[Int]()
}

class SharedStateFunction(state: SharedState) extends AddOneFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    SharedStateFunction.seen.add(System.identityHashCode(state))
    super.eval(args)
  }
}

/** Returns its argument in a vector of Spark's own, of the given type. */
class OnHeapLongFunction(vectorType: DataType) extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val out = new OnHeapColumnVector(n, vectorType)
    (0 until n).foreach(i => out.putLong(i, args.column(0).getLong(i)))
    out
  }
}

/** Holds the class of a primitive type, which a plain `ObjectInputStream` cannot resolve. */
class PrimitiveClassFunction extends AddOneFunction {
  private val primitive: Class[_] = classOf[Long]

  override def eval(args: ColumnarBatch): ColumnVector = {
    assert(primitive == java.lang.Long.TYPE)
    super.eval(args)
  }
}

/** Fails when it is read on an executor, as a class whose native library is missing does. */
class NotReadableFunction extends AddOneFunction {
  private def readObject(in: ObjectInputStream): Unit = {
    // scalastyle:off throwerror
    throw new UnsatisfiedLinkError("no such library")
    // scalastyle:on throwerror
  }
}

/** Returns its argument in an Arrow vector of microseconds, months or strings. */
class ArrowDurationFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val vector = new DurationVector("result",
      FieldType.nullable(new ArrowType.Duration(TimeUnit.MICROSECOND)), ArrowUtils.rootAllocator)
    vector.allocateNew(n)
    (0 until n).foreach(i => vector.set(i, args.column(0).getLong(i)))
    vector.setValueCount(n)
    new ArrowColumnVector(vector)
  }
}

class ArrowMonthsFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val vector = new IntervalYearVector("result", ArrowUtils.rootAllocator)
    vector.allocateNew(n)
    (0 until n).foreach(i => vector.set(i, args.column(0).getLong(i).toInt))
    vector.setValueCount(n)
    new ArrowColumnVector(vector)
  }
}

class ArrowStringFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val vector = new VarCharVector("result", ArrowUtils.rootAllocator)
    vector.allocateNew(n)
    (0 until n).foreach(i => vector.setSafe(i, args.column(0).getUTF8String(i).getBytes))
    vector.setValueCount(n)
    new ArrowColumnVector(vector)
  }
}

/** Holds an object that cannot be serialized. */
class NotSerializableFunction extends AddOneFunction {
  private val holder = new Object

  override def eval(args: ColumnarBatch): ColumnVector = {
    assert(holder != null)
    super.eval(args)
  }
}

/** Returns its argument as a vector of the given type. */
class StringCopyFunction(resultType: DataType) extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val out = new OnHeapColumnVector(n, resultType)
    var i = 0
    while (i < n) {
      out.putByteArray(i, args.column(0).getUTF8String(i).getBytes)
      i += 1
    }
    out
  }
}

/** Returns its argument column, which a function must not do. */
class ReturnArgumentFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = args.column(0)
}

/** Returns a child vector of its argument column, which a function must not do. */
class ReturnFieldFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = args.column(0).getChild(0)
}

/** Returns no vector. */
class NullFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = null
}

/** Fails. */
class FailingFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = throw new ArithmeticException("boom")
}

/** Fails as a function whose native library cannot be loaded. */
class LinkageFailingFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    // scalastyle:off throwerror
    throw new UnsatisfiedLinkError("no library")
    // scalastyle:on throwerror
  }
}

/** Returns the point (x, x) for a bigint x, as a value of a user-defined type. */
class PointFunction extends ColumnarScalarFunction {
  override def eval(args: ColumnarBatch): ColumnVector = {
    val n = args.numRows()
    val in = args.column(0)
    val out = new OnHeapColumnVector(n, new ExamplePointUDT)
    val data = out.arrayData()
    data.reserve(2 * n)
    var i = 0
    while (i < n) {
      val x = in.getLong(i).toDouble
      data.putDouble(2 * i, x)
      data.putDouble(2 * i + 1, x)
      out.putArray(i, 2 * i, 2)
      i += 1
    }
    out
  }
}

class ColumnarUDFSuite extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {
  import testImplicits._

  private val addOne =
    ColumnarUserDefinedFunction.create("add_one", Seq(LongType), LongType, new AddOneFunction)
  private val add =
    ColumnarUserDefinedFunction.create("add", Seq(LongType, LongType), LongType, new AddFunction)
  private val shout =
    ColumnarUserDefinedFunction.create("shout", Seq(StringType), StringType, new ShoutFunction)

  private def evalNodes(plan: SparkPlan): Seq[EvalColumnarUDFsExec] = collect(plan) {
    case e: EvalColumnarUDFsExec => e
  }

  /** Registers the functions for SQL, and drops them afterwards. */
  private def withFunctions(udfs: ColumnarUserDefinedFunction*)(f: => Unit): Unit = {
    withUserDefinedFunction(udfs.map(_.name -> true): _*) {
      udfs.foreach(spark.udf.registerColumnar)
      f
    }
  }

  test("a call over a row-based child") {
    val df = spark.range(5).select(col("id"), addOne(col("id")))
    checkAnswer(df, (0 until 5).map(i => Row(i.toLong, i + 1L)))
    assert(evalNodes(df.queryExecution.executedPlan).length == 1)
  }

  test("a call from SQL, with an argument that is cast") {
    withFunctions(addOne) {
      checkAnswer(sql("SELECT add_one(1), add_one(CAST(NULL AS INT))"), Row(2L, null))
      checkAnswer(
        sql("SELECT sum(add_one(id)) FROM range(1000)"), Row((1 to 1000).map(_.toLong).sum))
    }
  }

  test("a call over a columnar scan has no transition from rows") {
    withSQLConf(
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet",
        SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> "false") {
      withTempPath { path =>
        spark.range(100).selectExpr("id", "cast(id as string) as s")
          .write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath).select(col("s"), addOne(col("id")))
        checkAnswer(df, (0 until 100).map(i => Row(i.toString, i + 1L)))
        val plan = df.queryExecution.executedPlan
        val eval = evalNodes(plan)
        assert(eval.length == 1)
        assert(collect(plan) { case r: RowToColumnarExec => r }.isEmpty)
        // The columns of the scan keep their classes for the generated code above the node.
        val scanTypes = eval.head.child.vectorTypes.get
        assert(scanTypes.forall(_ == classOf[OnHeapColumnVector].getName))
        assert(eval.head.vectorTypes.get ==
          Seq(classOf[OnHeapColumnVector].getName, classOf[ColumnVector].getName))
      }
    }
  }

  test("sibling calls share a node, and nested calls do not") {
    val siblings = spark.range(5).select(addOne(col("id")), add(col("id"), col("id")))
    checkAnswer(siblings, (0 until 5).map(i => Row(i + 1L, 2L * i)))
    val siblingNodes = evalNodes(siblings.queryExecution.executedPlan)
    assert(siblingNodes.length == 1 && siblingNodes.head.udfs.length == 2)

    val nested = spark.range(5).select(addOne(addOne(col("id"))))
    checkAnswer(nested, (0 until 5).map(i => Row(i + 2L)))
    assert(evalNodes(nested.queryExecution.executedPlan).length == 2)
  }

  test("arguments that are not columns") {
    val df = spark.range(5).select(add(col("id") * 2, lit(10L)), addOne(col("id") * 2))
    checkAnswer(df, (0 until 5).map(i => Row(2L * i + 10, 2L * i + 1)))
  }

  test("a call in a filter, and a filter below a call") {
    val df = spark.range(10).filter(addOne(col("id")) > 5).select(col("id"))
    checkAnswer(df, (5 until 10).map(i => Row(i.toLong)))
    val pushed = spark.range(10).select(col("id"), addOne(col("id")).as("r")).filter("id < 3")
    checkAnswer(pushed, (0 until 3).map(i => Row(i.toLong, i + 1L)))
  }

  test("an argument that is cast is computed by a row-based projection") {
    withTempPath { path =>
      spark.range(100).selectExpr("cast(id as int) as i").write.parquet(path.getCanonicalPath)
      val df = spark.read.parquet(path.getCanonicalPath).select(addOne(col("i")))
      checkAnswer(df, (0 until 100).map(i => Row(i + 1L)))
      val plan = df.queryExecution.executedPlan
      assert(evalNodes(plan).length == 1)
      assert(collect(plan) { case r: RowToColumnarExec => r }.length == 1)
    }
  }

  test("calls in an aggregate that read grouping keys, or no column") {
    withFunctions(addOne) {
      withTempView("t") {
        spark.range(10).selectExpr("id % 3 AS k", "id AS v").createOrReplaceTempView("t")
        checkAnswer(
          sql("SELECT add_one(k), count(*) FROM t GROUP BY k"),
          Seq(Row(1L, 4L), Row(2L, 3L), Row(3L, 3L)))
        checkAnswer(
          spark.table("t").groupBy("k").agg(addOne(col("k")), count("*")),
          Seq(Row(0L, 1L, 4L), Row(1L, 2L, 3L), Row(2L, 3L, 3L)))
        checkAnswer(sql("SELECT add_one(1), count(*) FROM t"), Row(2L, 10L))
        // The call is the grouping key.
        checkAnswer(
          sql("SELECT add_one(k), count(*) FROM t GROUP BY add_one(k)"),
          Seq(Row(1L, 4L), Row(2L, 3L), Row(3L, 3L)))
        checkAnswer(
          sql("SELECT add_one(k) + 1, sum(add_one(v)) FROM t GROUP BY add_one(k)"),
          Seq(Row(2L, 22L), Row(3L, 15L), Row(4L, 18L)))
      }
    }
  }

  test("calls over aggregate and window functions") {
    withFunctions(addOne, add) {
      withTempView("t") {
        spark.range(10).selectExpr("id % 3 AS k", "id AS v").createOrReplaceTempView("t")
        checkAnswer(sql("SELECT add_one(max(id)) FROM range(10)"), Row(10L))
        checkAnswer(
          sql("SELECT k, add_one(sum(v)) FROM t GROUP BY k"),
          Seq(Row(0L, 19L), Row(1L, 13L), Row(2L, 16L)))
        checkAnswer(
          sql("SELECT k, add(k, sum(add_one(v))) + 1 FROM t GROUP BY k"),
          Seq(Row(0L, 23L), Row(1L, 17L), Row(2L, 21L)))
        checkAnswer(
          spark.table("t").groupBy("k").agg(addOne(sum("v"))),
          Seq(Row(0L, 19L), Row(1L, 13L), Row(2L, 16L)))
        checkAnswer(
          sql("SELECT k, sum(v) FROM t GROUP BY k HAVING add_one(sum(v)) > 13"),
          Seq(Row(0L, 18L), Row(2L, 15L)))
        checkAnswer(
          sql("SELECT DISTINCT add_one(sum(v) OVER (PARTITION BY k)) FROM t"),
          Seq(Row(19L), Row(13L), Row(16L)))
        // Equal calls over an aggregate function that appears twice are evaluated once.
        val equalCalls = sql("SELECT add_one(sum(v)), add_one(sum(v)) + 1 FROM t")
        checkAnswer(equalCalls, Row(46L, 47L))
        assert(evalNodes(equalCalls.queryExecution.executedPlan).flatMap(_.udfs).length == 1)
      }
    }
  }

  test("a call in a join condition that reads both sides") {
    val a = spark.range(5).toDF("x")
    val b = spark.range(5).toDF("y")
    val condition = add(a("x"), b("y")) === 1
    checkAnswer(a.join(b, condition), Seq(Row(0L, 1L), Row(1L, 0L)))
    checkAnswer(
      a.join(b, condition && a("x") < b("y")), Seq(Row(0L, 1L)))
    // A call that reads one side stays in the join.
    checkAnswer(
      a.join(b, addOne(a("x")) === b("y"), "left_outer"),
      Seq(Row(0L, 1L), Row(1L, 2L), Row(2L, 3L), Row(3L, 4L), Row(4L, null)))
    checkError(
      exception = intercept[AnalysisException] {
        a.join(b, condition, "left_outer").collect()
      },
      condition = "UNSUPPORTED_FEATURE.COLUMNAR_UDF_IN_JOIN_CONDITION",
      parameters = Map("joinType" -> "LEFT OUTER"))
  }

  test("a call in a correlated subquery that reads both sides") {
    withFunctions(add) {
      withTempView("a", "b") {
        spark.range(5).toDF("x").createOrReplaceTempView("a")
        spark.range(5).toDF("y").createOrReplaceTempView("b")
        val exists = "EXISTS (SELECT 1 FROM b WHERE add(a.x, b.y) = 1)"
        // The subquery becomes a semi join, or an existence join below a disjunction.
        Seq(s"SELECT * FROM a WHERE $exists" -> "LEFT SEMI",
          s"SELECT * FROM a WHERE a.x > 3 OR $exists" -> "EXISTENCE").foreach {
          case (query, joinType) =>
            checkError(
              exception = intercept[AnalysisException](sql(query).collect()),
              condition = "UNSUPPORTED_FEATURE.COLUMNAR_UDF_IN_JOIN_CONDITION",
              parameters = Map("joinType" -> joinType))
        }
        // A scalar subquery that is not aggregated becomes a left single join.
        checkError(
          exception = intercept[AnalysisException] {
            sql("SELECT x, (SELECT y FROM b WHERE add(a.x, b.y) = 3) FROM a").collect()
          },
          condition = "UNSUPPORTED_FEATURE.COLUMNAR_UDF_IN_JOIN_CONDITION",
          parameters = Map("joinType" -> "LEFT SINGLE"))
        // A call that reads one side is evaluated below the join.
        checkAnswer(
          sql("SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b WHERE add(b.y, b.y) = a.x)"),
          Seq(Row(0L), Row(2L), Row(4L)))
      }
    }
  }

  test("a call in an equality between the sides of a join is a join key") {
    withFunctions(addOne) {
      withTempView("a", "b") {
        spark.range(5).toDF("x").createOrReplaceTempView("a")
        spark.range(5).toDF("y").createOrReplaceTempView("b")
        val df = sql("SELECT * FROM a, b WHERE add_one(a.x) = b.y")
        checkAnswer(df, (0 until 4).map(i => Row(i.toLong, i + 1L)))
        val joins = df.queryExecution.optimizedPlan.collect { case j: Join => j }
        assert(joins.length == 1 && joins.head.condition.isDefined)
        // In a join of three relations, which the optimizer can reorder.
        val threeWay = sql(
          "SELECT a.x, b.y, c.x FROM a, b, a c WHERE add_one(a.x) = b.y AND b.y = c.x")
        checkAnswer(threeWay, (0 until 4).map(i => Row(i.toLong, i + 1L, i + 1L)))
        assert(threeWay.queryExecution.optimizedPlan.collect { case j: Join => j }
          .forall(_.condition.isDefined))
      }
    }
  }

  test("a filter over the result of a call does not evaluate the call again") {
    val df = spark.range(10).select(addOne(col("id")).as("r")).filter(col("r") > 5)
    checkAnswer(df, (6 to 10).map(i => Row(i.toLong)))
    assert(evalNodes(df.queryExecution.executedPlan).length == 1)
    // Over a file scan, with the file source of both DSv1 and DSv2.
    withTempPath { path =>
      spark.range(10).write.parquet(path.getCanonicalPath)
      Seq("parquet", "").foreach { useV1SourceList =>
        withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> useV1SourceList) {
          val scan = spark.read.parquet(path.getCanonicalPath)
            .select(addOne(col("id")).as("r")).filter(col("r") > 5)
          checkAnswer(scan, (6 to 10).map(i => Row(i.toLong)))
          assert(evalNodes(scan.queryExecution.executedPlan).length == 1)
        }
      }
    }
  }

  test("a call in a filter over a partition column") {
    withTempPath { path =>
      spark.range(20).selectExpr("id", "id % 4 as p")
        .write.partitionBy("p").parquet(path.getCanonicalPath)
      // With the file source of both DSv1 and DSv2.
      Seq("parquet", "").foreach { useV1SourceList =>
        withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> useV1SourceList) {
          val df = spark.read.parquet(path.getCanonicalPath)
            .filter(addOne(col("p")) === 2 && col("id") > 1)
          checkAnswer(df, Seq(5, 9, 13, 17).map(i => Row(i.toLong, 1L)))
          assert(evalNodes(df.queryExecution.executedPlan).length == 1)
        }
      }
    }
    // A table of the catalog, whose partitions the optimizer prunes with the catalog.
    withFunctions(addOne) {
      withTable("partitioned") {
        spark.range(20).selectExpr("id", "id % 4 as p")
          .write.partitionBy("p").saveAsTable("partitioned")
        val df = sql("SELECT * FROM partitioned WHERE add_one(p) = 2 AND id > 1")
        checkAnswer(df, Seq(5, 9, 13, 17).map(i => Row(i.toLong, 1L)))
        val scan = collect(df.queryExecution.executedPlan) { case s: FileSourceScanExec => s }.head
        assert(scan.partitionFilters.isEmpty)
      }
    }
  }

  test("a call in the creation side of a runtime bloom filter") {
    withFunctions(addOne) {
      withSQLConf(
          SQLConf.RUNTIME_BLOOM_FILTER_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "1") {
        withTempPath { path =>
          val big = s"${path.getCanonicalPath}/big"
          val small = s"${path.getCanonicalPath}/small"
          spark.range(1000).selectExpr("id % 100 as k").write.parquet(big)
          spark.range(100).selectExpr("id as k", "id as v").write.parquet(small)
          withTempView("big", "small") {
            spark.read.parquet(big).createOrReplaceTempView("big")
            spark.read.parquet(small).createOrReplaceTempView("small")
            def query(filter: String): DataFrame =
              sql(s"SELECT count(*) FROM big JOIN small ON big.k = small.k WHERE $filter")
            def hasBloomFilter(df: DataFrame): Boolean = df.queryExecution.optimizedPlan.exists {
              _.expressions.exists(_.exists(_.isInstanceOf[BloomFilterMightContain]))
            }
            // The subquery of a bloom filter is planned on its own, after the calls of the
            // query are extracted, so a creation side with a call gets no bloom filter.
            assert(hasBloomFilter(query("small.v + 1 = 5")))
            val df = query("add_one(small.v) = 5")
            assert(!hasBloomFilter(df))
            checkAnswer(df, Row(10L))
            // A call that computes the join key of the creation side, above its filter.
            val creationKey = sql("SELECT count(*) FROM big JOIN " +
              "(SELECT add_one(k) AS k FROM small WHERE v = 5) s ON big.k = s.k")
            assert(!hasBloomFilter(creationKey))
            checkAnswer(creationKey, Row(10L))
            // A call that computes the join key of the application side.
            val applicationKey = sql("SELECT count(*) FROM big JOIN small " +
              "ON add_one(big.k) = small.k WHERE small.v = 5")
            assert(!hasBloomFilter(applicationKey))
            checkAnswer(applicationKey, Row(10L))
          }
        }
      }
    }
  }

  test("a function that is not deterministic in grouping and sort keys") {
    val counter = ColumnarUserDefinedFunction.create(
      "counter", Seq(LongType), LongType, new CounterFunction).asNondeterministic()
    val grouped = spark.range(0, 10, 1, 1).groupBy(counter(col("id"))).count()
    checkAnswer(grouped, (1 to 10).map(i => Row(i.toLong, 1L)))
    val sorted = spark.range(0, 10, 1, 1).orderBy(counter(col("id")).desc)
    assert(sorted.collect().toSeq == (0 until 10).reverse)
  }

  test("a call is a call of a user-defined function") {
    val call = addOne(col("id")).expr
    assert(call.isInstanceOf[UserDefinedExpression])
    // A CHECK constraint or a generated column cannot store it.
    val found = StoredExpressionFunctions.findUserDefinedFunctionCall(
      spark.range(1).select(addOne(col("id"))).queryExecution.analyzed.expressions.head)
    assert(found.map(_._2) == Some("`add_one`"))
    // Single-task execution leaves a query that runs user code alone.
    val optimized = spark.range(1).select(addOne(col("id"))).queryExecution.optimizedPlan
    assert(optimized.containsAnyPattern(MarkSingleTaskExecution.unsupportedPatterns: _*))
  }

  test("plans with equal calls are equal once their expression ids are normalized") {
    def plan: LogicalPlan = spark.range(5).select(addOne(col("id"))).queryExecution.analyzed
    assert(plan != plan)
    assert(NormalizePlan.normalizeExprIds(plan) == NormalizePlan.normalizeExprIds(plan))
  }

  test("a call in a lambda function is not supported") {
    withFunctions(addOne) {
      // At the top level of a lambda function, and in a nested one.
      Seq(
        "transform(array(1L, 2L), x -> add_one(x))",
        "transform(array(array(1L)), xs -> transform(xs, x -> add_one(x)))").foreach { expr =>
        checkError(
          exception = intercept[AnalysisException](sql(s"SELECT $expr")),
          condition = "UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_COLUMNAR_UDF",
          parameters = Map("funcName" -> "\"add_one(namedlambdavariable())\""),
          queryContext = Array(ExpectedContext(fragment = expr, start = 7, stop = 6 + expr.length)))
      }
    }
  }

  test("a call with named arguments is not supported") {
    withFunctions(addOne) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT add_one(x => id) FROM range(3)")
        },
        condition = "NAMED_PARAMETERS_NOT_SUPPORTED",
        parameters = Map("functionName" -> "`add_one`"),
        context = ExpectedContext("add_one(x => id)", 7, 22))
    }
  }

  test("equal calls of a function that is not deterministic are evaluated separately") {
    val counter = ColumnarUserDefinedFunction.create(
      "counter", Seq(LongType), LongType, new CounterFunction).asNondeterministic()
    val df = spark.range(0, 10, 1, 1).select(counter(col("id")), counter(col("id")))
    val rows = df.collect()
    assert(rows.length == 10)
    assert(rows.forall(r => r.getLong(0) != r.getLong(1)))
    val node = evalNodes(df.queryExecution.executedPlan).head
    assert(node.udfs.length == 2)

    // One call that is selected twice is evaluated once, and both columns read its result.
    val call = counter(col("id"))
    val twice = spark.range(0, 10, 1, 1).select(call.as("a"), call.as("b"))
    assert(evalNodes(twice.queryExecution.executedPlan).head.udfs.length == 1)
    checkAnswer(twice, (1 to 10).map(i => Row(i.toLong, i.toLong)))

    // Equal calls of a deterministic function share a result.
    val shared = spark.range(5).select(addOne(col("id")), addOne(col("id")) + 1)
    checkAnswer(shared, (0 until 5).map(i => Row(i + 1L, i + 2L)))
    assert(evalNodes(shared.queryExecution.executedPlan).head.udfs.length == 1)
  }

  test("a call below a limit") {
    val df = spark.range(100000).select(addOne(col("id"))).limit(3)
    assert(df.collect().length == 3)
    val sorted = spark.range(100).select(addOne(col("id")).as("r")).orderBy(col("r").desc).limit(2)
    checkAnswer(sorted, Seq(Row(100L), Row(99L)))
  }

  test("strings and nulls") {
    val df = Seq(Some("a"), None, Some("bc")).toDF("s").select(shout(col("s")))
    checkAnswer(df, Seq(Row("A!"), Row(null), Row("BC!")))
  }

  test("a function that Spark cannot run fails when it is executed") {
    val engineOnly = ColumnarUserDefinedFunction.create("engine_only", Seq(LongType), LongType)
      .withEngineImplementation(ColumnarUDFImplementation.create(
        "some-engine", Map("library" -> "/lib.so", "name" -> "f")))
    val df = spark.range(5).select(engineOnly(col("id")))
    // It is planned, with its implementations on the node, for an engine to replace.
    val node = evalNodes(df.queryExecution.executedPlan).head
    assert(node.udfs.head.engineImplementations.map(_.kind) == Seq("some-engine"))
    checkError(
      exception = intercept[SparkUnsupportedOperationException](df.collect()),
      condition = "COLUMNAR_UDF_NOT_EXECUTABLE",
      parameters = Map("name" -> "`engine_only`", "kinds" -> "[some-engine]"))
  }

  test("a function without any implementation cannot be called") {
    val none = ColumnarUserDefinedFunction.create("no_impl", Seq(LongType), LongType)
    checkError(
      exception = intercept[AnalysisException](spark.range(5).select(none(col("id")))),
      condition = "COLUMNAR_UDF_NO_IMPLEMENTATION",
      parameters = Map("name" -> "`no_impl`"))
    withFunctions(none) {
      checkError(
        exception = intercept[AnalysisException](sql("SELECT no_impl(id) FROM range(5)")),
        condition = "COLUMNAR_UDF_NO_IMPLEMENTATION",
        parameters = Map("name" -> "`no_impl`"),
        context = ExpectedContext(fragment = "no_impl(id)", start = 7, stop = 17))
    }
  }

  test("a call in the default of a variable is not supported") {
    withFunctions(addOne) {
      checkError(
        exception = intercept[AnalysisException] {
          sql("DECLARE VARIABLE columnar_udf_var BIGINT DEFAULT add_one(1)")
        },
        condition = "INVALID_DEFAULT_VALUE.COLUMNAR_UDF",
        parameters = Map(
          "statement" -> "DECLARE VARIABLE",
          "colName" -> "`system`.`session`.`columnar_udf_var`",
          "defaultValue" -> "add_one(1)"))
      // A variable can be set to the result of a call, which is a query of its own.
      try {
        sql("DECLARE VARIABLE columnar_udf_var BIGINT DEFAULT 0")
        sql("SET VAR columnar_udf_var = add_one(1)")
        checkAnswer(sql("SELECT columnar_udf_var"), Row(2L))
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS columnar_udf_var")
      }
    }
  }

  test("a function that returns one of its arguments fails") {
    val identity = ColumnarUserDefinedFunction.create(
      "identity", Seq(LongType), LongType, new ReturnArgumentFunction)
    withTempPath { path =>
      spark.range(10).write.parquet(path.getCanonicalPath)
      // Over a columnar scan, and over a row-based child.
      Seq(spark.read.parquet(path.getCanonicalPath), spark.range(10).toDF()).foreach { input =>
        checkError(
          exception = intercept[SparkRuntimeException](input.select(identity(col("id"))).collect()),
          condition = "COLUMNAR_UDF_RESULT_IS_ARGUMENT",
          parameters = Map("name" -> "`identity`"))
      }
    }
  }

  test("a function that returns a vector that is too short fails") {
    withSQLConf(
        SQLConf.COLUMN_BATCH_SIZE.key -> "10000") {
      val short = ColumnarUserDefinedFunction.create(
        "short", Seq(LongType), LongType, new ShortVectorFunction)
      checkError(
        exception = intercept[SparkRuntimeException] {
          spark.range(0, 10, 1, 1).select(short(col("id"))).collect()
        },
        condition = "COLUMNAR_UDF_RESULT_TOO_SHORT",
        parameters = Map("name" -> "`short`", "actualRows" -> "1", "expectedRows" -> "10"))
      // A batch of one row fits.
      assert(spark.range(0, 1, 1, 1).select(short(col("id"))).collect().length == 1)
    }
  }

  test("a function that returns an Arrow vector with too few values fails") {
    withSQLConf(
        SQLConf.COLUMN_BATCH_SIZE.key -> "10000") {
      // The vector has room for every row, but its value count is 1.
      val short = ColumnarUserDefinedFunction.create(
        "short_arrow", Seq(LongType), LongType, new ArrowCopyFunction(Some(1)))
      checkError(
        exception = intercept[SparkRuntimeException] {
          spark.range(0, 10, 1, 1).select(short(col("id"))).collect()
        },
        condition = "COLUMNAR_UDF_RESULT_TOO_SHORT",
        parameters = Map("name" -> "`short_arrow`", "actualRows" -> "1", "expectedRows" -> "10"))
      val copy = ColumnarUserDefinedFunction.create(
        "copy_arrow", Seq(LongType), LongType, new ArrowCopyFunction(None))
      checkAnswer(spark.range(0, 10, 1, 1).select(copy(col("id"))), (0L until 10L).map(Row(_)))
    }
  }

  test("a function that returns a vector of another type fails") {
    val wrongType = ColumnarUserDefinedFunction.create(
      "wrong_type", Seq(StringType), LongType, new ShoutFunction)
    val df = Seq("a").toDF("s").select(wrongType(col("s")))
    checkError(
      exception = intercept[SparkRuntimeException](df.collect()),
      condition = "COLUMNAR_UDF_RESULT_TYPE_MISMATCH",
      parameters = Map(
        "name" -> "`wrong_type`", "actualType" -> "\"STRING\"", "expectedType" -> "\"BIGINT\""))
  }

  test("a function that returns a field of one of its arguments fails") {
    val structType = StructType(Seq(StructField("id", LongType)))
    val field = ColumnarUserDefinedFunction.create(
      "field", Seq(structType), LongType, new ReturnFieldFunction)
    val df = spark.range(10).select(field(struct(col("id"))))
    checkError(
      exception = intercept[SparkRuntimeException](df.collect()),
      condition = "COLUMNAR_UDF_RESULT_IS_ARGUMENT",
      parameters = Map("name" -> "`field`"))
  }

  test("a function that returns the elements or the keys of one of its arguments fails") {
    val element = ColumnarUserDefinedFunction.create(
      "element", Seq(ArrayType(LongType)), LongType, new ReturnFieldFunction)
    val key = ColumnarUserDefinedFunction.create(
      "key", Seq(MapType(LongType, LongType)), LongType, new ReturnFieldFunction)
    withTempPath { path =>
      spark.range(10).select(array(col("id")).as("a"), map(col("id"), col("id")).as("m"))
        .write.parquet(path.getCanonicalPath)
      // Over a columnar scan, and over a row-based child.
      Seq(
        spark.read.parquet(path.getCanonicalPath),
        spark.range(10).select(array(col("id")).as("a"), map(col("id"), col("id")).as("m"))
      ).foreach { input =>
        checkError(
          exception = intercept[SparkRuntimeException](input.select(element(col("a"))).collect()),
          condition = "COLUMNAR_UDF_RESULT_IS_ARGUMENT",
          parameters = Map("name" -> "`element`"))
        checkError(
          exception = intercept[SparkRuntimeException](input.select(key(col("m"))).collect()),
          condition = "COLUMNAR_UDF_RESULT_IS_ARGUMENT",
          parameters = Map("name" -> "`key`"))
      }
    }
  }

  test("a function that returns no vector fails") {
    val noVector = ColumnarUserDefinedFunction.create(
      "no_vector", Seq(LongType), LongType, new NullFunction)
    checkError(
      exception = intercept[SparkRuntimeException] {
        spark.range(5).select(noVector(col("id"))).collect()
      },
      condition = "COLUMNAR_UDF_RESULT_TYPE_MISMATCH",
      parameters = Map(
        "name" -> "`no_vector`", "actualType" -> "NULL", "expectedType" -> "\"BIGINT\""))
  }

  test("a function that returns one vector from two calls fails") {
    withSQLConf(
        SQLConf.COLUMN_BATCH_SIZE.key -> "10000") {
      val input = spark.range(0, 10, 1, 1).select(col("id").as("a"), (col("id") * 10).as("b"))
      Seq(
        "reused" -> new ReusedVectorFunction,
        "reused_arrow" -> new ReusedArrowVectorFunction).foreach { case (name, function) =>
        val reused = ColumnarUserDefinedFunction.create(name, Seq(LongType), LongType, function)
        // The calls of one node share the instance, so the second call returns the vector of
        // the first one again.
        checkError(
          exception = intercept[SparkRuntimeException] {
            input.select(reused(col("a")), reused(col("b"))).collect()
          },
          condition = "COLUMNAR_UDF_RESULT_REUSED",
          parameters = Map("name" -> s"`$name`"))
        checkAnswer(input.select(reused(col("a"))), (1L to 10L).map(Row(_)))
      }
    }
  }

  test("a function that returns a vector of the previous batch fails") {
    val reused = ColumnarUserDefinedFunction.create(
      "reused_arrow", Seq(LongType), LongType, new ReusedArrowVectorFunction)
    withSQLConf(SQLConf.COLUMN_BATCH_SIZE.key -> "7") {
      checkError(
        exception = intercept[SparkRuntimeException] {
          spark.range(0, 20, 1, 1).select(reused(col("id"))).collect()
        },
        condition = "COLUMNAR_UDF_RESULT_REUSED",
        parameters = Map("name" -> "`reused_arrow`"))
    }
  }

  test("the node closes each result once") {
    def checkCloses(run: => Unit): Unit = {
      CountingArrowVector.created.set(0)
      CountingArrowVector.closed.set(0)
      run
      assert(CountingArrowVector.created.get() > 0)
      assert(CountingArrowVector.closed.get() == CountingArrowVector.created.get())
      assert(CountingArrowVector.allocator.getAllocatedMemory == 0)
    }
    val copy = ColumnarUserDefinedFunction.create(
      "counted", Seq(LongType), LongType, new CountingArrowFunction(None))
    withSQLConf(SQLConf.COLUMN_BATCH_SIZE.key -> "7") {
      checkCloses {
        val rows = spark.range(0, 30, 1, 1).select(copy(col("id"))).collect()
        assert(rows.toSeq == (0L until 30L).map(Row(_)))
        // One result for each of the five batches.
        assert(CountingArrowVector.created.get() == 5)
      }
      // A limit stops the node before the end of its input.
      checkCloses {
        assert(spark.range(0, 30, 1, 1).select(copy(col("id"))).limit(3).collect().length == 3)
      }
      // A result that fails a check is closed as well.
      val short = ColumnarUserDefinedFunction.create(
        "counted_short", Seq(LongType), LongType, new CountingArrowFunction(Some(1)))
      checkCloses {
        intercept[SparkRuntimeException] {
          spark.range(0, 30, 1, 1).select(short(col("id"))).collect()
        }
      }
    }
  }

  test("a function that is closeable is closed once for each instance") {
    val closing = ColumnarUserDefinedFunction.create(
      "closing", Seq(LongType), LongType, new ClosingFunction)
    def closes(df: DataFrame): Int = {
      ClosingFunction.closed.set(0)
      df.collect()
      ClosingFunction.closed.get()
    }
    val input = spark.range(0, 10, 1, 1).toDF("id")
    // The two calls of one node share an instance.
    assert(closes(input.select(closing(col("id")), closing(col("id") + 1))) == 1)
    // Nested calls are evaluated by two nodes, with an instance each.
    assert(closes(input.select(closing(closing(col("id"))))) == 2)
    // An instance for each task.
    assert(closes(spark.range(0, 10, 1, 3).select(closing(col("id")))) == 3)
    // A limit stops the node before the end of its input.
    assert(closes(spark.range(0, 100000, 1, 1).select(closing(col("id"))).limit(3)) == 1)
  }

  test("a function that cannot be serialized") {
    val notSerializable = ColumnarUserDefinedFunction.create(
      "not_serializable", Seq(LongType), LongType, new NotSerializableFunction)
    val e = intercept[SparkRuntimeException] {
      spark.range(3).select(addOne(col("id")), notSerializable(col("id"))).collect()
    }
    checkError(
      exception = e,
      condition = "COLUMNAR_UDF_NOT_SERIALIZABLE",
      parameters = Map("name" -> "`not_serializable`"))
    assert(e.getCause.isInstanceOf[NotSerializableException])
  }

  test("a closeable function below a coalesce is closed once for each input partition") {
    val closing = ColumnarUserDefinedFunction.create(
      "closing", Seq(LongType), LongType, new ClosingFunction)
    ClosingFunction.closed.set(0)
    // One task reads the three partitions, each with instances of its own.
    val df = spark.range(0, 10, 1, 3).select(closing(col("id"))).coalesce(1)
    checkAnswer(df, (1L to 10L).map(Row(_)))
    assert(df.rdd.getNumPartitions == 1)
    ClosingFunction.closed.set(0)
    df.collect()
    assert(ClosingFunction.closed.get() == 3)
    // The first of these partitions is empty, and reads no instance.
    val withEmpty = spark.range(0, 2, 1, 3).select(closing(col("id"))).coalesce(1)
    ClosingFunction.closed.set(0)
    assert(withEmpty.collect().toSeq == Seq(Row(1L), Row(2L)))
    assert(ClosingFunction.closed.get() == 2)
  }

  test("a task that ends before a thread that reads its input") {
    assume(TestUtils.testCommandAvailable("head"))
    // Each query counts its own closes: an instance that is left to the Cleaner can be closed
    // after its query.
    def closingFunction(query: String): ColumnarUserDefinedFunction = {
      ClosingFunction.closedOf(query).set(0)
      ColumnarUserDefinedFunction.create(
        "closing", Seq(LongType), LongType, new ClosingFunction(query))
    }
    withSQLConf(SQLConf.COLUMN_BATCH_SIZE.key -> "7") {
      ClosingFunction.evaluatedAfterClose.set(0)
      val closing = closingFunction("pipe")
      // The task ends once the command has read a line, while the thread that writes to the
      // command still reads the node, and releases the instance when it asks for a batch. The
      // input is long enough for the task to end first.
      val lines = spark.range(0, 100000000L, 1, 1).select(closing(col("id"))).rdd
        .map(_.getLong(0).toString).pipe("head -n 1").collect()
      assert(lines.toSeq == Seq("1"))
      eventually(timeout(30.seconds)) {
        assert(ClosingFunction.closedOf("pipe").get() == 1)
      }
      assert(ClosingFunction.evaluatedAfterClose.get() == 0)

      // The node of the argument was left with its results by the same thread, and is asked
      // by the node above. That can be before the listener of this node has run, since the
      // listeners of a task run one after another.
      val nestedClosing = closingFunction("nested pipe")
      val nested = spark.range(0, 100000000L, 1, 1)
        .select(nestedClosing(nestedClosing(col("id")))).rdd
        .map(_.getLong(0).toString).pipe("head -n 1").collect()
      assert(nested.toSeq == Seq("2"))
      eventually(timeout(30.seconds)) {
        assert(ClosingFunction.closedOf("nested pipe").get() == 2)
      }
      assert(ClosingFunction.evaluatedAfterClose.get() == 0)

      // A call that fails leaves no results to that thread.
      val failing = ColumnarUserDefinedFunction.create(
        "failing_closing", Seq(LongType), LongType, new FailingClosingFunction("failing pipe"))
      ClosingFunction.closedOf("failing pipe").set(0)
      intercept[SparkException] {
        spark.range(0, 100, 1, 1).select(failing(col("id"))).rdd
          .map(_.getLong(0).toString).pipe("cat").collect()
      }
      eventually(timeout(30.seconds)) {
        assert(ClosingFunction.closedOf("failing pipe").get() == 1)
      }
    }
  }

  test("a script transformation that ends before it has read its input") {
    assume(TestUtils.testCommandAvailable("cat"))
    // Each query counts its own closes, as in the test above.
    val closing = ColumnarUserDefinedFunction.create(
      "closing", Seq(LongType), LongType, new ClosingFunction("script below"))
    val closingAbove = ColumnarUserDefinedFunction.create(
      "closing_above", Seq(LongType), LongType, new ClosingFunction("script above"))
    ClosingFunction.closedOf("script below").set(0)
    ClosingFunction.closedOf("script above").set(0)
    withFunctions(closing, closingAbove) {
      // The input is one batch, which the script does not read to its end.
      withSQLConf(SQLConf.COLUMN_BATCH_SIZE.key -> "100000") {
        // The thread that writes to the script ends with the task, without asking the node
        // for another batch, so what it was left with is released once it is unreachable.
        val below = sql(
          "SELECT * FROM (SELECT TRANSFORM(closing(id)) USING 'cat' AS (r) " +
            "FROM range(0, 100000, 1, 1)) LIMIT 1").collect()
        assert(below.toSeq == Seq(Row("1")))
        eventually(timeout(60.seconds), interval(100.milliseconds)) {
          System.gc()
          assert(ClosingFunction.closedOf("script below").get() == 1)
        }

        // A node above the script is left with its results as well, since the task does not
        // know which of its nodes that thread reads.
        val above = sql(
          "SELECT closing_above(r) FROM (SELECT TRANSFORM(id) USING 'cat' AS (r BIGINT) " +
            "FROM range(0, 100000, 1, 1))").limit(3).collect()
        assert(above.length == 3)
        eventually(timeout(60.seconds), interval(100.milliseconds)) {
          System.gc()
          assert(ClosingFunction.closedOf("script above").get() == 1)
        }
      }
    }
  }

  test("functions that hold one object read it once") {
    val state = new SharedState
    val first = ColumnarUserDefinedFunction.create(
      "first", Seq(LongType), LongType, new SharedStateFunction(state))
    val second = ColumnarUserDefinedFunction.create(
      "second", Seq(LongType), LongType, new SharedStateFunction(state))
    SharedStateFunction.seen.clear()
    // One partition, read once: its two instances hold one object.
    val rows = spark.range(0, 3, 1, 1).select(first(col("id")), second(col("id"))).collect()
    assert(rows.toSeq == (1L to 3L).map(i => Row(i, i)))
    assert(SharedStateFunction.seen.size() == 1)
  }

  test("a result vector can be closed more than once") {
    val plain = ColumnarUserDefinedFunction.create(
      "plain", Seq(LongType), LongType, new PlainVectorFunction(failOnClose = false))
    withSQLConf(SQLConf.COLUMN_BATCH_SIZE.key -> "7") {
      PlainVector.created.set(0)
      PlainVector.closed.set(0)
      // The operator above frees the vectors of a batch that it has read, and the node closes
      // what it owns.
      val rows = spark.range(0, 30, 1, 1).select(plain(col("id"))).collect()
      assert(rows.toSeq == (0L until 30L).map(Row(_)))
      assert(PlainVector.created.get() == 5)
      // Once by the operator above, and once by the node.
      assert(PlainVector.closed.get() == 10)
    }
  }

  test("a result vector that fails to close") {
    val plain = ColumnarUserDefinedFunction.create(
      "plain", Seq(LongType), LongType, new PlainVectorFunction(failOnClose = true))
    withSQLConf(SQLConf.COLUMN_BATCH_SIZE.key -> "7") {
      ClosingFunction.closed.set(0)
      val e = intercept[SparkException] {
        spark.range(0, 30, 1, 1).select(plain(col("id"))).collect()
      }
      assert(e.getMessage.contains("cannot close"))
      // The instance is closed all the same.
      assert(ClosingFunction.closed.get() == 1)
    }
  }

  test("a function that holds the class of a primitive type") {
    val primitive = ColumnarUserDefinedFunction.create(
      "primitive", Seq(LongType), LongType, new PrimitiveClassFunction)
    checkAnswer(spark.range(3).select(primitive(col("id"))), (1L to 3L).map(Row(_)))
  }

  test("a function that cannot be read on an executor") {
    val notReadable = ColumnarUserDefinedFunction.create(
      "not_readable", Seq(LongType), LongType, new NotReadableFunction)
    val e = intercept[SparkException] {
      spark.range(0, 3, 1, 1).select(addOne(col("id")), notReadable(col("id"))).collect()
    }
    checkError(
      exception = e,
      condition = "FAILED_EXECUTE_UDF",
      parameters = Map(
        "functionName" -> "`not_readable`",
        "signature" -> "bigint",
        "result" -> "bigint",
        "reason" -> "java.lang.UnsatisfiedLinkError: no such library"))
  }

  test("an Arrow result of an interval or collated string type") {
    val days = ColumnarUserDefinedFunction.create("days", Seq(LongType),
      DayTimeIntervalType(DayTimeIntervalType.DAY), new ArrowDurationFunction)
    val daysDf = spark.range(1, 3).select(days(col("id") * 86400000000L).as("r"))
    assert(daysDf.schema("r").dataType == DayTimeIntervalType(DayTimeIntervalType.DAY))
    checkAnswer(daysDf, Seq(Row(java.time.Duration.ofDays(1)), Row(java.time.Duration.ofDays(2))))

    val years = ColumnarUserDefinedFunction.create("years", Seq(LongType),
      YearMonthIntervalType(YearMonthIntervalType.YEAR), new ArrowMonthsFunction)
    val yearsDf = spark.range(1, 3).select(years(col("id") * 12).as("r"))
    assert(yearsDf.schema("r").dataType == YearMonthIntervalType(YearMonthIntervalType.YEAR))
    checkAnswer(yearsDf, Seq(Row(java.time.Period.ofYears(1)), Row(java.time.Period.ofYears(2))))

    val lcase = StringType("UTF8_LCASE")
    val collated = ColumnarUserDefinedFunction.create(
      "collated", Seq(StringType), lcase, new ArrowStringFunction)
    val collatedDf = Seq("a", "B").toDF("s").select(collated(col("s")).as("r"))
    assert(collatedDf.schema("r").dataType == lcase)
    checkAnswer(collatedDf.where(col("r") === "b"), Row("B"))
    // The type of a vector of Spark's own is exact.
    val exact = ColumnarUserDefinedFunction.create("days_exact", Seq(LongType),
      DayTimeIntervalType(DayTimeIntervalType.DAY), new OnHeapLongFunction(DayTimeIntervalType()))
    checkError(
      exception = intercept[SparkRuntimeException] {
        spark.range(1).select(exact(col("id"))).collect()
      },
      condition = "COLUMNAR_UDF_RESULT_TYPE_MISMATCH",
      parameters = Map(
        "name" -> "`days_exact`",
        "actualType" -> "\"INTERVAL DAY TO SECOND\"",
        "expectedType" -> "\"INTERVAL DAY\""))
    val nested = ColumnarUserDefinedFunction.create("days_wrong", Seq(LongType),
      LongType, new ArrowDurationFunction)
    // A vector of another type is still rejected.
    checkError(
      exception = intercept[SparkRuntimeException] {
        spark.range(1).select(nested(col("id"))).collect()
      },
      condition = "COLUMNAR_UDF_RESULT_TYPE_MISMATCH",
      parameters = Map(
        "name" -> "`days_wrong`",
        "actualType" -> "\"INTERVAL DAY TO SECOND\"",
        "expectedType" -> "\"BIGINT\""))
  }

  test("a call under another kind of function has no result id in its column name") {
    withFunctions(addOne) {
      withUserDefinedFunction("twice" -> true) {
        spark.udf.register("twice", (x: Long) => x * 2)
        val query = "SELECT twice(add_one(id)) FROM range(3)"
        assert(sql(query).columns.toSeq == Seq("twice(add_one(id))"))
        assert(sql("SELECT add_one(add_one(id)) FROM range(3)").columns.toSeq ==
          Seq("add_one(add_one(id))"))
        // The name that a view stores does not change when its text is analyzed again.
        withTempView("v") {
          sql(s"CREATE TEMPORARY VIEW v AS $query")
          checkAnswer(sql("SELECT * FROM v"), Seq(Row(2L), Row(4L), Row(6L)))
        }
      }
    }
  }

  test("calls stay columnar over a partitioned table and between nested calls") {
    def rowBasedBelow(df: DataFrame): Seq[SparkPlan] = {
      evalNodes(df.queryExecution.executedPlan).flatMap { eval =>
        collect(eval.child) {
          case p: ProjectExec => p
          case r: RowToColumnarExec => r
          case c: ColumnarToRowExec => c
        }
      }
    }
    Seq("true", "false").foreach { aqe =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
          SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
        withTempPath { path =>
          spark.range(100).selectExpr("id", "id % 4 as p")
            .write.partitionBy("p").parquet(path.getCanonicalPath)
          val table = spark.read.parquet(path.getCanonicalPath)
          // The partition column is not selected, and the scan still outputs it.
          val overPartitioned = table.select(addOne(col("id")))
          checkAnswer(overPartitioned, (1L to 100L).map(Row(_)))
          assert(evalNodes(overPartitioned.queryExecution.executedPlan).length == 1)
          assert(rowBasedBelow(overPartitioned).isEmpty)
          val filtered = table.where(col("p") === 1).select(addOne(col("id")))
          checkAnswer(filtered, (0L until 100L).filter(_ % 4 == 1).map(i => Row(i + 1)))
          assert(rowBasedBelow(filtered).isEmpty)
          val aggregated = table.select(sum(addOne(col("id"))))
          checkAnswer(aggregated, Row((1L to 100L).sum))
          assert(rowBasedBelow(aggregated).isEmpty)
          // The node of the argument passes on only its result.
          val nested = table.select(addOne(addOne(col("id"))), col("p"))
          checkAnswer(nested, (0L until 100L).map(i => Row(i + 2, i % 4)))
          val nodes = evalNodes(nested.queryExecution.executedPlan)
          assert(nodes.length == 2)
          assert(rowBasedBelow(nested).isEmpty)
          assert(nodes.map(_.output.length).sorted == Seq(2, 2))
        }
      }
    }
  }

  test("a function that fails") {
    val failing = ColumnarUserDefinedFunction.create(
      "failing", Seq(LongType), LongType, new FailingFunction)
    val e = intercept[SparkException] {
      spark.range(5).select(failing(col("id"))).collect()
    }
    checkError(
      exception = e,
      condition = "FAILED_EXECUTE_UDF",
      parameters = Map(
        "functionName" -> "`failing`",
        "signature" -> "bigint",
        "result" -> "bigint",
        "reason" -> "java.lang.ArithmeticException: boom"))
    assert(e.getCause.isInstanceOf[ArithmeticException])
  }

  test("a function that fails with a LinkageError") {
    val failing = ColumnarUserDefinedFunction.create(
      "no_library", Seq(LongType), LongType, new LinkageFailingFunction)
    val e = intercept[SparkException] {
      spark.range(5).select(failing(col("id"))).collect()
    }
    checkError(
      exception = e,
      condition = "FAILED_EXECUTE_UDF",
      parameters = Map(
        "functionName" -> "`no_library`",
        "signature" -> "bigint",
        "result" -> "bigint",
        "reason" -> "java.lang.UnsatisfiedLinkError: no library"))
    assert(e.getCause.isInstanceOf[UnsatisfiedLinkError])
  }

  test("a result of a user-defined type") {
    val point = ColumnarUserDefinedFunction.create(
      "point", Seq(LongType), new ExamplePointUDT, new PointFunction)
    val df = spark.range(3).select(point(col("id")))
    checkAnswer(df, (0 until 3).map(i => Row(new ExamplePoint(i.toDouble, i.toDouble))))
  }

  test("the nodes of a stage do not share an instance of a function") {
    val counter = ColumnarUserDefinedFunction.create(
      "counter", Seq(LongType), LongType, new CounterFunction).asNondeterministic()
    // Nested calls are evaluated by two nodes. With an instance of its own, the outer one
    // counts from one.
    val df = spark.range(0, 5, 1, 1).select(counter(counter(col("id"))))
    assert(evalNodes(df.queryExecution.executedPlan).length == 2)
    checkAnswer(df, (1 to 5).map(i => Row(i.toLong)))
  }

  test("several batches in a partition") {
    withSQLConf(
        SQLConf.COLUMN_BATCH_SIZE.key -> "7",
        SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "7") {
      withTempPath { path =>
        spark.range(0, 100, 1, 1).selectExpr("id", "concat('s', id) as s")
          .write.parquet(path.getCanonicalPath)
        // Over a columnar scan, and over a row-based child.
        Seq(
          spark.read.parquet(path.getCanonicalPath),
          spark.range(0, 100, 1, 1).selectExpr("id", "concat('s', id) as s")).foreach { input =>
          val df = input.select(col("id"), addOne(col("id")), shout(col("s")))
          checkAnswer(df, (0 until 100).map(i => Row(i.toLong, i + 1L, s"S$i!")))
          val node = evalNodes(df.queryExecution.executedPlan).head
          assert(node.metrics("numOutputBatches").value > 10)
        }
        // A limit stops the node after at most one batch more than it needs.
        val limited = spark.read.parquet(path.getCanonicalPath).select(addOne(col("id"))).limit(3)
        assert(limited.collect().length == 3)
        val node = evalNodes(limited.queryExecution.executedPlan).head
        assert(node.metrics("numOutputBatches").value <= 2)
      }
    }
  }

  test("a filter over a plain column is pushed below the calls of the same filter") {
    withTempPath { path =>
      spark.range(100).write.parquet(path.getCanonicalPath)
      val df = spark.read.parquet(path.getCanonicalPath)
        .filter(addOne(col("id")) > 5 && col("id") < 50)
      checkAnswer(df, (5 until 50).map(i => Row(i.toLong)))
      val below = df.queryExecution.optimizedPlan.collectFirst {
        case e: EvalColumnarUDFs => e.child
      }.get
      assert(below.exists(_.isInstanceOf[Filter]))
    }
  }

  test("the logical node has the row bounds of its child") {
    val plan = spark.range(3).select(addOne(col("id"))).queryExecution.optimizedPlan
    val node = plan.collectFirst { case e: EvalColumnarUDFs => e }.get
    assert(node.maxRows.contains(3L))
    assert(node.maxRowsPerPartition == node.child.maxRowsPerPartition)
  }

  test("calls in subqueries") {
    withFunctions(addOne) {
      withTempView("t") {
        spark.range(5).toDF("v").createOrReplaceTempView("t")
        // An uncorrelated scalar subquery.
        checkAnswer(sql("SELECT (SELECT add_one(max(id)) FROM range(10))"), Row(10L))
        // A correlated scalar subquery.
        checkAnswer(
          sql("SELECT id, (SELECT max(add_one(v)) FROM t WHERE t.v = r.id) FROM range(2) r"),
          Seq(Row(0L, 1L), Row(1L, 2L)))
        // Correlated EXISTS and IN subqueries, where the call reads one side.
        checkAnswer(
          sql("SELECT * FROM range(3) r WHERE EXISTS (SELECT 1 FROM t WHERE add_one(t.v) = r.id)"),
          Seq(Row(1L), Row(2L)))
        checkAnswer(
          sql("SELECT * FROM range(3) r WHERE r.id IN (SELECT add_one(v) FROM t)"),
          Seq(Row(1L), Row(2L)))
        // A call whose argument holds a subquery with a call: the plan of the subquery does
        // not make the outer call a nested one.
        val overSubquery = "add_one(id + (SELECT max(add_one(v)) FROM t))"
        checkAnswer(sql(s"SELECT $overSubquery FROM range(2)"), Seq(Row(6L), Row(7L)))
        checkAnswer(sql(s"SELECT id FROM range(5) WHERE $overSubquery = 7"), Row(1L))
      }
    }
  }

  test("a call with a wrong number of arguments") {
    checkError(
      exception = intercept[AnalysisException](addOne(col("id"), col("id"))),
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`add_one`",
        "expectedNum" -> "1",
        "actualNum" -> "2",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot))
  }

  test("a qualified FILE result type cannot be registered") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      val file = ColumnarUserDefinedFunction.create(
        "file_udf", Seq(LongType), FileType.external, new AddOneFunction)
      checkError(
        exception = intercept[AnalysisException](spark.udf.registerColumnar(file)),
        condition = "FILE_TYPE_IN_ROUTINE_SIGNATURE_UNSUPPORTED_QUALIFIER",
        parameters = Map("routineName" -> "`file_udf`"))
    }
  }

  test("CHAR and VARCHAR in the types of a function") {
    withSQLConf(
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
      val result = ColumnarUserDefinedFunction.create(
        "varchar_result", Seq(StringType), VarcharType(3), new ShoutFunction)
      val argument = ColumnarUserDefinedFunction.create(
        "char_argument", Seq(ArrayType(CharType(3))), LongType, new AddOneFunction)
      Seq(result, argument).foreach { udf =>
        checkError(
          exception = intercept[AnalysisException](udf(col("s"))),
          condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING",
          parameters = Map.empty)
      }
      withUserDefinedFunction("varchar_result" -> true) {
        spark.udf.registerColumnar(result)
        checkError(
          exception = intercept[AnalysisException](sql("SELECT varchar_result('a')")),
          condition = "UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING",
          parameters = Map.empty,
          context = ExpectedContext(fragment = "varchar_result('a')", start = 7, stop = 25))
      }
      // With the legacy conf, they are replaced with STRING.
      withSQLConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        val df = spark.range(1).select(result(lit("abc")).as("r"))
        assert(df.schema("r").dataType == StringType)
        assert(evalNodes(df.queryExecution.executedPlan).head.udfs.head.inputTypes ==
          Seq(StringType))
        assert(df.collect().length == 1)
        val call = argument(array(lit("a"))).expr.asInstanceOf[ColumnarUDF]
        assert(call.inputTypes == Seq(ArrayType(StringType)))
      }
      // As first-class types, they are kept, and the vector of a result can be of the declared
      // type or of the STRING type.
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        Seq(StringType, VarcharType(3)).foreach { vectorType =>
          val copy = ColumnarUserDefinedFunction.create(
            "copy", Seq(StringType), VarcharType(3), new StringCopyFunction(vectorType))
          val df = Seq("abc").toDF("s").select(copy(col("s")).as("r"))
          assert(df.schema("r").dataType == VarcharType(3))
          checkAnswer(df, Row("abc"))
        }
        // A vector of another type is still rejected.
        val wrongType = ColumnarUserDefinedFunction.create(
          "wrong_type", Seq(LongType), VarcharType(3), new AddOneFunction)
        checkError(
          exception = intercept[SparkRuntimeException] {
            spark.range(1).select(wrongType(col("id"))).collect()
          },
          condition = "COLUMNAR_UDF_RESULT_TYPE_MISMATCH",
          parameters = Map(
            "name" -> "`wrong_type`",
            "actualType" -> "\"BIGINT\"",
            "expectedType" -> "\"VARCHAR(3)\""))
      }
    }
  }

  test("a Scala object that is closeable is rejected") {
    // A Scala object without state can be shared by the tasks of an executor.
    val addOne = ColumnarUserDefinedFunction.create(
      "add_one_object", Seq(LongType), LongType, AddOneObject)
    checkAnswer(spark.range(0, 3, 1, 2).select(addOne(col("id"))), (1L to 3L).map(Row(_)))
    val e = intercept[IllegalArgumentException] {
      ColumnarUserDefinedFunction.create("closing_object", Seq(LongType), LongType, ClosingObject)
    }
    assert(e.getMessage.contains("cannot be a Scala object that is AutoCloseable"))
    // The Java variant has the same check.
    intercept[IllegalArgumentException] {
      ColumnarUserDefinedFunction.create(
        "closing_object", Array[DataType](LongType), LongType, ClosingObject)
    }
  }

  test("null arguments of the factory methods") {
    val types: Seq[DataType] = Seq(LongType)
    val function = new AddOneFunction
    Seq[() => Any](
      () => ColumnarUserDefinedFunction.create(null, types, LongType, function),
      () => ColumnarUserDefinedFunction.create("f", null.asInstanceOf[Seq[Nothing]], LongType),
      () => ColumnarUserDefinedFunction.create(
        "f", null.asInstanceOf[Array[DataType]], LongType, function),
      () => ColumnarUserDefinedFunction.create("f", Seq(LongType, null), LongType, function),
      () => ColumnarUserDefinedFunction.create("f", types, null, function),
      () => ColumnarUserDefinedFunction.create("f", types, LongType, null),
      () => ColumnarUserDefinedFunction.create("f", types, LongType)
        .withEngineImplementation(null),
      () => ColumnarUDFImplementation.create(null, Map.empty[String, String]),
      () => ColumnarUDFImplementation.create("kind", null.asInstanceOf[Map[String, String]]),
      () => ColumnarUDFImplementation.create(
        "kind", null.asInstanceOf[java.util.Map[String, String]])
    ).foreach { create =>
      intercept[IllegalArgumentException](create())
    }
  }
}
